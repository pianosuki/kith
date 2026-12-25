#!/usr/bin/env bash
#
# Reproduce the push-gated GitHub Actions workflows locally via Docker.
#
# Builds thin Ubuntu images (26.04 and the 24.04 compiler floor) and runs
# each workflow job in its own container, shaped like the runner: the
# container creates a non-root user with the host's uid/gid and passwordless
# sudo — the runner account's shape, required because root's DAC override
# makes permission-dependent tests pass that must fail — then runs that
# job's provisioning mode followed by the job's own steps from
# .github/workflows/. The runner's postgres:19.0 service container is
# reproduced alongside on a private network for the jobs that attach one.
# Local results provide evidence for the candidate; hosted checks remain
# required because runner inputs and environments can differ.
#
# Jobs (default: all, in workflow order):
#   lint           ci.yml lint          — provision lint, then verify.sh lint
#   build          ci.yml build         — provision build, then verify.sh build
#   build-gcc      sanitizers.yml gcc-portability — provision build-gcc, then
#                                         verify.sh build
#   build-gcc16    stable GCC 16 from the same image as the weekly job
#   The -315 suffix selects Python 3.15.3.
#   free-threaded  ci.yml free-threaded — provision free-threaded, the job's
#                                         cmake configure/build, then
#                                         verify.sh free-threaded
#   commits        ci.yml commits       — verify.sh commits
#   pages          pages.yml build      — apt install doxygen, then the
#                                         reference generation step
#
# Documented deltas from the runner:
#   - Hook environments, pip wheels, and interpreters are re-fetched per
#     container. The checksum-verified LLVM archive has a shared download cache.
#   - actions/checkout is replaced by the bind mount, so the two build
#     trees land in build/ci and build/ci-ft (KITH_BUILD_DIR / KITH_LIB
#     follow) instead of the workflow's build/debug — CMake refuses to
#     reconfigure a cache whose source root differs from the developer's
#     own build/debug. The relocation is the only configure difference.
#   - Standard Python comes from uv standalone instead of setup-python's
#     Ubuntu builds. Equal patch versions do not establish artifact parity.
#   - The commits job's event-derived push range falls back to
#     verify.sh's origin/main fork-point resolution.
#   - The pages artifact upload and Pages deploy are runner-side
#     publishing; only the reference generation is reproduced.
#   - Scheduled and tag-gated workflows (sanitizers, coverage, stress,
#     release) gate no push; their GCC portability job is reproduced,
#     and their remaining jobs are not emulated.
#
# KITH_CI_HOST_NETWORK=1 uses host networking when Docker bridge egress is
# unavailable. The database binds an ephemeral loopback port in that mode;
# service discovery differs from the hosted runner, and host configuration
# remains unchanged. KITH_CI_LLVM_CACHE selects the archive download cache.
#
# The host user must be non-root for the same reason the container user is.

set -euo pipefail

image="kith-ci:26.04"
dockerfile="ci/ubuntu-26.04/Dockerfile"
pg_image="postgres:19.0@sha256:a3b48114862b375a73475637947e96ac529f8833eb805f85e9b3c7257e5f03e8"

cd "$(dirname "$0")/.."

if [ "$(id -u)" -eq 0 ]; then
    echo "ci-local.sh: run from a non-root user; root cannot reproduce the runner's DAC behavior" >&2
    exit 1
fi

jobs=("$@")
if [ "${#jobs[@]}" -eq 0 ]; then
    jobs=(lint build build-315 build-gcc build-gcc-315 build-gcc16 build-gcc16-315 free-threaded free-threaded-315 commits pages)
fi
for job in "${jobs[@]}"; do
    case "$job" in
        lint|build|build-315|build-gcc|build-gcc-315|build-gcc16|build-gcc16-315|free-threaded|free-threaded-315|commits|pages) ;;
        *) echo "ci-local.sh: unknown job: $job" >&2; exit 1 ;;
    esac
done

# The compiler floor uses the preceding Ubuntu and PostgreSQL majors.
floor_jobs=()
current_jobs=()
for job in "${jobs[@]}"; do
    case "$job" in
        build-gcc|build-gcc-315) floor_jobs+=("$job") ;;
        *) current_jobs+=("$job") ;;
    esac
done
if [ "${#floor_jobs[@]}" -gt 0 ]; then
    if [ "${#current_jobs[@]}" -gt 0 ]; then
        "$0" "${floor_jobs[@]}"
        jobs=("${current_jobs[@]}")
    else
        image="kith-ci:24.04"
        dockerfile="ci/ubuntu-24.04/Dockerfile"
        pg_image="postgres:18.7@sha256:5bf055c7e002b432aea71501b03b09c53097f68e4456a87529efb48637fae579"
    fi
fi

llvm_cache="${KITH_CI_LLVM_CACHE:-${XDG_CACHE_HOME:-$HOME/.cache}/kith/llvm}"
mkdir -p "$llvm_cache"

echo "==> ci-local.sh: building image $image"
build_net_args=()
if [ "${KITH_CI_HOST_NETWORK:-0}" = 1 ]; then
    build_net_args=(--network host)
fi
docker build "${build_net_args[@]}" -t "$image" -f "$dockerfile" "$(dirname "$dockerfile")"

# --- Postgres service ----------------------------------------------------
# ci.yml attaches a postgres:19.0 service container to the build and
# free-threaded jobs. Reproduce it on a per-invocation bridge network so
# those containers reach it by the same service-name resolution CI uses; no
# host port is published. Names are PID-suffixed so concurrent invocations
# cannot collide; a SIGKILL'd run can still leave them behind (docker
# system prune reclaims them).
net="kith-ci-local-net-$$"
pg="kith-ci-local-pg-$$"
job_tmp="$(mktemp -d -t kith-ci-local-XXXXXX)"
cleanup() {
    if [ -n "${pg_id:-}" ]; then docker rm -fv "$pg_id" >/dev/null; fi
    if [ -n "${net_id:-}" ]; then docker network rm "$net_id" >/dev/null; fi
    rm -rf "$job_tmp"
}
trap cleanup EXIT

need_pg=false
for job in "${jobs[@]}"; do
    case "$job" in
        build|build-315|build-gcc|build-gcc-315|build-gcc16|build-gcc16-315|free-threaded|free-threaded-315) need_pg=true ;;
    esac
done

pg_id=
net_id=
pg_host=postgres
pg_port=5432
pg_publish_args=()
if [ "${KITH_CI_HOST_NETWORK:-0}" = 1 ]; then
    pg_publish_args=(-p 127.0.0.1::5432)
fi

if [ "$need_pg" = true ]; then
    net_id="$(docker network create "$net")"
    echo "==> ci-local.sh: starting $pg_image"
    pg_id="$(docker run -d --name "$pg" --network "$net" --network-alias postgres \
        "${pg_publish_args[@]}" \
        -e POSTGRES_USER=kith \
        -e POSTGRES_PASSWORD=kith \
        -e POSTGRES_DB=kith_example \
        --health-cmd "pg_isready -U kith -d kith_example" \
        --health-interval 10s \
        --health-timeout 5s \
        --health-retries 5 \
        "$pg_image")"

    if [ "${KITH_CI_HOST_NETWORK:-0}" = 1 ]; then
        pg_host=127.0.0.1
        pg_port="$(docker port "$pg_id" 5432/tcp | sed 's/.*://')"
    fi

    printf '==> ci-local.sh: waiting for the postgres service to become healthy'
    pg_healthy=""
    for _ in $(seq 1 60); do
        status="$(docker inspect --format '{{.State.Health.Status}}' "$pg_id" 2> /dev/null || true)"
        if [ "$status" = "healthy" ]; then
            pg_healthy=1
            break
        fi
        printf '.'
        sleep 1
    done
    echo
    if [ -z "$pg_healthy" ]; then
        echo "==> ci-local.sh: postgres service did not become healthy; last log lines:" >&2
        docker logs --tail 20 "$pg_id" >&2 || true
        exit 1
    fi
fi

# --- Container entrypoint -------------------------------------------------
# The container starts as root only to set up the runner account: a user
# with the host's uid/gid owns the bind mount natively, so no artifact
# chown-back is needed, and passwordless sudo mirrors the runner account
# the provisioning script expects. ubuntu:24.04 ships an ubuntu user/group
# at id 1000; drop it when the host ids collide. The build-tree cleanup
# reproduces the fresh-runner state each job starts from. GITHUB_PATH and
# GITHUB_ENV point at runner-shaped files the provisioning script appends
# to; the job shell sources them at the provision/steps boundary exactly
# as the runner applies them between steps.
cat > "$job_tmp/entry.sh" <<'EOF'
set -e
if [ "$HOST_UID" = 1000 ] || [ "$HOST_GID" = 1000 ]; then
    userdel -r ubuntu 2>/dev/null || true
    groupdel ubuntu 2>/dev/null || true
fi
groupadd -g "$HOST_GID" ci
useradd -m -u "$HOST_UID" -g "$HOST_GID" -s /bin/bash ci
echo 'ci ALL=(ALL) NOPASSWD:ALL' > /etc/sudoers.d/ci
chmod 440 /etc/sudoers.d/ci
rm -rf build/ci build/ci-gcc build/ci-ft .venv-ft .pytest_cache build/doxygen
export GITHUB_PATH=/tmp/kith-gh-path GITHUB_ENV=/tmp/kith-gh-env
runuser -u ci -- bash -ec ': > "$GITHUB_PATH" && : > "$GITHUB_ENV"'
runuser -u ci -- bash -e /job/job.sh
EOF

# Sourced by provision-carrying jobs between the provisioning script and
# the job's own steps: applies what the script wrote to the runner env
# files (the ~/.local/bin tools, LIBCLANG_LIBRARY_FILE) to this shell.
cat > "$job_tmp/apply-env.sh" <<'EOF'
if [ -f "$GITHUB_PATH" ]; then
    while IFS= read -r p; do
        [ -n "$p" ] && PATH="$p:$PATH"
    done < "$GITHUB_PATH"
    export PATH
fi
if [ -f "$GITHUB_ENV" ]; then
    while IFS= read -r kv; do
        case "$kv" in [A-Za-z_]*=*) export "$kv" ;; esac
    done < "$GITHUB_ENV"
fi
EOF

# Install the local build interpreter; APT Python remains the provisioning
# bootstrap.
cat > "$job_tmp/setup-python.sh" <<'EOF'
python3 -m pip install --user --break-system-packages uv==0.14.0
export PATH="$HOME/.local/bin:$PATH"
uv python install "$KITH_PYTHON_VERSION"
uv venv --seed --system-site-packages --python "$KITH_PYTHON_VERSION" "$HOME/runner-python"
export PATH="$HOME/runner-python/bin:$PATH"
EOF

# --- Job definitions ------------------------------------------------------
# Each value is the job's shell, executed as the non-root ci user from the
# repository root. provision-ci.sh <mode> precedes the workflow's own steps,
# exactly as the job definition orders them; the two build-tree relocations
# are the documented deltas above.
job_scripts=(
    "lint|./scripts/provision-ci.sh lint
. /job/apply-env.sh
./scripts/verify.sh lint"
    "build|. /job/setup-python.sh
./scripts/provision-ci.sh build
. /job/apply-env.sh
KITH_PROTO_LIB=build/ci/libkith_proto.so.1 KITH_CLIENT_LIB=build/ci/libkith_client.so.1 \
KITH_C_COMPILER=clang KITH_BUILD_DIR=build/ci ./scripts/verify.sh build"
    "build-gcc|. /job/setup-python.sh
./scripts/provision-ci.sh build-gcc
. /job/apply-env.sh
KITH_PROTO_LIB=build/ci-gcc/libkith_proto.so.1 KITH_CLIENT_LIB=build/ci-gcc/libkith_client.so.1 \
KITH_C_COMPILER=\${KITH_C_COMPILER:-gcc-14} KITH_BUILD_DIR=build/ci-gcc ./scripts/verify.sh build"
    "free-threaded|./scripts/provision-ci.sh free-threaded
. /job/apply-env.sh
cmake --preset debug -B build/ci-ft
cmake --build build/ci-ft
KITH_PROTO_LIB=build/ci-ft/libkith_proto.so.1 KITH_CLIENT_LIB=build/ci-ft/libkith_client.so.1 \
KITH_BUILD_DIR=build/ci-ft ./scripts/verify.sh free-threaded"
    "commits|./scripts/verify.sh commits"
    "pages|sudo apt-get update
sudo apt-get install -y --no-install-recommends doxygen
mkdir -p build/doxygen
doxygen Doxyfile"
)

for wanted in "${jobs[@]}"; do
    for entry in "${job_scripts[@]}"; do
        name="${entry%%|*}"
        base="${wanted%-315}"
        [ "$name" = "${base/build-gcc16/build-gcc}" ] || continue
        python_version=3.14.11
        if [[ "$wanted" == *-315 ]]; then python_version=3.15.3; fi
        name="$wanted"
        script="${entry#*|}"
        gcc_args=()
        if [[ "$name" == build-gcc16* ]]; then
            if [ ! -d "$job_tmp/gcc" ]; then
                scripts/install-gcc.sh "$job_tmp/gcc"
            fi
            gcc_args=(-e KITH_GCC_VERSION=16 -e KITH_GCC_PREFIX=/job/gcc)
        fi
        printf '%s\n' "$script" > "$job_tmp/job.sh"

        net_args=()
        pg_args=()
        if [ "$need_pg" = true ]; then
            net_args=(--network "$net")
            if [ "${KITH_CI_HOST_NETWORK:-0}" = 1 ]; then
                net_args=(--network host)
            fi
            if [[ "$name" == build* || "$name" == free-threaded* ]]; then
                pg_args=(
                    -e KITH_PG_HOST="$pg_host"
                    -e KITH_PG_PORT="$pg_port"
                    -e KITH_PG_USER=kith
                    -e KITH_PG_PASSWORD=kith
                    -e KITH_PG_DB=kith_example
                )
            fi
        fi

        if [ "$need_pg" = false ] && [ "${KITH_CI_HOST_NETWORK:-0}" = 1 ]; then
            net_args=(--network host)
        fi

        echo "==> ci-local.sh: job $name (provision + steps, non-root runner shape)"
        set +e
        docker run --rm \
            "${net_args[@]}" \
            --security-opt seccomp=unconfined \
            -e HOST_UID="$(id -u)" \
            -e HOST_GID="$(id -g)" \
            -e CI=true -e KITH_PYTHON_VERSION="$python_version" -e UV_PROJECT_ENVIRONMENT=/home/ci/runner-python \
            -e KITH_LLVM_CACHE=/llvm-cache \
            -v "$llvm_cache":/llvm-cache \
            "${gcc_args[@]}" "${pg_args[@]}" \
            -v "$PWD":/work -w /work \
            -v "$job_tmp":/job:ro \
            "$image" \
            bash /job/entry.sh
        rc=$?
        set -e
        if [ "$rc" -ne 0 ]; then
            echo "==> ci-local.sh: job $name FAILED (exit $rc)" >&2
            exit "$rc"
        fi
    done
done

echo "==> ci-local.sh: all requested local jobs passed"
