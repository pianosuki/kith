#!/usr/bin/env bash
#
# Start a local CI-shaped Postgres for development.
#
# Provisions the same image, credentials, and health check the CI service
# containers use (.github/workflows/ci.yml) so the db-backed integration
# tests and examples behave locally as they do in CI:
#
#   image     postgres:19.0
#   role      kith / password kith
#   database  kith_example
#   health    pg_isready -U kith -d kith_example
#
# The container is named kith-dev-postgres19 and survives reboots; data
# persists across runs and re-running this script starts the existing
# container rather than recreating it. The game_state table the postgres
# example persists into is created idempotently once the server is
# healthy; the integration tests create their own schema through the
# framework's query transport.
#
# When the host already runs Postgres on 5432, pick another port first:
#
#   KITH_DEV_PG_PORT=55432 scripts/dev-postgres.sh
#
# On success the exact KITH_PG_* exports are printed; paste them into the
# shell before running the tests or the example. A SIGKILL'd run can leave
# the container behind; remove it with `docker rm -f kith-dev-postgres19`.

set -euo pipefail

image="postgres:19.0@sha256:a3b48114862b375a73475637947e96ac529f8833eb805f85e9b3c7257e5f03e8"
name="kith-dev-postgres19"
volume="kith-dev-postgres19-data"
requested_port="${KITH_DEV_PG_PORT:-5432}"

if id="$(docker container inspect --format '{{.Id}}' "$name" 2>/dev/null)"; then
    existing_image="$(docker container inspect --format '{{.Config.Image}}' "$id")"
    existing_volume="$(docker container inspect --format \
        '{{range .Mounts}}{{if eq .Destination "/var/lib/postgresql"}}{{.Name}}{{end}}{{end}}' "$id")"
    if [ "$existing_image" != "$image" ] || [ "$existing_volume" != "$volume" ]; then
        echo "dev-postgres.sh: $name must use $image and volume $volume" >&2
        exit 1
    fi
    echo "==> dev-postgres.sh: starting existing container $name"
    docker start "$id" > /dev/null
else
    echo "==> dev-postgres.sh: pulling $image if needed, creating $name"
    id="$(docker create --name "$name" \
        -p "127.0.0.1:${requested_port}:5432" \
        -v "${volume}:/var/lib/postgresql" \
        -e POSTGRES_USER=kith \
        -e POSTGRES_PASSWORD=kith \
        -e POSTGRES_DB=kith_example \
        --health-cmd "pg_isready -U kith -d kith_example" \
        --health-interval 10s \
        --health-timeout 5s \
        --health-retries 5 \
        "$image")"
    if ! docker start "$id" > /dev/null; then
        echo "==> dev-postgres.sh: could not start $name on 127.0.0.1:${requested_port}" >&2
        echo "    the port is likely taken by another service;" >&2
        echo "    retry with: KITH_DEV_PG_PORT=<port> $0" >&2
        docker rm "$id" > /dev/null 2>&1 || true
        exit 1
    fi
fi

printf '==> waiting for %s to become healthy' "$name"
healthy=""
for _ in $(seq 1 30); do
    status="$(docker inspect --format '{{.State.Health.Status}}' "$id")"
    if [ "$status" = "healthy" ]; then
        healthy=1
        break
    fi
    printf '.'
    sleep 1
done
echo
if [ -z "$healthy" ]; then
    echo "==> $name did not become healthy within 30s; last log lines:" >&2
    docker logs --tail 20 "$id" >&2 || true
    exit 1
fi

# docker port emits one line per binding; read it fully (a pipe to head
# would SIGPIPE-kill the writer under pipefail) and take the first port.
mappings="$(docker port "$id" 5432/tcp)"
host_port="${mappings%%$'\n'*}"
host_port="${host_port##*:}"
if [ -z "$host_port" ]; then
    echo "dev-postgres.sh: $name has no published PostgreSQL port" >&2
    exit 1
fi

docker exec "$id" psql -v ON_ERROR_STOP=1 -U kith -d kith_example \
    -c 'CREATE TABLE IF NOT EXISTS game_state (
            key text PRIMARY KEY,
            value text NOT NULL)' > /dev/null

cat <<EOF

Postgres ready on 127.0.0.1:${host_port}. Export these before running the
db integration tests or the postgres example (they are required: without
them the client falls back to an empty password and authentication fails):

export KITH_PG_HOST=127.0.0.1
export KITH_PG_PORT=${host_port}
export KITH_PG_USER=kith
export KITH_PG_PASSWORD=kith
export KITH_PG_DB=kith_example
EOF
