# One-click development environment for kith: Clang 23.1.8, clangd, lld, CMake
# 4.5, Ninja, Python 3.14/3.15, uv, pre-commit, plus the native build dependencies
# (liburing for the io_uring reactor backend, libpq and libhiredis for the db
# and state libraries, libabigail for local ABI diffs). Built on the
# devcontainers base image so Codespaces and VS Code Dev Containers get a
# non-root "vscode" user, git, and common utilities out of the box. The
# accompanying compose stack also starts a Postgres service reachable as
# host "db19", shaped like the CI one, so the db-backed tests and examples
# run with no further setup. Cloning the repo into this container and
# running the documented bootstrap (uv sync, pre-commit install,
# cmake --preset debug) works with no further setup.

# The digest pins the image bytes; the tag documents the intended version.
# Bumping is deliberate: re-resolve the tag's digest and update both.
FROM mcr.microsoft.com/devcontainers/base:ubuntu26.04@sha256:e15941f70f26542ef9b0ef4bb64f88b8ecdfe8c3372e730ab6e405792805e742

ARG BINDINGS_LLVM_VERSION=22
ARG NINJA_VERSION=1.13.2
ARG LIBURING_VERSION=2.15

# Ubuntu supplies the binding parser. The verified archive supplies native tools.
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
        ca-certificates curl wget xz-utils unzip build-essential pkg-config \
        libpq-dev libhiredis-dev libabigail-dev abigail-tools checksec \
        clang-${BINDINGS_LLVM_VERSION} libclang-${BINDINGS_LLVM_VERSION}-dev \
        gh libzstd1 zlib1g libtinfo6 libedit2 libxml2-16 \
 && rm -rf /var/lib/apt/lists/*

# Stable compiler/tools use the same verified archive as CI. The parser stays
# on LLVM 22 to match the supported clang2 package.
COPY scripts/install-llvm.sh /tmp/install-llvm.sh
RUN bash /tmp/install-llvm.sh /opt/kith/llvm-23.1.8 /tmp/llvm-cache \
 && rm -rf /tmp/llvm-cache /tmp/install-llvm.sh
ENV PATH="/opt/kith/llvm-23.1.8/native-bin:${PATH}" \
    KITH_BINDINGS_CLANG=/usr/bin/clang-22 \
    LIBCLANG_LIBRARY_FILE=/usr/lib/llvm-22/lib/libclang.so

# --- Ninja (pinned, checksummed) ------------------------------------------
# The checksum belongs to the pinned version: bump NINJA_VERSION and the
# hash together.
RUN curl -fsSL "https://github.com/ninja-build/ninja/releases/download/v${NINJA_VERSION}/ninja-linux.zip" \
    -o /tmp/ninja.zip \
 && echo "5749cbc4e668273514150a80e387a957f933c6ed3f5f11e03fb30955e2bbead6  /tmp/ninja.zip" | sha256sum -c - \
 && unzip -o /tmp/ninja.zip -d /usr/local/bin \
 && chmod +x /usr/local/bin/ninja \
 && rm /tmp/ninja.zip

# --- liburing (pinned, checksummed, from source) ---------------------------
# The source archive and checksum match CI.
RUN curl -fsSL "https://github.com/axboe/liburing/archive/refs/tags/liburing-${LIBURING_VERSION}.tar.gz" \
    -o /tmp/liburing.tar.gz \
 && echo "8d052f2622dcb3678cbaee5ff582a87572672a6c0a56533cdda5b65cb636120a  /tmp/liburing.tar.gz" | sha256sum -c - \
 && mkdir -p /tmp/liburing-build \
 && tar -xzf /tmp/liburing.tar.gz -C /tmp/liburing-build --strip-components=1 \
 && cd /tmp/liburing-build \
 && ./configure --prefix=/usr/local \
 && make -j"$(nproc)" \
 && make install \
 && ldconfig \
 && rm -rf /tmp/liburing-build /tmp/liburing.tar.gz

# --- uv (digest-pinned) ----------------------------------------------------
# Project Python environment manager, copied from the official tool image so
# no remote script executes at build time. The digest pins the image bytes;
# the tag documents the intended version. Bumping is deliberate: re-resolve
# the tag's digest and update both. Installed to /usr/local/bin so it is
# available to every user; postCreateCommand runs as the non-root "vscode"
# user.
COPY --from=ghcr.io/astral-sh/uv:0.14.0@sha256:63f073253f2826c7776cfd6072c08003422c4ada0ed87c7edc734ad2358f2c7f \
     /uv /uvx /usr/local/bin/

# Exact compatibility runtimes are shared read-only; project environments stay
# owned by the contributor. System tools still use /usr/bin/python3.
ENV UV_PYTHON_INSTALL_DIR=/opt/kith-python
RUN uv python install --no-bin 3.14.11 3.15.3 3.14.11t 3.15.3t \
 && chmod -R a+rX /opt/kith-python \
 && ln -sf "$(uv python find 3.14.11)" /usr/local/bin/python3 \
 && ln -sf "$(uv python find 3.14.11)" /usr/local/bin/python \
 && ln -sf "$(uv python find 3.14.11)" /usr/local/bin/python3.14 \
 && ln -sf "$(uv python find 3.15.3)" /usr/local/bin/python3.15

# --- pre-commit ----------------------------------------------------------
# Installed as a uv tool into a world-readable tool directory so the binary
# symlink (/usr/local/bin/pre-commit) is executable by the "vscode" user even
# though the tool venv was created as root.
RUN UV_TOOL_DIR=/opt/uv-tools UV_TOOL_BIN_DIR=/usr/local/bin \
    uv tool install --python python3.14 pre-commit==4.7.0 \
 && UV_TOOL_DIR=/opt/uv-tools UV_TOOL_BIN_DIR=/usr/local/bin \
    uv tool install --python python3.14 clang-format==23.1.8 \
 && UV_TOOL_DIR=/opt/uv-tools UV_TOOL_BIN_DIR=/usr/local/bin \
    uv tool install --python python3.14 cmake==4.5.1 \
 && ln -s /usr/local/bin/clang-format /usr/local/bin/clang-format-23 \
 && chmod -R a+rX /opt/uv-tools

# --- Build defaults ------------------------------------------------------
ENV CC=clang \
    CXX=clang++
