#!/usr/bin/env bash
# Extract the released GCC toolchain into an isolated CI prefix.
set -euo pipefail

prefix="${1:?usage: install-gcc.sh PREFIX}"
image=gcc:16.2.0@sha256:e2338072078aed0635b9e06de17d9fe2692adbd6d86515523e9f7cb635dc2e34
mkdir -p "$(dirname "$prefix")"
mkdir "$prefix"
container="$(docker create "$image")"
trap 'docker rm "$container" >/dev/null' EXIT
docker cp "$container:/usr/local/." "$prefix"
test "$("$prefix/bin/gcc" -dumpfullversion)" = 16.2.0
