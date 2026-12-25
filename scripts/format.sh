#!/usr/bin/env bash
#
# Apply every formatter the repository enforces, in place. This is the single
# fix entry point: clang-format over C/H, ruff format + ruff check --fix over
# Python, mdformat over Markdown, and trivial whitespace fixers over code. Run it
# when a gate reports formatting violations; rerun scripts/verify.sh afterward
# to confirm the gate is green.
#
# Idempotent: a second run is a no-op on already-compliant files. Tool failures
# stop formatting. Verification lives in scripts/verify.sh and the check-*
# CMake targets; this script is their fix-side counterpart.
#
# Usage:
#   scripts/format.sh
#
# Run from the repository root. Operates on git-tracked files only, so
# untracked scratch files are left alone.

set -euo pipefail

cd "$(dirname "$0")/.."

if ! command -v clang-format-23 >/dev/null 2>&1; then
    echo "format.sh: 'clang-format-23' not found; install the clang-format 23" >&2
    echo "wheel (install hint in scripts/setup.sh's preflight)" >&2
    exit 1
fi
if ! command -v ruff >/dev/null 2>&1; then
    echo "format.sh: 'ruff' not found; run 'uv sync' or 'pip install ruff'" >&2
    exit 1
fi

if ! command -v mdformat >/dev/null 2>&1; then
    echo "format.sh: 'mdformat' not found; run 'uv sync'" >&2
    exit 1
fi

# git ls-files keeps the list current without a reconfigure and excludes
# untracked scratch files. third_party/ and tools/fixtures/ are excluded to
# match the .pre-commit-config.yaml and cmake/checks.cmake exclude rules.
c_h_files=$(git ls-files "*.c" "*.h" | grep -v "^third_party/" || true)
py_files=$(git ls-files "*.py" | grep -v "^tools/fixtures/" || true)

echo "==> format.sh: clang-format (C/H)"
if [ -n "$c_h_files" ]; then
    # shellcheck disable=SC2086
    clang-format-23 -i $c_h_files
fi

echo "==> format.sh: ruff format + ruff check --fix (Python)"
if [ -n "$py_files" ]; then
    # shellcheck disable=SC2086
    ruff format $py_files
    # shellcheck disable=SC2086
    ruff check --fix $py_files
fi

echo "==> format.sh: mdformat (Markdown)"
while IFS= read -r -d '' file; do
    case "$file" in
        third_party/*|tools/fixtures/*) continue ;;
    esac
    mdformat "$file"
done < <(git ls-files -z "*.md")

echo "==> format.sh: trivial whitespace/line-ending/BOM fixers"
fix_trivial() {
    local file="$1" prefix LC_ALL=C
    [ -s "$file" ] || return 0
    # A short successful read ends at a NUL within the checker's 8 KiB probe.
    if IFS= read -r -d '' -n 8192 prefix < "$file" && [ "${#prefix}" -lt 8192 ]; then
        return 0
    fi
    perl -0777 -pi -e '
        s/^\xEF\xBB\xBF//;
        s/\r\n?/\n/g;
        s/[ \t]+$//mg;
        s/\n*\z/\n/;
    ' "$file"
}

all_tracked=$(git ls-files "*.c" "*.h" "*.py" \
    | grep -v "^third_party/" | grep -v "^tools/fixtures/" || true)
if [ -n "$all_tracked" ]; then
    while IFS= read -r f; do
        fix_trivial "$f"
    done <<<"$all_tracked"
fi

echo "format.sh: done. Run ./scripts/verify.sh to confirm the gate is green."
