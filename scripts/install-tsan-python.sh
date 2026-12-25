#!/usr/bin/env bash
# Build the GIL interpreter with TSan visibility into thread-state reuse.
set -euo pipefail

version=3.15.3
digest=56662f9aa410e0477977b21dcda5f81884e5e0083c915e7259d2f4ccde4fb1a8
if [[ ${KITH_PYTHON_VERSION:-} != "$version" ]]; then
    echo "install-tsan-python.sh: expected CPython $version" >&2
    exit 2
fi

cd "${1:?missing empty build directory}"
prefix="$PWD"
mkdir src build bin
archive="Python-$version.tar.xz"
wget --tries=3 --timeout=30 -q -O "$archive" "https://www.python.org/ftp/python/$version/$archive"
printf '%s  %s\n' "$digest" "$archive" | sha256sum -c -
tar -xJf "$archive" -C src --strip-components=1

cd build
runtime="$(clang -print-file-name=libclang_rt.tsan.so)"
test -f "$runtime"
export CC=clang CXX=clang++
export CFLAGS="-O1 -gline-tables-only -fno-omit-frame-pointer -mno-omit-leaf-frame-pointer"
export LDFLAGS="-fuse-ld=lld -Wl,--build-id=sha1"
"$prefix/src/configure" --prefix="$prefix" --without-ensurepip --with-tail-call-interp --with-mimalloc
make -s -j"$(nproc)"

# Both ends of the freelist mutex need instrumentation alongside the accesses.
objects=(Python/lock.o Python/parking_lot.o Python/pystate.o)
rm -- "${objects[@]}"
make CFLAGS_NODIST=-fsanitize=thread "${objects[@]}"
# Relinking the bootstrap interpreter resets the extension search path.
make -o _bootstrap_python -o Modules/getbuildinfo.o python \
    LDFLAGS="$LDFLAGS -fsanitize=thread -shared-libsan -Wl,-rpath,$(dirname "$runtime")"

find Objects Modules Parser Programs Python -name '*.o' -exec nm -A -u {} + |
    awk -F: '/ U __tsan_/ { print $1 }' | LC_ALL=C sort -u > instrumented.txt
diff -u <(printf '%s\n' "${objects[@]}") instrumented.txt
sha256sum python "$runtime"

# Pip writes the configured versioned interpreter path into its launchers.
for name in python python3 python3.15; do
    ln -s "$PWD/python" "$prefix/bin/$name"
done
./python -I -c 'import ctypes, ssl, sqlite3, sys; print(sys.version); sys.exit(not sys._is_gil_enabled())'
./python -m ensurepip --user
