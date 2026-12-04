#!/bin/sh
set -eu
if [ "$#" -lt 1 ] || [ "$#" -gt 2 ]; then
    echo "usage: $0 WASMTIME_C_API_DIR [HOST_OUTPUT]" >&2
    exit 2
fi
wasmtime=$(cd "$1" && pwd)
here=$(cd "$(dirname "$0")" && pwd)
out=${2:-"$here/treedb-rust-wasi"}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT HUP INT TERM
cc -std=c11 -Wall -Wextra -Werror -fPIC -O2 -I "$wasmtime/include" \
    -c "$here/wasmtime_shim.c" -o "$work/wasmtime_shim.o"
ar rcs "$work/libtdbshim.a" "$work/wasmtime_shim.o"
"${RUSTC:-rustc}" --edition 2021 -D warnings -C opt-level=2 \
    -L "native=$work" -L "native=$wasmtime/lib" -l static=tdbshim -l dylib=wasmtime \
    -C "link-arg=-Wl,-rpath,$wasmtime/lib" "$here/main.rs" -o "$out"
