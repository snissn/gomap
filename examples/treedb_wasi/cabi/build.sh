#!/usr/bin/env sh
set -eu
if [ "$#" -ne 2 ]; then
    echo 'usage: build.sh <Go c-archive .a> <output path>' >&2
    exit 2
fi
source_dir=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
test -f "$1"
exec "${RUSTC:-rustc}" --edition 2021 -C opt-level=2 -D warnings \
    "$source_dir/main.rs" -C "link-arg=$1" \
    -C link-arg=-lpthread -C link-arg=-ldl -C link-arg=-lm -o "$2"
