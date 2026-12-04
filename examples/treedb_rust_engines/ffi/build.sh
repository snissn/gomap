#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "${1:?usage: build.sh GOMAP_CHECKOUT [ARCHIVE]}" && pwd)
here=$(cd "$(dirname "$0")" && pwd)
archive=${2:-"$here/libtreedb_engine_ffi.a"}
case "$archive" in
  /*) ;;
  *) archive="$PWD/$archive";;
esac
tmp=$(mktemp -d "$here/go-ffi.XXXXXX")
trap 'rm -rf -- "$tmp"' EXIT
cp "$repo/examples/treedb_interop/ffi/main.go" "$tmp/main.go"
cp "$here/bench_extension.go" "$tmp/bench_extension.go"
cd "$repo/examples/treedb_interop"
GOWORK=off CGO_ENABLED=1 "${GO:-go}" build -trimpath -buildvcs=false -mod=readonly \
    -tags=treedb_rust_bench -buildmode=c-archive -o "$archive" \
    "$tmp/main.go" "$tmp/bench_extension.go"
