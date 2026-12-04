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
stock="$repo/examples/treedb_interop"
cp "$stock/"{go.mod,go.sum} "$tmp/"
mkdir "$tmp/ops" "$tmp/ffi"
cp "$stock/ops/"*.go "$tmp/ops/"
cp "$stock/ffi/main.go" "$tmp/ffi/main.go"
cp "$here/bench_extension.go" "$tmp/ffi/bench_extension.go"
cd "$tmp"
go_bin=${GO:-go}
GOWORK=off "$go_bin" mod edit \
    -replace "github.com/snissn/gomap=$repo" \
    -replace "github.com/hashicorp/raft=$repo/third_party/hashicorp_raft_v1.7.3"
# Only the disposable module may resolve requirements newly inherited from
# current GoMap. The actual stock binding/ops and checkout are not changed.
GOWORK=off CGO_ENABLED=1 "$go_bin" build -trimpath -buildvcs=false -mod=mod \
    -tags=treedb_rust_bench -buildmode=c-archive -o "$archive" ./ffi
