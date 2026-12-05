#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
out=${1:-"$PWD/build"}
mkdir -p "$out"
out=$(cd "$out" && pwd)
GOOS=js GOARCH=wasm CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o "$out/treedb.wasm" .
go build -trimpath -ldflags='-s -w' -o "$out/treedb-native" .
cp "$(go env GOROOT)/lib/wasm/wasm_exec.js" worker.js opfs.js "$out/"
