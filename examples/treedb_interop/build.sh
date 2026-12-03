#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
# Run inside GoMap's examples/treedb_interop. Go 1.26 and rustc+target on PATH.
mkdir -p bin
GOWORK=off go build -buildvcs=false -mod=readonly -o bin/direct ./cmd/direct
GOWORK=off go build -buildvcs=false -mod=readonly -buildmode=c-archive -o bin/libtdb.a ./ffi
rustc -C opt-level=3 guest.rs -L native=bin -l static=tdb -l pthread -l dl -l m -o bin/rust
rustc -C opt-level=3 --target=wasm32-unknown-unknown --crate-type=cdylib guest.rs -o bin/guest.wasm
GOWORK=off go build -buildvcs=false -mod=readonly -o bin/wasmhost ./cmd/wasmhost

GOWORK=off go build -buildvcs=false -mod=readonly -o bin/browserhost ./cmd/browserhost
