# TreeDB as a WASI engine called from native Rust

Compile the actual Go TreeDB engine to a WASI Preview 1 reactor, then load and call the resulting module from a normal Rust executable. The public Go TreeDB API runs **inside Wasm**. The host only moves bytes, controls the preopened directory, and runs the real filesystem barrier for directories. There is no browser, server, or native Go database in this example.

## Run

Use Go 1.26 or newer. The reference host is Linux x86_64, Rust 1.88 and [Wasmtime 38.0.4's Linux x86_64 C API distribution](https://github.com/bytecodealliance/wasmtime/releases/tag/v38.0.4); no Cargo dependency is needed. Install an ordinary C compiler, `ar` and Python 3. From the repository root:

```sh
build=$(mktemp -d)
GOOS=wasip1 GOARCH=wasm CGO_ENABLED=0 go build -trimpath \
  -buildmode=c-shared -ldflags='-s -w' \
  -o "$build/treedb.wasm" ./examples/treedb_wasi
examples/treedb_wasi/rust/build.sh /path/to/wasmtime-v38.0.4-x86_64-linux-c-api \
  "$build/treedb-rust-wasi"
python3 examples/treedb_wasi/rust/test.py "$build/treedb-rust-wasi" "$build/treedb.wasm"
```

Here `c-shared` is Go's **Wasm reactor** build mode, not a native Go library. The executable asks Wasmtime to initialize that module once and calls its functions through the WASI instance. See [the host's README](rust/README.md) for the mailbox protocol and a direct invocation.

## What the port changes

The Wasm pager uses explicit index reads and writes instead of mmap. Value log reads use positional file I/O. The Linux owner leases one private preopened directory and supplies an actual directory barrier that stock Preview 1 file-only sync does not provide. A retained file is reopened only if its identity still matches; a staged manifest reopens under its installed name after proving the inode is the same. The Rust host does not implement any TreeDB query, WAL, B+ tree, or value log logic.

The example opens `ProfileCommandWALDurable` and checks `wal_on_sync`; set, delete and batch calls use the ordinary TreeDB synchronous APIs. Work after the Wasm export returns is not part of the durability contract. It is intentionally a single-engine fixture with bounded request/scan sizes. It does not certify power-loss safety, threaded Wasm, arbitrary WASI hosts, browser storage, or concurrent access to the same store by an external tool that ignores the lease. Keep it off filesystems that do not provide the required native locking and sync semantics.

[Matched direct Go, Rust/C ABI, and Rust/WASI measurements and replay](BENCHMARK.md).
