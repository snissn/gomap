# Native Rust benchmark for the existing TreeDB C ABI

This is the native Rust lane of the WASI benchmark, not another database wrapper. It links the existing `examples/treedb_interop/ffi` Go cgo archive into Rust and calls only `tdb_open`, `tdb_close`, `tdb_io`, and `tdb_scan8x128`. Build the archive on the same checkout as the other two benchmark lanes, with that checkout's Go toolchain and normal cgo support:

```sh
repo=/absolute/path/to/gomap
harness=/absolute/path/to/cabi
out=$(mktemp -d)
(cd "$repo/examples/treedb_interop" && CGO_ENABLED=1 go build -trimpath -buildmode=c-archive -o "$out/libtreedb.a" ./ffi)
"$harness/build.sh" "$out/libtreedb.a" "$out/treedb-cabi-bench"
root=$(mktemp -d)
"$out/treedb-cabi-bench" "$root" 4096
```

Set `RUSTC` to select Rust 1.88+, or leave it unset to use `rustc` on PATH. The example targets Linux and expressly requires a new empty private root; it never uses an existing database. See the parent harness for the alternating same-filesystem run and environment controls.

The fixture uses first-half 8-byte big-endian keys for individual WAL-synced writes, and second-half keys in 64-row WAL-synced batches. Values are 128 deterministic bytes. The initial close plus reopen is timed separately. Both reads warm over the same fixed permutation of first-half keys before measuring. One batch read is one C ABI call and one Go snapshot. The scan ABI accepts inclusive start and maximum row count; every returned key/value and exact 64-row count is verified against the consecutive slice of the second half. No output verification is removed from measured request latency. The fixed-width arrays are reused.

`noop` is an ABI boundary control with the same 8/128-byte shape and return count as a single read but **does not copy any output bytes**. It is not an echo or a database operation. `startup_ms: 0` marks unmeasured executable/Go runtime startup (no WASI compile/instantiate equivalent). `open_ms`, `reopen_ms`, and `close_ms` are distinct from warm timings. JSON request percentiles are per call, while throughput is in rows per second. This measures a particular compiled fixed-size Linux cgo example, not a production Rust library or a transport-neutral upper bound.
