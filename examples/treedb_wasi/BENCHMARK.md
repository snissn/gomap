# Direct Go, Rust/C ABI, and Rust/WASI TreeDB

Three single-caller trials per lane on the same Linux x86_64 AMD EPYC 9V74 host and tmpfs filesystem. Lane order rotated every repetition; every trial started with its own empty store. All three used the same engine source, default command-WAL durable profile (`wal_on_sync`) and synchronous write acknowledgment. The Rust C ABI lane linked the real, unchanged [#6104 bridge](https://github.com/snissn/gomap/pull/6104) as a Go C archive; the Rust WASI lane ran the actual Go engine in Wasmtime.

Each trial writes 4,096 single rows and 4,096 more in synced batches of 64, then closes and reopens the store. After independent warm passes it measures 4,096 single reads and 4,096 reads in 64-key batches, one snapshot per batch. Scans use the C API's actual contract on all three lanes: **inclusive start, stop after 64 rows, no upper-key bound**. All read values, scan keys, order and counts are checked byte-for-byte. Keys are eight-byte big-endian integers; values are 128 deterministic bytes.

| Operation | Direct Go rows/s | Rust → C ABI rows/s | Rust → WASI rows/s | C ABI / WASI |
|---|---:|---:|---:|---:|
| Synced single writes | 305,125 | 237,793 | 7,937 | 30.0× |
| Synced 64-row write batches | 1,749,536 | 1,376,100 | 128,411 | 10.7× |
| Warm point reads | 935,780 | 886,081 | 130,184 | 6.8× |
| Warm 64-key snapshot reads | 2,943,728 | 2,777,083 | 433,177 | 6.4× |
| 64-row scans | 3,060,064 | 2,461,269 | 102,220 | 24.1× |

Each throughput and percentile below is the median of the three per-trial statistics.

| Operation | Go p50 / p99 (µs) | Rust/C ABI p50 / p99 (µs) | Rust/WASI p50 / p99 (µs) |
|---|---:|---:|---:|
| Synced single writes | 2.32 / 17.37 | 2.51 / 18.11 | 100.90 / 461.36 |
| Synced 64-row write batches | 31.59 / 293.27 | 26.67 / 619.39 | 361.99 / 8524.93 |
| Warm point reads | 0.86 / 1.30 | 0.97 / 1.48 | 7.16 / 21.22 |
| Warm 64-key snapshot reads | 20.86 / 50.08 | 20.61 / 98.22 | 144.25 / 173.02 |
| 64-row scans | 17.85 / 100.89 | 19.32 / 231.00 | 609.14 / 1349.98 |

Latency is per request, not per row. Batch/scan p99 with 64 requests per trial is essentially that trial's maximum; this does not establish tail behavior.

- **Cold Wasm setup:** 22.62 s median for module read, compilation and initialization, excluded from operation timing. Native binaries are already compiled; their process startup was not measured.
- **Database open:** 9.03 / 8.44 / 30.96 ms (direct Go / Rust-C ABI / Rust-WASI). **Close + reopen:** 32.07 / 32.77 / 178.43 ms. The WASI instance stays live for that reopen.
- **Boundary controls:** C ABI no-touch call 0.080 µs p50; Wasm checked 128-byte echo 0.621 µs p50. They do not do the same work: the C call checks handle and buffers without copying data, while the echo copies and checks the payload. Neither is a storage operation.

Use the C ABI when a normal Rust executable can link native Go and the priority is throughput. Use WASI when loading a compiled module is the requirement; keep the instance alive and batch requests. The rates are end-to-end for these adapters, not an isolated FFI cost: request framing and copies differ, and WASI uses buffered I/O rather than native mmap. Wasmtime used serial Cranelift opt-level-none compilation on this constrained host. Running real fsync calls on RAM-backed tmpfs does not measure SSD latency or establish power-loss durability.

## Reproduce

From the repository root, use Go 1.26.0, Rust 1.88 and the [Wasmtime C API 38.0.4 Linux x86_64 distribution](https://github.com/bytecodealliance/wasmtime/releases/tag/v38.0.4). Both Rust hosts build at optimization level 2; the Python driver sets `GOMAXPROCS=1` for the native runtime. Build all lanes from this checkout:

```sh
build=$(mktemp -d)
(cd examples/treedb_interop && CGO_ENABLED=1 go build -trimpath \
  -gcflags='github.com/snissn/gomap/TreeDB/db=-c=1' -buildmode=c-archive \
  -ldflags='-s -w' -o "$build/libtreedb.a" ./ffi)
examples/treedb_wasi/cabi/build.sh "$build/libtreedb.a" "$build/treedb-cabi-bench"
CGO_ENABLED=1 go build -trimpath -gcflags='github.com/snissn/gomap/TreeDB/db=-c=1' \
  -ldflags='-s -w' -o "$build/treedb-native-bench" ./examples/treedb_wasi/native
GOOS=wasip1 GOARCH=wasm CGO_ENABLED=0 go build -trimpath -buildmode=c-shared \
  -ldflags='-s -w' -o "$build/treedb.wasm" ./examples/treedb_wasi
examples/treedb_wasi/rust/build.sh /path/to/wasmtime-v38.0.4-x86_64-linux-c-api \
  "$build/treedb-rust-wasi"
python3 examples/treedb_wasi/compare.py \
  "$build/treedb-native-bench" "$build/treedb-cabi-bench" "$build/treedb-rust-wasi" \
  "$build/treedb.wasm" --archive "$build/libtreedb.a" --count 4096 --reps 3 --tmpdir /tmp > three-way.json
```

The Go compiler concurrency flag affects the build only. Select a real volume using `--tmpdir` for an SSD run. [Summary and artifact hashes](bench-summary-three-way-4096.json) and [raw per-run/per-call JSON (gzip)](bench-results-three-way-4096.json.gz) are preserved.

All versions used TreeDB source tree `dd220adf38f5c568ee116d5021925481f9336db0`. The C archive's bridge sources match #6104's merge commit `b36c9ae97c4f608f5ee955b5206bf869e9b11087`; the archive is built against the common engine from this draft.

[Earlier two-lane run](https://github.com/snissn/gomap/blob/25f4ba65ef3ef084faae681fb93a17cb6e1a6e02/examples/treedb_wasi/BENCHMARK.md) used a different warm-up boundary and WAL segment target. Use the three-way data for comparisons, not ratios assembled from the old run.
