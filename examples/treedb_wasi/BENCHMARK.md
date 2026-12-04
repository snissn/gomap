# Native Go versus native Rust → TreeDB WASI

Three alternating trials on one Linux x86_64 AMD EPYC 9V74 cloud host. Each trial uses a fresh store on the same tmpfs volume. Both use Go 1.26's public TreeDB `wal_on_sync` profile, with the same 1 MiB WAL rotation target and the same synchronous acknowledgment boundaries. Native Go had one execution thread for Go work (`GOMAXPROCS=1`); both fixtures have one caller.

Each trial writes 4,096 128-byte records individually and another 4,096 in synced batches of 64, then checkpoints. Each times 4,096 checked warmed random-order point reads and 64 half-open range requests of 64 rows each. The same 8-byte keys and values are used. Both return and check actual bytes; the Rust side additionally marshals through Wasm memory.

| Operation | Native Go rows/s | Rust → Wasm rows/s | Native/Wasm | p50 Go / Wasm (µs per request) | p99 Go / Wasm (µs per request) |
|---|---:|---:|---:|---:|---:|
| Synced singles | 314,006 | 9,770 | 32.1× | 2.33 / 88.85 | 6.77 / 250.78 |
| Synced 64-row batches | 1,544,320 | 167,575 | 9.2× | 33.66 / 318.69 | 195.79 / 2631.65 |
| Warm point reads | 807,686 | 92,438 | 8.7× | 1.11 / 10.14 | 3.45 / 29.21 |
| 64-row bounded scans | 6,250,715 | 676,436 | 9.2× | 8.84 / 86.47 | 59.07 / 400.64 |

Values are medians of each trial's independent throughput and reported latency percentiles. Batch/scan p99 is based on 64 requests per trial (near the maximum), not a well-resolved tail estimate.

- Rust read/compile/initialize of the 34.9 MiB Wasm module: **23.10 s** once per new host process. Native Go is a precompiled executable; no analogous module compilation is required. This startup does not count toward the per-operation results.
- Separate database Open: **7.07 / 31.91 ms** (Go / Wasm); checkpoint: **18.98 / 93.94 ms**.
- Checked 128-byte Rust→Wasm **echo** with no storage: **0.581 µs** p50 and **5.168 µs** p99. It includes the actual mailbox copy and comparison, but is not a storage benchmark. The real point read is much slower than this call-shape control.

The Wasm pager uses buffered I/O instead of native mmap, and the Rust adapter copies bytes. Wasmtime 38.0.4 used serial compilation and Cranelift opt-level none to fit the test computer; no claims about an optimized or ahead-of-time configuration. The synchronous calls here use a RAM-backed filesystem, not SSD fsync latency or power-loss durability. This benchmark does not measure a batched Get API; this reactor does not expose one.

Use a long-lived instance and batch writes on this path. If throughput matters more than a WASI boundary, native Go is much faster here. Retest on real storage and an optimized Wasmtime configuration before interpreting the ratios as deployment numbers.

## Reproduce

Build the guest and native Rust host with the commands in [README.md](README.md), then from the repository root:

```sh
CGO_ENABLED=0 go build -trimpath -gcflags='github.com/snissn/gomap/TreeDB/db=-c=1' \
  -ldflags='-s -w' -o "$build/treedb-native-bench" ./examples/treedb_wasi/native
GOMAXPROCS=1 python3 examples/treedb_wasi/compare.py \
  "$build/treedb-native-bench" "$build/treedb-rust-wasi" "$build/treedb.wasm" \
  --count 4096 --reps 3 --tmpdir /tmp > bench-results.json
```

The Go compiler concurrency flag affects building only. `--tmpdir` can select a real volume for a rerun. [Measured per-trial summaries and binary hashes](bench-results-4096.json) omit the Rust per-call arrays; the replay command emits those too.
