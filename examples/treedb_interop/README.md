# Call TreeDB from Rust and WebAssembly

This Linux amd64 example uses the [public Go API](../../TreeDB/public.go),
without modifying the TreeDB engine or introducing a new disk format.
It shows three ways to use the same fixture:

1. **Native Rust application:** link a small Go `c-archive`. The application,
   Go runtime and database run in the same process.
2. **Wasm plugin on a native host:** keep TreeDB on the host. The actual Rust
   wasm32 guest invokes a batched, bounds-checked import under wazero.
3. **Browser app:** a dedicated worker gets keys from that Rust/Wasm module and
   uses same-origin binary HTTP to a native TreeDB process. Rust verifies every
   returned byte. The server is read-only over HTTP, loopback-only and intended
   for disposable fixtures. For real document/search workloads start with the
   [TreeDB document service](../../docs/TREEDB_DOCUMENT_SERVICE_API.md).

This is not a supported Rust crate, C API or production HTTP service. The
native and hosted examples support writes; the browser fixture only reads.
A browser with no server access would need a separate storage port.

## Run it

From this directory, using Go 1.26, a Linux x86_64 C toolchain, Rust and
Python 3. The example has its **own** Go module so wazero is not a dependency
of TreeDB itself. From rustup, install the Wasm standard library once first.

```sh
rustup target add wasm32-unknown-unknown
bash build.sh
mkdir -p /path/on/your/test-disk
bash smoke.sh /path/on/your/test-disk
python3 exit_test.py /path/on/your/test-disk
python3 bench.py /path/on/your/test-disk --smoke  # one pass
python3 bench.py /path/on/your/test-disk          # full six repetitions
# Optional: install Python playwright and use an existing headless Chromium:
python3 browser_bench.py /path/on/your/test-disk /path/to/chrome-headless-shell
```

Use a directory on the filesystem you intend to test, not a production
store. The Python scripts create disposable child directories and remove
them on exit; the shell smoke also uses a disposable child. The benchmark
emits `results.csv`; the browser run emits `browser-results.csv`. Compiler
time, open, warmup and normal Close are outside the microbenchmark timer;
the wall-time column includes the whole program. Go heap deltas are per key
and include all Go activity in that process (including background workers);
they do not count Rust, guest or browser heap allocations. Read checksum
correctness and exact byte recovery after updates are mandatory. The clean
reopen and exit-without-Close tests do not substitute for power-loss testing.
All lanes explicitly open `command_wal_durable` and use `SetSync` or
`Batch.WriteSync`. Batching shares one durable acknowledgement.

## Small interface that works
The prototype uses an integer database handle, a pointer/length open call, a close, a bounded packed I/O call and a copied range scan. Go's [public TreeDB functions](https://github.com/snissn/gomap/blob/31f921b18e301ec34c1bfb3d38d47f2c8bf13411/TreeDB/public.go#L1848-L1968) already provide a caller-buffer `GetAppend` and [iterator lifetime rules](https://github.com/snissn/gomap/blob/31f921b18e301ec34c1bfb3d38d47f2c8bf13411/TreeDB/iterator/iterator.go). Rust's `Db` owns its handle. No Go pointer or mmap view is returned. Rust preallocates outputs; Go copies foreign write buffers before retention. The native registry guards close vs in-flight use; stale/unknown handles return a status. The iterator test requests seven consecutive sorted rows, releases the Go iterator, and validates every byte from Rust. Another test distinguishes a missing key from present-empty, short buffer and unknown handle. The exit-without-Close script reopens and checks all 64 acknowledged changes and 16,320 untouched records in each of four cases (native and Wasm, both sync modes). These are process-exit/recovery tests, **not power-cut or torn-write tests**.

`tdb_io(handle, op, count, key_width, value_width, keys, values)`: packed fixed-stride buffers for this workload. Native pointers are trusted caller pointers; the Rust crate must validate lengths and hold loans across the call. Wasm imports validate count and both memory ranges and bind the instance to one pre-opened store. The buffers must not alias; the host rejects overlapping guest regions and caps their combined size at 16 MiB. For reads, returned length >=0 on success, -1 missing, -2 output too small, -3 invalid/unknown, -4 underlying failure, -5 unexpected width in a packed read. A failed packed read may have partially filled output. Keep the public SDK more general than this spike: ABI version, variable-length offsets, per-key found/size/status, explicit typed errors (not just -4), maximum request sizes, checked/cancelable close, explicit read snapshots and transactions, tests of concurrent use/cancellation. For consistent multi-read use a snapshot; concatenating individual Get calls is not an atomic snapshot. Multi-key writes use a single public Go batch. Linked Go starts its own runtime/threads; don't block a Rust async executor on sync storage. Use bounded blocking workers rather than serializing every read behind one global mutex. Review Go's [cgo pointer rules](https://pkg.go.dev/cmd/cgo#hdr-Passing_pointers) and [build modes](https://pkg.go.dev/cmd/go#hdr-Build_modes).

## Why standalone Wasm isn't there
Both `CGO_ENABLED=0 GOOS=js GOARCH=wasm go build ./TreeDB` and `GOOS=wasip1` on this **unmodified** commit failed in [TreeDB/pager/mapping_owner_unix.go](https://github.com/snissn/gomap/blob/31f921b18e301ec34c1bfb3d38d47f2c8bf13411/TreeDB/pager/mapping_owner_unix.go) and [mmap_unix.go](https://github.com/snissn/gomap/blob/31f921b18e301ec34c1bfb3d38d47f2c8bf13411/TreeDB/pager/mmap_unix.go) on missing `unix.MAP_SHARED`, `MmapPtr`, `MunmapPtr`, etc. These files use `!windows`, not an actual Wasm backend. There's a separate [unsupported-platform lock fallback](https://github.com/snissn/gomap/blob/31f921b18e301ec34c1bfb3d38d47f2c8bf13411/TreeDB/internal/lockfile/lockfile_nop.go); fixing the build tag alone wouldn't give a real persistent implementation. Go's [WASI reactor/host export support](https://go.dev/blog/wasmexport) doesn't supply Unix mmap or database durability. For offline browser investigate a copy-based/random-access pager first, worker-owned [OPFS sync access handles](https://developer.mozilla.org/en-US/docs/Web/API/FileSystemSyncAccessHandle), single-writer/cross-tab locking, WAL flush/namespace recovery and quota/eviction. Define semantics and test reopen/recovery on actual browsers before calling it the same durable database.
