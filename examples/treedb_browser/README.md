# TreeDB in a browser Worker (experimental)

This example compiles the **actual Go TreeDB engine** to WebAssembly. A dedicated Worker runs and calls the engine. The B+Tree, command WAL, and value log remain TreeDB code. A small browser-specific filesystem stores engine file bytes in the [origin-private file system](https://fs.spec.whatwg.org/#sandboxed-filesystem), not in an HTTP database, a JavaScript key/value map, or a whole-database serialization. This is the inverse of the host-native Wasm guest in #6104.

## Run

For a Rust Wasm application calling the same Go Wasm engine, see the [Rust demo](rust-demo/README.md).

Install the Go version in the root module, Node, and [Playwright](https://playwright.dev/docs/intro) with its Chromium browser. From the repository root:

```sh
bash examples/treedb_browser/build.sh /tmp/treedb-browser
node examples/treedb_browser/browser-test.cjs /tmp/treedb-browser
node examples/treedb_browser/opfs-test.cjs
REPEATS=3 N=4096 VALUE_BYTES=128 node examples/treedb_browser/browser-test.cjs /tmp/treedb-browser
/tmp/treedb-browser/treedb-native -dir /tmp/treedb-native-fresh -n 4096 -value-bytes 128
```

Use a new empty native directory for each run. The test accepts a Chromium executable as its second argument, or uses Playwright's installed browser. It starts a static localhost server for exactly the Worker, Wasm, and two JS runtime files. No database data or operations traverse that server. To deploy locally, serve the assets on a secure origin (HTTPS or loopback) with `application/wasm` for `treedb.wasm`; `file://` is not a supported origin. CORS credentials and cross-origin isolation are not required for the same-origin Worker.

Use one dedicated Worker per store:

```js
const db = new Worker("/treedb/worker.js");
db.onmessage = ({data}) => console.log(data);
db.postMessage({id: 1, store: "my-db", op: "open"});
// Once response 1 succeeds:
db.postMessage({
  id: 2, store: "my-db", op: "set",
  key: new Uint8Array([1]), value: new Uint8Array([2, 3]),
});
```

The reply is `{id, value}` or `{id, error}`. `get` returns an owned `Uint8Array` or `null` for a miss (an empty stored value is a zero-length array). `scan` accepts `lo` and `hi` byte arrays and returns at most 256 ordered key/value pairs in the half-open range. `delete` uses `DeleteSync`; `batch` accepts up to 64 `{key, value}` entries and uses `WriteSync`. `checkpoint` and `close` are explicit. `close` closes the DB but leaves the Worker as mount owner so it can reopen; terminate that Worker before moving to another one. The browser test exercises both a clean reopen and a forced Worker restart without `Close`.

## Storage, durability, and limits

- `GOOS=js GOARCH=wasm` is the browser port. Go's `wasm_exec.js` must match its toolchain. WASI `wasip1` is a different host, not an alias for browser Wasm, and still fails in the existing pager's unsupported mmap calls.
- One exclusive [Web Lock](https://www.w3.org/TR/web-locks/) per origin/store prevents two Workers from opening the same mounted filesystem. The mount exposes no host paths and separately checks exact retained virtual inodes. Descriptor duplication is used for identity, sync, and positioned I/O, not shared-offset POSIX stream semantics.
- The browser has no shared-backed `mmap`. The pager keeps index chunks in the Wasm heap and copies dirty bytes to OPFS at the existing index fences; fence completion and physical retirement serialize on this target. The value log uses positioned file reads. Native mmap builds retain their original sync route. Large stores must budget the index's mapped extent in Wasm memory; this is not a bounded-heap index cache. The browser does not support issuing a retained-index sync after physical pager close.
- File data uses `FileSystemSyncAccessHandle` positioned I/O and `flush()`. Virtual directories are made durable by a checksummed, flushed, append-only namespace journal. The underlying browser does not offer POSIX directory fsync. The adapter distinguishes and truncates a demonstrably incomplete tail but fails closed on corrupt headers/checksums, including a damaged complete-looking last frame. It is not proven power-loss safe. An interrupted operation can leave an unreferenced browser inode file until the store is removed; the adapter currently has no orphan sweep or namespace compaction.
- The mount caps the namespace journal at 16 MiB and open descriptors at 4096. Browser storage quota, eviction/site-data clearing, policy settings, and private sessions remain browser limits. No general cross-browser, host-file interchange, advanced maintenance, collection, replication, or backup claims are made. Use a new named store for tests, and don't use this prototype as the only copy of important data.
- The example uses the native `command_wal_durable` profile and a 1 MiB command WAL segment target on both platforms. After acknowledging the test's point writes/deletion and batch, it kills the first Worker and checks each result from a new Worker. The fresh-browser test relaunches Chromium against the same private profile. These are browser/process lifecycle tests, not OS crash or power removal.

## Benchmark boundary

The single-process comparison runs the same Go code and public APIs in both implementations: synchronous individual sets, 64-record synchronous batches, deterministic checked point reads, and checked 64-row scans after a checkpoint. Setup, checkpoint, and Worker message round trips are outside the timed calls. Go allocation deltas are per item, include background Go activity, and exclude the JS heap. Browser timer resolution may quantize very short samples; compare throughput or longer per-call batches rather than treating a zero browser p50 as zero latency. The Linux prototype measurements use a temporary filesystem, so the figures do not establish physical-device durability or predict a particular laptop's sync cost.


The OPFS adapter test separately verifies identity across link, rename, unlink
and Worker restart, repair of an intentionally incomplete journal tail, and
failure reporting for simulated quota and namespace flush errors. It does not
establish survival of every possible OS or browser failure.
