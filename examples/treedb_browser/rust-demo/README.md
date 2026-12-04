# Use browser TreeDB from Rust WebAssembly

This runs two actual Wasm modules in one browser. The Rust application sends database requests through its imported `treedb_worker.request` function. A small JavaScript bridge copies binary arguments and forwards them to a dedicated Worker that runs the Go-compiled TreeDB engine. Actual TreeDB storage files are local to the browser in OPFS. There is no native Bridge process, remote database, or JavaScript imitation of TreeDB.

A standard Go `js/wasm` module uses `wasm_exec.js` and asynchronous browser APIs. This example uses a Worker bridge rather than claiming the Go module is a directly linkable Rust C ABI. It does not use the native interop example from #6104.

## Run it

Requirements: Go 1.26 for the engine, Rust 1.88 or later with the `wasm32-unknown-unknown` target for the client, and a browser supporting dedicated Worker OPFS synchronous access handles and Web Locks. Serve on HTTPS or localhost with `.wasm` as `application/wasm`. No cross-origin isolation or crates.io dependencies are needed.

From the parent `examples/treedb_browser` directory:

```sh
rustup target add wasm32-unknown-unknown  # if not already installed
out=$(mktemp -d)
./build.sh "$out"
mkdir "$out/rust-demo"
./rust-demo/build.sh "$out/rust-demo/demo.wasm"
cp rust-demo/index.html rust-demo/transport.js "$out/rust-demo/"
python3 -m http.server 8000 --bind 127.0.0.1 --directory "$out"
```

Open `http://127.0.0.1:8000/rust-demo/` and click **Run CRUD and restart test**. Each run uses a fresh OPFS store under that origin; the data are retained until the origin’s browser data are cleared. Do not run this test against a store with application data.

The Rust code in `demo.rs` issues all 17 steps and checks the outcomes: `wal_on_sync` open, binary set/get, a durable five-entry batch with an update, an empty value and a 5,201-byte value, sorted half-open range, delete/miss, abrupt Worker termination **without close or checkpoint**, reopen, exact binary point/range checks, checkpoint and close. This is Worker-restart evidence, not host power-loss evidence.

## Reproduce headlessly

With `playwright` and its Chromium installed, from the same parent directory:

```sh
./rust-demo/build.sh
node rust-demo/test.cjs "$out"  # optional second argument: Chromium executable
```

The test serves only the allowlisted page, JavaScript and Wasm assets. It rejects unexpected methods or URLs and verifies the app’s actual click-to-result path. Tested on Chromium 131 with Rust 1.88 and Go 1.26. The Rust module is about 11 KiB with the included size-optimized build. This test is not a latency benchmark.

## Interface

- `client.rs` demonstrates the Rust side of the raw import. The transport copies both passed byte slices before returning. It never retains pointers into Rust Wasm linear memory. The import returns 1 if queued and 0 if starter admission fails; one request is in flight.
- The Go Worker runs the fixed synchronous-write profile. It accepts `Uint8Array` keys/values, or an array of such pairs for a batch. Status 0 is success, 1 is a missing key and 2 is an error, so a present zero-length value is not a miss.
- Scan and batch transport frames use a little-endian u32 row count, then for each row little-endian u32 key length and value length followed by key and value bytes. The engine caps batches of 64 and scans of 256. The example client uses a 24 KiB response buffer and errors on overflow; larger responses would require an app-selected buffer or pagination.
- JavaScript handles async marshalling and Worker ownership, not business logic or expected values. Rust chooses operations, byte content, bounds, and whether the result is correct. As written this is an example request ABI, not a versioned SDK or a statement about browser support beyond the tested environment.
