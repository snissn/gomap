# Native Rust host for the TreeDB WASI reactor

This starts the actual Go TreeDB engine compiled as a WASI Preview 1 reactor **inside a native Rust process**. An ordinary application calls the Wasm exports through the official Wasmtime C API. The small typed C shim only handles Wasmtime objects, memory and traps; Rust owns arguments, responses, the exclusive preopened directory, and durability authority. No browser, JavaScript, C ABI to a native Go engine, or database/storage server runs on this path.

## Build and replay

Tested target: Linux x86_64, Rust 1.88, Wasmtime C API 38.0.4. For this example, there are no Cargo dependencies. Install `cc`, `ar`, `rustc`, and Python 3. Download and extract the [Wasmtime 38.0.4 C API distribution](https://github.com/bytecodealliance/wasmtime/releases/tag/v38.0.4) for Linux x86_64. Build the accompanying Go TreeDB `wasip1/wasm` reactor as instructed in the parent example.

```sh
./build.sh /path/to/wasmtime-v38.0.4-x86_64-linux-c-api
python3 test.py ./treedb-rust-wasi /path/to/treedb.wasm
```

The build embeds the selected Wasmtime library directory in the host's dynamic loader path. The host compiles the large Go guest once per process and disables parallel compilation and uses Cranelift's no-optimization level to limit startup memory in this correctness fixture. Set `RUSTC` to use a specific compiler. The test needs no precreated database, allocates its own private temporary stores, and removes them when done.

The normal case executes real binary CRUD, a synced batch, ordered half-open range scans, and a checkpoint/close, then a new host process verifies exact values. It checks an empty value is not a missing key and includes a 5,201-byte value. The termination case waits for **3 acknowledged synchronous mutation requests** (set, batch and delete), confirms a second host cannot take the lease, sends SIGKILL to its own identified test child, verifies real nonempty WAL files, and starts a fresh native Rust process to check exact recovered values. It deliberately sends no close or checkpoint to the killed process. This does not test OS crash, power loss, remote filesystems or multiple simultaneous writers.

To run by hand (always use a fresh, disposable, owned mode-0700 root):

```sh
root=$(mktemp -d)
./treedb-rust-wasi /path/to/treedb.wasm "$root" write
./treedb-rust-wasi /path/to/treedb.wasm "$root" verify
```

## Authority and the Wasm interface

The Rust host acquires a nonblocking Linux exclusive flock on the actual root directory descriptor and preopens that same directory as guest `/`. The guest opens only `/db`. The custom `treedb_host.lease_present` import checks the live preopen owner. The `treedb_host.sync_dir` import only accepts `/` or normalized `/db` paths, opens nested directories relative to the held descriptor without following symlinks, and reports success only after `File::sync_all` succeeds. No cwd, host environment, or network is inherited; runtime diagnostics may go to stderr. The flock coordinates cooperating Rust hosts on this exact root; do not open the same files concurrently by a different tool that ignores this lease. This example is not intended to load an untrusted module.

The Rust code verifies checked copies from and to Wasm linear memory. `treedb_call` returns nonnegative output length, -1 for missing key, or -2 for guest error. The input/output pointer and capacity come from `treedb_buffer` and `treedb_capacity`; guest error text length comes from `treedb_error_len`. Set encodes a pair as little-endian u32 length of each field, followed by the binary key and value. Batch prepends the u32 pair count; scan supplies lower and upper bounds as a pair and returns counted ordered pairs. The `probe` command exercises only lifecycle and import/export ABI; it is not a storage test.

## Benchmark runner

With the same engine and host binaries, run this against a separate fresh private root per trial:

```sh
root=$(mktemp -d)
./treedb-rust-wasi /path/to/treedb.wasm "$root" bench 1024 --echo
```

The benchmark writes `n` individually synced records and another `n` records in 64-row synced batches, then closes and reopens TreeDB within the same Wasmtime instance. It runs one untimed warm pass before each measured read lane: permuted single point reads and groups of 64 point reads on one snapshot per request, using the same permutation. Dense scans return exactly 64 rows from an inclusive start. Every read byte is checked. Both key ranges use 8-byte big-endian absolute indices; value byte `j` is `(key_index*17+j*29+7) & 255`. `n` is a power of 2 from 64 to 65536 (default 1024). Startup includes Wasm read, compilation and initialization; initial open, close-plus-reopen, and final close are reported separately. Throughput counts rows; each batch or scan latency sample measures a whole 64-row request. The optional echo phase is a checked 128-byte round trip to the guest with no database access; it is not a database read or a no-touch call.
