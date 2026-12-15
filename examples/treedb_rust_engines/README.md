# Rust TreeDB vs redb and Fjall

One native Rust caller, three durable embedded engines: TreeDB through the merged
[#6104 C binding](https://github.com/snissn/gomap/pull/6104), redb 5.0.1
(native B-tree) and Fjall 3.1.13 (native LSM). The TreeDB bridge keeps the original
open/close/read/put/128-byte scan unchanged. A separately compiled benchmark
companion adds real deletes, atomic mixed batches, 4-KiB scans and checkpoint.
See [adapter semantics](ADAPTERS.md).

Build from the repository root with Go 1.26, Rust 1.100.1, a C linker,
and Python 3. Run on an explicitly selected block-backed mount. The driver refuses
tmpfs unless used as an explicitly enabled correctness-only smoke.

```sh
root=$(pwd)
bench="$root/examples/treedb_rust_engines"
scratch=$(mktemp -d /path/on/benchmark-volume/treedb-rust.XXXXXX)
mkdir -m 700 "$scratch/build" "$scratch/data"
"$bench/ffi/build.sh" "$root" "$scratch/build/libtreedb_engine_ffi.a"
(cd "$bench"
 cargo +1.100.1 build --release --locked --no-default-features --features native-peers
 cp target/release/treedb-rust-engine-bench "$scratch/build/native-peers"
 TREEDB_C_ARCHIVE_DIR="$scratch/build" cargo +1.100.1 build --release --locked
 cp target/release/treedb-rust-engine-bench "$scratch/build/treedb-cabi")
python3 "$bench/compare.py" "$scratch/build/treedb-cabi" "$scratch/build/native-peers" \
  "$scratch/data" "$scratch/receipt" --engine-source-commit "$(git rev-parse HEAD)" --crash
```

Defaults: 16,384 keys, 1,024 individual updates, 32,768 mixed requests, three
rotated trials at both 128 bytes and 4 KiB. Both executables share the driver source, but the peer process does not link or initialize the Go runtime. Each isolated Rust process uses the
engine's default cache choices. Pure puts use one transaction per synchronous
batch (64 rows); the mixed workload is 90% reads, 8% upserts and 2% deletes in
expectation. There is a verified durable settle, close and reopen between
phases. Reports give both engine-call rates and elapsed phase rates, which also
include deterministic data generation and checking. p50/p99 are per request.
Apparent and allocated bytes are measured after a clean close, not forced
compaction; RSS follows the final reopen and full verification.

Separate optional `--trace` produces sync syscall counts for a small untimed
fixture if strace is installed. `--crash` tests cleanly acknowledged data after
killing the writer process, not after an OS reboot or power loss.

[Hosted results, matrix, resource tradeoffs, and raw evidence](HOSTED-BENCHMARK.md).

[Same-binary default-barrier ext4 replay and raw receipts](DEFAULT-BARRIER-BENCHMARK.md).
