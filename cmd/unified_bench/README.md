# unified_bench

Mongo startup-default comparisons use the standalone
`BenchmarkStandalonePublicIndexedUpdate` in `cmd/mongo_gateway_bench`, through
the product opener and official driver. See its [run instructions and timing
boundary](../mongo_gateway_bench/README.md#standalone-product-opener).
Its Go benchmark text and optional pprof files are standalone artifacts, not
benchprof inputs; no unified-bench schema changes.

The [canonical collection COW companion](../../docs/benchmarks/collections_canonical_benchmark.md#native-cow-companion)
pairs `BenchmarkCollectionShapeInsertBatch` with
`BenchmarkCollectionShapeInsertBatchNativeCOW`. Its separate profiling pass
writes per-cell Go test profile manifests for inspection with `go tool pprof`.

Pool-pressure publication has standalone component controls:

```sh
GOWORK=off go test ./TreeDB/caching -run '^$' -bench '^BenchmarkPoolPressure(PublishSnapshot|CachedSnapshotRead|CachedPolicy)$' -benchmem -cpu=1,4,16 -benchtime=1s -count=3
```

See [the publication runbook](../../docs/benchmarks/pool-pressure-publication.md)
for fresh-process stdout/stderr artifacts, cached-read contention, and the
separate public durable PRIMARY guardrail. These Go outputs/profiles are not
benchprof inputs.

The scoped hosted public Stats diagnostic uses the same public fixture (v2 excludes Close)
on exact base/head binaries (three AB/BA/AB pairs, 250 ms, GOMAXPROCS=1):

```sh
python3 scripts/pool_pressure_stats_diagnostic.py --root "$PWD" --baseline FULL_BASE_SHA --candidate FULL_HEAD_SHA --output /mnt/fast4tb/TASK/pressure-stats-FRESH
```

Its fresh output contains source/runtime/binary hashes, separate stdout/stderr,
command receipts, six chronological rows, quiet-process observations, and a
PASS/FAIL/NULL summary. NULL/failure leaves the product guard unavailable. See
the publication runbook for exact thresholds and CI scope; these standalone
artifacts are not benchprof inputs and do not replace PRIMARY qualification.

Raw value-log frame read amplification has a standalone production-planner
microbenchmark:

```sh
GOWORK=off go test ./TreeDB/caching -run '^$' -bench '^BenchmarkValueLogRawFrameRead$' -benchmem -benchtime=1s -count=3
```

It reports owned sealed-mmap read allocations and CRC bytes/checks per result.
See [the lifecycle runbook](../../TreeDB/docs/spec/value-log-lifecycle.md#13-durable-raw-frame-read-cost)
for its boundaries. Its Go benchmark text/profiles are not benchprof inputs;
use the public native Quicksilver harness for durability and workload guardrails.


Standalone checkpointed point-read allocation/throughput qualification:

```sh
GOWORK=off GOMAXPROCS=4 go test ./TreeDB -run '^$' -bench '^BenchmarkDBCheckpointedValueLogGet$' -benchmem -benchtime=1s -count=5
GOWORK=off GOMAXPROCS=4 go test ./TreeDB/db -run '^$' -bench '^BenchmarkGetVersioned$' -benchmem -benchtime=1s -count=5
```

The public benchmark uses 32,768 keys and 256-byte pointer values, then
checkpoints before timing so the cached API reaches backend capture. `Get` and
`GetUnsafe` return owned copies; `GetAppend` reuses caller storage. Backend
`BenchmarkGetVersioned` measures versioned appends into caller storage. Compare
identical fixtures and commands on the same host at exact source heads; warm
reads are the timed boundary. Output is Go benchmark text. Optional Go test
CPU/allocation profiles must be inspected directly with `go tool pprof`; they
are not `benchprof_results.json` inputs. No unified-bench artifact schema changes.


Side-by-side benchmarks for `HashDB`, `BTreeOnHashDB`, `TreeDB` (cached), Pebble, Badger, and LevelDB.

## Ordinary ColumnGraph lifecycle control (#5338)

`BenchmarkOrdinaryColumnGraphNativeLifecycle4096` is a standalone public
`TreeDB/documentservice` benchmark. It fixes native `command_wal_durable`,
`cow_btree`, one writer, 4096 documents, 128 documents per request and the
original finite limits. It times seed, Optimize and explicit Checkpoint as
separate phases. Setup, observation, complete document/query verification,
original Close and fresh reopen are outside the standard timer. Every sample
must finish these correctness and resource checks before it counts as successful.
The separate [captured-prefix verification controls](../../TreeDB/docs/spec/verification.md)
establish the overlapping graph-handoff mechanism; this benchmark does not force
that schedule or establish a speedup threshold.

The [retained #5338 comparison](../../TreeDB/docs/evidence/native-columngraph-handoff-5338/measured-results.md)
contains the frozen protocol, source/build bindings and all six original samples.
Its fresh-worker Python child-resource accounting provides the whole-process
maximum RSS measurement where GNU time is unavailable; timing ranges overlap.

For the #5338 comparison, use exact baseline
`d7db5409e20412f4dac4e1a3f902484b05e014e1` plus only the identical
`ordinary_columngraph_native_lifecycle_bench_test.go` overlay. Its existing
`shared_cow_write_bench_test.go` helper must match the candidate. Freeze each
arm's complete source identity, intentional overlay and binary hash after
initial validation and before retained measurements. Record the same toolchain,
host, environment and chronological sample order for both arms. If the candidate
is not committed yet, retain its full tracked patch and hashes of every
untracked source file in addition to HEAD; HEAD alone does not bind that binary.

Compile each frozen arm separately from measurement. For example, from that
arm's checkout on Linux:

```sh
lifecycle_out=$(mktemp -d /tmp/gomap-ordinary-lifecycle.XXXXXX)
git rev-parse HEAD > "$lifecycle_out/source-head.txt"
git status --short > "$lifecycle_out/source-status.txt"
git diff --binary > "$lifecycle_out/source.patch"
sha256sum TreeDB/documentservice/ordinary_columngraph_native_lifecycle_bench_test.go \
  TreeDB/documentservice/shared_cow_write_bench_test.go > "$lifecycle_out/harness.sha256"
go version > "$lifecycle_out/go-version.txt"
GOWORK=off GOMEMLIMIT=4GiB GOMAXPROCS=2 go test -c -p 1 \
  -o "$lifecycle_out/lifecycle.test" ./TreeDB/documentservice \
  > "$lifecycle_out/build.stdout" 2> "$lifecycle_out/build.stderr"
lifecycle_build_status=$?
printf '%s\n' "$lifecycle_build_status" > "$lifecycle_out/build.exit-status"
```

Only a successful build can produce a measured sample. Hash that binary and run
one complete load per fresh process, saving the original exit status and both
output streams. Repeat with a fresh sample directory, not `-test.count=3`, for
the predeclared matched samples (for example three pairs in AB/BA/AB order):

```sh
sha256sum "$lifecycle_out/lifecycle.test" > "$lifecycle_out/binary.sha256"
lifecycle_sample=$(mktemp -d "$lifecycle_out/sample.XXXXXX")
GOWORK=off GOMEMLIMIT=4GiB GOMAXPROCS=2 /usr/bin/time -v \
  -o "$lifecycle_sample/process-time.txt" "$lifecycle_out/lifecycle.test" \
  -test.run '^$' -test.bench '^BenchmarkOrdinaryColumnGraphNativeLifecycle4096$' \
  -test.benchtime=1x -test.count=1 -test.benchmem -test.v \
  > "$lifecycle_sample/benchmark.stdout" 2> "$lifecycle_sample/benchmark.stderr"
lifecycle_status=$?
printf '%s\n' "$lifecycle_status" > "$lifecycle_sample/exit-status.txt"
```

Standard `ns/op`, `B/op` and `allocs/op` cover the sum of the three timed phases.
`LIFECYCLE_PHASE` records phase elapsed time, process-wide allocation deltas,
unforced start/end heap samples and the existing COW publication/handoff,
checkpoint and accounting counters. Graph completion is verified and its manifest
is logged after the timed phases; there is no invented graph-build counter.
`LIFECYCLE_CLOSED` reports process heap after both owners close and an untimed GC,
including the retained expected input and shared/runtime caches. GNU time's
maximum RSS covers the entire process, including untimed verification, and is
not a graph-only retained-memory measure. Keep all failed and invalid samples;
report complete successful measurements with their sample count and range.
These Go benchmark logs and process-time receipts are standalone artifacts,
not `benchprof_results.json` inputs. No unified-bench schema or benchprof parser
changes are required.

## Run

For the standalone public MVCC durable singleton point/batch comparison:

```sh
GOWORK=off go test ./TreeDB/mvcc -run '^$' -bench '^BenchmarkCommitAtCommandWALDurableSingleton$' -benchmem -benchtime=1000x -count=5
```

Inline, pointer and oversized cases report `B/op`, `allocs/op` and
frame/sync/checkpoint counters. Output is Go benchmark text; optional Go test
profiles are not benchprof inputs. Use matched fresh-process controls on the
same host for performance acceptance.

- Build: `make unified-bench` (writes `bin/unified-bench`)
- Run: `./bin/unified-bench`
- Or: `go run ./cmd/unified_bench`

`BenchmarkDocumentSnapshotGrowthV1` and `BenchmarkDocumentSnapshotForegroundV1`
in `TreeDB/internal/raftfsm` exercise real FSM export/install and foreground
commits, rather than a unified-bench database adapter. Capture their five leaves
in separate processes with
`scripts/treedb_document_snapshot_evidence.sh OUTPUT_DIRECTORY`. The script
uses `-benchtime=1x -count=1`, records Go test JSON and one CPU/heap profile per
leaf, and saves the source head and Go version from a required clean checkout.
The `DOCUMENT_SNAPSHOT_EVIDENCE` JSON log records the measured phase; process
profiles also include fixture population. These artifacts are not
`unified-bench -profile-dir` outputs.
Growth records use `source_directory_file_bytes_before_export` for the source
directory size before export and `archive_bytes` for the streamed archive size.
Foreground records use `archive_bytes` for the native snapshot size.

### MongoDB gateway Tier 1 hot-path microbenchmark profile

For standalone CPU/allocation profiling of `BenchmarkMongoGatewayTier1HotPaths`
in `TreeDB/mongo_gateway` (covering `OP_COMPRESSED`, covering `count`/`distinct`,
extended update operators, `findAndModify` remove+sort, and retryable-write
replay), plus the TreeDB native-wire microbenchmarks
`BenchmarkNativeRetryWriteCacheReplayZeroAllocs` and
`BenchmarkTreeDBNativeTier1HotPaths` in `TreeDB/nativewire`, run:

```sh
OUT_DIR=/tmp/mongo_tier1_profile scripts/mongo_gateway_tier1_profile.sh
```

To reproduce driver/client runs across native client modes and document formats
(and optionally compare against MongoDB), pass `--client-mode`
(`mongo|native-wire-tcp|native-wire-inproc|direct`), `--document-format`
(`template-v1|bson|json`), `--tier1-phases` (`baseline|all|<csv>`),
`--tier1-ops`, and `--compare-mongo`:

```sh
OUT_DIR=/tmp/native_tier1_profile scripts/mongo_gateway_tier1_profile.sh \
  --client-mode native-wire-tcp \
  --document-format template-v1 \
  --tier1-phases all \
  --tier1-ops 500
```

It emits `tier1_micro_bench.txt`, `tier1_micro_cpu.pprof`,
`tier1_micro_mem.pprof`, `tier1_micro_cpu_top.txt`,
`tier1_micro_alloc_space_top.txt`, `tier1_micro_alloc_objects_top.txt`,
`tier1_native_micro_bench.txt`, `treedb_bench.json`, `treedb_profile/`, and
optional `mongo_bench.json`. These Go test profiles are standalone package
artifacts inspected directly with `go tool pprof`; they are not
`unified-bench -profile-dir` outputs or `benchprof` inputs.

## PRIMARY directory selection

`-treedb-index-primary-directory` is an independent opt-in selector (default
`false`) for `Options.IndexPrimaryDirectory`. A supporting build receives the
actual boolean option. An older build without that option rejects `true` before
opening a TreeDB database or executing its workload; `false` keeps the baseline
path. The benchmark compatibility alias `-profile fast` alone selects
`no_wal_fast` and may attach a PRIMARY arena, but does not enable the separate
PRIMARY directory.

The direct-open `column_store` and `collection_storage` suites (including their
hyphenated aliases) reject this selector before reports, artifacts, or database
opens. They do not use the adapter's options builder. Their default `false`
behavior is unchanged.

For example, build from a clean checkout with the supporting product change and
this harness, then run in a fresh, task-owned database/output directory:

```sh
# Benchmark compatibility alias: fast selects the no_wal_fast production profile.
./bin/unified-bench -dbs treedb -profile fast -test write_seq,batch_write \
  -keys 10000 -treedb-index-primary-directory=true -profile-dir /path/to/fresh-output
```

The stderr banner and single/sweep Markdown reports include PRIMARY selector
evidence for every selected TreeDB adapter, including explicitly selected
`treedb_*` variants and registry aliases. Hidden-only selections retain a clearly
scoped selector report. Full resolved options describe canonical `treedb`;
variant profile/compression overrides are excluded from that full report. The resolved-options text reports `index_primary_directory_requested`,
`index_primary_directory_supported`, and
`index_primary_directory_configured_enabled`. Configured enablement is read from
the constructed options; it is not proof that a measured operation used the
path. Qualify actual routing separately with product operation/path counters.
Benchmark names, profile filenames, and structured artifact schemas are unchanged.

Freeze exact product and harness source identities before retained collection.
Use matched disabled-directory controls for existing public write, batch,
checkpoint, and vacuum regression checks. Older main has no identical enabled
directory baseline: enabled results establish incremental/scaling costs, not
before/after improvement. Results from the `no_wal_fast` production profile do
not establish command-WAL DURABLE or RELAXED contracts; use the appropriate command-WAL adapter/profile
and its contract checks for those claims. Expensive retained collection waits
for independent exact-candidate harness review and landing.

## Guardrail Check (Read Snapshot + Append-Only)

Targeted regression guardrail for append-only writes plus read-heavy snapshot acquisition:

```bash
./scripts/check_read_snapshot_guardrail.sh
```

The script validates that `TestRunBenchmark_ReadSnapshotAppendOnlyGuardrail`
actually ran (to avoid `go test` false-greens when `-run` matches nothing).
It retries once for diagnostics and still fails the job if only the retry
passes, so flaky regressions are surfaced instead of silently passing.

Direct invocation:

```bash
cd /path/to/gomap/cmd/unified_bench
GOWORK=off GOMEMLIMIT=4GiB GOMAXPROCS=2 go test -json -p 1 . \
  -run '^TestRunBenchmark_ReadSnapshotAppendOnlyGuardrail$' -count=1
```

## Reproducibility

- Randomized tests use a per-test PRNG derived from `-seed` so every DB sees the same random key/query sequence.
- The chosen seed is printed to stderr at startup.

## Tests

- `write_seq` — Sequential Write
- `write_rand` — Random Write
- `batch_write` — Batch Write
- `batch_random` — Batch Random
- `batch_delete` — Batch Delete
- `batch_delete_range` — Batch DeleteRange (dense ordered range-delete batches; result table is DeleteRange calls/sec)
- `delete_rand` — Random Delete
- `random_read` — Random Read (`100%` hits default via deterministic `-seed` `readKeyOracle`; fail-closed on misses and validates `len(val) == -valsize`)
- `random_read_mixed` — Random Read (`50%` hits / `50%` misses)
- `random_read_low_hit` — Random Read (`10%` hits / `90%` misses)
- `random_read_miss` — Random Read (`0%` hits / `100%` misses; fail-closed on hits)
- `random_read_parallel` — Random Read (Parallel aggregate throughput)
- `random_read_parallel_acquire_snapshot` — Random Read (Parallel, Snapshot Per Key)
- `random_read_batch` — Random Read (Batch)
- `full_scan` — Full Scan (iterate the full keyspace)
- `prefix_scan` — Prefix Scan (range scans over `[start,end)`, reading both `iter.Key()` and `iter.Value()`; defaults to at least `2,000` queries / `200ms` when `-range-queries` is unset and `-keys >= 100000`)
- `prefix_scan_keys_only` — Prefix Scan (Keys Only; iterates `iter.Key()` without `iter.Value()`)
  - Aliases: `scan` → `full_scan`, `range_scan` → `prefix_scan`, `read_rand` → `random_read`, `read_rand_parallel` → `random_read_parallel`, `read_rand_batch`/`read_random_batch` → `random_read_batch`

`random_read_batch` always exercises value-read paths:
- Uses `GetMany` when available.
- Falls back to per-key `Get` otherwise.
- Any `GetMany`/`Get` error fails the test.
- Missing keys are not treated as benchmark-fatal by default (adapter/API contract). Use `-read-require-hit` to fail fast on misses and validate value lengths.

`batch_delete_range` loads dense sortable keys using the configured `-key-shape` (default `varlen_mixed`) before timing, excludes that load/checkpoint phase from delete timing, then commits configured DeleteRange calls in batches. The main result table reports DeleteRange calls/sec; the `Batch DeleteRange Metrics` section and `benchprof_results.json` also report affected keys/sec, loaded key count, range width, ranges per batch, value size, validation status, and whether each adapter path is native or fallback. TreeDB and Pebble are reported as `native`; LevelDB is `fallback_iterator_delete` because it expands each range into iterator-driven point deletes and should not be treated as native range-delete parity. Because this workload deletes the dense `[0, keys)` keyspace, it is opt-in and is not part of the default `-test all` order; run `-test batch_delete_range` or `-test all,batch_delete_range` when you want it.

## Common flags

- `-profile` benchmark profile preset (see `cmd/unified_bench/profiles.go`):
  - `balanced` (default)
  - `durable` (cross-DB benchmark preset for native synchronous writes on supported adapters, including TreeDB, Badger, LevelDB, and Pebble)
  - `fast` (TreeDB selects production `no_wal_fast`: verified reads and volatile ordinary ACKs; explicit `*Sync`, `Checkpoint`, and clean `Close` seal a durable root. Persistent value-log/outer-leaf assets remain protected. A crash may lose recent volatile writes, never a torn batch or a root with missing references. Independently buffered collection domains do not promise a global ordinary-ACK-order prefix; explicit database boundaries drain registered managers.)
  - `bench_unsafe` (explicit benchmark-only ceiling; TreeDB skips read checksums and has no production durability promise; `unsafe` is its legacy alias)
  - `wal_on_fast` (benchmark-runner relaxed-WAL preset; TreeDB maps this to `command_wal_relaxed` with verified read integrity and the same compression defaults)
  - These names are unified-bench presets shared across database adapters. Native no-sync flags have engine-specific guarantees and are not durability-equivalent. The public TreeDB server profile vocabulary is separate. Public TreeDB servers should use `command_wal_durable`, `command_wal_relaxed`, or `no_wal_fast`; benchmark-only `bench_unsafe` requires an explicit benchmark constructor boundary.
- `-dbs` selects a comma-separated list of DBs. `all` (the default) selects
  the default set. Run `unified-bench -help` to see that set, explicit variants,
  and accepted aliases for your build. Optional adapters appear when compiled
  into the executable.
  - TreeDB variants you can select explicitly include
    `treedb_public_command_wal` (alias `treedb_cached_command_wal`) for the
    public cached `command_wal_v1` path,
    `treedb_backend` for the direct backend path and
    `treedb_backend_command_wal` (alias `treedb_command_wal`) for the direct
    backend `command_wal_v1` path. The command-WAL variants report
    `treedb.command_wal.live_accepted_*`,
    `treedb.command_wal.live_covered_*`, and `treedb.applied_command_lsn`
    stats without scanning WAL segments, so benchmark artifacts can prove that
    typed frames were accepted and covered. Use
    `-treedb-command-wal-stats-scan` only when segment inventory counters such
    as `treedb.command_wal.typed_segments` are required.
  - Downstream adapter evidence should record the resolved TreeDB profile and
    include command-WAL counters plus checkpoint counters. In particular,
    distinguish `*Sync` command-WAL sync cost from explicit
    `Checkpoint()`/`Close()` publication cost; see
    `docs/TREEDB_DOWNSTREAM_VALIDATION.md`.
- `-test` (`all` or CSV): see list above
- `-keys` number of keys (default 100000)
- `-key-shape` deterministic, strictly lexicographically order-preserving key generation shape for non-dataset workloads (default `varlen_mixed`):
  - `varlen_mixed` (**default**): semi-realistic hierarchical varying-length keys (~22–60 bytes) of the form `<13-hex bucket>/<namespace>/<3-hex low12><tail>` with shared prefixes across 4096-key buckets and varying-length tails across consecutive keys
  - `varlen_wide`: longer varying-length hierarchical keys (~47–160 bytes) with the same order-preserving bucket/namespace/tail structure to stress longer key comparisons and B+Tree fanout
  - `hex32`: fixed 32-byte ASCII lowercase hex keys (16-char fixed prefix + 16-char big-endian hex key)
  - `be8`: legacy fixed 8-byte big-endian `uint64` keys (explicit opt-in)
  - `be8_prefix4`: legacy fixed 8-byte keys with 4-byte prefix (`0,0,0,1`) + big-endian `uint32` (explicit opt-in)
- `-keycounts` comma-separated key counts to sweep over (overrides `-keys`)
- `-keyscale` generate keycounts by scale: `log10` or `doubling` (uses `-keys-min` / `-keys-max`)
- `-valsize` value size in bytes (default 128)
- `-val-pattern` value pattern for write tests (including `dataset_write_*`) (`zero|repeat|repeat_tail64|ultra_compressible_repeat|highly_compressible_notail|half_repeat_half_random|medium_compressible_sparse|celestia_height_prefix_fill|random`)
  - Note: dataset-write generation now uses the same normalized behavior as other write tests (legacy pattern names are accepted as aliases, but generation is unified under `makeValuePool`). Reusable dataset key/value fixtures for `dataset_write_*` and `dataset_read_random` are materialized before per-test CPU/allocation/contention profiles and runtime traces start, so those artifacts represent the measured DB loops rather than fixture setup.
- `-val-pool-size` number of distinct values to cycle through for `-val-pattern` (`0` = auto, which resolves to `2048` for non-zero patterns; the run banner reports the effective repeat cycle vs 32 KiB 8-leaf frame window and theoretical per-frame entropy floor)
- `-val-unique` generate unique per-key random tails/values deterministically instead of cycling a fixed value pool (default `false`)
- `-batchsize` batch size (default 8000)
- `-allow-cross-phase-overlap` allow `batch_random` and `batch_write` key ranges to overlap (default `false`: `batch_write` owns `[keys, 2*keys)` and `batch_random` owns `[2*keys, 12*keys)`)
- `-batch-delete-range-width` affected keys per `batch_delete_range` DeleteRange call (default 100)
- `-batch-delete-ranges-per-batch` DeleteRange calls per `batch_delete_range` batch commit (default 100)
- `-batch-delete-range-validate` validate after measured deletes that loaded dense keys were removed (excluded from delete timing)
- `-batch-delete-range-refill` reload deleted dense keys after measured deletes/validation so later tests see the dataset (excluded from delete timing)
- `-read-workers` number of goroutines for `random_read_parallel` and `random_read_parallel_acquire_snapshot` (default `GOMAXPROCS`)
- `-read-require-hit` fail read benchmarks (`random_read*`, `random_read_batch`) on misses and validate value length matches `-valsize`
- `-read-hit-rate` target hit rate in `[0.0, 1.0]` for `random_read`, `random_read_parallel`, `random_read_parallel_acquire_snapshot`, and `random_read_batch` (`-1` = use each test's canonical target)
- `-range-queries` number of prefix/range queries (default 200)
- `-range-span` number of keys per range (default 100)
- `-leveldb-block-compression` LevelDB: block compression mode (`default|on|off|both`)
- `-leveldb-block-size` LevelDB: table block size in bytes (default 4096)
- `-yogadb-nosync` YogaDB: disable MEMWAL/VLOG fsync on ordinary writes (`OmitMemWalFsync`; `-profile durable` defaults this to `false`, while `fast`, `wal_on_fast`, and `bench_unsafe` default it to `true`)
- `-yogadb-cache-mb` YogaDB: interval cache size in MiB (default `1024`; `<=0` uses YogaDB's default `32 MiB`)
- `-yogadb-defer-allow-reads` YogaDB: defer `db.AllowReads()` until the first read/single-key operation instead of calling it immediately on open

### YogaDB Adapter, Process Isolation, and Post-Run Compaction

- **`yogadb` adapter (`-dbs ...,yogadb`):** Registered as an opt-in adapter on
  non-Windows builds (`//go:build !windows`). Select it explicitly via `-dbs`,
  for example `-dbs treedb,pebble,yogadb`. It supports batches, range scans,
  native `DeleteRange`, `Checkpoint` (`Sync`), and `CompactStorage`
  (`VacuumVLOG` + `VacuumKV`).
- **`-isolate-db-processes`:** Runs each selected DB in an isolated child
  process and merges the per-DB JSON payloads back into one combined summary
  report. Use this for uncontaminated `PeakRSS`, `LiveRSS`, `HeapAlloc`,
  `HeapInuse`, GC, and per-test `B/op` & `allocs/op` comparisons across engines.
  - Unsupported flag combinations (rejected before running): `-suite`,
    `-profile-dir`, `-blockprofile`, `-mutexprofile`, and `-trace` (suites and
    global process-level profile/trace artifacts require single-process mode or
    separate per-DB invocations).
- **`-compact-after-run`:** Invokes `kvstore.Compactor` (`CompactStorage`) on
  every capable DB after the benchmark tests complete (including TreeDB, Pebble,
  LevelDB, and YogaDB) and prints a **Compaction & Disk Summary** table with
  `DB`, `Supported`, `Pre-Compact`, `Post-Compact`, `Saved`, and `Compact (ms)`.
- **Memory & Allocation Summary Tables:** Every run reports:
  - **Memory Usage Summary:** post-GC end-of-run `HeapAlloc`, `HeapInuse`,
    `LiveRSS`, `PeakRSS`, and `Mode` (`isolated` when running a single DB or
    with `-isolate-db-processes`, `shared` otherwise).
  - **Per-Test Allocations (B/op, allocs/op):** per-test, per-DB Go heap
    allocation deltas captured via `runtime.ReadMemStats`.

Example isolated multi-engine comparison with post-run compaction:

```sh
./bin/unified-bench -dbs treedb,pebble,yogadb -profile wal_on_fast -keys 100000 -valsize 256 -isolate-db-processes -compact-after-run # benchmark preset (TreeDB uses command_wal_relaxed)
```

### Badger, LevelDB, and Pebble write durability

The preset sets the native sync policy for ordinary `Set`, `Delete`, and
`Batch.Commit`. Each cell lists policy for point writes / batch commits.

| Preset | Badger | LevelDB | Pebble |
| --- | --- | --- | --- |
| `durable` | sync / sync | sync / sync | sync / sync |
| `fast`, `wal_on_fast`, `bench_unsafe` (or `unsafe`) | relaxed / relaxed | relaxed / relaxed | relaxed / relaxed |
| `balanced` or omitted | relaxed / relaxed | relaxed / relaxed | sync / relaxed |

An explicit `-badger-nosync`, `-leveldb-nosync`, or `-pebble-nosync` overrides
the preset for that engine. Set it to `true` for relaxed point and batch
writes or `false` for synchronous writes. LevelDB and Pebble always request
sync on explicit `CommitSync`. Badger uses its database-wide `SyncWrites`
setting for both commit methods. A sync request uses the selected engine's
native persistence semantics.

### TreeDB Main Knobs

- `-treedb-chunk-size` TreeDB: pager chunk size in bytes (default `256KiB`)
- `-treedb-flush-threshold` TreeDB (cached): flush threshold in bytes (default 64MB)
- `-treedb-maintenance-mode` TreeDB maintenance preset (`normal|bench`)
- `-treedb-memtable-mode` TreeDB memtable implementation override
- `-treedb-index-optimizations` TreeDB profile-style index optimization bundle
- `-treedb-index-outer-leaves-in-vlog` TreeDB: store outer leaves in `leaf_vlog`
- `-treedb-leaf-page-read-cache-entries` TreeDB: outer-leaf read cache entries for leaf pages stored in the value log (`0`=default/env, `<0`=disable)
- `-treedb-leaf-page-read-cache-write-admission` TreeDB: write-side outer-leaf read-cache admission policy (`immediate|adaptive`; default preserves immediate admission)
- `-treedb-prefer-append-alloc` TreeDB: prefer append allocation over freelist reuse
- `-treedb-force-value-pointers` TreeDB: force all values into the value log
- `-treedb-value-log-threshold` TreeDB: inline-vs-pointer threshold
- `-treedb-vlog-compression` TreeDB: value-log compression mode (`default|off|block|dict|auto`). Benchmark-fast profiles (`fast`/`no_wal_fast`, `bench_unsafe`) default to `block` with `lz4` (32 KiB balanced ordinary-value raw-frame cap); WAL-enabled production profiles (`durable`/`command_wal_durable`, `wal_on_fast`/`command_wal_relaxed`) default to dictionary-free `block` with `zstd` (8 KiB balanced ordinary-value raw-frame cap, live outer-leaf flushes use fast LZ4 while `CompactStorage` repacks outer leaves with ZSTD, no background dictionary training or auto-selector overhead); pass `auto` or `dict` explicitly to enable runtime auto-selection or dictionary training.
- `-treedb-vlog-block-codec` TreeDB: block codec (`snappy|lz4|zstd`; `fast`/`no_wal_fast`/`bench_unsafe` default to `lz4`, `durable`/`command_wal_durable`/`wal_on_fast`/`command_wal_relaxed` default to `zstd`). When `-treedb-vlog-compression=auto`, this is the forced block-mode/default block codec, not proof that auto selected that codec; use the value-log codec summary and `treedb.cache.vlog_auto.*` stats for actual per-frame selection.
- `-treedb-vlog-auto-policy` TreeDB: value-log auto policy (`balanced|throughput|size`)
- `-treedb-vlog-generation-policy` TreeDB: generation policy (`default|off|hot_warm_cold`)

### TreeDB Advanced Tuning

These are mainly for experiments and should usually be left at engine defaults:

- `-treedb-vlog-compression-autotune`
- `-treedb-vlog-dict-*`
- `-treedb-vlog-rewrite-*`
- `-treedb-flush-build-*`
- `-treedb-flush-admission-policy=auto|explicit|off` (auto defaults to the admitted hardware-aware span-native/backlog path; off is the rollback and reports `reason=policy_off`, selected concurrency `0`, span-native `false`, and backlog coalescing `false`)
- `-treedb-flush-apply-concurrency`, `-treedb-flush-apply-min-*`, and `-treedb-journal-lanes` (auto apply defaults to detected physical cores capped by `GOMAXPROCS` and 8, with `min(GOMAXPROCS,8)` fallback when physical cores are unknown; default journal/value-log lanes are coalescing-safe; configured apply/lane values preserve c4/c8/c16/lane experiments)
- `-treedb-flush-apply-span-native` (M10 span-native apply/reducer override for eligible exact point spans; auto enables when admitted)
- `-treedb-flush-span-run-target-planning` (diagnostic/default-off read-only target-leaf planning for canonical flush runs)
- `-treedb-flush-backlog-coalescing*` (M11 bounded adaptive backlog coalescing controller; auto enables when admitted, byte/op budgets are soft pre-next-memtable limits)
- `-treedb-max-queued-memtables`, `-treedb-slowdown-backlog-seconds`, `-treedb-stop-backlog-seconds`

Benchmark reports include resolved TreeDB options and selected stats for `flush_admission.policy`, `admitted`, `reason`, configured/requested concurrency, selected/effective concurrency, concurrency cap reason, defaulting, `GOMAXPROCS`, physical cores, span-native enablement, and backlog-coalescing enablement. `reason=unsafe_durability` is the expected auto decline when WAL-off durability is allowed; support triage should treat that the same as `policy_off` for the span-native/backlog path, while preserving the caller's configured concurrency in the report for reproduction.

Use `./bin/unified-bench -h` for the full grouped TreeDB advanced flag list.

### TreeDB value-log codec matrix

For #2194-style codec characterization, use the matrix harness to run `auto`,
`off`, `block/snappy`, and `block/lz4` with one shared dataset shape per value
pattern:

```bash
RUN_DIR=/tmp/treedb_vlog_codec_matrix_$(date +%Y%m%d_%H%M%S) \
  scripts/treedb_vlog_codec_matrix.sh
```

Defaults cover `zero`, `celestia_height_prefix_fill`,
`half_repeat_half_random`, and `random` patterns with
`dataset_write_random,batch_random,random_read_parallel,full_scan,prefix_scan`.
Set `KEYS`, `VALSIZE`, `BATCHSIZE`, `READ_WORKERS`, `TESTS`, `PATTERNS`, and
leaf-mmap environment variables to match the policy matrix under review. Final
codec/default decisions must rerun this after #2190 frame grouping is merged or
explicitly deferred.

### Additional Common Flags

- `-treedb-max-queued-memtables` TreeDB (cached) max queued immutable memtables before applying backpressure flush (`0`=default, `<0`=disable)
- `-treedb-slowdown-backlog-seconds` TreeDB (cached) start backpressure when queued backlog exceeds this many seconds of flush work
- `-treedb-stop-backlog-seconds` TreeDB (cached) block writers when queued backlog exceeds this many seconds of flush work
- `-treedb-max-backlog-bytes` TreeDB (cached) absolute cap on queued backlog bytes
- `-treedb-writer-flush-max-memtables` TreeDB (cached) max memtables a writer will help flush per op
- `-treedb-writer-flush-max-ms` TreeDB (cached) max time (ms) a writer will help flush per op
- `-treedb-iter-debug` print prefix scan iterator timing + debug stats
- `-treedb-iter-debug-limit` max per-query debug lines to print (default 20)
- `-treedb-maintenance-ops-per-coalesce` TreeDB: ops-per-coalesce maintenance budget (`0`=default, `<0`=disable budget)
- `-treedb-bg-vacuum-interval` TreeDB: background index vacuum interval (0=disabled)
- `-treedb-bg-vacuum-span-ppm` TreeDB: background index vacuum span ratio threshold (ppm), `0`=default
- `-treedb-allow-unsafe` TreeDB: allow unsafe durability/integrity options (required for unsafe toggles)
- `-column-store-asset-read-integrity` column-store typed asset hot-read integrity for `-suite column_store` physical paths (`verify|cached_verify|skip_checksums`). `cached_verify` verifies each immutable typed asset ref once per process cache entry, then skips repeated hot-read CRC for that ref; post-verification file corruption may go undetected until cache eviction or process restart. `skip_checksums` skips hot-read CRC. Both relaxed modes require `-treedb-allow-unsafe`; when unset, `-treedb-disable-read-checksum` also disables typed column-asset hot-read CRC verification for the suite.
- `-treedb-vlog-dict` TreeDB: value-log dict compression mode (`default|on|off|both`)
- `-treedb-vlog-rewrite-min-segment-age-ms` TreeDB: minimum source segment age for online generational rewrite (`0`=default)
- `-treedb-vlog-dict-frame-encode-level` TreeDB: dict frame zstd encoder level (`engine|fastest|default|better|best|all|<int>`)
- `-treedb-vlog-dict-frame-entropy` TreeDB: dict frame entropy mode (`engine|on|off|both`)
- `-seed` PRNG seed for randomized tests (default 1; `0` = time-based)
- `-keep` keep temp DB directories after run
- `-settle-before-scans` close+reopen DBs before `full_scan`/`prefix_scan` to measure scan performance on a “settled” (fully flushed) state
- `-progress` live table updates to stderr (default true)
- `-format` output format: `table` or `markdown`
- `-cpuprofile` write per-test CPU profiles to `<prefix>_<test>_<db>.pprof`
- `-cpuprofile-tests` restrict CPU profiling to a CSV list of tests (e.g. `random_read,batch_random`)
- `-allocsprofile` write per-test allocation delta profiles to `<prefix>_<test>_<db>.pprof` (analyzable with `-sample_index=alloc_space|alloc_objects`)
- `-allocsprofile-tests` restrict allocation profiling to a CSV list of tests
- `-allocsprofilerate` allocation sampling rate in bytes for `runtime.MemProfileRate` (default `524288`)
- `-checkpoint-cpuprofile` write per-checkpoint CPU profiles to `<prefix>_checkpoint_<test>_<db>.pprof`
- `-checkpoint-cpuprofile-tests` restrict checkpoint CPU profiling to a CSV list of tests
- `-profile-dir` write all profile outputs into one directory (auto-sets defaults for `-cpuprofile`, `-allocsprofile`, `-checkpoint-cpuprofile`, `-blockprofile`, `-mutexprofile`, `-trace`; explicit flags still win). Also emits `benchprof_results.json` and `benchprof_results.md`, then automatically runs `benchprof` in-process. Profile artifacts default to `-path-label native-fastpath`; pass `-path-label oracle` for explicit oracle/comparator captures, `-path-label m8-m14-10mm-gate` for the #2768+ mandatory span-run gate shape, `-path-label span-native-default-gate` for the default span-native production closeout matrix, or `-path-label span-native-read-scan-guardrail` for settled read/scan guardrails tied to that closeout. For TreeDB, the markdown includes selected flush/apply stage counters (`treedb.cache.flush_apply.*`, `treedb.flush_apply.*`, including publish prepare/final-install splits), raw span-native route and public-command-WAL fallback counters (`treedb.raw.span_native.*`), leaf-log lane summary counters (`treedb.cache.leaf_log_lanes.*` aggregates plus raw preserved lane keys), M8 span-run proof counters (`treedb.cache.flush_span_run.*`, `treedb.flush_apply.span_run.*`, `treedb.flush_apply.span_native.*`), ordered-root span-native proof counters and triage rows (`treedb.publish.ordered_root_delta_group.span_native.*`), checkpoint split counters, and a value-log codec summary with actual auto/write-mode/outer-leaf codec selection and block frame-K counters.
- `-treedb-cache-stats-before-reads` print select `treedb.cache.*` stats before read/scan tests (treedb only)
- `-blockprofile`, `-mutexprofile` write global profiling artifacts to files and also emit per-test contention delta profiles in the same directory (`block_<test>_<db>.pprof`, `mutex_<test>_<db>.pprof`) when the computed delta is non-empty
- `-trace` write runtime execution trace to file
- `-max-wall` abort the run if wall time exceeds this duration (guardrail; `0` = disabled)
- `-max-rss-mb` abort the run if RSS exceeds this many MiB (guardrail; `0` = disabled; Linux-only)
- `-checkpoint-between-tests` force a best-effort durability checkpoint between tests (DBs that support `Checkpoint()`), and also once after the final test so end-of-run disk usage reflects a settled state
- `-checkpoint-settle-before-tests` comma-separated checkpoint labels that should first wait for TreeDB queue/background debt to drain before checkpointing (for example `random_read`, `post-run`, or `all`; explicit labels must match the selected test order or the run fails); useful for immediate-vs-settled checkpoint comparisons without changing production behavior
- `-checkpoint-settle-timeout` maximum wait for `-checkpoint-settle-before-tests` (default `10m`)
- `-vacuum-between-tests` vacuum supported DBs between tests (implies `-checkpoint-between-tests`; TreeDB uses `VacuumIndexOnline`)
- `-treedb-vlog-rewrite-after-run` run the full TreeDB `CompactStorage` path after the run and report before/after disk usage + the data directory path; the flag name is kept for compatibility
- `-treedb-vacuum-after-vlog-rewrite-run` run offline TreeDB index vacuum after `-treedb-vlog-rewrite-after-run` before final reporting (disable explicitly with `-treedb-vacuum-after-vlog-rewrite-run=false`)
- `-compact-after-run` invoke `kvstore.Compactor` (`CompactStorage`) on all capable DBs after the benchmark run and emit the `Compaction & Disk Summary` table
- `-isolate-db-processes` run each selected DB in an isolated child process and merge results into one combined summary (uncontaminated `PeakRSS`/`LiveRSS`/`HeapAlloc`/`HeapInuse` and per-test `B/op`, `allocs/op`; cannot be combined with `-suite`, `-profile-dir`, `-blockprofile`, `-mutexprofile`, or `-trace`)
- `-checkpoint-every-ops` force a best-effort durability checkpoint every N ops during write-heavy tests (DBs that support `Checkpoint()`)
- `-checkpoint-every-bytes` force a best-effort durability checkpoint every N approx bytes during write-heavy tests (DBs that support `Checkpoint()`)
- `-suite` named suite:
  - `geth_hot_kv` — 30k-key raw-KV proxy for geth/Nitro hot database behavior: sequential point write, random read, full iteration, and dense `DeleteRange`; defaults to `treedb_public_command_wal,pebble,leveldb` with random 128-byte values and reports a compact #2392-style summary. Use `scripts/treedb_geth_hot_kv_bench.sh` for the standard unified-bench wrapper. For the integrated geth `node.OpenDatabase` / `ethdb` benchmark and key/value/batch matrix, use `benchmarks/geth_hot_kv/testdata/treedb_nitro_soak.go` via `scripts/treedb_geth_hot_kv_matrix.sh`.
  - `readme` — generates the README graphs + sweep tables
  - `churn` — churn + settled scans (`treedb,leveldb`)
  - `churnvacuum` — churn + settled scans, then index compaction and scan again
  - `flushdrain` — write burst → checkpoint boundary → read; prints checkpoint timing (TreeDB-focused). Use `-flushdrain-checkpoint-max=<duration>` to fail the suite if the checkpoint before `random_read` exceeds your latency target.
  - `flushthrash` — forces a small TreeDB flush threshold; catches flush thrash / runaway backlog regressions
  - `bigkeys_guard` — small TreeDB flush threshold + large keycount, with wall/RSS caps for CI guardrails
  - `longmix` — long-ish mixed workload + settle boundary with fragmentation reports
  - `sload_readheavy` — settled point reads with value-log pointers + forkchoice-style batch commits
  - `maintenance_budget` — sweep TreeDB maintenance K values; reports checkpoint time vs index size, recommends K
  - `column_store` — native TreeDB column-store benchmark/artifact suite; writes stage-separated throughput, parity, byte-accounting, manifest/recovery, `column_store_results.{json,md,html}`, `benchprof_results.{json,md}`, and `insights.{md,json,html}` when `-profile-dir` is set
  - `collection_storage` — TreeDB collection storage-mode comparison suite across retained-document, typed-row-asset, typed-column-part, hybrid, and vector-typed-column layouts; writes semantic-comparability metadata, per-workload correctness/telemetry, `collection_storage_results.{json,md,html}`, `benchprof_results.{json,md}`, and `insights.{md,json,html}` when `-profile-dir` is set
- `-outdir` output directory for suite artifacts (plots/images; used by `-suite readme`)

## Standard Profile Workflow (`benchprof`)

Use `-profile-dir` so all profiles and ops outputs are captured in one place.
This example uses unified-bench's `fast` preset, selecting production
`no_wal_fast` for TreeDB. Use `bench_unsafe` only for an explicit unsafe ceiling.

The profile examples below use this host's `/mnt/fast4tb` mount. Verify that it
is mounted and writable before running them. On other machines, replace that
prefix with an existing writable data directory; for the collection recipe,
set `RUN_DIR` to a directory on that filesystem. Keep captures on a filesystem
with enough free space for the database and profiles.

```bash
OUT=$(mktemp -d /mnt/fast4tb/gomap_profiles_XXXXXX) || exit 1
BENCH_PROFILE=fast # cross-DB benchmark preset, not a TreeDB server profile

./bin/unified-bench \
  -dbs treedb \
  -keys 800000 \
  -profile "$BENCH_PROFILE" \
  -checkpoint-between-tests \
  -test random_write,random_delete,random_read,full_scan,prefix_scan \
  -profile-dir "$OUT" \
  -path-label native-fastpath \
  -progress=false

# Optional: rerun the analyzer separately; -profile-dir already runs it.
./bin/benchprof -profiles-dir "$OUT"
```

This writes:
- `benchprof_results.json` / `benchprof_results.md`
- `cpu_<test>_<db>.pprof`
- `allocs_<test>_<db>.pprof`
- `block_<test>_<db>.pprof` (when non-empty delta)
- `mutex_<test>_<db>.pprof` (when non-empty delta)
- `checkpoint_cpu_checkpoint_<test>_<db>.pprof`
- `block.pprof`, `mutex.pprof`, `trace.out`
- `insights.md`, `insights.json`, `insights.html` (from `benchprof`)

For TreeDB runs, `benchprof_results.json` also preserves selected TreeDB stats
under `runs[].treedb_stats`, including ordered-root/root-apply, value-log mmap
read counters, and generic plus leaf-specific mmap sealed-budget caps used by
raw-engine review gates. Per-engine snapshots also preserve the opened database's
`treedb.profile.resolved`, `treedb.durability_mode`,
`treedb.vlog.read_integrity`, `treedb.profile.bench_unsafe`, and
`treedb.cache.memtable_mode` when exposed. These are actual instance facts,
separate from requested flags and pre-open report configuration. Missing fields
remain missing; an explicit memtable override does not establish the default.
Checkpoint-enabled runs also export
`runs[].checkpoint_durations_seconds`; selected settled runs export
`runs[].checkpoint_settle_seconds`; and TreeDB checkpoint snapshots are preserved
under `runs[].checkpoint_treedb_stats` so immediate-vs-settled checkpoint rows can
use the checkpoint-local `*_last` counters even if a final no-op checkpoint runs
before end-of-run stats are captured. Selected mmap read display fields prefer the backend
`treedb.vlog.mmap_read.*` family over cache aliases so counts and ratios come
from one source family. The `collection_storage` suite also
adds `runs[].collection_workloads` entries with stable mode/workload names,
semantic-equivalence flags, correctness-validation status, asset-byte splits,
and materialization / typed-column / vector counters for `benchprof` rendering.

### Interpreting storage and completion time

For fixed work, a faster run can reach its endpoint with less elapsed time for
background cleanup. Report physical allocated storage at the original endpoint,
and, where available, distinguish reachable data, cleanup debt, and deliberate
preallocated reserve. Compare like durability and logical work, matched
idle/maintenance observations and sustained-load behavior; include maintenance
I/O, CPU and effects on foreground latency when material. Do not assume idle
cleanup actually occurs or reserve is returned: demonstrate the lifecycle.
A substantial measured speed win may justify an explicitly accepted, bounded
space tradeoff when the workload and applicable acceptance gates permit it.
Preserve the original endpoint and any failed gate; do not exclude required
maintenance or silently relax correctness, durability or agreed thresholds.

### Focused collection insert compression profile

To investigate TreeDB collection `InsertBatch` throughput and value-log
compression allocations, run from the repository root after checking the output
filesystem as described in the standard profile workflow above:

```sh
RUN_DIR=/mnt/fast4tb/treedb_insert_compression_profile_$(date +%Y%m%d_%H%M%S) \
  scripts/treedb_insert_compression_profile.sh
```

The script runs the short-lived `BenchmarkCollectionShapeInsertBatch` insert
shape for template-v1 collections on the native fast path. It captures default
value-log compression under `auto/`, optionally a compression-off ceiling under
`off/`, and writes `benchstat_auto_vs_off.txt` if `benchstat` is installed.
Primary artifacts include `auto/collections_report.md`,
`auto/collections_cpu.pprof`, `auto/collections_cpu_top.txt`,
`auto/collections_mem.pprof`, and `auto/collections_mem_top.txt`. These Go test
profiles are standalone artifacts, not benchprof inputs.

Useful overrides: `COUNT=1 BENCHTIME=1000x RUN_COMPRESSION_OFF=false` for a
smoke run; `INDEXES_REGEX='0|1|2|3'` for all current insert index counts; and
`RUN_TIMED_CPU=true` to additionally capture the timed CPU-only profile.

### Standalone CompactStorage profiling

`TestCompactStorageProfileWorkload` in `TreeDB/compact_storage_bench_test.go`
profiles `DB.CompactStorage` on two deterministic multi-pass workloads
(`LeafHeavy_150k` and `Mixed_80k`, skipped under `-short`):

```sh
COMPACT_CPU_PROFILE=/tmp/compact_profile \
  GOWORK=off go test ./TreeDB -run '^TestCompactStorageProfileWorkload$' -count=1 -v
go tool pprof -top /tmp/compact_profile_LeafHeavy_150k.pprof
go tool pprof -top /tmp/compact_profile_Mixed_80k.pprof
```

Setting `COMPACT_CPU_PROFILE=<prefix>` writes per-workload CPU profiles to
`<prefix>_LeafHeavy_150k.pprof` and `<prefix>_Mixed_80k.pprof` (scoped around
`CompactStorage`, excluding fixture setup and final close) while `-v` logs
per-phase wall times (`PHASE`) and before/after byte summaries (`SUMMARY`).
These Go test CPU profiles and logs are standalone package profiling artifacts
inspected directly with `go tool pprof`; they are not `unified-bench -profile-dir`
outputs or `benchprof` inputs, and no unified-bench artifact schema or benchprof
parser changes apply.

## Collection Storage Suite

Use `collection_storage` to compare logical TreeDB collection workloads across
first-class storage layouts without relying on ad-hoc collection benchmarks. The
suite builds the same deterministic JSON document fixture for every mode,
optionally checkpoints and reopens each DB before reads, then times only the
selected workload loops after a correctness pass. `-profile balanced` is accepted
as a durable alias; unsafe profiles are rejected because the suite is intended as
a comparable storage-mode gate.

Stable mode names:

- `document_only` — full retained JSON document, no typed-storage owners.
- `typed_row_asset` — declared scalar fields owned by typed row assets.
- `typed_column_part` — declared scalar fields owned by typed column parts.
- `hybrid_document_row`, `hybrid_document_column`, `hybrid_row_column`,
  `hybrid_document_row_column` — explicit hybrid retained-payload/typed-owner
  layouts.
- `vector_typed_column` — scalar row owners plus a typed-column float32 vector
  field and column-graph vector index.

Stable workload names:

- `insert_batch`, `point_get`, `predicate_scan`, `aggregate`,
  `vector_search_smoke`, `mixed`.

Unsupported combinations fail closed in the report: for example,
`vector_search_smoke` is marked unsupported for scalar-only modes instead of
silently comparing a different workload shape. If a selected workload has no
supported selected mode (for example `-collection-storage-modes document_only
-collection-storage-workloads vector_search_smoke`), the command exits with a
clear semantic error.

```bash
OUT=$(mktemp -d /tmp/gomap_collection_storage_profiles_XXXXXX)
BENCH_PROFILE=durable # cross-DB benchmark preset, not a TreeDB server profile

./bin/unified-bench \
  -suite collection_storage \
  -dbs treedb \
  -profile "$BENCH_PROFILE" \
  -keys 10000 \
  -batchsize 1000 \
  -collection-storage-modes all \
  -collection-storage-workloads all \
  -profile-dir "$OUT" \
  -path-label native-fastpath \
  -progress=false
```

Collection-storage flags:

- `-collection-storage-modes` CSV mode subset (`all` by default).
- `-collection-storage-workloads` CSV workload subset (`all` by default).
- `-collection-storage-query-count`, `-collection-storage-point-get-count`.
- `-collection-storage-selectivity`, `-collection-storage-cardinality`,
  `-collection-storage-payload-size`, `-collection-storage-field-count`.
- `-collection-storage-vector-dims`, `-collection-storage-vector-top-k`,
  `-collection-storage-include-final-fetch`. When final fetch is enabled, the
  default vector response shape is `projection_without_embedding` via
  `ProjectionOrientedVectorDocumentFetchPreset`; add
  `-collection-storage-vector-full-documents` only for explicit
  full-document/embedding-echo comparison rows.
- `-collection-storage-checkpoint-reopen` to include the durability/recovery
  boundary before read workloads (default true).
- `-collection-storage-asset-read-integrity` (`verify|cached_verify|skip_checksums`;
  relaxed modes require `-treedb-allow-unsafe`).

The suite writes:

- `collection_storage_results.json`, `collection_storage_results.md`,
  `collection_storage_results.html`
- `benchprof_results.json`, `benchprof_results.md`
- `insights.md`, `insights.json`, `insights.html`
- configured runtime profiles, including
  `cpu_collection_storage_treedb_collection_storage.pprof`,
  `allocs_collection_storage_treedb_collection_storage.pprof`,
  `checkpoint_cpu_checkpoint_collection_storage_treedb_collection_storage.pprof`,
  `block.pprof`, `mutex.pprof`, and `trace.out`

## Column Store Suite

Use `column_store` as the canonical native TreeDB column-store benchmark entry
point. It measures the production column-enabled collection manifest/control
path, durable command-WAL publication, isolated physical column assets, planner
diagnostics, parity, byte accounting, and executable row-store / B-tree /
physical-column labels with a deterministic JSONBench-shaped fixture.
`-profile balanced` is accepted as a standard benchmark preset for the column
store suite, so the unified-bench default still exercises the durable gate. The runnable
execution labels are `row_store_baseline`, `b_tree_index_baseline`,
`serial_column_scan`, `aggregate_metadata`, and `parallel_column_scan`.
The `aggregate_metadata` path uses typed aggregate metadata for q1, q4b, and
q5_metadata where those assets are available; the other synthetic query shapes
reroute to serial physical scans. `sum_time_second_of_day_square` is an
arbitrary-expression lane that must visit typed `time_us` cells unless a future
planner explicitly maintains a matching generated expression or aggregate.

```bash
OUT=$(mktemp -d /tmp/gomap_column_store_profiles_XXXXXX)
BENCH_PROFILE=durable # cross-DB benchmark preset, not a TreeDB server profile

./bin/unified-bench \
  -suite column_store \
  -dbs treedb \
  -profile "$BENCH_PROFILE" \
  -keys 100000 \
  -batchsize 1000 \
  -profile-dir "$OUT" \
  -path-label native-fastpath \
  -column-store-path row_store_baseline \
  -progress=false
```

Use `-column-store-query q3` or a comma-separated subset such as
`-column-store-query q2,q3,q4b,sum_time_second_of_day_square` when collecting
query-isolated 100K-1M row CPU/allocation profiles. Omit it, or pass `all`, for
the default full q1-q5/q5_metadata/expression suite. Duplicate query names are
rejected so benchprof tables and artifact labels stay unambiguous.

Use `-column-store-first-touch-after-open` when collecting the secondary
`first_touch_after_open` lane. It closes the warmed reopened DB after the main
query pass, then reopens the DB and collection once per selected query and
records separate `first_touch_queries` rows with reopen/open time included in
`prepare_setup_duration_ms`. The primary `queries` rows remain the
`one_shot_end_to_end` lane.

Column-store non-column retained payloads default to `semantic-stream-v1` so the
production storage-parity path uses retained semantic-stream side-root blocks.
Use `-column-store-retained-payload-encoding template-v1`, or set
`TREEDB_COLUMN_STORE_RETAINED_PAYLOAD_ENCODING=template-v1`, to run the legacy
template-v1 retained-payload path for comparison. `b_tree_index_baseline` still
keeps full retained JSON so that index-baseline comparisons remain unchanged.

The suite writes:

- `column_store_results.json`, `column_store_results.md`, `column_store_results.html`
- `benchprof_results.json`, `benchprof_results.md`
- `insights.md`, `insights.json`, `insights.html`
- configured runtime profiles, including `cpu_column_store_treedb_column_store.pprof`, `allocs_column_store_treedb_column_store.pprof`, `checkpoint_cpu_checkpoint_column_store_treedb_column_store.pprof`, `block.pprof`, `mutex.pprof`, `trace.out`, and the query-phase delta `block_column_store_treedb_column_store.pprof` / `mutex_column_store_treedb_column_store.pprof` when those profile classes produce non-empty deltas

Column-store JSON and Markdown insert statistics include physical-entry lookup
probes, comparisons, and admissions so scale runs can verify that indexed
root-publication lookup is active and bounded.

`column_store_results.json` includes `query_mode` and `metadata_mode` labels on
query rows and a `jsonbench_cells` matrix for the in-repo synthetic
JSONBench-shaped fixture. Each cell records the external-facing label
(`row-scan`, `column-direct`, `column-prepared`, `column-direct-metadata`, or
`column-prepared-metadata` when the mode exists), query name, sort layout,
storage source, direct/prepared mode, metadata-vs-data path, compression mode,
mutation mode, retained-payload policy, typed storage owner, row count, result
hash, and reconstruction/full-data caveats. Prepared cells are collected in a
separate `jsonbench_cell_report` stage after query-phase profiles finish, so the
query CPU/allocation profiles and `BenchmarkColumnStoreSuite*` query-loop
benchmarks remain scoped to the original measured query loop. These rows are
gomap-local smoke coverage. The external `snissn/JSONBench` harness owns
full-data retained-JSON/reconstruction parity (#2117) and apples-to-apples
storage accounting (#2118), so headline ClickHouse/full-data claims require a
fresh external JSONBench run against the selected gomap dependency.

PR descriptions for column-store milestones should paste the command, row count,
profile, forced path, q1-q5/q5_metadata/expression rows/sec, MiB/sec, ns/row,
planner time, scan time, reduce time, worker count, scheduled/skipped granules,
cache hit/miss counters, materialized-row count, parity status, storage source,
fallback reason, manifest root name/id, active manifest generation/checksum,
byte accounting, manifest/recovery identity, and the generated HTML artifact
paths. If a forced physical column path is not implemented yet, the PR must call that out
explicitly and include the fail-closed evidence. The suite reports measured
`column_asset_bytes` from the isolated `column_assets/` tree after physical
assets are published, plus explicit `column_asset_store_bytes`,
`primary_index_bytes`, `ordinary_value_vlog_bytes`, and `leaf_vlog_bytes` splits
so M12+ evidence does not confuse typed column assets with row value-log,
leaf-log, or primary-index storage. `durable_storage_bytes_wal_excluded` is the
steady-state comparison label: it subtracts only valid command WAL segment files
named `wal/commit-l<lane>-<seq>.log` (numeric lane, non-zero sequence) from
`db_total_bytes`, while durable `value_vlog`, `leaf_vlog`, `index.db`, column
assets, and manifest/control bytes remain included. `retained_payload_bytes`
reports the row/remainder payload for the selected path; physical paths that
strip declared columns into column assets should report less retained payload
than the source JSONBench document bytes. With `semantic-stream-v1`,
`retained_payload_bytes` includes primary locator bytes plus the retained
semantic-stream side-root block bytes.

For post-V1 production-vs-experiment attribution, use the slope harness:

```bash
RUN_DIR=/tmp/treedb_column_store_slope_$(date +%Y%m%d_%H%M%S) \
  KEYCOUNTS=10000,100000,500000 \
  ROUTED_PATHS=serial_column_scan,aggregate_metadata,parallel_column_scan \
  scripts/treedb_column_store_slope_profile.sh
```

The harness builds `unified-bench`, runs routed production `column_store` cases
into per-keycount/per-path profile directories, captures direct production
package benchmarks for the TCPA asset scanner / collection scanner / query
adapter, and writes `summary.tsv` plus `summary.md`. Use the generated HTML
reports for review.

## Notes

TreeDB is a cached engine (memtable + background flush). If you run long write-heavy phases and then measure `random_read`/scans immediately, the results can be dominated by background flush work (“flush debt”).

Recommended:

- For *settled read/scan performance*: use `-checkpoint-between-tests` or `-settle-before-scans`.
- For *mixed workload under flush debt*: keep defaults and optionally enable `-treedb-cache-stats-before-reads` to see queue/backlog stats.

### Repro: mixed vs settled reads (TreeDB)

Mixed (reads under flush debt; intentionally stressful):

```bash
BENCH_PROFILE=fast # cross-DB benchmark preset, not a TreeDB server profile

go run ./cmd/unified_bench -dbs treedb -profile "$BENCH_PROFILE" -keys 900000 -valsize 128 -batchsize 1000 \\
  -test sequential_write,random_write,dataset_write_random,dataset_write_sorted,batch_write,batch_random,batch_delete,batch_small_seq,random_delete,random_read \\
  -treedb-cache-stats-before-reads -progress=false
```

Settled (reads after a durability boundary):

```bash
BENCH_PROFILE=fast # cross-DB benchmark preset, not a TreeDB server profile

go run ./cmd/unified_bench -dbs treedb -profile "$BENCH_PROFILE" -keys 900000 -valsize 128 -batchsize 1000 \\
  -test sequential_write,random_write,dataset_write_random,dataset_write_sorted,batch_write,batch_random,batch_delete,batch_small_seq,random_delete,random_read \\
  -checkpoint-between-tests -progress=false
```

### Repro: compression matrix (TreeDB dict + LevelDB block compression)

Run TreeDB twice (dict on/off) and LevelDB twice (block compression on/off) in one invocation:

```bash
BENCH_PROFILE=fast # cross-DB benchmark preset, not a TreeDB server profile

./bin/unified-bench -test batch_write,random_write,batch_delete -dbs treedb,leveldb -profile "$BENCH_PROFILE" -keys 4000000 -format markdown \\
  -treedb-force-value-pointers \\
  -treedb-vlog-dict both \\
  -leveldb-block-compression both
```

To sweep dict-frame encoder knobs (zstd level × entropy coding), use:

```bash
BENCH_PROFILE=fast # cross-DB benchmark preset, not a TreeDB server profile

./bin/unified-bench -test batch_write -dbs treedb -profile "$BENCH_PROFILE" -keys 1000000 -format markdown \\
  -treedb-force-value-pointers \\
  -treedb-vlog-dict on \\
  -treedb-vlog-dict-frame-encode-level all \\
  -treedb-vlog-dict-frame-entropy both
```

### Repro: random read parallel sweep

Run `random_read_parallel` with separate worker counts:

```bash
BENCH_PROFILE=fast # cross-DB benchmark preset, not a TreeDB server profile

./bin/unified-bench -dbs treedb,leveldb -profile "$BENCH_PROFILE" -keys 500000 -test random_read_parallel -read-workers 1 -progress=false
./bin/unified-bench -dbs treedb,leveldb -profile "$BENCH_PROFILE" -keys 500000 -test random_read_parallel -read-workers 2 -progress=false
./bin/unified-bench -dbs treedb,leveldb -profile "$BENCH_PROFILE" -keys 500000 -test random_read_parallel -read-workers 4 -progress=false
./bin/unified-bench -dbs treedb,leveldb -profile "$BENCH_PROFILE" -keys 500000 -test random_read_parallel -read-workers 8 -progress=false
```

For public MVCC writes with early snapshots, use the standalone
`BenchmarkAdaptiveMVCCSnapshotCommandWAL` in `TreeDB/caching`:

```sh
GOWORK=off go test ./TreeDB/caching -run '^$' -bench '^BenchmarkAdaptiveMVCCSnapshotCommandWAL$' -benchtime=2240x -count=5 -benchmem
```

It reports allocation bytes/counts, throughput, selection samples/reasons, and
command-WAL counters for relaxed/durable profiles and adaptive/fixed modes.
Use fixed counts >=1120; separate `-cpuprofile`/`-memprofile` runs are Go test
profiles for `go tool pprof`, not benchprof inputs. See `cmd/benchprof/README.md`.

`-test all` now includes `random_read_parallel` and `random_read_parallel_acquire_snapshot` in the output table:

```bash
BENCH_PROFILE=fast # cross-DB benchmark preset, not a TreeDB server profile

./bin/unified-bench -dbs treedb,leveldb -profile "$BENCH_PROFILE" -keys 500000 -test all -read-workers 4 -format markdown -progress=false
```

### Public exact-key MVCC iteration diagnostic

```sh
GOWORK=off go test ./TreeDB/mvcc -run '^TestVersionIterationExactKeyFixture$' -count=1
GOWORK=off go test ./TreeDB/mvcc -run '^$' -bench '^BenchmarkVersionIterationExactKey$' -benchmem -benchtime=1x -count=1
```

The smoke exercises depths 1/8/64 over 128 logical keys and eight populated
shards, with non-exact timestamps and full open/seek/owned-consume/close cost.
The M1 fixture selects `VersionIteratorOptions.ExactKey`; a before/after packet
must declare the baseline's original logical `key` to `key+NUL` selection and
retain both fixture identities. Results and ownership work are equivalent;
canonical bounds and shard-local source opens are the intended difference.
FrozenQueue and PublishedRoot exclude setup; Interleaved includes eight
singleton replacements per completed read. `observe=false/true` isolates the
existing default-disabled iterator diagnostic switch. Cached cut/source metrics
exclude the public backend-only snapshot fast path. Heap end and sampled maxima
are process-wide (including setup); flush counters exclude cleanup/drain. See
`TreeDB/docs/spec/verification.md` section 10.4 for counter denominators.

For retained timing, select one leaf per fresh process, freeze the source/runtime
identities, host, toolchain, benchtime/count, matched AB/BA order and exclusion
policy before collection, and keep profiles in separate runs. Go benchmark text
and optional Go test profiles are standalone artifacts, not benchprof inputs or
rows of the matched TreeDB/Badger decision matrix. This harness does not alter
unified-bench producer filenames or the benchprof parser contract.

## Standalone accepted partition cost profiles

`TestMultiOwnerTCPAcceptedDisjointRetained100KV1` in `TreeDB/nativewire`
writes ten cumulative sampled allocation profiles when the comparative cost
opt-in is enabled: `accepted-cost-local-before.pprof`,
`accepted-cost-local-after.pprof`, and
`accepted-cost-node-{0,1,2,3}-{before,after}.pprof` (eight daemon files).
These standalone Go test profiles are **not benchprof inputs** and are not
`unified-bench -profile-dir` outputs. Retain all ten files with the 516 JSON
receipts, source/input pins and sampling-rate/boundary metadata.

After harness review/landing, exact-source freeze and runner admission, use
a reviewed retained-input descriptor and its independently pinned SHA256.
The descriptor must retain the accepted M3/source/DB provenance; the checksum
does not replace those guards. Use absolute input/receipt paths, create a fresh
receipt directory and run once
inside the admitted 8 GiB, zero-swap scope with the pinned offline toolchain:

```sh
mkdir -m 700 "$PARTITION_RECEIPTS"
unset GOMAP_FIXED_PEER_COST_SETUP_PREFLIGHT_V1
GOWORK=off GOMAXPROCS=4 GOFLAGS='-p=2 -mod=readonly' \
  GOMAP_SELECTED_LIVE_FIXTURE="$PARTITION_INPUT" \
  GOMAP_SELECTED_LIVE_FIXTURE_SHA256="$PARTITION_INPUT_SHA256" \
  GOMAP_SELECTED_LIVE_RECEIPTS="$PARTITION_RECEIPTS" \
  GOMAP_ACCEPTED_COMPARATIVE_COST_V1=1 \
  go test ./TreeDB/nativewire \
    -run '^TestMultiOwnerTCPAcceptedDisjointRetained100KV1$' \
    -count=1 -timeout=750s -v
```

Inspect each matched pair directly, for example
`go tool pprof -sample_index=alloc_space -base BEFORE.pprof AFTER.pprof`;
repeat with `alloc_objects`. Run analysis under runner admission as well.
Two GCs flush samples outside search timers. Differences include background,
observer and profile/control work; they are statistical estimates, not exact
query/navigation/merge costs. Instrumented timings and global allocations are
not an apples-to-apples comparison with older uninstrumented samples.
See [the full observation contract](../../docs/benchmarks/treedb_partition_accepted_cost_diagnostic.md)
for framed-byte/RSS boundaries, validation and retained-collection limits.

### Live partition canonical search cost

`BenchmarkVectorIndexPartitionLiveCanonicalSearchV1` measures one pinned live
partition domain with 16 base and 16 delta nodes, TopK 4 and EfSearch 16, at
2 and 128 dimensions. Fixture and pin creation are outside timing;
`SearchDomainV1` query preparation, candidate scoring and result allocations
are included. Compare identical benchmark source and options on both revisions:

```sh
GOWORK=off GOMAXPROCS=2 GOFLAGS='-p=1 -mod=readonly' \
  go test ./TreeDB/collections -run '^$' \
    -bench '^BenchmarkVectorIndexPartitionLiveCanonicalSearchV1$' \
    -count=5 -benchtime=500ms -benchmem -timeout=75s
```

Retain raw Go benchmark output (`ns/op`, `ops/s`, `B/op`, `allocs/op`, and
`scorecalls/op`) with source and runner identities. For a separate CPU capture,
use `-count=1 -benchtime=3s -cpuprofile=cpu.pprof -o collections.test` and
inspect `go tool pprof -top collections.test cpu.pprof`. These standalone Go
profiles are not benchprof inputs or `unified-bench -profile-dir` artifacts.

### MVCC ownership allocation diagnostic

`BenchmarkMVCCOwnership` compares public GetAt, borrowed inspection and owned
version collection at widths 8/16/4096/32768 and depths 1/8/64, with ordinary
and forced-pointer routing. Ordinary large values can use automatic pointers.
Setup/checkpoint are excluded; completed reads, validation, final owned output
allocations and Close are charged. Iterator rows include matched clock samples
and report `first_entry_ns/op` alongside complete-consumption ns/op. Baseline
source without EntryView uses Entry for inspection, dispatching once per opened
iterator. Existing Filtered benchmarks remain traversal guards.

```sh
GOWORK=off go test ./TreeDB/mvcc -run '^$' -bench '^BenchmarkMVCCOwnership$' -benchmem -benchtime=1x -count=1
GOWORK=off go test -c -o /tmp/mvcc-ownership.test ./TreeDB/mvcc
GOMAP_MVCC_RETAINED_OUTPUTS=1 /tmp/mvcc-ownership.test -test.run '^TestMVCCRetainedOwnedOutputs/width=8/pointers=false$' -test.v
```

The first command is fixture smoke, not retained performance acceptance. Use the
same fixture source on base/head binaries and predeclare measured rows/repeats
before collection. Run each retained-output width/routing subtest in a fresh
process. It validates 4096 outputs after Store/DB closure and two GCs, retains
them with KeepAlive, and logs raw heap gauges and equal payload bytes. Transferred
payloads retain the whole envelope backing allocation and its allocator size
class; slice-capacity reduction cannot reduce that live storage. Lower B/op
alone does not establish lower retained heap or throughput. These Go test
artifacts/profiles are standalone diagnostics, not benchprof inputs.

### Value-log mixed-frame decode reuse

This standalone package benchmark alternates compressed 64 KiB/4 KiB frames
through the shared bounded decoder, warming codecs before the timer. It reports
Go benchmark text with ns/op, MB/s, B/op, allocs/op, `backing_allocs/op`, and
`scratch_cap_B` (one buffer's apparent capacity, not process RSS).

```sh
GOWORK=off go test ./TreeDB/internal/valuelog -run '^$' \
  -bench '^BenchmarkValueLogDecodeFrame(Alloc|MixedReuse)$' \
  -benchmem -count 5
GOWORK=off go test ./TreeDB -run '^$' \
  -bench '^BenchmarkDBValueLogGet$/^Get$' -benchmem -count 5
```

Keep the same benchmark source on baseline and candidate and serialize timed
captures. The public owned-Get benchmark is a separate guardrail; scratch
allocation reduction alone does not prove faster reads. These are Go test
outputs, not unified-bench profile-dir artifacts or benchprof inputs. No
profile parser or on-disk format changes are required. See the
[typed-storage performance guide](../../TreeDB/docs/guides/typed-storage-performance.md#persistent-value-log-decode-scratch).

### Owned persistent value-log reads

The standalone `BenchmarkFileReadAppendOwned` and
`BenchmarkDBOwnedValueLogRoute` compare cache copies, decode, OS-cache-warm
open/map/read/close, and ordinary public owned Get. The capture also runs landed
`BenchmarkFileReadAppendCompressedFallback`,
`BenchmarkValueLogRandomReadGroupedFrame_ReadUnsafeTo`, and
`BenchmarkDBValueLogGet/Get` and `/GetAppend` guardrails.

Prepare the source/binaries/fixture described in the
[retained packet](../../docs/benchmarks/treedb_owned_values_20261001/README.md), then run:

```sh
bash docs/benchmarks/treedb_owned_values_20261001/qualify.sh FROZEN_CAPTURE_DIR
```

It writes fresh-process Go benchmark text, separate `/usr/bin/time -v` RSS text,
and source/fixture hash inventories. These are standalone artifacts, not
unified-bench profile-dir output or benchprof inputs.

The final shared mmap publication repair has a separate
[95-cell qualification and 20-cell repair control](../../docs/benchmarks/treedb_owned_values_20261001/repair-9ab02b48/README.md).
It adds `BenchmarkOwnedMmapBudgetDenied512` and
`BenchmarkOwnedMmapConcurrentFirstAdmission` in an identical test-only overlay.
Retained stdout, stderr and time-v RSS are separate streams; source/binary/fixture
hashes and successful process statuses are checked. Prepare a new reviewed
freeze following that packet, then run:

```sh
bash docs/benchmarks/treedb_owned_values_20261001/repair-9ab02b48/inputs/qualify-mmap-repair.sh NEW_FROZEN_CAPTURE_DIR
```

Ordinary pointer Get improves in that bounded comparison; capped nil fallback
and OS-warm first-map lifecycle costs increase and remain explicitly disclosed.
The earlier packet retains its original source identities.

### Main-cache memory/placement workflow

`BenchmarkMemoryBudgetWorkflow` is a fixed public load/checkpoint/read/GC/update/
reopen workflow. Its dedicated capture freezes existing main leaf/frame cache
limits in five 64 MiB combined configured-budget splits, with two value sizes
and pointer thresholds. It records phase allocations, full Stats owners,
heap/RSS/mapping observations and filename-level logical storage bytes.

```sh
GOWORK=off go test ./TreeDB -run '^TestMemoryBudgetFixture$' -count=1
python3 scripts/treedb_memory_budget_capture.py self-check
```

Use the [memory-budget runbook](../../docs/benchmarks/treedb_memory_budget/README.md)
for the prepare/run/validate commands and external source/overlay/binary freeze.
An 8,192-key pilot is unretained; full cells use 250,000 keys in fresh processes
and wait for the reviewed harness to land. Configured cache bytes are not equal
physical RAM. These standalone package benchmark packets/logs are not
unified-bench profile-dir artifacts or benchprof inputs.

## TreeDB algorithm-work package harness

The standalone `BenchmarkAlgorithmSparseUpdates` and `BenchmarkAlgorithmGetMany`
use public TreeDB APIs without unified-bench adapters. Their fixed-work boundary,
counter-only overlay, artifact units, and reproduction commands are documented in
[`docs/benchmarks/treedb_algorithm_work_20261001`](../../docs/benchmarks/treedb_algorithm_work_20261001/README.md).
These package-test profiles are not benchprof inputs.
Its `capture.py prepare|capture|validate` flow retains an external source/dependency/
toolchain/binary freeze and separately hashed `stdout.log`/`stderr.log`; internal
visit diagnostics use a separate overlay binary and cannot enter timed captures.

`BenchmarkAlgorithmSparseUpdatesSnapshotRotations` adds one checked public
snapshot/read/close per acknowledged batch. It emits
`algorithm-work-snapshot-rotations-v1` packets with snapshot counts and
`snapshot_ns`, using the same freeze and raw artifact format. After review,
landing, preparation and coordinator runner grant, select it explicitly:

```sh
python3 docs/benchmarks/treedb_algorithm_work_20261001/capture.py capture \
  --source "$PWD" --prepared /tmp/algorithm-prepared \
  --output /tmp/algorithm-snapshot-rotations-eligibility --family snapshot-rotations \
  --grant COORDINATOR_EXCLUSIVE_GRANT --freeze-sha256 "$NORMAL_FREEZE_SHA"
```

### Saved-home leaf-generation plan profiles

From the repository root, pass a closed split-leaf `application.db` or `maindb`
and a separate new or empty output directory whose parent already exists.

```sh
LEAFGEN_PLAN_PROFILE_COUNT=3 scripts/leafgen_plan_profile.sh /path/to/application.db /path/to/artifacts/leafgen-plan
```

The script reads the saved store in place and runs each case in a fresh Go test
process. `BenchmarkLeafGenerationPlanRetainedSourceReopen_SavedHome` measures
the first backend plan on a fresh read-only owner each iteration. Go's timer
and reported allocations exclude Open and checked Close. The filesystem page
cache can remain warm. `BenchmarkLeafGenerationPlanCached_SavedHome` warms the
plan cache with an untimed call on the same owner. To measure a reused owner
with live-stats invalidation on each iteration, run the historical selector
separately.

```sh
TREEDB_LEAFGEN_PLAN_FIXTURE=/path/to/application.db GOWORK=off \
  go test ./TreeDB/db -run '^$' -bench '^BenchmarkLeafGenerationPlan_SavedHome$' -benchmem
```

Each script case writes `bench_{reopen,warm}.txt`, `cpu_{reopen,warm}.pprof`,
`allocs_{reopen,warm}.pprof`, and their CPU, alloc-space, and alloc-object top
reports. Go test CPU and heap profiles cover the whole process, including Open
and Close. Inspect them with `go tool pprof` and the supplied `treedb_db.test`.
The unified-bench `-profile-dir` and benchprof input formats are separate.
Historical `*_persisted.*` captures used a copied fixture and a reused owner.
The legacy writable cases require a disposable `TREEDB_LEAFGEN_PLAN_WORK_FIXTURE`.
Saved production profiles come from `format.json`. The tool rejects `bench_unsafe`.

### Leaf point lookup microprofiles

Capture `BenchmarkLeafPointMetadata`, `BenchmarkLeafCommonPrefixSuffixSearch`
(`TreeDB/node`) and `BenchmarkPointValueMetadata` (`TreeDB/tree`) sequentially in
fresh Go test processes:

```sh
RUN_DIR=/tmp/treedb_point_lookup_profiles scripts/treedb_point_lookup_profile.sh
# Bounded artifact smoke check; this does not measure throughput:
BENCHTIME=1x RUN_DIR=/tmp/treedb_point_lookup_smoke scripts/treedb_point_lookup_profile.sh
```

The default is `BENCHTIME=200ms`, count 1, with `GOWORK=off`. Each benchmark family
writes `<name>.txt` (Go benchmark stdout/stderr), `<name>.test` (test binary),
`<name>_cpu.pprof`, `<name>_allocs.pprof`, and matching `_cpu_top.txt` /
`_allocs_top.txt` reports. Names are `node_metadata`, `node_search`, and
`tree_metadata`. `source-head.txt`, `source-status.txt`, `source-diff.patch`,
`go-version.txt`, and `settings.txt` record source/toolchain provenance.
Profiles include fixture setup and the whole test process; compare unprofiled
benchmark timing separately. These standalone Go profiles are **not benchprof
inputs** or unified-bench profile-dir artifacts; inspect them with `go tool pprof`.

## Canonical Quicksilver workflow

The [canonical Quicksilver workflow](../../docs/benchmarks/treedb_quicksilver_workflow/README.md)
reuses the package fixture and main-cache freeze for explicit public read/update
phases. Its JSON/raw logs and standalone Go profiles have their own schema;
they are not unified-bench profile-dir artifacts or benchprof inputs.

The standalone Quicksilver workflow packet also retains40 (pilot8)
WriteSync-only update acknowledgement samples, a separate fixed-present owned
Get concurrent reader, and explicitly scoped process IO counters. See
[its measured boundaries](../../docs/benchmarks/treedb_quicksilver_workflow/README.md);
these package packets are not benchprof profile-dir artifacts.

## Quicksilver shaped KV workload

The native `-suite quicksilver` uses the ordinary database registry and adapters.
It measures a local KV workload, without reproducing Cloudflare replication.
The default `realistic` fixture loads 3M varied namespace/hostname/opaque keys
and a seeded mixture of variable-size structured/opaque values. It supports
primary/holdout mixtures, uniform/1%/20% working sets, independently selected
miss percentages, exact distinct-access accounting and mutation bursts.
See [the generic workload contract](QUICKSILVER.md) for flags, generation,
compressibility sampling, correctness, allocation and durability boundaries.
`random4k` (100k random 4 KiB values) and `structured256` (250k compressible
256-byte values) retain historical fixed keys, seed and trace. `-keys` bounds
all cases for smoke runs.

```sh
GOWORK=off go build -o bin/unified-bench ./cmd/unified_bench
# durable is the cross-DB benchmark preset; TreeDB resolves command_wal_durable.
GOMAXPROCS=8 ./bin/unified-bench -suite quicksilver -dbs treedb -profile durable
# The cross-DB preset keeps aggregate counts fixed; reader width and GOMAXPROCS are independent.
GOMAXPROCS=8 ./bin/unified-bench -suite quicksilver -dbs treedb -profile durable \
  -read-workers 32 -quicksilver-case structured256
# Bounded correctness/profile rehearsal (not a throughput qualification).
OUT=$(mktemp -d /tmp/quicksilver_profiles_XXXXXX)
# durable is the cross-DB benchmark preset.
GOMAXPROCS=4 ./bin/unified-bench -suite quicksilver -dbs treedb -profile durable \
  -keys 8192 -read-workers 4 -quicksilver-reads 65536 \
  -quicksilver-duration 200ms -profile-dir "$OUT"
./bin/benchprof -profiles-dir "$OUT"
```

The workflow loads groups of 1000 keys, checkpoints, closes/reopens, and
performs 50,000 deterministic untimed warmup reads. `-quicksilver-commit=auto`
resolves to ordinary batch Commit for realistic and CommitSync for historical
cases; `ordinary|sync` explicitly choose the API. Native adapter durability
remains engine-specific. The realistic case also performs a full initial
reopen oracle before warmup. Each fixed phase executes
**2,000,000 aggregate operations**, including reader-count remainders: hits,
misses, and mixed requests (realistic defaults to 90% absent; historical cases
keep 10 misses/1 hit). Default 4 readers each reuse a snapshot for 64 owned
`Get` reads. `-quicksilver-read-batch=1` uses ordinary owned `DB.Get`; larger
values require `ReadSnapshotter` and fail clearly when unavailable. The current
LevelDB adapter is unsupported, including `leveldb_block_comp_on`,
`leveldb_block_comp_off`, and ordinary Get mode: its checkpoint closes/reopens the live DB handle while
Quicksilver readers are active. Selections containing LevelDB (including `all`)
fail before any engine opens or loads data; select supported engines explicitly
or exclude LevelDB. `Batcher` and `Checkpoint` are also required. Unsupported engines and unknown registry
names fail instead of disappearing from the selected set. LMDB remains optional:
`GOWORK=off go build -tags lmdb -o bin/unified-bench ./cmd/unified_bench`. Its
normal adapter provides owned snapshot reads and a force-sync checkpoint; the
suite pins write-batch creation through commit/close to one OS thread. LMDB
selections accept at most 126 read workers, its default reader-slot limit, for
both snapshot and ordinary Get modes. Wider selections fail before any engine
opens or loads data; the suite allows up to 1024 workers for other engines.

RocksDB is optional: install the native RocksDB headers/shared library, then
`GOWORK=off CGO_ENABLED=1 go build -tags 'lmdb rocksdb' -o bin/unified-bench ./cmd/unified_bench`
and select `-dbs treedb,lmdb,rocksdb`. The `rocksdb` adapter uses the native C API,
64 MiB write buffer, 64 MiB LRU block cache, 10 bits/key whole-key Bloom filters,
Snappy compression, checksum verification and synchronous WAL writes (including
ordinary `Set`/batch `Commit`). Its checkpoint waits for a native flush while
preserving the live DB handle and read snapshots. Close snapshots before their
DB owner. `Name`/stats report the build-time header version; use a matching shared
library and record its package version in benchmark provenance. Go allocation
metrics exclude RocksDB's native allocations; reported cache/memtable properties
are current engine observations, not peak RSS or a total native-memory budget.

Concurrent mixed readers run for `-quicksilver-duration` (default 4s). A paced
writer processes `-quicksilver-updates` distinct mutation targets (default
min(40,000,keys)) in groups of up to 1000, checkpointing at four quarter intervals (up to four when
smoke runs have fewer batches). The reference's 7919 permutation stride is kept
when coprime to the key count, otherwise the next coprime stride is reported.
Historical cases update all targets once; realistic rotates updates, deletes,
inserts and four separately committed overwrite generations. Actual operation
and commit counts appear in the detailed report. Every measured read validates
absence or identity/length/permitted generation. Final
checkpoint/close/reopen is followed by byte-for-byte verification of **every**
surviving/inserted value and **every** miss domain. Errors cancel and join all readers and
the writer before owner close. Failed suite DBs are retained with their path in
the error; successful DBs are removed unless `-keep` is supplied.

Optional `-quicksilver-churn-rounds 2` adds bounded write/automatic-maintenance
characterization after the ordinary measured phases and final reopen proof.
It reuses one cached public TreeDB owner across rounds. The default
`-quicksilver-churn-shape full-refresh` restores the whole original population
and repeats deleted-key preparation, retaining the existing stress workload.
`-quicksilver-churn-shape sparse` restores only original update/delete/overwrite
targets before the same mutation sequence; it excludes insert targets and leaves
setup deletes absent. Inserts repeat existing disjoint identities in both shapes.
Each round checkpoints, pauses (default `-quicksilver-churn-pause 6s`), and runs
the full oracle. No automatic maintenance is forced.
Only realistic cached public TreeDB supports it; rounds are bounded to 1..32
and pauses to positive durations up to 1m, checked before loading. The additive
`maintenance_churn` result separates write/checkpoint/pause/proof wall time,
engine stats, Go heap, supported RSS and exact final files after clean close.
It labels the shape and repeated insert semantics, counts restored keys/commits,
and timestamps existing memory snapshots with `captured_at_unix_nano`.
Each round also records `pause_started_unix_nano` and `pause_finished_unix_nano`
at the actual pause boundaries; `pause_seconds` retains the monotonic elapsed
duration. The collector rejects unordered/out-of-round boundaries or a wall
versus monotonic duration difference above 1 millisecond. These stamps identify
the quiet interval for co-timed RSS observations; apply the frozen boundary
exclusion and require actual interior samples before claiming quiet residency.
They add no maintenance work and do not change phase/profile names.
Ordinary `final_files` remains the census before the ordinary final reopen;
timed reads, report fields and phase artifact names keep their existing meaning.
Whole-process HWM, block/mutex and trace include enabled rounds. This is a
short characterization, not a steady-state bound or a performance win.
See [capture configuration and method limits](../../docs/benchmarks/treedb_quicksilver_workflow/README.md#unified-generic-maintenance-characterization).

After closing the workload process and running offline maintenance, reuse the
same full value/miss oracle with `-quicksilver-verify-dir <retained-data-dir>`.
Select exactly one `-dbs` engine and supply the original case, mixture, seed,
key count and update count (plus the same TreeDB format/profile settings).
This mode opens an existing nonempty directory, verifies the final state and
closes it; it does not load, mutate or checkpoint a new workload. Normal engine
open/recovery and close behavior still apply, so this is not a read-only open.
Supported engines are TreeDB, LMDB and RocksDB; a nonempty engine database
marker is required before the factory opens. Profiling outputs are rejected.
Stdout is a single JSON object marked
`verification_only`, with the effective fixture and verified counts. A missing
or empty directory, oracle mismatch or close failure makes the command fail.
The ordinary suite and its profile artifact names remain unchanged.
The native capture script also accepts an optional boolean `keep` per cell
(default false), validating that the retained database is under its recorded
working database directory.

Use `-quicksilver-measure-dir <retained-data-dir>` to measure the operator-selected
final fixture after maintenance without loading or restoring it. Supply one
supported engine, the original realistic fixture flags, and the same format,
profile, compression and CRC settings. A nonempty marker is required before
open; full expected value bytes/misses and a live-key census must pass before
any workload writes. The same oracle runs after the final checkpoint/reopen.
The JSON labels this retained state and the **idempotent repeated writer**:
insert identities already exist and are SET again, so its insert count describes
scheduled mutations rather than newly inserted data. Deleted original hit targets
advance to surviving originals; the deleted miss class includes both setup and
mutation deletes. Actual hit/miss and distinct counts reflect those identities.
The existing owned `Get`, snapshot batching, paced writer and ACK behavior apply.
The supplied directory survives success, cancellation and failure even without
`-keep`. Churn and verification-only modes cannot be combined with measurement.
An initial checkpoint/load/reopen is absent and reports zero; canonical read and
final checkpoint profile filenames remain unchanged. Explicitly requesting an
initial checkpoint profile in this mode fails. Use separate profile output paths.

The native capture plan accepts `churn_shape` with enabled churn and an absolute
`measure_dir` for retained measurement. Each retained directory may appear once
per plan (one repeat); prepare independent copies for separate cells. Validation
binds its canonical path, registered flags, effective fixture, oracle counts and
zero setup timings, and requires hits to match present requests in all retained
phases. It expects no initial checkpoint profile for this mode.

Optional per-cell `rss_sample_interval_ms` (integer 1..60000) records co-timed Linux
`/proc` RSS, anonymous, file and shared-memory bytes in `rss_samples.jsonl`, with
absolute start/end timestamps and a sampling summary. Keep the same interval for
comparisons. The small `scripts/owned_process_rss.py` helper also accepts a
caller-validated native `treemap` command directly; callers retain responsibility
for source/binary attestation. It samples only its owned binary or the direct
`/usr/bin/time -v` child matching that binary's inode/device, and reaps the owned
launch on cancellation/failure. No unrelated process is sampled. Zero samples or
observation errors fail capture validation and retain artifacts. Sample maxima
are not process HWM: raw `/usr/bin/time -v` stderr remains separate. Observation
work belongs to capture overhead, not a product improvement claim.

The suite prints its effective settings banner on stderr and a JSON array on
stdout. With `-profile-dir`, benchprof prints artifact notices on stderr and
also writes detailed `quicksilver_results.json` and canonical
`benchprof_results.json/md`, then requires benchprof `insights.json/md/html`, including a point-read throughput
table. The unsafe TreeDB adapter uses the distinct `TreeDB (bench_unsafe)`
label in engine columns, results, stats, and checkpoint maps, so selecting it
alongside `treedb` preserves both variants.
The JSON records actual fixture/workers/GOMAXPROCS/stride, phase counts, latency
quantiles/max, load/checkpoint/reopen/update timings, full proof counts, engine
stats before/after phases, actual relative-file logical sizes, and registered
CLI flag values. Phase after-stats include the joined writer, while process
MemStats metrics cover the reader interval. Registered flags include values
unused by this suite; its `config` is authoritative. File lengths are not allocated
filesystem blocks.
Explicit generic workload/sweep flags that cannot apply are rejected; engine
options, profiles, `-max-wall`, `-max-rss-mb` and profiling controls remain usable.

CPU and allocation artifact phase names are `quicksilver_hits`,
`quicksilver_misses`, `quicksilver_mixed`, and `quicksilver_concurrent`.
`-cpuprofile-tests` and `-allocsprofile-tests` select these exact names. Checkpoint
CPU artifacts use `quicksilver_initial` and `quicksilver_final`, selectable with
`-checkpoint-cpuprofile-tests`. The concurrent CPU capture includes writer and
checkpoint work only while it overlaps the readers: per-engine CPU captures
stop after reader join, before quantile sorting and writer drain. A slow final
writer batch or checkpoint can drain after that capture ends. Allocation delta
profiles finish after writer drain and quantile sorting, and also include phase
orchestration, stats and summary work. Update/checkpoint timings, composition
time and final reopen proof still cover the completed writer. Shared `block.pprof`,
`mutex.pprof`, and `trace.out` cover the **entire suite across all selected
engines**, including setup and verification; they are process observations.

`seconds` measures reader-group completion, and ops/sec uses that interval.
`composition_seconds` separately includes checked writer drain, stats capture,
and CPU profiler shutdown when enabled.
Latency includes owned Get and periodic snapshot close/acquire; max covers all
successful reads. Samples use the reference's xor-mixed 1/4 fixed-phase and 1/16
concurrent schedule, capped at 1,000,000 aggregate samples per phase. Quantiles
are empirical samples, not a production SLO. Once a reader fills its share of
the sample budget, its quantiles retain earlier samples; maximum still covers
the entire successful read window. Process MemStats deltas and
normalized B/op/allocs/op cover the reader interval, including engine background
activity and, in the concurrent phase, writer work overlapping the readers.
Writer tail drain after reader join is outside these process metrics. They
exclude fixture creation, quantile sorting and profiler stop; they are not
isolated engine allocations.
Historical fixtures hold 65,536 IDs and both present/absent keys (4,718,592
bytes); realistic uses full-run PCG streams and 128-byte key scratch per reader.
All cases hold one 8,000,000-byte sample buffer and setup-allocated exact distinct
bitmaps, whose capacity is reported. Realistic also holds one byte/key mutation
state. No
whole payload corpus or per-read key allocation is retained. Small goroutine,
context and engine snapshot allocations are separate from those capacities.

Compared with the retained scratch `quicksilver_eval_test.go`, the historical
`-quicksilver-case random4k` uses 64 reads/snapshot, fixed counts are explicit
aggregate 2M instead of
per-worker `QS_OPS`, arbitrary key counts retain unique updates, all absent keys
are verified, and failures always stop/join. The PCG seeds, payload bytes,
key trace and 10:1 schedule match. Stock registered engine tuning and integrity
apply; private K=1, CRC-skipping, raw-engine, compaction, and filter hooks are
not copied. Scratch/private-experiment throughput is historical evidence.
Profiled and unprofiled runs must be labeled separately; retain three repeats
before summarizing numerical comparisons. The standalone TreeDB workflow in
[the canonical runbook](../../docs/benchmarks/treedb_quicksilver_workflow/README.md)
remains a separate workload and artifact schema.

Matched concurrent allocation is an additional default-off control:
`-quicksilver-concurrent-mode fixed-work` completes exact worker read quotas and
the unchanged paced writer before its new `concurrent_work.both_join` MemStats
cut. The original allocation fields still end at reader join. Fixed-work CPU
profiles end after both join; duration CPU profiles retain reader-join scope.
Allocation pprof remains a broader phase-return scope, including orchestration.
See [matched-work boundaries and counts](QUICKSILVER.md#supplemental-matched-concurrent-work)
for the receipt, collector mode and 40,000-target / 70,000-operation distinction.
Profile filenames and benchprof throughput fields remain unchanged.

### Owned cached snapshot microprofile

The standalone `BenchmarkSnapshotPublishedOwnedRead` in `TreeDB/caching`
compares caller-owned `Get` and reusable-destination `GetAppend` on 4096 published
256-byte values. Setup, checkpoint and warmup are outside the benchmark timers;
a queued unrelated write retains the cached snapshot view. Generic workload and
concurrent-writer qualification remain the Quicksilver suite's responsibility.

Capture it through the existing fresh-process point-lookup workflow:

```sh
RUN_DIR=/tmp/treedb_point_lookup_profiles scripts/treedb_point_lookup_profile.sh
# Bounded artifact smoke check, not throughput evidence:
BENCHTIME=1x RUN_DIR=/tmp/treedb_point_lookup_smoke scripts/treedb_point_lookup_profile.sh
```

The workflow uses `GOWORK=off`, count 1 and `BENCHTIME=200ms` by default. Alongside
the node/tree families, `cached_owned.txt` contains Go benchmark stdout/stderr,
`cached_owned.test` is the symbolization binary, `cached_owned_cpu.pprof` and
`cached_owned_allocs.pprof` are Go test profiles, and matching `_cpu_top.txt` /
`_allocs_top.txt` files contain pprof summaries. The shared `source-head.txt`,
`source-status.txt`, `source-diff.patch`, `go-version.txt` and `settings.txt`
retain source/toolchain provenance. Each benchmark family runs in a fresh Go
test process. Profiles include fixture setup and the whole test process; keep
profiled diagnostics separate from unprofiled benchmark timing. These profiles
are **not benchprof inputs** or unified-bench `-profile-dir` artifacts. Inspect
them with `go tool pprof`; see the [analyzer documentation](../benchprof/README.md#leaf-point-lookup-microprofiles).

To profile only this family in one fresh process, the corresponding Go command
from the repository root is:

```sh
GOWORK=off go test ./TreeDB/caching -run '^$' -bench '^BenchmarkSnapshotPublishedOwnedRead$' \
  -benchmem -benchtime=200ms -count=1 -timeout=2m \
  -cpuprofile=/tmp/cached_owned_cpu.pprof -memprofile=/tmp/cached_owned_allocs.pprof \
  -o=/tmp/cached_owned.test
go tool pprof -top /tmp/cached_owned.test /tmp/cached_owned_cpu.pprof
go tool pprof -top -alloc_space /tmp/cached_owned.test /tmp/cached_owned_allocs.pprof
```

### Native fixed-quantum MVCC package harness

The Q32 native-prune capture path is retired by #5143. The five tagged
`TreeDB/mvcc/native_prune*_test.go` fixtures and the three drivers
`scripts/mvcc_native_prune.py`, `scripts/native_prune_foreground.py` and
`scripts/native_prune_memory.py` were last present together at
[`d594d6fb08917881e0651c2181f68385482587ab`](https://github.com/snissn/gomap/tree/d594d6fb08917881e0651c2181f68385482587ab).
They depend on the removed `PruneCursor`, work-pricing fields and private native
preparation/cancellation observers; ordinary `PruneVersions` is not a substitute
for those algorithm-specific measurements.

Existing raw packets, failed/NO-GO results, source identities and schemas remain
historical evidence. Reproduce their validation using each packet's original
Git source revision and recorded runtime, harness and toolchain identities;
the final source above preserves the removed tooling but does not make its
retired runtime API buildable. Do not relabel Q32 counters or qualification
refusals as ordinary-prune evidence.

Current public correctness coverage and the existing Store measurement are
[documented with managed history](../../TreeDB/mvcc/managed-history.md).
`TestManagedHistoryNativeDeferredCloseCustody` adds original-owner release after
DB shutdown; it does not qualify throughput, peak retention or Q32 behavior.
The maintained [retained COW and managed-history diagnostics](#standalone-retained-cow-and-managed-history-diagnostics-5141-5143)
keep their existing timing and evidence boundaries. Their standalone artifacts
remain separate from benchprof inputs.

### Native prune memory lifecycle harness

This Q32-only capture path is retired. See the source-bound supersession
record in the native fixed-quantum section above. Historical packets retain
their original validators, metrics and limitations; no current capture command
or ordinary-prune equivalent is provided.

## Native prune foreground causal pilot

This Q32-only capture path is retired. See the source-bound supersession
record in the native fixed-quantum section above. Historical packets retain
their original validators, metrics and limitations; no current capture command
or ordinary-prune equivalent is provided.

## Current source-population audit microbenchmarks

These standalone Go benchmarks time admitted source-vector proof work and
matched pre-existing iterator, JSON/vector and six-outcome audit-plan helpers:

```sh
GOWORK=off go test ./TreeDB/collections -run '^$' -bench '^Benchmark(VectorSourcePopulationProofV1|PopulationShared.*GuardV1|BufferedRootRunsIteratorBuildManyRuns)$' -benchmem
GOWORK=off go test ./TreeDB/nativewire -run '^$' -bench '^BenchmarkPopulationLegacyColocatedPlanGuardV1$' -benchmem
```

The proof uses 512x128 and 10000x128 current rows and reports inspected entries,
asset bytes and source-entry/projection bytes per operation. The legacy audit
plan guard uses the frozen six-write/four-ID ledger and times validation or
decoding, excluding authenticated transport, quorum and current-FSM fences.
Retain raw Go benchmark output and compare identical helper bytes in balanced
fresh processes. These package microbenchmarks are diagnostic artifacts, not
benchprof inputs or evidence of service throughput, recall or cluster capacity;
the unified-bench profile format and parser contract are unchanged.

### Standalone immutable memtable safe-build witness

`BenchmarkCOWLargeKeyLookup` is a package benchmark, outside the unified-bench
adapters and benchprof profile pipeline. Capture its Get/CursorSeek/Estimate/
RefusedPrepare sub-benchmarks as plain Go test logs:

```sh
GOWORK=off go test -tags treedb_safe ./TreeDB/internal/memtable -run '^$' \
  -bench '^BenchmarkCOWLargeKeyLookup$' -benchmem -benchtime=100x -count=3
```

Repeat without the tag for the default comparator. Fixture setup is excluded;
1 MiB keys prevent short-input conversion elision from hiding allocation costs.
See [ownership and qualification scope](../../TreeDB/docs/spec/cow-memtable-ownership.md).

### Standalone ordered logical MVCC comparison

The opt-in public harness in
[`benchmarks/orderedmem_native`](../../benchmarks/orderedmem_native/README.md)
compares Store-admitted `cow_ordered` histories with adaptive TreeDB, existing
`cow_btree` and managed Badger. Ordinary `go test` runs fixture checks and skips
measurement. Build its test binary separately, save a frozen plan, then use its
`run.py --execute` interface with explicit source/binary mappings and a fresh
output directory on the benchmark volume. The package README owns the runner options and
work/acknowledgment/ownership boundaries. CPU and allocation captures
are standalone Go test profiles for `go tool pprof`, not benchprof inputs.

`unified-bench -treedb-memtable-mode cow_ordered` instead forces COW for raw KV;
it does not activate the Store's logical-key/numeric-history index. Keep the
adaptive default as a separate arm, record actual resolved modes and WAL state,
and inspect complete settlement/shutdown costs beside foreground rates. TreeDB
Checkpoint drains cached state; Badger Sync is a persistence barrier rather than
an equivalent LSM drain. Match relaxed or explicit sync-on acknowledgments before
comparing engines. The Badger unified adapter's relaxed-WAL comparison must not
be relabeled a matched sync-on result.

The selected prototype `2119eed86e46fecaac29bc96b33c7d26f3a3c5a5` has measured
raw-KV regressions against adaptive TreeDB and Badger. Its managed-history gains
against earlier COW candidates do not establish Badger parity or justify changing
the default. Preserve exact-source results, all natural samples and adverse
observations; collect instrumented profiles separately. Integration and subsequent
500k optimization are tracked in [#5192](https://github.com/snissn/gomap/issues/5192).

### Standalone COW public integration diagnostics (#5046)

These Go package benchmarks compare `append_only`, `btree` and `cow_btree` on
identical resolved durability profiles. They emit plain Go benchmark rows
(ns/op, B/op, allocs/op), latency/counter metrics and ownership receipts; they
are not benchprof inputs and do not change the unified-bench profile format.

```sh
GOWORK=off go test ./TreeDB -run '^$' -bench '^BenchmarkCOWPublicDirtyCost$' \
  -benchmem -benchtime=16x -count=1
GOWORK=off go test ./TreeDB/mvcc -run '^$' -bench '^BenchmarkCOWIntegratedPublicMVCC$' \
  -benchmem -benchtime=128x -count=1
```

The raw KV fixture uses Inline64/Pointer4096 and N=1024/2048, with capture,
owned read, forward16, incremental write, actual dirty checkpoint and explicit
write-sync cases. Setup/reseed and final close are outside timing; fixture-total
COW budget/cut counters and a concrete final-drain receipt remain separate from
per-operation allocation results. The tiny MVCC fixture retains Store fences,
uses actual CommitAt/GetAt and full exact-key history, and limits fixed counts
to128/256. Balanced fresh-process repetitions and all failures/spread must be
retained before comparing costs. These are bounded integration diagnostics;
sustained C4 qualification requires its separately landed retained harness.
See the [current repair and cost packet](../../TreeDB/docs/benchmarks/cow-c2-ci-repair-5046/report.md)
for exact collection policies, commands and limitations. The
[earlier integration packet](../../TreeDB/docs/benchmarks/cow-c2-integration-5046/report.md)
retains its historical source identity.

### Standalone R1 capture and lifecycle boundaries

The dedicated [R1 collection capture](../collection_workload_bench/README.md#r1-complete-local-row-comparison)
uses `scripts/r1_collection_capture.sh` and the `gomap-r1-row-v1` packet. It reports
public full-row and prepared-view boundaries with matched SQLite durability;
these dedicated artifacts are not `-profile-dir` or benchprof inputs.

The standalone `BenchmarkR1Lifecycle5060` uses `scripts/r1_lifecycle_capture.sh`
with the supported-profile `gomap-r1-lifecycle-packet-v3` format, raw calibration/final process logs
and strict source/count validation. For a small nonqualifying rehearsal, use
`--qualification rehearsal --out /tmp/r1-lifecycle --repetitions 2 --epochs 3
--documents 32 --calls-per-epoch 8`. See the [lifecycle capture contract](../../TreeDB/docs/spec/r1-row-lifecycle.md#source-bound-standalone-capture).
These artifacts are separate from unified-bench profiles and benchprof inputs.

The sibling `r1-mutation-sweep` command uses the same capture script with
`R1_MODE=r1-mutation-sweep` and its separate `gomap-r1-mutation-sweep-v1` packet.
It varies bio width and actual public UpdateBatch request rows, with aggregate
WAL/sync/publication counters and separate ACK/Flush timers. See the
[sweep contract](../collection_workload_bench/README.md#r1-mutation-width-and-request-size-sweep)
for the 16-cell matrix, reviewed/landed requirement and replay command. It emits
no unified-bench or benchprof profile files.
Its producer-local `r1-mutation-sweep-validate -semantic-only` check is always
`UNQUALIFIED`. Retained replay requires six independently supplied source,
exact landing, executing-binary and original-packet receipt pins, with physical
file-sync coverage and positive written WAL bytes; the linked contract gives
the acceptance command.

The historical lifecycle v2 packet measured logical fold, conditionally eligible typed rewrite/GC and
live direct-backend online vacuum with before/after census; cached-wrapper
overhead is omitted. It pins Go 1.26.4 Linux amd64 and runtime settings
GOMAXPROCS=16, GOGC=100, GOMEMLIMIT=off, GOFLAGS empty.

The lifecycle v3 scope uses `OptionsFor(ProfileCommandWALDurable)+OpenBackend`
with background prune disabled. It checks effective/persisted settings at fresh
open and reopen, inventories the full profile root (including side stores and
immutable manifest metadata), and times exhaustive owned `CompactStorage`, final
fallback convergence, typed GC and leaf GC separately. Older off-profile packets
remain historical evidence and fail this schema. The
[integrated R1 evidence](../../TreeDB/docs/evidence/r1-row-store-5061/README.md)
records the accepted five-process/five-epoch supported packet, component growth,
and finite maintenance costs. Cross-route equivalence and duration-unbounded
physical capacity remain unqualified. See the
[lifecycle spec](../../TreeDB/docs/spec/r1-row-lifecycle.md).

### Opt-in retained foreground duration/fence capture

This Q32-only capture path is retired. See the source-bound supersession
record in the native fixed-quantum section above. Historical packets retain
their original validators, metrics and limitations; no current capture command
or ordinary-prune equivalent is provided.

### Standalone external MVCC COW read admission fixture

`BenchmarkC3PublicReadAdmission` in `TreeDB/mvcc/cowbench` measures bounded public
CommitAt+GetAt, CommitGroupAt+actual exact-key all-version iteration, and ordinary
concurrent Store calls across three profiles and inline/forced-pointer values.
Use a fresh process per leaf with fixed `-benchtime=128x` for smoke or `1024x` for
matched collection; retain Go benchmark stdout, command, exit status, source,
module/toolchain and binary identities. Setup/Close are excluded and history/output
are fixed. Reproduction and allocation ownership are documented in
[the fixture contract](../../TreeDB/docs/benchmarks/cow-c3-read-evidence.md).
These Go package benchmark logs/profiles are not benchprof inputs.

```sh
GOWORK=off GOMAXPROCS=4 go test ./TreeDB/mvcc/cowbench -run '^$' \
  -bench '^BenchmarkC3PublicReadAdmission/command_wal_relaxed/cow_btree/inline/point$' \
  -benchtime=1024x -count=1 -benchmem
```

The C3-read capability and allocation audit are documented in
[the production source guide](../../TreeDB/docs/benchmarks/cow-c3-read-5076/README.md).

The dedicated test package imports the ordinary MVCC product. Frozen fixtures
bind every selected harness file and helper, including TestMain and file modes;
product regression tests are outside that harness closure. Canonical matched
counts remain 128 warmup and 1024 measured iterations per fresh process.

### Ordinary PRIMARY publication and borrowed cohort package benchmarks

`TreeDB/db` provides `BenchmarkPublishPrimaryDurableRootV1`, which selects the
actual `IndexPrimaryDirectory=true` route alongside the existing disabled
`BenchmarkPublishDurableRootV1` cases. Each timed operation includes the actual
SetSync/WriteSync construction, resource callbacks and durable publication.
Setup and terminal DB cleanup are excluded. `-benchmem` reports complete
operation allocations including fixture and observer work, rather than isolated
product allocation cost; source-owned metrics report arena/registry metadata,
physical extents and the existing publication/stability observers.

`BenchmarkPrimaryBorrowedValueLogCohort/files=8` and `/files=16` time the actual
bounded Snapshot capture, fixed arena/registry enrollment, selected ValueLog
source-kind clone/borrow, original value read and normal release. Original
provider operations remain with the imported source-kind cohort. After the
timer stops, actual overwrite, Vacuum and GC record cohort file counts and
File.Stat bytes while held and after the descriptor scope drains. Old DATA and
PRIMARY extents are observed while held. Governor charge is observed while held,
after the last reader, after the descriptor scope and after actual DB Close;
original owner closure is checked at that actual teardown.
Ghost/governor and physical file residuals may be nonzero before teardown;
no age or unlink is forced. The final successful cleanup must drain its original
allocation edges once. File/governor metrics are fixture observations, not per-operation rates.
`last-reader-cleanup-ns` is one separate fixture timing event, not a steady
operation sample. Descriptor-only checks after actual Snapshot finalization
verify the original inode and CRC-verified frame/payload through retained
tokens; unlinked pinned inodes remain valid physical custody.

These new seams remain development diagnostics. Expensive retained collection
requires independent source/harness review and harness landing, followed by the
coordinator's collection grant. Bounded premerge development diagnostics require
a separate explicit coordinator grant. Run one leaf per fresh process with
matched toolchain, fixed iteration count and quiet host:

```sh
GOWORK=off GOMAXPROCS=2 go test ./TreeDB/db -run '^$' \
  -bench '^BenchmarkPublishPrimaryDurableRootV1/inline$' \
  -benchtime=128x -count=1 -benchmem
GOWORK=off GOMAXPROCS=2 go test ./TreeDB/db -run '^$' \
  -bench '^BenchmarkPrimaryBorrowedValueLogCohort/files=8$' \
  -benchtime=128x -count=1 -benchmem
```

Retain raw Go benchmark stdout, command/exit status, source and binary identities,
toolchain/module identities and the declared setup/timer boundaries. The matched
packet owns collection counts and performance acceptance; these commands alone
do not qualify them. Go benchmark logs and optional `go test` profiles are
standalone artifacts, **not benchprof inputs**. Existing unified-bench/benchprof
artifact names and schemas are unchanged.

### Standalone retained COW and managed-history diagnostics (#5141, #5143)

`BenchmarkCOWPublicRetainedHistory` in `TreeDB` measures
`CaptureReadRelease` or `WriteACK` with H=0/1/16/128 held views, inline or
pointer values, and `command_wal_relaxed` or `no_wal_fast`. Use a fixed
count of at most 128 and select one leaf per fresh process. For example:

```sh
BENCH_ART=$(mktemp -d /mnt/fast4tb/gomap-retained-XXXXXX)
mkdir -p "$BENCH_ART/tmp"
GOWORK=off GOMAXPROCS=2 TMPDIR="$BENCH_ART/tmp" go test ./TreeDB \
  -run '^$' \
  -bench '^BenchmarkCOWPublicRetainedHistory$/^command_wal_relaxed$/^Pointer=true$/^H=16$/^WriteACK$' \
  -benchtime=128x -count=1 -benchmem -v > "$BENCH_ART/retained.txt"
```

The artifact is standard Go benchmark text (ns/op, B/op, allocs/op and
p50/p95/p99-ns), plus `COW_RETAINED_PHASE` logs before/after held-view release,
checkpoint and final Close. Phase memory values are charged engine accounting,
not heap or RSS. Setup, held-value checks, checkpoint and final Close are outside
the operation timer. NoWAL ordinary ACK is volatile; a later explicit checkpoint
does not change that timed contract. `TestCOWPublicRetainedHistoryFixture`
checks these values and original-owner drain without qualifying performance.

The standalone package benchmark `BenchmarkPruneVersions` in `TreeDB/mvcc`
reports `inspected_retained_versions/op` and
`inspected_retained_physical_bytes/op`. These count the inspected value anchor
and first above-floor record per logical key; ordered reverse seek bypasses the
remaining retained tail. They replace the earlier full-scan
`retained_versions/op` and `retained_physical_bytes/op` labels. Historical raw
results retain their original source and meaning. These Go benchmark metrics
and optional profiles are standalone outputs, **not benchprof inputs** or
unified-bench profile-dir artifacts; producer filenames and parsers are unchanged.

`TestManagedHistoryMeasurement` in `TreeDB/mvcc` is a separate opt-in,
one-cell public Store diagnostic. Supply a fresh database directory and JSON
output path, a production profile, and a boolean pointer layout:

```sh
TREEDB_HISTORY_MEASURE_OUT="$BENCH_ART/history.json" \
TREEDB_HISTORY_MEASURE_DIR="$BENCH_ART/history-db" \
TREEDB_HISTORY_MEASURE_PROFILE=command_wal_relaxed \
TREEDB_HISTORY_MEASURE_POINTERS=true \
GOWORK=off GOMAXPROCS=2 TMPDIR="$BENCH_ART/tmp" \
  go test ./TreeDB/mvcc -run '^TestManagedHistoryMeasurement$' -count=1 -v \
  > "$BENCH_ART/history.txt"
```

The JSON records profile/toolchain/layout, phase operation counts and elapsed
nanoseconds, allocation bytes/objects, sampled heap/directory sizes, and prune
support/results. Ordinary ACK and explicit checkpoint/Close are separate phases;
unsupported baseline pruning is not a speedup. Freeze runtime/harness identities
and the comparison protocol before collection. These harnesses require review
and landing before retained qualification. Logs, JSON and optional separate Go
test profiles are standalone artifacts, **not benchprof inputs**; unified-bench
filenames and parser schemas are unchanged.

### Standalone raw COW transaction cost (#5140)

`BenchmarkPublicCOWTxn` measures the newly enabled public raw transaction path:
three production profiles, Point1/Point10/Scan/ReverseScan, and History0/History2048.
ScanNewer2048/ReverseScanNewer2048 add a 2,048-key unrelated batch after capture
(with History0), separating newer-chunk validation cost from old-history cost. Each
iteration reads its opening view, permits an unrelated write, then commits its
staged write. It reports ns/op, B/op, allocs/op, journal/index occupancy, cumulative
validation/lease timing deltas, final-drain-ns, and live/peak charged engine bytes.
Scan and ReverseScan early-close after their first result. Lease wait/hold per iteration covers
both the unrelated ordinary write and transaction; it is not isolated txn wait.
Setup and final
Close are outside the timed ACK loop; this is not full-drain throughput.

From the repository root, using the declared Go toolchain:

```sh
python3 scripts/raw_cow_txn_capture.py --out /tmp/raw-cow-txn-cost --benchtime 128x --count 3
```

The dedicated runner builds once and starts a fresh process for each sample.
Artifacts are `manifest.json` (source/harness/binary hashes, argv and exit codes),
`source.patch`, and `sample-01.txt` etc. `--profiles` adds a separate instrumented
process producing `diagnostic.txt`, `cpu.pprof` and `allocs.pprof`; inspect these
with `go tool pprof`, not benchprof. They are Go test profiles, not unified-bench
profile-dir inputs. `--binary`, `--bench` and `--benchtime` support an exact
candidate and bounded diagnostic shape. An external `--binary` requires
`--binary-manifest` with matching `binary_sha256` and the complete current
`sources` hash map (local dependency/test source, assembly and embedded inputs,
module/workspace config and runner); stale or unbound binaries reject. The
manifest also records `go version -m`, Go build flags/platform/CGO configuration
and GOMAXPROCS/GOGC/GOMEMLIMIT. Each command embeds its raw stdout and hash.
Custom `--bench` filters require each exact `--expect-row`; default captures
require all 30 rows and terminal PASS. Logs are flushed and hashed before the
manifest is atomically replaced; incomplete runs remain invalid evidence.
Keep uninstrumented samples and profile
results separate. No pre-P1 speedup comparison exists for this unsupported
entrypoint; use existing equivalent raw/legacy workloads for regression controls.

### Opt-in native ordered-row public cost diagnostic

`TreeDB/TestNativeExistingIndexedJSONOrderedRowsCost` is a standalone opt-in
Go test, not a unified-bench adapter or benchprof/profile-dir input. The frozen
`artifacts/p3-ordered-public-cost01/prepared` packet selects exactly four fresh
processes: NoWALFast ordinary native `Commit()` on COW/DATA, 256 or 2048 touched
rows, ascending or descending, eight indexed UpdateBatch members plus raw Set.
Setup seeds in bounded 256-row ordinary commands with a checkpoint after each,
then captures one old view of the complete selected row set before measured Begin.
It emits `ORDERED_COST` JSON with chosen foreground segments, allocation deltas,
full lifecycle debt, resolved stats and checked final owner-zero/reopen oracles.
Default test runs skip it; execution requires the packet's exact-source root
grant and fixed environment selectors. No profiling, calibration, repeats,
baseline comparison or Dgraph throughput claim is part of this diagnostic.

### Standalone native collection batch and checkpoint cost

`TreeDB/BenchmarkNativeCollectionFeatureBatchCheckpoint` measures ordinary
`UpdateBatch` replacements of 32 documents followed by public `Checkpoint()`
under `ProfileNoWALFast`, the native semantic backend and `cow_btree`. Ordinary
NoWAL mutation ACK is volatile; the timed checkpoint completes the explicit
storage boundary. Each collection has one nonunique and one unique string
index. Cells are `json/scalar`, `json/multikey`, `bson/scalar`,
`bson/multikey`, and `template-v1/scalar`. Multikey inputs repeat one of two
effective values to exercise deduplication. Input encoding, setup, final document
and index checks, and original-owner cleanup are outside the timer.

Build with the repository's declared Go toolchain, then start a fresh process for
each selected cell. This example collects one short diagnostic sample per cell:

```sh
BENCH_ART=$(mktemp -d /mnt/fast4tb/gomap-native-feature-cost-XXXXXX)
mkdir -p "$BENCH_ART/tmp"
GOWORK=off TMPDIR="$BENCH_ART/tmp" go test -c -p=1 \
  -o "$BENCH_ART/native-feature.test" ./TreeDB
for cell in json/scalar json/multikey bson/scalar bson/multikey template-v1/scalar; do
  format=${cell%/*}
  shape=${cell#*/}
  env -u GOFLAGS -u GOMEMLIMIT -u GODEBUG -u GOEXPERIMENT -u GOTRACEBACK \
    GOMAXPROCS=2 GOGC=100 TMPDIR="$BENCH_ART/tmp" \
    "$BENCH_ART/native-feature.test" -test.run='^$' \
    -test.bench="^BenchmarkNativeCollectionFeatureBatchCheckpoint$/^${format}$/^${shape}$" \
    -test.benchtime=4x -test.count=1 -test.benchmem -test.timeout=180s -test.v \
    > "$BENCH_ART/${format}-${shape}.txt" 2>&1 || exit 1
done
```

Each raw text artifact must contain one measured row with `N=4`, terminal PASS,
and the activation/publication log. Metrics are ns/op, B/op and allocs/op per
32-document batch, plus batch/s, docs/s and docs/batch. Go may also run an
untabulated calibration fixture. Cleanup checks require the original COW owner to
drain completely. Template checks compare captured materialization against
independent caller JSON. These are standalone Go benchmark logs, not benchprof
or unified-bench profile-dir inputs; parser schemas and filenames are unchanged.

For comparisons, freeze source, harness, binary and environment identities and
the paired process order before collection; retain every raw sample. Only
`json/scalar` has an equivalent pre-feature native baseline. Other cells report
candidate feature costs. Four iterations are developmental diagnostics, not full
scaling qualification or Dgraph throughput acceptance.

### Standalone vacuum M0 status capture

`RUN_DIR=/mnt/fast4tb/<task>/vacuum-m0 scripts/treedb_vacuum_m0_capture.sh`
collects the package benchmarks
`BenchmarkVacuumIndexOnlineCollectionProductionForegroundChurn/bytes_64x` and
`BenchmarkPL06ExternalVacuumCollectionForegroundChurn/bytes_64x` in ten fresh,
interleaved sample pairs. It emits `fixture.json`, `results.json`, `summary.md`
and `raw/{production,public}-*.txt`; these are standalone Go benchmark artifacts,
not benchprof profile inputs. The public PL06 rows are an admitted-paused vacuum
status fixture: unchanged foreground mutations enter the real recorder before
the same vacuum resumes. Their revised timings do not measure a simultaneously
advancing rebuild and are not comparable to historical uncoordinated PL06 rows.
The production stability arm retains all 4,096 fixed operations and ten samples,
with the coordinator enabled. Schema-v3 retains the unchanged total and
foreground-p99 CV <= 0.10 gates; every maximum writer pause and its CV/failure
remain diagnostic and require separate outcome-owner review before merge.
Explicit v2 decoding retains all three original gates and historical failures.
All public classification gates remain unchanged. See
[the M0 contract](../../TreeDB/docs/performance/index-vacuum-m0.md) for boundaries
and the incremental #4519 scope.

### COW physical leaf inspection

From the repository root, set `GOWORK=off` and `GOMAXPROCS=8` in your shell
and leave TreeDB environment overrides unset.

Run the public seek benchmarks on Linux or macOS. Each operation acquires a
COW read cut, seeks, checks the owned result and closes the cut.

```sh
go test ./TreeDB/caching -run '^$' -bench '^BenchmarkCOWVerifiedLeafMissLifecycle$/^entries=(128|-1)$/^distinct=(true|false)$' -benchtime=40000x -benchmem
go test ./TreeDB/caching -run '^$' -bench '^BenchmarkCOWParallelWarmSeek$' -benchtime=100000x -benchmem
```

The public fixtures reopen a checkpointed `cow_ordered` database with the
TreeDB WAL disabled. Compare repeat timings, `cache-hits/op`, `mmap-hits/op`,
and allocations. See the [standalone syscall trace recipe](../benchprof/README.md#cow-physical-leaf-inspection).

Run the direct inspector benchmarks on Linux, macOS, or Windows.

```sh
go test ./TreeDB/internal/valuelog -run '^$' -bench '^BenchmarkCOW(Interior)?LeafInspector$' -benchtime=1000000x -benchmem
```

The direct benchmarks report mmap and fallback counters. The Windows rows
measure the positional reader. The interior control lets it fill its metadata
window in one call.

### Public COW point-read allocation boundary

`BenchmarkCOWPublicPointRead` is a standalone public-package diagnostic:

```sh
go test ./TreeDB -run '^$' -bench '^BenchmarkCOWPublicPointRead$' -benchmem -benchtime=500000x -count=1
```

It measures `GetAppend` with reusable caller output, command-WAL-relaxed,
`cow_ordered`, seed 1, 8-byte sortable raw keys and 128-byte zero values.
`Settled500k` checkpoints 500,000 preloaded keys before timing; `Dirty4096`
retains 4,096 inline keys in cache. `SettledPointer4096` and
`DirtyPointer4096` guard pointer fallback with 4,096 records and forced
4,096-byte pointer values under the same compression policy. Setup, warmup, checkpoint and Close are
excluded, while cut capture, traversal, integrity checks and copy-out are included.
Its standard Go benchmark output defines ns/op, B/op and allocs/op for one point
read. Go test profiles from this diagnostic are not benchprof inputs. For A/B
against an older source, use this exact benchmark-only file as an identical
shared overlay on both sources. Unified natural reads retain their separate
post-preload state and remain the public workload qualification.

### Certified external-recovery checkpoint cost

`BenchmarkExternalRecoveryCheckpoint` is a standalone public-package diagnostic:

```sh
go test ./TreeDB -run '^$' -bench '^BenchmarkExternalRecoveryCheckpoint$' -benchmem -benchtime=8x
```

It measures an existing-key update plus a complete certified checkpoint at three
record counts, with inline64 and forced-pointer4096 values. Standard Go output
reports ns/op, B/op, allocs/op and `checkpoint_files_B/op`; the latter counts
certificate descriptor files, not all physical writes. Fixture loading, the
initial checkpoint, final reopen verification and Close are excluded. Pointer
values repeat and use default compression. This component measurement does not
certify sustained resource equilibrium or Dgraph transaction latency. Go test
profiles from it are not benchprof inputs. See the
[external-recovery contract](../../TreeDB/docs/spec/external-recovery.md#component-cost-diagnostic)
for the exact boundary.

### Public parallel durable-ACK diagnostic

`BenchmarkCommandWALParallelSync` measures public `SetSync` at one, four and
sixteen workers for ordinary btree and `cow_ordered`, with inline64 and forced
pointer4096 values under default compression:

```sh
go test ./TreeDB -run '^$' -bench '^BenchmarkCommandWALParallelSync$' -benchmem -benchtime=256x
```

Each worker replaces its own preloaded key. One operation includes mutation
preparation, publication, queueing and durable ACK; fixture checkpoint, worker
launch, final reopen verification and Close are excluded. Standard Go output
includes ns/op, B/op, allocs/op, durable_writes/s, per-call p50/p95/p99, and measured
counter deltas for physical WAL syncs, group syncs, grouped commits and value
syncs per operation. A fixed finite run is a contention diagnostic, not sustained
resource equilibrium or hardware crash certification. Go test profiles from this
benchmark are not benchprof inputs. For source A/B use this identical benchmark
file on both candidates and preserve every sample.

### Isolated public PRIMARY cost boundary

`mvcc_primary_cost_gate.py` copies the maintained
`TreeDB/mvcc/primary_generation_routing_v6_test.go` from the candidate
checkout into the baseline build with an overlay; the candidate build uses
the fixture directly from that checkout. Both builds therefore use the same
fixture bytes.
The fixture explicitly disables periodic background index vacuum and makes its
already-disabled periodic/idle checkpoint and WAL-size checkpoint triggers
explicit. Pruning retains the default background scheduling; it is not moved
onto foreground commits. Its actual public
`CommitAt(..., CommitDurable)` publication, PRIMARY activation witness, DATA
fixture, timer and clean-reopen lifecycle remain the same. Setup and configuration
assertions precede the timer. Go allocation counters are process-global, so
the incidental vacuum ticker must not enter this narrow boundary. The hypothesis
is a 128-byte ticker allocation crossing the timer in a 128-iteration run; this
does not prove all remaining process-global allocation noise is removed.
This is a harness isolation change, not a storage optimization or a relaxation of
the gate: eight alternating pairs, 128 iterations, the 5% paired timing limit,
no median bytes/allocation growth, identity binding and quiet-host qualification
remain unchanged. Old failed/noisy measurements remain failed retained evidence;
new-harness rows cannot be silently pooled with them. Short diagnostics do not
establish that disabling workers resolves every observed byte difference.

### Standalone COW successor workspace diagnostic

`BenchmarkCOWSuccessorWorkspace` in `TreeDB/mvcc` measures checkpointed public
`no_wal_fast/cow_ordered` GetAt and unchanged prefix iteration. It emits ordinary
Go benchmark rows (ns/op, B/op, allocs/op), not benchprof inputs. The exact
configuration, `go test -c`/prebuilt-binary commands and ten-cell, three-pair
diagnostic boundary are in
[the #5214 packet](../../TreeDB/docs/benchmarks/cow-successor-workspace-5214.md).

BSON vector-index construction and the former standalone runtime vector
benchmarks are retired. Mongo BSON CRUD and scalar-index benchmarks remain
supported; a Mongo `createIndexes` request containing a vector declaration is
refused as a whole before publication. Use the maintained ColumnGraph demos and
[typed-vector guide](../../TreeDB/docs/guides/vector-search-typed-column.md)
for current vector construction and search boundaries. Frozen BSON/runtime
benchmark results remain historical evidence, not executable success gates.

`BenchmarkServiceSharedCOWConsumers` in `TreeDB/documentservice` measures
ordinary Get, filtered keyword, unfiltered Dense ANN and unfiltered combined
Hybrid through legacy/native public constructors. Filtered ordinary Dense must
explicitly request the exact route; ordinary filtered ANN and vector-bearing
filtered Hybrid are refusal cases. The original filtered Hybrid +6.38% FAIL
remains historical, nonblocking evidence for a removed capability and is never
relabeled PASS. Its fixed fixtures, strategy/route attribution limits and
fresh-process commands are in [the consumer diagnostic packet](../../TreeDB/docs/benchmarks/shared-cow-consumers-5238.md).
It emits Go benchmark rows, not benchprof inputs.

### Ordinary durable service write diagnostic

`BenchmarkServiceSharedCOWWriteLoad` times successful public `UpsertDocuments`
returns for one fresh4096-document load (32 batches of128), with1 and4 writers.
Use `GOMAXPROCS=4 GOMAP_SERVICE_BENCH_BACKEND=legacy` or `native` and
`GOMAP_SERVICE_BENCH_PROFILE=command_wal_durable`, then run:

```sh
go test ./TreeDB/documentservice -run '^$' -bench '^BenchmarkServiceSharedCOWWriteLoad$' -benchtime=1x -count=1 -benchmem -v
```

Standard ns/op, B/op and allocs/op are per whole load. `ns/request` is throughput
normalization, not request latency. Create/fixtures, validation, Optimize, Close
and reopen remain outside request timing; their phase costs and success are
reported separately. Fixed-process artifacts live under
`evidence/current-feature-service-write-diagnostic1/` in the execution root:
`public-write-plan.json`, `source-binding.json`, `cell-*-receipt.json`,
`cell-*.log`, and `result.json`. This diagnostic has no numerical acceptance
threshold and does not replace final G1 or actual command/Mongo gates.


### Opt-in steady-work process usage receipt

Linux-only diagnostics can set `GOMAP_DIAGNOSTIC_STEADY_RUSAGE` to an absolute,
new JSON receipt path. Select exactly one DB, only `batch_write_steady`, and its
existing `-cpuprofile`/`-cpuprofile-tests batch_write_steady` path. The DB must
support the original final checkpoint. An empty variable performs zero usage
reads or receipt writes; unsupported platforms refuse selected mode before DB
initialization. This private opt-in adds no benchmark, profile filename, result
schema, threshold or production-default change. The existing `unified-bench-tests`
workflow pins Go 1.26.10, retains the platform vet/package tests, and adds Linux
normal/race JSON controls checked by `check_steady_rusage_events.py` plus raw
event, literal-exit and receipt artifact uploads. Those qualification receipts do not replace any performance acceptance gate.

The two `RUSAGE_SELF` reads surround the original steady work and successful
final checkpoint. They follow CPU-profile start and precede CPU-profile stop;
the original throughput timer excludes their read windows. The receipt records
actual wall bounds, monotonic read costs and interval bounds, user/system CPU,
minor/major faults and voluntary/involuntary context switches. It covers all
threads of this process, not child CPU, and is not pprof's sampled population.
No observer cost is subtracted. The receipt is written after profiling stops.

`Scope=WORK_INTERVAL` and `Completed=true` certify only the two-read interval,
not post-run checkpoints, DB Close or lifecycle success. Missing/read-error/
regressing counters fail the diagnostic; a failed original final checkpoint
cannot produce a completed interval. Original errors remain first and secondary
receipt write/Close/removal errors remain joined. Any nonzero benchmark or
lifecycle result still fails the run. The destination must be absent; output is
exclusive mode 0600 and bounded to 4096 bytes. These JSON receipts are separate
diagnostic artifacts, not benchprof inputs or a replacement CPU gate. Preserve
all original samples and gate failures when interpreting them.

Selected-mode failures still attempt each opened DB's original Close exactly
once. A failed Close is retained and its directory is left in place; it is not
retried. Successfully closed directories are removed with checked errors unless
`-keep` is selected. Original work errors remain first when cleanup errors are
joined. The default-off path retains its original shutdown behavior. Before DB
initialization the receipt path must have an existing parent and must not alias
configured CPU, allocation, checkpoint, block, mutex, trace or profile-directory
report outputs (including generated per-test names and benchprof insights).

### Focused native uniqueness cursor allocation

The standalone collection recipe uses the native COW `command_wal_relaxed`
BSON public insert API. Setup/input construction and checked checkpoint,
Close and reopen verification are outside request timing; public result
ownership remains inside. The bounded 64-request run avoids longer-run pressure
and maintenance effects when inspecting per-request allocation costs:

```sh
GOWORK=off go test ./TreeDB/collections -run '^$' \
  -bench '^BenchmarkNativeUniqueCursorPublic$' -benchmem -benchtime=64x -count=5
GOWORK=off go test ./TreeDB/collections -run '^$' \
  -bench '^BenchmarkNativeUniqueCursorPublic$' -benchmem -benchtime=1000x \
  -memprofilerate=1 -memprofile=unique-cursor.allocs.pprof
GOWORK=off go tool pprof -sample_index=alloc_space \
  -list='checkNativeUpdateUnique|scanNativeUpdateUnique' unique-cursor.allocs.pprof
```

The 1000-request profile can include ordinary pressure/maintenance allocations;
report them rather than treating its total as the bounded 64-request cost.
A missing cursor symbol is meaningful only with the public native activation,
ACK and assignment checks retained by the benchmark. These package-test profiles
are separate artifacts, not `benchprof -profiles-dir` inputs or public YCSB TPS
qualification.

### Semantic cleanup guard drain cost

`BenchmarkCOWSemanticCleanupGuardDrain/{one,many}` in `TreeDB/caching`
prequeues 1 or 64 original cleanup records and times one synchronous drain,
including its guard, Finish, completion/refund and frontier work. Setup and checked
final cleanup are outside the timer; each iteration checks original refunds and
accounting. Report ns/drain, B/drain and allocs/drain, dividing by the reported
`records/drain` for per-record cost. The one-record case controls for work with no
amortization. Use separate prebuilt baseline/candidate test binaries and five
alternating bounded samples on an otherwise quiet machine:

```sh
GOWORK=off go test -c -o /tmp/cleanup-caching.test ./TreeDB/caching
/tmp/cleanup-caching.test -test.run '^$' \
  -test.bench '^BenchmarkCOWSemanticCleanupGuardDrain$' \
  -test.benchmem -test.benchtime=100x -test.count=1
```

The separate diagnostic `TestCOWSemanticCleanupGuardDrainBatch/{empty,one,many}`
prequeues 0/1/64 records. Run each subtest independently, preserving distinct raw
coverage files and identifying the backend `EnterCleanup` entry block:

```sh
GOWORK=off go test ./TreeDB/caching \
  -run '^TestCOWSemanticCleanupGuardDrainBatch$/^many$' -count=1 \
  -coverpkg=github.com/snissn/gomap/TreeDB/db -covermode=count \
  -coverprofile=cleanup-many.cover
```

Coverage is a source-specific work-count witness, never timing evidence. These
standalone Go artifacts are not `benchprof` inputs; inspect any Go profiles
directly with `go tool pprof`. A prequeued drain improvement alone does not prove
public throughput or CPU benefit. Public qualification must show natural cleanup
activation, measured useful cost reduction, and unchanged Load/mixed, tail,
Close/reopen, storage and accounting guardrails using the maintained public
harness. Preserve exact source, toolchain, commands and all samples.

### Deep benchmark bundle Mongo gateway profiling

`scripts/treedb_benchmark_run_report.sh` defaults to `MONGO_PROFILE_TREEDB=false`
(`--skip-mongo-profiles`) during timed Mongo full-sweep and load-mode comparisons
so TreeDB is not taxed by process-global `runtime.SetBlockProfileRate(1)` /
`runtime.SetMutexProfileFraction(5)` / live CPU profiling while MongoDB runs
unprofiled. Opt in for attribution runs with `--profile-mongo` (or
`MONGO_PROFILE_TREEDB=true`), which passes `PROFILE_TREEDB=true` to
`scripts/mongo_gateway_compare.sh` and emits per-phase `profile_manifest.json`,
`*.cpu.pprof`, `*.allocs.pprof`, `*.block.pprof`, and `*.mutex.pprof` artifacts:

```sh
scripts/treedb_benchmark_run_report.sh --out /tmp/gomap_deep_bench_profiled \
  --tier pr --durability-tier relaxed --mongo-treedb-open-mode standalone \
  --profile-mongo --skip-raw --skip-collections --skip-load-modes \
  --skip-load-scaling --skip-scaling
```

These Mongo gateway profiles are rendered by `cmd/benchmark_run_report` when
present and are separate artifacts, not `benchprof -profiles-dir` inputs.
