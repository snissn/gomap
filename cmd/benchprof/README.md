# benchprof

For the standalone `BenchmarkCollectionShapeInsertBatch` compression capture,
including its command and artifact names, see the [collection insert profiling
recipe](../unified_bench/README.md#focused-collection-insert-compression-profile).
Its Go test profiles are not benchprof inputs.

For standalone `DB.CompactStorage` CPU profiling, `TestCompactStorageProfileWorkload`
in `./TreeDB` runs the `LeafHeavy_150k` and `Mixed_80k` workloads (skipped in
`-short` mode) and writes `<prefix>_LeafHeavy_150k.pprof` and
`<prefix>_Mixed_80k.pprof` when `COMPACT_CPU_PROFILE=<prefix>` is set:

```sh
COMPACT_CPU_PROFILE=/tmp/compact_profile \
  GOWORK=off go test ./TreeDB -run '^TestCompactStorageProfileWorkload$' -count=1 -v
```

See the [standalone CompactStorage profiling recipe](../unified_bench/README.md#standalone-compactstorage-profiling)
for details; inspect the resulting `.pprof` files directly with `go tool pprof`.
These standalone Go test profiles are not `unified-bench -profile-dir` outputs
or `benchprof` inputs.

The [canonical collection COW companion](../../docs/benchmarks/collections_canonical_benchmark.md#native-cow-companion)
optionally captures standalone Go test profiles for
`BenchmarkCollectionShapeInsertBatchNativeCOW` and its legacy peer. Use the
cell's `collection_profile_manifest.json` and inspect the artifacts directly
with `go tool pprof`.

The public ordinary ColumnGraph lifecycle comparison for #5338 uses standalone
`BenchmarkOrdinaryColumnGraphNativeLifecycle4096`; see the
[exact-source reproduction commands and interpretation](../unified_bench/README.md#ordinary-columngraph-lifecycle-control-5338).
Compile the exact baseline plus identical benchmark overlay and the frozen
candidate separately, then collect fixed `-test.benchtime=1x` samples in fresh
processes with matched runtime settings. Its `LIFECYCLE_PHASE` logs contain
phase time/allocation deltas, process heap samples and existing COW/checkpoint
counters. `LIFECYCLE_CLOSED` and external GNU time maximum RSS have different
retention boundaries; neither is a graph-only memory figure. Full document/query,
original Close and reopen checks run outside the standard timer and every sample
must preserve their original failure status. These text/JSON log lines and
process-time receipts are not benchprof inputs or a unified-bench schema change.

The [retained #5338 measurements](../../TreeDB/docs/evidence/native-columngraph-handoff-5338/measured-results.md)
use fresh Python child-resource accounting where GNU time is unavailable, with
the same whole-process RSS boundary and original per-sample outputs.

Mongo startup-default comparisons use the standalone
`BenchmarkStandalonePublicIndexedUpdate` in `cmd/mongo_gateway_bench`, through
the product opener and official driver. See its [run instructions and timing
boundary](../mongo_gateway_bench/README.md#standalone-product-opener).
Its Go benchmark text and optional pprof files are standalone artifacts, inspected
directly with `go tool pprof`; they are not benchprof inputs.

MongoDB gateway and TreeDB native Tier 1 hot-path microbenchmark profiling uses
the standalone `scripts/mongo_gateway_tier1_profile.sh` wrapper around
`BenchmarkMongoGatewayTier1HotPaths` in `TreeDB/mongo_gateway` and
`BenchmarkNativeRetryWriteCacheReplayZeroAllocs` /
`BenchmarkTreeDBNativeTier1HotPaths` in `TreeDB/nativewire` (emitting
`tier1_micro_bench.txt`, `tier1_micro_cpu.pprof`, `tier1_micro_mem.pprof`,
`tier1_micro_cpu_top.txt`, `tier1_micro_alloc_space_top.txt`,
`tier1_micro_alloc_objects_top.txt`, `tier1_native_micro_bench.txt`,
`treedb_bench.json`, `treedb_profile/`, and optional `mongo_bench.json`, with
`--client-mode` and `--document-format` overrides for
`mongo|native-wire-tcp|native-wire-inproc|direct` × `template-v1|bson|json`).
See
[cmd/unified_bench/README.md](../unified_bench/README.md#mongodb-gateway-tier-1-hot-path-microbenchmark-profile);
these Go test profiles are standalone artifacts inspected directly with
`go tool pprof` and are not `benchprof` inputs.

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


`BenchmarkDocumentSnapshotGrowthV1` and
`BenchmarkDocumentSnapshotForegroundV1` use the standalone
`scripts/treedb_document_snapshot_evidence.sh OUTPUT_DIRECTORY` capture flow.
It writes fresh-process Go test JSON plus `cpu_*.pprof` and `heap_*.pprof`
for each leaf. Inspect those profiles directly with `go tool pprof`; their
fixture population is outside the benchmark timer but inside the process
profiles. The script does not emit `benchprof_results.json`, so these files
are not inputs to `benchprof`.
Growth records use `source_directory_file_bytes_before_export` for the source
directory size before export and `archive_bytes` for the streamed archive size.
Foreground records use `archive_bytes` for the native snapshot size.

`benchprof` analyzes `unified-bench` profile artifacts (CPU + allocation sections) and emits:

- `insights.md` (human-readable summary)
- `insights.json` (machine-friendly summary)
- `insights.html` (browser view rendered from markdown)

It emits concrete investigation targets (function + `file:line`) for each section using
symbol/theme inference (iterator/seek, decode/read I/O, write/delete/flush, locking, alloc/copy, etc.),
so it can adapt as implementations evolve without hardcoding specific function names.

## Build

```bash
make benchprof
```

## Typical flow

1. Run `unified-bench` with profile outputs into one directory. `-profile-dir` defaults artifact metadata to `-path-label native-fastpath`; pass `-path-label oracle` for explicit oracle/comparator captures, `-path-label m8-m14-10mm-gate` for the #2768+ mandatory span-run gate shape, `-path-label span-native-default-gate` for the default span-native production closeout matrix, or `-path-label span-native-read-scan-guardrail` for the related settled read/scan guardrail matrix.
2. `unified-bench` auto-runs `benchprof` in-process when `-profile-dir` is enabled. You can still run `benchprof` manually if needed.

Example:

This example uses unified-bench's `fast` preset, which resolves TreeDB to the
production `no_wal_fast` profile with checksum verification enabled and
stateless `block/lz4` value-log compression by default (preserving the 32 KiB
balanced ordinary-value raw-frame cap without background dictionary training or
auto-selector overhead unless `-treedb-vlog-compression=auto|dict` is passed).
Ordinary write acknowledgements are volatile; explicit sync, checkpoint, and
clean close remain durable boundaries. Use `-profile bench_unsafe` for the
explicit profiling ceiling.

```bash
mkdir -p /tmp/scan-profiles

./bin/unified-bench \
  -dbs treedb \
  -keys 800000 \
  -profile fast \
  -checkpoint-between-tests \
  -treedb-vlog-compression-variant off \
  -test full_scan,prefix_scan \
  -profile-dir /tmp/scan-profiles \
  -path-label native-fastpath \
  -progress=false

./bin/benchprof \
  -profiles-dir /tmp/scan-profiles
```

Outputs:

- `/tmp/scan-profiles/insights.md`
- `/tmp/scan-profiles/insights.json`
- `/tmp/scan-profiles/insights.html`

`insights.html` is always generated. For `unified-bench -suite collection_storage`,
the same command also renders the suite's `runs[].collection_workloads` metadata
(mode/workload names, correctness and semantic-equivalence flags, asset-byte
splits, and per-workload counters) into a "Collection Workload Metadata" table.

## Notes

- `benchprof` currently reads:
  - `benchprof_results.json` (preferred; auto-written by `unified-bench -profile-dir`)
  - `benchprof_results.md` (fallback; auto-written by `unified-bench -profile-dir`)
- Non-dataset `unified-bench` workloads default to `-key-shape=varlen_mixed` (hierarchical varying-length keys; opt-in alternatives: `varlen_wide`, `hex32`, `be8`, `be8_prefix4`). `benchprof_results.json` records `runs[].key_shape` and `runs[].read_hit_reports` (exact hits/misses/hit_rate for `random_read`, `random_read_mixed`, `random_read_low_hit`, `random_read_miss`, `random_read_parallel`, `random_read_parallel_acquire_snapshot`, and `random_read_batch`), and `benchprof` recognizes all standard test names including `random_read_mixed`, `random_read_low_hit`, `random_read_miss`, and `prefix_scan_keys_only` when parsing profile filenames. `benchprof` surfaces key shape in `insights.json` (`key_shape`) and `insights.md` (`- key shape: ...`).
  - `cpu_<test>_<db>.pprof` (all test sections)
  - `allocs_<test>_<db>.pprof` (allocation delta profiles by section; auto-written by `unified-bench -profile-dir`)
  - `block_<test>_<db>.pprof` (per-test block contention delta profiles; present when non-empty)
  - `mutex_<test>_<db>.pprof` (per-test mutex contention delta profiles; present when non-empty)
  - `checkpoint_cpu_checkpoint_<test>_<db>.pprof` (checkpoint CPU sections)
  - `block.pprof` / `mutex.pprof` (global run-level fallback/supplement)
  - `trace.out` (detected, but not deeply analyzed yet)
- `benchprof_results.json` preserves selected TreeDB stats under
  `runs[].treedb_stats` when the benchmark exposes them. The per-engine map
  retains actual opened-instance profile, durability, read-integrity,
  benchmark-unsafe and memtable-mode Stats fields; missing fields remain absent.
  Requested flags and pre-open option text cannot substitute for these fields.
  Checkpoint-enabled
  runs also expose `runs[].checkpoint_durations_seconds`, optional
  `runs[].checkpoint_settle_seconds`, and checkpoint-local selected stats under
  `runs[].checkpoint_treedb_stats`. This is the raw
  counter metadata used for TreeDB root-apply/cache review artifacts. For
  value-log mmap reads, unified-bench selected displays prefer backend
  `treedb.vlog.mmap_read.*` counters over cache-prefixed aliases, and the
  metadata includes generic plus leaf-specific sealed mmap budget caps when
  TreeDB exposes them. Parallel-flush M0/M8 artifacts preserve
  `treedb.cache.flush_apply.*`, `treedb.cache.leaf_log_lanes.*`,
  `treedb.cache.flush_span_run.*`, `treedb.flush_apply.*`,
  `treedb.flush_apply.span_run.*`, and `treedb.flush_apply.span_native.*`
  counters so planning, leaf-log lane distribution, canonical run shape,
  old-leaf read/decode bytes/op, leaf merges/op, replacement pages/op,
  append frames/op, publish prepare/final-install, guarded publish,
  reducer/publish, checkpoint wait splits, fallback reasons, retry, and foreground-assist stages appear beside
  CPU/allocation/contention profiles. Value-log codec policy artifacts also preserve
  `treedb.cache.vlog_auto.*`, `treedb.cache.vlog_write_mode.*`,
  `treedb.cache.vlog_payload_kind.*`, `treedb.cache.vlog_payload_split.*`,
  `treedb.cache.vlog_outer_leaf_codec.*`, and `treedb.cache.vlog_block.*`
  counters so actual auto codec selection, outer-leaf codec distribution, and
  frame-K distribution remain available in benchprof output.
- For command-WAL adapter evidence, keep `treedb.command_wal.*`,
  `treedb.applied_command_lsn`, and `treedb.cache.checkpoint.*` counters
  together. The first group proves accepted/covered command frames; the
  checkpoint group measures explicit backend publication work and should not be
  conflated with `WriteSync`/`Batch.WriteSync` command-WAL sync cost.
- `benchprof_results.json` also preserves collection-storage suite metadata
  under `runs[].collection_workloads` when `unified-bench -suite
  collection_storage` is used. `benchprof` keeps those stable mode/workload names
  and semantic comparability fields in `insights.{md,json,html}` alongside the
  CPU/allocation profile summaries.
- Optional flags:
  - `-bin` if you want explicit symbolization target (otherwise profile-only mode is used)
  - `-run-md` to force a specific markdown log file for ops/sec parsing
  - `-out-html` to override the default HTML output path

## Maintenance Expectations

The standalone `BenchmarkAdaptiveMVCCSnapshotCommandWAL` in `TreeDB/caching`
captures public MVCC writes with a snapshot every 112 writes under relaxed and
durable command-WAL profiles. Run from the repo root:

```sh
GOWORK=off go test ./TreeDB/caching -run '^$' -bench '^BenchmarkAdaptiveMVCCSnapshotCommandWAL$' -benchtime=2240x -count=5 -benchmem
```

Use fixed counts of at least 1120 to reach adaptive selection. For a separate
single-row profiling run, restrict `-bench` to the desired profile/mode and add
`-cpuprofile cpu.pprof -memprofile allocs.pprof`; inspect with `go tool pprof`.
The text output reports `B/op`, `allocs/op`, `writes/s`, sampling/selection and
command-WAL counters. These Go test profiles are not benchprof inputs.

The standalone durable MVCC singleton route comparison is:

```sh
GOWORK=off go test ./TreeDB/mvcc -run '^$' -bench '^BenchmarkCommitAtCommandWALDurableSingleton$' -benchmem -benchtime=1000x -count=5
```

It compares public point and batch routes for inline, pointer and oversized
values, reporting `B/op`, `allocs/op`, frame/sync/checkpoint counters. Output is
Go benchmark text; optional Go test profiles are not benchprof inputs. Run
matched fresh-process controls on the same host for performance acceptance.

If `unified-bench` profile naming, profile-dir defaults, or benchmark test names
change, update `benchprof` in the same PR:

- filename parsing in `internal/benchprof/main.go`
- parser tests in `internal/benchprof/main_test.go`
- `cmd/unified_bench/profile_artifact_dir_test.go` expectations
- this README and `cmd/unified_bench/README.md`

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

`BenchmarkAlgorithmSparseUpdates` and `BenchmarkAlgorithmGetMany` emit ordinary
Go benchmark output and JSON diagnostic packets, as documented in
[`docs/benchmarks/treedb_algorithm_work_20261001`](../../docs/benchmarks/treedb_algorithm_work_20261001/README.md).
Their package-test profiles and counter-only overlays are not benchprof inputs.
The dedicated `capture.py prepare|capture|validate` flow emits `freeze.json`,
`execution.json`, `parsed.json`, and separately hashed stdout/stderr logs.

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

From the repository root, profile a closed split-leaf `application.db` or
`maindb` into a separate new or empty output directory with an existing parent.

```sh
LEAFGEN_PLAN_PROFILE_COUNT=3 scripts/leafgen_plan_profile.sh /path/to/application.db /path/to/artifacts/leafgen-plan
```

The standalone script runs `BenchmarkLeafGenerationPlanRetainedSourceReopen_SavedHome`
and `BenchmarkLeafGenerationPlanCached_SavedHome` in separate Go test processes.
Both read the saved store in place. The first opens a fresh read-only owner
before each plan and checks Close with the Go benchmark timer stopped. The
second warms the plan cache with an untimed call on a reused owner. The OS page
cache can stay warm. Go test CPU and heap profiles cover the entire process,
including setup and cleanup. Read `bench_{reopen,warm}.txt` for the timings and
allocation counts. Inspect `cpu_{reopen,warm}.pprof` and
`allocs_{reopen,warm}.pprof` with `go tool pprof` and `treedb_db.test`, or read
the matching CPU, alloc-space, and alloc-object top reports. These profiles use
the standalone Go test format outside the benchprof input workflow. Historical
`*_persisted.*` captures used a copied fixture and a reused owner.

### Leaf point lookup microprofiles

Capture `BenchmarkLeafPointMetadata`, `BenchmarkLeafCommonPrefixSuffixSearch`
(`TreeDB/node`), `BenchmarkPointValueMetadata` (`TreeDB/tree`) and
`BenchmarkSnapshotPublishedOwnedRead` (`TreeDB/caching`) sequentially in fresh
Go test processes:

```sh
RUN_DIR=/tmp/treedb_point_lookup_profiles scripts/treedb_point_lookup_profile.sh
# Bounded artifact smoke check; this does not measure throughput:
BENCHTIME=1x RUN_DIR=/tmp/treedb_point_lookup_smoke scripts/treedb_point_lookup_profile.sh
```

The default is `BENCHTIME=200ms`, count 1, with `GOWORK=off`. Each benchmark family
writes `<name>.txt` (Go benchmark stdout/stderr), `<name>.test` (test binary),
`<name>_cpu.pprof`, `<name>_allocs.pprof`, and matching `_cpu_top.txt` /
`_allocs_top.txt` reports. Names are `node_metadata`, `node_search`,
`tree_metadata`, and `cached_owned`. `source-head.txt`, `source-status.txt`,
`source-diff.patch`, `go-version.txt`, and `settings.txt` record source/toolchain
provenance.
Profiles include fixture setup and the whole test process; compare unprofiled
benchmark timing separately. These standalone Go profiles are **not benchprof
inputs** or unified-bench profile-dir artifacts; inspect them with `go tool pprof`.

The cached-owned family compares caller-owned `Get` and reusable-destination
`GetAppend` on 4096 published 256-byte values while retaining a queued unrelated
write. Setup/checkpoint/warmup are excluded from benchmark timers, but included
in process profiles. It isolates the cached wrapper, not generic concurrent
workload acceptance. See the [fixture and artifact contract](../unified_bench/README.md#owned-cached-snapshot-microprofile).

The corresponding single-family Go test profile command, from the repository
root, is:

```sh
GOWORK=off go test ./TreeDB/caching -run '^$' -bench '^BenchmarkSnapshotPublishedOwnedRead$' \
  -benchmem -benchtime=200ms -count=1 -timeout=2m \
  -cpuprofile=/tmp/cached_owned_cpu.pprof -memprofile=/tmp/cached_owned_allocs.pprof \
  -o=/tmp/cached_owned.test
go tool pprof -top /tmp/cached_owned.test /tmp/cached_owned_cpu.pprof
go tool pprof -top -alloc_space /tmp/cached_owned.test /tmp/cached_owned_allocs.pprof
```

## Canonical Quicksilver workflow

Quicksilver's optional `fixed-work` concurrent mode retains these profile names.
Its CPU scope ends after both reader and writer join; the default duration scope
ends at reader join. Allocation pprof includes phase-return orchestration and is
broader than the raw JSON `concurrent_work.both_join` MemStats cut. Benchprof
continues to use the original reader elapsed/throughput fields; matched allocation
must use the labeled raw JSON receipt. See
[the harness boundaries](../unified_bench/QUICKSILVER.md#supplemental-matched-concurrent-work).

The [canonical Quicksilver workflow](../../docs/benchmarks/treedb_quicksilver_workflow/README.md)
uses explicit public read/update phases and a package-build freeze. Its optional
standalone Go profiles use `go tool pprof`; their names/JSON/raw logs are not
benchprof or unified-bench profile-dir artifacts.

The standalone Quicksilver workflow packet also retains40 (pilot8)
WriteSync-only update acknowledgement samples, a separate fixed-present owned
Get concurrent reader, and explicitly scoped process IO counters. See
[its measured boundaries](../../docs/benchmarks/treedb_quicksilver_workflow/README.md);
these package packets are not benchprof profile-dir artifacts.

The native `unified-bench -suite quicksilver` exports ordinary results and
per-engine `quicksilver_hits/misses/mixed/concurrent` CPU/allocation captures.
Initial/final checkpoint labels are loaded from `checkpoint_durations_seconds`
so underscore-containing engine names parse correctly. `TreeDB` and
`TreeDB (bench_unsafe)` remain separate canonical result, stats, checkpoint and
throughput-table labels when both adapters are selected. `quicksilver_results.json`
contains the detailed workload oracle, timing, latency and process-allocation
observations; it is supplementary to the canonical benchprof inputs. Shared
block/mutex/trace artifacts cover the whole multi-engine suite, including setup
and verification. Throughput and profile-overhead observations must remain
separate. See the [suite contract and commands](../unified_bench/README.md#quicksilver-shaped-kv-workload).

Optional sparse maintenance churn retains the canonical read profile names and
labels restored-key/commit counts separately from default full-refresh stress.
Retained-final measurement (`-quicksilver-measure-dir`) runs the same reads and
an explicitly idempotent writer after pre-oracle proof, without load/restore;
post-checkpoint/reopen proof includes a live-key census. It exports the same
canonical read and final checkpoint artifacts, with zero initial checkpoint
duration and no initial checkpoint CPU file. An explicit initial profile request
is rejected. Existing parsers need no new phase names. Detailed state/fixture
labels and zero setup timings live in `quicksilver_results.json`.

The optional capture `rss_samples.jsonl` and its `.summary.json` sidecar are
external Linux process observations, not pprof/benchprof inputs. The reusable
owned-process helper also observes caller-attested native `treemap` invocations.
Absolute timestamps align these anonymous/file/RSS samples with existing churn
snapshots; sample maxima remain separate from `/usr/bin/time -v` HWM. Sampling
errors and absent samples invalidate capture and retain the failed packet. See
[the suite capture contract](../unified_bench/README.md#quicksilver-shaped-kv-workload).

Quicksilver canonical results also produce a point-read throughput table in
`insights.md/html` and `quicksilver_ops` rows in `insights.json`. These read
phases remain separate from the scan-specific throughput comparisons.

### Native fixed-quantum MVCC package profiles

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

### Native prune memory lifecycle packets

This Q32-only capture path is retired. See the source-bound supersession
record in the native fixed-quantum section above. Historical packets retain
their original validators, metrics and limitations; no current capture command
or ordinary-prune equivalent is provided.

## Native prune foreground pilot packets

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
produces a `gomap-r1-row-v1` packet and summary through
`scripts/r1_collection_capture.sh`. These dedicated workload artifacts are not
benchprof inputs and do not change the unified-bench profile filename contract.

The [R1 mutation width and request-size sweep](../collection_workload_bench/README.md#r1-mutation-width-and-request-size-sweep)
uses `R1_MODE=r1-mutation-sweep scripts/r1_collection_capture.sh` and the separate
`gomap-r1-mutation-sweep-v1` packet. A nonqualifying rehearsal uses
`-documents 32 -operations 2 -repetitions 1 -qualification rehearsal`.
It measures public cached durable acknowledgement costs and separate flush
counters across field widths and actual mutation request sizes. Its JSON,
source manifest and validator output are separate from benchprof inputs;
profile filenames and parsers are unchanged.
The producer's `r1-mutation-sweep-validate -semantic-only` result is always
`UNQUALIFIED`. Retained replay requires independent source, exact landing,
executing-binary and original-packet receipt pins; see the linked sweep contract
for all six required flags. Recorded physical file-sync calls must cover the
serial requests and written WAL bytes must be positive.

The standalone `BenchmarkR1Lifecycle5060` uses `scripts/r1_lifecycle_capture.sh`
with the supported-profile `gomap-r1-lifecycle-packet-v3` format, raw calibration/final process logs
and strict source/count validation. For a small nonqualifying rehearsal, use
`--qualification rehearsal --out /tmp/r1-lifecycle --repetitions 2 --epochs 3
--documents 32 --calls-per-epoch 8`. See the [lifecycle capture contract](../../TreeDB/docs/spec/r1-row-lifecycle.md#source-bound-standalone-capture).
These artifacts are separate from unified-bench profiles and benchprof inputs.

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

On Linux or macOS, capture a separate warm seek trace from the repository root
with TreeDB environment overrides unset. Use the standalone
[package benchmarks](../unified_bench/README.md#cow-physical-leaf-inspection)
for uninstrumented timing. The same guide includes the direct inspector command
for Windows.

```sh
OUT=$(mktemp -d /tmp/gomap_leaf_trace_XXXXXX)
GOWORK=off GOMAXPROCS=8 go test ./TreeDB/caching -run '^$' -bench '^BenchmarkCOWVerifiedLeafMissLifecycle$/^entries=128$/^distinct=false$' -benchtime=20000x -trace "$OUT/seek.trace"
go tool trace -pprof=syscall "$OUT/seek.trace" > "$OUT/seek-syscall.pprof"
go tool pprof -raw "$OUT/seek-syscall.pprof" > "$OUT/seek-syscall-stacks.txt"
```

Inspect the `SeekGEVersionRange` stacks for inspector `pread` calls from the
timed loop. Treat setup, warmup and full payload reads as separate costs.
Analyze the standalone Go trace with `go tool trace` and `go tool pprof`.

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

`BenchmarkStandalonePublicVectorBuildSaveLoad` and
`BenchmarkStandalonePublicVectorSearch` in `cmd/mongo_gateway_bench` exercise
ordinary BSON/HNSW APIs on the standalone owner. Their fixture, commands and
Go-row artifact boundary are documented in
[the Mongo benchmark README](../mongo_gateway_bench/README.md).
`BenchmarkStandalonePublicVectorSaveReopenLoad` also charges the physical
owner-close and fresh-owner reconstruction boundary.

`BenchmarkServiceSharedCOWConsumers` in `TreeDB/documentservice` measures
ordinary Get, filtered keyword, Dense and combined Hybrid through legacy/native
public constructors. Its fixed fixture, strategy/route attribution limits and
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


The private Linux `GOMAP_DIAGNOSTIC_STEADY_RUSAGE` opt-in records two bounded
process-usage reads around unified-bench's original `batch_write_steady` work
through its successful final checkpoint. See the [receipt boundaries and failure
contract](../unified_bench/README.md#opt-in-steady-work-process-usage-receipt).
Its WORK_INTERVAL JSON receipt is not a benchprof input, does not equal pprof's
sampled CPU population, and cannot certify later DB Close or lifecycle success.
An empty opt-in performs no usage reads/writes. Benchmark/profile names, parsers,
checker and gate thresholds remain unchanged.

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
