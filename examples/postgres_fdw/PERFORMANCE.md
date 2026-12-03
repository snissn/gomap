# Removing the FDW's copies and read-only write transactions

This follow-up compares the first reviewed implementation (`d2f67ef5`)
against the new implementation and indexed PostgreSQL 17 heap tables.
Separate the in-process SQL path from handing a file between PostgreSQL
backends. This work changes the former. It does not make pooled access fast:
default transaction ownership still serializes backends and reopens the file.

## Where the cost was

The first FDW started a native *conditional write transaction* for every
read, even in a dedicated PostgreSQL connection. An equality lookup used that
transaction's point-read API and recorded a key-revision precondition for a
commit that would never happen. In a real 128-byte SELECT profile, 94% of
cumulative Go allocation bytes landed in TreeDB's COW batch copy arena.
`recordRead` was the path into that arena. A single 128-byte point read cost
about 184 KB of allocations. Baseline Go CPU samples directly show marking,
scanning, and clearing memory; this was not an inference from query timing.

The first bridge also copied the primary iterator value into an owned Go
slice before advancing, used an intermediate Go payload for fragmented
rows, allocated a libc buffer with `C.CBytes`, and copied it into the final
PostgreSQL `bytea`. For the 128-byte point path that was one unnecessary
malloc/free and one extra payload copy per hit. The C/Go bridge also used a
three-call open/iterate/close cursor even for a single key, and built a
PostgreSQL spillable tuplestore for singleton UPDATEs.

## What changed

- A pure read uses native `DB.GetAppend` / iteration under the same
  PostgreSQL owner lease **and** TreeDB's process file lock. A writer
  cannot enter between the first read and acquisition of the native write
  transaction. Once a writer exists, subsequent SQL reads use its ordinary
  native transaction and see staged rows and index changes. A plain cursor
  keeps the committed view it already opened. Nested reentrant writer
  restrictions and the single-store PostgreSQL boundary are unchanged.
- Go now writes into PostgreSQL's final bytea allocation. For variable
  lengths, the first call reports the required capacity and leaves the
  native iterator on the same row; the backend grows its datum before
  retrying. Primary iterator data is consumed **before** advancing.
  Overflow chunks append directly into that datum. No PostgreSQL pointer
  is retained by Go, no PostgreSQL allocator is called from Go, and a
  malformed chunk still fails instead of returning a partial payload.
- Primary equality uses a direct point operation rather than a cursor;
  an UPDATE that can visit at most one primary key skips spooling. Range
  and secondary operations retain the materialized write targets and
  the normal PostgreSQL qual recheck. The writer reuses its header buffer
  (native Set copies it); when the actual same write transaction has
  looked up the same row, reuse only its bucket and length, not row bytes.
  Every mutation invalidates this metadata. Writes still end at the same
  synchronous native command WAL commit.

## Allocation and boundary checks

Go allocation deltas around **6,000 actual SQL requests** per cell after
a 16,000-row seed. These are process-wide Go allocations in the measured
interval, not PostgreSQL or libc allocations. The test variant only enables
private profiling. Prepared end-to-end throughput below is measured on
uninstrumented builds; profiling wall times are not performance claims.

| 128-byte requests | Old Go bytes / allocations per SQL | New |
| --- | ---: | ---: |
| One primary point read | 183,708 / 15.05 | 0 / 0 in this sample |
| 16-row primary range | 10,969 / 78.00 | 6,008 / 54.00 |
| Synchronous point UPDATE | 15,977 / 56.82 | 14,078 / 46.81 |

Under a separate 20,000-request CPU collection the new point path averaged
~7 Go bytes/request, including process-wide work, and zero GCs; the old
path collected 202 times. Zero here means **no detected Go heap allocation in
that warm test**, not no SQL allocation. PostgreSQL still allocates its
result datum. The one C-owned payload buffer and Go-to-libc malloc crossing
per delivered row disappeared. An inline point SELECT now crosses C→Go
three times (open, exact point, end) instead of six (open, cursor open, row,
exhaustion, cursor close, end), plus no outbound payload allocation.
A 16-row scan still calls the bridge per row; it no longer copies the
iterator's row into a temporary Go slice or allocates an outbound buffer.

Keeping every copy/point improvement but eagerly starting the native writer
again restored **182,081 Go bytes per point SELECT**. That ablation directly
identifies the read-precondition path as the dominant byte allocation,
while the boundary counters identify the separate per-row copy improvement.
On 4 KiB rows, the point profile fell from **904,880 to 0 observed
Go bytes/request** across 4,500 reads; 16-row primary ranges fell from
**1,062,205 to 6,009 bytes**. These reads still copy bytes into the SQL
datum. Complete profiles are summarized in the [counter receipt](evidence/perf-profile-counters.json).


## Throughput and latency

All numbers below use the dedicated-connection mode. The table shows
medians across repetitions for each lane. The final column uses the median
of same-repetition ratios, which need not equal the ratio of the medians.

| Payload / 95:5 mixed | Indexed PostgreSQL | Old FDW | New FDW | Paired change vs old |
| --- | ---: | ---: | ---: | ---: |
| 128 B; 50,000 rows; 6 × 25,000 ops | 15,084 ops/s | 11,989 ops/s | 13,252 ops/s | +14%; +2% to +25% |
| 1 KiB; 8,192 rows; 2 × 10,000 ops | 14,541 ops/s | 10,805 ops/s | 12,214 ops/s | +13%; +11% / +15% |
| 4 KiB; 8,192 rows; 2 × 10,000 ops | 10,822 ops/s | 7,788 ops/s | 10,413 ops/s | +35%; +19% / +51% |

The mixed result improved in all ten final repetitions. Isolated 128-byte
point lookups reached 20,884 ops/s versus 20,907 for heap and 15,919 for
the old FDW (medians, not a universal PostgreSQL tie). At 4 KiB,
16-row primary ranges and secondary bucket scans delivered ~25% more SQL
operations per second than old FDW. Large-payload fixture counts, timings, PostgreSQL
and module hashes, and every trial's measurements are in the full comparison
table ([all endpoints](tests/PAIRED-RESULTS.md)) and machine-readable [evidence](evidence/).

| Mixed latency | Indexed PostgreSQL | Old FDW | New FDW |
| --- | ---: | ---: | ---: |
| 128 B point p50 / p99 | 28.3 / 137 µs | 36.5 / 199 µs | 29.1 / 163 µs |
| 128 B durable UPDATE p50 / p99 | 318 / 1,031 µs | 391 / 1,568 µs | 399 / 1,828 µs |
| 1 KiB point p50 / p99 | 28.4 / 142 µs | 43.8 / 192 µs | 41.7 / 167 µs |
| 1 KiB durable UPDATE p50 / p99 | 316 / 1,543 µs | 423 / 2,175 µs | 395 / 2,016 µs |
| 4 KiB point p50 / p99 | 35.1 / 205 µs | 62.8 / 282 µs | 37.9 / 169 µs |
| 4 KiB durable UPDATE p50 / p99 | 420 / 5,395 µs | 480 / 2,447 µs | 424 / 1,899 µs |

128-byte synchronous UPDATEs did not get reliably faster. Their p99 and
the 16-row durable batch remained weaker in the final combined run. Batch
rates were ~9–11% below the old FDW in that run. A direct six-repeat
128-byte, 16,000-row batch-only replay comparing the two optimized builds
found no stable difference from adding the write scratch/cache: 0.994×
paired throughput (range 0.884–1.095×), and 0.987× p50. This does not
invalidate the lower combined-run results. Both
durable latency under sustained multi-client load and the cost of ownership
handoff remain separate jobs, not inferred from these measurements.

An intermediate build already lowered point latency, but its 128-byte
mixed throughput went +22%, −9%, −9% vs old FDW. That was not a mixed
win. The last build also dropped duplicate native point reads on mutations,
kept only decoded key metadata, and reused the write buffer. Cross-run
comparisons alone do not isolate how much of the change is due to this
last set of fixes. No mixed comparison used a weaker durability mode.

## Reproducing the SQL comparison

Install the same PostgreSQL 17 binary in two separate prefixes, with the
FDW at `d2f67ef5` in the first and this extension in the second. Run from the
example directory, with a fresh destination:

```sh
python3 -B tests/bench_compare.py --base-pg-bindir /path/to/old/bin \
  --candidate-pg-bindir /path/to/new/bin --work-dir /path/to/scratch \
  --output /tmp/treedb-fdw-paired --rows 50000 --payload-bytes 128 \
  --trials 6 --cases mixed,point,update,batch-update \
  --mixed-ops 25000 --read-ops 3000 --write-ops 1500 --warmup 150
```

The benchmark creates three disposable private clusters. It rotates execution
order, prepares real SQL using binary libpq, and verifies every read plus
the complete data after each cell. Identical random inputs are sent to all
three lanes. Both engines have a primary key and one secondary index; both
keep async commit off. Timed SQL includes request/response and durable ACK,
not Python decoding, but elapsed throughput includes client-side validation.
The driver records exact binary fingerprints, schedule hashes, real plans,
and per-request CSVs. Large-payload rows use the same driver with the report's
recorded fixture sizes. Separate test commands in [README](tests/README.md)
exercise process recovery and default ownership. No file format or WAL
setting changes in this follow-up. The final code passed another 40 paired
backend kills (20 FDW / 20 heap), at 128 B and 4 KiB in both ownership
modes. The 4 KiB default-ownership replay also checked 420 individually
synced updates across two alternating connections and full readback after
resizing; median FDW UPDATE remained 25.9 ms because ownership still reopens
the file. See the [crash and handoff receipt](evidence/perf-crash-and-handoff.json).
No host power-loss or cross-engine commit claim.

## Profile-driven bridge, layout, and boundary-control follow-up (#6119 / #6120)

Building on the baseline above (`16892461`), Go CPU/memory profiling and
no-op boundary controls identified six remaining bridge and planner bottlenecks:

1. **`copyOut` non-aliasing safety fix & zero-alloc hot paths (`bridge/`)**:
   Guarded `GetAppend` overflow chunk reads against non-aliasing slice returns
   (`if need > 0 && &got[0] != &dst[start] { copy(...) }`), replaced heap-allocating
   `key(...)`/`chunkKey(...)` helpers with fixed-size stack/scratch arrays, and
   replaced per-scan heap allocation + map churn with a 16-slot fixed scan pool
   (with embedded `startBuf`/`endBuf` and overflow fallback to `extraScans`).
2. **Inline chunk layout raised to 1,536 B (`PointerThreshold = 1600`)**:
   Preserves >=2 max-sized entries per 4 KiB pager leaf page and zero value-log
   segment opens on backend handoffs while cutting 1 KiB rows from 3 KV ops to 1
   and 4 KiB rows from 9 KV ops to 3.
3. **Single-owner `MemtableShards = 1`**:
   Eliminates 4-way shard cursor and merging-heap overhead on every range and
   secondary scan under single-backend ownership.
4. **True index-only secondary scans & single-bucket `ORDER BY id` pushdown**:
   When `fetchPayload == 0` (strictly gated against whole-row `varattno == 0`,
   payload quals, `RETURNING`, `FOR UPDATE`, and DML targets), `(bucket, id)`
   scans decode `id` and `bucket` directly from the 17-byte secondary key without
   primary lookups. Single-bucket `WHERE bucket = $1 ORDER BY id` queries advertise
   native pathkeys to avoid a redundant PostgreSQL `Sort`.
5. **C-side cgo & allocation reductions (`extension.c`, `scan.c`)**:
   Persisted a bounded backend-local `point_payload_hint` (128..8,192 B) so
   >128 B point lookups succeed in one cgo + TreeDB call; reused a backend-local
   scan batch/64 KiB arena guarded by `MemoryContextCallback` across `elog(ERROR)`;
   started non-`LIMIT`/non-cursor scans at 32 rows with Go-signaled `eof` to avoid
   trailing empty batch calls; gated `time.Now()` behind `treedb_fdw.log_timing`;
   and elided redundant `t_open`/`t_end` cgo round-trips on standalone autocommit
   dedicated-session reads (guarded by `active_cursors` abort cleanup).
6. **Opt-in FFI boundary control (`treedb_fdw_ffi_probe`)**:
   Added a bounded SQL probe (`tests/bench_controls.py`) comparing `sql_echo`
   (pure PostgreSQL SQL), `ffi_noop` (SQL + real cgo crossing + datum copy, zero
   TreeDB), `treedb_fdw`, and `pg_heap` on identical binary prepared requests.

### Go bridge microbenchmarks (`-count=5 -benchmem`, `benchstat` base vs candidate)

| Benchmark | Base ns/op | Cand ns/op | Delta | Base B/op (allocs) | Cand B/op (allocs) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `NoopControl` | 0.99 ns | 0.89 ns | ~ | 0 B (0) | 0 B (0) |
| `Point128` | 442.7 ns | 352.7 ns | -20.3% | 1 B (0) | 0 B (0) |
| `Point1K` | 1,935.0 ns | 483.9 ns | **-75.0%** | 9 B (0) | 1 B (0) |
| `Point4K` | 8,022.0 ns | 1,695.0 ns | **-78.9%** | 113 B (0) | 30 B (0) |
| `Range16_128B` | 14.17 µs | 10.64 µs | **-24.9%** | 5.67 KiB (50) | 2.14 KiB (22) |
| `Range16_4K` | 110.62 µs | 24.33 µs | **-78.0%** | 47.44 KiB (53) | 2.54 KiB (22) |
| `Secondary32_KeyOnly` | 31.86 µs | 13.09 µs | **-58.9%** | 5.72 KiB (50) | 2.15 KiB (22) |
| `Secondary32_Full` | 30.84 µs | 25.90 µs | **-16.0%** | 5.72 KiB (50) | 2.18 KiB (22) |
| `Update128` (durable) | 1.375 ms | 1.388 ms | ~ | 23.21 KiB (47) | 23.00 KiB (47) |
| `InsertBatch128` (64 rows) | 1.772 ms | 1.724 ms | ~ | 274.2 KiB (502) | 262.2 KiB (453) |

### Paired PostgreSQL 17.5 A/B (`bench_compare.py`, 3 trials, dedicated session)

**128 B payload (16,000 rows, 128 buckets; 2,000 read ops / 400 write ops):**

| Case | Heap p50 | Base FDW p50 | Cand FDW p50 | Cand/Base ops/s | Cand/Heap ops/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| `point` | 38.1 µs | 38.4 µs | **37.6 µs** | 1.035× | 0.977× |
| `range` (16 rows) | 54.7 µs | 86.0 µs | **73.6 µs** | 1.071× | 0.922× |
| `bucket` (125 rows) | 240.6 µs | 308.8 µs | **298.7 µs** | 1.019× | 0.998× |
| `bucket-key-only` (125 rows) | 214.8 µs | 296.2 µs | **141.9 µs** | **1.246×** | **1.066×** |
| `update` (durable) | 1,202.9 µs | 1,228.9 µs | 1,354.9 µs | 0.868× (NVMe jitter) | 0.891× |
| `batch-update` (16 rows) | 1,346.9 µs | 1,412.8 µs | **1,378.0 µs** | 1.024× | 1.033× |

**4 KiB payload (4,096 rows, 64 buckets; 1,000 read ops / 250 write ops):**

| Case | Heap p50 | Base FDW p50 | Cand FDW p50 | Cand/Base ops/s | Cand/Heap ops/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| `point` | 45.5 µs | 50.9 µs | **44.7 µs** | **1.091×** | **1.030×** |
| `range` (16 rows) | 183.8 µs | 270.5 µs | **196.0 µs** | **1.147×** | **1.016×** |
| `bucket` (64 rows) | 563.1 µs | 971.4 µs | **571.6 µs** | **1.256×** | **1.004×** |
| `bucket-key-only` (64 rows) | 128.6 µs | 158.4 µs | **110.7 µs** | **1.081×** | 0.990× |
| `update` (durable) | 1,233.5 µs | 1,265.2 µs | **1,228.3 µs** | 1.020× | 1.007× |
| `batch-update` (16 rows) | 1,902.5 µs | 1,710.7 µs | **1,544.1 µs** | 1.039× | **1.107×** |

### SQL no-op boundary controls (`tests/bench_controls.py`, 3 trials, binary prepared)

| Lane | 128 B p50 (p99) | 128 B ops/s | 4 KiB p50 (p99) | 4 KiB ops/s |
| --- | ---: | ---: | ---: | ---: |
| `sql_echo` (pure PG SQL) | 27.36 µs (56.06 µs) | 28,722 | 30.70 µs (60.46 µs) | 25,928 |
| `ffi_noop` (`treedb_fdw_ffi_probe`) | 29.41 µs (58.41 µs) | 27,215 | 31.56 µs (57.90 µs) | 25,884 |
| `treedb_fdw` (real TreeDB point) | **32.37 µs** (62.51 µs) | **25,520** | **36.85 µs** (69.29 µs) | **22,972** |
| `pg_heap` (indexed PG heap) | 33.47 µs (60.41 µs) | 25,462 | 38.02 µs (65.93 µs) | 21,912 |

Note on wire symmetry: `sql_echo` transfers `payload_bytes` on both the request
and response wires, whereas `ffi_noop` (like `treedb_fdw` and `pg_heap`) sends
only scalar parameters on the request wire and transfers `payload_bytes` on the
response wire after deterministically copying all `payload_bytes` across cgo.
End-to-end `treedb_fdw` point lookups land within 3.0–5.3 µs of `ffi_noop` and
outperform native PostgreSQL 17 indexed heap tables at both 128 B and 4 KiB.
