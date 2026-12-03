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
operations per second than old FDW. Wide fixture counts, timings, PostgreSQL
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
and per-request CSVs. Wide rows use the same driver with the report's
recorded fixture sizes. Separate test commands in [README](tests/README.md)
exercise process recovery and default ownership. No file format or WAL
setting changes in this follow-up. The final code passed another 40 paired
backend kills (20 FDW / 20 heap), at 128 B and 4 KiB in both ownership
modes. The 4 KiB default-ownership replay also checked 420 individually
synced updates across two alternating connections and full readback after
resizing; median FDW UPDATE remained 25.9 ms because ownership still reopens
the file. See the [crash and handoff receipt](evidence/perf-crash-and-handoff.json).
No host power-loss or cross-engine commit claim.
