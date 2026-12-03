# Batching SQL without moving the durability boundary

Comparison baseline: this same FDW at `8aa880a15a79`, same stock PostgreSQL
17.12, verified binary libpq traffic over private loopback, one dedicated
connection, with native heap + primary/secondary indexes as a third control.
All large seeded comparisons kept the same payload, both indexes and
synchronous acknowledgment. Timed reads include getting the complete SQL
result; independent key/payload checks are outside the latency sample.
Neither this work nor the prior test uses a live service, relaxes sync, or
changes the storage format.

## Reads

- A single-key lookup keeps the direct bridge. Range and secondary scans fill
  a PostgreSQL-owned arena once per native batch, and still return one
  executor slot at a time. Bytes go straight to the arena's final `bytea`
  layout, with no additional C payload copy. Refill starts with one row,
  grows adaptively up to a bounded size, and handles a large single row
  separately. PostgreSQL-owned copies outside the FDW (for example sort or
  wire output) are not eliminated.
- A proven signed-key order can replace PostgreSQL Sort. Only supported
  prefixes of native primary `(id)` and secondary `(bucket,id)` in a common
  direction are advertised. Secondary gathers preserve their index order.
  Computed expressions and unsupported orderings still get a PostgreSQL sort.
- If the secondary scan resolves to a single bucket, a supported id range
  narrows the actual native half-open composite key range. Residual PostgreSQL
  checks stay in place. On a 1,000-entry bucket, a generic prepared query for
  two matching ids packed exactly 2 instead of 1,000 rows; paired median
  latency was 626–661 µs before and 70–90 µs after (350 calls/cell, three
  alternate-order pairs). NULL and impossible bounds fetch no native rows.
- For eligible read-only projections that do not refer to payload, the
  iterator validates the row header and omits payload assembly. Payload
  expressions, full-row references, and modifying plans are not shortcuts.

### Same-host directional evidence

All numbers below are SQL round-trip p50 through receipt of real rows. Two
values give the two opposite-order repetitions; the raw evidence includes
p95/p99. Large ranges still generally lose to heap. Variability in the small
read cells and shared-host tails makes a general tail or point claim unwarranted.

| Fixture and request | Prior FDW | Batched FDW | Indexed PostgreSQL |
| --- | ---: | ---: | ---: |
| 50k × 128 B, 2,048 ordered rows | 2.54 / 2.19 ms | 1.66 / 1.55 ms | 1.35 / 1.05 ms |
| 50k × 128 B, 2,048 unordered rows | 2.35 / 2.13 ms | 1.66 / 1.44 ms | 1.34 / 1.22 ms |
| 1M × 128 B, 2,048 ordered rows | 2.08 / 2.33 ms | 1.89 / 1.84 ms | 1.22 / 1.15 ms |
| 1M × 128 B, 2,048 unordered rows | 2.66 / 2.34 ms | 1.93 / 1.90 ms | 1.20 / 1.04 ms |
| 1M × 128 B, bounded ORDER BY LIMIT 1 | 1.14 / 1.19 ms | 50 / 46 µs | 44 / 49 µs |
| 8,192 × 4 KiB, 2,048 full rows | 27.7 / 31.6 ms | 19.1 / 22.0 ms | 18.2 / 20.7 ms |
| 8,192 × 4 KiB, 2,048 projected keys | 13.0 / 17.8 ms | 1.42 / 1.32 ms | 0.61 / 0.89 ms |
| 8,192 × 4 KiB, COUNT over 2,048 rows | 11.18 / 10.24 ms | 1.06 / 0.64 ms | 0.165 / 0.171 ms |

Measurements represent successive verified scan builds: first batch
implementation (50k), ordered/reverse scans (1M), then projection (4 KiB).
They are not retroactively relabeled as one binary. At 1.126M delivered range
rows, the same instrumented binary-return workload crossed C→Go 1,127,500
times before and 13,200 after (85× fewer), and FDW-owned PostgreSQL
alloc/resize calls fell from 1,127,500 to 5,500. Go's direct payload copy volume
stayed 144 MB; Go heap allocation for those scans stayed about 6.6 MB before
and after. PostgreSQL executor memory beyond the FDW is not included in the
alloc-call count. Adaptive arena tuning later cut payload scratch requests
for a 1,024-row scan at 128 B from 107,520 to 25,888 bytes at the same 12
bridge calls, plus one fixed metadata allocation. Payload-free projection
requests no arena bytes. Full 4 KiB fragment traversal by an additional
iterator instead of point fetches was tested and dropped: it was slower
on every matched backend-only test, including 1,024-row requests.

## Loading and the existing atomic transaction limit

Multi-row INSERT uses bounded PostgreSQL batch callbacks where the executor
can safely batch. The default binary COPY path deliberately avoids
PostgreSQL 17’s generic FDW outer slot buffer: that implementation cut
96,000 bridge calls to 1,536 for 96 durable 1,000-row batches, but COPY
ACK p50 worsened from 5.06 to 6.23 ms and total wall time from 0.54 to
0.72 s. PostgreSQL materialized up to 1,000 slots for each statement.
A packed C buffering alternative did not beat the simpler native fused
scalar path: across four runs its median whole-load rate was 160 vs 181k
at 1,000 rows per ACK and 216 vs 225k at 8,000. Those alternatives are
not the FDW default.

Inline rows use a fused native check-and-stage operation.
The conditional transaction's write key already carries the same opening-cut
conflict validation; only a redundant successful-insert read precondition
is removed. An observed duplicate still retains its dependency. Four native
matched trials at 128 B/1,000 rows show 7.7% fewer Go allocation bytes and a
paired 8.8% improvement through `CommitSync` (three of four trials); the
native-only 4 KiB/640-row improvement was 3.25%. These are native tests,
not claims about total SQL performance. Applying fusion to 4 KiB SQL COPY
was not a reliable improvement: in the 640-row, 32,000-row-store recheck
it hurt the last interval in two of three pairs and worsened ACK p99 in
all three. The FDW therefore retains the established staged chunk path
for fragmented rows instead of changing its larger-value write behavior.

For 128-byte values, six engine/variant lanes were each loaded to 1 million
rows, and both indexes and every payload were verified after reopening. At
1,000 rows per durable binary COPY, throughput over the last 750,000 rows was
134/111k rows/s before and 151/147k after, against 163/171k on heap. Median ACK
latency in that interval was 5.93/6.31 ms before, 5.51/5.52 ms after and
4.30/4.14 ms on heap. Growth-stage results were not uniformly faster.
The simpler fused insertion applies to the unchanged durable write boundary;
no claim of universal parity with native heap COPY. The repeated 8,000-row
COPY under the same fixture gave 184/194k rows/s in the last interval
(prior 204/173k, heap 248/232k). It was not a consistent 8,000-row rate
improvement; the measured ACK tail was lower in those two 94-sample
intervals, which is not enough for a production tail claim.

An additional native sorted-put experiment routed all eligible fixture rows
through the existing sorted buffer and cut Go allocation bytes by up to ~32%.
It was still slower on the 128 B synchronized write workloads, and was
not adopted. Allocation reduction alone was not a sufficient gate.

A COPY statement remains atomic. No internal group causes a CommitSync or
intermediate acknowledgment. Before the new work, a direct 12,000×128 B
reproduction could reserve ~64.8 MB plus a projected ~10.7 MB against a
64 MiB limit, and was rejected before WAL append; a normal reopen found
no rows. Reducing duplicate tracking is not a proof that arbitrary large
atomic requests fit. Use explicitly sized, separately committed operations
if that is acceptable to the caller. Matched SQL copies with 8,192 small
rows succeeded and 10,000, 12,000, and 16,000 refused with zero rows
visible after reopen in both FDW builds; these are fixture-dependent
observations, not a documented general row-count limit. Increasing a memory budget, deferring
checkpoint, or splitting an atomic operation behind the client's back
would not be equivalent.

## Regression and durability reruns

See [runnable tests](tests/README.md). Each paired crash run checks every
payload byte and both index paths after recovery. The final integration build
passed 40 private process kills (20 FDW and 20 native-heap controls, in groups
of five per engine for each ownership and payload/operation mode), including
128-byte binary COPY and 4 KiB batched INSERT. It also passed the exact
planner, scope, transactional and cursor regressions under both ownership
modes. A durable COMMIT ACK is required to survive; around an interrupted COMMIT with no ACK, either all
or none can survive. This is about a private PostgreSQL backend process
failure, not drive/power loss or PostgreSQL WAL integration.
