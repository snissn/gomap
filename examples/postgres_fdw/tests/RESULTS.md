# PostgreSQL 17 FDW qualification

The current example uses pager-backed TreeDB leaves and inline native
fragments for larger SQL values. Both ownership modes commit writes with
TreeDB's command WAL and `CommitSync`. We tested the same SQL against native
PostgreSQL and the FDW on a Linux amd64 cloud VM (AMD EPYC 9V74, ext4,
PostgreSQL 17.12), using loopback libpq, with `fsync`,
`synchronous_commit`, and `full_page_writes` enabled. These are local
prototype measurements, not capacity, replication or power-loss claims.
See [replay instructions](README.md).

## Dedicated session: 50,000-row mixed CRUD

Keeping the store open for one dedicated connection removes reopen time
without weakening each SQL commit. It does **not** let multiple connections
use that store at once. On a 50,000-row fixture, two matched repetitions
of 25,000 seeded SQL operations per engine checked 47,546 point reads
byte-for-byte and 2,454 synced updates. Both engines passed full-row
verification after every cell, with zero errors.

| Mixed metric | Native heap (rep 1 / rep 2) | TreeDB FDW (rep 1 / rep 2) |
|---|---:|---:|
| Operations/s | 7,635 / 8,616 | 7,259 / 7,700 |
| Point read p50 | 77 / 74 µs | 88 / 86 µs |
| Point read p99.9 | 1.12 / 0.79 ms | 1.29 / 0.55 ms |
| Synced UPDATE p50 | 477 / 433 µs | 486 / 475 µs |
| Synced UPDATE p99.9 | 13.85 / 4.51 ms | 4.47 / 2.97 ms |

The FDW delivered 95% and 89% of native throughput in these repetitions.
The UPDATE p99.9 samples are small (1,238 and 1,216 updates) and noisy;
these numbers do not establish a durable-tail advantage. Throughput
includes client-side verification but excludes setup and warmup.

In two separate 1,000-operation cells, both engines also passed
`BEGIN; DELETE; INSERT; COMMIT` of the same key with full byte verification.
Pair p50 was 0.461/0.432 ms for heap and 0.568/0.621 ms for FDW.
This is a pair latency, not separate DELETE and INSERT rates.

For comparison, one dedicated client on a 2,048-row fixture was measured
over three repeated small cells (medians of per-trial p50s):

| Operation | Native heap | TreeDB FDW |
|---|---:|---:|
| Point read | 63 µs | 126 µs |
| 16-row primary range | 133 µs | 180 µs |
| 16-row bucket lookup | 141 µs | 219 µs |
| Synced UPDATE | 369 µs | 432 µs |
| Synced 16-row UPDATE, one ACK | 455 µs | 588 µs |

## Transaction ownership: matched handoffs

Default mode reopens the store for each autocommit transaction and serializes
clients of the same store. It is substantially slower than native heap;
explicit multi-statement transactions can amortize ownership. The current
FDW passed 1,000 point reads and 1,000 synchronous 16-row batch updates
(16,000 row changes) per engine on a 2,048-row, 128-byte fixture. Every
cell passed full readback.

| Workload, 1,000 samples | Native heap p50 / p99 / p99.9 | TreeDB FDW p50 / p99 / p99.9 |
|---|---:|---:|
| Point read | 0.113 / 0.255 / 0.820 ms | 18.299 / 49.793 / 97.698 ms |
| Synced 16-row batch ACK | 0.412 / 2.357 / 4.336 ms | 21.658 / 71.890 / 136.185 ms |

A second replay exercised 300 distinct rows and 420 individually synced
updates per payload size and engine. It alternated two PostgreSQL connections,
but did not issue simultaneous requests. Both engines returned identical
full-row digests after the workload and after 16 resizes across inline and
chunk boundaries. The test checked membership on the old and new secondary
buckets, empty values, deletion, and reinsertion of the same key. SQL
readback checks observable rows and suffixes, not physical space reclamation.

| Payload | Native heap p50 / p99 | TreeDB FDW p50 / p99 |
|---|---:|---:|
| 1 KiB | 0.388 / 1.149 ms | 25.886 / 81.755 ms |
| 4 KiB | 0.468 / 1.657 ms | 27.677 / 66.947 ms |

These tests do not establish tail latency for an untested payload size,
load shape or concurrent writer population.

## Process recovery: 40 paired backend kills

For each combination of 128-byte or 4 KiB values, transaction or session
ownership, and heap or FDW, the harness killed five backends in disposable
clusters. The 4 KiB case shrinks and grows actual overflow values, changes
their secondary keys, and deletes and inserts multichunk rows. An external
oracle fsyncs acknowledgements before killing the backend and requires
PostgreSQL to log crash and recovery before checking the complete primary
rows and relevant buckets.

- All acknowledged changes survived. Explicit rollback left no writes.
- No staged writes survived when the backend was killed before sending
  COMMIT, even though its DML had replied.
- After COMMIT had been sent, a lost reply could mean all or none of the
  transaction landed. Both outcomes occurred and no partial mutation was
  observed. An ACK always implied the complete new state.
- All four lane/mode combinations reached the same independently expected
  final full-row digest at each payload size.

This is backend SIGKILL and reopen evidence, not a hard power-cut test.
It does not cover atomicity including ordinary PostgreSQL writes,
replication, or PITR.

## What the large replays caught

Two earlier layouts failed sustained transaction-owner reopens. First,
outer index leaves in the value log hit the COW snapshot resource bound
after 1,000 16-row updates. Moving index leaves into the pager repaired that
128-byte workload, but 4 KiB rows still created out-of-line value-log files
and could trip the same resource bound after roughly 255 handoffs. The
original chunked codec kept the first 487 payload bytes in the primary key's value
and the rest in 500-byte entries (since raised to 1,523 / 1,536 bytes with
`PointerThreshold = 1600`) in the same native transaction. The replays
above demonstrate both repaired workloads without raising the resource
limit or dropping sync. The original failure was a read/close failure
during verification, not an observed loss of acknowledged data.
