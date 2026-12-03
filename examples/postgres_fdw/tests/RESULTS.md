# PostgreSQL 17 FDW qualification

Tested on one Linux amd64 shared cloud VM (AMD EPYC 9V74, file-backed ext4,
PostgreSQL 17.12), using actual PostgreSQL statements over IPv4 loopback.
Both exercise the same parameterized SQL and have `fsync=on`,
`synchronous_commit=on`, and `full_page_writes=on`. The FDW uses native
TreeDB command-WAL-durable operations. Setup, seed, warmup, and teardown are
untimed. This is prototype evidence on one fixture and host, not a capacity
or hardware power-loss claim. See [the replay instructions](README.md).

## Transaction ownership: multi-client, deliberately slow

The default reopens the store and starts a native transaction per SQL
transaction; loopback clients to that store serialize before opening it.
For the initial layout with index leaves in the value log, two repeated
128-row passes completed all 40 smoke cells. The one-client median of the
per-trial p50s was:

| Operation | Native heap | TreeDB FDW |
|---|---:|---:|
| Point read | 0.071 ms | 27.954 ms |
| Four-row primary range | 0.138 ms | 23.430 ms |
| 16-row bucket lookup | 0.160 ms | 32.931 ms |
| Synced UPDATE | 0.450 ms | 41.237 ms |
| Synced four-row UPDATE (one ACK) | 0.442 ms | 44.502 ms |

With two sessions, FDW median latency was 63–89 ms by query shape; throughput
did not improve. This is a real design cost, not a fast drop-in replacement
for the PostgreSQL heap. A large explicit batch can amortize the ownership
boundary without deducing an ACK for each row.

The initial layout also failed a larger reopen test after 1,000 successful
16-row SQL UPDATE acknowledgements on a 2,048-row fixture. The follow-up
complete SELECT could not return successfully because the close-time native
checkpoint exceeded the value-log snapshot resource bound and required
recovery. This is an availability/correctness qualification failure, not a
valid benchmark cell and not evidence that acknowledged writes were lost.
An independently inspected repeat of the triggering configuration had
342 leaf value-log files with the ordinary COW limit of 256 resources.

**Repaired layout:** The final FDW stores index leaves in the pager without
changing WAL or synchronous commit. The new directory persisted
`index_outer_leaves_in_vlog: false`, and no leaf value-log segments were
observed in the repaired pass. The exact prior schedule now completed:
2,048 rows, 1,000 point reads, and 1,000 synchronous 16-row batches
(16,000 row updates) per engine. There were no errors and full byte-perfect
state verification passed after both timings. This removes the demonstrated
reopen failure for the tested 128-byte fixture; it does not prove a bound
for arbitrary large values or all call patterns.

| Final layout, 1,000 ops | Heap p50 / p99 / p99.9 | FDW p50 / p99 / p99.9 |
|---|---:|---:|
| Point read | 0.068 / 0.196 / 0.311 ms | 13.377 / 32.855 / 98.179 ms |
| Synced 16-row batch ACK | 0.414 / 0.779 / 1.724 ms | 24.351 / 53.465 / 145.551 ms |

The remaining default-owner overhead is substantial even though the known
capacity failure is removed. Prefer explicit multi-statement transactions
or a dedicated session where their ownership semantics fit.

## Session ownership: one dedicated connection

The FDW holds the native store open, but still starts and commits each SQL
transaction separately. The initial store acquisition was warmed **before**
timing. This is not a connection pool or a way to serve simultaneous clients
on a single store. With 2,048 rows, 128 buckets and three repeated trials
(client count 1, 256 reads or 128 write ACKs per trial per shape), the median
of the per-trial p50s was:

| Operation | Native heap | TreeDB FDW |
|---|---:|---:|
| Point read | 86 µs | 117 µs |
| 16-row primary range | 200 µs | 256 µs |
| 16-row bucket lookup | 196 µs | 266 µs |
| Synced UPDATE | 470 µs | 574 µs |
| Synced 16-row UPDATE (one ACK) | 552 µs | 692 µs |

One supplementary pass used 1,000 commands per lane and shape. Point-read
p50/p99/p99.9 was 72/487/1,337 µs (heap) versus 97/718/1,204 µs (FDW); the
16-row batch-UPDATE ACK was 502/2,238/10,225 µs versus 645/1,970/3,232 µs.
A sample of 1,000 offers only about one observation at the nominal p99.9
tail, and these results do not establish a durable-write tail advantage.

### 50,000-row mixed CRUD

Two repetitions of 25,000 seeded operations per lane, 95% point reads and
5% synced single-row updates. Across both repetitions, each engine executed
47,546 byte-checked reads and 2,454 sync updates with no errors. Both used
the same sequence, and all 50,000 rows were checked after each cell. Rates
are full-cell wall throughput, which includes client verification.

| Mixed metric | Native heap (rep 1 / rep 2) | TreeDB FDW (rep 1 / rep 2) |
|---|---:|---:|
| Operations/s | 8,513 / 9,031 | 7,893 / 7,690 |
| Point read p50 | 76 / 69 µs | 81 / 84 µs |
| Point read p99.9 | 0.60 / 0.91 ms | 1.05 / 1.04 ms |
| Synced UPDATE p50 | 439 / 388 µs | 429 / 488 µs |
| Synced UPDATE p99.9 | 2.67 / 3.54 ms | 3.32 / 3.74 ms |

In this specific workload the FDW achieved 93% and 85% of heap throughput,
respectively. The two update-tail samples include only 1,238 and 1,216
updates; use a higher sample target on a quiet host to qualify narrow gaps.

Separate `BEGIN; DELETE; INSERT; COMMIT` pairs stress deleting and reinserting
the same key in one real transaction. Each lane passed 1,000 pairs in each
repetition, zero errors, exact full-table verification. p50 was
0.434/0.435 ms (heap) versus 0.564/0.566 ms (FDW). This is a pair latency,
not separate DELETE-only or INSERT-only throughputs; the fixture also loads
50,000 distinct inserts and checks their bytes.

```sh
python3 -B tests/bench.py --ownership session --clients 1 --work-dir "$scratch" \
  --output /tmp/fdw-mixed-50k --rows 50000 --buckets 1024 --seed-chunk 2048 \
  --warmup 150 --mixed-ops 25000 --write-ops 1000 --trials 2 \
  --cases mixed,delete-reinsert
```

## Recovery: 20 backend SIGKILLs, no partial committed changes observed

Each ownership mode had five forced backend failures on the actual FDW and
the same five on the native heap comparator, in fresh private clusters.
The supervising process recorded explicit COMMIT/ROLLBACK results in its
separate fsynced ACK oracle. For every case it required the postmaster log
to identify the killed PID and announce recovery before inspecting all
primary records and the relevant secondary-bucket queries.

- Acknowledged transactions survived. Explicit rollback left no writes.
- Killing a backend after all DML replied but **before** sending COMMIT
  left the previous state intact.
- On the final build, one session-owner FDW race recovered the old state
  without an ACK, and two recovered the complete new state with ACKs.
  The three transaction-owner FDW races landed completely despite no
  received ACK. No partial mutation was observed. A lost connection alone
  does not say whether to retry.
- All four lane/mode combinations finished with the same independently
  expected full-row digest.

This uses backend SIGKILL, PostgreSQL crash recovery, and a reopened TreeDB
store. It does not validate power cut, PostgreSQL cross-engine atomicity,
replication, or PITR.

Local experiment artifacts preserve raw latency samples, plans, settings,
server logs, and the ACK oracle. The earlier outer-leaf transaction-owner
smoke and failure are labeled separately from the qualified pager-backed
build. No limits were increased to make the repaired workload fit.
