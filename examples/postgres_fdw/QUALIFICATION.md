# What costs time and space?

The FDW has two legitimate answers depending on who owns the TreeDB file. PostgreSQL uses a process per connection; upstream TreeDB has one writable process per store. The default supports different connections by reopening on each transaction. Holding a single dedicated connection removes the file handoff, not the transaction or durable commit.

## Where the time went

On the pager plus bounded-overflow format, median microseconds across 60 ordinary single-row SQL autocommits per cell. Timers bracket actual Go API calls in the normal FDW, not a synthetic key loop. The transaction body covers SQL-side work between native begin and end. Client time also includes the round trip, planning, locks and logging. Independent phase medians need not add to the client median.

| Ownership / SQL | TreeDB open | Begin | Body | End (read close / write CommitSync) | DB close | Client |
|---|---:|---:|---:|---:|---:|---:|
| Transaction / point read | 13,240 | 120 | 97 | 4 | 762 | 15,147 |
| Transaction / update | 12,048 | 145 | 120 | 479 | 8,208 | 22,143 |
| Dedicated / point read | 0 | 6 | 10 | 1 | 0 | 77 |
| Dedicated / update | 0 | 9 | 17 | 223 | 0 | 364 |

In dedicated mode the zeros mean **no open/close call occurred during those transactions**, not that opening is free. The update cost is still dominated by its acknowledged durable commit. This run used a shared Linux VM and 128-byte rows; it diagnoses the mechanism, not a hardware latency constant. [Timing receipt](evidence/timing.json). Reproduce with `python3 -B timing.py --pg-bindir … --work-dir … --output /tmp/fdw-timing`.

## Allocated disk and backend memory

Two fresh private PostgreSQL 17.12 clusters, each with 65,536 rows, a primary and one secondary index, and 8 MiB of deterministic 128-byte pseudo-random payloads. Insert in batches of 1,024; close the writer, read every row with a new backend, then disconnect and CHECKPOINT. Matched checks: row count 65,536; payload bytes 8,388,608; ID sum 2,147,450,880; bucket sum 33,521,664.

* Heap + toast + PG indexes: **15.47 MiB**. TreeDB native files including its own WAL: **20.03 MiB**, of which **4.01 MiB** was WAL. PostgreSQL relation bytes exclude its cluster WAL, so these are **not** a total-storage winner/loser comparison.
* Total filesystem allocation growth inside the private PGDATA (including any new WAL segments): **31.45 MiB** heap vs **20.03 MiB** TreeDB. This small fixture straddles PG WAL segment allocation; do not extrapolate the ratio.
* The new backend's proportional resident memory (PSS) before open → after the full scan: **5.84 → 20.27 MiB** heap, **5.94 → 47.81 MiB** TreeDB. The latter includes a loaded Go runtime and the live store. This is per-backend PSS, not total machine memory or engine cache size.
* Matched SQL ingest: **0.71 s** heap, **0.97 s** dedicated-owner FDW (one observation each). Use the repeated [CRUD qualification](tests/RESULTS.md), not these setup times, for a speed comparison.

[Footprint receipt](evidence/footprint.json). Reproduce with `python3 -B footprint.py --pg-bindir … --work-dir … --output /tmp/fdw-footprint`. Data, scripts and comparisons are scoped to this experimental row format.

## Does PostgreSQL actually use the TreeDB indexes?

On 4,096 seeded rows, EXPLAIN ANALYZE reported **1** native row fetched for a primary-key lookup, **16** for a 16-row primary range, and **32** for the 32 rows matching a secondary bucket. The equivalent unsupported expression `id % 128 = 7` returned the same 32 records but fetched **all 4,096** before PostgreSQL filtered them. [Exact receipt](evidence/pushdown.json), reproduced by `regression.py`.

## Decision

Use transaction handoff when different backends must take turns and the queries or batches are large enough to amortize it. Do not recommend it for pooled single-row OLTP. A dedicated backend runs indexed SQL in the same latency range as native PostgreSQL on this host. It did not beat native heap on repeated mixed CRUD. Supporting that latency for several ordinary concurrent backends would require a different ownership model; PostgreSQL planner tuning alone cannot recover the measured file-open cost.

For correctness limits and installation see the [FDW README](README.md). See [tests/RESULTS.md](tests/RESULTS.md) for raw benchmark scope, recovered data, and the distinction between process crashes and machine power loss.
