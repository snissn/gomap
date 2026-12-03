# FDW benchmark and crash-recovery replays

Install the PostgreSQL 17 extension as described in the [example README](../README.md).
The scripts take a PostgreSQL binary directory (or find it through `pg_config`).
They need Python 3.10+ and libpq, normally already present on a PostgreSQL host;
set `LIBPQ` to its full shared-library path if needed. The kill test additionally
requires Linux pidfd support and `/proc`. Run as an unprivileged user.

From the example directory:

```sh
# Select a filesystem you actually want to measure, preferably not tmpfs.
scratch=/path/to/test-volume
pg_bin="$(pg_config --bindir)"
python3 -B tests/bench.py --pg-bindir "$pg_bin" --work-dir "$scratch" \
  --output /tmp/treedb-fdw-bench
python3 -B tests/crash.py --pg-bindir "$pg_bin" --work-dir "$scratch" \
  --output /tmp/treedb-fdw-crash
```

The output directory must not exist. Neither script uses an existing cluster:
they create private, disposable PGDATA and use a random port bound only to
IPv4 loopback with a generated SCRAM password, then stop and remove the cluster. They explicitly enable `fsync`,
`synchronous_commit` and `full_page_writes`. The script preserves the server log
and will not remove the data if a running private server cannot be stopped.
Do not give these scripts a production volume or run under the PostgreSQL
production user's account. The benchmark can be demanding, especially on the
FDW lane; use this brief smoke before a sustained run:

```sh
python3 -B tests/bench.py --pg-bindir "$pg_bin" --work-dir "$scratch" \
  --output /tmp/treedb-fdw-smoke --rows 512 --buckets 32 --read-ops 32 \
  --write-ops 8 --clients 1,2 --trials 1
```

**Benchmark.** Both lanes have the same 128-byte fixture values, primary key,
and bucket index. They execute the same parameterized SQL through libpq, in
alternating lane order for each repeated cell. All returned read bytes are
checked and the complete contents are compared after each cell, including
rows untouched by the writes. Session startup, seed, and read warmup are
untimed. The update rows are partitioned between clients, so this is stress on
the overall storage path without artificially timing conflicting writes of
the same key. A batched UPDATE is one statement/commit/ACK, not a batch of
individual acknowledgements. `plans.txt` records the actual plans for each
shape; SQL-visible ORDER BY may be executed by PostgreSQL, not the FDW.
`latency.csv` stores each observation and `summary.json` has medians, nearest-rank
p95/p99/p99.9, row and operation rates, and settings. p99.9 is omitted below
1,000 operations per cell, and even 1,000 gives only one observation at that
nominal tail. Increase `--read-ops` / `--write-ops` and repeat on a quiet,
fixed machine before drawing strong tail conclusions. The measurements
include SQL planning, serialization and process overhead. They are not direct
engine benchmarks. `--heap-only` is a harness control, not an FDW result.

**Crash recovery.** Both lanes test committed, rolled-back and uncommitted
transaction visibility on mixed insert/update/delete statements, including
changes to the secondary index. The controlling process fsyncs an ACK oracle
outside PGDATA. It SIGKILLs only a verified direct child backend of the
private postmaster, then waits for the corresponding crash and ready messages
and successful connections before verifying the full expected contents.
These kill schedules respectively require all acknowledged changes to
survive, no uncommitted changes to survive, and (for a COMMIT already sent
without a definitive ACK) all or none of that transaction. Lanes share no
cluster in this test. Use `--lanes heap` for a native-only harness check or
`--commit-races 0` to skip the deliberately timing-dependent case. This is
process-failure/recovery evidence, not a power-cut test, a guarantee that an
unacknowledged commit never happened, or a proof of atomicity across engines.

For the dedicated-connection mode, add `--ownership session --clients 1`
to the benchmark and `--ownership session` to the recovery script. This mode
warms the initial TreeDB lease outside the timed region. It retains ownership
until that PostgreSQL backend disconnects and does **not** support multiple
sessions writing/reading the same store at once. The transaction-mode
measurements retain their distinct, more expensive ownership boundaries.

Use `--cases mixed,delete-reinsert` to run seeded 95/5 point-read / synced
UPDATE and synced transactional DELETE→reinsert pairs. Configure sample
count with `--mixed-ops` and `--write-ops`. Unsuccessful cells produce a
failure receipt and abort; no failed or short operations enter the timings.
See [measured results and recovery outcomes](RESULTS.md).

To qualify larger values, run the overflow replay and the crash replays with
the larger payload flag:

```sh
python3 -B tests/overflow.py --pg-bindir "$pg_bin" --work-dir "$scratch" \
  --output /tmp/fdw-overflow
python3 -B tests/crash.py --pg-bindir "$pg_bin" --work-dir "$scratch" \
  --output /tmp/fdw-crash-4k-tx --payload-bytes 4096
python3 -B tests/crash.py --pg-bindir "$pg_bin" --work-dir "$scratch" \
  --output /tmp/fdw-crash-4k-session --payload-bytes 4096 --ownership session
```

The default overflow replay times matched 1 KiB and 4 KiB synced updates
with two alternating connections under transaction ownership. Row checks also
cover empty values, payload-size boundaries, secondary membership, delete, and
reinsertion. The larger crash fixture shrinks and grows actual native chunks.

### Batch semantics and transaction recovery

`batch_validate.py` runs the real PostgreSQL planner and executor (not a unit
mock), compares large/empty and mixed-payload-size rows, and verifies native plan order
and batch activation. It also checks rescan/cursor lifetime, read-your-writes,
ordinary INSERT and binary COPY rollback after a late duplicate or oversized
payload, and per-row trigger behavior. Use a fresh output directory for each run.

```sh
python3 -B tests/batch_validate.py --pg-bindir "$pg_bin" --work-dir "$scratch"   --ownership session --output /tmp/treedb-fdw-batch-regression
python3 -B tests/crash.py --pg-bindir "$pg_bin" --work-dir "$scratch"   --ownership transaction --payload-bytes 4096 --group-rows 257   --bulk-mode insert --output /tmp/treedb-fdw-batch-crash
```

Set `--bulk-mode copy` for binary COPY instead of multi-row INSERT. For each mode
the external oracle still distinguishes statement success from durable COMMIT
acknowledgment; it verifies whole keyspace and secondary-index contents after
each private backend process failure. No shared server or power-loss claim.
