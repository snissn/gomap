# TreeDB foreign data wrapper for PostgreSQL 17

Query an embedded TreeDB with ordinary PostgreSQL SQL. The first table format has three columns: a signed 64-bit primary key, a signed 64-bit secondary key, and a binary payload (up to 1 MiB for this experimental format). The secondary index is optional to *query*, but is always maintained in this format. This is an experimental Linux integration, not a table access method or a replacement for PostgreSQL WAL.

```sql
CREATE EXTENSION treedb_fdw;
CREATE SERVER tree FOREIGN DATA WRAPPER treedb_fdw;
CREATE FOREIGN TABLE events (id bigint NOT NULL, bucket bigint NOT NULL, payload bytea NOT NULL)
  SERVER tree OPTIONS (store 'events');
INSERT INTO events VALUES (10, 4, decode('0061ff','hex'));
SELECT * FROM events WHERE id = 10;
EXPLAIN (COSTS OFF) SELECT * FROM events WHERE bucket = 4;
BEGIN;
UPDATE events SET bucket = 7 WHERE id = 10;
DELETE FROM events WHERE bucket = 7 RETURNING id;
ROLLBACK;
```

## Storage and query behavior

PostgreSQL parses, plans, filters and joins. The FDW opens TreeDB **inside the backend** on first execution and calls a private C ABI built from this checkout's public TreeDB Go API. No SQL is reparsed, and there is no service or replication pipeline. It does not depend on PR #6104's experimental raw C ABI or PR #6094's Go-side SQL parser.

In a dedicated TreeDB keyspace, primary keys use `01 | ordered-id`, and their values contain a version byte, ordered bucket, payload length and the first 1,523 payload bytes. Secondary keys use `02 | ordered-bucket | ordered-id`. Integers are fixed-width, sign-flipped big-endian so native byte ordering matches PostgreSQL signed order. Changing a bucket removes the old entry, stages the new one and updates the payload in a **single native conditional transaction**. Secondary queries walk the bounded composite-key range; key-only queries (`SELECT id, bucket` / `COUNT(*)`) read directly from the secondary index without fetching primary rows, while payload queries fetch only matching primary rows. PostgreSQL does not own a second copy of the index.

The index leaves live in TreeDB pager pages (`MemtableShards = 1` for single-owner backend access, `PointerThreshold = 1600`). Payload bytes beyond the first 1,523 are stored as ordered 1,536-byte native records under `03 | ordered-id | chunk-number`, keeping at least two max-sized entries per 4 KiB leaf page and zero value-log segments per handoff. Shortening or deleting a row also deletes its surplus chunks, in the same native transaction as the row and secondary entries. This avoids opening a new value-log segment for each large write when ownership changes; the original native layout exhausted its 256-resource COW budget after about 255 reopen/write cycles with 4 KiB rows. There is no second store or custom log. The tradeoff is more TreeDB key reads/writes for large values. `bytea` larger than 1 MiB is rejected, not truncated; native per-transaction admission limits still apply.

EXPLAIN names the primary point lookup, primary range, bounded secondary index, or full primary scan. Integer equality and ordered comparisons against constants and parameters can push down, including reversed comparisons and conjunctions. All quals are rechecked in PostgreSQL. PostgreSQL still plans joins, aggregation, LIMIT and unsupported expressions. It can skip its Sort when an eligible native primary or secondary scan already supplies the requested order. A range scan fills bounded batches of rows on demand; each PostgreSQL callback still returns one tuple. Key-only read plans skip assembling unused payload bytes and execute secondary `(bucket, id)` scans index-only without primary lookups; single-bucket `WHERE bucket = $1 ORDER BY id` scans stream in native key order without a PostgreSQL Sort. Planner cardinalities are simple estimates, not stored statistics. Regular SELECT streams; modifying statements spool source rows with PostgreSQL's work_mem/spill mechanism before changing the native index. No target row can be revisited because its indexed value changed. UPDATE FROM, DELETE USING, and modifying statements that reference more than one foreign-table range entry (including a self-subquery or alias) are rejected. Reentrant TreeDB operations (for example a non-inlined SQL function or trigger reading this store during an UPDATE) also reject rather than observing partial statement results. A nested TreeDB writer inside a running SELECT that references any foreign table is rejected too. A hidden STABLE lookup using an older PostgreSQL snapshot also rejects rather than incorrectly seeing writes that a VOLATILE helper staged inside the same command; a cursor declared on the committed view keeps that view across later statements, even before its first FETCH. A cursor declared after staged writes must close before further mutations in the same transaction. TreeDB transactions expose staged writes and the v1 bridge does not pretend to implement PostgreSQL's statement-start command snapshots or heap TID de-duplication for these shapes.

## Transaction boundary and operational limits

* **READ COMMITTED, one TreeDB store per PostgreSQL transaction.** The directory is `$PGDATA/treedb_fdw_<database-OID>_<store>`. The store name is a short identifier, not a filesystem path. Only a superuser may map a store; grant table privileges for later access. Multiple foreign tables declaring the same store name in the same database are aliases. DROP FOREIGN TABLE removes the mapping, not its TreeDB data. Newly created stores can survive rollback as empty directories.
* **Ownership and concurrency (default, ownership 'transaction'):** on first access a PostgreSQL transaction-scoped advisory lock serializes all participating backends for this store, then TreeDB takes its ordinary file lock. Another backend waits (respecting lock_timeout) rather than opening the live writable directory. The file is closed before releasing the PostgreSQL lock. Transactions on separate stores can run concurrently. Never open an FDW-managed directory from another application. Long and idle transactions block other readers as well as writers for that store. Explicit transactions amortize open/close overhead.
* **Dedicated-session option:** add `ownership 'session'` to the foreign table's OPTIONS at creation. The first backend to touch it keeps the native store open across SQL transactions, **not** the transaction or snapshot: each COMMIT still calls CommitSync. Standalone autocommit read-only SELECTs on an already-pinned session with `treedb_fdw.log_timing = off` elide redundant per-statement open/end cgo round-trips. Other backends requesting that store (under either mapping) fail immediately with SQLSTATE 55P03; disconnect the owner to release it. SQL pool cleanup such as `DISCARD ALL` does not release the native file handle or permit a second writer. A dedicated backend cannot use another TreeDB store until it disconnects. Appropriate for a dedicated long-lived connection or single-owner service, not a general multi-session pool. Backend death is covered in the crash tests.
* **Pure TreeDB work:** a read takes the same owner lease as a writer, but does not allocate a native write transaction. The first write upgrades the same, still-exclusively-owned committed view. Writes are staged in the native COW transaction, visible to its later reads, and thrown away on rollback. COMMIT calls TreeDB CommitSync in the command-WAL-durable profile before reporting success. The directory has an independent recovery log. Savepoint/subtransaction access, PREPARE TRANSACTION, changing a primary key, and ON CONFLICT are unsupported. Direct COPY FROM uses the same ownership and transaction checks as INSERT. Eligible multi-row INSERT batches the native calls. COPY streams its PostgreSQL rows into native staging: opting into PostgreSQL 17’s ordinary foreign batch callback for COPY adds a measured outer slot-materialization cost. Neither batching policy introduces an intermediate commit. Inserts routed from a partitioned parent are unsupported. Values and keys cannot be NULL. File-backed external stores share neither PostgreSQL replication nor PostgreSQL MVCC.
* **No cross-engine commit protocol.** An ordinary heap/catalog write assigns a PostgreSQL transaction ID. The FDW refuses to commit TreeDB writes alongside such a transaction, in either statement order, rolling back both. This conservative check also rejects some harmless explicit XID allocations. It does **not** arbitrate other FDWs, arbitrary external effects, or a failing third-party precommit callback. Do not combine these with TreeDB writes. An unacknowledged commit may have landed: inspect before retrying. PostgreSQL physical backup, PITR and streaming replication do not guarantee a consistent TreeDB backup; quiesce and protect that store separately.
* The Go runtime is loaded on demand after the backend forks. Do not put the bridge in shared_preload_libraries. Postmaster/backend termination tests are **not** hardware power-loss tests.

## Build and verify

Linux with Go 1.26+, C toolchain, PostgreSQL 17 server development headers and PGXS:
```sh
cd examples/postgres_fdw
make PG_CONFIG=/path/to/pg_config
make PG_CONFIG=/path/to/pg_config install
python3 -B regression.py --pg-bindir /path/to/postgres/bin --work-dir /path/to/test-volume --output /tmp/fdw-regression
```

For a relocated PostgreSQL test distribution without a working PGXS, `build-local.sh SERVER_INCLUDE PKGLIBDIR SHAREDIR` explicitly builds and installs into the named private locations. Use [the dedicated replay harness](tests/README.md) for PostgreSQL heap comparisons and kill/reopen tests; see [the SQL benchmark and crash report](tests/RESULTS.md) and [the phase and footprint report](QUALIFICATION.md) for measured scope. [Batching report](BATCHING.md) compares the initial FDW and the native-ordered, batched SQL paths.

[Read the FDW profiling and paired performance follow-up](PERFORMANCE.md).

The [machine-readable evidence directory](evidence/) contains measured query plans, ownership and memory timings, mixed/overflow summaries, and the external ACK oracles. Replays produce per-operation CSVs; the summaries include their SHA-256 receipts.
