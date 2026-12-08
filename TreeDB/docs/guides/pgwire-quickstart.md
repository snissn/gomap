# TreeDB PostgreSQL Wire Protocol v3 Quickstart

`TreeDB/pgwire` and `cmd/treedb-pgwire` provide a pure-Go (`CGO_ENABLED=0`,
zero new external dependencies) PostgreSQL Wire Protocol v3 server backed
directly by `TreeDB/sql` and `TreeDB/collections`. Standard PostgreSQL clients
such as `psql`, `libpq`, Python `psycopg`/`pg_support.py`, and Go `pgx` can
connect directly to TreeDB over TCP or Unix domain sockets without running a
separate PostgreSQL process.

TreeDB is **pre-alpha**. Protocol coverage, SQL dialect support, and CLI flags
may evolve without backward-compatibility guarantees.

## Building & Running `treedb-pgwire`

```sh
CGO_ENABLED=0 go build -trimpath -o ./bin/treedb-pgwire ./cmd/treedb-pgwire

./bin/treedb-pgwire \
  -dir /tmp/treedb-pgwire-data \
  -network tcp \
  -addr 127.0.0.1:5432 \
  -durability durable \
  -format template-v1 \
  -default-engine row
```

When ready, `treedb-pgwire` prints the bound listen address (for example
`127.0.0.1:5432` or the resolved ephemeral port when `-addr 127.0.0.1:0` is
passed) to `stdout` and shuts down cleanly on `SIGINT` or `SIGTERM`.

### CLI Flags

| Flag | Default | Description |
| --- | --- | --- |
| `-dir` | `./treedb-pgwire-data` | TreeDB data directory |
| `-network` | `tcp` | Listen network: `tcp` or `unix` |
| `-addr` | `127.0.0.1:5432` | Listen address (`host:port` for `tcp`, socket path for `unix`) |
| `-durability` | `durable` | Durability profile: `durable` (synchronous fsync-on-commit without Command WAL, supporting row/document tables and `CREATE INDEX`/`DROP INDEX`), `command-wal-durable` (`ProfileCommandWALDurable`, required for `column` engine tables), `relaxed` (`DurabilityWALOnRelaxed`), or `fast` (benchmark-only `ProfileNoWALFast` / compatibility alias `ProfileFast`) |
| `-format` | `template-v1` | Default document format for auto-created document tables: `template-v1`, `json`, or `bson` |
| `-default-engine` | `document` | Default `CREATE TABLE` storage engine when `ENGINE = ...` is omitted: `document`, `row`, `column` (requires `-durability command-wal-durable`), `hybrid`, or `vector` |
| `-max-frame-bytes` | `67108864` (64 MiB) | Maximum incoming PG wire frame length guard |

## Connecting with `psql`

```sh
psql "host=127.0.0.1 port=5432 dbname=treedb sslmode=disable"
```

Example session with `-default-engine row`:

```sql
CREATE TABLE items (
    id bigint NOT NULL PRIMARY KEY,
    bucket bigint NOT NULL,
    payload bytea NOT NULL
);

CREATE INDEX items_bucket_id ON items (bucket, id);

INSERT INTO items (id, bucket, payload) VALUES (1, 1, 'aGVsbG8=');
SELECT id, bucket, payload FROM items WHERE id = 1;
SHOW TABLES;
```

## Embedding `TreeDB/pgwire` in Go

```go
package main

import (
	"log"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/pgwire"
)

func main() {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, "/tmp/treedb-pgwire")
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		log.Fatal(err)
	}
	defer cleanup()

	mgr := collections.NewCollectionManager(backend)
	defer mgr.Close()

	srv := pgwire.New(mgr, pgwire.Config{
		DefaultEngine: "row",
		DefaultFormat: collections.DocumentFormatTemplateV1,
	})
	defer srv.Close()

	if err := srv.ListenAndServe("tcp", "127.0.0.1:5432"); err != nil {
		log.Fatal(err)
	}
}
```

## Supported Protocol Features

- **Connection lifecycle**: TCP and Unix domain sockets (safe stale-socket
  cleanup), `SSLRequest` (`'N'` decline), `GSSENCRequest` (`'N'` decline),
  `CancelRequest` (cancels the active query context for matching `(pid, secret)`),
  `StartupMessage` v3.0, `AuthenticationOk`, `ParameterStatus`, `BackendKeyData`,
  `ReadyForQuery`, and `Terminate` (`'X'`).
- **Simple Query (`'Q'`)**: DDL (`CREATE TABLE`, `DROP TABLE`, `CREATE INDEX`,
  `SHOW TABLES`), DML (`INSERT`, `UPDATE`, `DELETE`), `SELECT`, `EXPLAIN`,
  transaction control (`BEGIN`, `COMMIT`, `ROLLBACK`), and session compatibility
  commands (`SET`, `SHOW`, `RESET`, `DISCARD`, `DEALLOCATE`, empty query).
- **Extended Query (`'P'`, `'B'`, `'D'`, `'E'`, `'C'`, `'S'`, `'H'`)**: named and
  unnamed prepared statements and portals, `$1`/`$2` parameters, `Describe('S')`
  and `Describe('P')`, text (`0`) and binary (`1`) parameter and result codecs
  for `int8` (OID 20), `int4` (OID 23), `float8` (OID 701), `bool` (OID 16),
  `text` (OID 25), `bytea` (OID 17), and `json` (OID 114).
- **Transaction state machine (`'I'` / `'T'` / `'E'`)**: tracks idle, active,
  and failed transaction states, rejects commands in `'E'` with SQLSTATE `25P02`
  until `ROLLBACK` (or `COMMIT`, which rolls back with `ROLLBACK` tag), and skips
  subsequent Extended Query messages until `Sync` (`'S'`) after an error.
- **Bulk `COPY ... FROM STDIN`**: supports `FORMAT binary` (`PGCOPY\n\377\r\n\0`
  compatible with `libpq` `PQputCopyData`) and `FORMAT text` (tab-delimited with
  `\N` NULLs), with clean abort on `CopyFail` (`'f'`).
- **Streaming NDJSON `COPY ... FROM STDIN (FORMAT json | ndjson | jsonl)`**:
  streams newline-delimited JSON objects directly into `Collection.InsertBatch`
  in bounded batches (`BATCH_SIZE`, default `256000`, capped at `64 MiB` per
  batch) with `ON_ERROR stop` (default) or `ON_ERROR ignore`. Unlike classic
  transactional `FORMAT binary`/`text`, `FORMAT json` cannot run inside an
  explicit or implicit transaction block and commits each full batch as it
  streams so multi-billion-row loads run in bounded RAM. If a later batch or
  line fails (`ON_ERROR stop`, `CopyFail`, transport error, or collection
  replacement), earlier committed batches remain visible and the error message
  reports `(committed N rows in earlier batches)` so clients can reconcile the
  accepted prefix.

## Fail-Closed Boundaries & Non-Goals

- **No client authentication or transport encryption**: the server does not
  authenticate clients — it replies `AuthenticationOk` to `StartupMessage`
  without checking credentials, and declines `SSLRequest`/`GSSENCRequest` with
  `'N'`. Anyone who can connect to the listener can issue SQL against the
  configured database. Run `treedb-pgwire` only on a trusted loopback interface
  (`127.0.0.1`), a permission-restricted Unix domain socket directory, or
  behind an authenticated TLS-terminating proxy; **do not expose the listener
  directly to an untrusted network**.
- `COPY ... TO STDOUT` and `FORMAT csv` fail closed with SQLSTATE `0A000`.
- Savepoints (`ROLLBACK TO SAVEPOINT`) fail closed with SQLSTATE `0A000`.
- Full `pg_catalog` and `information_schema` emulation is out of scope.
- Incoming frames exceeding `-max-frame-bytes` fail closed with SQLSTATE `08P01`.
