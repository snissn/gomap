# TreeDB Pure-Go SQL Quickstart

`TreeDB/sql` provides a pure-Go (`CGO_ENABLED=0`, zero external SQL dependencies)
analytical, document, and hybrid AI SQL compiler and `database/sql/driver`
backed directly by `TreeDB/query` and `TreeDB/collections`.

TreeDB is **pre-alpha**. Public SQL dialect coverage, `EXPLAIN` output columns,
and collection storage APIs may evolve without backward-compatibility guarantees.

## Opening a Database

### Option 1: Borrow an Existing `CollectionManager`

Use `tdbsql.OpenDB(mgr)` or `tdbsql.NewConnector(mgr)` when your application
already manages the `TreeDB` backend and `*collections.CollectionManager`.
Calling `sql.DB.Close()` does **not** close the borrowed `CollectionManager`.

```go
package main

import (
	"fmt"
	"log"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func main() {
	opts := treedb.Options{Dir: "/tmp/treedb-sql-demo"}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		log.Fatal(err)
	}
	defer cleanup()

	mgr := collections.NewCollectionManager(backend)
	defer mgr.Close()

	db := tdbsql.OpenDB(mgr, tdbsql.WithDefaultFormat(collections.DocumentFormatTemplateV1))
	defer db.Close()

	_, err = db.Exec(`INSERT INTO orders (_id, dept, amount, user.country) VALUES
		('o1', 'eng', 120, 'US'),
		('o2', 'eng', 240, 'CA'),
		('o3', 'sales', 80, 'US')`)
	if err != nil {
		log.Fatal(err)
	}

	var dept string
	var cnt, total int64
	err = db.QueryRow(`
		SELECT dept, COUNT(*) AS cnt, SUM(amount) AS total
		FROM orders
		WHERE user.country = ?
		GROUP BY dept
		ORDER BY total DESC
		LIMIT 1`, "US").Scan(&dept, &cnt, &total)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("top dept=%s cnt=%d total=%d\n", dept, cnt, total)
}
```

### Option 2: Standard `database/sql.Open` with a DSN

Import `github.com/snissn/gomap/TreeDB/sql` for its side effect (`sql.Register("treedb", ...)`).
DSN-opened handles own their underlying `TreeDB` backend and `CollectionManager`,
closing both cleanly when `db.Close()` is called:

```go
import (
	"database/sql"
	_ "github.com/snissn/gomap/TreeDB/sql"
)

db, err := sql.Open("treedb", "file:///path/to/dir?format=template-v1")
// Supported formats: json (default), template-v1, bson.
// Bare directory paths (e.g. "/path/to/dir") are also accepted.
```

## Supported SQL Features

- **Document & JSON paths**: dotted paths (`user.country`, `"user.country"`),
  JSON-path operators (`doc->'user'->>'country'`), `JSON_EXTRACT(doc, '$.user.country')`,
  `_id`, and `SELECT *` (projects `_id` and JSON `_doc` across `json`, `template-v1`, and `bson`).
- **Predicates & parameters**: `=`, `!=`/`<>`, `<`, `<=`, `>`, `>=`, `BETWEEN`,
  `IN (...)`, `NOT IN (...)`, `IS [NOT] NULL`, `LIKE`, `ILIKE`, `AND`, `OR`, `NOT`,
  with positional `?` and `$1` parameters under SQL 3-valued `NULL` semantics.
- **Aggregates & expressions**: `COUNT(*)`, `COUNT(x)`, `COUNT(DISTINCT x)`,
  `SUM`, `AVG`, `MIN`, `MAX`, arithmetic `+ - * / %`, `COALESCE`, `NULLIF`,
  `LOWER`, `UPPER`, `LENGTH`, `ABS`, `ROUND`, `CAST(x AS INT|BIGINT|FLOAT|DOUBLE|TEXT|BOOL)`,
  and `CASE WHEN ... THEN ... ELSE ... END`.
- **Literal `SELECT` & scalar functions**: `SELECT 1`, `SELECT 1 + 2 AS s`, `SELECT LOWER('ABC')`, `SELECT version()`.
- **Common Table Expressions (CTEs)**: non-recursive `WITH cte1 [(c1, c2)] AS (SELECT ...), cte2 AS (...) SELECT ...` bounded by `MaxMemoryBytes` / `MaxResultBytes`.
- **Subqueries**: derived tables (`FROM (SELECT ...) [AS alias]`), uncorrelated `expr [NOT] IN (SELECT ...)` with SQL 3-valued `NULL` semantics, uncorrelated and basic correlated equality `[NOT] EXISTS (SELECT ... WHERE inner.fk = outer.pk)`, and uncorrelated scalar subqueries (0 rows -> `NULL`, >1 rows -> error).
- **Window functions**: `ROW_NUMBER()`, `RANK()`, `DENSE_RANK()`, `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, and window aggregates (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`) with `OVER ([PARTITION BY ...] [ORDER BY ...])` using SQL `RANGE` peer-group semantics when `ORDER BY` is present.
- **Array unnest & same-DB joins**: `[CROSS JOIN] UNNEST(path) [AS alias]` and
  `[INNER | LEFT [OUTER] | RIGHT [OUTER] | FULL [OUTER]] JOIN other [AS o] ON a.fk = o._id`.
- **Typed storage & column sidecars**: `GROUP BY` and `ORDER BY ... LIMIT N`
  queries automatically lower onto column sidecars (`RouteColumnSidecar`),
  covering indexes (`RouteCoveringIndex`), or late-materialized Top-N
  (`RouteLateMaterializedTopN`) via `TreeDB/query`.
- **Hybrid AI search**:
  - BM25F text search: `WHERE MATCH(field_or_index, ?)` with `BM25_SCORE()`.
  - Filtered vector ANN: `VECTOR_DISTANCE(field_or_index, ? [, 'cosine'|'l2'|'ip'])`
    accepting `[]float32` parameters directly via `driver.NamedValueChecker`,
    combined with scalar `WHERE` predicates and `ORDER BY ... ASC LIMIT K`.
  - Hybrid RRF fusion: combining `MATCH(...)` and `VECTOR_DISTANCE(...)` in the same query.
- **Table, index, and view DDL**:
  - `CREATE TABLE [IF NOT EXISTS] name [(col type [NOT NULL | NULL] [PRIMARY KEY], ...)] [ENGINE = document|row|column|hybrid|vector] [WITH (...)]`
  - `DROP TABLE [IF EXISTS] name`
  - `TRUNCATE [TABLE] name` (deletes all rows while preserving schema and indexes)
  - `ALTER TABLE name ADD [COLUMN] col type [NULL | NOT NULL]`
  - `CREATE [UNIQUE | TEXT | VECTOR] INDEX [IF NOT EXISTS] idx ON tbl (col [ASC|DESC], ...) [WITH (...)]`
  - `DROP INDEX [IF EXISTS] idx ON tbl`
  - `CREATE [OR REPLACE] VIEW name AS SELECT ...` and `DROP VIEW [IF EXISTS] name` (persisted in reserved `_treedb_sql_views`, hidden from `SHOW TABLES`)
  - `SHOW TABLES` (returns sorted `name`, `engine`, `primary_layout`, `document_format`, `has_column_sidecars`, `index_count`)
- **Multi-statement `;` batches**: `ExecContext` executes `;`-separated DDL, DML, and SQL transaction control statements sequentially (respecting quotes and comments; stops on first error). `QueryContext` accepts a single statement with an optional trailing `;` and rejects multiple statements with `ErrUnsupportedSQL`.
- **Query plan inspection**: `EXPLAIN SELECT ...` returns `engine`, `route`,
  `selected_indexes`, `pushed_predicates`, and `notes`.
- **Format-aware DML**:
  - `INSERT INTO col (_id, doc) VALUES (?, ?)` and multi-row
    `INSERT INTO col (_id, f1, f2, ...) VALUES (...)` matching `json`, `template-v1`, or `bson`.
  - `UPDATE col SET f1 = ?, counter = counter + ?, opt = NULL WHERE ...`:
    routes `template-v1` updates directly through `UpdateTemplateV1Patch` /
    `UpdateTemplateV1PatchBatch` (slotted fast-path splicing), `bson` top-level
    `$set` through `UpdateBSONSet`, and `json` through field patching.
  - `DELETE FROM col WHERE ...`: fast `_id` point delete or query-resolved
    chunked `DeleteBatch`.

## Transactions (MVCC Snapshot Isolation)

`TreeDB/sql` supports single-node COW MVCC transactions backed by
`CollectionManager.BeginTransaction` via both Go's `database/sql` transaction
API and standalone SQL transaction control statements:

- **`database/sql` API**: `db.Begin()` and `db.BeginTx(ctx, opts)` with
  `LevelDefault` or `LevelSnapshot` (snapshot isolation; `LevelSerializable` and other levels fail closed with `ErrTransactionsUnsupported`).
  Read-only transactions (`ReadOnly: true`) pin a consistent MVCC snapshot and
  reject write/DDL statements with `ErrTransactionsUnsupported`.
- **SQL transaction control**: `BEGIN [TRANSACTION | WORK]`,
  `COMMIT [TRANSACTION | WORK]`, and `ROLLBACK [TRANSACTION | WORK]` on a
  pinned `*sql.Conn` (cannot be mixed with driver-managed `db.Begin()`/`BeginTx`).
- **Semantics**: snapshot isolation across connections, read-your-own-writes
  (RYOW) for point lookups (`WHERE _id = ?`) and scans, atomic all-or-nothing
  `Commit()`, and optimistic write-write conflict detection returning
  `collections.ErrTxnConflict`.
- **Session cleanup**: returning a connection to the pool (`ResetSession`, on
  next pool reuse) or closing a connection automatically aborts any uncommitted
  transaction.

```go
if _, err := db.Exec(`CREATE TABLE accounts (_id TEXT PRIMARY KEY, balance INTEGER)`); err != nil {
	log.Fatal(err)
}
if _, err := db.Exec(`INSERT INTO accounts (_id, balance) VALUES ('a1', 100), ('a2', 50)`); err != nil {
	log.Fatal(err)
}

tx, err := db.Begin()
if err != nil {
	log.Fatal(err)
}
defer tx.Rollback()

if _, err := tx.Exec(`UPDATE accounts SET balance = balance - 25 WHERE _id = 'a1'`); err != nil {
	log.Fatal(err)
}
if _, err := tx.Exec(`UPDATE accounts SET balance = balance + 25 WHERE _id = 'a2'`); err != nil {
	log.Fatal(err)
}
if err := tx.Commit(); err != nil {
	// Check errors.Is(err, collections.ErrTxnConflict) for optimistic conflicts.
	log.Fatal(err)
}
```

## Fail-Closed Dialect & Transaction Boundaries

`TreeDB/sql` fails closed with `ErrUnsupportedSQL` for constructs outside the
embedded analytical/document subset:

- Recursive CTEs (`WITH RECURSIVE ...`)
- Correlated scalar or `IN` subqueries, and non-equality correlated `EXISTS` predicates
- Explicit window frame clauses (`ROWS` / `RANGE` / `GROUPS BETWEEN ...`) and window functions in `WHERE` / `GROUP BY` / `HAVING`
- Unsupported SQL DDL (`ALTER TABLE ... DROP COLUMN`, `DROP INDEX idx` without `ON table`, `SHOW DATABASES`)
- Multi-statement `;` batches in `QueryContext` / `PrepareContext`

- `SAVEPOINT` / `ROLLBACK TO` (fail closed with `ErrUnsupportedSQL`)

Unsupported transaction constructs fail closed with `ErrTransactionsUnsupported`:

- Nested transactions (`BEGIN` inside an active transaction)
- DDL (`CREATE TABLE`, `DROP TABLE`, `TRUNCATE`, `ALTER TABLE`, `CREATE INDEX`, `DROP INDEX`, `CREATE VIEW`, `DROP VIEW`) inside a transaction
- Multi-statement `;` batches inside an active transaction
- Extended `SELECT` constructs (CTEs, subqueries, window functions, `RIGHT`/`FULL` joins, literal `SELECT`, views) inside a transaction
- Unsupported isolation levels (e.g. `sql.LevelReadUncommitted`)
- Mixing SQL `BEGIN`/`COMMIT`/`ROLLBACK` inside a driver-managed `db.Begin()`/`BeginTx`

Autocommit query-wide `UPDATE` and `DELETE` execute as chunked by-ID mutations
(non-atomic across chunks); wrap multi-row mutations in a transaction when
atomic all-or-nothing commit is required.
