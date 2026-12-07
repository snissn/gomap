package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func openSchemaInsSelTestDB(t *testing.T) *stdsql.DB {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "db")
	db, err := stdsql.Open("treedb", dir)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestSchemaQualifiedTableNames(t *testing.T) {
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	t.Cleanup(cleanup)
	db := tdbsql.OpenDB(mgr)
	t.Cleanup(func() { _ = db.Close() })

	// public.t normalizes to t (case-insensitive "public").
	if _, err := db.Exec(`CREATE TABLE public.items (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE public.items: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO PUBLIC.items (id, name) VALUES (1, 'alpha'), (2, 'beta')`); err != nil {
		t.Fatalf("INSERT INTO PUBLIC.items: %v", err)
	}

	// Unqualified SELECT sees rows inserted via PUBLIC.items.
	var name string
	if err := db.QueryRow(`SELECT name FROM items WHERE id = 1`).Scan(&name); err != nil {
		t.Fatalf("SELECT FROM items: %v", err)
	}
	if name != "alpha" {
		t.Fatalf("got %q, want alpha", name)
	}

	// Qualified SELECT, UPDATE, DELETE, ALTER, INDEX, VIEW, TRUNCATE, DROP.
	if _, err := db.Exec(`UPDATE public.items SET name = 'alpha2' WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE public.items: %v", err)
	}
	if err := db.QueryRow(`SELECT name FROM public.items WHERE id = 1`).Scan(&name); err != nil {
		t.Fatalf("SELECT FROM public.items: %v", err)
	}
	if name != "alpha2" {
		t.Fatalf("got %q, want alpha2", name)
	}

	if _, err := db.Exec(`ALTER TABLE public.items ADD COLUMN score INT`); err != nil {
		t.Fatalf("ALTER TABLE public.items: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_items_name ON public.items (name)`); err != nil {
		t.Fatalf("CREATE INDEX ON public.items: %v", err)
	}
	if _, err := db.Exec(`DROP INDEX idx_items_name ON public.items`); err != nil {
		t.Fatalf("DROP INDEX ON public.items: %v", err)
	}

	if _, err := db.Exec(`CREATE VIEW public.v_items AS SELECT id, name FROM public.items`); err != nil {
		t.Fatalf("CREATE VIEW public.v_items: %v", err)
	}
	var cnt int
	if err := db.QueryRow(`SELECT COUNT(*) FROM v_items`).Scan(&cnt); err != nil {
		t.Fatalf("SELECT FROM v_items: %v", err)
	}
	if cnt != 2 {
		t.Fatalf("view count = %d, want 2", cnt)
	}
	if _, err := db.Exec(`DROP VIEW public.v_items`); err != nil {
		t.Fatalf("DROP VIEW public.v_items: %v", err)
	}

	if _, err := db.Exec(`DELETE FROM public.items WHERE id = 2`); err != nil {
		t.Fatalf("DELETE FROM public.items: %v", err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&cnt); err != nil {
		t.Fatalf("COUNT after DELETE: %v", err)
	}
	if cnt != 1 {
		t.Fatalf("count after delete = %d, want 1", cnt)
	}

	if _, err := db.Exec(`TRUNCATE TABLE public.items`); err != nil {
		t.Fatalf("TRUNCATE TABLE public.items: %v", err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&cnt); err != nil {
		t.Fatalf("COUNT after TRUNCATE: %v", err)
	}
	if cnt != 0 {
		t.Fatalf("count after truncate = %d, want 0", cnt)
	}

	// Non-public schema preserves "schema.table" and stays distinct from public.
	if _, err := db.Exec(`CREATE TABLE myschema.items (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE myschema.items: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO myschema.items (id, name) VALUES (10, 'other')`); err != nil {
		t.Fatalf("INSERT INTO myschema.items: %v", err)
	}
	if err := db.QueryRow(`SELECT name FROM myschema.items WHERE id = 10`).Scan(&name); err != nil {
		t.Fatalf("SELECT FROM myschema.items: %v", err)
	}
	if name != "other" {
		t.Fatalf("got %q, want other", name)
	}
	// Bare items (public) is still empty.
	if err := db.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&cnt); err != nil {
		t.Fatalf("COUNT bare items: %v", err)
	}
	if cnt != 0 {
		t.Fatalf("bare items count = %d, want 0", cnt)
	}

	// JOIN across public and non-public schema tables.
	if _, err := db.Exec(`INSERT INTO public.items (id, name) VALUES (10, 'pub10')`); err != nil {
		t.Fatalf("INSERT public.items: %v", err)
	}
	var pubName, myName string
	if err := db.QueryRow(`SELECT a.name, b.name FROM public.items a JOIN myschema.items b ON a.id = b.id`).Scan(&pubName, &myName); err != nil {
		t.Fatalf("JOIN schema-qualified tables: %v", err)
	}
	if pubName != "pub10" || myName != "other" {
		t.Fatalf("JOIN got (%q, %q), want (pub10, other)", pubName, myName)
	}

	if _, err := db.Exec(`DROP TABLE myschema.items`); err != nil {
		t.Fatalf("DROP TABLE myschema.items: %v", err)
	}
	if _, err := db.Exec(`DROP TABLE public.items`); err != nil {
		t.Fatalf("DROP TABLE public.items: %v", err)
	}

	// Invalid empty parts rejected.
	if _, err := db.Exec(`CREATE TABLE "".bad (id INT)`); err == nil {
		t.Fatalf("expected error for empty schema name")
	}
	if _, err := db.Exec(`CREATE TABLE bad."" (id INT)`); err == nil {
		t.Fatalf("expected error for empty table name")
	}
}

func TestInsertIntoSelect(t *testing.T) {
	db := openSchemaInsSelTestDB(t)

	if _, err := db.Exec(`CREATE TABLE src (id INT PRIMARY KEY, name TEXT, score INT)`); err != nil {
		t.Fatalf("CREATE TABLE src: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE dst (id INT PRIMARY KEY, name TEXT, score INT)`); err != nil {
		t.Fatalf("CREATE TABLE dst: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE pkless (name TEXT, score INT)`); err != nil {
		t.Fatalf("CREATE TABLE pkless: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO src (id, name, score) VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)`); err != nil {
		t.Fatalf("INSERT src: %v", err)
	}

	// Explicit column list with bound parameter.
	res, err := db.Exec(`INSERT INTO dst (id, name, score) SELECT id, name, score FROM src WHERE score >= $1`, 20)
	if err != nil {
		t.Fatalf("INSERT INTO dst SELECT with param: %v", err)
	}
	aff, err := res.RowsAffected()
	if err != nil || aff != 2 {
		t.Fatalf("RowsAffected = %d, %v; want 2", aff, err)
	}

	// Positional INSERT INTO ... SELECT on PK-less table (auto-generated IDs).
	res, err = db.Exec(`INSERT INTO pkless SELECT name, score FROM src ORDER BY id`)
	if err != nil {
		t.Fatalf("positional INSERT INTO pkless SELECT: %v", err)
	}
	if aff, err := res.RowsAffected(); err != nil || aff != 3 {
		t.Fatalf("pkless RowsAffected = %d, %v; want 3", aff, err)
	}

	// Self-insert on PK-less table (materializes before writing; must not loop).
	res, err = db.Exec(`INSERT INTO pkless SELECT name, score FROM pkless`)
	if err != nil {
		t.Fatalf("self-insert pkless: %v", err)
	}
	if aff, err := res.RowsAffected(); err != nil || aff != 3 {
		t.Fatalf("self-insert RowsAffected = %d, %v; want 3", aff, err)
	}
	var cnt int
	if err := db.QueryRow(`SELECT COUNT(*) FROM pkless`).Scan(&cnt); err != nil {
		t.Fatalf("COUNT pkless: %v", err)
	}
	if cnt != 6 {
		t.Fatalf("pkless count = %d, want 6", cnt)
	}

	// WITH CTE + INSERT INTO ... SELECT.
	res, err = db.Exec(`INSERT INTO dst WITH top_src AS (SELECT id, name, score FROM src WHERE id = 1) SELECT id, name, score FROM top_src`)
	if err != nil {
		t.Fatalf("INSERT INTO dst WITH CTE SELECT: %v", err)
	}
	if aff, err := res.RowsAffected(); err != nil || aff != 1 {
		t.Fatalf("CTE insert RowsAffected = %d, %v; want 1", aff, err)
	}

	// Literal SELECT without FROM + parenthesized SELECT.
	res, err = db.Exec(`INSERT INTO dst (id, name, score) (SELECT 4, 'd', 40)`)
	if err != nil {
		t.Fatalf("INSERT INTO dst (SELECT literal): %v", err)
	}
	if aff, err := res.RowsAffected(); err != nil || aff != 1 {
		t.Fatalf("literal insert RowsAffected = %d, %v; want 1", aff, err)
	}

	// Zero-row INSERT ... SELECT returns 0 rows cleanly.
	res, err = db.Exec(`INSERT INTO dst (id, name, score) SELECT id, name, score FROM src WHERE id > 999`)
	if err != nil {
		t.Fatalf("zero-row INSERT SELECT: %v", err)
	}
	if aff, err := res.RowsAffected(); err != nil || aff != 0 {
		t.Fatalf("zero-row RowsAffected = %d, %v; want 0", aff, err)
	}

	// Arity mismatches rejected cleanly (including when SELECT returns 0 rows).
	if _, err := db.Exec(`INSERT INTO dst (id, name) SELECT id, name, score FROM src`); err == nil {
		t.Fatalf("expected arity mismatch error for 3 SELECT cols into 2 target cols")
	}
	if _, err := db.Exec(`INSERT INTO dst (id, name) SELECT id FROM src WHERE id > 999`); err == nil {
		t.Fatalf("expected arity mismatch error even when SELECT returns 0 rows")
	}
	if _, err := db.Exec(`INSERT INTO pkless SELECT id, name, score FROM src`); err == nil {
		t.Fatalf("expected positional arity mismatch error (3 SELECT cols into 2-col table)")
	}

	if err := db.QueryRow(`SELECT COUNT(*) FROM dst`).Scan(&cnt); err != nil {
		t.Fatalf("COUNT dst: %v", err)
	}
	if cnt != 4 {
		t.Fatalf("dst count = %d, want 4", cnt)
	}
}

func TestInsertIntoSelectInTransactionRYOW(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	db, err := stdsql.Open("treedb", dir+"?format=json")
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()

	if _, err := db.Exec(`CREATE TABLE tx_src WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE tx_src: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE tx_dst WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE tx_dst: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO tx_src (id, name) VALUES (1, 'committed')`); err != nil {
		t.Fatalf("seed tx_src: %v", err)
	}

	// Commit path with RYOW.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO tx_src (id, name) VALUES (2, 'uncommitted')`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx INSERT tx_src: %v", err)
	}
	res, err := tx.Exec(`INSERT INTO tx_dst (id, name) SELECT id, name FROM tx_src`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx INSERT INTO tx_dst SELECT: %v", err)
	}
	if aff, err := res.RowsAffected(); err != nil || aff != 2 {
		_ = tx.Rollback()
		t.Fatalf("tx RowsAffected = %d, %v; want 2 (RYOW)", aff, err)
	}
	// Literal SELECT inside transaction.
	res, err = tx.Exec(`INSERT INTO tx_dst (id, name) SELECT 3, 'txlit'`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx literal INSERT SELECT: %v", err)
	}
	if aff, err := res.RowsAffected(); err != nil || aff != 1 {
		_ = tx.Rollback()
		t.Fatalf("tx literal RowsAffected = %d, %v; want 1", aff, err)
	}
	var cnt int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM tx_dst`).Scan(&cnt); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx COUNT tx_dst: %v", err)
	}
	if cnt != 3 {
		_ = tx.Rollback()
		t.Fatalf("tx COUNT tx_dst = %d, want 3", cnt)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM tx_dst`).Scan(&cnt); err != nil {
		t.Fatalf("post-commit COUNT tx_dst: %v", err)
	}
	if cnt != 3 {
		t.Fatalf("post-commit COUNT tx_dst = %d, want 3", cnt)
	}

	// Rollback path: staged INSERT ... SELECT must not persist.
	tx2, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx 2: %v", err)
	}
	if _, err := tx2.Exec(`INSERT INTO tx_dst (id, name) SELECT 99, 'rolledback'`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx2 INSERT SELECT: %v", err)
	}
	if err := tx2.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM tx_dst`).Scan(&cnt); err != nil {
		t.Fatalf("post-rollback COUNT tx_dst: %v", err)
	}
	if cnt != 3 {
		t.Fatalf("post-rollback COUNT tx_dst = %d, want 3", cnt)
	}
}

func TestCommaSeparatedFromCrossJoins(t *testing.T) {
	db := openSchemaInsSelTestDB(t)

	if _, err := db.Exec(`CREATE TABLE a (id INT PRIMARY KEY, aval TEXT)`); err != nil {
		t.Fatalf("CREATE a: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE b (id INT PRIMARY KEY, a_id INT, bval TEXT)`); err != nil {
		t.Fatalf("CREATE b: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE c (id INT PRIMARY KEY, b_id INT, cval TEXT)`); err != nil {
		t.Fatalf("CREATE c: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO a VALUES (1, 'a1'), (2, 'a2')`); err != nil {
		t.Fatalf("INSERT a: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO b VALUES (10, 1, 'b10'), (20, 2, 'b20'), (30, 2, 'b30')`); err != nil {
		t.Fatalf("INSERT b: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO c VALUES (100, 10, 'c100'), (200, 30, 'c200')`); err != nil {
		t.Fatalf("INSERT c: %v", err)
	}

	// Full Cartesian product: 2 * 3 = 6 rows.
	var cnt int
	if err := db.QueryRow(`SELECT COUNT(*) FROM a, b`).Scan(&cnt); err != nil {
		t.Fatalf("SELECT COUNT(*) FROM a, b: %v", err)
	}
	if cnt != 6 {
		t.Fatalf("FROM a, b count = %d, want 6", cnt)
	}

	// Explicit CROSS JOIN: also 6 rows.
	if err := db.QueryRow(`SELECT COUNT(*) FROM a CROSS JOIN b`).Scan(&cnt); err != nil {
		t.Fatalf("SELECT COUNT(*) FROM a CROSS JOIN b: %v", err)
	}
	if cnt != 6 {
		t.Fatalf("FROM a CROSS JOIN b count = %d, want 6", cnt)
	}

	// Comma-separated FROM with WHERE join predicate + aliases.
	rows, err := db.Query(`SELECT x.id, y.bval FROM a x, b AS y WHERE x.id = y.a_id ORDER BY y.id`)
	if err != nil {
		t.Fatalf("SELECT FROM a x, b AS y WHERE: %v", err)
	}
	defer rows.Close()
	type pair struct {
		id   int
		bval string
	}
	var got []pair
	for rows.Next() {
		var p pair
		if err := rows.Scan(&p.id, &p.bval); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		got = append(got, p)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	want := []pair{{1, "b10"}, {2, "b20"}, {2, "b30"}}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d: got %v, want %v", i, got[i], want[i])
		}
	}

	// 3-way comma-separated FROM a, b, c.
	rows3, err := db.Query(`SELECT a.aval, b.bval, c.cval FROM a, b, c WHERE a.id = b.a_id AND b.id = c.b_id ORDER BY c.id`)
	if err != nil {
		t.Fatalf("3-way FROM a, b, c: %v", err)
	}
	defer rows3.Close()
	var triples [][3]string
	for rows3.Next() {
		var tr [3]string
		if err := rows3.Scan(&tr[0], &tr[1], &tr[2]); err != nil {
			t.Fatalf("Scan 3-way: %v", err)
		}
		triples = append(triples, tr)
	}
	if err := rows3.Err(); err != nil {
		t.Fatalf("rows3.Err: %v", err)
	}
	if len(triples) != 2 || triples[0] != [3]string{"a1", "b10", "c100"} || triples[1] != [3]string{"a2", "b30", "c200"} {
		t.Fatalf("3-way got %v, want [{a1 b10 c100} {a2 b30 c200}]", triples)
	}

	// Comma-separated FROM with derived subquery.
	var sumVal int
	if err := db.QueryRow(`SELECT SUM(a.id + s.k) FROM a, (SELECT 10 AS k) s`).Scan(&sumVal); err != nil {
		t.Fatalf("FROM a, (SELECT 10 AS k) s: %v", err)
	}
	if sumVal != 23 {
		t.Fatalf("sumVal = %d, want 23", sumVal)
	}

	// Existing FROM t, UNNEST(...) remains intact.
	if _, err := db.Exec(`INSERT INTO unnest_t (_id, doc) VALUES ('1', '{"tags":["go","sql"]}')`); err != nil {
		t.Fatalf("INSERT unnest_t: %v", err)
	}
	uRows, err := db.Query(`SELECT tag FROM unnest_t, UNNEST(tags) AS tag ORDER BY tag`)
	if err != nil {
		t.Fatalf("FROM unnest_t, UNNEST: %v", err)
	}
	defer uRows.Close()
	var tags []string
	for uRows.Next() {
		var tg string
		if err := uRows.Scan(&tg); err != nil {
			t.Fatalf("Scan tag: %v", err)
		}
		tags = append(tags, tg)
	}
	if len(tags) != 2 || tags[0] != "go" || tags[1] != "sql" {
		t.Fatalf("UNNEST tags = %v, want [go sql]", tags)
	}
}

func TestCrossJoinMemoryBudgetBounded(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	t.Cleanup(cleanup)
	db := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(4096))
	t.Cleanup(func() { _ = db.Close() })

	if _, err := db.Exec(`CREATE TABLE cj_l (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE cj_l: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE cj_r (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE cj_r: %v", err)
	}
	for i := 0; i < 40; i++ {
		if _, err := db.Exec(`INSERT INTO cj_l VALUES ($1)`, i); err != nil {
			t.Fatalf("INSERT cj_l: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO cj_r VALUES ($1)`, i); err != nil {
			t.Fatalf("INSERT cj_r: %v", err)
		}
	}
	_, err := db.Query(`SELECT cj_l.id, cj_r.id FROM cj_l, cj_r`)
	if err == nil {
		t.Fatalf("expected memory limit error on large cross join, got nil")
	}
	if !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("got err %v, want query.ErrMemoryLimitExceeded", err)
	}
}

func TestInsertIntoSelectPreservesNativeVectorAndUint64(t *testing.T) {
	db := openSchemaInsSelTestDB(t)

	if _, err := db.Exec(`CREATE TABLE src_native (id INT PRIMARY KEY, big UINT64, emb VECTOR)`); err != nil {
		t.Fatalf("CREATE src_native: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE dst_native (id INT PRIMARY KEY, big UINT64, emb VECTOR)`); err != nil {
		t.Fatalf("CREATE dst_native: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO src_native (id, big, emb) VALUES (1, 18446744073709551615, $1)`, []float32{1.5, 2.5, 3.5}); err != nil {
		t.Fatalf("INSERT src_native: %v", err)
	}

	res, err := db.Exec(`INSERT INTO dst_native (id, big, emb) SELECT id, big, emb FROM src_native`)
	if err != nil {
		t.Fatalf("INSERT INTO dst_native SELECT: %v", err)
	}
	if aff, err := res.RowsAffected(); err != nil || aff != 1 {
		t.Fatalf("RowsAffected = %d, %v; want 1", aff, err)
	}

	var bigStr string
	var embStr string
	if err := db.QueryRow(`SELECT big, emb FROM dst_native WHERE id = 1`).Scan(&bigStr, &embStr); err != nil {
		t.Fatalf("SELECT dst_native: %v", err)
	}
	if bigStr != "18446744073709551615" {
		t.Fatalf("big = %q, want 18446744073709551615", bigStr)
	}
	if embStr != "[1.5,2.5,3.5]" {
		t.Fatalf("emb = %q, want [1.5,2.5,3.5]", embStr)
	}
}

func TestInsertIntoSelectInTxTableReadingSubquery(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	db, err := stdsql.Open("treedb", dir+"?format=json")
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	if _, err := db.Exec(`CREATE TABLE tx_sub_src WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE tx_sub_src: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE tx_sub_dst WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE tx_sub_dst: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO tx_sub_src (id, name) VALUES (1, 'base')`); err != nil {
		t.Fatalf("seed tx_sub_src: %v", err)
	}

	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Concurrent committed write after tx started must NOT be visible in tx's snapshot.
	if _, err := db.Exec(`INSERT INTO tx_sub_src (id, name) VALUES (99, 'concurrent')`); err != nil {
		t.Fatalf("concurrent INSERT tx_sub_src: %v", err)
	}

	// Uncommitted staged write inside tx MUST be visible via RYOW.
	if _, err := tx.Exec(`INSERT INTO tx_sub_src (id, name) VALUES (2, 'staged')`); err != nil {
		t.Fatalf("tx INSERT tx_sub_src: %v", err)
	}

	if _, err := tx.Exec(`INSERT INTO tx_sub_dst (id, name) SELECT (SELECT COUNT(*) FROM tx_sub_src), 'ryow'`); err != nil {
		t.Fatalf("tx INSERT INTO ... SELECT scalar subquery: %v", err)
	}

	// Inside tx: COUNT(*) must be 2 (base + staged, excluding concurrent).
	var gotID int64
	var gotName string
	if err := tx.QueryRow(`SELECT id, name FROM tx_sub_dst`).Scan(&gotID, &gotName); err != nil {
		t.Fatalf("tx SELECT tx_sub_dst: %v", err)
	}
	if gotID != 2 || gotName != "ryow" {
		t.Fatalf("tx tx_sub_dst = (%d, %q), want (2, \"ryow\")", gotID, gotName)
	}

	// Outside tx: uncommitted insert into tx_sub_dst must NOT be visible before commit.
	var outsideCnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM tx_sub_dst`).Scan(&outsideCnt); err != nil {
		t.Fatalf("outside COUNT tx_sub_dst: %v", err)
	}
	if outsideCnt != 0 {
		t.Fatalf("outside tx_sub_dst count before commit = %d, want 0", outsideCnt)
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("tx.Commit: %v", err)
	}

	if err := db.QueryRow(`SELECT id, name FROM tx_sub_dst`).Scan(&gotID, &gotName); err != nil {
		t.Fatalf("post-commit SELECT tx_sub_dst: %v", err)
	}
	if gotID != 2 || gotName != "ryow" {
		t.Fatalf("post-commit tx_sub_dst = (%d, %q), want (2, \"ryow\")", gotID, gotName)
	}
}

func TestSchemaQualifiedImplicitBareQualifier(t *testing.T) {
	db := openSchemaInsSelTestDB(t)

	if _, err := db.Exec(`CREATE TABLE s.items (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("CREATE s.items: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO s.items (id, name) VALUES (1, 'one'), (2, 'two')`); err != nil {
		t.Fatalf("INSERT s.items: %v", err)
	}

	// Both bare table qualifier (items.id) and full schema-qualified (s.items.id) must work.
	var id int
	var name string
	if err := db.QueryRow(`SELECT items.id, items.name FROM s.items WHERE items.id = 1`).Scan(&id, &name); err != nil {
		t.Fatalf("SELECT items.id FROM s.items WHERE items.id = 1: %v", err)
	}
	if id != 1 || name != "one" {
		t.Fatalf("got (%d, %q), want (1, one)", id, name)
	}

	if err := db.QueryRow(`SELECT s.items.id, s.items.name FROM s.items WHERE s.items.id = 2`).Scan(&id, &name); err != nil {
		t.Fatalf("SELECT s.items.id FROM s.items WHERE s.items.id = 2: %v", err)
	}
	if id != 2 || name != "two" {
		t.Fatalf("got (%d, %q), want (2, two)", id, name)
	}

	// Implicit bare qualifier in JOIN and comma-separated FROM.
	if _, err := db.Exec(`CREATE TABLE s.other (id INT PRIMARY KEY, label TEXT)`); err != nil {
		t.Fatalf("CREATE s.other: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO s.other (id, label) VALUES (1, 'L1')`); err != nil {
		t.Fatalf("INSERT s.other: %v", err)
	}
	var label string
	if err := db.QueryRow(`SELECT items.name, other.label FROM s.items, s.other WHERE items.id = other.id`).Scan(&name, &label); err != nil {
		t.Fatalf("comma FROM s.items, s.other with bare qualifiers: %v", err)
	}
	if name != "one" || label != "L1" {
		t.Fatalf("got (%q, %q), want (one, L1)", name, label)
	}
}

func TestCrossJoinSubqueryCorrelationScope(t *testing.T) {
	db := openSchemaInsSelTestDB(t)

	if _, err := db.Exec(`CREATE TABLE sc_a (x INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE sc_a: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE sc_b (y INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE sc_b: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE sc_c (z INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE sc_c: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE sc_o (z INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE sc_o: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO sc_a VALUES (1)`); err != nil {
		t.Fatalf("INSERT sc_a: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO sc_b VALUES (2)`); err != nil {
		t.Fatalf("INSERT sc_b: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO sc_c VALUES (42)`); err != nil {
		t.Fatalf("INSERT sc_c: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO sc_o VALUES (99)`); err != nil {
		t.Fatalf("INSERT sc_o: %v", err)
	}

	// Inner column z from 3rd comma-joined table sc_c shadows outer sc_o.z and is uncorrelated.
	var got int
	if err := db.QueryRow(`SELECT (SELECT z FROM sc_a, sc_b, sc_c) FROM sc_o`).Scan(&got); err != nil {
		t.Fatalf("uncorrelated scalar subquery over 3-way comma FROM: %v", err)
	}
	if got != 42 {
		t.Fatalf("got %d, want 42", got)
	}

	// Derived cross-join target inside uncorrelated scalar subquery.
	if err := db.QueryRow(`SELECT (SELECT z FROM sc_a, (SELECT 77 AS z) d) FROM sc_o`).Scan(&got); err != nil {
		t.Fatalf("uncorrelated scalar subquery with derived comma FROM: %v", err)
	}
	if got != 77 {
		t.Fatalf("got %d, want 77", got)
	}
}

func TestPublicSchemaQualifiedColumnPaths(t *testing.T) {
	db := openSchemaInsSelTestDB(t)

	if _, err := db.Exec(`CREATE TABLE public.pub_items (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("CREATE public.pub_items: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE public.pub_other (id INT PRIMARY KEY, label TEXT)`); err != nil {
		t.Fatalf("CREATE public.pub_other: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO public.pub_items VALUES (1, 'one'), (2, 'two')`); err != nil {
		t.Fatalf("INSERT pub_items: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO public.pub_other VALUES (1, 'L1')`); err != nil {
		t.Fatalf("INSERT pub_other: %v", err)
	}

	// Compiled SELECT path with public.table.col in SELECT and WHERE.
	var id int
	var name string
	if err := db.QueryRow(`SELECT public.pub_items.id, public.pub_items.name FROM public.pub_items WHERE public.pub_items.id = 1`).Scan(&id, &name); err != nil {
		t.Fatalf("SELECT public.pub_items.id (compiled): %v", err)
	}
	if id != 1 || name != "one" {
		t.Fatalf("got (%d, %q), want (1, one)", id, name)
	}
	if err := db.QueryRow(`SELECT PUBLIC.pub_items.id FROM public.pub_items WHERE PUBLIC.pub_items.id = 2`).Scan(&id); err != nil {
		t.Fatalf("SELECT PUBLIC.pub_items.id: %v", err)
	}
	if id != 2 {
		t.Fatalf("got %d, want 2", id)
	}

	// Extended cross-join path with public.table.col in SELECT and WHERE.
	var label string
	if err := db.QueryRow(`SELECT public.pub_items.id, public.pub_other.label FROM public.pub_items, public.pub_other WHERE public.pub_items.id = public.pub_other.id`).Scan(&id, &label); err != nil {
		t.Fatalf("SELECT public.pub_items.id (cross-join): %v", err)
	}
	if id != 1 || label != "L1" {
		t.Fatalf("cross-join got (%d, %q), want (1, L1)", id, label)
	}

	// DML with public.table.col predicate.
	res, err := db.Exec(`UPDATE public.pub_items SET name = 'one_upd' WHERE public.pub_items.id = 1`)
	if err != nil {
		t.Fatalf("UPDATE public.pub_items WHERE public.pub_items.id: %v", err)
	}
	if aff, _ := res.RowsAffected(); aff != 1 {
		t.Fatalf("UPDATE RowsAffected = %d, want 1", aff)
	}
	res, err = db.Exec(`DELETE FROM public.pub_items WHERE public.pub_items.id = 2`)
	if err != nil {
		t.Fatalf("DELETE public.pub_items WHERE public.pub_items.id: %v", err)
	}
	if aff, _ := res.RowsAffected(); aff != 1 {
		t.Fatalf("DELETE RowsAffected = %d, want 1", aff)
	}
}

func TestSchemaQualifiedDMLImplicitBareQualifier(t *testing.T) {
	db := openSchemaInsSelTestDB(t)

	if _, err := db.Exec(`CREATE TABLE s.dml_items (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("CREATE s.dml_items: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO s.dml_items VALUES (1, 'first'), (2, 'before')`); err != nil {
		t.Fatalf("INSERT s.dml_items: %v", err)
	}

	// Point-lookup UPDATE via bare qualifier dml_items.id.
	res, err := db.Exec(`UPDATE s.dml_items SET name = 'after' WHERE dml_items.id = 2`)
	if err != nil {
		t.Fatalf("UPDATE s.dml_items WHERE dml_items.id: %v", err)
	}
	if aff, _ := res.RowsAffected(); aff != 1 {
		t.Fatalf("point UPDATE RowsAffected = %d, want 1", aff)
	}

	// General-scan UPDATE via bare qualifier dml_items.name.
	res, err = db.Exec(`UPDATE s.dml_items SET name = 'after2' WHERE dml_items.name = 'after'`)
	if err != nil {
		t.Fatalf("UPDATE s.dml_items WHERE dml_items.name: %v", err)
	}
	if aff, _ := res.RowsAffected(); aff != 1 {
		t.Fatalf("scan UPDATE RowsAffected = %d, want 1", aff)
	}

	var name string
	if err := db.QueryRow(`SELECT name FROM s.dml_items WHERE id = 2`).Scan(&name); err != nil {
		t.Fatalf("SELECT s.dml_items: %v", err)
	}
	if name != "after2" {
		t.Fatalf("got %q, want after2", name)
	}

	// Point-lookup DELETE via bare qualifier dml_items.id.
	res, err = db.Exec(`DELETE FROM s.dml_items WHERE dml_items.id = 2`)
	if err != nil {
		t.Fatalf("DELETE s.dml_items WHERE dml_items.id: %v", err)
	}
	if aff, _ := res.RowsAffected(); aff != 1 {
		t.Fatalf("point DELETE RowsAffected = %d, want 1", aff)
	}

	// General-scan DELETE via bare qualifier dml_items.name.
	res, err = db.Exec(`DELETE FROM s.dml_items WHERE dml_items.name = 'first'`)
	if err != nil {
		t.Fatalf("DELETE s.dml_items WHERE dml_items.name: %v", err)
	}
	if aff, _ := res.RowsAffected(); aff != 1 {
		t.Fatalf("scan DELETE RowsAffected = %d, want 1", aff)
	}

	// Same inside a transaction (RYOW JSON collection).
	txDir := filepath.Join(t.TempDir(), "txdb")
	txDB, err := stdsql.Open("treedb", txDir+"?format=json")
	if err != nil {
		t.Fatalf("sql.Open txdb: %v", err)
	}
	t.Cleanup(func() { _ = txDB.Close() })
	if _, err := txDB.Exec(`CREATE TABLE s.tx_items WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE s.tx_items: %v", err)
	}
	if _, err := txDB.Exec(`INSERT INTO s.tx_items (_id, name) VALUES ('1', 'init')`); err != nil {
		t.Fatalf("INSERT s.tx_items: %v", err)
	}
	tx, err := txDB.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	res, err = tx.Exec(`UPDATE s.tx_items SET name = 'tx_upd' WHERE tx_items._id = '1'`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx UPDATE s.tx_items WHERE tx_items._id: %v", err)
	}
	if aff, _ := res.RowsAffected(); aff != 1 {
		_ = tx.Rollback()
		t.Fatalf("tx UPDATE RowsAffected = %d, want 1", aff)
	}
	res, err = tx.Exec(`DELETE FROM s.tx_items WHERE tx_items.name = 'tx_upd'`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx DELETE s.tx_items WHERE tx_items.name: %v", err)
	}
	if aff, _ := res.RowsAffected(); aff != 1 {
		_ = tx.Rollback()
		t.Fatalf("tx DELETE RowsAffected = %d, want 1", aff)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
}

func TestCompiledJoinForeignProjectionSchemaQualified(t *testing.T) {
	db := openSchemaInsSelTestDB(t)

	if _, err := db.Exec(`CREATE TABLE s.ja (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE s.ja: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE s.jb (id INT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatalf("CREATE s.jb: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO s.ja VALUES (10)`); err != nil {
		t.Fatalf("INSERT s.ja: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO s.jb VALUES (10, 'hello')`); err != nil {
		t.Fatalf("INSERT s.jb: %v", err)
	}

	var got int
	if err := db.QueryRow(`SELECT jb.id + LENGTH(s.jb.val) FROM s.ja JOIN s.jb ON ja.id = jb.id`).Scan(&got); err != nil {
		t.Fatalf("SELECT jb.id + LENGTH(s.jb.val): %v", err)
	}
	if got != 15 {
		t.Fatalf("got %d, want 15", got)
	}
}

func TestCompiledJoinOnPublicQualifiedOperands(t *testing.T) {
	db := openSchemaInsSelTestDB(t)

	if _, err := db.Exec(`CREATE TABLE public.pja (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE public.pja: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE public.pjb (id INT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatalf("CREATE public.pjb: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO public.pja VALUES (1)`); err != nil {
		t.Fatalf("INSERT public.pja: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO public.pjb VALUES (1, 'ok')`); err != nil {
		t.Fatalf("INSERT public.pjb: %v", err)
	}

	var val string
	if err := db.QueryRow(`SELECT pjb.val FROM public.pja JOIN public.pjb ON public.pja.id = public.pjb.id`).Scan(&val); err != nil {
		t.Fatalf("JOIN ON public-qualified operands: %v", err)
	}
	if val != "ok" {
		t.Fatalf("got %q, want ok", val)
	}
}

func TestExistsAggregateFastPathDerivedCrossJoin(t *testing.T) {
	db := openSchemaInsSelTestDB(t)

	if _, err := db.Exec(`CREATE TABLE ex_a (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE ex_a: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE ex_b (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE ex_b: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ex_a VALUES (1), (2)`); err != nil {
		t.Fatalf("INSERT ex_a: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ex_b VALUES (1)`); err != nil {
		t.Fatalf("INSERT ex_b: %v", err)
	}

	rows, err := db.Query(`SELECT ex_a.id FROM ex_a WHERE EXISTS (SELECT COUNT(*) FROM ex_b, (SELECT 1 AS y) c WHERE ex_b.id = ex_a.id) ORDER BY ex_a.id`)
	if err != nil {
		t.Fatalf("EXISTS aggregate fast path with derived cross-join: %v", err)
	}
	defer rows.Close()
	var ids []int
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	if len(ids) != 2 || ids[0] != 1 || ids[1] != 2 {
		t.Fatalf("got ids %v, want [1 2]", ids)
	}
}

func TestExistsCorrelatedSchemaQualifiedOuterRef(t *testing.T) {
	db := openSchemaInsSelTestDB(t)

	if _, err := db.Exec(`CREATE TABLE public.co_o (z INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE public.co_o: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE s.co_so (z INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE s.co_so: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE co_a (x INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE co_a: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO public.co_o VALUES (1)`); err != nil {
		t.Fatalf("INSERT public.co_o: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO s.co_so VALUES (1)`); err != nil {
		t.Fatalf("INSERT s.co_so: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO co_a VALUES (1)`); err != nil {
		t.Fatalf("INSERT co_a: %v", err)
	}

	var z int
	if err := db.QueryRow(`SELECT co_o.z FROM public.co_o WHERE EXISTS (SELECT 1 FROM co_a WHERE co_a.x = public.co_o.z)`).Scan(&z); err != nil {
		t.Fatalf("EXISTS with public.co_o.z outer ref: %v", err)
	}
	if z != 1 {
		t.Fatalf("got %d, want 1", z)
	}

	if err := db.QueryRow(`SELECT co_so.z FROM s.co_so WHERE EXISTS (SELECT 1 FROM co_a WHERE co_a.x = s.co_so.z)`).Scan(&z); err != nil {
		t.Fatalf("EXISTS with s.co_so.z outer ref: %v", err)
	}
	if z != 1 {
		t.Fatalf("got %d, want 1", z)
	}
}

func TestScalarSubqueryRejectsOuterRefInDerivedCrossJoin(t *testing.T) {
	db := openSchemaInsSelTestDB(t)

	if _, err := db.Exec(`CREATE TABLE dr_a (x INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE dr_a: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE dr_b (y INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE dr_b: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE dr_o (z INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE dr_o: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO dr_a VALUES (1)`); err != nil {
		t.Fatalf("INSERT dr_a: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO dr_b VALUES (2)`); err != nil {
		t.Fatalf("INSERT dr_b: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO dr_o VALUES (9)`); err != nil {
		t.Fatalf("INSERT dr_o: %v", err)
	}

	_, err := db.Query(`SELECT (SELECT v FROM dr_a, (SELECT dr_o.z AS v) d) FROM dr_o`)
	if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("derived cross-join in Join: got err %v, want ErrUnsupportedSQL", err)
	}
	_, err = db.Query(`SELECT (SELECT v FROM dr_a, dr_b, (SELECT dr_o.z AS v) d) FROM dr_o`)
	if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("derived cross-join in ExtraJoins: got err %v, want ErrUnsupportedSQL", err)
	}
}

func TestSelectStarDerivedExtraJoinsCorrelationScope(t *testing.T) {
	db := openSchemaInsSelTestDB(t)

	if _, err := db.Exec(`CREATE TABLE ss_a (x INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE ss_a: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE ss_b (y INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE ss_b: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE ss_c (z INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE ss_c: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE ss_o (z INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE ss_o: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ss_a VALUES (1)`); err != nil {
		t.Fatalf("INSERT ss_a: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ss_b VALUES (2)`); err != nil {
		t.Fatalf("INSERT ss_b: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ss_c VALUES (42)`); err != nil {
		t.Fatalf("INSERT ss_c: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ss_o VALUES (99)`); err != nil {
		t.Fatalf("INSERT ss_o: %v", err)
	}

	var got int
	if err := db.QueryRow(`SELECT (SELECT z FROM (SELECT * FROM ss_a, ss_b, ss_c) d) FROM ss_o`).Scan(&got); err != nil {
		t.Fatalf("SELECT * over 3-way comma FROM in derived table: %v", err)
	}
	if got != 42 {
		t.Fatalf("got %d, want 42", got)
	}
}
