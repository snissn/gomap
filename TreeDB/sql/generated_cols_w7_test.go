package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func w7GenColsOpenRowDB(t *testing.T) (*stdsql.DB, *collections.CollectionManager, func()) {
	t.Helper()
	mgr, closeMgr := openNonWALBackendTestManager(t, t.TempDir())
	db := tdbsql.OpenDB(mgr)
	return db, mgr, func() {
		_ = db.Close()
		closeMgr()
	}
}

func w7GenColsOpenNativeTxDB(t *testing.T) (*stdsql.DB, *collections.CollectionManager, func()) {
	t.Helper()
	mgr, closeMgr := openNativeSQLTestManager(t)
	db := tdbsql.OpenDB(mgr)
	return db, mgr, func() {
		_ = db.Close()
		closeMgr()
	}
}

func w7GenColsExec(t *testing.T, db *stdsql.DB, query string, args ...any) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(), query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func w7GenColsAssertSQLState(t *testing.T, db *stdsql.DB, query, wantCode, wantSubstr string) {
	t.Helper()
	_, err := db.ExecContext(context.Background(), query)
	if err == nil {
		t.Fatalf("exec %q: expected error (SQLSTATE %s, %q), got nil", query, wantCode, wantSubstr)
	}
	var se *tdbsql.SQLStateError
	if !errors.As(err, &se) {
		t.Fatalf("exec %q: expected SQLStateError(%s), got %T: %v", query, wantCode, err, err)
	}
	if se.SQLState() != wantCode {
		t.Fatalf("exec %q: SQLSTATE = %q, want %q (msg=%q)", query, se.SQLState(), wantCode, se.Error())
	}
	if wantSubstr != "" && !strings.Contains(se.Error(), wantSubstr) {
		t.Fatalf("exec %q: error %q does not contain %q", query, se.Error(), wantSubstr)
	}
}

func w7GenColsAssertErr(t *testing.T, db *stdsql.DB, query, wantSubstr string) {
	t.Helper()
	_, err := db.ExecContext(context.Background(), query)
	if err == nil {
		t.Fatalf("exec %q: expected error containing %q, got nil", query, wantSubstr)
	}
	if wantSubstr != "" && !strings.Contains(err.Error(), wantSubstr) {
		t.Fatalf("exec %q: error %q does not contain %q", query, err.Error(), wantSubstr)
	}
}

func TestW7GenColsCreateInsertUpdateReturning(t *testing.T) {
	db, _, cleanup := w7GenColsOpenNativeTxDB(t)
	defer cleanup()

	w7GenColsExec(t, db, `
		CREATE TABLE products (
			id SERIAL PRIMARY KEY,
			name TEXT NOT NULL,
			price INT NOT NULL,
			qty INT NOT NULL,
			total INT GENERATED ALWAYS AS (price * qty) STORED NOT NULL,
			label TEXT GENERATED ALWAYS AS (name || ':' || CAST(price AS TEXT)) STORED,
			CHECK (total >= 0)
		) ENGINE = row
	`)

	// Explicit column list omitting generated columns + RETURNING.
	var id, total int64
	var label string
	if err := db.QueryRowContext(context.Background(),
		`INSERT INTO products (name, price, qty) VALUES ('widget', 12, 3) RETURNING id, total, label`,
	).Scan(&id, &total, &label); err != nil {
		t.Fatalf("insert returning: %v", err)
	}
	if id != 1 || total != 36 || label != "widget:12" {
		t.Fatalf("got (%d, %d, %q), want (1, 36, \"widget:12\")", id, total, label)
	}

	// Explicit column list passing DEFAULT for generated columns.
	w7GenColsExec(t, db, `INSERT INTO products (name, price, qty, total, label) VALUES ('gadget', 5, 4, DEFAULT, DEFAULT)`)
	if err := db.QueryRowContext(context.Background(),
		`SELECT total, label FROM products WHERE id = 2`,
	).Scan(&total, &label); err != nil {
		t.Fatalf("select id=2: %v", err)
	}
	if total != 20 || label != "gadget:5" {
		t.Fatalf("id=2 got (%d, %q), want (20, \"gadget:5\")", total, label)
	}

	// Reject explicit non-DEFAULT INSERT into generated column with SQLSTATE 428C9.
	w7GenColsAssertSQLState(t, db,
		`INSERT INTO products (name, price, qty, total) VALUES ('bad', 1, 1, 99)`,
		"428C9", "cannot insert a non-DEFAULT value into column",
	)
	w7GenColsAssertSQLState(t, db,
		`INSERT INTO products (name, price, qty, label) VALUES ('bad', 1, 1, NULL)`,
		"428C9", "cannot insert a non-DEFAULT value into column",
	)

	// Point PK UPDATE recomputes generated columns and returns updated values.
	if err := db.QueryRowContext(context.Background(),
		`UPDATE products SET price = 20, qty = 2 WHERE id = 1 RETURNING total, label`,
	).Scan(&total, &label); err != nil {
		t.Fatalf("update returning: %v", err)
	}
	if total != 40 || label != "widget:20" {
		t.Fatalf("after update id=1 got (%d, %q), want (40, \"widget:20\")", total, label)
	}

	// Increment UPDATE recomputes generated columns.
	w7GenColsExec(t, db, `UPDATE products SET qty = qty + 1 WHERE name = 'gadget'`)
	if err := db.QueryRowContext(context.Background(),
		`SELECT total FROM products WHERE id = 2`,
	).Scan(&total); err != nil {
		t.Fatalf("select after inc: %v", err)
	}
	if total != 25 {
		t.Fatalf("after inc id=2 total = %d, want 25", total)
	}

	// Reject explicit non-DEFAULT UPDATE of generated column with SQLSTATE 428C9.
	w7GenColsAssertSQLState(t, db,
		`UPDATE products SET total = 999 WHERE id = 1`,
		"428C9", "can only be updated to DEFAULT",
	)

	// UPDATE SET gen_col = DEFAULT is allowed and preserves/recomputes value.
	w7GenColsExec(t, db, `UPDATE products SET total = DEFAULT WHERE id = 1`)
	w7GenColsExec(t, db, `UPDATE products SET price = 15, total = DEFAULT WHERE id = 1`)
	if err := db.QueryRowContext(context.Background(),
		`SELECT total, label FROM products WHERE id = 1`,
	).Scan(&total, &label); err != nil {
		t.Fatalf("select after DEFAULT update: %v", err)
	}
	if total != 30 || label != "widget:15" {
		t.Fatalf("after DEFAULT update got (%d, %q), want (30, \"widget:15\")", total, label)
	}

	// UPDATE ... FROM recomputes generated columns and rejects direct writes.
	w7GenColsExec(t, db, `CREATE TABLE price_adj (pid INT PRIMARY KEY, new_price INT NOT NULL) ENGINE = row`)
	w7GenColsExec(t, db, `INSERT INTO price_adj (pid, new_price) VALUES (2, 10)`)
	w7GenColsAssertSQLState(t, db,
		`UPDATE products SET total = a.new_price FROM price_adj a WHERE products.id = a.pid`,
		"428C9", "can only be updated to DEFAULT",
	)
	w7GenColsExec(t, db, `UPDATE products SET price = a.new_price FROM price_adj a WHERE products.id = a.pid`)
	if err := db.QueryRowContext(context.Background(),
		`SELECT total, label FROM products WHERE id = 2`,
	).Scan(&total, &label); err != nil {
		t.Fatalf("select after UPDATE FROM: %v", err)
	}
	if total != 50 || label != "gadget:10" {
		t.Fatalf("after UPDATE FROM got (%d, %q), want (50, \"gadget:10\")", total, label)
	}
}

func TestW7GenColsPositionalInsertPolish(t *testing.T) {
	db, _, cleanup := w7GenColsOpenRowDB(t)
	defer cleanup()

	// Trailing generated NOT NULL column.
	w7GenColsExec(t, db, `
		CREATE TABLE pos_trailing (
			a INT NOT NULL,
			b INT GENERATED ALWAYS AS (a * 3) STORED NOT NULL
		) ENGINE = row
	`)
	w7GenColsExec(t, db, `INSERT INTO pos_trailing VALUES (4)`)
	w7GenColsExec(t, db, `INSERT INTO pos_trailing VALUES (5, DEFAULT)`)
	w7GenColsAssertSQLState(t, db, `INSERT INTO pos_trailing VALUES (6, 18)`, "428C9", "cannot insert a non-DEFAULT value")

	rows, err := db.QueryContext(context.Background(), `SELECT a, b FROM pos_trailing ORDER BY a`)
	if err != nil {
		t.Fatalf("select pos_trailing: %v", err)
	}
	defer rows.Close()
	var got [][2]int64
	for rows.Next() {
		var a, b int64
		if err := rows.Scan(&a, &b); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, [2]int64{a, b})
	}
	want := [][2]int64{{4, 12}, {5, 15}}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("pos_trailing = %v, want %v", got, want)
	}

	// Middle generated column.
	w7GenColsExec(t, db, `
		CREATE TABLE pos_mid (
			a INT,
			g INT GENERATED ALWAYS AS (a * 2) STORED,
			c INT
		) ENGINE = row
	`)
	w7GenColsExec(t, db, `INSERT INTO pos_mid VALUES (7, DEFAULT, 11)`)
	w7GenColsExec(t, db, `INSERT INTO pos_mid (a, c) VALUES (8, 12)`)
	w7GenColsExec(t, db, `INSERT INTO pos_mid DEFAULT VALUES`)
	w7GenColsAssertSQLState(t, db, `INSERT INTO pos_mid VALUES (9, 18, 13)`, "428C9", "cannot insert a non-DEFAULT value")

	var a, g, c stdsql.NullInt64
	if err := db.QueryRowContext(context.Background(), `SELECT a, g, c FROM pos_mid WHERE a = 7`).Scan(&a, &g, &c); err != nil {
		t.Fatalf("select a=7: %v", err)
	}
	if a.Int64 != 7 || g.Int64 != 14 || c.Int64 != 11 {
		t.Fatalf("a=7 got (%v, %v, %v), want (7, 14, 11)", a, g, c)
	}

	// INSERT INTO ... SELECT (positional and explicit).
	w7GenColsExec(t, db, `CREATE TABLE src_vals (x INT) ENGINE = row`)
	w7GenColsExec(t, db, `INSERT INTO src_vals VALUES (10), (20)`)
	w7GenColsExec(t, db, `INSERT INTO pos_trailing SELECT x FROM src_vals`)
	var b10, b20 int64
	if err := db.QueryRowContext(context.Background(), `SELECT b FROM pos_trailing WHERE a = 10`).Scan(&b10); err != nil {
		t.Fatalf("select a=10: %v", err)
	}
	if err := db.QueryRowContext(context.Background(), `SELECT b FROM pos_trailing WHERE a = 20`).Scan(&b20); err != nil {
		t.Fatalf("select a=20: %v", err)
	}
	if b10 != 30 || b20 != 60 {
		t.Fatalf("INSERT SELECT generated values = (%d, %d), want (30, 60)", b10, b20)
	}
}

func TestW7GenColsValidationAndRejections(t *testing.T) {
	db, _, cleanup := w7GenColsOpenRowDB(t)
	defer cleanup()

	// Generated column referencing another generated column -> 42P17.
	w7GenColsAssertSQLState(t, db,
		`CREATE TABLE bad_chain (a INT, b INT GENERATED ALWAYS AS (a + 1) STORED, c INT GENERATED ALWAYS AS (b + 1) STORED) ENGINE = row`,
		"42P17", "cannot use generated column",
	)
	// Self-referencing generated column -> 42P17.
	w7GenColsAssertSQLState(t, db,
		`CREATE TABLE bad_self (a INT, b INT GENERATED ALWAYS AS (b + 1) STORED) ENGINE = row`,
		"42P17", "cannot use generated column",
	)
	// Subquery in generation expression -> 0A000.
	w7GenColsAssertSQLState(t, db,
		`CREATE TABLE bad_subq (a INT, b INT GENERATED ALWAYS AS ((SELECT 1)) STORED) ENGINE = row`,
		"0A000", "subquery",
	)
	// Aggregate in generation expression -> 42803.
	w7GenColsAssertSQLState(t, db,
		`CREATE TABLE bad_agg (a INT, b INT GENERATED ALWAYS AS (SUM(a)) STORED) ENGINE = row`,
		"42803", "aggregate",
	)
	// Volatile / non-immutable functions in generation expression -> 42P17.
	w7GenColsAssertSQLState(t, db,
		`CREATE TABLE bad_vol_rand (a INT, b FLOAT8 GENERATED ALWAYS AS (random()) STORED) ENGINE = row`,
		"42P17", "not immutable",
	)
	w7GenColsAssertSQLState(t, db,
		`CREATE TABLE bad_vol_now (a INT, b TEXT GENERATED ALWAYS AS (CAST(now() AS TEXT)) STORED) ENGINE = row`,
		"42P17", "not immutable",
	)
	w7GenColsAssertSQLState(t, db,
		`CREATE TABLE bad_vol_uuid (a INT, b TEXT GENERATED ALWAYS AS (gen_random_uuid()) STORED) ENGINE = row`,
		"42P17", "not immutable",
	)
	// VIRTUAL is unsupported; missing STORED is 42601.
	w7GenColsAssertErr(t, db,
		`CREATE TABLE bad_virt (a INT, b INT GENERATED ALWAYS AS (a + 1) VIRTUAL) ENGINE = row`,
		"VIRTUAL is not supported",
	)
	w7GenColsAssertSQLState(t, db,
		`CREATE TABLE bad_nostored (a INT, b INT GENERATED ALWAYS AS (a + 1)) ENGINE = row`,
		"42601", "expected STORED",
	)
	// SERIAL + GENERATED -> 42601.
	w7GenColsAssertSQLState(t, db,
		`CREATE TABLE bad_serial (a SERIAL GENERATED ALWAYS AS (1) STORED) ENGINE = row`,
		"42601", "cannot be both SERIAL and GENERATED",
	)
	// ENGINE = document rejects generated columns.
	w7GenColsAssertErr(t, db,
		`CREATE TABLE bad_doc (a INT, b INT GENERATED ALWAYS AS (a + 1) STORED) ENGINE = document`,
		"strict row schema",
	)
	// Generated _id column is rejected fail-closed on CREATE TABLE and ALTER TABLE ADD COLUMN.
	if _, err := db.ExecContext(context.Background(), `CREATE TABLE bad_gen_id (a TEXT NOT NULL, _id TEXT GENERATED ALWAYS AS (a) STORED) ENGINE = row`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("CREATE TABLE generated _id: want ErrUnsupportedSQL, got %v", err)
	}
	w7GenColsExec(t, db, `CREATE TABLE bad_gen_id_alter (a TEXT NOT NULL) ENGINE = row`)
	if _, err := db.ExecContext(context.Background(), `ALTER TABLE bad_gen_id_alter ADD COLUMN _id TEXT GENERATED ALWAYS AS (a) STORED`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("ALTER TABLE ADD COLUMN generated _id: want ErrUnsupportedSQL, got %v", err)
	}
	// NOT NULL generated column rejects NULL result.
	w7GenColsExec(t, db, `CREATE TABLE nn_gen (a INT, b INT GENERATED ALWAYS AS (a * 2) STORED NOT NULL) ENGINE = row`)
	w7GenColsAssertErr(t, db, `INSERT INTO nn_gen (a) VALUES (NULL)`, "NOT NULL")

	// UPDATE ... RETURNING projection error on a recomputed generated column must fail preflight with zero writes.
	w7GenColsExec(t, db, `
		CREATE TABLE preflight_gen (
			id INT PRIMARY KEY,
			s TEXT NOT NULL,
			g TEXT GENERATED ALWAYS AS (s) STORED NOT NULL
		) ENGINE = row
	`)
	w7GenColsExec(t, db, `INSERT INTO preflight_gen (id, s) VALUES (1, '123')`)
	var dummy int64
	if err := db.QueryRowContext(context.Background(), `UPDATE preflight_gen SET s = 'not-an-int' WHERE id = 1 RETURNING CAST(g AS INT)`).Scan(&dummy); err == nil {
		t.Fatalf("expected RETURNING CAST(g AS INT) error on recomputed non-numeric generated value, got nil")
	}
	var gotS, gotG string
	if err := db.QueryRowContext(context.Background(), `SELECT s, g FROM preflight_gen WHERE id = 1`).Scan(&gotS, &gotG); err != nil {
		t.Fatalf("select preflight_gen after failed update: %v", err)
	}
	if gotS != "123" || gotG != "123" {
		t.Fatalf("preflight_gen mutated despite preflight error: got (%q, %q), want (\"123\", \"123\")", gotS, gotG)
	}
	// Dynamic JSON_EXTRACT(_doc, '$.g') in RETURNING also sees recomputed generated value during preflight.
	if err := db.QueryRowContext(context.Background(), `UPDATE preflight_gen SET s = 'still-bad' WHERE id = 1 RETURNING CAST(JSON_EXTRACT(_doc, '$.g') AS INT)`).Scan(&dummy); err == nil {
		t.Fatalf("expected RETURNING CAST(JSON_EXTRACT(_doc, '$.g') AS INT) preflight error, got nil")
	}
	if err := db.QueryRowContext(context.Background(), `SELECT s, g FROM preflight_gen WHERE id = 1`).Scan(&gotS, &gotG); err != nil {
		t.Fatalf("select preflight_gen after failed _doc update: %v", err)
	}
	if gotS != "123" || gotG != "123" {
		t.Fatalf("preflight_gen mutated despite _doc preflight error: got (%q, %q), want (\"123\", \"123\")", gotS, gotG)
	}

	// Multi-row UPDATE on non-WAL backend must validate/precompute generated columns for all rows before mutating any row.
	w7GenColsExec(t, db, `
		CREATE TABLE atomic_gen_upd (
			id INT PRIMARY KEY,
			a INT NOT NULL,
			q INT GENERATED ALWAYS AS (100 / (a - 2)) STORED NOT NULL
		) ENGINE = row
	`)
	w7GenColsExec(t, db, `INSERT INTO atomic_gen_upd (id, a) VALUES (1, 0), (2, 1)`)
	if _, err := db.ExecContext(context.Background(), `UPDATE atomic_gen_upd SET a = a + 1`); err == nil {
		t.Fatalf("expected division-by-zero error on row 2 in multi-row UPDATE, got nil")
	}
	var a1, q1 int64
	if err := db.QueryRowContext(context.Background(), `SELECT a, q FROM atomic_gen_upd WHERE id = 1`).Scan(&a1, &q1); err != nil {
		t.Fatalf("select atomic_gen_upd id=1: %v", err)
	}
	if a1 != 0 || q1 != -50 {
		t.Fatalf("row 1 partially mutated despite row 2 failure: got (a=%d, q=%d), want (0, -50)", a1, q1)
	}
}

func TestW7GenColsAlterTableAndLike(t *testing.T) {
	db, _, cleanup := w7GenColsOpenRowDB(t)
	defer cleanup()

	w7GenColsExec(t, db, `CREATE TABLE items (id INT PRIMARY KEY, a INT NOT NULL, b INT NOT NULL) ENGINE = row`)
	w7GenColsExec(t, db, `INSERT INTO items VALUES (1, 10, 5), (2, 20, 3)`)

	// ALTER TABLE ADD COLUMN with GENERATED ALWAYS AS (...) STORED backfills existing rows.
	w7GenColsExec(t, db, `ALTER TABLE items ADD COLUMN diff INT GENERATED ALWAYS AS (a - b) STORED NOT NULL`)

	var d1, d2 int64
	if err := db.QueryRowContext(context.Background(), `SELECT diff FROM items WHERE id = 1`).Scan(&d1); err != nil {
		t.Fatalf("select diff id=1: %v", err)
	}
	if err := db.QueryRowContext(context.Background(), `SELECT diff FROM items WHERE id = 2`).Scan(&d2); err != nil {
		t.Fatalf("select diff id=2: %v", err)
	}
	if d1 != 5 || d2 != 17 {
		t.Fatalf("backfilled diffs = (%d, %d), want (5, 17)", d1, d2)
	}

	// Reject adding generated column referencing another generated column.
	w7GenColsAssertSQLState(t, db,
		`ALTER TABLE items ADD COLUMN diff2 INT GENERATED ALWAYS AS (diff * 2) STORED`,
		"42P17", "cannot use generated column",
	)

	// Reject dropping a column referenced by a generated column (2BP01).
	w7GenColsAssertSQLState(t, db, `ALTER TABLE items DROP COLUMN a`, "2BP01", "depends on it")

	// Reject SET DEFAULT / DROP DEFAULT (42601) and SET DATA TYPE (0A000) on generated column.
	w7GenColsAssertSQLState(t, db, `ALTER TABLE items ALTER COLUMN diff SET DEFAULT 0`, "42601", "generated column")
	w7GenColsAssertSQLState(t, db, `ALTER TABLE items ALTER COLUMN diff DROP DEFAULT`, "42601", "generated column")
	w7GenColsAssertSQLState(t, db, `ALTER TABLE items ALTER COLUMN diff SET DATA TYPE TEXT`, "0A000", "generated column")

	// CREATE TABLE LIKE INCLUDING GENERATED vs EXCLUDING GENERATED.
	w7GenColsExec(t, db, `CREATE TABLE items_inc (LIKE items INCLUDING GENERATED) ENGINE = row`)
	w7GenColsExec(t, db, `INSERT INTO items_inc (id, a, b) VALUES (1, 9, 4)`)
	var dInc int64
	if err := db.QueryRowContext(context.Background(), `SELECT diff FROM items_inc WHERE id = 1`).Scan(&dInc); err != nil {
		t.Fatalf("select items_inc: %v", err)
	}
	if dInc != 5 {
		t.Fatalf("items_inc diff = %d, want 5", dInc)
	}
	w7GenColsAssertSQLState(t, db, `INSERT INTO items_inc VALUES (2, 9, 4, 999)`, "428C9", "cannot insert a non-DEFAULT value")

	w7GenColsExec(t, db, `CREATE TABLE items_exc (LIKE items EXCLUDING GENERATED) ENGINE = row`)
	w7GenColsExec(t, db, `INSERT INTO items_exc VALUES (1, 9, 4, 999)`)
	var dExc int64
	if err := db.QueryRowContext(context.Background(), `SELECT diff FROM items_exc WHERE id = 1`).Scan(&dExc); err != nil {
		t.Fatalf("select items_exc: %v", err)
	}
	if dExc != 999 {
		t.Fatalf("items_exc diff = %d, want 999", dExc)
	}
}

func TestW7GenColsTxAndOnConflict(t *testing.T) {
	db, _, cleanup := w7GenColsOpenNativeTxDB(t)
	defer cleanup()

	ctx := context.Background()
	w7GenColsExec(t, db, `
		CREATE TABLE ledger (
			id INT PRIMARY KEY,
			debit INT NOT NULL,
			credit INT NOT NULL,
			net INT GENERATED ALWAYS AS (credit - debit) STORED NOT NULL
		) ENGINE = row
	`)

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO ledger (id, debit, credit) VALUES (1, 30, 100)`); err != nil {
		t.Fatalf("tx insert: %v", err)
	}
	var net int64
	if err := tx.QueryRowContext(ctx, `UPDATE ledger SET debit = 45 WHERE id = 1 RETURNING net`).Scan(&net); err != nil {
		t.Fatalf("tx update returning: %v", err)
	}
	if net != 55 {
		t.Fatalf("tx update net = %d, want 55", net)
	}
	if _, err := tx.ExecContext(ctx, `ALTER TABLE ledger ADD COLUMN doubled INT GENERATED ALWAYS AS (credit * 2) STORED NOT NULL`); err != nil {
		t.Fatalf("tx alter add generated col: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}

	var doubled int64
	if err := db.QueryRowContext(ctx, `SELECT net, doubled FROM ledger WHERE id = 1`).Scan(&net, &doubled); err != nil {
		t.Fatalf("select after commit: %v", err)
	}
	if net != 55 || doubled != 200 {
		t.Fatalf("after commit got (%d, %d), want (55, 200)", net, doubled)
	}

	// ON CONFLICT DO UPDATE recomputes generated columns and rejects direct writes.
	w7GenColsAssertSQLState(t, db,
		`INSERT INTO ledger (id, debit, credit) VALUES (1, 10, 200) ON CONFLICT (id) DO UPDATE SET net = 999`,
		"428C9", "can only be updated to DEFAULT",
	)
	w7GenColsExec(t, db, `INSERT INTO ledger (id, debit, credit) VALUES (1, 10, 250) ON CONFLICT (id) DO UPDATE SET debit = EXCLUDED.debit, credit = EXCLUDED.credit`)
	if err := db.QueryRowContext(ctx, `SELECT net, doubled FROM ledger WHERE id = 1`).Scan(&net, &doubled); err != nil {
		t.Fatalf("select after upsert: %v", err)
	}
	if net != 240 || doubled != 500 {
		t.Fatalf("after upsert got (%d, %d), want (240, 500)", net, doubled)
	}

	// Generated PRIMARY KEY: ON CONFLICT DO UPDATE changing PK input must fail closed (ErrUnsupportedSQL).
	w7GenColsExec(t, db, `
		CREATE TABLE gen_pk_upsert (
			a INT NOT NULL,
			id INT GENERATED ALWAYS AS (a * 2) STORED PRIMARY KEY
		) ENGINE = row
	`)
	w7GenColsExec(t, db, `INSERT INTO gen_pk_upsert (a) VALUES (1)`)
	if _, err := db.ExecContext(ctx, `INSERT INTO gen_pk_upsert (a) VALUES (1) ON CONFLICT (id) DO UPDATE SET a = 3`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("upsert changing generated PK: want ErrUnsupportedSQL, got %v", err)
	}
	var gotA, gotID int64
	if err := db.QueryRowContext(ctx, `SELECT a, id FROM gen_pk_upsert WHERE id = 2`).Scan(&gotA, &gotID); err != nil {
		t.Fatalf("select after rejected PK upsert: %v", err)
	}
	if gotA != 1 || gotID != 2 {
		t.Fatalf("row after rejected PK upsert = (%d, %d), want (1, 2)", gotA, gotID)
	}

	// Generated PRIMARY KEY with table-qualified column reference: UPDATE must rekey cleanly.
	w7GenColsExec(t, db, `
		CREATE TABLE gen_pk_qual (
			a INT NOT NULL,
			id INT GENERATED ALWAYS AS (gen_pk_qual.a * 2) STORED PRIMARY KEY
		) ENGINE = row
	`)
	w7GenColsExec(t, db, `INSERT INTO gen_pk_qual (a) VALUES (1)`)
	w7GenColsExec(t, db, `UPDATE gen_pk_qual SET a = 3 WHERE id = 2`)
	if err := db.QueryRowContext(ctx, `SELECT a, id FROM gen_pk_qual WHERE id = 6`).Scan(&gotA, &gotID); err != nil {
		t.Fatalf("select rekeyed id=6: %v", err)
	}
	if gotA != 3 || gotID != 6 {
		t.Fatalf("rekeyed row = (%d, %d), want (3, 6)", gotA, gotID)
	}
	var oldCount int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM gen_pk_qual WHERE id = 2`).Scan(&oldCount); err != nil {
		t.Fatalf("count old id=2: %v", err)
	}
	if oldCount != 0 {
		t.Fatalf("expected old PK id=2 to be relocated, got count=%d", oldCount)
	}
}

func TestW7GenColsReopenPersistence(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	// Session 1: create table with generated column, insert, and add another generated column.
	{
		d, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open backend 1: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		db := tdbsql.OpenDB(mgr)

		w7GenColsExec(t, db, `
			CREATE TABLE persist_gen (
				id INT PRIMARY KEY,
				x INT NOT NULL,
				sq INT GENERATED ALWAYS AS (x * x) STORED NOT NULL
			) ENGINE = row
		`)
		w7GenColsExec(t, db, `INSERT INTO persist_gen VALUES (1, 4)`)
		w7GenColsExec(t, db, `ALTER TABLE persist_gen ADD COLUMN cube INT GENERATED ALWAYS AS (x * x * x) STORED NOT NULL`)

		_ = db.Close()
		_ = mgr.Close()
		_ = d.Close()
	}

	// Session 2: reopen and verify metadata, existing values, new inserts, updates, and 428C9 enforcement.
	{
		d, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open backend 2: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		db := tdbsql.OpenDB(mgr)
		defer func() {
			_ = db.Close()
			_ = mgr.Close()
			_ = d.Close()
		}()

		var sq, cube int64
		if err := db.QueryRowContext(ctx, `SELECT sq, cube FROM persist_gen WHERE id = 1`).Scan(&sq, &cube); err != nil {
			t.Fatalf("select id=1 after reopen: %v", err)
		}
		if sq != 16 || cube != 64 {
			t.Fatalf("id=1 after reopen got (%d, %d), want (16, 64)", sq, cube)
		}

		// Insert new row after reopen (positional).
		w7GenColsExec(t, db, `INSERT INTO persist_gen VALUES (2, 3, DEFAULT, DEFAULT)`)
		if err := db.QueryRowContext(ctx, `SELECT sq, cube FROM persist_gen WHERE id = 2`).Scan(&sq, &cube); err != nil {
			t.Fatalf("select id=2 after reopen: %v", err)
		}
		if sq != 9 || cube != 27 {
			t.Fatalf("id=2 after reopen got (%d, %d), want (9, 27)", sq, cube)
		}

		// Update row after reopen.
		w7GenColsExec(t, db, `UPDATE persist_gen SET x = 5 WHERE id = 1`)
		if err := db.QueryRowContext(ctx, `SELECT sq, cube FROM persist_gen WHERE id = 1`).Scan(&sq, &cube); err != nil {
			t.Fatalf("select id=1 after update: %v", err)
		}
		if sq != 25 || cube != 125 {
			t.Fatalf("id=1 after update got (%d, %d), want (25, 125)", sq, cube)
		}

		// Explicit write rejection still enforced after reopen.
		w7GenColsAssertSQLState(t, db, `INSERT INTO persist_gen VALUES (3, 2, 999, DEFAULT)`, "428C9", "cannot insert a non-DEFAULT value")
		w7GenColsAssertSQLState(t, db, `UPDATE persist_gen SET sq = 999 WHERE id = 1`, "428C9", "can only be updated to DEFAULT")
	}
}

func TestW7GenColsPartitionsFKEnumAndLikeRebind(t *testing.T) {
	db, _, cleanup := w7GenColsOpenNativeTxDB(t)
	defer cleanup()
	ctx := context.Background()

	// 1. Partitioned table inherits GeneratedExpr and recomputes on routed INSERT/UPDATE.
	w7GenColsExec(t, db, `
		CREATE TABLE part_gen (
			id INT NOT NULL,
			v INT NOT NULL,
			doubled INT GENERATED ALWAYS AS (v * 2) STORED NOT NULL
		) PARTITION BY RANGE (id) ENGINE = row
	`)
	w7GenColsExec(t, db, `CREATE TABLE part_gen_p1 PARTITION OF part_gen FOR VALUES FROM (0) TO (100)`)
	w7GenColsExec(t, db, `INSERT INTO part_gen (id, v) VALUES (10, 7)`)
	var got int64
	if err := db.QueryRowContext(ctx, `SELECT doubled FROM part_gen WHERE id = 10`).Scan(&got); err != nil {
		t.Fatalf("select part_gen after insert: %v", err)
	}
	if got != 14 {
		t.Fatalf("part_gen doubled after insert = %d, want 14", got)
	}
	w7GenColsExec(t, db, `UPDATE part_gen SET v = 12 WHERE id = 10`)
	if err := db.QueryRowContext(ctx, `SELECT doubled FROM part_gen WHERE id = 10`).Scan(&got); err != nil {
		t.Fatalf("select part_gen after update: %v", err)
	}
	if got != 24 {
		t.Fatalf("part_gen doubled after update = %d, want 24", got)
	}

	// 2. Foreign-key ON UPDATE CASCADE and ON DELETE SET NULL recompute child generated columns.
	w7GenColsExec(t, db, `CREATE TABLE fk_parent (id INT PRIMARY KEY) ENGINE = row`)
	w7GenColsExec(t, db, `
		CREATE TABLE fk_child (
			cid INT PRIMARY KEY,
			pid INT REFERENCES fk_parent(id) ON UPDATE CASCADE ON DELETE SET NULL,
			pid10 INT GENERATED ALWAYS AS (pid * 10) STORED
		) ENGINE = row
	`)
	w7GenColsExec(t, db, `INSERT INTO fk_parent (id) VALUES (2)`)
	w7GenColsExec(t, db, `INSERT INTO fk_child (cid, pid) VALUES (1, 2)`)
	w7GenColsExec(t, db, `UPDATE fk_parent SET id = 5 WHERE id = 2`)
	var pid10 stdsql.NullInt64
	if err := db.QueryRowContext(ctx, `SELECT pid10 FROM fk_child WHERE cid = 1`).Scan(&pid10); err != nil {
		t.Fatalf("select fk_child after cascade: %v", err)
	}
	if !pid10.Valid || pid10.Int64 != 50 {
		t.Fatalf("fk_child pid10 after ON UPDATE CASCADE = %v, want 50", pid10)
	}
	w7GenColsExec(t, db, `DELETE FROM fk_parent WHERE id = 5`)
	if err := db.QueryRowContext(ctx, `SELECT pid10 FROM fk_child WHERE cid = 1`).Scan(&pid10); err != nil {
		t.Fatalf("select fk_child after set null: %v", err)
	}
	if pid10.Valid {
		t.Fatalf("fk_child pid10 after ON DELETE SET NULL = %v, want NULL", pid10)
	}

	// 3. Generated ENUM column validated on UPDATE and ON CONFLICT DO UPDATE.
	w7GenColsExec(t, db, `CREATE TYPE w7_gen_mood AS ENUM ('low', 'high')`)
	w7GenColsExec(t, db, `
		CREATE TABLE enum_gen (
			id INT PRIMARY KEY,
			s TEXT NOT NULL,
			m w7_gen_mood GENERATED ALWAYS AS (s) STORED NOT NULL
		) ENGINE = row
	`)
	w7GenColsExec(t, db, `INSERT INTO enum_gen (id, s) VALUES (1, 'low')`)
	w7GenColsAssertErr(t, db, `UPDATE enum_gen SET s = 'invalid' WHERE id = 1`, "invalid input value for enum")
	w7GenColsAssertErr(t, db, `INSERT INTO enum_gen (id, s) VALUES (1, 'low') ON CONFLICT (id) DO UPDATE SET s = 'invalid'`, "invalid input value for enum")
	w7GenColsExec(t, db, `UPDATE enum_gen SET s = 'high' WHERE id = 1`)
	var mood string
	if err := db.QueryRowContext(ctx, `SELECT m FROM enum_gen WHERE id = 1`).Scan(&mood); err != nil {
		t.Fatalf("select enum_gen: %v", err)
	}
	if mood != "high" {
		t.Fatalf("enum_gen m = %q, want \"high\"", mood)
	}

	// 4. CREATE TABLE LIKE INCLUDING GENERATED rebinds table-qualified column references.
	w7GenColsExec(t, db, `
		CREATE TABLE like_qual_src (
			id INT PRIMARY KEY,
			a INT NOT NULL,
			g INT GENERATED ALWAYS AS (like_qual_src.a * 5) STORED NOT NULL
		) ENGINE = row
	`)
	w7GenColsExec(t, db, `CREATE TABLE like_qual_dst (LIKE like_qual_src INCLUDING GENERATED) ENGINE = row`)
	w7GenColsExec(t, db, `INSERT INTO like_qual_dst (id, a) VALUES (1, 6)`)
	if err := db.QueryRowContext(ctx, `SELECT g FROM like_qual_dst WHERE id = 1`).Scan(&got); err != nil {
		t.Fatalf("select like_qual_dst: %v", err)
	}
	if got != 30 {
		t.Fatalf("like_qual_dst g = %d, want 30", got)
	}

	// 5. FK ON UPDATE CASCADE that would change a child's generated PRIMARY KEY must fail closed.
	w7GenColsExec(t, db, `CREATE TABLE fk_pk_parent (id INT PRIMARY KEY) ENGINE = row`)
	w7GenColsExec(t, db, `
		CREATE TABLE fk_pk_child (
			pid INT NOT NULL REFERENCES fk_pk_parent(id) ON UPDATE CASCADE,
			cid INT GENERATED ALWAYS AS (pid * 10) STORED PRIMARY KEY
		) ENGINE = row
	`)
	w7GenColsExec(t, db, `INSERT INTO fk_pk_parent (id) VALUES (3)`)
	w7GenColsExec(t, db, `INSERT INTO fk_pk_child (pid) VALUES (3)`)
	if _, err := db.ExecContext(ctx, `UPDATE fk_pk_parent SET id = 4 WHERE id = 3`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("FK cascade changing generated PK: want ErrUnsupportedSQL, got %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT cid FROM fk_pk_child WHERE cid = 30`).Scan(&got); err != nil {
		t.Fatalf("select fk_pk_child after rejected cascade: %v", err)
	}
	if got != 30 {
		t.Fatalf("fk_pk_child cid = %d, want 30", got)
	}

	// 6. Generated column referencing an omitted nullable declared _id sees the auto-assigned _id.
	w7GenColsExec(t, db, `
		CREATE TABLE gen_auto_id (
			_id TEXT,
			tag TEXT GENERATED ALWAYS AS ('id:' || _id) STORED NOT NULL
		) ENGINE = row
	`)
	w7GenColsExec(t, db, `INSERT INTO gen_auto_id DEFAULT VALUES`)
	var autoID, tag string
	if err := db.QueryRowContext(ctx, `SELECT _id, tag FROM gen_auto_id`).Scan(&autoID, &tag); err != nil {
		t.Fatalf("select gen_auto_id: %v", err)
	}
	if autoID == "" || tag != "id:"+autoID {
		t.Fatalf("gen_auto_id got (_id=%q, tag=%q), want non-empty _id with tag=\"id:\"+_id", autoID, tag)
	}

	// 7. Partitioned table keyed on a generated column rejects cross-partition UPDATE via preflight.
	w7GenColsExec(t, db, `
		CREATE TABLE part_gen_key (
			v INT NOT NULL,
			k INT GENERATED ALWAYS AS (v * 2) STORED NOT NULL
		) PARTITION BY RANGE (k) ENGINE = row
	`)
	w7GenColsExec(t, db, `CREATE TABLE part_gen_key_p1 PARTITION OF part_gen_key FOR VALUES FROM (0) TO (100)`)
	w7GenColsExec(t, db, `CREATE TABLE part_gen_key_p2 PARTITION OF part_gen_key FOR VALUES FROM (100) TO (200)`)
	w7GenColsExec(t, db, `INSERT INTO part_gen_key (v) VALUES (10)`)
	if _, err := db.ExecContext(ctx, `UPDATE part_gen_key SET v = 60 WHERE v = 10`); err == nil {
		t.Fatalf("expected cross-partition update on generated partition key to fail closed, got nil")
	}
	if err := db.QueryRowContext(ctx, `SELECT k FROM part_gen_key WHERE v = 10`).Scan(&got); err != nil {
		t.Fatalf("select part_gen_key after rejected move: %v", err)
	}
	if got != 20 {
		t.Fatalf("part_gen_key k = %d, want 20", got)
	}

	// 8. VECTOR column is preserved (not converted to NULL) when evaluated in generated expressions.
	w7GenColsExec(t, db, `
		CREATE TABLE vec_gen (
			id INT PRIMARY KEY,
			v VECTOR,
			has_vec BOOL GENERATED ALWAYS AS (v IS NOT NULL) STORED NOT NULL
		) ENGINE = row
	`)
	w7GenColsExec(t, db, `INSERT INTO vec_gen (id, v) VALUES (1, ARRAY[1.0, 2.0])`)
	var hasVec bool
	if err := db.QueryRowContext(ctx, `SELECT has_vec FROM vec_gen WHERE id = 1`).Scan(&hasVec); err != nil {
		t.Fatalf("select vec_gen: %v", err)
	}
	if !hasVec {
		t.Fatalf("vec_gen has_vec = false, want true")
	}

	// 9. ALTER TABLE ADD COLUMN ... GENERATED with ENUM type validates backfilled rows before publishing.
	w7GenColsExec(t, db, `CREATE TABLE enum_backfill (id INT PRIMARY KEY, s TEXT NOT NULL) ENGINE = row`)
	w7GenColsExec(t, db, `INSERT INTO enum_backfill (id, s) VALUES (1, 'invalid')`)
	w7GenColsAssertErr(t, db, `ALTER TABLE enum_backfill ADD COLUMN m w7_gen_mood GENERATED ALWAYS AS (s) STORED`, "invalid input value for enum")

	// 10. JSON generated column copying another JSON column does not double-encode JSON.
	w7GenColsExec(t, db, `
		CREATE TABLE json_gen (
			id INT PRIMARY KEY,
			a JSON NOT NULL,
			b JSON GENERATED ALWAYS AS (a) STORED NOT NULL
		) ENGINE = row
	`)
	w7GenColsExec(t, db, `INSERT INTO json_gen (id, a) VALUES (1, '{"x":1}')`)
	var gotJSON, gotX string
	if err := db.QueryRowContext(ctx, `SELECT b, b->>'x' FROM json_gen WHERE id = 1`).Scan(&gotJSON, &gotX); err != nil {
		t.Fatalf("select json_gen: %v", err)
	}
	if gotJSON != `{"x":1}` || gotX != "1" {
		t.Fatalf("json_gen (b, b->>'x') = (%q, %q), want (%q, \"1\")", gotJSON, gotX, `{"x":1}`)
	}

	// 11. Domain-typed generated columns skip domain default on INSERT/ADD COLUMN and validate domain CHECKs.
	w7GenColsExec(t, db, `CREATE DOMAIN w7_gen_pos AS INT NOT NULL CHECK (VALUE > 0)`)
	w7GenColsExec(t, db, `
		CREATE TABLE dom_gen (
			id INT PRIMARY KEY,
			a INT NOT NULL,
			g w7_gen_pos GENERATED ALWAYS AS (a * 2) STORED
		) ENGINE = row
	`)
	w7GenColsExec(t, db, `INSERT INTO dom_gen (id, a) VALUES (1, 5)`)
	if err := db.QueryRowContext(ctx, `SELECT g FROM dom_gen WHERE id = 1`).Scan(&got); err != nil {
		t.Fatalf("select dom_gen: %v", err)
	}
	if got != 10 {
		t.Fatalf("dom_gen g = %d, want 10", got)
	}
	w7GenColsAssertErr(t, db, `INSERT INTO dom_gen (id, a) VALUES (2, -1)`, "violates")
	w7GenColsAssertErr(t, db, `ALTER TABLE dom_gen ADD COLUMN g2 w7_gen_pos GENERATED ALWAYS AS (a - 10) STORED`, "violates")

	// 12. Explicit DEFAULT on NOT NULL column with domain DEFAULT resolves the domain default.
	w7GenColsExec(t, db, `CREATE DOMAIN w7_gen_def7 AS INT DEFAULT 7 NOT NULL`)
	w7GenColsExec(t, db, `CREATE TABLE dom_def_tbl (id INT PRIMARY KEY, v w7_gen_def7) ENGINE = row`)
	w7GenColsExec(t, db, `INSERT INTO dom_def_tbl VALUES (1, DEFAULT)`)
	if err := db.QueryRowContext(ctx, `SELECT v FROM dom_def_tbl WHERE id = 1`).Scan(&got); err != nil {
		t.Fatalf("select dom_def_tbl: %v", err)
	}
	if got != 7 {
		t.Fatalf("dom_def_tbl v = %d, want 7", got)
	}

	// 13. Increment UPDATE on a domain column in a table with generated columns enforces domain CHECK.
	w7GenColsExec(t, db, `
		CREATE TABLE dom_inc_gen (
			id INT PRIMARY KEY,
			a w7_gen_pos,
			g INT GENERATED ALWAYS AS (a * 2) STORED NOT NULL
		) ENGINE = row
	`)
	w7GenColsExec(t, db, `INSERT INTO dom_inc_gen (id, a) VALUES (1, 2)`)
	w7GenColsAssertErr(t, db, `UPDATE dom_inc_gen SET a = a - 3 WHERE a > 0`, "violates")
	if err := db.QueryRowContext(ctx, `SELECT a FROM dom_inc_gen WHERE id = 1`).Scan(&got); err != nil {
		t.Fatalf("select dom_inc_gen: %v", err)
	}
	if got != 2 {
		t.Fatalf("dom_inc_gen a = %d, want 2", got)
	}

	// 14. FK ON UPDATE CASCADE recomputing a JSON generated column does not double-encode JSON.
	w7GenColsExec(t, db, `CREATE TABLE fk_json_parent (id INT PRIMARY KEY) ENGINE = row`)
	w7GenColsExec(t, db, `
		CREATE TABLE fk_json_child (
			cid INT PRIMARY KEY,
			pid INT REFERENCES fk_json_parent(id) ON UPDATE CASCADE,
			payload JSON NOT NULL,
			copy_json JSON GENERATED ALWAYS AS (payload) STORED NOT NULL
		) ENGINE = row
	`)
	w7GenColsExec(t, db, `INSERT INTO fk_json_parent (id) VALUES (1)`)
	w7GenColsExec(t, db, `INSERT INTO fk_json_child (cid, pid, payload) VALUES (1, 1, '{"k":42}')`)
	w7GenColsExec(t, db, `UPDATE fk_json_parent SET id = 2 WHERE id = 1`)
	var gotCopyJSON, gotK string
	if err := db.QueryRowContext(ctx, `SELECT copy_json, copy_json->>'k' FROM fk_json_child WHERE cid = 1`).Scan(&gotCopyJSON, &gotK); err != nil {
		t.Fatalf("select fk_json_child after cascade: %v", err)
	}
	if gotCopyJSON != `{"k":42}` || gotK != "42" {
		t.Fatalf("fk_json_child (copy_json, ->>'k') = (%q, %q), want (%q, \"42\")", gotCopyJSON, gotK, `{"k":42}`)
	}
}

func TestW7GenColsConcurrentAutocommitUpdates(t *testing.T) {
	db, _, cleanup := w7GenColsOpenRowDB(t)
	defer cleanup()
	ctx := context.Background()

	w7GenColsExec(t, db, `
		CREATE TABLE conc_gen (
			id INT PRIMARY KEY,
			a INT NOT NULL,
			b INT GENERATED ALWAYS AS (a * 2) STORED NOT NULL
		) ENGINE = row
	`)
	w7GenColsExec(t, db, `INSERT INTO conc_gen (id, a) VALUES (1, 0)`)

	const workers = 8
	const iters = 15
	var wg sync.WaitGroup
	errCh := make(chan error, workers*iters)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				if _, err := db.ExecContext(ctx, `UPDATE conc_gen SET a = a + 1 WHERE id = 1`); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent update error: %v", err)
	}

	var a, b int64
	if err := db.QueryRowContext(ctx, `SELECT a, b FROM conc_gen WHERE id = 1`).Scan(&a, &b); err != nil {
		t.Fatalf("select conc_gen: %v", err)
	}
	wantA := int64(workers * iters)
	if a != wantA || b != wantA*2 {
		t.Fatalf("conc_gen got (a=%d, b=%d), want (%d, %d)", a, b, wantA, wantA*2)
	}
}
