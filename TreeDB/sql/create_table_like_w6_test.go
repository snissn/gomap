package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func createTableLikeExec(t *testing.T, db *stdsql.DB, q string, args ...any) {
	t.Helper()
	if _, err := db.Exec(q, args...); err != nil {
		t.Fatalf("exec %q: %v", q, err)
	}
}

func createTableLikeExecConn(t *testing.T, ctx context.Context, conn *stdsql.Conn, q string, args ...any) {
	t.Helper()
	if _, err := conn.ExecContext(ctx, q, args...); err != nil {
		t.Fatalf("conn exec %q: %v", q, err)
	}
}

func createTableLikeExecTx(t *testing.T, tx *stdsql.Tx, q string, args ...any) {
	t.Helper()
	if _, err := tx.Exec(q, args...); err != nil {
		t.Fatalf("tx exec %q: %v", q, err)
	}
}

func createTableLikeMeta(t *testing.T, mgr *collections.CollectionManager, name string) collections.CollectionMeta {
	t.Helper()
	col, err := mgr.OpenCollection(name)
	if err != nil {
		t.Fatalf("OpenCollection(%q): %v", name, err)
	}
	return col.Meta()
}

func TestCreateTableEmptyColumnListW6(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	createTableLikeExec(t, db, `CREATE TABLE empty_t ()`)
	createTableLikeExec(t, db, `CREATE TABLE IF NOT EXISTS empty_t ()`)
	createTableLikeExec(t, db, `CREATE TABLE empty_row () ENGINE = row`)
	createTableLikeExec(t, db, `ALTER TABLE empty_row ADD COLUMN a INT`)
	if _, err := db.Exec(`INSERT INTO empty_row (a) VALUES ('not-an-int')`); err == nil {
		t.Fatalf("expected INT type error on empty_row after ALTER TABLE ADD COLUMN a INT")
	}
	createTableLikeExec(t, db, `INSERT INTO empty_row (a) VALUES (42)`)
	var gotRowA int
	if err := db.QueryRow(`SELECT a FROM empty_row`).Scan(&gotRowA); err != nil {
		t.Fatalf("SELECT a FROM empty_row: %v", err)
	}
	if gotRowA != 42 {
		t.Fatalf("empty_row.a = %d, want 42", gotRowA)
	}
	createTableLikeExec(t, db, `CREATE TABLE empty_doc () ENGINE = document`)

	// Zero-column table should exist, expose 0 columns on SELECT *, and reject unknown columns on INSERT.
	rows, err := db.Query(`SELECT * FROM empty_t`)
	if err != nil {
		t.Fatalf("SELECT * FROM empty_t: %v", err)
	}
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("empty_t Columns(): %v", err)
	}
	if len(cols) != 0 {
		t.Fatalf("empty_t SELECT * columns = %v, want 0 columns", cols)
	}
	if rows.Next() {
		t.Fatalf("expected 0 rows from empty_t")
	}
	_ = rows.Close()

	// Qualified star on a zero-column table must also return 0 columns (not _id, _doc).
	qrows, err := db.Query(`SELECT empty_t.* FROM empty_t`)
	if err != nil {
		t.Fatalf("SELECT empty_t.* FROM empty_t: %v", err)
	}
	qcols, err := qrows.Columns()
	if err != nil {
		t.Fatalf("empty_t.* Columns(): %v", err)
	}
	if len(qcols) != 0 {
		t.Fatalf("SELECT empty_t.* columns = %v, want 0 columns", qcols)
	}
	_ = qrows.Close()

	if _, err := db.Exec(`INSERT INTO empty_t (foo) VALUES (123)`); err == nil || !strings.Contains(err.Error(), `does not exist`) {
		t.Fatalf("INSERT INTO empty_t (foo): want unknown column error, got %v", err)
	}

	// LIKE an empty-column table should also produce an explicit zero-column table, or
	// accept additional columns cleanly.
	createTableLikeExec(t, db, `CREATE TABLE like_empty (LIKE empty_t)`)
	if _, err := db.Exec(`INSERT INTO like_empty (foo) VALUES (1)`); err == nil || !strings.Contains(err.Error(), `does not exist`) {
		t.Fatalf("INSERT INTO like_empty (foo): want unknown column error, got %v", err)
	}
	createTableLikeExec(t, db, `CREATE TABLE like_empty_plus (LIKE empty_t, a INT NOT NULL)`)
	createTableLikeExec(t, db, `INSERT INTO like_empty_plus (a) VALUES (7)`)
	var got int
	if err := db.QueryRow(`SELECT a FROM like_empty_plus`).Scan(&got); err != nil {
		t.Fatalf("SELECT a FROM like_empty_plus: %v", err)
	}
	if got != 7 {
		t.Fatalf("got %d, want 7", got)
	}
}

func TestCreateUnloggedAndTempTableW6(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()
	// Force connection close on Conn.Close() so we can deterministically verify
	// connection-scoped temp table cleanup instead of returning the conn to the pool.
	db.SetMaxIdleConns(0)

	// Parse-level check for Unlogged / Temporary flags.
	parsed, err := tdbsql.Parse(`CREATE UNLOGGED TABLE u_parse (id INT PRIMARY KEY)`)
	if err != nil {
		t.Fatalf("Parse UNLOGGED: %v", err)
	}
	cs, ok := parsed.(*tdbsql.CreateTableStmt)
	if !ok || !cs.Unlogged || cs.Temporary {
		t.Fatalf("unexpected parsed stmt: %#v", parsed)
	}

	// ExecCreateTable works directly for UNLOGGED tables.
	if err := tdbsql.ExecCreateTable(context.Background(), mgr, cs); err != nil {
		t.Fatalf("ExecCreateTable UNLOGGED: %v", err)
	}

	createTableLikeExec(t, db, `CREATE UNLOGGED TABLE u_tbl (id INT PRIMARY KEY, name TEXT NOT NULL)`)
	createTableLikeExec(t, db, `CREATE UNLOGGED TABLE IF NOT EXISTS u_tbl (id INT)`)
	createTableLikeExec(t, db, `CREATE UNLOGGED TABLE u_empty ()`)
	createTableLikeExec(t, db, `INSERT INTO u_tbl (id, name) VALUES (1, 'alpha')`)
	createTableLikeExec(t, db, `CREATE UNLOGGED TABLE u_ctas AS SELECT id, name FROM u_tbl`)
	createTableLikeExec(t, db, `CREATE UNLOGGED TABLE u_like (LIKE u_tbl INCLUDING ALL)`)

	var gotName string
	if err := db.QueryRow(`SELECT name FROM u_ctas WHERE id = 1`).Scan(&gotName); err != nil {
		t.Fatalf("SELECT u_ctas: %v", err)
	}
	if gotName != "alpha" {
		t.Fatalf("u_ctas name = %q, want %q", gotName, "alpha")
	}

	// Session-scoped TEMP / TEMPORARY / LOCAL TEMP / LOCAL TEMPORARY tables.
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	createTableLikeExecConn(t, ctx, conn, `CREATE TEMP TABLE tmp_empty ()`)
	createTableLikeExecConn(t, ctx, conn, `CREATE TEMPORARY TABLE tmp_like (LIKE u_tbl)`)
	createTableLikeExecConn(t, ctx, conn, `CREATE LOCAL TEMP TABLE local_tmp_t (id INT PRIMARY KEY)`)
	createTableLikeExecConn(t, ctx, conn, `CREATE LOCAL TEMPORARY TABLE local_temporary_t ()`)
	createTableLikeExecConn(t, ctx, conn, `INSERT INTO tmp_like (id, name) VALUES (2, 'beta')`)

	if err := conn.Close(); err != nil {
		t.Fatalf("conn.Close: %v", err)
	}

	// Temp tables must be cleaned up after session close, while UNLOGGED persists.
	for _, tmpName := range []string{"tmp_empty", "tmp_like", "local_tmp_t", "local_temporary_t"} {
		if _, err := mgr.OpenCollection(tmpName); !errors.Is(err, collections.ErrCollectionNotFound) {
			t.Fatalf("expected %s to be dropped on session close, got err=%v", tmpName, err)
		}
	}
	if _, err := mgr.OpenCollection("u_tbl"); err != nil {
		t.Fatalf("expected UNLOGGED table u_tbl to persist after session close, got err=%v", err)
	}
}

func TestCreateTableLikeOptionsW6(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	createTableLikeExec(t, db, `CREATE TABLE src_items (
		id SERIAL PRIMARY KEY,
		code TEXT NOT NULL,
		qty INT NOT NULL CHECK (qty > 0),
		note TEXT
	) ENGINE = row`)
	createTableLikeExec(t, db, `CREATE UNIQUE INDEX idx_src_items_code ON src_items (code)`)
	createTableLikeExec(t, db, `CREATE INDEX idx_src_items_qty ON src_items (qty)`)

	// 1. Default LIKE: copies column names, types, and NOT NULL, but NOT PK,
	// AutoIncrement (DEFAULTS), CHECK constraints, or secondary indexes.
	createTableLikeExec(t, db, `CREATE TABLE dst_plain (LIKE src_items) ENGINE = row`)
	plainMeta := createTableLikeMeta(t, mgr, "dst_plain")
	if plainMeta.Options.RowSchema == nil || len(plainMeta.Options.RowSchema.Columns) != 4 {
		t.Fatalf("dst_plain schema mismatch: %#v", plainMeta.Options.RowSchema)
	}
	if plainMeta.Options.RowSchema.Columns[0].PrimaryKey {
		t.Fatalf("dst_plain should not copy PRIMARY KEY without INCLUDING INDEXES")
	}
	if plainMeta.Options.RowSchema.Columns[0].AutoIncrement {
		t.Fatalf("dst_plain should not copy AutoIncrement without INCLUDING DEFAULTS")
	}
	if plainMeta.Options.RowSchema.Columns[0].Nullable || plainMeta.Options.RowSchema.Columns[1].Nullable {
		t.Fatalf("dst_plain must preserve NOT NULL constraints")
	}
	if !plainMeta.Options.RowSchema.Columns[3].Nullable {
		t.Fatalf("dst_plain must preserve nullable column note")
	}
	if len(plainMeta.Options.RowSchema.CheckConstraints) != 0 {
		t.Fatalf("dst_plain should not copy CHECK constraints without INCLUDING CONSTRAINTS")
	}
	if len(plainMeta.Indexes) != 0 {
		t.Fatalf("dst_plain should not copy indexes without INCLUDING INDEXES, got %d", len(plainMeta.Indexes))
	}
	// NOT NULL is enforced on dst_plain.
	if _, err := db.Exec(`INSERT INTO dst_plain (id, code, qty) VALUES (1, NULL, 5)`); err == nil {
		t.Fatalf("expected NOT NULL failure on dst_plain.code")
	}
	// CHECK is NOT enforced on dst_plain (qty <= 0 allowed).
	createTableLikeExec(t, db, `INSERT INTO dst_plain (id, code, qty) VALUES (1, 'dup', -5)`)
	// UNIQUE index is NOT enforced on dst_plain.
	createTableLikeExec(t, db, `INSERT INTO dst_plain (id, code, qty) VALUES (2, 'dup', -10)`)

	// 2. INCLUDING DEFAULTS: copies AutoIncrement (SERIAL) only.
	createTableLikeExec(t, db, `CREATE TABLE dst_defaults (LIKE src_items INCLUDING DEFAULTS) ENGINE = row`)
	defMeta := createTableLikeMeta(t, mgr, "dst_defaults")
	if !defMeta.Options.RowSchema.Columns[0].AutoIncrement {
		t.Fatalf("dst_defaults should copy AutoIncrement")
	}
	if defMeta.Options.RowSchema.Columns[0].PrimaryKey {
		t.Fatalf("dst_defaults should not copy PrimaryKey")
	}

	// 3. INCLUDING CONSTRAINTS: copies CHECK constraints and enforces them.
	createTableLikeExec(t, db, `CREATE TABLE dst_checks (LIKE src_items INCLUDING CONSTRAINTS) ENGINE = row`)
	chkMeta := createTableLikeMeta(t, mgr, "dst_checks")
	if len(chkMeta.Options.RowSchema.CheckConstraints) != 1 {
		t.Fatalf("dst_checks check count = %d, want 1", len(chkMeta.Options.RowSchema.CheckConstraints))
	}
	if _, err := db.Exec(`INSERT INTO dst_checks (id, code, qty) VALUES (1, 'a', 0)`); err == nil {
		t.Fatalf("expected CHECK (qty > 0) failure on dst_checks")
	}
	createTableLikeExec(t, db, `INSERT INTO dst_checks (id, code, qty) VALUES (1, 'a', 3)`)

	// 4. INCLUDING INDEXES: copies PRIMARY KEY and secondary indexes with distinct names.
	createTableLikeExec(t, db, `CREATE TABLE dst_indexes (LIKE src_items INCLUDING INDEXES) ENGINE = row`)
	idxMeta := createTableLikeMeta(t, mgr, "dst_indexes")
	if !idxMeta.Options.RowSchema.Columns[0].PrimaryKey {
		t.Fatalf("dst_indexes should copy PRIMARY KEY")
	}
	if len(idxMeta.Indexes) != 2 {
		t.Fatalf("dst_indexes index count = %d, want 2", len(idxMeta.Indexes))
	}
	for _, idx := range idxMeta.Indexes {
		if idx.Name == "idx_src_items_code" || idx.Name == "idx_src_items_qty" {
			t.Fatalf("dst_indexes reused source index name %q", idx.Name)
		}
	}
	createTableLikeExec(t, db, `INSERT INTO dst_indexes (id, code, qty) VALUES (1, 'uniq1', 10)`)
	if _, err := db.Exec(`INSERT INTO dst_indexes (id, code, qty) VALUES (2, 'uniq1', 20)`); err == nil {
		t.Fatalf("expected UNIQUE index violation on dst_indexes.code")
	}

	// 5. INCLUDING ALL and later EXCLUDING override ordering.
	createTableLikeExec(t, db, `CREATE TABLE dst_all (LIKE src_items INCLUDING ALL) ENGINE = row`)
	allMeta := createTableLikeMeta(t, mgr, "dst_all")
	if !allMeta.Options.RowSchema.Columns[0].PrimaryKey ||
		!allMeta.Options.RowSchema.Columns[0].AutoIncrement ||
		len(allMeta.Options.RowSchema.CheckConstraints) != 1 ||
		len(allMeta.Indexes) != 2 {
		t.Fatalf("dst_all did not copy all metadata: schema=%#v indexes=%d", allMeta.Options.RowSchema, len(allMeta.Indexes))
	}

	createTableLikeExec(t, db, `CREATE TABLE dst_all_no_idx (LIKE src_items INCLUDING ALL EXCLUDING INDEXES) ENGINE = row`)
	noIdxMeta := createTableLikeMeta(t, mgr, "dst_all_no_idx")
	if noIdxMeta.Options.RowSchema.Columns[0].PrimaryKey || len(noIdxMeta.Indexes) != 0 {
		t.Fatalf("dst_all_no_idx should exclude PK and indexes")
	}
	if !noIdxMeta.Options.RowSchema.Columns[0].AutoIncrement || len(noIdxMeta.Options.RowSchema.CheckConstraints) != 1 {
		t.Fatalf("dst_all_no_idx should retain defaults and check constraints")
	}

	// Metadata-only no-op options (COMMENTS, COMPRESSION, STATISTICS, STORAGE) and EXCLUDING GENERATED/IDENTITY.
	createTableLikeExec(t, db, `CREATE TABLE dst_noop_opts (LIKE src_items INCLUDING COMMENTS INCLUDING COMPRESSION INCLUDING STATISTICS INCLUDING STORAGE EXCLUDING GENERATED EXCLUDING IDENTITY) ENGINE = row`)
}

func TestCreateTableLikeCompositionAndTxW6(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	createTableLikeExec(t, db, `CREATE TABLE like_a (x INT NOT NULL, y TEXT) ENGINE = row`)
	createTableLikeExec(t, db, `CREATE TABLE like_b (z BOOLEAN) ENGINE = row`)

	// Mix extra columns before, between, and after LIKE clauses, plus schema-qualified
	// public.like_a and a table-level PRIMARY KEY referencing a LIKE-copied column.
	createTableLikeExec(t, db, `CREATE TABLE like_combo (
		head INT,
		LIKE public.like_a,
		mid TEXT,
		LIKE like_b,
		tail DOUBLE PRECISION,
		PRIMARY KEY (x)
	) ENGINE = row`)
	comboMeta := createTableLikeMeta(t, mgr, "like_combo")
	wantCols := []string{"head", "x", "y", "mid", "z", "tail"}
	if comboMeta.Options.RowSchema == nil || len(comboMeta.Options.RowSchema.Columns) != len(wantCols) {
		t.Fatalf("like_combo columns = %#v, want %v", comboMeta.Options.RowSchema, wantCols)
	}
	for i, want := range wantCols {
		if got := comboMeta.Options.RowSchema.Columns[i].Name; got != want {
			t.Fatalf("like_combo col[%d] = %q, want %q", i, got, want)
		}
	}
	if !comboMeta.Options.RowSchema.Columns[1].PrimaryKey {
		t.Fatalf("expected x to be PRIMARY KEY on like_combo")
	}

	// Parse-cache safety: re-executing the exact same statement text after DROP TABLE.
	const cachedSQL = `CREATE TABLE like_cached (LIKE like_a, PRIMARY KEY (x)) ENGINE = row`
	createTableLikeExec(t, db, cachedSQL)
	createTableLikeExec(t, db, `DROP TABLE like_cached`)
	createTableLikeExec(t, db, cachedSQL)

	// Qualified CHECK references on source (src.v) must be rebound for dst without
	// altering string literals containing the same text.
	createTableLikeExec(t, db, `CREATE TABLE chk_qual_src (
		v INT CHECK (chk_qual_src.v > 0),
		note TEXT CHECK (chk_qual_src.note <> 'chk_qual_src.v')
	) ENGINE = row`)
	createTableLikeExec(t, db, `CREATE TABLE chk_qual_dst (LIKE chk_qual_src INCLUDING ALL) ENGINE = row`)
	if _, err := db.Exec(`INSERT INTO chk_qual_dst (v, note) VALUES (0, 'ok')`); err == nil {
		t.Fatalf("expected rebound CHECK (v > 0) failure on chk_qual_dst")
	}
	if _, err := db.Exec(`INSERT INTO chk_qual_dst (v, note) VALUES (1, 'chk_qual_src.v')`); err == nil {
		t.Fatalf("expected rebound CHECK preserving string literal 'chk_qual_src.v' to reject match")
	}
	createTableLikeExec(t, db, `INSERT INTO chk_qual_dst (v, note) VALUES (1, 'ok')`)

	// Transactional CREATE TABLE ... (LIKE ... INCLUDING INDEXES) must avoid colliding
	// with index names staged earlier in the same transaction on another table.
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("db.Begin: %v", err)
	}
	createTableLikeExecTx(t, tx, `CREATE TABLE tx_other (a INT) ENGINE = row`)
	createTableLikeExecTx(t, tx, `CREATE INDEX tx_idx_dst_a_idx ON tx_other (a)`)
	createTableLikeExecTx(t, tx, `CREATE TABLE tx_src (id INT PRIMARY KEY, a INT, v INT CHECK (v >= 0)) ENGINE = row`)
	createTableLikeExecTx(t, tx, `CREATE INDEX idx_tx_src_a ON tx_src (a)`)
	createTableLikeExecTx(t, tx, `CREATE TABLE tx_idx_dst (LIKE tx_src INCLUDING ALL) ENGINE = row`)
	createTableLikeExecTx(t, tx, `INSERT INTO tx_idx_dst (id, a, v) VALUES (1, 10, 42)`)
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx.Commit: %v", err)
	}
	var gotV int
	if err := db.QueryRow(`SELECT v FROM tx_idx_dst WHERE id = 1`).Scan(&gotV); err != nil {
		t.Fatalf("SELECT tx_idx_dst: %v", err)
	}
	if gotV != 42 {
		t.Fatalf("tx_idx_dst.v = %d, want 42", gotV)
	}
	txDstMeta := createTableLikeMeta(t, mgr, "tx_idx_dst")
	if len(txDstMeta.Indexes) != 1 || txDstMeta.Indexes[0].Name == "tx_idx_dst_a_idx" {
		t.Fatalf("tx_idx_dst copied index collided with staged index name: %#v", txDstMeta.Indexes)
	}
	createTableLikeExec(t, db, `DROP INDEX tx_idx_dst_a_idx`)

	// IF NOT EXISTS must be a no-op when dst already exists even if the LIKE source was dropped
	// (both autocommit and inside a transaction).
	createTableLikeExec(t, db, `CREATE TABLE ine_src (id INT PRIMARY KEY) ENGINE = row`)
	createTableLikeExec(t, db, `CREATE TABLE ine_dst (LIKE ine_src) ENGINE = row`)
	createTableLikeExec(t, db, `DROP TABLE ine_src`)
	createTableLikeExec(t, db, `CREATE TABLE IF NOT EXISTS ine_dst (LIKE ine_src) ENGINE = row`)

	txINE, err := db.Begin()
	if err != nil {
		t.Fatalf("db.Begin ine: %v", err)
	}
	createTableLikeExecTx(t, txINE, `CREATE TABLE IF NOT EXISTS ine_dst (LIKE ine_src) ENGINE = row`)
	if err := txINE.Commit(); err != nil {
		t.Fatalf("txINE.Commit: %v", err)
	}
}

func TestCreateTableLikeColumnEngineDeclaredOrderW6(t *testing.T) {
	mgr, cleanup := openCommandWALTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	createTableLikeExec(t, db, `CREATE TABLE col_ord_src (a INT, b INT) ENGINE = column WITH (columns = (b, a))`)
	createTableLikeExec(t, db, `CREATE TABLE col_ord_dst (LIKE col_ord_src)`)
	createTableLikeExec(t, db, `INSERT INTO col_ord_dst VALUES (10, 20)`)

	var a, b int
	if err := db.QueryRow(`SELECT a, b FROM col_ord_dst`).Scan(&a, &b); err != nil {
		t.Fatalf("SELECT a, b FROM col_ord_dst: %v", err)
	}
	if a != 10 || b != 20 {
		t.Fatalf("col_ord_dst got (a=%d, b=%d), want (10, 20)", a, b)
	}
}

func TestCreateTableLikeFailClosedW6(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	createTableLikeExec(t, db, `CREATE TABLE fc_src (id INT PRIMARY KEY, v TEXT)`)
	createTableLikeExec(t, db, `CREATE TABLE fc_doc_src (s TEXT) ENGINE = document`)
	createTableLikeExec(t, db, `CREATE VIEW fc_view AS SELECT id, v FROM fc_src`)

	// Missing source relation -> ErrCollectionNotFound + PG message.
	if _, err := db.Exec(`CREATE TABLE fc_missing (LIKE no_such_table)`); !errors.Is(err, collections.ErrCollectionNotFound) {
		t.Fatalf("LIKE missing table: want ErrCollectionNotFound, got %v", err)
	} else if !strings.Contains(err.Error(), `relation "no_such_table" does not exist`) {
		t.Fatalf("LIKE missing table: unexpected error text %q", err.Error())
	}

	// Unsupported variants must fail closed with ErrUnsupportedSQL.
	unsupported := []string{
		`CREATE TABLE fc_v (LIKE fc_view)`,
		`CREATE TABLE fc_doc_like (LIKE fc_doc_src)`,
		`CREATE TABLE fc_gen (LIKE fc_src INCLUDING GENERATED)`,
		`CREATE TABLE fc_ident (LIKE fc_src INCLUDING IDENTITY)`,
		`CREATE GLOBAL TEMP TABLE fc_global (id INT)`,
	}
	for _, q := range unsupported {
		if _, err := db.Exec(q); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Errorf("%s: want ErrUnsupportedSQL, got %v", q, err)
		}
	}

	// Syntax errors must return ErrSyntax.
	syntaxErrs := []string{
		`CREATE TABLE fc_bad_opt (LIKE fc_src INCLUDING BOGUS)`,
		`CREATE TABLE fc_eof_opt (LIKE fc_src INCLUDING)`,
		`CREATE TABLE fc_empty_as () AS SELECT 1 AS a`,
		`CREATE TABLE fc_like_as (LIKE fc_src) AS SELECT 1 AS a`,
		`CREATE TABLE fc_bad_pk (LIKE fc_src, PRIMARY KEY (missing_col))`,
		`CREATE UNLOGGED VIEW fc_uv AS SELECT 1`,
		`CREATE UNLOGGED INDEX fc_ui ON fc_src (id)`,
		`CREATE LOCAL TABLE fc_local (id INT)`,
	}
	for _, q := range syntaxErrs {
		if _, err := db.Exec(q); !errors.Is(err, tdbsql.ErrSyntax) {
			t.Errorf("%s: want ErrSyntax, got %v", q, err)
		}
	}

	// Duplicate column between LIKE and explicit column must fail.
	if _, err := db.Exec(`CREATE TABLE fc_dup (LIKE fc_src, id INT)`); err == nil || !strings.Contains(err.Error(), "duplicate column") {
		t.Fatalf("LIKE duplicate column: want duplicate column error, got %v", err)
	}

	// Multiple PRIMARY KEYs (LIKE INCLUDING INDEXES + explicit PRIMARY KEY) must fail.
	if _, err := db.Exec(`CREATE TABLE fc_dup_pk (LIKE fc_src INCLUDING INDEXES, PRIMARY KEY (id))`); err == nil || !strings.Contains(err.Error(), "multiple PRIMARY KEY") {
		t.Fatalf("LIKE duplicate PK: want multiple PRIMARY KEY error, got %v", err)
	}
}
