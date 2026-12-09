package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/snissn/compress/gzip"
	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func ingestFilesOpenSQLDB(t *testing.T, opts ...Option) (*stdsql.DB, *collections.CollectionManager) {
	t.Helper()
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend db: %v", err)
	}
	mgr := collections.NewCollectionManager(db)
	conn := NewConnector(mgr, opts...)
	sqlDB := stdsql.OpenDB(conn)
	t.Cleanup(func() {
		_ = sqlDB.Close()
		_ = conn.Close()
		_ = mgr.Close()
		_ = db.Close()
	})
	return sqlDB, mgr
}

func ingestFilesWriteGzipSQL(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write([]byte(content)); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func TestCopyFromFile_FailClosedAndRootTraversalSecurity(t *testing.T) {
	baseDir := t.TempDir()
	allowedDir := filepath.Join(baseDir, "allowed")
	outsideDir := filepath.Join(baseDir, "outside")
	if err := os.MkdirAll(allowedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(outsideDir, 0o755); err != nil {
		t.Fatal(err)
	}
	allowedFile := filepath.Join(allowedDir, "ok.ndjson")
	outsideFile := filepath.Join(outsideDir, "secret.ndjson")
	if err := os.WriteFile(allowedFile, []byte(`{"id":1,"name":"alice"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(outsideFile, []byte(`{"id":2,"name":"secret"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	escapeLink := filepath.Join(allowedDir, "escape.ndjson")
	if err := os.Symlink(outsideFile, escapeLink); err != nil {
		t.Skipf("symlink creation unavailable: %v", err)
	}

	// 1. Default Connector (fail-closed) MUST reject COPY FROM file.
	dbDisabled, _ := ingestFilesOpenSQLDB(t)
	if _, err := dbDisabled.Exec(`CREATE TABLE sec_tbl (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := dbDisabled.Exec(fmt.Sprintf(`COPY sec_tbl FROM '%s' (FORMAT ndjson)`, allowedFile)); !errors.Is(err, ErrCopyFromFileDisabled) {
		t.Fatalf("expected ErrCopyFromFileDisabled by default, got: %v", err)
	}

	// 2. Enabled with CopyFromRoots must allow files inside root and reject ../ and symlinks escaping root.
	dbRooted, _ := ingestFilesOpenSQLDB(t, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{allowedDir}))
	if _, err := dbRooted.Exec(`CREATE TABLE sec_tbl (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}

	// Allowed file succeeds.
	res, err := dbRooted.Exec(fmt.Sprintf(`COPY sec_tbl FROM '%s' (FORMAT ndjson)`, allowedFile))
	if err != nil {
		t.Fatalf("allowed COPY FROM failed: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("allowed COPY RowsAffected=%d, want 1", n)
	}

	// Literal ../ traversal (without filepath.Join cleaning) to existing outside file rejected.
	sep := string(filepath.Separator)
	traversalPath := allowedDir + sep + ".." + sep + "outside" + sep + "secret.ndjson"
	if _, err := dbRooted.Exec(fmt.Sprintf(`COPY sec_tbl FROM '%s' (FORMAT ndjson)`, traversalPath)); !errors.Is(err, ErrCopyFromPathDenied) {
		t.Fatalf("expected ErrCopyFromPathDenied for ../ traversal, got: %v", err)
	}

	// Literal ../ traversal to non-existent file outside root still rejected as ErrCopyFromPathDenied.
	missingTraversal := allowedDir + sep + ".." + sep + "outside" + sep + "does_not_exist.ndjson"
	if _, err := dbRooted.Exec(fmt.Sprintf(`COPY sec_tbl FROM '%s' (FORMAT ndjson)`, missingTraversal)); !errors.Is(err, ErrCopyFromPathDenied) {
		t.Fatalf("expected ErrCopyFromPathDenied for missing ../ traversal, got: %v", err)
	}

	// Literal ../ glob traversal outside root rejected.
	globTraversal := allowedDir + sep + ".." + sep + "outside" + sep + "*.ndjson"
	if _, err := dbRooted.Exec(fmt.Sprintf(`COPY sec_tbl FROM '%s' (FORMAT ndjson)`, globTraversal)); !errors.Is(err, ErrCopyFromPathDenied) {
		t.Fatalf("expected ErrCopyFromPathDenied for glob ../ traversal, got: %v", err)
	}

	// Symlink inside allowedDir pointing outside allowedDir rejected.
	if _, err := dbRooted.Exec(fmt.Sprintf(`COPY sec_tbl FROM '%s' (FORMAT ndjson)`, escapeLink)); !errors.Is(err, ErrCopyFromPathDenied) {
		t.Fatalf("expected ErrCopyFromPathDenied for symlink escape, got: %v", err)
	}
}

func TestCopyFromFile_GlobMultiFormatOnErrorAndWorkerParity(t *testing.T) {
	dataDir := t.TempDir()

	var gzBuf, ndBuf strings.Builder
	for i := 1; i <= 40; i++ {
		fmt.Fprintf(&gzBuf, `{"id":%d,"kind":"gz","score":%d}`+"\n", i, i*10)
	}
	gzBuf.WriteString("not-json-garbage\n")
	for i := 41; i <= 80; i++ {
		fmt.Fprintf(&ndBuf, `{"id":%d,"kind":"nd","score":%d}`+"\n", i, i*10)
	}
	ingestFilesWriteGzipSQL(t, filepath.Join(dataDir, "b1.json.gz"), gzBuf.String())
	if err := os.WriteFile(filepath.Join(dataDir, "b2.ndjson"), []byte(ndBuf.String()), 0o644); err != nil {
		t.Fatal(err)
	}

	var tsvBuf strings.Builder
	for i := 81; i <= 100; i++ {
		fmt.Fprintf(&tsvBuf, "%d\ttsv\t%d\n", i, i*10)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "b3.tsv"), []byte(tsvBuf.String()), 0o644); err != nil {
		t.Fatal(err)
	}

	runLoad := func(workers int) (int64, []string) {
		db, _ := ingestFilesOpenSQLDB(t, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{dataDir}))
		if _, err := db.Exec(`CREATE TABLE items (id INT PRIMARY KEY, kind TEXT, score INT)`); err != nil {
			t.Fatalf("create table: %v", err)
		}

		// ON_ERROR stop on b1.json.gz must fail.
		if _, err := db.Exec(fmt.Sprintf(`COPY items FROM '%s' (FORMAT json, ON_ERROR stop, WORKERS %d)`,
			filepath.Join(dataDir, "b1.json.gz"), workers)); err == nil {
			t.Fatalf("expected ON_ERROR stop failure for workers=%d", workers)
		}

		// Single multi-file glob COPY matching b1.json.gz + b2.ndjson + b3.tsv so Workers=4 runs concurrently.
		rAll, err := db.Exec(fmt.Sprintf(`COPY items FROM '%s' (ON_ERROR ignore, WORKERS %d, BATCH_SIZE 16)`,
			filepath.Join(dataDir, "b*"), workers))
		if err != nil {
			t.Fatalf("copy b* (w=%d): %v", workers, err)
		}
		nAll, _ := rAll.RowsAffected()

		var count int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&count); err != nil {
			t.Fatalf("count: %v", err)
		}
		if count != nAll || count != 100 {
			t.Fatalf("workers=%d count=%d (nAll=%d), want 100", workers, count, nAll)
		}

		rows, err := db.QueryContext(context.Background(), `SELECT id, kind, score FROM items ORDER BY id`)
		if err != nil {
			t.Fatalf("select: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var out []string
		for rows.Next() {
			var id, score int
			var kind string
			if err := rows.Scan(&id, &kind, &score); err != nil {
				t.Fatalf("scan: %v", err)
			}
			out = append(out, fmt.Sprintf("%d:%s:%d", id, kind, score))
		}
		return count, out
	}

	c1, rows1 := runLoad(1)
	c4, rows4 := runLoad(4)
	if c1 != c4 || len(rows1) != len(rows4) {
		t.Fatalf("count mismatch w1=%d w4=%d", c1, c4)
	}
	for i := range rows1 {
		if rows1[i] != rows4[i] {
			t.Fatalf("row %d mismatch: w1=%q w4=%q", i, rows1[i], rows4[i])
		}
	}
}

func TestCopyFromFile_RejectsCheckAndForeignKeyConstraints(t *testing.T) {
	dataDir := t.TempDir()
	ndPath := filepath.Join(dataDir, "rows.ndjson")
	if err := os.WriteFile(ndPath, []byte(`{"id":1,"score":-5,"parent_id":999}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	db, _ := ingestFilesOpenSQLDB(t, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{dataDir}))
	if _, err := db.Exec(`CREATE TABLE parents (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("create parents: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE checked_tbl (id INT PRIMARY KEY, score INT CHECK (score > 0))`); err != nil {
		t.Fatalf("create checked_tbl: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE fk_tbl (id INT PRIMARY KEY, parent_id INT REFERENCES parents(id))`); err != nil {
		t.Fatalf("create fk_tbl: %v", err)
	}

	// CHECK-constrained table must fail closed before ingesting any rows.
	if _, err := db.Exec(fmt.Sprintf(`COPY checked_tbl FROM '%s' (FORMAT ndjson)`, ndPath)); err == nil {
		t.Fatal("expected error for COPY FROM file on CHECK-constrained table, got nil")
	} else {
		var stErr *SQLStateError
		if !errors.As(err, &stErr) || stErr.Code != "0A000" {
			t.Fatalf("expected SQLSTATE 0A000 for CHECK table, got: %v", err)
		}
	}
	var checkedCount int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM checked_tbl`).Scan(&checkedCount); err != nil {
		t.Fatalf("count checked_tbl: %v", err)
	}
	if checkedCount != 0 {
		t.Fatalf("checked_tbl count=%d, want 0", checkedCount)
	}

	// FOREIGN KEY-constrained table must fail closed before ingesting any rows.
	if _, err := db.Exec(fmt.Sprintf(`COPY fk_tbl FROM '%s' (FORMAT ndjson)`, ndPath)); err == nil {
		t.Fatal("expected error for COPY FROM file on FOREIGN KEY-constrained table, got nil")
	} else {
		var stErr *SQLStateError
		if !errors.As(err, &stErr) || stErr.Code != "0A000" {
			t.Fatalf("expected SQLSTATE 0A000 for FK table, got: %v", err)
		}
	}
	var fkCount int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM fk_tbl`).Scan(&fkCount); err != nil {
		t.Fatalf("count fk_tbl: %v", err)
	}
	if fkCount != 0 {
		t.Fatalf("fk_tbl count=%d, want 0", fkCount)
	}
}

func TestCopyFromFile_RejectsPartitionedParentTable(t *testing.T) {
	dataDir := t.TempDir()
	ndPath := filepath.Join(dataDir, "part_rows.ndjson")
	if err := os.WriteFile(ndPath, []byte(`{"id":1,"bucket":10}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	db, _ := ingestFilesOpenSQLDB(t, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{dataDir}))
	if _, err := db.Exec(`CREATE TABLE part_events (id INT PRIMARY KEY, bucket INT) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("create partitioned parent: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE part_events_p1 PARTITION OF part_events FOR VALUES FROM (0) TO (100)`); err != nil {
		t.Fatalf("create partition child: %v", err)
	}

	if _, err := db.Exec(fmt.Sprintf(`COPY part_events FROM '%s' (FORMAT ndjson)`, ndPath)); err == nil {
		t.Fatal("expected error for COPY FROM file on partitioned parent table, got nil")
	} else {
		var stErr *SQLStateError
		if !errors.As(err, &stErr) || stErr.Code != "0A000" {
			t.Fatalf("expected SQLSTATE 0A000 for partitioned parent table, got: %v", err)
		}
	}

	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM part_events`).Scan(&cnt); err != nil {
		t.Fatalf("count part_events: %v", err)
	}
	if cnt != 0 {
		t.Fatalf("part_events count=%d, want 0", cnt)
	}
}

func TestCopyFromFile_ArrayEnumSerialAndBracketFilenames(t *testing.T) {
	dataDir := t.TempDir()
	bracketFile := filepath.Join(dataDir, "chunk[1].jsonl")
	if err := os.WriteFile(bracketFile, []byte(`{"id":10,"label":"loaded"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	db, _ := ingestFilesOpenSQLDB(t, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{dataDir}))

	// 1. Typed array column table rejected with SQLSTATE 0A000.
	if _, err := db.Exec(`CREATE TABLE arr_tbl (id INT PRIMARY KEY, tags TEXT[])`); err != nil {
		t.Fatalf("create arr_tbl: %v", err)
	}
	if _, err := db.Exec(fmt.Sprintf(`COPY arr_tbl FROM '%s' (FORMAT jsonl)`, filepath.Join(dataDir, "chunk*.jsonl"))); err == nil {
		t.Fatal("expected error for COPY FROM file on typed array table, got nil")
	} else {
		var stErr *SQLStateError
		if !errors.As(err, &stErr) || stErr.Code != "0A000" {
			t.Fatalf("expected SQLSTATE 0A000 for array table, got: %v", err)
		}
	}

	// 2. Enum column table rejected with SQLSTATE 0A000.
	if _, err := db.Exec(`CREATE TYPE status_enum AS ENUM ('open', 'closed')`); err != nil {
		t.Fatalf("create enum: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE enum_tbl (id INT PRIMARY KEY, st status_enum)`); err != nil {
		t.Fatalf("create enum_tbl: %v", err)
	}
	if _, err := db.Exec(fmt.Sprintf(`COPY enum_tbl FROM '%s' (FORMAT jsonl)`, filepath.Join(dataDir, "chunk*.jsonl"))); err == nil {
		t.Fatal("expected error for COPY FROM file on enum table, got nil")
	} else {
		var stErr *SQLStateError
		if !errors.As(err, &stErr) || stErr.Code != "0A000" {
			t.Fatalf("expected SQLSTATE 0A000 for enum table, got: %v", err)
		}
	}

	// 3. SERIAL table + filename containing brackets (`chunk[1].jsonl` matched by `chunk*.jsonl`):
	//    INSERT 1 -> COPY id=10 -> next INSERT must allocate id=11 (no collision!).
	if _, err := db.Exec(`CREATE TABLE ser_tbl (id SERIAL PRIMARY KEY, label TEXT)`); err != nil {
		t.Fatalf("create ser_tbl: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ser_tbl (label) VALUES ('first')`); err != nil {
		t.Fatalf("seed serial insert: %v", err)
	}
	res, err := db.Exec(fmt.Sprintf(`COPY ser_tbl FROM '%s' (FORMAT jsonl)`, filepath.Join(dataDir, "chunk*.jsonl")))
	if err != nil {
		t.Fatalf("COPY ser_tbl from chunk[1].jsonl: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("COPY ser_tbl RowsAffected=%d, want 1", n)
	}
	if _, err := db.Exec(`INSERT INTO ser_tbl (label) VALUES ('after_copy')`); err != nil {
		t.Fatalf("post-COPY SERIAL INSERT failed (counter not invalidated?): %v", err)
	}
	var maxID int64
	if err := db.QueryRow(`SELECT MAX(id) FROM ser_tbl`).Scan(&maxID); err != nil {
		t.Fatalf("select max(id): %v", err)
	}
	if maxID != 11 {
		t.Fatalf("post-COPY SERIAL MAX(id) = %d, want 11", maxID)
	}

	// 4. Filename containing an apostrophe (`O'Brien.jsonl`) escaped as `''` in SQL string literal.
	apostropheFile := filepath.Join(dataDir, "O'Brien.jsonl")
	if err := os.WriteFile(apostropheFile, []byte(`{"id":20,"label":"obrien"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	escapedSQLPath := strings.ReplaceAll(apostropheFile, "'", "''")
	resApos, err := db.Exec(fmt.Sprintf(`COPY ser_tbl FROM '%s' (FORMAT jsonl)`, escapedSQLPath))
	if err != nil {
		t.Fatalf("COPY ser_tbl from O'Brien.jsonl: %v", err)
	}
	if n, _ := resApos.RowsAffected(); n != 1 {
		t.Fatalf("COPY O'Brien.jsonl RowsAffected=%d, want 1", n)
	}

	// 5. Reserved internal SQL catalog collection rejected with SQLSTATE 42501.
	if _, err := db.Exec(`CREATE VIEW sample_v AS SELECT 1 AS x`); err != nil {
		t.Fatalf("create view: %v", err)
	}
	if _, err := db.Exec(fmt.Sprintf(`COPY "%s" FROM '%s' (FORMAT jsonl)`, reservedViewsCollection, escapedSQLPath)); err == nil {
		t.Fatal("expected error for COPY FROM file into reserved SQL catalog collection, got nil")
	} else {
		var stErr *SQLStateError
		if !errors.As(err, &stErr) || stErr.Code != "42501" {
			t.Fatalf("expected SQLSTATE 42501 for reserved catalog collection, got: %v", err)
		}
	}
}

func TestCopyFromFile_SearchPathMatViewAndTriggerGuards(t *testing.T) {
	dataDir := t.TempDir()
	ndPath := filepath.Join(dataDir, "rows.ndjson")
	if err := os.WriteFile(ndPath, []byte(`{"id":1,"name":"scoped"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	db, _ := ingestFilesOpenSQLDB(t, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{dataDir}))
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer func() { _ = conn.Close() }()

	// 1. search_path resolution: CREATE SCHEMA app; SET search_path TO app; COPY unqualified table resolves to app.t.
	if _, err := conn.ExecContext(ctx, `CREATE SCHEMA app`); err != nil {
		t.Fatalf("create schema app: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE app.scoped_tbl (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("create app.scoped_tbl: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `SET search_path TO app`); err != nil {
		t.Fatalf("set search_path: %v", err)
	}
	res, err := conn.ExecContext(ctx, fmt.Sprintf(`COPY scoped_tbl FROM '%s' (FORMAT ndjson)`, ndPath))
	if err != nil {
		t.Fatalf("COPY under search_path=app failed: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("COPY under search_path=app RowsAffected=%d, want 1", n)
	}
	var cnt int64
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM app.scoped_tbl`).Scan(&cnt); err != nil {
		t.Fatalf("count app.scoped_tbl: %v", err)
	}
	if cnt != 1 {
		t.Fatalf("app.scoped_tbl count=%d, want 1", cnt)
	}

	// Reset search_path back to public for matview & trigger tests.
	if _, err := conn.ExecContext(ctx, `SET search_path TO public`); err != nil {
		t.Fatalf("reset search_path: %v", err)
	}

	// 2. Materialized view must be rejected with SQLSTATE 0A000.
	if _, err := conn.ExecContext(ctx, `CREATE TABLE mv_src (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("create mv_src: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE MATERIALIZED VIEW mv_target AS SELECT id, name FROM mv_src`); err != nil {
		t.Fatalf("create matview: %v", err)
	}
	if _, err := conn.ExecContext(ctx, fmt.Sprintf(`COPY mv_target FROM '%s' (FORMAT ndjson)`, ndPath)); err == nil {
		t.Fatal("expected error for COPY FROM file into materialized view, got nil")
	} else {
		var stErr *SQLStateError
		if !errors.As(err, &stErr) || stErr.Code != "0A000" {
			t.Fatalf("expected SQLSTATE 0A000 for materialized view, got: %v", err)
		}
	}

	// 3. Table with INSERT trigger must be rejected with SQLSTATE 0A000.
	if _, err := conn.ExecContext(ctx, `CREATE TABLE trig_log (msg TEXT)`); err != nil {
		t.Fatalf("create trig_log: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE trig_tbl (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("create trig_tbl: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE FUNCTION log_ins() RETURNS TRIGGER LANGUAGE SQL AS $$ INSERT INTO trig_log (msg) VALUES ('ins') $$`); err != nil {
		t.Fatalf("create trigger function: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TRIGGER trg_after_ins AFTER INSERT ON trig_tbl FOR EACH STATEMENT EXECUTE FUNCTION log_ins()`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}
	if _, err := conn.ExecContext(ctx, fmt.Sprintf(`COPY trig_tbl FROM '%s' (FORMAT ndjson)`, ndPath)); err == nil {
		t.Fatal("expected error for COPY FROM file into trigger table, got nil")
	} else {
		var stErr *SQLStateError
		if !errors.As(err, &stErr) || stErr.Code != "0A000" {
			t.Fatalf("expected SQLSTATE 0A000 for trigger table, got: %v", err)
		}
	}

	// 4. Explicit column list with JSON/NDJSON/JSONL (explicit or auto-detected) must fail closed with 0A000.
	if _, err := conn.ExecContext(ctx, `CREATE TABLE collist_tbl (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("create collist_tbl: %v", err)
	}
	for _, stmt := range []string{
		fmt.Sprintf(`COPY collist_tbl (id) FROM '%s' (FORMAT json)`, ndPath),
		fmt.Sprintf(`COPY collist_tbl (id) FROM '%s' (FORMAT ndjson)`, ndPath),
		fmt.Sprintf(`COPY collist_tbl (id) FROM '%s'`, ndPath),
	} {
		if _, err := conn.ExecContext(ctx, stmt); err == nil {
			t.Fatalf("expected error for %q, got nil", stmt)
		} else {
			var stErr *SQLStateError
			if !errors.As(err, &stErr) || stErr.Code != "0A000" {
				t.Fatalf("expected SQLSTATE 0A000 for %q, got: %v", stmt, err)
			}
		}
	}

	// 5. Quoted identifier with escaped double-quotes (`"a""b"` -> `a"b`).
	if _, err := conn.ExecContext(ctx, `CREATE TABLE "a""b" (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("create quoted table: %v", err)
	}
	resQ, err := conn.ExecContext(ctx, fmt.Sprintf(`COPY "a""b" FROM '%s' (FORMAT ndjson)`, ndPath))
	if err != nil {
		t.Fatalf(`COPY "a""b" failed: %v`, err)
	}
	if n, _ := resQ.RowsAffected(); n != 1 {
		t.Fatalf(`COPY "a""b" RowsAffected=%d, want 1`, n)
	}
	var qCnt int64
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM "a""b"`).Scan(&qCnt); err != nil {
		t.Fatalf(`count "a""b": %v`, err)
	}
	if qCnt != 1 {
		t.Fatalf(`"a""b" count=%d, want 1`, qCnt)
	}
}

func TestCopyFromFile_SerialHighwaterPreservedOnCacheMissAndCancel(t *testing.T) {
	dataDir := t.TempDir()
	db, mgr := ingestFilesOpenSQLDB(t, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{dataDir}))

	if _, err := db.Exec(`CREATE TABLE ser_hw (id SERIAL PRIMARY KEY, label TEXT)`); err != nil {
		t.Fatalf("create ser_hw: %v", err)
	}
	// Seed persisted SERIAL highwater at 10 via normal INSERT + explicit highwater persistence.
	if _, err := db.Exec(`INSERT INTO ser_hw (label) VALUES ('init')`); err != nil {
		t.Fatalf("seed insert: %v", err)
	}
	if err := savePersistedSerialValue(mgr, "ser_hw", "id", 10); err != nil {
		t.Fatalf("savePersistedSerialValue: %v", err)
	}
	// Evict in-memory cache entry to simulate a cold cache miss after restart.
	key := serialSeqKey{dbID: mgr.BackendIdentity(), table: "ser_hw", column: "id"}
	serialSeqMu.Lock()
	delete(serialSeqMap, key)
	serialSeqMu.Unlock()

	// COPY a smaller ID (id=3) on a cache miss: persisted highwater (10) MUST be preserved!
	smallPath := filepath.Join(dataDir, "small.ndjson")
	if err := os.WriteFile(smallPath, []byte(`{"id":3,"label":"small"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(fmt.Sprintf(`COPY ser_hw FROM '%s' (FORMAT ndjson)`, smallPath)); err != nil {
		t.Fatalf("COPY smaller id: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ser_hw (label) VALUES ('after_small')`); err != nil {
		t.Fatalf("insert after small COPY: %v", err)
	}
	var maxID int64
	if err := db.QueryRow(`SELECT MAX(id) FROM ser_hw`).Scan(&maxID); err != nil {
		t.Fatalf("select max(id): %v", err)
	}
	if maxID != 11 {
		t.Fatalf("after cache-miss small COPY, MAX(id) = %d, want 11 (persisted highwater 10 preserved)", maxID)
	}

	// Cancelled ctx during SERIAL reconciliation must still advance highwater past committed id=25.
	col, err := mgr.OpenCollection("ser_hw")
	if err != nil {
		t.Fatalf("OpenCollection(ser_hw): %v", err)
	}
	bigPath := filepath.Join(dataDir, "big.ndjson")
	if err := os.WriteFile(bigPath, []byte(`{"id":25,"label":"big"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := col.IngestFiles(context.Background(), []string{bigPath}, collections.IngestFilesOptions{Format: collections.IngestFilesFormatNDJSON, Workers: 1}); err != nil {
		t.Fatalf("direct IngestFiles(id=25): %v", err)
	}
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	reconcileCopySerialHighwater(canceledCtx, mgr, col, "ser_hw", col.Meta().Options.RowSchema)
	if _, err := db.Exec(`INSERT INTO ser_hw (label) VALUES ('after_cancel_reconcile')`); err != nil {
		t.Fatalf("insert after canceled-ctx reconcile: %v", err)
	}
	if err := db.QueryRow(`SELECT MAX(id) FROM ser_hw`).Scan(&maxID); err != nil {
		t.Fatalf("select max(id) after cancel reconcile: %v", err)
	}
	if maxID != 26 {
		t.Fatalf("after canceled-ctx reconcile, MAX(id) = %d, want 26", maxID)
	}
}
