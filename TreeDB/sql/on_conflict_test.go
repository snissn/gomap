package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func openOnConflictTestDB(t *testing.T) *stdsql.DB {
	t.Helper()
	db, err := stdsql.Open("treedb", t.TempDir())
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestSQL_OnConflictDoNothingAndDoUpdate_JSON(t *testing.T) {
	ctx := context.Background()
	db := openOnConflictTestDB(t)

	if _, err := db.ExecContext(ctx, `CREATE TABLE items WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_items_code ON items (code)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX: %v", err)
	}

	// Initial insert + DO NOTHING skips duplicate and inserts new row.
	res, err := db.ExecContext(ctx, `INSERT INTO items (_id, code, v) VALUES ('1', 'a', 10) ON CONFLICT DO NOTHING`)
	if err != nil {
		t.Fatalf("initial insert: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("initial RowsAffected=%d, want 1", n)
	}

	res, err = db.ExecContext(ctx, `INSERT INTO items (_id, code, v) VALUES ('1', 'a', 99), ('2', 'b', 20), ('2', 'b2', 30) ON CONFLICT DO NOTHING`)
	if err != nil {
		t.Fatalf("mixed DO NOTHING: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("mixed DO NOTHING RowsAffected=%d, want 1", n)
	}

	// ON CONFLICT (_id) DO UPDATE with EXCLUDED and existing column arithmetic.
	res, err = db.ExecContext(ctx, `INSERT INTO items (_id, code, v) VALUES ('1', 'a', 5) ON CONFLICT (_id) DO UPDATE SET v = items.v + EXCLUDED.v`)
	if err != nil {
		t.Fatalf("DO UPDATE: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("DO UPDATE RowsAffected=%d, want 1", n)
	}
	var gotV int64
	if err := db.QueryRowContext(ctx, `SELECT v FROM items WHERE _id = '1'`).Scan(&gotV); err != nil || gotV != 15 {
		t.Fatalf("after DO UPDATE: v=%d err=%v, want 15", gotV, err)
	}

	// DO UPDATE with WHERE filter: false skips update (0 rows affected).
	res, err = db.ExecContext(ctx, `INSERT INTO items (_id, code, v) VALUES ('1', 'a', 10) ON CONFLICT (_id) DO UPDATE SET v = EXCLUDED.v WHERE items.v < EXCLUDED.v`)
	if err != nil {
		t.Fatalf("DO UPDATE WHERE false: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 0 {
		t.Fatalf("DO UPDATE WHERE false RowsAffected=%d, want 0", n)
	}
	if err := db.QueryRowContext(ctx, `SELECT v FROM items WHERE _id = '1'`).Scan(&gotV); err != nil || gotV != 15 {
		t.Fatalf("after WHERE false: v=%d err=%v, want 15", gotV, err)
	}

	// DO UPDATE with WHERE filter: true updates row.
	res, err = db.ExecContext(ctx, `INSERT INTO items (_id, code, v) VALUES ('1', 'a', 50) ON CONFLICT (_id) DO UPDATE SET v = EXCLUDED.v WHERE items.v < EXCLUDED.v`)
	if err != nil {
		t.Fatalf("DO UPDATE WHERE true: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("DO UPDATE WHERE true RowsAffected=%d, want 1", n)
	}
	if err := db.QueryRowContext(ctx, `SELECT v FROM items WHERE _id = '1'`).Scan(&gotV); err != nil || gotV != 50 {
		t.Fatalf("after WHERE true: v=%d err=%v, want 50", gotV, err)
	}

	// Secondary unique index conflict target (code).
	res, err = db.ExecContext(ctx, `INSERT INTO items (_id, code, v) VALUES ('99', 'b', 200) ON CONFLICT (code) DO UPDATE SET v = EXCLUDED.v`)
	if err != nil {
		t.Fatalf("unique index DO UPDATE: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("unique index DO UPDATE RowsAffected=%d, want 1", n)
	}
	if err := db.QueryRowContext(ctx, `SELECT v FROM items WHERE _id = '2'`).Scan(&gotV); err != nil || gotV != 200 {
		t.Fatalf("after unique index DO UPDATE: v=%d err=%v, want 200", gotV, err)
	}

	// Duplicate key in the same DO UPDATE statement fails with ErrOnConflictSecondUpdate atomically.
	_, err = db.ExecContext(ctx, `INSERT INTO items (_id, code, v) VALUES ('3', 'c', 1), ('1', 'a', 7), ('1', 'a', 8) ON CONFLICT (_id) DO UPDATE SET v = EXCLUDED.v`)
	if !errors.Is(err, tdbsql.ErrOnConflictSecondUpdate) {
		t.Fatalf("duplicate DO UPDATE expected ErrOnConflictSecondUpdate, got %v", err)
	}
	var count3 int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM items WHERE _id = '3'`).Scan(&count3); err != nil || count3 != 0 {
		t.Fatalf("expected atomic rollback of row 3, count=%d err=%v", count3, err)
	}

	// Invalid conflict target fails with ErrInvalidOnConflictTarget (42P10).
	_, err = db.ExecContext(ctx, `INSERT INTO items (_id, code, v) VALUES ('4', 'd', 40) ON CONFLICT (v) DO NOTHING`)
	if !errors.Is(err, tdbsql.ErrInvalidOnConflictTarget) {
		t.Fatalf("invalid target expected ErrInvalidOnConflictTarget, got %v", err)
	}

	// ON CONFLICT ... RETURNING fails closed with ErrUnsupportedSQL.
	_, err = db.QueryContext(ctx, `INSERT INTO items (_id, code, v) VALUES ('4', 'd', 40) ON CONFLICT DO NOTHING RETURNING _id`)
	if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("ON CONFLICT RETURNING expected ErrUnsupportedSQL, got %v", err)
	}
}

func TestSQL_OnConflictDoNothingAndDoUpdate_EngineRow(t *testing.T) {
	ctx := context.Background()
	db := openOnConflictTestDB(t)

	if _, err := db.ExecContext(ctx, `CREATE TABLE kv (id TEXT NOT NULL PRIMARY KEY, v BIGINT NOT NULL, tag TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE row: %v", err)
	}

	if _, err := db.ExecContext(ctx, `INSERT INTO kv (id, v, tag) VALUES ('k1', 10, 'init')`); err != nil {
		t.Fatalf("seed k1: %v", err)
	}

	// Autocommit DO NOTHING & DO UPDATE on ENGINE=row.
	res, err := db.ExecContext(ctx, `INSERT INTO kv (id, v, tag) VALUES ('k1', 99, 'skip'), ('k2', 20, 'new') ON CONFLICT (id) DO NOTHING`)
	if err != nil {
		t.Fatalf("row DO NOTHING: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("row DO NOTHING RowsAffected=%d, want 1", n)
	}

	res, err = db.ExecContext(ctx, `INSERT INTO kv (id, v, tag) VALUES ('k1', 5, 'upd') ON CONFLICT (id) DO UPDATE SET v = kv.v + EXCLUDED.v, tag = EXCLUDED.tag`)
	if err != nil {
		t.Fatalf("row DO UPDATE: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("row DO UPDATE RowsAffected=%d, want 1", n)
	}

	var gotV int64
	var gotTag string
	if err := db.QueryRowContext(ctx, `SELECT v, tag FROM kv WHERE id = 'k1'`).Scan(&gotV, &gotTag); err != nil || gotV != 15 || gotTag != "upd" {
		t.Fatalf("after row DO UPDATE: v=%d tag=%q err=%v, want 15 'upd'", gotV, gotTag, err)
	}

	// Explicit transaction RYOW with ON CONFLICT DO UPDATE.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO kv (id, v, tag) VALUES ('k1', 100, 'tx') ON CONFLICT (id) DO UPDATE SET v = kv.v + EXCLUDED.v, tag = EXCLUDED.tag`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx row DO UPDATE: %v", err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT v, tag FROM kv WHERE id = 'k1'`).Scan(&gotV, &gotTag); err != nil || gotV != 115 || gotTag != "tx" {
		_ = tx.Rollback()
		t.Fatalf("tx RYOW: v=%d tag=%q err=%v, want 115 'tx'", gotV, gotTag, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx Commit: %v", err)
	}

	if err := db.QueryRowContext(ctx, `SELECT v, tag FROM kv WHERE id = 'k1'`).Scan(&gotV, &gotTag); err != nil || gotV != 115 || gotTag != "tx" {
		t.Fatalf("post-commit: v=%d tag=%q err=%v, want 115 'tx'", gotV, gotTag, err)
	}
}

func TestSQL_OnConflictConcurrentAutocommit(t *testing.T) {
	ctx := context.Background()
	db := openOnConflictTestDB(t)
	db.SetMaxOpenConns(8)

	if _, err := db.ExecContext(ctx, `CREATE TABLE counters (id TEXT NOT NULL PRIMARY KEY, v BIGINT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE counters: %v", err)
	}

	const workers = 6
	const iters = 15
	errCh := make(chan error, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				if _, err := db.ExecContext(ctx, `INSERT INTO counters (id, v) VALUES ('shared', 1) ON CONFLICT (id) DO UPDATE SET v = counters.v + EXCLUDED.v`); err != nil {
					errCh <- fmt.Errorf("worker %d iter %d: %w", id, i, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	var total int64
	if err := db.QueryRowContext(ctx, `SELECT v FROM counters WHERE id = 'shared'`).Scan(&total); err != nil {
		t.Fatalf("SELECT v: %v", err)
	}
	if total != workers*iters {
		t.Fatalf("concurrent upsert total=%d, want %d (lost update!)", total, workers*iters)
	}
}

func TestSQL_OnConflictPreservesByteaRowAndDottedUniqueAndConcurrentUnique(t *testing.T) {
	ctx := context.Background()
	db := openOnConflictTestDB(t)
	db.SetMaxOpenConns(8)

	// 1. ENGINE=row BYTEA column preserved across DO UPDATE of unrelated column.
	if _, err := db.ExecContext(ctx, `CREATE TABLE blobs (id TEXT NOT NULL PRIMARY KEY, v BIGINT NOT NULL, payload BYTEA) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE blobs: %v", err)
	}
	wantPayload := []byte{0x01, 0x02, 0x03}
	if _, err := db.ExecContext(ctx, `INSERT INTO blobs (id, v, payload) VALUES ('b1', 10, ?)`, wantPayload); err != nil {
		t.Fatalf("seed blob: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO blobs (id, v, payload) VALUES ('b1', 20, ?) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v`, []byte{0x09}); err != nil {
		t.Fatalf("upsert blob v: %v", err)
	}
	var gotV int64
	var gotPayload []byte
	if err := db.QueryRowContext(ctx, `SELECT v, payload FROM blobs WHERE id = 'b1'`).Scan(&gotV, &gotPayload); err != nil {
		t.Fatalf("select blob: %v", err)
	}
	if gotV != 20 || string(gotPayload) != string(wantPayload) {
		t.Fatalf("after upsert: v=%d payload=%x, want v=20 payload=%x", gotV, gotPayload, wantPayload)
	}

	// 2. Dotted nested unique index path resolved on ON CONFLICT DO NOTHING.
	if _, err := db.ExecContext(ctx, `CREATE TABLE nested_u WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE nested_u: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_nested_country ON nested_u (author.country)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX dotted: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO nested_u (_id, _doc) VALUES ('n1', '{"author":{"country":"US"},"v":1}')`); err != nil {
		t.Fatalf("seed nested_u: %v", err)
	}
	res, err := db.ExecContext(ctx, `INSERT INTO nested_u (_id, _doc) VALUES ('n2', '{"author":{"country":"US"},"v":2}') ON CONFLICT DO NOTHING`)
	if err != nil {
		t.Fatalf("dotted ON CONFLICT DO NOTHING: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 0 {
		t.Fatalf("dotted ON CONFLICT DO NOTHING RowsAffected=%d, want 0", n)
	}

	// 3. Concurrent autocommit upserts targeting a unique secondary index with distinct IDs.
	if _, err := db.ExecContext(ctx, `CREATE TABLE sec_u WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE sec_u: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_sec_u_code ON sec_u (code)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX sec_u: %v", err)
	}
	const workers = 8
	errCh := make(chan error, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			q := fmt.Sprintf(`INSERT INTO sec_u (_id, code, v) VALUES ('id_%d', 'shared_code', 1) ON CONFLICT (code) DO UPDATE SET v = sec_u.v + EXCLUDED.v`, id)
			if _, err := db.ExecContext(ctx, q); err != nil {
				errCh <- fmt.Errorf("worker %d: %w", id, err)
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	var sumV int64
	if err := db.QueryRowContext(ctx, `SELECT v FROM sec_u WHERE code = 'shared_code'`).Scan(&sumV); err != nil {
		t.Fatalf("select sec_u: %v", err)
	}
	if sumV != workers {
		t.Fatalf("concurrent unique secondary index upsert v=%d, want %d", sumV, workers)
	}

	// 4. Compound unique index (a, b): prefix-only (a) rejected with 42P10;
	// distinct second component inserts cleanly; full (a, b) updates cleanly.
	if _, err := db.ExecContext(ctx, `CREATE TABLE comp_u WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE comp_u: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_comp_ab ON comp_u (a, b)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX comp_ab: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO comp_u (_id, a, b, v) VALUES ('c1', 'x', 'y', 10)`); err != nil {
		t.Fatalf("seed comp_u: %v", err)
	}
	res, err = db.ExecContext(ctx, `INSERT INTO comp_u (_id, a, b, v) VALUES ('c2', 'x', 'z', 20) ON CONFLICT DO NOTHING`)
	if err != nil {
		t.Fatalf("compound distinct b DO NOTHING: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("compound distinct b RowsAffected=%d, want 1", n)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO comp_u (_id, a, b, v) VALUES ('c3', 'x', 'w', 30) ON CONFLICT (a) DO UPDATE SET v = EXCLUDED.v`); !errors.Is(err, tdbsql.ErrInvalidOnConflictTarget) {
		t.Fatalf("prefix-only ON CONFLICT (a) expected ErrInvalidOnConflictTarget, got %v", err)
	}
	res, err = db.ExecContext(ctx, `INSERT INTO comp_u (_id, a, b, v) VALUES ('c4', 'x', 'y', 99) ON CONFLICT (a, b) DO UPDATE SET v = EXCLUDED.v`)
	if err != nil {
		t.Fatalf("compound full (a, b) DO UPDATE: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("compound full (a, b) RowsAffected=%d, want 1", n)
	}
	var compV int64
	if err := db.QueryRowContext(ctx, `SELECT v FROM comp_u WHERE _id = 'c1'`).Scan(&compV); err != nil || compV != 99 {
		t.Fatalf("after compound DO UPDATE: v=%d err=%v, want 99", compV, err)
	}

	// 5. RowSchema DO UPDATE validates assignment types strictly (no silent NULL)
	// and coerces JSON string literals on JSON columns.
	if _, err := db.ExecContext(ctx, `CREATE TABLE typed_u (id TEXT NOT NULL PRIMARY KEY, v BIGINT, obj JSON) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE typed_u: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO typed_u (id, v, obj) VALUES ('t1', 10, '{"a":1}')`); err != nil {
		t.Fatalf("seed typed_u: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO typed_u (id, v, obj) VALUES ('t1', 20, '{"a":2}') ON CONFLICT (id) DO UPDATE SET v = 'bad'`); err == nil {
		t.Fatalf("expected error assigning 'bad' to BIGINT in DO UPDATE")
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO typed_u (id, v, obj) VALUES ('t1', 20, '{"a":2}') ON CONFLICT (id) DO UPDATE SET obj = '{"a":2}'`); err != nil {
		t.Fatalf("DO UPDATE JSON column: %v", err)
	}
	var gotA int64
	if err := db.QueryRowContext(ctx, `SELECT obj->'a' FROM typed_u WHERE id = 't1'`).Scan(&gotA); err != nil || gotA != 2 {
		t.Fatalf("after JSON DO UPDATE: obj->'a'=%d err=%v, want 2", gotA, err)
	}

	// 6. Non-sparse unique index NULL conflict skipped cleanly by ON CONFLICT DO NOTHING.
	if _, err := db.ExecContext(ctx, `CREATE TABLE null_u WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE null_u: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_null_val ON null_u (val)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX null_u: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO null_u (_id, val) VALUES ('u1', NULL)`); err != nil {
		t.Fatalf("seed null_u: %v", err)
	}
	res, err = db.ExecContext(ctx, `INSERT INTO null_u (_id, val) VALUES ('u2', NULL) ON CONFLICT DO NOTHING`)
	if err != nil {
		t.Fatalf("non-sparse NULL ON CONFLICT DO NOTHING: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 0 {
		t.Fatalf("non-sparse NULL ON CONFLICT DO NOTHING RowsAffected=%d, want 0", n)
	}

	// 7. Missing field vs explicit NULL are distinct keys in BSON-ordered-v2 unique index.
	res, err = db.ExecContext(ctx, `INSERT INTO null_u (_id, _doc) VALUES ('u3', '{}') ON CONFLICT DO NOTHING`)
	if err != nil {
		t.Fatalf("missing field ON CONFLICT DO NOTHING: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("missing field ON CONFLICT DO NOTHING RowsAffected=%d, want 1", n)
	}

	// 8. Large int64 (9007199254740993) vs float64 (9007199254740992.0) are distinct keys.
	if _, err := db.ExecContext(ctx, `CREATE TABLE big_u WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE big_u: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_big_v ON big_u (v)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX big_u: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO big_u (_id, _doc) VALUES ('b1', '{"v":9007199254740993}')`); err != nil {
		t.Fatalf("seed big_u: %v", err)
	}
	res, err = db.ExecContext(ctx, `INSERT INTO big_u (_id, _doc) VALUES ('b2', '{"v":9007199254740992.0}') ON CONFLICT DO NOTHING`)
	if err != nil {
		t.Fatalf("big int vs float ON CONFLICT DO NOTHING: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("big int vs float RowsAffected=%d, want 1", n)
	}

	// 9. Multikey unique index ([1,2] vs [2,3]) detects element overlap.
	if _, err := db.ExecContext(ctx, `CREATE TABLE mk_u WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE mk_u: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_mk_v ON mk_u (v) WITH (multi_key = true)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX mk_u: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO mk_u (_id, _doc) VALUES ('m1', '{"v":[1,2]}')`); err != nil {
		t.Fatalf("seed mk_u: %v", err)
	}
	res, err = db.ExecContext(ctx, `INSERT INTO mk_u (_id, _doc) VALUES ('m2', '{"v":[2,3]}') ON CONFLICT DO NOTHING`)
	if err != nil {
		t.Fatalf("multikey ON CONFLICT DO NOTHING: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 0 {
		t.Fatalf("multikey ON CONFLICT DO NOTHING RowsAffected=%d, want 0", n)
	}

	// 10. ENGINE=row typed unique index (IndexValueInt64) skips NULL values.
	if _, err := db.ExecContext(ctx, `CREATE TABLE row_null_u (id TEXT NOT NULL PRIMARY KEY, v BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE row_null_u: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_row_null_v ON row_null_u (v)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX row_null_u: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO row_null_u (id, v) VALUES ('r1', NULL), ('r2', NULL)`); err != nil {
		t.Fatalf("seed row_null_u: %v", err)
	}
	res, err = db.ExecContext(ctx, `INSERT INTO row_null_u (id, v) VALUES ('r3', NULL) ON CONFLICT DO NOTHING`)
	if err != nil {
		t.Fatalf("row typed NULL ON CONFLICT DO NOTHING: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("row typed NULL RowsAffected=%d, want 1", n)
	}

	// 11. RowColJSON preserves JSON string scalars via EXCLUDED.obj without re-parsing.
	if _, err := db.ExecContext(ctx, `INSERT INTO typed_u (id, v, obj) VALUES ('t1', 20, '"hello"') ON CONFLICT (id) DO UPDATE SET obj = EXCLUDED.obj`); err != nil {
		t.Fatalf("DO UPDATE JSON string EXCLUDED.obj: %v", err)
	}
	var gotJSONStr string
	if err := db.QueryRowContext(ctx, `SELECT obj FROM typed_u WHERE id = 't1'`).Scan(&gotJSONStr); err != nil || gotJSONStr != "hello" {
		t.Fatalf("after JSON string EXCLUDED.obj: got=%q err=%v, want hello", gotJSONStr, err)
	}

	// 12. Schemaless DO UPDATE rejects changing _id with ErrUnsupportedSQL.
	if _, err := db.ExecContext(ctx, `INSERT INTO comp_u (_id, a, b, v) VALUES ('c1', 'x', 'y', 1) ON CONFLICT (_id) DO UPDATE SET _id = 'other'`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("schemaless SET _id expected ErrUnsupportedSQL, got %v", err)
	}

	// 13. Schemaless template-v1 sequential DO UPDATEs in one tx do not read stale stagedTemplateJSON.
	if _, err := db.ExecContext(ctx, `CREATE TABLE tv1_u WITH (document_format = 'template-v1')`); err != nil {
		t.Fatalf("CREATE TABLE tv1_u: %v", err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx tv1_u: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO tv1_u (_id, v) VALUES ('1', 1)`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tv1_u insert 1: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO tv1_u (_id, v) VALUES ('1', 2) ON CONFLICT (_id) DO UPDATE SET v = EXCLUDED.v`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tv1_u upsert 1: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO tv1_u (_id, v) VALUES ('1', 3) ON CONFLICT (_id) DO UPDATE SET v = tv1_u.v + EXCLUDED.v`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tv1_u upsert 2: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tv1_u commit: %v", err)
	}
	var tv1V int64
	if err := db.QueryRowContext(ctx, `SELECT v FROM tv1_u WHERE _id = '1'`).Scan(&tv1V); err != nil || tv1V != 5 {
		t.Fatalf("tv1_u after 2 sequential tx upserts: v=%d err=%v, want 5", tv1V, err)
	}
}
