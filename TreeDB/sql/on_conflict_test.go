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

	// ON CONFLICT ... RETURNING returns inserted row and omits DO NOTHING skipped row.
	var retID string
	if err := db.QueryRowContext(ctx, `INSERT INTO items (_id, code, v) VALUES ('4', 'd', 40) ON CONFLICT DO NOTHING RETURNING _id`).Scan(&retID); err != nil || retID != "4" {
		t.Fatalf("ON CONFLICT RETURNING insert: got _id=%q err=%v, want '4'", retID, err)
	}
	if err := db.QueryRowContext(ctx, `INSERT INTO items (_id, code, v) VALUES ('4', 'd', 99) ON CONFLICT DO NOTHING RETURNING _id`).Scan(&retID); !errors.Is(err, stdsql.ErrNoRows) {
		t.Fatalf("ON CONFLICT DO NOTHING skipped row expected ErrNoRows, got _id=%q err=%v", retID, err)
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

func TestSQL_OnConflictReturning_AutocommitAndTx_JSON(t *testing.T) {
	ctx := context.Background()
	db := openOnConflictTestDB(t)

	if _, err := db.ExecContext(ctx, `CREATE TABLE oc_json WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE oc_json: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_oc_json_code ON oc_json (code)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX: %v", err)
	}

	// 1. Autocommit: mixed insert + DO NOTHING returns only inserted rows in order.
	rows, err := db.QueryContext(ctx, `INSERT INTO oc_json (_id, code, v) VALUES ('1', 'a', 10), ('2', 'b', 20) ON CONFLICT DO NOTHING RETURNING _id, code, v`)
	if err != nil {
		t.Fatalf("initial DO NOTHING RETURNING: %v", err)
	}
	type itemRow struct {
		id   string
		code string
		v    int64
	}
	var got []itemRow
	for rows.Next() {
		var r itemRow
		if err := rows.Scan(&r.id, &r.code, &r.v); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	_ = rows.Close()
	if len(got) != 2 || got[0] != (itemRow{"1", "a", 10}) || got[1] != (itemRow{"2", "b", 20}) {
		t.Fatalf("initial DO NOTHING RETURNING got %+v", got)
	}

	// Conflict on '1' skipped, '3' inserted, duplicate '3' skipped -> only '3' returned.
	rows, err = db.QueryContext(ctx, `INSERT INTO oc_json (_id, code, v) VALUES ('1', 'a', 99), ('3', 'c', 30), ('3', 'c2', 31) ON CONFLICT DO NOTHING RETURNING _id, v`)
	if err != nil {
		t.Fatalf("mixed DO NOTHING RETURNING: %v", err)
	}
	type idV struct {
		id string
		v  int64
	}
	var gotIDV []idV
	for rows.Next() {
		var r idV
		if err := rows.Scan(&r.id, &r.v); err != nil {
			t.Fatalf("scan: %v", err)
		}
		gotIDV = append(gotIDV, r)
	}
	_ = rows.Close()
	if len(gotIDV) != 1 || gotIDV[0] != (idV{"3", 30}) {
		t.Fatalf("mixed DO NOTHING RETURNING got %+v, want [{3 30}]", gotIDV)
	}

	// 2. Autocommit: DO UPDATE with WHERE filter omits non-matching rows and returns updated rows.
	rows, err = db.QueryContext(ctx, `INSERT INTO oc_json (_id, code, v) VALUES ('1', 'a', 5), ('2', 'b', 50) ON CONFLICT (_id) DO UPDATE SET v = oc_json.v + EXCLUDED.v WHERE oc_json.v < EXCLUDED.v RETURNING _id, oc_json.v, v + 1 AS next_v`)
	if err != nil {
		t.Fatalf("DO UPDATE WHERE RETURNING: %v", err)
	}
	var gotID string
	var gotV, gotNext int64
	count := 0
	for rows.Next() {
		if err := rows.Scan(&gotID, &gotV, &gotNext); err != nil {
			t.Fatalf("scan: %v", err)
		}
		count++
	}
	_ = rows.Close()
	if count != 1 || gotID != "2" || gotV != 70 || gotNext != 71 {
		t.Fatalf("DO UPDATE WHERE RETURNING got count=%d id=%q v=%d next=%d, want 1,'2',70,71", count, gotID, gotV, gotNext)
	}

	// All rows filtered by WHERE -> 0 rows with intact column metadata.
	rows, err = db.QueryContext(ctx, `INSERT INTO oc_json (_id, code, v) VALUES ('1', 'a', 1) ON CONFLICT (_id) DO UPDATE SET v = EXCLUDED.v WHERE oc_json.v < EXCLUDED.v RETURNING _id, v`)
	if err != nil {
		t.Fatalf("WHERE-filtered 0-row RETURNING: %v", err)
	}
	cols, err := rows.Columns()
	if err != nil || len(cols) != 2 || cols[0] != "_id" || cols[1] != "v" {
		_ = rows.Close()
		t.Fatalf("0-row RETURNING columns=%v err=%v, want [_id v]", cols, err)
	}
	if rows.Next() {
		_ = rows.Close()
		t.Fatalf("expected 0 rows for WHERE-filtered DO UPDATE RETURNING")
	}
	_ = rows.Close()

	// 3. Secondary unique index conflict DO UPDATE RETURNING returns existing row's _id with updated value.
	var secID string
	var secV int64
	if err := db.QueryRowContext(ctx, `INSERT INTO oc_json (_id, code, v) VALUES ('999', 'b', 100) ON CONFLICT (code) DO UPDATE SET v = EXCLUDED.v RETURNING _id, v`).Scan(&secID, &secV); err != nil {
		t.Fatalf("secondary unique DO UPDATE RETURNING: %v", err)
	}
	if secID != "2" || secV != 100 {
		t.Fatalf("secondary unique DO UPDATE RETURNING got id=%q v=%d, want '2',100", secID, secV)
	}

	// 4. Explicit transaction: RYOW + SAVEPOINT + ROLLBACK TO SAVEPOINT + COMMIT.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if err := tx.QueryRowContext(ctx, `INSERT INTO oc_json (_id, code, v) VALUES ('1', 'a', 5) ON CONFLICT (_id) DO UPDATE SET v = oc_json.v + EXCLUDED.v RETURNING _id, v`).Scan(&gotID, &gotV); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx DO UPDATE RETURNING: %v", err)
	}
	if gotID != "1" || gotV != 15 {
		_ = tx.Rollback()
		t.Fatalf("tx DO UPDATE RETURNING got id=%q v=%d, want '1',15", gotID, gotV)
	}
	if _, err := tx.ExecContext(ctx, `SAVEPOINT sp1`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("SAVEPOINT sp1: %v", err)
	}
	if err := tx.QueryRowContext(ctx, `INSERT INTO oc_json (_id, code, v) VALUES ('4', 'd', 40) ON CONFLICT (_id) DO UPDATE SET v = EXCLUDED.v RETURNING _id, v`).Scan(&gotID, &gotV); err != nil || gotID != "4" || gotV != 40 {
		_ = tx.Rollback()
		t.Fatalf("tx savepoint insert RETURNING: id=%q v=%d err=%v", gotID, gotV, err)
	}
	if _, err := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp1`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("ROLLBACK TO SAVEPOINT sp1: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	var v1 int64
	if err := db.QueryRowContext(ctx, `SELECT v FROM oc_json WHERE _id = '1'`).Scan(&v1); err != nil || v1 != 15 {
		t.Fatalf("after commit v1=%d err=%v, want 15", v1, err)
	}
	var cnt4 int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM oc_json WHERE _id = '4'`).Scan(&cnt4); err != nil || cnt4 != 0 {
		t.Fatalf("after ROLLBACK TO SAVEPOINT row 4 count=%d err=%v, want 0", cnt4, err)
	}

	// 5. Explicit transaction ROLLBACK undoes ON CONFLICT RETURNING writes.
	tx2, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx tx2: %v", err)
	}
	if err := tx2.QueryRowContext(ctx, `INSERT INTO oc_json (_id, code, v) VALUES ('1', 'a', 999) ON CONFLICT (_id) DO UPDATE SET v = EXCLUDED.v RETURNING v`).Scan(&gotV); err != nil || gotV != 999 {
		_ = tx2.Rollback()
		t.Fatalf("tx2 DO UPDATE RETURNING: v=%d err=%v, want 999", gotV, err)
	}
	if err := tx2.Rollback(); err != nil {
		t.Fatalf("tx2 Rollback: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT v FROM oc_json WHERE _id = '1'`).Scan(&v1); err != nil || v1 != 15 {
		t.Fatalf("after rollback v1=%d err=%v, want 15", v1, err)
	}

	// 6. Read-only transaction fails closed with ErrReadOnlyTransaction.
	roTx, err := db.BeginTx(ctx, &stdsql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTx ReadOnly: %v", err)
	}
	if _, err := roTx.QueryContext(ctx, `INSERT INTO oc_json (_id, code, v) VALUES ('5', 'e', 50) ON CONFLICT DO NOTHING RETURNING _id`); !errors.Is(err, tdbsql.ErrReadOnlyTransaction) {
		_ = roTx.Rollback()
		t.Fatalf("read-only tx expected ErrReadOnlyTransaction, got %v", err)
	}
	_ = roTx.Rollback()

	// 7. Runtime RETURNING error rolls back staged ON CONFLICT writes atomically within a tx.
	txErr, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx txErr: %v", err)
	}
	if _, err := txErr.QueryContext(ctx, `INSERT INTO oc_json (_id, code, v) VALUES ('6', 'f', 60) ON CONFLICT (_id) DO UPDATE SET v = EXCLUDED.v RETURNING CAST(code AS INT)`); err == nil {
		_ = txErr.Rollback()
		t.Fatalf("expected runtime error for RETURNING CAST(code AS INT)")
	}
	if err := txErr.Commit(); err != nil {
		t.Fatalf("txErr Commit: %v", err)
	}
	var cnt6 int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM oc_json WHERE _id = '6'`).Scan(&cnt6); err != nil || cnt6 != 0 {
		t.Fatalf("after failed RETURNING CAST(code AS INT) row 6 count=%d err=%v, want 0", cnt6, err)
	}

	// 8. INSERT ... SELECT ... ON CONFLICT ... RETURNING in autocommit and in tx.
	var selID string
	var selV int64
	if err := db.QueryRowContext(ctx, `INSERT INTO oc_json (_id, code, v) SELECT '7', 'g', v + 5 FROM oc_json WHERE _id = '1' ON CONFLICT (_id) DO UPDATE SET v = EXCLUDED.v RETURNING _id, v`).Scan(&selID, &selV); err != nil || selID != "7" || selV != 20 {
		t.Fatalf("autocommit INSERT SELECT ON CONFLICT RETURNING: id=%q v=%d err=%v, want '7',20", selID, selV, err)
	}
	txSel, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx txSel: %v", err)
	}
	if err := txSel.QueryRowContext(ctx, `INSERT INTO oc_json (_id, code, v) SELECT '7', 'g', v + 10 FROM oc_json WHERE _id = '7' ON CONFLICT (_id) DO UPDATE SET v = EXCLUDED.v RETURNING _id, v`).Scan(&selID, &selV); err != nil || selID != "7" || selV != 30 {
		_ = txSel.Rollback()
		t.Fatalf("tx INSERT SELECT ON CONFLICT RETURNING: id=%q v=%d err=%v, want '7',30", selID, selV, err)
	}
	if err := txSel.Commit(); err != nil {
		t.Fatalf("txSel Commit: %v", err)
	}
}

func TestSQL_OnConflictReturning_EngineRowAndDeclaredIDOrder(t *testing.T) {
	ctx := context.Background()
	db := openOnConflictTestDB(t)

	if _, err := db.ExecContext(ctx, `CREATE TABLE kv_ret (id TEXT NOT NULL PRIMARY KEY, v BIGINT NOT NULL, tag TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE kv_ret: %v", err)
	}

	// Autocommit INSERT + DO NOTHING RETURNING *.
	rows, err := db.QueryContext(ctx, `INSERT INTO kv_ret (id, v, tag) VALUES ('k1', 10, 'init'), ('k2', 20, 'init') ON CONFLICT (id) DO NOTHING RETURNING *`)
	if err != nil {
		t.Fatalf("ENGINE=row initial DO NOTHING RETURNING *: %v", err)
	}
	cols, err := rows.Columns()
	if err != nil || len(cols) != 3 || cols[0] != "id" || cols[1] != "v" || cols[2] != "tag" {
		_ = rows.Close()
		t.Fatalf("RETURNING * columns=%v err=%v, want [id v tag]", cols, err)
	}
	type kvRow struct {
		id  string
		v   int64
		tag string
	}
	var got []kvRow
	for rows.Next() {
		var r kvRow
		if err := rows.Scan(&r.id, &r.v, &r.tag); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	_ = rows.Close()
	if len(got) != 2 || got[0] != (kvRow{"k1", 10, "init"}) || got[1] != (kvRow{"k2", 20, "init"}) {
		t.Fatalf("ENGINE=row initial RETURNING * got %+v", got)
	}

	// Autocommit mixed insert + DO UPDATE + WHERE-skipped row on ENGINE=row.
	rows, err = db.QueryContext(ctx, `INSERT INTO kv_ret (id, v, tag) VALUES ('k1', 5, 'skip'), ('k2', 30, 'upd'), ('k3', 40, 'new') ON CONFLICT (id) DO UPDATE SET v = kv_ret.v + EXCLUDED.v, tag = EXCLUDED.tag WHERE kv_ret.v < EXCLUDED.v RETURNING id, v, tag`)
	if err != nil {
		t.Fatalf("ENGINE=row DO UPDATE WHERE RETURNING: %v", err)
	}
	got = nil
	for rows.Next() {
		var r kvRow
		if err := rows.Scan(&r.id, &r.v, &r.tag); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	_ = rows.Close()
	if len(got) != 2 || got[0] != (kvRow{"k2", 50, "upd"}) || got[1] != (kvRow{"k3", 40, "new"}) {
		t.Fatalf("ENGINE=row DO UPDATE WHERE RETURNING got %+v, want [{k2 50 upd} {k3 40 new}]", got)
	}

	// Explicit transaction RYOW + ON CONFLICT DO UPDATE RETURNING on ENGINE=row.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	var r kvRow
	if err := tx.QueryRowContext(ctx, `INSERT INTO kv_ret (id, v, tag) VALUES ('k1', 100, 'tx1') ON CONFLICT (id) DO UPDATE SET v = kv_ret.v + EXCLUDED.v, tag = EXCLUDED.tag RETURNING id, v, tag`).Scan(&r.id, &r.v, &r.tag); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx1 ENGINE=row RETURNING: %v", err)
	}
	if r != (kvRow{"k1", 110, "tx1"}) {
		_ = tx.Rollback()
		t.Fatalf("tx1 got %+v, want {k1 110 tx1}", r)
	}
	// Second upsert on the same row in the same tx observes staged RYOW value.
	if err := tx.QueryRowContext(ctx, `INSERT INTO kv_ret (id, v, tag) VALUES ('k1', 5, 'tx2') ON CONFLICT (id) DO UPDATE SET v = kv_ret.v + EXCLUDED.v, tag = EXCLUDED.tag RETURNING id, v, tag`).Scan(&r.id, &r.v, &r.tag); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx2 ENGINE=row RETURNING: %v", err)
	}
	if r != (kvRow{"k1", 115, "tx2"}) {
		_ = tx.Rollback()
		t.Fatalf("tx2 got %+v, want {k1 115 tx2}", r)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// Concurrent autocommit ON CONFLICT DO UPDATE RETURNING increments cleanly without duplicates.
	const workers = 6
	const iters = 5
	var wg sync.WaitGroup
	var mu sync.Mutex
	seen := make(map[int64]int, workers*iters)
	errCh := make(chan error, workers*iters)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				var v int64
				if err := db.QueryRowContext(ctx, `INSERT INTO kv_ret (id, v, tag) VALUES ('conc', 1, 'c') ON CONFLICT (id) DO UPDATE SET v = kv_ret.v + EXCLUDED.v RETURNING v`).Scan(&v); err != nil {
					errCh <- err
					return
				}
				mu.Lock()
				seen[v]++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent ON CONFLICT RETURNING error: %v", err)
	}
	if len(seen) != workers*iters {
		t.Fatalf("concurrent RETURNING unique values=%d, want %d (seen=%v)", len(seen), workers*iters, seen)
	}
	for want := int64(1); want <= workers*iters; want++ {
		if seen[want] != 1 {
			t.Fatalf("concurrent RETURNING value %d count=%d, want 1", want, seen[want])
		}
	}

	// Declared _id at non-zero column index preserves declared column order in RETURNING *.
	if _, err := db.ExecContext(ctx, `CREATE TABLE id_mid (a BIGINT, _id TEXT NOT NULL PRIMARY KEY, b TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE id_mid: %v", err)
	}
	rows, err = db.QueryContext(ctx, `INSERT INTO id_mid (a, _id, b) VALUES (7, 'm1', 'hi') ON CONFLICT (_id) DO UPDATE SET a = EXCLUDED.a RETURNING *`)
	if err != nil {
		t.Fatalf("id_mid RETURNING *: %v", err)
	}
	cols, err = rows.Columns()
	if err != nil || len(cols) != 3 || cols[0] != "a" || cols[1] != "_id" || cols[2] != "b" {
		_ = rows.Close()
		t.Fatalf("id_mid RETURNING * columns=%v err=%v, want [a _id b]", cols, err)
	}
	if !rows.Next() {
		_ = rows.Close()
		t.Fatalf("id_mid RETURNING * expected 1 row")
	}
	var gotA int64
	var gotMidID, gotB string
	if err := rows.Scan(&gotA, &gotMidID, &gotB); err != nil {
		_ = rows.Close()
		t.Fatalf("id_mid scan: %v", err)
	}
	_ = rows.Close()
	if gotA != 7 || gotMidID != "m1" || gotB != "hi" {
		t.Fatalf("id_mid row=(%d, %q, %q), want (7, 'm1', 'hi')", gotA, gotMidID, gotB)
	}
}

func TestSQL_OnConflictPartialIndexAndOnConstraint_JSONAndRow(t *testing.T) {
	ctx := context.Background()

	type engineCase struct {
		name      string
		createSQL string
		idCol     string
	}
	cases := []engineCase{
		{
			name:      "json",
			createSQL: `CREATE TABLE users WITH (document_format = 'json')`,
			idCol:     `_id`,
		},
		{
			name:      "engine_row",
			createSQL: `CREATE TABLE users (id TEXT NOT NULL PRIMARY KEY, email TEXT NOT NULL, active BOOLEAN NOT NULL, v INT NOT NULL, code TEXT) ENGINE = row`,
			idCol:     `id`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := openOnConflictTestDB(t)
			if _, err := db.ExecContext(ctx, tc.createSQL); err != nil {
				t.Fatalf("CREATE TABLE: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_active_email ON users (email) WHERE active = true`); err != nil {
				t.Fatalf("CREATE UNIQUE INDEX partial: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_full_code ON users (code)`); err != nil {
				t.Fatalf("CREATE UNIQUE INDEX full: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE INDEX idx_non_unique_v ON users (v)`); err != nil {
				t.Fatalf("CREATE INDEX non-unique: %v", err)
			}

			// Seed initial active row.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(
				`INSERT INTO users (%s, email, active, v, code) VALUES ('u1', 'a@example.com', true, 10, 'c1')`,
				tc.idCol,
			)); err != nil {
				t.Fatalf("seed insert: %v", err)
			}

			// 1. Partial unique index: ON CONFLICT (email) WHERE active = true DO NOTHING skips duplicate active row.
			res, err := db.ExecContext(ctx, fmt.Sprintf(
				`INSERT INTO users (%s, email, active, v, code) VALUES ('u2', 'a@example.com', true, 99, 'c2') ON CONFLICT (email) WHERE active = true DO NOTHING`,
				tc.idCol,
			))
			if err != nil {
				t.Fatalf("partial DO NOTHING: %v", err)
			}
			if n, _ := res.RowsAffected(); n != 0 {
				t.Fatalf("partial DO NOTHING RowsAffected=%d, want 0", n)
			}

			// 2. Inactive row (active = false) with duplicate email inserts cleanly without conflict.
			res, err = db.ExecContext(ctx, fmt.Sprintf(
				`INSERT INTO users (%s, email, active, v, code) VALUES ('u2', 'a@example.com', false, 20, 'c2') ON CONFLICT (email) WHERE active = true DO UPDATE SET v = EXCLUDED.v`,
				tc.idCol,
			))
			if err != nil {
				t.Fatalf("inactive duplicate email insert: %v", err)
			}
			if n, _ := res.RowsAffected(); n != 1 {
				t.Fatalf("inactive duplicate email RowsAffected=%d, want 1", n)
			}
			var inactiveCount int64
			if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM users WHERE email = 'a@example.com'`).Scan(&inactiveCount); err != nil || inactiveCount != 2 {
				t.Fatalf("expected 2 rows with email a@example.com (1 active, 1 inactive), got %d err=%v", inactiveCount, err)
			}

			// 3. Partial unique index: ON CONFLICT (email) WHERE active = true DO UPDATE ... WHERE ... RETURNING.
			var retID string
			var retV int64
			if err := db.QueryRowContext(ctx, fmt.Sprintf(
				`INSERT INTO users (%s, email, active, v, code) VALUES ('u3', 'a@example.com', true, 35, 'c3') ON CONFLICT (email) WHERE active = true DO UPDATE SET v = EXCLUDED.v WHERE users.v < EXCLUDED.v RETURNING %s, v`,
				tc.idCol, tc.idCol,
			)).Scan(&retID, &retV); err != nil {
				t.Fatalf("partial DO UPDATE RETURNING: %v", err)
			}
			if retID != "u1" || retV != 35 {
				t.Fatalf("partial DO UPDATE RETURNING=(%q, %d), want ('u1', 35)", retID, retV)
			}

			// 4. Predicate normalization: (ACTIVE = TRUE), true = active, bare active, and stricter predicate (active = true AND v > 0).
			for _, pred := range []string{`(ACTIVE = TRUE)`, `true = active`, `active`, `active = true AND v > 0`} {
				if err := db.QueryRowContext(ctx, fmt.Sprintf(
					`INSERT INTO users (%s, email, active, v, code) VALUES ('u4', 'a@example.com', true, 1, 'c4') ON CONFLICT (email) WHERE %s DO UPDATE SET v = users.v + EXCLUDED.v RETURNING v`,
					tc.idCol, pred,
				)).Scan(&retV); err != nil {
					t.Fatalf("normalized predicate %q failed: %v", pred, err)
				}
			}
			if retV != 39 {
				t.Fatalf("after 4 normalized predicate increments: v=%d, want 39", retV)
			}

			// 5. Non-matching predicates fail with ErrInvalidOnConflictTarget (SQLSTATE 42P10).
			for _, badSQL := range []string{
				fmt.Sprintf(`INSERT INTO users (%s, email, active, v, code) VALUES ('u5', 'a@example.com', true, 1, 'c5') ON CONFLICT (email) WHERE active = false DO NOTHING`, tc.idCol),
				fmt.Sprintf(`INSERT INTO users (%s, email, active, v, code) VALUES ('u5', 'a@example.com', true, 1, 'c5') ON CONFLICT (email) DO NOTHING`, tc.idCol),
				fmt.Sprintf(`INSERT INTO users (%s, email, active, v, code) VALUES ('u5', 'a@example.com', true, 1, 'c5') ON CONFLICT (email) DO UPDATE SET v = EXCLUDED.v`, tc.idCol),
			} {
				if _, err := db.ExecContext(ctx, badSQL); !errors.Is(err, tdbsql.ErrInvalidOnConflictTarget) {
					t.Fatalf("bad predicate %q expected ErrInvalidOnConflictTarget, got %v", badSQL, err)
				}
			}

			// 6. Full (non-partial) unique index still matches when ON CONFLICT includes a WHERE predicate.
			if err := db.QueryRowContext(ctx, fmt.Sprintf(
				`INSERT INTO users (%s, email, active, v, code) VALUES ('u6', 'other@example.com', false, 50, 'c1') ON CONFLICT (code) WHERE active = true DO UPDATE SET v = EXCLUDED.v RETURNING %s, v`,
				tc.idCol, tc.idCol,
			)).Scan(&retID, &retV); err != nil {
				t.Fatalf("full unique index with WHERE predicate: %v", err)
			}
			if retID != "u1" || retV != 50 {
				t.Fatalf("full unique index RETURNING=(%q, %d), want ('u1', 50)", retID, retV)
			}

			// 7. ON CONFLICT ON CONSTRAINT <partial_unique_index> DO UPDATE ... RETURNING.
			if err := db.QueryRowContext(ctx, fmt.Sprintf(
				`INSERT INTO users (%s, email, active, v, code) VALUES ('u7', 'a@example.com', true, 77, 'c7') ON CONFLICT ON CONSTRAINT idx_active_email DO UPDATE SET v = EXCLUDED.v RETURNING %s, v`,
				tc.idCol, tc.idCol,
			)).Scan(&retID, &retV); err != nil {
				t.Fatalf("ON CONSTRAINT idx_active_email DO UPDATE RETURNING: %v", err)
			}
			if retID != "u1" || retV != 77 {
				t.Fatalf("ON CONSTRAINT idx_active_email RETURNING=(%q, %d), want ('u1', 77)", retID, retV)
			}

			// Inactive row under ON CONFLICT ON CONSTRAINT idx_active_email inserts cleanly.
			res, err = db.ExecContext(ctx, fmt.Sprintf(
				`INSERT INTO users (%s, email, active, v, code) VALUES ('u8', 'a@example.com', false, 88, 'c8') ON CONFLICT ON CONSTRAINT idx_active_email DO NOTHING`,
				tc.idCol,
			))
			if err != nil {
				t.Fatalf("ON CONSTRAINT idx_active_email inactive insert: %v", err)
			}
			if n, _ := res.RowsAffected(); n != 1 {
				t.Fatalf("ON CONSTRAINT idx_active_email inactive RowsAffected=%d, want 1", n)
			}

			// 8. ON CONFLICT ON CONSTRAINT users_pkey DO NOTHING and DO UPDATE.
			res, err = db.ExecContext(ctx, fmt.Sprintf(
				`INSERT INTO users (%s, email, active, v, code) VALUES ('u1', 'b@example.com', false, 1, 'c9') ON CONFLICT ON CONSTRAINT users_pkey DO NOTHING`,
				tc.idCol,
			))
			if err != nil {
				t.Fatalf("ON CONSTRAINT users_pkey DO NOTHING: %v", err)
			}
			if n, _ := res.RowsAffected(); n != 0 {
				t.Fatalf("ON CONSTRAINT users_pkey DO NOTHING RowsAffected=%d, want 0", n)
			}
			if err := db.QueryRowContext(ctx, fmt.Sprintf(
				`INSERT INTO users (%s, email, active, v, code) VALUES ('u1', 'a@example.com', true, 3, 'c1') ON CONFLICT ON CONSTRAINT users_pkey DO UPDATE SET v = users.v + EXCLUDED.v RETURNING v`,
				tc.idCol,
			)).Scan(&retV); err != nil || retV != 80 {
				t.Fatalf("ON CONSTRAINT users_pkey DO UPDATE RETURNING: v=%d err=%v, want 80", retV, err)
			}

			// 9. Unknown or non-unique constraint name fails with ErrInvalidOnConflictTarget (42P10).
			for _, badName := range []string{`no_such_constraint`, `idx_non_unique_v`} {
				_, err := db.ExecContext(ctx, fmt.Sprintf(
					`INSERT INTO users (%s, email, active, v, code) VALUES ('u9', 'z@example.com', true, 1, 'c9') ON CONFLICT ON CONSTRAINT %s DO NOTHING`,
					tc.idCol, badName,
				))
				if !errors.Is(err, tdbsql.ErrInvalidOnConflictTarget) {
					t.Fatalf("ON CONSTRAINT %q expected ErrInvalidOnConflictTarget, got %v", badName, err)
				}
			}

			// 10. Explicit MVCC transaction + SAVEPOINT + ROLLBACK TO SAVEPOINT + COMMIT.
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx: %v", err)
			}
			if err := tx.QueryRowContext(ctx, fmt.Sprintf(
				`INSERT INTO users (%s, email, active, v, code) VALUES ('u10', 'a@example.com', true, 100, 'c10') ON CONFLICT (email) WHERE active = true DO UPDATE SET v = EXCLUDED.v RETURNING v`,
				tc.idCol,
			)).Scan(&retV); err != nil || retV != 100 {
				_ = tx.Rollback()
				t.Fatalf("tx partial DO UPDATE RETURNING: v=%d err=%v, want 100", retV, err)
			}
			if _, err := tx.ExecContext(ctx, `SAVEPOINT sp1`); err != nil {
				_ = tx.Rollback()
				t.Fatalf("SAVEPOINT sp1: %v", err)
			}
			if err := tx.QueryRowContext(ctx, fmt.Sprintf(
				`INSERT INTO users (%s, email, active, v, code) VALUES ('u11', 'a@example.com', true, 999, 'c11') ON CONFLICT ON CONSTRAINT idx_active_email DO UPDATE SET v = EXCLUDED.v RETURNING v`,
				tc.idCol,
			)).Scan(&retV); err != nil || retV != 999 {
				_ = tx.Rollback()
				t.Fatalf("tx savepoint ON CONSTRAINT DO UPDATE RETURNING: v=%d err=%v, want 999", retV, err)
			}
			if _, err := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp1`); err != nil {
				_ = tx.Rollback()
				t.Fatalf("ROLLBACK TO SAVEPOINT sp1: %v", err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("tx Commit: %v", err)
			}
			var finalV int64
			if err := db.QueryRowContext(ctx, fmt.Sprintf(`SELECT v FROM users WHERE %s = 'u1'`, tc.idCol)).Scan(&finalV); err != nil || finalV != 100 {
				t.Fatalf("after tx+savepoint commit: v=%d err=%v, want 100", finalV, err)
			}
		})
	}
}

func TestSQL_OnConflictPartialIndex_IsNullNeqAndTransitions(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name      string
		createSQL string
		idCol     string
	}{
		{
			name:      "json",
			createSQL: `CREATE TABLE accounts WITH (document_format = 'json')`,
			idCol:     "_id",
		},
		{
			name:      "row",
			createSQL: `CREATE TABLE accounts (id TEXT NOT NULL PRIMARY KEY, email TEXT NOT NULL, deleted_at TEXT, status TEXT, active BOOLEAN NOT NULL, v INT NOT NULL) ENGINE = row`,
			idCol:     "id",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, cleanup := openNativeReturningTestDB(t)
			defer cleanup()

			if _, err := db.ExecContext(ctx, tc.createSQL); err != nil {
				t.Fatalf("CREATE TABLE accounts: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_email_live ON accounts (email) WHERE deleted_at IS NULL`); err != nil {
				t.Fatalf("CREATE UNIQUE INDEX idx_email_live: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_email_non_deleted ON accounts (email) WHERE status != 'deleted'`); err != nil {
				t.Fatalf("CREATE UNIQUE INDEX idx_email_non_deleted: %v", err)
			}

			// 1. Soft-delete IS NULL partial unique index works on explicit NULL (both json and ENGINE=row).
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO accounts (%s, email, deleted_at, status, active, v) VALUES ('a1', 'a@x.com', NULL, 'active', true, 10)`, tc.idCol)); err != nil {
				t.Fatalf("seed a1: %v", err)
			}
			var retV int64
			if err := db.QueryRowContext(ctx, fmt.Sprintf(
				`INSERT INTO accounts (%s, email, deleted_at, status, active, v) VALUES ('a2', 'a@x.com', NULL, 'active', true, 20) ON CONFLICT (email) WHERE deleted_at IS NULL DO UPDATE SET v = accounts.v + EXCLUDED.v RETURNING v`,
				tc.idCol,
			)).Scan(&retV); err != nil || retV != 30 {
				t.Fatalf("IS NULL partial index ON CONFLICT DO UPDATE: v=%d err=%v, want 30", retV, err)
			}
			// Non-NULL deleted_at is excluded from idx_email_live; status='deleted' excluded from idx_email_non_deleted.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO accounts (%s, email, deleted_at, status, active, v) VALUES ('a3', 'a@x.com', '2026-01-01', 'deleted', false, 1)`, tc.idCol)); err != nil {
				t.Fatalf("insert soft-deleted duplicate email: %v", err)
			}

			// 2. SQL three-valued logic: status = NULL does NOT match `WHERE status != 'deleted'`.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO accounts (%s, email, deleted_at, status, active, v) VALUES ('b1', 'b@x.com', '2026-01-01', NULL, false, 1)`, tc.idCol)); err != nil {
				t.Fatalf("insert b1 (status=NULL): %v", err)
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO accounts (%s, email, deleted_at, status, active, v) VALUES ('b2', 'b@x.com', '2026-01-02', NULL, false, 2)`, tc.idCol)); err != nil {
				t.Fatalf("insert b2 (status=NULL duplicate email must succeed under SQL != semantics): %v", err)
			}

			// 3. Quoted ON CONSTRAINT identifier + DO UPDATE moving row out of partial index.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(
				`INSERT INTO accounts (%s, email, deleted_at, status, active, v) VALUES ('a4', 'a@x.com', NULL, 'active', true, 99) ON CONFLICT ON CONSTRAINT "idx_email_live" DO UPDATE SET deleted_at = '2026-02-01', status = 'deleted'`,
				tc.idCol,
			)); err != nil {
				t.Fatalf("quoted ON CONSTRAINT DO UPDATE moving out of partial index: %v", err)
			}
			// Now a@x.com has no live (deleted_at IS NULL) row, so a fresh live insert succeeds!
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO accounts (%s, email, deleted_at, status, active, v) VALUES ('a5', 'a@x.com', NULL, 'active', true, 50)`, tc.idCol)); err != nil {
				t.Fatalf("fresh live insert after transition out of partial index: %v", err)
			}

			// 4. Fail-closed checks: ON CONSTRAINT ... WHERE ... and OR in CREATE INDEX WHERE.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO accounts (%s, email, deleted_at, status, active, v) VALUES ('x1', 'x@x.com', NULL, 'active', true, 1) ON CONFLICT ON CONSTRAINT idx_email_live WHERE deleted_at IS NULL DO NOTHING`, tc.idCol)); err == nil {
				t.Fatalf("expected syntax error for ON CONFLICT ON CONSTRAINT ... WHERE ...")
			}
			if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_bad_or ON accounts (email) WHERE active = true OR v > 0`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
				t.Fatalf("CREATE INDEX WHERE with OR err = %v, want ErrUnsupportedSQL", err)
			}
		})
	}
}
