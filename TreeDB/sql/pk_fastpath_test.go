package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

func TestPKFastPath_RangePointOrderLimitOffsetAndEdgeCases(t *testing.T) {
	db, _, cleanup := openStreamTestDB(t)
	defer cleanup()

	ctx := context.Background()
	seedStreamRowsTable(t, db, 150)

	// 1. Range scan with < exclusive upper bound + ORDER BY id DESC + LIMIT + OFFSET.
	rows, err := db.QueryContext(ctx, `SELECT id, bucket, label, payload FROM items WHERE id >= $1 AND id < $2 ORDER BY id DESC LIMIT $3 OFFSET $4`, int64(10), int64(30), int64(5), int64(2))
	if err != nil {
		t.Fatalf("desc range query: %v", err)
	}
	var gotIDs []int64
	for rows.Next() {
		var id, bucket int64
		var label stdsql.NullString
		var payload []byte
		if err := rows.Scan(&id, &bucket, &label, &payload); err != nil {
			_ = rows.Close()
			t.Fatalf("scan: %v", err)
		}
		gotIDs = append(gotIDs, id)
	}
	_ = rows.Close()
	wantDesc := []int64{27, 26, 25, 24, 23}
	if len(gotIDs) != len(wantDesc) {
		t.Fatalf("desc range got %v, want %v", gotIDs, wantDesc)
	}
	for i := range wantDesc {
		if gotIDs[i] != wantDesc[i] {
			t.Fatalf("desc range[%d] = %d, want %d (all=%v)", i, gotIDs[i], wantDesc[i], gotIDs)
		}
	}

	// 2. Reversed comparison operands ($1 <= id AND $2 > id) + table alias + column alias.
	rows, err = db.QueryContext(ctx, `SELECT t.id AS item_id, t.payload AS blob FROM items t WHERE $1 <= t.id AND $2 > t.id ORDER BY t.id`, int64(20), int64(23))
	if err != nil {
		t.Fatalf("aliased reversed-op query: %v", err)
	}
	cols, err := rows.Columns()
	if err != nil || len(cols) != 2 || cols[0] != "item_id" || cols[1] != "blob" {
		_ = rows.Close()
		t.Fatalf("cols = %v (err=%v), want [item_id blob]", cols, err)
	}
	gotIDs = gotIDs[:0]
	for rows.Next() {
		var id int64
		var blob []byte
		if err := rows.Scan(&id, &blob); err != nil {
			_ = rows.Close()
			t.Fatalf("scan alias: %v", err)
		}
		wantBlob := []byte(fmt.Sprintf("blob-%04d", id))
		if !bytes.Equal(blob, wantBlob) {
			_ = rows.Close()
			t.Fatalf("id=%d blob=%q want %q", id, blob, wantBlob)
		}
		gotIDs = append(gotIDs, id)
	}
	_ = rows.Close()
	if len(gotIDs) != 3 || gotIDs[0] != 20 || gotIDs[1] != 21 || gotIDs[2] != 22 {
		t.Fatalf("aliased reversed-op got %v, want [20 21 22]", gotIDs)
	}

	// 3. Empty range, LIMIT 0, point lookup with OFFSET 1, and NULL bound fallback.
	for _, tc := range []struct {
		name string
		sql  string
		args []any
	}{
		{"inverted_bounds", `SELECT id FROM items WHERE id >= $1 AND id <= $2`, []any{int64(50), int64(10)}},
		{"equal_exclusive", `SELECT id FROM items WHERE id >= $1 AND id < $2`, []any{int64(10), int64(10)}},
		{"limit_zero", `SELECT id FROM items WHERE id >= $1 AND id <= $2 LIMIT 0`, []any{int64(1), int64(10)}},
		{"point_offset_1", `SELECT id FROM items WHERE id = $1 OFFSET 1`, []any{int64(5)}},
		{"null_param", `SELECT id FROM items WHERE id = $1`, []any{nil}},
	} {
		r, err := db.QueryContext(ctx, tc.sql, tc.args...)
		if err != nil {
			t.Fatalf("%s query: %v", tc.name, err)
		}
		n := 0
		for r.Next() {
			n++
		}
		_ = r.Close()
		if n != 0 {
			t.Fatalf("%s returned %d rows, want 0", tc.name, n)
		}
	}

	// 4. DDL schema change safety: DROP + recreate with swapped column types.
	stmt, err := db.PrepareContext(ctx, `SELECT id, label FROM items WHERE id = $1`)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	defer stmt.Close()
	var id int64
	var label string
	if err := stmt.QueryRowContext(ctx, int64(5)).Scan(&id, &label); err != nil || id != 5 || label != "label-0005" {
		t.Fatalf("before DDL: id=%d label=%q err=%v", id, label, err)
	}
	if _, err := db.ExecContext(ctx, `DROP TABLE items`); err != nil {
		t.Fatalf("drop table: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE items (id BIGINT PRIMARY KEY, label BIGINT) ENGINE=row`); err != nil {
		t.Fatalf("recreate table: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO items (id, label) VALUES (5, 777)`); err != nil {
		t.Fatalf("reinsert: %v", err)
	}
	var newLabel int64
	if err := stmt.QueryRowContext(ctx, int64(5)).Scan(&id, &newLabel); err != nil || id != 5 || newLabel != 777 {
		t.Fatalf("after DDL: id=%d label=%d err=%v", id, newLabel, err)
	}
}

func TestPKFastPath_RespectsMaxScanDocs(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileFast, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	defer cleanup()

	mgr := collections.NewCollectionManager(backend)
	defer mgr.Close()
	db := stdsql.OpenDB(NewConnector(mgr, WithMaxScanDocs(5)))
	defer db.Close()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE t_scan (id BIGINT PRIMARY KEY, v BIGINT) ENGINE=row`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	for i := 1; i <= 20; i++ {
		if _, err := db.ExecContext(ctx, `INSERT INTO t_scan (id, v) VALUES ($1, $2)`, int64(i), int64(i*10)); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}

	rows, err := db.QueryContext(ctx, `SELECT id, v FROM t_scan WHERE id >= $1 AND id <= $2 ORDER BY id`, int64(1), int64(10))
	if err == nil {
		_ = rows.Close()
		t.Fatalf("expected ErrScanLimitExceeded, got nil")
	}
	if !errors.Is(err, query.ErrScanLimitExceeded) {
		t.Fatalf("got err=%v, want query.ErrScanLimitExceeded", err)
	}
}
