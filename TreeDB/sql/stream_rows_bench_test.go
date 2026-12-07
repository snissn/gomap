package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

func openStreamTestDB(tb testing.TB) (*stdsql.DB, *Connector, func()) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileFast, tb.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	conn := NewConnector(mgr)
	db := stdsql.OpenDB(conn)
	return db, conn, func() {
		_ = db.Close()
		_ = mgr.Close()
		_ = cleanup()
	}
}

func seedStreamRowsTable(tb testing.TB, db *stdsql.DB, n int) {
	tb.Helper()
	ctx := context.Background()
	_, err := db.ExecContext(ctx, `
		CREATE TABLE items (
			id BIGINT PRIMARY KEY,
			bucket BIGINT,
			score DOUBLE PRECISION,
			active BOOLEAN,
			label TEXT,
			payload BYTEA
		) ENGINE=row
	`)
	if err != nil {
		tb.Fatalf("create table: %v", err)
	}
	_, err = db.ExecContext(ctx, `CREATE INDEX idx_items_bucket ON items (bucket)`)
	if err != nil {
		tb.Fatalf("create index: %v", err)
	}
	stmt, err := db.PrepareContext(ctx, `INSERT INTO items (id, bucket, score, active, label, payload) VALUES ($1, $2, $3, $4, $5, $6)`)
	if err != nil {
		tb.Fatalf("prepare insert: %v", err)
	}
	defer stmt.Close()

	for i := 1; i <= n; i++ {
		var label any = fmt.Sprintf("label-%04d", i)
		var payload any = []byte(fmt.Sprintf("blob-%04d", i))
		var score any = float64(i) * 0.5
		if i%17 == 0 {
			label = nil
			payload = nil
			score = nil
		} else if i%13 == 0 {
			label = ""
			payload = []byte{}
		}
		if _, err := stmt.ExecContext(ctx, int64(i), int64(i%16), score, i%2 == 0, label, payload); err != nil {
			tb.Fatalf("insert row %d: %v", i, err)
		}
	}
}

func TestStreamedRows_ParityRange128SecondaryAndPoint(t *testing.T) {
	db, _, cleanup := openStreamTestDB(t)
	defer cleanup()

	const totalRows = 300
	seedStreamRowsTable(t, db, totalRows)
	ctx := context.Background()

	// 1. range128 (RoutePrimaryKeyRange): typed scan + RawBytes + NULL/empty handling.
	rangeStmt, err := db.PrepareContext(ctx, `SELECT id, bucket, score, active, label, payload FROM items WHERE id >= $1 AND id <= $2 ORDER BY id LIMIT 128`)
	if err != nil {
		t.Fatalf("prepare range128: %v", err)
	}
	defer rangeStmt.Close()

	for round := 0; round < 3; round++ {
		startID := int64(1 + round*50)
		endID := startID + 127
		rows, err := rangeStmt.QueryContext(ctx, startID, endID)
		if err != nil {
			t.Fatalf("round %d query range128: %v", round, err)
		}
		got := 0
		for rows.Next() {
			var (
				id      int64
				bucket  int64
				score   stdsql.NullFloat64
				active  bool
				label   stdsql.NullString
				payload stdsql.RawBytes
			)
			if err := rows.Scan(&id, &bucket, &score, &active, &label, &payload); err != nil {
				_ = rows.Close()
				t.Fatalf("round %d scan row %d: %v", round, got, err)
			}
			wantID := startID + int64(got)
			if id != wantID {
				_ = rows.Close()
				t.Fatalf("round %d row %d: id=%d want %d", round, got, id, wantID)
			}
			if bucket != wantID%16 {
				_ = rows.Close()
				t.Fatalf("round %d row %d: bucket=%d want %d", round, got, bucket, wantID%16)
			}
			if active != (wantID%2 == 0) {
				_ = rows.Close()
				t.Fatalf("round %d row %d: active=%v want %v", round, got, active, wantID%2 == 0)
			}
			if wantID%17 == 0 {
				if score.Valid || label.Valid || payload != nil {
					_ = rows.Close()
					t.Fatalf("round %d row %d (id=%d): expected NULLs, got score=%+v label=%+v payload=%v", round, got, wantID, score, label, payload)
				}
			} else if wantID%13 == 0 {
				if !score.Valid || math.Abs(score.Float64-float64(wantID)*0.5) > 1e-9 {
					_ = rows.Close()
					t.Fatalf("round %d id=%d: bad score %+v", round, wantID, score)
				}
				if !label.Valid || label.String != "" {
					_ = rows.Close()
					t.Fatalf("round %d id=%d: expected empty label, got %+v", round, wantID, label)
				}
				if len(payload) != 0 {
					_ = rows.Close()
					t.Fatalf("round %d id=%d: expected empty payload, got %q", round, wantID, payload)
				}
			} else {
				wantLabel := fmt.Sprintf("label-%04d", wantID)
				wantPayload := []byte(fmt.Sprintf("blob-%04d", wantID))
				if !label.Valid || label.String != wantLabel {
					_ = rows.Close()
					t.Fatalf("round %d id=%d: label=%+v want %q", round, wantID, label, wantLabel)
				}
				if !bytes.Equal(payload, wantPayload) {
					_ = rows.Close()
					t.Fatalf("round %d id=%d: payload=%q want %q", round, wantID, payload, wantPayload)
				}
			}
			got++
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			t.Fatalf("round %d rows.Err: %v", round, err)
		}
		if err := rows.Close(); err != nil {
			t.Fatalf("round %d rows.Close: %v", round, err)
		}
		if got != 128 {
			t.Fatalf("round %d: got %d rows, want 128", round, got)
		}
	}

	// 2. Scan into *any to verify exact Go runtime types (string vs []byte vs int64 vs float64 vs bool).
	var anyID, anyScore, anyActive, anyLabel, anyPayload any
	if err := db.QueryRowContext(ctx, `SELECT id, score, active, label, payload FROM items WHERE id = $1`, int64(2)).
		Scan(&anyID, &anyScore, &anyActive, &anyLabel, &anyPayload); err != nil {
		t.Fatalf("point *any scan: %v", err)
	}
	if v, ok := anyID.(int64); !ok || v != 2 {
		t.Fatalf("anyID = %T(%v), want int64(2)", anyID, anyID)
	}
	if v, ok := anyScore.(float64); !ok || v != 1.0 {
		t.Fatalf("anyScore = %T(%v), want float64(1)", anyScore, anyScore)
	}
	if v, ok := anyActive.(bool); !ok || !v {
		t.Fatalf("anyActive = %T(%v), want bool(true)", anyActive, anyActive)
	}
	if v, ok := anyLabel.(string); !ok || v != "label-0002" {
		t.Fatalf("anyLabel = %T(%v), want string(label-0002)", anyLabel, anyLabel)
	}
	if v, ok := anyPayload.([]byte); !ok || !bytes.Equal(v, []byte("blob-0002")) {
		t.Fatalf("anyPayload = %T(%v), want []byte(blob-0002)", anyPayload, anyPayload)
	}

	// 3. Point lookup miss returns 0 rows cleanly.
	err = db.QueryRowContext(ctx, `SELECT id FROM items WHERE id = $1`, int64(999999)).Scan(&anyID)
	if err != stdsql.ErrNoRows {
		t.Fatalf("point miss: got err=%v, want sql.ErrNoRows", err)
	}

	// 4. Secondary index scan (RouteIndexedRowScan).
	secRows, err := db.QueryContext(ctx, `SELECT id, label FROM items WHERE bucket = $1 ORDER BY id`, int64(5))
	if err != nil {
		t.Fatalf("secondary query: %v", err)
	}
	defer secRows.Close()
	secCount := 0
	var prevID int64
	for secRows.Next() {
		var id int64
		var label stdsql.NullString
		if err := secRows.Scan(&id, &label); err != nil {
			t.Fatalf("secondary scan: %v", err)
		}
		if id%16 != 5 {
			t.Fatalf("secondary row id=%d does not match bucket=5", id)
		}
		if id <= prevID {
			t.Fatalf("secondary rows not ordered: %d <= %d", id, prevID)
		}
		prevID = id
		secCount++
	}
	if err := secRows.Err(); err != nil {
		t.Fatalf("secondary rows.Err: %v", err)
	}
	if secCount == 0 {
		t.Fatalf("secondary query returned 0 rows")
	}
}

func TestStreamedRows_ConcurrentRawDriverRowsAndDoubleClose(t *testing.T) {
	db, conn, cleanup := openStreamTestDB(t)
	defer cleanup()
	seedStreamRowsTable(t, db, 20)

	ctx := context.Background()
	rawConn, err := conn.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer rawConn.Close()
	qc := rawConn.(driver.QueryerContext)

	// Open two driver.Rows simultaneously on the same *sqlConn; the second must
	// not clobber the first's reusable streamedRows buffers.
	r1, err := qc.QueryContext(ctx, `SELECT id, label FROM items WHERE id = 1`, nil)
	if err != nil {
		t.Fatalf("r1 query: %v", err)
	}
	r2, err := qc.QueryContext(ctx, `SELECT id, label FROM items WHERE id = 2`, nil)
	if err != nil {
		_ = r1.Close()
		t.Fatalf("r2 query: %v", err)
	}

	dest1 := make([]driver.Value, 2)
	dest2 := make([]driver.Value, 2)
	if err := r1.Next(dest1); err != nil {
		t.Fatalf("r1.Next: %v", err)
	}
	if err := r2.Next(dest2); err != nil {
		t.Fatalf("r2.Next: %v", err)
	}
	if dest1[0] != int64(1) || dest1[1] != "label-0001" {
		t.Fatalf("r1 got %v, want [1 label-0001]", dest1)
	}
	if dest2[0] != int64(2) || dest2[1] != "label-0002" {
		t.Fatalf("r2 got %v, want [2 label-0002]", dest2)
	}

	// Double-close must be idempotent and Next after Close must return io.EOF.
	if err := r1.Close(); err != nil {
		t.Fatalf("r1.Close #1: %v", err)
	}
	if err := r1.Close(); err != nil {
		t.Fatalf("r1.Close #2: %v", err)
	}
	if err := r1.Next(dest1); err != io.EOF {
		t.Fatalf("r1.Next after Close: got %v, want io.EOF", err)
	}
	if err := r2.Close(); err != nil {
		t.Fatalf("r2.Close: %v", err)
	}

	// Subsequent query reuses conn.streamRows cleanly.
	r3, err := qc.QueryContext(ctx, `SELECT id, label FROM items WHERE id = 3`, nil)
	if err != nil {
		t.Fatalf("r3 query: %v", err)
	}
	defer r3.Close()
	if err := r3.Next(dest1); err != nil {
		t.Fatalf("r3.Next: %v", err)
	}
	if dest1[0] != int64(3) || dest1[1] != "label-0003" {
		t.Fatalf("r3 got %v, want [3 label-0003]", dest1)
	}
}

func BenchmarkNativeSQLRange128(b *testing.B) {
	db, _, cleanup := openStreamTestDB(b)
	defer cleanup()

	ctx := context.Background()
	_, err := db.ExecContext(ctx, `
		CREATE TABLE sbtest (
			id BIGINT PRIMARY KEY,
			k BIGINT,
			c TEXT,
			pad TEXT
		) ENGINE=row
	`)
	if err != nil {
		b.Fatalf("create table: %v", err)
	}
	ins, err := db.PrepareContext(ctx, `INSERT INTO sbtest (id, k, c, pad) VALUES ($1, $2, $3, $4)`)
	if err != nil {
		b.Fatalf("prepare insert: %v", err)
	}
	cVal := strings.Repeat("c", 64)
	padVal := strings.Repeat("p", 48)
	const nRows = 2048
	for i := 1; i <= nRows; i++ {
		if _, err := ins.ExecContext(ctx, int64(i), int64(i*7), cVal, padVal); err != nil {
			b.Fatalf("insert %d: %v", i, err)
		}
	}
	_ = ins.Close()

	stmt, err := db.PrepareContext(ctx, `SELECT id, k, c, pad FROM sbtest WHERE id >= $1 AND id <= $2 ORDER BY id LIMIT 128`)
	if err != nil {
		b.Fatalf("prepare select: %v", err)
	}
	defer stmt.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := int64(1 + (i*17)%(nRows-128))
		rows, err := stmt.QueryContext(ctx, start, start+127)
		if err != nil {
			b.Fatalf("query: %v", err)
		}
		count := 0
		for rows.Next() {
			var id, k int64
			var c, pad string
			if err := rows.Scan(&id, &k, &c, &pad); err != nil {
				_ = rows.Close()
				b.Fatalf("scan: %v", err)
			}
			count++
		}
		if err := rows.Close(); err != nil {
			b.Fatalf("close: %v", err)
		}
		if count != 128 {
			b.Fatalf("got %d rows, want 128", count)
		}
	}
}

func BenchmarkNativeSQLPoint(b *testing.B) {
	db, _, cleanup := openStreamTestDB(b)
	defer cleanup()

	ctx := context.Background()
	_, err := db.ExecContext(ctx, `CREATE TABLE kv (id BIGINT PRIMARY KEY, val TEXT) ENGINE=row`)
	if err != nil {
		b.Fatalf("create table: %v", err)
	}
	ins, err := db.PrepareContext(ctx, `INSERT INTO kv (id, val) VALUES ($1, $2)`)
	if err != nil {
		b.Fatalf("prepare insert: %v", err)
	}
	const nRows = 1024
	for i := 1; i <= nRows; i++ {
		if _, err := ins.ExecContext(ctx, int64(i), fmt.Sprintf("value-%06d", i)); err != nil {
			b.Fatalf("insert %d: %v", i, err)
		}
	}
	_ = ins.Close()

	stmt, err := db.PrepareContext(ctx, `SELECT id, val FROM kv WHERE id = $1`)
	if err != nil {
		b.Fatalf("prepare select: %v", err)
	}
	defer stmt.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := int64(1 + i%nRows)
		var gotID int64
		var gotVal string
		if err := stmt.QueryRowContext(ctx, id).Scan(&gotID, &gotVal); err != nil {
			b.Fatalf("scan: %v", err)
		}
		if gotID != id {
			b.Fatalf("got id=%d want %d", gotID, id)
		}
	}
}

func TestStreamedRows_EnforcesMaxMemoryBytes(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileFast, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	defer cleanup()

	mgr := collections.NewCollectionManager(backend)
	conn := NewConnector(mgr, WithMaxMemoryBytes(4096))
	db := stdsql.OpenDB(conn)
	defer db.Close()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE kv_mem (id BIGINT PRIMARY KEY, val TEXT) ENGINE=row`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	payload := strings.Repeat("x", 1024)
	for i := 1; i <= 100; i++ {
		if _, err := db.ExecContext(ctx, `INSERT INTO kv_mem (id, val) VALUES ($1, $2)`, int64(i), payload); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}

	rows, err := db.QueryContext(ctx, `SELECT id, val FROM kv_mem WHERE id BETWEEN 1 AND 100`)
	if err == nil {
		_ = rows.Close()
		t.Fatalf("expected query.ErrMemoryLimitExceeded for 100x1KiB range query under 4096-byte budget, got nil")
	}
	if !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected query.ErrMemoryLimitExceeded, got %v", err)
	}

	// A small 2-row query within the 4096-byte budget must still succeed.
	rows, err = db.QueryContext(ctx, `SELECT id, val FROM kv_mem WHERE id BETWEEN 1 AND 2`)
	if err != nil {
		t.Fatalf("2-row query under 4096-byte budget failed: %v", err)
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var id int64
		var val string
		if err := rows.Scan(&id, &val); err != nil {
			t.Fatalf("scan: %v", err)
		}
		n++
	}
	if n != 2 {
		t.Fatalf("got %d rows, want 2", n)
	}
}
