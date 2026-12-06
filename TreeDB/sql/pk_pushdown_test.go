package sql_test

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"testing"
	"unicode/utf8"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func TestEncodeRowPrimaryKeyID_OrderPreservingAndUTF8(t *testing.T) {
	t.Run("int64", func(t *testing.T) {
		col := collections.RowColumnDef{Name: "id", Type: collections.RowColInt64, PrimaryKey: true}
		vals := []int64{math.MinInt64, -100000, -100, -10, -2, -1, 0, 1, 2, 10, 100, 100000, math.MaxInt64}
		var prev []byte
		for i, v := range vals {
			enc, err := tdbsql.EncodeRowPrimaryKeyID(col, collections.RowInt64(v))
			if err != nil {
				t.Fatalf("EncodeRowPrimaryKeyID(%d): %v", v, err)
			}
			if !utf8.Valid(enc) {
				t.Fatalf("encoded int64 %d is not valid UTF-8: %x", v, enc)
			}
			if i > 0 && bytes.Compare(prev, enc) >= 0 {
				t.Fatalf("order violated between %d (%q) and %d (%q)", vals[i-1], string(prev), v, string(enc))
			}
			prev = enc
		}
	})

	t.Run("uint64", func(t *testing.T) {
		col := collections.RowColumnDef{Name: "id", Type: collections.RowColUint64, PrimaryKey: true}
		vals := []uint64{0, 1, 2, 10, 100, math.MaxInt64, math.MaxInt64 + 1, math.MaxUint64}
		var prev []byte
		for i, v := range vals {
			enc, err := tdbsql.EncodeRowPrimaryKeyID(col, collections.RowUint64(v))
			if err != nil {
				t.Fatalf("EncodeRowPrimaryKeyID(%d): %v", v, err)
			}
			if !utf8.Valid(enc) {
				t.Fatalf("encoded uint64 %d is not valid UTF-8: %x", v, enc)
			}
			if i > 0 && bytes.Compare(prev, enc) >= 0 {
				t.Fatalf("order violated between %d (%q) and %d (%q)", vals[i-1], string(prev), v, string(enc))
			}
			prev = enc
		}
	})

	t.Run("float64", func(t *testing.T) {
		col := collections.RowColumnDef{Name: "id", Type: collections.RowColFloat64, PrimaryKey: true}
		negZero, err := tdbsql.EncodeRowPrimaryKeyID(col, collections.RowFloat64(math.Copysign(0, -1)))
		if err != nil {
			t.Fatalf("EncodeRowPrimaryKeyID(-0.0): %v", err)
		}
		posZero, err := tdbsql.EncodeRowPrimaryKeyID(col, collections.RowFloat64(0.0))
		if err != nil {
			t.Fatalf("EncodeRowPrimaryKeyID(+0.0): %v", err)
		}
		if !bytes.Equal(negZero, posZero) {
			t.Fatalf("-0.0 (%q) != +0.0 (%q)", string(negZero), string(posZero))
		}
		vals := []float64{-1e100, -10.5, -2.0, -1.0, -1e-100, 0.0, 1e-100, 1.0, 2.0, 10.5, 1e100}
		var prev []byte
		for i, v := range vals {
			enc, err := tdbsql.EncodeRowPrimaryKeyID(col, collections.RowFloat64(v))
			if err != nil {
				t.Fatalf("EncodeRowPrimaryKeyID(%g): %v", v, err)
			}
			if !utf8.Valid(enc) {
				t.Fatalf("encoded float64 %g is not valid UTF-8: %x", v, enc)
			}
			if i > 0 && bytes.Compare(prev, enc) >= 0 {
				t.Fatalf("order violated between %g (%q) and %g (%q)", vals[i-1], string(prev), v, string(enc))
			}
			prev = enc
		}
	})
}

func TestSQLPrimaryKeyPushdown_SelectRoutesAndSecondaryIndexPreservation(t *testing.T) {
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE items (id BIGINT NOT NULL PRIMARY KEY, bucket BIGINT NOT NULL, payload TEXT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE items: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_bucket ON items (bucket, id)`); err != nil {
		t.Fatalf("CREATE INDEX idx_bucket: %v", err)
	}

	const nRows = 512
	for i := -16; i < nRows-16; i++ {
		b := int64(((i % 16) + 16) % 16)
		if _, err := db.Exec(`INSERT INTO items (id, bucket, payload) VALUES ($1, $2, $3)`, int64(i), b, fmt.Sprintf("p_%d", i)); err != nil {
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}

	col, err := mgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	ctx := context.Background()

	compileAndExec := func(sqlText string, params ...tdbsql.ParamValue) (*query.QueryResult, query.ExplainPlan) {
		t.Helper()
		stmt, err := tdbsql.Parse(sqlText)
		if err != nil {
			t.Fatalf("Parse(%q): %v", sqlText, err)
		}
		sel, ok := stmt.(*tdbsql.SelectStmt)
		if !ok {
			t.Fatalf("expected SelectStmt for %q", sqlText)
		}
		cs, err := tdbsql.CompileSelect(col, mgr, sel, params, query.QueryOptions{})
		if err != nil {
			t.Fatalf("CompileSelect(%q): %v", sqlText, err)
		}
		exp := cs.Plan.Explain()
		res, err := cs.Plan.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute(%q): %v", sqlText, err)
		}
		return res, exp
	}

	// 1. Point lookup: WHERE id = $1 -> RoutePrimaryKeyRange, PrimaryDocsRead == 1.
	t.Run("point_eq", func(t *testing.T) {
		for _, q := range []string{
			`SELECT id, bucket, payload FROM items WHERE id = $1`,
			`SELECT id, bucket, payload FROM items WHERE $1 = id`,
			`SELECT x.id, x.bucket, x.payload FROM items AS x WHERE x.id = $1`,
			`SELECT id, bucket, payload FROM items WHERE id IN ($1)`,
		} {
			res, exp := compileAndExec(q, tdbsql.ParamValue{Val: query.Int64Value(42)})
			if exp.Route != query.RoutePrimaryKeyRange {
				t.Fatalf("%q: route=%s want %s", q, exp.Route, query.RoutePrimaryKeyRange)
			}
			if res.Stats.PrimaryDocsRead != 1 {
				t.Fatalf("%q: PrimaryDocsRead=%d want 1", q, res.Stats.PrimaryDocsRead)
			}
			if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != 42 || res.Rows[0].Values[2].AsString() != "p_42" {
				t.Fatalf("%q: unexpected rows %+v", q, res.Rows)
			}
		}
	})

	// 2. Missing key point lookup -> RoutePrimaryKeyRange, PrimaryDocsRead == 0.
	t.Run("point_missing", func(t *testing.T) {
		res, exp := compileAndExec(`SELECT id, bucket, payload FROM items WHERE id = $1`, tdbsql.ParamValue{Val: query.Int64Value(999999)})
		if exp.Route != query.RoutePrimaryKeyRange {
			t.Fatalf("route=%s want %s", exp.Route, query.RoutePrimaryKeyRange)
		}
		if res.Stats.PrimaryDocsRead != 0 || len(res.Rows) != 0 {
			t.Fatalf("got read=%d rows=%d, want 0/0", res.Stats.PrimaryDocsRead, len(res.Rows))
		}
	})

	// 3. Range scan spanning negative -> positive integers with ORDER BY id ASC & DESC.
	t.Run("range_asc_desc_negative_to_positive", func(t *testing.T) {
		resAsc, expAsc := compileAndExec(
			`SELECT id, payload FROM items WHERE id >= $1 AND id < $2 ORDER BY id`,
			tdbsql.ParamValue{Val: query.Int64Value(-3)},
			tdbsql.ParamValue{Val: query.Int64Value(5)},
		)
		if expAsc.Route != query.RoutePrimaryKeyRange {
			t.Fatalf("asc route=%s want %s", expAsc.Route, query.RoutePrimaryKeyRange)
		}
		if resAsc.Stats.PrimaryDocsRead != 8 || len(resAsc.Rows) != 8 {
			t.Fatalf("asc read=%d rows=%d want 8/8", resAsc.Stats.PrimaryDocsRead, len(resAsc.Rows))
		}
		for i := 0; i < 8; i++ {
			want := int64(-3 + i)
			if resAsc.Rows[i].Values[0].I64 != want {
				t.Fatalf("asc row[%d] id=%d want %d", i, resAsc.Rows[i].Values[0].I64, want)
			}
		}

		resDesc, expDesc := compileAndExec(
			`SELECT id, payload FROM items WHERE id BETWEEN $1 AND $2 ORDER BY id DESC`,
			tdbsql.ParamValue{Val: query.Int64Value(-2)},
			tdbsql.ParamValue{Val: query.Int64Value(3)},
		)
		if expDesc.Route != query.RoutePrimaryKeyRange {
			t.Fatalf("desc route=%s want %s", expDesc.Route, query.RoutePrimaryKeyRange)
		}
		if resDesc.Stats.PrimaryDocsRead != 6 || len(resDesc.Rows) != 6 {
			t.Fatalf("desc read=%d rows=%d want 6/6", resDesc.Stats.PrimaryDocsRead, len(resDesc.Rows))
		}
		for i := 0; i < 6; i++ {
			want := int64(3 - i)
			if resDesc.Rows[i].Values[0].I64 != want {
				t.Fatalf("desc row[%d] id=%d want %d", i, resDesc.Rows[i].Values[0].I64, want)
			}
		}
	})

	// 4. Secondary index queries MUST NOT be hijacked by PK range pushdown.
	t.Run("secondary_index_preserved", func(t *testing.T) {
		resKeyOnly, expKeyOnly := compileAndExec(
			`SELECT id, bucket FROM items WHERE bucket = $1 AND id >= $2 AND id < $3 ORDER BY id`,
			tdbsql.ParamValue{Val: query.Int64Value(3)},
			tdbsql.ParamValue{Val: query.Int64Value(0)},
			tdbsql.ParamValue{Val: query.Int64Value(64)},
		)
		if expKeyOnly.Route != query.RouteIndexedRowScan {
			t.Fatalf("secondary_keyonly route=%s want %s", expKeyOnly.Route, query.RouteIndexedRowScan)
		}
		if len(resKeyOnly.Rows) != 4 {
			t.Fatalf("secondary_keyonly rows=%d want 4", len(resKeyOnly.Rows))
		}

		resIdx, expIdx := compileAndExec(
			`SELECT id, bucket, payload FROM items WHERE bucket = $1 AND id >= $2 AND id < $3 ORDER BY id`,
			tdbsql.ParamValue{Val: query.Int64Value(3)},
			tdbsql.ParamValue{Val: query.Int64Value(0)},
			tdbsql.ParamValue{Val: query.Int64Value(64)},
		)
		if expIdx.Route != query.RouteIndexedRowScan {
			t.Fatalf("secondary route=%s want %s", expIdx.Route, query.RouteIndexedRowScan)
		}
		if len(resIdx.Rows) != 4 {
			t.Fatalf("secondary rows=%d want 4", len(resIdx.Rows))
		}

		// Point PK equality + secondary predicate STILL uses RoutePrimaryKeyRange (reads 1 doc!).
		resEqSec, expEqSec := compileAndExec(
			`SELECT id, bucket, payload FROM items WHERE id = $1 AND bucket = $2`,
			tdbsql.ParamValue{Val: query.Int64Value(19)},
			tdbsql.ParamValue{Val: query.Int64Value(3)},
		)
		if expEqSec.Route != query.RoutePrimaryKeyRange {
			t.Fatalf("point+sec route=%s want %s", expEqSec.Route, query.RoutePrimaryKeyRange)
		}
		if resEqSec.Stats.PrimaryDocsRead != 1 || len(resEqSec.Rows) != 1 {
			t.Fatalf("point+sec read=%d rows=%d want 1/1", resEqSec.Stats.PrimaryDocsRead, len(resEqSec.Rows))
		}
	})

	// 5. Edge cases: NULL, non-integer float, string mismatch, empty inverted range.
	t.Run("edge_cases_sql_semantics", func(t *testing.T) {
		var cnt int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM items WHERE id = NULL`).Scan(&cnt); err != nil || cnt != 0 {
			t.Fatalf("WHERE id = NULL: cnt=%d err=%v, want 0/nil", cnt, err)
		}
		if err := db.QueryRow(`SELECT COUNT(*) FROM items WHERE id = 1.5`).Scan(&cnt); err != nil || cnt != 0 {
			t.Fatalf("WHERE id = 1.5: cnt=%d err=%v, want 0/nil", cnt, err)
		}
		if err := db.QueryRow(`SELECT COUNT(*) FROM items WHERE id = 'not-an-int'`).Scan(&cnt); err != nil || cnt != 0 {
			t.Fatalf("WHERE id = 'not-an-int': cnt=%d err=%v, want 0/nil", cnt, err)
		}
		resEmpty, expEmpty := compileAndExec(
			`SELECT id FROM items WHERE id >= $1 AND id < $2`,
			tdbsql.ParamValue{Val: query.Int64Value(50)},
			tdbsql.ParamValue{Val: query.Int64Value(10)},
		)
		if expEmpty.Route != query.RoutePrimaryKeyRange || resEmpty.Stats.PrimaryDocsRead != 0 || len(resEmpty.Rows) != 0 {
			t.Fatalf("empty range: route=%s read=%d rows=%d", expEmpty.Route, resEmpty.Stats.PrimaryDocsRead, len(resEmpty.Rows))
		}
	})
}

func TestSQLPrimaryKeyPushdown_PointUpdateDeleteAndTxn(t *testing.T) {
	mgr, cleanup := openCommandWALTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE kv (id BIGINT NOT NULL PRIMARY KEY, bucket BIGINT NOT NULL, val TEXT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE kv: %v", err)
	}
	for i := int64(-5); i < 20; i++ {
		if _, err := db.Exec(`INSERT INTO kv (id, bucket, val) VALUES ($1, $2, $3)`, i, i%3, fmt.Sprintf("v%d", i)); err != nil {
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}

	// Non-tx point UPDATE by PK.
	res, err := db.Exec(`UPDATE kv SET val = $2 WHERE id = $1`, int64(-2), "updated_neg2")
	if err != nil {
		t.Fatalf("UPDATE id=-2: %v", err)
	}
	if aff, _ := res.RowsAffected(); aff != 1 {
		t.Fatalf("UPDATE id=-2 affected=%d want 1", aff)
	}
	var got string
	if err := db.QueryRow(`SELECT val FROM kv WHERE id = $1`, int64(-2)).Scan(&got); err != nil || got != "updated_neg2" {
		t.Fatalf("SELECT id=-2 got=%q err=%v want updated_neg2", got, err)
	}

	// Residual predicate on UPDATE must still be honored (not skipped by point fast path).
	res, err = db.Exec(`UPDATE kv SET val = 'wrong' WHERE id = $1 AND bucket = 999`, int64(3))
	if err != nil {
		t.Fatalf("UPDATE residual: %v", err)
	}
	if aff, _ := res.RowsAffected(); aff != 0 {
		t.Fatalf("UPDATE residual affected=%d want 0", aff)
	}

	// Non-tx point DELETE by PK (existing and missing).
	res, err = db.Exec(`DELETE FROM kv WHERE id = $1`, int64(-2))
	if err != nil {
		t.Fatalf("DELETE id=-2: %v", err)
	}
	if aff, _ := res.RowsAffected(); aff != 1 {
		t.Fatalf("DELETE id=-2 affected=%d want 1", aff)
	}
	res, err = db.Exec(`DELETE FROM kv WHERE id = $1`, int64(99999))
	if err != nil {
		t.Fatalf("DELETE missing: %v", err)
	}
	if aff, _ := res.RowsAffected(); aff != 0 {
		t.Fatalf("DELETE missing affected=%d want 0", aff)
	}

	// Transactional point SELECT / UPDATE / DELETE with RYOW on _id.
	if _, err := db.Exec(`CREATE TABLE kv_tx WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE kv_tx: %v", err)
	}
	for i := int64(1); i <= 10; i++ {
		if _, err := db.Exec(`INSERT INTO kv_tx (_id, val) VALUES ($1, $2)`, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatalf("INSERT kv_tx %d: %v", i, err)
		}
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if err := tx.QueryRow(`SELECT val FROM kv_tx WHERE _id = $1`, "k5").Scan(&got); err != nil || got != "v5" {
		t.Fatalf("tx SELECT _id=k5 got=%q err=%v want v5", got, err)
	}
	if _, err := tx.Exec(`UPDATE kv_tx SET val = $2 WHERE _id = $1`, "k5", "tx_v5"); err != nil {
		t.Fatalf("tx UPDATE _id=k5: %v", err)
	}
	if err := tx.QueryRow(`SELECT val FROM kv_tx WHERE _id = $1`, "k5").Scan(&got); err != nil || got != "tx_v5" {
		t.Fatalf("tx RYOW SELECT _id=k5 got=%q err=%v want tx_v5", got, err)
	}
	if res, err := tx.Exec(`DELETE FROM kv_tx WHERE _id = $1`, "k6"); err != nil {
		t.Fatalf("tx DELETE _id=k6: %v", err)
	} else if aff, _ := res.RowsAffected(); aff != 1 {
		t.Fatalf("tx DELETE _id=k6 affected=%d want 1", aff)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	if err := db.QueryRow(`SELECT val FROM kv_tx WHERE _id = $1`, "k5").Scan(&got); err != nil || got != "tx_v5" {
		t.Fatalf("post-commit SELECT _id=k5 got=%q err=%v want tx_v5", got, err)
	}
	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM kv_tx WHERE _id = $1`, "k6").Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("post-commit SELECT _id=k6 cnt=%d err=%v want 0", cnt, err)
	}
}
