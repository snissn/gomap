package sql_test

import (
	"context"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func TestSQLRowSchemaUpdateUint64Literal(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openCommandWALTestManager(t, t.TempDir())
	defer cleanup()

	db := tdbsql.OpenDB(mgr)
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TABLE u64_upd (id INT64 PRIMARY KEY, u UINT64, f DOUBLE) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO u64_upd (id, u, f) VALUES (1, 10, 1.5)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE u64_upd SET u = 9223372036854775808, f = 9223372036854775808 WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE with uint64 literal: %v", err)
	}

	var gotU uint64
	var gotF float64
	if err := db.QueryRowContext(ctx, `SELECT u, f FROM u64_upd WHERE id = 1`).Scan(&gotU, &gotF); err != nil {
		t.Fatalf("SELECT: %v", err)
	}
	const wantU uint64 = 9223372036854775808
	if gotU != wantU {
		t.Fatalf("got u=%d, want %d", gotU, wantU)
	}
	if gotF != float64(wantU) {
		t.Fatalf("got f=%v, want %v", gotF, float64(wantU))
	}
}

func TestSQLRowSchemaUpdateUint64IncrementAndJSONExtract(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openCommandWALTestManager(t, t.TempDir())
	defer cleanup()

	db := tdbsql.OpenDB(mgr)
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TABLE u64_inc (id INT64 PRIMARY KEY, u UINT64, f DOUBLE) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO u64_inc (id, u, f) VALUES (1, 9223372036854775808, 1.0)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE u64_inc SET f = f + 9223372036854775808 WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE f = f + uint64: %v", err)
	}

	var gotF float64
	var gotExtract uint64
	if err := db.QueryRowContext(ctx, `SELECT f, JSON_EXTRACT(u, '$') FROM u64_inc WHERE id = 1`).Scan(&gotF, &gotExtract); err != nil {
		t.Fatalf("SELECT: %v", err)
	}
	const wantU uint64 = 9223372036854775808
	if gotF != float64(wantU)+1.0 {
		t.Fatalf("got f=%v, want %v", gotF, float64(wantU)+1.0)
	}
	if gotExtract != wantU {
		t.Fatalf("got JSON_EXTRACT(u, '$')=%d, want %d", gotExtract, wantU)
	}
}

func TestSQLCoveringDistinctDoubleVsUint64TypeParity(t *testing.T) {
	ctx := context.Background()
	rawDB, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), Durability: backenddb.DurabilityWALOffRelaxed})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer rawDB.Close()
	mgr := collections.NewCollectionManager(rawDB)
	defer mgr.Close()

	db := tdbsql.OpenDB(mgr)
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TABLE cov_types (id INT64 PRIMARY KEY, f DOUBLE, u UINT64) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE INDEX idx_f ON cov_types (f)`); err != nil {
		t.Fatalf("CREATE INDEX idx_f: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE INDEX idx_u ON cov_types (u)`); err != nil {
		t.Fatalf("CREATE INDEX idx_u: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO cov_types (id, f, u) VALUES (1, 9223372036854775808.0, 9223372036854775808)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	var gotF any
	if err := db.QueryRowContext(ctx, `SELECT DISTINCT f FROM cov_types`).Scan(&gotF); err != nil {
		t.Fatalf("SELECT DISTINCT f: %v", err)
	}
	fv, ok := gotF.(float64)
	if !ok || fv != 9223372036854775808.0 {
		t.Fatalf("SELECT DISTINCT f returned %T(%v), want float64(9223372036854775808)", gotF, gotF)
	}

	var gotU uint64
	if err := db.QueryRowContext(ctx, `SELECT DISTINCT u FROM cov_types`).Scan(&gotU); err != nil {
		t.Fatalf("SELECT DISTINCT u: %v", err)
	}
	if gotU != 9223372036854775808 {
		t.Fatalf("SELECT DISTINCT u returned %d, want 9223372036854775808", gotU)
	}
}

func TestSQLJSONDocumentUint64LiteralParity(t *testing.T) {
	ctx := context.Background()
	rawDB, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), Durability: backenddb.DurabilityWALOffRelaxed})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer rawDB.Close()
	mgr := collections.NewCollectionManager(rawDB)
	defer mgr.Close()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "json_u64_f5",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		Indexes: []collections.IndexDefinition{
			{Name: "idx_n", Field: "n", ValueType: collections.IndexValueBSONOrderedV2},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	db := tdbsql.OpenDB(mgr)
	defer db.Close()

	if _, err := db.ExecContext(ctx, `INSERT INTO json_u64_f5 (_id, n) VALUES ('1', 9223372036854775809)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	var cnt int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM json_u64_f5 WHERE n = 9223372036854775809`).Scan(&cnt); err != nil {
		t.Fatalf("SELECT COUNT(*): %v", err)
	}
	if cnt != 1 {
		t.Fatalf("got COUNT(*)=%d, want 1", cnt)
	}
	var gotN uint64
	if err := db.QueryRowContext(ctx, `SELECT n FROM json_u64_f5 WHERE n = 9223372036854775809`).Scan(&gotN); err != nil {
		t.Fatalf("SELECT n: %v", err)
	}
	if gotN != 9223372036854775809 {
		t.Fatalf("got n=%d, want 9223372036854775809", gotN)
	}
	col, err := mgr.OpenCollection("json_u64_f5")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("2"), []byte(`{"n":9223372036854775809.0}`)); err != nil {
		t.Fatalf("Insert decimal .0 JSON: %v", err)
	}
	var cntFloat int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM json_u64_f5 WHERE n = 9223372036854775808`).Scan(&cntFloat); err != nil {
		t.Fatalf("SELECT COUNT(*) decimal .0: %v", err)
	}
	if cntFloat != 1 {
		t.Fatalf("got COUNT(*)=%d for 9223372036854775809.0 == 9223372036854775808, want 1", cntFloat)
	}
	if _, err := db.ExecContext(ctx, `UPDATE json_u64_f5 SET n = n + 0 WHERE _id = '1'`); err != nil {
		t.Fatalf("UPDATE json_u64_f5 n = n + 0: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT n FROM json_u64_f5 WHERE _id = '1'`).Scan(&gotN); err != nil {
		t.Fatalf("SELECT n after n + 0: %v", err)
	}
	if gotN != 9223372036854775809 {
		t.Fatalf("got n=%d after n + 0, want 9223372036854775809", gotN)
	}
	if _, err := db.ExecContext(ctx, `UPDATE json_u64_f5 SET n = n + 4096 WHERE _id = '1'`); err != nil {
		t.Fatalf("UPDATE json_u64_f5 n = n + 4096: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT n FROM json_u64_f5 WHERE _id = '1'`).Scan(&gotN); err != nil {
		t.Fatalf("SELECT n after n + 4096: %v", err)
	}
	if gotN != 9223372036854775809+4096 {
		t.Fatalf("got n=%d after n + 4096, want %d", gotN, uint64(9223372036854775809+4096))
	}
}

func TestSQLBSONDocumentUint64InsertAndUpdate(t *testing.T) {
	ctx := context.Background()
	rawDB, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), Durability: backenddb.DurabilityWALOffRelaxed})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer rawDB.Close()
	mgr := collections.NewCollectionManager(rawDB)
	defer mgr.Close()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "bson_u64_f5",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	db := tdbsql.OpenDB(mgr)
	defer db.Close()

	if _, err := db.ExecContext(ctx, `INSERT INTO bson_u64_f5 (_id, n) VALUES ('a', 9223372036854775809)`); err != nil {
		t.Fatalf("INSERT into BSON collection: %v", err)
	}
	var cntMatch, cntMiss int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM bson_u64_f5 WHERE n = 9223372036854775809`).Scan(&cntMatch); err != nil {
		t.Fatalf("SELECT COUNT(*) exact match: %v", err)
	}
	if cntMatch != 1 {
		t.Fatalf("got COUNT(*)=%d for exact uint64 match, want 1", cntMatch)
	}
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM bson_u64_f5 WHERE n = 9223372036854775808`).Scan(&cntMiss); err != nil {
		t.Fatalf("SELECT COUNT(*) neighbor: %v", err)
	}
	if cntMiss != 0 {
		t.Fatalf("got COUNT(*)=%d for neighbor 9223372036854775808, want 0", cntMiss)
	}
	if _, err := db.ExecContext(ctx, `UPDATE bson_u64_f5 SET n = 9223372036854775809 WHERE _id = 'a'`); err != nil {
		t.Fatalf("UPDATE BSON collection: %v", err)
	}
	var got uint64
	if err := db.QueryRowContext(ctx, `SELECT n FROM bson_u64_f5 WHERE _id = 'a'`).Scan(&got); err != nil {
		t.Fatalf("SELECT n from BSON collection: %v", err)
	}
	if got != 9223372036854775809 {
		t.Fatalf("got n=%d, want 9223372036854775809", got)
	}
	if _, err := db.ExecContext(ctx, `UPDATE bson_u64_f5 SET n = n + 4096 WHERE _id = 'a'`); err != nil {
		t.Fatalf("UPDATE BSON Decimal128 increment: %v", err)
	}
	const wantInc uint64 = 9223372036854775809 + 4096
	var gotJoin uint64
	if err := db.QueryRowContext(ctx, `SELECT a.n FROM bson_u64_f5 a JOIN bson_u64_f5 z ON a._id = z._id`).Scan(&gotJoin); err != nil {
		t.Fatalf("SELECT BSON self-join: %v", err)
	}
	if gotJoin != wantInc {
		t.Fatalf("got join n=%d, want %d", gotJoin, wantInc)
	}
}

func TestSQLTemplateV1DocumentUint64Increment(t *testing.T) {
	ctx := context.Background()
	rawDB, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), Durability: backenddb.DurabilityWALOffRelaxed})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer rawDB.Close()
	mgr := collections.NewCollectionManager(rawDB)
	defer mgr.Close()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "tv1_u64_inc_f5",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	db := tdbsql.OpenDB(mgr)
	defer db.Close()

	if _, err := db.ExecContext(ctx, `INSERT INTO tv1_u64_inc_f5 (_id, n) VALUES ('a', 9223372036854775809)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE tv1_u64_inc_f5 SET n = n + 4096 WHERE _id = 'a'`); err != nil {
		t.Fatalf("UPDATE +4096: %v", err)
	}
	const wantAfterAdd uint64 = 9223372036854775809 + 4096
	var got uint64
	if err := db.QueryRowContext(ctx, `SELECT n FROM tv1_u64_inc_f5 WHERE _id = 'a'`).Scan(&got); err != nil {
		t.Fatalf("SELECT after +4096: %v", err)
	}
	if got != wantAfterAdd {
		t.Fatalf("got n=%d after +4096, want %d", got, wantAfterAdd)
	}
	if _, err := db.ExecContext(ctx, `UPDATE tv1_u64_inc_f5 SET n = n - 10 WHERE _id = 'a'`); err != nil {
		t.Fatalf("UPDATE -10: %v", err)
	}
	const wantAfterSub uint64 = wantAfterAdd - 10
	if err := db.QueryRowContext(ctx, `SELECT n FROM tv1_u64_inc_f5 WHERE _id = 'a'`).Scan(&got); err != nil {
		t.Fatalf("SELECT after -10: %v", err)
	}
	if got != wantAfterSub {
		t.Fatalf("got n=%d after -10, want %d", got, wantAfterSub)
	}
}

func TestSQLUpdateUint64DeltaPreservesPrecisionAcrossFormats(t *testing.T) {
	const delta uint64 = 9223372036854775809
	formats := []struct {
		name string
		fmt  collections.DocumentFormat
	}{
		{"json", collections.DocumentFormatJSON},
		{"bson", collections.DocumentFormatBSON},
		{"template_v1", collections.DocumentFormatTemplateV1},
	}
	for _, tc := range formats {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			rawDB, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), Durability: backenddb.DurabilityWALOffRelaxed})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer rawDB.Close()
			mgr := collections.NewCollectionManager(rawDB)
			defer mgr.Close()
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    "u64_delta_f5",
				Options: collections.CollectionOptions{DocumentFormat: tc.fmt},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			db := tdbsql.OpenDB(mgr)
			defer db.Close()

			if _, err := db.ExecContext(ctx, `INSERT INTO u64_delta_f5 (_id, n) VALUES ('a', 0)`); err != nil {
				t.Fatalf("INSERT: %v", err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE u64_delta_f5 SET n = n + 9223372036854775809 WHERE _id = 'a'`); err != nil {
				t.Fatalf("UPDATE +u64: %v", err)
			}
			var cnt int64
			if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM u64_delta_f5 WHERE n = 9223372036854775809`).Scan(&cnt); err != nil {
				t.Fatalf("SELECT COUNT exact: %v", err)
			}
			if cnt != 1 {
				t.Fatalf("got COUNT(*)=%d for exact uint64 delta match, want 1", cnt)
			}
			var got uint64
			if err := db.QueryRowContext(ctx, `SELECT n FROM u64_delta_f5 WHERE _id = 'a'`).Scan(&got); err != nil {
				t.Fatalf("SELECT n: %v", err)
			}
			if got != delta {
				t.Fatalf("got n=%d, want %d", got, delta)
			}
			if _, err := db.ExecContext(ctx, `UPDATE u64_delta_f5 SET n = n - 9223372036854775809 WHERE _id = 'a'`); err != nil {
				t.Fatalf("UPDATE -u64: %v", err)
			}
			var back int64
			if err := db.QueryRowContext(ctx, `SELECT n FROM u64_delta_f5 WHERE _id = 'a'`).Scan(&back); err != nil {
				t.Fatalf("SELECT n after sub: %v", err)
			}
			if back != 0 {
				t.Fatalf("got n=%d after subtracting delta, want 0", back)
			}
		})
	}
}
