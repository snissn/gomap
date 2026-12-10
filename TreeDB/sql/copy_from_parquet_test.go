package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

type sqlParquetEventRow struct {
	ID       string            `parquet:"_id"`
	EventID  int64             `parquet:"event_id"`
	Service  string            `parquet:"service"`
	Status   int64             `parquet:"status"`
	Latency  *float64          `parquet:"latency,optional"`
	OK       bool              `parquet:"ok"`
	Payload  []byte            `parquet:"payload"`
	TSMillis int64             `parquet:"ts_millis,timestamp(millisecond)"`
	TSMicros int64             `parquet:"ts_micros,timestamp(microsecond)"`
	TSNanos  int64             `parquet:"ts_nanos,timestamp(nanosecond)"`
	Day      int32             `parquet:"day,date"`
	TraceID  [16]byte          `parquet:"trace_id,uuid"`
	Tags     []string          `parquet:"tags,list"`
	Attrs    map[string]string `parquet:"attrs"`
}

func sqlWriteParquetEvents(t *testing.T, path string, groups [][]sqlParquetEventRow) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create %s: %v", path, err)
	}
	defer func() { _ = f.Close() }()
	w := parquet.NewGenericWriter[sqlParquetEventRow](f)
	for gi, rows := range groups {
		if _, err := w.Write(rows); err != nil {
			t.Fatalf("write group %d: %v", gi, err)
		}
		if err := w.Flush(); err != nil {
			t.Fatalf("flush group %d: %v", gi, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close parquet writer: %v", err)
	}
}

func sqlF64Ptr(v float64) *float64 { return &v }

func sqlQuoteLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func sqlMakeUUID(seed byte) [16]byte {
	var u [16]byte
	for i := range u {
		u[i] = byte(int(seed) + i)
	}
	return u
}

func TestCopyFromParquet_EnginesTypesQueriesAndReopen(t *testing.T) {
	dataDir := t.TempDir()
	baseTime := time.Date(2026, 7, 1, 10, 20, 30, 500000000, time.UTC)
	dayVal := int32(time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC).Unix() / 86400)
	nonUTF8Payload := []byte{0x00, 0xFF, 0x01, 0xFE}

	part1 := filepath.Join(dataDir, "part_01.parquet")
	part2 := filepath.Join(dataDir, "part_02.parquet")

	sqlWriteParquetEvents(t, part1, [][]sqlParquetEventRow{
		{
			{
				ID: "ev-1", EventID: 1, Service: "auth", Status: 200, Latency: sqlF64Ptr(12.5), OK: true,
				Payload: nonUTF8Payload, TSMillis: baseTime.UnixMilli(), TSMicros: baseTime.UnixMicro(),
				TSNanos: baseTime.UnixNano(), Day: dayVal, TraceID: sqlMakeUUID(1),
				Tags: []string{"prod", "edge"}, Attrs: map[string]string{"region": "us-east", "tier": "1"},
			},
			{
				ID: "ev-2", EventID: 2, Service: "auth", Status: 500, Latency: sqlF64Ptr(math.NaN()), OK: false,
				Payload: []byte("ascii_bytes"), TSMillis: baseTime.Add(time.Second).UnixMilli(),
				TSMicros: baseTime.Add(time.Second).UnixMicro(), TSNanos: baseTime.Add(time.Second).UnixNano(),
				Day: dayVal, TraceID: sqlMakeUUID(2),
				Tags: []string{}, Attrs: map[string]string{"region": "us-west"},
			},
		},
		{
			{
				ID: "ev-3", EventID: 3, Service: "billing", Status: 200, Latency: sqlF64Ptr(math.Inf(1)), OK: true,
				Payload: []byte{0xDE, 0xAD, 0xBE, 0xEF}, TSMillis: baseTime.Add(2 * time.Second).UnixMilli(),
				TSMicros: baseTime.Add(2 * time.Second).UnixMicro(), TSNanos: baseTime.Add(2 * time.Second).UnixNano(),
				Day: dayVal + 1, TraceID: sqlMakeUUID(3),
				Tags: []string{"batch"}, Attrs: map[string]string{},
			},
		},
	})
	sqlWriteParquetEvents(t, part2, [][]sqlParquetEventRow{
		{
			{
				ID: "ev-4", EventID: 4, Service: "billing", Status: 200, Latency: sqlF64Ptr(7.5), OK: true,
				Payload: []byte{0x42}, TSMillis: baseTime.Add(3 * time.Second).UnixMilli(),
				TSMicros: baseTime.Add(3 * time.Second).UnixMicro(), TSNanos: baseTime.Add(3 * time.Second).UnixNano(),
				Day: dayVal + 1, TraceID: sqlMakeUUID(4),
				Tags: nil, Attrs: map[string]string{"region": "eu-central"},
			},
			{
				ID: "ev-5", EventID: 5, Service: "search", Status: 404, Latency: nil, OK: false,
				Payload: []byte{}, TSMillis: baseTime.Add(4 * time.Second).UnixMilli(),
				TSMicros: baseTime.Add(4 * time.Second).UnixMicro(), TSNanos: baseTime.Add(4 * time.Second).UnixNano(),
				Day: dayVal + 2, TraceID: sqlMakeUUID(5),
				Tags: []string{"slow"}, Attrs: nil,
			},
		},
	})

	globPattern := filepath.Join(dataDir, "part_*.parquet")

	cases := []struct {
		name      string
		ddl       string
		copySQL   string
		checkByte bool
	}{
		{
			name: "ENGINE_row_explicit_format",
			ddl: `CREATE TABLE ev_row (
				_id TEXT PRIMARY KEY,
				event_id BIGINT NOT NULL,
				service TEXT NOT NULL,
				status BIGINT NOT NULL,
				latency DOUBLE PRECISION,
				ok BOOLEAN NOT NULL,
				payload BYTEA NOT NULL,
				ts_millis TEXT NOT NULL,
				ts_micros BIGINT NOT NULL,
				ts_nanos BIGINT NOT NULL,
				day TEXT NOT NULL,
				trace_id TEXT NOT NULL,
				tags JSONB,
				attrs JSONB
			) ENGINE = row`,
			copySQL:   fmt.Sprintf(`COPY ev_row FROM %s WITH (FORMAT parquet, WORKERS 4)`, sqlQuoteLiteral(globPattern)),
			checkByte: true,
		},
		{
			name: "ENGINE_hybrid_autodetect",
			ddl: `CREATE TABLE ev_hybrid (
				_id TEXT PRIMARY KEY,
				event_id BIGINT NOT NULL,
				service TEXT NOT NULL,
				status BIGINT NOT NULL,
				latency DOUBLE PRECISION,
				ok BOOLEAN NOT NULL,
				payload BYTEA NOT NULL,
				ts_millis TEXT NOT NULL,
				ts_micros BIGINT NOT NULL,
				ts_nanos BIGINT NOT NULL,
				day TEXT NOT NULL,
				trace_id TEXT NOT NULL,
				tags JSONB,
				attrs JSONB
			) ENGINE = hybrid WITH (columns = 'event_id,service,status,ts_nanos')`,
			copySQL:   fmt.Sprintf(`COPY ev_hybrid FROM %s (WORKERS 4)`, sqlQuoteLiteral(globPattern)),
			checkByte: true,
		},
		{
			name: "ENGINE_column_autodetect",
			ddl: `CREATE TABLE ev_col (
				event_id BIGINT NOT NULL,
				service TEXT NOT NULL,
				status BIGINT NOT NULL,
				ts_nanos BIGINT NOT NULL
			) ENGINE = column`,
			copySQL: fmt.Sprintf(`COPY ev_col FROM %s (WORKERS 4)`, sqlQuoteLiteral(globPattern)),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dbDir := t.TempDir()
			if err := backenddb.SaveFormatConfig(dbDir, backenddb.FormatConfig{
				RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
			}); err != nil {
				t.Fatalf("SaveFormatConfig: %v", err)
			}
			openDB := func() (*stdsql.DB, func()) {
				d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
				if err != nil {
					t.Fatalf("open backend: %v", err)
				}
				mgr := collections.NewCollectionManager(d)
				conn := NewConnector(mgr, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{dataDir}))
				sdb := stdsql.OpenDB(conn)
				return sdb, func() {
					_ = sdb.Close()
					_ = conn.Close()
					_ = mgr.Close()
					_ = d.Close()
				}
			}

			db1, close1 := openDB()
			if _, err := db1.Exec(tc.ddl); err != nil {
				close1()
				t.Fatalf("CREATE TABLE: %v", err)
			}
			res, err := db1.Exec(tc.copySQL)
			if err != nil {
				close1()
				t.Fatalf("COPY FROM parquet: %v", err)
			}
			affected, err := res.RowsAffected()
			if err != nil || affected != 5 {
				close1()
				t.Fatalf("RowsAffected=%d err=%v, want 5", affected, err)
			}
			close1()

			// Reopen DB and verify analytical queries + point lookups!
			db2, close2 := openDB()
			defer close2()

			tbl := strings.Fields(tc.ddl)[2]
			var cnt int64
			if err := db2.QueryRow(fmt.Sprintf(`SELECT COUNT(*) FROM %s`, tbl)).Scan(&cnt); err != nil {
				t.Fatalf("SELECT COUNT(*): %v", err)
			}
			if cnt != 5 {
				t.Fatalf("COUNT(*) = %d, want 5", cnt)
			}

			var sumStatus int64
			if err := db2.QueryRow(fmt.Sprintf(`SELECT SUM(status) FROM %s WHERE service = 'auth'`, tbl)).Scan(&sumStatus); err != nil {
				t.Fatalf("SELECT SUM(status): %v", err)
			}
			if sumStatus != 700 {
				t.Fatalf("SUM(status) for auth = %d, want 700", sumStatus)
			}

			rows, err := db2.Query(fmt.Sprintf(`SELECT service, COUNT(*) FROM %s GROUP BY service ORDER BY service`, tbl))
			if err != nil {
				t.Fatalf("GROUP BY service: %v", err)
			}
			defer func() { _ = rows.Close() }()
			gotGroups := map[string]int64{}
			for rows.Next() {
				var svc string
				var n int64
				if err := rows.Scan(&svc, &n); err != nil {
					t.Fatalf("scan group: %v", err)
				}
				gotGroups[svc] = n
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("rows.Err: %v", err)
			}
			if gotGroups["auth"] != 2 || gotGroups["billing"] != 2 || gotGroups["search"] != 1 {
				t.Fatalf("GROUP BY service = %v, want auth=2 billing=2 search=1", gotGroups)
			}

			if tc.checkByte {
				var gotPayload []byte
				var gotDay, gotTrace string
				if err := db2.QueryRow(fmt.Sprintf(`SELECT payload, day, trace_id FROM %s WHERE _id = 'ev-1'`, tbl)).Scan(&gotPayload, &gotDay, &gotTrace); err != nil {
					t.Fatalf("point lookup ev-1: %v", err)
				}
				if !bytes.Equal(gotPayload, nonUTF8Payload) {
					t.Fatalf("ev-1 payload = %x, want %x", gotPayload, nonUTF8Payload)
				}
				if gotDay != "2026-07-01" {
					t.Fatalf("ev-1 day = %q, want 2026-07-01", gotDay)
				}
				if gotTrace != "01020304-0506-0708-090a-0b0c0d0e0f10" {
					t.Fatalf("ev-1 trace_id = %q", gotTrace)
				}
			}
		})
	}
}

func TestCopyFromParquet_ColumnProjectionAndValidation(t *testing.T) {
	dataDir := t.TempDir()
	pqPath := filepath.Join(dataDir, "proj.parquet")

	type projRow struct {
		TS      int64  `parquet:"ts"`
		Service string `parquet:"service"`
		Body    string `parquet:"body"`
		Status  int64  `parquet:"status"`
	}
	f, err := os.Create(pqPath)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[projRow](f)
	if _, err := w.Write([]projRow{
		{TS: 1001, Service: "api", Body: "secret-1", Status: 200},
		{TS: 1002, Service: "worker", Body: "secret-2", Status: 500},
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	dbDir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dbDir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	conn := NewConnector(mgr, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{dataDir}))
	db := stdsql.OpenDB(conn)
	t.Cleanup(func() {
		_ = db.Close()
		_ = conn.Close()
		_ = mgr.Close()
		_ = d.Close()
	})

	// 1. ENGINE = column projection: COPY t (ts, service) FROM '*.parquet'
	if _, err := db.Exec(`CREATE TABLE proj_col (ts BIGINT NOT NULL, service TEXT NOT NULL, body TEXT) ENGINE = column`); err != nil {
		t.Fatalf("CREATE TABLE proj_col: %v", err)
	}
	if _, err := db.Exec(fmt.Sprintf(`COPY proj_col (ts, service) FROM %s`, sqlQuoteLiteral(filepath.Join(dataDir, "*.parquet")))); err != nil {
		t.Fatalf("COPY proj_col (ts, service): %v", err)
	}
	var sumTS int64
	if err := db.QueryRow(`SELECT SUM(ts) FROM proj_col`).Scan(&sumTS); err != nil {
		t.Fatalf("SELECT SUM(ts): %v", err)
	}
	if sumTS != 2003 {
		t.Fatalf("SUM(ts) = %d, want 2003", sumTS)
	}
	// Unprojected nullable column 'body' must be NULL.
	var nonNullBodies int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM proj_col WHERE body IS NOT NULL`).Scan(&nonNullBodies); err != nil {
		t.Fatalf("SELECT nonNullBodies: %v", err)
	}
	if nonNullBodies != 0 {
		t.Fatalf("expected 0 non-null unprojected body rows, got %d", nonNullBodies)
	}

	// Typed-column validation: unknown column and missing NOT NULL column must be rejected!
	if _, err := db.Exec(fmt.Sprintf(`COPY proj_col (ts, service, bogus) FROM %s (FORMAT parquet)`, sqlQuoteLiteral(pqPath))); err == nil {
		t.Fatal("expected error for unknown column in COPY column list on ENGINE = column")
	}
	if _, err := db.Exec(fmt.Sprintf(`COPY proj_col (ts) FROM %s (FORMAT parquet)`, sqlQuoteLiteral(pqPath))); err == nil {
		t.Fatal("expected error for missing NOT NULL column 'service' on ENGINE = column")
	}

	// 2. ENGINE = row projection + RowSchema validation.
	if _, err := db.Exec(`CREATE TABLE proj_row (ts BIGINT PRIMARY KEY, service TEXT NOT NULL, body TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE proj_row: %v", err)
	}
	if _, err := db.Exec(fmt.Sprintf(`COPY proj_row (ts, service) FROM %s (FORMAT parquet)`, sqlQuoteLiteral(pqPath))); err != nil {
		t.Fatalf("COPY proj_row (ts, service): %v", err)
	}
	var gotSvc string
	var gotBody stdsql.NullString
	if err := db.QueryRow(`SELECT service, body FROM proj_row WHERE ts = 1001`).Scan(&gotSvc, &gotBody); err != nil {
		t.Fatalf("SELECT proj_row: %v", err)
	}
	if gotSvc != "api" || gotBody.Valid {
		t.Fatalf("proj_row got service=%q body=%+v, want api + NULL", gotSvc, gotBody)
	}
	if _, err := db.Exec(fmt.Sprintf(`COPY proj_row (ts, unknown_col) FROM %s (FORMAT parquet)`, sqlQuoteLiteral(pqPath))); err == nil {
		t.Fatal("expected error for unknown column on ENGINE = row")
	}
	if _, err := db.Exec(fmt.Sprintf(`COPY proj_row (ts) FROM %s (FORMAT parquet)`, sqlQuoteLiteral(pqPath))); err == nil {
		t.Fatal("expected error for missing NOT NULL column on ENGINE = row")
	}
	if _, err := db.Exec(fmt.Sprintf(`COPY proj_row (ts, ts) FROM %s (FORMAT parquet)`, sqlQuoteLiteral(pqPath))); err == nil {
		t.Fatal("expected error for duplicate column in COPY list")
	}

	// 3. Auto-detect must never strip .gz for .parquet (so .parquet.gz with explicit column list is rejected as non-TSV/non-Parquet).
	gzFake := filepath.Join(dataDir, "fake.parquet.gz")
	if err := os.WriteFile(gzFake, []byte("fake"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(fmt.Sprintf(`COPY proj_row (ts, service) FROM %s`, sqlQuoteLiteral(gzFake))); err == nil {
		t.Fatal("expected error for .parquet.gz auto-detect with explicit column list")
	}
}

func TestCopyFromParquet_ParallelSecurityAndCorrupt(t *testing.T) {
	baseDir := t.TempDir()
	allowedDir := filepath.Join(baseDir, "allowed")
	outsideDir := filepath.Join(baseDir, "outside")
	if err := os.MkdirAll(allowedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(outsideDir, 0o755); err != nil {
		t.Fatal(err)
	}

	type rgRow struct {
		ID  int64  `parquet:"id"`
		Grp int64  `parquet:"grp"`
		Msg string `parquet:"msg"`
	}
	multiPath := filepath.Join(allowedDir, "eight_rg.parquet")
	f, err := os.Create(multiPath)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[rgRow](f)
	for g := 0; g < 8; g++ {
		batch := make([]rgRow, 100)
		for i := range batch {
			id := int64(g*100 + i + 1)
			batch[i] = rgRow{ID: id, Grp: int64(g), Msg: fmt.Sprintf("msg-%d", id)}
		}
		if _, err := w.Write(batch); err != nil {
			t.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	outsidePath := filepath.Join(outsideDir, "secret.parquet")
	if err := os.WriteFile(outsidePath, []byte("secret"), 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. Fail-closed ErrCopyFromFileDisabled.
	dbDisabled, _ := ingestFilesOpenSQLDB(t)
	if _, err := dbDisabled.Exec(`CREATE TABLE sec_pq (id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, msg TEXT NOT NULL) ENGINE = row`); err != nil {
		t.Fatal(err)
	}
	if _, err := dbDisabled.Exec(fmt.Sprintf(`COPY sec_pq FROM %s (FORMAT parquet)`, sqlQuoteLiteral(multiPath))); !errors.Is(err, ErrCopyFromFileDisabled) {
		t.Fatalf("expected ErrCopyFromFileDisabled, got %v", err)
	}

	// 2. ErrCopyFromPathDenied outside CopyFromRoots.
	dbRooted, _ := ingestFilesOpenSQLDB(t, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{allowedDir}))
	if _, err := dbRooted.Exec(`CREATE TABLE sec_pq (id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, msg TEXT NOT NULL) ENGINE = row`); err != nil {
		t.Fatal(err)
	}
	if _, err := dbRooted.Exec(fmt.Sprintf(`COPY sec_pq FROM %s (FORMAT parquet)`, sqlQuoteLiteral(outsidePath))); !errors.Is(err, ErrCopyFromPathDenied) {
		t.Fatalf("expected ErrCopyFromPathDenied, got %v", err)
	}

	// 3. Single file with 8 row groups + WORKERS 4 under -race.
	res, err := dbRooted.Exec(fmt.Sprintf(`COPY sec_pq FROM %s WITH (FORMAT parquet, WORKERS 4)`, sqlQuoteLiteral(multiPath)))
	if err != nil {
		t.Fatalf("COPY 8-row-group parquet: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 800 {
		t.Fatalf("RowsAffected=%d, want 800", n)
	}
	var cnt int64
	if err := dbRooted.QueryRow(`SELECT COUNT(*) FROM sec_pq`).Scan(&cnt); err != nil || cnt != 800 {
		t.Fatalf("COUNT(*)=%d err=%v, want 800", cnt, err)
	}

	// 4. Corrupt Parquet file under ON_ERROR stop vs ON_ERROR ignore.
	corruptPath := filepath.Join(allowedDir, "z_corrupt.parquet")
	if err := os.WriteFile(corruptPath, []byte("corrupt-parquet-bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := dbRooted.Exec(`CREATE TABLE err_stop (id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, msg TEXT NOT NULL) ENGINE = row`); err != nil {
		t.Fatal(err)
	}
	if _, err := dbRooted.Exec(fmt.Sprintf(`COPY err_stop FROM %s (FORMAT parquet, ON_ERROR stop, WORKERS 4)`, sqlQuoteLiteral(filepath.Join(allowedDir, "*.parquet")))); err == nil {
		t.Fatal("expected error for corrupt parquet file under ON_ERROR stop")
	}

	if _, err := dbRooted.Exec(`CREATE TABLE err_ign (id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, msg TEXT NOT NULL) ENGINE = row`); err != nil {
		t.Fatal(err)
	}
	resIgn, err := dbRooted.ExecContext(context.Background(), fmt.Sprintf(`COPY err_ign FROM %s (FORMAT parquet, ON_ERROR ignore, WORKERS 4)`, sqlQuoteLiteral(filepath.Join(allowedDir, "*.parquet"))))
	if err != nil {
		t.Fatalf("COPY corrupt parquet with ON_ERROR ignore: %v", err)
	}
	if n, _ := resIgn.RowsAffected(); n != 800 {
		t.Fatalf("ON_ERROR ignore RowsAffected=%d, want 800", n)
	}
}

func TestCopyFromFile_TSVPreservesExtraFieldsWithSidecarSchema(t *testing.T) {
	dataDir := t.TempDir()
	tsvPath := filepath.Join(dataDir, "extra_fields.tsv")
	if err := os.WriteFile(tsvPath, []byte("r1\t10\thello\nr2\t20\tworld\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	dbDir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dbDir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	conn := NewConnector(mgr, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{dataDir}))
	db := stdsql.OpenDB(conn)
	t.Cleanup(func() {
		_ = db.Close()
		_ = conn.Close()
		_ = mgr.Close()
		_ = d.Close()
	})

	if _, err := db.Exec(`CREATE TABLE tsv_sidecar (val BIGINT NOT NULL) ENGINE = column`); err != nil {
		t.Fatalf("CREATE TABLE tsv_sidecar: %v", err)
	}
	res, err := db.Exec(fmt.Sprintf(`COPY tsv_sidecar (_id, val, extra_note) FROM %s (FORMAT tsv)`, sqlQuoteLiteral(tsvPath)))
	if err != nil {
		t.Fatalf("COPY tsv with extra fields outside sidecar schema: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 2 {
		t.Fatalf("RowsAffected=%d, want 2", n)
	}

	col, err := mgr.OpenCollection("tsv_sidecar")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	raw, err := col.Get([]byte("r1"))
	if err != nil {
		t.Fatalf("Get(r1): %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal %s: %v", string(raw), err)
	}
	if doc["extra_note"] != "hello" {
		t.Fatalf("doc[r1].extra_note = %v, want hello (full doc=%s)", doc["extra_note"], string(raw))
	}
}

func TestCopyFromParquet_NestedDeclaredColumnNameProjection(t *testing.T) {
	dataDir := t.TempDir()
	pqPath := filepath.Join(dataDir, "nested_decl.parquet")

	type nestedMeta struct {
		TS     int64  `parquet:"ts"`
		Tag    string `parquet:"tag"`
		Secret string `parquet:"secret"`
	}
	type nestedDoc struct {
		ID    string     `parquet:"_id"`
		Meta  nestedMeta `parquet:"meta"`
		Extra string     `parquet:"extra"`
	}
	f, err := os.Create(pqPath)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[nestedDoc](f)
	if _, err := w.Write([]nestedDoc{
		{ID: "n-1", Meta: nestedMeta{TS: 100, Tag: "alpha", Secret: "s1"}, Extra: "e1"},
		{ID: "n-2", Meta: nestedMeta{TS: 250, Tag: "beta", Secret: "s2"}, Extra: "e2"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	dbDir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dbDir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	conn := NewConnector(mgr, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{dataDir}))
	db := stdsql.OpenDB(conn)
	t.Cleanup(func() {
		_ = db.Close()
		_ = conn.Close()
		_ = mgr.Close()
		_ = d.Close()
	})

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "nested_proj",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
			ColumnStore: &collections.ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         collections.ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: collections.ColumnRetainedPayloadEncodingSemanticStreamV1,
				Reconstruction:          collections.ColumnReconstructionRetainedPayloadAndColumns,
				Columns: []collections.ColumnStoreColumn{
					{Name: "meta_ts", Path: "meta.ts", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
					{Name: "meta_tag", Path: "meta.tag", ValueType: collections.ColumnStoreValueString, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection(nested_proj): %v", err)
	}

	res, err := db.Exec(fmt.Sprintf(`COPY nested_proj (_id, meta_ts) FROM %s (FORMAT parquet)`, sqlQuoteLiteral(pqPath)))
	if err != nil {
		t.Fatalf("COPY nested_proj (_id, meta_ts): %v", err)
	}
	if n, _ := res.RowsAffected(); n != 2 {
		t.Fatalf("RowsAffected=%d, want 2", n)
	}

	col, err := mgr.OpenCollection("nested_proj")
	if err != nil {
		t.Fatalf("OpenCollection(nested_proj): %v", err)
	}
	for id, wantTS := range map[string]float64{"n-1": 100, "n-2": 250} {
		raw, err := col.Get([]byte(id))
		if err != nil {
			t.Fatalf("Get(%q): %v", id, err)
		}
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("unmarshal %s: %v", string(raw), err)
		}
		if _, hasExtra := doc["extra"]; hasExtra {
			t.Fatalf("doc[%q] unexpectedly contains unprojected field 'extra': %s", id, string(raw))
		}
		metaObj, ok := doc["meta"].(map[string]any)
		if !ok {
			t.Fatalf("doc[%q] missing nested object 'meta': %s", id, string(raw))
		}
		if metaObj["ts"] != wantTS {
			t.Fatalf("doc[%q].meta.ts = %v, want %v (full doc=%s)", id, metaObj["ts"], wantTS, string(raw))
		}
		if _, hasTag := metaObj["tag"]; hasTag {
			t.Fatalf("doc[%q] unexpectedly contains unprojected sibling 'meta.tag': %s", id, string(raw))
		}
		if _, hasSecret := metaObj["secret"]; hasSecret {
			t.Fatalf("doc[%q] unexpectedly contains unprojected sibling 'meta.secret': %s", id, string(raw))
		}
	}

	var sumTS int64
	if err := db.QueryRow(`SELECT SUM("meta.ts") FROM nested_proj`).Scan(&sumTS); err != nil {
		t.Fatalf("SELECT SUM(\"meta.ts\"): %v", err)
	}
	if sumTS != 350 {
		t.Fatalf("SUM(\"meta.ts\") = %d, want 350", sumTS)
	}

	var nonNullTags int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM nested_proj WHERE "meta.tag" IS NOT NULL`).Scan(&nonNullTags); err != nil {
		t.Fatalf("SELECT nonNullTags: %v", err)
	}
	if nonNullTags != 0 {
		t.Fatalf("expected unprojected meta.tag to be NULL, got %d non-null rows", nonNullTags)
	}
}

func TestCopyFromParquet_NoDoubleMappingDeclaredColumnPaths(t *testing.T) {
	dataDir := t.TempDir()
	onlyCPath := filepath.Join(dataDir, "only_c.parquet")
	withBPath := filepath.Join(dataDir, "with_b.parquet")

	type onlyCRow struct {
		ID string `parquet:"_id"`
		C  int64  `parquet:"c"`
	}
	type withBRow struct {
		ID string `parquet:"_id"`
		B  int64  `parquet:"b"`
	}

	writeOnlyC := func() {
		f, err := os.Create(onlyCPath)
		if err != nil {
			t.Fatal(err)
		}
		w := parquet.NewGenericWriter[onlyCRow](f)
		if _, err := w.Write([]onlyCRow{{ID: "r1", C: 999}}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		_ = f.Close()
	}
	writeWithB := func() {
		f, err := os.Create(withBPath)
		if err != nil {
			t.Fatal(err)
		}
		w := parquet.NewGenericWriter[withBRow](f)
		if _, err := w.Write([]withBRow{{ID: "r2", B: 42}}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		_ = f.Close()
	}
	writeOnlyC()
	writeWithB()

	dbDir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dbDir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	conn := NewConnector(mgr, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{dataDir}))
	db := stdsql.OpenDB(conn)
	t.Cleanup(func() {
		_ = db.Close()
		_ = conn.Close()
		_ = mgr.Close()
		_ = d.Close()
	})

	// Column 'a' maps to path 'b', and column 'b' maps to path 'c'.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "chain_map",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
			ColumnStore: &collections.ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: collections.ColumnRetainedPayloadFull,
				Columns: []collections.ColumnStoreColumn{
					{Name: "a", Path: "b", ValueType: collections.ColumnStoreValueInt64},
					{Name: "b", Path: "c", ValueType: collections.ColumnStoreValueInt64, Nullable: true},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection(chain_map): %v", err)
	}

	// File has only 'c': COPY chain_map (a) must fail with missing column (must not double-map a -> b -> c).
	if _, err := db.Exec(fmt.Sprintf(`COPY chain_map (_id, a) FROM %s (FORMAT parquet)`, sqlQuoteLiteral(onlyCPath))); err == nil || !strings.Contains(err.Error(), "not found in file schema") {
		t.Fatalf("expected missing-column error when file lacks path 'b' for column 'a', got %v", err)
	}

	// File has 'b': COPY chain_map (a) must succeed and populate path 'b'.
	res, err := db.Exec(fmt.Sprintf(`COPY chain_map (_id, a) FROM %s (FORMAT parquet)`, sqlQuoteLiteral(withBPath)))
	if err != nil {
		t.Fatalf("COPY chain_map (_id, a) from with_b.parquet: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("RowsAffected=%d, want 1", n)
	}
	col, err := mgr.OpenCollection("chain_map")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := col.Get([]byte("r2"))
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	if doc["b"] != float64(42) {
		t.Fatalf("doc[r2].b = %v, want 42 (doc=%s)", doc["b"], string(raw))
	}
}
