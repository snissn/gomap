package sql_test

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func qrdQueryExplain(t *testing.T, conn *stdsql.Conn, sqlStr string) (engine, route, idxs, preds, notes string) {
	t.Helper()
	if err := conn.QueryRowContext(context.Background(), sqlStr).Scan(&engine, &route, &idxs, &preds, &notes); err != nil {
		t.Fatalf("qrdQueryExplain(%q): %v", sqlStr, err)
	}
	return
}

func TestExplainColumnarTelemetryRoundTrip(t *testing.T) {
	in := tdbsql.ColumnarExplainTelemetry{
		Path:                  tdbsql.ColumnarPathTopKZoneMapPrune,
		AggregateMetadataMode: "off",
		AggregateMetadataName: "event count;1",
		PartsTotal:            8,
		PartsPruned:           5,
		RowsScanned:           1234,
		WallDuration:          42 * time.Millisecond,
		HasAnalyze:            true,
	}
	note := tdbsql.FormatColumnarExplainNote(in, true) + "; analyze: rows=3; actual_time=42ms"
	got, ok := tdbsql.ParseColumnarExplainTelemetry(note)
	if !ok {
		t.Fatalf("ParseColumnarExplainTelemetry failed on %q", note)
	}
	if got.Path != in.Path || got.AggregateMetadataMode != in.AggregateMetadataMode ||
		got.AggregateMetadataName != in.AggregateMetadataName ||
		got.PartsTotal != in.PartsTotal || got.PartsPruned != in.PartsPruned ||
		got.RowsScanned != in.RowsScanned || got.RowsReturned != 3 ||
		got.WallDuration != in.WallDuration || !got.HasAnalyze {
		t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, in)
	}
}

func TestExplainColumnarPathsAndAnalyze(t *testing.T) {
	fx := qrdOpenBlueskyFixture(t, true, 16)
	db := tdbsql.OpenDB(fx.mgr)
	defer func() { _ = db.Close() }()

	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer func() { _ = conn.Close() }()

	const q1 = `SELECT COALESCE(data.commit.collection, '') AS event, count() AS count FROM bluesky AS data GROUP BY event ORDER BY count DESC`
	const q2 = `SELECT COALESCE(data.commit.collection, '') AS event, count() AS count, uniqExact(COALESCE(data.did, '')) AS users FROM bluesky AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' GROUP BY event ORDER BY count DESC`
	const q4 = `SELECT data.did::String AS user_id, min(fromUnixTimestamp64Micro(data.time_us)) AS first_post_ts FROM bluesky AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' AND data.commit.collection = 'app.bsky.feed.post' AND data.did != '' GROUP BY user_id ORDER BY first_post_ts ASC LIMIT 3`

	// 1. Q1 with default treedb.aggregate_metadata = 'auto' -> AutoAggregateMetadata.
	t.Run("AutoAggregateMetadata", func(t *testing.T) {
		_, route, _, _, notes := qrdQueryExplain(t, conn, "EXPLAIN "+q1)
		if route != "column_sidecar" {
			t.Fatalf("EXPLAIN q1 route=%q want column_sidecar", route)
		}
		tel, ok := tdbsql.ParseColumnarExplainTelemetry(notes)
		if !ok {
			t.Fatalf("missing columnar telemetry in notes=%q", notes)
		}
		if tel.Path != tdbsql.ColumnarPathAutoAggregateMeta {
			t.Fatalf("EXPLAIN q1 path=%q want %q (notes=%q)", tel.Path, tdbsql.ColumnarPathAutoAggregateMeta, notes)
		}
		if tel.AggregateMetadataMode != "auto" || tel.AggregateMetadataName != "event_count" {
			t.Fatalf("EXPLAIN q1 agg meta=%q/%q want auto/event_count", tel.AggregateMetadataMode, tel.AggregateMetadataName)
		}

		_, _, _, _, aNotes := qrdQueryExplain(t, conn, "EXPLAIN ANALYZE "+q1)
		aTel, ok := tdbsql.ParseColumnarExplainTelemetry(aNotes)
		if !ok {
			t.Fatalf("missing columnar telemetry in EXPLAIN ANALYZE notes=%q", aNotes)
		}
		if aTel.Path != tdbsql.ColumnarPathAutoAggregateMeta {
			t.Fatalf("EXPLAIN ANALYZE q1 path=%q want %q (notes=%q)", aTel.Path, tdbsql.ColumnarPathAutoAggregateMeta, aNotes)
		}
		if aTel.RowsScanned != 0 {
			t.Fatalf("AutoAggregateMetadata should scan 0 rows, got %d", aTel.RowsScanned)
		}
		if aTel.PartsPruned != aTel.PartsTotal {
			t.Fatalf("AutoAggregateMetadata should prune all parts: pruned=%d total=%d", aTel.PartsPruned, aTel.PartsTotal)
		}
		if !aTel.HasAnalyze || aTel.RowsReturned == 0 || !strings.Contains(aNotes, "wall_time=") {
			t.Fatalf("EXPLAIN ANALYZE missing analyze/wall_time telemetry: %q", aNotes)
		}
	})

	// 2. Q1 with SET treedb.aggregate_metadata = 'off' -> QueryReadyColumnGeneration.
	t.Run("QueryReadyColumnGenerationPureScan", func(t *testing.T) {
		qrdExec(t, conn, "SET treedb.aggregate_metadata = 'off'")
		defer qrdExec(t, conn, "SET treedb.aggregate_metadata = 'auto'")

		_, _, _, _, notes := qrdQueryExplain(t, conn, "EXPLAIN ANALYZE "+q1)
		tel, ok := tdbsql.ParseColumnarExplainTelemetry(notes)
		if !ok {
			t.Fatalf("missing columnar telemetry in notes=%q", notes)
		}
		if tel.Path != tdbsql.ColumnarPathQueryReadyGeneration {
			t.Fatalf("EXPLAIN ANALYZE q1 (off) path=%q want %q (notes=%q)", tel.Path, tdbsql.ColumnarPathQueryReadyGeneration, notes)
		}
		if tel.AggregateMetadataMode != "off" {
			t.Fatalf("expected aggregate_metadata=off, got %q", tel.AggregateMetadataMode)
		}
		if tel.PartsTotal < 1 || tel.RowsScanned <= 0 {
			t.Fatalf("expected parts_total>=1 and rows_scanned>0, got %+v", tel)
		}

		// Q2 also runs on QueryReadyColumnGeneration.
		_, _, _, _, q2Notes := qrdQueryExplain(t, conn, "EXPLAIN ANALYZE "+q2)
		q2Tel, ok := tdbsql.ParseColumnarExplainTelemetry(q2Notes)
		if !ok || q2Tel.Path != tdbsql.ColumnarPathQueryReadyGeneration {
			t.Fatalf("EXPLAIN ANALYZE q2 path=%q ok=%v (notes=%q)", q2Tel.Path, ok, q2Notes)
		}
	})

	// 3. Q4 Top-K MIN(time_us) ASC LIMIT 3 -> TopKZoneMapPrune with multi-part pruning!
	t.Run("TopKZoneMapPrune", func(t *testing.T) {
		_, _, _, _, notes := qrdQueryExplain(t, conn, "EXPLAIN "+q4)
		tel, ok := tdbsql.ParseColumnarExplainTelemetry(notes)
		if !ok || tel.Path != tdbsql.ColumnarPathTopKZoneMapPrune {
			t.Fatalf("EXPLAIN q4 path=%q ok=%v want %q (notes=%q)", tel.Path, ok, tdbsql.ColumnarPathTopKZoneMapPrune, notes)
		}

		_, _, _, _, aNotes := qrdQueryExplain(t, conn, "EXPLAIN ANALYZE "+q4)
		aTel, ok := tdbsql.ParseColumnarExplainTelemetry(aNotes)
		if !ok || aTel.Path != tdbsql.ColumnarPathTopKZoneMapPrune {
			t.Fatalf("EXPLAIN ANALYZE q4 path=%q ok=%v want %q (notes=%q)", aTel.Path, ok, tdbsql.ColumnarPathTopKZoneMapPrune, aNotes)
		}
		if aTel.PartsTotal < 2 {
			t.Fatalf("expected multi-part fixture parts_total >= 2, got %+v", aTel)
		}
		if aTel.PartsPruned <= 0 {
			t.Fatalf("expected TopKZoneMapPrune to prune later timestamp parts (parts_pruned > 0), got %+v (notes=%q)", aTel, aNotes)
		}
		if aTel.RowsReturned != 3 {
			t.Fatalf("expected 3 Top-K rows returned, got %d", aTel.RowsReturned)
		}
	})

	// 4. EXPLAIN (ANALYZE, TIMING OFF) omits wall_time & actual_time.
	t.Run("AnalyzeTimingOff", func(t *testing.T) {
		_, _, _, _, notes := qrdQueryExplain(t, conn, "EXPLAIN (ANALYZE, TIMING OFF) "+q1)
		if strings.Contains(notes, "wall_time=") || strings.Contains(notes, "actual_time=") {
			t.Fatalf("TIMING OFF must omit wall_time and actual_time, got notes=%q", notes)
		}
		if !strings.Contains(notes, "analyze: rows=") {
			t.Fatalf("TIMING OFF must still include analyze: rows=, got notes=%q", notes)
		}
	})

	// 5. Row table query -> RowScan telemetry.
	t.Run("RowScanTelemetry", func(t *testing.T) {
		qrdExec(t, conn, `CREATE TABLE qrd_plain_rows (id INT PRIMARY KEY, label TEXT)`)
		qrdExec(t, conn, `INSERT INTO qrd_plain_rows (id, label) VALUES (1, 'a'), (2, 'b'), (3, 'c')`)

		_, _, _, _, notes := qrdQueryExplain(t, conn, `EXPLAIN ANALYZE SELECT label FROM qrd_plain_rows WHERE label = 'b'`)
		tel, ok := tdbsql.ParseColumnarExplainTelemetry(notes)
		if !ok {
			t.Fatalf("missing columnar telemetry for RowScan notes=%q", notes)
		}
		if tel.Path != tdbsql.ColumnarPathRowScan {
			t.Fatalf("plain row table path=%q want %q (notes=%q)", tel.Path, tdbsql.ColumnarPathRowScan, notes)
		}
		if tel.RowsScanned < 1 || tel.RowsReturned != 1 {
			t.Fatalf("expected rows_scanned>=1 and rows_returned=1, got %+v", tel)
		}
	})
}

// TestExplainAnalyzeColdWideTableSkipsQRBG_Q12Q33 guards against snissn/gomap#7172:
// EXPLAIN and EXPLAIN ANALYZE on a cold wide (>=12 col) -engine column
// -omit-pk-index table must honor qrdShouldSkipColdWideQRBG identically to
// normal SELECT so Q12/Q33-shaped group_count queries stay on ColumnSidecar
// without triggering an on-the-fly wide QueryReadyColumnGeneration build.
func TestExplainAnalyzeColdWideTableSkipsQRBG_Q12Q33(t *testing.T) {
	ctx := context.Background()
	optsDB := treedb.Options{Dir: t.TempDir()}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(optsDB)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() {
		_ = backend.Close()
		_ = cleanup()
	}()
	mgr := collections.NewCollectionManager(backend)
	connector := tdbsql.NewConnector(mgr)
	db := stdsql.OpenDB(connector)
	defer func() { _ = db.Close() }()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer func() { _ = conn.Close() }()

	// 16-column wide table (>= 12 cold-wide threshold) with ENGINE = column
	// WITH (omit_primary_key_index = true) ORDER BY (CounterID, EventDate, UserID).
	ddl := `CREATE TABLE hits_wide (
		WatchID BIGINT NOT NULL,
		CounterID INTEGER NOT NULL,
		EventDate Date NOT NULL,
		UserID BIGINT NOT NULL,
		SearchPhrase TEXT NOT NULL,
		URL TEXT NOT NULL,
		Referer TEXT NOT NULL,
		Title TEXT NOT NULL,
		RegionID INTEGER NOT NULL,
		ClientIP INTEGER NOT NULL,
		ResolutionWidth SMALLINT NOT NULL,
		ResolutionHeight SMALLINT NOT NULL,
		AdvEngineID SMALLINT NOT NULL,
		IsRefresh SMALLINT NOT NULL,
		DontCountHits SMALLINT NOT NULL,
		MobilePhoneModel TEXT NOT NULL
	) ENGINE = column WITH (omit_primary_key_index = true) ORDER BY (CounterID, EventDate, UserID)`
	if _, err := conn.ExecContext(ctx, ddl); err != nil {
		t.Fatalf("CREATE TABLE hits_wide: %v", err)
	}

	// Insert two distinct batches to produce multiple physical parts.
	for batch := 0; batch < 2; batch++ {
		var vals []string
		for i := 0; i < 30; i++ {
			id := batch*100 + i + 1
			phrase := ""
			if i%3 != 0 {
				phrase = fmt.Sprintf("phrase-%d", i%5)
			}
			urlStr := fmt.Sprintf("https://example.test/page-%d", i%7)
			dt := fmt.Sprintf("2013-07-%02d", 1+(batch*15)+(i%10))
			vals = append(vals, fmt.Sprintf(
				"(%d, %d, '%s', %d, '%s', '%s', 'https://ref.test', 'Title %d', %d, %d, 1920, 1080, %d, 0, 0, 'phone-%d')",
				id, 10+batch*50, dt, 1000+id, phrase, urlStr, i, i%4, 100+i, i%2, i%3,
			))
		}
		if _, err := conn.ExecContext(ctx, "INSERT INTO hits_wide VALUES "+strings.Join(vals, ", ")); err != nil {
			t.Fatalf("INSERT batch %d: %v", batch, err)
		}
	}

	col, err := mgr.OpenCollection("hits_wide")
	if err != nil {
		t.Fatalf("OpenCollection hits_wide: %v", err)
	}

	queries := []struct {
		name     string
		sql      string
		wantRows int
	}{
		{
			name:     "Q12",
			sql:      "SELECT SearchPhrase, COUNT(*) AS c FROM hits_wide WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
			wantRows: 5,
		},
		{
			name:     "Q33",
			sql:      "SELECT URL, COUNT(*) AS c FROM hits_wide GROUP BY URL ORDER BY c DESC LIMIT 10",
			wantRows: 7,
		},
	}

	for _, q := range queries {
		t.Run(q.name, func(t *testing.T) {
			// Normal SELECT succeeds and does not prepare QRBG.
			rows, err := conn.QueryContext(ctx, q.sql)
			if err != nil {
				t.Fatalf("SELECT %s: %v", q.name, err)
			}
			gotRows := 0
			for rows.Next() {
				var k string
				var cnt int64
				if err := rows.Scan(&k, &cnt); err != nil {
					t.Fatalf("Scan %s: %v", q.name, err)
				}
				gotRows++
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("rows.Err %s: %v", q.name, err)
			}
			_ = rows.Close()
			if gotRows != q.wantRows {
				t.Fatalf("%s SELECT rows=%d want %d", q.name, gotRows, q.wantRows)
			}

			// Plain EXPLAIN must route to ColumnSidecar (NOT QueryReadyColumnGeneration).
			_, route, _, _, notes := qrdQueryExplain(t, conn, "EXPLAIN "+q.sql)
			tel, ok := tdbsql.ParseColumnarExplainTelemetry(notes)
			if !ok {
				t.Fatalf("%s EXPLAIN missing telemetry: %q", q.name, notes)
			}
			if (route != "column_sidecar" && route != "columnar_scan") || tel.Path != tdbsql.ColumnarPathColumnSidecar {
				t.Fatalf("%s EXPLAIN route=%q path=%q want column_sidecar|columnar_scan / ColumnSidecar (notes=%q)", q.name, route, tel.Path, notes)
			}

			// EXPLAIN ANALYZE must route to ColumnSidecar and MUST NOT trigger QRBG build.
			_, aRoute, _, _, aNotes := qrdQueryExplain(t, conn, "EXPLAIN ANALYZE "+q.sql)
			aTel, ok := tdbsql.ParseColumnarExplainTelemetry(aNotes)
			if !ok {
				t.Fatalf("%s EXPLAIN ANALYZE missing telemetry: %q", q.name, aNotes)
			}
			if (aRoute != "column_sidecar" && aRoute != "columnar_scan") || aTel.Path != tdbsql.ColumnarPathColumnSidecar {
				t.Fatalf("%s EXPLAIN ANALYZE route=%q path=%q want column_sidecar|columnar_scan / ColumnSidecar (notes=%q)", q.name, aRoute, aTel.Path, aNotes)
			}
			if !aTel.HasAnalyze || aTel.RowsReturned != q.wantRows || aTel.RowsScanned != 60 || aTel.PartsTotal < 2 {
				t.Fatalf("%s EXPLAIN ANALYZE unexpected telemetry: %+v (notes=%q)", q.name, aTel, aNotes)
			}
		})
	}

	// Verify zero cold QRBG preparation occurred on the wide table.
	if col.HasPreparedQueryReadyColumnGeneration() {
		t.Fatalf("expected cold wide table NOT to prepare QueryReadyColumnGeneration during EXPLAIN ANALYZE")
	}
	if hits, misses := connector.QueryReadyCacheStats(); hits != 0 || misses != 0 {
		t.Fatalf("expected QueryReadyCacheStats=(0,0) on cold wide table, got (%d,%d)", hits, misses)
	}

	// Concurrent EXPLAIN ANALYZE + SELECT under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			q := queries[id%len(queries)]
			var eng, rt, idxs, preds, notes string
			if err := db.QueryRowContext(ctx, "EXPLAIN ANALYZE "+q.sql).Scan(&eng, &rt, &idxs, &preds, &notes); err != nil {
				errCh <- fmt.Errorf("goroutine %d EXPLAIN ANALYZE %s: %w", id, q.name, err)
				return
			}
			tel, ok := tdbsql.ParseColumnarExplainTelemetry(notes)
			if !ok || tel.Path != tdbsql.ColumnarPathColumnSidecar || tel.RowsReturned != q.wantRows {
				errCh <- fmt.Errorf("goroutine %d unexpected telemetry: %+v (%q)", id, tel, notes)
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent EXPLAIN ANALYZE: %v", err)
	}
	if col.HasPreparedQueryReadyColumnGeneration() {
		t.Fatalf("expected cold wide table still NOT to prepare QRBG after concurrent EXPLAIN ANALYZE")
	}

	// Verify Q6 metadata agg EXPLAIN ANALYZE also works cleanly on the same wide table.
	_, _, _, _, q6Notes := qrdQueryExplain(t, conn, "EXPLAIN ANALYZE SELECT MIN(EventDate), MAX(EventDate) FROM hits_wide")
	q6Tel, ok := tdbsql.ParseColumnarExplainTelemetry(q6Notes)
	if !ok || q6Tel.Path != tdbsql.ColumnarPathColumnSidecar || q6Tel.PartsTotal < 2 || q6Tel.PartsPruned != q6Tel.PartsTotal {
		t.Fatalf("Q6 EXPLAIN ANALYZE unexpected telemetry: %+v (%q)", q6Tel, q6Notes)
	}
}
