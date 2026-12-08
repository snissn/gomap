package sql_test

import (
	"context"
	stdsql "database/sql"
	"strings"
	"testing"
	"time"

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
