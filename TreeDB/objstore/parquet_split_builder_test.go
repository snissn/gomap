package objstore_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/objstore"
)

type otelParquetLogRow struct {
	Timestamp          int64             `parquet:"Timestamp,timestamp(nanosecond)"`
	ObservedTimestamp  int64             `parquet:"ObservedTimestamp,timestamp(nanosecond)"`
	TraceId            string            `parquet:"TraceId"`
	SpanId             string            `parquet:"SpanId"`
	TraceFlags         uint8             `parquet:"TraceFlags"`
	SeverityText       string            `parquet:"SeverityText"`
	SeverityNumber     uint8             `parquet:"SeverityNumber"`
	ServiceName        string            `parquet:"ServiceName"`
	Body               string            `parquet:"Body"`
	ResourceSchemaUrl  string            `parquet:"ResourceSchemaUrl"`
	ResourceAttributes map[string]string `parquet:"ResourceAttributes"`
	ScopeSchemaUrl     string            `parquet:"ScopeSchemaUrl"`
	ScopeName          string            `parquet:"ScopeName"`
	ScopeVersion       string            `parquet:"ScopeVersion"`
	ScopeAttributes    map[string]string `parquet:"ScopeAttributes"`
	LogAttributes      map[string]string `parquet:"LogAttributes"`
}

func generateOTelParquetDataset(tb testing.TB, dir string, numFiles, rowGroupsPerFile, rowsPerRG int) ([]otelParquetLogRow, string) {
	tb.Helper()
	rng := rand.New(rand.NewSource(1337))
	services := []string{"api-gateway", "auth-service", "checkout-service", "inventory-service", "payment-service", "search-service"}
	severities := []struct {
		text string
		num  uint8
	}{
		{"DEBUG", 5},
		{"INFO", 9},
		{"WARN", 13},
		{"ERROR", 17},
	}
	baseTS := int64(1_760_000_000_000_000_000)
	const minuteNS = int64(60_000_000_000)

	allRows := make([]otelParquetLogRow, 0, numFiles*rowGroupsPerFile*rowsPerRG)
	rowSeq := 0
	for fIdx := 0; fIdx < numFiles; fIdx++ {
		p := filepath.Join(dir, fmt.Sprintf("otel_logs_%02d.parquet", fIdx))
		f, err := os.Create(p)
		if err != nil {
			tb.Fatalf("create parquet %s: %v", p, err)
		}
		w := parquet.NewGenericWriter[otelParquetLogRow](f)
		for rg := 0; rg < rowGroupsPerFile; rg++ {
			batch := make([]otelParquetLogRow, rowsPerRG)
			for i := 0; i < rowsPerRG; i++ {
				svc := services[(rowSeq/50)%len(services)]
				sev := severities[rowSeq%len(severities)]
				ts := baseTS + int64(rowSeq/30)*minuteNS + int64(rowSeq%30)*1_000_000
				body := fmt.Sprintf("handled request id=%d service=%s latency_ms=%d", rowSeq, svc, rowSeq%250)
				if rowSeq%11 == 0 {
					body = fmt.Sprintf("upstream connection timeout during checkoutflow_%04d on %s", rowSeq, svc)
				} else if rowSeq%17 == 0 {
					body = fmt.Sprintf("payment gateway declined card token=%08x retryable=false", rowSeq*31)
				}
				var logAttrs map[string]string
				if rowSeq%4 != 0 {
					logAttrs = map[string]string{
						"http.method": "POST",
						"http.route":  fmt.Sprintf("/api/v1/%s", svc),
						"req.seq":     fmt.Sprintf("%d", rowSeq),
					}
				}
				row := otelParquetLogRow{
					Timestamp:          ts,
					ObservedTimestamp:  ts + 500_000,
					TraceId:            fmt.Sprintf("%032x", rng.Uint64()),
					SpanId:             fmt.Sprintf("%016x", rng.Uint64()),
					TraceFlags:         uint8(rowSeq % 2),
					SeverityText:       sev.text,
					SeverityNumber:     sev.num,
					ServiceName:        svc,
					Body:               body,
					ResourceSchemaUrl:  "https://opentelemetry.io/schemas/1.24.0",
					ResourceAttributes: map[string]string{"service.namespace": "prod", "host.name": fmt.Sprintf("node-%d", rowSeq%12)},
					ScopeSchemaUrl:     "https://opentelemetry.io/schemas/1.24.0",
					ScopeName:          "otel.logger",
					ScopeVersion:       "1.9.0",
					ScopeAttributes:    map[string]string{"library": "go-otel"},
					LogAttributes:      logAttrs,
				}
				batch[i] = row
				allRows = append(allRows, row)
				rowSeq++
			}
			if _, err := w.Write(batch); err != nil {
				_ = f.Close()
				tb.Fatalf("write parquet rg: %v", err)
			}
			if err := w.Flush(); err != nil {
				_ = f.Close()
				tb.Fatalf("flush parquet rg: %v", err)
			}
		}
		if err := w.Close(); err != nil {
			_ = f.Close()
			tb.Fatalf("close parquet writer: %v", err)
		}
		if err := f.Close(); err != nil {
			tb.Fatalf("close parquet file: %v", err)
		}
	}
	return allRows, filepath.Join(dir, "otel_logs_*.parquet")
}

func TestParquetSplitBuilder_EndToEndOTel16Col(t *testing.T) {
	ctx := context.Background()
	pqDir := t.TempDir()
	allRows, pattern := generateOTelParquetDataset(t, pqDir, 2, 3, 200) // 1,200 rows across 2 files x 3 row groups
	if len(allRows) != 1200 {
		t.Fatalf("generated %d rows, want 1200", len(allRows))
	}

	fsBackend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}

	const minuteNS = int64(60_000_000_000)
	explicitSchema := []collections.ColumnSplitColumnSpec{
		{Name: "Timestamp", Type: collections.ColumnSplitInt64, BucketDiv: minuteNS, CodecProfile: collections.AutoCodecSpeed, HasCodecProfile: true},
		{Name: "ObservedTimestamp", Type: collections.ColumnSplitInt64},
		{Name: "TraceId", Type: collections.ColumnSplitString},
		{Name: "SpanId", Type: collections.ColumnSplitString},
		{Name: "TraceFlags", Type: collections.ColumnSplitUint8},
		{Name: "SeverityText", Type: collections.ColumnSplitDictString, BuildRLE: true, BoundsUint8Column: "SeverityNumber"},
		{Name: "SeverityNumber", Type: collections.ColumnSplitUint8},
		{Name: "ServiceName", Type: collections.ColumnSplitDictString, BuildRLE: true, BuildPartitionRanges: true, PartitionKeyColumn: "Timestamp"},
		{Name: "Body", Type: collections.ColumnSplitString},
		{Name: "ResourceSchemaUrl", Type: collections.ColumnSplitString},
		{Name: "ResourceAttributes", Type: collections.ColumnSplitStringMap, CodecProfile: collections.AutoCodecDensity, HasCodecProfile: true},
		{Name: "ScopeSchemaUrl", Type: collections.ColumnSplitString},
		{Name: "ScopeName", Type: collections.ColumnSplitDictString},
		{Name: "ScopeVersion", Type: collections.ColumnSplitDictString},
		{Name: "ScopeAttributes", Type: collections.ColumnSplitStringMap},
		{Name: "LogAttributes", Type: collections.ColumnSplitStringMap, CodecProfile: collections.AutoCodecDensity, HasCodecProfile: true},
	}

	const prefix = "datasets/otel-logs"
	manifest, stats, err := objstore.BuildSplitSetFromParquetWithStats(ctx, fsBackend, prefix, []string{pattern}, objstore.ParquetSplitBuildOptions{
		Schema:    explicitSchema,
		NumSplits: 4,
		BlockRows: 128,
		SortKeys: []objstore.ParquetSplitSortKey{
			{Column: "ServiceName", Desc: false},
			{Column: "Timestamp", Desc: true},
		},
		TimestampColumn: "Timestamp",
		PartitionColumn: "ServiceName",
		TextIndexColumn: "Body",
		TextIndexOptions: collections.TextV3WriterOptions{
			Analyzer:                    collections.TextAnalyzerSplitByNonAlpha,
			StorePositions:              true,
			CompressPositionsBitPack256: true,
			BuildLexiconBlockFilter:     true,
		},
		ColdColumns:      []string{"ResourceAttributes", "ScopeAttributes", "LogAttributes", "ResourceSchemaUrl", "ScopeSchemaUrl"},
		AutoCodecProfile: collections.AutoCodecBalanced,
		Concurrency:      4,
	})
	if err != nil {
		t.Fatalf("BuildSplitSetFromParquetWithStats: %v", err)
	}
	if len(manifest.Splits) != 4 {
		t.Fatalf("len(Splits)=%d want 4", len(manifest.Splits))
	}
	if manifest.TotalRows != uint64(len(allRows)) {
		t.Fatalf("TotalRows=%d want %d", manifest.TotalRows, len(allRows))
	}
	if stats.ColdColumnSplitBytes == 0 || stats.TextV3Bytes == 0 || stats.ColumnSplitBytes == 0 {
		t.Fatalf("expected non-zero hot/cold/text asset bytes, got %+v", stats)
	}
	if stats.HexPackedBlocks == 0 {
		t.Fatalf("expected hex-packed TraceId/SpanId blocks, got 0")
	}

	// Open the published SplitSet in DisableDataCache=true cold mode!
	handle, err := objstore.OpenSplitSet(ctx, "", fsBackend, prefix, objstore.SplitSetOpenOptions{
		OpenSplits:  true,
		Concurrency: 4,
		OpenOptions: objstore.OpenOptions{
			DisableDataCache: true,
		},
	})
	if err != nil {
		t.Fatalf("OpenSplitSet: %v", err)
	}
	defer func() { _ = handle.Close() }()

	if handle.RAMCache != nil || handle.DiskCache != nil {
		t.Fatalf("expected nil caches when DisableDataCache=true")
	}

	// 1. Verify PruneSplits by ServiceName prunes unrelated splits!
	pruned := handle.PruneSplits(objstore.SplitFilter{Services: []string{"api-gateway"}})
	if len(pruned) == 0 || len(pruned) >= len(manifest.Splits) {
		t.Fatalf("expected ServiceName pruning to retain subset of 4 splits, got %d", len(pruned))
	}
	for _, entry := range pruned {
		if !slices.Contains(entry.Descriptor.Services, "api-gateway") {
			t.Fatalf("pruned split %s missing api-gateway in Services=%v", entry.Descriptor.SplitID, entry.Descriptor.Services)
		}
	}

	// 2. Execute phrase query, infix query, RLE GroupByCountRLEPair, and cold materialization across all splits.
	phraseExpr := collections.TextV3Phrase([]string{"upstream", "connection", "timeout"}, 0)
	infixExpr := collections.TextV3Infix("checkoutflow")
	termExpr := collections.TextV3Term("timeout")

	var (
		gotPhraseTotal uint64
		gotInfixTotal  uint64
		gotGroupBy     = make(map[string]uint64)
		materialized   int
	)

	handle.ResetStats()
	for _, entry := range handle.Splits() {
		colReader, err := objstore.OpenSplitColumnSplit(entry, objstore.ColumnSplitAssetName)
		if err != nil {
			t.Fatalf("OpenSplitColumnSplit(%s): %v", entry.Descriptor.SplitID, err)
		}
		coldReader, err := objstore.OpenSplitColumnSplit(entry, objstore.ColdColumnSplitAssetName)
		if err != nil {
			t.Fatalf("OpenSplitColumnSplit(%s, extra.tcs): %v", entry.Descriptor.SplitID, err)
		}
		textReader, err := objstore.OpenSplitTextV3(entry, objstore.TextV3AssetName)
		if err != nil {
			t.Fatalf("OpenSplitTextV3(%s): %v", entry.Descriptor.SplitID, err)
		}

		// Phrase query count + exact cold materialization on first matches.
		var phraseDocs []uint32
		if err := textReader.ForEach(phraseExpr, collections.TextV3ExecOptions{}, func(docID uint32) bool {
			phraseDocs = append(phraseDocs, docID)
			return true
		}); err != nil {
			t.Fatalf("ForEach phrase: %v", err)
		}
		gotPhraseTotal += uint64(len(phraseDocs))

		// Infix query count (uses LexFilter!).
		infixCount, err := textReader.CountWithOptions(infixExpr, collections.TextV3ExecOptions{})
		if err != nil {
			t.Fatalf("CountWithOptions infix: %v", err)
		}
		gotInfixTotal += infixCount

		// GroupByCountRLEPair on (ServiceName, SeverityText) using footer RLE runs directly.
		svcRuns, nSvc, _, ok := colReader.RLERuns("ServiceName")
		if !ok {
			t.Fatalf("split %s missing ServiceName RLE runs", entry.Descriptor.SplitID)
		}
		sevRuns, nSev, _, ok := colReader.RLERuns("SeverityText")
		if !ok {
			t.Fatalf("split %s missing SeverityText RLE runs", entry.Descriptor.SplitID)
		}
		pairCounts, err := textReader.GroupByCountRLEPair(termExpr, collections.TextV3ExecOptions{}, nSvc, nSev, svcRuns, sevRuns)
		if err != nil {
			t.Fatalf("GroupByCountRLEPair: %v", err)
		}
		svcDict, _ := colReader.DictValues("ServiceName")
		sevDict, _ := colReader.DictValues("SeverityText")
		for si, svc := range svcDict {
			for vi, sev := range sevDict {
				if cnt := pairCounts[si*nSev+vi]; cnt > 0 {
					gotGroupBy[svc+"|"+sev] += cnt
				}
			}
		}

		// Cold materialization check: verify hot cols.tcs + cold extra.tcs align 1:1 with phraseDocs!
		if len(phraseDocs) > 0 {
			sampleDocs := phraseDocs
			if len(sampleDocs) > 10 {
				sampleDocs = sampleDocs[:10]
			}
			hotSess := colReader.NewSession()
			coldSess := coldReader.NewSession()
			if err := hotSess.PrefetchDocIDs([]string{"ServiceName", "Timestamp", "TraceId", "Body"}, sampleDocs); err != nil {
				t.Fatalf("hot PrefetchDocIDs: %v", err)
			}
			if err := coldSess.PrefetchDocIDs([]string{"ResourceAttributes", "LogAttributes"}, sampleDocs); err != nil {
				t.Fatalf("cold PrefetchDocIDs: %v", err)
			}
			for _, docID := range sampleDocs {
				svc, err := hotSess.String("ServiceName", docID)
				if err != nil {
					t.Fatalf("hot ServiceName: %v", err)
				}
				body, err := hotSess.String("Body", docID)
				if err != nil {
					t.Fatalf("hot Body: %v", err)
				}
				traceID, err := hotSess.String("TraceId", docID)
				if err != nil || len(traceID) != 32 {
					t.Fatalf("hot TraceId=%q err=%v", traceID, err)
				}
				if !strings.Contains(body, "upstream connection timeout") || !strings.Contains(body, svc) {
					t.Fatalf("hot row alignment mismatch: svc=%q body=%q", svc, body)
				}
				resAttrs, err := coldSess.StringMap("ResourceAttributes", docID)
				if err != nil || resAttrs["service.namespace"] != "prod" {
					t.Fatalf("cold ResourceAttributes=%v err=%v", resAttrs, err)
				}
				logAttrs, err := coldSess.StringMap("LogAttributes", docID)
				if err != nil {
					t.Fatalf("cold LogAttributes err=%v", err)
				}
				if len(logAttrs) > 0 && logAttrs["http.route"] != "/api/v1/"+svc {
					t.Fatalf("cold/hot docID misalignment: svc=%q route=%q", svc, logAttrs["http.route"])
				}
				materialized++
			}
		}

		// Verify split sort order: (ServiceName ASC, Timestamp DESC).
		hotSess := colReader.NewSession()
		var prevSvc string
		var prevTS int64
		for d := uint32(0); d < colReader.RowCount(); d++ {
			svc, err := hotSess.String("ServiceName", d)
			if err != nil {
				t.Fatalf("sort check svc: %v", err)
			}
			ts, err := hotSess.Int64("Timestamp", d)
			if err != nil {
				t.Fatalf("sort check ts: %v", err)
			}
			if d > 0 {
				if svc < prevSvc || (svc == prevSvc && ts > prevTS) {
					t.Fatalf("split %s out of sort order at doc %d: (%q,%d) after (%q,%d)",
						entry.Descriptor.SplitID, d, svc, ts, prevSvc, prevTS)
				}
			}
			prevSvc = svc
			prevTS = ts
		}
	}

	if materialized == 0 {
		t.Fatalf("expected non-zero materialized phrase matches")
	}

	// Ground-truth verification against allRows.
	var wantPhrase, wantInfix uint64
	wantGroupBy := make(map[string]uint64)
	for _, r := range allRows {
		if strings.Contains(r.Body, "upstream connection timeout") {
			wantPhrase++
		}
		if strings.Contains(r.Body, "checkoutflow") {
			wantInfix++
		}
		if strings.Contains(r.Body, "timeout") {
			wantGroupBy[r.ServiceName+"|"+r.SeverityText]++
		}
	}
	if gotPhraseTotal != wantPhrase {
		t.Fatalf("phrase count=%d want %d", gotPhraseTotal, wantPhrase)
	}
	if gotInfixTotal != wantInfix {
		t.Fatalf("infix count=%d want %d", gotInfixTotal, wantInfix)
	}
	if len(gotGroupBy) != len(wantGroupBy) {
		t.Fatalf("group_by key count=%d want %d (got=%v want=%v)", len(gotGroupBy), len(wantGroupBy), gotGroupBy, wantGroupBy)
	}
	for k, wv := range wantGroupBy {
		if gotGroupBy[k] != wv {
			t.Fatalf("group_by[%q]=%d want %d", k, gotGroupBy[k], wv)
		}
	}

	st := handle.Stats()
	if st.RangeCalls == 0 || st.OriginBytesRead == 0 {
		t.Fatalf("expected non-zero DisableDataCache origin stats, got %+v", st)
	}
}

func TestParquetSplitBuilder_AutoInferredSchemaAndTimePruning(t *testing.T) {
	ctx := context.Background()
	pqDir := t.TempDir()
	allRows, pattern := generateOTelParquetDataset(t, pqDir, 1, 2, 250) // 500 rows

	fsBackend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}

	manifest, err := objstore.BuildSplitSetFromParquet(ctx, fsBackend, "auto-inferred", []string{pattern}, objstore.ParquetSplitBuildOptions{
		// Schema intentionally omitted -> auto-inferred from Parquet schema.
		TargetRowsPerSplit: 125,
		SortKeys:           []objstore.ParquetSplitSortKey{{Column: "Timestamp", Desc: false}},
		TimestampColumn:    "Timestamp",
		TimestampBucketDiv: 60_000_000_000,
		PartitionColumn:    "ServiceName",
	})
	if err != nil {
		t.Fatalf("BuildSplitSetFromParquet auto-inferred: %v", err)
	}
	if len(manifest.Splits) != 4 {
		t.Fatalf("len(Splits)=%d want 4", len(manifest.Splits))
	}
	// Splits sorted by Timestamp ASC must have non-decreasing non-overlapping bounds.
	for i := 1; i < len(manifest.Splits); i++ {
		if manifest.Splits[i].MinTimestamp < manifest.Splits[i-1].MaxTimestamp {
			t.Fatalf("split %d MinTS %d < prev MaxTS %d", i, manifest.Splits[i].MinTimestamp, manifest.Splits[i-1].MaxTimestamp)
		}
	}

	handle, err := objstore.OpenSplitSet(ctx, "", fsBackend, "auto-inferred", objstore.SplitSetOpenOptions{
		OpenSplits: true,
		OpenOptions: objstore.OpenOptions{
			DisableDataCache: true,
		},
	})
	if err != nil {
		t.Fatalf("OpenSplitSet: %v", err)
	}
	defer func() { _ = handle.Close() }()

	// Prune strictly to split 1's timestamp range.
	mid := manifest.Splits[1]
	matched := handle.PruneSplits(objstore.SplitFilter{
		HasMinTimestamp: true,
		MinTimestamp:    mid.MinTimestamp + 1,
		HasMaxTimestamp: true,
		MaxTimestamp:    mid.MaxTimestamp - 1,
	})
	if len(matched) != 1 || matched[0].Descriptor.SplitID != mid.SplitID {
		t.Fatalf("time pruning matched %d splits, want only %s", len(matched), mid.SplitID)
	}

	// Verify inferred column types and total row count across all splits.
	var total uint64
	for _, entry := range handle.Splits() {
		r, err := objstore.OpenSplitColumnSplit(entry, "")
		if err != nil {
			t.Fatalf("OpenSplitColumnSplit: %v", err)
		}
		if r.ColumnCount() != 16 {
			t.Fatalf("inferred ColumnCount=%d want 16", r.ColumnCount())
		}
		if meta, ok := r.ColumnMetaByName("ResourceAttributes"); !ok || meta.Type != collections.ColumnSplitStringMap {
			t.Fatalf("expected ResourceAttributes inferred as string_map, got %+v", meta)
		}
		if meta, ok := r.ColumnMetaByName("ServiceName"); !ok || meta.Type != collections.ColumnSplitDictString || !meta.HasRLE {
			t.Fatalf("expected ServiceName inferred as dict_string with RLE, got %+v", meta)
		}
		if meta, ok := r.ColumnMetaByName("Timestamp"); !ok || meta.Type != collections.ColumnSplitInt64 || !meta.HasRLE {
			t.Fatalf("expected Timestamp inferred as int64 with bucketized RLE, got %+v", meta)
		}
		total += uint64(r.RowCount())
	}
	if total != uint64(len(allRows)) {
		t.Fatalf("re-read rows=%d want %d", total, len(allRows))
	}
}

func TestParquetSplitBuilder_ValidationErrors(t *testing.T) {
	ctx := context.Background()
	fsBackend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	pqDir := t.TempDir()
	_, pattern := generateOTelParquetDataset(t, pqDir, 1, 1, 10)

	if _, err := objstore.BuildSplitSetFromParquet(ctx, nil, "p", []string{pattern}, objstore.ParquetSplitBuildOptions{}); err == nil {
		t.Fatalf("expected error for nil backend")
	}
	if _, err := objstore.BuildSplitSetFromParquet(ctx, fsBackend, "p", nil, objstore.ParquetSplitBuildOptions{}); err == nil {
		t.Fatalf("expected error for empty patterns")
	}
	if _, err := objstore.BuildSplitSetFromParquet(ctx, fsBackend, "p", []string{filepath.Join(pqDir, "does-not-exist-*.parquet")}, objstore.ParquetSplitBuildOptions{}); err == nil {
		t.Fatalf("expected error for unmatched glob")
	}
	if _, err := objstore.BuildSplitSetFromParquet(ctx, fsBackend, "p", []string{pattern}, objstore.ParquetSplitBuildOptions{
		TimestampColumn: "NoSuchColumn",
	}); err == nil {
		t.Fatalf("expected error for unknown TimestampColumn")
	}
	if _, err := objstore.BuildSplitSetFromParquet(ctx, fsBackend, "p", []string{pattern}, objstore.ParquetSplitBuildOptions{
		SortKeys: []objstore.ParquetSplitSortKey{{Column: "ResourceAttributes"}},
	}); err == nil {
		t.Fatalf("expected error for sorting on string_map column")
	}
}

type int96ParquetRow struct {
	TS deprecated.Int96 `parquet:"ts"`
}

func makeInt96(julianDay uint32, nanosOfDay uint64) deprecated.Int96 {
	return deprecated.Int96{
		uint32(nanosOfDay),
		uint32(nanosOfDay >> 32),
		julianDay,
	}
}

func TestParquetSplitBuilder_Int96RepresentabilityAndBounds(t *testing.T) {
	ctx := context.Background()
	const julianUnixEpoch = 2440588

	writeInt96File := func(dir, name string, vals []deprecated.Int96) string {
		p := filepath.Join(dir, name)
		f, err := os.Create(p)
		if err != nil {
			t.Fatalf("create %s: %v", p, err)
		}
		w := parquet.NewGenericWriter[int96ParquetRow](f)
		rows := make([]int96ParquetRow, len(vals))
		for i, v := range vals {
			rows[i] = int96ParquetRow{TS: v}
		}
		if _, err := w.Write(rows); err != nil {
			_ = f.Close()
			t.Fatalf("write int96: %v", err)
		}
		if err := w.Close(); err != nil {
			_ = f.Close()
			t.Fatalf("close int96 writer: %v", err)
		}
		_ = f.Close()
		return p
	}

	// 1. Valid INT96 timestamps round-trip accurately to int64 Unix nanoseconds.
	validDir := t.TempDir()
	validPath := writeInt96File(validDir, "valid.parquet", []deprecated.Int96{
		makeInt96(julianUnixEpoch, 0),             // 1970-01-01T00:00:00Z -> 0
		makeInt96(julianUnixEpoch+1, 123_456_789), // 1970-01-02T00:00:00.123456789Z
		makeInt96(julianUnixEpoch-1, 500_000_000), // 1969-12-31T00:00:00.5Z -> -86400e9 + 500e6
	})
	fsBackend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	if _, err := objstore.BuildSplitSetFromParquet(ctx, fsBackend, "int96-ok", []string{validPath}, objstore.ParquetSplitBuildOptions{
		TimestampColumn: "ts",
	}); err != nil {
		t.Fatalf("valid INT96 failed: %v", err)
	}
	h, err := objstore.OpenSplitSet(ctx, "", fsBackend, "int96-ok", objstore.SplitSetOpenOptions{
		OpenSplits:  true,
		OpenOptions: objstore.OpenOptions{DisableDataCache: true},
	})
	if err != nil {
		t.Fatalf("OpenSplitSet: %v", err)
	}
	defer func() { _ = h.Close() }()
	cr, err := objstore.OpenSplitColumnSplit(h.Splits()[0], "")
	if err != nil {
		t.Fatalf("OpenSplitColumnSplit: %v", err)
	}
	sess := cr.NewSession()
	want := []int64{0, 86400*1_000_000_000 + 123_456_789, -86400*1_000_000_000 + 500_000_000}
	for i, wv := range want {
		if got, err := sess.Int64("ts", uint32(i)); err != nil || got != wv {
			t.Fatalf("int96 row %d got=%d err=%v want=%d", i, got, err, wv)
		}
	}

	// 2. Overflow (year ~2500, beyond int64 max year 2262) must fail closed.
	overflowDir := t.TempDir()
	overflowPath := writeInt96File(overflowDir, "overflow.parquet", []deprecated.Int96{
		makeInt96(julianUnixEpoch+200_000, 0), // ~547 years past 1970 -> overflows int64 ns
	})
	if _, err := objstore.BuildSplitSetFromParquet(ctx, fsBackend, "int96-overflow", []string{overflowPath}, objstore.ParquetSplitBuildOptions{}); err == nil {
		t.Fatalf("expected error for INT96 timestamp overflowing int64 nanoseconds")
	}

	// 3. Underflow (year ~1400, before int64 min year 1677) must fail closed.
	underflowDir := t.TempDir()
	underflowPath := writeInt96File(underflowDir, "underflow.parquet", []deprecated.Int96{
		makeInt96(julianUnixEpoch-200_000, 0), // ~547 years before 1970 -> underflows int64 ns
	})
	if _, err := objstore.BuildSplitSetFromParquet(ctx, fsBackend, "int96-underflow", []string{underflowPath}, objstore.ParquetSplitBuildOptions{}); err == nil {
		t.Fatalf("expected error for INT96 timestamp underflowing int64 nanoseconds")
	}
}

type unsignedIntParquetRow struct {
	U32 uint32 `parquet:"u32"`
	U64 uint64 `parquet:"u64"`
}

func TestParquetSplitBuilder_UnsignedIntBounds(t *testing.T) {
	ctx := context.Background()
	writeFile := func(dir, name string, rows []unsignedIntParquetRow) string {
		p := filepath.Join(dir, name)
		f, err := os.Create(p)
		if err != nil {
			t.Fatalf("create %s: %v", p, err)
		}
		w := parquet.NewGenericWriter[unsignedIntParquetRow](f)
		if _, err := w.Write(rows); err != nil {
			_ = f.Close()
			t.Fatalf("write: %v", err)
		}
		if err := w.Close(); err != nil {
			_ = f.Close()
			t.Fatalf("close writer: %v", err)
		}
		_ = f.Close()
		return p
	}

	fsBackend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}

	// 1. UINT32 > math.MaxInt32 and UINT64 == math.MaxInt64 round-trip cleanly as positive int64.
	okPath := writeFile(t.TempDir(), "ok.parquet", []unsignedIntParquetRow{
		{U32: 3_000_000_000, U64: math.MaxInt64},
		{U32: math.MaxUint32, U64: 0},
	})
	if _, err := objstore.BuildSplitSetFromParquet(ctx, fsBackend, "uint-ok", []string{okPath}, objstore.ParquetSplitBuildOptions{}); err != nil {
		t.Fatalf("valid unsigned ints failed: %v", err)
	}
	h, err := objstore.OpenSplitSet(ctx, "", fsBackend, "uint-ok", objstore.SplitSetOpenOptions{
		OpenSplits:  true,
		OpenOptions: objstore.OpenOptions{DisableDataCache: true},
	})
	if err != nil {
		t.Fatalf("OpenSplitSet: %v", err)
	}
	defer func() { _ = h.Close() }()
	cr, err := objstore.OpenSplitColumnSplit(h.Splits()[0], "")
	if err != nil {
		t.Fatalf("OpenSplitColumnSplit: %v", err)
	}
	sess := cr.NewSession()
	if got, err := sess.Int64("u32", 0); err != nil || got != 3_000_000_000 {
		t.Fatalf("u32[0]=%d err=%v want 3000000000", got, err)
	}
	if got, err := sess.Int64("u32", 1); err != nil || got != int64(math.MaxUint32) {
		t.Fatalf("u32[1]=%d err=%v want %d", got, err, int64(math.MaxUint32))
	}
	if got, err := sess.Int64("u64", 0); err != nil || got != math.MaxInt64 {
		t.Fatalf("u64[0]=%d err=%v want %d", got, err, int64(math.MaxInt64))
	}

	// 2. UINT64 > math.MaxInt64 (math.MaxUint64) MUST fail closed with overflow error.
	badPath := writeFile(t.TempDir(), "overflow.parquet", []unsignedIntParquetRow{
		{U32: 1, U64: math.MaxUint64},
	})
	if _, err := objstore.BuildSplitSetFromParquet(ctx, fsBackend, "uint-overflow", []string{badPath}, objstore.ParquetSplitBuildOptions{}); err == nil {
		t.Fatalf("expected error for UINT64 value exceeding math.MaxInt64")
	}
}

func TestParquetSplitBuilder_StreamingWithinSplitClusteredSortColdBlockRowsAndCustomMeta(t *testing.T) {
	ctx := context.Background()
	pqDir := t.TempDir()
	// 3 chronological files x 2 row groups x 150 rows = 900 rows (strictly monotonic timestamps across files).
	allRows, pattern := generateOTelParquetDataset(t, pqDir, 3, 2, 150)
	if len(allRows) != 900 {
		t.Fatalf("generated %d rows, want 900", len(allRows))
	}

	fsBackend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}

	const minuteNS = int64(60_000_000_000)
	callerMeta := map[string]string{"cluster_order": "perf8", "env": "test"}

	// Validation: negative BucketDiv and BucketDiv on non-Int64 must fail cleanly.
	if _, err := objstore.BuildSplitSetFromParquet(ctx, fsBackend, "bad-div1", []string{pattern}, objstore.ParquetSplitBuildOptions{
		WithinSplitSortKeys: []objstore.ParquetSplitSortKey{{Column: "Timestamp", BucketDiv: -1}},
	}); err == nil {
		t.Fatalf("expected error for negative BucketDiv")
	}
	if _, err := objstore.BuildSplitSetFromParquet(ctx, fsBackend, "bad-div2", []string{pattern}, objstore.ParquetSplitBuildOptions{
		WithinSplitSortKeys: []objstore.ParquetSplitSortKey{{Column: "ServiceName", BucketDiv: minuteNS}},
	}); err == nil {
		t.Fatalf("expected error for BucketDiv on non-Int64 column")
	}

	schema := []collections.ColumnSplitColumnSpec{
		{Name: "Timestamp", Type: collections.ColumnSplitInt64, BucketDiv: minuteNS},
		{Name: "ServiceName", Type: collections.ColumnSplitDictString, BuildRLE: true, BuildPartitionRanges: true, PartitionKeyColumn: "Timestamp"},
		{Name: "SeverityText", Type: collections.ColumnSplitDictString, BuildRLE: true},
		{Name: "ScopeName", Type: collections.ColumnSplitDictString},
		{Name: "Body", Type: collections.ColumnSplitString},
		{Name: "ResourceAttributes", Type: collections.ColumnSplitStringMap},
		{Name: "LogAttributes", Type: collections.ColumnSplitStringMap},
	}

	// Empty SortKeys triggers bounded-RAM streaming mode while WithinSplitSortKeys
	// applies Perf8's exact 5-key clustered order independently inside each split.
	manifest, err := objstore.BuildSplitSetFromParquet(ctx, fsBackend, "streaming-perf8", []string{pattern}, objstore.ParquetSplitBuildOptions{
		Schema:        schema,
		NumSplits:     4,
		BlockRows:     128,
		ColdBlockRows: 256,
		WithinSplitSortKeys: []objstore.ParquetSplitSortKey{
			{Column: "ServiceName", Desc: false},
			{Column: "Timestamp", Desc: true, BucketDiv: minuteNS},
			{Column: "SeverityText", Desc: false},
			{Column: "ScopeName", Desc: false},
			{Column: "Timestamp", Desc: true},
		},
		TimestampColumn: "Timestamp",
		PartitionColumn: "ServiceName",
		ColdColumns:     []string{"ResourceAttributes", "LogAttributes"},
		CustomMeta:      callerMeta,
		Concurrency:     2,
	})
	if err != nil {
		t.Fatalf("streaming BuildSplitSetFromParquet: %v", err)
	}
	if len(callerMeta) != 2 {
		t.Fatalf("caller CustomMeta map was mutated: %v", callerMeta)
	}
	if len(manifest.Splits) != 4 || manifest.TotalRows != uint64(len(allRows)) {
		t.Fatalf("unexpected splits=%d totalRows=%d", len(manifest.Splits), manifest.TotalRows)
	}

	// Because SortKeys was empty and input files are chronological, split timestamp
	// bounds stay non-overlapping / non-decreasing across splits.
	for i := 1; i < len(manifest.Splits); i++ {
		if manifest.Splits[i].MinTimestamp < manifest.Splits[i-1].MaxTimestamp {
			t.Fatalf("split %d MinTS %d < prev split MaxTS %d", i, manifest.Splits[i].MinTimestamp, manifest.Splits[i-1].MaxTimestamp)
		}
	}

	h, err := objstore.OpenSplitSet(ctx, "", fsBackend, "streaming-perf8", objstore.SplitSetOpenOptions{
		OpenSplits:  true,
		OpenOptions: objstore.OpenOptions{DisableDataCache: true},
	})
	if err != nil {
		t.Fatalf("OpenSplitSet: %v", err)
	}
	defer func() { _ = h.Close() }()

	floorDiv := func(v, d int64) int64 {
		q := v / d
		if v%d < 0 {
			q--
		}
		return q
	}

	var totalVerified uint64
	for _, entry := range h.Splits() {
		cm := entry.Descriptor.CustomMeta
		if cm["cluster_order"] != "perf8" || cm["env"] != "test" || cm["format"] != "columnsplit-v1" {
			t.Fatalf("split %s CustomMeta mismatch: %v", entry.Descriptor.SplitID, cm)
		}
		hotR, err := objstore.OpenSplitColumnSplit(entry, objstore.ColumnSplitAssetName)
		if err != nil {
			t.Fatalf("open hot: %v", err)
		}
		coldR, err := objstore.OpenSplitColumnSplit(entry, objstore.ColdColumnSplitAssetName)
		if err != nil {
			t.Fatalf("open cold: %v", err)
		}
		if hotR.BlockRows() != 128 {
			t.Fatalf("hot BlockRows=%d want 128", hotR.BlockRows())
		}
		if coldR.BlockRows() != 256 {
			t.Fatalf("cold ColdBlockRows=%d want 256", coldR.BlockRows())
		}

		// Verify exact 5-key clustered order inside each split and contiguous ServiceName runs.
		sess := hotR.NewSession()
		var (
			prevSvc   string
			prevMin   int64
			prevSev   string
			prevScope string
			prevTS    int64
		)
		for d := uint32(0); d < hotR.RowCount(); d++ {
			svc, _ := sess.String("ServiceName", d)
			ts, _ := sess.Int64("Timestamp", d)
			sev, _ := sess.String("SeverityText", d)
			scope, _ := sess.String("ScopeName", d)
			minB := floorDiv(ts, minuteNS)
			if d > 0 {
				ordered := true
				switch {
				case svc != prevSvc:
					ordered = svc > prevSvc
				case minB != prevMin:
					ordered = minB < prevMin
				case sev != prevSev:
					ordered = sev > prevSev
				case scope != prevScope:
					ordered = scope > prevScope
				default:
					ordered = ts <= prevTS
				}
				if !ordered {
					t.Fatalf("split %s doc %d violates WithinSplitSortKeys order", entry.Descriptor.SplitID, d)
				}
			}
			prevSvc, prevMin, prevSev, prevScope, prevTS = svc, minB, sev, scope, ts
		}
		totalVerified += uint64(hotR.RowCount())
	}
	if totalVerified != uint64(len(allRows)) {
		t.Fatalf("verified %d rows across splits, want %d", totalVerified, len(allRows))
	}
}

type bareRepeatedParquetRow struct {
	ID   int64   `parquet:"id"`
	Nums []int64 `parquet:"nums"` // bare repeated primitive without ,list wrapper
}

type nestedMapListValueRow struct {
	ID    int64               `parquet:"id"`
	Attrs map[string][]string `parquet:"attrs"`
}

type nestedMapStructVal struct {
	A string `parquet:"a"`
	B int64  `parquet:"b"`
}

type nestedMapStructValueRow struct {
	ID    int64                         `parquet:"id"`
	Attrs map[string]nestedMapStructVal `parquet:"attrs"`
}

func TestParquetSplitBuilder_RejectsBareRepeatedAndNestedMapValues(t *testing.T) {
	ctx := context.Background()
	fsBackend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}

	// 1. Bare repeated primitive field without LIST wrapper must fail under auto-inferred and explicit schemas.
	repPath := filepath.Join(t.TempDir(), "bare_repeated.parquet")
	{
		f, err := os.Create(repPath)
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		w := parquet.NewGenericWriter[bareRepeatedParquetRow](f)
		if _, err := w.Write([]bareRepeatedParquetRow{{ID: 1, Nums: []int64{10, 20}}}); err != nil {
			_ = f.Close()
			t.Fatalf("write: %v", err)
		}
		if err := w.Close(); err != nil {
			_ = f.Close()
			t.Fatalf("close: %v", err)
		}
		_ = f.Close()
	}
	if _, err := objstore.BuildSplitSetFromParquet(ctx, fsBackend, "rep-auto", []string{repPath}, objstore.ParquetSplitBuildOptions{}); err == nil {
		t.Fatalf("expected error for bare repeated field under auto-inferred schema")
	}
	if _, err := objstore.BuildSplitSetFromParquet(ctx, fsBackend, "rep-explicit", []string{repPath}, objstore.ParquetSplitBuildOptions{
		Schema: []collections.ColumnSplitColumnSpec{
			{Name: "id", Type: collections.ColumnSplitInt64},
			{Name: "nums", Type: collections.ColumnSplitInt64},
		},
	}); err == nil {
		t.Fatalf("expected error for bare repeated field under explicit scalar schema")
	}

	// 2. MAP with list values must fail under auto-inferred and explicit schemas.
	mapListPath := filepath.Join(t.TempDir(), "map_list_val.parquet")
	{
		f, err := os.Create(mapListPath)
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		w := parquet.NewGenericWriter[nestedMapListValueRow](f)
		if _, err := w.Write([]nestedMapListValueRow{{ID: 1, Attrs: map[string][]string{"k": {"a", "b"}}}}); err != nil {
			_ = f.Close()
			t.Fatalf("write: %v", err)
		}
		if err := w.Close(); err != nil {
			_ = f.Close()
			t.Fatalf("close: %v", err)
		}
		_ = f.Close()
	}
	if _, err := objstore.BuildSplitSetFromParquet(ctx, fsBackend, "maplist-auto", []string{mapListPath}, objstore.ParquetSplitBuildOptions{}); err == nil {
		t.Fatalf("expected error for MAP with list values under auto-inferred schema")
	}
	if _, err := objstore.BuildSplitSetFromParquet(ctx, fsBackend, "maplist-explicit", []string{mapListPath}, objstore.ParquetSplitBuildOptions{
		Schema: []collections.ColumnSplitColumnSpec{
			{Name: "id", Type: collections.ColumnSplitInt64},
			{Name: "attrs", Type: collections.ColumnSplitStringMap},
		},
	}); err == nil {
		t.Fatalf("expected error for MAP with list values under explicit schema")
	}

	// 3. MAP with struct values must fail under auto-inferred and explicit schemas.
	mapStructPath := filepath.Join(t.TempDir(), "map_struct_val.parquet")
	{
		f, err := os.Create(mapStructPath)
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		w := parquet.NewGenericWriter[nestedMapStructValueRow](f)
		if _, err := w.Write([]nestedMapStructValueRow{{ID: 1, Attrs: map[string]nestedMapStructVal{"k": {A: "x", B: 7}}}}); err != nil {
			_ = f.Close()
			t.Fatalf("write: %v", err)
		}
		if err := w.Close(); err != nil {
			_ = f.Close()
			t.Fatalf("close: %v", err)
		}
		_ = f.Close()
	}
	if _, err := objstore.BuildSplitSetFromParquet(ctx, fsBackend, "mapstruct-auto", []string{mapStructPath}, objstore.ParquetSplitBuildOptions{}); err == nil {
		t.Fatalf("expected error for MAP with struct values under auto-inferred schema")
	}
	if _, err := objstore.BuildSplitSetFromParquet(ctx, fsBackend, "mapstruct-explicit", []string{mapStructPath}, objstore.ParquetSplitBuildOptions{
		Schema: []collections.ColumnSplitColumnSpec{
			{Name: "id", Type: collections.ColumnSplitInt64},
			{Name: "attrs", Type: collections.ColumnSplitStringMap},
		},
	}); err == nil {
		t.Fatalf("expected error for MAP with struct values under explicit schema")
	}
}

type partPruningRow struct {
	Svc string `parquet:"svc"`
	Val int64  `parquet:"val"`
}

func TestParquetSplitBuilder_EmptyPartitionAndUnsetTimestampPruning(t *testing.T) {
	ctx := context.Background()
	p := filepath.Join(t.TempDir(), "part_pruning.parquet")
	{
		f, err := os.Create(p)
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		w := parquet.NewGenericWriter[partPruningRow](f)
		// Split 0: "" and "api"; Split 1: "billing" only.
		rows := []partPruningRow{
			{Svc: "", Val: 1},
			{Svc: "api", Val: 2},
			{Svc: "billing", Val: 3},
			{Svc: "billing", Val: 4},
		}
		if _, err := w.Write(rows); err != nil {
			_ = f.Close()
			t.Fatalf("write: %v", err)
		}
		if err := w.Close(); err != nil {
			_ = f.Close()
			t.Fatalf("close: %v", err)
		}
		_ = f.Close()
	}

	fsBackend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	// TimestampColumn intentionally unset!
	if _, err := objstore.BuildSplitSetFromParquet(ctx, fsBackend, "empty-part", []string{p}, objstore.ParquetSplitBuildOptions{
		NumSplits:       2,
		PartitionColumn: "svc",
	}); err != nil {
		t.Fatalf("BuildSplitSetFromParquet: %v", err)
	}

	h, err := objstore.OpenSplitSet(ctx, "", fsBackend, "empty-part", objstore.SplitSetOpenOptions{
		OpenSplits:  true,
		OpenOptions: objstore.OpenOptions{DisableDataCache: true},
	})
	if err != nil {
		t.Fatalf("OpenSplitSet: %v", err)
	}
	defer func() { _ = h.Close() }()

	// Empty partition value "" must be retained in split 0 and pruned from split 1.
	matchedEmpty := h.PruneSplits(objstore.SplitFilter{Services: []string{""}})
	if len(matchedEmpty) != 1 || matchedEmpty[0].Descriptor.SplitID != "split-0000" {
		t.Fatalf("PruneSplits(Services:[\"\"] ) matched %d splits, want only split-0000", len(matchedEmpty))
	}

	// Because TimestampColumn was unset, timestamp filters MUST NOT prune any split!
	for _, filt := range []objstore.SplitFilter{
		{MinTimestamp: 1_000_000},
		{MaxTimestamp: -1_000_000},
		{HasMinTimestamp: true, MinTimestamp: 0, HasMaxTimestamp: true, MaxTimestamp: 0},
	} {
		got := h.PruneSplits(filt)
		if len(got) != 2 {
			t.Fatalf("unset TimestampColumn split erroneously pruned by %+v: got %d want 2", filt, len(got))
		}
	}
}

func TestHTTPBackendPut_Rejects202Accepted(t *testing.T) {
	ctx := context.Background()
	var status int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(status)
	}))
	defer srv.Close()

	b := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
	for _, okCode := range []int{http.StatusOK, http.StatusCreated, http.StatusNoContent} {
		status = okCode
		if err := b.Put(ctx, "objects/test.bin", []byte("ok"), "application/octet-stream"); err != nil {
			t.Fatalf("Put status %d unexpected error: %v", okCode, err)
		}
	}
	status = http.StatusAccepted
	if err := b.Put(ctx, "objects/test.bin", []byte("queued"), "application/octet-stream"); err == nil {
		t.Fatalf("expected HTTPBackend.Put to reject HTTP 202 Accepted")
	}
}

type multiPageRow struct {
	Seq  int64  `parquet:"seq"`
	Svc  string `parquet:"svc"`
	Body string `parquet:"body"`
}

func TestParquetSplitBuilder_SingleLargeMultiPageRowGroupStreamingSplits(t *testing.T) {
	ctx := context.Background()
	const totalRows = 5000
	const numSplits = 10

	p := filepath.Join(t.TempDir(), "single_multipage_rg.parquet")
	{
		f, err := os.Create(p)
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		// Small PageBufferSize forces many data pages inside ONE single row group.
		w := parquet.NewGenericWriter[multiPageRow](f, parquet.PageBufferSize(4096))
		rows := make([]multiPageRow, totalRows)
		for i := 0; i < totalRows; i++ {
			rows[i] = multiPageRow{
				Seq:  int64(i),
				Svc:  fmt.Sprintf("svc-%02d", i%7),
				Body: fmt.Sprintf("single-row-group multi-page payload row=%05d padding=abcdefghij", i),
			}
		}
		if _, err := w.Write(rows); err != nil {
			_ = f.Close()
			t.Fatalf("write: %v", err)
		}
		if err := w.Close(); err != nil {
			_ = f.Close()
			t.Fatalf("close: %v", err)
		}
		_ = f.Close()
	}

	fsBackend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	manifest, err := objstore.BuildSplitSetFromParquet(ctx, fsBackend, "single-rg-stream", []string{p}, objstore.ParquetSplitBuildOptions{
		NumSplits: numSplits,
		WithinSplitSortKeys: []objstore.ParquetSplitSortKey{
			{Column: "svc", Desc: false},
			{Column: "seq", Desc: true},
		},
		PartitionColumn: "svc",
		Concurrency:     4,
	})
	if err != nil {
		t.Fatalf("BuildSplitSetFromParquet: %v", err)
	}
	if len(manifest.Splits) != numSplits || manifest.TotalRows != totalRows {
		t.Fatalf("splits=%d totalRows=%d want %d/%d", len(manifest.Splits), manifest.TotalRows, numSplits, totalRows)
	}

	h, err := objstore.OpenSplitSet(ctx, "", fsBackend, "single-rg-stream", objstore.SplitSetOpenOptions{
		OpenSplits:  true,
		OpenOptions: objstore.OpenOptions{DisableDataCache: true},
	})
	if err != nil {
		t.Fatalf("OpenSplitSet: %v", err)
	}
	defer func() { _ = h.Close() }()

	seen := make([]bool, totalRows)
	rowsPerSplit := totalRows / numSplits
	for sIdx, entry := range h.Splits() {
		r, err := objstore.OpenSplitColumnSplit(entry, "")
		if err != nil {
			t.Fatalf("open split %d: %v", sIdx, err)
		}
		if int(r.RowCount()) != rowsPerSplit {
			t.Fatalf("split %d rowCount=%d want %d", sIdx, r.RowCount(), rowsPerSplit)
		}
		lo := int64(sIdx * rowsPerSplit)
		hi := lo + int64(rowsPerSplit)
		sess := r.NewSession()
		var prevSvc string
		var prevSeq int64
		for d := uint32(0); d < r.RowCount(); d++ {
			seq, err := sess.Int64("seq", d)
			if err != nil {
				t.Fatalf("split %d doc %d seq err: %v", sIdx, d, err)
			}
			svc, err := sess.String("svc", d)
			if err != nil {
				t.Fatalf("split %d doc %d svc err: %v", sIdx, d, err)
			}
			body, err := sess.String("body", d)
			if err != nil {
				t.Fatalf("split %d doc %d body err: %v", sIdx, d, err)
			}
			if seq < lo || seq >= hi {
				t.Fatalf("split %d doc %d seq=%d outside expected range [%d, %d)", sIdx, d, seq, lo, hi)
			}
			if seen[seq] {
				t.Fatalf("duplicate seq %d across streaming splits", seq)
			}
			seen[seq] = true
			if svc != fmt.Sprintf("svc-%02d", seq%7) {
				t.Fatalf("seq %d svc=%q mismatch", seq, svc)
			}
			wantBody := fmt.Sprintf("single-row-group multi-page payload row=%05d padding=abcdefghij", seq)
			if body != wantBody {
				t.Fatalf("seq %d body=%q want %q", seq, body, wantBody)
			}
			if d > 0 && (svc < prevSvc || (svc == prevSvc && seq > prevSeq)) {
				t.Fatalf("split %d out of WithinSplitSortKeys order at doc %d", sIdx, d)
			}
			prevSvc = svc
			prevSeq = seq
		}
	}
	for i, ok := range seen {
		if !ok {
			t.Fatalf("missing seq %d across streaming splits", i)
		}
	}
}

func BenchmarkBuildSplitSetFromParquet(b *testing.B) {
	ctx := context.Background()
	pqDir := b.TempDir()
	allRows, pattern := generateOTelParquetDataset(b, pqDir, 2, 4, 2500) // 20,000 rows, 16 columns
	numRows := len(allRows)

	const minuteNS = int64(60_000_000_000)
	schema := []collections.ColumnSplitColumnSpec{
		{Name: "Timestamp", Type: collections.ColumnSplitInt64, BucketDiv: minuteNS, CodecProfile: collections.AutoCodecSpeed, HasCodecProfile: true},
		{Name: "ObservedTimestamp", Type: collections.ColumnSplitInt64},
		{Name: "TraceId", Type: collections.ColumnSplitString},
		{Name: "SpanId", Type: collections.ColumnSplitString},
		{Name: "TraceFlags", Type: collections.ColumnSplitUint8},
		{Name: "SeverityText", Type: collections.ColumnSplitDictString, BuildRLE: true, BoundsUint8Column: "SeverityNumber"},
		{Name: "SeverityNumber", Type: collections.ColumnSplitUint8},
		{Name: "ServiceName", Type: collections.ColumnSplitDictString, BuildRLE: true, BuildPartitionRanges: true, PartitionKeyColumn: "Timestamp"},
		{Name: "Body", Type: collections.ColumnSplitString},
		{Name: "ResourceSchemaUrl", Type: collections.ColumnSplitString},
		{Name: "ResourceAttributes", Type: collections.ColumnSplitStringMap},
		{Name: "ScopeSchemaUrl", Type: collections.ColumnSplitString},
		{Name: "ScopeName", Type: collections.ColumnSplitDictString},
		{Name: "ScopeVersion", Type: collections.ColumnSplitDictString},
		{Name: "ScopeAttributes", Type: collections.ColumnSplitStringMap},
		{Name: "LogAttributes", Type: collections.ColumnSplitStringMap},
	}

	var lastStats *objstore.ParquetSplitBuildStats
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		fsBackend, err := objstore.NewFSBackend(b.TempDir())
		if err != nil {
			b.Fatal(err)
		}
		_, st, err := objstore.BuildSplitSetFromParquetWithStats(ctx, fsBackend, "bench", []string{pattern}, objstore.ParquetSplitBuildOptions{
			Schema:    schema,
			NumSplits: 4,
			BlockRows: 4096,
			SortKeys: []objstore.ParquetSplitSortKey{
				{Column: "ServiceName", Desc: false},
				{Column: "Timestamp", Desc: true},
			},
			TimestampColumn: "Timestamp",
			PartitionColumn: "ServiceName",
			TextIndexColumn: "Body",
			TextIndexOptions: collections.TextV3WriterOptions{
				Analyzer:                    collections.TextAnalyzerSplitByNonAlpha,
				StorePositions:              true,
				CompressPositionsBitPack256: true,
				BuildLexiconBlockFilter:     true,
			},
			AutoCodecProfile: collections.AutoCodecBalanced,
		})
		if err != nil {
			b.Fatal(err)
		}
		lastStats = st
	}
	b.StopTimer()

	elapsed := b.Elapsed().Seconds()
	if elapsed > 0 {
		b.ReportMetric(float64(numRows*b.N)/elapsed, "rows/s")
	}
	if lastStats != nil {
		b.ReportMetric(float64(lastStats.ColumnSplitBytes), "tcs_bytes")
		b.ReportMetric(float64(lastStats.TextV3Bytes), "t3ix_bytes")
		b.ReportMetric(float64(lastStats.InputParquetBytes), "pq_bytes")
		if lastStats.InputParquetBytes > 0 {
			b.ReportMetric(float64(lastStats.ColumnSplitBytes)/float64(lastStats.InputParquetBytes), "tcs/pq_ratio")
		}
		b.ReportMetric(float64(lastStats.CodecCounts[collections.AutoBlockCodecRaw]), "blocks_raw")
		b.ReportMetric(float64(lastStats.CodecCounts[collections.AutoBlockCodecMinLZ]), "blocks_minlz")
		b.ReportMetric(float64(lastStats.CodecCounts[collections.AutoBlockCodecZSTD]), "blocks_zstd")
	}
}

func TestParquetSplitBuilder_ParallelStreamingParityAndServicesIndependence(t *testing.T) {
	ctx := context.Background()
	pqDir := t.TempDir()
	// 4 files x 3 row groups x 150 rows = 1,800 rows (12 row groups of 150 rows each).
	allRows, pattern := generateOTelParquetDataset(t, pqDir, 4, 3, 150)
	if len(allRows) != 1800 {
		t.Fatalf("generated %d rows, want 1800", len(allRows))
	}

	const minuteNS = int64(60_000_000_000)
	schema := []collections.ColumnSplitColumnSpec{
		{Name: "Timestamp", Type: collections.ColumnSplitInt64, BucketDiv: minuteNS, CodecProfile: collections.AutoCodecSpeed, HasCodecProfile: true},
		{Name: "ObservedTimestamp", Type: collections.ColumnSplitInt64},
		{Name: "TraceId", Type: collections.ColumnSplitString},
		{Name: "SpanId", Type: collections.ColumnSplitString},
		{Name: "TraceFlags", Type: collections.ColumnSplitUint8},
		{Name: "SeverityText", Type: collections.ColumnSplitDictString, BuildRLE: true, BoundsUint8Column: "SeverityNumber"},
		{Name: "SeverityNumber", Type: collections.ColumnSplitUint8},
		{Name: "ServiceName", Type: collections.ColumnSplitDictString, BuildRLE: true, BuildPartitionRanges: true, PartitionKeyColumn: "Timestamp"},
		{Name: "Body", Type: collections.ColumnSplitString},
		{Name: "ResourceSchemaUrl", Type: collections.ColumnSplitString},
		{Name: "ResourceAttributes", Type: collections.ColumnSplitStringMap},
		{Name: "ScopeSchemaUrl", Type: collections.ColumnSplitString},
		{Name: "ScopeName", Type: collections.ColumnSplitDictString},
		{Name: "ScopeVersion", Type: collections.ColumnSplitDictString},
		{Name: "ScopeAttributes", Type: collections.ColumnSplitStringMap},
		{Name: "LogAttributes", Type: collections.ColumnSplitStringMap},
	}

	var wantPhrase, wantInfix uint64
	for _, r := range allRows {
		if strings.Contains(r.Body, "upstream connection timeout") {
			wantPhrase++
		}
		if strings.Contains(r.Body, "checkoutflow") {
			wantInfix++
		}
	}

	cases := []struct {
		name      string
		numSplits int
		within    []objstore.ParquetSplitSortKey
	}{
		{
			name:      "CleanRGBoundaries_Sorted",
			numSplits: 4, // 450 rows/split == 3 RGs == 1 file per split
			within: []objstore.ParquetSplitSortKey{
				{Column: "ServiceName", Desc: false},
				{Column: "Timestamp", Desc: true},
			},
		},
		{
			name:      "CleanRGBoundaries_Unsorted",
			numSplits: 4, // exercises identity-order zero-copy path
			within:    nil,
		},
		{
			name:      "MixedStraddlingUnits",
			numSplits: 8, // 225 rows/split -> 4 parallel 2-split straddling units
			within: []objstore.ParquetSplitSortKey{
				{Column: "ServiceName", Desc: false},
				{Column: "Timestamp", Desc: true},
			},
		},
		{
			name:      "AllStraddlingSingleUnit",
			numSplits: 5, // 360 rows/split -> straddles across RGs
			within: []objstore.ParquetSplitSortKey{
				{Column: "ServiceName", Desc: false},
				{Column: "Timestamp", Desc: true},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b1, err := objstore.NewFSBackend(t.TempDir())
			if err != nil {
				t.Fatalf("NewFSBackend(1): %v", err)
			}
			b4, err := objstore.NewFSBackend(t.TempDir())
			if err != nil {
				t.Fatalf("NewFSBackend(4): %v", err)
			}

			makeOpts := func(conc int) objstore.ParquetSplitBuildOptions {
				return objstore.ParquetSplitBuildOptions{
					SetID:               "parity-" + tc.name,
					Schema:              schema,
					NumSplits:           tc.numSplits,
					BlockRows:           128,
					WithinSplitSortKeys: tc.within,
					TimestampColumn:     "Timestamp",
					PartitionColumn:     "ServiceName",
					TextIndexColumn:     "Body",
					TextIndexOptions: collections.TextV3WriterOptions{
						Analyzer:                    collections.TextAnalyzerSplitByNonAlpha,
						StorePositions:              true,
						CompressPositionsBitPack256: true,
						BuildLexiconBlockFilter:     true,
					},
					ColdColumns:      []string{"ResourceAttributes", "ScopeAttributes", "LogAttributes"},
					AutoCodecProfile: collections.AutoCodecBalanced,
					Concurrency:      conc,
				}
			}

			m1, err := objstore.BuildSplitSetFromParquet(ctx, b1, "ds", []string{pattern}, makeOpts(1))
			if err != nil {
				t.Fatalf("Build(conc=1): %v", err)
			}
			m4, err := objstore.BuildSplitSetFromParquet(ctx, b4, "ds", []string{pattern}, makeOpts(4))
			if err != nil {
				t.Fatalf("Build(conc=4): %v", err)
			}

			// Force GC to ensure SplitDescriptor.Services remains intact and
			// independent after per-split ingest tables are reclaimed.
			runtime.GC()

			// 1. Assert bit-for-bit identical SplitSetManifest and asset SHA-256 hashes.
			if m1.TotalRows != uint64(len(allRows)) || m4.TotalRows != m1.TotalRows {
				t.Fatalf("TotalRows mismatch: m1=%d m4=%d want=%d", m1.TotalRows, m4.TotalRows, len(allRows))
			}
			if m1.TotalBytes != m4.TotalBytes {
				t.Fatalf("TotalBytes mismatch: m1=%d m4=%d", m1.TotalBytes, m4.TotalBytes)
			}
			if len(m1.Splits) != tc.numSplits || len(m4.Splits) != tc.numSplits {
				t.Fatalf("Splits len mismatch: m1=%d m4=%d want=%d", len(m1.Splits), len(m4.Splits), tc.numSplits)
			}

			// Verify Services slices are sorted, unique, identical, and independent across splits.
			for i := range m1.Splits {
				s1, s4 := m1.Splits[i], m4.Splits[i]
				if s1.SplitID != s4.SplitID || s1.Prefix != s4.Prefix || s1.RowCount != s4.RowCount ||
					s1.MinTimestamp != s4.MinTimestamp || s1.MaxTimestamp != s4.MaxTimestamp || s1.TotalBytes != s4.TotalBytes {
					t.Fatalf("split %d descriptor mismatch:\n  m1=%+v\n  m4=%+v", i, s1, s4)
				}
				if !slices.Equal(s1.Services, s4.Services) {
					t.Fatalf("split %d Services mismatch: m1=%v m4=%v", i, s1.Services, s4.Services)
				}
				if !slices.IsSorted(s4.Services) {
					t.Fatalf("split %d Services not sorted: %v", i, s4.Services)
				}
				if len(s1.Assets) != len(s4.Assets) {
					t.Fatalf("split %d assets len mismatch: %d vs %d", i, len(s1.Assets), len(s4.Assets))
				}
				for ai := range s1.Assets {
					if s1.Assets[ai] != s4.Assets[ai] {
						t.Fatalf("split %d asset %d mismatch:\n  m1=%+v\n  m4=%+v", i, ai, s1.Assets[ai], s4.Assets[ai])
					}
				}
			}

			// Mutating a cloned manifest's Services slice must not affect m4.
			savedSvc0 := slices.Clone(m4.Splits[0].Services)
			if len(m1.Splits[0].Services) > 0 {
				m1.Splits[0].Services[0] = "mutated-service"
			}
			if !slices.Equal(m4.Splits[0].Services, savedSvc0) {
				t.Fatalf("m4 Services unexpectedly affected by m1 mutation")
			}

			// 2. Open both SplitSets and assert identical T3CS column contents & T3IX search hits.
			h1, err := objstore.OpenSplitSet(ctx, "", b1, "ds", objstore.SplitSetOpenOptions{
				OpenSplits:  true,
				OpenOptions: objstore.OpenOptions{DisableDataCache: true},
			})
			if err != nil {
				t.Fatalf("OpenSplitSet(1): %v", err)
			}
			defer func() { _ = h1.Close() }()

			h4, err := objstore.OpenSplitSet(ctx, "", b4, "ds", objstore.SplitSetOpenOptions{
				OpenSplits:  true,
				OpenOptions: objstore.OpenOptions{DisableDataCache: true},
			})
			if err != nil {
				t.Fatalf("OpenSplitSet(4): %v", err)
			}
			defer func() { _ = h4.Close() }()

			phraseExpr := collections.TextV3Phrase([]string{"upstream", "connection", "timeout"}, 0)
			infixExpr := collections.TextV3Infix("checkoutflow")

			var gotPhrase, gotInfix uint64
			var totalRowsRead uint64
			for si := range h1.Splits() {
				e1, e4 := h1.Splits()[si], h4.Splits()[si]
				hot1, err := objstore.OpenSplitColumnSplit(e1, objstore.ColumnSplitAssetName)
				if err != nil {
					t.Fatalf("open hot1 split %d: %v", si, err)
				}
				hot4, err := objstore.OpenSplitColumnSplit(e4, objstore.ColumnSplitAssetName)
				if err != nil {
					t.Fatalf("open hot4 split %d: %v", si, err)
				}
				cold1, err := objstore.OpenSplitColumnSplit(e1, objstore.ColdColumnSplitAssetName)
				if err != nil {
					t.Fatalf("open cold1 split %d: %v", si, err)
				}
				cold4, err := objstore.OpenSplitColumnSplit(e4, objstore.ColdColumnSplitAssetName)
				if err != nil {
					t.Fatalf("open cold4 split %d: %v", si, err)
				}
				if hot1.RowCount() != hot4.RowCount() || cold1.RowCount() != cold4.RowCount() || hot1.RowCount() != cold1.RowCount() {
					t.Fatalf("split %d row count mismatch: hot1=%d hot4=%d cold1=%d cold4=%d",
						si, hot1.RowCount(), hot4.RowCount(), cold1.RowCount(), cold4.RowCount())
				}

				sh1, sh4 := hot1.NewSession(), hot4.NewSession()
				sc1, sc4 := cold1.NewSession(), cold4.NewSession()
				seenServices := make(map[string]struct{})
				for d := uint32(0); d < hot1.RowCount(); d++ {
					ts1, _ := sh1.Int64("Timestamp", d)
					ts4, _ := sh4.Int64("Timestamp", d)
					ots1, _ := sh1.Int64("ObservedTimestamp", d)
					ots4, _ := sh4.Int64("ObservedTimestamp", d)
					tf1, _ := sh1.Uint8("TraceFlags", d)
					tf4, _ := sh4.Uint8("TraceFlags", d)
					sn1, _ := sh1.Uint8("SeverityNumber", d)
					sn4, _ := sh4.Uint8("SeverityNumber", d)
					svc1, _ := sh1.String("ServiceName", d)
					svc4, _ := sh4.String("ServiceName", d)
					sev1, _ := sh1.String("SeverityText", d)
					sev4, _ := sh4.String("SeverityText", d)
					body1, _ := sh1.String("Body", d)
					body4, _ := sh4.String("Body", d)
					tr1, _ := sh1.String("TraceId", d)
					tr4, _ := sh4.String("TraceId", d)
					if ts1 != ts4 || ots1 != ots4 || tf1 != tf4 || sn1 != sn4 ||
						svc1 != svc4 || sev1 != sev4 || body1 != body4 || tr1 != tr4 {
						t.Fatalf("split %d doc %d hot column mismatch between conc=1 and conc=4", si, d)
					}
					seenServices[svc4] = struct{}{}

					for _, mapCol := range []string{"ResourceAttributes", "ScopeAttributes", "LogAttributes"} {
						mp1, err1 := sc1.StringMap(mapCol, d)
						mp4, err4 := sc4.StringMap(mapCol, d)
						if err1 != nil || err4 != nil || !maps.Equal(mp1, mp4) {
							t.Fatalf("split %d doc %d %s mismatch: err=(%v,%v) map1=%v map4=%v", si, d, mapCol, err1, err4, mp1, mp4)
						}
					}
				}
				// Verify Services descriptor exactly equals the split's distinct ServiceName set.
				if len(seenServices) != len(e4.Descriptor.Services) {
					t.Fatalf("split %d Services count=%d want %d", si, len(e4.Descriptor.Services), len(seenServices))
				}
				for _, svc := range e4.Descriptor.Services {
					if _, ok := seenServices[svc]; !ok {
						t.Fatalf("split %d unexpected service %q in descriptor", si, svc)
					}
				}

				txt1, err := objstore.OpenSplitTextV3(e1, objstore.TextV3AssetName)
				if err != nil {
					t.Fatalf("open txt1 split %d: %v", si, err)
				}
				txt4, err := objstore.OpenSplitTextV3(e4, objstore.TextV3AssetName)
				if err != nil {
					t.Fatalf("open txt4 split %d: %v", si, err)
				}
				p1, err := txt1.CountWithOptions(phraseExpr, collections.TextV3ExecOptions{})
				if err != nil {
					t.Fatalf("txt1 phrase: %v", err)
				}
				p4, err := txt4.CountWithOptions(phraseExpr, collections.TextV3ExecOptions{})
				if err != nil {
					t.Fatalf("txt4 phrase: %v", err)
				}
				if p1 != p4 {
					t.Fatalf("split %d phrase count mismatch: %d vs %d", si, p1, p4)
				}
				i1, err := txt1.CountWithOptions(infixExpr, collections.TextV3ExecOptions{})
				if err != nil {
					t.Fatalf("txt1 infix: %v", err)
				}
				i4, err := txt4.CountWithOptions(infixExpr, collections.TextV3ExecOptions{})
				if err != nil {
					t.Fatalf("txt4 infix: %v", err)
				}
				if i1 != i4 {
					t.Fatalf("split %d infix count mismatch: %d vs %d", si, i1, i4)
				}
				gotPhrase += p4
				gotInfix += i4
				totalRowsRead += uint64(hot4.RowCount())
			}

			if totalRowsRead != uint64(len(allRows)) {
				t.Fatalf("totalRowsRead=%d want %d", totalRowsRead, len(allRows))
			}
			if gotPhrase != wantPhrase || gotInfix != wantInfix {
				t.Fatalf("T3IX hits mismatch: phrase=%d/%d infix=%d/%d", gotPhrase, wantPhrase, gotInfix, wantInfix)
			}
		})
	}
}

type allTypesNullableParquetRow struct {
	TSMillis int64             `parquet:"ts_millis,timestamp(millisecond)"`
	TSMicros int64             `parquet:"ts_micros,timestamp(microsecond)"`
	OptI64   *int64            `parquet:"opt_i64,optional"`
	OptI32   *int32            `parquet:"opt_i32,optional"`
	OptU8    *uint8            `parquet:"opt_u8,optional"`
	OptBool  *bool             `parquet:"opt_bool,optional"`
	OptStr   *string           `parquet:"opt_str,optional"`
	DictStr  *string           `parquet:"dict_str,optional,dict"`
	OptBytes []byte            `parquet:"opt_bytes,optional"`
	Fixed    [8]byte           `parquet:"fixed"`
	F32      float32           `parquet:"f32"`
	F64      float64           `parquet:"f64"`
	Attrs    map[string]string `parquet:"attrs,optional"`
}

func TestParquetSplitBuilder_DirectColumnarAllTypesAndNulls(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	p := filepath.Join(dir, "all_types.parquet")

	i64Ptr := func(v int64) *int64 { return &v }
	i32Ptr := func(v int32) *int32 { return &v }
	u8Ptr := func(v uint8) *uint8 { return &v }
	boolPtr := func(v bool) *bool { return &v }
	strPtr := func(v string) *string { return &v }

	// RG 0: all optional fields NULL (exercises all-null page fast path).
	rg0 := []allTypesNullableParquetRow{
		{TSMillis: 1_700_000_000_000, TSMicros: 1_700_000_000_000_000, Fixed: [8]byte{'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'}, F32: 1.5, F64: 2.25},
		{TSMillis: 1_700_000_001_000, TSMicros: 1_700_000_001_000_000, Fixed: [8]byte{'0', '1', '2', '3', '4', '5', '6', '7'}, F32: -3.5, F64: 4.75},
	}
	// RG 1: mixed nulls and non-nulls, dict strings, maps (nil, empty, multi-key).
	rg1 := []allTypesNullableParquetRow{
		{
			TSMillis: 1_700_000_002_000,
			TSMicros: 1_700_000_002_500_000,
			OptI64:   i64Ptr(-42),
			OptI32:   i32Ptr(1234),
			OptU8:    u8Ptr(7),
			OptBool:  boolPtr(true),
			OptStr:   strPtr("hello"),
			DictStr:  strPtr("svc-a"),
			OptBytes: []byte{0xde, 0xad, 0xbe, 0xef},
			Fixed:    [8]byte{'f', 'i', 'x', 'e', 'd', '0', '0', '1'},
			F32:      0.5,
			F64:      10.125,
			Attrs:    map[string]string{"k1": "v1", "k2": "v2"},
		},
		{
			TSMillis: 1_700_000_003_000,
			TSMicros: 1_700_000_003_250_000,
			OptI64:   nil,
			OptI32:   nil,
			OptU8:    nil,
			OptBool:  boolPtr(false),
			OptStr:   nil,
			DictStr:  nil,
			OptBytes: nil,
			Fixed:    [8]byte{'f', 'i', 'x', 'e', 'd', '0', '0', '2'},
			F32:      2.0,
			F64:      -8.5,
			Attrs:    map[string]string{},
		},
		{
			TSMillis: 1_700_000_004_000,
			TSMicros: 1_700_000_004_750_000,
			OptI64:   i64Ptr(999_999),
			OptI32:   i32Ptr(-9),
			OptU8:    u8Ptr(255),
			OptBool:  nil,
			OptStr:   strPtr("world"),
			DictStr:  strPtr("svc-a"),
			OptBytes: []byte("xyz"),
			Fixed:    [8]byte{'f', 'i', 'x', 'e', 'd', '0', '0', '3'},
			F32:      3.25,
			F64:      0,
			Attrs:    nil,
		},
	}

	f, err := os.Create(p)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	w := parquet.NewGenericWriter[allTypesNullableParquetRow](f)
	if _, err := w.Write(rg0); err != nil {
		_ = f.Close()
		t.Fatalf("write rg0: %v", err)
	}
	if err := w.Flush(); err != nil {
		_ = f.Close()
		t.Fatalf("flush rg0: %v", err)
	}
	if _, err := w.Write(rg1); err != nil {
		_ = f.Close()
		t.Fatalf("write rg1: %v", err)
	}
	if err := w.Close(); err != nil {
		_ = f.Close()
		t.Fatalf("close writer: %v", err)
	}
	_ = f.Close()

	schema := []collections.ColumnSplitColumnSpec{
		{Name: "ts_millis", Type: collections.ColumnSplitInt64},
		{Name: "ts_micros", Type: collections.ColumnSplitInt64},
		{Name: "opt_i64", Type: collections.ColumnSplitInt64},
		{Name: "opt_i32", Type: collections.ColumnSplitInt64},
		{Name: "opt_u8", Type: collections.ColumnSplitUint8},
		{Name: "opt_bool", Type: collections.ColumnSplitUint8},
		{Name: "opt_str", Type: collections.ColumnSplitString},
		{Name: "dict_str", Type: collections.ColumnSplitDictString},
		{Name: "opt_bytes", Type: collections.ColumnSplitBytes},
		{Name: "fixed", Type: collections.ColumnSplitString},
		{Name: "f32", Type: collections.ColumnSplitString},
		{Name: "f64", Type: collections.ColumnSplitString},
		{Name: "attrs", Type: collections.ColumnSplitStringMap},
	}

	fsBackend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	if _, err := objstore.BuildSplitSetFromParquet(ctx, fsBackend, "alltypes", []string{p}, objstore.ParquetSplitBuildOptions{
		Schema:          schema,
		NumSplits:       1,
		TimestampColumn: "ts_millis",
		PartitionColumn: "dict_str",
	}); err != nil {
		t.Fatalf("BuildSplitSetFromParquet: %v", err)
	}

	h, err := objstore.OpenSplitSet(ctx, "", fsBackend, "alltypes", objstore.SplitSetOpenOptions{
		OpenSplits:  true,
		OpenOptions: objstore.OpenOptions{DisableDataCache: true},
	})
	if err != nil {
		t.Fatalf("OpenSplitSet: %v", err)
	}
	defer func() { _ = h.Close() }()

	cr, err := objstore.OpenSplitColumnSplit(h.Splits()[0], "")
	if err != nil {
		t.Fatalf("OpenSplitColumnSplit: %v", err)
	}
	if cr.RowCount() != 5 {
		t.Fatalf("RowCount=%d want 5", cr.RowCount())
	}
	sess := cr.NewSession()

	// Row 0 (all-null optional RG):
	if got, _ := sess.Int64("ts_millis", 0); got != 1_700_000_000_000*1_000_000 {
		t.Fatalf("row 0 ts_millis=%d", got)
	}
	if got, _ := sess.Int64("ts_micros", 0); got != 1_700_000_000_000_000*1_000 {
		t.Fatalf("row 0 ts_micros=%d", got)
	}
	if got, _ := sess.Int64("opt_i64", 0); got != 0 {
		t.Fatalf("row 0 opt_i64=%d want 0", got)
	}
	if got, _ := sess.String("dict_str", 0); got != "" {
		t.Fatalf("row 0 dict_str=%q want empty", got)
	}
	if got, _ := sess.String("fixed", 0); got != "abcdefgh" {
		t.Fatalf("row 0 fixed=%q want abcdefgh", got)
	}
	if got, _ := sess.String("f32", 0); got != "1.5" {
		t.Fatalf("row 0 f32=%q want 1.5", got)
	}

	// Row 2 (populated row in RG 1):
	if got, _ := sess.Int64("opt_i64", 2); got != -42 {
		t.Fatalf("row 2 opt_i64=%d want -42", got)
	}
	if got, _ := sess.Int64("opt_i32", 2); got != 1234 {
		t.Fatalf("row 2 opt_i32=%d want 1234", got)
	}
	if got, _ := sess.Uint8("opt_u8", 2); got != 7 {
		t.Fatalf("row 2 opt_u8=%d want 7", got)
	}
	if got, _ := sess.Uint8("opt_bool", 2); got != 1 {
		t.Fatalf("row 2 opt_bool=%d want 1", got)
	}
	if got, _ := sess.String("opt_str", 2); got != "hello" {
		t.Fatalf("row 2 opt_str=%q want hello", got)
	}
	if got, _ := sess.String("dict_str", 2); got != "svc-a" {
		t.Fatalf("row 2 dict_str=%q want svc-a", got)
	}
	if got, _ := sess.Bytes("opt_bytes", 2); !bytes.Equal(got, []byte{0xde, 0xad, 0xbe, 0xef}) {
		t.Fatalf("row 2 opt_bytes=%x", got)
	}
	if got, _ := sess.StringMap("attrs", 2); !maps.Equal(got, map[string]string{"k1": "v1", "k2": "v2"}) {
		t.Fatalf("row 2 attrs=%v", got)
	}

	// Row 3 (nulls & empty map in RG 1):
	if got, _ := sess.Uint8("opt_bool", 3); got != 0 {
		t.Fatalf("row 3 opt_bool=%d want 0", got)
	}
	if got, _ := sess.String("dict_str", 3); got != "" {
		t.Fatalf("row 3 dict_str=%q want empty", got)
	}
	if got, _ := sess.StringMap("attrs", 3); len(got) != 0 {
		t.Fatalf("row 3 attrs=%v want empty", got)
	}

	// Row 4 (non-null + nil map in RG 1):
	if got, _ := sess.Int64("opt_i64", 4); got != 999_999 {
		t.Fatalf("row 4 opt_i64=%d want 999999", got)
	}
	if got, _ := sess.Uint8("opt_u8", 4); got != 255 {
		t.Fatalf("row 4 opt_u8=%d want 255", got)
	}
	if got, _ := sess.String("dict_str", 4); got != "svc-a" {
		t.Fatalf("row 4 dict_str=%q want svc-a", got)
	}
	if got, _ := sess.StringMap("attrs", 4); len(got) != 0 {
		t.Fatalf("row 4 attrs=%v want empty", got)
	}

	// Verify context cancellation fails cleanly.
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := objstore.BuildSplitSetFromParquet(cancelCtx, fsBackend, "canceled", []string{p}, objstore.ParquetSplitBuildOptions{
		Schema:      schema,
		NumSplits:   2,
		Concurrency: 2,
	}); err == nil {
		t.Fatalf("expected error on canceled context")
	}
}

func BenchmarkBuildSplitSetFromParquet_Streaming100k(b *testing.B) {
	ctx := context.Background()
	pqDir := b.TempDir()
	// 8 files x 2 row groups x 6,250 rows = 100,000 OTel rows, 16 columns.
	allRows, pattern := generateOTelParquetDataset(b, pqDir, 8, 2, 6250)
	numRows := len(allRows)

	const minuteNS = int64(60_000_000_000)
	schema := []collections.ColumnSplitColumnSpec{
		{Name: "Timestamp", Type: collections.ColumnSplitInt64, BucketDiv: minuteNS, CodecProfile: collections.AutoCodecSpeed, HasCodecProfile: true},
		{Name: "ObservedTimestamp", Type: collections.ColumnSplitInt64},
		{Name: "TraceId", Type: collections.ColumnSplitString},
		{Name: "SpanId", Type: collections.ColumnSplitString},
		{Name: "TraceFlags", Type: collections.ColumnSplitUint8},
		{Name: "SeverityText", Type: collections.ColumnSplitDictString, BuildRLE: true, BoundsUint8Column: "SeverityNumber"},
		{Name: "SeverityNumber", Type: collections.ColumnSplitUint8},
		{Name: "ServiceName", Type: collections.ColumnSplitDictString, BuildRLE: true, BuildPartitionRanges: true, PartitionKeyColumn: "Timestamp"},
		{Name: "Body", Type: collections.ColumnSplitString},
		{Name: "ResourceSchemaUrl", Type: collections.ColumnSplitString},
		{Name: "ResourceAttributes", Type: collections.ColumnSplitStringMap},
		{Name: "ScopeSchemaUrl", Type: collections.ColumnSplitString},
		{Name: "ScopeName", Type: collections.ColumnSplitDictString},
		{Name: "ScopeVersion", Type: collections.ColumnSplitDictString},
		{Name: "ScopeAttributes", Type: collections.ColumnSplitStringMap},
		{Name: "LogAttributes", Type: collections.ColumnSplitStringMap},
	}

	var lastStats *objstore.ParquetSplitBuildStats
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		fsBackend, err := objstore.NewFSBackend(b.TempDir())
		if err != nil {
			b.Fatal(err)
		}
		_, st, err := objstore.BuildSplitSetFromParquetWithStats(ctx, fsBackend, "bench-stream-100k", []string{pattern}, objstore.ParquetSplitBuildOptions{
			Schema:    schema,
			NumSplits: 8,
			BlockRows: 4096,
			SortKeys:  nil, // streaming mode
			WithinSplitSortKeys: []objstore.ParquetSplitSortKey{
				{Column: "ServiceName", Desc: false},
				{Column: "Timestamp", Desc: true},
			},
			TimestampColumn: "Timestamp",
			PartitionColumn: "ServiceName",
			TextIndexColumn: "Body",
			TextIndexOptions: collections.TextV3WriterOptions{
				Analyzer:                    collections.TextAnalyzerSplitByNonAlpha,
				StorePositions:              true,
				CompressPositionsBitPack256: true,
				BuildLexiconBlockFilter:     true,
			},
			AutoCodecProfile: collections.AutoCodecBalanced,
		})
		if err != nil {
			b.Fatal(err)
		}
		lastStats = st
	}
	b.StopTimer()

	elapsed := b.Elapsed().Seconds()
	if elapsed > 0 {
		b.ReportMetric(float64(numRows*b.N)/elapsed, "rows/s")
	}
	if lastStats != nil {
		b.ReportMetric(float64(lastStats.ColumnSplitBytes), "tcs_bytes")
		b.ReportMetric(float64(lastStats.TextV3Bytes), "t3ix_bytes")
		b.ReportMetric(float64(lastStats.InputParquetBytes), "pq_bytes")
		if lastStats.InputParquetBytes > 0 {
			b.ReportMetric(float64(lastStats.ColumnSplitBytes)/float64(lastStats.InputParquetBytes), "tcs/pq_ratio")
		}
		b.ReportMetric(float64(lastStats.CodecCounts[collections.AutoBlockCodecRaw]), "blocks_raw")
		b.ReportMetric(float64(lastStats.CodecCounts[collections.AutoBlockCodecMinLZ]), "blocks_minlz")
		b.ReportMetric(float64(lastStats.CodecCounts[collections.AutoBlockCodecZSTD]), "blocks_zstd")
	}
}

type straddleConcurrencyBackend struct {
	objstore.Backend
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
	putCount    atomic.Int32
	failAtPut   int32
	putDelay    time.Duration
	failErr     error
}

func (b *straddleConcurrencyBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	cur := b.inFlight.Add(1)
	defer b.inFlight.Add(-1)
	for {
		prev := b.maxInFlight.Load()
		if cur <= prev || b.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	n := b.putCount.Add(1)
	if b.putDelay > 0 {
		select {
		case <-time.After(b.putDelay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if b.failAtPut > 0 && n == b.failAtPut {
		return b.failErr
	}
	return b.Backend.Put(ctx, key, data, contentType)
}

func TestParquetSplitBuilder_StraddlingUnitParallelFinishPipelining(t *testing.T) {
	ctx := context.Background()
	pqDir := t.TempDir()
	// 1 file x 1 single row group of 4,000 rows split 4 ways -> 1 straddling unit.
	_, pattern := generateOTelParquetDataset(t, pqDir, 1, 1, 4000)

	const minuteNS = int64(60_000_000_000)
	schema := []collections.ColumnSplitColumnSpec{
		{Name: "Timestamp", Type: collections.ColumnSplitInt64, BucketDiv: minuteNS, CodecProfile: collections.AutoCodecSpeed, HasCodecProfile: true},
		{Name: "SeverityText", Type: collections.ColumnSplitDictString, BuildRLE: true},
		{Name: "SeverityNumber", Type: collections.ColumnSplitUint8},
		{Name: "ServiceName", Type: collections.ColumnSplitDictString, BuildRLE: true, BuildPartitionRanges: true, PartitionKeyColumn: "Timestamp"},
		{Name: "Body", Type: collections.ColumnSplitString},
		{Name: "LogAttributes", Type: collections.ColumnSplitStringMap},
	}

	makeOpts := func(conc int) objstore.ParquetSplitBuildOptions {
		return objstore.ParquetSplitBuildOptions{
			Schema:    schema,
			NumSplits: 4,
			BlockRows: 256,
			WithinSplitSortKeys: []objstore.ParquetSplitSortKey{
				{Column: "ServiceName"},
				{Column: "Timestamp", Desc: true},
			},
			TimestampColumn: "Timestamp",
			PartitionColumn: "ServiceName",
			TextIndexColumn: "Body",
			TextIndexOptions: collections.TextV3WriterOptions{
				Analyzer:                    collections.TextAnalyzerSplitByNonAlpha,
				StorePositions:              true,
				CompressPositionsBitPack256: true,
				BuildLexiconBlockFilter:     true,
			},
			AutoCodecProfile: collections.AutoCodecBalanced,
			Concurrency:      conc,
		}
	}

	fsSeq, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	mSeq, stSeq, err := objstore.BuildSplitSetFromParquetWithStats(ctx, fsSeq, "straddle-seq", []string{pattern}, makeOpts(1))
	if err != nil {
		t.Fatalf("seq build: %v", err)
	}

	fsParBase, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	parBackend := &straddleConcurrencyBackend{
		Backend:  fsParBase,
		putDelay: 15 * time.Millisecond,
	}
	mPar, stPar, err := objstore.BuildSplitSetFromParquetWithStats(ctx, parBackend, "straddle-par", []string{pattern}, makeOpts(4))
	if err != nil {
		t.Fatalf("par build: %v", err)
	}

	if got := parBackend.maxInFlight.Load(); got < 2 {
		t.Fatalf("expected straddling unit to pipeline split finishes in parallel (maxInFlight=%d, want >= 2)", got)
	}
	if len(mSeq.Splits) != len(mPar.Splits) || len(mPar.Splits) != 4 {
		t.Fatalf("split count mismatch: seq=%d par=%d", len(mSeq.Splits), len(mPar.Splits))
	}
	if stSeq.ColumnSplitBytes != stPar.ColumnSplitBytes || stSeq.TextV3Bytes != stPar.TextV3Bytes {
		t.Fatalf("byte count mismatch: seq=(%d,%d) par=(%d,%d)", stSeq.ColumnSplitBytes, stSeq.TextV3Bytes, stPar.ColumnSplitBytes, stPar.TextV3Bytes)
	}
	for i := range mSeq.Splits {
		if mSeq.Splits[i].RowCount != mPar.Splits[i].RowCount {
			t.Fatalf("split %d row count mismatch: seq=%d par=%d", i, mSeq.Splits[i].RowCount, mPar.Splits[i].RowCount)
		}
		if !slices.Equal(mSeq.Splits[i].Services, mPar.Splits[i].Services) {
			t.Fatalf("split %d services mismatch: seq=%v par=%v", i, mSeq.Splits[i].Services, mPar.Splits[i].Services)
		}
		if len(mSeq.Splits[i].Assets) != len(mPar.Splits[i].Assets) {
			t.Fatalf("split %d assets count mismatch: seq=%d par=%d", i, len(mSeq.Splits[i].Assets), len(mPar.Splits[i].Assets))
		}
		for j := range mSeq.Splits[i].Assets {
			aSeq := mSeq.Splits[i].Assets[j]
			aPar := mPar.Splits[i].Assets[j]
			if aSeq.Path != aPar.Path || aSeq.Bytes != aPar.Bytes || aSeq.SHA256 != aPar.SHA256 {
				t.Fatalf("split %d asset %d mismatch: seq=%+v par=%+v", i, j, aSeq, aPar)
			}
			bSeq, err := fsSeq.Get(ctx, "straddle-seq/"+strings.TrimSuffix(mSeq.Splits[i].Prefix, "/")+"/"+strings.TrimPrefix(aSeq.ObjectKey, "/"))
			if err != nil {
				t.Fatal(err)
			}
			bPar, err := fsParBase.Get(ctx, "straddle-par/"+strings.TrimSuffix(mPar.Splits[i].Prefix, "/")+"/"+strings.TrimPrefix(aPar.ObjectKey, "/"))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(bSeq, bPar) {
				t.Fatalf("split %d asset %d (%s) bytes differ between seq and pipelined straddle build", i, j, aSeq.Path)
			}
		}
	}

	// Verify mid-stream upload error cancels cleanly without deadlock or goroutine leak.
	fsErrBase, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	boom := errors.New("injected split upload failure")
	errBackend := &straddleConcurrencyBackend{
		Backend:   fsErrBase,
		failAtPut: 2,
		putDelay:  5 * time.Millisecond,
		failErr:   boom,
	}
	if _, _, err := objstore.BuildSplitSetFromParquetWithStats(ctx, errBackend, "straddle-err", []string{pattern}, makeOpts(4)); !errors.Is(err, boom) {
		t.Fatalf("expected injected upload error %v, got %v", boom, err)
	}
}
