package objstore_test

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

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
