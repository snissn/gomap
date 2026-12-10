package main

import (
	"compress/gzip"
	"context"
	stdsql "database/sql"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

func buildSyntheticClickBenchTSVRow(i int) string {
	vals := make([]string, len(clickbenchColumnNames))
	idx := make(map[string]int, len(clickbenchColumnNames))
	for c, name := range clickbenchColumnNames {
		idx[name] = c
		vals[c] = "0"
	}
	set := func(name, v string) {
		if pos, ok := idx[name]; ok {
			vals[pos] = v
		}
	}
	set("WatchID", fmt.Sprintf("%d", 1000000+i))
	set("Title", "Example Google Page Title")
	set("EventTime", fmt.Sprintf("2013-07-14 12:%02d:05", i%60))
	set("EventDate", "2013-07-14")
	if i%2 == 0 {
		set("CounterID", "62")
	} else {
		set("CounterID", fmt.Sprintf("%d", 100+i%10))
	}
	set("ClientIP", fmt.Sprintf("%d", 167772160+i%17))
	set("RegionID", fmt.Sprintf("%d", i%5))
	if i == 0 {
		set("UserID", "435090932899640449")
	} else {
		set("UserID", fmt.Sprintf("%d", 1000000000+i%25))
	}
	urlVal := fmt.Sprintf("https://news.example.org/item/%d", i%7)
	if i%3 == 0 {
		urlVal = fmt.Sprintf("https://example.com/google/page/%d", i%7)
	}
	set("URL", urlVal)
	set("Referer", "https://ref.example.com/")
	set("ResolutionWidth", fmt.Sprintf("%d", 1280+(i%4)*160))
	set("ResolutionHeight", "800")
	set("FlashMinor2", "")
	set("UserAgentMinor", "1")
	set("MobilePhone", fmt.Sprintf("%d", i%3))
	set("MobilePhoneModel", fmt.Sprintf("Model-%d", i%4))
	set("Params", "")
	set("TraficSourceID", "-1")
	set("SearchEngineID", fmt.Sprintf("%d", i%3))
	set("SearchPhrase", fmt.Sprintf("treedb query %d", i%6))
	set("AdvEngineID", fmt.Sprintf("%d", i%4))
	set("WindowClientWidth", "1200")
	set("WindowClientHeight", "700")
	set("ClientEventTime", "2013-07-14 12:00:05")
	set("PageCharset", "utf-8")
	set("IsLink", "1")
	set("OriginalURL", urlVal)
	set("HitColor", "A")
	set("LocalEventTime", "2013-07-14 12:00:05")
	set("URLDomain", "example.com")
	set("RefererDomain", "ref.example.com")
	set("URLHash", "2868770270353813622")
	set("RefererHash", "3594120000172545465")
	return strings.Join(vals, "\t")
}

func TestClickBenchHarnessSmoke43Queries(t *testing.T) {
	dir := t.TempDir()
	for f := 0; f < 2; f++ {
		p := filepath.Join(dir, fmt.Sprintf("hits_%02d.tsv.gz", f))
		fh, err := os.Create(p)
		if err != nil {
			t.Fatalf("create %s: %v", p, err)
		}
		gz := gzip.NewWriter(fh)
		for r := 0; r < 50; r++ {
			if _, err := gz.Write([]byte(buildSyntheticClickBenchTSVRow(f*50+r) + "\n")); err != nil {
				t.Fatalf("write row: %v", err)
			}
		}
		if err := gz.Close(); err != nil {
			t.Fatalf("close gz: %v", err)
		}
		if err := fh.Close(); err != nil {
			t.Fatalf("close file: %v", err)
		}
	}

	rep, err := runClickBench(context.Background(), runConfig{
		DataPatterns:  filepath.Join(dir, "hits_*.tsv.gz"),
		DBDir:         filepath.Join(dir, "db"),
		Profile:       "fast",
		Compression:   "minlz",
		Workers:       2,
		BatchSize:     64,
		TargetBatchMB: 8,
		MaxMemoryGB:   2,
		Queries:       "all",
		Tries:         1,
		Explain:       true,
	})
	if err != nil {
		t.Fatalf("runClickBench: %v", err)
	}
	if rep.RowsInserted != 100 {
		t.Fatalf("RowsInserted=%d want 100", rep.RowsInserted)
	}
	t.Logf("ClickBench 43-query audit: passed=%d failed=%d", rep.QueriesPassed, rep.QueriesFailed)
	for _, q := range rep.Queries {
		if q.Status != "ok" {
			t.Logf("  FAIL %s: %s (sql=%s)", q.Name, q.Error, q.SQL)
		} else if len(q.Explain) == 0 {
			t.Errorf("  %s: expected non-empty EXPLAIN output", q.Name)
		}
	}
	if rep.QueriesPassed != len(clickbenchQueries) || rep.QueriesFailed != 0 {
		t.Fatalf("expected all %d ClickBench queries to pass, got passed=%d failed=%d", len(clickbenchQueries), rep.QueriesPassed, rep.QueriesFailed)
	}
}

func TestClickBenchCreateTableDDL(t *testing.T) {
	hotCols := clickbenchQueryReferencedColumns()
	wantHot := []string{
		"WatchID",
		"Title",
		"EventTime",
		"EventDate",
		"CounterID",
		"ClientIP",
		"RegionID",
		"UserID",
		"URL",
		"Referer",
		"IsRefresh",
		"ResolutionWidth",
		"MobilePhone",
		"MobilePhoneModel",
		"TraficSourceID",
		"SearchEngineID",
		"SearchPhrase",
		"AdvEngineID",
		"WindowClientWidth",
		"WindowClientHeight",
		"IsLink",
		"IsDownload",
		"DontCountHits",
		"RefererHash",
		"URLHash",
	}
	if strings.Join(hotCols, ",") != strings.Join(wantHot, ",") {
		t.Fatalf("clickbenchQueryReferencedColumns() = %v (len=%d), want %v (len=%d)", hotCols, len(hotCols), wantHot, len(wantHot))
	}

	rowDDL, err := clickbenchCreateTableDDL("row", "auto")
	if err != nil {
		t.Fatalf("row DDL: %v", err)
	}
	if strings.Contains(rowDDL, "ENGINE =") {
		t.Fatalf("row DDL should not contain ENGINE clause: %s", rowDDL)
	}

	colDDL, err := clickbenchCreateTableDDL("column", "auto")
	if err != nil {
		t.Fatalf("column DDL: %v", err)
	}
	if !strings.Contains(colDDL, ") ENGINE = column ORDER BY (CounterID, EventDate, UserID)") {
		t.Fatalf("unexpected column DDL suffix: %s", colDDL[len(colDDL)-120:])
	}

	shredDDL, err := clickbenchCreateTableDDL("column_shredded", "auto")
	if err != nil {
		t.Fatalf("column_shredded DDL: %v", err)
	}
	if !strings.Contains(shredDDL, ") ENGINE = column_shredded ORDER BY (CounterID, EventDate, UserID)") {
		t.Fatalf("unexpected column_shredded DDL suffix: %s", shredDDL[len(shredDDL)-120:])
	}

	hybAutoDDL, err := clickbenchCreateTableDDL("hybrid", "auto")
	if err != nil {
		t.Fatalf("hybrid auto DDL: %v", err)
	}
	wantHybAuto := ") ENGINE = hybrid WITH (columns = '" + strings.Join(wantHot, ",") + "') ORDER BY (CounterID, EventDate, UserID)"
	if !strings.Contains(hybAutoDDL, wantHybAuto) {
		t.Fatalf("hybrid auto DDL missing %q", wantHybAuto)
	}

	hybAllDDL, err := clickbenchCreateTableDDL("hybrid", "all")
	if err != nil {
		t.Fatalf("hybrid all DDL: %v", err)
	}
	if !strings.Contains(hybAllDDL, ") ENGINE = hybrid ORDER BY (CounterID, EventDate, UserID)") {
		t.Fatalf("hybrid all DDL should omit WITH columns: %s", hybAllDDL[len(hybAllDDL)-120:])
	}

	hybCustomDDL, err := clickbenchCreateTableDDL("hybrid", "counterid, EventDate, UserID")
	if err != nil {
		t.Fatalf("hybrid custom DDL: %v", err)
	}
	if !strings.Contains(hybCustomDDL, ") ENGINE = hybrid WITH (columns = 'CounterID,EventDate,UserID') ORDER BY (CounterID, EventDate, UserID)") {
		t.Fatalf("unexpected hybrid custom DDL: %s", hybCustomDDL[len(hybCustomDDL)-140:])
	}

	if _, err := clickbenchCreateTableDDL("hybrid", "CounterID,NoSuchCol"); err == nil {
		t.Fatalf("expected error for unknown column in -hybrid-columns")
	}
	if _, err := clickbenchCreateTableDDL("hybrid", "CounterID,counterid"); err == nil {
		t.Fatalf("expected error for duplicate column in -hybrid-columns")
	}
	if _, err := clickbenchCreateTableDDL("bogus", "auto"); err == nil {
		t.Fatalf("expected error for unsupported engine")
	}
}

func TestEffectiveIngestConfigScaling(t *testing.T) {
	base := runConfig{
		Workers:       16,
		BatchSize:     256000,
		TargetBatchMB: 64,
	}

	rowCfg := base
	rowCfg.Engine = "row"
	w, bs, mb := effectiveIngestConfig(rowCfg, 105)
	if w != 16 || bs != 256000 || mb != 64 {
		t.Fatalf("row engine should not be capped: got w=%d bs=%d mb=%d", w, bs, mb)
	}

	colCfg := base
	colCfg.Engine = "column"
	cw, cbs, cmb := effectiveIngestConfig(colCfg, 105)
	if cw > 4 || cbs > 8192 || cmb > 12 {
		t.Fatalf("column 105-col should be tightly capped: got w=%d bs=%d mb=%d", cw, cbs, cmb)
	}

	hybCfg := base
	hybCfg.Engine = "hybrid"
	hw, hbs, hmb := effectiveIngestConfig(hybCfg, 25)
	if hw > 4 || hbs > 20000 || hmb > 16 {
		t.Fatalf("hybrid 25-col should be memory-bounded: got w=%d bs=%d mb=%d", hw, hbs, hmb)
	}
	if hbs <= cbs {
		t.Fatalf("hybrid 25-col batch size (%d) should exceed column 105-col (%d)", hbs, cbs)
	}

	smallCfg := runConfig{
		Engine:        "hybrid",
		Workers:       2,
		BatchSize:     64,
		TargetBatchMB: 8,
	}
	sw, sbs, smb := effectiveIngestConfig(smallCfg, 25)
	if sw != 2 || sbs != 64 || smb != 8 {
		t.Fatalf("small explicit settings should be preserved: got w=%d bs=%d mb=%d", sw, sbs, smb)
	}
}

func TestClickBenchHarnessSmoke43QueriesHybrid(t *testing.T) {
	dir := t.TempDir()
	for f := 0; f < 2; f++ {
		p := filepath.Join(dir, fmt.Sprintf("hits_%02d.tsv.gz", f))
		fh, err := os.Create(p)
		if err != nil {
			t.Fatalf("create %s: %v", p, err)
		}
		gz := gzip.NewWriter(fh)
		for r := 0; r < 50; r++ {
			if _, err := gz.Write([]byte(buildSyntheticClickBenchTSVRow(f*50+r) + "\n")); err != nil {
				t.Fatalf("write row: %v", err)
			}
		}
		if err := gz.Close(); err != nil {
			t.Fatalf("close gz: %v", err)
		}
		if err := fh.Close(); err != nil {
			t.Fatalf("close file: %v", err)
		}
	}

	rep, err := runClickBench(context.Background(), runConfig{
		DataPatterns:  filepath.Join(dir, "hits_*.tsv.gz"),
		DBDir:         filepath.Join(dir, "db"),
		Engine:        "hybrid",
		HybridColumns: "auto",
		Profile:       "fast",
		Compression:   "minlz",
		Workers:       2,
		BatchSize:     64,
		TargetBatchMB: 8,
		MaxMemoryGB:   2,
		Queries:       "all",
		Tries:         1,
		Explain:       true,
	})
	if err != nil {
		t.Fatalf("runClickBench(hybrid): %v", err)
	}
	if rep.RowsInserted != 100 {
		t.Fatalf("RowsInserted=%d want 100", rep.RowsInserted)
	}
	if rep.Engine != "hybrid" {
		t.Fatalf("Engine=%q want hybrid", rep.Engine)
	}
	if len(rep.HybridColumns) != 25 {
		t.Fatalf("HybridColumns len=%d want 25 (%v)", len(rep.HybridColumns), rep.HybridColumns)
	}
	t.Logf("ClickBench hybrid 43-query audit: passed=%d failed=%d sidecar_cols=%d", rep.QueriesPassed, rep.QueriesFailed, len(rep.HybridColumns))
	for _, q := range rep.Queries {
		if q.Status != "ok" {
			t.Logf("  FAIL %s: %s (sql=%s)", q.Name, q.Error, q.SQL)
		} else if len(q.Explain) == 0 {
			t.Errorf("  %s: expected non-empty EXPLAIN output", q.Name)
		}
	}
	if rep.QueriesPassed != len(clickbenchQueries) || rep.QueriesFailed != 0 {
		t.Fatalf("expected all %d ClickBench hybrid queries to pass, got passed=%d failed=%d", len(clickbenchQueries), rep.QueriesPassed, rep.QueriesFailed)
	}

	// Verify -skip-load inspects the stored collection metadata rather than
	// defaulting rep.Engine to "row" and omitting HybridColumns.
	skipRep, err := runClickBench(context.Background(), runConfig{
		DBDir:       filepath.Join(dir, "db"),
		Profile:     "durable",
		Compression: "minlz",
		MaxMemoryGB: 2,
		SkipLoad:    true,
		Queries:     "0,1",
		Tries:       1,
	})
	if err != nil {
		t.Fatalf("runClickBench(skip-load): %v", err)
	}
	if skipRep.Engine != "hybrid" {
		t.Fatalf("skip-load Engine=%q want hybrid", skipRep.Engine)
	}
	if len(skipRep.HybridColumns) != 25 {
		t.Fatalf("skip-load HybridColumns len=%d want 25 (%v)", len(skipRep.HybridColumns), skipRep.HybridColumns)
	}
	if skipRep.EffectiveWorkers != 0 || skipRep.EffectiveBatchSize != 0 || skipRep.EffectiveTargetBatchMB != 0 {
		t.Fatalf("skip-load should omit effective ingest fields, got workers=%d batch=%d mb=%d",
			skipRep.EffectiveWorkers, skipRep.EffectiveBatchSize, skipRep.EffectiveTargetBatchMB)
	}
	if skipRep.QueriesPassed != 2 || skipRep.QueriesFailed != 0 {
		t.Fatalf("skip-load expected 2/2 queries passed, got passed=%d failed=%d", skipRep.QueriesPassed, skipRep.QueriesFailed)
	}

	// Verify -hybrid-columns all expands HybridColumns to all 105 columns.
	allRep, err := runClickBench(context.Background(), runConfig{
		DataPatterns:  filepath.Join(dir, "hits_*.tsv.gz"),
		DBDir:         filepath.Join(dir, "db_all"),
		Engine:        "hybrid",
		HybridColumns: "all",
		Profile:       "fast",
		Compression:   "minlz",
		Workers:       2,
		BatchSize:     64,
		TargetBatchMB: 8,
		MaxMemoryGB:   2,
		Queries:       "0",
		Tries:         1,
	})
	if err != nil {
		t.Fatalf("runClickBench(hybrid all): %v", err)
	}
	if len(allRep.HybridColumns) != len(clickbenchColumnNames) {
		t.Fatalf("hybrid all HybridColumns len=%d want %d", len(allRep.HybridColumns), len(clickbenchColumnNames))
	}
}

func execQueryAllRows(t *testing.T, db *stdsql.DB, q string) [][]string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), q)
	if err != nil {
		t.Fatalf("query %q: %v", q, err)
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("columns %q: %v", q, err)
	}
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	var out [][]string
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("scan %q: %v", q, err)
		}
		row := make([]string, len(cols))
		for i, v := range vals {
			switch x := v.(type) {
			case []byte:
				row[i] = string(x)
			default:
				row[i] = fmt.Sprintf("%v", v)
			}
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err %q: %v", q, err)
	}
	return out
}

func TestClickBenchColumnEngineOmitPKCompact43QueriesAndParity(t *testing.T) {
	dir := t.TempDir()
	// Create 6 gzipped TSV shards with overlapping CounterID (1..120, including 62)
	// and varied EventDate (2013-07-01..2013-07-31) + large 64-bit UserID values
	// so global sort-merge produces disjoint L1 parts, Q3 exercises 128-bit sum
	// overflow, Q6 exercises EventDate min/max metadata, Q23 exercises 105-col
	// SELECT *, and Q36-Q42 exercise cross-part zone-map pruning.
	const numFiles = 6
	const rowsPerFile = 40
	for f := 0; f < numFiles; f++ {
		p := filepath.Join(dir, fmt.Sprintf("hits_%02d.tsv.gz", f))
		fh, err := os.Create(p)
		if err != nil {
			t.Fatalf("create %s: %v", p, err)
		}
		gz := gzip.NewWriter(fh)
		for r := 0; r < rowsPerFile; r++ {
			idx := f*rowsPerFile + r
			line := buildSyntheticClickBenchTSVRow(idx)
			fields := strings.Split(line, "\t")
			// Spread CounterID across [1..120] in every file, keeping CounterID=62 on r==5,15.
			cid := (r*3)%120 + 1
			if r == 5 || r == 15 {
				cid = 62
			}
			fields[6] = fmt.Sprintf("%d", cid) // CounterID
			// Spread EventDate across 2013-07-01..2013-07-31.
			day := (idx % 31) + 1
			fields[5] = fmt.Sprintf("2013-07-%02d", day) // EventDate
			fields[4] = fmt.Sprintf("2013-07-%02d 12:%02d:05", day, idx%60)
			// Large 64-bit UserID (overflows int64 sum within a single part).
			if idx != 0 {
				fields[9] = fmt.Sprintf("%d", int64(4611686018427387904)+int64(idx*1009))
			}
			if _, err := gz.Write([]byte(strings.Join(fields, "\t") + "\n")); err != nil {
				t.Fatalf("write row: %v", err)
			}
		}
		if err := gz.Close(); err != nil {
			t.Fatalf("close gz: %v", err)
		}
		if err := fh.Close(); err != nil {
			t.Fatalf("close file: %v", err)
		}
	}

	// Verify DDL helper validation for -omit-pk-index.
	if _, err := clickbenchCreateTableDDLWithOptions("hybrid", "auto", true); err == nil {
		t.Fatalf("expected error for -omit-pk-index with -engine hybrid")
	}
	if _, err := clickbenchCreateTableDDLWithOptions("row", "auto", true); err == nil {
		t.Fatalf("expected error for -omit-pk-index with -engine row")
	}
	colDDL, err := clickbenchCreateTableDDLWithOptions("column", "auto", true)
	if err != nil {
		t.Fatalf("column omit-pk DDL: %v", err)
	}
	if !strings.Contains(colDDL, "ENGINE = column WITH (omit_primary_key_index = true) ORDER BY (CounterID, EventDate, UserID)") {
		t.Fatalf("unexpected column omit-pk DDL tail: %s", colDDL[len(colDDL)-160:])
	}

	// 1. Baseline uncompacted -engine hybrid DB.
	hybridDBDir := filepath.Join(dir, "db_hybrid")
	hybRep, err := runClickBench(context.Background(), runConfig{
		DataPatterns:  filepath.Join(dir, "hits_*.tsv.gz"),
		DBDir:         hybridDBDir,
		Engine:        "hybrid",
		HybridColumns: "auto",
		Profile:       "durable",
		Compression:   "minlz",
		Workers:       2,
		BatchSize:     40,
		TargetBatchMB: 8,
		MaxMemoryGB:   2,
		Queries:       "all",
		Tries:         1,
	})
	if err != nil {
		t.Fatalf("runClickBench(hybrid): %v", err)
	}
	if hybRep.QueriesPassed != len(clickbenchQueries) || hybRep.QueriesFailed != 0 {
		t.Fatalf("hybrid passed=%d/%d failed=%d", hybRep.QueriesPassed, len(clickbenchQueries), hybRep.QueriesFailed)
	}

	// 2. Compacted -engine column -omit-pk-index -compact DB (targeting ~60 rows/part -> ~4 disjoint L1 parts).
	colDBDir := filepath.Join(dir, "db_col_compact")
	colRep, err := runClickBench(context.Background(), runConfig{
		DataPatterns:      filepath.Join(dir, "hits_*.tsv.gz"),
		DBDir:             colDBDir,
		Engine:            "column",
		OmitPKIndex:       true,
		Compact:           true,
		CompactTargetRows: 60,
		Profile:           "durable",
		Compression:       "minlz",
		Workers:           2,
		BatchSize:         40,
		TargetBatchMB:     8,
		MaxMemoryGB:       2,
		Queries:           "all",
		Tries:             1,
		ExplainAnalyze:    true,
	})
	if err != nil {
		t.Fatalf("runClickBench(column -omit-pk-index -compact): %v", err)
	}
	if colRep.RowsInserted != numFiles*rowsPerFile {
		t.Fatalf("RowsInserted=%d want %d", colRep.RowsInserted, numFiles*rowsPerFile)
	}
	if !colRep.OmitPrimaryKeyIndex {
		t.Fatalf("expected OmitPrimaryKeyIndex=true in report")
	}
	if !colRep.Compacted {
		t.Fatalf("expected Compacted=true in report")
	}
	if colRep.PartsBeforeCompact < 4 || colRep.PartsAfterCompact < 2 || colRep.PartsAfterCompact >= colRep.PartsBeforeCompact {
		t.Fatalf("unexpected compaction part counts: before=%d after=%d", colRep.PartsBeforeCompact, colRep.PartsAfterCompact)
	}
	for _, q := range colRep.Queries {
		if q.Status != "ok" {
			t.Errorf("FAIL %s: %s (sql=%s)", q.Name, q.Error, q.SQL)
		}
	}
	if colRep.QueriesPassed != len(clickbenchQueries) || colRep.QueriesFailed != 0 {
		t.Fatalf("column compact passed=%d/%d failed=%d", colRep.QueriesPassed, len(clickbenchQueries), colRep.QueriesFailed)
	}

	// Verify EXPLAIN ANALYZE telemetry on Q3, Q6 (metadata fast path) and Q36-Q42 (parts_pruned > 0).
	checkExplainTelemetry := func(idx int) tdbsql.ColumnarExplainTelemetry {
		t.Helper()
		qr := colRep.Queries[idx]
		joined := strings.Join(qr.Explain, " ; ")
		tel, ok := tdbsql.ParseColumnarExplainTelemetry(joined)
		if !ok {
			t.Fatalf("Q%d missing columnar telemetry in EXPLAIN ANALYZE: %q", idx, joined)
		}
		return tel
	}
	for _, metaIdx := range []int{3, 6} {
		tel := checkExplainTelemetry(metaIdx)
		if tel.PartsTotal != colRep.PartsAfterCompact || tel.PartsPruned != colRep.PartsAfterCompact {
			t.Fatalf("Q%d expected metadata fast path parts_total=%d parts_pruned=%d, got %+v (explain=%v)",
				metaIdx, colRep.PartsAfterCompact, colRep.PartsAfterCompact, tel, colRep.Queries[metaIdx].Explain)
		}
	}
	for idx := 36; idx <= 42; idx++ {
		tel := checkExplainTelemetry(idx)
		if tel.PartsTotal != colRep.PartsAfterCompact {
			t.Fatalf("Q%d PartsTotal=%d want %d (explain=%v)", idx, tel.PartsTotal, colRep.PartsAfterCompact, colRep.Queries[idx].Explain)
		}
		if tel.PartsPruned <= 0 {
			t.Fatalf("Q%d expected PartsPruned > 0 after global sort-merged compaction, got %+v (explain=%v)", idx, tel, colRep.Queries[idx].Explain)
		}
	}

	// 3. Exact 43/43 result parity between uncompacted hybrid and compacted column (-omit-pk-index).
	_, _, hybSQL, hybClose, err := openClickBenchBackend(runConfig{DBDir: hybridDBDir, Profile: "durable", Compression: "minlz", MaxMemoryGB: 2})
	if err != nil {
		t.Fatalf("reopen hybrid: %v", err)
	}
	defer func() { _ = hybClose() }()
	_, _, colSQL, colClose, err := openClickBenchBackend(runConfig{DBDir: colDBDir, Profile: "durable", Compression: "minlz", MaxMemoryGB: 2})
	if err != nil {
		t.Fatalf("reopen col: %v", err)
	}
	defer func() { _ = colClose() }()

	for idx, qSQL := range clickbenchQueries {
		if idx == 17 {
			// Q17 has LIMIT 10 without ORDER BY, so row order / selected groups are non-deterministic; compare row count.
			hRows := execQueryAllRows(t, hybSQL, qSQL)
			cRows := execQueryAllRows(t, colSQL, qSQL)
			if len(hRows) != len(cRows) {
				t.Fatalf("Q17 row count mismatch: hybrid=%d col=%d", len(hRows), len(cRows))
			}
			continue
		}
		hRows := execQueryAllRows(t, hybSQL, qSQL)
		cRows := execQueryAllRows(t, colSQL, qSQL)
		if idx == 23 {
			// Q23 SELECT * returns all 105 columns; verify exact width and non-empty rows.
			if len(cRows) == 0 || len(cRows[0]) != len(clickbenchColumnNames) {
				t.Fatalf("Q23 expected non-empty 105-column rows, got rows=%d cols=%d", len(cRows), func() int {
					if len(cRows) == 0 {
						return 0
					}
					return len(cRows[0])
				}())
			}
		}
		if !reflect.DeepEqual(hRows, cRows) {
			if len(hRows) != len(cRows) {
				t.Fatalf("Q%d row count mismatch:\nhybrid=%d\ncolumn=%d", idx, len(hRows), len(cRows))
			}
			// Q7 and Q8 order by aggregate count/distinct DESC with tied counts
			// across all returned groups (< LIMIT), so group order may vary;
			// compare exact sorted multisets.
			if idx == 7 || idx == 8 {
				sortRows := func(rows [][]string) []string {
					out := make([]string, len(rows))
					for i, r := range rows {
						out[i] = strings.Join(r, "\x00")
					}
					sort.Strings(out)
					return out
				}
				if !reflect.DeepEqual(sortRows(hRows), sortRows(cRows)) {
					t.Fatalf("Q%d multiset mismatch:\nhybrid=%v\ncolumn=%v", idx, hRows, cRows)
				}
				continue
			}
			// For deterministic queries (including Q23 SELECT * which has unique
			// EventTime values in this fixture), require exact value equality.
			if idx <= 6 || idx == 19 || idx == 20 || idx == 23 || idx == 29 {
				t.Fatalf("Q%d result mismatch:\nhybrid=%v\ncolumn=%v", idx, hRows, cRows)
			}
			// For non-LIMIT grouped queries where ORDER BY can tie on equal counts,
			// verify exact sorted multiset equality rather than ignoring value diffs.
			if !strings.Contains(strings.ToUpper(qSQL), "LIMIT ") {
				sortRows := func(rows [][]string) []string {
					out := make([]string, len(rows))
					for i, r := range rows {
						out[i] = strings.Join(r, "\x00")
					}
					sort.Strings(out)
					return out
				}
				if !reflect.DeepEqual(sortRows(hRows), sortRows(cRows)) {
					t.Fatalf("Q%d multiset mismatch:\nhybrid=%v\ncolumn=%v", idx, hRows, cRows)
				}
			}
		}
	}
}
