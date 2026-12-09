package main

import (
	"compress/gzip"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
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
