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
