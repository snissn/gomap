package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

func buildTestStringDictPartImage(
	t *testing.T,
	dicts map[string]map[string]int64,
	comp typedcolumn.Compression,
) typedcolumn.ColumnPartImage {
	t.Helper()
	const rows = 8
	defs := make([]typedcolumn.ColumnDefinition, 0, len(dicts)+1)
	defs = append(defs, typedcolumn.ColumnDefinition{
		Name: "id",
		Type: typedcolumn.ColumnTypeInt64,
	})
	rowCols := make(map[string][]int64, len(dicts)+1)
	ids := make([]int64, rows)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	rowCols["id"] = ids
	for name, d := range dicts {
		defs = append(defs, typedcolumn.ColumnDefinition{
			Name:     name,
			Type:     typedcolumn.ColumnTypeLowCardinalityCode,
			Encoding: typedcolumn.EncodingLowCardinalityUint32,
		})
		vals := make([]int64, rows)
		var firstCode int64
		for _, c := range d {
			firstCode = c
			break
		}
		for i := range vals {
			vals[i] = firstCode
		}
		rowCols[name] = vals
	}
	part, err := typedcolumn.BuildColumnPart(1, typedcolumn.Options{
		Columns:           defs,
		LogicalPrimaryKey: typedcolumn.LogicalPrimaryKey{Columns: []string{"id"}},
	}, typedcolumn.Batch{
		Columns: rowCols,
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	img, err := typedcolumn.BuildColumnPartImage(part, typedcolumn.ColumnPartImageOptions{
		Dictionaries:                    dicts,
		DictionarySectionCompression:    comp,
		DictionarySectionCompressionSet: true,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage(%s): %v", comp, err)
	}
	return img
}

func TestExtractColumnPartStringDictMinMax_CodecsEncodingsAndEdgeCases(t *testing.T) {
	// Build a wide multi-column dictionary where EventDate is early alphabetically
	// and URL / Title have thousands of long entries after it, plus UTF-8,
	// empty-string, and >32 KiB string entries.
	longVal := strings.Repeat("z", 40<<10)
	denseDicts := map[string]map[string]int64{
		"BrowserCountry": {"ru": 0, "us": 1, "de": 2},
		"EventDate": {
			"2013-07-15": 0,
			"2013-07-01": 1,
			"2013-07-31": 2,
			"2013-07-09": 3,
		},
		"EmptyAndUTF8": {
			"β-beta":   0,
			"":         1,
			"α-alpha":  2,
			"🚀-rocket": 3,
			"ASCII":    4,
		},
		"HugeStr": {
			"a-small": 0,
			longVal:   1,
			"m-mid":   2,
		},
		"URL": func() map[string]int64 {
			m := make(map[string]int64, 512)
			for i := 0; i < 512; i++ {
				m[fmt.Sprintf("https://example.com/path/%05d/%s", i, strings.Repeat("x", 80))] = int64(i)
			}
			return m
		}(),
	}
	// Sparse codes (gaps in code IDs) force raw dictionary encoding (Encoding == 0).
	sparseDicts := map[string]map[string]int64{
		"EventDate": {
			"2013-07-15": 10,
			"2013-07-02": 20,
			"2013-07-29": 30,
		},
		"EmptyOnly": {
			"": 5,
		},
		"URL": func() map[string]int64 {
			m := make(map[string]int64, 128)
			for i := 0; i < 128; i++ {
				m[fmt.Sprintf("https://sparse.example/%04d/%s", i, strings.Repeat("s", 64))] = int64(i*2 + 1)
			}
			return m
		}(),
	}

	codecs := []typedcolumn.Compression{
		typedcolumn.CompressionNone,
		typedcolumn.CompressionZSTD,
		typedcolumn.CompressionMinLZ,
		typedcolumn.CompressionSnappy,
		typedcolumn.CompressionLZ4,
	}

	for _, tc := range []struct {
		name      string
		dicts     map[string]map[string]int64
		wantCols  []string
		wantFound []bool
		wantMin   []string
		wantMax   []string
	}{
		{
			name:      "dense_early_stop_eventdate",
			dicts:     denseDicts,
			wantCols:  []string{"EventDate"},
			wantFound: []bool{true},
			wantMin:   []string{"2013-07-01"},
			wantMax:   []string{"2013-07-31"},
		},
		{
			name:      "dense_multi_utf8_empty_huge_and_missing",
			dicts:     denseDicts,
			wantCols:  []string{"EventDate", "EmptyAndUTF8", "HugeStr", "MissingNullable"},
			wantFound: []bool{true, true, true, false},
			wantMin:   []string{"2013-07-01", "", "a-small", ""},
			wantMax:   []string{"2013-07-31", "🚀-rocket", longVal, ""},
		},
		{
			name:      "sparse_raw_encoding",
			dicts:     sparseDicts,
			wantCols:  []string{"EventDate", "EmptyOnly", "MissingNullable"},
			wantFound: []bool{true, true, false},
			wantMin:   []string{"2013-07-02", "", ""},
			wantMax:   []string{"2013-07-29", "", ""},
		},
	} {
		for _, comp := range codecs {
			t.Run(fmt.Sprintf("%s/%s", tc.name, comp), func(t *testing.T) {
				img := buildTestStringDictPartImage(t, tc.dicts, comp)
				parsed, err := typedcolumn.ParseColumnPartImage(img.Bytes)
				if err != nil {
					t.Fatalf("ParseColumnPartImage: %v", err)
				}
				wantIdx := make(map[string]int, len(tc.wantCols))
				for i, col := range tc.wantCols {
					wantIdx[col] = i
				}
				out := make([]columnMetaStringMinMax, len(tc.wantCols))
				var ws columnMetaWorkerScratch
				defer ws.close()
				if err := extractColumnPartStringDictMinMax(parsed, img.Bytes, wantIdx, out, &ws); err != nil {
					t.Fatalf("extractColumnPartStringDictMinMax: %v", err)
				}
				for i, col := range tc.wantCols {
					if out[i].found != tc.wantFound[i] {
						t.Fatalf("col %q found=%v want %v", col, out[i].found, tc.wantFound[i])
					}
					if out[i].hasValue != tc.wantFound[i] {
						t.Fatalf("col %q hasValue=%v want %v", col, out[i].hasValue, tc.wantFound[i])
					}
					if tc.wantFound[i] {
						if out[i].minStr != tc.wantMin[i] || out[i].maxStr != tc.wantMax[i] {
							t.Fatalf("col %q got (%q, %q) want (%q, %q)", col, out[i].minStr, out[i].maxStr, tc.wantMin[i], tc.wantMax[i])
						}
					}
				}
			})
		}
	}
}

func TestExtractColumnPartStringDictMinMax_CorruptFailsClosed(t *testing.T) {
	img := buildTestStringDictPartImage(t, map[string]map[string]int64{
		"EventDate": {"2013-07-01": 0, "2013-07-31": 1},
		"URL":       {"https://a.test": 0, "https://b.test": 1},
	}, typedcolumn.CompressionZSTD)
	parsed, err := typedcolumn.ParseColumnPartImage(img.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}
	var dictIdx int = -1
	for i, s := range parsed.Sections {
		if s.Kind == typedcolumn.ColumnPartImageSectionDictionaries {
			dictIdx = i
			break
		}
	}
	if dictIdx < 0 {
		t.Fatalf("expected dictionary section")
	}

	// 1. Corrupt compressed payload bytes.
	corruptRaw := append([]byte(nil), img.Bytes...)
	sec := parsed.Sections[dictIdx]
	for i := 0; i < sec.Length && i < 16; i++ {
		corruptRaw[sec.Offset+i] ^= 0xff
	}
	var ws columnMetaWorkerScratch
	defer ws.close()
	out := make([]columnMetaStringMinMax, 1)
	if err := extractColumnPartStringDictMinMax(parsed, corruptRaw, map[string]int{"EventDate": 0}, out, &ws); err == nil {
		t.Fatalf("expected error on corrupt dictionary section payload")
	}

	// 2. Duplicate dictionary section fails closed.
	dupImg := parsed
	dupImg.Sections = append(append([]typedcolumn.ColumnPartImageSection(nil), parsed.Sections...), parsed.Sections[dictIdx])
	if err := extractColumnPartStringDictMinMax(dupImg, img.Bytes, map[string]int{"EventDate": 0}, out, &ws); err == nil {
		t.Fatalf("expected error on duplicate dictionary sections")
	}

	// 3. Out-of-bounds section offset fails closed.
	oobImg := parsed
	oobImg.Sections = append([]typedcolumn.ColumnPartImageSection(nil), parsed.Sections...)
	oobImg.Sections[dictIdx].Length = len(img.Bytes) + 100
	if err := extractColumnPartStringDictMinMax(oobImg, img.Bytes, map[string]int{"EventDate": 0}, out, &ws); err == nil {
		t.Fatalf("expected error on out-of-bounds dictionary section")
	}
}

func openColumnZoneMetaTestManager(tb testing.TB) (*CollectionManager, func()) {
	tb.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	return NewCollectionManager(d), func() {
		_ = d.Close()
		_ = cleanup()
	}
}

func TestQueryColumnMetadataAggregates_ParallelCacheParityAndRace(t *testing.T) {
	ctx := context.Background()
	mgr, closeDB := openColumnZoneMetaTestManager(t)
	defer closeDB()

	var colOpts CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"typed_column_section_compression": "zstd",
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "EventDate", "path": "EventDate", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "OptDate", "path": "OptDate", "value_type": "string", "nullable": true, "dictionary": true, "owner": "typed_column_part"},
				{"name": "EmptyCol", "path": "EmptyCol", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "UTF8Col", "path": "UTF8Col", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "meta_q6", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("meta_q6")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const numParts = 10
	const rowsPerPart = 64
	var wantSum int64
	wantMinDate := "2013-07-01"
	wantMaxDate := "2013-07-31"
	wantMinOpt := "2013-07-05"
	wantMaxOpt := "2013-07-25"
	rowSeq := 0
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			cid := int64(p*100 + i)
			wantSum += cid
			day := 2 + ((p*rowsPerPart + i) % 28)
			dt := fmt.Sprintf("2013-07-%02d", day)
			if p == 0 && i == 0 {
				dt = wantMinDate
			}
			if p == numParts-1 && i == rowsPerPart-1 {
				dt = wantMaxDate
			}
			emptyVal := "nonempty"
			if p == 3 && i == 7 {
				emptyVal = ""
			}
			utf8Val := "middle"
			if p == 1 && i == 0 {
				utf8Val = "ASCII-low"
			}
			if p == numParts-2 && i == 5 {
				utf8Val = "🚀-high"
			}
			url := fmt.Sprintf("https://example.org/p%02d/r%04d/%s", p, i, strings.Repeat("a", 64))
			ids[i] = []byte(fmt.Sprintf("id-%06d", rowSeq))
			rowSeq++
			if p%3 == 0 {
				// All-null OptDate part.
				docs[i] = []byte(fmt.Sprintf(
					`{"CounterID":%d,"EventDate":%q,"OptDate":null,"EmptyCol":%q,"UTF8Col":%q,"URL":%q}`,
					cid, dt, emptyVal, utf8Val, url,
				))
			} else {
				opt := "2013-07-12"
				if p == 1 && i == 2 {
					opt = wantMinOpt
				}
				if p == numParts-2 && i == 3 {
					opt = wantMaxOpt
				}
				docs[i] = []byte(fmt.Sprintf(
					`{"CounterID":%d,"EventDate":%q,"OptDate":%q,"EmptyCol":%q,"UTF8Col":%q,"URL":%q}`,
					cid, dt, opt, emptyVal, utf8Val, url,
				))
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	specs := []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggMin, Column: "EventDate"},
		{Op: ColumnMetadataAggMax, Column: "EventDate"},
		{Op: ColumnMetadataAggMin, Column: "OptDate"},
		{Op: ColumnMetadataAggMax, Column: "OptDate"},
		{Op: ColumnMetadataAggMin, Column: "EmptyCol"},
		{Op: ColumnMetadataAggMax, Column: "EmptyCol"},
		{Op: ColumnMetadataAggMin, Column: "UTF8Col"},
		{Op: ColumnMetadataAggMax, Column: "UTF8Col"},
		{Op: ColumnMetadataAggSum, Column: "CounterID"},
		{Op: ColumnMetadataAggCountStar},
	}

	assertResult := func(label string, res ColumnMetadataAggResult) {
		t.Helper()
		if res.RowsExamined != int64(numParts*rowsPerPart) || res.PartsScanned != numParts {
			t.Fatalf("%s: rows=%d parts=%d want %d/%d", label, res.RowsExamined, res.PartsScanned, numParts*rowsPerPart, numParts)
		}
		if !res.Values[0].HasValue || res.Values[0].String != wantMinDate ||
			!res.Values[1].HasValue || res.Values[1].String != wantMaxDate {
			t.Fatalf("%s: EventDate got (%+v, %+v) want (%q, %q)", label, res.Values[0], res.Values[1], wantMinDate, wantMaxDate)
		}
		if !res.Values[2].HasValue || res.Values[2].String != wantMinOpt ||
			!res.Values[3].HasValue || res.Values[3].String != wantMaxOpt {
			t.Fatalf("%s: OptDate got (%+v, %+v) want (%q, %q)", label, res.Values[2], res.Values[3], wantMinOpt, wantMaxOpt)
		}
		if !res.Values[4].HasValue || res.Values[4].String != "" ||
			!res.Values[5].HasValue || res.Values[5].String != "nonempty" {
			t.Fatalf("%s: EmptyCol got (%+v, %+v) want (\"\", \"nonempty\")", label, res.Values[4], res.Values[5])
		}
		if !res.Values[6].HasValue || res.Values[6].String != "ASCII-low" ||
			!res.Values[7].HasValue || res.Values[7].String != "🚀-high" {
			t.Fatalf("%s: UTF8Col got (%+v, %+v) want (\"ASCII-low\", \"🚀-high\")", label, res.Values[6], res.Values[7])
		}
		if !res.Values[8].HasValue || res.Values[8].Int64 != wantSum {
			t.Fatalf("%s: SUM(CounterID) got %+v want %d", label, res.Values[8], wantSum)
		}
		if !res.Values[9].HasValue || res.Values[9].Int64 != int64(numParts*rowsPerPart) {
			t.Fatalf("%s: COUNT(*) got %+v want %d", label, res.Values[9], numParts*rowsPerPart)
		}
	}

	// Cold call (cache empty).
	globalColumnMetaStringMinMaxCache.reset()
	resCold, err := col.QueryColumnMetadataAggregates(ctx, specs)
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates(cold): %v", err)
	}
	assertResult("cold", resCold)

	// Warm call (cache populated).
	resWarm, err := col.QueryColumnMetadataAggregates(ctx, specs)
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates(warm): %v", err)
	}
	assertResult("warm", resWarm)

	// Concurrent -race stress (mixing cold resets, single-column Q6, and mixed specs).
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < 5; iter++ {
				if id == 0 && iter%2 == 0 {
					globalColumnMetaStringMinMaxCache.reset()
				}
				res, err := col.QueryColumnMetadataAggregates(ctx, specs)
				if err != nil {
					errCh <- err
					return
				}
				if res.Values[0].String != wantMinDate || res.Values[1].String != wantMaxDate || res.Values[8].Int64 != wantSum {
					errCh <- fmt.Errorf("goroutine %d mismatch: %+v", id, res.Values)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent QueryColumnMetadataAggregates: %v", err)
	}

	// Non-dictionary / unsupported column still fails closed.
	_, err = col.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggMin, Column: "NonExistent"},
	})
	if !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("expected ErrColumnQueryPlanUnsupported, got %v", err)
	}
}

func BenchmarkQueryColumnMetadataAggregates_Q6WideDict(b *testing.B) {
	ctx := context.Background()
	mgr, closeDB := openColumnZoneMetaTestManager(b)
	defer closeDB()

	var colOpts CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"typed_column_section_compression": "zstd",
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "EventDate", "path": "EventDate", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "EventTime", "path": "EventTime", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "Referer", "path": "Referer", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		b.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "hits_bench_q6", Options: colOpts}); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("hits_bench_q6")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}

	const numParts = 16
	const rowsPerPart = 2048
	rowSeq := 0
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			ids[i] = []byte(fmt.Sprintf("p%02d-r%06d", p, rowSeq))
			rowSeq++
			dt := fmt.Sprintf("2013-07-%02d", 1+((p+i)%31))
			ts := fmt.Sprintf("%s %02d:%02d:%02d", dt, i%24, (i/24)%60, (i/1440)%60)
			url := fmt.Sprintf("https://news.example.com/article/%02d/%05d?ref=%s", p, i, strings.Repeat("q", 72))
			ref := fmt.Sprintf("https://search.example.net/q?k=%02d_%05d_%s", p, i, strings.Repeat("r", 48))
			title := fmt.Sprintf("Page Title %02d-%05d %s", p, i, strings.Repeat("t", 40))
			phrase := fmt.Sprintf("query phrase %02d %04d", p, i%512)
			docs[i] = []byte(fmt.Sprintf(
				`{"CounterID":%d,"EventDate":%q,"EventTime":%q,"Referer":%q,"SearchPhrase":%q,"Title":%q,"URL":%q}`,
				p*10+i%7, dt, ts, ref, phrase, title, url,
			))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	q6Specs := []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggMin, Column: "EventDate"},
		{Op: ColumnMetadataAggMax, Column: "EventDate"},
	}

	b.Run("Cold_StreamingEarlyStop_Parallel", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			globalColumnMetaStringMinMaxCache.reset()
			res, err := col.QueryColumnMetadataAggregates(ctx, q6Specs)
			if err != nil {
				b.Fatalf("QueryColumnMetadataAggregates: %v", err)
			}
			if res.Values[0].String != "2013-07-01" || res.Values[1].String != "2013-07-31" {
				b.Fatalf("unexpected Q6 result: %+v", res.Values)
			}
		}
	})

	b.Run("Warm_Cached", func(b *testing.B) {
		if _, err := col.QueryColumnMetadataAggregates(ctx, q6Specs); err != nil {
			b.Fatalf("warmup: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := col.QueryColumnMetadataAggregates(ctx, q6Specs)
			if err != nil {
				b.Fatalf("QueryColumnMetadataAggregates: %v", err)
			}
			if res.Values[0].String != "2013-07-01" || res.Values[1].String != "2013-07-31" {
				b.Fatalf("unexpected Q6 result: %+v", res.Values)
			}
		}
	})

	b.Run("Legacy_DictionariesForModes_Serial", func(b *testing.B) {
		view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
		if closeView != nil {
			defer closeView()
		}
		if err != nil {
			b.Fatalf("snapshot view: %v", err)
		}
		refsByGen, err := typedColumnPhysicalQueryRefsByGeneration(view)
		if err != nil {
			b.Fatalf("refsByGen: %v", err)
		}
		rc, err := newColumnPhysicalAssetReadCacheForView(view, ColumnAssetReadIntegrityCachedVerify)
		if err != nil {
			b.Fatalf("read cache: %v", err)
		}
		rc.returnViews = true
		defer func() { _ = rc.close() }()

		rawParts := make([][]byte, 0, len(view.AssetRefs))
		for _, phys := range view.AssetRefs {
			if phys.Reason == ColumnPublishOperationDelete {
				continue
			}
			raw, err := rc.read(refsByGen[phys.Ref.Generation].Ref, nil)
			if err != nil {
				b.Fatalf("rc.read: %v", err)
			}
			rawParts = append(rawParts, append([]byte(nil), raw...))
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var minS, maxS string
			hasVal := false
			for _, raw := range rawParts {
				ms, err := typedColumnAdapterParseMetadataSummary(raw, false, []string{"EventDate"})
				if err != nil {
					b.Fatalf("typedColumnAdapterParseMetadataSummary: %v", err)
				}
				for _, s := range ms.StringDicts["EventDate"] {
					if !hasVal {
						minS, maxS, hasVal = s, s, true
					} else if s < minS {
						minS = s
					} else if s > maxS {
						maxS = s
					}
				}
			}
			if minS != "2013-07-01" || maxS != "2013-07-31" {
				b.Fatalf("unexpected legacy Q6 result: %q %q", minS, maxS)
			}
		}
	})
}
