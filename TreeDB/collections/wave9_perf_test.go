package collections

import (
	"bytes"
	"fmt"
	"math"
	"slices"
	"testing"
)

func TestWave9ScanIndexRangeBorrowIDsAndDedup(t *testing.T) {
	d := openTextV2TestDB(t, t.TempDir(), false)
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "wave9_scan_dedup",
		Options: CollectionOptions{AllowArrayValuesInIndex: true},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("wave9_scan_dedup")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.CreateIndex(IndexDefinition{
		Name:      "tags_idx",
		Field:     "tags",
		ValueType: IndexValueString,
	}); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}

	const numDocs = 256
	ids := make([][]byte, 0, numDocs)
	docs := make([][]byte, 0, numDocs)
	wantSet := make(map[string]struct{}, numDocs)
	for i := 0; i < numDocs; i++ {
		id := fmt.Sprintf("doc-%04d", i)
		ids = append(ids, []byte(id))
		// Every document matches multiple keys in [a0, a4] so dedup must fire.
		docs = append(docs, []byte(fmt.Sprintf(`{"tags":["a0","a1","a2","a3","a4","z%04d"]}`, i)))
		wantSet[id] = struct{}{}
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	baseOpts := IndexRangeOptions{
		Lower: IndexRangeBound{Value: "a0", Inclusive: true},
		Upper: IndexRangeBound{Value: "a4", Inclusive: true},
	}

	var clonedIDs []string
	truncCloned, err := col.ScanIndexRange("tags_idx", baseOpts, func(id []byte) (bool, error) {
		clonedIDs = append(clonedIDs, string(id))
		return true, nil
	})
	if err != nil || truncCloned {
		t.Fatalf("ScanIndexRange(cloned) trunc=%v err=%v", truncCloned, err)
	}

	borrowOpts := baseOpts
	borrowOpts.BorrowIDs = true
	var borrowedIDs []string
	truncBorrowed, err := col.ScanIndexRange("tags_idx", borrowOpts, func(id []byte) (bool, error) {
		borrowedIDs = append(borrowedIDs, string(id))
		return true, nil
	})
	if err != nil || truncBorrowed {
		t.Fatalf("ScanIndexRange(borrowed) trunc=%v err=%v", truncBorrowed, err)
	}

	if len(clonedIDs) != numDocs {
		t.Fatalf("cloned count=%d want %d", len(clonedIDs), numDocs)
	}
	if !slices.Equal(clonedIDs, borrowedIDs) {
		t.Fatalf("borrowed IDs diverged from cloned IDs")
	}
	for _, id := range borrowedIDs {
		if _, ok := wantSet[id]; !ok {
			t.Fatalf("unexpected id %q", id)
		}
	}

	// Verify BorrowIDs also works with Limit and does not allocate per-ID slices.
	limitOpts := borrowOpts
	limitOpts.Limit = 64
	var limitedCount int
	truncLimited, err := col.ScanIndexRange("tags_idx", limitOpts, func(id []byte) (bool, error) {
		if len(id) == 0 {
			t.Fatal("empty id")
		}
		limitedCount++
		return true, nil
	})
	if err != nil || !truncLimited || limitedCount != 64 {
		t.Fatalf("ScanIndexRange(limit=64) count=%d trunc=%v err=%v", limitedCount, truncLimited, err)
	}

	// Verify BorrowIDs saves per-ID allocations compared to cloned scan.
	allocsCloned := testing.AllocsPerRun(5, func() {
		count := 0
		_, scanErr := col.ScanIndexRange("tags_idx", baseOpts, func(id []byte) (bool, error) {
			count += len(id)
			return true, nil
		})
		if scanErr != nil || count == 0 {
			t.Fatalf("scan cloned failed: count=%d err=%v", count, scanErr)
		}
	})
	allocsBorrowed := testing.AllocsPerRun(5, func() {
		count := 0
		_, scanErr := col.ScanIndexRange("tags_idx", borrowOpts, func(id []byte) (bool, error) {
			count += len(id)
			return true, nil
		})
		if scanErr != nil || count == 0 {
			t.Fatalf("scan borrowed failed: count=%d err=%v", count, scanErr)
		}
	})
	if allocsBorrowed >= allocsCloned {
		t.Fatalf("expected BorrowIDs to reduce allocations: borrowed=%.1f cloned=%.1f", allocsBorrowed, allocsCloned)
	}
}

func BenchmarkWave9ScanIndexRangeDedupBorrowIDs(b *testing.B) {
	d := openTextV2TestDB(b, b.TempDir(), false)
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "bench_scan_dedup",
		Options: CollectionOptions{AllowArrayValuesInIndex: true},
	}); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("bench_scan_dedup")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.CreateIndex(IndexDefinition{
		Name:      "tags_idx",
		Field:     "tags",
		ValueType: IndexValueString,
	}); err != nil {
		b.Fatalf("CreateIndex: %v", err)
	}

	const numDocs = 512
	ids := make([][]byte, 0, numDocs)
	docs := make([][]byte, 0, numDocs)
	for i := 0; i < numDocs; i++ {
		ids = append(ids, []byte(fmt.Sprintf("doc-%04d", i)))
		docs = append(docs, []byte(`{"tags":["t0","t1","t2","t3"]}`))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		b.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		b.Fatalf("Flush: %v", err)
	}

	opts := IndexRangeOptions{
		Lower:     IndexRangeBound{Value: "t0", Inclusive: true},
		Upper:     IndexRangeBound{Value: "t3", Inclusive: true},
		BorrowIDs: true,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		total := 0
		if _, err := col.ScanIndexRange("tags_idx", opts, func(id []byte) (bool, error) {
			total += len(id)
			return true, nil
		}); err != nil {
			b.Fatalf("ScanIndexRange: %v", err)
		}
		if total == 0 {
			b.Fatal("unexpected empty scan")
		}
	}
}

func TestWave9TextV2MonotoneAppendUpdate(t *testing.T) {
	openPair := func() (*Collection, *Collection, func()) {
		d1 := openTextV2TestDB(t, t.TempDir(), false)
		d2 := openTextV2TestDB(t, t.TempDir(), false)
		mgr1 := NewCollectionManager(d1)
		mgr2 := NewCollectionManager(d2)
		if _, err := mgr1.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
			t.Fatalf("CreateCollection(1): %v", err)
		}
		if _, err := mgr2.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
			t.Fatalf("CreateCollection(2): %v", err)
		}
		c1, err := mgr1.OpenCollection("docs")
		if err != nil {
			t.Fatalf("OpenCollection(1): %v", err)
		}
		c2, err := mgr2.OpenCollection("docs")
		if err != nil {
			t.Fatalf("OpenCollection(2): %v", err)
		}
		def := TextIndexDefinition{
			Name:           "idx",
			Version:        TextIndexVersionV2,
			Analyzer:       TextAnalyzerSimple,
			StorePositions: false,
			Fields:         []TextIndexField{{Field: "title", Weight: 2}, {Field: "body", Weight: 1}},
		}
		if _, _, err := c1.CreateTextIndex(def); err != nil {
			t.Fatalf("CreateTextIndex(1): %v", err)
		}
		if _, _, err := c2.CreateTextIndex(def); err != nil {
			t.Fatalf("CreateTextIndex(2): %v", err)
		}
		return c1, c2, func() {
			_ = d1.Close()
			_ = d2.Close()
		}
	}

	col, fresh, cleanup := openPair()
	defer cleanup()

	initialDocs := map[string][]byte{
		"d1": []byte(`{"title":"alpha","body":"beta gamma"}`),
		"d2": []byte(`{"title":"delta","body":"gamma epsilon"}`),
		"d3": []byte(`{"body":"zeta eta"}`), // initially missing "title" field
		"d4": []byte(`{"title":"theta","body":"iota kappa"}`),
	}
	for id, doc := range initialDocs {
		if _, err := col.Insert([]byte(id), doc); err != nil {
			t.Fatalf("Insert(%s): %v", id, err)
		}
	}

	// Phase 1: Pure monotone appends (new terms in existing field, new field added, identical doc).
	monotoneDocs := map[string][]byte{
		"d1": []byte(`{"title":"alpha","body":"beta gamma lambda mu"}`),
		"d2": []byte(`{"title":"delta","body":"gamma epsilon"}`), // unchanged
		"d3": []byte(`{"title":"nu xi","body":"zeta eta omicron"}`),
		"d4": []byte(`{"title":"theta","body":"iota kappa"}`),
	}
	for _, id := range []string{"d1", "d2", "d3"} {
		nextDoc := monotoneDocs[id]
		if _, _, err := col.Update([]byte(id), func(_ []byte) ([]byte, bool, error) {
			return nextDoc, true, nil
		}); err != nil {
			t.Fatalf("Update(monotone %s): %v", id, err)
		}
	}

	status, err := col.TextIndexStatus("idx")
	if err != nil {
		t.Fatalf("TextIndexStatus: %v", err)
	}
	if status.StalePostings != 0 {
		t.Fatalf("expected StalePostings == 0 after monotone appends, got %d", status.StalePostings)
	}

	// Build fresh control index with exact same final documents.
	for _, id := range []string{"d1", "d2", "d3", "d4"} {
		if _, err := fresh.Insert([]byte(id), monotoneDocs[id]); err != nil {
			t.Fatalf("fresh.Insert(%s): %v", id, err)
		}
	}

	assertWave9TextSearchParity(t, col, fresh, "idx", []string{
		"alpha",
		"beta gamma",
		"lambda",
		"nu omicron",
		"gamma epsilon",
		"theta kappa",
	})

	// Phase 2: Non-monotone updates MUST fall back to generation bump:
	// - d1: existing term "beta" TF increases (1 -> 2)
	// - d2: existing term "epsilon" deleted
	// - d4: existing term "theta" added to second field ("body")
	fallbackDocs := map[string][]byte{
		"d1": []byte(`{"title":"alpha","body":"beta beta gamma lambda mu"}`),
		"d2": []byte(`{"title":"delta","body":"gamma"}`),
		"d3": monotoneDocs["d3"],
		"d4": []byte(`{"title":"theta","body":"iota kappa theta"}`),
	}
	for _, id := range []string{"d1", "d2", "d4"} {
		nextDoc := fallbackDocs[id]
		if _, _, err := col.Update([]byte(id), func(_ []byte) ([]byte, bool, error) {
			return nextDoc, true, nil
		}); err != nil {
			t.Fatalf("Update(fallback %s): %v", id, err)
		}
		if _, _, err := fresh.Update([]byte(id), func(_ []byte) ([]byte, bool, error) {
			return nextDoc, true, nil
		}); err != nil {
			t.Fatalf("fresh.Update(fallback %s): %v", id, err)
		}
	}

	statusAfterFallback, err := col.TextIndexStatus("idx")
	if err != nil {
		t.Fatalf("TextIndexStatus(after fallback): %v", err)
	}
	if statusAfterFallback.StalePostings == 0 {
		t.Fatalf("expected StalePostings > 0 after non-monotone fallback updates, got 0")
	}

	assertWave9TextSearchParity(t, col, fresh, "idx", []string{
		"beta",
		"epsilon",
		"gamma",
		"theta",
		"alpha lambda",
	})
}

func assertWave9TextSearchParity(t *testing.T, gotCol, wantCol *Collection, indexName string, queries []string) {
	t.Helper()
	for _, q := range queries {
		for _, op := range []TextSearchOperator{TextSearchOperatorAND, TextSearchOperatorOR} {
			opts := TextSearchOptions{IndexName: indexName, Query: q, Operator: op, TopK: 10}
			gotResp, err := gotCol.SearchText(opts)
			if err != nil {
				t.Fatalf("gotCol.SearchText(%q, %v): %v", q, op, err)
			}
			wantResp, err := wantCol.SearchText(opts)
			if err != nil {
				t.Fatalf("wantCol.SearchText(%q, %v): %v", q, op, err)
			}
			if len(gotResp.Results) != len(wantResp.Results) {
				t.Fatalf("query=%q op=%v len=%d want %d", q, op, len(gotResp.Results), len(wantResp.Results))
			}
			for i := range gotResp.Results {
				if !bytes.Equal(gotResp.Results[i].DocumentID, wantResp.Results[i].DocumentID) {
					t.Fatalf("query=%q op=%v rank=%d id=%q want %q", q, op, i, gotResp.Results[i].DocumentID, wantResp.Results[i].DocumentID)
				}
				if math.Abs(gotResp.Results[i].Score-wantResp.Results[i].Score) > 1e-12 {
					t.Fatalf("query=%q op=%v rank=%d id=%q score=%.15g want %.15g", q, op, i, gotResp.Results[i].DocumentID, gotResp.Results[i].Score, wantResp.Results[i].Score)
				}
			}
		}
	}
}

func TestWave9TextV2ANDUpperBoundAndHeaderSkip(t *testing.T) {
	const (
		totalDocs = 2048
		batchSize = 64
	)

	d := openTextV2TestDB(t, t.TempDir(), false)
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "and_skip_docs"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("and_skip_docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, _, err := col.CreateTextIndex(TextIndexDefinition{
		Name:     "idx",
		Version:  TextIndexVersionV2,
		Analyzer: TextAnalyzerSimple,
		Fields:   []TextIndexField{{Field: "body"}},
	}); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}

	// Place rareterm at doc 5 and doc 800 out of 2048 so:
	// - intermediate blocks between doc 5 and doc 800 are skipped via header-first peek
	// - blocks after doc 800 are skipped via upper-bound iterator endKey (candidateMax+1)
	for start := 0; start < totalDocs; start += batchSize {
		end := min(start+batchSize, totalDocs)
		ids := make([][]byte, 0, end-start)
		docs := make([][]byte, 0, end-start)
		for i := start; i < end; i++ {
			body := fmt.Sprintf("commonterm payload%04d", i)
			if i == 5 || i == 800 {
				body += " rareterm"
			}
			ids = append(ids, []byte(fmt.Sprintf("doc-%04d", i)))
			docs = append(docs, []byte(fmt.Sprintf(`{"body":%q}`, body)))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch[%d:%d]: %v", start, end, err)
		}
	}

	resp, err := col.SearchText(TextSearchOptions{
		IndexName:             "idx",
		Query:                 "rareterm commonterm",
		Operator:              TextSearchOperatorAND,
		TopK:                  10,
		textV2DisableBlockMax: true,
	})
	if err != nil {
		t.Fatalf("SearchText(AND fallback): %v", err)
	}
	if len(resp.Results) != 2 {
		t.Fatalf("expected 2 results, got %d", len(resp.Results))
	}
	gotIDs := []string{string(resp.Results[0].DocumentID), string(resp.Results[1].DocumentID)}
	slices.Sort(gotIDs)
	if !slices.Equal(gotIDs, []string{"doc-0005", "doc-0800"}) {
		t.Fatalf("unexpected AND results: %v", gotIDs)
	}
	if resp.Stats.TextPostingBlocksSkipped == 0 {
		t.Fatalf("expected TextPostingBlocksSkipped > 0 from header-first skip, got 0")
	}
	// Verify parity with Block-Max AND path.
	bmResp, err := col.SearchText(TextSearchOptions{
		IndexName: "idx",
		Query:     "rareterm commonterm",
		Operator:  TextSearchOperatorAND,
		TopK:      10,
	})
	if err != nil {
		t.Fatalf("SearchText(AND block-max): %v", err)
	}
	if len(bmResp.Results) != len(resp.Results) {
		t.Fatalf("block-max len=%d fallback len=%d", len(bmResp.Results), len(resp.Results))
	}
	for i := range resp.Results {
		if !bytes.Equal(bmResp.Results[i].DocumentID, resp.Results[i].DocumentID) ||
			math.Abs(bmResp.Results[i].Score-resp.Results[i].Score) > 1e-12 {
			t.Fatalf("rank=%d mismatch: bm=%+v fallback=%+v", i, bmResp.Results[i], resp.Results[i])
		}
	}
}

func TestWave9TextV2ORBlockMaxAdaptiveTightenGate(t *testing.T) {
	const (
		totalDocs = 2048
		batchSize = 256
	)

	d := openTextV2TestDB(t, t.TempDir(), false)
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "or_tighten_docs"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("or_tighten_docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, _, err := col.CreateTextIndex(TextIndexDefinition{
		Name:     "idx",
		Version:  TextIndexVersionV2,
		Analyzer: TextAnalyzerSimple,
		Fields:   []TextIndexField{{Field: "body"}},
	}); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}

	// Uniform-score corpus: every document has identical length and identical TF for
	// termalpha/termbeta so tightening cannot skip windows, exercising the adaptive gate.
	for start := 0; start < totalDocs; start += batchSize {
		end := min(start+batchSize, totalDocs)
		ids := make([][]byte, 0, end-start)
		docs := make([][]byte, 0, end-start)
		for i := start; i < end; i++ {
			var body string
			switch i % 3 {
			case 0:
				body = fmt.Sprintf("termalpha termbeta filler%04d", i)
			case 1:
				body = fmt.Sprintf("termalpha padword filler%04d", i)
			default:
				body = fmt.Sprintf("termbeta padword filler%04d", i)
			}
			ids = append(ids, []byte(fmt.Sprintf("doc-%04d", i)))
			docs = append(docs, []byte(fmt.Sprintf(`{"body":%q}`, body)))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch[%d:%d]: %v", start, end, err)
		}
	}

	// Seal posting blocks so OR Block-Max WAND executes directly without fallback.
	if _, err := col.RewriteTextIndex("idx", TextIndexRewriteOptions{}); err != nil {
		t.Fatalf("RewriteTextIndex: %v", err)
	}

	bmResp, err := col.SearchText(TextSearchOptions{
		IndexName:          "idx",
		Query:              "termalpha termbeta",
		Operator:           TextSearchOperatorOR,
		TopK:               15,
		CandidateLimit:     totalDocs * 2,
		MaxPostingsScanned: totalDocs * 4,
	})
	if err != nil {
		t.Fatalf("SearchText(OR block-max): %v", err)
	}
	refResp, err := col.SearchText(TextSearchOptions{
		IndexName:             "idx",
		Query:                 "termalpha termbeta",
		Operator:              TextSearchOperatorOR,
		TopK:                  15,
		CandidateLimit:        totalDocs * 2,
		MaxPostingsScanned:    totalDocs * 4,
		textV2DisableBlockMax: true,
	})
	if err != nil {
		t.Fatalf("SearchText(OR reference): %v", err)
	}
	if len(bmResp.Results) != 15 || len(refResp.Results) != 15 {
		t.Fatalf("len bm=%d ref=%d want 15", len(bmResp.Results), len(refResp.Results))
	}
	if bmResp.Stats.TextBlockMaxFallbacks != 0 {
		t.Fatalf("expected OR Block-Max without fallback, got fallbacks=%d", bmResp.Stats.TextBlockMaxFallbacks)
	}
	for i := range refResp.Results {
		if !bytes.Equal(bmResp.Results[i].DocumentID, refResp.Results[i].DocumentID) {
			t.Fatalf("rank=%d id=%q want %q", i, bmResp.Results[i].DocumentID, refResp.Results[i].DocumentID)
		}
		if math.Abs(bmResp.Results[i].Score-refResp.Results[i].Score) > 1e-12 {
			t.Fatalf("rank=%d score=%.15g want %.15g", i, bmResp.Results[i].Score, refResp.Results[i].Score)
		}
	}
}
