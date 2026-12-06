package collections

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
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

func TestWave92SeenIDSetPooledAndOverflow(t *testing.T) {
	// 1. Pooled reuse and generation wrap-around (gen == 0).
	var s seenIDSet
	if !s.add([]byte("alpha"), 16) {
		t.Fatal("expected first add(alpha) to succeed")
	}
	if s.add([]byte("alpha"), 16) {
		t.Fatal("expected duplicate add(alpha) to return false")
	}
	if !s.add([]byte(""), 16) {
		t.Fatal("expected first add(empty) to succeed")
	}
	if s.add([]byte(""), 16) {
		t.Fatal("expected duplicate add(empty) to return false")
	}
	// Force generation wrap-around on next acquire from pool.
	s.table.gen = math.MaxUint8
	tblPtr := s.table
	s.release()

	// Re-acquire; even if sync.Pool returns tblPtr, gen must wrap cleanly to 1
	// and previously-seen keys must NOT collide with stale generation entries.
	var s2 seenIDSet
	if !s2.add([]byte("alpha"), 16) {
		t.Fatal("expected add(alpha) after gen wrap to succeed")
	}
	if s2.table == tblPtr && s2.table.gen != 1 {
		t.Fatalf("expected wrapped gen == 1, got %d", s2.table.gen)
	}
	s2.release()

	// 2. 50,000 unique IDs + duplicate verification + >65535-byte overflow IDs.
	const totalUnique = 50_000
	var large seenIDSet
	defer large.release()
	for i := 0; i < totalUnique; i++ {
		id := []byte(fmt.Sprintf("id-%06d", i))
		if !large.add(id, 0) {
			t.Fatalf("expected unique id %q to be added", id)
		}
		if large.add(id, 0) {
			t.Fatalf("expected duplicate id %q to be rejected", id)
		}
	}
	for i := 0; i < totalUnique; i += 97 {
		id := []byte(fmt.Sprintf("id-%06d", i))
		if large.add(id, 0) {
			t.Fatalf("expected previously seen id %q to be rejected after growth", id)
		}
	}
	// >65535-byte overflow IDs.
	hugeA := bytes.Repeat([]byte("a"), 70_000)
	hugeB := bytes.Repeat([]byte("b"), 70_000)
	if !large.add(hugeA, 0) {
		t.Fatal("expected first hugeA add to succeed")
	}
	if large.add(hugeA, 0) {
		t.Fatal("expected duplicate hugeA add to return false")
	}
	if !large.add(hugeB, 0) {
		t.Fatal("expected first hugeB add to succeed")
	}
	if large.add(hugeB, 0) {
		t.Fatal("expected duplicate hugeB add to return false")
	}

	// 3. Concurrent pooled usage under -race.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for iter := 0; iter < 16; iter++ {
				var local seenIDSet
				for k := 0; k < 256; k++ {
					id := []byte(fmt.Sprintf("w%d-k%03d", worker, k))
					if !local.add(id, 256) {
						t.Errorf("worker %d iter %d key %q unexpectedly duplicate", worker, iter, id)
						return
					}
					if local.add(id, 256) {
						t.Errorf("worker %d iter %d key %q unexpectedly unique on second add", worker, iter, id)
						return
					}
				}
				local.release()
			}
		}(g)
	}
	wg.Wait()
}

func TestWave92PostingBlockTightSummaryZeroLookupSkip(t *testing.T) {
	// Verify round-trip encoding/decoding of HasTightSummary (both set and unset).
	entries := []textV2PostingBlockEntry{
		{Ordinal: 1, Generation: 1, TermFrequency: 2, FieldFrequencies: []uint32{1, 1}},
		{Ordinal: 2, Generation: 1, TermFrequency: 3, FieldFrequencies: []uint32{2, 1}},
	}
	withTight, err := buildTextV2PostingBlockKVs("alpha", entries, 2, textV2PostingBlockBuildOptions{
		Kind: textV2PostingBlockKindMicro,
		docMeta: func(ordinal uint64) ([]uint32, []byte, bool) {
			if ordinal == 1 {
				return []uint32{10, 20}, []byte("doc-0002"), true
			}
			return []uint32{5, 30}, []byte("doc-0001"), true
		},
	})
	if err != nil || len(withTight) != 1 {
		t.Fatalf("buildTextV2PostingBlockKVs(tight): len=%d err=%v", len(withTight), err)
	}
	decodedTight, err := decodeTextV2PostingBlockValue(withTight[0].Value)
	if err != nil {
		t.Fatalf("decodeTextV2PostingBlockValue(tight): %v", err)
	}
	if !decodedTight.Summary.HasTightSummary {
		t.Fatal("expected HasTightSummary == true")
	}
	if !slices.Equal(decodedTight.Summary.MinFieldLengths, []uint32{5, 20}) {
		t.Fatalf("MinFieldLengths = %v, want [5 20]", decodedTight.Summary.MinFieldLengths)
	}
	if !bytes.Equal(decodedTight.Summary.MinDocumentID, []byte("doc-0001")) {
		t.Fatalf("MinDocumentID = %q, want doc-0001", decodedTight.Summary.MinDocumentID)
	}

	withoutTight, err := buildTextV2PostingBlockKVs("alpha", entries, 2, textV2PostingBlockBuildOptions{
		Kind: textV2PostingBlockKindMicro,
	})
	if err != nil || len(withoutTight) != 1 {
		t.Fatalf("buildTextV2PostingBlockKVs(legacy): len=%d err=%v", len(withoutTight), err)
	}
	decodedLegacy, err := decodeTextV2PostingBlockValue(withoutTight[0].Value)
	if err != nil {
		t.Fatalf("decodeTextV2PostingBlockValue(legacy): %v", err)
	}
	if decodedLegacy.Summary.HasTightSummary || decodedLegacy.Flags != 0 {
		t.Fatalf("expected legacy block Flags=0 HasTightSummary=false, got flags=0x%x tight=%v", decodedLegacy.Flags, decodedLegacy.Summary.HasTightSummary)
	}

	// End-to-end 5,000 uniform-score documents: verify OR Block-Max matches
	// exact reference bit-for-bit AND skips blocks with near-zero norm lookups,
	// both before and after closing and reopening the persisted database.
	const (
		totalDocs = 5000
		batchSize = 500
	)
	dbDir := t.TempDir()
	d := openTextV2TestDB(t, dbDir, false)
	closed := false
	defer func() {
		if !closed {
			_ = d.Close()
		}
	}()

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "wave92_tight_summary"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("wave92_tight_summary")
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

	for start := 0; start < totalDocs; start += batchSize {
		end := min(start+batchSize, totalDocs)
		ids := make([][]byte, 0, end-start)
		docs := make([][]byte, 0, end-start)
		for i := start; i < end; i++ {
			// Uniform length (4 tokens) and uniform TF (1 each) across all 5,000 docs;
			// IDs are monotonically increasing so after the first block fills TopK=10,
			// every subsequent block has tightUpperSum == worst.score AND
			// supersetMinDocID >= worst.documentID and must be skipped inline!
			ids = append(ids, []byte(fmt.Sprintf("doc-%05d", i)))
			docs = append(docs, []byte(fmt.Sprintf(`{"body":"termalpha termbeta padword filler%05d"}`, i)))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch[%d:%d]: %v", start, end, err)
		}
	}

	verifyORBlockMax := func(stage string, c *Collection) {
		t.Helper()
		bmResp, err := c.SearchText(TextSearchOptions{
			IndexName:          "idx",
			Query:              "termalpha termbeta",
			Operator:           TextSearchOperatorOR,
			TopK:               10,
			CandidateLimit:     totalDocs * 2,
			MaxPostingsScanned: totalDocs * 4,
		})
		if err != nil {
			t.Fatalf("%s: SearchText(OR block-max): %v", stage, err)
		}
		refResp, err := c.SearchText(TextSearchOptions{
			IndexName:             "idx",
			Query:                 "termalpha termbeta",
			Operator:              TextSearchOperatorOR,
			TopK:                  10,
			CandidateLimit:        totalDocs * 2,
			MaxPostingsScanned:    totalDocs * 4,
			textV2DisableBlockMax: true,
		})
		if err != nil {
			t.Fatalf("%s: SearchText(OR reference): %v", stage, err)
		}
		if len(bmResp.Results) != 10 || len(refResp.Results) != 10 {
			t.Fatalf("%s: len bm=%d ref=%d want 10", stage, len(bmResp.Results), len(refResp.Results))
		}
		if bmResp.Stats.TextBlockMaxFallbacks != 0 {
			t.Fatalf("%s: expected OR Block-Max without fallback, got fallbacks=%d", stage, bmResp.Stats.TextBlockMaxFallbacks)
		}
		for i := range refResp.Results {
			if !bytes.Equal(bmResp.Results[i].DocumentID, refResp.Results[i].DocumentID) {
				t.Fatalf("%s: rank=%d id=%q want %q", stage, i, bmResp.Results[i].DocumentID, refResp.Results[i].DocumentID)
			}
			if math.Abs(bmResp.Results[i].Score-refResp.Results[i].Score) > 1e-12 {
				t.Fatalf("%s: rank=%d score=%.15g want %.15g", stage, i, bmResp.Results[i].Score, refResp.Results[i].Score)
			}
		}
		// 5,000 docs / 32 postings per micro block = ~157 blocks per term (~314 total).
		// Nearly all blocks after the first must be skipped without norm lookups!
		if bmResp.Stats.TextPostingBlocksSkipped < 250 {
			t.Fatalf("%s: expected >=250 skipped posting blocks, got skipped=%d visited=%d normLookups=%d",
				stage, bmResp.Stats.TextPostingBlocksSkipped, bmResp.Stats.TextPostingBlocksVisited, bmResp.Stats.TextNormLookups)
		}
		if bmResp.Stats.TextNormLookups > 40 {
			t.Fatalf("%s: expected near-zero norm lookups on skipped blocks (<=40), got normLookups=%d skipped=%d visited=%d",
				stage, bmResp.Stats.TextNormLookups, bmResp.Stats.TextPostingBlocksSkipped, bmResp.Stats.TextPostingBlocksVisited)
		}
	}

	verifyORBlockMax("live", col)

	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closed = true

	reopened := openTextV2TestDB(t, dbDir, false)
	defer func() { _ = reopened.Close() }()
	reopenedCol, err := NewCollectionManager(reopened).OpenCollection("wave92_tight_summary")
	if err != nil {
		t.Fatalf("OpenCollection(reopened): %v", err)
	}
	verifyORBlockMax("reopened", reopenedCol)
}

func makeWave10BenchIDs(n int) [][]byte {
	const idLen = 11 // "doc-0000000" -> 400k * 11B = 4.4 MB (> old 4 MiB slab cap)
	buf := make([]byte, n*idLen)
	ids := make([][]byte, n)
	for i := 0; i < n; i++ {
		off := i * idLen
		b := buf[off : off+idLen]
		b[0], b[1], b[2], b[3] = 'd', 'o', 'c', '-'
		v := i
		for j := idLen - 1; j >= 4; j-- {
			b[j] = byte('0' + v%10)
			v /= 10
		}
		ids[i] = b
	}
	return ids
}

func TestWave10SeenIDSetPool400kReuse(t *testing.T) {
	const totalUnique = 400_000
	// Use a trailing non-digit suffix so this test specifically exercises the
	// 400k seenIDTable (512k slots + >4 MiB slab) pool reuse path rather than
	// the dense-integer bitset fast path.
	const idLen = 12 // "doc-0000000x" -> 400k * 12B = 4.8 MB (> old 4 MiB slab cap)
	buf := make([]byte, totalUnique*idLen)
	ids := make([][]byte, totalUnique)
	for i := 0; i < totalUnique; i++ {
		off := i * idLen
		b := buf[off : off+idLen]
		b[0], b[1], b[2], b[3] = 'd', 'o', 'c', '-'
		v := i
		for j := idLen - 2; j >= 4; j-- {
			b[j] = byte('0' + v%10)
			v /= 10
		}
		b[idLen-1] = 'x'
		ids[i] = b
	}

	runPass := func() (*seenIDTable, int, int) {
		var s seenIDSet
		uniqueCount := 0
		dupCount := 0
		for i, id := range ids {
			if s.add(id, 0) {
				uniqueCount++
			} else {
				dupCount++
			}
			// Inject deterministic duplicates on every 8th ID.
			if i&7 == 0 {
				if s.add(id, 0) {
					uniqueCount++
				} else {
					dupCount++
				}
			}
		}
		tbl := s.table
		s.release()
		return tbl, uniqueCount, dupCount
	}

	wantDups := (totalUnique + 7) / 8

	// Warm pass allocates and grows the table to 512k slots (~4 MiB) and >4 MiB slab.
	// When not running under -race, pin GOMAXPROCS(1) and disable automatic GC so
	// sync.Pool's per-P private slot is deterministic across the reuse check.
	if !collectionsRaceEnabled {
		prevProcs := runtime.GOMAXPROCS(1)
		prevGC := debug.SetGCPercent(-1)
		defer func() {
			debug.SetGCPercent(prevGC)
			runtime.GOMAXPROCS(prevProcs)
		}()
	}

	tbl1, uniq1, dup1 := runPass()
	if uniq1 != totalUnique || dup1 != wantDups {
		t.Fatalf("pass 1 counts: unique=%d (want %d) dup=%d (want %d)", uniq1, totalUnique, dup1, wantDups)
	}
	if tbl1 == nil {
		t.Fatal("expected non-nil seenIDTable")
	}
	if len(tbl1.slots) != 1<<19 {
		t.Fatalf("expected 512k slots (1<<19), got %d", len(tbl1.slots))
	}
	if cap(tbl1.slab) <= 4<<20 || cap(tbl1.slab) > seenIDTableMaxPoolSlab {
		t.Fatalf("unexpected slab cap=%d (want > 4 MiB and <= %d)", cap(tbl1.slab), seenIDTableMaxPoolSlab)
	}

	// Second pass verifies exact dedup counts after generation bump and pool reuse.
	tbl2, uniq2, dup2 := runPass()
	if uniq2 != totalUnique || dup2 != wantDups {
		t.Fatalf("pass 2 counts: unique=%d (want %d) dup=%d (want %d)", uniq2, totalUnique, dup2, wantDups)
	}
	if !collectionsRaceEnabled {
		// Under -race, sync.Pool.Put intentionally drops ~25% of entries and
		// AllocsPerRun is not stable; assert strict reuse and 0 allocs/op when
		// running without the race detector (with GOMAXPROCS(1) and GC paused).
		if tbl2 != tbl1 {
			t.Fatalf("expected pooled seenIDTable reuse (%p != %p)", tbl2, tbl1)
		}

		// Warm calls must allocate 0 allocs/op.
		allocs := testing.AllocsPerRun(2, func() {
			var s seenIDSet
			uniq := 0
			for _, id := range ids {
				if s.add(id, 0) {
					uniq++
				}
			}
			s.release()
			if uniq != totalUnique {
				t.Fatalf("warm pass unique=%d want %d", uniq, totalUnique)
			}
		})
		if allocs != 0 {
			t.Fatalf("expected 0 allocs/op on warm 400k seenIDSet reuse, got %.1f", allocs)
		}
	}
}

func BenchmarkWave10SeenIDSet400k(b *testing.B) {
	const totalUnique = 400_000
	ids := makeWave10BenchIDs(totalUnique)

	// Warm the pool once before timing so steady-state reuse is measured.
	var warm seenIDSet
	for _, id := range ids {
		warm.add(id, 0)
	}
	warm.release()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var s seenIDSet
		uniq := 0
		for _, id := range ids {
			if s.add(id, 0) {
				uniq++
			}
		}
		s.release()
		if uniq != totalUnique {
			b.Fatalf("unique=%d want %d", uniq, totalUnique)
		}
	}
}

func TestWave12SeenIDSetBitsetExactAndMigration(t *testing.T) {
	t.Run("PureDenseBitsetAndZeroAllocPoolReuse", func(t *testing.T) {
		const totalUnique = 400_000
		const idLen = 11 // "doc_0000000"
		buf := make([]byte, totalUnique*idLen)
		ids := make([][]byte, totalUnique)
		for i := 0; i < totalUnique; i++ {
			off := i * idLen
			b := buf[off : off+idLen]
			b[0], b[1], b[2], b[3] = 'd', 'o', 'c', '_'
			v := i
			for j := idLen - 1; j >= 4; j-- {
				b[j] = byte('0' + v%10)
				v /= 10
			}
			ids[i] = b
		}
		wantDups := (totalUnique + 7) / 8

		runPass := func() (*seenIDBitset, int, int) {
			var s seenIDSet
			uniqueCount := 0
			dupCount := 0
			for i, id := range ids {
				if s.add(id, 0) {
					uniqueCount++
				} else {
					dupCount++
				}
				if i&7 == 0 {
					if s.add(id, 0) {
						uniqueCount++
					} else {
						dupCount++
					}
				}
			}
			if s.table != nil {
				t.Fatalf("expected pure dense IDs to stay in bitset mode, but table was allocated")
			}
			bs := s.bitset
			s.release()
			return bs, uniqueCount, dupCount
		}

		if !collectionsRaceEnabled {
			prevProcs := runtime.GOMAXPROCS(1)
			prevGC := debug.SetGCPercent(-1)
			defer func() {
				debug.SetGCPercent(prevGC)
				runtime.GOMAXPROCS(prevProcs)
			}()
		}

		bs1, uniq1, dup1 := runPass()
		if uniq1 != totalUnique || dup1 != wantDups {
			t.Fatalf("pass 1 counts: unique=%d (want %d) dup=%d (want %d)", uniq1, totalUnique, dup1, wantDups)
		}
		if bs1 == nil {
			t.Fatal("expected non-nil seenIDBitset")
		}

		bs2, uniq2, dup2 := runPass()
		if uniq2 != totalUnique || dup2 != wantDups {
			t.Fatalf("pass 2 counts: unique=%d (want %d) dup=%d (want %d)", uniq2, totalUnique, dup2, wantDups)
		}
		if !collectionsRaceEnabled {
			if bs2 != bs1 {
				t.Fatalf("expected pooled seenIDBitset reuse (%p != %p)", bs2, bs1)
			}
			allocs := testing.AllocsPerRun(2, func() {
				var s seenIDSet
				uniq := 0
				for _, id := range ids {
					if s.add(id, 0) {
						uniq++
					}
				}
				s.release()
				if uniq != totalUnique {
					t.Fatalf("warm pass unique=%d want %d", uniq, totalUnique)
				}
			})
			if allocs != 0 {
				t.Fatalf("expected 0 allocs/op on warm 400k bitset reuse, got %.1f", allocs)
			}
		}
	})

	t.Run("MidScanMigrationParity", func(t *testing.T) {
		verifyParity := func(name string, seq []string, wantBitsetAtEnd bool) {
			t.Helper()
			t.Run(name, func(t *testing.T) {
				var s seenIDSet
				defer s.release()
				ref := make(map[string]struct{}, len(seq))
				for i, id := range seq {
					got := s.add([]byte(id), 0)
					_, existed := ref[id]
					want := !existed
					if want {
						ref[id] = struct{}{}
					}
					if got != want {
						t.Fatalf("step %d id=%q: got %v want %v", i, id, got, want)
					}
				}
				if wantBitsetAtEnd {
					if s.bitset == nil || s.table != nil {
						t.Fatalf("expected bitset mode at end (bitset=%p table=%p)", s.bitset, s.table)
					}
				} else {
					if s.bitset != nil || s.table == nil {
						t.Fatalf("expected table mode at end (bitset=%p table=%p)", s.bitset, s.table)
					}
				}
			})
		}

		// (a) Different prefix triggers migration; previously inserted IDs remain exact.
		verifyParity("different_prefix", []string{
			"doc_0000000", "doc_0000001", "doc_0000063", "doc_0000064", "doc_0000001",
			"usr_0000001", // triggers migration; must not collide with doc_0000001
			"doc_0000000", "doc_0000001", "doc_0000063", "doc_0000064", "usr_0000001",
			"doc_0000002", "usr_0000002", "doc_0000002",
		}, false)

		// (b) Different length (e.g. doc_001 vs doc_0001) MUST NOT collide.
		verifyParity("different_length", []string{
			"doc_001", "doc_002", "doc_001",
			"doc_0001", // triggers migration; must not collide with doc_001
			"doc_001", "doc_0001", "doc_01", "doc_1", "doc_01", "doc_1", "doc_002",
		}, false)

		// (b2) Empty prefix, different zero-padded lengths (001 vs 0001).
		verifyParity("empty_prefix_different_length", []string{
			"001", "000", "999", "001",
			"0001", // triggers migration; must not collide with 001
			"001", "0001", "000", "0000", "999",
		}, false)

		// (c) Non-digit byte in suffix triggers migration.
		verifyParity("non_digit_char", []string{
			"doc_0000010", "doc_0000011", "doc_0000010",
			"doc_000001a", // triggers migration
			"doc_0000010", "doc_0000011", "doc_000001a", "doc_000001b",
		}, false)

		// (d) val >= seenIDBitsetMaxBits (4194304) triggers migration; 4194303 stays in bitset.
		verifyParity("max_bits_boundary_stay", []string{
			"doc_0000000", "doc_4194303", "doc_0000000", "doc_4194303", "doc_2097152", "doc_2097152",
		}, true)
		verifyParity("val_ge_max_bits_migrate", []string{
			"doc_0000000", "doc_4194303", "doc_4194303",
			"doc_4194304", // == seenIDBitsetMaxBits, triggers migration
			"doc_0000000", "doc_4194303", "doc_4194304", "doc_9999999", "doc_9999999",
		}, false)

		// (e) prefixLen > 64 immediately falls back to table; prefixLen == 64 stays in bitset.
		p64 := strings.Repeat("p", 64)
		p65 := strings.Repeat("p", 65)
		verifyParity("prefix_len_64_bitset", []string{
			p64 + "000001", p64 + "000002", p64 + "000001",
		}, true)
		verifyParity("prefix_len_65_table", []string{
			p65 + "000001", p65 + "000002", p65 + "000001",
		}, false)
		verifyParity("prefix_len_64_to_65_migrate", []string{
			p64 + "000001", p64 + "000002",
			p65 + "000001", // triggers migration
			p64 + "000001", p65 + "000001",
		}, false)

		// (f) >10 trailing digits: last 10 digits form the integer, leading digits are prefix.
		verifyParity("more_than_10_digits_migrate", []string{
			"0000000000001", "0000000000002", "0000000000001",
			"0010000000001", // different prefix ("001" vs "000"), triggers migration
			"0000000000001", "0000000000002", "0010000000001",
		}, false)

		// (g) Empty ID and non-digit-ending first ID immediately use table.
		verifyParity("empty_and_nondigit_first", []string{
			"", "doc_001", "", "doc_001",
		}, false)
		verifyParity("nondigit_first", []string{
			"doc_abc", "doc_001", "doc_abc", "doc_001",
		}, false)
	})

	t.Run("PooledReuseAcrossDifferentPrefixesNoStaleBits", func(t *testing.T) {
		if !collectionsRaceEnabled {
			prevProcs := runtime.GOMAXPROCS(1)
			prevGC := debug.SetGCPercent(-1)
			defer func() {
				debug.SetGCPercent(prevGC)
				runtime.GOMAXPROCS(prevProcs)
			}()
		}

		// Scan 1: touches low and high word boundaries (0, 63, 64, 1000, 4194303).
		var s1 seenIDSet
		ids1 := []string{"alpha_0000000", "alpha_0000063", "alpha_0000064", "alpha_0001000", "alpha_4194303"}
		for _, id := range ids1 {
			if !s1.add([]byte(id), 0) {
				t.Fatalf("scan 1: expected %q to be new", id)
			}
		}
		bs1 := s1.bitset
		if bs1 == nil {
			t.Fatal("scan 1: expected bitset mode")
		}
		s1.release()

		// Scan 2: different prefix with exact same numeric values -> must ALL be new (zero stale bits).
		var s2 seenIDSet
		ids2 := []string{"beta_0000000", "beta_0000063", "beta_0000064", "beta_0001000", "beta_4194303"}
		for _, id := range ids2 {
			if !s2.add([]byte(id), 0) {
				t.Fatalf("scan 2: expected %q to be new (stale bit leaked!)", id)
			}
		}
		bs2 := s2.bitset
		if !collectionsRaceEnabled && bs2 != bs1 {
			t.Fatalf("expected pooled bitset reuse across prefixes (%p != %p)", bs2, bs1)
		}
		// Trigger migration on s2 so migration's cleanup path returns bs2 to the pool.
		if !s2.add([]byte("gamma_trigger"), 0) {
			t.Fatal("scan 2: expected migration trigger ID to be new")
		}
		s2.release()

		// Scan 3: reuse after migration -> must ALSO have zero stale bits.
		var s3 seenIDSet
		for _, id := range ids1 {
			if !s3.add([]byte(id), 0) {
				t.Fatalf("scan 3: expected %q to be new after migration cleanup", id)
			}
		}
		if !collectionsRaceEnabled && s3.bitset != bs1 {
			t.Fatalf("expected pooled bitset reuse after migration (%p != %p)", s3.bitset, bs1)
		}
		s3.release()
	})
}

func BenchmarkWave11TextV2ORBlockMaxMultiBlock(b *testing.B) {
	const (
		totalDocs = 16384
		batchSize = 512
	)

	d := openTextV2TestDB(b, b.TempDir(), false)
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "w11_or_bench"}); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("w11_or_bench")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	if _, _, err := col.CreateTextIndex(TextIndexDefinition{
		Name:     "idx",
		Version:  TextIndexVersionV2,
		Analyzer: TextAnalyzerSimple,
		Fields:   []TextIndexField{{Field: "title", Weight: 5}, {Field: "body"}},
	}); err != nil {
		b.Fatalf("CreateTextIndex: %v", err)
	}

	for start := 0; start < totalDocs; start += batchSize {
		end := min(start+batchSize, totalDocs)
		ids := make([][]byte, 0, end-start)
		docs := make([][]byte, 0, end-start)
		for i := start; i < end; i++ {
			ids = append(ids, []byte(fmt.Sprintf("doc-%06d", i)))
			if i < 32 {
				docs = append(docs, []byte(fmt.Sprintf(`{"title":"termalpha termbeta termalpha termbeta","body":"termalpha termbeta highrank %06d"}`, i)))
			} else {
				docs = append(docs, []byte(fmt.Sprintf(`{"title":"common header %06d","body":"termalpha termbeta filler one two three four five six seven eight nine ten %06d"}`, i, i)))
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch[%d:%d]: %v", start, end, err)
		}
	}
	if _, err := col.RewriteTextIndex("idx", TextIndexRewriteOptions{}); err != nil {
		b.Fatalf("RewriteTextIndex: %v", err)
	}

	opts := TextSearchOptions{
		IndexName:          "idx",
		Query:              "termalpha termbeta",
		Operator:           TextSearchOperatorOR,
		TopK:               10,
		CandidateLimit:     totalDocs * 2,
		MaxPostingsScanned: totalDocs * 4,
	}
	// Warm once and verify Block-Max skipped blocks without fallback.
	warm, err := col.SearchText(opts)
	if err != nil {
		b.Fatalf("SearchText warm: %v", err)
	}
	if len(warm.Results) != 10 || warm.Stats.TextBlockMaxFallbacks != 0 || warm.Stats.TextPostingBlocksSkipped == 0 {
		b.Fatalf("unexpected warm stats: results=%d fallbacks=%d skipped=%d", len(warm.Results), warm.Stats.TextBlockMaxFallbacks, warm.Stats.TextPostingBlocksSkipped)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		resp, err := col.SearchText(opts)
		if err != nil {
			b.Fatalf("SearchText: %v", err)
		}
		if len(resp.Results) != 10 {
			b.Fatalf("results=%d want 10", len(resp.Results))
		}
	}
}

func TestWave11TextV2ORBlockMaxLazyScannerAndPrecomputedIDFParity(t *testing.T) {
	const (
		totalDocs = 4096
		batchSize = 256
	)

	d := openTextV2TestDB(t, t.TempDir(), false)
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "w11_or_parity"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("w11_or_parity")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, _, err := col.CreateTextIndex(TextIndexDefinition{
		Name:     "idx",
		Version:  TextIndexVersionV2,
		Analyzer: TextAnalyzerSimple,
		Fields:   []TextIndexField{{Field: "title", Weight: 5}, {Field: "body"}},
	}); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}

	for start := 0; start < totalDocs; start += batchSize {
		end := min(start+batchSize, totalDocs)
		ids := make([][]byte, 0, end-start)
		docs := make([][]byte, 0, end-start)
		for i := start; i < end; i++ {
			ids = append(ids, []byte(fmt.Sprintf("doc-%06d", i)))
			switch {
			case i < 24:
				docs = append(docs, []byte(fmt.Sprintf(`{"title":"termalpha termbeta termalpha","body":"termalpha termbeta high %06d"}`, i)))
			case i == 2500 || i == 3900:
				// Late high-scoring hits must still be found accurately.
				docs = append(docs, []byte(fmt.Sprintf(`{"title":"termalpha termbeta termalpha termbeta termalpha","body":"termalpha termbeta peak %06d"}`, i)))
			case i%3 == 0:
				docs = append(docs, []byte(fmt.Sprintf(`{"title":"header %06d","body":"termalpha filler one two three four five six seven %06d"}`, i, i)))
			case i%3 == 1:
				docs = append(docs, []byte(fmt.Sprintf(`{"title":"header %06d","body":"termbeta filler one two three four five six seven %06d"}`, i, i)))
			default:
				docs = append(docs, []byte(fmt.Sprintf(`{"title":"header %06d","body":"termalpha termbeta filler one two three four five six %06d"}`, i, i)))
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch[%d:%d]: %v", start, end, err)
		}
	}
	if _, err := col.RewriteTextIndex("idx", TextIndexRewriteOptions{}); err != nil {
		t.Fatalf("RewriteTextIndex: %v", err)
	}

	for _, op := range []TextSearchOperator{TextSearchOperatorOR, TextSearchOperatorAND} {
		bmOpts := TextSearchOptions{
			IndexName:          "idx",
			Query:              "termalpha termbeta",
			Operator:           op,
			TopK:               15,
			CandidateLimit:     totalDocs * 2,
			MaxPostingsScanned: totalDocs * 4,
		}
		refOpts := bmOpts
		refOpts.textV2DisableBlockMax = true

		bmResp, err := col.SearchText(bmOpts)
		if err != nil {
			t.Fatalf("SearchText(%v block-max): %v", op, err)
		}
		refResp, err := col.SearchText(refOpts)
		if err != nil {
			t.Fatalf("SearchText(%v reference): %v", op, err)
		}
		if bmResp.Stats.TextBlockMaxFallbacks != 0 {
			t.Fatalf("op=%v expected 0 fallbacks, got %d", op, bmResp.Stats.TextBlockMaxFallbacks)
		}
		if bmResp.Stats.TextPostingBlocksSkipped == 0 {
			t.Fatalf("op=%v expected block skips > 0", op)
		}
		if len(bmResp.Results) != len(refResp.Results) || len(bmResp.Results) != 15 {
			t.Fatalf("op=%v len bm=%d ref=%d want 15", op, len(bmResp.Results), len(refResp.Results))
		}
		for i := range refResp.Results {
			if !bytes.Equal(bmResp.Results[i].DocumentID, refResp.Results[i].DocumentID) {
				t.Fatalf("op=%v rank=%d id=%q want %q", op, i, bmResp.Results[i].DocumentID, refResp.Results[i].DocumentID)
			}
			if math.Abs(bmResp.Results[i].Score-refResp.Results[i].Score) > 1e-12 {
				t.Fatalf("op=%v rank=%d score=%.15g want %.15g", op, i, bmResp.Results[i].Score, refResp.Results[i].Score)
			}
		}
	}

	// Corrupt the last (skipped) posting block's CRC trailer and verify all
	// Block-Max paths (single-term, AND, OR) still fail closed before pruning.
	rootName := collectionTextV2PostingBlocksRootName("w11_or_parity", "idx")
	prefix := encodeTextV2PostingBlockTermPrefix("termalpha")
	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	catalog, err := col.catalogForSnapshot(snap)
	if err != nil {
		_ = snap.Close()
		t.Fatalf("catalogForSnapshot: %v", err)
	}
	it, err := collectionIteratorAtCatalogRoot(snap, catalog, rootName, prefix, textSearchPrefixEnd(prefix), true)
	if err != nil {
		_ = snap.Close()
		t.Fatalf("iterator: %v", err)
	}
	var lastKey, lastRaw []byte
	for it.Valid() {
		if !it.IsDeleted() && bytes.HasPrefix(it.UnsafeKey(), prefix) {
			lastKey = append(lastKey[:0], it.UnsafeKey()...)
			lastRaw = append(lastRaw[:0], it.UnsafeValue()...)
		}
		it.Next()
	}
	_ = it.Close()
	_ = snap.Close()
	if len(lastKey) == 0 || len(lastRaw) <= textV2PostingBlockChecksumBytes {
		t.Fatalf("missing last posting block for termalpha: keyLen=%d rawLen=%d", len(lastKey), len(lastRaw))
	}
	lastRaw[len(lastRaw)-1] ^= 0x5a
	corruptTextRootValue(t, d, "w11_or_parity", rootName, lastKey, lastRaw)

	for _, tc := range []struct {
		query string
		op    TextSearchOperator
	}{
		{query: "termalpha", op: TextSearchOperatorOR},
		{query: "termalpha termbeta", op: TextSearchOperatorOR},
		{query: "termalpha termbeta", op: TextSearchOperatorAND},
	} {
		got, err := col.SearchText(TextSearchOptions{
			IndexName:          "idx",
			Query:              tc.query,
			Operator:           tc.op,
			TopK:               15,
			CandidateLimit:     totalDocs * 2,
			MaxPostingsScanned: totalDocs * 4,
		})
		if !errors.Is(err, ErrTextIndexUnavailable) || !errors.Is(err, ErrTextIndexStorageCorrupt) {
			t.Fatalf("query=%q op=%v err=%v want unavailable/storage corrupt on corrupt skipped block", tc.query, tc.op, err)
		}
		if got.Stats.FailClosed != 1 || got.Stats.FailClosedReason != textSearchFailClosedStorageCorrupt {
			t.Fatalf("query=%q op=%v stats=%+v want fail-closed storage corrupt", tc.query, tc.op, got.Stats)
		}
	}
}
