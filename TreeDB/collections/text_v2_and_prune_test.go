package collections

import (
	"fmt"
	"math"
	"slices"
	"testing"
)

func TestTextV2ANDFallbackCandidatePruning(t *testing.T) {
	const (
		totalDocs = 2048
		batchSize = 64
	)

	d := openTextV2TestDB(t, t.TempDir(), false)
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "and_prune_docs"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("and_prune_docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, _, err := col.CreateTextIndex(TextIndexDefinition{
		Name:     "simple_idx",
		Version:  TextIndexVersionV2,
		Analyzer: TextAnalyzerSimple,
		Fields:   []TextIndexField{{Field: "title", Weight: 3}, {Field: "body"}},
	}); err != nil {
		t.Fatalf("CreateTextIndex(simple): %v", err)
	}
	if _, _, err := col.CreateTextIndex(TextIndexDefinition{
		Name:     "trigram_idx",
		Version:  TextIndexVersionV2,
		Analyzer: TextAnalyzerTrigram,
		Fields:   []TextIndexField{{Field: "title", Weight: 3}, {Field: "body"}},
	}); err != nil {
		t.Fatalf("CreateTextIndex(trigram): %v", err)
	}

	// Track live ground-truth documents by ID.
	liveDocs := make(map[string][2]string, totalDocs) // id -> {title, body}
	makeDocJSON := func(title, body string) []byte {
		return []byte(fmt.Sprintf(`{"title":%q,"body":%q}`, title, body))
	}

	rareMatches := map[int]string{
		17:   "commonterm rareneedlealpha",
		513:  "commonterm rareneedlealpha ubiquitousbody rareneedlebeta",
		1029: "commonterm rareneedlealpha",
		1541: "ubiquitousbody rareneedlebeta",
		2011: "commonterm rareneedlealpha ubiquitousbody rareneedlebeta rareneedlegamma",
	}

	// Insert 2,048 documents across multiple batches to create many unsealed
	// posting blocks so AND block-max exercises the fallback path.
	for start := 0; start < totalDocs; start += batchSize {
		end := start + batchSize
		if end > totalDocs {
			end = totalDocs
		}
		ids := make([][]byte, 0, end-start)
		docs := make([][]byte, 0, end-start)
		for i := start; i < end; i++ {
			id := fmt.Sprintf("doc-%04d", i)
			title := fmt.Sprintf("commonhdr sharedpfx record %04d", i)
			body := fmt.Sprintf("commonterm ubiquitousbody payload %04d", i)
			if extra, ok := rareMatches[i]; ok {
				body += " " + extra
			}
			liveDocs[id] = [2]string{title, body}
			ids = append(ids, []byte(id))
			docs = append(docs, makeDocJSON(title, body))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch[%d:%d]: %v", start, end, err)
		}
	}

	updateDoc := func(id, title, body string) {
		t.Helper()
		replacement := makeDocJSON(title, body)
		matched, modified, err := col.Update([]byte(id), func(_ []byte) ([]byte, bool, error) {
			return replacement, true, nil
		})
		if err != nil || !matched || !modified {
			t.Fatalf("Update(%s): matched=%v modified=%v err=%v", id, matched, modified, err)
		}
		liveDocs[id] = [2]string{title, body}
	}

	// Apply updates and deletes to create stale generations and overlapping blocks:
	// 1. Update doc-0017 to remove rareneedlealpha (stale posting should not match).
	updateDoc("doc-0017", "commonhdr sharedpfx updated 0017", "commonterm ubiquitousbody refreshed payload without needle")
	// 2. Delete doc-1029 which previously matched rareneedlealpha.
	{
		id := "doc-1029"
		delete(liveDocs, id)
		if err := col.Delete([]byte(id)); err != nil {
			t.Fatalf("Delete(%s): %v", id, err)
		}
	}
	// 3. Update doc-0777 (previously non-matching) to add rareneedlealpha.
	updateDoc("doc-0777", "commonhdr sharedpfx promoted 0777", "commonterm rareneedlealpha ubiquitousbody promoted")
	// 4. Update a few high-DF docs across the ordinal range to ensure overlapping/stale postings.
	for _, idx := range []int{0, 256, 1024, 1792, 2047} {
		id := fmt.Sprintf("doc-%04d", idx)
		updateDoc(id, fmt.Sprintf("commonhdr sharedpfx mutated %04d", idx), fmt.Sprintf("commonterm ubiquitousbody mutated payload %04d", idx))
	}

	// Build a clean reference collection with the exact same final live corpus
	// and rewrite its indexes so reference queries use the clean sealed block-max
	// path for independent exact hit + BM25 score parity verification.
	refDB := openTextV2TestDB(t, t.TempDir(), false)
	defer func() { _ = refDB.Close() }()
	refMgr := NewCollectionManager(refDB)
	if _, err := refMgr.CreateCollection(&CollectionMeta{Name: "and_prune_ref"}); err != nil {
		t.Fatalf("CreateCollection(ref): %v", err)
	}
	refCol, err := refMgr.OpenCollection("and_prune_ref")
	if err != nil {
		t.Fatalf("OpenCollection(ref): %v", err)
	}
	if _, _, err := refCol.CreateTextIndex(TextIndexDefinition{
		Name:     "simple_idx",
		Version:  TextIndexVersionV2,
		Analyzer: TextAnalyzerSimple,
		Fields:   []TextIndexField{{Field: "title", Weight: 3}, {Field: "body"}},
	}); err != nil {
		t.Fatalf("CreateTextIndex(ref simple): %v", err)
	}
	if _, _, err := refCol.CreateTextIndex(TextIndexDefinition{
		Name:     "trigram_idx",
		Version:  TextIndexVersionV2,
		Analyzer: TextAnalyzerTrigram,
		Fields:   []TextIndexField{{Field: "title", Weight: 3}, {Field: "body"}},
	}); err != nil {
		t.Fatalf("CreateTextIndex(ref trigram): %v", err)
	}
	refIDs := make([]string, 0, len(liveDocs))
	for id := range liveDocs {
		refIDs = append(refIDs, id)
	}
	slices.Sort(refIDs)
	refIDBytes := make([][]byte, 0, len(refIDs))
	refDocBytes := make([][]byte, 0, len(refIDs))
	for _, id := range refIDs {
		fields := liveDocs[id]
		refIDBytes = append(refIDBytes, []byte(id))
		refDocBytes = append(refDocBytes, makeDocJSON(fields[0], fields[1]))
	}
	if _, err := refCol.InsertBatch(refIDBytes, refDocBytes); err != nil {
		t.Fatalf("ref InsertBatch: %v", err)
	}
	for _, idxName := range []string{"simple_idx", "trigram_idx"} {
		if _, err := refCol.RewriteTextIndex(idxName, TextIndexRewriteOptions{}); err != nil {
			t.Fatalf("ref RewriteTextIndex(%s): %v", idxName, err)
		}
	}

	bruteForceStats := func(analyzer TextAnalyzer, query string) (matched []string, totalTermPostings uint64) {
		qTokens, err := AnalyzeText(analyzer, query)
		if err != nil {
			t.Fatalf("AnalyzeText(%s, %q): %v", analyzer, query, err)
		}
		qTerms := make(map[string]struct{}, len(qTokens))
		for _, tok := range qTokens {
			qTerms[tok.Term] = struct{}{}
		}
		for _, id := range refIDs {
			fields := liveDocs[id]
			docTerms := make(map[string]struct{})
			for _, f := range fields {
				toks, err := AnalyzeText(analyzer, f)
				if err != nil {
					t.Fatalf("AnalyzeText doc(%s): %v", id, err)
				}
				for _, tok := range toks {
					docTerms[tok.Term] = struct{}{}
				}
			}
			allPresent := true
			for term := range qTerms {
				if _, ok := docTerms[term]; ok {
					totalTermPostings++
				} else {
					allPresent = false
				}
			}
			if allPresent {
				matched = append(matched, id)
			}
		}
		slices.Sort(matched)
		return matched, totalTermPostings
	}

	cases := []struct {
		name      string
		indexName string
		analyzer  TextAnalyzer
		query     string
	}{
		{
			name:      "simple_high_df_and_rare_alpha",
			indexName: "simple_idx",
			analyzer:  TextAnalyzerSimple,
			query:     "commonterm ubiquitousbody rareneedlealpha",
		},
		{
			name:      "simple_high_df_and_rare_gamma",
			indexName: "simple_idx",
			analyzer:  TextAnalyzerSimple,
			query:     "commonhdr commonterm rareneedlegamma",
		},
		{
			name:      "trigram_high_df_and_rare_alpha",
			indexName: "trigram_idx",
			analyzer:  TextAnalyzerTrigram,
			query:     "commonterm rareneedlealpha",
		},
		{
			name:      "trigram_high_df_and_rare_beta",
			indexName: "trigram_idx",
			analyzer:  TextAnalyzerTrigram,
			query:     "ubiquitousbody rareneedlebeta",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := TextSearchOptions{
				IndexName:          tc.indexName,
				Query:              tc.query,
				Operator:           TextSearchOperatorAND,
				TopK:               20,
				CandidateLimit:     totalDocs * 2,
				MaxPostingsScanned: totalDocs * 64,
			}
			got, err := col.SearchText(opts)
			if err != nil {
				t.Fatalf("SearchText(%q): %v", tc.query, err)
			}
			ref, err := refCol.SearchText(opts)
			if err != nil {
				t.Fatalf("ref SearchText(%q): %v", tc.query, err)
			}

			// 1. Exact hit parity vs brute-force ground truth.
			wantIDs, totalTermPostings := bruteForceStats(tc.analyzer, tc.query)
			if len(wantIDs) == 0 {
				t.Fatalf("test fixture bug: query %q matched 0 live docs", tc.query)
			}
			gotIDs := make([]string, len(got.Results))
			for i, r := range got.Results {
				gotIDs[i] = string(r.DocumentID)
			}
			gotSorted := slices.Clone(gotIDs)
			slices.Sort(gotSorted)
			if !slices.Equal(gotSorted, wantIDs) {
				t.Fatalf("hit IDs mismatch: got=%v want=%v", gotSorted, wantIDs)
			}

			// 2. Exact hit & score parity vs clean reference index.
			if len(got.Results) != len(ref.Results) {
				t.Fatalf("result count mismatch: got=%d ref=%d", len(got.Results), len(ref.Results))
			}
			for i := range got.Results {
				if string(got.Results[i].DocumentID) != string(ref.Results[i].DocumentID) {
					t.Fatalf("result[%d] ID mismatch: got=%q ref=%q", i, got.Results[i].DocumentID, ref.Results[i].DocumentID)
				}
				if math.Abs(got.Results[i].Score-ref.Results[i].Score) > 1e-9 {
					t.Fatalf("result[%d] score mismatch for %q: got=%.12f ref=%.12f", i, got.Results[i].DocumentID, got.Results[i].Score, ref.Results[i].Score)
				}
			}

			// 3. Verify fallback path ran, blocks were skipped, and postings scanned < 20% of total postings.
			if got.Stats.TextBlockMaxFallbacks == 0 {
				t.Fatalf("expected AND block-max fallback to trigger on unsealed/mutated blocks, stats=%+v", got.Stats)
			}
			if got.Stats.TextPostingBlocksSkipped == 0 {
				t.Fatalf("expected TextPostingBlocksSkipped > 0, stats=%+v", got.Stats)
			}
			maxAllowedScanned := totalTermPostings / 5 // < 20%
			if got.Stats.TextPostingsScanned >= maxAllowedScanned {
				t.Fatalf("TextPostingsScanned=%d not < 20%% of totalTermPostings=%d (maxAllowed=%d); stats=%+v",
					got.Stats.TextPostingsScanned, totalTermPostings, maxAllowedScanned, got.Stats)
			}

			// 4. Scalar filter stats must remain 0 when no scalar filter is provided.
			if got.Stats.TextScalarPostingBlocksSkipped != 0 || got.Stats.TextScalarPostingsRejected != 0 {
				t.Fatalf("scalar stats must be 0 without scalar filter: skipped=%d rejected=%d",
					got.Stats.TextScalarPostingBlocksSkipped, got.Stats.TextScalarPostingsRejected)
			}
		})
	}
}

func BenchmarkTextV2ANDFallbackCandidatePruning(b *testing.B) {
	const (
		totalDocs = 2048
		batchSize = 64
	)

	d := openTextV2TestDB(b, b.TempDir(), false)
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "bench_and_prune"}); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("bench_and_prune")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	if _, _, err := col.CreateTextIndex(TextIndexDefinition{
		Name:     "trigram_idx",
		Version:  TextIndexVersionV2,
		Analyzer: TextAnalyzerTrigram,
		Fields:   []TextIndexField{{Field: "title", Weight: 2}, {Field: "body"}},
	}); err != nil {
		b.Fatalf("CreateTextIndex: %v", err)
	}

	for start := 0; start < totalDocs; start += batchSize {
		end := start + batchSize
		if end > totalDocs {
			end = totalDocs
		}
		ids := make([][]byte, 0, end-start)
		docs := make([][]byte, 0, end-start)
		for i := start; i < end; i++ {
			id := fmt.Sprintf("doc-%04d", i)
			body := fmt.Sprintf("commonterm ubiquitousbody payload %04d", i)
			if i == 513 || i == 1541 || i == 2011 {
				body += " commonterm rareneedlealpha"
			}
			doc := fmt.Sprintf(`{"title":"commonhdr %04d","body":%q}`, i, body)
			ids = append(ids, []byte(id))
			docs = append(docs, []byte(doc))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch: %v", err)
		}
	}
	// Update an early document so posting blocks overlap and AND block-max
	// exercises the fallback path.
	if matched, modified, err := col.Update([]byte("doc-0000"), func(_ []byte) ([]byte, bool, error) {
		return []byte(`{"title":"commonhdr mutated 0000","body":"commonterm ubiquitousbody mutated payload 0000"}`), true, nil
	}); err != nil || !matched || !modified {
		b.Fatalf("Update(doc-0000): matched=%v modified=%v err=%v", matched, modified, err)
	}

	opts := TextSearchOptions{
		IndexName:          "trigram_idx",
		Query:              "commonterm rareneedlealpha",
		Operator:           TextSearchOperatorAND,
		TopK:               10,
		CandidateLimit:     totalDocs * 2,
		MaxPostingsScanned: totalDocs * 64,
	}

	// Warm up once and verify fallback + hits.
	warm, err := col.SearchText(opts)
	if err != nil {
		b.Fatalf("warm SearchText: %v", err)
	}
	if len(warm.Results) != 3 {
		b.Fatalf("warm results=%d want 3", len(warm.Results))
	}
	if warm.Stats.TextBlockMaxFallbacks == 0 || warm.Stats.TextPostingBlocksSkipped == 0 {
		b.Fatalf("expected fallback and skipped blocks in benchmark setup, stats=%+v", warm.Stats)
	}

	var totalPostingsScanned uint64
	var totalBlocksSkipped uint64
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		resp, err := col.SearchText(opts)
		if err != nil {
			b.Fatalf("SearchText: %v", err)
		}
		totalPostingsScanned += resp.Stats.TextPostingsScanned
		totalBlocksSkipped += resp.Stats.TextPostingBlocksSkipped
	}
	b.StopTimer()
	b.ReportMetric(float64(totalPostingsScanned)/float64(b.N), "postings_scanned/op")
	b.ReportMetric(float64(totalBlocksSkipped)/float64(b.N), "blocks_skipped/op")
}
