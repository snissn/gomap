package collections

import (
	"fmt"
	"math"
	"reflect"
	"runtime"
	"strings"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func buildTextV2ParallelBenchDocs(n int) ([][]byte, [][]byte) {
	ids := make([][]byte, n)
	docs := make([][]byte, n)
	modules := []string{"storage", "indexer", "planner", "queryEngine", "walRecovery", "compaction", "snapshotMgr", "postingBlock"}
	actions := []string{"validatePostingBlocks", "appendMutationDeltas", "resolveTemplateSchema", "computeBM25Score", "mergePostingIterators", "checkpointValueLog", "flushMemtableBatch", "scanPrefixRange"}
	topics := []string{"concurrent indexing", "deterministic ordering", "lexical phrase matching", "posting block compression", "incremental snapshots", "transaction durability", "memory admission", "stemming normalization"}

	for i := range n {
		id := fmt.Sprintf("doc-%04d", i)
		ids[i] = []byte(id)
		var body strings.Builder
		body.Grow(1024)
		fmt.Fprintf(&body, "package %s // handling %s for %s ", modules[i%len(modules)], topics[i%len(topics)], actions[i%len(actions)])
		for j := range 12 {
			m := modules[(i+j)%len(modules)]
			a := actions[(i*3+j)%len(actions)]
			tp := topics[(i+j*2)%len(topics)]
			fmt.Fprintf(&body, "func %s_%d(ctx Context, batchSize int) error { // optimizing %s and %s with HTTPRequest_v2 sha256_hash_%d running validations cleanly } ", a, (i+j)%97, tp, m, (i*17+j)%251)
		}
		if i%11 == 0 {
			body.WriteString(" exact phrase target posting block compression verified ")
		}
		if i%13 == 0 {
			body.WriteString(" laser ablations evaluating running skies generously ")
		}
		title := fmt.Sprintf("%s %s chunk %d", modules[i%len(modules)], actions[i%len(actions)], i)
		docs[i] = []byte(fmt.Sprintf(`{"title":%q,"body":%q}`, title, body.String()))
	}
	return ids, docs
}

func openTextV2ParallelTestCollection(tb testing.TB, name string) (*backenddb.DB, *CollectionManager, *Collection) {
	tb.Helper()
	db, err := backenddb.Open(backenddb.Options{
		Dir:                    tb.TempDir(),
		DisableBackgroundPrune: true,
		ValueLog: backenddb.ValueLogOptions{
			PointerThreshold: 512,
			ForcePointers:    true,
		},
	})
	if err != nil {
		tb.Fatalf("open backend: %v", err)
	}
	mgr := NewCollectionManager(db)
	meta := CollectionMeta{
		Name: name,
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
		TextIndexes: []TextIndexDefinition{{
			Name:     "lexical",
			Analyzer: TextAnalyzerCode,
			AnalyzerOptions: &TextAnalyzerOptions{
				Stemmer:   TextStemmerEnglish,
				StopWords: []string{"the", "and", "for"},
			},
			Version:        TextIndexVersionV2,
			StorePositions: true,
			Fields: []TextIndexField{
				{Field: "title", Weight: 2.0},
				{Field: "body", Weight: 1.0},
			},
		}},
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		_ = mgr.Close()
		_ = db.Close()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		_ = mgr.Close()
		_ = db.Close()
		tb.Fatalf("OpenCollection: %v", err)
	}
	return db, mgr, col
}

func assertTextSearchResultsEqual(t *testing.T, label string, got, want []TextSearchResult) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: result count=%d want=%d", label, len(got), len(want))
	}
	for i := range got {
		if string(got[i].DocumentID) != string(want[i].DocumentID) {
			t.Fatalf("%s[%d]: docID=%q want=%q", label, i, string(got[i].DocumentID), string(want[i].DocumentID))
		}
		if math.Abs(got[i].Score-want[i].Score) > 1e-12 {
			t.Fatalf("%s[%d] (%s): score=%.15g want=%.15g", label, i, string(got[i].DocumentID), got[i].Score, want[i].Score)
		}
	}
}

func TestTextV2InsertBatchParallelAnalysisParity(t *testing.T) {
	const docCount = 256
	ids, docs := buildTextV2ParallelBenchDocs(docCount)

	// 1. Parallel InsertBatch (default GOMAXPROCS).
	batchDB, batchMgr, batchCol := openTextV2ParallelTestCollection(t, "docs")
	defer func() { _ = batchMgr.Close(); _ = batchDB.Close() }()
	if _, err := batchCol.InsertBatch(ids, docs); err != nil {
		t.Fatalf("parallel InsertBatch: %v", err)
	}

	// 2. Sequential Insert one-by-one.
	seqDB, seqMgr, seqCol := openTextV2ParallelTestCollection(t, "docs")
	defer func() { _ = seqMgr.Close(); _ = seqDB.Close() }()
	for i := range ids {
		if _, err := seqCol.Insert(ids[i], docs[i]); err != nil {
			t.Fatalf("sequential Insert[%d]: %v", i, err)
		}
	}

	// 3. Single-CPU InsertBatch (GOMAXPROCS=1) for exact status parity including posting blocks.
	prevProcs := runtime.GOMAXPROCS(1)
	singleDB, singleMgr, singleCol := openTextV2ParallelTestCollection(t, "docs")
	defer func() { _ = singleMgr.Close(); _ = singleDB.Close() }()
	_, singleErr := singleCol.InsertBatch(ids, docs)
	runtime.GOMAXPROCS(prevProcs)
	if singleErr != nil {
		t.Fatalf("single-cpu InsertBatch: %v", singleErr)
	}

	batchStatus, err := batchCol.TextIndexStatus("lexical")
	if err != nil {
		t.Fatalf("batch TextIndexStatus: %v", err)
	}
	seqStatus, err := seqCol.TextIndexStatus("lexical")
	if err != nil {
		t.Fatalf("seq TextIndexStatus: %v", err)
	}
	singleStatus, err := singleCol.TextIndexStatus("lexical")
	if err != nil {
		t.Fatalf("single TextIndexStatus: %v", err)
	}

	if batchStatus.LiveDocuments != docCount || seqStatus.LiveDocuments != docCount {
		t.Fatalf("live documents mismatch: batch=%d seq=%d want=%d", batchStatus.LiveDocuments, seqStatus.LiveDocuments, docCount)
	}
	if batchStatus.DeletedDocuments != 0 || seqStatus.DeletedDocuments != 0 {
		t.Fatalf("deleted documents mismatch: batch=%d seq=%d want=0", batchStatus.DeletedDocuments, seqStatus.DeletedDocuments)
	}
	if batchStatus.StalePostings != 0 || seqStatus.StalePostings != 0 {
		t.Fatalf("stale postings mismatch: batch=%d seq=%d want=0", batchStatus.StalePostings, seqStatus.StalePostings)
	}
	if !reflect.DeepEqual(batchStatus, singleStatus) {
		t.Fatalf("parallel vs single-cpu InsertBatch status mismatch:\nparallel=%+v\nsingle  =%+v", batchStatus, singleStatus)
	}

	queries := []TextSearchOptions{
		{IndexName: "lexical", Query: "validate posting blocks", TopK: 20},
		{IndexName: "lexical", Query: "ablations running skies", TopK: 20},
		{IndexName: "lexical", Query: "http request v2", TopK: 20},
		{IndexName: "lexical", Phrase: &TextSearchPhraseQuery{Query: "exact phrase target posting block compression"}, TopK: 30},
		{IndexName: "lexical", Phrase: &TextSearchPhraseQuery{Query: "laser ablations"}, TopK: 30},
	}
	for _, q := range queries {
		label := q.Query
		if label == "" && q.Phrase != nil {
			label = "phrase:" + q.Phrase.Query
		}
		gotBatch, err := batchCol.SearchText(q)
		if err != nil {
			t.Fatalf("batch SearchText(%q): %v", label, err)
		}
		gotSeq, err := seqCol.SearchText(q)
		if err != nil {
			t.Fatalf("seq SearchText(%q): %v", label, err)
		}
		gotSingle, err := singleCol.SearchText(q)
		if err != nil {
			t.Fatalf("single SearchText(%q): %v", label, err)
		}
		if len(gotBatch.Results) == 0 {
			t.Fatalf("query %q returned 0 results", label)
		}
		assertTextSearchResultsEqual(t, "parallel-vs-seq:"+label, gotBatch.Results, gotSeq.Results)
		assertTextSearchResultsEqual(t, "parallel-vs-single:"+label, gotBatch.Results, gotSingle.Results)
	}

	// 4. Verify error propagation when a batch >= 64 contains invalid JSON.
	badDocs := make([][]byte, len(docs))
	copy(badDocs, docs)
	badDocs[70] = []byte(`{"title":"broken",`)
	errDB, errMgr, errCol := openTextV2ParallelTestCollection(t, "docs_err")
	defer func() { _ = errMgr.Close(); _ = errDB.Close() }()
	if _, err := errCol.InsertBatch(ids, badDocs); err == nil {
		t.Fatalf("expected error for malformed JSON in parallel batch")
	}
}

func BenchmarkTextV2InsertBatchParallelAnalysis(b *testing.B) {
	const docCount = 1000
	ids, docs := buildTextV2ParallelBenchDocs(docCount)
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		b.StopTimer()
		db, mgr, col := openTextV2ParallelTestCollection(b, "bench_docs")
		b.StartTimer()

		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.StopTimer()
			_ = mgr.Close()
			_ = db.Close()
			b.Fatalf("InsertBatch: %v", err)
		}

		b.StopTimer()
		_ = mgr.Close()
		_ = db.Close()
	}
}
