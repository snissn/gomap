package collections

import (
	"fmt"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestTextV2StorageStatsPositionValidationUsesPostingTableAndDocMapBlockCache4558(t *testing.T) {
	const documents = 128
	d := openTextV2TestDB(t, t.TempDir(), false)
	defer func() { _ = d.Close() }()
	ids := make([][]byte, documents)
	docs := make([][]byte, documents)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("doc-%03d", i))
		docs[i] = []byte(`{"body":"shared phrase"}`)
	}
	def := TextIndexDefinition{Name: "lexical", Version: TextIndexVersionV2, StorePositions: true, Fields: []TextIndexField{{Field: "body"}}}
	col := createTextSearchCollection2627(t, d, "docs", def, ids, docs)

	withTextCatalog(t, d, "docs", func(snap *backenddb.Snapshot, catalog *collectionCatalog) {
		status, ok, err := readTextV2StatusAtRoot(snap, catalog, collectionTextV2GenerationsRootName("docs", "lexical"))
		if err != nil || !ok {
			t.Fatalf("read status ok=%v err=%v", ok, err)
		}
		postings := newTextV2PositionValidation()
		docMapRoot := collectionTextV2DocMapRootName("docs", "lexical")
		current, err := postings.docMapCurrentAtRoot(snap, catalog, docMapRoot, 1, 1)
		if err != nil || !current || postings.docMap == nil {
			t.Fatalf("first docmap lookup current=%v cache=%v err=%v", current, postings.docMap != nil, err)
		}
		cached := postings.docMap
		current, err = postings.docMapCurrentAtRoot(snap, catalog, docMapRoot, 2, 1)
		if err != nil || !current || postings.docMap != cached {
			t.Fatalf("second docmap lookup current=%v reused=%v err=%v", current, postings.docMap == cached, err)
		}
		allocs := testing.AllocsPerRun(100, func() {
			current, err = postings.docMapCurrentAtRoot(snap, catalog, docMapRoot, 2, 1)
		})
		if err != nil || !current || allocs != 0 {
			t.Fatalf("cached docmap lookup current=%v allocs=%v err=%v", current, allocs, err)
		}
		stats := TextIndexStorageStats{Version: TextIndexVersionV2}
		if err := inspectTextV2Root(snap, catalog, def, collectionTextV2PostingBlocksRootName("docs", "lexical"), textV2RootFamilyPostingBlocks, status, &stats, nil, postings, true); err != nil {
			t.Fatalf("inspect posting root: %v", err)
		}
		if got, want := len(postings.postings), 2; got != want {
			t.Fatalf("posting table terms=%d want %d", got, want)
		}
		if got, want := len(postings.postings["shared"].entries), documents; got != want {
			t.Fatalf("shared posting entries=%d want %d", got, want)
		}
		if got, want := len(postings.postings["phrase"].entries), documents; got != want {
			t.Fatalf("phrase posting entries=%d want %d", got, want)
		}
		positionStats := TextIndexStorageStats{Version: TextIndexVersionV2}
		if err := inspectTextV2Root(snap, catalog, def, collectionTextV2PositionsRootName("docs", "lexical"), textV2RootFamilyPositions, status, &positionStats, nil, postings, true); err != nil {
			t.Fatalf("inspect positions root: %v", err)
		}
		if got, want := positionStats.V2PositionEntries, uint64(2*documents); got != want {
			t.Fatalf("validated positions=%d want %d", got, want)
		}

		var legacyScanned int
		for ordinal := uint64(1); ordinal <= documents; ordinal++ {
			_, found, scanned, err := readTextV2PositionPostingAtRootCounted(snap, catalog, collectionTextV2PostingBlocksRootName("docs", "lexical"), "shared", ordinal, 1, len(def.Fields))
			if err != nil || !found {
				t.Fatalf("legacy posting ordinal=%d found=%v err=%v", ordinal, found, err)
			}
			legacyScanned += scanned
			if _, found, duplicate := postings.lookup("shared", ordinal, 1); !found || duplicate {
				t.Fatalf("posting table missing ordinal=%d", ordinal)
			}
		}
		if legacyScanned < documents*documents {
			t.Fatalf("legacy rescans=%d want at least %d", legacyScanned, documents*documents)
		}

		root := collectionTextV2PostingBlocksRootName("docs", "lexical")
		for _, tc := range []struct {
			name          string
			remaining     int
			ordinal       uint64
			wantFound     bool
			wantScanned   int
			wantTruncated bool
		}{
			{name: "zero", remaining: 0, ordinal: 1, wantScanned: 0, wantTruncated: true},
			{name: "mid_block", remaining: documents - 1, ordinal: 1, wantScanned: documents - 1, wantTruncated: true},
			{name: "exact_block", remaining: documents, ordinal: 1, wantFound: true, wantScanned: documents},
			{name: "missing_after_exact_block", remaining: documents, ordinal: documents + 1, wantScanned: documents},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, found, scanned, truncated, err := readTextV2PositionPostingAtRootCountedBounded(snap, catalog, root, "shared", tc.ordinal, 1, len(def.Fields), tc.remaining)
				if err != nil || found != tc.wantFound || scanned != tc.wantScanned || truncated != tc.wantTruncated {
					t.Fatalf("bounded posting found=%v scanned=%d truncated=%v err=%v want found=%v scanned=%d truncated=%v", found, scanned, truncated, err, tc.wantFound, tc.wantScanned, tc.wantTruncated)
				}
			})
		}

		ctx := &textV2SearchContext{postingBlocksRootName: root, fieldNames: []string{"body"}}
		for _, tc := range []struct {
			name string
			run  func(*TextSearchStats) (bool, error)
		}{
			{
				name: "all_terms",
				run: func(stats *TextSearchStats) (bool, error) {
					_, truncated, err := buildTextV2SearchCandidateForTopTerms(snap, catalog, ctx, []string{"shared"}, 1, 1, []byte("doc-000"), 1, documents, stats)
					return truncated, err
				},
			},
			{
				name: "matching_terms",
				run: func(stats *TextSearchStats) (bool, error) {
					_, truncated, err := buildTextV2SearchCandidateForTopMatchingTerms(snap, catalog, ctx, []string{"shared"}, 1, 1, []byte("doc-000"), 1, documents, stats)
					return truncated, err
				},
			},
		} {
			t.Run("attribution_"+tc.name, func(t *testing.T) {
				stats := &TextSearchStats{TextPostingsScanned: documents - 1, PostingsScanned: documents - 1}
				truncated, err := tc.run(stats)
				if err != nil || !truncated || stats.TextPostingsScanned != documents || stats.PostingsScanned != documents {
					t.Fatalf("attribution truncated=%v stats=%+v err=%v want exact cap=%d", truncated, stats, err, documents)
				}
			})
		}
	})
	if _, err := col.TextIndexStorageStats("lexical"); err != nil {
		t.Fatalf("TextIndexStorageStats: %v", err)
	}
}

func TestTextV2PositionPostingValidationDefersDuplicateFailure4558(t *testing.T) {
	postings := newTextV2PositionValidation()
	entry := textV2PostingBlockEntry{Ordinal: 7, Generation: 3, TermFrequency: 1, FieldFrequencies: []uint32{1}}
	if err := postings.add("shared", entry, 1); err != nil {
		t.Fatalf("first add: %v", err)
	}
	if err := postings.add("shared", entry, 1); err != nil {
		t.Fatalf("duplicate add: %v", err)
	}
	if _, found, duplicate := postings.lookup("shared", entry.Ordinal, entry.Generation); !found || !duplicate {
		t.Fatalf("lookup found=%v duplicate=%v want duplicate entry", found, duplicate)
	}
}

func TestTextV2PositionPostingValidationKeepsDistinctGenerations4564(t *testing.T) {
	postings := newTextV2PositionValidation()
	first := textV2PostingBlockEntry{Ordinal: 7, Generation: 3, TermFrequency: 1, FieldFrequencies: []uint32{1}}
	second := textV2PostingBlockEntry{Ordinal: 7, Generation: 4, TermFrequency: 2, FieldFrequencies: []uint32{2}}
	if err := postings.add("shared", first, 1); err != nil {
		t.Fatalf("first add: %v", err)
	}
	if err := postings.add("shared", second, 1); err != nil {
		t.Fatalf("second generation add: %v", err)
	}
	if err := postings.add("shared", first, 1); err != nil {
		t.Fatalf("duplicate add: %v", err)
	}
	if posting, found, duplicate := postings.lookup("shared", first.Ordinal, first.Generation); !found || !duplicate || posting.fieldFrequency(0) != 1 {
		t.Fatalf("first generation found=%v duplicate=%v frequency=%d", found, duplicate, posting.fieldFrequency(0))
	}
	if posting, found, duplicate := postings.lookup("shared", second.Ordinal, second.Generation); !found || duplicate || posting.fieldFrequency(0) != 2 {
		t.Fatalf("second generation found=%v duplicate=%v frequency=%d", found, duplicate, posting.fieldFrequency(0))
	}
}

func TestTextV2PositionPostingValidationKeepsSingletonTermsInline4565(t *testing.T) {
	postings := newTextV2PositionValidation()
	const terms = 128
	for i := range terms {
		term := fmt.Sprintf("term-%03d", i)
		entry := textV2PostingBlockEntry{Ordinal: uint64(i + 1), Generation: 1, TermFrequency: 1, FieldFrequencies: []uint32{1}}
		if err := postings.add(term, entry, 1); err != nil {
			t.Fatalf("add %q: %v", term, err)
		}
	}
	if got := len(postings.postings); got != terms {
		t.Fatalf("posting terms=%d want %d", got, terms)
	}
	for term, partition := range postings.postings {
		if partition.entries != nil {
			t.Fatalf("singleton term %q allocated inner map", term)
		}
	}
}

func TestTextV2StorageStatsEmptyPositionsKeepsDocMapCacheEmpty4560(t *testing.T) {
	d := openTextV2TestDB(t, t.TempDir(), false)
	defer func() { _ = d.Close() }()
	def := TextIndexDefinition{Name: "lexical", Version: TextIndexVersionV2, StorePositions: true, Fields: []TextIndexField{{Field: "body"}}}
	col := createTextSearchCollection2627(t, d, "docs", def, [][]byte{[]byte("d1"), []byte("d2")}, [][]byte{[]byte(`{"other":"one"}`), []byte(`{"other":"two"}`)})
	withTextCatalog(t, d, "docs", func(snap *backenddb.Snapshot, catalog *collectionCatalog) {
		status, ok, err := readTextV2StatusAtRoot(snap, catalog, collectionTextV2GenerationsRootName("docs", "lexical"))
		if err != nil || !ok {
			t.Fatalf("read status ok=%v err=%v", ok, err)
		}
		validation := newTextV2PositionValidation()
		stats := TextIndexStorageStats{Version: TextIndexVersionV2}
		if err := inspectTextV2Root(snap, catalog, def, collectionTextV2DocMapRootName("docs", "lexical"), textV2RootFamilyDocMap, status, &stats, nil, validation, true); err != nil {
			t.Fatalf("inspect docmap root: %v", err)
		}
		if validation.docMap != nil {
			t.Fatal("docmap cache populated without positions")
		}
		if err := inspectTextV2Root(snap, catalog, def, collectionTextV2PositionsRootName("docs", "lexical"), textV2RootFamilyPositions, status, &stats, nil, validation, true); err != nil {
			t.Fatalf("inspect positions root: %v", err)
		}
		if validation.docMap != nil {
			t.Fatal("docmap cache populated for empty positions root")
		}
	})
	if _, err := col.TextIndexStorageStats("lexical"); err != nil {
		t.Fatalf("TextIndexStorageStats: %v", err)
	}
}

func BenchmarkTextV2StorageStatsPositionValidation4558(b *testing.B) {
	const documents = 1024
	d := openTextV2TestDB(b, b.TempDir(), false)
	defer func() { _ = d.Close() }()
	ids := make([][]byte, documents)
	docs := make([][]byte, documents)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("doc-%04d", i))
		docs[i] = []byte(`{"body":"shared phrase"}`)
	}
	def := TextIndexDefinition{Name: "lexical", Version: TextIndexVersionV2, StorePositions: true, Fields: []TextIndexField{{Field: "body"}}}
	col := createTextSearchCollection2627(b, d, "docs", def, ids, docs)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := col.TextIndexStorageStats("lexical"); err != nil {
			b.Fatalf("TextIndexStorageStats: %v", err)
		}
	}
}

func BenchmarkTextV2StorageStatsPositionValidationHighCardinality4565(b *testing.B) {
	const documents = 1024
	d := openTextV2TestDB(b, b.TempDir(), false)
	defer func() { _ = d.Close() }()
	ids := make([][]byte, documents)
	docs := make([][]byte, documents)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("doc-%04d", i))
		docs[i] = []byte(fmt.Sprintf(`{"body":"term%04d"}`, i))
	}
	def := TextIndexDefinition{Name: "lexical", Version: TextIndexVersionV2, StorePositions: true, Fields: []TextIndexField{{Field: "body"}}}
	col := createTextSearchCollection2627(b, d, "docs", def, ids, docs)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := col.TextIndexStorageStats("lexical"); err != nil {
			b.Fatalf("TextIndexStorageStats: %v", err)
		}
	}
}
