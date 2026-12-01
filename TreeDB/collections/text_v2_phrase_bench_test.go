package collections

import (
	"context"
	"fmt"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func BenchmarkTextV2PhraseSearchMultiTermCode(b *testing.B) {
	dir := b.TempDir()
	d, err := backenddb.Open(backenddb.Options{
		Dir:                      dir,
		DisableBackgroundPrune:   true,
		LeafPageReadCacheEntries: 32768,
	})
	if err != nil {
		b.Fatalf("open db: %v", err)
	}
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "code_chunks",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
		TextIndexes: []TextIndexDefinition{{
			Name:           "lexical",
			Version:        TextIndexVersionV2,
			Analyzer:       TextAnalyzerCode,
			StorePositions: true,
			Fields: []TextIndexField{
				{Field: "title", Weight: 3.0},
				{Field: "heading", Weight: 2.5},
				{Field: "path", Weight: 2.0},
				{Field: "body", Weight: 1.0},
			},
		}},
	}); err != nil {
		b.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("code_chunks")
	if err != nil {
		b.Fatalf("open collection: %v", err)
	}

	const totalDocs = 12000
	const batchSize = 1000
	ids := make([][]byte, 0, batchSize)
	docs := make([][]byte, 0, batchSize)
	for i := 0; i < totalDocs; i++ {
		id := []byte(fmt.Sprintf("doc-%06d", i))
		var body string
		switch {
		case i%400 == 0:
			body = "func Open() { opts.IndexOuterLeavesInValueLog = true; // value log pointer stored in leaf }"
		case i%20 == 0:
			body = "func scanIndex() { index := value + log; leaves := in; outer := pointer }"
		case i%3 == 0:
			body = "func readValue() { value := log.Read(in); index.Update(value) }"
		default:
			body = "func helper() { return in + value }"
		}
		doc := fmt.Sprintf(`{"title":"pkg/file_%d.go","heading":"fn_%d","path":"TreeDB/db/file_%d.go","body":%q}`, i, i, i, body)
		ids = append(ids, id)
		docs = append(docs, []byte(doc))
		if len(ids) == batchSize {
			if _, err := col.InsertBatch(ids, docs); err != nil {
				b.Fatalf("insert batch: %v", err)
			}
			ids = ids[:0]
			docs = docs[:0]
		}
	}
	if _, err := col.MaintainTextIndexes(context.Background(), TextIndexMaintenanceOptions{}); err != nil {
		b.Fatalf("maintain text indexes: %v", err)
	}

	cases := []struct {
		name   string
		phrase string
	}{
		{name: "CamelCase6Terms", phrase: "IndexOuterLeavesInValueLog"},
		{name: "ThreeTermsCommon", phrase: "value log pointer"},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			opts := TextSearchOptions{
				IndexName:          "lexical",
				Phrase:             &TextSearchPhraseQuery{Query: tc.phrase, Slop: 0},
				TopK:               10,
				CandidateLimit:     4096,
				MaxPostingsScanned: 262144,
				IncludeDocuments:   true,
			}
			resp, err := col.SearchText(opts)
			if err != nil {
				b.Fatalf("warmup search: %v", err)
			}
			if len(resp.Results) == 0 {
				b.Fatalf("expected non-empty phrase results for %q", tc.phrase)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				r, err := col.SearchText(opts)
				if err != nil {
					b.Fatalf("search: %v", err)
				}
				if len(r.Results) == 0 {
					b.Fatalf("empty results")
				}
			}
		})
	}
}
