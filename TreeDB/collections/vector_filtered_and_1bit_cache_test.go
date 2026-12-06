package collections

import (
	"context"
	"sync"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/brq"
	"github.com/snissn/gomap/TreeDB/internal/rabitq"
)

func TestOneBitCodecsShareMappedResourceAndScaleConcurrently6541(t *testing.T) {
	t.Parallel()

	const (
		dims = 64
		rows = 160
		topK = 8
	)
	docs, queries := makeMetricParityDataset(dims, rows, false)
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_rabitq", Codec: rabitq.CodecName, Version: rabitq.CodecVersion},
		{Name: "q_rabitq_fs", Codec: QuantizedVectorCodecRaBitQ1BitFastScan, Version: rabitq.CodecVersion},
		{Name: "q_brq", Codec: brq.CodecName, Version: brq.CodecVersion},
	}
	db, col, def := openHalfPrecisionTestCollection6501(t, t.TempDir(), VectorMetricCosine, dims, qDefs, docs, false)
	defer func() { _ = db.Close() }()

	for _, q := range qDefs {
		opts := VectorIndexSearchOptions{
			IndexName:          def.Name,
			Query:              queries[0],
			TopK:               topK,
			EfSearch:           64,
			QueryMode:          VectorIndexQueryModeQuantizedOnly,
			QuantizedIndexName: q.Name,
		}
		prepared, _, _, err := col.acquireCollectionVectorIndexPreparedSearch(opts)
		if err != nil {
			t.Fatalf("acquireCollectionVectorIndexPreparedSearch(%s): %v", q.Name, err)
		}
		if !prepared.hasSharedQuantizedAsset(q.Name) {
			t.Fatalf("codec=%s (%s): expected hasSharedQuantizedAsset=true", q.Codec, q.Name)
		}

		var wg sync.WaitGroup
		errCh := make(chan error, 8*4)
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				var buf VectorIndexSearchBuffer
				for iter := 0; iter < 4; iter++ {
					mode := VectorIndexQueryModeQuantizedOnly
					rerank := 0
					if iter%2 == 1 {
						mode = VectorIndexQueryModeQuantizedRerank
						rerank = 24
					}
					resp, sErr := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
						IndexName:                 def.Name,
						Query:                     queries[(worker+iter)%len(queries)],
						TopK:                      topK,
						EfSearch:                  64,
						QueryMode:                 mode,
						QuantizedIndexName:        q.Name,
						QuantizedRerankCandidates: rerank,
					}, &buf)
					if sErr != nil {
						errCh <- sErr
						return
					}
					if len(resp.Results) != topK {
						t.Errorf("codec=%s mode=%s len=%d want %d", q.Codec, mode, len(resp.Results), topK)
					}
				}
			}(g)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("concurrent search codec=%s: %v", q.Codec, err)
		}
	}
}

func TestSearchVectorIndexFilteredReusesPreparedCacheAndConcurrentRace6540(t *testing.T) {
	t.Parallel()

	const (
		dims = 64
		rows = 160
		topK = 8
	)
	docs, queries := makeMetricParityDataset(dims, rows, false)
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_fp16", Codec: QuantizedVectorCodecFloat16, Version: 1},
		{Name: "q_fp8", Codec: QuantizedVectorCodecFP8E4M3, Version: 1},
		{Name: "q_u8", Codec: QuantizedVectorCodecScalarU8, Version: 1},
		{Name: "q_sq4", Codec: QuantizedVectorCodecSQ4, Version: 1},
		{Name: "q_rabitq", Codec: rabitq.CodecName, Version: rabitq.CodecVersion},
		{Name: "q_rabitq_fs", Codec: QuantizedVectorCodecRaBitQ1BitFastScan, Version: rabitq.CodecVersion},
		{Name: "q_brq", Codec: brq.CodecName, Version: brq.CodecVersion},
	}
	db, col, def := openHalfPrecisionTestCollection6501(t, t.TempDir(), VectorMetricCosine, dims, qDefs, docs, false)
	defer func() { _ = db.Close() }()

	allowed := make([][]byte, 0, 48)
	allowedSet := make(map[string]struct{}, 48)
	for i := 0; i < 48; i++ {
		allowed = append(allowed, []byte(docs[i].id))
		allowedSet[docs[i].id] = struct{}{}
	}
	allowSet := NewSortedDocIDSet(allowed)

	// 1. Verify exact + every quantized codec hits the cached prepared search on repeat calls.
	type checkCase struct {
		mode   VectorIndexQueryMode
		qName  string
		rerank int
	}
	cases := []checkCase{{mode: VectorIndexQueryModeExact}}
	for _, q := range qDefs {
		cases = append(cases,
			checkCase{mode: VectorIndexQueryModeQuantizedOnly, qName: q.Name},
			checkCase{mode: VectorIndexQueryModeQuantizedRerank, qName: q.Name, rerank: 24},
		)
	}
	for _, tc := range cases {
		opts := VectorIndexSearchOptions{
			IndexName:                 def.Name,
			Query:                     queries[0],
			TopK:                      topK,
			EfSearch:                  64,
			QueryMode:                 tc.mode,
			QuantizedIndexName:        tc.qName,
			QuantizedRerankCandidates: tc.rerank,
			IncludeDocuments:          true,
		}
		first, err := col.SearchVectorIndexFiltered(context.Background(), opts, allowSet)
		if err != nil {
			t.Fatalf("first filtered search mode=%s q=%s: %v", tc.mode, tc.qName, err)
		}
		second, err := col.SearchVectorIndexFiltered(context.Background(), opts, allowSet)
		if err != nil {
			t.Fatalf("second filtered search mode=%s q=%s: %v", tc.mode, tc.qName, err)
		}
		if len(first.Results) != topK || len(second.Results) != topK {
			t.Fatalf("mode=%s q=%s len=(%d,%d) want %d", tc.mode, tc.qName, len(first.Results), len(second.Results), topK)
		}
		if tc.mode != VectorIndexQueryModeExact && second.Stats.HNSWSearchPackCacheHits == 0 {
			t.Fatalf("mode=%s q=%s expected HNSWSearchPackCacheHits > 0 on second filtered call, got stats=%+v", tc.mode, tc.qName, second.Stats)
		}
		for i, r := range second.Results {
			if _, ok := allowedSet[string(r.ID)]; !ok {
				t.Fatalf("mode=%s q=%s returned disallowed id %q", tc.mode, tc.qName, string(r.ID))
			}
			if len(r.Document) == 0 {
				t.Fatalf("mode=%s q=%s result[%d] missing included document", tc.mode, tc.qName, i)
			}
		}
	}

	// 2. Concurrent -race stress across all modes & codecs.
	var wg sync.WaitGroup
	errCh := make(chan error, 8*len(cases))
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for idx, tc := range cases {
				opts := VectorIndexSearchOptions{
					IndexName:                 def.Name,
					Query:                     queries[(worker+idx)%len(queries)],
					TopK:                      topK,
					EfSearch:                  64,
					QueryMode:                 tc.mode,
					QuantizedIndexName:        tc.qName,
					QuantizedRerankCandidates: tc.rerank,
					IncludeDocuments:          worker%2 == 0,
				}
				resp, err := col.SearchVectorIndexFiltered(context.Background(), opts, allowSet)
				if err != nil {
					errCh <- err
					return
				}
				if len(resp.Results) != topK {
					t.Errorf("concurrent filtered mode=%s q=%s len=%d want %d", tc.mode, tc.qName, len(resp.Results), topK)
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent filtered search: %v", err)
	}
}
