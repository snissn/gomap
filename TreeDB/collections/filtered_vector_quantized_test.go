package collections

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"testing"
)

func TestVectorIndexSearcherFilteredQuantizedRerank(t *testing.T) {
	ctx := context.Background()
	const (
		totalRows = 600
		dims      = 32
		topK      = 10
	)
	rng := rand.New(rand.NewSource(4242))
	vecs := make([][]float32, totalRows)
	ids := make([][]byte, totalRows)
	docs := make([][]byte, totalRows)
	for i := 0; i < totalRows; i++ {
		v := make([]float32, dims)
		var norm2 float64
		for d := 0; d < dims; d++ {
			val := float32(rng.NormFloat64())
			v[d] = val
			norm2 += float64(val) * float64(val)
		}
		inv := float32(1.0 / math.Sqrt(norm2))
		for d := 0; d < dims; d++ {
			v[d] *= inv
		}
		vecs[i] = v
		ids[i] = []byte(fmt.Sprintf("doc-%05d", i))
		docs[i] = encodeFilteredVectorTestDoc(t, DocumentFormatJSON, string(ids[i]), fmt.Sprintf("b%d", i%10), i, "body", v)
	}

	def := VectorIndexDefinition{
		Name:           "emb_idx",
		Field:          "embedding",
		Dimensions:     dims,
		Metric:         VectorMetricCosine,
		M:              16,
		EfConstruction: 100,
		EfSearch:       64,
		Encoding:       VectorIndexEncodingFloat32,
		Strategy:       VectorIndexStrategyColumnGraph,
		QuantizedIndexes: []QuantizedVectorIndexDefinition{
			{Name: "scalar_u8", Codec: QuantizedVectorCodecScalarU8, Version: 1},
			{Name: "rabitq_1bit", Codec: "rabitq_1bit", Version: 1},
		},
	}
	_, d, col, def := openColumnGraphRebuildTestCollectionWithDefV2A(t, t.TempDir(), def, nil)
	defer func() {
		_ = col.manager.Close()
		_ = d.Close()
	}()
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	searcher, err := col.OpenVectorIndexSearcher(VectorIndexSearcherOptions{IndexName: def.Name})
	if err != nil {
		t.Fatalf("OpenVectorIndexSearcher: %v", err)
	}
	defer func() { _ = searcher.Close() }()

	// Build filters for all 3 routes:
	// 1) ExactBitmap: 20 docs (20/600 = 3.3%)
	// 2) BitmapGatedHNSW: 120 docs (120/600 = 20%)
	// 3) OversampledPostFilter: 300 docs (300/600 = 50%)
	exactFilter, err := searcher.CompileOrdinalFilter(NewSortedDocIDSet(ids[:20]))
	if err != nil {
		t.Fatalf("CompileOrdinalFilter exact: %v", err)
	}
	gatedFilter, err := searcher.CompileOrdinalFilter(NewSortedDocIDSet(ids[:120]))
	if err != nil {
		t.Fatalf("CompileOrdinalFilter gated: %v", err)
	}
	overFilter, err := searcher.CompileOrdinalFilter(NewSortedDocIDSet(ids[:300]))
	if err != nil {
		t.Fatalf("CompileOrdinalFilter over: %v", err)
	}

	prevThresh := filteredVectorExactBitmapThresholdForTest
	filteredVectorExactBitmapThresholdForTest = 25
	t.Cleanup(func() { filteredVectorExactBitmapThresholdForTest = prevThresh })
	queryVec := vecs[7]

	// Fail closed on missing quantized index name
	if _, err := searcher.SearchFiltered(ctx, VectorIndexSearcherSearchOptions{
		Query:                     queryVec,
		TopK:                      topK,
		EfSearch:                  64,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "does_not_exist",
		QuantizedRerankCandidates: 40,
	}, gatedFilter); !errors.Is(err, ErrVectorIndexSearchUnavailable) {
		t.Fatalf("missing quantized index err=%v want ErrVectorIndexSearchUnavailable", err)
	}

	routes := []struct {
		name      string
		filter    *VectorIndexOrdinalFilter
		wantRoute FilteredVectorRoute
		allowed   map[string]struct{}
	}{
		{"ExactBitmap", exactFilter, FilteredVectorRouteExactBitmap, docIDSetMap(ids[:20])},
		{"BitmapGatedHNSW", gatedFilter, FilteredVectorRouteBitmapGatedHNSW, docIDSetMap(ids[:120])},
		{"OversampledPostFilter", overFilter, FilteredVectorRouteOversampledPostFilter, docIDSetMap(ids[:300])},
	}

	for _, qName := range []string{"scalar_u8", "rabitq_1bit"} {
		for _, mode := range []VectorIndexQueryMode{VectorIndexQueryModeQuantizedRerank, VectorIndexQueryModeQuantizedOnly} {
			for _, rt := range routes {
				t.Run(fmt.Sprintf("%s/%s/%s", qName, mode, rt.name), func(t *testing.T) {
					resp, err := searcher.SearchFiltered(ctx, VectorIndexSearcherSearchOptions{
						Query:              queryVec,
						TopK:               topK,
						EfSearch:           64,
						QueryMode:          mode,
						QuantizedIndexName: qName,
						QuantizedRerankCandidates: func() int {
							if mode == VectorIndexQueryModeQuantizedRerank {
								return 48
							}
							return 0
						}(),
					}, rt.filter)
					if err != nil {
						t.Fatalf("SearchFiltered: %v", err)
					}
					if resp.Stats.FilteredRoute != rt.wantRoute {
						t.Fatalf("FilteredRoute=%q want %q", resp.Stats.FilteredRoute, rt.wantRoute)
					}
					if len(resp.Results) != topK {
						t.Fatalf("len(Results)=%d want %d", len(resp.Results), topK)
					}
					for _, r := range resp.Results {
						if _, ok := rt.allowed[string(r.ID)]; !ok {
							t.Fatalf("returned disallowed doc %q", string(r.ID))
						}
					}
					// For QuantizedRerank, verify high recall against Exact SearchFiltered
					if mode == VectorIndexQueryModeQuantizedRerank {
						exactResp, err := searcher.SearchFiltered(ctx, VectorIndexSearcherSearchOptions{
							Query:    queryVec,
							TopK:     topK,
							EfSearch: 64,
						}, rt.filter)
						if err != nil {
							t.Fatalf("exact SearchFiltered: %v", err)
						}
						exactSet := make(map[string]struct{}, len(exactResp.Results))
						for _, r := range exactResp.Results {
							exactSet[string(r.ID)] = struct{}{}
						}
						hits := 0
						for _, r := range resp.Results {
							if _, ok := exactSet[string(r.ID)]; ok {
								hits++
							}
						}
						if hits < 8 {
							t.Fatalf("recall@10=%d/10 too low (want >= 8/10)", hits)
						}
					}
				})
			}
		}
	}
}

func formatFloat32JSON(v []float32) string {
	b := make([]byte, 0, len(v)*10)
	b = append(b, '[')
	for i, f := range v {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, fmt.Sprintf("%.6g", f)...)
	}
	b = append(b, ']')
	return string(b)
}

func docIDSetMap(ids [][]byte) map[string]struct{} {
	m := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		m[string(id)] = struct{}{}
	}
	return m
}

func TestCollectionSearchVectorIndexFilteredQuantized(t *testing.T) {
	ctx := context.Background()
	const (
		totalRows = 400
		dims      = 32
		topK      = 10
	)
	rng := rand.New(rand.NewSource(7337))
	vecs := make([][]float32, totalRows)
	ids := make([][]byte, totalRows)
	docs := make([][]byte, totalRows)
	for i := 0; i < totalRows; i++ {
		v := make([]float32, dims)
		var norm2 float64
		for d := 0; d < dims; d++ {
			val := float32(rng.NormFloat64())
			v[d] = val
			norm2 += float64(val) * float64(val)
		}
		inv := float32(1.0 / math.Sqrt(norm2))
		for d := 0; d < dims; d++ {
			v[d] *= inv
		}
		vecs[i] = v
		ids[i] = []byte(fmt.Sprintf("doc-%05d", i))
		docs[i] = encodeFilteredVectorTestDoc(t, DocumentFormatJSON, string(ids[i]), fmt.Sprintf("b%d", i%5), i, "body", v)
	}
	query := make([]float32, dims)
	copy(query, vecs[0])

	def := VectorIndexDefinition{
		Name:           "emb_idx",
		Field:          "embedding",
		Dimensions:     dims,
		Metric:         VectorMetricCosine,
		M:              16,
		EfConstruction: 100,
		EfSearch:       64,
		Encoding:       VectorIndexEncodingFloat32,
		Strategy:       VectorIndexStrategyColumnGraph,
		QuantizedIndexes: []QuantizedVectorIndexDefinition{
			{Name: "scalar_u8", Codec: QuantizedVectorCodecScalarU8, Version: 1},
			{Name: "rabitq_1bit", Codec: "rabitq_1bit", Version: 1},
		},
	}
	_, d, col, def := openColumnGraphRebuildTestCollectionWithDefV2A(t, t.TempDir(), def, nil)
	defer func() {
		_ = col.manager.Close()
		_ = d.Close()
	}()
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	var gatedIDs, overIDs [][]byte
	for i := range ids {
		if i%5 == 0 {
			gatedIDs = append(gatedIDs, ids[i])
		}
		if i%5 != 0 && i%5 != 1 {
			overIDs = append(overIDs, ids[i])
		}
	}
	gatedSet := NewSortedDocIDSet(gatedIDs)
	overSet := NewSortedDocIDSet(overIDs)

	for _, tc := range []struct {
		name     string
		qIdx     string
		mode     VectorIndexQueryMode
		allowSet SortedDocIDSet
	}{
		{"static_scalar_u8_rerank_gated", "scalar_u8", VectorIndexQueryModeQuantizedRerank, gatedSet},
		{"static_scalar_u8_only_over", "scalar_u8", VectorIndexQueryModeQuantizedOnly, overSet},
		{"static_rabitq_rerank_gated", "rabitq_1bit", VectorIndexQueryModeQuantizedRerank, gatedSet},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rerank := 64
			if tc.mode == VectorIndexQueryModeQuantizedOnly {
				rerank = 0
			}
			resp, err := col.SearchVectorIndexFiltered(ctx, VectorIndexSearchOptions{
				IndexName:                 def.Name,
				Query:                     query,
				TopK:                      topK,
				EfSearch:                  64,
				QueryMode:                 tc.mode,
				QuantizedIndexName:        tc.qIdx,
				QuantizedRerankCandidates: rerank,
				IncludeDocuments:          true,
			}, tc.allowSet)
			if err != nil {
				t.Fatalf("SearchVectorIndexFiltered(%s): %v", tc.name, err)
			}
			if len(resp.Results) != topK {
				t.Fatalf("got %d results want %d", len(resp.Results), topK)
			}
			for _, r := range resp.Results {
				if len(r.Document) == 0 {
					t.Fatalf("expected non-empty document for %q", r.ID)
				}
			}
		})
	}

	// Insert one online delta document so onlineSnap != nil && hasBaseGraph,
	// and verify Collection.SearchVectorIndexFiltered supports quantized modes with online delta.
	deltaID := []byte("doc-99999")
	deltaDoc := encodeFilteredVectorTestDoc(t, DocumentFormatJSON, string(deltaID), "b0", 99999, "delta", query)
	if _, err := col.Insert(deltaID, deltaDoc); err != nil {
		t.Fatalf("Insert delta: %v", err)
	}
	gatedWithDelta := NewSortedDocIDSet(append(append([][]byte(nil), gatedIDs...), deltaID))
	resp, err := col.SearchVectorIndexFiltered(ctx, VectorIndexSearchOptions{
		IndexName:                 def.Name,
		Query:                     query,
		TopK:                      topK,
		EfSearch:                  64,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "scalar_u8",
		QuantizedRerankCandidates: 64,
		IncludeDocuments:          true,
	}, gatedWithDelta)
	if err != nil {
		t.Fatalf("SearchVectorIndexFiltered(online_delta): %v", err)
	}
	if len(resp.Results) != topK {
		t.Fatalf("online_delta got %d results want %d", len(resp.Results), topK)
	}
	if string(resp.Results[0].ID) != string(deltaID) && string(resp.Results[0].ID) != string(ids[0]) {
		t.Fatalf("expected exact-match delta or doc-00000 at rank 0, got %q (score=%.6f)", resp.Results[0].ID, resp.Results[0].Score)
	}
}
