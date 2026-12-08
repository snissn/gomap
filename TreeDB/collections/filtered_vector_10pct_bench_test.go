package collections

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"os"
	"slices"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func makeClusteredUnitVectorsFlat(n, dims, numClusters int, seed int64) ([][]byte, []float32) {
	rng := rand.New(rand.NewSource(seed))
	centroids := make([]float32, numClusters*dims)
	for c := 0; c < numClusters; c++ {
		off := c * dims
		var norm2 float64
		for d := 0; d < dims; d++ {
			v := float32(rng.NormFloat64())
			centroids[off+d] = v
			norm2 += float64(v) * float64(v)
		}
		inv := float32(1.0 / math.Sqrt(norm2))
		for d := 0; d < dims; d++ {
			centroids[off+d] *= inv
		}
	}

	ids := make([][]byte, n)
	flat := make([]float32, n*dims)
	// Scale per-coordinate Gaussian noise by 1/sqrt(dims) so noise vector norm
	// stays proportional to the unit centroid norm across 128D..768D, matching
	// realistic clustered embedding distributions (e.g. Cohere Wikipedia 768D).
	noiseScale := float32(0.85 / math.Sqrt(float64(dims)))
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("doc-%07d", i))
		cOff := (i % numClusters) * dims
		off := i * dims
		var norm2 float64
		for d := 0; d < dims; d++ {
			v := centroids[cOff+d] + noiseScale*float32(rng.NormFloat64())
			flat[off+d] = v
			norm2 += float64(v) * float64(v)
		}
		inv := float32(1.0 / math.Sqrt(norm2))
		for d := 0; d < dims; d++ {
			flat[off+d] *= inv
		}
	}
	return ids, flat
}

func makeClusteredQueries(numQueries, dims, numClusters int, centroids []float32, seed int64) [][]float32 {
	rng := rand.New(rand.NewSource(seed))
	queries := make([][]float32, numQueries)
	const noiseScale = 0.45
	for q := 0; q < numQueries; q++ {
		vec := make([]float32, dims)
		cOff := (q % numClusters) * dims
		var norm2 float64
		for d := 0; d < dims; d++ {
			v := centroids[cOff+d] + noiseScale*float32(rng.NormFloat64())
			vec[d] = v
			norm2 += float64(v) * float64(v)
		}
		inv := float32(1.0 / math.Sqrt(norm2))
		for d := 0; d < dims; d++ {
			vec[d] *= inv
		}
		queries[q] = vec
	}
	return queries
}

func exactTopKFilteredIDs(flat []float32, ids [][]byte, allowIdx []int, query []float32, dims, topK int) map[string]struct{} {
	type scored struct {
		idx   int
		score float32
	}
	best := make([]scored, 0, topK+1)
	for _, idx := range allowIdx {
		off := idx * dims
		var dot float32
		vec := flat[off : off+dims]
		for d := 0; d < dims; d++ {
			dot += vec[d] * query[d]
		}
		if len(best) < topK || dot > best[len(best)-1].score {
			best = append(best, scored{idx: idx, score: dot})
			for j := len(best) - 1; j > 0 && best[j].score > best[j-1].score; j-- {
				best[j], best[j-1] = best[j-1], best[j]
			}
			if len(best) > topK {
				best = best[:topK]
			}
		}
	}
	out := make(map[string]struct{}, len(best))
	for _, s := range best {
		out[string(ids[s.idx])] = struct{}{}
	}
	return out
}

func openFiltered10PctCollection(tb testing.TB, dims, efSearch int) (*backenddb.DB, *Collection, VectorIndexDefinition) {
	tb.Helper()
	dir := tb.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures:  []string{backenddb.RequiredFeatureCommandWALV1},
		DurabilityProfile: backenddb.ProfileCommandWALDurable,
	}); err != nil {
		tb.Fatalf("SaveFormatConfig: %v", err)
	}
	d := openTypedBulkVectorTestDB(tb, dir)
	def, err := normalizeVectorIndexDefinition(VectorIndexDefinition{
		Name:           "emb_idx",
		Field:          "embedding",
		Dimensions:     dims,
		Metric:         VectorMetricCosine,
		M:              16,
		EfConstruction: 100,
		EfSearch:       efSearch,
		Encoding:       VectorIndexEncodingFloat32,
		Strategy:       VectorIndexStrategyColumnGraph,
		QuantizedIndexes: []QuantizedVectorIndexDefinition{
			{
				Name:    "q_scalar_u8_alpha",
				Codec:   QuantizedVectorCodecScalarU8,
				Version: 1,
				ScalarU8Calibration: &ScalarU8CalibrationConfig{
					Mode:     ScalarU8CalibrationModePerGranuleAlpha,
					Grouping: ScalarU8CalibrationGroupingStorageLayoutGranule,
					AlphaPolicy: ScalarU8AlphaPolicy{
						Name: ScalarU8AlphaPolicyMaxAbs,
					},
				},
			},
			{
				Name:    "q_sq4",
				Codec:   QuantizedVectorCodecSQ4,
				Version: 1,
			},
			{
				Name:    "q_float16",
				Codec:   QuantizedVectorCodecFloat16,
				Version: 1,
			},
		},
	})
	if err != nil {
		_ = d.Close()
		tb.Fatalf("normalizeVectorIndexDefinition: %v", err)
	}
	meta := typedBulkVectorCollectionMeta("docs", dims, def)
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&meta); err != nil {
		_ = d.Close()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		_ = d.Close()
		tb.Fatalf("OpenCollection: %v", err)
	}
	tb.Cleanup(func() {
		_ = d.Close()
	})
	return d, col, def
}

func TestFilteredANN10PctRecallAndParity(t *testing.T) {
	const (
		n           = 6000
		dims        = 128
		numClusters = 32
		topK        = 10
		efSearch    = 128
		numQueries  = 25
	)
	_, col, def := openFiltered10PctCollection(t, dims, efSearch)
	ids, flat := makeClusteredUnitVectorsFlat(n, dims, numClusters, 10101)
	if _, _, err := col.BulkInsertFloat32Vectors(ids, "embedding", flat, dims, TypedBulkInsertOptions{
		BatchSize: 1024,
	}); err != nil {
		t.Fatalf("BulkInsertFloat32Vectors: %v", err)
	}
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	// Override exact bitmap threshold so M=600 (10%) exercises BitmapGatedHNSW
	// while M=60 (1%) exercises ExactBitmap.
	prevThresh := filteredVectorExactBitmapThresholdForTest
	filteredVectorExactBitmapThresholdForTest = 100
	t.Cleanup(func() { filteredVectorExactBitmapThresholdForTest = prevThresh })

	// 10% uncorrelated filter (every 10th doc)
	allow10Idx := make([]int, 0, n/10)
	allow10IDs := make([][]byte, 0, n/10)
	allow10SetMap := make(map[string]struct{}, n/10)
	for i := 0; i < n; i += 10 {
		allow10Idx = append(allow10Idx, i)
		allow10IDs = append(allow10IDs, ids[i])
		allow10SetMap[string(ids[i])] = struct{}{}
	}
	prep10, err := col.PrepareVectorOrdinalFilter(def.Name, NewSortedDocIDSet(allow10IDs))
	if err != nil {
		t.Fatalf("PrepareVectorOrdinalFilter 10%%: %v", err)
	}

	// 10% correlated/clustered filter (first 3 clusters out of 32 = ~9.4%)
	allowClustIdx := make([]int, 0, n/10)
	allowClustIDs := make([][]byte, 0, n/10)
	allowClustMap := make(map[string]struct{}, n/10)
	for i := 0; i < n; i++ {
		if i%numClusters < 3 {
			allowClustIdx = append(allowClustIdx, i)
			allowClustIDs = append(allowClustIDs, ids[i])
			allowClustMap[string(ids[i])] = struct{}{}
		}
	}
	prepClust, err := col.PrepareVectorOrdinalFilter(def.Name, NewSortedDocIDSet(allowClustIDs))
	if err != nil {
		t.Fatalf("PrepareVectorOrdinalFilter clustered: %v", err)
	}

	// 1% filter (ExactBitmap parity)
	allow1Idx := make([]int, 0, n/100)
	allow1IDs := make([][]byte, 0, n/100)
	for i := 0; i < n; i += 100 {
		allow1Idx = append(allow1Idx, i)
		allow1IDs = append(allow1IDs, ids[i])
	}
	prep1, err := col.PrepareVectorOrdinalFilter(def.Name, NewSortedDocIDSet(allow1IDs))
	if err != nil {
		t.Fatalf("PrepareVectorOrdinalFilter 1%%: %v", err)
	}

	// Generate query vectors near existing vectors.
	rng := rand.New(rand.NewSource(20202))
	queryNoise := float32(0.35 / math.Sqrt(float64(dims)))
	queries := make([][]float32, numQueries)
	for q := 0; q < numQueries; q++ {
		baseIdx := (q * 211) % n
		vec := make([]float32, dims)
		var norm2 float64
		for d := 0; d < dims; d++ {
			v := flat[baseIdx*dims+d] + queryNoise*float32(rng.NormFloat64())
			vec[d] = v
			norm2 += float64(v) * float64(v)
		}
		inv := float32(1.0 / math.Sqrt(norm2))
		for d := 0; d < dims; d++ {
			vec[d] *= inv
		}
		queries[q] = vec
	}

	gt10 := make([]map[string]struct{}, numQueries)
	gtClust := make([]map[string]struct{}, numQueries)
	gt1 := make([]map[string]struct{}, numQueries)
	for q := 0; q < numQueries; q++ {
		gt10[q] = exactTopKFilteredIDs(flat, ids, allow10Idx, queries[q], dims, topK)
		gtClust[q] = exactTopKFilteredIDs(flat, ids, allowClustIdx, queries[q], dims, topK)
		gt1[q] = exactTopKFilteredIDs(flat, ids, allow1Idx, queries[q], dims, topK)
	}

	codecs := []struct {
		name      string
		mode      VectorIndexQueryMode
		qName     string
		rerank    int
		minRecall float64
	}{
		{"fp32", VectorIndexQueryModeExact, "", 0, 0.98},
		{"scalar_u8_alpha", VectorIndexQueryModeQuantizedRerank, "q_scalar_u8_alpha", 64, 0.98},
		{"sq4", VectorIndexQueryModeQuantizedRerank, "q_sq4", 64, 0.96},
		{"float16", VectorIndexQueryModeQuantizedRerank, "q_float16", 64, 0.98},
	}

	ctx := context.Background()
	for _, tc := range codecs {
		t.Run(tc.name, func(t *testing.T) {
			// 10% uncorrelated
			var hits10 int
			for q := 0; q < numQueries; q++ {
				resp, err := col.SearchVectorIndexWithOrdinalFilter(ctx, VectorIndexSearchOptions{
					IndexName:                 def.Name,
					Query:                     queries[q],
					TopK:                      topK,
					EfSearch:                  efSearch,
					QueryMode:                 tc.mode,
					QuantizedIndexName:        tc.qName,
					QuantizedRerankCandidates: tc.rerank,
				}, prep10)
				if err != nil {
					t.Fatalf("10%% search q=%d: %v", q, err)
				}
				if resp.Stats.FilteredRoute != FilteredVectorRouteBitmapGatedHNSW {
					t.Fatalf("10%% route=%q want %q", resp.Stats.FilteredRoute, FilteredVectorRouteBitmapGatedHNSW)
				}
				if len(resp.Results) != topK {
					t.Fatalf("10%% got %d results want %d", len(resp.Results), topK)
				}
				for _, r := range resp.Results {
					if _, ok := allow10SetMap[string(r.ID)]; !ok {
						t.Fatalf("10%% returned disallowed ID %q", r.ID)
					}
					if _, ok := gt10[q][string(r.ID)]; ok {
						hits10++
					}
				}
			}
			recall10 := float64(hits10) / float64(numQueries*topK)
			t.Logf("%s 10%% uncorrelated recall@10=%.4f", tc.name, recall10)
			if recall10 < tc.minRecall {
				t.Fatalf("%s 10%% recall@10=%.4f < %.4f", tc.name, recall10, tc.minRecall)
			}

			// 10% correlated/clustered
			var hitsClust int
			for q := 0; q < numQueries; q++ {
				resp, err := col.SearchVectorIndexWithOrdinalFilter(ctx, VectorIndexSearchOptions{
					IndexName:                 def.Name,
					Query:                     queries[q],
					TopK:                      topK,
					EfSearch:                  efSearch,
					QueryMode:                 tc.mode,
					QuantizedIndexName:        tc.qName,
					QuantizedRerankCandidates: tc.rerank,
				}, prepClust)
				if err != nil {
					t.Fatalf("clustered search q=%d: %v", q, err)
				}
				if len(resp.Results) != topK {
					t.Fatalf("clustered got %d results want %d", len(resp.Results), topK)
				}
				for _, r := range resp.Results {
					if _, ok := allowClustMap[string(r.ID)]; !ok {
						t.Fatalf("clustered returned disallowed ID %q", r.ID)
					}
					if _, ok := gtClust[q][string(r.ID)]; ok {
						hitsClust++
					}
				}
			}
			recallClust := float64(hitsClust) / float64(numQueries*topK)
			t.Logf("%s 10%% clustered recall@10=%.4f", tc.name, recallClust)
			if recallClust < tc.minRecall-0.02 {
				t.Fatalf("%s clustered recall@10=%.4f < %.4f", tc.name, recallClust, tc.minRecall-0.02)
			}

			// 1% ExactBitmap parity
			var hits1 int
			for q := 0; q < numQueries; q++ {
				resp, err := col.SearchVectorIndexWithOrdinalFilter(ctx, VectorIndexSearchOptions{
					IndexName:                 def.Name,
					Query:                     queries[q],
					TopK:                      topK,
					EfSearch:                  efSearch,
					QueryMode:                 tc.mode,
					QuantizedIndexName:        tc.qName,
					QuantizedRerankCandidates: tc.rerank,
				}, prep1)
				if err != nil {
					t.Fatalf("1%% search q=%d: %v", q, err)
				}
				if resp.Stats.FilteredRoute != FilteredVectorRouteExactBitmap {
					t.Fatalf("1%% route=%q want %q", resp.Stats.FilteredRoute, FilteredVectorRouteExactBitmap)
				}
				for _, r := range resp.Results {
					if _, ok := gt1[q][string(r.ID)]; ok {
						hits1++
					}
				}
			}
			recall1 := float64(hits1) / float64(numQueries*topK)
			t.Logf("%s 1%% ExactBitmap recall@10=%.4f", tc.name, recall1)
			if recall1 < 0.98 {
				t.Fatalf("%s 1%% recall@10=%.4f < 0.98", tc.name, recall1)
			}
		})
	}

	// Concurrent -race safety across all codecs simultaneously.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		tc := codecs[g%len(codecs)]
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 15; i++ {
				q := queries[(worker*7+i)%len(queries)]
				resp, err := col.SearchVectorIndexWithOrdinalFilter(ctx, VectorIndexSearchOptions{
					IndexName:                 def.Name,
					Query:                     q,
					TopK:                      topK,
					EfSearch:                  efSearch,
					QueryMode:                 tc.mode,
					QuantizedIndexName:        tc.qName,
					QuantizedRerankCandidates: tc.rerank,
				}, prep10)
				if err != nil {
					t.Errorf("concurrent %s err: %v", tc.name, err)
					return
				}
				if len(resp.Results) != topK {
					t.Errorf("concurrent %s len=%d want %d", tc.name, len(resp.Results), topK)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func BenchmarkFilteredANN10Pct768D(b *testing.B) {
	n := 120000
	if raw := os.Getenv("TREEDB_BENCH_10PCT_N"); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil && parsed > 0 {
			n = parsed
		}
	}
	const (
		dims        = 768
		numClusters = 64
		topK        = 10
		efSearch    = 128
		numQueries  = 64
	)
	_, col, def := openFiltered10PctCollection(b, dims, efSearch)
	ids, flat := makeClusteredUnitVectorsFlat(n, dims, numClusters, 76810)
	if _, _, err := col.BulkInsertFloat32Vectors(ids, "embedding", flat, dims, TypedBulkInsertOptions{
		BatchSize: 4096,
	}); err != nil {
		b.Fatalf("BulkInsertFloat32Vectors: %v", err)
	}
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		b.Fatalf("RebuildVectorIndex: %v", err)
	}

	allowIdx := make([]int, 0, n/10)
	allowIDs := make([][]byte, 0, n/10)
	for i := 0; i < n; i += 10 {
		allowIdx = append(allowIdx, i)
		allowIDs = append(allowIDs, ids[i])
	}
	prep, err := col.PrepareVectorOrdinalFilter(def.Name, NewSortedDocIDSet(allowIDs))
	if err != nil {
		b.Fatalf("PrepareVectorOrdinalFilter: %v", err)
	}

	rng := rand.New(rand.NewSource(99911))
	queryNoise := float32(0.45 / math.Sqrt(float64(dims)))
	queries := make([][]float32, numQueries)
	gt := make([]map[string]struct{}, numQueries)
	for q := 0; q < numQueries; q++ {
		baseIdx := (q * 1877) % n
		vec := make([]float32, dims)
		var norm2 float64
		for d := 0; d < dims; d++ {
			v := flat[baseIdx*dims+d] + queryNoise*float32(rng.NormFloat64())
			vec[d] = v
			norm2 += float64(v) * float64(v)
		}
		inv := float32(1.0 / math.Sqrt(norm2))
		for d := 0; d < dims; d++ {
			vec[d] *= inv
		}
		queries[q] = vec
		gt[q] = exactTopKFilteredIDs(flat, ids, allowIdx, vec, dims, topK)
	}

	codecs := []struct {
		name   string
		mode   VectorIndexQueryMode
		qName  string
		rerank int
	}{
		{"fp32", VectorIndexQueryModeExact, "", 0},
		{"scalar_u8_alpha", VectorIndexQueryModeQuantizedRerank, "q_scalar_u8_alpha", 64},
		{"sq4", VectorIndexQueryModeQuantizedRerank, "q_sq4", 64},
		{"float16", VectorIndexQueryModeQuantizedRerank, "q_float16", 64},
	}

	ctx := context.Background()
	for _, tc := range codecs {
		// Measure recall + distance evals + 1T p50 on the 64 queries.
		var totalHits int
		var totalCandidates uint64
		var route FilteredVectorRoute
		latencies := make([]time.Duration, numQueries)
		for q := 0; q < numQueries; q++ {
			t0 := time.Now()
			resp, err := col.SearchVectorIndexWithOrdinalFilter(ctx, VectorIndexSearchOptions{
				IndexName:                 def.Name,
				Query:                     queries[q],
				TopK:                      topK,
				EfSearch:                  efSearch,
				QueryMode:                 tc.mode,
				QuantizedIndexName:        tc.qName,
				QuantizedRerankCandidates: tc.rerank,
			}, prep)
			latencies[q] = time.Since(t0)
			if err != nil {
				b.Fatalf("%s warmup q=%d: %v", tc.name, q, err)
			}
			route = resp.Stats.FilteredRoute
			totalCandidates += resp.Stats.Candidates
			for _, r := range resp.Results {
				if _, ok := gt[q][string(r.ID)]; ok {
					totalHits++
				}
			}
		}
		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
		p50 := latencies[len(latencies)/2]
		recall := float64(totalHits) / float64(numQueries*topK)
		avgCands := float64(totalCandidates) / float64(numQueries)
		b.Logf("[%s N=%d M=%d route=%s] recall@10=%.4f avg_cands=%.0f 1T_p50=%.3fms",
			tc.name, n, len(allowIDs), route, recall, avgCands, float64(p50.Microseconds())/1000.0)

		b.Run(tc.name+"/1T", func(b *testing.B) {
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				resp, err := col.SearchVectorIndexWithOrdinalFilter(ctx, VectorIndexSearchOptions{
					IndexName:                 def.Name,
					Query:                     queries[i%numQueries],
					TopK:                      topK,
					EfSearch:                  efSearch,
					QueryMode:                 tc.mode,
					QuantizedIndexName:        tc.qName,
					QuantizedRerankCandidates: tc.rerank,
				}, prep)
				if err != nil {
					b.Fatal(err)
				}
				if len(resp.Results) == 0 {
					b.Fatal("empty results")
				}
			}
			b.ReportMetric(recall, "recall@10")
			b.ReportMetric(avgCands, "cands/op")
		})

		b.Run(tc.name+"/8T", func(b *testing.B) {
			var idx atomic.Uint64
			b.ResetTimer()
			start := time.Now()
			var wg sync.WaitGroup
			perWorker := (b.N + 7) / 8
			for w := 0; w < 8; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < perWorker; i++ {
						cur := int(idx.Add(1) - 1)
						if cur >= b.N {
							return
						}
						resp, err := col.SearchVectorIndexWithOrdinalFilter(ctx, VectorIndexSearchOptions{
							IndexName:                 def.Name,
							Query:                     queries[cur%numQueries],
							TopK:                      topK,
							EfSearch:                  efSearch,
							QueryMode:                 tc.mode,
							QuantizedIndexName:        tc.qName,
							QuantizedRerankCandidates: tc.rerank,
						}, prep)
						if err != nil {
							b.Error(err)
							return
						}
						if len(resp.Results) == 0 {
							b.Error("empty results")
							return
						}
					}
				}()
			}
			wg.Wait()
			elapsed := time.Since(start)
			if elapsed > 0 {
				b.ReportMetric(float64(b.N)/elapsed.Seconds(), "qps_8T")
			}
			b.ReportMetric(recall, "recall@10")
			b.ReportMetric(avgCands, "cands/op")
		})
	}
	_ = slices.Clone(allowIdx)
}

type testAcorn1ExactRowIDScorePlane struct {
	view  *columnHNSWSearchPackPreparedView
	query []float32
}

func (p *testAcorn1ExactRowIDScorePlane) kind() columnHNSWPreparedTraversalScorePlaneKind {
	return columnHNSWPreparedTraversalScorePlaneKindExactFP32
}

func (p *testAcorn1ExactRowIDScorePlane) prepareForHNSWPreparedTraversal(v *columnHNSWSearchPackPreparedView, query []float32, opts columnHNSWPreparedTraversalOptions, scratch *columnVectorGraphNativeSearchScratch) error {
	p.view = v
	p.query = append(p.query[:0], query...)
	return nil
}

func (p *testAcorn1ExactRowIDScorePlane) scoreOrdinal(ordinal int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (float64, error) {
	return p.view.scoreOrdinal(p.query, ordinal, 0, scratch, stats)
}

func (p *testAcorn1ExactRowIDScorePlane) scoreOrdinals(ordinals []int, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	if cap(dst) < len(ordinals) {
		dst = make([]float64, len(ordinals))
	} else {
		dst = dst[:len(ordinals)]
	}
	for i, ord := range ordinals {
		s, err := p.scoreOrdinal(ord, scratch, stats)
		if err != nil {
			return nil, err
		}
		dst[i] = s
	}
	return dst, nil
}

func (p *testAcorn1ExactRowIDScorePlane) scoreRowIDsPrevalidated(rowIDs []uint32, dst []float64, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) ([]float64, error) {
	return p.view.scoreRowIDs(p.query, rowIDs, dst, 0, scratch, stats)
}

func (p *testAcorn1ExactRowIDScorePlane) scoreAndPushFrontierVisitedRowIDsPrevalidated(rowIDs []uint32, topK int, scratch *columnVectorGraphNativeSearchScratch, stats *columnVectorGraphNativeSearchStats) (int, error) {
	scores, err := p.scoreRowIDsPrevalidated(rowIDs, scratch.scoreTileScores, scratch, stats)
	if err != nil {
		return 0, err
	}
	for i, rowID := range rowIDs {
		cand := columnVectorGraphSearchCandidate{ordinal: int(rowID), score: scores[i]}
		if scratch.insertTop(topK, cand) {
			scratch.pushFrontierAccounting(cand, stats)
		}
	}
	return len(rowIDs), nil
}

// TestAcorn1DeferredBridgeConnectivityFallback verifies that when an allowed
// 1-hop branch dead-ends while scratch.top is still under-filled, ACORN-1
// recovers connectivity through preserved disallowed 1-hop bridges.
// Graph: 0-1, 0-2, 1-2, 2-3, 3-4; entry=0; allowed={1, 4}; TopK=2, EfSearch=2.
func TestAcorn1DeferredBridgeConnectivityFallback(t *testing.T) {
	pack := &columnHNSWSearchPackPreparedView{
		status:        columnHNSWSearchPackPreparedStatusHeap,
		ephemeralHeap: true,
		Header: columnHNSWSearchPackHeader{
			Version:             columnHNSWSearchPackVersionV5,
			Rows:                5,
			Dimensions:          2,
			VectorStride:        2,
			M:                   4,
			EfSearch:            2,
			Metric:              VectorMetricCosine,
			EntryOrdinal:        0,
			MaxLayer:            0,
			AdjacencyLayerCount: 1,
		},
		Levels: []uint16{0, 0, 0, 0, 0},
		NormalizedVectors: []float32{
			1, 0, // 0 (entry, disallowed)
			0.9, 0.43589, // 1 (allowed)
			0.8, 0.6, // 2 (disallowed bridge)
			0.7, 0.71414, // 3 (disallowed bridge)
			0.6, 0.8, // 4 (allowed, 3 hops from 0 via 2->3->4)
		},
		AdjacencyLayers: []columnHNSWSearchPackPreparedLayer{
			{
				Offsets: []uint64{0, 2, 4, 7, 9, 10},
				Neighbors: []uint32{
					1, 2, // 0 -> 1, 2
					0, 2, // 1 -> 0, 2
					0, 1, 3, // 2 -> 0, 1, 3
					2, 4, // 3 -> 2, 4
					3, // 4 -> 3
				},
			},
		},
	}
	allowBits := buildFilteredOrdinalBitset(5, []uint32{1, 4})
	query := []float32{1, 0}

	checkOrdinals := func(name string, res []columnVectorGraphNativeSearchResult) {
		t.Helper()
		if len(res) != 2 {
			t.Fatalf("%s: got %d results (%+v), want 2 ({1, 4})", name, len(res), res)
		}
		got := []int{res[0].Ordinal, res[1].Ordinal}
		sort.Ints(got)
		if got[0] != 1 || got[1] != 4 {
			t.Fatalf("%s: got ordinals %v, want [1 4]", name, got)
		}
	}

	// 1. FP32 path (V5 stops at empty frontier without linear seed scanning, so
	// finding ordinal 4 proves deferred bridge 2 was preserved and drained).
	var scratchFP32 columnVectorGraphNativeSearchScratch
	resFP32, _, err := pack.searchCosineWithContext(context.Background(), query, columnVectorGraphNativeSearchOptions{
		TopK:                      2,
		EfSearch:                  2,
		AllowedOrdinals:           allowBits,
		HasAllowedOrdinals:        true,
		OmitResultMaterialization: true,
	}, &scratchFP32)
	if err != nil {
		t.Fatalf("fp32 searchCosineWithContext: %v", err)
	}
	checkOrdinals("fp32", resFP32)

	// 2. Prepared score-plane path (quantized codecs).
	var scratchPlane columnVectorGraphNativeSearchScratch
	scratchPlane.allowedOrdinals = allowBits
	scratchPlane.hasAllowedOrdinals = true
	plane := &testAcorn1ExactRowIDScorePlane{}
	resPlane, _, err := pack.searchCosinePreparedScorePlane(query, columnHNSWPreparedTraversalOptions{
		Context:                   context.Background(),
		TopK:                      2,
		EfSearch:                  2,
		OmitResultMaterialization: true,
	}, &scratchPlane, plane)
	if err != nil {
		t.Fatalf("prepared score plane search: %v", err)
	}
	checkOrdinals("prepared_score_plane", resPlane)
}
