package collections

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/vectorops"
)

func makeHNSWBuild768DFixture(n, queries, dims int, seed uint64) ([][]byte, []float32, [][]float32, [][]float32) {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	ids := make([][]byte, n)
	flat := make([]float32, n*dims)
	vectors := make([][]float32, n)
	// Generate clustered unit-norm vectors so HNSW search exercises realistic
	// neighborhood structure and Recall@10 is well-defined.
	const clusters = 16
	centers := make([]float32, clusters*dims)
	for i := range centers {
		centers[i] = float32(rng.NormFloat64())
	}
	fillNormalized := func(dst []float32, cluster int) {
		cStart := cluster * dims
		var normSq float64
		for d := 0; d < dims; d++ {
			val := centers[cStart+d] + 0.35*float32(rng.NormFloat64())
			dst[d] = val
			normSq += float64(val) * float64(val)
		}
		invNorm := float32(1.0 / math.Sqrt(normSq))
		for d := 0; d < dims; d++ {
			dst[d] *= invNorm
		}
	}
	for row := 0; row < n; row++ {
		ids[row] = []byte(fmt.Sprintf("doc-%06d", row))
		start := row * dims
		v := flat[start : start+dims]
		fillNormalized(v, row%clusters)
		vectors[row] = v
	}
	queryVecs := make([][]float32, queries)
	for q := 0; q < queries; q++ {
		qv := make([]float32, dims)
		fillNormalized(qv, q%clusters)
		queryVecs[q] = qv
	}
	return ids, flat, vectors, queryVecs
}

func buildHNSW768DForTest(tb testing.TB, metric VectorMetric, ids [][]byte, flat []float32, vectors [][]float32, observer *vectorIndexConstructionDecisionObserverV1) *columnGraphHNSWBuilder {
	tb.Helper()
	dims := len(vectors[0])
	idx, err := newColumnGraphHNSWBuilder(columnGraphHNSWBuildOptions{
		Name:           "embedding",
		Field:          "embedding",
		Metric:         metric,
		Encoding:       VectorIndexEncodingFloat32,
		Dimensions:     dims,
		M:              16,
		EfConstruction: 100,
	})
	if err != nil {
		tb.Fatalf("newColumnGraphHNSWBuilder: %v", err)
	}
	idx.nodes = make([]vectorIndexNode, 0, len(ids))
	idx.parallelReciprocalLinks = true
	idx.decisionObserver = observer
	if err := idx.bindFixedConstructionRowsLocked(flat, len(ids)); err != nil {
		tb.Fatalf("bindFixedConstructionRowsLocked: %v", err)
	}
	if err := idx.insertVectorBatchWithContextLocked(context.Background(), ids, vectors); err != nil {
		tb.Fatalf("insertVectorBatchWithContextLocked: %v", err)
	}
	return idx
}

func exactTopKForHNSWBuildTest(vectors [][]float32, query []float32, metric VectorMetric, k int) map[int]struct{} {
	type scored struct {
		id   int
		dist float32
	}
	all := make([]scored, len(vectors))
	for i, v := range vectors {
		var d float32
		switch metric {
		case VectorMetricCosine:
			d = float32(1 - vectorops.DotFloat32AsFloat64(query, v))
		case VectorMetricL2:
			d = float32(vectorops.L2SquaredFloat32(query, v))
		case VectorMetricInnerProduct:
			d = float32(-vectorops.DotFloat32AsFloat64(query, v))
		}
		all[i] = scored{id: i, dist: d}
	}
	slices.SortFunc(all, func(a, b scored) int {
		if a.dist < b.dist {
			return -1
		}
		if a.dist > b.dist {
			return 1
		}
		return a.id - b.id
	})
	if k > len(all) {
		k = len(all)
	}
	top := make(map[int]struct{}, k)
	for i := 0; i < k; i++ {
		top[all[i].id] = struct{}{}
	}
	return top
}

func TestColumnGraphHNSWBuild768DRecallParityAndRace(t *testing.T) {
	const (
		n       = 512
		dims    = 768
		queries = 32
		topK    = 10
		ef      = 64
	)
	ids, flat, vectors, queryVecs := makeHNSWBuild768DFixture(n, queries, dims, 42)

	metrics := []struct {
		name   string
		metric VectorMetric
	}{
		{name: "cosine", metric: VectorMetricCosine},
		{name: "l2", metric: VectorMetricL2},
		{name: "inner_product", metric: VectorMetricInnerProduct},
	}

	for _, tc := range metrics {
		t.Run(tc.name, func(t *testing.T) {
			idx := buildHNSW768DForTest(t, tc.metric, ids, flat, vectors, nil)
			defer idx.close()
			if idx.frozenPrefixBatches == 0 {
				t.Fatalf("expected frozen-prefix parallel construction batches > 0")
			}

			// Verify determinism and observer-on topology parity.
			observer := &vectorIndexConstructionDecisionObserverV1{}
			observed := buildHNSW768DForTest(t, tc.metric, ids, flat, vectors, observer)
			defer observed.close()

			if !reflect.DeepEqual(snapshotVectorIndexTopology4257(idx), snapshotVectorIndexTopology4257(observed)) {
				t.Fatalf("observer-on build changed graph topology for metric=%s", tc.name)
			}
			stats := observer.snapshot()
			for phaseName, phase := range map[string]VectorIndexConstructionDecisionPhaseSnapshot{
				"planning":   stats.Planning,
				"reciprocal": stats.Reciprocal,
			} {
				if phase.UniqueRowPairs+phase.RepeatedRowPairs+phase.RowPairReplacements != phase.DirectExactFP32Rows+phase.IndexedExactFP32Rows {
					t.Fatalf("phase=%s row-pair sketch mismatch: %+v", phaseName, phase)
				}
			}
			if tc.metric == VectorMetricCosine && vectorops.DotFloat32IndexedOptimizedEligible(2, dims) && stats.Planning.IndexedExactFP32Rows == 0 {
				t.Fatalf("expected planning phase to use indexed SIMD scoring for %dD cosine: %+v", dims, stats.Planning)
			}
			if tc.metric == VectorMetricL2 && vectorops.L2SquaredFloat32IndexedOptimizedEligible(2, dims) && stats.Planning.IndexedExactFP32Rows == 0 {
				t.Fatalf("expected planning phase to use indexed SIMD scoring for %dD L2: %+v", dims, stats.Planning)
			}

			// Verify Recall@10 against exact brute-force search.
			var hits int
			scratch := &vectorIndexSearchScratch{}
			for q := 0; q < queries; q++ {
				query := queryVecs[q]
				norm := vectorNormSquared(query)
				var preparedPtr *preparedFloat32CosineQuery
				if tc.metric == VectorMetricCosine {
					prepared, err := prepareFloat32CosineQuery(query, norm)
					if err != nil {
						t.Fatalf("prepareFloat32CosineQuery: %v", err)
					}
					preparedPtr = &prepared
				}
				got := idx.searchCandidatesLocked(query, norm, preparedPtr, ef, scratch)
				if len(got) > topK {
					got = got[:topK]
				}
				truth := exactTopKForHNSWBuildTest(vectors, query, tc.metric, topK)
				for _, cand := range got {
					if _, ok := truth[cand.nodeID]; ok {
						hits++
					}
				}
			}
			recall := float64(hits) / float64(queries*topK)
			if recall < 0.90 {
				t.Fatalf("metric=%s Recall@%d=%.3f < 0.90", tc.name, topK, recall)
			}
		})
	}
}

func BenchmarkHNSWBuild768D(b *testing.B) {
	const (
		n    = 2048
		dims = 768
	)
	ids, flat, vectors, _ := makeHNSWBuild768DFixture(n, 0, dims, 12345)
	metrics := []struct {
		name   string
		metric VectorMetric
	}{
		{name: "cosine", metric: VectorMetricCosine},
		{name: "l2", metric: VectorMetricL2},
		{name: "inner_product", metric: VectorMetricInnerProduct},
	}
	for _, tc := range metrics {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				idx := buildHNSW768DForTest(b, tc.metric, ids, flat, vectors, nil)
				idx.close()
			}
			b.StopTimer()
			b.ReportMetric(float64(n*b.N)/b.Elapsed().Seconds(), "vecs/s")
		})
	}
}
