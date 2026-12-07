package collections

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"testing"
)

func TestColumnGraphHNSWParallelFrozenPrefixL2AndIP(t *testing.T) {
	ctx := context.Background()
	for _, metric := range []VectorMetric{VectorMetricL2, VectorMetricInnerProduct} {
		t.Run(metric.String(), func(t *testing.T) {
			const (
				n   = 256
				dim = 32
			)
			idx, err := newColumnGraphHNSWBuilder(columnGraphHNSWBuildOptions{
				Dimensions:     dim,
				Metric:         metric,
				Encoding:       VectorIndexEncodingFloat32,
				M:              16,
				EfConstruction: 64,
			})
			if err != nil {
				t.Fatalf("newColumnGraphHNSWBuilder: %v", err)
			}
			defer idx.close()
			idx.parallelReciprocalLinks = true
			idx.constructionWorkers = 4

			rng := rand.New(rand.NewSource(6675))
			ids := make([][]byte, n)
			vecs := make([][]float32, n)
			for i := 0; i < n; i++ {
				ids[i] = []byte(fmt.Sprintf("doc-%04d", i))
				v := make([]float32, dim)
				if i != 5 { // Leave row 5 as zero vector to verify L2/IP allow zero-norm in parallel frozen-prefix path.
					for d := 0; d < dim; d++ {
						v[d] = float32(rng.NormFloat64())
					}
				}
				vecs[i] = v
			}

			idx.mu.Lock()
			err = idx.insertBatch(ctx, ids, vecs)
			batches := idx.frozenPrefixBatches
			nodeCount := len(idx.nodes)
			idx.mu.Unlock()
			if err != nil {
				t.Fatalf("insertBatch(%s): %v", metric, err)
			}
			if batches == 0 {
				t.Fatalf("expected frozenPrefixBatches > 0 for metric=%s, got 0", metric)
			}
			if nodeCount != n {
				t.Fatalf("nodeCount=%d want %d", nodeCount, n)
			}
		})
	}
}

func TestColumnGraphHNSWInnerProductClusteredRecall(t *testing.T) {
	ctx := context.Background()
	const (
		n      = 2000
		dim    = 64
		nCats  = 10
		nQuery = 30
		topK   = 10
	)
	rng := rand.New(rand.NewSource(42))
	centers := make([][]float32, nCats)
	for c := 0; c < nCats; c++ {
		v := make([]float32, dim)
		var normSq float64
		for d := 0; d < dim; d++ {
			x := float32(rng.NormFloat64())
			v[d] = x
			normSq += float64(x) * float64(x)
		}
		inv := float32(1.0 / math.Sqrt(normSq))
		for d := 0; d < dim; d++ {
			v[d] *= inv
		}
		centers[c] = v
	}

	ids := make([][]byte, n)
	vecs := make([][]float32, n)
	noise := 0.14 / math.Sqrt(float64(dim)/128.0)
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("%06d", i))
		base := centers[i%nCats]
		v := make([]float32, dim)
		var normSq float64
		for d := 0; d < dim; d++ {
			x := base[d] + float32(rng.NormFloat64()*noise)
			v[d] = x
			normSq += float64(x) * float64(x)
		}
		inv := float32(1.0 / math.Sqrt(normSq))
		for d := 0; d < dim; d++ {
			v[d] *= inv
		}
		vecs[i] = v
	}

	idx, err := newColumnGraphHNSWBuilder(columnGraphHNSWBuildOptions{
		Dimensions:     dim,
		Metric:         VectorMetricInnerProduct,
		Encoding:       VectorIndexEncodingFloat32,
		M:              16,
		EfConstruction: 64,
	})
	if err != nil {
		t.Fatalf("newColumnGraphHNSWBuilder: %v", err)
	}
	defer idx.close()
	idx.parallelReciprocalLinks = true
	idx.constructionWorkers = 4

	idx.mu.Lock()
	if err := idx.insertBatch(ctx, ids, vecs); err != nil {
		idx.mu.Unlock()
		t.Fatalf("insertBatch(ip): %v", err)
	}
	if idx.frozenPrefixBatches == 0 {
		idx.mu.Unlock()
		t.Fatalf("expected frozenPrefixBatches > 0 for IP")
	}

	qRng := rand.New(rand.NewSource(999))
	qNoise := 0.10 / math.Sqrt(float64(dim)/128.0)
	var totalRecall float64
	for q := 0; q < nQuery; q++ {
		base := centers[q%nCats]
		qvec := make([]float32, dim)
		var normSq float64
		for d := 0; d < dim; d++ {
			x := base[d] + float32(qRng.NormFloat64()*qNoise)
			qvec[d] = x
			normSq += float64(x) * float64(x)
		}
		inv := float32(1.0 / math.Sqrt(normSq))
		for d := 0; d < dim; d++ {
			qvec[d] *= inv
		}

		// Brute-force IP ground truth (minimize -dot).
		type scored struct {
			nodeID int
			dist   float64
		}
		all := make([]scored, n)
		for i, v := range vecs {
			var dot float64
			for d := 0; d < dim; d++ {
				dot += float64(qvec[d]) * float64(v[d])
			}
			all[i] = scored{nodeID: i, dist: -dot}
		}
		sort.Slice(all, func(i, j int) bool { return all[i].dist < all[j].dist })
		truth := make(map[int]struct{}, topK)
		for i := 0; i < topK; i++ {
			truth[all[i].nodeID] = struct{}{}
		}

		// HNSW search with efSearch=64.
		entry := idx.entry
		for layer := idx.maxLevel; layer > 0; layer-- {
			entry = idx.greedyNearestAtLayerLocked(qvec, normSq, nil, entry, layer)
		}
		scratch := idx.getSearchScratch()
		cands := idx.searchLayerWithScratchLocked(qvec, normSq, nil, entry, 64, 0, scratch)
		idx.putSearchScratch(scratch)
		idx.sortVectorIndexCandidatesByDistanceLocked(cands)
		if len(cands) > topK {
			cands = cands[:topK]
		}
		hits := 0
		for _, c := range cands {
			if _, ok := truth[c.nodeID]; ok {
				hits++
			}
		}
		totalRecall += float64(hits) / float64(topK)
	}
	idx.mu.Unlock()

	avgRecall := totalRecall / float64(nQuery)
	t.Logf("clustered IP unfiltered recall@10 = %.4f", avgRecall)
	if avgRecall < 0.90 {
		t.Fatalf("clustered IP unfiltered recall@10 = %.4f, want >= 0.90", avgRecall)
	}
}

func TestColumnGraphHNSWInnerProductFP64Accumulation(t *testing.T) {
	cases := []struct {
		name string
		a, b []float32
		want float32
	}{
		{
			name: "large_cancellation",
			a:    []float32{1e20, 1e20},
			b:    []float32{1e20, -1e20},
			want: 0,
		},
		{
			name: "precision_cancellation",
			a:    []float32{10000, 1, 10000},
			b:    []float32{10000, 1, -10000},
			want: -1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			left := &vectorIndexNode{vector: tc.a}
			right := &vectorIndexNode{vector: tc.b}
			gotQuery, err := vectorDistanceToStoredNodeWithQueryNorm(tc.a, 0, right, VectorMetricInnerProduct)
			if err != nil {
				t.Fatalf("vectorDistanceToStoredNodeWithQueryNorm: %v", err)
			}
			if gotQuery != tc.want {
				t.Fatalf("query distance got %v want %v", gotQuery, tc.want)
			}
			gotNodes, err := vectorDistanceBetweenStoredNodes(left, right, VectorMetricInnerProduct)
			if err != nil {
				t.Fatalf("vectorDistanceBetweenStoredNodes: %v", err)
			}
			if gotNodes != tc.want {
				t.Fatalf("node distance got %v want %v", gotNodes, tc.want)
			}
			exact, err := exactVectorDistance(tc.a, tc.b, VectorMetricInnerProduct)
			if err != nil {
				t.Fatalf("exactVectorDistance: %v", err)
			}
			if gotQuery != exact || gotNodes != exact {
				t.Fatalf("mismatch with exactVectorDistance: query=%v nodes=%v exact=%v", gotQuery, gotNodes, exact)
			}
		})
	}
}
