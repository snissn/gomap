package collections

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/brq"
	"github.com/snissn/gomap/TreeDB/internal/rabitq"
	"github.com/snissn/gomap/TreeDB/internal/vectorops"
)

func TestQuantizedMetricScoreFromCosineParityAndEdgeCases(t *testing.T) {
	t.Parallel()

	// Exact norm decomposition: q=(3,4) norm=5, v=(0.6,0.8)*2=(1.2,1.6) norm=2 -> cos=1, dot=10, l2^2=(3-1.2)^2+(4-1.6)^2=9
	q := []float32{3, 4}
	v := []float32{1.2, 1.6}
	_, qNorm, qNormSq, err := columnVectorGraphQueryNormDecomposition(VectorMetricL2, q)
	if err != nil {
		t.Fatalf("query norm decomposition: %v", err)
	}
	vInvNorm, err := columnVectorGraphInvNormForMetric(VectorMetricL2, v)
	if err != nil {
		t.Fatalf("vector inv norm: %v", err)
	}

	gotCos, ok := quantizedMetricScoreFromCosine(VectorMetricCosine, 0.75, qNorm, qNormSq, vInvNorm)
	if !ok || gotCos != 0.75 {
		t.Fatalf("cosine score=(%v,%v) want (0.75,true)", gotCos, ok)
	}
	gotDot, ok := quantizedMetricScoreFromCosine(VectorMetricInnerProduct, 1.0, qNorm, qNormSq, vInvNorm)
	if !ok || math.Abs(gotDot-10.0) > 1e-5 {
		t.Fatalf("inner_product score=(%v,%v) want (10,true)", gotDot, ok)
	}
	gotL2, ok := quantizedMetricScoreFromCosine(VectorMetricL2, 1.0, qNorm, qNormSq, vInvNorm)
	if !ok || math.Abs(gotL2-(-9.0)) > 1e-5 {
		t.Fatalf("l2 score=(%v,%v) want (-9,true)", gotL2, ok)
	}

	// Quantization overshoot (cosEst > 1) on equal-norm vectors must clamp l2Sq >= 0.
	eqInvNorm, _ := columnVectorGraphInvNormForMetric(VectorMetricL2, q)
	gotClamped, ok := quantizedMetricScoreFromCosine(VectorMetricL2, 1.08, qNorm, qNormSq, eqInvNorm)
	if !ok || gotClamped != 0 {
		t.Fatalf("l2 overshoot clamp=(%v,%v) want (0,true)", gotClamped, ok)
	}

	// Zero stored vector (invNorm == 0).
	if s, ok := quantizedMetricScoreFromCosine(VectorMetricInnerProduct, 0.9, qNorm, qNormSq, 0); !ok || s != 0 {
		t.Fatalf("zero stored vector dot=(%v,%v) want (0,true)", s, ok)
	}
	if s, ok := quantizedMetricScoreFromCosine(VectorMetricL2, 0.9, qNorm, qNormSq, 0); !ok || math.Abs(s-(-25.0)) > 1e-5 {
		t.Fatalf("zero stored vector l2=(%v,%v) want (-25,true)", s, ok)
	}

	// Zero query vector (queryNorm == 0).
	if s, ok := quantizedMetricScoreFromCosine(VectorMetricInnerProduct, 0.9, 0, 0, vInvNorm); !ok || s != 0 {
		t.Fatalf("zero query dot=(%v,%v) want (0,true)", s, ok)
	}
	if s, ok := quantizedMetricScoreFromCosine(VectorMetricL2, 0.9, 0, 0, vInvNorm); !ok || math.Abs(s-(-4.0)) > 1e-5 {
		t.Fatalf("zero query l2=(%v,%v) want (-4,true)", s, ok)
	}

	// Both zero.
	if s, ok := quantizedMetricScoreFromCosine(VectorMetricL2, 0.0, 0, 0, 0); !ok || s != 0 {
		t.Fatalf("both zero l2=(%v,%v) want (0,true)", s, ok)
	}

	// Invalid invNorm fails closed.
	for _, bad := range []float32{-1, float32(math.NaN()), float32(math.Inf(1))} {
		if _, ok := quantizedMetricScoreFromCosine(VectorMetricL2, 0.5, qNorm, qNormSq, bad); ok {
			t.Fatalf("expected fail-closed for bad invNorm=%v", bad)
		}
		if _, ok := quantizedMetricScoreFromCosine(VectorMetricInnerProduct, 0.5, qNorm, qNormSq, bad); ok {
			t.Fatalf("expected fail-closed for bad invNorm=%v", bad)
		}
	}
}

type metricParityDoc struct {
	id     string
	group  string
	vector []float32
}

func makeMetricParityDataset(dims, count int, includeZero bool) ([]metricParityDoc, [][]float32) {
	rng := rand.New(rand.NewSource(6499))
	// Build 6 distinct unit cluster directions for queries so the dataset has
	// realistic embedding cluster structure (clear top-K separation even for
	// 1-bit codes) while varying norms widely across [0.1, 10.0] so Cosine,
	// InnerProduct, and L2 yield distinct ground-truth rankings.
	queries := make([][]float32, 6)
	unitDirs := make([][]float64, len(queries))
	for qi := range queries {
		dir := make([]float64, dims)
		var normSq float64
		for d := 0; d < dims; d++ {
			v := rng.NormFloat64()
			dir[d] = v
			normSq += v * v
		}
		inv := 1.0 / math.Sqrt(normSq)
		q := make([]float32, dims)
		scale := 1.5 + float64(qi)*0.4
		for d := 0; d < dims; d++ {
			dir[d] *= inv
			q[d] = float32(dir[d] * scale)
		}
		unitDirs[qi] = dir
		queries[qi] = q
	}

	docs := make([]metricParityDoc, 0, count)
	for i := 0; i < count; i++ {
		vec := make([]float32, dims)
		if includeZero && i == 0 {
			// Keep all zeros to exercise zero-norm stored vectors for L2 & InnerProduct.
		} else {
			cluster := unitDirs[i%len(unitDirs)]
			// Mix tight cluster members (with varied norms) and broader points.
			noise := 0.25 + 0.9*rng.Float64()
			var normSq float64
			tmp := make([]float64, dims)
			for d := 0; d < dims; d++ {
				v := cluster[d] + noise*rng.NormFloat64()/math.Sqrt(float64(dims))
				tmp[d] = v
				normSq += v * v
			}
			scale := 0.1 + 9.9*math.Pow(rng.Float64(), 1.5)
			invNorm := scale / math.Sqrt(normSq)
			for d := 0; d < dims; d++ {
				vec[d] = float32(tmp[d] * invNorm)
			}
		}
		group := "even"
		if i%2 == 1 {
			group = "odd"
		}
		docs = append(docs, metricParityDoc{
			id:     fmt.Sprintf("doc-%04d", i),
			group:  group,
			vector: vec,
		})
	}
	return docs, queries
}

func exactMetricScoreForParityTest(metric VectorMetric, query, vector []float32) float64 {
	switch metric {
	case VectorMetricCosine:
		qInv, _ := columnVectorGraphInvNorm(query)
		vInv, _ := columnVectorGraphInvNorm(vector)
		return vectorops.DotFloat32AsFloat64(query, vector) * float64(qInv) * float64(vInv)
	case VectorMetricInnerProduct:
		return vectorops.DotFloat32AsFloat64(query, vector)
	case VectorMetricL2:
		return -vectorops.L2SquaredFloat32(query, vector)
	default:
		panic("unsupported metric")
	}
}

func groundTruthTopK(metric VectorMetric, docs []metricParityDoc, query []float32, topK int, groupFilter string) []VectorIndexSearchResult {
	scored := make([]VectorIndexSearchResult, 0, len(docs))
	for _, doc := range docs {
		if groupFilter != "" && doc.group != groupFilter {
			continue
		}
		scored = append(scored, VectorIndexSearchResult{
			ID:    []byte(doc.id),
			Score: exactMetricScoreForParityTest(metric, query, doc.vector),
		})
	}
	sort.Slice(scored, func(i, j int) bool {
		if scored[i].Score != scored[j].Score {
			return scored[i].Score > scored[j].Score
		}
		return string(scored[i].ID) < string(scored[j].ID)
	})
	if len(scored) > topK {
		scored = scored[:topK]
	}
	return scored
}

func recallAtK(got, want []VectorIndexSearchResult) float64 {
	if len(want) == 0 {
		return 1
	}
	wantSet := make(map[string]struct{}, len(want))
	for _, r := range want {
		wantSet[string(r.ID)] = struct{}{}
	}
	seen := make(map[string]struct{}, len(got))
	hits := 0
	for _, r := range got {
		id := string(r.ID)
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		if _, ok := wantSet[id]; ok {
			hits++
		}
	}
	return float64(hits) / float64(len(want))
}

func assertUniqueFiniteSortedResults(t *testing.T, label string, results []VectorIndexSearchResult) {
	t.Helper()
	seen := make(map[string]struct{}, len(results))
	for i, r := range results {
		id := string(r.ID)
		if _, dup := seen[id]; dup {
			t.Fatalf("%s: duplicate result ID %q at rank %d", label, id, i)
		}
		seen[id] = struct{}{}
		if math.IsNaN(r.Score) || math.IsInf(r.Score, 0) {
			t.Fatalf("%s: non-finite score %v for id=%q at rank %d", label, r.Score, id, i)
		}
		if i > 0 && r.Score > results[i-1].Score+1e-9 {
			t.Fatalf("%s: results not sorted descending: [%d]=%v > [%d]=%v", label, i, r.Score, i-1, results[i-1].Score)
		}
	}
}

func openMetricParityCollection(t *testing.T, dir string, metric VectorMetric, dims int, docs []metricParityDoc) (*backenddb.DB, *Collection, []QuantizedVectorIndexDefinition) {
	t.Helper()
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_u8", Codec: QuantizedVectorCodecScalarU8, Version: 1},
		{
			Name:    "q_u8_alpha",
			Codec:   QuantizedVectorCodecScalarU8,
			Version: 1,
			ScalarU8Calibration: &ScalarU8CalibrationConfig{
				Mode:        ScalarU8CalibrationModePerGranuleAlpha,
				Grouping:    ScalarU8CalibrationGroupingStorageLayoutGranule,
				AlphaPolicy: ScalarU8AlphaPolicy{Name: ScalarU8AlphaPolicyMaxAbs},
			},
		},
		{Name: "q_rabitq", Codec: rabitq.CodecName, Version: rabitq.CodecVersion},
		{Name: "q_brq", Codec: brq.CodecName, Version: brq.CodecVersion},
	}
	d, err := backenddb.Open(backenddb.Options{Dir: dir, CommandWAL: true, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(d)
	meta := &CollectionMeta{
		Name: "docs",
		Options: CollectionOptions{
			ColumnStore: &ColumnStoreConfig{
				Enabled: true,
				Columns: []ColumnStoreColumn{
					{Name: "group", Path: "group", ValueType: ColumnStoreValueString},
					{Name: "embedding", Path: "embedding", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValueFloat32Vector, VectorDims: dims},
				},
			},
		},
		VectorIndexes: []VectorIndexDefinition{{
			Name:             "emb",
			Field:            "embedding",
			Metric:           metric,
			Dimensions:       dims,
			M:                16,
			EfConstruction:   128,
			EfSearch:         96,
			Strategy:         VectorIndexStrategyColumnGraph,
			QuantizedIndexes: qDefs,
		}},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		_ = d.Close()
		t.Fatalf("create collection metric=%v: %v", metric, err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		_ = d.Close()
		t.Fatalf("open collection: %v", err)
	}
	ids := make([][]byte, len(docs))
	payloads := make([][]byte, len(docs))
	for i, doc := range docs {
		raw, err := json.Marshal(map[string]any{
			"group":     doc.group,
			"embedding": doc.vector,
		})
		if err != nil {
			_ = d.Close()
			t.Fatalf("marshal doc %d: %v", i, err)
		}
		ids[i] = []byte(doc.id)
		payloads[i] = raw
	}
	if _, err := col.InsertBatch(ids, payloads); err != nil {
		_ = d.Close()
		t.Fatalf("insert batch: %v", err)
	}
	if _, err := col.RebuildVectorIndex("emb"); err != nil {
		_ = d.Close()
		t.Fatalf("rebuild vector index metric=%v: %v", metric, err)
	}
	return d, col, qDefs
}

func TestQuantizedMetricParityRecallAt10NonUnitNorm(t *testing.T) {
	const (
		dims = 128
		rows = 160
		topK = 10
	)
	// First verify our non-unit-norm dataset genuinely produces distinct top-10
	// rankings across Cosine, InnerProduct, and L2.
	nonZeroDocs, queries := makeMetricParityDataset(dims, rows, false)
	cosGT := groundTruthTopK(VectorMetricCosine, nonZeroDocs, queries[0], topK, "")
	dotGT := groundTruthTopK(VectorMetricInnerProduct, nonZeroDocs, queries[0], topK, "")
	l2GT := groundTruthTopK(VectorMetricL2, nonZeroDocs, queries[0], topK, "")
	if recallAtK(cosGT, dotGT) >= 0.9 || recallAtK(cosGT, l2GT) >= 0.9 || recallAtK(dotGT, l2GT) >= 0.9 {
		t.Fatalf("test dataset must produce distinct Cosine/Dot/L2 rankings: cos-vs-dot=%.2f cos-vs-l2=%.2f dot-vs-l2=%.2f",
			recallAtK(cosGT, dotGT), recallAtK(cosGT, l2GT), recallAtK(dotGT, l2GT))
	}

	metrics := []struct {
		name        string
		metric      VectorMetric
		includeZero bool
	}{
		{name: "cosine", metric: VectorMetricCosine, includeZero: false},
		{name: "inner_product", metric: VectorMetricInnerProduct, includeZero: true},
		{name: "l2", metric: VectorMetricL2, includeZero: true},
	}

	for _, mc := range metrics {
		t.Run(mc.name, func(t *testing.T) {
			docs, qs := makeMetricParityDataset(dims, rows, mc.includeZero)
			docVecs := make(map[string][]float32, len(docs))
			for _, d := range docs {
				docVecs[d.id] = d.vector
			}
			db, col, qDefs := openMetricParityCollection(t, t.TempDir(), mc.metric, dims, docs)
			defer db.Close()

			searcher, err := col.OpenVectorIndexSearcher(VectorIndexSearcherOptions{IndexName: "emb"})
			if err != nil {
				t.Fatalf("OpenVectorIndexSearcher: %v", err)
			}
			defer searcher.Close()

			var buf VectorIndexSearchBuffer
			for _, qDef := range qDefs {
				for _, mode := range []VectorIndexQueryMode{VectorIndexQueryModeQuantizedOnly, VectorIndexQueryModeQuantizedRerank} {
					t.Run(fmt.Sprintf("%s_%s", qDef.Name, mode), func(t *testing.T) {
						var recallSum float64
						for qi, q := range qs {
							gt := groundTruthTopK(mc.metric, docs, q, topK, "")
							rerankCandidates := 0
							if mode == VectorIndexQueryModeQuantizedRerank {
								rerankCandidates = 96
							}
							resp, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
								IndexName:                 "emb",
								Query:                     q,
								TopK:                      topK,
								EfSearch:                  128,
								QueryMode:                 mode,
								QuantizedIndexName:        qDef.Name,
								QuantizedRerankCandidates: rerankCandidates,
							}, &buf)
							if err != nil {
								t.Fatalf("SearchVectorIndexWithBuffer q=%d: %v", qi, err)
							}
							if len(resp.Results) != topK {
								t.Fatalf("q=%d got %d results want %d", qi, len(resp.Results), topK)
							}
							if resp.Stats.QuantizedScorerActive == 0 {
								t.Fatalf("q=%d expected QuantizedScorerActive=1, stats=%+v", qi, resp.Stats)
							}
							assertUniqueFiniteSortedResults(t, fmt.Sprintf("metric=%v codec=%s mode=%s q=%d", mc.metric, qDef.Name, mode, qi), resp.Results)
							if mode == VectorIndexQueryModeQuantizedRerank {
								for ri, res := range resp.Results {
									wantScore := exactMetricScoreForParityTest(mc.metric, q, docVecs[string(res.ID)])
									if math.Abs(res.Score-wantScore) > 1e-3 {
										t.Fatalf("q=%d rank=%d id=%s score=%v want exact %v", qi, ri, string(res.ID), res.Score, wantScore)
									}
								}
							}
							recallSum += recallAtK(resp.Results, gt)

							// Also verify VectorIndexSearcher.SearchWithBuffer route for query 0.
							if qi == 0 {
								sResp, err := searcher.SearchWithBuffer(VectorIndexSearcherSearchOptions{
									Query:                     q,
									TopK:                      topK,
									EfSearch:                  96,
									QueryMode:                 mode,
									QuantizedIndexName:        qDef.Name,
									QuantizedRerankCandidates: rerankCandidates,
								}, &buf)
								if err != nil {
									t.Fatalf("VectorIndexSearcher.SearchWithBuffer: %v", err)
								}
								if len(sResp.Results) != topK {
									t.Fatalf("searcher got %d results want %d", len(sResp.Results), topK)
								}
							}
						}
						avgRecall := recallSum / float64(len(qs))
						minRecall := 0.90
						if mode == VectorIndexQueryModeQuantizedOnly && (qDef.Codec == rabitq.CodecName || qDef.Codec == brq.CodecName) {
							minRecall = 0.55
						}
						if avgRecall < minRecall {
							t.Fatalf("metric=%v codec=%s mode=%s avgRecall@10=%.3f < %.2f", mc.metric, qDef.Name, mode, avgRecall, minRecall)
						}

						// Zero-query edge case: allowed and exact for L2/InnerProduct, rejected for Cosine.
						zeroQ := make([]float32, dims)
						rerankCandidates := 0
						if mode == VectorIndexQueryModeQuantizedRerank {
							rerankCandidates = 32
						}
						zResp, zErr := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
							IndexName:                 "emb",
							Query:                     zeroQ,
							TopK:                      topK,
							EfSearch:                  96,
							QueryMode:                 mode,
							QuantizedIndexName:        qDef.Name,
							QuantizedRerankCandidates: rerankCandidates,
						}, &buf)
						if mc.metric == VectorMetricCosine {
							if zErr == nil {
								t.Fatalf("expected zero query to fail for cosine")
							}
						} else {
							if zErr != nil {
								t.Fatalf("zero query failed for metric=%v: %v", mc.metric, zErr)
							}
							if len(zResp.Results) != topK {
								t.Fatalf("zero query got %d results want %d", len(zResp.Results), topK)
							}
							assertUniqueFiniteSortedResults(t, fmt.Sprintf("zero-query metric=%v codec=%s mode=%s", mc.metric, qDef.Name, mode), zResp.Results)
							if mc.metric == VectorMetricL2 {
								// doc-0000 is the zero vector -> exact distance 0 from zero query!
								if string(zResp.Results[0].ID) != "doc-0000" || math.Abs(zResp.Results[0].Score) > 1e-6 {
									t.Fatalf("zero query L2 top-1=(%s,%v) want (doc-0000,0)", string(zResp.Results[0].ID), zResp.Results[0].Score)
								}
							}
							if mc.metric == VectorMetricInnerProduct {
								for _, r := range zResp.Results {
									if math.Abs(r.Score) > 1e-6 {
										t.Fatalf("zero query InnerProduct score=%v want 0", r.Score)
									}
								}
							}
						}
					})
				}
			}
		})
	}
}

func TestQuantizedMetricParityFilteredOnlineDeltaAndReopen(t *testing.T) {
	const (
		dims = 64
		rows = 160
		topK = 10
	)
	for _, mc := range []struct {
		name   string
		metric VectorMetric
	}{
		{name: "inner_product", metric: VectorMetricInnerProduct},
		{name: "l2", metric: VectorMetricL2},
	} {
		t.Run(mc.name, func(t *testing.T) {
			dir := t.TempDir()
			docs, qs := makeMetricParityDataset(dims, rows, true)
			db, col, qDefs := openMetricParityCollection(t, dir, mc.metric, dims, docs)

			query := qs[0]
			// Insert an online delta document that is guaranteed to be the #1 match
			// for this metric (and in group="even"), and delete an existing base doc.
			deltaVec := make([]float32, dims)
			if mc.metric == VectorMetricL2 {
				copy(deltaVec, query) // L2^2 == 0
			} else {
				for i, v := range query {
					deltaVec[i] = v * 20.0 // massive positive dot product
				}
			}
			deltaRaw, err := json.Marshal(map[string]any{
				"group":     "even",
				"embedding": deltaVec,
			})
			if err != nil {
				_ = db.Close()
				t.Fatalf("marshal delta doc: %v", err)
			}
			if _, err := col.Insert([]byte("doc-delta-top"), deltaRaw); err != nil {
				_ = db.Close()
				t.Fatalf("insert delta doc: %v", err)
			}
			// Delete doc-0002 from base so tombstone filtering is exercised too.
			if err := col.Delete([]byte("doc-0002")); err != nil {
				_ = db.Close()
				t.Fatalf("delete base doc: %v", err)
			}
			liveDocs := make([]metricParityDoc, 0, len(docs))
			evenIDs := make([][]byte, 0, len(docs)/2+1)
			for _, d := range docs {
				if d.id == "doc-0002" {
					continue
				}
				liveDocs = append(liveDocs, d)
				if d.group == "even" {
					evenIDs = append(evenIDs, []byte(d.id))
				}
			}
			liveDocs = append(liveDocs, metricParityDoc{id: "doc-delta-top", group: "even", vector: deltaVec})
			evenIDs = append(evenIDs, []byte("doc-delta-top"))
			allowedEven := NewSortedDocIDSet(evenIDs)

			for _, qDef := range qDefs {
				for _, mode := range []VectorIndexQueryMode{VectorIndexQueryModeQuantizedOnly, VectorIndexQueryModeQuantizedRerank} {
					rerankCandidates := 0
					if mode == VectorIndexQueryModeQuantizedRerank {
						rerankCandidates = 64
					}
					minRecall := 0.85
					if mode == VectorIndexQueryModeQuantizedOnly && (qDef.Codec == rabitq.CodecName || qDef.Codec == brq.CodecName) {
						minRecall = 0.50
					}

					// 1. Unfiltered online delta + quantized base Recall@10.
					var onlineRecallSum float64
					var filteredRecallSum float64
					for qi, q := range qs {
						unfilteredGT := groundTruthTopK(mc.metric, liveDocs, q, topK, "")
						resp, err := col.SearchVectorIndex(VectorIndexSearchOptions{
							IndexName:                 "emb",
							Query:                     q,
							TopK:                      topK,
							EfSearch:                  96,
							QueryMode:                 mode,
							QuantizedIndexName:        qDef.Name,
							QuantizedRerankCandidates: rerankCandidates,
						})
						if err != nil {
							_ = db.Close()
							t.Fatalf("online search codec=%s mode=%s q=%d: %v", qDef.Name, mode, qi, err)
						}
						if len(resp.Results) != topK {
							_ = db.Close()
							t.Fatalf("online search codec=%s mode=%s q=%d got %d results want %d", qDef.Name, mode, qi, len(resp.Results), topK)
						}
						assertUniqueFiniteSortedResults(t, fmt.Sprintf("online metric=%v codec=%s mode=%s q=%d", mc.metric, qDef.Name, mode, qi), resp.Results)
						if qi == 0 && string(resp.Results[0].ID) != "doc-delta-top" {
							_ = db.Close()
							t.Fatalf("online search codec=%s mode=%s top-1=%v want doc-delta-top", qDef.Name, mode, resp.Results)
						}
						for _, r := range resp.Results {
							if string(r.ID) == "doc-0002" {
								_ = db.Close()
								t.Fatalf("deleted doc-0002 returned in online search")
							}
						}
						onlineRecallSum += recallAtK(resp.Results, unfilteredGT)

						// 2. Filtered online-delta quantized search (AllowedDocIDs for group == "even") Recall@10.
						filteredGT := groundTruthTopK(mc.metric, liveDocs, q, topK, "even")
						fResp, err := col.SearchVectorIndex(VectorIndexSearchOptions{
							IndexName:                 "emb",
							Query:                     q,
							TopK:                      topK,
							EfSearch:                  64,
							QueryMode:                 mode,
							QuantizedIndexName:        qDef.Name,
							QuantizedRerankCandidates: rerankCandidates,
							AllowedDocIDs:             &allowedEven,
						})
						if err != nil {
							_ = db.Close()
							t.Fatalf("filtered search codec=%s mode=%s q=%d: %v", qDef.Name, mode, qi, err)
						}
						if len(fResp.Results) != topK {
							_ = db.Close()
							t.Fatalf("filtered search codec=%s mode=%s q=%d got %d results want %d", qDef.Name, mode, qi, len(fResp.Results), topK)
						}
						assertUniqueFiniteSortedResults(t, fmt.Sprintf("filtered metric=%v codec=%s mode=%s q=%d", mc.metric, qDef.Name, mode, qi), fResp.Results)
						if mode == VectorIndexQueryModeQuantizedOnly && fResp.Stats.QuantizedScorerActive == 0 {
							_ = db.Close()
							t.Fatalf("filtered online quantized_only codec=%s route=%q must stay on quantized scorer, stats=%+v", qDef.Name, fResp.Stats.FilteredRoute, fResp.Stats)
						}
						if qi == 0 && string(fResp.Results[0].ID) != "doc-delta-top" {
							_ = db.Close()
							t.Fatalf("filtered search codec=%s mode=%s top-1=%v want doc-delta-top", qDef.Name, mode, fResp.Results)
						}
						for _, r := range fResp.Results {
							if !sortedDocIDSetContains(allowedEven, r.ID) {
								_ = db.Close()
								t.Fatalf("filtered search returned disallowed doc %q", string(r.ID))
							}
						}
						filteredRecallSum += recallAtK(fResp.Results, filteredGT)
					}
					if avg := onlineRecallSum / float64(len(qs)); avg < minRecall {
						_ = db.Close()
						t.Fatalf("online metric=%v codec=%s mode=%s avgRecall@10=%.3f < %.2f", mc.metric, qDef.Name, mode, avg, minRecall)
					}
					if avg := filteredRecallSum / float64(len(qs)); avg < minRecall {
						_ = db.Close()
						t.Fatalf("filtered metric=%v codec=%s mode=%s avgRecall@10=%.3f < %.2f", mc.metric, qDef.Name, mode, avg, minRecall)
					}
				}
			}

			// 3. Rebuild, close, reopen, and verify persisted quantized assets + inv_norm reload cleanly with Recall@10.
			if _, err := col.RebuildVectorIndex("emb"); err != nil {
				_ = db.Close()
				t.Fatalf("rebuild before reopen: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("close db: %v", err)
			}
			reopenedDB, err := backenddb.Open(backenddb.Options{Dir: dir, CommandWAL: true, DisableBackgroundPrune: true})
			if err != nil {
				t.Fatalf("reopen db: %v", err)
			}
			defer reopenedDB.Close()
			reopenedCol, err := NewCollectionManager(reopenedDB).OpenCollection("docs")
			if err != nil {
				t.Fatalf("reopen collection: %v", err)
			}
			var buf VectorIndexSearchBuffer
			for _, qDef := range qDefs {
				for _, mode := range []VectorIndexQueryMode{VectorIndexQueryModeQuantizedOnly, VectorIndexQueryModeQuantizedRerank} {
					rerankCandidates := 0
					if mode == VectorIndexQueryModeQuantizedRerank {
						rerankCandidates = 64
					}
					minRecall := 0.85
					if mode == VectorIndexQueryModeQuantizedOnly && (qDef.Codec == rabitq.CodecName || qDef.Codec == brq.CodecName) {
						minRecall = 0.50
					}
					var reopenRecallSum float64
					for qi, q := range qs {
						gt := groundTruthTopK(mc.metric, liveDocs, q, topK, "")
						resp, err := reopenedCol.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
							IndexName:                 "emb",
							Query:                     q,
							TopK:                      topK,
							EfSearch:                  96,
							QueryMode:                 mode,
							QuantizedIndexName:        qDef.Name,
							QuantizedRerankCandidates: rerankCandidates,
						}, &buf)
						if err != nil {
							t.Fatalf("reopened search codec=%s mode=%s q=%d: %v", qDef.Name, mode, qi, err)
						}
						if len(resp.Results) != topK {
							t.Fatalf("reopened search codec=%s mode=%s q=%d got %d results want %d", qDef.Name, mode, qi, len(resp.Results), topK)
						}
						assertUniqueFiniteSortedResults(t, fmt.Sprintf("reopened metric=%v codec=%s mode=%s q=%d", mc.metric, qDef.Name, mode, qi), resp.Results)
						if qi == 0 {
							foundDeltaTop := false
							for _, r := range resp.Results {
								if string(r.ID) == "doc-delta-top" {
									foundDeltaTop = true
									break
								}
							}
							if mode == VectorIndexQueryModeQuantizedRerank || qDef.Codec == QuantizedVectorCodecScalarU8 {
								if string(resp.Results[0].ID) != "doc-delta-top" {
									t.Fatalf("reopened search codec=%s mode=%s top-1=%v want doc-delta-top", qDef.Name, mode, resp.Results)
								}
							} else if !foundDeltaTop {
								t.Fatalf("reopened search codec=%s mode=%s top-%d=%v missing doc-delta-top", qDef.Name, mode, topK, resp.Results)
							}
						}
						reopenRecallSum += recallAtK(resp.Results, gt)
					}
					if avg := reopenRecallSum / float64(len(qs)); avg < minRecall {
						t.Fatalf("reopened metric=%v codec=%s mode=%s avgRecall@10=%.3f < %.2f", mc.metric, qDef.Name, mode, avg, minRecall)
					}
				}
			}
		})
	}
}

func TestQuantizedMetricParityFilteredExactBitmapScalarU8(t *testing.T) {
	const (
		dims = 64
		rows = 120
		topK = 5
	)
	ctx := context.Background()

	// Verify our variable-norm "even" subset yields genuinely distinct top-K
	// rankings across Cosine, InnerProduct, and L2 so cosine-only rawDot scoring
	// cannot accidentally pass for InnerProduct or L2.
	nonZeroDocs, sampleQueries := makeMetricParityDataset(dims, rows, false)
	cosEvenGT := groundTruthTopK(VectorMetricCosine, nonZeroDocs, sampleQueries[0], topK, "even")
	dotEvenGT := groundTruthTopK(VectorMetricInnerProduct, nonZeroDocs, sampleQueries[0], topK, "even")
	l2EvenGT := groundTruthTopK(VectorMetricL2, nonZeroDocs, sampleQueries[0], topK, "even")
	if recallAtK(cosEvenGT, dotEvenGT) >= 0.8 || recallAtK(cosEvenGT, l2EvenGT) >= 0.8 {
		t.Fatalf("even filtered subset must separate Cosine from Dot/L2: cos-vs-dot=%.2f cos-vs-l2=%.2f",
			recallAtK(cosEvenGT, dotEvenGT), recallAtK(cosEvenGT, l2EvenGT))
	}

	metrics := []struct {
		name        string
		metric      VectorMetric
		includeZero bool
	}{
		{name: "cosine", metric: VectorMetricCosine, includeZero: false},
		{name: "inner_product", metric: VectorMetricInnerProduct, includeZero: true},
		{name: "l2", metric: VectorMetricL2, includeZero: true},
	}

	for _, mc := range metrics {
		t.Run(mc.name, func(t *testing.T) {
			docs, qs := makeMetricParityDataset(dims, rows, mc.includeZero)
			docVecs := make(map[string][]float32, len(docs))
			evenIDs := make([][]byte, 0, len(docs)/2)
			for _, d := range docs {
				docVecs[d.id] = d.vector
				if d.group == "even" {
					evenIDs = append(evenIDs, []byte(d.id))
				}
			}
			db, col, _ := openMetricParityCollection(t, t.TempDir(), mc.metric, dims, docs)
			defer db.Close()

			searcher, err := col.OpenVectorIndexSearcher(VectorIndexSearcherOptions{IndexName: "emb"})
			if err != nil {
				t.Fatalf("OpenVectorIndexSearcher: %v", err)
			}
			defer searcher.Close()

			allowedEven := NewSortedDocIDSet(evenIDs)
			ordFilter, err := searcher.CompileOrdinalFilter(allowedEven)
			if err != nil {
				t.Fatalf("CompileOrdinalFilter: %v", err)
			}
			if ordFilter.EligibleCount() != len(evenIDs) {
				t.Fatalf("EligibleCount=%d want %d", ordFilter.EligibleCount(), len(evenIDs))
			}

			for _, qIndexName := range []string{"q_u8", "q_u8_alpha"} {
				for _, mode := range []VectorIndexQueryMode{VectorIndexQueryModeQuantizedOnly, VectorIndexQueryModeQuantizedRerank} {
					t.Run(fmt.Sprintf("%s_%s", qIndexName, mode), func(t *testing.T) {
						rerankCandidates := 0
						if mode == VectorIndexQueryModeQuantizedRerank {
							// Keep rerankCandidates strictly below EligibleCount (60) so
							// SearchFiltered takes scoreAllowedOrdinalsScalarU8 instead of
							// bypassing directly to exact FP32 scoring.
							rerankCandidates = 16
						}
						var recallSum float64
						for qi, q := range qs {
							gt := groundTruthTopK(mc.metric, docs, q, topK, "even")
							resp, err := searcher.SearchFiltered(ctx, VectorIndexSearcherSearchOptions{
								Query:                     q,
								TopK:                      topK,
								EfSearch:                  16,
								QueryMode:                 mode,
								QuantizedIndexName:        qIndexName,
								QuantizedRerankCandidates: rerankCandidates,
							}, ordFilter)
							if err != nil {
								t.Fatalf("SearchFiltered q=%d: %v", qi, err)
							}
							if resp.Stats.FilteredRoute != FilteredVectorRouteExactBitmap {
								t.Fatalf("q=%d route=%q want %q", qi, resp.Stats.FilteredRoute, FilteredVectorRouteExactBitmap)
							}
							if resp.Stats.QuantizedScorerActive == 0 {
								t.Fatalf("q=%d expected QuantizedScorerActive=1, stats=%+v", qi, resp.Stats)
							}
							if len(resp.Results) != topK {
								t.Fatalf("q=%d got %d results want %d", qi, len(resp.Results), topK)
							}
							assertUniqueFiniteSortedResults(t, fmt.Sprintf("exact_bitmap metric=%v index=%s mode=%s q=%d", mc.metric, qIndexName, mode, qi), resp.Results)
							for ri, res := range resp.Results {
								if !sortedDocIDSetContains(allowedEven, res.ID) {
									t.Fatalf("q=%d returned disallowed doc %q", qi, string(res.ID))
								}
								exactScore := exactMetricScoreForParityTest(mc.metric, q, docVecs[string(res.ID)])
								if mode == VectorIndexQueryModeQuantizedRerank {
									if math.Abs(res.Score-exactScore) > 1e-3 {
										t.Fatalf("q=%d rank=%d id=%s rerank score=%v want exact %v", qi, ri, string(res.ID), res.Score, exactScore)
									}
								} else if mc.metric == VectorMetricL2 && res.Score > 1e-6 {
									t.Fatalf("q=%d rank=%d id=%s L2 quantized_only score=%v must be <= 0", qi, ri, string(res.ID), res.Score)
								}
							}
							recallSum += recallAtK(resp.Results, gt)
						}
						avgRecall := recallSum / float64(len(qs))
						if avgRecall < 0.90 {
							t.Fatalf("metric=%v index=%s mode=%s exact_bitmap avgRecall@%d=%.3f < 0.90", mc.metric, qIndexName, mode, topK, avgRecall)
						}

						// Zero-query edge case on FilteredVectorRouteExactBitmap:
						// allowed and exact for L2/InnerProduct, rejected for Cosine.
						zeroQ := make([]float32, dims)
						zResp, zErr := searcher.SearchFiltered(ctx, VectorIndexSearcherSearchOptions{
							Query:                     zeroQ,
							TopK:                      topK,
							EfSearch:                  16,
							QueryMode:                 mode,
							QuantizedIndexName:        qIndexName,
							QuantizedRerankCandidates: rerankCandidates,
						}, ordFilter)
						if mc.metric == VectorMetricCosine {
							if zErr == nil {
								t.Fatalf("expected zero query to fail for cosine on exact_bitmap")
							}
						} else {
							if zErr != nil {
								t.Fatalf("zero query exact_bitmap failed for metric=%v: %v", mc.metric, zErr)
							}
							if zResp.Stats.FilteredRoute != FilteredVectorRouteExactBitmap {
								t.Fatalf("zero query route=%q want %q", zResp.Stats.FilteredRoute, FilteredVectorRouteExactBitmap)
							}
							if len(zResp.Results) != topK {
								t.Fatalf("zero query got %d results want %d", len(zResp.Results), topK)
							}
							assertUniqueFiniteSortedResults(t, fmt.Sprintf("zero-query exact_bitmap metric=%v index=%s mode=%s", mc.metric, qIndexName, mode), zResp.Results)
							if mc.metric == VectorMetricL2 {
								if string(zResp.Results[0].ID) != "doc-0000" || math.Abs(zResp.Results[0].Score) > 1e-6 {
									t.Fatalf("zero query L2 exact_bitmap top-1=(%s,%v) want (doc-0000,0)", string(zResp.Results[0].ID), zResp.Results[0].Score)
								}
							}
							if mc.metric == VectorMetricInnerProduct {
								for _, r := range zResp.Results {
									if math.Abs(r.Score) > 1e-6 {
										t.Fatalf("zero query InnerProduct exact_bitmap score=%v want 0", r.Score)
									}
								}
							}
						}
					})
				}
			}
		})
	}
}

func TestQuantizedScalarU8AlphaSmallQueryNoOverflow(t *testing.T) {
	const dims = 32
	aligned := make([]float32, dims)
	for i := 0; i < 4; i++ {
		aligned[i] = 1.0
	}
	negOrthogonal := make([]float32, dims)
	for i := 4; i < dims; i++ {
		negOrthogonal[i] = -1.0
	}
	docs := []metricParityDoc{
		{id: "aligned", group: "g", vector: aligned},
		{id: "neg-orth", group: "g", vector: negOrthogonal},
	}
	query := make([]float32, dims)
	for i := 0; i < 4; i++ {
		query[i] = 2e-39
	}

	for _, metric := range []VectorMetric{VectorMetricInnerProduct, VectorMetricL2} {
		t.Run(metric.String(), func(t *testing.T) {
			db, col, _ := openMetricParityCollection(t, t.TempDir(), metric, dims, docs)
			defer db.Close()
			var buf VectorIndexSearchBuffer
			resp, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
				IndexName:          "emb",
				Query:              query,
				TopK:               2,
				EfSearch:           8,
				QueryMode:          VectorIndexQueryModeQuantizedOnly,
				QuantizedIndexName: "q_u8_alpha",
			}, &buf)
			if err != nil {
				t.Fatalf("SearchVectorIndexWithBuffer: %v", err)
			}
			if len(resp.Results) != 2 {
				t.Fatalf("got %d results want 2", len(resp.Results))
			}
			assertUniqueFiniteSortedResults(t, "small-query-"+metric.String(), resp.Results)
			if string(resp.Results[0].ID) != "aligned" {
				t.Fatalf("small calibrated query misranked: top-1=%q scores=%+v want aligned", string(resp.Results[0].ID), resp.Results)
			}
		})
	}
}

func TestExactOnlyL2InnerProductSubnormalVectorRebuildAndSearch(t *testing.T) {
	const dims = 2
	for _, metric := range []VectorMetric{VectorMetricInnerProduct, VectorMetricL2} {
		t.Run(metric.String(), func(t *testing.T) {
			d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), CommandWAL: true, DisableBackgroundPrune: true})
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			defer d.Close()
			mgr := NewCollectionManager(d)
			meta := &CollectionMeta{
				Name: "docs",
				Options: CollectionOptions{
					ColumnStore: &ColumnStoreConfig{
						Enabled: true,
						Columns: []ColumnStoreColumn{
							{Name: "embedding", Path: "embedding", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValueFloat32Vector, VectorDims: dims},
						},
					},
				},
				VectorIndexes: []VectorIndexDefinition{{
					Name:           "emb",
					Field:          "embedding",
					Metric:         metric,
					Dimensions:     dims,
					M:              8,
					EfConstruction: 32,
					EfSearch:       16,
					Strategy:       VectorIndexStrategyColumnGraph,
				}},
			}
			if _, err := mgr.CreateCollection(meta); err != nil {
				t.Fatalf("create collection: %v", err)
			}
			col, err := mgr.OpenCollection("docs")
			if err != nil {
				t.Fatalf("open collection: %v", err)
			}
			raw1, _ := json.Marshal(map[string]any{"embedding": []float32{1e-40, 0}})
			raw2, _ := json.Marshal(map[string]any{"embedding": []float32{1, 0}})
			if _, err := col.InsertBatch([][]byte{[]byte("tiny"), []byte("unit")}, [][]byte{raw1, raw2}); err != nil {
				t.Fatalf("insert batch: %v", err)
			}
			if _, err := col.RebuildVectorIndex("emb"); err != nil {
				t.Fatalf("rebuild exact-only %v with subnormal vector failed: %v", metric, err)
			}
			resp, err := col.SearchVectorIndex(VectorIndexSearchOptions{
				IndexName: "emb",
				Query:     []float32{1e-40, 0},
				TopK:      2,
				EfSearch:  8,
			})
			if err != nil {
				t.Fatalf("exact %v search with subnormal query failed: %v", metric, err)
			}
			if len(resp.Results) != 2 {
				t.Fatalf("got %d results want 2", len(resp.Results))
			}
			assertUniqueFiniteSortedResults(t, "exact-subnormal-"+metric.String(), resp.Results)
		})
	}
}
