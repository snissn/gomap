package collections

import (
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"sort"
	"testing"
)

func makeClustered768DCorpusAndQueriesForParallelBuild(rows, numQueries, dims int, seed int64) ([]columnVectorGraphAssetRow, [][]float32) {
	rng := rand.New(rand.NewSource(seed))
	const numClusters = 64
	centroids := make([][]float32, numClusters)
	for c := 0; c < numClusters; c++ {
		v := make([]float32, dims)
		var normSq float64
		for d := 0; d < dims; d++ {
			x := float32(rng.NormFloat64())
			v[d] = x
			normSq += float64(x) * float64(x)
		}
		inv := float32(1 / math.Sqrt(normSq))
		for d := 0; d < dims; d++ {
			v[d] *= inv
		}
		centroids[c] = v
	}

	noiseScale := float32(0.5 / math.Sqrt(float64(dims)))
	flat := make([]float32, rows*dims)
	out := make([]columnVectorGraphAssetRow, rows)
	for i := 0; i < rows; i++ {
		centroid := centroids[i%numClusters]
		vec := flat[i*dims : (i+1)*dims]
		var normSq float64
		for d := 0; d < dims; d++ {
			x := centroid[d] + noiseScale*float32(rng.NormFloat64())
			vec[d] = x
			normSq += float64(x) * float64(x)
		}
		inv := float32(1 / math.Sqrt(normSq))
		for d := 0; d < dims; d++ {
			vec[d] *= inv
		}
		out[i] = columnVectorGraphAssetRow{
			ID:      []byte(fmt.Sprintf("doc-%06d", i)),
			Vector:  vec,
			InvNorm: 1,
		}
	}

	queries := make([][]float32, numQueries)
	for q := 0; q < numQueries; q++ {
		centroid := centroids[q%numClusters]
		vec := make([]float32, dims)
		var normSq float64
		for d := 0; d < dims; d++ {
			x := centroid[d] + noiseScale*float32(rng.NormFloat64())
			vec[d] = x
			normSq += float64(x) * float64(x)
		}
		inv := float32(1 / math.Sqrt(normSq))
		for d := 0; d < dims; d++ {
			vec[d] *= inv
		}
		queries[q] = vec
	}
	return out, queries
}

func makeClustered768DRowsForParallelBuildBench(rows, dims int, seed int64) []columnVectorGraphAssetRow {
	corpus, _ := makeClustered768DCorpusAndQueriesForParallelBuild(rows, 0, dims, seed)
	return corpus
}

func BenchmarkColumnGraphRebuild768D(b *testing.B) {
	const (
		rowsCount      = 20000
		dims           = 768
		m              = 16
		efConstruction = 100
	)
	def := VectorIndexDefinition{
		Name:           "embedding_graph",
		Field:          "embedding",
		Strategy:       VectorIndexStrategyColumnGraph,
		Metric:         VectorMetricCosine,
		Encoding:       VectorIndexEncodingFloat32,
		Dimensions:     dims,
		M:              m,
		EfConstruction: efConstruction,
		EfSearch:       100,
	}

	b.Run("AdjacencyBuild_20k_768D", func(b *testing.B) {
		baseRows := makeClustered768DRowsForParallelBuildBench(rowsCount, dims, 42)
		workRows := make([]columnVectorGraphAssetRow, len(baseRows))
		b.ReportAllocs()
		b.ResetTimer()
		var lastTiming ColumnGraphBuildTiming
		for i := 0; i < b.N; i++ {
			copy(workRows, baseRows)
			for j := range workRows {
				workRows[j].Adjacency = nil
			}
			var timing ColumnGraphBuildTiming
			if err := buildColumnVectorGraphAdjacencyTimed(workRows, def, &timing); err != nil {
				b.Fatalf("buildColumnVectorGraphAdjacencyTimed: %v", err)
			}
			lastTiming = timing
		}
		b.StopTimer()
		b.ReportMetric(float64(lastTiming.AdjacencyBuild.Milliseconds()), "adj_ms")
		b.ReportMetric(float64(lastTiming.LocalityRemap.Milliseconds()), "locality_ms")
		if elapsed := b.Elapsed().Seconds(); elapsed > 0 {
			b.ReportMetric(float64(b.N*rowsCount)/elapsed, "vecs/sec")
		}
	})

	b.Run("FullRebuild_10k_768D_u8alpha_sq4", func(b *testing.B) {
		shape := columnGraphScalarU8QuantizedBenchShape1926{
			rows:           10000,
			dims:           dims,
			m:              m,
			efConstruction: efConstruction,
			topK:           10,
			efSearch:       100,
			queryOrdinal:   37,
			queryCount:     1,
		}
		qdefs := []QuantizedVectorIndexDefinition{
			columnGraphScalarU8AlphaQuantizedBenchIndexDefinition2845(),
			{
				Name:    "sq4_fast",
				Codec:   QuantizedVectorCodecSQ4,
				Version: 1,
			},
		}
		_, d, col, idxDef, _ := openColumnGraphScalarU8QuantizedBenchCollectionWithDefinitions2845(b, shape, qdefs)
		defer func() { _ = d.Close() }()
		b.ReportAllocs()
		b.ResetTimer()
		var lastStatus VectorIndexStatus
		for i := 0; i < b.N; i++ {
			status, err := col.RebuildVectorIndex(idxDef.Name)
			if err != nil {
				b.Fatalf("RebuildVectorIndex: %v", err)
			}
			if !status.Loaded || status.RebuildNeeded {
				b.Fatalf("status=%+v, want loaded", status)
			}
			lastStatus = status
		}
		b.StopTimer()
		t := lastStatus.ColumnGraphBuild
		b.ReportMetric(float64(t.RowExtraction.Milliseconds()), "extract_ms")
		b.ReportMetric(float64(t.AdjacencyBuild.Milliseconds()), "adj_ms")
		b.ReportMetric(float64(t.LocalityRemap.Milliseconds()), "locality_ms")
		b.ReportMetric(float64(t.QuantizedPreparation.Milliseconds()), "quant_ms")
		b.ReportMetric(float64(t.SearchPackPreparation.Milliseconds()), "pack_ms")
		b.ReportMetric(float64(t.AssetPreparation.Milliseconds()), "asset_ms")
		b.ReportMetric(float64(t.Total.Milliseconds()), "total_ms")
		if elapsed := b.Elapsed().Seconds(); elapsed > 0 {
			b.ReportMetric(float64(b.N*shape.rows)/elapsed, "vecs/sec")
		}
	})
}

func TestColumnGraphParallelHNSWBuildRecallAndInvariants768D(t *testing.T) {
	const (
		rowsCount      = 2500
		dims           = 768
		m              = 16
		efConstruction = 100
		efSearch       = 100
		topK           = 10
		numQueries     = 50
	)
	baseRows, queries := makeClustered768DCorpusAndQueriesForParallelBuild(rowsCount, numQueries, dims, 101)
	def := VectorIndexDefinition{
		Name:           "embedding_graph",
		Field:          "embedding",
		Strategy:       VectorIndexStrategyColumnGraph,
		Metric:         VectorMetricCosine,
		Encoding:       VectorIndexEncodingFloat32,
		Dimensions:     dims,
		M:              m,
		EfConstruction: efConstruction,
		EfSearch:       efSearch,
	}

	buildWithWorkers := func(workers int) *columnGraphHNSWBuilder {
		t.Helper()
		idx, err := newColumnGraphHNSWBuilder(columnGraphHNSWBuildOptionsFromDefinition(def))
		if err != nil {
			t.Fatalf("newColumnGraphHNSWBuilder: %v", err)
		}
		idx.parallelReciprocalLinks = true
		idx.constructionWorkers = workers
		idx.nodes = make([]vectorIndexNode, 0, len(baseRows))
		idx.nodeInvNorms = make([]float64, 0, len(baseRows))
		ids := make([][]byte, len(baseRows))
		vecs := make([][]float32, len(baseRows))
		for i := range baseRows {
			ids[i] = baseRows[i].ID
			vecs[i] = baseRows[i].Vector
		}
		if err := idx.insertVectorBatchLocked(ids, vecs); err != nil {
			t.Fatalf("insertVectorBatchLocked(workers=%d): %v", workers, err)
		}
		return idx
	}

	// 1. Determinism across worker budgets on >2048 rows (exercises batchWidth=16->64->128).
	idxAuto := buildWithWorkers(0)
	defer idxAuto.close()
	wantTopology := snapshotVectorIndexTopology4257(idxAuto)
	for _, w := range []int{1, 4} {
		got := buildWithWorkers(w)
		if !reflect.DeepEqual(snapshotVectorIndexTopology4257(got), wantTopology) {
			got.close()
			t.Fatalf("workers=%d changed adaptive frozen-prefix topology", w)
		}
		got.close()
	}

	// 2. Graph invariants: degree bounds, valid neighbor IDs, full reachability from entry.
	for nodeID := range idxAuto.nodes {
		node := &idxAuto.nodes[nodeID]
		for layer, nbrs := range node.neighbors {
			limit := idxAuto.maxNeighborsForLayer(layer)
			if len(nbrs) > limit {
				t.Fatalf("node %d layer %d degree=%d exceeds limit=%d", nodeID, layer, len(nbrs), limit)
			}
			seen := make(map[uint32]struct{}, len(nbrs))
			for _, nbr := range nbrs {
				if int(nbr.nodeID) >= len(idxAuto.nodes) || int(nbr.nodeID) == nodeID {
					t.Fatalf("node %d layer %d invalid neighbor %d", nodeID, layer, nbr.nodeID)
				}
				if _, dup := seen[nbr.nodeID]; dup {
					t.Fatalf("node %d layer %d duplicate neighbor %d", nodeID, layer, nbr.nodeID)
				}
				seen[nbr.nodeID] = struct{}{}
			}
		}
	}
	reachable := make([]bool, len(idxAuto.nodes))
	queue := []int{idxAuto.entry}
	reachable[idxAuto.entry] = true
	reached := 0
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		reached++
		for _, nbr := range idxAuto.nodes[cur].neighbors[0] {
			if !reachable[nbr.nodeID] {
				reachable[nbr.nodeID] = true
				queue = append(queue, int(nbr.nodeID))
			}
		}
	}
	if reached != len(idxAuto.nodes) {
		t.Fatalf("reachability=%d/%d nodes from entry %d", reached, len(idxAuto.nodes), idxAuto.entry)
	}

	// 3. Recall@10 parity on clustered 768D queries (>= 0.970).
	var scratch vectorIndexSearchScratch
	type exactHit struct {
		nodeID int
		dist   float32
	}
	exact := make([]exactHit, len(baseRows))
	totalHits := 0
	for q := range queries {
		qVec := queries[q]
		qNorm := vectorNormSquared(qVec)
		prepared, err := prepareFloat32CosineQuery(qVec, qNorm)
		if err != nil {
			t.Fatalf("prepareFloat32CosineQuery: %v", err)
		}
		for i := range baseRows {
			exact[i] = exactHit{
				nodeID: i,
				dist:   vectorDistanceToFloat32NodeCosineUnchecked(prepared, &idxAuto.nodes[i]),
			}
		}
		sort.Slice(exact, func(i, j int) bool {
			if exact[i].dist != exact[j].dist {
				return exact[i].dist < exact[j].dist
			}
			return exact[i].nodeID < exact[j].nodeID
		})
		truth := make(map[int]struct{}, topK)
		for i := 0; i < topK; i++ {
			truth[exact[i].nodeID] = struct{}{}
		}
		got := idxAuto.searchCandidatesLocked(qVec, qNorm, &prepared, efSearch, &scratch)
		if len(got) > topK {
			got = got[:topK]
		}
		for _, c := range got {
			if _, ok := truth[c.nodeID]; ok {
				totalHits++
			}
		}
	}
	recall := float64(totalHits) / float64(numQueries*topK)
	t.Logf("Recall@10 on %dx%dD clustered vectors (M=%d, efC=%d, efS=%d): %.4f", rowsCount, dims, m, efConstruction, efSearch, recall)
	if recall < 0.970 {
		t.Fatalf("Recall@10=%.4f below 0.970 target", recall)
	}
}

func TestColumnGraphParallelHNSWRebuildCloseReopen(t *testing.T) {
	shape := columnGraphScalarU8QuantizedBenchShape1926{
		rows:           1200,
		dims:           128,
		m:              16,
		efConstruction: 100,
		topK:           10,
		efSearch:       100,
		queryOrdinal:   37,
		queryCount:     1,
	}
	qdefs := []QuantizedVectorIndexDefinition{
		columnGraphScalarU8AlphaQuantizedBenchIndexDefinition2845(),
		{
			Name:    "sq4_fast",
			Codec:   QuantizedVectorCodecSQ4,
			Version: 1,
		},
	}
	dir, d, col, def, rows := openColumnGraphScalarU8QuantizedBenchCollectionWithDefinitions2845(t, shape, qdefs)
	status, err := col.RebuildVectorIndex(def.Name)
	if err != nil {
		_ = d.Close()
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	if !status.Loaded || status.RebuildNeeded {
		_ = d.Close()
		t.Fatalf("status=%+v, want loaded", status)
	}
	before, err := col.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName: def.Name,
		Query:     rows[shape.queryOrdinal].vector,
		TopK:      shape.topK,
		EfSearch:  shape.efSearch,
	})
	if err != nil {
		_ = d.Close()
		t.Fatalf("SearchVectorIndex before reopen: %v", err)
	}
	if len(before.Results) != shape.topK {
		_ = d.Close()
		t.Fatalf("before reopen results=%d want %d", len(before.Results), shape.topK)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened := openCollectionCommandWALDB(t, dir)
	defer func() { _ = reopened.Close() }()
	reopenedCol, err := NewCollectionManager(reopened).OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}
	after, err := reopenedCol.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName: def.Name,
		Query:     rows[shape.queryOrdinal].vector,
		TopK:      shape.topK,
		EfSearch:  shape.efSearch,
	})
	if err != nil {
		t.Fatalf("SearchVectorIndex after reopen: %v", err)
	}
	if len(after.Results) != len(before.Results) {
		t.Fatalf("reopen result count=%d want %d", len(after.Results), len(before.Results))
	}
	for i := range before.Results {
		if string(after.Results[i].ID) != string(before.Results[i].ID) {
			t.Fatalf("reopen result[%d]=%q want %q", i, after.Results[i].ID, before.Results[i].ID)
		}
	}
}

func TestColumnGraphParallelHNSWBuildDuplicateReachability1200(t *testing.T) {
	const (
		rowsCount      = 1200
		m              = 16
		efConstruction = 100
	)
	def := VectorIndexDefinition{
		Name:           "embedding_graph",
		Field:          "embedding",
		Strategy:       VectorIndexStrategyColumnGraph,
		Metric:         VectorMetricCosine,
		Encoding:       VectorIndexEncodingFloat32,
		Dimensions:     2,
		M:              m,
		EfConstruction: efConstruction,
		EfSearch:       100,
	}
	ids := make([][]byte, rowsCount)
	vecs := make([][]float32, rowsCount)
	for i := 0; i < rowsCount; i++ {
		ids[i] = []byte(fmt.Sprintf("dup-%06d", i))
		vecs[i] = []float32{1, 1}
	}

	build := func(workers int) *columnGraphHNSWBuilder {
		t.Helper()
		idx, err := newColumnGraphHNSWBuilder(columnGraphHNSWBuildOptionsFromDefinition(def))
		if err != nil {
			t.Fatalf("newColumnGraphHNSWBuilder: %v", err)
		}
		idx.parallelReciprocalLinks = true
		idx.constructionWorkers = workers
		idx.nodes = make([]vectorIndexNode, 0, rowsCount)
		idx.nodeInvNorms = make([]float64, 0, rowsCount)
		if err := idx.insertVectorBatchLocked(ids, vecs); err != nil {
			t.Fatalf("insertVectorBatchLocked(workers=%d): %v", workers, err)
		}
		return idx
	}

	idx := build(0)
	defer idx.close()

	// Verify determinism across worker counts even when reachability repair runs.
	wantTopology := snapshotVectorIndexTopology4257(idx)
	for _, w := range []int{1, 4} {
		got := build(w)
		if !reflect.DeepEqual(snapshotVectorIndexTopology4257(got), wantTopology) {
			got.close()
			t.Fatalf("workers=%d changed duplicate-cohort topology", w)
		}
		got.close()
	}

	// Verify degree bounds, no self-loops/duplicates, and 1200/1200 layer-0 reachability from entry.
	for nodeID := range idx.nodes {
		node := &idx.nodes[nodeID]
		for layer, nbrs := range node.neighbors {
			limit := idx.maxNeighborsForLayer(layer)
			if len(nbrs) > limit {
				t.Fatalf("node %d layer %d degree=%d exceeds limit=%d", nodeID, layer, len(nbrs), limit)
			}
			seen := make(map[uint32]struct{}, len(nbrs))
			for _, nbr := range nbrs {
				if int(nbr.nodeID) >= len(idx.nodes) || int(nbr.nodeID) == nodeID {
					t.Fatalf("node %d layer %d invalid neighbor %d", nodeID, layer, nbr.nodeID)
				}
				if _, dup := seen[nbr.nodeID]; dup {
					t.Fatalf("node %d layer %d duplicate neighbor %d", nodeID, layer, nbr.nodeID)
				}
				seen[nbr.nodeID] = struct{}{}
			}
		}
	}

	reachable := make([]bool, len(idx.nodes))
	queue := []int{idx.entry}
	reachable[idx.entry] = true
	reached := 0
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		reached++
		for _, nbr := range idx.nodes[cur].neighbors[0] {
			if !reachable[nbr.nodeID] {
				reachable[nbr.nodeID] = true
				queue = append(queue, int(nbr.nodeID))
			}
		}
	}
	if reached != rowsCount {
		t.Fatalf("layer-0 reachability=%d/%d from entry %d", reached, rowsCount, idx.entry)
	}
}
