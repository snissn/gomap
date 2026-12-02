package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func makeDeterministicUnitOrRawVector(rng *rand.Rand, dims int, normalize bool) []float32 {
	v := make([]float32, dims)
	var sum float64
	for i := range v {
		val := float32(rng.NormFloat64())
		v[i] = val
		sum += float64(val) * float64(val)
	}
	if normalize && sum > 0 {
		inv := float32(1 / math.Sqrt(sum))
		for i := range v {
			v[i] *= inv
		}
	}
	return v
}

func exactDistanceToScore(metric VectorMetric, distance float32) float64 {
	switch metric {
	case VectorMetricCosine:
		return 1 - float64(distance)
	case VectorMetricL2:
		return -float64(distance)
	case VectorMetricInnerProduct:
		return -float64(distance)
	default:
		return -float64(distance)
	}
}

func makeOnlineJSONDoc(t *testing.T, id string, vec []float32, tag string) []byte {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"did":       id,
		"kind":      tag,
		"time_us":   int64(1),
		"embedding": vec,
	})
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	return raw
}

func makeOnlineBSONDoc(t *testing.T, id string, vec []float32, tag string) []byte {
	t.Helper()
	arr := make([]float64, len(vec))
	for i, v := range vec {
		arr[i] = float64(v)
	}
	raw, err := bson.Marshal(bson.D{
		{Key: "id", Value: id},
		{Key: "tag", Value: tag},
		{Key: "embedding", Value: arr},
	})
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	return raw
}

func openOnlineColumnGraphTestCollection(t *testing.T, dir string, metric VectorMetric, dims int, onlineDeltaMax int) (*backenddb.DB, *CollectionManager, *Collection, VectorIndexDefinition) {
	t.Helper()
	def := VectorIndexDefinition{
		Name:                  "embedding_graph",
		Field:                 "embedding",
		Metric:                metric,
		Dimensions:            dims,
		M:                     16,
		EfConstruction:        128,
		EfSearch:              64,
		Encoding:              VectorIndexEncodingFloat32,
		Strategy:              VectorIndexStrategyColumnGraph,
		OnlineDeltaMaxVectors: onlineDeltaMax,
	}
	_, d, col, outDef := openColumnGraphRebuildTestCollectionWithDefV2A(t, dir, def, nil)
	return d, col.manager, col, outDef
}

func TestOnlineVectorMetricsExactScoreParity(t *testing.T) {
	metrics := []VectorMetric{
		VectorMetricCosine,
		VectorMetricL2,
		VectorMetricInnerProduct,
	}
	for _, metric := range metrics {
		t.Run(metric.String(), func(t *testing.T) {
			dir := t.TempDir()
			d, mgr, col, def := openOnlineColumnGraphTestCollection(t, dir, metric, 4, 0)
			defer func() {
				_ = mgr.Close()
				_ = d.Close()
			}()

			vecs := []struct {
				id  string
				vec []float32
			}{
				// Include intentional exact score tie between doc-b and doc-a to verify (Score desc, ID asc) tie-breaking.
				{"doc-b", []float32{1, 2, 3, 4}},
				{"doc-a", []float32{1, 2, 3, 4}},
				{"doc-c", []float32{4, 3, 2, 1}},
				{"doc-d", []float32{-1, 0.5, 2, -0.5}},
				{"doc-e", []float32{0.25, 0.5, 0.75, 1.0}},
			}
			if metric != VectorMetricCosine {
				// Zero vector is valid for L2 and InnerProduct.
				vecs = append(vecs, struct {
					id  string
					vec []float32
				}{"doc-zero", []float32{0, 0, 0, 0}})
			}
			for _, item := range vecs {
				if _, err := col.Insert([]byte(item.id), makeOnlineJSONDoc(t, item.id, item.vec, "v1")); err != nil {
					t.Fatalf("Insert %s: %v", item.id, err)
				}
			}

			query := []float32{1, 2, 3, 4}
			verifyParity := func(phase string) {
				t.Helper()
				exact, err := col.SearchVectorsExact(query, VectorSearchOptions{
					Field:  def.Field,
					Metric: metric,
					TopK:   len(vecs),
				})
				if err != nil {
					t.Fatalf("%s SearchVectorsExact: %v", phase, err)
				}
				ann, err := col.SearchVectorIndex(VectorIndexSearchOptions{
					IndexName: def.Name,
					Query:     query,
					TopK:      len(vecs),
					EfSearch:  32,
				})
				if err != nil {
					t.Fatalf("%s SearchVectorIndex: %v", phase, err)
				}
				if len(ann.Results) != len(exact) {
					t.Fatalf("%s len(ann)=%d want %d", phase, len(ann.Results), len(exact))
				}
				for i := range exact {
					if string(ann.Results[i].ID) != string(exact[i].DocumentID) {
						t.Fatalf("%s rank %d id=%q want %q (ann=%+v exact=%+v)", phase, i, ann.Results[i].ID, exact[i].DocumentID, ann.Results, exact)
					}
					wantScore := exactDistanceToScore(metric, exact[i].Distance)
					if math.Abs(ann.Results[i].Score-wantScore) > 1e-4 {
						t.Fatalf("%s rank %d id=%q score=%g want %g (exact dist=%g)", phase, i, ann.Results[i].ID, ann.Results[i].Score, wantScore, exact[i].Distance)
					}
				}
			}

			// Phase 1: Online delta before compaction
			verifyParity("pre_compact_online_delta")

			// Phase 2: After CompactVectorIndex (persisted column_graph + hnsw_search_pack)
			compStats, err := col.CompactVectorIndex(context.Background(), def.Name)
			if err != nil {
				t.Fatalf("CompactVectorIndex: %v", err)
			}
			if !compStats.UsedColumnGraph || compStats.BaseRowsAfter != len(vecs) {
				t.Fatalf("compStats=%+v want UsedColumnGraph=true BaseRowsAfter=%d", compStats, len(vecs))
			}
			verifyParity("post_compact_column_graph")

			// Phase 3: Online update + insert on top of compacted base graph
			if _, err := col.Insert([]byte("doc-f"), makeOnlineJSONDoc(t, "doc-f", []float32{1.05, 2.0, 3.0, 4.0}, "v2")); err != nil {
				t.Fatalf("Insert doc-f: %v", err)
			}
			if _, _, err := col.Update([]byte("doc-c"), func(_ []byte) ([]byte, bool, error) {
				return makeOnlineJSONDoc(t, "doc-c", []float32{0.99, 2.01, 3.0, 4.0}, "v2"), true, nil
			}); err != nil {
				t.Fatalf("Update doc-c: %v", err)
			}
			if err := col.Delete([]byte("doc-b")); err != nil {
				t.Fatalf("Delete doc-b: %v", err)
			}
			verifyParity("post_mutation_online_hybrid")
		})
	}
}

func TestOnlineVectorRecallAt10AcrossMetricsAndCompaction(t *testing.T) {
	metrics := []VectorMetric{
		VectorMetricCosine,
		VectorMetricL2,
		VectorMetricInnerProduct,
	}
	const (
		dims       = 24
		baseCount  = 240
		queryCount = 20
		topK       = 10
	)
	for _, metric := range metrics {
		t.Run(metric.String(), func(t *testing.T) {
			rng := rand.New(rand.NewSource(42 + int64(metric)*1000))
			dir := t.TempDir()
			d, mgr, col, def := openOnlineColumnGraphTestCollection(t, dir, metric, dims, 4096)

			ids := make([][]byte, baseCount)
			docs := make([][]byte, baseCount)
			for i := 0; i < baseCount; i++ {
				id := fmt.Sprintf("doc-%04d", i)
				ids[i] = []byte(id)
				vec := makeDeterministicUnitOrRawVector(rng, dims, metric == VectorMetricCosine)
				docs[i] = makeOnlineJSONDoc(t, id, vec, "base")
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			queries := make([][]float32, queryCount)
			for q := range queries {
				queries[q] = makeDeterministicUnitOrRawVector(rng, dims, metric == VectorMetricCosine)
			}

			measureRecall := func(c *Collection, phase string, minRecall float64) {
				t.Helper()
				hits := 0
				total := 0
				for qi, q := range queries {
					exact, err := c.SearchVectorsExact(q, VectorSearchOptions{
						Field:  def.Field,
						Metric: metric,
						TopK:   topK,
					})
					if err != nil {
						t.Fatalf("%s q=%d exact: %v", phase, qi, err)
					}
					ann, err := c.SearchVectorIndex(VectorIndexSearchOptions{
						IndexName: def.Name,
						Query:     q,
						TopK:      topK,
						EfSearch:  96,
					})
					if err != nil {
						t.Fatalf("%s q=%d ann: %v", phase, qi, err)
					}
					exactSet := make(map[string]struct{}, len(exact))
					for _, r := range exact {
						exactSet[string(r.DocumentID)] = struct{}{}
					}
					for _, r := range ann.Results {
						if _, ok := exactSet[string(r.ID)]; ok {
							hits++
						}
					}
					total += len(exact)
				}
				recall := float64(hits) / float64(total)
				t.Logf("metric=%s phase=%s recall@%d=%.4f (%d/%d)", metric, phase, topK, recall, hits, total)
				if recall < minRecall {
					t.Fatalf("metric=%s phase=%s recall@%d=%.4f < %.2f", metric, phase, topK, recall, minRecall)
				}
			}

			// 1. Before compaction (online_delta)
			measureRecall(col, "pre_compact_delta", 0.99)

			// 2. Compact into immutable column_graph + hnsw_search_pack
			stats1, err := col.CompactVectorIndex(context.Background(), def.Name)
			if err != nil {
				t.Fatalf("CompactVectorIndex #1: %v", err)
			}
			if !stats1.UsedColumnGraph || stats1.BaseRowsAfter != baseCount {
				t.Fatalf("stats1=%+v", stats1)
			}
			measureRecall(col, "post_compact_1", 0.95)

			// 3. Apply online mutations (20 deletes, 20 updates, 30 fresh inserts)
			delIDs := make([][]byte, 20)
			for i := 0; i < 20; i++ {
				delIDs[i] = []byte(fmt.Sprintf("doc-%04d", i))
			}
			if _, err := col.DeleteBatch(delIDs); err != nil {
				t.Fatalf("DeleteBatch: %v", err)
			}
			for i := 20; i < 40; i++ {
				id := fmt.Sprintf("doc-%04d", i)
				vec := makeDeterministicUnitOrRawVector(rng, dims, metric == VectorMetricCosine)
				if _, _, err := col.Update([]byte(id), func(_ []byte) ([]byte, bool, error) {
					return makeOnlineJSONDoc(t, id, vec, "updated"), true, nil
				}); err != nil {
					t.Fatalf("Update %s: %v", id, err)
				}
			}
			for i := baseCount; i < baseCount+30; i++ {
				id := fmt.Sprintf("doc-%04d", i)
				vec := makeDeterministicUnitOrRawVector(rng, dims, metric == VectorMetricCosine)
				if _, err := col.Insert([]byte(id), makeOnlineJSONDoc(t, id, vec, "fresh")); err != nil {
					t.Fatalf("Insert %s: %v", id, err)
				}
			}
			measureRecall(col, "post_online_mutations", 0.95)

			// 4. Close + reopen durability WITHOUT rebuilding
			if err := d.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}
			if err := mgr.Close(); err != nil {
				t.Fatalf("mgr.Close: %v", err)
			}
			if err := d.Close(); err != nil {
				t.Fatalf("d.Close: %v", err)
			}

			d2 := openCollectionCommandWALDB(t, dir)
			mgr2 := NewCollectionManager(d2)
			defer func() {
				_ = mgr2.Close()
				_ = d2.Close()
			}()
			col2, err := mgr2.OpenCollection("docs")
			if err != nil {
				t.Fatalf("OpenCollection reopen: %v", err)
			}
			measureRecall(col2, "post_reopen_online_hybrid", 0.95)

			// 5. Second compaction folds all online deltas & clears tombstones
			stats2, err := col2.CompactVectorIndex(context.Background(), def.Name)
			if err != nil {
				t.Fatalf("CompactVectorIndex #2: %v", err)
			}
			wantRows := baseCount - 20 + 30
			if !stats2.UsedColumnGraph || stats2.BaseRowsAfter != wantRows || stats2.DeltaRowsAfter != 0 || stats2.TombstonesCleared != 40 {
				t.Fatalf("stats2=%+v want UsedColumnGraph=true BaseRowsAfter=%d DeltaRowsAfter=0 TombstonesCleared=40", stats2, wantRows)
			}
			measureRecall(col2, "post_compact_2", 0.95)
		})
	}
}

func TestOnlineVectorFormatsJSONTemplateV1BSON(t *testing.T) {
	type formatCase struct {
		name    string
		options CollectionOptions
		makeDoc func(t *testing.T, id string, vec []float32, tag string) []byte
	}
	cases := []formatCase{
		{
			name:    "json",
			options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			makeDoc: makeOnlineJSONDoc,
		},
		{
			name:    "template-v1",
			options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
			makeDoc: func(t *testing.T, id string, vec []float32, tag string) []byte {
				t.Helper()
				var enc TemplateV1Encoder
				raw := makeOnlineJSONDoc(t, id, vec, tag)
				out, err := enc.EncodeDocumentJSON(raw)
				if err != nil {
					t.Fatalf("TemplateV1Encoder.EncodeDocumentJSON: %v", err)
				}
				return out
			},
		},
		{
			name:    "bson",
			options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
			makeDoc: makeOnlineBSONDoc,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			d, err := backenddb.Open(backenddb.Options{Dir: dir})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			mgr := NewCollectionManager(d)
			def := VectorIndexDefinition{
				Name:       "emb_l2",
				Field:      "embedding",
				Metric:     VectorMetricL2,
				Dimensions: 3,
				Strategy:   VectorIndexStrategyColumnGraph,
			}
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:          "items",
				Options:       tc.options,
				VectorIndexes: []VectorIndexDefinition{def},
			}); err != nil {
				_ = mgr.Close()
				_ = d.Close()
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("items")
			if err != nil {
				_ = mgr.Close()
				_ = d.Close()
				t.Fatalf("OpenCollection: %v", err)
			}

			// Insert + InsertBatch
			if _, err := col.Insert([]byte("d1"), tc.makeDoc(t, "d1", []float32{1, 0, 0}, "a")); err != nil {
				t.Fatalf("Insert d1: %v", err)
			}
			if _, err := col.InsertBatch(
				[][]byte{[]byte("d2"), []byte("d3")},
				[][]byte{
					tc.makeDoc(t, "d2", []float32{0, 1, 0}, "b"),
					tc.makeDoc(t, "d3", []float32{0, 0, 1}, "c"),
				},
			); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			// Immediate visibility via SearchVectorIndex & SearchVectorIndexWithBuffer
			resp, err := col.SearchVectorIndex(VectorIndexSearchOptions{
				IndexName:        def.Name,
				Query:            []float32{0, 1, 0},
				TopK:             1,
				IncludeDocuments: true,
			})
			if err != nil {
				t.Fatalf("SearchVectorIndex: %v", err)
			}
			if resp.Path != VectorIndexSearchPathOnlineDelta || len(resp.Results) != 1 || string(resp.Results[0].ID) != "d2" || len(resp.Results[0].Document) == 0 {
				t.Fatalf("resp=%+v want online_delta with d2 and document", resp)
			}

			var buf VectorIndexSearchBuffer
			bufResp, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
				IndexName: def.Name,
				Query:     []float32{0, 0, 1},
				TopK:      1,
			}, &buf)
			if err != nil {
				t.Fatalf("SearchVectorIndexWithBuffer: %v", err)
			}
			if len(bufResp.Results) != 1 || string(bufResp.Results[0].ID) != "d3" {
				t.Fatalf("bufResp=%+v want d3", bufResp)
			}

			// Update + Delete immediate visibility
			if _, _, err := col.Update([]byte("d1"), func(_ []byte) ([]byte, bool, error) {
				return tc.makeDoc(t, "d1", []float32{0, 0, 1}, "updated"), true, nil
			}); err != nil {
				t.Fatalf("Update d1: %v", err)
			}
			if err := col.Delete([]byte("d3")); err != nil {
				t.Fatalf("Delete d3: %v", err)
			}
			respAfter, err := col.SearchVectorIndex(VectorIndexSearchOptions{
				IndexName: def.Name,
				Query:     []float32{0, 0, 1},
				TopK:      2,
			})
			if err != nil {
				t.Fatalf("SearchVectorIndex after update/delete: %v", err)
			}
			if len(respAfter.Results) != 2 || string(respAfter.Results[0].ID) != "d1" || string(respAfter.Results[1].ID) != "d2" {
				t.Fatalf("respAfter=%+v want [d1, d2] (d3 deleted)", respAfter.Results)
			}

			// CompactVectorIndex in-place delta compaction (no column asset backing)
			compStats, err := col.CompactVectorIndex(context.Background(), def.Name)
			if err != nil {
				t.Fatalf("CompactVectorIndex: %v", err)
			}
			if compStats.UsedColumnGraph || compStats.DeltaRowsAfter != 2 {
				t.Fatalf("compStats=%+v want UsedColumnGraph=false DeltaRowsAfter=2", compStats)
			}

			// Reopen durability
			if err := d.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}
			if err := mgr.Close(); err != nil {
				t.Fatalf("mgr.Close: %v", err)
			}
			if err := d.Close(); err != nil {
				t.Fatalf("d.Close: %v", err)
			}

			d2, err := backenddb.Open(backenddb.Options{Dir: dir})
			if err != nil {
				t.Fatalf("Open reopen: %v", err)
			}
			mgr2 := NewCollectionManager(d2)
			defer func() {
				_ = mgr2.Close()
				_ = d2.Close()
			}()
			col2, err := mgr2.OpenCollection("items")
			if err != nil {
				t.Fatalf("OpenCollection reopen: %v", err)
			}
			reopenResp, err := col2.SearchVectorIndex(VectorIndexSearchOptions{
				IndexName: def.Name,
				Query:     []float32{0, 0, 1},
				TopK:      2,
			})
			if err != nil {
				t.Fatalf("SearchVectorIndex reopen: %v", err)
			}
			if len(reopenResp.Results) != 2 || string(reopenResp.Results[0].ID) != "d1" || string(reopenResp.Results[1].ID) != "d2" {
				t.Fatalf("reopenResp=%+v want [d1, d2]", reopenResp.Results)
			}
		})
	}
}

func TestOnlineVectorTombstoneConnectivity(t *testing.T) {
	rng := rand.New(rand.NewSource(999))
	dir := t.TempDir()
	const (
		dims      = 16
		totalDocs = 120
		topK      = 10
	)
	d, mgr, col, def := openOnlineColumnGraphTestCollection(t, dir, VectorMetricCosine, dims, 4096)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	ids := make([][]byte, totalDocs)
	docs := make([][]byte, totalDocs)
	for i := 0; i < totalDocs; i++ {
		id := fmt.Sprintf("node-%03d", i)
		ids[i] = []byte(id)
		vec := makeDeterministicUnitOrRawVector(rng, dims, true)
		docs[i] = makeOnlineJSONDoc(t, id, vec, "base")
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, err := col.CompactVectorIndex(context.Background(), def.Name); err != nil {
		t.Fatalf("CompactVectorIndex: %v", err)
	}

	// Delete 50% of the base graph nodes (including ordinal 0 / entry node!).
	deleted := make(map[string]struct{}, totalDocs/2)
	delBatch := make([][]byte, 0, totalDocs/2)
	for i := 0; i < totalDocs; i += 2 {
		id := fmt.Sprintf("node-%03d", i)
		deleted[id] = struct{}{}
		delBatch = append(delBatch, []byte(id))
	}
	if _, err := col.DeleteBatch(delBatch); err != nil {
		t.Fatalf("DeleteBatch: %v", err)
	}

	hits := 0
	total := 0
	for q := 0; q < 15; q++ {
		query := makeDeterministicUnitOrRawVector(rng, dims, true)
		exact, err := col.SearchVectorsExact(query, VectorSearchOptions{
			Field:  def.Field,
			Metric: VectorMetricCosine,
			TopK:   topK,
		})
		if err != nil {
			t.Fatalf("exact: %v", err)
		}
		ann, err := col.SearchVectorIndex(VectorIndexSearchOptions{
			IndexName: def.Name,
			Query:     query,
			TopK:      topK,
			EfSearch:  64,
		})
		if err != nil {
			t.Fatalf("ann: %v", err)
		}
		exactSet := make(map[string]struct{}, len(exact))
		for _, r := range exact {
			exactSet[string(r.DocumentID)] = struct{}{}
		}
		for _, r := range ann.Results {
			if _, isDel := deleted[string(r.ID)]; isDel {
				t.Fatalf("tombstoned doc %q leaked into results!", r.ID)
			}
			if _, ok := exactSet[string(r.ID)]; ok {
				hits++
			}
		}
		total += len(exact)
	}
	recall := float64(hits) / float64(total)
	t.Logf("tombstone 50%% deletion connectivity recall@%d=%.4f (%d/%d)", topK, recall, hits, total)
	if recall < 0.95 {
		t.Fatalf("tombstone connectivity recall@%d=%.4f < 0.95", topK, recall)
	}
}

func TestOnlineVectorAutoCompactionAndConcurrentWritesRace(t *testing.T) {
	dir := t.TempDir()
	const dims = 8
	// Small OnlineDeltaMaxVectors=16 so auto-compaction triggers during writes.
	d, mgr, col, def := openOnlineColumnGraphTestCollection(t, dir, VectorMetricInnerProduct, dims, 16)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	// Seed 10 docs and trigger hydration.
	for i := 0; i < 10; i++ {
		id := fmt.Sprintf("seed-%02d", i)
		vec := []float32{float32(i + 1), 1, 0, 0, 0, 0, 0, 0}
		if _, err := col.Insert([]byte(id), makeOnlineJSONDoc(t, id, vec, "seed")); err != nil {
			t.Fatalf("Insert %s: %v", id, err)
		}
	}
	if _, err := col.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName: def.Name,
		Query:     []float32{1, 1, 0, 0, 0, 0, 0, 0},
		TopK:      5,
	}); err != nil {
		t.Fatalf("initial search: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 64)

	// Concurrent readers
	for r := 0; r < 3; r++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			var buf VectorIndexSearchBuffer
			q := []float32{float32(worker + 1), 1, 0.5, 0, 0, 0, 0, 0}
			for iter := 0; iter < 30; iter++ {
				if _, err := col.SearchVectorIndex(VectorIndexSearchOptions{
					IndexName: def.Name,
					Query:     q,
					TopK:      5,
				}); err != nil {
					errCh <- fmt.Errorf("reader %d search: %w", worker, err)
					return
				}
				if _, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
					IndexName: def.Name,
					Query:     q,
					TopK:      5,
				}, &buf); err != nil {
					errCh <- fmt.Errorf("reader %d buffered search: %w", worker, err)
					return
				}
			}
		}(r)
	}

	// Concurrent writer triggering auto-compaction
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 24; i++ {
			id := fmt.Sprintf("live-%02d", i)
			vec := []float32{float32(i + 2), 0.5, 1, 0, 0, 0, 0, 0}
			if _, err := col.Insert([]byte(id), makeOnlineJSONDoc(t, id, vec, "live")); err != nil {
				errCh <- fmt.Errorf("writer insert %s: %w", id, err)
				return
			}
		}
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Explicit final compaction + clean close (ensures zero goroutine leaks under -race)
	if _, err := col.CompactVectorIndex(context.Background(), def.Name); err != nil {
		t.Fatalf("final CompactVectorIndex: %v", err)
	}
}

func TestOnlineVectorWaveB3FilterHooks(t *testing.T) {
	dir := t.TempDir()
	d, mgr, col, def := openOnlineColumnGraphTestCollection(t, dir, VectorMetricCosine, 3, 4096)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	if _, err := col.InsertBatch(
		[][]byte{[]byte("a"), []byte("b"), []byte("e"), []byte("f"), []byte("g"), []byte("h")},
		[][]byte{
			makeOnlineJSONDoc(t, "a", []float32{1, 0, 0}, "base"),
			makeOnlineJSONDoc(t, "b", []float32{0, 1, 0}, "base"),
			makeOnlineJSONDoc(t, "e", []float32{0, 0, 1}, "base"),
			makeOnlineJSONDoc(t, "f", []float32{0.5, 0.5, 0}, "base"),
			makeOnlineJSONDoc(t, "g", []float32{0, 0.5, 0.5}, "base"),
			makeOnlineJSONDoc(t, "h", []float32{0.5, 0, 0.5}, "base"),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, err := col.CompactVectorIndex(context.Background(), def.Name); err != nil {
		t.Fatalf("CompactVectorIndex: %v", err)
	}
	if err := col.Delete([]byte("a")); err != nil {
		t.Fatalf("Delete a: %v", err)
	}
	if _, err := col.Insert([]byte("c"), makeOnlineJSONDoc(t, "c", []float32{0.9, 0.1, 0}, "delta")); err != nil {
		t.Fatalf("Insert c: %v", err)
	}
	if _, err := col.Insert([]byte("d"), makeOnlineJSONDoc(t, "d", []float32{0.8, 0.2, 0}, "delta")); err != nil {
		t.Fatalf("Insert d: %v", err)
	}

	snap, _, err := col.onlineVectorSnapshot(def.Name)
	if err != nil {
		t.Fatalf("onlineVectorSnapshot: %v", err)
	}
	if snap == nil || snap.TombstoneCount() != 1 || snap.DeltaLiveCount() != 2 {
		t.Fatalf("snap=%+v want TombstoneCount=1 DeltaLiveCount=2", snap)
	}
	// Filter delta vectors to only "d" (Wave B3 allowDoc hook)
	filtered, err := snap.ScoreDeltaFiltered([]float32{1, 0, 0}, 5, func(docID []byte) bool {
		return string(docID) == "d"
	})
	if err != nil {
		t.Fatalf("ScoreDeltaFiltered: %v", err)
	}
	if len(filtered) != 1 || string(filtered[0].ID) != "d" {
		t.Fatalf("filtered=%+v want only d", filtered)
	}
	// Verify fail-closed on unknown index
	if _, _, err := col.onlineVectorSnapshot("does_not_exist"); !errors.Is(err, ErrIndexNotFound) {
		t.Fatalf("unknown index err=%v want ErrIndexNotFound", err)
	}
}
