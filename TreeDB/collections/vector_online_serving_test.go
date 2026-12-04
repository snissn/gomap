package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
					wantScore := exactDistanceToScore(metric, exact[i].Distance)
					if math.Abs(ann.Results[i].Score-wantScore) > 1e-4 {
						t.Fatalf("%s rank %d id=%q score=%g want %g (exact dist=%g)", phase, i, ann.Results[i].ID, ann.Results[i].Score, wantScore, exact[i].Distance)
					}
					if phase != "post_compact_column_graph" && string(ann.Results[i].ID) != string(exact[i].DocumentID) {
						t.Fatalf("%s rank %d id=%q want %q (ann=%+v exact=%+v)", phase, i, ann.Results[i].ID, exact[i].DocumentID, ann.Results, exact)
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
				}); err != nil && !errors.Is(err, ErrVectorIndexSearchUnavailable) {
					errCh <- fmt.Errorf("reader %d search: %w", worker, err)
					return
				}
				if _, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
					IndexName: def.Name,
					Query:     q,
					TopK:      5,
				}, &buf); err != nil && !errors.Is(err, ErrVectorIndexSearchUnavailable) {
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

func TestOnlineVectorBoundedDeltaWithoutColumnAssets(t *testing.T) {
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	mgr := NewCollectionManager(d)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()
	def := VectorIndexDefinition{
		Name:                  "emb_bounded",
		Field:                 "embedding",
		Metric:                VectorMetricCosine,
		Dimensions:            2,
		Strategy:              VectorIndexStrategyColumnGraph,
		OnlineDeltaMaxVectors: 2,
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:          "items",
		Options:       CollectionOptions{DocumentFormat: DocumentFormatJSON},
		VectorIndexes: []VectorIndexDefinition{def},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Insert 2 docs (within OnlineDeltaMaxVectors=2): immediately searchable.
	for i := 0; i < 2; i++ {
		id := fmt.Sprintf("d%d", i)
		if _, err := col.Insert([]byte(id), makeOnlineJSONDoc(t, id, []float32{float32(i + 1), 1}, "ok")); err != nil {
			t.Fatalf("Insert %s: %v", id, err)
		}
	}
	resp, err := col.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName: def.Name,
		Query:     []float32{1, 1},
		TopK:      2,
	})
	if err != nil || len(resp.Results) != 2 {
		t.Fatalf("SearchVectorIndex within bound resp=%+v err=%v", resp, err)
	}
	snap, _, err := col.onlineVectorSnapshot(def.Name)
	if err != nil || snap == nil || snap.DeltaLiveCount() != 2 {
		t.Fatalf("snap=%+v err=%v want DeltaLiveCount=2", snap, err)
	}

	// Insert 3rd and 4th docs exceeding OnlineDeltaMaxVectors=2 without physical
	// typed-column asset support: Go-heap delta MUST NOT exceed OnlineDeltaMaxVectors.
	for i := 2; i < 4; i++ {
		id := fmt.Sprintf("d%d", i)
		if _, err := col.Insert([]byte(id), makeOnlineJSONDoc(t, id, []float32{float32(i + 1), 1}, "over")); err != nil {
			t.Fatalf("Insert %s: %v", id, err)
		}
	}
	snapOver, _, err := col.onlineVectorSnapshot(def.Name)
	if err != nil || snapOver == nil {
		t.Fatalf("onlineVectorSnapshot overflow: snap=%+v err=%v", snapOver, err)
	}
	if snapOver.DeltaLiveCount() > def.OnlineDeltaMaxVectors {
		t.Fatalf("DeltaLiveCount=%d exceeded OnlineDeltaMaxVectors=%d", snapOver.DeltaLiveCount(), def.OnlineDeltaMaxVectors)
	}
	if !snapOver.overflowed {
		t.Fatalf("expected overflowed=true after exceeding OnlineDeltaMaxVectors without physical assets")
	}
	if _, err := col.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName: def.Name,
		Query:     []float32{1, 1},
		TopK:      2,
	}); !errors.Is(err, ErrVectorIndexSearchUnavailable) {
		t.Fatalf("SearchVectorIndex on overflow err=%v want ErrVectorIndexSearchUnavailable", err)
	}

	// Also verify fresh reopen with 4 docs > OnlineDeltaMaxVectors=2 never retains >2 vectors on heap.
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	_ = mgr.Close()
	_ = d.Close()

	d2, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("reopen: %v", err)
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
	snap2, _, err := col2.onlineVectorSnapshot(def.Name)
	if err != nil || snap2 == nil {
		t.Fatalf("reopen onlineVectorSnapshot: snap=%+v err=%v", snap2, err)
	}
	if snap2.DeltaLiveCount() > def.OnlineDeltaMaxVectors || !snap2.overflowed {
		t.Fatalf("reopen snap=%+v want overflowed=true and DeltaLiveCount<=%d", snap2, def.OnlineDeltaMaxVectors)
	}
}

func TestOnlineVectorHydrationPreservesConcurrentMutationsRace(t *testing.T) {
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	mgr := NewCollectionManager(d)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()
	def := VectorIndexDefinition{
		Name:       "emb_race",
		Field:      "embedding",
		Metric:     VectorMetricCosine,
		Dimensions: 4,
		Strategy:   VectorIndexStrategyColumnGraph,
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:          "items",
		Options:       CollectionOptions{DocumentFormat: DocumentFormatJSON},
		VectorIndexes: []VectorIndexDefinition{def},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	// Seed initial docs without hydrating yet.
	for i := 0; i < 40; i++ {
		id := fmt.Sprintf("seed-%03d", i)
		if _, err := col.Insert([]byte(id), makeOnlineJSONDoc(t, id, []float32{1, float32(i+1) * 0.01, 0, 0}, "seed")); err != nil {
			t.Fatalf("Insert %s: %v", id, err)
		}
	}

	// Race initial hydration against concurrent writes!
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 30; i++ {
			id := fmt.Sprintf("live-%03d", i)
			_, _ = col.Insert([]byte(id), makeOnlineJSONDoc(t, id, []float32{0, 0, 1, float32(i+1) * 0.01}, "live"))
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			_, _ = col.SearchVectorIndex(VectorIndexSearchOptions{
				IndexName: def.Name,
				Query:     []float32{0, 0, 1, 0.3},
				TopK:      10,
			})
		}
	}()
	wg.Wait()

	// After both goroutines complete, every single live-000..live-029 doc MUST be visible!
	resp, err := col.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName: def.Name,
		Query:     []float32{0, 0, 1, 0.3},
		TopK:      70,
	})
	if err != nil {
		t.Fatalf("final SearchVectorIndex: %v", err)
	}
	if len(resp.Results) != 70 {
		t.Fatalf("final results=%d want 70 (40 seed + 30 concurrent live; lost mutations!)", len(resp.Results))
	}
}

func TestOnlineVectorDocumentFetchOptionsProjection(t *testing.T) {
	dir := t.TempDir()
	d, mgr, col, def := openOnlineColumnGraphTestCollection(t, dir, VectorMetricCosine, 3, 4096)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	if _, err := col.Insert([]byte("doc-a"), makeOnlineJSONDoc(t, "doc-a", []float32{1, 0, 0}, "alpha")); err != nil {
		t.Fatalf("Insert doc-a: %v", err)
	}

	checkProjection := func(phase string, wantPath VectorIndexSearchPath) {
		t.Helper()
		resp, err := col.SearchVectorIndex(VectorIndexSearchOptions{
			IndexName:        def.Name,
			Query:            []float32{1, 0, 0},
			TopK:             1,
			IncludeDocuments: true,
			DocumentFetchOptions: DocumentFetchOptions{
				IncludePaths: []string{"kind"},
			},
		})
		if err != nil {
			t.Fatalf("%s SearchVectorIndex IncludePaths: %v", phase, err)
		}
		if resp.Path != wantPath || len(resp.Results) != 1 {
			t.Fatalf("%s resp path=%q results=%d want %q/1", phase, resp.Path, len(resp.Results), wantPath)
		}
		var obj map[string]any
		if err := json.Unmarshal(resp.Results[0].Document, &obj); err != nil {
			t.Fatalf("%s unmarshal projected doc %q: %v", phase, resp.Results[0].Document, err)
		}
		if _, hasKind := obj["kind"]; !hasKind {
			t.Fatalf("%s projected doc %q missing included field kind", phase, resp.Results[0].Document)
		}
		if _, hasEmbedding := obj["embedding"]; hasEmbedding {
			t.Fatalf("%s projected doc %q unexpectedly contains non-included field embedding", phase, resp.Results[0].Document)
		}

		// Also verify ExcludePaths
		respExcl, err := col.SearchVectorIndex(VectorIndexSearchOptions{
			IndexName:        def.Name,
			Query:            []float32{1, 0, 0},
			TopK:             1,
			IncludeDocuments: true,
			DocumentFetchOptions: DocumentFetchOptions{
				ExcludePaths: []string{"embedding"},
			},
		})
		if err != nil {
			t.Fatalf("%s SearchVectorIndex ExcludePaths: %v", phase, err)
		}
		var objExcl map[string]any
		if err := json.Unmarshal(respExcl.Results[0].Document, &objExcl); err != nil {
			t.Fatalf("%s unmarshal excluded doc %q: %v", phase, respExcl.Results[0].Document, err)
		}
		if _, hasEmbedding := objExcl["embedding"]; hasEmbedding {
			t.Fatalf("%s excluded doc %q unexpectedly contains excluded field embedding", phase, respExcl.Results[0].Document)
		}
		if _, hasKind := objExcl["kind"]; !hasKind {
			t.Fatalf("%s excluded doc %q missing non-excluded field kind", phase, respExcl.Results[0].Document)
		}
	}

	// 1. online_delta path (pre-compaction)
	checkProjection("online_delta", VectorIndexSearchPathOnlineDelta)

	// 2. Compact + mutate -> online_hybrid_hnsw path
	if _, err := col.CompactVectorIndex(context.Background(), def.Name); err != nil {
		t.Fatalf("CompactVectorIndex: %v", err)
	}
	if _, err := col.Insert([]byte("doc-b"), makeOnlineJSONDoc(t, "doc-b", []float32{0.99, 0.01, 0}, "beta")); err != nil {
		t.Fatalf("Insert doc-b: %v", err)
	}
	checkProjection("online_hybrid_hnsw", VectorIndexSearchPathOnlineHybridHNSW)
}

func TestOnlineVectorInvalidReplacementRemovesStaleSlot(t *testing.T) {
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	mgr := NewCollectionManager(d)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()
	def := VectorIndexDefinition{
		Name:       "emb_cosine",
		Field:      "embedding",
		Metric:     VectorMetricCosine,
		Dimensions: 2,
		Strategy:   VectorIndexStrategyColumnGraph,
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:          "items",
		Options:       CollectionOptions{DocumentFormat: DocumentFormatJSON},
		VectorIndexes: []VectorIndexDefinition{def},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	if _, err := col.Insert([]byte("doc-a"), makeOnlineJSONDoc(t, "doc-a", []float32{1, 0}, "v1")); err != nil {
		t.Fatalf("Insert doc-a: %v", err)
	}
	if _, err := col.Insert([]byte("doc-b"), makeOnlineJSONDoc(t, "doc-b", []float32{0, 1}, "v1")); err != nil {
		t.Fatalf("Insert doc-b: %v", err)
	}
	// Hydrate via initial search.
	resp, err := col.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName: def.Name,
		Query:     []float32{1, 0},
		TopK:      2,
	})
	if err != nil || len(resp.Results) != 2 || string(resp.Results[0].ID) != "doc-a" {
		t.Fatalf("initial search resp=%+v err=%v", resp, err)
	}

	// Replace doc-a with wrong-dimension vector [99]: must remove stale slot!
	if _, _, err := col.Update([]byte("doc-a"), func(_ []byte) ([]byte, bool, error) {
		return makeOnlineJSONDoc(t, "doc-a", []float32{99}, "wrong-dim"), true, nil
	}); err != nil {
		t.Fatalf("Update doc-a wrong-dim: %v", err)
	}
	resp2, err := col.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName: def.Name,
		Query:     []float32{1, 0},
		TopK:      2,
	})
	if err != nil {
		t.Fatalf("search after wrong-dim update: %v", err)
	}
	if len(resp2.Results) != 1 || string(resp2.Results[0].ID) != "doc-b" {
		t.Fatalf("after wrong-dim replacement results=%+v want only doc-b", resp2.Results)
	}

	// Replace doc-b with zero-magnitude cosine vector [0, 0]: must remove stale slot!
	if _, _, err := col.Update([]byte("doc-b"), func(_ []byte) ([]byte, bool, error) {
		return makeOnlineJSONDoc(t, "doc-b", []float32{0, 0}, "zero-norm"), true, nil
	}); err != nil {
		t.Fatalf("Update doc-b zero-norm: %v", err)
	}
	resp3, err := col.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName: def.Name,
		Query:     []float32{1, 0},
		TopK:      2,
	})
	if err != nil {
		t.Fatalf("search after zero-norm update: %v", err)
	}
	if len(resp3.Results) != 0 {
		t.Fatalf("after zero-norm replacement results=%+v want 0 results", resp3.Results)
	}
}

func TestOnlineVectorExactEqualitySmallUpdateReopen(t *testing.T) {
	dir := t.TempDir()
	d, mgr, col, def := openOnlineColumnGraphTestCollection(t, dir, VectorMetricCosine, 3, 4096)

	for _, item := range []struct {
		id  string
		vec []float32
	}{
		{"doc-a", []float32{1, 0, 0}},
		{"doc-b", []float32{0, 1, 0}},
		{"doc-c", []float32{0, 0, 1}},
		{"doc-d", []float32{0.5, 0.5, 0}},
		{"doc-e", []float32{0, 0.5, 0.5}},
		{"doc-f", []float32{0.5, 0, 0.5}},
	} {
		if _, err := col.Insert([]byte(item.id), makeOnlineJSONDoc(t, item.id, item.vec, "v1")); err != nil {
			t.Fatalf("Insert %s: %v", item.id, err)
		}
	}
	if _, err := col.CompactVectorIndex(context.Background(), def.Name); err != nil {
		t.Fatalf("CompactVectorIndex: %v", err)
	}

	// Small score-changing update (1e-6 component delta): MUST NOT be treated as unchanged on reopen!
	if _, _, err := col.Update([]byte("doc-a"), func(_ []byte) ([]byte, bool, error) {
		return makeOnlineJSONDoc(t, "doc-a", []float32{1, 1e-6, 0}, "v2"), true, nil
	}); err != nil {
		t.Fatalf("Update doc-a: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	_ = mgr.Close()
	_ = d.Close()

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
	snap, _, err := col2.onlineVectorSnapshot(def.Name)
	if err != nil {
		t.Fatalf("onlineVectorSnapshot reopen: %v", err)
	}
	if snap == nil || snap.TombstoneCount() != 1 || snap.DeltaLiveCount() != 1 {
		t.Fatalf("reopen snap=%+v want TombstoneCount=1 DeltaLiveCount=1 for 1e-6 cosine update", snap)
	}
}

func TestOnlineVectorDeltaRejectsQuantizedQueryModes(t *testing.T) {
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	mgr := NewCollectionManager(d)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()
	def := VectorIndexDefinition{
		Name:       "emb_q",
		Field:      "embedding",
		Metric:     VectorMetricCosine,
		Dimensions: 3,
		Strategy:   VectorIndexStrategyColumnGraph,
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:          "items",
		Options:       CollectionOptions{DocumentFormat: DocumentFormatJSON},
		VectorIndexes: []VectorIndexDefinition{def},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("d1"), makeOnlineJSONDoc(t, "d1", []float32{1, 0, 0}, "v1")); err != nil {
		t.Fatalf("Insert d1: %v", err)
	}

	for _, mode := range []VectorIndexQueryMode{VectorIndexQueryModeQuantizedOnly, VectorIndexQueryModeQuantizedRerank} {
		resp, err := col.SearchVectorIndex(VectorIndexSearchOptions{
			IndexName:          def.Name,
			Query:              []float32{1, 0, 0},
			TopK:               1,
			QueryMode:          mode,
			QuantizedIndexName: "q_scalar_u8",
		})
		if !errors.Is(err, ErrVectorIndexSearchUnavailable) {
			t.Fatalf("mode=%q err=%v want ErrVectorIndexSearchUnavailable (never substitute exact float32)", mode, err)
		}
		if len(resp.Results) != 0 || resp.Path != "" {
			t.Fatalf("mode=%q resp=%+v want empty fail-closed response", mode, resp)
		}
	}
}

func TestOnlineVectorHybridMissingBasePackFailsClosed(t *testing.T) {
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	mgr := NewCollectionManager(d)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()
	def := VectorIndexDefinition{
		Name:       "emb_hybrid_fc",
		Field:      "embedding",
		Metric:     VectorMetricCosine,
		Dimensions: 3,
		Strategy:   VectorIndexStrategyColumnGraph,
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:          "items",
		Options:       CollectionOptions{DocumentFormat: DocumentFormatJSON},
		VectorIndexes: []VectorIndexDefinition{def},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Simulate an online snapshot referencing a base generation with live rows
	// whose base hnsw_search_pack cannot be opened.
	st := newOnlineVectorIndexState(def)
	st.mu.Lock()
	st.baseGraphGeneration = 42
	st.baseRowCount = 5
	st.upsertLocked([]byte("delta-only"), []float32{1, 0, 0}, false)
	st.hydrated = true
	snap := st.publishLocked()
	st.mu.Unlock()

	resp, err := col.searchVectorIndexOnlineHybrid(VectorIndexSearchOptions{
		IndexName: def.Name,
		Query:     []float32{1, 0, 0},
		TopK:      1,
	}, snap)
	if !errors.Is(err, ErrVectorIndexSearchUnavailable) {
		t.Fatalf("missing base pack err=%v want ErrVectorIndexSearchUnavailable", err)
	}
	if resp.Status.Loaded || resp.Status.Reason != VectorIndexReasonColumnGraphAssetMismatch || len(resp.Results) != 0 {
		t.Fatalf("missing base pack resp=%+v want fail-closed Loaded=false AssetMismatch", resp)
	}
}

func TestOnlineVectorHybridPinsBaseGraphGeneration(t *testing.T) {
	dir := t.TempDir()
	d, mgr, col, def := openOnlineColumnGraphTestCollection(t, dir, VectorMetricCosine, 3, 4096)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	if _, err := col.InsertBatch(
		[][]byte{[]byte("doc-a"), []byte("doc-b"), []byte("doc-c")},
		[][]byte{
			makeOnlineJSONDoc(t, "doc-a", []float32{1, 0, 0}, "v1"),
			makeOnlineJSONDoc(t, "doc-b", []float32{0, 1, 0}, "v1"),
			makeOnlineJSONDoc(t, "doc-c", []float32{0, 0, 1}, "v1"),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, err := col.CompactVectorIndex(context.Background(), def.Name); err != nil {
		t.Fatalf("CompactVectorIndex: %v", err)
	}

	// Construct a stale snapshot with a mismatched baseGraphGeneration and bogus
	// tombstones on ordinal 0..2. Calling searchVectorIndexOnlineHybrid MUST
	// detect openedGen != onlineSnap.baseGraphGeneration, reacquire the true
	// snapshot, and return doc-a without applying the stale tombstones!
	st := newOnlineVectorIndexState(def)
	st.mu.Lock()
	st.baseGraphGeneration = 999999
	st.baseRowCount = 3
	st.tombstones = []uint64{0x7}
	st.tombstoneCount = 1 // intentionally < baseRowCount so base pack open runs
	st.hydrated = true
	staleSnap := st.publishLocked()
	st.mu.Unlock()

	resp, err := col.searchVectorIndexOnlineHybrid(VectorIndexSearchOptions{
		IndexName: def.Name,
		Query:     []float32{1, 0, 0},
		TopK:      1,
	}, staleSnap)
	if err != nil {
		t.Fatalf("searchVectorIndexOnlineHybrid stale generation retry err=%v", err)
	}
	if len(resp.Results) != 1 || string(resp.Results[0].ID) != "doc-a" {
		t.Fatalf("stale generation retry resp=%+v want doc-a (stale tombstones must not apply to newer layout)", resp.Results)
	}
}

func TestOnlineVectorBoundedDeltaWithColumnAssets(t *testing.T) {
	dir := t.TempDir()
	d, mgr, col, def := openOnlineColumnGraphTestCollection(t, dir, VectorMetricCosine, 3, 2)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	// Insert 6 docs exceeding OnlineDeltaMaxVectors=2 BEFORE any base graph exists.
	for i := 0; i < 6; i++ {
		id := fmt.Sprintf("d%d", i)
		if _, err := col.Insert([]byte(id), makeOnlineJSONDoc(t, id, []float32{float32(i + 1), 1, 0}, "v1")); err != nil {
			t.Fatalf("Insert %s: %v", id, err)
		}
	}
	// Hydration MUST strictly enforce OnlineDeltaMaxVectors=2 on Go heap even
	// when physical typed-column assets are enabled!
	snap, _, err := col.onlineVectorSnapshot(def.Name)
	if err != nil {
		t.Fatalf("onlineVectorSnapshot: %v", err)
	}
	if snap != nil && snap.DeltaLiveCount() > def.OnlineDeltaMaxVectors {
		t.Fatalf("asset-backed pre-build DeltaLiveCount=%d exceeded OnlineDeltaMaxVectors=%d", snap.DeltaLiveCount(), def.OnlineDeltaMaxVectors)
	}

	// Explicit CompactVectorIndex builds the on-disk column_graph over all 6 docs.
	stats, err := col.CompactVectorIndex(context.Background(), def.Name)
	if err != nil {
		t.Fatalf("CompactVectorIndex: %v", err)
	}
	if !stats.UsedColumnGraph || stats.BaseRowsAfter != 6 || stats.DeltaRowsAfter != 0 {
		t.Fatalf("stats=%+v want UsedColumnGraph=true BaseRowsAfter=6 DeltaRowsAfter=0", stats)
	}
	resp, err := col.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName: def.Name,
		Query:     []float32{6, 1, 0},
		TopK:      6,
	})
	if err != nil || len(resp.Results) != 6 {
		t.Fatalf("post-compact search resp=%+v err=%v want 6 results", resp, err)
	}

	// Post-compaction Delete uses bounded tombstonedDocIDs (zero baseDocIDToOrdinal map!).
	if err := col.Delete([]byte("d5")); err != nil {
		t.Fatalf("Delete d5: %v", err)
	}
	snapAfterDel, _, err := col.onlineVectorSnapshot(def.Name)
	if err != nil || snapAfterDel == nil {
		t.Fatalf("onlineVectorSnapshot after delete: snap=%+v err=%v", snapAfterDel, err)
	}
	if !snapAfterDel.IsDocIDTombstoned([]byte("d5")) && !snapAfterDel.IsBaseOrdinalTombstoned(0) && snapAfterDel.TombstoneCount() == 0 {
		t.Fatalf("expected d5 tombstoned after delete, snap=%+v", snapAfterDel)
	}
}

func TestOnlineVectorCompactVectorIndexSerializesConcurrentCompactions(t *testing.T) {
	dir := t.TempDir()
	const dims = 8
	d, mgr, col, def := openOnlineColumnGraphTestCollection(t, dir, VectorMetricInnerProduct, dims, 64)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	for i := 0; i < 10; i++ {
		id := fmt.Sprintf("ser-%02d", i)
		vec := []float32{float32(i + 1), 1, 0, 0, 0, 0, 0, 0}
		if _, err := col.Insert([]byte(id), makeOnlineJSONDoc(t, id, vec, "ser")); err != nil {
			t.Fatalf("Insert %s: %v", id, err)
		}
	}

	var buildCalls atomic.Int32
	var firstInRebuild atomic.Bool
	var secondOverlapped atomic.Bool
	secondEnteredCh := make(chan struct{})
	var secondEnteredOnce sync.Once

	restoreBuild := setColumnVectorGraphRebuildBeforeBuildTestHook(func() {
		switch buildCalls.Add(1) {
		case 1:
			firstInRebuild.Store(true)
		case 2:
			if firstInRebuild.Load() {
				secondOverlapped.Store(true)
				secondEnteredOnce.Do(func() { close(secondEnteredCh) })
			}
		}
	})
	defer restoreBuild()

	var publishCalls atomic.Int32
	restorePublish := setColumnVectorGraphRebuildBeforePublishTestHook(func() {
		if publishCalls.Add(1) == 1 {
			firstInRebuild.Store(false)
		}
	})
	defer restorePublish()

	var triggered atomic.Bool
	secondErrCh := make(chan error, 1)
	restoreHandoff := setColumnVectorGraphRebuildAfterMutationReleaseTestHook(func(current *Collection) {
		if current != col || !triggered.CompareAndSwap(false, true) {
			return
		}
		go func() {
			_, err := col.CompactVectorIndex(context.Background(), def.Name)
			secondErrCh <- err
		}()
		select {
		case <-secondEnteredCh:
		case <-time.After(50 * time.Millisecond):
		}
	})
	defer restoreHandoff()

	_, firstErr := col.CompactVectorIndex(context.Background(), def.Name)
	if firstErr != nil {
		t.Fatalf("first CompactVectorIndex: %v", firstErr)
	}
	if !triggered.Load() {
		t.Fatal("expected handoff hook to trigger concurrent CompactVectorIndex")
	}
	select {
	case secondErr := <-secondErrCh:
		if secondErr != nil {
			t.Fatalf("second CompactVectorIndex: %v", secondErr)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for second CompactVectorIndex")
	}
	if secondOverlapped.Load() {
		t.Fatal("second CompactVectorIndex entered RebuildVectorIndex concurrently with first compaction")
	}
	if got := buildCalls.Load(); got != 2 {
		t.Fatalf("buildCalls=%d, want 2", got)
	}
}

func TestOnlineVectorCompactVectorIndexRespectsContextCancelWhileWaiting(t *testing.T) {
	dir := t.TempDir()
	const dims = 8
	d, mgr, col, def := openOnlineColumnGraphTestCollection(t, dir, VectorMetricInnerProduct, dims, 64)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	for i := 0; i < 6; i++ {
		id := fmt.Sprintf("ctx-%02d", i)
		vec := []float32{float32(i + 1), 1, 0, 0, 0, 0, 0, 0}
		if _, err := col.Insert([]byte(id), makeOnlineJSONDoc(t, id, vec, "ctx")); err != nil {
			t.Fatalf("Insert %s: %v", id, err)
		}
	}

	firstInBuild := make(chan struct{})
	releaseFirst := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseFirst) }) }
	defer release()

	var hooked atomic.Bool
	restoreBuild := setColumnVectorGraphRebuildBeforeBuildTestHook(func() {
		if hooked.CompareAndSwap(false, true) {
			close(firstInBuild)
			<-releaseFirst
		}
	})
	defer restoreBuild()

	firstErrCh := make(chan error, 1)
	go func() {
		_, err := col.CompactVectorIndex(context.Background(), def.Name)
		firstErrCh <- err
	}()

	select {
	case <-firstInBuild:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for first CompactVectorIndex to enter build")
	}

	waitCtx, cancel := context.WithCancel(context.Background())
	secondErrCh := make(chan error, 1)
	go func() {
		_, err := col.CompactVectorIndex(waitCtx, def.Name)
		secondErrCh <- err
	}()

	// Give the waiting goroutine a moment to enter CompactVectorIndex before canceling.
	time.Sleep(20 * time.Millisecond)
	cancel()

	select {
	case err := <-secondErrCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled waiting CompactVectorIndex err=%v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		release()
		t.Fatal("canceled waiting CompactVectorIndex did not unblock while first compaction was in flight")
	}

	release()
	select {
	case err := <-firstErrCh:
		if err != nil {
			t.Fatalf("first CompactVectorIndex: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for first CompactVectorIndex")
	}
}
