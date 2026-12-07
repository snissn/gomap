package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestFilteredVectorPlannerRouteSelection(t *testing.T) {
	// Ensure default threshold (4096) is used.
	prev := filteredVectorExactBitmapThresholdForTest
	filteredVectorExactBitmapThresholdForTest = 0
	t.Cleanup(func() { filteredVectorExactBitmapThresholdForTest = prev })

	// M == 0 -> ExactBitmap
	if p := planFilteredVectorRoute(0, 100000, 10, 64); p.route != FilteredVectorRouteExactBitmap {
		t.Fatalf("M=0: got route %q, want %q", p.route, FilteredVectorRouteExactBitmap)
	}
	// M <= 4096 -> ExactBitmap
	if p := planFilteredVectorRoute(4096, 100000, 10, 64); p.route != FilteredVectorRouteExactBitmap {
		t.Fatalf("M=4096: got route %q, want %q", p.route, FilteredVectorRouteExactBitmap)
	}
	// N <= 4096 -> ExactBitmap
	if p := planFilteredVectorRoute(4096, 4096, 10, 64); p.route != FilteredVectorRouteExactBitmap {
		t.Fatalf("N=4096: got route %q, want %q", p.route, FilteredVectorRouteExactBitmap)
	}
	// M > 4096 and s <= 0.35 -> BitmapGatedHNSW
	p2 := planFilteredVectorRoute(10000, 100000, 10, 64)
	if p2.route != FilteredVectorRouteBitmapGatedHNSW {
		t.Fatalf("s=0.10: got route %q, want %q", p2.route, FilteredVectorRouteBitmapGatedHNSW)
	}
	if p2.effectiveEfSearch != 640 {
		t.Fatalf("s=0.10: got effectiveEfSearch=%d, want 640", p2.effectiveEfSearch)
	}
	// s == 0.35 boundary -> BitmapGatedHNSW
	if p := planFilteredVectorRoute(35000, 100000, 10, 64); p.route != FilteredVectorRouteBitmapGatedHNSW {
		t.Fatalf("s=0.35: got route %q, want %q", p.route, FilteredVectorRouteBitmapGatedHNSW)
	}
	// Very low selectivity at 1M rows (1% = 10k docs, ef=128) selects ExactBitmap
	// because scanning 10k vectors in SIMD batches costs far less than expanding
	// ef=4096 HNSW nodes (~65k+ random neighbor distance evals).
	if p := planFilteredVectorRoute(10000, 1000000, 10, 128); p.route != FilteredVectorRouteExactBitmap {
		t.Fatalf("1M 1%% (M=10000, ef=128): got route %q, want %q", p.route, FilteredVectorRouteExactBitmap)
	}
	if p := planFilteredVectorRoute(20000, 1000000, 10, 128); p.route != FilteredVectorRouteExactBitmap {
		t.Fatalf("1M 2%% (M=20000, ef=128): got route %q, want %q", p.route, FilteredVectorRouteExactBitmap)
	}
	// 10% at 1M rows (M=100k, ef=128) selects BitmapGatedHNSW with ef=1280.
	p10 := planFilteredVectorRoute(100000, 1000000, 10, 128)
	if p10.route != FilteredVectorRouteBitmapGatedHNSW {
		t.Fatalf("1M 10%% (M=100000, ef=128): got route %q, want %q", p10.route, FilteredVectorRouteBitmapGatedHNSW)
	}
	if p10.effectiveEfSearch != 1280 {
		t.Fatalf("1M 10%% (M=100000, ef=128): got effectiveEfSearch=%d, want 1280", p10.effectiveEfSearch)
	}
	// Very low selectivity above the exact-bitmap cost cap (M=50k out of 10M, s=0.005)
	// clamps denominator at 0.02 and caps at maxBoundedEfSearch (4096).
	pLow := planFilteredVectorRoute(50000, 10000000, 10, 100)
	if pLow.route != FilteredVectorRouteBitmapGatedHNSW {
		t.Fatalf("s=0.005: got route %q, want %q", pLow.route, FilteredVectorRouteBitmapGatedHNSW)
	}
	if pLow.effectiveEfSearch != filteredVectorMaxBoundedEfSearch {
		t.Fatalf("s=0.005: got effectiveEfSearch=%d, want %d", pLow.effectiveEfSearch, filteredVectorMaxBoundedEfSearch)
	}
	// M > 4096 and s > 0.35 -> OversampledPostFilter
	p3 := planFilteredVectorRoute(50000, 100000, 20, 32)
	if p3.route != FilteredVectorRouteOversampledPostFilter {
		t.Fatalf("s=0.50: got route %q, want %q", p3.route, FilteredVectorRouteOversampledPostFilter)
	}
	// ceil(20 / 0.50 * 1.75) = 70
	if p3.effectiveEfSearch != 70 {
		t.Fatalf("s=0.50: got effectiveEfSearch=%d, want 70", p3.effectiveEfSearch)
	}
	if p3.oversampleTopK < 20 {
		t.Fatalf("s=0.50: expected oversampleTopK >= 20, got %d", p3.oversampleTopK)
	}
}

func encodeFilteredVectorTestDoc(t *testing.T, format DocumentFormat, id string, bucket string, seq int, text string, vec []float32) []byte {
	t.Helper()
	switch format {
	case DocumentFormatBSON:
		arr := make(bson.A, len(vec))
		for i, v := range vec {
			arr[i] = float64(v)
		}
		raw, err := bson.Marshal(bson.D{
			{Key: "_id", Value: id},
			{Key: "bucket", Value: bucket},
			{Key: "seq", Value: int64(seq)},
			{Key: "body", Value: text},
			{Key: "embedding", Value: arr},
		})
		if err != nil {
			t.Fatalf("marshal bson doc: %v", err)
		}
		return raw
	case DocumentFormatTemplateV1:
		raw, err := json.Marshal(map[string]any{
			"id":        id,
			"did":       id,
			"kind":      bucket,
			"time_us":   int64(seq + 1),
			"bucket":    bucket,
			"seq":       seq,
			"body":      text,
			"embedding": vec,
		})
		if err != nil {
			t.Fatalf("marshal json doc: %v", err)
		}
		var enc TemplateV1Encoder
		out, err := enc.EncodeDocumentJSON(raw)
		if err != nil {
			t.Fatalf("TemplateV1Encoder.EncodeDocumentJSON: %v", err)
		}
		return out
	default:
		raw, err := json.Marshal(map[string]any{
			"id":        id,
			"did":       id,
			"kind":      bucket,
			"time_us":   int64(seq + 1),
			"bucket":    bucket,
			"seq":       seq,
			"body":      text,
			"embedding": vec,
		})
		if err != nil {
			t.Fatalf("marshal json doc: %v", err)
		}
		return raw
	}
}

func makeDeterministicUnitVec(i, dims int) []float32 {
	v := make([]float32, dims)
	var sum float64
	for d := 0; d < dims; d++ {
		angle := float64((i+1)*(d+3)) * 0.37
		val := math.Sin(angle) + 0.5*math.Cos(angle*0.5+float64(d))
		v[d] = float32(val)
		sum += val * val
	}
	norm := math.Sqrt(sum)
	if norm == 0 {
		v[0] = 1
		return v
	}
	for d := range v {
		v[d] = float32(float64(v[d]) / norm)
	}
	return v
}

func TestFilteredVector3RoutesCompactedBaseAndDelta(t *testing.T) {
	metrics := []VectorMetric{VectorMetricCosine, VectorMetricL2, VectorMetricInnerProduct}
	const dims = 8
	const baseCount = 120
	const topK = 5

	for _, metric := range metrics {
		t.Run(metric.String(), func(t *testing.T) {
			dir := t.TempDir()
			d, mgr, col, def := openOnlineColumnGraphTestCollection(t, dir, metric, dims, 0)
			defer func() {
				_ = mgr.Close()
				_ = d.Close()
			}()

			var smallIDs, medIDs, largeIDs [][]byte

			// Insert 120 base docs across 3 buckets:
			// "small" (10 docs), "medium" (30 docs, s=0.25), "large" (80 docs, s=0.67).
			for i := 0; i < baseCount; i++ {
				id := fmt.Sprintf("doc-%04d", i)
				bucket := "large"
				if i < 10 {
					bucket = "small"
					smallIDs = append(smallIDs, []byte(id))
				} else if i < 40 {
					bucket = "medium"
					medIDs = append(medIDs, []byte(id))
				} else {
					largeIDs = append(largeIDs, []byte(id))
				}
				vec := makeDeterministicUnitVec(i, dims)
				doc := encodeFilteredVectorTestDoc(t, DocumentFormatJSON, id, bucket, i, "base document", vec)
				if _, err := col.Insert([]byte(id), doc); err != nil {
					t.Fatalf("Insert %s: %v", id, err)
				}
			}

			compStats, err := col.CompactVectorIndex(context.Background(), def.Name)
			if err != nil {
				t.Fatalf("CompactVectorIndex: %v", err)
			}
			if !compStats.UsedColumnGraph || compStats.BaseRowsAfter != baseCount {
				t.Fatalf("expected compacted base graph with %d rows, got %+v", baseCount, compStats)
			}

			// Apply online mutations: tombstone doc-0000 (small), insert a hot delta doc in "small".
			if err := col.Delete([]byte("doc-0000")); err != nil {
				t.Fatalf("Delete doc-0000: %v", err)
			}
			query := makeDeterministicUnitVec(5, dims)
			smallIDs = append(smallIDs, []byte("doc-delta-hot"))
			hotDeltaDoc := encodeFilteredVectorTestDoc(t, DocumentFormatJSON, "doc-delta-hot", "small", 999, "hot delta", query)
			if _, err := col.Insert([]byte("doc-delta-hot"), hotDeltaDoc); err != nil {
				t.Fatalf("Insert doc-delta-hot: %v", err)
			}

			ctx := context.Background()

			// Empty allowSet -> immediate empty return on ExactBitmap.
			emptyResp, err := col.SearchVectorIndexFiltered(ctx, VectorIndexSearchOptions{
				IndexName: def.Name,
				Query:     query,
				TopK:      topK,
			}, SortedDocIDSet{})
			if err != nil {
				t.Fatalf("empty filtered search: %v", err)
			}
			if len(emptyResp.Results) != 0 || emptyResp.Stats.FilteredRoute != FilteredVectorRouteExactBitmap {
				t.Fatalf("empty allowSet: len=%d route=%q", len(emptyResp.Results), emptyResp.Stats.FilteredRoute)
			}

			// Route 1: ExactBitmap (bucket == "small", M=10 <= 4096)
			smallSet := NewSortedDocIDSet(smallIDs)
			r1, err := col.SearchVectorIndexFiltered(ctx, VectorIndexSearchOptions{
				IndexName:        def.Name,
				Query:            query,
				TopK:             topK,
				IncludeDocuments: true,
			}, smallSet)
			if err != nil {
				t.Fatalf("Route 1 search: %v", err)
			}
			if r1.Stats.FilteredRoute != FilteredVectorRouteExactBitmap {
				t.Fatalf("Route 1: got route %q, want %q", r1.Stats.FilteredRoute, FilteredVectorRouteExactBitmap)
			}
			if len(r1.Results) != topK {
				t.Fatalf("Route 1: got %d results, want %d", len(r1.Results), topK)
			}
			if string(r1.Results[0].ID) != "doc-0005" && string(r1.Results[0].ID) != "doc-delta-hot" {
				t.Fatalf("Route 1: top hit=%q, expected doc-0005 or doc-delta-hot", string(r1.Results[0].ID))
			}
			for _, hit := range r1.Results {
				if string(hit.ID) == "doc-0000" {
					t.Fatalf("Route 1 returned tombstoned doc-0000")
				}
				if !sortedDocIDSetContains(smallSet, hit.ID) {
					t.Fatalf("Route 1 returned ineligible doc %q", string(hit.ID))
				}
				if len(hit.Document) == 0 {
					t.Fatalf("Route 1 missing materialized document for %q", string(hit.ID))
				}
			}

			// Exercise Route 2 (BitmapGatedHNSW) and Route 3 (OversampledPostFilter)
			// on the real compacted hnsw_search_pack + delta buffer.
			prev := filteredVectorExactBitmapThresholdForTest
			filteredVectorExactBitmapThresholdForTest = 20
			defer func() { filteredVectorExactBitmapThresholdForTest = prev }()

			// Route 2: bucket == "medium" (30 docs out of 120 => s = 0.25 <= 0.35)
			medSet := NewSortedDocIDSet(medIDs)
			r2, err := col.SearchVectorIndexFiltered(ctx, VectorIndexSearchOptions{
				IndexName: def.Name,
				Query:     query,
				TopK:      topK,
				EfSearch:  24,
			}, medSet)
			if err != nil {
				t.Fatalf("Route 2 search: %v", err)
			}
			if r2.Stats.FilteredRoute != FilteredVectorRouteBitmapGatedHNSW {
				t.Fatalf("Route 2: got route %q, want %q", r2.Stats.FilteredRoute, FilteredVectorRouteBitmapGatedHNSW)
			}
			if len(r2.Results) != topK {
				t.Fatalf("Route 2: got %d results, want %d", len(r2.Results), topK)
			}
			for _, hit := range r2.Results {
				if !sortedDocIDSetContains(medSet, hit.ID) {
					t.Fatalf("Route 2 returned ineligible doc %q", string(hit.ID))
				}
			}

			// Route 3: bucket == "large" (80 docs out of 120 => s = 0.67 > 0.35)
			largeSet := NewSortedDocIDSet(largeIDs)
			r3, err := col.SearchVectorIndexFiltered(ctx, VectorIndexSearchOptions{
				IndexName: def.Name,
				Query:     query,
				TopK:      topK,
				EfSearch:  24,
			}, largeSet)
			if err != nil {
				t.Fatalf("Route 3 search: %v", err)
			}
			if r3.Stats.FilteredRoute != FilteredVectorRouteOversampledPostFilter {
				t.Fatalf("Route 3: got route %q, want %q", r3.Stats.FilteredRoute, FilteredVectorRouteOversampledPostFilter)
			}
			if len(r3.Results) != topK {
				t.Fatalf("Route 3: got %d results, want %d", len(r3.Results), topK)
			}
			for _, hit := range r3.Results {
				if !sortedDocIDSetContains(largeSet, hit.ID) {
					t.Fatalf("Route 3 returned ineligible doc %q", string(hit.ID))
				}
			}
		})
	}
}

func TestFilteredVectorAllFormatsAndMetrics(t *testing.T) {
	formats := []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1, DocumentFormatBSON}
	metrics := []VectorMetric{VectorMetricCosine, VectorMetricL2, VectorMetricInnerProduct}
	const dims = 4

	for _, format := range formats {
		for _, metric := range metrics {
			t.Run(fmt.Sprintf("%s_%s", format, metric), func(t *testing.T) {
				db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				t.Cleanup(func() { _ = db.Close() })
				mgr := NewCollectionManager(db)
				t.Cleanup(func() { _ = mgr.Close() })

				meta := CollectionMeta{
					Name: fmt.Sprintf("fvf_%s_%s", format, metric),
					Options: CollectionOptions{
						DocumentFormat: format,
					},
					Indexes: []IndexDefinition{
						{
							Name:      "idx_bucket",
							Field:     "bucket",
							ValueType: IndexValueBSONOrderedV2,
							Components: []IndexComponent{
								{Field: "bucket", Direction: 1},
							},
						},
					},
					VectorIndexes: []VectorIndexDefinition{
						{
							Name:           "vec_emb",
							Field:          "embedding",
							Dimensions:     dims,
							Metric:         metric,
							Strategy:       VectorIndexStrategyColumnGraph,
							Encoding:       VectorIndexEncodingFloat32,
							M:              8,
							EfConstruction: 32,
							EfSearch:       16,
						},
					},
				}
				if _, err := mgr.CreateCollection(&meta); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection(meta.Name)
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}

				for i := 0; i < 20; i++ {
					bucket := "even"
					if i%2 == 1 {
						bucket = "odd"
					}
					id := fmt.Sprintf("doc-%02d", i)
					doc := encodeFilteredVectorTestDoc(t, format, id, bucket, i, "sample", makeDeterministicUnitVec(i, dims))
					if _, err := col.Insert([]byte(id), doc); err != nil {
						t.Fatalf("Insert %s: %v", id, err)
					}
				}
				allowSet, err := col.EvaluateIndexPredicate(context.Background(), IndexedScalarPredicate{
					IndexName: "idx_bucket",
					Op:        IndexedPredicateEq,
					Value:     "even",
				})
				if err != nil {
					t.Fatalf("EvaluateIndexPredicate: %v", err)
				}
				resp, err := col.SearchVectorIndex(VectorIndexSearchOptions{
					Context:          context.Background(),
					IndexName:        "vec_emb",
					Query:            makeDeterministicUnitVec(4, dims),
					TopK:             3,
					AllowedDocIDs:    &allowSet,
					IncludeDocuments: true,
				})
				if err != nil {
					t.Fatalf("SearchVectorIndex filtered: %v", err)
				}
				if resp.Stats.FilteredRoute != FilteredVectorRouteExactBitmap {
					t.Fatalf("got route %q, want %q", resp.Stats.FilteredRoute, FilteredVectorRouteExactBitmap)
				}
				if len(resp.Results) != 3 {
					t.Fatalf("got %d results, want 3", len(resp.Results))
				}
				if string(resp.Results[0].ID) != "doc-04" {
					t.Fatalf("got top hit %q, want doc-04", string(resp.Results[0].ID))
				}
				for _, hit := range resp.Results {
					if !sortedDocIDSetContains(allowSet, hit.ID) {
						t.Fatalf("returned disallowed doc %q", string(hit.ID))
					}
				}
			})
		}
	}
}

func TestFilteredHybridBM25FAnd3RouteANN(t *testing.T) {
	formats := []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1, DocumentFormatBSON}
	const dims = 4

	for _, format := range formats {
		t.Run(string(format), func(t *testing.T) {
			db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			t.Cleanup(func() { _ = db.Close() })
			mgr := NewCollectionManager(db)
			t.Cleanup(func() { _ = mgr.Close() })

			meta := CollectionMeta{
				Name: "hybrid_" + string(format),
				Options: CollectionOptions{
					DocumentFormat: format,
				},
				Indexes: []IndexDefinition{
					{
						Name:      "idx_bucket",
						Field:     "bucket",
						ValueType: IndexValueString,
					},
				},
				TextIndexes: []TextIndexDefinition{
					{
						Name:    "txt_body",
						Version: TextIndexVersionV2,
						Fields: []TextIndexField{
							{Field: "body", Weight: 1.0},
						},
					},
				},
				VectorIndexes: []VectorIndexDefinition{
					{
						Name:           "vec_emb",
						Field:          "embedding",
						Dimensions:     dims,
						Metric:         VectorMetricCosine,
						Strategy:       VectorIndexStrategyColumnGraph,
						Encoding:       VectorIndexEncodingFloat32,
						M:              8,
						EfConstruction: 32,
						EfSearch:       16,
					},
				},
			}
			if _, err := mgr.CreateCollection(&meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection(meta.Name)
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			docs := []struct {
				id     string
				bucket string
				body   string
				vec    []float32
			}{
				{"doc-a", "alpha", "treedb hybrid search engine", []float32{1, 0, 0, 0}},
				{"doc-b", "beta", "treedb hybrid search engine", []float32{1, 0, 0, 0}},
				{"doc-c", "alpha", "vector index filtered query", []float32{0.9, 0.1, 0, 0}},
				{"doc-d", "beta", "unrelated text", []float32{0, 1, 0, 0}},
				{"doc-e", "alpha", "treedb filtered bm25f", []float32{0.5, 0.5, 0, 0}},
			}
			for i, d := range docs {
				raw := encodeFilteredVectorTestDoc(t, format, d.id, d.bucket, i, d.body, d.vec)
				if _, err := col.Insert([]byte(d.id), raw); err != nil {
					t.Fatalf("Insert %s: %v", d.id, err)
				}
			}
			if _, err := col.CompactVectorIndex(context.Background(), "vec_emb"); err != nil {
				t.Fatalf("CompactVectorIndex: %v", err)
			}

			resp, err := col.SearchHybrid(HybridSearchOptions{
				Context: context.Background(),
				TopK:    5,
				Text: &HybridTextQuery{
					IndexName:      "txt_body",
					Query:          "treedb hybrid",
					CandidateLimit: 10,
				},
				Vector: &HybridVectorQuery{
					IndexName:      "vec_emb",
					Query:          []float32{1, 0, 0, 0},
					CandidateLimit: 10,
					EfSearch:       16,
				},
				ScalarFilter: &HybridScalarFilter{
					IndexName: "idx_bucket",
					Value:     "alpha",
				},
				IncludeDocuments: true,
			})
			if err != nil {
				t.Fatalf("SearchHybrid filtered: %v", err)
			}
			if resp.Stats.VectorFilteredRoute != FilteredVectorRouteExactBitmap {
				t.Fatalf("expected VectorFilteredRoute=%q, got %q", FilteredVectorRouteExactBitmap, resp.Stats.VectorFilteredRoute)
			}
			if len(resp.Results) != 3 {
				t.Fatalf("expected 3 alpha results, got %d", len(resp.Results))
			}
			if string(resp.Results[0].ID) != "doc-a" {
				t.Fatalf("expected top fused result doc-a, got %q", string(resp.Results[0].ID))
			}
			for _, r := range resp.Results {
				if string(r.ID) == "doc-b" || string(r.ID) == "doc-d" {
					t.Fatalf("filtered hybrid returned disallowed beta doc %q", string(r.ID))
				}
			}
		})
	}
}

func TestSearchVectorIndexWithBufferAllowedDocIDs(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	mgr := NewCollectionManager(db)
	t.Cleanup(func() { _ = mgr.Close() })

	meta := CollectionMeta{
		Name: "buf_filtered",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
		VectorIndexes: []VectorIndexDefinition{
			{
				Name:           "vec_emb",
				Field:          "embedding",
				Dimensions:     4,
				Metric:         VectorMetricCosine,
				Strategy:       VectorIndexStrategyColumnGraph,
				Encoding:       VectorIndexEncodingFloat32,
				M:              8,
				EfConstruction: 32,
				EfSearch:       16,
			},
		},
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	for i := 0; i < 6; i++ {
		id := fmt.Sprintf("doc-%02d", i)
		doc := encodeFilteredVectorTestDoc(t, DocumentFormatJSON, id, "all", i, "sample", makeDeterministicUnitVec(i, 4))
		if _, err := col.Insert([]byte(id), doc); err != nil {
			t.Fatalf("Insert %s: %v", id, err)
		}
	}

	var buf VectorIndexSearchBuffer
	defer buf.Reset()

	// Non-nil empty AllowedDocIDs MUST return 0 results (never unfiltered neighbors).
	emptySet := SortedDocIDSet{}
	emptyResp, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
		Context:       context.Background(),
		IndexName:     "vec_emb",
		Query:         makeDeterministicUnitVec(0, 4),
		TopK:          3,
		AllowedDocIDs: &emptySet,
	}, &buf)
	if err != nil {
		t.Fatalf("SearchVectorIndexWithBuffer empty allowSet: %v", err)
	}
	if len(emptyResp.Results) != 0 || emptyResp.Stats.FilteredRoute != FilteredVectorRouteExactBitmap {
		t.Fatalf("expected 0 results on empty allowSet, got len=%d route=%q", len(emptyResp.Results), emptyResp.Stats.FilteredRoute)
	}

	// Non-empty AllowedDocIDs MUST return only allowed doc IDs in buffer.
	allow := NewSortedDocIDSet([][]byte{[]byte("doc-02"), []byte("doc-04")})
	filteredResp, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{
		Context:       context.Background(),
		IndexName:     "vec_emb",
		Query:         makeDeterministicUnitVec(0, 4),
		TopK:          5,
		AllowedDocIDs: &allow,
	}, &buf)
	if err != nil {
		t.Fatalf("SearchVectorIndexWithBuffer filtered allowSet: %v", err)
	}
	if len(filteredResp.Results) != 2 || filteredResp.Stats.FilteredRoute != FilteredVectorRouteExactBitmap {
		t.Fatalf("expected 2 filtered results, got len=%d route=%q", len(filteredResp.Results), filteredResp.Stats.FilteredRoute)
	}
	for _, hit := range filteredResp.Results {
		if !sortedDocIDSetContains(allow, hit.ID) {
			t.Fatalf("SearchVectorIndexWithBuffer returned disallowed doc %q", string(hit.ID))
		}
	}
}

func TestFilteredVectorSearchRejectsUnsupportedFilterOptions(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	mgr := NewCollectionManager(db)
	t.Cleanup(func() { _ = mgr.Close() })

	meta := CollectionMeta{
		Name: "reject_unsupported_filters",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
		VectorIndexes: []VectorIndexDefinition{
			{
				Name:           "vec_emb",
				Field:          "embedding",
				Dimensions:     4,
				Metric:         VectorMetricCosine,
				Strategy:       VectorIndexStrategyColumnGraph,
				Encoding:       VectorIndexEncodingFloat32,
				M:              8,
				EfConstruction: 32,
				EfSearch:       16,
			},
		},
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	for i := 0; i < 4; i++ {
		id := fmt.Sprintf("doc-%02d", i)
		doc := encodeFilteredVectorTestDoc(t, DocumentFormatJSON, id, "all", i, "sample", makeDeterministicUnitVec(i, 4))
		if _, err := col.Insert([]byte(id), doc); err != nil {
			t.Fatalf("Insert %s: %v", id, err)
		}
	}

	allow := NewSortedDocIDSet([][]byte{[]byte("doc-01"), []byte("doc-02")})
	query := makeDeterministicUnitVec(0, 4)

	cases := []struct {
		name string
		opts VectorIndexSearchOptions
	}{
		{
			name: "Filter",
			opts: VectorIndexSearchOptions{
				IndexName: "vec_emb",
				Query:     query,
				TopK:      3,
				Filter:    func(DocumentRecord) (bool, error) { return true, nil },
			},
		},
		{
			name: "IndexRangeFilter",
			opts: VectorIndexSearchOptions{
				IndexName:        "vec_emb",
				Query:            query,
				TopK:             3,
				IndexRangeFilter: &VectorIndexRangeFilter{IndexName: "idx_cat"},
			},
		},
		{
			name: "DeclaredScalarFilter",
			opts: VectorIndexSearchOptions{
				IndexName:            "vec_emb",
				Query:                query,
				TopK:                 3,
				DeclaredScalarFilter: &HybridScalarFilter{IndexName: "idx_cat", Value: "a"},
			},
		},
		{
			name: "FetchMultiplier",
			opts: VectorIndexSearchOptions{
				IndexName:       "vec_emb",
				Query:           query,
				TopK:            3,
				FetchMultiplier: 2,
			},
		},
		{
			name: "ExactFilterMaxDocs",
			opts: VectorIndexSearchOptions{
				IndexName:          "vec_emb",
				Query:              query,
				TopK:               3,
				ExactFilterMaxDocs: 10,
			},
		},
		{
			name: "DisableExactFallback",
			opts: VectorIndexSearchOptions{
				IndexName:            "vec_emb",
				Query:                query,
				TopK:                 3,
				DisableExactFallback: true,
			},
		},
	}

	for _, tc := range cases {
		t.Run("SearchVectorIndexFiltered/"+tc.name, func(t *testing.T) {
			if _, err := col.SearchVectorIndexFiltered(context.Background(), tc.opts, allow); !errors.Is(err, ErrVectorIndexSearchUnavailable) {
				t.Fatalf("expected ErrVectorIndexSearchUnavailable, got %v", err)
			}
		})
		t.Run("SearchVectorIndex_AllowedDocIDs/"+tc.name, func(t *testing.T) {
			opts := tc.opts
			opts.AllowedDocIDs = &allow
			if _, err := col.SearchVectorIndex(opts); !errors.Is(err, ErrVectorIndexSearchUnavailable) {
				t.Fatalf("expected ErrVectorIndexSearchUnavailable, got %v", err)
			}
		})
	}
}

func TestFilteredVectorSearchRejectsQuantizedModes(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	mgr := NewCollectionManager(db)
	t.Cleanup(func() { _ = mgr.Close() })

	meta := CollectionMeta{
		Name:    "reject_quantized_filtered",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		VectorIndexes: []VectorIndexDefinition{
			{
				Name:           "vec_emb",
				Field:          "embedding",
				Dimensions:     4,
				Metric:         VectorMetricCosine,
				Strategy:       VectorIndexStrategyColumnGraph,
				Encoding:       VectorIndexEncodingFloat32,
				M:              8,
				EfConstruction: 32,
				EfSearch:       16,
			},
		},
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	doc := encodeFilteredVectorTestDoc(t, DocumentFormatJSON, "doc-00", "all", 0, "sample", makeDeterministicUnitVec(0, 4))
	if _, err := col.Insert([]byte("doc-00"), doc); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	allow := NewSortedDocIDSet([][]byte{[]byte("doc-00")})
	query := makeDeterministicUnitVec(0, 4)

	for _, tc := range []struct {
		name string
		opts VectorIndexSearchOptions
	}{
		{
			name: "quantized_only",
			opts: VectorIndexSearchOptions{
				IndexName:          "vec_emb",
				Query:              query,
				TopK:               1,
				QueryMode:          VectorIndexQueryModeQuantizedOnly,
				QuantizedIndexName: "q_vec",
			},
		},
		{
			name: "quantized_rerank",
			opts: VectorIndexSearchOptions{
				IndexName:                 "vec_emb",
				Query:                     query,
				TopK:                      1,
				QueryMode:                 VectorIndexQueryModeQuantizedRerank,
				QuantizedIndexName:        "q_vec",
				QuantizedRerankCandidates: 4,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := col.SearchVectorIndexFiltered(context.Background(), tc.opts, allow); !errors.Is(err, ErrVectorIndexSearchUnavailable) {
				t.Fatalf("expected ErrVectorIndexSearchUnavailable for %s, got %v", tc.name, err)
			}
		})
	}
}

func TestFilteredVectorSearchRejectsOverflowedDelta(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	mgr := NewCollectionManager(db)
	t.Cleanup(func() { _ = mgr.Close() })

	meta := CollectionMeta{
		Name:    "reject_overflow_filtered",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		VectorIndexes: []VectorIndexDefinition{
			{
				Name:           "vec_emb",
				Field:          "embedding",
				Dimensions:     4,
				Metric:         VectorMetricCosine,
				Strategy:       VectorIndexStrategyColumnGraph,
				Encoding:       VectorIndexEncodingFloat32,
				M:              8,
				EfConstruction: 32,
				EfSearch:       16,
			},
		},
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	doc := encodeFilteredVectorTestDoc(t, DocumentFormatJSON, "doc-00", "all", 0, "sample", makeDeterministicUnitVec(0, 4))
	if _, err := col.Insert([]byte("doc-00"), doc); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	// Ensure online vector snapshot is hydrated, then mark it overflowed.
	if _, _, err := col.onlineVectorSnapshot("vec_emb"); err != nil {
		t.Fatalf("onlineVectorSnapshot: %v", err)
	}
	cs := col.getOnlineVectorCollectionState()
	if cs == nil {
		t.Fatalf("expected online vector collection state")
	}
	cs.mu.Lock()
	idx := cs.indexes["vec_emb"]
	cs.mu.Unlock()
	if idx == nil {
		t.Fatalf("expected online vector index state for vec_emb")
	}
	cur := idx.snapshot.Load()
	if cur == nil {
		t.Fatalf("expected hydrated online vector snapshot for vec_emb")
	}
	overflowed := *cur
	overflowed.overflowed = true
	idx.snapshot.Store(&overflowed)

	allow := NewSortedDocIDSet([][]byte{[]byte("doc-00")})
	_, err = col.SearchVectorIndexFiltered(context.Background(), VectorIndexSearchOptions{
		IndexName: "vec_emb",
		Query:     makeDeterministicUnitVec(0, 4),
		TopK:      1,
	}, allow)
	if !errors.Is(err, ErrVectorIndexSearchUnavailable) {
		t.Fatalf("expected ErrVectorIndexSearchUnavailable for overflowed delta, got %v", err)
	}
}

func TestSearchVectorIndexWithBufferReadViewRejectsAllowedDocIDs(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	mgr := NewCollectionManager(db)
	t.Cleanup(func() { _ = mgr.Close() })

	meta := CollectionMeta{
		Name: "readview_reject_allowed",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
		VectorIndexes: []VectorIndexDefinition{
			{
				Name:           "vec_emb",
				Field:          "embedding",
				Dimensions:     4,
				Metric:         VectorMetricCosine,
				Strategy:       VectorIndexStrategyColumnGraph,
				Encoding:       VectorIndexEncodingFloat32,
				M:              8,
				EfConstruction: 32,
				EfSearch:       16,
			},
		},
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	for i := 0; i < 4; i++ {
		id := fmt.Sprintf("doc-%02d", i)
		doc := encodeFilteredVectorTestDoc(t, DocumentFormatJSON, id, "all", i, "sample", makeDeterministicUnitVec(i, 4))
		if _, err := col.Insert([]byte(id), doc); err != nil {
			t.Fatalf("Insert %s: %v", id, err)
		}
	}

	var buf VectorIndexSearchBuffer
	defer buf.Reset()

	emptySet := NewSortedDocIDSet(nil)
	resp, view, err := col.SearchVectorIndexWithBufferReadView(VectorIndexSearchOptions{
		Context:       context.Background(),
		IndexName:     "vec_emb",
		Query:         makeDeterministicUnitVec(0, 4),
		TopK:          3,
		AllowedDocIDs: &emptySet,
	}, &buf)
	if !errors.Is(err, ErrVectorIndexSearchUnavailable) || view != nil || len(resp.Results) != 0 {
		if view != nil {
			_ = view.Close()
		}
		t.Fatalf("expected ErrVectorIndexSearchUnavailable with empty results for non-nil empty AllowedDocIDs, got resp=%+v view=%v err=%v", resp, view, err)
	}

	allow := NewSortedDocIDSet([][]byte{[]byte("doc-01")})
	resp, view, err = col.SearchVectorIndexWithBufferReadView(VectorIndexSearchOptions{
		Context:       context.Background(),
		IndexName:     "vec_emb",
		Query:         makeDeterministicUnitVec(0, 4),
		TopK:          3,
		AllowedDocIDs: &allow,
	}, &buf)
	if !errors.Is(err, ErrVectorIndexSearchUnavailable) || view != nil || len(resp.Results) != 0 {
		if view != nil {
			_ = view.Close()
		}
		t.Fatalf("expected ErrVectorIndexSearchUnavailable with empty results for AllowedDocIDs, got resp=%+v view=%v err=%v", resp, view, err)
	}
}

func TestVectorIndexSearcherCompileAndSearchFiltered(t *testing.T) {
	const dim = 16
	const total = 120
	dir := t.TempDir()
	d, mgr, col, def := openOnlineColumnGraphTestCollection(t, dir, VectorMetricCosine, dim, 0)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	var cat2IDs, halfIDs [][]byte
	for i := 0; i < total; i++ {
		id := []byte(fmt.Sprintf("doc-%04d", i))
		vec := makeDeterministicUnitVec(i, dim)
		doc := encodeFilteredVectorTestDoc(t, DocumentFormatJSON, string(id), fmt.Sprintf("b%d", i%4), i, "body", vec)
		if _, err := col.Insert(id, doc); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
		if i%4 == 2 {
			cat2IDs = append(cat2IDs, id)
		}
		if i%2 == 0 {
			halfIDs = append(halfIDs, id)
		}
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	searcher, err := col.OpenVectorIndexSearcher(VectorIndexSearcherOptions{IndexName: def.Name})
	if err != nil {
		t.Fatalf("OpenVectorIndexSearcher: %v", err)
	}
	defer func() { _ = searcher.Close() }()

	ctx := context.Background()
	idSet := NewSortedDocIDSet(cat2IDs)
	ordFilter, err := searcher.CompileOrdinalFilter(idSet)
	if err != nil {
		t.Fatalf("CompileOrdinalFilter: %v", err)
	}
	if ordFilter.EligibleCount() != len(cat2IDs) {
		t.Fatalf("EligibleCount=%d, want %d", ordFilter.EligibleCount(), len(cat2IDs))
	}

	query := makeDeterministicUnitVec(999, dim)
	ref, err := col.SearchVectorIndexFiltered(ctx, VectorIndexSearchOptions{
		IndexName: def.Name,
		Query:     query,
		TopK:      10,
	}, idSet)
	if err != nil {
		t.Fatalf("SearchVectorIndexFiltered: %v", err)
	}

	// 1. ExactBitmap route (default threshold 4096 >= 30)
	exactResp, err := searcher.SearchFiltered(ctx, VectorIndexSearcherSearchOptions{
		Query: query,
		TopK:  10,
	}, ordFilter)
	if err != nil {
		t.Fatalf("SearchFiltered ExactBitmap: %v", err)
	}
	if exactResp.Stats.FilteredRoute != FilteredVectorRouteExactBitmap {
		t.Fatalf("route=%q, want %q", exactResp.Stats.FilteredRoute, FilteredVectorRouteExactBitmap)
	}
	if len(exactResp.Results) != len(ref.Results) {
		t.Fatalf("ExactBitmap len=%d, want %d", len(exactResp.Results), len(ref.Results))
	}
	for i := range ref.Results {
		if string(exactResp.Results[i].ID) != string(ref.Results[i].ID) {
			t.Fatalf("ExactBitmap[%d] id=%q, want %q", i, exactResp.Results[i].ID, ref.Results[i].ID)
		}
	}

	// 2. BitmapGatedHNSW route (force threshold=8 so M=30, s=0.25 <= 0.35 triggers BitmapGatedHNSW)
	prevThresh := filteredVectorExactBitmapThresholdForTest
	filteredVectorExactBitmapThresholdForTest = 8
	t.Cleanup(func() { filteredVectorExactBitmapThresholdForTest = prevThresh })
	gatedResp, err := searcher.SearchFiltered(ctx, VectorIndexSearcherSearchOptions{
		Query: query,
		TopK:  10,
	}, ordFilter)
	if err != nil {
		t.Fatalf("SearchFiltered BitmapGatedHNSW: %v", err)
	}
	if gatedResp.Stats.FilteredRoute != FilteredVectorRouteBitmapGatedHNSW {
		t.Fatalf("route=%q, want %q", gatedResp.Stats.FilteredRoute, FilteredVectorRouteBitmapGatedHNSW)
	}
	if len(gatedResp.Results) != 10 {
		t.Fatalf("BitmapGatedHNSW len=%d, want 10", len(gatedResp.Results))
	}

	// 3. OversampledPostFilter route (60/120 = 0.50 > 0.35)
	halfFilter, err := searcher.CompileOrdinalFilter(NewSortedDocIDSet(halfIDs))
	if err != nil {
		t.Fatalf("CompileOrdinalFilter half: %v", err)
	}
	overResp, err := searcher.SearchFiltered(ctx, VectorIndexSearcherSearchOptions{
		Query: query,
		TopK:  10,
	}, halfFilter)
	if err != nil {
		t.Fatalf("SearchFiltered OversampledPostFilter: %v", err)
	}
	if overResp.Stats.FilteredRoute != FilteredVectorRouteOversampledPostFilter {
		t.Fatalf("route=%q, want %q", overResp.Stats.FilteredRoute, FilteredVectorRouteOversampledPostFilter)
	}
	if len(overResp.Results) != 10 {
		t.Fatalf("OversampledPostFilter len=%d, want 10", len(overResp.Results))
	}

	// 4. Empty filter returns 0 results cleanly
	emptyFilter, err := searcher.CompileOrdinalFilter(SortedDocIDSet{})
	if err != nil {
		t.Fatalf("CompileOrdinalFilter empty: %v", err)
	}
	emptyResp, err := searcher.SearchFiltered(ctx, VectorIndexSearcherSearchOptions{
		Query: query,
		TopK:  10,
	}, emptyFilter)
	if err != nil || len(emptyResp.Results) != 0 {
		t.Fatalf("empty filter: len=%d err=%v", len(emptyResp.Results), err)
	}

	// 5. Row count mismatch fails closed with ErrVectorIndexSnapshotMismatch
	staleFilter := &VectorIndexOrdinalFilter{rowCount: total + 1}
	if _, err := searcher.SearchFiltered(ctx, VectorIndexSearcherSearchOptions{
		Query: query,
		TopK:  10,
	}, staleFilter); !errors.Is(err, ErrVectorIndexSnapshotMismatch) {
		t.Fatalf("stale filter err=%v, want ErrVectorIndexSnapshotMismatch", err)
	}
}

func TestFilteredVectorExactPreparedCacheAndMultiCodec(t *testing.T) {
	ctx := context.Background()
	const (
		totalRows = 400
		dims      = 64
		topK      = 10
	)
	vecs := make([][]float32, totalRows)
	ids := make([][]byte, totalRows)
	docs := make([][]byte, totalRows)
	for i := 0; i < totalRows; i++ {
		v := makeDeterministicUnitVec(i, dims)
		vecs[i] = v
		ids[i] = []byte(fmt.Sprintf("doc-%05d", i))
		docs[i] = encodeFilteredVectorTestDoc(t, DocumentFormatJSON, string(ids[i]), fmt.Sprintf("b%d", i%10), i, fmt.Sprintf("body-%d", i), v)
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
			{Name: "float16", Codec: QuantizedVectorCodecFloat16, Version: 1},
			{Name: "scalar_u8", Codec: QuantizedVectorCodecScalarU8, Version: 1},
			{Name: "sq4", Codec: QuantizedVectorCodecSQ4, Version: 1},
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

	// Build an unsorted allow-set with duplicates and nonexistent IDs (40 live docs = 10%).
	allowRaw := make([][]byte, 0, 90)
	allowMap := make(map[string]struct{}, 40)
	for i := totalRows - 1; i >= 0; i -= 10 {
		allowRaw = append(allowRaw, ids[i], ids[i])
		allowMap[string(ids[i])] = struct{}{}
	}
	allowRaw = append(allowRaw, []byte("doc-missing-1"), []byte("doc-missing-2"))
	unsortedAllow := SortedDocIDSet{IDs: allowRaw}

	query := vecs[9]
	// Exact brute-force ground truth over allowMap.
	type gtItem struct {
		id    string
		score float64
	}
	gtList := make([]gtItem, 0, len(allowMap))
	for i := 0; i < totalRows; i++ {
		if _, ok := allowMap[string(ids[i])]; !ok {
			continue
		}
		var dot float64
		for j := 0; j < dims; j++ {
			dot += float64(query[j]) * float64(vecs[i][j])
		}
		gtList = append(gtList, gtItem{id: string(ids[i]), score: dot})
	}
	for i := 0; i < len(gtList); i++ {
		for j := i + 1; j < len(gtList); j++ {
			if gtList[j].score > gtList[i].score {
				gtList[i], gtList[j] = gtList[j], gtList[i]
			}
		}
	}
	gtTopK := make(map[string]struct{}, topK)
	for i := 0; i < topK; i++ {
		gtTopK[gtList[i].id] = struct{}{}
	}

	modes := []struct {
		name  string
		opts  VectorIndexSearchOptions
		exact bool
	}{
		{
			name: "fp32_exact",
			opts: VectorIndexSearchOptions{
				IndexName: def.Name,
				Query:     query,
				TopK:      topK,
				EfSearch:  64,
				QueryMode: VectorIndexQueryModeExact,
				StatsMode: VectorIndexSearchStatsModeProduction,
			},
			exact: true,
		},
		{
			name: "float16_rerank",
			opts: VectorIndexSearchOptions{
				IndexName:                 def.Name,
				Query:                     query,
				TopK:                      topK,
				EfSearch:                  64,
				QueryMode:                 VectorIndexQueryModeQuantizedRerank,
				QuantizedIndexName:        "float16",
				QuantizedRerankCandidates: 40,
				StatsMode:                 VectorIndexSearchStatsModeProduction,
			},
		},
		{
			name: "scalar_u8_rerank",
			opts: VectorIndexSearchOptions{
				IndexName:                 def.Name,
				Query:                     query,
				TopK:                      topK,
				EfSearch:                  64,
				QueryMode:                 VectorIndexQueryModeQuantizedRerank,
				QuantizedIndexName:        "scalar_u8",
				QuantizedRerankCandidates: 40,
				StatsMode:                 VectorIndexSearchStatsModeProduction,
			},
		},
		{
			name: "sq4_rerank",
			opts: VectorIndexSearchOptions{
				IndexName:                 def.Name,
				Query:                     query,
				TopK:                      topK,
				EfSearch:                  64,
				QueryMode:                 VectorIndexQueryModeQuantizedRerank,
				QuantizedIndexName:        "sq4",
				QuantizedRerankCandidates: 40,
				StatsMode:                 VectorIndexSearchStatsModeProduction,
			},
		},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			// First call warms prepared cache; second call MUST hit prepared cache.
			if _, err := col.SearchVectorIndexFiltered(ctx, tc.opts, unsortedAllow); err != nil {
				t.Fatalf("warmup SearchVectorIndexFiltered: %v", err)
			}
			resp, err := col.SearchVectorIndexFiltered(ctx, tc.opts, unsortedAllow)
			if err != nil {
				t.Fatalf("cached SearchVectorIndexFiltered: %v", err)
			}
			if resp.Stats.HNSWSearchPackCacheHits == 0 {
				t.Fatalf("%s: expected HNSWSearchPackCacheHits > 0 on second query, got 0 (stats=%+v)", tc.name, resp.Stats)
			}
			if resp.Stats.FilteredRoute != FilteredVectorRouteExactBitmap {
				t.Fatalf("%s: route=%q, want %q", tc.name, resp.Stats.FilteredRoute, FilteredVectorRouteExactBitmap)
			}
			if resp.Stats.FilteredEligibleDocs != uint64(len(allowMap)) {
				t.Fatalf("%s: eligible=%d, want %d", tc.name, resp.Stats.FilteredEligibleDocs, len(allowMap))
			}
			if len(resp.Results) != topK {
				t.Fatalf("%s: len(results)=%d, want %d", tc.name, len(resp.Results), topK)
			}
			seen := make(map[string]struct{}, topK)
			hits := 0
			for _, r := range resp.Results {
				idStr := string(r.ID)
				if _, ok := allowMap[idStr]; !ok {
					t.Fatalf("%s: returned disallowed doc %q", tc.name, idStr)
				}
				if _, dup := seen[idStr]; dup {
					t.Fatalf("%s: returned duplicate doc %q", tc.name, idStr)
				}
				seen[idStr] = struct{}{}
				if _, ok := gtTopK[idStr]; ok {
					hits++
				}
			}
			if tc.exact && hits != topK {
				t.Fatalf("%s: ExactBitmap recall=%d/%d, want 100%%", tc.name, hits, topK)
			}

			// Verify IncludeDocuments works on the cached exact/quantized route.
			docOpts := tc.opts
			docOpts.IncludeDocuments = true
			docResp, err := col.SearchVectorIndexFiltered(ctx, docOpts, unsortedAllow)
			if err != nil {
				t.Fatalf("%s IncludeDocuments: %v", tc.name, err)
			}
			if len(docResp.Results) != topK {
				t.Fatalf("%s IncludeDocuments len=%d, want %d", tc.name, len(docResp.Results), topK)
			}
			for _, r := range docResp.Results {
				if len(r.Document) == 0 {
					t.Fatalf("%s IncludeDocuments: empty document for %q", tc.name, string(r.ID))
				}
			}
		})
	}

	// Verify empty allow-set returns 0 results cleanly on cached exact path.
	emptyResp, err := col.SearchVectorIndexFiltered(ctx, modes[0].opts, SortedDocIDSet{})
	if err != nil || len(emptyResp.Results) != 0 {
		t.Fatalf("empty allowSet on fp32 exact: len=%d err=%v", len(emptyResp.Results), err)
	}
}
