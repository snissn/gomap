package collections

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
)

func testTemplateV1UnitVec(seed, dims int) []float32 {
	v := make([]float32, dims)
	var sum float64
	for i := 0; i < dims; i++ {
		val := math.Sin(float64((seed+1)*(i+3))) + 0.25*math.Cos(float64((seed+7)*(i+1)))
		v[i] = float32(val)
		sum += float64(v[i]) * float64(v[i])
	}
	inv := float32(1.0 / math.Sqrt(sum))
	for i := range v {
		v[i] *= inv
	}
	return v
}

func testTemplateV1MustEncodeJSON(tb testing.TB, doc map[string]any) ([]byte, []byte) {
	tb.Helper()
	rawJSON, err := json.Marshal(doc)
	if err != nil {
		tb.Fatalf("json.Marshal: %v", err)
	}
	tplBytes, err := EncodeTemplateV1DocumentJSON(rawJSON)
	if err != nil {
		tb.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
	}
	return rawJSON, tplBytes
}

func testTemplateV1EqualJSON(tb testing.TB, got, want []byte) {
	tb.Helper()
	var g, w any
	if err := json.Unmarshal(got, &g); err != nil {
		tb.Fatalf("unmarshal got JSON %q: %v", string(got), err)
	}
	if err := json.Unmarshal(want, &w); err != nil {
		tb.Fatalf("unmarshal want JSON %q: %v", string(want), err)
	}
	if !reflect.DeepEqual(g, w) {
		tb.Fatalf("JSON mismatch:\n got: %s\nwant: %s", string(got), string(want))
	}
}

func testTemplateV1DirBytes(tb testing.TB, dir string) int64 {
	tb.Helper()
	var total int64
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		total += info.Size()
		return nil
	})
	if err != nil {
		tb.Fatalf("walk dir %s: %v", dir, err)
	}
	return total
}

func testTemplateV1VectorColumnStoreConfig(dims int, retained ColumnRetainedPayloadPolicy, encoding ColumnRetainedPayloadEncoding) *ColumnStoreConfig {
	return &ColumnStoreConfig{
		Enabled:                 true,
		RetainedPayload:         retained,
		RetainedPayloadEncoding: encoding,
		Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
		Columns: []ColumnStoreColumn{{
			Name:       "embedding",
			Path:       "embedding",
			ValueType:  ColumnStoreValueFloat32Vector,
			VectorDims: dims,
			Owner:      TypedStorageOwnerColumnPart,
		}},
	}
}

func TestTemplateV1_HybridIndexStatePostfilter_ParityWithJSON(t *testing.T) {
	const dims = 8
	openPair := func(dir string, format DocumentFormat) (*backenddb.DB, *CollectionManager, *Collection) {
		if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
			t.Fatalf("SaveFormatConfig: %v", err)
		}
		d := openCollectionCommandWALDB(t, dir)
		mgr := NewCollectionManager(d)
		var encoding ColumnRetainedPayloadEncoding = ColumnRetainedPayloadEncodingJSON
		if format == DocumentFormatTemplateV1 {
			encoding = ColumnRetainedPayloadEncodingTemplateV1
		}
		cfg := testTemplateV1VectorColumnStoreConfig(dims, ColumnRetainedPayloadFull, encoding)
		meta := &CollectionMeta{
			Name: "repo_docs",
			Options: CollectionOptions{
				DocumentFormat: format,
				ColumnStore:    cfg,
			},
			Indexes: []IndexDefinition{
				{Name: "path", Field: "path", ValueType: IndexValueString},
				{Name: "lang", Field: "lang", ValueType: IndexValueString},
				{Name: "state", Field: "state", ValueType: IndexValueString},
				{Name: "kind", Field: "kind", ValueType: IndexValueString},
				{Name: "created_at", Field: "created_at", ValueType: IndexValueInt64},
				{Name: "tags", Field: "tags", ValueType: IndexValueString, MultiKey: true},
			},
			TextIndexes: []TextIndexDefinition{{
				Name:           "lexical",
				Fields:         []TextIndexField{{Field: "body"}},
				Analyzer:       TextAnalyzerSimple,
				StorePositions: true,
			}},
			VectorIndexes: []VectorIndexDefinition{{
				Name:                  "embedding_graph",
				Field:                 "embedding",
				Metric:                VectorMetricCosine,
				Dimensions:            dims,
				M:                     16,
				EfConstruction:        64,
				EfSearch:              32,
				Encoding:              VectorIndexEncodingFloat32,
				Strategy:              VectorIndexStrategyColumnGraph,
				OnlineDeltaMaxVectors: 256,
				QuantizedIndexes: []QuantizedVectorIndexDefinition{
					testOnlineDeltaScalarU8PerGranuleAlphaDef(testOnlineDeltaQuantizedIndexName),
				},
			}},
		}
		if _, err := mgr.CreateCollection(meta); err != nil {
			_ = mgr.Close()
			_ = d.Close()
			t.Fatalf("CreateCollection(%s): %v", format, err)
		}
		col, err := mgr.OpenCollection("repo_docs")
		if err != nil {
			_ = mgr.Close()
			_ = d.Close()
			t.Fatalf("OpenCollection(%s): %v", format, err)
		}
		return d, mgr, col
	}

	jsonDir := t.TempDir()
	tplDir := t.TempDir()
	jsonDB, jsonMgr, jsonCol := openPair(jsonDir, DocumentFormatJSON)
	defer func() {
		_ = jsonMgr.Close()
		_ = jsonDB.Close()
	}()
	tplDB, tplMgr, tplCol := openPair(tplDir, DocumentFormatTemplateV1)
	defer func() {
		_ = tplMgr.Close()
		_ = tplDB.Close()
	}()

	type seedDoc struct {
		id  string
		doc map[string]any
	}
	seeds := []seedDoc{
		{
			id: "d01",
			doc: map[string]any{
				"id":         "d01",
				"path":       "pkg/engine/hybrid.go",
				"lang":       "go",
				"state":      "open",
				"kind":       "code",
				"created_at": int64(100),
				"tags":       []string{"hybrid", "scalar"},
				"body":       "hybrid postfilter scalar engine execution path",
				"embedding":  testTemplateV1UnitVec(1, dims),
			},
		},
		{
			id: "d02",
			doc: map[string]any{
				"id":         "d02",
				"path":       "pkg/engine/vector.go",
				"lang":       "go",
				"state":      "closed",
				"kind":       "code",
				"created_at": int64(200),
				"tags":       []string{"vector", "scalar"},
				"body":       "hybrid postfilter vector quantization execution",
				"embedding":  testTemplateV1UnitVec(2, dims),
			},
		},
		{
			id: "d03",
			doc: map[string]any{
				"id":         "d03",
				"path":       "docs/design.md",
				"lang":       "md",
				"state":      "open",
				"kind":       "doc",
				"created_at": int64(300),
				"tags":       []string{"hybrid", "docs"},
				"body":       "hybrid postfilter architecture design notes",
				"embedding":  testTemplateV1UnitVec(3, dims),
			},
		},
		{
			id: "d04",
			doc: map[string]any{
				"id":         "d04",
				"path":       "pkg/engine/missing_fields.go",
				"lang":       "go",
				"kind":       "code",
				"created_at": int64(400),
				// intentionally missing "state" and "tags"
				"body":      "hybrid postfilter missing scalar fields test",
				"embedding": testTemplateV1UnitVec(4, dims),
			},
		},
		{
			id: "d05",
			doc: map[string]any{
				"id":         "d05",
				"path":       "pkg/engine/range.go",
				"lang":       "go",
				"state":      "open",
				"kind":       "issue",
				"created_at": int64(250),
				"tags":       []string{"hybrid", "range", "multi"},
				"body":       "hybrid postfilter range bounds multi key test",
				"embedding":  testTemplateV1UnitVec(5, dims),
			},
		},
	}

	ids := make([][]byte, len(seeds))
	jsonDocs := make([][]byte, len(seeds))
	tplDocs := make([][]byte, len(seeds))
	for i, s := range seeds {
		ids[i] = []byte(s.id)
		jsonDocs[i], tplDocs[i] = testTemplateV1MustEncodeJSON(t, s.doc)
	}
	if _, err := jsonCol.InsertBatch(ids, jsonDocs); err != nil {
		t.Fatalf("json InsertBatch: %v", err)
	}
	if _, err := tplCol.InsertBatch(ids, tplDocs); err != nil {
		t.Fatalf("tpl InsertBatch: %v", err)
	}

	// Verify TemplateV1 collection does NOT create a collection/index-state root.
	assertNoIndexStateRoot := func(d *backenddb.DB) {
		t.Helper()
		snap := d.AcquireSnapshot()
		if snap == nil {
			t.Fatal("AcquireSnapshot returned nil")
		}
		defer func() { _ = snap.Close() }()
		cat, err := loadCollectionCatalog(snap, "repo_docs")
		if err != nil || cat == nil {
			t.Fatalf("loadCollectionCatalog: %v", err)
		}
		if rootID := cat.rootID(collectionIndexStateRootName("repo_docs")); rootID != 0 {
			t.Fatalf("TemplateV1 unexpectedly created index-state root %d", rootID)
		}
	}
	assertNoIndexStateRoot(tplDB)

	queries := []struct {
		name         string
		filter       HybridScalarFilter
		includeDocs  bool
		excludeEmbed bool
	}{
		{
			name:   "equality_lang",
			filter: HybridScalarFilter{IndexName: "lang", Value: "go"},
		},
		{
			name:   "equality_state_open",
			filter: HybridScalarFilter{IndexName: "state", Value: "open"},
		},
		{
			name: "range_inclusive_both",
			filter: HybridScalarFilter{
				IndexName: "created_at",
				Range: &IndexRangeOptions{
					Lower: IndexRangeBound{Value: int64(100), Inclusive: true},
					Upper: IndexRangeBound{Value: int64(250), Inclusive: true},
				},
			},
		},
		{
			name: "range_exclusive_both",
			filter: HybridScalarFilter{
				IndexName: "created_at",
				Range: &IndexRangeOptions{
					Lower: IndexRangeBound{Value: int64(100), Inclusive: false},
					Upper: IndexRangeBound{Value: int64(300), Inclusive: false},
				},
			},
		},
		{
			name: "range_lower_only",
			filter: HybridScalarFilter{
				IndexName: "created_at",
				Range: &IndexRangeOptions{
					Lower: IndexRangeBound{Value: int64(250), Inclusive: true},
					Upper: IndexRangeBound{Unbounded: true},
				},
			},
		},
		{
			name: "range_upper_only",
			filter: HybridScalarFilter{
				IndexName: "created_at",
				Range: &IndexRangeOptions{
					Lower: IndexRangeBound{Unbounded: true},
					Upper: IndexRangeBound{Value: int64(200), Inclusive: false},
				},
			},
		},
		{
			name: "compound_and_multikey_range",
			filter: HybridScalarFilter{
				And: []HybridScalarFilter{
					{IndexName: "lang", Value: "go"},
					{IndexName: "state", Value: "open"},
					{IndexName: "tags", Value: "hybrid"},
					{IndexName: "created_at", Range: &IndexRangeOptions{
						Lower: IndexRangeBound{Value: int64(100), Inclusive: true},
						Upper: IndexRangeBound{Value: int64(300), Inclusive: true},
					}},
				},
			},
			includeDocs:  true,
			excludeEmbed: true,
		},
		{
			name:        "multikey_match",
			filter:      HybridScalarFilter{IndexName: "tags", Value: "scalar"},
			includeDocs: true,
		},
		{
			name:   "missing_field_excluded",
			filter: HybridScalarFilter{IndexName: "state", Value: "open"},
		},
		{
			name:   "non_matching",
			filter: HybridScalarFilter{IndexName: "kind", Value: "nonexistent"},
		},
	}

	verifyParity := func(stage string, jc, tc *Collection) {
		t.Helper()
		tMat, err := tc.NewStoredDocumentJSONMaterializer()
		if err != nil {
			t.Fatalf("%s NewStoredDocumentJSONMaterializer: %v", stage, err)
		}
		defer func() { _ = tMat.Close() }()

		for _, q := range queries {
			opts := HybridSearchOptions{
				TopK:                 10,
				Text:                 &HybridTextQuery{IndexName: "lexical", Query: "hybrid postfilter", CandidateLimit: 32},
				ScalarFilter:         &q.filter,
				ScalarFilterStrategy: HybridScalarFilterStrategyIndexStatePostfilter,
				IncludeDocuments:     q.includeDocs,
			}
			if q.includeDocs && q.excludeEmbed {
				opts.DocumentFetchOptions = DocumentFetchOptions{ExcludePaths: []string{"embedding"}}
			}
			jResp, err := jc.SearchHybrid(opts)
			if err != nil {
				t.Fatalf("%s/%s JSON SearchHybrid: %v", stage, q.name, err)
			}
			tResp, err := tc.SearchHybrid(opts)
			if err != nil {
				t.Fatalf("%s/%s TemplateV1 SearchHybrid: %v", stage, q.name, err)
			}
			if len(jResp.Results) != len(tResp.Results) {
				t.Fatalf("%s/%s result count mismatch: json=%d tpl=%d", stage, q.name, len(jResp.Results), len(tResp.Results))
			}
			if jResp.Stats.ScalarPostfilterChecks != tResp.Stats.ScalarPostfilterChecks ||
				jResp.Stats.ScalarFilterMatched != tResp.Stats.ScalarFilterMatched ||
				jResp.Stats.ScalarFilterRejected != tResp.Stats.ScalarFilterRejected {
				t.Fatalf("%s/%s stats mismatch: json=%+v tpl=%+v", stage, q.name, jResp.Stats, tResp.Stats)
			}
			for i := range jResp.Results {
				jr, tr := jResp.Results[i], tResp.Results[i]
				if !bytes.Equal(jr.ID, tr.ID) {
					t.Fatalf("%s/%s result[%d] ID mismatch: json=%q tpl=%q", stage, q.name, i, jr.ID, tr.ID)
				}
				if math.Float64bits(jr.FusedScore) != math.Float64bits(tr.FusedScore) {
					t.Fatalf("%s/%s result[%d] score mismatch: json=%g tpl=%g", stage, q.name, i, jr.FusedScore, tr.FusedScore)
				}
				if q.includeDocs {
					if !jr.DocumentFound || !tr.DocumentFound {
						t.Fatalf("%s/%s result[%d] DocumentFound mismatch: json=%v tpl=%v", stage, q.name, i, jr.DocumentFound, tr.DocumentFound)
					}
					tJSON := tr.Document
					if !q.excludeEmbed {
						tJSON, err = tMat.MaterializeJSONInto(nil, tr.Document)
						if err != nil {
							t.Fatalf("%s/%s result[%d] MaterializeJSONInto: %v", stage, q.name, i, err)
						}
					} else if strings.Contains(string(tJSON), `"embedding"`) {
						t.Fatalf("%s/%s result[%d] expected embedding excluded, got %s", stage, q.name, i, string(tJSON))
					}
					testTemplateV1EqualJSON(t, tJSON, jr.Document)
				}
			}
		}
	}

	verifyParity("initial", jsonCol, tplCol)

	// UpdateDocument: flip d02 from closed->open and update created_at & tags.
	updatedDoc := map[string]any{
		"id":         "d02",
		"path":       "pkg/engine/vector.go",
		"lang":       "go",
		"state":      "open",
		"kind":       "code",
		"created_at": int64(220),
		"tags":       []string{"hybrid", "vector"},
		"body":       "hybrid postfilter vector quantization execution updated",
		"embedding":  testTemplateV1UnitVec(22, dims),
	}
	updJSON, updTpl := testTemplateV1MustEncodeJSON(t, updatedDoc)
	if matched, modified, err := jsonCol.Update([]byte("d02"), func(_ []byte) ([]byte, bool, error) {
		return updJSON, true, nil
	}); err != nil || !matched || !modified {
		t.Fatalf("json Update: matched=%v modified=%v err=%v", matched, modified, err)
	}
	if matched, modified, err := tplCol.Update([]byte("d02"), func(_ []byte) ([]byte, bool, error) {
		return updTpl, true, nil
	}); err != nil || !matched || !modified {
		t.Fatalf("tpl Update: matched=%v modified=%v err=%v", matched, modified, err)
	}

	// DeleteDocument: remove d01.
	if deleted, err := jsonCol.DeleteDocument([]byte("d01")); err != nil || !deleted {
		t.Fatalf("json DeleteDocument: deleted=%v err=%v", deleted, err)
	}
	if deleted, err := tplCol.DeleteDocument([]byte("d01")); err != nil || !deleted {
		t.Fatalf("tpl DeleteDocument: deleted=%v err=%v", deleted, err)
	}

	assertNoIndexStateRoot(tplDB)
	verifyParity("after_update_delete", jsonCol, tplCol)

	// Close & Reopen both DBs and verify parity again.
	if err := jsonMgr.Close(); err != nil {
		t.Fatal(err)
	}
	if err := jsonDB.Close(); err != nil {
		t.Fatal(err)
	}
	if err := tplMgr.Close(); err != nil {
		t.Fatal(err)
	}
	if err := tplDB.Close(); err != nil {
		t.Fatal(err)
	}

	jsonDB2 := openCollectionCommandWALDB(t, jsonDir)
	defer func() { _ = jsonDB2.Close() }()
	jsonMgr2 := NewCollectionManager(jsonDB2)
	defer func() { _ = jsonMgr2.Close() }()
	jsonCol2, err := jsonMgr2.OpenCollection("repo_docs")
	if err != nil {
		t.Fatalf("reopen json collection: %v", err)
	}

	tplDB2 := openCollectionCommandWALDB(t, tplDir)
	defer func() { _ = tplDB2.Close() }()
	tplMgr2 := NewCollectionManager(tplDB2)
	defer func() { _ = tplMgr2.Close() }()
	tplCol2, err := tplMgr2.OpenCollection("repo_docs")
	if err != nil {
		t.Fatalf("reopen tpl collection: %v", err)
	}

	assertNoIndexStateRoot(tplDB2)
	verifyParity("after_reopen", jsonCol2, tplCol2)
}

func TestTemplateV1_InsertBatchValidatedFloat32Projection_RoundTripAndReopen(t *testing.T) {
	const dims = 8
	for _, mode := range []string{"implicit", "explicit_template_v1", "explicit_json"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
				t.Fatalf("SaveFormatConfig: %v", err)
			}
			d := openCollectionCommandWALDB(t, dir)
			mgr := NewCollectionManager(d)
			cfg := testTemplateV1VectorColumnStoreConfig(dims, ColumnRetainedPayloadNonColumn, ColumnRetainedPayloadEncodingTemplateV1)
			meta := &CollectionMeta{
				Name: "docs",
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatTemplateV1,
					ColumnStore:    cfg,
				},
				Indexes: []IndexDefinition{
					{Name: "lang", Field: "lang", ValueType: IndexValueString},
					{Name: "state", Field: "state", ValueType: IndexValueString},
					{Name: "created_at", Field: "created_at", ValueType: IndexValueInt64},
				},
				TextIndexes: []TextIndexDefinition{{
					Name:           "lexical",
					Fields:         []TextIndexField{{Field: "body"}},
					Analyzer:       TextAnalyzerSimple,
					StorePositions: true,
				}},
				VectorIndexes: []VectorIndexDefinition{{
					Name:                  "embedding_graph",
					Field:                 "embedding",
					Metric:                VectorMetricCosine,
					Dimensions:            dims,
					M:                     16,
					EfConstruction:        64,
					EfSearch:              32,
					Encoding:              VectorIndexEncodingFloat32,
					Strategy:              VectorIndexStrategyColumnGraph,
					OnlineDeltaMaxVectors: 128,
					QuantizedIndexes: []QuantizedVectorIndexDefinition{
						testOnlineDeltaScalarU8PerGranuleAlphaDef(testOnlineDeltaQuantizedIndexName),
					},
				}},
			}
			if _, err := mgr.CreateCollection(meta); err != nil {
				_ = mgr.Close()
				_ = d.Close()
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("docs")
			if err != nil {
				_ = mgr.Close()
				_ = d.Close()
				t.Fatalf("OpenCollection: %v", err)
			}
			if err := d.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}
			replayDir := t.TempDir()
			copyColumnStoreCommandWALReplayBenchmarkDirM10C(t, dir, replayDir)

			// Intentionally unsorted IDs to exercise WAL alignment.
			rawIDs := []string{"doc-03", "doc-01", "doc-04", "doc-02", "doc-05"}
			ids := make([][]byte, len(rawIDs))
			docs := make([][]byte, len(rawIDs))
			retainedTpl := make([][]byte, len(rawIDs))
			retainedJSON := make([][]byte, len(rawIDs))
			vectors := make([][]float32, len(rawIDs))
			wantDocs := make(map[string][]byte, len(rawIDs))
			for i, id := range rawIDs {
				vec := testTemplateV1UnitVec(i+1, dims)
				ids[i] = []byte(id)
				vectors[i] = vec
				fullObj := map[string]any{
					"id":         id,
					"lang":       "go",
					"state":      "open",
					"created_at": int64((i + 1) * 100),
					"body":       fmt.Sprintf("template typed batch projection document %s", id),
					"embedding":  vec,
				}
				fullJSON, fullTpl := testTemplateV1MustEncodeJSON(t, fullObj)
				docs[i] = fullTpl
				wantDocs[id] = fullJSON

				retObj := map[string]any{
					"id":         id,
					"lang":       "go",
					"state":      "open",
					"created_at": int64((i + 1) * 100),
					"body":       fmt.Sprintf("template typed batch projection document %s", id),
				}
				retJSON, retTpl := testTemplateV1MustEncodeJSON(t, retObj)
				retainedJSON[i] = retJSON
				retainedTpl[i] = retTpl
			}

			var retOpt [][][]byte
			switch mode {
			case "explicit_template_v1":
				retOpt = append(retOpt, retainedTpl)
			case "explicit_json":
				retOpt = append(retOpt, retainedJSON)
			}

			gotIDs, stats, err := col.InsertBatchWithStatsValidatedFloat32Projection(ids, docs, "embedding", VectorMetricCosine, vectors, retOpt...)
			if err != nil {
				t.Fatalf("InsertBatchWithStatsValidatedFloat32Projection: %v", err)
			}
			if len(gotIDs) != len(ids) || stats.ColumnPublishValidatedFloat32ProjectionRows != len(ids) {
				t.Fatalf("unexpected insert result ids=%d stats=%+v", len(gotIDs), stats)
			}

			// Verify command-WAL replay on fresh snapshot before mutations.
			for _, frame := range collectionCommandWALFrames(t, dir) {
				if frame.Kind == commitlog.CommandKindCollectionInsertBatchByID {
					writeCollectionCommandWALFrame(t, replayDir, frame.LSN, frame.Kind, frame.PayloadFormat, frame.Payload)
				}
			}
			replayDB := openCollectionCommandWALDB(t, replayDir)
			replayMgr := NewCollectionManager(replayDB)
			replayCol, err := replayMgr.OpenCollection("docs")
			if err != nil {
				t.Fatalf("replay OpenCollection: %v", err)
			}
			for _, id := range rawIDs {
				got, err := replayCol.Get([]byte(id))
				if err != nil || len(got) == 0 {
					t.Fatalf("replay Get(%q): got=%q err=%v", id, got, err)
				}
				testTemplateV1EqualJSON(t, got, wantDocs[id])
			}
			_ = replayMgr.Close()
			_ = replayDB.Close()

			// 1. Verify Get + MaterializeJSONInto on returned documents.
			mat, err := col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
			}
			for _, id := range rawIDs {
				got, err := col.Get([]byte(id))
				if err != nil {
					t.Fatalf("Get(%q): %v", id, err)
				}
				testTemplateV1EqualJSON(t, got, wantDocs[id])
				materialized, err := mat.MaterializeJSONInto(nil, got)
				if err != nil {
					t.Fatalf("MaterializeJSONInto(%q): %v", id, err)
				}
				testTemplateV1EqualJSON(t, materialized, wantDocs[id])
			}
			_ = mat.Close()

			// 2. Verify CollectionReadView.FetchDocumentsByID with ExcludePaths: ["embedding"]
			// skips loading/reconstructing float32 vector typed column parts.
			view, err := col.OpenCollectionReadView()
			if err != nil {
				t.Fatalf("OpenCollectionReadView: %v", err)
			}
			fetched, err := view.FetchDocumentsByID([][]byte{[]byte("doc-01"), []byte("doc-03")}, DocumentFetchOptions{
				ExcludePaths: []string{"embedding"},
			})
			if err != nil {
				_ = view.Close()
				t.Fatalf("FetchDocumentsByID ExcludePaths: %v", err)
			}
			if fetched.Stats.EmbeddingVectorReads != 0 || fetched.Stats.EmbeddingVectorBytes != 0 || fetched.Stats.TypedColumnRows != 0 {
				_ = view.Close()
				t.Fatalf("expected ExcludePaths to skip float32 column part reads, stats=%+v", fetched.Stats)
			}
			for _, r := range fetched.Results {
				if !r.Found || strings.Contains(string(r.Document), `"embedding"`) {
					_ = view.Close()
					t.Fatalf("unexpected projected doc for %q: found=%v doc=%s", r.ID, r.Found, r.Document)
				}
			}
			_ = view.Close()

			// 3. Verify ExportManagerJSONL round-trip.
			exportPath := filepath.Join(t.TempDir(), "export.jsonl")
			f, err := os.Create(exportPath)
			if err != nil {
				t.Fatalf("create export file: %v", err)
			}
			expStats, err := ExportManagerJSONL(mgr, f, ExportJSONLOptions{})
			closeErr := f.Close()
			if err != nil || closeErr != nil {
				t.Fatalf("ExportManagerJSONL: err=%v closeErr=%v", err, closeErr)
			}
			if expStats.Documents != int64(len(rawIDs)) {
				t.Fatalf("ExportManagerJSONL docs=%d want %d", expStats.Documents, len(rawIDs))
			}

			// 4. Verify online_delta quantized_rerank BEFORE RebuildVectorIndex!
			qVec := vectors[1] // doc-01
			preBuildVecResp, err := col.SearchVectorIndex(VectorIndexSearchOptions{
				IndexName:                 "embedding_graph",
				Query:                     qVec,
				TopK:                      3,
				EfSearch:                  16,
				QueryMode:                 VectorIndexQueryModeQuantizedRerank,
				QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
				QuantizedRerankCandidates: 8,
				IncludeDocuments:          true,
				DocumentFetchOptions:      DocumentFetchOptions{ExcludePaths: []string{"embedding"}},
			})
			if err != nil {
				t.Fatalf("pre-rebuild quantized_rerank SearchVectorIndex: %v", err)
			}
			if len(preBuildVecResp.Results) == 0 || string(preBuildVecResp.Results[0].ID) != "doc-01" {
				t.Fatalf("pre-rebuild quantized_rerank top1=%+v want doc-01", preBuildVecResp.Results)
			}
			if strings.Contains(string(preBuildVecResp.Results[0].Document), `"embedding"`) {
				t.Fatalf("pre-rebuild SearchVectorIndex did not exclude embedding: %s", preBuildVecResp.Results[0].Document)
			}

			// 5. RebuildVectorIndex + SearchVectorIndex (exact & quantized_rerank with ExcludePaths).
			status, err := col.RebuildVectorIndex("embedding_graph")
			if err != nil {
				t.Fatalf("RebuildVectorIndex: %v", err)
			}
			if !status.Loaded {
				t.Fatalf("RebuildVectorIndex status not loaded: %+v", status)
			}
			for _, qMode := range []VectorIndexQueryMode{VectorIndexQueryModeExact, VectorIndexQueryModeQuantizedRerank} {
				vOpts := VectorIndexSearchOptions{
					IndexName:            "embedding_graph",
					Query:                qVec,
					TopK:                 3,
					EfSearch:             16,
					QueryMode:            qMode,
					IncludeDocuments:     true,
					DocumentFetchOptions: DocumentFetchOptions{ExcludePaths: []string{"embedding"}},
				}
				if qMode == VectorIndexQueryModeQuantizedRerank {
					vOpts.QuantizedIndexName = testOnlineDeltaQuantizedIndexName
					vOpts.QuantizedRerankCandidates = 8
				}
				vResp, err := col.SearchVectorIndex(vOpts)
				if err != nil {
					t.Fatalf("post-rebuild SearchVectorIndex(%s): %v", qMode, err)
				}
				if len(vResp.Results) == 0 || string(vResp.Results[0].ID) != "doc-01" {
					t.Fatalf("post-rebuild SearchVectorIndex(%s) top1=%+v want doc-01", qMode, vResp.Results)
				}
				if strings.Contains(string(vResp.Results[0].Document), `"embedding"`) {
					t.Fatalf("post-rebuild SearchVectorIndex(%s) did not exclude embedding: %s", qMode, vResp.Results[0].Document)
				}
			}

			// 6. Online delta upsert + UpdateDocument + DeleteDocument over quantized base!
			hotVec := testTemplateV1UnitVec(99, dims)
			hotObj := map[string]any{
				"id":         "doc-hot",
				"lang":       "go",
				"state":      "open",
				"created_at": int64(900),
				"body":       "template typed batch projection document doc-hot",
				"embedding":  hotVec,
			}
			_, hotTpl := testTemplateV1MustEncodeJSON(t, hotObj)
			if _, _, err := col.InsertBatchWithStatsValidatedFloat32Projection(
				[][]byte{[]byte("doc-hot")},
				[][]byte{hotTpl},
				"embedding",
				VectorMetricCosine,
				[][]float32{hotVec},
			); err != nil {
				t.Fatalf("online insert doc-hot: %v", err)
			}

			// UpdateDocument on doc-02 with a new vector + state=closed.
			updVec := testTemplateV1UnitVec(77, dims)
			updObj := map[string]any{
				"id":         "doc-02",
				"lang":       "go",
				"state":      "closed",
				"created_at": int64(450),
				"body":       "template typed batch projection document doc-02 updated",
				"embedding":  updVec,
			}
			updJSON, updTpl := testTemplateV1MustEncodeJSON(t, updObj)
			if matched, modified, err := col.Update([]byte("doc-02"), func(_ []byte) ([]byte, bool, error) {
				return updTpl, true, nil
			}); err != nil || !matched || !modified {
				t.Fatalf("Update(doc-02): matched=%v modified=%v err=%v", matched, modified, err)
			}

			// DeleteDocument on doc-01.
			if deleted, err := col.DeleteDocument([]byte("doc-01")); err != nil || !deleted {
				t.Fatalf("DeleteDocument(doc-01): deleted=%v err=%v", deleted, err)
			}

			verifyPostMutations := func(stage string, c *Collection) {
				t.Helper()
				// Deleted doc-01 is gone.
				if got, err := c.Get([]byte("doc-01")); err != nil || got != nil {
					t.Fatalf("%s Get(doc-01) got=%q err=%v want nil", stage, got, err)
				}
				// Updated doc-02 matches new payload + vector.
				if got, err := c.Get([]byte("doc-02")); err != nil {
					t.Fatalf("%s Get(doc-02): %v", stage, err)
				} else {
					testTemplateV1EqualJSON(t, got, updJSON)
				}
				// quantized_rerank over online_delta finds doc-hot & doc-02 and never returns deleted doc-01!
				hotResp, err := c.SearchVectorIndex(VectorIndexSearchOptions{
					IndexName:                 "embedding_graph",
					Query:                     hotVec,
					TopK:                      5,
					EfSearch:                  16,
					QueryMode:                 VectorIndexQueryModeQuantizedRerank,
					QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
					QuantizedRerankCandidates: 8,
					IncludeDocuments:          true,
					DocumentFetchOptions:      DocumentFetchOptions{ExcludePaths: []string{"embedding"}},
				})
				if err != nil {
					t.Fatalf("%s SearchVectorIndex(doc-hot): %v", stage, err)
				}
				if len(hotResp.Results) == 0 || string(hotResp.Results[0].ID) != "doc-hot" {
					t.Fatalf("%s hot query top1=%+v want doc-hot", stage, hotResp.Results)
				}
				for _, r := range hotResp.Results {
					if string(r.ID) == "doc-01" {
						t.Fatalf("%s deleted doc-01 leaked into online quantized_rerank results", stage)
					}
					if strings.Contains(string(r.Document), `"embedding"`) {
						t.Fatalf("%s hot query did not exclude embedding: %s", stage, r.Document)
					}
				}
				updResp, err := c.SearchVectorIndex(VectorIndexSearchOptions{
					IndexName:                 "embedding_graph",
					Query:                     updVec,
					TopK:                      3,
					EfSearch:                  16,
					QueryMode:                 VectorIndexQueryModeQuantizedRerank,
					QuantizedIndexName:        testOnlineDeltaQuantizedIndexName,
					QuantizedRerankCandidates: 8,
				})
				if err != nil {
					t.Fatalf("%s SearchVectorIndex(doc-02 updated): %v", stage, err)
				}
				if len(updResp.Results) == 0 || string(updResp.Results[0].ID) != "doc-02" {
					t.Fatalf("%s updated query top1=%+v want doc-02", stage, updResp.Results)
				}

				// SearchHybrid with IndexStatePostfilter + ExcludePaths on TemplateV1 + typed storage!
				hResp, err := c.SearchHybrid(HybridSearchOptions{
					TopK: 10,
					Text: &HybridTextQuery{IndexName: "lexical", Query: "template typed batch projection", CandidateLimit: 32},
					ScalarFilter: &HybridScalarFilter{
						And: []HybridScalarFilter{
							{IndexName: "lang", Value: "go"},
							{IndexName: "state", Value: "open"},
							{IndexName: "created_at", Range: &IndexRangeOptions{
								Lower: IndexRangeBound{Value: int64(300), Inclusive: true},
								Upper: IndexRangeBound{Unbounded: true},
							}},
						},
					},
					ScalarFilterStrategy: HybridScalarFilterStrategyIndexStatePostfilter,
					IncludeDocuments:     true,
					DocumentFetchOptions: DocumentFetchOptions{ExcludePaths: []string{"embedding"}},
				})
				if err != nil {
					t.Fatalf("%s SearchHybrid: %v", stage, err)
				}
				var gotHybridIDs []string
				for _, r := range hResp.Results {
					gotHybridIDs = append(gotHybridIDs, string(r.ID))
					if strings.Contains(string(r.Document), `"embedding"`) {
						t.Fatalf("%s SearchHybrid did not exclude embedding: %s", stage, r.Document)
					}
				}
				slices.Sort(gotHybridIDs)
				// doc-01 deleted, doc-02 closed, doc-03 (created_at=100), doc-04 (300), doc-05 (500), doc-hot (900)
				wantHybridIDs := []string{"doc-04", "doc-05", "doc-hot"}
				if !slices.Equal(gotHybridIDs, wantHybridIDs) {
					t.Fatalf("%s SearchHybrid IDs=%v want %v", stage, gotHybridIDs, wantHybridIDs)
				}
			}

			verifyPostMutations("before_reopen", col)

			// Close & reopen DB and verify full durability.
			if err := mgr.Close(); err != nil {
				t.Fatal(err)
			}
			if err := d.Close(); err != nil {
				t.Fatal(err)
			}
			d2 := openCollectionCommandWALDB(t, dir)
			defer func() { _ = d2.Close() }()
			mgr2 := NewCollectionManager(d2)
			defer func() { _ = mgr2.Close() }()
			col2, err := mgr2.OpenCollection("docs")
			if err != nil {
				t.Fatalf("reopen OpenCollection: %v", err)
			}
			verifyPostMutations("after_reopen", col2)
		})
	}
}

func TestTemplateV1_ValidatedVectorFromDocumentV1(t *testing.T) {
	const dims = 4
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "tpl_vec",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
		},
		VectorIndexes: []VectorIndexDefinition{
			{
				Name:       "embedding_graph",
				Field:      "embedding",
				Metric:     VectorMetricCosine,
				Dimensions: dims,
				Encoding:   VectorIndexEncodingFloat32,
				Strategy:   VectorIndexStrategyColumnGraph,
			},
			{
				Name:       "nested_graph",
				Field:      "meta.vec",
				Metric:     VectorMetricCosine,
				Dimensions: dims,
				Encoding:   VectorIndexEncodingFloat32,
				Strategy:   VectorIndexStrategyColumnGraph,
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("tpl_vec")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	want := []float32{1, 2, 3, 4}
	_, validTD1I := testTemplateV1MustEncodeJSON(t, map[string]any{
		"id":        "v1",
		"embedding": want,
		"meta":      map[string]any{"vec": want},
	})
	got, err := col.ValidatedVectorFromDocumentV1("embedding_graph", DocumentFormatTemplateV1, validTD1I)
	if err != nil {
		t.Fatalf("ValidatedVectorFromDocumentV1(TD1I top-level): %v", err)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got=%v want=%v", got, want)
	}
	gotNested, err := col.ValidatedVectorFromDocumentV1("nested_graph", DocumentFormatTemplateV1, validTD1I)
	if err != nil {
		t.Fatalf("ValidatedVectorFromDocumentV1(TD1I nested): %v", err)
	}
	if !slices.Equal(gotNested, want) {
		t.Fatalf("nested got=%v want=%v", gotNested, want)
	}

	// Insert and also verify TD1D stored document extraction.
	if _, err := col.InsertBatch([][]byte{[]byte("v1")}, [][]byte{validTD1I}); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	stored, err := col.Get([]byte("v1"))
	if err != nil {
		t.Fatalf("Get(v1): %v", err)
	}
	gotStored, err := col.ValidatedVectorFromDocumentV1("embedding_graph", DocumentFormatTemplateV1, stored)
	if err != nil {
		t.Fatalf("ValidatedVectorFromDocumentV1(TD1D stored): %v", err)
	}
	if !slices.Equal(gotStored, want) {
		t.Fatalf("stored got=%v want=%v", gotStored, want)
	}

	// Also verify extractOnlineDeltaVector directly on TD1I.
	deltaVec, ok, err := extractOnlineDeltaVector(DocumentFormatTemplateV1, validTD1I, []string{"embedding"})
	if err != nil || !ok || !slices.Equal(deltaVec, want) {
		t.Fatalf("extractOnlineDeltaVector(TD1I): vec=%v ok=%v err=%v", deltaVec, ok, err)
	}

	// Negative cases: malformed, wrong format, missing, null, non-array, non-numeric, wrong dim, zero cosine norm.
	_, missingDoc := testTemplateV1MustEncodeJSON(t, map[string]any{"id": "missing"})
	_, nullDoc := testTemplateV1MustEncodeJSON(t, map[string]any{"id": "null", "embedding": nil})
	_, nonArrayDoc := testTemplateV1MustEncodeJSON(t, map[string]any{"id": "str", "embedding": "not-an-array"})
	_, nonNumericDoc := testTemplateV1MustEncodeJSON(t, map[string]any{"id": "bad_elem", "embedding": []any{1.0, "two", 3.0, 4.0}})
	_, wrongDimDoc := testTemplateV1MustEncodeJSON(t, map[string]any{"id": "short", "embedding": []float32{1, 2}})
	_, zeroNormDoc := testTemplateV1MustEncodeJSON(t, map[string]any{"id": "zero", "embedding": []float32{0, 0, 0, 0}})

	badCases := []struct {
		name   string
		format DocumentFormat
		doc    []byte
	}{
		{name: "malformed_bytes", format: DocumentFormatTemplateV1, doc: []byte("not-template-v1")},
		{name: "wrong_format_json", format: DocumentFormatJSON, doc: []byte(`{"id":"v1","embedding":[1,2,3,4]}`)},
		{name: "missing_field", format: DocumentFormatTemplateV1, doc: missingDoc},
		{name: "null_field", format: DocumentFormatTemplateV1, doc: nullDoc},
		{name: "non_array", format: DocumentFormatTemplateV1, doc: nonArrayDoc},
		{name: "non_numeric_element", format: DocumentFormatTemplateV1, doc: nonNumericDoc},
		{name: "wrong_dimensions", format: DocumentFormatTemplateV1, doc: wrongDimDoc},
		{name: "zero_norm_cosine", format: DocumentFormatTemplateV1, doc: zeroNormDoc},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := col.ValidatedVectorFromDocumentV1("embedding_graph", tc.format, tc.doc); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestTemplateV1_ExcludePaths_RowPrimary(t *testing.T) {
	const dims = 8
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "row_tpl",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
		},
		TextIndexes: []TextIndexDefinition{{
			Name:     "lexical",
			Fields:   []TextIndexField{{Field: "body"}},
			Analyzer: TextAnalyzerSimple,
		}},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("row_tpl")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Insert both a small doc (unslotted) and a wide doc (slotted >= td1sSlottedMinFields).
	_, smallTpl := testTemplateV1MustEncodeJSON(t, map[string]any{
		"id":        "small",
		"body":      "hello projection world",
		"embedding": testTemplateV1UnitVec(1, dims),
	})
	wideObj := map[string]any{
		"id":        "wide",
		"body":      "hello projection wide world",
		"embedding": testTemplateV1UnitVec(2, dims),
	}
	for i := 0; i < 12; i++ {
		wideObj[fmt.Sprintf("f%02d", i)] = fmt.Sprintf("val-%d", i)
	}
	_, wideTpl := testTemplateV1MustEncodeJSON(t, wideObj)

	if _, err := col.InsertBatch([][]byte{[]byte("small"), []byte("wide")}, [][]byte{smallTpl, wideTpl}); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	view, err := col.OpenCollectionReadView()
	if err != nil {
		t.Fatalf("OpenCollectionReadView: %v", err)
	}
	defer func() { _ = view.Close() }()

	resp, err := view.FetchDocumentsByID([][]byte{[]byte("small"), []byte("wide")}, DocumentFetchOptions{
		ExcludePaths: []string{"embedding"},
	})
	if err != nil {
		t.Fatalf("FetchDocumentsByID(ExcludePaths): %v", err)
	}
	if len(resp.Results) != 2 {
		t.Fatalf("got %d results want 2", len(resp.Results))
	}
	for _, r := range resp.Results {
		if !r.Found {
			t.Fatalf("doc %q not found", r.ID)
		}
		if strings.Contains(string(r.Document), `"embedding"`) {
			t.Fatalf("doc %q still contains embedding: %s", r.ID, r.Document)
		}
		var m map[string]any
		if err := json.Unmarshal(r.Document, &m); err != nil {
			t.Fatalf("doc %q invalid JSON %q: %v", r.ID, r.Document, err)
		}
		if m["id"] != string(r.ID) {
			t.Fatalf("doc %q id=%v", r.ID, m["id"])
		}
	}

	// Verify SearchText with ExcludePaths works on row-primary TemplateV1.
	textResp, err := col.SearchText(TextSearchOptions{
		IndexName:            "lexical",
		Query:                "projection",
		TopK:                 10,
		IncludeDocuments:     true,
		DocumentFetchOptions: DocumentFetchOptions{ExcludePaths: []string{"embedding"}},
	})
	if err != nil {
		t.Fatalf("SearchText(ExcludePaths): %v", err)
	}
	if len(textResp.Results) != 2 {
		t.Fatalf("SearchText got %d results want 2", len(textResp.Results))
	}
	for _, r := range textResp.Results {
		if strings.Contains(string(r.Document), `"embedding"`) {
			t.Fatalf("SearchText doc %q still contains embedding: %s", r.DocumentID, r.Document)
		}
	}
}

func TestTemplateV1_NativeHybridIndexStatePostfilterAndExcludePaths(t *testing.T) {
	dir := t.TempDir()
	_, _, c := openNativeTextPublicFormat(t, dir, treedb.ProfileCommandWALRelaxed, true, DocumentFormatTemplateV1, TextIndexVersionV2)
	_, docA := testTemplateV1MustEncodeJSON(t, map[string]any{
		"tenant":    "a",
		"content":   "alpha beta gamma",
		"embedding": []float32{1, 0},
	})
	_, docB := testTemplateV1MustEncodeJSON(t, map[string]any{
		"tenant":    "b",
		"content":   "alpha beta delta",
		"embedding": []float32{0, 1},
	})
	_, docC := testTemplateV1MustEncodeJSON(t, map[string]any{
		"content":   "alpha missing tenant",
		"embedding": []float32{1, 1},
	})
	if _, err := c.InsertBatch(
		[][]byte{[]byte("a"), []byte("b"), []byte("c")},
		[][]byte{docA, docB, docC},
	); err != nil {
		t.Fatalf("native TemplateV1 InsertBatch: %v", err)
	}

	// Equality with compact mode + zero doc scans.
	eqResp, err := c.SearchHybrid(HybridSearchOptions{
		TopK: 4,
		Text: &HybridTextQuery{
			IndexName:      "content",
			Query:          "alpha",
			CandidateLimit: 8,
		},
		ScalarFilter:         &HybridScalarFilter{IndexName: "tenant", Value: "a"},
		ScalarFilterStrategy: HybridScalarFilterStrategyIndexStatePostfilter,
	})
	if err != nil {
		t.Fatalf("native TemplateV1 index_state_postfilter equality: %v", err)
	}
	if len(eqResp.Results) != 1 || string(eqResp.Results[0].ID) != "a" {
		t.Fatalf("unexpected equality results: %+v", eqResp.Results)
	}
	if eqResp.Stats.FullDocumentScanFallbacks != 0 || eqResp.Stats.DocumentsFetched != 0 {
		t.Fatalf("expected zero doc scans/fetches: %+v", eqResp.Stats)
	}

	// Range + IncludeDocuments + ExcludePaths: ["embedding"].
	rangeResp, err := c.SearchHybrid(HybridSearchOptions{
		TopK: 4,
		Text: &HybridTextQuery{
			IndexName:      "content",
			Query:          "alpha",
			CandidateLimit: 8,
		},
		ScalarFilter: &HybridScalarFilter{
			IndexName: "tenant",
			Range: &IndexRangeOptions{
				Lower: IndexRangeBound{Value: "a", Inclusive: true},
				Upper: IndexRangeBound{Value: "b", Inclusive: true},
			},
		},
		ScalarFilterStrategy: HybridScalarFilterStrategyIndexStatePostfilter,
		IncludeDocuments:     true,
		DocumentFetchOptions: DocumentFetchOptions{ExcludePaths: []string{"embedding"}},
	})
	if err != nil {
		t.Fatalf("native TemplateV1 index_state_postfilter range+ExcludePaths: %v", err)
	}
	if len(rangeResp.Results) != 2 {
		t.Fatalf("expected 2 range results, got %d: %+v", len(rangeResp.Results), rangeResp.Results)
	}
	for _, r := range rangeResp.Results {
		if !r.DocumentFound || strings.Contains(string(r.Document), `"embedding"`) {
			t.Fatalf("native TemplateV1 doc %q failed ExcludePaths: found=%v doc=%s", r.ID, r.DocumentFound, r.Document)
		}
		var obj map[string]any
		if err := json.Unmarshal(r.Document, &obj); err != nil {
			t.Fatalf("native TemplateV1 projected doc %q invalid JSON %q: %v", r.ID, r.Document, err)
		}
		if obj["tenant"] == nil || obj["content"] == nil {
			t.Fatalf("native TemplateV1 projected doc %q missing fields: %s", r.ID, r.Document)
		}
	}
}

func TestTemplateV1_NonColumnRejectsPartialIndexOverlappingStrippedColumn(t *testing.T) {
	// 1. Direct unit checks: top-level and dotted PartialFilter dependencies
	// overlap declared stripped columns in both directions.
	for _, tc := range []struct {
		name      string
		colPath   string
		condField string
		want      bool
	}{
		{name: "exact_match", colPath: "status", condField: "status", want: true},
		{name: "nested_cond_under_col", colPath: "meta", condField: "meta.status", want: true},
		{name: "nested_col_under_cond", colPath: "meta.status", condField: "meta", want: true},
		{name: "disjoint", colPath: "embedding", condField: "status", want: false},
	} {
		idx := IndexDefinition{
			Name:      "lang_active",
			Field:     "lang",
			ValueType: IndexValueString,
			PartialFilter: &IndexPartialFilter{
				Conditions: []IndexPartialCondition{{
					Field: tc.condField,
					Op:    IndexPartialOpEq,
					Value: "active",
				}},
			},
		}
		if got := projectionColumnOverlapsScalarIndex(tc.colPath, idx); got != tc.want {
			t.Fatalf("%s: projectionColumnOverlapsScalarIndex(%q, partial(%q))=%v want %v", tc.name, tc.colPath, tc.condField, got, tc.want)
		}
	}

	// 2. End-to-end TemplateV1 non-column collection with declared `status`
	// column and a partial index on `lang` guarded by `status == "active"`:
	// both writes and index_state_postfilter must fail closed.
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	meta := &CollectionMeta{
		Name: "partial_stripped",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingTemplateV1,
				Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
				Columns: []ColumnStoreColumn{{
					Name:      "status",
					Path:      "status",
					ValueType: ColumnStoreValueString,
					Owner:     TypedStorageOwnerRowAsset,
				}},
			},
		},
		Indexes: []IndexDefinition{{
			Name:      "lang_active",
			Field:     "lang",
			ValueType: IndexValueString,
			Unique:    true,
			PartialFilter: &IndexPartialFilter{
				Conditions: []IndexPartialCondition{{
					Field: "status",
					Op:    IndexPartialOpEq,
					Value: "active",
				}},
			},
		}},
		TextIndexes: []TextIndexDefinition{{
			Name:     "lexical",
			Fields:   []TextIndexField{{Field: "body"}},
			Analyzer: TextAnalyzerSimple,
		}},
	}
	if columnStoreNonOverlappingRetainedScalarIndexesSupported(*meta) {
		t.Fatal("expected partial index depending on stripped column status to be rejected")
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("partial_stripped")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	_, doc := testTemplateV1MustEncodeJSON(t, map[string]any{
		"id":     "d1",
		"lang":   "go",
		"status": "active",
		"body":   "partial index stripped column regression",
	})
	if _, err := col.InsertBatch([][]byte{[]byte("d1")}, [][]byte{doc}); err == nil {
		t.Fatal("expected InsertBatch to fail closed when partial index depends on stripped column")
	}

	if _, err := col.SearchHybrid(HybridSearchOptions{
		TopK:                 5,
		Text:                 &HybridTextQuery{IndexName: "lexical", Query: "partial", CandidateLimit: 8},
		ScalarFilter:         &HybridScalarFilter{IndexName: "lang_active", Value: "go"},
		ScalarFilterStrategy: HybridScalarFilterStrategyIndexStatePostfilter,
	}); err == nil {
		t.Fatal("expected SearchHybrid index_state_postfilter to fail closed when partial index depends on stripped column")
	}

	// 3. Positive control: non-overlapping partial index (guarded by retained
	// `state == "open"`, while only `embedding` is stripped) succeeds end-to-end.
	posDir := t.TempDir()
	if err := backenddb.SaveFormatConfig(posDir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	posDB := openCollectionCommandWALDB(t, posDir)
	defer func() { _ = posDB.Close() }()
	posMgr := NewCollectionManager(posDB)
	defer func() { _ = posMgr.Close() }()

	const dims = 4
	posMeta := &CollectionMeta{
		Name: "partial_retained",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
			ColumnStore:    testTemplateV1VectorColumnStoreConfig(dims, ColumnRetainedPayloadNonColumn, ColumnRetainedPayloadEncodingTemplateV1),
		},
		Indexes: []IndexDefinition{{
			Name:      "lang_open",
			Field:     "lang",
			ValueType: IndexValueString,
			Unique:    true,
			PartialFilter: &IndexPartialFilter{
				Conditions: []IndexPartialCondition{{
					Field: "state",
					Op:    IndexPartialOpEq,
					Value: "open",
				}},
			},
		}},
		TextIndexes: []TextIndexDefinition{{
			Name:     "lexical",
			Fields:   []TextIndexField{{Field: "body"}},
			Analyzer: TextAnalyzerSimple,
		}},
		VectorIndexes: []VectorIndexDefinition{{
			Name:       "embedding_graph",
			Field:      "embedding",
			Metric:     VectorMetricCosine,
			Dimensions: dims,
			Encoding:   VectorIndexEncodingFloat32,
			Strategy:   VectorIndexStrategyColumnGraph,
		}},
	}
	if _, err := posMgr.CreateCollection(posMeta); err != nil {
		t.Fatalf("CreateCollection(pos): %v", err)
	}
	posCol, err := posMgr.OpenCollection("partial_retained")
	if err != nil {
		t.Fatalf("OpenCollection(pos): %v", err)
	}
	vec1 := testTemplateV1UnitVec(1, dims)
	vec2 := testTemplateV1UnitVec(2, dims)
	_, posDoc1 := testTemplateV1MustEncodeJSON(t, map[string]any{
		"id":        "p1",
		"lang":      "go",
		"state":     "open",
		"body":      "partial index retained predicate match",
		"embedding": vec1,
	})
	_, posDoc2 := testTemplateV1MustEncodeJSON(t, map[string]any{
		"id":        "p2",
		"lang":      "go",
		"state":     "closed",
		"body":      "partial index retained predicate excluded",
		"embedding": vec2,
	})
	if _, _, err := posCol.InsertBatchWithStatsValidatedFloat32Projection(
		[][]byte{[]byte("p1"), []byte("p2")},
		[][]byte{posDoc1, posDoc2},
		"embedding",
		VectorMetricCosine,
		[][]float32{vec1, vec2},
	); err != nil {
		t.Fatalf("InsertBatchWithStatsValidatedFloat32Projection(pos): %v", err)
	}
	hResp, err := posCol.SearchHybrid(HybridSearchOptions{
		TopK:                 5,
		Text:                 &HybridTextQuery{IndexName: "lexical", Query: "partial predicate", CandidateLimit: 8},
		ScalarFilter:         &HybridScalarFilter{IndexName: "lang_open", Value: "go"},
		ScalarFilterStrategy: HybridScalarFilterStrategyIndexStatePostfilter,
	})
	if err != nil {
		t.Fatalf("SearchHybrid(pos): %v", err)
	}
	if len(hResp.Results) != 1 || string(hResp.Results[0].ID) != "p1" {
		t.Fatalf("SearchHybrid(pos) got %+v want [p1]", hResp.Results)
	}
	// Delete p1 and verify unique partial key "go" can be re-inserted cleanly.
	if deleted, err := posCol.DeleteDocument([]byte("p1")); err != nil || !deleted {
		t.Fatalf("DeleteDocument(p1): deleted=%v err=%v", deleted, err)
	}
	_, posDoc3 := testTemplateV1MustEncodeJSON(t, map[string]any{
		"id":        "p3",
		"lang":      "go",
		"state":     "open",
		"body":      "partial index retained predicate reinserted",
		"embedding": vec1,
	})
	if _, _, err := posCol.InsertBatchWithStatsValidatedFloat32Projection(
		[][]byte{[]byte("p3")},
		[][]byte{posDoc3},
		"embedding",
		VectorMetricCosine,
		[][]float32{vec1},
	); err != nil {
		t.Fatalf("reinsert unique partial key after delete failed: %v", err)
	}
}

func BenchmarkTemplateV1_InsertBatchValidatedFloat32Projection(b *testing.B) {
	const (
		batchDocs = 256
		dims      = 128
	)
	ids := make([][]byte, batchDocs)
	vectors := make([][]float32, batchDocs)
	jsonDocs := make([][]byte, batchDocs)
	jsonRetained := make([][]byte, batchDocs)
	tplDocs := make([][]byte, batchDocs)
	tplRetained := make([][]byte, batchDocs)
	for i := 0; i < batchDocs; i++ {
		id := fmt.Sprintf("doc-%06d", i)
		ids[i] = []byte(id)
		vec := testTemplateV1UnitVec(i+1, dims)
		vectors[i] = vec
		fullObj := map[string]any{
			"id":         id,
			"repository": "snissn/gomap",
			"path":       fmt.Sprintf("TreeDB/collections/file_%03d.go", i),
			"language":   "go",
			"state":      "open",
			"kind":       "code",
			"author":     "engineer",
			"branch":     "main",
			"created_at": int64(1700000000 + i),
			"updated_at": int64(1700001000 + i),
			"body":       fmt.Sprintf("package collections // benchmark payload body %d with repeated template structure", i),
			"embedding":  vec,
		}
		jsonDocs[i], tplDocs[i] = testTemplateV1MustEncodeJSON(b, fullObj)
		retObj := map[string]any{
			"id":         id,
			"repository": "snissn/gomap",
			"path":       fmt.Sprintf("TreeDB/collections/file_%03d.go", i),
			"language":   "go",
			"state":      "open",
			"kind":       "code",
			"author":     "engineer",
			"branch":     "main",
			"created_at": int64(1700000000 + i),
			"updated_at": int64(1700001000 + i),
			"body":       fmt.Sprintf("package collections // benchmark payload body %d with repeated template structure", i),
		}
		jsonRetained[i], tplRetained[i] = testTemplateV1MustEncodeJSON(b, retObj)
	}

	for _, tc := range []struct {
		name     string
		format   DocumentFormat
		encoding ColumnRetainedPayloadEncoding
		docs     [][]byte
		retained [][]byte
	}{
		{name: "JSON", format: DocumentFormatJSON, encoding: ColumnRetainedPayloadEncodingJSON, docs: jsonDocs, retained: jsonRetained},
		{name: "TemplateV1", format: DocumentFormatTemplateV1, encoding: ColumnRetainedPayloadEncodingTemplateV1, docs: tplDocs, retained: tplRetained},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var lastDiskBytes int64
			var lastRetainedBytes int64
			for iter := 0; iter < b.N; iter++ {
				b.StopTimer()
				dir := b.TempDir()
				if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
					b.Fatal(err)
				}
				d := openCollectionCommandWALDB(b, dir)
				mgr := NewCollectionManager(d)
				cfg := testTemplateV1VectorColumnStoreConfig(dims, ColumnRetainedPayloadNonColumn, tc.encoding)
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name: "bench_docs",
					Options: CollectionOptions{
						DocumentFormat: tc.format,
						ColumnStore:    cfg,
					},
					Indexes: []IndexDefinition{
						{Name: "language", Field: "language", ValueType: IndexValueString},
						{Name: "state", Field: "state", ValueType: IndexValueString},
						{Name: "created_at", Field: "created_at", ValueType: IndexValueInt64},
					},
					TextIndexes: []TextIndexDefinition{{
						Name:     "lexical",
						Fields:   []TextIndexField{{Field: "body"}},
						Analyzer: TextAnalyzerSimple,
					}},
					VectorIndexes: []VectorIndexDefinition{{
						Name:       "embedding_graph",
						Field:      "embedding",
						Metric:     VectorMetricCosine,
						Dimensions: dims,
						Encoding:   VectorIndexEncodingFloat32,
						Strategy:   VectorIndexStrategyColumnGraph,
					}},
				}); err != nil {
					b.Fatal(err)
				}
				col, err := mgr.OpenCollection("bench_docs")
				if err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
				if _, _, err := col.InsertBatchWithStatsValidatedFloat32Projection(ids, tc.docs, "embedding", VectorMetricCosine, vectors, tc.retained); err != nil {
					b.Fatal(err)
				}
				if err := col.Flush(); err != nil {
					b.Fatal(err)
				}
				b.StopTimer()
				snap := d.AcquireSnapshot()
				if snap == nil {
					b.Fatal("AcquireSnapshot nil")
				}
				cat, err := loadCollectionCatalog(snap, "bench_docs")
				if err != nil || cat == nil {
					_ = snap.Close()
					b.Fatalf("loadCollectionCatalog: %v", err)
				}
				it, err := collectionIteratorAtCatalogRoot(snap, cat, collectionPrimaryRootName("bench_docs"), nil, nil, false)
				if err != nil {
					_ = snap.Close()
					b.Fatalf("primary iterator: %v", err)
				}
				var retainedTotal int64
				for it != nil && it.Valid() {
					if !it.IsDeleted() {
						retainedTotal += int64(len(it.UnsafeValue()))
					}
					it.Next()
				}
				if it != nil {
					_ = it.Close()
				}
				_ = snap.Close()
				lastRetainedBytes = retainedTotal
				if err := d.Checkpoint(); err != nil {
					b.Fatal(err)
				}
				lastDiskBytes = testTemplateV1DirBytes(b, dir)
				_ = mgr.Close()
				_ = d.Close()
			}
			b.ReportMetric(float64(lastRetainedBytes)/float64(batchDocs), "retained_bytes/doc")
			b.ReportMetric(float64(lastDiskBytes), "disk_total_bytes")
			b.ReportMetric(float64(lastDiskBytes)/float64(batchDocs), "disk_bytes/doc")
		})
	}
}

func BenchmarkTemplateV1_HybridIndexStatePostfilter(b *testing.B) {
	const numDocs = 512
	for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1} {
		b.Run(string(format), func(b *testing.B) {
			dir := b.TempDir()
			d, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = d.Close() }()
			mgr := NewCollectionManager(d)
			defer func() { _ = mgr.Close() }()
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "bench_hybrid",
				Options: CollectionOptions{
					DocumentFormat: format,
				},
				Indexes: []IndexDefinition{
					{Name: "lang", Field: "lang", ValueType: IndexValueString},
					{Name: "state", Field: "state", ValueType: IndexValueString},
					{Name: "created_at", Field: "created_at", ValueType: IndexValueInt64},
				},
				TextIndexes: []TextIndexDefinition{{
					Name:           "lexical",
					Fields:         []TextIndexField{{Field: "body"}},
					Analyzer:       TextAnalyzerSimple,
					StorePositions: true,
				}},
			}); err != nil {
				b.Fatal(err)
			}
			col, err := mgr.OpenCollection("bench_hybrid")
			if err != nil {
				b.Fatal(err)
			}
			ids := make([][]byte, numDocs)
			docs := make([][]byte, numDocs)
			for i := 0; i < numDocs; i++ {
				ids[i] = []byte(fmt.Sprintf("doc-%04d", i))
				body := "ordinary repository source code entry"
				if i%16 == 0 {
					body = "bohmian elastic electron carrier phase"
				}
				state := "open"
				if i%32 == 0 {
					state = "closed"
				}
				rawJSON, tplBytes := testTemplateV1MustEncodeJSON(b, map[string]any{
					"id":         string(ids[i]),
					"lang":       "go",
					"state":      state,
					"created_at": int64(1000 + i),
					"body":       body,
				})
				if format == DocumentFormatTemplateV1 {
					docs[i] = tplBytes
				} else {
					docs[i] = rawJSON
				}
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				b.Fatal(err)
			}
			opts := HybridSearchOptions{
				TopK: 10,
				Text: &HybridTextQuery{IndexName: "lexical", Query: "bohmian elastic electron", CandidateLimit: 32},
				ScalarFilter: &HybridScalarFilter{
					And: []HybridScalarFilter{
						{IndexName: "lang", Value: "go"},
						{IndexName: "state", Value: "open"},
						{IndexName: "created_at", Range: &IndexRangeOptions{
							Lower: IndexRangeBound{Value: int64(1050), Inclusive: true},
							Upper: IndexRangeBound{Value: int64(1500), Inclusive: true},
						}},
					},
				},
				ScalarFilterStrategy: HybridScalarFilterStrategyIndexStatePostfilter,
				ResultMode:           HybridResultModeCompact,
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				resp, err := col.SearchHybrid(opts)
				if err != nil || len(resp.Results) == 0 || resp.Stats.DocumentsFetched != 0 || resp.Stats.FullDocumentScanFallbacks != 0 {
					b.Fatalf("resp=%+v err=%v", resp, err)
				}
			}
		})
	}
}
