package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func openTypedBulkVectorTestDB(t testing.TB, dir string) *backenddb.DB {
	t.Helper()
	d, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		DisableBackgroundPrune: true,
		CommandWAL:             true,
		ResolvedProfile:        backenddb.ProfileCommandWALDurable,
	})
	if err != nil {
		t.Fatalf("Open DB: %v", err)
	}
	return d
}

func openTypedBulkVectorTestCollection(t testing.TB, dims int, metric VectorMetric) (string, *backenddb.DB, *Collection, VectorIndexDefinition) {
	t.Helper()
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures:  []string{backenddb.RequiredFeatureCommandWALV1},
		DurabilityProfile: backenddb.ProfileCommandWALDurable,
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d := openTypedBulkVectorTestDB(t, dir)
	def, err := normalizeVectorIndexDefinition(VectorIndexDefinition{
		Name:           "embedding_graph",
		Field:          "embedding",
		Metric:         metric,
		Dimensions:     dims,
		M:              8,
		EfConstruction: 32,
		EfSearch:       32,
		Strategy:       VectorIndexStrategyColumnGraph,
	})
	if err != nil {
		_ = d.Close()
		t.Fatalf("normalizeVectorIndexDefinition: %v", err)
	}
	meta := typedBulkVectorCollectionMeta("vecs", dims, def)
	if _, err := NewCollectionManager(d).CreateCollection(&meta); err != nil {
		_ = d.Close()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := NewCollectionManager(d).OpenCollection("vecs")
	if err != nil {
		_ = d.Close()
		t.Fatalf("OpenCollection: %v", err)
	}
	return dir, d, col, def
}

func makeDeterministicUnitVectorsFlat(n, dims int) ([][]byte, []float32) {
	ids := make([][]byte, n)
	flat := make([]float32, n*dims)
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("vec-%06d", i))
		v := flat[i*dims : (i+1)*dims]
		var norm2 float64
		for d := 0; d < dims; d++ {
			x := float32(math.Sin(float64((i+1)*13+(d+1)*29) * 0.037))
			v[d] = x
			norm2 += float64(x) * float64(x)
		}
		inv := float32(1.0 / math.Sqrt(norm2))
		for d := 0; d < dims; d++ {
			v[d] *= inv
		}
	}
	return ids, flat
}

func TestBulkInsertFloat32Vectors_DurabilityReopenAndSearch(t *testing.T) {
	const (
		dims = 16
		n    = 250
	)
	dir, d, col, def := openTypedBulkVectorTestCollection(t, dims, VectorMetricCosine)
	ids, flat := makeDeterministicUnitVectorsFlat(n, dims)

	// Use a small BatchSize to force multi-chunk durable commits.
	out, stats, err := col.BulkInsertFloat32Vectors(ids, "embedding", flat, dims, TypedBulkInsertOptions{
		BatchSize: 37,
	})
	if err != nil {
		_ = d.Close()
		t.Fatalf("BulkInsertFloat32Vectors: %v", err)
	}
	if len(out) != n {
		_ = d.Close()
		t.Fatalf("returned IDs=%d want %d", len(out), n)
	}
	if stats.Documents != n {
		_ = d.Close()
		t.Fatalf("stats.Documents=%d want %d", stats.Documents, n)
	}
	if stats.ColumnPublishRows != n {
		_ = d.Close()
		t.Fatalf("stats.ColumnPublishRows=%d want %d", stats.ColumnPublishRows, n)
	}
	if stats.ColumnPublishTypedColumnBytes <= 0 {
		_ = d.Close()
		t.Fatalf("stats.ColumnPublishTypedColumnBytes=%d want >0", stats.ColumnPublishTypedColumnBytes)
	}
	if stats.ColumnPublishCommit <= 0 || stats.ColumnPublishCommitExclusiveTotal() <= 0 {
		_ = d.Close()
		t.Fatalf("expected positive commit timings: ColumnPublishCommit=%v exclusive=%v", stats.ColumnPublishCommit, stats.ColumnPublishCommitExclusiveTotal())
	}

	// Mutate caller buffers after return to verify ownership isolation.
	for i := range flat {
		flat[i] = -999
	}

	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and verify Get, RebuildVectorIndex, and SearchVectorIndex.
	reopened := openTypedBulkVectorTestDB(t, dir)
	defer reopened.Close()
	col2, err := NewCollectionManager(reopened).OpenCollection("vecs")
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}

	_, origFlat := makeDeterministicUnitVectorsFlat(n, dims)
	for _, idx := range []int{0, 36, 37, 123, n - 1} {
		raw, err := col2.Get(ids[idx])
		if err != nil {
			t.Fatalf("Get(%q): %v", ids[idx], err)
		}
		var doc struct {
			ID        string    `json:"id"`
			Embedding []float32 `json:"embedding"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("Unmarshal(%q): %v", ids[idx], err)
		}
		if doc.ID != string(ids[idx]) {
			t.Fatalf("doc.ID=%q want %q", doc.ID, ids[idx])
		}
		if len(doc.Embedding) != dims {
			t.Fatalf("doc.Embedding len=%d want %d", len(doc.Embedding), dims)
		}
		want := origFlat[idx*dims : (idx+1)*dims]
		for j := 0; j < dims; j++ {
			if math.Abs(float64(doc.Embedding[j]-want[j])) > 1e-5 {
				t.Fatalf("doc[%d].Embedding[%d]=%v want %v", idx, j, doc.Embedding[j], want[j])
			}
		}
	}

	if _, err := col2.RebuildVectorIndex(def.Name); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	target := 42
	query := origFlat[target*dims : (target+1)*dims]
	resp, err := col2.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName: def.Name,
		Query:     query,
		TopK:      5,
	})
	if err != nil {
		t.Fatalf("SearchVectorIndex: %v", err)
	}
	if len(resp.Results) == 0 {
		t.Fatalf("SearchVectorIndex returned 0 hits")
	}
	if !bytes.Equal(resp.Results[0].ID, ids[target]) {
		t.Fatalf("top-1 hit=%q want %q (score=%v)", resp.Results[0].ID, ids[target], resp.Results[0].Score)
	}
}

func TestBulkInsertTypedBatch_WithStringsAndSpecialIDs(t *testing.T) {
	_, d, col := openTypedMinimaCollection(t)
	defer d.Close()

	const n = 25
	const dims = 8
	ids := make([][]byte, n)
	flat := make([]float32, n*dims)
	contents := make([]string, n)
	users := make([]string, n)
	paths := make([]string, n)
	for i := 0; i < n; i++ {
		if i == 0 {
			ids[i] = []byte(`doc/"quoted"\0`)
		} else {
			ids[i] = []byte(fmt.Sprintf("doc-%03d", i))
		}
		flat[i*dims+(i%dims)] = 1.0
		contents[i] = fmt.Sprintf("searchable text %d", i)
		users[i] = fmt.Sprintf("user-%d", i%3)
		paths[i] = fmt.Sprintf("/p/%d", i)
	}

	cols := []TypedColumnBatch{
		{Name: "embedding", Float32VectorsFlat: flat},
		{Name: "content", Strings: contents},
		{Name: "user", Strings: users},
		{Name: "path", Strings: paths},
	}

	out, stats, err := col.BulkInsertTypedBatch(ids, nil, cols, TypedBulkInsertOptions{
		BatchSize: 7,
	})
	if err != nil {
		t.Fatalf("BulkInsertTypedBatch: %v", err)
	}
	if len(out) != n || stats.Documents != n {
		t.Fatalf("out=%d stats.Documents=%d want %d", len(out), stats.Documents, n)
	}

	raw, err := col.Get(ids[0])
	if err != nil {
		t.Fatalf("Get special ID: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("Unmarshal special ID doc: %v", err)
	}
	if doc["id"] != string(ids[0]) {
		t.Fatalf("id=%v want %q", doc["id"], ids[0])
	}
	if doc["content"] != contents[0] {
		t.Fatalf("content=%v want %q", doc["content"], contents[0])
	}
}

func TestBulkInsertFloat32Vectors_FailClosedValidation(t *testing.T) {
	const dims = 8
	cases := []struct {
		name    string
		mutate  func(ids [][]byte, flat []float32) ([][]byte, []float32, int)
		wantErr string
	}{
		{
			name: "dimension_mismatch_short",
			mutate: func(ids [][]byte, flat []float32) ([][]byte, []float32, int) {
				return ids, flat[:len(flat)-1], dims
			},
			wantErr: "flat length",
		},
		{
			name: "dimension_mismatch_schema",
			mutate: func(ids [][]byte, flat []float32) ([][]byte, []float32, int) {
				badDims := dims - 1
				return ids, make([]float32, len(ids)*badDims), badDims
			},
			wantErr: "dimensions mismatch",
		},
		{
			name: "nan_in_later_chunk",
			mutate: func(ids [][]byte, flat []float32) ([][]byte, []float32, int) {
				flat[(len(ids)-1)*dims+3] = float32(math.NaN())
				return ids, flat, dims
			},
			wantErr: "non-finite",
		},
		{
			name: "pos_inf_in_later_chunk",
			mutate: func(ids [][]byte, flat []float32) ([][]byte, []float32, int) {
				flat[(len(ids)-1)*dims+2] = float32(math.Inf(1))
				return ids, flat, dims
			},
			wantErr: "non-finite",
		},
		{
			name: "neg_inf_in_later_chunk",
			mutate: func(ids [][]byte, flat []float32) ([][]byte, []float32, int) {
				flat[(len(ids)-1)*dims+5] = float32(math.Inf(-1))
				return ids, flat, dims
			},
			wantErr: "non-finite",
		},
		{
			name: "cosine_zero_magnitude_in_later_chunk",
			mutate: func(ids [][]byte, flat []float32) ([][]byte, []float32, int) {
				base := (len(ids) - 1) * dims
				for d := 0; d < dims; d++ {
					flat[base+d] = 0
				}
				return ids, flat, dims
			},
			wantErr: "zero magnitude",
		},
		{
			name: "duplicate_id_across_chunks",
			mutate: func(ids [][]byte, flat []float32) ([][]byte, []float32, int) {
				ids[len(ids)-1] = append([]byte(nil), ids[0]...)
				return ids, flat, dims
			},
			wantErr: ErrDuplicateDocumentID.Error(),
		},
		{
			name: "empty_id",
			mutate: func(ids [][]byte, flat []float32) ([][]byte, []float32, int) {
				ids[len(ids)-1] = nil
				return ids, flat, dims
			},
			wantErr: "ID is empty",
		},
		{
			name: "invalid_utf8_id",
			mutate: func(ids [][]byte, flat []float32) ([][]byte, []float32, int) {
				ids[len(ids)-1] = []byte{0xff, 0xfe}
				return ids, flat, dims
			},
			wantErr: "UTF-8",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, d, col, _ := openTypedBulkVectorTestCollection(t, dims, VectorMetricCosine)
			defer d.Close()

			ids, flat := makeDeterministicUnitVectorsFlat(20, dims)
			ids, flat, callDims := tc.mutate(ids, flat)

			_, _, err := col.BulkInsertFloat32Vectors(ids, "embedding", flat, callDims, TypedBulkInsertOptions{
				BatchSize: 5,
			})
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err=%q want substring %q", err.Error(), tc.wantErr)
			}

			// Fail closed: row 0 from chunk 0 must NOT have been persisted.
			if len(ids) > 0 && len(ids[0]) > 0 {
				raw, getErr := col.Get(ids[0])
				if getErr != nil || raw != nil {
					t.Fatalf("fail-closed violated: Get(ids[0]) raw=%q err=%v want nil, nil", raw, getErr)
				}
			}
		})
	}
}

func TestInsertTypedBatchWithStats_FlatCarrierAmbiguityRejected(t *testing.T) {
	const dims = 8
	_, d, col, _ := openTypedBulkVectorTestCollection(t, dims, VectorMetricL2)
	defer d.Close()

	ids := [][]byte{[]byte("a")}
	retained := [][]byte{[]byte(`{"id":"a"}`)}
	vec := []float32{1, 2, 3, 4, 5, 6, 7, 8}
	_, _, err := col.InsertTypedBatchWithStats(ids, retained, []TypedColumnBatch{{
		Name:               "embedding",
		Float32Vectors:     [][]float32{vec},
		Float32VectorsFlat: vec,
	}})
	if err == nil {
		t.Fatal("expected carrier mismatch error when both Float32Vectors and Float32VectorsFlat are set")
	}
}

func TestBulkInsertFloat32Vectors_ConcurrentWritersRace(t *testing.T) {
	const (
		dims    = 16
		writers = 4
		perW    = 60
	)
	_, d, col, _ := openTypedBulkVectorTestCollection(t, dims, VectorMetricCosine)
	defer d.Close()

	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for w := 0; w < writers; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			ids := make([][]byte, perW)
			flat := make([]float32, perW*dims)
			for i := 0; i < perW; i++ {
				ids[i] = []byte(fmt.Sprintf("w%d-doc-%04d", w, i))
				flat[i*dims+(i%dims)] = 1.0
			}
			_, _, err := col.BulkInsertFloat32Vectors(ids, "embedding", flat, dims, TypedBulkInsertOptions{
				BatchSize:      15,
				SkipFinalFlush: true,
			})
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent BulkInsertFloat32Vectors: %v", err)
		}
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	for w := 0; w < writers; w++ {
		id := []byte(fmt.Sprintf("w%d-doc-%04d", w, perW-1))
		if _, err := col.Get(id); err != nil {
			t.Fatalf("Get(%q): %v", id, err)
		}
	}
}

func TestBulkInsertTypedBatch_RetainedJSONFailClosedAcrossChunks(t *testing.T) {
	const (
		dims = 8
		n    = 10
	)
	cases := []struct {
		name    string
		badRow  func(id []byte) []byte
		wantErr string
	}{
		{
			name: "invalid_json_in_chunk_2",
			badRow: func(id []byte) []byte {
				return []byte(`{"id":` + fmt.Sprintf("%q", id) + `,"broken":`)
			},
			wantErr: "valid JSON object",
		},
		{
			name: "mismatched_id_in_chunk_2",
			badRow: func(_ []byte) []byte {
				return []byte(`{"id":"wrong-id"}`)
			},
			wantErr: "want",
		},
		{
			name: "declared_column_overlap_in_chunk_2",
			badRow: func(id []byte) []byte {
				return []byte(fmt.Sprintf(`{"id":%q,"embedding":[1,0,0,0,0,0,0,0]}`, id))
			},
			wantErr: "overlaps or duplicates declared path",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, d, col, _ := openTypedBulkVectorTestCollection(t, dims, VectorMetricCosine)
			defer d.Close()

			ids, flat := makeDeterministicUnitVectorsFlat(n, dims)
			retained := make([][]byte, n)
			for i, id := range ids {
				retained[i] = []byte(fmt.Sprintf(`{"id":%q,"meta":"ok"}`, id))
			}
			// Corrupt a row that sits in chunk 2 (BatchSize=4 -> chunk 1 is [0:4], chunk 2 is [4:8]).
			retained[6] = tc.badRow(ids[6])

			cols := []TypedColumnBatch{{Name: "embedding", Float32VectorsFlat: flat}}
			_, _, err := col.BulkInsertTypedBatch(ids, retained, cols, TypedBulkInsertOptions{
				BatchSize: 4,
			})
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err=%q want substring %q", err.Error(), tc.wantErr)
			}

			// Fail closed: chunk 1 (ids[0..3]) must NOT have been committed.
			for i := 0; i < 4; i++ {
				raw, getErr := col.Get(ids[i])
				if getErr != nil || raw != nil {
					t.Fatalf("fail-closed violated: Get(ids[%d]) raw=%q err=%v want nil, nil", i, raw, getErr)
				}
			}
		})
	}
}

func TestBulkInsertTypedBatch_ChunkPlanningRespectsLargeRetainedPayload(t *testing.T) {
	const (
		dims = 8
		n    = 10
	)
	ids, flat := makeDeterministicUnitVectorsFlat(n, dims)
	retained := make([][]byte, n)
	largeBlob := strings.Repeat("a", 16<<10) // 16 KiB per row
	for i, id := range ids {
		retained[i] = []byte(fmt.Sprintf(`{"id":%q,"blob":%q}`, id, largeBlob))
	}
	cols := []TypedColumnBatch{{Name: "embedding", Float32VectorsFlat: flat}}

	// Verify chunk planner respects MaxChunkBytes (36 KiB fits 2 rows of ~16 KiB, not 3).
	const maxChunkBytes = 36 << 10
	var chunkSizes []int
	for start := 0; start < n; {
		end := planTypedBulkChunkEnd(start, ids, retained, cols, dims*4, 100, maxChunkBytes)
		if end <= start {
			t.Fatalf("planner made no progress at start=%d", start)
		}
		chunkSizes = append(chunkSizes, end-start)
		start = end
	}
	if len(chunkSizes) < 5 {
		t.Fatalf("expected >=5 chunks for 10x16KiB retained rows under 36KiB cap, got chunks=%v", chunkSizes)
	}
	for i, sz := range chunkSizes {
		if sz > 2 {
			t.Fatalf("chunk %d has %d rows (>2) under 36KiB cap; chunks=%v", i, sz, chunkSizes)
		}
	}

	// Also verify end-to-end persistence and reopen with large retained payloads.
	dir, d, col, _ := openTypedBulkVectorTestCollection(t, dims, VectorMetricCosine)
	out, stats, err := col.BulkInsertTypedBatch(ids, retained, cols, TypedBulkInsertOptions{
		BatchSize:     100,
		MaxChunkBytes: maxChunkBytes,
	})
	if err != nil {
		_ = d.Close()
		t.Fatalf("BulkInsertTypedBatch: %v", err)
	}
	if len(out) != n || stats.Documents != n {
		_ = d.Close()
		t.Fatalf("out=%d stats.Documents=%d want %d", len(out), stats.Documents, n)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened := openTypedBulkVectorTestDB(t, dir)
	defer reopened.Close()
	col2, err := NewCollectionManager(reopened).OpenCollection("vecs")
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}
	raw, err := col2.Get(ids[n-1])
	if err != nil {
		t.Fatalf("Get(last): %v", err)
	}
	var doc struct {
		ID   string `json:"id"`
		Blob string `json:"blob"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if doc.ID != string(ids[n-1]) || len(doc.Blob) != len(largeBlob) {
		t.Fatalf("reopened doc mismatch: id=%q blobLen=%d want %d", doc.ID, len(doc.Blob), len(largeBlob))
	}
}

func TestBulkInsertFloat32Vectors_NativeCollectionHandle(t *testing.T) {
	const (
		dims = 8
		n    = 20
	)
	dir := t.TempDir()
	owner, err := treedb.Open(nativeTypedGroupOptions(dir))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)

	meta := typedBulkVectorCollectionMeta("native_vecs", dims, VectorIndexDefinition{})
	meta.VectorIndexes = nil
	if _, err := mgr.CreateCollection(&meta); err != nil {
		_ = mgr.Close()
		_ = owner.Close()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("native_vecs")
	if err != nil {
		_ = mgr.Close()
		_ = owner.Close()
		t.Fatalf("OpenCollection: %v", err)
	}
	if col.nativeJSON == nil || col.db != nil {
		_ = mgr.Close()
		_ = owner.Close()
		t.Fatalf("expected native collection handle (nativeJSON!=nil, db==nil), got nativeJSON=%v db=%v", col.nativeJSON != nil, col.db != nil)
	}

	ids, flat := makeDeterministicUnitVectorsFlat(n, dims)
	// First half via BulkInsertFloat32Vectors (auto-generated retained JSON).
	out1, stats1, err := col.BulkInsertFloat32Vectors(ids[:10], "embedding", flat[:10*dims], dims, TypedBulkInsertOptions{
		BatchSize: 4,
	})
	if err != nil {
		_ = mgr.Close()
		_ = owner.Close()
		t.Fatalf("BulkInsertFloat32Vectors on native handle: %v", err)
	}
	if len(out1) != 10 || stats1.Documents != 10 {
		_ = mgr.Close()
		_ = owner.Close()
		t.Fatalf("out1=%d stats1.Documents=%d want 10", len(out1), stats1.Documents)
	}

	// Second half via BulkInsertTypedBatch with explicit retained JSON.
	retained2 := make([][]byte, 10)
	for i, id := range ids[10:] {
		retained2[i] = []byte(fmt.Sprintf(`{"id":%q,"batch":2}`, id))
	}
	out2, stats2, err := col.BulkInsertTypedBatch(ids[10:], retained2, []TypedColumnBatch{{
		Name:               "embedding",
		Float32VectorsFlat: flat[10*dims:],
	}}, TypedBulkInsertOptions{
		BatchSize: 4,
	})
	if err != nil {
		_ = mgr.Close()
		_ = owner.Close()
		t.Fatalf("BulkInsertTypedBatch on native handle: %v", err)
	}
	if len(out2) != 10 || stats2.Documents != 10 {
		_ = mgr.Close()
		_ = owner.Close()
		t.Fatalf("out2=%d stats2.Documents=%d want 10", len(out2), stats2.Documents)
	}

	if err := mgr.Close(); err != nil {
		_ = owner.Close()
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := owner.Close(); err != nil {
		t.Fatalf("owner.Close: %v", err)
	}

	// Reopen and verify all documents persisted across close+reopen.
	owner2, err := treedb.Open(nativeTypedGroupOptions(dir))
	if err != nil {
		t.Fatalf("reopen treedb.Open: %v", err)
	}
	defer func() { _ = owner2.Close() }()
	backend2, err := owner2.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("reopen NativeSemanticBackend: %v", err)
	}
	mgr2 := NewCollectionManager(backend2)
	defer func() { _ = mgr2.Close() }()
	col2, err := mgr2.OpenCollection("native_vecs")
	if err != nil {
		t.Fatalf("reopen OpenCollection: %v", err)
	}
	for _, idx := range []int{0, 5, 9, 10, 15, n - 1} {
		raw, err := col2.Get(ids[idx])
		if err != nil {
			t.Fatalf("reopen Get(%q): %v", ids[idx], err)
		}
		var doc struct {
			ID        string    `json:"id"`
			Embedding []float32 `json:"embedding"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("reopen Unmarshal(%q): %v", ids[idx], err)
		}
		if doc.ID != string(ids[idx]) || len(doc.Embedding) != dims {
			t.Fatalf("reopen doc[%d] id=%q dims=%d want id=%q dims=%d", idx, doc.ID, len(doc.Embedding), ids[idx], dims)
		}
		want := flat[idx*dims : (idx+1)*dims]
		for d := 0; d < dims; d++ {
			if math.Abs(float64(doc.Embedding[d]-want[d])) > 1e-5 {
				t.Fatalf("reopen doc[%d].Embedding[%d]=%v want %v", idx, d, doc.Embedding[d], want[d])
			}
		}
	}
}

func TestFlatVectorCarrierAdmissionAccounting(t *testing.T) {
	const (
		dims = 8
		n    = 4
	)
	ids, flat := makeDeterministicUnitVectorsFlat(n, dims)
	retained := make([][]byte, n)
	sliced := make([][]float32, n)
	for i, id := range ids {
		retained[i] = []byte(fmt.Sprintf(`{"id":%q}`, id))
		sliced[i] = flat[i*dims : (i+1)*dims]
	}
	slicedCols := []TypedColumnBatch{{Name: "embedding", Float32Vectors: sliced}}
	flatCols := []TypedColumnBatch{{Name: "embedding", Float32VectorsFlat: flat}}

	// 1. sourceImportInputBoundsV2 accepts small flat batch and rejects oversized flat batch.
	if err := sourceImportInputBoundsV2(ids, retained, flatCols); err != nil {
		t.Fatalf("sourceImportInputBoundsV2 small flat batch: %v", err)
	}
	oversized := make([]float32, MaxVectorPartitionSourceImportInputBytesV2/4+1)
	if err := sourceImportInputBoundsV2(ids[:1], retained[:1], []TypedColumnBatch{{Name: "embedding", Float32VectorsFlat: oversized}}); err == nil {
		t.Fatal("sourceImportInputBoundsV2 accepted oversized Float32VectorsFlat beyond cap")
	}

	// 2. nativeSourceImportCapacityV2 charges identical owned/work bytes for flat vs sliced.
	var chunk VectorPartitionSourceImportChunkV2
	ownedSliced, workSliced, err := nativeSourceImportCapacityV2(chunk, ids, retained, slicedCols)
	if err != nil {
		t.Fatalf("nativeSourceImportCapacityV2 sliced: %v", err)
	}
	ownedFlat, workFlat, err := nativeSourceImportCapacityV2(chunk, ids, retained, flatCols)
	if err != nil {
		t.Fatalf("nativeSourceImportCapacityV2 flat: %v", err)
	}
	if ownedFlat != ownedSliced || workFlat != workSliced {
		t.Fatalf("nativeSourceImportCapacityV2 mismatch: flat=(%d,%d) sliced=(%d,%d)", ownedFlat, workFlat, ownedSliced, workSliced)
	}

	// 3. typedUpsertGroupInputBytes charges identical bytes for flat vs sliced.
	bytesSliced := typedUpsertGroupInputBytes(ids, retained, slicedCols)
	bytesFlat := typedUpsertGroupInputBytes(ids, retained, flatCols)
	if bytesFlat != bytesSliced || bytesFlat <= 0 {
		t.Fatalf("typedUpsertGroupInputBytes mismatch: flat=%d sliced=%d", bytesFlat, bytesSliced)
	}
}

func TestMergeCollectionInsertStats(t *testing.T) {
	a := CollectionInsertStats{
		Documents:                                     10,
		Indexes:                                       2,
		RetainedPayloadSemanticStreamWorkerCount:      4,
		ColumnPublishBuildColumnDelta:                 1 * time.Millisecond,
		ColumnPublishBuildSystemDelta:                 2 * time.Millisecond,
		ColumnPublishCommit:                           10 * time.Millisecond,
		ColumnPublishWriteLockWait:                    3 * time.Millisecond,
		ColumnPublishPreflight:                        4 * time.Millisecond,
		ColumnPublishCommandWALAppend:                 5 * time.Millisecond,
		ColumnPublishOrderedRootApply:                 6 * time.Millisecond,
		ColumnPublishSystemRootApply:                  7 * time.Millisecond,
		ColumnPublishFinalize:                         8 * time.Millisecond,
		ColumnPublishPostFinalize:                     9 * time.Millisecond,
		ColumnPublishFinalizeCandidateDependencyBytes: 100,
		ColumnPublishFinalizeCandidateOwnedBytes:      200,
		ColumnPublishFinalizeAdmissionPendingBytes:    500,
		ColumnPublishFinalizeAdmissionPendingCommits:  3,
		ColumnPublishFinalizeHardAdmissionCount:       1,
		ColumnPublishRows:                             10,
		ColumnPublishTypedColumnBytes:                 4096,
		ColumnPublishTypedColumnCount:                 1,
		SecondaryRuns: []CollectionSecondaryRunStats{
			{IndexName: "idx_a", Entries: 10, KeyBytes: 120, AlreadySorted: true, Build: time.Millisecond},
		},
	}
	b := CollectionInsertStats{
		Documents:                                     15,
		Indexes:                                       2,
		RetainedPayloadSemanticStreamWorkerCount:      8,
		ColumnPublishBuildColumnDelta:                 2 * time.Millisecond,
		ColumnPublishBuildSystemDelta:                 3 * time.Millisecond,
		ColumnPublishCommit:                           12 * time.Millisecond,
		ColumnPublishWriteLockWait:                    1 * time.Millisecond,
		ColumnPublishPreflight:                        2 * time.Millisecond,
		ColumnPublishCommandWALAppend:                 3 * time.Millisecond,
		ColumnPublishOrderedRootApply:                 4 * time.Millisecond,
		ColumnPublishSystemRootApply:                  5 * time.Millisecond,
		ColumnPublishFinalize:                         6 * time.Millisecond,
		ColumnPublishPostFinalize:                     7 * time.Millisecond,
		ColumnPublishFinalizeCandidateDependencyBytes: 150,
		ColumnPublishFinalizeCandidateOwnedBytes:      250,
		ColumnPublishFinalizeAdmissionPendingBytes:    300,
		ColumnPublishFinalizeAdmissionPendingCommits:  7,
		ColumnPublishFinalizeHardAdmissionCount:       2,
		ColumnPublishRows:                             15,
		ColumnPublishTypedColumnBytes:                 6144,
		ColumnPublishTypedColumnCount:                 1,
		SecondaryRuns: []CollectionSecondaryRunStats{
			{IndexName: "idx_a", Entries: 15, KeyBytes: 180, AlreadySorted: false, Build: 2 * time.Millisecond},
			{IndexName: "idx_b", Entries: 5, KeyBytes: 50, AlreadySorted: true, Build: time.Millisecond},
		},
	}

	var dst CollectionInsertStats
	mergeCollectionInsertStats(&dst, a)
	mergeCollectionInsertStats(&dst, b)

	if dst.Documents != 25 || dst.ColumnPublishRows != 25 || dst.ColumnPublishTypedColumnBytes != 10240 || dst.ColumnPublishTypedColumnCount != 2 {
		t.Fatalf("unexpected summed publish counts: docs=%d rows=%d bytes=%d count=%d", dst.Documents, dst.ColumnPublishRows, dst.ColumnPublishTypedColumnBytes, dst.ColumnPublishTypedColumnCount)
	}
	if dst.ColumnPublishCommit != 22*time.Millisecond {
		t.Fatalf("ColumnPublishCommit=%v want 22ms", dst.ColumnPublishCommit)
	}
	wantExclusive := a.ColumnPublishCommitExclusiveTotal() + b.ColumnPublishCommitExclusiveTotal()
	if dst.ColumnPublishCommitExclusiveTotal() != wantExclusive {
		t.Fatalf("ColumnPublishCommitExclusiveTotal=%v want %v", dst.ColumnPublishCommitExclusiveTotal(), wantExclusive)
	}
	if dst.ColumnPublishFinalizeAdmissionPendingBytes != 500 || dst.ColumnPublishFinalizeAdmissionPendingCommits != 7 {
		t.Fatalf("pending-admission maxima mismatch: bytes=%d commits=%d want 500, 7", dst.ColumnPublishFinalizeAdmissionPendingBytes, dst.ColumnPublishFinalizeAdmissionPendingCommits)
	}
	if dst.ColumnPublishFinalizeCandidateDependencyBytes != 250 || dst.ColumnPublishFinalizeCandidateOwnedBytes != 450 || dst.ColumnPublishFinalizeHardAdmissionCount != 3 {
		t.Fatalf("candidate sums mismatch: dep=%d owned=%d hard=%d", dst.ColumnPublishFinalizeCandidateDependencyBytes, dst.ColumnPublishFinalizeCandidateOwnedBytes, dst.ColumnPublishFinalizeHardAdmissionCount)
	}
	if dst.RetainedPayloadSemanticStreamWorkerCount != 8 {
		t.Fatalf("worker count max=%d want 8", dst.RetainedPayloadSemanticStreamWorkerCount)
	}
	if len(dst.SecondaryRuns) != 2 || dst.SecondaryRuns[0].Entries != 25 || dst.SecondaryRuns[0].AlreadySorted || dst.SecondaryRuns[1].IndexName != "idx_b" {
		t.Fatalf("SecondaryRuns merge mismatch: %+v", dst.SecondaryRuns)
	}

	// Reflection guard: ensure every exported scalar/duration field of
	// CollectionInsertStats is merged by mergeCollectionInsertStats.
	var populated CollectionInsertStats
	rv := reflect.ValueOf(&populated).Elem()
	for i := 0; i < rv.NumField(); i++ {
		f := rv.Field(i)
		switch f.Kind() {
		case reflect.Int, reflect.Int64:
			f.SetInt(1)
		case reflect.Uint64:
			f.SetUint(1)
		}
	}
	var merged CollectionInsertStats
	mergeCollectionInsertStats(&merged, populated)
	mv := reflect.ValueOf(merged)
	rt := mv.Type()
	for i := 0; i < mv.NumField(); i++ {
		f := mv.Field(i)
		switch f.Kind() {
		case reflect.Int, reflect.Int64:
			if f.Int() == 0 {
				t.Fatalf("mergeCollectionInsertStats dropped field %s", rt.Field(i).Name)
			}
		case reflect.Uint64:
			if f.Uint() == 0 {
				t.Fatalf("mergeCollectionInsertStats dropped field %s", rt.Field(i).Name)
			}
		}
	}
}

func TestBulkInsertFloat32Vectors_FilteredAndOrdinalSearch(t *testing.T) {
	const (
		dims = 32
		n    = 200
	)
	_, d, col, def := openTypedBulkVectorTestCollection(t, dims, VectorMetricCosine)
	defer func() { _ = d.Close() }()

	ids, flat := makeDeterministicUnitVectorsFlat(n, dims)
	if _, _, err := col.BulkInsertFloat32Vectors(ids, "embedding", flat, dims, TypedBulkInsertOptions{
		BatchSize: 64,
	}); err != nil {
		t.Fatalf("BulkInsertFloat32Vectors: %v", err)
	}
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	allowIDs := make([][]byte, 0, n/5)
	for i := 0; i < n; i += 5 {
		allowIDs = append(allowIDs, ids[i])
	}
	allowSet := NewSortedDocIDSet(allowIDs)

	prep, err := col.PrepareVectorOrdinalFilter(def.Name, allowSet)
	if err != nil {
		t.Fatalf("PrepareVectorOrdinalFilter: %v", err)
	}
	if got := prep.EligibleBaseCount(); got != len(allowIDs) {
		t.Fatalf("EligibleBaseCount=%d want %d", got, len(allowIDs))
	}

	opts := VectorIndexSearchOptions{
		IndexName: def.Name,
		Query:     flat[:dims],
		TopK:      5,
		EfSearch:  32,
	}
	respFiltered, err := col.SearchVectorIndexFiltered(context.Background(), opts, allowSet)
	if err != nil {
		t.Fatalf("SearchVectorIndexFiltered: %v", err)
	}
	respOrdinal, err := col.SearchVectorIndexWithOrdinalFilter(context.Background(), opts, prep)
	if err != nil {
		t.Fatalf("SearchVectorIndexWithOrdinalFilter: %v", err)
	}
	if len(respFiltered.Results) != 5 || len(respOrdinal.Results) != 5 {
		t.Fatalf("filtered=%d ordinal=%d want 5", len(respFiltered.Results), len(respOrdinal.Results))
	}
	if !bytes.Equal(respFiltered.Results[0].ID, ids[0]) || !bytes.Equal(respOrdinal.Results[0].ID, ids[0]) {
		t.Fatalf("top-1 mismatch: filtered=%q ordinal=%q want %q", respFiltered.Results[0].ID, respOrdinal.Results[0].ID, ids[0])
	}
}
