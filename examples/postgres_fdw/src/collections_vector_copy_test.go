package main

import (
	"math"
	"testing"
)

func TestVectorValidatedFloat32ProjectionPreFlushBufferedRead(t *testing.T) {
	dir := t.TempDir()
	owner, err := openFDWOwner(dir)
	if err != nil {
		t.Fatalf("openFDWOwner: %v", err)
	}
	defer func() { _ = owner.Close() }()

	const dim = 8
	spec := fdwTableSpec{
		Store:        "vec_preflush_test",
		Engine:       wireEngineVector,
		PKIdx:        0,
		IndexesOpt:   "category",
		VectorCol:    "emb",
		VectorDim:    dim,
		VectorMetric: "cosine",
		Columns: []fdwColumnSpec{
			{Name: "id", Type: colTypeInt8, NotNull: true},
			{Name: "category", Type: colTypeText, NotNull: true},
			{Name: "emb", Type: colTypeFloat4Array, NotNull: true},
		},
	}
	entry, _, err := owner.openOrCreateCollection(spec, false)
	if err != nil {
		t.Fatalf("openOrCreateCollection: %v", err)
	}
	if !entry.useValidatedFloat32Proj {
		t.Fatalf("expected EngineVector single-column non-column JSON table to enable useValidatedFloat32Proj")
	}

	const n = 16
	ids := make([][]byte, n)
	ops := make([]stagedMutOp, n)
	wantVecs := make([][]float32, n)
	for i := 0; i < n; i++ {
		pk, _ := encodePKBytes(colTypeInt8, collCell{i64: int64(i + 1)})
		ids[i] = pk
		vec := make([]float32, dim)
		for d := 0; d < dim; d++ {
			vec[d] = float32(i+1)*0.1 + float32(d+1)*0.01
		}
		wantVecs[i] = vec
		ops[i] = stagedMutOp{
			cells: []collCell{
				{i64: int64(i + 1)},
				{str: "cat_a"},
				{vec: vec},
			},
		}
	}

	if err := insertCellsBatch(entry, ids, ops); err != nil {
		t.Fatalf("insertCellsBatch: %v", err)
	}

	// Verify BEFORE any Flush() or RebuildVectorIndex(): both col.Get and readLiveRowLocked
	// must reconstruct the complete document including the float32 vector!
	cs := newCollSession(owner)
	defer cs.abort()
	for i := 0; i < n; i++ {
		raw, gerr := entry.col.Get(ids[i])
		if gerr != nil || raw == nil {
			t.Fatalf("pre-flush Get(%d): raw=%v err=%v", i+1, raw != nil, gerr)
		}
		cells, derr := cs.decodeStoredDocumentForEntry(entry, raw)
		if derr != nil {
			t.Fatalf("pre-flush decode(%d): %v", i+1, derr)
		}
		if cells[2].isNull || len(cells[2].vec) != dim {
			t.Fatalf("pre-flush Get(%d) missing vector: isNull=%v len=%d", i+1, cells[2].isNull, len(cells[2].vec))
		}
		for d := 0; d < dim; d++ {
			if math.Abs(float64(cells[2].vec[d]-wantVecs[i][d])) > 1e-6 {
				t.Fatalf("pre-flush Get(%d) vec[%d]=%v want %v", i+1, d, cells[2].vec[d], wantVecs[i][d])
			}
		}

		entry.mu.RLock()
		snap, rerr := cs.readLiveRowLocked(entry, ids[i])
		entry.mu.RUnlock()
		if rerr != nil || snap == nil {
			t.Fatalf("pre-flush readLiveRowLocked(%d): snap=%v err=%v", i+1, snap != nil, rerr)
		}
		if snap.cells[2].isNull || len(snap.cells[2].vec) != dim {
			t.Fatalf("pre-flush readLiveRowLocked(%d) missing vector: isNull=%v len=%d", i+1, snap.cells[2].isNull, len(snap.cells[2].vec))
		}
	}
}

func TestVectorValidatedFloat32ProjectionFallbackNonPrimaryIDColumn(t *testing.T) {
	dir := t.TempDir()
	owner, err := openFDWOwner(dir)
	if err != nil {
		t.Fatalf("openFDWOwner: %v", err)
	}
	defer func() { _ = owner.Close() }()

	const dim = 4
	spec := fdwTableSpec{
		Store:        "vec_non_pk_id_test",
		Engine:       wireEngineVector,
		PKIdx:        0,
		VectorCol:    "emb",
		VectorDim:    dim,
		VectorMetric: "cosine",
		Columns: []fdwColumnSpec{
			{Name: "pk", Type: colTypeInt8, NotNull: true},
			{Name: "id", Type: colTypeText, NotNull: true},
			{Name: "emb", Type: colTypeFloat4Array, NotNull: true},
		},
	}
	entry, _, err := owner.openOrCreateCollection(spec, false)
	if err != nil {
		t.Fatalf("openOrCreateCollection: %v", err)
	}
	if entry.useValidatedFloat32Proj {
		t.Fatalf("expected non-primary id text column schema to fall back from useValidatedFloat32Proj")
	}

	pk, _ := encodePKBytes(colTypeInt8, collCell{i64: 42})
	ops := []stagedMutOp{{
		cells: []collCell{
			{i64: 42},
			{str: "ordinary-label-not-matching-pk"},
			{vec: []float32{1, 0, 0, 0}},
		},
	}}
	if err := insertCellsBatch(entry, [][]byte{pk}, ops); err != nil {
		t.Fatalf("insertCellsBatch fallback failed: %v", err)
	}
	raw, err := entry.col.Get(pk)
	if err != nil || raw == nil {
		t.Fatalf("Get(42): raw=%v err=%v", raw != nil, err)
	}
	cs := newCollSession(owner)
	defer cs.abort()
	cells, err := cs.decodeStoredDocumentForEntry(entry, raw)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if cells[1].str != "ordinary-label-not-matching-pk" || len(cells[2].vec) != dim {
		t.Fatalf("unexpected decoded row: id=%q vecLen=%d", cells[1].str, len(cells[2].vec))
	}
}
