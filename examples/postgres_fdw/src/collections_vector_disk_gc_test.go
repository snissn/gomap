package main

import (
	"context"
	"io/fs"
	"math/rand"
	"path/filepath"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
)

func walExcludedDirBytes(t *testing.T, root string) (int64, map[string]int64) {
	t.Helper()
	var total int64
	files := make(map[string]int64)
	_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		rel, rerr := filepath.Rel(root, path)
		if rerr != nil {
			return nil
		}
		lower := strings.ToLower(rel)
		if strings.Contains(lower, "/wal/") || strings.HasPrefix(lower, "wal/") || strings.HasSuffix(lower, ".wal") || strings.Contains(lower, "journal") {
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil {
			return nil
		}
		sz := info.Size()
		total += sz
		files[rel] = sz
		return nil
	})
	return total, files
}

func TestRebuildVectorIndexReclaimsSupersededColumnAssets(t *testing.T) {
	dir := t.TempDir()
	owner, err := openFDWOwner(dir)
	if err != nil {
		t.Fatalf("openFDWOwner: %v", err)
	}
	defer owner.Close()

	spec := fdwTableSpec{
		Store:                "vec_gc_10k_128",
		Engine:               wireEngineVector,
		PKIdx:                0,
		IndexesOpt:           "cat",
		VectorCol:            "emb",
		VectorDim:            128,
		VectorMetric:         "cosine",
		VectorM:              16,
		VectorEfConstruction: 64,
		VectorQuant:          "scalar_u8",
		VectorRepresentation: string(collections.VectorIndexRepresentationCosineNormalizedF32V1),
		Columns: []fdwColumnSpec{
			{Name: "id", Type: colTypeInt8, NotNull: true},
			{Name: "cat", Type: colTypeText, NotNull: true},
			{Name: "emb", Type: colTypeFloat4Array, NotNull: true},
		},
	}
	entry, _, err := owner.openOrCreateCollection(spec, false)
	if err != nil {
		t.Fatalf("openOrCreateCollection: %v", err)
	}

	rng := rand.New(rand.NewSource(42))
	const nRows = 10000
	const dims = 128
	const batch = 2000
	for off := 0; off < nRows; off += batch {
		ids := make([][]byte, batch)
		ops := make([]stagedMutOp, batch)
		for i := 0; i < batch; i++ {
			id := int64(off + i + 1)
			pk, _ := encodePKBytes(colTypeInt8, collCell{i64: id})
			ids[i] = pk
			vec := makeUnitVecP6(rng, dims)
			cat := "c" + string(rune('0'+(off+i)%10))
			ops[i] = stagedMutOp{cells: []collCell{{i64: id}, {str: cat}, {vec: vec}}}
		}
		if err := insertCellsBatch(entry, ids, ops); err != nil {
			t.Fatalf("insertCellsBatch off=%d: %v", off, err)
		}
	}

	beforeBytes, _ := walExcludedDirBytes(t, dir)
	ctx := context.Background()
	entry.mu.Lock()
	rberr := rebuildEntryVectorIndexLocked(ctx, entry)
	entry.mu.Unlock()
	if rberr != nil {
		t.Fatalf("rebuildEntryVectorIndexLocked: %v", rberr)
	}
	afterBytes, afterFiles := walExcludedDirBytes(t, dir)
	gcDry, err := entry.col.ColumnAssetGC(ctx, collections.ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("ColumnAssetGC DryRun: %v", err)
	}
	t.Logf("WAL-excl disk (10k x 128D): before_rebuild=%.2f MiB after_rebuild=%.2f MiB gcDry=%+v",
		float64(beforeBytes)/(1024*1024), float64(afterBytes)/(1024*1024), gcDry)
	for rel, sz := range afterFiles {
		if sz >= 128*1024 {
			t.Logf("  file %-72s %.2f MiB", rel, float64(sz)/(1024*1024))
		}
	}
	if !gcDry.Plan.Complete {
		t.Fatalf("expected complete GC reachability plan after rebuild")
	}
	if gcDry.SegmentsEligible != 0 {
		t.Fatalf("expected 0 eligible uncollected segments after rebuild, got %d", gcDry.SegmentsEligible)
	}
	if gcDry.Plan.Segments.Mixed != 0 || gcDry.Plan.RewriteDebtBytes != 0 {
		t.Fatalf("expected 0 mixed segments / rewrite debt after rebuild+GC: mixed=%d debt=%d", gcDry.Plan.Segments.Mixed, gcDry.Plan.RewriteDebtBytes)
	}
}
