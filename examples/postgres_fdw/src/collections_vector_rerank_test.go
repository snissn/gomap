package main

import (
	"context"
	"math/rand"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
)

func TestQuantizedRerankPreservesDefaultEfSearch(t *testing.T) {
	dir := t.TempDir()
	owner, err := openFDWOwner(dir)
	if err != nil {
		t.Fatalf("openFDWOwner: %v", err)
	}
	defer owner.Close()

	spec := fdwTableSpec{
		Store:                "vec_rerank_ef",
		Engine:               wireEngineVector,
		PKIdx:                0,
		IndexesOpt:           "cat",
		VectorCol:            "emb",
		VectorDim:            64,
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
	if got := entry.vectorDefaultEfSearch(); got != 64 {
		t.Fatalf("vectorDefaultEfSearch()=%d want 64", got)
	}

	rng := rand.New(rand.NewSource(7))
	const nRows = 1000
	ids := make([][]byte, nRows)
	ops := make([]stagedMutOp, nRows)
	for i := 0; i < nRows; i++ {
		id := int64(i + 1)
		pk, _ := encodePKBytes(colTypeInt8, collCell{i64: id})
		ids[i] = pk
		ops[i] = stagedMutOp{cells: []collCell{{i64: id}, {str: "c0"}, {vec: makeUnitVecP6(rng, 64)}}}
	}
	if err := insertCellsBatch(entry, ids, ops); err != nil {
		t.Fatalf("insertCellsBatch: %v", err)
	}
	entry.mu.Lock()
	err = rebuildEntryVectorIndexLocked(context.Background(), entry)
	entry.mu.Unlock()
	if err != nil {
		t.Fatalf("rebuildEntryVectorIndexLocked: %v", err)
	}

	entry.mu.RLock()
	searcher, ver, serr := entry.acquireVectorSearcherUnderRLock()
	entry.mu.RUnlock()
	if serr != nil || searcher == nil {
		t.Fatalf("acquireVectorSearcherUnderRLock: s=%v err=%v", searcher, serr)
	}
	defer entry.releaseVectorSearcher(searcher, ver)

	q := makeUnitVecP6(rng, 64)
	rerankResp, err := searcher.Search(collections.VectorIndexSearcherSearchOptions{
		Query:                     q,
		TopK:                      10,
		EfSearch:                  entry.vectorDefaultEfSearch(),
		StatsMode:                 collections.VectorIndexSearchStatsModeMinimal,
		QueryMode:                 collections.VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "scalar_u8",
		QuantizedRerankCandidates: 30,
	})
	if err != nil {
		t.Fatalf("quantized_rerank Search: %v", err)
	}
	if len(rerankResp.Results) != 10 {
		t.Fatalf("got %d results want 10", len(rerankResp.Results))
	}
	for i := 1; i < len(rerankResp.Results); i++ {
		if rerankResp.Results[i].Score > rerankResp.Results[i-1].Score+1e-6 {
			t.Fatalf("results not sorted descending at %d: %v > %v", i, rerankResp.Results[i].Score, rerankResp.Results[i-1].Score)
		}
	}
}
