package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"runtime"
	"sync"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
)

func TestVectorSearcherPoolConcurrentFilteredAndInvalidation(t *testing.T) {
	dir := t.TempDir()
	owner, err := openFDWOwner(dir)
	if err != nil {
		t.Fatalf("openFDWOwner: %v", err)
	}
	defer func() { _ = owner.Close() }()

	const dim = 16
	spec := fdwTableSpec{
		Store:        "vec_pool_test",
		Engine:       wireEngineVector,
		PKIdx:        0,
		IndexesOpt:   "category",
		VectorCol:    "emb",
		VectorDim:    dim,
		VectorMetric: "cosine",
		Columns: []fdwColumnSpec{
			{Name: "id", Type: colTypeInt8, NotNull: true},
			{Name: "category", Type: colTypeInt8, NotNull: true},
			{Name: "emb", Type: colTypeFloat4Array, NotNull: true},
		},
	}
	entry, _, err := owner.openOrCreateCollection(spec, false)
	if err != nil {
		t.Fatalf("openOrCreateCollection: %v", err)
	}

	for i := 0; i < 80; i++ {
		vec := make([]float32, dim)
		for d := 0; d < dim; d++ {
			vec[d] = float32(math.Sin(float64(i*5+d*3))) + 0.1
		}
		doc, err := json.Marshal(map[string]any{
			"id":       i,
			"category": i % 4,
			"emb":      vec,
		})
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		pk, _ := encodePKBytes(colTypeInt8, collCell{i64: int64(i)})
		if _, err := entry.col.Insert(pk, doc); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	entry.mu.Lock()
	if err := rebuildEntryVectorIndexLocked(context.Background(), entry); err != nil {
		entry.mu.Unlock()
		t.Fatalf("rebuild: %v", err)
	}
	entry.version.Add(1)
	entry.mu.Unlock()

	query := make([]float32, dim)
	for d := 0; d < dim; d++ {
		query[d] = float32(math.Cos(float64(d * 2)))
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			ctx := context.Background()
			cat := int64(gid % 4)
			preds := []wirePredSpec{{colIdx: 1, op: collPredEq, litType: collLitInt64, i64: cat}}
			for iter := 0; iter < 15; iter++ {
				entry.mu.RLock()
				s, ver, serr := entry.acquireVectorSearcherUnderRLock()
				if serr != nil || s == nil {
					entry.mu.RUnlock()
					errCh <- fmt.Errorf("acquire: s=%v err=%v", s, serr)
					return
				}
				ordFilter, ok := entry.getOrEvalVecOrdinalFilterUnderRLock(ctx, s, preds)
				if !ok || ordFilter == nil || ordFilter.EligibleCount() != 20 {
					entry.releaseVectorSearcher(s, ver)
					entry.mu.RUnlock()
					errCh <- fmt.Errorf("filter: ok=%v count=%d", ok, ordFilter.EligibleCount())
					return
				}
				resp, verr := s.SearchFiltered(ctx, collections.VectorIndexSearcherSearchOptions{
					Query:              query,
					TopK:               5,
					ExactFilterMaxDocs: 8192,
					StatsMode:          collections.VectorIndexSearchStatsModeMinimal,
				}, ordFilter)
				entry.releaseVectorSearcher(s, ver)
				entry.mu.RUnlock()
				if verr != nil || len(resp.Results) != 5 {
					errCh <- fmt.Errorf("SearchFiltered: len=%d err=%v", len(resp.Results), verr)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Verify version bump + closeVectorSearcherLocked cleanly drains pool & filter cache.
	entry.mu.Lock()
	entry.version.Add(1)
	entry.closeVectorSearcherLocked()
	entry.mu.Unlock()

	entry.vecSearcherMu.Lock()
	poolLen := len(entry.vecSearcherPool)
	cacheLen := len(entry.vecOrdinalFilterCache)
	entry.vecSearcherMu.Unlock()
	if poolLen != 0 || cacheLen != 0 {
		t.Fatalf("expected drained pool & cache after invalidation, got pool=%d cache=%d", poolLen, cacheLen)
	}
}

func TestRebuildEntryVectorIndexPrewarmsSearcherPool(t *testing.T) {
	dir := t.TempDir()
	owner, err := openFDWOwner(dir)
	if err != nil {
		t.Fatalf("openFDWOwner: %v", err)
	}
	defer func() { _ = owner.Close() }()

	const dim = 16
	spec := fdwTableSpec{
		Store:        "vec_prewarm_test",
		Engine:       wireEngineVector,
		PKIdx:        0,
		IndexesOpt:   "category",
		VectorCol:    "emb",
		VectorDim:    dim,
		VectorMetric: "cosine",
		Columns: []fdwColumnSpec{
			{Name: "id", Type: colTypeInt8, NotNull: true},
			{Name: "category", Type: colTypeInt8, NotNull: true},
			{Name: "emb", Type: colTypeFloat4Array, NotNull: true},
		},
	}
	entry, _, err := owner.openOrCreateCollection(spec, false)
	if err != nil {
		t.Fatalf("openOrCreateCollection: %v", err)
	}
	for i := 0; i < 40; i++ {
		vec := make([]float32, dim)
		for d := 0; d < dim; d++ {
			vec[d] = float32(math.Sin(float64(i*7+d*3))) + 0.2
		}
		doc, err := json.Marshal(map[string]any{
			"id":       i,
			"category": i % 4,
			"emb":      vec,
		})
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		pk, _ := encodePKBytes(colTypeInt8, collCell{i64: int64(i)})
		if _, err := entry.col.Insert(pk, doc); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}

	entry.mu.Lock()
	if err := rebuildEntryVectorIndexLocked(context.Background(), entry); err != nil {
		entry.mu.Unlock()
		t.Fatalf("rebuild: %v", err)
	}
	entry.mu.Unlock()

	want := runtime.GOMAXPROCS(0)
	if want > 4 {
		want = 4
	}
	if want < 1 {
		want = 1
	}

	entry.vecSearcherMu.Lock()
	gotPool := len(entry.vecSearcherPool)
	readySet := entry.vecSearcherReadySet
	ready := entry.vecSearcherReady
	entry.vecSearcherMu.Unlock()
	if gotPool != want {
		t.Fatalf("expected %d pre-warmed searchers in pool after rebuild, got %d", want, gotPool)
	}
	if !readySet || !ready {
		t.Fatalf("expected vecSearcherReady=true after pre-warm, got set=%v ready=%v", readySet, ready)
	}

	// Acquire all pre-warmed searchers concurrently without triggering cold opens.
	entry.mu.RLock()
	held := make([]*collections.VectorIndexSearcher, 0, want)
	vers := make([]uint64, 0, want)
	for i := 0; i < want; i++ {
		s, ver, aerr := entry.acquireVectorSearcherUnderRLock()
		if aerr != nil || s == nil {
			entry.mu.RUnlock()
			t.Fatalf("acquire %d: s=%v err=%v", i, s, aerr)
		}
		held = append(held, s)
		vers = append(vers, ver)
	}
	for i, s := range held {
		entry.releaseVectorSearcher(s, vers[i])
	}
	entry.mu.RUnlock()
}
