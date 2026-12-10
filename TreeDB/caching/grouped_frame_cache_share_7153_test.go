package caching

import (
	"bytes"
	"fmt"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestHeapCache7153_CachedDBSharesBackendGroupedFrameCacheBudgetAndClearsOnCheckpoint(t *testing.T) {
	dir := t.TempDir()
	const wantBudget = 4 << 20
	backend, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityWALOffRelaxed,
		ValueLog: backenddb.ValueLogOptions{
			PointerThreshold:          1,
			GroupedFrameCacheMaxBytes: wantBudget,
			GroupedFrameCacheEntries:  128,
		},
	})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	defer func() { _ = backend.Close() }()

	cached, err := Open(dir, backend, Options{
		AllowUnsafe:              true,
		DisableWAL:               true,
		RelaxedSync:              true,
		ValueLogPointerThreshold: 1,
		ValueLogCompression:      uint8(backenddb.ValueLogCompressionBlock),
	})
	if err != nil {
		t.Fatalf("caching.Open: %v", err)
	}
	defer func() { _ = cached.Close() }()

	if cached.valueLogReader == nil {
		t.Fatal("expected valueLogReader to be initialized")
	}
	rStats := cached.valueLogReader.GroupedFrameCacheDetailedStats()
	if rStats.BudgetBytes != wantBudget {
		t.Fatalf("valueLogReader BudgetBytes=%d, want backend shared budget %d", rStats.BudgetBytes, wantBudget)
	}

	// Write enough values into memtable+vlog, read them before checkpoint, then Checkpoint.
	val := bytes.Repeat([]byte("cached-heap-7153-"), 16)
	b := cached.NewBatch()
	for i := 0; i < 128; i++ {
		if err := b.Set([]byte(fmt.Sprintf("k:%06d", i)), val); err != nil {
			t.Fatalf("Set: %v", err)
		}
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	_ = b.Close()

	for i := 0; i < 64; i++ {
		if _, err := cached.Get([]byte(fmt.Sprintf("k:%06d", i))); err != nil {
			t.Fatalf("Get: %v", err)
		}
	}

	if err := cached.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	after := cached.valueLogReader.GroupedFrameCacheDetailedStats()
	if after.Entries != 0 {
		t.Fatalf("expected Checkpoint to clear caching.DB.valueLogReader groupedFrameCache, got entries=%d", after.Entries)
	}
}
