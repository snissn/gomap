package commitlog

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

func TestSealedSegmentSummary_IdentityAndSizeMatch(t *testing.T) {
	dir := t.TempDir()
	path1 := filepath.Join(dir, "seg1.log")
	path2 := filepath.Join(dir, "seg2.log")
	if err := os.WriteFile(path1, []byte("segment-one-bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path2, []byte("segment-two-bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	f1, err := os.Open(path1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f1.Close() }()
	info1, err := f1.Stat()
	if err != nil {
		t.Fatal(err)
	}
	id1, err := rootpublication.StableIdentityFromFile(f1)
	if err != nil {
		t.Fatal(err)
	}

	f2, err := os.Open(path2)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f2.Close() }()
	id2, err := rootpublication.StableIdentityFromFile(f2)
	if err != nil {
		t.Fatal(err)
	}

	var cache sealedCommandWALSummaryCache
	cache.maxSize = 2
	want := SealedCommandWALSegmentSummary{
		Lane:           0,
		SegmentSeq:     1,
		Identity:       id1,
		FileSize:       info1.Size(),
		ModTime:        info1.ModTime(),
		MinLSN:         1,
		MaxLSN:         10,
		Frames:         10,
		LogicalSize:    info1.Size(),
		ScannedBytes:   info1.Size(),
		ContiguousLSNs: true,
		Typed:          true,
	}
	cache.put(want)

	// Exact identity + size match succeeds.
	got, ok := cache.lookup(1, id1, info1.Size())
	if !ok {
		t.Fatalf("expected cache hit for exact identity and size")
	}
	if got.MinLSN != 1 || got.MaxLSN != 10 || got.Frames != 10 || !got.ContiguousLSNs {
		t.Fatalf("unexpected summary: %+v", got)
	}

	// Wrong size fails closed.
	if _, ok := cache.lookup(1, id1, info1.Size()+1); ok {
		t.Fatalf("expected cache miss on file size mismatch")
	}

	// Wrong identity fails closed.
	if _, ok := cache.lookup(1, id2, info1.Size()); ok {
		t.Fatalf("expected cache miss on physical identity mismatch")
	}

	// Eviction removes entry.
	cache.evict(1)
	if _, ok := cache.lookup(1, id1, info1.Size()); ok {
		t.Fatalf("expected cache miss after eviction")
	}

	// Bounded FIFO eviction enforces maxSize.
	for seq := uint64(1); seq <= 4; seq++ {
		s := want
		s.SegmentSeq = seq
		cache.put(s)
	}
	if _, ok := cache.lookup(1, id1, info1.Size()); ok {
		t.Fatalf("expected seq 1 to be evicted when maxSize=2")
	}
	if _, ok := cache.lookup(2, id1, info1.Size()); ok {
		t.Fatalf("expected seq 2 to be evicted when maxSize=2")
	}
	if _, ok := cache.lookup(3, id1, info1.Size()); !ok {
		t.Fatalf("expected seq 3 to remain cached")
	}
	if _, ok := cache.lookup(4, id1, info1.Size()); !ok {
		t.Fatalf("expected seq 4 to remain cached")
	}

	// Clear drops all entries.
	cache.clear()
	if _, ok := cache.lookup(4, id1, info1.Size()); ok {
		t.Fatalf("expected cache miss after clear")
	}
}
