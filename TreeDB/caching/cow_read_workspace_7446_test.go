package caching

import (
	"bytes"
	"fmt"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/page"
)

func BenchmarkCOWReadWorkspace7446_ReadPinnedLeafMiss(b *testing.B) {
	dir := b.TempDir()
	backend, err := backenddb.Open(backenddb.Options{
		Dir:                        dir,
		IndexOuterLeavesInValueLog: true,
		LeafPageReadCacheEntries:   -1, // disable cache to isolate readPinnedLeaf miss decode path
	})
	if err != nil {
		b.Fatal(err)
	}
	db, err := Open(dir, backend, Options{
		DisableWAL:                 true,
		AllowUnsafe:                true,
		MemtableMode:               "cow_btree",
		FlushThreshold:             1 << 30,
		IndexOuterLeavesInValueLog: true,
		ValueLogPointerThreshold:   256,
		ValueLogCompression:        uint8(vlogCompressionBlock),
		ValueLogBlockCodec:         uint8(valuelog.BlockCodecLZ4),
	})
	if err != nil {
		_ = backend.Close()
		b.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	val := bytes.Repeat([]byte("leaf-miss-bench-val-"), 8)
	for i := 0; i < 64; i++ {
		if err := db.Set([]byte(fmt.Sprintf("k%04d", i)), val); err != nil {
			b.Fatal(err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		b.Fatal(err)
	}

	snap := db.AcquireSnapshot()
	defer func() { _ = snap.Close() }()

	// Discover a persisted outer-leaf pointer via snapshot traversal.
	var leafPtr page.LeafLogPtr
	var foundLeaf bool
	var keyBuf [page.PageSize]byte
	var leafBuf [page.PageSize]byte
	_, err = snap.cowCut.basis.snapshot.GetEntryExactWithFixedScratch([]byte("k0000"), keyBuf[:], leafBuf[:], func(ptr page.LeafLogPtr, dst []byte) ([]byte, error) {
		leafPtr = ptr
		foundLeaf = true
		return snap.cowCut.basis.nativeLeafPage(snap.cowCache, nil, ptr, dst)
	})
	if err != nil || !foundLeaf {
		b.Fatalf("discover outer leaf ptr: found=%v err=%v", foundLeaf, err)
	}

	limit := snap.cowCache.budget.Limits().MaxInFlightBytes
	limits := valuelog.COWReadLimits{MaxRecordBytes: limit, MaxRawBytes: limit, MaxValueBytes: limit}
	w, err := admitCOWReadWorkspace(snap.cowCache.budget, limits)
	if err != nil {
		b.Fatal(err)
	}
	defer w.close()

	var dst [page.PageSize]byte
	_, err = snap.cowCut.basis.snapshot.WithPinnedCOWLeafRecord(leafPtr, limits, func(record backenddb.PinnedCOWLeafRead) ([]byte, error) {
		// Warm codec once so benchmark measures steady-state miss decode cost.
		got, err := w.readPinnedLeaf(&record, dst[:], nil)
		if err != nil {
			return nil, err
		}
		if len(got) != page.PageSize {
			return nil, fmt.Errorf("unexpected leaf size %d", len(got))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := w.readPinnedLeaf(&record, dst[:], nil); err != nil {
				return nil, err
			}
		}
		return got, nil
	})
	if err != nil {
		b.Fatal(err)
	}
}
