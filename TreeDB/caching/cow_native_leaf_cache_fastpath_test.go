//go:build !windows

package caching

import (
	"bytes"
	"strconv"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/page"
)

func cowNativeLeafFastPathFixture(t testing.TB, compressed bool) (*DB, *backenddb.DB, *NativeSemanticCapture, page.LeafLogPtr) {
	t.Helper()
	db, backend, _ := cowLeafCacheModeFixture(t, 128, compressed, "cow_ordered")
	snap, err := db.acquireCOWSnapshotWithError()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = snap.Close()
	})
	capture := &NativeSemanticCapture{cut: snap.cowCut, cache: db.cow}
	var foundPtr page.LeafLogPtr
	var keyScratch, leafScratch [page.PageSize]byte
	_, err = capture.cut.basis.snapshot.GetEntryExactWithFixedScratch([]byte("a000"), keyScratch[:], leafScratch[:], func(ptr page.LeafLogPtr, dst []byte) ([]byte, error) {
		foundPtr = ptr
		return capture.NativeLeafPage(ptr, dst)
	})
	if err != nil || foundPtr == (page.LeafLogPtr{}) {
		t.Fatalf("failed to locate outer leaf ptr: ptr=%+v err=%v", foundPtr, err)
	}
	return db, backend, capture, foundPtr
}

func TestCOWNativeLeafPageUsesVerifiedCacheFastPath(t *testing.T) {
	for _, compressed := range []bool{false, true} {
		name := "uncompressed"
		if compressed {
			name = "block_compressed"
		}
		t.Run(name, func(t *testing.T) {
			disableCOWSealedLeafMmapForFaultInjection(t)
			_, backend, capture, ptr := cowNativeLeafFastPathFixture(t, compressed)

			// Warm the leaf page read cache (repeated miss probation admits with COW shape cert).
			var want []byte
			var buf [page.PageSize]byte
			for i := 0; i < 4; i++ {
				got, err := capture.NativeLeafPage(ptr, buf[:0])
				if err != nil {
					t.Fatalf("warm NativeLeafPage[%d]: %v", i, err)
				}
				if want == nil {
					want = append([]byte(nil), got...)
				} else if !bytes.Equal(got, want) {
					t.Fatalf("warm NativeLeafPage[%d] payload mismatch", i)
				}
			}

			statUint := func(key string) uint64 {
				raw := backend.Stats()[key]
				if raw == "" {
					return 0
				}
				v, err := strconv.ParseUint(raw, 10, 64)
				if err != nil {
					t.Fatalf("parse stat %s=%q: %v", key, raw, err)
				}
				return v
			}

			beforeHits := statUint("treedb.process.read_path.outer_leaf.cache.hits")
			beforeFallback := statUint("treedb.vlog.mmap_read.fallback_readat")
			beforeMmapHits := statUint("treedb.vlog.mmap_read.hits")

			const repeats = 32
			for i := 0; i < repeats; i++ {
				got, err := capture.NativeLeafPage(ptr, buf[:0])
				if err != nil {
					t.Fatalf("cached NativeLeafPage[%d]: %v", i, err)
				}
				if !bytes.Equal(got, want) {
					t.Fatalf("cached NativeLeafPage[%d] payload mismatch", i)
				}
			}

			afterHits := statUint("treedb.process.read_path.outer_leaf.cache.hits")
			afterFallback := statUint("treedb.vlog.mmap_read.fallback_readat")
			afterMmapHits := statUint("treedb.vlog.mmap_read.hits")

			if afterHits-beforeHits < repeats {
				t.Fatalf("expected >=%d outer_leaf cache hits, got delta=%d", repeats, afterHits-beforeHits)
			}
			if afterFallback != beforeFallback {
				t.Fatalf("cached NativeLeafPage fell back to ReadAt: before=%d after=%d", beforeFallback, afterFallback)
			}
			if afterMmapHits != beforeMmapHits {
				t.Fatalf("cached NativeLeafPage inspected segment via mmap instead of verified cache fast path: before=%d after=%d", beforeMmapHits, afterMmapHits)
			}
		})
	}
}

func BenchmarkCOWNativeLeafPageCachedUnmapped(b *testing.B) {
	oldSealed, oldLeaf := valuelog.MaxMappedSealedSegments, valuelog.MaxMappedLeafSealedSegments
	valuelog.MaxMappedSealedSegments, valuelog.MaxMappedLeafSealedSegments = 0, 0
	b.Cleanup(func() {
		valuelog.MaxMappedSealedSegments, valuelog.MaxMappedLeafSealedSegments = oldSealed, oldLeaf
	})

	b.Run("FastPath", func(b *testing.B) {
		_, _, capture, ptr := cowNativeLeafFastPathFixture(b, true)
		var buf [page.PageSize]byte
		for i := 0; i < 4; i++ {
			if _, err := capture.NativeLeafPage(ptr, buf[:0]); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := capture.NativeLeafPage(ptr, buf[:0]); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("OldInspectPath", func(b *testing.B) {
		db, _, capture, ptr := cowNativeLeafFastPathFixture(b, true)
		basis := capture.cut.basis
		var buf [page.PageSize]byte
		for i := 0; i < 4; i++ {
			if _, err := capture.NativeLeafPage(ptr, buf[:0]); err != nil {
				b.Fatal(err)
			}
		}
		limit := db.cow.budget.Limits().MaxInFlightBytes
		limits := valuelog.COWReadLimits{MaxRecordBytes: limit, MaxRawBytes: limit, MaxValueBytes: limit}
		basis.readMu.Lock()
		w, err := basis.physicalWorkspaceLocked(db.cow.budget, limits)
		basis.readMu.Unlock()
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := basis.readNativePhysicalLeafWithWorkspace(db.cow, w, nil, ptr, buf[:0]); err != nil {
				b.Fatal(err)
			}
		}
	})
}
