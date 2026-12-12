package tree

import (
	"sync"
	"testing"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/page"
)

func TestOuterLeafCounterStripeCacheLineSize(t *testing.T) {
	if sz := unsafe.Sizeof(outerLeafCounterStripe{}); sz != 128 {
		t.Fatalf("outerLeafCounterStripe size=%d want 128", sz)
	}
}

func TestOuterLeafLoadWithChecksumExactCounts(t *testing.T) {
	resetOuterLeafReadStatsForTest()

	p1 := page.ValuePtr{FileID: 1, Offset: 4096, Length: 4096}
	p2 := page.ValuePtr{FileID: 2, Offset: 8192, Length: 4096}
	noteOuterLeafLoadWithChecksum(p1, false, outerLeafChecksumVerified)
	noteOuterLeafLoadWithChecksum(p1, false, outerLeafChecksumSkipped)
	noteOuterLeafLoadWithChecksum(p1, false, outerLeafChecksumNone)
	noteOuterLeafLoadWithChecksum(p2, true, outerLeafChecksumVerified)
	noteOuterLeafLoadWithChecksum(p2, true, outerLeafChecksumSkipped)
	noteOuterLeafLoadWithChecksum(p2, true, outerLeafChecksumNone)
	noteOuterLeafChecksumVerifiedAt(p1)
	noteOuterLeafChecksumSkippedAt(p2)

	got := OuterLeafReadStatsSnapshot()
	if got.LoadsTotal != 6 || got.PointLoadsTotal != 3 || got.IteratorLoadsTotal != 3 {
		t.Fatalf("unexpected load counts: %+v", got)
	}
	if got.ChecksumVerifiedTotal != 3 || got.ChecksumSkippedTotal != 3 {
		t.Fatalf("unexpected checksum counts: %+v", got)
	}
}

func TestOuterLeafLoadWithChecksumParallel(t *testing.T) {
	resetOuterLeafReadStatsForTest()
	const workers = 8
	const iters = 2000
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				ptr := page.ValuePtr{FileID: uint32(id + 1), Offset: uint64(i * 4096), Length: 4096}
				noteOuterLeafLoadWithChecksum(ptr, i&1 == 1, outerLeafChecksumVerified)
			}
		}(w)
	}
	wg.Wait()
	got := OuterLeafReadStatsSnapshot()
	want := uint64(workers * iters)
	if got.LoadsTotal != want || got.PointLoadsTotal != want/2 || got.IteratorLoadsTotal != want/2 || got.ChecksumVerifiedTotal != want {
		t.Fatalf("parallel counts mismatch: got=%+v want total=%d", got, want)
	}
}

func BenchmarkOuterLeafNoteLoadWithChecksumParallel(b *testing.B) {
	b.Run("fused_single_atomic", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			i := uint64(0)
			for pb.Next() {
				i++
				ptr := page.ValuePtr{FileID: uint32(i & 7), Offset: i * 4096, Length: 4096}
				noteOuterLeafLoadWithChecksum(ptr, false, outerLeafChecksumVerified)
			}
		})
	})
}
