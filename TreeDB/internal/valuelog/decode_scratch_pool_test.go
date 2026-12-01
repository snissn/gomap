package valuelog

import "testing"

func drainDecodeScratchPoolsForTest() {
	for i := range smallDecodeScratchPools {
		for {
			select {
			case buf := <-smallDecodeScratchPools[i]:
				smallDecodeScratchEntries.Add(-1)
				noteDecodeScratchSmallPoolTake(cap(buf))
			default:
				goto nextSmall
			}
		}
	nextSmall:
	}

	for i := range largeDecodeScratchPools {
		for {
			select {
			case buf := <-largeDecodeScratchPools[i]:
				largeDecodeScratchEntries.Add(-1)
				noteDecodeScratchLargePoolTake(cap(buf))
			default:
				goto nextLarge
			}
		}
	nextLarge:
	}
}

func TestDecodeScratchPool_ReusesSmallBuffer_NoAllocsAfterWarmup(t *testing.T) {
	minCap := 1024

	buf := getDecodeScratch(minCap)
	if cap(buf) < minCap {
		t.Fatalf("cap(buf)=%d < minCap=%d", cap(buf), minCap)
	}
	putDecodeScratch(buf)

	allocs := testing.AllocsPerRun(1000, func() {
		b := getDecodeScratch(minCap)
		if cap(b) < minCap {
			t.Fatalf("cap(b)=%d < minCap=%d", cap(b), minCap)
		}
		putDecodeScratch(b)
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs after warm-up, got %f", allocs)
	}
}

func TestDecodeScratchPool_BoundsSmallRetainedBytes(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	t.Cleanup(drainDecodeScratchPoolsForTest)

	before := DecodeScratchStatsSnapshot()
	for i := 0; i < smallDecodeScratchPoolEntries+7; i++ {
		putDecodeScratch(make([]byte, 0, maxDecodeScratchKeep))
	}
	after := DecodeScratchStatsSnapshot()

	if got := after.SmallPoolEntries; got != smallDecodeScratchPoolEntries {
		t.Fatalf("small pool entries=%d want %d", got, smallDecodeScratchPoolEntries)
	}
	if HotPathStatsCompiledIn {
		if got := after.SmallPoolRetainedBuffers; got != uint64(smallDecodeScratchPoolEntries) {
			t.Fatalf("small retained buffers=%d want %d", got, smallDecodeScratchPoolEntries)
		}
		wantBytes := uint64(smallDecodeScratchPoolEntries * maxDecodeScratchKeep)
		if got := after.SmallPoolRetainedBytes; got != wantBytes {
			t.Fatalf("small retained bytes=%d want %d", got, wantBytes)
		}
		if got := after.SmallPoolDropsTotal - before.SmallPoolDropsTotal; got != 7 {
			t.Fatalf("small pool drops delta=%d want 7", got)
		}
	}
}

func TestDecodeScratchPool_DropRollsBackRetainedGauge(t *testing.T) {
	if !HotPathStatsCompiledIn {
		t.Skip("requires -tags treedb_hot_path_stats")
	}
	drainDecodeScratchPoolsForTest()
	t.Cleanup(drainDecodeScratchPoolsForTest)

	for i := 0; i < smallDecodeScratchPoolEntries; i++ {
		putDecodeScratch(make([]byte, 0, maxDecodeScratchKeep))
	}
	before := DecodeScratchStatsSnapshot()
	putDecodeScratch(make([]byte, 0, maxDecodeScratchKeep))
	after := DecodeScratchStatsSnapshot()

	if got := after.SmallPoolRetainedBuffers; got != before.SmallPoolRetainedBuffers {
		t.Fatalf("small retained buffers changed after drop: got %d want %d", got, before.SmallPoolRetainedBuffers)
	}
	if got := after.SmallPoolRetainedBytes; got != before.SmallPoolRetainedBytes {
		t.Fatalf("small retained bytes changed after drop: got %d want %d", got, before.SmallPoolRetainedBytes)
	}
	if got := after.SmallPoolDropsTotal - before.SmallPoolDropsTotal; got != 1 {
		t.Fatalf("small pool drops delta=%d want 1", got)
	}

	drainDecodeScratchPoolsForTest()
	largeCap := largeDecodeScratchClassCaps[0]
	for i := 0; i < largeDecodeScratchPoolEntries; i++ {
		putDecodeScratch(make([]byte, 0, largeCap))
	}
	before = DecodeScratchStatsSnapshot()
	if before.LargePoolRetainedBuffers != uint64(largeDecodeScratchPoolEntries) {
		t.Fatalf("large pool not saturated before drop check: retained=%d want %d", before.LargePoolRetainedBuffers, largeDecodeScratchPoolEntries)
	}
	putDecodeScratch(make([]byte, 0, largeCap))
	after = DecodeScratchStatsSnapshot()

	if got := after.LargePoolRetainedBuffers; got != before.LargePoolRetainedBuffers {
		t.Fatalf("large retained buffers changed after drop: got %d want %d", got, before.LargePoolRetainedBuffers)
	}
	if got := after.LargePoolRetainedBytes; got != before.LargePoolRetainedBytes {
		t.Fatalf("large retained bytes changed after drop: got %d want %d", got, before.LargePoolRetainedBytes)
	}
	if got := after.LargePoolDropsTotal - before.LargePoolDropsTotal; got != 1 {
		t.Fatalf("large pool drops delta=%d want 1", got)
	}
}

func TestDecodeScratchPool_ReusesLargeBuffer(t *testing.T) {
	// Ensure we exercise the large-scratch pool path (>maxDecodeScratchKeep).
	minCap := maxDecodeScratchKeep + (64 << 10) // 320KiB
	if minCap > maxLargeDecodeScratchKeep {
		t.Fatalf("test expects minCap <= maxLargeDecodeScratchKeep")
	}

	buf := getDecodeScratch(minCap)
	if cap(buf) < minCap {
		t.Fatalf("cap(buf)=%d < minCap=%d", cap(buf), minCap)
	}
	putDecodeScratch(buf)

	allocs := testing.AllocsPerRun(1000, func() {
		b := getDecodeScratch(minCap)
		if cap(b) < minCap {
			t.Fatalf("cap(b)=%d < minCap=%d", cap(b), minCap)
		}
		putDecodeScratch(b)
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs after warm-up, got %f", allocs)
	}
}

func TestFileDecodeScratch_RetainsParallelSmallBuffers(t *testing.T) {
	f := &File{}
	first := make([]byte, 0, 32<<10)
	second := make([]byte, 0, 64<<10)
	f.releaseDecodeScratch(first)
	f.releaseDecodeScratch(second)

	gotA := f.takeDecodeScratch(64 << 10)
	if cap(gotA) < 64<<10 {
		t.Fatalf("first take cap=%d want >=64KiB", cap(gotA))
	}
	gotB := f.takeDecodeScratch(32 << 10)
	if cap(gotB) < 32<<10 {
		t.Fatalf("second take cap=%d want >=32KiB", cap(gotB))
	}
	f.releaseDecodeScratch(gotA)
	f.releaseDecodeScratch(gotB)
}

func TestFileDecodeScratch_BoundsPerFileSmallSpares(t *testing.T) {
	f := &File{}
	for i := 0; i < fileDecodeScratchSpareKeep+4; i++ {
		f.releaseDecodeScratch(make([]byte, 0, fileDecodeScratchRetainMaxBytes/2))
	}
	if cap(f.decodeScratch) == 0 {
		t.Fatalf("expected primary decode scratch")
	}
	if got := len(f.decodeScratchSpare); got > fileDecodeScratchSpareKeep {
		t.Fatalf("decodeScratchSpare len=%d want <=%d", got, fileDecodeScratchSpareKeep)
	}
	stats := DecodeScratchStats{}
	f.addDecodeScratchStats(&stats)
	if got := stats.FileRetainedBytes; got > fileDecodeScratchRetainMaxBytes {
		t.Fatalf("file retained bytes=%d want <=%d", got, fileDecodeScratchRetainMaxBytes)
	}
}

func TestFileDecodeScratch_TrimsAfterPrimaryRefill(t *testing.T) {
	t.Cleanup(drainDecodeScratchPoolsForTest)

	f := &File{}
	f.releaseDecodeScratch(make([]byte, 0, fileDecodeScratchRetainMaxBytes/2))
	f.releaseDecodeScratch(make([]byte, 0, fileDecodeScratchRetainMaxBytes/2))
	checkedOut := f.takeDecodeScratch(fileDecodeScratchRetainMaxBytes / 2)
	if cap(checkedOut) < fileDecodeScratchRetainMaxBytes/2 {
		t.Fatalf("checkedOut cap=%d want >=%d", cap(checkedOut), fileDecodeScratchRetainMaxBytes/2)
	}
	if cap(f.decodeScratch) != 0 {
		t.Fatalf("expected empty primary after take, got cap=%d", cap(f.decodeScratch))
	}
	if got := len(f.decodeScratchSpare); got == 0 {
		t.Fatalf("expected retained spare after primary take")
	}

	f.releaseDecodeScratch(make([]byte, 0, fileDecodeScratchRetainMaxBytes))

	stats := DecodeScratchStats{}
	f.addDecodeScratchStats(&stats)
	if got := stats.FileRetainedBytes; got > fileDecodeScratchRetainMaxBytes {
		t.Fatalf("file retained bytes=%d want <=%d", got, fileDecodeScratchRetainMaxBytes)
	}
}

func TestFileDecodeScratch_ReusesLargeBuffer(t *testing.T) {
	minCap := maxDecodeScratchKeep + (64 << 10) // 320KiB
	if minCap > maxLargeDecodeScratchKeep {
		t.Fatalf("test expects minCap <= maxLargeDecodeScratchKeep")
	}

	f := &File{}
	buf := f.takeDecodeScratch(minCap)
	if cap(buf) < minCap {
		t.Fatalf("cap(buf)=%d < minCap=%d", cap(buf), minCap)
	}
	f.releaseDecodeScratch(buf)

	allocs := testing.AllocsPerRun(1000, func() {
		b := f.takeDecodeScratch(minCap)
		if cap(b) < minCap {
			t.Fatalf("cap(b)=%d < minCap=%d", cap(b), minCap)
		}
		f.releaseDecodeScratch(b)
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs after warm-up, got %f", allocs)
	}
}

func TestDecodeScratchPool_MixedGroupedFrameSizesZeroAllocsAfterWarmup(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	t.Cleanup(drainDecodeScratchPoolsForTest)

	warmSizes := []int{
		12 << 10,
		48 << 10,
		180 << 10,
		240 << 10,
		380 << 10,
	}

	// Warm up one buffer per requested size.
	held := make([][]byte, len(warmSizes))
	for i, sz := range warmSizes {
		b := getDecodeScratch(sz)
		if cap(b) < sz {
			t.Fatalf("warmup cap(b)=%d < minCap=%d", cap(b), sz)
		}
		held[i] = b
	}
	for i, b := range held {
		putDecodeScratch(b)
		held[i] = nil
	}

	// Step requested capacities upward within each power-of-2 class across runs
	// (12->15 KiB, 48->63 KiB, 180->252 KiB, 240->255 KiB, 380->508 KiB) while
	// keeping all 5 classes concurrently in flight and alternating order.
	iter := 0
	allocs := testing.AllocsPerRun(16, func() {
		iter++
		step := iter
		sizes := [5]int{
			(12 << 10) + (step * 192),
			(48 << 10) + (step * 768),
			(180 << 10) + (step * 4096),
			(240 << 10) + (step * 896),
			(380 << 10) + (step * 7168),
		}
		for j := 0; j < len(sizes); j++ {
			idx := j
			if iter&1 == 1 {
				idx = len(sizes) - 1 - j
			}
			sz := sizes[idx]
			b := getDecodeScratch(sz)
			if cap(b) < sz {
				t.Fatalf("cap(b)=%d < minCap=%d", cap(b), sz)
			}
			held[j] = b
		}
		for j, b := range held {
			putDecodeScratch(b)
			held[j] = nil
		}
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs across mixed grouped frame sizes after warm-up, got %f", allocs)
	}
}

func BenchmarkDecodeScratch_MixedGroupedFrameSizes(b *testing.B) {
	drainDecodeScratchPoolsForTest()
	b.Cleanup(drainDecodeScratchPoolsForTest)

	baseSizes := []int{
		12 << 10,
		48 << 10,
		180 << 10,
		240 << 10,
		380 << 10,
	}
	held := make([][]byte, len(baseSizes))
	for i, sz := range baseSizes {
		held[i] = getDecodeScratch(sz)
	}
	for i, buf := range held {
		putDecodeScratch(buf)
		held[i] = nil
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		jitter := (i * 131) & 1023
		for j := 0; j < len(baseSizes); j++ {
			idx := j
			if i&1 == 1 {
				idx = len(baseSizes) - 1 - j
			}
			held[j] = getDecodeScratch(baseSizes[idx] + jitter)
		}
		for j, buf := range held {
			putDecodeScratch(buf)
			held[j] = nil
		}
	}
}

func TestDecodeScratchPool_RoundUpCapAndTotalEntryBound(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	t.Cleanup(drainDecodeScratchPoolsForTest)

	cases := [][2]int{
		{0, 0},
		{1, 8 << 10},
		{8 << 10, 8 << 10},
		{(8 << 10) + 1, 16 << 10},
		{180 << 10, 256 << 10},
		{256 << 10, 256 << 10},
		{(256 << 10) + 1, 512 << 10},
		{380 << 10, 512 << 10},
		{(512 << 10) + 1, 1 << 20},
		{(1 << 20) + 1, 2 << 20},
		{(2 << 20) + 1, 4 << 20},
		{(4 << 20) + 123, (4 << 20) + 123},
	}
	for _, tc := range cases {
		if got := roundUpDecodeScratchCap(tc[0]); got != tc[1] {
			t.Fatalf("roundUpDecodeScratchCap(%d)=%d want %d", tc[0], got, tc[1])
		}
	}

	// Fill across all 6 small classes and confirm total retained entries never
	// exceeds smallDecodeScratchPoolEntries.
	for i := 0; i < smallDecodeScratchPoolEntries+24; i++ {
		c := smallDecodeScratchClassCaps[i%len(smallDecodeScratchClassCaps)]
		putDecodeScratch(make([]byte, 0, c))
	}
	snap := DecodeScratchStatsSnapshot()
	if snap.SmallPoolEntries != smallDecodeScratchPoolEntries {
		t.Fatalf("small pool entries=%d want %d", snap.SmallPoolEntries, smallDecodeScratchPoolEntries)
	}

	// Fill across all 4 large classes and confirm total retained entries never
	// exceeds largeDecodeScratchPoolEntries.
	for i := 0; i < largeDecodeScratchPoolEntries+8; i++ {
		c := largeDecodeScratchClassCaps[i%len(largeDecodeScratchClassCaps)]
		putDecodeScratch(make([]byte, 0, c))
	}
	snap = DecodeScratchStatsSnapshot()
	if snap.LargePoolEntries != largeDecodeScratchPoolEntries {
		t.Fatalf("large pool entries=%d want %d", snap.LargePoolEntries, largeDecodeScratchPoolEntries)
	}
}

func TestFileDecodeScratch_TryReleaseFallsBackToPoolWhenContended(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	t.Cleanup(drainDecodeScratchPoolsForTest)

	f := &File{}
	f.scratchMu.Lock()
	defer f.scratchMu.Unlock()

	buf := make([]byte, 0, 64<<10)
	f.tryReleaseDecodeScratch(buf)

	snap := DecodeScratchStatsSnapshot()
	if snap.SmallPoolEntries != 1 {
		t.Fatalf("expected contended tryReleaseDecodeScratch to return buffer to global pool, got SmallPoolEntries=%d", snap.SmallPoolEntries)
	}
}

func TestDecodeScratchPool_ReclaimsOtherClassWhenSaturated(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	t.Cleanup(drainDecodeScratchPoolsForTest)

	// 1. Small pool: saturate all 128 slots with 8 KiB buffers, then request
	// and return 180 KiB (256 KiB class) buffers and verify 0 allocs/op after
	// warm-up plus exact retained gauges.
	smallCap := smallDecodeScratchClassCaps[0]
	for i := 0; i < smallDecodeScratchPoolEntries; i++ {
		putDecodeScratch(make([]byte, 0, smallCap))
	}
	warmSmall := getDecodeScratch(180 << 10)
	if cap(warmSmall) != 256<<10 {
		t.Fatalf("warmSmall cap=%d want %d", cap(warmSmall), 256<<10)
	}
	putDecodeScratch(warmSmall)

	snap := DecodeScratchStatsSnapshot()
	if snap.SmallPoolEntries != smallDecodeScratchPoolEntries {
		t.Fatalf("small pool entries=%d want %d", snap.SmallPoolEntries, smallDecodeScratchPoolEntries)
	}
	if HotPathStatsCompiledIn {
		if snap.SmallPoolRetainedBuffers != uint64(smallDecodeScratchPoolEntries) {
			t.Fatalf("small retained buffers=%d want %d", snap.SmallPoolRetainedBuffers, smallDecodeScratchPoolEntries)
		}
		wantBytes := uint64((smallDecodeScratchPoolEntries-1)*smallCap + (256 << 10))
		if snap.SmallPoolRetainedBytes != wantBytes {
			t.Fatalf("small retained bytes=%d want %d", snap.SmallPoolRetainedBytes, wantBytes)
		}
	}

	allocs := testing.AllocsPerRun(200, func() {
		b := getDecodeScratch(180 << 10)
		if cap(b) < 180<<10 {
			t.Fatalf("cap(b)=%d < 180KiB", cap(b))
		}
		putDecodeScratch(b)
	})
	if allocs != 0 {
		t.Fatalf("small pool saturated by 8KiB buffers: expected 0 allocs for 180KiB, got %f", allocs)
	}

	// 2. Large pool: saturate all 16 slots with 512 KiB buffers, then request
	// and return 2 MiB buffers and verify 0 allocs/op after warm-up plus exact
	// retained gauges.
	drainDecodeScratchPoolsForTest()
	largeBaseCap := largeDecodeScratchClassCaps[0]
	for i := 0; i < largeDecodeScratchPoolEntries; i++ {
		putDecodeScratch(make([]byte, 0, largeBaseCap))
	}
	warmLarge := getDecodeScratch(2 << 20)
	if cap(warmLarge) != 2<<20 {
		t.Fatalf("warmLarge cap=%d want %d", cap(warmLarge), 2<<20)
	}
	putDecodeScratch(warmLarge)

	snap = DecodeScratchStatsSnapshot()
	if snap.LargePoolEntries != largeDecodeScratchPoolEntries {
		t.Fatalf("large pool entries=%d want %d", snap.LargePoolEntries, largeDecodeScratchPoolEntries)
	}
	if HotPathStatsCompiledIn {
		if snap.LargePoolRetainedBuffers != uint64(largeDecodeScratchPoolEntries) {
			t.Fatalf("large retained buffers=%d want %d", snap.LargePoolRetainedBuffers, largeDecodeScratchPoolEntries)
		}
		wantBytes := uint64((largeDecodeScratchPoolEntries-1)*largeBaseCap + (2 << 20))
		if snap.LargePoolRetainedBytes != wantBytes {
			t.Fatalf("large retained bytes=%d want %d", snap.LargePoolRetainedBytes, wantBytes)
		}
	}

	allocs = testing.AllocsPerRun(200, func() {
		b := getDecodeScratch(2 << 20)
		if cap(b) < 2<<20 {
			t.Fatalf("cap(b)=%d < 2MiB", cap(b))
		}
		putDecodeScratch(b)
	})
	if allocs != 0 {
		t.Fatalf("large pool saturated by 512KiB buffers: expected 0 allocs for 2MiB, got %f", allocs)
	}
}
