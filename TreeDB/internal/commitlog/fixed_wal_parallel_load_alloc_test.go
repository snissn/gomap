package commitlog

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"runtime"
	"testing"
)

// TestLoadFixedWALMapped_ParallelSingleFrameExtentsLowAlloc verifies that
// parallel loadFixedWALMapped pools its candidate/result slices and stores
// single-frame extent summaries inline (eliminating the per-extent
// []fixedWALValidatedFrame allocation regression observed in Batch Write
// Steady profiles) while matching single-threaded GOMAXPROCS=1 validation.
func TestLoadFixedWALMapped_ParallelSingleFrameExtentsLowAlloc(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		prev := runtime.GOMAXPROCS(2)
		defer runtime.GOMAXPROCS(prev)
	}

	dir := t.TempDir()
	j, err := openFixedTestCommandJournal(dir, CommandJournalOptions{
		SegmentTargetBytes:     8 << 20,
		CaptureStableResources: true,
	})
	if err != nil {
		t.Fatalf("openFixedTestCommandJournal: %v", err)
	}
	const extentCount = 512
	val := bytes.Repeat([]byte("w"), 128)
	for i := 1; i <= extentCount; i++ {
		if _, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(
			CommandDurabilityRelaxed,
			0,
			RawKVOpSet,
			[]byte(fmt.Sprintf("varlen/key/%06d", i)),
			val,
			uint64(i),
			true,
			false,
			nil,
			nil,
		); err != nil {
			_ = j.Close()
			t.Fatalf("Append(%d): %v", i, err)
		}
	}
	segPath := j.Path()
	if err := j.Sync(); err != nil {
		_ = j.Close()
		t.Fatalf("Sync: %v", err)
	}
	if err := j.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Warm pools once before measuring steady-state reader open + scan allocs.
	for i := 0; i < 2; i++ {
		r, err := NewReaderWithOptions(segPath, Options{})
		if err != nil {
			t.Fatalf("warmup NewReaderWithOptions: %v", err)
		}
		var count uint64
		if err := r.ScanValidatedCommandFrameLSNs(1, func(lsn uint64, _ int64) error {
			count++
			return nil
		}); err != nil && !errors.Is(err, io.EOF) {
			_ = r.Close()
			t.Fatalf("warmup ScanValidatedCommandFrameLSNs: %v", err)
		}
		if err := r.Close(); err != nil {
			t.Fatalf("warmup Close: %v", err)
		}
		if count != extentCount {
			t.Fatalf("warmup count=%d, want %d", count, extentCount)
		}
	}

	// Anti-regression: previously parallel loadFixedWALMapped allocated 1 slice
	// per extent (>512 allocs/run for 512 extents) plus unpooled cands/results.
	// Measure with runtime.ReadMemStats instead of testing.AllocsPerRun because
	// testing.AllocsPerRun forces GOMAXPROCS(1) and would bypass the parallel
	// loader path.
	if runtime.GOMAXPROCS(0) < 2 {
		t.Fatalf("expected GOMAXPROCS >= 2 to exercise parallel loadFixedWALMapped, got %d", runtime.GOMAXPROCS(0))
	}
	const runs = 10
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for iter := 0; iter < runs; iter++ {
		r, openErr := NewReaderWithOptions(segPath, Options{})
		if openErr != nil {
			t.Fatalf("NewReaderWithOptions: %v", openErr)
		}
		var count uint64
		if scanErr := r.ScanValidatedCommandFrameLSNs(1, func(lsn uint64, _ int64) error {
			count++
			return nil
		}); scanErr != nil && !errors.Is(scanErr, io.EOF) {
			_ = r.Close()
			t.Fatalf("ScanValidatedCommandFrameLSNs: %v", scanErr)
		}
		if closeErr := r.Close(); closeErr != nil {
			t.Fatalf("Close: %v", closeErr)
		}
		if count != extentCount {
			t.Fatalf("count=%d, want %d", count, extentCount)
		}
	}
	runtime.ReadMemStats(&after)
	allocsPerRun := float64(after.Mallocs-before.Mallocs) / float64(runs)
	// Keep budget strict enough to fail immediately if per-extent allocations
	// (512+/run) return, while allowing minor goroutine/race-detector overhead.
	if allocsPerRun > 120 {
		t.Fatalf("parallel loadFixedWALMapped allocated %.1f allocs/run for %d extents (want <= 120; per-extent slice alloc regression)", allocsPerRun, extentCount)
	}
}
