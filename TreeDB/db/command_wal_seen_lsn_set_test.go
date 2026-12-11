package db

import (
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/page"
)

func TestCommandWALSeenLSNSet_ContiguousCoalescingAndNoMapAlloc(t *testing.T) {
	var s commandWALSeenLSNSet
	if dup, ok := s.addRange(10, 20); !ok || dup != 0 {
		t.Fatalf("addRange(10,20) = (%d, %v), want (0, true)", dup, ok)
	}
	if dup, ok := s.addRange(22, 30); !ok || dup != 0 {
		t.Fatalf("addRange(22,30) = (%d, %v), want (0, true)", dup, ok)
	}
	if !s.addSingle(21) {
		t.Fatalf("addSingle(21) = false, want true")
	}
	if s.singles != nil {
		t.Fatalf("expected singles map to stay nil for contiguous/bridging LSNs, got %v", s.singles)
	}
	if len(s.ranges) != 1 || s.ranges[0] != (commandWALSeenLSNRange{first: 10, last: 30}) {
		t.Fatalf("ranges = %+v, want [{10 30}]", s.ranges)
	}
	if got := s.len(); got != 21 {
		t.Fatalf("len = %d, want 21", got)
	}
	// Duplicate checks against coalesced range.
	if s.addSingle(10) || s.addSingle(21) || s.addSingle(30) {
		t.Fatalf("expected duplicate addSingle in [10,30] to fail")
	}
	if dup, ok := s.addRange(5, 10); ok || dup != 10 {
		t.Fatalf("addRange(5,10) = (%d, %v), want (10, false)", dup, ok)
	}
	if dup, ok := s.addRange(30, 35); ok || dup != 30 {
		t.Fatalf("addRange(30,35) = (%d, %v), want (30, false)", dup, ok)
	}
	if dup, ok := s.addRange(15, 18); ok || dup != 15 {
		t.Fatalf("addRange(15,18) = (%d, %v), want (15, false)", dup, ok)
	}
	// Count must be unchanged after rejected duplicates.
	if got := s.len(); got != 21 {
		t.Fatalf("len after rejected duplicates = %d, want 21", got)
	}
}

func TestCommandWALSeenLSNSet_SparseSinglesAndMergeFiltered(t *testing.T) {
	var a commandWALSeenLSNSet
	if dup, ok := a.addRange(1, 5); !ok || dup != 0 {
		t.Fatalf("a.addRange(1,5) = (%d, %v)", dup, ok)
	}
	// Non-adjacent single spills into singles map.
	if !a.addSingle(8) {
		t.Fatalf("a.addSingle(8) = false, want true")
	}
	if len(a.singles) != 1 {
		t.Fatalf("expected 1 single in map, got %d", len(a.singles))
	}
	// Duplicate range overlapping a single must be rejected.
	if dup, ok := a.addRange(6, 10); ok || dup != 8 {
		t.Fatalf("a.addRange(6,10) = (%d, %v), want (8, false)", dup, ok)
	}
	// Non-overlapping range adjacent to single is allowed and disjoint.
	if dup, ok := a.addRange(6, 7); !ok || dup != 0 {
		t.Fatalf("a.addRange(6,7) = (%d, %v), want (0, true)", dup, ok)
	}
	// Re-adding single 8 still fails.
	if a.addSingle(8) {
		t.Fatalf("expected duplicate addSingle(8) to fail")
	}
	if got := a.len(); got != 8 {
		t.Fatalf("a.len() = %d, want 8", got)
	}

	// Merge into b with floor=3, maxLSN=7 -> keeps [4,7] only (single 8 filtered out).
	var b commandWALSeenLSNSet
	if dup, ok := b.mergeFiltered(&a, 3, 7); !ok || dup != 0 {
		t.Fatalf("b.mergeFiltered = (%d, %v), want (0, true)", dup, ok)
	}
	if got := b.len(); got != 4 {
		t.Fatalf("b.len() = %d, want 4", got)
	}
	if b.singles != nil {
		t.Fatalf("expected b.singles == nil, got %v", b.singles)
	}
	// Merging overlapping range fails closed.
	if dup, ok := b.mergeFiltered(&a, 5, 10); ok || dup != 6 {
		t.Fatalf("overlapping mergeFiltered = (%d, %v), want (6, false)", dup, ok)
	}
}

func TestCommandWALSeenLSNSet_MaxUint64NoOverflow(t *testing.T) {
	var s commandWALSeenLSNSet
	if dup, ok := s.addRange(math.MaxUint64-2, math.MaxUint64); !ok || dup != 0 {
		t.Fatalf("addRange near MaxUint64 = (%d, %v), want (0, true)", dup, ok)
	}
	if got := s.len(); got != 3 {
		t.Fatalf("len = %d, want 3", got)
	}
	if !s.addSingle(math.MaxUint64 - 3) {
		t.Fatalf("addSingle(MaxUint64-3) = false, want true")
	}
	if got := s.len(); got != 4 {
		t.Fatalf("len = %d, want 4", got)
	}
	var dst commandWALSeenLSNSet
	if dup, ok := dst.mergeFiltered(&s, math.MaxUint64, 0); !ok || dup != 0 {
		t.Fatalf("mergeFiltered(floor=MaxUint64) = (%d, %v), want (0, true)", dup, ok)
	}
	if dst.len() != 0 {
		t.Fatalf("dst.len() = %d, want 0", dst.len())
	}
}

func TestCommandWALSeenLSNSet_InterleavedLaneMergeIsLinear(t *testing.T) {
	// Lane 0 holds [1,2], [5,6], ..., lane 1 holds [3,4], [7,8], ...
	// Merging 400,000 LSNs across 200,000 interleaved ranges must run in linear
	// time and coalesce into a single [1, 400000] interval.
	const pairs = 100_000
	var lane0, lane1 commandWALSeenLSNSet
	for i := uint64(0); i < pairs; i++ {
		base := i*4 + 1
		if dup, ok := lane0.addRange(base, base+1); !ok || dup != 0 {
			t.Fatalf("lane0.addRange(%d,%d) = (%d, %v)", base, base+1, dup, ok)
		}
		if dup, ok := lane1.addRange(base+2, base+3); !ok || dup != 0 {
			t.Fatalf("lane1.addRange(%d,%d) = (%d, %v)", base+2, base+3, dup, ok)
		}
	}
	if dup, ok := lane0.mergeFiltered(&lane1, 0, 0); !ok || dup != 0 {
		t.Fatalf("interleaved mergeFiltered = (%d, %v), want (0, true)", dup, ok)
	}
	const wantTotal = pairs * 4
	if got := lane0.len(); got != wantTotal {
		t.Fatalf("merged len = %d, want %d", got, wantTotal)
	}
	if len(lane0.ranges) != 1 || lane0.ranges[0] != (commandWALSeenLSNRange{first: 1, last: wantTotal}) {
		t.Fatalf("merged ranges = %+v, want [{1 %d}]", lane0.ranges, wantTotal)
	}
	// Duplicate detection on interleaved linear merge must fail closed without
	// mutating the receiver.
	var withOverlap commandWALSeenLSNSet
	_, _ = withOverlap.addRange(1, 2)
	_, _ = withOverlap.addRange(10, 11)
	if dup, ok := lane0.mergeFiltered(&withOverlap, 0, 0); ok || dup != 1 {
		t.Fatalf("overlapping linear mergeFiltered = (%d, %v), want (1, false)", dup, ok)
	}
	if got := lane0.len(); got != wantTotal {
		t.Fatalf("len after rejected overlap = %d, want %d", got, wantTotal)
	}
}

func TestCommandWALSeenLSNSet_RepeatedSuffixMergesAreLinear(t *testing.T) {
	// Simulate 512 successive segments from the same lane, each with 64
	// non-contiguous 2-LSN runs, merged repeatedly into one growing accumulator.
	const segments = 512
	const runsPerSeg = 64
	var acc commandWALSeenLSNSet
	nextBase := uint64(1)
	for seg := 0; seg < segments; seg++ {
		var segSet commandWALSeenLSNSet
		for r := 0; r < runsPerSeg; r++ {
			if dup, ok := segSet.addRange(nextBase, nextBase+1); !ok || dup != 0 {
				t.Fatalf("seg %d run %d addRange = (%d, %v)", seg, r, dup, ok)
			}
			nextBase += 4 // leave gaps so runs remain separate
		}
		if dup, ok := acc.mergeFiltered(&segSet, 0, 0); !ok || dup != 0 {
			t.Fatalf("seg %d mergeFiltered = (%d, %v)", seg, dup, ok)
		}
	}
	wantCount := uint64(segments * runsPerSeg * 2)
	if got := acc.len(); got != wantCount {
		t.Fatalf("acc.len() = %d, want %d", got, wantCount)
	}
	if len(acc.ranges) != segments*runsPerSeg {
		t.Fatalf("len(acc.ranges) = %d, want %d", len(acc.ranges), segments*runsPerSeg)
	}
}

func TestScanCommandWALSegmentReader_ContiguousFixedWALAvoidsSeenMapAlloc(t *testing.T) {
	dir := t.TempDir()
	database, err := Open(Options{
		Dir:                          dir,
		ResolvedProfile:              ProfileCommandWALRelaxed,
		CommandWAL:                   true,
		Durability:                   DurabilityWALOnRelaxed,
		WALMaxSegmentBytes:           8 << 20,
		CommandWALSegmentTargetBytes: 8 << 20,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	const frameCount = 4096
	val := []byte("payload-value")
	for i := 1; i <= frameCount; i++ {
		key := []byte(fmt.Sprintf("key-%06d", i))
		if _, err := database.AppendRawKVPointCommandWALTrustedWithPreparedRevisionAndMode(
			commitlog.RawKVOpSet, key, val, func() page.EntryRevision { return page.EntryRevision(i) }, RawKVCommandWALAppendRelaxed,
		); err != nil {
			_ = database.Close()
			t.Fatalf("AppendRawKVPointCommandWAL(%d): %v", i, err)
		}
	}
	if err := database.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	walDir := resolveStorageLayout(dir).walDir
	segments, err := listSegments(walDir, true)
	if err != nil {
		t.Fatalf("listSegments: %v", err)
	}
	var path string
	for _, seg := range segments {
		if !seg.valueLog && isCommandWALLaneSegment(seg) {
			path = seg.path
			break
		}
	}
	if path == "" {
		t.Fatalf("no command WAL segment found in %s", walDir)
	}

	r, err := commitlog.NewReaderWithOptions(path, commitlog.Options{
		MaxSegmentSize: commitlog.EffectiveMaxFrameSize(8 << 20),
	})
	if err != nil {
		t.Fatalf("NewReaderWithOptions: %v", err)
	}
	defer r.Close()

	var seen commandWALSeenLSNSet
	res, err := scanCommandWALSegmentReader(r, true, commandWALSegmentScanOptions{
		seenLSNs:          &seen,
		seenLSNAppliedLSN: 0,
		seenLSNMax:        frameCount,
		maxWorkers:        1,
	})
	if err != nil {
		t.Fatalf("scanCommandWALSegmentReader: %v", err)
	}
	if res.frames != frameCount || res.minLSN != 1 || res.maxLSN != frameCount {
		t.Fatalf("scan result = %+v, want frames=%d min=1 max=%d", res, frameCount, frameCount)
	}
	if seen.singles != nil {
		t.Fatalf("expected seen.singles == nil for contiguous fixed WAL, got len=%d", len(seen.singles))
	}
	if len(seen.ranges) != 1 || seen.ranges[0] != (commandWALSeenLSNRange{first: 1, last: frameCount}) {
		t.Fatalf("seen.ranges = %+v, want [{1 %d}]", seen.ranges, frameCount)
	}
	if err := validateCommandWALCleanupReplayLineage(&seen, 0, frameCount); err != nil {
		t.Fatalf("validateCommandWALCleanupReplayLineage: %v", err)
	}
	// Missing one LSN still fails closed with ErrCommandWALAppliedLSNNonContig.
	if err := validateCommandWALCleanupReplayLineage(&seen, 0, frameCount+1); !errors.Is(err, ErrCommandWALAppliedLSNNonContig) {
		t.Fatalf("validateCommandWALCleanupReplayLineage(gap) err = %v, want %v", err, ErrCommandWALAppliedLSNNonContig)
	}
	// Anti-regression: re-scanning a contiguous fixed-WAL segment into a fresh
	// commandWALSeenLSNSet must not allocate per-frame map buckets.
	allocs := testing.AllocsPerRun(5, func() {
		r2, openErr := commitlog.NewReaderWithOptions(path, commitlog.Options{
			MaxSegmentSize: commitlog.EffectiveMaxFrameSize(8 << 20),
		})
		if openErr != nil {
			t.Fatalf("NewReaderWithOptions: %v", openErr)
		}
		var localSeen commandWALSeenLSNSet
		if _, scanErr := scanCommandWALSegmentReader(r2, true, commandWALSegmentScanOptions{
			seenLSNs:          &localSeen,
			seenLSNAppliedLSN: 0,
			seenLSNMax:        frameCount,
			maxWorkers:        1,
		}); scanErr != nil {
			_ = r2.Close()
			t.Fatalf("scanCommandWALSegmentReader: %v", scanErr)
		}
		if closeErr := r2.Close(); closeErr != nil {
			t.Fatalf("Close: %v", closeErr)
		}
		if localSeen.singles != nil || len(localSeen.ranges) != 1 {
			t.Fatalf("unexpected non-contiguous representation: ranges=%+v singles=%d", localSeen.ranges, len(localSeen.singles))
		}
	})
	if allocs > 50 {
		t.Fatalf("contiguous fixed-WAL cleanup scan allocated %.1f allocs/run (want <= 50; previously allocated per-frame map buckets)", allocs)
	}
}
