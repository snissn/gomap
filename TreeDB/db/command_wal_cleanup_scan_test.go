package db

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

func parseCommandWALCleanupStat(t *testing.T, stats map[string]string, key string) uint64 {
	t.Helper()
	raw, ok := stats[key]
	if !ok {
		t.Fatalf("missing stat %q", key)
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		t.Fatalf("parse stat %q=%q: %v", key, raw, err)
	}
	return v
}

func TestCommandWALCleanup_UsesCachedSummaryAndDetectsTamper(t *testing.T) {
	runPositive := func(t *testing.T, lanes int) {
		t.Helper()
		dir := t.TempDir()
		database, err := Open(Options{
			Dir:                          dir,
			Durability:                   DurabilityDurable,
			CommandWAL:                   true,
			JournalLanes:                 lanes,
			CommandWALSegmentTargetBytes: 64 << 10,
		})
		if err != nil {
			t.Fatalf("Open(lanes=%d): %v", lanes, err)
		}
		defer func() { _ = database.Close() }()

		val := bytes.Repeat([]byte("v"), 512)
		for seg := 0; seg < 4; seg++ {
			for i := 0; i < 4; i++ {
				key := []byte(fmt.Sprintf("k-%d-%d", seg, i))
				if err := database.SetSync(key, val); err != nil {
					t.Fatalf("SetSync(%d,%d): %v", seg, i, err)
				}
			}
			if err := database.RotateCommandWALActiveSegment(true); err != nil {
				t.Fatalf("RotateCommandWALActiveSegment(%d): %v", seg, err)
			}
		}

		// Two checkpoints ensure both durable root slots cover all 4 rotated
		// closed segments and trigger checkpoint WAL cleanup.
		if err := database.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint #1: %v", err)
		}
		if err := database.SetSync([]byte("advance-root"), val); err != nil {
			t.Fatalf("SetSync advance-root: %v", err)
		}
		if err := database.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint #2: %v", err)
		}

		stats := database.Stats()
		scannedBytes := parseCommandWALCleanupStat(t, stats, "treedb.command_wal.cleanup.scanned_bytes_total")
		cachedHits := parseCommandWALCleanupStat(t, stats, "treedb.command_wal.cleanup.cached_summary_hits_total")
		removedSegs := parseCommandWALCleanupStat(t, stats, "treedb.command_wal.cleanup.removed_segments_total")

		if scannedBytes != 0 {
			t.Fatalf("lanes=%d scanned_bytes_total=%d, want 0 (cached_hits=%d removed=%d)", lanes, scannedBytes, cachedHits, removedSegs)
		}
		if cachedHits < 3 {
			t.Fatalf("lanes=%d cached_summary_hits_total=%d, want >= 3 (removed=%d)", lanes, cachedHits, removedSegs)
		}
		if removedSegs < 3 {
			t.Fatalf("lanes=%d removed_segments_total=%d, want >= 3", lanes, removedSegs)
		}
	}

	t.Run("single_lane", func(t *testing.T) {
		runPositive(t, 1)
	})

	t.Run("multi_lane_pool", func(t *testing.T) {
		runPositive(t, 4)
	})

	t.Run("tamper_size_mismatch_falls_back_to_disk_scan", func(t *testing.T) {
		dir := t.TempDir()
		database, err := Open(Options{
			Dir:                          dir,
			Durability:                   DurabilityDurable,
			CommandWAL:                   true,
			JournalLanes:                 1,
			CommandWALSegmentTargetBytes: 64 << 10,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = database.Close() }()

		val := bytes.Repeat([]byte("s"), 512)
		seg1Path, _ := database.commandWALActiveSegmentSnapshot()
		if err := database.SetSync([]byte("k1a"), val); err != nil {
			t.Fatalf("SetSync k1a: %v", err)
		}
		if err := database.SetSync([]byte("k1b"), val); err != nil {
			t.Fatalf("SetSync k1b: %v", err)
		}
		if err := database.RotateCommandWALActiveSegment(true); err != nil {
			t.Fatalf("Rotate #1: %v", err)
		}
		if err := database.SetSync([]byte("k2"), val); err != nil {
			t.Fatalf("SetSync k2: %v", err)
		}
		if err := database.RotateCommandWALActiveSegment(true); err != nil {
			t.Fatalf("Rotate #2: %v", err)
		}
		if err := database.RefreshCommandWALCheckpointFallback(); err != nil {
			t.Fatalf("RefreshCommandWALCheckpointFallback: %v", err)
		}

		// Mutate closed segment 1 size so it no longer matches the cached summary.
		info, err := os.Stat(seg1Path)
		if err != nil {
			t.Fatalf("Stat(%s): %v", seg1Path, err)
		}
		if err := os.Truncate(seg1Path, info.Size()-1); err != nil {
			t.Fatalf("Truncate(%s): %v", seg1Path, err)
		}

		beforeHits := database.commandWALCleanupCachedSummaryHits.Load()
		err = database.CleanupCommandWALCoveredSegments(false)
		if err == nil {
			t.Fatalf("CleanupCommandWALCoveredSegments succeeded on truncated closed segment %s, want corruption error", filepath.Base(seg1Path))
		}
		if _, statErr := os.Stat(seg1Path); statErr != nil {
			t.Fatalf("corrupted segment %s was unexpectedly removed: %v", filepath.Base(seg1Path), statErr)
		}
		// Only the untampered second closed segment may hit the cached summary;
		// the tampered segment must miss the cache and fail disk validation.
		if hitDelta := database.commandWALCleanupCachedSummaryHits.Load() - beforeHits; hitDelta > 1 {
			t.Fatalf("tampered segment unexpectedly hit cached summary: hit_delta=%d, want <= 1", hitDelta)
		}
	})

	t.Run("tamper_inode_replacement_falls_back_to_disk_scan", func(t *testing.T) {
		dir := t.TempDir()
		database, err := Open(Options{
			Dir:                          dir,
			Durability:                   DurabilityDurable,
			CommandWAL:                   true,
			JournalLanes:                 1,
			CommandWALSegmentTargetBytes: 64 << 10,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = database.Close() }()

		val := bytes.Repeat([]byte("i"), 512)
		seg1Path, _ := database.commandWALActiveSegmentSnapshot()
		if err := database.SetSync([]byte("k1a"), val); err != nil {
			t.Fatalf("SetSync k1a: %v", err)
		}
		if err := database.SetSync([]byte("k1b"), val); err != nil {
			t.Fatalf("SetSync k1b: %v", err)
		}
		if err := database.RotateCommandWALActiveSegment(true); err != nil {
			t.Fatalf("Rotate #1: %v", err)
		}
		if err := database.SetSync([]byte("k2"), val); err != nil {
			t.Fatalf("SetSync k2: %v", err)
		}
		if err := database.RotateCommandWALActiveSegment(true); err != nil {
			t.Fatalf("Rotate #2: %v", err)
		}
		if err := database.RefreshCommandWALCheckpointFallback(); err != nil {
			t.Fatalf("RefreshCommandWALCheckpointFallback: %v", err)
		}

		// Replace closed segment 1 with a new file (new inode) of identical size
		// containing corrupted payload bytes.
		orig, err := os.ReadFile(seg1Path)
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", seg1Path, err)
		}
		corrupted := bytes.Clone(orig)
		corrupted[len(corrupted)-1] ^= 0xff
		tmpPath := seg1Path + ".replace"
		if err := os.WriteFile(tmpPath, corrupted, 0o600); err != nil {
			t.Fatalf("WriteFile(%s): %v", tmpPath, err)
		}
		if err := os.Rename(tmpPath, seg1Path); err != nil {
			t.Fatalf("Rename(%s -> %s): %v", tmpPath, seg1Path, err)
		}

		beforeHits := database.commandWALCleanupCachedSummaryHits.Load()
		err = database.CleanupCommandWALCoveredSegments(false)
		if err == nil {
			t.Fatalf("CleanupCommandWALCoveredSegments succeeded on replaced closed segment %s, want corruption error", filepath.Base(seg1Path))
		}
		if _, statErr := os.Stat(seg1Path); statErr != nil {
			t.Fatalf("corrupted segment %s was unexpectedly removed: %v", filepath.Base(seg1Path), statErr)
		}
		if hitDelta := database.commandWALCleanupCachedSummaryHits.Load() - beforeHits; hitDelta > 1 {
			t.Fatalf("replaced-inode segment unexpectedly hit cached summary: hit_delta=%d, want <= 1", hitDelta)
		}
	})

	t.Run("pre_open_segments_always_full_scan", func(t *testing.T) {
		dir := t.TempDir()
		opts := Options{
			Dir:                          dir,
			Durability:                   DurabilityDurable,
			CommandWAL:                   true,
			JournalLanes:                 1,
			CommandWALSegmentTargetBytes: 64 << 10,
		}
		database, err := Open(opts)
		if err != nil {
			t.Fatalf("Open #1: %v", err)
		}
		val := bytes.Repeat([]byte("r"), 512)
		if err := database.SetSync([]byte("k1"), val); err != nil {
			t.Fatalf("SetSync k1: %v", err)
		}
		if err := database.RotateCommandWALActiveSegment(true); err != nil {
			t.Fatalf("Rotate #1: %v", err)
		}
		if err := database.SetSync([]byte("k2"), val); err != nil {
			t.Fatalf("SetSync k2: %v", err)
		}
		if err := database.RotateCommandWALActiveSegment(true); err != nil {
			t.Fatalf("Rotate #2: %v", err)
		}
		if err := database.Close(); err != nil {
			t.Fatalf("Close #1: %v", err)
		}

		// Reopen: segments 1 and 2 existed before Open() so they must NOT be
		// served from the in-process sealed summary cache.
		reopened, err := Open(opts)
		if err != nil {
			t.Fatalf("Open #2: %v", err)
		}
		defer func() { _ = reopened.Close() }()

		if err := reopened.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint #1: %v", err)
		}
		if err := reopened.SetSync([]byte("k3"), val); err != nil {
			t.Fatalf("SetSync k3: %v", err)
		}
		if err := reopened.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint #2: %v", err)
		}

		stats := reopened.Stats()
		scannedBytes := parseCommandWALCleanupStat(t, stats, "treedb.command_wal.cleanup.scanned_bytes_total")
		if scannedBytes == 0 {
			t.Fatalf("reopened pre-open segments scanned_bytes_total=0, want > 0 (must full-scan pre-open segments)")
		}
	})
}
