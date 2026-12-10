package db

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/page"
)

func TestCommandWALParallelCleanupScan_DeterministicOrderAndCleanup(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		Dir:                          dir,
		ResolvedProfile:              ProfileCommandWALRelaxed,
		CommandWAL:                   true,
		Durability:                   DurabilityWALOnRelaxed,
		WALMaxSegmentBytes:           64 << 10,
		CommandWALSegmentTargetBytes: 64 << 10,
	}
	database, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer database.Close()

	// Write enough data to produce multiple closed command-WAL segments.
	val := bytes.Repeat([]byte("p"), 1024)
	for i := 0; i < 400; i++ {
		key := []byte{byte(i >> 8), byte(i), 'k', 'e', 'y', '0', '1', '2'}
		if _, err := database.AppendRawKVPointCommandWALTrustedWithPreparedRevisionAndMode(
			commitlog.RawKVOpSet, key, val, func() page.EntryRevision { return page.EntryRevision(i + 1) }, RawKVCommandWALAppendRelaxed,
		); err != nil {
			t.Fatalf("AppendRawKVPointCommandWAL(%d): %v", i, err)
		}
	}

	walDir := resolveStorageLayout(dir).walDir
	segments, err := listSegments(walDir, true)
	if err != nil {
		t.Fatalf("listSegments: %v", err)
	}
	cmdCount := 0
	for _, seg := range segments {
		if !seg.valueLog && isCommandWALLaneSegment(seg) {
			cmdCount++
		}
	}
	if cmdCount < 3 {
		t.Fatalf("expected at least 3 command WAL segments to exercise parallel scanLockedDirectory, got %d", cmdCount)
	}

	proof, err := database.captureDurableWALCleanupProofV1()
	if err != nil {
		t.Fatalf("captureDurableWALCleanupProofV1: %v", err)
	}
	scan := newCommandWALCleanupScan(proof.cleanupThrough, proof.durableWALLSN, database.walMaxSegmentBytes, nil, &proof.journal)
	err = proof.journalOwner.WithCleanupScan(proof.journal, func() error {
		return scan.scanLockedDirectory(dir)
	})
	decisions, finishErr := scan.finish(err)
	defer func() { _ = closeCommandWALCleanupDecisions(decisions) }()
	if finishErr != nil {
		t.Fatalf("parallel scanLockedDirectory failed: %v", finishErr)
	}
	if len(decisions) != cmdCount {
		t.Fatalf("decisions=%d, want %d", len(decisions), cmdCount)
	}
	for i := 1; i < len(decisions); i++ {
		if decisions[i].seq <= decisions[i-1].seq {
			t.Fatalf("non-monotonic decision order at %d: seq %d after %d", i, decisions[i].seq, decisions[i-1].seq)
		}
		if decisions[i].MinLSN > 0 && decisions[i-1].MaxLSN > 0 && decisions[i].MinLSN <= decisions[i-1].MaxLSN {
			t.Fatalf("non-monotonic LSN order at %d: min %d after max %d", i, decisions[i].MinLSN, decisions[i-1].MaxLSN)
		}
	}

	// Verify duplicate-LSN detection across parallel segment results.
	dupDir := t.TempDir()
	dupWALDir := resolveStorageLayout(dupDir).walDir
	if err := os.MkdirAll(dupWALDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	dupPayload, err := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{{
		Op: commitlog.RawKVOpSet, Key: []byte("dup-k"), Value: []byte("dup-v"), Revision: 1,
	}})
	if err != nil {
		t.Fatalf("EncodeRawKVBatchPayload: %v", err)
	}
	for _, seq := range []uint64{1, 2} {
		w, err := commitlog.NewWriterWithOptions(filepath.Join(dupWALDir, commitlog.CommandSegmentName(0, seq)), commitlog.Options{})
		if err != nil {
			t.Fatalf("NewWriter(%d): %v", seq, err)
		}
		if err := w.AppendCommandV2(commitlog.CommandEnvelope{
			Version:         commitlog.CommandFrameVersionV2,
			Kind:            commitlog.CommandKindRawKVBatch,
			Scope:           commitlog.CommandScopeRawKV,
			LSN:             5, // intentional duplicate LSN across segments 1 and 2
			PayloadFormat:   commitlog.PayloadFormatRawKVBatchV1,
			DurabilityClass: commitlog.CommandDurabilityDurable,
			Payload:         dupPayload,
		}); err != nil {
			_ = w.Close()
			t.Fatalf("AppendCommandV2(%d): %v", seq, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close(%d): %v", seq, err)
		}
	}
	dupScan := newCommandWALCleanupScan(0, 5, 64<<10, nil, nil)
	if err := dupScan.scanLockedDirectory(dupDir); err != nil {
		t.Fatalf("dup scanLockedDirectory: %v", err)
	}
	_, dupFinishErr := dupScan.finish(nil)
	if !errors.Is(dupFinishErr, commitlog.ErrCommandWALDuplicateLSN) {
		t.Fatalf("expected ErrCommandWALDuplicateLSN across segments, got %v", dupFinishErr)
	}
}

// TestCommandWALClosedSegmentPreScan_MultiLanePoolReusesAndFallsBack verifies
// that StartCommandWALClosedSegmentPreScan supports multi-lane
// commandJournalPool instances (the default wal_on_fast configuration),
// validates and reuses closed segments across lanes during checkpoint cleanup,
// and falls back fail-closed if a closed segment is modified after pre-scan.
func TestCommandWALClosedSegmentPreScan_MultiLanePoolReusesAndFallsBack(t *testing.T) {
	dir := t.TempDir()
	database, err := Open(Options{
		Dir:                    dir,
		CommandWAL:             true,
		Durability:             DurabilityWALOnRelaxed,
		JournalLanes:           3,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = database.Close() }()
	if database.commandJournalPool == nil {
		t.Fatalf("expected multi-lane commandJournalPool to be active")
	}

	val := make([]byte, 64)
	for i := range val {
		val[i] = byte('a' + (i % 26))
	}
	for i := 0; i < 40; i++ {
		key := []byte(fmt.Sprintf("pool-prescan-key-%05d", i))
		if err := database.Set(key, val); err != nil {
			t.Fatalf("Set(%d): %v", i, err)
		}
	}
	// Force a synced rotation on lane 0 so there is a closed segment, then
	// publish a checkpoint fallback so the closed prefix is covered.
	if err := database.commandJournalPool.Lane(0).RotateActiveSegment(true); err != nil {
		t.Fatalf("RotateActiveSegment: %v", err)
	}
	if err := database.SetSync([]byte("pool-prescan-sync"), []byte("v")); err != nil {
		t.Fatalf("SetSync: %v", err)
	}
	if err := database.RefreshCommandWALCheckpointFallback(); err != nil {
		t.Fatalf("RefreshCommandWALCheckpointFallback: %v", err)
	}

	preScan := database.StartCommandWALClosedSegmentPreScan()
	if preScan == nil {
		t.Fatalf("expected StartCommandWALClosedSegmentPreScan to return non-nil for multi-lane pool with closed segments")
	}
	defer preScan.Close()
	<-preScan.done
	if !preScan.pool || !preScan.usable || len(preScan.entries) == 0 {
		t.Fatalf("expected usable pool pre-scan with >=1 closed entries, got pool=%v usable=%v entries=%d", preScan.pool, preScan.usable, len(preScan.entries))
	}
	closedPath := preScan.entries[0].segment.path

	if err := database.CleanupCommandWALCoveredSegmentsAtCheckpointWithPreScan(true, preScan); err != nil {
		t.Fatalf("CleanupCommandWALCoveredSegmentsAtCheckpointWithPreScan: %v", err)
	}
	if _, err := os.Stat(closedPath); !os.IsNotExist(err) {
		t.Fatalf("expected covered closed segment %s to be removed, stat err=%v", closedPath, err)
	}

	// Second phase: verify fail-closed fallback when a closed segment is
	// corrupted after pre-scan finishes.
	for i := 0; i < 10; i++ {
		key := []byte(fmt.Sprintf("pool-prescan-corrupt-%05d", i))
		if err := database.Set(key, val); err != nil {
			t.Fatalf("Set(corrupt phase %d): %v", i, err)
		}
	}
	if err := database.commandJournalPool.Lane(0).RotateActiveSegment(true); err != nil {
		t.Fatalf("RotateActiveSegment(2): %v", err)
	}
	if err := database.SetSync([]byte("pool-prescan-sync-2"), []byte("v2")); err != nil {
		t.Fatalf("SetSync(2): %v", err)
	}
	if err := database.RefreshCommandWALCheckpointFallback(); err != nil {
		t.Fatalf("RefreshCommandWALCheckpointFallback(2): %v", err)
	}
	preScan2 := database.StartCommandWALClosedSegmentPreScan()
	if preScan2 == nil {
		t.Fatalf("expected non-nil second pre-scan")
	}
	defer preScan2.Close()
	<-preScan2.done
	if !preScan2.pool || !preScan2.usable || len(preScan2.entries) == 0 {
		t.Fatalf("expected usable second pool pre-scan, got pool=%v usable=%v entries=%d", preScan2.pool, preScan2.usable, len(preScan2.entries))
	}
	corruptPath := preScan2.entries[0].segment.path
	f, err := os.OpenFile(corruptPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("OpenFile(%s): %v", corruptPath, err)
	}
	// Corrupt payload bytes and bump mtime so revalidation must fall back to
	// the full locked scan and surface commitlog.ErrCorrupt.
	var garbage [64]byte
	for i := range garbage {
		garbage[i] = 0xFF
	}
	if _, err := f.WriteAt(garbage[:], 4096); err != nil {
		_ = f.Close()
		t.Fatalf("WriteAt: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	err = database.CleanupCommandWALCoveredSegmentsAtCheckpointWithPreScan(true, preScan2)
	if !errors.Is(err, commitlog.ErrCorrupt) {
		t.Fatalf("expected commitlog.ErrCorrupt on post-prescan corruption, got %v", err)
	}
}
