package db

import (
	"bytes"
	"fmt"
	"runtime"
	"testing"
)

func TestCommandWALPreScanFallbackClosesHandlesBeforeUnlink(t *testing.T) {
	dir := t.TempDir()
	database, err := Open(Options{
		Dir:        dir,
		CommandWAL: true,
		Durability: DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := database.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()

	val := bytes.Repeat([]byte("w"), 128)
	for i := 0; i < 8; i++ {
		if err := database.Set([]byte(fmt.Sprintf("k-%03d", i)), val); err != nil {
			t.Fatalf("Set(%d): %v", i, err)
		}
	}
	if err := database.RotateCommandWALActiveSegment(true); err != nil {
		t.Fatalf("RotateCommandWALActiveSegment: %v", err)
	}
	if err := database.SetSync([]byte("sync-key"), []byte("v")); err != nil {
		t.Fatalf("SetSync: %v", err)
	}
	if err := database.RefreshCommandWALCheckpointFallback(); err != nil {
		t.Fatalf("RefreshCommandWALCheckpointFallback: %v", err)
	}

	preScan := database.StartCommandWALClosedSegmentPreScan()
	if runtime.GOOS == "windows" {
		if preScan != nil {
			preScan.Close()
			t.Fatal("expected StartCommandWALClosedSegmentPreScan to return nil on windows to prevent concurrent unlink sharing violations")
		}
		return
	}
	if preScan == nil {
		t.Fatal("expected non-nil closed-segment pre-scan")
	}
	defer preScan.Close()
	<-preScan.done
	if !preScan.usable || len(preScan.entries) == 0 {
		t.Fatalf("expected usable pre-scan with closed entries, got usable=%v entries=%d", preScan.usable, len(preScan.entries))
	}

	// Force scanCommandWALCleanupProofWithPreScan to reject preScan and fall
	// back to a fresh scan by setting seenLSNFloor above proof.cleanupThrough.
	proof, err := database.captureDurableWALCleanupProofV1()
	if err != nil {
		t.Fatalf("captureDurableWALCleanupProofV1: %v", err)
	}
	preScan.seenLSNFloor = proof.cleanupThrough + 1

	decisions, err := database.scanCommandWALCleanupProofWithPreScan(proof, false, preScan)
	defer func() { _ = closeCommandWALCleanupDecisions(decisions) }()
	if err != nil {
		t.Fatalf("scanCommandWALCleanupProofWithPreScan: %v", err)
	}
	for i, entry := range preScan.entries {
		if entry.file != nil {
			t.Fatalf("preScan.entries[%d].file still open after fallback scan; unconsumed pre-scan handles must be closed before unlink", i)
		}
	}
}
