package db

import (
	"bytes"
	"errors"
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
