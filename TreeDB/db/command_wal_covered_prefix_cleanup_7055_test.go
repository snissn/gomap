package db

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

func openRelaxedCommandWAL7055DB(t *testing.T, dir string) (*DB, Options) {
	t.Helper()
	opts := Options{
		Dir:                             dir,
		Durability:                      DurabilityWALOnRelaxed,
		CommandWAL:                      true,
		WALMaxSegmentBytes:              64 << 10,
		FreshRelaxedStandaloneWALStream: true,
		IndexOuterLeavesInValueLog:      true,
		DisableBackgroundPrune:          true,
		ValueLog: ValueLogOptions{
			PointerThreshold: 1 << 20,
		},
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return d, opts
}

func seedRelaxedCommandWALRange7055(t *testing.T, d *DB, startBatch, numBatches, keysPerBatch int, fill byte) []byte {
	t.Helper()
	val := bytes.Repeat([]byte{fill}, 1024)
	for batchIdx := startBatch; batchIdx < startBatch+numBatches; batchIdx++ {
		b := d.NewBatch()
		for i := 0; i < keysPerBatch; i++ {
			var k [8]byte
			binary.BigEndian.PutUint64(k[:], uint64(batchIdx*keysPerBatch+i))
			if err := b.Set(k[:], val); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write batch %d: %v", batchIdx, err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("Close batch %d: %v", batchIdx, err)
		}
	}
	return val
}

func waitForDurableRootThroughVisible7055(t *testing.T, d *DB) uint64 {
	t.Helper()
	d.mu.RLock()
	visibleCommitSeq := d.meta.CommitSeq
	visibleAppliedLSN := d.meta.AppliedCommandLSN
	d.mu.RUnlock()
	if d.rootPublication == nil || d.rootPublication.coordinator == nil {
		t.Fatal("expected root publication coordinator")
	}
	if err := d.rootPublication.coordinator.WaitThrough(context.Background(), visibleCommitSeq); err != nil {
		t.Fatalf("WaitThrough(%d): %v", visibleCommitSeq, err)
	}
	got := d.durableRootAppliedCommandLSN()
	if got < visibleAppliedLSN || got == 0 {
		t.Fatalf("durableRootAppliedCommandLSN()=%d want >= %d (non-zero)", got, visibleAppliedLSN)
	}
	return got
}

func TestPrepareCommandWALCoveredPrefixCleanupSkipsCoveredRotatedSegmentsWhenFrontierAdvances(t *testing.T) {
	dir := t.TempDir()
	d, opts := openRelaxedCommandWAL7055DB(t, dir)
	defer func() {
		if d != nil {
			_ = d.Close()
		}
	}()

	const keysPerBatch = 16
	const firstBatches = 16
	const secondBatches = 6

	valA := seedRelaxedCommandWALRange7055(t, d, 0, firstBatches, keysPerBatch, 'a')
	durableAppliedLSN := waitForDurableRootThroughVisible7055(t, d)

	// Advance the command-WAL frontier strictly past durableAppliedLSN so
	// frontier > durableAppliedLSN (matching concurrent post-frontier writes).
	valB := seedRelaxedCommandWALRange7055(t, d, firstBatches, secondBatches, keysPerBatch, 'b')
	frontier := d.CommandWALNextLSN() - 1
	if frontier <= durableAppliedLSN {
		t.Fatalf("expected frontier (%d) > durableAppliedLSN (%d)", frontier, durableAppliedLSN)
	}

	tokens, err := d.commandWALDebt.rotationFileViewThrough(frontier)
	if err != nil {
		t.Fatalf("rotationFileViewThrough(%d): %v", frontier, err)
	}
	var coveredCount, uncoveredCount int
	for _, tok := range tokens {
		if isCoveredRotatedWALToken(tok, durableAppliedLSN) {
			coveredCount++
		} else {
			uncoveredCount++
		}
	}
	if coveredCount < 2 {
		t.Fatalf("expected at least 2 covered rotated WAL segments <= durableAppliedLSN=%d, got covered=%d uncovered=%d total=%d",
			durableAppliedLSN, coveredCount, uncoveredCount, len(tokens))
	}
	if uncoveredCount == 0 {
		t.Fatalf("expected at least 1 uncovered WAL segment > durableAppliedLSN=%d (frontier=%d), got 0",
			durableAppliedLSN, frontier)
	}

	syncedByResource := make(map[string]int, len(tokens))
	d.commandWALDebt.testObserveRotationFileSync = func(tok *rootpublication.StableResourceToken) {
		syncedByResource[tok.ResourceID()]++
	}
	defer func() {
		if d != nil {
			d.commandWALDebt.testObserveRotationFileSync = nil
		}
	}()

	syncsBefore := commandWALFileSyncCalls(t, d)
	pending, err := d.PrepareCommandWALCoveredPrefixCleanup()
	if err != nil {
		t.Fatalf("PrepareCommandWALCoveredPrefixCleanup: %v", err)
	}
	if !pending {
		t.Fatalf("expected PrepareCommandWALCoveredPrefixCleanup to report pending cleanup work")
	}
	syncsAfter := commandWALFileSyncCalls(t, d)

	// Active rotation boundary must still be synced because frontier > durableAppliedLSN.
	if syncsAfter <= syncsBefore {
		t.Fatalf("expected active WAL segment sync when frontier (%d) > durableAppliedLSN (%d): before=%d after=%d",
			frontier, durableAppliedLSN, syncsBefore, syncsAfter)
	}
	// Every covered rotated segment <= durableAppliedLSN must skip fsync, while
	// every uncovered segment (> durableAppliedLSN or active) must be synced.
	for _, tok := range tokens {
		got := syncedByResource[tok.ResourceID()]
		if isCoveredRotatedWALToken(tok, durableAppliedLSN) {
			if got != 0 {
				t.Fatalf("covered rotated segment %s (MaxLSN=%d <= durableAppliedLSN=%d) was synced %d times, want 0",
					tok.ResourceID(), tok.Frontier().MaxLSN, durableAppliedLSN, got)
			}
		} else if got != 1 {
			t.Fatalf("uncovered WAL segment %s (reachability=%q MaxLSN=%d durableAppliedLSN=%d) synced %d times, want 1",
				tok.ResourceID(), tok.Reachability(), tok.Frontier().MaxLSN, durableAppliedLSN, got)
		}
	}
	if got := d.commandWALDurableLSN.Load(); got < frontier {
		t.Fatalf("commandWALDurableLSN=%d want >= frontier=%d", got, frontier)
	}

	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	d = nil

	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer reopened.Close()
	for idx := 0; idx < (firstBatches+secondBatches)*keysPerBatch; idx++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(idx))
		got, err := reopened.Get(k[:])
		if err != nil {
			t.Fatalf("Get(%d): %v", idx, err)
		}
		want := valA
		if idx >= firstBatches*keysPerBatch {
			want = valB
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%d) value mismatch", idx)
		}
	}
}

func TestPrepareCommandWALCoveredPrefixCleanupFailsClosedWhenDurableRootPending(t *testing.T) {
	dir := t.TempDir()
	d, _ := openRelaxedCommandWAL7055DB(t, dir)
	defer d.Close()

	const keysPerBatch = 16
	seedRelaxedCommandWALRange7055(t, d, 0, 14, keysPerBatch, 'p')
	durableAppliedLSN := waitForDurableRootThroughVisible7055(t, d)

	seedRelaxedCommandWALRange7055(t, d, 14, 4, keysPerBatch, 'q')
	frontier := d.CommandWALNextLSN() - 1
	tokens, err := d.commandWALDebt.rotationFileViewThrough(frontier)
	if err != nil {
		t.Fatalf("rotationFileViewThrough(%d): %v", frontier, err)
	}
	var coveredCount int
	for _, tok := range tokens {
		if isCoveredRotatedWALToken(tok, durableAppliedLSN) {
			coveredCount++
		}
	}
	if coveredCount < 2 {
		t.Fatalf("expected >=2 covered segments before simulating pending durable root, got %d", coveredCount)
	}

	// Simulate an in-flight durable-root publication retry: helper must fail
	// closed to 0 and PrepareCommandWALCoveredPrefixCleanup must fall back to
	// syncing all rotated segments.
	d.durablePublishMu.Lock()
	prevPending := d.durableRoot.pending
	d.durableRoot.pending = &durableRootPublishCandidateV1{}
	d.durablePublishMu.Unlock()
	defer func() {
		d.durablePublishMu.Lock()
		d.durableRoot.pending = prevPending
		d.durablePublishMu.Unlock()
	}()

	if got := d.durableRootAppliedCommandLSN(); got != 0 {
		t.Fatalf("durableRootAppliedCommandLSN()=%d want 0 while durableRoot.pending != nil", got)
	}

	syncedByResource := make(map[string]int, len(tokens))
	d.commandWALDebt.testObserveRotationFileSync = func(tok *rootpublication.StableResourceToken) {
		syncedByResource[tok.ResourceID()]++
	}
	defer func() {
		if d != nil {
			d.commandWALDebt.testObserveRotationFileSync = nil
		}
	}()

	if _, err := d.PrepareCommandWALCoveredPrefixCleanup(); err != nil {
		t.Fatalf("PrepareCommandWALCoveredPrefixCleanup: %v", err)
	}
	for _, tok := range tokens {
		if got := syncedByResource[tok.ResourceID()]; got != 1 {
			t.Fatalf("expected fail-closed full rotation sync when durableRoot.pending != nil: segment %s (MaxLSN=%d) synced %d times, want 1",
				tok.ResourceID(), tok.Frontier().MaxLSN, got)
		}
	}
}

func TestCommandWALDebtCoveredRotationViewTieBreakAndFailClosed(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, commitlog.CommandSegmentName(0, 1))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	defer f.Close()
	if _, err := f.Write(make([]byte, 4096)); err != nil {
		t.Fatalf("Write: %v", err)
	}

	digest := sha256.Sum256([]byte("command-wal/lane=0/segment=1"))
	noopSync := func(*os.File, rootpublication.DurableFrontier) error { return nil }
	activeTok, err := commitlog.NewStableCommandWALResourceToken(rootpublication.StableResourceSpec{
		File:           f,
		Kind:           rootpublication.ResourceCommandWAL,
		LogicalLane:    "lane-0",
		Reachability:   rootpublication.ReachabilityCommandWALActive,
		ResourceID:     "0:1",
		Generation:     1,
		Digest:         digest,
		Frontier:       rootpublication.DurableFrontier{Bytes: 4096, MaxLSN: 10},
		DiagnosticPath: filepath.Join("maindb", "wal", filepath.Base(path)),
		SyncThrough:    noopSync,
	})
	if err != nil {
		t.Fatalf("active token: %v", err)
	}
	closedTok, err := commitlog.NewStableCommandWALResourceToken(rootpublication.StableResourceSpec{
		File:           f,
		Kind:           rootpublication.ResourceCommandWAL,
		LogicalLane:    "lane-0",
		Reachability:   rootpublication.ReachabilityCommandWALRotated,
		ResourceID:     "0:1",
		Generation:     1,
		Digest:         digest,
		Frontier:       rootpublication.DurableFrontier{Bytes: 4096, MaxLSN: 10},
		DiagnosticPath: filepath.Join("maindb", "wal", filepath.Base(path)),
		SyncThrough:    noopSync,
	})
	if err != nil {
		activeTok.Release()
		t.Fatalf("closed token: %v", err)
	}
	zeroLSNClosedTok, err := commitlog.NewStableCommandWALResourceToken(rootpublication.StableResourceSpec{
		File:           f,
		Kind:           rootpublication.ResourceCommandWAL,
		LogicalLane:    "lane-0",
		Reachability:   rootpublication.ReachabilityCommandWALRotated,
		ResourceID:     "0:1",
		Generation:     1,
		Digest:         digest,
		Frontier:       rootpublication.DurableFrontier{Bytes: 4096, MaxLSN: 0},
		DiagnosticPath: filepath.Join("maindb", "wal", filepath.Base(path)),
		SyncThrough:    noopSync,
	})
	if err != nil {
		activeTok.Release()
		closedTok.Release()
		t.Fatalf("zero-lsn closed token: %v", err)
	}
	defer zeroLSNClosedTok.Release()

	// Active tokens and zero-MaxLSN closed tokens must always fail closed.
	if isCoveredRotatedWALToken(activeTok, 100) {
		t.Fatal("active command-WAL token must never be treated as covered")
	}
	if isCoveredRotatedWALToken(zeroLSNClosedTok, 100) {
		t.Fatal("zero-MaxLSN closed command-WAL token must fail closed")
	}
	if !isCoveredRotatedWALToken(closedTok, 10) {
		t.Fatal("closed command-WAL token with MaxLSN <= skipCoveredThroughLSN should be covered")
	}
	if isCoveredRotatedWALToken(closedTok, 9) {
		t.Fatal("closed command-WAL token with MaxLSN > skipCoveredThroughLSN must not be covered")
	}

	var debt CommandWALDependencyDebt
	defer debt.releaseAll()
	if err := debt.add(10, []*rootpublication.StableResourceToken{activeTok}); err != nil {
		activeTok.Release()
		closedTok.Release()
		t.Fatalf("debt.add(active): %v", err)
	}
	if err := debt.add(11, []*rootpublication.StableResourceToken{closedTok}); err != nil {
		closedTok.Release()
		t.Fatalf("debt.add(closed): %v", err)
	}
	view, err := debt.rotationFileViewThrough(11)
	if err != nil {
		t.Fatalf("rotationFileViewThrough: %v", err)
	}
	if len(view) != 1 {
		t.Fatalf("coalesced view len=%d want 1", len(view))
	}
	if view[0].Reachability() != rootpublication.ReachabilityCommandWALRotated {
		t.Fatalf("coalesced tie-break reachability=%q want %q", view[0].Reachability(), rootpublication.ReachabilityCommandWALRotated)
	}
}
