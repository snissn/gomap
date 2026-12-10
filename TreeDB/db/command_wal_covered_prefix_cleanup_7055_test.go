package db

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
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
	// Converge the alternate durable root slot so both recovery-selectable
	// slots cover visibleAppliedLSN (matching production steady-state and
	// checkpoint fallback convergence).
	if err := d.RefreshCommandWALCheckpointFallback(); err != nil {
		t.Fatalf("RefreshCommandWALCheckpointFallback: %v", err)
	}
	got := d.durableRootAppliedCommandLSN()
	if got < visibleAppliedLSN || got == 0 {
		t.Fatalf("durableRootAppliedCommandLSN()=%d want >= %d (non-zero)", got, visibleAppliedLSN)
	}
	return got
}

const (
	crash7055HelperEnvDir    = "TREEDB_7055_CRASH_DIR"
	crash7055HelperEnvSecond = "TREEDB_7055_CRASH_SECOND_BATCHES"
	crash7055KeysPerBatch    = 16
	crash7055FirstBatches    = 16
	crash7055ValueAFill      = byte('c')
	crash7055ValueBFill      = byte('d')
)

// TestHelperPrepareCommandWALCoveredPrefixCrash7055 runs in a child process to
// create a genuine crash directory: it writes relaxed batches across multiple
// WAL segments, converges durable roots for group A, writes group B past the
// durable root, calls PrepareCommandWALCoveredPrefixCleanup() (verifying
// covered rotated segments skip fsync), and terminates via os.Exit(0) WITHOUT
// calling Close() or CleanupCommandWALCoveredPrefix().
func TestHelperPrepareCommandWALCoveredPrefixCrash7055(t *testing.T) {
	dir := os.Getenv(crash7055HelperEnvDir)
	if dir == "" {
		return
	}
	secondBatches := 8
	if os.Getenv(crash7055HelperEnvSecond) == "12" {
		secondBatches = 12
	}
	d, _ := openRelaxedCommandWAL7055DB(t, dir)

	seedRelaxedCommandWALRange7055(t, d, 0, crash7055FirstBatches, crash7055KeysPerBatch, crash7055ValueAFill)
	durableAppliedLSN := waitForDurableRootThroughVisible7055(t, d)

	seedRelaxedCommandWALRange7055(t, d, crash7055FirstBatches, secondBatches, crash7055KeysPerBatch, crash7055ValueBFill)
	frontier := d.CommandWALNextLSN() - 1
	if frontier <= durableAppliedLSN {
		t.Fatalf("expected frontier (%d) > durableAppliedLSN (%d)", frontier, durableAppliedLSN)
	}

	tokens, err := d.commandWALDebt.rotationFileViewThrough(frontier)
	if err != nil {
		t.Fatalf("rotationFileViewThrough: %v", err)
	}
	var skippedSegBase, uncoveredRotatedBase string
	syncedByResource := make(map[string]int, len(tokens))
	d.commandWALDebt.testObserveRotationFileSync = func(tok *rootpublication.StableResourceToken) {
		syncedByResource[tok.ResourceID()]++
	}
	pending, err := d.PrepareCommandWALCoveredPrefixCleanup()
	d.commandWALDebt.testObserveRotationFileSync = nil
	if err != nil || !pending {
		t.Fatalf("PrepareCommandWALCoveredPrefixCleanup pending=%v err=%v", pending, err)
	}
	for _, tok := range tokens {
		if isCoveredRotatedWALToken(tok, durableAppliedLSN) {
			if syncedByResource[tok.ResourceID()] != 0 {
				t.Fatalf("covered segment %s was unexpectedly synced", tok.ResourceID())
			}
			if skippedSegBase == "" {
				skippedSegBase = filepath.Base(tok.DiagnosticPath())
			}
		} else if tok.Reachability() == rootpublication.ReachabilityCommandWALRotated && tok.Frontier().MaxLSN > durableAppliedLSN {
			if syncedByResource[tok.ResourceID()] != 1 {
				t.Fatalf("uncovered rotated segment %s was synced %d times, want 1", tok.ResourceID(), syncedByResource[tok.ResourceID()])
			}
			if uncoveredRotatedBase == "" {
				uncoveredRotatedBase = filepath.Base(tok.DiagnosticPath())
			}
		}
	}
	d.durablePublishMu.Lock()
	finalDurableLSN := d.durableRoot.record.AppliedCommandLSN
	d.durablePublishMu.Unlock()
	fmt.Printf("CRASH7055_RESULT skipped=%s uncovered=%s durable=%d next=%d\n", skippedSegBase, uncoveredRotatedBase, finalDurableLSN, d.CommandWALNextLSN())
	// Deliberately exit without calling d.Close() or deferred cleanup.
	os.Exit(0)
}

func runCrash7055ChildProcess(t *testing.T, dir string, secondBatches int) (skippedSegBase, uncoveredRotatedBase string, finalDurableLSN, nextLSN uint64) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperPrepareCommandWALCoveredPrefixCrash7055$", "-test.v")
	cmd.Env = append(os.Environ(),
		crash7055HelperEnvDir+"="+dir,
		fmt.Sprintf("%s=%d", crash7055HelperEnvSecond, secondBatches),
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("crash helper process failed: %v\noutput:\n%s", err, string(out))
	}
	for _, line := range strings.Split(string(out), "\n") {
		if strings.HasPrefix(line, "CRASH7055_RESULT ") {
			for _, field := range strings.Fields(line)[1:] {
				if k, v, ok := strings.Cut(field, "="); ok {
					switch k {
					case "skipped":
						skippedSegBase = v
					case "uncovered":
						uncoveredRotatedBase = v
					case "durable":
						_, _ = fmt.Sscanf(v, "%d", &finalDurableLSN)
					case "next":
						_, _ = fmt.Sscanf(v, "%d", &nextLSN)
					}
				}
			}
		}
	}
	return skippedSegBase, uncoveredRotatedBase, finalDurableLSN, nextLSN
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

func TestPrepareCommandWALCoveredPrefixCleanupCrashRecoveryWithTornSkippedSegment(t *testing.T) {
	modes := []struct {
		name   string
		damage func(t *testing.T, segPath string)
	}{
		{
			name: "torn_occupied_frame",
			damage: func(t *testing.T, segPath string) {
				t.Helper()
				f, err := os.OpenFile(segPath, os.O_RDWR, 0)
				if err != nil {
					t.Fatalf("OpenFile(%s): %v", segPath, err)
				}
				defer f.Close()
				logicalSize, err := commitlog.LogicalFileSize(f)
				if err != nil {
					t.Fatalf("LogicalFileSize(%s): %v", segPath, err)
				}
				fixed, err := commitlog.HasFixedWALMagic(f)
				if err != nil {
					t.Fatalf("HasFixedWALMagic(%s): %v", segPath, err)
				}
				if logicalSize <= 32 {
					t.Fatalf("segment %s logicalSize=%d too small to damage last occupied frame", segPath, logicalSize)
				}
				// Corrupt bytes inside the final occupied frame (accounting for
				// the 4096-byte fixed-WAL header when using a fixed container).
				off := logicalSize - 16
				if fixed {
					off += 4096
				}
				var buf [8]byte
				if _, err := f.ReadAt(buf[:], off); err != nil {
					t.Fatalf("ReadAt(%s@%d): %v", segPath, off, err)
				}
				for i := range buf {
					buf[i] ^= 0xff
				}
				if _, err := f.WriteAt(buf[:], off); err != nil {
					t.Fatalf("WriteAt(%s@%d): %v", segPath, off, err)
				}
			},
		},
		{
			name: "truncated_tail",
			damage: func(t *testing.T, segPath string) {
				t.Helper()
				info, err := os.Stat(segPath)
				if err != nil {
					t.Fatalf("Stat(%s): %v", segPath, err)
				}
				if info.Size() <= 8 {
					t.Fatalf("segment %s too small (%d bytes) to truncate tail", segPath, info.Size())
				}
				if err := os.Truncate(segPath, info.Size()-4); err != nil {
					t.Fatalf("Truncate(%s): %v", segPath, err)
				}
			},
		},
		{
			name: "corrupt_trailing_frame",
			damage: func(t *testing.T, segPath string) {
				t.Helper()
				f, err := os.OpenFile(segPath, os.O_RDWR, 0)
				if err != nil {
					t.Fatalf("OpenFile(%s): %v", segPath, err)
				}
				defer f.Close()
				info, err := f.Stat()
				if err != nil {
					t.Fatalf("Stat(%s): %v", segPath, err)
				}
				if info.Size() <= 32 {
					t.Fatalf("segment %s too small (%d bytes) to corrupt trailing frame", segPath, info.Size())
				}
				off := info.Size() - 16
				var buf [8]byte
				if _, err := f.ReadAt(buf[:], off); err != nil {
					t.Fatalf("ReadAt(%s): %v", segPath, err)
				}
				for i := range buf {
					buf[i] ^= 0xff
				}
				if _, err := f.WriteAt(buf[:], off); err != nil {
					t.Fatalf("WriteAt(%s): %v", segPath, err)
				}
			},
		},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			const secondBatches = 8
			crashDir := t.TempDir()
			skippedSegBase, _, _, _ := runCrash7055ChildProcess(t, crashDir, secondBatches)
			if skippedSegBase == "" {
				t.Fatal("expected at least one skipped covered rotated WAL segment")
			}

			skippedPath := filepath.Join(WALDirPath(crashDir), skippedSegBase)
			tc.damage(t, skippedPath)

			valA := bytes.Repeat([]byte{crash7055ValueAFill}, 1024)
			valB := bytes.Repeat([]byte{crash7055ValueBFill}, 1024)
			crashOpts := Options{
				Dir:                             crashDir,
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
			reopened, err := Open(crashOpts)
			if err != nil {
				t.Fatalf("Open(crashDir) failed on torn skipped covered relaxed WAL segment %s: %v", skippedSegBase, err)
			}
			for idx := 0; idx < (crash7055FirstBatches+secondBatches)*crash7055KeysPerBatch; idx++ {
				var k [8]byte
				binary.BigEndian.PutUint64(k[:], uint64(idx))
				got, err := reopened.Get(k[:])
				if err != nil {
					_ = reopened.Close()
					t.Fatalf("Get(%d) after crash reopen: %v", idx, err)
				}
				want := valA
				if idx >= crash7055FirstBatches*crash7055KeysPerBatch {
					want = valB
				}
				if !bytes.Equal(got, want) {
					_ = reopened.Close()
					t.Fatalf("Get(%d) mismatch after crash reopen", idx)
				}
			}
			if err := reopened.Close(); err != nil {
				t.Fatalf("Close(reopened): %v", err)
			}

			// Verify a subsequent reopen is completely clean.
			reopened2, err := Open(crashOpts)
			if err != nil {
				t.Fatalf("second Open(crashDir): %v", err)
			}
			defer reopened2.Close()
			var checkKey [8]byte
			binary.BigEndian.PutUint64(checkKey[:], uint64((crash7055FirstBatches+secondBatches)*crash7055KeysPerBatch-1))
			got, err := reopened2.Get(checkKey[:])
			if err != nil || !bytes.Equal(got, valB) {
				t.Fatalf("second reopen final key err=%v match=%v", err, bytes.Equal(got, valB))
			}
		})
	}
}

func TestPrepareCommandWALCoveredPrefixCleanupCrashRecoveryRejectsUncoveredNonActiveTornTail(t *testing.T) {
	crashDir := t.TempDir()
	_, _, finalDurableLSN, nextLSN := runCrash7055ChildProcess(t, crashDir, 8)
	if finalDurableLSN == 0 || nextLSN <= finalDurableLSN {
		t.Fatalf("expected non-zero finalDurableLSN=%d < nextLSN=%d from crash helper", finalDurableLSN, nextLSN)
	}

	// Append two strictly uncovered relaxed WAL segments above nextLSN
	// (nextLSN in seg N+1, nextLSN+1 in seg N+2) so seg N+1 is guaranteed
	// non-active, duplicate-free, AND strictly uncovered on reopen.
	walSegments, err := listWALSegments(crashDir)
	if err != nil {
		t.Fatalf("listWALSegments: %v", err)
	}
	maxSeq := commandWALActiveSeqByLane(walSegments)[0]
	uncoveredSeq := maxSeq + 1
	activeSeq := maxSeq + 2

	payload, err := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{{
		Op:    commitlog.RawKVOpSet,
		Key:   []byte("uncovered-key"),
		Value: bytes.Repeat([]byte("u"), 256),
	}})
	if err != nil {
		t.Fatalf("EncodeRawKVBatchPayload: %v", err)
	}
	writeRelaxedSeg := func(seq, lsn uint64) string {
		path := filepath.Join(WALDirPath(crashDir), commitlog.CommandSegmentName(0, seq))
		w, err := commitlog.NewWriter(path)
		if err != nil {
			t.Fatalf("NewWriter(%s): %v", path, err)
		}
		if err := w.AppendCommand(commitlog.CommandEnvelope{
			Version:         commitlog.CommandFrameVersionV2,
			DurabilityClass: commitlog.CommandDurabilityRelaxed,
			LSN:             lsn,
			Kind:            commitlog.CommandKindRawKVBatch,
			Scope:           commitlog.CommandScopeRawKV,
			PayloadFormat:   commitlog.PayloadFormatRawKVBatchV1,
			Payload:         payload,
		}); err != nil {
			_ = w.Close()
			t.Fatalf("AppendCommand(%d): %v", lsn, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close(%s): %v", path, err)
		}
		return path
	}

	uncoveredPath := writeRelaxedSeg(uncoveredSeq, nextLSN)
	_ = writeRelaxedSeg(activeSeq, nextLSN+1)

	info, err := os.Stat(uncoveredPath)
	if err != nil {
		t.Fatalf("Stat(%s): %v", uncoveredPath, err)
	}
	if err := os.Truncate(uncoveredPath, info.Size()-4); err != nil {
		t.Fatalf("Truncate(%s): %v", uncoveredPath, err)
	}

	crashOpts := Options{
		Dir:                             crashDir,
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
	reopened, err := Open(crashOpts)
	if err == nil {
		_ = reopened.Close()
		t.Fatalf("expected Open(crashDir) to fail closed when uncovered non-active segment %s has torn tail", filepath.Base(uncoveredPath))
	}
	if !errors.Is(err, commitlog.ErrCommandWALTerminalTail) && !errors.Is(err, commitlog.ErrCorrupt) {
		t.Fatalf("Open(crashDir) error=%v, want ErrCommandWALTerminalTail or ErrCorrupt", err)
	}
}

func TestDurableRootAppliedCommandLSNUsesMinimumAcrossBothSlots(t *testing.T) {
	dir := t.TempDir()
	d, _ := openRelaxedCommandWAL7055DB(t, dir)
	defer d.Close()

	seedRelaxedCommandWALRange7055(t, d, 0, 8, 16, 'm')
	d.mu.RLock()
	seq1 := d.meta.CommitSeq
	d.mu.RUnlock()
	if err := d.rootPublication.coordinator.WaitThrough(context.Background(), seq1); err != nil {
		t.Fatalf("WaitThrough: %v", err)
	}
	if err := d.RefreshCommandWALCheckpointFallback(); err != nil {
		t.Fatalf("RefreshCommandWALCheckpointFallback: %v", err)
	}
	floorBoth := d.durableRootAppliedCommandLSN()
	if floorBoth == 0 {
		t.Fatal("expected non-zero durable floor after fallback convergence")
	}

	// Simulate older backup slot lagging behind selected slot.
	d.durablePublishMu.Lock()
	olderSlot := uint64(1) - d.durableRoot.slot
	prevOlderRecord := d.durableRoot.slotRecord[olderSlot]
	d.durableRoot.slotRecord[olderSlot].AppliedCommandLSN = floorBoth - 1
	d.durablePublishMu.Unlock()
	defer func() {
		d.durablePublishMu.Lock()
		d.durableRoot.slotRecord[olderSlot] = prevOlderRecord
		d.durablePublishMu.Unlock()
	}()

	if got := d.durableRootAppliedCommandLSN(); got != floorBoth-1 {
		t.Fatalf("durableRootAppliedCommandLSN()=%d want older slot floor=%d", got, floorBoth-1)
	}
}

func TestCommandWALRecoveryRejectsCorruptRemainderWithEmptySuccessor(t *testing.T) {
	setupDamagedSeg := func(t *testing.T, withLaterUncoveredSeg bool) (string, Options) {
		t.Helper()
		dir := t.TempDir()
		d, opts := openRelaxedCommandWAL7055DB(t, dir)
		state := d.State()
		if err := d.publishCommandWALRoots(state.RootPageID, state.SystemRootPageID, 1, []CommandWALLSNRange{{First: 1, Last: 1}}, true); err != nil {
			_ = d.Close()
			t.Fatalf("publishCommandWALRoots: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// Clear existing WAL segments so we control the exact segment layout.
		walDir := WALDirPath(dir)
		entries, err := os.ReadDir(walDir)
		if err != nil {
			t.Fatalf("ReadDir(%s): %v", walDir, err)
		}
		for _, entry := range entries {
			if commitlog.IsCommandSegmentName(entry.Name()) {
				if err := os.Remove(filepath.Join(walDir, entry.Name())); err != nil {
					t.Fatalf("Remove(%s): %v", entry.Name(), err)
				}
			}
		}

		payload1, err := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{{
			Op:    commitlog.RawKVOpSet,
			Key:   []byte("k1"),
			Value: bytes.Repeat([]byte("a"), 128),
		}})
		if err != nil {
			t.Fatalf("EncodeRawKVBatchPayload(1): %v", err)
		}
		payload2, err := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{{
			Op:    commitlog.RawKVOpSet,
			Key:   []byte("k2-durable"),
			Value: bytes.Repeat([]byte("b"), 128),
		}})
		if err != nil {
			t.Fatalf("EncodeRawKVBatchPayload(2): %v", err)
		}

		// Segment 1: complete relaxed frame at LSN=1 (<= appliedLSN=1) followed
		// by a durable frame at LSN=2 (> appliedLSN) whose bytes are then
		// CRC-corrupted.
		seg1Path := filepath.Join(walDir, commitlog.CommandSegmentName(0, 1))
		w1, err := commitlog.NewWriter(seg1Path)
		if err != nil {
			t.Fatalf("NewWriter(seg1): %v", err)
		}
		if err := w1.AppendCommand(commitlog.CommandEnvelope{
			Version:         commitlog.CommandFrameVersionV2,
			DurabilityClass: commitlog.CommandDurabilityRelaxed,
			LSN:             1,
			Kind:            commitlog.CommandKindRawKVBatch,
			Scope:           commitlog.CommandScopeRawKV,
			PayloadFormat:   commitlog.PayloadFormatRawKVBatchV1,
			Payload:         payload1,
		}); err != nil {
			_ = w1.Close()
			t.Fatalf("AppendCommand(LSN=1): %v", err)
		}
		if err := w1.AppendCommand(commitlog.CommandEnvelope{
			Version:         commitlog.CommandFrameVersionV2,
			DurabilityClass: commitlog.CommandDurabilityDurable,
			LSN:             2,
			Kind:            commitlog.CommandKindRawKVBatch,
			Scope:           commitlog.CommandScopeRawKV,
			PayloadFormat:   commitlog.PayloadFormatRawKVBatchV1,
			Payload:         payload2,
		}); err != nil {
			_ = w1.Close()
			t.Fatalf("AppendCommand(LSN=2): %v", err)
		}
		if err := w1.Close(); err != nil {
			t.Fatalf("Close(seg1): %v", err)
		}
		f, err := os.OpenFile(seg1Path, os.O_RDWR, 0)
		if err != nil {
			t.Fatalf("OpenFile(seg1): %v", err)
		}
		info, err := f.Stat()
		if err != nil {
			_ = f.Close()
			t.Fatalf("Stat(seg1): %v", err)
		}
		var corruptBuf [8]byte
		off := info.Size() - 16
		if _, err := f.ReadAt(corruptBuf[:], off); err != nil {
			_ = f.Close()
			t.Fatalf("ReadAt(seg1): %v", err)
		}
		for i := range corruptBuf {
			corruptBuf[i] ^= 0xff
		}
		if _, err := f.WriteAt(corruptBuf[:], off); err != nil {
			_ = f.Close()
			t.Fatalf("WriteAt(seg1): %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close(seg1 corrupt): %v", err)
		}

		// Segment 2: either an empty active successor (no upper-bound proof) or
		// a later segment starting at LSN=3 (> appliedLSN+1=2).
		seg2Path := filepath.Join(walDir, commitlog.CommandSegmentName(0, 2))
		if !withLaterUncoveredSeg {
			if err := os.WriteFile(seg2Path, nil, 0o600); err != nil {
				t.Fatalf("WriteFile(empty seg2): %v", err)
			}
		} else {
			w2, err := commitlog.NewWriter(seg2Path)
			if err != nil {
				t.Fatalf("NewWriter(seg2): %v", err)
			}
			if err := w2.AppendCommand(commitlog.CommandEnvelope{
				Version:         commitlog.CommandFrameVersionV2,
				DurabilityClass: commitlog.CommandDurabilityRelaxed,
				LSN:             3,
				Kind:            commitlog.CommandKindRawKVBatch,
				Scope:           commitlog.CommandScopeRawKV,
				PayloadFormat:   commitlog.PayloadFormatRawKVBatchV1,
				Payload:         payload1,
			}); err != nil {
				_ = w2.Close()
				t.Fatalf("AppendCommand(LSN=3): %v", err)
			}
			if err := w2.Close(); err != nil {
				t.Fatalf("Close(seg2): %v", err)
			}
		}
		return dir, opts
	}

	for _, tc := range []struct {
		name                  string
		withLaterUncoveredSeg bool
	}{
		{name: "empty_successor", withLaterUncoveredSeg: false},
		{name: "successor_first_lsn_above_applied_plus_one", withLaterUncoveredSeg: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, opts := setupDamagedSeg(t, tc.withLaterUncoveredSeg)

			roOpts := opts
			roOpts.ReadOnly = true
			if ro, err := Open(roOpts); err == nil {
				_ = ro.Close()
				t.Fatal("expected read-only Open to fail closed on corrupt unapplied durable remainder")
			} else if !errors.Is(err, commitlog.ErrCorrupt) && !errors.Is(err, commitlog.ErrCommandWALTerminalTail) {
				t.Fatalf("read-only Open error=%v want ErrCorrupt or ErrCommandWALTerminalTail", err)
			}

			if rw, err := Open(opts); err == nil {
				_ = rw.Close()
				t.Fatal("expected read-write Open to fail closed on corrupt unapplied durable remainder instead of silently truncating")
			} else if !errors.Is(err, commitlog.ErrCorrupt) && !errors.Is(err, commitlog.ErrCommandWALTerminalTail) {
				t.Fatalf("read-write Open error=%v want ErrCorrupt or ErrCommandWALTerminalTail", err)
			}
		})
	}
}

func TestPrepareCommandWALCoveredPrefixCleanupRetainsDurableAnchorWhenFullyCovered(t *testing.T) {
	dir := t.TempDir()
	d, _ := openRelaxedCommandWAL7055DB(t, dir)
	defer d.Close()

	// Seed enough batches to produce multiple closed rotated segments plus a
	// non-empty active segment, then converge durable roots through frontier
	// (durableAppliedLSN == frontier, no post-frontier writes).
	seedRelaxedCommandWALRange7055(t, d, 0, 16, 16, 'f')
	durableAppliedLSN := waitForDurableRootThroughVisible7055(t, d)
	frontier := d.CommandWALNextLSN() - 1
	if durableAppliedLSN < frontier {
		t.Fatalf("expected durableAppliedLSN (%d) >= frontier (%d)", durableAppliedLSN, frontier)
	}
	if d.CommandWALActiveBytes() == 0 {
		t.Fatal("expected non-empty active WAL segment to act as durable anchor")
	}

	tokens, err := d.commandWALDebt.rotationFileViewThrough(frontier)
	if err != nil {
		t.Fatalf("rotationFileViewThrough: %v", err)
	}
	skipThrough := frontier - 1
	var coveredRotatedCount int
	for _, tok := range tokens {
		if isCoveredRotatedWALToken(tok, skipThrough) {
			coveredRotatedCount++
		}
	}
	if coveredRotatedCount < 2 {
		t.Fatalf("expected >=2 closed rotated segments <= frontier-1=%d, got %d", skipThrough, coveredRotatedCount)
	}

	syncedByResource := make(map[string]int, len(tokens))
	d.commandWALDebt.testObserveRotationFileSync = func(tok *rootpublication.StableResourceToken) {
		syncedByResource[tok.ResourceID()]++
	}
	defer func() {
		d.commandWALDebt.testObserveRotationFileSync = nil
	}()

	syncsBefore := commandWALFileSyncCalls(t, d)
	pending, err := d.PrepareCommandWALCoveredPrefixCleanup()
	if err != nil || !pending {
		t.Fatalf("PrepareCommandWALCoveredPrefixCleanup pending=%v err=%v", pending, err)
	}
	syncsAfter := commandWALFileSyncCalls(t, d)

	// Earlier closed rotated segments (<= frontier-1) must skip fsync, while the
	// active segment containing frontier MUST still be synced to anchor recovery
	// upper-bound proof if deferred cleanup does not run before a crash.
	if syncsAfter <= syncsBefore {
		t.Fatalf("expected active segment sync to retain durable upper-bound anchor: before=%d after=%d", syncsBefore, syncsAfter)
	}
	for _, tok := range tokens {
		got := syncedByResource[tok.ResourceID()]
		if isCoveredRotatedWALToken(tok, skipThrough) {
			if got != 0 {
				t.Fatalf("earlier covered rotated segment %s (MaxLSN=%d <= %d) synced %d times, want 0",
					tok.ResourceID(), tok.Frontier().MaxLSN, skipThrough, got)
			}
		} else if got != 1 {
			t.Fatalf("anchor/uncovered segment %s (reachability=%q MaxLSN=%d) synced %d times, want 1",
				tok.ResourceID(), tok.Reachability(), tok.Frontier().MaxLSN, got)
		}
	}
}
