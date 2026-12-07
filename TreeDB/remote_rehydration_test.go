package treedb

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/db"
)

func TestHybridRemoteRehydration_DefaultSkipsAndOptInRewritesToLocalAndSurvivesUnmount(t *testing.T) {
	dstDir, captured, want := buildRemoteIndexOnlyFixture(t, 80)

	// Materialize a copy of every remote segment on disk in a separate directory
	// so we can independently assert that neither rewrite nor GC ever unlinks
	// remote backing files.
	remoteBackingDir := t.TempDir()
	remoteValIDs := make(map[uint32]string)
	for _, c := range captured {
		backingPath := filepath.Join(remoteBackingDir, filepath.FromSlash(c.path))
		if err := os.MkdirAll(filepath.Dir(backingPath), 0o755); err != nil {
			t.Fatalf("mkdir remote backing dir: %v", err)
		}
		if err := os.WriteFile(backingPath, c.raw, 0o444); err != nil {
			t.Fatalf("write remote backing file %s: %v", backingPath, err)
		}
		if strings.HasPrefix(c.path, "value_vlog/") {
			remoteValIDs[c.fileID] = c.path
		}
	}
	if len(remoteValIDs) == 0 {
		t.Fatalf("expected at least one remote value_vlog segment in fixture")
	}

	segs, readers := makeCapturedRemoteSegs(captured)
	opts := OptionsFor(ProfileDurable, dstDir)
	opts.ReadOnly = false
	opts.IndexOuterLeavesInValueLog = true
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.RemoteSegments = segs
	opts.ValueLog.AllowHybridRemoteReadWrite = true

	rw, err := Open(opts)
	if err != nil {
		t.Fatalf("Open hybrid RW: %v", err)
	}
	defer func() {
		if rw != nil {
			_ = rw.Close()
		}
	}()

	// Delete 75% of cold keys so the mounted remote value_vlog segment(s) are
	// dead-heavy while retaining 25% live records that must be rehydrated locally.
	keys := make([]string, 0, len(want))
	for k := range want {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	surviving := make(map[string][]byte)
	deleted := make(map[string]struct{})
	b := rw.NewBatch()
	for i, k := range keys {
		if i%4 == 0 {
			surviving[k] = want[k]
			continue
		}
		deleted[k] = struct{}{}
		if err := b.Delete([]byte(k)); err != nil {
			t.Fatalf("Delete %s: %v", k, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync deletes: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("batch Close: %v", err)
	}
	if err := rw.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after deletes: %v", err)
	}

	ctx := context.Background()

	// 1. Default AllowRemoteRehydration == false MUST skip dead-heavy remote segments.
	defaultStats, err := rw.ValueLogRewriteOnline(ctx, db.ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio: 0.5,
		MinSegmentStaleBytes: 1,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline (default): %v", err)
	}
	if defaultStats.RecordsCopied != 0 {
		t.Fatalf("default rewrite unexpectedly copied records from remote segments: %+v", defaultStats)
	}
	if defaultStats.RemoteImmutableSkippedSegments == 0 || defaultStats.RemoteImmutableSkippedBytes == 0 {
		t.Fatalf("default rewrite expected RemoteImmutableSkipped > 0, got %+v", defaultStats)
	}
	if len(defaultStats.RetiredRemoteSegmentIDs) != 0 || len(defaultStats.RetiredRemoteSegmentPaths) != 0 {
		t.Fatalf("default rewrite unexpectedly reported retired remote segments: ids=%v paths=%v",
			defaultStats.RetiredRemoteSegmentIDs, defaultStats.RetiredRemoteSegmentPaths)
	}

	// 2. Opt-in AllowRemoteRehydration == true (SyncEachBatch: false) copies live
	// records into fresh local value-log segments, but MUST NOT advertise the
	// remote segment as retired while an independently recoverable durable-root
	// slot still references it.
	rehydStats1, err := rw.ValueLogRewriteOnline(ctx, db.ValueLogRewriteOnlineOptions{
		AllowRemoteRehydration: true,
		MinSegmentStaleRatio:   0.5,
		MinSegmentStaleBytes:   1,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline (AllowRemoteRehydration=true, pass 1): %v", err)
	}
	if rehydStats1.RecordsCopied == 0 || rehydStats1.ValueRecordsCopied == 0 {
		t.Fatalf("expected rehydration pass 1 to copy surviving live records, got %+v", rehydStats1)
	}
	if len(rehydStats1.RetiredRemoteSegmentIDs) != 0 || len(rehydStats1.RetiredRemoteSegmentPaths) != 0 {
		t.Fatalf("pass 1 (SyncEachBatch=false) advertised retired remote segments while durable recovery slots still referenced them: ids=%v paths=%v",
			rehydStats1.RetiredRemoteSegmentIDs, rehydStats1.RetiredRemoteSegmentPaths)
	}

	// Advance both dual-meta durable recovery slots past the pre-rewrite root.
	for i := 0; i < 2; i++ {
		if err := rw.SetSync([]byte(fmt.Sprintf("advance-slot-%d", i)), []byte("v")); err != nil {
			t.Fatalf("SetSync advance slot %d: %v", i, err)
		}
		if err := rw.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint advance slot %d: %v", i, err)
		}
	}

	// Now that no recoverable durable slot references the remote segment, a
	// rehydration pass reports it in RetiredRemoteSegmentIDs/Paths without
	// closing or deleting it.
	rehydStats, err := rw.ValueLogRewriteOnline(ctx, db.ValueLogRewriteOnlineOptions{
		AllowRemoteRehydration: true,
		MinSegmentStaleRatio:   0.5,
		MinSegmentStaleBytes:   1,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline (AllowRemoteRehydration=true, pass 2): %v", err)
	}
	if len(rehydStats.RetiredRemoteSegmentIDs) == 0 {
		t.Fatalf("expected RetiredRemoteSegmentIDs to be non-empty after recoverable slots advanced, got %+v", rehydStats)
	}
	if len(rehydStats.RetiredRemoteSegmentIDs) != len(rehydStats.RetiredRemoteSegmentPaths) {
		t.Fatalf("mismatched RetiredRemoteSegmentIDs (%d) vs RetiredRemoteSegmentPaths (%d)",
			len(rehydStats.RetiredRemoteSegmentIDs), len(rehydStats.RetiredRemoteSegmentPaths))
	}
	retiredSet := make(map[uint32]struct{}, len(rehydStats.RetiredRemoteSegmentIDs))
	for i, id := range rehydStats.RetiredRemoteSegmentIDs {
		if i > 0 && rehydStats.RetiredRemoteSegmentIDs[i-1] >= id {
			t.Fatalf("RetiredRemoteSegmentIDs not strictly sorted ascending: %v", rehydStats.RetiredRemoteSegmentIDs)
		}
		wantPath, ok := remoteValIDs[id]
		if !ok {
			t.Fatalf("retired remote ID %d was not a mounted remote value_vlog segment", id)
		}
		if rehydStats.RetiredRemoteSegmentPaths[i] != wantPath {
			t.Fatalf("RetiredRemoteSegmentPaths[%d] = %q, want %q", i, rehydStats.RetiredRemoteSegmentPaths[i], wantPath)
		}
		retiredSet[id] = struct{}{}
	}

	// Verify fresh local value_vlog segment(s) were written on disk.
	localValLogs, err := filepath.Glob(filepath.Join(dstDir, "value_vlog", "value-*.log"))
	if err != nil {
		t.Fatalf("glob local value_vlog: %v", err)
	}
	if len(localValLogs) == 0 {
		t.Fatalf("expected at least one fresh local value_vlog segment after rehydration")
	}

	// Verify remote readers were NOT closed and backing files still exist.
	for i, cr := range readers {
		if cr.closed.Load() {
			t.Fatalf("remote reader %d was closed during rehydration before DB.Close()", i)
		}
	}
	for _, c := range captured {
		backingPath := filepath.Join(remoteBackingDir, filepath.FromSlash(c.path))
		if _, err := os.Stat(backingPath); err != nil {
			t.Fatalf("remote backing file %s missing after rehydration: %v", backingPath, err)
		}
	}

	// ValueLogGC must continue to skip mounted remote segments without deleting them.
	gcStats, err := rw.ValueLogGC(ctx, ValueLogGCOptions{})
	if err != nil {
		t.Fatalf("ValueLogGC after rehydration: %v", err)
	}
	if gcStats.RemoteImmutableSkippedSegments == 0 {
		t.Fatalf("expected ValueLogGC to continue skipping mounted remote segments, got %+v", gcStats)
	}
	for i, cr := range readers {
		if cr.closed.Load() {
			t.Fatalf("remote reader %d was closed during ValueLogGC before DB.Close()", i)
		}
	}

	// Write a post-rehydration local key, checkpoint, and close.
	postKey := "post-rehydration-local-key"
	postVal := []byte(strings.Repeat("fresh-local-after-rehydration-", 8))
	if err := rw.SetSync([]byte(postKey), postVal); err != nil {
		t.Fatalf("SetSync post-rehydration key: %v", err)
	}
	if err := rw.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint before reopen: %v", err)
	}
	if err := rw.Close(); err != nil {
		t.Fatalf("Close before unmount reopen: %v", err)
	}
	rw = nil

	// 3. Reopen WITHOUT the retired remote value_vlog segment(s) mounted.
	// Every surviving cold key must read cleanly from the fresh local segments.
	var remainingCaptured []capturedRemoteSeg
	for _, c := range captured {
		if _, retired := retiredSet[c.fileID]; retired {
			continue
		}
		remainingCaptured = append(remainingCaptured, c)
	}
	remainingSegs, _ := makeCapturedRemoteSegs(remainingCaptured)
	reopenOpts := OptionsFor(ProfileDurable, dstDir)
	reopenOpts.ReadOnly = false
	reopenOpts.IndexOuterLeavesInValueLog = true
	reopenOpts.ValueLog.PointerThreshold = 64
	reopenOpts.ValueLog.RemoteSegments = remainingSegs
	reopenOpts.ValueLog.AllowHybridRemoteReadWrite = true

	reopened, err := Open(reopenOpts)
	if err != nil {
		t.Fatalf("Reopen without retired remote value_vlog segments: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	for k, wantVal := range surviving {
		gotVal, err := reopened.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%s) after unmount reopen: %v", k, err)
		}
		if !bytes.Equal(gotVal, wantVal) {
			t.Fatalf("Get(%s) value mismatch after unmount reopen", k)
		}
	}
	for k := range deleted {
		gotVal, err := reopened.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get deleted(%s) after unmount reopen: %v", k, err)
		}
		if gotVal != nil {
			t.Fatalf("expected deleted key %s to be absent after unmount reopen, got %d bytes", k, len(gotVal))
		}
	}
	gotPost, err := reopened.Get([]byte(postKey))
	if err != nil {
		t.Fatalf("Get(%s) after unmount reopen: %v", postKey, err)
	}
	if !bytes.Equal(gotPost, postVal) {
		t.Fatalf("Get(%s) mismatch after unmount reopen", postKey)
	}
}

func TestHybridRemoteRehydration_FullyDeadRemoteSegmentRetiredWithoutDelete(t *testing.T) {
	dstDir, captured, want := buildRemoteIndexOnlyFixture(t, 48)
	segs, readers := makeCapturedRemoteSegs(captured)

	opts := OptionsFor(ProfileDurable, dstDir)
	opts.ReadOnly = false
	opts.IndexOuterLeavesInValueLog = true
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.RemoteSegments = segs
	opts.ValueLog.AllowHybridRemoteReadWrite = true

	rw, err := Open(opts)
	if err != nil {
		t.Fatalf("Open hybrid RW: %v", err)
	}
	defer func() {
		if rw != nil {
			_ = rw.Close()
		}
	}()

	b := rw.NewBatch()
	for k := range want {
		if err := b.Delete([]byte(k)); err != nil {
			t.Fatalf("Delete %s: %v", k, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync deletes: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("batch Close: %v", err)
	}
	if err := rw.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	// Advance the second dual-meta durable recovery slot past the pre-delete root.
	if err := rw.SetSync([]byte("advance-dead-slot"), []byte("v")); err != nil {
		t.Fatalf("SetSync advance-dead-slot: %v", err)
	}
	if err := rw.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 2: %v", err)
	}
	if err := rw.DeleteSync([]byte("advance-dead-slot")); err != nil {
		t.Fatalf("DeleteSync advance-dead-slot: %v", err)
	}
	if err := rw.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 3: %v", err)
	}

	ctx := context.Background()
	stats, err := rw.ValueLogRewriteOnline(ctx, db.ValueLogRewriteOnlineOptions{
		AllowRemoteRehydration: true,
		MinSegmentStaleRatio:   0.5,
		MinSegmentStaleBytes:   1,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline (fully dead remote): %v", err)
	}
	if stats.RecordsCopied != 0 {
		t.Fatalf("expected 0 records copied for 100%%-dead remote segment, got %+v", stats)
	}
	if len(stats.RetiredRemoteSegmentIDs) == 0 || len(stats.RetiredRemoteSegmentIDs) != len(stats.RetiredRemoteSegmentPaths) {
		t.Fatalf("expected fully-dead remote segment to be reported as retired, got ids=%v paths=%v",
			stats.RetiredRemoteSegmentIDs, stats.RetiredRemoteSegmentPaths)
	}
	for i, cr := range readers {
		if cr.closed.Load() {
			t.Fatalf("remote reader %d was closed during rehydration", i)
		}
	}
	if err := rw.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	rw = nil

	retiredSet := make(map[uint32]struct{}, len(stats.RetiredRemoteSegmentIDs))
	for _, id := range stats.RetiredRemoteSegmentIDs {
		retiredSet[id] = struct{}{}
	}
	var remaining []capturedRemoteSeg
	for _, c := range captured {
		if _, ok := retiredSet[c.fileID]; !ok {
			remaining = append(remaining, c)
		}
	}
	remSegs, _ := makeCapturedRemoteSegs(remaining)
	opts.ValueLog.RemoteSegments = remSegs
	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen after retiring 100%%-dead remote segment: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	for k := range want {
		v, err := reopened.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%s) after reopen: %v", k, err)
		}
		if v != nil {
			t.Fatalf("expected deleted key %s to remain absent, got %d bytes", k, len(v))
		}
	}
}

func TestHybridRemoteRehydration_ExplicitSourceFileIDs(t *testing.T) {
	dstDir, captured, want := buildRemoteIndexOnlyFixture(t, 40)
	var targetRemote capturedRemoteSeg
	for _, c := range captured {
		if strings.HasPrefix(c.path, "value_vlog/") {
			targetRemote = c
			break
		}
	}
	if targetRemote.fileID == 0 {
		t.Fatalf("expected remote value_vlog segment in fixture")
	}

	segs, readers := makeCapturedRemoteSegs(captured)
	opts := OptionsFor(ProfileDurable, dstDir)
	opts.ReadOnly = false
	opts.IndexOuterLeavesInValueLog = true
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.RemoteSegments = segs
	opts.ValueLog.AllowHybridRemoteReadWrite = true

	rw, err := Open(opts)
	if err != nil {
		t.Fatalf("Open hybrid RW: %v", err)
	}
	defer func() {
		if rw != nil {
			_ = rw.Close()
		}
	}()

	ctx := context.Background()

	// Without AllowRemoteRehydration, explicit remote SourceFileIDs is a no-op.
	noOpStats, err := rw.ValueLogRewriteOnline(ctx, db.ValueLogRewriteOnlineOptions{
		SourceFileIDs: []uint32{targetRemote.fileID},
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline (explicit remote, disabled): %v", err)
	}
	if noOpStats.RecordsCopied != 0 || len(noOpStats.RetiredRemoteSegmentIDs) != 0 {
		t.Fatalf("expected disabled explicit remote rewrite to be no-op, got %+v", noOpStats)
	}

	// With AllowRemoteRehydration, explicit remote SourceFileIDs rehydrates all
	// live records from that remote segment into fresh local storage. Pass 1
	// (SyncEachBatch=false) must not advertise retirement while durable recovery
	// slots still reference the remote segment.
	rehydStats1, err := rw.ValueLogRewriteOnline(ctx, db.ValueLogRewriteOnlineOptions{
		AllowRemoteRehydration: true,
		SourceFileIDs:          []uint32{targetRemote.fileID},
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline (explicit remote, pass 1): %v", err)
	}
	if rehydStats1.RecordsCopied == 0 {
		t.Fatalf("expected explicit remote rehydration pass 1 to copy records, got %+v", rehydStats1)
	}
	if len(rehydStats1.RetiredRemoteSegmentIDs) != 0 {
		t.Fatalf("pass 1 advertised retired remote segment while durable recovery slots still referenced it: %v", rehydStats1.RetiredRemoteSegmentIDs)
	}
	for i := 0; i < 2; i++ {
		if err := rw.SetSync([]byte(fmt.Sprintf("explicit-advance-%d", i)), []byte("v")); err != nil {
			t.Fatalf("SetSync explicit-advance-%d: %v", i, err)
		}
		if err := rw.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint explicit-advance-%d: %v", i, err)
		}
	}
	rehydStats, err := rw.ValueLogRewriteOnline(ctx, db.ValueLogRewriteOnlineOptions{
		AllowRemoteRehydration: true,
		SourceFileIDs:          []uint32{targetRemote.fileID},
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline (explicit remote, pass 2): %v", err)
	}
	if len(rehydStats.RetiredRemoteSegmentIDs) != 1 || rehydStats.RetiredRemoteSegmentIDs[0] != targetRemote.fileID {
		t.Fatalf("RetiredRemoteSegmentIDs = %v, want [%d]", rehydStats.RetiredRemoteSegmentIDs, targetRemote.fileID)
	}
	if len(rehydStats.RetiredRemoteSegmentPaths) != 1 || rehydStats.RetiredRemoteSegmentPaths[0] != targetRemote.path {
		t.Fatalf("RetiredRemoteSegmentPaths = %v, want [%q]", rehydStats.RetiredRemoteSegmentPaths, targetRemote.path)
	}
	for i, cr := range readers {
		if cr.closed.Load() {
			t.Fatalf("remote reader %d closed prematurely", i)
		}
	}
	if err := rw.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	rw = nil

	// Reopen without targetRemote mounted and verify all keys still read cleanly.
	var remaining []capturedRemoteSeg
	for _, c := range captured {
		if c.fileID == targetRemote.fileID {
			continue
		}
		remaining = append(remaining, c)
	}
	remSegs, _ := makeCapturedRemoteSegs(remaining)
	opts.ValueLog.RemoteSegments = remSegs
	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen without explicit retired remote segment: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	for k, wantVal := range want {
		gotVal, err := reopened.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%s) after explicit rehydration reopen: %v", k, err)
		}
		if !bytes.Equal(gotVal, wantVal) {
			t.Fatalf("Get(%s) mismatch: got %d bytes, want %d bytes (%s)", k, len(gotVal), len(wantVal), fmt.Sprintf("%q", k))
		}
	}
}

func TestHybridRemoteRehydration_DefersRetirementWhileHistoricalSnapshotOpen(t *testing.T) {
	dstDir, captured, want := buildRemoteIndexOnlyFixture(t, 48)
	segs, _ := makeCapturedRemoteSegs(captured)

	opts := OptionsFor(ProfileDurable, dstDir)
	opts.ReadOnly = false
	opts.IndexOuterLeavesInValueLog = true
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.RemoteSegments = segs
	opts.ValueLog.AllowHybridRemoteReadWrite = true

	rw, err := Open(opts)
	if err != nil {
		t.Fatalf("Open hybrid RW: %v", err)
	}
	defer func() {
		if rw != nil {
			_ = rw.Close()
		}
	}()

	// Hold an open historical snapshot referencing all cold remote-backed keys.
	snap := rw.AcquireSnapshot()
	if snap == nil {
		t.Fatalf("AcquireSnapshot returned nil")
	}
	defer func() {
		if snap != nil {
			_ = snap.Close()
		}
	}()

	// Delete all cold keys and advance both dual-meta durable recovery slots past
	// the pre-delete root while snap remains open.
	b := rw.NewBatch()
	for k := range want {
		if err := b.Delete([]byte(k)); err != nil {
			t.Fatalf("Delete %s: %v", k, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync deletes: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("batch Close: %v", err)
	}
	if err := rw.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 1: %v", err)
	}
	for i := 0; i < 2; i++ {
		if err := rw.SetSync([]byte(fmt.Sprintf("snap-advance-%d", i)), []byte("v")); err != nil {
			t.Fatalf("SetSync snap-advance-%d: %v", i, err)
		}
		if err := rw.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint snap-advance-%d: %v", i, err)
		}
	}

	ctx := context.Background()
	// While snap is open, remote segments MUST NOT be advertised as retired even
	// though both durable recovery slots have advanced.
	pinnedStats, err := rw.ValueLogRewriteOnline(ctx, db.ValueLogRewriteOnlineOptions{
		AllowRemoteRehydration: true,
		MinSegmentStaleRatio:   0.5,
		MinSegmentStaleBytes:   1,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline while snapshot open: %v", err)
	}
	if len(pinnedStats.RetiredRemoteSegmentIDs) != 0 || len(pinnedStats.RetiredRemoteSegmentPaths) != 0 {
		t.Fatalf("advertised retired remote segments while historical snapshot still open: ids=%v paths=%v",
			pinnedStats.RetiredRemoteSegmentIDs, pinnedStats.RetiredRemoteSegmentPaths)
	}

	// Verify the historical snapshot still reads every cold remote-backed key cleanly.
	for k, wantVal := range want {
		gotVal, err := snap.Get([]byte(k))
		if err != nil {
			t.Fatalf("snap.Get(%s): %v", k, err)
		}
		if !bytes.Equal(gotVal, wantVal) {
			t.Fatalf("snap.Get(%s) mismatch", k)
		}
	}

	// Release the historical snapshot.
	if err := snap.Close(); err != nil {
		t.Fatalf("snap.Close: %v", err)
	}
	snap = nil

	// Now that no historical snapshot or recoverable root references the remote
	// value_vlog segment(s), a subsequent rehydration pass reports them as retired.
	retiredStats, err := rw.ValueLogRewriteOnline(ctx, db.ValueLogRewriteOnlineOptions{
		AllowRemoteRehydration: true,
		MinSegmentStaleRatio:   0.5,
		MinSegmentStaleBytes:   1,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline after snapshot close: %v", err)
	}
	if len(retiredStats.RetiredRemoteSegmentIDs) == 0 || len(retiredStats.RetiredRemoteSegmentIDs) != len(retiredStats.RetiredRemoteSegmentPaths) {
		t.Fatalf("expected retired remote segments after snapshot close, got ids=%v paths=%v",
			retiredStats.RetiredRemoteSegmentIDs, retiredStats.RetiredRemoteSegmentPaths)
	}
}

func TestHybridRemoteRehydration_SingleRemotePlusSingleLocalNotBlockedByRecentProtection(t *testing.T) {
	// Regression: when a lane has only 1 mounted immutable remote segment and
	// 1 active local segment (total <= valueLogKeepRecentSegmentsPerLane),
	// recentValueLogIDsForProtectedPaths must not shield the immutable remote
	// segment from AllowRemoteRehydration.
	dstDir, captured, want := buildRemoteIndexOnlyFixture(t, 40)
	segs, readers := makeCapturedRemoteSegs(captured)
	defer func() {
		for _, r := range readers {
			_ = r.Close()
		}
	}()

	opts := OptionsFor(ProfileDurable, dstDir)
	opts.ReadOnly = false
	opts.IndexOuterLeavesInValueLog = true
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.RemoteSegments = segs
	opts.ValueLog.AllowHybridRemoteReadWrite = true

	rw, err := Open(opts)
	if err != nil {
		t.Fatalf("Open hybrid RW: %v", err)
	}
	defer func() { _ = rw.Close() }()

	keys := make([]string, 0, len(want))
	for k := range want {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	// Delete 75% of cold keys and write 1 hot local value so the lane has 1
	// remote segment + 1 local active segment.
	b := rw.NewBatch()
	for i, k := range keys {
		if i%4 == 0 {
			continue
		}
		if err := b.Delete([]byte(k)); err != nil {
			t.Fatalf("Delete %s: %v", k, err)
		}
	}
	if err := b.Set([]byte("hot-local-1"), bytes.Repeat([]byte("h"), 4096)); err != nil {
		t.Fatalf("Set hot-local-1: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("batch Close: %v", err)
	}
	if err := rw.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	ctx := context.Background()
	stats1, err := rw.ValueLogRewriteOnline(ctx, db.ValueLogRewriteOnlineOptions{
		AllowRemoteRehydration: true,
		MinSegmentStaleRatio:   0.5,
		MinSegmentStaleBytes:   1,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline pass 1: %v", err)
	}
	if stats1.RecordsCopied == 0 {
		t.Fatalf("expected rehydration to copy surviving cold records despite <=2 segments in lane, got %+v", stats1)
	}
}
