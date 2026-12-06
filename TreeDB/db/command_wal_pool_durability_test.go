package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/transactionowner"
)

func runDBTestWithTimeout(t *testing.T, timeout time.Duration, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		t.Fatalf("operation timed out after %v (possible deadlock)", timeout)
	}
}

// snapshotCrashDirForPoolTest copies a live DB directory to dstDir while
// skipping exclusive lockfiles before opening them so Windows LockFileEx does
// not fail the crash-snapshot copy.
func snapshotCrashDirForPoolTest(t *testing.T, srcDir, dstDir string) {
	t.Helper()
	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		t.Fatalf("MkdirAll(%s): %v", dstDir, err)
	}
	entries, err := os.ReadDir(srcDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", srcDir, err)
	}
	for _, ent := range entries {
		name := ent.Name()
		switch name {
		case "LOCK", "INIT.LOCK", "command-wal-journal-owner.lock":
			continue
		}
		srcPath := filepath.Join(srcDir, name)
		dstPath := filepath.Join(dstDir, name)
		if ent.IsDir() {
			snapshotCrashDirForPoolTest(t, srcPath, dstPath)
			continue
		}
		in, err := os.Open(srcPath)
		if err != nil {
			t.Fatalf("Open(%s): %v", srcPath, err)
		}
		out, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
		if err != nil {
			_ = in.Close()
			t.Fatalf("Create(%s): %v", dstPath, err)
		}
		if _, err := io.Copy(out, in); err != nil {
			_ = in.Close()
			_ = out.Close()
			t.Fatalf("Copy(%s -> %s): %v", srcPath, dstPath, err)
		}
		_ = in.Close()
		if err := out.Close(); err != nil {
			t.Fatalf("Close(%s): %v", dstPath, err)
		}
	}
}

// mapRawKVKeysToLSN scans all command WAL segments in walDir and returns the
// highest LSN at which each RawKVOpSet key appears.
func mapRawKVKeysToLSN(t *testing.T, walDir string) map[string]uint64 {
	t.Helper()
	entries, err := os.ReadDir(walDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", walDir, err)
	}
	out := make(map[string]uint64)
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasPrefix(entry.Name(), "commit-") {
			continue
		}
		r, err := commitlog.NewReaderWithOptions(filepath.Join(walDir, entry.Name()), commitlog.Options{})
		if err != nil {
			t.Fatalf("NewReader(%s): %v", entry.Name(), err)
		}
		for {
			env, err := r.ReadCommandFrameV2()
			if err == io.EOF {
				break
			}
			if err != nil {
				_ = r.Close()
				t.Fatalf("ReadCommandFrameV2(%s): %v", entry.Name(), err)
			}
			if env.Kind != commitlog.CommandKindRawKVBatch {
				continue
			}
			if err := commitlog.ScanRawKVBatchPayload(env.Payload, func(op commitlog.RawKVOp, key, _ []byte) error {
				if op == commitlog.RawKVOpSet && env.LSN > out[string(key)] {
					out[string(key)] = env.LSN
				}
				return nil
			}); err != nil {
				_ = r.Close()
				t.Fatalf("ScanRawKVBatchPayload(%s): %v", entry.Name(), err)
			}
		}
		_ = r.Close()
	}
	return out
}

// corruptLastRelaxedFrameOnSegment turns the final frame of segPath into a
// recognizable incomplete relaxed tail (for stream segments, truncates 4 bytes;
// for fixed-WAL segments, zeroes the terminal footer and flips a trailing
// payload byte so loadFixedWAL classifies it as CommandWALIncompleteFrame).
func corruptLastRelaxedFrameOnSegment(t *testing.T, segPath string) uint64 {
	t.Helper()
	r, err := commitlog.NewReaderWithOptions(segPath, commitlog.Options{})
	if err != nil {
		t.Fatalf("NewReaderWithOptions(%s): %v", filepath.Base(segPath), err)
	}
	_, isFixed := r.FixedLogicalSize()
	var lastEnv commitlog.CommandEnvelope
	var found bool
	for {
		env, err := r.ReadCommandFrameV2()
		if err == io.EOF {
			break
		}
		if err != nil {
			_ = r.Close()
			t.Fatalf("ReadCommandFrameV2(%s): %v", filepath.Base(segPath), err)
		}
		lastEnv = env
		found = true
	}
	_ = r.Close()
	if !found {
		t.Fatalf("segment %s had no frames", filepath.Base(segPath))
	}
	if lastEnv.DurabilityClass != commitlog.CommandDurabilityRelaxed {
		t.Fatalf("last frame on %s has class=%v want relaxed", filepath.Base(segPath), lastEnv.DurabilityClass)
	}

	if !isFixed {
		info, err := os.Stat(segPath)
		if err != nil {
			t.Fatalf("Stat(%s): %v", filepath.Base(segPath), err)
		}
		if info.Size() <= 4 {
			t.Fatalf("stream segment %s too small (%d)", filepath.Base(segPath), info.Size())
		}
		if err := os.Truncate(segPath, info.Size()-4); err != nil {
			t.Fatalf("Truncate(%s): %v", filepath.Base(segPath), err)
		}
		return lastEnv.LSN
	}

	// Fixed-WAL layout: locate the last non-zero 96-byte end witness (magic
	// "TDBEND\x03\x00") and zero it while flipping one byte immediately before
	// the witness/padding so the extent CRC fails with intact V2 identity.
	image, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", filepath.Base(segPath), err)
	}
	endMagic := []byte{'T', 'D', 'B', 'E', 'N', 'D', 3, 0}
	pos := bytes.LastIndex(image, endMagic)
	if pos < 96 || pos+96 > len(image) {
		t.Fatalf("fixed WAL %s missing end witness", filepath.Base(segPath))
	}
	flipPos := pos - 1
	for flipPos > 0 && image[flipPos] == 0 {
		flipPos--
	}
	if flipPos <= 0 {
		t.Fatalf("fixed WAL %s could not locate payload byte before footer", filepath.Base(segPath))
	}
	image[flipPos] ^= 0xff
	clear(image[pos : pos+96])
	if err := os.WriteFile(segPath, image, 0o600); err != nil {
		t.Fatalf("WriteFile(%s): %v", filepath.Base(segPath), err)
	}
	return lastEnv.LSN
}

// pinCommandWALPoolCrashRoot keeps the already-durable prefix as the selected
// physical root while the caller appends and copies the relaxed WAL suffix.
// An extra builder lease prevents background root publication from selecting
// a newer root, without blocking the small relaxed writes or their WAL flush.
// The caller must release the lease before closing the database.
func pinCommandWALPoolCrashRoot(t *testing.T, database *DB) func() {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	coordinator := database.rootPublication.coordinator
	if err := coordinator.Drain(ctx); err != nil {
		t.Fatalf("drain durable prefix before relaxed crash cut: %v", err)
	}
	lease, err := coordinator.AcquireBuilder(ctx)
	if err != nil {
		t.Fatalf("pin durable root for relaxed crash cut: %v", err)
	}
	return lease.Release
}

func TestDBMultiLaneDurabilityCut_Downgrade4To1WithUnsyncedRelaxedSuffixOnRetiredLanes(t *testing.T) {
	t.Run("torn_relaxed_suffix_dropped_and_retired", func(t *testing.T) {
		dir := t.TempDir()
		opts4 := Options{
			Dir:                          dir,
			Durability:                   DurabilityWALOnRelaxed,
			CommandWAL:                   true,
			JournalLanes:                 4,
			CommandWALSegmentTargetBytes: 1 << 20,
		}
		database, err := Open(opts4)
		if err != nil {
			t.Fatalf("Open(4 lanes): %v", err)
		}
		closed := false
		defer func() {
			if !closed {
				_ = database.Close()
			}
		}()

		// Commit a durable prefix across all 4 lanes.
		const prefixKeys = 12
		for i := 0; i < prefixKeys; i++ {
			k := []byte(fmt.Sprintf("prefix-%04d", i))
			v := []byte(fmt.Sprintf("prefix-val-%04d", i))
			if err := database.SetSync(k, v); err != nil {
				t.Fatalf("SetSync(%s): %v", k, err)
			}
		}
		durableHorizon := database.commandWALDurableLSN.Load()
		unpinRoot := pinCommandWALPoolCrashRoot(t, database)
		defer unpinRoot()

		// Append an unsynced relaxed suffix across all 4 lanes (leaving unsynced
		// relaxed frames on retired lanes 1..3).
		const suffixKeys = 8
		for i := 0; i < suffixKeys; i++ {
			k := []byte(fmt.Sprintf("suffix-%04d", i))
			v := []byte(fmt.Sprintf("suffix-val-%04d-%s", i, strings.Repeat("r", 256)))
			if err := database.Set(k, v); err != nil {
				t.Fatalf("Set(%s): %v", k, err)
			}
		}
		if err := database.FlushCommandWAL(false); err != nil {
			t.Fatalf("FlushCommandWAL(false): %v", err)
		}
		lanePaths := database.commandJournalPool.ActivePaths()
		if len(lanePaths) != 4 {
			t.Fatalf("len(lanePaths)=%d want 4", len(lanePaths))
		}

		// Snapshot the live directory BEFORE Close() to simulate a crash before
		// any clean-close checkpoint or relaxed-suffix fsync.
		crashDir := t.TempDir()
		snapshotCrashDirForPoolTest(t, dir, crashDir)
		unpinRoot()
		if err := database.Close(); err != nil {
			t.Fatalf("Close(4 lanes): %v", err)
		}
		closed = true

		// Record exact LSN for every written key BEFORE corrupting retired lane 1.
		keyLSNs := mapRawKVKeysToLSN(t, WALDirPath(crashDir))

		// Corrupt the terminal relaxed frame on retired lane 1 in the crash image
		// so V2 recovery discards from that torn LSN onward across retired lanes 1..3.
		crashLane1Path := filepath.Join(WALDirPath(crashDir), filepath.Base(lanePaths[1]))
		tornLSN := corruptLastRelaxedFrameOnSegment(t, crashLane1Path)
		if tornLSN <= durableHorizon {
			t.Fatalf("tornLSN=%d must be > durableHorizon=%d", tornLSN, durableHorizon)
		}

		// Observe durabilitycut events during 4 -> 1 crash-reopen to verify
		// suffix repair executes and syncs cleanly.
		var repairSyncEvents atomic.Int64
		restore := durabilitycut.Install(func(event durabilitycut.Event) error {
			if event.Resource == durabilitycut.ResourceCommandWAL &&
				(event.Point == durabilitycut.AfterDependencyFileSync || event.Point == durabilitycut.AfterDeletionDirectorySync) {
				repairSyncEvents.Add(1)
			}
			return nil
		})
		opts1 := opts4
		opts1.Dir = crashDir
		opts1.JournalLanes = 1
		reopened, err := Open(opts1)
		restore()
		if err != nil {
			t.Fatalf("Open(1 lane crash-reopen): %v", err)
		}
		if repairSyncEvents.Load() == 0 {
			_ = reopened.Close()
			t.Fatalf("expected durabilitycut repair sync events during 4->1 suffix recovery, got 0")
		}

		// Every committed prefix key must survive intact.
		for i := 0; i < prefixKeys; i++ {
			k := []byte(fmt.Sprintf("prefix-%04d", i))
			want := []byte(fmt.Sprintf("prefix-val-%04d", i))
			got, err := reopened.Get(k)
			if err != nil {
				_ = reopened.Close()
				t.Fatalf("Get(%s): %v", k, err)
			}
			if !bytes.Equal(got, want) {
				_ = reopened.Close()
				t.Fatalf("Get(%s)=%q want %q", k, got, want)
			}
		}

		// Verify exact recovery cut around tornLSN: every suffix key with
		// LSN < tornLSN must survive with exact value, and every suffix key
		// with LSN >= tornLSN must be absent.
		droppedCount := 0
		for i := 0; i < suffixKeys; i++ {
			kStr := fmt.Sprintf("suffix-%04d", i)
			lsn, ok := keyLSNs[kStr]
			if !ok || lsn == 0 {
				_ = reopened.Close()
				t.Fatalf("missing recorded LSN for %s", kStr)
			}
			want := []byte(fmt.Sprintf("suffix-val-%04d-%s", i, strings.Repeat("r", 256)))
			got, err := reopened.Get([]byte(kStr))
			if err != nil {
				_ = reopened.Close()
				t.Fatalf("Get(%s): %v", kStr, err)
			}
			if lsn < tornLSN {
				if !bytes.Equal(got, want) {
					_ = reopened.Close()
					t.Fatalf("suffix key %s (lsn=%d < tornLSN=%d) got=%q want=%q", kStr, lsn, tornLSN, got, want)
				}
			} else {
				if got != nil {
					_ = reopened.Close()
					t.Fatalf("suffix key %s (lsn=%d >= tornLSN=%d) survived with %q, want absent", kStr, lsn, tornLSN, got)
				}
				droppedCount++
			}
		}
		if droppedCount == 0 {
			_ = reopened.Close()
			t.Fatalf("expected at least one suffix key with LSN >= tornLSN=%d to be dropped", tornLSN)
		}

		// Subsequent writes, checkpoint, and covered segment cleanup must succeed.
		for i := 0; i < 6; i++ {
			k := []byte(fmt.Sprintf("post-recovery-%04d", i))
			v := []byte(fmt.Sprintf("post-val-%04d", i))
			if err := reopened.SetSync(k, v); err != nil {
				_ = reopened.Close()
				t.Fatalf("SetSync(%s): %v", k, err)
			}
		}
		if err := reopened.Checkpoint(); err != nil {
			_ = reopened.Close()
			t.Fatalf("Checkpoint: %v", err)
		}
		if err := reopened.CleanupCommandWALCoveredSegments(true); err != nil {
			_ = reopened.Close()
			t.Fatalf("CleanupCommandWALCoveredSegments: %v", err)
		}
		if err := reopened.Close(); err != nil {
			t.Fatalf("Close(1 lane): %v", err)
		}

		// Final reopen verifies committed prefix + post-recovery writes survive.
		finalDB, err := Open(opts1)
		if err != nil {
			t.Fatalf("final Open(1 lane): %v", err)
		}
		defer func() { _ = finalDB.Close() }()
		for i := 0; i < prefixKeys; i++ {
			k := []byte(fmt.Sprintf("prefix-%04d", i))
			want := []byte(fmt.Sprintf("prefix-val-%04d", i))
			got, err := finalDB.Get(k)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("final Get(%s)=%q err=%v want %q", k, got, err, want)
			}
		}
		for i := 0; i < 6; i++ {
			k := []byte(fmt.Sprintf("post-recovery-%04d", i))
			want := []byte(fmt.Sprintf("post-val-%04d", i))
			got, err := finalDB.Get(k)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("final Get(%s)=%q err=%v want %q", k, got, err, want)
			}
		}
	})

	t.Run("complete_relaxed_suffix_synced_and_retired", func(t *testing.T) {
		dir := t.TempDir()
		opts4 := Options{
			Dir:                          dir,
			Durability:                   DurabilityWALOnRelaxed,
			CommandWAL:                   true,
			JournalLanes:                 4,
			CommandWALSegmentTargetBytes: 1 << 20,
		}
		database, err := Open(opts4)
		if err != nil {
			t.Fatalf("Open(4 lanes): %v", err)
		}
		closed := false
		defer func() {
			if !closed {
				_ = database.Close()
			}
		}()
		for i := 0; i < 8; i++ {
			if err := database.SetSync([]byte(fmt.Sprintf("p-%02d", i)), []byte(fmt.Sprintf("pv-%02d", i))); err != nil {
				t.Fatalf("SetSync prefix %d: %v", i, err)
			}
		}
		durablePrefixHorizon := database.commandWALDurableLSN.Load()
		unpinRoot := pinCommandWALPoolCrashRoot(t, database)
		defer unpinRoot()
		for i := 0; i < 8; i++ {
			if err := database.Set([]byte(fmt.Sprintf("s-%02d", i)), []byte(fmt.Sprintf("sv-%02d", i))); err != nil {
				t.Fatalf("Set suffix %d: %v", i, err)
			}
		}
		if err := database.FlushCommandWAL(false); err != nil {
			t.Fatalf("FlushCommandWAL(false): %v", err)
		}
		crashDir := t.TempDir()
		snapshotCrashDirForPoolTest(t, dir, crashDir)
		unpinRoot()
		if err := database.Close(); err != nil {
			t.Fatalf("Close(4 lanes): %v", err)
		}
		closed = true

		// Reopen crash image with 1 lane: retired lanes 1..3 hold complete unsynced
		// relaxed suffix frames that the pool must track via retained handles and
		// sync BEFORE sealing a new durable write.
		opts1 := opts4
		opts1.Dir = crashDir
		opts1.JournalLanes = 1
		reopened, err := Open(opts1)
		if err != nil {
			t.Fatalf("Open(1 lane): %v", err)
		}
		if reopened.commandJournalPool == nil {
			_ = reopened.Close()
			t.Fatalf("expected commandJournalPool to be active on 4->1 reopen")
		}
		// Before SetSync, DurableFrontier must stay at durablePrefixHorizon
		// (< AppendedLSN) because retired lanes 1..3 have unsynced suffix frames.
		preFrontier := reopened.commandJournalPool.DurableFrontier()
		preAppended := reopened.commandJournalPool.AppendedLSN()
		if preFrontier != durablePrefixHorizon || preAppended <= preFrontier {
			_ = reopened.Close()
			t.Fatalf("pre-SetSync frontier=%d appended=%d want frontier==%d < appended", preFrontier, preAppended, durablePrefixHorizon)
		}
		if err := reopened.SetSync([]byte("after-4-to-1"), []byte("durable")); err != nil {
			_ = reopened.Close()
			t.Fatalf("SetSync after 4->1: %v", err)
		}
		if got, app := reopened.commandJournalPool.DurableFrontier(), reopened.commandJournalPool.AppendedLSN(); got < app {
			_ = reopened.Close()
			t.Fatalf("DurableFrontier=%d < AppendedLSN=%d after SetSync", got, app)
		}
		// Retired-lane handles must already have been synced & closed by SetSync.
		if err := reopened.commandJournalPool.SyncRecoveredClosedSegments(); err != nil {
			_ = reopened.Close()
			t.Fatalf("SyncRecoveredClosedSegments after SetSync: %v", err)
		}
		if err := reopened.Checkpoint(); err != nil {
			_ = reopened.Close()
			t.Fatalf("Checkpoint: %v", err)
		}
		if err := reopened.CleanupCommandWALCoveredSegments(true); err != nil {
			_ = reopened.Close()
			t.Fatalf("CleanupCommandWALCoveredSegments: %v", err)
		}
		if err := reopened.Close(); err != nil {
			t.Fatalf("Close(1 lane): %v", err)
		}

		finalDB, err := Open(opts1)
		if err != nil {
			t.Fatalf("final Open(1 lane): %v", err)
		}
		defer func() { _ = finalDB.Close() }()
		for i := 0; i < 8; i++ {
			if got, err := finalDB.Get([]byte(fmt.Sprintf("p-%02d", i))); err != nil || string(got) != fmt.Sprintf("pv-%02d", i) {
				t.Fatalf("prefix p-%02d=%q err=%v", i, got, err)
			}
			if got, err := finalDB.Get([]byte(fmt.Sprintf("s-%02d", i))); err != nil || string(got) != fmt.Sprintf("sv-%02d", i) {
				t.Fatalf("suffix s-%02d=%q err=%v", i, got, err)
			}
		}
		if got, err := finalDB.Get([]byte("after-4-to-1")); err != nil || string(got) != "durable" {
			t.Fatalf("after-4-to-1=%q err=%v want durable", got, err)
		}
	})
}

// writeStreamSegmentWithTornTail replaces segPath with a stream WAL segment
// containing complete durable frames for [1..completeCount] followed by a torn
// stream tail frame (truncated by 4 bytes) with LSN=tailLSN and the requested
// durability class. Returns the byte offset of completeEnd.
func writeStreamSegmentWithTornTail(t *testing.T, segPath string, completeCount uint64, tailLSN uint64, tailClass commitlog.CommandDurabilityClass) int64 {
	t.Helper()
	// Remove any older covered command segments in walDir so segPath is the
	// sole lane-0 segment and its synthetic LSNs never collide with prior segments.
	walDir := filepath.Dir(segPath)
	if entries, err := os.ReadDir(walDir); err == nil {
		for _, entry := range entries {
			if !entry.IsDir() && strings.HasPrefix(entry.Name(), "commit-") {
				_ = os.Remove(filepath.Join(walDir, entry.Name()))
			}
		}
	}
	w, err := commitlog.NewWriter(segPath)
	if err != nil {
		t.Fatalf("NewWriter(%s): %v", filepath.Base(segPath), err)
	}
	for lsn := uint64(1); lsn <= completeCount; lsn++ {
		payload, err := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{{
			Op:    commitlog.RawKVOpSet,
			Key:   []byte(fmt.Sprintf("k-%04d", lsn)),
			Value: []byte(fmt.Sprintf("v-%04d", lsn)),
		}})
		if err != nil {
			_ = w.Close()
			t.Fatalf("EncodeRawKVBatchPayload(%d): %v", lsn, err)
		}
		if err := w.AppendCommand(commitlog.CommandEnvelope{
			Version:         commitlog.CommandFrameVersionV2,
			DurabilityClass: commitlog.CommandDurabilityDurable,
			LSN:             lsn,
			Kind:            commitlog.CommandKindRawKVBatch,
			Scope:           commitlog.CommandScopeRawKV,
			PayloadFormat:   commitlog.PayloadFormatRawKVBatchV1,
			Payload:         payload,
		}); err != nil {
			_ = w.Close()
			t.Fatalf("AppendCommand(%d): %v", lsn, err)
		}
	}
	if err := w.Flush(); err != nil {
		_ = w.Close()
		t.Fatalf("Flush complete frames: %v", err)
	}
	completeInfo, err := os.Stat(segPath)
	if err != nil {
		_ = w.Close()
		t.Fatalf("Stat complete: %v", err)
	}
	completeEnd := completeInfo.Size()

	tailPayload, err := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{{
		Op:    commitlog.RawKVOpSet,
		Key:   []byte("torn-tail-key"),
		Value: []byte(strings.Repeat("t", 128)),
	}})
	if err != nil {
		_ = w.Close()
		t.Fatalf("EncodeRawKVBatchPayload(tail): %v", err)
	}
	if err := w.AppendCommand(commitlog.CommandEnvelope{
		Version:         commitlog.CommandFrameVersionV2,
		DurabilityClass: tailClass,
		LSN:             tailLSN,
		Kind:            commitlog.CommandKindRawKVBatch,
		Scope:           commitlog.CommandScopeRawKV,
		PayloadFormat:   commitlog.PayloadFormatRawKVBatchV1,
		Payload:         tailPayload,
	}); err != nil {
		_ = w.Close()
		t.Fatalf("AppendCommand(tail): %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close stream writer: %v", err)
	}
	fullInfo, err := os.Stat(segPath)
	if err != nil {
		t.Fatalf("Stat full: %v", err)
	}
	if err := os.Truncate(segPath, fullInfo.Size()-4); err != nil {
		t.Fatalf("Truncate torn tail: %v", err)
	}
	return completeEnd
}

func TestDBMultiLaneDurabilityCut_Upgrade1To8CoveredAndUncoveredTornStreamTail(t *testing.T) {
	// Hold durability class constant (CommandDurabilityDurable) across both the
	// covered (tailLSN == appliedLSN) and uncovered (tailLSN == appliedLSN+1)
	// boundary cases so the ONLY variable is whether tailLSN is covered.
	t.Run("covered_torn_stream_tail_recovers_and_advances", func(t *testing.T) {
		dir := t.TempDir()
		opts1 := Options{
			Dir:                          dir,
			Durability:                   DurabilityDurable,
			CommandWAL:                   true,
			JournalLanes:                 1,
			CommandWALSegmentTargetBytes: 1 << 20,
		}
		database, err := Open(opts1)
		if err != nil {
			t.Fatalf("Open(1 lane): %v", err)
		}
		const initialKeys = 5
		for i := 1; i <= initialKeys; i++ {
			if err := database.SetSync([]byte(fmt.Sprintf("k-%04d", i)), []byte(fmt.Sprintf("v-%04d", i))); err != nil {
				_ = database.Close()
				t.Fatalf("SetSync(%d): %v", i, err)
			}
		}
		if err := database.Checkpoint(); err != nil {
			_ = database.Close()
			t.Fatalf("Checkpoint: %v", err)
		}
		if err := database.CleanupCommandWALCoveredSegments(true); err != nil {
			_ = database.Close()
			t.Fatalf("CleanupCommandWALCoveredSegments: %v", err)
		}
		appliedLSN := database.meta.AppliedCommandLSN
		if appliedLSN < initialKeys {
			_ = database.Close()
			t.Fatalf("AppliedCommandLSN=%d want >= %d", appliedLSN, initialKeys)
		}
		lane0Path := database.commandJournal.ActivePath()
		if err := database.Close(); err != nil {
			t.Fatalf("Close(1 lane): %v", err)
		}

		// Covered torn durable stream tail: tailLSN == appliedLSN.
		completeEnd := writeStreamSegmentWithTornTail(t, lane0Path, appliedLSN-1, appliedLSN, commitlog.CommandDurabilityDurable)

		// Upgrade 1 -> 8: covered torn stream tail must be trimmed cleanly.
		opts8 := opts1
		opts8.JournalLanes = 8
		upgraded, err := Open(opts8)
		if err != nil {
			t.Fatalf("Open(1->8 covered torn stream tail): %v", err)
		}
		if got := upgraded.Stats()["treedb.command_wal.lanes"]; got != "8" {
			_ = upgraded.Close()
			t.Fatalf("lanes=%q want 8", got)
		}
		trimmedInfo, err := os.Stat(lane0Path)
		if err != nil {
			_ = upgraded.Close()
			t.Fatalf("Stat trimmed lane 0: %v", err)
		}
		if trimmedInfo.Size() != completeEnd {
			_ = upgraded.Close()
			t.Fatalf("trimmed lane 0 size=%d want %d", trimmedInfo.Size(), completeEnd)
		}
		for i := 1; i <= initialKeys; i++ {
			k := []byte(fmt.Sprintf("k-%04d", i))
			want := []byte(fmt.Sprintf("v-%04d", i))
			got, err := upgraded.Get(k)
			if err != nil || !bytes.Equal(got, want) {
				_ = upgraded.Close()
				t.Fatalf("Get(%s)=%q err=%v want %q", k, got, err, want)
			}
		}
		// Subsequent writes across 8 lanes must advance LSNs and survive reopen.
		for i := 0; i < 16; i++ {
			k := []byte(fmt.Sprintf("post-upgrade-%04d", i))
			v := []byte(fmt.Sprintf("post-upgrade-val-%04d", i))
			if err := upgraded.SetSync(k, v); err != nil {
				_ = upgraded.Close()
				t.Fatalf("SetSync(%s): %v", k, err)
			}
		}
		if err := upgraded.Close(); err != nil {
			t.Fatalf("Close(8 lanes): %v", err)
		}

		reopened, err := Open(opts8)
		if err != nil {
			t.Fatalf("reopen(8 lanes): %v", err)
		}
		defer func() { _ = reopened.Close() }()
		for i := 0; i < 16; i++ {
			k := []byte(fmt.Sprintf("post-upgrade-%04d", i))
			want := []byte(fmt.Sprintf("post-upgrade-val-%04d", i))
			got, err := reopened.Get(k)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("reopened Get(%s)=%q err=%v want %q", k, got, err, want)
			}
		}
	})

	t.Run("uncovered_torn_tail_at_initial_lsn_plus_1_fails_closed", func(t *testing.T) {
		dir := t.TempDir()
		opts1 := Options{
			Dir:                          dir,
			Durability:                   DurabilityDurable,
			CommandWAL:                   true,
			JournalLanes:                 1,
			CommandWALSegmentTargetBytes: 1 << 20,
		}
		database, err := Open(opts1)
		if err != nil {
			t.Fatalf("Open(1 lane): %v", err)
		}
		const initialKeys = 5
		for i := 1; i <= initialKeys; i++ {
			if err := database.SetSync([]byte(fmt.Sprintf("k-%04d", i)), []byte(fmt.Sprintf("v-%04d", i))); err != nil {
				_ = database.Close()
				t.Fatalf("SetSync(%d): %v", i, err)
			}
		}
		if err := database.Checkpoint(); err != nil {
			_ = database.Close()
			t.Fatalf("Checkpoint: %v", err)
		}
		if err := database.CleanupCommandWALCoveredSegments(true); err != nil {
			_ = database.Close()
			t.Fatalf("CleanupCommandWALCoveredSegments: %v", err)
		}
		appliedLSN := database.meta.AppliedCommandLSN
		lane0Path := database.commandJournal.ActivePath()
		if err := database.Close(); err != nil {
			t.Fatalf("Close(1 lane): %v", err)
		}

		// Uncovered torn durable stream tail at InitialLSN+1 (same durability class).
		uncoveredLSN := appliedLSN + 1
		writeStreamSegmentWithTornTail(t, lane0Path, appliedLSN, uncoveredLSN, commitlog.CommandDurabilityDurable)
		tornImage, err := os.ReadFile(lane0Path)
		if err != nil {
			t.Fatalf("ReadFile torn: %v", err)
		}

		opts8 := opts1
		opts8.JournalLanes = 8
		reopened, err := Open(opts8)
		if err == nil {
			_ = reopened.Close()
			t.Fatalf("Open(1->8 uncovered torn durable tail at InitialLSN+1=%d) unexpectedly succeeded", uncoveredLSN)
		}
		if !errors.Is(err, commitlog.ErrCorrupt) || !strings.Contains(err.Error(), fmt.Sprintf("lsn=%d", uncoveredLSN)) {
			t.Fatalf("Open(1->8 uncovered tail) err=%v want ErrCorrupt referencing lsn=%d", err, uncoveredLSN)
		}
		afterImage, err := os.ReadFile(lane0Path)
		if err != nil || !bytes.Equal(afterImage, tornImage) {
			t.Fatalf("failed-closed 1->8 reopen mutated torn lane 0 segment (err=%v)", err)
		}
	})
}

func isAllowedFlushOrCloseRaceErr(err error) bool {
	if err == nil || errors.Is(err, ErrClosed) || errors.Is(err, ErrRecoveryRequired) || errors.Is(err, commitlog.ErrCommandJournalPoolPoisoned) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "closed") || strings.Contains(msg, "poisoned")
}

func TestDBMultiLaneCommandWAL_ConcurrentFlushAndCloseRace(t *testing.T) {
	t.Run("deterministic_admitted_flush_held_across_close", func(t *testing.T) {
		runDBTestWithTimeout(t, 30*time.Second, func() {
			dir := t.TempDir()
			database, err := Open(Options{
				Dir:                          dir,
				Durability:                   DurabilityWALOnRelaxed,
				CommandWAL:                   true,
				JournalLanes:                 4,
				CommandWALSegmentTargetBytes: 1 << 20,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			for i := 0; i < 8; i++ {
				if err := database.Set([]byte(fmt.Sprintf("held-k-%02d", i)), []byte("val")); err != nil {
					_ = database.Close()
					t.Fatalf("Set(%d): %v", i, err)
				}
			}

			// Park an admitted FlushCommandWAL(true) inside its file sync cutpoint
			// so Close() deterministically races with an in-flight pool sync.
			entered := make(chan struct{})
			release := make(chan struct{})
			var armed atomic.Bool
			armed.Store(true)
			restore := durabilitycut.Install(func(event durabilitycut.Event) error {
				if event.Resource == durabilitycut.ResourceCommandWAL &&
					event.Point == durabilitycut.BeforeDependencyFileSync &&
					armed.CompareAndSwap(true, false) {
					close(entered)
					<-release
				}
				return nil
			})
			defer restore()

			flushErrCh := make(chan error, 1)
			go func() {
				flushErrCh <- database.FlushCommandWAL(true)
			}()
			<-entered

			closeErrCh := make(chan error, 2)
			for i := 0; i < 2; i++ {
				go func() {
					closeErrCh <- database.Close()
				}()
			}
			// Wait until Close() has entered teardown before releasing the parked flush.
			deadline := time.Now().Add(5 * time.Second)
			for !database.closing.Load() && time.Now().Before(deadline) {
				time.Sleep(2 * time.Millisecond)
			}
			close(release)

			flushErr := <-flushErrCh
			if !isAllowedFlushOrCloseRaceErr(flushErr) {
				t.Fatalf("unexpected FlushCommandWAL(true) error during Close race: %v", flushErr)
			}
			for i := 0; i < 2; i++ {
				if cErr := <-closeErrCh; !isAllowedFlushOrCloseRaceErr(cErr) {
					t.Fatalf("unexpected Close() error during FlushCommandWAL race: %v", cErr)
				}
			}
		})
	})

	t.Run("stress_concurrent_flush_and_close", func(t *testing.T) {
		runDBTestWithTimeout(t, 45*time.Second, func() {
			for iter := 0; iter < 8; iter++ {
				dir := t.TempDir()
				opts := Options{
					Dir:                          dir,
					Durability:                   DurabilityWALOnRelaxed,
					CommandWAL:                   true,
					JournalLanes:                 4,
					CommandWALSegmentTargetBytes: 1 << 20,
				}
				database, err := Open(opts)
				if err != nil {
					t.Fatalf("iter %d Open: %v", iter, err)
				}
				for i := 0; i < 16; i++ {
					k := []byte(fmt.Sprintf("race-k-%02d-%04d", iter, i))
					v := []byte(fmt.Sprintf("race-v-%02d-%04d", iter, i))
					if err := database.Set(k, v); err != nil {
						_ = database.Close()
						t.Fatalf("iter %d Set(%d): %v", iter, i, err)
					}
				}

				// On half the iterations, crash-snapshot and reopen with 1 lane so
				// retained closedHandles on retired lanes 1..3 are also exercised
				// under the FlushCommandWAL(true) vs Close() race.
				if iter%2 == 1 {
					if err := database.FlushCommandWAL(false); err != nil {
						_ = database.Close()
						t.Fatalf("iter %d pre-downgrade FlushCommandWAL(false): %v", iter, err)
					}
					crashDir := t.TempDir()
					snapshotCrashDirForPoolTest(t, dir, crashDir)
					if err := database.Close(); err != nil {
						t.Fatalf("iter %d pre-downgrade Close: %v", iter, err)
					}
					opts1 := opts
					opts1.Dir = crashDir
					opts1.JournalLanes = 1
					database, err = Open(opts1)
					if err != nil {
						t.Fatalf("iter %d downgrade Open(1): %v", iter, err)
					}
				}

				start := make(chan struct{})
				var wg sync.WaitGroup
				errCh := make(chan error, 64)
				for g := 0; g < 4; g++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-start
						for j := 0; j < 8; j++ {
							if err := database.FlushCommandWAL(true); !isAllowedFlushOrCloseRaceErr(err) {
								errCh <- fmt.Errorf("FlushCommandWAL(true): %w", err)
								return
							}
						}
					}()
				}
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					for j := 0; j < 8; j++ {
						if err := database.FlushCommandWAL(false); !isAllowedFlushOrCloseRaceErr(err) {
							errCh <- fmt.Errorf("FlushCommandWAL(false): %w", err)
							return
						}
					}
				}()
				for g := 0; g < 2; g++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-start
						if err := database.Close(); !isAllowedFlushOrCloseRaceErr(err) {
							errCh <- fmt.Errorf("Close: %w", err)
						}
					}()
				}
				close(start)
				wg.Wait()
				close(errCh)
				for err := range errCh {
					t.Fatalf("iter %d: %v", iter, err)
				}
			}
		})
	})
}

func countWALBarrierFrames(t *testing.T, walDir string) (barriers uint64, total uint64) {
	t.Helper()
	entries, err := os.ReadDir(walDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", walDir, err)
	}
	var segNames []string
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasPrefix(entry.Name(), "commit-") {
			segNames = append(segNames, entry.Name())
		}
	}
	sort.Strings(segNames)
	for _, name := range segNames {
		r, err := commitlog.NewReaderWithOptions(filepath.Join(walDir, name), commitlog.Options{})
		if err != nil {
			t.Fatalf("NewReader(%s): %v", name, err)
		}
		for {
			env, err := r.ReadCommandFrameV2()
			if err == io.EOF {
				break
			}
			if err != nil {
				_ = r.Close()
				t.Fatalf("ReadCommandFrameV2(%s): %v", name, err)
			}
			if env.Kind == commitlog.CommandKindDurablePrefixBarrier {
				barriers++
			}
			total++
		}
		_ = r.Close()
	}
	return barriers, total
}

func TestDBMultiLaneCommandWAL_RequireNoImplicitBarrierUnderAcceptedPrefix(t *testing.T) {
	// Control proof: without active acceptedPrefix, concurrent multi-lane
	// durable writes under contention DO emit implicit durable-prefix barriers.
	t.Run("control_without_accepted_prefix_emits_implicit_barriers", func(t *testing.T) {
		runDBTestWithTimeout(t, 30*time.Second, func() {
			dir := t.TempDir()
			database, err := Open(Options{
				Dir:                          dir,
				Durability:                   DurabilityWALOnRelaxed,
				CommandWAL:                   true,
				JournalLanes:                 4,
				CommandWALSegmentTargetBytes: 1 << 20,
				DisableBackgroundPrune:       true,
			})
			if err != nil {
				t.Fatalf("Open(4 lanes): %v", err)
			}
			if database.acceptedPrefix.Load() != nil {
				_ = database.Close()
				t.Fatalf("expected acceptedPrefix==nil in control subtest")
			}

			// Exercise CommandJournalPool directly under contention with
			// RequireNoImplicitBarrier=false (matching DB's default path when
			// acceptedPrefix==nil) to prove the pool emits implicit barriers.
			const workers = 4
			const opsPerWorker = 12
			var wg sync.WaitGroup
			errCh := make(chan error, workers)
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func(workerID int) {
					defer wg.Done()
					for i := 0; i < opsPerWorker; i++ {
						k := []byte(fmt.Sprintf("ctrl-%02d-%02d", workerID, i))
						v := []byte("val")
						syncWrite := i%2 == 0
						_, _, err := database.commandJournalPool.AppendRawKVPointCommandV2ObservedAndFlush(
							workerID%4,
							commitlog.CommandDurabilityDurable,
							0,
							commitlog.RawKVOpSet,
							k, v, 0,
							true, syncWrite,
							false, // RequireNoImplicitBarrier = false (control)
							nil, nil,
						)
						if err != nil {
							errCh <- err
							return
						}
					}
				}(w)
			}
			wg.Wait()
			close(errCh)
			for err := range errCh {
				_ = database.Close()
				t.Fatal(err)
			}
			database.commandWALPoolBarrierMu.Lock()
			recordedBarriers := len(database.commandWALPoolBarrierLSNs)
			database.commandWALPoolBarrierMu.Unlock()
			if err := database.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			onDiskBarriers, _ := countWALBarrierFrames(t, WALDirPath(dir))
			if recordedBarriers == 0 || onDiskBarriers == 0 {
				t.Fatalf("control expected >0 implicit barriers (recorded=%d onDisk=%d)", recordedBarriers, onDiskBarriers)
			}
		})
	})

	// Under active acceptedPrefix, DB-level multi-lane writes MUST enforce
	// RequireNoImplicitBarrier=true and emit zero implicit barrier frames.
	t.Run("active_accepted_prefix_forbids_implicit_barriers", func(t *testing.T) {
		runDBTestWithTimeout(t, 30*time.Second, func() {
			dir := t.TempDir()
			opts := Options{
				Dir:                          dir,
				Durability:                   DurabilityWALOnRelaxed,
				CommandWAL:                   true,
				JournalLanes:                 4,
				CommandWALSegmentTargetBytes: 1 << 20,
				DisableBackgroundPrune:       true,
			}
			database, err := Open(opts)
			if err != nil {
				t.Fatalf("Open(4 lanes): %v", err)
			}

			owner := transactionowner.New()
			if err := database.BindPrivateCOWOwner(owner); err != nil {
				_ = database.Close()
				t.Fatalf("BindPrivateCOWOwner: %v", err)
			}
			if database.acceptedPrefix.Load() == nil {
				_ = database.Close()
				t.Fatalf("expected acceptedPrefix to be active after BindPrivateCOWOwner")
			}

			startNextLSN := database.CommandWALNextLSN()
			var totalWrites atomic.Uint64

			// Phase 1: Deterministic relaxed-then-durable sequence across all 4 lanes
			// (both point SetSync and Batch.WriteSync).
			for round := 0; round < 4; round++ {
				for j := 0; j < 3; j++ {
					k := []byte(fmt.Sprintf("seq-rel-%02d-%02d", round, j))
					v := []byte(fmt.Sprintf("val-rel-%02d-%02d", round, j))
					if err := database.Set(k, v); err != nil {
						_ = database.Close()
						t.Fatalf("Set(%s): %v", k, err)
					}
					totalWrites.Add(1)
				}
				if round%2 == 0 {
					k := []byte(fmt.Sprintf("seq-dur-pt-%02d", round))
					v := []byte(fmt.Sprintf("val-dur-pt-%02d", round))
					if err := database.SetSync(k, v); err != nil {
						_ = database.Close()
						t.Fatalf("SetSync(%s): %v", k, err)
					}
					totalWrites.Add(1)
				} else {
					b := database.NewBatch()
					k := []byte(fmt.Sprintf("seq-dur-batch-%02d", round))
					v := []byte(fmt.Sprintf("val-dur-batch-%02d", round))
					if err := b.Set(k, v); err != nil {
						_ = b.Close()
						_ = database.Close()
						t.Fatalf("Batch.Set(%s): %v", k, err)
					}
					wErr := b.WriteSync()
					_ = b.Close()
					if wErr != nil {
						_ = database.Close()
						t.Fatalf("Batch.WriteSync(%s): %v", k, wErr)
					}
					totalWrites.Add(1)
				}
			}
			// Sequential phase has no batch coalescing: allocated LSNs must match
			// totalWrites 1:1 (zero implicit barrier LSNs).
			if gotSeq := database.CommandWALNextLSN() - startNextLSN; gotSeq != totalWrites.Load() {
				_ = database.Close()
				t.Fatalf("sequential phase allocated LSNs=%d want exact %d (no implicit barrier LSNs)", gotSeq, totalWrites.Load())
			}

			// Phase 2: Concurrent relaxed and durable writers under active acceptedPrefix.
			const workers = 4
			const opsPerWorker = 10
			var wg sync.WaitGroup
			errCh := make(chan error, workers)
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func(workerID int) {
					defer wg.Done()
					for i := 0; i < opsPerWorker; i++ {
						k := []byte(fmt.Sprintf("conc-%02d-%02d", workerID, i))
						v := []byte(fmt.Sprintf("conc-val-%02d-%02d", workerID, i))
						if i%2 == 0 {
							if err := database.SetSync(k, v); err != nil {
								errCh <- fmt.Errorf("SetSync(%s): %w", k, err)
								return
							}
						} else {
							if err := database.Set(k, v); err != nil {
								errCh <- fmt.Errorf("Set(%s): %w", k, err)
								return
							}
						}
						totalWrites.Add(1)
					}
				}(w)
			}
			wg.Wait()
			close(errCh)
			for err := range errCh {
				_ = database.Close()
				t.Fatal(err)
			}

			database.commandWALPoolBarrierMu.Lock()
			implicitBarrierCount := len(database.commandWALPoolBarrierLSNs)
			database.commandWALPoolBarrierMu.Unlock()
			if implicitBarrierCount != 0 {
				_ = database.Close()
				t.Fatalf("recorded %d implicit pool barriers under active acceptedPrefix, want 0", implicitBarrierCount)
			}
			gotAllocated := database.CommandWALNextLSN() - startNextLSN
			if gotAllocated == 0 || gotAllocated > totalWrites.Load() {
				_ = database.Close()
				t.Fatalf("allocated LSNs=%d want in (0, %d] (no implicit barrier LSNs)", gotAllocated, totalWrites.Load())
			}
			if err := database.FlushCommandWAL(true); err != nil {
				_ = database.Close()
				t.Fatalf("FlushCommandWAL(true): %v", err)
			}
			if err := database.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			onDiskBarriers, scannedFrames := countWALBarrierFrames(t, WALDirPath(dir))
			if onDiskBarriers != 0 {
				t.Fatalf("found %d CommandKindDurablePrefixBarrier frames on disk under active acceptedPrefix, want 0", onDiskBarriers)
			}
			if scannedFrames != gotAllocated {
				t.Fatalf("scannedFrames=%d want %d", scannedFrames, gotAllocated)
			}

			// Reopen and verify all keys survived cleanly.
			reopened, err := Open(opts)
			if err != nil {
				t.Fatalf("Reopen: %v", err)
			}
			defer func() { _ = reopened.Close() }()
			for w := 0; w < workers; w++ {
				for i := 0; i < opsPerWorker; i++ {
					k := []byte(fmt.Sprintf("conc-%02d-%02d", w, i))
					want := []byte(fmt.Sprintf("conc-val-%02d-%02d", w, i))
					got, err := reopened.Get(k)
					if err != nil || !bytes.Equal(got, want) {
						t.Fatalf("reopened Get(%s)=%q err=%v want %q", k, got, err, want)
					}
				}
			}
		})
	})
}

func TestCommandWALPoolBarrierRegisteredBeforeFsyncAllowsConcurrentRelaxedPublish(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		Dir:                    dir,
		Durability:             DurabilityWALOnRelaxed,
		CommandWAL:             true,
		JournalLanes:           4,
		DisableBackgroundPrune: true,
	}
	database, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = database.Close() }()

	if err := database.Set([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Set(k1): %v", err)
	}

	// Capture a barrier under commandWALRawPublishMu and register its LSN
	// before releasing commandWALRawPublishMu, matching CommandWALCapturedPrefix.Sync.
	var (
		barrierLSN uint64
		barrierCap *commitlog.CapturedSync
		barrierErr error
	)
	func() {
		database.commandWALRawPublishMu.Lock()
		defer database.commandWALRawPublishMu.Unlock()
		barrierLSN, barrierCap, barrierErr = database.commandJournalPool.CaptureContiguousDurableBarrier(1, nil)
		if barrierLSN != 0 {
			database.registerCommandWALPoolBarrierLSN(barrierLSN)
		}
	}()
	if barrierErr != nil || barrierLSN == 0 || barrierCap == nil {
		t.Fatalf("CaptureContiguousDurableBarrier=(%d, %v, %v), want non-zero barrier and capture", barrierLSN, barrierCap, barrierErr)
	}
	defer barrierCap.Release()

	// While barrierCap.Sync() has NOT yet completed, a concurrent relaxed write
	// appends barrierLSN+1 and publishes a root. Because barrierLSN was
	// registered before releasing commandWALRawPublishMu, root publication must
	// absorb barrierLSN without hitting ErrCommandWALAppliedLSNNonContig.
	if err := database.Set([]byte("k2"), []byte("v2")); err != nil {
		t.Fatalf("concurrent Set(k2) while barrier fsync pending: %v", err)
	}
	gotApplied := database.state.Load().AppliedCommandLSN
	if gotApplied <= barrierLSN {
		t.Fatalf("AppliedCommandLSN=%d after k2, want > barrierLSN(%d)", gotApplied, barrierLSN)
	}

	// Prune barriers through the published AppliedCommandLSN, then finish
	// syncing and completing the barrier; CompleteContiguousDurableBarrier
	// must not re-insert the already-pruned barrierLSN into
	// commandWALPoolBarrierLSNs.
	database.pruneCommandWALPoolBarriersThrough(gotApplied)
	if err := barrierCap.Sync(); err != nil {
		t.Fatalf("barrierCap.Sync: %v", err)
	}
	if err := database.commandJournalPool.CompleteContiguousDurableBarrier(barrierLSN, nil); err != nil {
		t.Fatalf("CompleteContiguousDurableBarrier: %v", err)
	}
	database.commandWALPoolBarrierMu.Lock()
	_, stillPresent := database.commandWALPoolBarrierLSNs[barrierLSN]
	database.commandWALPoolBarrierMu.Unlock()
	if stillPresent {
		t.Fatalf("barrierLSN=%d re-inserted into commandWALPoolBarrierLSNs after already pruned by AppliedCommandLSN", barrierLSN)
	}
}
