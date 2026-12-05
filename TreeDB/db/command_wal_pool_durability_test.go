package db

import (
	"bytes"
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

func snapshotCrashDirForPoolTest(t *testing.T, srcDir, dstDir string) {
	t.Helper()
	copyDirExceptLockForTest(t, srcDir, dstDir)
	_ = os.Remove(filepath.Join(WALDirPath(dstDir), "command-wal-journal-owner.lock"))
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
	// Flip a byte inside the payload just before the end witness (skipping any
	// zero alignment padding) and zero the 96-byte footer.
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

		// Commit a durable prefix across all 4 lanes.
		const prefixKeys = 12
		for i := 0; i < prefixKeys; i++ {
			k := []byte(fmt.Sprintf("prefix-%04d", i))
			v := []byte(fmt.Sprintf("prefix-val-%04d", i))
			if err := database.SetSync(k, v); err != nil {
				_ = database.Close()
				t.Fatalf("SetSync(%s): %v", k, err)
			}
		}
		durableHorizon := database.commandWALDurableLSN.Load()

		// Append an unsynced relaxed suffix across all 4 lanes (leaving unsynced
		// relaxed frames on retired lanes 1..3).
		const suffixKeys = 8
		for i := 0; i < suffixKeys; i++ {
			k := []byte(fmt.Sprintf("suffix-%04d", i))
			v := []byte(fmt.Sprintf("suffix-val-%04d-%s", i, strings.Repeat("r", 256)))
			if err := database.Set(k, v); err != nil {
				_ = database.Close()
				t.Fatalf("Set(%s): %v", k, err)
			}
		}
		if err := database.FlushCommandWAL(false); err != nil {
			_ = database.Close()
			t.Fatalf("FlushCommandWAL(false): %v", err)
		}
		lanePaths := database.commandJournalPool.ActivePaths()
		if len(lanePaths) != 4 {
			_ = database.Close()
			t.Fatalf("len(lanePaths)=%d want 4", len(lanePaths))
		}

		// Snapshot the live directory BEFORE Close() to simulate a crash before
		// any clean-close checkpoint or relaxed-suffix fsync.
		crashDir := t.TempDir()
		snapshotCrashDirForPoolTest(t, dir, crashDir)
		if err := database.Close(); err != nil {
			t.Fatalf("Close(4 lanes): %v", err)
		}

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

		// At least the torn relaxed suffix key (and any suffix keys >= tornLSN)
		// must have been cleanly dropped.
		droppedCount := 0
		for i := 0; i < suffixKeys; i++ {
			k := []byte(fmt.Sprintf("suffix-%04d", i))
			got, err := reopened.Get(k)
			if err != nil {
				_ = reopened.Close()
				t.Fatalf("Get(%s): %v", k, err)
			}
			if got == nil {
				droppedCount++
			}
		}
		if droppedCount == 0 {
			_ = reopened.Close()
			t.Fatalf("expected torn unsynced relaxed suffix keys to be dropped on 4->1 recovery")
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
		for i := 0; i < 8; i++ {
			if err := database.SetSync([]byte(fmt.Sprintf("p-%02d", i)), []byte(fmt.Sprintf("pv-%02d", i))); err != nil {
				_ = database.Close()
				t.Fatalf("SetSync prefix %d: %v", i, err)
			}
		}
		for i := 0; i < 8; i++ {
			if err := database.Set([]byte(fmt.Sprintf("s-%02d", i)), []byte(fmt.Sprintf("sv-%02d", i))); err != nil {
				_ = database.Close()
				t.Fatalf("Set suffix %d: %v", i, err)
			}
		}
		if err := database.FlushCommandWAL(false); err != nil {
			_ = database.Close()
			t.Fatalf("FlushCommandWAL(false): %v", err)
		}
		crashDir := t.TempDir()
		snapshotCrashDirForPoolTest(t, dir, crashDir)
		if err := database.Close(); err != nil {
			t.Fatalf("Close(4 lanes): %v", err)
		}

		// Reopen crash image with 1 lane: retired lanes 1..3 hold complete unsynced
		// relaxed suffix frames that the pool must track via retained handles and
		// sync before sealing a new durable write.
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
		if err := reopened.SetSync([]byte("after-4-to-1"), []byte("durable")); err != nil {
			_ = reopened.Close()
			t.Fatalf("SetSync after 4->1: %v", err)
		}
		if got, app := reopened.commandJournalPool.DurableFrontier(), reopened.commandJournalPool.AppendedLSN(); got < app {
			_ = reopened.Close()
			t.Fatalf("DurableFrontier=%d < AppendedLSN=%d after SetSync", got, app)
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

		// Replace lane 0 active segment with a stream segment whose complete
		// prefix is <= appliedLSN and whose torn terminal tail has tailLSN == appliedLSN
		// (covered by the checkpointed root).
		completeEnd := writeStreamSegmentWithTornTail(t, lane0Path, appliedLSN-1, appliedLSN, commitlog.CommandDurabilityRelaxed)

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

		// Write an uncovered torn durable tail at InitialLSN+1.
		writeStreamSegmentWithTornTail(t, lane0Path, appliedLSN, appliedLSN+1, commitlog.CommandDurabilityDurable)
		tornImage, err := os.ReadFile(lane0Path)
		if err != nil {
			t.Fatalf("ReadFile torn: %v", err)
		}

		opts8 := opts1
		opts8.JournalLanes = 8
		if reopened, err := Open(opts8); err == nil {
			_ = reopened.Close()
			t.Fatalf("Open(1->8 uncovered torn durable tail at InitialLSN+1) unexpectedly succeeded")
		}
		afterImage, err := os.ReadFile(lane0Path)
		if err != nil || !bytes.Equal(afterImage, tornImage) {
			t.Fatalf("failed-closed 1->8 reopen mutated torn lane 0 segment (err=%v)", err)
		}
	})
}

func TestDBMultiLaneCommandWAL_ConcurrentFlushAndCloseRace(t *testing.T) {
	runDBTestWithTimeout(t, 45*time.Second, func() {
		for iter := 0; iter < 10; iter++ {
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
			// 4 concurrent FlushCommandWAL(true) callers
			for g := 0; g < 4; g++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					for j := 0; j < 8; j++ {
						_ = database.FlushCommandWAL(true)
					}
				}()
			}
			// 1 concurrent FlushCommandWAL(false) caller
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for j := 0; j < 8; j++ {
					_ = database.FlushCommandWAL(false)
				}
			}()
			// 2 concurrent Close() callers to verify no panic/double-close
			for g := 0; g < 2; g++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					_ = database.Close()
				}()
			}
			close(start)
			wg.Wait()
		}
	})
}

func TestDBMultiLaneCommandWAL_RequireNoImplicitBarrierUnderAcceptedPrefix(t *testing.T) {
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

		// Activate acceptedPrefix via BindPrivateCOWOwner so DB-level multi-lane
		// writes enforce RequireNoImplicitBarrier=true.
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

		// Verify zero implicit barriers were recorded and LSN allocation never
		// exceeds totalWrites (concurrent writes may coalesce into shared
		// frames, but zero extra barrier LSNs may be allocated).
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

		// Scan every WAL segment on disk and verify zero CommandKindDurablePrefixBarrier
		// frames were emitted.
		walDir := WALDirPath(dir)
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
		var scannedFrames uint64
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
					_ = r.Close()
					t.Fatalf("unexpected CommandKindDurablePrefixBarrier frame (lsn=%d) in %s under active acceptedPrefix", env.LSN, name)
				}
				scannedFrames++
			}
			_ = r.Close()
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
}
