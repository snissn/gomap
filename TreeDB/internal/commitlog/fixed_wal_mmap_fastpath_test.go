package commitlog

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestFixedWALMmapFastPath_LifecycleAndRecovery(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed WAL creation unsupported on this platform")
	}
	dir := t.TempDir()
	path1 := filepath.Join(dir, CommandSegmentName(0, 1))
	w, err := NewFixedWriterWithCapacity(path1, 256<<10)
	if err != nil {
		t.Fatalf("NewFixedWriterWithCapacity: %v", err)
	}
	if w.fixed == nil {
		_ = w.Close()
		t.Fatalf("expected fixed container")
	}
	if len(w.fixed.mmap) < int(w.fixed.capacity) {
		_ = w.Close()
		t.Fatalf("expected MAP_SHARED writable mmap fast path to be active, got len=%d capacity=%d", len(w.fixed.mmap), w.fixed.capacity)
	}

	baseEnv := fixedWALLifecycleFrame(t, 128)
	baseEnv.DurabilityClass = CommandDurabilityRelaxed
	for lsn := uint64(1); lsn <= 16; lsn++ {
		env := baseEnv
		env.LSN = lsn
		if err := w.AppendCommandV2(env); err != nil {
			_ = w.Close()
			t.Fatalf("AppendCommandV2(%d): %v", lsn, err)
		}
		if err := w.Flush(); err != nil {
			_ = w.Close()
			t.Fatalf("Flush(%d): %v", lsn, err)
		}
	}
	if err := w.Sync(); err != nil {
		_ = w.Close()
		t.Fatalf("Sync: %v", err)
	}
	if got := w.writeSyscalls.Load(); got != 0 {
		_ = w.Close()
		t.Fatalf("expected MAP_SHARED mmap writes to record 0 write syscalls, got %d", got)
	}
	if got := w.writeBytes.Load(); got == 0 {
		_ = w.Close()
		t.Fatalf("expected MAP_SHARED mmap writes to record non-zero write bytes")
	}

	// Rotate to a second fixed segment and assert mmap stays active on the new segment.
	path2 := filepath.Join(dir, CommandSegmentName(0, 2))
	if err := w.RotateTo(path2); err != nil {
		_ = w.Close()
		t.Fatalf("RotateTo: %v", err)
	}
	if w.fixed == nil || len(w.fixed.mmap) < int(w.fixed.capacity) {
		_ = w.Close()
		t.Fatalf("expected writable mmap fast path after RotateTo")
	}
	env17 := baseEnv
	env17.LSN = 17
	if err := w.AppendCommandV2(env17); err != nil {
		_ = w.Close()
		t.Fatalf("AppendCommandV2(17): %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if w.fixed.mmap != nil {
		t.Fatalf("expected fixed WAL mmap to be unmapped on Close")
	}

	// Reopen and validate both segments via loadFixedWAL (mmap read-only path).
	for idx, tc := range []struct {
		path      string
		wantFirst uint64
		wantLast  uint64
		wantCount int
	}{
		{path: path1, wantFirst: 1, wantLast: 16, wantCount: 16},
		{path: path2, wantFirst: 17, wantLast: 17, wantCount: 1},
	} {
		f, err := os.Open(tc.path)
		if err != nil {
			t.Fatalf("Open segment %d: %v", idx+1, err)
		}
		state, _, err := loadFixedWAL(f)
		_ = f.Close()
		if err != nil {
			t.Fatalf("loadFixedWAL segment %d: %v", idx+1, err)
		}
		if state == nil || len(state.validatedFrames) != tc.wantCount {
			t.Fatalf("segment %d validatedFrames=%d, want %d", idx+1, len(state.validatedFrames), tc.wantCount)
		}
		if gotFirst := state.validatedFrames[0].lsn; gotFirst != tc.wantFirst {
			t.Fatalf("segment %d first LSN=%d, want %d", idx+1, gotFirst, tc.wantFirst)
		}
		if gotLast := state.validatedFrames[len(state.validatedFrames)-1].lsn; gotLast != tc.wantLast {
			t.Fatalf("segment %d last LSN=%d, want %d", idx+1, gotLast, tc.wantLast)
		}
	}
}

func TestFixedWALMmapFastPath_JournalRotationAndBulkStreamReturn(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed WAL creation unsupported on this platform")
	}
	dir := t.TempDir()
	j, err := OpenCommandJournal(dir, CommandJournalOptions{
		SegmentTargetBytes:     6 << 20,
		CaptureStableResources: true,
	})
	if err != nil {
		t.Fatalf("OpenCommandJournal: %v", err)
	}
	defer j.Close()

	if probe, probeErr := walFilesystemType(j.writer.f); probeErr == nil && walMemoryFilesystem(probe) {
		t.Skip("TempDir is on a memory filesystem")
	}

	j.mu.Lock()
	initialMmap := j.writer != nil && j.writer.fixed != nil && len(j.writer.fixed.mmap) > 0
	j.mu.Unlock()
	if !initialMmap {
		t.Fatalf("expected initial CommandJournal fixed WAL to use writable mmap fast path")
	}

	// Append large frames (>= fixedWALBulkStreamMinIncoming) until rotation transitions to bulkStream.
	bulkFrame := fixedWALLifecycleFrame(t, 1<<20)
	for i := 0; i < 6; i++ {
		if _, err := j.AppendCommand(bulkFrame); err != nil {
			t.Fatalf("AppendCommand bulk %d: %v", i, err)
		}
		fixedWALDrainRotations(t, j)
	}

	j.mu.Lock()
	inBulkStream := j.writer != nil && j.writer.fixed == nil && j.writer.containerSelection.bulkStream
	j.mu.Unlock()
	if !inBulkStream {
		t.Fatalf("expected bulk frames to transition CommandJournal into bulkStream mode")
	}

	// Anti-regression: 64 consecutive small point writes must rotate back to MAP_SHARED fixedWAL.
	smallVal := bytes.Repeat([]byte("s"), 64)
	for i := 0; i < 70; i++ {
		_, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(
			CommandDurabilityRelaxed, 0, RawKVOpSet, []byte("k1234567"), smallVal, uint64(i+1), true, false, nil,
			func(_ uint64, rotations []*CommandJournalStableRotation) error {
				for _, r := range rotations {
					r.Release()
				}
				return nil
			},
		)
		if err != nil {
			t.Fatalf("AppendRawKVPointCommandV2ObservedAndFlush(%d): %v", i, err)
		}
	}

	j.mu.Lock()
	returnedToFixedMmap := j.writer != nil && j.writer.fixed != nil && len(j.writer.fixed.mmap) > 0
	j.mu.Unlock()
	if !returnedToFixedMmap {
		t.Fatalf("expected 64+ consecutive point writes on bulkStream to rotate back to MAP_SHARED fixedWAL")
	}
}

func TestLoadFixedWALMapped_DetectsCorruptReserveTail(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed WAL creation unsupported on this platform")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, CommandSegmentName(0, 1))
	w, err := NewFixedWriterWithCapacity(path, 256<<10)
	if err != nil {
		t.Fatalf("NewFixedWriterWithCapacity: %v", err)
	}
	env := fixedWALLifecycleFrame(t, 64)
	env.LSN = 1
	env.DurabilityClass = CommandDurabilityRelaxed
	if err := w.AppendCommandV2(env); err != nil {
		_ = w.Close()
		t.Fatalf("AppendCommandV2: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Corrupt a byte in the zeroed reserve tail; loadFixedWALMapped must fail closed with ErrCorrupt.
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if _, err := f.WriteAt([]byte{0x42}, info.Size()-17); err != nil {
		t.Fatalf("WriteAt tail corruption: %v", err)
	}
	if _, _, err := loadFixedWAL(f); err == nil {
		t.Fatalf("expected loadFixedWALMapped to reject non-zero byte in reserve tail")
	}
}
