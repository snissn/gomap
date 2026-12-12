package commitlog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/cpu"

	"github.com/snissn/gomap/TreeDB/internal/crc"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
)

func TestLoadFixedWALMapped_ParityAndCorruptionChecks(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed WAL creation unsupported on this platform")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, CommandSegmentName(0, 1))
	w, err := NewFixedWriterWithCapacity(path, 256<<10)
	if err != nil {
		t.Fatalf("NewFixedWriterWithCapacity: %v", err)
	}
	smallEnv := fixedWALLifecycleFrame(t, 128)
	smallEnv.DurabilityClass = CommandDurabilityRelaxed
	largeEnv := fixedWALLifecycleFrame(t, 4096)
	largeEnv.DurabilityClass = CommandDurabilityRelaxed

	for lsn := uint64(1); lsn <= 8; lsn++ {
		env := smallEnv
		if lsn%2 == 0 {
			env = largeEnv
		}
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
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	mapped, err := mapFixedWALReadOnly(f, info.Size())
	if err != nil {
		t.Fatalf("mapFixedWALReadOnly: %v", err)
	}
	if len(mapped) < int(info.Size()) {
		t.Fatalf("expected read-only mmap to activate on Unix fixed WAL, got len=%d size=%d", len(mapped), info.Size())
	}
	unmapFixedWAL(mapped)

	state, _, err := loadFixedWAL(f)
	if err != nil {
		t.Fatalf("loadFixedWAL: %v", err)
	}
	if state == nil || len(state.validatedFrames) != 8 {
		t.Fatalf("validatedFrames=%d, want 8", len(state.validatedFrames))
	}
	if state.validatedFrames[0].lsn != 1 || state.validatedFrames[7].lsn != 8 {
		t.Fatalf("unexpected LSN bounds: first=%d last=%d", state.validatedFrames[0].lsn, state.validatedFrames[7].lsn)
	}

	// Corrupt a byte past the all-zero probe in the reserve tail; must fail closed.
	rw, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	defer rw.Close()
	if _, err := rw.WriteAt([]byte{0x42}, info.Size()-17); err != nil {
		t.Fatalf("WriteAt tail corruption: %v", err)
	}
	if _, _, err := loadFixedWAL(rw); err == nil {
		t.Fatalf("expected loadFixedWALMapped to reject non-zero byte in reserve tail")
	}
}

func TestFixedWALAtomicMmapRelaxed_LifecycleAndZeroSyscalls(t *testing.T) {
	if !FixedWALCreationSupported() || !fixedWALWritableMmapArchSupported() {
		t.Skip("fixed WAL writable mmap unsupported on this platform")
	}
	dir := t.TempDir()
	path1 := filepath.Join(dir, CommandSegmentName(0, 1))
	w, err := NewFixedWriterWithCapacity(path1, 256<<10)
	if err != nil {
		t.Fatalf("NewFixedWriterWithCapacity: %v", err)
	}
	if w.fixed == nil || len(w.fixed.mmap) < int(w.fixed.capacity) {
		_ = w.Close()
		t.Fatalf("expected MAP_SHARED writable mmap fast path to be active")
	}

	// Relaxed writes use MAP_SHARED with 0 write syscalls and non-zero byte accounting.
	relaxedEnv := fixedWALLifecycleFrame(t, 128)
	relaxedEnv.DurabilityClass = CommandDurabilityRelaxed
	for lsn := uint64(1); lsn <= 4; lsn++ {
		env := relaxedEnv
		env.LSN = lsn
		if err := w.AppendCommandV2(env); err != nil {
			_ = w.Close()
			t.Fatalf("AppendCommandV2 relaxed(%d): %v", lsn, err)
		}
		if err := w.Flush(); err != nil {
			_ = w.Close()
			t.Fatalf("Flush relaxed(%d): %v", lsn, err)
		}
	}
	if got := w.writeSyscalls.Load(); got != 0 {
		_ = w.Close()
		t.Fatalf("relaxed MAP_SHARED writes recorded %d write syscalls, want 0", got)
	}
	if got := w.writeBytes.Load(); got == 0 {
		_ = w.Close()
		t.Fatalf("relaxed MAP_SHARED writes recorded 0 write bytes")
	}

	// Durable write on the same segment still uses pwrite (1 syscall) and advances relaxedFrontier.
	durableEnv := fixedWALLifecycleFrame(t, 128)
	durableEnv.DurabilityClass = CommandDurabilityDurable
	durableEnv.LSN = 5
	if err := w.AppendCommandV2(durableEnv); err != nil {
		_ = w.Close()
		t.Fatalf("AppendCommandV2 durable: %v", err)
	}
	if err := w.Flush(); err != nil {
		_ = w.Close()
		t.Fatalf("Flush durable: %v", err)
	}
	if err := w.Sync(); err != nil {
		_ = w.Close()
		t.Fatalf("Sync durable: %v", err)
	}
	if got := w.writeSyscalls.Load(); got != 1 {
		_ = w.Close()
		t.Fatalf("durable write recorded %d write syscalls, want 1", got)
	}

	// RotateTo keeps writable mmap active; Close unmaps cleanly.
	path2 := filepath.Join(dir, CommandSegmentName(0, 2))
	if err := w.RotateTo(path2); err != nil {
		_ = w.Close()
		t.Fatalf("RotateTo: %v", err)
	}
	if w.fixed == nil || len(w.fixed.mmap) < int(w.fixed.capacity) {
		_ = w.Close()
		t.Fatalf("expected writable mmap fast path after RotateTo")
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if w.fixed.mmap != nil {
		t.Fatalf("expected fixed WAL mmap to be unmapped on Close")
	}

	f, err := os.Open(path1)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()
	state, _, err := loadFixedWAL(f)
	if err != nil {
		t.Fatalf("loadFixedWAL: %v", err)
	}
	if len(state.validatedFrames) != 5 || state.validatedFrames[4].lsn != 5 {
		t.Fatalf("recovered %d frames (last=%d), want 5 (last=5)", len(state.validatedFrames), state.lastLSN)
	}
}

func TestFixedWALAtomicMmapRelaxed_SIGKILLTornTailRecoveryAndFailClosed(t *testing.T) {
	if !FixedWALCreationSupported() || !fixedWALWritableMmapArchSupported() {
		t.Skip("fixed WAL writable mmap unsupported on this platform")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, CommandSegmentName(0, 1))
	w, err := NewFixedWriterWithCapacity(path, 256<<10)
	if err != nil {
		t.Fatalf("NewFixedWriterWithCapacity: %v", err)
	}

	// Write durable LSN 1 + relaxed LSN 2 (both acknowledged).
	durEnv := fixedWALLifecycleFrame(t, 128)
	durEnv.DurabilityClass = CommandDurabilityDurable
	durEnv.LSN = 1
	if err := w.AppendCommandV2(durEnv); err != nil {
		_ = w.Close()
		t.Fatalf("AppendCommandV2(1): %v", err)
	}
	if err := w.Flush(); err != nil {
		_ = w.Close()
		t.Fatalf("Flush(1): %v", err)
	}
	if err := w.Sync(); err != nil {
		_ = w.Close()
		t.Fatalf("Sync(1): %v", err)
	}

	relEnv := fixedWALLifecycleFrame(t, 128)
	relEnv.DurabilityClass = CommandDurabilityRelaxed
	relEnv.LSN = 2
	if err := w.AppendCommandV2(relEnv); err != nil {
		_ = w.Close()
		t.Fatalf("AppendCommandV2(2): %v", err)
	}
	if err := w.Flush(); err != nil {
		_ = w.Close()
		t.Fatalf("Flush(2): %v", err)
	}
	frontier := w.fixed.physical
	logical := w.fixed.logical
	identity := w.fixed.identity
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	baseImage, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	// Build a valid witness header for a 3rd unacknowledged extent at `frontier`
	// (simulating SIGKILL after header CRC is written but before frame bytes).
	var validHeaderOnly [fixedWALWitnessSize]byte
	copy(validHeaderOnly[:], fixedWALExtentMagic[:])
	copy(validHeaderOnly[8:24], identity[:])
	binary.LittleEndian.PutUint64(validHeaderOnly[24:32], uint64(frontier))
	binary.LittleEndian.PutUint64(validHeaderOnly[32:40], uint64(logical))
	binary.LittleEndian.PutUint64(validHeaderOnly[40:48], 200)
	binary.LittleEndian.PutUint64(validHeaderOnly[48:56], uint64(fixedWALAlign(frontier+fixedWALWitnessSize+200)+fixedWALWitnessSize))
	binary.LittleEndian.PutUint64(validHeaderOnly[56:64], 3)
	binary.LittleEndian.PutUint64(validHeaderOnly[64:72], 3)
	binary.LittleEndian.PutUint32(validHeaderOnly[72:76], 0xdeadbeef)
	binary.LittleEndian.PutUint32(validHeaderOnly[92:96], crc.Checksum(validHeaderOnly[:92]))

	cases := []struct {
		name   string
		mutate func(img []byte)
	}{
		{
			name: "sigkill_after_magic_only",
			mutate: func(img []byte) {
				copy(img[frontier:], fixedWALExtentMagic[:])
			},
		},
		{
			name: "sigkill_after_partial_header_zero_crc",
			mutate: func(img []byte) {
				copy(img[frontier:frontier+48], validHeaderOnly[:48])
			},
		},
		{
			name: "sigkill_after_valid_header_zero_frame",
			mutate: func(img []byte) {
				copy(img[frontier:frontier+fixedWALWitnessSize], validHeaderOnly[:])
			},
		},
		{
			name: "sigkill_after_header_and_partial_frame_zero_footer",
			mutate: func(img []byte) {
				copy(img[frontier:frontier+fixedWALWitnessSize], validHeaderOnly[:])
				copy(img[frontier+fixedWALWitnessSize:], []byte{0x11, 0x22, 0x33, 0x44})
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			img := append([]byte(nil), baseImage...)
			tc.mutate(img)
			p := filepath.Join(t.TempDir(), CommandSegmentName(0, 1))
			if err := os.WriteFile(p, img, 0o600); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			f, err := os.Open(p)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer f.Close()
			state, _, err := loadFixedWAL(f)
			if err != nil {
				t.Fatalf("expected clean recovery of acknowledged extents before uncommitted torn tail, got err=%v", err)
			}
			if len(state.validatedFrames) != 2 || state.validatedFrames[0].lsn != 1 || state.validatedFrames[1].lsn != 2 {
				t.Fatalf("recovered %d frames (last=%d), want 2 frames (LSN 1..2)", len(state.validatedFrames), state.lastLSN)
			}
		})
	}

	// Corruption INSIDE [4096 : relaxedFrontier] must still fail closed with ErrCorrupt.
	corruptAck := append([]byte(nil), baseImage...)
	corruptAck[fixedWALHeaderSize+fixedWALWitnessSize+segmentHeaderSize+16] ^= 0xff
	pCorrupt := filepath.Join(t.TempDir(), CommandSegmentName(0, 1))
	if err := os.WriteFile(pCorrupt, corruptAck, 0o600); err != nil {
		t.Fatalf("WriteFile corrupt: %v", err)
	}
	fc, err := os.Open(pCorrupt)
	if err != nil {
		t.Fatalf("Open corrupt: %v", err)
	}
	defer fc.Close()
	if _, _, err := loadFixedWAL(fc); err == nil {
		t.Fatalf("expected corruption inside acknowledged relaxedFrontier to fail closed")
	}
}

func TestFixedWALAtomicMmapRelaxed_BulkStreamReturnsToFixedOnPointBurst(t *testing.T) {
	if !FixedWALCreationSupported() || !fixedWALWritableMmapArchSupported() {
		t.Skip("fixed WAL writable mmap unsupported on this platform")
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

	bulkFrame := fixedWALLifecycleFrame(t, 1<<20)
	bulkFrame.Version = CommandFrameVersionV2
	bulkFrame.DurabilityClass = CommandDurabilityRelaxed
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

	smallVal := bytes.Repeat([]byte("s"), 64)
	for i := 0; i < 70; i++ {
		_, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(
			CommandDurabilityRelaxed, 0, RawKVOpSet, []byte("arbitrary-key-length-12345"), smallVal, uint64(i+1), true, false, nil,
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

// TestFixedWALAtomicMmapRelaxedRepairsDiscardedTailBeforeResume verifies that
// after an interrupted relaxed MAP_SHARED write leaves partial non-zero bytes
// beyond relaxedFrontier (including a zero-heavy payload followed by non-zero
// suffix bytes, or an all-zero probe with non-zero tail bytes), both
// NewWriterWithOptions and TruncateLogicalFile(offset == state.logical) clear
// the discarded tail before allowing smaller subsequent appends, and both the
// mmap and buffered loaders reopen cleanly without "occupied bytes after gap".
func TestFixedWALAtomicMmapRelaxedRepairsDiscardedTailBeforeResume(t *testing.T) {
	if !FixedWALCreationSupported() || !fixedWALWritableMmapArchSupported() {
		t.Skip("fixed WAL writable mmap unsupported on this platform")
	}

	injectDirtyTail := func(t *testing.T, zeroProbe bool) (string, int64, int64) {
		t.Helper()
		dir := t.TempDir()
		path := filepath.Join(dir, "commit-l0-000001.log")
		w, err := NewFixedWriterWithCapacity(path, 256<<10)
		if err != nil {
			t.Fatalf("NewFixedWriterWithCapacity: %v", err)
		}
		if w.fixed == nil || len(w.fixed.mmap) == 0 {
			_ = w.Close()
			t.Fatalf("expected fixed WAL writable mmap to be active")
		}
		env1 := fixedWALLifecycleFrame(t, 64)
		env1.DurabilityClass = CommandDurabilityRelaxed
		env1.LSN = 1
		if err := w.AppendCommandV2(env1); err != nil {
			_ = w.Close()
			t.Fatalf("AppendCommandV2(1): %v", err)
		}
		if err := w.Flush(); err != nil {
			_ = w.Close()
			t.Fatalf("Flush(1): %v", err)
		}
		frontier := w.fixed.physical
		logical := w.fixed.logical
		identity := w.fixed.identity
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			t.Fatalf("OpenFile: %v", err)
		}
		if !zeroProbe {
			// Write a valid extent header for a large (4096-byte) interrupted
			// extent whose payload starts with zeros and has non-zero bytes
			// further into the reserve.
			const largeLen = 4096
			end := fixedWALAlign(frontier+fixedWALWitnessSize+largeLen) + fixedWALWitnessSize
			var hdr [fixedWALWitnessSize]byte
			copy(hdr[:], fixedWALExtentMagic[:])
			copy(hdr[8:24], identity[:])
			binary.LittleEndian.PutUint64(hdr[24:32], uint64(frontier))
			binary.LittleEndian.PutUint64(hdr[32:40], uint64(logical))
			binary.LittleEndian.PutUint64(hdr[40:48], uint64(largeLen))
			binary.LittleEndian.PutUint64(hdr[48:56], uint64(end))
			binary.LittleEndian.PutUint64(hdr[56:64], 2)
			binary.LittleEndian.PutUint64(hdr[64:72], 2)
			binary.LittleEndian.PutUint32(hdr[72:76], 0xdeadbeef)
			binary.LittleEndian.PutUint32(hdr[92:96], crc.Checksum(hdr[:92]))
			if _, err := f.WriteAt(hdr[:], frontier); err != nil {
				_ = f.Close()
				t.Fatalf("WriteAt header: %v", err)
			}
		}
		// Leave zeros in [frontier+96 : frontier+2048] and non-zero bytes at
		// frontier+2048 so a smaller subsequent append would otherwise leave a
		// zero gap before the stale non-zero bytes.
		if _, err := f.WriteAt([]byte("stale-tail-bytes"), frontier+2048); err != nil {
			_ = f.Close()
			t.Fatalf("WriteAt stale tail: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close dirty file: %v", err)
		}
		return path, frontier, logical
	}

	for _, tc := range []struct {
		name      string
		zeroProbe bool
		useTrunc  bool
	}{
		{name: "resume_writer_valid_header_zero_heavy_tail", zeroProbe: false, useTrunc: false},
		{name: "truncate_logical_valid_header_zero_heavy_tail", zeroProbe: false, useTrunc: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path, frontier, logical := injectDirtyTail(t, tc.zeroProbe)

			// Verify both mmap and buffered loaders flag dirtyRelaxedTail.
			for _, buffered := range []bool{false, true} {
				var restore func()
				if buffered {
					restore = durabilitycut.Install(func(durabilitycut.Event) error { return nil })
				}
				f, err := os.Open(path)
				if err != nil {
					if restore != nil {
						restore()
					}
					t.Fatalf("Open(buffered=%v): %v", buffered, err)
				}
				st, _, err := loadFixedWAL(f)
				_ = f.Close()
				if restore != nil {
					restore()
				}
				if err != nil {
					t.Fatalf("loadFixedWAL(buffered=%v): %v", buffered, err)
				}
				if st == nil || st.physical != frontier || st.logical != logical || !st.dirtyRelaxedTail {
					t.Fatalf("loadFixedWAL(buffered=%v) got state=%+v want physical=%d logical=%d dirtyRelaxedTail=true", buffered, st, frontier, logical)
				}
			}

			if tc.useTrunc {
				f, err := os.OpenFile(path, os.O_RDWR, 0)
				if err != nil {
					t.Fatalf("OpenFile for truncate: %v", err)
				}
				if err := TruncateLogicalFile(&f, logical); err != nil {
					_ = f.Close()
					t.Fatalf("TruncateLogicalFile(%d): %v", logical, err)
				}
				st, _, err := loadFixedWAL(f)
				_ = f.Close()
				if err != nil {
					t.Fatalf("loadFixedWAL after TruncateLogicalFile: %v", err)
				}
				if st == nil || st.dirtyRelaxedTail {
					t.Fatalf("expected TruncateLogicalFile to clear dirtyRelaxedTail, got %+v", st)
				}
			}

			// Resume writing with a smaller subsequent frame, sync, and reopen
			// via both mmap and buffered loaders.
			w, err := NewWriterWithOptions(path, Options{})
			if err != nil {
				t.Fatalf("resume NewWriterWithOptions: %v", err)
			}
			env2 := fixedWALLifecycleFrame(t, 32)
			env2.DurabilityClass = CommandDurabilityDurable
			env2.LSN = 2
			if err := w.AppendCommandV2(env2); err != nil {
				_ = w.Close()
				t.Fatalf("AppendCommandV2(2): %v", err)
			}
			if err := w.Sync(); err != nil {
				_ = w.Close()
				t.Fatalf("Sync(2): %v", err)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("Close resumed writer: %v", err)
			}

			for _, buffered := range []bool{false, true} {
				var restore func()
				if buffered {
					restore = durabilitycut.Install(func(durabilitycut.Event) error { return nil })
				}
				frames, err := ScanCommandFramesV2(path, Options{})
				if restore != nil {
					restore()
				}
				if err != nil {
					t.Fatalf("ScanCommandFramesV2 after resume(buffered=%v): %v", buffered, err)
				}
				if len(frames) != 2 || frames[0].LSN != 1 || frames[1].LSN != 2 || !bytes.Equal(frames[1].Payload, env2.Payload) {
					t.Fatalf("unexpected frames after resume(buffered=%v): %+v", buffered, frames)
				}
			}
		})
	}
}

// TestFixedWALAtomicMmapRelaxedReconcilesStaleFrontierBeforeAppend verifies
// that when a process stops after writing a complete extent footer but before
// publishing the updated relaxedFrontier (leaving state.physical >
// state.relaxedFrontier > 0), a resumed writer reconciles relaxedFrontier to
// state.physical before starting the next mmap append so a subsequent crash
// during that append still recovers cleanly.
func TestFixedWALAtomicMmapRelaxedReconcilesStaleFrontierBeforeAppend(t *testing.T) {
	if !FixedWALCreationSupported() || !fixedWALWritableMmapArchSupported() {
		t.Skip("fixed WAL writable mmap unsupported on this platform")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "commit-l0-000001.log")
	w, err := NewFixedWriterWithCapacity(path, 256<<10)
	if err != nil {
		t.Fatalf("NewFixedWriterWithCapacity: %v", err)
	}
	if w.fixed == nil || len(w.fixed.mmap) == 0 {
		_ = w.Close()
		t.Fatalf("expected fixed WAL writable mmap to be active")
	}
	for lsn := uint64(1); lsn <= 2; lsn++ {
		env := fixedWALLifecycleFrame(t, 64)
		env.DurabilityClass = CommandDurabilityRelaxed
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
	// Restore the header relaxedFrontier back to the end of frame 1 (non-zero
	// but stale compared to frame 2's end) to simulate a crash right before
	// storeFixedWALRelaxedFrontier for frame 2.
	frame1End := int64(0)
	if f, err := os.Open(path); err == nil {
		st, _, loadErr := loadFixedWAL(f)
		_ = f.Close()
		if loadErr != nil || st == nil || len(st.extents) < 2 {
			_ = w.Close()
			t.Fatalf("loadFixedWAL extents: err=%v st=%+v", loadErr, st)
		}
		frame1End = st.extents[0].end
	} else {
		_ = w.Close()
		t.Fatalf("Open: %v", err)
	}
	frame2End := w.fixed.physical
	if frame1End <= fixedWALHeaderSize || frame2End <= frame1End {
		_ = w.Close()
		t.Fatalf("unexpected extent boundaries: frame1End=%d frame2End=%d", frame1End, frame2End)
	}
	storeFixedWALRelaxedFrontier(w.fixed.mmap, frame1End)
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen writer: NewWriterWithOptions must reconcile the stale nonzero
	// relaxedFrontier from frame1End to frame2End immediately before any new
	// append so an interrupted third header at frame2End recovers cleanly.
	w, err = NewWriterWithOptions(path, Options{})
	if err != nil {
		t.Fatalf("reopen NewWriterWithOptions: %v", err)
	}
	if w.fixed.relaxedFrontier != frame2End {
		_ = w.Close()
		t.Fatalf("reconciled relaxedFrontier=%d want frame2End=%d before next append", w.fixed.relaxedFrontier, frame2End)
	}
	// Simulate an interrupted partial 3rd header at frame2End right after
	// reconciliation (without completing frame 3): reopen must recover frames 1+2.
	if err := w.Close(); err != nil {
		t.Fatalf("Close after reconciliation: %v", err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	if _, err := f.WriteAt([]byte("PARTIAL-HDR"), frame2End); err != nil {
		_ = f.Close()
		t.Fatalf("WriteAt partial header at frame2End: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close torn file: %v", err)
	}
	frames, err := ScanCommandFramesV2(path, Options{})
	if err != nil {
		t.Fatalf("ScanCommandFramesV2 after reconciled frontier + torn 3rd header: %v", err)
	}
	if len(frames) != 2 || frames[0].LSN != 1 || frames[1].LSN != 2 {
		t.Fatalf("unexpected frames: %+v", frames)
	}
}

// TestFixedWALDirectMmapPointEncode_ZeroPendingAndParity verifies that relaxed
// point Set/Delete commands encode directly into MAP_SHARED fixed-WAL extents
// without allocating w.fixed.pending, while producing identical decodable V2
// frames and keeping durable point writes on the pwrite path.
func TestFixedWALDirectMmapPointEncode_ZeroPendingAndParity(t *testing.T) {
	if !FixedWALCreationSupported() || !fixedWALWritableMmapArchSupported() {
		t.Skip("fixed WAL writable mmap unsupported on this platform")
	}
	dir := t.TempDir()
	j, err := openFixedTestCommandJournal(dir, CommandJournalOptions{})
	if err != nil {
		t.Fatalf("openFixedTestCommandJournal: %v", err)
	}
	defer j.Close()

	j.mu.Lock()
	hasMmap := j.writer != nil && j.writer.fixed != nil && len(j.writer.fixed.mmap) > 0
	j.mu.Unlock()
	if !hasMmap {
		t.Fatalf("expected writable MAP_SHARED fixedWAL to be active")
	}

	key1 := []byte("arbitrary-general-key-alpha-12345")
	val1 := bytes.Repeat([]byte("a"), 193)
	key2 := []byte("arbitrary-general-key-beta-67890")

	beforeStats := j.WriterDurabilityStats()
	lsn1, flushed1, err := j.AppendRawKVPointCommandV2ObservedAndFlush(CommandDurabilityRelaxed, 0, RawKVOpSet, key1, val1, 101, true, false, nil, nil)
	if err != nil || !flushed1 || lsn1 != 1 {
		t.Fatalf("relaxed Set: lsn=%d flushed=%v err=%v", lsn1, flushed1, err)
	}
	lsn2, flushed2, err := j.AppendRawKVPointCommandV2ObservedAndFlush(CommandDurabilityRelaxed, 0, RawKVOpDelete, key2, nil, 102, true, false, nil, nil)
	if err != nil || !flushed2 || lsn2 != 2 {
		t.Fatalf("relaxed Delete: lsn=%d flushed=%v err=%v", lsn2, flushed2, err)
	}

	j.mu.Lock()
	pendingCap := cap(j.writer.fixed.pending)
	pendingLen := len(j.writer.fixed.pending)
	frontier := j.writer.fixed.relaxedFrontier
	physical := j.writer.fixed.physical
	j.mu.Unlock()
	if pendingCap != 0 || pendingLen != 0 {
		t.Fatalf("direct mmap point encode should not allocate w.fixed.pending: len=%d cap=%d", pendingLen, pendingCap)
	}
	if frontier != physical || frontier <= fixedWALHeaderSize {
		t.Fatalf("relaxedFrontier=%d physical=%d want equal > %d", frontier, physical, fixedWALHeaderSize)
	}
	afterRelaxed := j.WriterDurabilityStats()
	if afterRelaxed.WriteSyscalls != beforeStats.WriteSyscalls {
		t.Fatalf("relaxed direct mmap write syscalls delta=%d, want 0", afterRelaxed.WriteSyscalls-beforeStats.WriteSyscalls)
	}
	if afterRelaxed.WriteBytes <= beforeStats.WriteBytes {
		t.Fatalf("expected positive write bytes accounting: before=%d after=%d", beforeStats.WriteBytes, afterRelaxed.WriteBytes)
	}

	// Durable point write must still use pwrite (1 syscall).
	lsn3, flushed3, err := j.AppendRawKVPointCommandV2ObservedAndFlush(CommandDurabilityDurable, 0, RawKVOpSet, []byte("durable-point-key"), []byte("durable-val"), 103, true, true, nil, nil)
	if err != nil || !flushed3 || lsn3 != 3 {
		t.Fatalf("durable Set: lsn=%d flushed=%v err=%v", lsn3, flushed3, err)
	}
	afterDurable := j.WriterDurabilityStats()
	if got := afterDurable.WriteSyscalls - afterRelaxed.WriteSyscalls; got != 1 {
		t.Fatalf("durable point write syscalls delta=%d, want 1", got)
	}

	path := j.Path()
	if err := j.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	frames, err := ScanCommandFramesV2(path, Options{})
	if err != nil {
		t.Fatalf("ScanCommandFramesV2: %v", err)
	}
	if len(frames) != 3 {
		t.Fatalf("frame count=%d, want 3", len(frames))
	}
	ops1, err := DecodeRawKVBatchPayload(frames[0].Payload)
	if err != nil || len(ops1) != 1 || ops1[0].Op != RawKVOpSet || !bytes.Equal(ops1[0].Key, key1) || !bytes.Equal(ops1[0].Value, val1) || ops1[0].Revision != 101 {
		t.Fatalf("decoded frame 1=%+v err=%v", ops1, err)
	}
	ops2, err := DecodeRawKVBatchPayload(frames[1].Payload)
	if err != nil || len(ops2) != 1 || ops2[0].Op != RawKVOpDelete || !bytes.Equal(ops2[0].Key, key2) || ops2[0].Revision != 102 {
		t.Fatalf("decoded frame 2=%+v err=%v", ops2, err)
	}
	ops3, err := DecodeRawKVBatchPayload(frames[2].Payload)
	if err != nil || len(ops3) != 1 || ops3[0].Op != RawKVOpSet || string(ops3[0].Key) != "durable-point-key" || string(ops3[0].Value) != "durable-val" || ops3[0].Revision != 103 {
		t.Fatalf("decoded frame 3=%+v err=%v", ops3, err)
	}

	// Simulate a crash mid-direct-encode: witness prefix + frame bytes written
	// at pos == relaxedFrontier, before extentCRC / headerCRC / footer / frontier
	// are completed. Both mmap and buffered loaders must discard the tail cleanly.
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	st, _, err := loadFixedWAL(f)
	if err != nil || st == nil {
		_ = f.Close()
		t.Fatalf("loadFixedWAL: err=%v st=%+v", err, st)
	}
	var partialWitness [fixedWALWitnessSize]byte
	copy(partialWitness[:], fixedWALExtentMagic[:])
	copy(partialWitness[8:24], st.identity[:])
	binary.LittleEndian.PutUint64(partialWitness[24:32], uint64(st.physical))
	if _, err := f.WriteAt(partialWitness[:], st.physical); err != nil {
		_ = f.Close()
		t.Fatalf("WriteAt partial witness: %v", err)
	}
	if _, err := f.WriteAt([]byte("partial-direct-mmap-frame-payload"), st.physical+fixedWALWitnessSize); err != nil {
		_ = f.Close()
		t.Fatalf("WriteAt partial frame: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for _, buffered := range []bool{false, true} {
		var restore func()
		if buffered {
			restore = durabilitycut.Install(func(durabilitycut.Event) error { return nil })
		}
		recovered, err := ScanCommandFramesV2(path, Options{})
		if restore != nil {
			restore()
		}
		if err != nil {
			t.Fatalf("ScanCommandFramesV2 mid-direct-encode(buffered=%v): %v", buffered, err)
		}
		if len(recovered) != 3 {
			t.Fatalf("recovered=%d want 3 (buffered=%v)", len(recovered), buffered)
		}
	}
}

// TestLoadFixedWALMapped_PreSizesSlicesFromRelaxedFrontier verifies that
// loadFixedWALMapped pre-sizes extents and validatedFrames from the header
// relaxedFrontier on the first extent, avoiding repeated growslice churn
// during cleanup scans of fixed WAL segments with many extents.
func TestLoadFixedWALMapped_PreSizesSlicesFromRelaxedFrontier(t *testing.T) {
	if !FixedWALCreationSupported() || !fixedWALWritableMmapArchSupported() {
		t.Skip("fixed WAL writable mmap unsupported on this platform")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "commit-l0-000001.log")
	w, err := NewFixedWriterWithCapacity(path, 512<<10)
	if err != nil {
		t.Fatalf("NewFixedWriterWithCapacity: %v", err)
	}
	const count = 400
	env := fixedWALLifecycleFrame(t, 128)
	env.DurabilityClass = CommandDurabilityRelaxed
	for lsn := uint64(1); lsn <= count; lsn++ {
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
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()

	allocs := testing.AllocsPerRun(20, func() {
		st, _, err := loadFixedWAL(f)
		if err != nil {
			t.Fatalf("loadFixedWAL: %v", err)
		}
		if st == nil || len(st.extents) != count || len(st.validatedFrames) != count {
			t.Fatalf("unexpected loaded state: extents=%d validated=%d want %d", len(st.extents), len(st.validatedFrames), count)
		}
	})
	t.Logf("loadFixedWAL(400 extents) allocs/op=%.1f", allocs)
	// Without pre-sizing, 400 appends trigger ~10 growslice allocations each
	// for extents and validatedFrames (~25+ allocs/op). With pre-sizing, total
	// allocs/op stays bounded under 12.
	if allocs > 12 {
		t.Fatalf("loadFixedWAL allocs/op=%.1f exceeds pre-sized budget 12", allocs)
	}
}

// TestFixedWALAsyncRelaxedRotationMsync_NonBlockingAndBarrierWaits verifies
// that on Darwin/BSD, relaxed (!syncCurrent) fixed-WAL rotations run
// msync(MS_SYNC) asynchronously so the foreground rotation does not stall,
// while durable barriers (Sync/CaptureSync/Close) wait for all in-flight async
// msyncs and propagate any msync errors before fsync/F_FULLFSYNC.
func TestFixedWALAsyncRelaxedRotationMsync_NonBlockingAndBarrierWaits(t *testing.T) {
	if !FixedWALCreationSupported() || !fixedWALWritableMmapArchSupported() || !fixedWALNeedsMsyncBeforeBarrier() {
		t.Skip("async fixed WAL msync only applies on Darwin/BSD with writable mmap")
	}
	dir := t.TempDir()
	j, err := openFixedTestCommandJournal(dir, CommandJournalOptions{})
	if err != nil {
		t.Fatalf("openFixedTestCommandJournal: %v", err)
	}
	defer j.Close()

	if _, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(CommandDurabilityRelaxed, 0, RawKVOpSet, []byte("async-msync-key"), []byte("async-msync-val"), 1, true, false, nil, nil); err != nil {
		t.Fatalf("AppendRawKVPointCommandV2ObservedAndFlush: %v", err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	origMsync := fixedWALMsyncFn
	fixedWALMsyncFn = func(mapped []byte, end int64) error {
		select {
		case <-entered:
		default:
			close(entered)
		}
		<-release
		return origMsync(mapped, end)
	}
	defer func() { fixedWALMsyncFn = origMsync }()

	// Relaxed rotation must return without blocking on the msync hook.
	if err := j.RotateActiveSegment(false); err != nil {
		close(release)
		t.Fatalf("RotateActiveSegment(false): %v", err)
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatalf("expected relaxed rotation to launch async msync")
	}

	// Durable Sync must wait until async msync completes.
	syncDone := make(chan error, 1)
	go func() {
		syncDone <- j.Sync()
	}()
	select {
	case err := <-syncDone:
		close(release)
		t.Fatalf("Sync returned before async msync finished: err=%v", err)
	case <-time.After(40 * time.Millisecond):
	}
	close(release)
	if err := <-syncDone; err != nil {
		t.Fatalf("Sync after async msync release: %v", err)
	}

	// Verify async msync errors propagate to subsequent durable Sync.
	wantErr := errors.New("injected async msync failure")
	fixedWALMsyncFn = func([]byte, int64) error { return wantErr }
	if _, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(CommandDurabilityRelaxed, 0, RawKVOpSet, []byte("async-msync-err-key"), []byte("val"), 2, true, false, nil, nil); err != nil {
		t.Fatalf("Append(2): %v", err)
	}
	if err := j.RotateActiveSegment(false); err != nil {
		t.Fatalf("RotateActiveSegment(2): %v", err)
	}
	if err := j.Sync(); !errors.Is(err, wantErr) {
		t.Fatalf("Sync error=%v, want %v", err, wantErr)
	}
}

// TestFixedWALAsyncRelaxedRotationMsync_StableTokenWaitsAndRecovers verifies
// that a rotated closed-segment stable token awaits any detached async msync
// before running its durable file sync, propagates detached msync errors, and
// preserves full crash/reopen recovery across both the rotated closed segment
// and the successor active segment.
func TestFixedWALAsyncRelaxedRotationMsync_StableTokenWaitsAndRecovers(t *testing.T) {
	if !FixedWALCreationSupported() || !fixedWALWritableMmapArchSupported() || !fixedWALNeedsMsyncBeforeBarrier() {
		t.Skip("async fixed WAL msync only applies on Darwin/BSD with writable mmap")
	}
	dir := t.TempDir()
	j, err := openFixedTestCommandJournal(dir, CommandJournalOptions{})
	if err != nil {
		t.Fatalf("openFixedTestCommandJournal: %v", err)
	}

	if _, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(CommandDurabilityRelaxed, 0, RawKVOpSet, []byte("stable-tok-k1"), []byte("stable-tok-v1"), 1, true, false, nil, nil); err != nil {
		_ = j.Close()
		t.Fatalf("Append(1): %v", err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	origMsync := fixedWALMsyncFn
	fixedWALMsyncFn = func(mapped []byte, end int64) error {
		select {
		case <-entered:
		default:
			close(entered)
		}
		<-release
		return origMsync(mapped, end)
	}
	defer func() { fixedWALMsyncFn = origMsync }()

	rot, err := j.RotateActiveSegmentWithStableResources(false)
	if err != nil {
		close(release)
		_ = j.Close()
		t.Fatalf("RotateActiveSegmentWithStableResources(false): %v", err)
	}
	defer rot.Release()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		close(release)
		_ = j.Close()
		t.Fatalf("expected relaxed stable rotation to launch async msync")
	}

	// Syncing the rotated closed-segment token directly must wait for the
	// detached msync before performing fsync/F_FULLFSYNC.
	tokSyncDone := make(chan error, 1)
	go func() {
		tokSyncDone <- rot.Closed.SyncThrough()
	}()
	select {
	case err := <-tokSyncDone:
		close(release)
		_ = j.Close()
		t.Fatalf("rot.Closed.SyncThrough returned before async msync finished: err=%v", err)
	case <-time.After(40 * time.Millisecond):
	}
	close(release)
	if err := <-tokSyncDone; err != nil {
		_ = j.Close()
		t.Fatalf("rot.Closed.SyncThrough after release: %v", err)
	}

	// Write a second record on the successor active segment and close cleanly,
	// then verify both segments recover cleanly on reopen.
	fixedWALMsyncFn = origMsync
	if _, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(CommandDurabilityRelaxed, 0, RawKVOpSet, []byte("stable-tok-k2"), []byte("stable-tok-v2"), 2, true, false, nil, nil); err != nil {
		_ = j.Close()
		t.Fatalf("Append(2): %v", err)
	}
	if err := j.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	var recoveredLSNs []uint64
	for _, seq := range []uint64{1, 2} {
		segPath := filepath.Join(dir, CommandSegmentName(0, seq))
		r, err := NewReaderWithOptions(segPath, Options{LaneID: 0, SegmentID: uint32(seq)})
		if err != nil {
			t.Fatalf("NewReader(%s): %v", segPath, err)
		}
		for {
			env, err := r.ReadCommandFrame()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				_ = r.Close()
				t.Fatalf("ReadCommandFrame(%s): %v", segPath, err)
			}
			recoveredLSNs = append(recoveredLSNs, env.LSN)
		}
		if err := r.Close(); err != nil {
			t.Fatalf("Close reader(%s): %v", segPath, err)
		}
	}
	if len(recoveredLSNs) != 2 || recoveredLSNs[0] != 1 || recoveredLSNs[1] != 2 {
		t.Fatalf("recovered LSNs=%v, want [1 2]", recoveredLSNs)
	}

	// Verify detached msync errors propagate to rot.Closed.Sync().
	dirErr := t.TempDir()
	jErr, err := openFixedTestCommandJournal(dirErr, CommandJournalOptions{})
	if err != nil {
		t.Fatalf("openFixedTestCommandJournal(err): %v", err)
	}
	defer jErr.Close()
	if _, _, err := jErr.AppendRawKVPointCommandV2ObservedAndFlush(CommandDurabilityRelaxed, 0, RawKVOpSet, []byte("err-k1"), []byte("err-v1"), 1, true, false, nil, nil); err != nil {
		t.Fatalf("Append(err): %v", err)
	}
	wantErr := errors.New("injected stable-token msync failure")
	fixedWALMsyncFn = func([]byte, int64) error { return wantErr }
	rotErr, err := jErr.RotateActiveSegmentWithStableResources(false)
	if err != nil {
		t.Fatalf("RotateActiveSegmentWithStableResources(err): %v", err)
	}
	defer rotErr.Release()
	if err := rotErr.Closed.SyncThrough(); !errors.Is(err, wantErr) {
		t.Fatalf("rotErr.Closed.SyncThrough error=%v, want %v", err, wantErr)
	}
}

// TestLoadFixedWALReader_PooledSlicesLowAllocs verifies that repeated
// NewReaderFromFileWithOptions + ReadValidatedCommandFrameLSN + Close cycles
// recycle fixedWAL extent and validated-frame slices via Reader.Close instead
// of reallocating large slices on every cleanup scan.
func TestLoadFixedWALReader_PooledSlicesLowAllocs(t *testing.T) {
	if !FixedWALCreationSupported() || !fixedWALWritableMmapArchSupported() {
		t.Skip("fixed WAL mmap unsupported on this platform")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, CommandSegmentName(0, 1))
	w, err := NewFixedWriterWithCapacity(path, 512<<10)
	if err != nil {
		t.Fatalf("NewFixedWriterWithCapacity: %v", err)
	}
	const count = 400
	env := fixedWALLifecycleFrame(t, 128)
	env.DurabilityClass = CommandDurabilityRelaxed
	for lsn := uint64(1); lsn <= count; lsn++ {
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
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()

	// Warm the reader slice pools.
	scanOnce := func() {
		r, err := NewReaderFromFileWithOptions(f, Options{LaneID: 0, SegmentID: 1})
		if err != nil {
			t.Fatalf("NewReaderFromFileWithOptions: %v", err)
		}
		seen := 0
		for {
			_, err := r.ReadValidatedCommandFrameLSN()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				_ = r.Close()
				t.Fatalf("ReadValidatedCommandFrameLSN: %v", err)
			}
			seen++
		}
		if err := r.Close(); err != nil {
			t.Fatalf("Close reader: %v", err)
		}
		if seen != count {
			t.Fatalf("seen=%d frames, want %d", seen, count)
		}
	}
	scanOnce()

	allocs := testing.AllocsPerRun(20, scanOnce)
	t.Logf("NewReaderFromFileWithOptions+Close(400 extents) allocs/op=%.1f", allocs)
	// With pooled extents/validatedFrames slices recycled on Close, repeated
	// cleanup scans avoid slice allocations and stay <= 12 allocs/op.
	if allocs > 12 {
		t.Fatalf("reader scan allocs/op=%.1f exceeds pooled budget 12", allocs)
	}
}

// TestFixedWALReaderSlicePool_RetainsLargePointWriteSegments verifies that
// fixedWALReaderSlicePoolMaxCap retains slices sized for 32-64 MiB point-write
// fixed WALs (>65,536 extents) so cleanup scans do not drop and reallocate
// hundreds of megabytes of slice backing across checkpoints.
func TestFixedWALReaderSlicePool_RetainsLargePointWriteSegments(t *testing.T) {
	if fixedWALReaderSlicePoolMaxCap < 262144 {
		t.Fatalf("fixedWALReaderSlicePoolMaxCap=%d, want >= 262144", fixedWALReaderSlicePoolMaxCap)
	}
	const wantEst = 100000
	var s1 fixedWAL
	s1.acquireReaderSlices(wantEst)
	if cap(s1.extents) < wantEst || cap(s1.validatedFrames) < wantEst {
		t.Fatalf("expected acquired capacities >= %d, got extents=%d validated=%d", wantEst, cap(s1.extents), cap(s1.validatedFrames))
	}
	if s1.extentsPoolPtr == nil || s1.validatedFramesPoolPtr == nil {
		t.Fatalf("expected pool handles to be retained for est=%d", wantEst)
	}
	s1.releaseReaderSlices()
	if s1.extents != nil || s1.validatedFrames != nil || s1.extentsPoolPtr != nil || s1.validatedFramesPoolPtr != nil {
		t.Fatalf("expected releaseReaderSlices to clear slice references and pool handles")
	}
}

// TestCommandJournalTryActiveBytes_LockFreeAndCacheLineIsolated verifies that
// CommandJournal.TryActiveBytes and CommandJournalPool.TryActiveBytes sample
// active bytes lock-free from a cache-line-isolated atomic mirror (succeeding
// even while j.mu is held) and stay accurate across append, rotate, and close.
func TestCommandJournalTryActiveBytes_LockFreeAndCacheLineIsolated(t *testing.T) {
	var sample CommandJournal
	cacheLine := unsafe.Sizeof(cpu.CacheLinePad{})
	muOff := unsafe.Offsetof(sample.mu)
	advOff := unsafe.Offsetof(sample.advisoryActiveBytes)
	var dist uintptr
	if advOff >= muOff {
		dist = advOff - muOff
	} else {
		dist = muOff - advOff
	}
	if dist < cacheLine {
		t.Fatalf("advisoryActiveBytes offset=%d is within one cache line (%dB) of mu offset=%d", advOff, cacheLine, muOff)
	}

	dir := t.TempDir()
	pool, err := OpenCommandJournalPool(dir, CommandJournalPoolOptions{Lanes: 3})
	if err != nil {
		t.Fatalf("OpenCommandJournalPool: %v", err)
	}
	defer func() { _ = pool.Close() }()

	if got, ok := pool.TryActiveBytes(); !ok || got != 0 {
		t.Fatalf("initial pool.TryActiveBytes()=(%d, %v), want (0, true)", got, ok)
	}

	if _, _, err := pool.AppendRawKVPointCommandV2ObservedAndFlush(
		0, CommandDurabilityRelaxed, 0, RawKVOpSet,
		[]byte("lockfree-advisory-key-0001"), []byte("lockfree-advisory-value-payload"),
		1, true, false, false, nil, nil,
	); err != nil {
		t.Fatalf("AppendRawKVPointCommandV2ObservedAndFlush: %v", err)
	}

	wantBytes := pool.ActiveBytes()
	if wantBytes <= 0 {
		t.Fatalf("expected positive ActiveBytes after append, got %d", wantBytes)
	}

	// Lock lane 0's mutex directly; TryActiveBytes must still succeed lock-free.
	lane0 := pool.Lane(0)
	lane0.mu.Lock()
	gotLane, okLane := lane0.TryActiveBytes()
	gotPool, okPool := pool.TryActiveBytes()
	lane0.mu.Unlock()
	if !okLane || gotLane != wantBytes {
		t.Fatalf("lane0.TryActiveBytes() while locked=(%d, %v), want (%d, true)", gotLane, okLane, wantBytes)
	}
	if !okPool || gotPool != wantBytes {
		t.Fatalf("pool.TryActiveBytes() while locked=(%d, %v), want (%d, true)", gotPool, okPool, wantBytes)
	}

	// Rotate lane 0 and verify TryActiveBytes resets to 0.
	if err := lane0.RotateActiveSegment(false); err != nil {
		t.Fatalf("RotateActiveSegment: %v", err)
	}
	if got, ok := lane0.TryActiveBytes(); !ok || got != 0 {
		t.Fatalf("lane0.TryActiveBytes() after rotate=(%d, %v), want (0, true)", got, ok)
	}

	// Close pool and verify TryActiveBytes reports 0 on closed lanes.
	if err := pool.Close(); err != nil {
		t.Fatalf("pool.Close: %v", err)
	}
	if got, ok := lane0.TryActiveBytes(); !ok || got != 0 {
		t.Fatalf("lane0.TryActiveBytes() after Close=(%d, %v), want (0, true)", got, ok)
	}
}
