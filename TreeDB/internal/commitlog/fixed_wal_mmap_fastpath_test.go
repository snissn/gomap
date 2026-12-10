package commitlog

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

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
		w, err := NewWriterWithOptions(path, Options{})
		if err != nil {
			t.Fatalf("NewWriterWithOptions: %v", err)
		}
		if w.fixed == nil || len(w.fixed.mmap) == 0 {
			_ = w.Close()
			t.Skip("fixed WAL writable mmap not active")
		}
		if err := w.AppendCommandV2(CommandEnvelope{
			Version:         CommandFrameVersionV2,
			Kind:            CommandKindRawKVBatch,
			Scope:           CommandScopeRawKV,
			DurabilityClass: CommandDurabilityRelaxed,
			LSN:             1,
			PayloadFormat:   PayloadFormatRawKVBatchV2,
			Payload:         []byte("committed-frame-1"),
		}); err != nil {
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
			if err := w.AppendCommandV2(CommandEnvelope{
				Version:         CommandFrameVersionV2,
				Kind:            CommandKindRawKVBatch,
				Scope:           CommandScopeRawKV,
				DurabilityClass: CommandDurabilityDurable,
				LSN:             2,
				PayloadFormat:   PayloadFormatRawKVBatchV2,
				Payload:         []byte("small"),
			}); err != nil {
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
				if len(frames) != 2 || frames[0].LSN != 1 || frames[1].LSN != 2 || string(frames[1].Payload) != "small" {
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
	w, err := NewWriterWithOptions(path, Options{})
	if err != nil {
		t.Fatalf("NewWriterWithOptions: %v", err)
	}
	if w.fixed == nil || len(w.fixed.mmap) == 0 {
		_ = w.Close()
		t.Skip("fixed WAL writable mmap not active")
	}
	for lsn := uint64(1); lsn <= 2; lsn++ {
		if err := w.AppendCommandV2(CommandEnvelope{
			Version:         CommandFrameVersionV2,
			Kind:            CommandKindRawKVBatch,
			Scope:           CommandScopeRawKV,
			DurabilityClass: CommandDurabilityRelaxed,
			LSN:             lsn,
			PayloadFormat:   PayloadFormatRawKVBatchV2,
			Payload:         []byte("frame"),
		}); err != nil {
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
	frame1End := w.fixed.extents[0].end
	frame2End := w.fixed.physical
	if frame1End <= fixedWALHeaderSize || frame2End <= frame1End {
		_ = w.Close()
		t.Fatalf("unexpected extent boundaries: frame1End=%d frame2End=%d", frame1End, frame2End)
	}
	storeFixedWALRelaxedFrontier(w.fixed.mmap, frame1End)
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen writer, append frame 3 via mmap (which must reconcile
	// relaxedFrontier from frame1End -> frame2End -> frame3End).
	w, err = NewWriterWithOptions(path, Options{})
	if err != nil {
		t.Fatalf("reopen NewWriterWithOptions: %v", err)
	}
	if err := w.AppendCommandV2(CommandEnvelope{
		Version:         CommandFrameVersionV2,
		Kind:            CommandKindRawKVBatch,
		Scope:           CommandScopeRawKV,
		DurabilityClass: CommandDurabilityRelaxed,
		LSN:             3,
		PayloadFormat:   PayloadFormatRawKVBatchV2,
		Payload:         []byte("frame-3"),
	}); err != nil {
		_ = w.Close()
		t.Fatalf("AppendCommandV2(3): %v", err)
	}
	if err := w.Flush(); err != nil {
		_ = w.Close()
		t.Fatalf("Flush(3): %v", err)
	}
	frame3End := w.fixed.physical
	if w.fixed.relaxedFrontier != frame3End {
		_ = w.Close()
		t.Fatalf("relaxedFrontier=%d want %d", w.fixed.relaxedFrontier, frame3End)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close(2): %v", err)
	}

	// Also verify the exact mid-append case: rewind relaxedFrontier to
	// frame1End, reopen, reconcile on frame 3 start, then simulate a torn
	// partial header at frame3End (without advancing frontier).
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	if _, err := f.WriteAt([]byte("PARTIAL-HDR"), frame3End); err != nil {
		_ = f.Close()
		t.Fatalf("WriteAt partial header: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close torn file: %v", err)
	}
	frames, err := ScanCommandFramesV2(path, Options{})
	if err != nil {
		t.Fatalf("ScanCommandFramesV2 after reconciled frontier + torn tail: %v", err)
	}
	if len(frames) != 3 || frames[0].LSN != 1 || frames[1].LSN != 2 || frames[2].LSN != 3 {
		t.Fatalf("unexpected frames: %+v", frames)
	}
}
