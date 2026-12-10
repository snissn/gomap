package commitlog

import (
	"os"
	"path/filepath"
	"testing"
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

	// Verify read-only mmap loader activates and matches expected frame count/LSNs.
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

	// Corrupt a byte in the zeroed reserve tail; loadFixedWALMapped must fail closed.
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
