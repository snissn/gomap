package commitlog

import (
	"errors"
	"os"
	"testing"
)

func TestLoadFixedWALMappedParallelMultiExtentAndCorruptionFailClosed(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	dir := t.TempDir()
	j, err := openFixedTestCommandJournal(dir, CommandJournalOptions{
		SegmentTargetBytes: 16 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	// Write 12 distinct extents so loadFixedWALMapped takes the parallel path.
	frame := fixedWALLifecycleFrame(t, 32<<10)
	const wantFrames = 12
	for i := 0; i < wantFrames; i++ {
		if _, err := j.AppendCommand(frame); err != nil {
			t.Fatalf("AppendCommand(%d): %v", i, err)
		}
		if err := j.Sync(); err != nil {
			t.Fatalf("Sync(%d): %v", i, err)
		}
	}
	segPath := j.Path()
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	f, err := os.Open(segPath)
	if err != nil {
		t.Fatal(err)
	}
	state, _, err := loadFixedWAL(f)
	_ = f.Close()
	if err != nil {
		t.Fatalf("loadFixedWAL intact: %v", err)
	}
	defer state.releaseReaderSlices()
	if len(state.extents) != wantFrames || len(state.validatedFrames) != wantFrames {
		t.Fatalf("extents=%d validatedFrames=%d want %d", len(state.extents), len(state.validatedFrames), wantFrames)
	}
	for i, vf := range state.validatedFrames {
		if vf.lsn != uint64(i+1) {
			t.Fatalf("frame[%d] lsn=%d want %d", i, vf.lsn, i+1)
		}
	}

	// Flip a byte inside the 7th extent payload and verify loadFixedWAL fails
	// closed with ErrCorrupt via the exact sequential fallback path.
	corruptOffset := state.extents[6].physical + fixedWALWitnessSize + 24
	rw, err := os.OpenFile(segPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err := rw.ReadAt(b[:], corruptOffset); err != nil {
		_ = rw.Close()
		t.Fatal(err)
	}
	b[0] ^= 0xff
	if _, err := rw.WriteAt(b[:], corruptOffset); err != nil {
		_ = rw.Close()
		t.Fatal(err)
	}
	_ = rw.Close()

	f2, err := os.Open(segPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f2.Close()
	if _, _, err := loadFixedWAL(f2); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("loadFixedWAL corrupted extent err=%v want ErrCorrupt", err)
	}
}
