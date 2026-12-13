package commitlog

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
)

func buildFixedWALTestSegment(t *testing.T, totalFrames int, valLen int) string {
	t.Helper()
	dir := t.TempDir()
	j, err := openFixedTestCommandJournal(dir, CommandJournalOptions{
		SegmentTargetBytes:     16 << 20,
		CaptureStableResources: true,
	})
	if err != nil {
		t.Fatalf("openFixedTestCommandJournal: %v", err)
	}
	val := bytes.Repeat([]byte("v"), valLen)
	for i := 1; i <= totalFrames; i++ {
		if _, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(
			CommandDurabilityRelaxed,
			0,
			RawKVOpSet,
			[]byte(fmt.Sprintf("varlen/key/%06d", i)),
			val,
			uint64(i),
			true,
			false,
			nil,
			nil,
		); err != nil {
			_ = j.Close()
			t.Fatalf("append %d: %v", i, err)
		}
	}
	segPath := j.Path()
	if err := j.Sync(); err != nil {
		_ = j.Close()
		t.Fatalf("Sync: %v", err)
	}
	if err := j.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	return segPath
}

func TestTryScanFixedWALFileLSNs_ParityAndFallback(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	if durabilitycut.Enabled() {
		t.Skip("mmap disabled under durabilitycut")
	}

	const totalFrames = 1200 // spans multiple 512-extent chunks
	path := buildFixedWALTestSegment(t, totalFrames, 96)

	// Reference scan via NewReader + ScanValidatedCommandFrameLSNs.
	r, err := NewReader(path)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	refLogical, refFixed := r.FixedLogicalSize()
	if !refFixed {
		_ = r.Close()
		t.Fatal("expected fixed container")
	}
	type item struct {
		lsn uint64
		end int64
	}
	var want []item
	if err := r.ScanValidatedCommandFrameLSNs(4, func(lsn uint64, endOffset int64) error {
		want = append(want, item{lsn: lsn, end: endOffset})
		return nil
	}); err != nil && !errors.Is(err, io.EOF) {
		_ = r.Close()
		t.Fatalf("reference ScanValidatedCommandFrameLSNs: %v", err)
	}
	_ = r.Close()
	if len(want) != totalFrames {
		t.Fatalf("reference frame count=%d want=%d", len(want), totalFrames)
	}

	// Chunked fast-path scan.
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("os.Open: %v", err)
	}
	defer f.Close()
	var got []item
	gotLogical, gotEmpty, handled, err := TryScanFixedWALFileLSNs(f, Options{MaxSegmentSize: 16 << 20}, 4, func(lsn uint64, endOffset int64) error {
		got = append(got, item{lsn: lsn, end: endOffset})
		return nil
	})
	if err != nil {
		t.Fatalf("TryScanFixedWALFileLSNs: %v", err)
	}
	if !handled {
		t.Fatal("expected TryScanFixedWALFileLSNs to handle intact fixed WAL")
	}
	if gotEmpty {
		t.Fatal("expected non-empty fixed WAL")
	}
	if gotLogical != refLogical {
		t.Fatalf("logicalSize=%d want=%d", gotLogical, refLogical)
	}
	if len(got) != len(want) {
		t.Fatalf("frame count=%d want=%d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("frame[%d]=%+v want=%+v", i, got[i], want[i])
		}
	}

	// Corrupt a byte in an extent payload, header witness CRC, header reserved
	// bytes, and extent zero-padding, and verify TryScanFixedWALFileLSNs declines
	// (handled=false, err=nil) and NewReader rejects each with ErrCorrupt.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	firstLen := int(raw[fixedWALHeaderSize+40]) | int(raw[fixedWALHeaderSize+41])<<8 | int(raw[fixedWALHeaderSize+42])<<16 | int(raw[fixedWALHeaderSize+43])<<24
	firstFooterOff := int(fixedWALAlign(int64(fixedWALHeaderSize + fixedWALWitnessSize + firstLen)))
	corruptCases := []struct {
		name   string
		offset int
	}{
		{name: "payload", offset: fixedWALHeaderSize + fixedWALWitnessSize + 16},
		{name: "header_crc", offset: fixedWALHeaderSize + 92},
		{name: "header_reserved", offset: fixedWALHeaderSize + 80},
	}
	if padStart := fixedWALHeaderSize + fixedWALWitnessSize + firstLen; padStart < firstFooterOff {
		corruptCases = append(corruptCases, struct {
			name   string
			offset int
		}{name: "padding", offset: padStart})
	}
	for idx, tc := range corruptCases {
		t.Run("corrupt_"+tc.name, func(t *testing.T) {
			mutated := append([]byte(nil), raw...)
			mutated[tc.offset] ^= 0xff
			corruptPath := filepath.Join(t.TempDir(), CommandSegmentName(0, uint64(idx+2)))
			if err := os.WriteFile(corruptPath, mutated, 0o600); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			cf, err := os.Open(corruptPath)
			if err != nil {
				t.Fatalf("os.Open corrupt: %v", err)
			}
			defer cf.Close()
			_, _, handledCorrupt, corruptErr := TryScanFixedWALFileLSNs(cf, Options{MaxSegmentSize: 16 << 20}, 4, func(uint64, int64) error { return nil })
			if corruptErr != nil || handledCorrupt {
				t.Fatalf("expected corrupt %s fixed WAL to fall back (handled=false, err=nil), got handled=%v err=%v", tc.name, handledCorrupt, corruptErr)
			}
			rCorrupt, openErr := NewReader(corruptPath)
			if openErr == nil {
				_ = rCorrupt.Close()
				t.Fatalf("expected NewReader to reject corrupt %s fixed WAL", tc.name)
			}
			if !errors.Is(openErr, ErrCorrupt) {
				t.Fatalf("expected ErrCorrupt for %s, got %v", tc.name, openErr)
			}
		})
	}
}

func TestAllZeroBytes(t *testing.T) {
	for n := 0; n <= 136; n++ {
		buf := make([]byte, n)
		if !allZeroBytes(buf) {
			t.Fatalf("allZeroBytes(len=%d) = false for all zeros", n)
		}
		for pos := 0; pos < n; pos++ {
			buf[pos] = 0x01
			if allZeroBytes(buf) {
				t.Fatalf("allZeroBytes(len=%d) = true with non-zero at %d", n, pos)
			}
			buf[pos] = 0
		}
	}
}

func TestTryScanFixedWALFileLSNs_BoundedAllocations(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	if durabilitycut.Enabled() {
		t.Skip("mmap disabled under durabilitycut")
	}
	if runtime.GOMAXPROCS(0) < 2 {
		prev := runtime.GOMAXPROCS(2)
		defer runtime.GOMAXPROCS(prev)
	}

	const totalFrames = 1536 // 3 full 512-extent chunks
	path := buildFixedWALTestSegment(t, totalFrames, 64)

	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("os.Open: %v", err)
	}
	defer f.Close()

	// Warm chunk pool.
	for i := 0; i < 2; i++ {
		_, _, handled, err := TryScanFixedWALFileLSNs(f, Options{MaxSegmentSize: 16 << 20}, 4, func(uint64, int64) error { return nil })
		if err != nil || !handled {
			t.Fatalf("warmup failed: handled=%v err=%v", handled, err)
		}
	}

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	const runs = 5
	var frames uint64
	for i := 0; i < runs; i++ {
		_, _, handled, err := TryScanFixedWALFileLSNs(f, Options{MaxSegmentSize: 16 << 20}, 4, func(uint64, int64) error {
			frames++
			return nil
		})
		if err != nil || !handled {
			t.Fatalf("run %d failed: handled=%v err=%v", i, handled, err)
		}
	}
	runtime.ReadMemStats(&after)
	if frames != runs*totalFrames {
		t.Fatalf("scanned frames=%d want=%d", frames, runs*totalFrames)
	}
	bytesPerRun := (after.TotalAlloc - before.TotalAlloc) / runs
	allocsPerRun := (after.Mallocs - before.Mallocs) / runs
	t.Logf("TryScanFixedWALFileLSNs (%d extents, GOMAXPROCS=%d): %d B/run, %d allocs/run", totalFrames, runtime.GOMAXPROCS(0), bytesPerRun, allocsPerRun)
	// Without chunked streaming, 1536 extents allocates >250 KiB/run for full-segment
	// cands+results+extents+validatedFrames slices; chunked streaming should stay tiny.
	if bytesPerRun > 128<<10 {
		t.Fatalf("expected bounded chunked scan allocations <= 128 KiB/run, got %d B/run (%d allocs/run)", bytesPerRun, allocsPerRun)
	}
}
