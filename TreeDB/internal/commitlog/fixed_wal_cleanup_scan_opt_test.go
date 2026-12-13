package commitlog

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestAllZeroBytesParallelRejectsNonZeroAtEveryBoundary(t *testing.T) {
	const size = 1 << 20
	buf := make([]byte, size)
	for _, workers := range []int{1, 2, 4, 8} {
		if !allZeroBytesParallel(buf, workers) {
			t.Fatalf("workers=%d: all-zero buffer rejected", workers)
		}
	}
	positions := []int{
		0,
		1,
		31,
		32,
		128<<10 - 1,
		128 << 10,
		256<<10 - 1,
		256 << 10,
		size / 2,
		size - 33,
		size - 1,
	}
	for _, pos := range positions {
		buf[pos] = 0x80
		for _, workers := range []int{1, 2, 4, 8} {
			if allZeroBytesParallel(buf, workers) {
				t.Fatalf("workers=%d pos=%d: non-zero byte accepted as all-zero", workers, pos)
			}
		}
		buf[pos] = 0
	}
}

func TestTryScanFixedWALFileLSNsLargeTailAndCorruption(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed WAL creation unsupported on this platform")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "commit-l0-000001.log")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	const capacity = 8 << 20
	if _, err := writeInitializedFixedWAL(f, capacity); err != nil {
		_ = f.Close()
		t.Fatalf("writeInitializedFixedWAL: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	w, err := NewWriterWithOptions(path, Options{MaxSegmentSize: 64 << 20})
	if err != nil {
		t.Fatalf("NewWriterWithOptions: %v", err)
	}
	val := bytes.Repeat([]byte("z"), 128)
	for i := 1; i <= 200; i++ {
		key := []byte(fmt.Sprintf("scan-key-%06d", i))
		if err := w.AppendCommand(CommandEnvelope{
			Version:         CommandFrameVersionV2,
			DurabilityClass: CommandDurabilityRelaxed,
			LSN:             uint64(i),
			Kind:            CommandKindRawKVBatch,
			Scope:           CommandScopeRawKV,
			PayloadFormat:   PayloadFormatRawKVBatchV1,
			Payload: func() []byte {
				p, e := EncodeRawKVBatchPayload([]RawKVOperation{{Op: RawKVOpSet, Key: key, Value: val, Revision: uint64(i)}})
				if e != nil {
					t.Fatalf("encode: %v", e)
				}
				return p
			}(),
		}); err != nil {
			t.Fatalf("AppendCommand %d: %v", i, err)
		}
		if err := w.Flush(); err != nil {
			t.Fatalf("Flush %d: %v", i, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	rf, err := os.Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	var count int
	_, emptyFixed, handled, err := TryScanFixedWALFileLSNs(rf, Options{}, 4, func(uint64, int64) error {
		count++
		return nil
	})
	_ = rf.Close()
	if err != nil || !handled || emptyFixed || count != 200 {
		t.Fatalf("clean scan: handled=%v empty=%v count=%d err=%v", handled, emptyFixed, count, err)
	}

	// Corrupt a single bit deep inside the 7+ MiB zeroed tail and verify handled=false.
	wf, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("open rw: %v", err)
	}
	if _, err := wf.WriteAt([]byte{0x01}, capacity-1024); err != nil {
		_ = wf.Close()
		t.Fatalf("WriteAt: %v", err)
	}
	_ = wf.Close()

	rf, err = os.Open(path)
	if err != nil {
		t.Fatalf("reopen corrupt: %v", err)
	}
	_, _, handled, err = TryScanFixedWALFileLSNs(rf, Options{}, 4, func(uint64, int64) error { return nil })
	_ = rf.Close()
	if err != nil || handled {
		t.Fatalf("expected corrupt zero tail to fall back (handled=false, err=nil), got handled=%v err=%v", handled, err)
	}
}

func BenchmarkTryScanFixedWALFileLSNs16MiB(b *testing.B) {
	if !FixedWALCreationSupported() {
		b.Skip("fixed WAL creation unsupported on this platform")
	}
	for _, tc := range []struct {
		name   string
		frames int
	}{
		{name: "HalfFull_8MiBTail", frames: 18000},
		{name: "NearFull_16MiB", frames: 35000},
	} {
		b.Run(tc.name, func(b *testing.B) {
			dir := b.TempDir()
			path := filepath.Join(dir, "commit-l0-000001.log")
			f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
			if err != nil {
				b.Fatalf("open: %v", err)
			}
			const capacity = 16 << 20
			if _, err := writeInitializedFixedWAL(f, capacity); err != nil {
				_ = f.Close()
				b.Fatalf("writeInitializedFixedWAL: %v", err)
			}
			_ = f.Close()

			w, err := NewWriterWithOptions(path, Options{MaxSegmentSize: 64 << 20})
			if err != nil {
				b.Fatalf("NewWriterWithOptions: %v", err)
			}
			val := bytes.Repeat([]byte("v"), 128)
			for i := 1; i <= tc.frames; i++ {
				key := []byte(fmt.Sprintf("bench-key-%08d", i))
				p, err := EncodeRawKVBatchPayload([]RawKVOperation{{Op: RawKVOpSet, Key: key, Value: val, Revision: uint64(i)}})
				if err != nil {
					b.Fatalf("encode: %v", err)
				}
				if err := w.AppendCommand(CommandEnvelope{
					Version:         CommandFrameVersionV2,
					DurabilityClass: CommandDurabilityRelaxed,
					LSN:             uint64(i),
					Kind:            CommandKindRawKVBatch,
					Scope:           CommandScopeRawKV,
					PayloadFormat:   PayloadFormatRawKVBatchV1,
					Payload:         p,
				}); err != nil {
					b.Fatalf("AppendCommand: %v", err)
				}
				if err := w.Flush(); err != nil {
					b.Fatalf("Flush: %v", err)
				}
			}
			_ = w.Close()

			rf, err := os.Open(path)
			if err != nil {
				b.Fatalf("open: %v", err)
			}
			defer func() { _ = rf.Close() }()

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var n int
				_, _, handled, err := TryScanFixedWALFileLSNs(rf, Options{}, 8, func(uint64, int64) error {
					n++
					return nil
				})
				if err != nil || !handled || n != tc.frames {
					b.Fatalf("scan: handled=%v n=%d err=%v", handled, n, err)
				}
			}
		})
	}
}
