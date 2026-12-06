package commitlog

import (
	"bytes"
	"path/filepath"
	"testing"
)

func TestWriterAdaptiveStreamBufioScalesUpAndPreservesData(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "commit-l0-000001.log")

	const configured = 16 << 20
	w, err := NewWriterWithOptions(path, Options{
		BufferSize: configured,
	})
	if err != nil {
		t.Fatalf("NewWriterWithOptions: %v", err)
	}
	defer func() {
		if w != nil {
			_ = w.Close()
		}
	}()

	if w.fixed != nil {
		t.Skip("fixed WAL active on this filesystem; test targets stream bufio growth")
	}

	if got := w.bw.Size(); got != initialStreamBufioSize {
		t.Fatalf("initial stream bufio size=%d, want %d", got, initialStreamBufioSize)
	}
	if stats := w.BufferStats(); stats.BufferedWriterSize != configured {
		t.Fatalf("BufferStats().BufferedWriterSize=%d, want configured %d", stats.BufferedWriterSize, configured)
	}

	// Small write stays at initial 64 KiB buffer size.
	smallVal := bytes.Repeat([]byte("a"), 200)
	if err := w.Append(Record{Op: OpSetInline, Key: []byte("k-small"), Value: smallVal, Seq: 1}); err != nil {
		t.Fatalf("Append small: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush small: %v", err)
	}
	if got := w.bw.Size(); got != initialStreamBufioSize {
		t.Fatalf("after tiny write bufio size=%d, want %d", got, initialStreamBufioSize)
	}

	// Sustained writes (> 4 * 64 KiB) step up the buffer cleanly without exceeding configured cap.
	medVal := bytes.Repeat([]byte("b"), 8<<10)
	for i := 0; i < 64; i++ {
		if err := w.Append(Record{Op: OpSetInline, Key: []byte{byte(i), byte(i >> 8)}, Value: medVal, Seq: uint64(i + 2)}); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush bulk: %v", err)
	}
	if got := w.bw.Size(); got <= initialStreamBufioSize || got > configured {
		t.Fatalf("expected adaptive step-up in (%d, %d], got %d", initialStreamBufioSize, configured, got)
	}

	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	w = nil

	// Verify all records survived the buffer swaps intact.
	r, err := NewReader(path)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	defer r.Close()
	count := 0
	for {
		recs, err := r.ReadBatch()
		if err != nil {
			break
		}
		count += len(recs)
	}
	if count != 65 {
		t.Fatalf("read back %d records, want 65", count)
	}
}
