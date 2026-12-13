package valuelog

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/page"
)

// TestReadAheadWindow_ForwardReverseAndFailClosedCRC verifies that
// ReadAheadWindow coalesces sequential forward and reverse unmapped ReadAt
// paths into 128 KiB reads (slashing pread syscalls by >20x) while keeping
// full CRC verification fail-closed and preserving Reset semantics.
func TestReadAheadWindow_ForwardReverseAndFailClosedCRC(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "value-l0-000001.log")
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	const count = 120
	ptrs := make([]page.ValuePtr, count)
	wants := make([][]byte, count)
	for i := 0; i < count; i++ {
		val := bytes.Repeat([]byte{byte('a' + (i % 26))}, 1500+(i%17)*13)
		wants[i] = val
		ptr, err := w.Append(0, nil, uint64(i+1), val)
		if err != nil {
			_ = w.Close()
			t.Fatalf("Append(%d): %v", i, err)
		}
		ptrs[i] = ptr
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}

	raw, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer raw.Close()

	// Construct an unmapped File (CurrentWritableMmap=false contract).
	vf := &File{
		ID:   fileID,
		Path: path,
		File: raw,
	}
	vf.currentWritable.Store(true)

	// 1. Forward sequential scan through ReadAheadWindow.
	var win ReadAheadWindow
	dst := make([]byte, 0, 4096)
	for i := 0; i < count; i++ {
		got, _, err := vf.ReadUnsafeToWithWindow(ptrs[i], true, dst[:0], &win)
		if err != nil {
			t.Fatalf("forward ReadUnsafeToWithWindow(%d): %v", i, err)
		}
		if !bytes.Equal(got, wants[i]) {
			t.Fatalf("forward value mismatch at %d", i)
		}
	}
	if win.Reads() > 4 {
		t.Fatalf("forward scan issued %d underlying ReadAt calls for %d records, want <= 4", win.Reads(), count)
	}
	if win.Hits() < count-4 {
		t.Fatalf("forward scan window hits=%d, want >= %d", win.Hits(), count-4)
	}

	// 2. Reverse sequential scan through ReadAheadWindow.
	var revWin ReadAheadWindow
	for i := count - 1; i >= 0; i-- {
		got, _, err := vf.ReadUnsafeToWithWindow(ptrs[i], true, dst[:0], &revWin)
		if err != nil {
			t.Fatalf("reverse ReadUnsafeToWithWindow(%d): %v", i, err)
		}
		if !bytes.Equal(got, wants[i]) {
			t.Fatalf("reverse value mismatch at %d", i)
		}
	}
	if revWin.Reads() > 4 {
		t.Fatalf("reverse scan issued %d underlying ReadAt calls for %d records, want <= 4", revWin.Reads(), count)
	}
	if revWin.Hits() < count-4 {
		t.Fatalf("reverse scan window hits=%d, want >= %d", revWin.Hits(), count-4)
	}

	// 3. Reset + backing retention + fail-closed CRC check after corruption.
	backing := win.ReleaseBacking()
	win.InstallBacking(backing)
	corruptFile, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("OpenFile corrupt: %v", err)
	}
	corruptOff := int64(ptrs[10].Offset-4) + HeaderSize + 10
	var b [1]byte
	if _, err := corruptFile.ReadAt(b[:], corruptOff); err != nil {
		_ = corruptFile.Close()
		t.Fatalf("ReadAt corrupt byte: %v", err)
	}
	b[0] ^= 0xff
	if _, err := corruptFile.WriteAt(b[:], corruptOff); err != nil {
		_ = corruptFile.Close()
		t.Fatalf("WriteAt corrupt byte: %v", err)
	}
	_ = corruptFile.Close()

	if _, _, err := vf.ReadUnsafeToWithWindow(ptrs[10], true, dst[:0], &win); err == nil {
		t.Fatalf("expected CRC corruption error through ReadAheadWindow, got nil")
	}
}

// TestReadAheadWindow_MultiSegmentInterleavedNoThrash verifies that
// ReadAheadWindow keeps warm per-segment slots when a scan interleaves reads
// across multiple unmapped leaf_vlog segments (e.g. 3 segments), avoiding
// per-record pread thrashing.
func TestReadAheadWindow_MultiSegmentInterleavedNoThrash(t *testing.T) {
	dir := t.TempDir()
	const (
		segs      = 3
		perSegRec = 40
	)
	files := make([]*File, segs)
	ptrs := make([][]page.ValuePtr, segs)
	wants := make([][][]byte, segs)
	for s := 0; s < segs; s++ {
		path := filepath.Join(dir, "value-l0-seg-"+string(rune('1'+s))+".log")
		fileID, err := EncodeFileID(0, uint32(s+1))
		if err != nil {
			t.Fatalf("EncodeFileID(%d): %v", s, err)
		}
		w, err := NewWriter(path, fileID)
		if err != nil {
			t.Fatalf("NewWriter(%d): %v", s, err)
		}
		ptrs[s] = make([]page.ValuePtr, perSegRec)
		wants[s] = make([][]byte, perSegRec)
		for i := 0; i < perSegRec; i++ {
			val := bytes.Repeat([]byte{byte('A' + ((s*perSegRec + i) % 26))}, 1200)
			wants[s][i] = val
			ptr, err := w.Append(0, nil, uint64(s*1000+i+1), val)
			if err != nil {
				_ = w.Close()
				t.Fatalf("Append(%d,%d): %v", s, i, err)
			}
			ptrs[s][i] = ptr
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close(%d): %v", s, err)
		}
		raw, err := os.Open(path)
		if err != nil {
			t.Fatalf("Open(%d): %v", s, err)
		}
		defer raw.Close()
		vf := &File{ID: fileID, Path: path, File: raw}
		vf.currentWritable.Store(true)
		files[s] = vf
	}

	var win ReadAheadWindow
	dst := make([]byte, 0, 4096)
	// Strictly interleave: seg0[0], seg1[0], seg2[0], seg0[1], seg1[1], ...
	for i := 0; i < perSegRec; i++ {
		for s := 0; s < segs; s++ {
			got, _, err := files[s].ReadUnsafeToWithWindow(ptrs[s][i], true, dst[:0], &win)
			if err != nil {
				t.Fatalf("interleaved ReadUnsafeToWithWindow(seg=%d, i=%d): %v", s, i, err)
			}
			if !bytes.Equal(got, wants[s][i]) {
				t.Fatalf("interleaved mismatch(seg=%d, i=%d)", s, i)
			}
		}
	}
	// With a 1-slot window, 120 strictly interleaved reads would issue 120
	// ReadAt calls. With 4 x 64 KiB slots, 3 segments x ~50 KiB each need <= 6
	// total ReadAt calls.
	if win.Reads() > 6 {
		t.Fatalf("interleaved 3-segment scan issued %d ReadAt calls for %d records, want <= 6", win.Reads(), segs*perSegRec)
	}
	if win.Hits() < segs*perSegRec-6 {
		t.Fatalf("interleaved 3-segment scan hits=%d, want >= %d", win.Hits(), segs*perSegRec-6)
	}
}

// TestReadAheadWindow_18SegmentInterleavedNoThrash verifies that a sorted scan
// alternating across 18 active unmapped leaf_vlog segments (e.g. under
// flush_apply_concurrency=8 with CurrentWritableMmap=false) stays resident in
// the 24-slot ReadAheadWindow without LRU thrashing, while single-segment scans
// keep lazy allocation bounded to 1 slot (128 KiB).
func TestReadAheadWindow_18SegmentInterleavedNoThrash(t *testing.T) {
	dir := t.TempDir()
	const (
		segs      = 18
		perSegRec = 16
	)
	files := make([]*File, segs)
	ptrs := make([][]page.ValuePtr, segs)
	wants := make([][][]byte, segs)
	for s := 0; s < segs; s++ {
		path := filepath.Join(dir, fmt.Sprintf("value-l0-seg-%02d.log", s+1))
		fileID, err := EncodeFileID(0, uint32(s+1))
		if err != nil {
			t.Fatalf("EncodeFileID(%d): %v", s, err)
		}
		w, err := NewWriter(path, fileID)
		if err != nil {
			t.Fatalf("NewWriter(%d): %v", s, err)
		}
		ptrs[s] = make([]page.ValuePtr, perSegRec)
		wants[s] = make([][]byte, perSegRec)
		for i := 0; i < perSegRec; i++ {
			val := bytes.Repeat([]byte{byte('a' + ((s*perSegRec + i) % 26))}, 1500)
			wants[s][i] = val
			ptr, err := w.Append(0, nil, uint64(s*1000+i+1), val)
			if err != nil {
				_ = w.Close()
				t.Fatalf("Append(%d,%d): %v", s, i, err)
			}
			ptrs[s][i] = ptr
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close(%d): %v", s, err)
		}
		raw, err := os.Open(path)
		if err != nil {
			t.Fatalf("Open(%d): %v", s, err)
		}
		defer raw.Close()
		vf := &File{ID: fileID, Path: path, File: raw}
		vf.currentWritable.Store(true)
		files[s] = vf
	}

	// Single-segment scan must allocate only 1 slot (128 KiB), not all 24 slots.
	var singleWin ReadAheadWindow
	dst := make([]byte, 0, 4096)
	if _, _, err := files[0].ReadUnsafeToWithWindow(ptrs[0][0], true, dst[:0], &singleWin); err != nil {
		t.Fatalf("single-segment read: %v", err)
	}
	if len(singleWin.buf) != readAheadWindowSlotBytes {
		t.Fatalf("single-segment lazy backing=%d want %d", len(singleWin.buf), readAheadWindowSlotBytes)
	}

	// 18-segment strictly interleaved scan must keep all 18 segments warm.
	var win ReadAheadWindow
	for i := 0; i < perSegRec; i++ {
		for s := 0; s < segs; s++ {
			got, _, err := files[s].ReadUnsafeToWithWindow(ptrs[s][i], true, dst[:0], &win)
			if err != nil {
				t.Fatalf("interleaved ReadUnsafeToWithWindow(seg=%d, i=%d): %v", s, i, err)
			}
			if !bytes.Equal(got, wants[s][i]) {
				t.Fatalf("interleaved mismatch(seg=%d, i=%d)", s, i)
			}
		}
	}
	if win.Reads() > 36 {
		t.Fatalf("interleaved 18-segment scan issued %d ReadAt calls for %d records, want <= 36", win.Reads(), segs*perSegRec)
	}
	if win.Hits() < segs*perSegRec-36 {
		t.Fatalf("interleaved 18-segment scan hits=%d, want >= %d", win.Hits(), segs*perSegRec-36)
	}
}
