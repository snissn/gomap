package valuelog

import (
	"bytes"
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
