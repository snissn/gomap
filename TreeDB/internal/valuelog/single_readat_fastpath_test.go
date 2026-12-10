package valuelog

import (
	"bytes"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	templ "github.com/snissn/gomap/TreeDB/template"
)

type countingReaderAt struct {
	r     io.ReaderAt
	calls atomic.Int64
}

func (c *countingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.calls.Add(1)
	return c.r.ReadAt(p, off)
}

func TestReadAtWithDictTo_SingleReadAtFastPath(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "value-000001.log")
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	wantRaw := bytes.Repeat([]byte("raw-single-readat-payload-"), 16)
	rawPtr, err := w.Append(0, nil, 1, wantRaw)
	if err != nil {
		_ = w.Close()
		t.Fatalf("Append raw: %v", err)
	}
	wantGrouped := [][]byte{
		bytes.Repeat([]byte("grouped-val-0-"), 32),
		bytes.Repeat([]byte("grouped-val-1-"), 32),
	}
	groupedPtrs, err := w.AppendFrame(0, nil, []Record{
		{RID: 2, Value: wantGrouped[0]},
		{RID: 3, Value: wantGrouped[1]},
	})
	if err != nil {
		_ = w.Close()
		t.Fatalf("AppendFrame: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}

	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()

	// Anti-regression: non-grouped verified read with record-length hint must issue exactly 1 ReadAt.
	cr := &countingReaderAt{r: f}
	dst := make([]byte, 0, len(wantRaw))
	got, usedDst, err := ReadAtWithDictTo(cr, rawPtr, true, nil, nil, nil, templ.DecodeOptions{}, dst)
	if err != nil {
		t.Fatalf("ReadAtWithDictTo raw: %v", err)
	}
	if !bytes.Equal(got, wantRaw) {
		t.Fatalf("raw payload mismatch: got %d bytes want %d", len(got), len(wantRaw))
	}
	if !usedDst {
		t.Fatalf("expected non-grouped single-ReadAt fast path to reuse caller dst")
	}
	if calls := cr.calls.Load(); calls != 1 {
		t.Fatalf("non-grouped ReadAt calls = %d, want 1", calls)
	}

	// Anti-regression: grouped verified read with record-length hint must issue exactly 1 ReadAt.
	for i, ptr := range groupedPtrs {
		cr.calls.Store(0)
		gotVal, _, err := ReadAtWithDictTo(cr, ptr, true, nil, nil, nil, templ.DecodeOptions{}, nil)
		if err != nil {
			t.Fatalf("ReadAtWithDictTo grouped[%d]: %v", i, err)
		}
		if !bytes.Equal(gotVal, wantGrouped[i]) {
			t.Fatalf("grouped[%d] payload mismatch", i)
		}
		if calls := cr.calls.Load(); calls != 1 {
			t.Fatalf("grouped[%d] ReadAt calls = %d, want 1", i, calls)
		}
	}

	// Corrupt hint larger than file must fall back and return ErrCorrupt (not EOF).
	badHint := rawPtr
	badHint.Length = uint32(1 << 20)
	if _, _, err := ReadAtWithDictTo(f, badHint, true, nil, nil, nil, templ.DecodeOptions{}, nil); err != ErrCorrupt {
		t.Fatalf("oversized hint err = %v, want ErrCorrupt", err)
	}

	// Corrupt CRC must be caught on the single-ReadAt fast path.
	rawBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	corruptHeader := append([]byte(nil), rawBytes...)
	corruptHeader[int(rawPtr.Offset-4)+5] ^= 0x01 // flip header flags byte
	crCorrupt := &countingReaderAt{r: bytes.NewReader(corruptHeader)}
	if _, _, err := ReadAtWithDictTo(crCorrupt, rawPtr, true, nil, nil, nil, templ.DecodeOptions{}, nil); err != ErrCorrupt {
		t.Fatalf("corrupt header err = %v, want ErrCorrupt", err)
	}
	if calls := crCorrupt.calls.Load(); calls != 1 {
		t.Fatalf("corrupt header ReadAt calls = %d, want 1", calls)
	}

	corruptPayload := append([]byte(nil), rawBytes...)
	corruptPayload[int(rawPtr.Offset-4)+HeaderSize] ^= 0xff // flip first payload byte
	if _, _, err := ReadAtWithDictTo(bytes.NewReader(corruptPayload), rawPtr, true, nil, nil, nil, templ.DecodeOptions{}, nil); err != ErrCorrupt {
		t.Fatalf("corrupt payload err = %v, want ErrCorrupt", err)
	}
}

func TestReadViaMmap_ContiguousCRCDetectsHeaderAndPayloadCorruption(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "value-000001.log")
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	payload := bytes.Repeat([]byte("mmap-contiguous-crc-check-"), 16)
	ptr, err := w.Append(0, nil, 7, payload)
	if err != nil {
		_ = w.Close()
		t.Fatalf("Append: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	f := &File{ID: fileID, Path: path}
	f.fileSize.Store(int64(len(data)))
	f.mmapData.Store(data)

	// Happy path across all three mmap read entrypoints.
	if got, err, ok := f.readViaMmapView(ptr, true); !ok || err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("readViaMmapView happy path failed: ok=%v err=%v", ok, err)
	}
	if got, _, err, ok := f.readViaMmapViewTo(ptr, true, nil); !ok || err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("readViaMmapViewTo happy path failed: ok=%v err=%v", ok, err)
	}
	if got, err, ok := f.readViaMmapAppend(ptr, true, nil); !ok || err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("readViaMmapAppend happy path failed: ok=%v err=%v", ok, err)
	}

	// Corrupt a header byte (RID) and verify all three return ErrCorrupt.
	badHdr := append([]byte(nil), data...)
	ridOff := int(ptr.Offset-4) + 8
	binary.LittleEndian.PutUint64(badHdr[ridOff:ridOff+8], 999)
	f.mmapData.Store(badHdr)
	if _, err, ok := f.readViaMmapView(ptr, true); !ok || err != ErrCorrupt {
		t.Fatalf("readViaMmapView corrupt header: ok=%v err=%v, want ErrCorrupt", ok, err)
	}
	if _, _, err, ok := f.readViaMmapViewTo(ptr, true, nil); !ok || err != ErrCorrupt {
		t.Fatalf("readViaMmapViewTo corrupt header: ok=%v err=%v, want ErrCorrupt", ok, err)
	}
	if _, err, ok := f.readViaMmapAppend(ptr, true, nil); !ok || err != ErrCorrupt {
		t.Fatalf("readViaMmapAppend corrupt header: ok=%v err=%v, want ErrCorrupt", ok, err)
	}

	// Corrupt a payload byte and verify all three return ErrCorrupt.
	badPay := append([]byte(nil), data...)
	badPay[int(ptr.Offset-4)+HeaderSize+3] ^= 0x5a
	f.mmapData.Store(badPay)
	if _, err, ok := f.readViaMmapView(ptr, true); !ok || err != ErrCorrupt {
		t.Fatalf("readViaMmapView corrupt payload: ok=%v err=%v, want ErrCorrupt", ok, err)
	}
	if _, _, err, ok := f.readViaMmapViewTo(ptr, true, nil); !ok || err != ErrCorrupt {
		t.Fatalf("readViaMmapViewTo corrupt payload: ok=%v err=%v, want ErrCorrupt", ok, err)
	}
	if _, err, ok := f.readViaMmapAppend(ptr, true, nil); !ok || err != ErrCorrupt {
		t.Fatalf("readViaMmapAppend corrupt payload: ok=%v err=%v, want ErrCorrupt", ok, err)
	}
}
