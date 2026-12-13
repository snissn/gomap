package valuelog

import (
	"bytes"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/page"
)

func TestFileStructSizeUnchanged(t *testing.T) {
	if ^uintptr(0)>>63 == 0 {
		t.Skip("64-bit struct size assertion")
	}
	if got := unsafe.Sizeof(File{}); got != 3128 {
		t.Fatalf("unsafe.Sizeof(valuelog.File{}) = %d, want 3128 (preserve exact layout)", got)
	}
}

func TestManagerUpfrontOverEOFMmap_ActiveLeafAndValueSegments(t *testing.T) {
	if runtime.GOOS == "windows" || runtime.GOOS == "js" || runtime.GOOS == "wasip1" {
		t.Skip("mmap not supported on this platform")
	}

	cases := []struct {
		name        string
		lane        uint32
		fileName    string
		wantMinSize int
	}{
		{
			name:        "active_leaf_vlog",
			lane:        ReservedLeafLogLaneID,
			fileName:    "value-l255-000001.log",
			wantMinSize: 64 << 20,
		},
		{
			name:        "active_value_vlog",
			lane:        0,
			fileName:    "value-l0-000001.log",
			wantMinSize: 288 << 20,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			fileID := mustEncodeFileID(t, tc.lane, 1)
			path := filepath.Join(dir, tc.fileName)

			w, err := NewWriter(path, fileID)
			if err != nil {
				t.Fatalf("NewWriter: %v", err)
			}
			defer func() { _ = w.Close() }()

			mgr, err := NewManager(dir)
			if err != nil {
				t.Fatalf("NewManager: %v", err)
			}
			defer func() { _ = mgr.Close() }()
			mgr.SetCurrentWritableMmapEnabled(true)

			w.SetFlushedSizeObserver(mgr.NoteFlushedFileSize)

			if err := mgr.RegisterSegment(path, fileID); err != nil {
				t.Fatalf("RegisterSegment: %v", err)
			}
			if err := mgr.PromoteCurrentWritableReplacing(fileID, 0); err != nil {
				t.Fatalf("PromoteCurrentWritableReplacing: %v", err)
			}

			f, err := mgr.fileFor(fileID)
			if err != nil {
				t.Fatalf("fileFor: %v", err)
			}
			data, _ := f.mmapData.Load().([]byte)
			if len(data) < tc.wantMinSize {
				t.Fatalf("upfront over-EOF mmap len=%d, want >= %d", len(data), tc.wantMinSize)
			}
			if got := f.remapCount.Load(); got != 1 {
				t.Fatalf("remapCount after promote = %d, want 1", got)
			}
			if got := f.deadMappingsCount.Load(); got != 0 {
				t.Fatalf("deadMappingsCount after promote = %d, want 0", got)
			}

			// Append via normal write path and verify immediate mmap read with 0 fallbacks.
			val1 := bytes.Repeat([]byte("A"), 2048)
			ptr1, err := w.Append(0, nil, 1, val1)
			if err != nil {
				t.Fatalf("Append: %v", err)
			}
			if err := w.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}
			if gotVerified := f.verifiedFileSize.Load(); gotVerified < w.Size() {
				t.Fatalf("verifiedFileSize=%d < writer.Size()=%d after Flush", gotVerified, w.Size())
			}

			// Also append via AppendRawFramesWritevInto to verify writev advances writtenFileBytes + observer.
			recs := make([]Record, 16)
			for i := range recs {
				recs[i] = Record{
					RID:   uint64(10 + i),
					Value: bytes.Repeat([]byte{byte('a' + i)}, 1024),
				}
			}
			ptrs := make([]page.ValuePtr, len(recs))
			ptrs, _, err = w.AppendRawFramesWritevInto(recs, 8, ptrs)
			if err != nil {
				t.Fatalf("AppendRawFramesWritevInto: %v", err)
			}
			if err := w.Flush(); err != nil {
				t.Fatalf("Flush after writev: %v", err)
			}
			if gotVerified := f.verifiedFileSize.Load(); gotVerified < w.Size() {
				t.Fatalf("verifiedFileSize=%d < writer.Size()=%d after writev", gotVerified, w.Size())
			}

			// Read back via ReadUnsafe, ReadAppend, and Read.
			got1, err := f.ReadUnsafe(ptr1, true)
			if err != nil || !bytes.Equal(got1, val1) {
				t.Fatalf("ReadUnsafe(ptr1) err=%v match=%v", err, bytes.Equal(got1, val1))
			}
			for i, p := range ptrs {
				got, err := f.ReadAppend(p, true, nil)
				if err != nil || !bytes.Equal(got, recs[i].Value) {
					t.Fatalf("ReadAppend(ptrs[%d]) err=%v match=%v", i, err, bytes.Equal(got, recs[i].Value))
				}
			}
			got1Safe, err := f.Read(ptr1, true)
			if err != nil || !bytes.Equal(got1Safe, val1) {
				t.Fatalf("Read(ptr1) err=%v match=%v", err, bytes.Equal(got1Safe, val1))
			}

			if got := f.mmapReadMissNoMapping.Load(); got != 0 {
				t.Fatalf("mmapReadMissNoMapping = %d, want 0", got)
			}
			if got := f.mmapReadFallbackReadAt.Load(); got != 0 {
				t.Fatalf("mmapReadFallbackReadAt = %d, want 0", got)
			}
			if got := f.remapCount.Load(); got != 1 {
				t.Fatalf("remapCount = %d, want 1", got)
			}
			if got := f.deadMappingsCount.Load(); got != 0 {
				t.Fatalf("deadMappingsCount = %d, want 0", got)
			}
			if got := f.totalMmapReadHits(); got < uint64(len(ptrs)+2) {
				t.Fatalf("totalMmapReadHits = %d, want >= %d", got, len(ptrs)+2)
			}

			// Past-EOF read within the virtual reservation MUST be rejected without SIGBUS.
			pastEOF := page.ValuePtr{
				FileID: fileID,
				Offset: uint64(w.Size() + 4096),
				Length: 1024,
			}
			if _, err := f.ReadUnsafe(pastEOF, true); err == nil {
				t.Fatalf("past-EOF read unexpectedly succeeded")
			}
		})
	}
}

func TestEffectiveMappedFileBytesAndColdestSealedEvictionConcurrentReaders(t *testing.T) {
	if runtime.GOOS == "windows" || runtime.GOOS == "js" || runtime.GOOS == "wasip1" {
		t.Skip("mmap not supported on this platform")
	}
	withMappedSealedBudget(t, 2)
	withMappedSealedBytesBudget(t, 64<<10) // Far smaller than 288 MiB virtual reservation, fits two tiny files!

	dir := t.TempDir()
	mgr, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()
	mgr.SetCurrentWritableMmapEnabled(true)

	type seg struct {
		id  uint32
		ptr page.ValuePtr
		val []byte
	}
	segs := make([]seg, 3)
	for i := 0; i < 3; i++ {
		id := mustEncodeFileID(t, 0, uint32(i+1))
		path := segmentPathForID(dir, id)
		w, err := NewWriter(path, id)
		if err != nil {
			t.Fatalf("NewWriter(%d): %v", i, err)
		}
		w.SetFlushedSizeObserver(mgr.NoteFlushedFileSize)
		if err := mgr.RegisterSegment(path, id); err != nil {
			_ = w.Close()
			t.Fatalf("RegisterSegment(%d): %v", i, err)
		}
		prevID := uint32(0)
		if i > 0 {
			prevID = segs[i-1].id
		}
		if err := mgr.PromoteCurrentWritableReplacing(id, prevID); err != nil {
			_ = w.Close()
			t.Fatalf("PromoteCurrentWritableReplacing(%d): %v", i, err)
		}
		val := bytes.Repeat([]byte{byte('x' + i)}, 4096)
		ptr, err := w.Append(0, nil, uint64(i+1), val)
		if err != nil {
			_ = w.Close()
			t.Fatalf("Append(%d): %v", i, err)
		}
		if err := w.Flush(); err != nil {
			_ = w.Close()
			t.Fatalf("Flush(%d): %v", i, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close(%d): %v", i, err)
		}
		segs[i] = seg{id: id, ptr: ptr, val: val}
	}

	// Demote segs[2] so all 3 are sealed.
	mgr.DemoteCurrentWritable(segs[2].id)

	f0 := mgr.files[segs[0].id]
	f1 := mgr.files[segs[1].id]
	f2 := mgr.files[segs[2].id]

	// Because effectiveMappedFileBytes charges actual file bytes (~4 KiB) instead of
	// 288 MiB virtual tail, f0 and f1 stayed mapped when demoted within 64 KiB budget!
	if data, _ := f0.mmapData.Load().([]byte); len(data) == 0 {
		t.Fatalf("expected f0 to remain mapped using effectiveMappedFileBytes (actual size << 64KiB)")
	}
	if data, _ := f1.mmapData.Load().([]byte); len(data) == 0 {
		t.Fatalf("expected f1 to remain mapped using effectiveMappedFileBytes (actual size << 64KiB)")
	}

	// Capture a live zero-copy mmap view from f0 before eviction, then spin
	// concurrent readers verifying view0 directly across MADV_DONTNEED eviction.
	// File-backed MAP_SHARED MADV_DONTNEED preserves virtual addresses and
	// re-faults pages cleanly from the kernel page cache on demand.
	view0, err := f0.ReadUnsafe(segs[0].ptr, true)
	if err != nil || !bytes.Equal(view0, segs[0].val) {
		t.Fatalf("initial ReadUnsafe(f0): err=%v match=%v", err, bytes.Equal(view0, segs[0].val))
	}

	// Make f1 hot so f0 is strictly colder than f1.
	for i := 0; i < 10; i++ {
		got, err := f1.ReadUnsafe(segs[1].ptr, true)
		if err != nil || !bytes.Equal(got, segs[1].val) {
			t.Fatalf("warm f1 read %d: err=%v", i, err)
		}
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					if !bytes.Equal(view0, segs[0].val) {
						errCh <- ErrCorrupt
						return
					}
				}
			}
		}()
	}

	// Trigger lazy mmap on f2: budget is 2 sealed segments, so coldest sealed (f0)
	// must be evicted with MADV_DONTNEED and f2 must be admitted!
	got2, err := f2.ReadUnsafe(segs[2].ptr, true)
	if err != nil || !bytes.Equal(got2, segs[2].val) {
		close(stop)
		wg.Wait()
		t.Fatalf("ReadUnsafe(f2): err=%v match=%v", err, bytes.Equal(got2, segs[2].val))
	}

	close(stop)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent reader failed during MADV_DONTNEED eviction: %v", err)
	}

	if data, _ := f2.mmapData.Load().([]byte); len(data) == 0 {
		t.Fatalf("expected hot newly-sealed f2 to be admitted via coldest-sealed eviction")
	}
	if data, _ := f0.mmapData.Load().([]byte); len(data) != 0 {
		t.Fatalf("expected coldest sealed f0 to be evicted, got mapped len=%d", len(data))
	}
	if data, _ := f1.mmapData.Load().([]byte); len(data) == 0 {
		t.Fatalf("expected hot sealed f1 to remain mapped")
	}
	if dead := f0.deadMappingsCount.Load(); dead == 0 {
		t.Fatalf("expected evicted f0 mapping to move to deadMappings")
	}
}

func TestWriterPublishesMonotonicFlushedSizeOnWriteAndWritevAndRotate(t *testing.T) {
	dir := t.TempDir()
	id1 := mustEncodeFileID(t, 0, 1)
	id2 := mustEncodeFileID(t, 0, 2)
	path1 := segmentPathForID(dir, id1)
	path2 := segmentPathForID(dir, id2)

	w, err := NewWriter(path1, id1)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	defer func() { _ = w.Close() }()

	observed := make(map[uint32]int64)
	w.SetFlushedSizeObserver(func(fileID uint32, flushedBytes int64) {
		if flushedBytes < observed[fileID] {
			t.Errorf("non-monotonic flushedBytes for %d: %d < %d", fileID, flushedBytes, observed[fileID])
		}
		observed[fileID] = flushedBytes
	})

	if _, err := w.Append(0, nil, 1, bytes.Repeat([]byte("w"), 512)); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if observed[id1] != w.Size() || observed[id1] <= 0 {
		t.Fatalf("observed[id1]=%d want %d", observed[id1], w.Size())
	}

	// RotateTo must reset writtenFileBytes so id2 reports its own size, not id1+id2.
	if err := w.RotateTo(path2, id2); err != nil {
		t.Fatalf("RotateTo: %v", err)
	}
	if _, err := w.Append(0, nil, 2, bytes.Repeat([]byte("z"), 256)); err != nil {
		t.Fatalf("Append id2: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush id2: %v", err)
	}
	if observed[id2] != w.Size() {
		t.Fatalf("observed[id2]=%d want %d (must reset writtenFileBytes on RotateTo)", observed[id2], w.Size())
	}
}
