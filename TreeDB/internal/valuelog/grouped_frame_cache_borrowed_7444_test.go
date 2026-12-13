package valuelog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/snissn/gomap/TreeDB/page"
	templ "github.com/snissn/gomap/TreeDB/template"
)

func setupBorrowed7444GroupedFile(t *testing.T, k int) (*Manager, *File, []page.ValuePtr, [][]byte, COWReadLimits) {
	t.Helper()
	dir := t.TempDir()
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "value-l0-000001.log")
	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatal(err)
	}
	w.SetBlockCompression(BlockCodecLZ4, true)
	recs := make([]Record, k)
	want := make([][]byte, k)
	for i := 0; i < k; i++ {
		val := bytes.Repeat([]byte(fmt.Sprintf("borrowed-7444-val-%03d|", i)), 32)
		want[i] = val
		recs[i] = Record{RID: uint64(i + 1), Value: val}
	}
	ptrs, err := w.AppendFrame(0, nil, recs)
	if err != nil {
		_ = w.Close()
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	m, err := NewManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	m.SetGroupedFrameCacheEntries(64)
	m.SetGroupedFrameCacheMaxBytes(4 << 20)

	f := m.files[fileID]
	if f == nil {
		t.Fatal("missing registered value-log file")
	}
	limits := COWReadLimits{MaxRecordBytes: 1 << 20, MaxRawBytes: 1 << 20, MaxValueBytes: 1 << 20}

	// Populate groupedFrameCache via canonical verified COW decode.
	shape0, err := f.InspectCOWRecord(ptrs[0], limits)
	if err != nil {
		t.Fatalf("InspectCOWRecord: %v", err)
	}
	dec, err := NewCOWBlockDecoder(shape0.Codec, shape0.RawBytes, shape0.PayloadBytes(), func(COWDecoderAllocationSizes) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer dec.Close()
	input := make([]byte, shape0.PayloadBytes())
	raw := make([]byte, 0, shape0.RawBytes)
	outScratch := make([]byte, shape0.ValueBytes)
	if _, err := f.ReadCOWRecordAndCache(ptrs[0], shape0, input, raw, outScratch, dec.Decode); err != nil {
		t.Fatalf("ReadCOWRecordAndCache: %v", err)
	}
	return m, f, ptrs, want, limits
}

func TestBorrowVerifiedCOWGroupedValueCached_7444_HitCapAndReentrant(t *testing.T) {
	_, f, ptrs, want, limits := setupBorrowed7444GroupedFile(t, 8)

	for i, ptr := range ptrs {
		var seen []byte
		handled, err := f.BorrowVerifiedCOWGroupedValueCached(ptr, limits, nil, func(val []byte) error {
			if cap(val) != len(val) {
				return fmt.Errorf("subIndex %d cap(val)=%d want len(val)=%d", i, cap(val), len(val))
			}
			if !bytes.Equal(val, want[i]) {
				return fmt.Errorf("subIndex %d value mismatch", i)
			}
			// Re-entrant borrowed read on the SAME frame & shard inside fn must NOT deadlock.
			nextIdx := (i + 1) % len(ptrs)
			nestedHandled, nestedErr := f.BorrowVerifiedCOWGroupedValueCached(ptrs[nextIdx], limits, nil, func(inner []byte) error {
				if !bytes.Equal(inner, want[nextIdx]) {
					return fmt.Errorf("nested subIndex %d mismatch", nextIdx)
				}
				return nil
			})
			if nestedErr != nil || !nestedHandled {
				return fmt.Errorf("nested borrowed read: handled=%v err=%v", nestedHandled, nestedErr)
			}
			seen = bytes.Clone(val)
			return nil
		})
		if err != nil || !handled {
			t.Fatalf("subIndex %d: handled=%v err=%v", i, handled, err)
		}
		if !bytes.Equal(seen, want[i]) {
			t.Fatalf("subIndex %d seen mismatch", i)
		}
	}

	// Re-entrant cache clear (evictSlotLocked -> slot.mu.Lock) inside fn must NOT deadlock,
	// and the borrowed slice must remain intact until fn returns.
	cache := f.groupedFrameCache.Load()
	if cache == nil {
		t.Fatal("expected groupedFrameCache to be populated")
	}
	if cache.retained() == 0 {
		t.Fatal("expected retained bytes > 0 before clear")
	}
	var retainedDuringFn uint64
	handled, err := f.BorrowVerifiedCOWGroupedValueCached(ptrs[0], limits, nil, func(val []byte) error {
		cache.clear()
		retainedDuringFn = cache.retained()
		if !bytes.Equal(val, want[0]) {
			return errors.New("borrowed slice corrupted after re-entrant cache.clear()")
		}
		return nil
	})
	if err != nil || !handled {
		t.Fatalf("re-entrant clear borrowed read: handled=%v err=%v", handled, err)
	}
	if retainedDuringFn == 0 {
		t.Fatal("expected retained bytes > 0 while borrowed pin was held during clear")
	}
	if got := cache.retained(); got != 0 {
		t.Fatalf("expected retained bytes == 0 after borrowed pin released, got %d", got)
	}
}

func TestBorrowVerifiedCOWGroupedValueCached_7444_ConcurrentClearDeferredRelease(t *testing.T) {
	_, f, ptrs, want, limits := setupBorrowed7444GroupedFile(t, 16)
	cache := f.groupedFrameCache.Load()
	if cache == nil {
		t.Fatal("expected groupedFrameCache")
	}

	inCallback := make(chan struct{})
	releaseCallback := make(chan struct{})
	clearDone := make(chan struct{})

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-inCallback
		cache.clear()
		close(clearDone)
	}()

	handled, err := f.BorrowVerifiedCOWGroupedValueCached(ptrs[3], limits, nil, func(val []byte) error {
		close(inCallback)
		<-clearDone
		// Buffer must still be retained & readable after concurrent clear() returned.
		if cache.retained() == 0 {
			return errors.New("cache.retained() dropped to 0 before borrowed callback finished")
		}
		if !bytes.Equal(val, want[3]) {
			return errors.New("borrowed bytes changed after concurrent clear()")
		}
		close(releaseCallback)
		return nil
	})
	wg.Wait()
	if err != nil || !handled {
		t.Fatalf("concurrent clear read: handled=%v err=%v", handled, err)
	}
	if got := cache.retained(); got != 0 {
		t.Fatalf("expected retained bytes == 0 after callback exit, got %d", got)
	}
}

func TestBorrowVerifiedCOWGroupedValueCached_7444_TemplateAndCompactLeafFallback(t *testing.T) {
	_, f, ptrs, _, limits := setupBorrowed7444GroupedFile(t, 4)

	shape0, err := f.InspectCOWRecord(ptrs[0], limits)
	if err != nil {
		t.Fatalf("InspectCOWRecord: %v", err)
	}

	// Template-encoded payload must miss cleanly (handled=false, err=nil).
	templPayload, err := templ.EncodePayload(7, [][]byte{[]byte("gap")})
	if err != nil {
		t.Fatal(err)
	}
	var templOffsets [MaxFrameK + 1]uint32
	templOffsets[0] = 0
	templOffsets[1] = uint32(len(templPayload))
	templShape := shape0
	templShape.frame.K = 1
	templShape.RawBytes = uint64(len(templPayload))
	templShape.ValueBytes = uint64(len(templPayload))
	if !f.groupedFrameCacheStoreCOWVerified(int64(ptrs[0].Offset-4), templShape, templOffsets, append([]byte(nil), templPayload...), false) {
		t.Fatal("template COW store failed")
	}
	called := false
	handled, err := f.BorrowVerifiedCOWGroupedValueCached(ptrs[0], limits, nil, func([]byte) error {
		called = true
		return nil
	})
	if err != nil || handled || called {
		t.Fatalf("template payload: handled=%v called=%v err=%v", handled, called, err)
	}

	// Compact-leaf payload must also miss cleanly.
	compactLeaf := make([]byte, compactLeafPagePayloadHeaderSize+16)
	copy(compactLeaf, compactLeafPagePayloadMagic[:])
	binary.LittleEndian.PutUint16(compactLeaf[len(compactLeafPagePayloadMagic):], 8)
	binary.LittleEndian.PutUint16(compactLeaf[len(compactLeafPagePayloadMagic)+2:], 8)
	var compactOffsets [MaxFrameK + 1]uint32
	compactOffsets[0] = 0
	compactOffsets[1] = uint32(len(compactLeaf))
	compactShape := shape0
	compactShape.frame.K = 1
	compactShape.RawBytes = uint64(len(compactLeaf))
	compactShape.ValueBytes = uint64(len(compactLeaf))
	if !f.groupedFrameCacheStoreCOWVerified(int64(ptrs[0].Offset-4), compactShape, compactOffsets, compactLeaf, false) {
		t.Fatal("compact-leaf COW store failed")
	}
	handled, err = f.BorrowVerifiedCOWGroupedValueCached(ptrs[0], limits, nil, func([]byte) error {
		called = true
		return nil
	})
	if err != nil || handled || called {
		t.Fatalf("compact-leaf payload: handled=%v called=%v err=%v", handled, called, err)
	}
}

func TestBorrowVerifiedCOWGroupedValueCached_7444_PanicReleasesPin(t *testing.T) {
	_, f, ptrs, _, limits := setupBorrowed7444GroupedFile(t, 4)
	cache := f.groupedFrameCache.Load()
	if cache == nil {
		t.Fatal("expected groupedFrameCache")
	}

	didPanic := false
	func() {
		defer func() {
			if recover() != nil {
				didPanic = true
			}
		}()
		_, _ = f.BorrowVerifiedCOWGroupedValueCached(ptrs[0], limits, nil, func([]byte) error {
			cache.clear()
			panic("boom-7444")
		})
	}()
	if !didPanic {
		t.Fatal("expected panic")
	}
	if got := cache.retained(); got != 0 {
		t.Fatalf("expected retained bytes == 0 after panic unpin, got %d", got)
	}
}

func BenchmarkCOWGroupedFrameCache_7444_CopyVsBorrow(b *testing.B) {
	for _, valSize := range []int{1024, 8192} {
		b.Run(fmt.Sprintf("val_%dB", valSize), func(b *testing.B) {
			dir := b.TempDir()
			fileID, err := EncodeFileID(0, 1)
			if err != nil {
				b.Fatal(err)
			}
			path := filepath.Join(dir, "value-l0-000001.log")
			w, err := NewWriter(path, fileID)
			if err != nil {
				b.Fatal(err)
			}
			w.SetBlockCompression(BlockCodecLZ4, true)
			const k = 32
			recs := make([]Record, k)
			for i := 0; i < k; i++ {
				val := bytes.Repeat([]byte{byte('a' + (i % 26))}, valSize)
				recs[i] = Record{RID: uint64(i + 1), Value: val}
			}
			ptrs, err := w.AppendFrame(0, nil, recs)
			if err != nil {
				_ = w.Close()
				b.Fatal(err)
			}
			if err := w.Close(); err != nil {
				b.Fatal(err)
			}

			m, err := NewManager(dir)
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = m.Close() }()
			m.SetGroupedFrameCacheEntries(64)
			m.SetGroupedFrameCacheMaxBytes(4 << 20)
			f := m.files[fileID]
			limits := COWReadLimits{MaxRecordBytes: 1 << 20, MaxRawBytes: 1 << 20, MaxValueBytes: 1 << 20}
			shape0, err := f.InspectCOWRecord(ptrs[0], limits)
			if err != nil {
				b.Fatal(err)
			}
			dec, err := NewCOWBlockDecoder(shape0.Codec, shape0.RawBytes, shape0.PayloadBytes(), func(COWDecoderAllocationSizes) error { return nil })
			if err != nil {
				b.Fatal(err)
			}
			defer dec.Close()
			input := make([]byte, shape0.PayloadBytes())
			raw := make([]byte, 0, shape0.RawBytes)
			outScratch := make([]byte, shape0.ValueBytes)
			if _, err := f.ReadCOWRecordAndCache(ptrs[0], shape0, input, raw, outScratch, dec.Decode); err != nil {
				b.Fatal(err)
			}

			b.Run("CopyIntoDst", func(b *testing.B) {
				dst := make([]byte, 0, valSize)
				var sink byte
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					out, hit := f.CopyVerifiedCOWGroupedValueCached(ptrs[i%k], limits, nil, dst[:0], true, false)
					if !hit {
						b.Fatal("expected hit")
					}
					sink ^= out[0]
				}
				if sink == 255 {
					b.Log(sink)
				}
			})

			b.Run("BorrowZeroCopy", func(b *testing.B) {
				var sink byte
				fn := func(val []byte) error {
					sink ^= val[0]
					return nil
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					handled, err := f.BorrowVerifiedCOWGroupedValueCached(ptrs[i%k], limits, nil, fn)
					if err != nil || !handled {
						b.Fatalf("expected hit: handled=%v err=%v", handled, err)
					}
				}
				if sink == 255 {
					b.Log(sink)
				}
			})
		})
	}
}
