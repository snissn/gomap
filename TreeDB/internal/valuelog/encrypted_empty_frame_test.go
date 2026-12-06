package valuelog

import (
	"bytes"
	"errors"
	"io"
	"os"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/crypto"
	"github.com/snissn/gomap/TreeDB/page"
)

func TestEncryptedEmptyGroupedFrameReadAndCache(t *testing.T) {
	codecs := []struct {
		name             string
		blockCompression bool
		blockCodec       BlockCodec
	}{
		{name: "off", blockCompression: false, blockCodec: BlockCodecSnappy},
		{name: "snappy", blockCompression: true, blockCodec: BlockCodecSnappy},
		{name: "lz4", blockCompression: true, blockCodec: BlockCodecLZ4},
		{name: "zstd", blockCompression: true, blockCodec: BlockCodecZSTD},
	}

	for _, codec := range codecs {
		codec := codec
		for _, k := range []int{1, 3} {
			k := k
			t.Run(codec.name+"_k"+string(rune('0'+k)), func(t *testing.T) {
				dir := t.TempDir()
				fileID, err := EncodeFileID(0, 1)
				if err != nil {
					t.Fatalf("EncodeFileID: %v", err)
				}
				path := SegmentPath(dir, fileID)

				fc := newTestFrameCipher(t, 1, 0x42)
				w, err := NewWriter(path, fileID)
				if err != nil {
					t.Fatalf("NewWriter: %v", err)
				}
				w.SetCipher(fc)
				w.SetBlockCompression(codec.blockCodec, codec.blockCompression)

				recs := make([]Record, k)
				for i := 0; i < k; i++ {
					recs[i] = Record{RID: uint64(i + 1), Value: []byte{}}
				}
				ptrs, err := w.AppendFrame(0, nil, recs)
				if err != nil {
					_ = w.Close()
					t.Fatalf("AppendFrame(k=%d, empty): %v", k, err)
				}
				// Also write a non-empty encrypted frame in the same segment so reading
				// it lazily initializes the file's groupedFrameCache (matching real DBs).
				nonEmptyPtrs, err := w.AppendFrame(0, nil, []Record{
					{RID: 9001, Value: bytes.Repeat([]byte("warm-cache-"), 16)},
					{RID: 9002, Value: bytes.Repeat([]byte("warm-cache-2-"), 16)},
				})
				if err != nil {
					_ = w.Close()
					t.Fatalf("AppendFrame(nonEmpty): %v", err)
				}
				if err := w.Close(); err != nil {
					t.Fatalf("writer Close: %v", err)
				}

				for _, verifyCRC := range []bool{false, true} {
					mgr, err := NewManager(dir)
					if err != nil {
						t.Fatalf("NewManager: %v", err)
					}
					t.Cleanup(func() { _ = mgr.Close() })
					mgr.SetCipher(fc)
					mgr.SetDisableReadChecksum(!verifyCRC)
					mgr.SetGroupedFrameCacheEntries(64)

					// Warm the segment's groupedFrameCache via the non-empty frame (using
					// ReadAppend so both verifyCRC=false and verifyCRC=true populate the cache).
					if _, err := mgr.ReadAppend(nonEmptyPtrs[0], make([]byte, 0, 16)); err != nil {
						t.Fatalf("verifyCRC=%v warm ReadAppend(nonEmpty): %v", verifyCRC, err)
					}
					beforeStats := mgr.GroupedFrameCacheDetailedStats()
					if beforeStats.Stores == 0 {
						t.Fatalf("verifyCRC=%v expected warm read to initialize groupedFrameCache, got %+v", verifyCRC, beforeStats)
					}

					// Read every sub-entry twice (populate + groupedFrameCache hit)
					// across both Read (mmap view) and ReadAppend (dst reuse).
					for pass := 0; pass < 2; pass++ {
						for i, ptr := range ptrs {
							got, err := mgr.Read(ptr)
							if err != nil {
								t.Fatalf("verifyCRC=%v pass=%d Read(sub=%d): %v", verifyCRC, pass, i, err)
							}
							if len(got) != 0 {
								t.Fatalf("verifyCRC=%v pass=%d Read(sub=%d) = %#v (len=%d), want len=0", verifyCRC, pass, i, got, len(got))
							}

							appended, err := mgr.ReadAppend(ptr, []byte("prefix:"))
							if err != nil {
								t.Fatalf("verifyCRC=%v pass=%d ReadAppend(sub=%d): %v", verifyCRC, pass, i, err)
							}
							if !bytes.Equal(appended, []byte("prefix:")) {
								t.Fatalf("verifyCRC=%v pass=%d ReadAppend(sub=%d) = %q, want %q", verifyCRC, pass, i, appended, "prefix:")
							}
						}
					}

					// For k > 1, repeated reads of the empty frame should populate and hit groupedFrameCache.
					if k > 1 {
						afterStats := mgr.GroupedFrameCacheDetailedStats()
						if afterStats.Stores <= beforeStats.Stores {
							t.Fatalf("verifyCRC=%v k=%d: expected empty frame to store into groupedFrameCache (before=%d after=%d)", verifyCRC, k, beforeStats.Stores, afterStats.Stores)
						}
						if afterStats.Hits <= beforeStats.Hits {
							t.Fatalf("verifyCRC=%v k=%d: expected repeated empty-frame reads to hit groupedFrameCache (before=%d after=%d)", verifyCRC, k, beforeStats.Hits, afterStats.Hits)
						}
					}

					if err := mgr.Close(); err != nil {
						t.Fatalf("mgr.Close: %v", err)
					}
				}

				// Sequential Reader.ReadNext must also decode all k empty entries + 2 non-empty entries cleanly.
				r, err := NewReader(path, fileID)
				if err != nil {
					t.Fatalf("NewReader: %v", err)
				}
				r.SetCipher(fc)
				var seqCount int
				var readErr error
				for {
					var val []byte
					_, val, _, readErr = r.ReadNext()
					if readErr != nil {
						break
					}
					if seqCount < k && len(val) != 0 {
						_ = r.Close()
						t.Fatalf("ReadNext[%d] len=%d want 0", seqCount, len(val))
					}
					seqCount++
				}
				_ = r.Close()
				if !errors.Is(readErr, io.EOF) {
					t.Fatalf("ReadNext terminal err=%v want io.EOF", readErr)
				}
				if seqCount != k+2 {
					t.Fatalf("ReadNext count=%d want %d", seqCount, k+2)
				}

				// Same-manager SetCipher invalidation: warm groupedFrameCache with
				// valid key, confirm cache hit, then switch to wrong key and nil key
				// and verify subsequent reads fail closed instead of serving cached plaintext.
				mgrInvalid, err := NewManager(dir)
				if err != nil {
					t.Fatalf("NewManager(invalidation): %v", err)
				}
				t.Cleanup(func() { _ = mgrInvalid.Close() })
				mgrInvalid.SetCipher(fc)
				mgrInvalid.SetDisableReadChecksum(true)
				mgrInvalid.SetGroupedFrameCacheEntries(64)
				if _, err := mgrInvalid.ReadAppend(nonEmptyPtrs[0], make([]byte, 0, 16)); err != nil {
					t.Fatalf("SetCipher invalidation warm ReadAppend: %v", err)
				}
				if _, err := mgrInvalid.Read(nonEmptyPtrs[1]); err != nil {
					t.Fatalf("SetCipher invalidation cached Read: %v", err)
				}
				if st := mgrInvalid.GroupedFrameCacheDetailedStats(); st.Hits == 0 {
					t.Fatalf("SetCipher invalidation expected warm cache hit before key change, got %+v", st)
				}
				mgrInvalid.SetCipher(newTestFrameCipher(t, 1, 0x99))
				if _, err := mgrInvalid.Read(nonEmptyPtrs[1]); !errors.Is(err, crypto.ErrAuthFailed) {
					t.Fatalf("Read after SetCipher(wrongKey) err=%v want ErrAuthFailed", err)
				}
				mgrInvalid.SetCipher(nil)
				if _, err := mgrInvalid.Read(nonEmptyPtrs[1]); !errors.Is(err, crypto.ErrMissingKeyRing) {
					t.Fatalf("Read after SetCipher(nil) err=%v want ErrMissingKeyRing", err)
				}
				_ = mgrInvalid.Close()

				// Negative control: wrong key must fail closed with crypto.ErrAuthFailed.
				mgrWrong, err := NewManager(dir)
				if err != nil {
					t.Fatalf("NewManager(wrong): %v", err)
				}
				t.Cleanup(func() { _ = mgrWrong.Close() })
				mgrWrong.SetCipher(newTestFrameCipher(t, 1, 0x99))
				if _, err := mgrWrong.Read(ptrs[0]); !errors.Is(err, crypto.ErrAuthFailed) {
					t.Fatalf("Read(wrongKey) err=%v want ErrAuthFailed", err)
				}
				_ = mgrWrong.Close()

				// Negative control: missing key must fail closed with crypto.ErrMissingKeyRing.
				mgrNoKey, err := NewManager(dir)
				if err != nil {
					t.Fatalf("NewManager(noKey): %v", err)
				}
				t.Cleanup(func() { _ = mgrNoKey.Close() })
				if _, err := mgrNoKey.Read(ptrs[0]); !errors.Is(err, crypto.ErrMissingKeyRing) {
					t.Fatalf("Read(noKey) err=%v want ErrMissingKeyRing", err)
				}
				_ = mgrNoKey.Close()

				// Negative control: tampering a byte inside the sealed tag/payload of the
				// encrypted rawLen==0 frame (at ptrs[0]) must fail closed (both verifyCRC=false and true).
				rawDisk, err := os.ReadFile(path)
				if err != nil {
					t.Fatalf("ReadFile: %v", err)
				}
				// ptrs[0] is the first record at offset 0; nonEmptyPtrs[0] starts right after it.
				firstRecEnd := int(nonEmptyPtrs[0].Offset - 4)
				if firstRecEnd <= HeaderSize || firstRecEnd > len(rawDisk) {
					t.Fatalf("unexpected firstRecEnd=%d (fileLen=%d)", firstRecEnd, len(rawDisk))
				}
				rawDisk[firstRecEnd-1] ^= 0x5A
				if err := os.WriteFile(path, rawDisk, 0o644); err != nil {
					t.Fatalf("WriteFile(tamper): %v", err)
				}
				for _, verifyCRC := range []bool{false, true} {
					mgrTamper, err := NewManager(dir)
					if err != nil {
						t.Fatalf("NewManager(tamper): %v", err)
					}
					t.Cleanup(func() { _ = mgrTamper.Close() })
					mgrTamper.SetCipher(fc)
					mgrTamper.SetDisableReadChecksum(!verifyCRC)
					mgrTamper.SetGroupedFrameCacheEntries(64)
					_, readErr := mgrTamper.Read(ptrs[0])
					_ = mgrTamper.Close()
					if readErr == nil {
						t.Fatalf("tampered encrypted rawLen==0 frame (verifyCRC=%v): expected fail-closed error, got nil", verifyCRC)
					}
					if !verifyCRC && !errors.Is(readErr, crypto.ErrAuthFailed) {
						t.Fatalf("tampered encrypted rawLen==0 frame (verifyCRC=false): err=%v want ErrAuthFailed", readErr)
					}
				}
			})
		}
	}
}

func TestGroupedFrameCacheEmptyRawLenValidation(t *testing.T) {
	c := newGroupedFrameCache(nil, 8, 64<<10, 0, nil)
	var offsets [MaxFrameK + 1]uint32
	// k=2 all-empty frame with a pooled scratch slice: must immediately release
	// the pooled scratch and pin 0 bytes in the cache slot.
	pooledScratch := make([]byte, 0, 256)
	if !c.store(64, false, 2, offsets, pooledScratch, true) {
		t.Fatalf("expected groupedFrameCache.store to accept valid k=2 rawLen=0 frame")
	}
	if st := c.stats(); st.Releases != 1 || st.RetainedBytes != 0 {
		t.Fatalf("expected 0-byte pooled store to release scratch immediately and retain 0 bytes, got %+v", st)
	}
	s := c.shardFor(64, false)
	for i := range s.slots {
		if s.slots[i].valid && (s.slots[i].raw != nil || s.slots[i].rawPooled) {
			t.Fatalf("0-byte cache slot pinned raw buffer: raw=%v rawPooled=%v", s.slots[i].raw != nil, s.slots[i].rawPooled)
		}
	}
	for sub := 0; sub < 2; sub++ {
		got, _, err, hit := c.readTo(64, false, 2, &offsets, 0, sub, nil, nil)
		if !hit || err != nil || len(got) != 0 {
			t.Fatalf("readTo(sub=%d) = (len=%d, err=%v, hit=%v), want (0, nil, true)", sub, len(got), err, hit)
		}
	}
	// Invalid non-zero offset with rawLen=0 must still fail closed with ErrCorrupt.
	badOffsets := offsets
	badOffsets[1] = 1
	badOffsets[2] = 1
	if _, _, err, hit := c.readTo(64, false, 2, &badOffsets, 0, 0, nil, nil); !hit || !errors.Is(err, ErrCorrupt) {
		t.Fatalf("readTo(badOffsets, rawLen=0) = (err=%v, hit=%v), want (ErrCorrupt, true)", err, hit)
	}
	// Also verify readByOffsetTo serves cached rawLen=0 frame cleanly.
	ptrSub0 := page.ValuePtr{
		Offset: 68,
		Length: page.ValuePtrMarkGrouped(128, 0),
	}
	if !c.storeWithRecordLen(64, false, 128, 2, offsets, []byte{}, false) {
		t.Fatalf("storeWithRecordLen(rawLen=0) returned false")
	}
	got, _, err, hit := c.readByOffsetTo(64, false, ptrSub0, 0, nil, nil)
	if !hit || err != nil || len(got) != 0 {
		t.Fatalf("readByOffsetTo(rawLen=0) = (len=%d, err=%v, hit=%v), want (0, nil, true)", len(got), err, hit)
	}
}
