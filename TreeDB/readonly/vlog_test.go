package readonly

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"testing"

	"github.com/minio/minlz"
	"github.com/snissn/compress/s2"
	"github.com/snissn/compress/zstd"
)

func TestAllowsCompactLeafPayload_RequiresLeafVLogNamespace(t *testing.T) {
	if !allowsCompactLeafPayload(reservedLeafLogLaneID, "leaf_vlog/value-l255-000001.log") {
		t.Fatalf("expected leaf_vlog lane-255 path to allow compact leaf payloads")
	}
	if !allowsCompactLeafPayload(reservedLeafLogLaneID, "/tmp/db/maindb/leaf_vlog/value-l255-000001.log") {
		t.Fatalf("expected absolute leaf_vlog lane-255 path to allow compact leaf payloads")
	}
	if allowsCompactLeafPayload(reservedLeafLogLaneID, "value_vlog/value-l255-000001.log") {
		t.Fatalf("value_vlog lane-255 path must NOT allow compact leaf payloads")
	}
	if allowsCompactLeafPayload(0, "leaf_vlog/value-l0-000001.log") {
		t.Fatalf("non-leaf lane-0 path must NOT allow compact leaf payloads")
	}
}

func TestDecodeBlock_ZstdRespectsDeclaredRawLenCap(t *testing.T) {
	enc, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatalf("zstd.NewWriter: %v", err)
	}
	defer enc.Close()

	// Compress 64 KiB of zeros into a tiny payload, then claim rawLen=32.
	compressed := enc.EncodeAll(bytes.Repeat([]byte("A"), 64<<10), nil)
	vs := newVLogStore(true)
	defer func() { _ = vs.close() }()

	_, err = vs.decompressFrame(blockCodecZSTD, 0, compressed, 32)
	if err == nil {
		t.Fatalf("decompressFrame unexpectedly succeeded when zstd output exceeded declared rawLen=32")
	}
}

func TestFrameCache_EnforcesStoreWideByteBudget(t *testing.T) {
	vs := newVLogStore(true)
	defer func() { _ = vs.close() }()
	vs.cacheMaxBytes = 4096

	var offsets [maxFrameK + 1]uint32
	offsets[1] = 400

	// Insert 5 distinct 400-byte frames across 5 segments: each charges 400 + overhead (~1556 bytes),
	// so a 4096-byte budget allows at most 2 entries.
	for i := uint32(1); i <= 5; i++ {
		vs.putCachedFrame(i, 0, true, 1, offsets, make([]byte, 400))
		if vs.cacheBytes > vs.cacheMaxBytes {
			t.Fatalf("after insert %d: cacheBytes=%d exceeds max=%d", i, vs.cacheBytes, vs.cacheMaxBytes)
		}
	}
	if len(vs.cacheEntries) != 2 {
		t.Fatalf("got entries=%d bytes=%d, want entries=2", len(vs.cacheEntries), vs.cacheBytes)
	}
	// Oversized single frame must not be retained.
	vs.putCachedFrame(99, 0, true, 1, offsets, make([]byte, 8192))
	if _, exists := vs.cacheEntries[frameCacheKey{fileID: 99, start: 0}]; exists {
		t.Fatalf("oversized frame should not be retained in cache")
	}
	if vs.cacheBytes > vs.cacheMaxBytes {
		t.Fatalf("cacheBytes=%d exceeds max=%d after oversized frame", vs.cacheBytes, vs.cacheMaxBytes)
	}

	// Inserting 10,000 distinct empty frames must remain bounded by per-entry overhead.
	var emptyOffsets [maxFrameK + 1]uint32
	for i := int64(0); i < 10000; i++ {
		vs.putCachedFrame(100, i, true, 1, emptyOffsets, nil)
		if vs.cacheBytes > vs.cacheMaxBytes {
			t.Fatalf("empty frame %d: cacheBytes=%d exceeds max=%d", i, vs.cacheBytes, vs.cacheMaxBytes)
		}
	}
	if len(vs.cacheEntries) > vs.cacheMaxBytes/cachedGroupedFrameOverheadBytes {
		t.Fatalf("empty frames retained=%d exceeds overhead bound %d", len(vs.cacheEntries), vs.cacheMaxBytes/cachedGroupedFrameOverheadBytes)
	}
}

func encodeTestByteSplit4Payload(t *testing.T, raw []byte, rot1 bool, compMask byte) []byte {
	t.Helper()
	enc, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatalf("zstd.NewWriter: %v", err)
	}
	defer enc.Close()

	n := len(raw)
	elems := n >> 2
	tail := n & 3
	var planes [4][]byte
	for p := range planes {
		planes[p] = make([]byte, elems)
	}
	for i := 0; i < elems; i++ {
		off := i << 2
		if rot1 {
			u := bits.RotateLeft32(binary.LittleEndian.Uint32(raw[off:off+4]), 1)
			planes[0][i] = byte(u >> 24)
			planes[1][i] = byte(u >> 16)
			planes[2][i] = byte(u >> 8)
			planes[3][i] = byte(u)
		} else {
			planes[0][i] = raw[off+3]
			planes[1][i] = raw[off+2]
			planes[2][i] = raw[off+1]
			planes[3][i] = raw[off]
		}
	}

	flags := compMask & 0x0F
	if rot1 {
		flags |= byteSplit4FlagRot1
	}
	out := []byte{flags}
	for p := 0; p < 4; p++ {
		if compMask&(1<<uint(p)) != 0 {
			comp := enc.EncodeAll(planes[p], nil)
			var lenBuf [4]byte
			binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(comp)))
			out = append(out, lenBuf[:]...)
			out = append(out, comp...)
		} else {
			out = append(out, planes[p]...)
		}
	}
	if tail > 0 {
		out = append(out, raw[n-tail:]...)
	}
	return out
}

func TestDecompressFrame_ByteSplit4(t *testing.T) {
	vs := newVLogStore(true)
	defer func() { _ = vs.close() }()

	// Build float32 vector (rot1), structured uint32 array (MSB-first), and a non-4-byte-aligned tail.
	floatRaw := make([]byte, 256*4)
	for i := 0; i < 256; i++ {
		f := float32(i)*0.00390625 - 0.5
		binary.LittleEndian.PutUint32(floatRaw[i*4:], math.Float32bits(f))
	}
	intRaw := make([]byte, 128*4+3)
	for i := 0; i < 128; i++ {
		binary.LittleEndian.PutUint32(intRaw[i*4:], uint32(i*17+3))
	}
	intRaw[len(intRaw)-3] = 0xAA
	intRaw[len(intRaw)-2] = 0xBB
	intRaw[len(intRaw)-1] = 0xCC

	cases := []struct {
		name     string
		raw      []byte
		rot1     bool
		compMask byte
	}{
		{name: "rot1_mixed_planes", raw: floatRaw, rot1: true, compMask: 0x03},
		{name: "rot1_all_compressed", raw: floatRaw, rot1: true, compMask: 0x0F},
		{name: "msb_with_tail_mixed", raw: intRaw, rot1: false, compMask: 0x05},
		{name: "msb_raw_planes", raw: intRaw, rot1: false, compMask: 0x00},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			payload := encodeTestByteSplit4Payload(t, tc.raw, tc.rot1, tc.compMask)
			got, err := vs.decompressFrame(blockCodecZSTDByteSplit4, 0, payload, uint32(len(tc.raw)))
			if err != nil {
				t.Fatalf("decompressFrame: %v", err)
			}
			if !bytes.Equal(got, tc.raw) {
				t.Fatalf("decoded mismatch: got %d bytes, want %d bytes", len(got), len(tc.raw))
			}
		})
	}

	t.Run("reject_corrupt_and_oversized_plane", func(t *testing.T) {
		if _, err := vs.decompressFrame(blockCodecZSTDByteSplit4, 0, []byte{0x01}, 3); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("rawLen<4 err = %v, want ErrCorrupt", err)
		}
		valid := encodeTestByteSplit4Payload(t, floatRaw, true, 0x03)
		badFlags := append([]byte(nil), valid...)
		badFlags[0] |= 0x20
		if _, err := vs.decompressFrame(blockCodecZSTDByteSplit4, 0, badFlags, uint32(len(floatRaw))); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("reserved flags err = %v, want ErrCorrupt", err)
		}
		if _, err := vs.decompressFrame(blockCodecZSTDByteSplit4, 0, append(append([]byte(nil), valid...), 0x00), uint32(len(floatRaw))); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("trailing byte err = %v, want ErrCorrupt", err)
		}

		// Plane 0 decompresses to 64 KiB while declared rawLen=32 (elems=8): must fail cap check.
		enc, err := zstd.NewWriter(nil)
		if err != nil {
			t.Fatalf("zstd.NewWriter: %v", err)
		}
		defer enc.Close()
		bomb := enc.EncodeAll(bytes.Repeat([]byte("A"), 64<<10), nil)
		payload := make([]byte, 0, 1+4+len(bomb)+3*8)
		payload = append(payload, 0x01)
		var lenBuf [4]byte
		binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(bomb)))
		payload = append(payload, lenBuf[:]...)
		payload = append(payload, bomb...)
		payload = append(payload, make([]byte, 3*8)...)
		if _, err := vs.decompressFrame(blockCodecZSTDByteSplit4, 0, payload, 32); err == nil {
			t.Fatalf("decompressFrame unexpectedly succeeded when plane exceeded declared plane size")
		}
	})
}

func TestDecompressFrame_MinLZ(t *testing.T) {
	vs := &vlogStore{}
	raw := bytes.Repeat([]byte(`{"readonly":true,"codec":"minlz","val":"0123456789abcdef"}`), 128)
	enc, err := minlz.Encode(nil, raw, minlz.LevelFastestSIMD)
	if err != nil {
		t.Fatalf("minlz.Encode: %v", err)
	}
	got, err := vs.decompressFrame(blockCodecMinLZ, 0, enc, uint32(len(raw)))
	if err != nil {
		t.Fatalf("decompressFrame(blockCodecMinLZ): %v", err)
	}
	if !bytes.Equal(got, raw) {
		t.Fatalf("decoded mismatch: got %d bytes, want %d bytes", len(got), len(raw))
	}

	// Reject mismatched rawLen, non-MinLZ (Snappy) payload, and oversized header.
	if _, err := vs.decompressFrame(blockCodecMinLZ, 0, enc, uint32(len(raw)-1)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("rawLen mismatch err = %v, want ErrCorrupt", err)
	}
	if _, err := vs.decompressFrame(blockCodecMinLZ, 0, s2.EncodeSnappy(nil, raw), uint32(len(raw))); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("snappy payload err = %v, want ErrCorrupt", err)
	}
	oversized := make([]byte, 1+binary.MaxVarintLen64+4)
	oversized[0] = 0
	n := binary.PutUvarint(oversized[1:], 1<<30)
	if _, err := vs.decompressFrame(blockCodecMinLZ, 0, oversized[:1+n+4], 64); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("oversized header err = %v, want ErrCorrupt", err)
	}
}
