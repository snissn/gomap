package readonly

import (
	"bytes"
	"testing"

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
	vs.cacheMaxBytes = 1024

	var offsets [maxFrameK + 1]uint32
	offsets[1] = 400

	// Insert 5 distinct 400-byte frames across 5 segments: budget 1024 allows at most 2 (800 bytes).
	for i := uint32(1); i <= 5; i++ {
		vs.putCachedFrame(i, 0, true, 1, offsets, make([]byte, 400))
		if vs.cacheBytes > vs.cacheMaxBytes {
			t.Fatalf("after insert %d: cacheBytes=%d exceeds max=%d", i, vs.cacheBytes, vs.cacheMaxBytes)
		}
	}
	if len(vs.cacheEntries) != 2 || vs.cacheBytes != 800 {
		t.Fatalf("got entries=%d bytes=%d, want entries=2 bytes=800", len(vs.cacheEntries), vs.cacheBytes)
	}
	// Oversized single frame must not be retained.
	vs.putCachedFrame(99, 0, true, 1, offsets, make([]byte, 2048))
	if _, exists := vs.cacheEntries[frameCacheKey{fileID: 99, start: 0}]; exists {
		t.Fatalf("oversized frame should not be retained in cache")
	}
	if vs.cacheBytes > vs.cacheMaxBytes {
		t.Fatalf("cacheBytes=%d exceeds max=%d after oversized frame", vs.cacheBytes, vs.cacheMaxBytes)
	}
}
