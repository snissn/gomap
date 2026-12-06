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
