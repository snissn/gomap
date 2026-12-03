package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/snissn/compress/zstd"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestOpCompressedRoundTripAllCompressors(t *testing.T) {
	docBytes, err := bson.Marshal(bson.D{
		{Key: "ping", Value: int32(1)},
		{Key: "payload", Value: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
		{Key: "$db", Value: "admin"},
	})
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	inner, err := AppendMsgMessage(nil, 7, 3, 0, docBytes)
	if err != nil {
		t.Fatalf("AppendMsgMessage: %v", err)
	}

	for _, comp := range []CompressorID{CompressorNoop, CompressorSnappy, CompressorZlib, CompressorZstd} {
		framed, err := AppendCompressedMessage(nil, inner, comp)
		if err != nil {
			t.Fatalf("AppendCompressedMessage(%d): %v", comp, err)
		}
		h, err := ParseHeader(framed[:HeaderLen])
		if err != nil {
			t.Fatalf("ParseHeader(%d): %v", comp, err)
		}
		if h.OpCode != OpCompressed || h.RequestID != 7 || h.ResponseTo != 3 {
			t.Fatalf("unexpected header for comp %d: %+v", comp, h)
		}
		decoded, err := ParseCompressedInto(framed[HeaderLen:], nil, DefaultMaxMessageLength)
		if err != nil {
			t.Fatalf("ParseCompressedInto(%d): %v", comp, err)
		}
		if decoded.OriginalOpCode != OpMsg || decoded.CompressorID != comp {
			t.Fatalf("unexpected decoded metadata: %+v", decoded)
		}
		if !bytes.Equal(decoded.Body, inner[HeaderLen:]) {
			t.Fatalf("round-trip body mismatch for compressor %d", comp)
		}
	}
}

func TestOpCompressedRejectsZipBombAndNested(t *testing.T) {
	// Declared uncompressedSize exceeds maxMessageLength.
	bad := make([]byte, opCompressedHeaderLen+4)
	bad[0] = byte(OpMsg & 0xff)
	bad[1] = byte((OpMsg >> 8) & 0xff)
	bad[4] = 0xff
	bad[5] = 0xff
	bad[6] = 0x10
	bad[8] = byte(CompressorZstd)
	if _, err := ParseCompressedInto(bad, nil, 1024); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("expected ErrMessageTooLarge, got %v", err)
	}

	// Nested OP_COMPRESSED.
	nested := make([]byte, opCompressedHeaderLen)
	nested[0] = byte(OpCompressed & 0xff)
	nested[1] = byte((OpCompressed >> 8) & 0xff)
	nested[8] = byte(CompressorNoop)
	if _, err := ParseCompressedInto(nested, nil, 1024); !errors.Is(err, ErrMalformed) {
		t.Fatalf("expected ErrMalformed for nested OP_COMPRESSED, got %v", err)
	}

	// Zstd zip-bomb: header claims uncompressedSize=64 (<= maxMessageLength=1024),
	// but the zstd stream actually expands to 1 MiB. Decoding must fail closed
	// during decompression without expanding past uncompressedSize even when a
	// larger reusable dst buffer is supplied.
	enc, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatalf("zstd.NewWriter: %v", err)
	}
	defer enc.Close()
	bombPayload := enc.EncodeAll(make([]byte, 1<<20), nil)
	bombFrame := make([]byte, opCompressedHeaderLen+len(bombPayload))
	binary.LittleEndian.PutUint32(bombFrame[0:4], uint32(OpMsg))
	binary.LittleEndian.PutUint32(bombFrame[4:8], 64)
	bombFrame[8] = byte(CompressorZstd)
	copy(bombFrame[opCompressedHeaderLen:], bombPayload)

	if _, err := ParseCompressedInto(bombFrame, nil, 1024); !errors.Is(err, ErrMalformed) {
		t.Fatalf("expected ErrMalformed for zstd zip-bomb (nil dst), got %v", err)
	}
	reusedDst := make([]byte, 0, 4096)
	if _, err := ParseCompressedInto(bombFrame, reusedDst, 1024); !errors.Is(err, ErrMalformed) {
		t.Fatalf("expected ErrMalformed for zstd zip-bomb (reused dst), got %v", err)
	}
}
