package wire

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"fmt"
	"io"
	"sync"

	"github.com/golang/snappy"
	"github.com/snissn/compress/zstd"
)

// CompressorID identifies the compression algorithm in an OP_COMPRESSED header.
type CompressorID byte

const (
	CompressorNoop   CompressorID = 0
	CompressorSnappy CompressorID = 1
	CompressorZlib   CompressorID = 2
	CompressorZstd   CompressorID = 3
)

const opCompressedHeaderLen = 9 // originalOpCode(4) + uncompressedSize(4) + compressorID(1)

// CompressorName returns the MongoDB handshake name for a supported compressor.
func CompressorName(id CompressorID) (string, bool) {
	switch id {
	case CompressorSnappy:
		return "snappy", true
	case CompressorZlib:
		return "zlib", true
	case CompressorZstd:
		return "zstd", true
	default:
		return "", false
	}
}

// ParseCompressorName maps a MongoDB handshake compressor name to its ID.
func ParseCompressorName(name string) (CompressorID, bool) {
	switch name {
	case "snappy":
		return CompressorSnappy, true
	case "zlib":
		return CompressorZlib, true
	case "zstd":
		return CompressorZstd, true
	default:
		return 0, false
	}
}

var zstdDecoderPool = sync.Pool{
	New: func() any {
		dec, err := zstd.NewReader(
			nil,
			zstd.WithDecoderConcurrency(1),
			zstd.WithDecodeAllCapLimit(true),
			zstd.WithDecoderMaxMemory(uint64(DefaultMaxMessageLength)),
		)
		if err != nil {
			panic(err)
		}
		return dec
	},
}

var zstdEncoderPool = sync.Pool{
	New: func() any {
		enc, err := zstd.NewWriter(
			nil,
			zstd.WithEncoderLevel(zstd.SpeedFastest),
			zstd.WithEncoderConcurrency(1),
		)
		if err != nil {
			panic(err)
		}
		return enc
	},
}

var zlibWriterPool = sync.Pool{
	New: func() any {
		return zlib.NewWriter(io.Discard)
	},
}

// CompressedMessage is the decoded header + uncompressed inner body of OP_COMPRESSED.
type CompressedMessage struct {
	OriginalOpCode   OpCode
	UncompressedSize int32
	CompressorID     CompressorID
	Body             []byte
}

// ParseCompressedInto decodes an OP_COMPRESSED body into dst (reusing dst's
// capacity when large enough) and enforces maxMessageLength before allocating
// or decompressing.
func ParseCompressedInto(body []byte, dst []byte, maxMessageLength int32) (CompressedMessage, error) {
	if maxMessageLength <= 0 {
		maxMessageLength = DefaultMaxMessageLength
	}
	if len(body) < opCompressedHeaderLen {
		return CompressedMessage{}, fmt.Errorf("%w: OP_COMPRESSED header truncated (%d bytes)", ErrMalformed, len(body))
	}
	origOp := OpCode(int32(binary.LittleEndian.Uint32(body[0:4])))
	uncompressedSize := int32(binary.LittleEndian.Uint32(body[4:8]))
	compID := CompressorID(body[8])
	if origOp == OpCompressed {
		return CompressedMessage{}, fmt.Errorf("%w: nested OP_COMPRESSED", ErrMalformed)
	}
	if uncompressedSize < 0 {
		return CompressedMessage{}, fmt.Errorf("%w: negative uncompressedSize %d", ErrMalformed, uncompressedSize)
	}
	if int64(HeaderLen)+int64(uncompressedSize) > int64(maxMessageLength) {
		return CompressedMessage{}, fmt.Errorf("%w: uncompressed OP_COMPRESSED length=%d max=%d", ErrMessageTooLarge, int64(HeaderLen)+int64(uncompressedSize), maxMessageLength)
	}

	payload := body[opCompressedHeaderLen:]
	var out []byte
	switch compID {
	case CompressorNoop:
		if len(payload) != int(uncompressedSize) {
			return CompressedMessage{}, fmt.Errorf("%w: noop uncompressed size mismatch (%d != %d)", ErrMalformed, len(payload), uncompressedSize)
		}
		out = append(dst[:0], payload...)
	case CompressorSnappy:
		decLen, err := snappy.DecodedLen(payload)
		if err != nil {
			return CompressedMessage{}, fmt.Errorf("%w: snappy decoded len: %v", ErrMalformed, err)
		}
		if decLen != int(uncompressedSize) {
			return CompressedMessage{}, fmt.Errorf("%w: snappy uncompressed size mismatch (%d != %d)", ErrMalformed, decLen, uncompressedSize)
		}
		if cap(dst) < decLen {
			dst = make([]byte, decLen)
		} else {
			dst = dst[:decLen]
		}
		out, err = snappy.Decode(dst, payload)
		if err != nil {
			return CompressedMessage{}, fmt.Errorf("%w: snappy decode: %v", ErrMalformed, err)
		}
	case CompressorZstd:
		dec := zstdDecoderPool.Get().(*zstd.Decoder)
		defer zstdDecoderPool.Put(dec)
		var err error
		if cap(dst) < int(uncompressedSize) {
			dst = make([]byte, 0, uncompressedSize)
		}
		// 3-index slice caps DecodeAll via WithDecodeAllCapLimit(true) so a
		// crafted stream cannot expand past uncompressedSize during decode.
		boundedDst := dst[:0:uncompressedSize]
		out, err = dec.DecodeAll(payload, boundedDst)
		if err != nil {
			return CompressedMessage{}, fmt.Errorf("%w: zstd decode: %v", ErrMalformed, err)
		}
		if len(out) != int(uncompressedSize) {
			return CompressedMessage{}, fmt.Errorf("%w: zstd uncompressed size mismatch (%d != %d)", ErrMalformed, len(out), uncompressedSize)
		}
	case CompressorZlib:
		zr, err := zlib.NewReader(bytes.NewReader(payload))
		if err != nil {
			return CompressedMessage{}, fmt.Errorf("%w: zlib header: %v", ErrMalformed, err)
		}
		defer func() { _ = zr.Close() }()
		if cap(dst) < int(uncompressedSize) {
			dst = make([]byte, 0, uncompressedSize)
		} else {
			dst = dst[:0]
		}
		buf := bytes.NewBuffer(dst)
		limited := io.LimitReader(zr, int64(uncompressedSize)+1)
		n, err := io.Copy(buf, limited)
		if err != nil {
			return CompressedMessage{}, fmt.Errorf("%w: zlib decode: %v", ErrMalformed, err)
		}
		if n != int64(uncompressedSize) {
			return CompressedMessage{}, fmt.Errorf("%w: zlib uncompressed size mismatch (%d != %d)", ErrMalformed, n, uncompressedSize)
		}
		out = buf.Bytes()
	default:
		return CompressedMessage{}, fmt.Errorf("%w: compressor id %d", ErrUnsupported, compID)
	}

	return CompressedMessage{
		OriginalOpCode:   origOp,
		UncompressedSize: uncompressedSize,
		CompressorID:     compID,
		Body:             out,
	}, nil
}

// AppendCompressedMessage wraps an already-framed wire message (header + body)
// into an OP_COMPRESSED wire message using compressorID, appending to dst.
func AppendCompressedMessage(dst []byte, innerMessage []byte, compressorID CompressorID) ([]byte, error) {
	if len(innerMessage) < HeaderLen {
		return nil, ErrMessageTooShort
	}
	h, err := ParseHeader(innerMessage[:HeaderLen])
	if err != nil {
		return nil, err
	}
	innerBody := innerMessage[HeaderLen:]
	uncompressedSize := len(innerBody)
	if int64(uncompressedSize) > maxInt32 {
		return nil, fmt.Errorf("%w: inner body too large", ErrMessageTooLarge)
	}

	base := len(dst)
	// Reserve 16-byte header + 9-byte OP_COMPRESSED header.
	need := base + HeaderLen + opCompressedHeaderLen
	if cap(dst) < need {
		grown := make([]byte, need, need+uncompressedSize)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:need]
	}

	switch compressorID {
	case CompressorNoop:
		dst = append(dst, innerBody...)
	case CompressorSnappy:
		maxEnc := snappy.MaxEncodedLen(len(innerBody))
		if cap(dst)-len(dst) < maxEnc {
			grown := make([]byte, len(dst), len(dst)+maxEnc)
			copy(grown, dst)
			dst = grown
		}
		encoded := snappy.Encode(dst[len(dst):len(dst)+maxEnc], innerBody)
		dst = dst[:len(dst)+len(encoded)]
	case CompressorZstd:
		enc := zstdEncoderPool.Get().(*zstd.Encoder)
		defer zstdEncoderPool.Put(enc)
		dst = enc.EncodeAll(innerBody, dst)
	case CompressorZlib:
		var buf bytes.Buffer
		zw := zlibWriterPool.Get().(*zlib.Writer)
		zw.Reset(&buf)
		if _, err := zw.Write(innerBody); err != nil {
			_ = zw.Close()
			zw.Reset(io.Discard)
			zlibWriterPool.Put(zw)
			return nil, err
		}
		if err := zw.Close(); err != nil {
			zw.Reset(io.Discard)
			zlibWriterPool.Put(zw)
			return nil, err
		}
		zw.Reset(io.Discard)
		zlibWriterPool.Put(zw)
		dst = append(dst, buf.Bytes()...)
	default:
		return nil, fmt.Errorf("%w: compressor id %d", ErrUnsupported, compressorID)
	}

	totalLen := len(dst) - base
	if int64(totalLen) > maxInt32 || totalLen > DefaultMaxMessageLength {
		return nil, fmt.Errorf("%w: compressed length=%d", ErrMessageTooLarge, totalLen)
	}
	binary.LittleEndian.PutUint32(dst[base+0:base+4], uint32(totalLen))
	binary.LittleEndian.PutUint32(dst[base+4:base+8], uint32(h.RequestID))
	binary.LittleEndian.PutUint32(dst[base+8:base+12], uint32(h.ResponseTo))
	binary.LittleEndian.PutUint32(dst[base+12:base+16], uint32(OpCompressed))
	binary.LittleEndian.PutUint32(dst[base+16:base+20], uint32(h.OpCode))
	binary.LittleEndian.PutUint32(dst[base+20:base+24], uint32(uncompressedSize))
	dst[base+24] = byte(compressorID)
	return dst, nil
}
