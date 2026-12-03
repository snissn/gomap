package nativewire

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"errors"
	"io"
	"sync"

	"github.com/golang/snappy"
	"github.com/klauspost/compress/zstd"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
)

// CompressionCodec identifies an optional wire-frame body compression codec
// negotiated during FrameHello / FrameHelloOK.
type CompressionCodec uint8

const (
	CompressionNone   CompressionCodec = 0
	CompressionZstd   CompressionCodec = 1
	CompressionSnappy CompressionCodec = 2
	CompressionZlib   CompressionCodec = 3
)

const (
	// compressionMinPayloadBytes skips compression on tiny frames where the
	// codec framing and CPU cost exceed wire savings.
	compressionMinPayloadBytes = 256
	// supportedCompressionCapability is advertised in FrameHelloOK.
	supportedCompressionCapability = "zstd,snappy,zlib"
)

func (c CompressionCodec) String() string {
	switch c {
	case CompressionNone:
		return "none"
	case CompressionZstd:
		return "zstd"
	case CompressionSnappy:
		return "snappy"
	case CompressionZlib:
		return "zlib"
	default:
		return "unknown"
	}
}

func validCompressionCodec(c CompressionCodec) bool {
	return c == CompressionNone || c == CompressionZstd || c == CompressionSnappy || c == CompressionZlib
}

var (
	zstdEncoderPool = sync.Pool{
		New: func() any {
			enc, err := zstd.NewWriter(nil,
				zstd.WithEncoderLevel(zstd.SpeedFastest),
				zstd.WithEncoderConcurrency(1),
			)
			if err != nil {
				panic(err)
			}
			return enc
		},
	}
	zstdDecoderPool = sync.Pool{
		New: func() any {
			dec, err := zstd.NewReader(nil,
				zstd.WithDecoderConcurrency(1),
				zstd.WithDecodeAllCapLimit(true),
			)
			if err != nil {
				panic(err)
			}
			return dec
		},
	}
	zlibWriterPool = sync.Pool{
		New: func() any {
			w, err := zlib.NewWriterLevel(io.Discard, zlib.BestSpeed)
			if err != nil {
				panic(err)
			}
			return w
		},
	}
)

// compressFrameBody compresses raw frame body into dst using codec. If raw is
// smaller than compressionMinPayloadBytes or compression does not shrink the
// body, it returns (raw, false, nil) so the caller sends the frame uncompressed.
//
// Compressed wire envelope:
//
//	[1B codec][uvarint uncompressedLen][compressedBytes...]
func compressFrameBody(codec CompressionCodec, raw []byte, dst []byte) ([]byte, bool, error) {
	if codec == CompressionNone || len(raw) < compressionMinPayloadBytes {
		return raw, false, nil
	}
	if !validCompressionCodec(codec) {
		return nil, false, protocolError(iwire.ErrUnsupportedFeature, "unsupported compression codec %d", codec)
	}

	var prefix [1 + binary.MaxVarintLen64]byte
	prefix[0] = byte(codec)
	prefixLen := 1 + binary.PutUvarint(prefix[1:], uint64(len(raw)))

	dst = dst[:0]
	dst = append(dst, prefix[:prefixLen]...)

	switch codec {
	case CompressionZstd:
		enc := zstdEncoderPool.Get().(*zstd.Encoder)
		dst = enc.EncodeAll(raw, dst)
		zstdEncoderPool.Put(enc)
	case CompressionSnappy:
		maxLen := snappy.MaxEncodedLen(len(raw))
		if cap(dst) < prefixLen+maxLen {
			grown := make([]byte, prefixLen, prefixLen+maxLen)
			copy(grown, dst[:prefixLen])
			dst = grown
		}
		encoded := snappy.Encode(dst[prefixLen:prefixLen+maxLen], raw)
		dst = dst[:prefixLen+len(encoded)]
	case CompressionZlib:
		var buf bytes.Buffer
		buf.Grow(len(raw) / 2)
		zw := zlibWriterPool.Get().(*zlib.Writer)
		zw.Reset(&buf)
		if _, err := zw.Write(raw); err != nil {
			zlibWriterPool.Put(zw)
			return nil, false, err
		}
		if err := zw.Close(); err != nil {
			zlibWriterPool.Put(zw)
			return nil, false, err
		}
		zlibWriterPool.Put(zw)
		dst = append(dst, buf.Bytes()...)
	}

	if len(dst) >= len(raw) {
		return raw, false, nil
	}
	return dst, true, nil
}

// decompressFrameBody decodes a FrameFlagCompressed body into dst while
// enforcing limits.MaxFrameSize BEFORE allocating or expanding.
func decompressFrameBody(compressed []byte, limits iwire.Limits, dst []byte) ([]byte, error) {
	if limits.MaxFrameSize == 0 {
		limits = iwire.DefaultLimits()
	}
	if len(compressed) < 2 {
		return nil, protocolError(iwire.ErrMalformedFrame, "truncated compressed frame body")
	}
	codec := CompressionCodec(compressed[0])
	if codec == CompressionNone || !validCompressionCodec(codec) {
		return nil, protocolError(iwire.ErrUnsupportedFeature, "unsupported compressed frame codec %d", codec)
	}
	uncompressedLen, n := binary.Uvarint(compressed[1:])
	if n <= 0 {
		return nil, protocolError(iwire.ErrMalformedFrame, "invalid compressed frame uncompressed_len")
	}
	maxBody := limits.MaxFrameSize
	if maxBody > uint64(iwire.FrameHeaderLenV1) {
		maxBody -= uint64(iwire.FrameHeaderLenV1)
	}
	if uncompressedLen > maxBody || uncompressedLen > uint64(maxInt) {
		return nil, protocolError(iwire.ErrResourceExhausted, "compressed frame uncompressed_len %d exceeds limit %d", uncompressedLen, maxBody)
	}
	wantLen := int(uncompressedLen)
	payload := compressed[1+n:]

	switch codec {
	case CompressionZstd:
		if cap(dst) < wantLen {
			dst = make([]byte, 0, wantLen)
		}
		dec := zstdDecoderPool.Get().(*zstd.Decoder)
		out, err := dec.DecodeAll(payload, dst[:0:wantLen])
		zstdDecoderPool.Put(dec)
		if err != nil {
			return nil, protocolError(iwire.ErrMalformedFrame, "zstd decode failed: %v", err)
		}
		if len(out) != wantLen {
			return nil, protocolError(iwire.ErrMalformedFrame, "zstd decoded length %d != declared %d", len(out), wantLen)
		}
		return out, nil

	case CompressionSnappy:
		decLen, err := snappy.DecodedLen(payload)
		if err != nil {
			return nil, protocolError(iwire.ErrMalformedFrame, "snappy header invalid: %v", err)
		}
		if decLen != wantLen || uint64(decLen) > maxBody {
			return nil, protocolError(iwire.ErrMalformedFrame, "snappy decoded length %d != declared %d", decLen, wantLen)
		}
		if cap(dst) < wantLen {
			dst = make([]byte, wantLen)
		} else {
			dst = dst[:wantLen]
		}
		out, err := snappy.Decode(dst, payload)
		if err != nil {
			return nil, protocolError(iwire.ErrMalformedFrame, "snappy decode failed: %v", err)
		}
		if len(out) != wantLen {
			return nil, protocolError(iwire.ErrMalformedFrame, "snappy decoded length %d != declared %d", len(out), wantLen)
		}
		return out, nil

	case CompressionZlib:
		br := bytes.NewReader(payload)
		zr, err := zlib.NewReader(br)
		if err != nil {
			return nil, protocolError(iwire.ErrMalformedFrame, "zlib reader failed: %v", err)
		}
		defer func() { _ = zr.Close() }()
		if cap(dst) < wantLen {
			dst = make([]byte, wantLen)
		} else {
			dst = dst[:wantLen]
		}
		if _, err := io.ReadFull(zr, dst); err != nil {
			return nil, protocolError(iwire.ErrMalformedFrame, "zlib decode failed: %v", err)
		}
		var extra [1]byte
		nExtra, extraErr := zr.Read(extra[:])
		if nExtra > 0 {
			return nil, protocolError(iwire.ErrMalformedFrame, "zlib payload exceeds declared uncompressed length %d", wantLen)
		}
		if !errors.Is(extraErr, io.EOF) {
			return nil, protocolError(iwire.ErrMalformedFrame, "zlib trailer verification failed: %v", extraErr)
		}
		if closeErr := zr.Close(); closeErr != nil {
			return nil, protocolError(iwire.ErrMalformedFrame, "zlib close failed: %v", closeErr)
		}
		if br.Len() != 0 {
			return nil, protocolError(iwire.ErrMalformedFrame, "zlib compressed frame has %d trailing bytes", br.Len())
		}
		return dst, nil

	default:
		return nil, protocolError(iwire.ErrUnsupportedFeature, "unsupported compressed frame codec %d", codec)
	}
}
