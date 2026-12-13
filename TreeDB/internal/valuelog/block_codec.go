package valuelog

import (
	"errors"
	"fmt"
	"sync"

	"github.com/minio/minlz"
	"github.com/pierrec/lz4/v4"
	"github.com/snissn/compress/s2"
	"github.com/snissn/compress/zstd"
	"github.com/snissn/gomap/TreeDB/internal/limits"
)

// BlockCodec identifies non-dictionary value-log frame compression codecs.
type BlockCodec uint8

const (
	BlockCodecNone BlockCodec = iota
	BlockCodecSnappy
	BlockCodecLZ4
	BlockCodecZSTD
	BlockCodecZSTDByteSplit4
	BlockCodecMinLZ
)

// UnsupportedBlockCodecError reports an unknown per-frame block codec ID.
type UnsupportedBlockCodecError struct {
	CodecID uint8
}

func (e UnsupportedBlockCodecError) Error() string {
	return fmt.Sprintf("valuelog: unsupported block codec id %d", e.CodecID)
}

func normalizeBlockCodec(codec BlockCodec) BlockCodec {
	switch codec {
	case BlockCodecSnappy, BlockCodecLZ4, BlockCodecZSTD, BlockCodecZSTDByteSplit4, BlockCodecMinLZ:
		return codec
	default:
		return BlockCodecSnappy
	}
}

func normalizeDictCodec(codec BlockCodec) BlockCodec {
	if codec == BlockCodecLZ4 {
		return BlockCodecLZ4
	}
	return BlockCodecNone
}

const blockZstdSmallMaxBytes = 64 << 10

var (
	blockZstdEncoderPool      sync.Pool
	blockZstdSmallEncoderPool sync.Pool
)

func newBlockZstdEncoder(window int) (*zstd.Encoder, error) {
	return zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.SpeedFastest),
		zstd.WithWindowSize(window),
		zstd.WithEncoderConcurrency(1),
		zstd.WithEncoderCRC(false),
	)
}

func getBlockZstdEncoder() (*zstd.Encoder, error) {
	if v := blockZstdEncoderPool.Get(); v != nil {
		if enc, ok := v.(*zstd.Encoder); ok && enc != nil {
			return enc, nil
		}
	}
	return newBlockZstdEncoder(1 << 20)
}

func putBlockZstdEncoder(enc *zstd.Encoder) {
	if enc == nil {
		return
	}
	blockZstdEncoderPool.Put(enc)
}

func getBlockZstdSmallEncoder() (*zstd.Encoder, error) {
	if v := blockZstdSmallEncoderPool.Get(); v != nil {
		if enc, ok := v.(*zstd.Encoder); ok && enc != nil {
			return enc, nil
		}
	}
	return newBlockZstdEncoder(blockZstdSmallMaxBytes)
}

func putBlockZstdSmallEncoder(enc *zstd.Encoder) {
	if enc == nil {
		return
	}
	blockZstdSmallEncoderPool.Put(enc)
}

// blockCodecScratch holds per-writer/preparer codec state. It is intentionally
// caller-owned and not safe for concurrent use.
type blockCodecScratch struct {
	lz4Compressor *lz4.Compressor
	zstdSmallEnc  *zstd.Encoder
	splitScratch  []byte
	planeScratch  []byte
}

func (s *blockCodecScratch) zstdSmall() (*zstd.Encoder, error) {
	if s == nil {
		return nil, nil
	}
	if s.zstdSmallEnc == nil {
		enc, err := newBlockZstdEncoder(blockZstdSmallMaxBytes)
		if err != nil {
			return nil, err
		}
		s.zstdSmallEnc = enc
	}
	return s.zstdSmallEnc, nil
}

func (s *blockCodecScratch) lz4() *lz4.Compressor {
	if s == nil {
		return nil
	}
	if s.lz4Compressor == nil {
		s.lz4Compressor = &lz4.Compressor{}
	}
	return s.lz4Compressor
}

func encodeBlockPayload(codec BlockCodec, raw []byte, dst []byte) ([]byte, error) {
	return encodeBlockPayloadWithScratch(codec, raw, dst, nil)
}

func encodeBlockPayloadWithScratch(codec BlockCodec, raw []byte, dst []byte, scratch *blockCodecScratch) ([]byte, error) {
	if len(raw) == 0 {
		if dst == nil {
			return nil, nil
		}
		return dst[:0], nil
	}
	switch normalizeBlockCodec(codec) {
	case BlockCodecSnappy:
		need := s2.MaxEncodedLen(len(raw))
		if len(dst) < need {
			if cap(dst) < need {
				dst = make([]byte, need)
			} else {
				dst = dst[:need]
			}
		} else {
			dst = dst[:need]
		}
		return s2.EncodeSnappy(dst, raw), nil
	case BlockCodecLZ4:
		bound := lz4.CompressBlockBound(len(raw))
		if cap(dst) < bound {
			dst = make([]byte, bound)
		}
		dst = dst[:bound]
		var (
			n   int
			err error
		)
		if scratch != nil {
			n, err = scratch.lz4().CompressBlock(raw, dst)
		} else {
			n, err = lz4.CompressBlock(raw, dst, nil)
		}
		if err != nil {
			return nil, err
		}
		if n <= 0 {
			return nil, errEncodedTooLarge
		}
		return dst[:n], nil
	case BlockCodecZSTD:
		if len(raw) <= blockZstdSmallMaxBytes {
			if scratch != nil {
				enc, err := scratch.zstdSmall()
				if err != nil {
					return nil, err
				}
				return enc.EncodeAll(raw, dst[:0]), nil
			}
			enc, err := getBlockZstdSmallEncoder()
			if err != nil {
				return nil, err
			}
			defer putBlockZstdSmallEncoder(enc)
			return enc.EncodeAll(raw, dst[:0]), nil
		}
		enc, err := getBlockZstdEncoder()
		if err != nil {
			return nil, err
		}
		defer putBlockZstdEncoder(enc)
		return enc.EncodeAll(raw, dst[:0]), nil
	case BlockCodecZSTDByteSplit4:
		mode := detectByteSplit4Mode(raw)
		rot1 := mode == byteSplit4Rot1
		return encodeByteSplit4PayloadWithScratch(raw, dst, rot1, scratch)
	case BlockCodecMinLZ:
		need := minlz.MaxEncodedLen(len(raw))
		if need < 0 {
			return nil, errEncodedTooLarge
		}
		if cap(dst) < need {
			dst = make([]byte, need)
		} else {
			dst = dst[:need]
		}
		out, err := minlz.Encode(dst, raw, minlz.LevelFastestSIMD)
		if err != nil {
			if errors.Is(err, minlz.ErrTooLarge) {
				return nil, errEncodedTooLarge
			}
			return nil, err
		}
		return out, nil
	default:
		return nil, UnsupportedBlockCodecError{CodecID: uint8(codec)}
	}
}

func decodeBlockPayload(codecID uint8, payload []byte, rawLen uint32, dst []byte) ([]byte, error) {
	if rawLen == 0 {
		if len(payload) != 0 {
			return nil, ErrCorrupt
		}
		return dst[:0], nil
	}
	switch BlockCodec(codecID) {
	case BlockCodecSnappy:
		need := int(rawLen)
		decodedLen, err := s2.DecodedLen(payload)
		if err != nil {
			return nil, err
		}
		if decodedLen != need {
			return nil, ErrCorrupt
		}
		if cap(dst) < need {
			dst = make([]byte, need)
		} else {
			dst = dst[:need]
		}
		out, err := s2.Decode(dst, payload)
		if err != nil {
			return nil, err
		}
		if uint32(len(out)) != rawLen {
			return nil, ErrCorrupt
		}
		return out, nil
	case BlockCodecLZ4:
		if cap(dst) < int(rawLen) {
			dst = make([]byte, int(rawLen))
		} else {
			dst = dst[:int(rawLen)]
		}
		n, err := lz4.UncompressBlock(payload, dst)
		if err != nil {
			return nil, err
		}
		if n != int(rawLen) {
			return nil, ErrCorrupt
		}
		return dst[:n], nil
	case BlockCodecZSTD:
		needCap := zstdDecodeDstCap(rawLen)
		if cap(dst) < int(rawLen) {
			dst = make([]byte, 0, needCap)
		} else if cap(dst) >= needCap {
			dst = dst[:0:needCap]
		} else {
			dst = dst[:0:int(rawLen)]
		}
		dec, err := getNoDictDecoder()
		if err != nil {
			return nil, err
		}
		defer putNoDictDecoder(dec)
		out, err := dec.DecodeAll(payload, dst)
		if err != nil {
			return nil, err
		}
		if uint32(len(out)) != rawLen {
			return nil, ErrCorrupt
		}
		return out, nil
	case BlockCodecZSTDByteSplit4:
		return decodeByteSplit4Payload(payload, rawLen, dst)
	case BlockCodecMinLZ:
		need := int(rawLen)
		isMLZ, decodedLen, err := minlz.IsMinLZ(payload)
		if err != nil || !isMLZ || decodedLen != need {
			return nil, ErrCorrupt
		}
		if cap(dst) < need {
			dst = make([]byte, need)
		} else {
			dst = dst[:need]
		}
		out, err := minlz.Decode(dst, payload)
		if err != nil {
			return nil, ErrCorrupt
		}
		if uint32(len(out)) != rawLen {
			return nil, ErrCorrupt
		}
		return out, nil
	default:
		return nil, UnsupportedBlockCodecError{CodecID: codecID}
	}
}

func encodeDictLZ4PayloadWithScratch(raw, dict, dst []byte, scratch *blockCodecScratch) ([]byte, error) {
	if len(raw) == 0 {
		if dst == nil {
			return nil, nil
		}
		return dst[:0], nil
	}
	if len(dict) == 0 {
		return nil, ErrMissingDict
	}
	bound := lz4.CompressBlockBound(len(raw))
	if cap(dst) < bound {
		dst = make([]byte, bound)
	}
	dst = dst[:bound]
	var (
		n   int
		err error
	)
	if scratch != nil {
		n, err = scratch.lz4().CompressBlockWithDict(raw, dst, dict)
	} else {
		n, err = lz4.CompressBlockWithDict(raw, dst, dict)
	}
	if err != nil {
		return nil, err
	}
	if n <= 0 {
		return nil, errEncodedTooLarge
	}
	return dst[:n], nil
}

func decodeDictLZ4Payload(payload, dict []byte, rawLen uint32, dst []byte) ([]byte, error) {
	if len(dict) == 0 {
		return nil, ErrMissingDict
	}
	if rawLen == 0 {
		if len(payload) != 0 {
			return nil, ErrCorrupt
		}
		return dst[:0], nil
	}
	if limits.MaxRecordSize > 0 && int64(rawLen) > limits.MaxRecordSize {
		return nil, ErrRecordTooLarge
	}
	if cap(dst) < int(rawLen) {
		dst = make([]byte, int(rawLen))
	} else {
		dst = dst[:int(rawLen)]
	}
	n, err := lz4.UncompressBlockWithDict(payload, dst, dict)
	if err != nil {
		return nil, err
	}
	if n != int(rawLen) {
		return nil, ErrCorrupt
	}
	return dst[:n], nil
}
