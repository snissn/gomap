package collections

import (
	"errors"
	"fmt"
	"sync"

	"github.com/snissn/compress/zstd"
)

const (
	// collectionMetaZstdThreshold is the raw JSON size above which
	// CollectionMeta catalog entries are wrapped in a TMZ1 ZSTD envelope so
	// wide schemas (e.g. 105+ ClickBench columns, ~11 KiB raw JSON) fit
	// comfortably inside a single 4 KiB system-tree leaf page.
	collectionMetaZstdThreshold = 2048

	// collectionMetaZstdMaxDecodedBytes bounds decompressed CollectionMeta JSON
	// to defend against corrupt or adversarial catalog frames.
	collectionMetaZstdMaxDecodedBytes = 1 << 20 // 1 MiB
)

var (
	collectionMetaZstdMagic = [4]byte{'T', 'M', 'Z', '1'}

	collectionMetaZstdEncOnce sync.Once
	collectionMetaZstdEnc     *zstd.Encoder
	collectionMetaZstdEncErr  error

	collectionMetaZstdDecOnce sync.Once
	collectionMetaZstdDec     *zstd.Decoder
	collectionMetaZstdDecErr  error
)

func getCollectionMetaZstdEncoder() (*zstd.Encoder, error) {
	collectionMetaZstdEncOnce.Do(func() {
		collectionMetaZstdEnc, collectionMetaZstdEncErr = zstd.NewWriter(nil,
			zstd.WithEncoderLevel(zstd.SpeedDefault),
			zstd.WithEncoderConcurrency(1),
		)
	})
	return collectionMetaZstdEnc, collectionMetaZstdEncErr
}

func getCollectionMetaZstdDecoder() (*zstd.Decoder, error) {
	collectionMetaZstdDecOnce.Do(func() {
		collectionMetaZstdDec, collectionMetaZstdDecErr = zstd.NewReader(nil,
			zstd.WithDecoderConcurrency(1),
			zstd.WithDecoderMaxMemory(collectionMetaZstdMaxDecodedBytes),
		)
	})
	return collectionMetaZstdDec, collectionMetaZstdDecErr
}

// encodeCollectionMetaEnvelope wraps raw JSON metadata in a TMZ1 ZSTD envelope
// when it exceeds collectionMetaZstdThreshold and compression shrinks it.
// Small metadata (<= 2 KiB) is returned untouched as plain JSON.
func encodeCollectionMetaEnvelope(rawJSON []byte) ([]byte, error) {
	if len(rawJSON) > collectionMetaZstdMaxDecodedBytes {
		return nil, errors.New("collections: collection metadata exceeds maximum decoded size")
	}
	if len(rawJSON) <= collectionMetaZstdThreshold {
		return rawJSON, nil
	}
	enc, err := getCollectionMetaZstdEncoder()
	if err != nil {
		return nil, fmt.Errorf("collections: init metadata zstd encoder: %w", err)
	}
	buf := make([]byte, 4, 4+len(rawJSON)/2)
	copy(buf[:4], collectionMetaZstdMagic[:])
	buf = enc.EncodeAll(rawJSON, buf)
	if len(buf) >= len(rawJSON) {
		return rawJSON, nil
	}
	return buf, nil
}

// decodeCollectionMetaEnvelope transparently unwraps a TMZ1 ZSTD-compressed
// CollectionMeta envelope, or returns plain JSON bytes unchanged.
func decodeCollectionMetaEnvelope(raw []byte) ([]byte, error) {
	if len(raw) < 4 || raw[0] != collectionMetaZstdMagic[0] || raw[1] != collectionMetaZstdMagic[1] ||
		raw[2] != collectionMetaZstdMagic[2] || raw[3] != collectionMetaZstdMagic[3] {
		return raw, nil
	}
	dec, err := getCollectionMetaZstdDecoder()
	if err != nil {
		return nil, fmt.Errorf("collections: init metadata zstd decoder: %w", err)
	}
	decoded, err := dec.DecodeAll(raw[4:], nil)
	if err != nil {
		return nil, fmt.Errorf("collections: decode compressed collection metadata: %w", err)
	}
	if len(decoded) > collectionMetaZstdMaxDecodedBytes {
		return nil, errors.New("collections: decompressed collection metadata exceeds maximum size")
	}
	return decoded, nil
}
