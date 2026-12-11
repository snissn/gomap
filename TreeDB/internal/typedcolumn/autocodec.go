package typedcolumn

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"unsafe"

	"github.com/minio/minlz"
	"github.com/snissn/compress/zstd"
)

// AutoCodecProfile selects the throughput-vs-density tradeoff used by
// EncodeAutoBlock when choosing between Raw, MinLZ, and ZSTD.
type AutoCodecProfile uint8

const (
	// AutoCodecBalanced is the default profile: fast-rejects incompressible
	// blocks after MinLZ, prefers MinLZ for fast-decode blocks, and upgrades to
	// ZSTD (SpeedDefault) when ZSTD saves at least 12% over MinLZ.
	AutoCodecBalanced AutoCodecProfile = iota
	// AutoCodecSpeed prioritizes encode/decode throughput: skips ZSTD completely
	// when MinLZ already compresses to <= 60% of raw, and otherwise requires ZSTD
	// to save at least 25% over MinLZ.
	AutoCodecSpeed
	// AutoCodecDensity prioritizes compressed size: uses ZSTD
	// SpeedBetterCompression, probes a 4 KiB sample even if MinLZ fails to shrink
	// the block, and upgrades to ZSTD when ZSTD saves at least 3% over MinLZ.
	AutoCodecDensity
)

func (p AutoCodecProfile) String() string {
	switch p {
	case AutoCodecBalanced:
		return "balanced"
	case AutoCodecSpeed:
		return "speed"
	case AutoCodecDensity:
		return "density"
	default:
		return fmt.Sprintf("auto_codec_profile_%d", p)
	}
}

// ParseAutoCodecProfile parses an AutoCodec profile name ("", "balanced",
// "speed", or "density") case-insensitively. Empty string defaults to
// AutoCodecBalanced.
func ParseAutoCodecProfile(raw string) (AutoCodecProfile, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "balanced":
		return AutoCodecBalanced, nil
	case "speed":
		return AutoCodecSpeed, nil
	case "density":
		return AutoCodecDensity, nil
	default:
		return 0, fmt.Errorf("typedcolumn: unsupported autocodec profile %q", raw)
	}
}

const (
	// DefaultAutoCodecMinCompressBytes is the minimum raw payload length
	// eligible for compression; smaller payloads stay CompressionNone.
	DefaultAutoCodecMinCompressBytes = 256
	// DefaultAutoCodecMinSavingsRatio requires a compressed payload to shrink
	// the raw block by at least 5% before replacing Raw.
	DefaultAutoCodecMinSavingsRatio = 0.05
	// DefaultAutoCodecBalancedZSTDExtraSavingsRatio requires ZSTD to beat MinLZ
	// by at least 12% under AutoCodecBalanced.
	DefaultAutoCodecBalancedZSTDExtraSavingsRatio = 0.12
	// DefaultAutoCodecSpeedZSTDExtraSavingsRatio requires ZSTD to beat MinLZ by
	// at least 25% under AutoCodecSpeed.
	DefaultAutoCodecSpeedZSTDExtraSavingsRatio = 0.25
	// DefaultAutoCodecDensityZSTDExtraSavingsRatio requires ZSTD to beat MinLZ
	// by at least 3% under AutoCodecDensity.
	DefaultAutoCodecDensityZSTDExtraSavingsRatio = 0.03
	// DefaultAutoCodecMaxDecodeBytes is the default fail-closed raw length cap
	// enforced by DecodeAutoBlock (64 MiB).
	DefaultAutoCodecMaxDecodeBytes = 64 << 20

	autoCodecSpeedSkipZSTDRatio    = 0.60
	autoCodecDensitySampleBytes    = 4 << 10
	autoCodecMaxPooledScratchBytes = 4 << 20
)

// AutoCodecOptions configures AutoCodec block admission thresholds. Zero-value
// fields fall back to profile defaults.
type AutoCodecOptions struct {
	Profile               AutoCodecProfile
	MinCompressBytes      int
	MinSavingsRatio       float64
	ZSTDExtraSavingsRatio float64
	MaxDecodeBytes        int
}

type normalizedAutoCodecOptions struct {
	profile               AutoCodecProfile
	minCompressBytes      int
	minSavingsRatio       float64
	zstdExtraSavingsRatio float64
	maxDecodeBytes        int
}

type autoCodecEncodeStats struct {
	minlzTrials int
	zstdProbes  int
	zstdTrials  int
}

func normalizeAutoCodecOptions(opts AutoCodecOptions) (normalizedAutoCodecOptions, error) {
	var defaultExtra float64
	switch opts.Profile {
	case AutoCodecBalanced:
		defaultExtra = DefaultAutoCodecBalancedZSTDExtraSavingsRatio
	case AutoCodecSpeed:
		defaultExtra = DefaultAutoCodecSpeedZSTDExtraSavingsRatio
	case AutoCodecDensity:
		defaultExtra = DefaultAutoCodecDensityZSTDExtraSavingsRatio
	default:
		return normalizedAutoCodecOptions{}, fmt.Errorf("typedcolumn: unsupported autocodec profile %d", opts.Profile)
	}

	minBytes := opts.MinCompressBytes
	if minBytes < 0 {
		return normalizedAutoCodecOptions{}, fmt.Errorf("typedcolumn: autocodec min_compress_bytes=%d must be non-negative", minBytes)
	}
	if minBytes == 0 {
		minBytes = DefaultAutoCodecMinCompressBytes
	}

	minSavings := opts.MinSavingsRatio
	if math.IsNaN(minSavings) || math.IsInf(minSavings, 0) || minSavings < 0 || minSavings >= 1 {
		return normalizedAutoCodecOptions{}, fmt.Errorf("typedcolumn: autocodec min_savings_ratio=%v must be in [0, 1)", minSavings)
	}
	if minSavings == 0 {
		minSavings = DefaultAutoCodecMinSavingsRatio
	}

	extraSavings := opts.ZSTDExtraSavingsRatio
	if math.IsNaN(extraSavings) || math.IsInf(extraSavings, 0) || extraSavings < 0 || extraSavings >= 1 {
		return normalizedAutoCodecOptions{}, fmt.Errorf("typedcolumn: autocodec zstd_extra_savings_ratio=%v must be in [0, 1)", extraSavings)
	}
	if extraSavings == 0 {
		extraSavings = defaultExtra
	}

	maxDecode := opts.MaxDecodeBytes
	if maxDecode < 0 {
		return normalizedAutoCodecOptions{}, fmt.Errorf("typedcolumn: autocodec max_decode_bytes=%d must be non-negative", maxDecode)
	}
	if maxDecode == 0 {
		maxDecode = DefaultAutoCodecMaxDecodeBytes
	}

	return normalizedAutoCodecOptions{
		profile:               opts.Profile,
		minCompressBytes:      minBytes,
		minSavingsRatio:       minSavings,
		zstdExtraSavingsRatio: extraSavings,
		maxDecodeBytes:        maxDecode,
	}, nil
}

var (
	autoCodecZstdDefaultEncoderPool sync.Pool
	autoCodecZstdDensityEncoderPool sync.Pool
	autoCodecZstdDecoderPool        sync.Pool
	autoCodecScratchPool            sync.Pool
)

func getAutoCodecZstdEncoder(density bool) (*zstd.Encoder, error) {
	pool := &autoCodecZstdDefaultEncoderPool
	level := zstd.SpeedDefault
	if density {
		pool = &autoCodecZstdDensityEncoderPool
		level = zstd.SpeedBetterCompression
	}
	if v := pool.Get(); v != nil {
		if enc, ok := v.(*zstd.Encoder); ok && enc != nil {
			return enc, nil
		}
	}
	return zstd.NewWriter(nil,
		zstd.WithEncoderLevel(level),
		zstd.WithEncoderConcurrency(1),
		zstd.WithEncoderCRC(false),
	)
}

func putAutoCodecZstdEncoder(density bool, enc *zstd.Encoder) {
	if enc == nil {
		return
	}
	if density {
		autoCodecZstdDensityEncoderPool.Put(enc)
		return
	}
	autoCodecZstdDefaultEncoderPool.Put(enc)
}

func getAutoCodecZstdDecoder(rawLen int) (*zstd.Decoder, bool, error) {
	if rawLen <= DefaultAutoCodecMaxDecodeBytes {
		if v := autoCodecZstdDecoderPool.Get(); v != nil {
			if dec, ok := v.(*zstd.Decoder); ok && dec != nil {
				return dec, true, nil
			}
		}
		dec, err := zstd.NewReader(nil,
			zstd.WithDecoderConcurrency(1),
			zstd.WithDecoderMaxMemory(DefaultAutoCodecMaxDecodeBytes),
			zstd.WithDecodeAllCapLimit(true),
		)
		return dec, err == nil, err
	}
	dec, err := zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderMaxMemory(uint64(rawLen)),
		zstd.WithDecodeAllCapLimit(true),
	)
	return dec, false, err
}

func putAutoCodecZstdDecoder(dec *zstd.Decoder, pooled bool) {
	if dec == nil {
		return
	}
	if pooled {
		autoCodecZstdDecoderPool.Put(dec)
		return
	}
	dec.Close()
}

func getAutoCodecScratch(capacity int) *[]byte {
	if v := autoCodecScratchPool.Get(); v != nil {
		if buf, ok := v.(*[]byte); ok && buf != nil {
			if cap(*buf) < capacity {
				*buf = make([]byte, 0, capacity)
			} else {
				*buf = (*buf)[:0]
			}
			return buf
		}
	}
	b := make([]byte, 0, capacity)
	return &b
}

func putAutoCodecScratch(buf *[]byte) {
	if buf == nil || cap(*buf) > autoCodecMaxPooledScratchBytes {
		return
	}
	*buf = (*buf)[:0]
	autoCodecScratchPool.Put(buf)
}

func autoCodecMeetsSavings(compressedLen, referenceLen int, minSavingsRatio float64) bool {
	if compressedLen >= referenceLen || referenceLen <= 0 {
		return false
	}
	return float64(compressedLen) <= float64(referenceLen)*(1.0-minSavingsRatio)
}

// slicesOverlap reports whether a's backing array (up to cap(a)) overlaps with
// b's active bytes [0:len(b)].
func slicesOverlap(a, b []byte) bool {
	if cap(a) == 0 || len(b) == 0 {
		return false
	}
	aStart := uintptr(unsafe.Pointer(unsafe.SliceData(a)))
	aEnd := aStart + uintptr(cap(a)) - 1
	bStart := uintptr(unsafe.Pointer(unsafe.SliceData(b)))
	bEnd := bStart + uintptr(len(b)) - 1
	return aStart <= bEnd && bStart <= aEnd
}

// EncodeAutoBlock deterministically chooses Raw (CompressionNone),
// CompressionMinLZ, or CompressionZSTD for raw according to opts. The encoded
// payload is written into dst (reusing dst's backing array when sufficient and
// non-overlapping; if dst overlaps raw, a fresh output buffer is allocated).
func EncodeAutoBlock(dst, raw []byte, opts AutoCodecOptions) (Compression, []byte, error) {
	return encodeAutoBlock(dst, raw, opts, nil)
}

func encodeAutoBlock(dst, raw []byte, opts AutoCodecOptions, stats *autoCodecEncodeStats) (Compression, []byte, error) {
	cfg, err := normalizeAutoCodecOptions(opts)
	if err != nil {
		return CompressionNone, nil, err
	}
	if slicesOverlap(dst, raw) {
		dst = nil
	}

	// Fast path: tiny payloads remain Raw without touching any compressor.
	if len(raw) < cfg.minCompressBytes {
		return CompressionNone, append(dst[:0], raw...), nil
	}

	density := cfg.profile == AutoCodecDensity

	// Try MinLZ first when the block fits within minlz.MaxBlockSize.
	minlzNeed := minlz.MaxEncodedLen(len(raw))
	if minlzNeed >= 0 {
		var minlzBuf []byte
		if cap(dst) < minlzNeed {
			minlzBuf = make([]byte, minlzNeed)
		} else {
			minlzBuf = dst[:minlzNeed]
		}
		if stats != nil {
			stats.minlzTrials++
		}
		minlzOut, err := minlz.Encode(minlzBuf, raw, minlz.LevelFastestSIMD)
		if err != nil && !errors.Is(err, minlz.ErrTooLarge) {
			return CompressionNone, nil, fmt.Errorf("typedcolumn: autocodec minlz encode: %w", err)
		}
		if err == nil {
			minlzLen := len(minlzOut)
			minlzMeetsMinSavings := autoCodecMeetsSavings(minlzLen, len(raw), cfg.minSavingsRatio)

			// Incompressible fast-reject: if MinLZ cannot shrink raw at all, skip
			// full ZSTD on Balanced/Speed (probe a 4 KiB sample only on Density).
			if minlzLen >= len(raw) {
				if !density {
					return CompressionNone, append(minlzBuf[:0], raw...), nil
				}
				return encodeAutoBlockDensityZSTDProbe(minlzBuf, raw, cfg, stats)
			}

			// Speed profile fast accept: skip ZSTD trial completely when MinLZ
			// already achieves <= 60% of raw (and satisfies MinSavingsRatio).
			if cfg.profile == AutoCodecSpeed &&
				minlzMeetsMinSavings &&
				float64(minlzLen) <= float64(len(raw))*autoCodecSpeedSkipZSTDRatio {
				return CompressionMinLZ, minlzOut, nil
			}

			// Trial ZSTD into a pooled scratch buffer so minlzOut in dst stays
			// intact with zero re-encoding and zero allocations if MinLZ wins.
			zstdEnc, err := getAutoCodecZstdEncoder(density)
			if err != nil {
				return CompressionNone, nil, fmt.Errorf("typedcolumn: autocodec zstd encoder: %w", err)
			}
			scratch := getAutoCodecScratch(minlzLen)
			if stats != nil {
				stats.zstdTrials++
			}
			zstdOut := zstdEnc.EncodeAll(raw, (*scratch)[:0])
			*scratch = zstdOut
			putAutoCodecZstdEncoder(density, zstdEnc)

			zstdLen := len(zstdOut)
			if autoCodecMeetsSavings(zstdLen, minlzLen, cfg.zstdExtraSavingsRatio) &&
				autoCodecMeetsSavings(zstdLen, len(raw), cfg.minSavingsRatio) {
				out := append(minlzBuf[:0], zstdOut...)
				putAutoCodecScratch(scratch)
				return CompressionZSTD, out, nil
			}
			putAutoCodecScratch(scratch)

			if minlzMeetsMinSavings {
				return CompressionMinLZ, minlzOut, nil
			}
			return CompressionNone, append(minlzBuf[:0], raw...), nil
		}
	}

	// Fallback for blocks exceeding minlz.MaxBlockSize (8 MiB): probe a 4 KiB
	// sample before running full ZSTD so huge incompressible blocks fast-reject.
	if !density {
		sampleLen := len(raw)
		if sampleLen > autoCodecDensitySampleBytes {
			sampleLen = autoCodecDensitySampleBytes
		}
		sample := raw[:sampleLen]
		sampleNeed := minlz.MaxEncodedLen(sampleLen)
		if sampleNeed >= 0 {
			scratch := getAutoCodecScratch(sampleNeed)
			sampleBuf := (*scratch)[:sampleNeed]
			if stats != nil {
				stats.minlzTrials++
			}
			sampleOut, err := minlz.Encode(sampleBuf, sample, minlz.LevelFastestSIMD)
			putAutoCodecScratch(scratch)
			if err != nil && !errors.Is(err, minlz.ErrTooLarge) {
				return CompressionNone, nil, fmt.Errorf("typedcolumn: autocodec minlz probe: %w", err)
			}
			if err != nil || len(sampleOut) >= sampleLen {
				return CompressionNone, append(dst[:0], raw...), nil
			}
		}
		zstdEnc, err := getAutoCodecZstdEncoder(false)
		if err != nil {
			return CompressionNone, nil, fmt.Errorf("typedcolumn: autocodec zstd encoder: %w", err)
		}
		if stats != nil {
			stats.zstdTrials++
		}
		zstdOut := zstdEnc.EncodeAll(raw, dst[:0])
		putAutoCodecZstdEncoder(false, zstdEnc)
		if autoCodecMeetsSavings(len(zstdOut), len(raw), cfg.minSavingsRatio) {
			return CompressionZSTD, zstdOut, nil
		}
		return CompressionNone, append(zstdOut[:0], raw...), nil
	}
	return encodeAutoBlockDensityZSTDProbe(dst, raw, cfg, stats)
}

func encodeAutoBlockDensityZSTDProbe(dst, raw []byte, cfg normalizedAutoCodecOptions, stats *autoCodecEncodeStats) (Compression, []byte, error) {
	zstdEnc, err := getAutoCodecZstdEncoder(true)
	if err != nil {
		return CompressionNone, nil, fmt.Errorf("typedcolumn: autocodec zstd encoder: %w", err)
	}
	defer putAutoCodecZstdEncoder(true, zstdEnc)

	if len(raw) > autoCodecDensitySampleBytes {
		sample := raw[:autoCodecDensitySampleBytes]
		scratch := getAutoCodecScratch(autoCodecDensitySampleBytes)
		if stats != nil {
			stats.zstdProbes++
		}
		probeOut := zstdEnc.EncodeAll(sample, (*scratch)[:0])
		*scratch = probeOut
		probeOK := autoCodecMeetsSavings(len(probeOut), len(sample), cfg.minSavingsRatio)
		putAutoCodecScratch(scratch)
		if !probeOK {
			return CompressionNone, append(dst[:0], raw...), nil
		}
	}

	if stats != nil {
		stats.zstdTrials++
	}
	zstdOut := zstdEnc.EncodeAll(raw, dst[:0])
	if autoCodecMeetsSavings(len(zstdOut), len(raw), cfg.minSavingsRatio) {
		return CompressionZSTD, zstdOut, nil
	}
	return CompressionNone, append(zstdOut[:0], raw...), nil
}

// DecodeAutoBlock decodes a block produced by EncodeAutoBlock into dst (reusing
// dst's backing array when sufficient and non-overlapping; if dst overlaps
// payload, a fresh output buffer is allocated so in-place aliases cannot
// corrupt decompression). It fails closed on unsupported codecs (accepting only
// CompressionNone, CompressionMinLZ, and CompressionZSTD), negative or
// oversized rawLen (> maxDecodeBytes), corrupt payloads, and decoded length
// mismatches. When maxDecodeBytes == 0, DefaultAutoCodecMaxDecodeBytes (64 MiB)
// is used.
func DecodeAutoBlock(dst []byte, codec Compression, rawLen int, payload []byte, maxDecodeBytes int) ([]byte, error) {
	if maxDecodeBytes < 0 {
		return nil, fmt.Errorf("typedcolumn: autocodec invalid max_decode_bytes=%d", maxDecodeBytes)
	}
	if maxDecodeBytes == 0 {
		maxDecodeBytes = DefaultAutoCodecMaxDecodeBytes
	}
	if rawLen < 0 {
		return nil, fmt.Errorf("typedcolumn: autocodec negative raw_len=%d", rawLen)
	}
	if rawLen > maxDecodeBytes {
		return nil, fmt.Errorf("typedcolumn: autocodec raw_len=%d exceeds max_decode_bytes=%d", rawLen, maxDecodeBytes)
	}
	if slicesOverlap(dst, payload) {
		dst = nil
	}

	switch codec {
	case CompressionNone:
		if len(payload) != rawLen {
			return nil, fmt.Errorf("typedcolumn: autocodec raw payload length=%d want=%d", len(payload), rawLen)
		}
		return append(dst[:0], payload...), nil

	case CompressionMinLZ:
		if len(payload) == 0 {
			return nil, errors.New("typedcolumn: autocodec empty minlz payload")
		}
		isMLZ, decodedLen, err := minlz.IsMinLZ(payload)
		if err != nil {
			return nil, fmt.Errorf("typedcolumn: autocodec minlz decoded length: %w", err)
		}
		if !isMLZ {
			return nil, errors.New("typedcolumn: autocodec payload is not valid minlz")
		}
		if decodedLen < 0 || decodedLen > maxDecodeBytes {
			return nil, fmt.Errorf("typedcolumn: autocodec minlz decoded length=%d exceeds max_decode_bytes=%d", decodedLen, maxDecodeBytes)
		}
		if decodedLen != rawLen {
			return nil, fmt.Errorf("typedcolumn: autocodec minlz decoded length=%d want=%d", decodedLen, rawLen)
		}
		if cap(dst) < decodedLen {
			dst = make([]byte, decodedLen)
		} else {
			dst = dst[:decodedLen]
		}
		out, err := minlz.Decode(dst, payload)
		if err != nil {
			return nil, fmt.Errorf("typedcolumn: autocodec minlz decode: %w", err)
		}
		if len(out) != rawLen {
			return nil, fmt.Errorf("typedcolumn: autocodec minlz decoded length=%d want=%d", len(out), rawLen)
		}
		return out, nil

	case CompressionZSTD:
		if len(payload) == 0 {
			return nil, errors.New("typedcolumn: autocodec empty zstd payload")
		}
		dec, pooled, err := getAutoCodecZstdDecoder(rawLen)
		if err != nil {
			return nil, fmt.Errorf("typedcolumn: autocodec zstd decoder: %w", err)
		}
		defer putAutoCodecZstdDecoder(dec, pooled)
		decodeDst := dst[:0]
		needCap := rawLen + zstdDecodeFastSlack
		if rawLen > math.MaxInt-zstdDecodeFastSlack {
			needCap = rawLen
		}
		if cap(decodeDst) >= needCap {
			decodeDst = decodeDst[:0:needCap]
		} else {
			decodeDst = make([]byte, 0, needCap)
		}
		out, err := dec.DecodeAll(payload, decodeDst)
		if err != nil {
			return nil, fmt.Errorf("typedcolumn: autocodec zstd decode: %w", err)
		}
		if len(out) != rawLen {
			return nil, fmt.Errorf("typedcolumn: autocodec zstd decoded length=%d want=%d", len(out), rawLen)
		}
		return out, nil

	default:
		return nil, fmt.Errorf("typedcolumn: autocodec unsupported compression %s", codec)
	}
}
