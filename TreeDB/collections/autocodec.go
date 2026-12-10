package collections

import (
	"fmt"

	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

// AutoBlockCodec identifies the wire-stable block compression codec chosen by
// EncodeAutoBlock and accepted by DecodeAutoBlock.
type AutoBlockCodec uint8

const (
	// AutoBlockCodecRaw stores the payload uncompressed.
	AutoBlockCodecRaw AutoBlockCodec = 0
	// AutoBlockCodecMinLZ stores the payload as a MinLZ block.
	AutoBlockCodecMinLZ AutoBlockCodec = 1
	// AutoBlockCodecZSTD stores the payload as a ZSTD frame.
	AutoBlockCodecZSTD AutoBlockCodec = 2
)

func (c AutoBlockCodec) String() string {
	switch c {
	case AutoBlockCodecRaw:
		return "raw"
	case AutoBlockCodecMinLZ:
		return "minlz"
	case AutoBlockCodecZSTD:
		return "zstd"
	default:
		return fmt.Sprintf("auto_block_codec_%d", c)
	}
}

// AutoCodecProfile selects the throughput-vs-density tradeoff used by
// EncodeAutoBlock.
type AutoCodecProfile uint8

const (
	// AutoCodecBalanced is the default profile (balanced speed and density).
	AutoCodecBalanced AutoCodecProfile = 0
	// AutoCodecSpeed prioritizes throughput and skips ZSTD when MinLZ already
	// achieves strong compression.
	AutoCodecSpeed AutoCodecProfile = 1
	// AutoCodecDensity prioritizes compressed size using ZSTD
	// SpeedBetterCompression and lower ZSTD extra-savings thresholds.
	AutoCodecDensity AutoCodecProfile = 2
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

const (
	// DefaultAutoCodecMinCompressBytes is the minimum raw payload length
	// eligible for compression; smaller payloads stay AutoBlockCodecRaw.
	DefaultAutoCodecMinCompressBytes = typedcolumn.DefaultAutoCodecMinCompressBytes
	// DefaultAutoCodecMinSavingsRatio requires a compressed payload to shrink
	// the raw block by at least 5% before replacing Raw.
	DefaultAutoCodecMinSavingsRatio = typedcolumn.DefaultAutoCodecMinSavingsRatio
	// DefaultAutoCodecBalancedZSTDExtraSavingsRatio is the default ZSTD
	// extra-savings threshold over MinLZ for AutoCodecBalanced.
	DefaultAutoCodecBalancedZSTDExtraSavingsRatio = typedcolumn.DefaultAutoCodecBalancedZSTDExtraSavingsRatio
	// DefaultAutoCodecSpeedZSTDExtraSavingsRatio is the default ZSTD
	// extra-savings threshold over MinLZ for AutoCodecSpeed.
	DefaultAutoCodecSpeedZSTDExtraSavingsRatio = typedcolumn.DefaultAutoCodecSpeedZSTDExtraSavingsRatio
	// DefaultAutoCodecDensityZSTDExtraSavingsRatio is the default ZSTD
	// extra-savings threshold over MinLZ for AutoCodecDensity.
	DefaultAutoCodecDensityZSTDExtraSavingsRatio = typedcolumn.DefaultAutoCodecDensityZSTDExtraSavingsRatio
	// DefaultAutoCodecMaxDecodeBytes is the default fail-closed raw length cap
	// enforced by DecodeAutoBlock (64 MiB).
	DefaultAutoCodecMaxDecodeBytes = typedcolumn.DefaultAutoCodecMaxDecodeBytes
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

func toInternalAutoCodecProfile(profile AutoCodecProfile) (typedcolumn.AutoCodecProfile, error) {
	switch profile {
	case AutoCodecBalanced:
		return typedcolumn.AutoCodecBalanced, nil
	case AutoCodecSpeed:
		return typedcolumn.AutoCodecSpeed, nil
	case AutoCodecDensity:
		return typedcolumn.AutoCodecDensity, nil
	default:
		return 0, fmt.Errorf("collections: unsupported autocodec profile %d", profile)
	}
}

func toInternalAutoBlockCodec(codec AutoBlockCodec) (typedcolumn.Compression, error) {
	switch codec {
	case AutoBlockCodecRaw:
		return typedcolumn.CompressionNone, nil
	case AutoBlockCodecMinLZ:
		return typedcolumn.CompressionMinLZ, nil
	case AutoBlockCodecZSTD:
		return typedcolumn.CompressionZSTD, nil
	default:
		return 0, fmt.Errorf("collections: unsupported auto block codec %d", codec)
	}
}

func fromInternalAutoBlockCodec(codec typedcolumn.Compression) (AutoBlockCodec, error) {
	switch codec {
	case typedcolumn.CompressionNone:
		return AutoBlockCodecRaw, nil
	case typedcolumn.CompressionMinLZ:
		return AutoBlockCodecMinLZ, nil
	case typedcolumn.CompressionZSTD:
		return AutoBlockCodecZSTD, nil
	default:
		return 0, fmt.Errorf("collections: unexpected internal autocodec compression %s", codec)
	}
}

// EncodeAutoBlock selects Raw, MinLZ, or ZSTD for raw using opts and writes the
// encoded payload into dst (reusing dst's backing array when sufficient and
// non-overlapping; if dst overlaps raw, a fresh output buffer is allocated).
func EncodeAutoBlock(dst, raw []byte, opts AutoCodecOptions) (AutoBlockCodec, []byte, error) {
	profile, err := toInternalAutoCodecProfile(opts.Profile)
	if err != nil {
		return AutoBlockCodecRaw, nil, err
	}
	internalCodec, out, err := typedcolumn.EncodeAutoBlock(dst, raw, typedcolumn.AutoCodecOptions{
		Profile:               profile,
		MinCompressBytes:      opts.MinCompressBytes,
		MinSavingsRatio:       opts.MinSavingsRatio,
		ZSTDExtraSavingsRatio: opts.ZSTDExtraSavingsRatio,
		MaxDecodeBytes:        opts.MaxDecodeBytes,
	})
	if err != nil {
		return AutoBlockCodecRaw, nil, err
	}
	pubCodec, err := fromInternalAutoBlockCodec(internalCodec)
	if err != nil {
		return AutoBlockCodecRaw, nil, err
	}
	return pubCodec, out, nil
}

// DecodeAutoBlock decodes a payload produced by EncodeAutoBlock into dst
// (reusing dst's backing array when sufficient and non-overlapping; if dst
// overlaps payload, a fresh output buffer is allocated), failing closed on
// unsupported codecs, negative or oversized rawLen (> maxDecodeBytes), corrupt
// payloads, and decoded length mismatches. When maxDecodeBytes == 0,
// DefaultAutoCodecMaxDecodeBytes (64 MiB) is used.
func DecodeAutoBlock(dst []byte, codec AutoBlockCodec, rawLen int, payload []byte, maxDecodeBytes int) ([]byte, error) {
	internalCodec, err := toInternalAutoBlockCodec(codec)
	if err != nil {
		return nil, err
	}
	return typedcolumn.DecodeAutoBlock(dst, internalCodec, rawLen, payload, maxDecodeBytes)
}
