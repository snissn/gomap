package collections

import (
	"fmt"
	"strings"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

// RowStoreCompressionMode selects a curated row-store value-log / outer-leaf
// compression configuration for TreeDB collections.
type RowStoreCompressionMode string

const (
	// RowStoreCompressionDefaultLZ4 keeps outer-leaf storage with default LZ4
	// block compression (no forced value pointers, no outer-leaf ZSTD opt-in).
	RowStoreCompressionDefaultLZ4 RowStoreCompressionMode = "default"
	// RowStoreCompressionOuterLeafZSTD stores rows inline in outer leaves
	// (leaf_vlog) compressed with ZSTD block compression.
	RowStoreCompressionOuterLeafZSTD RowStoreCompressionMode = "outer-zstd"
	// RowStoreCompressionOuterLeafDictZSTD stores rows inline in outer leaves
	// (leaf_vlog) compressed with ZSTD dictionary compression.
	RowStoreCompressionOuterLeafDictZSTD RowStoreCompressionMode = "outer-dict-zstd"
	// RowStoreCompressionMicroblockZSTD forces all row payloads into grouped
	// ZSTD-compressed value-log microblocks.
	RowStoreCompressionMicroblockZSTD RowStoreCompressionMode = "microblock-zstd"
	// RowStoreCompressionMicroblockDictZSTD forces all row payloads into grouped
	// dictionary-ZSTD-compressed value-log microblocks.
	RowStoreCompressionMicroblockDictZSTD RowStoreCompressionMode = "microblock-dict-zstd"
)

// ConfigureRowStoreStorage applies a curated row-store storage and compression
// preset to opts. Passing an empty mode defaults to RowStoreCompressionDefaultLZ4.
// When targetBlockBytes > 0, ValueLog.BlockTargetCompressedBytes is set to
// targetBlockBytes.
func ConfigureRowStoreStorage(opts *backenddb.Options, mode RowStoreCompressionMode, targetBlockBytes int) error {
	if opts == nil {
		return fmt.Errorf("collections: nil db options")
	}
	if targetBlockBytes < 0 {
		return fmt.Errorf("collections: invalid target block bytes %d", targetBlockBytes)
	}
	normalized := RowStoreCompressionMode(strings.ToLower(strings.TrimSpace(string(mode))))
	if normalized == "" {
		normalized = RowStoreCompressionDefaultLZ4
	}

	switch normalized {
	case RowStoreCompressionDefaultLZ4:
		opts.ValueLog.ForcePointers = false
		opts.ValueLog.PointerThreshold = 0
		opts.ValueLog.AllowOuterLeafZSTD = false
		opts.ValueLog.Compression = backenddb.ValueLogCompressionBlock
		opts.ValueLog.BlockCodec = backenddb.ValueLogBlockLZ4
		if targetBlockBytes > 0 {
			opts.ValueLog.BlockTargetCompressedBytes = targetBlockBytes
		}
	case RowStoreCompressionOuterLeafZSTD:
		opts.IndexOuterLeavesInValueLog = true
		opts.ValueLog.ForcePointers = false
		opts.ValueLog.PointerThreshold = 0
		opts.ValueLog.AllowOuterLeafZSTD = true
		opts.ValueLog.Compression = backenddb.ValueLogCompressionBlock
		opts.ValueLog.BlockCodec = backenddb.ValueLogBlockZSTD
		if targetBlockBytes > 0 {
			opts.ValueLog.BlockTargetCompressedBytes = targetBlockBytes
		}
	case RowStoreCompressionOuterLeafDictZSTD:
		opts.IndexOuterLeavesInValueLog = true
		opts.ValueLog.ForcePointers = false
		opts.ValueLog.PointerThreshold = 0
		opts.ValueLog.AllowOuterLeafZSTD = true
		opts.ValueLog.Compression = backenddb.ValueLogCompressionDict
		opts.ValueLog.BlockCodec = backenddb.ValueLogBlockZSTD
		if targetBlockBytes > 0 {
			opts.ValueLog.BlockTargetCompressedBytes = targetBlockBytes
		}
	case RowStoreCompressionMicroblockZSTD:
		opts.ValueLog.ForcePointers = true
		opts.ValueLog.PointerThreshold = 1
		opts.ValueLog.Compression = backenddb.ValueLogCompressionBlock
		opts.ValueLog.BlockCodec = backenddb.ValueLogBlockZSTD
		if targetBlockBytes > 0 {
			opts.ValueLog.BlockTargetCompressedBytes = targetBlockBytes
		}
	case RowStoreCompressionMicroblockDictZSTD:
		opts.ValueLog.ForcePointers = true
		opts.ValueLog.PointerThreshold = 1
		opts.ValueLog.Compression = backenddb.ValueLogCompressionDict
		opts.ValueLog.BlockCodec = backenddb.ValueLogBlockZSTD
		if targetBlockBytes > 0 {
			opts.ValueLog.BlockTargetCompressedBytes = targetBlockBytes
		}
	default:
		return fmt.Errorf("collections: unsupported row-store compression mode %q", mode)
	}
	return nil
}
