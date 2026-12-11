package collections

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

const (
	typedColumnBenchmarkCompressionEnv           = "TREEDB_COLUMN_STORE_TYPED_COMPRESSION"
	typedColumnBenchmarkSectionCompressionEnv    = "TREEDB_COLUMN_STORE_TYPED_SECTION_COMPRESSION"
	typedColumnBenchmarkLocatorCompressionEnv    = "TREEDB_COLUMN_STORE_TYPED_LOCATOR_COMPRESSION"
	typedColumnBenchmarkDictionaryCompressionEnv = "TREEDB_COLUMN_STORE_TYPED_DICTIONARY_COMPRESSION"
	typedColumnBenchmarkPruningCompressionEnv    = "TREEDB_COLUMN_STORE_TYPED_PRUNING_COMPRESSION"
	typedColumnBenchmarkInt64EncodingEnv         = "TREEDB_COLUMN_STORE_TYPED_INT64_ENCODING"
	typedColumnBenchmarkRowsPerGranuleEnv        = "TREEDB_COLUMN_STORE_TYPED_ROWS_PER_GRANULE"
	typedColumnBenchmarkAdaptiveEnabledEnv       = "TREEDB_COLUMN_STORE_TYPED_ADAPTIVE_ENABLED"
	typedColumnBenchmarkAdaptiveTargetBytesEnv   = "TREEDB_COLUMN_STORE_TYPED_ADAPTIVE_TARGET_BYTES"
	typedColumnBenchmarkAdaptiveMinRowsEnv       = "TREEDB_COLUMN_STORE_TYPED_ADAPTIVE_MIN_ROWS"
	typedColumnBenchmarkAdaptiveMaxRowsEnv       = "TREEDB_COLUMN_STORE_TYPED_ADAPTIVE_MAX_ROWS"
)

func typedColumnPublicationAdapterOptionsFromConfig(cfg ColumnStoreConfig, partID uint64, fields []TypedStorageField, sortKey []ColumnSortKey) (typedColumnAdapterOptions, error) {
	return typedColumnPublicationAdapterOptionsFromConfigWithCompactionZSTD(cfg, partID, fields, sortKey, false)
}

func typedColumnPublicationAdapterOptionsFromConfigWithCompactionZSTD(cfg ColumnStoreConfig, partID uint64, fields []TypedStorageField, sortKey []ColumnSortKey, allowCompactionZSTD bool) (typedColumnAdapterOptions, error) {
	opts := typedColumnAdapterOptions{
		Collection:    "",
		Namespace:     cfg.AssetManager.Namespace,
		SchemaVersion: uint32(cfg.SchemaHash),
		PartID:        partID,
		Fields:        fields,
		SortKey:       sortKey,
	}
	if err := applyTypedColumnProductionCompressionPolicy(cfg, allowCompactionZSTD, &opts); err != nil {
		return typedColumnAdapterOptions{}, err
	}
	if err := applyTypedColumnBenchmarkPolicyFromEnv(cfg, &opts); err != nil {
		return typedColumnAdapterOptions{}, err
	}
	return opts, nil
}

func applyTypedColumnProductionCompressionPolicy(cfg ColumnStoreConfig, allowCompactionZSTD bool, opts *typedColumnAdapterOptions) error {
	if opts == nil {
		return nil
	}
	var autoProfile typedcolumn.AutoCodecProfile
	autoProfileResolved := false
	resolveAutoProfile := func() (typedcolumn.AutoCodecProfile, error) {
		if autoProfileResolved {
			return autoProfile, nil
		}
		parsed, err := typedcolumn.ParseAutoCodecProfile(cfg.AutoCodecProfile)
		if err != nil {
			return 0, fmt.Errorf("%w: invalid auto_codec_profile %q: %v", errTypedColumnProductionLayoutUnsupported, cfg.AutoCodecProfile, err)
		}
		if cfg.CompressionPolicy == TypedColumnTieredAutoCodec {
			// L0 ingest under TypedColumnTieredAutoCodec uses AutoCodecSpeed
			// (MinLZ-first). L1 compaction clears CompressionPolicy on its prep
			// config so it resolves cfg.AutoCodecProfile (default Balanced).
			autoProfile = typedcolumn.AutoCodecSpeed
		} else {
			autoProfile = parsed
		}
		autoProfileResolved = true
		return autoProfile, nil
	}

	if allowCompactionZSTD {
		opts.DefaultCompression = typedcolumn.CompressionZSTD
		opts.DefaultCompressionSet = true
		opts.DefaultCompressionOnlySupported = true
		opts.AutoCodec = false
		opts.AutoCodecOptions = typedcolumn.AutoCodecOptions{}
	} else {
		canonicalComp, err := canonicalColumnStoreTypedColumnCompression("typed_column_compression", cfg.TypedColumnCompression)
		if err != nil {
			return err
		}
		if canonicalComp == ColumnStoreTypedColumnCompressionAuto {
			profile, err := resolveAutoProfile()
			if err != nil {
				return err
			}
			opts.DefaultCompression = typedcolumn.CompressionNone
			opts.DefaultCompressionSet = false
			opts.DefaultCompressionOnlySupported = true
			opts.AutoCodec = true
			opts.AutoCodecOptions = typedcolumn.AutoCodecOptions{Profile: profile}
		} else {
			compression, err := parseColumnStoreTypedColumnCompression("typed_column_compression", canonicalComp)
			if err != nil {
				return err
			}
			opts.DefaultCompression = compression
			opts.DefaultCompressionSet = true
			opts.DefaultCompressionOnlySupported = true
			opts.AutoCodec = false
			opts.AutoCodecOptions = typedcolumn.AutoCodecOptions{}
		}
	}

	canonicalSection, err := canonicalColumnStoreTypedColumnCompression("typed_column_section_compression", cfg.TypedColumnSectionCompression)
	if err != nil {
		return err
	}
	if allowCompactionZSTD {
		if canonicalSection == ColumnStoreTypedColumnCompressionNone {
			opts.SectionCompression = typedcolumn.CompressionNone
		} else {
			opts.SectionCompression = typedcolumn.CompressionZSTD
		}
		opts.SectionCompressionSet = true
		opts.SectionAutoCodec = false
		opts.SectionAutoCodecOptions = typedcolumn.AutoCodecOptions{}
	} else if canonicalSection == ColumnStoreTypedColumnCompressionAuto {
		profile, err := resolveAutoProfile()
		if err != nil {
			return err
		}
		opts.SectionCompression = typedcolumn.CompressionNone
		opts.SectionCompressionSet = false
		opts.SectionAutoCodec = true
		opts.SectionAutoCodecOptions = typedcolumn.AutoCodecOptions{Profile: profile}
	} else {
		sectionCompression, err := parseColumnStoreTypedColumnCompression("typed_column_section_compression", canonicalSection)
		if err != nil {
			return err
		}
		opts.SectionCompression = sectionCompression
		opts.SectionCompressionSet = true
		opts.SectionAutoCodec = false
		opts.SectionAutoCodecOptions = typedcolumn.AutoCodecOptions{}
	}
	return nil
}

func applyTypedColumnBenchmarkPolicyFromEnv(cfg ColumnStoreConfig, opts *typedColumnAdapterOptions) error {
	if opts == nil {
		return nil
	}
	active := false
	if raw, ok := os.LookupEnv(typedColumnBenchmarkCompressionEnv); ok {
		compression, set, err := parseTypedColumnBenchmarkCompression(raw)
		if err != nil {
			return err
		}
		if set {
			opts.DefaultCompression = compression
			opts.DefaultCompressionSet = true
			opts.DefaultCompressionOnlySupported = false
			opts.AutoCodec = false
			opts.AutoCodecOptions = typedcolumn.AutoCodecOptions{}
			opts.SectionCompression = compression
			opts.SectionCompressionSet = true
			opts.SectionAutoCodec = false
			opts.SectionAutoCodecOptions = typedcolumn.AutoCodecOptions{}
			active = true
		}
	}
	if raw, ok := os.LookupEnv(typedColumnBenchmarkSectionCompressionEnv); ok {
		compression, set, err := parseTypedColumnBenchmarkCompression(raw)
		if err != nil {
			return err
		}
		if set {
			opts.SectionCompression = compression
			opts.SectionCompressionSet = true
			opts.SectionAutoCodec = false
			opts.SectionAutoCodecOptions = typedcolumn.AutoCodecOptions{}
			active = true
		}
	}
	if raw, ok := os.LookupEnv(typedColumnBenchmarkLocatorCompressionEnv); ok {
		compression, set, err := parseTypedColumnBenchmarkCompression(raw)
		if err != nil {
			return err
		}
		if set {
			opts.LocatorSectionCompression = compression
			opts.LocatorSectionCompressionSet = true
			active = true
		}
	}
	if raw, ok := os.LookupEnv(typedColumnBenchmarkDictionaryCompressionEnv); ok {
		compression, set, err := parseTypedColumnBenchmarkCompression(raw)
		if err != nil {
			return err
		}
		if set {
			opts.DictionarySectionCompression = compression
			opts.DictionarySectionCompressionSet = true
			active = true
		}
	}
	if raw, ok := os.LookupEnv(typedColumnBenchmarkPruningCompressionEnv); ok {
		compression, set, err := parseTypedColumnBenchmarkCompression(raw)
		if err != nil {
			return err
		}
		if set {
			opts.PruningSectionCompression = compression
			opts.PruningSectionCompressionSet = true
			active = true
		}
	}
	if raw, ok := os.LookupEnv(typedColumnBenchmarkInt64EncodingEnv); ok {
		encoding, set, err := parseTypedColumnBenchmarkInt64Encoding(raw)
		if err != nil {
			return err
		}
		if set {
			opts.Int64Encoding = encoding
			opts.Int64EncodingSet = true
			active = true
		}
	}
	if raw, ok := os.LookupEnv(typedColumnBenchmarkRowsPerGranuleEnv); ok && strings.TrimSpace(raw) != "" {
		rows, err := parsePositiveTypedColumnBenchmarkInt(typedColumnBenchmarkRowsPerGranuleEnv, raw)
		if err != nil {
			return err
		}
		opts.RowsPerGranule = rows
		active = true
	}
	adaptive, adaptiveSet, err := parseTypedColumnBenchmarkAdaptiveSizingFromEnv()
	if err != nil {
		return err
	}
	if adaptiveSet {
		opts.AdaptiveMarkSizing = adaptive
		active = true
	}
	if active && cfg.ProfileSupport != ColumnStoreProfileBenchmarkRelaxed {
		return fmt.Errorf("collections: typed-column benchmark codec/granule policy requires column_store profile_support=%q (got %q); policy is controlled by internal benchmark env vars, not public config", ColumnStoreProfileBenchmarkRelaxed, cfg.ProfileSupport)
	}
	return nil
}

func canonicalColumnStoreTypedColumnCompression(name string, raw ColumnStoreTypedColumnCompression) (ColumnStoreTypedColumnCompression, error) {
	switch strings.ToLower(strings.TrimSpace(string(raw))) {
	case "", "default":
		return ColumnStoreTypedColumnCompressionLZ4, nil
	case "none", "off", "compression_off":
		return ColumnStoreTypedColumnCompressionNone, nil
	case "snappy":
		return ColumnStoreTypedColumnCompressionSnappy, nil
	case "lz4":
		return ColumnStoreTypedColumnCompressionLZ4, nil
	case "minlz":
		return TypedColumnCompressionMinLZ, nil
	case "auto":
		return ColumnStoreTypedColumnCompressionAuto, nil
	case "zstd":
		if name == "typed_column_section_compression" {
			return ColumnStoreTypedColumnCompressionZSTD, nil
		}
		return "", fmt.Errorf("%w: unsupported %s zstd (zstd is currently benchmark-relaxed/internal only)", errTypedColumnProductionLayoutUnsupported, name)
	case "zstd_dict", "zstd-dict":
		return "", fmt.Errorf("%w: unsupported %s zstd_dict (production zstd dictionary encode/decode is deferred)", errTypedColumnProductionLayoutUnsupported, name)
	default:
		return "", fmt.Errorf("%w: unknown %s %q", errTypedColumnProductionLayoutUnsupported, name, raw)
	}
}

func isDefaultColumnStoreTypedColumnCompression(raw ColumnStoreTypedColumnCompression) bool {
	switch strings.ToLower(strings.TrimSpace(string(raw))) {
	case "", "default":
		return true
	default:
		return false
	}
}

func canonicalColumnStoreAutoCodecProfile(raw string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return "", nil
	}
	profile, err := typedcolumn.ParseAutoCodecProfile(raw)
	if err != nil {
		return "", fmt.Errorf("collections: invalid auto_codec_profile %q: %w", raw, err)
	}
	return profile.String(), nil
}

func parseColumnStoreTypedColumnCompression(name string, raw ColumnStoreTypedColumnCompression) (typedcolumn.Compression, error) {
	canonical, err := canonicalColumnStoreTypedColumnCompression(name, raw)
	if err != nil {
		return 0, err
	}
	switch canonical {
	case ColumnStoreTypedColumnCompressionNone:
		return typedcolumn.CompressionNone, nil
	case ColumnStoreTypedColumnCompressionSnappy:
		return typedcolumn.CompressionSnappy, nil
	case ColumnStoreTypedColumnCompressionLZ4:
		return typedcolumn.CompressionLZ4, nil
	case ColumnStoreTypedColumnCompressionZSTD:
		return typedcolumn.CompressionZSTD, nil
	case TypedColumnCompressionMinLZ:
		return typedcolumn.CompressionMinLZ, nil
	default:
		return 0, fmt.Errorf("%w: unknown %s %q", errTypedColumnProductionLayoutUnsupported, name, raw)
	}
}

func parseTypedColumnBenchmarkCompression(raw string) (typedcolumn.Compression, bool, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "default":
		return typedcolumn.CompressionNone, false, nil
	case "none", "off", "compression_off":
		return typedcolumn.CompressionNone, true, nil
	case "snappy":
		return typedcolumn.CompressionSnappy, true, nil
	case "lz4":
		return typedcolumn.CompressionLZ4, true, nil
	case "zstd":
		return typedcolumn.CompressionZSTD, true, nil
	case "minlz":
		return typedcolumn.CompressionMinLZ, true, nil
	case "zstd_dict", "zstd-dict":
		return 0, false, fmt.Errorf("%w: unsupported compression zstd_dict (production zstd dictionary encode/decode is deferred)", errTypedColumnProductionLayoutUnsupported)
	default:
		return 0, false, fmt.Errorf("%w: unknown compression %q", errTypedColumnProductionLayoutUnsupported, raw)
	}
}

func parseTypedColumnBenchmarkInt64Encoding(raw string) (typedcolumn.Encoding, bool, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "default":
		return 0, false, nil
	case "raw", "raw_int64":
		return typedcolumn.EncodingRawInt64, true, nil
	case "delta", "delta_varint":
		return typedcolumn.EncodingDeltaVarint, true, nil
	case "double_delta", "double-delta", "double_delta_varint":
		return typedcolumn.EncodingDoubleDeltaVarint, true, nil
	default:
		return 0, false, fmt.Errorf("%w: unsupported int64 encoding override %q", errTypedColumnProductionLayoutUnsupported, raw)
	}
}

func parseTypedColumnBenchmarkAdaptiveSizingFromEnv() (typedcolumn.ColumnAdaptiveMarkSizing, bool, error) {
	cfg := typedcolumn.ColumnAdaptiveMarkSizing{}
	set := false
	if raw, ok := os.LookupEnv(typedColumnBenchmarkAdaptiveEnabledEnv); ok {
		enabled, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return cfg, false, fmt.Errorf("collections: invalid %s=%q: %w", typedColumnBenchmarkAdaptiveEnabledEnv, raw, err)
		}
		cfg.Enabled = enabled
		set = true
	}
	if raw, ok := os.LookupEnv(typedColumnBenchmarkAdaptiveTargetBytesEnv); ok && strings.TrimSpace(raw) != "" {
		value, err := parsePositiveTypedColumnBenchmarkInt(typedColumnBenchmarkAdaptiveTargetBytesEnv, raw)
		if err != nil {
			return cfg, false, err
		}
		cfg.TargetBytes = value
		cfg.Enabled = true
		set = true
	}
	if raw, ok := os.LookupEnv(typedColumnBenchmarkAdaptiveMinRowsEnv); ok && strings.TrimSpace(raw) != "" {
		value, err := parsePositiveTypedColumnBenchmarkInt(typedColumnBenchmarkAdaptiveMinRowsEnv, raw)
		if err != nil {
			return cfg, false, err
		}
		cfg.MinRows = value
		cfg.Enabled = true
		set = true
	}
	if raw, ok := os.LookupEnv(typedColumnBenchmarkAdaptiveMaxRowsEnv); ok && strings.TrimSpace(raw) != "" {
		value, err := parsePositiveTypedColumnBenchmarkInt(typedColumnBenchmarkAdaptiveMaxRowsEnv, raw)
		if err != nil {
			return cfg, false, err
		}
		cfg.MaxRows = value
		cfg.Enabled = true
		set = true
	}
	if !set || !cfg.Enabled {
		return cfg, set, nil
	}
	normalized, err := typedcolumn.NormalizeColumnAdaptiveMarkSizing(cfg, 0)
	if err != nil {
		return cfg, false, err
	}
	return normalized, true, nil
}

func parsePositiveTypedColumnBenchmarkInt(name, raw string) (int, error) {
	value, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil {
		return 0, fmt.Errorf("collections: invalid %s=%q: %w", name, raw, err)
	}
	if value <= 0 {
		return 0, fmt.Errorf("collections: invalid %s=%d: must be positive", name, value)
	}
	return value, nil
}
