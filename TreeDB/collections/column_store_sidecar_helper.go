package collections

import (
	"slices"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

const prepRowDefaultValueLogTargetCompressedBytes = 32 << 10

// NewProjectedColumnSidecarConfig builds a canonical Hybrid HTAP
// ColumnStoreConfig that retains full JSON documents in the primary B+Tree
// (for single-seek Get(_id) and parallel row scans) while maintaining typed
// column parts and aggregate metadata sidecars for analytical queries.
func NewProjectedColumnSidecarConfig(
	columns []ColumnStoreColumn,
	sortKey []ColumnSortKey,
	aggregates []ColumnAggregateMetadata,
) *ColumnStoreConfig {
	return NewProjectedColumnSidecarConfigForFormat(DocumentFormatJSON, columns, sortKey, aggregates)
}

// NewProjectedColumnSidecarConfigForFormat builds a canonical row-primary
// projected column sidecar ColumnStoreConfig for the requested primary
// DocumentFormat (JSON, template-v1, or BSON).
func NewProjectedColumnSidecarConfigForFormat(
	format DocumentFormat,
	columns []ColumnStoreColumn,
	sortKey []ColumnSortKey,
	aggregates []ColumnAggregateMetadata,
) *ColumnStoreConfig {
	encoding, err := fullRetainedPayloadEncodingForDocumentFormat(format)
	if err != nil {
		encoding = ColumnRetainedPayloadEncodingJSON
	}
	return &ColumnStoreConfig{
		Enabled:                 true,
		Columns:                 slices.Clone(columns),
		SortKey:                 slices.Clone(sortKey),
		AggregateMetadata:       cloneColumnAggregateMetadata(aggregates),
		RetainedPayload:         ColumnRetainedPayloadFull,
		RetainedPayloadEncoding: encoding,
		Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
		AssetManager: &ColumnAssetManagerConfig{
			Kind: ColumnAssetManagerValueLogShaped,
		},
		Locator: &ColumnLocatorConfig{
			Strategy: ColumnLocatorStrategyRoot,
		},
	}
}

// ConfigureRowGroupValueLog configures ValueLogOptions for packed grouped
// value-log row micro-blocks with pointer-only B+Tree leaves.
func ConfigureRowGroupValueLog(vlog *backenddb.ValueLogOptions, targetCompressedBytes int) {
	if vlog == nil {
		return
	}
	if targetCompressedBytes <= 0 {
		targetCompressedBytes = prepRowDefaultValueLogTargetCompressedBytes
	}
	vlog.ForcePointers = true
	vlog.PointerThreshold = 1
	vlog.BlockTargetCompressedBytes = targetCompressedBytes
	if vlog.Compression == 0 {
		vlog.Compression = backenddb.ValueLogCompressionBlock
		vlog.BlockCodec = backenddb.ValueLogBlockLZ4
	} else if vlog.Compression == backenddb.ValueLogCompressionAuto && vlog.AutoPolicy == 0 {
		vlog.AutoPolicy = backenddb.ValueLogAutoSize
	}
}
