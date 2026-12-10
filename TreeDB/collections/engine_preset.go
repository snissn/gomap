package collections

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// CollectionEngine declares the first-class storage and query engine preset of
// a collection.
type CollectionEngine string

const (
	// EngineDefault leaves the engine unspecified in persisted metadata for
	// backward compatibility with legacy collections.
	EngineDefault CollectionEngine = ""
	// EngineDocument is a row-primary document collection (defaulting to
	// template-v1 binary row encoding when document_format is omitted).
	EngineDocument CollectionEngine = "document"
	// EngineRow is a row-primary structured/OLTP collection (defaulting to
	// template-v1 binary row encoding when document_format is omitted).
	EngineRow CollectionEngine = "row"
	// EngineColumn is a column-shredded analytical collection backed by typed
	// column parts with non-column or omitted retained payloads.
	EngineColumn CollectionEngine = "column"
	// EngineHybrid is a row-primary HTAP collection with projected typed column
	// sidecars and full retained primary documents.
	EngineHybrid CollectionEngine = "hybrid"
	// EngineVector is a vector-oriented collection supporting either row-primary
	// (with optional column sidecars) or column-shredded primary storage.
	EngineVector CollectionEngine = "vector"
)

// EnginePresetConfig carries optional format and typed-column parameters for
// constructing validated CollectionOptions for a CollectionEngine preset.
type EnginePresetConfig struct {
	DocumentFormat      DocumentFormat
	RowSchema           *RowSchema
	Columns             []ColumnStoreColumn
	SortKey             []ColumnSortKey
	AggregateMetadata   []ColumnAggregateMetadata
	RetainedPayload     ColumnRetainedPayloadPolicy
	ProfileSupport      ColumnStoreProfileSupport
	OmitPrimaryKeyIndex bool
}

// ParseCollectionEngine parses and normalizes an explicit collection engine
// name. It trims whitespace, matches case-insensitively against the five
// supported collection engines (document, row, column, hybrid, vector), and
// fails closed on empty, "kv", or unknown values.
func ParseCollectionEngine(raw string) (CollectionEngine, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case string(EngineDocument):
		return EngineDocument, nil
	case string(EngineRow):
		return EngineRow, nil
	case string(EngineColumn):
		return EngineColumn, nil
	case string(EngineHybrid):
		return EngineHybrid, nil
	case string(EngineVector):
		return EngineVector, nil
	case "":
		return EngineDefault, errors.New("collections: collection engine must not be empty (expected one of: document, row, column, hybrid, vector)")
	case "kv":
		return EngineDefault, errors.New("collections: \"kv\" is not a collection engine (use raw TreeDB KV or one of: document, row, column, hybrid, vector)")
	default:
		return EngineDefault, fmt.Errorf("collections: unsupported collection engine %q (expected one of: document, row, column, hybrid, vector)", raw)
	}
}

func normalizeCollectionEngine(raw CollectionEngine) (CollectionEngine, error) {
	if raw == EngineDefault {
		return EngineDefault, nil
	}
	return ParseCollectionEngine(string(raw))
}

func engineDefaultsDocumentFormatToTemplateV1(engine CollectionEngine) bool {
	switch engine {
	case EngineDocument, EngineRow, EngineHybrid:
		return true
	default:
		return false
	}
}

func normalizeDocumentFormatForEngine(engine CollectionEngine, format DocumentFormat) (DocumentFormat, error) {
	if strings.TrimSpace(string(format)) == "" && engineDefaultsDocumentFormatToTemplateV1(engine) {
		return DocumentFormatTemplateV1, nil
	}
	return normalizeDocumentFormat(format)
}

func canonicalCollectionOptionDocumentFormatForEngine(engine CollectionEngine, format DocumentFormat) DocumentFormat {
	normalized, err := normalizeDocumentFormatForEngine(engine, format)
	if err != nil {
		return DocumentFormatDefault
	}
	if normalized == DocumentFormatJSON && !engineDefaultsDocumentFormatToTemplateV1(engine) {
		return DocumentFormatDefault
	}
	return normalized
}

func presetDocumentFormatDefaultTemplateV1(format DocumentFormat) (DocumentFormat, error) {
	if strings.TrimSpace(string(format)) == "" {
		return DocumentFormatTemplateV1, nil
	}
	return normalizeDocumentFormat(format)
}

func presetDocumentFormatDefaultJSON(format DocumentFormat) (DocumentFormat, error) {
	if strings.TrimSpace(string(format)) == "" {
		return DocumentFormatDefault, nil
	}
	normalized, err := normalizeDocumentFormat(format)
	if err != nil {
		return DocumentFormatDefault, err
	}
	if normalized == DocumentFormatJSON {
		return DocumentFormatDefault, nil
	}
	return normalized, nil
}

func presetConfigHasColumnFields(cfg EnginePresetConfig) bool {
	return cfg.Columns != nil ||
		len(cfg.SortKey) > 0 ||
		len(cfg.AggregateMetadata) > 0 ||
		cfg.RetainedPayload != "" ||
		cfg.ProfileSupport != "" ||
		cfg.OmitPrimaryKeyIndex
}

// NewDocumentCollectionOptions returns validated CollectionOptions for a
// row-primary document collection. An empty format defaults to
// DocumentFormatTemplateV1.
func NewDocumentCollectionOptions(format DocumentFormat) (CollectionOptions, error) {
	docFormat, err := presetDocumentFormatDefaultTemplateV1(format)
	if err != nil {
		return CollectionOptions{}, err
	}
	return CollectionOptions{
		Engine:         EngineDocument,
		DocumentFormat: docFormat,
		PrimaryLayout:  PrimaryLayoutRow,
	}, nil
}

// NewRowCollectionOptions returns validated CollectionOptions for a
// row-primary OLTP collection. An empty format defaults to
// DocumentFormatTemplateV1.
func NewRowCollectionOptions(format DocumentFormat) (CollectionOptions, error) {
	return NewRowCollectionOptionsWithSchema(format, nil)
}

// NewRowCollectionOptionsWithSchema returns validated CollectionOptions for a
// row-primary OLTP collection with an optional strict RowSchema.
func NewRowCollectionOptionsWithSchema(format DocumentFormat, schema *RowSchema) (CollectionOptions, error) {
	docFormat, err := presetDocumentFormatDefaultTemplateV1(format)
	if err != nil {
		return CollectionOptions{}, err
	}
	if schema != nil {
		if err := ValidateRowSchema(schema); err != nil {
			return CollectionOptions{}, err
		}
		if docFormat != DocumentFormatTemplateV1 {
			return CollectionOptions{}, fmt.Errorf("collections: row_schema requires document_format %q, got %q", DocumentFormatTemplateV1, docFormat)
		}
	}
	return CollectionOptions{
		Engine:         EngineRow,
		DocumentFormat: docFormat,
		PrimaryLayout:  PrimaryLayoutRow,
		RowSchema:      copyRowSchema(schema),
	}, nil
}

// NewColumnCollectionOptions returns validated CollectionOptions for a
// column-shredded analytical collection. It requires non-empty cfg.Columns,
// defaults RetainedPayload to ColumnRetainedPayloadNonColumn when empty, and
// rejects ColumnRetainedPayloadFull.
func NewColumnCollectionOptions(cfg EnginePresetConfig) (CollectionOptions, error) {
	if cfg.RowSchema != nil {
		return CollectionOptions{}, errors.New("collections: column engine does not support row_schema")
	}
	if len(cfg.Columns) == 0 {
		return CollectionOptions{}, errors.New("collections: column engine requires at least one declared column")
	}
	docFormat, err := presetDocumentFormatDefaultJSON(cfg.DocumentFormat)
	if err != nil {
		return CollectionOptions{}, err
	}
	retained := cfg.RetainedPayload
	if retained == "" {
		retained = ColumnRetainedPayloadNonColumn
	}
	if retained == ColumnRetainedPayloadFull {
		return CollectionOptions{}, errors.New("collections: column engine rejects retained_payload \"full\" (use hybrid engine for row-primary with column sidecars)")
	}
	if retained != ColumnRetainedPayloadNonColumn && retained != ColumnRetainedPayloadNone {
		return CollectionOptions{}, fmt.Errorf("collections: column engine unsupported retained_payload %q", retained)
	}
	colCfg := &ColumnStoreConfig{
		Enabled:             true,
		OmitPrimaryKeyIndex: cfg.OmitPrimaryKeyIndex,
		Columns:             slices.Clone(cfg.Columns),
		SortKey:             slices.Clone(cfg.SortKey),
		AggregateMetadata:   cloneColumnAggregateMetadata(cfg.AggregateMetadata),
		RetainedPayload:     retained,
		ProfileSupport:      cfg.ProfileSupport,
	}
	if cfg.OmitPrimaryKeyIndex && retained == ColumnRetainedPayloadNonColumn {
		colCfg.RetainedPayloadEncoding = ColumnRetainedPayloadEncodingSemanticStreamV1
	}
	opts := CollectionOptions{
		Engine:         EngineColumn,
		DocumentFormat: docFormat,
		PrimaryLayout:  PrimaryLayoutColumnShredded,
		ColumnStore:    colCfg,
	}
	if _, err := normalizeCollectionMetaSyntax(CollectionMeta{Name: "_preset", Options: copyCollectionOptions(opts)}); err != nil {
		return CollectionOptions{}, err
	}
	return opts, nil
}

// NewHybridCollectionOptions returns validated CollectionOptions for a
// row-primary HTAP collection with projected typed column sidecars. It requires
// non-empty cfg.Columns and defaults DocumentFormat to DocumentFormatTemplateV1
// when empty.
func NewHybridCollectionOptions(cfg EnginePresetConfig) (CollectionOptions, error) {
	if len(cfg.Columns) == 0 {
		return CollectionOptions{}, errors.New("collections: hybrid engine requires at least one declared column")
	}
	if cfg.RetainedPayload != "" && cfg.RetainedPayload != ColumnRetainedPayloadFull {
		return CollectionOptions{}, fmt.Errorf("collections: hybrid engine requires full retained_payload, got %q", cfg.RetainedPayload)
	}
	if cfg.OmitPrimaryKeyIndex {
		return CollectionOptions{}, errors.New("collections: hybrid engine does not support omit_primary_key_index (use column engine)")
	}
	docFormat, err := presetDocumentFormatDefaultTemplateV1(cfg.DocumentFormat)
	if err != nil {
		return CollectionOptions{}, err
	}
	opts := CollectionOptions{
		Engine:         EngineHybrid,
		DocumentFormat: docFormat,
		PrimaryLayout:  PrimaryLayoutRow,
		RowSchema:      copyRowSchema(cfg.RowSchema),
		ColumnSidecars: &ProjectedColumnSidecarsConfig{
			Columns:           slices.Clone(cfg.Columns),
			SortKey:           slices.Clone(cfg.SortKey),
			AggregateMetadata: cloneColumnAggregateMetadata(cfg.AggregateMetadata),
			ProfileSupport:    cfg.ProfileSupport,
		},
	}
	if _, err := normalizeCollectionMetaSyntax(CollectionMeta{Name: "_preset", Options: copyCollectionOptions(opts)}); err != nil {
		return CollectionOptions{}, err
	}
	return opts, nil
}

// NewVectorCollectionOptions returns validated CollectionOptions for a
// vector-oriented collection. With no declared columns it configures a
// row-primary collection; with declared columns and empty or full
// RetainedPayload it configures row-primary + ColumnSidecars; with declared
// columns and a non-full RetainedPayload it configures column-shredded storage.
func NewVectorCollectionOptions(cfg EnginePresetConfig) (CollectionOptions, error) {
	if cfg.RowSchema != nil {
		return CollectionOptions{}, errors.New("collections: vector engine does not support row_schema")
	}
	docFormat, err := presetDocumentFormatDefaultJSON(cfg.DocumentFormat)
	if err != nil {
		return CollectionOptions{}, err
	}
	if len(cfg.Columns) == 0 {
		if presetConfigHasColumnFields(cfg) {
			return CollectionOptions{}, errors.New("collections: vector engine column options require at least one declared column")
		}
		return CollectionOptions{
			Engine:         EngineVector,
			DocumentFormat: docFormat,
			PrimaryLayout:  PrimaryLayoutRow,
		}, nil
	}
	if cfg.OmitPrimaryKeyIndex {
		return CollectionOptions{}, errors.New("collections: vector engine does not support omit_primary_key_index")
	}
	var opts CollectionOptions
	if cfg.RetainedPayload != "" && cfg.RetainedPayload != ColumnRetainedPayloadFull {
		if cfg.RetainedPayload != ColumnRetainedPayloadNonColumn && cfg.RetainedPayload != ColumnRetainedPayloadNone {
			return CollectionOptions{}, fmt.Errorf("collections: vector engine unsupported retained_payload %q", cfg.RetainedPayload)
		}
		opts = CollectionOptions{
			Engine:         EngineVector,
			DocumentFormat: docFormat,
			PrimaryLayout:  PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled:           true,
				Columns:           slices.Clone(cfg.Columns),
				SortKey:           slices.Clone(cfg.SortKey),
				AggregateMetadata: cloneColumnAggregateMetadata(cfg.AggregateMetadata),
				RetainedPayload:   cfg.RetainedPayload,
				ProfileSupport:    cfg.ProfileSupport,
			},
		}
	} else {
		opts = CollectionOptions{
			Engine:         EngineVector,
			DocumentFormat: docFormat,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns:           slices.Clone(cfg.Columns),
				SortKey:           slices.Clone(cfg.SortKey),
				AggregateMetadata: cloneColumnAggregateMetadata(cfg.AggregateMetadata),
				ProfileSupport:    cfg.ProfileSupport,
			},
		}
	}
	if _, err := normalizeCollectionMetaSyntax(CollectionMeta{Name: "_preset", Options: copyCollectionOptions(opts)}); err != nil {
		return CollectionOptions{}, err
	}
	return opts, nil
}

// CollectionOptionsForEngine validates engine and dispatches to the
// corresponding engine preset constructor. It rejects EngineDefault ("") and
// unknown engines.
func CollectionOptionsForEngine(engine CollectionEngine, cfg EnginePresetConfig) (CollectionOptions, error) {
	parsed, err := ParseCollectionEngine(string(engine))
	if err != nil {
		return CollectionOptions{}, err
	}
	switch parsed {
	case EngineDocument:
		if cfg.RowSchema != nil {
			return CollectionOptions{}, errors.New("collections: document engine does not support row_schema (use row or hybrid)")
		}
		if presetConfigHasColumnFields(cfg) {
			return CollectionOptions{}, errors.New("collections: document engine does not accept column preset fields (use column, hybrid, or vector)")
		}
		return NewDocumentCollectionOptions(cfg.DocumentFormat)
	case EngineRow:
		if presetConfigHasColumnFields(cfg) {
			return CollectionOptions{}, errors.New("collections: row engine does not accept column preset fields (use column, hybrid, or vector)")
		}
		return NewRowCollectionOptionsWithSchema(cfg.DocumentFormat, cfg.RowSchema)
	case EngineColumn:
		return NewColumnCollectionOptions(cfg)
	case EngineHybrid:
		return NewHybridCollectionOptions(cfg)
	case EngineVector:
		return NewVectorCollectionOptions(cfg)
	default:
		return CollectionOptions{}, fmt.Errorf("collections: unsupported collection engine %q", engine)
	}
}

// InferCollectionEngine returns the effective CollectionEngine for meta using
// deterministic precedence:
//  1. Explicit meta.Options.Engine (normalized lowercase) when non-empty.
//  2. PrimaryLayoutColumnShredded: EngineVector if len(meta.VectorIndexes) > 0, else EngineColumn.
//  3. HasColumnSidecars: EngineHybrid.
//  4. len(meta.VectorIndexes) > 0: EngineVector.
//  5. Otherwise: EngineDocument.
func InferCollectionEngine(meta CollectionMeta) CollectionEngine {
	return inferCollectionEngine(meta, storageLayoutSummaryBase(meta))
}

func inferCollectionEngine(meta CollectionMeta, summary StorageLayoutSummary) CollectionEngine {
	if raw := strings.ToLower(strings.TrimSpace(string(meta.Options.Engine))); raw != "" {
		return CollectionEngine(raw)
	}
	if summary.PrimaryLayout == PrimaryLayoutColumnShredded {
		if len(meta.VectorIndexes) > 0 {
			return EngineVector
		}
		return EngineColumn
	}
	if summary.HasColumnSidecars {
		return EngineHybrid
	}
	if len(meta.VectorIndexes) > 0 {
		return EngineVector
	}
	return EngineDocument
}
