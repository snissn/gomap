package collections

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// PrimaryStorageLayout declares the primary row/column storage organization of
// a collection.
type PrimaryStorageLayout string

const (
	// PrimaryLayoutDefault leaves primary layout unspecified in persisted
	// metadata (equivalent to row-primary unless a shredded column store is
	// explicitly configured).
	PrimaryLayoutDefault PrimaryStorageLayout = ""
	// PrimaryLayoutRow stores full primary documents in the collection primary
	// B+Tree (optionally accompanied by projected column sidecars).
	PrimaryLayoutRow PrimaryStorageLayout = "row"
	// PrimaryLayoutColumnShredded stores declared columns primarily in column
	// parts with non-column or omitted retained payloads.
	PrimaryLayoutColumnShredded PrimaryStorageLayout = "column_shredded"
)

// ProjectedColumnSidecarsConfig declares projected typed column parts and
// aggregate metadata sidecars maintained alongside a row-primary collection.
type ProjectedColumnSidecarsConfig struct {
	Columns           []ColumnStoreColumn       `json:"columns,omitempty"`
	SortKey           []ColumnSortKey           `json:"sort_key,omitempty"`
	AggregateMetadata []ColumnAggregateMetadata `json:"aggregate_metadata,omitempty"`
	ProfileSupport    ColumnStoreProfileSupport `json:"profile_support,omitempty"`
}

func (c *ProjectedColumnSidecarsConfig) copy() *ProjectedColumnSidecarsConfig {
	if c == nil {
		return nil
	}
	return &ProjectedColumnSidecarsConfig{
		Columns:           slices.Clone(c.Columns),
		SortKey:           slices.Clone(c.SortKey),
		AggregateMetadata: cloneColumnAggregateMetadata(c.AggregateMetadata),
		ProfileSupport:    c.ProfileSupport,
	}
}

func projectedColumnSidecarsConfigEqual(a, b *ProjectedColumnSidecarsConfig) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.ProfileSupport != b.ProfileSupport ||
		len(a.Columns) != len(b.Columns) ||
		len(a.SortKey) != len(b.SortKey) ||
		len(a.AggregateMetadata) != len(b.AggregateMetadata) {
		return false
	}
	for i := range a.Columns {
		if a.Columns[i] != b.Columns[i] {
			return false
		}
	}
	for i := range a.SortKey {
		if a.SortKey[i] != b.SortKey[i] {
			return false
		}
	}
	for i := range a.AggregateMetadata {
		if !columnAggregateMetadataEqual(a.AggregateMetadata[i], b.AggregateMetadata[i]) {
			return false
		}
	}
	return true
}

// StorageLayoutSummary reports the effective collection engine, primary
// storage layout, document format, and projected column sidecar configuration
// of a collection.
type StorageLayoutSummary struct {
	Engine                  CollectionEngine              `json:"engine"`
	PrimaryLayout           PrimaryStorageLayout          `json:"primary_layout"`
	DocumentFormat          DocumentFormat                `json:"document_format"`
	HasColumnSidecars       bool                          `json:"has_column_sidecars"`
	ColumnCount             int                           `json:"column_count"`
	AggregateMetadataCount  int                           `json:"aggregate_metadata_count"`
	RetainedPayloadPolicy   ColumnRetainedPayloadPolicy   `json:"retained_payload_policy,omitempty"`
	RetainedPayloadEncoding ColumnRetainedPayloadEncoding `json:"retained_payload_encoding,omitempty"`
}

// StorageLayoutSummary returns the effective storage layout summary for c.
func (c *Collection) StorageLayoutSummary() StorageLayoutSummary {
	if c == nil {
		return StorageLayoutSummary{}
	}
	return storageLayoutSummaryForMeta(c.currentMeta())
}

func effectiveDocumentFormatForOptions(opts CollectionOptions) DocumentFormat {
	if strings.TrimSpace(string(opts.DocumentFormat)) == "" {
		engine := CollectionEngine(strings.ToLower(strings.TrimSpace(string(opts.Engine))))
		if engineDefaultsDocumentFormatToTemplateV1(engine) {
			return DocumentFormatTemplateV1
		}
	}
	return normalizedDocumentFormat(opts.DocumentFormat)
}

func storageLayoutSummaryBase(meta CollectionMeta) StorageLayoutSummary {
	summary := StorageLayoutSummary{
		PrimaryLayout:  PrimaryLayoutRow,
		DocumentFormat: effectiveDocumentFormatForOptions(meta.Options),
	}
	if meta.Options.PrimaryLayout == PrimaryLayoutColumnShredded {
		summary.PrimaryLayout = PrimaryLayoutColumnShredded
	}
	cfg := meta.Options.ColumnStore
	if cfg != nil && cfg.Enabled {
		summary.ColumnCount = len(cfg.Columns)
		summary.AggregateMetadataCount = len(cfg.AggregateMetadata)
		summary.RetainedPayloadPolicy = cfg.RetainedPayload
		summary.RetainedPayloadEncoding = columnRetainedPayloadEffectiveEncoding(cfg)
		if cfg.RetainedPayload == ColumnRetainedPayloadFull {
			summary.PrimaryLayout = PrimaryLayoutRow
			summary.HasColumnSidecars = true
		} else {
			summary.PrimaryLayout = PrimaryLayoutColumnShredded
		}
		return summary
	}
	if meta.Options.ColumnSidecars != nil {
		summary.PrimaryLayout = PrimaryLayoutRow
		summary.HasColumnSidecars = true
		summary.ColumnCount = len(meta.Options.ColumnSidecars.Columns)
		summary.AggregateMetadataCount = len(meta.Options.ColumnSidecars.AggregateMetadata)
		summary.RetainedPayloadPolicy = ColumnRetainedPayloadFull
		if enc, err := fullRetainedPayloadEncodingForDocumentFormat(summary.DocumentFormat); err == nil {
			summary.RetainedPayloadEncoding = enc
		}
	}
	return summary
}

func storageLayoutSummaryForMeta(meta CollectionMeta) StorageLayoutSummary {
	summary := storageLayoutSummaryBase(meta)
	summary.Engine = inferCollectionEngine(meta, summary)
	return summary
}

func fullRetainedPayloadEncodingForDocumentFormat(format DocumentFormat) (ColumnRetainedPayloadEncoding, error) {
	switch normalizedDocumentFormat(format) {
	case DocumentFormatJSON:
		return ColumnRetainedPayloadEncodingJSON, nil
	case DocumentFormatTemplateV1:
		return ColumnRetainedPayloadEncodingTemplateV1, nil
	case DocumentFormatBSON:
		return ColumnRetainedPayloadEncodingBSON, nil
	default:
		return "", fmt.Errorf("collections: unsupported document_format %q for full retained payload", format)
	}
}

func normalizeStorageLayoutOptions(meta *CollectionMeta, docFormat DocumentFormat) error {
	engine, err := normalizeCollectionEngine(meta.Options.Engine)
	if err != nil {
		return err
	}
	meta.Options.Engine = engine

	switch meta.Options.PrimaryLayout {
	case PrimaryLayoutDefault, PrimaryLayoutRow, PrimaryLayoutColumnShredded:
	default:
		return fmt.Errorf("collections: unsupported primary_layout %q", meta.Options.PrimaryLayout)
	}

	switch engine {
	case EngineDefault:
		// Legacy backward-compatible behavior.
	case EngineDocument, EngineRow:
		if meta.Options.PrimaryLayout == PrimaryLayoutColumnShredded {
			return fmt.Errorf("collections: engine %q conflicts with primary_layout %q", engine, meta.Options.PrimaryLayout)
		}
		if meta.Options.PrimaryLayout == PrimaryLayoutDefault {
			meta.Options.PrimaryLayout = PrimaryLayoutRow
		}
		if cfg := meta.Options.ColumnStore; cfg != nil && cfg.Enabled && cfg.RetainedPayload != ColumnRetainedPayloadFull {
			return fmt.Errorf("collections: engine %q conflicts with column_store retained_payload %q", engine, cfg.RetainedPayload)
		}
	case EngineColumn:
		if meta.Options.PrimaryLayout == PrimaryLayoutRow {
			return fmt.Errorf("collections: engine %q conflicts with primary_layout %q", engine, meta.Options.PrimaryLayout)
		}
		if meta.Options.ColumnSidecars != nil {
			return fmt.Errorf("collections: engine %q cannot be combined with column_sidecars", engine)
		}
		if meta.Options.PrimaryLayout == PrimaryLayoutDefault {
			meta.Options.PrimaryLayout = PrimaryLayoutColumnShredded
		}
		cfg := meta.Options.ColumnStore
		if cfg == nil || !cfg.Enabled || cfg.RetainedPayload == ColumnRetainedPayloadFull {
			return fmt.Errorf("collections: engine %q requires enabled column_store with non-full retained_payload", engine)
		}
	case EngineHybrid:
		if meta.Options.PrimaryLayout == PrimaryLayoutColumnShredded {
			return fmt.Errorf("collections: engine %q conflicts with primary_layout %q", engine, meta.Options.PrimaryLayout)
		}
		if meta.Options.PrimaryLayout == PrimaryLayoutDefault {
			meta.Options.PrimaryLayout = PrimaryLayoutRow
		}
		if meta.Options.ColumnSidecars == nil {
			cfg := meta.Options.ColumnStore
			if cfg == nil || !cfg.Enabled || cfg.RetainedPayload != ColumnRetainedPayloadFull {
				return fmt.Errorf("collections: engine %q requires column_sidecars or enabled column_store with full retained_payload", engine)
			}
		}
	case EngineVector:
		// Allows row or column_shredded; internal conflicts checked below.
	}

	if meta.Options.ColumnSidecars != nil {
		if meta.Options.PrimaryLayout == PrimaryLayoutColumnShredded {
			return errors.New("collections: column_sidecars cannot be combined with primary_layout \"column_shredded\"")
		}
		if cfg := meta.Options.ColumnStore; cfg != nil && cfg.Enabled && cfg.RetainedPayload != ColumnRetainedPayloadFull {
			return fmt.Errorf("collections: column_sidecars conflicts with column_store retained_payload %q", cfg.RetainedPayload)
		}
		if cfg := meta.Options.ColumnStore; cfg != nil && !cfg.Enabled && !columnStoreConfigEmpty(*cfg) {
			return errors.New("collections: column_store metadata requires enabled=true")
		}
		sidecarCfg := NewProjectedColumnSidecarConfigForFormat(
			docFormat,
			meta.Options.ColumnSidecars.Columns,
			meta.Options.ColumnSidecars.SortKey,
			meta.Options.ColumnSidecars.AggregateMetadata,
		)
		if meta.Options.ColumnSidecars.ProfileSupport != "" {
			sidecarCfg.ProfileSupport = meta.Options.ColumnSidecars.ProfileSupport
		}
		meta.Options.ColumnStore = sidecarCfg
		meta.Options.ColumnSidecars = nil
	}

	if engine == EngineVector && meta.Options.PrimaryLayout == PrimaryLayoutDefault {
		if cfg := meta.Options.ColumnStore; cfg != nil && cfg.Enabled && cfg.RetainedPayload != ColumnRetainedPayloadFull {
			meta.Options.PrimaryLayout = PrimaryLayoutColumnShredded
		} else {
			meta.Options.PrimaryLayout = PrimaryLayoutRow
		}
	}

	if meta.Options.PrimaryLayout == PrimaryLayoutColumnShredded {
		cfg := meta.Options.ColumnStore
		if cfg == nil || !cfg.Enabled || cfg.RetainedPayload == ColumnRetainedPayloadFull {
			return errors.New("collections: primary_layout \"column_shredded\" requires enabled column_store with non-full retained_payload")
		}
	}
	if meta.Options.PrimaryLayout == PrimaryLayoutRow {
		if cfg := meta.Options.ColumnStore; cfg != nil && cfg.Enabled && cfg.RetainedPayload != ColumnRetainedPayloadFull {
			return fmt.Errorf("collections: primary_layout \"row\" conflicts with column_store retained_payload %q", cfg.RetainedPayload)
		}
	}
	return nil
}

func extractColumnDeclaredRowsFromDocumentsForFormat(meta CollectionMeta, docs []columnWriteDocument, resolver templateV1Resolver) ([]columnDeclaredRow, error) {
	if meta.Options.ColumnStore == nil {
		return nil, errors.New("collections: column physical asset missing column-store config")
	}
	cfg := *meta.Options.ColumnStore
	switch normalizedDocumentFormat(meta.Options.DocumentFormat) {
	case DocumentFormatJSON:
		return extractColumnDeclaredRowsFromJSONDocuments(cfg, docs)
	case DocumentFormatTemplateV1:
		return extractColumnDeclaredRowsFromTemplateV1Documents(cfg, docs, resolver)
	case DocumentFormatBSON:
		return extractColumnDeclaredRowsFromBSONDocuments(cfg, docs)
	default:
		return nil, fmt.Errorf("collections: unsupported document_format %q for column extraction", meta.Options.DocumentFormat)
	}
}

func extractColumnDeclaredRowsFromTemplateV1Documents(cfg ColumnStoreConfig, docs []columnWriteDocument, resolver templateV1Resolver) ([]columnDeclaredRow, error) {
	var encodedIndices []int
	var encodedDocs [][]byte
	hasStored := false
	for i := range docs {
		raw := docs[i].Document
		if !prepRowHasTemplateV1Prefix(raw) {
			continue
		}
		if raw[3] == 0x44 {
			hasStored = true
			continue
		}
		encodedIndices = append(encodedIndices, i)
		encodedDocs = append(encodedDocs, raw)
	}
	if len(encodedDocs) == 0 && !hasStored {
		return extractColumnDeclaredRowsFromJSONDocuments(cfg, docs)
	}

	batchResolver := resolver
	var preparedByIndex map[int][]byte
	if len(encodedDocs) > 0 {
		prepared, _, _, nextResolver, err := prepareTemplateV1InsertDocuments(encodedDocs, resolver, false, true)
		if err != nil {
			return nil, fmt.Errorf("%w: template-v1 batch decode: %v", ErrColumnDeclaredValueUnsupported, err)
		}
		batchResolver = nextResolver
		preparedByIndex = make(map[int][]byte, len(encodedIndices))
		for k, docIdx := range encodedIndices {
			preparedByIndex[docIdx] = prepared[k]
		}
	}

	jsonDocs := make([]columnWriteDocument, len(docs))
	for i, doc := range docs {
		raw := doc.Document
		if !prepRowHasTemplateV1Prefix(raw) {
			jsonDocs[i] = doc
			continue
		}
		stored := raw
		if prepDoc, ok := preparedByIndex[i]; ok {
			stored = prepDoc
		}
		jsonBytes, err := templateV1StoredDocumentJSON(stored, batchResolver)
		if err != nil {
			return nil, fmt.Errorf("%w: document[%d] template-v1 decode: %v", ErrColumnDeclaredValueUnsupported, i, err)
		}
		jsonDocs[i] = columnWriteDocument{ID: doc.ID, Document: jsonBytes}
	}
	return extractColumnDeclaredRowsFromJSONDocuments(cfg, jsonDocs)
}

func splitColumnPathSegments(columns []ColumnStoreColumn) [][]string {
	out := make([][]string, len(columns))
	for i, col := range columns {
		out[i] = strings.Split(col.Path, ".")
	}
	return out
}

func extractColumnDeclaredRowsFromBSONDocuments(cfg ColumnStoreConfig, docs []columnWriteDocument) ([]columnDeclaredRow, error) {
	pathSegments := splitColumnPathSegments(cfg.Columns)
	numCols := len(cfg.Columns)
	rows := make([]columnDeclaredRow, len(docs))
	valueSlab := make([]columnDeclaredValue, len(docs)*numCols)
	for docIdx, doc := range docs {
		if err := validateBSONDocument(doc.Document); err != nil {
			return nil, fmt.Errorf("%w: document[%d] invalid BSON: %v", ErrColumnDeclaredValueUnsupported, docIdx, err)
		}
		raw := bson.Raw(doc.Document)
		off := docIdx * numCols
		rowVals := valueSlab[off : off+numCols : off+numCols]
		for colIdx, col := range cfg.Columns {
			rv := raw.Lookup(pathSegments[colIdx]...)
			val, err := convertColumnDeclaredBSONRawValue(col, rv)
			if err != nil {
				return nil, fmt.Errorf("%w: document[%d] column[%d] %q: %v", ErrColumnDeclaredValueUnsupported, docIdx, colIdx, col.Name, err)
			}
			rowVals[colIdx] = val
		}
		rows[docIdx] = columnDeclaredRow{
			ID:     bytes.Clone(doc.ID),
			Values: rowVals,
		}
	}
	return rows, nil
}

func convertColumnDeclaredBSONRawValue(col ColumnStoreColumn, rv bson.RawValue) (columnDeclaredValue, error) {
	exists := rv.Type != 0
	val := columnDeclaredValue{Type: col.ValueType, Present: exists}
	if !exists || rv.Type == bson.TypeNull {
		if col.Nullable {
			val.Null = true
			return val, nil
		}
		return columnDeclaredValue{}, errors.New("missing non-null declared value")
	}
	switch col.ValueType {
	case ColumnStoreValueInt64:
		switch rv.Type {
		case bson.TypeInt64:
			val.Int64 = rv.Int64()
		case bson.TypeInt32:
			val.Int64 = int64(rv.Int32())
		default:
			return columnDeclaredValue{}, fmt.Errorf("expected int64 got bson %s", rv.Type)
		}
	case ColumnStoreValueString:
		if rv.Type != bson.TypeString {
			return columnDeclaredValue{}, fmt.Errorf("expected string got bson %s", rv.Type)
		}
		val.String = rv.StringValue()
	case ColumnStoreValueBool:
		if rv.Type != bson.TypeBoolean {
			return columnDeclaredValue{}, fmt.Errorf("expected bool got bson %s", rv.Type)
		}
		val.Bool = rv.Boolean()
	case ColumnStoreValueDouble:
		switch rv.Type {
		case bson.TypeDouble:
			v := rv.Double()
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return columnDeclaredValue{}, errors.New("non-finite double")
			}
			val.Double = v
		case bson.TypeInt64:
			val.Double = float64(rv.Int64())
		case bson.TypeInt32:
			val.Double = float64(rv.Int32())
		default:
			return columnDeclaredValue{}, fmt.Errorf("expected double got bson %s", rv.Type)
		}
	case ColumnStoreValueFloat32:
		var f float64
		switch rv.Type {
		case bson.TypeDouble:
			f = rv.Double()
		case bson.TypeInt64:
			f = float64(rv.Int64())
		case bson.TypeInt32:
			f = float64(rv.Int32())
		default:
			return columnDeclaredValue{}, fmt.Errorf("expected float32 got bson %s", rv.Type)
		}
		if math.IsNaN(f) || math.IsInf(f, 0) || math.Abs(f) > math.MaxFloat32 {
			return columnDeclaredValue{}, errors.New("float32 out of range")
		}
		val.Float32 = float32(f)
	case ColumnStoreValueInt8, ColumnStoreValueInt16, ColumnStoreValueInt32,
		ColumnStoreValueUint8, ColumnStoreValueUint16, ColumnStoreValueUint32, ColumnStoreValueUint64:
		var n int64
		switch rv.Type {
		case bson.TypeInt64:
			n = rv.Int64()
		case bson.TypeInt32:
			n = int64(rv.Int32())
		default:
			return columnDeclaredValue{}, fmt.Errorf("expected integer got bson %s", rv.Type)
		}
		switch col.ValueType {
		case ColumnStoreValueInt8:
			if n < math.MinInt8 || n > math.MaxInt8 {
				return columnDeclaredValue{}, errors.New("int8 out of range")
			}
			val.Int8 = int8(n)
		case ColumnStoreValueInt16:
			if n < math.MinInt16 || n > math.MaxInt16 {
				return columnDeclaredValue{}, errors.New("int16 out of range")
			}
			val.Int16 = int16(n)
		case ColumnStoreValueInt32:
			if n < math.MinInt32 || n > math.MaxInt32 {
				return columnDeclaredValue{}, errors.New("int32 out of range")
			}
			val.Int32 = int32(n)
		case ColumnStoreValueUint8:
			if n < 0 || n > math.MaxUint8 {
				return columnDeclaredValue{}, errors.New("uint8 out of range")
			}
			val.Uint8 = uint8(n)
		case ColumnStoreValueUint16:
			if n < 0 || n > math.MaxUint16 {
				return columnDeclaredValue{}, errors.New("uint16 out of range")
			}
			val.Uint16 = uint16(n)
		case ColumnStoreValueUint32:
			if n < 0 || n > math.MaxUint32 {
				return columnDeclaredValue{}, errors.New("uint32 out of range")
			}
			val.Uint32 = uint32(n)
		case ColumnStoreValueUint64:
			if n < 0 {
				return columnDeclaredValue{}, errors.New("uint64 out of range")
			}
			val.Uint64 = uint64(n)
		}
	case ColumnStoreValueBytes:
		if rv.Type != bson.TypeBinary {
			return columnDeclaredValue{}, fmt.Errorf("expected binary got bson %s", rv.Type)
		}
		_, data := rv.Binary()
		val.Bytes = bytes.Clone(data)
	case ColumnStoreValueFloat32Vector:
		if rv.Type != bson.TypeArray {
			return columnDeclaredValue{}, fmt.Errorf("expected array got bson %s", rv.Type)
		}
		dims := columnStoreFloat32VectorElementsPerRow(col)
		if dims <= 0 {
			return columnDeclaredValue{}, fmt.Errorf("invalid float32_vector dims %d", dims)
		}
		elems, err := bson.Raw(rv.Value).Values()
		if err != nil {
			return columnDeclaredValue{}, err
		}
		if len(elems) != dims {
			return columnDeclaredValue{}, fmt.Errorf("float32_vector dims=%d want %d", len(elems), dims)
		}
		vec := make([]float32, dims)
		for i, elem := range elems {
			f, ok := bsonVectorNumberAsFloat64(elem)
			if !ok || math.IsNaN(f) || math.IsInf(f, 0) || math.Abs(f) > math.MaxFloat32 {
				return columnDeclaredValue{}, fmt.Errorf("float32_vector[%d] invalid number", i)
			}
			vec[i] = float32(f)
		}
		val.Float32Vector = vec
	default:
		return columnDeclaredValue{}, fmt.Errorf("unsupported BSON declared value type %q", col.ValueType)
	}
	return val, nil
}

func extractColumnDeclaredRowsForStoredDocumentFallback(format DocumentFormat, cfg ColumnStoreConfig, mat *StoredDocumentJSONMaterializer, doc columnWriteDocument) ([]columnDeclaredRow, error) {
	switch normalizedDocumentFormat(format) {
	case DocumentFormatJSON:
		return extractColumnDeclaredRowsFromJSONDocuments(cfg, []columnWriteDocument{doc})
	case DocumentFormatBSON:
		return extractColumnDeclaredRowsFromBSONDocuments(cfg, []columnWriteDocument{doc})
	case DocumentFormatTemplateV1:
		if mat == nil {
			return nil, errors.New("collections: template-v1 document fallback requires JSON materializer")
		}
		jsonDoc, err := mat.StoredDocumentJSON(doc.Document)
		if err != nil {
			return nil, err
		}
		return extractColumnDeclaredRowsFromJSONDocuments(cfg, []columnWriteDocument{{ID: doc.ID, Document: jsonDoc}})
	default:
		return nil, fmt.Errorf("collections: unsupported document_format %q for document fallback", format)
	}
}
