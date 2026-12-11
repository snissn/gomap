package collections

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"unsafe"

	"github.com/buger/jsonparser"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/workstats"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/tidwall/gjson"
)

const (
	columnPhysicalAssetMagic      = uint32(0x54435041) // TCPA
	columnPhysicalAssetVersionV4  = uint16(4)
	columnPhysicalAssetVersionV5  = uint16(5)
	columnPhysicalAssetVersionV6  = uint16(6)
	columnPhysicalAssetVersionV7  = uint16(7)
	columnPhysicalAssetVersionV8  = uint16(8)
	columnPhysicalAssetVersionV9  = uint16(9)  // metadata rows with preserved full-row coordinates
	columnPhysicalAssetVersionV10 = uint16(10) // block-compressed fixed-width row ids (ZSTD)
	columnPhysicalAssetVersion    = columnPhysicalAssetVersionV4
)

const (
	columnPhysicalAssetRowEncodingFixedID           = "fixed_id"
	columnPhysicalAssetRowEncodingDenseIDRange      = "dense_id_range"
	columnPhysicalAssetRowEncodingFixedIDBlocksZSTD = "fixed_id_blocks_zstd"
)

var ErrColumnDeclaredValueUnsupported = errors.New("collections: unsupported column declared value")

type columnWriteDocument struct {
	preserved               *columnRowCoordinates
	ID                      []byte
	Document                []byte
	declaredValues          []columnDeclaredValue
	declaredValuesReady     bool
	reconstructFromRetained bool
}

type trustedFloat32Projection struct {
	columns      []ColumnStoreColumn
	schemaHash   uint64
	typedRows    map[string][]columnDeclaredValue
	legacyTyped  bool
	ids          [][]byte
	column       string
	metric       VectorMetric
	vectors      [][]float32
	retainedJSON [][]byte
	// Per-admission prepared residuals, reused by WAL encoding without extracting
	// the indexed vector a second time. This does not change output reconstruction.
	preparedRetainedDocuments []commitlog.CollectionDocument
	preparedRetainedJSON      [][]byte
	vectorRowsByID            map[string]int
	reconstructDoc            func(retained []byte, values []columnDeclaredValue) ([]byte, error)
}

func newTrustedFloat32Projection(ids, documents [][]byte, column string, metric VectorMetric, vectors [][]float32, retainedJSON [][]byte) (*trustedFloat32Projection, error) {
	if column == "" {
		return nil, errors.New("collections: validated float32 projection column is required")
	}
	metric, err := normalizeVectorMetric(metric)
	if err != nil {
		return nil, err
	}
	if len(ids) != len(documents) || len(vectors) != len(documents) {
		return nil, fmt.Errorf("collections: validated float32 projection ids=%d documents=%d vectors=%d", len(ids), len(documents), len(vectors))
	}
	if retainedJSON != nil && len(retainedJSON) != len(documents) {
		return nil, fmt.Errorf("collections: validated float32 projection retained JSON=%d documents=%d", len(retainedJSON), len(documents))
	}
	owned := make([][]float32, len(vectors))
	for row := range vectors {
		if len(vectors[row]) == 0 {
			return nil, fmt.Errorf("collections: validated float32 projection row %d is empty", row)
		}
		owned[row] = append([]float32(nil), vectors[row]...)
		if err := validateFloat32Vector(owned[row]); err != nil {
			return nil, fmt.Errorf("collections: validated float32 projection row %d: %w", row, err)
		}
		if metric == VectorMetricCosine && vectorNormSquared(owned[row]) == 0 {
			return nil, fmt.Errorf("collections: validated float32 projection row %d has zero magnitude for cosine metric", row)
		}
	}
	return &trustedFloat32Projection{ids: ids, column: column, metric: metric, vectors: owned, retainedJSON: retainedJSON}, nil
}

func validateTrustedFloat32ProjectionMeta(meta CollectionMeta, projection *trustedFloat32Projection) error {
	if projection == nil {
		return nil
	}
	if projection.typedRows != nil && !projection.legacyTyped {
		return validateTypedProjectionMeta(meta, projection)
	}
	docFormat := normalizedDocumentFormat(meta.Options.DocumentFormat)
	if docFormat != DocumentFormatJSON && docFormat != DocumentFormatTemplateV1 {
		return fmt.Errorf("collections: validated float32 projection requires JSON or template-v1 document format, got %q", meta.Options.DocumentFormat)
	}
	cfg := meta.Options.ColumnStore
	if !columnStoreWriteEnabled(meta) || len(cfg.Columns) != 1 {
		return errors.New("collections: validated float32 projection requires exactly one enabled column")
	}
	effectiveEncoding := columnRetainedPayloadEffectiveEncoding(cfg)
	if docFormat == DocumentFormatJSON {
		if (cfg.RetainedPayload != ColumnRetainedPayloadFull && cfg.RetainedPayload != ColumnRetainedPayloadNonColumn) ||
			effectiveEncoding != ColumnRetainedPayloadEncodingJSON {
			return errors.New("collections: validated float32 projection requires full or non-column JSON retained payload")
		}
		if projection.retainedJSON != nil && (cfg.RetainedPayload != ColumnRetainedPayloadNonColumn || cfg.RetainedPayloadEncoding != ColumnRetainedPayloadEncodingJSON) {
			return errors.New("collections: validated float32 projection retained JSON requires non-column JSON retained payload")
		}
	} else {
		if (cfg.RetainedPayload != ColumnRetainedPayloadFull && cfg.RetainedPayload != ColumnRetainedPayloadNonColumn) ||
			effectiveEncoding != ColumnRetainedPayloadEncodingTemplateV1 {
			return errors.New("collections: validated float32 projection requires full or non-column template-v1 retained payload")
		}
		if projection.retainedJSON != nil && (cfg.RetainedPayload != ColumnRetainedPayloadNonColumn || cfg.RetainedPayloadEncoding != ColumnRetainedPayloadEncodingTemplateV1) {
			return errors.New("collections: validated float32 projection retained payload requires non-column template-v1 retained payload")
		}
	}
	if projection.retainedJSON != nil && strings.Contains(projection.column, ".") {
		return errors.New("collections: validated float32 projection retained JSON requires a top-level column")
	}
	if projection.retainedJSON != nil || (projection.legacyTyped && cfg.RetainedPayload == ColumnRetainedPayloadNonColumn) || (docFormat == DocumentFormatTemplateV1 && cfg.RetainedPayload == ColumnRetainedPayloadNonColumn) {
		for _, index := range meta.Indexes {
			if projectionColumnOverlapsScalarIndex(projection.column, index) {
				return fmt.Errorf("collections: validated float32 projection retained JSON column %q overlaps scalar index %q", projection.column, index.Name)
			}
		}
		for _, index := range meta.TextIndexes {
			for _, field := range index.Fields {
				if projectionColumnOverlapsPath(projection.column, field.Field) {
					return fmt.Errorf("collections: validated float32 projection retained JSON column %q overlaps text index %q", projection.column, index.Name)
				}
			}
		}
	}
	column := cfg.Columns[0]
	owner, err := columnStoreColumnOwner(column)
	if err != nil {
		return err
	}
	if column.Name != projection.column || column.Path != projection.column || column.ValueType != ColumnStoreValueFloat32Vector || owner != TypedStorageOwnerColumnPart || column.Nullable || column.VectorDims <= 0 {
		return fmt.Errorf("collections: validated float32 projection does not match configured column %q", projection.column)
	}
	if len(meta.VectorIndexes) != 1 {
		return fmt.Errorf("collections: validated float32 projection requires exactly one vector index, got %d", len(meta.VectorIndexes))
	}
	def, err := normalizeVectorIndexDefinition(meta.VectorIndexes[0])
	if err != nil {
		return fmt.Errorf("collections: validated float32 projection vector index: %w", err)
	}
	if def.Strategy != VectorIndexStrategyColumnGraph || def.Field != projection.column || def.Dimensions != column.VectorDims || def.Metric != projection.metric {
		return fmt.Errorf("collections: validated float32 projection column %q has no matching column_graph index", projection.column)
	}
	for row := range projection.vectors {
		if len(projection.vectors[row]) != column.VectorDims {
			return fmt.Errorf("collections: validated float32 projection row %d dimensions=%d want %d", row, len(projection.vectors[row]), column.VectorDims)
		}
	}
	return nil
}

func projectionColumnOverlapsPath(column, field string) bool {
	if column == "" || field == "" {
		return false
	}
	return field == column || strings.HasPrefix(field, column+".") || strings.HasPrefix(column, field+".")
}

func projectionColumnOverlapsScalarIndex(column string, index IndexDefinition) bool {
	if projectionColumnOverlapsPath(column, index.Field) {
		return true
	}
	for _, component := range index.Components {
		if projectionColumnOverlapsPath(column, component.Field) {
			return true
		}
	}
	if index.PartialFilter != nil {
		for _, cond := range index.PartialFilter.Conditions {
			if projectionColumnOverlapsPath(column, cond.Field) {
				return true
			}
		}
	}
	return false
}

// columnStoreNonOverlappingRetainedScalarIndexesSupported reports whether a
// non-column collection keeps every declared scalar index field intact in its
// retained payload (none overlap any declared column path).
func columnStoreNonOverlappingRetainedScalarIndexesSupported(meta CollectionMeta) bool {
	cfg := meta.Options.ColumnStore
	if cfg == nil || !cfg.Enabled ||
		cfg.RetainedPayload != ColumnRetainedPayloadNonColumn {
		return false
	}
	docFormat := normalizedDocumentFormat(meta.Options.DocumentFormat)
	encoding := columnRetainedPayloadEffectiveEncoding(cfg)
	if !((docFormat == DocumentFormatJSON && encoding == ColumnRetainedPayloadEncodingJSON) ||
		(docFormat == DocumentFormatTemplateV1 && encoding == ColumnRetainedPayloadEncodingTemplateV1)) {
		return false
	}
	for _, index := range meta.Indexes {
		for _, col := range cfg.Columns {
			if projectionColumnOverlapsScalarIndex(col.Path, index) {
				return false
			}
		}
	}
	return true
}

func validateTrustedFloat32ProjectionRetainedTemplateV1WithOwnership(ids [][]byte, projection *trustedFloat32Projection, own bool) (map[string][]byte, error) {
	if projection == nil || projection.retainedJSON == nil {
		return nil, nil
	}
	if len(ids) != len(projection.retainedJSON) {
		return nil, fmt.Errorf("collections: validated float32 projection ids=%d retained=%d", len(ids), len(projection.retainedJSON))
	}
	var owned map[string][]byte
	if own {
		owned = make(map[string][]byte, len(ids))
	}
	seenIDs := make(map[string]struct{}, len(ids))
	colPath := strings.Split(projection.column, ".")

	// Batch-prepare all template-v1 retained inputs in one pass to avoid
	// per-row resolver allocation and repeated template parsing.
	var tplRowIdx []int
	var tplRawDocs [][]byte
	for row, document := range projection.retainedJSON {
		if hasTemplateV1Magic(document, templateV1InputMagic) || hasTemplateV1Magic(document, templateV1InsertDocumentMagic) {
			tplRowIdx = append(tplRowIdx, row)
			tplRawDocs = append(tplRawDocs, document)
		}
	}
	var tplPrepared [][]byte
	var tplResolver templateV1Resolver
	if len(tplRawDocs) > 0 {
		var err error
		tplPrepared, _, _, tplResolver, err = prepareTemplateV1InsertDocuments(tplRawDocs, nil, false, false)
		if err != nil {
			return nil, fmt.Errorf("collections: validated float32 projection retained template-v1 batch: %w", err)
		}
	}
	tplPos := 0
	for row, document := range projection.retainedJSON {
		if tplPos < len(tplRowIdx) && tplRowIdx[tplPos] == row {
			preparedDoc := tplPrepared[tplPos]
			tplPos++
			root, err := parseTemplateV1StoredDocument(preparedDoc)
			if err != nil {
				return nil, fmt.Errorf("collections: validated float32 projection retained template-v1 row %d: %w", row, err)
			}
			idRaw, found, err := templateV1ObjectFieldValue(root, "id", tplResolver)
			if err != nil {
				return nil, fmt.Errorf("collections: validated float32 projection retained template-v1 row %d id: %w", row, err)
			}
			if !found {
				return nil, fmt.Errorf("collections: validated float32 projection retained template-v1 row %d missing id", row)
			}
			id, ok, err := templateV1StringValue(idRaw)
			if err != nil || !ok {
				return nil, fmt.Errorf("collections: validated float32 projection retained template-v1 row %d id must be a string", row)
			}
			if id != string(ids[row]) {
				return nil, fmt.Errorf("collections: validated float32 projection retained template-v1 row %d id=%q want %q", row, id, ids[row])
			}
			if _, dup := seenIDs[id]; dup {
				return nil, fmt.Errorf("collections: validated float32 projection retained template-v1 duplicate id at row %d", row)
			}
			seenIDs[id] = struct{}{}
			if _, hasCol, err := templateV1ExtractPathValue(root, colPath, tplResolver); err != nil {
				return nil, fmt.Errorf("collections: validated float32 projection retained template-v1 row %d column %q: %w", row, projection.column, err)
			} else if hasCol {
				return nil, fmt.Errorf("collections: validated float32 projection retained template-v1 row %d contains declared column %q", row, projection.column)
			}
			if own {
				owned[id] = bytes.Clone(document)
			}
			continue
		}
		trimmed := bytes.TrimSpace(document)
		if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' || !json.Valid(trimmed) {
			return nil, fmt.Errorf("collections: validated float32 projection retained row %d must be a template-v1 or JSON object", row)
		}
		id, err := jsonparser.GetString(trimmed, "id")
		if err != nil {
			return nil, fmt.Errorf("collections: validated float32 projection retained JSON row %d id: %w", row, err)
		}
		if id != string(ids[row]) {
			return nil, fmt.Errorf("collections: validated float32 projection retained JSON row %d id=%q want %q", row, id, ids[row])
		}
		if _, dup := seenIDs[id]; dup {
			return nil, fmt.Errorf("collections: validated float32 projection retained JSON duplicate id at row %d", row)
		}
		seenIDs[id] = struct{}{}
		if strings.Contains(projection.column, ".") {
			if err := validateTypedRetainedColumn(trimmed, projection.column, colPath); err != nil {
				return nil, err
			}
		} else if _, _, _, err := jsonparser.Get(trimmed, projection.column); err == nil {
			return nil, fmt.Errorf("collections: validated float32 projection retained JSON row %d contains declared column %q", row, projection.column)
		} else if err != jsonparser.KeyPathNotFoundError {
			return nil, fmt.Errorf("collections: validated float32 projection retained JSON row %d column %q: %w", row, projection.column, err)
		}
		if own {
			encoded, err := EncodeTemplateV1DocumentJSON(trimmed)
			if err != nil {
				return nil, fmt.Errorf("collections: validated float32 projection encode retained template-v1 row %d: %w", row, err)
			}
			owned[id] = encoded
		}
	}
	return owned, nil
}

func validateTrustedFloat32ProjectionRetainedJSON(ids [][]byte, projection *trustedFloat32Projection) (map[string][]byte, error) {
	return validateTrustedFloat32ProjectionRetainedJSONWithOwnership(ids, projection, true)
}

// Validation-only callers have already checked IDs in typed admission or the
// canonical command scanner. Publication requests owned retained documents.
func validateTrustedFloat32ProjectionRetainedJSONWithOwnership(ids [][]byte, projection *trustedFloat32Projection, own bool) (map[string][]byte, error) {
	if projection == nil || projection.retainedJSON == nil {
		return nil, nil
	}
	if len(ids) != len(projection.retainedJSON) {
		return nil, fmt.Errorf("collections: validated float32 projection ids=%d retained JSON=%d", len(ids), len(projection.retainedJSON))
	}
	var owned map[string][]byte
	if own {
		owned = make(map[string][]byte, len(ids))
	}
	var paths [][]string
	if projection.typedRows != nil && !projection.legacyTyped {
		paths = make([][]string, len(projection.columns))
		for i, col := range projection.columns {
			paths[i] = strings.Split(col.Path, ".")
		}
	}
	seenIDs := make(map[string]struct{}, len(ids))
	for row, document := range projection.retainedJSON {
		trimmed := bytes.TrimSpace(document)
		if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' || !json.Valid(trimmed) {
			return nil, fmt.Errorf("collections: validated float32 projection retained JSON row %d must be a valid JSON object", row)
		}
		rowID := string(ids[row])
		rawID, valType, _, err := jsonparser.Get(trimmed, "id")
		if err != nil {
			return nil, fmt.Errorf("collections: validated float32 projection retained JSON row %d id: %w", row, err)
		}
		switch valType {
		case jsonparser.String:
			id, serr := jsonparser.ParseString(rawID)
			if serr != nil {
				return nil, fmt.Errorf("collections: validated float32 projection retained JSON row %d id: %w", row, serr)
			}
			if id != rowID {
				return nil, fmt.Errorf("collections: validated float32 projection retained JSON row %d id=%q want %q", row, id, ids[row])
			}
		case jsonparser.Number:
			// Allow numeric JSON "id" (e.g. int4/int8 primary keys with binary-encoded ids[row]).
		default:
			return nil, fmt.Errorf("collections: validated float32 projection retained JSON row %d id must be a string or number", row)
		}
		if _, exists := seenIDs[rowID]; exists {
			return nil, fmt.Errorf("collections: validated float32 projection retained JSON duplicate id at row %d", row)
		}
		seenIDs[rowID] = struct{}{}
		if projection.typedRows != nil && !projection.legacyTyped {
			idCount := 0
			if err := jsonparser.ObjectEach(trimmed, func(key, _ []byte, _ jsonparser.ValueType, _ int) error {
				if string(key) == "id" {
					idCount++
					if idCount > 1 {
						return errors.New("collections: typed retained JSON has duplicate id")
					}
				}
				return nil
			}); err != nil {
				return nil, err
			}
			for i, col := range projection.columns {
				if err := validateTypedRetainedColumn(trimmed, col.Path, paths[i]); err != nil {
					return nil, err
				}
			}
		} else if strings.Contains(projection.column, ".") {
			if err := validateTypedRetainedColumn(trimmed, projection.column, strings.Split(projection.column, ".")); err != nil {
				return nil, err
			}
		} else if _, _, _, err := jsonparser.Get(trimmed, projection.column); err == nil {
			return nil, fmt.Errorf("collections: validated float32 projection retained JSON row %d contains declared column %q", row, projection.column)
		} else if err != jsonparser.KeyPathNotFoundError {
			return nil, fmt.Errorf("collections: validated float32 projection retained JSON row %d column %q: %w", row, projection.column, err)
		}
		if own {
			owned[rowID] = bytes.Clone(trimmed)
		}
	}
	return owned, nil
}

func (projection *trustedFloat32Projection) legacyVectorRows(ids [][]byte) (map[string]int, error) {
	if projection.vectorRowsByID != nil {
		return projection.vectorRowsByID, nil
	}
	rows := make(map[string]int, len(ids))
	for row, id := range ids {
		key := string(id)
		if _, exists := rows[key]; exists {
			return nil, fmt.Errorf("collections: validated float32 projection duplicate id at row %d", row)
		}
		rows[key] = row
	}
	projection.vectorRowsByID = rows
	return rows, nil
}

func applyTrustedFloat32Projection(ids [][]byte, documents []columnWriteDocument, projection *trustedFloat32Projection) error {
	if projection == nil {
		return nil
	}
	if projection.typedRows != nil {
		return applyTypedProjection(ids, documents, projection)
	}
	if len(ids) != len(documents) || len(projection.vectors) != len(documents) {
		return fmt.Errorf("collections: validated float32 projection ids=%d documents=%d vectors=%d", len(ids), len(documents), len(projection.vectors))
	}
	vectorRows, err := projection.legacyVectorRows(ids)
	if err != nil {
		return err
	}
	for row := range documents {
		vectorRow, ok := vectorRows[string(documents[row].ID)]
		if !ok {
			return fmt.Errorf("collections: validated float32 projection document row %d id mismatch", row)
		}
		documents[row].declaredValues = []columnDeclaredValue{{
			Type:          ColumnStoreValueFloat32Vector,
			Present:       true,
			Float32Vector: projection.vectors[vectorRow],
		}}
		documents[row].declaredValuesReady = true
		documents[row].reconstructFromRetained = projection.retainedJSON != nil
	}
	return nil
}

type columnDeclaredValue struct {
	Type ColumnStoreValueType
	// Present distinguishes an omitted nullable JSON path from an explicit null.
	Present  bool
	Null     bool
	Bool     bool
	Int64    int64
	Float32  float32
	Double   float64
	String   string
	Int8     int8
	Uint8    uint8
	Int16    int16
	Uint16   uint16
	Int32    int32
	Uint32   uint32
	Uint64   uint64
	Float16  uint16
	BFloat16 uint16
	// Float32Vector stores a decoded vector column value. It is used for first-
	// class vector physical assets and is not part of scalar query hot paths.
	Float32Vector []float32
	// DenseNumericVector stores raw row-major fixed-width vector bytes for
	// quantized dense vector typed-column values. Multi-byte elements are already
	// little-endian encoded for the declared ColumnStoreValue*Vector type.
	DenseNumericVector []byte
	// Byte/packed-code row-shape metadata accompanies Bytes when Type is
	// byte_vector or packed_*_vector so reconstruction can fail closed and, for
	// packed values, expand logical elements without consulting mutable schema.
	ElementsPerRow int
	BitsPerElement int
	BytesPerRow    int
	Uint32List     []uint32
	AdjacencyList  []uint32
	Bytes          []byte
	// StringBytes is used by physical scan/query hot paths as an asset-buffer
	// view valid only for the current scan callback / pinned prepared runner
	// view. Copy before retaining beyond that lifetime. String remains the
	// owned representation for full asset decoding.
	StringBytes []byte
}

type columnDeclaredRow struct {
	Preserved *columnRowCoordinates
	ID        []byte
	Deleted   bool
	Values    []columnDeclaredValue
}

type columnDeclaredRowSource interface {
	// Row is repeatable. Returned values may be borrowed until the next Row
	// call, and callers must serialize calls or provide their own synchronization.
	Len() int
	Row(int) (columnDeclaredRow, error)
}

type columnDeclaredRowsSource []columnDeclaredRow

func (s columnDeclaredRowsSource) Len() int { return len(s) }

func (s columnDeclaredRowsSource) Row(i int) (columnDeclaredRow, error) {
	if i < 0 || i >= len(s) {
		return columnDeclaredRow{}, fmt.Errorf("row index=%d outside rows=%d", i, len(s))
	}
	return s[i], nil
}

type columnPhysicalAssetEncodeInput struct {
	Collection        string
	Namespace         string
	Generation        uint64
	PartID            uint64
	AppliedCommandLSN uint64
	Operation         ColumnPublishOperation
	SchemaHash        uint64
	Columns           []ColumnStoreColumn
	Rows              []columnDeclaredRow
}

type columnPhysicalAssetSummary struct {
	RowCount     int
	ColumnCount  int
	PayloadBytes int64
}

type columnPhysicalAssetHeader struct {
	Collection        string
	Namespace         string
	Generation        uint64
	PartID            uint64
	AppliedCommandLSN uint64
	Operation         ColumnPublishOperation
	SchemaHash        uint64
	RowCount          int
	ColumnCount       int
}

type columnPhysicalAsset struct {
	Header  columnPhysicalAssetHeader
	Columns []ColumnStoreColumn
	Rows    []columnDeclaredRow
}

func extractColumnDeclaredRowsFromJSONDocuments(cfg ColumnStoreConfig, docs []columnWriteDocument) ([]columnDeclaredRow, error) {
	if rows, ok, err := extractColumnDeclaredRowsFromRootJSONDocumentsFastPath(cfg, docs); ok || err != nil {
		return rows, err
	}
	rows := make([]columnDeclaredRow, 0, len(docs))
	for docIdx, doc := range docs {
		workstats.IndexedJSON.ColumnRows.Add(1)
		decoder := json.NewDecoder(bytes.NewReader(doc.Document))
		decoder.UseNumber()
		var root any
		if err := decoder.Decode(&root); err != nil {
			return nil, fmt.Errorf("%w: document[%d] invalid JSON: %v", ErrColumnDeclaredValueUnsupported, docIdx, err)
		}
		var trailing any
		if err := decoder.Decode(&trailing); err != io.EOF {
			if err == nil {
				err = errors.New("trailing JSON value")
			}
			return nil, fmt.Errorf("%w: document[%d] invalid JSON: %v", ErrColumnDeclaredValueUnsupported, docIdx, err)
		}
		obj, ok := root.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%w: document[%d] root is not object", ErrColumnDeclaredValueUnsupported, docIdx)
		}
		values := make([]columnDeclaredValue, len(cfg.Columns))
		for colIdx, col := range cfg.Columns {
			raw, exists := lookupColumnJSONPath(obj, col.Path)
			value, err := convertColumnDeclaredValue(col, raw, exists)
			if err != nil {
				return nil, fmt.Errorf("%w: document[%d] column[%d] %q: %v", ErrColumnDeclaredValueUnsupported, docIdx, colIdx, col.Name, err)
			}
			values[colIdx] = value
		}
		rows = append(rows, columnDeclaredRow{
			ID:     bytes.Clone(doc.ID),
			Values: values,
		})
	}
	return rows, nil
}

func columnStoreHasFloat32VectorColumn(cfg ColumnStoreConfig) bool {
	for _, col := range cfg.Columns {
		if col.ValueType == ColumnStoreValueFloat32Vector {
			return true
		}
	}
	return false
}

func extractColumnDeclaredRowsFromRootJSONDocumentsFastPath(cfg ColumnStoreConfig, docs []columnWriteDocument) ([]columnDeclaredRow, bool, error) {
	hasFloat32Vec := false
	for _, col := range cfg.Columns {
		if col.Path == "" || strings.Contains(col.Path, ".") || !columnDeclaredJSONParserValueSupported(col.ValueType) {
			return nil, false, nil
		}
		if col.ValueType == ColumnStoreValueFloat32Vector {
			hasFloat32Vec = true
		}
	}
	n := len(docs)
	rows := make([]columnDeclaredRow, n)
	if n == 0 {
		return rows, true, nil
	}
	numCols := len(cfg.Columns)
	valueSlab := make([]columnDeclaredValue, n*numCols)
	extractRange := func(lo, hi int) error {
		var stackValues [8]jsonParserIndexValue
		valuesRaw := stackValues[:]
		if numCols > len(stackValues) {
			valuesRaw = make([]jsonParserIndexValue, numCols)
		} else {
			valuesRaw = valuesRaw[:numCols]
		}
		var scratch []byte
		for docIdx := lo; docIdx < hi; docIdx++ {
			doc := docs[docIdx]
			workstats.IndexedJSON.ColumnRows.Add(1)
			if !gjson.ValidBytes(doc.Document) {
				return fmt.Errorf("%w: document[%d] invalid JSON: invalid JSON", ErrColumnDeclaredValueUnsupported, docIdx)
			}
			if !jsonDocumentLooksObject(doc.Document) {
				return fmt.Errorf("%w: document[%d] root is not object", ErrColumnDeclaredValueUnsupported, docIdx)
			}
			clear(valuesRaw)
			if err := jsonparser.ObjectEach(doc.Document, func(key, value []byte, dataType jsonparser.ValueType, _ int) error {
				for colIdx, col := range cfg.Columns {
					if string(key) == col.Path {
						valuesRaw[colIdx] = jsonParserIndexValue{raw: value, valueType: dataType}
					}
				}
				return nil
			}); err != nil {
				return fmt.Errorf("%w: document[%d] invalid JSON: %v", ErrColumnDeclaredValueUnsupported, docIdx, err)
			}
			off := docIdx * numCols
			values := valueSlab[off : off+numCols : off+numCols]
			for colIdx, col := range cfg.Columns {
				value, err := convertColumnDeclaredJSONParserValue(col, valuesRaw[colIdx], &scratch)
				if err != nil {
					return fmt.Errorf("%w: document[%d] column[%d] %q: %v", ErrColumnDeclaredValueUnsupported, docIdx, colIdx, col.Name, err)
				}
				values[colIdx] = value
			}
			rows[docIdx] = columnDeclaredRow{
				ID:     bytes.Clone(doc.ID),
				Values: values,
			}
		}
		return nil
	}

	workers := 1
	if hasFloat32Vec && n >= 16 {
		if p := runtime.GOMAXPROCS(0); p > 1 {
			workers = min(p, (n+15)/16)
		}
	}
	if workers <= 1 {
		if err := extractRange(0, n); err != nil {
			return nil, true, err
		}
		return rows, true, nil
	}

	chunkSize := (n + workers - 1) / workers
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for w := 1; w < workers; w++ {
		lo := w * chunkSize
		if lo >= n {
			break
		}
		hi := min(lo+chunkSize, n)
		wg.Add(1)
		go func(workerIdx, start, end int) {
			defer wg.Done()
			errs[workerIdx] = extractRange(start, end)
		}(w, lo, hi)
	}
	errs[0] = extractRange(0, min(chunkSize, n))
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, true, err
		}
	}
	return rows, true, nil
}

func columnDeclaredJSONParserValueSupported(valueType ColumnStoreValueType) bool {
	switch valueType {
	case ColumnStoreValueBool,
		ColumnStoreValueInt8, ColumnStoreValueInt16, ColumnStoreValueInt32, ColumnStoreValueInt64,
		ColumnStoreValueUint8, ColumnStoreValueUint16, ColumnStoreValueUint32, ColumnStoreValueUint64,
		ColumnStoreValueFloat32, ColumnStoreValueDouble,
		ColumnStoreValueString, ColumnStoreValueBytes,
		ColumnStoreValueFloat32Vector:
		return true
	default:
		return false
	}
}

type columnDeclaredStringInterner struct {
	values     []string
	lookup     map[string]string
	mapBuf     map[string]string
	arena      []byte
	arenaBytes int64
	largeBytes int64
	quota      *preparedSemanticStreamBlockQuota
	err        error
}

const maxPooledColumnDeclaredStringInternerEntries = 65536

var columnDeclaredStringInternerPool = sync.Pool{
	New: func() any { return &columnDeclaredStringInterner{} },
}

func acquireColumnDeclaredStringInterner(quota *preparedSemanticStreamBlockQuota) *columnDeclaredStringInterner {
	i := columnDeclaredStringInternerPool.Get().(*columnDeclaredStringInterner)
	i.quota = quota
	return i
}

func (i *columnDeclaredStringInterner) release() {
	if i == nil {
		return
	}
	if len(i.values) > 0 {
		clear(i.values)
	}
	if cap(i.values) > columnDeclaredStringInternerLinearLimit*2 {
		i.values = nil
	} else {
		i.values = i.values[:0]
	}
	if i.lookup != nil {
		if len(i.lookup) <= maxPooledColumnDeclaredStringInternerEntries {
			clear(i.lookup)
			i.mapBuf = i.lookup
		} else {
			i.mapBuf = nil
		}
		i.lookup = nil
	}
	// Never retain arena across releases: returned interned strings reference it.
	i.arena = nil
	i.arenaBytes = 0
	i.largeBytes = 0
	i.quota = nil
	i.err = nil
	columnDeclaredStringInternerPool.Put(i)
}

const columnDeclaredStringArenaChunkSize = 64 << 10

func (i *columnDeclaredStringInterner) cloneIntoArena(value []byte) (string, bool) {
	n := len(value)
	if n == 0 {
		return "", true
	}
	if i.lookup == nil || n > columnDeclaredStringArenaChunkSize/2 {
		if !i.quota.reserve(int64(n)) {
			i.err = fmt.Errorf("%w: declared string interner exceeds block credit", ErrPreparedInsertResourceLimit)
			return "", false
		}
		i.largeBytes += int64(n)
		return string(value), true
	}
	if cap(i.arena)-len(i.arena) < n {
		if i.quota.reserve(columnDeclaredStringArenaChunkSize) {
			i.arena = make([]byte, 0, columnDeclaredStringArenaChunkSize)
			i.arenaBytes += columnDeclaredStringArenaChunkSize
		} else {
			if !i.quota.reserve(int64(n)) {
				i.err = fmt.Errorf("%w: declared string interner exceeds block credit", ErrPreparedInsertResourceLimit)
				return "", false
			}
			i.largeBytes += int64(n)
			return string(value), true
		}
	}
	off := len(i.arena)
	i.arena = append(i.arena, value...)
	return unsafe.String(&i.arena[off], n), true
}

// Each interned string has one cloned backing even when many declared rows
// refer to it. Arena chunks are charged at full chunk capacity and large
// standalone strings are charged at their exact byte length.
func (i *columnDeclaredStringInterner) ownedStringBytes() int64 {
	if i == nil {
		return 0
	}
	return i.arenaBytes + i.largeBytes
}

const columnDeclaredStringInternerLinearLimit = 16

func (i *columnDeclaredStringInterner) intern(value []byte) string {
	if i == nil {
		return string(value)
	}
	if i.err != nil {
		return ""
	}
	if len(value) == 0 {
		return ""
	}
	if i.lookup != nil {
		if interned, ok := i.lookup[string(value)]; ok {
			return interned
		}
		if !i.reserveOverhead() {
			return ""
		}
		interned, ok := i.cloneIntoArena(value)
		if !ok {
			return ""
		}
		i.lookup[interned] = interned
		return interned
	}
	for _, interned := range i.values {
		if interned == string(value) {
			return interned
		}
	}
	if !i.reserveOverhead() {
		return ""
	}
	interned, ok := i.cloneIntoArena(value)
	if !ok {
		return ""
	}
	i.values = append(i.values, interned)
	if len(i.values) > columnDeclaredStringInternerLinearLimit {
		if i.mapBuf != nil {
			i.lookup = i.mapBuf
			i.mapBuf = nil
		} else {
			i.lookup = make(map[string]string, 256)
		}
		for _, v := range i.values {
			i.lookup[v] = v
		}
		clear(i.values)
		i.values = i.values[:0]
	}
	return interned
}

func (i *columnDeclaredStringInterner) reserveOverhead() bool {
	// Old/new []string growth and lookup map insertion or initial conversion are
	// charged before cloning; string backing itself is charged in cloneIntoArena.
	if i.quota.reserve(preparedSemanticStreamMapEntryReserveBytes) {
		return true
	}
	i.err = fmt.Errorf("%w: declared string interner exceeds block credit", ErrPreparedInsertResourceLimit)
	return false
}

func convertColumnDeclaredJSONParserValue(col ColumnStoreColumn, raw jsonParserIndexValue, scratch *[]byte) (columnDeclaredValue, error) {
	return convertColumnDeclaredJSONParserValueWithStringInterner(col, raw, scratch, nil)
}

func convertColumnDeclaredJSONParserValueWithStringInterner(col ColumnStoreColumn, raw jsonParserIndexValue, scratch *[]byte, stringInterner *columnDeclaredStringInterner) (columnDeclaredValue, error) {
	exists := raw.valueType != jsonparser.NotExist
	value := columnDeclaredValue{Type: col.ValueType, Present: exists}
	if !exists || raw.valueType == jsonparser.Null {
		if col.Nullable {
			value.Null = true
			return value, nil
		}
		return columnDeclaredValue{}, errors.New("missing non-null declared value")
	}
	switch col.ValueType {
	case ColumnStoreValueBool:
		v, err := parseColumnJSONParserBool(raw)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Bool = v
	case ColumnStoreValueInt64:
		v, err := parseColumnJSONParserInt64(raw)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Int64 = v
	case ColumnStoreValueInt8:
		v, err := parseColumnJSONParserSignedScalar(raw, "int8", -128, 127)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Int8 = int8(v)
	case ColumnStoreValueInt16:
		v, err := parseColumnJSONParserSignedScalar(raw, "int16", -1<<15, 1<<15-1)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Int16 = int16(v)
	case ColumnStoreValueInt32:
		v, err := parseColumnJSONParserSignedScalar(raw, "int32", -1<<31, 1<<31-1)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Int32 = int32(v)
	case ColumnStoreValueUint8:
		v, err := parseColumnJSONParserUnsignedScalar(raw, "uint8", 1<<8-1)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Uint8 = uint8(v)
	case ColumnStoreValueUint16:
		v, err := parseColumnJSONParserUnsignedScalar(raw, "uint16", 1<<16-1)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Uint16 = uint16(v)
	case ColumnStoreValueUint32:
		v, err := parseColumnJSONParserUnsignedScalar(raw, "uint32", 1<<32-1)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Uint32 = uint32(v)
	case ColumnStoreValueUint64:
		v, err := parseColumnJSONParserUnsignedScalar(raw, "uint64", ^uint64(0))
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Uint64 = v
	case ColumnStoreValueFloat32:
		v, err := parseColumnJSONParserFloat32(raw)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Float32 = v
	case ColumnStoreValueDouble:
		v, err := parseColumnJSONParserDouble(raw)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Double = v
	case ColumnStoreValueString:
		if raw.valueType != jsonparser.String {
			return columnDeclaredValue{}, fmt.Errorf("expected string got %s", raw.valueType)
		}
		unescaped, err := columnJSONParserStringBytes(raw.raw, scratch)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.String = stringInterner.intern(unescaped)
		if stringInterner != nil && stringInterner.err != nil {
			return columnDeclaredValue{}, stringInterner.err
		}
	case ColumnStoreValueBytes:
		values, err := parseColumnJSONParserBytes(raw)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Bytes = values
	case ColumnStoreValueFloat32Vector:
		values, err := convertColumnJSONParserFloat32Vector(raw, columnStoreFloat32VectorElementsPerRow(col))
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Float32Vector = values
	default:
		return columnDeclaredValue{}, fmt.Errorf("unsupported declared value type %q", col.ValueType)
	}
	return value, nil
}

func columnJSONParserStringBytes(raw []byte, scratch *[]byte) ([]byte, error) {
	if bytes.IndexByte(raw, '\\') == -1 {
		return raw, nil
	}
	unescaped, err := jsonparser.Unescape(raw, (*scratch)[:0])
	if err != nil {
		return nil, err
	}
	*scratch = unescaped[:0]
	return unescaped, nil
}

func parseColumnJSONParserBool(raw jsonParserIndexValue) (bool, error) {
	if raw.valueType != jsonparser.Boolean {
		return false, fmt.Errorf("expected bool got %s", raw.valueType)
	}
	if len(raw.raw) == 4 && string(raw.raw) == "true" {
		return true, nil
	}
	if len(raw.raw) == 5 && string(raw.raw) == "false" {
		return false, nil
	}
	return false, fmt.Errorf("invalid bool literal %q", string(raw.raw))
}

func parseColumnJSONParserInt64(raw jsonParserIndexValue) (int64, error) {
	if raw.valueType != jsonparser.Number {
		return 0, fmt.Errorf("expected int64 number got %s", raw.valueType)
	}
	return parseColumnJSONParserSignedBytes(raw.raw)
}

func parseColumnJSONParserSignedScalar(raw jsonParserIndexValue, label string, minValue, maxValue int64) (int64, error) {
	if raw.valueType != jsonparser.Number {
		return 0, fmt.Errorf("expected %s integer got %s", label, raw.valueType)
	}
	v, err := parseColumnJSONParserSignedBytes(raw.raw)
	if err != nil {
		return 0, err
	}
	if v < minValue || v > maxValue {
		return 0, fmt.Errorf("%s=%d outside range [%d,%d]", label, v, minValue, maxValue)
	}
	return v, nil
}

func parseColumnJSONParserSignedBytes(b []byte) (int64, error) {
	if len(b) == 0 {
		return strconv.ParseInt("", 10, 64)
	}
	neg := false
	digits := b
	if digits[0] == '-' {
		neg = true
		digits = digits[1:]
	}
	if len(digits) > 0 && len(digits) <= 18 {
		var n int64
		for _, c := range digits {
			d := c - '0'
			if d > 9 {
				return strconv.ParseInt(string(b), 10, 64)
			}
			n = n*10 + int64(d)
		}
		if neg {
			n = -n
		}
		return n, nil
	}
	return strconv.ParseInt(string(b), 10, 64)
}

func parseColumnJSONParserUnsignedScalar(raw jsonParserIndexValue, label string, maxValue uint64) (uint64, error) {
	if raw.valueType != jsonparser.Number {
		return 0, fmt.Errorf("expected %s integer got %s", label, raw.valueType)
	}
	b := raw.raw
	if len(b) > 0 && len(b) <= 19 {
		var v uint64
		fastOK := true
		for _, c := range b {
			d := c - '0'
			if d > 9 {
				fastOK = false
				break
			}
			v = v*10 + uint64(d)
		}
		if fastOK {
			if v > maxValue {
				return 0, fmt.Errorf("%s=%d outside range [0,%d]", label, v, maxValue)
			}
			return v, nil
		}
	}
	v, err := strconv.ParseUint(string(b), 10, 64)
	if err != nil {
		return 0, err
	}
	if v > maxValue {
		return 0, fmt.Errorf("%s=%d outside range [0,%d]", label, v, maxValue)
	}
	return v, nil
}

func scanColumnJSONFloat(b []byte) (neg bool, mant uint64, exp10 int, fastOK bool, err error) {
	n := len(b)
	if n == 0 {
		return false, 0, 0, false, errors.New("empty JSON number")
	}
	i := 0
	if b[i] == '-' {
		neg = true
		i++
		if i >= n {
			return false, 0, 0, false, errors.New("invalid JSON number")
		}
	}
	fastOK = true
	c := b[i]
	if c == '0' {
		i++
		if i < n && b[i] >= '0' && b[i] <= '9' {
			return false, 0, 0, false, errors.New("invalid leading zero in JSON number")
		}
	} else if c >= '1' && c <= '9' {
		for i < n {
			d := b[i] - '0'
			if d > 9 {
				break
			}
			if fastOK {
				mant = mant*10 + uint64(d)
				if mant > columnJSONMaxExactFloat64Mantissa {
					fastOK = false
				}
			}
			i++
		}
	} else {
		return false, 0, 0, false, errors.New("invalid JSON number")
	}

	if i < n && b[i] == '.' {
		i++
		if i >= n || b[i] < '0' || b[i] > '9' {
			return false, 0, 0, false, errors.New("invalid decimal fraction in JSON number")
		}
		for i < n {
			d := b[i] - '0'
			if d > 9 {
				break
			}
			if fastOK {
				if mant != 0 || d != 0 {
					mant = mant*10 + uint64(d)
					if mant > columnJSONMaxExactFloat64Mantissa {
						fastOK = false
					}
				}
				exp10--
				if exp10 < -1000 {
					fastOK = false
				}
			}
			i++
		}
	}

	if i < n && (b[i] == 'e' || b[i] == 'E') {
		i++
		expNeg := false
		if i < n && (b[i] == '+' || b[i] == '-') {
			expNeg = b[i] == '-'
			i++
		}
		if i >= n || b[i] < '0' || b[i] > '9' {
			return false, 0, 0, false, errors.New("invalid exponent in JSON number")
		}
		eVal := 0
		for i < n {
			d := b[i] - '0'
			if d > 9 {
				break
			}
			if eVal < 1000 {
				eVal = eVal*10 + int(d)
			} else {
				fastOK = false
			}
			i++
		}
		if fastOK {
			if expNeg {
				exp10 -= eVal
			} else {
				exp10 += eVal
			}
		}
	}

	if i != n {
		return false, 0, 0, false, errors.New("invalid JSON number syntax")
	}
	return neg, mant, exp10, fastOK, nil
}

func parseColumnJSONParserDouble(raw jsonParserIndexValue) (float64, error) {
	if raw.valueType != jsonparser.Number {
		return 0, fmt.Errorf("expected double number got %s", raw.valueType)
	}
	b := raw.raw
	neg, mant, exp10, fastOK, err := scanColumnJSONFloat(b)
	if err != nil {
		return 0, err
	}
	if fastOK && exp10 >= -22 && exp10 <= 22 {
		if mant == 0 {
			if neg {
				return math.Float64frombits(0x8000000000000000), nil
			}
			return 0, nil
		}
		d64 := float64(mant)
		if exp10 > 0 {
			d64 *= columnJSONPow10Float64[exp10]
		} else if exp10 < 0 {
			d64 /= columnJSONPow10Float64[-exp10]
		}
		if neg {
			d64 = -d64
		}
		return d64, nil
	}
	v, err := strconv.ParseFloat(unsafe.String(&b[0], len(b)), 64)
	if err != nil {
		_, err = strconv.ParseFloat(string(b), 64)
		return 0, err
	}
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, errors.New("double value is not finite")
	}
	return v, nil
}

func parseColumnJSONParserFloat32(raw jsonParserIndexValue) (float32, error) {
	if raw.valueType != jsonparser.Number {
		return 0, fmt.Errorf("expected float32 number got %s", raw.valueType)
	}
	b := raw.raw
	neg, mant, exp10, fastOK, err := scanColumnJSONFloat(b)
	if err != nil {
		return 0, err
	}
	if fastOK && exp10 >= -22 && exp10 <= 22 {
		if mant == 0 {
			if neg {
				return math.Float32frombits(0x80000000), nil
			}
			return 0, nil
		}
		d64 := float64(mant)
		if exp10 > 0 {
			d64 *= columnJSONPow10Float64[exp10]
		} else if exp10 < 0 {
			d64 /= columnJSONPow10Float64[-exp10]
		}
		if d64 >= columnJSONMinNormalFloat32AsF64 && d64 <= columnJSONMaxFiniteFloat32AsF64 {
			// Avoid double-rounding if d64 is within 2 ULPs of a float32 midpoint.
			low := math.Float64bits(d64) & 0x1fffffff
			if low < 0x0ffffffe || low > 0x10000002 {
				v := float32(d64)
				if neg {
					v = -v
				}
				return v, nil
			}
		}
	}
	v64, err := strconv.ParseFloat(unsafe.String(&b[0], len(b)), 32)
	if err != nil {
		_, err = strconv.ParseFloat(string(b), 32)
		return 0, err
	}
	f := float32(v64)
	if math.IsNaN(float64(f)) || math.IsInf(float64(f), 0) {
		return 0, errors.New("float32 value is not finite")
	}
	return f, nil
}

var columnJSONCommaSep = []byte{','}

func parseColumnJSONParserBytes(raw jsonParserIndexValue) ([]byte, error) {
	if raw.valueType != jsonparser.Array {
		return nil, fmt.Errorf("expected bytes array got %s", raw.valueType)
	}
	b := raw.raw
	n := len(b)
	i := 0
	for i < n && isJSONWhitespaceByte(b[i]) {
		i++
	}
	if i >= n || b[i] != '[' {
		return nil, errors.New("expected bytes array")
	}
	i++
	for i < n && isJSONWhitespaceByte(b[i]) {
		i++
	}
	if i < n && b[i] == ']' {
		i++
		for i < n && isJSONWhitespaceByte(b[i]) {
			i++
		}
		if i != n {
			return nil, errors.New("bytes: trailing data after array")
		}
		return []byte{}, nil
	}

	capHint := bytes.Count(b[i:], columnJSONCommaSep) + 1
	if maxPossible := (n - i + 1) / 2; capHint > maxPossible {
		capHint = maxPossible
	}
	out := make([]byte, 0, capHint)
	for idx := 0; ; idx++ {
		for i < n && isJSONWhitespaceByte(b[i]) {
			i++
		}
		if i >= n {
			return nil, fmt.Errorf("bytes[%d]: unexpected end of array", idx)
		}
		tokStart := i
		c := b[i]
		if c == '0' {
			i++
			if i < n && (isJSONWhitespaceByte(b[i]) || b[i] == ',' || b[i] == ']') {
				out = append(out, 0)
			} else if i < n && b[i] >= '0' && b[i] <= '9' {
				return nil, fmt.Errorf("bytes[%d]: invalid leading zero", idx)
			} else {
				for i < n && !isJSONWhitespaceByte(b[i]) && b[i] != ',' && b[i] != ']' {
					i++
				}
				if _, err := strconv.ParseInt(string(b[tokStart:i]), 10, 64); err != nil {
					return nil, fmt.Errorf("bytes[%d]: %w", idx, err)
				}
				return nil, fmt.Errorf("bytes[%d]: invalid integer syntax", idx)
			}
		} else if c >= '1' && c <= '9' {
			v := int(c - '0')
			i++
			if i < n && b[i] >= '0' && b[i] <= '9' {
				v = v*10 + int(b[i]-'0')
				i++
				if i < n && b[i] >= '0' && b[i] <= '9' {
					v = v*10 + int(b[i]-'0')
					i++
				}
			}
			if i < n && (isJSONWhitespaceByte(b[i]) || b[i] == ',' || b[i] == ']') {
				if v > 255 {
					return nil, fmt.Errorf("bytes[%d]=%d outside byte range", idx, v)
				}
				out = append(out, byte(v))
			} else {
				for i < n && !isJSONWhitespaceByte(b[i]) && b[i] != ',' && b[i] != ']' {
					i++
				}
				parsed, err := strconv.ParseInt(string(b[tokStart:i]), 10, 64)
				if err != nil {
					return nil, fmt.Errorf("bytes[%d]: %w", idx, err)
				}
				if parsed < 0 || parsed > 255 {
					return nil, fmt.Errorf("bytes[%d]=%d outside byte range", idx, parsed)
				}
				out = append(out, byte(parsed))
			}
		} else if c == '-' {
			for i < n && !isJSONWhitespaceByte(b[i]) && b[i] != ',' && b[i] != ']' {
				i++
			}
			if i-tokStart >= 3 && b[tokStart+1] == '0' && b[tokStart+2] >= '0' && b[tokStart+2] <= '9' {
				return nil, fmt.Errorf("bytes[%d]: invalid leading zero", idx)
			}
			parsed, err := strconv.ParseInt(string(b[tokStart:i]), 10, 64)
			if err != nil {
				return nil, fmt.Errorf("bytes[%d]: %w", idx, err)
			}
			if parsed < 0 || parsed > 255 {
				return nil, fmt.Errorf("bytes[%d]=%d outside byte range", idx, parsed)
			}
			out = append(out, byte(parsed))
		} else {
			return nil, fmt.Errorf("bytes[%d] expected integer", idx)
		}

		for i < n && isJSONWhitespaceByte(b[i]) {
			i++
		}
		if i >= n {
			return nil, fmt.Errorf("bytes[%d]: unexpected end of array", idx)
		}
		if b[i] == ',' {
			i++
			continue
		}
		if b[i] == ']' {
			i++
			for i < n && isJSONWhitespaceByte(b[i]) {
				i++
			}
			if i != n {
				return nil, errors.New("bytes: trailing data after array")
			}
			return out, nil
		}
		return nil, fmt.Errorf("bytes[%d]: unexpected byte %q", idx, b[i])
	}
}

// Exact powers of 10 in IEEE-754 float64 (5^22 < 2^53).
var columnJSONPow10Float64 = [23]float64{
	1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10,
	1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20,
	1e21, 1e22,
}

const (
	columnJSONMaxExactFloat64Mantissa = (uint64(1) << 53) - 1
	columnJSONMinNormalFloat32AsF64   = 0x1p-126
	columnJSONMaxFiniteFloat32AsF64   = float64(math.MaxFloat32)
)

func isJSONWhitespaceByte(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}

func convertColumnJSONParserFloat32Vector(raw jsonParserIndexValue, dims int) ([]float32, error) {
	if raw.valueType != jsonparser.Array {
		return nil, fmt.Errorf("expected float32_vector array got %s", raw.valueType)
	}
	if dims <= 0 {
		return nil, fmt.Errorf("invalid float32_vector dims %d", dims)
	}
	return parseJSONFloat32VectorFast(raw.raw, dims)
}

// parseJSONFloat32VectorFast scans a JSON array of numbers directly into a
// pre-allocated []float32 without per-element allocations or callback overhead.
// All standard decimal numbers with mantissa <= (1<<24)-1 and exponent in
// [-10, 10] are converted with a single exact-operand IEEE-754 float32
// multiply/divide (bit-exact with strconv.ParseFloat(..., 32)); all other valid
// JSON numbers fall back to zero-alloc strconv.ParseFloat via unsafe.String.
func parseJSONFloat32VectorFast(b []byte, dims int) ([]float32, error) {
	n := len(b)
	i := 0
	for i < n && isJSONWhitespaceByte(b[i]) {
		i++
	}
	if i >= n || b[i] != '[' {
		return nil, fmt.Errorf("expected float32_vector array")
	}
	i++
	for i < n && isJSONWhitespaceByte(b[i]) {
		i++
	}
	if i < n && b[i] == ']' {
		i++
		for i < n && isJSONWhitespaceByte(b[i]) {
			i++
		}
		if i != n {
			return nil, fmt.Errorf("float32_vector: trailing data after array")
		}
		return nil, fmt.Errorf("float32_vector length=0 want dims=%d", dims)
	}

	out := make([]float32, dims)
	for idx := 0; ; idx++ {
		for i < n && isJSONWhitespaceByte(b[i]) {
			i++
		}
		if i >= n {
			return nil, fmt.Errorf("float32_vector[%d]: unexpected end of array", idx)
		}
		numStart := i
		neg := false
		if b[i] == '-' {
			neg = true
			i++
		}
		if i >= n {
			return nil, fmt.Errorf("float32_vector[%d] expected number", idx)
		}

		var mant uint64
		fastOK := true
		exp10 := 0

		c := b[i]
		if c == '0' {
			i++
			if i < n && b[i] >= '0' && b[i] <= '9' {
				return nil, fmt.Errorf("float32_vector[%d]: invalid leading zero", idx)
			}
		} else if c >= '1' && c <= '9' {
			for i < n {
				d := b[i] - '0'
				if d > 9 {
					break
				}
				if fastOK {
					mant = mant*10 + uint64(d)
					if mant > columnJSONMaxExactFloat64Mantissa {
						fastOK = false
					}
				}
				i++
			}
		} else {
			return nil, fmt.Errorf("float32_vector[%d] expected number", idx)
		}

		if i < n && b[i] == '.' {
			i++
			if i >= n || b[i] < '0' || b[i] > '9' {
				return nil, fmt.Errorf("float32_vector[%d]: invalid decimal fraction", idx)
			}
			for i < n {
				d := b[i] - '0'
				if d > 9 {
					break
				}
				if fastOK {
					if mant != 0 || d != 0 {
						mant = mant*10 + uint64(d)
						if mant > columnJSONMaxExactFloat64Mantissa {
							fastOK = false
						}
					}
					exp10--
				}
				i++
			}
		}

		if i < n && (b[i] == 'e' || b[i] == 'E') {
			i++
			expNeg := false
			if i < n && (b[i] == '+' || b[i] == '-') {
				expNeg = b[i] == '-'
				i++
			}
			if i >= n || b[i] < '0' || b[i] > '9' {
				return nil, fmt.Errorf("float32_vector[%d]: invalid exponent", idx)
			}
			eVal := 0
			for i < n {
				d := b[i] - '0'
				if d > 9 {
					break
				}
				if eVal < 10000 {
					eVal = eVal*10 + int(d)
				}
				i++
			}
			if expNeg {
				exp10 -= eVal
			} else {
				exp10 += eVal
			}
		}

		numEnd := i
		if i < n && !isJSONWhitespaceByte(b[i]) && b[i] != ',' && b[i] != ']' {
			return nil, fmt.Errorf("float32_vector[%d]: invalid number syntax", idx)
		}

		var v float32
		resolved := false
		if fastOK && exp10 >= -22 && exp10 <= 22 {
			if mant == 0 {
				if neg {
					v = math.Float32frombits(0x80000000)
				}
				resolved = true
			} else {
				d64 := float64(mant)
				if exp10 > 0 {
					d64 *= columnJSONPow10Float64[exp10]
				} else if exp10 < 0 {
					d64 /= columnJSONPow10Float64[-exp10]
				}
				if d64 >= columnJSONMinNormalFloat32AsF64 && d64 <= columnJSONMaxFiniteFloat32AsF64 {
					// Avoid double-rounding if d64 is within 2 ULPs of a float32 midpoint.
					low := math.Float64bits(d64) & 0x1fffffff
					if low < 0x0ffffffe || low > 0x10000002 {
						v = float32(d64)
						if neg {
							v = -v
						}
						resolved = true
					}
				}
			}
		}
		if !resolved {
			v64, err := strconv.ParseFloat(unsafe.String(&b[numStart], numEnd-numStart), 32)
			if err != nil {
				return nil, fmt.Errorf("float32_vector[%d]: %w", idx, err)
			}
			v = float32(v64)
			if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
				return nil, fmt.Errorf("float32_vector[%d]: value is not finite", idx)
			}
		}

		if idx < dims {
			out[idx] = v
		}

		for i < n && isJSONWhitespaceByte(b[i]) {
			i++
		}
		if i >= n {
			return nil, fmt.Errorf("float32_vector[%d]: unexpected end of array", idx)
		}
		if b[i] == ',' {
			i++
			continue
		}
		if b[i] == ']' {
			i++
			for i < n && isJSONWhitespaceByte(b[i]) {
				i++
			}
			if i != n {
				return nil, fmt.Errorf("float32_vector: trailing data after array")
			}
			count := idx + 1
			if count != dims {
				return nil, fmt.Errorf("float32_vector length=%d want dims=%d", count, dims)
			}
			return out, nil
		}
		return nil, fmt.Errorf("float32_vector[%d]: unexpected byte %q", idx, b[i])
	}
}

func lookupColumnJSONPath(obj map[string]any, path string) (any, bool) {
	if path == "" {
		return nil, false
	}
	// Dotted column paths mirror collection/index path semantics: they traverse
	// nested objects and do not address literal top-level keys containing dots.
	if !strings.Contains(path, ".") {
		value, ok := obj[path]
		return value, ok
	}
	parts := strings.Split(path, ".")
	var current any = obj
	for _, part := range parts {
		next, ok := current.(map[string]any)
		if !ok {
			return nil, false
		}
		value, ok := next[part]
		if !ok {
			return nil, false
		}
		current = value
	}
	return current, true
}

func convertColumnDeclaredValue(col ColumnStoreColumn, raw any, exists bool) (columnDeclaredValue, error) {
	value := columnDeclaredValue{Type: col.ValueType, Present: exists}
	if !exists || raw == nil {
		if col.Nullable {
			value.Null = true
			return value, nil
		}
		return columnDeclaredValue{}, errors.New("missing non-null declared value")
	}
	switch col.ValueType {
	case ColumnStoreValueBool:
		v, ok := raw.(bool)
		if !ok {
			return columnDeclaredValue{}, fmt.Errorf("expected bool got %T", raw)
		}
		value.Bool = v
	case ColumnStoreValueInt64:
		n, ok := raw.(json.Number)
		if !ok {
			return columnDeclaredValue{}, fmt.Errorf("expected int64 number got %T", raw)
		}
		v, err := n.Int64()
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Int64 = v
	case ColumnStoreValueFloat32:
		n, ok := raw.(json.Number)
		if !ok {
			return columnDeclaredValue{}, fmt.Errorf("expected float32 number got %T", raw)
		}
		v, err := parseJSONFloat32(n)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Float32 = v
	case ColumnStoreValueDouble:
		n, ok := raw.(json.Number)
		if !ok {
			return columnDeclaredValue{}, fmt.Errorf("expected double number got %T", raw)
		}
		v, err := n.Float64()
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Double = v
	case ColumnStoreValueString:
		v, ok := raw.(string)
		if !ok {
			return columnDeclaredValue{}, fmt.Errorf("expected string got %T", raw)
		}
		value.String = v
	case ColumnStoreValueInt8:
		v, err := convertJSONSignedScalar(raw, "int8", -128, 127)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Int8 = int8(v)
	case ColumnStoreValueUint8:
		v, err := convertJSONUnsignedScalar(raw, "uint8", 1<<8-1)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Uint8 = uint8(v)
	case ColumnStoreValueInt16:
		v, err := convertJSONSignedScalar(raw, "int16", -1<<15, 1<<15-1)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Int16 = int16(v)
	case ColumnStoreValueUint16:
		v, err := convertJSONUnsignedScalar(raw, "uint16", 1<<16-1)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Uint16 = uint16(v)
	case ColumnStoreValueInt32:
		v, err := convertJSONSignedScalar(raw, "int32", -1<<31, 1<<31-1)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Int32 = int32(v)
	case ColumnStoreValueUint32:
		v, err := convertJSONUnsignedScalar(raw, "uint32", 1<<32-1)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Uint32 = uint32(v)
	case ColumnStoreValueUint64:
		v, err := convertJSONUnsignedScalar(raw, "uint64", ^uint64(0))
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Uint64 = v
	case ColumnStoreValueFloat16:
		v, err := convertJSONUnsignedScalar(raw, "float16", 1<<16-1)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Float16 = uint16(v)
	case ColumnStoreValueBFloat16:
		v, err := convertJSONUnsignedScalar(raw, "bfloat16", 1<<16-1)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.BFloat16 = uint16(v)
	case ColumnStoreValueFloat32Vector:
		values, err := convertJSONFloat32Vector(raw, columnStoreFloat32VectorElementsPerRow(col))
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Float32Vector = values
	case ColumnStoreValueUint8Vector, ColumnStoreValueInt8Vector, ColumnStoreValueUint16Vector, ColumnStoreValueInt16Vector, ColumnStoreValueUint32Vector, ColumnStoreValueInt32Vector, ColumnStoreValueUint64Vector, ColumnStoreValueInt64Vector, ColumnStoreValueFloat16Vector, ColumnStoreValueBFloat16Vector, ColumnStoreValueFloat64Vector:
		values, err := convertJSONDenseNumericVector(raw, col)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.DenseNumericVector = values
	case ColumnStoreValueByteVector:
		values, err := convertJSONByteVector(raw, col)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Bytes = values
		value.BytesPerRow = col.BytesPerRow
	case ColumnStoreValuePackedBitVector, ColumnStoreValuePackedUint2Vector, ColumnStoreValuePackedUint4Vector:
		bitsPerElement, _ := columnStorePackedUintVectorBits(col.ValueType)
		values, err := convertJSONPackedUintVector(raw, col)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Bytes = values
		value.ElementsPerRow = col.ElementsPerRow
		value.BitsPerElement = bitsPerElement
	case ColumnStoreValueUint32List:
		values, err := convertJSONUint32List(raw, "uint32_list")
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Uint32List = values
	case ColumnStoreValueBytes:
		values, err := convertJSONBytes(raw)
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.Bytes = values
	case ColumnStoreValueAdjacencyList:
		values, err := convertJSONUint32List(raw, "adjacency_list")
		if err != nil {
			return columnDeclaredValue{}, err
		}
		value.AdjacencyList = values
	default:
		return columnDeclaredValue{}, fmt.Errorf("unsupported declared value type %q", col.ValueType)
	}
	return value, nil
}

func parseJSONFloat32(n json.Number) (float32, error) {
	v, err := strconv.ParseFloat(n.String(), 32)
	if err != nil {
		return 0, err
	}
	f := float32(v)
	if math.IsNaN(float64(f)) || math.IsInf(float64(f), 0) {
		return 0, errors.New("float32 value is not finite")
	}
	return f, nil
}

func convertJSONFloat32Vector(raw any, dims int) ([]float32, error) {
	values, ok := raw.([]any)
	if !ok {
		return nil, fmt.Errorf("expected float32_vector array got %T", raw)
	}
	if dims <= 0 {
		return nil, fmt.Errorf("invalid float32_vector dims %d", dims)
	}
	if len(values) != dims {
		return nil, fmt.Errorf("float32_vector length=%d want dims=%d", len(values), dims)
	}
	out := make([]float32, len(values))
	for i, rawValue := range values {
		n, ok := rawValue.(json.Number)
		if !ok {
			return nil, fmt.Errorf("float32_vector[%d] expected number got %T", i, rawValue)
		}
		v, err := parseJSONFloat32(n)
		if err != nil {
			return nil, fmt.Errorf("float32_vector[%d]: %w", i, err)
		}
		out[i] = v
	}
	return out, nil
}

func convertJSONUint32List(raw any, label string) ([]uint32, error) {
	values, ok := raw.([]any)
	if !ok {
		return nil, fmt.Errorf("expected %s array got %T", label, raw)
	}
	out := make([]uint32, len(values))
	for i, rawValue := range values {
		n, ok := rawValue.(json.Number)
		if !ok {
			return nil, fmt.Errorf("%s[%d] expected integer got %T", label, i, rawValue)
		}
		v, err := n.Int64()
		if err != nil {
			return nil, fmt.Errorf("%s[%d]: %w", label, i, err)
		}
		if v < 0 || v > int64(1<<32-1) {
			return nil, fmt.Errorf("%s[%d]=%d outside uint32 range", label, i, v)
		}
		out[i] = uint32(v)
	}
	return out, nil
}

func convertJSONBytes(raw any) ([]byte, error) {
	values, ok := raw.([]any)
	if !ok {
		return nil, fmt.Errorf("expected bytes array got %T", raw)
	}
	out := make([]byte, len(values))
	for i, rawValue := range values {
		n, ok := rawValue.(json.Number)
		if !ok {
			return nil, fmt.Errorf("bytes[%d] expected integer got %T", i, rawValue)
		}
		v, err := n.Int64()
		if err != nil {
			return nil, fmt.Errorf("bytes[%d]: %w", i, err)
		}
		if v < 0 || v > 255 {
			return nil, fmt.Errorf("bytes[%d]=%d outside byte range", i, v)
		}
		out[i] = byte(v)
	}
	return out, nil
}

type preparedColumnRowAssetImage struct {
	collection     string
	namespace      string
	operation      ColumnPublishOperation
	schemaHash     uint64
	payload        []byte
	identityOffset int
	summary        columnPhysicalAssetSummary
}

func encodePreparedColumnRowAssetImage(input columnPhysicalAssetEncodeInput) (*preparedColumnRowAssetImage, error) {
	for i := range input.Rows {
		if input.Rows[i].Preserved != nil {
			return nil, errors.New("collections: prepared column row asset does not support metadata-only rows")
		}
	}
	input.Generation = 1
	input.PartID = 1
	input.AppliedCommandLSN = 0
	payload, identityOffset, summary, err := encodeColumnPhysicalAssetFromSourceWithIdentityOffset(input, columnDeclaredRowsSource(input.Rows))
	if err != nil {
		return nil, err
	}
	if identityOffset < 0 || identityOffset+24 > len(payload) {
		return nil, errors.New("collections: prepared column row asset invalid identity offset")
	}
	return &preparedColumnRowAssetImage{
		collection:     input.Collection,
		namespace:      input.Namespace,
		operation:      input.Operation,
		schemaHash:     input.SchemaHash,
		payload:        payload,
		identityOffset: identityOffset,
		summary:        summary,
	}, nil
}

func (p *preparedColumnRowAssetImage) matches(collection, namespace string, operation ColumnPublishOperation, schemaHash uint64, rowCount, columnCount int) bool {
	if p == nil {
		return false
	}
	return p.collection == collection &&
		p.namespace == namespace &&
		p.operation == operation &&
		p.schemaHash == schemaHash &&
		p.summary.RowCount == rowCount &&
		p.summary.ColumnCount == columnCount
}

func (p *preparedColumnRowAssetImage) finalize(generation, partID, appliedCommandLSN uint64) ([]byte, columnPhysicalAssetSummary, error) {
	if p == nil || len(p.payload) == 0 {
		return nil, columnPhysicalAssetSummary{}, errors.New("collections: prepared column row asset is empty")
	}
	if generation == 0 || partID == 0 {
		return nil, columnPhysicalAssetSummary{}, errors.New("collections: prepared column row asset missing generation or part_id")
	}
	if p.identityOffset < 0 || p.identityOffset+24 > len(p.payload) {
		return nil, columnPhysicalAssetSummary{}, errors.New("collections: prepared column row asset invalid identity offset")
	}
	binary.BigEndian.PutUint64(p.payload[p.identityOffset:p.identityOffset+8], generation)
	binary.BigEndian.PutUint64(p.payload[p.identityOffset+8:p.identityOffset+16], partID)
	binary.BigEndian.PutUint64(p.payload[p.identityOffset+16:p.identityOffset+24], appliedCommandLSN)
	return p.payload, p.summary, nil
}

func encodeColumnPhysicalAsset(input columnPhysicalAssetEncodeInput) ([]byte, columnPhysicalAssetSummary, error) {
	return encodeColumnPhysicalAssetFromSource(input, columnDeclaredRowsSource(input.Rows))
}

func encodeColumnPhysicalAssetFromSource(input columnPhysicalAssetEncodeInput, rows columnDeclaredRowSource) ([]byte, columnPhysicalAssetSummary, error) {
	payload, _, summary, err := encodeColumnPhysicalAssetFromSourceWithIdentityOffset(input, rows)
	return payload, summary, err
}

func encodeColumnPhysicalAssetFromSourceWithIdentityOffset(input columnPhysicalAssetEncodeInput, rows columnDeclaredRowSource) ([]byte, int, columnPhysicalAssetSummary, error) {
	if input.Collection == "" || input.Namespace == "" || input.Generation == 0 || input.PartID == 0 {
		return nil, 0, columnPhysicalAssetSummary{}, errors.New("collections: column physical asset missing collection, namespace, generation, or part_id")
	}
	if rows == nil {
		return nil, 0, columnPhysicalAssetSummary{}, errors.New("collections: column physical asset missing row source")
	}
	if !isSupportedColumnPhysicalAssetOperation(input.Operation) {
		return nil, 0, columnPhysicalAssetSummary{}, fmt.Errorf("collections: unsupported column physical asset operation %q", input.Operation)
	}
	rowCount := rows.Len()
	metadataOnly := false
	if rowCount < 0 {
		return nil, 0, columnPhysicalAssetSummary{}, errors.New("collections: column physical asset negative row count")
	}
	for rowIdx := 0; rowIdx < rowCount; rowIdx++ {
		row, err := rows.Row(rowIdx)
		if err != nil {
			return nil, 0, columnPhysicalAssetSummary{}, fmt.Errorf("collections: column physical asset row[%d]: %w", rowIdx, err)
		}
		if rowIdx == 0 {
			metadataOnly = row.Preserved != nil
		}
		if (row.Preserved != nil) != metadataOnly {
			return nil, 0, columnPhysicalAssetSummary{}, errors.New("collections: mixed metadata and ordinary physical rows")
		}
		if metadataOnly {
			if input.Operation != ColumnPublishOperationUpdate || row.Deleted {
				return nil, 0, columnPhysicalAssetSummary{}, errors.New("collections: metadata rows require update operation")
			}
			if err := validateColumnPreservedRow(row.ID, *row.Preserved, input.Generation, input.AppliedCommandLSN); err != nil {
				return nil, 0, columnPhysicalAssetSummary{}, err
			}
		}
		switch input.Operation {
		case ColumnPublishOperationInsert, ColumnPublishOperationUpdate:
			if row.Deleted {
				return nil, 0, columnPhysicalAssetSummary{}, fmt.Errorf("collections: column physical asset %s row[%d] is marked deleted", input.Operation, rowIdx)
			}
			if len(row.Values) != len(input.Columns) {
				return nil, 0, columnPhysicalAssetSummary{}, fmt.Errorf("collections: column physical asset row[%d] values=%d columns=%d", rowIdx, len(row.Values), len(input.Columns))
			}
			for colIdx, value := range row.Values {
				if metadataOnly && !columnMetadataStoredColumn(input.Columns[colIdx]) {
					continue
				}
				if !value.Present && !value.Null {
					return nil, 0, columnPhysicalAssetSummary{}, fmt.Errorf("collections: column physical asset row[%d] column[%d] absent value is not null", rowIdx, colIdx)
				}
				if value.Type != input.Columns[colIdx].ValueType {
					return nil, 0, columnPhysicalAssetSummary{}, fmt.Errorf("collections: column physical asset row[%d] column[%d] type=%q want %q", rowIdx, colIdx, value.Type, input.Columns[colIdx].ValueType)
				}
				if !value.Present && !input.Columns[colIdx].Nullable {
					return nil, 0, columnPhysicalAssetSummary{}, fmt.Errorf("collections: column physical asset row[%d] column[%d] is absent but column is not nullable", rowIdx, colIdx)
				}
				if value.Null && !input.Columns[colIdx].Nullable {
					return nil, 0, columnPhysicalAssetSummary{}, fmt.Errorf("collections: column physical asset row[%d] column[%d] is null but column is not nullable", rowIdx, colIdx)
				}
				if !value.Null && value.Present {
					if err := validateColumnDeclaredPhysicalValueShape(input.Columns[colIdx], value); err != nil {
						return nil, 0, columnPhysicalAssetSummary{}, fmt.Errorf("collections: column physical asset row[%d] column[%d]: %w", rowIdx, colIdx, err)
					}
				}
			}
		case ColumnPublishOperationDelete:
			if !row.Deleted {
				return nil, 0, columnPhysicalAssetSummary{}, fmt.Errorf("collections: column physical asset delete row[%d] is not marked deleted", rowIdx)
			}
			if len(row.Values) != 0 {
				return nil, 0, columnPhysicalAssetSummary{}, fmt.Errorf("collections: column physical asset delete row[%d] values=%d want 0", rowIdx, len(row.Values))
			}
		default:
			return nil, 0, columnPhysicalAssetSummary{}, fmt.Errorf("collections: unsupported column physical asset operation %q", input.Operation)
		}
	}
	var b bytes.Buffer
	denseIDBase, useDenseIDRows, err := columnPhysicalAssetDenseBigEndianUint64RangeBaseFromSource(input, rows)
	if err != nil {
		return nil, 0, columnPhysicalAssetSummary{}, err
	}
	fixedIDWidth, useFixedIDRows, err := columnPhysicalAssetFixedIDRowEncodingWidthFromSource(input, rows)
	if err != nil {
		return nil, 0, columnPhysicalAssetSummary{}, err
	}
	version, err := columnPhysicalAssetVersionForColumns(input.Columns)
	if err != nil {
		return nil, 0, columnPhysicalAssetSummary{}, err
	}
	var (
		useFixedIDBlocksZSTD bool
		fixedIDBlockRows     int
		fixedIDBlockEndOffs  []uint64
		fixedIDBlockPayload  []byte
	)
	if metadataOnly {
		version = columnPhysicalAssetVersionV9
		useDenseIDRows, useFixedIDRows = false, false
	} else if useDenseIDRows {
		version = columnPhysicalAssetVersionV8
	} else if useFixedIDRows {
		fixedIDBlockRows, fixedIDBlockEndOffs, fixedIDBlockPayload, useFixedIDBlocksZSTD, err = encodeColumnPhysicalAssetFixedIDBlocksZSTDFromSource(rows, rowCount, fixedIDWidth)
		if err != nil {
			return nil, 0, columnPhysicalAssetSummary{}, err
		}
		if useFixedIDBlocksZSTD {
			version = columnPhysicalAssetVersionV10
		} else {
			version = columnPhysicalAssetVersionV7
		}
	}
	writeManifestUint32(&b, columnPhysicalAssetMagic)
	writeManifestUint16(&b, version)
	writeManifestString(&b, input.Collection)
	writeManifestString(&b, input.Namespace)
	identityOffset := b.Len()
	writeManifestUint64(&b, input.Generation)
	writeManifestUint64(&b, input.PartID)
	writeManifestUint64(&b, input.AppliedCommandLSN)
	writeManifestString(&b, string(input.Operation))
	writeManifestUint64(&b, input.SchemaHash)
	writeManifestUint64(&b, uint64(len(input.Columns)))
	writeManifestUint64(&b, uint64(rowCount))
	for _, col := range input.Columns {
		writeManifestString(&b, col.Name)
		writeManifestString(&b, col.Path)
		writeManifestString(&b, string(col.ValueType))
		writeManifestBool(&b, col.Nullable)
		writeManifestBool(&b, col.Dictionary)
		writeManifestUint64(&b, uint64(col.VectorDims))
		if version >= columnPhysicalAssetVersionV6 {
			writeManifestUint64(&b, uint64(col.ElementsPerRow))
		}
		if version >= columnPhysicalAssetVersionV5 {
			writeManifestString(&b, string(col.FixedWidthEncoding))
		}
	}
	if useDenseIDRows {
		writeManifestString(&b, columnPhysicalAssetRowEncodingDenseIDRange)
		writeManifestUint64(&b, denseIDBase)
		payload := b.Bytes()
		return payload, identityOffset, columnPhysicalAssetSummary{
			RowCount:     rowCount,
			ColumnCount:  len(input.Columns),
			PayloadBytes: int64(len(payload)),
		}, nil
	}
	if useFixedIDBlocksZSTD {
		writeManifestString(&b, columnPhysicalAssetRowEncodingFixedIDBlocksZSTD)
		writeManifestUint64(&b, uint64(fixedIDWidth))
		writeManifestUint64(&b, uint64(fixedIDBlockRows))
		writeManifestUint64(&b, uint64(len(fixedIDBlockEndOffs)))
		for _, endOff := range fixedIDBlockEndOffs {
			writeManifestUint64(&b, endOff)
		}
		_, _ = b.Write(fixedIDBlockPayload)
		payload := b.Bytes()
		return payload, identityOffset, columnPhysicalAssetSummary{
			RowCount:     rowCount,
			ColumnCount:  len(input.Columns),
			PayloadBytes: int64(len(payload)),
		}, nil
	}
	if useFixedIDRows {
		writeManifestString(&b, columnPhysicalAssetRowEncodingFixedID)
		writeManifestUint64(&b, uint64(fixedIDWidth))
		for rowIdx := 0; rowIdx < rowCount; rowIdx++ {
			row, err := rows.Row(rowIdx)
			if err != nil {
				return nil, 0, columnPhysicalAssetSummary{}, fmt.Errorf("collections: column physical asset row[%d]: %w", rowIdx, err)
			}
			_, _ = b.Write(row.ID)
		}
		payload := b.Bytes()
		return payload, identityOffset, columnPhysicalAssetSummary{
			RowCount:     rowCount,
			ColumnCount:  len(input.Columns),
			PayloadBytes: int64(len(payload)),
		}, nil
	}
	for rowIdx := 0; rowIdx < rowCount; rowIdx++ {
		row, err := rows.Row(rowIdx)
		if err != nil {
			return nil, 0, columnPhysicalAssetSummary{}, fmt.Errorf("collections: column physical asset row[%d]: %w", rowIdx, err)
		}
		writeManifestBytes(&b, row.ID)
		writeManifestBool(&b, row.Deleted)
		if metadataOnly {
			writeColumnPreservedRow(&b, *row.Preserved)
		}
		if row.Deleted {
			continue
		}
		for colIdx, value := range row.Values {
			col := input.Columns[colIdx]
			if metadataOnly && !columnMetadataStoredColumn(col) {
				continue
			}
			writeManifestString(&b, string(value.Type))
			writeManifestBool(&b, value.Null)
			writeManifestBool(&b, columnDeclaredValuePresentForEncode(value))
			if !columnDeclaredValuePresentForEncode(value) {
				continue
			}
			if value.Null {
				continue
			}
			switch value.Type {
			case ColumnStoreValueBool:
				writeManifestBool(&b, value.Bool)
			case ColumnStoreValueInt64:
				writeManifestUint64(&b, uint64(value.Int64))
			case ColumnStoreValueFloat32:
				writeManifestUint32(&b, math.Float32bits(value.Float32))
			case ColumnStoreValueDouble:
				writeManifestUint64(&b, math.Float64bits(value.Double))
			case ColumnStoreValueString:
				writeManifestString(&b, value.String)
			case ColumnStoreValueInt8:
				writeManifestUint8(&b, uint8(value.Int8))
			case ColumnStoreValueUint8:
				writeManifestUint8(&b, value.Uint8)
			case ColumnStoreValueInt16:
				writeManifestUint16(&b, uint16(value.Int16))
			case ColumnStoreValueUint16:
				writeManifestUint16(&b, value.Uint16)
			case ColumnStoreValueInt32:
				writeManifestUint32(&b, uint32(value.Int32))
			case ColumnStoreValueUint32:
				writeManifestUint32(&b, value.Uint32)
			case ColumnStoreValueUint64:
				writeManifestUint64(&b, value.Uint64)
			case ColumnStoreValueFloat16:
				writeManifestUint16(&b, value.Float16)
			case ColumnStoreValueBFloat16:
				writeManifestUint16(&b, value.BFloat16)
			case ColumnStoreValueFloat32Vector:
				if err := writeManifestFloat32SliceWithEncoding(&b, value.Float32Vector, col.FixedWidthEncoding); err != nil {
					return nil, 0, columnPhysicalAssetSummary{}, fmt.Errorf("collections: column physical asset row value column[%d] float32_vector: %w", colIdx, err)
				}
			case ColumnStoreValueUint8Vector, ColumnStoreValueInt8Vector, ColumnStoreValueUint16Vector, ColumnStoreValueInt16Vector, ColumnStoreValueUint32Vector, ColumnStoreValueInt32Vector, ColumnStoreValueUint64Vector, ColumnStoreValueInt64Vector, ColumnStoreValueFloat16Vector, ColumnStoreValueBFloat16Vector, ColumnStoreValueFloat64Vector:
				writeManifestBytes(&b, value.DenseNumericVector)
			case ColumnStoreValueUint32List:
				if err := writeManifestUint32SliceWithEncoding(&b, value.Uint32List, col.FixedWidthEncoding); err != nil {
					return nil, 0, columnPhysicalAssetSummary{}, fmt.Errorf("collections: column physical asset row value column[%d] uint32_list: %w", colIdx, err)
				}
			case ColumnStoreValueAdjacencyList:
				if err := writeManifestUint32SliceWithEncoding(&b, value.AdjacencyList, col.FixedWidthEncoding); err != nil {
					return nil, 0, columnPhysicalAssetSummary{}, fmt.Errorf("collections: column physical asset row value column[%d] adjacency_list: %w", colIdx, err)
				}
			default:
				return nil, 0, columnPhysicalAssetSummary{}, fmt.Errorf("collections: unsupported column physical value type %q", value.Type)
			}
		}
	}
	payload := b.Bytes()
	return payload, identityOffset, columnPhysicalAssetSummary{
		RowCount:     rowCount,
		ColumnCount:  len(input.Columns),
		PayloadBytes: int64(len(payload)),
	}, nil
}

func decodeColumnPhysicalAsset(raw []byte) (columnPhysicalAsset, error) {
	cur := manifestCursor{raw: raw}
	if magic := cur.u32(); magic != columnPhysicalAssetMagic {
		return columnPhysicalAsset{}, fmt.Errorf("collections: bad column physical asset magic=0x%08x", magic)
	}
	version := cur.u16()
	if !isSupportedColumnPhysicalAssetVersion(version) {
		return columnPhysicalAsset{}, fmt.Errorf("collections: unsupported column physical asset version=%d", version)
	}
	header := columnPhysicalAssetHeader{
		Collection:        cur.string(),
		Namespace:         cur.string(),
		Generation:        cur.u64(),
		PartID:            cur.u64(),
		AppliedCommandLSN: cur.u64(),
		Operation:         ColumnPublishOperation(cur.string()),
		SchemaHash:        cur.u64(),
	}
	columnCount := cur.u64()
	rowCount := cur.u64()
	if err := cur.err; err != nil {
		return columnPhysicalAsset{}, err
	}
	if columnCount > uint64(maxCollectionInt) || rowCount > uint64(maxCollectionInt) {
		return columnPhysicalAsset{}, errors.New("collections: column physical asset dimensions overflow int")
	}
	header.ColumnCount = int(columnCount)
	header.RowCount = int(rowCount)
	if version == columnPhysicalAssetVersionV9 && (columnCount > uint64(len(raw)-cur.pos)/2 || rowCount > uint64(len(raw)-cur.pos)/41) {
		return columnPhysicalAsset{}, errors.New("collections: metadata row counts exceed payload")
	}
	if isColumnPhysicalAssetEncodedIDVersion(version) && columnCount != 0 {
		return columnPhysicalAsset{}, fmt.Errorf("collections: column physical asset version=%d requires zero columns", version)
	}
	asset := columnPhysicalAsset{
		Header:  header,
		Columns: make([]ColumnStoreColumn, int(columnCount)),
	}
	if !isColumnPhysicalAssetEncodedIDVersion(version) {
		asset.Rows = make([]columnDeclaredRow, 0, int(rowCount))
	}
	for i := range asset.Columns {
		asset.Columns[i] = ColumnStoreColumn{
			Name:       cur.string(),
			Path:       cur.string(),
			ValueType:  ColumnStoreValueType(cur.string()),
			Nullable:   cur.bool(),
			Dictionary: cur.bool(),
		}
		if version >= columnPhysicalAssetVersionV4 {
			vectorDims := cur.u64()
			if vectorDims > uint64(maxCollectionInt) {
				return columnPhysicalAsset{}, errors.New("collections: column physical asset vector_dims overflow int")
			}
			asset.Columns[i].VectorDims = int(vectorDims)
		}
		if version >= columnPhysicalAssetVersionV6 {
			elementsPerRow := cur.u64()
			if elementsPerRow > uint64(maxCollectionInt) {
				return columnPhysicalAsset{}, errors.New("collections: column physical asset elements_per_row overflow int")
			}
			asset.Columns[i].ElementsPerRow = int(elementsPerRow)
		}
		if version >= columnPhysicalAssetVersionV5 {
			asset.Columns[i].FixedWidthEncoding = ColumnFixedWidthEncoding(cur.string())
			if _, err := normalizeColumnFixedWidthEncoding(asset.Columns[i].FixedWidthEncoding); err != nil {
				return columnPhysicalAsset{}, fmt.Errorf("collections: column physical asset column[%d] fixed_width_encoding: %w", i, err)
			}
			if asset.Columns[i].FixedWidthEncoding != ColumnFixedWidthEncodingDefault && !columnStoreValueTypeSupportsFixedWidthEncoding(asset.Columns[i].ValueType) {
				return columnPhysicalAsset{}, fmt.Errorf("collections: column physical asset column[%d] fixed_width_encoding unsupported for value_type %q", i, asset.Columns[i].ValueType)
			}
			if asset.Columns[i].FixedWidthEncoding != ColumnFixedWidthEncodingDefault && columnStoreValueTypeHasScalarFixedWidthPayload(asset.Columns[i].ValueType) {
				return columnPhysicalAsset{}, fmt.Errorf("collections: column physical asset column[%d] scalar fixed_width_encoding for value_type %q is typed_column_part-only", i, asset.Columns[i].ValueType)
			}
		}
	}
	if isColumnPhysicalAssetEncodedIDVersion(version) {
		rowEncoding := cur.string()
		if cur.err != nil {
			return columnPhysicalAsset{}, cur.err
		}
		if err := validateColumnPhysicalAssetEncodedIDVersionEncoding(version, rowEncoding); err != nil {
			return columnPhysicalAsset{}, fmt.Errorf("collections: %w", err)
		}
		if len(asset.Columns) != 0 {
			return columnPhysicalAsset{}, fmt.Errorf("collections: column physical asset row encoding %q requires zero columns", rowEncoding)
		}
		deleted := asset.Header.Operation == ColumnPublishOperationDelete
		if asset.Header.Operation != ColumnPublishOperationInsert && asset.Header.Operation != ColumnPublishOperationUpdate && asset.Header.Operation != ColumnPublishOperationDelete {
			return columnPhysicalAsset{}, fmt.Errorf("collections: unsupported column physical asset operation %q", asset.Header.Operation)
		}
		switch rowEncoding {
		case columnPhysicalAssetRowEncodingFixedID:
			idWidth := cur.u64()
			if cur.err != nil {
				return columnPhysicalAsset{}, cur.err
			}
			if idWidth == 0 || idWidth > uint64(maxCollectionInt) {
				return columnPhysicalAsset{}, fmt.Errorf("collections: column physical asset fixed id width=%d invalid", idWidth)
			}
			if rowCount > 0 && idWidth > uint64(len(raw)-cur.pos)/rowCount {
				return columnPhysicalAsset{}, errors.New("collections: short column physical asset fixed row id block")
			}
			asset.Rows = make([]columnDeclaredRow, 0, int(rowCount))
			for rowIdx := 0; rowIdx < int(rowCount); rowIdx++ {
				if uint64(len(raw)-cur.pos) < idWidth {
					return columnPhysicalAsset{}, errors.New("collections: short column physical asset fixed row id block")
				}
				row := columnDeclaredRow{
					ID:      bytes.Clone(raw[cur.pos : cur.pos+int(idWidth)]),
					Deleted: deleted,
				}
				cur.pos += int(idWidth)
				asset.Rows = append(asset.Rows, row)
			}
		case columnPhysicalAssetRowEncodingDenseIDRange:
			baseID := cur.u64()
			if cur.err != nil {
				return columnPhysicalAsset{}, cur.err
			}
			if rowCount > 0 && baseID > ^uint64(0)-uint64(rowCount-1) {
				return columnPhysicalAsset{}, errors.New("collections: column physical asset dense id range overflows uint64")
			}
			if cur.pos != len(raw) {
				return columnPhysicalAsset{}, errors.New("collections: trailing bytes in column physical asset")
			}
			asset.Rows = make([]columnDeclaredRow, 0, int(rowCount))
			for rowIdx := 0; rowIdx < int(rowCount); rowIdx++ {
				row := columnDeclaredRow{
					ID:      columnPhysicalAssetBigEndianUint64ID(baseID + uint64(rowIdx)),
					Deleted: deleted,
				}
				asset.Rows = append(asset.Rows, row)
			}
		case columnPhysicalAssetRowEncodingFixedIDBlocksZSTD:
			meta, _, err := parseColumnPhysicalAssetFixedIDBlocksMeta(&cur, int(rowCount), int64(len(raw)))
			if err != nil {
				return columnPhysicalAsset{}, fmt.Errorf("collections: %w", err)
			}
			idArena, err := decodeColumnPhysicalFixedIDBlocksIntoArena(nil, raw, meta)
			if err != nil {
				return columnPhysicalAsset{}, fmt.Errorf("collections: %w", err)
			}
			asset.Rows = make([]columnDeclaredRow, int(rowCount))
			for rowIdx := 0; rowIdx < int(rowCount); rowIdx++ {
				off := rowIdx * meta.IDWidth
				asset.Rows[rowIdx] = columnDeclaredRow{
					ID:      idArena[off : off+meta.IDWidth : off+meta.IDWidth],
					Deleted: deleted,
				}
			}
			cur.pos = len(raw)
		}
		if cur.err != nil {
			return columnPhysicalAsset{}, cur.err
		}
		if cur.pos != len(raw) {
			return columnPhysicalAsset{}, errors.New("collections: trailing bytes in column physical asset")
		}
		return asset, nil
	}
	for rowIdx := 0; rowIdx < int(rowCount); rowIdx++ {
		row := columnDeclaredRow{
			ID:      cur.bytes(),
			Deleted: cur.bool(),
		}
		if version == columnPhysicalAssetVersionV9 {
			row.Preserved = readColumnPreservedRow(&cur, row.ID, header.Generation, header.AppliedCommandLSN, header.Operation, row.Deleted)
		}
		if !row.Deleted {
			row.Values = make([]columnDeclaredValue, int(columnCount))
			for colIdx := 0; colIdx < int(columnCount); colIdx++ {
				if version == columnPhysicalAssetVersionV9 && !columnMetadataStoredColumn(asset.Columns[colIdx]) {
					continue
				}
				value := columnDeclaredValue{
					Type:    ColumnStoreValueType(cur.string()),
					Null:    cur.bool(),
					Present: cur.bool(),
				}
				if !value.Present {
					if !value.Null {
						return columnPhysicalAsset{}, errors.New("collections: column physical asset absent value must be null")
					}
					row.Values[colIdx] = value
					continue
				}
				if !value.Null {
					switch value.Type {
					case ColumnStoreValueBool:
						value.Bool = cur.bool()
					case ColumnStoreValueInt64:
						value.Int64 = int64(cur.u64())
					case ColumnStoreValueFloat32:
						value.Float32 = math.Float32frombits(cur.u32())
					case ColumnStoreValueDouble:
						value.Double = math.Float64frombits(cur.u64())
					case ColumnStoreValueString:
						value.String = cur.string()
					case ColumnStoreValueInt8:
						value.Int8 = int8(cur.u8())
					case ColumnStoreValueUint8:
						value.Uint8 = cur.u8()
					case ColumnStoreValueInt16:
						value.Int16 = int16(cur.u16())
					case ColumnStoreValueUint16:
						value.Uint16 = cur.u16()
					case ColumnStoreValueInt32:
						value.Int32 = int32(cur.u32())
					case ColumnStoreValueUint32:
						value.Uint32 = cur.u32()
					case ColumnStoreValueUint64:
						value.Uint64 = cur.u64()
					case ColumnStoreValueFloat16:
						value.Float16 = cur.u16()
					case ColumnStoreValueBFloat16:
						value.BFloat16 = cur.u16()
					case ColumnStoreValueFloat32Vector:
						if version >= columnPhysicalAssetVersionV4 {
							value.Float32Vector = cur.float32SliceWithExpectedLengthAndEncoding(columnStoreFloat32VectorElementsPerRow(asset.Columns[colIdx]), asset.Columns[colIdx].FixedWidthEncoding)
						} else {
							value.Float32Vector = cur.float32Slice()
						}
					case ColumnStoreValueUint8Vector, ColumnStoreValueInt8Vector, ColumnStoreValueUint16Vector, ColumnStoreValueInt16Vector, ColumnStoreValueUint32Vector, ColumnStoreValueInt32Vector, ColumnStoreValueUint64Vector, ColumnStoreValueInt64Vector, ColumnStoreValueFloat16Vector, ColumnStoreValueBFloat16Vector, ColumnStoreValueFloat64Vector:
						value.DenseNumericVector = cur.denseNumericVectorBytesWithExpectedLength(asset.Columns[colIdx])
					case ColumnStoreValueUint32List:
						value.Uint32List = cur.uint32SliceWithEncoding(asset.Columns[colIdx].FixedWidthEncoding)
					case ColumnStoreValueAdjacencyList:
						value.AdjacencyList = cur.uint32SliceWithEncoding(asset.Columns[colIdx].FixedWidthEncoding)
					default:
						return columnPhysicalAsset{}, fmt.Errorf("collections: unsupported column physical value type %q", value.Type)
					}
				}
				row.Values[colIdx] = value
			}
		}
		asset.Rows = append(asset.Rows, row)
	}
	if cur.err != nil {
		return columnPhysicalAsset{}, cur.err
	}
	if cur.pos != len(raw) {
		return columnPhysicalAsset{}, errors.New("collections: trailing bytes in column physical asset")
	}
	return asset, nil
}

func columnPhysicalAssetColumnMatchesManifestConfig(got, want ColumnStoreColumn) (bool, error) {
	gotOwner, err := columnStoreColumnOwner(got)
	if err != nil {
		return false, fmt.Errorf("decoded owner: %w", err)
	}
	wantOwner, err := columnStoreColumnOwner(want)
	if err != nil {
		return false, fmt.Errorf("manifest owner: %w", err)
	}
	if gotOwner != TypedStorageOwnerRowAsset || wantOwner != TypedStorageOwnerRowAsset {
		return false, nil
	}
	// TCPA row assets predate typed-storage owner metadata and do not encode an
	// owner field. Treat the legacy zero owner and explicit typed_row_asset owner
	// as the same physical schema while still requiring all encoded fields to
	// match exactly.
	got.Owner = ""
	want.Owner = ""
	return got == want, nil
}

func validateColumnPhysicalAssetForManifest(raw []byte, ref ColumnAssetRef, cfg ColumnStoreConfig) error {
	cfg = columnStoreRowAssetConfig(cfg)
	if err := validateColumnAssetRefForPlan(ref); err != nil {
		return err
	}
	encrypted, ok := columnAssetMatchesDecryptedRef(raw, ref)
	if !ok {
		return fmt.Errorf("collections: column physical asset length=%d does not match ref length=%d", len(raw), ref.Length)
	}
	if !encrypted {
		if checksum := page.Checksum(raw); checksum != ref.Checksum {
			return fmt.Errorf("collections: column physical asset checksum=%d does not match ref checksum=%d", checksum, ref.Checksum)
		}
	}
	asset, err := decodeColumnPhysicalAsset(raw)
	if err != nil {
		return err
	}
	if cfg.AssetManager == nil {
		return errors.New("collections: column physical asset validation requires asset manager")
	}
	if asset.Header.Namespace != cfg.AssetManager.Namespace || ref.Namespace != cfg.AssetManager.Namespace {
		return fmt.Errorf("collections: column physical asset namespace=%q ref_namespace=%q want %q", asset.Header.Namespace, ref.Namespace, cfg.AssetManager.Namespace)
	}
	if asset.Header.Generation != ref.Generation {
		return fmt.Errorf("collections: column physical asset generation=%d does not match ref generation=%d", asset.Header.Generation, ref.Generation)
	}
	if asset.Header.PartID != ref.PartID {
		return fmt.Errorf("collections: column physical asset part_id=%d does not match ref part_id=%d", asset.Header.PartID, ref.PartID)
	}
	if asset.Header.SchemaHash != cfg.SchemaHash {
		return fmt.Errorf("collections: column physical asset schema_hash=%d want %d", asset.Header.SchemaHash, cfg.SchemaHash)
	}
	if len(asset.Columns) != len(cfg.Columns) {
		return fmt.Errorf("collections: column physical asset columns=%d want %d", len(asset.Columns), len(cfg.Columns))
	}
	for i := range cfg.Columns {
		match, err := columnPhysicalAssetColumnMatchesManifestConfig(asset.Columns[i], cfg.Columns[i])
		if err != nil {
			return fmt.Errorf("collections: column physical asset column[%d]: %w", i, err)
		}
		if !match {
			return fmt.Errorf("collections: column physical asset column[%d]=%+v want %+v", i, asset.Columns[i], cfg.Columns[i])
		}
	}
	if asset.Header.RowCount != len(asset.Rows) {
		return fmt.Errorf("collections: column physical asset row_count=%d rows=%d", asset.Header.RowCount, len(asset.Rows))
	}
	if !isSupportedColumnPhysicalAssetOperation(asset.Header.Operation) {
		return fmt.Errorf("collections: unsupported column physical asset operation %q", asset.Header.Operation)
	}
	for rowIdx, row := range asset.Rows {
		switch asset.Header.Operation {
		case ColumnPublishOperationInsert, ColumnPublishOperationUpdate:
			if row.Deleted {
				return fmt.Errorf("collections: column physical asset %s row[%d] is marked deleted", asset.Header.Operation, rowIdx)
			}
		case ColumnPublishOperationDelete:
			if !row.Deleted {
				return fmt.Errorf("collections: column physical asset delete row[%d] is not marked deleted", rowIdx)
			}
			if len(row.Values) != 0 {
				return fmt.Errorf("collections: column physical asset delete row[%d] values=%d want 0", rowIdx, len(row.Values))
			}
			continue
		default:
			return fmt.Errorf("collections: unsupported column physical asset operation %q", asset.Header.Operation)
		}
		if len(row.Values) != len(cfg.Columns) {
			return fmt.Errorf("collections: column physical asset row[%d] values=%d want %d", rowIdx, len(row.Values), len(cfg.Columns))
		}
		for colIdx, value := range row.Values {
			if row.Preserved != nil && !columnMetadataStoredColumn(cfg.Columns[colIdx]) {
				continue
			}
			if value.Type != cfg.Columns[colIdx].ValueType {
				return fmt.Errorf("collections: column physical asset row[%d] column[%d] type=%q want %q", rowIdx, colIdx, value.Type, cfg.Columns[colIdx].ValueType)
			}
			if !value.Present && !value.Null {
				return fmt.Errorf("collections: column physical asset row[%d] column[%d] absent value is not null", rowIdx, colIdx)
			}
			if !value.Present && !cfg.Columns[colIdx].Nullable {
				return fmt.Errorf("collections: column physical asset row[%d] column[%d] is absent but column is not nullable", rowIdx, colIdx)
			}
			if value.Null && !cfg.Columns[colIdx].Nullable {
				return fmt.Errorf("collections: column physical asset row[%d] column[%d] is null but column is not nullable", rowIdx, colIdx)
			}
			if !value.Null && value.Present {
				if err := validateColumnDeclaredPhysicalValueShape(cfg.Columns[colIdx], value); err != nil {
					return fmt.Errorf("collections: column physical asset row[%d] column[%d]: %w", rowIdx, colIdx, err)
				}
			}
		}
	}
	return nil
}

func isSupportedColumnPhysicalAssetVersion(version uint16) bool {
	switch version {
	case columnPhysicalAssetVersionV4, columnPhysicalAssetVersionV5, columnPhysicalAssetVersionV6, columnPhysicalAssetVersionV7, columnPhysicalAssetVersionV8, columnPhysicalAssetVersionV9, columnPhysicalAssetVersionV10:
		return true
	default:
		return false
	}
}

func columnPhysicalAssetFixedIDRowEncodingWidth(input columnPhysicalAssetEncodeInput) (int, bool) {
	width, ok, _ := columnPhysicalAssetFixedIDRowEncodingWidthFromSource(input, columnDeclaredRowsSource(input.Rows))
	return width, ok
}

func columnPhysicalAssetFixedIDRowEncodingWidthFromSource(input columnPhysicalAssetEncodeInput, rows columnDeclaredRowSource) (int, bool, error) {
	if len(input.Columns) != 0 || rows.Len() == 0 {
		return 0, false, nil
	}
	if !isSupportedColumnPhysicalAssetOperation(input.Operation) {
		return 0, false, nil
	}
	deleted := input.Operation == ColumnPublishOperationDelete
	first, err := rows.Row(0)
	if err != nil {
		return 0, false, fmt.Errorf("collections: column physical asset row[0]: %w", err)
	}
	width := len(first.ID)
	if width == 0 || first.Deleted != deleted {
		return 0, false, nil
	}
	for i := 1; i < rows.Len(); i++ {
		row, err := rows.Row(i)
		if err != nil {
			return 0, false, fmt.Errorf("collections: column physical asset row[%d]: %w", i, err)
		}
		if len(row.ID) != width || row.Deleted != deleted {
			return 0, false, nil
		}
	}
	return width, true, nil
}

func columnPhysicalAssetDenseBigEndianUint64RangeBase(input columnPhysicalAssetEncodeInput) (uint64, bool) {
	base, ok, _ := columnPhysicalAssetDenseBigEndianUint64RangeBaseFromSource(input, columnDeclaredRowsSource(input.Rows))
	return base, ok
}

func columnPhysicalAssetDenseBigEndianUint64RangeBaseFromSource(input columnPhysicalAssetEncodeInput, rows columnDeclaredRowSource) (uint64, bool, error) {
	if len(input.Columns) != 0 || rows.Len() == 0 {
		return 0, false, nil
	}
	if !isSupportedColumnPhysicalAssetOperation(input.Operation) {
		return 0, false, nil
	}
	deleted := input.Operation == ColumnPublishOperationDelete
	first, err := rows.Row(0)
	if err != nil {
		return 0, false, fmt.Errorf("collections: column physical asset row[0]: %w", err)
	}
	base, ok := columnPhysicalAssetParseBigEndianUint64ID(first.ID)
	if !ok || first.Deleted != deleted {
		return 0, false, nil
	}
	if rows.Len() > 1 && base > ^uint64(0)-uint64(rows.Len()-1) {
		return 0, false, nil
	}
	for i := 1; i < rows.Len(); i++ {
		row, err := rows.Row(i)
		if err != nil {
			return 0, false, fmt.Errorf("collections: column physical asset row[%d]: %w", i, err)
		}
		value, ok := columnPhysicalAssetParseBigEndianUint64ID(row.ID)
		if !ok || row.Deleted != deleted || value != base+uint64(i) {
			return 0, false, nil
		}
	}
	return base, true, nil
}

func columnPhysicalAssetParseBigEndianUint64ID(id []byte) (uint64, bool) {
	if len(id) != 8 {
		return 0, false
	}
	return binary.BigEndian.Uint64(id), true
}

func columnPhysicalAssetBigEndianUint64ID(value uint64) []byte {
	id := make([]byte, 8)
	binary.BigEndian.PutUint64(id, value)
	return id
}

func columnPhysicalAssetVersionForColumns(columns []ColumnStoreColumn) (uint16, error) {
	requiresV5 := false
	requiresV6 := false
	for i, col := range columns {
		encoding, err := normalizeColumnFixedWidthEncoding(col.FixedWidthEncoding)
		if err != nil {
			return 0, fmt.Errorf("collections: column physical asset column[%d] fixed_width_encoding: %w", i, err)
		}
		if col.ElementsPerRow != 0 || columnStoreValueTypeIsDenseNumericVector(col.ValueType) {
			requiresV6 = true
		}
		if encoding != ColumnFixedWidthEncodingDefault {
			if !columnStoreValueTypeSupportsFixedWidthEncoding(col.ValueType) {
				return 0, fmt.Errorf("collections: column physical asset column[%d] fixed_width_encoding unsupported for value_type %q", i, col.ValueType)
			}
			if columnStoreValueTypeHasScalarFixedWidthPayload(col.ValueType) {
				return 0, fmt.Errorf("collections: column physical asset column[%d] scalar fixed_width_encoding for value_type %q is typed_column_part-only", i, col.ValueType)
			}
			requiresV5 = true
		}
	}
	if requiresV6 {
		return columnPhysicalAssetVersionV6, nil
	}
	if requiresV5 {
		return columnPhysicalAssetVersionV5, nil
	}
	return columnPhysicalAssetVersion, nil
}

func validateColumnDeclaredPhysicalValueShape(col ColumnStoreColumn, value columnDeclaredValue) error {
	switch col.ValueType {
	case ColumnStoreValueFloat32Vector:
		dims := columnStoreFloat32VectorElementsPerRow(col)
		if dims <= 0 {
			return fmt.Errorf("float32_vector column has invalid vector_dims/elements_per_row=%d/%d", col.VectorDims, col.ElementsPerRow)
		}
		if len(value.Float32Vector) != dims {
			return fmt.Errorf("float32_vector length=%d want vector_dims=%d", len(value.Float32Vector), dims)
		}
	case ColumnStoreValueUint8Vector, ColumnStoreValueInt8Vector, ColumnStoreValueUint16Vector, ColumnStoreValueInt16Vector, ColumnStoreValueUint32Vector, ColumnStoreValueInt32Vector, ColumnStoreValueUint64Vector, ColumnStoreValueInt64Vector, ColumnStoreValueFloat16Vector, ColumnStoreValueBFloat16Vector, ColumnStoreValueFloat64Vector:
		want, err := columnStoreDenseNumericVectorRowBytes(col)
		if err != nil {
			return err
		}
		if len(value.DenseNumericVector) != want {
			return fmt.Errorf("%s bytes=%d want elements_per_row=%d bytes=%d", col.ValueType, len(value.DenseNumericVector), col.ElementsPerRow, want)
		}
	case ColumnStoreValueUint32List:
		if !value.Present || value.Null {
			return fmt.Errorf("uint32_list is non-null in v1")
		}
	case ColumnStoreValueBytes:
		if !value.Present || value.Null {
			return fmt.Errorf("bytes is non-null in v1")
		}
	case ColumnStoreValueAdjacencyList:
		if col.AdjacencyDegree > 0 && len(value.AdjacencyList) != col.AdjacencyDegree {
			return fmt.Errorf("adjacency_list length=%d want adjacency_degree=%d", len(value.AdjacencyList), col.AdjacencyDegree)
		}
	}
	return nil
}

func columnDeclaredValuePresentForEncode(value columnDeclaredValue) bool {
	return value.Present
}

func isSupportedColumnPhysicalAssetOperation(operation ColumnPublishOperation) bool {
	switch operation {
	case ColumnPublishOperationInsert, ColumnPublishOperationUpdate, ColumnPublishOperationDelete:
		return true
	default:
		return false
	}
}

func writeManifestBool(b *bytes.Buffer, value bool) {
	if value {
		_ = b.WriteByte(1)
		return
	}
	_ = b.WriteByte(0)
}

func writeManifestUint8(b *bytes.Buffer, value uint8) {
	_ = b.WriteByte(value)
}

func writeManifestBytes(b *bytes.Buffer, value []byte) {
	writeManifestUint64(b, uint64(len(value)))
	_, _ = b.Write(value)
}

func writeManifestFloat32Slice(b *bytes.Buffer, values []float32) {
	_ = writeManifestFloat32SliceWithEncoding(b, values, ColumnFixedWidthEncodingDefault)
}

func writeManifestFloat32SliceWithEncoding(b *bytes.Buffer, values []float32, encoding ColumnFixedWidthEncoding) error {
	littleEndian, err := columnFixedWidthEncodingIsLittleEndian(encoding)
	if err != nil {
		return err
	}
	writeManifestUint64(b, uint64(len(values)))
	var buf [4]byte
	if littleEndian {
		for _, value := range values {
			binary.LittleEndian.PutUint32(buf[:], math.Float32bits(value))
			_, _ = b.Write(buf[:])
		}
		return nil
	}
	for _, value := range values {
		binary.BigEndian.PutUint32(buf[:], math.Float32bits(value))
		_, _ = b.Write(buf[:])
	}
	return nil
}

func writeManifestUint32Slice(b *bytes.Buffer, values []uint32) {
	_ = writeManifestUint32SliceWithEncoding(b, values, ColumnFixedWidthEncodingDefault)
}

func writeManifestUint32SliceWithEncoding(b *bytes.Buffer, values []uint32, encoding ColumnFixedWidthEncoding) error {
	littleEndian, err := columnFixedWidthEncodingIsLittleEndian(encoding)
	if err != nil {
		return err
	}
	writeManifestUint64(b, uint64(len(values)))
	var buf [4]byte
	if littleEndian {
		for _, value := range values {
			binary.LittleEndian.PutUint32(buf[:], value)
			_, _ = b.Write(buf[:])
		}
		return nil
	}
	for _, value := range values {
		binary.BigEndian.PutUint32(buf[:], value)
		_, _ = b.Write(buf[:])
	}
	return nil
}

func (c *manifestCursor) bool() bool {
	if c.err != nil {
		return false
	}
	if len(c.raw)-c.pos < 1 {
		c.err = errors.New("collections: short column binary bool")
		return false
	}
	value := c.raw[c.pos] != 0
	c.pos++
	return value
}

func (c *manifestCursor) u8() uint8 {
	if c.err != nil {
		return 0
	}
	if len(c.raw)-c.pos < 1 {
		c.err = errors.New("collections: short column binary uint8")
		return 0
	}
	value := c.raw[c.pos]
	c.pos++
	return value
}

func (c *manifestCursor) bytes() []byte {
	value := c.bytesView()
	if c.err != nil {
		return nil
	}
	return bytes.Clone(value)
}

func (c *manifestCursor) bytesView() []byte {
	if c.err != nil {
		return nil
	}
	n := c.u64()
	if c.err != nil {
		return nil
	}
	if n > uint64(len(c.raw)-c.pos) {
		c.err = errors.New("collections: short column binary bytes")
		return nil
	}
	value := c.raw[c.pos : c.pos+int(n)]
	c.pos += int(n)
	return value
}

func (c *manifestCursor) float32Slice() []float32 {
	n := c.u64()
	if c.err != nil {
		return nil
	}
	return c.float32SliceAfterLength(n)
}

func (c *manifestCursor) float32SliceWithExpectedLength(expected int) []float32 {
	return c.float32SliceWithExpectedLengthAndEncoding(expected, ColumnFixedWidthEncodingDefault)
}

func (c *manifestCursor) float32SliceWithExpectedLengthAndEncoding(expected int, encoding ColumnFixedWidthEncoding) []float32 {
	n := c.u64()
	if c.err != nil {
		return nil
	}
	if expected < 0 || n != uint64(expected) {
		c.err = fmt.Errorf("collections: float32_vector length=%d want vector_dims=%d", n, expected)
		return nil
	}
	return c.float32SliceAfterLengthWithEncoding(n, encoding)
}

func (c *manifestCursor) skipFloat32SliceWithExpectedLength(expected int) uint64 {
	n := c.u64()
	if c.err != nil {
		return 0
	}
	if expected < 0 || n != uint64(expected) {
		c.err = fmt.Errorf("collections: float32_vector length=%d want vector_dims=%d", n, expected)
		return 0
	}
	byteLen, ok := c.fixedWidthSliceByteLen(n, 4, "float32_vector")
	if !ok {
		return 0
	}
	c.pos += int(byteLen)
	return n
}

func (c *manifestCursor) float32SliceAfterLength(n uint64) []float32 {
	return c.float32SliceAfterLengthWithEncoding(n, ColumnFixedWidthEncodingDefault)
}

func (c *manifestCursor) float32SliceAfterLengthWithEncoding(n uint64, encoding ColumnFixedWidthEncoding) []float32 {
	if c.err != nil {
		return nil
	}
	_, ok := c.fixedWidthSliceByteLen(n, 4, "float32_vector")
	if !ok {
		return nil
	}
	littleEndian, err := columnFixedWidthEncodingIsLittleEndian(encoding)
	if err != nil {
		c.err = fmt.Errorf("collections: unsupported fixed_width_encoding %q", encoding)
		return nil
	}
	out := make([]float32, int(n))
	for i := range out {
		var bits uint32
		if littleEndian {
			bits = binary.LittleEndian.Uint32(c.raw[c.pos:])
		} else {
			bits = binary.BigEndian.Uint32(c.raw[c.pos:])
		}
		out[i] = math.Float32frombits(bits)
		c.pos += 4
	}
	return out
}

func (c *manifestCursor) denseNumericVectorBytesWithExpectedLength(col ColumnStoreColumn) []byte {
	value := c.denseNumericVectorBytesViewWithExpectedLength(col)
	if c.err != nil {
		return nil
	}
	return bytes.Clone(value)
}

func (c *manifestCursor) denseNumericVectorBytesViewWithExpectedLength(col ColumnStoreColumn) []byte {
	value := c.bytesView()
	if c.err != nil {
		return nil
	}
	want, err := columnStoreDenseNumericVectorRowBytes(col)
	if err != nil {
		c.err = err
		return nil
	}
	if len(value) != want {
		c.err = fmt.Errorf("collections: %s bytes=%d want elements_per_row=%d bytes=%d", col.ValueType, len(value), col.ElementsPerRow, want)
		return nil
	}
	return value
}

func (c *manifestCursor) skipDenseNumericVectorBytesWithExpectedLength(col ColumnStoreColumn) {
	_ = c.denseNumericVectorBytesViewWithExpectedLength(col)
}

func columnStoreDenseNumericVectorRowBytes(col ColumnStoreColumn) (int, error) {
	width, ok := columnStoreDenseNumericVectorWidth(col.ValueType)
	if !ok {
		return 0, fmt.Errorf("collections: unsupported dense numeric vector value_type=%s", col.ValueType)
	}
	if col.ElementsPerRow <= 0 {
		return 0, fmt.Errorf("collections: %s column has invalid elements_per_row=%d", col.ValueType, col.ElementsPerRow)
	}
	if col.ElementsPerRow > maxCollectionInt/width {
		return 0, fmt.Errorf("collections: %s bytes overflow elements_per_row=%d width=%d", col.ValueType, col.ElementsPerRow, width)
	}
	return col.ElementsPerRow * width, nil
}

func (c *manifestCursor) uint32Slice() []uint32 {
	return c.uint32SliceWithEncoding(ColumnFixedWidthEncodingDefault)
}

func (c *manifestCursor) uint32SliceWithEncoding(encoding ColumnFixedWidthEncoding) []uint32 {
	n := c.u64()
	if c.err != nil {
		return nil
	}
	_, ok := c.fixedWidthSliceByteLen(n, 4, "uint32 slice")
	if !ok {
		return nil
	}
	littleEndian, err := columnFixedWidthEncodingIsLittleEndian(encoding)
	if err != nil {
		c.err = fmt.Errorf("collections: unsupported fixed_width_encoding %q", encoding)
		return nil
	}
	out := make([]uint32, int(n))
	for i := range out {
		if littleEndian {
			out[i] = binary.LittleEndian.Uint32(c.raw[c.pos:])
		} else {
			out[i] = binary.BigEndian.Uint32(c.raw[c.pos:])
		}
		c.pos += 4
	}
	return out
}

func (c *manifestCursor) skipUint32Slice() uint64 {
	n := c.u64()
	if c.err != nil {
		return 0
	}
	byteLen, ok := c.fixedWidthSliceByteLen(n, 4, "uint32 slice")
	if !ok {
		return 0
	}
	c.pos += int(byteLen)
	return n
}

func (c *manifestCursor) fixedWidthSliceByteLen(n uint64, elemBytes uint64, label string) (uint64, bool) {
	if n > uint64(maxCollectionInt) {
		c.err = fmt.Errorf("collections: %s length overflows int", label)
		return 0, false
	}
	if elemBytes == 0 || n > uint64(len(c.raw)-c.pos)/elemBytes {
		c.err = fmt.Errorf("collections: short column binary %s", label)
		return 0, false
	}
	return n * elemBytes, true
}
