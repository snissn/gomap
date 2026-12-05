package collections

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/buger/jsonparser"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/vectorops"
	"github.com/snissn/gomap/TreeDB/internal/workstats"
	"github.com/snissn/gomap/TreeDB/tree"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// VectorMetric selects the exact distance function used by collection vector
// search. Smaller returned distances are better for every metric.
type VectorMetric uint8

const (
	VectorMetricCosine VectorMetric = iota
	VectorMetricL2
	VectorMetricInnerProduct
)

func (m VectorMetric) String() string {
	switch m {
	case VectorMetricCosine:
		return "cosine"
	case VectorMetricL2:
		return "l2"
	case VectorMetricInnerProduct:
		return "inner_product"
	default:
		return fmt.Sprintf("unknown(%d)", m)
	}
}

func (m VectorMetric) MarshalJSON() ([]byte, error) {
	metric, err := normalizeVectorMetric(m)
	if err != nil {
		return nil, err
	}
	return json.Marshal(metric.String())
}

func (m *VectorMetric) UnmarshalJSON(raw []byte) error {
	if m == nil {
		return errors.New("collections: nil vector metric")
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		metric, err := parseVectorMetric(s)
		if err != nil {
			return err
		}
		*m = metric
		return nil
	}
	var n uint8
	if err := json.Unmarshal(raw, &n); err != nil {
		return err
	}
	metric, err := normalizeVectorMetric(VectorMetric(n))
	if err != nil {
		return err
	}
	*m = metric
	return nil
}

// VectorSearchOptions configures exact vector search over collection primary
// documents.
type VectorSearchOptions struct {
	// Field is the JSON field path containing a numeric vector. Nested fields can
	// be addressed with dot notation, for example "embedding.body".
	Field string
	// Metric selects the distance function. The zero value is cosine distance.
	Metric VectorMetric
	// TopK is the maximum number of nearest documents to return.
	TopK int
	// Filter is an optional metadata filter applied before vector extraction and
	// distance calculation. The callback receives owned stored-document bytes.
	Filter func(DocumentRecord) (bool, error)
	// IndexRangeFilter optionally restricts exact vector search to document IDs
	// returned by an existing scalar secondary-index range. Range.Limit is ignored
	// for correctness; the full logical range is scanned.
	IndexRangeFilter *VectorIndexRangeFilter
}

// VectorSearchResult is one exact vector-search match.
type VectorSearchResult struct {
	DocumentID []byte
	Distance   float32
	Document   []byte
}

// VectorIndexRangeFilter restricts vector search to document IDs produced by a
// scalar collection secondary-index range.
type VectorIndexRangeFilter struct {
	IndexName string
	Range     IndexRangeOptions
}

// SearchVectorsExact scans live collection documents, extracts the configured
// vector field from each document, computes exact distances, and returns the
// nearest TopK matches. The collection primary row remains the canonical vector
// storage; missing or null vector fields are skipped.
func (c *Collection) SearchVectorsExact(query []float32, opts VectorSearchOptions) ([]VectorSearchResult, error) {
	if c.RLSEnabled() {
		return nil, ErrRLSMissingPrincipal
	}
	return c.searchVectorsExactWithRead(query, opts, nil)
}

// A native graph query retains its original cut through exact fallback and user callbacks.
func (c *Collection) searchVectorsExactWithRead(query []float32, opts VectorSearchOptions, read *NativeJSONRead) ([]VectorSearchResult, error) {
	if c == nil {
		return nil, errCollectionNil
	}
	if c.db == nil && c.nativeJSON == nil {
		return nil, errCollectionDBNil
	}
	fieldPath, err := parseVectorFieldPath(opts.Field)
	if err != nil {
		return nil, err
	}
	if opts.TopK <= 0 {
		return nil, errors.New("collections: vector search TopK must be positive")
	}
	if len(query) == 0 {
		return nil, errors.New("collections: vector query cannot be empty")
	}
	if err := validateFloat32Vector(query); err != nil {
		return nil, fmt.Errorf("collections: vector query: %w", err)
	}
	metric, err := normalizeVectorMetric(opts.Metric)
	if err != nil {
		return nil, err
	}
	if metric == VectorMetricCosine && vectorNormSquared(query) == 0 {
		return nil, errors.New("collections: cosine vector query cannot have zero magnitude")
	}
	if c.nativeJSON == nil {
		if err := c.flushBufferedWrites(); err != nil {
			return nil, err
		}
	}

	// Native exact evaluation borrows one cut for rows and materialization,
	// including when a DB-owned graph outlives its opening manager.
	var materializer *StoredDocumentJSONMaterializer
	var scratch func(uint64) error
	if c.nativeJSON != nil {
		if read == nil {
			read, err = c.nativeJSON.Capture(c.name)
			if err != nil {
				return nil, err
			}
			defer read.Close()
		}
		materializer = &StoredDocumentJSONMaterializer{documentFormat: normalizedDocumentFormat(read.meta.Options.DocumentFormat), nativeRead: read}
		var lease *memtable.COWExternalLease
		lease, err = read.capture.NativeAllocator().AdmitNativeBytes(0)
		if err != nil {
			return nil, err
		}
		defer lease.Close()
		scratch = admittedLeasePeakClosure(lease)
	} else {
		materializer, err = c.NewStoredDocumentJSONMaterializer()
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = materializer.Close() }()

	scan := &workstats.Scans.CollectionExact
	if opts.IndexRangeFilter != nil {
		scan = &workstats.Scans.CollectionIndexedExact
	}
	scan.Starts.Add(1)
	matches := make([]VectorSearchResult, 0, opts.TopK)
	addMatch := func(record DocumentRecord, distance float32) {
		matches = appendBoundedVectorSearchResult(matches, VectorSearchResult{
			DocumentID: bytes.Clone(record.ID),
			Distance:   distance,
			Document:   bytes.Clone(record.Document),
		}, opts.TopK)
	}
	processRecord := func(record DocumentRecord) error {
		scan.Rows.Add(1)
		if scratch != nil {
			if err := scratch(uint64(len(record.Document))); err != nil {
				return err
			}
		}
		if opts.Filter != nil {
			include, err := opts.Filter(record)
			if err != nil || !include {
				return err
			}
		}
		vector, ok, err := vectorFromStoredDocument(materializer, record.Document, fieldPath)
		if err != nil {
			return fmt.Errorf("collections: vector field %q in document %q: %w", opts.Field, record.ID, err)
		}
		if !ok {
			return nil
		}
		if len(vector) != len(query) {
			return fmt.Errorf("collections: vector field %q in document %q has dimension %d, want %d", opts.Field, record.ID, len(vector), len(query))
		}
		distance, err := exactVectorDistance(query, vector, metric)
		if err != nil {
			return fmt.Errorf("collections: vector field %q in document %q: %w", opts.Field, record.ID, err)
		}
		addMatch(record, distance)
		return nil
	}

	if opts.IndexRangeFilter != nil {
		ids, _, err := c.vectorSearchIndexRangeDocumentIDs(opts.IndexRangeFilter, 0)
		if err != nil {
			return nil, err
		}
		for _, id := range ids {
			var document []byte
			var err error
			if read != nil {
				document, err = read.namedDomainGetAdmitted("primary", id, scratch)
				if errors.Is(err, tree.ErrKeyNotFound) {
					continue
				}
			} else {
				document, err = c.getUnchecked(id)
			}
			if err != nil {
				return nil, err
			}
			if document == nil {
				continue
			}
			if err := processRecord(DocumentRecord{ID: bytes.Clone(id), Document: document}); err != nil {
				return nil, err
			}
		}
		if matches == nil {
			return []VectorSearchResult{}, nil
		}
		return matches, nil
	}

	visit := func(record DocumentRecord) (bool, error) {
		if err := processRecord(record); err != nil {
			return false, err
		}
		return true, nil
	}
	if read != nil {
		_, err = read.scanDocuments(nil, maxCollectionInt, false, func(record DocumentRecord) (bool, error) {
			var e error
			record.Document, e = read.namedDomainGetAdmitted("primary", record.ID, scratch)
			if e != nil {
				return false, e
			}
			return visit(record)
		})
	} else {
		_, err = c.scanDocumentsFunc(nil, maxCollectionInt, visit, false)
	}
	if err != nil {
		return nil, err
	}
	if matches == nil {
		return []VectorSearchResult{}, nil
	}
	return matches, nil
}

func (c *Collection) vectorSearchIndexRangeDocumentIDs(filter *VectorIndexRangeFilter, limit int) ([][]byte, bool, error) {
	if filter == nil {
		return nil, false, nil
	}
	if limit < 0 {
		return nil, false, errors.New("collections: vector index range filter limit cannot be negative")
	}
	opts := filter.Range
	opts.Limit = limit
	ids, truncated, err := c.FindByIndexRange(filter.IndexName, opts)
	if err != nil {
		return nil, false, err
	}
	if ids == nil {
		return [][]byte{}, truncated, nil
	}
	return ids, truncated, nil
}

func normalizeVectorMetric(metric VectorMetric) (VectorMetric, error) {
	switch metric {
	case VectorMetricCosine, VectorMetricL2, VectorMetricInnerProduct:
		return metric, nil
	default:
		return 0, fmt.Errorf("collections: unsupported vector metric %d", metric)
	}
}

func parseVectorMetric(value string) (VectorMetric, error) {
	switch strings.TrimSpace(strings.ToLower(value)) {
	case "cosine":
		return VectorMetricCosine, nil
	case "l2":
		return VectorMetricL2, nil
	case "inner_product", "inner-product", "innerproduct":
		return VectorMetricInnerProduct, nil
	default:
		return 0, fmt.Errorf("collections: unsupported vector metric %q", value)
	}
}

func parseVectorFieldPath(field string) ([]string, error) {
	field = strings.TrimSpace(field)
	if field == "" {
		return nil, errors.New("collections: vector search field cannot be empty")
	}
	parts := strings.Split(field, ".")
	out := parts[:0]
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, fmt.Errorf("collections: invalid vector search field path %q", field)
		}
		out = append(out, part)
	}
	return out, nil
}

func vectorFromJSONField(document []byte, fieldPath []string) ([]float32, bool, error) {
	return vectorFromJSONFieldAppend(document, fieldPath, nil, 0)
}

// A prepared caller may reuse its fixed-dimensional scratch and refuse excess
// elements before growing it. Ordinary callers retain their existing decoder.
func vectorFromJSONFieldAppend(document []byte, fieldPath []string, dst []float32, maxDimensions int) ([]float32, bool, error) {
	_, dataType, _, err := jsonparser.Get(document, fieldPath...)
	if err == jsonparser.KeyPathNotFoundError || dataType == jsonparser.Null {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if dataType != jsonparser.Array {
		return nil, false, errors.New("not a numeric array")
	}
	if dst == nil && maxDimensions == 0 {
		dst = make([]float32, 0, 64)
	}
	out := dst[:0]
	var parseErr error
	_, err = jsonparser.ArrayEach(document, func(value []byte, dataType jsonparser.ValueType, _ int, err error) {
		if parseErr != nil {
			return
		}
		if err != nil {
			parseErr = err
			return
		}
		if dataType != jsonparser.Number {
			parseErr = fmt.Errorf("element %d is not numeric", len(out))
			return
		}
		if maxDimensions > 0 && len(out) >= maxDimensions {
			parseErr = errors.New("vector exceeds declared dimensions")
			return
		}
		n, err := strconv.ParseFloat(string(value), 32)
		if err != nil {
			parseErr = fmt.Errorf("element %d is not numeric", len(out))
			return
		}
		if math.IsNaN(n) || math.IsInf(n, 0) || n > math.MaxFloat32 || n < -math.MaxFloat32 {
			parseErr = fmt.Errorf("element %d is not a finite float32", len(out))
			return
		}
		out = append(out, float32(n))
	}, fieldPath...)
	if err != nil {
		return nil, false, err
	}
	if parseErr != nil {
		return nil, false, parseErr
	}
	if len(out) == 0 {
		return nil, false, errors.New("empty vector")
	}
	return out, true, nil
}

func vectorFromBSONField(document []byte, fieldPath []string) ([]float32, bool, error) {
	raw := bson.Raw(document)
	value, err := raw.LookupErr(fieldPath...)
	if errors.Is(err, bsoncore.ErrElementNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if value.Type == 0 || value.Type == bson.TypeNull {
		return nil, false, nil
	}
	array, ok := value.ArrayOK()
	if !ok {
		return nil, false, errors.New("not a numeric array")
	}
	values, err := array.Values()
	if err != nil {
		return nil, false, err
	}
	out := make([]float32, 0, len(values))
	for i, item := range values {
		n, ok := bsonVectorNumberAsFloat64(item)
		if !ok {
			return nil, false, fmt.Errorf("element %d is not numeric", i)
		}
		if math.IsNaN(n) || math.IsInf(n, 0) || n > math.MaxFloat32 || n < -math.MaxFloat32 {
			return nil, false, fmt.Errorf("element %d is not a finite float32", i)
		}
		out = append(out, float32(n))
	}
	if len(out) == 0 {
		return nil, false, errors.New("empty vector")
	}
	return out, true, nil
}

func bsonVectorNumberAsFloat64(value bson.RawValue) (float64, bool) {
	switch value.Type {
	case bson.TypeDouble:
		return value.Double(), true
	case bson.TypeInt32:
		return float64(value.Int32()), true
	case bson.TypeInt64:
		return float64(value.Int64()), true
	case bson.TypeDecimal128:
		decimal, ok := value.Decimal128OK()
		if !ok || decimal.IsNaN() || decimal.IsInf() != 0 {
			return 0, false
		}
		n, err := strconv.ParseFloat(decimal.String(), 64)
		return n, err == nil
	default:
		return value.AsFloat64OK()
	}
}

func exactVectorDistance(left, right []float32, metric VectorMetric) (float32, error) {
	if len(left) != len(right) {
		return 0, fmt.Errorf("dimension %d, want %d", len(right), len(left))
	}
	switch metric {
	case VectorMetricCosine:
		leftNorm := vectorNormSquared(left)
		rightNorm := vectorNormSquared(right)
		if leftNorm == 0 || rightNorm == 0 {
			return 0, errors.New("cosine vectors cannot have zero magnitude")
		}
		return vectorops.CosineDistanceFloat32Normalized(left, right, 1/math.Sqrt(leftNorm), 1/math.Sqrt(rightNorm)), nil
	case VectorMetricL2:
		var sum float64
		for i := range left {
			d := float64(left[i]) - float64(right[i])
			sum += d * d
		}
		return float32(sum), nil
	case VectorMetricInnerProduct:
		var dot float64
		for i := range left {
			dot += float64(left[i]) * float64(right[i])
		}
		return float32(-dot), nil
	default:
		return 0, fmt.Errorf("collections: unsupported vector metric %d", metric)
	}
}

func vectorNormSquared(vector []float32) float64 {
	var sum float64
	for _, v := range vector {
		f := float64(v)
		sum += f * f
	}
	return sum
}

func validateFloat32Vector(vector []float32) error {
	for i, v := range vector {
		f := float64(v)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Errorf("element %d is not finite", i)
		}
	}
	return nil
}

func sortVectorSearchResults(results []VectorSearchResult) {
	slices.SortFunc(results, compareVectorSearchResults)
}

func compareVectorSearchResults(left, right VectorSearchResult) int {
	if left.Distance < right.Distance {
		return -1
	}
	if left.Distance > right.Distance {
		return 1
	}
	return bytes.Compare(left.DocumentID, right.DocumentID)
}

func appendBoundedVectorSearchResult(matches []VectorSearchResult, result VectorSearchResult, limit int) []VectorSearchResult {
	if limit <= 0 {
		return matches
	}
	// Keep matches sorted by distance/document ID while retaining only the best
	// limit results. Callers rely on the last element being the current worst.
	if len(matches) == limit && compareVectorSearchResults(result, matches[len(matches)-1]) >= 0 {
		return matches
	}
	matches = append(matches, result)
	for i := len(matches) - 1; i > 0 && compareVectorSearchResults(matches[i], matches[i-1]) < 0; i-- {
		matches[i], matches[i-1] = matches[i-1], matches[i]
	}
	if len(matches) > limit {
		matches = matches[:limit]
	}
	return matches
}
