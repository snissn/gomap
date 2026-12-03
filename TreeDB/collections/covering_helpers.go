package collections

import (
	"context"
	"encoding/hex"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/buger/jsonparser"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// CountOptions configures Collection.CountDocuments.
type CountOptions struct {
	Limit            int64
	MaxScanDocuments int
}

// CountResult reports the document count and execution path diagnostics.
type CountResult struct {
	Count               int64
	Covering            bool
	PrimaryDocsRead     int64
	IndexEntriesScanned int64
}

// DistinctOptions configures Collection.Distinct.
type DistinctOptions struct {
	Limit            int
	MaxScanDocuments int
}

// DistinctResult reports the distinct scalar values and execution diagnostics.
type DistinctResult struct {
	Values              []FieldValue
	Covering            bool
	PrimaryDocsRead     int64
	IndexEntriesScanned int64
}

// EstimatedDocumentCount returns the total number of documents in the
// collection using a key-only primary B+Tree scan without reading document
// payloads or the value log.
func (c *Collection) EstimatedDocumentCount() (int64, error) {
	if c == nil {
		return 0, errCollectionNil
	}
	var count int64
	_, err := c.ScanDocumentIDsFunc(math.MaxInt, func(_ []byte) (bool, error) {
		count++
		return true, nil
	})
	if err != nil {
		return 0, err
	}
	return count, nil
}

// CountDocuments counts documents matching filter across template-v1, BSON, and
// JSON collections. When a secondary index covers the filter, it executes via
// RunCoveringIndexQuery with PrimaryDocsRead == 0.
func (c *Collection) CountDocuments(ctx context.Context, filter DocumentFilter, opts CountOptions) (CountResult, error) {
	if c == nil {
		return CountResult{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return CountResult{}, err
	}
	maxScan := opts.MaxScanDocuments
	if maxScan <= 0 {
		maxScan = filter.MaxScanDocuments
	}

	// Empty filter: key-only primary ID scan (0 value-log reads).
	if len(filter.Predicates) == 0 {
		var count int64
		limit := math.MaxInt
		if maxScan > 0 {
			limit = maxScan + 1
		}
		_, err := c.ScanDocumentIDsFunc(limit, func(_ []byte) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if maxScan > 0 && count >= int64(maxScan) {
				return false, fmt.Errorf("collections: count exceeded max scan limit %d", maxScan)
			}
			count++
			if opts.Limit > 0 && count >= opts.Limit {
				return false, nil
			}
			return true, nil
		})
		if err != nil {
			return CountResult{}, err
		}
		return CountResult{Count: count, Covering: true}, nil
	}

	// Covering index fast path.
	meta := c.currentMeta()
	if req, ok := planCoveringCountQuery(meta, filter, opts.Limit, maxScan); ok {
		covRes, err := c.RunCoveringIndexQuery(ctx, req)
		if err != nil {
			return CountResult{}, err
		}
		return CountResult{
			Count:               covRes.Count,
			Covering:            true,
			PrimaryDocsRead:     covRes.Diagnostics.PrimaryDocsRead,
			IndexEntriesScanned: covRes.Diagnostics.IndexEntriesScanned,
		}, nil
	}

	// Fallback: index-narrowed or primary scan with predicate evaluation.
	format := normalizedDocumentFormat(meta.Options.DocumentFormat)
	var mat *StoredDocumentJSONMaterializer
	if format == DocumentFormatTemplateV1 {
		var err error
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return CountResult{}, err
		}
		defer func() { _ = mat.Close() }()
	}
	var jsonScratch []byte
	var res CountResult

	if idx, rangeOpts, ok := c.planIndexRangeForFilter(meta, filter, maxScan); ok {
		ids, truncated, err := c.FindByIndexRange(idx.Name, rangeOpts)
		if err != nil {
			return CountResult{}, err
		}
		if truncated && maxScan > 0 {
			return CountResult{}, fmt.Errorf("collections: count exceeded max scan limit %d", maxScan)
		}
		res.IndexEntriesScanned = int64(len(ids))
		var docScratch []byte
		for _, id := range ids {
			if err := ctx.Err(); err != nil {
				return CountResult{}, err
			}
			doc, found, err := c.GetInto(id, docScratch[:0])
			if err != nil {
				return CountResult{}, err
			}
			if !found {
				continue
			}
			docScratch = doc
			res.PrimaryDocsRead++
			ok, err := matchStoredDocumentFilter(format, doc, filter, mat, &jsonScratch)
			if err != nil {
				return CountResult{}, err
			}
			if ok {
				res.Count++
				if opts.Limit > 0 && res.Count >= opts.Limit {
					break
				}
			}
		}
		return res, nil
	}

	limit := math.MaxInt
	if maxScan > 0 {
		limit = maxScan + 1
	}
	_, err := c.ScanDocumentsFunc(limit, func(rec DocumentRecord) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		res.PrimaryDocsRead++
		if maxScan > 0 && res.PrimaryDocsRead > int64(maxScan) {
			return false, fmt.Errorf("collections: count exceeded max scan limit %d", maxScan)
		}
		ok, err := matchStoredDocumentFilter(format, rec.Document, filter, mat, &jsonScratch)
		if err != nil {
			return false, err
		}
		if ok {
			res.Count++
			if opts.Limit > 0 && res.Count >= opts.Limit {
				return false, nil
			}
		}
		return true, nil
	})
	if err != nil {
		return CountResult{}, err
	}
	return res, nil
}

// Distinct returns distinct scalar values for field across documents matching
// filter. When a secondary index covers (filter, field), it executes via
// RunCoveringIndexQuery with PrimaryDocsRead == 0.
func (c *Collection) Distinct(ctx context.Context, field string, filter DocumentFilter, opts DistinctOptions) (DistinctResult, error) {
	if c == nil {
		return DistinctResult{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return DistinctResult{}, err
	}
	if err := validateMutationPath(field); err != nil {
		return DistinctResult{}, fmt.Errorf("collections: invalid distinct field %q: %w", field, err)
	}
	maxScan := opts.MaxScanDocuments
	if maxScan <= 0 {
		maxScan = filter.MaxScanDocuments
	}

	meta := c.currentMeta()
	if req, ok := planCoveringDistinctQuery(meta, field, filter, opts.Limit, maxScan); ok {
		covRes, err := c.RunCoveringIndexQuery(ctx, req)
		if err != nil {
			return DistinctResult{}, err
		}
		vals := make([]FieldValue, 0, len(covRes.DistinctValues))
		for _, cv := range covRes.DistinctValues {
			if cv.Kind == ProjectedScalarMissing {
				continue
			}
			vals = append(vals, coveringIndexValueToFieldValue(cv))
		}
		return DistinctResult{
			Values:              vals,
			Covering:            true,
			PrimaryDocsRead:     covRes.Diagnostics.PrimaryDocsRead,
			IndexEntriesScanned: covRes.Diagnostics.IndexEntriesScanned,
		}, nil
	}

	format := normalizedDocumentFormat(meta.Options.DocumentFormat)
	var mat *StoredDocumentJSONMaterializer
	if format == DocumentFormatTemplateV1 {
		var err error
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return DistinctResult{}, err
		}
		defer func() { _ = mat.Close() }()
	}
	var jsonScratch []byte
	var res DistinctResult
	addDistinct := func(v FieldValue) bool {
		for _, existing := range res.Values {
			if fieldValuesEqual(existing, v) {
				return false
			}
		}
		res.Values = append(res.Values, v)
		return opts.Limit > 0 && len(res.Values) >= opts.Limit
	}

	if idx, rangeOpts, ok := c.planIndexRangeForFilter(meta, filter, maxScan); ok {
		ids, truncated, err := c.FindByIndexRange(idx.Name, rangeOpts)
		if err != nil {
			return DistinctResult{}, err
		}
		if truncated && maxScan > 0 {
			return DistinctResult{}, fmt.Errorf("collections: distinct exceeded max scan limit %d", maxScan)
		}
		res.IndexEntriesScanned = int64(len(ids))
		var docScratch []byte
		for _, id := range ids {
			if err := ctx.Err(); err != nil {
				return DistinctResult{}, err
			}
			doc, found, err := c.GetInto(id, docScratch[:0])
			if err != nil {
				return DistinctResult{}, err
			}
			if !found {
				continue
			}
			docScratch = doc
			res.PrimaryDocsRead++
			ok, err := matchStoredDocumentFilter(format, doc, filter, mat, &jsonScratch)
			if err != nil {
				return DistinctResult{}, err
			}
			if !ok {
				continue
			}
			for _, v := range extractStoredDistinctValues(format, doc, field, mat, &jsonScratch) {
				if addDistinct(v) {
					return res, nil
				}
			}
		}
		return res, nil
	}

	limit := math.MaxInt
	if maxScan > 0 {
		limit = maxScan + 1
	}
	_, err := c.ScanDocumentsFunc(limit, func(rec DocumentRecord) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		res.PrimaryDocsRead++
		if maxScan > 0 && res.PrimaryDocsRead > int64(maxScan) {
			return false, fmt.Errorf("collections: distinct exceeded max scan limit %d", maxScan)
		}
		ok, err := matchStoredDocumentFilter(format, rec.Document, filter, mat, &jsonScratch)
		if err != nil {
			return false, err
		}
		if !ok {
			return true, nil
		}
		for _, v := range extractStoredDistinctValues(format, rec.Document, field, mat, &jsonScratch) {
			if addDistinct(v) {
				return false, nil
			}
		}
		return true, nil
	})
	if err != nil {
		return DistinctResult{}, err
	}
	return res, nil
}

func planCoveringCountQuery(meta CollectionMeta, filter DocumentFilter, limit int64, maxScan int) (CoveringIndexQueryRequest, bool) {
	if len(filter.Predicates) == 0 {
		return CoveringIndexQueryRequest{}, false
	}
	// All predicates must target the same field with supported range/eq operators.
	targetField := filter.Predicates[0].Field
	for _, p := range filter.Predicates {
		if p.Field != targetField {
			return CoveringIndexQueryRequest{}, false
		}
		if p.Op == FilterOpIn {
			return CoveringIndexQueryRequest{}, false
		}
	}
	for _, idx := range meta.Indexes {
		if idx.Field != targetField || len(idx.Components) > 1 || idx.MultiKey || idx.Sparse || idx.PartialFilter != nil {
			continue
		}
		lower := IndexRangeBound{Unbounded: true}
		upper := IndexRangeBound{Unbounded: true}
		hasLower, hasUpper := false, false
		valid := true
		for _, p := range filter.Predicates {
			if !indexValueTypeMatchesFieldValue(idx.ValueType, p.Value) {
				valid = false
				break
			}
			val := p.Value.Any()
			if val == nil && p.Value.Kind != FieldValueNull {
				valid = false
				break
			}
			switch p.Op {
			case FilterOpEq:
				lower = IndexRangeBound{Value: val, Inclusive: true}
				upper = IndexRangeBound{Value: val, Inclusive: true}
				hasLower, hasUpper = true, true
			case FilterOpGt:
				lower = IndexRangeBound{Value: val, Inclusive: false}
				hasLower = true
			case FilterOpGte:
				lower = IndexRangeBound{Value: val, Inclusive: true}
				hasLower = true
			case FilterOpLt:
				upper = IndexRangeBound{Value: val, Inclusive: false}
				hasUpper = true
			case FilterOpLte:
				upper = IndexRangeBound{Value: val, Inclusive: true}
				hasUpper = true
			default:
				valid = false
			}
		}
		if !valid || (!hasLower && !hasUpper) {
			continue
		}
		if idx.ValueType == IndexValueBSONOrderedV2 && (!hasLower || !hasUpper) {
			continue
		}
		return CoveringIndexQueryRequest{
			IndexName:      idx.Name,
			Kind:           CoveringIndexQueryCount,
			Lower:          lower,
			Upper:          upper,
			Limit:          int(limit),
			MaxScanEntries: int64(maxScan),
		}, true
	}
	return CoveringIndexQueryRequest{}, false
}

func planCoveringDistinctQuery(meta CollectionMeta, field string, filter DocumentFilter, limit int, maxScan int) (CoveringIndexQueryRequest, bool) {
	// Case 1: Empty filter and a single-field non-sparse/non-multikey index on field.
	if len(filter.Predicates) == 0 {
		for _, idx := range meta.Indexes {
			if idx.Field == field && len(idx.Components) <= 1 && !idx.MultiKey && !idx.Sparse && idx.PartialFilter == nil {
				return CoveringIndexQueryRequest{
					IndexName:       idx.Name,
					Kind:            CoveringIndexQueryDistinct,
					Lower:           IndexRangeBound{Unbounded: true},
					Upper:           IndexRangeBound{Unbounded: true},
					TargetComponent: 0,
					Limit:           limit,
					MaxScanEntries:  int64(maxScan),
				}, true
			}
		}
		return CoveringIndexQueryRequest{}, false
	}

	// Case 2: All filter predicates target field itself and are covered by a
	// single-field index on field.
	if countReq, ok := planCoveringCountQuery(meta, filter, 0, maxScan); ok {
		if filter.Predicates[0].Field == field {
			countReq.Kind = CoveringIndexQueryDistinct
			countReq.TargetComponent = 0
			countReq.Limit = limit
			return countReq, true
		}
	}

	// Case 3: Compound index where leading equality predicates form Prefix and
	// the next component is field.
	eqByField := make(map[string]FieldValue, len(filter.Predicates))
	for _, p := range filter.Predicates {
		if p.Op != FilterOpEq {
			return CoveringIndexQueryRequest{}, false
		}
		eqByField[p.Field] = p.Value
	}
	for _, idx := range meta.Indexes {
		if len(idx.Components) < len(eqByField)+1 || idx.MultiKey || idx.Sparse || idx.PartialFilter != nil {
			continue
		}
		prefix := make([]any, 0, len(eqByField))
		matched := true
		for i := 0; i < len(eqByField); i++ {
			comp := idx.Components[i]
			fv, ok := eqByField[comp.Field]
			if !ok {
				matched = false
				break
			}
			val := fv.Any()
			if val == nil && fv.Kind != FieldValueNull {
				matched = false
				break
			}
			prefix = append(prefix, val)
		}
		if !matched {
			continue
		}
		if idx.Components[len(eqByField)].Field != field {
			continue
		}
		return CoveringIndexQueryRequest{
			IndexName:       idx.Name,
			Kind:            CoveringIndexQueryDistinct,
			Prefix:          prefix,
			Lower:           IndexRangeBound{Unbounded: true},
			Upper:           IndexRangeBound{Unbounded: true},
			TargetComponent: len(eqByField),
			Limit:           limit,
			MaxScanEntries:  int64(maxScan),
		}, true
	}
	return CoveringIndexQueryRequest{}, false
}

func coveringIndexValueToFieldValue(cv CoveringIndexValue) FieldValue {
	if cv.IsBSONTimestamp {
		return FieldTimestamp(cv.TimestampT, cv.TimestampI)
	}
	if cv.IsTime {
		return FieldDateTime(cv.Timestamp)
	}
	if cv.IsObjectID {
		var oid [12]byte
		if decoded, err := hex.DecodeString(cv.String); err == nil && len(decoded) == 12 {
			copy(oid[:], decoded)
			return FieldObjectID(oid)
		}
		return FieldString(cv.String)
	}
	if cv.IsDecimal {
		if iv, err := strconv.ParseInt(cv.Decimal, 10, 64); err == nil {
			return FieldInt64(iv)
		}
		if fv, err := strconv.ParseFloat(cv.Decimal, 64); err == nil {
			return FieldFloat64(fv)
		}
	}
	switch cv.Kind {
	case ProjectedScalarNull:
		return FieldNull()
	case ProjectedScalarBool:
		return FieldBool(cv.Bool)
	case ProjectedScalarInt64:
		return FieldInt64(cv.Int64)
	case ProjectedScalarFloat64:
		return FieldFloat64(cv.Float64)
	case ProjectedScalarString:
		return FieldString(cv.String)
	default:
		return FieldNull()
	}
}

func extractStoredDistinctValues(format DocumentFormat, current []byte, field string, mat *StoredDocumentJSONMaterializer, jsonScratch *[]byte) []FieldValue {
	switch format {
	case DocumentFormatBSON:
		return extractBSONDistinctValues(current, field)
	case DocumentFormatTemplateV1:
		if mat == nil {
			return nil
		}
		raw, err := mat.MaterializeJSONInto((*jsonScratch)[:0], current)
		if err != nil {
			return nil
		}
		*jsonScratch = raw
		return extractJSONDistinctValues(raw, field)
	default:
		return extractJSONDistinctValues(current, field)
	}
}

func extractBSONDistinctValues(raw []byte, field string) []FieldValue {
	segs := strings.Split(field, ".")
	val, err := bson.Raw(raw).LookupErr(segs...)
	if err != nil {
		return nil
	}
	if val.Type == bson.TypeArray {
		elems, err := val.Array().Values()
		if err != nil {
			return nil
		}
		out := make([]FieldValue, 0, len(elems))
		for _, el := range elems {
			if fv, ok := bsonCoreValueToFieldValue(bsoncore.Value{Type: bsoncore.Type(el.Type), Data: el.Value}); ok {
				out = append(out, fv)
			}
		}
		return out
	}
	if fv, ok := bsonCoreValueToFieldValue(bsoncore.Value{Type: bsoncore.Type(val.Type), Data: val.Value}); ok {
		return []FieldValue{fv}
	}
	return nil
}

func extractJSONDistinctValues(raw []byte, field string) []FieldValue {
	segs := strings.Split(field, ".")
	val, dt, _, err := jsonparser.Get(raw, segs...)
	if err != nil {
		return nil
	}
	if dt == jsonparser.Array {
		var out []FieldValue
		_, _ = jsonparser.ArrayEach(val, func(elem []byte, elemType jsonparser.ValueType, _ int, _ error) {
			if fv, ok := jsonRawToFieldValue(elem, elemType); ok {
				out = append(out, fv)
			}
		})
		return out
	}
	if fv, ok := jsonRawToFieldValue(val, dt); ok {
		return []FieldValue{fv}
	}
	return nil
}

func fieldValuesEqual(a, b FieldValue) bool {
	if a.Kind == b.Kind {
		switch a.Kind {
		case FieldValueNull:
			return true
		case FieldValueBool:
			return a.Bool == b.Bool
		case FieldValueInt32, FieldValueInt64, FieldValueDateTime:
			return a.Int64 == b.Int64
		case FieldValueFloat64:
			return a.Float64 == b.Float64
		case FieldValueString:
			return a.Str == b.Str
		case FieldValueBytes, FieldValueRawJSON:
			return string(a.Bytes) == string(b.Bytes)
		case FieldValueTimestamp:
			return a.TimestampT == b.TimestampT && a.TimestampI == b.TimestampI
		case FieldValueObjectID:
			return a.ObjectID == b.ObjectID
		case FieldValueRawBSON:
			return a.BSONType == b.BSONType && string(a.Bytes) == string(b.Bytes)
		}
	}
	// Numeric cross-type equality (e.g. int32(5) == int64(5) == float64(5.0)).
	if isNumericFieldValue(a) && isNumericFieldValue(b) {
		return compareFieldValues(a, b) == 0
	}
	return false
}

func isNumericFieldValue(v FieldValue) bool {
	return v.Kind == FieldValueInt32 || v.Kind == FieldValueInt64 || v.Kind == FieldValueFloat64
}
