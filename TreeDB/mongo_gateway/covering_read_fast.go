package mongogateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

const maxCoveringDistinctNumericSamples = 256

func coveringIndexScalarValue(v bson.RawValue) (any, bool) {
	switch v.Type {
	case bson.TypeString:
		s, ok := v.StringValueOK()
		return s, ok
	case bson.TypeBoolean:
		b, ok := v.BooleanOK()
		return b, ok
	case bson.TypeInt32:
		i, ok := v.Int32OK()
		return int64(i), ok
	case bson.TypeInt64:
		i, ok := v.Int64OK()
		return i, ok
	case bson.TypeDouble:
		f, ok := v.DoubleOK()
		if !ok || math.IsNaN(f) {
			return nil, false
		}
		return f, true
	default:
		return nil, false
	}
}

func coveringIndexMatchesField(idx collections.IndexDefinition, field string, sampleVal any) bool {
	if idx.Sparse || idx.PartialFilter != nil || idx.MultiKey {
		return false
	}
	if len(idx.Components) > 0 {
		if len(idx.Components) != 1 || idx.Components[0].Field != field || idx.Components[0].Direction < 0 {
			return false
		}
	} else if idx.Field != field {
		return false
	}
	if sampleVal == nil {
		return idx.ValueType == collections.IndexValueBSONOrderedV2 ||
			idx.ValueType == collections.IndexValueString ||
			idx.ValueType == collections.IndexValueBool ||
			idx.ValueType == collections.IndexValueInt64 ||
			idx.ValueType == collections.IndexValueDouble
	}
	switch idx.ValueType {
	case collections.IndexValueBSONOrderedV2:
		return true
	case collections.IndexValueString:
		_, ok := sampleVal.(string)
		return ok
	case collections.IndexValueBool:
		_, ok := sampleVal.(bool)
		return ok
	case collections.IndexValueInt64:
		_, ok := sampleVal.(int64)
		return ok
	case collections.IndexValueDouble:
		_, ok := sampleVal.(float64)
		return ok
	default:
		return false
	}
}

func buildCoveringRangeBounds(predicates []findPredicate) (field string, lower, upper collections.IndexRangeBound, sample any, ok bool) {
	lower = collections.IndexRangeBound{Unbounded: true}
	upper = collections.IndexRangeBound{Unbounded: true}
	if len(predicates) == 0 {
		return "", lower, upper, nil, true
	}
	for i, p := range predicates {
		if p.negate || len(p.values) != 1 {
			return "", lower, upper, nil, false
		}
		if i == 0 {
			field = p.field
		} else if p.field != field {
			return "", lower, upper, nil, false
		}
		val, valid := coveringIndexScalarValue(p.values[0])
		if !valid {
			return "", lower, upper, nil, false
		}
		if sample == nil {
			sample = val
		}
		switch p.op {
		case findPredicateEq:
			if !lower.Unbounded || !upper.Unbounded {
				return "", lower, upper, nil, false
			}
			lower = collections.IndexRangeBound{Value: val, Inclusive: true}
			upper = collections.IndexRangeBound{Value: val, Inclusive: true}
		case findPredicateGT:
			if !lower.Unbounded {
				return "", lower, upper, nil, false
			}
			lower = collections.IndexRangeBound{Value: val, Inclusive: false}
		case findPredicateGTE:
			if !lower.Unbounded {
				return "", lower, upper, nil, false
			}
			lower = collections.IndexRangeBound{Value: val, Inclusive: true}
		case findPredicateLT:
			if !upper.Unbounded {
				return "", lower, upper, nil, false
			}
			upper = collections.IndexRangeBound{Value: val, Inclusive: false}
		case findPredicateLTE:
			if !upper.Unbounded {
				return "", lower, upper, nil, false
			}
			upper = collections.IndexRangeBound{Value: val, Inclusive: true}
		default:
			return "", lower, upper, nil, false
		}
	}
	return field, lower, upper, sample, field != "" && field != "_id"
}

func coveringScalarTypeClass(v any) int {
	switch v.(type) {
	case int64, float64:
		return 1
	case string:
		return 2
	case bool:
		return 3
	default:
		return 0
	}
}

// coveringBoundsSafeForIndex ensures BSON type-bracketing semantics are
// preserved. On mixed-type IndexValueBSONOrderedV2 indexes, a one-sided range
// (e.g. {age: {$gte: 20}}) would traverse into unrelated higher/lower BSON type
// brackets (such as strings or booleans), so only unfiltered scans or two-sided
// ranges within the same BSON comparison bracket are eligible.
func coveringBoundsSafeForIndex(idx collections.IndexDefinition, lower, upper collections.IndexRangeBound) bool {
	if idx.ValueType != collections.IndexValueBSONOrderedV2 {
		return true
	}
	if lower.Unbounded && upper.Unbounded {
		return true
	}
	if lower.Unbounded || upper.Unbounded {
		return false
	}
	lc := coveringScalarTypeClass(lower.Value)
	return lc != 0 && lc == coveringScalarTypeClass(upper.Value)
}

func tryCoveringCount(ctx context.Context, col *collections.Collection, predicates []findPredicate, orBranches [][]findPredicate, norBranches [][]findPredicate, skip, limit, maxScan int) (int64, bool, error) {
	if col == nil || len(orBranches) > 0 || len(norBranches) > 0 {
		return 0, false, nil
	}
	if len(predicates) == 0 {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return 0, false, err
			}
		}
		n, err := col.EstimatedDocumentCount()
		if err != nil {
			return 0, false, nil
		}
		if skip > 0 {
			if int64(skip) >= n {
				n = 0
			} else {
				n -= int64(skip)
			}
		}
		if limit > 0 && n > int64(limit) {
			n = int64(limit)
		}
		return n, true, nil
	}
	field, lower, upper, sample, ok := buildCoveringRangeBounds(predicates)
	if !ok {
		return 0, false, nil
	}
	meta := col.MetaView()
	if meta.Options.AllowArrayValuesInIndex {
		return 0, false, nil
	}
	var chosen string
	for _, idx := range meta.Indexes {
		if coveringIndexMatchesField(idx, field, sample) && coveringBoundsSafeForIndex(idx, lower, upper) {
			chosen = idx.Name
			break
		}
	}
	if chosen == "" {
		return 0, false, nil
	}
	countStop := 0
	if limit > 0 {
		if skip < 0 {
			skip = 0
		}
		if skip <= math.MaxInt-limit {
			countStop = skip + limit
		}
	}
	res, err := col.RunCoveringIndexQuery(ctx, collections.CoveringIndexQueryRequest{
		IndexName:      chosen,
		Kind:           collections.CoveringIndexQueryCount,
		Lower:          lower,
		Upper:          upper,
		Limit:          countStop,
		MaxScanEntries: int64(maxScan),
	})
	if errors.Is(err, collections.ErrCoveringIndexScanLimitExceeded) {
		return 0, false, fmt.Errorf("Mongo gateway count requires a bounded scan and exceeded %d documents", maxScan)
	}
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return 0, false, err
		}
		return 0, false, nil
	}
	n := res.Count
	if skip > 0 {
		if int64(skip) >= n {
			n = 0
		} else {
			n -= int64(skip)
		}
	}
	if limit > 0 && n > int64(limit) {
		n = int64(limit)
	}
	return n, true, nil
}

func coveringIndexValueToBSON(v collections.CoveringIndexValue) (any, bool) {
	if v.IsBSONTimestamp {
		return bson.Timestamp{T: v.TimestampT, I: v.TimestampI}, true
	}
	if v.IsTime {
		return bson.DateTime(v.Timestamp), true
	}
	if v.IsObjectID {
		oid, err := bson.ObjectIDFromHex(v.String)
		if err != nil {
			return nil, false
		}
		return oid, true
	}
	if v.IsDecimal {
		// Ordered BSON v2 indexes store all non-integral numbers in canonical
		// decimal form without preserving double vs Decimal128; fall back to
		// document reads so indexing never alters the returned BSON type.
		return nil, false
	}
	switch v.Kind {
	case collections.ProjectedScalarBool:
		return v.Bool, true
	case collections.ProjectedScalarString:
		return v.String, true
	case collections.ProjectedScalarInt64, collections.ProjectedScalarFloat64:
		// Both BSON v2 and legacy numeric indexes (IndexValueInt64,
		// IndexValueDouble) fold multiple BSON numeric subtypes (int32, int64,
		// double, Decimal128) into a single key representation; fall back to
		// document reads so distinct preserves the exact stored BSON numeric type.
		return nil, false
	default:
		return nil, false
	}
}

func coveringBSONValueApproxBytes(v any) int {
	switch tv := v.(type) {
	case string:
		return 4 + len(tv) + 1
	case bool:
		return 1
	case int64, float64, bson.DateTime, bson.Timestamp:
		return 8
	case bson.ObjectID:
		return 12
	case bson.Decimal128:
		return 16
	default:
		return 16
	}
}

func isCoveringNumericValue(v collections.CoveringIndexValue) bool {
	if v.IsTime || v.IsBSONTimestamp || v.IsObjectID {
		return false
	}
	return v.IsDecimal || v.Kind == collections.ProjectedScalarInt64 || v.Kind == collections.ProjectedScalarFloat64
}

func coveringDistinctNumericBound(v collections.CoveringIndexValue, idxType collections.IndexValueType) (any, bool) {
	if v.IsDecimal {
		if idxType != collections.IndexValueBSONOrderedV2 {
			return nil, false
		}
		d, err := bson.ParseDecimal128(v.Decimal)
		if err != nil || d.IsNaN() {
			return nil, false
		}
		hi, lo := d.GetBytes()
		var buf [16]byte
		raw := bsoncore.AppendDecimal128(buf[:0], hi, lo)
		return bson.RawValue{Type: bson.TypeDecimal128, Value: raw}, true
	}
	switch v.Kind {
	case collections.ProjectedScalarInt64:
		return v.Int64, true
	case collections.ProjectedScalarFloat64:
		if math.IsNaN(v.Float64) {
			return nil, false
		}
		return v.Float64, true
	default:
		return nil, false
	}
}

func appendCoveringIndexValueBSONCore(dst []byte, key string, v collections.CoveringIndexValue) ([]byte, int, bool) {
	if v.IsBSONTimestamp {
		return bsoncore.AppendTimestampElement(dst, key, v.TimestampT, v.TimestampI), 8, true
	}
	if v.IsTime {
		return bsoncore.AppendDateTimeElement(dst, key, v.Timestamp), 8, true
	}
	if v.IsObjectID {
		oid, err := bson.ObjectIDFromHex(v.String)
		if err != nil {
			return dst, 0, false
		}
		return bsoncore.AppendObjectIDElement(dst, key, oid), 12, true
	}
	if v.IsDecimal {
		return dst, 0, false
	}
	switch v.Kind {
	case collections.ProjectedScalarBool:
		return bsoncore.AppendBooleanElement(dst, key, v.Bool), 1, true
	case collections.ProjectedScalarString:
		return bsoncore.AppendStringElement(dst, key, v.String), 4 + len(v.String) + 1, true
	default:
		return dst, 0, false
	}
}

func coveringDistinctSelectIndex(col *collections.Collection, field string, predicates []findPredicate, lower, upper collections.IndexRangeBound, sample any) (string, collections.IndexValueType, bool) {
	var chosen string
	var chosenType collections.IndexValueType
	inspected, err := col.InspectNativeMeta(func(meta *collections.CollectionMeta) error {
		if meta.Options.AllowArrayValuesInIndex {
			return nil
		}
		for _, idx := range meta.Indexes {
			// Legacy single-field typed indexes omit explicit null values even when
			// Sparse==false, so an unfiltered distinct must fall back to document
			// reads to preserve null values.
			if len(predicates) == 0 && idx.ValueType != collections.IndexValueBSONOrderedV2 {
				continue
			}
			if coveringIndexMatchesField(idx, field, sample) && coveringBoundsSafeForIndex(idx, lower, upper) {
				chosen = idx.Name
				chosenType = idx.ValueType
				break
			}
		}
		return nil
	})
	if err != nil || !inspected {
		meta := col.MetaView()
		if meta.Options.AllowArrayValuesInIndex {
			return "", "", false
		}
		for _, idx := range meta.Indexes {
			if len(predicates) == 0 && idx.ValueType != collections.IndexValueBSONOrderedV2 {
				continue
			}
			if coveringIndexMatchesField(idx, field, sample) && coveringBoundsSafeForIndex(idx, lower, upper) {
				chosen = idx.Name
				chosenType = idx.ValueType
				break
			}
		}
	}
	return chosen, chosenType, chosen != ""
}

func tryCoveringDistinctDocument(ctx context.Context, col *collections.Collection, field string, predicates []findPredicate, orBranches [][]findPredicate, norBranches [][]findPredicate, maxScan, maxOutputBytes int) (wire.Document, bool, error) {
	if col == nil || len(orBranches) > 0 || len(norBranches) > 0 || field == "" || field == "_id" {
		return nil, false, nil
	}
	predField, lower, upper, sample, ok := buildCoveringRangeBounds(predicates)
	if !ok {
		return nil, false, nil
	}
	if len(predicates) > 0 && predField != field {
		return nil, false, nil
	}
	chosen, chosenType, ok := coveringDistinctSelectIndex(col, field, predicates, lower, upper, sample)
	if !ok {
		return nil, false, nil
	}
	distinctLimit := 0
	if maxScan > 0 && maxScan < math.MaxInt {
		distinctLimit = maxScan + 1
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
	}
	res, err := col.RunCoveringIndexQuery(ctx, collections.CoveringIndexQueryRequest{
		IndexName:      chosen,
		Kind:           collections.CoveringIndexQueryDistinct,
		Lower:          lower,
		Upper:          upper,
		Limit:          distinctLimit,
		MaxScanEntries: int64(maxScan),
	})
	if errors.Is(err, collections.ErrCoveringIndexScanLimitExceeded) {
		return nil, false, fmt.Errorf("Mongo gateway distinct requires a bounded scan and exceeded %d documents", maxScan)
	}
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return nil, false, err
		}
		return nil, false, nil
	}
	if maxScan > 0 && len(res.DistinctValues) > maxScan {
		return nil, false, fmt.Errorf("Mongo gateway distinct requires a bounded scan and exceeded %d documents", maxScan)
	}
	numericCount := 0
	for _, dv := range res.DistinctValues {
		if dv.Kind == collections.ProjectedScalarNull {
			return nil, false, nil
		}
		if isCoveringNumericValue(dv) {
			numericCount++
			if numericCount > maxCoveringDistinctNumericSamples {
				return nil, false, nil
			}
		}
	}

	var view *collections.CollectionReadView
	var materializer *collections.StoredDocumentJSONMaterializer
	var materializerInit bool
	var docScratch [512]byte
	docBuf := docScratch[:0]
	var idScratch [64]byte
	var valArenaStack [128]byte
	var valArena []byte
	var rawNumericStack [16]bson.RawValue
	var rawNumeric []bson.RawValue
	remainingDecimal128Normalizations := mongoQueryMaxDecimal128Normalizations
	equalityComparisons := 0
	if numericCount > 0 {
		view, err = col.OpenCollectionReadView()
		if err != nil {
			return nil, false, nil
		}
		defer func() { _ = view.Close() }()
		if numericCount*8 <= len(valArenaStack) {
			valArena = valArenaStack[:0]
		} else {
			valArena = make([]byte, 0, numericCount*8)
		}
		if numericCount <= len(rawNumericStack) {
			rawNumeric = rawNumericStack[:0]
		} else {
			rawNumeric = make([]bson.RawValue, 0, numericCount)
		}
	}

	estBytes := 32 + len(res.DistinctValues)*16
	docIdx, respBuf := bsoncore.AppendDocumentStart(make([]byte, 0, estBytes))
	arrIdx, respBuf := bsoncore.AppendArrayElementStart(respBuf, "values")
	outCount := 0
	outputBytes := findBatchOverheadBytes
	hasCtx := ctx != nil && ctx.Done() != nil
	for idxVal, dv := range res.DistinctValues {
		if hasCtx && idxVal&63 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, false, err
			}
		}
		elemKey := bsonArrayIndexKey(outCount)
		if nextBuf, approxBytes, convOK := appendCoveringIndexValueBSONCore(respBuf, elemKey, dv); convOK {
			if maxOutputBytes > 0 {
				valBytes := approxBytes + bsonArrayElementOverhead(outCount)
				if valBytes > maxOutputBytes-outputBytes {
					return nil, false, fmt.Errorf("Mongo gateway distinct result exceeds %d bytes", maxOutputBytes)
				}
				outputBytes += valBytes
			}
			respBuf = nextBuf
			outCount++
			continue
		}
		if !isCoveringNumericValue(dv) {
			return nil, false, nil
		}
		boundVal, boundOK := coveringDistinctNumericBound(dv, chosenType)
		if !boundOK {
			return nil, false, nil
		}
		bound := collections.IndexRangeBound{Value: boundVal, Inclusive: true}
		var sampleID []byte
		var foundID bool
		_, err := view.VisitIndexRangeIDs(chosen, collections.IndexRangeOptions{
			Lower: bound,
			Upper: bound,
			Limit: 1,
		}, func(id []byte) (bool, error) {
			sampleID = append(idScratch[:0], id...)
			foundID = true
			return false, nil
		})
		if err != nil || !foundID {
			return nil, false, nil
		}
		stored, format, foundDoc, err := view.GetIntoWithFormat(sampleID, docBuf[:0])
		docBuf = stored
		if err != nil || !foundDoc {
			return nil, false, nil
		}
		var rawVal bson.RawValue
		var foundField bool
		if format == collections.DocumentFormatBSON {
			if err := validateStoredBSONFrame(stored); err != nil {
				return nil, false, nil
			}
			rawVal, foundField = lookupTopLevelRawValue(bson.Raw(stored), field)
		} else {
			if !materializerInit {
				materializer, err = storedDocumentMaterializerForCollection(col)
				if err != nil {
					return nil, false, nil
				}
				materializerInit = true
			}
			bsonDoc, err := storedDocumentToBSON(col, materializer, stored)
			if err != nil {
				return nil, false, nil
			}
			rawVal, foundField = lookupTopLevelRawValue(bson.Raw(bsonDoc), field)
		}
		if !foundField || rawVal.IsZero() || rawVal.Type == bson.TypeArray || !rawVal.IsNumber() {
			return nil, false, nil
		}
		if rawVal.Type == bson.TypeDouble {
			if f, ok := rawVal.DoubleOK(); !ok || math.IsNaN(f) {
				return nil, false, nil
			}
		} else if rawVal.Type == bson.TypeDecimal128 {
			if d, ok := rawVal.Decimal128OK(); !ok || d.IsNaN() {
				return nil, false, nil
			}
		}
		start := len(valArena)
		valArena = append(valArena, rawVal.Value...)
		candidate := bson.RawValue{
			Type:  rawVal.Type,
			Value: valArena[start:len(valArena):len(valArena)],
		}
		duplicate := false
		for _, existing := range rawNumeric {
			if candidate.Type == existing.Type {
				if bytes.Equal(candidate.Value, existing.Value) {
					duplicate = true
					break
				}
				if candidate.Type == bson.TypeInt32 || candidate.Type == bson.TypeInt64 {
					continue
				}
			}
			if !rawValuesMayNeedSemanticEquality(candidate, existing) {
				continue
			}
			equalityComparisons++
			if equalityComparisons > mongoDistinctMaxEqualityComparisons {
				return nil, false, fmt.Errorf("Mongo gateway distinct equality exceeds %d comparisons", mongoDistinctMaxEqualityComparisons)
			}
			equal, err := rawValuesEqualModeBudget(candidate, existing, true, &remainingDecimal128Normalizations)
			if err != nil {
				return nil, false, fmt.Errorf("Mongo gateway distinct equality exceeds %d Decimal128 normalizations", mongoQueryMaxDecimal128Normalizations)
			}
			if equal {
				duplicate = true
				break
			}
		}
		if duplicate {
			continue
		}
		rawNumeric = append(rawNumeric, candidate)
		if maxOutputBytes > 0 {
			valBytes := len(candidate.Value) + bsonArrayElementOverhead(outCount)
			if valBytes > maxOutputBytes-outputBytes {
				return nil, false, fmt.Errorf("Mongo gateway distinct result exceeds %d bytes", maxOutputBytes)
			}
			outputBytes += valBytes
		}
		respBuf = bsoncore.AppendValueElement(respBuf, elemKey, bsoncore.Value{
			Type: bsoncore.Type(candidate.Type),
			Data: candidate.Value,
		})
		outCount++
	}
	if hasCtx {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
	}
	respBuf, err = bsoncore.AppendArrayEnd(respBuf, arrIdx)
	if err != nil {
		return nil, false, err
	}
	respBuf = bsoncore.AppendDoubleElement(respBuf, "ok", 1.0)
	respBuf, err = bsoncore.AppendDocumentEnd(respBuf, docIdx)
	if err != nil {
		return nil, false, err
	}
	return wire.Document(respBuf), true, nil
}

func tryCoveringDistinct(ctx context.Context, col *collections.Collection, field string, predicates []findPredicate, orBranches [][]findPredicate, norBranches [][]findPredicate, maxScan, maxOutputBytes int) (bson.A, bool, error) {
	if col == nil || len(orBranches) > 0 || len(norBranches) > 0 || field == "" || field == "_id" {
		return nil, false, nil
	}
	predField, lower, upper, sample, ok := buildCoveringRangeBounds(predicates)
	if !ok {
		return nil, false, nil
	}
	if len(predicates) > 0 && predField != field {
		return nil, false, nil
	}
	meta := col.MetaView()
	if meta.Options.AllowArrayValuesInIndex {
		return nil, false, nil
	}
	var chosen string
	var chosenType collections.IndexValueType
	for _, idx := range meta.Indexes {
		// Legacy single-field typed indexes omit explicit null values even when
		// Sparse==false, so an unfiltered distinct must fall back to document
		// reads to preserve null values.
		if len(predicates) == 0 && idx.ValueType != collections.IndexValueBSONOrderedV2 {
			continue
		}
		if coveringIndexMatchesField(idx, field, sample) && coveringBoundsSafeForIndex(idx, lower, upper) {
			chosen = idx.Name
			chosenType = idx.ValueType
			break
		}
	}
	if chosen == "" {
		return nil, false, nil
	}
	distinctLimit := 0
	if maxScan > 0 && maxScan < math.MaxInt {
		distinctLimit = maxScan + 1
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
	}
	res, err := col.RunCoveringIndexQuery(ctx, collections.CoveringIndexQueryRequest{
		IndexName:      chosen,
		Kind:           collections.CoveringIndexQueryDistinct,
		Lower:          lower,
		Upper:          upper,
		Limit:          distinctLimit,
		MaxScanEntries: int64(maxScan),
	})
	if errors.Is(err, collections.ErrCoveringIndexScanLimitExceeded) {
		return nil, false, fmt.Errorf("Mongo gateway distinct requires a bounded scan and exceeded %d documents", maxScan)
	}
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return nil, false, err
		}
		return nil, false, nil
	}
	if maxScan > 0 && len(res.DistinctValues) > maxScan {
		return nil, false, fmt.Errorf("Mongo gateway distinct requires a bounded scan and exceeded %d documents", maxScan)
	}
	numericCount := 0
	for _, dv := range res.DistinctValues {
		if dv.Kind == collections.ProjectedScalarNull {
			// Null vs missing semantics differ in MongoDB distinct; fall back
			// when null entries are present in the covering index.
			return nil, false, nil
		}
		if isCoveringNumericValue(dv) {
			numericCount++
			if numericCount > maxCoveringDistinctNumericSamples {
				return nil, false, nil
			}
		}
	}

	var view *collections.CollectionReadView
	var materializer *collections.StoredDocumentJSONMaterializer
	var materializerInit bool
	var docBuf []byte
	var idScratch [64]byte
	var valArena []byte
	var rawNumeric []bson.RawValue
	remainingDecimal128Normalizations := mongoQueryMaxDecimal128Normalizations
	equalityComparisons := 0
	if numericCount > 0 {
		view, err = col.OpenCollectionReadView()
		if err != nil {
			return nil, false, nil
		}
		defer func() { _ = view.Close() }()
		valArena = make([]byte, 0, numericCount*8)
		rawNumeric = make([]bson.RawValue, 0, numericCount)
	}

	out := make(bson.A, 0, len(res.DistinctValues))
	outputBytes := findBatchOverheadBytes
	hasCtx := ctx != nil && ctx.Done() != nil
	for idxVal, dv := range res.DistinctValues {
		if hasCtx && idxVal&63 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, false, err
			}
		}
		if bv, convOK := coveringIndexValueToBSON(dv); convOK {
			if maxOutputBytes > 0 {
				valBytes := coveringBSONValueApproxBytes(bv) + bsonArrayElementOverhead(len(out))
				if valBytes > maxOutputBytes-outputBytes {
					return nil, false, fmt.Errorf("Mongo gateway distinct result exceeds %d bytes", maxOutputBytes)
				}
				outputBytes += valBytes
			}
			out = append(out, bv)
			continue
		}
		if !isCoveringNumericValue(dv) {
			return nil, false, nil
		}
		boundVal, boundOK := coveringDistinctNumericBound(dv, chosenType)
		if !boundOK {
			return nil, false, nil
		}
		bound := collections.IndexRangeBound{Value: boundVal, Inclusive: true}
		var sampleID []byte
		var foundID bool
		_, err := view.VisitIndexRangeIDs(chosen, collections.IndexRangeOptions{
			Lower: bound,
			Upper: bound,
			Limit: 1,
		}, func(id []byte) (bool, error) {
			sampleID = append(idScratch[:0], id...)
			foundID = true
			return false, nil
		})
		if err != nil || !foundID {
			return nil, false, nil
		}
		stored, format, foundDoc, err := view.GetIntoWithFormat(sampleID, docBuf[:0])
		docBuf = stored
		if err != nil || !foundDoc {
			return nil, false, nil
		}
		var rawVal bson.RawValue
		if format == collections.DocumentFormatBSON {
			if err := validateStoredBSONFrame(stored); err != nil {
				return nil, false, nil
			}
			rawVal = bson.Raw(stored).Lookup(field)
		} else {
			if !materializerInit {
				materializer, err = storedDocumentMaterializerForCollection(col)
				if err != nil {
					return nil, false, nil
				}
				materializerInit = true
			}
			bsonDoc, err := storedDocumentToBSON(col, materializer, stored)
			if err != nil {
				return nil, false, nil
			}
			rawVal = bson.Raw(bsonDoc).Lookup(field)
		}
		if rawVal.IsZero() || rawVal.Type == bson.TypeArray || !rawVal.IsNumber() {
			return nil, false, nil
		}
		if rawVal.Type == bson.TypeDouble {
			if f, ok := rawVal.DoubleOK(); !ok || math.IsNaN(f) {
				return nil, false, nil
			}
		} else if rawVal.Type == bson.TypeDecimal128 {
			if d, ok := rawVal.Decimal128OK(); !ok || d.IsNaN() {
				return nil, false, nil
			}
		}
		start := len(valArena)
		valArena = append(valArena, rawVal.Value...)
		candidate := bson.RawValue{
			Type:  rawVal.Type,
			Value: valArena[start:len(valArena):len(valArena)],
		}
		duplicate := false
		for _, existing := range rawNumeric {
			if candidate.Type == existing.Type && bytes.Equal(candidate.Value, existing.Value) {
				duplicate = true
				break
			}
			if !rawValuesMayNeedSemanticEquality(candidate, existing) {
				continue
			}
			equalityComparisons++
			if equalityComparisons > mongoDistinctMaxEqualityComparisons {
				return nil, false, fmt.Errorf("Mongo gateway distinct equality exceeds %d comparisons", mongoDistinctMaxEqualityComparisons)
			}
			equal, err := rawValuesEqualModeBudget(candidate, existing, true, &remainingDecimal128Normalizations)
			if err != nil {
				return nil, false, fmt.Errorf("Mongo gateway distinct equality exceeds %d Decimal128 normalizations", mongoQueryMaxDecimal128Normalizations)
			}
			if equal {
				duplicate = true
				break
			}
		}
		if duplicate {
			continue
		}
		rawNumeric = append(rawNumeric, candidate)
		if maxOutputBytes > 0 {
			valBytes := len(candidate.Value) + bsonArrayElementOverhead(len(out))
			if valBytes > maxOutputBytes-outputBytes {
				return nil, false, fmt.Errorf("Mongo gateway distinct result exceeds %d bytes", maxOutputBytes)
			}
			outputBytes += valBytes
		}
		out = append(out, candidate)
	}
	if hasCtx {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
	}
	return out, true, nil
}
