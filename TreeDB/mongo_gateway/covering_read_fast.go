package mongogateway

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/snissn/gomap/TreeDB/collections"
	"go.mongodb.org/mongo-driver/v2/bson"
)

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
	if col == nil || len(orBranches) > 0 || len(norBranches) > 0 || len(predicates) == 0 {
		return 0, false, nil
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

func coveringIndexValueToBSON(valueType collections.IndexValueType, v collections.CoveringIndexValue) (any, bool) {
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
	case collections.ProjectedScalarInt64:
		// Both BSON v2 and legacy IndexValueInt64 encode int32 and int64 with the
		// same key representation; fall back to document reads so distinct
		// preserves the exact stored integer BSON type.
		return nil, false
	case collections.ProjectedScalarFloat64:
		if valueType != collections.IndexValueDouble {
			return nil, false
		}
		return v.Float64, true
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
	var (
		chosen          string
		chosenValueType collections.IndexValueType
	)
	for _, idx := range meta.Indexes {
		// Legacy single-field typed indexes omit explicit null values even when
		// Sparse==false, so an unfiltered distinct must fall back to document
		// reads to preserve null values.
		if len(predicates) == 0 && idx.ValueType != collections.IndexValueBSONOrderedV2 {
			continue
		}
		if coveringIndexMatchesField(idx, field, sample) && coveringBoundsSafeForIndex(idx, lower, upper) {
			chosen = idx.Name
			chosenValueType = idx.ValueType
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
		return nil, false, nil
	}
	if maxScan > 0 && len(res.DistinctValues) > maxScan {
		return nil, false, fmt.Errorf("Mongo gateway distinct requires a bounded scan and exceeded %d documents", maxScan)
	}
	out := make(bson.A, 0, len(res.DistinctValues))
	outputBytes := findBatchOverheadBytes
	for _, dv := range res.DistinctValues {
		if dv.Kind == collections.ProjectedScalarNull {
			// Null vs missing semantics differ in MongoDB distinct; fall back
			// when null entries are present in the covering index.
			return nil, false, nil
		}
		bv, convOK := coveringIndexValueToBSON(chosenValueType, dv)
		if !convOK {
			return nil, false, nil
		}
		if maxOutputBytes > 0 {
			valBytes := coveringBSONValueApproxBytes(bv) + bsonArrayElementOverhead(len(out))
			if valBytes > maxOutputBytes-outputBytes {
				return nil, false, fmt.Errorf("Mongo gateway distinct result exceeds %d bytes", maxOutputBytes)
			}
			outputBytes += valBytes
		}
		out = append(out, bv)
	}
	return out, true, nil
}
