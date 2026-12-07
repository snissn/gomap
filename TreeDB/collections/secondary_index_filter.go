package collections

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// IndexPartialOp identifies a scalar comparison operator supported inside
// IndexPartialFilter conditions and residual row predicates.
type IndexPartialOp string

const (
	IndexPartialOpEq     IndexPartialOp = "eq"
	IndexPartialOpNe     IndexPartialOp = "ne"
	IndexPartialOpGt     IndexPartialOp = "gt"
	IndexPartialOpGte    IndexPartialOp = "gte"
	IndexPartialOpLt     IndexPartialOp = "lt"
	IndexPartialOpLte    IndexPartialOp = "lte"
	IndexPartialOpIn     IndexPartialOp = "in"
	IndexPartialOpExists IndexPartialOp = "exists"
	IndexPartialOpIsNull IndexPartialOp = "is_null"
)

// IndexPartialCondition is one scalar predicate on a dotted document field.
type IndexPartialCondition struct {
	Field  string         `json:"field"`
	Op     IndexPartialOp `json:"op"`
	Value  any            `json:"value,omitempty"`
	Values []any          `json:"values,omitempty"`
}

// UnmarshalJSON decodes partial-filter operands with json.Decoder.UseNumber so
// 64-bit integers beyond float64 2^53 exact-integer range survive metadata
// persistence and reopen without precision loss.
func (c *IndexPartialCondition) UnmarshalJSON(data []byte) error {
	type rawCondition struct {
		Field  string         `json:"field"`
		Op     IndexPartialOp `json:"op"`
		Value  any            `json:"value,omitempty"`
		Values []any          `json:"values,omitempty"`
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var raw rawCondition
	if err := dec.Decode(&raw); err != nil {
		return err
	}
	c.Field = raw.Field
	c.Op = raw.Op
	if raw.Value != nil {
		if n, ok := raw.Value.(json.Number); ok {
			if i, ok := parseCanonicalDecimalInt64(n.String()); ok {
				c.Value = i
			} else if f, err := n.Float64(); err == nil {
				c.Value = f
			} else {
				c.Value = n
			}
		} else {
			c.Value = raw.Value
		}
	} else {
		c.Value = nil
	}
	if len(raw.Values) > 0 {
		c.Values = make([]any, len(raw.Values))
		for i, v := range raw.Values {
			if n, ok := v.(json.Number); ok {
				if iv, ok := parseCanonicalDecimalInt64(n.String()); ok {
					c.Values[i] = iv
				} else if fv, err := n.Float64(); err == nil {
					c.Values[i] = fv
				} else {
					c.Values[i] = n
				}
			} else {
				c.Values[i] = v
			}
		}
	} else {
		c.Values = nil
	}
	return nil
}

// IndexPartialFilter is a conjunction (AND) of scalar field predicates.
// Documents must satisfy every condition in Conditions to be included in a
// partial secondary index (or to pass a residual filter).
type IndexPartialFilter struct {
	Conditions []IndexPartialCondition `json:"conditions"`
}

type partialScalarKind uint8

const (
	partialScalarMissing partialScalarKind = iota
	partialScalarNull
	partialScalarBool
	partialScalarInt64
	partialScalarFloat64
	partialScalarString
)

type partialScalarValue struct {
	kind partialScalarKind
	b    bool
	i64  int64
	f64  float64
	str  string
}

type compiledPartialCondition struct {
	field  string
	path   []string
	op     IndexPartialOp
	value  partialScalarValue
	values []partialScalarValue
}

type compiledPartialFilter struct {
	conditions []compiledPartialCondition
}

// NormalizeIndexPartialFilter validates and canonicalizes a partial secondary
// index filter (e.g. normalizing integral float64 values to int64).
func NormalizeIndexPartialFilter(filter *IndexPartialFilter) (*IndexPartialFilter, error) {
	return normalizeIndexPartialFilter(filter)
}

// ValidateIndexPartialFilter validates a partial secondary index filter,
// rejecting invalid paths, unsupported operators, and non-finite floats.
func ValidateIndexPartialFilter(filter *IndexPartialFilter) error {
	_, err := normalizeIndexPartialFilter(filter)
	return err
}

func normalizeIndexPartialFilter(filter *IndexPartialFilter) (*IndexPartialFilter, error) {
	if filter == nil {
		return nil, nil
	}
	if len(filter.Conditions) == 0 {
		return nil, errors.New("partial_filter must declare at least one condition")
	}
	out := &IndexPartialFilter{
		Conditions: make([]IndexPartialCondition, len(filter.Conditions)),
	}
	for i, cond := range filter.Conditions {
		if err := ValidateIndexPath(cond.Field); err != nil {
			return nil, fmt.Errorf("partial_filter condition[%d] field: %w", i, err)
		}
		switch cond.Op {
		case IndexPartialOpEq, IndexPartialOpNe, IndexPartialOpGt, IndexPartialOpGte, IndexPartialOpLt, IndexPartialOpLte:
			if len(cond.Values) != 0 {
				return nil, fmt.Errorf("partial_filter condition[%d] op %q does not accept values slice", i, cond.Op)
			}
			normVal, err := normalizePartialFilterScalar(cond.Value)
			if err != nil {
				return nil, fmt.Errorf("partial_filter condition[%d]: %w", i, err)
			}
			out.Conditions[i] = IndexPartialCondition{
				Field: cond.Field,
				Op:    cond.Op,
				Value: normVal,
			}
		case IndexPartialOpIn:
			if cond.Value != nil {
				return nil, fmt.Errorf("partial_filter condition[%d] op %q does not accept single value", i, cond.Op)
			}
			if len(cond.Values) == 0 {
				return nil, fmt.Errorf("partial_filter condition[%d] op %q requires non-empty values", i, cond.Op)
			}
			vals := make([]any, len(cond.Values))
			for j, v := range cond.Values {
				normVal, err := normalizePartialFilterScalar(v)
				if err != nil {
					return nil, fmt.Errorf("partial_filter condition[%d] values[%d]: %w", i, j, err)
				}
				vals[j] = normVal
			}
			out.Conditions[i] = IndexPartialCondition{
				Field:  cond.Field,
				Op:     cond.Op,
				Values: vals,
			}
		case IndexPartialOpExists, IndexPartialOpIsNull:
			if len(cond.Values) != 0 {
				return nil, fmt.Errorf("partial_filter condition[%d] op %q does not accept values slice", i, cond.Op)
			}
			b, ok := cond.Value.(bool)
			if !ok {
				return nil, fmt.Errorf("partial_filter condition[%d] op %q requires bool value, got %T", i, cond.Op, cond.Value)
			}
			out.Conditions[i] = IndexPartialCondition{
				Field: cond.Field,
				Op:    cond.Op,
				Value: b,
			}
		default:
			return nil, fmt.Errorf("partial_filter condition[%d]: unsupported op %q", i, cond.Op)
		}
	}
	return out, nil
}

func normalizePartialFilterScalar(v any) (any, error) {
	switch x := v.(type) {
	case nil:
		return nil, errors.New("value is required")
	case bool:
		return x, nil
	case string:
		return x, nil
	case int:
		return int64(x), nil
	case int8:
		return int64(x), nil
	case int16:
		return int64(x), nil
	case int32:
		return int64(x), nil
	case int64:
		return x, nil
	case uint:
		if uint64(x) > math.MaxInt64 {
			return float64(x), nil
		}
		return int64(x), nil
	case uint8:
		return int64(x), nil
	case uint16:
		return int64(x), nil
	case uint32:
		return int64(x), nil
	case uint64:
		if x > math.MaxInt64 {
			return float64(x), nil
		}
		return int64(x), nil
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, errors.New("non-finite float value is unsupported")
		}
		return f, nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil, errors.New("non-finite float value is unsupported")
		}
		// Normalize finite integral float64 in [-2^63, 2^63) to int64 so
		// persisted metadata round-trips exact integer values deterministically.
		if math.Trunc(x) == x && x >= -9223372036854775808.0 && x < 9223372036854775808.0 {
			return int64(x), nil
		}
		return x, nil
	case json.Number:
		if i, ok := parseCanonicalDecimalInt64(x.String()); ok {
			return i, nil
		}
		f, err := x.Float64()
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, fmt.Errorf("invalid numeric value %q", x.String())
		}
		return f, nil
	default:
		return nil, fmt.Errorf("unsupported partial filter value type %T", v)
	}
}

func cloneIndexPartialFilter(filter *IndexPartialFilter) *IndexPartialFilter {
	if filter == nil {
		return nil
	}
	out := &IndexPartialFilter{
		Conditions: make([]IndexPartialCondition, len(filter.Conditions)),
	}
	for i, c := range filter.Conditions {
		cp := IndexPartialCondition{
			Field: c.Field,
			Op:    c.Op,
			Value: c.Value,
		}
		if len(c.Values) > 0 {
			cp.Values = append([]any(nil), c.Values...)
		}
		out.Conditions[i] = cp
	}
	return out
}

func indexPartialFilterValuesEqual(a, b *IndexPartialFilter) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if len(a.Conditions) != len(b.Conditions) {
		return false
	}
	for i := range a.Conditions {
		ca, cb := a.Conditions[i], b.Conditions[i]
		if ca.Field != cb.Field || ca.Op != cb.Op || len(ca.Values) != len(cb.Values) {
			return false
		}
		if !partialAnyValuesEqual(ca.Value, cb.Value) {
			return false
		}
		for j := range ca.Values {
			if !partialAnyValuesEqual(ca.Values[j], cb.Values[j]) {
				return false
			}
		}
	}
	return true
}

func partialAnyValuesEqual(a, b any) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	sa, okA := toPartialScalar(a)
	sb, okB := toPartialScalar(b)
	if !okA || !okB {
		return a == b
	}
	cmp, comparable := comparePartialScalars(sa, sb)
	return comparable && cmp == 0
}

func compilePartialFilter(filter *IndexPartialFilter) (*compiledPartialFilter, error) {
	if filter == nil {
		return nil, nil
	}
	norm, err := normalizeIndexPartialFilter(filter)
	if err != nil {
		return nil, err
	}
	out := &compiledPartialFilter{
		conditions: make([]compiledPartialCondition, len(norm.Conditions)),
	}
	for i, c := range norm.Conditions {
		cc := compiledPartialCondition{
			field: c.Field,
			path:  splitIndexPath(c.Field),
			op:    c.Op,
		}
		if c.Op == IndexPartialOpIn {
			cc.values = make([]partialScalarValue, len(c.Values))
			for j, v := range c.Values {
				sv, ok := toPartialScalar(v)
				if !ok {
					return nil, fmt.Errorf("collections: unsupported partial filter value %T", v)
				}
				cc.values[j] = sv
			}
		} else {
			sv, ok := toPartialScalar(c.Value)
			if !ok {
				return nil, fmt.Errorf("collections: unsupported partial filter value %T", c.Value)
			}
			cc.value = sv
		}
		out.conditions[i] = cc
	}
	return out, nil
}

func toPartialScalar(v any) (partialScalarValue, bool) {
	switch x := v.(type) {
	case nil:
		return partialScalarValue{kind: partialScalarNull}, true
	case bool:
		return partialScalarValue{kind: partialScalarBool, b: x}, true
	case string:
		return partialScalarValue{kind: partialScalarString, str: x}, true
	case int:
		return partialScalarValue{kind: partialScalarInt64, i64: int64(x)}, true
	case int32:
		return partialScalarValue{kind: partialScalarInt64, i64: int64(x)}, true
	case int64:
		return partialScalarValue{kind: partialScalarInt64, i64: x}, true
	case uint64:
		if x <= math.MaxInt64 {
			return partialScalarValue{kind: partialScalarInt64, i64: int64(x)}, true
		}
		return partialScalarValue{kind: partialScalarFloat64, f64: float64(x)}, true
	case float32:
		return partialScalarValue{kind: partialScalarFloat64, f64: float64(x)}, true
	case float64:
		return partialScalarValue{kind: partialScalarFloat64, f64: x}, true
	case json.Number:
		if i, ok := parseCanonicalDecimalInt64(x.String()); ok {
			return partialScalarValue{kind: partialScalarInt64, i64: i}, true
		}
		if f, err := x.Float64(); err == nil {
			return partialScalarValue{kind: partialScalarFloat64, f64: f}, true
		}
		return partialScalarValue{}, false
	case time.Time:
		return partialScalarValue{kind: partialScalarInt64, i64: x.UnixMilli()}, true
	default:
		return partialScalarValue{}, false
	}
}

func bsonRawValueToPartialScalar(v bson.RawValue) (partialScalarValue, bool) {
	if v.Type == 0 {
		return partialScalarValue{kind: partialScalarMissing}, true
	}
	switch v.Type {
	case bson.TypeNull:
		return partialScalarValue{kind: partialScalarNull}, true
	case bson.TypeBoolean:
		b, ok := v.BooleanOK()
		if !ok {
			return partialScalarValue{}, false
		}
		return partialScalarValue{kind: partialScalarBool, b: b}, true
	case bson.TypeInt32:
		i, ok := v.Int32OK()
		if !ok {
			return partialScalarValue{}, false
		}
		return partialScalarValue{kind: partialScalarInt64, i64: int64(i)}, true
	case bson.TypeInt64:
		i, ok := v.Int64OK()
		if !ok {
			return partialScalarValue{}, false
		}
		return partialScalarValue{kind: partialScalarInt64, i64: i}, true
	case bson.TypeDouble:
		f, ok := v.DoubleOK()
		if !ok || math.IsNaN(f) {
			return partialScalarValue{}, false
		}
		return partialScalarValue{kind: partialScalarFloat64, f64: f}, true
	case bson.TypeDecimal128:
		d, ok := v.Decimal128OK()
		if !ok {
			return partialScalarValue{}, false
		}
		if u, err := strconv.ParseUint(d.String(), 10, 64); err == nil && u > math.MaxInt64 {
			return partialScalarValue{kind: partialScalarFloat64, f64: float64(u)}, true
		}
		return partialScalarValue{}, false
	case bson.TypeString:
		s, ok := v.StringValueOK()
		if !ok {
			return partialScalarValue{}, false
		}
		return partialScalarValue{kind: partialScalarString, str: s}, true
	case bson.TypeDateTime:
		dt, ok := v.DateTimeOK()
		if !ok {
			return partialScalarValue{}, false
		}
		return partialScalarValue{kind: partialScalarInt64, i64: dt}, true
	default:
		return partialScalarValue{}, false
	}
}

func projectedScalarToPartialScalar(v ProjectedScalar) (partialScalarValue, bool) {
	switch v.Kind {
	case ProjectedScalarMissing:
		return partialScalarValue{kind: partialScalarMissing}, true
	case ProjectedScalarNull:
		return partialScalarValue{kind: partialScalarNull}, true
	case ProjectedScalarBool:
		return partialScalarValue{kind: partialScalarBool, b: v.Bool}, true
	case ProjectedScalarInt64:
		return partialScalarValue{kind: partialScalarInt64, i64: v.Int64}, true
	case ProjectedScalarUint64:
		if v.Uint64 <= math.MaxInt64 {
			return partialScalarValue{kind: partialScalarInt64, i64: int64(v.Uint64)}, true
		}
		return partialScalarValue{kind: partialScalarFloat64, f64: float64(v.Uint64)}, true
	case ProjectedScalarFloat64:
		return partialScalarValue{kind: partialScalarFloat64, f64: v.Float64}, true
	case ProjectedScalarString:
		return partialScalarValue{kind: partialScalarString, str: string(v.Bytes)}, true
	default:
		return partialScalarValue{}, false
	}
}

func comparePartialScalars(a, b partialScalarValue) (int, bool) {
	if a.kind == b.kind {
		switch a.kind {
		case partialScalarBool:
			if a.b == b.b {
				return 0, true
			}
			if !a.b && b.b {
				return -1, true
			}
			return 1, true
		case partialScalarInt64:
			if a.i64 < b.i64 {
				return -1, true
			}
			if a.i64 > b.i64 {
				return 1, true
			}
			return 0, true
		case partialScalarFloat64:
			if math.IsNaN(a.f64) || math.IsNaN(b.f64) {
				return 0, false
			}
			if a.f64 < b.f64 {
				return -1, true
			}
			if a.f64 > b.f64 {
				return 1, true
			}
			return 0, true
		case partialScalarString:
			if a.str < b.str {
				return -1, true
			}
			if a.str > b.str {
				return 1, true
			}
			return 0, true
		}
		return 0, false
	}
	// Cross-type exact numeric comparison (int64 <-> float64).
	if a.kind == partialScalarInt64 && b.kind == partialScalarFloat64 {
		return compareInt64Float64(a.i64, b.f64)
	}
	if a.kind == partialScalarFloat64 && b.kind == partialScalarInt64 {
		c, ok := compareInt64Float64(b.i64, a.f64)
		return -c, ok
	}
	return 0, false
}

func compareInt64Float64(i int64, f float64) (int, bool) {
	if math.IsNaN(f) {
		return 0, false
	}
	if math.IsInf(f, 1) {
		return -1, true
	}
	if math.IsInf(f, -1) {
		return 1, true
	}
	if f >= 9223372036854775808.0 { // 2^63
		return -1, true
	}
	if f < -9223372036854775808.0 { // -2^63
		return 1, true
	}
	fi := float64(i)
	if fi < f {
		return -1, true
	}
	if fi > f {
		return 1, true
	}
	// fi == f; check exact integer representation when |i| > 2^53.
	if i > (1<<53) || i < -(1<<53) {
		// f is an exact integer in [-2^63, 2^63) because |f| >= 2^53.
		if fInt := int64(f); i < fInt {
			return -1, true
		} else if i > fInt {
			return 1, true
		}
	}
	return 0, true
}

func (c compiledPartialCondition) matchesScalar(sv partialScalarValue, present bool) bool {
	if c.op == IndexPartialOpExists {
		return present == c.value.b
	}
	if c.op == IndexPartialOpIsNull {
		isNull := !present || sv.kind == partialScalarMissing || sv.kind == partialScalarNull
		return isNull == c.value.b
	}
	if !present || sv.kind == partialScalarMissing || sv.kind == partialScalarNull {
		if c.op == IndexPartialOpNe {
			return true
		}
		return false
	}
	switch c.op {
	case IndexPartialOpEq:
		cmp, ok := comparePartialScalars(sv, c.value)
		return ok && cmp == 0
	case IndexPartialOpNe:
		cmp, ok := comparePartialScalars(sv, c.value)
		return !ok || cmp != 0
	case IndexPartialOpGt:
		cmp, ok := comparePartialScalars(sv, c.value)
		return ok && cmp > 0
	case IndexPartialOpGte:
		cmp, ok := comparePartialScalars(sv, c.value)
		return ok && cmp >= 0
	case IndexPartialOpLt:
		cmp, ok := comparePartialScalars(sv, c.value)
		return ok && cmp < 0
	case IndexPartialOpLte:
		cmp, ok := comparePartialScalars(sv, c.value)
		return ok && cmp <= 0
	case IndexPartialOpIn:
		for _, candidate := range c.values {
			if cmp, ok := comparePartialScalars(sv, candidate); ok && cmp == 0 {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func (f *compiledPartialFilter) matchesJSONObject(obj map[string]any) bool {
	if f == nil {
		return true
	}
	for _, cond := range f.conditions {
		vals, found := extractPartialValuesFromAny(obj, cond.path)
		if !found {
			if !cond.matchesScalar(partialScalarValue{kind: partialScalarMissing}, false) {
				return false
			}
			continue
		}
		if cond.op == IndexPartialOpExists {
			if !cond.value.b {
				return false
			}
			continue
		}
		matched := false
		for _, elem := range vals {
			sv, ok := toPartialScalar(elem)
			if !ok {
				if cond.op == IndexPartialOpNe || (cond.op == IndexPartialOpIsNull && !cond.value.b) {
					matched = true
					break
				}
				continue
			}
			if cond.matchesScalar(sv, true) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

func (f *compiledPartialFilter) matchesBSON(raw bson.Raw) (bool, error) {
	if f == nil {
		return true, nil
	}
	for _, cond := range f.conditions {
		vals, found, fromArray, err := bsonIndexValuesForPath(raw, cond.path)
		if err != nil {
			return false, err
		}
		if !found {
			if !cond.matchesScalar(partialScalarValue{kind: partialScalarMissing}, false) {
				return false, nil
			}
			continue
		}
		if cond.op == IndexPartialOpExists {
			if !cond.value.b {
				return false, nil
			}
			continue
		}
		if fromArray {
			matched := false
			for _, elem := range vals {
				sv, ok := bsonRawValueToPartialScalar(elem)
				if !ok {
					if cond.op == IndexPartialOpNe || (cond.op == IndexPartialOpIsNull && !cond.value.b) {
						matched = true
						break
					}
					continue
				}
				if cond.matchesScalar(sv, true) {
					matched = true
					break
				}
			}
			if !matched {
				return false, nil
			}
			continue
		}
		if len(vals) == 0 {
			if !cond.matchesScalar(partialScalarValue{kind: partialScalarMissing}, false) {
				return false, nil
			}
			continue
		}
		sv, ok := bsonRawValueToPartialScalar(vals[0])
		if !ok {
			if cond.op == IndexPartialOpNe {
				continue
			}
			return false, nil
		}
		if !cond.matchesScalar(sv, true) {
			return false, nil
		}
	}
	return true, nil
}

func templateV1ExtractPathValues(root templateV1ObjectRef, path []string, resolver templateV1Resolver) ([]any, bool, error) {
	if len(path) == 0 {
		return nil, false, nil
	}
	rawVal, found, err := templateV1ObjectFieldValue(root, path[0], resolver)
	if err != nil || !found || len(rawVal) == 0 {
		return nil, false, err
	}
	pos := 0
	val, err := decodeTemplateV1Value(rawVal, &pos, resolver)
	if err != nil {
		return nil, false, err
	}
	vals, anyFound := extractPartialValuesFromAny(val, path[1:])
	return vals, anyFound, nil
}

func extractPartialValuesFromAny(cur any, rest []string) ([]any, bool) {
	if len(rest) == 0 {
		if arr, ok := cur.([]any); ok {
			return arr, true
		}
		return []any{cur}, true
	}
	switch node := cur.(type) {
	case map[string]any:
		next, ok := node[rest[0]]
		if !ok {
			return nil, false
		}
		return extractPartialValuesFromAny(next, rest[1:])
	case []any:
		var out []any
		anyFound := false
		for _, elem := range node {
			sub, ok := extractPartialValuesFromAny(elem, rest)
			if ok {
				anyFound = true
				out = append(out, sub...)
			}
		}
		return out, anyFound
	default:
		return nil, false
	}
}

func (f *compiledPartialFilter) matchesTemplateV1(root templateV1ObjectRef, resolver templateV1Resolver) (bool, error) {
	if f == nil {
		return true, nil
	}
	for _, cond := range f.conditions {
		vals, found, err := templateV1ExtractPathValues(root, cond.path, resolver)
		if err != nil {
			return false, err
		}
		if !found {
			if !cond.matchesScalar(partialScalarValue{kind: partialScalarMissing}, false) {
				return false, nil
			}
			continue
		}
		if cond.op == IndexPartialOpExists {
			if !cond.value.b {
				return false, nil
			}
			continue
		}
		matched := false
		for _, elem := range vals {
			sv, ok := toPartialScalar(elem)
			if !ok {
				if cond.op == IndexPartialOpNe || (cond.op == IndexPartialOpIsNull && !cond.value.b) {
					matched = true
					break
				}
				continue
			}
			if cond.matchesScalar(sv, true) {
				matched = true
				break
			}
		}
		if !matched {
			return false, nil
		}
	}
	return true, nil
}

func (f *compiledPartialFilter) matchesDocumentBytes(raw []byte, format DocumentFormat, resolver templateV1Resolver) (bool, error) {
	if f == nil {
		return true, nil
	}
	switch normalizedDocumentFormat(format) {
	case DocumentFormatBSON:
		return f.matchesBSON(bson.Raw(raw))
	case DocumentFormatTemplateV1:
		root, err := parseTemplateV1StoredDocument(raw)
		if err != nil {
			return false, err
		}
		return f.matchesTemplateV1(root, resolver)
	default:
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		var obj map[string]any
		if err := dec.Decode(&obj); err != nil {
			return false, err
		}
		return f.matchesJSONObject(obj), nil
	}
}

func (f *compiledPartialFilter) matchesProjectedSlots(slots []ProjectedScalar, fieldToSlot map[string]int) (matched bool, needsFallback bool) {
	if f == nil {
		return true, false
	}
	for _, cond := range f.conditions {
		slotIdx, ok := fieldToSlot[cond.field]
		if !ok || slotIdx < 0 || slotIdx >= len(slots) {
			return false, false
		}
		ps := slots[slotIdx]
		if ps.Kind == ProjectedScalarOther ||
			(ps.Kind == ProjectedScalarMissing && len(cond.path) > 1) ||
			(ps.Kind == ProjectedScalarFloat64 && (ps.Float64 >= float64(1<<53) || ps.Float64 <= -float64(1<<53))) {
			// Field is an array/object, a multi-segment path that may traverse an
			// intermediate array, or a float64 outside exact 53-bit integer precision
			// (e.g. JSON scientific-notation int64 like 9007199254740993e0); fall back
			// to exact full-document evaluation.
			return false, true
		}
		present := ps.Kind != ProjectedScalarMissing
		if cond.op == IndexPartialOpExists {
			if present != cond.value.b {
				return false, false
			}
			continue
		}
		sv, ok := projectedScalarToPartialScalar(ps)
		if !ok {
			if cond.op == IndexPartialOpNe || (cond.op == IndexPartialOpIsNull && !cond.value.b) {
				continue
			}
			return false, false
		}
		if !cond.matchesScalar(sv, present) {
			return false, false
		}
	}
	return true, false
}
