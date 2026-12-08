package query

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"strconv"
	"time"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/zeebo/xxh3"
)

// ValueKind discriminates the active payload of a zero-boxing Value.
type ValueKind uint8

const (
	KindMissing ValueKind = iota
	KindNull
	KindBool
	KindInt64
	KindFloat64
	KindString
	KindBytes
	KindArray
	KindObject
	KindDateTime
	KindObjectID
	KindUint64
)

// String returns the human-readable name of k.
func (k ValueKind) String() string {
	switch k {
	case KindMissing:
		return "missing"
	case KindNull:
		return "null"
	case KindBool:
		return "bool"
	case KindInt64:
		return "int64"
	case KindUint64:
		return "uint64"
	case KindFloat64:
		return "float64"
	case KindString:
		return "string"
	case KindBytes:
		return "bytes"
	case KindArray:
		return "array"
	case KindObject:
		return "object"
	case KindDateTime:
		return "datetime"
	case KindObjectID:
		return "objectid"
	default:
		return fmt.Sprintf("unknown(%d)", k)
	}
}

// tsUnitMicro marks a KindInt64 Value created by fromUnixTimestamp64Micro so
// downstream timestamp functions (toUnixTimestamp, EXTRACT, toHour, dateDiff)
// preserve microsecond units through intermediate expressions such as COALESCE,
// MIN/MAX, or CASE without changing Value size or KindInt64 ordering/equality.
const tsUnitMicro uint8 = 1

// Value is a value-typed, zero-boxing query scalar or composite value.
// For KindString and KindBytes, Bytes may be borrowed from a document or arena.
// For KindArray, Elems holds array elements.
// For KindObject, Elems holds alternating key (KindString) and value pairs.
type Value struct {
	Kind   ValueKind
	Bool   bool
	tsUnit uint8
	I64    int64
	U64    uint64
	F64    float64
	Bytes  []byte
	Elems  []Value
}

// MissingValue returns a KindMissing Value.
func MissingValue() Value { return Value{Kind: KindMissing} }

// NullValue returns a KindNull Value.
func NullValue() Value { return Value{Kind: KindNull} }

// BoolValue returns a KindBool Value.
func BoolValue(b bool) Value { return Value{Kind: KindBool, Bool: b} }

// Int64Value returns a KindInt64 Value.
func Int64Value(n int64) Value { return Value{Kind: KindInt64, I64: n} }

// MicroTimestampValue returns a KindInt64 Value tagged with microsecond
// timestamp units (as produced by fromUnixTimestamp64Micro).
func MicroTimestampValue(us int64) Value { return Value{Kind: KindInt64, tsUnit: tsUnitMicro, I64: us} }

// Uint64Value returns a KindUint64 Value.
func Uint64Value(n uint64) Value { return Value{Kind: KindUint64, U64: n} }

// DateTimeValue returns a KindDateTime Value (milliseconds since Unix epoch).
func DateTimeValue(ms int64) Value { return Value{Kind: KindDateTime, I64: ms} }

// ObjectIDValue returns a KindObjectID Value (12-byte BSON ObjectID).
func ObjectIDValue(oid [12]byte) Value {
	b := make([]byte, 12)
	copy(b, oid[:])
	return Value{Kind: KindObjectID, Bytes: b}
}

// Float64Value returns a KindFloat64 Value.
func Float64Value(f float64) Value { return Value{Kind: KindFloat64, F64: f} }

// StringValue returns a KindString Value backed by string bytes.
func StringValue(s string) Value {
	if s == "" {
		return Value{Kind: KindString}
	}
	return Value{Kind: KindString, Bytes: []byte(s)}
}

// StringBytesValue returns a KindString Value referencing b without copying.
func StringBytesValue(b []byte) Value { return Value{Kind: KindString, Bytes: b} }

// BytesValue returns a KindBytes Value referencing b without copying.
func BytesValue(b []byte) Value { return Value{Kind: KindBytes, Bytes: b} }
func BytesWithSubtypeValue(b []byte, subtype byte) Value {
	return Value{Kind: KindBytes, I64: int64(subtype), Bytes: b}
}

// ArrayValue returns a KindArray Value wrapping elems.
func ArrayValue(elems []Value) Value { return Value{Kind: KindArray, Elems: elems} }

// ObjectValue returns a KindObject Value wrapping alternating key/value pairs.
func ObjectValue(kvPairs []Value) Value { return Value{Kind: KindObject, Elems: kvPairs} }

// IsNullOrMissing returns true when v is KindNull or KindMissing.
func (v Value) IsNullOrMissing() bool {
	return v.Kind == KindMissing || v.Kind == KindNull
}

// AsString returns v.Bytes as a Go string (allocates if Bytes is non-empty).
func (v Value) AsString() string {
	if len(v.Bytes) == 0 {
		return ""
	}
	return string(v.Bytes)
}

// AsStringUnsafe returns a zero-alloc string view over v.Bytes.
// Caller must ensure v.Bytes is immutable for the lifetime of the returned string.
func (v Value) AsStringUnsafe() string {
	if len(v.Bytes) == 0 {
		return ""
	}
	return unsafe.String(unsafe.SliceData(v.Bytes), len(v.Bytes))
}

// AsFloat64 converts numeric values (KindInt64, KindUint64, KindFloat64) to float64.
func (v Value) AsFloat64() (float64, bool) {
	switch v.Kind {
	case KindInt64:
		return float64(v.I64), true
	case KindUint64:
		return float64(v.U64), true
	case KindFloat64:
		return v.F64, true
	default:
		return 0, false
	}
}

// LookupObjectField finds the value for key in a KindObject Value.
func (v Value) LookupObjectField(key string) (Value, bool) {
	if v.Kind != KindObject {
		return MissingValue(), false
	}
	for i := 0; i+1 < len(v.Elems); i += 2 {
		if v.Elems[i].Kind == KindString && string(v.Elems[i].Bytes) == key {
			return v.Elems[i+1], true
		}
	}
	return MissingValue(), false
}

// NullSemantics controls NULL/Missing comparison, logical, and aggregate behavior.
type NullSemantics uint8

const (
	// NullSemanticsSQL implements SQL 3-valued logic:
	//   - NULL = NULL is Unknown (false in WHERE)
	//   - IS [NOT] NULL returns true/false
	//   - arithmetic with NULL returns NULL
	//   - SUM/AVG/MIN/MAX/COUNT(expr) ignore NULL/Missing; COUNT(*) counts all rows
	NullSemanticsSQL NullSemantics = iota

	// NullSemanticsMongo implements MongoDB BSON semantics:
	//   - Missing == Null
	//   - Null = Null is true in $match
	//   - BSON cross-type ordering
	//   - $sum ignores non-numeric values; $avg/$min/$max ignore Null/Missing
	NullSemanticsMongo
)

// String returns the name of s.
func (s NullSemantics) String() string {
	switch s {
	case NullSemanticsSQL:
		return "sql"
	case NullSemanticsMongo:
		return "mongo"
	default:
		return fmt.Sprintf("unknown(%d)", s)
	}
}

// ValueFromProjectedScalar converts a collections.ProjectedScalar into a Value
// without heap allocation.
func ValueFromProjectedScalar(ps collections.ProjectedScalar) Value {
	switch ps.Kind {
	case collections.ProjectedScalarMissing:
		return Value{Kind: KindMissing}
	case collections.ProjectedScalarNull:
		return Value{Kind: KindNull}
	case collections.ProjectedScalarBool:
		return Value{Kind: KindBool, Bool: ps.Bool}
	case collections.ProjectedScalarInt64:
		return Value{Kind: KindInt64, I64: ps.Int64}
	case collections.ProjectedScalarUint64:
		return Value{Kind: KindUint64, U64: ps.Uint64}
	case collections.ProjectedScalarFloat64:
		return Value{Kind: KindFloat64, F64: ps.Float64}
	case collections.ProjectedScalarString:
		return Value{Kind: KindString, Bytes: ps.Bytes}
	case collections.ProjectedScalarBytes:
		return Value{Kind: KindBytes, Bytes: ps.Bytes}
	default:
		if len(ps.Bytes) > 0 {
			return Value{Kind: KindBytes, Bytes: ps.Bytes}
		}
		return Value{Kind: KindNull}
	}
}

// valueFromProjectedScalarInto writes the converted ProjectedScalar into dst
// in place without copying the full Value struct on hot scan loops.
func valueFromProjectedScalarInto(dst *Value, ps *collections.ProjectedScalar) {
	if dst.Elems != nil {
		dst.Elems = nil
	}
	switch ps.Kind {
	case collections.ProjectedScalarMissing:
		dst.Kind = KindMissing
	case collections.ProjectedScalarNull:
		dst.Kind = KindNull
	case collections.ProjectedScalarBool:
		dst.Kind = KindBool
		dst.Bool = ps.Bool
	case collections.ProjectedScalarInt64:
		dst.Kind = KindInt64
		dst.I64 = ps.Int64
	case collections.ProjectedScalarUint64:
		dst.Kind = KindUint64
		dst.U64 = ps.Uint64
	case collections.ProjectedScalarFloat64:
		dst.Kind = KindFloat64
		dst.F64 = ps.Float64
	case collections.ProjectedScalarString:
		dst.Kind = KindString
		dst.Bytes = ps.Bytes
	case collections.ProjectedScalarBytes:
		dst.Kind = KindBytes
		dst.Bytes = ps.Bytes
	default:
		if len(ps.Bytes) > 0 {
			dst.Kind = KindBytes
			dst.Bytes = ps.Bytes
		} else {
			dst.Kind = KindNull
		}
	}
}

// ValueFromCoveringIndexValue converts a collections.CoveringIndexValue into a Value.
func ValueFromCoveringIndexValue(cv collections.CoveringIndexValue) Value {
	if cv.IsTime {
		return Int64Value(cv.Timestamp)
	}
	if cv.IsObjectID {
		return StringValue(cv.String)
	}
	if cv.Kind == collections.ProjectedScalarUint64 {
		if cv.Uint64 <= math.MaxInt64 {
			return Int64Value(int64(cv.Uint64))
		}
		return Uint64Value(cv.Uint64)
	}
	if cv.IsDecimal {
		if i64, err := strconv.ParseInt(cv.Decimal, 10, 64); err == nil {
			return Int64Value(i64)
		}
		if u64, err := strconv.ParseUint(cv.Decimal, 10, 64); err == nil {
			return Uint64Value(u64)
		}
		if f64, err := strconv.ParseFloat(cv.Decimal, 64); err == nil {
			return Float64Value(f64)
		}
		return StringValue(cv.Decimal)
	}
	switch cv.Kind {
	case collections.ProjectedScalarMissing:
		return MissingValue()
	case collections.ProjectedScalarNull:
		return NullValue()
	case collections.ProjectedScalarBool:
		return BoolValue(cv.Bool)
	case collections.ProjectedScalarInt64:
		return Int64Value(cv.Int64)
	case collections.ProjectedScalarUint64:
		return Uint64Value(cv.Uint64)
	case collections.ProjectedScalarFloat64:
		return Float64Value(cv.Float64)
	case collections.ProjectedScalarString:
		return StringValue(cv.String)
	case collections.ProjectedScalarBytes:
		return BytesValue([]byte(cv.String))
	default:
		return NullValue()
	}
}

// ValueToProjectedScalar converts a scalar Value to a collections.ProjectedScalar.
func ValueToProjectedScalar(v Value) (collections.ProjectedScalar, bool) {
	switch v.Kind {
	case KindMissing:
		return collections.ProjectedScalar{Kind: collections.ProjectedScalarMissing}, true
	case KindNull:
		return collections.ProjectedScalar{Kind: collections.ProjectedScalarNull}, true
	case KindBool:
		return collections.ProjectedScalar{Kind: collections.ProjectedScalarBool, Bool: v.Bool}, true
	case KindInt64:
		return collections.ProjectedScalar{Kind: collections.ProjectedScalarInt64, Int64: v.I64}, true
	case KindUint64:
		return collections.ProjectedScalar{Kind: collections.ProjectedScalarUint64, Uint64: v.U64}, true
	case KindFloat64:
		return collections.ProjectedScalar{Kind: collections.ProjectedScalarFloat64, Float64: v.F64}, true
	case KindString:
		return collections.ProjectedScalar{Kind: collections.ProjectedScalarString, Bytes: v.Bytes}, true
	case KindBytes:
		return collections.ProjectedScalar{Kind: collections.ProjectedScalarBytes, Bytes: v.Bytes}, true
	default:
		return collections.ProjectedScalar{}, false
	}
}

// ValueToAny converts v to a Go value for boundary APIs (e.g., secondary index
// predicates). Never call this in per-row hot loops.
func ValueToAny(v Value) any {
	switch v.Kind {
	case KindMissing, KindNull:
		return nil
	case KindBool:
		return v.Bool
	case KindInt64:
		return v.I64
	case KindUint64:
		return v.U64
	case KindDateTime:
		return time.UnixMilli(v.I64).UTC()
	case KindObjectID:
		return hex.EncodeToString(v.Bytes)
	case KindFloat64:
		return v.F64
	case KindString:
		return string(v.Bytes)
	case KindBytes:
		return bytes.Clone(v.Bytes)
	case KindArray:
		out := make([]any, len(v.Elems))
		for i := range v.Elems {
			out[i] = ValueToAny(v.Elems[i])
		}
		return out
	case KindObject:
		out := make(map[string]any, len(v.Elems)/2)
		for i := 0; i+1 < len(v.Elems); i += 2 {
			out[string(v.Elems[i].Bytes)] = ValueToAny(v.Elems[i+1])
		}
		return out
	default:
		return nil
	}
}

// ValueFromAny converts a Go literal into a Value (for query construction and tests).
func ValueFromAny(v any) Value {
	switch x := v.(type) {
	case nil:
		return NullValue()
	case Value:
		return x
	case bool:
		return BoolValue(x)
	case int:
		return Int64Value(int64(x))
	case int32:
		return Int64Value(int64(x))
	case int64:
		return Int64Value(x)
	case uint:
		if uint64(x) <= math.MaxInt64 {
			return Int64Value(int64(x))
		}
		return Uint64Value(uint64(x))
	case uint32:
		return Int64Value(int64(x))
	case uint64:
		if x <= math.MaxInt64 {
			return Int64Value(int64(x))
		}
		return Uint64Value(x)
	case float32:
		return Float64Value(float64(x))
	case float64:
		return Float64Value(x)
	case string:
		return StringValue(x)
	case []byte:
		return BytesValue(x)
	default:
		return StringValue(fmt.Sprint(x))
	}
}

// bsonTypeRank returns the MongoDB BSON canonical comparison rank for k.
// Missing and Null share rank 1 (Missing == Null in MongoDB).
// Int64 and Float64 share rank 2 (all BSON numbers compare numerically).
func bsonTypeRank(k ValueKind) uint8 {
	return bsonTypeRankWith(k, NullSemanticsSQL)
}

func bsonTypeRankWith(k ValueKind, semantics NullSemantics) uint8 {
	switch k {
	case KindMissing, KindNull:
		return 1
	case KindInt64, KindUint64, KindFloat64:
		return 2
	case KindDateTime:
		if semantics == NullSemanticsMongo {
			return 9
		}
		return 2
	case KindString:
		return 3
	case KindObject:
		return 4
	case KindArray:
		return 5
	case KindBytes:
		return 6
	case KindObjectID:
		return 7
	case KindBool:
		return 8
	default:
		return 10
	}
}

func compareInt64Float64(i int64, f float64) int {
	if math.IsNaN(f) {
		return 1
	}
	if math.IsInf(f, 1) {
		return -1
	}
	if math.IsInf(f, -1) {
		return 1
	}
	const maxExactInt = int64(1) << 53
	if i >= -maxExactInt && i <= maxExactInt {
		fi := float64(i)
		if fi < f {
			return -1
		}
		if fi > f {
			return 1
		}
		return 0
	}
	if f >= 9223372036854775808.0 {
		return -1
	}
	if f < -9223372036854775808.0 {
		return 1
	}
	trunc := math.Trunc(f)
	fi := int64(trunc)
	if i < fi {
		return -1
	}
	if i > fi {
		return 1
	}
	if f > trunc {
		return -1
	}
	if f < trunc {
		return 1
	}
	return 0
}

func compareInt64Uint64(i int64, u uint64) int {
	if i < 0 {
		return -1
	}
	ui := uint64(i)
	if ui < u {
		return -1
	}
	if ui > u {
		return 1
	}
	return 0
}

func compareUint64Float64(u uint64, f float64) int {
	if math.IsNaN(f) {
		return 1
	}
	if math.IsInf(f, 1) {
		return -1
	}
	if math.IsInf(f, -1) || f < 0 {
		return 1
	}
	if f >= 18446744073709551616.0 { // 2^64
		return -1
	}
	trunc := math.Trunc(f)
	fu := uint64(trunc)
	if u < fu {
		return -1
	}
	if u > fu {
		return 1
	}
	if f > trunc {
		return -1
	}
	return 0
}

func compareNumbers(a, b Value) int {
	aInt := a.Kind == KindInt64 || a.Kind == KindDateTime
	bInt := b.Kind == KindInt64 || b.Kind == KindDateTime
	if aInt && bInt {
		if a.I64 < b.I64 {
			return -1
		}
		if a.I64 > b.I64 {
			return 1
		}
		return 0
	}
	if a.Kind == KindUint64 && b.Kind == KindUint64 {
		if a.U64 < b.U64 {
			return -1
		}
		if a.U64 > b.U64 {
			return 1
		}
		return 0
	}
	if aInt && b.Kind == KindUint64 {
		return compareInt64Uint64(a.I64, b.U64)
	}
	if a.Kind == KindUint64 && bInt {
		return -compareInt64Uint64(b.I64, a.U64)
	}
	if a.Kind == KindUint64 && b.Kind == KindFloat64 {
		return compareUint64Float64(a.U64, b.F64)
	}
	if a.Kind == KindFloat64 && b.Kind == KindUint64 {
		return -compareUint64Float64(b.U64, a.F64)
	}
	if aInt && b.Kind == KindFloat64 {
		return compareInt64Float64(a.I64, b.F64)
	}
	if a.Kind == KindFloat64 && bInt {
		return -compareInt64Float64(b.I64, a.F64)
	}
	af, bf := a.F64, b.F64
	aNaN, bNaN := math.IsNaN(af), math.IsNaN(bf)
	if aNaN && bNaN {
		return 0
	}
	if aNaN {
		return -1
	}
	if bNaN {
		return 1
	}
	if af < bf {
		return -1
	}
	if af > bf {
		return 1
	}
	return 0
}

// CompareValues compares a and b under the specified NullSemantics.
// It returns (cmp, ok) where cmp is -1, 0, or +1.
// Under NullSemanticsSQL, if either a or b is Missing/Null, it returns (0, false)
// representing SQL Unknown.
// Under NullSemanticsMongo, Missing == Null returns (0, true), and cross-type
// comparisons follow BSON type ordering and always return ok == true.
func CompareValues(a, b Value, semantics NullSemantics) (int, bool) {
	if semantics == NullSemanticsSQL {
		if a.IsNullOrMissing() || b.IsNullOrMissing() {
			return 0, false
		}
	} else {
		if a.IsNullOrMissing() && b.IsNullOrMissing() {
			return 0, true
		}
	}

	ra := bsonTypeRankWith(a.Kind, semantics)
	rb := bsonTypeRankWith(b.Kind, semantics)
	if ra != rb {
		if ra < rb {
			return -1, true
		}
		return 1, true
	}

	switch ra {
	case 1:
		return 0, true
	case 2:
		return compareNumbers(a, b), true
	case 3:
		return bytes.Compare(a.Bytes, b.Bytes), true
	case 4:
		n := len(a.Elems)
		if len(b.Elems) < n {
			n = len(b.Elems)
		}
		if semantics == NullSemanticsMongo {
			for i := 0; i+1 < n; i += 2 {
				vra := bsonTypeRankWith(a.Elems[i+1].Kind, NullSemanticsMongo)
				vrb := bsonTypeRankWith(b.Elems[i+1].Kind, NullSemanticsMongo)
				if vra != vrb {
					if vra < vrb {
						return -1, true
					}
					return 1, true
				}
				if c := bytes.Compare(a.Elems[i].Bytes, b.Elems[i].Bytes); c != 0 {
					return c, true
				}
				c, ok := CompareValues(a.Elems[i+1], b.Elems[i+1], NullSemanticsMongo)
				if !ok || c != 0 {
					return c, true
				}
			}
		} else {
			for i := 0; i < n; i++ {
				if c := compareNestedValues(a.Elems[i], b.Elems[i], semantics); c != 0 {
					return c, true
				}
			}
		}
		if len(a.Elems) < len(b.Elems) {
			return -1, true
		}
		if len(a.Elems) > len(b.Elems) {
			return 1, true
		}
		return 0, true
	case 5:
		n := len(a.Elems)
		if len(b.Elems) < n {
			n = len(b.Elems)
		}
		for i := 0; i < n; i++ {
			if c := compareNestedValues(a.Elems[i], b.Elems[i], semantics); c != 0 {
				return c, true
			}
		}
		if len(a.Elems) < len(b.Elems) {
			return -1, true
		}
		if len(a.Elems) > len(b.Elems) {
			return 1, true
		}
		return 0, true
	case 6:
		if semantics == NullSemanticsMongo {
			if len(a.Bytes) != len(b.Bytes) {
				if len(a.Bytes) < len(b.Bytes) {
					return -1, true
				}
				return 1, true
			}
			if a.I64 != b.I64 {
				if a.I64 < b.I64 {
					return -1, true
				}
				return 1, true
			}
		}
		return bytes.Compare(a.Bytes, b.Bytes), true
	case 7:
		return bytes.Compare(a.Bytes, b.Bytes), true
	case 9:
		return compareNumbers(a, b), true
	case 8:
		if a.Bool == b.Bool {
			return 0, true
		}
		if !a.Bool && b.Bool {
			return -1, true
		}
		return 1, true
	default:
		return 0, true
	}
}

func compareNestedValues(a, b Value, semantics NullSemantics) int {
	aNull := a.IsNullOrMissing()
	bNull := b.IsNullOrMissing()
	if aNull || bNull {
		if aNull && bNull {
			return 0
		}
		if aNull {
			return -1
		}
		return 1
	}
	c, _ := CompareValues(a, b, semantics)
	return c
}

// CompareForSort returns a total deterministic ordering for ORDER BY.
func mongoSortKey(v Value, desc bool) Value {
	if v.Kind != KindArray || len(v.Elems) == 0 {
		return v
	}
	best := v.Elems[0]
	for _, e := range v.Elems[1:] {
		c, _ := CompareValues(e, best, NullSemanticsMongo)
		if (!desc && c < 0) || (desc && c > 0) {
			best = e
		}
	}
	return best
}

func CompareForSort(a, b Value, semantics NullSemantics, desc, nullsLast bool) int {
	if semantics == NullSemanticsMongo {
		a = mongoSortKey(a, desc)
		b = mongoSortKey(b, desc)
		aEmpty := a.Kind == KindArray && len(a.Elems) == 0
		bEmpty := b.Kind == KindArray && len(b.Elems) == 0
		if aEmpty || bEmpty {
			if aEmpty && bEmpty {
				return 0
			}
			if aEmpty {
				if desc {
					return 1
				}
				return -1
			}
			if desc {
				return -1
			}
			return 1
		}
	}
	aNull := a.IsNullOrMissing()
	bNull := b.IsNullOrMissing()
	if aNull && bNull {
		return 0
	}
	if aNull {
		if nullsLast {
			return 1
		}
		return -1
	}
	if bNull {
		if nullsLast {
			return -1
		}
		return 1
	}
	cmp, _ := CompareValues(a, b, semantics)
	if desc {
		return -cmp
	}
	return cmp
}

// ValuesEqualForGroup reports whether two values belong to the same GROUP BY /
// DISTINCT bucket. In both SQL GROUP BY and Mongo $group, NULL/Missing group
// together and Int64(n) == Float64(n).
func ValuesEqualForGroup(a, b Value, semantics NullSemantics) bool {
	if a.IsNullOrMissing() && b.IsNullOrMissing() {
		return true
	}
	if a.IsNullOrMissing() || b.IsNullOrMissing() {
		return false
	}
	c, ok := CompareValues(a, b, semantics)
	return ok && c == 0
}

// HashValue computes a canonical, zero-allocation XXH3 64-bit hash of v.
// Missing and Null hash identically, and integer-valued Float64 hashes
// identically to the equivalent Int64 so numeric equality is preserved.
func HashValue(v Value) uint64 {
	var buf [16]byte
	switch v.Kind {
	case KindMissing, KindNull:
		buf[0] = 1
		return xxh3.Hash(buf[:1])
	case KindBool:
		buf[0] = 7
		if v.Bool {
			buf[1] = 1
		}
		return xxh3.Hash(buf[:2])
	case KindInt64, KindDateTime:
		buf[0] = 2
		binary.LittleEndian.PutUint64(buf[1:9], uint64(v.I64))
		return xxh3.Hash(buf[:9])
	case KindUint64:
		if v.U64 <= math.MaxInt64 {
			buf[0] = 2
			binary.LittleEndian.PutUint64(buf[1:9], v.U64)
			return xxh3.Hash(buf[:9])
		}
		buf[0] = 23
		binary.LittleEndian.PutUint64(buf[1:9], v.U64)
		return xxh3.Hash(buf[:9])
	case KindObjectID:
		buf[0] = 8
		n := copy(buf[1:], v.Bytes)
		return xxh3.Hash(buf[:1+n])
	case KindFloat64:
		f := v.F64
		if f == 0 {
			f = 0
		}
		if !math.IsNaN(f) && !math.IsInf(f, 0) && math.Trunc(f) == f {
			if f >= -9223372036854775808.0 && f < 9223372036854775808.0 {
				buf[0] = 2
				binary.LittleEndian.PutUint64(buf[1:9], uint64(int64(f)))
				return xxh3.Hash(buf[:9])
			}
			if f >= 9223372036854775808.0 && f < 18446744073709551616.0 {
				buf[0] = 23
				binary.LittleEndian.PutUint64(buf[1:9], uint64(f))
				return xxh3.Hash(buf[:9])
			}
		}
		if math.IsNaN(f) {
			buf[0] = 2
			buf[1] = 0xFF
			return xxh3.Hash(buf[:2])
		}
		buf[0] = 22
		binary.LittleEndian.PutUint64(buf[1:9], math.Float64bits(f))
		return xxh3.Hash(buf[:9])
	case KindString:
		return xxh3.Hash(v.Bytes) ^ 0x9e3779b97f4a7c15
	case KindBytes:
		return xxh3.Hash(v.Bytes) ^ 0xc2b2ae3d27d4eb4f
	case KindArray:
		h := uint64(0x517cc1b727220a95)
		for i := range v.Elems {
			eh := HashValue(v.Elems[i])
			h ^= eh + 0x9e3779b97f4a7c15 + (h << 6) + (h >> 2)
		}
		return h
	case KindObject:
		h := uint64(0x94d049bb133111eb)
		for i := range v.Elems {
			eh := HashValue(v.Elems[i])
			h ^= eh + 0x9e3779b97f4a7c15 + (h << 6) + (h >> 2)
		}
		return h
	default:
		return 0
	}
}

// HashValueTuple computes a zero-allocation combined XXH3 hash over a slice of Values.
func HashValueTuple(vals []Value) uint64 {
	if len(vals) == 1 {
		return HashValue(vals[0])
	}
	h := uint64(0x2545f4914f6cdd1d)
	for i := range vals {
		eh := HashValue(vals[i])
		h ^= eh + 0x9e3779b97f4a7c15 + (h << 6) + (h >> 2)
	}
	return h
}

// CloneValueInto deep-copies v's borrowed Bytes and Elems slices into ba and va.
func CloneValueInto(v Value, ba *ByteArena, va *ValueArena) (Value, error) {
	switch v.Kind {
	case KindString, KindBytes, KindObjectID:
		if len(v.Bytes) == 0 {
			return Value{Kind: v.Kind, I64: v.I64}, nil
		}
		cp, err := ba.CopyBytes(v.Bytes)
		if err != nil {
			return Value{}, err
		}
		return Value{Kind: v.Kind, I64: v.I64, Bytes: cp}, nil
	case KindArray, KindObject:
		if len(v.Elems) == 0 {
			return Value{Kind: v.Kind}, nil
		}
		elems, err := va.Alloc(len(v.Elems))
		if err != nil {
			return Value{}, err
		}
		for i := range v.Elems {
			cv, err := CloneValueInto(v.Elems[i], ba, va)
			if err != nil {
				return Value{}, err
			}
			elems[i] = cv
		}
		return Value{Kind: v.Kind, Elems: elems}, nil
	default:
		return v, nil
	}
}

// CloneValueOwned returns a standalone heap-owned deep copy of v safe to return
// after execution arenas are released.
func CloneValueOwned(v Value) Value {
	switch v.Kind {
	case KindString, KindBytes, KindObjectID:
		if len(v.Bytes) == 0 {
			return Value{Kind: v.Kind, I64: v.I64}
		}
		return Value{Kind: v.Kind, I64: v.I64, Bytes: bytes.Clone(v.Bytes)}
	case KindArray, KindObject:
		if len(v.Elems) == 0 {
			return Value{Kind: v.Kind}
		}
		elems := make([]Value, len(v.Elems))
		for i := range v.Elems {
			elems[i] = CloneValueOwned(v.Elems[i])
		}
		return Value{Kind: v.Kind, Elems: elems}
	default:
		return v
	}
}

// ValueApproxBytes returns the approximate memory footprint of v in bytes.
func ValueApproxBytes(v Value) int64 {
	total := valueElemSize
	switch v.Kind {
	case KindString, KindBytes, KindObjectID:
		total += int64(len(v.Bytes))
	case KindArray, KindObject:
		for i := range v.Elems {
			total += ValueApproxBytes(v.Elems[i])
		}
	}
	return total
}

// FormatValueString formats v as a string into arena (if non-nil) or heap.
func FormatValueString(v Value, arena *ByteArena) ([]byte, error) {
	switch v.Kind {
	case KindMissing, KindNull:
		return nil, nil
	case KindString, KindBytes, KindObjectID:
		return v.Bytes, nil
	case KindBool:
		var s string
		if v.Bool {
			s = "true"
		} else {
			s = "false"
		}
		if arena != nil {
			return arena.CopyString(s)
		}
		return []byte(s), nil
	case KindInt64:
		var tmp [32]byte
		b := strconv.AppendInt(tmp[:0], v.I64, 10)
		if arena != nil {
			return arena.CopyBytes(b)
		}
		return bytes.Clone(b), nil
	case KindUint64:
		var tmp [32]byte
		b := strconv.AppendUint(tmp[:0], v.U64, 10)
		if arena != nil {
			return arena.CopyBytes(b)
		}
		return bytes.Clone(b), nil
	case KindFloat64:
		var tmp [64]byte
		b := strconv.AppendFloat(tmp[:0], v.F64, 'g', -1, 64)
		if arena != nil {
			return arena.CopyBytes(b)
		}
		return bytes.Clone(b), nil
	case KindArray:
		return formatPGArrayString(v, arena)
	default:
		s := fmt.Sprintf("<%s>", v.Kind)
		if arena != nil {
			return arena.CopyString(s)
		}
		return []byte(s), nil
	}
}

func formatPGArrayString(v Value, arena *ByteArena) ([]byte, error) {
	var buf []byte
	if err := appendPGArrayBytes(&buf, v, 1); err != nil {
		return nil, err
	}
	if arena != nil {
		return arena.CopyBytes(buf)
	}
	return buf, nil
}

func pgArrayElemNeedsQuoting(b []byte) bool {
	if len(b) == 0 {
		return true
	}
	if len(b) == 4 &&
		(b[0] == 'N' || b[0] == 'n') &&
		(b[1] == 'U' || b[1] == 'u') &&
		(b[2] == 'L' || b[2] == 'l') &&
		(b[3] == 'L' || b[3] == 'l') {
		return true
	}
	for _, c := range b {
		if c == ',' || c == '{' || c == '}' || c == '"' || c == '\\' || isPGArraySpace(c) {
			return true
		}
	}
	return false
}

func appendPGArrayBytes(buf *[]byte, v Value, depth int) error {
	if depth > maxArrayLiteralDepth {
		return fmt.Errorf("array formatting nesting depth exceeds maximum (%d)", maxArrayLiteralDepth)
	}
	if len(*buf)+2 > maxScalarStringBytes {
		return fmt.Errorf("formatted array exceeds maximum size (%d bytes)", maxScalarStringBytes)
	}
	*buf = append(*buf, '{')
	for i, elem := range v.Elems {
		if i > 0 {
			if len(*buf)+1 > maxScalarStringBytes {
				return fmt.Errorf("formatted array exceeds maximum size (%d bytes)", maxScalarStringBytes)
			}
			*buf = append(*buf, ',')
		}
		switch {
		case elem.IsNullOrMissing():
			if len(*buf)+4 > maxScalarStringBytes {
				return fmt.Errorf("formatted array exceeds maximum size (%d bytes)", maxScalarStringBytes)
			}
			*buf = append(*buf, "NULL"...)
		case elem.Kind == KindArray:
			if err := appendPGArrayBytes(buf, elem, depth+1); err != nil {
				return err
			}
		case elem.Kind == KindBytes:
			// Format as quoted PostgreSQL hex bytea literal: "\\x<hex>"
			need := 5 + 2*len(elem.Bytes)
			if len(*buf)+need > maxScalarStringBytes {
				return fmt.Errorf("formatted array exceeds maximum size (%d bytes)", maxScalarStringBytes)
			}
			const hexDigits = "0123456789abcdef"
			*buf = append(*buf, '"', '\\', '\\', 'x')
			for _, b := range elem.Bytes {
				*buf = append(*buf, hexDigits[b>>4], hexDigits[b&0x0f])
			}
			*buf = append(*buf, '"')
		case elem.Kind == KindObjectID:
			need := 2 * len(elem.Bytes)
			if len(*buf)+need > maxScalarStringBytes {
				return fmt.Errorf("formatted array exceeds maximum size (%d bytes)", maxScalarStringBytes)
			}
			const hexDigits = "0123456789abcdef"
			for _, b := range elem.Bytes {
				*buf = append(*buf, hexDigits[b>>4], hexDigits[b&0x0f])
			}
		default:
			eb, err := FormatValueString(elem, nil)
			if err != nil {
				return err
			}
			if elem.Kind == KindString && pgArrayElemNeedsQuoting(eb) {
				extra := 2
				for _, c := range eb {
					if c == '"' || c == '\\' {
						extra++
					}
				}
				if len(*buf)+len(eb)+extra > maxScalarStringBytes {
					return fmt.Errorf("formatted array exceeds maximum size (%d bytes)", maxScalarStringBytes)
				}
				*buf = append(*buf, '"')
				for _, c := range eb {
					if c == '"' || c == '\\' {
						*buf = append(*buf, '\\')
					}
					*buf = append(*buf, c)
				}
				*buf = append(*buf, '"')
			} else {
				if len(*buf)+len(eb) > maxScalarStringBytes {
					return fmt.Errorf("formatted array exceeds maximum size (%d bytes)", maxScalarStringBytes)
				}
				*buf = append(*buf, eb...)
			}
		}
	}
	if len(*buf)+1 > maxScalarStringBytes {
		return fmt.Errorf("formatted array exceeds maximum size (%d bytes)", maxScalarStringBytes)
	}
	*buf = append(*buf, '}')
	return nil
}
