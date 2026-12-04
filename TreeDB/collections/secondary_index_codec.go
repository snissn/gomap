package collections

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// CoveringIndexValue holds one lossless scalar component value decoded directly
// from a secondary B+Tree index key without reading the primary row or value log.
type CoveringIndexValue struct {
	Kind            ProjectedScalarKind
	Bool            bool
	Int64           int64
	Uint64          uint64
	Float64         float64
	String          string
	Timestamp       int64 // unix milliseconds for BSON DateTime/Timestamp values
	IsTime          bool
	IsBSONTimestamp bool
	TimestampT      uint32
	TimestampI      uint32
	IsObjectID      bool
	IsDecimal       bool
	Decimal         string // exact canonical decimal string when decoded from v2 number
}

func (v CoveringIndexValue) equal(other CoveringIndexValue) bool {
	if v.IsTime != other.IsTime || v.IsBSONTimestamp != other.IsBSONTimestamp || v.IsObjectID != other.IsObjectID {
		return false
	}
	if v.IsBSONTimestamp {
		return v.TimestampT == other.TimestampT && v.TimestampI == other.TimestampI
	}
	if v.IsTime {
		return v.Timestamp == other.Timestamp
	}
	if v.IsObjectID {
		return v.String == other.String
	}
	if v.IsDecimal || other.IsDecimal {
		cmp, ok := compareCoveringNumericValues(v, other)
		return ok && cmp == 0
	}
	if v.Kind != other.Kind {
		return false
	}
	switch v.Kind {
	case ProjectedScalarMissing, ProjectedScalarNull:
		return true
	case ProjectedScalarBool:
		return v.Bool == other.Bool
	case ProjectedScalarInt64:
		return v.Int64 == other.Int64
	case ProjectedScalarUint64:
		return v.Uint64 == other.Uint64
	case ProjectedScalarFloat64:
		if math.IsNaN(v.Float64) && math.IsNaN(other.Float64) {
			return true
		}
		return v.Float64 == other.Float64
	case ProjectedScalarString, ProjectedScalarBytes:
		return v.String == other.String
	default:
		return v.String == other.String
	}
}

type normalizedDecimal struct {
	sign   int    // -1, 0, +1
	digits string // significant digits without leading or trailing zeros
	exp    int    // base-10 scientific exponent: value = sign * 0.<digits> * 10^exp
}

func parseNormalizedDecimal(s string) (normalizedDecimal, bool) {
	if len(s) == 0 {
		return normalizedDecimal{}, false
	}
	neg := false
	switch s[0] {
	case '-':
		neg = true
		s = s[1:]
	case '+':
		s = s[1:]
	}
	if len(s) == 0 {
		return normalizedDecimal{}, false
	}
	mantissa := s
	exp := 0
	for i := 0; i < len(s); i++ {
		if s[i] == 'e' || s[i] == 'E' {
			mantissa = s[:i]
			var err error
			exp, err = strconv.Atoi(s[i+1:])
			if err != nil {
				return normalizedDecimal{}, false
			}
			break
		}
	}
	if len(mantissa) == 0 {
		return normalizedDecimal{}, false
	}
	digits := make([]byte, 0, len(mantissa))
	dotSeen := false
	fracDigits := 0
	for i := 0; i < len(mantissa); i++ {
		ch := mantissa[i]
		if ch == '.' {
			if dotSeen {
				return normalizedDecimal{}, false
			}
			dotSeen = true
			continue
		}
		if ch < '0' || ch > '9' {
			return normalizedDecimal{}, false
		}
		if dotSeen {
			fracDigits++
		}
		if len(digits) == 0 && ch == '0' {
			continue
		}
		digits = append(digits, ch)
	}
	// Trim trailing zeros; each digit in digits contributes to sciExp = exp - fracDigits + len(digits).
	sciExp := exp - fracDigits + len(digits)
	for len(digits) > 0 && digits[len(digits)-1] == '0' {
		digits = digits[:len(digits)-1]
	}
	if len(digits) == 0 {
		return normalizedDecimal{sign: 0}, true
	}
	sign := 1
	if neg {
		sign = -1
	}
	return normalizedDecimal{sign: sign, digits: string(digits), exp: sciExp}, true
}

func compareNormalizedDecimals(da, db normalizedDecimal) int {
	if da.sign != db.sign {
		if da.sign < db.sign {
			return -1
		}
		return 1
	}
	if da.sign == 0 {
		return 0
	}
	cmp := 0
	if da.exp < db.exp {
		cmp = -1
	} else if da.exp > db.exp {
		cmp = 1
	} else if da.digits < db.digits {
		cmp = -1
	} else if da.digits > db.digits {
		cmp = 1
	}
	if da.sign < 0 {
		cmp = -cmp
	}
	return cmp
}

func coveringNumericDecimal(v CoveringIndexValue) (normalizedDecimal, bool) {
	if v.IsTime || v.IsBSONTimestamp || v.IsObjectID {
		return normalizedDecimal{}, false
	}
	if v.IsDecimal && v.Decimal != "" {
		return parseNormalizedDecimal(v.Decimal)
	}
	switch v.Kind {
	case ProjectedScalarInt64:
		return parseNormalizedDecimal(strconv.FormatInt(v.Int64, 10))
	case ProjectedScalarUint64:
		return parseNormalizedDecimal(strconv.FormatUint(v.Uint64, 10))
	case ProjectedScalarFloat64:
		if math.IsNaN(v.Float64) || math.IsInf(v.Float64, 0) {
			return normalizedDecimal{}, false
		}
		return parseNormalizedDecimal(strconv.FormatFloat(v.Float64, 'e', -1, 64))
	default:
		return normalizedDecimal{}, false
	}
}

func compareCoveringNumericValues(a, b CoveringIndexValue) (int, bool) {
	// Handle non-decimal NaN / +-Inf (decimal values outside float64 range set
	// IsDecimal=true and compare via exact decimal string, not float64 +-Inf).
	aSpecial := !a.IsDecimal && a.Kind == ProjectedScalarFloat64 && (math.IsNaN(a.Float64) || math.IsInf(a.Float64, 0))
	bSpecial := !b.IsDecimal && b.Kind == ProjectedScalarFloat64 && (math.IsNaN(b.Float64) || math.IsInf(b.Float64, 0))
	if aSpecial || bSpecial {
		aNaN := aSpecial && math.IsNaN(a.Float64)
		bNaN := bSpecial && math.IsNaN(b.Float64)
		if aNaN || bNaN {
			if aNaN && bNaN {
				return 0, true
			}
			if aNaN {
				return -1, true
			}
			return 1, true
		}
		if aSpecial && bSpecial {
			if a.Float64 < b.Float64 {
				return -1, true
			}
			if a.Float64 > b.Float64 {
				return 1, true
			}
			return 0, true
		}
		if aSpecial {
			if math.IsInf(a.Float64, 1) {
				return 1, true
			}
			return -1, true
		}
		if math.IsInf(b.Float64, 1) {
			return -1, true
		}
		return 1, true
	}
	da, okA := coveringNumericDecimal(a)
	db, okB := coveringNumericDecimal(b)
	if !okA || !okB {
		return 0, false
	}
	if da.sign != db.sign {
		if da.sign < db.sign {
			return -1, true
		}
		return 1, true
	}
	if da.sign == 0 {
		return 0, true
	}
	cmp := 0
	if da.exp < db.exp {
		cmp = -1
	} else if da.exp > db.exp {
		cmp = 1
	} else if da.digits < db.digits {
		cmp = -1
	} else if da.digits > db.digits {
		cmp = 1
	}
	if da.sign < 0 {
		cmp = -cmp
	}
	return cmp, true
}

// coveringValueTypeRank returns the canonical BSON ordered-v2 cross-type sort
// rank matching bson_index_key_codec_v2.go tag ordering:
// Missing < Null < Number < String < Binary < ObjectID < Bool < DateTime < Timestamp.
func coveringValueTypeRank(v CoveringIndexValue) int {
	if v.IsBSONTimestamp {
		return 8
	}
	if v.IsTime {
		return 7
	}
	if v.IsObjectID {
		return 5
	}
	if v.IsDecimal {
		return 2
	}
	switch v.Kind {
	case ProjectedScalarMissing:
		return 0
	case ProjectedScalarNull:
		return 1
	case ProjectedScalarInt64, ProjectedScalarUint64, ProjectedScalarFloat64:
		return 2
	case ProjectedScalarString:
		return 3
	case ProjectedScalarBytes:
		return 4
	case ProjectedScalarBool:
		return 6
	default:
		return 9
	}
}

func compareCoveringIndexValues(a, b CoveringIndexValue) (int, bool) {
	ra, rb := coveringValueTypeRank(a), coveringValueTypeRank(b)
	if ra < rb {
		return -1, true
	}
	if ra > rb {
		return 1, true
	}
	switch ra {
	case 0, 1:
		return 0, true
	case 2:
		if a.IsDecimal || b.IsDecimal {
			return compareCoveringNumericValues(a, b)
		}
		if a.Kind == ProjectedScalarInt64 && b.Kind == ProjectedScalarInt64 {
			if a.Int64 < b.Int64 {
				return -1, true
			}
			if a.Int64 > b.Int64 {
				return 1, true
			}
			return 0, true
		}
		if a.Kind == ProjectedScalarUint64 && b.Kind == ProjectedScalarUint64 {
			if a.Uint64 < b.Uint64 {
				return -1, true
			}
			if a.Uint64 > b.Uint64 {
				return 1, true
			}
			return 0, true
		}
		if a.Kind == ProjectedScalarInt64 && b.Kind == ProjectedScalarUint64 {
			return lmCompareInt64Uint64(a.Int64, b.Uint64), true
		}
		if a.Kind == ProjectedScalarUint64 && b.Kind == ProjectedScalarInt64 {
			return -lmCompareInt64Uint64(b.Int64, a.Uint64), true
		}
		if a.Kind == ProjectedScalarUint64 && b.Kind == ProjectedScalarFloat64 {
			return lmCompareUint64Float64(a.Uint64, b.Float64), true
		}
		if a.Kind == ProjectedScalarFloat64 && b.Kind == ProjectedScalarUint64 {
			return -lmCompareUint64Float64(b.Uint64, a.Float64), true
		}
		if a.Kind == ProjectedScalarFloat64 && b.Kind == ProjectedScalarFloat64 {
			aNaN, bNaN := math.IsNaN(a.Float64), math.IsNaN(b.Float64)
			if aNaN || bNaN {
				if aNaN && bNaN {
					return 0, true
				}
				if aNaN {
					return -1, true
				}
				return 1, true
			}
			if a.Float64 < b.Float64 {
				return -1, true
			}
			if a.Float64 > b.Float64 {
				return 1, true
			}
			return 0, true
		}
		if a.Kind == ProjectedScalarInt64 && b.Kind == ProjectedScalarFloat64 {
			if math.IsNaN(b.Float64) {
				return 1, true
			}
			return compareInt64Float64(a.Int64, b.Float64)
		}
		if a.Kind == ProjectedScalarFloat64 && b.Kind == ProjectedScalarInt64 {
			if math.IsNaN(a.Float64) {
				return -1, true
			}
			c, ok := compareInt64Float64(b.Int64, a.Float64)
			return -c, ok
		}
		return 0, false
	case 3, 4, 5:
		if a.String < b.String {
			return -1, true
		}
		if a.String > b.String {
			return 1, true
		}
		return 0, true
	case 6:
		if a.Bool == b.Bool {
			return 0, true
		}
		if !a.Bool && b.Bool {
			return -1, true
		}
		return 1, true
	case 7:
		if a.Timestamp < b.Timestamp {
			return -1, true
		}
		if a.Timestamp > b.Timestamp {
			return 1, true
		}
		return 0, true
	case 8:
		if a.TimestampT < b.TimestampT {
			return -1, true
		}
		if a.TimestampT > b.TimestampT {
			return 1, true
		}
		if a.TimestampI < b.TimestampI {
			return -1, true
		}
		if a.TimestampI > b.TimestampI {
			return 1, true
		}
		return 0, true
	default:
		return 0, false
	}
}

// appendAnyIndexKeyComponentV2 encodes a Go/JSON/BSON scalar into the shared
// lossless, order-preserving v2 secondary index key component representation.
func appendAnyIndexKeyComponentV2(dst []byte, value any, found bool) ([]byte, []byte, error) {
	if !found {
		return appendBSONIndexKeyComponentV2(dst, bson.RawValue{})
	}
	switch v := value.(type) {
	case bson.RawValue:
		return appendBSONIndexKeyComponentV2(dst, v)
	case nil:
		return appendBSONIndexKeyComponentV2(dst, bson.RawValue{Type: bson.TypeNull})
	case bool:
		b := byte(0)
		if v {
			b = 1
		}
		return appendBSONIndexKeyComponentV2(dst, bson.RawValue{Type: bson.TypeBoolean, Value: []byte{b}})
	case []byte:
		start := len(dst)
		if start > math.MaxInt-bsonIndexKeyComponentV2MaxBytes {
			return dst, nil, errBSONIndexKeyV2TooLarge
		}
		if len(v) > bsonIndexKeyComponentV2MaxBytes-4 {
			return dst, nil, fmt.Errorf("%w: binary length %d", errBSONIndexKeyV2TooLarge, len(v))
		}
		escapedLen := len(v)
		for i := 0; i < len(v); i++ {
			if v[i] == 0 {
				escapedLen++
			}
		}
		if escapedLen > bsonIndexKeyComponentV2MaxBytes-4 {
			return dst, nil, fmt.Errorf("%w: escaped binary length %d", errBSONIndexKeyV2TooLarge, escapedLen)
		}
		dst = append(dst, bsonIndexKeyComponentV2AscendingMarker, bsonIndexKeyTagBinaryV2)
		for i := 0; i < len(v); i++ {
			if v[i] == 0 {
				dst = append(dst, 0, 0xff)
			} else {
				dst = append(dst, v[i])
			}
		}
		dst = append(dst, 0, 0)
		return dst, dst[start:len(dst):len(dst)], nil
	case string:
		if !utf8.ValidString(v) {
			return dst, nil, fmt.Errorf("%w: invalid UTF-8 string", errBSONIndexKeyV2Malformed)
		}
		start := len(dst)
		if start > math.MaxInt-bsonIndexKeyComponentV2MaxBytes {
			return dst, nil, errBSONIndexKeyV2TooLarge
		}
		if len(v) > bsonIndexKeyComponentV2MaxBytes-4 {
			return dst, nil, fmt.Errorf("%w: string length %d", errBSONIndexKeyV2TooLarge, len(v))
		}
		escapedLen := len(v)
		for i := 0; i < len(v); i++ {
			if v[i] == 0 {
				escapedLen++
			}
		}
		if escapedLen > bsonIndexKeyComponentV2MaxBytes-4 {
			return dst, nil, fmt.Errorf("%w: escaped string length %d", errBSONIndexKeyV2TooLarge, escapedLen)
		}
		dst = append(dst, bsonIndexKeyComponentV2AscendingMarker, bsonIndexKeyTagStringV2)
		for i := 0; i < len(v); i++ {
			if v[i] == 0 {
				dst = append(dst, 0, 0xff)
			} else {
				dst = append(dst, v[i])
			}
		}
		dst = append(dst, 0, 0)
		return dst, dst[start:len(dst):len(dst)], nil
	case int:
		return appendInt64IndexKeyComponentV2(dst, int64(v))
	case int8:
		return appendInt64IndexKeyComponentV2(dst, int64(v))
	case int16:
		return appendInt64IndexKeyComponentV2(dst, int64(v))
	case int32:
		return appendInt64IndexKeyComponentV2(dst, int64(v))
	case int64:
		return appendInt64IndexKeyComponentV2(dst, v)
	case uint:
		if uint64(v) <= math.MaxInt64 {
			return appendInt64IndexKeyComponentV2(dst, int64(v))
		}
		return appendUint64IndexKeyComponentV2(dst, uint64(v))
	case uint8:
		return appendInt64IndexKeyComponentV2(dst, int64(v))
	case uint16:
		return appendInt64IndexKeyComponentV2(dst, int64(v))
	case uint32:
		return appendInt64IndexKeyComponentV2(dst, int64(v))
	case uint64:
		if v <= math.MaxInt64 {
			return appendInt64IndexKeyComponentV2(dst, int64(v))
		}
		return appendUint64IndexKeyComponentV2(dst, v)
	case float32:
		return appendFloat64IndexKeyComponentV2(dst, float64(v))
	case float64:
		return appendFloat64IndexKeyComponentV2(dst, v)
	case json.Number:
		if i, ok := parseCanonicalDecimalInt64(v.String()); ok {
			return appendInt64IndexKeyComponentV2(dst, i)
		}
		if u, err := strconv.ParseUint(v.String(), 10, 64); err == nil {
			return appendUint64IndexKeyComponentV2(dst, u)
		}
		f, err := v.Float64()
		if err != nil {
			return dst, nil, fmt.Errorf("collections: invalid numeric value %q: %w", v.String(), err)
		}
		return appendFloat64IndexKeyComponentV2(dst, f)
	case time.Time:
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], uint64(v.UnixMilli()))
		return appendBSONIndexKeyComponentV2(dst, bson.RawValue{Type: bson.TypeDateTime, Value: buf[:]})
	case bson.DateTime:
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], uint64(v))
		return appendBSONIndexKeyComponentV2(dst, bson.RawValue{Type: bson.TypeDateTime, Value: buf[:]})
	case bson.ObjectID:
		return appendBSONIndexKeyComponentV2(dst, bson.RawValue{Type: bson.TypeObjectID, Value: v[:]})
	case bson.Timestamp:
		var buf [8]byte
		binary.LittleEndian.PutUint32(buf[0:4], v.I)
		binary.LittleEndian.PutUint32(buf[4:8], v.T)
		return appendBSONIndexKeyComponentV2(dst, bson.RawValue{Type: bson.TypeTimestamp, Value: buf[:]})
	default:
		return dst, nil, fmt.Errorf("%w: %T", errBSONIndexKeyV2Unsupported, value)
	}
}

func appendInt64IndexKeyComponentV2(dst []byte, v int64) ([]byte, []byte, error) {
	start := len(dst)
	dst = append(dst, bsonIndexKeyComponentV2AscendingMarker, bsonIndexKeyTagNumberV2)
	var err error
	dst, err = appendBSONIndexIntegerV2(dst, v)
	if err != nil {
		return dst[:start], nil, err
	}
	return dst, dst[start:len(dst):len(dst)], nil
}

func appendUint64IndexKeyComponentV2(dst []byte, v uint64) ([]byte, []byte, error) {
	start := len(dst)
	dst = append(dst, bsonIndexKeyComponentV2AscendingMarker, bsonIndexKeyTagNumberV2)
	var err error
	dst, err = appendBSONIndexUintV2(dst, v, false, 0)
	if err != nil {
		return dst[:start], nil, err
	}
	return dst, dst[start:len(dst):len(dst)], nil
}

func appendFloat64IndexKeyComponentV2(dst []byte, v float64) ([]byte, []byte, error) {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], math.Float64bits(v))
	return appendBSONIndexKeyComponentV2(dst, bson.RawValue{Type: bson.TypeDouble, Value: buf[:]})
}

func encodeAnyIndexComponentInDirectionV2(value any, direction IndexDirection) ([]byte, error) {
	_, encoded, err := appendAnyIndexKeyComponentV2(nil, value, true)
	if err != nil {
		return nil, err
	}
	if direction == IndexDirectionDescending {
		return descendingBSONIndexKeyComponentV2(encoded)
	}
	return encoded, nil
}

func indexUsesOrderedV2CompoundOrDesc(def indexDefinition) bool {
	if def.valueType != IndexValueBSONOrderedV2 {
		return false
	}
	return len(def.components) > 1 || (len(def.components) == 1 && def.components[0].Direction == IndexDirectionDescending)
}

func appendJSONCompoundIndexRuntimeState(obj map[string]any, state orderedDocumentIndexState, runtimeIdx int, runtime indexRuntime, opts collectionOptions, encoder *indexEncodeArena) error {
	if runtime.def.valueType != IndexValueBSONOrderedV2 {
		return fmt.Errorf("collections: compound index requires BSON v2 key format")
	}
	components := runtime.def.components
	if len(components) == 0 {
		components = []IndexComponent{{Field: runtime.def.field, Direction: IndexDirectionAscending}}
	}
	paths := runtime.componentPaths
	if len(paths) != len(components) {
		paths = indexComponentPaths(components)
	}

	type compSlot struct {
		values    []any
		found     bool
		fromArray bool
	}
	var slots [maxCompoundIndexComponents]compSlot
	arrayIdx := -1
	for i, comp := range components {
		vals, found, fromArray := extractAnyIndexComponentValues(obj, paths[i])
		if fromArray {
			if !runtime.def.multiKey && !opts.allowArrayValuesInIndex {
				return fmt.Errorf("collections: array value not allowed for compound index component %q", comp.Field)
			}
			if arrayIdx >= 0 {
				return fmt.Errorf("collections: compound multikey index %q cannot index multiple array-valued components (%q and %q)", runtime.def.name, components[arrayIdx].Field, comp.Field)
			}
			arrayIdx = i
			if !found || len(vals) == 0 {
				return nil
			}
			filtered := make([]any, 0, len(vals))
			for _, elem := range vals {
				if elem == nil && runtime.def.sparse {
					continue
				}
				filtered = append(filtered, elem)
			}
			if len(filtered) == 0 {
				return nil
			}
			slots[i] = compSlot{values: filtered, found: true, fromArray: true}
			continue
		}
		if !found || len(vals) == 0 || vals[0] == nil {
			if runtime.def.sparse {
				return nil
			}
			var v any
			if len(vals) > 0 {
				v = vals[0]
			}
			slots[i] = compSlot{values: []any{v}, found: found}
			continue
		}
		slots[i] = compSlot{values: []any{vals[0]}, found: true}
	}

	if arrayIdx < 0 {
		start := len(encoder.buf)
		for i, comp := range components {
			next, encoded, err := appendAnyIndexKeyComponentV2(encoder.buf, slots[i].values[0], slots[i].found)
			if err != nil {
				return err
			}
			encoder.buf = next
			if comp.Direction == IndexDirectionDescending {
				complementBSONIndexBytesV2(encoded)
			}
		}
		if len(encoder.buf)-start > bsonIndexKeyComponentV2MaxBytes {
			return errBSONIndexKeyV2TooLarge
		}
		state[runtimeIdx] = encoder.appendSingleValueRef(encoder.buf[start:])
		return nil
	}

	// Pre-encode non-array components once, then combine with each array element.
	var fixedEncoded [maxCompoundIndexComponents][]byte
	for i, comp := range components {
		if i == arrayIdx {
			continue
		}
		next, enc, err := appendAnyIndexKeyComponentV2(encoder.buf, slots[i].values[0], slots[i].found)
		if err != nil {
			return err
		}
		encoder.buf = next
		if comp.Direction == IndexDirectionDescending {
			complementBSONIndexBytesV2(enc)
		}
		fixedEncoded[i] = enc
	}

	arrVals := slots[arrayIdx].values
	encodedKeys := make([][]byte, 0, len(arrVals))
	for _, elem := range arrVals {
		start := len(encoder.buf)
		for i, comp := range components {
			if i == arrayIdx {
				next, enc, err := appendAnyIndexKeyComponentV2(encoder.buf, elem, true)
				if err != nil {
					return err
				}
				encoder.buf = next
				if comp.Direction == IndexDirectionDescending {
					complementBSONIndexBytesV2(enc)
				}
			} else {
				encoder.buf = append(encoder.buf, fixedEncoded[i]...)
			}
		}
		if len(encoder.buf)-start > bsonIndexKeyComponentV2MaxBytes {
			return errBSONIndexKeyV2TooLarge
		}
		encodedKeys = append(encodedKeys, encoder.buf[start:len(encoder.buf):len(encoder.buf)])
	}
	switch len(encodedKeys) {
	case 0:
		return nil
	case 1:
		state[runtimeIdx] = encoder.appendSingleValueRef(encodedKeys[0])
	default:
		state[runtimeIdx] = normalizeOwnedEncodedIndexValues(encodedKeys)
	}
	return nil
}

func appendTemplateV1CompoundIndexRuntimeState(root templateV1ObjectRef, state orderedDocumentIndexState, runtimeIdx int, runtime indexRuntime, opts collectionOptions, encoder *indexEncodeArena) error {
	if runtime.def.valueType != IndexValueBSONOrderedV2 {
		return fmt.Errorf("collections: compound index requires BSON v2 key format")
	}
	components := runtime.def.components
	if len(components) == 0 {
		components = []IndexComponent{{Field: runtime.def.field, Direction: IndexDirectionAscending}}
	}
	paths := runtime.componentPaths
	if len(paths) != len(components) {
		paths = indexComponentPaths(components)
	}

	type compSlot struct {
		values    []any
		found     bool
		fromArray bool
	}
	var slots [maxCompoundIndexComponents]compSlot
	arrayIdx := -1
	for i, comp := range components {
		vals, found, fromArray, err := extractTemplateV1IndexComponentValues(root, paths[i], opts.templateResolver)
		if err != nil {
			return err
		}
		if fromArray {
			if !runtime.def.multiKey && !opts.allowArrayValuesInIndex {
				return fmt.Errorf("collections: array value not allowed for compound index component %q", comp.Field)
			}
			if arrayIdx >= 0 {
				return fmt.Errorf("collections: compound multikey index %q cannot index multiple array-valued components (%q and %q)", runtime.def.name, components[arrayIdx].Field, comp.Field)
			}
			arrayIdx = i
			if !found || len(vals) == 0 {
				return nil
			}
			filtered := make([]any, 0, len(vals))
			for _, elem := range vals {
				if elem == nil && runtime.def.sparse {
					continue
				}
				filtered = append(filtered, elem)
			}
			if len(filtered) == 0 {
				return nil
			}
			slots[i] = compSlot{values: filtered, found: true, fromArray: true}
			continue
		}
		if !found || len(vals) == 0 || vals[0] == nil {
			if runtime.def.sparse {
				return nil
			}
			var v any
			if len(vals) > 0 {
				v = vals[0]
			}
			slots[i] = compSlot{values: []any{v}, found: found}
			continue
		}
		slots[i] = compSlot{values: []any{vals[0]}, found: true}
	}

	if arrayIdx < 0 {
		start := len(encoder.buf)
		for i, comp := range components {
			next, encoded, err := appendAnyIndexKeyComponentV2(encoder.buf, slots[i].values[0], slots[i].found)
			if err != nil {
				return err
			}
			encoder.buf = next
			if comp.Direction == IndexDirectionDescending {
				complementBSONIndexBytesV2(encoded)
			}
		}
		if len(encoder.buf)-start > bsonIndexKeyComponentV2MaxBytes {
			return errBSONIndexKeyV2TooLarge
		}
		state[runtimeIdx] = encoder.appendSingleValueRef(encoder.buf[start:])
		return nil
	}

	var fixedEncoded [maxCompoundIndexComponents][]byte
	for i, comp := range components {
		if i == arrayIdx {
			continue
		}
		next, enc, err := appendAnyIndexKeyComponentV2(encoder.buf, slots[i].values[0], slots[i].found)
		if err != nil {
			return err
		}
		encoder.buf = next
		if comp.Direction == IndexDirectionDescending {
			complementBSONIndexBytesV2(enc)
		}
		fixedEncoded[i] = enc
	}

	arrVals := slots[arrayIdx].values
	encodedKeys := make([][]byte, 0, len(arrVals))
	for _, elem := range arrVals {
		start := len(encoder.buf)
		for i, comp := range components {
			if i == arrayIdx {
				next, enc, err := appendAnyIndexKeyComponentV2(encoder.buf, elem, true)
				if err != nil {
					return err
				}
				encoder.buf = next
				if comp.Direction == IndexDirectionDescending {
					complementBSONIndexBytesV2(enc)
				}
			} else {
				encoder.buf = append(encoder.buf, fixedEncoded[i]...)
			}
		}
		if len(encoder.buf)-start > bsonIndexKeyComponentV2MaxBytes {
			return errBSONIndexKeyV2TooLarge
		}
		encodedKeys = append(encodedKeys, encoder.buf[start:len(encoder.buf):len(encoder.buf)])
	}
	switch len(encodedKeys) {
	case 0:
		return nil
	case 1:
		state[runtimeIdx] = encoder.appendSingleValueRef(encodedKeys[0])
	default:
		state[runtimeIdx] = normalizeOwnedEncodedIndexValues(encodedKeys)
	}
	return nil
}

// decodeSecondaryIndexKeyComponents losslessly decodes every component value
// and the trailing document ID from a persisted or buffered secondary B+Tree key.
func decodeSecondaryIndexKeyComponents(idx IndexDefinition, key []byte) ([]CoveringIndexValue, []byte, error) {
	if idx.ValueType == IndexValueBSONOrderedV2 {
		numComponents := max(1, len(idx.Components))
		values := make([]CoveringIndexValue, 0, numComponents)
		offset := 0
		for offset < len(key) && key[offset] != bsonIndexKeyDocumentIDSuffixMarkerV2 {
			val, consumed, err := decodeBSONIndexKeyValueV2(key[offset:])
			if err != nil {
				return nil, nil, err
			}
			values = append(values, val)
			offset += consumed
		}
		if len(values) == 0 {
			return nil, nil, errBSONIndexKeyV2Malformed
		}
		docID, err := bsonIndexKeyDocumentIDV2(key)
		if err != nil {
			return nil, nil, err
		}
		return values, docID, nil
	}

	// Legacy single-field typed secondary index keys.
	val, prefixLen, err := decodeLegacyIndexKeyComponent(idx.ValueType, key)
	if err != nil {
		return nil, nil, err
	}
	if prefixLen >= len(key) {
		return nil, nil, errors.New("collections: malformed secondary index key: missing document id")
	}
	return []CoveringIndexValue{val}, key[prefixLen:], nil
}

func decodeLegacyIndexKeyComponent(valueType IndexValueType, key []byte) (CoveringIndexValue, int, error) {
	switch valueType {
	case IndexValueString:
		var out []byte
		for i := 0; i < len(key); i++ {
			if key[i] != 0x00 {
				out = append(out, key[i])
				continue
			}
			if i+1 >= len(key) {
				return CoveringIndexValue{}, 0, errors.New("collections: malformed string index key")
			}
			if key[i+1] == 0x00 {
				return CoveringIndexValue{Kind: ProjectedScalarString, String: string(out)}, i + 2, nil
			}
			if key[i+1] == 0xff {
				out = append(out, 0x00)
				i++
				continue
			}
			return CoveringIndexValue{}, 0, errors.New("collections: malformed string index key escape")
		}
		return CoveringIndexValue{}, 0, errors.New("collections: unterminated string index key")
	case IndexValueBool:
		if len(key) < 1 {
			return CoveringIndexValue{}, 0, errors.New("collections: malformed bool index key")
		}
		return CoveringIndexValue{Kind: ProjectedScalarBool, Bool: key[0] != 0}, 1, nil
	case IndexValueInt64:
		if len(key) < 8 {
			return CoveringIndexValue{}, 0, errors.New("collections: malformed int64 index key")
		}
		raw := binary.BigEndian.Uint64(key[:8])
		v := int64(raw ^ (uint64(1) << 63))
		return CoveringIndexValue{Kind: ProjectedScalarInt64, Int64: v}, 8, nil
	case IndexValueDouble:
		if len(key) < 1 {
			return CoveringIndexValue{}, 0, errors.New("collections: malformed double index key")
		}
		switch key[0] {
		case 0x00:
			return CoveringIndexValue{Kind: ProjectedScalarFloat64, Float64: math.NaN()}, 1, nil
		case 0x01:
			return CoveringIndexValue{Kind: ProjectedScalarFloat64, Float64: math.Inf(-1)}, 1, nil
		case 0x03:
			return CoveringIndexValue{Kind: ProjectedScalarFloat64, Float64: math.Inf(1)}, 1, nil
		case 0x02:
			if len(key) < 9 {
				return CoveringIndexValue{}, 0, errors.New("collections: malformed double index key")
			}
			ordered := binary.BigEndian.Uint64(key[1:9])
			var bits uint64
			if ordered&(uint64(1)<<63) != 0 {
				bits = ordered ^ (uint64(1) << 63)
			} else {
				bits = ^ordered
			}
			f := math.Float64frombits(bits)
			return CoveringIndexValue{Kind: ProjectedScalarFloat64, Float64: f}, 9, nil
		default:
			return CoveringIndexValue{}, 0, fmt.Errorf("collections: malformed double index key tag 0x%02x", key[0])
		}
	default:
		return CoveringIndexValue{}, 0, fmt.Errorf("collections: unsupported index value type %q", valueType)
	}
}

// decodeBSONIndexKeyValueV2 decodes one ascending or descending v2 component
// into a typed CoveringIndexValue.
func decodeBSONIndexKeyValueV2(encoded []byte) (CoveringIndexValue, int, error) {
	decoded, consumed, err := decodeBSONIndexKeyComponentV2(encoded)
	if err != nil {
		return CoveringIndexValue{}, 0, err
	}
	switch decoded.Kind {
	case bsonIndexKeyKindMissingV2:
		return CoveringIndexValue{Kind: ProjectedScalarMissing}, consumed, nil
	case bsonIndexKeyKindNullV2:
		return CoveringIndexValue{Kind: ProjectedScalarNull}, consumed, nil
	case bsonIndexKeyKindBoolV2:
		return CoveringIndexValue{Kind: ProjectedScalarBool, Bool: decoded.Canonical == "true"}, consumed, nil
	case bsonIndexKeyKindStringV2:
		return CoveringIndexValue{Kind: ProjectedScalarString, String: decoded.Canonical}, consumed, nil
	case bsonIndexKeyKindBinaryV2:
		return CoveringIndexValue{Kind: ProjectedScalarBytes, String: decoded.Canonical}, consumed, nil
	case bsonIndexKeyKindObjectIDV2:
		return CoveringIndexValue{Kind: ProjectedScalarString, String: decoded.Canonical, IsObjectID: true}, consumed, nil
	case bsonIndexKeyKindDateTimeV2:
		ms, err := strconv.ParseInt(decoded.Canonical, 10, 64)
		if err != nil {
			return CoveringIndexValue{}, 0, err
		}
		return CoveringIndexValue{Kind: ProjectedScalarInt64, Int64: ms, Timestamp: ms, IsTime: true}, consumed, nil
	case bsonIndexKeyKindTimestampV2:
		// Canonical is "T:I"; preserve full (T, I) identity alongside unix ms.
		var tSec, inc uint64
		if colon := bytes.IndexByte([]byte(decoded.Canonical), ':'); colon > 0 {
			tSec, _ = strconv.ParseUint(decoded.Canonical[:colon], 10, 32)
			inc, _ = strconv.ParseUint(decoded.Canonical[colon+1:], 10, 32)
		}
		return CoveringIndexValue{
			Kind:            ProjectedScalarString,
			String:          decoded.Canonical,
			Timestamp:       int64(tSec) * 1000,
			IsTime:          true,
			IsBSONTimestamp: true,
			TimestampT:      uint32(tSec),
			TimestampI:      uint32(inc),
		}, consumed, nil
	case bsonIndexKeyKindNumberV2:
		if decoded.Canonical == "NaN" {
			return CoveringIndexValue{Kind: ProjectedScalarFloat64, Float64: math.NaN()}, consumed, nil
		}
		if decoded.Canonical == "+Inf" {
			return CoveringIndexValue{Kind: ProjectedScalarFloat64, Float64: math.Inf(1)}, consumed, nil
		}
		if decoded.Canonical == "-Inf" {
			return CoveringIndexValue{Kind: ProjectedScalarFloat64, Float64: math.Inf(-1)}, consumed, nil
		}
		if i, ok := parseCanonicalDecimalInt64(decoded.Canonical); ok {
			return CoveringIndexValue{Kind: ProjectedScalarInt64, Int64: i}, consumed, nil
		}
		if u, ok := parseCanonicalDecimalUint64(decoded.Canonical); ok {
			return CoveringIndexValue{
				Kind:      ProjectedScalarUint64,
				Uint64:    u,
				Float64:   float64(u),
				IsDecimal: true,
				Decimal:   decoded.Canonical,
			}, consumed, nil
		}
		f, err := strconv.ParseFloat(decoded.Canonical, 64)
		if err != nil && !errors.Is(err, strconv.ErrRange) {
			return CoveringIndexValue{}, 0, err
		}
		return CoveringIndexValue{
			Kind:      ProjectedScalarFloat64,
			Float64:   f,
			IsDecimal: true,
			Decimal:   decoded.Canonical,
		}, consumed, nil
	default:
		return CoveringIndexValue{}, 0, errBSONIndexKeyV2Malformed
	}
}

// parseCanonicalDecimalUint64 parses an exact uint64 from decimal or scientific
// notation (such as "9223372036854775809e0" or "1.8446744073709551615e19")
// without rounding through float64.
func parseCanonicalDecimalUint64(s string) (uint64, bool) {
	if len(s) == 0 {
		return 0, false
	}
	switch s[0] {
	case '-':
		return 0, false
	case '+':
		s = s[1:]
	}
	if len(s) == 0 {
		return 0, false
	}
	mantissa := s
	exp := 0
	for i := 0; i < len(s); i++ {
		if s[i] == 'e' || s[i] == 'E' {
			mantissa = s[:i]
			parsedExp, err := strconv.Atoi(s[i+1:])
			if err != nil {
				return 0, false
			}
			exp = parsedExp
			break
		}
	}
	if len(mantissa) == 0 {
		return 0, false
	}
	var digits [21]byte
	nDigits := 0
	pendingZeros := 0
	dotSeen := false
	fracDigits := 0
	for i := 0; i < len(mantissa); i++ {
		ch := mantissa[i]
		if ch == '.' {
			if dotSeen {
				return 0, false
			}
			dotSeen = true
			continue
		}
		if ch < '0' || ch > '9' {
			return 0, false
		}
		if dotSeen {
			fracDigits++
		}
		if ch == '0' {
			if nDigits > 0 {
				pendingZeros++
			}
			continue
		}
		if nDigits+pendingZeros+1 > 20 {
			return 0, false
		}
		for pendingZeros > 0 {
			digits[nDigits] = '0'
			nDigits++
			pendingZeros--
		}
		digits[nDigits] = ch
		nDigits++
	}
	if nDigits == 0 {
		return 0, true
	}
	trailingZeros := pendingZeros + exp - fracDigits
	if trailingZeros < 0 {
		return 0, false
	}
	if nDigits+trailingZeros > 20 {
		return 0, false
	}
	var val uint64
	for i := 0; i < nDigits; i++ {
		d := uint64(digits[i] - '0')
		if val > (math.MaxUint64-d)/10 {
			return 0, false
		}
		val = val*10 + d
	}
	for i := 0; i < trailingZeros; i++ {
		if val > math.MaxUint64/10 {
			return 0, false
		}
		val *= 10
	}
	return val, true
}

// parseCanonicalDecimalInt64 parses an exact int64 from decimal or scientific
// notation (such as "9007199254740993e0", "1.5e2", or "-9223372036854775808e0")
// without rounding through float64.
func parseCanonicalDecimalInt64(s string) (int64, bool) {
	if len(s) == 0 {
		return 0, false
	}
	neg := false
	switch s[0] {
	case '-':
		neg = true
		s = s[1:]
	case '+':
		s = s[1:]
	}
	if len(s) == 0 {
		return 0, false
	}
	mantissa := s
	exp := 0
	for i := 0; i < len(s); i++ {
		if s[i] == 'e' || s[i] == 'E' {
			mantissa = s[:i]
			parsedExp, err := strconv.Atoi(s[i+1:])
			if err != nil {
				return 0, false
			}
			exp = parsedExp
			break
		}
	}
	if len(mantissa) == 0 {
		return 0, false
	}
	var digits [20]byte
	nDigits := 0
	pendingZeros := 0
	dotSeen := false
	fracDigits := 0
	for i := 0; i < len(mantissa); i++ {
		ch := mantissa[i]
		if ch == '.' {
			if dotSeen {
				return 0, false
			}
			dotSeen = true
			continue
		}
		if ch < '0' || ch > '9' {
			return 0, false
		}
		if dotSeen {
			fracDigits++
		}
		if ch == '0' {
			if nDigits > 0 {
				pendingZeros++
			}
			continue
		}
		if nDigits+pendingZeros+1 > 19 {
			return 0, false
		}
		for pendingZeros > 0 {
			digits[nDigits] = '0'
			nDigits++
			pendingZeros--
		}
		digits[nDigits] = ch
		nDigits++
	}
	if nDigits == 0 {
		return 0, true
	}
	if exp > math.MaxInt-pendingZeros {
		return 0, false
	}
	exp += pendingZeros
	if exp < math.MinInt+fracDigits {
		return 0, false
	}
	exp -= fracDigits
	if exp < 0 || nDigits > 19 || exp > 19-nDigits {
		return 0, false
	}
	var buf [24]byte
	pos := 0
	if neg {
		buf[pos] = '-'
		pos++
	}
	pos += copy(buf[pos:], digits[:nDigits])
	for i := 0; i < exp; i++ {
		buf[pos] = '0'
		pos++
	}
	v, err := strconv.ParseInt(string(buf[:pos]), 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

func extractAnyIndexComponentValues(cur any, path []string) (values []any, found bool, fromArray bool) {
	if len(path) == 0 {
		if arr, ok := cur.([]any); ok {
			return arr, true, true
		}
		return []any{cur}, true, false
	}
	switch node := cur.(type) {
	case map[string]any:
		next, ok := node[path[0]]
		if !ok {
			return nil, false, false
		}
		return extractAnyIndexComponentValues(next, path[1:])
	case []any:
		var out []any
		anyFound := false
		for _, elem := range node {
			sub, ok, _ := extractAnyIndexComponentValues(elem, path)
			if ok {
				anyFound = true
				out = append(out, sub...)
			}
		}
		return out, anyFound, true
	default:
		return nil, false, false
	}
}

func extractTemplateV1IndexComponentValues(root templateV1ObjectRef, path []string, resolver templateV1Resolver) ([]any, bool, bool, error) {
	if len(path) == 0 {
		return nil, false, false, nil
	}
	rawVal, found, err := templateV1ObjectFieldValue(root, path[0], resolver)
	if err != nil || !found || len(rawVal) == 0 {
		return nil, false, false, err
	}
	pos := 0
	val, err := decodeTemplateV1Value(rawVal, &pos, resolver)
	if err != nil {
		return nil, false, false, err
	}
	vals, anyFound, fromArray := extractAnyIndexComponentValues(val, path[1:])
	return vals, anyFound, fromArray, nil
}
