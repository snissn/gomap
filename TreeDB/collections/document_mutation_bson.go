package collections

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

var bsonMutationBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 1024)
		return &b
	},
}

func getBSONMutationBuf(hint int) *[]byte {
	bp := bsonMutationBufPool.Get().(*[]byte)
	if cap(*bp) < hint {
		*bp = make([]byte, 0, hint)
	}
	*bp = (*bp)[:0]
	return bp
}

func putBSONMutationBuf(bp *[]byte) {
	if bp == nil {
		return
	}
	if cap(*bp) <= 256<<10 {
		*bp = (*bp)[:0]
		bsonMutationBufPool.Put(bp)
	}
}

// documentMutationToBSONSetFields converts a pure top-level $set mutation into
// []BSONSetField so MutateDocument can use the existing UpdateBSONSet fast path.
func documentMutationToBSONSetFields(mut DocumentMutation) ([]BSONSetField, bool) {
	if hasDuplicateMutationPaths(mut.Ops) {
		return nil, false
	}
	fields := make([]BSONSetField, 0, len(mut.Ops))
	for i := range mut.Ops {
		op := &mut.Ops[i]
		if op.Op == FieldOpSetOnInsert {
			continue
		}
		if op.Op != FieldOpSet || strings.ContainsRune(op.Path, '.') {
			return nil, false
		}
		typ, val, ok := encodeFieldValueToBSONRawValue(op.Value)
		if !ok {
			return nil, false
		}
		fields = append(fields, BSONSetField{
			Key:   op.Path,
			Value: bson.RawValue{Type: bson.Type(typ), Value: val},
		})
	}
	return fields, len(fields) > 0
}

func encodeFieldValueToBSONRawValue(v FieldValue) (byte, []byte, bool) {
	switch v.Kind {
	case FieldValueNull:
		return byte(bson.TypeNull), nil, true
	case FieldValueBool:
		return byte(bson.TypeBoolean), bsoncore.AppendBoolean(nil, v.Bool), true
	case FieldValueInt32:
		return byte(bson.TypeInt32), bsoncore.AppendInt32(nil, int32(v.Int64)), true
	case FieldValueInt64:
		return byte(bson.TypeInt64), bsoncore.AppendInt64(nil, v.Int64), true
	case FieldValueFloat64:
		return byte(bson.TypeDouble), bsoncore.AppendDouble(nil, v.Float64), true
	case FieldValueString:
		return byte(bson.TypeString), bsoncore.AppendString(nil, v.Str), true
	case FieldValueBytes:
		return byte(bson.TypeBinary), bsoncore.AppendBinary(nil, 0x00, v.Bytes), true
	case FieldValueDateTime:
		return byte(bson.TypeDateTime), bsoncore.AppendDateTime(nil, v.Int64), true
	case FieldValueTimestamp:
		return byte(bson.TypeTimestamp), bsoncore.AppendTimestamp(nil, v.TimestampT, v.TimestampI), true
	case FieldValueObjectID:
		return byte(bson.TypeObjectID), bsoncore.AppendObjectID(nil, bson.ObjectID(v.ObjectID)), true
	case FieldValueRawBSON:
		if v.BSONType == 0 {
			return 0, nil, false
		}
		return v.BSONType, v.Bytes, true
	default:
		return 0, nil, false
	}
}

func appendBSONFieldValueElement(dst []byte, key string, v FieldValue) ([]byte, error) {
	switch v.Kind {
	case FieldValueNull:
		return bsoncore.AppendNullElement(dst, key), nil
	case FieldValueBool:
		return bsoncore.AppendBooleanElement(dst, key, v.Bool), nil
	case FieldValueInt32:
		return bsoncore.AppendInt32Element(dst, key, int32(v.Int64)), nil
	case FieldValueInt64:
		return bsoncore.AppendInt64Element(dst, key, v.Int64), nil
	case FieldValueFloat64:
		return bsoncore.AppendDoubleElement(dst, key, v.Float64), nil
	case FieldValueString:
		return bsoncore.AppendStringElement(dst, key, v.Str), nil
	case FieldValueBytes:
		return bsoncore.AppendBinaryElement(dst, key, 0x00, v.Bytes), nil
	case FieldValueDateTime:
		return bsoncore.AppendDateTimeElement(dst, key, v.Int64), nil
	case FieldValueTimestamp:
		return bsoncore.AppendTimestampElement(dst, key, v.TimestampT, v.TimestampI), nil
	case FieldValueObjectID:
		return bsoncore.AppendObjectIDElement(dst, key, bson.ObjectID(v.ObjectID)), nil
	case FieldValueRawBSON:
		if v.BSONType == 0 {
			return nil, errors.New("collections: empty raw BSON type")
		}
		return bsoncore.AppendValueElement(dst, key, bsoncore.Value{Type: bsoncore.Type(v.BSONType), Data: v.Bytes}), nil
	case FieldValueRawJSON:
		var anyVal any
		if err := bson.UnmarshalExtJSON(v.Bytes, false, &anyVal); err != nil {
			return nil, err
		}
		t, raw, err := bson.MarshalValue(anyVal)
		if err != nil {
			return nil, err
		}
		return bsoncore.AppendValueElement(dst, key, bsoncore.Value{Type: bsoncore.Type(t), Data: raw}), nil
	default:
		return nil, fmt.Errorf("collections: unsupported FieldValue kind %d for BSON", v.Kind)
	}
}

func applyDocumentMutationBSON(current []byte, mut DocumentMutation) ([]byte, bool, error) {
	if err := bsoncore.Document(current).Validate(); err != nil {
		return nil, false, err
	}
	// Fast single-pass raw-BSON patcher for top-level scalar/field ops without $rename.
	if fastOut, fastChanged, fastHandled, err := tryFastTopLevelBSONMutation(current, mut); fastHandled || err != nil {
		return fastOut, fastChanged, err
	}
	return applyGeneralBSONMutation(current, mut)
}

func tryFastTopLevelBSONMutation(current []byte, mut DocumentMutation) ([]byte, bool, bool, error) {
	if hasDuplicateMutationPaths(mut.Ops) {
		return nil, false, false, nil
	}
	for i := range mut.Ops {
		op := &mut.Ops[i]
		if op.Op == FieldOpSetOnInsert {
			continue
		}
		if strings.ContainsRune(op.Path, '.') {
			return nil, false, false, nil
		}
		switch op.Op {
		case FieldOpSet, FieldOpUnset, FieldOpInc, FieldOpMin, FieldOpMax, FieldOpMul, FieldOpCurrentDate:
		default:
			return nil, false, false, nil
		}
	}
	// Index ops by field name (last op wins if same field, or check duplicate).
	now := mut.nowUTC()
	var seenInline [8]bool
	seen := seenInline[:0]
	if len(mut.Ops) <= len(seenInline) {
		seen = seenInline[:len(mut.Ops)]
	} else {
		seen = make([]bool, len(mut.Ops))
	}

	bp := getBSONMutationBuf(len(current) + 64)
	defer putBSONMutationBuf(bp)

	idx, dst := bsoncore.AppendDocumentStart(*bp)
	changed := false

	doc := bsoncore.Document(current)
	raw := doc[4 : len(doc)-1]
	for len(raw) > 0 {
		elem, rem, ok := bsoncore.ReadElement(raw)
		if !ok {
			return nil, false, true, errors.New("collections: malformed BSON element")
		}
		raw = rem
		key := elem.Key()
		val := elem.Value()

		matchedIdx := -1
		for i := range mut.Ops {
			if mut.Ops[i].Op == FieldOpSetOnInsert {
				continue
			}
			if mut.Ops[i].Path == key {
				if matchedIdx >= 0 {
					// Multiple ops targeting same field -> delegate to general sequential path.
					return nil, false, false, nil
				}
				matchedIdx = i
			}
		}
		if matchedIdx < 0 {
			dst = append(dst, elem...)
			continue
		}
		seen[matchedIdx] = true
		op := &mut.Ops[matchedIdx]
		var elemChanged bool
		var err error
		dst, elemChanged, err = applyTopLevelBSONElementOp(dst, key, val, op, now)
		if err != nil {
			return nil, false, true, err
		}
		if elemChanged {
			changed = true
		}
	}

	// Append newly created fields (missing in current).
	for i := range mut.Ops {
		op := &mut.Ops[i]
		if op.Op == FieldOpSetOnInsert || seen[i] {
			continue
		}
		switch op.Op {
		case FieldOpUnset:
			// Unsetting missing field is a no-op.
		case FieldOpSet, FieldOpMin, FieldOpMax:
			var err error
			dst, err = appendBSONFieldValueElement(dst, op.Path, op.Value)
			if err != nil {
				return nil, false, true, err
			}
			changed = true
		case FieldOpInc:
			var err error
			dst, err = appendBSONFieldValueElement(dst, op.Path, op.Value)
			if err != nil {
				return nil, false, true, err
			}
			changed = true
		case FieldOpMul:
			zeroVal := FieldInt64(0)
			if op.Value.Kind == FieldValueInt32 {
				zeroVal = FieldInt32(0)
			} else if op.Value.Kind == FieldValueFloat64 {
				zeroVal = FieldFloat64(0)
			}
			var err error
			dst, err = appendBSONFieldValueElement(dst, op.Path, zeroVal)
			if err != nil {
				return nil, false, true, err
			}
			changed = true
		case FieldOpCurrentDate:
			if op.CurrentDateTimestamp {
				dst = bsoncore.AppendTimestampElement(dst, op.Path, uint32(now.Unix()), 1)
			} else {
				dst = bsoncore.AppendDateTimeElement(dst, op.Path, now.UnixMilli())
			}
			changed = true
		}
	}

	if !changed {
		return nil, false, true, nil
	}
	var err error
	dst, err = bsoncore.AppendDocumentEnd(dst, idx)
	if err != nil {
		return nil, false, true, err
	}
	*bp = dst
	return bytes.Clone(dst), true, true, nil
}

func applyTopLevelBSONElementOp(dst []byte, key string, cur bsoncore.Value, op *FieldMutation, now time.Time) ([]byte, bool, error) {
	switch op.Op {
	case FieldOpUnset:
		return dst, true, nil
	case FieldOpSet:
		start := len(dst)
		var err error
		dst, err = appendBSONFieldValueElement(dst, key, op.Value)
		if err != nil {
			return dst, false, err
		}
		newElem := dst[start:]
		curElemLen := 1 + len(key) + 1 + len(cur.Data)
		if len(newElem) == curElemLen && newElem[0] == byte(cur.Type) && bytes.Equal(newElem[1+len(key)+1:], cur.Data) {
			return dst, false, nil
		}
		return dst, true, nil
	case FieldOpCurrentDate:
		if op.CurrentDateTimestamp {
			t := uint32(now.Unix())
			if cur.Type == bsoncore.TypeTimestamp {
				curT, curI, ok := cur.TimestampOK()
				if ok && curT == t && curI == 1 {
					return bsoncore.AppendValueElement(dst, key, cur), false, nil
				}
			}
			return bsoncore.AppendTimestampElement(dst, key, t, 1), true, nil
		}
		ms := now.UnixMilli()
		if cur.Type == bsoncore.TypeDateTime {
			if curMS, ok := cur.DateTimeOK(); ok && curMS == ms {
				return bsoncore.AppendValueElement(dst, key, cur), false, nil
			}
		}
		return bsoncore.AppendDateTimeElement(dst, key, ms), true, nil
	case FieldOpInc:
		return appendBSONIncElement(dst, key, cur, op.Value)
	case FieldOpMul:
		return appendBSONMulElement(dst, key, cur, op.Value)
	case FieldOpMin, FieldOpMax:
		return appendBSONMinMaxElement(dst, key, cur, op.Value, op.Op == FieldOpMax)
	default:
		return dst, false, fmt.Errorf("collections: unsupported BSON fast op %d", op.Op)
	}
}

func appendBSONIncElement(dst []byte, key string, cur bsoncore.Value, delta FieldValue) ([]byte, bool, error) {
	switch cur.Type {
	case bsoncore.TypeInt32:
		v, ok := cur.Int32OK()
		if !ok {
			return dst, false, errors.New("collections: malformed BSON int32")
		}
		switch delta.Kind {
		case FieldValueInt32:
			d := int64(int32(delta.Int64))
			if d == 0 {
				return bsoncore.AppendValueElement(dst, key, cur), false, nil
			}
			sum := int64(v) + d
			if sum >= math.MinInt32 && sum <= math.MaxInt32 {
				return bsoncore.AppendInt32Element(dst, key, int32(sum)), true, nil
			}
			return bsoncore.AppendInt64Element(dst, key, sum), true, nil
		case FieldValueInt64:
			if delta.Int64 == 0 {
				return bsoncore.AppendValueElement(dst, key, cur), false, nil
			}
			if (delta.Int64 > 0 && int64(v) > math.MaxInt64-delta.Int64) || (delta.Int64 < 0 && int64(v) < math.MinInt64-delta.Int64) {
				return dst, false, errors.New("collections: BSON $inc int64 overflow")
			}
			return bsoncore.AppendInt64Element(dst, key, int64(v)+delta.Int64), true, nil
		case FieldValueFloat64:
			if delta.Float64 == 0 {
				return bsoncore.AppendValueElement(dst, key, cur), false, nil
			}
			next := float64(v) + delta.Float64
			if math.IsNaN(next) || math.IsInf(next, 0) {
				return dst, false, errors.New("collections: BSON $inc float64 overflow")
			}
			return bsoncore.AppendDoubleElement(dst, key, next), true, nil
		}
	case bsoncore.TypeInt64:
		v, ok := cur.Int64OK()
		if !ok {
			return dst, false, errors.New("collections: malformed BSON int64")
		}
		switch delta.Kind {
		case FieldValueInt32, FieldValueInt64:
			d := delta.Int64
			if d == 0 {
				return bsoncore.AppendValueElement(dst, key, cur), false, nil
			}
			if (d > 0 && v > math.MaxInt64-d) || (d < 0 && v < math.MinInt64-d) {
				return dst, false, errors.New("collections: BSON $inc int64 overflow")
			}
			return bsoncore.AppendInt64Element(dst, key, v+d), true, nil
		case FieldValueFloat64:
			if delta.Float64 == 0 {
				return bsoncore.AppendValueElement(dst, key, cur), false, nil
			}
			next := float64(v) + delta.Float64
			if math.IsNaN(next) || math.IsInf(next, 0) {
				return dst, false, errors.New("collections: BSON $inc float64 overflow")
			}
			return bsoncore.AppendDoubleElement(dst, key, next), true, nil
		}
	case bsoncore.TypeDouble:
		v, ok := cur.DoubleOK()
		if !ok {
			return dst, false, errors.New("collections: malformed BSON double")
		}
		var d float64
		if delta.Kind == FieldValueFloat64 {
			d = delta.Float64
		} else {
			d = float64(delta.Int64)
		}
		if d == 0 {
			return bsoncore.AppendValueElement(dst, key, cur), false, nil
		}
		next := v + d
		if math.IsNaN(next) || math.IsInf(next, 0) {
			return dst, false, errors.New("collections: BSON $inc float64 overflow")
		}
		if math.Float64bits(next) == math.Float64bits(v) {
			return bsoncore.AppendValueElement(dst, key, cur), false, nil
		}
		return bsoncore.AppendDoubleElement(dst, key, next), true, nil
	default:
		return dst, false, fmt.Errorf("collections: cannot apply $inc to non-numeric BSON field %q (type %s)", key, cur.Type)
	}
	return dst, false, errors.New("collections: invalid $inc operand")
}

func appendBSONMulElement(dst []byte, key string, cur bsoncore.Value, factor FieldValue) ([]byte, bool, error) {
	switch cur.Type {
	case bsoncore.TypeInt32:
		v, ok := cur.Int32OK()
		if !ok {
			return dst, false, errors.New("collections: malformed BSON int32")
		}
		switch factor.Kind {
		case FieldValueInt32, FieldValueInt64:
			prod, ok := checkedMulInt64Patch(int64(v), factor.Int64)
			if !ok {
				return dst, false, errors.New("collections: BSON $mul int64 overflow")
			}
			if factor.Kind == FieldValueInt32 && prod >= math.MinInt32 && prod <= math.MaxInt32 {
				if int32(prod) == v {
					return bsoncore.AppendValueElement(dst, key, cur), false, nil
				}
				return bsoncore.AppendInt32Element(dst, key, int32(prod)), true, nil
			}
			return bsoncore.AppendInt64Element(dst, key, prod), true, nil
		case FieldValueFloat64:
			next := float64(v) * factor.Float64
			if math.IsNaN(next) || math.IsInf(next, 0) {
				return dst, false, errors.New("collections: BSON $mul float64 overflow")
			}
			return bsoncore.AppendDoubleElement(dst, key, next), true, nil
		}
	case bsoncore.TypeInt64:
		v, ok := cur.Int64OK()
		if !ok {
			return dst, false, errors.New("collections: malformed BSON int64")
		}
		switch factor.Kind {
		case FieldValueInt32, FieldValueInt64:
			prod, ok := checkedMulInt64Patch(v, factor.Int64)
			if !ok {
				return dst, false, errors.New("collections: BSON $mul int64 overflow")
			}
			if prod == v {
				return bsoncore.AppendValueElement(dst, key, cur), false, nil
			}
			return bsoncore.AppendInt64Element(dst, key, prod), true, nil
		case FieldValueFloat64:
			next := float64(v) * factor.Float64
			if math.IsNaN(next) || math.IsInf(next, 0) {
				return dst, false, errors.New("collections: BSON $mul float64 overflow")
			}
			return bsoncore.AppendDoubleElement(dst, key, next), true, nil
		}
	case bsoncore.TypeDouble:
		v, ok := cur.DoubleOK()
		if !ok {
			return dst, false, errors.New("collections: malformed BSON double")
		}
		var f float64
		if factor.Kind == FieldValueFloat64 {
			f = factor.Float64
		} else {
			f = float64(factor.Int64)
		}
		next := v * f
		if math.IsNaN(next) || math.IsInf(next, 0) {
			return dst, false, errors.New("collections: BSON $mul float64 overflow")
		}
		if math.Float64bits(next) == math.Float64bits(v) {
			return bsoncore.AppendValueElement(dst, key, cur), false, nil
		}
		return bsoncore.AppendDoubleElement(dst, key, next), true, nil
	default:
		return dst, false, fmt.Errorf("collections: cannot apply $mul to non-numeric BSON field %q (type %s)", key, cur.Type)
	}
	return dst, false, errors.New("collections: invalid $mul operand")
}

func bsonScalarTypeRank(t bsoncore.Type) (int, bool) {
	switch t {
	case bsoncore.TypeNull:
		return 1, true
	case bsoncore.TypeInt32, bsoncore.TypeInt64, bsoncore.TypeDouble, bsoncore.TypeDecimal128:
		return 2, true
	case bsoncore.TypeString:
		return 3, true
	case bsoncore.TypeBinary:
		return 4, true
	case bsoncore.TypeObjectID:
		return 5, true
	case bsoncore.TypeBoolean:
		return 6, true
	case bsoncore.TypeDateTime:
		return 7, true
	case bsoncore.TypeTimestamp:
		return 8, true
	default:
		return 0, false
	}
}

func fieldValueBSONRank(k FieldValueKind) (int, bool) {
	switch k {
	case FieldValueNull:
		return 1, true
	case FieldValueInt32, FieldValueInt64, FieldValueFloat64:
		return 2, true
	case FieldValueString:
		return 3, true
	case FieldValueBytes:
		return 4, true
	case FieldValueObjectID:
		return 5, true
	case FieldValueBool:
		return 6, true
	case FieldValueDateTime:
		return 7, true
	case FieldValueTimestamp:
		return 8, true
	default:
		return 0, false
	}
}

func normalizeScalarFieldValue(v FieldValue) (FieldValue, bool) {
	if v.Kind != FieldValueRawBSON {
		return v, true
	}
	val := bsoncore.Value{Type: bsoncore.Type(v.BSONType), Data: v.Bytes}
	switch val.Type {
	case bsoncore.TypeNull:
		if len(v.Bytes) != 0 {
			return FieldValue{}, false
		}
		return FieldNull(), true
	case bsoncore.TypeBoolean:
		if len(v.Bytes) != 1 {
			return FieldValue{}, false
		}
		b, ok := val.BooleanOK()
		return FieldBool(b), ok
	case bsoncore.TypeInt32:
		if len(v.Bytes) != 4 {
			return FieldValue{}, false
		}
		i, ok := val.Int32OK()
		return FieldInt32(i), ok
	case bsoncore.TypeInt64:
		if len(v.Bytes) != 8 {
			return FieldValue{}, false
		}
		i, ok := val.Int64OK()
		return FieldInt64(i), ok
	case bsoncore.TypeDouble:
		if len(v.Bytes) != 8 {
			return FieldValue{}, false
		}
		f, ok := val.DoubleOK()
		return FieldFloat64(f), ok
	case bsoncore.TypeString:
		s, rem, ok := bsoncore.ReadString(v.Bytes)
		if !ok || len(rem) != 0 {
			return FieldValue{}, false
		}
		return FieldString(s), true
	case bsoncore.TypeDateTime:
		if len(v.Bytes) != 8 {
			return FieldValue{}, false
		}
		dt, ok := val.DateTimeOK()
		return FieldDateTime(dt), ok
	case bsoncore.TypeTimestamp:
		if len(v.Bytes) != 8 {
			return FieldValue{}, false
		}
		t, i, ok := val.TimestampOK()
		return FieldTimestamp(t, i), ok
	case bsoncore.TypeObjectID:
		if len(v.Bytes) != 12 {
			return FieldValue{}, false
		}
		oid, ok := val.ObjectIDOK()
		return FieldObjectID(oid), ok
	case bsoncore.TypeDecimal128:
		if len(v.Bytes) != 16 {
			return FieldValue{}, false
		}
		return v, true
	default:
		return v, true
	}
}

func isNullFieldValue(v FieldValue) bool {
	norm, ok := normalizeScalarFieldValue(v)
	return ok && norm.Kind == FieldValueNull
}

func predicateMatchesMissingField(p FieldPredicate) bool {
	if p.Op == FilterOpEq {
		return isNullFieldValue(p.Value)
	}
	if p.Op == FilterOpIn {
		for _, candidate := range p.Values {
			if isNullFieldValue(candidate) {
				return true
			}
		}
	}
	return false
}

func fieldValueBSONRankOf(v FieldValue) (int, bool) {
	norm, ok := normalizeScalarFieldValue(v)
	if !ok {
		return 0, false
	}
	if norm.Kind == FieldValueRawBSON {
		return bsonScalarTypeRank(bsoncore.Type(norm.BSONType))
	}
	return fieldValueBSONRank(norm.Kind)
}

var errIncompatibleBSONBracket = errors.New("collections: incompatible BSON comparison bracket")

func compareBSONValueWithFieldValue(cur bsoncore.Value, target FieldValue) (int, error) {
	return compareBSONValueWithFieldValueMode(cur, target, true)
}

func compareBSONValueWithFieldValueMode(cur bsoncore.Value, target FieldValue, typeBracketed bool) (int, error) {
	norm, normOK := normalizeScalarFieldValue(target)
	if !normOK {
		return 0, fmt.Errorf("collections: malformed raw BSON operand for type %s", bsoncore.Type(target.BSONType))
	}
	target = norm
	cr, cok := bsonScalarTypeRank(cur.Type)
	if !cok {
		return 0, fmt.Errorf("collections: unsupported BSON scalar comparison type %s", cur.Type)
	}
	tr, tok := fieldValueBSONRankOf(target)
	if !tok {
		return 0, fmt.Errorf("collections: unsupported target comparison kind %d", target.Kind)
	}
	if cr != tr {
		if typeBracketed {
			return 0, errIncompatibleBSONBracket
		}
		if cr < tr {
			return -1, nil
		}
		return 1, nil
	}
	switch cr {
	case 1:
		return 0, nil
	case 2:
		if cur.Type == bsoncore.TypeDecimal128 || (target.Kind == FieldValueRawBSON && bsoncore.Type(target.BSONType) == bsoncore.TypeDecimal128) {
			tTyp, tData, ok := encodeFieldValueToBSONRawValue(target)
			if !ok {
				return 0, fmt.Errorf("collections: unsupported numeric target kind %d for Decimal128 comparison", target.Kind)
			}
			var curBuf [32]byte
			kCur, err := appendCanonicalBSONIndexNumberV2(curBuf[:0], bson.RawValue{Type: bson.Type(cur.Type), Value: cur.Data})
			if err != nil {
				return 0, err
			}
			var tgtBuf [32]byte
			kTgt, err := appendCanonicalBSONIndexNumberV2(tgtBuf[:0], bson.RawValue{Type: bson.Type(tTyp), Value: tData})
			if err != nil {
				return 0, err
			}
			return bytes.Compare(kCur, kTgt), nil
		}
		var ci int64
		var cf float64
		var cIsInt bool
		switch cur.Type {
		case bsoncore.TypeInt32:
			v, _ := cur.Int32OK()
			ci, cf, cIsInt = int64(v), float64(v), true
		case bsoncore.TypeInt64:
			v, _ := cur.Int64OK()
			ci, cf, cIsInt = v, float64(v), true
		case bsoncore.TypeDouble:
			v, _ := cur.DoubleOK()
			cf = v
		}
		var ti int64
		var tf float64
		var tIsInt bool
		switch target.Kind {
		case FieldValueInt32, FieldValueInt64:
			ti, tf, tIsInt = target.Int64, float64(target.Int64), true
		case FieldValueFloat64:
			tf = target.Float64
		}
		if cIsInt && tIsInt {
			if ci < ti {
				return -1, nil
			}
			if ci > ti {
				return 1, nil
			}
			return 0, nil
		}
		if cIsInt {
			return compareFieldInt64Float64(ci, tf), nil
		}
		if tIsInt {
			return -compareFieldInt64Float64(ti, cf), nil
		}
		if math.IsNaN(cf) {
			if math.IsNaN(tf) {
				return 0, nil
			}
			return -1, nil
		}
		if math.IsNaN(tf) {
			return 1, nil
		}
		if cf < tf {
			return -1, nil
		}
		if cf > tf {
			return 1, nil
		}
		return 0, nil
	case 3:
		cs, _ := cur.StringValueOK()
		if cs < target.Str {
			return -1, nil
		}
		if cs > target.Str {
			return 1, nil
		}
		return 0, nil
	case 4:
		subtype, cbin, _ := cur.BinaryOK()
		targetSubtype := byte(0)
		targetBytes := target.Bytes
		if target.Kind == FieldValueRawBSON {
			if ts, tb, ok := (bsoncore.Value{Type: bsoncore.Type(target.BSONType), Data: target.Bytes}).BinaryOK(); ok {
				targetSubtype = ts
				targetBytes = tb
			}
		}
		if len(cbin) != len(targetBytes) {
			if len(cbin) < len(targetBytes) {
				return -1, nil
			}
			return 1, nil
		}
		if subtype != targetSubtype {
			if subtype < targetSubtype {
				return -1, nil
			}
			return 1, nil
		}
		return bytes.Compare(cbin, targetBytes), nil
	case 5:
		coid, _ := cur.ObjectIDOK()
		return bytes.Compare(coid[:], target.ObjectID[:]), nil
	case 6:
		cb, _ := cur.BooleanOK()
		if cb == target.Bool {
			return 0, nil
		}
		if !cb && target.Bool {
			return -1, nil
		}
		return 1, nil
	case 7:
		cd, _ := cur.DateTimeOK()
		if cd < target.Int64 {
			return -1, nil
		}
		if cd > target.Int64 {
			return 1, nil
		}
		return 0, nil
	case 8:
		ct, ci, _ := cur.TimestampOK()
		if ct < target.TimestampT {
			return -1, nil
		}
		if ct > target.TimestampT {
			return 1, nil
		}
		if ci < target.TimestampI {
			return -1, nil
		}
		if ci > target.TimestampI {
			return 1, nil
		}
		return 0, nil
	default:
		return 0, errors.New("collections: unsupported BSON comparison")
	}
}

func appendBSONMinMaxElement(dst []byte, key string, cur bsoncore.Value, target FieldValue, isMax bool) ([]byte, bool, error) {
	cmp, err := compareBSONValueWithFieldValueMode(cur, target, false)
	if err != nil {
		return dst, false, err
	}
	replace := (!isMax && cmp > 0) || (isMax && cmp < 0)
	if !replace {
		return bsoncore.AppendValueElement(dst, key, cur), false, nil
	}
	out, err := appendBSONFieldValueElement(dst, key, target)
	return out, true, err
}

// applyGeneralBSONMutation handles dotted paths, $rename, and array operators
// ($push, $addToSet, $pop, $pull, $pullAll) on BSON documents cleanly.
func applyGeneralBSONMutation(current []byte, mut DocumentMutation) ([]byte, bool, error) {
	var doc bson.D
	if err := bson.Unmarshal(current, &doc); err != nil {
		return nil, false, err
	}
	now := mut.nowUTC()
	changed := false
	for i := range mut.Ops {
		op := &mut.Ops[i]
		if op.Op == FieldOpSetOnInsert {
			continue
		}
		var opChanged bool
		var err error
		doc, opChanged, err = applyBSONDMutationOp(doc, op, now)
		if err != nil {
			return nil, false, err
		}
		if opChanged {
			changed = true
		}
	}
	if !changed {
		return nil, false, nil
	}
	out, err := bson.Marshal(doc)
	if err != nil {
		return nil, false, err
	}
	return out, true, nil
}

func fieldValueToBSONAny(v FieldValue) (any, error) {
	switch v.Kind {
	case FieldValueNull:
		return nil, nil
	case FieldValueBool:
		return v.Bool, nil
	case FieldValueInt32:
		return int32(v.Int64), nil
	case FieldValueInt64:
		return v.Int64, nil
	case FieldValueFloat64:
		return v.Float64, nil
	case FieldValueString:
		return v.Str, nil
	case FieldValueBytes:
		return bson.Binary{Subtype: 0x00, Data: bytes.Clone(v.Bytes)}, nil
	case FieldValueDateTime:
		return bson.DateTime(v.Int64), nil
	case FieldValueTimestamp:
		return bson.Timestamp{T: v.TimestampT, I: v.TimestampI}, nil
	case FieldValueObjectID:
		return bson.ObjectID(v.ObjectID), nil
	case FieldValueRawBSON:
		rv := bson.RawValue{Type: bson.Type(v.BSONType), Value: v.Bytes}
		var out any
		if err := rv.Unmarshal(&out); err != nil {
			return nil, err
		}
		return out, nil
	case FieldValueRawJSON:
		var out any
		if err := bson.UnmarshalExtJSON(v.Bytes, false, &out); err != nil {
			return nil, err
		}
		return out, nil
	default:
		return nil, fmt.Errorf("collections: unsupported FieldValue kind %d", v.Kind)
	}
}

func applyBSONDMutationOp(doc bson.D, op *FieldMutation, now time.Time) (bson.D, bool, error) {
	if op.Op == FieldOpRename {
		srcSegs := strings.Split(op.Path, ".")
		val, found, err := getBSONDPath(doc, srcSegs)
		if err != nil || !found {
			return doc, false, err
		}
		var removed bool
		doc, removed, err = unsetBSONDPath(doc, srcSegs)
		if err != nil {
			return doc, false, err
		}
		dstSegs := strings.Split(op.TargetPath, ".")
		var setChanged bool
		doc, setChanged, err = setBSONDPath(doc, dstSegs, val)
		if err != nil {
			return doc, false, err
		}
		return doc, removed || setChanged, nil
	}
	segs := strings.Split(op.Path, ".")
	switch op.Op {
	case FieldOpUnset:
		return unsetBSONDPath(doc, segs)
	case FieldOpSet:
		val, err := fieldValueToBSONAny(op.Value)
		if err != nil {
			return doc, false, err
		}
		return setBSONDPath(doc, segs, val)
	case FieldOpCurrentDate:
		var val any
		if op.CurrentDateTimestamp {
			val = bson.Timestamp{T: uint32(now.Unix()), I: 1}
		} else {
			val = bson.DateTime(now.UnixMilli())
		}
		return setBSONDPath(doc, segs, val)
	case FieldOpInc, FieldOpMul, FieldOpMin, FieldOpMax:
		cur, found, err := getBSONDPath(doc, segs)
		if err != nil {
			return doc, false, err
		}
		if !found {
			switch op.Op {
			case FieldOpInc, FieldOpMin, FieldOpMax:
				val, err := fieldValueToBSONAny(op.Value)
				if err != nil {
					return doc, false, err
				}
				return setBSONDPath(doc, segs, val)
			case FieldOpMul:
				var zero any = int64(0)
				if op.Value.Kind == FieldValueInt32 {
					zero = int32(0)
				} else if op.Value.Kind == FieldValueFloat64 {
					zero = float64(0)
				}
				return setBSONDPath(doc, segs, zero)
			}
		}
		t, raw, err := bson.MarshalValue(cur)
		if err != nil {
			return doc, false, err
		}
		curVal := bsoncore.Value{Type: bsoncore.Type(t), Data: raw}
		var tmp []byte
		var elemChanged bool
		switch op.Op {
		case FieldOpInc:
			tmp, elemChanged, err = appendBSONIncElement(tmp, "v", curVal, op.Value)
		case FieldOpMul:
			tmp, elemChanged, err = appendBSONMulElement(tmp, "v", curVal, op.Value)
		case FieldOpMin, FieldOpMax:
			tmp, elemChanged, err = appendBSONMinMaxElement(tmp, "v", curVal, op.Value, op.Op == FieldOpMax)
		}
		if err != nil || !elemChanged {
			return doc, false, err
		}
		elem, _, ok := bsoncore.ReadElement(tmp)
		if !ok {
			return doc, false, errors.New("collections: malformed mutated BSON element")
		}
		nv := bson.RawValue{Type: bson.Type(elem.Value().Type), Value: elem.Value().Data}
		var nextAny any
		if err := nv.Unmarshal(&nextAny); err != nil {
			return doc, false, err
		}
		return setBSONDPath(doc, segs, nextAny)
	case FieldOpPush, FieldOpAddToSet, FieldOpPop, FieldOpPull, FieldOpPullAll:
		return applyBSONDArrayOp(doc, segs, op)
	default:
		return doc, false, fmt.Errorf("collections: unsupported mutation op %d", op.Op)
	}
}

func applyBSONDArrayOp(doc bson.D, segs []string, op *FieldMutation) (bson.D, bool, error) {
	cur, found, err := getBSONDPath(doc, segs)
	if err != nil {
		return doc, false, err
	}
	arr := bson.A{}
	if found {
		switch v := cur.(type) {
		case bson.A:
			arr = make(bson.A, len(v))
			copy(arr, v)
		case []any:
			arr = make(bson.A, len(v))
			copy(arr, v)
		default:
			return doc, false, fmt.Errorf("collections: field %q is not an array", op.Path)
		}
	}
	switch op.Op {
	case FieldOpPush:
		var items bson.A
		if op.HasEach {
			items = make(bson.A, 0, len(op.Values))
			for _, fv := range op.Values {
				av, err := fieldValueToBSONAny(fv)
				if err != nil {
					return doc, false, err
				}
				items = append(items, av)
			}
		} else {
			av, err := fieldValueToBSONAny(op.Value)
			if err != nil {
				return doc, false, err
			}
			items = bson.A{av}
		}
		if op.Position != nil {
			pos := *op.Position
			if pos > len(arr) {
				pos = len(arr)
			}
			next := make(bson.A, 0, len(arr)+len(items))
			next = append(next, arr[:pos]...)
			next = append(next, items...)
			next = append(next, arr[pos:]...)
			arr = next
		} else {
			arr = append(arr, items...)
		}
		if op.Slice != nil {
			sl := *op.Slice
			if sl == 0 {
				arr = bson.A{}
			} else if sl > 0 && len(arr) > sl {
				arr = arr[:sl]
			} else if sl < 0 && sl > -len(arr) {
				arr = arr[len(arr)+sl:]
			}
		}
		return setBSONDPath(doc, segs, arr)
	case FieldOpAddToSet:
		var items []FieldValue
		if op.HasEach {
			items = op.Values
		} else {
			items = []FieldValue{op.Value}
		}
		if len(arr)*len(items) > documentMutationMaxComparisonWork {
			return doc, false, errors.New("collections: $addToSet exceeded comparison work budget")
		}
		added := false
		for _, fv := range items {
			av, err := fieldValueToBSONAny(fv)
			if err != nil {
				return doc, false, err
			}
			exists := false
			for _, existing := range arr {
				if bsonValuesEqual(existing, av) {
					exists = true
					break
				}
			}
			if !exists {
				arr = append(arr, av)
				added = true
			}
		}
		if !added && found {
			return doc, false, nil
		}
		return setBSONDPath(doc, segs, arr)
	case FieldOpPop:
		if !found || len(arr) == 0 {
			return doc, false, nil
		}
		if op.PopDirection < 0 {
			arr = arr[1:]
		} else {
			arr = arr[:len(arr)-1]
		}
		return setBSONDPath(doc, segs, arr)
	case FieldOpPull, FieldOpPullAll:
		if !found || len(arr) == 0 {
			return doc, false, nil
		}
		var targets []any
		if op.Op == FieldOpPull {
			av, err := fieldValueToBSONAny(op.Value)
			if err != nil {
				return doc, false, err
			}
			targets = []any{av}
		} else {
			targets = make([]any, 0, len(op.Values))
			for _, fv := range op.Values {
				av, err := fieldValueToBSONAny(fv)
				if err != nil {
					return doc, false, err
				}
				targets = append(targets, av)
			}
		}
		if len(arr)*len(targets) > documentMutationMaxComparisonWork {
			return doc, false, errors.New("collections: $pull/$pullAll exceeded comparison work budget")
		}
		dst := make(bson.A, 0, len(arr))
		removed := false
		for _, el := range arr {
			match := false
			for _, tgt := range targets {
				if bsonValuesEqual(el, tgt) {
					match = true
					break
				}
			}
			if match {
				removed = true
			} else {
				dst = append(dst, el)
			}
		}
		if !removed {
			return doc, false, nil
		}
		return setBSONDPath(doc, segs, dst)
	}
	return doc, false, nil
}

func bsonValuesEqual(a, b any) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	// Exact numeric cross-type equality (int32, int64, float64, Decimal128) without float64 rounding.
	ai, af, aInt, aok := anyToBSONNumeric(a)
	bi, bf, bInt, bok := anyToBSONNumeric(b)
	_, aDec := a.(bson.Decimal128)
	_, bDec := b.(bson.Decimal128)
	if aDec || bDec {
		if !(aok || aDec) || !(bok || bDec) {
			return false
		}
		ta, ba, errA := bson.MarshalValue(a)
		tb, bb, errB := bson.MarshalValue(b)
		if errA != nil || errB != nil {
			return false
		}
		var aBuf, bBuf [32]byte
		kA, errA := appendCanonicalBSONIndexNumberV2(aBuf[:0], bson.RawValue{Type: ta, Value: ba})
		kB, errB := appendCanonicalBSONIndexNumberV2(bBuf[:0], bson.RawValue{Type: tb, Value: bb})
		if errA == nil && errB == nil {
			return bytes.Equal(kA, kB)
		}
		return ta == tb && bytes.Equal(ba, bb)
	}
	if aok {
		if !bok {
			return false
		}
		if aInt && bInt {
			return ai == bi
		}
		if aInt {
			return compareFieldInt64Float64(ai, bf) == 0
		}
		if bInt {
			return compareFieldInt64Float64(bi, af) == 0
		}
		if math.IsNaN(af) && math.IsNaN(bf) {
			return true
		}
		return af == bf
	}
	if bok {
		return false
	}
	ta, ba, errA := bson.MarshalValue(a)
	tb, bb, errB := bson.MarshalValue(b)
	if errA != nil || errB != nil {
		return false
	}
	return ta == tb && bytes.Equal(ba, bb)
}

func anyToBSONNumeric(v any) (iv int64, fv float64, isInt bool, ok bool) {
	switch n := v.(type) {
	case int32:
		return int64(n), 0, true, true
	case int64:
		return n, 0, true, true
	case int:
		return int64(n), 0, true, true
	case float64:
		return 0, n, false, true
	case float32:
		return 0, float64(n), false, true
	default:
		return 0, 0, false, false
	}
}

func getBSONDPath(doc bson.D, segs []string) (any, bool, error) {
	cur := doc
	for depth, seg := range segs {
		found := false
		for _, e := range cur {
			if e.Key != seg {
				continue
			}
			if depth == len(segs)-1 {
				return e.Value, true, nil
			}
			sub, ok := e.Value.(bson.D)
			if !ok {
				return nil, false, nil
			}
			cur = sub
			found = true
			break
		}
		if !found {
			return nil, false, nil
		}
	}
	return nil, false, nil
}

func setBSONDPath(doc bson.D, segs []string, val any) (bson.D, bool, error) {
	seg := segs[0]
	if len(segs) == 1 {
		for i := range doc {
			if doc[i].Key == seg {
				if bsonValuesEqual(doc[i].Value, val) {
					ta, ba, ea := bson.MarshalValue(doc[i].Value)
					tb, bb, eb := bson.MarshalValue(val)
					if ea == nil && eb == nil && ta == tb && bytes.Equal(ba, bb) {
						return doc, false, nil
					}
				}
				doc[i].Value = val
				return doc, true, nil
			}
		}
		return append(doc, bson.E{Key: seg, Value: val}), true, nil
	}
	for i := range doc {
		if doc[i].Key == seg {
			sub, ok := doc[i].Value.(bson.D)
			if !ok {
				return doc, false, fmt.Errorf("collections: cannot traverse non-document field %q", seg)
			}
			nextSub, changed, err := setBSONDPath(sub, segs[1:], val)
			if err != nil {
				return doc, false, err
			}
			doc[i].Value = nextSub
			return doc, changed, nil
		}
	}
	sub, changed, err := setBSONDPath(nil, segs[1:], val)
	if err != nil {
		return doc, false, err
	}
	return append(doc, bson.E{Key: seg, Value: sub}), changed, nil
}

func unsetBSONDPath(doc bson.D, segs []string) (bson.D, bool, error) {
	seg := segs[0]
	if len(segs) == 1 {
		for i := range doc {
			if doc[i].Key == seg {
				return append(doc[:i], doc[i+1:]...), true, nil
			}
		}
		return doc, false, nil
	}
	for i := range doc {
		if doc[i].Key == seg {
			sub, ok := doc[i].Value.(bson.D)
			if !ok {
				return doc, false, nil
			}
			nextSub, changed, err := unsetBSONDPath(sub, segs[1:])
			if err != nil {
				return doc, false, err
			}
			doc[i].Value = nextSub
			return doc, changed, nil
		}
	}
	return doc, false, nil
}

func buildBSONUpsertDocument(id []byte, mut DocumentMutation, opts MutateOptions) ([]byte, error) {
	var doc bson.D
	if opts.UpsertIDValue != nil {
		av, err := fieldValueToBSONAny(*opts.UpsertIDValue)
		if err != nil {
			return nil, err
		}
		doc = append(doc, bson.E{Key: "_id", Value: av})
	} else {
		doc = append(doc, bson.E{Key: "_id", Value: decodeIDForUpsert(id)})
	}
	for _, p := range opts.UpsertFilterFields {
		if p.Op != FilterOpEq || p.Field == "_id" {
			continue
		}
		av, err := fieldValueToBSONAny(p.Value)
		if err != nil {
			return nil, err
		}
		doc, _, err = setBSONDPath(doc, strings.Split(p.Field, "."), av)
		if err != nil {
			return nil, err
		}
	}
	now := mut.nowUTC()
	for i := range mut.Ops {
		op := &mut.Ops[i]
		if op.Op == FieldOpSetOnInsert {
			if op.Path == "_id" {
				continue
			}
			av, err := fieldValueToBSONAny(op.Value)
			if err != nil {
				return nil, err
			}
			doc, _, err = setBSONDPath(doc, strings.Split(op.Path, "."), av)
			if err != nil {
				return nil, err
			}
			continue
		}
		var err error
		doc, _, err = applyBSONDMutationOp(doc, op, now)
		if err != nil {
			return nil, err
		}
	}
	return bson.Marshal(doc)
}

// decodeIDForUpsert recovers a readable string/scalar _id when UpsertIDValue is
// omitted; handles both Mongo-gateway primary keys (1-byte depth + BSON type)
// and plain UTF-8 native document IDs.
func decodeIDForUpsert(id []byte) any {
	if len(id) >= 7 && id[0] == 1 && id[1] == byte(bson.TypeString) {
		n := int(binary.LittleEndian.Uint32(id[2:6]))
		if 6+n == len(id) && n > 0 && id[len(id)-1] == 0 {
			return string(id[6 : len(id)-1])
		}
	}
	return string(id)
}

func matchBSONDocumentFilter(raw []byte, filter DocumentFilter) (bool, error) {
	doc := bsoncore.Document(raw)
	for _, p := range filter.Predicates {
		val, err := lookupBSONPath(doc, p.Field)
		if err != nil {
			return false, err
		}
		ok, err := matchBSONFieldPredicate(val, p)
		if err != nil || !ok {
			return false, err
		}
	}
	return true, nil
}

func lookupBSONPath(doc bsoncore.Document, path string) (bsoncore.Value, error) {
	if !strings.ContainsRune(path, '.') {
		val, err := doc.LookupErr(path)
		if err != nil {
			return bsoncore.Value{}, nil
		}
		return val, nil
	}
	parts := strings.Split(path, ".")
	val, err := doc.LookupErr(parts...)
	if err != nil {
		return bsoncore.Value{}, nil
	}
	return val, nil
}

func matchBSONFieldPredicate(val bsoncore.Value, p FieldPredicate) (bool, error) {
	if val.Type == 0 {
		return predicateMatchesMissingField(p), nil
	}
	if p.Op == FilterOpIn {
		for _, candidate := range p.Values {
			cmp, err := compareBSONValueWithFieldValue(val, candidate)
			if err == nil && cmp == 0 {
				return true, nil
			}
		}
		return false, nil
	}
	cmp, err := compareBSONValueWithFieldValue(val, p.Value)
	if err != nil {
		return false, nil
	}
	switch p.Op {
	case FilterOpEq:
		return cmp == 0, nil
	case FilterOpGt:
		return cmp > 0, nil
	case FilterOpGte:
		return cmp >= 0, nil
	case FilterOpLt:
		return cmp < 0, nil
	case FilterOpLte:
		return cmp <= 0, nil
	default:
		return false, fmt.Errorf("collections: unsupported filter op %d", p.Op)
	}
}

func extractBSONSortField(raw []byte, field string) (FieldValue, bool) {
	val, err := lookupBSONPath(bsoncore.Document(raw), field)
	if err != nil || val.Type == 0 {
		return FieldValue{}, false
	}
	return bsonCoreValueToFieldValue(val)
}

func bsonCoreValueToFieldValue(val bsoncore.Value) (FieldValue, bool) {
	switch val.Type {
	case bsoncore.TypeNull:
		return FieldNull(), true
	case bsoncore.TypeBoolean:
		v, ok := val.BooleanOK()
		return FieldBool(v), ok
	case bsoncore.TypeInt32:
		v, ok := val.Int32OK()
		return FieldInt32(v), ok
	case bsoncore.TypeInt64:
		v, ok := val.Int64OK()
		return FieldInt64(v), ok
	case bsoncore.TypeDouble:
		v, ok := val.DoubleOK()
		return FieldFloat64(v), ok
	case bsoncore.TypeString:
		v, ok := val.StringValueOK()
		return FieldString(v), ok
	case bsoncore.TypeDateTime:
		v, ok := val.DateTimeOK()
		return FieldDateTime(v), ok
	case bsoncore.TypeTimestamp:
		t, i, ok := val.TimestampOK()
		return FieldTimestamp(t, i), ok
	case bsoncore.TypeObjectID:
		oid, ok := val.ObjectIDOK()
		return FieldObjectID(oid), ok
	default:
		return FieldRawBSON(byte(val.Type), bytes.Clone(val.Data)), true
	}
}

func projectBSONDocument(raw []byte, fields []string) ([]byte, error) {
	if len(fields) == 0 {
		return bytes.Clone(raw), nil
	}
	doc := bsoncore.Document(raw)
	idx, dst := bsoncore.AppendDocumentStart(nil)
	want := make(map[string]struct{}, len(fields)+1)
	want["_id"] = struct{}{}
	for _, f := range fields {
		want[f] = struct{}{}
	}
	elems, err := doc.Elements()
	if err != nil {
		return nil, err
	}
	for _, el := range elems {
		if _, ok := want[el.Key()]; ok {
			dst = append(dst, el...)
		}
	}
	return bsoncore.AppendDocumentEnd(dst, idx)
}

// compareFieldValues orders two scalar FieldValues consistently across all
// three formats (null < number < string < objectid < bool < datetime < timestamp).
func compareFieldInt64Float64(i int64, f float64) int {
	if math.IsNaN(f) {
		return 1
	}
	const minInt64Float = -9223372036854775808.0 // -2^63, exact in float64
	const maxInt64Plus1 = 9223372036854775808.0  // +2^63, exact in float64
	if f < minInt64Float {
		return 1
	}
	if f == minInt64Float {
		if i == math.MinInt64 {
			return 0
		}
		return 1
	}
	if f >= maxInt64Plus1 {
		return -1
	}
	trunc := int64(f)
	if i < trunc {
		return -1
	}
	if i > trunc {
		return 1
	}
	frac := f - float64(trunc)
	if frac > 0 {
		return -1
	}
	if frac < 0 {
		return 1
	}
	return 0
}

func compareFieldValues(a, b FieldValue) int {
	aNorm, aNormOK := normalizeScalarFieldValue(a)
	bNorm, bNormOK := normalizeScalarFieldValue(b)
	a, b = aNorm, bNorm
	ra, aok := fieldValueBSONRankOf(a)
	rb, bok := fieldValueBSONRankOf(b)
	aok = aok && aNormOK
	bok = bok && bNormOK
	if !aok && !bok {
		return 0
	}
	if !aok {
		return -1
	}
	if !bok {
		return 1
	}
	if ra != rb {
		if ra < rb {
			return -1
		}
		return 1
	}
	switch ra {
	case 1:
		return 0
	case 2:
		if a.Kind == FieldValueRawBSON || b.Kind == FieldValueRawBSON {
			aTyp, aData, aEncOK := encodeFieldValueToBSONRawValue(a)
			bTyp, bData, bEncOK := encodeFieldValueToBSONRawValue(b)
			if aEncOK && bEncOK {
				var aBuf, bBuf [32]byte
				kA, errA := appendCanonicalBSONIndexNumberV2(aBuf[:0], bson.RawValue{Type: bson.Type(aTyp), Value: aData})
				kB, errB := appendCanonicalBSONIndexNumberV2(bBuf[:0], bson.RawValue{Type: bson.Type(bTyp), Value: bData})
				if errA == nil && errB == nil {
					return bytes.Compare(kA, kB)
				}
			}
		}
		aInt := a.Kind == FieldValueInt32 || a.Kind == FieldValueInt64
		bInt := b.Kind == FieldValueInt32 || b.Kind == FieldValueInt64
		if aInt && bInt {
			if a.Int64 < b.Int64 {
				return -1
			}
			if a.Int64 > b.Int64 {
				return 1
			}
			return 0
		}
		if aInt {
			return compareFieldInt64Float64(a.Int64, b.Float64)
		}
		if bInt {
			return -compareFieldInt64Float64(b.Int64, a.Float64)
		}
		af := a.Float64
		bf := b.Float64
		if math.IsNaN(af) {
			if math.IsNaN(bf) {
				return 0
			}
			return -1
		}
		if math.IsNaN(bf) {
			return 1
		}
		if af < bf {
			return -1
		}
		if af > bf {
			return 1
		}
		return 0
	case 3:
		if a.Str < b.Str {
			return -1
		}
		if a.Str > b.Str {
			return 1
		}
		return 0
	case 4:
		return bytes.Compare(a.Bytes, b.Bytes)
	case 5:
		return bytes.Compare(a.ObjectID[:], b.ObjectID[:])
	case 6:
		if a.Bool == b.Bool {
			return 0
		}
		if !a.Bool && b.Bool {
			return -1
		}
		return 1
	case 7:
		if a.Int64 < b.Int64 {
			return -1
		}
		if a.Int64 > b.Int64 {
			return 1
		}
		return 0
	case 8:
		if a.TimestampT != b.TimestampT {
			if a.TimestampT < b.TimestampT {
				return -1
			}
			return 1
		}
		if a.TimestampI < b.TimestampI {
			return -1
		}
		if a.TimestampI > b.TimestampI {
			return 1
		}
		return 0
	default:
		return 0
	}
}

func formatFloat64JSON(dst []byte, v float64) []byte {
	return strconv.AppendFloat(dst, v, 'g', -1, 64)
}
