package query

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

const mongoTypeMaskRawBSONExact uint32 = (1 << uint(bson.TypeDouble)) |
	(1 << uint(bson.TypeNull)) |
	(1 << uint(bson.TypeInt32)) |
	(1 << uint(bson.TypeInt64)) |
	(1 << uint(bson.TypeDecimal128)) |
	(1 << uint(bson.TypeTimestamp)) |
	(1 << uint(bson.TypeRegex))

func mongoTypeMaskForCode(code int64) (uint32, bool) {
	switch code {
	case 1:
		return 1 << uint(bson.TypeDouble), true
	case 2:
		return 1 << uint(bson.TypeString), true
	case 3:
		return 1 << uint(bson.TypeEmbeddedDocument), true
	case 4:
		return 1 << uint(bson.TypeArray), true
	case 5:
		return 1 << uint(bson.TypeBinary), true
	case 7:
		return 1 << uint(bson.TypeObjectID), true
	case 8:
		return 1 << uint(bson.TypeBoolean), true
	case 9:
		return 1 << uint(bson.TypeDateTime), true
	case 10:
		return 1 << uint(bson.TypeNull), true
	case 11:
		return 1 << uint(bson.TypeRegex), true
	case 16:
		return 1 << uint(bson.TypeInt32), true
	case 17:
		return 1 << uint(bson.TypeTimestamp), true
	case 18:
		return 1 << uint(bson.TypeInt64), true
	case 19:
		return 1 << uint(bson.TypeDecimal128), true
	default:
		return 0, false
	}
}

func mongoTypeMaskForAlias(alias string) (uint32, bool) {
	switch alias {
	case "double":
		return 1 << uint(bson.TypeDouble), true
	case "string":
		return 1 << uint(bson.TypeString), true
	case "object":
		return 1 << uint(bson.TypeEmbeddedDocument), true
	case "array":
		return 1 << uint(bson.TypeArray), true
	case "binData":
		return 1 << uint(bson.TypeBinary), true
	case "objectId":
		return 1 << uint(bson.TypeObjectID), true
	case "bool":
		return 1 << uint(bson.TypeBoolean), true
	case "date":
		return 1 << uint(bson.TypeDateTime), true
	case "null":
		return 1 << uint(bson.TypeNull), true
	case "regex":
		return 1 << uint(bson.TypeRegex), true
	case "int":
		return 1 << uint(bson.TypeInt32), true
	case "timestamp":
		return 1 << uint(bson.TypeTimestamp), true
	case "long":
		return 1 << uint(bson.TypeInt64), true
	case "decimal":
		return 1 << uint(bson.TypeDecimal128), true
	case "number":
		return (1 << uint(bson.TypeDouble)) |
			(1 << uint(bson.TypeInt32)) |
			(1 << uint(bson.TypeInt64)) |
			(1 << uint(bson.TypeDecimal128)), true
	default:
		return 0, false
	}
}

func parseSingleMongoTypeMaskValue(v Value) (uint32, error) {
	switch v.Kind {
	case KindString:
		alias := v.AsStringUnsafe()
		mask, ok := mongoTypeMaskForAlias(alias)
		if !ok {
			return 0, fmt.Errorf("%w: MONGO_TYPE unsupported alias %q", ErrUnsupportedPlan, alias)
		}
		return mask, nil
	case KindInt64:
		mask, ok := mongoTypeMaskForCode(v.I64)
		if !ok {
			return 0, fmt.Errorf("%w: MONGO_TYPE unsupported code %d", ErrUnsupportedPlan, v.I64)
		}
		return mask, nil
	case KindFloat64:
		if math.IsNaN(v.F64) || math.IsInf(v.F64, 0) || math.Trunc(v.F64) != v.F64 {
			return 0, fmt.Errorf("%w: MONGO_TYPE code must be an integer", ErrUnsupportedPlan)
		}
		code := int64(v.F64)
		mask, ok := mongoTypeMaskForCode(code)
		if !ok {
			return 0, fmt.Errorf("%w: MONGO_TYPE unsupported code %d", ErrUnsupportedPlan, code)
		}
		return mask, nil
	default:
		return 0, fmt.Errorf("%w: MONGO_TYPE operand must be a type code, alias, or non-empty array", ErrUnsupportedPlan)
	}
}

func parseMongoTypeMaskValue(v Value) (uint32, error) {
	if v.Kind == KindArray {
		if len(v.Elems) == 0 {
			return 0, fmt.Errorf("%w: MONGO_TYPE array must not be empty", ErrUnsupportedPlan)
		}
		var mask uint32
		for _, item := range v.Elems {
			m, err := parseSingleMongoTypeMaskValue(item)
			if err != nil {
				return 0, err
			}
			mask |= m
		}
		return mask, nil
	}
	return parseSingleMongoTypeMaskValue(v)
}

func valueToMongoTypeMask(v Value) uint32 {
	switch v.Kind {
	case KindMissing:
		return 0
	case KindNull:
		return 1 << uint(bson.TypeNull)
	case KindBool:
		return 1 << uint(bson.TypeBoolean)
	case KindInt64:
		if v.I64 >= math.MinInt32 && v.I64 <= math.MaxInt32 {
			return 1 << uint(bson.TypeInt32)
		}
		return 1 << uint(bson.TypeInt64)
	case KindFloat64:
		return 1 << uint(bson.TypeDouble)
	case KindString:
		return 1 << uint(bson.TypeString)
	case KindBytes:
		return 1 << uint(bson.TypeBinary)
	case KindArray:
		return 1 << uint(bson.TypeArray)
	case KindObject:
		return 1 << uint(bson.TypeEmbeddedDocument)
	case KindDateTime:
		return 1 << uint(bson.TypeDateTime)
	case KindObjectID:
		return 1 << uint(bson.TypeObjectID)
	default:
		return 0
	}
}

func valueMatchesMongoTypeMask(v Value, mask uint32) bool {
	if v.Kind == KindMissing || mask == 0 {
		return false
	}
	if v.Kind == KindArray {
		if (mask & (1 << uint(bson.TypeArray))) != 0 {
			return true
		}
		for _, elem := range v.Elems {
			if (valueToMongoTypeMask(elem) & mask) != 0 {
				return true
			}
		}
		return false
	}
	return (valueToMongoTypeMask(v) & mask) != 0
}

func rawBSONValueMatchesTypeMask(rv bsoncore.Value, mask uint32) bool {
	if rv.Type == 0 || mask == 0 {
		return false
	}
	if rv.Type == bsoncore.TypeArray {
		if (mask & (1 << uint(bson.TypeArray))) != 0 {
			return true
		}
		arr, ok := rv.ArrayOK()
		if !ok || len(arr) < 5 {
			return false
		}
		contents := arr[4 : len(arr)-1]
		for len(contents) > 0 {
			elem, next, ok := bsoncore.ReadElement(contents)
			if !ok {
				return false
			}
			ev, err := elem.ValueErr()
			if err != nil {
				return false
			}
			if ev.Type < 32 && (mask&(1<<uint(ev.Type))) != 0 {
				return true
			}
			contents = next
		}
		return false
	}
	return rv.Type < 32 && (mask&(1<<uint(rv.Type))) != 0
}

func (ce *CompiledExpr) evalMongoType(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) != 2 {
		return BoolValue(false), nil
	}
	mask := ce.mongoTypeMask
	if mask == 0 {
		mv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		mask, err = parseMongoTypeMaskValue(mv)
		if err != nil {
			return Value{}, err
		}
	}
	// When evaluating a direct top-level field against a raw BSON document and the
	// mask includes BSON-specific types (int32 vs int64, decimal128, timestamp, regex),
	// check the raw BSON element type without allocating.
	if ce.mongoFieldName != "" &&
		meta.DocFormat == collections.DocumentFormatBSON &&
		len(meta.Document) > 0 &&
		((mask&mongoTypeMaskRawBSONExact) != 0 || strings.Contains(ce.mongoFieldName, ".")) {
		if matched, found := rawBSONPathMatchesTypeMask(bsoncore.Document(meta.Document), ce.mongoFieldName, mask); found {
			return BoolValue(matched), nil
		}
		return BoolValue(false), nil
	}
	v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	return BoolValue(valueMatchesMongoTypeMask(v, mask)), nil
}

func truncateValueToInt64(v Value) (int64, bool) {
	switch v.Kind {
	case KindInt64:
		return v.I64, true
	case KindFloat64:
		if math.IsNaN(v.F64) || math.IsInf(v.F64, 0) {
			return 0, false
		}
		tr := math.Trunc(v.F64)
		const minInt64AsFloat64 = -9223372036854775808.0
		const maxInt64PlusOneAsFloat64 = 9223372036854775808.0
		if tr < minInt64AsFloat64 || tr >= maxInt64PlusOneAsFloat64 {
			return 0, false
		}
		return int64(tr), true
	default:
		return 0, false
	}
}

func int64MongoModMatches(v, divisor, remainder int64) bool {
	if divisor == 1 || divisor == -1 {
		return remainder == 0
	}
	return v%divisor == remainder
}

func valueMatchesMongoMod(v Value, divisor, remainder int64) bool {
	switch v.Kind {
	case KindInt64:
		return int64MongoModMatches(v.I64, divisor, remainder)
	case KindFloat64:
		iv, ok := truncateValueToInt64(v)
		if !ok {
			return false
		}
		return int64MongoModMatches(iv, divisor, remainder)
	case KindArray:
		for _, elem := range v.Elems {
			if elem.Kind == KindInt64 || elem.Kind == KindFloat64 {
				if iv, ok := truncateValueToInt64(elem); ok && int64MongoModMatches(iv, divisor, remainder) {
					return true
				}
			}
		}
		return false
	default:
		return false
	}
}

func (ce *CompiledExpr) evalMongoMod(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) != 3 {
		return BoolValue(false), nil
	}
	divisor := ce.modDivisor
	remainder := ce.modRemainder
	if !ce.hasConstMod {
		dv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		rv, err := ce.args[2].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		var ok bool
		divisor, ok = truncateValueToInt64(dv)
		if !ok || divisor == 0 {
			return Value{}, fmt.Errorf("%w: MONGO_MOD divisor must be a non-zero finite number", ErrUnsupportedPlan)
		}
		remainder, ok = truncateValueToInt64(rv)
		if !ok {
			return Value{}, fmt.Errorf("%w: MONGO_MOD remainder must be a finite number", ErrUnsupportedPlan)
		}
	}
	v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	return BoolValue(valueMatchesMongoMod(v, divisor, remainder)), nil
}

func mongoAllValueEqual(a, b Value) bool {
	if a.Kind == KindMissing || b.Kind == KindMissing {
		return false
	}
	if a.Kind == KindNull && b.Kind == KindNull {
		return true
	}
	if a.Kind == KindNull || b.Kind == KindNull {
		return false
	}
	return ValuesEqualForGroup(a, b, NullSemanticsMongo)
}

func (ce *CompiledExpr) evalMongoAll(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) != 2 {
		return BoolValue(false), nil
	}
	reqList := ce.inList
	if reqList == nil {
		rv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if rv.Kind != KindArray {
			return BoolValue(false), nil
		}
		reqList = rv.Elems
	}
	if len(reqList) == 0 {
		return BoolValue(false), nil
	}
	v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if v.Kind == KindMissing {
		for _, req := range reqList {
			if req.Kind != KindNull {
				return BoolValue(false), nil
			}
		}
		return BoolValue(true), nil
	}
	if v.Kind == KindArray {
		for _, req := range reqList {
			if mongoAllValueEqual(v, req) {
				continue
			}
			matched := false
			for _, elem := range v.Elems {
				if mongoAllValueEqual(elem, req) {
					matched = true
					break
				}
			}
			if !matched {
				return BoolValue(false), nil
			}
		}
		return BoolValue(true), nil
	}
	// Non-array field matches $all iff every required item equals the scalar value.
	for _, req := range reqList {
		if !mongoAllValueEqual(v, req) {
			return BoolValue(false), nil
		}
	}
	return BoolValue(true), nil
}

func (ce *CompiledExpr) evalMongoElemMatch(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) < 2 {
		return BoolValue(false), nil
	}
	v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if v.Kind != KindArray || len(v.Elems) == 0 {
		return BoolValue(false), nil
	}
	elemPred := ce.args[1]
	docOnly := ce.mongoElemDocOnly
	var elemTuple [1]Value
	var elemMeta RowMeta
	for _, elem := range v.Elems {
		if docOnly && elem.Kind != KindObject {
			continue
		}
		elemTuple[0] = elem
		ok, err := elemPred.EvalBool(elemTuple[:], elemMeta, arena, NullSemanticsMongo)
		if err != nil {
			return Value{}, err
		}
		if ok {
			return BoolValue(true), nil
		}
	}
	return BoolValue(false), nil
}

func isMongoElemMatchFuncName(name string) bool {
	return strings.EqualFold(strings.TrimSpace(name), "MONGO_ELEM_MATCH")
}

func mongoTypeNeedsFullDoc(e *Expr, params []Value) bool {
	if e == nil || e.Kind != ExprFunc || len(e.Args) != 2 {
		return false
	}
	if fid, ok := lookupFuncID(e.FuncName); !ok || fid != fnMongoType {
		return false
	}
	if e.Args[0] != nil && e.Args[0].Kind == ExprFunc && strings.EqualFold(strings.TrimSpace(e.Args[0].FuncName), "MONGO_PATH") {
		return true
	}
	typeVal, ok := resolveLiteralOrParam(e.Args[1], params)
	if !ok {
		return true
	}
	mask, err := parseMongoTypeMaskValue(typeVal)
	if err != nil {
		return true
	}
	return (mask & mongoTypeMaskRawBSONExact) != 0
}

func rawBSONPathMatchesTypeMask(doc bsoncore.Document, path string, mask uint32) (matched bool, found bool) {
	if !strings.Contains(path, ".") {
		rv, err := doc.LookupErr(path)
		if err != nil {
			return false, false
		}
		return rawBSONValueMatchesTypeMask(rv, mask), true
	}
	return rawBSONSegmentsMatchTypeMask(doc, strings.Split(path, "."), mask)
}

func rawBSONSegmentsMatchTypeMask(doc bsoncore.Document, segs []string, mask uint32) (matched bool, found bool) {
	if len(segs) == 0 {
		return false, false
	}
	rv, err := doc.LookupErr(segs[0])
	if err != nil {
		return false, false
	}
	if len(segs) == 1 {
		return rawBSONValueMatchesTypeMask(rv, mask), true
	}
	return rawBSONValueDescentMatchesTypeMask(rv, segs[1:], mask)
}

func rawBSONValueDescentMatchesTypeMask(rv bsoncore.Value, segs []string, mask uint32) (matched bool, found bool) {
	switch rv.Type {
	case bsoncore.TypeEmbeddedDocument:
		return rawBSONSegmentsMatchTypeMask(bsoncore.Document(rv.Data), segs, mask)
	case bsoncore.TypeArray:
		arr := bsoncore.Array(rv.Data)
		anyFound := false
		if idx, err := strconv.Atoi(segs[0]); err == nil && idx >= 0 {
			if elem, err := arr.IndexErr(uint(idx)); err == nil {
				if len(segs) == 1 {
					anyFound = true
					if rawBSONValueMatchesTypeMask(elem, mask) {
						return true, true
					}
				} else if m, f := rawBSONValueDescentMatchesTypeMask(elem, segs[1:], mask); f {
					anyFound = true
					if m {
						return true, true
					}
				}
			}
		}
		vals, err := arr.Values()
		if err != nil {
			return false, anyFound
		}
		for _, elem := range vals {
			if elem.Type == bsoncore.TypeEmbeddedDocument {
				m, f := rawBSONSegmentsMatchTypeMask(bsoncore.Document(elem.Data), segs, mask)
				if f {
					anyFound = true
					if m {
						return true, true
					}
				}
			} else if elem.Type == bsoncore.TypeArray {
				m, f := rawBSONValueDescentMatchesTypeMask(elem, segs, mask)
				if f {
					anyFound = true
					if m {
						return true, true
					}
				}
			}
		}
		return false, anyFound
	default:
		return false, false
	}
}
