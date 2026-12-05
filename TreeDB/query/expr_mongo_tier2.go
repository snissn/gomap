package query

import (
	"bytes"
	"fmt"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

const mongoTypeMaskRawBSONExact uint32 = ^uint32(0)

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
	case KindUint64:
		return 1 << uint(bson.TypeDouble)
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
	if len(ce.mongoRawSegs) > 0 &&
		meta.DocFormat == collections.DocumentFormatBSON &&
		len(meta.Document) > 0 &&
		((mask&mongoTypeMaskRawBSONExact) != 0 || len(ce.mongoRawSegs) > 1) {
		if matched, found := rawBSONSegmentsMatchTypeMask(bsoncore.Document(meta.Document), ce.mongoRawSegs, mask); found {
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
	case KindUint64:
		if v.U64 > math.MaxInt64 {
			return 0, false
		}
		return int64(v.U64), true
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

func uint64MongoModMatches(u uint64, divisor, remainder int64) bool {
	if u <= math.MaxInt64 {
		return int64MongoModMatches(int64(u), divisor, remainder)
	}
	if remainder < 0 {
		return false
	}
	if divisor == 1 || divisor == -1 {
		return remainder == 0
	}
	var d uint64
	if divisor > 0 {
		d = uint64(divisor)
	} else {
		d = uint64(-(divisor + 1)) + 1
	}
	return u%d == uint64(remainder)
}

func valueMatchesMongoMod(v Value, divisor, remainder int64, scalarOnly bool) bool {
	switch v.Kind {
	case KindInt64:
		return int64MongoModMatches(v.I64, divisor, remainder)
	case KindUint64:
		return uint64MongoModMatches(v.U64, divisor, remainder)
	case KindFloat64:
		iv, ok := truncateValueToInt64(v)
		if !ok {
			return false
		}
		return int64MongoModMatches(iv, divisor, remainder)
	case KindArray:
		if scalarOnly {
			return false
		}
		for _, elem := range v.Elems {
			if elem.Kind == KindUint64 {
				if uint64MongoModMatches(elem.U64, divisor, remainder) {
					return true
				}
				continue
			}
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
	if len(ce.args) < 3 || len(ce.args) > 4 {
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
	if len(ce.mongoRawSegs) > 0 && meta.DocFormat == collections.DocumentFormatBSON && len(meta.Document) > 0 {
		return BoolValue(rawBSONSegmentsMatchMod(bsoncore.Document(meta.Document), ce.mongoRawSegs, divisor, remainder, ce.mongoModScalarOnly)), nil
	}
	v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	return BoolValue(valueMatchesMongoMod(v, divisor, remainder, ce.mongoModScalarOnly)), nil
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
	if (a.Kind == KindFloat64 && math.IsNaN(a.F64)) || (b.Kind == KindFloat64 && math.IsNaN(b.F64)) {
		return false
	}
	if a.Kind == KindArray && b.Kind == KindArray {
		if len(a.Elems) != len(b.Elems) {
			return false
		}
		for i := range a.Elems {
			if !mongoAllValueEqual(a.Elems[i], b.Elems[i]) {
				return false
			}
		}
		return true
	}
	if a.Kind == KindObject && b.Kind == KindObject {
		if len(a.Elems) != len(b.Elems) {
			return false
		}
		for i := 0; i+1 < len(a.Elems); i += 2 {
			if !bytes.Equal(a.Elems[i].Bytes, b.Elems[i].Bytes) || !mongoAllValueEqual(a.Elems[i+1], b.Elems[i+1]) {
				return false
			}
		}
		return true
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
	if len(ce.mongoRawSegs) > 0 && meta.DocFormat == collections.DocumentFormatBSON && len(meta.Document) > 0 {
		return BoolValue(rawBSONSegmentsMatchAll(bsoncore.Document(meta.Document), ce.mongoRawSegs, reqList)), nil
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
	if len(ce.mongoRawSegs) > 0 && meta.DocFormat == collections.DocumentFormatBSON && len(meta.Document) > 0 {
		var oneArr [1]bsoncore.Array
		var arrays []bsoncore.Array
		if len(ce.mongoRawSegs) == 1 {
			rv, err := bsoncore.Document(meta.Document).LookupErr(ce.mongoRawSegs[0])
			if err == nil && rv.Type == bsoncore.TypeArray {
				if arr, ok := rv.ArrayOK(); ok {
					oneArr[0] = arr
					arrays = oneArr[:]
				}
			}
		} else {
			collectRawBSONArrayLeavesBySegs(bsoncore.Document(meta.Document), ce.mongoRawSegs, &arrays)
		}
		if len(arrays) == 0 {
			return BoolValue(false), nil
		}
		elemPred := ce.args[1]
		var elemTuple [1]Value
		var elemMeta RowMeta
		var elemDocBuf []byte
		for _, arr := range arrays {
			vals, err := arr.Values()
			if err != nil || len(vals) == 0 {
				continue
			}
			if ce.mongoElemDocOnly {
				for _, elem := range vals {
					if elem.Type != bsoncore.TypeEmbeddedDocument {
						continue
					}
					elemMeta = RowMeta{
						Document:  elem.Data,
						DocFormat: collections.DocumentFormatBSON,
					}
					if ce.mongoElemKeyTree == nil || ce.mongoElemKeyTree.all || len(ce.mongoElemKeyTree.children) > 0 {
						objVal, err := bsonCoreDocToQueryObjectProjected(bsoncore.Document(elem.Data), ce.mongoElemKeyTree, arena)
						if err != nil {
							matched, handled, evalErr := evalDocElemPredOnRawBSON(elemPred, bsoncore.Document(elem.Data), elemMeta, arena)
							if evalErr != nil {
								return Value{}, evalErr
							}
							if !handled {
								return Value{}, err
							}
							if matched {
								return BoolValue(true), nil
							}
							continue
						}
						elemTuple[0] = objVal
					} else {
						elemTuple[0] = Value{}
					}
					matched, err := elemPred.EvalBool(elemTuple[:], elemMeta, arena, NullSemanticsMongo)
					if err != nil {
						return Value{}, err
					}
					if matched {
						return BoolValue(true), nil
					}
				}
				continue
			}
			for _, elem := range vals {
				idx, elemDoc := bsoncore.AppendDocumentStart(elemDocBuf[:0])
				elemDoc = bsoncore.AppendValueElement(elemDoc, "$elem", elem)
				elemDoc, _ = bsoncore.AppendDocumentEnd(elemDoc, idx)
				elemDocBuf = elemDoc
				elemMeta = RowMeta{
					Document:  elemDoc,
					DocFormat: collections.DocumentFormatBSON,
				}
				if ce.mongoElemNeedsTuple {
					qv, err := bsonCoreValueToQueryValueOpts(elem, arena, true)
					if err != nil {
						matched, handled, evalErr := evalScalarElemPredOnUnsupportedBSON(elemPred, elem, elemMeta, arena)
						if evalErr != nil {
							return Value{}, evalErr
						}
						if !handled {
							return Value{}, err
						}
						if matched {
							return BoolValue(true), nil
						}
						continue
					}
					elemTuple[0] = qv
				}
				matched, err := elemPred.EvalBool(elemTuple[:], elemMeta, arena, NullSemanticsMongo)
				if err != nil {
					return Value{}, err
				}
				if matched {
					return BoolValue(true), nil
				}
			}
		}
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
		if idx, ok := mongoDottedArrayIndex(segs[0]); ok {
			elem, err := arr.IndexErr(uint(idx))
			if err != nil {
				return false, false
			}
			if len(segs) == 1 {
				return elem.Type < 32 && (mask&(1<<uint(elem.Type))) != 0, true
			}
			return rawBSONValueDescentMatchesTypeMask(elem, segs[1:], mask)
		}
		anyFound := false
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
			}
		}
		return false, anyFound
	default:
		return false, false
	}
}

func mongoTypeGuaranteedRawBSON(e *Expr, params []Value) bool {
	if e == nil || e.Kind != ExprFunc || len(e.Args) != 2 {
		return false
	}
	if fid, ok := lookupFuncID(e.FuncName); !ok || fid != fnMongoType {
		return false
	}
	typeVal, ok := resolveLiteralOrParam(e.Args[1], params)
	if !ok {
		return false
	}
	mask, err := parseMongoTypeMaskValue(typeVal)
	if err != nil {
		return false
	}
	return (mask & mongoTypeMaskRawBSONExact) != 0
}

func mongoModUsesRawBSON(e *Expr) bool {
	if e == nil || e.Kind != ExprFunc || len(e.Args) < 3 || len(e.Args) > 4 {
		return false
	}
	if fid, ok := lookupFuncID(e.FuncName); !ok || fid != fnMongoMod {
		return false
	}
	if e.Args[0] == nil {
		return false
	}
	if e.Args[0].Kind == ExprFieldRef && isMongoRawTargetField(e.Args[0].Path) {
		return true
	}
	if e.Args[0].Kind == ExprFunc && strings.EqualFold(strings.TrimSpace(e.Args[0].FuncName), "MONGO_PATH") && len(e.Args[0].Args) == 2 {
		if e.Args[0].Args[0] != nil && e.Args[0].Args[0].Kind == ExprFieldRef && e.Args[0].Args[0].Path == "_doc" {
			return true
		}
	}
	return false
}

func mongoAllUsesRawBSON(e *Expr) bool {
	if e == nil || e.Kind != ExprFunc || len(e.Args) != 2 {
		return false
	}
	if fid, ok := lookupFuncID(e.FuncName); !ok || fid != fnMongoAll {
		return false
	}
	if e.Args[0] == nil {
		return false
	}
	if e.Args[0].Kind == ExprFieldRef && isMongoRawTargetField(e.Args[0].Path) {
		return true
	}
	if e.Args[0].Kind == ExprFunc && strings.EqualFold(strings.TrimSpace(e.Args[0].FuncName), "MONGO_PATH") && len(e.Args[0].Args) == 2 {
		if e.Args[0].Args[0] != nil && e.Args[0].Args[0].Kind == ExprFieldRef && e.Args[0].Args[0].Path == "_doc" {
			return true
		}
	}
	return false
}

func mongoRegexUsesRawBSON(e *Expr) bool {
	if e == nil || e.Kind != ExprRegex || !e.MatchArrayElem || e.Child == nil {
		return false
	}
	if e.Child.Kind == ExprFieldRef && isMongoRawTargetField(e.Child.Path) {
		return true
	}
	if e.Child.Kind == ExprFunc && strings.EqualFold(strings.TrimSpace(e.Child.FuncName), "MONGO_PATH") && len(e.Child.Args) == 2 {
		if e.Child.Args[0] != nil && e.Child.Args[0].Kind == ExprFieldRef && e.Child.Args[0].Path == "_doc" {
			return true
		}
	}
	return false
}

func mongoElemMatchUsesRawBSON(e *Expr, params []Value) bool {
	if e == nil || e.Kind != ExprFunc || (len(e.Args) != 2 && len(e.Args) != 3) {
		return false
	}
	if !isMongoElemMatchFuncName(e.FuncName) {
		return false
	}
	if len(e.Args) == 3 {
		modeVal, ok := resolveLiteralOrParam(e.Args[2], params)
		if !ok || modeVal.Kind != KindBool {
			return false
		}
	}
	return e.Args[0] != nil && e.Args[0].Kind == ExprFieldRef && isMongoRawTargetField(e.Args[0].Path)
}

func compiledExprUsesSlot0(ce *CompiledExpr) bool {
	if ce == nil {
		return false
	}
	switch ce.kind {
	case ExprFieldRef:
		return ce.slotIdx == 0
	case ExprBinary:
		return compiledExprUsesSlot0(ce.left) || compiledExprUsesSlot0(ce.right)
	case ExprUnary, ExprInList, ExprLike:
		return compiledExprUsesSlot0(ce.child)
	case ExprRegex:
		if ce.matchArrayElem && len(ce.mongoRawSegs) > 0 {
			return false
		}
		return compiledExprUsesSlot0(ce.child)
	case ExprFunc:
		switch ce.fn {
		case fnMongoMod:
			if len(ce.mongoRawSegs) > 0 {
				if !ce.hasConstMod {
					for _, a := range ce.args[1:] {
						if compiledExprUsesSlot0(a) {
							return true
						}
					}
				}
				return false
			}
		case fnMongoType, fnMongoAll:
			if len(ce.mongoRawSegs) > 0 {
				if len(ce.args) > 1 && compiledExprUsesSlot0(ce.args[1]) {
					return true
				}
				return false
			}
		case fnMongoElemMatch:
			if len(ce.mongoRawSegs) > 0 {
				return false
			}
			if len(ce.args) > 0 {
				return compiledExprUsesSlot0(ce.args[0])
			}
			return false
		}
		for _, a := range ce.args {
			if compiledExprUsesSlot0(a) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func mongoDottedArrayIndex(part string) (int, bool) {
	if part == "" || (len(part) > 1 && part[0] == '0') {
		return 0, false
	}
	for i := 0; i < len(part); i++ {
		if part[i] < '0' || part[i] > '9' {
			return 0, false
		}
	}
	idx, err := strconv.Atoi(part)
	if err != nil {
		return 0, false
	}
	return idx, true
}

func isMongoRawTargetField(path string) bool {
	return path != "" && !strings.Contains(path, ".") && path != "_doc" && path != "_score"
}

func extractMongoRawTarget(astArg *Expr, compiledArg *CompiledExpr) ([]string, bool) {
	if astArg == nil {
		return nil, false
	}
	if astArg.Kind == ExprFieldRef {
		if isMongoRawTargetField(astArg.Path) {
			return []string{astArg.Path}, false
		}
		if strings.HasPrefix(astArg.Path, "$elem.") {
			rest := strings.TrimPrefix(astArg.Path, "$elem.")
			if rest != "" {
				return strings.Split(rest, "."), true
			}
		}
	}
	if astArg.Kind == ExprFunc && strings.EqualFold(strings.TrimSpace(astArg.FuncName), "MONGO_PATH") && len(astArg.Args) == 2 {
		if astArg.Args[0] != nil && astArg.Args[0].Kind == ExprFieldRef &&
			(astArg.Args[0].Path == "_doc" || astArg.Args[0].Path == "$elem") &&
			compiledArg != nil && len(compiledArg.jsonPath) > 0 {
			return compiledArg.jsonPath, true
		}
	}
	return nil, false
}

func isElemRawTarget(arg *Expr) bool {
	if arg == nil {
		return false
	}
	if arg.Kind == ExprFieldRef && strings.HasPrefix(arg.Path, "$elem.") && len(arg.Path) > len("$elem.") {
		return true
	}
	if arg.Kind == ExprFunc && strings.EqualFold(strings.TrimSpace(arg.FuncName), "MONGO_PATH") && len(arg.Args) == 2 {
		if arg.Args[0] != nil && arg.Args[0].Kind == ExprFieldRef && arg.Args[0].Path == "$elem" &&
			arg.Args[1] != nil && arg.Args[1].Kind == ExprLiteral && arg.Args[1].Lit.Kind == KindString {
			p := strings.TrimPrefix(arg.Args[1].Lit.AsString(), "$.")
			p = strings.TrimPrefix(p, "$")
			return p != ""
		}
	}
	return false
}

type elemMatchKeyNode struct {
	all      bool
	children map[string]*elemMatchKeyNode
}

func (n *elemMatchKeyNode) addPath(path string) {
	if n.all {
		return
	}
	if path == "" {
		n.all = true
		n.children = nil
		return
	}
	parts := strings.Split(path, ".")
	cur := n
	for _, part := range parts {
		if cur.all {
			return
		}
		if part == "" {
			cur.all = true
			cur.children = nil
			return
		}
		if cur.children == nil {
			cur.children = make(map[string]*elemMatchKeyNode, 4)
		}
		child, ok := cur.children[part]
		if !ok {
			child = &elemMatchKeyNode{}
			cur.children[part] = child
		}
		cur = child
	}
	cur.all = true
	cur.children = nil
}

func collectElemMatchReferencedPaths(e *Expr) (*elemMatchKeyNode, bool) {
	root := &elemMatchKeyNode{}
	var walk func(n *Expr)
	walk = func(n *Expr) {
		if n == nil || root.all {
			return
		}
		switch n.Kind {
		case ExprFieldRef:
			if n.Path == "$elem" {
				root.all = true
				return
			}
			if strings.HasPrefix(n.Path, "$elem.") {
				rest := strings.TrimPrefix(n.Path, "$elem.")
				root.addPath(rest)
			}
		case ExprBinary:
			walk(n.Left)
			walk(n.Right)
		case ExprUnary, ExprInList, ExprLike:
			walk(n.Child)
		case ExprRegex:
			if n.MatchArrayElem && isElemRawTarget(n.Child) {
				return
			}
			walk(n.Child)
		case ExprFunc:
			if strings.EqualFold(strings.TrimSpace(n.FuncName), "MONGO_PATH") && len(n.Args) == 2 {
				if n.Args[0] != nil && n.Args[0].Kind == ExprFieldRef && n.Args[0].Path == "$elem" {
					if n.Args[1] != nil && n.Args[1].Kind == ExprLiteral && n.Args[1].Lit.Kind == KindString {
						p := strings.TrimPrefix(n.Args[1].Lit.AsString(), "$.")
						p = strings.TrimPrefix(p, "$")
						if p != "" {
							root.addPath(p)
							return
						}
					}
					root.all = true
					return
				}
			}
			if fid, ok := lookupFuncID(n.FuncName); ok {
				switch fid {
				case fnMongoMod, fnMongoType, fnMongoAll:
					if len(n.Args) >= 2 && isElemRawTarget(n.Args[0]) {
						for _, a := range n.Args[1:] {
							walk(a)
						}
						return
					}
				case fnMongoElemMatch:
					if len(n.Args) > 0 && !isElemRawTarget(n.Args[0]) {
						walk(n.Args[0])
					}
					return
				}
			}
			for _, a := range n.Args {
				walk(a)
			}
		}
	}
	walk(e)
	if root.all {
		return nil, true
	}
	return root, false
}

func (ce *CompiledExpr) stripShadowedMongoRawBindings(activeVirtual map[string]struct{}, allShadowed bool) {
	if ce == nil {
		return
	}
	if len(ce.mongoRawSegs) > 0 {
		if allShadowed {
			ce.mongoRawSegs = nil
		} else if len(activeVirtual) > 0 {
			if ce.mongoRawFromDoc {
				if _, shadowed := activeVirtual["_doc"]; shadowed {
					ce.mongoRawSegs = nil
				}
			} else if _, shadowed := activeVirtual[ce.mongoRawSegs[0]]; shadowed {
				ce.mongoRawSegs = nil
			}
		}
	}
	ce.left.stripShadowedMongoRawBindings(activeVirtual, allShadowed)
	ce.right.stripShadowedMongoRawBindings(activeVirtual, allShadowed)
	ce.child.stripShadowedMongoRawBindings(activeVirtual, allShadowed)
	if ce.kind == ExprFunc && ce.fn == fnMongoElemMatch {
		if len(ce.args) > 0 {
			ce.args[0].stripShadowedMongoRawBindings(activeVirtual, allShadowed)
		}
		return
	}
	for _, a := range ce.args {
		a.stripShadowedMongoRawBindings(activeVirtual, allShadowed)
	}
}

func rawBSONScalarMatchesMod(rv bsoncore.Value, divisor, remainder int64) bool {
	switch rv.Type {
	case bsoncore.TypeInt32:
		v, ok := rv.Int32OK()
		return ok && int64MongoModMatches(int64(v), divisor, remainder)
	case bsoncore.TypeInt64:
		v, ok := rv.Int64OK()
		return ok && int64MongoModMatches(v, divisor, remainder)
	case bsoncore.TypeDouble:
		f, ok := rv.DoubleOK()
		if !ok {
			return false
		}
		iv, ok := truncateValueToInt64(Float64Value(f))
		return ok && int64MongoModMatches(iv, divisor, remainder)
	case bsoncore.TypeDecimal128:
		h, l, ok := rv.Decimal128OK()
		if !ok {
			return false
		}
		d := bson.NewDecimal128(h, l)
		if d.IsNaN() || d.IsInf() != 0 {
			return false
		}
		r, rok := new(big.Rat).SetString(d.String())
		if !rok {
			return false
		}
		quot := new(big.Int).Quo(r.Num(), r.Denom())
		if !quot.IsInt64() {
			return false
		}
		return int64MongoModMatches(quot.Int64(), divisor, remainder)
	default:
		return false
	}
}

func rawBSONValueMatchesMod(rv bsoncore.Value, divisor, remainder int64, scalarOnly bool) bool {
	if rv.Type == bsoncore.TypeArray {
		if scalarOnly {
			return false
		}
		arr, ok := rv.ArrayOK()
		if !ok {
			return false
		}
		vals, err := arr.Values()
		if err != nil {
			return false
		}
		for _, elem := range vals {
			if rawBSONScalarMatchesMod(elem, divisor, remainder) {
				return true
			}
		}
		return false
	}
	return rawBSONScalarMatchesMod(rv, divisor, remainder)
}

func rawBSONSegmentsMatchMod(doc bsoncore.Document, segs []string, divisor, remainder int64, scalarOnly bool) bool {
	if len(segs) == 0 {
		return false
	}
	rv, err := doc.LookupErr(segs[0])
	if err != nil {
		return false
	}
	if len(segs) == 1 {
		return rawBSONValueMatchesMod(rv, divisor, remainder, scalarOnly)
	}
	return rawBSONValueDescentMatchesMod(rv, segs[1:], divisor, remainder, scalarOnly)
}

func rawBSONValueDescentMatchesMod(rv bsoncore.Value, segs []string, divisor, remainder int64, scalarOnly bool) bool {
	switch rv.Type {
	case bsoncore.TypeEmbeddedDocument:
		return rawBSONSegmentsMatchMod(bsoncore.Document(rv.Data), segs, divisor, remainder, scalarOnly)
	case bsoncore.TypeArray:
		arr := bsoncore.Array(rv.Data)
		if idx, ok := mongoDottedArrayIndex(segs[0]); ok {
			elem, err := arr.IndexErr(uint(idx))
			if err != nil {
				return false
			}
			if len(segs) == 1 {
				return rawBSONScalarMatchesMod(elem, divisor, remainder)
			}
			return rawBSONValueDescentMatchesMod(elem, segs[1:], divisor, remainder, scalarOnly)
		}
		vals, err := arr.Values()
		if err != nil {
			return false
		}
		for _, elem := range vals {
			if elem.Type == bsoncore.TypeEmbeddedDocument {
				if rawBSONSegmentsMatchMod(bsoncore.Document(elem.Data), segs, divisor, remainder, scalarOnly) {
					return true
				}
			}
		}
		return false
	default:
		return false
	}
}

func collectRawBSONArrayLeavesBySegs(doc bsoncore.Document, segs []string, out *[]bsoncore.Array) {
	if len(segs) == 0 {
		return
	}
	rv, err := doc.LookupErr(segs[0])
	if err != nil {
		return
	}
	if len(segs) == 1 {
		if rv.Type == bsoncore.TypeArray {
			if arr, ok := rv.ArrayOK(); ok {
				*out = append(*out, arr)
			}
		}
		return
	}
	collectRawBSONValueArrayLeaves(rv, segs[1:], out)
}

func collectRawBSONValueArrayLeaves(rv bsoncore.Value, segs []string, out *[]bsoncore.Array) {
	switch rv.Type {
	case bsoncore.TypeEmbeddedDocument:
		collectRawBSONArrayLeavesBySegs(bsoncore.Document(rv.Data), segs, out)
	case bsoncore.TypeArray:
		arr := bsoncore.Array(rv.Data)
		if idx, ok := mongoDottedArrayIndex(segs[0]); ok {
			elem, err := arr.IndexErr(uint(idx))
			if err != nil {
				return
			}
			if len(segs) == 1 {
				if elem.Type == bsoncore.TypeArray {
					if leafArr, ok := elem.ArrayOK(); ok {
						*out = append(*out, leafArr)
					}
				}
				return
			}
			collectRawBSONValueArrayLeaves(elem, segs[1:], out)
			return
		}
		vals, err := arr.Values()
		if err != nil {
			return
		}
		for _, elem := range vals {
			if elem.Type == bsoncore.TypeEmbeddedDocument {
				collectRawBSONArrayLeavesBySegs(bsoncore.Document(elem.Data), segs, out)
			}
		}
	}
}

func nonPositionalElemMatchKeyNode(tree *elemMatchKeyNode) *elemMatchKeyNode {
	if tree == nil || tree.all || len(tree.children) == 0 {
		return nil
	}
	var docNode *elemMatchKeyNode
	for k, v := range tree.children {
		if _, isPos := mongoDottedArrayIndex(k); isPos {
			continue
		}
		if docNode == nil {
			docNode = &elemMatchKeyNode{children: make(map[string]*elemMatchKeyNode, len(tree.children))}
		}
		docNode.children[k] = v
	}
	return docNode
}

func mergeElemMatchKeyNodes(a, b *elemMatchKeyNode) *elemMatchKeyNode {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	if a.all || b.all {
		return &elemMatchKeyNode{all: true}
	}
	if len(a.children) == 0 {
		return b
	}
	if len(b.children) == 0 {
		return a
	}
	merged := &elemMatchKeyNode{
		children: make(map[string]*elemMatchKeyNode, len(a.children)+len(b.children)),
	}
	for k, v := range a.children {
		merged.children[k] = v
	}
	for k, v := range b.children {
		if existing, ok := merged.children[k]; ok {
			merged.children[k] = mergeElemMatchKeyNodes(existing, v)
		} else {
			merged.children[k] = v
		}
	}
	return merged
}

func bsonCoreDocToQueryObjectProjected(doc bsoncore.Document, tree *elemMatchKeyNode, arena *ByteArena) (Value, error) {
	elems, err := doc.Elements()
	if err != nil {
		return NullValue(), err
	}
	kv := make([]Value, 0, len(elems)*2)
	for _, el := range elems {
		k := el.Key()
		var child *elemMatchKeyNode
		if tree != nil && !tree.all {
			var ok bool
			child, ok = tree.children[k]
			if !ok {
				continue
			}
		}
		var qv Value
		if child == nil || child.all {
			qv, err = bsonCoreValueToQueryValueOpts(el.Value(), arena, true)
		} else {
			qv, err = bsonCoreValueToQueryValueProjected(el.Value(), child, arena)
		}
		if err != nil {
			return Value{}, err
		}
		kv = append(kv, StringValue(k), qv)
	}
	return ObjectValue(kv), nil
}

func bsonCoreValueToQueryValueProjected(rv bsoncore.Value, tree *elemMatchKeyNode, arena *ByteArena) (Value, error) {
	if tree == nil || tree.all {
		return bsonCoreValueToQueryValueOpts(rv, arena, true)
	}
	switch rv.Type {
	case bsoncore.TypeEmbeddedDocument:
		return bsonCoreDocToQueryObjectProjected(bsoncore.Document(rv.Data), tree, arena)
	case bsoncore.TypeArray:
		arr, ok := rv.ArrayOK()
		if !ok {
			return ArrayValue(nil), nil
		}
		vals, err := arr.Values()
		if err != nil {
			return Value{}, err
		}
		docNode := nonPositionalElemMatchKeyNode(tree)
		out := make([]Value, len(vals))
		for i, elem := range vals {
			idxKey := strconv.Itoa(i)
			if idxChild, ok := tree.children[idxKey]; ok {
				node := idxChild
				if elem.Type == bsoncore.TypeEmbeddedDocument && docNode != nil {
					node = mergeElemMatchKeyNodes(idxChild, docNode)
				}
				qv, err := bsonCoreValueToQueryValueProjected(elem, node, arena)
				if err != nil {
					return Value{}, err
				}
				out[i] = qv
				continue
			}
			if elem.Type == bsoncore.TypeEmbeddedDocument {
				if docNode == nil {
					out[i] = ObjectValue(nil)
					continue
				}
				qv, err := bsonCoreDocToQueryObjectProjected(bsoncore.Document(elem.Data), docNode, arena)
				if err != nil {
					return Value{}, err
				}
				out[i] = qv
				continue
			}
			// Non-document array element when only deeper field paths or other positional
			// indices are referenced: keep a non-object placeholder without failing on
			// unreferenced unsupported BSON types.
			out[i] = MissingValue()
		}
		return ArrayValue(out), nil
	default:
		// Scalar value cannot satisfy nested field paths; avoid failing on unreferenced
		// unsupported BSON scalars (e.g. regex) when descending deeper paths.
		qv, err := bsonCoreValueToQueryValueOpts(rv, arena, true)
		if err != nil {
			return NullValue(), nil
		}
		return qv, nil
	}
}

func unsupportedBSONTypeSharesBracket(bt bsoncore.Type, lit Value) bool {
	switch bt {
	case bsoncore.TypeDecimal128:
		return lit.Kind == KindInt64 || lit.Kind == KindUint64 || lit.Kind == KindFloat64
	case bsoncore.TypeArray:
		return lit.Kind == KindArray
	case bsoncore.TypeEmbeddedDocument:
		return lit.Kind == KindObject
	default:
		return false
	}
}

func rawBSONCompositeContainerValid(rv bsoncore.Value) bool {
	switch rv.Type {
	case bsoncore.TypeArray:
		arr, ok := rv.ArrayOK()
		if !ok {
			return false
		}
		_, err := arr.Values()
		return err == nil
	case bsoncore.TypeEmbeddedDocument:
		sub, ok := rv.DocumentOK()
		if !ok {
			return false
		}
		_, err := sub.Elements()
		return err == nil
	default:
		return false
	}
}

func rawBSONMongoTypeRank(t bsoncore.Type) (uint8, bool) {
	switch t {
	case bsoncore.TypeNull, bsoncore.TypeUndefined:
		return 1, true
	case bsoncore.TypeInt32, bsoncore.TypeInt64, bsoncore.TypeDouble, bsoncore.TypeDecimal128:
		return 2, true
	case bsoncore.TypeString:
		return 3, true
	case bsoncore.TypeEmbeddedDocument:
		return 4, true
	case bsoncore.TypeArray:
		return 5, true
	case bsoncore.TypeBinary:
		return 6, true
	case bsoncore.TypeObjectID:
		return 7, true
	case bsoncore.TypeBoolean:
		return 8, true
	case bsoncore.TypeDateTime:
		return 9, true
	default:
		return 0, false
	}
}

// rawBSONCompareQueryValue compares a raw BSON value against a query.Value
// using MongoDB BSON ordering, supporting Decimal128 inside composite values.
// Returns (cmp, comparable, handled). When handled is false (e.g. unsupported
// non-Decimal128 BSON type or malformed BSON), the caller must fail closed.
func rawBSONCompareQueryValue(rv bsoncore.Value, req Value) (int, bool, bool) {
	ra, ok := rawBSONMongoTypeRank(rv.Type)
	if !ok {
		return 0, false, false
	}
	rb := bsonTypeRankWith(req.Kind, NullSemanticsMongo)
	if ra != rb {
		if ra < rb {
			return -1, true, true
		}
		return 1, true, true
	}
	switch ra {
	case 1:
		return 0, true, true
	case 2:
		switch rv.Type {
		case bsoncore.TypeDecimal128:
			if _, _, ok := rv.Decimal128OK(); !ok {
				return 0, false, false
			}
			cmp, comparable := rawBSONDecimal128CompareQueryNumber(rv, req)
			return cmp, comparable, true
		case bsoncore.TypeInt32:
			v, ok := rv.Int32OK()
			if !ok {
				return 0, false, false
			}
			if req.Kind == KindFloat64 && math.IsNaN(req.F64) {
				return 0, false, true
			}
			return compareNumbers(Int64Value(int64(v)), req), true, true
		case bsoncore.TypeInt64:
			v, ok := rv.Int64OK()
			if !ok {
				return 0, false, false
			}
			if req.Kind == KindFloat64 && math.IsNaN(req.F64) {
				return 0, false, true
			}
			return compareNumbers(Int64Value(v), req), true, true
		case bsoncore.TypeDouble:
			f, ok := rv.DoubleOK()
			if !ok {
				return 0, false, false
			}
			if math.IsNaN(f) || (req.Kind == KindFloat64 && math.IsNaN(req.F64)) {
				return 0, false, true
			}
			return compareNumbers(Float64Value(f), req), true, true
		default:
			return 0, false, false
		}
	case 3:
		s, ok := rv.StringValueOK()
		if !ok {
			return 0, false, false
		}
		return strings.Compare(s, req.AsStringUnsafe()), true, true
	case 4:
		sub, ok := rv.DocumentOK()
		if !ok {
			return 0, false, false
		}
		elems, err := sub.Elements()
		if err != nil {
			return 0, false, false
		}
		n := len(elems)
		if reqPairs := len(req.Elems) / 2; reqPairs < n {
			n = reqPairs
		}
		for i := 0; i < n; i++ {
			ev := elems[i].Value()
			vra, ok := rawBSONMongoTypeRank(ev.Type)
			if !ok {
				return 0, false, false
			}
			vrb := bsonTypeRankWith(req.Elems[2*i+1].Kind, NullSemanticsMongo)
			if vra != vrb {
				if vra < vrb {
					return -1, true, true
				}
				return 1, true, true
			}
			if c := strings.Compare(elems[i].Key(), req.Elems[2*i].AsStringUnsafe()); c != 0 {
				return c, true, true
			}
			c, comparable, handled := rawBSONCompareQueryValue(ev, req.Elems[2*i+1])
			if !handled {
				return 0, false, false
			}
			if !comparable {
				return 0, false, true
			}
			if c != 0 {
				return c, true, true
			}
		}
		if len(elems) < len(req.Elems)/2 {
			return -1, true, true
		}
		if len(elems) > len(req.Elems)/2 {
			return 1, true, true
		}
		return 0, true, true
	case 5:
		arr, ok := rv.ArrayOK()
		if !ok {
			return 0, false, false
		}
		vals, err := arr.Values()
		if err != nil {
			return 0, false, false
		}
		n := len(vals)
		if len(req.Elems) < n {
			n = len(req.Elems)
		}
		for i := 0; i < n; i++ {
			c, comparable, handled := rawBSONCompareQueryValue(vals[i], req.Elems[i])
			if !handled {
				return 0, false, false
			}
			if !comparable {
				return 0, false, true
			}
			if c != 0 {
				return c, true, true
			}
		}
		if len(vals) < len(req.Elems) {
			return -1, true, true
		}
		if len(vals) > len(req.Elems) {
			return 1, true, true
		}
		return 0, true, true
	case 6:
		subtype, b, ok := rv.BinaryOK()
		if !ok {
			return 0, false, false
		}
		if len(b) != len(req.Bytes) {
			if len(b) < len(req.Bytes) {
				return -1, true, true
			}
			return 1, true, true
		}
		if int64(subtype) != req.I64 {
			if int64(subtype) < req.I64 {
				return -1, true, true
			}
			return 1, true, true
		}
		return bytes.Compare(b, req.Bytes), true, true
	case 7:
		oid, ok := rv.ObjectIDOK()
		if !ok {
			return 0, false, false
		}
		return bytes.Compare(oid[:], req.Bytes), true, true
	case 8:
		b, ok := rv.BooleanOK()
		if !ok {
			return 0, false, false
		}
		if b == req.Bool {
			return 0, true, true
		}
		if !b && req.Bool {
			return -1, true, true
		}
		return 1, true, true
	case 9:
		dt, ok := rv.DateTimeOK()
		if !ok {
			return 0, false, false
		}
		if dt < req.I64 {
			return -1, true, true
		}
		if dt > req.I64 {
			return 1, true, true
		}
		return 0, true, true
	default:
		return 0, false, false
	}
}

// evalScalarElemPredOnUnsupportedBSON evaluates a scalar $elemMatch predicate
// against a raw BSON element whose BSON type cannot be decoded to query.Value
// (e.g. regex, timestamp, decimal128). Returns (matched, handled, err).
// When handled is false, the caller fails closed with the original decode error.
func evalScalarElemPredOnUnsupportedBSON(ce *CompiledExpr, elem bsoncore.Value, elemMeta RowMeta, arena *ByteArena) (bool, bool, error) {
	if ce == nil {
		return false, false, nil
	}
	switch ce.kind {
	case ExprLiteral:
		m, err := ce.EvalBool(nil, elemMeta, arena, NullSemanticsMongo)
		return m, true, err
	case ExprUnary:
		switch ce.unOp {
		case OpNot:
			m, ok, err := evalScalarElemPredOnUnsupportedBSON(ce.child, elem, elemMeta, arena)
			if err != nil || !ok {
				return false, false, err
			}
			return !m, true, nil
		case OpExists:
			if ce.child != nil && ce.child.kind == ExprFieldRef && ce.child.slotIdx == 0 && len(ce.child.subPath) == 0 {
				return true, true, nil
			}
		case OpIsNull:
			if ce.child != nil && ce.child.kind == ExprFieldRef && ce.child.slotIdx == 0 && len(ce.child.subPath) == 0 {
				return elem.Type == bsoncore.TypeNull || elem.Type == bsoncore.TypeUndefined, true, nil
			}
		case OpIsNotNull:
			if ce.child != nil && ce.child.kind == ExprFieldRef && ce.child.slotIdx == 0 && len(ce.child.subPath) == 0 {
				return elem.Type != bsoncore.TypeNull && elem.Type != bsoncore.TypeUndefined, true, nil
			}
		}
		return false, false, nil
	case ExprBinary:
		switch ce.binOp {
		case OpAnd:
			lm, lok, lerr := evalScalarElemPredOnUnsupportedBSON(ce.left, elem, elemMeta, arena)
			if lerr != nil {
				return false, false, lerr
			}
			if lok && !lm {
				return false, true, nil
			}
			rm, rok, rerr := evalScalarElemPredOnUnsupportedBSON(ce.right, elem, elemMeta, arena)
			if rerr != nil {
				return false, false, rerr
			}
			if rok && !rm {
				return false, true, nil
			}
			if lok && rok {
				return lm && rm, true, nil
			}
			return false, false, nil
		case OpOr:
			lm, lok, lerr := evalScalarElemPredOnUnsupportedBSON(ce.left, elem, elemMeta, arena)
			if lerr != nil {
				return false, false, lerr
			}
			if lok && lm {
				return true, true, nil
			}
			rm, rok, rerr := evalScalarElemPredOnUnsupportedBSON(ce.right, elem, elemMeta, arena)
			if rerr != nil {
				return false, false, rerr
			}
			if rok && rm {
				return true, true, nil
			}
			if lok && rok {
				return lm || rm, true, nil
			}
			return false, false, nil
		case OpEq, OpNeq, OpLt, OpLte, OpGt, OpGte:
			var lit Value
			op := ce.binOp
			if ce.left != nil && ce.left.kind == ExprFieldRef && ce.left.slotIdx == 0 && ce.right != nil && ce.right.kind == ExprLiteral {
				lit = ce.right.lit
			} else if ce.right != nil && ce.right.kind == ExprFieldRef && ce.right.slotIdx == 0 && ce.left != nil && ce.left.kind == ExprLiteral {
				lit = ce.left.lit
				op = flipComparisonOp(op)
			} else if arg, litVal, cmpOp, ok := extractArrayLengthCompareLit(ce); ok && arg.kind == ExprFieldRef && arg.slotIdx == 0 && len(arg.subPath) == 0 {
				m, handled := evalRawBSONArrayLengthCompareLit(elem, true, cmpOp, litVal)
				return m, handled, nil
			} else {
				return false, false, nil
			}
			if elem.Type == bsoncore.TypeDecimal128 && (lit.Kind == KindInt64 || lit.Kind == KindUint64 || lit.Kind == KindFloat64) {
				if _, _, ok := elem.Decimal128OK(); !ok {
					return false, false, nil
				}
				cmp, comparable := rawBSONDecimal128CompareQueryNumber(elem, lit)
				switch op {
				case OpEq:
					return comparable && cmp == 0, true, nil
				case OpNeq:
					return !comparable || cmp != 0, true, nil
				case OpLt:
					return comparable && cmp < 0, true, nil
				case OpLte:
					return comparable && cmp <= 0, true, nil
				case OpGt:
					return comparable && cmp > 0, true, nil
				case OpGte:
					return comparable && cmp >= 0, true, nil
				}
			}
			if elem.Type == bsoncore.TypeArray || elem.Type == bsoncore.TypeEmbeddedDocument {
				if !rawBSONCompositeContainerValid(elem) {
					return false, false, nil
				}
				switch op {
				case OpEq:
					return rawBSONValueEqualsQueryValue(elem, lit), true, nil
				case OpNeq:
					return !rawBSONValueEqualsQueryValue(elem, lit), true, nil
				case OpLt, OpLte, OpGt, OpGte:
					if (elem.Type == bsoncore.TypeArray && lit.Kind == KindArray) ||
						(elem.Type == bsoncore.TypeEmbeddedDocument && lit.Kind == KindObject) {
						cmp, comparable, handled := rawBSONCompareQueryValue(elem, lit)
						if !handled {
							return false, false, nil
						}
						switch op {
						case OpLt:
							return comparable && cmp < 0, true, nil
						case OpLte:
							return comparable && cmp <= 0, true, nil
						case OpGt:
							return comparable && cmp > 0, true, nil
						case OpGte:
							return comparable && cmp >= 0, true, nil
						}
					}
				}
			}
			if unsupportedBSONTypeSharesBracket(elem.Type, lit) {
				return false, false, nil
			}
			switch op {
			case OpEq:
				return false, true, nil
			case OpNeq:
				return true, true, nil
			default:
				if ce.mongoTypeBracket {
					return false, true, nil
				}
				return false, false, nil
			}
		}
	case ExprInList:
		if ce.child != nil && ce.child.kind == ExprFieldRef && ce.child.slotIdx == 0 {
			if elem.Type == bsoncore.TypeDecimal128 {
				if _, _, ok := elem.Decimal128OK(); !ok {
					return false, false, nil
				}
				matched := false
				for _, item := range ce.inList {
					if item.Kind == KindInt64 || item.Kind == KindUint64 || item.Kind == KindFloat64 {
						if rawBSONDecimal128EqualsQueryNumber(elem, item) {
							matched = true
							break
						}
					}
				}
				if ce.negated {
					return !matched, true, nil
				}
				return matched, true, nil
			}
			if elem.Type == bsoncore.TypeArray || elem.Type == bsoncore.TypeEmbeddedDocument {
				if !rawBSONCompositeContainerValid(elem) {
					return false, false, nil
				}
				matched := false
				for _, item := range ce.inList {
					if rawBSONValueEqualsQueryValue(elem, item) {
						matched = true
						break
					}
				}
				if ce.negated {
					return !matched, true, nil
				}
				return matched, true, nil
			}
			for _, item := range ce.inList {
				if unsupportedBSONTypeSharesBracket(elem.Type, item) {
					return false, false, nil
				}
			}
			return ce.negated, true, nil
		}
	case ExprRegex:
		if ce.matchArrayElem && len(ce.mongoRawSegs) > 0 {
			m, err := ce.EvalBool(nil, elemMeta, arena, NullSemanticsMongo)
			return m, true, err
		}
		if ce.child != nil && ce.child.kind == ExprFieldRef && ce.child.slotIdx == 0 {
			matched := false
			if elem.Type == bsoncore.TypeRegex && ce.re != nil {
				matched = rawBSONValueMatchesRegex(elem, ce.re, ce.regexPattern, ce.caseInsensitive)
			}
			if ce.negated {
				matched = !matched
			}
			return matched, true, nil
		}
	case ExprFunc:
		switch ce.fn {
		case fnMongoType, fnMongoMod, fnMongoAll, fnMongoElemMatch:
			if len(ce.mongoRawSegs) > 0 {
				m, err := ce.EvalBool(nil, elemMeta, arena, NullSemanticsMongo)
				return m, true, err
			}
		}
	}
	return false, false, nil
}

func extractDocElemFieldSegs(ce *CompiledExpr) ([]string, bool) {
	if ce == nil {
		return nil, false
	}
	if ce.kind == ExprFieldRef && ce.slotIdx == 0 && len(ce.subPath) > 0 {
		return ce.subPath, true
	}
	if ce.kind == ExprFunc && ce.fn == fnMongoPath && len(ce.args) == 2 &&
		ce.args[0] != nil && ce.args[0].kind == ExprFieldRef && ce.args[0].slotIdx == 0 &&
		len(ce.args[0].subPath) == 0 && len(ce.jsonPath) > 0 {
		return ce.jsonPath, true
	}
	return nil, false
}

func extractArrayLengthCompareLit(ce *CompiledExpr) (arg *CompiledExpr, lit Value, op BinaryOp, ok bool) {
	if ce == nil || ce.kind != ExprBinary {
		return nil, Value{}, 0, false
	}
	if ce.left != nil && ce.left.kind == ExprFunc && ce.left.fn == fnArrayLength && len(ce.left.args) == 1 && ce.left.args[0] != nil &&
		ce.right != nil && ce.right.kind == ExprLiteral {
		return ce.left.args[0], ce.right.lit, ce.binOp, true
	}
	if ce.right != nil && ce.right.kind == ExprFunc && ce.right.fn == fnArrayLength && len(ce.right.args) == 1 && ce.right.args[0] != nil &&
		ce.left != nil && ce.left.kind == ExprLiteral {
		return ce.right.args[0], ce.left.lit, flipComparisonOp(ce.binOp), true
	}
	return nil, Value{}, 0, false
}

func evalRawBSONArrayLengthCompareLit(rv bsoncore.Value, exists bool, op BinaryOp, lit Value) (bool, bool) {
	lhs := NullValue()
	if exists && rv.Type == bsoncore.TypeArray {
		arr, ok := rv.ArrayOK()
		if !ok {
			return false, false
		}
		vals, err := arr.Values()
		if err != nil {
			return false, false
		}
		lhs = Int64Value(int64(len(vals)))
	}
	cmp, ok := CompareValues(lhs, lit, NullSemanticsMongo)
	if !ok {
		return false, true
	}
	switch op {
	case OpEq:
		return cmp == 0, true
	case OpNeq:
		return cmp != 0, true
	case OpLt:
		return cmp < 0, true
	case OpLte:
		return cmp <= 0, true
	case OpGt:
		return cmp > 0, true
	case OpGte:
		return cmp >= 0, true
	default:
		return false, false
	}
}

func resolveRawBSONBySegs(doc bsoncore.Document, segs []string) []bsoncore.Value {
	vals, _ := resolveRawBSONBySegsWithMissing(doc, segs)
	return vals
}

func resolveRawBSONBySegsWithMissing(doc bsoncore.Document, segs []string) ([]bsoncore.Value, bool) {
	if len(segs) == 0 {
		return nil, false
	}
	if len(segs) == 1 {
		rv, err := doc.LookupErr(segs[0])
		if err != nil {
			return nil, true
		}
		return []bsoncore.Value{rv}, false
	}
	return collectRawBSONValuesBySegsWithMissing(doc, segs, nil)
}

func evalRawBSONValueCompareLit(rv bsoncore.Value, op BinaryOp, lit Value, typeBracket bool) (bool, bool) {
	switch op {
	case OpEq:
		switch rv.Type {
		case bsoncore.TypeDecimal128:
			if _, _, ok := rv.Decimal128OK(); !ok {
				return false, false
			}
			return rawBSONValueEqualsQueryValue(rv, lit), true
		case bsoncore.TypeArray, bsoncore.TypeEmbeddedDocument:
			if !rawBSONCompositeContainerValid(rv) {
				return false, false
			}
			return rawBSONValueEqualsQueryValue(rv, lit), true
		case bsoncore.TypeNull, bsoncore.TypeUndefined, bsoncore.TypeBoolean,
			bsoncore.TypeInt32, bsoncore.TypeInt64, bsoncore.TypeDouble,
			bsoncore.TypeString, bsoncore.TypeBinary, bsoncore.TypeDateTime, bsoncore.TypeObjectID:
			return rawBSONValueEqualsQueryValue(rv, lit), true
		default:
			if unsupportedBSONTypeSharesBracket(rv.Type, lit) {
				return false, false
			}
			return false, true
		}
	case OpLt, OpLte, OpGt, OpGte:
		if typeBracket {
			if (rv.Type == bsoncore.TypeNull || rv.Type == bsoncore.TypeUndefined) && lit.Kind == KindNull {
				return op == OpLte || op == OpGte, true
			}
			if rv.Type == bsoncore.TypeNull || rv.Type == bsoncore.TypeUndefined || lit.IsNullOrMissing() {
				return false, true
			}
			ra, ok := rawBSONMongoTypeRank(rv.Type)
			if !ok {
				if unsupportedBSONTypeSharesBracket(rv.Type, lit) {
					return false, false
				}
				return false, true
			}
			if ra != bsonTypeRankWith(lit.Kind, NullSemanticsMongo) {
				return false, true
			}
		}
		cmp, comparable, handled := rawBSONCompareQueryValue(rv, lit)
		if !handled {
			if typeBracket && !unsupportedBSONTypeSharesBracket(rv.Type, lit) {
				return false, true
			}
			return false, false
		}
		if !comparable {
			return false, true
		}
		switch op {
		case OpLt:
			return cmp < 0, true
		case OpLte:
			return cmp <= 0, true
		case OpGt:
			return cmp > 0, true
		case OpGte:
			return cmp >= 0, true
		}
	}
	return false, false
}

// evalDocElemPredOnRawBSON evaluates a document-mode $elemMatch predicate
// directly against a raw BSON embedded document when projecting/decoding its
// fields fails on an unsupported BSON type (such as Decimal128).
// Returns (matched, handled, err). When handled is false, the caller fails
// closed with the original decode error.
func evalDocElemPredOnRawBSON(ce *CompiledExpr, doc bsoncore.Document, elemMeta RowMeta, arena *ByteArena) (bool, bool, error) {
	if ce == nil {
		return false, false, nil
	}
	switch ce.kind {
	case ExprLiteral:
		m, err := ce.EvalBool(nil, elemMeta, arena, NullSemanticsMongo)
		return m, true, err
	case ExprUnary:
		switch ce.unOp {
		case OpNot:
			m, ok, err := evalDocElemPredOnRawBSON(ce.child, doc, elemMeta, arena)
			if err != nil || !ok {
				return false, false, err
			}
			return !m, true, nil
		case OpExists:
			if segs, ok := extractDocElemFieldSegs(ce.child); ok {
				return len(resolveRawBSONBySegs(doc, segs)) > 0, true, nil
			}
		}
		return false, false, nil
	case ExprBinary:
		switch ce.binOp {
		case OpAnd:
			lm, lok, lerr := evalDocElemPredOnRawBSON(ce.left, doc, elemMeta, arena)
			if lerr != nil {
				return false, false, lerr
			}
			if lok && !lm {
				return false, true, nil
			}
			rm, rok, rerr := evalDocElemPredOnRawBSON(ce.right, doc, elemMeta, arena)
			if rerr != nil {
				return false, false, rerr
			}
			if rok && !rm {
				return false, true, nil
			}
			if lok && rok {
				return lm && rm, true, nil
			}
			return false, false, nil
		case OpOr:
			lm, lok, lerr := evalDocElemPredOnRawBSON(ce.left, doc, elemMeta, arena)
			if lerr != nil {
				return false, false, lerr
			}
			if lok && lm {
				return true, true, nil
			}
			rm, rok, rerr := evalDocElemPredOnRawBSON(ce.right, doc, elemMeta, arena)
			if rerr != nil {
				return false, false, rerr
			}
			if rok && rm {
				return true, true, nil
			}
			if lok && rok {
				return lm || rm, true, nil
			}
			return false, false, nil
		case OpEq, OpNeq, OpLt, OpLte, OpGt, OpGte:
			var segs []string
			var lit Value
			op := ce.binOp
			if s, ok := extractDocElemFieldSegs(ce.left); ok && ce.right != nil && ce.right.kind == ExprLiteral {
				segs = s
				lit = ce.right.lit
			} else if s, ok := extractDocElemFieldSegs(ce.right); ok && ce.left != nil && ce.left.kind == ExprLiteral {
				segs = s
				lit = ce.left.lit
				op = flipComparisonOp(op)
			} else if arg, litVal, cmpOp, ok := extractArrayLengthCompareLit(ce); ok {
				fieldSegs, ok := extractDocElemFieldSegs(arg)
				if !ok || len(fieldSegs) != 1 {
					return false, false, nil
				}
				rv, err := doc.LookupErr(fieldSegs[0])
				m, handled := evalRawBSONArrayLengthCompareLit(rv, err == nil, cmpOp, litVal)
				return m, handled, nil
			} else {
				return false, false, nil
			}
			resolved, hasMissing := resolveRawBSONBySegsWithMissing(doc, segs)
			if len(resolved) == 0 {
				if !hasMissing {
					switch op {
					case OpEq:
						return false, true, nil
					case OpNeq:
						return true, true, nil
					default:
						return false, true, nil
					}
				}
				switch op {
				case OpEq:
					return lit.Kind == KindNull, true, nil
				case OpNeq:
					return lit.Kind != KindNull, true, nil
				default:
					if ce.matchArrayElem || ce.mongoTypeBracket {
						return false, true, nil
					}
					cmp, ok := CompareValues(MissingValue(), lit, NullSemanticsMongo)
					if !ok {
						return false, true, nil
					}
					switch op {
					case OpLt:
						return cmp < 0, true, nil
					case OpLte:
						return cmp <= 0, true, nil
					case OpGt:
						return cmp > 0, true, nil
					case OpGte:
						return cmp >= 0, true, nil
					}
				}
			}
			isRange := op == OpLt || op == OpLte || op == OpGt || op == OpGte
			typeBracket := ce.matchArrayElem || ce.mongoTypeBracket
			cmpOp := op
			if op == OpNeq {
				cmpOp = OpEq
			}
			matched := false
			for _, rv := range resolved {
				if ce.matchArrayElem && rv.Type == bsoncore.TypeArray {
					if lit.Kind == KindArray {
						m, ok := evalRawBSONValueCompareLit(rv, cmpOp, lit, typeBracket)
						if !ok {
							return false, false, nil
						}
						if m {
							matched = true
							break
						}
						if isRange {
							continue
						}
					}
					arr, ok := rv.ArrayOK()
					if !ok {
						return false, false, nil
					}
					vals, err := arr.Values()
					if err != nil {
						return false, false, nil
					}
					for _, elem := range vals {
						m, ok := evalRawBSONValueCompareLit(elem, cmpOp, lit, typeBracket)
						if !ok {
							return false, false, nil
						}
						if m {
							matched = true
							break
						}
					}
				} else {
					m, ok := evalRawBSONValueCompareLit(rv, cmpOp, lit, typeBracket)
					if !ok {
						return false, false, nil
					}
					if m {
						matched = true
					}
				}
				if matched {
					break
				}
			}
			if !matched && hasMissing && (op == OpEq || op == OpNeq) && lit.Kind == KindNull {
				matched = true
			}
			if op == OpNeq {
				return !matched, true, nil
			}
			return matched, true, nil
		}
	case ExprInList:
		segs, ok := extractDocElemFieldSegs(ce.child)
		if !ok {
			return false, false, nil
		}
		resolved, hasMissing := resolveRawBSONBySegsWithMissing(doc, segs)
		if len(resolved) == 0 {
			matched := hasMissing && ce.inHasNull
			if ce.negated {
				matched = !matched
			}
			return matched, true, nil
		}
		checkInList := func(rv bsoncore.Value) (bool, bool) {
			for _, item := range ce.inList {
				m, ok := evalRawBSONValueCompareLit(rv, OpEq, item, false)
				if !ok {
					return false, false
				}
				if m {
					return true, true
				}
			}
			return false, true
		}
		matched := false
		for _, rv := range resolved {
			if ce.matchArrayElem && rv.Type == bsoncore.TypeArray {
				m, ok := checkInList(rv)
				if !ok {
					return false, false, nil
				}
				if m {
					matched = true
					break
				}
				arr, ok := rv.ArrayOK()
				if !ok {
					return false, false, nil
				}
				vals, err := arr.Values()
				if err != nil {
					return false, false, nil
				}
				for _, elem := range vals {
					m, ok := checkInList(elem)
					if !ok {
						return false, false, nil
					}
					if m {
						matched = true
						break
					}
				}
			} else {
				m, ok := checkInList(rv)
				if !ok {
					return false, false, nil
				}
				if m {
					matched = true
				}
			}
			if matched {
				break
			}
		}
		if !matched && hasMissing && ce.inHasNull {
			matched = true
		}
		if ce.negated {
			matched = !matched
		}
		return matched, true, nil
	case ExprRegex:
		if ce.matchArrayElem && len(ce.mongoRawSegs) > 0 {
			m, err := ce.EvalBool(nil, elemMeta, arena, NullSemanticsMongo)
			return m, true, err
		}
		if segs, ok := extractDocElemFieldSegs(ce.child); ok {
			if ce.matchArrayElem {
				return rawBSONSegmentsMatchRegex(doc, segs, ce.re, ce.regexPattern, ce.caseInsensitive, ce.negated, NullSemanticsMongo).Bool, true, nil
			}
			matched := false
			if ce.re != nil {
				for _, rv := range resolveRawBSONBySegs(doc, segs) {
					if rawBSONValueMatchesRegex(rv, ce.re, ce.regexPattern, ce.caseInsensitive) {
						matched = true
						break
					}
				}
			}
			if ce.negated {
				matched = !matched
			}
			return matched, true, nil
		}
	case ExprFunc:
		switch ce.fn {
		case fnMongoType, fnMongoMod, fnMongoAll, fnMongoElemMatch:
			if len(ce.mongoRawSegs) > 0 {
				m, err := ce.EvalBool(nil, elemMeta, arena, NullSemanticsMongo)
				return m, true, err
			}
		}
	}
	return false, false, nil
}

func rawBSONSegmentsMatchAll(doc bsoncore.Document, segs []string, reqList []Value) bool {
	if len(segs) == 0 || len(reqList) == 0 {
		return false
	}
	var one [1]bsoncore.Value
	var resolved []bsoncore.Value
	if len(segs) == 1 {
		rv, err := doc.LookupErr(segs[0])
		if err == nil {
			one[0] = rv
			resolved = one[:]
		}
	} else {
		resolved = collectRawBSONValuesBySegs(doc, segs, nil)
	}
	if len(resolved) == 0 {
		for _, req := range reqList {
			if req.Kind != KindNull {
				return false
			}
		}
		return true
	}
	for _, req := range reqList {
		matched := false
		for _, rv := range resolved {
			if rawBSONValueMatchesAllReq(rv, req) {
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

func collectRawBSONValuesBySegs(doc bsoncore.Document, segs []string, out []bsoncore.Value) []bsoncore.Value {
	vals, _ := collectRawBSONValuesBySegsWithMissing(doc, segs, out)
	return vals
}

func collectRawBSONValuesBySegsWithMissing(doc bsoncore.Document, segs []string, out []bsoncore.Value) ([]bsoncore.Value, bool) {
	if len(segs) == 0 {
		return out, false
	}
	rv, err := doc.LookupErr(segs[0])
	if err != nil {
		return out, true
	}
	if len(segs) == 1 {
		return append(out, rv), false
	}
	return collectRawBSONValuesDescentWithMissing(rv, segs[1:], out)
}

func collectRawBSONValuesDescentWithMissing(rv bsoncore.Value, segs []string, out []bsoncore.Value) ([]bsoncore.Value, bool) {
	switch rv.Type {
	case bsoncore.TypeEmbeddedDocument:
		return collectRawBSONValuesBySegsWithMissing(bsoncore.Document(rv.Data), segs, out)
	case bsoncore.TypeArray:
		arr := bsoncore.Array(rv.Data)
		if idx, ok := mongoDottedArrayIndex(segs[0]); ok {
			elem, err := arr.IndexErr(uint(idx))
			if err != nil {
				return out, true
			}
			if len(segs) == 1 {
				return append(out, elem), false
			}
			return collectRawBSONValuesDescentWithMissing(elem, segs[1:], out)
		}
		vals, err := arr.Values()
		if err != nil {
			return out, false
		}
		hasMissing := false
		for _, elem := range vals {
			if elem.Type == bsoncore.TypeEmbeddedDocument {
				var itemMissing bool
				out, itemMissing = collectRawBSONValuesBySegsWithMissing(bsoncore.Document(elem.Data), segs, out)
				if itemMissing {
					hasMissing = true
				}
			}
		}
		return out, hasMissing
	default:
		return out, true
	}
}

func rawBSONValueMatchesAllReq(rv bsoncore.Value, req Value) bool {
	if rv.Type != bsoncore.TypeArray {
		return rawBSONValueEqualsQueryValue(rv, req)
	}
	if rawBSONValueEqualsQueryValue(rv, req) {
		return true
	}
	arr, ok := rv.ArrayOK()
	if !ok {
		return false
	}
	vals, err := arr.Values()
	if err != nil {
		return false
	}
	for _, elem := range vals {
		if rawBSONValueEqualsQueryValue(elem, req) {
			return true
		}
	}
	return false
}

// rawBSONDecimal128CompareQueryNumber compares a raw BSON Decimal128 value
// against a numeric query.Value (KindInt64 or KindFloat64).
// Returns (cmp, true) when both operands are ordered (finite or ±Inf), or
// (0, false) when either operand is NaN, invalid, or non-numeric.
func rawBSONDecimal128CompareQueryNumber(rv bsoncore.Value, req Value) (int, bool) {
	if rv.Type != bsoncore.TypeDecimal128 {
		return 0, false
	}
	h, l, ok := rv.Decimal128OK()
	if !ok {
		return 0, false
	}
	d := bson.NewDecimal128(h, l)
	if d.IsNaN() {
		return 0, false
	}
	if req.Kind != KindInt64 && req.Kind != KindUint64 && req.Kind != KindFloat64 {
		return 0, false
	}
	if req.Kind == KindFloat64 && math.IsNaN(req.F64) {
		return 0, false
	}
	dInf := d.IsInf()
	reqInf := 0
	if req.Kind == KindFloat64 {
		if math.IsInf(req.F64, 1) {
			reqInf = 1
		} else if math.IsInf(req.F64, -1) {
			reqInf = -1
		}
	}
	if dInf != 0 || reqInf != 0 {
		switch {
		case dInf < reqInf:
			return -1, true
		case dInf > reqInf:
			return 1, true
		default:
			return 0, true
		}
	}
	r, rok := new(big.Rat).SetString(d.String())
	if !rok {
		return 0, false
	}
	var other *big.Rat
	if req.Kind == KindInt64 {
		other = new(big.Rat).SetInt64(req.I64)
	} else if req.Kind == KindUint64 {
		other = new(big.Rat).SetInt(new(big.Int).SetUint64(req.U64))
	} else {
		other = new(big.Rat).SetFloat64(req.F64)
		if other == nil {
			return 0, false
		}
	}
	return r.Cmp(other), true
}

func rawBSONDecimal128EqualsQueryNumber(rv bsoncore.Value, req Value) bool {
	cmp, ok := rawBSONDecimal128CompareQueryNumber(rv, req)
	return ok && cmp == 0
}

func rawBSONValueEqualsQueryValue(rv bsoncore.Value, req Value) bool {
	switch req.Kind {
	case KindMissing:
		return false
	case KindNull:
		return rv.Type == bsoncore.TypeNull || rv.Type == bsoncore.TypeUndefined
	case KindBool:
		if rv.Type != bsoncore.TypeBoolean {
			return false
		}
		b, ok := rv.BooleanOK()
		return ok && b == req.Bool
	case KindString:
		if rv.Type != bsoncore.TypeString {
			return false
		}
		s, ok := rv.StringValueOK()
		return ok && s == req.AsStringUnsafe()
	case KindBytes:
		if rv.Type != bsoncore.TypeBinary {
			return false
		}
		subtype, b, ok := rv.BinaryOK()
		return ok && int64(subtype) == req.I64 && bytes.Equal(b, req.Bytes)
	case KindDateTime:
		if rv.Type != bsoncore.TypeDateTime {
			return false
		}
		dt, ok := rv.DateTimeOK()
		return ok && dt == req.I64
	case KindObjectID:
		if rv.Type != bsoncore.TypeObjectID {
			return false
		}
		oid, ok := rv.ObjectIDOK()
		return ok && len(req.Bytes) == 12 && bytes.Equal(oid[:], req.Bytes)
	case KindInt64, KindUint64, KindFloat64:
		switch rv.Type {
		case bsoncore.TypeInt32:
			v, ok := rv.Int32OK()
			return ok && mongoAllValueEqual(Int64Value(int64(v)), req)
		case bsoncore.TypeInt64:
			v, ok := rv.Int64OK()
			return ok && mongoAllValueEqual(Int64Value(v), req)
		case bsoncore.TypeDouble:
			f, ok := rv.DoubleOK()
			return ok && mongoAllValueEqual(Float64Value(f), req)
		case bsoncore.TypeDecimal128:
			return rawBSONDecimal128EqualsQueryNumber(rv, req)
		default:
			return false
		}
	case KindArray:
		if rv.Type != bsoncore.TypeArray {
			return false
		}
		arr, ok := rv.ArrayOK()
		if !ok {
			return false
		}
		vals, err := arr.Values()
		if err != nil || len(vals) != len(req.Elems) {
			return false
		}
		for i, elem := range vals {
			if !rawBSONValueEqualsQueryValue(elem, req.Elems[i]) {
				return false
			}
		}
		return true
	case KindObject:
		if rv.Type != bsoncore.TypeEmbeddedDocument {
			return false
		}
		sub, ok := rv.DocumentOK()
		if !ok {
			return false
		}
		elems, err := sub.Elements()
		if err != nil || len(elems)*2 != len(req.Elems) {
			return false
		}
		for i, el := range elems {
			if el.Key() != req.Elems[2*i].AsStringUnsafe() {
				return false
			}
			if !rawBSONValueEqualsQueryValue(el.Value(), req.Elems[2*i+1]) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func rawBSONValueMatchesRegex(rv bsoncore.Value, re *regexp.Regexp, pattern string, caseInsensitive bool) bool {
	switch rv.Type {
	case bsoncore.TypeString:
		s, ok := rv.StringValueOK()
		return ok && re.MatchString(s)
	case bsoncore.TypeRegex:
		storedPat, storedOpts, ok := rv.RegexOK()
		if !ok || storedPat != pattern {
			return false
		}
		var hasI bool
		for i := 0; i < len(storedOpts); i++ {
			if storedOpts[i] != 'i' {
				return false
			}
			hasI = true
		}
		return hasI == caseInsensitive
	default:
		return false
	}
}

func rawBSONSegmentsMatchRegex(doc bsoncore.Document, segs []string, re *regexp.Regexp, pattern string, caseInsensitive bool, negated bool, semantics NullSemantics) Value {
	if len(segs) == 0 || re == nil {
		return BoolValue(negated)
	}
	var one [1]bsoncore.Value
	var resolved []bsoncore.Value
	if len(segs) == 1 {
		rv, err := doc.LookupErr(segs[0])
		if err == nil {
			one[0] = rv
			resolved = one[:]
		}
	} else {
		resolved = collectRawBSONValuesBySegs(doc, segs, nil)
	}
	if len(resolved) == 0 {
		if semantics == NullSemanticsSQL {
			return NullValue()
		}
		return BoolValue(negated)
	}
	if len(resolved) == 1 && (resolved[0].Type == bsoncore.TypeNull || resolved[0].Type == bsoncore.TypeUndefined) {
		if semantics == NullSemanticsSQL {
			return NullValue()
		}
		return BoolValue(negated)
	}
	matched := false
	for _, rv := range resolved {
		switch rv.Type {
		case bsoncore.TypeString, bsoncore.TypeRegex:
			if rawBSONValueMatchesRegex(rv, re, pattern, caseInsensitive) {
				matched = true
			}
		case bsoncore.TypeArray:
			arr, ok := rv.ArrayOK()
			if !ok {
				continue
			}
			vals, err := arr.Values()
			if err != nil {
				continue
			}
			for _, elem := range vals {
				if rawBSONValueMatchesRegex(elem, re, pattern, caseInsensitive) {
					matched = true
					break
				}
			}
		}
		if matched {
			break
		}
	}
	if negated {
		matched = !matched
	}
	return BoolValue(matched)
}
