package query

import (
	"bytes"
	"fmt"
	"math"
	"math/big"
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

func valueMatchesMongoMod(v Value, divisor, remainder int64, scalarOnly bool) bool {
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
		if scalarOnly {
			return false
		}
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
		rv, found := lookupRawBSONValueBySegs(bsoncore.Document(meta.Document), ce.mongoRawSegs)
		if !found || rv.Type != bsoncore.TypeArray {
			return BoolValue(false), nil
		}
		arr, ok := rv.ArrayOK()
		if !ok {
			return BoolValue(false), nil
		}
		vals, err := arr.Values()
		if err != nil || len(vals) == 0 {
			return BoolValue(false), nil
		}
		elemPred := ce.args[1]
		var elemTuple [1]Value
		var elemMeta RowMeta
		if ce.mongoElemDocOnly {
			for _, elem := range vals {
				if elem.Type != bsoncore.TypeEmbeddedDocument {
					continue
				}
				elemMeta = RowMeta{
					Document:  elem.Data,
					DocFormat: collections.DocumentFormatBSON,
				}
				if ce.mongoElemKeys == nil || len(ce.mongoElemKeys) > 0 {
					objVal, err := bsonCoreDocToQueryObjectFiltered(bsoncore.Document(elem.Data), ce.mongoElemKeys, arena)
					if err != nil {
						return Value{}, err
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
			return BoolValue(false), nil
		}
		var elemDocBuf []byte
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
					return Value{}, err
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
	case ExprUnary, ExprInList, ExprLike, ExprRegex:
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
	if part == "" {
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

func collectElemMatchReferencedKeys(e *Expr) (map[string]struct{}, bool) {
	keys := make(map[string]struct{})
	allKeys := false
	var walk func(n *Expr)
	walk = func(n *Expr) {
		if n == nil || allKeys {
			return
		}
		switch n.Kind {
		case ExprFieldRef:
			if n.Path == "$elem" {
				allKeys = true
				return
			}
			if strings.HasPrefix(n.Path, "$elem.") {
				rest := strings.TrimPrefix(n.Path, "$elem.")
				if dot := strings.IndexByte(rest, '.'); dot >= 0 {
					rest = rest[:dot]
				}
				if rest != "" {
					keys[rest] = struct{}{}
				} else {
					allKeys = true
				}
			}
		case ExprBinary:
			walk(n.Left)
			walk(n.Right)
		case ExprUnary, ExprInList, ExprLike, ExprRegex:
			walk(n.Child)
		case ExprFunc:
			if strings.EqualFold(strings.TrimSpace(n.FuncName), "MONGO_PATH") && len(n.Args) == 2 {
				if n.Args[0] != nil && n.Args[0].Kind == ExprFieldRef && n.Args[0].Path == "$elem" {
					if n.Args[1] != nil && n.Args[1].Kind == ExprLiteral && n.Args[1].Lit.Kind == KindString {
						p := strings.TrimPrefix(n.Args[1].Lit.AsString(), "$.")
						p = strings.TrimPrefix(p, "$")
						if dot := strings.IndexByte(p, '.'); dot >= 0 {
							p = p[:dot]
						}
						if p != "" {
							keys[p] = struct{}{}
							return
						}
					}
					allKeys = true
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
	if allKeys {
		return nil, true
	}
	return keys, false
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

func lookupRawBSONValueBySegs(doc bsoncore.Document, segs []string) (bsoncore.Value, bool) {
	if len(segs) == 0 {
		return bsoncore.Value{}, false
	}
	rv, err := doc.LookupErr(segs[0])
	if err != nil {
		return bsoncore.Value{}, false
	}
	for _, seg := range segs[1:] {
		switch rv.Type {
		case bsoncore.TypeEmbeddedDocument:
			rv, err = bsoncore.Document(rv.Data).LookupErr(seg)
			if err != nil {
				return bsoncore.Value{}, false
			}
		case bsoncore.TypeArray:
			idx, ok := mongoDottedArrayIndex(seg)
			if !ok {
				return bsoncore.Value{}, false
			}
			rv, err = bsoncore.Array(rv.Data).IndexErr(uint(idx))
			if err != nil {
				return bsoncore.Value{}, false
			}
		default:
			return bsoncore.Value{}, false
		}
	}
	return rv, true
}

func bsonCoreDocToQueryObjectFiltered(doc bsoncore.Document, allowedKeys map[string]struct{}, arena *ByteArena) (Value, error) {
	elems, err := doc.Elements()
	if err != nil {
		return NullValue(), err
	}
	kv := make([]Value, 0, len(elems)*2)
	for _, el := range elems {
		k := el.Key()
		if allowedKeys != nil {
			if _, ok := allowedKeys[k]; !ok {
				continue
			}
		}
		qv, err := bsonCoreValueToQueryValueOpts(el.Value(), arena, true)
		if err != nil {
			return Value{}, err
		}
		kv = append(kv, StringValue(k), qv)
	}
	return ObjectValue(kv), nil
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
	if len(segs) == 0 {
		return out
	}
	rv, err := doc.LookupErr(segs[0])
	if err != nil {
		return out
	}
	if len(segs) == 1 {
		return append(out, rv)
	}
	return collectRawBSONValuesDescent(rv, segs[1:], out)
}

func collectRawBSONValuesDescent(rv bsoncore.Value, segs []string, out []bsoncore.Value) []bsoncore.Value {
	switch rv.Type {
	case bsoncore.TypeEmbeddedDocument:
		return collectRawBSONValuesBySegs(bsoncore.Document(rv.Data), segs, out)
	case bsoncore.TypeArray:
		arr := bsoncore.Array(rv.Data)
		if idx, ok := mongoDottedArrayIndex(segs[0]); ok {
			elem, err := arr.IndexErr(uint(idx))
			if err != nil {
				return out
			}
			if len(segs) == 1 {
				return append(out, elem)
			}
			return collectRawBSONValuesDescent(elem, segs[1:], out)
		}
		vals, err := arr.Values()
		if err != nil {
			return out
		}
		for _, elem := range vals {
			if elem.Type == bsoncore.TypeEmbeddedDocument {
				out = collectRawBSONValuesBySegs(bsoncore.Document(elem.Data), segs, out)
			}
		}
		return out
	default:
		return out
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

func rawBSONDecimal128EqualsQueryNumber(rv bsoncore.Value, req Value) bool {
	h, l, ok := rv.Decimal128OK()
	if !ok {
		return false
	}
	d := bson.NewDecimal128(h, l)
	if d.IsNaN() {
		return false
	}
	if inf := d.IsInf(); inf != 0 {
		return req.Kind == KindFloat64 && math.IsInf(req.F64, inf)
	}
	r, rok := new(big.Rat).SetString(d.String())
	if !rok {
		return false
	}
	switch req.Kind {
	case KindInt64:
		return r.IsInt() && r.Num().IsInt64() && r.Num().Int64() == req.I64
	case KindFloat64:
		if math.IsNaN(req.F64) || math.IsInf(req.F64, 0) {
			return false
		}
		fr := new(big.Rat).SetFloat64(req.F64)
		return fr != nil && r.Cmp(fr) == 0
	default:
		return false
	}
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
	case KindInt64, KindFloat64:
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
