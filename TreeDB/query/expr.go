package query

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/buger/jsonparser"
	"github.com/snissn/gomap/TreeDB/collections"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// ExprKind discriminates AST expression node kinds.
type ExprKind uint8

const (
	ExprFieldRef ExprKind = iota + 1
	ExprLiteral
	ExprParamRef
	ExprBinary
	ExprUnary
	ExprInList
	ExprLike
	ExprRegex
	ExprFunc
)

// BinaryOp identifies binary arithmetic, comparison, and boolean operators.
type BinaryOp uint8

const (
	OpAdd BinaryOp = iota + 1
	OpSub
	OpMul
	OpDiv
	OpMod
	OpEq
	OpNeq
	OpLt
	OpLte
	OpGt
	OpGte
	OpAnd
	OpOr
)

// String returns the operator symbol.
func (op BinaryOp) String() string {
	switch op {
	case OpAdd:
		return "+"
	case OpSub:
		return "-"
	case OpMul:
		return "*"
	case OpDiv:
		return "/"
	case OpMod:
		return "%"
	case OpEq:
		return "=="
	case OpNeq:
		return "!="
	case OpLt:
		return "<"
	case OpLte:
		return "<="
	case OpGt:
		return ">"
	case OpGte:
		return ">="
	case OpAnd:
		return "AND"
	case OpOr:
		return "OR"
	default:
		return fmt.Sprintf("op(%d)", op)
	}
}

// UnaryOp identifies unary operators.
type UnaryOp uint8

const (
	OpNot UnaryOp = iota + 1
	OpNeg
	OpIsNull
	OpIsNotNull
	OpExists
)

// Expr is a logical expression AST node.
type Expr struct {
	Kind            ExprKind
	Path            string // ExprFieldRef
	Lit             Value  // ExprLiteral
	ParamIndex      int    // ExprParamRef (0-based)
	BinOp           BinaryOp
	Left            *Expr
	Right           *Expr
	UnOp            UnaryOp
	Child           *Expr
	List            []Value // ExprInList
	Negated         bool    // ExprInList, ExprLike, ExprRegex
	MatchArrayElem  bool    // when true (Mongo $match), scalar comparisons against KindArray use any-element semantics
	Pattern         string  // ExprLike, ExprRegex
	CaseInsensitive bool    // ExprLike (ILike), ExprRegex
	FuncName        string  // ExprFunc
	Args            []*Expr // ExprFunc
}

// Fluent AST constructors.

func Field(path string) *Expr           { return &Expr{Kind: ExprFieldRef, Path: path} }
func Lit(v Value) *Expr                 { return &Expr{Kind: ExprLiteral, Lit: v} }
func Param(index int) *Expr             { return &Expr{Kind: ExprParamRef, ParamIndex: index} }
func Bin(op BinaryOp, l, r *Expr) *Expr { return &Expr{Kind: ExprBinary, BinOp: op, Left: l, Right: r} }
func Eq(l, r *Expr) *Expr               { return Bin(OpEq, l, r) }
func Neq(l, r *Expr) *Expr              { return Bin(OpNeq, l, r) }
func Lt(l, r *Expr) *Expr               { return Bin(OpLt, l, r) }
func Lte(l, r *Expr) *Expr              { return Bin(OpLte, l, r) }
func Gt(l, r *Expr) *Expr               { return Bin(OpGt, l, r) }
func Gte(l, r *Expr) *Expr              { return Bin(OpGte, l, r) }
func And(l, r *Expr) *Expr              { return Bin(OpAnd, l, r) }
func Or(l, r *Expr) *Expr               { return Bin(OpOr, l, r) }
func Not(c *Expr) *Expr                 { return &Expr{Kind: ExprUnary, UnOp: OpNot, Child: c} }
func Neg(c *Expr) *Expr                 { return &Expr{Kind: ExprUnary, UnOp: OpNeg, Child: c} }
func IsNull(c *Expr) *Expr              { return &Expr{Kind: ExprUnary, UnOp: OpIsNull, Child: c} }
func IsNotNull(c *Expr) *Expr           { return &Expr{Kind: ExprUnary, UnOp: OpIsNotNull, Child: c} }
func Exists(c *Expr) *Expr              { return &Expr{Kind: ExprUnary, UnOp: OpExists, Child: c} }
func In(c *Expr, list ...Value) *Expr   { return &Expr{Kind: ExprInList, Child: c, List: list} }
func NotIn(c *Expr, list ...Value) *Expr {
	return &Expr{Kind: ExprInList, Child: c, List: list, Negated: true}
}
func Like(c *Expr, pattern string) *Expr { return &Expr{Kind: ExprLike, Child: c, Pattern: pattern} }
func ILike(c *Expr, pattern string) *Expr {
	return &Expr{Kind: ExprLike, Child: c, Pattern: pattern, CaseInsensitive: true}
}
func Regex(c *Expr, pattern string, ci bool) *Expr {
	return &Expr{Kind: ExprRegex, Child: c, Pattern: pattern, CaseInsensitive: ci}
}
func Call(name string, args ...*Expr) *Expr { return &Expr{Kind: ExprFunc, FuncName: name, Args: args} }

// RowMeta carries per-row metadata accessible via META(...) or special field names.
type RowMeta struct {
	ID        []byte
	Score     float64
	HasScore  bool
	Document  []byte
	DocFormat collections.DocumentFormat
	Mat       *collections.StoredDocumentJSONMaterializer
}

type funcID uint8

const (
	fnLower funcID = iota + 1
	fnUpper
	fnConcat
	fnLength
	fnCoalesce
	fnNullIf
	fnAbs
	fnRound
	fnCast
	fnArrayLength
	fnCond
	fnCase
	fnJSONExtract
	fnJSONText
	fnMeta
	fnMongoConcat
	fnMakeArray
	fnMongoPath
	fnMongoAggPath
	fnMongoAggCmp
	fnMongoSize
	fnMakeObject
)

func lookupFuncID(name string) (funcID, bool) {
	switch strings.ToUpper(strings.TrimSpace(name)) {
	case "LOWER":
		return fnLower, true
	case "UPPER":
		return fnUpper, true
	case "CONCAT":
		return fnConcat, true
	case "LENGTH", "CHAR_LENGTH", "STRLEN":
		return fnLength, true
	case "COALESCE":
		return fnCoalesce, true
	case "NULLIF":
		return fnNullIf, true
	case "ABS":
		return fnAbs, true
	case "ROUND":
		return fnRound, true
	case "CAST":
		return fnCast, true
	case "ARRAY_LENGTH":
		return fnArrayLength, true
	case "COND":
		return fnCond, true
	case "CASE":
		return fnCase, true
	case "JSON_EXTRACT":
		return fnJSONExtract, true
	case "JSON_TEXT":
		return fnJSONText, true
	case "META":
		return fnMeta, true
	case "MONGO_CONCAT":
		return fnMongoConcat, true
	case "MAKE_ARRAY":
		return fnMakeArray, true
	case "MONGO_PATH":
		return fnMongoPath, true
	case "MONGO_AGG_PATH":
		return fnMongoAggPath, true
	case "MONGO_AGG_CMP":
		return fnMongoAggCmp, true
	case "MONGO_SIZE":
		return fnMongoSize, true
	case "MAKE_OBJECT":
		return fnMakeObject, true
	default:
		return 0, false
	}
}

// CompiledExpr is a pre-resolved, allocation-free expression evaluation DAG.
type CompiledExpr struct {
	kind            ExprKind
	slotIdx         int      // resolved integer slot index for ExprFieldRef (-1 = _id, -2 = _score, -3 = _doc)
	subPath         []string // optional dotted sub-path traversed inside a KindObject slot
	lit             Value
	binOp           BinaryOp
	left            *CompiledExpr
	right           *CompiledExpr
	unOp            UnaryOp
	child           *CompiledExpr
	inList          []Value
	inHasNull       bool
	negated         bool
	matchArrayElem  bool
	patternBytes    []byte
	caseInsensitive bool
	re              *regexp.Regexp
	fn              funcID
	args            []*CompiledExpr
	jsonPath        []string // pre-split path for JSON_EXTRACT when constant
}

const (
	specialSlotID    = -1
	specialSlotScore = -2
	specialSlotDoc   = -3
)

// CompileExpr compiles an AST Expr into a CompiledExpr by resolving every
// FieldRef into an integer tuple slot index, binding ParamRefs, and
// pre-compiling regexes.
func CompileExpr(e *Expr, resolveSlot func(path string) int, params []Value) (*CompiledExpr, error) {
	if e == nil {
		return nil, nil
	}
	switch e.Kind {
	case ExprFieldRef:
		if e.Path == "" {
			return nil, fmt.Errorf("%w: empty field path", ErrUnsupportedPlan)
		}
		idx := resolveSlot(e.Path)
		if idx >= 0 {
			return &CompiledExpr{kind: ExprFieldRef, slotIdx: idx}, nil
		}
		if e.Path == "_id" {
			return &CompiledExpr{kind: ExprFieldRef, slotIdx: specialSlotID}, nil
		}
		if e.Path == "_score" {
			return &CompiledExpr{kind: ExprFieldRef, slotIdx: specialSlotScore}, nil
		}
		if e.Path == "_doc" {
			return &CompiledExpr{kind: ExprFieldRef, slotIdx: specialSlotDoc}, nil
		}
		if idx < 0 {
			for i := len(e.Path) - 1; i > 0; i-- {
				if e.Path[i] == '.' {
					if baseIdx := resolveSlot(e.Path[:i]); baseIdx >= 0 {
						return &CompiledExpr{
							kind:    ExprFieldRef,
							slotIdx: baseIdx,
							subPath: strings.Split(e.Path[i+1:], "."),
						}, nil
					}
				}
			}
		}
		return &CompiledExpr{kind: ExprFieldRef, slotIdx: idx}, nil

	case ExprLiteral:
		return &CompiledExpr{kind: ExprLiteral, lit: e.Lit}, nil

	case ExprParamRef:
		if e.ParamIndex < 0 || e.ParamIndex >= len(params) {
			return nil, fmt.Errorf("%w: parameter index %d out of range (have %d)", ErrUnsupportedPlan, e.ParamIndex, len(params))
		}
		return &CompiledExpr{kind: ExprLiteral, lit: params[e.ParamIndex]}, nil

	case ExprBinary:
		if e.Left == nil || e.Right == nil {
			return nil, fmt.Errorf("%w: binary expression missing operand", ErrUnsupportedPlan)
		}
		l, err := CompileExpr(e.Left, resolveSlot, params)
		if err != nil {
			return nil, err
		}
		r, err := CompileExpr(e.Right, resolveSlot, params)
		if err != nil {
			return nil, err
		}
		return &CompiledExpr{kind: ExprBinary, binOp: e.BinOp, left: l, right: r, matchArrayElem: e.MatchArrayElem}, nil

	case ExprUnary:
		if e.Child == nil {
			return nil, fmt.Errorf("%w: unary expression missing child", ErrUnsupportedPlan)
		}
		c, err := CompileExpr(e.Child, resolveSlot, params)
		if err != nil {
			return nil, err
		}
		return &CompiledExpr{kind: ExprUnary, unOp: e.UnOp, child: c}, nil

	case ExprInList:
		if e.Child == nil {
			return nil, fmt.Errorf("%w: IN expression missing child", ErrUnsupportedPlan)
		}
		c, err := CompileExpr(e.Child, resolveSlot, params)
		if err != nil {
			return nil, err
		}
		hasNull := false
		list := make([]Value, len(e.List))
		for i, v := range e.List {
			list[i] = v
			if v.IsNullOrMissing() {
				hasNull = true
			}
		}
		return &CompiledExpr{
			kind:           ExprInList,
			child:          c,
			inList:         list,
			inHasNull:      hasNull,
			negated:        e.Negated,
			matchArrayElem: e.MatchArrayElem,
		}, nil

	case ExprLike:
		if e.Child == nil {
			return nil, fmt.Errorf("%w: LIKE expression missing child", ErrUnsupportedPlan)
		}
		c, err := CompileExpr(e.Child, resolveSlot, params)
		if err != nil {
			return nil, err
		}
		return &CompiledExpr{
			kind:            ExprLike,
			child:           c,
			patternBytes:    []byte(e.Pattern),
			caseInsensitive: e.CaseInsensitive,
			negated:         e.Negated,
		}, nil

	case ExprRegex:
		if e.Child == nil {
			return nil, fmt.Errorf("%w: REGEX expression missing child", ErrUnsupportedPlan)
		}
		c, err := CompileExpr(e.Child, resolveSlot, params)
		if err != nil {
			return nil, err
		}
		pat := e.Pattern
		if e.CaseInsensitive && !strings.HasPrefix(pat, "(?i)") {
			pat = "(?i)" + pat
		}
		re, err := regexp.Compile(pat)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid regex %q: %v", ErrUnsupportedPlan, e.Pattern, err)
		}
		return &CompiledExpr{
			kind:            ExprRegex,
			child:           c,
			re:              re,
			caseInsensitive: e.CaseInsensitive,
			negated:         e.Negated,
			matchArrayElem:  e.MatchArrayElem,
		}, nil

	case ExprFunc:
		fid, ok := lookupFuncID(e.FuncName)
		if !ok {
			return nil, fmt.Errorf("%w: unsupported function %q", ErrUnsupportedPlan, e.FuncName)
		}
		args := make([]*CompiledExpr, len(e.Args))
		for i, a := range e.Args {
			ca, err := CompileExpr(a, resolveSlot, params)
			if err != nil {
				return nil, err
			}
			args[i] = ca
		}
		ce := &CompiledExpr{kind: ExprFunc, fn: fid, args: args}
		if fid == fnJSONExtract && len(args) == 2 && args[1].kind == ExprLiteral && args[1].lit.Kind == KindString {
			ce.jsonPath = parseJSONPathSegments(args[1].lit.AsString())
		} else if (fid == fnMongoPath || fid == fnMongoAggPath) && len(args) == 2 && args[1].kind == ExprLiteral && args[1].lit.Kind == KindString {
			p := strings.TrimPrefix(args[1].lit.AsString(), "$.")
			p = strings.TrimPrefix(p, "$")
			if p != "" {
				ce.jsonPath = strings.Split(p, ".")
			}
		}
		return ce, nil

	default:
		return nil, fmt.Errorf("%w: unknown expression kind %d", ErrUnsupportedPlan, e.Kind)
	}
}

// Eval evaluates ce against tuple and meta using arena for any temporary byte
// allocations, returning a zero-boxing Value.
func (ce *CompiledExpr) Eval(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if ce == nil {
		return NullValue(), nil
	}
	switch ce.kind {
	case ExprLiteral:
		return ce.lit, nil

	case ExprFieldRef:
		switch ce.slotIdx {
		case specialSlotID:
			return StringBytesValue(meta.ID), nil
		case specialSlotScore:
			if !meta.HasScore {
				return NullValue(), nil
			}
			return Float64Value(meta.Score), nil
		case specialSlotDoc:
			if len(meta.Document) == 0 {
				return NullValue(), nil
			}
			switch meta.DocFormat {
			case collections.DocumentFormatBSON:
				rawDoc := bson.Raw(meta.Document)
				if err := rawDoc.Validate(); err != nil {
					return Value{}, err
				}
				extJSON, err := bson.MarshalExtJSON(rawDoc, false, false)
				if err != nil {
					return Value{}, err
				}
				if arena != nil {
					cp, err := arena.CopyBytes(extJSON)
					if err != nil {
						return Value{}, err
					}
					return BytesValue(cp), nil
				}
				return BytesValue(extJSON), nil
			case collections.DocumentFormatTemplateV1:
				if meta.Mat == nil {
					return NullValue(), nil
				}
				matBytes, err := meta.Mat.MaterializeJSONInto(nil, meta.Document)
				if err != nil {
					return Value{}, err
				}
				if arena != nil {
					cp, err := arena.CopyBytes(matBytes)
					if err != nil {
						return Value{}, err
					}
					return BytesValue(cp), nil
				}
				return BytesValue(matBytes), nil
			default:
				return BytesValue(meta.Document), nil
			}
		default:
			if ce.slotIdx < 0 || ce.slotIdx >= len(tuple) {
				return MissingValue(), nil
			}
			v := tuple[ce.slotIdx]
			if len(ce.subPath) > 0 {
				if v.Kind == KindBytes {
					if raw, dt, _, err := jsonparser.Get(v.Bytes, ce.subPath...); err == nil {
						return parseJSONParserValue(raw, dt, arena)
					}
					return MissingValue(), nil
				}
				return traverseObjectPath(v, ce.subPath), nil
			}
			return v, nil
		}

	case ExprUnary:
		return ce.evalUnary(tuple, meta, arena, semantics)

	case ExprBinary:
		return ce.evalBinary(tuple, meta, arena, semantics)

	case ExprInList:
		return ce.evalInList(tuple, meta, arena, semantics)

	case ExprLike:
		return ce.evalLike(tuple, meta, arena, semantics)

	case ExprRegex:
		return ce.evalRegex(tuple, meta, arena, semantics)

	case ExprFunc:
		return ce.evalFunc(tuple, meta, arena, semantics)

	default:
		return NullValue(), nil
	}
}

// EvalBool evaluates ce as a filter predicate boolean.
// Under NullSemanticsSQL, Unknown/Null/Missing evaluates to false in WHERE/HAVING.
func (ce *CompiledExpr) EvalBool(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (bool, error) {
	if ce == nil {
		return true, nil
	}
	v, err := ce.Eval(tuple, meta, arena, semantics)
	if err != nil {
		return false, err
	}
	return valueTruthyWith(v, semantics), nil
}

// parseJSONPathSegments splits a JSON path such as "$[0]", "$.a.b", or
// "$.a[1].b[2]" into jsonparser/traverseObjectPath segments ("a", "[1]", "b", "[2]").
func parseJSONPathSegments(raw string) []string {
	p := strings.TrimPrefix(raw, "$.")
	p = strings.TrimPrefix(p, "$")
	if p == "" {
		return nil
	}
	var out []string
	for len(p) > 0 {
		if p[0] == '.' {
			p = p[1:]
			continue
		}
		if p[0] == '[' {
			end := strings.IndexByte(p, ']')
			if end < 0 {
				out = append(out, p)
				break
			}
			out = append(out, p[:end+1])
			p = p[end+1:]
			continue
		}
		end := strings.IndexAny(p, ".[")
		if end < 0 {
			out = append(out, p)
			break
		}
		out = append(out, p[:end])
		p = p[end:]
	}
	return out
}

func traverseObjectPath(v Value, parts []string) Value {
	cur := v
	for _, p := range parts {
		if cur.Kind == KindArray && len(p) >= 3 && p[0] == '[' && p[len(p)-1] == ']' {
			idx, err := strconv.Atoi(p[1 : len(p)-1])
			if err != nil || idx < 0 || idx >= len(cur.Elems) {
				return MissingValue()
			}
			cur = cur.Elems[idx]
			continue
		}
		if cur.Kind != KindObject {
			return MissingValue()
		}
		found := false
		for i := 0; i+1 < len(cur.Elems); i += 2 {
			if cur.Elems[i].Kind == KindString && string(cur.Elems[i].Bytes) == p {
				cur = cur.Elems[i+1]
				found = true
				break
			}
		}
		if !found {
			return MissingValue()
		}
	}
	return cur
}

func valueTruthy(v Value) bool {
	return valueTruthyWith(v, NullSemanticsSQL)
}

func valueTruthyWith(v Value, semantics NullSemantics) bool {
	switch v.Kind {
	case KindMissing, KindNull:
		return false
	case KindBool:
		return v.Bool
	case KindInt64:
		return v.I64 != 0
	case KindFloat64:
		if semantics == NullSemanticsMongo {
			return v.F64 != 0
		}
		return v.F64 != 0 && !math.IsNaN(v.F64)
	default:
		return semantics == NullSemanticsMongo
	}
}

// triBool converts a Value to (-1 = Unknown/Null, 0 = False, 1 = True).
func valueTriBool(v Value) int8 {
	return valueTriBoolWith(v, NullSemanticsSQL)
}

func valueTriBoolWith(v Value, semantics NullSemantics) int8 {
	if v.IsNullOrMissing() {
		return -1
	}
	if valueTruthyWith(v, semantics) {
		return 1
	}
	return 0
}

func (ce *CompiledExpr) evalUnary(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	v, err := ce.child.Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	switch ce.unOp {
	case OpIsNull:
		return BoolValue(v.IsNullOrMissing()), nil
	case OpIsNotNull:
		return BoolValue(!v.IsNullOrMissing()), nil
	case OpExists:
		return BoolValue(v.Kind != KindMissing), nil
	case OpNot:
		if semantics == NullSemanticsSQL && v.IsNullOrMissing() {
			return NullValue(), nil
		}
		return BoolValue(!valueTruthyWith(v, semantics)), nil
	case OpNeg:
		if v.IsNullOrMissing() {
			return NullValue(), nil
		}
		switch v.Kind {
		case KindInt64:
			return Int64Value(-v.I64), nil
		case KindFloat64:
			return Float64Value(-v.F64), nil
		default:
			return NullValue(), nil
		}
	default:
		return NullValue(), nil
	}
}

func (ce *CompiledExpr) evalBinary(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	// Short-circuit boolean AND / OR with SQL 3-valued logic.
	if ce.binOp == OpAnd {
		lv, err := ce.left.Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		lt := valueTriBoolWith(lv, semantics)
		if lt == 0 {
			return BoolValue(false), nil
		}
		rv, err := ce.right.Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		rt := valueTriBoolWith(rv, semantics)
		if rt == 0 {
			return BoolValue(false), nil
		}
		if lt == 1 && rt == 1 {
			return BoolValue(true), nil
		}
		if semantics == NullSemanticsSQL {
			return NullValue(), nil
		}
		return BoolValue(false), nil
	}
	if ce.binOp == OpOr {
		lv, err := ce.left.Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		lt := valueTriBoolWith(lv, semantics)
		if lt == 1 {
			return BoolValue(true), nil
		}
		rv, err := ce.right.Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		rt := valueTriBoolWith(rv, semantics)
		if rt == 1 {
			return BoolValue(true), nil
		}
		if lt == 0 && rt == 0 {
			return BoolValue(false), nil
		}
		if semantics == NullSemanticsSQL {
			return NullValue(), nil
		}
		return BoolValue(false), nil
	}

	lv, err := ce.left.Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	rv, err := ce.right.Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}

	switch ce.binOp {
	case OpEq, OpNeq, OpLt, OpLte, OpGt, OpGte:
		if ce.matchArrayElem && lv.Kind == KindArray && rv.Kind == KindArray && (ce.binOp == OpEq || ce.binOp == OpNeq) {
			matched := false
			if cmp, ok := CompareValues(lv, rv, semantics); ok && cmp == 0 {
				matched = true
			}
			if !matched {
				for _, elem := range lv.Elems {
					if cmp, ok := CompareValues(elem, rv, semantics); ok && cmp == 0 {
						matched = true
						break
					}
				}
			}
			if ce.binOp == OpNeq {
				return BoolValue(!matched), nil
			}
			return BoolValue(matched), nil
		}
		if ce.matchArrayElem && lv.Kind == KindArray && rv.Kind != KindArray {
			matched := false
			isRange := ce.binOp == OpLt || ce.binOp == OpLte || ce.binOp == OpGt || ce.binOp == OpGte
			for _, elem := range lv.Elems {
				if isRange {
					if elem.Kind == KindNull && rv.Kind == KindNull {
						if ce.binOp == OpLte || ce.binOp == OpGte {
							matched = true
							break
						}
						continue
					}
					if elem.IsNullOrMissing() || rv.IsNullOrMissing() || bsonTypeRankWith(elem.Kind, semantics) != bsonTypeRankWith(rv.Kind, semantics) {
						continue
					}
				}
				cmp, ok := CompareValues(elem, rv, semantics)
				if !ok {
					continue
				}
				switch ce.binOp {
				case OpEq, OpNeq:
					if cmp == 0 {
						matched = true
					}
				case OpLt:
					if cmp < 0 {
						matched = true
					}
				case OpLte:
					if cmp <= 0 {
						matched = true
					}
				case OpGt:
					if cmp > 0 {
						matched = true
					}
				case OpGte:
					if cmp >= 0 {
						matched = true
					}
				}
				if matched {
					break
				}
			}
			if ce.binOp == OpNeq {
				return BoolValue(!matched), nil
			}
			return BoolValue(matched), nil
		}
		if ce.matchArrayElem && (ce.binOp == OpLt || ce.binOp == OpLte || ce.binOp == OpGt || ce.binOp == OpGte) {
			if lv.Kind == KindNull && rv.Kind == KindNull {
				return BoolValue(ce.binOp == OpLte || ce.binOp == OpGte), nil
			}
			if lv.IsNullOrMissing() || rv.IsNullOrMissing() || bsonTypeRankWith(lv.Kind, semantics) != bsonTypeRankWith(rv.Kind, semantics) {
				return BoolValue(false), nil
			}
		}
		cmp, ok := CompareValues(lv, rv, semantics)
		if !ok {
			return NullValue(), nil // SQL Unknown
		}
		switch ce.binOp {
		case OpEq:
			return BoolValue(cmp == 0), nil
		case OpNeq:
			return BoolValue(cmp != 0), nil
		case OpLt:
			return BoolValue(cmp < 0), nil
		case OpLte:
			return BoolValue(cmp <= 0), nil
		case OpGt:
			return BoolValue(cmp > 0), nil
		case OpGte:
			return BoolValue(cmp >= 0), nil
		}

	case OpAdd, OpSub, OpMul, OpDiv, OpMod:
		if lv.IsNullOrMissing() || rv.IsNullOrMissing() {
			return NullValue(), nil
		}
		if semantics == NullSemanticsMongo && (lv.Kind == KindDateTime || rv.Kind == KindDateTime) {
			toOffset := func(v Value) (int64, error) {
				switch v.Kind {
				case KindInt64:
					return v.I64, nil
				case KindFloat64:
					if math.IsNaN(v.F64) || math.IsInf(v.F64, 0) {
						return 0, errors.New("date arithmetic offset must be finite")
					}
					r := math.Round(v.F64)
					if r < math.MinInt64 || r >= 9223372036854775808.0 {
						return 0, errors.New("date arithmetic offset out of int64 range")
					}
					return int64(r), nil
				default:
					return 0, errors.New("date arithmetic requires numeric offset")
				}
			}
			addChecked := func(a, b int64) (int64, error) {
				if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
					return 0, errors.New("date arithmetic overflow")
				}
				return a + b, nil
			}
			subChecked := func(a, b int64) (int64, error) {
				if (b < 0 && a > math.MaxInt64+b) || (b > 0 && a < math.MinInt64+b) {
					return 0, errors.New("date arithmetic overflow")
				}
				return a - b, nil
			}
			switch ce.binOp {
			case OpAdd:
				if lv.Kind == KindDateTime && rv.Kind == KindDateTime {
					return Value{}, errors.New("can't $add two dates")
				}
				if lv.Kind == KindDateTime {
					off, err := toOffset(rv)
					if err != nil {
						return Value{}, err
					}
					res, err := addChecked(lv.I64, off)
					if err != nil {
						return Value{}, err
					}
					return DateTimeValue(res), nil
				}
				off, err := toOffset(lv)
				if err != nil {
					return Value{}, err
				}
				res, err := addChecked(rv.I64, off)
				if err != nil {
					return Value{}, err
				}
				return DateTimeValue(res), nil
			case OpSub:
				if lv.Kind == KindDateTime && rv.Kind == KindDateTime {
					res, err := subChecked(lv.I64, rv.I64)
					if err != nil {
						return Value{}, err
					}
					return Int64Value(res), nil
				}
				if lv.Kind == KindDateTime {
					off, err := toOffset(rv)
					if err != nil {
						return Value{}, err
					}
					res, err := subChecked(lv.I64, off)
					if err != nil {
						return Value{}, err
					}
					return DateTimeValue(res), nil
				}
				return Value{}, errors.New("can't $subtract a date from a number")
			default:
				return Value{}, errors.New("date operands are only supported for $add and $subtract")
			}
		}
		if lv.Kind == KindInt64 && rv.Kind == KindInt64 {
			a, b := lv.I64, rv.I64
			switch ce.binOp {
			case OpAdd:
				if semantics == NullSemanticsMongo && ((b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b)) {
					return Float64Value(float64(a) + float64(b)), nil
				}
				return Int64Value(a + b), nil
			case OpSub:
				if semantics == NullSemanticsMongo && ((b < 0 && a > math.MaxInt64+b) || (b > 0 && a < math.MinInt64+b)) {
					return Float64Value(float64(a) - float64(b)), nil
				}
				return Int64Value(a - b), nil
			case OpMul:
				if semantics == NullSemanticsMongo && a != 0 && b != 0 {
					if (a == math.MinInt64 && b == -1) || (b == math.MinInt64 && a == -1) || (a*b)/b != a {
						return Float64Value(float64(a) * float64(b)), nil
					}
				}
				return Int64Value(a * b), nil
			case OpDiv:
				if rv.I64 == 0 {
					if semantics == NullSemanticsMongo {
						return Value{}, errors.New("can't $divide by zero")
					}
					return NullValue(), nil
				}
				return Float64Value(float64(lv.I64) / float64(rv.I64)), nil
			case OpMod:
				if rv.I64 == 0 {
					if semantics == NullSemanticsMongo {
						return Value{}, errors.New("can't $mod by zero")
					}
					return NullValue(), nil
				}
				return Int64Value(lv.I64 % rv.I64), nil
			}
		}
		lf, lok := lv.AsFloat64()
		rf, rok := rv.AsFloat64()
		if !lok || !rok {
			if semantics == NullSemanticsMongo {
				return Value{}, fmt.Errorf("arithmetic operator %s requires numeric operands, got %s and %s", ce.binOp, lv.Kind, rv.Kind)
			}
			return NullValue(), nil
		}
		switch ce.binOp {
		case OpAdd:
			return Float64Value(lf + rf), nil
		case OpSub:
			return Float64Value(lf - rf), nil
		case OpMul:
			return Float64Value(lf * rf), nil
		case OpDiv:
			if rf == 0 {
				if semantics == NullSemanticsMongo {
					return Value{}, errors.New("can't $divide by zero")
				}
				return NullValue(), nil
			}
			return Float64Value(lf / rf), nil
		case OpMod:
			if rf == 0 {
				if semantics == NullSemanticsMongo {
					return Value{}, errors.New("can't $mod by zero")
				}
				return NullValue(), nil
			}
			return Float64Value(math.Mod(lf, rf)), nil
		}
	}
	return NullValue(), nil
}

func (ce *CompiledExpr) evalInList(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	v, err := ce.child.Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if len(ce.inList) == 0 {
		return BoolValue(ce.negated), nil
	}
	if semantics == NullSemanticsSQL && v.IsNullOrMissing() {
		return NullValue(), nil
	}
	matched := false
	if ce.matchArrayElem && v.Kind == KindArray {
		for _, elem := range v.Elems {
			for i := range ce.inList {
				if cmp, ok := CompareValues(elem, ce.inList[i], semantics); ok && cmp == 0 {
					matched = true
					break
				}
			}
			if matched {
				break
			}
		}
	}
	if !matched {
		for i := range ce.inList {
			cmp, ok := CompareValues(v, ce.inList[i], semantics)
			if ok && cmp == 0 {
				matched = true
				break
			}
		}
	}
	if matched {
		return BoolValue(!ce.negated), nil
	}
	if semantics == NullSemanticsSQL && ce.inHasNull {
		return NullValue(), nil
	}
	return BoolValue(ce.negated), nil
}

func (ce *CompiledExpr) evalLike(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	v, err := ce.child.Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if v.IsNullOrMissing() {
		if semantics == NullSemanticsSQL {
			return NullValue(), nil
		}
		return BoolValue(ce.negated), nil
	}
	if v.Kind != KindString && v.Kind != KindBytes {
		return BoolValue(ce.negated), nil
	}
	matched := matchSQLLike(v.Bytes, ce.patternBytes, ce.caseInsensitive)
	if ce.negated {
		matched = !matched
	}
	return BoolValue(matched), nil
}

// matchSQLLike implements zero-allocation SQL LIKE / ILIKE matching (% and _).
func matchSQLLike(str, pat []byte, foldCase bool) bool {
	si, pi := 0, 0
	starPat, starStr := -1, -1
	for si < len(str) {
		if pi < len(pat) && pat[pi] == '%' {
			starPat = pi
			pi++
			starStr = si
			continue
		}
		if pi < len(pat) && pat[pi] == '_' {
			_, sz := utf8.DecodeRune(str[si:])
			if sz == 0 {
				sz = 1
			}
			si += sz
			pi++
			continue
		}
		if pi < len(pat) {
			sr, ssz := utf8.DecodeRune(str[si:])
			pr, psz := utf8.DecodeRune(pat[pi:])
			if sr == pr || (foldCase && unicode.ToLower(sr) == unicode.ToLower(pr)) {
				si += ssz
				pi += psz
				continue
			}
		}
		if starPat >= 0 {
			_, sz := utf8.DecodeRune(str[starStr:])
			if sz == 0 {
				sz = 1
			}
			starStr += sz
			si = starStr
			pi = starPat + 1
			continue
		}
		return false
	}
	for pi < len(pat) && pat[pi] == '%' {
		pi++
	}
	return pi == len(pat)
}

func (ce *CompiledExpr) evalRegex(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	v, err := ce.child.Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if v.IsNullOrMissing() {
		if semantics == NullSemanticsSQL {
			return NullValue(), nil
		}
		return BoolValue(ce.negated), nil
	}
	if ce.matchArrayElem && v.Kind == KindArray {
		matched := false
		for _, elem := range v.Elems {
			if elem.Kind == KindString && ce.re.Match(elem.Bytes) {
				matched = true
				break
			}
		}
		if ce.negated {
			return BoolValue(!matched), nil
		}
		return BoolValue(matched), nil
	}
	if v.Kind != KindString && (semantics == NullSemanticsMongo || v.Kind != KindBytes) {
		return BoolValue(ce.negated), nil
	}
	matched := ce.re.Match(v.Bytes)
	if ce.negated {
		matched = !matched
	}
	return BoolValue(matched), nil
}

func (ce *CompiledExpr) evalFunc(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	switch ce.fn {
	case fnLower, fnUpper:
		if len(ce.args) != 1 {
			return NullValue(), nil
		}
		v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.IsNullOrMissing() {
			if semantics == NullSemanticsMongo {
				return StringBytesValue(nil), nil
			}
			return NullValue(), nil
		}
		if semantics == NullSemanticsMongo {
			switch v.Kind {
			case KindString:
			case KindInt64:
				v = StringValue(strconv.FormatInt(v.I64, 10))
			case KindFloat64:
				switch {
				case math.IsNaN(v.F64):
					v = StringValue("NaN")
				case math.IsInf(v.F64, 1):
					v = StringValue("Infinity")
				case math.IsInf(v.F64, -1):
					v = StringValue("-Infinity")
				default:
					v = StringValue(strconv.FormatFloat(v.F64, 'g', -1, 64))
				}
			case KindBool:
				if v.Bool {
					v = StringValue("true")
				} else {
					v = StringValue("false")
				}
			case KindObjectID:
				v = StringValue(hex.EncodeToString(v.Bytes))
			case KindDateTime:
				v = StringValue(time.UnixMilli(v.I64).UTC().Format("2006-01-02T15:04:05.000Z"))
			default:
				return Value{}, fmt.Errorf("cannot convert %s to string for case conversion", v.Kind)
			}
		} else if v.Kind != KindString && v.Kind != KindBytes {
			return NullValue(), nil
		}
		if len(v.Bytes) == 0 {
			return StringBytesValue(nil), nil
		}
		// Fast ASCII path into ByteArena (0 heap allocations).
		ascii := true
		for _, b := range v.Bytes {
			if b >= 0x80 {
				ascii = false
				break
			}
		}
		if ascii && arena != nil {
			dst, err := arena.Alloc(len(v.Bytes))
			if err != nil {
				return Value{}, err
			}
			if ce.fn == fnLower {
				for i, b := range v.Bytes {
					if b >= 'A' && b <= 'Z' {
						dst[i] = b + ('a' - 'A')
					} else {
						dst[i] = b
					}
				}
			} else {
				for i, b := range v.Bytes {
					if b >= 'a' && b <= 'z' {
						dst[i] = b - ('a' - 'A')
					} else {
						dst[i] = b
					}
				}
			}
			return StringBytesValue(dst), nil
		}
		var out []byte
		if ce.fn == fnLower {
			out = bytes.ToLower(v.Bytes)
		} else {
			out = bytes.ToUpper(v.Bytes)
		}
		if arena != nil {
			cp, err := arena.CopyBytes(out)
			if err != nil {
				return Value{}, err
			}
			return StringBytesValue(cp), nil
		}
		return StringBytesValue(out), nil

	case fnConcat:
		var total int
		var parts [16][]byte
		useStack := len(ce.args) <= len(parts)
		var dynParts [][]byte
		if !useStack {
			dynParts = make([][]byte, len(ce.args))
		}
		for i, a := range ce.args {
			v, err := a.Eval(tuple, meta, arena, semantics)
			if err != nil {
				return Value{}, err
			}
			if v.IsNullOrMissing() {
				if semantics == NullSemanticsSQL {
					return NullValue(), nil
				}
				continue
			}
			b, err := FormatValueString(v, arena)
			if err != nil {
				return Value{}, err
			}
			total += len(b)
			if useStack {
				parts[i] = b
			} else {
				dynParts[i] = b
			}
		}
		if total == 0 {
			return StringBytesValue(nil), nil
		}
		var dst []byte
		if arena != nil {
			var err error
			dst, err = arena.Alloc(total)
			if err != nil {
				return Value{}, err
			}
		} else {
			dst = make([]byte, total)
		}
		off := 0
		for i := range ce.args {
			var b []byte
			if useStack {
				b = parts[i]
			} else {
				b = dynParts[i]
			}
			off += copy(dst[off:], b)
		}
		return StringBytesValue(dst), nil

	case fnLength:
		if len(ce.args) != 1 {
			return NullValue(), nil
		}
		v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.IsNullOrMissing() {
			return NullValue(), nil
		}
		switch v.Kind {
		case KindString:
			return Int64Value(int64(utf8.RuneCount(v.Bytes))), nil
		case KindBytes:
			return Int64Value(int64(len(v.Bytes))), nil
		case KindArray:
			return Int64Value(int64(len(v.Elems))), nil
		default:
			return NullValue(), nil
		}

	case fnCoalesce:
		for _, a := range ce.args {
			v, err := a.Eval(tuple, meta, arena, semantics)
			if err != nil {
				return Value{}, err
			}
			if !v.IsNullOrMissing() {
				return v, nil
			}
		}
		return NullValue(), nil

	case fnNullIf:
		if len(ce.args) != 2 {
			return NullValue(), nil
		}
		a, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		b, err := ce.args[1].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if cmp, ok := CompareValues(a, b, semantics); ok && cmp == 0 {
			return NullValue(), nil
		}
		return a, nil

	case fnAbs:
		if len(ce.args) != 1 {
			return NullValue(), nil
		}
		v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		switch v.Kind {
		case KindInt64:
			if v.I64 < 0 {
				return Int64Value(-v.I64), nil
			}
			return v, nil
		case KindFloat64:
			return Float64Value(math.Abs(v.F64)), nil
		default:
			return NullValue(), nil
		}

	case fnRound:
		if len(ce.args) < 1 || len(ce.args) > 2 {
			return NullValue(), nil
		}
		v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		f, ok := v.AsFloat64()
		if !ok {
			return NullValue(), nil
		}
		digits := int64(0)
		if len(ce.args) == 2 {
			dv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
			if err != nil {
				return Value{}, err
			}
			if dv.Kind == KindInt64 {
				digits = dv.I64
			}
		}
		if digits == 0 {
			return Float64Value(math.Round(f)), nil
		}
		pow := math.Pow(10, float64(digits))
		return Float64Value(math.Round(f*pow) / pow), nil

	case fnCast:
		if len(ce.args) != 2 {
			return NullValue(), nil
		}
		v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.IsNullOrMissing() {
			return NullValue(), nil
		}
		tv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		target := strings.ToUpper(strings.TrimSpace(tv.AsStringUnsafe()))
		return evalCastValue(v, target, arena)

	case fnArrayLength:
		if len(ce.args) != 1 {
			return NullValue(), nil
		}
		v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.Kind != KindArray {
			return NullValue(), nil
		}
		return Int64Value(int64(len(v.Elems))), nil

	case fnMongoSize:
		if len(ce.args) != 1 {
			return Value{}, errors.New("$size requires exactly 1 argument")
		}
		v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.Kind != KindArray {
			return Value{}, fmt.Errorf("The argument to $size must be an array, but was of type: %s", v.Kind)
		}
		return Int64Value(int64(len(v.Elems))), nil

	case fnCond:
		if len(ce.args) != 3 {
			return NullValue(), nil
		}
		cond, err := ce.args[0].EvalBool(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if cond {
			return ce.args[1].Eval(tuple, meta, arena, semantics)
		}
		return ce.args[2].Eval(tuple, meta, arena, semantics)

	case fnCase:
		// CASE(when1, then1, when2, then2, ..., [else])
		n := len(ce.args)
		for i := 0; i+1 < n; i += 2 {
			cond, err := ce.args[i].EvalBool(tuple, meta, arena, semantics)
			if err != nil {
				return Value{}, err
			}
			if cond {
				return ce.args[i+1].Eval(tuple, meta, arena, semantics)
			}
		}
		if n%2 == 1 {
			return ce.args[n-1].Eval(tuple, meta, arena, semantics)
		}
		return NullValue(), nil

	case fnJSONExtract:
		if len(ce.args) != 2 {
			return NullValue(), nil
		}
		src, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if src.IsNullOrMissing() {
			return NullValue(), nil
		}
		path := ce.jsonPath
		if len(path) == 0 {
			pv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
			if err != nil {
				return Value{}, err
			}
			if pv.IsNullOrMissing() {
				return NullValue(), nil
			}
			path = parseJSONPathSegments(pv.AsString())
		}
		if src.Kind == KindObject || src.Kind == KindArray {
			res := traverseObjectPath(src, path)
			if res.Kind == KindMissing {
				return NullValue(), nil
			}
			return res, nil
		}
		if len(path) == 0 && (src.Kind == KindInt64 || src.Kind == KindFloat64 || src.Kind == KindBool) {
			return src, nil
		}
		if src.Kind != KindString && src.Kind != KindBytes {
			return NullValue(), nil
		}
		raw, dt, _, err := jsonparser.Get(src.Bytes, path...)
		if err != nil {
			return NullValue(), nil
		}
		return parseJSONParserValue(raw, dt, arena)

	case fnJSONText:
		if len(ce.args) != 1 {
			return NullValue(), nil
		}
		v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		switch v.Kind {
		case KindMissing, KindNull:
			return NullValue(), nil
		case KindString:
			return v, nil
		case KindBytes:
			return StringBytesValue(v.Bytes), nil
		case KindBool:
			if v.Bool {
				return StringValue("true"), nil
			}
			return StringValue("false"), nil
		case KindInt64:
			var tmp [24]byte
			b := strconv.AppendInt(tmp[:0], v.I64, 10)
			if arena == nil {
				return StringBytesValue(bytes.Clone(b)), nil
			}
			cp, err := arena.CopyBytes(b)
			if err != nil {
				return Value{}, err
			}
			return StringBytesValue(cp), nil
		case KindFloat64:
			var tmp [32]byte
			b := strconv.AppendFloat(tmp[:0], v.F64, 'g', -1, 64)
			if arena == nil {
				return StringBytesValue(bytes.Clone(b)), nil
			}
			cp, err := arena.CopyBytes(b)
			if err != nil {
				return Value{}, err
			}
			return StringBytesValue(cp), nil
		case KindArray, KindObject:
			b, err := json.Marshal(ValueToAny(v))
			if err != nil {
				return Value{}, err
			}
			if arena == nil {
				return StringBytesValue(bytes.Clone(b)), nil
			}
			cp, err := arena.CopyBytes(b)
			if err != nil {
				return Value{}, err
			}
			return StringBytesValue(cp), nil
		default:
			return NullValue(), nil
		}

	case fnMongoConcat:
		var buf []byte
		for _, a := range ce.args {
			v, err := a.Eval(tuple, meta, arena, semantics)
			if err != nil {
				return Value{}, err
			}
			if v.IsNullOrMissing() {
				return NullValue(), nil
			}
			if v.Kind != KindString {
				return Value{}, fmt.Errorf("%w: $concat only supports strings, not %s", ErrUnsupportedPlan, v.Kind)
			}
			buf = append(buf, v.Bytes...)
		}
		if arena != nil {
			cp, err := arena.CopyBytes(buf)
			if err != nil {
				return Value{}, err
			}
			return StringBytesValue(cp), nil
		}
		return StringBytesValue(buf), nil

	case fnMakeArray:
		elems := make([]Value, len(ce.args))
		for i, a := range ce.args {
			v, err := a.Eval(tuple, meta, arena, semantics)
			if err != nil {
				return Value{}, err
			}
			if v.Kind == KindMissing {
				v = NullValue()
			}
			elems[i] = v
		}
		return ArrayValue(elems), nil

	case fnMakeObject:
		kv := make([]Value, 0, len(ce.args))
		for i := 0; i+1 < len(ce.args); i += 2 {
			k, err := ce.args[i].Eval(tuple, meta, arena, semantics)
			if err != nil {
				return Value{}, err
			}
			v, err := ce.args[i+1].Eval(tuple, meta, arena, semantics)
			if err != nil {
				return Value{}, err
			}
			if v.Kind == KindMissing {
				continue
			}
			kv = append(kv, k, v)
		}
		return ObjectValue(kv), nil

	case fnMongoAggCmp:
		if len(ce.args) != 2 {
			return Int64Value(0), nil
		}
		lv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		rv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		return Int64Value(int64(compareMongoAggValues(lv, rv))), nil

	case fnMongoPath, fnMongoAggPath:
		if len(ce.args) != 2 {
			return MissingValue(), nil
		}
		var docVal Value
		var err error
		isRawDoc := ce.args[0].kind == ExprFieldRef && ce.args[0].slotIdx == specialSlotDoc
		isRawBSON := false
		if isRawDoc && meta.DocFormat == collections.DocumentFormatBSON && len(meta.Document) > 0 {
			docVal = BytesValue(meta.Document)
			isRawBSON = true
		} else {
			docVal, err = ce.args[0].Eval(tuple, meta, arena, semantics)
			if err != nil {
				return Value{}, err
			}
		}
		if docVal.IsNullOrMissing() {
			return MissingValue(), nil
		}
		pathParts := ce.jsonPath
		if len(pathParts) == 0 {
			pv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
			if err != nil {
				return Value{}, err
			}
			p := strings.TrimPrefix(pv.AsString(), "$.")
			p = strings.TrimPrefix(p, "$")
			if p == "" {
				return docVal, nil
			}
			pathParts = strings.Split(p, ".")
		}
		return evalMongoPathValue(docVal, pathParts, arena, ce.fn == fnMongoPath, isRawDoc, isRawBSON)

	case fnMeta:
		if len(ce.args) != 1 {
			return NullValue(), nil
		}
		kv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		switch strings.ToLower(kv.AsStringUnsafe()) {
		case "id", "_id":
			return StringBytesValue(meta.ID), nil
		case "score", "_score":
			if !meta.HasScore {
				return NullValue(), nil
			}
			return Float64Value(meta.Score), nil
		case "doc", "_doc":
			if len(meta.Document) == 0 {
				return NullValue(), nil
			}
			return BytesValue(meta.Document), nil
		default:
			return NullValue(), nil
		}
	}
	return NullValue(), nil
}

func evalCastValue(v Value, target string, arena *ByteArena) (Value, error) {
	switch target {
	case "INT", "INT64", "INTEGER", "BIGINT":
		switch v.Kind {
		case KindInt64:
			return v, nil
		case KindFloat64:
			return Int64Value(int64(v.F64)), nil
		case KindBool:
			if v.Bool {
				return Int64Value(1), nil
			}
			return Int64Value(0), nil
		case KindString:
			n, err := strconv.ParseInt(strings.TrimSpace(v.AsStringUnsafe()), 10, 64)
			if err != nil {
				return NullValue(), nil
			}
			return Int64Value(n), nil
		default:
			return NullValue(), nil
		}
	case "FLOAT", "FLOAT64", "DOUBLE", "REAL":
		switch v.Kind {
		case KindFloat64:
			return v, nil
		case KindInt64:
			return Float64Value(float64(v.I64)), nil
		case KindBool:
			if v.Bool {
				return Float64Value(1), nil
			}
			return Float64Value(0), nil
		case KindString:
			f, err := strconv.ParseFloat(strings.TrimSpace(v.AsStringUnsafe()), 64)
			if err != nil {
				return NullValue(), nil
			}
			return Float64Value(f), nil
		default:
			return NullValue(), nil
		}
	case "STRING", "TEXT", "VARCHAR":
		b, err := FormatValueString(v, arena)
		if err != nil {
			return Value{}, err
		}
		return StringBytesValue(b), nil
	case "BOOL", "BOOLEAN":
		switch v.Kind {
		case KindBool:
			return v, nil
		case KindInt64:
			return BoolValue(v.I64 != 0), nil
		case KindFloat64:
			return BoolValue(v.F64 != 0 && !math.IsNaN(v.F64)), nil
		case KindString:
			s := strings.ToLower(strings.TrimSpace(v.AsStringUnsafe()))
			return BoolValue(s == "true" || s == "1" || s == "t" || s == "yes"), nil
		default:
			return BoolValue(false), nil
		}
	default:
		return NullValue(), nil
	}
}

func parseJSONParserValue(raw []byte, dt jsonparser.ValueType, arena *ByteArena) (Value, error) {
	return parseJSONParserValueOpts(raw, dt, arena, false)
}

func parseExtJSONParserValue(raw []byte, dt jsonparser.ValueType, arena *ByteArena) (Value, error) {
	return parseJSONParserValueOpts(raw, dt, arena, true)
}

func parseJSONParserValueOpts(raw []byte, dt jsonparser.ValueType, arena *ByteArena, decodeExtJSON bool) (Value, error) {
	switch dt {
	case jsonparser.Null, jsonparser.NotExist:
		return NullValue(), nil
	case jsonparser.Boolean:
		b, err := jsonparser.ParseBoolean(raw)
		if err != nil {
			return NullValue(), nil
		}
		return BoolValue(b), nil
	case jsonparser.Number:
		if i64, err := jsonparser.ParseInt(raw); err == nil {
			return Int64Value(i64), nil
		}
		if f64, err := jsonparser.ParseFloat(raw); err == nil {
			return Float64Value(f64), nil
		}
		return NullValue(), nil
	case jsonparser.String:
		if bytes.IndexByte(raw, '\\') < 0 {
			return StringBytesValue(raw), nil
		}
		u, err := jsonparser.Unescape(raw, nil)
		if err != nil {
			return StringBytesValue(raw), nil
		}
		if arena != nil {
			cp, err := arena.CopyBytes(u)
			if err != nil {
				return Value{}, err
			}
			return StringBytesValue(cp), nil
		}
		return StringBytesValue(u), nil
	case jsonparser.Array:
		var elems []Value
		var recErr error
		_, parseErr := jsonparser.ArrayEach(raw, func(val []byte, vdt jsonparser.ValueType, _ int, err error) {
			if recErr != nil {
				return
			}
			if err != nil {
				recErr = err
				return
			}
			ev, perr := parseJSONParserValueOpts(val, vdt, arena, decodeExtJSON)
			if perr != nil {
				recErr = perr
				return
			}
			elems = append(elems, ev)
		})
		if recErr != nil {
			return Value{}, recErr
		}
		if parseErr != nil {
			return Value{}, parseErr
		}
		return ArrayValue(elems), nil
	case jsonparser.Object:
		var kv []Value
		err := jsonparser.ObjectEach(raw, func(key, val []byte, vdt jsonparser.ValueType, _ int) error {
			ev, perr := parseJSONParserValueOpts(val, vdt, arena, decodeExtJSON)
			if perr != nil {
				return perr
			}
			kv = append(kv, StringBytesValue(bytes.Clone(key)), ev)
			return nil
		})
		if err != nil {
			return Value{}, err
		}
		if decodeExtJSON && len(kv) == 2 && kv[0].Kind == KindString {
			switch string(kv[0].Bytes) {
			case "$numberInt", "$numberLong":
				if kv[1].Kind == KindString {
					if n, err := strconv.ParseInt(string(kv[1].Bytes), 10, 64); err == nil {
						return Int64Value(n), nil
					}
				}
			case "$numberDouble":
				if kv[1].Kind == KindString {
					if f, err := strconv.ParseFloat(string(kv[1].Bytes), 64); err == nil {
						return Float64Value(f), nil
					}
				}
			case "$oid":
				if kv[1].Kind == KindString && len(kv[1].Bytes) == 24 {
					var oid [12]byte
					if _, err := hex.Decode(oid[:], kv[1].Bytes); err == nil {
						return ObjectIDValue(oid), nil
					}
				}
			case "$date":
				if kv[1].Kind == KindInt64 {
					return DateTimeValue(kv[1].I64), nil
				}
			}
		}
		return ObjectValue(kv), nil
	default:
		return NullValue(), nil
	}
}

func evalMongoPathValue(docVal Value, parts []string, arena *ByteArena, flattenLeafArrays, isRawDoc, isRawBSON bool) (Value, error) {
	if len(parts) == 0 {
		return docVal, nil
	}
	switch docVal.Kind {
	case KindBytes:
		if !isRawDoc {
			return MissingValue(), nil
		}
		raw := docVal.Bytes
		if len(raw) == 0 {
			return MissingValue(), nil
		}
		if !isRawBSON {
			isBSONFramed := len(raw) >= 5 && raw[len(raw)-1] == 0 && int(binary.LittleEndian.Uint32(raw[:4])) == len(raw) && bson.Raw(raw).Validate() == nil
			if !isBSONFramed && (raw[0] == '{' || raw[0] == '[') {
				dt := jsonparser.Object
				if raw[0] == '[' {
					dt = jsonparser.Array
				}
				parsed, err := parseExtJSONParserValue(raw, dt, arena)
				if err != nil {
					return MissingValue(), nil
				}
				return evalMongoPathValue(parsed, parts, arena, flattenLeafArrays, false, false)
			}
		}
		var out []Value
		traversedArray := false
		foundLeaf := false
		if err := traverseBSONDocMongoPath(bsoncore.Document(raw), parts, arena, flattenLeafArrays, &out, &traversedArray, &foundLeaf); err != nil {
			return Value{}, err
		}
		if flattenLeafArrays && !foundLeaf {
			return MissingValue(), nil
		}
		if len(out) == 0 {
			if (!flattenLeafArrays && traversedArray) || (flattenLeafArrays && foundLeaf) {
				return ArrayValue(nil), nil
			}
			return MissingValue(), nil
		}
		if !traversedArray && len(out) == 1 {
			return out[0], nil
		}
		return ArrayValue(out), nil
	case KindObject, KindArray:
		var out []Value
		traversedArray := false
		foundLeaf := false
		traverseValueMongoPath(docVal, parts, flattenLeafArrays, &out, &traversedArray, &foundLeaf)
		if flattenLeafArrays && !foundLeaf {
			return MissingValue(), nil
		}
		if len(out) == 0 {
			if (!flattenLeafArrays && traversedArray) || (flattenLeafArrays && foundLeaf) {
				return ArrayValue(nil), nil
			}
			return MissingValue(), nil
		}
		if !traversedArray && len(out) == 1 {
			return out[0], nil
		}
		return ArrayValue(out), nil
	default:
		return MissingValue(), nil
	}
}

func parseNonNegArrayIndex(s string) (int, bool) {
	if len(s) == 0 {
		return 0, false
	}
	if len(s) > 1 && s[0] == '0' {
		return 0, false
	}
	n := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int(c-'0')
		if n < 0 {
			return 0, false
		}
	}
	return n, true
}

func appendMongoPathLeaf(v Value, traversedArray, flattenLeafArrays bool, out *[]Value, foundLeaf *bool) {
	*foundLeaf = true
	if traversedArray && flattenLeafArrays && v.Kind == KindArray {
		*out = append(*out, v.Elems...)
		return
	}
	*out = append(*out, v)
}

func traverseBSONDocMongoPath(doc bsoncore.Document, parts []string, arena *ByteArena, flattenLeafArrays bool, out *[]Value, traversedArray, foundLeaf *bool) error {
	if len(parts) == 0 {
		return nil
	}
	rv, err := doc.LookupErr(parts[0])
	if err != nil {
		if flattenLeafArrays && *traversedArray {
			*out = append(*out, MissingValue())
		}
		return nil
	}
	if len(parts) == 1 {
		qv, err := bsonCoreValueToQueryValue(rv, arena)
		if err != nil {
			return err
		}
		appendMongoPathLeaf(qv, *traversedArray, flattenLeafArrays, out, foundLeaf)
		return nil
	}
	rest := parts[1:]
	switch rv.Type {
	case bsoncore.TypeEmbeddedDocument:
		return traverseBSONDocMongoPath(rv.Document(), rest, arena, flattenLeafArrays, out, traversedArray, foundLeaf)
	case bsoncore.TypeArray:
		return traverseBSONArrayMongoPath(rv.Array(), rest, arena, flattenLeafArrays, out, traversedArray, foundLeaf)
	default:
		return nil
	}
}

func traverseBSONArrayMongoPath(arr bsoncore.Array, parts []string, arena *ByteArena, flattenLeafArrays bool, out *[]Value, traversedArray, foundLeaf *bool) error {
	if len(parts) == 0 {
		return nil
	}
	*traversedArray = true
	vals, err := arr.Values()
	if err != nil {
		return nil
	}
	if !flattenLeafArrays {
		for _, ev := range vals {
			var subOut []Value
			subTraversed := false
			subFound := false
			switch ev.Type {
			case bsoncore.TypeEmbeddedDocument:
				if err := traverseBSONDocMongoPath(ev.Document(), parts, arena, false, &subOut, &subTraversed, &subFound); err != nil {
					return err
				}
			default:
				continue
			}
			if subTraversed {
				*foundLeaf = true
				*out = append(*out, ArrayValue(subOut))
			} else if subFound {
				*foundLeaf = true
				*out = append(*out, subOut...)
			}
		}
		return nil
	}
	if idx, ok := parseNonNegArrayIndex(parts[0]); ok && idx < len(vals) {
		ev := vals[idx]
		if len(parts) == 1 {
			qv, err := bsonCoreValueToQueryValue(ev, arena)
			if err != nil {
				return err
			}
			appendMongoPathLeaf(qv, *traversedArray, flattenLeafArrays, out, foundLeaf)
		} else {
			rest := parts[1:]
			switch ev.Type {
			case bsoncore.TypeEmbeddedDocument:
				if err := traverseBSONDocMongoPath(ev.Document(), rest, arena, flattenLeafArrays, out, traversedArray, foundLeaf); err != nil {
					return err
				}
			case bsoncore.TypeArray:
				*traversedArray = true
				if err := traverseBSONArrayMongoPath(ev.Array(), rest, arena, flattenLeafArrays, out, traversedArray, foundLeaf); err != nil {
					return err
				}
			}
		}
	}
	for _, ev := range vals {
		if ev.Type == bsoncore.TypeEmbeddedDocument {
			*traversedArray = true
			if err := traverseBSONDocMongoPath(ev.Document(), parts, arena, flattenLeafArrays, out, traversedArray, foundLeaf); err != nil {
				return err
			}
		}
	}
	return nil
}

func traverseValueMongoPath(v Value, parts []string, flattenLeafArrays bool, out *[]Value, traversedArray, foundLeaf *bool) {
	if len(parts) == 0 {
		appendMongoPathLeaf(v, *traversedArray, flattenLeafArrays, out, foundLeaf)
		return
	}
	switch v.Kind {
	case KindObject:
		for i := 0; i+1 < len(v.Elems); i += 2 {
			if v.Elems[i].AsStringUnsafe() == parts[0] {
				traverseValueMongoPath(v.Elems[i+1], parts[1:], flattenLeafArrays, out, traversedArray, foundLeaf)
				return
			}
		}
		if flattenLeafArrays && *traversedArray {
			*out = append(*out, MissingValue())
		}
	case KindArray:
		*traversedArray = true
		if !flattenLeafArrays {
			for _, elem := range v.Elems {
				if elem.Kind != KindObject {
					continue
				}
				var subOut []Value
				subTraversed := false
				subFound := false
				traverseValueMongoPath(elem, parts, false, &subOut, &subTraversed, &subFound)
				if subTraversed {
					*foundLeaf = true
					*out = append(*out, ArrayValue(subOut))
				} else if subFound {
					*foundLeaf = true
					*out = append(*out, subOut...)
				}
			}
			return
		}
		if idx, ok := parseNonNegArrayIndex(parts[0]); ok && idx < len(v.Elems) {
			traverseValueMongoPath(v.Elems[idx], parts[1:], flattenLeafArrays, out, traversedArray, foundLeaf)
		}
		for _, elem := range v.Elems {
			if elem.Kind == KindObject {
				*traversedArray = true
				traverseValueMongoPath(elem, parts, flattenLeafArrays, out, traversedArray, foundLeaf)
			}
		}
	}
}

func compareMongoAggValues(a, b Value) int {
	if a.Kind == KindMissing || b.Kind == KindMissing {
		if a.Kind == KindMissing && b.Kind == KindMissing {
			return 0
		}
		if a.Kind == KindMissing {
			return -1
		}
		return 1
	}
	if a.Kind == KindArray && b.Kind == KindArray {
		n := len(a.Elems)
		if len(b.Elems) < n {
			n = len(b.Elems)
		}
		for i := 0; i < n; i++ {
			if c := compareMongoAggValues(a.Elems[i], b.Elems[i]); c != 0 {
				return c
			}
		}
		if len(a.Elems) < len(b.Elems) {
			return -1
		}
		if len(a.Elems) > len(b.Elems) {
			return 1
		}
		return 0
	}
	if a.Kind == KindObject && b.Kind == KindObject {
		n := len(a.Elems)
		if len(b.Elems) < n {
			n = len(b.Elems)
		}
		for i := 0; i+1 < n; i += 2 {
			ra := mongoAggTypeRank(a.Elems[i+1].Kind)
			rb := mongoAggTypeRank(b.Elems[i+1].Kind)
			if ra != rb {
				if ra < rb {
					return -1
				}
				return 1
			}
			if c := bytes.Compare(a.Elems[i].Bytes, b.Elems[i].Bytes); c != 0 {
				return c
			}
			if c := compareMongoAggValues(a.Elems[i+1], b.Elems[i+1]); c != 0 {
				return c
			}
		}
		if len(a.Elems) < len(b.Elems) {
			return -1
		}
		if len(a.Elems) > len(b.Elems) {
			return 1
		}
		return 0
	}
	c, _ := CompareValues(a, b, NullSemanticsMongo)
	return c
}

func mongoAggTypeRank(k ValueKind) int {
	if k == KindMissing {
		return 0
	}
	return int(bsonTypeRankWith(k, NullSemanticsMongo))
}
