package query

import (
	"bytes"
	"crypto/md5"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"net/netip"
	"regexp"
	"regexp/syntax"
	"strconv"
	"strings"
	"sync"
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
	OpIsDistinctFrom
	OpIsNotDistinctFrom
	OpConcat
	OpAnd
	OpOr
	OpBitAnd
	OpBitOr
	OpBitXor
	OpBitShiftLeft
	OpBitShiftRight
	OpPow
	OpRegexMatch
	OpRegexIMatch
	OpRegexNotMatch
	OpRegexNotIMatch
	OpTextSearchMatch
	OpJSONBContains
	OpJSONBContainedBy
	OpJSONBExists
	OpJSONBExistsAny
	OpJSONBExistsAll
	OpJSONBDeletePath
	OpJSONBConcat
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
	case OpIsDistinctFrom:
		return "IS DISTINCT FROM"
	case OpIsNotDistinctFrom:
		return "IS NOT DISTINCT FROM"
	case OpConcat:
		return "||"
	case OpAnd:
		return "AND"
	case OpOr:
		return "OR"
	case OpBitAnd:
		return "&"
	case OpBitOr:
		return "|"
	case OpBitXor:
		return "#"
	case OpBitShiftLeft:
		return "<<"
	case OpBitShiftRight:
		return ">>"
	case OpPow:
		return "^"
	case OpRegexMatch:
		return "~"
	case OpRegexIMatch:
		return "~*"
	case OpRegexNotMatch:
		return "!~"
	case OpRegexNotIMatch:
		return "!~*"
	case OpTextSearchMatch:
		return "@@"
	case OpJSONBContains:
		return "@>"
	case OpJSONBContainedBy:
		return "<@"
	case OpJSONBExists:
		return "?"
	case OpJSONBExistsAny:
		return "?|"
	case OpJSONBExistsAll:
		return "?&"
	case OpJSONBDeletePath:
		return "#-"
	case OpJSONBConcat:
		return "||"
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
	OpBitNot
)

// CustomScalarFunc evaluates a caller-supplied scalar function on pre-evaluated arguments.
type CustomScalarFunc func(args []Value) (Value, error)

// Expr is a logical expression AST node.
type Expr struct {
	Kind             ExprKind
	Path             string // ExprFieldRef
	Lit              Value  // ExprLiteral
	ParamIndex       int    // ExprParamRef (0-based)
	BinOp            BinaryOp
	Left             *Expr
	Right            *Expr
	UnOp             UnaryOp
	Child            *Expr
	List             []Value // ExprInList
	Negated          bool    // ExprInList, ExprLike, ExprRegex
	MatchArrayElem   bool    // when true (Mongo $match), scalar comparisons against KindArray use any-element semantics
	MongoTypeBracket bool    // when true (Mongo $match / scalar $elemMatch), range comparisons enforce MongoDB BSON type bracketing
	Pattern          string  // ExprLike, ExprRegex
	CaseInsensitive  bool    // ExprLike (ILike), ExprRegex
	FuncName         string  // ExprFunc
	Args             []*Expr // ExprFunc
	CustomFunc       CustomScalarFunc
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
func CallCustom(name string, fn CustomScalarFunc, args ...*Expr) *Expr {
	return &Expr{Kind: ExprFunc, FuncName: name, CustomFunc: fn, Args: args}
}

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
	fnRTrimSpaces
	fnArrayLength
	fnArraySubscript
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
	fnDateTrunc
	fnExtract
	fnRegexpReplace
	fnMongoType
	fnMongoMod
	fnMongoAll
	fnMongoElemMatch
	fnCeil
	fnFloor
	fnTrunc
	fnMod
	fnPower
	fnSqrt
	fnSign
	fnLn
	fnLog
	fnExp
	fnPi
	fnDegrees
	fnRadians
	fnSin
	fnCos
	fnTan
	fnDiv
	fnConcatWS
	fnLeft
	fnRight
	fnLPad
	fnRPad
	fnRepeat
	fnReverse
	fnReplace
	fnStrpos
	fnSplitPart
	fnInitcap
	fnBTrim
	fnLTrim
	fnRTrim
	fnAscii
	fnChr
	fnMD5
	fnOctetLength
	fnBitLength
	fnGreatest
	fnLeast
	fnVersion
	fnCurrentDatabase
	fnCurrentSchema
	fnCurrentUser
	fnSessionUser
	fnPgTypeof
	fnPgInputIsValid
	fnFormat
	fnWidthBucket
	fnToChar
	fnToDate
	fnToTimestamp
	fnToNumber
	fnRegexpMatches
	fnRegexpInstr
	fnJsonbSet
	fnJsonbInsert
	fnJsonbPathExists
	fnJsonbPathMatch
	fnJsonbPathQuery
	fnJsonbPathQueryFirst
	fnJsonbPathQueryArray
	fnSQLJSONExists
	fnSQLJSONValue
	fnSQLJSONQuery
	fnBoolEq
	fnBoolNe
	fnBoolLt
	fnBoolGt
	fnBoolLe
	fnBoolGe
	fnBoolContext
	fnGCD
	fnLCM
	fnQuoteLiteral
	fnQuoteNullable
	fnQuoteIdent
	fnDateBin
	fnPgSizeBytes
	fnArrayFill
	fnRegexpSubstr
	fnToTSVector
	fnToTSQuery
	fnPlainToTSQuery
	fnPhraseToTSQuery
	fnWebsearchToTSQuery
	fnFromUnixTimestamp64Micro
	fnToUnixTimestamp
	fnToHour
	fnDateDiff
	fnMakeDate
	fnMakeTime
	fnMakeTimestamp
	fnMakeTimestamptz
	fnMakeInterval
	fnRegexpCount
	fnGenRandomUUID
	fnFormatType
)

type dateTruncUnit uint8

const (
	dateUnitDynamic dateTruncUnit = iota
	dateUnitSecond
	dateUnitMinute
	dateUnitHour
	dateUnitDay
	dateUnitMonth
	dateUnitYear
	dateUnitMicrosecond
	dateUnitMillisecond
	dateUnitWeek
	dateUnitQuarter
	dateUnitDecade
	dateUnitCentury
	dateUnitMillennium
)

func parseDateTruncUnit(raw string) (dateTruncUnit, bool) {
	return parseDateTruncUnitW6(strings.ToLower(strings.TrimSpace(raw)))
}

type extractFieldKind uint8

const (
	extractFieldDynamic extractFieldKind = iota
	extractFieldYear
	extractFieldMonth
	extractFieldDay
	extractFieldHour
	extractFieldMinute
	extractFieldSecond
	extractFieldDOW
	extractFieldDOY
	extractFieldEpoch
	extractFieldJulian
	extractFieldMillennium
	extractFieldCentury
	extractFieldDecade
	extractFieldISOYear
	extractFieldISODOW
	extractFieldQuarter
	extractFieldWeek
	extractFieldMilliseconds
	extractFieldMicroseconds
	extractFieldTimezone
	extractFieldTimezoneHour
	extractFieldTimezoneMinute
)

func parseExtractField(raw string) (extractFieldKind, bool) {
	return parseExtractFieldW6(strings.ToLower(strings.TrimSpace(raw)))
}

func lookupFuncID(name string) (funcID, bool) {
	switch strings.ToUpper(strings.TrimSpace(name)) {
	case "LOWER":
		return fnLower, true
	case "UPPER":
		return fnUpper, true
	case "CONCAT":
		return fnConcat, true
	case "LENGTH", "CHAR_LENGTH", "CHARACTER_LENGTH", "STRLEN":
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
	case "RTRIM_SPACES":
		return fnRTrimSpaces, true
	case "ARRAY_LENGTH":
		return fnArrayLength, true
	case "ARRAY_SUBSCRIPT":
		return fnArraySubscript, true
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
	case "DATE_TRUNC":
		return fnDateTrunc, true
	case "EXTRACT":
		return fnExtract, true
	case "REGEXP_REPLACE":
		return fnRegexpReplace, true
	case "MONGO_TYPE":
		return fnMongoType, true
	case "MONGO_MOD":
		return fnMongoMod, true
	case "MONGO_ALL":
		return fnMongoAll, true
	case "MONGO_ELEM_MATCH":
		return fnMongoElemMatch, true
	case "CEIL", "CEILING":
		return fnCeil, true
	case "FLOOR":
		return fnFloor, true
	case "TRUNC":
		return fnTrunc, true
	case "MOD":
		return fnMod, true
	case "POWER", "POW":
		return fnPower, true
	case "SQRT":
		return fnSqrt, true
	case "SIGN":
		return fnSign, true
	case "LN":
		return fnLn, true
	case "LOG":
		return fnLog, true
	case "EXP":
		return fnExp, true
	case "PI":
		return fnPi, true
	case "DEGREES":
		return fnDegrees, true
	case "RADIANS":
		return fnRadians, true
	case "SIN":
		return fnSin, true
	case "COS":
		return fnCos, true
	case "TAN":
		return fnTan, true
	case "DIV", "INTDIV":
		return fnDiv, true
	case "CONCAT_WS":
		return fnConcatWS, true
	case "LEFT":
		return fnLeft, true
	case "RIGHT":
		return fnRight, true
	case "LPAD":
		return fnLPad, true
	case "RPAD":
		return fnRPad, true
	case "REPEAT":
		return fnRepeat, true
	case "REVERSE":
		return fnReverse, true
	case "REPLACE":
		return fnReplace, true
	case "STRPOS":
		return fnStrpos, true
	case "SPLIT_PART":
		return fnSplitPart, true
	case "INITCAP":
		return fnInitcap, true
	case "BTRIM":
		return fnBTrim, true
	case "LTRIM":
		return fnLTrim, true
	case "RTRIM":
		return fnRTrim, true
	case "ASCII":
		return fnAscii, true
	case "CHR":
		return fnChr, true
	case "MD5":
		return fnMD5, true
	case "OCTET_LENGTH":
		return fnOctetLength, true
	case "BIT_LENGTH":
		return fnBitLength, true
	case "GREATEST":
		return fnGreatest, true
	case "LEAST":
		return fnLeast, true
	case "VERSION":
		return fnVersion, true
	case "CURRENT_DATABASE":
		return fnCurrentDatabase, true
	case "CURRENT_SCHEMA":
		return fnCurrentSchema, true
	case "CURRENT_USER":
		return fnCurrentUser, true
	case "SESSION_USER":
		return fnSessionUser, true
	case "PG_TYPEOF":
		return fnPgTypeof, true
	case "PG_INPUT_IS_VALID":
		return fnPgInputIsValid, true
	case "FORMAT":
		return fnFormat, true
	case "WIDTH_BUCKET":
		return fnWidthBucket, true
	case "TO_CHAR":
		return fnToChar, true
	case "TO_DATE":
		return fnToDate, true
	case "TO_TIMESTAMP":
		return fnToTimestamp, true
	case "TO_NUMBER":
		return fnToNumber, true
	case "REGEXP_MATCHES":
		return fnRegexpMatches, true
	case "REGEXP_INSTR":
		return fnRegexpInstr, true
	case "JSONB_SET":
		return fnJsonbSet, true
	case "JSONB_INSERT":
		return fnJsonbInsert, true
	case "JSONB_PATH_EXISTS", "JSONB_PATH_EXISTS_TZ":
		return fnJsonbPathExists, true
	case "JSONB_PATH_MATCH", "JSONB_PATH_MATCH_TZ":
		return fnJsonbPathMatch, true
	case "JSONB_PATH_QUERY", "JSONB_PATH_QUERY_TZ":
		return fnJsonbPathQuery, true
	case "JSONB_PATH_QUERY_FIRST", "JSONB_PATH_QUERY_FIRST_TZ":
		return fnJsonbPathQueryFirst, true
	case "JSONB_PATH_QUERY_ARRAY", "JSONB_PATH_QUERY_ARRAY_TZ":
		return fnJsonbPathQueryArray, true
	case "JSON_EXISTS":
		return fnSQLJSONExists, true
	case "JSON_VALUE":
		return fnSQLJSONValue, true
	case "JSON_QUERY":
		return fnSQLJSONQuery, true
	case "BOOLEQ":
		return fnBoolEq, true
	case "BOOLNE":
		return fnBoolNe, true
	case "BOOLLT":
		return fnBoolLt, true
	case "BOOLGT":
		return fnBoolGt, true
	case "BOOLLE":
		return fnBoolLe, true
	case "BOOLGE":
		return fnBoolGe, true
	case "__PG_BOOL_CTX":
		return fnBoolContext, true
	case "GCD":
		return fnGCD, true
	case "LCM":
		return fnLCM, true
	case "QUOTE_LITERAL":
		return fnQuoteLiteral, true
	case "QUOTE_NULLABLE":
		return fnQuoteNullable, true
	case "QUOTE_IDENT":
		return fnQuoteIdent, true
	case "DATE_BIN":
		return fnDateBin, true
	case "PG_SIZE_BYTES":
		return fnPgSizeBytes, true
	case "ARRAY_FILL":
		return fnArrayFill, true
	case "REGEXP_SUBSTR":
		return fnRegexpSubstr, true
	case "TO_TSVECTOR":
		return fnToTSVector, true
	case "TO_TSQUERY":
		return fnToTSQuery, true
	case "PLAINTO_TSQUERY":
		return fnPlainToTSQuery, true
	case "PHRASETO_TSQUERY":
		return fnPhraseToTSQuery, true
	case "WEBSEARCH_TO_TSQUERY":
		return fnWebsearchToTSQuery, true
	case "FROMUNIXTIMESTAMP64MICRO", "FROM_UNIX_TIMESTAMP64_MICRO":
		return fnFromUnixTimestamp64Micro, true
	case "TOUNIXTIMESTAMP", "TO_UNIX_TIMESTAMP":
		return fnToUnixTimestamp, true
	case "TOHOUR", "TO_HOUR":
		return fnToHour, true
	case "DATE_DIFF", "DATEDIFF":
		return fnDateDiff, true
	case "MAKE_DATE":
		return fnMakeDate, true
	case "MAKE_TIME":
		return fnMakeTime, true
	case "MAKE_TIMESTAMP":
		return fnMakeTimestamp, true
	case "MAKE_TIMESTAMPTZ":
		return fnMakeTimestamptz, true
	case "MAKE_INTERVAL":
		return fnMakeInterval, true
	case "REGEXP_COUNT":
		return fnRegexpCount, true
	case "GEN_RANDOM_UUID":
		return fnGenRandomUUID, true
	case "FORMAT_TYPE":
		return fnFormatType, true
	default:
		return 0, false
	}
}

// CompiledExpr is a pre-resolved, allocation-free expression evaluation DAG.
type CompiledExpr struct {
	kind                ExprKind
	slotIdx             int      // resolved integer slot index for ExprFieldRef (-1 = _id, -2 = _score, -3 = _doc)
	subPath             []string // optional dotted sub-path traversed inside a KindObject slot
	lit                 Value
	binOp               BinaryOp
	left                *CompiledExpr
	right               *CompiledExpr
	unOp                UnaryOp
	child               *CompiledExpr
	inList              []Value
	inHasNull           bool
	negated             bool
	matchArrayElem      bool
	mongoTypeBracket    bool
	patternBytes        []byte
	caseInsensitive     bool
	likeFast            likeFastKind
	likeNeedle          []byte
	re                  *regexp.Regexp
	regexPattern        string
	reMode              regexpMatchMode
	fn                  funcID
	customFunc          CustomScalarFunc
	args                []*CompiledExpr
	jsonPath            []string          // pre-split path for JSON_EXTRACT when constant
	dateUnit            dateTruncUnit     // pre-parsed unit for DATE_TRUNC when constant
	extractField        extractFieldKind  // pre-parsed field for EXTRACT when constant
	replBytes           []byte            // pre-translated replacement bytes for REGEXP_REPLACE when constant
	hasConstRepl        bool              // true when replBytes is pre-translated from a constant literal
	fastURLHostExtract  bool              // true for exact Q28 ^https?://(?:www\.)?([^/]+)/.*$ -> \1 fast path
	mongoTypeMask       uint32            // pre-parsed BSON type bitmask for MONGO_TYPE
	mongoRawSegs        []string          // pre-normalized path segments for raw BSON evaluation ($type, $mod, $elemMatch)
	mongoRawFromDoc     bool              // true when mongoRawSegs originated from MONGO_PATH(_doc, ...)
	modDivisor          int64             // pre-parsed divisor for MONGO_MOD
	modRemainder        int64             // pre-parsed remainder for MONGO_MOD
	hasConstMod         bool              // true when modDivisor/modRemainder are constant
	mongoModScalarOnly  bool              // true when MONGO_MOD must not descend into array elements
	mongoElemDocOnly    bool              // true when MONGO_ELEM_MATCH requires KindObject elements
	mongoElemNeedsTuple bool              // true when scalar-mode raw BSON MONGO_ELEM_MATCH predicate reads tuple slot 0
	mongoElemKeyTree    *elemMatchKeyNode // referenced $elem path tree for doc-mode raw BSON MONGO_ELEM_MATCH (nil = all)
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
		ce := &CompiledExpr{kind: ExprBinary, binOp: e.BinOp, left: l, right: r, matchArrayElem: e.MatchArrayElem, mongoTypeBracket: e.MongoTypeBracket}
		switch e.BinOp {
		case OpRegexMatch, OpRegexIMatch, OpRegexNotMatch, OpRegexNotIMatch:
			if r.kind == ExprLiteral && !r.lit.IsNullOrMissing() && !(l.kind == ExprLiteral && l.lit.IsNullOrMissing()) {
				if r.lit.Kind != KindString && r.lit.Kind != KindBytes {
					return nil, fmt.Errorf("%w: regex operator %s requires string pattern, got %s", ErrUnsupportedPlan, e.BinOp, r.lit.Kind)
				}
				ci := e.BinOp == OpRegexIMatch || e.BinOp == OpRegexNotIMatch
				re, err := compileBoundedRegex(StringBytesValue(r.lit.Bytes).AsStringUnsafe(), ci)
				if err != nil {
					return nil, fmt.Errorf("%w: %v", ErrUnsupportedPlan, err)
				}
				ce.re = re
			}
		}
		return ce, nil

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
		pat := []byte(e.Pattern)
		fastKind, needle := classifyLikePattern(pat, e.CaseInsensitive)
		return &CompiledExpr{
			kind:            ExprLike,
			child:           c,
			patternBytes:    pat,
			caseInsensitive: e.CaseInsensitive,
			likeFast:        fastKind,
			likeNeedle:      needle,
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
		var mongoRawSegs []string
		var mongoRawFromDoc bool
		if e.MatchArrayElem {
			mongoRawSegs, mongoRawFromDoc = extractMongoRawTarget(e.Child, c)
		}
		return &CompiledExpr{
			kind:            ExprRegex,
			child:           c,
			re:              re,
			regexPattern:    e.Pattern,
			caseInsensitive: e.CaseInsensitive,
			negated:         e.Negated,
			matchArrayElem:  e.MatchArrayElem,
			mongoRawSegs:    mongoRawSegs,
			mongoRawFromDoc: mongoRawFromDoc,
		}, nil

	case ExprFunc:
		if e.CustomFunc != nil {
			args := make([]*CompiledExpr, len(e.Args))
			for i, a := range e.Args {
				if a == nil {
					return nil, fmt.Errorf("%w: function %q argument %d is nil", ErrUnsupportedPlan, e.FuncName, i)
				}
				ca, err := CompileExpr(a, resolveSlot, params)
				if err != nil {
					return nil, err
				}
				args[i] = ca
			}
			return &CompiledExpr{kind: ExprFunc, customFunc: e.CustomFunc, args: args}, nil
		}
		fid, ok := lookupFuncID(e.FuncName)
		if !ok {
			return nil, fmt.Errorf("%w: unsupported function %q", ErrUnsupportedPlan, e.FuncName)
		}
		if fid == fnMongoElemMatch {
			if len(e.Args) < 2 || len(e.Args) > 3 || e.Args[0] == nil || e.Args[1] == nil {
				return nil, fmt.Errorf("%w: MONGO_ELEM_MATCH requires 2 or 3 non-nil arguments", ErrUnsupportedPlan)
			}
			arrArg, err := CompileExpr(e.Args[0], resolveSlot, params)
			if err != nil {
				return nil, err
			}
			elemResolveSlot := func(path string) int {
				if path == "$elem" {
					return 0
				}
				return -1
			}
			predArg, err := CompileExpr(e.Args[1], elemResolveSlot, params)
			if err != nil {
				return nil, err
			}
			docOnly := false
			args := []*CompiledExpr{arrArg, predArg}
			if len(e.Args) == 3 {
				if e.Args[2] == nil {
					return nil, fmt.Errorf("%w: MONGO_ELEM_MATCH mode argument must be a boolean literal", ErrUnsupportedPlan)
				}
				docArg, err := CompileExpr(e.Args[2], resolveSlot, params)
				if err != nil {
					return nil, err
				}
				if docArg == nil || docArg.kind != ExprLiteral || docArg.lit.Kind != KindBool {
					return nil, fmt.Errorf("%w: MONGO_ELEM_MATCH mode argument must be a boolean literal", ErrUnsupportedPlan)
				}
				docOnly = docArg.lit.Bool
				args = append(args, docArg)
			}
			rawSegs, fromDoc := extractMongoRawTarget(e.Args[0], arrArg)
			var elemKeyTree *elemMatchKeyNode
			elemNeedsTuple := false
			if docOnly {
				tree, allKeys := collectElemMatchReferencedPaths(e.Args[1])
				if !allKeys {
					elemKeyTree = tree
				}
			} else {
				elemNeedsTuple = compiledExprUsesSlot0(predArg)
			}
			return &CompiledExpr{
				kind:                ExprFunc,
				fn:                  fid,
				args:                args,
				mongoElemDocOnly:    docOnly,
				mongoElemNeedsTuple: elemNeedsTuple,
				mongoRawSegs:        rawSegs,
				mongoRawFromDoc:     fromDoc,
				mongoElemKeyTree:    elemKeyTree,
			}, nil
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
		switch fid {
		case fnJSONExtract:
			if len(args) == 2 && args[1].kind == ExprLiteral && args[1].lit.Kind == KindString {
				ce.jsonPath = parseJSONPathSegments(args[1].lit.AsString())
			}
		case fnMongoPath, fnMongoAggPath:
			if len(args) == 2 && args[1].kind == ExprLiteral && args[1].lit.Kind == KindString {
				p := strings.TrimPrefix(args[1].lit.AsString(), "$.")
				p = strings.TrimPrefix(p, "$")
				if p != "" {
					ce.jsonPath = strings.Split(p, ".")
				}
			}
		case fnDateTrunc:
			if len(args) != 2 {
				return nil, fmt.Errorf("%w: DATE_TRUNC requires 2 arguments", ErrUnsupportedPlan)
			}
			if args[0].kind == ExprLiteral && !args[0].lit.IsNullOrMissing() {
				if args[0].lit.Kind != KindString && args[0].lit.Kind != KindBytes {
					return nil, fmt.Errorf("%w: DATE_TRUNC unit must be a string", ErrUnsupportedPlan)
				}
				u, ok := parseDateTruncUnit(args[0].lit.AsStringUnsafe())
				if !ok {
					return nil, fmt.Errorf("%w: DATE_TRUNC unsupported unit %q", ErrUnsupportedPlan, args[0].lit.AsString())
				}
				ce.dateUnit = u
			}
		case fnExtract:
			if len(args) != 2 {
				return nil, fmt.Errorf("%w: EXTRACT requires 2 arguments", ErrUnsupportedPlan)
			}
			if args[0].kind == ExprLiteral && !args[0].lit.IsNullOrMissing() {
				if args[0].lit.Kind != KindString && args[0].lit.Kind != KindBytes {
					return nil, fmt.Errorf("%w: EXTRACT field must be a string", ErrUnsupportedPlan)
				}
				f, ok := parseExtractField(args[0].lit.AsStringUnsafe())
				if !ok {
					return nil, fmt.Errorf("%w: EXTRACT unsupported field %q", ErrUnsupportedPlan, args[0].lit.AsString())
				}
				ce.extractField = f
			}
		case fnFromUnixTimestamp64Micro:
			if len(args) != 1 {
				return nil, fmt.Errorf("%w: FROMUNIXTIMESTAMP64MICRO requires 1 argument", ErrUnsupportedPlan)
			}
		case fnToUnixTimestamp:
			if len(args) != 1 {
				return nil, fmt.Errorf("%w: TOUNIXTIMESTAMP requires 1 argument", ErrUnsupportedPlan)
			}
		case fnToHour:
			if len(args) != 1 {
				return nil, fmt.Errorf("%w: TOHOUR requires 1 argument", ErrUnsupportedPlan)
			}
		case fnDateDiff:
			if len(args) != 3 {
				return nil, fmt.Errorf("%w: DATE_DIFF requires 3 arguments", ErrUnsupportedPlan)
			}
		case fnMongoType:
			if len(args) != 2 || args[0] == nil || args[1] == nil {
				return nil, fmt.Errorf("%w: MONGO_TYPE requires 2 non-nil arguments", ErrUnsupportedPlan)
			}
			if args[1].kind == ExprLiteral {
				mask, err := parseMongoTypeMaskValue(args[1].lit)
				if err != nil {
					return nil, err
				}
				ce.mongoTypeMask = mask
			}
			ce.mongoRawSegs, ce.mongoRawFromDoc = extractMongoRawTarget(e.Args[0], args[0])
		case fnMongoMod:
			if len(args) < 3 || len(args) > 4 || args[0] == nil || args[1] == nil || args[2] == nil {
				return nil, fmt.Errorf("%w: MONGO_MOD requires 3 or 4 non-nil arguments", ErrUnsupportedPlan)
			}
			if len(args) == 4 {
				if args[3] == nil || args[3].kind != ExprLiteral || args[3].lit.Kind != KindBool {
					return nil, fmt.Errorf("%w: MONGO_MOD scalarOnly argument must be a boolean literal", ErrUnsupportedPlan)
				}
				ce.mongoModScalarOnly = args[3].lit.Bool
			}
			if args[1].kind == ExprLiteral && args[2].kind == ExprLiteral {
				div, ok := truncateValueToInt64(args[1].lit)
				if !ok || div == 0 {
					return nil, fmt.Errorf("%w: MONGO_MOD divisor must be a non-zero finite number", ErrUnsupportedPlan)
				}
				rem, ok := truncateValueToInt64(args[2].lit)
				if !ok {
					return nil, fmt.Errorf("%w: MONGO_MOD remainder must be a finite number", ErrUnsupportedPlan)
				}
				ce.modDivisor = div
				ce.modRemainder = rem
				ce.hasConstMod = true
			}
			ce.mongoRawSegs, ce.mongoRawFromDoc = extractMongoRawTarget(e.Args[0], args[0])
		case fnMongoAll:
			if len(args) != 2 || args[0] == nil || args[1] == nil {
				return nil, fmt.Errorf("%w: MONGO_ALL requires 2 non-nil arguments", ErrUnsupportedPlan)
			}
			if args[1].kind == ExprLiteral {
				if args[1].lit.Kind != KindArray {
					return nil, fmt.Errorf("%w: MONGO_ALL second argument must be an array", ErrUnsupportedPlan)
				}
				if args[1].lit.Elems == nil {
					ce.inList = []Value{}
				} else {
					ce.inList = args[1].lit.Elems
				}
			}
			ce.mongoRawSegs, ce.mongoRawFromDoc = extractMongoRawTarget(e.Args[0], args[0])
		case fnRegexpReplace:
			if len(args) != 3 {
				return nil, fmt.Errorf("%w: REGEXP_REPLACE requires 3 arguments", ErrUnsupportedPlan)
			}
			if args[1].kind == ExprLiteral && !args[1].lit.IsNullOrMissing() {
				if args[1].lit.Kind != KindString && args[1].lit.Kind != KindBytes {
					return nil, fmt.Errorf("%w: REGEXP_REPLACE pattern must be a string", ErrUnsupportedPlan)
				}
				pat := args[1].lit.AsString()
				re, err := regexp.Compile(pat)
				if err != nil {
					return nil, fmt.Errorf("%w: REGEXP_REPLACE invalid regex %q: %v", ErrUnsupportedPlan, pat, err)
				}
				ce.re = re
				ce.reMode = classifyRegexpMode(pat)
			}
			if args[2].kind == ExprLiteral && !args[2].lit.IsNullOrMissing() {
				if args[2].lit.Kind == KindString || args[2].lit.Kind == KindBytes {
					ce.replBytes = []byte(translateSQLRegexpRepl(args[2].lit.AsString()))
					ce.hasConstRepl = true
				}
			}
			if ce.re != nil && ce.hasConstRepl && isClickBenchURLHostRegexp(args[1].lit.AsString(), ce.replBytes) {
				ce.fastURLHostExtract = true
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
	case KindUint64:
		return v.U64 != 0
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
	if ce.unOp == OpExists && ce.child != nil && ce.child.kind == ExprFunc && ce.child.fn == fnMongoPath {
		_, found, err := ce.child.evalMongoPathWithFound(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		return BoolValue(found), nil
	}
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
			if v.I64 == math.MinInt64 {
				return Uint64Value(uint64(1) << 63), nil
			}
			return Int64Value(-v.I64), nil
		case KindUint64:
			if v.U64 <= math.MaxInt64 {
				return Int64Value(-int64(v.U64)), nil
			}
			if v.U64 == uint64(1)<<63 {
				return Int64Value(math.MinInt64), nil
			}
			return Float64Value(-float64(v.U64)), nil
		case KindFloat64:
			return Float64Value(-v.F64), nil
		default:
			return NullValue(), nil
		}
	case OpBitNot:
		if v.IsNullOrMissing() {
			return NullValue(), nil
		}
		switch v.Kind {
		case KindInt64:
			return Int64Value(^v.I64), nil
		case KindUint64:
			return Uint64Value(^v.U64), nil
		default:
			return Value{}, fmt.Errorf("bitwise NOT requires integer operand, got %s", v.Kind)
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
		if (ce.matchArrayElem || ce.mongoTypeBracket) && (ce.binOp == OpLt || ce.binOp == OpLte || ce.binOp == OpGt || ce.binOp == OpGte) {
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

	case OpIsDistinctFrom, OpIsNotDistinctFrom:
		lNull := lv.IsNullOrMissing()
		rNull := rv.IsNullOrMissing()
		var eq bool
		switch {
		case lNull && rNull:
			eq = true
		case lNull != rNull:
			eq = false
		default:
			cmp, ok := CompareValues(lv, rv, semantics)
			eq = ok && cmp == 0
		}
		if ce.binOp == OpIsNotDistinctFrom {
			return BoolValue(eq), nil
		}
		return BoolValue(!eq), nil

	case OpConcat:
		if lv.IsNullOrMissing() || rv.IsNullOrMissing() {
			return NullValue(), nil
		}
		lb, err := FormatValueString(lv, arena)
		if err != nil {
			return Value{}, err
		}
		rb, err := FormatValueString(rv, arena)
		if err != nil {
			return Value{}, err
		}
		total := len(lb) + len(rb)
		if total == 0 {
			return StringBytesValue(nil), nil
		}
		var dst []byte
		if arena != nil {
			dst, err = arena.Alloc(total)
			if err != nil {
				return Value{}, err
			}
		} else {
			dst = make([]byte, total)
		}
		copy(dst, lb)
		copy(dst[len(lb):], rb)
		return StringBytesValue(dst), nil

	case OpAdd, OpSub, OpMul, OpDiv, OpMod:
		if lv.IsNullOrMissing() || rv.IsNullOrMissing() {
			return NullValue(), nil
		}
		if semantics == NullSemanticsSQL {
			if lv.Kind == KindDateTime {
				lv = Int64Value(lv.I64)
			}
			if rv.Kind == KindDateTime {
				rv = Int64Value(rv.I64)
			}
		}
		if semantics == NullSemanticsMongo && (lv.Kind == KindDateTime || rv.Kind == KindDateTime) {
			toOffset := func(v Value) (int64, error) {
				switch v.Kind {
				case KindInt64:
					return v.I64, nil
				case KindUint64:
					if v.U64 > math.MaxInt64 {
						return 0, errors.New("date arithmetic offset out of int64 range")
					}
					return int64(v.U64), nil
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
				if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
					if semantics == NullSemanticsMongo {
						return Float64Value(float64(a) + float64(b)), nil
					}
					if b > 0 {
						return Uint64Value(uint64(a) + uint64(b)), nil
					}
					return Value{}, errors.New("bigint out of range")
				}
				return Int64Value(a + b), nil
			case OpSub:
				if (b < 0 && a > math.MaxInt64+b) || (b > 0 && a < math.MinInt64+b) {
					if semantics == NullSemanticsMongo {
						return Float64Value(float64(a) - float64(b)), nil
					}
					if b < 0 {
						return Uint64Value(uint64(a) - uint64(b)), nil
					}
					return Value{}, errors.New("bigint out of range")
				}
				return Int64Value(a - b), nil
			case OpMul:
				if a != 0 && b != 0 {
					if (a == math.MinInt64 && b == -1) || (b == math.MinInt64 && a == -1) || (a*b)/b != a {
						if semantics == NullSemanticsMongo {
							return Float64Value(float64(a) * float64(b)), nil
						}
						negA, magA := intOrUintSignMag(lv)
						negB, magB := intOrUintSignMag(rv)
						hi, lo := bits.Mul64(magA, magB)
						if hi != 0 {
							return Value{}, errors.New("bigint out of range")
						}
						if negA != negB {
							if lo == 1<<63 {
								return Int64Value(math.MinInt64), nil
							}
							if lo > 1<<63 {
								return Value{}, errors.New("bigint out of range")
							}
							return Int64Value(-int64(lo)), nil
						}
						if lo <= math.MaxInt64 {
							return Int64Value(int64(lo)), nil
						}
						return Uint64Value(lo), nil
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
		if (lv.Kind == KindInt64 || lv.Kind == KindUint64) && (rv.Kind == KindInt64 || rv.Kind == KindUint64) {
			return evalUnsignedOrMixedIntBinary(ce.binOp, lv, rv, semantics)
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

	case OpBitAnd, OpBitOr, OpBitXor, OpBitShiftLeft, OpBitShiftRight:
		if lv.IsNullOrMissing() || rv.IsNullOrMissing() {
			return NullValue(), nil
		}
		return evalBitwiseBinary(ce.binOp, lv, rv)

	case OpPow:
		if lv.IsNullOrMissing() || rv.IsNullOrMissing() {
			return NullValue(), nil
		}
		fa, okA := lv.AsFloat64()
		fb, okB := rv.AsFloat64()
		if !okA || !okB {
			return NullValue(), nil
		}
		if fa == 0 && fb < 0 {
			return Value{}, errors.New("zero raised to a negative power is undefined")
		}
		if fa < 0 && !math.IsNaN(fb) && !math.IsInf(fb, 0) && math.Trunc(fb) != fb {
			return Value{}, errors.New("a negative number raised to a non-integer power yields a complex result")
		}
		return Float64Value(math.Pow(fa, fb)), nil

	case OpRegexMatch, OpRegexIMatch, OpRegexNotMatch, OpRegexNotIMatch:
		if lv.IsNullOrMissing() || rv.IsNullOrMissing() {
			return NullValue(), nil
		}
		if lv.Kind != KindString && lv.Kind != KindBytes {
			return Value{}, fmt.Errorf("regex operator %s requires string left operand, got %s", ce.binOp, lv.Kind)
		}
		re := ce.re
		if re == nil {
			if rv.Kind != KindString && rv.Kind != KindBytes {
				return Value{}, fmt.Errorf("regex operator %s requires string pattern, got %s", ce.binOp, rv.Kind)
			}
			ci := ce.binOp == OpRegexIMatch || ce.binOp == OpRegexNotIMatch
			var err error
			re, err = compileBoundedRegex(StringBytesValue(rv.Bytes).AsStringUnsafe(), ci)
			if err != nil {
				return Value{}, err
			}
		}
		matched := re.MatchString(StringBytesValue(lv.Bytes).AsStringUnsafe())
		if ce.binOp == OpRegexNotMatch || ce.binOp == OpRegexNotIMatch {
			matched = !matched
		}
		return BoolValue(matched), nil

	case OpTextSearchMatch:
		return evalTextSearchMatch(lv, rv, arena)

	case OpJSONBContains, OpJSONBContainedBy, OpJSONBExists, OpJSONBExistsAny, OpJSONBExistsAll, OpJSONBDeletePath, OpJSONBConcat:
		return evalJSONBBinaryOp(ce.binOp, lv, rv, arena)
	}
	return NullValue(), nil
}

const maxRegexPatternBytes = 4096

func compileBoundedRegex(pat string, caseInsensitive bool) (*regexp.Regexp, error) {
	if len(pat) > maxRegexPatternBytes {
		return nil, fmt.Errorf("regex pattern length %d exceeds maximum %d bytes", len(pat), maxRegexPatternBytes)
	}
	// PostgreSQL POSIX regex operators default to non-newline-sensitive matching
	// where '.' matches '\n' (RE2 '(?s)') unless overridden by inline flags.
	prefix := "(?s)"
	if caseInsensitive {
		prefix = "(?is)"
	}
	re, err := regexp.Compile(prefix + pat)
	if err != nil {
		return nil, fmt.Errorf("invalid regex pattern: %w", err)
	}
	return re, nil
}

func evalBitwiseBinary(op BinaryOp, lv, rv Value) (Value, error) {
	if (lv.Kind != KindInt64 && lv.Kind != KindUint64) || (rv.Kind != KindInt64 && rv.Kind != KindUint64) {
		return Value{}, fmt.Errorf("bitwise operator %s requires integer operands, got %s and %s", op, lv.Kind, rv.Kind)
	}
	if op == OpBitShiftLeft || op == OpBitShiftRight {
		var shift uint
		switch rv.Kind {
		case KindInt64:
			if rv.I64 < 0 || rv.I64 >= 64 {
				return Value{}, fmt.Errorf("bitwise shift count %d out of range [0, 63]", rv.I64)
			}
			shift = uint(rv.I64)
		case KindUint64:
			if rv.U64 >= 64 {
				return Value{}, fmt.Errorf("bitwise shift count %d out of range [0, 63]", rv.U64)
			}
			shift = uint(rv.U64)
		}
		if lv.Kind == KindInt64 {
			if op == OpBitShiftLeft {
				return Int64Value(lv.I64 << shift), nil
			}
			return Int64Value(lv.I64 >> shift), nil
		}
		if op == OpBitShiftLeft {
			return Uint64Value(lv.U64 << shift), nil
		}
		return Uint64Value(lv.U64 >> shift), nil
	}
	if lv.Kind == KindInt64 && rv.Kind == KindInt64 {
		switch op {
		case OpBitAnd:
			return Int64Value(lv.I64 & rv.I64), nil
		case OpBitOr:
			return Int64Value(lv.I64 | rv.I64), nil
		case OpBitXor:
			return Int64Value(lv.I64 ^ rv.I64), nil
		}
	}
	var lu, ru uint64
	if lv.Kind == KindUint64 {
		lu = lv.U64
	} else {
		lu = uint64(lv.I64)
	}
	if rv.Kind == KindUint64 {
		ru = rv.U64
	} else {
		ru = uint64(rv.I64)
	}
	switch op {
	case OpBitAnd:
		return Uint64Value(lu & ru), nil
	case OpBitOr:
		return Uint64Value(lu | ru), nil
	case OpBitXor:
		return Uint64Value(lu ^ ru), nil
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
	var matched bool
	switch ce.likeFast {
	case likeFastMatchAll:
		matched = true
	case likeFastExact:
		matched = bytes.Equal(v.Bytes, ce.likeNeedle)
	case likeFastPrefix:
		matched = bytes.HasPrefix(v.Bytes, ce.likeNeedle)
	case likeFastSuffix:
		matched = bytes.HasSuffix(v.Bytes, ce.likeNeedle)
	case likeFastContains:
		matched = bytes.Contains(v.Bytes, ce.likeNeedle)
	default:
		matched = matchSQLLike(v.Bytes, ce.patternBytes, ce.caseInsensitive)
	}
	if ce.negated {
		matched = !matched
	}
	return BoolValue(matched), nil
}

type likeFastKind uint8

const (
	likeFastGeneral likeFastKind = iota
	likeFastMatchAll
	likeFastExact
	likeFastPrefix
	likeFastSuffix
	likeFastContains
)

func classifyLikePattern(pat []byte, foldCase bool) (likeFastKind, []byte) {
	if foldCase {
		return likeFastGeneral, nil
	}
	// Strip leading and trailing '%' runs.
	leadWild := false
	start := 0
	for start < len(pat) && pat[start] == '%' {
		leadWild = true
		start++
	}
	if start == len(pat) {
		if leadWild {
			return likeFastMatchAll, nil
		}
		return likeFastExact, nil
	}
	trailWild := false
	end := len(pat)
	for end > start && pat[end-1] == '%' {
		trailWild = true
		end--
	}
	mid := pat[start:end]
	for _, b := range mid {
		if b == '%' || b == '_' {
			return likeFastGeneral, nil
		}
	}
	switch {
	case leadWild && trailWild:
		return likeFastContains, mid
	case leadWild:
		return likeFastSuffix, mid
	case trailWild:
		return likeFastPrefix, mid
	default:
		return likeFastExact, mid
	}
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
	if ce.matchArrayElem && len(ce.mongoRawSegs) > 0 && meta.DocFormat == collections.DocumentFormatBSON && len(meta.Document) > 0 {
		return rawBSONSegmentsMatchRegex(bsoncore.Document(meta.Document), ce.mongoRawSegs, ce.re, ce.regexPattern, ce.caseInsensitive, ce.negated, semantics), nil
	}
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
	if ce.customFunc != nil {
		var stackArgs [4]Value
		var args []Value
		if len(ce.args) <= len(stackArgs) {
			args = stackArgs[:len(ce.args)]
		} else {
			args = make([]Value, len(ce.args))
		}
		for i, a := range ce.args {
			v, err := a.Eval(tuple, meta, arena, semantics)
			if err != nil {
				return Value{}, err
			}
			args[i] = v
		}
		return ce.customFunc(args)
	}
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
			case KindUint64:
				v = StringValue(strconv.FormatUint(v.U64, 10))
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
				continue
			}
			b, err := FormatValueString(v, arena)
			if err != nil {
				return Value{}, err
			}
			if len(b) > maxScalarStringBytes-total {
				return Value{}, fmt.Errorf("concat result exceeds maximum length of %d bytes", maxScalarStringBytes)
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
		if a.IsNullOrMissing() {
			return NullValue(), nil
		}
		b, err := ce.args[1].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if b.IsNullOrMissing() {
			return a, nil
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
			if v.I64 == math.MinInt64 {
				return Uint64Value(uint64(1) << 63), nil
			}
			if v.I64 < 0 {
				return Int64Value(-v.I64), nil
			}
			return v, nil
		case KindUint64:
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
		if v.IsNullOrMissing() {
			return NullValue(), nil
		}
		digits := int64(0)
		if len(ce.args) == 2 {
			dv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
			if err != nil {
				return Value{}, err
			}
			if dv.IsNullOrMissing() {
				return NullValue(), nil
			}
			d, ok := scalarValueAsInt64(dv)
			if !ok {
				return NullValue(), nil
			}
			digits = d
		}
		if v.Kind == KindInt64 || v.Kind == KindUint64 {
			return scalarIntRoundOrTrunc(v, digits, true), nil
		}
		f, ok := v.AsFloat64()
		if !ok {
			return NullValue(), nil
		}
		return Float64Value(scalarRoundOrTrunc(f, digits, math.Round)), nil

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
		return EvalCastValue(v, target, arena)

	case fnRTrimSpaces:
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
		if v.Kind == KindString {
			return StringBytesValue(bytes.TrimRight(v.Bytes, " ")), nil
		}
		return v, nil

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

	case fnArraySubscript:
		if len(ce.args) != 2 {
			return NullValue(), nil
		}
		arr, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		idx, err := ce.args[1].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		return EvalArraySubscript(arr, idx)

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
		if len(path) == 0 && (src.Kind == KindInt64 || src.Kind == KindUint64 || src.Kind == KindFloat64 || src.Kind == KindBool) {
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
		case KindUint64:
			var tmp [24]byte
			b := strconv.AppendUint(tmp[:0], v.U64, 10)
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
		v, _, err := ce.evalMongoPathWithFound(tuple, meta, arena, semantics)
		return v, err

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

	case fnDateTrunc:
		return ce.evalDateTrunc(tuple, meta, arena, semantics)

	case fnExtract:
		return ce.evalExtract(tuple, meta, arena, semantics)

	case fnRegexpReplace:
		return ce.evalRegexpReplace(tuple, meta, arena, semantics)

	case fnMongoType:
		return ce.evalMongoType(tuple, meta, arena, semantics)

	case fnMongoMod:
		return ce.evalMongoMod(tuple, meta, arena, semantics)

	case fnMongoAll:
		return ce.evalMongoAll(tuple, meta, arena, semantics)

	case fnMongoElemMatch:
		return ce.evalMongoElemMatch(tuple, meta, arena, semantics)

	case fnCeil, fnFloor, fnTrunc, fnMod, fnPower, fnSqrt, fnSign, fnLn, fnLog,
		fnExp, fnPi, fnDegrees, fnRadians, fnSin, fnCos, fnTan, fnDiv:
		return ce.evalPGMathFunc(tuple, meta, arena, semantics)

	case fnConcatWS, fnLeft, fnRight, fnLPad, fnRPad, fnRepeat, fnReverse,
		fnReplace, fnStrpos, fnSplitPart, fnInitcap, fnBTrim, fnLTrim, fnRTrim,
		fnAscii, fnChr, fnMD5, fnOctetLength, fnBitLength:
		return ce.evalPGStringFunc(tuple, meta, arena, semantics)

	case fnGreatest, fnLeast:
		return ce.evalPGGreatestLeast(tuple, meta, arena, semantics)

	case fnVersion, fnCurrentDatabase, fnCurrentSchema, fnCurrentUser, fnSessionUser, fnPgTypeof:
		return ce.evalPGSessionFunc(tuple, meta, arena, semantics)

	case fnPgInputIsValid, fnFormat, fnWidthBucket, fnToChar, fnToDate, fnToTimestamp,
		fnToNumber, fnRegexpMatches, fnRegexpInstr, fnJsonbSet, fnJsonbInsert,
		fnJsonbPathExists, fnJsonbPathMatch, fnJsonbPathQuery, fnJsonbPathQueryFirst, fnJsonbPathQueryArray,
		fnBoolEq, fnBoolNe, fnBoolLt, fnBoolGt, fnBoolLe, fnBoolGe, fnBoolContext,
		fnGCD, fnLCM, fnQuoteLiteral, fnQuoteNullable, fnQuoteIdent,
		fnDateBin, fnPgSizeBytes, fnArrayFill, fnRegexpSubstr:
		return ce.evalPGWave3Func(tuple, meta, arena, semantics)

	case fnSQLJSONExists, fnSQLJSONValue, fnSQLJSONQuery:
		return ce.evalSQLJSONFunc(tuple, meta, arena, semantics, ce.fn)

	case fnToTSVector, fnToTSQuery, fnPlainToTSQuery, fnPhraseToTSQuery, fnWebsearchToTSQuery:
		return ce.evalPGFTSFunc(tuple, meta, arena, semantics)

	case fnMakeDate, fnMakeTime, fnMakeTimestamp, fnMakeTimestamptz, fnMakeInterval,
		fnRegexpCount, fnGenRandomUUID, fnFormatType:
		return ce.evalPGWave7Func(tuple, meta, arena, semantics)

	case fnFromUnixTimestamp64Micro:
		v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.IsNullOrMissing() {
			return NullValue(), nil
		}
		if iv, ok := scalarValueAsInt64(v); ok {
			return MicroTimestampValue(iv), nil
		}
		return NullValue(), nil

	case fnToUnixTimestamp:
		v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.IsNullOrMissing() {
			return NullValue(), nil
		}
		if v.Kind == KindInt64 {
			if v.tsUnit == tsUnitMicro {
				const secUS = int64(1_000_000)
				sec := v.I64 / secUS
				if v.I64 < 0 && v.I64%secUS != 0 {
					sec--
				}
				return Int64Value(sec), nil
			}
			return Int64Value(v.I64), nil
		}
		if t, ok := parseTimestampValue(v); ok {
			return Int64Value(t.UTC().Unix()), nil
		}
		return NullValue(), nil

	case fnToHour:
		return ce.evalToHour(tuple, meta, arena, semantics)

	case fnDateDiff:
		return ce.evalDateDiff(tuple, meta, arena, semantics)
	}
	return NullValue(), nil
}

const maxScalarStringBytes = 10 << 20 // 10 MiB

func scalarValueAsInt64(v Value) (int64, bool) {
	switch v.Kind {
	case KindInt64:
		return v.I64, true
	case KindUint64:
		if v.U64 <= math.MaxInt64 {
			return int64(v.U64), true
		}
		return 0, false
	case KindFloat64:
		if math.IsNaN(v.F64) || math.IsInf(v.F64, 0) || v.F64 < math.MinInt64 || v.F64 >= 9223372036854775808.0 {
			return 0, false
		}
		return int64(v.F64), true
	default:
		return 0, false
	}
}

// scalarValueAsString returns a read-only zero-copy string view of v for
// transient scalar evaluation. Callers must copy any returned substring via
// scalarStringResult or arena.Alloc rather than retaining the view past Eval.
func scalarValueAsString(v Value, arena *ByteArena) (string, bool, error) {
	if v.IsNullOrMissing() {
		return "", false, nil
	}
	if v.Kind == KindString || v.Kind == KindBytes {
		return StringBytesValue(v.Bytes).AsStringUnsafe(), true, nil
	}
	b, err := FormatValueString(v, arena)
	if err != nil {
		return "", false, err
	}
	return StringBytesValue(b).AsStringUnsafe(), true, nil
}

func scalarStringResult(s string, arena *ByteArena) (Value, error) {
	if len(s) == 0 {
		return StringBytesValue(nil), nil
	}
	if len(s) > maxScalarStringBytes {
		return Value{}, fmt.Errorf("string result length %d exceeds maximum %d bytes", len(s), maxScalarStringBytes)
	}
	if arena != nil {
		cp, err := arena.CopyString(s)
		if err != nil {
			return Value{}, err
		}
		return StringBytesValue(cp), nil
	}
	return StringValue(s), nil
}

func scalarRoundOrTrunc(f float64, digits int64, fn func(float64) float64) float64 {
	if math.IsNaN(f) || math.IsInf(f, 0) || digits == 0 {
		return fn(f)
	}
	// Smallest positive float64 subnormal is ~4.94e-324; beyond 325 decimal places
	// every representable float64 is already exact.
	if digits > 325 {
		return f
	}
	// MaxFloat64 (~1.798e308) < 0.5 * 10^309, so every finite float64
	// rounds and truncates to 0 for digits <= -309 (and 10^309 overflows).
	if digits <= -309 {
		return 0
	}
	if digits > 0 {
		if digits <= 308 {
			pow := math.Pow(10, float64(digits))
			scaled := f * pow
			if math.IsInf(scaled, 0) {
				return f
			}
			return fn(scaled) / pow
		}
		// Staged scaling for subnormal precision (309..325) so 10^digits never overflows.
		d1 := digits / 2
		d2 := digits - d1
		p1 := math.Pow(10, float64(d1))
		p2 := math.Pow(10, float64(d2))
		s1 := f * p1
		if math.IsInf(s1, 0) {
			return f
		}
		s2 := s1 * p2
		if math.IsInf(s2, 0) {
			return f
		}
		return (fn(s2) / p2) / p1
	}
	pow := math.Pow(10, float64(-digits))
	return fn(f/pow) * pow
}

const (
	degPerRad = 180.0 / math.Pi
	radPerDeg = math.Pi / 180.0
)

func scalarIntRoundOrTrunc(v Value, digits int64, roundHalfAway bool) Value {
	if digits >= 0 {
		return v
	}
	neg, mag := intOrUintSignMag(v)
	// 10^20 > math.MaxUint64, and even MaxUint64 < 5*10^19, so any |digits| >= 20 yields 0.
	if digits <= -20 {
		return Int64Value(0)
	}
	var pow10 uint64 = 1
	for i := int64(0); i < -digits; i++ {
		pow10 *= 10
	}
	rem := mag % pow10
	q := mag - rem
	if roundHalfAway && rem >= pow10/2 {
		if q > math.MaxUint64-pow10 {
			f, _ := v.AsFloat64()
			return Float64Value(scalarRoundOrTrunc(f, digits, math.Round))
		}
		q += pow10
	}
	if q == 0 {
		return Int64Value(0)
	}
	if neg {
		f, _ := v.AsFloat64()
		if roundHalfAway {
			return signedNegMagnitudeValue(q, scalarRoundOrTrunc(f, digits, math.Round))
		}
		return signedNegMagnitudeValue(q, scalarRoundOrTrunc(f, digits, math.Trunc))
	}
	return nonNegMagnitudeValue(q)
}

func (ce *CompiledExpr) evalPGMathFunc(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	switch ce.fn {
	case fnPi:
		if len(ce.args) != 0 {
			return Value{}, fmt.Errorf("pi() takes no arguments")
		}
		return Float64Value(math.Pi), nil

	case fnCeil, fnFloor:
		if len(ce.args) != 1 {
			return Value{}, fmt.Errorf("ceil/floor requires 1 argument")
		}
		v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.IsNullOrMissing() {
			return NullValue(), nil
		}
		if v.Kind == KindInt64 || v.Kind == KindUint64 {
			return v, nil
		}
		f, ok := v.AsFloat64()
		if !ok {
			return NullValue(), nil
		}
		if ce.fn == fnCeil {
			return Float64Value(math.Ceil(f)), nil
		}
		return Float64Value(math.Floor(f)), nil

	case fnTrunc:
		if len(ce.args) < 1 || len(ce.args) > 2 {
			return Value{}, fmt.Errorf("trunc requires 1 or 2 arguments")
		}
		v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.IsNullOrMissing() {
			return NullValue(), nil
		}
		digits := int64(0)
		if len(ce.args) == 2 {
			dv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
			if err != nil {
				return Value{}, err
			}
			if dv.IsNullOrMissing() {
				return NullValue(), nil
			}
			d, ok := scalarValueAsInt64(dv)
			if !ok {
				return NullValue(), nil
			}
			digits = d
		}
		if v.Kind == KindInt64 || v.Kind == KindUint64 {
			return scalarIntRoundOrTrunc(v, digits, false), nil
		}
		f, ok := v.AsFloat64()
		if !ok {
			return NullValue(), nil
		}
		return Float64Value(scalarRoundOrTrunc(f, digits, math.Trunc)), nil

	case fnMod:
		if len(ce.args) != 2 {
			return Value{}, fmt.Errorf("mod requires 2 arguments")
		}
		a, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if a.IsNullOrMissing() {
			return NullValue(), nil
		}
		b, err := ce.args[1].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if b.IsNullOrMissing() {
			return NullValue(), nil
		}
		if (a.Kind == KindInt64 || a.Kind == KindUint64) && (b.Kind == KindInt64 || b.Kind == KindUint64) {
			if (b.Kind == KindInt64 && b.I64 == 0) || (b.Kind == KindUint64 && b.U64 == 0) {
				return Value{}, errors.New("division by zero")
			}
			if a.Kind == KindInt64 && b.Kind == KindInt64 {
				if a.I64 == math.MinInt64 && b.I64 == -1 {
					return Int64Value(0), nil
				}
				return Int64Value(a.I64 % b.I64), nil
			}
			return evalUnsignedOrMixedIntBinary(OpMod, a, b, semantics)
		}
		fa, okA := a.AsFloat64()
		fb, okB := b.AsFloat64()
		if !okA || !okB {
			return NullValue(), nil
		}
		if fb == 0 {
			return Value{}, errors.New("division by zero")
		}
		return Float64Value(math.Mod(fa, fb)), nil

	case fnDiv:
		if len(ce.args) != 2 {
			return Value{}, fmt.Errorf("div requires 2 arguments")
		}
		a, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if a.IsNullOrMissing() {
			return NullValue(), nil
		}
		b, err := ce.args[1].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if b.IsNullOrMissing() {
			return NullValue(), nil
		}
		if (a.Kind == KindInt64 || a.Kind == KindUint64) && (b.Kind == KindInt64 || b.Kind == KindUint64) {
			negA, magA := intOrUintSignMag(a)
			negB, magB := intOrUintSignMag(b)
			if magB == 0 {
				return Value{}, errors.New("division by zero")
			}
			q := magA / magB
			if q == 0 {
				return Int64Value(0), nil
			}
			if negA != negB {
				if q == uint64(1)<<63 {
					return Int64Value(math.MinInt64), nil
				}
				if q < uint64(1)<<63 {
					return Int64Value(-int64(q)), nil
				}
				return Value{}, errors.New("bigint out of range")
			}
			if a.Kind == KindInt64 && b.Kind == KindInt64 && q == uint64(1)<<63 {
				return Value{}, errors.New("bigint out of range")
			}
			return nonNegMagnitudeValue(q), nil
		}
		fa, okA := a.AsFloat64()
		fb, okB := b.AsFloat64()
		if !okA || !okB {
			return NullValue(), nil
		}
		if fb == 0 {
			return Value{}, errors.New("division by zero")
		}
		q := math.Trunc(fa / fb)
		if !math.IsNaN(q) && !math.IsInf(q, 0) && q >= math.MinInt64 && q < 9223372036854775808.0 {
			return Int64Value(int64(q)), nil
		}
		return Float64Value(q), nil

	case fnPower:
		if len(ce.args) != 2 {
			return Value{}, fmt.Errorf("power requires 2 arguments")
		}
		a, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if a.IsNullOrMissing() {
			return NullValue(), nil
		}
		b, err := ce.args[1].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if b.IsNullOrMissing() {
			return NullValue(), nil
		}
		fa, okA := a.AsFloat64()
		fb, okB := b.AsFloat64()
		if !okA || !okB {
			return NullValue(), nil
		}
		if fa == 0 && fb < 0 {
			return Value{}, errors.New("zero raised to a negative power is undefined")
		}
		if fa < 0 && !math.IsNaN(fb) && !math.IsInf(fb, 0) && math.Trunc(fb) != fb {
			return Value{}, errors.New("a negative number raised to a non-integer power yields a complex result")
		}
		return Float64Value(math.Pow(fa, fb)), nil

	case fnSqrt:
		if len(ce.args) != 1 {
			return Value{}, fmt.Errorf("sqrt requires 1 argument")
		}
		v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.IsNullOrMissing() {
			return NullValue(), nil
		}
		f, ok := v.AsFloat64()
		if !ok {
			return NullValue(), nil
		}
		if f < 0 {
			return Value{}, errors.New("cannot take square root of a negative number")
		}
		return Float64Value(math.Sqrt(f)), nil

	case fnSign:
		if len(ce.args) != 1 {
			return Value{}, fmt.Errorf("sign requires 1 argument")
		}
		v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.IsNullOrMissing() {
			return NullValue(), nil
		}
		switch v.Kind {
		case KindInt64:
			if v.I64 < 0 {
				return Int64Value(-1), nil
			}
			if v.I64 > 0 {
				return Int64Value(1), nil
			}
			return Int64Value(0), nil
		case KindUint64:
			if v.U64 > 0 {
				return Int64Value(1), nil
			}
			return Int64Value(0), nil
		case KindFloat64:
			if math.IsNaN(v.F64) {
				return Float64Value(v.F64), nil
			}
			if v.F64 < 0 {
				return Float64Value(-1), nil
			}
			if v.F64 > 0 {
				return Float64Value(1), nil
			}
			return Float64Value(0), nil
		default:
			return NullValue(), nil
		}

	case fnLn:
		if len(ce.args) != 1 {
			return Value{}, fmt.Errorf("ln requires 1 argument")
		}
		v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.IsNullOrMissing() {
			return NullValue(), nil
		}
		f, ok := v.AsFloat64()
		if !ok {
			return NullValue(), nil
		}
		if f == 0 {
			return Value{}, errors.New("cannot take logarithm of zero")
		}
		if f < 0 {
			return Value{}, errors.New("cannot take logarithm of a negative number")
		}
		return Float64Value(math.Log(f)), nil

	case fnLog:
		if len(ce.args) < 1 || len(ce.args) > 2 {
			return Value{}, fmt.Errorf("log requires 1 or 2 arguments")
		}
		if len(ce.args) == 1 {
			v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
			if err != nil {
				return Value{}, err
			}
			if v.IsNullOrMissing() {
				return NullValue(), nil
			}
			f, ok := v.AsFloat64()
			if !ok {
				return NullValue(), nil
			}
			if f == 0 {
				return Value{}, errors.New("cannot take logarithm of zero")
			}
			if f < 0 {
				return Value{}, errors.New("cannot take logarithm of a negative number")
			}
			return Float64Value(math.Log10(f)), nil
		}
		bv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if bv.IsNullOrMissing() {
			return NullValue(), nil
		}
		xv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if xv.IsNullOrMissing() {
			return NullValue(), nil
		}
		fb, okB := bv.AsFloat64()
		fx, okX := xv.AsFloat64()
		if !okB || !okX {
			return NullValue(), nil
		}
		if fb == 0 || fx == 0 {
			return Value{}, errors.New("cannot take logarithm of zero")
		}
		if fb < 0 || fx < 0 {
			return Value{}, errors.New("cannot take logarithm of a negative number")
		}
		if fb == 1 {
			return Value{}, errors.New("division by zero")
		}
		return Float64Value(math.Log(fx) / math.Log(fb)), nil

	case fnExp, fnDegrees, fnRadians, fnSin, fnCos, fnTan:
		if len(ce.args) != 1 {
			return Value{}, fmt.Errorf("math function requires 1 argument")
		}
		v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.IsNullOrMissing() {
			return NullValue(), nil
		}
		f, ok := v.AsFloat64()
		if !ok {
			return NullValue(), nil
		}
		switch ce.fn {
		case fnExp:
			return Float64Value(math.Exp(f)), nil
		case fnDegrees:
			return Float64Value(f * degPerRad), nil
		case fnRadians:
			return Float64Value(f * radPerDeg), nil
		case fnSin:
			return Float64Value(math.Sin(f)), nil
		case fnCos:
			return Float64Value(math.Cos(f)), nil
		case fnTan:
			return Float64Value(math.Tan(f)), nil
		}
	}
	return NullValue(), nil
}

func (ce *CompiledExpr) evalPGStringFunc(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	switch ce.fn {
	case fnConcatWS:
		if len(ce.args) < 1 {
			return Value{}, fmt.Errorf("concat_ws requires at least 1 argument")
		}
		sepVal, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if sepVal.IsNullOrMissing() {
			return NullValue(), nil
		}
		sep, err := FormatValueString(sepVal, arena)
		if err != nil {
			return Value{}, err
		}
		var parts [][]byte
		total := 0
		for _, a := range ce.args[1:] {
			v, err := a.Eval(tuple, meta, arena, semantics)
			if err != nil {
				return Value{}, err
			}
			if v.IsNullOrMissing() {
				continue
			}
			b, err := FormatValueString(v, arena)
			if err != nil {
				return Value{}, err
			}
			add := len(b)
			if len(parts) > 0 {
				add += len(sep)
			}
			if add > maxScalarStringBytes-total {
				return Value{}, fmt.Errorf("concat_ws result exceeds maximum length of %d bytes", maxScalarStringBytes)
			}
			total += add
			parts = append(parts, b)
		}
		if total == 0 {
			return StringBytesValue(nil), nil
		}
		var dst []byte
		if arena != nil {
			dst, err = arena.Alloc(total)
			if err != nil {
				return Value{}, err
			}
		} else {
			dst = make([]byte, total)
		}
		off := 0
		for i, p := range parts {
			if i > 0 && len(sep) > 0 {
				off += copy(dst[off:], sep)
			}
			off += copy(dst[off:], p)
		}
		return StringBytesValue(dst), nil

	case fnLeft, fnRight:
		if len(ce.args) != 2 {
			return Value{}, fmt.Errorf("left/right requires 2 arguments")
		}
		sv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		s, ok, err := scalarValueAsString(sv, arena)
		if err != nil {
			return Value{}, err
		}
		if !ok {
			return NullValue(), nil
		}
		nv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if nv.IsNullOrMissing() {
			return NullValue(), nil
		}
		n, ok := scalarValueAsInt64(nv)
		if !ok {
			return NullValue(), nil
		}
		if n == 0 || len(s) == 0 {
			return StringBytesValue(nil), nil
		}
		var out string
		if ce.fn == fnLeft {
			if n > 0 {
				off := 0
				for rem := n; rem > 0 && off < len(s); rem-- {
					_, sz := utf8.DecodeRuneInString(s[off:])
					off += sz
				}
				out = s[:off]
			} else {
				// Negative n: all but the last |n| characters.
				if n == math.MinInt64 {
					return StringBytesValue(nil), nil
				}
				end := len(s)
				for rem := -n; rem > 0 && end > 0; rem-- {
					_, sz := utf8.DecodeLastRuneInString(s[:end])
					end -= sz
				}
				out = s[:end]
			}
		} else {
			if n > 0 {
				start := len(s)
				for rem := n; rem > 0 && start > 0; rem-- {
					_, sz := utf8.DecodeLastRuneInString(s[:start])
					start -= sz
				}
				out = s[start:]
			} else {
				// Negative n: all but the first |n| characters.
				if n == math.MinInt64 {
					return StringBytesValue(nil), nil
				}
				start := 0
				for rem := -n; rem > 0 && start < len(s); rem-- {
					_, sz := utf8.DecodeRuneInString(s[start:])
					start += sz
				}
				out = s[start:]
			}
		}
		return scalarStringResult(out, arena)

	case fnLPad, fnRPad:
		if len(ce.args) < 2 || len(ce.args) > 3 {
			return Value{}, fmt.Errorf("lpad/rpad requires 2 or 3 arguments")
		}
		sv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		s, ok, err := scalarValueAsString(sv, arena)
		if err != nil {
			return Value{}, err
		}
		if !ok {
			return NullValue(), nil
		}
		lv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if lv.IsNullOrMissing() {
			return NullValue(), nil
		}
		targetLen, ok := scalarValueAsInt64(lv)
		if !ok {
			return NullValue(), nil
		}
		fill := " "
		if len(ce.args) == 3 {
			fv, err := ce.args[2].Eval(tuple, meta, arena, semantics)
			if err != nil {
				return Value{}, err
			}
			fstr, ok, err := scalarValueAsString(fv, arena)
			if err != nil {
				return Value{}, err
			}
			if !ok {
				return NullValue(), nil
			}
			fill = fstr
		}
		if targetLen <= 0 {
			return StringBytesValue(nil), nil
		}
		if targetLen > int64(maxScalarStringBytes) {
			return Value{}, fmt.Errorf("requested pad length %d exceeds maximum %d bytes", targetLen, maxScalarStringBytes)
		}
		srcOff := 0
		srcRuneCount := int64(0)
		for srcRuneCount < targetLen && srcOff < len(s) {
			_, sz := utf8.DecodeRuneInString(s[srcOff:])
			srcOff += sz
			srcRuneCount++
		}
		if srcRuneCount >= targetLen {
			return scalarStringResult(s[:srcOff], arena)
		}
		if len(fill) == 0 {
			return scalarStringResult(s, arena)
		}
		padCount := targetLen - srcRuneCount
		fillOff := 0
		fillRuneCount := int64(0)
		for fillRuneCount < padCount && fillOff < len(fill) {
			_, sz := utf8.DecodeRuneInString(fill[fillOff:])
			fillOff += sz
			fillRuneCount++
		}
		var fullRepeats int64
		var remPrefix string
		if fillRuneCount >= padCount {
			remPrefix = fill[:fillOff]
		} else {
			fullRepeats = padCount / fillRuneCount
			remRunes := padCount % fillRuneCount
			remOff := 0
			for i := int64(0); i < remRunes && remOff < len(fill); i++ {
				_, sz := utf8.DecodeRuneInString(fill[remOff:])
				remOff += sz
			}
			remPrefix = fill[:remOff]
		}
		// Compute exact output byte size before allocating to enforce 10 MiB cap.
		baseBytes := len(s) + len(remPrefix)
		if baseBytes > maxScalarStringBytes {
			return Value{}, fmt.Errorf("pad result exceeds maximum length of %d bytes", maxScalarStringBytes)
		}
		if fullRepeats > int64(maxScalarStringBytes-baseBytes)/int64(len(fill)) {
			return Value{}, fmt.Errorf("pad result exceeds maximum length of %d bytes", maxScalarStringBytes)
		}
		totalBytes := baseBytes + int(fullRepeats)*len(fill)
		if totalBytes == 0 {
			return StringBytesValue(nil), nil
		}
		var dst []byte
		if arena != nil {
			dst, err = arena.Alloc(totalBytes)
			if err != nil {
				return Value{}, err
			}
		} else {
			dst = make([]byte, totalBytes)
		}
		off := 0
		if ce.fn == fnRPad {
			off += copy(dst[off:], s)
		}
		for i := int64(0); i < fullRepeats; i++ {
			off += copy(dst[off:], fill)
		}
		off += copy(dst[off:], remPrefix)
		if ce.fn == fnLPad {
			off += copy(dst[off:], s)
		}
		return StringBytesValue(dst[:off]), nil

	case fnRepeat:
		if len(ce.args) != 2 {
			return Value{}, fmt.Errorf("repeat requires 2 arguments")
		}
		sv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		s, ok, err := scalarValueAsString(sv, arena)
		if err != nil {
			return Value{}, err
		}
		if !ok {
			return NullValue(), nil
		}
		nv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if nv.IsNullOrMissing() {
			return NullValue(), nil
		}
		count, ok := scalarValueAsInt64(nv)
		if !ok {
			return NullValue(), nil
		}
		if count <= 0 || len(s) == 0 {
			return StringBytesValue(nil), nil
		}
		if count > int64(maxScalarStringBytes)/int64(len(s)) {
			return Value{}, fmt.Errorf("repeat result exceeds maximum length of %d bytes", maxScalarStringBytes)
		}
		total := int(count) * len(s)
		var dst []byte
		if arena != nil {
			dst, err = arena.Alloc(total)
			if err != nil {
				return Value{}, err
			}
		} else {
			dst = make([]byte, total)
		}
		off := copy(dst, s)
		for off < total {
			off += copy(dst[off:], dst[:off])
		}
		return StringBytesValue(dst), nil

	case fnReverse:
		if len(ce.args) != 1 {
			return Value{}, fmt.Errorf("reverse requires 1 argument")
		}
		sv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		s, ok, err := scalarValueAsString(sv, arena)
		if err != nil {
			return Value{}, err
		}
		if !ok {
			return NullValue(), nil
		}
		if len(s) == 0 {
			return StringBytesValue(nil), nil
		}
		if len(s) > maxScalarStringBytes {
			return Value{}, fmt.Errorf("reverse result length %d exceeds maximum %d bytes", len(s), maxScalarStringBytes)
		}
		var dst []byte
		if arena != nil {
			dst, err = arena.Alloc(len(s))
			if err != nil {
				return Value{}, err
			}
		} else {
			dst = make([]byte, len(s))
		}
		outEnd := len(s)
		for inOff := 0; inOff < len(s); {
			_, sz := utf8.DecodeRuneInString(s[inOff:])
			outEnd -= sz
			copy(dst[outEnd:outEnd+sz], s[inOff:inOff+sz])
			inOff += sz
		}
		return StringBytesValue(dst), nil

	case fnReplace:
		if len(ce.args) != 3 {
			return Value{}, fmt.Errorf("replace requires 3 arguments")
		}
		sv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		s, ok, err := scalarValueAsString(sv, arena)
		if err != nil {
			return Value{}, err
		}
		if !ok {
			return NullValue(), nil
		}
		fv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		from, ok, err := scalarValueAsString(fv, arena)
		if err != nil {
			return Value{}, err
		}
		if !ok {
			return NullValue(), nil
		}
		tv, err := ce.args[2].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		to, ok, err := scalarValueAsString(tv, arena)
		if err != nil {
			return Value{}, err
		}
		if !ok {
			return NullValue(), nil
		}
		// PostgreSQL: empty search string leaves input unchanged.
		if len(from) == 0 {
			return scalarStringResult(s, arena)
		}
		count := strings.Count(s, from)
		if count == 0 {
			return scalarStringResult(s, arena)
		}
		delta := len(to) - len(from)
		if delta > 0 && count > (maxScalarStringBytes-len(s))/delta {
			return Value{}, fmt.Errorf("replace result exceeds maximum length of %d bytes", maxScalarStringBytes)
		}
		outLen := len(s) + count*delta
		if outLen > maxScalarStringBytes {
			return Value{}, fmt.Errorf("replace result length %d exceeds maximum %d bytes", outLen, maxScalarStringBytes)
		}
		if outLen == 0 {
			return StringBytesValue(nil), nil
		}
		var dst []byte
		if arena != nil {
			dst, err = arena.Alloc(outLen)
			if err != nil {
				return Value{}, err
			}
		} else {
			dst = make([]byte, outLen)
		}
		off := 0
		start := 0
		for {
			idx := strings.Index(s[start:], from)
			if idx < 0 {
				off += copy(dst[off:], s[start:])
				break
			}
			off += copy(dst[off:], s[start:start+idx])
			off += copy(dst[off:], to)
			start += idx + len(from)
		}
		return StringBytesValue(dst[:off]), nil

	case fnStrpos:
		if len(ce.args) != 2 {
			return Value{}, fmt.Errorf("strpos requires 2 arguments")
		}
		sv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		s, ok, err := scalarValueAsString(sv, arena)
		if err != nil {
			return Value{}, err
		}
		if !ok {
			return NullValue(), nil
		}
		subv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		sub, ok, err := scalarValueAsString(subv, arena)
		if err != nil {
			return Value{}, err
		}
		if !ok {
			return NullValue(), nil
		}
		idx := strings.Index(s, sub)
		if idx < 0 {
			return Int64Value(0), nil
		}
		return Int64Value(int64(utf8.RuneCountInString(s[:idx]) + 1)), nil

	case fnSplitPart:
		if len(ce.args) != 3 {
			return Value{}, fmt.Errorf("split_part requires 3 arguments")
		}
		sv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		s, ok, err := scalarValueAsString(sv, arena)
		if err != nil {
			return Value{}, err
		}
		if !ok {
			return NullValue(), nil
		}
		dv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		delim, ok, err := scalarValueAsString(dv, arena)
		if err != nil {
			return Value{}, err
		}
		if !ok {
			return NullValue(), nil
		}
		fv, err := ce.args[2].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if fv.IsNullOrMissing() {
			return NullValue(), nil
		}
		field, ok := scalarValueAsInt64(fv)
		if !ok {
			return NullValue(), nil
		}
		if field == 0 {
			return Value{}, errors.New("field position must not be zero")
		}
		if len(s) == 0 {
			return StringBytesValue(nil), nil
		}
		if len(delim) == 0 {
			if field == 1 || field == -1 {
				return scalarStringResult(s, arena)
			}
			return StringBytesValue(nil), nil
		}
		target := field
		if target < 0 {
			totalParts := int64(strings.Count(s, delim)) + 1
			target = totalParts + field + 1
			if target <= 0 {
				return StringBytesValue(nil), nil
			}
		}
		pos := 0
		for cur := int64(1); cur < target; cur++ {
			idx := strings.Index(s[pos:], delim)
			if idx < 0 {
				return StringBytesValue(nil), nil
			}
			pos += idx + len(delim)
		}
		if idx := strings.Index(s[pos:], delim); idx >= 0 {
			return scalarStringResult(s[pos:pos+idx], arena)
		}
		return scalarStringResult(s[pos:], arena)

	case fnInitcap:
		if len(ce.args) != 1 {
			return Value{}, fmt.Errorf("initcap requires 1 argument")
		}
		sv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		s, ok, err := scalarValueAsString(sv, arena)
		if err != nil {
			return Value{}, err
		}
		if !ok {
			return NullValue(), nil
		}
		if len(s) == 0 {
			return StringBytesValue(nil), nil
		}
		// Pass 1: compute exact output byte length and enforce 10 MiB cap before allocating.
		totalBytes := 0
		inWord := false
		for _, r := range s {
			var tr rune
			if unicode.IsLetter(r) || unicode.IsDigit(r) {
				if !inWord {
					tr = unicode.ToUpper(r)
					inWord = true
				} else {
					tr = unicode.ToLower(r)
				}
			} else {
				tr = r
				inWord = false
			}
			n := utf8.RuneLen(tr)
			if n < 0 {
				n = utf8.RuneLen(utf8.RuneError)
			}
			if n > maxScalarStringBytes-totalBytes {
				return Value{}, fmt.Errorf("initcap result exceeds maximum length of %d bytes", maxScalarStringBytes)
			}
			totalBytes += n
		}
		// Pass 2: reserve exact output buffer in arena and encode directly.
		var dst []byte
		if arena != nil {
			dst, err = arena.Alloc(totalBytes)
			if err != nil {
				return Value{}, err
			}
		} else {
			dst = make([]byte, totalBytes)
		}
		off := 0
		inWord = false
		for _, r := range s {
			var tr rune
			if unicode.IsLetter(r) || unicode.IsDigit(r) {
				if !inWord {
					tr = unicode.ToUpper(r)
					inWord = true
				} else {
					tr = unicode.ToLower(r)
				}
			} else {
				tr = r
				inWord = false
			}
			off += utf8.EncodeRune(dst[off:], tr)
		}
		return StringBytesValue(dst[:off]), nil

	case fnBTrim, fnLTrim, fnRTrim:
		if len(ce.args) < 1 || len(ce.args) > 2 {
			return Value{}, fmt.Errorf("trim requires 1 or 2 arguments")
		}
		sv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		s, ok, err := scalarValueAsString(sv, arena)
		if err != nil {
			return Value{}, err
		}
		if !ok {
			return NullValue(), nil
		}
		cutset := " "
		if len(ce.args) == 2 {
			cv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
			if err != nil {
				return Value{}, err
			}
			cs, ok, err := scalarValueAsString(cv, arena)
			if err != nil {
				return Value{}, err
			}
			if !ok {
				return NullValue(), nil
			}
			cutset = cs
		}
		var out string
		switch ce.fn {
		case fnBTrim:
			out = strings.Trim(s, cutset)
		case fnLTrim:
			out = strings.TrimLeft(s, cutset)
		case fnRTrim:
			out = strings.TrimRight(s, cutset)
		}
		return scalarStringResult(out, arena)

	case fnAscii:
		if len(ce.args) != 1 {
			return Value{}, fmt.Errorf("ascii requires 1 argument")
		}
		sv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		s, ok, err := scalarValueAsString(sv, arena)
		if err != nil {
			return Value{}, err
		}
		if !ok {
			return NullValue(), nil
		}
		if len(s) == 0 {
			return Int64Value(0), nil
		}
		r, _ := utf8.DecodeRuneInString(s)
		return Int64Value(int64(r)), nil

	case fnChr:
		if len(ce.args) != 1 {
			return Value{}, fmt.Errorf("chr requires 1 argument")
		}
		nv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if nv.IsNullOrMissing() {
			return NullValue(), nil
		}
		code, ok := scalarValueAsInt64(nv)
		if !ok {
			return NullValue(), nil
		}
		if code == 0 {
			return Value{}, errors.New("null character not permitted")
		}
		if code < 0 || code > unicode.MaxRune || (code >= 0xD800 && code <= 0xDFFF) {
			return Value{}, fmt.Errorf("requested character too large for encoding: %d", code)
		}
		return scalarStringResult(string(rune(code)), arena)

	case fnMD5:
		if len(ce.args) != 1 {
			return Value{}, fmt.Errorf("md5 requires 1 argument")
		}
		sv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if sv.IsNullOrMissing() {
			return NullValue(), nil
		}
		var raw []byte
		if sv.Kind == KindString || sv.Kind == KindBytes {
			raw = sv.Bytes
		} else {
			raw, err = FormatValueString(sv, arena)
			if err != nil {
				return Value{}, err
			}
		}
		sum := md5.Sum(raw)
		return scalarStringResult(hex.EncodeToString(sum[:]), arena)

	case fnOctetLength, fnBitLength:
		if len(ce.args) != 1 {
			return Value{}, fmt.Errorf("octet_length/bit_length requires 1 argument")
		}
		sv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if sv.IsNullOrMissing() {
			return NullValue(), nil
		}
		var n int64
		if sv.Kind == KindString || sv.Kind == KindBytes {
			n = int64(len(sv.Bytes))
		} else {
			raw, err := FormatValueString(sv, arena)
			if err != nil {
				return Value{}, err
			}
			n = int64(len(raw))
		}
		if ce.fn == fnBitLength {
			return Int64Value(n * 8), nil
		}
		return Int64Value(n), nil
	}
	return NullValue(), nil
}

func (ce *CompiledExpr) evalPGGreatestLeast(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) == 0 {
		return Value{}, fmt.Errorf("greatest/least requires at least 1 argument")
	}
	var best Value
	hasBest := false
	for _, a := range ce.args {
		v, err := a.Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.IsNullOrMissing() {
			continue
		}
		if !hasBest {
			best = v
			hasBest = true
			continue
		}
		cmp, ok := CompareValues(v, best, semantics)
		if !ok {
			continue
		}
		if (ce.fn == fnGreatest && cmp > 0) || (ce.fn == fnLeast && cmp < 0) {
			best = v
		}
	}
	if !hasBest {
		return NullValue(), nil
	}
	return best, nil
}

func (ce *CompiledExpr) evalPGSessionFunc(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	switch ce.fn {
	case fnVersion:
		if len(ce.args) != 0 {
			return Value{}, fmt.Errorf("version() takes no arguments")
		}
		return StringValue("PostgreSQL 17.0 (TreeDB)"), nil
	case fnCurrentDatabase:
		if len(ce.args) != 0 {
			return Value{}, fmt.Errorf("current_database() takes no arguments")
		}
		return StringValue("postgres"), nil
	case fnCurrentSchema:
		if len(ce.args) != 0 {
			return Value{}, fmt.Errorf("current_schema() takes no arguments")
		}
		return StringValue("public"), nil
	case fnCurrentUser:
		if len(ce.args) != 0 {
			return Value{}, fmt.Errorf("current_user() takes no arguments")
		}
		return StringValue("postgres"), nil
	case fnSessionUser:
		if len(ce.args) != 0 {
			return Value{}, fmt.Errorf("session_user() takes no arguments")
		}
		return StringValue("postgres"), nil
	case fnPgTypeof:
		if len(ce.args) != 1 {
			return Value{}, fmt.Errorf("pg_typeof requires 1 argument")
		}
		v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		switch v.Kind {
		case KindMissing, KindNull:
			return StringValue("unknown"), nil
		case KindBool:
			return StringValue("boolean"), nil
		case KindInt64, KindUint64:
			return StringValue("bigint"), nil
		case KindFloat64:
			return StringValue("double precision"), nil
		case KindString:
			return StringValue("text"), nil
		case KindBytes:
			return StringValue("bytea"), nil
		case KindDateTime:
			return StringValue("timestamp with time zone"), nil
		case KindArray, KindObject:
			return StringValue("jsonb"), nil
		default:
			return StringValue("unknown"), nil
		}
	}
	return NullValue(), nil
}

// EvalArraySubscript evaluates PostgreSQL 1-based array subscripting: arr[idx].
// Returns NULL when arr or idx is NULL/missing or when idx is out of bounds.
func EvalArraySubscript(arr, idx Value) (Value, error) {
	if arr.IsNullOrMissing() || idx.IsNullOrMissing() {
		return NullValue(), nil
	}
	if arr.Kind != KindArray {
		return Value{}, fmt.Errorf("cannot subscript value of type %s", arr.Kind)
	}
	var pos int64
	switch idx.Kind {
	case KindInt64:
		pos = idx.I64
	case KindUint64:
		if idx.U64 > math.MaxInt64 {
			return NullValue(), nil
		}
		pos = int64(idx.U64)
	default:
		return Value{}, fmt.Errorf("array subscript must have integer type, got %s", idx.Kind)
	}
	if pos < 1 || pos > int64(len(arr.Elems)) {
		return NullValue(), nil
	}
	elem := arr.Elems[pos-1]
	if elem.Kind == KindMissing {
		return NullValue(), nil
	}
	return elem, nil
}

// EvalCastValue evaluates a SQL CAST / PostgreSQL :: typecast on v for a
// normalized uppercase target type (including optional modifiers such as
// VARCHAR(N), CHAR(N), and NUMERIC(P,S)).
func EvalCastValue(v Value, target string, arena *ByteArena) (Value, error) {
	if v.IsNullOrMissing() {
		return NullValue(), nil
	}
	upperTarget := strings.ToUpper(strings.TrimSpace(target))
	if strings.HasSuffix(upperTarget, "[]") {
		return evalArrayCastValue(v, upperTarget, arena)
	}
	base, mods, err := parseQueryCastTarget(upperTarget)
	if err != nil {
		return Value{}, err
	}
	switch base {
	case "INT", "INT2", "INT4", "INT8", "INT64", "INTEGER", "SMALLINT", "BIGINT":
		bitSize := 64
		typeName := "bigint"
		switch base {
		case "INT2", "SMALLINT":
			bitSize = 16
			typeName = "smallint"
		case "INT", "INT4", "INTEGER":
			bitSize = 32
			typeName = "integer"
		}
		var n int64
		switch v.Kind {
		case KindInt64:
			n = v.I64
		case KindUint64:
			if v.U64 > math.MaxInt64 {
				return Value{}, fmt.Errorf("%s out of range", typeName)
			}
			n = int64(v.U64)
		case KindFloat64:
			if math.IsNaN(v.F64) || math.IsInf(v.F64, 0) {
				return Value{}, fmt.Errorf("%s out of range", typeName)
			}
			r := math.RoundToEven(v.F64)
			if r < float64(math.MinInt64) || r >= 9223372036854775808.0 {
				return Value{}, fmt.Errorf("%s out of range", typeName)
			}
			n = int64(r)
		case KindBool:
			if v.Bool {
				n = 1
			} else {
				n = 0
			}
		case KindString:
			s := strings.TrimSpace(v.AsStringUnsafe())
			parsed, rangeErr, ok := pgParsePGInt(s, bitSize)
			if !ok {
				if rangeErr {
					return Value{}, fmt.Errorf("value %q is out of range for type %s", v.AsString(), typeName)
				}
				return Value{}, fmt.Errorf("invalid input syntax for type %s: %q", typeName, v.AsString())
			}
			n = parsed
		default:
			return NullValue(), nil
		}
		switch base {
		case "INT2", "SMALLINT":
			if n < math.MinInt16 || n > math.MaxInt16 {
				return Value{}, fmt.Errorf("smallint out of range")
			}
		case "INT", "INT4", "INTEGER":
			if n < math.MinInt32 || n > math.MaxInt32 {
				return Value{}, fmt.Errorf("integer out of range")
			}
		}
		return Int64Value(n), nil
	case "FLOAT4", "REAL":
		switch v.Kind {
		case KindFloat64:
			f32 := float32(v.F64)
			if !math.IsInf(v.F64, 0) && !math.IsNaN(v.F64) && (math.IsInf(float64(f32), 0) || (v.F64 != 0 && f32 == 0)) {
				return Value{}, fmt.Errorf("value %v is out of range for type real", v.F64)
			}
			return Float64Value(float64(f32)), nil
		case KindInt64:
			return Float64Value(float64(float32(v.I64))), nil
		case KindUint64:
			return Float64Value(float64(float32(v.U64))), nil
		case KindBool:
			if v.Bool {
				return Float64Value(1), nil
			}
			return Float64Value(0), nil
		case KindString:
			s := strings.TrimSpace(v.AsStringUnsafe())
			f, err := strconv.ParseFloat(s, 32)
			if err != nil {
				if errors.Is(err, strconv.ErrRange) {
					return Value{}, fmt.Errorf("value %q is out of range for type real", v.AsString())
				}
				return Value{}, fmt.Errorf("invalid input syntax for type real: %q", v.AsString())
			}
			f32 := float32(f)
			if f32 == 0 && floatStringHasNonZeroMantissa(s) {
				return Value{}, fmt.Errorf("value %q is out of range for type real", v.AsString())
			}
			return Float64Value(float64(f32)), nil
		default:
			return NullValue(), nil
		}
	case "NUMERIC", "DECIMAL":
		if len(mods) > 0 {
			prec := mods[0]
			scale := 0
			if len(mods) == 2 {
				scale = mods[1]
			}
			return evalNumericCastValue(v, prec, scale)
		}
		fallthrough
	case "FLOAT", "FLOAT8", "FLOAT64", "DOUBLE", "DOUBLE PRECISION":
		switch v.Kind {
		case KindFloat64:
			return v, nil
		case KindInt64:
			return Float64Value(float64(v.I64)), nil
		case KindUint64:
			return Float64Value(float64(v.U64)), nil
		case KindBool:
			if v.Bool {
				return Float64Value(1), nil
			}
			return Float64Value(0), nil
		case KindString:
			s := strings.TrimSpace(v.AsStringUnsafe())
			f, err := strconv.ParseFloat(s, 64)
			if err != nil {
				return Value{}, fmt.Errorf("invalid input syntax for type double precision: %q", v.AsString())
			}
			return Float64Value(f), nil
		default:
			return NullValue(), nil
		}
	case "VARCHAR", "CHARACTER VARYING":
		if len(mods) == 1 && (mods[0] < 1 || mods[0] > maxCharTypmod) {
			return Value{}, fmt.Errorf("length for type %s must be between 1 and %d", strings.ToLower(base), maxCharTypmod)
		}
		b, err := FormatValueString(v, arena)
		if err != nil {
			return Value{}, err
		}
		if len(mods) == 1 {
			b = truncateUTF8Bytes(b, mods[0])
		}
		return StringBytesValue(b), nil
	case "CHAR", "CHARACTER":
		width := 1
		if len(mods) == 1 {
			if mods[0] < 1 || mods[0] > maxCharTypmod {
				return Value{}, fmt.Errorf("length for type %s must be between 1 and %d", strings.ToLower(base), maxCharTypmod)
			}
			width = mods[0]
		}
		b, err := FormatValueString(v, arena)
		if err != nil {
			return Value{}, err
		}
		b, err = fitFixedCharUTF8Bytes(b, width, arena)
		if err != nil {
			return Value{}, err
		}
		return StringBytesValue(b), nil
	case "BPCHAR":
		if len(mods) == 1 && (mods[0] < 1 || mods[0] > maxCharTypmod) {
			return Value{}, fmt.Errorf("length for type %s must be between 1 and %d", strings.ToLower(base), maxCharTypmod)
		}
		b, err := FormatValueString(v, arena)
		if err != nil {
			return Value{}, err
		}
		if len(mods) == 1 {
			b, err = fitFixedCharUTF8Bytes(b, mods[0], arena)
			if err != nil {
				return Value{}, err
			}
		}
		return StringBytesValue(b), nil
	case "STRING", "TEXT":
		b, err := FormatValueString(v, arena)
		if err != nil {
			return Value{}, err
		}
		return StringBytesValue(b), nil
	case "NAME":
		b, err := FormatValueString(v, arena)
		if err != nil {
			return Value{}, err
		}
		b = truncateUTF8ByteLimit(b, 63)
		return StringBytesValue(b), nil
	case "BYTEA":
		return evalByteaCastValue(v, arena)
	case "OID":
		return evalOIDCastValue(v)
	case "REGCLASS", "REGTYPE", "REGPROC":
		return evalRegCastValue(v, base, arena)
	case "INET", "CIDR":
		return evalInetCastValue(v, base, arena)
	case "MACADDR", "MACADDR8":
		return evalMacAddrCastValue(v, base, arena)
	case "BIT", "VARBIT", "BIT VARYING":
		return evalBitCastValue(v, base, mods, arena)
	case "TIMETZ", "TIME WITH TIME ZONE":
		return evalTimeTZCastValue(v, arena)
	case "MONEY":
		return evalMoneyCastValue(v, arena)
	case "INTERVAL":
		return evalIntervalCastValue(v, arena)
	case "JSONPATH":
		return evalJSONPathCastValue(v, arena)
	case "TSVECTOR":
		return evalTSVectorCastValue(v, arena)
	case "TSQUERY":
		return evalTSQueryCastValue(v, arena)
	case "REGCONFIG":
		return evalRegConfigCastValue(v, arena)
	case "BOOL", "BOOLEAN":
		switch v.Kind {
		case KindBool:
			return v, nil
		case KindInt64:
			return BoolValue(v.I64 != 0), nil
		case KindUint64:
			return BoolValue(v.U64 != 0), nil
		case KindFloat64:
			return BoolValue(v.F64 != 0 && !math.IsNaN(v.F64)), nil
		case KindString:
			b, ok := ParsePGBool(v.AsStringUnsafe())
			if !ok {
				return Value{}, fmt.Errorf("invalid input syntax for type boolean: %q", v.AsString())
			}
			return BoolValue(b), nil
		default:
			return BoolValue(false), nil
		}
	default:
		return NullValue(), nil
	}
}

const (
	maxArrayLiteralDepth = 32
	maxArrayLiteralElems = 1 << 20
)

func truncateUTF8ByteLimit(b []byte, maxBytes int) []byte {
	if len(b) <= maxBytes {
		return b
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(b[n]) {
		n--
	}
	return b[:n]
}

func hexNibble(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	default:
		return 0, false
	}
}

func evalByteaCastValue(v Value, arena *ByteArena) (Value, error) {
	switch v.Kind {
	case KindBytes:
		return v, nil
	case KindString:
		s := v.AsStringUnsafe()
		if len(s) >= 2 && s[0] == '\\' && (s[1] == 'x' || s[1] == 'X') {
			hexPart := s[2:]
			if len(hexPart)%2 != 0 {
				return Value{}, fmt.Errorf("invalid hexadecimal data: odd number of digits")
			}
			outLen := len(hexPart) / 2
			if outLen > maxScalarStringBytes {
				return Value{}, fmt.Errorf("bytea value exceeds maximum size (%d > %d bytes)", outLen, maxScalarStringBytes)
			}
			var out []byte
			if outLen > 0 {
				var err error
				if arena != nil {
					out, err = arena.Alloc(outLen)
					if err != nil {
						return Value{}, err
					}
				} else {
					out = make([]byte, outLen)
				}
				for i := 0; i < outLen; i++ {
					hi, ok1 := hexNibble(hexPart[2*i])
					lo, ok2 := hexNibble(hexPart[2*i+1])
					if !ok1 || !ok2 {
						return Value{}, fmt.Errorf("invalid hexadecimal digit in bytea input")
					}
					out[i] = (hi << 4) | lo
				}
			}
			return BytesValue(out), nil
		}
		// Escape format: validate and measure exact output length before allocating.
		outLen := 0
		hasEscape := false
		for i := 0; i < len(s); {
			if s[i] == '\\' {
				hasEscape = true
				if i+1 >= len(s) {
					return Value{}, fmt.Errorf("invalid input syntax for type bytea")
				}
				if s[i+1] == '\\' {
					outLen++
					i += 2
					continue
				}
				if i+3 < len(s) &&
					s[i+1] >= '0' && s[i+1] <= '3' &&
					s[i+2] >= '0' && s[i+2] <= '7' &&
					s[i+3] >= '0' && s[i+3] <= '7' {
					outLen++
					i += 4
					continue
				}
				return Value{}, fmt.Errorf("invalid input syntax for type bytea")
			}
			outLen++
			i++
		}
		if outLen > maxScalarStringBytes {
			return Value{}, fmt.Errorf("bytea value exceeds maximum size (%d > %d bytes)", outLen, maxScalarStringBytes)
		}
		if !hasEscape {
			if arena != nil {
				cp, err := arena.CopyBytes(v.Bytes)
				if err != nil {
					return Value{}, err
				}
				return BytesValue(cp), nil
			}
			return BytesValue(v.Bytes), nil
		}
		var out []byte
		var err error
		if arena != nil {
			out, err = arena.Alloc(outLen)
			if err != nil {
				return Value{}, err
			}
		} else {
			out = make([]byte, outLen)
		}
		w := 0
		for i := 0; i < len(s); {
			if s[i] == '\\' {
				if s[i+1] == '\\' {
					out[w] = '\\'
					w++
					i += 2
					continue
				}
				out[w] = ((s[i+1] - '0') << 6) | ((s[i+2] - '0') << 3) | (s[i+3] - '0')
				w++
				i += 4
				continue
			}
			out[w] = s[i]
			w++
			i++
		}
		return BytesValue(out), nil
	default:
		return Value{}, fmt.Errorf("cannot cast type %s to bytea", v.Kind)
	}
}

func evalOIDCastValue(v Value) (Value, error) {
	switch v.Kind {
	case KindInt64:
		if v.I64 < 0 || v.I64 > math.MaxUint32 {
			return Value{}, fmt.Errorf("value %d is out of range for type oid", v.I64)
		}
		return Int64Value(v.I64), nil
	case KindUint64:
		if v.U64 > math.MaxUint32 {
			return Value{}, fmt.Errorf("value %d is out of range for type oid", v.U64)
		}
		return Int64Value(int64(v.U64)), nil
	case KindFloat64:
		if math.IsNaN(v.F64) || math.IsInf(v.F64, 0) || v.F64 < 0 || v.F64 > float64(math.MaxUint32) {
			return Value{}, fmt.Errorf("value %v is out of range for type oid", v.F64)
		}
		return Int64Value(int64(v.F64)), nil
	case KindString:
		s := strings.TrimSpace(v.AsStringUnsafe())
		if s == "" {
			return Value{}, fmt.Errorf("invalid input syntax for type oid: %q", v.AsString())
		}
		if s[0] == '-' {
			if _, err := strconv.ParseInt(s, 10, 64); err == nil || errors.Is(err, strconv.ErrRange) {
				return Value{}, fmt.Errorf("value %q is out of range for type oid", v.AsString())
			}
			return Value{}, fmt.Errorf("invalid input syntax for type oid: %q", v.AsString())
		}
		u, err := strconv.ParseUint(s, 10, 32)
		if err != nil {
			if errors.Is(err, strconv.ErrRange) {
				return Value{}, fmt.Errorf("value %q is out of range for type oid", v.AsString())
			}
			return Value{}, fmt.Errorf("invalid input syntax for type oid: %q", v.AsString())
		}
		return Int64Value(int64(u)), nil
	default:
		return Value{}, fmt.Errorf("cannot cast type %s to oid", v.Kind)
	}
}

func evalArrayCastValue(v Value, target string, arena *ByteArena) (Value, error) {
	scalarTarget := strings.TrimSuffix(target, "[]")
	for strings.HasSuffix(scalarTarget, "[]") {
		scalarTarget = strings.TrimSuffix(scalarTarget, "[]")
	}
	minElemBytes := fixedCharCastMinBytes(scalarTarget)
	switch v.Kind {
	case KindArray:
		var budget int
		var elemCount int
		return evalNativeArrayCast(v, scalarTarget, minElemBytes, arena, &budget, &elemCount, 1)
	case KindString:
		return parsePGArrayLiteral(v.Bytes, scalarTarget, minElemBytes, arena)
	default:
		return Value{}, fmt.Errorf("cannot cast type %s to %s", v.Kind, target)
	}
}

func fixedCharCastMinBytes(scalarTarget string) int {
	base, mods, err := parseQueryCastTarget(scalarTarget)
	if err != nil {
		return 0
	}
	if (base == "CHAR" || base == "CHARACTER" || base == "BPCHAR") && len(mods) == 1 && mods[0] > 0 {
		return mods[0]
	}
	return 0
}

func evalNativeArrayCast(v Value, scalarTarget string, minElemBytes int, arena *ByteArena, budget *int, elemCount *int, depth int) (Value, error) {
	if depth > maxArrayLiteralDepth {
		return Value{}, fmt.Errorf("array cast nesting depth exceeds maximum (%d)", maxArrayLiteralDepth)
	}
	*elemCount += len(v.Elems)
	if *elemCount > maxArrayLiteralElems {
		return Value{}, fmt.Errorf("array cast exceeds maximum element count (%d)", maxArrayLiteralElems)
	}
	out := make([]Value, len(v.Elems))
	for i, elem := range v.Elems {
		if elem.IsNullOrMissing() {
			out[i] = NullValue()
			continue
		}
		if elem.Kind == KindArray {
			nested, err := evalNativeArrayCast(elem, scalarTarget, minElemBytes, arena, budget, elemCount, depth+1)
			if err != nil {
				return Value{}, err
			}
			out[i] = nested
			continue
		}
		if minElemBytes > 0 && *budget+minElemBytes > maxScalarStringBytes {
			return Value{}, fmt.Errorf("array cast exceeds maximum decoded size (%d bytes)", maxScalarStringBytes)
		}
		casted, err := EvalCastValue(elem, scalarTarget, arena)
		if err != nil {
			return Value{}, err
		}
		if casted.Kind == KindString || casted.Kind == KindBytes {
			*budget += len(casted.Bytes)
			if *budget > maxScalarStringBytes {
				return Value{}, fmt.Errorf("array cast exceeds maximum decoded size (%d bytes)", maxScalarStringBytes)
			}
		}
		out[i] = casted
	}
	return ArrayValue(out), nil
}

type pgArrayParser struct {
	raw          []byte
	s            string
	pos          int
	scalarTarget string
	minElemBytes int
	arena        *ByteArena
	budgetBytes  int
	resultBytes  int
	elemCount    int
}

func (p *pgArrayParser) castElem(rawBytes []byte) (Value, error) {
	if p.minElemBytes > 0 && p.resultBytes+p.minElemBytes > maxScalarStringBytes {
		return Value{}, fmt.Errorf("array literal cast exceeds maximum output size (%d bytes)", maxScalarStringBytes)
	}
	val, err := EvalCastValue(StringBytesValue(rawBytes), p.scalarTarget, p.arena)
	if err != nil {
		return Value{}, err
	}
	if val.Kind == KindString || val.Kind == KindBytes {
		p.resultBytes += len(val.Bytes)
		if p.resultBytes > maxScalarStringBytes {
			return Value{}, fmt.Errorf("array literal cast exceeds maximum output size (%d bytes)", maxScalarStringBytes)
		}
	}
	return val, nil
}

func isPGArraySpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f'
}

func (p *pgArrayParser) skipWS() {
	for p.pos < len(p.s) && isPGArraySpace(p.s[p.pos]) {
		p.pos++
	}
}

func (p *pgArrayParser) allocBytes(n int) ([]byte, error) {
	if p.budgetBytes+n > maxScalarStringBytes {
		return nil, fmt.Errorf("array literal exceeds maximum decoded size (%d bytes)", maxScalarStringBytes)
	}
	p.budgetBytes += n
	if n == 0 {
		return nil, nil
	}
	if p.arena != nil {
		return p.arena.Alloc(n)
	}
	return make([]byte, n), nil
}

func (p *pgArrayParser) parseArray(depth int) (Value, error) {
	if depth > maxArrayLiteralDepth {
		return Value{}, fmt.Errorf("malformed array literal: nesting depth exceeds maximum (%d)", maxArrayLiteralDepth)
	}
	p.skipWS()
	if p.pos >= len(p.s) || p.s[p.pos] != '{' {
		return Value{}, fmt.Errorf("malformed array literal: expected '{'")
	}
	p.pos++
	p.skipWS()
	if p.pos < len(p.s) && p.s[p.pos] == '}' {
		p.pos++
		return ArrayValue([]Value{}), nil
	}
	var elems []Value
	for {
		p.skipWS()
		if p.pos >= len(p.s) {
			return Value{}, fmt.Errorf("malformed array literal: unexpected end of input")
		}
		p.elemCount++
		if p.elemCount > maxArrayLiteralElems {
			return Value{}, fmt.Errorf("array literal exceeds maximum element count (%d)", maxArrayLiteralElems)
		}
		var elem Value
		var err error
		switch p.s[p.pos] {
		case '{':
			elem, err = p.parseArray(depth + 1)
		case '"':
			elem, err = p.parseQuotedElem()
		case ',', '}':
			return Value{}, fmt.Errorf("malformed array literal: empty element")
		default:
			elem, err = p.parseUnquotedElem()
		}
		if err != nil {
			return Value{}, err
		}
		elems = append(elems, elem)
		p.skipWS()
		if p.pos >= len(p.s) {
			return Value{}, fmt.Errorf("malformed array literal: unexpected end of input")
		}
		if p.s[p.pos] == ',' {
			p.pos++
			p.skipWS()
			if p.pos >= len(p.s) || p.s[p.pos] == '}' {
				return Value{}, fmt.Errorf("malformed array literal: trailing comma")
			}
			continue
		}
		if p.s[p.pos] == '}' {
			p.pos++
			return ArrayValue(elems), nil
		}
		return Value{}, fmt.Errorf("malformed array literal: expected ',' or '}'")
	}
}

func (p *pgArrayParser) parseQuotedElem() (Value, error) {
	p.pos++ // skip opening '"'
	start := p.pos
	decodedLen := 0
	hasEscape := false
	end := -1
	for i := start; i < len(p.s); {
		c := p.s[i]
		if c == '\\' {
			hasEscape = true
			if i+1 >= len(p.s) {
				return Value{}, fmt.Errorf("malformed array literal: unterminated escape in quoted element")
			}
			decodedLen++
			i += 2
			continue
		}
		if c == '"' {
			end = i
			p.pos = i + 1
			break
		}
		decodedLen++
		i++
	}
	if end < 0 {
		return Value{}, fmt.Errorf("malformed array literal: unterminated quoted element")
	}
	var rawBytes []byte
	if !hasEscape {
		if p.budgetBytes+decodedLen > maxScalarStringBytes {
			return Value{}, fmt.Errorf("array literal exceeds maximum decoded size (%d bytes)", maxScalarStringBytes)
		}
		p.budgetBytes += decodedLen
		if p.arena != nil {
			var err error
			rawBytes, err = p.arena.CopyBytes(p.raw[start:end])
			if err != nil {
				return Value{}, err
			}
		} else {
			rawBytes = p.raw[start:end]
		}
	} else {
		var err error
		rawBytes, err = p.allocBytes(decodedLen)
		if err != nil {
			return Value{}, err
		}
		w := 0
		for i := start; i < end; {
			if p.s[i] == '\\' {
				rawBytes[w] = p.s[i+1]
				w++
				i += 2
				continue
			}
			rawBytes[w] = p.s[i]
			w++
			i++
		}
	}
	return p.castElem(rawBytes)
}

func (p *pgArrayParser) parseUnquotedElem() (Value, error) {
	start := p.pos
	hasEscape := false
	decodedLen := 0
	lastNonWSDecoded := 0
	lastNonWSRawEnd := start
	i := start
	for i < len(p.s) {
		c := p.s[i]
		if c == ',' || c == '}' {
			break
		}
		if c == '{' || c == '"' {
			return Value{}, fmt.Errorf("malformed array literal: unexpected %q in unquoted element", c)
		}
		if c == '\\' {
			hasEscape = true
			if i+1 >= len(p.s) {
				return Value{}, fmt.Errorf("malformed array literal: trailing backslash")
			}
			decodedLen++
			lastNonWSDecoded = decodedLen
			i += 2
			lastNonWSRawEnd = i
			continue
		}
		decodedLen++
		i++
		if !isPGArraySpace(c) {
			lastNonWSDecoded = decodedLen
			lastNonWSRawEnd = i
		}
	}
	p.pos = i
	if lastNonWSDecoded == 0 {
		return Value{}, fmt.Errorf("malformed array literal: empty element")
	}
	if !hasEscape {
		tok := p.s[start:lastNonWSRawEnd]
		if strings.EqualFold(tok, "NULL") {
			return NullValue(), nil
		}
		if p.budgetBytes+lastNonWSDecoded > maxScalarStringBytes {
			return Value{}, fmt.Errorf("array literal exceeds maximum decoded size (%d bytes)", maxScalarStringBytes)
		}
		p.budgetBytes += lastNonWSDecoded
		var rawBytes []byte
		if p.arena != nil {
			var err error
			rawBytes, err = p.arena.CopyBytes(p.raw[start:lastNonWSRawEnd])
			if err != nil {
				return Value{}, err
			}
		} else {
			rawBytes = p.raw[start:lastNonWSRawEnd]
		}
		return p.castElem(rawBytes)
	}
	rawBytes, err := p.allocBytes(lastNonWSDecoded)
	if err != nil {
		return Value{}, err
	}
	w := 0
	for j := start; j < lastNonWSRawEnd && w < lastNonWSDecoded; {
		if p.s[j] == '\\' {
			rawBytes[w] = p.s[j+1]
			w++
			j += 2
			continue
		}
		rawBytes[w] = p.s[j]
		w++
		j++
	}
	return p.castElem(rawBytes)
}

func parsePGArrayLiteral(raw []byte, scalarTarget string, minElemBytes int, arena *ByteArena) (Value, error) {
	if len(raw) > maxScalarStringBytes {
		return Value{}, fmt.Errorf("array literal exceeds maximum input size (%d > %d bytes)", len(raw), maxScalarStringBytes)
	}
	p := pgArrayParser{
		raw:          raw,
		s:            StringBytesValue(raw).AsStringUnsafe(),
		scalarTarget: scalarTarget,
		minElemBytes: minElemBytes,
		arena:        arena,
	}
	val, err := p.parseArray(1)
	if err != nil {
		return Value{}, err
	}
	p.skipWS()
	if p.pos != len(p.s) {
		return Value{}, fmt.Errorf("malformed array literal: trailing characters after '}'")
	}
	return val, nil
}

func parseQueryCastTarget(target string) (string, []int, error) {
	upper := strings.ToUpper(strings.TrimSpace(target))
	lp := strings.IndexByte(upper, '(')
	if lp < 0 {
		return upper, nil, nil
	}
	rp := strings.IndexByte(upper[lp+1:], ')')
	if rp < 0 {
		return "", nil, fmt.Errorf("invalid cast target type %q", target)
	}
	rp += lp + 1
	base := strings.TrimSpace(upper[:lp] + upper[rp+1:])
	modStr := strings.TrimSpace(upper[lp+1 : rp])
	parts := strings.Split(modStr, ",")
	mods := make([]int, 0, len(parts))
	for _, part := range parts {
		n, err := strconv.Atoi(strings.TrimSpace(part))
		if err != nil {
			return "", nil, fmt.Errorf("invalid type modifier %q in %q", part, target)
		}
		mods = append(mods, n)
	}
	return base, mods, nil
}

func truncateUTF8Bytes(b []byte, maxRunes int) []byte {
	if maxRunes <= 0 {
		return b[:0]
	}
	count := 0
	for i := 0; i < len(b); {
		if count == maxRunes {
			return b[:i]
		}
		_, size := utf8.DecodeRune(b[i:])
		i += size
		count++
	}
	return b
}

// maxCharTypmod matches PostgreSQL's MaxAttrSize (10 MiB) upper bound on
// explicit CHAR(N)/VARCHAR(N) type modifiers to prevent integer overflow and
// unbounded allocations during literal folding or runtime cast evaluation.
const maxCharTypmod = 10485760

func fitFixedCharUTF8Bytes(b []byte, width int, arena *ByteArena) ([]byte, error) {
	if width <= 0 {
		return b[:0], nil
	}
	if width > maxCharTypmod {
		return nil, fmt.Errorf("length for type char cannot exceed %d", maxCharTypmod)
	}
	count := 0
	for i := 0; i < len(b); {
		if count == width {
			return b[:i], nil
		}
		_, size := utf8.DecodeRune(b[i:])
		i += size
		count++
	}
	if count == width {
		return b, nil
	}
	pad := width - count
	if len(b) > maxCharTypmod || pad > maxCharTypmod-len(b) {
		return nil, fmt.Errorf("char(%d) cast result exceeds maximum length %d", width, maxCharTypmod)
	}
	var out []byte
	if arena != nil {
		var err error
		out, err = arena.Alloc(len(b) + pad)
		if err != nil {
			return nil, err
		}
	} else {
		out = make([]byte, len(b)+pad)
	}
	copy(out, b)
	for i := len(b); i < len(out); i++ {
		out[i] = ' '
	}
	return out, nil
}

// isValidDecimalNumericString checks PostgreSQL decimal numeric literal syntax:
// [+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?
// Rejecting rational fractions ("1/2") and non-decimal prefixes ("0x10") that
// math/big.Rat.SetString otherwise accepts.
func isValidDecimalNumericString(s string) bool {
	i := 0
	n := len(s)
	if n == 0 {
		return false
	}
	if s[i] == '+' || s[i] == '-' {
		i++
	}
	intDigits := 0
	for i < n && s[i] >= '0' && s[i] <= '9' {
		i++
		intDigits++
	}
	fracDigits := 0
	if i < n && s[i] == '.' {
		i++
		for i < n && s[i] >= '0' && s[i] <= '9' {
			i++
			fracDigits++
		}
	}
	if intDigits == 0 && fracDigits == 0 {
		return false
	}
	if i < n && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < n && (s[i] == '+' || s[i] == '-') {
			i++
		}
		expDigits := 0
		for i < n && s[i] >= '0' && s[i] <= '9' {
			i++
			expDigits++
		}
		if expDigits == 0 {
			return false
		}
	}
	return i == n
}

const maxNumericPrecision = 1000

func evalNumericCastValue(v Value, precision, scale int) (Value, error) {
	if precision < 1 || precision > maxNumericPrecision || scale < 0 || scale > precision {
		return Value{}, fmt.Errorf("invalid numeric(%d,%d) precision/scale", precision, scale)
	}
	var r *big.Rat
	switch v.Kind {
	case KindInt64:
		r = new(big.Rat).SetInt64(v.I64)
	case KindUint64:
		r = new(big.Rat).SetInt(new(big.Int).SetUint64(v.U64))
	case KindFloat64:
		if math.IsNaN(v.F64) || math.IsInf(v.F64, 0) {
			return Value{}, fmt.Errorf("numeric field overflow: %v", v.F64)
		}
		s := strconv.FormatFloat(v.F64, 'g', -1, 64)
		var ok bool
		r, ok = new(big.Rat).SetString(s)
		if !ok {
			return Value{}, fmt.Errorf("invalid input syntax for type numeric: %v", v.F64)
		}
	case KindBool:
		if v.Bool {
			r = big.NewRat(1, 1)
		} else {
			r = big.NewRat(0, 1)
		}
	case KindString:
		s := strings.TrimSpace(v.AsStringUnsafe())
		if !isValidDecimalNumericString(s) {
			return Value{}, fmt.Errorf("invalid input syntax for type numeric: %q", v.AsString())
		}
		var ok bool
		r, ok = new(big.Rat).SetString(s)
		if !ok {
			return Value{}, fmt.Errorf("invalid input syntax for type numeric: %q", v.AsString())
		}
	default:
		return Value{}, fmt.Errorf("cannot cast value of kind %s to numeric", v.Kind)
	}

	ten := big.NewInt(10)
	powScale := new(big.Int).Exp(ten, big.NewInt(int64(scale)), nil)
	scaled := new(big.Rat).Mul(r, new(big.Rat).SetInt(powScale))
	neg := scaled.Sign() < 0
	if neg {
		scaled.Neg(scaled)
	}

	q, rem := new(big.Int).QuoRem(scaled.Num(), scaled.Denom(), new(big.Int))
	// Round half away from zero: 2*rem >= denom.
	twoRem := new(big.Int).Lsh(rem, 1)
	if twoRem.Cmp(scaled.Denom()) >= 0 {
		q.Add(q, big.NewInt(1))
	}

	// Validate precision: rounded scaled integer magnitude must be < 10^precision.
	limit := new(big.Int).Exp(ten, big.NewInt(int64(precision)), nil)
	if q.Cmp(limit) >= 0 {
		return Value{}, fmt.Errorf("numeric field overflow for numeric(%d,%d)", precision, scale)
	}

	resRat := new(big.Rat).SetFrac(q, powScale)
	if neg && q.Sign() != 0 {
		resRat.Neg(resRat)
	}
	f, _ := resRat.Float64()
	if math.IsInf(f, 0) || math.IsNaN(f) {
		return Value{}, fmt.Errorf("numeric field overflow for numeric(%d,%d)", precision, scale)
	}
	if resRat.Sign() != 0 && f == 0 {
		return Value{}, fmt.Errorf("numeric field underflow for numeric(%d,%d)", precision, scale)
	}
	return Float64Value(f), nil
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
		if u64, err := strconv.ParseUint(string(raw), 10, 64); err == nil {
			return Uint64Value(u64), nil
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

func (ce *CompiledExpr) evalMongoPathWithFound(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, bool, error) {
	if len(ce.args) != 2 {
		return MissingValue(), false, nil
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
			return Value{}, false, err
		}
	}
	if docVal.IsNullOrMissing() {
		return MissingValue(), false, nil
	}
	pathParts := ce.jsonPath
	if len(pathParts) == 0 {
		pv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, false, err
		}
		p := strings.TrimPrefix(pv.AsString(), "$.")
		p = strings.TrimPrefix(p, "$")
		if p == "" {
			return docVal, true, nil
		}
		pathParts = strings.Split(p, ".")
	}
	return evalMongoPathValueWithFound(docVal, pathParts, arena, ce.fn == fnMongoPath, isRawDoc, isRawBSON)
}

func evalMongoPathValue(docVal Value, parts []string, arena *ByteArena, flattenLeafArrays, isRawDoc, isRawBSON bool) (Value, error) {
	v, _, err := evalMongoPathValueWithFound(docVal, parts, arena, flattenLeafArrays, isRawDoc, isRawBSON)
	return v, err
}

func evalMongoPathValueWithFound(docVal Value, parts []string, arena *ByteArena, flattenLeafArrays, isRawDoc, isRawBSON bool) (Value, bool, error) {
	if len(parts) == 0 {
		return docVal, !docVal.IsNullOrMissing(), nil
	}
	switch docVal.Kind {
	case KindBytes:
		if !isRawDoc {
			return MissingValue(), false, nil
		}
		raw := docVal.Bytes
		if len(raw) == 0 {
			return MissingValue(), false, nil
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
					return MissingValue(), false, nil
				}
				return evalMongoPathValueWithFound(parsed, parts, arena, flattenLeafArrays, false, false)
			}
		}
		var out []Value
		traversedArray := false
		foundLeaf := false
		if err := traverseBSONDocMongoPath(bsoncore.Document(raw), parts, arena, flattenLeafArrays, &out, &traversedArray, &foundLeaf); err != nil {
			return Value{}, false, err
		}
		if flattenLeafArrays && !foundLeaf {
			if traversedArray && len(out) == 0 {
				return ArrayValue(nil), false, nil
			}
			return MissingValue(), false, nil
		}
		if len(out) == 0 {
			if (!flattenLeafArrays && traversedArray) || (flattenLeafArrays && foundLeaf) {
				return ArrayValue(nil), foundLeaf, nil
			}
			return MissingValue(), false, nil
		}
		if !traversedArray && len(out) == 1 {
			return out[0], foundLeaf, nil
		}
		return ArrayValue(out), foundLeaf, nil
	case KindObject, KindArray:
		var out []Value
		traversedArray := false
		foundLeaf := false
		traverseValueMongoPath(docVal, parts, flattenLeafArrays, &out, &traversedArray, &foundLeaf)
		if flattenLeafArrays && !foundLeaf {
			if traversedArray && len(out) == 0 {
				return ArrayValue(nil), false, nil
			}
			return MissingValue(), false, nil
		}
		if len(out) == 0 {
			if (!flattenLeafArrays && traversedArray) || (flattenLeafArrays && foundLeaf) {
				return ArrayValue(nil), foundLeaf, nil
			}
			return MissingValue(), false, nil
		}
		if !traversedArray && len(out) == 1 {
			return out[0], foundLeaf, nil
		}
		return ArrayValue(out), foundLeaf, nil
	default:
		return MissingValue(), false, nil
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
		if _, isIdx := parseNonNegArrayIndex(parts[0]); flattenLeafArrays && *traversedArray && !isIdx {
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
		if flattenLeafArrays && *traversedArray {
			*out = append(*out, MissingValue())
		}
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
	if idx, ok := parseNonNegArrayIndex(parts[0]); ok {
		if idx < len(vals) {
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
				default:
					*out = append(*out, MissingValue())
				}
			}
		} else {
			*out = append(*out, MissingValue())
		}
		return nil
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
		if _, isIdx := parseNonNegArrayIndex(parts[0]); flattenLeafArrays && *traversedArray && !isIdx {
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
		if idx, ok := parseNonNegArrayIndex(parts[0]); ok {
			if idx < len(v.Elems) {
				traverseValueMongoPath(v.Elems[idx], parts[1:], flattenLeafArrays, out, traversedArray, foundLeaf)
			} else {
				*out = append(*out, MissingValue())
			}
			return
		}
		for _, elem := range v.Elems {
			if elem.Kind == KindObject {
				*traversedArray = true
				traverseValueMongoPath(elem, parts, flattenLeafArrays, out, traversedArray, foundLeaf)
			}
		}
	default:
		if flattenLeafArrays && *traversedArray {
			*out = append(*out, MissingValue())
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

const regexpCacheMaxEntries = 256

type regexpMatchMode uint8

const (
	// regexpModeStream: pattern has no start-of-text/line or word-boundary anchors,
	// so streaming FindSubmatchIndex(src[pos:]) is exact with O(1) match memory.
	regexpModeStream regexpMatchMode = iota
	// regexpModeBeginTextOnly: pattern is root-anchored at start-of-text (\A or ^)
	// and has no line/word-boundary anchors, so it can match at most once at offset 0.
	regexpModeBeginTextOnly
	// regexpModeAnchored: pattern uses (?m)^, \b, \B, or non-root \A/^.
	regexpModeAnchored
)

type cachedRegexp struct {
	re   *regexp.Regexp
	mode regexpMatchMode
}

var regexpCache struct {
	mu sync.RWMutex
	m  map[string]cachedRegexp
}

func classifyRegexpMode(pat string) regexpMatchMode {
	syn, err := syntax.Parse(pat, syntax.Perl)
	if err != nil {
		return regexpModeAnchored
	}
	var hasBeginText, hasOtherAnchor bool
	var walk func(r *syntax.Regexp)
	walk = func(r *syntax.Regexp) {
		if r == nil || hasOtherAnchor {
			return
		}
		switch r.Op {
		case syntax.OpBeginText:
			hasBeginText = true
		case syntax.OpBeginLine, syntax.OpWordBoundary, syntax.OpNoWordBoundary:
			hasOtherAnchor = true
			return
		}
		for _, sub := range r.Sub {
			walk(sub)
		}
	}
	walk(syn)
	if hasOtherAnchor {
		return regexpModeAnchored
	}
	if !hasBeginText {
		return regexpModeStream
	}
	if isRootAnchoredBeginText(syn) {
		return regexpModeBeginTextOnly
	}
	return regexpModeAnchored
}

func isRootAnchoredBeginText(r *syntax.Regexp) bool {
	if r == nil {
		return false
	}
	switch r.Op {
	case syntax.OpBeginText:
		return true
	case syntax.OpConcat:
		return len(r.Sub) > 0 && isRootAnchoredBeginText(r.Sub[0])
	case syntax.OpCapture:
		return len(r.Sub) == 1 && isRootAnchoredBeginText(r.Sub[0])
	case syntax.OpAlternate:
		if len(r.Sub) == 0 {
			return false
		}
		for _, sub := range r.Sub {
			if !isRootAnchoredBeginText(sub) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func compileCachedRegexp(pat string) (*regexp.Regexp, regexpMatchMode, error) {
	regexpCache.mu.RLock()
	entry, ok := regexpCache.m[pat]
	regexpCache.mu.RUnlock()
	if ok {
		return entry.re, entry.mode, nil
	}
	ownedPat := strings.Clone(pat)
	re, err := regexp.Compile(ownedPat)
	if err != nil {
		return nil, regexpModeAnchored, err
	}
	mode := classifyRegexpMode(ownedPat)
	regexpCache.mu.Lock()
	if regexpCache.m == nil {
		regexpCache.m = make(map[string]cachedRegexp, 32)
	} else if len(regexpCache.m) >= regexpCacheMaxEntries {
		clear(regexpCache.m)
	}
	regexpCache.m[ownedPat] = cachedRegexp{re: re, mode: mode}
	regexpCache.mu.Unlock()
	return re, mode, nil
}

// translateSQLRegexpRepl converts SQL/PCRE-style replacement backreferences
// (\0..\9 and \\) into Go regexp expansion syntax (${0}..${9}), while escaping
// literal '$' characters as '$$' so Go's ReplaceAll treats them literally.
func translateSQLRegexpRepl(repl string) string {
	if !strings.ContainsAny(repl, `\$`) {
		return repl
	}
	var b strings.Builder
	b.Grow(len(repl) + 4)
	for i := 0; i < len(repl); i++ {
		c := repl[i]
		if c == '$' {
			b.WriteString("$$")
			continue
		}
		if c == '\\' && i+1 < len(repl) {
			next := repl[i+1]
			if next == '\\' {
				b.WriteByte('\\')
				i++
				continue
			}
			if next >= '0' && next <= '9' {
				b.WriteString("${")
				b.WriteByte(next)
				b.WriteByte('}')
				i++
				continue
			}
		}
		b.WriteByte(c)
	}
	return b.String()
}

func parse2Digits(a, b byte) (int, bool) {
	if a < '0' || a > '9' || b < '0' || b > '9' {
		return 0, false
	}
	return int(a-'0')*10 + int(b-'0'), true
}

func parse4Digits(a, b, c, d byte) (int, bool) {
	if a < '0' || a > '9' || b < '0' || b > '9' || c < '0' || c > '9' || d < '0' || d > '9' {
		return 0, false
	}
	return int(a-'0')*1000 + int(b-'0')*100 + int(c-'0')*10 + int(d-'0'), true
}

func daysInMonth(year, month int) int {
	switch month {
	case 4, 6, 9, 11:
		return 30
	case 2:
		if (year%4 == 0 && year%100 != 0) || year%400 == 0 {
			return 29
		}
		return 28
	default:
		return 31
	}
}

func validASCIIDateTimeSuffix(b []byte) bool {
	if len(b) == 0 {
		return true
	}
	if b[0] == '.' {
		i := 1
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
		if i == 1 {
			return false
		}
		b = b[i:]
		if len(b) == 0 {
			return true
		}
	}
	switch b[0] {
	case 'Z', 'z':
		return len(b) == 1
	case '+', '-':
		if len(b) == 6 && b[3] == ':' {
			h, hok := parse2Digits(b[1], b[2])
			m, mok := parse2Digits(b[4], b[5])
			return hok && mok && h <= 23 && m <= 59
		}
		if len(b) == 5 {
			h, hok := parse2Digits(b[1], b[2])
			m, mok := parse2Digits(b[3], b[4])
			return hok && mok && h <= 23 && m <= 59
		}
		return false
	default:
		return false
	}
}

func parseASCIIDate(b []byte) (year, month, day int, ok bool) {
	if len(b) != 10 || b[4] != '-' || b[7] != '-' {
		return 0, 0, 0, false
	}
	y, ok := parse4Digits(b[0], b[1], b[2], b[3])
	if !ok {
		return 0, 0, 0, false
	}
	mo, ok := parse2Digits(b[5], b[6])
	if !ok || mo < 1 || mo > 12 {
		return 0, 0, 0, false
	}
	d, ok := parse2Digits(b[8], b[9])
	if !ok || d < 1 || d > daysInMonth(y, mo) {
		return 0, 0, 0, false
	}
	return y, mo, d, true
}

func parseASCIIDateTimePrefix(b []byte) (year, month, day, hour, min, sec int, sep byte, ok bool) {
	if len(b) < 19 || b[4] != '-' || b[7] != '-' || (b[10] != ' ' && b[10] != 'T') || b[13] != ':' || b[16] != ':' {
		return 0, 0, 0, 0, 0, 0, 0, false
	}
	y, ok := parse4Digits(b[0], b[1], b[2], b[3])
	if !ok {
		return 0, 0, 0, 0, 0, 0, 0, false
	}
	mo, ok := parse2Digits(b[5], b[6])
	if !ok || mo < 1 || mo > 12 {
		return 0, 0, 0, 0, 0, 0, 0, false
	}
	d, ok := parse2Digits(b[8], b[9])
	if !ok || d < 1 || d > daysInMonth(y, mo) {
		return 0, 0, 0, 0, 0, 0, 0, false
	}
	h, ok := parse2Digits(b[11], b[12])
	if !ok || h > 23 {
		return 0, 0, 0, 0, 0, 0, 0, false
	}
	mi, ok := parse2Digits(b[14], b[15])
	if !ok || mi > 59 {
		return 0, 0, 0, 0, 0, 0, 0, false
	}
	s, ok := parse2Digits(b[17], b[18])
	if !ok || s > 59 {
		return 0, 0, 0, 0, 0, 0, 0, false
	}
	if !validASCIIDateTimeSuffix(b[19:]) {
		return 0, 0, 0, 0, 0, 0, 0, false
	}
	return y, mo, d, h, mi, s, b[10], true
}

func parseTimestampValue(v Value) (time.Time, bool) {
	switch v.Kind {
	case KindInt64:
		if v.tsUnit == tsUnitMicro {
			return time.UnixMicro(v.I64).UTC(), true
		}
		return time.Unix(v.I64, 0).UTC(), true
	case KindDateTime:
		return time.Unix(v.I64, 0).UTC(), true
	case KindUint64:
		if v.U64 > math.MaxInt64 {
			return time.Time{}, false
		}
		return time.Unix(int64(v.U64), 0).UTC(), true
	case KindFloat64:
		if math.IsNaN(v.F64) || math.IsInf(v.F64, 0) {
			return time.Time{}, false
		}
		return time.Unix(int64(v.F64), 0).UTC(), true
	case KindString, KindBytes:
		s := strings.TrimSpace(v.AsStringUnsafe())
		if s == "" {
			return time.Time{}, false
		}
		for _, layout := range [...]string{
			time.RFC3339Nano,
			time.RFC3339,
			"2006-01-02 15:04:05.999999999",
			"2006-01-02 15:04:05",
			"2006-01-02T15:04:05.999999999",
			"2006-01-02T15:04:05",
			"2006-01-02",
		} {
			if t, err := time.Parse(layout, s); err == nil {
				return t, true
			}
		}
		if t, ok := parseExtendedYearTimestamp(s); ok {
			return t, true
		}
		return time.Time{}, false
	default:
		return time.Time{}, false
	}
}

// parseExtendedYearTimestamp parses ISO-like timestamps with >4-digit years
// (e.g. "294276-12-31 23:59:59") or negative/BC years (e.g. "-4713-11-24 00:00:00")
// emitted by formatPGTimestampValue.
func parseExtendedYearTimestamp(s string) (time.Time, bool) {
	neg := false
	rest := s
	if strings.HasPrefix(rest, "-") {
		neg = true
		rest = rest[1:]
	}
	dash := strings.IndexByte(rest, '-')
	if dash < 1 || dash > 7 {
		return time.Time{}, false
	}
	year, err := strconv.Atoi(rest[:dash])
	if err != nil {
		return time.Time{}, false
	}
	if neg {
		year = -year
	}
	// Substitute a 4-digit leap/non-leap year matching year's leapness to reuse Go's layouts.
	refYear := "2001"
	if (year%4 == 0 && year%100 != 0) || year%400 == 0 {
		refYear = "2000"
	}
	norm := refYear + rest[dash:]
	for _, layout := range [...]string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05.999999999",
		"2006-01-02T15:04:05",
		"2006-01-02",
	} {
		if t, err := time.Parse(layout, norm); err == nil {
			return time.Date(year, t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), t.Location()), true
		}
	}
	return time.Time{}, false
}

func allocDateTruncBuf(arena *ByteArena) ([]byte, error) {
	if arena != nil {
		return arena.Alloc(19)
	}
	return make([]byte, 19), nil
}

func (ce *CompiledExpr) evalDateTrunc(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) != 2 {
		return NullValue(), nil
	}
	unit := ce.dateUnit
	if unit == dateUnitDynamic {
		uv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if uv.IsNullOrMissing() {
			return NullValue(), nil
		}
		if uv.Kind != KindString && uv.Kind != KindBytes {
			return Value{}, fmt.Errorf("DATE_TRUNC: unit must be a string")
		}
		var ok bool
		unit, ok = parseDateTruncUnit(uv.AsStringUnsafe())
		if !ok {
			return Value{}, fmt.Errorf("DATE_TRUNC: unsupported unit %q", uv.AsString())
		}
	}
	tv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if tv.IsNullOrMissing() {
		return NullValue(), nil
	}

	if unit <= dateUnitYear && (tv.Kind == KindString || tv.Kind == KindBytes) {
		b := tv.Bytes
		if _, _, _, _, _, _, sep, ok := parseASCIIDateTimePrefix(b); ok {
			if unit == dateUnitSecond && len(b) == 19 {
				return StringBytesValue(b), nil
			}
			dst, err := allocDateTruncBuf(arena)
			if err != nil {
				return Value{}, err
			}
			switch unit {
			case dateUnitSecond:
				copy(dst, b[:19])
			case dateUnitMinute:
				copy(dst[:16], b[:16])
				dst[16] = ':'
				dst[17] = '0'
				dst[18] = '0'
			case dateUnitHour:
				copy(dst[:13], b[:13])
				copy(dst[13:], ":00:00")
			case dateUnitDay:
				copy(dst[:10], b[:10])
				dst[10] = sep
				copy(dst[11:], "00:00:00")
			case dateUnitMonth:
				copy(dst[:7], b[:7])
				dst[7] = '-'
				dst[8] = '0'
				dst[9] = '1'
				dst[10] = sep
				copy(dst[11:], "00:00:00")
			case dateUnitYear:
				copy(dst[:4], b[:4])
				copy(dst[4:10], "-01-01")
				dst[10] = sep
				copy(dst[11:], "00:00:00")
			}
			return StringBytesValue(dst), nil
		}
		if _, _, _, ok := parseASCIIDate(b); ok {
			dst, err := allocDateTruncBuf(arena)
			if err != nil {
				return Value{}, err
			}
			switch unit {
			case dateUnitSecond, dateUnitMinute, dateUnitHour, dateUnitDay:
				copy(dst[:10], b[:10])
				copy(dst[10:], " 00:00:00")
			case dateUnitMonth:
				copy(dst[:7], b[:7])
				copy(dst[7:], "-01 00:00:00")
			case dateUnitYear:
				copy(dst[:4], b[:4])
				copy(dst[4:], "-01-01 00:00:00")
			}
			return StringBytesValue(dst), nil
		}
	}

	t, ok := parseTimestampValueW6(tv)
	if !ok {
		return NullValue(), nil
	}
	if unit > dateUnitYear {
		return evalDateTruncExtendedW6(unit, t, arena)
	}
	var trunc time.Time
	switch unit {
	case dateUnitSecond:
		trunc = time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), 0, t.Location())
	case dateUnitMinute:
		trunc = time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), 0, 0, t.Location())
	case dateUnitHour:
		trunc = time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), 0, 0, 0, t.Location())
	case dateUnitDay:
		trunc = time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, t.Location())
	case dateUnitMonth:
		trunc = time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, t.Location())
	case dateUnitYear:
		trunc = time.Date(t.Year(), time.January, 1, 0, 0, 0, 0, t.Location())
	}
	var tmp [32]byte
	out := trunc.AppendFormat(tmp[:0], "2006-01-02 15:04:05")
	if arena != nil {
		cp, err := arena.CopyBytes(out)
		if err != nil {
			return Value{}, err
		}
		return StringBytesValue(cp), nil
	}
	return StringBytesValue(bytes.Clone(out)), nil
}

func extractFromTime(field extractFieldKind, t time.Time) Value {
	switch field {
	case extractFieldYear:
		return Int64Value(int64(t.Year()))
	case extractFieldMonth:
		return Int64Value(int64(t.Month()))
	case extractFieldDay:
		return Int64Value(int64(t.Day()))
	case extractFieldHour:
		return Int64Value(int64(t.Hour()))
	case extractFieldMinute:
		return Int64Value(int64(t.Minute()))
	case extractFieldSecond:
		return Int64Value(int64(t.Second()))
	case extractFieldDOW:
		return Int64Value(int64(t.Weekday()))
	case extractFieldDOY:
		return Int64Value(int64(t.YearDay()))
	case extractFieldEpoch:
		return Int64Value(t.Unix())
	default:
		return extractFromTimeW6(field, t)
	}
}

func (ce *CompiledExpr) evalExtract(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) != 2 {
		return NullValue(), nil
	}
	field := ce.extractField
	if field == extractFieldDynamic {
		fv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if fv.IsNullOrMissing() {
			return NullValue(), nil
		}
		if fv.Kind != KindString && fv.Kind != KindBytes {
			return Value{}, fmt.Errorf("EXTRACT: field must be a string")
		}
		var ok bool
		field, ok = parseExtractField(fv.AsStringUnsafe())
		if !ok {
			return Value{}, fmt.Errorf("EXTRACT: unsupported field %q", fv.AsString())
		}
	}
	tv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if tv.IsNullOrMissing() {
		return NullValue(), nil
	}

	if tv.Kind == KindInt64 {
		if tv.tsUnit == tsUnitMicro {
			if field == extractFieldEpoch {
				return Float64Value(float64(tv.I64) / 1e6), nil
			}
			return extractFromTime(field, time.UnixMicro(tv.I64).UTC()), nil
		}
		if field == extractFieldEpoch {
			return Int64Value(tv.I64), nil
		}
		return extractFromTime(field, time.Unix(tv.I64, 0).UTC()), nil
	}

	if tv.Kind == KindString || tv.Kind == KindBytes {
		b := tv.Bytes
		if y, mo, d, h, mi, s, _, ok := parseASCIIDateTimePrefix(b); ok {
			switch field {
			case extractFieldYear:
				return Int64Value(int64(y)), nil
			case extractFieldMonth:
				return Int64Value(int64(mo)), nil
			case extractFieldDay:
				return Int64Value(int64(d)), nil
			case extractFieldHour:
				return Int64Value(int64(h)), nil
			case extractFieldMinute:
				return Int64Value(int64(mi)), nil
			case extractFieldSecond:
				return Int64Value(int64(s)), nil
			default:
				if len(b) == 19 {
					return extractFromTime(field, time.Date(y, time.Month(mo), d, h, mi, s, 0, time.UTC)), nil
				}
			}
		} else if y, mo, d, ok := parseASCIIDate(b); ok {
			switch field {
			case extractFieldYear:
				return Int64Value(int64(y)), nil
			case extractFieldMonth:
				return Int64Value(int64(mo)), nil
			case extractFieldDay:
				return Int64Value(int64(d)), nil
			case extractFieldHour, extractFieldMinute, extractFieldSecond:
				return Int64Value(0), nil
			default:
				return extractFromTime(field, time.Date(y, time.Month(mo), d, 0, 0, 0, 0, time.UTC)), nil
			}
		}
	}

	t, ok := parseTimestampValueW6(tv)
	if !ok {
		return NullValue(), nil
	}
	return extractFromTime(field, t), nil
}

func (ce *CompiledExpr) evalToHour(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) != 1 {
		return NullValue(), nil
	}
	tv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if tv.IsNullOrMissing() {
		return NullValue(), nil
	}
	if tv.Kind == KindInt64 && tv.tsUnit == tsUnitMicro {
		const hourUS = int64(3_600_000_000)
		hours := tv.I64 / hourUS
		if tv.I64 < 0 && tv.I64%hourUS != 0 {
			hours--
		}
		h := hours % 24
		if h < 0 {
			h += 24
		}
		return Int64Value(h), nil
	}
	t, ok := parseTimestampValue(tv)
	if !ok {
		return NullValue(), nil
	}
	return Int64Value(int64(t.UTC().Hour())), nil
}

func (ce *CompiledExpr) evalDateDiff(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) != 3 {
		return NullValue(), nil
	}
	uv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	sv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	ev, err := ce.args[2].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if uv.IsNullOrMissing() || sv.IsNullOrMissing() || ev.IsNullOrMissing() {
		return NullValue(), nil
	}
	if uv.Kind != KindString && uv.Kind != KindBytes {
		return Value{}, fmt.Errorf("DATE_DIFF: unit must be a string")
	}
	startUS, okS := scalarValueAsInt64(sv)
	endUS, okE := scalarValueAsInt64(ev)
	if !okS || !okE {
		ts, ok1 := parseTimestampValue(sv)
		te, ok2 := parseTimestampValue(ev)
		if !ok1 || !ok2 {
			return NullValue(), nil
		}
		startUS = ts.UTC().UnixMicro()
		endUS = te.UTC().UnixMicro()
	}
	diffUS := endUS - startUS
	switch strings.ToLower(strings.TrimSpace(uv.AsStringUnsafe())) {
	case "microsecond", "microseconds", "us":
		return Int64Value(diffUS), nil
	case "millisecond", "milliseconds", "ms":
		return Int64Value(diffUS / 1000), nil
	case "second", "seconds", "s":
		return Int64Value(diffUS / 1_000_000), nil
	case "minute", "minutes":
		return Int64Value(diffUS / 60_000_000), nil
	case "hour", "hours":
		return Int64Value(diffUS / 3_600_000_000), nil
	case "day", "days":
		return Int64Value(diffUS / 86_400_000_000), nil
	default:
		return Value{}, fmt.Errorf("DATE_DIFF: unsupported unit %q", uv.AsString())
	}
}

func (ce *CompiledExpr) evalRegexpReplace(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) != 3 {
		return NullValue(), nil
	}
	sv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if sv.IsNullOrMissing() {
		return NullValue(), nil
	}
	if sv.Kind != KindString && sv.Kind != KindBytes {
		return NullValue(), nil
	}
	if ce.fastURLHostExtract {
		return evalFastURLHostRegexpReplace(sv.Bytes, arena)
	}

	re := ce.re
	reMode := ce.reMode
	if re == nil {
		pv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if pv.IsNullOrMissing() {
			return NullValue(), nil
		}
		if pv.Kind != KindString && pv.Kind != KindBytes {
			return NullValue(), nil
		}
		re, reMode, err = compileCachedRegexp(pv.AsStringUnsafe())
		if err != nil {
			return Value{}, fmt.Errorf("REGEXP_REPLACE: invalid regex %q: %w", pv.AsString(), err)
		}
	}

	var replBytes []byte
	if ce.hasConstRepl {
		replBytes = ce.replBytes
	} else {
		rv, err := ce.args[2].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if rv.IsNullOrMissing() {
			return NullValue(), nil
		}
		if rv.Kind != KindString && rv.Kind != KindBytes {
			return NullValue(), nil
		}
		replBytes = []byte(translateSQLRegexpRepl(rv.AsStringUnsafe()))
	}

	out, err := replaceAllRegexpBounded(re, reMode, sv.Bytes, replBytes, arena)
	if err != nil {
		return Value{}, err
	}
	return StringBytesValue(out), nil
}

// replaceAllRegexpBounded performs global regexp replacement equivalent to
// re.ReplaceAll(src, repl), while streaming matches in O(1) memory whenever
// possible and enforcing arena's memory budget incrementally.
func replaceAllRegexpBounded(re *regexp.Regexp, mode regexpMatchMode, src, repl []byte, arena *ByteArena) ([]byte, error) {
	limit := arena.maxContiguousAlloc()
	hasDollar := bytes.IndexByte(repl, '$') >= 0

	var stackOut [256]byte
	out := stackOut[:0]
	var stackSeg [128]byte
	seg := stackSeg[:0]

	appendMatch := func(matchSrc []byte, loc []int, gap []byte) error {
		if limit >= 0 && int64(len(out))+int64(len(gap)) > limit {
			return ErrMemoryLimitExceeded
		}
		out = append(out, gap...)
		if !hasDollar {
			if limit >= 0 && int64(len(out))+int64(len(repl)) > limit {
				return ErrMemoryLimitExceeded
			}
			out = append(out, repl...)
			return nil
		}
		seg = re.Expand(seg[:0], repl, matchSrc, loc)
		if limit >= 0 && int64(len(out))+int64(len(seg)) > limit {
			return ErrMemoryLimitExceeded
		}
		out = append(out, seg...)
		return nil
	}

	finalize := func(tail []byte) ([]byte, error) {
		if limit >= 0 && int64(len(out))+int64(len(tail)) > limit {
			return nil, ErrMemoryLimitExceeded
		}
		out = append(out, tail...)
		if arena != nil {
			return arena.CopyBytes(out)
		}
		return bytes.Clone(out), nil
	}

	switch mode {
	case regexpModeBeginTextOnly:
		loc := re.FindSubmatchIndex(src)
		if loc == nil {
			return src, nil
		}
		if err := appendMatch(src, loc, src[:loc[0]]); err != nil {
			return nil, err
		}
		return finalize(src[loc[1]:])

	case regexpModeStream:
		pos := 0
		lastEnd := 0
		prevMatchEnd := -1
		matched := false
		for pos <= len(src) {
			sub := src[pos:]
			loc := re.FindSubmatchIndex(sub)
			if loc == nil {
				break
			}
			start := pos + loc[0]
			end := pos + loc[1]
			if start == end && start == prevMatchEnd {
				if end == len(src) {
					break
				}
				_, sz := utf8.DecodeRune(src[end:])
				if sz == 0 {
					sz = 1
				}
				pos = end + sz
				continue
			}
			matched = true
			if err := appendMatch(sub, loc, src[lastEnd:start]); err != nil {
				return nil, err
			}
			lastEnd = end
			prevMatchEnd = end
			if start == end {
				if end == len(src) {
					break
				}
				_, sz := utf8.DecodeRune(src[end:])
				if sz == 0 {
					sz = 1
				}
				pos = end + sz
			} else {
				pos = end
			}
		}
		if !matched {
			return src, nil
		}
		return finalize(src[lastEnd:])

	default: // regexpModeAnchored
		maxN := -1
		if limit >= 0 {
			perMatchBytes := int64(24 + 16*(re.NumSubexp()+1))
			maxMatches := int(limit / perMatchBytes)
			maxN = maxMatches + 1
		}
		matches := re.FindAllSubmatchIndex(src, maxN)
		if len(matches) == 0 {
			return src, nil
		}
		if maxN > 0 && len(matches) >= maxN {
			return nil, ErrMemoryLimitExceeded
		}
		lastEnd := 0
		for _, loc := range matches {
			if err := appendMatch(src, loc, src[lastEnd:loc[0]]); err != nil {
				return nil, err
			}
			lastEnd = loc[1]
		}
		return finalize(src[lastEnd:])
	}
}

func intOrUintSignMag(v Value) (neg bool, mag uint64) {
	if v.Kind == KindUint64 {
		return false, v.U64
	}
	if v.I64 < 0 {
		return true, uint64(-(v.I64 + 1)) + 1
	}
	return false, uint64(v.I64)
}

func nonNegMagnitudeValue(mag uint64) Value {
	if mag <= math.MaxInt64 {
		return Int64Value(int64(mag))
	}
	return Uint64Value(mag)
}

func signedNegMagnitudeValue(mag uint64, fallback float64) Value {
	if mag == 0 {
		return Int64Value(0)
	}
	const minInt64Mag = uint64(1) << 63
	if mag == minInt64Mag {
		return Int64Value(math.MinInt64)
	}
	if mag < minInt64Mag {
		return Int64Value(-int64(mag))
	}
	return Float64Value(fallback)
}

// evalUnsignedOrMixedIntBinary evaluates exact integer arithmetic when at least
// one operand is KindUint64 and both operands are integer kinds (KindInt64 or
// KindUint64). Results that fit exactly in int64 or uint64 preserve full 64-bit
// precision; overflow outside [math.MinInt64, math.MaxUint64] falls back to
// float64.
func evalUnsignedOrMixedIntBinary(op BinaryOp, lv, rv Value, semantics NullSemantics) (Value, error) {
	negA, magA := intOrUintSignMag(lv)
	negB, magB := intOrUintSignMag(rv)
	lf, _ := lv.AsFloat64()
	rf, _ := rv.AsFloat64()

	switch op {
	case OpAdd:
		if negA == negB {
			sum, carry := bits.Add64(magA, magB, 0)
			if carry == 0 {
				if negA {
					return signedNegMagnitudeValue(sum, lf+rf), nil
				}
				return nonNegMagnitudeValue(sum), nil
			}
			return Float64Value(lf + rf), nil
		}
		if magA >= magB {
			diff := magA - magB
			if negA {
				return signedNegMagnitudeValue(diff, lf+rf), nil
			}
			return nonNegMagnitudeValue(diff), nil
		}
		diff := magB - magA
		if negB {
			return signedNegMagnitudeValue(diff, lf+rf), nil
		}
		return nonNegMagnitudeValue(diff), nil

	case OpSub:
		// a - b == a + (-b)
		negB = !negB
		if negA == negB {
			sum, carry := bits.Add64(magA, magB, 0)
			if carry == 0 {
				if negA {
					return signedNegMagnitudeValue(sum, lf-rf), nil
				}
				return nonNegMagnitudeValue(sum), nil
			}
			return Float64Value(lf - rf), nil
		}
		if magA >= magB {
			diff := magA - magB
			if negA {
				return signedNegMagnitudeValue(diff, lf-rf), nil
			}
			return nonNegMagnitudeValue(diff), nil
		}
		diff := magB - magA
		if negB {
			return signedNegMagnitudeValue(diff, lf-rf), nil
		}
		return nonNegMagnitudeValue(diff), nil

	case OpMul:
		if magA == 0 || magB == 0 {
			return nonNegMagnitudeValue(0), nil
		}
		hi, lo := bits.Mul64(magA, magB)
		if hi != 0 {
			return Float64Value(lf * rf), nil
		}
		if negA != negB {
			return signedNegMagnitudeValue(lo, lf*rf), nil
		}
		return nonNegMagnitudeValue(lo), nil

	case OpDiv:
		if magB == 0 {
			if semantics == NullSemanticsMongo {
				return Value{}, errors.New("can't $divide by zero")
			}
			return NullValue(), nil
		}
		return Float64Value(lf / rf), nil

	case OpMod:
		if magB == 0 {
			if semantics == NullSemanticsMongo {
				return Value{}, errors.New("can't $mod by zero")
			}
			return NullValue(), nil
		}
		rem := magA % magB
		if rem == 0 {
			return nonNegMagnitudeValue(0), nil
		}
		if negA {
			return signedNegMagnitudeValue(rem, math.Mod(lf, rf)), nil
		}
		return nonNegMagnitudeValue(rem), nil
	}
	return NullValue(), nil
}

func floatStringHasNonZeroMantissa(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == 'e' || c == 'E' {
			break
		}
		if c >= '1' && c <= '9' {
			return true
		}
	}
	return false
}

func pgCastStringArg(v Value, target string) (string, error) {
	if v.Kind != KindString {
		return "", fmt.Errorf("cannot cast type %s to %s", v.Kind, strings.ToLower(target))
	}
	return strings.TrimSpace(v.AsStringUnsafe()), nil
}

func pgBadInput(typ string, v Value) error {
	return pgCastErr("22P02", "invalid input syntax for type %s: %q", typ, v.AsString())
}

// evalRegCastValue casts to REGCLASS/REGTYPE/REGPROC. Numeric input and
// unsigned all-digit strings are validated OIDs (returned as their decimal
// string); other strings must be well-formed, optionally schema-qualified or
// quoted identifiers (REGPROC may carry a balanced argument list).
func evalRegCastValue(v Value, target string, arena *ByteArena) (Value, error) {
	name := strings.ToLower(target)
	if v.Kind != KindString {
		oid, err := evalOIDCastValue(v)
		if err != nil {
			return Value{}, err
		}
		return scalarStringResult(strconv.FormatInt(oid.I64, 10), arena)
	}
	s := strings.TrimSpace(v.AsStringUnsafe())
	if s == "" || s[0] == '-' || s[0] == '+' {
		return Value{}, pgBadInput(name, v)
	}
	if s[0] >= '0' && s[0] <= '9' {
		oid, err := evalOIDCastValue(StringValue(s))
		if err != nil {
			return Value{}, err
		}
		return scalarStringResult(strconv.FormatInt(oid.I64, 10), arena)
	}
	if target == "REGTYPE" {
		if !validRegTypeW7(s) {
			return Value{}, pgBadInput(name, v)
		}
		return scalarStringResult(s, arena)
	}
	if !validRegIdent(s, target == "REGPROC") {
		return Value{}, pgBadInput(name, v)
	}
	return scalarStringResult(s, arena)
}

func validRegIdent(s string, allowArgs bool) bool {
	segLen, inQuote, quotedLen := 0, false, 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c < 0x20 || c == 0x7f:
			return false
		case inQuote:
			if c == '"' {
				if i+1 < len(s) && s[i+1] == '"' {
					i++
					quotedLen++
					continue
				}
				if quotedLen == 0 {
					return false
				}
				inQuote = false
				continue
			}
			quotedLen++
		case c == '"':
			inQuote, quotedLen = true, 0
			segLen++
		case c == '.':
			if segLen == 0 {
				return false
			}
			segLen = 0
		case c == '(':
			if !allowArgs || segLen == 0 || s[len(s)-1] != ')' {
				return false
			}
			args := s[i+1 : len(s)-1]
			return !strings.ContainsAny(args, "()\"")
		case c == ' ' || c == ')':
			return false
		default:
			segLen++
		}
	}
	return !inQuote && segLen > 0
}

func evalInetCastValue(v Value, target string, arena *ByteArena) (Value, error) {
	s, err := pgCastStringArg(v, target)
	if err != nil {
		return Value{}, err
	}
	bad := pgBadInput(strings.ToLower(target), v)
	if strings.Contains(s, "/") {
		pfx, perr := netip.ParsePrefix(s)
		if perr != nil {
			var ok bool
			if target == "CIDR" {
				pfx, ok = parsePGAbbrevCIDRW7(s)
			}
			if !ok {
				return Value{}, bad
			}
		} else if pfx.Addr().Zone() != "" {
			return Value{}, bad
		}
		if target == "CIDR" && pfx.Masked() != pfx {
			return Value{}, pgCastErr("22P02", "invalid cidr value: %q: value has bits set to right of mask", v.AsString())
		}
		if target == "INET" && pfx.Bits() == pfx.Addr().BitLen() {
			return scalarStringResult(pfx.Addr().String(), arena)
		}
		return scalarStringResult(pfx.String(), arena)
	}
	addr, aerr := netip.ParseAddr(s)
	if aerr != nil || addr.Zone() != "" {
		return Value{}, bad
	}
	if target == "CIDR" {
		return scalarStringResult(netip.PrefixFrom(addr, addr.BitLen()).String(), arena)
	}
	return scalarStringResult(addr.String(), arena)
}

func pgAllDigits(s string, maxLen int) bool {
	if s == "" || len(s) > maxLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func evalTimeTZCastValue(v Value, arena *ByteArena) (Value, error) {
	s, err := pgCastStringArg(v, "TIMETZ")
	if err != nil {
		return Value{}, err
	}
	bad := pgBadInput("time with time zone", v)
	clock, off := s, ""
	if i := strings.IndexAny(s, "+-Zz"); i >= 0 {
		clock, off = strings.TrimSpace(s[:i]), s[i:]
	}
	parts := strings.Split(clock, ":")
	if len(parts) < 2 || len(parts) > 3 {
		return Value{}, bad
	}
	var nums [3]int
	fracNonZero := false
	for i, part := range parts {
		if i == 2 {
			if sec, frac, ok := strings.Cut(part, "."); ok {
				if !pgAllDigits(frac, 6) {
					return Value{}, bad
				}
				fracNonZero = strings.Trim(frac, "0") != ""
				part = sec
			}
		}
		if !pgAllDigits(part, 2) {
			return Value{}, bad
		}
		nums[i], _ = strconv.Atoi(part)
	}
	if nums[0] > 24 || nums[1] > 59 || nums[2] > 59 || (nums[0] == 24 && (nums[1] != 0 || nums[2] != 0 || fracNonZero)) {
		return Value{}, fmt.Errorf("date/time field value out of range: %q", v.AsString())
	}
	if off == "" || off == "Z" || off == "z" {
		return scalarStringResult(clock+"+00", arena)
	}
	if off[0] != '+' && off[0] != '-' {
		return Value{}, bad
	}
	oparts := strings.Split(off[1:], ":")
	if len(oparts) > 3 {
		return Value{}, bad
	}
	var onum [3]int
	for i, part := range oparts {
		if !pgAllDigits(part, 2) {
			return Value{}, bad
		}
		onum[i], _ = strconv.Atoi(part)
	}
	if onum[0] > 15 || onum[1] > 59 || onum[2] > 59 {
		return Value{}, fmt.Errorf("time zone displacement out of range: %q", v.AsString())
	}
	return scalarStringResult(clock+off, arena)
}

// parseMoneyCents parses a PG money literal into exact int64 cents using
// integer arithmetic. At most one sign form is accepted.
func parseMoneyCents(s string) (neg bool, mag uint64, ok bool) {
	signs := 0
	if len(s) > 1 && s[0] == '(' && s[len(s)-1] == ')' {
		neg, signs, s = true, 1, strings.TrimSpace(s[1:len(s)-1])
	}
	if s != "" && (s[0] == '-' || s[0] == '+') {
		neg, signs, s = s[0] == '-', signs+1, s[1:]
	}
	s = strings.TrimPrefix(s, "$")
	if s != "" && (s[0] == '-' || s[0] == '+') {
		neg, signs, s = s[0] == '-', signs+1, s[1:]
	}
	if signs > 1 || s == "" {
		return false, 0, false
	}
	whole, frac, _ := strings.Cut(s, ".")
	if strings.Contains(frac, ",") || (whole == "" && frac == "") {
		return false, 0, false
	}
	if strings.Contains(whole, ",") {
		groups := strings.Split(whole, ",")
		for i, g := range groups {
			if (i == 0 && (len(g) < 1 || len(g) > 3)) || (i > 0 && len(g) != 3) {
				return false, 0, false
			}
		}
		whole = strings.Join(groups, "")
	}
	if (whole != "" && !pgAllDigits(whole, 40)) || (frac != "" && !pgAllDigits(frac, 1<<10)) {
		return false, 0, false
	}
	for _, c := range whole {
		d := uint64(c - '0')
		if mag > (math.MaxUint64-d)/10 {
			return false, 0, false
		}
		mag = mag*10 + d
	}
	if mag > (1<<63)/100 {
		return false, 0, false
	}
	mag *= 100
	frac += "000"
	mag += uint64(frac[0]-'0')*10 + uint64(frac[1]-'0')
	if frac[2] >= '5' {
		mag++
	}
	return neg, mag, true
}

func evalMoneyCastValue(v Value, arena *ByteArena) (Value, error) {
	var neg bool
	var mag uint64
	outOfRange := pgCastErr("22003", "value out of range for type money")
	switch v.Kind {
	case KindInt64:
		neg = v.I64 < 0
		mag = uint64(v.I64)
		if neg {
			mag = -mag
		}
		if mag > math.MaxUint64/100 {
			return Value{}, outOfRange
		}
		mag *= 100
	case KindUint64:
		if v.U64 > math.MaxUint64/100 {
			return Value{}, outOfRange
		}
		mag = v.U64 * 100
	case KindFloat64:
		r := math.Round(math.Abs(v.F64) * 100)
		if math.IsNaN(r) || math.IsInf(r, 0) || r >= 1<<63 {
			return Value{}, outOfRange
		}
		neg, mag = v.F64 < 0, uint64(r)
	case KindString:
		var ok bool
		neg, mag, ok = parseMoneyCents(strings.TrimSpace(v.AsStringUnsafe()))
		if !ok {
			return Value{}, pgBadInput("money", v)
		}
	default:
		return Value{}, fmt.Errorf("cannot cast type %s to money", v.Kind)
	}
	if mag == 0 {
		neg = false
	}
	if (!neg && mag > math.MaxInt64) || (neg && mag > 1<<63) {
		return Value{}, outOfRange
	}
	intPart := strconv.FormatUint(mag/100, 10)
	var sb strings.Builder
	if neg {
		sb.WriteByte('-')
	}
	sb.WriteByte('$')
	for i := 0; i < len(intPart); i++ {
		if i > 0 && (len(intPart)-i)%3 == 0 {
			sb.WriteByte(',')
		}
		sb.WriteByte(intPart[i])
	}
	fmt.Fprintf(&sb, ".%02d", mag%100)
	return scalarStringResult(sb.String(), arena)
}

var (
	pgIntervalISORe   = regexp.MustCompile(`^[+-]?p(?:[+-]?\d+(?:\.\d+)?[ymwd])*(?:t(?:[+-]?\d+(?:\.\d+)?[hms])*)?$`)
	pgIntervalClockRe = regexp.MustCompile(`^[+-]?\d+:\d{1,2}(?::\d{1,2}(?:\.\d+)?)?$`)
	pgIntervalNumRe   = regexp.MustCompile(`^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$`)
	pgIntervalNumUnit = regexp.MustCompile(`^([+-]?(?:\d+(?:\.\d*)?|\.\d+))([a-z]+)$`)
)

var pgIntervalUnits = map[string]bool{
	"us": true, "usec": true, "usecs": true, "microsecond": true, "microseconds": true,
	"ms": true, "msec": true, "msecs": true, "millisecond": true, "milliseconds": true,
	"s": true, "sec": true, "secs": true, "second": true, "seconds": true,
	"m": true, "min": true, "mins": true, "minute": true, "minutes": true,
	"h": true, "hr": true, "hrs": true, "hour": true, "hours": true,
	"d": true, "day": true, "days": true, "w": true, "week": true, "weeks": true,
	"mon": true, "mons": true, "month": true, "months": true,
	"y": true, "yr": true, "yrs": true, "year": true, "years": true,
	"dec": true, "decs": true, "decade": true, "decades": true,
	"c": true, "cent": true, "century": true, "centuries": true,
	"mil": true, "mils": true, "millennium": true, "millennia": true,
}

func validPGInterval(lower string) bool {
	if lower == "infinity" || lower == "-infinity" || lower == "+infinity" {
		return true
	}
	if strings.HasPrefix(lower, "p") || strings.HasPrefix(lower, "-p") || strings.HasPrefix(lower, "+p") {
		return pgIntervalISORe.MatchString(lower) && strings.ContainsAny(lower, "0123456789")
	}
	toks := strings.Fields(strings.ReplaceAll(lower, ",", " "))
	if len(toks) > 0 && toks[0] == "@" {
		toks = toks[1:]
	}
	if len(toks) > 0 && toks[len(toks)-1] == "ago" {
		toks = toks[:len(toks)-1]
	}
	if len(toks) == 0 {
		return false
	}
	for i := 0; i < len(toks); i++ {
		t := toks[i]
		switch {
		case pgIntervalClockRe.MatchString(t):
		case pgIntervalNumRe.MatchString(t):
			if i+1 < len(toks) && pgIntervalUnits[toks[i+1]] {
				i++
			} else if i+1 < len(toks) {
				return false
			}
		default:
			m := pgIntervalNumUnit.FindStringSubmatch(t)
			if m == nil || !pgIntervalUnits[m[2]] {
				return false
			}
		}
	}
	return true
}

func evalIntervalCastValue(v Value, arena *ByteArena) (Value, error) {
	s, err := pgCastStringArg(v, "INTERVAL")
	if err != nil {
		return Value{}, err
	}
	if s == "" || !validPGInterval(strings.ToLower(s)) {
		return Value{}, pgBadInput("interval", v)
	}
	return scalarStringResult(s, arena)
}
