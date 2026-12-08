package query

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"math/bits"
	"regexp"
	"regexp/syntax"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
	"unsafe"
)

const (
	maxRegexpPatternBytes = 64 << 10 // 64 KiB
	maxJSONBDepth         = 128
	maxJSONBPathDepth     = 128
	maxRegexpMatchesCount = 100000
)

func (ce *CompiledExpr) evalPGWave3Func(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	switch ce.fn {
	case fnPgInputIsValid:
		return ce.evalPgInputIsValid(tuple, meta, arena, semantics)
	case fnFormat:
		return ce.evalFormat(tuple, meta, arena, semantics)
	case fnWidthBucket:
		return ce.evalWidthBucket(tuple, meta, arena, semantics)
	case fnToChar:
		return ce.evalToChar(tuple, meta, arena, semantics)
	case fnToDate:
		return ce.evalToDate(tuple, meta, arena, semantics)
	case fnToTimestamp:
		return ce.evalToTimestamp(tuple, meta, arena, semantics)
	case fnToNumber:
		return ce.evalToNumber(tuple, meta, arena, semantics)
	case fnRegexpMatches:
		return ce.evalRegexpMatches(tuple, meta, arena, semantics)
	case fnRegexpInstr:
		return ce.evalRegexpInstr(tuple, meta, arena, semantics)
	case fnJsonbSet:
		return ce.evalJsonbModify(tuple, meta, arena, semantics, false)
	case fnJsonbInsert:
		return ce.evalJsonbModify(tuple, meta, arena, semantics, true)
	case fnJsonbPathExists:
		return ce.evalJsonbPathFunc(tuple, meta, arena, semantics, jpModeExists)
	case fnJsonbPathMatch:
		return ce.evalJsonbPathFunc(tuple, meta, arena, semantics, jpModeMatch)
	case fnJsonbPathQuery:
		return ce.evalJsonbPathFunc(tuple, meta, arena, semantics, jpModeQuery)
	case fnJsonbPathQueryFirst:
		return ce.evalJsonbPathFunc(tuple, meta, arena, semantics, jpModeQueryFirst)
	case fnJsonbPathQueryArray:
		return ce.evalJsonbPathFunc(tuple, meta, arena, semantics, jpModeQueryArray)
	case fnBoolEq, fnBoolNe, fnBoolLt, fnBoolGt, fnBoolLe, fnBoolGe:
		return ce.evalBoolCmpFunc(tuple, meta, arena, semantics)
	case fnBoolContext:
		return ce.evalBoolContext(tuple, meta, arena, semantics)
	case fnGCD:
		return ce.evalGCD(tuple, meta, arena, semantics)
	case fnLCM:
		return ce.evalLCM(tuple, meta, arena, semantics)
	case fnQuoteLiteral:
		return ce.evalQuoteLiteral(tuple, meta, arena, semantics, false)
	case fnQuoteNullable:
		return ce.evalQuoteLiteral(tuple, meta, arena, semantics, true)
	case fnQuoteIdent:
		return ce.evalQuoteIdent(tuple, meta, arena, semantics)
	case fnDateBin:
		return ce.evalDateBin(tuple, meta, arena, semantics)
	case fnPgSizeBytes:
		return ce.evalPgSizeBytes(tuple, meta, arena, semantics)
	case fnArrayFill:
		return ce.evalArrayFill(tuple, meta, arena, semantics)
	case fnRegexpSubstr:
		return ce.evalRegexpSubstr(tuple, meta, arena, semantics)
	default:
		return NullValue(), nil
	}
}

// ---------------------------------------------------------------------------
// 1. pg_input_is_valid(str, type_name) -> bool
// ---------------------------------------------------------------------------

func (ce *CompiledExpr) evalPgInputIsValid(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) != 2 {
		return Value{}, fmt.Errorf("pg_input_is_valid requires 2 arguments")
	}
	sv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	tv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if sv.IsNullOrMissing() || tv.IsNullOrMissing() {
		return NullValue(), nil
	}
	s, ok, err := scalarValueAsString(sv, arena)
	if err != nil || !ok {
		return NullValue(), err
	}
	tname, ok, err := scalarValueAsString(tv, arena)
	if err != nil || !ok {
		return NullValue(), err
	}

	return pgInputCheck(sv, s, tname)
}

// pgInputNormType normalizes a pg_input_* type name to its upper-case base
// name and type modifiers.
func pgInputNormType(tname string) (string, []int, error) {
	normType := strings.TrimSpace(tname)
	if len(normType) >= 11 && strings.EqualFold(normType[:11], "pg_catalog.") {
		normType = normType[11:]
	}
	base, mods, err := parseQueryCastTarget(normType)
	if err != nil {
		return "", nil, fmt.Errorf("type %q does not exist", tname)
	}
	// Collapse internal whitespace in multi-word type names like "double   precision".
	return collapseASCIIWhitespace(base), mods, nil
}

// pgInputCheck validates s against the named type, returning a bool Value.
func pgInputCheck(sv Value, s, tname string) (Value, error) {
	base, mods, err := pgInputNormType(tname)
	if err != nil {
		return Value{}, err
	}
	trimmed := strings.TrimSpace(s)
	switch base {
	case "INT2", "SMALLINT":
		return BoolValue(pgIsValidPGInt(trimmed, 16)), nil
	case "INT2VECTOR":
		for _, tok := range strings.Fields(trimmed) {
			if _, ok := pgParseInt2VectorElem(tok); !ok {
				return BoolValue(false), nil
			}
		}
		return BoolValue(true), nil
	case "INT4", "INT", "INTEGER":
		return BoolValue(pgIsValidPGInt(trimmed, 32)), nil
	case "INT8", "BIGINT", "INT64":
		return BoolValue(pgIsValidPGInt(trimmed, 64)), nil
	case "FLOAT4", "REAL":
		return BoolValue(pgIsValidFloat(trimmed, 32)), nil
	case "FLOAT8", "FLOAT", "FLOAT64", "DOUBLE", "DOUBLE PRECISION":
		return BoolValue(pgIsValidFloat(trimmed, 64)), nil
	case "BOOL", "BOOLEAN":
		return BoolValue(pgIsValidBool(trimmed)), nil
	case "NUMERIC", "DECIMAL":
		return BoolValue(pgIsValidNumeric(trimmed, mods)), nil
	case "JSON":
		if sv.Kind == KindString || sv.Kind == KindBytes {
			return BoolValue(json.Valid(sv.Bytes)), nil
		}
		return BoolValue(json.Valid([]byte(s))), nil
	case "JSONB":
		if sv.Kind == KindString || sv.Kind == KindBytes {
			return BoolValue(pgIsValidJSONB(sv.Bytes)), nil
		}
		return BoolValue(pgIsValidJSONB([]byte(s))), nil
	case "JSONPATH":
		ok, err := pgIsValidJSONPath(s)
		if err != nil {
			return Value{}, err
		}
		return BoolValue(ok), nil
	case "TEXT", "STRING", "NAME":
		return BoolValue(utf8.ValidString(s)), nil
	case "VARCHAR", "CHARACTER VARYING":
		if len(mods) > 1 {
			return Value{}, fmt.Errorf("type modifier is not allowed for type %s with %d modifiers", strings.ToLower(base), len(mods))
		}
		if !utf8.ValidString(s) {
			return BoolValue(false), nil
		}
		if len(mods) == 1 {
			if mods[0] < 1 || mods[0] > maxCharTypmod {
				return Value{}, fmt.Errorf("length for type %s must be between 1 and %d", strings.ToLower(base), maxCharTypmod)
			}
			// PG rejects strings longer than N unless the excess characters are all spaces.
			if !pgFitsCharLimit(s, mods[0]) {
				return BoolValue(false), nil
			}
		}
		return BoolValue(true), nil
	case "CHAR", "CHARACTER", "BPCHAR":
		if len(mods) > 1 {
			return Value{}, fmt.Errorf("type modifier is not allowed for type %s with %d modifiers", strings.ToLower(base), len(mods))
		}
		if !utf8.ValidString(s) {
			return BoolValue(false), nil
		}
		limit := 1
		if len(mods) == 1 {
			if mods[0] < 1 || mods[0] > maxCharTypmod {
				return Value{}, fmt.Errorf("length for type %s must be between 1 and %d", strings.ToLower(base), maxCharTypmod)
			}
			limit = mods[0]
		} else if base == "BPCHAR" {
			return BoolValue(true), nil
		}
		return BoolValue(pgFitsCharLimit(s, limit)), nil
	case "DATE":
		return BoolValue(pgIsValidDate(trimmed)), nil
	case "TIMESTAMP", "TIMESTAMP WITHOUT TIME ZONE", "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE":
		return BoolValue(pgIsValidTimestamp(trimmed)), nil
	case "UUID":
		return BoolValue(pgIsValidUUID(trimmed)), nil
	case "BYTEA":
		return BoolValue(pgIsValidBytea(s)), nil
	case "TSVECTOR":
		_, err := parseTSVector(s)
		return BoolValue(err == nil), nil
	case "TSQUERY":
		_, err := parseTSQuery(s, ftsConfigSimple, false)
		return BoolValue(err == nil), nil
	default:
		if v, handled, w7err := pgInputCheckW7(sv, base, mods); handled {
			return v, w7err
		}
		return Value{}, fmt.Errorf("type %q does not exist", tname)
	}
}

func collapseASCIIWhitespace(s string) string {
	var buf [64]byte
	if len(s) <= len(buf) {
		n := 0
		prevSpace := false
		for i := 0; i < len(s); i++ {
			c := s[i]
			if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
				if !prevSpace && n > 0 {
					buf[n] = ' '
					n++
					prevSpace = true
				}
				continue
			}
			buf[n] = c
			n++
			prevSpace = false
		}
		if n > 0 && buf[n-1] == ' ' {
			n--
		}
		return string(buf[:n])
	}
	return strings.Join(strings.Fields(s), " ")
}

func pgIsValidFloat(trimmed string, bitSize int) bool {
	if trimmed == "" {
		return false
	}
	// Reject Go's underscore digit separators (1_000) and hex floats (0x1p2) which PG does not accept.
	for i := 0; i < len(trimmed); i++ {
		if trimmed[i] == '_' || trimmed[i] == 'x' || trimmed[i] == 'X' {
			return false
		}
	}
	if strings.EqualFold(trimmed, "nan") || strings.EqualFold(trimmed, "+nan") || strings.EqualFold(trimmed, "-nan") ||
		strings.EqualFold(trimmed, "inf") || strings.EqualFold(trimmed, "+inf") || strings.EqualFold(trimmed, "-inf") ||
		strings.EqualFold(trimmed, "infinity") || strings.EqualFold(trimmed, "+infinity") || strings.EqualFold(trimmed, "-infinity") {
		return true
	}
	f, err := strconv.ParseFloat(trimmed, bitSize)
	if err != nil {
		return false
	}
	if bitSize == 32 {
		f32 := float32(f)
		if f32 == 0 && floatStringHasNonZeroMantissa(trimmed) {
			return false
		}
	} else {
		if f == 0 && floatStringHasNonZeroMantissa(trimmed) {
			return false
		}
	}
	return true
}

// ParsePGBool parses PostgreSQL boolean text input (case-insensitive,
// whitespace-trimmed, accepting all unambiguous PostgreSQL prefixes).
func ParsePGBool(s string) (bool, bool) {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || len(trimmed) > 5 {
		return false, false
	}
	var buf [5]byte
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		buf[i] = c
	}
	switch string(buf[:len(trimmed)]) {
	case "t", "tr", "tru", "true", "y", "ye", "yes", "on", "1":
		return true, true
	case "f", "fa", "fal", "fals", "false", "n", "no", "of", "off", "0":
		return false, true
	default:
		return false, false
	}
}

func pgIsValidBool(trimmed string) bool {
	_, ok := ParsePGBool(trimmed)
	return ok
}

func pgParseHex4(b []byte) (uint16, bool) {
	if len(b) < 4 {
		return 0, false
	}
	var v uint16
	for i := 0; i < 4; i++ {
		c := b[i]
		var d uint16
		switch {
		case c >= '0' && c <= '9':
			d = uint16(c - '0')
		case c >= 'a' && c <= 'f':
			d = uint16(c-'a') + 10
		case c >= 'A' && c <= 'F':
			d = uint16(c-'A') + 10
		default:
			return 0, false
		}
		v = (v << 4) | d
	}
	return v, true
}

// pgIsValidJSONB validates PostgreSQL jsonb input constraints on top of RFC 8259
// JSON syntax: rejects invalid UTF-8, \u0000 escapes, unpaired UTF-16 surrogates,
// and JSON numbers exceeding PostgreSQL's numeric range limits.
func pgIsValidJSONB(b []byte) bool {
	if !json.Valid(b) || !utf8.Valid(b) {
		return false
	}
	for i := 0; i < len(b); {
		c := b[i]
		if c == '"' {
			i++
			for i < len(b) {
				ch := b[i]
				if ch == '\\' {
					if i+1 >= len(b) {
						return false
					}
					esc := b[i+1]
					if esc == 'u' {
						u1, ok := pgParseHex4(b[i+2:])
						if !ok {
							return false
						}
						if u1 == 0 {
							// PostgreSQL jsonb rejects \u0000.
							return false
						}
						i += 6
						if u1 >= 0xDC00 && u1 <= 0xDFFF {
							// Unpaired low surrogate.
							return false
						}
						if u1 >= 0xD800 && u1 <= 0xDBFF {
							// High surrogate must be followed by a valid low surrogate \uDC00..\uDFFF.
							if i+6 > len(b) || b[i] != '\\' || b[i+1] != 'u' {
								return false
							}
							u2, ok := pgParseHex4(b[i+2:])
							if !ok || u2 < 0xDC00 || u2 > 0xDFFF {
								return false
							}
							i += 6
						}
						continue
					}
					i += 2
					continue
				}
				if ch == '"' {
					i++
					break
				}
				if ch == 0 {
					return false
				}
				i++
			}
			continue
		}
		if c == '-' || (c >= '0' && c <= '9') {
			start := i
			i++
			for i < len(b) {
				nc := b[i]
				if (nc >= '0' && nc <= '9') || nc == '.' || nc == 'e' || nc == 'E' || nc == '+' || nc == '-' {
					i++
					continue
				}
				break
			}
			if !pgIsValidNumeric(unsafe.String(&b[start], i-start), nil) {
				return false
			}
			continue
		}
		i++
	}
	return true
}

func pgIsValidNumeric(trimmed string, mods []int) bool {
	if trimmed == "" {
		return false
	}
	if strings.EqualFold(trimmed, "nan") {
		if len(mods) > 0 {
			prec := mods[0]
			scale := 0
			if len(mods) == 2 {
				scale = mods[1]
			}
			if prec < 1 || prec > 1000 || scale < -1000 || scale > 1000 {
				return false
			}
		}
		return true
	}
	if strings.EqualFold(trimmed, "infinity") || strings.EqualFold(trimmed, "+infinity") || strings.EqualFold(trimmed, "-infinity") ||
		strings.EqualFold(trimmed, "inf") || strings.EqualFold(trimmed, "+inf") || strings.EqualFold(trimmed, "-inf") {
		return len(mods) == 0
	}
	i := 0
	if trimmed[i] == '+' || trimmed[i] == '-' {
		i++
	}
	intStart := i
	intDigits := 0
	for i < len(trimmed) && trimmed[i] >= '0' && trimmed[i] <= '9' {
		intDigits++
		i++
	}
	fracDigits := 0
	if i < len(trimmed) && trimmed[i] == '.' {
		i++
		for i < len(trimmed) && trimmed[i] >= '0' && trimmed[i] <= '9' {
			fracDigits++
			i++
		}
	}
	if intDigits == 0 && fracDigits == 0 {
		return false
	}
	expVal := int64(0)
	if i < len(trimmed) && (trimmed[i] == 'e' || trimmed[i] == 'E') {
		i++
		expSignStart := i
		if i < len(trimmed) && (trimmed[i] == '+' || trimmed[i] == '-') {
			i++
		}
		expDigitStart := i
		for i < len(trimmed) && trimmed[i] >= '0' && trimmed[i] <= '9' {
			i++
		}
		if i == expDigitStart {
			return false
		}
		var err error
		expVal, err = strconv.ParseInt(trimmed[expSignStart:i], 10, 64)
		if err != nil {
			return false
		}
	}
	if i != len(trimmed) {
		return false
	}

	// Find most-significant non-zero digit power to enforce both PostgreSQL's
	// unconstrained numeric limits (131,072 integer digits, 16,383 fractional digits)
	// and numeric(p,s) bounds.
	const pgMaxNumericIntDigits int64 = 131072
	const pgMaxNumericFracDigits int64 = 16383
	// Overflow-safe check for fracDigits - expVal > pgMaxNumericFracDigits.
	if expVal < int64(fracDigits)-pgMaxNumericFracDigits {
		return false
	}
	fracStart := intStart + intDigits
	if fracStart < len(trimmed) && trimmed[fracStart] == '.' {
		fracStart++
	}
	hasNonZero := false
	var rawMsbPow int64
	for k := 0; k < intDigits; k++ {
		if trimmed[intStart+k] != '0' {
			rawMsbPow = int64(intDigits - 1 - k)
			hasNonZero = true
			break
		}
	}
	if !hasNonZero {
		for k := 0; k < fracDigits; k++ {
			if trimmed[fracStart+k] != '0' {
				rawMsbPow = int64(-1 - k)
				hasNonZero = true
				break
			}
		}
	}
	if !hasNonZero {
		return true
	}
	// Overflow-safe check for rawMsbPow + expVal + 1 > pgMaxNumericIntDigits.
	if expVal > pgMaxNumericIntDigits-rawMsbPow-1 {
		return false
	}
	msbPow := rawMsbPow + expVal

	if len(mods) == 0 {
		return true
	}
	prec := mods[0]
	scale := 0
	if len(mods) == 2 {
		scale = mods[1]
	}
	if prec < 1 || prec > 1000 || scale < -1000 || scale > 1000 {
		return false
	}
	maxIntDigits := int64(prec - scale)

	// Helper to read digit at 10^pow from the parsed mantissa+exponent without allocation.
	// Integer digits occupy raw powers [0 .. intDigits-1]; fractional digits occupy [-fracDigits .. -1].
	// With exponent expVal, digit at power p corresponds to raw power r = p - expVal.
	digitAtPow := func(p int64) byte {
		r := p - expVal
		if r >= 0 {
			if r >= int64(intDigits) {
				return '0'
			}
			return trimmed[intStart+intDigits-1-int(r)]
		}
		fIdx := -r - 1
		if fIdx >= int64(fracDigits) {
			return '0'
		}
		return trimmed[fracStart+int(fIdx)]
	}

	// Effective integer digits before rounding is msbPow + 1 (can be <= 0 for |x| < 1).
	if msbPow+1 > maxIntDigits {
		return false
	}
	if msbPow+1 < maxIntDigits {
		return true
	}

	// msbPow + 1 == maxIntDigits: check whether half-away-from-zero rounding at
	// scale carries all the way past msbPow and overflows maxIntDigits.
	roundPow := -int64(scale) - 1
	if digitAtPow(roundPow) < '5' {
		return true
	}
	// Rounding carries past msbPow iff every kept digit from msbPow down to -scale is '9'.
	for p := msbPow; p >= -int64(scale); p-- {
		if digitAtPow(p) != '9' {
			return true
		}
	}
	return false
}

func pgFitsCharLimit(s string, maxRunes int) bool {
	count := 0
	for i := 0; i < len(s); {
		r, sz := utf8.DecodeRuneInString(s[i:])
		if count >= maxRunes && r != ' ' {
			return false
		}
		count++
		i += sz
	}
	return true
}

func pgIsValidSpecialDateTime(trimmed string) bool {
	return strings.EqualFold(trimmed, "epoch") ||
		strings.EqualFold(trimmed, "infinity") ||
		strings.EqualFold(trimmed, "-infinity") ||
		strings.EqualFold(trimmed, "+infinity") ||
		strings.EqualFold(trimmed, "now") ||
		strings.EqualFold(trimmed, "today") ||
		strings.EqualFold(trimmed, "tomorrow") ||
		strings.EqualFold(trimmed, "yesterday")
}

func pgIsValidDate(trimmed string) bool {
	if trimmed == "" {
		return false
	}
	if pgIsValidSpecialDateTime(trimmed) {
		return true
	}
	for _, layout := range [...]string{
		"2006-01-02",
		"2006/01/02",
		"20060102",
		"Jan 2, 2006",
		"January 2, 2006",
		"2 Jan 2006",
		"02-Jan-2006",
	} {
		if t, err := time.Parse(layout, trimmed); err == nil {
			return t.Year() != 0
		}
	}
	return false
}

func pgIsValidTimestamp(trimmed string) bool {
	if trimmed == "" {
		return false
	}
	if pgIsValidSpecialDateTime(trimmed) {
		return true
	}
	// PostgreSQL MAX_TZDISP_HOUR = 15 (src/include/datatype/timestamp.h): ±15:59:59.
	const maxPGTZOffsetSec = 15*3600 + 59*60 + 59
	for _, layout := range [...]string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02T15:04:05.999999999Z07:00:00",
		"2006-01-02 15:04:05.999999999Z07:00:00",
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05.999999999-07",
		"2006-01-02 15:04:05Z07:00:00",
		"2006-01-02 15:04:05Z07:00",
		"2006-01-02 15:04:05-07",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05.999999999",
		"2006-01-02T15:04:05",
		"2006-01-02",
	} {
		if t, err := time.Parse(layout, trimmed); err == nil {
			if t.Year() == 0 {
				return false
			}
			if !pgHasValidTZOffsetSyntax(trimmed) {
				return false
			}
			_, offSec := t.Zone()
			if offSec < -maxPGTZOffsetSec || offSec > maxPGTZOffsetSec {
				return false
			}
			return true
		}
	}
	return false
}

// pgHasValidTZOffsetSyntax rejects timezone offset minutes/seconds >= 60
// (e.g. +01:60 or +01:00:60) that Go's time.Parse layouts accept without range-checking.
func pgHasValidTZOffsetSyntax(s string) bool {
	if len(s) >= 9 {
		tail := s[len(s)-9:]
		if (tail[0] == '+' || tail[0] == '-') && tail[3] == ':' && tail[6] == ':' &&
			tail[1] >= '0' && tail[1] <= '9' && tail[2] >= '0' && tail[2] <= '9' &&
			tail[4] >= '0' && tail[4] <= '9' && tail[5] >= '0' && tail[5] <= '9' &&
			tail[7] >= '0' && tail[7] <= '9' && tail[8] >= '0' && tail[8] <= '9' {
			mm := int(tail[4]-'0')*10 + int(tail[5]-'0')
			ss := int(tail[7]-'0')*10 + int(tail[8]-'0')
			if mm >= 60 || ss >= 60 {
				return false
			}
			return true
		}
	}
	if len(s) >= 6 {
		tail := s[len(s)-6:]
		if (tail[0] == '+' || tail[0] == '-') && tail[3] == ':' &&
			tail[1] >= '0' && tail[1] <= '9' && tail[2] >= '0' && tail[2] <= '9' &&
			tail[4] >= '0' && tail[4] <= '9' && tail[5] >= '0' && tail[5] <= '9' {
			mm := int(tail[4]-'0')*10 + int(tail[5]-'0')
			if mm >= 60 {
				return false
			}
		}
	}
	return true
}

func pgIsValidUUID(trimmed string) bool {
	if len(trimmed) >= 2 && trimmed[0] == '{' && trimmed[len(trimmed)-1] == '}' {
		trimmed = trimmed[1 : len(trimmed)-1]
	}
	hexCount := 0
	lastWasHyphen := false
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		if c == '-' {
			if lastWasHyphen || hexCount == 0 || hexCount >= 32 || hexCount%4 != 0 {
				return false
			}
			lastWasHyphen = true
			continue
		}
		if !isASCIIHexDigit(c) {
			return false
		}
		hexCount++
		if hexCount > 32 {
			return false
		}
		lastWasHyphen = false
	}
	return hexCount == 32 && !lastWasHyphen
}

func isASCIIHexDigit(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

// pgParsePGInt parses PostgreSQL 17 integer input syntax (decimal, 0x hex,
// 0o octal, 0b binary, and '_' digit separators) within the signed bitSize
// range. When ok is false, rangeErr distinguishes out-of-range valid syntax
// (true) from invalid input syntax (false).
func pgParsePGInt(s string, bitSize int) (val int64, rangeErr bool, ok bool) {
	if len(s) == 0 {
		return 0, false, false
	}
	var buf [128]byte
	n := 0
	i := 0
	if s[i] == '+' || s[i] == '-' {
		if s[i] == '-' {
			buf[n] = '-'
			n++
		}
		i++
	}
	if i >= len(s) {
		return 0, false, false
	}
	base := 10
	allowLeadingUnderscore := false
	if s[i] == '0' && i+1 < len(s) {
		switch s[i+1] {
		case 'x', 'X':
			base = 16
			i += 2
			allowLeadingUnderscore = true
		case 'o', 'O':
			base = 8
			i += 2
			allowLeadingUnderscore = true
		case 'b', 'B':
			base = 2
			i += 2
			allowLeadingUnderscore = true
		}
	}
	if i >= len(s) {
		return 0, false, false
	}
	isBaseDigit := func(c byte) bool {
		switch base {
		case 2:
			return c == '0' || c == '1'
		case 8:
			return c >= '0' && c <= '7'
		case 10:
			return c >= '0' && c <= '9'
		case 16:
			return isASCIIHexDigit(c)
		}
		return false
	}
	digits := 0
	prevUnderscore := false
	overflowBuf := false
	for ; i < len(s); i++ {
		c := s[i]
		if c == '_' {
			if prevUnderscore || (digits == 0 && !allowLeadingUnderscore) {
				return 0, false, false
			}
			prevUnderscore = true
			continue
		}
		if !isBaseDigit(c) {
			return 0, false, false
		}
		prevUnderscore = false
		if overflowBuf {
			continue
		}
		// Skip insignificant leading zeros so very long zero-padded literals fit in buf.
		if digits == 0 && c == '0' {
			digits = 1
			if n < len(buf) {
				buf[n] = '0'
				n++
			}
			continue
		}
		if digits == 1 && n > 0 && buf[n-1] == '0' && (n == 1 || buf[n-2] == '-') {
			buf[n-1] = c
			continue
		}
		if n >= len(buf) {
			overflowBuf = true
			continue
		}
		buf[n] = c
		n++
		digits++
	}
	if digits == 0 || prevUnderscore {
		return 0, false, false
	}
	if overflowBuf {
		return 0, true, false
	}
	parsed, err := strconv.ParseInt(unsafe.String(&buf[0], n), base, bitSize)
	if err != nil {
		if errors.Is(err, strconv.ErrRange) {
			return 0, true, false
		}
		return 0, false, false
	}
	return parsed, false, true
}

// pgIsValidPGInt validates PostgreSQL 17 integer input syntax (decimal, 0x hex,
// 0o octal, 0b binary, and '_' digit separators) within the signed bitSize range.
func pgIsValidPGInt(s string, bitSize int) bool {
	_, _, ok := pgParsePGInt(s, bitSize)
	return ok
}

func pgIsValidBytea(s string) bool {
	if strings.HasPrefix(s, "\\x") || strings.HasPrefix(s, "\\X") {
		hexPart := s[2:]
		hexCount := 0
		for i := 0; i < len(hexPart); i++ {
			c := hexPart[i]
			if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
				// Whitespace is only permitted between complete hex byte pairs.
				if hexCount%2 != 0 {
					return false
				}
				continue
			}
			if !isASCIIHexDigit(c) {
				return false
			}
			hexCount++
		}
		return hexCount%2 == 0
	}
	// Escape format: validate backslash sequences.
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' {
			if i+1 >= len(s) {
				return false
			}
			if s[i+1] == '\\' {
				i++
				continue
			}
			if i+3 >= len(s) {
				return false
			}
			d1, d2, d3 := s[i+1], s[i+2], s[i+3]
			if d1 < '0' || d1 > '3' || d2 < '0' || d2 > '7' || d3 < '0' || d3 > '7' {
				return false
			}
			i += 3
		}
	}
	return true
}

// ---------------------------------------------------------------------------
// 2. format(fmt_str, args...) -> string
// ---------------------------------------------------------------------------

func (ce *CompiledExpr) evalFormat(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) < 1 {
		return Value{}, fmt.Errorf("format requires at least 1 argument")
	}
	fv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if fv.IsNullOrMissing() {
		return NullValue(), nil
	}
	fmtStr, ok, err := scalarValueAsString(fv, arena)
	if err != nil || !ok {
		return NullValue(), err
	}

	// Evaluate all format arguments once.
	nArgs := len(ce.args) - 1
	argVals := make([]Value, nArgs)
	argStrs := make([]string, nArgs)
	argNull := make([]bool, nArgs)
	for i := 0; i < nArgs; i++ {
		v, err := ce.args[i+1].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		argVals[i] = v
		if v.IsNullOrMissing() {
			argNull[i] = true
			continue
		}
		s, _, err := scalarValueAsString(v, arena)
		if err != nil {
			return Value{}, err
		}
		argStrs[i] = s
	}

	// Two-pass streaming formatter: Pass 1 (dst == nil) validates all specifiers
	// and computes the exact output byte length with O(1) scratch memory; Pass 2
	// writes directly into the arena-allocated buffer.
	runPass := func(dst []byte) (int, error) {
		nextPos := 1 // 1-based next sequential argument
		totalBytes := 0
		litStart := 0

		addTotal := func(n int) error {
			if n < 0 || n > maxScalarStringBytes-totalBytes {
				return fmt.Errorf("format result exceeds maximum length of %d bytes", maxScalarStringBytes)
			}
			totalBytes += n
			return nil
		}

		for i := 0; i < len(fmtStr); {
			if fmtStr[i] != '%' {
				i++
				continue
			}
			if i > litStart {
				seg := fmtStr[litStart:i]
				if dst != nil {
					copy(dst[totalBytes:], seg)
					totalBytes += len(seg)
				} else if err := addTotal(len(seg)); err != nil {
					return 0, err
				}
			}
			i++ // skip '%'
			if i >= len(fmtStr) {
				return 0, fmt.Errorf("format: unterminated format() type specifier")
			}
			if fmtStr[i] == '%' {
				if dst != nil {
					dst[totalBytes] = '%'
					totalBytes++
				} else if err := addTotal(1); err != nil {
					return 0, err
				}
				i++
				litStart = i
				continue
			}

			// Parse optional position: digits followed by '$'
			argPos := -1
			if fmtStr[i] >= '0' && fmtStr[i] <= '9' {
				numStart := i
				for i < len(fmtStr) && fmtStr[i] >= '0' && fmtStr[i] <= '9' {
					i++
				}
				if i < len(fmtStr) && fmtStr[i] == '$' {
					pos, pErr := strconv.Atoi(fmtStr[numStart:i])
					if pErr != nil || pos < 1 {
						return 0, fmt.Errorf("format: invalid format() position %q", fmtStr[numStart:i])
					}
					argPos = pos
					i++ // skip '$'
				} else {
					i = numStart
				}
			}

			// Parse optional '-' flag
			leftAlign := false
			if i < len(fmtStr) && fmtStr[i] == '-' {
				leftAlign = true
				i++
			}

			// Parse optional width (integer or '*' or '*n$')
			width := 0
			if i < len(fmtStr) && fmtStr[i] == '*' {
				i++
				wPos := nextPos
				if i < len(fmtStr) && fmtStr[i] >= '0' && fmtStr[i] <= '9' {
					wStart := i
					for i < len(fmtStr) && fmtStr[i] >= '0' && fmtStr[i] <= '9' {
						i++
					}
					if i >= len(fmtStr) || fmtStr[i] != '$' {
						return 0, fmt.Errorf("format: invalid width position specifier")
					}
					pos, pErr := strconv.Atoi(fmtStr[wStart:i])
					if pErr != nil || pos < 1 {
						return 0, fmt.Errorf("format: invalid width position %q", fmtStr[wStart:i])
					}
					wPos = pos
					nextPos = wPos + 1
					i++ // skip '$'
				} else {
					nextPos++
				}
				if wPos < 1 || wPos > nArgs {
					return 0, fmt.Errorf("format: too few arguments for format()")
				}
				if !argNull[wPos-1] {
					wv, ok := pgFormatWidthInt64(argVals[wPos-1])
					if !ok {
						return 0, fmt.Errorf("format: width argument must be an integer")
					}
					if wv < -int64(maxScalarStringBytes) || wv > int64(maxScalarStringBytes) {
						return 0, fmt.Errorf("format: width %d exceeds maximum length of %d bytes", wv, maxScalarStringBytes)
					}
					width = int(wv)
				}
			} else if i < len(fmtStr) && fmtStr[i] >= '0' && fmtStr[i] <= '9' {
				wStart := i
				for i < len(fmtStr) && fmtStr[i] >= '0' && fmtStr[i] <= '9' {
					i++
				}
				wv, pErr := strconv.Atoi(fmtStr[wStart:i])
				if pErr != nil || wv > maxScalarStringBytes {
					return 0, fmt.Errorf("format: width exceeds maximum length of %d bytes", maxScalarStringBytes)
				}
				width = wv
			}
			if leftAlign && width > 0 {
				width = -width
			}

			if i >= len(fmtStr) {
				return 0, fmt.Errorf("format: unterminated format() type specifier")
			}
			specType := fmtStr[i]
			i++
			litStart = i

			if specType != 's' && specType != 'I' && specType != 'L' {
				return 0, fmt.Errorf("format: unrecognized format() type specifier %q", specType)
			}

			if argPos < 0 {
				argPos = nextPos
				nextPos++
			} else {
				nextPos = argPos + 1
			}
			if argPos < 1 || argPos > nArgs {
				return 0, fmt.Errorf("format: too few arguments for format()")
			}
			idx := argPos - 1
			isNull := argNull[idx]
			raw := argStrs[idx]

			var contentBytes int
			var contentRunes int
			quoteIdent := false
			switch specType {
			case 's':
				if !isNull {
					contentBytes = len(raw)
					contentRunes = utf8.RuneCountInString(raw)
				}
			case 'I':
				if isNull {
					return 0, fmt.Errorf("null values cannot be formatted as an SQL identifier")
				}
				if pgNeedsIdentQuoting(raw) {
					quoteIdent = true
					quotes := strings.Count(raw, "\"")
					contentBytes = len(raw) + quotes + 2
					contentRunes = utf8.RuneCountInString(raw) + quotes + 2
				} else {
					contentBytes = len(raw)
					contentRunes = len(raw)
				}
			case 'L':
				if isNull {
					contentBytes = 4
					contentRunes = 4
				} else {
					quotes := strings.Count(raw, "'")
					backslashes := strings.Count(raw, "\\")
					ePrefix := 0
					if backslashes > 0 {
						ePrefix = 1
					}
					contentBytes = len(raw) + quotes + backslashes + 2 + ePrefix
					contentRunes = utf8.RuneCountInString(raw) + quotes + backslashes + 2 + ePrefix
				}
			}

			absWidth := width
			leftPad := true
			if absWidth < 0 {
				absWidth = -absWidth
				leftPad = false
			}
			pad := 0
			if absWidth > contentRunes {
				pad = absWidth - contentRunes
			}

			if dst == nil {
				if err := addTotal(contentBytes); err != nil {
					return 0, err
				}
				if err := addTotal(pad); err != nil {
					return 0, err
				}
				continue
			}

			if leftPad && pad > 0 {
				for k := 0; k < pad; k++ {
					dst[totalBytes] = ' '
					totalBytes++
				}
			}
			switch specType {
			case 's':
				if !isNull {
					totalBytes += copy(dst[totalBytes:], raw)
				}
			case 'I':
				if quoteIdent {
					dst[totalBytes] = '"'
					totalBytes++
					for k := 0; k < len(raw); k++ {
						c := raw[k]
						if c == '"' {
							dst[totalBytes] = '"'
							totalBytes++
						}
						dst[totalBytes] = c
						totalBytes++
					}
					dst[totalBytes] = '"'
					totalBytes++
				} else {
					totalBytes += copy(dst[totalBytes:], raw)
				}
			case 'L':
				if isNull {
					totalBytes += copy(dst[totalBytes:], "NULL")
				} else {
					hasBackslash := strings.IndexByte(raw, '\\') >= 0
					if hasBackslash {
						dst[totalBytes] = 'E'
						totalBytes++
					}
					dst[totalBytes] = '\''
					totalBytes++
					for k := 0; k < len(raw); k++ {
						c := raw[k]
						if c == '\'' || (hasBackslash && c == '\\') {
							dst[totalBytes] = c
							totalBytes++
						}
						dst[totalBytes] = c
						totalBytes++
					}
					dst[totalBytes] = '\''
					totalBytes++
				}
			}
			if !leftPad && pad > 0 {
				for k := 0; k < pad; k++ {
					dst[totalBytes] = ' '
					totalBytes++
				}
			}
		}

		if litStart < len(fmtStr) {
			seg := fmtStr[litStart:]
			if dst != nil {
				totalBytes += copy(dst[totalBytes:], seg)
			} else if err := addTotal(len(seg)); err != nil {
				return 0, err
			}
		}
		return totalBytes, nil
	}

	totalBytes, err := runPass(nil)
	if err != nil {
		return Value{}, err
	}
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
	written, err := runPass(dst)
	if err != nil {
		return Value{}, err
	}
	return StringBytesValue(dst[:written]), nil
}

func pgFormatWidthInt64(v Value) (int64, bool) {
	switch v.Kind {
	case KindInt64:
		return v.I64, true
	case KindUint64:
		if v.U64 > math.MaxInt64 {
			return 0, false
		}
		return int64(v.U64), true
	case KindString, KindBytes:
		i, err := strconv.ParseInt(strings.TrimSpace(v.AsStringUnsafe()), 10, 64)
		if err != nil {
			return 0, false
		}
		return i, true
	default:
		return 0, false
	}
}

func pgNeedsIdentQuoting(s string) bool {
	if len(s) == 0 {
		return true
	}
	c0 := s[0]
	if !((c0 >= 'a' && c0 <= 'z') || c0 == '_') {
		return true
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '$') {
			return true
		}
	}
	// Quote all PostgreSQL 17 non-unreserved keywords (RESERVED_KEYWORD,
	// TYPE_FUNC_NAME_KEYWORD, and COL_NAME_KEYWORD) per PG quote_identifier.
	switch s {
	case // RESERVED_KEYWORD
		"all", "analyse", "analyze", "and", "any", "array", "as", "asc", "asymmetric",
		"both", "case", "cast", "check", "collate", "column", "constraint", "create",
		"current_catalog", "current_date", "current_role", "current_time", "current_timestamp",
		"current_user", "default", "deferrable", "desc", "distinct", "do", "else", "end",
		"except", "false", "fetch", "for", "foreign", "from", "grant", "group", "having",
		"in", "initially", "intersect", "into", "lateral", "leading", "limit", "localtime",
		"localtimestamp", "not", "null", "offset", "on", "only", "or", "order", "placing",
		"primary", "references", "returning", "select", "session_user", "some", "symmetric",
		"system_user", "table", "then", "to", "trailing", "true", "union", "unique", "user",
		"using", "variadic", "when", "where", "window", "with",
		// TYPE_FUNC_NAME_KEYWORD
		"authorization", "binary", "collation", "concurrently", "cross", "current_schema",
		"freeze", "full", "ilike", "inner", "is", "isnull", "join", "left", "like",
		"natural", "notnull", "outer", "overlaps", "right", "similar", "tablesample", "verbose",
		// COL_NAME_KEYWORD
		"between", "bigint", "bit", "boolean", "char", "character", "coalesce", "dec",
		"decimal", "exists", "extract", "float", "greatest", "grouping", "inout", "int",
		"integer", "interval", "json", "json_array", "json_arrayagg", "json_exists",
		"json_object", "json_objectagg", "json_query", "json_scalar", "json_serialize",
		"json_table", "json_value", "least", "merge_action", "national", "nchar", "none",
		"normalize", "nullif", "numeric", "out", "overlay", "position", "precision", "real",
		"row", "setof", "smallint", "substring", "time", "timestamp", "treat", "trim",
		"values", "varchar", "xmlattributes", "xmlconcat", "xmlelement", "xmlexists",
		"xmlforest", "xmlnamespaces", "xmlparse", "xmlpi", "xmlroot", "xmlserialize", "xmltable":
		return true
	}
	return false
}

// ---------------------------------------------------------------------------
// 3. width_bucket(operand, b1, b2, count) -> int64
// ---------------------------------------------------------------------------

func (ce *CompiledExpr) evalWidthBucket(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) != 4 {
		return Value{}, fmt.Errorf("width_bucket requires 4 arguments")
	}
	ov, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	b1v, err := ce.args[1].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	b2v, err := ce.args[2].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	cv, err := ce.args[3].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if ov.IsNullOrMissing() || b1v.IsNullOrMissing() || b2v.IsNullOrMissing() || cv.IsNullOrMissing() {
		return NullValue(), nil
	}
	count, ok := scalarValueAsInt64(cv)
	if !ok {
		return Value{}, fmt.Errorf("width_bucket: count must be an integer")
	}
	if count <= 0 {
		return Value{}, fmt.Errorf("count must be greater than zero")
	}

	// Exact integer fast path (preserves full 64-bit precision above 2^53,
	// including mixed signed int64 and unsigned uint64 arguments).
	isIntKind := func(k ValueKind) bool { return k == KindInt64 || k == KindUint64 }
	if ov.Kind == KindInt64 && b1v.Kind == KindInt64 && b2v.Kind == KindInt64 {
		return evalWidthBucketInt64(ov.I64, b1v.I64, b2v.I64, count)
	}
	if ov.Kind == KindUint64 && b1v.Kind == KindUint64 && b2v.Kind == KindUint64 {
		return evalWidthBucketUint64(ov.U64, b1v.U64, b2v.U64, count)
	}
	if isIntKind(ov.Kind) && isIntKind(b1v.Kind) && isIntKind(b2v.Kind) {
		return evalWidthBucketMixedInt(ov, b1v, b2v, count)
	}

	op, ok1 := ov.AsFloat64()
	b1, ok2 := b1v.AsFloat64()
	b2, ok3 := b2v.AsFloat64()
	if !ok1 || !ok2 || !ok3 {
		return Value{}, fmt.Errorf("width_bucket: operand and bounds must be numeric")
	}
	if math.IsNaN(b1) || math.IsNaN(b2) {
		return Value{}, fmt.Errorf("lower and upper bounds cannot be NaN")
	}
	if math.IsInf(b1, 0) || math.IsInf(b2, 0) {
		return Value{}, fmt.Errorf("lower and upper bounds cannot be infinite")
	}
	if b1 == b2 {
		return Value{}, fmt.Errorf("lower bound cannot equal upper bound")
	}
	if math.IsNaN(op) {
		return Value{}, fmt.Errorf("operand cannot be NaN")
	}

	var result int64
	if b1 < b2 {
		if op < b1 {
			return Int64Value(0), nil
		}
		if op >= b2 {
			if count == math.MaxInt64 {
				return Value{}, fmt.Errorf("width_bucket: bucket result overflows int64")
			}
			return Int64Value(count + 1), nil
		}
		result = widthBucketFloatRatio(op, b1, b2, count)
	} else {
		if op > b1 {
			return Int64Value(0), nil
		}
		if op <= b2 {
			if count == math.MaxInt64 {
				return Value{}, fmt.Errorf("width_bucket: bucket result overflows int64")
			}
			return Int64Value(count + 1), nil
		}
		result = widthBucketFloatRatioDesc(op, b1, b2, count)
	}
	return Int64Value(result), nil
}

func evalWidthBucketInt64(op, b1, b2, count int64) (Value, error) {
	if b1 == b2 {
		return Value{}, fmt.Errorf("lower bound cannot equal upper bound")
	}
	var num, den uint64
	if b1 < b2 {
		if op < b1 {
			return Int64Value(0), nil
		}
		if op >= b2 {
			if count == math.MaxInt64 {
				return Value{}, fmt.Errorf("width_bucket: bucket result overflows int64")
			}
			return Int64Value(count + 1), nil
		}
		num = uint64(op) - uint64(b1)
		den = uint64(b2) - uint64(b1)
	} else {
		if op > b1 {
			return Int64Value(0), nil
		}
		if op <= b2 {
			if count == math.MaxInt64 {
				return Value{}, fmt.Errorf("width_bucket: bucket result overflows int64")
			}
			return Int64Value(count + 1), nil
		}
		num = uint64(b1) - uint64(op)
		den = uint64(b1) - uint64(b2)
	}
	// Exact 128-bit floor((num * count) / den) + 1. Since num < den, quotient < count.
	hi, lo := bits.Mul64(num, uint64(count))
	q, _ := bits.Div64(hi, lo, den)
	return Int64Value(int64(q) + 1), nil
}

func valueToBigInt(v Value) *big.Int {
	if v.Kind == KindUint64 {
		return new(big.Int).SetUint64(v.U64)
	}
	return big.NewInt(v.I64)
}

func evalWidthBucketMixedInt(ov, b1v, b2v Value, count int64) (Value, error) {
	op := valueToBigInt(ov)
	b1 := valueToBigInt(b1v)
	b2 := valueToBigInt(b2v)
	cmpBounds := b1.Cmp(b2)
	if cmpBounds == 0 {
		return Value{}, fmt.Errorf("lower bound cannot equal upper bound")
	}
	var num, den *big.Int
	if cmpBounds < 0 {
		if op.Cmp(b1) < 0 {
			return Int64Value(0), nil
		}
		if op.Cmp(b2) >= 0 {
			if count == math.MaxInt64 {
				return Value{}, fmt.Errorf("width_bucket: bucket result overflows int64")
			}
			return Int64Value(count + 1), nil
		}
		num = new(big.Int).Sub(op, b1)
		den = new(big.Int).Sub(b2, b1)
	} else {
		if op.Cmp(b1) > 0 {
			return Int64Value(0), nil
		}
		if op.Cmp(b2) <= 0 {
			if count == math.MaxInt64 {
				return Value{}, fmt.Errorf("width_bucket: bucket result overflows int64")
			}
			return Int64Value(count + 1), nil
		}
		num = new(big.Int).Sub(b1, op)
		den = new(big.Int).Sub(b1, b2)
	}
	// Exact floor((num * count) / den) + 1. Since 0 <= num < den, quotient < count.
	prod := new(big.Int).Mul(num, big.NewInt(count))
	q := new(big.Int).Quo(prod, den)
	return Int64Value(q.Int64() + 1), nil
}

func evalWidthBucketUint64(op, b1, b2 uint64, count int64) (Value, error) {
	if b1 == b2 {
		return Value{}, fmt.Errorf("lower bound cannot equal upper bound")
	}
	var num, den uint64
	if b1 < b2 {
		if op < b1 {
			return Int64Value(0), nil
		}
		if op >= b2 {
			if count == math.MaxInt64 {
				return Value{}, fmt.Errorf("width_bucket: bucket result overflows int64")
			}
			return Int64Value(count + 1), nil
		}
		num = op - b1
		den = b2 - b1
	} else {
		if op > b1 {
			return Int64Value(0), nil
		}
		if op <= b2 {
			if count == math.MaxInt64 {
				return Value{}, fmt.Errorf("width_bucket: bucket result overflows int64")
			}
			return Int64Value(count + 1), nil
		}
		num = b1 - op
		den = b1 - b2
	}
	hi, lo := bits.Mul64(num, uint64(count))
	q, _ := bits.Div64(hi, lo, den)
	return Int64Value(int64(q) + 1), nil
}

func widthBucketFloatRatio(op, b1, b2 float64, count int64) int64 {
	num := op - b1
	den := b2 - b1
	if math.IsInf(den, 0) || math.IsInf(num, 0) || count > (1<<53) {
		// Exact fallback via big.Float when b2 - b1 overflows float64 or count exceeds float64 exact integer precision (2^53).
		bfOp := new(big.Float).SetPrec(128).SetFloat64(op)
		bfB1 := new(big.Float).SetPrec(128).SetFloat64(b1)
		bfB2 := new(big.Float).SetPrec(128).SetFloat64(b2)
		bfNum := new(big.Float).SetPrec(128).Sub(bfOp, bfB1)
		bfDen := new(big.Float).SetPrec(128).Sub(bfB2, bfB1)
		bfRatio := new(big.Float).SetPrec(128).Quo(bfNum, bfDen)
		bfRatio.Mul(bfRatio, new(big.Float).SetPrec(128).SetInt64(count))
		b, _ := bfRatio.Int64()
		if b < 0 {
			b = 0
		}
		if b >= count {
			return count
		}
		return b + 1
	}
	return widthBucketFloatScaled(num, den, count)
}

func widthBucketFloatRatioDesc(op, b1, b2 float64, count int64) int64 {
	num := b1 - op
	den := b1 - b2
	if math.IsInf(den, 0) || math.IsInf(num, 0) || count > (1<<53) {
		bfOp := new(big.Float).SetPrec(128).SetFloat64(op)
		bfB1 := new(big.Float).SetPrec(128).SetFloat64(b1)
		bfB2 := new(big.Float).SetPrec(128).SetFloat64(b2)
		bfNum := new(big.Float).SetPrec(128).Sub(bfB1, bfOp)
		bfDen := new(big.Float).SetPrec(128).Sub(bfB1, bfB2)
		bfRatio := new(big.Float).SetPrec(128).Quo(bfNum, bfDen)
		bfRatio.Mul(bfRatio, new(big.Float).SetPrec(128).SetInt64(count))
		b, _ := bfRatio.Int64()
		if b < 0 {
			b = 0
		}
		if b >= count {
			return count
		}
		return b + 1
	}
	return widthBucketFloatScaled(num, den, count)
}

func widthBucketFloatScaled(num, den float64, count int64) int64 {
	frac := num / den
	if frac <= 0 || math.IsNaN(frac) {
		return 1
	}
	if frac >= 1 {
		return count
	}
	prod := math.Floor(frac * float64(count))
	// Guard before converting float64 to int64: float64(math.MaxInt64) rounds up
	// to 2^63 (9223372036854775808.0), which would overflow int64(prod) to MinInt64.
	if prod >= float64(count) || prod >= 9223372036854775808.0 {
		return count
	}
	if prod < 0 {
		return 1
	}
	b := int64(prod)
	if b >= count {
		return count
	}
	return b + 1
}

// ---------------------------------------------------------------------------
// 4. to_char(val, fmt), to_date(str, fmt), to_timestamp(epoch | str, fmt), to_number(str, fmt)
// ---------------------------------------------------------------------------

var (
	pgMonthFullUpper = [...]string{"", "JANUARY", "FEBRUARY", "MARCH", "APRIL", "MAY", "JUNE", "JULY", "AUGUST", "SEPTEMBER", "OCTOBER", "NOVEMBER", "DECEMBER"}
	pgMonthFullTitle = [...]string{"", "January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"}
	pgMonthFullLower = [...]string{"", "january", "february", "march", "april", "may", "june", "july", "august", "september", "october", "november", "december"}
	pgMonthAbbrUpper = [...]string{"", "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"}
	pgMonthAbbrTitle = [...]string{"", "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"}
	pgMonthAbbrLower = [...]string{"", "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"}

	pgDayFullUpper = [...]string{"SUNDAY", "MONDAY", "TUESDAY", "WEDNESDAY", "THURSDAY", "FRIDAY", "SATURDAY"}
	pgDayFullTitle = [...]string{"Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"}
	pgDayFullLower = [...]string{"sunday", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday"}
	pgDayAbbrUpper = [...]string{"SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"}
	pgDayAbbrTitle = [...]string{"Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"}
	pgDayAbbrLower = [...]string{"sun", "mon", "tue", "wed", "thu", "fri", "sat"}
)

func (ce *CompiledExpr) evalToChar(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) != 2 {
		return Value{}, fmt.Errorf("to_char requires 2 arguments")
	}
	vv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	fv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if vv.IsNullOrMissing() || fv.IsNullOrMissing() {
		return NullValue(), nil
	}
	fmtStr, ok, err := scalarValueAsString(fv, arena)
	if err != nil || !ok {
		return NullValue(), err
	}
	if len(fmtStr) > maxScalarStringBytes {
		return Value{}, fmt.Errorf("to_char format length %d exceeds maximum %d bytes", len(fmtStr), maxScalarStringBytes)
	}

	switch vv.Kind {
	case KindInt64, KindUint64, KindFloat64:
		out, err := pgFormatNumber(vv, fmtStr, arena)
		if err != nil {
			return Value{}, err
		}
		return scalarStringResult(out, arena)
	case KindDateTime:
		t := time.UnixMilli(vv.I64).UTC()
		return pgFormatTimestampValue(t, fmtStr, arena)
	case KindString, KindBytes:
		if t, ok := parseTimestampValue(vv); ok {
			return pgFormatTimestampValue(t, fmtStr, arena)
		}
		// Fallback: numeric string formatted with numeric template.
		s := strings.TrimSpace(vv.AsStringUnsafe())
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			out, err := pgFormatNumber(Float64Value(f), fmtStr, arena)
			if err != nil {
				return Value{}, err
			}
			return scalarStringResult(out, arena)
		}
		return Value{}, fmt.Errorf("to_char: cannot parse value %q as timestamp or number", vv.AsString())
	default:
		return Value{}, fmt.Errorf("to_char: unsupported value type %s", vv.Kind)
	}
}

func pgFormatTimestampValue(t time.Time, fmtStr string, arena *ByteArena) (Value, error) {
	n, err := pgFormatTimestampInto(t, fmtStr, arena, nil)
	if err != nil {
		return Value{}, err
	}
	if n == 0 {
		return StringValue(""), nil
	}
	var dst []byte
	if arena != nil {
		dst, err = arena.Alloc(n)
		if err != nil {
			return Value{}, err
		}
	} else {
		dst = make([]byte, n)
	}
	if _, err := pgFormatTimestampInto(t, fmtStr, arena, dst); err != nil {
		return Value{}, err
	}
	return StringBytesValue(dst), nil
}

func pgFormatTimestampInto(t time.Time, fmtStr string, arena *ByteArena, dst []byte) (int, error) {
	maxOut := maxScalarStringBytes
	arenaBounded := false
	if arena != nil && arena.maxBytes > 0 {
		rem := arena.maxBytes - arena.UsedBytes()
		if rem < 0 {
			rem = 0
		}
		if rem < int64(maxOut) {
			maxOut = int(rem)
			arenaBounded = true
		}
	}
	outLen := 0
	checkGrow := func(n int) error {
		if dst != nil {
			if n > len(dst)-outLen {
				return fmt.Errorf("to_char internal buffer overflow")
			}
			return nil
		}
		if n > maxOut-outLen {
			if arenaBounded {
				return fmt.Errorf("%w: to_char timestamp output (%d bytes) exceeds remaining memory budget (%d bytes)", ErrMemoryLimitExceeded, outLen+n, maxOut)
			}
			return fmt.Errorf("to_char result exceeds maximum length of %d bytes", maxScalarStringBytes)
		}
		return nil
	}
	appendByte := func(b byte) error {
		if err := checkGrow(1); err != nil {
			return err
		}
		if dst != nil {
			dst[outLen] = b
		}
		outLen++
		return nil
	}
	appendBounded := func(b string) error {
		if err := checkGrow(len(b)); err != nil {
			return err
		}
		if dst != nil {
			copy(dst[outLen:], b)
		}
		outLen += len(b)
		return nil
	}
	lastNumVal := 0
	hasNumVal := false
	appendIntPad := func(val int, width int, fm bool) error {
		lastNumVal = val
		hasNumVal = true
		var tmp [32]byte
		s := strconv.AppendInt(tmp[:0], int64(val), 10)
		if !fm && len(s) < width {
			pad := width - len(s)
			if err := checkGrow(pad + len(s)); err != nil {
				return err
			}
			if dst != nil {
				for k := 0; k < pad; k++ {
					dst[outLen+k] = '0'
				}
				copy(dst[outLen+pad:], s)
			}
			outLen += pad + len(s)
			return nil
		}
		return appendBounded(string(s))
	}
	appendNamePad := func(name string, fm bool) error {
		if err := appendBounded(name); err != nil {
			return err
		}
		if !fm && len(name) < 9 {
			pad := 9 - len(name)
			if err := checkGrow(pad); err != nil {
				return err
			}
			if dst != nil {
				for k := 0; k < pad; k++ {
					dst[outLen+k] = ' '
				}
			}
			outLen += pad
		}
		return nil
	}

	for i := 0; i < len(fmtStr); {
		if fmtStr[i] == '"' {
			i++
			for i < len(fmtStr) && fmtStr[i] != '"' {
				if fmtStr[i] == '\\' && i+1 < len(fmtStr) {
					i++
				}
				if err := appendByte(fmtStr[i]); err != nil {
					return 0, err
				}
				i++
			}
			if i < len(fmtStr) && fmtStr[i] == '"' {
				i++
			}
			continue
		}

		fm := false
		if i+2 <= len(fmtStr) && (fmtStr[i:i+2] == "FM" || fmtStr[i:i+2] == "fm") {
			fm = true
			i += 2
			if i >= len(fmtStr) {
				break
			}
		}

		rest := fmtStr[i:]
		hasNumVal = false
		var err error
		switch {
		case hasPrefixFold(rest, "IYYY"):
			isoY, _ := t.ISOWeek()
			err = appendIntPad(isoY, 4, fm)
			i += 4
		case hasPrefixFold(rest, "IYY"):
			isoY, _ := t.ISOWeek()
			err = appendIntPad(isoY%1000, 3, fm)
			i += 3
		case hasPrefixFold(rest, "IY"):
			isoY, _ := t.ISOWeek()
			err = appendIntPad(isoY%100, 2, fm)
			i += 2
		case hasPrefixFold(rest, "IW"):
			_, isoW := t.ISOWeek()
			err = appendIntPad(isoW, 2, fm)
			i += 2
		case hasPrefixFold(rest, "IDDD"):
			err = appendIntPad(pgISODayOfYearW7(t), 3, fm)
			i += 4
		case hasPrefixFold(rest, "YYYY"):
			err = appendIntPad(t.Year(), 4, fm)
			i += 4
		case hasPrefixFold(rest, "YYY"):
			err = appendIntPad(t.Year()%1000, 3, fm)
			i += 3
		case hasPrefixFold(rest, "YY"):
			err = appendIntPad(t.Year()%100, 2, fm)
			i += 2
		case hasPrefixFold(rest, "MONTH"):
			m := int(t.Month())
			switch {
			case strings.HasPrefix(rest, "MONTH"):
				err = appendNamePad(pgMonthFullUpper[m], fm)
			case strings.HasPrefix(rest, "Month"):
				err = appendNamePad(pgMonthFullTitle[m], fm)
			default:
				err = appendNamePad(pgMonthFullLower[m], fm)
			}
			i += 5
		case hasPrefixFold(rest, "MON"):
			m := int(t.Month())
			switch {
			case strings.HasPrefix(rest, "MON"):
				err = appendBounded(pgMonthAbbrUpper[m])
			case strings.HasPrefix(rest, "Mon"):
				err = appendBounded(pgMonthAbbrTitle[m])
			default:
				err = appendBounded(pgMonthAbbrLower[m])
			}
			i += 3
		case hasPrefixFold(rest, "MM"):
			err = appendIntPad(int(t.Month()), 2, fm)
			i += 2
		case hasPrefixFold(rest, "DDD"):
			err = appendIntPad(t.YearDay(), 3, fm)
			i += 3
		case hasPrefixFold(rest, "DD"):
			err = appendIntPad(t.Day(), 2, fm)
			i += 2
		case hasPrefixFold(rest, "DAY"):
			wd := int(t.Weekday())
			switch {
			case strings.HasPrefix(rest, "DAY"):
				err = appendNamePad(pgDayFullUpper[wd], fm)
			case strings.HasPrefix(rest, "Day"):
				err = appendNamePad(pgDayFullTitle[wd], fm)
			default:
				err = appendNamePad(pgDayFullLower[wd], fm)
			}
			i += 3
		case hasPrefixFold(rest, "DY"):
			wd := int(t.Weekday())
			switch {
			case strings.HasPrefix(rest, "DY"):
				err = appendBounded(pgDayAbbrUpper[wd])
			case strings.HasPrefix(rest, "Dy"):
				err = appendBounded(pgDayAbbrTitle[wd])
			default:
				err = appendBounded(pgDayAbbrLower[wd])
			}
			i += 2
		case hasPrefixFold(rest, "ID"):
			id := int(t.Weekday())
			if id == 0 {
				id = 7
			}
			err = appendIntPad(id, 1, fm)
			i += 2
		case hasPrefixFold(rest, "HH24"):
			err = appendIntPad(t.Hour(), 2, fm)
			i += 4
		case hasPrefixFold(rest, "HH12"):
			h := t.Hour() % 12
			if h == 0 {
				h = 12
			}
			err = appendIntPad(h, 2, fm)
			i += 4
		case hasPrefixFold(rest, "HH"):
			h := t.Hour() % 12
			if h == 0 {
				h = 12
			}
			err = appendIntPad(h, 2, fm)
			i += 2
		case hasPrefixFold(rest, "MI"):
			err = appendIntPad(t.Minute(), 2, fm)
			i += 2
		case hasPrefixFold(rest, "SSSS"):
			err = appendIntPad(t.Hour()*3600+t.Minute()*60+t.Second(), 1, fm)
			i += 4
		case hasPrefixFold(rest, "SS"):
			err = appendIntPad(t.Second(), 2, fm)
			i += 2
		case hasPrefixFold(rest, "MS"):
			err = appendIntPad(t.Nanosecond()/1_000_000, 3, fm)
			i += 2
		case hasPrefixFold(rest, "US"):
			err = appendIntPad(t.Nanosecond()/1_000, 6, fm)
			i += 2
		case len(rest) >= 3 && hasPrefixFold(rest, "FF") && rest[2] >= '1' && rest[2] <= '6':
			digits := int(rest[2] - '0')
			div := 1_000_000_000
			for k := 0; k < digits; k++ {
				div /= 10
			}
			err = appendIntPad(t.Nanosecond()/div, digits, fm)
			i += 3
		case hasPrefixFold(rest, "A.M.") || hasPrefixFold(rest, "P.M."):
			isUpper := rest[0] == 'A' || rest[0] == 'P'
			if t.Hour() < 12 {
				if isUpper {
					err = appendBounded("A.M.")
				} else {
					err = appendBounded("a.m.")
				}
			} else {
				if isUpper {
					err = appendBounded("P.M.")
				} else {
					err = appendBounded("p.m.")
				}
			}
			i += 4
		case hasPrefixFold(rest, "AM") || hasPrefixFold(rest, "PM"):
			isUpper := rest[0] == 'A' || rest[0] == 'P'
			if t.Hour() < 12 {
				if isUpper {
					err = appendBounded("AM")
				} else {
					err = appendBounded("am")
				}
			} else {
				if isUpper {
					err = appendBounded("PM")
				} else {
					err = appendBounded("pm")
				}
			}
			i += 2
		case hasPrefixFold(rest, "TZH"):
			_, off := t.Zone()
			sign := "+"
			if off < 0 {
				sign = "-"
				off = -off
			}
			err = appendBounded(fmt.Sprintf("%s%02d", sign, off/3600))
			i += 3
		case hasPrefixFold(rest, "TZM"):
			_, off := t.Zone()
			if off < 0 {
				off = -off
			}
			err = appendIntPad((off%3600)/60, 2, fm)
			i += 3
		case hasPrefixFold(rest, "TZ"):
			zone, _ := t.Zone()
			if zone == "" {
				zone = "UTC"
			}
			if rest[0] == 't' {
				zone = strings.ToLower(zone)
			}
			err = appendBounded(zone)
			i += 2
		case hasPrefixFold(rest, "OF"):
			_, off := t.Zone()
			sign := "+"
			if off < 0 {
				sign = "-"
				off = -off
			}
			h := off / 3600
			m := (off % 3600) / 60
			if m == 0 {
				err = appendBounded(fmt.Sprintf("%s%02d", sign, h))
			} else {
				err = appendBounded(fmt.Sprintf("%s%02d:%02d", sign, h, m))
			}
			i += 2
		case hasPrefixFold(rest, "B.C.") || hasPrefixFold(rest, "A.D."):
			isUpper := rest[0] == 'B' || rest[0] == 'A'
			if t.Year() <= 0 {
				if isUpper {
					err = appendBounded("B.C.")
				} else {
					err = appendBounded("b.c.")
				}
			} else {
				if isUpper {
					err = appendBounded("A.D.")
				} else {
					err = appendBounded("a.d.")
				}
			}
			i += 4
		case hasPrefixFold(rest, "BC") || hasPrefixFold(rest, "AD"):
			isUpper := rest[0] == 'B' || rest[0] == 'A'
			if t.Year() <= 0 {
				if isUpper {
					err = appendBounded("BC")
				} else {
					err = appendBounded("bc")
				}
			} else {
				if isUpper {
					err = appendBounded("AD")
				} else {
					err = appendBounded("ad")
				}
			}
			i += 2
		case hasPrefixFold(rest, "WW"):
			err = appendIntPad(((t.YearDay()-1)/7)+1, 2, fm)
			i += 2
		case hasPrefixFold(rest, "CC"):
			c := (t.Year() + 99) / 100
			if t.Year() <= 0 {
				c = -((1 - t.Year() + 99) / 100)
			}
			err = appendIntPad(c, 2, fm)
			i += 2
		case hasPrefixFold(rest, "RM"):
			err = appendBounded(pgFormatRomanMonthW7(int(t.Month()), rest[0] == 'R', fm))
			i += 2
		case rest[0] == 'Q' || rest[0] == 'q':
			err = appendIntPad(((int(t.Month())-1)/3)+1, 1, fm)
			i++
		case rest[0] == 'J' || rest[0] == 'j':
			err = appendBounded(strconv.FormatInt(pgDate2J(t.Year(), int(t.Month()), t.Day()), 10))
			i++
		case rest[0] == 'W' || rest[0] == 'w':
			err = appendIntPad(((t.Day()-1)/7)+1, 1, fm)
			i++
		case rest[0] == 'I' || rest[0] == 'i':
			isoY, _ := t.ISOWeek()
			err = appendIntPad(isoY%10, 1, fm)
			i++
		case rest[0] == 'D' || rest[0] == 'd':
			err = appendIntPad(int(t.Weekday())+1, 1, fm)
			i++
		case rest[0] == 'Y' || rest[0] == 'y':
			err = appendIntPad(t.Year()%10, 1, fm)
			i++
		default:
			err = appendByte(fmtStr[i])
			i++
		}
		if err != nil {
			return 0, err
		}
		if hasNumVal && i+2 <= len(fmtStr) && (fmtStr[i:i+2] == "TH" || fmtStr[i:i+2] == "th") {
			if err := appendBounded(pgOrdinalSuffix(lastNumVal, fmtStr[i] == 'T')); err != nil {
				return 0, err
			}
			i += 2
		}
	}
	return outLen, nil
}

func pgOrdinalSuffix(n int, upper bool) string {
	if n < 0 {
		n = -n
	}
	mod100 := n % 100
	if mod100 >= 11 && mod100 <= 13 {
		if upper {
			return "TH"
		}
		return "th"
	}
	switch n % 10 {
	case 1:
		if upper {
			return "ST"
		}
		return "st"
	case 2:
		if upper {
			return "ND"
		}
		return "nd"
	case 3:
		if upper {
			return "RD"
		}
		return "rd"
	default:
		if upper {
			return "TH"
		}
		return "th"
	}
}

func hasPrefixFold(s, prefix string) bool {
	return len(s) >= len(prefix) && strings.EqualFold(s[:len(prefix)], prefix)
}

func pgFormatNumber(v Value, fmtStr string, arena *ByteArena) (string, error) {
	// Parse PG numeric format mask.
	fm := false
	hasSign := false
	hasPL := false
	signPos := -1 // -1=none, 0=leading S, 1=trailing S/MI
	isMI := false
	isPR := false
	hasDollar := false
	decimalIdx := -1
	intSlots := 0
	fracSlots := 0
	firstZeroInt := -1 // 0-based index among intSlots where '0' first appears

	type numMaskToken struct {
		kind byte // '9', '0', '.', ',', '$', 'S', 'M', 'P', 'L' (literal)
		ch   byte
	}
	// Preflight scratch token + output buffer allocation against both
	// maxScalarStringBytes and the active ByteArena remaining budget.
	scratchBytes := int64(len(fmtStr))*(int64(unsafe.Sizeof(numMaskToken{}))+1) + 8
	budgetLimit := int64(maxScalarStringBytes)
	if arena != nil && arena.maxBytes > 0 {
		rem := arena.maxBytes - arena.UsedBytes()
		if rem < budgetLimit {
			budgetLimit = rem
		}
	}
	if scratchBytes > budgetLimit {
		return "", fmt.Errorf("%w: to_char numeric format scratch allocation (%d bytes) exceeds remaining memory budget (%d bytes)", ErrMemoryLimitExceeded, scratchBytes, budgetLimit)
	}
	tokens := make([]numMaskToken, 0, len(fmtStr))

	for i := 0; i < len(fmtStr); {
		if fmtStr[i] == '"' {
			i++
			for i < len(fmtStr) && fmtStr[i] != '"' {
				if fmtStr[i] == '\\' && i+1 < len(fmtStr) {
					i++
				}
				tokens = append(tokens, numMaskToken{kind: 'L', ch: fmtStr[i]})
				i++
			}
			if i < len(fmtStr) && fmtStr[i] == '"' {
				i++
			}
			continue
		}
		rest := fmtStr[i:]
		if hasPrefixFold(rest, "FM") {
			fm = true
			i += 2
			continue
		}
		if hasPrefixFold(rest, "MI") {
			hasSign = true
			isMI = true
			signPos = 1
			tokens = append(tokens, numMaskToken{kind: 'M'})
			i += 2
			continue
		}
		if hasPrefixFold(rest, "PL") {
			hasPL = true
			tokens = append(tokens, numMaskToken{kind: '+'})
			i += 2
			continue
		}
		if hasPrefixFold(rest, "SG") {
			hasSign = true
			tokens = append(tokens, numMaskToken{kind: 'G'})
			i += 2
			continue
		}
		if hasPrefixFold(rest, "PR") {
			hasSign = true
			isPR = true
			tokens = append(tokens, numMaskToken{kind: 'P'})
			i += 2
			continue
		}
		if hasPrefixFold(rest, "EEEE") || hasPrefixFold(rest, "RN") || hasPrefixFold(rest, "TH") || rest[0] == 'V' || rest[0] == 'v' {
			return "", fmt.Errorf("to_char: unsupported numeric format pattern in %q", fmtStr)
		}
		c := fmtStr[i]
		switch c {
		case '9':
			if decimalIdx < 0 {
				intSlots++
			} else {
				fracSlots++
			}
			tokens = append(tokens, numMaskToken{kind: '9'})
		case '0':
			if decimalIdx < 0 {
				if firstZeroInt < 0 {
					firstZeroInt = intSlots
				}
				intSlots++
			} else {
				fracSlots++
			}
			tokens = append(tokens, numMaskToken{kind: '0'})
		case '.', 'D', 'd':
			if decimalIdx < 0 {
				decimalIdx = len(tokens)
			}
			tokens = append(tokens, numMaskToken{kind: '.', ch: '.'})
		case ',', 'G', 'g':
			tokens = append(tokens, numMaskToken{kind: ',', ch: ','})
		case '$', 'L', 'l':
			hasDollar = true
			tokens = append(tokens, numMaskToken{kind: '$', ch: '$'})
		case 'S', 's':
			hasSign = true
			if intSlots == 0 && decimalIdx < 0 {
				signPos = 0
			} else {
				signPos = 1
			}
			tokens = append(tokens, numMaskToken{kind: 'S'})
		default:
			tokens = append(tokens, numMaskToken{kind: 'L', ch: c})
		}
		i++
	}
	_ = hasDollar

	// Convert value to exact sign + integer digits + fractional digits.
	var neg bool
	var intStr, fracStr string
	var tmp [128]byte
	switch v.Kind {
	case KindInt64:
		if v.I64 < 0 {
			neg = true
			mag := uint64(-(v.I64 + 1)) + 1
			intStr = string(strconv.AppendUint(tmp[:0], mag, 10))
		} else {
			intStr = string(strconv.AppendUint(tmp[:0], uint64(v.I64), 10))
		}
	case KindUint64:
		intStr = string(strconv.AppendUint(tmp[:0], v.U64, 10))
	case KindFloat64:
		if math.IsNaN(v.F64) {
			return "NaN", nil
		}
		if math.IsInf(v.F64, 1) {
			return "Infinity", nil
		}
		if math.IsInf(v.F64, -1) {
			return "-Infinity", nil
		}
		f := v.F64
		if math.Signbit(f) {
			neg = true
			f = -f
		}
		b := strconv.AppendFloat(tmp[:0], f, 'f', fracSlots, 64)
		s := string(b)
		if dot := strings.IndexByte(s, '.'); dot >= 0 {
			intStr = s[:dot]
			fracStr = s[dot+1:]
		} else {
			intStr = s
		}
	}

	// Handle overflow: if integer digits exceed intSlots (unless intStr == "0" and intSlots == 0).
	if intStr == "0" && intSlots == 0 {
		intStr = ""
	}
	overflow := len(intStr) > intSlots

	// Trim excess fractional digits to fracSlots (missing digits are emitted as '0' below).
	if len(fracStr) > fracSlots {
		fracStr = fracStr[:fracSlots]
	}

	// In FM mode, compute the trimmed fractional digit length before emitting
	// fractional digits so literal suffixes after the decimal mask are untouched.
	effFracSlots := fracSlots
	if fm && fracSlots > 0 && !overflow {
		// Count trailing optional '9' digit slots in the fractional part (ignoring literal tokens).
		minFracSlots := fracSlots
		seenFracIdx := fracSlots
		for k := len(tokens) - 1; k >= 0 && seenFracIdx > 0; k-- {
			if tokens[k].kind == '9' {
				seenFracIdx--
				minFracSlots = seenFracIdx
			} else if tokens[k].kind == '0' {
				break
			} else if tokens[k].kind == '.' {
				break
			}
		}
		effFracSlots = fracSlots
		for effFracSlots > minFracSlots {
			d := byte('0')
			if effFracSlots-1 < len(fracStr) {
				d = fracStr[effFracSlots-1]
			}
			if d != '0' {
				break
			}
			effFracSlots--
		}
	}

	// Suppress insignificant integer zero when there is a decimal point, no mandatory
	// '0' slot in the integer mask, AND at least one fractional digit is emitted
	// (PostgreSQL rules: to_char(-0.1, 'FM9.99') -> '-.1', to_char(-0.1, '99.99') -> '  -.10',
	// while to_char(0, 'FM9.99') -> '0.' and to_char(0, '99') -> '  0').
	if intStr == "0" && firstZeroInt < 0 && decimalIdx >= 0 && effFracSlots > 0 {
		intStr = ""
	}

	// Build output.
	out := make([]byte, 0, len(tokens)+8)
	// Anchor implicit sign and leading 'S' right beside the first emitted digit
	// (after insignificant leading padding), while keeping MI and trailing S positional.
	var pendingSign byte
	if !hasSign {
		if neg {
			pendingSign = '-'
		} else if !fm && !hasPL {
			pendingSign = ' '
		}
	}
	flushPendingSign := func() {
		if pendingSign != 0 {
			out = append(out, pendingSign)
			pendingSign = 0
		}
	}
	if isPR && neg {
		out = append(out, '<')
	}

	intIdx := 0
	fracIdx := 0
	emittedDigit := false
	// Left-pad intStr with virtual spaces/zeros to length intSlots.
	intOffset := intSlots - len(intStr)
	inFrac := false

	for _, tok := range tokens {
		switch tok.kind {
		case '9', '0':
			if !inFrac {
				if overflow {
					flushPendingSign()
					out = append(out, '#')
					emittedDigit = true
				} else if intIdx < intOffset {
					if firstZeroInt >= 0 && intIdx >= firstZeroInt {
						flushPendingSign()
						out = append(out, '0')
						emittedDigit = true
					} else if !fm {
						out = append(out, ' ')
					}
				} else {
					flushPendingSign()
					d := intStr[intIdx-intOffset]
					out = append(out, d)
					emittedDigit = true
				}
				intIdx++
			} else {
				if overflow {
					flushPendingSign()
					out = append(out, '#')
				} else if fracIdx < effFracSlots {
					flushPendingSign()
					if fracIdx < len(fracStr) {
						out = append(out, fracStr[fracIdx])
					} else {
						out = append(out, '0')
					}
				}
				fracIdx++
			}
		case '.':
			flushPendingSign()
			inFrac = true
			out = append(out, '.')
		case ',':
			if overflow {
				flushPendingSign()
				out = append(out, ',')
			} else if emittedDigit {
				out = append(out, ',')
			} else if !fm {
				out = append(out, ' ')
			}
		case '$':
			out = append(out, '$')
		case 'S':
			if !emittedDigit && !inFrac {
				if neg {
					pendingSign = '-'
				} else {
					pendingSign = '+'
				}
			} else {
				if neg {
					out = append(out, '-')
				} else {
					out = append(out, '+')
				}
			}
		case 'M':
			if neg {
				out = append(out, '-')
			} else if !fm {
				out = append(out, ' ')
			}
		case '+':
			if !neg {
				out = append(out, '+')
			} else if !fm {
				out = append(out, ' ')
			}
		case 'G':
			if neg {
				out = append(out, '-')
			} else {
				out = append(out, '+')
			}
		case 'P':
			if neg {
				out = append(out, '>')
			}
		case 'L':
			out = append(out, tok.ch)
		}
	}
	_ = signPos
	_ = isMI
	flushPendingSign()
	return string(out), nil
}

func (ce *CompiledExpr) evalToDate(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) != 2 {
		return Value{}, fmt.Errorf("to_date requires 2 arguments")
	}
	sv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	fv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if sv.IsNullOrMissing() || fv.IsNullOrMissing() {
		return NullValue(), nil
	}
	s, ok, err := scalarValueAsString(sv, arena)
	if err != nil || !ok {
		return NullValue(), err
	}
	fmtStr, ok, err := scalarValueAsString(fv, arena)
	if err != nil || !ok {
		return NullValue(), err
	}
	t, err := pgParseDateTime(s, fmtStr)
	if err != nil {
		return Value{}, err
	}
	if t.Year() > 5874897 {
		return Value{}, fmt.Errorf("to_date: date out of range")
	}
	return scalarStringResult(t.Format("2006-01-02"), arena)
}

// PostgreSQL timestamp bounds (src/include/datatype/timestamp.h):
//   - MIN_TIMESTAMP = -211813488000000000 us from 2000-01-01 UTC
//     = -210866803200 Unix seconds (4714-11-24 00:00:00 BC proleptic Gregorian, Julian Day 0).
//   - END_TIMESTAMP = 9223371331200000000 us from 2000-01-01 UTC (exclusive)
//     = 9224318016000 Unix seconds (294277-01-01 00:00:00 AD exclusive;
//     max valid timestamp is 294276-12-31 23:59:59.999999 UTC).
const (
	pgTimestampMinUnixSec = int64(-210866803200)
	pgTimestampEndUnixSec = int64(9224318016000)
)

func (ce *CompiledExpr) evalToTimestamp(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) == 1 {
		ev, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if ev.IsNullOrMissing() {
			return NullValue(), nil
		}
		var t time.Time
		switch ev.Kind {
		case KindInt64:
			if ev.I64 < pgTimestampMinUnixSec || ev.I64 >= pgTimestampEndUnixSec {
				return Value{}, fmt.Errorf("to_timestamp: timestamp out of range")
			}
			t = time.Unix(ev.I64, 0).UTC()
		case KindUint64:
			if ev.U64 >= uint64(pgTimestampEndUnixSec) {
				return Value{}, fmt.Errorf("to_timestamp: timestamp out of range")
			}
			t = time.Unix(int64(ev.U64), 0).UTC()
		case KindFloat64:
			if math.IsNaN(ev.F64) || math.IsInf(ev.F64, 0) {
				return Value{}, fmt.Errorf("to_timestamp: epoch must be finite")
			}
			if ev.F64 < float64(pgTimestampMinUnixSec)-2 || ev.F64 > float64(pgTimestampEndUnixSec)+2 {
				return Value{}, fmt.Errorf("to_timestamp: timestamp out of range")
			}
			secF, frac := math.Modf(ev.F64)
			sec := int64(secF)
			usec := int64(math.Round(frac * 1e6))
			if usec >= 1_000_000 {
				sec++
				usec -= 1_000_000
			} else if usec <= -1_000_000 {
				sec--
				usec += 1_000_000
			}
			if usec < 0 {
				sec--
				usec += 1_000_000
			}
			if sec < pgTimestampMinUnixSec || sec >= pgTimestampEndUnixSec {
				return Value{}, fmt.Errorf("to_timestamp: timestamp out of range")
			}
			t = time.Unix(sec, usec*1000).UTC()
		default:
			return Value{}, fmt.Errorf("to_timestamp(epoch) requires a numeric argument, got %s", ev.Kind)
		}
		return formatPGTimestampValue(t, arena)
	}
	if len(ce.args) == 2 {
		sv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		fv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if sv.IsNullOrMissing() || fv.IsNullOrMissing() {
			return NullValue(), nil
		}
		s, ok, err := scalarValueAsString(sv, arena)
		if err != nil || !ok {
			return NullValue(), err
		}
		fmtStr, ok, err := scalarValueAsString(fv, arena)
		if err != nil || !ok {
			return NullValue(), err
		}
		t, err := pgParseDateTime(s, fmtStr)
		if err != nil {
			return Value{}, err
		}
		if t.Year() > 294276 {
			return Value{}, fmt.Errorf("to_timestamp: timestamp out of range")
		}
		return formatPGTimestampValue(t, arena)
	}
	return Value{}, fmt.Errorf("to_timestamp requires 1 or 2 arguments")
}

func formatPGTimestampValue(t time.Time, arena *ByteArena) (Value, error) {
	t = t.Round(time.Microsecond)
	if t.Nanosecond() == 0 {
		return scalarStringResult(t.Format("2006-01-02 15:04:05"), arena)
	}
	return scalarStringResult(t.Format("2006-01-02 15:04:05.999999"), arena)
}

func pgParseDateTime(s, fmtStr string) (time.Time, error) {
	year := 1
	month := 1
	day := 1
	hour := 0
	minute := 0
	second := 0
	nsec := 0
	isPM := false
	hasAMPM := false
	hasHH12 := false
	hasDDD := false
	ddd := 0
	hasISO := false
	isoYear := 1
	isoWeek := 1
	isoDay := 1
	hasGreg := false
	hasTZ := false
	tzSign := 1
	tzHour := 0
	tzMin := 0
	loc := time.UTC

	si := 0
	fx := false
	fi := 0
	if hasPrefixFold(fmtStr, "FX") {
		fx = true
		fi = 2
	}
	skipSpaces := func() {
		if fx {
			return
		}
		for si < len(s) && (s[si] == ' ' || s[si] == '\t') {
			si++
		}
	}
	readDigits := func(maxDigits int, exact bool) (int, error) {
		skipSpaces()
		start := si
		for si < len(s) && (maxDigits <= 0 || si-start < maxDigits) && s[si] >= '0' && s[si] <= '9' {
			si++
		}
		if si == start || (exact && maxDigits > 0 && si-start < maxDigits) {
			return 0, fmt.Errorf("invalid value %q for format %q", s, fmtStr)
		}
		val, err := strconv.Atoi(s[start:si])
		if err != nil {
			return 0, err
		}
		return val, nil
	}

	for fi < len(fmtStr) {
		if fmtStr[fi] == '"' {
			fi++
			for fi < len(fmtStr) && fmtStr[fi] != '"' {
				if fmtStr[fi] == '\\' && fi+1 < len(fmtStr) {
					fi++
				}
				_, fsz := utf8.DecodeRuneInString(fmtStr[fi:])
				if fsz <= 0 {
					fsz = 1
				}
				fi += fsz
				if si < len(s) {
					_, ssz := utf8.DecodeRuneInString(s[si:])
					if ssz <= 0 {
						ssz = 1
					}
					si += ssz
				}
			}
			if fi < len(fmtStr) && fmtStr[fi] == '"' {
				fi++
			}
			continue
		}

		if fi+2 <= len(fmtStr) && (fmtStr[fi:fi+2] == "FM" || fmtStr[fi:fi+2] == "fm") {
			fi += 2
			continue
		}

		rest := fmtStr[fi:]
		parsedNumeric := false
		switch {
		case hasPrefixFold(rest, "IYYY"):
			after := rest[4:]
			maxYearDigits := 4
			if len(after) == 0 || (!isASCIIAlphaNum(after[0]) && !(after[0] == '"' && len(after) > 1 && after[1] >= '0' && after[1] <= '9')) {
				maxYearDigits = 0
			}
			v, err := readDigits(maxYearDigits, false)
			if err != nil {
				return time.Time{}, err
			}
			isoYear = v
			hasISO = true
			parsedNumeric = true
			fi += 4
		case hasPrefixFold(rest, "IYY") || hasPrefixFold(rest, "IY") || hasPrefixFold(rest, "IDDD"):
			return time.Time{}, fmt.Errorf("unsupported ISO date/time format pattern in %q", fmtStr)
		case hasPrefixFold(rest, "IW"):
			v, err := readDigits(2, false)
			if err != nil {
				return time.Time{}, err
			}
			if v < 1 || v > 53 {
				return time.Time{}, fmt.Errorf("date/time field value out of range: ISO week %d", v)
			}
			isoWeek = v
			hasISO = true
			parsedNumeric = true
			fi += 2
		case hasPrefixFold(rest, "ID"):
			v, err := readDigits(1, false)
			if err != nil {
				return time.Time{}, err
			}
			if v < 1 || v > 7 {
				return time.Time{}, fmt.Errorf("date/time field value out of range: ISO day %d", v)
			}
			isoDay = v
			hasISO = true
			parsedNumeric = true
			fi += 2
		case hasPrefixFold(rest, "YYYY"):
			after := rest[4:]
			maxYearDigits := 4
			if len(after) == 0 || (!isASCIIAlphaNum(after[0]) && !(after[0] == '"' && len(after) > 1 && after[1] >= '0' && after[1] <= '9')) {
				maxYearDigits = 0
			}
			v, err := readDigits(maxYearDigits, false)
			if err != nil {
				return time.Time{}, err
			}
			year = v
			hasGreg = true
			parsedNumeric = true
			fi += 4
		case hasPrefixFold(rest, "YYY"):
			v, err := readDigits(3, false)
			if err != nil {
				return time.Time{}, err
			}
			// Match PostgreSQL formatting.c short-year adjustment for YYY.
			switch {
			case v < 70:
				year = 2000 + v
			case v < 100:
				year = 1900 + v
			case v < 520:
				year = 2000 + v
			default:
				year = 1000 + v
			}
			hasGreg = true
			parsedNumeric = true
			fi += 3
		case hasPrefixFold(rest, "YY"):
			v, err := readDigits(2, false)
			if err != nil {
				return time.Time{}, err
			}
			if v >= 70 {
				year = 1900 + v
			} else {
				year = 2000 + v
			}
			hasGreg = true
			parsedNumeric = true
			fi += 2
		case rest[0] == 'Y' || rest[0] == 'y':
			v, err := readDigits(1, false)
			if err != nil {
				return time.Time{}, err
			}
			year = 2000 + v
			hasGreg = true
			parsedNumeric = true
			fi++
		case hasPrefixFold(rest, "MONTH"):
			skipSpaces()
			matched := false
			for m := 1; m <= 12; m++ {
				if hasPrefixFold(s[si:], pgMonthFullUpper[m]) {
					month = m
					si += len(pgMonthFullUpper[m])
					matched = true
					break
				}
			}
			if !matched {
				return time.Time{}, fmt.Errorf("invalid month name in %q", s)
			}
			hasGreg = true
			fi += 5
		case hasPrefixFold(rest, "MON"):
			skipSpaces()
			matched := false
			for m := 1; m <= 12; m++ {
				if hasPrefixFold(s[si:], pgMonthAbbrUpper[m]) {
					month = m
					si += len(pgMonthAbbrUpper[m])
					matched = true
					break
				}
			}
			if !matched {
				return time.Time{}, fmt.Errorf("invalid month abbreviation in %q", s)
			}
			hasGreg = true
			fi += 3
		case hasPrefixFold(rest, "MM"):
			v, err := readDigits(2, false)
			if err != nil {
				return time.Time{}, err
			}
			if v < 1 || v > 12 {
				return time.Time{}, fmt.Errorf("date/time field value out of range: month %d", v)
			}
			month = v
			hasGreg = true
			parsedNumeric = true
			fi += 2
		case hasPrefixFold(rest, "DDD"):
			v, err := readDigits(3, false)
			if err != nil {
				return time.Time{}, err
			}
			if v < 1 || v > 366 {
				return time.Time{}, fmt.Errorf("date/time field value out of range: day of year %d", v)
			}
			ddd = v
			hasDDD = true
			parsedNumeric = true
			fi += 3
		case hasPrefixFold(rest, "DD"):
			v, err := readDigits(2, false)
			if err != nil {
				return time.Time{}, err
			}
			if v < 1 || v > 31 {
				return time.Time{}, fmt.Errorf("date/time field value out of range: day %d", v)
			}
			day = v
			hasGreg = true
			parsedNumeric = true
			fi += 2
		case hasPrefixFold(rest, "HH24"):
			v, err := readDigits(2, false)
			if err != nil {
				return time.Time{}, err
			}
			if v < 0 || v > 23 {
				return time.Time{}, fmt.Errorf("date/time field value out of range: hour %d", v)
			}
			hour = v
			parsedNumeric = true
			fi += 4
		case hasPrefixFold(rest, "HH12"):
			v, err := readDigits(2, false)
			if err != nil {
				return time.Time{}, err
			}
			if v < 1 || v > 12 {
				return time.Time{}, fmt.Errorf("date/time field value out of range: hour %d", v)
			}
			hour = v
			hasHH12 = true
			parsedNumeric = true
			fi += 4
		case hasPrefixFold(rest, "HH"):
			v, err := readDigits(2, false)
			if err != nil {
				return time.Time{}, err
			}
			if v < 1 || v > 12 {
				return time.Time{}, fmt.Errorf("date/time field value out of range: hour %d", v)
			}
			hour = v
			hasHH12 = true
			parsedNumeric = true
			fi += 2
		case hasPrefixFold(rest, "MI"):
			v, err := readDigits(2, false)
			if err != nil {
				return time.Time{}, err
			}
			if v < 0 || v > 59 {
				return time.Time{}, fmt.Errorf("date/time field value out of range: minute %d", v)
			}
			minute = v
			parsedNumeric = true
			fi += 2
		case hasPrefixFold(rest, "SSSS"):
			v, err := readDigits(5, false)
			if err != nil {
				return time.Time{}, err
			}
			if v < 0 || v > 86399 {
				return time.Time{}, fmt.Errorf("date/time field value out of range: seconds past midnight %d", v)
			}
			hour = v / 3600
			minute = (v % 3600) / 60
			second = v % 60
			parsedNumeric = true
			fi += 4
		case hasPrefixFold(rest, "SS"):
			v, err := readDigits(2, false)
			if err != nil {
				return time.Time{}, err
			}
			if v < 0 || v > 59 {
				return time.Time{}, fmt.Errorf("date/time field value out of range: second %d", v)
			}
			second = v
			parsedNumeric = true
			fi += 2
		case hasPrefixFold(rest, "MS"):
			skipSpaces()
			start := si
			for si < len(s) && si-start < 3 && s[si] >= '0' && s[si] <= '9' {
				si++
			}
			if si == start {
				return time.Time{}, fmt.Errorf("invalid milliseconds in %q", s)
			}
			v, _ := strconv.Atoi(s[start:si])
			for k := si - start; k < 3; k++ {
				v *= 10
			}
			nsec += v * 1_000_000
			parsedNumeric = true
			fi += 2
		case hasPrefixFold(rest, "US"):
			skipSpaces()
			start := si
			for si < len(s) && si-start < 6 && s[si] >= '0' && s[si] <= '9' {
				si++
			}
			if si == start {
				return time.Time{}, fmt.Errorf("invalid microseconds in %q", s)
			}
			v, _ := strconv.Atoi(s[start:si])
			for k := si - start; k < 6; k++ {
				v *= 10
			}
			nsec += v * 1_000
			parsedNumeric = true
			fi += 2
		case len(rest) >= 3 && hasPrefixFold(rest, "FF") && rest[2] >= '1' && rest[2] <= '6':
			digits := int(rest[2] - '0')
			skipSpaces()
			start := si
			for si < len(s) && si-start < digits && s[si] >= '0' && s[si] <= '9' {
				si++
			}
			if si == start {
				return time.Time{}, fmt.Errorf("invalid fractional seconds in %q", s)
			}
			v, _ := strconv.Atoi(s[start:si])
			for k := si - start; k < 9; k++ {
				v *= 10
			}
			nsec += v
			parsedNumeric = true
			fi += 3
		case hasPrefixFold(rest, "A.M.") || hasPrefixFold(rest, "P.M."):
			skipSpaces()
			if hasPrefixFold(s[si:], "A.M.") {
				isPM = false
				hasAMPM = true
				si += 4
			} else if hasPrefixFold(s[si:], "P.M.") {
				isPM = true
				hasAMPM = true
				si += 4
			} else {
				return time.Time{}, fmt.Errorf("invalid AM/PM indicator in %q", s)
			}
			fi += 4
		case hasPrefixFold(rest, "AM") || hasPrefixFold(rest, "PM"):
			skipSpaces()
			if hasPrefixFold(s[si:], "AM") {
				isPM = false
				hasAMPM = true
				si += 2
			} else if hasPrefixFold(s[si:], "PM") {
				isPM = true
				hasAMPM = true
				si += 2
			} else {
				return time.Time{}, fmt.Errorf("invalid AM/PM indicator in %q", s)
			}
			fi += 2
		case hasPrefixFold(rest, "TZH"):
			skipSpaces()
			if si < len(s) {
				if s[si] == '-' {
					tzSign = -1
					si++
				} else if s[si] == '+' {
					tzSign = 1
					si++
				}
			}
			v, err := readDigits(2, false)
			if err != nil {
				return time.Time{}, err
			}
			if v < 0 || v > 15 {
				return time.Time{}, fmt.Errorf("date/time field value out of range: timezone hour %d", v)
			}
			tzHour = v
			hasTZ = true
			fi += 3
		case hasPrefixFold(rest, "TZM"):
			skipSpaces()
			v, err := readDigits(2, false)
			if err != nil {
				return time.Time{}, err
			}
			if v < 0 || v > 59 {
				return time.Time{}, fmt.Errorf("date/time field value out of range: timezone minute %d", v)
			}
			tzMin = v
			hasTZ = true
			fi += 3
		case hasPrefixFold(rest, "OF"):
			skipSpaces()
			if si < len(s) && (s[si] == 'Z' || s[si] == 'z') {
				tzSign = 1
				tzHour = 0
				tzMin = 0
				hasTZ = true
				si++
			} else {
				if si < len(s) {
					if s[si] == '-' {
						tzSign = -1
						si++
					} else if s[si] == '+' {
						tzSign = 1
						si++
					} else {
						return time.Time{}, fmt.Errorf("invalid timezone offset in %q", s)
					}
				}
				h, err := readDigits(2, false)
				if err != nil || h < 0 || h > 15 {
					return time.Time{}, fmt.Errorf("invalid timezone offset hour in %q", s)
				}
				tzHour = h
				if si < len(s) && s[si] == ':' {
					si++
					m, err := readDigits(2, false)
					if err != nil || m < 0 || m > 59 {
						return time.Time{}, fmt.Errorf("invalid timezone offset minute in %q", s)
					}
					tzMin = m
				} else if si+2 <= len(s) && s[si] >= '0' && s[si] <= '9' && s[si+1] >= '0' && s[si+1] <= '9' {
					m, err := readDigits(2, true)
					if err != nil || m < 0 || m > 59 {
						return time.Time{}, fmt.Errorf("invalid timezone offset minute in %q", s)
					}
					tzMin = m
				}
				hasTZ = true
			}
			fi += 2
		case hasPrefixFold(rest, "RM"):
			skipSpaces()
			m, consumed, ok := pgParseRomanMonthW7(s[si:])
			if !ok {
				return time.Time{}, fmt.Errorf("invalid value %q for format %q", s, fmtStr)
			}
			month = m
			hasGreg = true
			si += consumed
			fi += 2
		case hasPrefixFold(rest, "DAY"):
			skipSpaces()
			consumed, ok := pgParseWeekdayNameW7(s[si:], true)
			if !ok {
				return time.Time{}, fmt.Errorf("invalid value %q for format %q", s, fmtStr)
			}
			si += consumed
			fi += 3
		case hasPrefixFold(rest, "DY"):
			skipSpaces()
			consumed, ok := pgParseWeekdayNameW7(s[si:], false)
			if !ok {
				return time.Time{}, fmt.Errorf("invalid value %q for format %q", s, fmtStr)
			}
			si += consumed
			fi += 2
		case hasPrefixFold(rest, "WW"):
			v, err := readDigits(2, false)
			if err != nil {
				return time.Time{}, err
			}
			if v < 1 || v > 53 {
				return time.Time{}, fmt.Errorf("date/time field value out of range: week of year %d", v)
			}
			ddd = (v-1)*7 + 1
			hasDDD = true
			hasGreg = true
			parsedNumeric = true
			fi += 2
		case rest[0] == 'J' || rest[0] == 'j':
			v, err := readDigits(0, false)
			if err != nil {
				return time.Time{}, err
			}
			year, month, day = pgJulianToDateW7(int64(v))
			hasGreg = true
			parsedNumeric = true
			fi++
		case hasPrefixFold(rest, "B.C.") || hasPrefixFold(rest, "A.D.") ||
			hasPrefixFold(rest, "BC") || hasPrefixFold(rest, "AD") ||
			hasPrefixFold(rest, "CC") || hasPrefixFold(rest, "TZ") ||
			rest[0] == 'Q' || rest[0] == 'q':
			return time.Time{}, fmt.Errorf("unsupported date/time format pattern in %q", fmtStr)
		case rest[0] == 'W' || rest[0] == 'w':
			v, err := readDigits(1, false)
			if err != nil {
				return time.Time{}, err
			}
			if v < 1 || v > 5 {
				return time.Time{}, fmt.Errorf("date/time field value out of range: week of month %d", v)
			}
			day = (v-1)*7 + 1
			hasGreg = true
			parsedNumeric = true
			fi++
		default:
			// Match literal separator / whitespace. In FX mode, each template separator
			// consumes exactly one input rune without requiring character equality;
			// outside FX mode, whitespace skips runs of spaces/tabs and a non-alphanumeric
			// separator matches any single non-alphanumeric input separator.
			c := fmtStr[fi]
			if fx {
				if si >= len(s) {
					return time.Time{}, fmt.Errorf("invalid value %q for format %q: unexpected end of input", s, fmtStr)
				}
				_, ssz := utf8.DecodeRuneInString(s[si:])
				if ssz <= 0 {
					ssz = 1
				}
				si += ssz
			} else if c == ' ' || c == '\t' {
				before := si
				skipSpaces()
				if si == before && si < len(s) && !isASCIIAlphaNum(s[si]) {
					_, ssz := utf8.DecodeRuneInString(s[si:])
					if ssz <= 0 {
						ssz = 1
					}
					si += ssz
				}
			} else if !isASCIIAlphaNum(c) {
				skipSpaces()
				if si < len(s) && !isASCIIAlphaNum(s[si]) {
					_, ssz := utf8.DecodeRuneInString(s[si:])
					if ssz <= 0 {
						ssz = 1
					}
					si += ssz
				}
			} else if si < len(s) {
				// Ordinary template text skips one input character regardless of equality
				// (PostgreSQL to_date/to_timestamp formatting rules, e.g. 'yyyytMMtDDt').
				_, ssz := utf8.DecodeRuneInString(s[si:])
				if ssz <= 0 {
					ssz = 1
				}
				si += ssz
			}
			_, fsz := utf8.DecodeRuneInString(fmtStr[fi:])
			if fsz <= 0 {
				fsz = 1
			}
			fi += fsz
		}
		if parsedNumeric && fi+2 <= len(fmtStr) && (fmtStr[fi:fi+2] == "TH" || fmtStr[fi:fi+2] == "th") {
			fi += 2
			if si+2 <= len(s) && (hasPrefixFold(s[si:], "st") || hasPrefixFold(s[si:], "nd") ||
				hasPrefixFold(s[si:], "rd") || hasPrefixFold(s[si:], "th")) {
				si += 2
			} else if fx {
				return time.Time{}, fmt.Errorf("invalid value %q for format %q: expected ordinal suffix", s, fmtStr)
			}
		}
	}

	if hasHH12 || hasAMPM {
		if isPM {
			if hour < 12 {
				hour += 12
			}
		} else {
			if hour == 12 {
				hour = 0
			}
		}
	}

	if hasTZ {
		offSec := tzSign * (tzHour*3600 + tzMin*60)
		loc = time.FixedZone("", offSec)
	}

	if hasISO {
		if hasGreg || hasDDD {
			return time.Time{}, fmt.Errorf("invalid combination of ISO and Gregorian date/time format patterns in %q", fmtStr)
		}
		jan4 := time.Date(isoYear, time.January, 4, hour, minute, second, nsec, loc)
		isoWD := int(jan4.Weekday())
		if isoWD == 0 {
			isoWD = 7
		}
		week1Mon := jan4.AddDate(0, 0, -(isoWD - 1))
		res := week1Mon.AddDate(0, 0, (isoWeek-1)*7+(isoDay-1))
		gotYear, gotWeek := res.ISOWeek()
		if gotYear != isoYear || gotWeek != isoWeek {
			return time.Time{}, fmt.Errorf("ISO week %d out of range for ISO year %d", isoWeek, isoYear)
		}
		if hasTZ {
			return res.UTC(), nil
		}
		return res, nil
	}

	if hasDDD {
		base := time.Date(year, time.January, 1, hour, minute, second, nsec, loc)
		res := base.AddDate(0, 0, ddd-1)
		if res.Year() != year {
			return time.Time{}, fmt.Errorf("day of year %d out of range for year %d", ddd, year)
		}
		if hasTZ {
			return res.UTC(), nil
		}
		return res, nil
	}

	res := time.Date(year, time.Month(month), day, hour, minute, second, nsec, loc)
	if res.Year() != year || int(res.Month()) != month || res.Day() != day {
		return time.Time{}, fmt.Errorf("date/time field value out of range: %04d-%02d-%02d", year, month, day)
	}
	if hasTZ {
		return res.UTC(), nil
	}
	return res, nil
}

func isASCIIAlphaNum(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func (ce *CompiledExpr) evalToNumber(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) != 2 {
		return Value{}, fmt.Errorf("to_number requires 2 arguments")
	}
	sv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	fv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if sv.IsNullOrMissing() || fv.IsNullOrMissing() {
		return NullValue(), nil
	}
	s, ok, err := scalarValueAsString(sv, arena)
	if err != nil || !ok {
		return NullValue(), err
	}
	fmtStr, ok, err := scalarValueAsString(fv, arena)
	if err != nil || !ok {
		return NullValue(), err
	}

	// Parse numeric value guided by fmtStr into a small stack buffer.
	var numBuf [128]byte
	nLen := 0
	appendNum := func(c byte) error {
		if nLen >= len(numBuf) {
			return fmt.Errorf("to_number: numeric value too long")
		}
		numBuf[nLen] = c
		nLen++
		return nil
	}

	// Walk format template alongside input string per PostgreSQL numeric_to_number semantics.
	neg := false
	hasDot := false
	hasDigits := false
	si := 0
	skipInputSpaces := func() {
		for si < len(s) && (s[si] == ' ' || s[si] == '\t') {
			si++
		}
	}
	consumeLeadingSign := func() {
		skipInputSpaces()
		if si < len(s) {
			switch s[si] {
			case '-':
				neg = true
				si++
			case '+':
				si++
			case '<':
				neg = true
				si++
			}
		}
	}

	inFrac := false
	hasV := false
	vScale := 0
	for fi := 0; fi < len(fmtStr); {
		if fmtStr[fi] == '"' {
			fi++
			for fi < len(fmtStr) && fmtStr[fi] != '"' {
				if fmtStr[fi] == '\\' && fi+1 < len(fmtStr) {
					fi++
				}
				_, fsz := utf8.DecodeRuneInString(fmtStr[fi:])
				if fsz <= 0 {
					fsz = 1
				}
				fi += fsz
				if si < len(s) {
					_, ssz := utf8.DecodeRuneInString(s[si:])
					if ssz <= 0 {
						ssz = 1
					}
					si += ssz
				}
			}
			if fi < len(fmtStr) && fmtStr[fi] == '"' {
				fi++
			}
			continue
		}

		rest := fmtStr[fi:]
		switch {
		case hasPrefixFold(rest, "FM"):
			fi += 2
		case hasPrefixFold(rest, "MI"):
			skipInputSpaces()
			if si < len(s) {
				if s[si] == '-' {
					neg = true
					si++
				} else if s[si] == '+' {
					si++
				}
			}
			fi += 2
		case hasPrefixFold(rest, "PR"):
			skipInputSpaces()
			if si < len(s) && s[si] == '>' {
				si++
			}
			fi += 2
		case hasPrefixFold(rest, "PL") || hasPrefixFold(rest, "SG"):
			skipInputSpaces()
			if si < len(s) {
				if s[si] == '-' {
					neg = true
					si++
				} else if s[si] == '+' {
					si++
				}
			}
			fi += 2
		case fmtStr[fi] == 'S' || fmtStr[fi] == 's':
			skipInputSpaces()
			if si < len(s) {
				if s[si] == '-' {
					neg = true
					si++
				} else if s[si] == '+' {
					si++
				}
			}
			fi++
		case hasPrefixFold(rest, "EEEE") || hasPrefixFold(rest, "RN") || hasPrefixFold(rest, "TH"):
			return Value{}, fmt.Errorf("to_number: unsupported numeric format pattern in %q", fmtStr)
		case fmtStr[fi] == 'V' || fmtStr[fi] == 'v':
			if hasV {
				return Value{}, fmt.Errorf("to_number: multiple \"V\" in format %q", fmtStr)
			}
			if inFrac {
				return Value{}, fmt.Errorf("to_number: cannot use \"V\" with decimal point in %q", fmtStr)
			}
			hasV = true
			fi++
		case fmtStr[fi] == '9' || fmtStr[fi] == '0':
			if hasV {
				vScale++
			}
			if !hasDigits && !inFrac {
				consumeLeadingSign()
			}
			if si < len(s) && s[si] >= '0' && s[si] <= '9' {
				if err := appendNum(s[si]); err != nil {
					return Value{}, err
				}
				hasDigits = true
				si++
			}
			fi++
		case fmtStr[fi] == '.' || fmtStr[fi] == 'D' || fmtStr[fi] == 'd':
			if hasV {
				return Value{}, fmt.Errorf("to_number: cannot use \"V\" with decimal point in %q", fmtStr)
			}
			inFrac = true
			if !hasDot && si < len(s) && s[si] == '.' {
				if err := appendNum('.'); err != nil {
					return Value{}, err
				}
				hasDot = true
				si++
			}
			fi++
		case fmtStr[fi] == ',' || fmtStr[fi] == 'G' || fmtStr[fi] == 'g':
			if si < len(s) && s[si] == ',' {
				si++
			}
			fi++
		case fmtStr[fi] == '$' || fmtStr[fi] == 'L' || fmtStr[fi] == 'l':
			if !hasDigits {
				consumeLeadingSign()
			}
			skipInputSpaces()
			if si < len(s) && s[si] == '$' {
				si++
			}
			fi++
		case fmtStr[fi] == ' ' || fmtStr[fi] == '\t':
			skipInputSpaces()
			fi++
		default:
			_, fsz := utf8.DecodeRuneInString(fmtStr[fi:])
			if fsz <= 0 {
				fsz = 1
			}
			fi += fsz
			if si < len(s) {
				_, ssz := utf8.DecodeRuneInString(s[si:])
				if ssz <= 0 {
					ssz = 1
				}
				si += ssz
			}
		}
	}
	if !hasDigits {
		return Value{}, fmt.Errorf("to_number: invalid input syntax for type numeric: %q", s)
	}
	numStr := string(numBuf[:nLen])
	if hasV && vScale > 0 {
		allZero := true
		for k := 0; k < len(numStr); k++ {
			if numStr[k] != '0' {
				allZero = false
				break
			}
		}
		if allZero {
			return Int64Value(0), nil
		}
		if len(numStr) > vScale {
			split := len(numStr) - vScale
			fracAllZero := true
			for k := split; k < len(numStr); k++ {
				if numStr[k] != '0' {
					fracAllZero = false
					break
				}
			}
			if fracAllZero {
				numStr = numStr[:split]
			} else {
				numStr = numStr[:split] + "." + numStr[split:]
			}
		} else {
			padZeros := vScale - len(numStr)
			if padZeros > 350 {
				// Smaller than float64 min subnormal (~5e-324); avoids unbounded padding allocation.
				return Float64Value(0), nil
			}
			numStr = "0." + strings.Repeat("0", padZeros) + numStr
		}
	}
	if !strings.ContainsRune(numStr, '.') {
		// Preserve exact integer values without silent float64 rounding.
		if neg {
			if i64, err := strconv.ParseInt("-"+numStr, 10, 64); err == nil {
				return Int64Value(i64), nil
			}
			return Value{}, fmt.Errorf("to_number: integer value %q out of 64-bit range", s)
		}
		if i64, err := strconv.ParseInt(numStr, 10, 64); err == nil {
			return Int64Value(i64), nil
		}
		if u64, err := strconv.ParseUint(numStr, 10, 64); err == nil {
			return Uint64Value(u64), nil
		}
		return Value{}, fmt.Errorf("to_number: integer value %q out of 64-bit range", s)
	}
	f, err := strconv.ParseFloat(numStr, 64)
	if err != nil {
		return Value{}, fmt.Errorf("to_number: invalid numeric input %q: %w", s, err)
	}
	if neg && f != 0 {
		f = -f
	}
	return Float64Value(f), nil
}

// ---------------------------------------------------------------------------
// 5. regexp_matches(str, pattern [, flags]) & regexp_instr(...)
// ---------------------------------------------------------------------------

type pgPOSIXSubmatchPlan struct {
	prog        *syntax.Prog
	capGreedy   []bool // 1-indexed: capGreedy[1..numSub]
	wholeGreedy bool
}

type pgCachedRegexp struct {
	re   *regexp.Regexp
	mode regexpMatchMode
	plan *pgPOSIXSubmatchPlan
}

var pgLongestRegexpCache struct {
	mu sync.RWMutex
	m  map[string]pgCachedRegexp
}

// pgRegexpIsGreedy reports whether pat uses greedy (longest-match) whole-RE
// selection under PostgreSQL's POSIX matching rules: an alternation (|) is
// always greedy; otherwise greediness follows the first quantified atom.
// pgRewriteForNonZeroStart rewrites pat for searching a non-zero suffix s[startByte:]
// by replacing start-of-text anchors (\A and non-multiline ^) with OpNoMatch so they
// cannot spuriously match at startByte while still allowing other branches (e.g. ^abc|bc)
// to match from startByte without being consumed by earlier matches.
func pgRewriteForNonZeroStart(pat string) (rewritten string, hasLineOrWordAnchor bool, err error) {
	ast, err := syntax.Parse(pat, syntax.Perl)
	if err != nil {
		return "", false, err
	}
	var walk func(n *syntax.Regexp)
	walk = func(n *syntax.Regexp) {
		if n == nil {
			return
		}
		switch n.Op {
		case syntax.OpBeginText:
			n.Op = syntax.OpNoMatch
			n.Sub = nil
			n.Rune = nil
		case syntax.OpBeginLine, syntax.OpWordBoundary, syntax.OpNoWordBoundary:
			hasLineOrWordAnchor = true
		}
		for _, sub := range n.Sub {
			walk(sub)
		}
	}
	walk(ast)
	return ast.String(), hasLineOrWordAnchor, nil
}

func pgRegexpIsGreedy(pat string) bool {
	ast, err := syntax.Parse(pat, syntax.Perl)
	if err != nil || ast == nil {
		return true
	}
	greedy, decided := pgASTIsGreedy(ast, pat)
	if !decided {
		return true
	}
	return greedy
}

func pgASTIsGreedy(re *syntax.Regexp, origPat string) (greedy bool, decided bool) {
	if re == nil {
		return true, false
	}
	switch re.Op {
	case syntax.OpAlternate:
		return true, true
	case syntax.OpStar, syntax.OpPlus, syntax.OpQuest:
		return (re.Flags & syntax.NonGreedy) == 0, true
	case syntax.OpRepeat:
		// PostgreSQL 17 distinguishes exact {N} (inherits atom greediness, e.g. 'a{2}b+?'
		// is non-greedy) from explicit range {N,N} (which is greedy).
		if re.Min == re.Max && !strings.Contains(origPat, fmt.Sprintf("{%d,%d}", re.Min, re.Max)) {
			if len(re.Sub) > 0 {
				return pgASTIsGreedy(re.Sub[0], origPat)
			}
			return true, false
		}
		return (re.Flags & syntax.NonGreedy) == 0, true
	case syntax.OpCapture, syntax.OpConcat:
		for _, sub := range re.Sub {
			if g, ok := pgASTIsGreedy(sub, origPat); ok {
				return g, true
			}
		}
		return true, false
	default:
		return true, false
	}
}

func pgMakeAllQuantifiersNonGreedy(pat string) string {
	ast, err := syntax.Parse(pat, syntax.Perl)
	if err != nil || ast == nil {
		return pat
	}
	var walk func(n *syntax.Regexp)
	walk = func(n *syntax.Regexp) {
		if n == nil {
			return
		}
		switch n.Op {
		case syntax.OpStar, syntax.OpPlus, syntax.OpQuest, syntax.OpRepeat:
			n.Flags |= syntax.NonGreedy
		}
		for _, sub := range n.Sub {
			walk(sub)
		}
	}
	walk(ast)
	return ast.String()
}

func pgASTNeedsSubmatchRefine(re *syntax.Regexp) bool {
	if re == nil {
		return false
	}
	switch re.Op {
	case syntax.OpAlternate, syntax.OpStar, syntax.OpPlus, syntax.OpQuest, syntax.OpRepeat:
		return true
	}
	for _, sub := range re.Sub {
		if pgASTNeedsSubmatchRefine(sub) {
			return true
		}
	}
	return false
}

func buildPGPOSIXSubmatchPlan(pat string, numSub int, wholeGreedy bool) (*pgPOSIXSubmatchPlan, error) {
	if wholeGreedy && numSub <= 0 {
		return nil, nil
	}
	ast, err := syntax.Parse(pat, syntax.Perl)
	if err != nil || ast == nil {
		return nil, nil
	}
	if wholeGreedy && !pgASTNeedsSubmatchRefine(ast) {
		return nil, nil
	}
	capGreedy := make([]bool, numSub+1)
	for i := range capGreedy {
		capGreedy[i] = true
	}
	if numSub > 0 {
		var walk func(n *syntax.Regexp)
		walk = func(n *syntax.Regexp) {
			if n == nil {
				return
			}
			if n.Op == syntax.OpCapture && n.Cap >= 1 && n.Cap <= numSub {
				g, decided := pgASTIsGreedy(n, pat)
				if decided {
					capGreedy[n.Cap] = g
				}
			}
			for _, sub := range n.Sub {
				walk(sub)
			}
		}
		walk(ast)
	}
	prog, err := syntax.Compile(ast.Simplify())
	if err != nil || prog == nil {
		return nil, nil
	}
	// Bound compiled program state size so submatch refinement remains O(bounded).
	// When refinement is required but exceeds the instruction budget, fail closed
	// rather than silently returning Go's leftmost-first capture tie-breaks.
	if len(prog.Inst) > 512 || (numSub > 0 && len(prog.Inst)*2*numSub > 8192) {
		return nil, fmt.Errorf("%w: regular expression POSIX submatch refinement exceeds instruction budget (%d instructions)", ErrMemoryLimitExceeded, len(prog.Inst))
	}
	return &pgPOSIXSubmatchPlan{
		prog:        prog,
		capGreedy:   capGreedy,
		wholeGreedy: wholeGreedy,
	}, nil
}

func pgEmptyOpContextAt(s string, pos int) syntax.EmptyOp {
	r1 := rune(-1)
	if pos > 0 {
		r1, _ = utf8.DecodeLastRuneInString(s[:pos])
	}
	r2 := rune(-1)
	if pos < len(s) {
		r2, _ = utf8.DecodeRuneInString(s[pos:])
	}
	return syntax.EmptyOpContext(r1, r2)
}

// pgCapsBetter reports whether capture vector cand is strictly preferred over
// cur under PostgreSQL's left-to-right POSIX subexpression greediness rules.
func pgCapsBetter(cand, cur []int, capGreedy []bool, pos int) bool {
	numSub := len(capGreedy) - 1
	for g := 1; g <= numSub; g++ {
		i := 2 * (g - 1)
		cs, ce := cand[i], cand[i+1]
		bs, be := cur[i], cur[i+1]
		if cs == bs && ce == be {
			continue
		}
		cLen := -1
		if cs >= 0 {
			if ce >= 0 {
				cLen = ce - cs
			} else {
				cLen = pos - cs
			}
		}
		bLen := -1
		if bs >= 0 {
			if be >= 0 {
				bLen = be - bs
			} else {
				bLen = pos - bs
			}
		}
		if cLen != bLen {
			if capGreedy[g] {
				return cLen > bLen
			}
			return cLen < bLen
		}
		if cs != bs {
			return cs < bs
		}
	}
	return false
}

type pgPOSIXSubmatchScratch struct {
	currHas    []bool
	nextHas    []bool
	currCaps   []int
	nextCaps   []int
	tmpCaps    []int
	initCaps   []int
	best       []int
	currList   []uint32
	nextList   []uint32
	queue      []uint32
	inQueue    []bool
	relaxCount []uint8
}

func pgPOSIXSubmatchScratchBytes(plan *pgPOSIXSubmatchPlan) int64 {
	if plan == nil || plan.prog == nil {
		return 0
	}
	numInst := int64(len(plan.prog.Inst))
	numSub := int64(len(plan.capGreedy) - 1)
	if numSub < 0 {
		numSub = 0
	}
	numSlots := 2 * numSub
	// currHas + nextHas + inQueue + relaxCount = 4 * numInst
	// currCaps + nextCaps + tmpCaps + initCaps + best = (2*numInst + 3) * numSlots * sizeof(int)
	// currList + nextList + queue (initial 16 * 4 bytes each) = 192
	return 4*numInst + (2*numInst+3)*numSlots*int64(unsafe.Sizeof(int(0))) + 192
}

func newPGPOSIXSubmatchScratch(plan *pgPOSIXSubmatchPlan) *pgPOSIXSubmatchScratch {
	if plan == nil || plan.prog == nil {
		return nil
	}
	numInst := len(plan.prog.Inst)
	numSub := len(plan.capGreedy) - 1
	if numSub < 0 {
		numSub = 0
	}
	numSlots := 2 * numSub
	sc := &pgPOSIXSubmatchScratch{
		currHas:    make([]bool, numInst),
		nextHas:    make([]bool, numInst),
		currList:   make([]uint32, 0, 16),
		nextList:   make([]uint32, 0, 16),
		queue:      make([]uint32, 0, 16),
		inQueue:    make([]bool, numInst),
		relaxCount: make([]uint8, numInst),
	}
	if numSlots > 0 {
		sc.currCaps = make([]int, numInst*numSlots)
		sc.nextCaps = make([]int, numInst*numSlots)
		sc.tmpCaps = make([]int, numSlots)
		sc.initCaps = make([]int, numSlots)
		sc.best = make([]int, numSlots)
		for i := range sc.initCaps {
			sc.initCaps[i] = -1
		}
	}
	return sc
}

// pgRefinePOSIXSubmatches resolves PostgreSQL's POSIX match selection starting
// at m[0] up to m[1] using a bounded Tagged-NFA simulation over syntax.Prog:
//   - When !plan.wholeGreedy, stops at the earliest pos >= m[0] reaching InstMatch
//     to enforce shortest whole-match selection across all alternatives and quantifiers
//     (e.g. 'a+?(bb|b)' on 'abb' -> whole match 'ab', cap1 'b').
//   - When numSub > 0, resolves captured subexpression boundaries using PostgreSQL's
//     left-to-right per-subexpression greediness priority (e.g. '(a|ab)(b?)' on 'ab' -> ["ab",""]).
func pgRefinePOSIXSubmatches(s string, m []int, plan *pgPOSIXSubmatchPlan, scratch *pgPOSIXSubmatchScratch) ([]int, error) {
	if plan == nil || len(m) < 2 || m[0] < 0 || m[1] < m[0] || m[1] > len(s) {
		return m, nil
	}
	prog := plan.prog
	numInst := len(prog.Inst)
	numSub := len(plan.capGreedy) - 1
	numSlots := 2 * numSub
	if len(m) != 2*(numSub+1) {
		return m, nil
	}
	// Bound total simulation work to prevent CPU spikes on huge matches;
	// fail closed rather than silently returning non-POSIX capture tie-breaks.
	if int64(numInst)*int64(m[1]-m[0]+1) > 2_000_000 {
		return nil, fmt.Errorf("%w: regular expression POSIX submatch refinement exceeds work budget", ErrMemoryLimitExceeded)
	}
	if scratch == nil {
		scratch = newPGPOSIXSubmatchScratch(plan)
	}

	currHas := scratch.currHas
	nextHas := scratch.nextHas
	currCaps := scratch.currCaps
	nextCaps := scratch.nextCaps
	tmpCaps := scratch.tmpCaps
	initCaps := scratch.initCaps
	best := scratch.best
	currList := scratch.currList[:0]
	nextList := scratch.nextList[:0]
	queue := scratch.queue[:0]
	inQueue := scratch.inQueue
	relaxCount := scratch.relaxCount

	defer func() {
		for _, pc := range currList {
			currHas[pc] = false
			relaxCount[pc] = 0
			inQueue[pc] = false
		}
		for _, pc := range nextList {
			nextHas[pc] = false
		}
		scratch.currHas = currHas
		scratch.nextHas = nextHas
		scratch.currCaps = currCaps
		scratch.nextCaps = nextCaps
		scratch.currList = currList[:0]
		scratch.nextList = nextList[:0]
		scratch.queue = queue[:0]
	}()

	tryAddCurr := func(pc uint32, cand []int, pos int) {
		if !currHas[pc] {
			currHas[pc] = true
			if numSlots > 0 {
				base := int(pc) * numSlots
				copy(currCaps[base:base+numSlots], cand)
			}
			currList = append(currList, pc)
			relaxCount[pc] = 1
			inQueue[pc] = true
			queue = append(queue, pc)
			return
		}
		if numSlots > 0 && relaxCount[pc] < 4 {
			base := int(pc) * numSlots
			if pgCapsBetter(cand, currCaps[base:base+numSlots], plan.capGreedy, pos) {
				copy(currCaps[base:base+numSlots], cand)
				relaxCount[pc]++
				if !inQueue[pc] {
					inQueue[pc] = true
					queue = append(queue, pc)
				}
			}
		}
	}

	tryAddNext := func(pc uint32, cand []int, nextPos int) {
		if !nextHas[pc] {
			nextHas[pc] = true
			if numSlots > 0 {
				base := int(pc) * numSlots
				copy(nextCaps[base:base+numSlots], cand)
			}
			nextList = append(nextList, pc)
			return
		}
		if numSlots > 0 {
			base := int(pc) * numSlots
			if pgCapsBetter(cand, nextCaps[base:base+numSlots], plan.capGreedy, nextPos) {
				copy(nextCaps[base:base+numSlots], cand)
			}
		}
	}

	extractMatch := func(pos int) ([]int, bool) {
		found := false
		for _, pc := range currList {
			if prog.Inst[pc].Op == syntax.InstMatch {
				if numSlots == 0 {
					return []int{m[0], pos}, true
				}
				base := int(pc) * numSlots
				cand := currCaps[base : base+numSlots]
				if !found || pgCapsBetter(cand, best, plan.capGreedy, pos) {
					copy(best, cand)
					found = true
				}
			}
		}
		if !found {
			return nil, false
		}
		out := make([]int, len(m))
		out[0] = m[0]
		out[1] = pos
		copy(out[2:], best)
		return out, true
	}

	pos := m[0]
	tryAddCurr(uint32(prog.Start), initCaps, pos)

	for {
		emptyFlags := pgEmptyOpContextAt(s, pos)
		for qi := 0; qi < len(queue); qi++ {
			pc := queue[qi]
			inQueue[pc] = false
			inst := &prog.Inst[pc]
			var curSlice []int
			if numSlots > 0 {
				base := int(pc) * numSlots
				curSlice = currCaps[base : base+numSlots]
			}
			switch inst.Op {
			case syntax.InstAlt, syntax.InstAltMatch:
				tryAddCurr(inst.Out, curSlice, pos)
				tryAddCurr(inst.Arg, curSlice, pos)
			case syntax.InstNop:
				tryAddCurr(inst.Out, curSlice, pos)
			case syntax.InstEmptyWidth:
				if syntax.EmptyOp(inst.Arg)&^emptyFlags == 0 {
					tryAddCurr(inst.Out, curSlice, pos)
				}
			case syntax.InstCapture:
				if numSlots > 0 {
					copy(tmpCaps, curSlice)
					slot := int(inst.Arg) - 2
					if slot >= 0 && slot < numSlots {
						tmpCaps[slot] = pos
						if slot%2 == 0 {
							tmpCaps[slot+1] = -1
						}
					}
					tryAddCurr(inst.Out, tmpCaps, pos)
				} else {
					tryAddCurr(inst.Out, nil, pos)
				}
			}
		}
		queue = queue[:0]

		// For whole-RE non-greedy patterns, the earliest pos reaching InstMatch
		// is the exact shortest whole match across all alternatives and quantifiers.
		if !plan.wholeGreedy {
			if out, ok := extractMatch(pos); ok {
				return out, nil
			}
		}

		if pos >= m[1] {
			break
		}
		r, sz := utf8.DecodeRuneInString(s[pos:])
		if sz <= 0 {
			sz = 1
		}
		nextPos := pos + sz
		for _, pc := range currList {
			inst := &prog.Inst[pc]
			switch inst.Op {
			case syntax.InstRune, syntax.InstRune1, syntax.InstRuneAny, syntax.InstRuneAnyNotNL:
				if inst.MatchRune(r) {
					var curSlice []int
					if numSlots > 0 {
						base := int(pc) * numSlots
						curSlice = currCaps[base : base+numSlots]
					}
					tryAddNext(inst.Out, curSlice, nextPos)
				}
			}
			currHas[pc] = false
			relaxCount[pc] = 0
		}
		currList = currList[:0]
		if len(nextList) == 0 {
			return m, nil
		}
		currHas, nextHas = nextHas, currHas
		currCaps, nextCaps = nextCaps, currCaps
		currList, nextList = nextList, currList
		for _, pc := range currList {
			relaxCount[pc] = 1
			inQueue[pc] = true
			queue = append(queue, pc)
		}
		pos = nextPos
	}

	if out, ok := extractMatch(pos); ok {
		return out, nil
	}
	return m, nil
}

// compileCachedLongestRegexp compiles pat with PostgreSQL match selection:
// calling re.Longest() before caching when the pattern is whole-RE greedy
// (including alternations) and enforcing shortest whole-match selection
// across all quantifiers when the pattern is whole-RE non-greedy.
func compileCachedLongestRegexp(pat string) (*regexp.Regexp, regexpMatchMode, *pgPOSIXSubmatchPlan, error) {
	pgLongestRegexpCache.mu.RLock()
	entry, ok := pgLongestRegexpCache.m[pat]
	pgLongestRegexpCache.mu.RUnlock()
	if ok {
		return entry.re, entry.mode, entry.plan, nil
	}
	ownedPat := strings.Clone(pat)
	greedy := pgRegexpIsGreedy(ownedPat)
	compilePat := ownedPat
	if !greedy {
		compilePat = pgMakeAllQuantifiersNonGreedy(ownedPat)
	}
	re, err := regexp.Compile(compilePat)
	if err != nil {
		return nil, regexpModeAnchored, nil, err
	}
	if greedy {
		re.Longest()
	}
	mode := classifyRegexpMode(ownedPat)
	plan, err := buildPGPOSIXSubmatchPlan(ownedPat, re.NumSubexp(), greedy)
	if err != nil {
		return nil, regexpModeAnchored, nil, err
	}
	pgLongestRegexpCache.mu.Lock()
	if pgLongestRegexpCache.m == nil {
		pgLongestRegexpCache.m = make(map[string]pgCachedRegexp, 32)
	} else if len(pgLongestRegexpCache.m) >= regexpCacheMaxEntries {
		clear(pgLongestRegexpCache.m)
	}
	pgLongestRegexpCache.m[ownedPat] = pgCachedRegexp{re: re, mode: mode, plan: plan}
	pgLongestRegexpCache.mu.Unlock()
	return re, mode, plan, nil
}

// pgExcludeNewlineFromNegatedClasses inserts \n into every negated bracket
// expression [^...] in pat for PostgreSQL newline-sensitive modes ('n'/'m'/'p').
func pgExcludeNewlineFromNegatedClasses(pat string) string {
	if !strings.Contains(pat, "[^") {
		return pat
	}
	out := make([]byte, 0, len(pat)+8)
	for i := 0; i < len(pat); {
		if pat[i] == '\\' && i+1 < len(pat) {
			out = append(out, pat[i], pat[i+1])
			i += 2
			continue
		}
		if pat[i] == '[' {
			out = append(out, '[')
			i++
			negated := false
			if i < len(pat) && pat[i] == '^' {
				negated = true
				out = append(out, '^')
				i++
			}
			// A leading ']' right after '[' or '[^' is literal in bracket expressions.
			if i < len(pat) && pat[i] == ']' {
				out = append(out, ']')
				i++
			}
			if negated {
				out = append(out, '\\', 'n')
			}
			for i < len(pat) {
				if pat[i] == '\\' && i+1 < len(pat) {
					out = append(out, pat[i], pat[i+1])
					i += 2
					continue
				}
				// Preserve POSIX character classes like [:alpha:] inside bracket expressions.
				if pat[i] == '[' && i+1 < len(pat) && pat[i+1] == ':' {
					out = append(out, '[', ':')
					i += 2
					for i < len(pat) {
						if pat[i] == ':' && i+1 < len(pat) && pat[i+1] == ']' {
							out = append(out, ':', ']')
							i += 2
							break
						}
						out = append(out, pat[i])
						i++
					}
					continue
				}
				c := pat[i]
				out = append(out, c)
				i++
				if c == ']' {
					break
				}
			}
			continue
		}
		out = append(out, pat[i])
		i++
	}
	return string(out)
}

// pgTranslateRegexpEscapes translates PostgreSQL 17 regex escapes into Go RE2
// equivalents: \y -> \b (word boundary), \Y -> \B (non-word boundary), and
// \b -> \x08 (backspace), while preserving escaped backslashes and bracket syntax.
func pgTranslateRegexpEscapes(pat string) string {
	if !strings.Contains(pat, "\\") {
		return pat
	}
	out := make([]byte, 0, len(pat)+8)
	inBracket := false
	for i := 0; i < len(pat); {
		if pat[i] == '\\' && i+1 < len(pat) {
			next := pat[i+1]
			switch {
			case !inBracket && next == 'y':
				out = append(out, '\\', 'b')
			case !inBracket && next == 'Y':
				out = append(out, '\\', 'B')
			case next == 'b':
				out = append(out, '\\', 'x', '0', '8')
			default:
				out = append(out, '\\', next)
			}
			i += 2
			continue
		}
		if !inBracket && pat[i] == '[' {
			inBracket = true
			out = append(out, '[')
			i++
			if i < len(pat) && pat[i] == '^' {
				out = append(out, '^')
				i++
			}
			if i < len(pat) && pat[i] == ']' {
				out = append(out, ']')
				i++
			}
			continue
		}
		if inBracket {
			if pat[i] == '[' && i+1 < len(pat) && pat[i+1] == ':' {
				out = append(out, '[', ':')
				i += 2
				for i < len(pat) {
					if pat[i] == ':' && i+1 < len(pat) && pat[i+1] == ']' {
						out = append(out, ':', ']')
						i += 2
						break
					}
					out = append(out, pat[i])
					i++
				}
				continue
			}
			if pat[i] == ']' {
				inBracket = false
			}
		}
		out = append(out, pat[i])
		i++
	}
	return string(out)
}

func translatePGRegexpFlags(pattern, flags string, allowGlobal bool) (compiledPat string, global bool, err error) {
	if len(pattern) > maxRegexpPatternBytes {
		return "", false, fmt.Errorf("regular expression pattern length %d exceeds maximum %d bytes", len(pattern), maxRegexpPatternBytes)
	}
	// PostgreSQL default newline mode is non-newline-sensitive ('s'):
	// '.' matches '\n' (dotAll=true) and '^'/'$' match only string boundaries (multiLine=false).
	caseInsensitive := false
	multiLine := false
	dotAll := true
	for i := 0; i < len(flags); i++ {
		switch flags[i] {
		case 'i':
			caseInsensitive = true
		case 'c':
			caseInsensitive = false
		case 's':
			// Non-newline-sensitive: '.' matches '\n', '^'/'$' match string boundaries.
			dotAll = true
			multiLine = false
		case 'm', 'n':
			// Newline-sensitive: '.' does not match '\n', '^'/'$' match line boundaries.
			dotAll = false
			multiLine = true
		case 'p':
			// Partial newline-sensitive: '.' does not match '\n', '^'/'$' match string boundaries.
			dotAll = false
			multiLine = false
		case 'w':
			// Inverse partial newline-sensitive: '.' matches '\n', '^'/'$' match line boundaries.
			dotAll = true
			multiLine = true
		case 'g':
			if !allowGlobal {
				return "", false, fmt.Errorf("regexp_instr does not support the global option")
			}
			global = true
		default:
			return "", false, fmt.Errorf("invalid regular expression option: %q", flags[i])
		}
	}
	pattern = pgTranslateRegexpEscapes(pattern)
	if !dotAll {
		pattern = pgExcludeNewlineFromNegatedClasses(pattern)
	}
	if !caseInsensitive && !multiLine && !dotAll {
		return pattern, global, nil
	}
	var prefix [8]byte
	n := copy(prefix[:], "(?")
	if caseInsensitive {
		prefix[n] = 'i'
		n++
	}
	if multiLine {
		prefix[n] = 'm'
		n++
	}
	if dotAll {
		prefix[n] = 's'
		n++
	}
	prefix[n] = ')'
	n++
	return string(prefix[:n]) + pattern, global, nil
}

func (ce *CompiledExpr) evalRegexpMatches(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) < 2 || len(ce.args) > 3 {
		return Value{}, fmt.Errorf("regexp_matches requires 2 or 3 arguments")
	}
	sv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	pv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	var flags string
	if len(ce.args) == 3 {
		fv, err := ce.args[2].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if fv.IsNullOrMissing() {
			return NullValue(), nil
		}
		var ok bool
		flags, ok, err = scalarValueAsString(fv, arena)
		if err != nil || !ok {
			return NullValue(), err
		}
	}
	if sv.IsNullOrMissing() || pv.IsNullOrMissing() {
		return NullValue(), nil
	}
	s, ok, err := scalarValueAsString(sv, arena)
	if err != nil || !ok {
		return NullValue(), err
	}
	if len(s) > maxScalarStringBytes {
		return Value{}, fmt.Errorf("regexp_matches input length %d exceeds maximum %d bytes", len(s), maxScalarStringBytes)
	}
	pat, ok, err := scalarValueAsString(pv, arena)
	if err != nil || !ok {
		return NullValue(), err
	}

	fullPat, global, err := translatePGRegexpFlags(pat, flags, true)
	if err != nil {
		return Value{}, err
	}
	re, _, plan, err := compileCachedLongestRegexp(fullPat)
	if err != nil {
		return Value{}, fmt.Errorf("invalid regular expression: %w", err)
	}

	numSub := re.NumSubexp()
	// Bound capture-slot, POSIX refinement scratch, and match-index allocations
	// before running FindAll* so patterns with many capture groups or large NFA
	// programs cannot exhaust memory or bypass the arena's memory budget.
	maxMatches, perMatchBytes, scratchBytes, err := pgRegexpMatchLimitDetail(numSub, plan, arena)
	if err != nil {
		return Value{}, fmt.Errorf("regexp_matches: %w", err)
	}

	buildMatchArray := func(loc []int, totalOut *int, maxCaptureBytes int64) (Value, error) {
		if numSub == 0 {
			sub := s[loc[0]:loc[1]]
			if int64(*totalOut)+int64(len(sub)) > maxCaptureBytes {
				if arena != nil && arena.maxBytes > 0 && maxCaptureBytes < int64(maxScalarStringBytes) {
					return Value{}, fmt.Errorf("%w: regexp_matches capture bytes exceed remaining memory budget", ErrMemoryLimitExceeded)
				}
				return Value{}, fmt.Errorf("regexp_matches result exceeds maximum length of %d bytes", maxScalarStringBytes)
			}
			*totalOut += len(sub)
			v, err := scalarStringResult(sub, arena)
			if err != nil {
				return Value{}, err
			}
			return ArrayValue([]Value{v}), nil
		}
		elems := make([]Value, numSub)
		for g := 1; g <= numSub; g++ {
			lo, hi := loc[2*g], loc[2*g+1]
			if lo < 0 || hi < 0 {
				elems[g-1] = NullValue()
				continue
			}
			sub := s[lo:hi]
			if int64(*totalOut)+int64(len(sub)) > maxCaptureBytes {
				if arena != nil && arena.maxBytes > 0 && maxCaptureBytes < int64(maxScalarStringBytes) {
					return Value{}, fmt.Errorf("%w: regexp_matches capture bytes exceed remaining memory budget", ErrMemoryLimitExceeded)
				}
				return Value{}, fmt.Errorf("regexp_matches result exceeds maximum length of %d bytes", maxScalarStringBytes)
			}
			*totalOut += len(sub)
			v, err := scalarStringResult(sub, arena)
			if err != nil {
				return Value{}, err
			}
			elems[g-1] = v
		}
		return ArrayValue(elems), nil
	}

	captureBudgetFor := func(matchCount int) int64 {
		capMax := int64(maxScalarStringBytes)
		if arena != nil && arena.maxBytes > 0 {
			rem := arena.maxBytes - arena.UsedBytes() - scratchBytes - int64(matchCount)*perMatchBytes
			if rem < 0 {
				rem = 0
			}
			if rem < capMax {
				capMax = rem
			}
		}
		return capMax
	}

	totalOut := 0
	if !global {
		loc := re.FindStringSubmatchIndex(s)
		if loc == nil {
			return NullValue(), nil
		}
		if plan != nil {
			loc, err = pgRefinePOSIXSubmatches(s, loc, plan, nil)
			if err != nil {
				return Value{}, err
			}
		}
		return buildMatchArray(loc, &totalOut, captureBudgetFor(1))
	}

	// Global match: iterate using PostgreSQL's strict match stepper so adjacent
	// empty matches after nonempty matches are preserved while keeping full-input
	// anchor context and bounding allocations to maxMatches+1.
	allLocs, err := pgFindAllRegexpMatches(s, fullPat, re, plan, 0, maxMatches+1)
	if err != nil {
		return Value{}, err
	}
	if len(allLocs) == 0 {
		return NullValue(), nil
	}
	if len(allLocs) > maxMatches {
		return Value{}, fmt.Errorf("%w: regexp_matches match/capture allocation exceeds memory budget (limit %d matches for %d capture groups)", ErrMemoryLimitExceeded, maxMatches, numSub)
	}
	maxCaptureBytes := captureBudgetFor(len(allLocs))
	matches := make([]Value, len(allLocs))
	for i, loc := range allLocs {
		mVal, err := buildMatchArray(loc, &totalOut, maxCaptureBytes)
		if err != nil {
			return Value{}, err
		}
		matches[i] = mVal
	}
	return ArrayValue(matches), nil
}

// pgFindAllRegexpMatches finds up to limit matches of fullPat in s starting at
// or after startByte, following PostgreSQL's matching rules:
//   - Preserves adjacent empty matches immediately after nonempty matches (e.g. 'a*' on 'a').
//   - Preserves full-string anchor/word-boundary context (\A, ^, (?m)^, \b, \B) when pos > 0
//     without letting matches before pos consume eligible matches at pos.
func pgFindAllRegexpMatches(s, fullPat string, re *regexp.Regexp, plan *pgPOSIXSubmatchPlan, startByte, limit int) ([][]int, error) {
	if limit <= 0 || startByte > len(s) {
		return nil, nil
	}
	var reSuffix *regexp.Regexp
	var reAtZero *regexp.Regexp
	var reAfterPrev *regexp.Regexp
	var hasLineOrWord bool
	var suffixInit bool

	initSuffix := func() error {
		if suffixInit {
			return nil
		}
		suffixInit = true
		rewrittenPat, hlw, err := pgRewriteForNonZeroStart(fullPat)
		if err != nil {
			return fmt.Errorf("invalid regular expression: %w", err)
		}
		rs, _, _, err := compileCachedLongestRegexp(rewrittenPat)
		if err != nil {
			return fmt.Errorf("invalid regular expression: %w", err)
		}
		reSuffix = rs
		hasLineOrWord = hlw
		if hasLineOrWord {
			// reAfterPrev uses non-greedy (?s:\A.+?) over s[pos-prevSz:] to locate
			// the earliest valid match position >= pos in a single O(N) RE2 pass
			// while preserving exact preceding-rune context for OpBeginLine/\b/\B.
			apPat := "(?s:\\A.+?)(" + rewrittenPat + ")"
			ap, _, err := compileCachedRegexp(apPat)
			if err != nil {
				return fmt.Errorf("invalid regular expression: %w", err)
			}
			reAfterPrev = ap
			// reAtZero extracts exact PostgreSQL match selection (greedy or non-greedy)
			// anchored immediately after the preceding rune at that match position.
			azPat := "(?s:\\A.)(?:" + rewrittenPat + ")"
			az, _, _, err := compileCachedLongestRegexp(azPat)
			if err != nil {
				return fmt.Errorf("invalid regular expression: %w", err)
			}
			reAtZero = az
		}
		return nil
	}

	const maxRegexpScanBytes int64 = 64 << 20 // 64 MiB cumulative scan work cap
	var scannedBytes int64
	findBounded := func(rx *regexp.Regexp, text string) ([]int, error) {
		rr := pgCountingRuneReader{
			s:       text,
			scanned: &scannedBytes,
			limit:   maxRegexpScanBytes,
		}
		loc := rx.FindReaderSubmatchIndex(&rr)
		if rr.exceeded {
			return nil, fmt.Errorf("%w: regular expression scan work (%d bytes) exceeds budget (%d bytes)", ErrMemoryLimitExceeded, scannedBytes, maxRegexpScanBytes)
		}
		return loc, nil
	}
	var results [][]int
	var refineScratch *pgPOSIXSubmatchScratch
	pos := startByte
	for len(results) < limit && pos <= len(s) {
		scannedBytes++
		if scannedBytes > maxRegexpScanBytes {
			return nil, fmt.Errorf("%w: regular expression scan work (%d bytes) exceeds budget (%d bytes)", ErrMemoryLimitExceeded, scannedBytes, maxRegexpScanBytes)
		}
		var m []int
		if pos == 0 {
			var err error
			m, err = findBounded(re, s)
			if err != nil {
				return nil, err
			}
			if m == nil {
				break
			}
		} else {
			if err := initSuffix(); err != nil {
				return nil, err
			}
			if !hasLineOrWord {
				sub := s[pos:]
				cand, err := findBounded(reSuffix, sub)
				if err != nil {
					return nil, err
				}
				if cand == nil {
					break
				}
				m = make([]int, len(cand))
				for k := range cand {
					if cand[k] >= 0 {
						m[k] = pos + cand[k]
					} else {
						m[k] = -1
					}
				}
			} else {
				// Single O(N) pass over zero-copy s[pos-prevSz:] finds the earliest
				// genuine match >= pos with exact preceding-rune line/word context.
				_, prevSz := utf8.DecodeLastRuneInString(s[:pos])
				if prevSz <= 0 {
					prevSz = 1
				}
				probe := s[pos-prevSz:]
				ap, err := findBounded(reAfterPrev, probe)
				if err != nil {
					return nil, err
				}
				if ap == nil {
					break
				}
				matchPos := pos + ap[2] - prevSz
				_, mPrevSz := utf8.DecodeLastRuneInString(s[:matchPos])
				if mPrevSz <= 0 {
					mPrevSz = 1
				}
				az, err := findBounded(reAtZero, s[matchPos-mPrevSz:])
				if err != nil {
					return nil, err
				}
				if az == nil {
					break
				}
				m = make([]int, len(az))
				m[0] = matchPos
				m[1] = matchPos + az[1] - mPrevSz
				for k := 2; k < len(az); k++ {
					if az[k] >= 0 {
						m[k] = matchPos + az[k] - mPrevSz
					} else {
						m[k] = -1
					}
				}
			}
		}
		if plan != nil {
			if refineScratch == nil {
				refineScratch = newPGPOSIXSubmatchScratch(plan)
			}
			var rErr error
			m, rErr = pgRefinePOSIXSubmatches(s, m, plan, refineScratch)
			if rErr != nil {
				return nil, rErr
			}
		}
		results = append(results, m)
		if m[1] > m[0] {
			// Non-empty match: advance to m[1] so an adjacent empty match at m[1] is preserved.
			pos = m[1]
		} else {
			// Empty match: if at end of string, stop; otherwise advance by 1 UTF-8 rune.
			if m[1] >= len(s) {
				break
			}
			_, sz := utf8.DecodeRuneInString(s[m[1]:])
			if sz <= 0 {
				sz = 1
			}
			pos = m[1] + sz
		}
	}
	return results, nil
}

type pgCountingRuneReader struct {
	s        string
	pos      int
	scanned  *int64
	limit    int64
	exceeded bool
}

func (r *pgCountingRuneReader) ReadRune() (rune, int, error) {
	if r.pos >= len(r.s) {
		return 0, 0, io.EOF
	}
	b := r.s[r.pos]
	var rv rune
	var sz int
	if b < utf8.RuneSelf {
		rv = rune(b)
		sz = 1
	} else {
		rv, sz = utf8.DecodeRuneInString(r.s[r.pos:])
		if sz <= 0 {
			sz = 1
		}
	}
	r.pos += sz
	*r.scanned += int64(sz)
	if *r.scanned > r.limit {
		r.exceeded = true
		return 0, 0, io.EOF
	}
	return rv, sz, nil
}

func pgRegexpMatchLimit(numSub int, plan *pgPOSIXSubmatchPlan, arena *ByteArena) (int, error) {
	maxMatches, _, _, err := pgRegexpMatchLimitDetail(numSub, plan, arena)
	return maxMatches, err
}

func pgRegexpMatchLimitDetail(numSub int, plan *pgPOSIXSubmatchPlan, arena *ByteArena) (int, int64, int64, error) {
	slotsPerMatch := numSub
	if slotsPerMatch < 1 {
		slotsPerMatch = 1
	}
	indexBytes := int64(numSub+1) * 2 * int64(unsafe.Sizeof(int(0)))
	// Account for both the inner capture-group Value slice and the outer matches slice slot.
	valueBytes := int64(slotsPerMatch+1)*int64(unsafe.Sizeof(Value{})) + 24
	perMatchBytes := indexBytes + valueBytes
	scratchBytes := pgPOSIXSubmatchScratchBytes(plan)

	budgetBytes := int64(maxScalarStringBytes)
	if arena != nil && arena.maxBytes > 0 {
		rem := arena.maxBytes - arena.UsedBytes()
		if rem < budgetBytes {
			budgetBytes = rem
		}
	}
	if budgetBytes < scratchBytes+perMatchBytes {
		return 0, perMatchBytes, scratchBytes, fmt.Errorf("%w: regex capture/refinement allocation (%d bytes scratch + %d bytes/match) exceeds remaining memory budget (%d bytes)", ErrMemoryLimitExceeded, scratchBytes, perMatchBytes, budgetBytes)
	}
	maxMatches := (budgetBytes - scratchBytes) / perMatchBytes
	if maxMatches > maxRegexpMatchesCount {
		maxMatches = maxRegexpMatchesCount
	}
	if maxMatches < 1 {
		return 0, perMatchBytes, scratchBytes, fmt.Errorf("%w: regex capture allocation exceeds memory budget", ErrMemoryLimitExceeded)
	}
	return int(maxMatches), perMatchBytes, scratchBytes, nil
}

func (ce *CompiledExpr) evalRegexpInstr(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) < 2 || len(ce.args) > 7 {
		return Value{}, fmt.Errorf("regexp_instr requires 2 to 7 arguments")
	}
	sv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	pv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	start := int64(1)
	nOcc := int64(1)
	endOpt := int64(0)
	flags := ""
	subexpr := int64(0)

	if len(ce.args) >= 3 {
		v, err := ce.args[2].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.IsNullOrMissing() {
			return NullValue(), nil
		}
		var ok bool
		start, ok = scalarValueAsInt64(v)
		if !ok {
			return Value{}, fmt.Errorf("regexp_instr: start must be an integer")
		}
	}
	if len(ce.args) >= 4 {
		v, err := ce.args[3].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.IsNullOrMissing() {
			return NullValue(), nil
		}
		var ok bool
		nOcc, ok = scalarValueAsInt64(v)
		if !ok {
			return Value{}, fmt.Errorf("regexp_instr: N must be an integer")
		}
	}
	if len(ce.args) >= 5 {
		v, err := ce.args[4].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.IsNullOrMissing() {
			return NullValue(), nil
		}
		var ok bool
		endOpt, ok = scalarValueAsInt64(v)
		if !ok {
			return Value{}, fmt.Errorf("regexp_instr: endoption must be an integer")
		}
	}
	if len(ce.args) >= 6 {
		v, err := ce.args[5].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.IsNullOrMissing() {
			return NullValue(), nil
		}
		var ok bool
		flags, ok, err = scalarValueAsString(v, arena)
		if err != nil || !ok {
			return NullValue(), err
		}
	}
	if len(ce.args) >= 7 {
		v, err := ce.args[6].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if v.IsNullOrMissing() {
			return NullValue(), nil
		}
		var ok bool
		subexpr, ok = scalarValueAsInt64(v)
		if !ok {
			return Value{}, fmt.Errorf("regexp_instr: subexpr must be an integer")
		}
	}

	if sv.IsNullOrMissing() || pv.IsNullOrMissing() {
		return NullValue(), nil
	}
	if start < 1 {
		return Value{}, fmt.Errorf("invalid value for parameter \"start\": %d", start)
	}
	if nOcc < 1 {
		return Value{}, fmt.Errorf("invalid value for parameter \"N\": %d", nOcc)
	}
	if endOpt != 0 && endOpt != 1 {
		return Value{}, fmt.Errorf("invalid value for parameter \"endoption\": %d", endOpt)
	}
	if subexpr < 0 {
		return Value{}, fmt.Errorf("invalid value for parameter \"subexpr\": %d", subexpr)
	}

	s, ok, err := scalarValueAsString(sv, arena)
	if err != nil || !ok {
		return NullValue(), err
	}
	if len(s) > maxScalarStringBytes {
		return Value{}, fmt.Errorf("regexp_instr input length %d exceeds maximum %d bytes", len(s), maxScalarStringBytes)
	}
	pat, ok, err := scalarValueAsString(pv, arena)
	if err != nil || !ok {
		return NullValue(), err
	}

	fullPat, _, err := translatePGRegexpFlags(pat, flags, false)
	if err != nil {
		return Value{}, err
	}
	re, reMode, plan, err := compileCachedLongestRegexp(fullPat)
	if err != nil {
		return Value{}, fmt.Errorf("invalid regular expression: %w", err)
	}

	// Advance to 1-based rune index `start` without allocating []rune.
	startByte := 0
	var runeIdx int64 = 1
	for runeIdx < start {
		if startByte >= len(s) {
			return Int64Value(0), nil
		}
		_, sz := utf8.DecodeRuneInString(s[startByte:])
		if sz <= 0 {
			sz = 1
		}
		startByte += sz
		runeIdx++
	}

	// Even zero-width patterns can match at most len(s)+1 times.
	if nOcc > int64(len(s)-startByte)+1 {
		return Int64Value(0), nil
	}
	maxMatches, err := pgRegexpMatchLimit(re.NumSubexp(), plan, arena)
	if err != nil {
		return Value{}, fmt.Errorf("regexp_instr: %w", err)
	}
	if nOcc > int64(maxMatches) {
		return Value{}, fmt.Errorf("%w: regexp_instr occurrence N=%d exceeds match/capture budget (%d)", ErrMemoryLimitExceeded, nOcc, maxMatches)
	}

	// Find N-th occurrence using PostgreSQL's strict match stepper so adjacent empty
	// matches and full-string anchor/word-boundary context are preserved cleanly.
	_ = reMode
	allLocs, err := pgFindAllRegexpMatches(s, fullPat, re, plan, startByte, int(nOcc))
	if err != nil {
		return Value{}, err
	}
	if int64(len(allLocs)) < nOcc {
		return Int64Value(0), nil
	}
	loc := allLocs[nOcc-1]

	if loc == nil || int(subexpr) > re.NumSubexp() {
		return Int64Value(0), nil
	}
	pairIdx := int(subexpr) * 2
	if loc[pairIdx] < 0 || loc[pairIdx+1] < 0 {
		return Int64Value(0), nil
	}
	targetByte := loc[pairIdx]
	if endOpt == 1 {
		targetByte = loc[pairIdx+1]
	}
	pos := start + int64(utf8.RuneCountInString(s[startByte:targetByte]))
	return Int64Value(pos), nil
}

// ---------------------------------------------------------------------------
// 6. jsonb_set(target, path, new_val [, create_missing]) &
//    jsonb_insert(target, path, new_val [, insert_after])
// ---------------------------------------------------------------------------

func (ce *CompiledExpr) evalJsonbModify(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics, isInsert bool) (Value, error) {
	fnName := "jsonb_set"
	if isInsert {
		fnName = "jsonb_insert"
	}
	if len(ce.args) < 3 || len(ce.args) > 4 {
		return Value{}, fmt.Errorf("%s requires 3 or 4 arguments", fnName)
	}
	targetVal, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	pathVal, err := ce.args[1].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	newValRaw, err := ce.args[2].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	flagBool := !isInsert // create_missing defaults true; insert_after defaults false
	if len(ce.args) == 4 {
		fv, err := ce.args[3].Eval(tuple, meta, arena, semantics)
		if err != nil {
			return Value{}, err
		}
		if fv.IsNullOrMissing() {
			return NullValue(), nil
		}
		if fv.Kind != KindBool {
			return Value{}, fmt.Errorf("%s: 4th argument must be boolean", fnName)
		}
		flagBool = fv.Bool
	}
	if targetVal.IsNullOrMissing() || pathVal.IsNullOrMissing() || newValRaw.IsNullOrMissing() {
		return NullValue(), nil
	}

	budget := newJSONBMemBudget(arena)
	target, err := parseJSONBArgNode(targetVal, budget, 0)
	if err != nil {
		return Value{}, fmt.Errorf("%s: %w", fnName, err)
	}
	if target.kind != jsonbObject && target.kind != jsonbArray {
		return Value{}, fmt.Errorf("%s: cannot set path in scalar", fnName)
	}
	path, err := parsePGTextArrayPath(pathVal, arena, budget)
	if err != nil {
		return Value{}, fmt.Errorf("%s: %w", fnName, err)
	}
	newVal, err := parseJSONBArgNode(newValRaw, budget, 0)
	if err != nil {
		return Value{}, fmt.Errorf("%s: %w", fnName, err)
	}
	if len(path) > maxJSONBPathDepth {
		return Value{}, fmt.Errorf("%s: path depth %d exceeds maximum %d", fnName, len(path), maxJSONBPathDepth)
	}
	out := target
	if len(path) > 0 {
		out, err = applyJSONBNodeModify(target, path, newVal, isInsert, flagBool, 0, budget)
		if err != nil {
			return Value{}, fmt.Errorf("%s: %w", fnName, err)
		}
	}
	if jsonbNodeHeight(out) > maxJSONBDepth {
		return Value{}, fmt.Errorf("%s: json nesting depth exceeds maximum %d", fnName, maxJSONBDepth)
	}
	res, err := serializeJSONBNode(out, arena, budget)
	if err != nil {
		return Value{}, fmt.Errorf("%s: %w", fnName, err)
	}
	return res, nil
}

type jsonbMemBudget struct {
	rem int64
}

func newJSONBMemBudget(arena *ByteArena) *jsonbMemBudget {
	rem := int64(maxScalarStringBytes)
	if arena != nil && arena.maxBytes > 0 {
		arenaRem := arena.maxBytes - arena.UsedBytes()
		if arenaRem < rem {
			rem = arenaRem
		}
	}
	return &jsonbMemBudget{rem: rem}
}

func (b *jsonbMemBudget) charge(n int64) error {
	if b == nil {
		return nil
	}
	if n < 0 || n > b.rem {
		return fmt.Errorf("%w: jsonb allocation (%d bytes) exceeds remaining memory budget (%d bytes)", ErrMemoryLimitExceeded, n, b.rem)
	}
	b.rem -= n
	return nil
}

type jsonbNodeKind uint8

const (
	jsonbNull jsonbNodeKind = iota
	jsonbBool
	jsonbNumber // exact raw JSON number text (no float64 rounding)
	jsonbString
	jsonbArray
	jsonbObject
)

type jsonbNode struct {
	kind  jsonbNodeKind
	bval  bool
	str   string
	elems []jsonbNode
	keys  []string
	vals  []jsonbNode
}

func parseJSONBArgNode(v Value, budget *jsonbMemBudget, depth int) (jsonbNode, error) {
	if depth > maxJSONBDepth {
		return jsonbNode{}, fmt.Errorf("json nesting depth exceeds maximum %d", maxJSONBDepth)
	}
	const nodeSize = int64(unsafe.Sizeof(jsonbNode{}))
	switch v.Kind {
	case KindNull, KindMissing:
		return jsonbNode{kind: jsonbNull}, nil
	case KindBool:
		return jsonbNode{kind: jsonbBool, bval: v.Bool}, nil
	case KindInt64:
		s := strconv.FormatInt(v.I64, 10)
		if err := budget.charge(int64(len(s))); err != nil {
			return jsonbNode{}, err
		}
		return jsonbNode{kind: jsonbNumber, str: s}, nil
	case KindUint64:
		s := strconv.FormatUint(v.U64, 10)
		if err := budget.charge(int64(len(s))); err != nil {
			return jsonbNode{}, err
		}
		return jsonbNode{kind: jsonbNumber, str: s}, nil
	case KindFloat64:
		if math.IsNaN(v.F64) || math.IsInf(v.F64, 0) {
			return jsonbNode{}, fmt.Errorf("invalid input syntax for type json: NaN/Infinity not allowed")
		}
		s := strconv.FormatFloat(v.F64, 'g', -1, 64)
		if err := budget.charge(int64(len(s))); err != nil {
			return jsonbNode{}, err
		}
		return jsonbNode{kind: jsonbNumber, str: s}, nil
	case KindArray:
		if depth+1 > maxJSONBDepth {
			return jsonbNode{}, fmt.Errorf("json nesting depth exceeds maximum %d", maxJSONBDepth)
		}
		if err := budget.charge(int64(len(v.Elems)) * nodeSize); err != nil {
			return jsonbNode{}, err
		}
		elems := make([]jsonbNode, len(v.Elems))
		for i, e := range v.Elems {
			var err error
			elems[i], err = parseJSONBArgNode(e, budget, depth+1)
			if err != nil {
				return jsonbNode{}, err
			}
		}
		return jsonbNode{kind: jsonbArray, elems: elems}, nil
	case KindObject:
		if depth+1 > maxJSONBDepth {
			return jsonbNode{}, fmt.Errorf("json nesting depth exceeds maximum %d", maxJSONBDepth)
		}
		var keys []string
		var vals []jsonbNode
		keyPos := make(map[string]int)
		for i := 0; i+1 < len(v.Elems); i += 2 {
			k := v.Elems[i].AsString()
			if strings.IndexByte(k, 0) >= 0 || !utf8.ValidString(k) {
				return jsonbNode{}, fmt.Errorf("invalid input syntax for type jsonb")
			}
			vv, err := parseJSONBArgNode(v.Elems[i+1], budget, depth+1)
			if err != nil {
				return jsonbNode{}, err
			}
			if idx, exists := keyPos[k]; exists {
				vals[idx] = vv
				continue
			}
			if err := budget.charge(nodeSize + int64(len(k)) + 16); err != nil {
				return jsonbNode{}, err
			}
			keyPos[k] = len(keys)
			keys = append(keys, k)
			vals = append(vals, vv)
		}
		return jsonbNode{kind: jsonbObject, keys: keys, vals: vals}, nil
	case KindString, KindBytes:
		if len(v.Bytes) > maxScalarStringBytes {
			return jsonbNode{}, fmt.Errorf("jsonb value length %d exceeds maximum %d bytes", len(v.Bytes), maxScalarStringBytes)
		}
		if depth > 0 {
			// Inside an already-native KindObject/KindArray container, string/bytes
			// children are native string values, not serialized JSON text.
			if bytes.IndexByte(v.Bytes, 0) >= 0 || !utf8.Valid(v.Bytes) {
				return jsonbNode{}, fmt.Errorf("invalid input syntax for type jsonb")
			}
			if err := budget.charge(int64(len(v.Bytes))); err != nil {
				return jsonbNode{}, err
			}
			return jsonbNode{kind: jsonbString, str: v.AsString()}, nil
		}
		if budget != nil && int64(len(v.Bytes)) > budget.rem {
			return jsonbNode{}, fmt.Errorf("%w: jsonb input length (%d bytes) exceeds remaining memory budget (%d bytes)", ErrMemoryLimitExceeded, len(v.Bytes), budget.rem)
		}
		if !pgIsValidJSONB(v.Bytes) {
			return jsonbNode{}, fmt.Errorf("invalid input syntax for type jsonb")
		}
		dec := json.NewDecoder(bytes.NewReader(v.Bytes))
		dec.UseNumber()
		node, err := decodeJSONBNodeBounded(dec, budget, depth)
		if err != nil {
			return jsonbNode{}, err
		}
		// Require EOF after the first JSON value (reject trailing values or malformed suffixes).
		if _, err := dec.Token(); err != io.EOF {
			if err == nil {
				return jsonbNode{}, fmt.Errorf("invalid input syntax for type json: trailing data")
			}
			return jsonbNode{}, fmt.Errorf("invalid input syntax for type json: %w", err)
		}
		return node, nil
	default:
		return jsonbNode{}, fmt.Errorf("unsupported jsonb value kind %s", v.Kind)
	}
}

func decodeJSONBNodeBounded(dec *json.Decoder, budget *jsonbMemBudget, depth int) (jsonbNode, error) {
	if depth > maxJSONBDepth {
		return jsonbNode{}, fmt.Errorf("json nesting depth exceeds maximum %d", maxJSONBDepth)
	}
	tok, err := dec.Token()
	if err != nil {
		return jsonbNode{}, fmt.Errorf("invalid input syntax for type json: %w", err)
	}
	return decodeJSONBTokenNodeBounded(tok, dec, budget, depth)
}

func decodeJSONBTokenNodeBounded(tok json.Token, dec *json.Decoder, budget *jsonbMemBudget, depth int) (jsonbNode, error) {
	const nodeSize = int64(unsafe.Sizeof(jsonbNode{}))
	switch x := tok.(type) {
	case nil:
		return jsonbNode{kind: jsonbNull}, nil
	case bool:
		return jsonbNode{kind: jsonbBool, bval: x}, nil
	case json.Number:
		// Preserve exact JSON numeric representation (PostgreSQL numeric contract)
		// without rounding through float64.
		s := x.String()
		if err := budget.charge(int64(len(s))); err != nil {
			return jsonbNode{}, err
		}
		return jsonbNode{kind: jsonbNumber, str: s}, nil
	case string:
		if err := budget.charge(int64(len(x))); err != nil {
			return jsonbNode{}, err
		}
		return jsonbNode{kind: jsonbString, str: x}, nil
	case json.Delim:
		switch x {
		case '[':
			if depth+1 > maxJSONBDepth {
				return jsonbNode{}, fmt.Errorf("json nesting depth exceeds maximum %d", maxJSONBDepth)
			}
			var elems []jsonbNode
			for dec.More() {
				if err := budget.charge(nodeSize); err != nil {
					return jsonbNode{}, err
				}
				ev, err := decodeJSONBNodeBounded(dec, budget, depth+1)
				if err != nil {
					return jsonbNode{}, err
				}
				elems = append(elems, ev)
			}
			endTok, err := dec.Token()
			if err != nil || endTok != json.Delim(']') {
				return jsonbNode{}, fmt.Errorf("invalid input syntax for type json: expected ']'")
			}
			return jsonbNode{kind: jsonbArray, elems: elems}, nil
		case '{':
			if depth+1 > maxJSONBDepth {
				return jsonbNode{}, fmt.Errorf("json nesting depth exceeds maximum %d", maxJSONBDepth)
			}
			var keys []string
			var vals []jsonbNode
			keyPos := make(map[string]int)
			for dec.More() {
				keyTok, err := dec.Token()
				if err != nil {
					return jsonbNode{}, fmt.Errorf("invalid input syntax for type json: %w", err)
				}
				keyStr, ok := keyTok.(string)
				if !ok {
					return jsonbNode{}, fmt.Errorf("invalid input syntax for type json: expected string key")
				}
				vv, err := decodeJSONBNodeBounded(dec, budget, depth+1)
				if err != nil {
					return jsonbNode{}, err
				}
				if idx, exists := keyPos[keyStr]; exists {
					// PostgreSQL jsonb semantics: last duplicate key wins.
					vals[idx] = vv
					continue
				}
				if err := budget.charge(nodeSize + int64(len(keyStr)) + 16); err != nil {
					return jsonbNode{}, err
				}
				keyPos[keyStr] = len(keys)
				keys = append(keys, keyStr)
				vals = append(vals, vv)
			}
			endTok, err := dec.Token()
			if err != nil || endTok != json.Delim('}') {
				return jsonbNode{}, fmt.Errorf("invalid input syntax for type json: expected '}'")
			}
			return jsonbNode{kind: jsonbObject, keys: keys, vals: vals}, nil
		default:
			return jsonbNode{}, fmt.Errorf("invalid input syntax for type json: unexpected delimiter %q", x)
		}
	default:
		return jsonbNode{}, fmt.Errorf("unsupported json token %T", tok)
	}
}

func appendJSONStringBounded(dst []byte, s string, budget *jsonbMemBudget) ([]byte, error) {
	// Fast estimate: at least len(s)+2 bytes; exact escape length computed in pass 1.
	extra := 2
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '"' || c == '\\' || c == '\b' || c == '\f' || c == '\n' || c == '\r' || c == '\t' {
			extra++
		} else if c < 0x20 {
			extra += 5
		}
	}
	need := len(s) + extra
	if len(dst)+need > maxScalarStringBytes {
		return nil, fmt.Errorf("jsonb result exceeds maximum length of %d bytes", maxScalarStringBytes)
	}
	if err := budget.charge(int64(need)); err != nil {
		return nil, err
	}
	dst = append(dst, '"')
	const hexDigits = "0123456789abcdef"
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '"':
			dst = append(dst, '\\', '"')
		case '\\':
			dst = append(dst, '\\', '\\')
		case '\b':
			dst = append(dst, '\\', 'b')
		case '\f':
			dst = append(dst, '\\', 'f')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		default:
			if c < 0x20 {
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0xf])
			} else {
				dst = append(dst, c)
			}
		}
	}
	dst = append(dst, '"')
	return dst, nil
}

func appendJSONRawBounded(dst []byte, s string, budget *jsonbMemBudget) ([]byte, error) {
	if len(dst)+len(s) > maxScalarStringBytes {
		return nil, fmt.Errorf("jsonb result exceeds maximum length of %d bytes", maxScalarStringBytes)
	}
	if err := budget.charge(int64(len(s))); err != nil {
		return nil, err
	}
	return append(dst, s...), nil
}

func appendJSONBNodeBounded(dst []byte, n jsonbNode, budget *jsonbMemBudget) ([]byte, error) {
	switch n.kind {
	case jsonbNull:
		return appendJSONRawBounded(dst, "null", budget)
	case jsonbBool:
		if n.bval {
			return appendJSONRawBounded(dst, "true", budget)
		}
		return appendJSONRawBounded(dst, "false", budget)
	case jsonbNumber:
		return appendJSONRawBounded(dst, n.str, budget)
	case jsonbString:
		return appendJSONStringBounded(dst, n.str, budget)
	case jsonbArray:
		var err error
		dst, err = appendJSONRawBounded(dst, "[", budget)
		if err != nil {
			return nil, err
		}
		for i, elem := range n.elems {
			if i > 0 {
				dst, err = appendJSONRawBounded(dst, ",", budget)
				if err != nil {
					return nil, err
				}
			}
			dst, err = appendJSONBNodeBounded(dst, elem, budget)
			if err != nil {
				return nil, err
			}
		}
		return appendJSONRawBounded(dst, "]", budget)
	case jsonbObject:
		var err error
		dst, err = appendJSONRawBounded(dst, "{", budget)
		if err != nil {
			return nil, err
		}
		for i := range n.keys {
			if i > 0 {
				dst, err = appendJSONRawBounded(dst, ",", budget)
				if err != nil {
					return nil, err
				}
			}
			dst, err = appendJSONStringBounded(dst, n.keys[i], budget)
			if err != nil {
				return nil, err
			}
			dst, err = appendJSONRawBounded(dst, ":", budget)
			if err != nil {
				return nil, err
			}
			dst, err = appendJSONBNodeBounded(dst, n.vals[i], budget)
			if err != nil {
				return nil, err
			}
		}
		return appendJSONRawBounded(dst, "}", budget)
	default:
		return appendJSONRawBounded(dst, "null", budget)
	}
}

func jsonbNodeHeight(n jsonbNode) int {
	switch n.kind {
	case jsonbArray:
		maxChild := 0
		for _, e := range n.elems {
			if h := jsonbNodeHeight(e); h > maxChild {
				maxChild = h
			}
		}
		return 1 + maxChild
	case jsonbObject:
		maxChild := 0
		for _, v := range n.vals {
			if h := jsonbNodeHeight(v); h > maxChild {
				maxChild = h
			}
		}
		return 1 + maxChild
	default:
		return 0
	}
}

func jsonStringEncodedLen(s string) int {
	extra := 2
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '"' || c == '\\' || c == '\b' || c == '\f' || c == '\n' || c == '\r' || c == '\t' {
			extra++
		} else if c < 0x20 {
			extra += 5
		}
	}
	return len(s) + extra
}

func measureJSONBNodeBounded(n jsonbNode, total *int, budget *jsonbMemBudget) error {
	add := func(k int) error {
		if k > maxScalarStringBytes-*total {
			return fmt.Errorf("jsonb result exceeds maximum length of %d bytes", maxScalarStringBytes)
		}
		if err := budget.charge(int64(k)); err != nil {
			return err
		}
		*total += k
		return nil
	}
	switch n.kind {
	case jsonbNull:
		return add(4)
	case jsonbBool:
		if n.bval {
			return add(4)
		}
		return add(5)
	case jsonbNumber:
		return add(len(n.str))
	case jsonbString:
		return add(jsonStringEncodedLen(n.str))
	case jsonbArray:
		if err := add(2); err != nil {
			return err
		}
		for i, e := range n.elems {
			if i > 0 {
				if err := add(1); err != nil {
					return err
				}
			}
			if err := measureJSONBNodeBounded(e, total, budget); err != nil {
				return err
			}
		}
		return nil
	case jsonbObject:
		if err := add(2); err != nil {
			return err
		}
		for i := range n.keys {
			if i > 0 {
				if err := add(1); err != nil {
					return err
				}
			}
			if err := add(jsonStringEncodedLen(n.keys[i]) + 1); err != nil {
				return err
			}
			if err := measureJSONBNodeBounded(n.vals[i], total, budget); err != nil {
				return err
			}
		}
		return nil
	default:
		return add(4)
	}
}

func serializeJSONBNode(n jsonbNode, arena *ByteArena, budget *jsonbMemBudget) (Value, error) {
	totalBytes := 0
	if err := measureJSONBNodeBounded(n, &totalBytes, budget); err != nil {
		return Value{}, err
	}
	var dst []byte
	if arena != nil {
		raw, err := arena.Alloc(totalBytes)
		if err != nil {
			return Value{}, err
		}
		dst = raw[:0]
	} else {
		dst = make([]byte, 0, totalBytes)
	}
	// Budget was already charged by measureJSONBNodeBounded; pass nil budget during write.
	buf, err := appendJSONBNodeBounded(dst, n, nil)
	if err != nil {
		return Value{}, err
	}
	return StringBytesValue(buf), nil
}

func parsePGTextArrayPath(v Value, arena *ByteArena, budget *jsonbMemBudget) ([]string, error) {
	if v.Kind == KindArray {
		if len(v.Elems) > maxJSONBPathDepth {
			return nil, fmt.Errorf("path length %d exceeds maximum %d", len(v.Elems), maxJSONBPathDepth)
		}
		out := make([]string, len(v.Elems))
		for i, e := range v.Elems {
			if e.IsNullOrMissing() {
				return nil, fmt.Errorf("path element at position %d cannot be null", i+1)
			}
			s, _, err := scalarValueAsString(e, arena)
			if err != nil {
				return nil, err
			}
			if len(s) > maxScalarStringBytes {
				return nil, fmt.Errorf("path element length %d exceeds maximum %d bytes", len(s), maxScalarStringBytes)
			}
			if err := budget.charge(int64(len(s))); err != nil {
				return nil, err
			}
			out[i] = string(append([]byte(nil), s...))
		}
		return out, nil
	}
	s, ok, err := scalarValueAsString(v, arena)
	if err != nil || !ok {
		return nil, fmt.Errorf("path must be a text array")
	}
	if len(s) > maxScalarStringBytes {
		return nil, fmt.Errorf("path length %d exceeds maximum %d bytes", len(s), maxScalarStringBytes)
	}
	if err := budget.charge(int64(len(s))); err != nil {
		return nil, err
	}
	s = strings.TrimSpace(s)
	if len(s) < 2 || s[0] != '{' || s[len(s)-1] != '}' {
		return nil, fmt.Errorf("malformed array literal: %q", s)
	}
	inner := s[1 : len(s)-1]
	allWS := true
	for j := 0; j < len(inner); j++ {
		if !isPGArrayWhitespace(inner[j]) {
			allWS = false
			break
		}
	}
	if allWS {
		return nil, nil
	}
	var out []string
	i := 0
	for i < len(inner) {
		if len(out) >= maxJSONBPathDepth {
			return nil, fmt.Errorf("path length exceeds maximum %d", maxJSONBPathDepth)
		}
		if inner[i] == '"' {
			i++
			start := i
			hasEsc := false
			decLen := 0
			closed := false
			for i < len(inner) {
				if inner[i] == '\\' && i+1 < len(inner) {
					hasEsc = true
					decLen++
					i += 2
					continue
				}
				if inner[i] == '"' {
					closed = true
					break
				}
				decLen++
				i++
			}
			if !closed {
				return nil, fmt.Errorf("malformed array literal: unterminated quote")
			}
			end := i
			i++ // consume closing quote
			if !hasEsc {
				out = append(out, inner[start:end])
			} else {
				if err := budget.charge(int64(decLen)); err != nil {
					return nil, err
				}
				elem := make([]byte, 0, decLen)
				for j := start; j < end; {
					if inner[j] == '\\' && j+1 < end {
						elem = append(elem, inner[j+1])
						j += 2
						continue
					}
					elem = append(elem, inner[j])
					j++
				}
				out = append(out, string(elem))
			}
			for i < len(inner) && isPGArrayWhitespace(inner[i]) {
				i++
			}
			if i < len(inner) {
				if inner[i] != ',' {
					return nil, fmt.Errorf("malformed array literal: expected ','")
				}
				i++
				for i < len(inner) && isPGArrayWhitespace(inner[i]) {
					i++
				}
				if i == len(inner) {
					return nil, fmt.Errorf("malformed array literal: trailing comma")
				}
			}
		} else {
			for i < len(inner) && isPGArrayWhitespace(inner[i]) {
				i++
			}
			if i < len(inner) && inner[i] == '"' {
				continue
			}
			var elem []byte
			hasEscape := false
			lastNonSpace := 0
			for i < len(inner) && inner[i] != ',' {
				if inner[i] == '\\' {
					if i+1 >= len(inner) {
						return nil, fmt.Errorf("malformed array literal: trailing backslash")
					}
					hasEscape = true
					elem = append(elem, inner[i+1])
					lastNonSpace = len(elem)
					i += 2
					continue
				}
				c := inner[i]
				elem = append(elem, c)
				if !isPGArrayWhitespace(c) {
					lastNonSpace = len(elem)
				}
				i++
			}
			elem = elem[:lastNonSpace]
			if !hasEscape && len(elem) == 0 {
				return nil, fmt.Errorf("malformed array literal: empty unquoted element")
			}
			if !hasEscape && strings.EqualFold(string(elem), "NULL") {
				return nil, fmt.Errorf("path element cannot be null")
			}
			out = append(out, string(elem))
			if i < len(inner) && inner[i] == ',' {
				i++
				if i == len(inner) {
					return nil, fmt.Errorf("malformed array literal: trailing comma")
				}
			}
		}
	}
	return out, nil
}

func isPGArrayWhitespace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f'
}

func applyJSONBNodeModify(cur jsonbNode, path []string, newVal jsonbNode, isInsert, flagBool bool, depth int, budget *jsonbMemBudget) (jsonbNode, error) {
	if len(path) == 0 || depth > maxJSONBDepth {
		return cur, nil
	}
	const nodeSize = int64(unsafe.Sizeof(jsonbNode{}))
	seg := path[0]
	isLast := len(path) == 1

	switch cur.kind {
	case jsonbObject:
		foundIdx := -1
		for i, k := range cur.keys {
			if k == seg {
				foundIdx = i
				break
			}
		}
		if isLast {
			if foundIdx >= 0 {
				if isInsert {
					// PostgreSQL jsonb_insert raises an error if the target key already exists.
					return jsonbNode{}, fmt.Errorf("cannot replace existing key %q", seg)
				}
				if err := budget.charge(int64(len(cur.vals)) * nodeSize); err != nil {
					return jsonbNode{}, err
				}
				cpVals := make([]jsonbNode, len(cur.vals))
				copy(cpVals, cur.vals)
				cpVals[foundIdx] = newVal
				return jsonbNode{kind: jsonbObject, keys: cur.keys, vals: cpVals}, nil
			}
			// Key not found.
			if !isInsert && !flagBool {
				// jsonb_set with create_missing=false does not add new keys.
				return cur, nil
			}
			if err := budget.charge(int64(len(cur.vals)+1)*nodeSize + int64(len(seg)) + 16); err != nil {
				return jsonbNode{}, err
			}
			cpKeys := make([]string, len(cur.keys)+1)
			copy(cpKeys, cur.keys)
			cpKeys[len(cur.keys)] = seg
			cpVals := make([]jsonbNode, len(cur.vals)+1)
			copy(cpVals, cur.vals)
			cpVals[len(cur.vals)] = newVal
			return jsonbNode{kind: jsonbObject, keys: cpKeys, vals: cpVals}, nil
		}
		if foundIdx < 0 {
			return cur, nil
		}
		updated, err := applyJSONBNodeModify(cur.vals[foundIdx], path[1:], newVal, isInsert, flagBool, depth+1, budget)
		if err != nil {
			return jsonbNode{}, err
		}
		if err := budget.charge(int64(len(cur.vals)) * nodeSize); err != nil {
			return jsonbNode{}, err
		}
		cpVals := make([]jsonbNode, len(cur.vals))
		copy(cpVals, cur.vals)
		cpVals[foundIdx] = updated
		return jsonbNode{kind: jsonbObject, keys: cur.keys, vals: cpVals}, nil

	case jsonbArray:
		idx64, err := strconv.ParseInt(seg, 10, 32)
		if err != nil {
			return jsonbNode{}, fmt.Errorf("path element %q is not an integer", seg)
		}
		idx := int(idx64)
		n := len(cur.elems)
		if isLast {
			if isInsert {
				// jsonb_insert: compute insertion index without signed integer overflow.
				var pos int
				if idx < 0 {
					if idx < -n {
						pos = 0
					} else {
						pos = n + idx
						if flagBool { // insert_after
							pos++
						}
					}
				} else {
					if idx >= n {
						pos = n
					} else {
						pos = idx
						if flagBool { // insert_after
							pos++
						}
					}
				}
				if err := budget.charge(int64(n+1) * nodeSize); err != nil {
					return jsonbNode{}, err
				}
				cp := make([]jsonbNode, n+1)
				copy(cp[:pos], cur.elems[:pos])
				cp[pos] = newVal
				copy(cp[pos+1:], cur.elems[pos:])
				return jsonbNode{kind: jsonbArray, elems: cp}, nil
			}
			// jsonb_set on array.
			origNeg := idx < 0
			resolved := idx
			if resolved < 0 {
				resolved = n + resolved
			}
			if resolved >= 0 && resolved < n {
				if err := budget.charge(int64(n) * nodeSize); err != nil {
					return jsonbNode{}, err
				}
				cp := make([]jsonbNode, n)
				copy(cp, cur.elems)
				cp[resolved] = newVal
				return jsonbNode{kind: jsonbArray, elems: cp}, nil
			}
			if !flagBool { // create_missing == false
				return cur, nil
			}
			if err := budget.charge(int64(n+1) * nodeSize); err != nil {
				return jsonbNode{}, err
			}
			if origNeg && resolved < 0 {
				// Negative index past start -> prepend.
				cp := make([]jsonbNode, n+1)
				cp[0] = newVal
				copy(cp[1:], cur.elems)
				return jsonbNode{kind: jsonbArray, elems: cp}, nil
			}
			// Positive index >= n -> append.
			cp := make([]jsonbNode, n+1)
			copy(cp, cur.elems)
			cp[n] = newVal
			return jsonbNode{kind: jsonbArray, elems: cp}, nil
		}
		resolved := idx
		if resolved < 0 {
			resolved = n + resolved
		}
		if resolved < 0 || resolved >= n {
			return cur, nil
		}
		updated, err := applyJSONBNodeModify(cur.elems[resolved], path[1:], newVal, isInsert, flagBool, depth+1, budget)
		if err != nil {
			return jsonbNode{}, err
		}
		if err := budget.charge(int64(n) * nodeSize); err != nil {
			return jsonbNode{}, err
		}
		cp := make([]jsonbNode, n)
		copy(cp, cur.elems)
		cp[resolved] = updated
		return jsonbNode{kind: jsonbArray, elems: cp}, nil

	default:
		return cur, nil
	}
}

func pgBoolArg(v Value) (bool, error) {
	switch v.Kind {
	case KindBool:
		return v.Bool, nil
	case KindString:
		b, ok := ParsePGBool(v.AsStringUnsafe())
		if !ok {
			return false, fmt.Errorf("invalid input syntax for type boolean: %q", v.AsString())
		}
		return b, nil
	default:
		return false, fmt.Errorf("argument must be type boolean, not type %s", v.Kind)
	}
}

func (ce *CompiledExpr) evalBoolContext(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) != 1 {
		return Value{}, fmt.Errorf("boolean predicate requires 1 argument")
	}
	v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if v.IsNullOrMissing() {
		return NullValue(), nil
	}
	b, err := pgBoolArg(v)
	if err != nil {
		return Value{}, err
	}
	return BoolValue(b), nil
}

func (ce *CompiledExpr) evalBoolCmpFunc(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) != 2 {
		return Value{}, fmt.Errorf("boolean comparison function requires 2 arguments")
	}
	lv, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	rv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if lv.IsNullOrMissing() || rv.IsNullOrMissing() {
		return NullValue(), nil
	}
	lb, err := pgBoolArg(lv)
	if err != nil {
		return Value{}, err
	}
	rb, err := pgBoolArg(rv)
	if err != nil {
		return Value{}, err
	}
	var res bool
	switch ce.fn {
	case fnBoolEq:
		res = lb == rb
	case fnBoolNe:
		res = lb != rb
	case fnBoolLt:
		res = !lb && rb
	case fnBoolGt:
		res = lb && !rb
	case fnBoolLe:
		res = !lb || rb
	case fnBoolGe:
		res = lb || !rb
	}
	return BoolValue(res), nil
}

func pgAbsInt64ToUint64(v int64) uint64 {
	if v >= 0 {
		return uint64(v)
	}
	return uint64(-(v + 1)) + 1
}

func pgGCDUint64(a, b uint64) uint64 {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

func pgInt64Arg(v Value, fnName string) (int64, error) {
	switch v.Kind {
	case KindInt64:
		return v.I64, nil
	case KindUint64:
		if v.U64 > math.MaxInt64 {
			return 0, fmt.Errorf("bigint out of range")
		}
		return int64(v.U64), nil
	default:
		return 0, fmt.Errorf("%s requires integer arguments", fnName)
	}
}

func (ce *CompiledExpr) evalGCD(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) != 2 {
		return Value{}, fmt.Errorf("gcd requires 2 arguments")
	}
	av, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	bv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if av.IsNullOrMissing() || bv.IsNullOrMissing() {
		return NullValue(), nil
	}
	a, err := pgInt64Arg(av, "gcd")
	if err != nil {
		return Value{}, err
	}
	b, err := pgInt64Arg(bv, "gcd")
	if err != nil {
		return Value{}, err
	}
	g := pgGCDUint64(pgAbsInt64ToUint64(a), pgAbsInt64ToUint64(b))
	if g > math.MaxInt64 {
		return Value{}, fmt.Errorf("bigint out of range")
	}
	return Int64Value(int64(g)), nil
}

func (ce *CompiledExpr) evalLCM(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) != 2 {
		return Value{}, fmt.Errorf("lcm requires 2 arguments")
	}
	av, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	bv, err := ce.args[1].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if av.IsNullOrMissing() || bv.IsNullOrMissing() {
		return NullValue(), nil
	}
	a, err := pgInt64Arg(av, "lcm")
	if err != nil {
		return Value{}, err
	}
	b, err := pgInt64Arg(bv, "lcm")
	if err != nil {
		return Value{}, err
	}
	ua := pgAbsInt64ToUint64(a)
	ub := pgAbsInt64ToUint64(b)
	if ua == 0 || ub == 0 {
		return Int64Value(0), nil
	}
	g := pgGCDUint64(ua, ub)
	hi, lo := bits.Mul64(ua/g, ub)
	if hi != 0 || lo > math.MaxInt64 {
		return Value{}, fmt.Errorf("bigint out of range")
	}
	return Int64Value(int64(lo)), nil
}

func pgValueContainsObject(v Value, depth int) bool {
	if depth > maxArrayLiteralDepth {
		return false
	}
	if v.Kind == KindObject {
		return true
	}
	if v.Kind == KindArray {
		for i := range v.Elems {
			if pgValueContainsObject(v.Elems[i], depth+1) {
				return true
			}
		}
	}
	return false
}

func (ce *CompiledExpr) evalQuoteLiteral(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics, nullable bool) (Value, error) {
	if len(ce.args) != 1 {
		if nullable {
			return Value{}, fmt.Errorf("quote_nullable requires 1 argument")
		}
		return Value{}, fmt.Errorf("quote_literal requires 1 argument")
	}
	v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if v.IsNullOrMissing() {
		if nullable {
			return StringValue("NULL"), nil
		}
		return NullValue(), nil
	}
	var raw string
	switch {
	case v.Kind == KindBytes:
		// Hex-encoded bytea (`\x` + 2*len) wrapped as `E'\\x...'` has exact length 2*len + 6.
		if len(v.Bytes) > (maxScalarStringBytes-6)/2 {
			return Value{}, fmt.Errorf("quoted string exceeds maximum size (%d bytes)", maxScalarStringBytes)
		}
		raw = `\x` + hex.EncodeToString(v.Bytes)
	case v.Kind == KindObject || (v.Kind == KindArray && pgValueContainsObject(v, 0)):
		jb, err := json.Marshal(ValueToAny(v))
		if err != nil {
			return Value{}, err
		}
		if len(jb) > maxScalarStringBytes {
			return Value{}, fmt.Errorf("quoted string exceeds maximum size (%d bytes)", maxScalarStringBytes)
		}
		raw = string(jb)
	default:
		rawBytes, err := FormatValueString(v, arena)
		if err != nil {
			return Value{}, err
		}
		raw = string(rawBytes)
	}
	hasBackslash := strings.IndexByte(raw, '\\') >= 0
	expandedLen := len(raw) + 2
	if hasBackslash {
		expandedLen++ // leading 'E'
	}
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c == '\'' || (hasBackslash && c == '\\') {
			expandedLen++
		}
		if expandedLen > maxScalarStringBytes {
			return Value{}, fmt.Errorf("quoted string exceeds maximum size (%d bytes)", maxScalarStringBytes)
		}
	}
	if expandedLen > maxScalarStringBytes {
		return Value{}, fmt.Errorf("quoted string exceeds maximum size (%d bytes)", maxScalarStringBytes)
	}
	var b strings.Builder
	b.Grow(expandedLen)
	if hasBackslash {
		b.WriteByte('E')
	}
	b.WriteByte('\'')
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c == '\'' || (hasBackslash && c == '\\') {
			b.WriteByte(c)
		}
		b.WriteByte(c)
	}
	b.WriteByte('\'')
	out := b.String()
	if arena != nil {
		copied, err := arena.CopyString(out)
		if err != nil {
			return Value{}, err
		}
		return StringBytesValue(copied), nil
	}
	return StringValue(out), nil
}

func (ce *CompiledExpr) evalQuoteIdent(tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (Value, error) {
	if len(ce.args) != 1 {
		return Value{}, fmt.Errorf("quote_ident requires 1 argument")
	}
	v, err := ce.args[0].Eval(tuple, meta, arena, semantics)
	if err != nil {
		return Value{}, err
	}
	if v.IsNullOrMissing() {
		return NullValue(), nil
	}
	if v.Kind != KindString {
		return Value{}, fmt.Errorf("function quote_ident(%s) does not exist", v.Kind)
	}
	rawBytes := v.Bytes
	raw := string(rawBytes)
	if !pgNeedsIdentQuoting(raw) {
		return StringBytesValue(rawBytes), nil
	}
	expandedLen := len(raw) + 2
	for i := 0; i < len(raw); i++ {
		if raw[i] == '"' {
			expandedLen++
			if expandedLen > maxScalarStringBytes {
				return Value{}, fmt.Errorf("quoted identifier exceeds maximum size (%d bytes)", maxScalarStringBytes)
			}
		}
	}
	if expandedLen > maxScalarStringBytes {
		return Value{}, fmt.Errorf("quoted identifier exceeds maximum size (%d bytes)", maxScalarStringBytes)
	}
	var b strings.Builder
	b.Grow(expandedLen)
	b.WriteByte('"')
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c == '"' {
			b.WriteByte('"')
		}
		b.WriteByte(c)
	}
	b.WriteByte('"')
	out := b.String()
	if arena != nil {
		copied, err := arena.CopyString(out)
		if err != nil {
			return Value{}, err
		}
		return StringBytesValue(copied), nil
	}
	return StringValue(out), nil
}
