package query

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

// PgInputErrorInfo backs pg_input_error_info(str, type_name). It reuses the
// pg_input_is_valid validators: valid reports whether s is valid input for the
// type; when it is not, msg/detail/code carry the PostgreSQL-style error
// message, optional detail ("" when none) and SQLSTATE. An unknown type is
// returned as err (PostgreSQL raises, rather than reports, that case).
func PgInputErrorInfo(s, tname string) (valid bool, msg, detail, code string, err error) {
	v, err := pgInputCheck(StringValue(s), s, tname)
	if err != nil {
		return false, "", "", "", err
	}
	if v.Bool {
		return true, "", "", "", nil
	}
	base, mods, _ := pgInputNormType(tname)
	trimmed := strings.TrimSpace(s)
	shown := pgInputTypeDisplay(base)
	syntax := func(c string) (bool, string, string, string, error) {
		return false, fmt.Sprintf("invalid input syntax for type %s: %q", shown, s), "", c, nil
	}
	switch base {
	case "INT2", "SMALLINT", "INT4", "INT", "INTEGER", "INT8", "BIGINT", "INT64":
		if pgHasPGIntSyntax(trimmed) {
			return false, fmt.Sprintf("value %q is out of range for type %s", s, shown), "", "22003", nil
		}
		return syntax("22P02")
	case "INT2VECTOR":
		pos := 0
		for pos < len(s) {
			for pos < len(s) && (s[pos] == ' ' || s[pos] == '\t' || s[pos] == '\n' || s[pos] == '\r' || s[pos] == '\v' || s[pos] == '\f') {
				pos++
			}
			if pos >= len(s) {
				break
			}
			tokStart := pos
			for pos < len(s) && !(s[pos] == ' ' || s[pos] == '\t' || s[pos] == '\n' || s[pos] == '\r' || s[pos] == '\v' || s[pos] == '\f') {
				pos++
			}
			tok := s[tokStart:pos]
			if rangeErr, ok := pgParseInt2VectorElem(tok); !ok {
				suffix := s[tokStart:]
				if rangeErr {
					return false, fmt.Sprintf("value %q is out of range for type smallint", suffix), "", "22003", nil
				}
				return false, fmt.Sprintf("invalid input syntax for type smallint: %q", suffix), "", "22P02", nil
			}
		}
		return syntax("22P02")
	case "FLOAT4", "REAL", "FLOAT8", "FLOAT", "FLOAT64", "DOUBLE", "DOUBLE PRECISION":
		bits := 64
		if base == "FLOAT4" || base == "REAL" {
			bits = 32
		}
		if !strings.ContainsAny(trimmed, "_xX") {
			f, perr := strconv.ParseFloat(trimmed, bits)
			underflow := perr == nil && floatStringHasNonZeroMantissa(trimmed) &&
				((bits == 32 && float32(f) == 0) || (bits == 64 && f == 0))
			if errors.Is(perr, strconv.ErrRange) || underflow {
				return false, fmt.Sprintf("%q is out of range for type %s", s, shown), "", "22003", nil
			}
		}
		return syntax("22P02")
	case "NUMERIC", "DECIMAL":
		if len(mods) > 0 && pgIsValidNumeric(trimmed, nil) {
			prec, scale := mods[0], 0
			if len(mods) == 2 {
				scale = mods[1]
			}
			return false, "numeric field overflow", fmt.Sprintf(
				"A field with precision %d, scale %d must round to an absolute value less than 10^%d.", prec, scale, prec-scale), "22003", nil
		}
		if pgHasNumericSyntax(trimmed) {
			return false, "value overflows numeric format", "", "22003", nil
		}
		return syntax("22P02")
	case "VARCHAR", "CHARACTER VARYING", "CHAR", "CHARACTER", "BPCHAR", "TEXT", "STRING", "NAME":
		if !utf8.ValidString(s) {
			return false, "invalid byte sequence for encoding \"UTF8\"", "", "22021", nil
		}
		lim := ""
		if len(mods) == 1 {
			lim = fmt.Sprintf("(%d)", mods[0])
		}
		return false, fmt.Sprintf("value too long for type %s%s", shown, lim), "", "22001", nil
	case "DATE", "TIMESTAMP", "TIMESTAMP WITHOUT TIME ZONE", "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE":
		return syntax("22007")
	case "JSON", "JSONB", "BYTEA":
		return false, "invalid input syntax for type " + shown, "", "22P02", nil
	case "TSVECTOR", "TSQUERY":
		return false, fmt.Sprintf("syntax error in %s: %q", shown, s), "", "42601", nil
	case "INET", "CIDR", "MACADDR", "MACADDR8", "REGCLASS", "REGTYPE", "MONEY":
		if _, cerr := EvalCastValue(StringValue(s), base, nil); cerr != nil {
			var se *pgCastStateError
			if errors.As(cerr, &se) {
				return false, se.msg, "", se.code, nil
			}
			return false, cerr.Error(), "", "22P02", nil
		}
		return syntax("22P02")
	case "BIT", "VARBIT", "BIT VARYING":
		if cerr := validatePGBitInputW7(s, base, mods); cerr != nil {
			var se *pgCastStateError
			if errors.As(cerr, &se) {
				return false, se.msg, "", se.code, nil
			}
			return false, cerr.Error(), "", "22P02", nil
		}
		return syntax("22P02")
	default:
		return syntax("22P02")
	}
}

// pgParseInt2VectorElem validates a single int2vector token using PostgreSQL's
// decimal-only signed 16-bit integer syntax (no 0x/0o/0b prefixes or '_'
// separators). It checks signed decimal int16 overflow before rejecting
// trailing non-digit characters (e.g., "50000x" reports rangeErr=true).
func pgParseInt2VectorElem(tok string) (rangeErr bool, ok bool) {
	if len(tok) == 0 {
		return false, false
	}
	i := 0
	if tok[i] == '+' || tok[i] == '-' {
		i++
	}
	startDigits := i
	for i < len(tok) && tok[i] >= '0' && tok[i] <= '9' {
		i++
	}
	if i == startDigits {
		return false, false
	}
	_, err := strconv.ParseInt(tok[:i], 10, 16)
	if err != nil {
		if errors.Is(err, strconv.ErrRange) {
			return true, false
		}
		return false, false
	}
	if i < len(tok) {
		return false, false
	}
	return false, true
}

// pgHasPGIntSyntax reports whether s is a syntactically valid PostgreSQL
// integer literal (decimal, 0x/0o/0b, with valid underscore separators),
// regardless of integer bit-width range.
func pgHasPGIntSyntax(s string) bool {
	if len(s) == 0 {
		return false
	}
	i := 0
	if s[i] == '+' || s[i] == '-' {
		i++
	}
	if i >= len(s) {
		return false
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
		return false
	}
	digits := 0
	prevUnderscore := false
	for ; i < len(s); i++ {
		c := s[i]
		if c == '_' {
			if prevUnderscore || (digits == 0 && !allowLeadingUnderscore) {
				return false
			}
			prevUnderscore = true
			continue
		}
		var ok bool
		switch base {
		case 2:
			ok = c == '0' || c == '1'
		case 8:
			ok = c >= '0' && c <= '7'
		case 10:
			ok = c >= '0' && c <= '9'
		case 16:
			ok = isASCIIHexDigit(c)
		}
		if !ok {
			return false
		}
		prevUnderscore = false
		digits++
	}
	return digits > 0 && !prevUnderscore
}

// pgHasNumericSyntax reports whether s is syntactically a decimal numeric
// literal (ignoring PostgreSQL's exponent/precision range limits).
func pgHasNumericSyntax(s string) bool {
	if s == "" {
		return false
	}
	i := 0
	if s[i] == '+' || s[i] == '-' {
		i++
	}
	intDigits := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		intDigits++
		i++
	}
	fracDigits := 0
	if i < len(s) && s[i] == '.' {
		i++
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			fracDigits++
			i++
		}
	}
	if intDigits == 0 && fracDigits == 0 {
		return false
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			i++
		}
		expStart := i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i == expStart {
			return false
		}
	}
	return i == len(s)
}

func pgInputTypeDisplay(base string) string {
	switch base {
	case "INT2", "SMALLINT":
		return "smallint"
	case "INT4", "INT", "INTEGER":
		return "integer"
	case "INT8", "BIGINT", "INT64":
		return "bigint"
	case "FLOAT4", "REAL":
		return "real"
	case "FLOAT8", "FLOAT", "FLOAT64", "DOUBLE", "DOUBLE PRECISION":
		return "double precision"
	case "BOOL", "BOOLEAN":
		return "boolean"
	case "DECIMAL":
		return "numeric"
	case "VARCHAR", "CHARACTER VARYING":
		return "character varying"
	case "CHAR", "CHARACTER":
		return "character"
	case "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE":
		return "timestamp with time zone"
	case "TIMESTAMP WITHOUT TIME ZONE":
		return "timestamp"
	default:
		return strings.ToLower(base)
	}
}
