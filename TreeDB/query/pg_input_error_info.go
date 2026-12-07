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
		if pgIsPlainDecimalInt(trimmed) {
			return false, fmt.Sprintf("value %q is out of range for type %s", s, shown), "", "22003", nil
		}
		return syntax("22P02")
	case "FLOAT4", "REAL", "FLOAT8", "FLOAT", "FLOAT64", "DOUBLE", "DOUBLE PRECISION":
		bits := 64
		if base == "FLOAT4" || base == "REAL" {
			bits = 32
		}
		if _, perr := strconv.ParseFloat(trimmed, bits); errors.Is(perr, strconv.ErrRange) {
			return false, fmt.Sprintf("%q is out of range for type %s", s, shown), "", "22003", nil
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
	default:
		return syntax("22P02")
	}
}

func pgIsPlainDecimalInt(s string) bool {
	if s != "" && (s[0] == '+' || s[0] == '-') {
		s = s[1:]
	}
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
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
