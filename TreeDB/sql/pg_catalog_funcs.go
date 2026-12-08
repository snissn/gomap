package sql

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/snissn/gomap/TreeDB/query"
)

type sessionParamLookupCtxKey struct{}

// WithSessionParamLookup attaches a connection-scoped GUC/setting lookup
// callback (e.g. from pgwire's active session state) to ctx so SQL
// current_setting() reflects live SET changes.
func WithSessionParamLookup(ctx context.Context, fn func(string) (string, bool)) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return ctx
	}
	return context.WithValue(ctx, sessionParamLookupCtxKey{}, fn)
}

// SessionParamLookupFromContext returns the connection-scoped GUC lookup
// callback attached via WithSessionParamLookup, or nil if unset.
func SessionParamLookupFromContext(ctx context.Context) func(string) (string, bool) {
	if ctx == nil {
		return nil
	}
	fn, _ := ctx.Value(sessionParamLookupCtxKey{}).(func(string) (string, bool))
	return fn
}

// lowerPGCatalogFunc lowers PostgreSQL catalog and introspection scalar
// functions to query.CallCustom expressions. It returns (nil, false, nil) if
// name is not handled here.
func lowerPGCatalogFunc(name string, args []*query.Expr, sessionLookup func(string) (string, bool)) (*query.Expr, bool, error) {
	upper := strings.ToUpper(strings.TrimSpace(name))
	switch upper {
	case "PG_TABLE_IS_VISIBLE":
		if len(args) != 1 {
			return nil, true, fmt.Errorf("%w: PG_TABLE_IS_VISIBLE requires 1 argument", ErrSyntax)
		}
		return query.CallCustom(upper, evalPGTableIsVisible, args...), true, nil

	case "CURRENT_SCHEMAS":
		if len(args) != 1 {
			return nil, true, fmt.Errorf("%w: CURRENT_SCHEMAS requires 1 argument", ErrSyntax)
		}
		return query.CallCustom(upper, evalCurrentSchemas, args...), true, nil

	case "FORMAT_TYPE":
		if len(args) != 2 {
			return nil, true, fmt.Errorf("%w: FORMAT_TYPE requires 2 arguments", ErrSyntax)
		}
		return query.CallCustom(upper, evalFormatType, args...), true, nil

	case "PG_GET_EXPR":
		if len(args) < 2 || len(args) > 3 {
			return nil, true, fmt.Errorf("%w: PG_GET_EXPR requires 2 or 3 arguments", ErrSyntax)
		}
		return query.CallCustom(upper, evalPGGetExpr, args...), true, nil

	case "PG_ENCODING_TO_CHAR":
		if len(args) != 1 {
			return nil, true, fmt.Errorf("%w: PG_ENCODING_TO_CHAR requires 1 argument", ErrSyntax)
		}
		return query.CallCustom(upper, evalPGEncodingToChar, args...), true, nil

	case "TO_REGTYPE":
		if len(args) != 1 {
			return nil, true, fmt.Errorf("%w: TO_REGTYPE requires 1 argument", ErrSyntax)
		}
		return query.CallCustom(upper, evalToRegType, args...), true, nil

	case "CURRENT_SETTING":
		if len(args) < 1 || len(args) > 2 {
			return nil, true, fmt.Errorf("%w: CURRENT_SETTING requires 1 or 2 arguments", ErrSyntax)
		}
		fn := evalCurrentSetting
		if sessionLookup != nil {
			fn = func(evalArgs []query.Value) (query.Value, error) {
				return evalCurrentSettingWithLookup(evalArgs, sessionLookup)
			}
		}
		return query.CallCustom(upper, fn, args...), true, nil

	default:
		return lowerPGSeqFunc(upper, args, sessionLookup)
	}
}

func pgCatalogArgAsInt64(v query.Value, typeName string) (int64, error) {
	switch v.Kind {
	case query.KindInt64:
		return v.I64, nil
	case query.KindUint64:
		if v.U64 > math.MaxInt64 {
			return 0, fmt.Errorf("value %d out of range for type %s", v.U64, typeName)
		}
		return int64(v.U64), nil
	case query.KindString:
		s := strings.TrimSpace(v.AsString())
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid input syntax for type %s: %q", typeName, v.AsString())
		}
		return n, nil
	default:
		return 0, fmt.Errorf("invalid input syntax for type %s: got %s", typeName, v.Kind)
	}
}

func pgCatalogArgAsBool(v query.Value) (bool, error) {
	switch v.Kind {
	case query.KindBool:
		return v.Bool, nil
	case query.KindString:
		switch strings.ToLower(strings.TrimSpace(v.AsString())) {
		case "t", "true", "y", "yes", "on", "1":
			return true, nil
		case "f", "false", "n", "no", "off", "0":
			return false, nil
		default:
			return false, fmt.Errorf("invalid input syntax for type boolean: %q", v.AsString())
		}
	default:
		return false, fmt.Errorf("invalid input syntax for type boolean: got %s", v.Kind)
	}
}

func evalPGTableIsVisible(args []query.Value) (query.Value, error) {
	if len(args) != 1 {
		return query.Value{}, fmt.Errorf("%w: PG_TABLE_IS_VISIBLE requires 1 argument", ErrSyntax)
	}
	if args[0].IsNullOrMissing() {
		return query.NullValue(), nil
	}
	if _, err := pgCatalogArgAsInt64(args[0], "oid"); err != nil {
		return query.Value{}, err
	}
	return query.BoolValue(true), nil
}

func evalCurrentSchemas(args []query.Value) (query.Value, error) {
	if len(args) != 1 {
		return query.Value{}, fmt.Errorf("%w: CURRENT_SCHEMAS requires 1 argument", ErrSyntax)
	}
	if args[0].IsNullOrMissing() {
		return query.NullValue(), nil
	}
	includeImplicit, err := pgCatalogArgAsBool(args[0])
	if err != nil {
		return query.Value{}, err
	}
	if includeImplicit {
		return query.ArrayValue([]query.Value{
			query.StringValue("pg_catalog"),
			query.StringValue("public"),
		}), nil
	}
	return query.ArrayValue([]query.Value{
		query.StringValue("public"),
	}), nil
}

func evalFormatType(args []query.Value) (query.Value, error) {
	if len(args) != 2 {
		return query.Value{}, fmt.Errorf("%w: FORMAT_TYPE requires 2 arguments", ErrSyntax)
	}
	if args[0].IsNullOrMissing() {
		return query.NullValue(), nil
	}
	typeOID, err := pgCatalogArgAsInt64(args[0], "oid")
	if err != nil {
		return query.Value{}, err
	}
	typemod := int64(-1)
	if !args[1].IsNullOrMissing() {
		typemod, err = pgCatalogArgAsInt64(args[1], "integer")
		if err != nil {
			return query.Value{}, err
		}
	}
	return query.StringValue(formatPGType(typeOID, typemod)), nil
}

// formatPGType formats a PostgreSQL builtin type OID and typemod following
// PostgreSQL's format_type(type_oid, typemod) conventions.
func formatPGType(typeOID, typemod int64) string {
	var base string
	var isArray bool
	switch typeOID {
	case 0:
		return "-"
	case 16:
		base = "boolean"
	case 17:
		base = "bytea"
	case 18:
		base = `"char"`
	case 19:
		base = "name"
	case 20:
		base = "bigint"
	case 21:
		base = "smallint"
	case 23:
		base = "integer"
	case 25:
		base = "text"
	case 26:
		base = "oid"
	case 114:
		base = "json"
	case 142:
		base = "xml"
	case 199:
		base, isArray = "json", true
	case 700:
		base = "real"
	case 701:
		base = "double precision"
	case 1000:
		base, isArray = "boolean", true
	case 1001:
		base, isArray = "bytea", true
	case 1005:
		base, isArray = "smallint", true
	case 1007:
		base, isArray = "integer", true
	case 1009:
		base, isArray = "text", true
	case 1014:
		base, isArray = formatPGCharType("character", typemod), true
	case 1015:
		base, isArray = formatPGCharType("character varying", typemod), true
	case 1016:
		base, isArray = "bigint", true
	case 1021:
		base, isArray = "real", true
	case 1022:
		base, isArray = "double precision", true
	case 1028:
		base, isArray = "oid", true
	case 1042:
		base = formatPGCharType("character", typemod)
	case 1043:
		base = formatPGCharType("character varying", typemod)
	case 1082:
		base = "date"
	case 1083:
		base = "time without time zone"
	case 1114:
		base = "timestamp without time zone"
	case 1115:
		base, isArray = "timestamp without time zone", true
	case 1182:
		base, isArray = "date", true
	case 1184:
		base = "timestamp with time zone"
	case 1185:
		base, isArray = "timestamp with time zone", true
	case 1186:
		base = "interval"
	case 1231:
		base, isArray = formatPGNumericType(typemod), true
	case 1266:
		base = "time with time zone"
	case 1700:
		base = formatPGNumericType(typemod)
	case 2278:
		base = "void"
	case 2950:
		base = "uuid"
	case 2951:
		base, isArray = "uuid", true
	case 3802:
		base = "jsonb"
	case 3807:
		base, isArray = "jsonb", true
	default:
		return "???"
	}
	if isArray {
		return base + "[]"
	}
	return base
}

func formatPGCharType(base string, typemod int64) string {
	if typemod > 4 {
		return fmt.Sprintf("%s(%d)", base, typemod-4)
	}
	return base
}

func formatPGNumericType(typemod int64) string {
	if typemod >= 4 {
		adj := typemod - 4
		prec := (adj >> 16) & 0xffff
		scale := int16(adj & 0xffff)
		if prec > 0 {
			return fmt.Sprintf("numeric(%d,%d)", prec, scale)
		}
	}
	return "numeric"
}

func evalPGGetExpr(args []query.Value) (query.Value, error) {
	if len(args) < 2 || len(args) > 3 {
		return query.Value{}, fmt.Errorf("%w: PG_GET_EXPR requires 2 or 3 arguments", ErrSyntax)
	}
	// Safe compatibility stub for pg_attrdef.adbin / pg_index.indexprs used by
	// psql \d and ORM schema reflection (SQLAlchemy/Prisma/GORM).
	return query.NullValue(), nil
}

func evalPGEncodingToChar(args []query.Value) (query.Value, error) {
	if len(args) != 1 {
		return query.Value{}, fmt.Errorf("%w: PG_ENCODING_TO_CHAR requires 1 argument", ErrSyntax)
	}
	if args[0].IsNullOrMissing() {
		return query.NullValue(), nil
	}
	if _, err := pgCatalogArgAsInt64(args[0], "integer"); err != nil {
		return query.Value{}, err
	}
	return query.StringValue("UTF8"), nil
}

var pgDefaultSettings = map[string]string{
	"server_version":                "17.0",
	"server_version_num":            "170000",
	"server_encoding":               "UTF8",
	"client_encoding":               "UTF8",
	"standard_conforming_strings":   "on",
	"timezone":                      "UTC",
	"search_path":                   `"$user", public`,
	"transaction_isolation":         "repeatable read",
	"default_transaction_isolation": "repeatable read",
	"transaction_read_only":         "off",
	"default_transaction_read_only": "off",
	"datestyle":                     "ISO, MDY",
	"integer_datetimes":             "on",
	"is_superuser":                  "on",
	"intervalstyle":                 "postgres",
	"max_identifier_length":         "63",
	"application_name":              "",
	"bytea_output":                  "hex",
	"lc_ctype":                      "C.UTF-8",
	"lc_collate":                    "C.UTF-8",
}

func evalCurrentSetting(args []query.Value) (query.Value, error) {
	return evalCurrentSettingWithLookup(args, nil)
}

func evalCurrentSettingWithLookup(args []query.Value, sessionLookup func(string) (string, bool)) (query.Value, error) {
	if len(args) < 1 || len(args) > 2 {
		return query.Value{}, fmt.Errorf("%w: CURRENT_SETTING requires 1 or 2 arguments", ErrSyntax)
	}
	if args[0].IsNullOrMissing() {
		return query.NullValue(), nil
	}
	if args[0].Kind != query.KindString {
		return query.Value{}, fmt.Errorf("invalid configuration parameter name type: %s", args[0].Kind)
	}
	missingOK := false
	if len(args) == 2 {
		if args[1].IsNullOrMissing() {
			return query.NullValue(), nil
		}
		var err error
		missingOK, err = pgCatalogArgAsBool(args[1])
		if err != nil {
			return query.Value{}, err
		}
	}
	rawName := args[0].AsString()
	key := strings.ToLower(strings.TrimSpace(rawName))
	if sessionLookup != nil {
		if val, ok := sessionLookup(key); ok {
			return query.StringValue(val), nil
		}
	}
	if val, ok := pgDefaultSettings[key]; ok {
		return query.StringValue(val), nil
	}
	if missingOK {
		return query.NullValue(), nil
	}
	return query.Value{}, fmt.Errorf("unrecognized configuration parameter %q", rawName)
}

func evalToRegType(args []query.Value) (query.Value, error) {
	if len(args) != 1 {
		return query.Value{}, fmt.Errorf("%w: TO_REGTYPE requires 1 argument", ErrSyntax)
	}
	if args[0].IsNullOrMissing() {
		return query.NullValue(), nil
	}
	raw := strings.ToLower(strings.TrimSpace(args[0].AsString()))
	raw = strings.TrimPrefix(raw, "pg_catalog.")
	raw = strings.TrimPrefix(raw, "public.")
	raw = strings.Trim(raw, `"`)
	switch raw {
	case "bool", "boolean":
		return query.Int64Value(16), nil
	case "bytea":
		return query.Int64Value(17), nil
	case "name":
		return query.Int64Value(19), nil
	case "int8", "bigint":
		return query.Int64Value(20), nil
	case "int2", "smallint":
		return query.Int64Value(21), nil
	case "int4", "int", "integer":
		return query.Int64Value(23), nil
	case "text":
		return query.Int64Value(25), nil
	case "oid":
		return query.Int64Value(26), nil
	case "json":
		return query.Int64Value(114), nil
	case "float4", "real":
		return query.Int64Value(700), nil
	case "float8", "double precision":
		return query.Int64Value(701), nil
	case "bpchar", "char", "character":
		return query.Int64Value(1042), nil
	case "varchar", "character varying":
		return query.Int64Value(1043), nil
	case "date":
		return query.Int64Value(1082), nil
	case "timestamp", "timestamp without time zone":
		return query.Int64Value(1114), nil
	case "timestamptz", "timestamp with time zone":
		return query.Int64Value(1184), nil
	case "numeric", "decimal":
		return query.Int64Value(1700), nil
	case "regtype":
		return query.Int64Value(2206), nil
	case "uuid":
		return query.Int64Value(2950), nil
	case "jsonb":
		return query.Int64Value(3802), nil
	default:
		// PostgreSQL to_regtype() returns NULL (not an error) for unknown/uninstalled types (e.g. hstore).
		return query.NullValue(), nil
	}
}

func isQuantifiedArrayFunc(e Expr) (string, Expr, bool) {
	fn, ok := e.(*FuncExpr)
	if !ok || fn.Star || fn.Distinct || len(fn.Args) != 1 {
		return "", nil, false
	}
	upper := strings.ToUpper(strings.TrimSpace(fn.Name))
	if upper != "ANY" && upper != "SOME" && upper != "ALL" {
		return "", nil, false
	}
	return upper, fn.Args[0], true
}

func lowerQuantifiedArrayCompare(op query.BinaryOp, quant string, lhs, arrExpr *query.Expr) (*query.Expr, error) {
	switch op {
	case query.OpEq, query.OpNeq, query.OpLt, query.OpLte, query.OpGt, query.OpGte:
	default:
		return nil, fmt.Errorf("%w: unsupported operator with %s(array)", ErrUnsupportedSQL, quant)
	}
	isAll := quant == "ALL"
	fn := func(args []query.Value) (query.Value, error) {
		if len(args) != 2 {
			return query.NullValue(), nil
		}
		lv, rv := args[0], args[1]
		if rv.IsNullOrMissing() {
			return query.NullValue(), nil
		}
		if rv.Kind != query.KindArray {
			return query.Value{}, fmt.Errorf("%w: %s() right-hand side must be an array", ErrUnsupportedSQL, quant)
		}
		if len(rv.Elems) == 0 {
			return query.BoolValue(isAll), nil
		}
		if lv.IsNullOrMissing() {
			return query.NullValue(), nil
		}
		hasNull := false
		for _, elem := range rv.Elems {
			if elem.IsNullOrMissing() {
				hasNull = true
				continue
			}
			cmp, ok := query.CompareValues(lv, elem, query.NullSemanticsSQL)
			if !ok {
				hasNull = true
				continue
			}
			var match bool
			switch op {
			case query.OpEq:
				match = cmp == 0
			case query.OpNeq:
				match = cmp != 0
			case query.OpLt:
				match = cmp < 0
			case query.OpLte:
				match = cmp <= 0
			case query.OpGt:
				match = cmp > 0
			case query.OpGte:
				match = cmp >= 0
			}
			if isAll {
				if !match {
					return query.BoolValue(false), nil
				}
			} else {
				if match {
					return query.BoolValue(true), nil
				}
			}
		}
		if hasNull {
			return query.NullValue(), nil
		}
		return query.BoolValue(isAll), nil
	}
	return query.CallCustom("QUANT_"+quant, fn, lhs, arrExpr), nil
}
