package sql

import (
	"fmt"
	"math"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

const pkLowerHexDigits = "0123456789abcdef"

// encodeOrderedUint64Hex formats u as a fixed-width 16-byte lowercase ASCII
// hex string. Fixed-width big-endian hex preserves uint64 numeric order under
// lexicographic bytes.Compare while remaining valid UTF-8 text.
func encodeOrderedUint64Hex(u uint64) []byte {
	var buf [16]byte
	for i := 15; i >= 0; i-- {
		buf[i] = pkLowerHexDigits[u&0xf]
		u >>= 4
	}
	return buf[:]
}

func encodeInt64PKID(v int64) []byte {
	return encodeOrderedUint64Hex(uint64(v) ^ (uint64(1) << 63))
}

func encodeUint64PKID(v uint64) []byte {
	return encodeOrderedUint64Hex(v)
}

func encodeFloat64PKID(f float64) []byte {
	if f == 0 {
		f = 0 // canonicalize -0.0 to +0.0 so SQL-equal zeroes map to one ID
	}
	bits := math.Float64bits(f)
	if bits&(uint64(1)<<63) != 0 {
		bits = ^bits
	} else {
		bits ^= uint64(1) << 63
	}
	return encodeOrderedUint64Hex(bits)
}

// EncodeRowPrimaryKeyID encodes a non-null RowSchema primary key (or declared
// _id) value into canonical, UTF-8-safe, byte-order-preserving _id bytes.
//
// Numeric types (INT/BIGINT, UINT64, FLOAT64) use fixed-width 16-byte
// lowercase ASCII hex with order-preserving bit transforms so primary B+Tree
// range scans (WHERE pk >= $1 AND pk < $2 ORDER BY pk [ASC|DESC]) preserve
// exact SQL numeric ordering without a redundant secondary index.
func EncodeRowPrimaryKeyID(col collections.RowColumnDef, v collections.RowValue) ([]byte, error) {
	label := "ID column"
	if col.PrimaryKey {
		label = "PRIMARY KEY column"
	}
	if v.IsNull {
		return nil, fmt.Errorf("treedb/sql: %s %q cannot be NULL", label, col.Name)
	}
	switch col.Type {
	case collections.RowColInt64:
		return encodeInt64PKID(v.Int64), nil
	case collections.RowColUint64:
		return encodeUint64PKID(v.Uint64), nil
	case collections.RowColString:
		if len(v.String) == 0 {
			return nil, fmt.Errorf("treedb/sql: %s %q cannot be empty", label, col.Name)
		}
		return []byte(v.String), nil
	case collections.RowColBytes:
		if len(v.Bytes) == 0 {
			return nil, fmt.Errorf("treedb/sql: %s %q cannot be empty", label, col.Name)
		}
		return append([]byte(nil), v.Bytes...), nil
	case collections.RowColFloat64:
		if math.IsNaN(v.Float64) || math.IsInf(v.Float64, 0) {
			return nil, fmt.Errorf("treedb/sql: %s %q cannot be NaN or Inf", label, col.Name)
		}
		return encodeFloat64PKID(v.Float64), nil
	case collections.RowColBool:
		if v.Bool {
			return []byte("true"), nil
		}
		return []byte("false"), nil
	default:
		return nil, fmt.Errorf("treedb/sql: %s %q of type %s cannot be converted to row ID", label, col.Name, col.Type)
	}
}

func rowSchemaPrimaryKeyColumn(schema *collections.RowSchema) (collections.RowColumnDef, bool) {
	if schema == nil {
		return collections.RowColumnDef{}, false
	}
	for _, col := range schema.Columns {
		if col.PrimaryKey && col.Name != "" && col.Name != "_id" {
			return col, true
		}
	}
	return collections.RowColumnDef{}, false
}

// encodePKQueryValueForSeek converts a literal/bound query.Value into the exact
// canonical _id byte representation for pkCol when the value has an exact
// order-preserving representation in pkCol's domain. When it returns ok=false
// (e.g., NULL, NaN, Inf, non-integer float for an INT64 PK, negative int for
// UINT64 PK, or cross-type mismatch), callers must leave the predicate
// unrewritten so standard SQL evaluation handles it identically.
func encodePKQueryValueForSeek(col collections.RowColumnDef, v query.Value) ([]byte, bool) {
	if v.IsNullOrMissing() {
		return nil, false
	}
	switch col.Type {
	case collections.RowColInt64:
		switch v.Kind {
		case query.KindInt64:
			return encodeInt64PKID(v.I64), true
		case query.KindUint64:
			if v.U64 <= math.MaxInt64 {
				return encodeInt64PKID(int64(v.U64)), true
			}
		}
		return nil, false
	case collections.RowColUint64:
		switch v.Kind {
		case query.KindUint64:
			return encodeUint64PKID(v.U64), true
		case query.KindInt64:
			if v.I64 >= 0 {
				return encodeUint64PKID(uint64(v.I64)), true
			}
		}
		return nil, false
	case collections.RowColFloat64:
		switch v.Kind {
		case query.KindFloat64:
			if math.IsNaN(v.F64) || math.IsInf(v.F64, 0) {
				return nil, false
			}
			return encodeFloat64PKID(v.F64), true
		case query.KindInt64:
			f := float64(v.I64)
			if int64(f) == v.I64 {
				return encodeFloat64PKID(f), true
			}
		case query.KindUint64:
			f := float64(v.U64)
			if uint64(f) == v.U64 {
				return encodeFloat64PKID(f), true
			}
		}
		return nil, false
	case collections.RowColString:
		if v.Kind == query.KindString {
			return append([]byte(nil), v.Bytes...), true
		}
		return nil, false
	case collections.RowColBytes:
		if v.Kind == query.KindBytes {
			return append([]byte(nil), v.Bytes...), true
		}
		return nil, false
	case collections.RowColBool:
		if v.Kind == query.KindBool {
			if v.Bool {
				return []byte("true"), true
			}
			return []byte("false"), true
		}
		return nil, false
	default:
		return nil, false
	}
}

func resolveQueryLitOrParam(e *query.Expr, params []query.Value) (query.Value, bool) {
	if e == nil {
		return query.Value{}, false
	}
	switch e.Kind {
	case query.ExprLiteral:
		return e.Lit, true
	case query.ExprParamRef:
		if e.ParamIndex >= 0 && e.ParamIndex < len(params) {
			return params[e.ParamIndex], true
		}
	}
	return query.Value{}, false
}

func isPKRangeOp(op query.BinaryOp) bool {
	switch op {
	case query.OpEq, query.OpLt, query.OpLte, query.OpGt, query.OpGte:
		return true
	default:
		return false
	}
}

func flipQueryCmpOp(op query.BinaryOp) query.BinaryOp {
	switch op {
	case query.OpLt:
		return query.OpGt
	case query.OpLte:
		return query.OpGte
	case query.OpGt:
		return query.OpLt
	case query.OpGte:
		return query.OpLte
	default:
		return op
	}
}

func matchPKConjunct(e *query.Expr, pkCol collections.RowColumnDef, params []query.Value) (query.BinaryOp, []byte, bool) {
	if e == nil {
		return 0, nil, false
	}
	if e.Kind == query.ExprBinary && isPKRangeOp(e.BinOp) {
		if e.Left != nil && e.Left.Kind == query.ExprFieldRef && e.Left.Path == pkCol.Name {
			if v, ok := resolveQueryLitOrParam(e.Right, params); ok {
				if enc, ok := encodePKQueryValueForSeek(pkCol, v); ok {
					return e.BinOp, enc, true
				}
			}
		} else if e.Right != nil && e.Right.Kind == query.ExprFieldRef && e.Right.Path == pkCol.Name {
			if v, ok := resolveQueryLitOrParam(e.Left, params); ok {
				if enc, ok := encodePKQueryValueForSeek(pkCol, v); ok {
					return flipQueryCmpOp(e.BinOp), enc, true
				}
			}
		}
		return 0, nil, false
	}
	// Single-element IN (v) on the PK column is equivalent to pk = v.
	if e.Kind == query.ExprInList && !e.Negated && e.Child != nil && e.Child.Kind == query.ExprFieldRef && e.Child.Path == pkCol.Name && len(e.List) == 1 {
		if enc, ok := encodePKQueryValueForSeek(pkCol, e.List[0]); ok {
			return query.OpEq, enc, true
		}
	}
	return 0, nil, false
}

// collectLeadingIndexFields returns the set of leading field names for all
// non-PK secondary indexes on the collection.
func collectLeadingIndexFields(meta collections.CollectionMeta, pkName string) map[string]struct{} {
	if len(meta.Indexes) == 0 {
		return nil
	}
	var out map[string]struct{}
	for _, idx := range meta.Indexes {
		var lead string
		if len(idx.Components) > 0 {
			lead = idx.Components[0].Field
		} else {
			lead = idx.Field
		}
		if lead == "" || lead == pkName || lead == "_id" {
			continue
		}
		if out == nil {
			out = make(map[string]struct{}, len(meta.Indexes))
		}
		out[lead] = struct{}{}
	}
	return out
}

func exprHasIndexedNonPKConjunct(e *query.Expr, leadingFields map[string]struct{}, params []query.Value) bool {
	if e == nil || len(leadingFields) == 0 {
		return false
	}
	if e.Kind == query.ExprBinary && e.BinOp == query.OpAnd {
		return exprHasIndexedNonPKConjunct(e.Left, leadingFields, params) ||
			exprHasIndexedNonPKConjunct(e.Right, leadingFields, params)
	}
	if e.Kind == query.ExprBinary && isPKRangeOp(e.BinOp) {
		if e.Left != nil && e.Left.Kind == query.ExprFieldRef {
			if _, ok := leadingFields[e.Left.Path]; ok {
				if _, litOK := resolveQueryLitOrParam(e.Right, params); litOK {
					return true
				}
			}
		}
		if e.Right != nil && e.Right.Kind == query.ExprFieldRef {
			if _, ok := leadingFields[e.Right.Path]; ok {
				if _, litOK := resolveQueryLitOrParam(e.Left, params); litOK {
					return true
				}
			}
		}
	}
	if e.Kind == query.ExprInList && !e.Negated && e.Child != nil && e.Child.Kind == query.ExprFieldRef && len(e.List) > 0 {
		if _, ok := leadingFields[e.Child.Path]; ok {
			return true
		}
	}
	return false
}

// rewritePlanPrimaryKeyPredicates pushes top-level WHERE predicates on a
// declared RowSchema PRIMARY KEY column directly onto _id so TreeDB/query
// selects RoutePrimaryKeyRange (clustered B+Tree seek/range scan) instead of
// falling back to a full-table scan.
//
// Policy:
//   - Point equality (pk = $1 or 1-element pk IN ($1)): always pushed, since a
//     primary-key point lookup reads at most 1 primary document.
//   - Range predicates (pk >= $1 AND pk < $2, pk BETWEEN $1 AND $2, etc.):
//     pushed when no other top-level conjunct constrains the leading field of
//     a secondary index (preserving compound/covering secondary index routes
//     such as WHERE bucket = $1 AND id >= $2 AND id < $3).
//   - ORDER BY pk [ASC|DESC]: when pushdown activates on a non-grouped query
//     with a single ORDER BY key matching pk, rewrites the ORDER BY key to _id
//     so RoutePrimaryKeyRange satisfies ordering directly with zero sort.
func rewritePlanPrimaryKeyPredicates(plan *query.QueryPlan, meta collections.CollectionMeta, params []query.Value) {
	if plan == nil || plan.Filter == nil {
		return
	}
	if plan.Unnest != nil || plan.TextSearch != nil || plan.VectorSearch != nil || plan.HybridSearch != nil {
		return
	}
	pkCol, ok := rowSchemaPrimaryKeyColumn(meta.Options.RowSchema)
	if !ok {
		return
	}

	var hasPKEq, hasPKRange bool
	var inspect func(e *query.Expr)
	inspect = func(e *query.Expr) {
		if e == nil {
			return
		}
		if e.Kind == query.ExprBinary && e.BinOp == query.OpAnd {
			inspect(e.Left)
			inspect(e.Right)
			return
		}
		if op, _, matched := matchPKConjunct(e, pkCol, params); matched {
			if op == query.OpEq {
				hasPKEq = true
			} else {
				hasPKRange = true
			}
		}
	}
	inspect(plan.Filter)

	if !hasPKEq && !hasPKRange {
		return
	}
	if !hasPKEq {
		leadingFields := collectLeadingIndexFields(meta, pkCol.Name)
		if exprHasIndexedNonPKConjunct(plan.Filter, leadingFields, params) {
			return
		}
	}

	var rewrite func(e *query.Expr) *query.Expr
	rewrite = func(e *query.Expr) *query.Expr {
		if e == nil {
			return nil
		}
		if e.Kind == query.ExprBinary && e.BinOp == query.OpAnd {
			left := rewrite(e.Left)
			right := rewrite(e.Right)
			if left == e.Left && right == e.Right {
				return e
			}
			return query.And(left, right)
		}
		if op, enc, matched := matchPKConjunct(e, pkCol, params); matched {
			return &query.Expr{
				Kind:  query.ExprBinary,
				BinOp: op,
				Left:  query.Field("_id"),
				Right: query.Lit(query.StringValue(string(enc))),
			}
		}
		return e
	}
	plan.Filter = rewrite(plan.Filter)

	if plan.GroupBy == nil && len(plan.OrderBy) == 1 {
		ob := plan.OrderBy[0]
		isPKOrder := ob.Field == pkCol.Name ||
			(ob.Expr != nil && ob.Expr.Kind == query.ExprFieldRef && ob.Expr.Path == pkCol.Name)
		if isPKOrder {
			plan.OrderBy[0].Field = "_id"
			plan.OrderBy[0].Expr = query.Field("_id")
		}
	}
}

func identMatchesColumn(id *IdentExpr, colName, tableName, tableAlias string) bool {
	if id == nil || colName == "" {
		return false
	}
	p := id.Path()
	if p == colName {
		return true
	}
	if tableAlias != "" && strings.HasPrefix(p, tableAlias+".") && p[len(tableAlias)+1:] == colName {
		return true
	}
	if tableName != "" && strings.HasPrefix(p, tableName+".") && p[len(tableName)+1:] == colName {
		return true
	}
	return false
}
