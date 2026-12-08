package sql

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type uniqueIndexTarget struct {
	name          string
	fields        []string
	partialFilter *collections.IndexPartialFilter
}

type onConflictTarget struct {
	matchPK          bool
	uniqueIndexNames []string
}

func indexDefinitionFields(idx collections.IndexDefinition) []string {
	if len(idx.Components) > 0 {
		out := make([]string, 0, len(idx.Components))
		for _, c := range idx.Components {
			if c.Field != "" {
				out = append(out, c.Field)
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	if idx.Field != "" {
		return []string{idx.Field}
	}
	return nil
}

func sameColumnSetFold(a, b []string) bool {
	if len(a) != len(b) || len(a) == 0 {
		return false
	}
	seen := make(map[string]int, len(a))
	for _, s := range a {
		seen[strings.ToLower(s)]++
	}
	for _, s := range b {
		k := strings.ToLower(s)
		if seen[k] == 0 {
			return false
		}
		seen[k]--
	}
	return true
}

func validateOnConflictTarget(meta collections.CollectionMeta, table string, oc *OnConflictClause, params []ParamValue) (onConflictTarget, error) {
	if oc == nil {
		return onConflictTarget{}, nil
	}
	var allUnique []uniqueIndexTarget
	for _, idx := range meta.Indexes {
		if !idx.Unique || idx.Name == "" {
			continue
		}
		if fields := indexDefinitionFields(idx); len(fields) > 0 {
			allUnique = append(allUnique, uniqueIndexTarget{
				name:          idx.Name,
				fields:        fields,
				partialFilter: idx.PartialFilter,
			})
		}
	}
	if oc.ConstraintName != "" {
		if strings.EqualFold(oc.ConstraintName, table+"_pkey") ||
			(meta.Name != "" && strings.EqualFold(oc.ConstraintName, meta.Name+"_pkey")) {
			return onConflictTarget{matchPK: true}, nil
		}
		for _, ui := range allUnique {
			if ui.name == oc.ConstraintName {
				return onConflictTarget{uniqueIndexNames: []string{ui.name}}, nil
			}
		}
		for _, ui := range allUnique {
			if strings.EqualFold(ui.name, oc.ConstraintName) {
				return onConflictTarget{uniqueIndexNames: []string{ui.name}}, nil
			}
		}
		return onConflictTarget{}, fmt.Errorf("%w: constraint %q", ErrInvalidOnConflictTarget, oc.ConstraintName)
	}
	if len(oc.TargetColumns) == 0 {
		// ON CONFLICT DO NOTHING without target catches PK/_id and all unique indexes.
		names := make([]string, len(allUnique))
		for i, ui := range allUnique {
			names[i] = ui.name
		}
		return onConflictTarget{
			matchPK:          true,
			uniqueIndexNames: names,
		}, nil
	}
	if len(oc.TargetColumns) == 1 {
		col := oc.TargetColumns[0]
		if strings.EqualFold(col, "_id") {
			return onConflictTarget{matchPK: true}, nil
		}
		if meta.Options.RowSchema != nil {
			for _, c := range meta.Options.RowSchema.Columns {
				if c.PrimaryKey && strings.EqualFold(c.Name, col) {
					return onConflictTarget{matchPK: true}, nil
				}
			}
		}
	}
	var wantFilter *collections.IndexPartialFilter
	if oc.TargetWhere != nil {
		if pf, err := compileSQLPartialIndexFilter(oc.TargetWhere, table, meta.Options.RowSchema, params); err == nil {
			wantFilter = pf
		}
	}
	var matchedNames []string
	for _, ui := range allUnique {
		if !sameColumnSetFold(oc.TargetColumns, ui.fields) {
			continue
		}
		if ui.partialFilter == nil {
			// A non-partial unique index satisfies any (or no) ON CONFLICT index predicate.
			matchedNames = append(matchedNames, ui.name)
			continue
		}
		if oc.TargetWhere != nil && wantFilter != nil && partialFilterImpliesOrEquals(wantFilter, ui.partialFilter) {
			matchedNames = append(matchedNames, ui.name)
		}
	}
	if len(matchedNames) > 0 {
		return onConflictTarget{uniqueIndexNames: matchedNames}, nil
	}
	return onConflictTarget{}, fmt.Errorf("%w: (%s)", ErrInvalidOnConflictTarget, strings.Join(oc.TargetColumns, ", "))
}

func compileSQLPartialIndexFilter(expr Expr, table string, schema *collections.RowSchema, params []ParamValue) (*collections.IndexPartialFilter, error) {
	if expr == nil {
		return nil, nil
	}
	var conds []collections.IndexPartialCondition
	if err := collectPartialFilterConditions(expr, table, schema, params, &conds); err != nil {
		return nil, err
	}
	return collections.NormalizeIndexPartialFilter(&collections.IndexPartialFilter{Conditions: conds})
}

func collectPartialFilterConditions(expr Expr, table string, schema *collections.RowSchema, params []ParamValue, out *[]collections.IndexPartialCondition) error {
	switch e := expr.(type) {
	case *BinaryExpr:
		if e.Op == query.OpAnd {
			if err := collectPartialFilterConditions(e.Left, table, schema, params, out); err != nil {
				return err
			}
			return collectPartialFilterConditions(e.Right, table, schema, params, out)
		}
		op, ok := binaryOpToPartialOp(e.Op)
		if !ok {
			return fmt.Errorf("%w: unsupported operator in partial index WHERE predicate", ErrUnsupportedSQL)
		}
		if ident, isIdent := e.Left.(*IdentExpr); isIdent {
			val, isConst := extractPartialFilterConst(e.Right, params)
			if !isConst {
				return fmt.Errorf("%w: partial index WHERE predicate requires constant comparison value", ErrUnsupportedSQL)
			}
			field, ok := extractPartialFilterField(ident, table, schema)
			if !ok {
				return fmt.Errorf("%w: invalid column reference in partial index WHERE predicate", ErrSyntax)
			}
			if op == collections.IndexPartialOpNe {
				*out = append(*out, collections.IndexPartialCondition{
					Field: field,
					Op:    collections.IndexPartialOpIsNull,
					Value: false,
				})
			}
			*out = append(*out, collections.IndexPartialCondition{
				Field: field,
				Op:    op,
				Value: val,
			})
			return nil
		}
		if ident, isIdent := e.Right.(*IdentExpr); isIdent {
			val, isConst := extractPartialFilterConst(e.Left, params)
			if !isConst {
				return fmt.Errorf("%w: partial index WHERE predicate requires constant comparison value", ErrUnsupportedSQL)
			}
			field, ok := extractPartialFilterField(ident, table, schema)
			if !ok {
				return fmt.Errorf("%w: invalid column reference in partial index WHERE predicate", ErrSyntax)
			}
			flipped := flipPartialOp(op)
			if flipped == collections.IndexPartialOpNe {
				*out = append(*out, collections.IndexPartialCondition{
					Field: field,
					Op:    collections.IndexPartialOpIsNull,
					Value: false,
				})
			}
			*out = append(*out, collections.IndexPartialCondition{
				Field: field,
				Op:    flipped,
				Value: val,
			})
			return nil
		}
		return fmt.Errorf("%w: partial index WHERE predicate requires column comparison", ErrUnsupportedSQL)

	case *IdentExpr:
		field, ok := extractPartialFilterField(e, table, schema)
		if !ok {
			return fmt.Errorf("%w: invalid column reference in partial index WHERE predicate", ErrSyntax)
		}
		*out = append(*out, collections.IndexPartialCondition{
			Field: field,
			Op:    collections.IndexPartialOpEq,
			Value: true,
		})
		return nil

	case *UnaryExpr:
		switch e.Op {
		case query.OpNot:
			if ident, ok := e.Child.(*IdentExpr); ok {
				field, ok := extractPartialFilterField(ident, table, schema)
				if !ok {
					return fmt.Errorf("%w: invalid column reference in partial index WHERE predicate", ErrSyntax)
				}
				*out = append(*out, collections.IndexPartialCondition{
					Field: field,
					Op:    collections.IndexPartialOpEq,
					Value: false,
				})
				return nil
			}
			if bin, ok := e.Child.(*BinaryExpr); ok {
				if negOp, ok := negateComparisonOp(bin.Op); ok {
					return collectPartialFilterConditions(&BinaryExpr{
						Op:    negOp,
						Left:  bin.Left,
						Right: bin.Right,
					}, table, schema, params, out)
				}
			}
			return fmt.Errorf("%w: unsupported NOT expression in partial index WHERE predicate", ErrUnsupportedSQL)
		case query.OpIsNotNull:
			ident, ok := e.Child.(*IdentExpr)
			if !ok {
				return fmt.Errorf("%w: IS NOT NULL in partial index WHERE predicate requires column", ErrUnsupportedSQL)
			}
			field, ok := extractPartialFilterField(ident, table, schema)
			if !ok {
				return fmt.Errorf("%w: invalid column reference in partial index WHERE predicate", ErrSyntax)
			}
			*out = append(*out, collections.IndexPartialCondition{
				Field: field,
				Op:    collections.IndexPartialOpIsNull,
				Value: false,
			})
			return nil
		case query.OpIsNull:
			ident, ok := e.Child.(*IdentExpr)
			if !ok {
				return fmt.Errorf("%w: IS NULL in partial index WHERE predicate requires column", ErrUnsupportedSQL)
			}
			field, ok := extractPartialFilterField(ident, table, schema)
			if !ok {
				return fmt.Errorf("%w: invalid column reference in partial index WHERE predicate", ErrSyntax)
			}
			*out = append(*out, collections.IndexPartialCondition{
				Field: field,
				Op:    collections.IndexPartialOpIsNull,
				Value: true,
			})
			return nil
		default:
			return fmt.Errorf("%w: unsupported unary operator in partial index WHERE predicate", ErrUnsupportedSQL)
		}

	case *InExpr:
		if e.Negated || len(e.List) == 0 {
			return fmt.Errorf("%w: unsupported IN expression in partial index WHERE predicate", ErrUnsupportedSQL)
		}
		ident, ok := e.Child.(*IdentExpr)
		if !ok {
			return fmt.Errorf("%w: IN expression in partial index WHERE predicate requires column", ErrUnsupportedSQL)
		}
		field, ok := extractPartialFilterField(ident, table, schema)
		if !ok {
			return fmt.Errorf("%w: invalid column reference in partial index WHERE predicate", ErrSyntax)
		}
		vals := make([]any, 0, len(e.List))
		for _, item := range e.List {
			v, isConst := extractPartialFilterConst(item, params)
			if !isConst {
				return fmt.Errorf("%w: IN list in partial index WHERE predicate requires constant values", ErrUnsupportedSQL)
			}
			vals = append(vals, v)
		}
		*out = append(*out, collections.IndexPartialCondition{
			Field:  field,
			Op:     collections.IndexPartialOpIn,
			Values: vals,
		})
		return nil

	case *BetweenExpr:
		if e.Negated {
			return fmt.Errorf("%w: NOT BETWEEN is unsupported in partial index WHERE predicate", ErrUnsupportedSQL)
		}
		ident, ok := e.Child.(*IdentExpr)
		if !ok {
			return fmt.Errorf("%w: BETWEEN in partial index WHERE predicate requires column", ErrUnsupportedSQL)
		}
		field, ok := extractPartialFilterField(ident, table, schema)
		if !ok {
			return fmt.Errorf("%w: invalid column reference in partial index WHERE predicate", ErrSyntax)
		}
		low, okLow := extractPartialFilterConst(e.Low, params)
		high, okHigh := extractPartialFilterConst(e.High, params)
		if !okLow || !okHigh {
			return fmt.Errorf("%w: BETWEEN bounds in partial index WHERE predicate require constants", ErrUnsupportedSQL)
		}
		*out = append(*out,
			collections.IndexPartialCondition{Field: field, Op: collections.IndexPartialOpGte, Value: low},
			collections.IndexPartialCondition{Field: field, Op: collections.IndexPartialOpLte, Value: high},
		)
		return nil

	default:
		return fmt.Errorf("%w: unsupported expression in partial index WHERE predicate", ErrUnsupportedSQL)
	}
}

func binaryOpToPartialOp(op query.BinaryOp) (collections.IndexPartialOp, bool) {
	switch op {
	case query.OpEq:
		return collections.IndexPartialOpEq, true
	case query.OpNeq:
		return collections.IndexPartialOpNe, true
	case query.OpGt:
		return collections.IndexPartialOpGt, true
	case query.OpGte:
		return collections.IndexPartialOpGte, true
	case query.OpLt:
		return collections.IndexPartialOpLt, true
	case query.OpLte:
		return collections.IndexPartialOpLte, true
	default:
		return "", false
	}
}

func flipPartialOp(op collections.IndexPartialOp) collections.IndexPartialOp {
	switch op {
	case collections.IndexPartialOpGt:
		return collections.IndexPartialOpLt
	case collections.IndexPartialOpGte:
		return collections.IndexPartialOpLte
	case collections.IndexPartialOpLt:
		return collections.IndexPartialOpGt
	case collections.IndexPartialOpLte:
		return collections.IndexPartialOpGte
	default:
		return op
	}
}

func negateComparisonOp(op query.BinaryOp) (query.BinaryOp, bool) {
	switch op {
	case query.OpEq:
		return query.OpNeq, true
	case query.OpNeq:
		return query.OpEq, true
	case query.OpGt:
		return query.OpLte, true
	case query.OpGte:
		return query.OpLt, true
	case query.OpLt:
		return query.OpGte, true
	case query.OpLte:
		return query.OpGt, true
	default:
		return 0, false
	}
}

func extractPartialFilterField(ident *IdentExpr, table string, schema *collections.RowSchema) (string, bool) {
	if ident == nil || len(ident.Parts) == 0 {
		return "", false
	}
	parts := ident.Parts
	if len(parts) >= 2 && table != "" && strings.EqualFold(parts[0], table) {
		parts = parts[1:]
	}
	field := strings.Join(parts, ".")
	if field == "" {
		return "", false
	}
	if schema != nil {
		for _, colDef := range schema.Columns {
			if strings.EqualFold(colDef.Name, field) {
				return colDef.Name, true
			}
		}
	}
	return field, true
}

func extractPartialFilterConst(expr Expr, params []ParamValue) (any, bool) {
	switch e := expr.(type) {
	case *LiteralExpr:
		return queryValueToPartialScalar(e.Val)
	case *ParamExpr:
		if e.Index < 0 || e.Index >= len(params) {
			return nil, false
		}
		return queryValueToPartialScalar(params[e.Index].Val)
	case *UnaryExpr:
		if e.Op == query.OpNeg {
			v, ok := extractPartialFilterConst(e.Child, params)
			if !ok {
				return nil, false
			}
			switch n := v.(type) {
			case int64:
				if n == math.MinInt64 {
					return -float64(n), true
				}
				return -n, true
			case float64:
				return -n, true
			}
		}
		return nil, false
	case *CastExpr:
		v, ok := extractPartialFilterConst(e.Expr, params)
		if !ok {
			return nil, false
		}
		return castPartialFilterScalar(v, e.TargetType)
	default:
		return nil, false
	}
}

func castPartialFilterScalar(v any, targetType string) (any, bool) {
	switch strings.ToUpper(strings.TrimSpace(targetType)) {
	case "BOOL", "BOOLEAN":
		switch x := v.(type) {
		case bool:
			return x, true
		case string:
			switch strings.ToLower(strings.TrimSpace(x)) {
			case "true", "t", "1", "yes", "on":
				return true, true
			case "false", "f", "0", "no", "off":
				return false, true
			}
		}
		return nil, false
	case "TEXT", "VARCHAR", "CHAR", "CHARACTER VARYING", "STRING":
		switch x := v.(type) {
		case string:
			return x, true
		case bool:
			if x {
				return "true", true
			}
			return "false", true
		case int64:
			return fmt.Sprintf("%d", x), true
		case float64:
			return fmt.Sprintf("%g", x), true
		}
		return nil, false
	case "INT", "INTEGER", "INT2", "INT4", "INT8", "SMALLINT", "BIGINT":
		switch x := v.(type) {
		case int64:
			return x, true
		case float64:
			if !math.IsNaN(x) && !math.IsInf(x, 0) && x >= -9223372036854775808.0 && x < 9223372036854775808.0 {
				return int64(x), true
			}
		}
		return nil, false
	case "FLOAT", "FLOAT4", "FLOAT8", "REAL", "DOUBLE", "DOUBLE PRECISION", "NUMERIC", "DECIMAL":
		switch x := v.(type) {
		case float64:
			return x, true
		case int64:
			return float64(x), true
		}
		return nil, false
	default:
		return nil, false
	}
}

func queryValueToPartialScalar(v query.Value) (any, bool) {
	switch v.Kind {
	case query.KindBool:
		return v.Bool, true
	case query.KindInt64:
		return v.I64, true
	case query.KindUint64:
		if v.U64 <= math.MaxInt64 {
			return int64(v.U64), true
		}
		return float64(v.U64), true
	case query.KindFloat64:
		if math.IsNaN(v.F64) || math.IsInf(v.F64, 0) {
			return nil, false
		}
		return v.F64, true
	case query.KindString:
		return v.AsString(), true
	default:
		return nil, false
	}
}

func partialFilterImpliesOrEquals(queryFilter, indexFilter *collections.IndexPartialFilter) bool {
	if indexFilter == nil {
		return true
	}
	if queryFilter == nil {
		return false
	}
	normQ, err := collections.NormalizeIndexPartialFilter(queryFilter)
	if err != nil {
		return false
	}
	normI, err := collections.NormalizeIndexPartialFilter(indexFilter)
	if err != nil {
		return false
	}
	for _, ic := range normI.Conditions {
		matched := false
		for _, qc := range normQ.Conditions {
			if partialConditionImplies(qc, ic) {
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

func partialConditionImplies(qc, ic collections.IndexPartialCondition) bool {
	if !strings.EqualFold(qc.Field, ic.Field) {
		return false
	}
	if ic.Op == collections.IndexPartialOpIn {
		if qc.Op == collections.IndexPartialOpEq {
			for _, iv := range ic.Values {
				if partialScalarValuesEqual(qc.Value, iv) {
					return true
				}
			}
			return false
		}
		if qc.Op != collections.IndexPartialOpIn || len(qc.Values) == 0 {
			return false
		}
		for _, qv := range qc.Values {
			found := false
			for _, iv := range ic.Values {
				if partialScalarValuesEqual(qv, iv) {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true
	}
	if qc.Op != ic.Op {
		return false
	}
	return partialScalarValuesEqual(qc.Value, ic.Value)
}

func partialScalarValuesEqual(a, b any) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	switch va := a.(type) {
	case bool:
		vb, ok := b.(bool)
		return ok && va == vb
	case string:
		vb, ok := b.(string)
		return ok && va == vb
	case int64:
		switch vb := b.(type) {
		case int64:
			return va == vb
		case float64:
			return !math.IsNaN(vb) && !math.IsInf(vb, 0) && math.Trunc(vb) == vb && vb >= -9223372036854775808.0 && vb < 9223372036854775808.0 && int64(vb) == va
		default:
			return false
		}
	case float64:
		switch vb := b.(type) {
		case float64:
			return !math.IsNaN(va) && !math.IsNaN(vb) && va == vb
		case int64:
			return !math.IsNaN(va) && !math.IsInf(va, 0) && math.Trunc(va) == va && va >= -9223372036854775808.0 && va < 9223372036854775808.0 && int64(va) == vb
		default:
			return false
		}
	default:
		return a == b
	}
}

func execInsertOnConflictAutocommit(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *InsertStmt,
	params []ParamValue,
	selectColCount int,
) (int64, error) {
	n, _, err := execInsertOnConflictAutocommitCore(ctx, mgr, stmt, params, selectColCount, false, query.QueryOptions{})
	return n, err
}

func execInsertOnConflictReturningAutocommit(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *InsertStmt,
	params []ParamValue,
	selectColCount int,
	qOpts query.QueryOptions,
) (driver.Rows, error) {
	_, rows, err := execInsertOnConflictAutocommitCore(ctx, mgr, stmt, params, selectColCount, true, qOpts)
	return rows, err
}

func execInsertOnConflictAutocommitCore(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *InsertStmt,
	params []ParamValue,
	selectColCount int,
	wantReturning bool,
	qOpts query.QueryOptions,
) (int64, driver.Rows, error) {
	const maxConflictRetries = 64
	// Track consecutive ErrUniqueIndexConflict retries where no targeted
	// conflict was found so an untargeted secondary unique index violation
	// fails promptly instead of burning all retries.
	consecutiveUntargetedUnique := 0
	for attempt := 0; attempt < maxConflictRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return 0, nil, err
		}
		tx, err := mgr.BeginTransaction()
		if err != nil {
			return 0, nil, err
		}
		var stagedTemplateJSON map[string]map[string][]byte
		n, target, rows, err := execInsertOnConflictInTxWithTarget(ctx, nil, mgr, tx, &stagedTemplateJSON, stmt, params, selectColCount, wantReturning, qOpts)
		if err != nil {
			_ = tx.Abort()
			return 0, nil, err
		}
		err = tx.Commit(ctx)
		if err == nil {
			return n, rows, nil
		}
		_ = tx.Abort()
		retryable := errors.Is(err, collections.ErrTxnConflict)
		if !retryable && errors.Is(err, collections.ErrUniqueIndexConflict) && len(target.uniqueIndexNames) > 0 {
			// Concurrent autocommit inserts with different IDs racing on the
			// same previously-absent targeted unique secondary index key surface
			// as ErrUniqueIndexConflict at Commit time. Retry against a fresh
			// snapshot so the loser observes the winner's committed row.
			consecutiveUntargetedUnique++
			if consecutiveUntargetedUnique <= 2 {
				retryable = true
			}
		} else {
			consecutiveUntargetedUnique = 0
		}
		if retryable {
			if attempt+1 < maxConflictRetries {
				backoff := time.Duration(1+attempt%8) * 500 * time.Microsecond
				timer := time.NewTimer(backoff)
				select {
				case <-ctx.Done():
					timer.Stop()
					return 0, nil, ctx.Err()
				case <-timer.C:
				}
			}
			continue
		}
		return 0, nil, err
	}
	return 0, nil, collections.ErrTxnConflict
}

func (c *sqlConn) execInsertOnConflictReturningInTx(
	ctx context.Context,
	stmt *InsertStmt,
	params []ParamValue,
) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.inReadOnlyTx {
		return nil, ErrReadOnlyTransaction
	}
	if err := validateReturningItems(stmt.Returning); err != nil {
		return nil, err
	}
	if isReservedInternalCollection(stmt.Table) {
		return nil, fmt.Errorf("treedb/sql: cannot INSERT into reserved collection %q", stmt.Table)
	}
	if err := c.acquireTxDDLReadLock(ctx); err != nil {
		return nil, err
	}
	selectColCount := -1
	effectiveStmt := stmt
	if stmt.Select != nil {
		colCount, selRows, err := c.materializeSelectForInsertInTx(ctx, stmt.Select, params)
		if err != nil {
			return nil, err
		}
		selectColCount = colCount
		copied := *stmt
		copied.Select = nil
		copied.Rows = valuesToLiteralExprRows(selRows)
		effectiveStmt = &copied
	}
	_, _, rows, err := execInsertOnConflictInTxWithTarget(
		ctx,
		c,
		c.connector.mgr,
		c.activeTx,
		&c.stagedTemplateJSON,
		effectiveStmt,
		params,
		selectColCount,
		true,
		c.connector.cfg.queryOpts,
	)
	return rows, err
}

func execInsertOnConflictInTx(
	ctx context.Context,
	conn *sqlConn,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON *map[string]map[string][]byte,
	stmt *InsertStmt,
	params []ParamValue,
	selectColCount int,
) (int64, error) {
	n, _, _, err := execInsertOnConflictInTxWithTarget(ctx, conn, mgr, tx, stagedTemplateJSON, stmt, params, selectColCount, false, query.QueryOptions{})
	return n, err
}

func execInsertOnConflictInTxWithTarget(
	ctx context.Context,
	conn *sqlConn,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON *map[string]map[string][]byte,
	stmt *InsertStmt,
	params []ParamValue,
	selectColCount int,
	wantReturning bool,
	qOpts query.QueryOptions,
) (int64, onConflictTarget, driver.Rows, error) {
	if conn != nil && conn.tableHasConstraintsInTx(tx, stmt.Table, true) {
		var (
			n      int64
			target onConflictTarget
			rows   driver.Rows
		)
		err := conn.withStmtSavepoint(func() error {
			var innerErr error
			n, target, rows, innerErr = execInsertOnConflictInTxWithTargetInner(ctx, conn, mgr, tx, stagedTemplateJSON, stmt, params, selectColCount, wantReturning, qOpts)
			return innerErr
		})
		return n, target, rows, err
	}
	return execInsertOnConflictInTxWithTargetInner(ctx, conn, mgr, tx, stagedTemplateJSON, stmt, params, selectColCount, wantReturning, qOpts)
}

func execInsertOnConflictInTxWithTargetInner(
	ctx context.Context,
	conn *sqlConn,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON *map[string]map[string][]byte,
	stmt *InsertStmt,
	params []ParamValue,
	selectColCount int,
	wantReturning bool,
	qOpts query.QueryOptions,
) (int64, onConflictTarget, driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return 0, onConflictTarget{}, nil, err
	}
	meta, err := tx.Meta(stmt.Table)
	if err != nil {
		return 0, onConflictTarget{}, nil, err
	}
	if wantReturning {
		if err := prevalidateReturningProjection(meta, stmt.Table, DatabaseNameFromContext(ctx), stmt.Returning, params); err != nil {
			return 0, onConflictTarget{}, nil, err
		}
	}
	target, err := validateOnConflictTarget(meta, stmt.Table, stmt.OnConflict, params)
	if err != nil {
		return 0, onConflictTarget{}, nil, err
	}
	col := openCollectionOptionalInTx(mgr, tx, stmt.Table)
	format := docFormatForTx(col, meta)

	effectiveStmt := stmt
	if len(stmt.Columns) == 0 {
		schemaCols := DeclaredSchemaColumns(meta)
		if len(schemaCols) == 0 {
			return 0, target, nil, fmt.Errorf("treedb/sql: positional INSERT INTO %q requires declared schema columns; specify an explicit column list", stmt.Table)
		}
		if selectColCount >= 0 && selectColCount > len(schemaCols) {
			return 0, target, nil, fmt.Errorf("treedb/sql: INSERT into %q has more expressions (%d) than target columns (%d)", stmt.Table, selectColCount, len(schemaCols))
		}
		for _, row := range stmt.Rows {
			if len(row) > len(schemaCols) {
				return 0, target, nil, fmt.Errorf("treedb/sql: INSERT into %q has more expressions (%d) than target columns (%d)", stmt.Table, len(row), len(schemaCols))
			}
		}
		copied := *stmt
		copied.Columns = schemaCols
		effectiveStmt = &copied
	} else if selectColCount >= 0 && selectColCount != len(stmt.Columns) {
		return 0, target, nil, fmt.Errorf("%w: INSERT SELECT column count %d does not match target column count %d", ErrSyntax, selectColCount, len(stmt.Columns))
	}
	stmt = effectiveStmt

	idColIdx, docColIdx, err := resolveInsertColumnLayout(meta, stmt)
	if err != nil {
		return 0, target, nil, err
	}
	if len(stmt.Rows) == 0 {
		if wantReturning {
			budget := newMemBudget(qOpts)
			emptyTbl := buildEmptyReturningMemTable(meta, stmt.Table, DatabaseNameFromContext(ctx))
			emptyTbl.sessionLookup = SessionParamLookupFromContext(ctx)
			rows, rErr := projectReturningMemTable(emptyTbl, stmt.Returning, params, budget)
			if rErr != nil {
				return 0, target, nil, rErr
			}
			return 0, target, rows, nil
		}
		return 0, target, nil, nil
	}

	var (
		ids       [][]byte
		docs      [][]byte
		rawJSONs  [][]byte
		rowValues [][]collections.RowValue
	)
	if meta.Options.RowSchema != nil {
		if docColIdx >= 0 {
			return 0, target, nil, fmt.Errorf("%w: raw %q document insert is not supported on strict row-schema table %q; insert declared columns instead", ErrUnsupportedSQL, stmt.Columns[docColIdx], stmt.Table)
		}
		ids, rowValues, err = prepareInsertRowSchema(ctx, mgr, col, meta.Options.RowSchema, stmt, params, idColIdx)
		if err != nil {
			return 0, target, nil, err
		}
		docs, rawJSONs, err = encodeRowSchemaValuesForTx(meta.Options.RowSchema, rowValues, format)
		if err != nil {
			return 0, target, nil, err
		}
	} else {
		ids, docs, err = prepareInsertDocsWithMgr(ctx, mgr, stmt, params, format, idColIdx, docColIdx)
		if err != nil {
			return 0, target, nil, err
		}
		if format == collections.DocumentFormatTemplateV1 {
			rawJSONs = make([][]byte, len(docs))
			for i, rawJSON := range docs {
				rawJSONs[i] = rawJSON
				var enc collections.TemplateV1Encoder
				b, err := enc.EncodeDocumentJSON(rawJSON)
				if err != nil {
					return 0, target, nil, err
				}
				docs[i] = b
			}
		}
		for i := range ids {
			if len(ids[i]) == 0 {
				ids[i] = []byte(bson.NewObjectID().Hex())
			}
		}
	}

	// Undo log for atomic rollback of this statement if a mid-statement error occurs.
	type undoEntry struct {
		id          []byte
		existed     bool
		prevDoc     []byte
		hadPrevRaw  bool
		prevRawJSON []byte
	}
	var undoLog []undoEntry
	rollbackStmt := func() {
		for i := len(undoLog) - 1; i >= 0; i-- {
			u := undoLog[i]
			if u.existed {
				_, _ = tx.Replace(stmt.Table, u.id, u.prevDoc)
			} else {
				_, _ = tx.Delete(stmt.Table, u.id)
			}
			if format == collections.DocumentFormatTemplateV1 {
				if u.hadPrevRaw {
					setStagedTemplateJSON(stagedTemplateJSON, stmt.Table, u.id, u.prevRawJSON)
				} else {
					deleteStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, u.id)
				}
			}
		}
	}

	// Track rows inserted or updated by this statement so ON CONFLICT DO UPDATE
	// enforces PostgreSQL's SQLSTATE 21000 ("cannot affect row a second time").
	affectedIDs := make(map[string]struct{}, len(ids))
	var affected, insertedCount, updatedCount int64
	if conn != nil {
		conn.lastOnConflictInserted = 0
		conn.lastOnConflictUpdated = 0
	}
	var (
		budget  *memBudget
		retIDs  [][]byte
		retDocs [][]byte
	)
	if wantReturning {
		budget = newMemBudget(qOpts)
		retIDs = make([][]byte, 0, len(ids))
		retDocs = make([][]byte, 0, len(ids))
	}

	var (
		postTuples    [][]query.Value
		parentChanges []parentRowChange
	)
	for i := range ids {
		if err := ctx.Err(); err != nil {
			rollbackStmt()
			return 0, target, nil, err
		}
		proposedID := ids[i]
		proposedDoc := docs[i]
		var proposedRawJSON []byte
		if len(rawJSONs) > i {
			proposedRawJSON = rawJSONs[i]
		}

		// Extract proposed fields (needed for unique index probing and EXCLUDED.*).
		var proposedFields map[string]query.Value
		if meta.Options.RowSchema != nil {
			proposedFields = rowSchemaValuesToFieldMap(meta.Options.RowSchema, rowValues[i], proposedID)
		} else {
			var fErr error
			proposedFields, fErr = decodeDocToFieldMap(col, format, meta.Options.RowSchema, proposedDoc, proposedRawJSON, len(proposedRawJSON) > 0, proposedID)
			if fErr != nil {
				rollbackStmt()
				return 0, target, nil, fErr
			}
		}

		// 1. Detect conflict matching target.
		var (
			conflictID  []byte
			existingDoc []byte
			hasConflict bool
		)
		if target.matchPK {
			cur, found, gErr := tx.GetInto(stmt.Table, proposedID, nil)
			if gErr != nil {
				rollbackStmt()
				return 0, target, nil, gErr
			}
			if found {
				conflictID = proposedID
				existingDoc = cur
				hasConflict = true
			}
		}
		if !hasConflict && len(target.uniqueIndexNames) > 0 {
			cID, cDoc, cFound, uErr := findUniqueIndexConflictInTx(col, meta, format, tx, *stagedTemplateJSON, stmt.Table, target.uniqueIndexNames, proposedDoc, proposedRawJSON)
			if uErr != nil {
				rollbackStmt()
				return 0, target, nil, uErr
			}
			if cFound {
				conflictID = cID
				existingDoc = cDoc
				hasConflict = true
			}
		}

		if !hasConflict {
			// No targeted conflict: perform normal insert (untargeted conflicts still fail with 23505).
			if meta.Options.RowSchema != nil && i < len(rowValues) {
				if err := validateCheckConstraintsOnRowValues(stmt.Table, meta.Options.RowSchema, rowValues[i]); err != nil {
					rollbackStmt()
					return 0, target, nil, err
				}
			}
			if _, iErr := tx.Insert(stmt.Table, proposedID, proposedDoc); iErr != nil {
				rollbackStmt()
				return 0, target, nil, iErr
			}
			if meta.Options.RowSchema != nil && i < len(rowValues) && len(meta.Options.RowSchema.ForeignKeys) > 0 {
				postTuples = append(postTuples, rowValuesToQueryTuple(meta.Options.RowSchema, rowValues[i]))
			}
			undoLog = append(undoLog, undoEntry{
				id:      append([]byte(nil), proposedID...),
				existed: false,
			})
			if format == collections.DocumentFormatTemplateV1 && len(proposedRawJSON) > 0 {
				setStagedTemplateJSON(stagedTemplateJSON, stmt.Table, proposedID, proposedRawJSON)
			}
			if wantReturning {
				retDoc := proposedDoc
				if format == collections.DocumentFormatTemplateV1 && len(proposedRawJSON) > 0 {
					retDoc = proposedRawJSON
				}
				if bErr := budget.addBytes(int64(len(proposedID)) + int64(len(retDoc)) + 48); bErr != nil {
					rollbackStmt()
					return 0, target, nil, bErr
				}
				retIDs = append(retIDs, append([]byte(nil), proposedID...))
				retDocs = append(retDocs, append([]byte(nil), retDoc...))
			}
			affectedIDs[string(proposedID)] = struct{}{}
			affected++
			insertedCount++
			continue
		}

		// Conflict found.
		if stmt.OnConflict.Action == OnConflictDoNothing {
			continue
		}

		// ON CONFLICT DO UPDATE: reject affecting the same row twice in one statement.
		if _, dup := affectedIDs[string(conflictID)]; dup {
			rollbackStmt()
			return 0, target, nil, ErrOnConflictSecondUpdate
		}

		stagedRaw, hasStagedRaw := lookupStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, conflictID)
		existingFields, dErr := decodeDocToFieldMap(col, format, meta.Options.RowSchema, existingDoc, stagedRaw, hasStagedRaw, conflictID)
		if dErr != nil {
			rollbackStmt()
			return 0, target, nil, dErr
		}

		evalTbl, evalRow := buildOnConflictEvalTable(stmt.Table, existingFields, proposedFields)
		if stmt.OnConflict.Where != nil {
			normWhere := normalizeOnConflictExpr(stmt.OnConflict.Where, stmt.Table)
			ce, cErr := compileMemExpr(normWhere, evalTbl, params)
			if cErr != nil {
				rollbackStmt()
				return 0, target, nil, cErr
			}
			ok, bErr := ce.evalBool(evalRow)
			if bErr != nil {
				rollbackStmt()
				return 0, target, nil, bErr
			}
			if !ok {
				// WHERE predicate did not match: skip update (0 rows affected).
				continue
			}
		}
		if conn != nil {
			if err := conn.fireRowOnlyTriggersInTx(ctx, stmt.Table, triggerTimingBefore, triggerEventUpdate, updateAssignmentColumns(stmt.OnConflict.Assignments), 1); err != nil {
				rollbackStmt()
				return 0, target, nil, err
			}
		}

		// Evaluate all SET assignments.
		evaluatedVals := make([]query.Value, len(stmt.OnConflict.Assignments))
		for aIdx, assign := range stmt.OnConflict.Assignments {
			if meta.Options.RowSchema != nil {
				if sc, ok := rowSchemaColumnByName(meta.Options.RowSchema, assign.Column); ok && sc.GeneratedExpr != "" {
					if isDefaultKeywordExpr(assign.Value) {
						continue
					}
					rollbackStmt()
					return 0, target, nil, errGeneratedUpdateWrite(sc.Name)
				}
			}
			normVal := normalizeOnConflictExpr(assign.Value, stmt.Table)
			ce, cErr := compileMemExpr(normVal, evalTbl, params)
			if cErr != nil {
				rollbackStmt()
				return 0, target, nil, cErr
			}
			v, eErr := ce.eval(evalRow)
			if eErr != nil {
				rollbackStmt()
				return 0, target, nil, eErr
			}
			if v.Kind == query.KindMissing {
				v = query.NullValue()
			}
			evaluatedVals[aIdx] = v
		}

		var (
			replDoc     []byte
			replRawJSON []byte
		)
		if meta.Options.RowSchema != nil {
			schema := meta.Options.RowSchema
			enumCols, eLoadErr := loadTableEnumColumnsCtx(ctx, mgr, stmt.Table)
			if eLoadErr != nil {
				rollbackStmt()
				return 0, target, nil, eLoadErr
			}
			updatedRow := make([]collections.RowValue, len(schema.Columns))
			for cIdx, colDef := range schema.Columns {
				curVal, ok := existingFields[colDef.Name]
				if !ok {
					curVal, ok = existingFields[strings.ToLower(colDef.Name)]
				}
				if !ok || curVal.Kind == query.KindMissing {
					curVal = query.NullValue()
				}
				rv, rErr := queryValueToRowValueForCol(curVal, colDef)
				if rErr != nil {
					rollbackStmt()
					return 0, target, nil, rErr
				}
				updatedRow[cIdx] = rv
			}
			initialExistingRow := append([]collections.RowValue(nil), updatedRow...)
			for aIdx, assign := range stmt.OnConflict.Assignments {
				colIdx := -1
				for cIdx, colDef := range schema.Columns {
					if strings.EqualFold(colDef.Name, assign.Column) {
						colIdx = cIdx
						break
					}
				}
				if colIdx < 0 {
					rollbackStmt()
					return 0, target, nil, fmt.Errorf("%w: column %q does not exist in table %q", ErrSyntax, assign.Column, stmt.Table)
				}
				colDef := schema.Columns[colIdx]
				if colDef.GeneratedExpr != "" {
					continue
				}
				var (
					rv   collections.RowValue
					rErr error
				)
				if colDef.Type == collections.RowColJSON && colDef.ArrayElementType == "" {
					if copied, ok := copyDirectJSONRowValue(assign.Value, stmt.Table, schema, initialExistingRow, rowValues[i]); ok {
						if copied.IsNull && !colDef.Nullable {
							rErr = fmt.Errorf("treedb/sql: column %q is NOT NULL", colDef.Name)
						} else {
							rv = copied
						}
					} else {
						rv, rErr = evalExprToRowValueWithMgr(&LiteralExpr{Val: evaluatedVals[aIdx]}, nil, colDef, mgr)
					}
				} else {
					rv, rErr = evalExprToRowValueWithMgr(&LiteralExpr{Val: evaluatedVals[aIdx]}, nil, colDef, mgr)
				}
				if rErr != nil {
					rollbackStmt()
					return 0, target, nil, rErr
				}
				if ut, isEnum := enumCols[colDef.Name]; isEnum {
					if vErr := validateRowValueForEnum(ut, rv); vErr != nil {
						rollbackStmt()
						return 0, target, nil, vErr
					}
				}
				if colDef.PrimaryKey {
					newID, idErr := rowValueToIDBytes(colDef, rv)
					if idErr != nil {
						rollbackStmt()
						return 0, target, nil, idErr
					}
					if !bytes.Equal(newID, conflictID) {
						rollbackStmt()
						return 0, target, nil, fmt.Errorf("%w: updating primary key column %q in ON CONFLICT DO UPDATE is not supported", ErrUnsupportedSQL, colDef.Name)
					}
				}
				updatedRow[colIdx] = rv
			}
			if rowSchemaHasGeneratedCols(schema) {
				if err := evalGeneratedColsOnRowValues(stmt.Table, schema, updatedRow); err != nil {
					rollbackStmt()
					return 0, target, nil, err
				}
				for cIdx, colDef := range schema.Columns {
					if colDef.GeneratedExpr == "" {
						continue
					}
					if ut, isUT := enumCols[colDef.Name]; isUT {
						rv, vErr := validateGeneratedColUserType(ut, colDef, updatedRow[cIdx])
						if vErr != nil {
							rollbackStmt()
							return 0, target, nil, vErr
						}
						updatedRow[cIdx] = rv
					}
					if colDef.PrimaryKey {
						newID, idErr := rowValueToIDBytes(colDef, updatedRow[cIdx])
						if idErr != nil {
							rollbackStmt()
							return 0, target, nil, idErr
						}
						if !bytes.Equal(newID, conflictID) {
							rollbackStmt()
							return 0, target, nil, fmt.Errorf("%w: updating primary key column %q in ON CONFLICT DO UPDATE is not supported", ErrUnsupportedSQL, colDef.Name)
						}
					}
				}
			}
			if err := validateCheckConstraintsOnRowValues(stmt.Table, schema, updatedRow); err != nil {
				rollbackStmt()
				return 0, target, nil, err
			}
			if len(schema.ForeignKeys) > 0 {
				postTuples = append(postTuples, rowValuesToQueryTuple(schema, updatedRow))
			}
			if conn != nil {
				parentChanges = append(parentChanges, parentRowChange{
					oldTuple: rowValuesToQueryTuple(schema, initialExistingRow),
					newTuple: rowValuesToQueryTuple(schema, updatedRow),
				})
			}
			encDocs, encRawJSONs, encErr := encodeRowSchemaValuesForTx(schema, [][]collections.RowValue{updatedRow}, format)
			if encErr != nil {
				rollbackStmt()
				return 0, target, nil, encErr
			}
			replDoc = encDocs[0]
			if len(encRawJSONs) > 0 {
				replRawJSON = encRawJSONs[0]
			}
		} else {
			ops := make([]compiledUpdateOp, 0, len(stmt.OnConflict.Assignments))
			for aIdx, assign := range stmt.OnConflict.Assignments {
				if strings.EqualFold(assign.Column, "_id") {
					if evaluatedVals[aIdx].Kind != query.KindString || string(evaluatedVals[aIdx].Bytes) != string(conflictID) {
						rollbackStmt()
						return 0, target, nil, fmt.Errorf("%w: updating _id in ON CONFLICT DO UPDATE is not supported", ErrUnsupportedSQL)
					}
					continue
				}
				ops = append(ops, compiledUpdateOp{
					Path: assign.Column,
					Kind: updateOpSet,
					Val:  evaluatedVals[aIdx],
				})
			}
			var patchedJSON []byte
			var pErr error
			replDoc, patchedJSON, _, pErr = patchDocBytesForTx(col, format, existingDoc, stagedRaw, hasStagedRaw, ops)
			if pErr != nil {
				rollbackStmt()
				return 0, target, nil, pErr
			}
			if replDoc == nil {
				replDoc = existingDoc
			}
			replRawJSON = patchedJSON
			if len(ops) == 0 && len(replRawJSON) == 0 && hasStagedRaw && len(stagedRaw) > 0 {
				replRawJSON = stagedRaw
			}
		}

		prevDocCopy := append([]byte(nil), existingDoc...)
		if _, rErr := tx.Replace(stmt.Table, conflictID, replDoc); rErr != nil {
			rollbackStmt()
			return 0, target, nil, rErr
		}
		undoLog = append(undoLog, undoEntry{
			id:          append([]byte(nil), conflictID...),
			existed:     true,
			prevDoc:     prevDocCopy,
			hadPrevRaw:  hasStagedRaw,
			prevRawJSON: stagedRaw,
		})
		if format == collections.DocumentFormatTemplateV1 {
			if len(replRawJSON) > 0 {
				setStagedTemplateJSON(stagedTemplateJSON, stmt.Table, conflictID, replRawJSON)
			} else {
				deleteStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, conflictID)
			}
		}
		if wantReturning {
			retDoc := replDoc
			if format == collections.DocumentFormatTemplateV1 && len(replRawJSON) > 0 {
				retDoc = replRawJSON
			}
			if bErr := budget.addBytes(int64(len(conflictID)) + int64(len(retDoc)) + 48); bErr != nil {
				rollbackStmt()
				return 0, target, nil, bErr
			}
			retIDs = append(retIDs, append([]byte(nil), conflictID...))
			retDocs = append(retDocs, append([]byte(nil), retDoc...))
		}
		affectedIDs[string(conflictID)] = struct{}{}
		affected++
		updatedCount++
	}

	if conn != nil && meta.Options.RowSchema != nil {
		for _, pt := range postTuples {
			if err := conn.validateChildFKsOnTupleInTx(ctx, tx, stmt.Table, meta.Options.RowSchema, pt); err != nil {
				rollbackStmt()
				return 0, target, nil, err
			}
		}
		if len(parentChanges) > 0 {
			if err := conn.enforceParentUpdateFKsInTx(ctx, tx, stmt.Table, meta.Options.RowSchema, parentChanges, nil); err != nil {
				rollbackStmt()
				return 0, target, nil, err
			}
		}
	}

	if conn != nil {
		conn.lastOnConflictInserted = insertedCount
		conn.lastOnConflictUpdated = updatedCount
	}
	if wantReturning {
		src, err := buildReturningMemTableFromStoredDocs(ctx, col, meta, stmt.Table, retIDs, retDocs, format, budget)
		if err != nil {
			rollbackStmt()
			return 0, target, nil, err
		}
		rows, err := projectReturningMemTable(src, stmt.Returning, params, budget)
		if err != nil {
			rollbackStmt()
			return 0, target, nil, err
		}
		return affected, target, rows, nil
	}

	return affected, target, nil, nil
}

func rowSchemaValuesToFieldMap(schema *collections.RowSchema, vals []collections.RowValue, id []byte) map[string]query.Value {
	fields := make(map[string]query.Value, len(schema.Columns)+1)
	fields["_id"] = query.StringValue(string(id))
	for i, colDef := range schema.Columns {
		if i < len(vals) {
			fields[colDef.Name] = rowValueToQueryValue(colDef, vals[i])
		} else {
			fields[colDef.Name] = query.NullValue()
		}
	}
	return fields
}

func decodeDocToFieldMap(
	col *collections.Collection,
	format collections.DocumentFormat,
	schema *collections.RowSchema,
	doc []byte,
	stagedRawJSON []byte,
	hasStagedRaw bool,
	id []byte,
) (map[string]query.Value, error) {
	fields := map[string]query.Value{
		"_id": query.StringValue(string(id)),
	}
	var rawJSON []byte
	switch format {
	case collections.DocumentFormatBSON:
		var docD bson.D
		if err := bson.Unmarshal(doc, &docD); err != nil {
			return nil, err
		}
		for _, elem := range docD {
			v, err := bsonAnyToQueryValue(elem.Value)
			if err != nil {
				return nil, err
			}
			fields[elem.Key] = v
		}
		return fields, nil
	case collections.DocumentFormatTemplateV1:
		if hasStagedRaw && len(stagedRawJSON) > 0 {
			rawJSON = stagedRawJSON
		} else if col != nil {
			mat, err := col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				return nil, err
			}
			defer func() { _ = mat.Close() }()
			rawJSON, err = mat.MaterializeJSONInto(nil, doc)
			if err != nil {
				return nil, err
			}
		} else {
			rawJSON = doc
		}
	default:
		rawJSON = doc
	}

	dec := json.NewDecoder(bytes.NewReader(rawJSON))
	dec.UseNumber()
	root, err := decodeOrderedJSONValue(dec)
	if err != nil {
		return nil, err
	}
	if root.Kind == query.KindObject {
		for i := 0; i+1 < len(root.Elems); i += 2 {
			fields[string(root.Elems[i].Bytes)] = root.Elems[i+1]
		}
	}
	// Restore base64-encoded BYTEA columns from materialized JSON back into raw
	// query.KindBytes so RowSchema rebuilds and expressions preserve exact bytes.
	if schema != nil {
		for _, colDef := range schema.Columns {
			if colDef.Type == collections.RowColJSON && colDef.ArrayElementType != "" {
				if v, ok := fields[colDef.Name]; ok {
					fields[colDef.Name] = decodeStoredArrayLeaves(colDef.ArrayElementType, v)
				}
				continue
			}
			if colDef.Type != collections.RowColBytes {
				continue
			}
			v, ok := fields[colDef.Name]
			if !ok {
				continue
			}
			if v.Kind == query.KindString {
				decoded, decErr := base64.StdEncoding.DecodeString(string(v.Bytes))
				if decErr != nil {
					return nil, fmt.Errorf("treedb/sql: decode base64 BYTEA column %q: %w", colDef.Name, decErr)
				}
				fields[colDef.Name] = query.BytesValue(decoded)
			}
		}
	}
	return fields, nil
}

func findUniqueIndexConflictInTx(
	col *collections.Collection,
	meta collections.CollectionMeta,
	format collections.DocumentFormat,
	tx *collections.Transaction,
	stagedTemplateJSON map[string]map[string][]byte,
	table string,
	uniqueIndexNames []string,
	proposedDoc []byte,
	proposedRawJSON []byte,
) ([]byte, []byte, bool, error) {
	proposedKeys, err := collections.ExtractIndexKeysForDocument(meta, uniqueIndexNames, proposedDoc, proposedRawJSON)
	if err != nil {
		return nil, nil, false, err
	}
	keySets := make([]map[string]struct{}, len(proposedKeys))
	hasAnyKey := false
	for i, vals := range proposedKeys {
		if len(vals) == 0 {
			continue
		}
		hasAnyKey = true
		set := make(map[string]struct{}, len(vals))
		for _, v := range vals {
			set[string(v)] = struct{}{}
		}
		keySets[i] = set
	}
	if !hasAnyKey {
		return nil, nil, false, nil
	}

	var mat *collections.StoredDocumentJSONMaterializer
	if format == collections.DocumentFormatTemplateV1 && col != nil {
		mat, err = col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, nil, false, err
		}
		defer func() { _ = mat.Close() }()
	}

	var (
		conflictID  []byte
		conflictDoc []byte
		found       bool
		matBuf      []byte
	)
	_, err = tx.Scan(table, math.MaxInt, func(rec collections.DocumentRecord) (bool, error) {
		var existingRawJSON []byte
		if format == collections.DocumentFormatTemplateV1 {
			if stagedRaw, hasStaged := lookupStagedTemplateJSON(stagedTemplateJSON, table, rec.ID); hasStaged && len(stagedRaw) > 0 {
				existingRawJSON = stagedRaw
			} else if mat != nil {
				var mErr error
				matBuf, mErr = mat.MaterializeJSONInto(matBuf[:0], rec.Document)
				if mErr != nil {
					return false, mErr
				}
				existingRawJSON = matBuf
			}
		}
		existingKeys, kErr := collections.ExtractIndexKeysForDocument(meta, uniqueIndexNames, rec.Document, existingRawJSON)
		if kErr != nil {
			return false, kErr
		}
		for i, vals := range existingKeys {
			set := keySets[i]
			if len(set) == 0 || len(vals) == 0 {
				continue
			}
			for _, v := range vals {
				if _, hit := set[string(v)]; hit {
					conflictID = append([]byte(nil), rec.ID...)
					conflictDoc = append([]byte(nil), rec.Document...)
					found = true
					return false, nil
				}
			}
		}
		return true, nil
	})
	if err != nil {
		return nil, nil, false, err
	}
	return conflictID, conflictDoc, found, nil
}

func buildOnConflictEvalTable(table string, existing, excluded map[string]query.Value) (*memTable, []query.Value) {
	lowerTable := strings.ToLower(table)
	tbl := &memTable{
		colIndex: make(map[string]int, (len(existing)+len(excluded))*3),
		rootAliases: map[string]bool{
			lowerTable: true,
			"excluded": true,
		},
	}
	var row []query.Value

	addCol := func(name string, v query.Value, qualifiedOnly bool, prefix string) {
		slot := len(tbl.columns)
		tbl.columns = append(tbl.columns, name)
		row = append(row, v)
		lowName := strings.ToLower(name)
		if !qualifiedOnly {
			tbl.colIndex[name] = slot
			tbl.colIndex[lowName] = slot
		}
		if prefix != "" {
			tbl.colIndex[prefix+"."+name] = slot
			tbl.colIndex[prefix+"."+lowName] = slot
		}
	}

	for k, v := range existing {
		addCol(k, v, false, lowerTable)
	}
	for k, v := range excluded {
		addCol(k, v, true, "excluded")
	}
	return tbl, row
}

// normalizeOnConflictExpr rewrites case variations of EXCLUDED.<col> and
// <TABLE>.<col> prefixes to lowercase ("excluded.<col>", "<table>.<col>") so
// memTable.resolvePath matches them regardless of SQL identifier casing.
func normalizeOnConflictExpr(e Expr, table string) Expr {
	if e == nil {
		return nil
	}
	lowerTable := strings.ToLower(table)
	switch n := e.(type) {
	case *IdentExpr:
		if len(n.Parts) >= 2 {
			if strings.EqualFold(n.Parts[0], "excluded") {
				parts := make([]string, len(n.Parts))
				parts[0] = "excluded"
				parts[1] = strings.ToLower(n.Parts[1])
				copy(parts[2:], n.Parts[2:])
				return &IdentExpr{Parts: parts}
			}
			if strings.EqualFold(n.Parts[0], table) {
				parts := make([]string, len(n.Parts))
				parts[0] = lowerTable
				parts[1] = strings.ToLower(n.Parts[1])
				copy(parts[2:], n.Parts[2:])
				return &IdentExpr{Parts: parts}
			}
		} else if len(n.Parts) == 1 {
			return &IdentExpr{Parts: []string{strings.ToLower(n.Parts[0])}}
		}
		return n
	case *BinaryExpr:
		return &BinaryExpr{
			Op:    n.Op,
			Left:  normalizeOnConflictExpr(n.Left, table),
			Right: normalizeOnConflictExpr(n.Right, table),
		}
	case *UnaryExpr:
		return &UnaryExpr{
			Op:    n.Op,
			Child: normalizeOnConflictExpr(n.Child, table),
		}
	case *FuncExpr:
		args := make([]Expr, len(n.Args))
		for i, a := range n.Args {
			args[i] = normalizeOnConflictExpr(a, table)
		}
		copied := *n
		copied.Args = args
		return &copied
	case *CastExpr:
		copied := *n
		copied.Expr = normalizeOnConflictExpr(n.Expr, table)
		return &copied
	case *CaseExpr:
		copied := *n
		copied.Operand = normalizeOnConflictExpr(n.Operand, table)
		copied.Else = normalizeOnConflictExpr(n.Else, table)
		copied.Whens = make([]CaseWhen, len(n.Whens))
		for i, w := range n.Whens {
			copied.Whens[i] = CaseWhen{
				Cond:   normalizeOnConflictExpr(w.Cond, table),
				Result: normalizeOnConflictExpr(w.Result, table),
			}
		}
		return &copied
	case *InExpr:
		copied := *n
		copied.Child = normalizeOnConflictExpr(n.Child, table)
		copied.List = make([]Expr, len(n.List))
		for i, item := range n.List {
			copied.List[i] = normalizeOnConflictExpr(item, table)
		}
		return &copied
	case *BetweenExpr:
		copied := *n
		copied.Child = normalizeOnConflictExpr(n.Child, table)
		copied.Low = normalizeOnConflictExpr(n.Low, table)
		copied.High = normalizeOnConflictExpr(n.High, table)
		return &copied
	case *LikeExpr:
		copied := *n
		copied.Child = normalizeOnConflictExpr(n.Child, table)
		copied.Pattern = normalizeOnConflictExpr(n.Pattern, table)
		return &copied
	case *JSONPathExpr:
		copied := *n
		copied.Target = normalizeOnConflictExpr(n.Target, table)
		return &copied
	case *ArrayExpr:
		copied := *n
		copied.Elements = make([]Expr, len(n.Elements))
		for i, elem := range n.Elements {
			copied.Elements[i] = normalizeOnConflictExpr(elem, table)
		}
		return &copied
	case *SubscriptExpr:
		copied := *n
		copied.Target = normalizeOnConflictExpr(n.Target, table)
		copied.Index = normalizeOnConflictExpr(n.Index, table)
		return &copied
	default:
		return e
	}
}

func copyDirectJSONRowValue(expr Expr, table string, schema *collections.RowSchema, existingRow, excludedRow []collections.RowValue) (collections.RowValue, bool) {
	id, ok := expr.(*IdentExpr)
	if !ok || len(id.Parts) == 0 || len(id.Parts) > 2 {
		return collections.RowValue{}, false
	}
	var (
		srcRow  []collections.RowValue
		colName string
	)
	if len(id.Parts) == 2 {
		if strings.EqualFold(id.Parts[0], "excluded") {
			srcRow = excludedRow
			colName = id.Parts[1]
		} else if strings.EqualFold(id.Parts[0], table) {
			srcRow = existingRow
			colName = id.Parts[1]
		} else {
			return collections.RowValue{}, false
		}
	} else {
		srcRow = existingRow
		colName = id.Parts[0]
	}
	for i, c := range schema.Columns {
		if c.Type == collections.RowColJSON && strings.EqualFold(c.Name, colName) && i < len(srcRow) {
			return srcRow[i], true
		}
	}
	return collections.RowValue{}, false
}
