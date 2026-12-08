package sql

import (
	"bytes"
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

var (
	checkExprASTCache sync.Map // map[string]Expr
	stmtSavepointSeq  atomic.Uint64
)

type deferredFKCheck struct {
	childTable     string
	constraintName string
}

type referencingFK struct {
	childTable string
	childMeta  collections.CollectionMeta
	fk         collections.RowForeignKeyConstraint
}

type parentRowChange struct {
	oldTuple []query.Value
	newTuple []query.Value
}

func cloneBoolPtr(p *bool) *bool {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// parseCheckExprCached parses a persisted CHECK expression SQL string into an
// immutable Expr AST, caching parsed ASTs by expression string.
func parseCheckExprCached(exprSQL string) (Expr, error) {
	if cached, ok := checkExprASTCache.Load(exprSQL); ok {
		return cached.(Expr), nil
	}
	p := &parser{lex: NewLexer(exprSQL)}
	p.advance()
	expr, err := p.parseExpr()
	if err != nil {
		return nil, fmt.Errorf("treedb/sql: invalid CHECK expression %q: %w", exprSQL, err)
	}
	if p.cur.Kind != TokEOF {
		return nil, fmt.Errorf("%w: unexpected trailing token %q in CHECK expression %q", ErrSyntax, p.cur.Raw, exprSQL)
	}
	checkExprASTCache.Store(exprSQL, expr)
	return expr, nil
}

// validateCheckExprAST validates that a CHECK expression contains no parameters,
// subqueries, aggregates, or window functions, and that every column reference
// resolves to a declared column of tableName.
func validateCheckExprAST(tableName string, colByName map[string]int, e Expr) error {
	if e == nil {
		return fmt.Errorf("%w: CHECK constraint expression cannot be empty", ErrSyntax)
	}
	switch n := e.(type) {
	case *LiteralExpr:
		return nil
	case *ParamExpr:
		return fmt.Errorf("%w: CHECK constraint cannot contain parameter placeholders", ErrUnsupportedSQL)
	case *IdentExpr:
		if len(n.Parts) == 1 {
			col := n.Parts[0]
			if _, ok := colByName[col]; !ok {
				return fmt.Errorf("treedb/sql: CHECK constraint on table %q references unknown column %q", tableName, col)
			}
			return nil
		}
		if len(n.Parts) == 2 && n.Parts[0] == tableName {
			col := n.Parts[1]
			if _, ok := colByName[col]; !ok {
				return fmt.Errorf("treedb/sql: CHECK constraint on table %q references unknown column %q", tableName, col)
			}
			return nil
		}
		return fmt.Errorf("treedb/sql: CHECK constraint on table %q references unknown column %q", tableName, n.Path())
	case *BinaryExpr:
		if err := validateCheckExprAST(tableName, colByName, n.Left); err != nil {
			return err
		}
		return validateCheckExprAST(tableName, colByName, n.Right)
	case *UnaryExpr:
		return validateCheckExprAST(tableName, colByName, n.Child)
	case *InExpr:
		if err := validateCheckExprAST(tableName, colByName, n.Child); err != nil {
			return err
		}
		for _, item := range n.List {
			if err := validateCheckExprAST(tableName, colByName, item); err != nil {
				return err
			}
		}
		return nil
	case *BetweenExpr:
		if err := validateCheckExprAST(tableName, colByName, n.Child); err != nil {
			return err
		}
		if err := validateCheckExprAST(tableName, colByName, n.Low); err != nil {
			return err
		}
		return validateCheckExprAST(tableName, colByName, n.High)
	case *LikeExpr:
		if err := validateCheckExprAST(tableName, colByName, n.Child); err != nil {
			return err
		}
		return validateCheckExprAST(tableName, colByName, n.Pattern)
	case *JSONPathExpr:
		return validateCheckExprAST(tableName, colByName, n.Target)
	case *FuncExpr:
		if isAggregateFuncName(n.Name) {
			return fmt.Errorf("%w: CHECK constraint cannot contain aggregate function %s", ErrUnsupportedSQL, n.Name)
		}
		for _, arg := range n.Args {
			if err := validateCheckExprAST(tableName, colByName, arg); err != nil {
				return err
			}
		}
		return nil
	case *CastExpr:
		return validateCheckExprAST(tableName, colByName, n.Expr)
	case *ArrayExpr:
		for _, el := range n.Elements {
			if err := validateCheckExprAST(tableName, colByName, el); err != nil {
				return err
			}
		}
		return nil
	case *SubscriptExpr:
		if err := validateCheckExprAST(tableName, colByName, n.Target); err != nil {
			return err
		}
		return validateCheckExprAST(tableName, colByName, n.Index)
	case *CaseExpr:
		if n.Operand != nil {
			if err := validateCheckExprAST(tableName, colByName, n.Operand); err != nil {
				return err
			}
		}
		for _, w := range n.Whens {
			if err := validateCheckExprAST(tableName, colByName, w.Cond); err != nil {
				return err
			}
			if err := validateCheckExprAST(tableName, colByName, w.Result); err != nil {
				return err
			}
		}
		if n.Else != nil {
			return validateCheckExprAST(tableName, colByName, n.Else)
		}
		return nil
	case *SubqueryExpr, *InSubqueryExpr, *ExistsExpr:
		return fmt.Errorf("%w: CHECK constraint cannot contain subqueries", ErrUnsupportedSQL)
	case *WindowExpr:
		return fmt.Errorf("%w: CHECK constraint cannot contain window functions", ErrUnsupportedSQL)
	default:
		return fmt.Errorf("%w: unsupported expression in CHECK constraint", ErrUnsupportedSQL)
	}
}

func isAggregateFuncName(upper string) bool {
	switch upper {
	case "COUNT", "SUM", "AVG", "MIN", "MAX", "STRING_AGG", "ARRAY_AGG", "BOOL_AND", "BOOL_OR", "EVERY":
		return true
	default:
		return false
	}
}

func allocateConstraintName(used map[string]struct{}, base string) string {
	if _, exists := used[base]; !exists {
		used[base] = struct{}{}
		return base
	}
	for i := 1; ; i++ {
		cand := fmt.Sprintf("%s%d", base, i)
		if _, exists := used[cand]; !exists {
			used[cand] = struct{}{}
			return cand
		}
	}
}

func lookupRowSchemaForConstraint(
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	tableName string,
	selfTable string,
	selfSchema *collections.RowSchema,
) (*collections.RowSchema, error) {
	if tableName == selfTable && selfSchema != nil {
		return selfSchema, nil
	}
	if tx != nil {
		meta, err := tx.Meta(tableName)
		if err != nil {
			if errors.Is(err, collections.ErrCollectionNotFound) {
				return nil, fmt.Errorf("treedb/sql: referenced table %q does not exist", tableName)
			}
			return nil, err
		}
		if meta.Options.RowSchema == nil {
			return nil, fmt.Errorf("treedb/sql: referenced table %q does not have a row schema", tableName)
		}
		return meta.Options.RowSchema, nil
	}
	col, err := mgr.OpenCollection(tableName)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, fmt.Errorf("treedb/sql: referenced table %q does not exist", tableName)
		}
		return nil, err
	}
	meta := col.Meta()
	if meta.Options.RowSchema == nil {
		return nil, fmt.Errorf("treedb/sql: referenced table %q does not have a row schema", tableName)
	}
	return meta.Options.RowSchema, nil
}

func resolveForeignKeyDef(
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	tableName string,
	selfSchema *collections.RowSchema,
	colByName map[string]int,
	usedNames map[string]struct{},
	fk ForeignKeyConstraintDef,
) (collections.RowForeignKeyConstraint, error) {
	if len(fk.Columns) == 0 {
		return collections.RowForeignKeyConstraint{}, fmt.Errorf("%w: FOREIGN KEY requires at least one column", ErrSyntax)
	}
	seenLocal := make(map[string]struct{}, len(fk.Columns))
	for _, colName := range fk.Columns {
		if _, ok := colByName[colName]; !ok {
			return collections.RowForeignKeyConstraint{}, fmt.Errorf("treedb/sql: FOREIGN KEY on table %q references unknown column %q", tableName, colName)
		}
		if _, dup := seenLocal[colName]; dup {
			return collections.RowForeignKeyConstraint{}, fmt.Errorf("treedb/sql: FOREIGN KEY on table %q lists duplicate column %q", tableName, colName)
		}
		seenLocal[colName] = struct{}{}
	}
	refSchema, err := lookupRowSchemaForConstraint(mgr, tx, fk.RefTable, tableName, selfSchema)
	if err != nil {
		return collections.RowForeignKeyConstraint{}, err
	}
	refCols := slices.Clone(fk.RefColumns)
	if len(refCols) == 0 {
		pkCol, hasPK := rowSchemaPKCol(refSchema)
		if !hasPK {
			return collections.RowForeignKeyConstraint{}, fmt.Errorf("treedb/sql: there is no primary key for referenced table %q", fk.RefTable)
		}
		refCols = []string{pkCol.Name}
	}
	if len(refCols) != len(fk.Columns) {
		return collections.RowForeignKeyConstraint{}, fmt.Errorf("treedb/sql: number of referencing and referenced columns for foreign key disagrees (%d vs %d)", len(fk.Columns), len(refCols))
	}
	for _, rc := range refCols {
		if _, ok := rowSchemaColumnByName(refSchema, rc); !ok {
			return collections.RowForeignKeyConstraint{}, fmt.Errorf("treedb/sql: referenced column %q does not exist in table %q", rc, fk.RefTable)
		}
	}
	if fk.InitiallyDeferred && !fk.Deferrable {
		return collections.RowForeignKeyConstraint{}, fmt.Errorf("%w: constraint declared INITIALLY DEFERRED must be DEFERRABLE", ErrSyntax)
	}
	name := fk.Name
	if name != "" {
		if _, dup := usedNames[name]; dup {
			return collections.RowForeignKeyConstraint{}, fmt.Errorf("treedb/sql: duplicate constraint name %q on table %q", name, tableName)
		}
		usedNames[name] = struct{}{}
	} else {
		base := fmt.Sprintf("%s_%s_fkey", tableName, fk.Columns[0])
		name = allocateConstraintName(usedNames, base)
	}
	return collections.RowForeignKeyConstraint{
		Name:              name,
		Columns:           slices.Clone(fk.Columns),
		RefTable:          fk.RefTable,
		RefColumns:        refCols,
		OnDelete:          fk.OnDelete,
		OnUpdate:          fk.OnUpdate,
		Deferrable:        fk.Deferrable,
		InitiallyDeferred: fk.InitiallyDeferred,
	}, nil
}

func resolveCreateTableConstraints(
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stmt *CreateTableStmt,
	schema *collections.RowSchema,
) error {
	hasAny := len(stmt.Checks) > 0 || len(stmt.ForeignKeys) > 0
	if !hasAny {
		for _, col := range stmt.Columns {
			if len(col.Checks) > 0 || len(col.ForeignKeys) > 0 {
				hasAny = true
				break
			}
		}
	}
	if !hasAny {
		return nil
	}
	if schema == nil {
		return fmt.Errorf("%w: CHECK and FOREIGN KEY constraints require a typed table (ENGINE = row or ENGINE = hybrid)", ErrUnsupportedSQL)
	}
	colByName := make(map[string]int, len(schema.Columns))
	for i, col := range schema.Columns {
		colByName[col.Name] = i
	}
	usedNames := make(map[string]struct{})
	// Reserve explicit names first so auto-generated names never collide with explicit ones.
	reserveExplicit := func(name string) error {
		if name == "" {
			return nil
		}
		if _, dup := usedNames[name]; dup {
			return fmt.Errorf("treedb/sql: duplicate constraint name %q on table %q", name, stmt.Name)
		}
		usedNames[name] = struct{}{}
		return nil
	}
	for _, col := range stmt.Columns {
		for _, cc := range col.Checks {
			if err := reserveExplicit(cc.Name); err != nil {
				return err
			}
		}
		for _, fk := range col.ForeignKeys {
			if err := reserveExplicit(fk.Name); err != nil {
				return err
			}
		}
	}
	for _, cc := range stmt.Checks {
		if err := reserveExplicit(cc.Name); err != nil {
			return err
		}
	}
	for _, fk := range stmt.ForeignKeys {
		if err := reserveExplicit(fk.Name); err != nil {
			return err
		}
	}

	var checks []collections.RowCheckConstraint
	addCheck := func(cc CheckConstraintDef, colName string) error {
		expr := cc.Expr
		if expr == nil {
			var err error
			expr, err = parseCheckExprCached(cc.ExprSQL)
			if err != nil {
				return err
			}
		}
		if err := validateCheckExprAST(stmt.Name, colByName, expr); err != nil {
			return err
		}
		name := cc.Name
		if name == "" {
			base := fmt.Sprintf("%s_check", stmt.Name)
			if colName != "" {
				base = fmt.Sprintf("%s_%s_check", stmt.Name, colName)
			}
			name = allocateConstraintName(usedNames, base)
		}
		checks = append(checks, collections.RowCheckConstraint{
			Name: name,
			Expr: cc.ExprSQL,
		})
		return nil
	}
	for _, col := range stmt.Columns {
		for _, cc := range col.Checks {
			if err := addCheck(cc, col.Name); err != nil {
				return err
			}
		}
	}
	for _, cc := range stmt.Checks {
		if err := addCheck(cc, ""); err != nil {
			return err
		}
	}
	schema.CheckConstraints = checks

	var fks []collections.RowForeignKeyConstraint
	// Temporarily pass a separate name set for explicit FKs already reserved in usedNames.
	addFK := func(fk ForeignKeyConstraintDef) error {
		// Explicit names were already reserved in usedNames; clear temporarily so resolveForeignKeyDef accepts them.
		explicitName := fk.Name
		if explicitName != "" {
			delete(usedNames, explicitName)
		}
		resolved, err := resolveForeignKeyDef(mgr, tx, stmt.Name, schema, colByName, usedNames, fk)
		if err != nil {
			return err
		}
		fks = append(fks, resolved)
		return nil
	}
	for _, col := range stmt.Columns {
		for _, fk := range col.ForeignKeys {
			if len(fk.Columns) == 0 {
				fk.Columns = []string{col.Name}
			}
			if err := addFK(fk); err != nil {
				return err
			}
		}
	}
	for _, fk := range stmt.ForeignKeys {
		if err := addFK(fk); err != nil {
			return err
		}
	}
	schema.ForeignKeys = fks
	return nil
}

func rowSchemaPKCol(schema *collections.RowSchema) (collections.RowColumnDef, bool) {
	col, _, ok := rowSchemaPKColWithIndex(schema)
	return col, ok
}

func rowSchemaPKColWithIndex(schema *collections.RowSchema) (collections.RowColumnDef, int, bool) {
	if schema == nil {
		return collections.RowColumnDef{}, -1, false
	}
	for i, col := range schema.Columns {
		if col.PrimaryKey {
			return col, i, true
		}
	}
	return collections.RowColumnDef{}, -1, false
}

func (c *sqlConn) updateTouchesTablePrimaryKey(table string, assignments []Assignment) bool {
	if c == nil || c.connector == nil || c.connector.mgr == nil {
		return false
	}
	col, err := c.connector.mgr.OpenCollection(table)
	if err != nil {
		return false
	}
	return updateAssignmentsTouchPrimaryKey(col.Meta().Options.RowSchema, assignments)
}

func rowValuesToQueryTuple(schema *collections.RowSchema, rv []collections.RowValue) []query.Value {
	tuple := make([]query.Value, len(schema.Columns))
	for i, col := range schema.Columns {
		if i >= len(rv) || rv[i].IsNull {
			tuple[i] = query.NullValue()
			continue
		}
		v := rv[i]
		switch col.Type {
		case collections.RowColInt64:
			tuple[i] = query.Int64Value(v.Int64)
		case collections.RowColUint64:
			tuple[i] = query.Uint64Value(v.Uint64)
		case collections.RowColFloat64:
			tuple[i] = query.Float64Value(v.Float64)
		case collections.RowColBool:
			tuple[i] = query.BoolValue(v.Bool)
		case collections.RowColString:
			tuple[i] = query.StringValue(v.String)
		case collections.RowColBytes:
			tuple[i] = query.BytesValue(v.Bytes)
		case collections.RowColJSON:
			if col.ArrayElementType != "" {
				tuple[i] = rowValueToQueryValue(col, v)
			} else if len(v.Bytes) > 0 {
				tuple[i] = query.StringValue(string(v.Bytes))
			} else {
				tuple[i] = query.StringValue(v.String)
			}
		case collections.RowColFloat32Vector:
			elems := make([]query.Value, len(v.Float32Vector))
			for j, f := range v.Float32Vector {
				elems[j] = query.Float64Value(float64(f))
			}
			tuple[i] = query.ArrayValue(elems)
		default:
			tuple[i] = query.NullValue()
		}
	}
	return tuple
}

func extractSchemaTupleFromTxDoc(
	col *collections.Collection,
	format collections.DocumentFormat,
	doc []byte,
	stagedRawJSON []byte,
	hasStagedRaw bool,
	id []byte,
	schema *collections.RowSchema,
) ([]query.Value, error) {
	if schema == nil || len(schema.Columns) == 0 {
		return nil, nil
	}
	paths := make([]string, len(schema.Columns))
	for i, sc := range schema.Columns {
		paths[i] = sc.Name
	}
	tuple := make([]query.Value, len(schema.Columns))
	if format == collections.DocumentFormatTemplateV1 && hasStagedRaw {
		if err := extractJSONFieldsForTx(stagedRawJSON, paths, schema, tuple); err != nil {
			return nil, err
		}
	} else if col != nil {
		proj, err := col.NewRowFieldProjector(paths, collections.RowFieldProjectorOptions{})
		if err != nil {
			return nil, err
		}
		defer func() { _ = proj.Close() }()
		scalars := make([]collections.ProjectedScalar, len(paths))
		if _, err := proj.Extract(doc, scalars); err != nil {
			return nil, err
		}
		if err := fillTupleFromScalarsForTx(col, format, doc, paths, scalars, tuple); err != nil {
			return nil, err
		}
	} else {
		if err := extractDocFieldsWithoutColForTx(format, doc, paths, schema, tuple); err != nil {
			return nil, err
		}
	}
	for i, sc := range schema.Columns {
		if sc.Name == "_id" && tuple[i].IsNullOrMissing() {
			tuple[i] = query.StringValue(string(id))
		} else if tuple[i].Kind == query.KindMissing {
			tuple[i] = query.NullValue()
		} else {
			tuple[i] = coerceRowSchemaQueryValue(schema, sc.Name, tuple[i])
		}
	}
	return tuple, nil
}

// validateCheckConstraintsOnTuple evaluates every CHECK constraint on schema
// against tuple using SQL three-valued logic: TRUE and NULL pass; FALSE fails
// with ErrCheckViolation (SQLSTATE 23514).
func validateCheckConstraintsOnTuple(tableName string, schema *collections.RowSchema, tuple []query.Value) error {
	if schema == nil || len(schema.CheckConstraints) == 0 {
		return nil
	}
	colNames := make([]string, len(schema.Columns))
	colIndex := make(map[string]int, len(schema.Columns)*2)
	for i, c := range schema.Columns {
		colNames[i] = c.Name
		colIndex[c.Name] = i
		colIndex[strings.ToLower(c.Name)] = i
		colIndex[tableName+"."+c.Name] = i
		colIndex[strings.ToLower(tableName+"."+c.Name)] = i
	}
	tbl := &memTable{
		columns:  colNames,
		colIndex: colIndex,
	}

	for _, cc := range schema.CheckConstraints {
		expr, err := parseCheckExprCached(cc.Expr)
		if err != nil {
			return err
		}
		ce, err := compileMemExpr(expr, tbl, nil)
		if err != nil {
			return err
		}
		val, err := ce.eval(tuple)
		if err != nil {
			return err
		}
		if val.IsNullOrMissing() {
			continue // SQL 3VL: NULL passes CHECK
		}
		if val.Kind == query.KindBool {
			if !val.Bool {
				return fmt.Errorf("%w %q on table %q", ErrCheckViolation, cc.Name, tableName)
			}
			continue
		}
		return fmt.Errorf("%w %q on table %q: CHECK expression did not evaluate to boolean", ErrCheckViolation, cc.Name, tableName)
	}
	return nil
}

func validateCheckConstraintsOnRowValues(tableName string, schema *collections.RowSchema, row []collections.RowValue) error {
	if schema == nil || len(schema.CheckConstraints) == 0 {
		return nil
	}
	return validateCheckConstraintsOnTuple(tableName, schema, rowValuesToQueryTuple(schema, row))
}

func queryValuesEqualSQL(a, b query.Value) bool {
	if a.IsNullOrMissing() || b.IsNullOrMissing() {
		return false
	}
	if a.Kind == b.Kind {
		switch a.Kind {
		case query.KindInt64:
			return a.I64 == b.I64
		case query.KindUint64:
			return a.U64 == b.U64
		case query.KindFloat64:
			return a.F64 == b.F64
		case query.KindBool:
			return a.Bool == b.Bool
		case query.KindString:
			return bytes.Equal(a.Bytes, b.Bytes)
		case query.KindBytes:
			return bytes.Equal(a.Bytes, b.Bytes)
		default:
			cmp, ok := query.CompareValues(a, b, query.NullSemanticsSQL)
			return ok && cmp == 0
		}
	}
	// Cross-numeric comparison (e.g. int64 vs uint64 or float64).
	cmp, ok := query.CompareValues(a, b, query.NullSemanticsSQL)
	return ok && cmp == 0
}

func extractColsFromTuple(schema *collections.RowSchema, tuple []query.Value, cols []string) ([]query.Value, bool) {
	vals := make([]query.Value, len(cols))
	hasNull := false
	for i, colName := range cols {
		idx := -1
		for ci, sc := range schema.Columns {
			if sc.Name == colName {
				idx = ci
				break
			}
		}
		if idx < 0 || idx >= len(tuple) || tuple[idx].IsNullOrMissing() {
			vals[i] = query.NullValue()
			hasNull = true
		} else {
			vals[i] = tuple[idx]
		}
	}
	return vals, hasNull
}

func tuplesMatchOnCols(a, b []query.Value) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !queryValuesEqualSQL(a[i], b[i]) {
			return false
		}
	}
	return true
}

func txParentRowExists(
	ctx context.Context,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON map[string]map[string][]byte,
	refTable string,
	refCols []string,
	vals []query.Value,
) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if partMeta, isPart, pErr := lookupPartitionedParent(mgr, refTable); pErr != nil {
		return false, pErr
	} else if isPart {
		if err := rejectSubPartitioning(mgr, partMeta); err != nil {
			return false, err
		}
		for _, child := range partMeta.Children {
			ok, cErr := txParentRowExists(ctx, mgr, tx, stagedTemplateJSON, child.Name, refCols, vals)
			if cErr != nil || ok {
				return ok, cErr
			}
		}
		return false, nil
	}
	refMeta, err := tx.Meta(refTable)
	if err != nil {
		return false, err
	}
	refSchema := refMeta.Options.RowSchema
	if refSchema == nil {
		return false, fmt.Errorf("treedb/sql: referenced table %q has no row schema", refTable)
	}
	// Fast O(1) point lookup when referencing the single PRIMARY KEY column or _id.
	if len(refCols) == 1 {
		rc := refCols[0]
		if rc == "_id" && vals[0].Kind == query.KindString {
			_, found, err := tx.GetInto(refTable, vals[0].Bytes, nil)
			return found, err
		}
		if pkCol, hasPK := rowSchemaPKCol(refSchema); hasPK && pkCol.Name == rc && refSchema.OrderedPrimaryKeyIDs {
			rv, err := queryValueToRowValue(vals[0], pkCol.Type)
			if err != nil {
				return false, nil
			}
			pkBytes, err := collections.EncodeRowPrimaryKeyID(pkCol, rv)
			if err != nil {
				return false, nil
			}
			_, found, err := tx.GetInto(refTable, pkBytes, nil)
			return found, err
		}
	}

	// General RYOW scan fallback for non-PK or composite referenced keys.
	refCol := openCollectionOptionalInTx(mgr, tx, refTable)
	refFmt := docFormatForTx(refCol, refMeta)
	found := false
	_, err = tx.Scan(refTable, math.MaxInt, func(rec collections.DocumentRecord) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		stagedRaw, hasStaged := lookupStagedTemplateJSON(stagedTemplateJSON, refTable, rec.ID)
		tuple, err := extractSchemaTupleFromTxDoc(refCol, refFmt, rec.Document, stagedRaw, hasStaged, rec.ID, refSchema)
		if err != nil {
			return false, err
		}
		refVals, hasNull := extractColsFromTuple(refSchema, tuple, refCols)
		if !hasNull && tuplesMatchOnCols(refVals, vals) {
			found = true
			return false, nil
		}
		return true, nil
	})
	return found, err
}

func listAllVisibleMetasInTx(mgr *collections.CollectionManager, tx *collections.Transaction) ([]collections.CollectionMeta, error) {
	base, err := mgr.ListCollections()
	if err != nil {
		return nil, err
	}
	byName := make(map[string]collections.CollectionMeta, len(base))
	for _, m := range base {
		if isReservedInternalCollection(m.Name) {
			continue
		}
		byName[m.Name] = m
	}
	if tx != nil && tx.HasStagedDDL() {
		for _, st := range tx.StagedDDLCollections() {
			if st.StagedDropped {
				delete(byName, st.Name)
				continue
			}
			byName[st.Name] = st.Meta
		}
	}
	out := make([]collections.CollectionMeta, 0, len(byName))
	for _, m := range byName {
		out = append(out, m)
	}
	slices.SortFunc(out, func(a, b collections.CollectionMeta) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out, nil
}

func listReferencingFKsInTx(mgr *collections.CollectionManager, tx *collections.Transaction, parentTable string) ([]referencingFK, error) {
	metas, err := listAllVisibleMetasInTx(mgr, tx)
	if err != nil {
		return nil, err
	}
	var out []referencingFK
	for _, m := range metas {
		if m.Options.RowSchema == nil || len(m.Options.RowSchema.ForeignKeys) == 0 {
			continue
		}
		for _, fk := range m.Options.RowSchema.ForeignKeys {
			if fk.RefTable == parentTable {
				out = append(out, referencingFK{
					childTable: m.Name,
					childMeta:  m,
					fk:         fk,
				})
			}
		}
	}
	return out, nil
}

// checkNoIncomingForeignKeysInTx rejects DROP TABLE / TRUNCATE TABLE when any
// other live table declares a FOREIGN KEY referencing targetTable.
// Self-referencing foreign keys (childTable == targetTable) are ignored.
func checkNoIncomingForeignKeysInTx(mgr *collections.CollectionManager, tx *collections.Transaction, targetTable, op string) error {
	refs, err := listReferencingFKsInTx(mgr, tx, targetTable)
	if err != nil {
		return err
	}
	for _, ref := range refs {
		if ref.childTable == targetTable {
			continue
		}
		return fmt.Errorf("%w %q: cannot %s table %q because table %q references it", ErrForeignKeyViolation, ref.fk.Name, op, targetTable, ref.childTable)
	}
	return nil
}

// checkColumnNotReferencedByIncomingFKInTx rejects dropping colName from
// targetTable when another live table declares a FOREIGN KEY referencing it.
func checkColumnNotReferencedByIncomingFKInTx(mgr *collections.CollectionManager, tx *collections.Transaction, targetTable, colName string) error {
	refs, err := listReferencingFKsInTx(mgr, tx, targetTable)
	if err != nil {
		return err
	}
	for _, ref := range refs {
		if ref.childTable == targetTable {
			continue
		}
		for _, rc := range ref.fk.RefColumns {
			if rc == colName {
				return fmt.Errorf("%w %q: cannot drop column %q of table %q because table %q references it", ErrForeignKeyViolation, ref.fk.Name, colName, targetTable, ref.childTable)
			}
		}
	}
	return nil
}

func (c *sqlConn) isFKDeferred(fk collections.RowForeignKeyConstraint) bool {
	if !fk.Deferrable || c.inAutocommitConstraintTx {
		return false
	}
	if c.txConstraintMode != nil {
		if d, ok := c.txConstraintMode[fk.Name]; ok {
			return d
		}
	}
	if c.txConstraintAllDeferred != nil {
		return *c.txConstraintAllDeferred
	}
	return fk.InitiallyDeferred
}

func (c *sqlConn) addDeferredFKCheck(childTable, constraintName string) {
	for _, existing := range c.txDeferredFKChecks {
		if existing.childTable == childTable && existing.constraintName == constraintName {
			return
		}
	}
	c.txDeferredFKChecks = append(c.txDeferredFKChecks, deferredFKCheck{
		childTable:     childTable,
		constraintName: constraintName,
	})
}

func (c *sqlConn) validateChildFKsOnTupleInTx(
	ctx context.Context,
	tx *collections.Transaction,
	childTable string,
	schema *collections.RowSchema,
	tuple []query.Value,
) error {
	if schema == nil || len(schema.ForeignKeys) == 0 {
		return nil
	}
	for _, fk := range schema.ForeignKeys {
		vals, hasNull := extractColsFromTuple(schema, tuple, fk.Columns)
		if hasNull {
			continue // MATCH SIMPLE: any NULL column satisfies FK
		}
		exists, err := txParentRowExists(ctx, c.connector.mgr, tx, c.stagedTemplateJSON, fk.RefTable, fk.RefColumns, vals)
		if err != nil {
			return err
		}
		if exists {
			continue
		}
		if c.isFKDeferred(fk) {
			c.addDeferredFKCheck(childTable, fk.Name)
			continue
		}
		return fmt.Errorf("%w %q on table %q: key is not present in table %q", ErrForeignKeyViolation, fk.Name, childTable, fk.RefTable)
	}
	return nil
}

func (c *sqlConn) validateDeferredFKChecksInTx(ctx context.Context, tx *collections.Transaction, filterNames map[string]bool) error {
	if len(c.txDeferredFKChecks) == 0 {
		return nil
	}
	var remaining []deferredFKCheck
	for _, item := range c.txDeferredFKChecks {
		if filterNames != nil && !filterNames[item.constraintName] {
			remaining = append(remaining, item)
			continue
		}
		meta, err := tx.Meta(item.childTable)
		if err != nil {
			if errors.Is(err, collections.ErrCollectionNotFound) {
				continue // table was dropped inside the transaction
			}
			return err
		}
		schema := meta.Options.RowSchema
		if schema == nil {
			continue
		}
		var targetFK *collections.RowForeignKeyConstraint
		for i := range schema.ForeignKeys {
			if schema.ForeignKeys[i].Name == item.constraintName {
				targetFK = &schema.ForeignKeys[i]
				break
			}
		}
		if targetFK == nil {
			continue // constraint was dropped inside the transaction
		}
		col := openCollectionOptionalInTx(c.connector.mgr, tx, item.childTable)
		format := docFormatForTx(col, meta)
		var pendingVals [][]query.Value
		_, scanErr := tx.Scan(item.childTable, math.MaxInt, func(rec collections.DocumentRecord) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			stagedRaw, hasStaged := lookupStagedTemplateJSON(c.stagedTemplateJSON, item.childTable, rec.ID)
			tuple, err := extractSchemaTupleFromTxDoc(col, format, rec.Document, stagedRaw, hasStaged, rec.ID, schema)
			if err != nil {
				return false, err
			}
			vals, hasNull := extractColsFromTuple(schema, tuple, targetFK.Columns)
			if hasNull {
				return true, nil
			}
			pendingVals = append(pendingVals, vals)
			return true, nil
		})
		if scanErr != nil {
			return scanErr
		}
		for _, vals := range pendingVals {
			exists, err := txParentRowExists(ctx, c.connector.mgr, tx, c.stagedTemplateJSON, targetFK.RefTable, targetFK.RefColumns, vals)
			if err != nil {
				return err
			}
			if !exists {
				return fmt.Errorf("%w %q on table %q: key is not present in table %q", ErrForeignKeyViolation, targetFK.Name, item.childTable, targetFK.RefTable)
			}
		}
	}
	c.txDeferredFKChecks = remaining
	return nil
}

func (c *sqlConn) enforceParentDeleteFKsInTx(
	ctx context.Context,
	tx *collections.Transaction,
	parentTable string,
	parentSchema *collections.RowSchema,
	deletedTuples [][]query.Value,
	visited map[string]map[string]struct{},
) error {
	if parentSchema == nil || len(deletedTuples) == 0 {
		return nil
	}
	refs, err := listReferencingFKsInTx(c.connector.mgr, tx, parentTable)
	if err != nil {
		return err
	}
	if len(refs) == 0 {
		return nil
	}
	if visited == nil {
		visited = make(map[string]map[string]struct{})
	}
	for _, ref := range refs {
		// Collect deleted parent key tuples that no longer exist in parentTable.
		var missingParentKeys [][]query.Value
		for _, pTuple := range deletedTuples {
			pVals, hasNull := extractColsFromTuple(parentSchema, pTuple, ref.fk.RefColumns)
			if hasNull {
				continue
			}
			stillExists, err := txParentRowExists(ctx, c.connector.mgr, tx, c.stagedTemplateJSON, parentTable, ref.fk.RefColumns, pVals)
			if err != nil {
				return err
			}
			if !stillExists {
				missingParentKeys = append(missingParentKeys, pVals)
			}
		}
		if len(missingParentKeys) == 0 {
			continue
		}

		childSchema := ref.childMeta.Options.RowSchema
		childCol := openCollectionOptionalInTx(c.connector.mgr, tx, ref.childTable)
		childFmt := docFormatForTx(childCol, ref.childMeta)

		type matchedChild struct {
			id    []byte
			tuple []query.Value
		}
		var matches []matchedChild
		_, scanErr := tx.Scan(ref.childTable, math.MaxInt, func(rec collections.DocumentRecord) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if vtbl := visited[ref.childTable]; vtbl != nil {
				if _, seen := vtbl[string(rec.ID)]; seen {
					return true, nil
				}
			}
			stagedRaw, hasStaged := lookupStagedTemplateJSON(c.stagedTemplateJSON, ref.childTable, rec.ID)
			tuple, err := extractSchemaTupleFromTxDoc(childCol, childFmt, rec.Document, stagedRaw, hasStaged, rec.ID, childSchema)
			if err != nil {
				return false, err
			}
			cVals, hasNull := extractColsFromTuple(childSchema, tuple, ref.fk.Columns)
			if hasNull {
				return true, nil
			}
			for _, pk := range missingParentKeys {
				if tuplesMatchOnCols(cVals, pk) {
					matches = append(matches, matchedChild{
						id:    append([]byte(nil), rec.ID...),
						tuple: tuple,
					})
					break
				}
			}
			return true, nil
		})
		if scanErr != nil {
			return scanErr
		}
		if len(matches) == 0 {
			continue
		}

		switch ref.fk.OnDelete {
		case "", "NO ACTION":
			if c.isFKDeferred(ref.fk) {
				c.addDeferredFKCheck(ref.childTable, ref.fk.Name)
				continue
			}
			return fmt.Errorf("%w %q on table %q: key is still referenced from table %q", ErrForeignKeyViolation, ref.fk.Name, parentTable, ref.childTable)
		case "RESTRICT":
			// RESTRICT is never deferrable.
			return fmt.Errorf("%w %q on table %q: key is still referenced from table %q", ErrForeignKeyViolation, ref.fk.Name, parentTable, ref.childTable)
		case "CASCADE":
			if visited[ref.childTable] == nil {
				visited[ref.childTable] = make(map[string]struct{}, len(matches))
			}
			var cascadedTuples [][]query.Value
			for _, m := range matches {
				if _, seen := visited[ref.childTable][string(m.id)]; seen {
					continue
				}
				visited[ref.childTable][string(m.id)] = struct{}{}
				deleted, err := tx.Delete(ref.childTable, m.id)
				if err != nil {
					return err
				}
				if deleted {
					deleteStagedTemplateJSON(c.stagedTemplateJSON, ref.childTable, m.id)
					cascadedTuples = append(cascadedTuples, m.tuple)
				}
			}
			if len(cascadedTuples) > 0 {
				if err := c.enforceParentDeleteFKsInTx(ctx, tx, ref.childTable, childSchema, cascadedTuples, visited); err != nil {
					return err
				}
			}
		case "SET NULL":
			var changes []parentRowChange
			for _, m := range matches {
				newTuple := slices.Clone(m.tuple)
				for _, colName := range ref.fk.Columns {
					for ci, sc := range childSchema.Columns {
						if sc.Name == colName {
							if !sc.Nullable {
								return fmt.Errorf("collections: row_schema column %q is NOT NULL", sc.Name)
							}
							newTuple[ci] = query.NullValue()
							break
						}
					}
				}
				if err := recomputeGeneratedColsOnTuple(ctx, c.connector.mgr, ref.childTable, childSchema, m.id, newTuple); err != nil {
					return err
				}
				if err := validateCheckConstraintsOnTuple(ref.childTable, childSchema, newTuple); err != nil {
					return err
				}
				if err := c.replaceRowTupleInTx(tx, ref.childTable, childSchema, childFmt, m.id, newTuple); err != nil {
					return err
				}
				if err := c.validateChildFKsOnTupleInTx(ctx, tx, ref.childTable, childSchema, newTuple); err != nil {
					return err
				}
				changes = append(changes, parentRowChange{oldTuple: m.tuple, newTuple: newTuple})
			}
			if len(changes) > 0 {
				if err := c.enforceParentUpdateFKsInTx(ctx, tx, ref.childTable, childSchema, changes, visited); err != nil {
					return err
				}
			}
		default:
			return fmt.Errorf("%w: unsupported ON DELETE action %q", ErrUnsupportedSQL, ref.fk.OnDelete)
		}
	}
	return nil
}

func (c *sqlConn) enforceParentUpdateFKsInTx(
	ctx context.Context,
	tx *collections.Transaction,
	parentTable string,
	parentSchema *collections.RowSchema,
	changes []parentRowChange,
	visited map[string]map[string]struct{},
) error {
	if parentSchema == nil || len(changes) == 0 {
		return nil
	}
	refs, err := listReferencingFKsInTx(c.connector.mgr, tx, parentTable)
	if err != nil {
		return err
	}
	if len(refs) == 0 {
		return nil
	}
	if visited == nil {
		visited = make(map[string]map[string]struct{})
	}
	for _, ref := range refs {
		type keyMapping struct {
			oldVals []query.Value
			newVals []query.Value
		}
		var mappings []keyMapping
		for _, ch := range changes {
			oldVals, oldNull := extractColsFromTuple(parentSchema, ch.oldTuple, ref.fk.RefColumns)
			if oldNull {
				continue
			}
			newVals, newNull := extractColsFromTuple(parentSchema, ch.newTuple, ref.fk.RefColumns)
			if !newNull && tuplesMatchOnCols(oldVals, newVals) {
				continue // referenced columns did not change
			}
			stillExists, err := txParentRowExists(ctx, c.connector.mgr, tx, c.stagedTemplateJSON, parentTable, ref.fk.RefColumns, oldVals)
			if err != nil {
				return err
			}
			if !stillExists {
				mappings = append(mappings, keyMapping{oldVals: oldVals, newVals: newVals})
			}
		}
		if len(mappings) == 0 {
			continue
		}

		childSchema := ref.childMeta.Options.RowSchema
		childCol := openCollectionOptionalInTx(c.connector.mgr, tx, ref.childTable)
		childFmt := docFormatForTx(childCol, ref.childMeta)

		type matchedChildUpdate struct {
			id      []byte
			tuple   []query.Value
			newVals []query.Value
		}
		var matches []matchedChildUpdate
		_, scanErr := tx.Scan(ref.childTable, math.MaxInt, func(rec collections.DocumentRecord) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if vtbl := visited[ref.childTable]; vtbl != nil {
				if _, seen := vtbl[string(rec.ID)]; seen {
					return true, nil
				}
			}
			stagedRaw, hasStaged := lookupStagedTemplateJSON(c.stagedTemplateJSON, ref.childTable, rec.ID)
			tuple, err := extractSchemaTupleFromTxDoc(childCol, childFmt, rec.Document, stagedRaw, hasStaged, rec.ID, childSchema)
			if err != nil {
				return false, err
			}
			cVals, hasNull := extractColsFromTuple(childSchema, tuple, ref.fk.Columns)
			if hasNull {
				return true, nil
			}
			for _, m := range mappings {
				if tuplesMatchOnCols(cVals, m.oldVals) {
					matches = append(matches, matchedChildUpdate{
						id:      append([]byte(nil), rec.ID...),
						tuple:   tuple,
						newVals: m.newVals,
					})
					break
				}
			}
			return true, nil
		})
		if scanErr != nil {
			return scanErr
		}
		if len(matches) == 0 {
			continue
		}

		switch ref.fk.OnUpdate {
		case "", "NO ACTION":
			if c.isFKDeferred(ref.fk) {
				c.addDeferredFKCheck(ref.childTable, ref.fk.Name)
				continue
			}
			return fmt.Errorf("%w %q on table %q: key is still referenced from table %q", ErrForeignKeyViolation, ref.fk.Name, parentTable, ref.childTable)
		case "RESTRICT":
			return fmt.Errorf("%w %q on table %q: key is still referenced from table %q", ErrForeignKeyViolation, ref.fk.Name, parentTable, ref.childTable)
		case "CASCADE":
			if visited[ref.childTable] == nil {
				visited[ref.childTable] = make(map[string]struct{}, len(matches))
			}
			var childChanges []parentRowChange
			for _, m := range matches {
				if _, seen := visited[ref.childTable][string(m.id)]; seen {
					continue
				}
				visited[ref.childTable][string(m.id)] = struct{}{}
				newTuple := slices.Clone(m.tuple)
				for idx, colName := range ref.fk.Columns {
					for ci, sc := range childSchema.Columns {
						if sc.Name == colName {
							if sc.PrimaryKey {
								return fmt.Errorf("%w: ON UPDATE CASCADE into PRIMARY KEY column %q is not supported", ErrUnsupportedSQL, sc.Name)
							}
							if m.newVals[idx].IsNullOrMissing() && !sc.Nullable {
								return fmt.Errorf("collections: row_schema column %q is NOT NULL", sc.Name)
							}
							newTuple[ci] = m.newVals[idx]
							break
						}
					}
				}
				if err := recomputeGeneratedColsOnTuple(ctx, c.connector.mgr, ref.childTable, childSchema, m.id, newTuple); err != nil {
					return err
				}
				if err := validateCheckConstraintsOnTuple(ref.childTable, childSchema, newTuple); err != nil {
					return err
				}
				if err := c.replaceRowTupleInTx(tx, ref.childTable, childSchema, childFmt, m.id, newTuple); err != nil {
					return err
				}
				if err := c.validateChildFKsOnTupleInTx(ctx, tx, ref.childTable, childSchema, newTuple); err != nil {
					return err
				}
				childChanges = append(childChanges, parentRowChange{oldTuple: m.tuple, newTuple: newTuple})
			}
			if len(childChanges) > 0 {
				if err := c.enforceParentUpdateFKsInTx(ctx, tx, ref.childTable, childSchema, childChanges, visited); err != nil {
					return err
				}
			}
		case "SET NULL":
			if visited[ref.childTable] == nil {
				visited[ref.childTable] = make(map[string]struct{}, len(matches))
			}
			var childChanges []parentRowChange
			for _, m := range matches {
				if _, seen := visited[ref.childTable][string(m.id)]; seen {
					continue
				}
				visited[ref.childTable][string(m.id)] = struct{}{}
				newTuple := slices.Clone(m.tuple)
				for _, colName := range ref.fk.Columns {
					for ci, sc := range childSchema.Columns {
						if sc.Name == colName {
							if !sc.Nullable {
								return fmt.Errorf("collections: row_schema column %q is NOT NULL", sc.Name)
							}
							newTuple[ci] = query.NullValue()
							break
						}
					}
				}
				if err := recomputeGeneratedColsOnTuple(ctx, c.connector.mgr, ref.childTable, childSchema, m.id, newTuple); err != nil {
					return err
				}
				if err := validateCheckConstraintsOnTuple(ref.childTable, childSchema, newTuple); err != nil {
					return err
				}
				if err := c.replaceRowTupleInTx(tx, ref.childTable, childSchema, childFmt, m.id, newTuple); err != nil {
					return err
				}
				if err := c.validateChildFKsOnTupleInTx(ctx, tx, ref.childTable, childSchema, newTuple); err != nil {
					return err
				}
				childChanges = append(childChanges, parentRowChange{oldTuple: m.tuple, newTuple: newTuple})
			}
			if len(childChanges) > 0 {
				if err := c.enforceParentUpdateFKsInTx(ctx, tx, ref.childTable, childSchema, childChanges, visited); err != nil {
					return err
				}
			}
		default:
			return fmt.Errorf("%w: unsupported ON UPDATE action %q", ErrUnsupportedSQL, ref.fk.OnUpdate)
		}
	}
	return nil
}

func (c *sqlConn) replaceRowTupleInTx(
	tx *collections.Transaction,
	table string,
	schema *collections.RowSchema,
	format collections.DocumentFormat,
	id []byte,
	tuple []query.Value,
) error {
	rvRow := make([]collections.RowValue, len(schema.Columns))
	for i, sc := range schema.Columns {
		rv, err := queryValueToRowValueForCol(tuple[i], sc)
		if err != nil {
			return err
		}
		if rv.IsNull && !sc.Nullable {
			return fmt.Errorf("collections: row_schema column %q is NOT NULL", sc.Name)
		}
		rvRow[i] = rv
	}
	docs, rawJSONs, err := encodeRowSchemaValuesForTx(schema, [][]collections.RowValue{rvRow}, format)
	if err != nil {
		return err
	}
	if _, err := tx.Replace(table, id, docs[0]); err != nil {
		return err
	}
	if format == collections.DocumentFormatTemplateV1 && len(rawJSONs) > 0 {
		setStagedTemplateJSON(&c.stagedTemplateJSON, table, id, rawJSONs[0])
	}
	return nil
}

// execSetConstraints handles SET CONSTRAINTS { ALL | name [, ...] } { DEFERRED | IMMEDIATE }.
func (c *sqlConn) execSetConstraints(ctx context.Context, stmt *SetConstraintsStmt) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !stmt.All {
		metas, err := listAllVisibleMetasInTx(c.connector.mgr, c.activeTx)
		if err != nil {
			return nil, err
		}
		for _, name := range stmt.Names {
			found := false
			deferrable := false
			for _, m := range metas {
				if m.Options.RowSchema == nil {
					continue
				}
				for _, fk := range m.Options.RowSchema.ForeignKeys {
					if fk.Name == name {
						found = true
						if fk.Deferrable {
							deferrable = true
						}
					}
				}
				for _, cc := range m.Options.RowSchema.CheckConstraints {
					if cc.Name == name {
						found = true
					}
				}
			}
			if !found {
				return nil, fmt.Errorf("treedb/sql: constraint %q does not exist", name)
			}
			if stmt.Deferred && !deferrable {
				return nil, fmt.Errorf("treedb/sql: constraint %q is not deferrable", name)
			}
		}
	}
	if c.activeTx == nil {
		// Outside a transaction, SET CONSTRAINTS is a no-op per PostgreSQL semantics.
		return driver.RowsAffected(0), nil
	}
	if stmt.All {
		if !stmt.Deferred {
			if err := c.validateDeferredFKChecksInTx(ctx, c.activeTx, nil); err != nil {
				return nil, err
			}
		}
		v := stmt.Deferred
		c.txConstraintAllDeferred = &v
		c.txConstraintMode = nil
		return driver.RowsAffected(0), nil
	}
	filterNames := make(map[string]bool, len(stmt.Names))
	for _, name := range stmt.Names {
		filterNames[name] = true
	}
	if !stmt.Deferred {
		if err := c.validateDeferredFKChecksInTx(ctx, c.activeTx, filterNames); err != nil {
			return nil, err
		}
	}
	if c.txConstraintMode == nil {
		c.txConstraintMode = make(map[string]bool, len(stmt.Names))
	}
	for _, name := range stmt.Names {
		c.txConstraintMode[name] = stmt.Deferred
	}
	return driver.RowsAffected(0), nil
}

// tableInvolvesConstraints reports whether a DML statement on tableName must
// run through the constraint-enforcing transactional path.
func (c *sqlConn) tableInvolvesConstraints(tableName string, checkIncoming bool) bool {
	if c == nil || c.connector == nil || c.connector.mgr == nil || tableName == "" {
		return false
	}
	if col, err := c.connector.mgr.OpenCollection(tableName); err == nil {
		meta := col.Meta()
		if meta.Options.RowSchema != nil {
			if len(meta.Options.RowSchema.CheckConstraints) > 0 || len(meta.Options.RowSchema.ForeignKeys) > 0 {
				return true
			}
		}
	}
	if checkIncoming {
		if metas, err := c.connector.mgr.ListCollections(); err == nil {
			for _, m := range metas {
				if m.Options.RowSchema == nil {
					continue
				}
				for _, fk := range m.Options.RowSchema.ForeignKeys {
					if fk.RefTable == tableName {
						return true
					}
				}
			}
		}
	}
	return false
}

// execAutocommitInConstraintTx wraps a single autocommit DML statement in an
// internal MVCC transaction so CHECK/FK validation and CASCADE/SET NULL actions
// are 100% atomic.
func (c *sqlConn) execAutocommitInConstraintTx(ctx context.Context, fn func() (driver.Result, error)) (driver.Result, error) {
	tx, err := c.connector.mgr.BeginTransaction()
	if err != nil {
		return nil, err
	}
	c.activeTx = tx
	c.inAutocommitConstraintTx = true
	res, err := fn()
	if err != nil {
		c.inAutocommitConstraintTx = false
		_ = c.abortActiveTx()
		return nil, err
	}
	c.inAutocommitConstraintTx = false
	if commitErr := c.commitActiveTx(ctx, tx); commitErr != nil {
		return nil, commitErr
	}
	return res, nil
}

func (c *sqlConn) execAutocommitQueryInConstraintTx(ctx context.Context, fn func() (driver.Rows, error)) (driver.Rows, error) {
	tx, err := c.connector.mgr.BeginTransaction()
	if err != nil {
		return nil, err
	}
	c.activeTx = tx
	c.inAutocommitConstraintTx = true
	rows, err := fn()
	if err != nil {
		c.inAutocommitConstraintTx = false
		_ = c.abortActiveTx()
		return nil, err
	}
	c.inAutocommitConstraintTx = false
	if commitErr := c.commitActiveTx(ctx, tx); commitErr != nil {
		if rows != nil {
			_ = rows.Close()
		}
		return nil, commitErr
	}
	return rows, nil
}

// withStmtSavepoint runs fn inside an internal savepoint on c.activeTx so that
// any mid-statement constraint violation rolls back ONLY the failing statement
// without disturbing earlier mutations in the enclosing transaction.
func (c *sqlConn) withStmtSavepoint(fn func() error) error {
	if c == nil || c.activeTx == nil {
		return fn()
	}
	spName := fmt.Sprintf("__treedb_stmt_%d", stmtSavepointSeq.Add(1))
	if err := c.activeTx.Savepoint(spName); err != nil {
		return fn()
	}
	savedStaged := cloneStagedTemplateJSON(c.stagedTemplateJSON)
	savedDeferredLen := len(c.txDeferredFKChecks)
	err := fn()
	if err != nil {
		_ = c.activeTx.RollbackToSavepoint(spName)
		_ = c.activeTx.ReleaseSavepoint(spName)
		c.stagedTemplateJSON = savedStaged
		if savedDeferredLen <= len(c.txDeferredFKChecks) {
			c.txDeferredFKChecks = c.txDeferredFKChecks[:savedDeferredLen]
		}
		return err
	}
	_ = c.activeTx.ReleaseSavepoint(spName)
	return nil
}

func (c *sqlConn) tableHasConstraintsInTx(tx *collections.Transaction, tableName string, checkIncoming bool) bool {
	if tx == nil || tableName == "" {
		return false
	}
	if meta, err := tx.Meta(tableName); err == nil && meta.Options.RowSchema != nil {
		if len(meta.Options.RowSchema.CheckConstraints) > 0 || len(meta.Options.RowSchema.ForeignKeys) > 0 {
			return true
		}
	}
	if checkIncoming {
		if refs, err := listReferencingFKsInTx(c.connector.mgr, tx, tableName); err == nil && len(refs) > 0 {
			return true
		}
	}
	return false
}
