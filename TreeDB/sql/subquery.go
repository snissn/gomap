package sql

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
	"go.mongodb.org/mongo-driver/v2/bson"
)

const defaultExtendedMaxMemoryBytes int64 = 64 << 20

type memBudget struct {
	used           int64
	limit          int64
	maxResultBytes int64
}

func newMemBudget(opts query.QueryOptions) *memBudget {
	limit := opts.MaxMemoryBytes
	if limit <= 0 {
		limit = defaultExtendedMaxMemoryBytes
	}
	return &memBudget{
		limit:          limit,
		maxResultBytes: opts.MaxResultBytes,
	}
}

func estimateValueBytes(v query.Value) int64 {
	base := int64(unsafe.Sizeof(query.Value{}))
	switch v.Kind {
	case query.KindString, query.KindBytes:
		return base + int64(len(v.Bytes))
	case query.KindArray, query.KindObject:
		n := int64(base)
		for _, e := range v.Elems {
			n += estimateValueBytes(e)
		}
		return n
	default:
		return base
	}
}

func estimateRowBytes(vals []query.Value) int64 {
	var delta int64 = 24
	for _, v := range vals {
		delta += estimateValueBytes(v)
	}
	return delta
}

func (b *memBudget) addBytes(delta int64) error {
	if b == nil || b.limit <= 0 {
		return nil
	}
	b.used += delta
	if b.used > b.limit {
		return fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, b.used, b.limit)
	}
	return nil
}

func (b *memBudget) addValues(vals []query.Value) error {
	if b == nil || b.limit <= 0 {
		return nil
	}
	return b.addBytes(estimateRowBytes(vals))
}

func (b *memBudget) checkResultRows(rows [][]query.Value) error {
	if b == nil || b.maxResultBytes <= 0 {
		return nil
	}
	var total int64
	for _, row := range rows {
		total += estimateRowBytes(row)
		if total > b.maxResultBytes {
			return fmt.Errorf("%w: query result limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, total, b.maxResultBytes)
		}
	}
	return nil
}

// memTable is a bounded in-memory relational table used for CTEs, derived tables,
// views, subqueries, RIGHT/FULL joins, and window function evaluation.
type memTable struct {
	columns       []string
	hidden        []bool          // optional per-column flag; hidden columns are omitted from SELECT *
	asPGArrayCols []bool          // optional per-column flag; columns backed by SQL array types format in PG array text
	asJSONBCols   []bool          // optional per-column flag; columns backed by JSONB expressions/columns
	colIndex      map[string]int  // maps column names and alias.col names -> slot index
	rootAliases   map[string]bool // table names/aliases that act as JSON document roots (e.g. t->'x')
	databaseName  string
	sessionLookup func(string) (string, bool)
	rows          [][]query.Value
}

func (t *memTable) isHidden(colIdx int) bool {
	return colIdx >= 0 && colIdx < len(t.hidden) && t.hidden[colIdx]
}

func (t *memTable) isPGArray(colIdx int) bool {
	return colIdx >= 0 && colIdx < len(t.asPGArrayCols) && t.asPGArrayCols[colIdx]
}

func (t *memTable) isJSONB(colIdx int) bool {
	return colIdx >= 0 && colIdx < len(t.asJSONBCols) && t.asJSONBCols[colIdx]
}

func (t *memTable) lookupColumnType(id *IdentExpr) (collections.RowColumnType, bool, bool) {
	if t == nil || id == nil {
		return "", false, false
	}
	slot, subPath, ok := t.resolvePath(id.Path())
	if !ok || subPath != "" {
		return "", false, false
	}
	if t.isJSONB(slot) {
		return collections.RowColJSON, false, true
	}
	if t.isPGArray(slot) {
		return collections.RowColJSON, true, true
	}
	return "", false, false
}

func markMemTableJSONBCols(tbl *memTable, schema *collections.RowSchema) {
	if tbl == nil || schema == nil {
		return
	}
	for i, cn := range tbl.columns {
		if rowSchemaHasJSONBCol(schema, cn) {
			markAsPGArrayCol(&tbl.asJSONBCols, i)
		}
	}
}

func newMemTable(cols []string) *memTable {
	idx := make(map[string]int, len(cols)*2)
	for i, c := range cols {
		if _, exists := idx[c]; !exists {
			idx[c] = i
		}
	}
	return &memTable{
		columns:  cols,
		colIndex: idx,
	}
}

func (t *memTable) cloneWithAlias(alias, tableName string) *memTable {
	idx := make(map[string]int, len(t.columns)*3)
	for i, c := range t.columns {
		if _, exists := idx[c]; !exists {
			idx[c] = i
		}
		if alias != "" {
			if _, exists := idx[alias+"."+c]; !exists {
				idx[alias+"."+c] = i
			}
		}
		if tableName != "" && tableName != alias {
			if _, exists := idx[tableName+"."+c]; !exists {
				idx[tableName+"."+c] = i
			}
		}
	}
	var roots map[string]bool
	if alias != "" || tableName != "" {
		roots = make(map[string]bool, 2)
		if alias != "" {
			roots[alias] = true
		}
		if tableName != "" {
			roots[tableName] = true
		}
	}
	return &memTable{
		columns:       t.columns,
		hidden:        t.hidden,
		asPGArrayCols: t.asPGArrayCols,
		asJSONBCols:   t.asJSONBCols,
		colIndex:      idx,
		rootAliases:   roots,
		databaseName:  t.databaseName,
		sessionLookup: t.sessionLookup,
		rows:          t.rows,
	}
}

// normalizeDerivedMemTable normalizes unaliased qualified identifier projections
// (e.g. SELECT t.id FROM t) to their unqualified column names (id) when building
// derived-table, CTE, or view output schemas so outer references like d.id resolve.
func normalizeDerivedMemTable(tbl *memTable, stmt *SelectStmt) *memTable {
	if tbl == nil || stmt == nil || len(tbl.columns) == 0 || len(stmt.Select) == 0 {
		return tbl
	}
	starCount := 0
	starIdx := -1
	for i, item := range stmt.Select {
		if item.Star {
			starCount++
			starIdx = i
		}
	}
	var cols []string
	normalizeItem := func(colIdx int, item SelectItem) {
		if item.Star || item.Alias != "" || colIdx < 0 || colIdx >= len(tbl.columns) {
			return
		}
		id, ok := item.Expr.(*IdentExpr)
		if !ok || len(id.Parts) <= 1 {
			return
		}
		shortName := id.Parts[len(id.Parts)-1]
		if tbl.columns[colIdx] == shortName {
			return
		}
		if cols == nil {
			cols = make([]string, len(tbl.columns))
			copy(cols, tbl.columns)
		}
		cols[colIdx] = shortName
	}
	if starCount == 0 && len(stmt.Select) == len(tbl.columns) {
		for i, item := range stmt.Select {
			normalizeItem(i, item)
		}
	} else if starCount == 1 && len(tbl.columns) >= len(stmt.Select)-1 {
		for i := 0; i < starIdx; i++ {
			normalizeItem(i, stmt.Select[i])
		}
		afterCount := len(stmt.Select) - 1 - starIdx
		baseIdx := len(tbl.columns) - afterCount
		for k := 0; k < afterCount; k++ {
			normalizeItem(baseIdx+k, stmt.Select[starIdx+1+k])
		}
	}
	if cols == nil {
		return tbl
	}
	out := newMemTable(cols)
	out.hidden = tbl.hidden
	out.asPGArrayCols = tbl.asPGArrayCols
	out.asJSONBCols = tbl.asJSONBCols
	out.rootAliases = tbl.rootAliases
	out.rows = tbl.rows
	return out
}

func (t *memTable) resolvePath(path string) (slot int, subPath string, ok bool) {
	if slot, exists := t.colIndex[path]; exists {
		return slot, "", true
	}
	if !strings.ContainsRune(path, '.') {
		return -1, "", false
	}
	if len(path) > 7 && strings.EqualFold(path[:7], "public.") && !t.rootAliases[path[:6]] && !t.rootAliases["public"] {
		if s, sp, found := t.resolvePath(path[7:]); found {
			return s, sp, true
		}
	}
	parts := strings.Split(path, ".")
	if len(parts) > 2 {
		if slot, exists := t.colIndex[parts[0]+"."+parts[1]]; exists {
			return slot, strings.Join(parts[2:], "."), true
		}
	}
	// If parts[0] names a table/join source alias, only resolve fields belonging
	// to that source (qualified colIndex entries checked above, or its _doc slot
	// if present). Never fall back to an unqualified column from another source.
	if t.rootAliases[parts[0]] {
		if docSlot, exists := t.colIndex[parts[0]+"._doc"]; exists {
			return docSlot, strings.Join(parts[1:], "."), true
		}
		return -1, "", false
	}
	if slot, exists := t.colIndex[parts[0]]; exists {
		return slot, strings.Join(parts[1:], "."), true
	}
	return -1, "", false
}

func (t *memTable) resolveSlot(path string) int {
	slot, subPath, ok := t.resolvePath(path)
	if ok && subPath == "" {
		return slot
	}
	return -1
}

type memTableRows struct {
	cols          []string
	rows          [][]query.Value
	asPGArrayCols []bool
	pos           int
}

func (r *memTableRows) Columns() []string { return r.cols }
func (r *memTableRows) Close() error {
	r.rows = nil
	return nil
}
func (r *memTableRows) Next(dest []driver.Value) error {
	if r.pos >= len(r.rows) {
		return io.EOF
	}
	row := r.rows[r.pos]
	r.pos++
	for i := range dest {
		if i >= len(row) {
			dest[i] = nil
			continue
		}
		var (
			dv  driver.Value
			err error
		)
		if i < len(r.asPGArrayCols) && r.asPGArrayCols[i] {
			dv, err = queryValueToPGArrayDriverValue(row[i])
		} else {
			dv, err = queryValueToDriverValue(row[i])
		}
		if err != nil {
			return err
		}
		dest[i] = dv
	}
	return nil
}

// --- Internal resolved subquery AST nodes (never produced by parser) ---

type resolvedInSubqueryExpr struct {
	Child   Expr
	Values  []query.Value
	HasNull bool
	Negated bool
}

func (*resolvedInSubqueryExpr) exprNode() {}

type resolvedExistsExpr struct {
	OuterExprs []Expr
	KeySet     map[uint64][][]query.Value
	Negated    bool
}

func (*resolvedExistsExpr) exprNode() {}

// --- Extended SELECT Executor ---

// extendedTableLoader loads a collection into a memTable using an alternative
// execution context (e.g. an active MVCC transaction's RYOW snapshot).
type extendedTableLoader func(ctx context.Context, col *collections.Collection, name, alias string, budget *memBudget) (*memTable, error)

type extendedExecCtx struct {
	ctx          context.Context
	mgr          *collections.CollectionManager
	params       []ParamValue
	qParams      []query.Value
	opts         query.QueryOptions
	budget       *memBudget
	ctes         map[string]*memTable
	visitedViews map[string]bool
	loadTable    extendedTableLoader
}

type outerScope struct {
	aliases map[string]bool
	columns map[string]bool
}

func execExtendedSelect(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *SelectStmt,
	params []ParamValue,
	opts query.QueryOptions,
) (driver.Rows, error) {
	return execExtendedSelectWithLoader(ctx, mgr, stmt, params, opts, nil)
}

func execExtendedSelectWithLoader(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *SelectStmt,
	params []ParamValue,
	opts query.QueryOptions,
	loadTable extendedTableLoader,
) (driver.Rows, error) {
	if stmt.Explain && (stmt.ExplainOpts == nil || !stmt.ExplainOpts.Analyze) {
		plan := query.ExplainPlan{
			Engine: collections.EngineDefault,
			Route:  "sql_extended",
			Notes:  []string{"executed via TreeDB/sql extended executor (CTE/subquery/window/view/outer-join)"},
		}
		return &explainRows{plan: plan}, nil
	}
	start := time.Now()
	qParams := make([]query.Value, len(params))
	for i, p := range params {
		if p.IsVec {
			qParams[i] = query.NullValue()
		} else {
			qParams[i] = p.Val
		}
	}
	ec := &extendedExecCtx{
		ctx:          ctx,
		mgr:          mgr,
		params:       params,
		qParams:      qParams,
		opts:         opts,
		budget:       newMemBudget(opts),
		ctes:         make(map[string]*memTable),
		visitedViews: make(map[string]bool),
		loadTable:    loadTable,
	}
	tbl, err := ec.evalSelect(stmt, nil)
	if err != nil {
		return nil, err
	}
	if stmt.Explain {
		plan := query.ExplainPlan{
			Engine: collections.EngineDefault,
			Route:  "sql_extended",
			Notes:  []string{"executed via TreeDB/sql extended executor (CTE/subquery/window/view/outer-join)"},
		}
		plan = appendExplainAnalyzeNotes(plan, stmt.ExplainOpts, len(tbl.rows), time.Since(start))
		return &explainRows{plan: plan}, nil
	}
	return &memTableRows{cols: tbl.columns, rows: tbl.rows, asPGArrayCols: tbl.asPGArrayCols}, nil
}

func postJoinUnnestResolvesToJoin(mgr *collections.CollectionManager, sel *SelectStmt, ctes map[string]*memTable) bool {
	if sel == nil || sel.Join == nil || sel.Unnest == nil || !sel.Unnest.AfterJoin || sel.Unnest.Path == "" {
		return false
	}
	root := sel.Unnest.Path
	if dot := strings.IndexByte(root, '.'); dot >= 0 {
		root = root[:dot]
	}
	if root == sel.From.Alias || root == sel.From.Name {
		return false
	}
	fromCols, fromKnown := collectTableRefColumns(sel.From, mgr, ctes)
	joinCols, joinKnown := collectTableRefColumns(TableRef{Name: sel.Join.Table, Alias: sel.Join.Alias}, mgr, ctes)
	return (fromKnown && !fromCols[root]) && (!joinKnown || joinCols[root])
}

func collectionDeclaredColumnNames(meta collections.CollectionMeta) []string {
	if rs := meta.Options.RowSchema; rs != nil && len(rs.Columns) > 0 {
		out := make([]string, len(rs.Columns))
		for i, c := range rs.Columns {
			out[i] = c.Name
		}
		return out
	}
	if layout, err := collections.ResolveTypedStorageLayout(meta); err == nil && layout.Enabled && len(layout.Fields) > 0 {
		out := make([]string, len(layout.Fields))
		for i, f := range layout.Fields {
			out[i] = f.Name
		}
		return out
	}
	return nil
}

func (ec *extendedExecCtx) evalSelect(stmt *SelectStmt, outer *outerScope) (*memTable, error) {
	if err := ec.ctx.Err(); err != nil {
		return nil, err
	}
	if stmt.recursive != nil {
		return ec.evalRecursiveCTE(stmt, outer)
	}
	if stmt.Values != nil {
		return ec.evalValuesList(stmt, outer)
	}

	// 1. Materialize CTEs sequentially in definition order.
	var prevCTEs map[string]*memTable
	if len(stmt.With) > 0 {
		prevCTEs = make(map[string]*memTable, len(ec.ctes))
		for k, v := range ec.ctes {
			prevCTEs[k] = v
		}
		defer func() { ec.ctes = prevCTEs }()

		for _, cte := range stmt.With {
			mat, err := ec.evalSelect(cte.Query, outer)
			if err != nil {
				return nil, err
			}
			if len(cte.Columns) > 0 {
				if len(cte.Columns) != len(mat.columns) {
					return nil, fmt.Errorf("%w: CTE %q declares %d columns, query produces %d", ErrSyntax, cte.Name, len(cte.Columns), len(mat.columns))
				}
				renamed := newMemTable(cte.Columns)
				renamed.asPGArrayCols = mat.asPGArrayCols
				renamed.asJSONBCols = mat.asJSONBCols
				renamed.rows = mat.rows
				mat = renamed
			} else {
				mat = normalizeDerivedMemTable(mat, cte.Query)
			}
			ec.ctes[cte.Name] = mat
		}
	}

	// Fast path: if this sub-SELECT has no extended features, no CTE reference,
	// no view reference, and a real collection, delegate directly to TreeDB/query!
	// Skip the native fast path for SELECT * over a RowSchema collection so
	// derived/subquery tables materialize every declared schema column rather
	// than collapsing to (_id, _doc).
	if ec.loadTable == nil && !stmt.HasExtended && stmt.From.Name != "" && stmt.From.Subquery == nil && (stmt.Join == nil || stmt.Join.Subquery == nil) {
		if _, isCTE := ec.ctes[stmt.From.Name]; !isCTE {
			hasStar := false
			for _, item := range stmt.Select {
				if item.Star {
					hasStar = true
					break
				}
			}
			joinIsCTEOrView := false
			joinHasRowSchema := false
			if stmt.Join != nil {
				if _, isCTE2 := ec.ctes[stmt.Join.Table]; isCTE2 {
					joinIsCTEOrView = true
				} else if jcol, err := ec.mgr.OpenCollection(stmt.Join.Table); errors.Is(err, collections.ErrCollectionNotFound) {
					joinIsCTEOrView = true
				} else if err == nil {
					jm := jcol.Meta()
					if len(collectionDeclaredColumnNames(jm)) > 0 {
						joinHasRowSchema = true
					}
				}
			}
			selIsPart, pErr := selectInvolvesPartitionedParent(ec.mgr, stmt)
			if pErr != nil {
				return nil, pErr
			}
			if !joinIsCTEOrView && !selIsPart && !postJoinUnnestResolvesToJoin(ec.mgr, stmt, ec.ctes) {
				col, err := ec.mgr.OpenCollection(stmt.From.Name)
				if err == nil {
					meta := col.Meta()
					fromHasRowSchema := len(collectionDeclaredColumnNames(meta)) > 0
					if !hasStar || (!fromHasRowSchema && !joinHasRowSchema) {
						return ec.evalNativeSelect(col, stmt)
					}
				} else if !errors.Is(err, collections.ErrCollectionNotFound) {
					return nil, err
				}
			}
		}
	}

	// 2. Build FROM source memTable.
	var src *memTable
	var err error
	primaryAlias := stmt.From.Alias
	if primaryAlias == "" {
		if stmt.From.TableFunc != nil {
			primaryAlias = strings.ToLower(stmt.From.TableFunc.Name)
		} else {
			primaryAlias = stmt.From.Name
		}
	}

	if stmt.From.Name == "" && stmt.From.Subquery == nil && stmt.From.TableFunc == nil {
		// Literal SELECT without FROM: 1 empty row.
		src = newMemTable(nil)
		src.rows = [][]query.Value{{}}
	} else if stmt.From.TableFunc != nil {
		src, err = ec.evalTableFunc(stmt.From.TableFunc, stmt.From.Alias, stmt.From.ColumnAliases, outer)
		if err != nil {
			return nil, err
		}
	} else if stmt.From.Subquery != nil {
		subTbl, err := ec.evalSelect(stmt.From.Subquery, outer)
		if err != nil {
			return nil, err
		}
		subTbl = normalizeDerivedMemTable(subTbl, stmt.From.Subquery)
		if len(stmt.From.ColumnAliases) > 0 {
			subTbl, err = renameMemTableColumns(subTbl, stmt.From.Alias, stmt.From.ColumnAliases)
			if err != nil {
				return nil, err
			}
		}
		src = subTbl.cloneWithAlias(stmt.From.Alias, "")
	} else {
		var pruneWhere Expr
		if stmt.Join == nil && len(stmt.ExtraJoins) == 0 {
			pruneWhere = stmt.Where
		}
		src, err = ec.loadTableSourceWithWhere(stmt.From.Name, stmt.From.Alias, pruneWhere)
		if err != nil {
			return nil, err
		}
	}

	qualStar := selectHasQualifiedStar(stmt)
	var starSpans []starSourceSpan
	if qualStar {
		fromAlias, fromTable := starRefNames(stmt.From)
		starSpans = append(starSpans, starSourceSpan{alias: fromAlias, table: fromTable, start: 0, end: len(src.columns)})
	}

	// 2b. Apply pre-JOIN UNNEST if present.
	if stmt.Unnest != nil && !stmt.Unnest.AfterJoin {
		src, err = ec.applyMemUnnest(src, stmt.Unnest)
		if err != nil {
			return nil, err
		}
	}

	// 3. Apply JOIN(s) if present (including comma-separated FROM cross-joins).
	applyJoin := func(j *JoinClause, leftAlias, leftTable string) error {
		rightAlias := j.Alias
		if rightAlias == "" {
			if j.TableFunc != nil {
				rightAlias = strings.ToLower(j.TableFunc.Name)
			} else {
				rightAlias = j.Table
			}
		}
		var rightTbl *memTable
		var jErr error
		if j.Lateral || j.TableFunc != nil {
			if jErr = ec.lateralCheckJoin(stmt, j, outer, src.columns); jErr != nil {
				return jErr
			}
		}
		if j.TableFunc != nil {
			rightTbl, jErr = ec.evalTableFunc(j.TableFunc, j.Alias, j.ColumnAliases, outer)
			if jErr != nil {
				return jErr
			}
		} else if j.Subquery != nil {
			subTbl, sErr := ec.evalSelect(j.Subquery, outer)
			if sErr != nil {
				return sErr
			}
			subTbl = normalizeDerivedMemTable(subTbl, j.Subquery)
			if len(j.ColumnAliases) > 0 {
				subTbl, sErr = renameMemTableColumns(subTbl, rightAlias, j.ColumnAliases)
				if sErr != nil {
					return sErr
				}
			}
			rightTbl = subTbl.cloneWithAlias(rightAlias, "")
		} else {
			rightTbl, jErr = ec.loadTableSource(j.Table, rightAlias)
			if jErr != nil {
				return jErr
			}
		}
		rightStart := len(src.columns)
		src, jErr = ec.execMemJoin(src, leftAlias, leftTable, rightTbl, rightAlias, j)
		if qualStar && jErr == nil {
			jAlias, jTable := starRefNames(TableRef{Name: j.Table, Subquery: j.Subquery, TableFunc: j.TableFunc, Alias: j.Alias})
			starSpans = append(starSpans, starSourceSpan{alias: jAlias, table: jTable, start: rightStart, end: rightStart + len(rightTbl.columns)})
		}
		return jErr
	}
	if stmt.Join != nil {
		if err := applyJoin(stmt.Join, primaryAlias, stmt.From.Name); err != nil {
			return nil, err
		}
	}
	for _, ej := range stmt.ExtraJoins {
		if err := applyJoin(ej, "", ""); err != nil {
			return nil, err
		}
	}

	// 3b. Apply post-JOIN UNNEST if present (so UNNEST can reference joined table columns).
	if stmt.Unnest != nil && stmt.Unnest.AfterJoin {
		src, err = ec.applyMemUnnest(src, stmt.Unnest)
		if err != nil {
			return nil, err
		}
	}

	// Build current scope for resolving subqueries inside WHERE / SELECT / HAVING / ORDER BY.
	curScope := &outerScope{
		aliases: make(map[string]bool),
		columns: make(map[string]bool),
	}
	if outer != nil {
		for k, v := range outer.aliases {
			curScope.aliases[k] = v
		}
		for k, v := range outer.columns {
			curScope.columns[k] = v
		}
	}
	registerScopeSourceAlias(curScope.aliases, stmt.From.Name, primaryAlias)
	if stmt.Unnest != nil && stmt.Unnest.Alias != "" {
		curScope.aliases[stmt.Unnest.Alias] = true
	}
	if stmt.Join != nil {
		jAlias := stmt.Join.Alias
		if jAlias == "" && stmt.Join.TableFunc != nil {
			jAlias = strings.ToLower(stmt.Join.TableFunc.Name)
		}
		registerScopeSourceAlias(curScope.aliases, stmt.Join.Table, jAlias)
	}
	for _, ej := range stmt.ExtraJoins {
		ejAlias := ej.Alias
		if ejAlias == "" && ej.TableFunc != nil {
			ejAlias = strings.ToLower(ej.TableFunc.Name)
		}
		registerScopeSourceAlias(curScope.aliases, ej.Table, ejAlias)
	}
	for _, c := range src.columns {
		curScope.columns[c] = true
	}

	src.databaseName = DatabaseNameFromContext(ec.ctx)
	src.sessionLookup = SessionParamLookupFromContext(ec.ctx)

	// 4. Resolve subqueries in WHERE and filter rows.
	if stmt.Where != nil {
		resolvedWhere, err := ec.resolveSubqueriesInExpr(stmt.Where, curScope, src)
		if err != nil {
			return nil, err
		}
		ce, err := compileMemExpr(resolvedWhere, src, ec.params)
		if err != nil {
			return nil, err
		}
		filtered := make([][]query.Value, 0, len(src.rows))
		for _, row := range src.rows {
			ok, err := ce.evalBool(row)
			if err != nil {
				return nil, err
			}
			if ok {
				filtered = append(filtered, row)
			}
		}
		src.rows = filtered
	}

	// 5. Resolve subqueries in SELECT, GROUP BY, HAVING, ORDER BY.
	selectList := stmt.Select
	var qualStarLabels map[int]string
	if qualStar {
		selectList, qualStarLabels, err = expandQualifiedStars(stmt.Select, starSpans, src, outer)
		if err != nil {
			return nil, err
		}
	}
	selItems := make([]SelectItem, len(selectList))
	for i, item := range selectList {
		selItems[i] = item
		if !item.Star && item.Expr != nil {
			re, err := ec.resolveSubqueriesInExpr(item.Expr, curScope, src)
			if err != nil {
				return nil, err
			}
			selItems[i].Expr = re
		}
	}
	groupBy := make([]Expr, len(stmt.GroupBy))
	groupByPositional := make([]bool, len(stmt.GroupBy))
	for i, ge := range stmt.GroupBy {
		if lit, ok := ge.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
			groupByPositional[i] = true
		}
		re, err := ec.resolveSubqueriesInExpr(ge, curScope, src)
		if err != nil {
			return nil, err
		}
		groupBy[i] = re
	}
	var having Expr
	if stmt.Having != nil {
		having, err = ec.resolveSubqueriesInExpr(stmt.Having, curScope, src)
		if err != nil {
			return nil, err
		}
	}
	orderBy := make([]OrderByItem, len(stmt.OrderBy))
	orderByPositional := make([]bool, len(stmt.OrderBy))
	for i, ob := range stmt.OrderBy {
		orderBy[i] = ob
		if lit, ok := ob.Expr.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
			orderByPositional[i] = true
		}
		re, err := ec.resolveSubqueriesInExpr(ob.Expr, curScope, src)
		if err != nil {
			return nil, err
		}
		orderBy[i].Expr = re
	}

	// 6. GROUP BY & Aggregates & HAVING.
	hasAgg := len(groupBy) > 0 || having != nil
	if !hasAgg {
		for _, item := range selItems {
			if !item.Star && containsNonWindowAggregate(item.Expr) {
				hasAgg = true
				break
			}
		}
	}
	if !hasAgg {
		for _, ob := range orderBy {
			if containsNonWindowAggregate(ob.Expr) {
				hasAgg = true
				break
			}
		}
	}

	expandedStarLabels := qualStarLabels
	if hasAgg {
		hasStar := false
		for _, item := range selItems {
			if item.Star {
				hasStar = true
				break
			}
		}
		if hasStar {
			expanded := make([]SelectItem, 0, len(selItems)+len(src.columns))
			prevLabels := expandedStarLabels
			expandedStarLabels = make(map[int]string, len(src.columns)+len(prevLabels))
			for i, item := range selItems {
				if !item.Star {
					if lbl, ok := prevLabels[i]; ok {
						expandedStarLabels[len(expanded)] = lbl
					}
					expanded = append(expanded, item)
					continue
				}
				for colIdx, colName := range src.columns {
					if src.isHidden(colIdx) {
						continue
					}
					var expr Expr
					if idx, ok := src.colIndex[colName]; ok && idx == colIdx {
						expr = &IdentExpr{Parts: []string{colName}}
					} else {
						slotKey := fmt.Sprintf("__src_slot_%d", colIdx)
						src.colIndex[slotKey] = colIdx
						expr = &IdentExpr{Parts: []string{slotKey}}
					}
					expandedStarLabels[len(expanded)] = colName
					expanded = append(expanded, SelectItem{Expr: expr})
				}
			}
			selItems = expanded
		}
	}

	// Capture default projected column names BEFORE GROUP BY and window rewriting
	// replace expressions with synthetic identifiers (__grp_N, __agg_N, __win_N).
	origColNames := make([]string, len(selItems))
	for i, item := range selItems {
		if item.Star {
			continue
		}
		if lbl, ok := expandedStarLabels[i]; ok {
			origColNames[i] = lbl
		} else if item.Alias != "" {
			origColNames[i] = item.Alias
		} else {
			origColNames[i] = defaultExprName(item.Expr, fmt.Sprintf("col%d", i))
		}
	}

	// Capture bare ORDER BY identifiers BEFORE GROUP BY / window rewriting so
	// synthetic identifiers (__grp_N, __agg_N, __win_N) can never be misbound to
	// an unrelated SELECT alias with the same name.
	origOrderByAlias := make([]string, len(orderBy))
	for i, ob := range orderBy {
		if i < len(orderByPositional) && orderByPositional[i] {
			continue
		}
		if id, ok := ob.Expr.(*IdentExpr); ok && len(id.Parts) == 1 {
			origOrderByAlias[i] = id.Parts[0]
		}
	}

	if hasAgg {
		src, selItems, orderBy, err = ec.execMemGroupBy(src, selItems, groupBy, groupByPositional, having, orderBy, orderByPositional)
		if err != nil {
			return nil, err
		}
	}

	// 7. Window functions stage (evaluated after GROUP BY / HAVING, before SELECT projection).
	visibleCols := len(src.columns)
	winPlan := newWindowEvalPlan(src.colIndex)
	for i := range selItems {
		if selItems[i].Alias != "" {
			winPlan.reserveIdent(selItems[i].Alias)
		}
		if !selItems[i].Star && selItems[i].Expr != nil {
			winPlan.reserveExprIdents(selItems[i].Expr)
		}
	}
	for i := range orderBy {
		winPlan.reserveExprIdents(orderBy[i].Expr)
	}
	for i := range selItems {
		if !selItems[i].Star && selItems[i].Expr != nil {
			selItems[i].Expr = winPlan.rewriteExpr(selItems[i].Expr)
		}
	}
	for i := range orderBy {
		orderBy[i].Expr = winPlan.rewriteExpr(orderBy[i].Expr)
	}
	if len(winPlan.exprs) > 0 {
		if err := evalWindows(src, winPlan, ec.params, ec.budget); err != nil {
			return nil, err
		}
	}

	// 8. ORDER BY (computed against pre-projection + projected aliases).
	// Evaluate projected columns first so ORDER BY can reference aliases or ordinals,
	// while also keeping access to pre-projection columns if ORDER BY references a non-projected column!
	var outCols []string
	var projExprs []*compiledMemExpr
	var outAsPGArrayCols []bool
	var outAsJSONBCols []bool
	aliasToOutIdx := make(map[string]int, len(selItems))

	for i, item := range selItems {
		if item.Star {
			for colIdx := 0; colIdx < visibleCols; colIdx++ {
				if src.isHidden(colIdx) {
					continue
				}
				colName := src.columns[colIdx]
				outIdx := len(outCols)
				outCols = append(outCols, colName)
				cIdx := colIdx
				projExprs = append(projExprs, &compiledMemExpr{slotOnly: true, slotIdx: cIdx})
				if src.isPGArray(cIdx) {
					markAsPGArrayCol(&outAsPGArrayCols, outIdx)
				}
				if src.isJSONB(cIdx) {
					markAsPGArrayCol(&outAsJSONBCols, outIdx)
				}
			}
			continue
		}
		colName := origColNames[i]
		if colName == "" {
			colName = defaultExprName(item.Expr, fmt.Sprintf("col%d", i))
		}
		ce, err := compileMemExpr(item.Expr, src, ec.params)
		if err != nil {
			return nil, err
		}
		outIdx := len(outCols)
		outCols = append(outCols, colName)
		projExprs = append(projExprs, ce)
		if (ce.slotOnly && src.isPGArray(ce.slotIdx)) || exprProducesPGArray(item.Expr, func(id *IdentExpr) bool {
			if slot, subPath, ok := src.resolvePath(id.Path()); ok && subPath == "" {
				return src.isPGArray(slot)
			}
			return false
		}) {
			markAsPGArrayCol(&outAsPGArrayCols, outIdx)
		} else if (ce.slotOnly && src.isJSONB(ce.slotIdx)) || classifySQLJSONBExpr(item.Expr, src.lookupColumnType) == sqlJSONBYes {
			markAsPGArrayCol(&outAsJSONBCols, outIdx)
		}
		if item.Alias != "" {
			aliasToOutIdx[item.Alias] = outIdx
		}
	}

	projRows := make([][]query.Value, len(src.rows))
	for rIdx, row := range src.rows {
		outRow := make([]query.Value, len(projExprs))
		for cIdx, ce := range projExprs {
			v, err := ce.eval(row)
			if err != nil {
				return nil, err
			}
			outRow[cIdx] = v
		}
		if err := ec.budget.addValues(outRow); err != nil {
			return nil, err
		}
		projRows[rIdx] = outRow
	}

	// Evaluate ORDER BY keys and sort projRows.
	if len(orderBy) > 0 && len(projRows) > 1 {
		type orderKeyEval struct {
			fromProj bool
			projIdx  int
			srcExpr  *compiledMemExpr
		}
		evals := make([]orderKeyEval, len(orderBy))
		for i, ob := range orderBy {
			if i < len(orderByPositional) && orderByPositional[i] {
				if lit, ok := ob.Expr.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
					if lit.Val.I64 < 1 || lit.Val.I64 > int64(len(outCols)) {
						return nil, fmt.Errorf("%w: ORDER BY position %d out of range (1..%d)", ErrSyntax, lit.Val.I64, len(outCols))
					}
					evals[i] = orderKeyEval{fromProj: true, projIdx: int(lit.Val.I64) - 1}
					continue
				}
			}
			if i < len(origOrderByAlias) && origOrderByAlias[i] != "" {
				if pIdx, found := aliasToOutIdx[origOrderByAlias[i]]; found {
					evals[i] = orderKeyEval{fromProj: true, projIdx: pIdx}
					continue
				}
			}
			ce, err := compileMemExpr(ob.Expr, src, ec.params)
			if err != nil {
				return nil, err
			}
			evals[i] = orderKeyEval{srcExpr: ce}
		}

		valSlotBytes := int64(unsafe.Sizeof(query.Value{}))
		perRowKeyBase := int64(24) + int64(len(evals))*valSlotBytes
		if err := ec.budget.addBytes(int64(len(projRows)) * (24 + perRowKeyBase)); err != nil {
			return nil, err
		}
		orderKeys := make([][]query.Value, len(projRows))
		for rIdx := range projRows {
			keys := make([]query.Value, len(evals))
			var extraBytes int64
			for k, ev := range evals {
				if ev.fromProj {
					keys[k] = projRows[rIdx][ev.projIdx]
				} else {
					v, err := ev.srcExpr.eval(src.rows[rIdx])
					if err != nil {
						return nil, err
					}
					keys[k] = v
					if b := estimateValueBytes(v) - valSlotBytes; b > 0 {
						extraBytes += b
					}
				}
			}
			if extraBytes > 0 {
				if err := ec.budget.addBytes(extraBytes); err != nil {
					return nil, err
				}
			}
			orderKeys[rIdx] = keys
		}

		perm := make([]int, len(projRows))
		for i := range perm {
			perm[i] = i
		}
		sort.SliceStable(perm, func(i, j int) bool {
			ki := orderKeys[perm[i]]
			kj := orderKeys[perm[j]]
			for k, ob := range orderBy {
				nullsLast := ob.NullsLast
				if !ob.HasNullsOrder {
					nullsLast = !ob.Desc
				}
				cmp := query.CompareForSort(ki[k], kj[k], query.NullSemanticsSQL, ob.Desc, nullsLast)
				if cmp != 0 {
					return cmp < 0
				}
			}
			return false
		})
		sorted := make([][]query.Value, len(projRows))
		for i, p := range perm {
			sorted[i] = projRows[p]
		}
		projRows = sorted
	}

	// 9. DISTINCT.
	if stmt.Distinct && len(projRows) > 1 {
		if err := ec.budget.addBytes(int64(len(projRows)) * 56); err != nil {
			return nil, err
		}
		seen := make(map[uint64][][]query.Value, len(projRows))
		deduped := make([][]query.Value, 0, len(projRows))
		for _, row := range projRows {
			h := query.HashValueTuple(row)
			dup := false
			for _, existing := range seen[h] {
				if valueTuplesEqual(existing, row) {
					dup = true
					break
				}
			}
			if !dup {
				seen[h] = append(seen[h], row)
				deduped = append(deduped, row)
			}
		}
		projRows = deduped
	}

	// 10. OFFSET / LIMIT.
	offset := 0
	if stmt.Offset != nil {
		v, err := evalStaticParamExpr(stmt.Offset, ec.params)
		if err != nil || v.Kind != query.KindInt64 || v.I64 < 0 {
			return nil, fmt.Errorf("%w: OFFSET must be a non-negative integer", ErrSyntax)
		}
		offset = int(v.I64)
	}
	if offset > 0 {
		if offset >= len(projRows) {
			projRows = nil
		} else {
			projRows = projRows[offset:]
		}
	}
	if stmt.Limit != nil {
		v, err := evalStaticParamExpr(stmt.Limit, ec.params)
		if err != nil || v.Kind != query.KindInt64 || v.I64 < 0 {
			return nil, fmt.Errorf("%w: LIMIT must be a non-negative integer", ErrSyntax)
		}
		lim := int(v.I64)
		if lim < len(projRows) {
			projRows = projRows[:lim]
		}
	}

	if err := ec.budget.checkResultRows(projRows); err != nil {
		return nil, err
	}
	out := newMemTable(outCols)
	out.asPGArrayCols = outAsPGArrayCols
	out.asJSONBCols = outAsJSONBCols
	out.rows = projRows
	return out, nil
}

func (ec *extendedExecCtx) evalNativeSelect(col *collections.Collection, stmt *SelectStmt) (*memTable, error) {
	cs, err := compileSelectWithContext(ec.ctx, col, ec.mgr, stmt, ec.params, ec.opts, DatabaseNameFromContext(ec.ctx))
	if err != nil {
		return nil, err
	}
	if cs.LimitZero {
		return newMemTable(cs.Columns), nil
	}
	res, err := cs.Plan.Execute(ec.ctx)
	if err != nil {
		return nil, err
	}
	cols := cs.Columns
	if len(cols) == 0 {
		cols = res.Columns
	}
	tbl := newMemTable(cols)
	tbl.rows = make([][]query.Value, 0, len(res.Rows))
	for _, r := range res.Rows {
		row := make([]query.Value, len(cols))
		if len(cs.JoinExtracts) > 0 {
			for _, je := range cs.JoinExtracts {
				if je.OutColIdx >= len(row) {
					continue
				}
				var v query.Value
				if je.SourceColIdx >= 0 && je.SourceColIdx < len(r.Values) {
					v = r.Values[je.SourceColIdx]
				}
				if je.Field != "" {
					v = lookupObjectPath(v, je.Field)
				}
				row[je.OutColIdx] = v
			}
		} else {
			for i := range row {
				if i < len(r.Values) {
					row[i] = r.Values[i]
				} else {
					row[i] = query.NullValue()
				}
			}
		}
		if err := ec.budget.addValues(row); err != nil {
			return nil, err
		}
		tbl.rows = append(tbl.rows, row)
	}
	if err := ec.budget.checkResultRows(tbl.rows); err != nil {
		return nil, err
	}
	tbl.asPGArrayCols = cs.AsPGArrayCols
	tbl.asJSONBCols = cs.AsJSONBCols
	return tbl, nil
}

func exprHasIdent(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *IdentExpr:
		return true
	case *LiteralExpr, *ParamExpr:
		return false
	case *UnaryExpr:
		return exprHasIdent(n.Child)
	case *BinaryExpr:
		return exprHasIdent(n.Left) || exprHasIdent(n.Right)
	case *BetweenExpr:
		return exprHasIdent(n.Child) || exprHasIdent(n.Low) || exprHasIdent(n.High)
	case *InExpr:
		if exprHasIdent(n.Child) {
			return true
		}
		for _, item := range n.List {
			if exprHasIdent(item) {
				return true
			}
		}
		return false
	case *LikeExpr:
		return exprHasIdent(n.Child) || exprHasIdent(n.Pattern)
	case *JSONPathExpr:
		return exprHasIdent(n.Target)
	case *FuncExpr:
		for _, arg := range n.Args {
			if exprHasIdent(arg) {
				return true
			}
		}
		return false
	case *CastExpr:
		return exprHasIdent(n.Expr)
	case *CaseExpr:
		if exprHasIdent(n.Operand) || exprHasIdent(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if exprHasIdent(w.Cond) || exprHasIdent(w.Result) {
				return true
			}
		}
		return false
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if exprHasIdent(elem) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return exprHasIdent(n.Target) || exprHasIdent(n.Index)
	default:
		return false
	}
}

func tableFuncOutputColName(tf *TableFunc, alias string, colAliases []string) string {
	if len(colAliases) > 0 {
		return colAliases[0]
	}
	if alias != "" {
		return alias
	}
	if tf != nil && tf.Name != "" {
		return strings.ToLower(tf.Name)
	}
	return "generate_series"
}

func renameMemTableColumns(tbl *memTable, alias string, colAliases []string) (*memTable, error) {
	visible := 0
	for i := range tbl.columns {
		if !tbl.isHidden(i) {
			visible++
		}
	}
	if len(colAliases) > visible {
		return nil, fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, alias, visible, len(colAliases))
	}
	newCols := append([]string(nil), tbl.columns...)
	idx := 0
	for i := range newCols {
		if tbl.isHidden(i) {
			continue
		}
		if idx < len(colAliases) {
			newCols[i] = colAliases[idx]
			idx++
		}
	}
	out := newMemTable(newCols)
	out.hidden = tbl.hidden
	out.asPGArrayCols = tbl.asPGArrayCols
	out.asJSONBCols = tbl.asJSONBCols
	out.databaseName = tbl.databaseName
	out.sessionLookup = tbl.sessionLookup
	out.rows = tbl.rows
	return out, nil
}

func (ec *extendedExecCtx) evalTableFunc(tf *TableFunc, alias string, colAliases []string, outer *outerScope) (*memTable, error) {
	if tf == nil {
		return nil, fmt.Errorf("%w: nil table function", ErrUnsupportedSQL)
	}
	if tf.Name == "JSON_TABLE" {
		return ec.evalJSONTable(tf, alias, colAliases, outer)
	}
	if isPGTableFunc(tf.Name) {
		return ec.evalPGTableFunc(tf, alias, colAliases, outer)
	}
	if tf.Name != "GENERATE_SERIES" {
		return nil, fmt.Errorf("%w: unsupported table function %q", ErrUnsupportedSQL, tf.Name)
	}
	if len(tf.Args) < 2 || len(tf.Args) > 3 {
		return nil, fmt.Errorf("%w: generate_series requires 2 or 3 arguments, got %d", ErrSyntax, len(tf.Args))
	}
	if len(colAliases) > 1 {
		name := alias
		if name == "" {
			name = "generate_series"
		}
		return nil, fmt.Errorf("%w: table %q has 1 columns available but %d columns specified", ErrSyntax, name, len(colAliases))
	}

	colName := tableFuncOutputColName(tf, alias, colAliases)
	tableAlias := alias
	if tableAlias == "" {
		tableAlias = "generate_series"
	}
	makeResult := func(rows [][]query.Value) *memTable {
		tbl := newMemTable([]string{colName})
		tbl.databaseName = DatabaseNameFromContext(ec.ctx)
		tbl.sessionLookup = SessionParamLookupFromContext(ec.ctx)
		tbl.rows = rows
		return tbl.cloneWithAlias(tableAlias, "")
	}

	emptyTbl := newMemTable(nil)
	emptyTbl.databaseName = DatabaseNameFromContext(ec.ctx)
	emptyTbl.sessionLookup = SessionParamLookupFromContext(ec.ctx)

	argVals := make([]int64, len(tf.Args))
	hasNull := false
	for i, argExpr := range tf.Args {
		resolvedArg, err := ec.resolveSubqueriesInExpr(argExpr, outer, emptyTbl)
		if err != nil {
			return nil, err
		}
		if exprHasIdent(resolvedArg) {
			return nil, fmt.Errorf("%w: generate_series arguments cannot reference columns (lateral table functions are not supported)", ErrUnsupportedSQL)
		}
		ce, err := compileMemExpr(resolvedArg, emptyTbl, ec.params)
		if err != nil {
			return nil, err
		}
		v, err := ce.eval(nil)
		if err != nil {
			return nil, err
		}
		if v.IsNullOrMissing() {
			hasNull = true
			continue
		}
		switch v.Kind {
		case query.KindInt64:
			argVals[i] = v.I64
		case query.KindUint64:
			if v.U64 > math.MaxInt64 {
				return nil, fmt.Errorf("generate_series: argument %d (%d) out of int64 range", i+1, v.U64)
			}
			argVals[i] = int64(v.U64)
		default:
			return nil, fmt.Errorf("generate_series: argument %d must be an integer, got %s", i+1, v.Kind)
		}
	}
	if hasNull {
		return makeResult(nil), nil
	}

	start := argVals[0]
	stop := argVals[1]
	step := int64(1)
	if len(argVals) == 3 {
		step = argVals[2]
	}
	if step == 0 {
		return nil, fmt.Errorf("step size cannot equal zero")
	}

	var dist uint64
	var ustep uint64
	if step > 0 {
		if start > stop {
			return makeResult(nil), nil
		}
		dist = uint64(stop) - uint64(start)
		ustep = uint64(step)
	} else {
		if start < stop {
			return makeResult(nil), nil
		}
		dist = uint64(start) - uint64(stop)
		// Exact unsigned magnitude of negative int64 (safe for math.MinInt64).
		ustep = uint64(-(step + 1)) + 1
	}

	steps := dist / ustep
	rowBytes := estimateRowBytes([]query.Value{query.Int64Value(0)})
	rem := defaultExtendedMaxMemoryBytes
	if ec.budget != nil && ec.budget.limit > 0 {
		rem = ec.budget.limit - ec.budget.used
	}
	if rem < rowBytes || steps >= uint64(rem/rowBytes) {
		return nil, fmt.Errorf("%w: generate_series row count exceeds query memory budget", query.ErrMemoryLimitExceeded)
	}
	count := int(steps + 1)
	if ec.budget != nil {
		if err := ec.budget.addBytes(int64(count) * rowBytes); err != nil {
			return nil, err
		}
	}

	vals := make([]query.Value, count)
	rows := make([][]query.Value, count)
	cur := start
	for i := 0; i < count; i++ {
		vals[i] = query.Int64Value(cur)
		rows[i] = vals[i : i+1 : i+1]
		if i+1 < count {
			cur += step
		}
	}
	return makeResult(rows), nil
}

func (ec *extendedExecCtx) loadTableSource(name, alias string) (*memTable, error) {
	return ec.loadTableSourceWithWhere(name, alias, nil)
}

func (ec *extendedExecCtx) loadTableSourceWithWhere(name, alias string, where Expr) (*memTable, error) {
	// 1. Check active CTEs first (standard SQL shadowing).
	if cteTbl, ok := ec.ctes[name]; ok {
		return cteTbl.cloneWithAlias(alias, name), nil
	}

	// 2. Check real collections.
	col, err := ec.mgr.OpenCollection(name)
	if err == nil {
		if partMeta, isPart, pErr := lookupPartitionedParent(ec.mgr, name); pErr != nil {
			return nil, pErr
		} else if isPart {
			return ec.loadPartitionedTableSource(col, partMeta, name, alias, where)
		}
		if ec.loadTable != nil {
			return ec.loadTable(ec.ctx, col, name, alias, ec.budget)
		}
		return ec.loadCollectionToMemTable(col, name, alias)
	}
	if !errors.Is(err, collections.ErrCollectionNotFound) {
		return nil, err
	}
	if ec.loadTable != nil {
		tbl, lErr := ec.loadTable(ec.ctx, nil, name, alias, ec.budget)
		if lErr == nil {
			return tbl, nil
		}
		if !errors.Is(lErr, collections.ErrCollectionNotFound) {
			return nil, lErr
		}
	}

	// 3. Check persisted SQL views in _treedb_sql_views.
	viewSQL, viewSearchPath, found, vErr := lookupViewWithSearchPath(ec.ctx, ec.mgr, name)
	if vErr != nil {
		return nil, vErr
	}
	if !found {
		// 4. Check virtual pg_catalog / information_schema metadata views.
		if isVirtualCatalogTable(name) {
			return ec.loadVirtualCatalogMemTable(name, alias)
		}
		return nil, err
	}
	if ec.visitedViews[name] {
		return nil, fmt.Errorf("treedb/sql: cyclic view reference detected involving %q", name)
	}
	ec.visitedViews[name] = true
	defer delete(ec.visitedViews, name)

	parsed, err := Parse(viewSQL)
	if err != nil {
		return nil, fmt.Errorf("treedb/sql: failed to parse view %q: %w", name, err)
	}
	viewSel, ok := parsed.(*SelectStmt)
	if !ok {
		return nil, fmt.Errorf("treedb/sql: view %q does not contain a SELECT statement", name)
	}
	if len(viewSearchPath) > 0 {
		resolved, rErr := resolveSelectWithSearchPath(ec.ctx, ec.mgr, viewSearchPath, viewSel)
		if rErr != nil {
			return nil, rErr
		}
		viewSel = resolved
	}
	if expanded, expErr := expandUserFunctionsInStmt(ec.ctx, ec.mgr, viewSel); expErr != nil {
		return nil, expErr
	} else if expSel, ok := expanded.(*SelectStmt); ok {
		viewSel = expSel
	}
	// Evaluate persisted view in an isolated CTE namespace so caller CTEs cannot
	// shadow tables referenced by the view definition, while retaining shared
	// memory accounting and cycle detection.
	savedCTEs := ec.ctes
	ec.ctes = make(map[string]*memTable)
	viewTbl, err := ec.evalSelect(viewSel, nil)
	ec.ctes = savedCTEs
	if err != nil {
		return nil, err
	}
	viewTbl = normalizeDerivedMemTable(viewTbl, viewSel)
	return viewTbl.cloneWithAlias(alias, name), nil
}

func (ec *extendedExecCtx) applyMemUnnest(src *memTable, u *UnnestClause) (*memTable, error) {
	if u == nil {
		return src, nil
	}
	alias := u.Alias
	if alias == "" {
		alias = u.Path
	}
	slot, subPath, ok := src.resolvePath(u.Path)
	outCols := make([]string, len(src.columns)+1)
	copy(outCols, src.columns)
	outCols[len(src.columns)] = alias
	outIdx := make(map[string]int, len(src.colIndex)+2)
	for k, v := range src.colIndex {
		outIdx[k] = v
	}
	outIdx[alias] = len(src.columns)

	outRows := make([][]query.Value, 0, len(src.rows))
	for _, row := range src.rows {
		if !ok || slot < 0 || slot >= len(row) {
			continue
		}
		val := row[slot]
		if subPath != "" {
			val = navigateNestedValue(val, subPath)
		}
		if val.Kind != query.KindArray {
			continue
		}
		for _, elem := range val.Elems {
			newRow := make([]query.Value, len(row)+1)
			copy(newRow, row)
			newRow[len(row)] = elem
			if err := ec.budget.addValues(newRow); err != nil {
				return nil, err
			}
			outRows = append(outRows, newRow)
		}
	}
	var outHidden []bool
	if len(src.hidden) > 0 {
		outHidden = make([]bool, len(outCols))
		copy(outHidden, src.hidden)
	}
	var outRoots map[string]bool
	if len(src.rootAliases) > 0 {
		outRoots = make(map[string]bool, len(src.rootAliases))
		for k, v := range src.rootAliases {
			if k != alias {
				outRoots[k] = v
			}
		}
	}
	var outAsPGArrayCols []bool
	if len(src.asPGArrayCols) > 0 {
		outAsPGArrayCols = make([]bool, len(outCols))
		copy(outAsPGArrayCols, src.asPGArrayCols)
	}
	var outAsJSONBCols []bool
	if len(src.asJSONBCols) > 0 {
		outAsJSONBCols = make([]bool, len(outCols))
		copy(outAsJSONBCols, src.asJSONBCols)
	}
	return &memTable{
		columns:       outCols,
		hidden:        outHidden,
		asPGArrayCols: outAsPGArrayCols,
		asJSONBCols:   outAsJSONBCols,
		colIndex:      outIdx,
		rootAliases:   outRoots,
		rows:          outRows,
	}, nil
}

func navigateNestedValue(v query.Value, subPath string) query.Value {
	cur := v
	for _, part := range strings.Split(subPath, ".") {
		if cur.Kind != query.KindObject {
			return query.NullValue()
		}
		found := false
		for i := 0; i+1 < len(cur.Elems); i += 2 {
			if cur.Elems[i].AsString() == part {
				cur = cur.Elems[i+1]
				found = true
				break
			}
		}
		if !found {
			return query.NullValue()
		}
	}
	return cur
}

func (ec *extendedExecCtx) loadCollectionToMemTable(col *collections.Collection, name, alias string) (*memTable, error) {
	meta := col.Meta()
	if isExplicitZeroColumnTable(meta) {
		opts := ec.opts
		opts.NullSemantics = query.NullSemanticsSQL
		cp, err := query.Compile(col, ec.mgr, query.QueryPlan{
			CollectionName: name,
			PostProject: []query.NamedExpr{
				{Name: "_id", Expr: query.Field("_id")},
			},
		}, opts)
		if err != nil {
			return nil, err
		}
		res, err := cp.Execute(ec.ctx)
		if err != nil {
			return nil, err
		}
		tbl := newMemTable(nil)
		tbl.rows = make([][]query.Value, len(res.Rows))
		for i := range res.Rows {
			tbl.rows[i] = []query.Value{}
		}
		return tbl.cloneWithAlias(alias, name), nil
	}
	if schemaColNames := collectionDeclaredColumnNames(meta); len(schemaColNames) > 0 {
		hasID := false
		hasDoc := false
		for _, cn := range schemaColNames {
			if cn == "_id" {
				hasID = true
			} else if cn == "_doc" {
				hasDoc = true
			}
		}
		cols := make([]string, 0, len(schemaColNames)+2)
		postProj := make([]query.NamedExpr, 0, len(schemaColNames)+2)
		if !hasID {
			cols = append(cols, "_id")
			postProj = append(postProj, query.NamedExpr{Name: "_id", Expr: query.Field("_id")})
		}
		for _, cn := range schemaColNames {
			cols = append(cols, cn)
			expr := query.Field(cn)
			if castTarget, needsDecode := rowSchemaArrayReadDecodeTarget(meta.Options.RowSchema, cn); needsDecode {
				expr = query.Call("CAST", expr, query.Lit(query.StringValue(castTarget)))
			}
			postProj = append(postProj, query.NamedExpr{Name: cn, Expr: expr})
		}
		docColIdx := -1
		if !hasDoc {
			docColIdx = len(cols)
			cols = append(cols, "_doc")
			postProj = append(postProj, query.NamedExpr{Name: "_doc", Expr: query.Field("_doc")})
		}
		opts := ec.opts
		opts.NullSemantics = query.NullSemanticsSQL
		cp, err := query.Compile(col, ec.mgr, query.QueryPlan{
			CollectionName: name,
			PostProject:    postProj,
		}, opts)
		if err != nil {
			return nil, err
		}
		res, err := cp.Execute(ec.ctx)
		if err != nil {
			return nil, err
		}
		tbl := newMemTable(cols)
		if docColIdx >= 0 {
			tbl.hidden = make([]bool, len(cols))
			tbl.hidden[docColIdx] = true
		}
		markMemTablePGArrayCols(tbl, meta.Options.RowSchema)
		markMemTableJSONBCols(tbl, meta.Options.RowSchema)
		tbl.rows = make([][]query.Value, 0, len(res.Rows))
		for _, r := range res.Rows {
			row := make([]query.Value, len(cols))
			for i := range row {
				if i < len(r.Values) {
					row[i] = r.Values[i]
				} else {
					row[i] = query.NullValue()
				}
			}
			if err := ec.budget.addValues(row); err != nil {
				return nil, err
			}
			tbl.rows = append(tbl.rows, row)
		}
		return tbl.cloneWithAlias(alias, name), nil
	}

	// Schemaless collection: scan documents and materialize top-level JSON fields.
	docFmt := col.StorageLayoutSummary().DocumentFormat
	var mat *collections.StoredDocumentJSONMaterializer
	if docFmt == collections.DocumentFormatTemplateV1 {
		var err error
		mat, err = col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, err
		}
		defer func() { _ = mat.Close() }()
	}
	var matBuf []byte
	colSet := make(map[string]int)
	cols := []string{"_id"}
	colSet["_id"] = 0
	var docFields []map[string]query.Value
	var docIDs []string
	var docPayloads []query.Value

	decodeJSONFields := func(raw []byte) map[string]query.Value {
		if len(raw) == 0 {
			return nil
		}
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		root, dErr := decodeOrderedJSONValue(dec)
		if dErr != nil || root.Kind != query.KindObject {
			return nil
		}
		fields := make(map[string]query.Value, len(root.Elems)/2)
		for i := 0; i+1 < len(root.Elems); i += 2 {
			fields[root.Elems[i].AsString()] = root.Elems[i+1]
		}
		return fields
	}

	scanLimit := math.MaxInt
	if ec.opts.MaxScanDocs > 0 && ec.opts.MaxScanDocs < int64(math.MaxInt) {
		scanLimit = int(ec.opts.MaxScanDocs)
	}
	truncated, err := col.ScanBorrowedDocumentsRangeFuncContext(ec.ctx, collections.PrimaryKeyRangeScanOptions{}, scanLimit, func(rec collections.BorrowedDocumentRecord) (bool, error) {
		if err := ec.ctx.Err(); err != nil {
			return false, err
		}
		raw := rec.Document
		var fields map[string]query.Value
		var docVal query.Value
		switch docFmt {
		case collections.DocumentFormatTemplateV1:
			if len(raw) > 0 && raw[0] != '{' && mat != nil {
				var mErr error
				matBuf, mErr = mat.MaterializeJSONInto(matBuf[:0], raw)
				if mErr != nil {
					return false, mErr
				}
				raw = matBuf
			}
			fields = decodeJSONFields(raw)
			if len(raw) > 0 {
				docVal = query.BytesValue(append([]byte(nil), raw...))
			} else {
				docVal = query.NullValue()
			}
		case collections.DocumentFormatBSON:
			var doc bson.D
			if len(raw) > 0 && bson.Unmarshal(raw, &doc) == nil && len(doc) > 0 {
				fields = make(map[string]query.Value, len(doc))
				for _, elem := range doc {
					if qv, qErr := bsonAnyToQueryValue(elem.Value); qErr == nil {
						fields[elem.Key] = qv
					} else {
						fields[elem.Key] = query.ValueFromAny(elem.Value)
					}
				}
			}
			if len(raw) > 0 {
				if extJSON, bErr := bson.MarshalExtJSON(bson.Raw(raw), false, false); bErr == nil {
					docVal = query.BytesValue(extJSON)
				} else {
					docVal = query.NullValue()
				}
			} else {
				docVal = query.NullValue()
			}
		default:
			fields = decodeJSONFields(raw)
			if len(raw) > 0 {
				docVal = query.BytesValue(append([]byte(nil), raw...))
			} else {
				docVal = query.NullValue()
			}
		}
		docBytes := int64(56) + int64(len(rec.ID)) + estimateValueBytes(docVal)
		for k, v := range fields {
			docBytes += 48 + int64(len(k)) + estimateValueBytes(v)
			if _, exists := colSet[k]; !exists {
				colSet[k] = len(cols)
				cols = append(cols, k)
			}
		}
		if err := ec.budget.addBytes(docBytes); err != nil {
			return false, err
		}
		docIDs = append(docIDs, string(rec.ID))
		docFields = append(docFields, fields)
		docPayloads = append(docPayloads, docVal)
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	if truncated {
		return nil, fmt.Errorf("%w: scan exceeded limit of %d documents", query.ErrScanLimitExceeded, scanLimit)
	}
	if len(cols) > 1 {
		sort.Strings(cols[1:])
	}

	docColIdx := -1
	if _, hasDoc := colSet["_doc"]; !hasDoc {
		docColIdx = len(cols)
		cols = append(cols, "_doc")
	}
	tbl := newMemTable(cols)
	if docColIdx >= 0 {
		tbl.hidden = make([]bool, len(cols))
		tbl.hidden[docColIdx] = true
	}
	tbl.rows = make([][]query.Value, len(docFields))
	rowOverhead := int64(24) + int64(len(cols))*int64(unsafe.Sizeof(query.Value{}))
	for i, fields := range docFields {
		if err := ec.budget.addBytes(rowOverhead); err != nil {
			return nil, err
		}
		row := make([]query.Value, len(cols))
		row[0] = query.StringValue(docIDs[i])
		for cIdx := 1; cIdx < len(cols); cIdx++ {
			if cIdx == docColIdx {
				row[cIdx] = docPayloads[i]
			} else if val, ok := fields[cols[cIdx]]; ok {
				row[cIdx] = val
			} else {
				row[cIdx] = query.NullValue()
			}
		}
		tbl.rows[i] = row
	}
	return tbl.cloneWithAlias(alias, name), nil
}

// --- Hash Join (INNER / LEFT / RIGHT / FULL) ---

func (ec *extendedExecCtx) execMemJoin(
	left *memTable,
	leftAlias, leftTable string,
	right *memTable,
	rightAlias string,
	j *JoinClause,
) (*memTable, error) {
	// Build combined column metadata & index (shared by CROSS JOIN and ON-based joins).
	nLeft := len(left.columns)
	nRight := len(right.columns)
	outCols := make([]string, 0, nLeft+nRight)
	outCols = append(outCols, left.columns...)
	outCols = append(outCols, right.columns...)

	colIdx := make(map[string]int, len(left.colIndex)+(nLeft+nRight)*3)
	// Preserve already-qualified left entries from prior joins (e.g. FROM a, b, c).
	for k, idx := range left.colIndex {
		if strings.Contains(k, ".") {
			colIdx[k] = idx
		}
	}
	// Register qualified names for current left/right sources so they never collide.
	for i, c := range left.columns {
		if leftAlias != "" {
			colIdx[leftAlias+"."+c] = i
		}
		if leftTable != "" && leftTable != leftAlias {
			colIdx[leftTable+"."+c] = i
		}
	}
	for i, c := range right.columns {
		if rightAlias != "" {
			colIdx[rightAlias+"."+c] = nLeft + i
		}
		if j.Table != "" && j.Table != rightAlias {
			if _, exists := colIdx[j.Table+"."+c]; !exists {
				colIdx[j.Table+"."+c] = nLeft + i
			}
		}
	}
	// Register unqualified names (left first, then right if not colliding).
	for i, c := range left.columns {
		if _, exists := colIdx[c]; !exists {
			colIdx[c] = i
		}
	}
	for i, c := range right.columns {
		if _, exists := colIdx[c]; !exists {
			colIdx[c] = nLeft + i
		}
	}

	buildJoinedMemTable := func(outRows [][]query.Value) *memTable {
		var outHidden []bool
		if len(left.hidden) > 0 || len(right.hidden) > 0 {
			outHidden = make([]bool, nLeft+nRight)
			copy(outHidden[:nLeft], left.hidden)
			copy(outHidden[nLeft:], right.hidden)
		}
		var outAsPGArrayCols []bool
		if len(left.asPGArrayCols) > 0 || len(right.asPGArrayCols) > 0 {
			outAsPGArrayCols = make([]bool, nLeft+nRight)
			copy(outAsPGArrayCols[:nLeft], left.asPGArrayCols)
			copy(outAsPGArrayCols[nLeft:], right.asPGArrayCols)
		}
		var outAsJSONBCols []bool
		if len(left.asJSONBCols) > 0 || len(right.asJSONBCols) > 0 {
			outAsJSONBCols = make([]bool, nLeft+nRight)
			copy(outAsJSONBCols[:nLeft], left.asJSONBCols)
			copy(outAsJSONBCols[nLeft:], right.asJSONBCols)
		}
		outRoots := make(map[string]bool, len(left.rootAliases)+len(right.rootAliases)+4)
		for k, v := range left.rootAliases {
			outRoots[k] = v
		}
		for k, v := range right.rootAliases {
			outRoots[k] = v
		}
		if leftAlias != "" {
			outRoots[leftAlias] = true
		}
		if leftTable != "" {
			outRoots[leftTable] = true
		}
		if rightAlias != "" {
			outRoots[rightAlias] = true
		}
		if j.Table != "" {
			outRoots[j.Table] = true
		}
		return &memTable{
			columns:       outCols,
			hidden:        outHidden,
			asPGArrayCols: outAsPGArrayCols,
			asJSONBCols:   outAsJSONBCols,
			colIndex:      colIdx,
			rootAliases:   outRoots,
			rows:          outRows,
		}
	}

	if j.IsCross {
		var outRows [][]query.Value
		if len(left.rows) > 0 && len(right.rows) > 0 {
			for _, lRow := range left.rows {
				if err := ec.ctx.Err(); err != nil {
					return nil, err
				}
				for _, rRow := range right.rows {
					combined := make([]query.Value, nLeft+nRight)
					copy(combined, lRow)
					copy(combined[nLeft:], rRow)
					if err := ec.budget.addValues(combined); err != nil {
						return nil, err
					}
					outRows = append(outRows, combined)
				}
			}
		}
		return buildJoinedMemTable(outRows), nil
	}

	// Resolve which ON operand belongs to left vs right.
	matchesTablePref := func(path, alias, table string) bool {
		if alias != "" {
			if strings.HasPrefix(path, alias+".") {
				return true
			}
			if alias == table || (strings.Contains(table, ".") && alias == bareTableQualifier(table)) {
				if table != "" && strings.HasPrefix(path, table+".") {
					return true
				}
				if table != "" && !strings.Contains(table, ".") && len(path) > 7 && strings.EqualFold(path[:7], "public.") {
					return strings.HasPrefix(path[7:], table+".")
				}
			}
			return false
		}
		if table != "" {
			if strings.HasPrefix(path, table+".") {
				return true
			}
			if !strings.Contains(table, ".") && len(path) > 7 && strings.EqualFold(path[:7], "public.") {
				return strings.HasPrefix(path[7:], table+".")
			}
		}
		return false
	}
	isLeftPref := func(path string) bool {
		return matchesTablePref(path, leftAlias, leftTable)
	}
	isRightPref := func(path string) bool {
		return matchesTablePref(path, rightAlias, j.Table)
	}
	if j.OnExpr != nil {
		return ec.execMemJoinOnExpr(left, right, j, buildJoinedMemTable, isLeftPref, isRightPref)
	}

	leftKeyPath := j.LeftField
	rightKeyPath := j.RightField
	lIsLeft, lIsRight := isLeftPref(j.LeftField), isRightPref(j.LeftField)
	rIsLeft, rIsRight := isLeftPref(j.RightField), isRightPref(j.RightField)
	if (lIsLeft && rIsLeft) || (lIsRight && rIsRight) {
		return nil, fmt.Errorf("%w: JOIN ON must reference one left and one right column", ErrUnsupportedSQL)
	}
	if lIsRight || rIsLeft {
		leftKeyPath, rightKeyPath = j.RightField, j.LeftField
	} else if !lIsLeft && !lIsRight && !rIsLeft && !rIsRight {
		_, _, lInLeft := left.resolvePath(j.LeftField)
		_, _, lInRight := right.resolvePath(j.LeftField)
		_, _, rInLeft := left.resolvePath(j.RightField)
		_, _, rInRight := right.resolvePath(j.RightField)
		lOnlyLeft := lInLeft && !lInRight
		lOnlyRight := lInRight && !lInLeft
		rOnlyLeft := rInLeft && !rInRight
		rOnlyRight := rInRight && !rInLeft
		if (lOnlyLeft && rOnlyLeft) || (lOnlyRight && rOnlyRight) {
			return nil, fmt.Errorf("%w: JOIN ON must reference one left and one right column", ErrUnsupportedSQL)
		}
		if lOnlyRight || rOnlyLeft {
			leftKeyPath, rightKeyPath = j.RightField, j.LeftField
		}
	}

	if leftKeyPath == "" {
		return nil, fmt.Errorf("%w: unknown join column %q", ErrSyntax, leftKeyPath)
	}
	if rightKeyPath == "" {
		return nil, fmt.Errorf("%w: unknown join column %q", ErrSyntax, rightKeyPath)
	}
	leftKeyCE, err := compileMemExpr(&IdentExpr{Parts: strings.Split(leftKeyPath, ".")}, left, ec.params)
	if err != nil {
		return nil, err
	}
	rightKeyCE, err := compileMemExpr(&IdentExpr{Parts: strings.Split(rightKeyPath, ".")}, right, ec.params)
	if err != nil {
		return nil, err
	}

	// Hash build on right table (skipping NULL join keys).
	valSlotBytes := int64(unsafe.Sizeof(query.Value{}))
	if nRight := int64(len(right.rows)); nRight > 0 {
		// Reserve rightKeys (nRight * sizeof(Value)), matchedRight (nRight * 1B),
		// and hashBuckets map + bucket slice baseline before allocating.
		if err := ec.budget.addBytes(nRight*(valSlotBytes+1+40) + 64); err != nil {
			return nil, err
		}
	}
	rightKeys := make([]query.Value, len(right.rows))
	hashBuckets := make(map[uint64][]int, len(right.rows))
	for rIdx, rRow := range right.rows {
		kv, err := rightKeyCE.eval(rRow)
		if err != nil {
			return nil, err
		}
		if extra := estimateValueBytes(kv) - valSlotBytes; extra > 0 {
			if err := ec.budget.addBytes(extra); err != nil {
				return nil, err
			}
		}
		rightKeys[rIdx] = kv
		if kv.IsNullOrMissing() {
			continue
		}
		h := query.HashValue(kv)
		prev := hashBuckets[h]
		oldCap := cap(prev)
		next := append(prev, rIdx)
		if newCap := cap(next); newCap > oldCap && oldCap > 0 {
			if err := ec.budget.addBytes(int64(newCap-oldCap) * 8); err != nil {
				return nil, err
			}
		}
		hashBuckets[h] = next
	}

	emitLeftUnmatched := j.Kind == query.JoinLeft || j.IsFull
	emitRightUnmatched := j.IsRight || j.IsFull

	matchedRight := make([]bool, len(right.rows))
	var outRows [][]query.Value

	makeNullSlice := func(n int) []query.Value {
		s := make([]query.Value, n)
		for i := range s {
			s[i] = query.NullValue()
		}
		return s
	}

	for _, lRow := range left.rows {
		kv, err := leftKeyCE.eval(lRow)
		if err != nil {
			return nil, err
		}
		matched := false
		if !kv.IsNullOrMissing() {
			h := query.HashValue(kv)
			for _, rIdx := range hashBuckets[h] {
				rv := rightKeys[rIdx]
				if cmp, ok := query.CompareValues(kv, rv, query.NullSemanticsSQL); ok && cmp == 0 {
					matched = true
					matchedRight[rIdx] = true
					combined := make([]query.Value, nLeft+nRight)
					copy(combined, lRow)
					copy(combined[nLeft:], right.rows[rIdx])
					if err := ec.budget.addValues(combined); err != nil {
						return nil, err
					}
					outRows = append(outRows, combined)
				}
			}
		}
		if !matched && emitLeftUnmatched {
			combined := make([]query.Value, nLeft+nRight)
			copy(combined, lRow)
			copy(combined[nLeft:], makeNullSlice(nRight))
			if err := ec.budget.addValues(combined); err != nil {
				return nil, err
			}
			outRows = append(outRows, combined)
		}
	}

	if emitRightUnmatched {
		nullLeft := makeNullSlice(nLeft)
		for rIdx, rRow := range right.rows {
			if !matchedRight[rIdx] {
				combined := make([]query.Value, nLeft+nRight)
				copy(combined, nullLeft)
				copy(combined[nLeft:], rRow)
				if err := ec.budget.addValues(combined); err != nil {
					return nil, err
				}
				outRows = append(outRows, combined)
			}
		}
	}

	return buildJoinedMemTable(outRows), nil
}

// --- Subquery Resolution (Scalar, IN, EXISTS) ---

func advanceLocalCTESchema(scopeCTEs map[string]*memTable, cte *CTEDef, mgr *collections.CollectionManager) {
	if len(cte.Columns) > 0 {
		scopeCTEs[cte.Name] = &memTable{columns: cte.Columns}
	} else if orderedCols, ok := collectOrderedSelectOutputColumnsSeen(cte.Query, mgr, scopeCTEs, nil); ok {
		scopeCTEs[cte.Name] = &memTable{columns: orderedCols}
	} else if cteCols, ok := collectSelectOutputColumns(cte.Query, mgr, scopeCTEs); ok {
		colList := make([]string, 0, len(cteCols))
		for cn := range cteCols {
			colList = append(colList, cn)
		}
		sort.Strings(colList)
		scopeCTEs[cte.Name] = &memTable{columns: colList}
	} else {
		delete(scopeCTEs, cte.Name)
	}
}

func collectInnerScope(sub *SelectStmt, mgr *collections.CollectionManager, ctes map[string]*memTable) (aliases map[string]bool, cols map[string]bool) {
	return collectInnerScopeWithUnnest(sub, mgr, ctes, true)
}

func collectInnerScopeWithUnnest(sub *SelectStmt, mgr *collections.CollectionManager, ctes map[string]*memTable, includeUnnest bool) (aliases map[string]bool, cols map[string]bool) {
	aliases = make(map[string]bool)
	fromAlias := sub.From.Alias
	if fromAlias == "" && sub.From.TableFunc != nil {
		fromAlias = strings.ToLower(sub.From.TableFunc.Name)
	}
	registerScopeSourceAlias(aliases, sub.From.Name, fromAlias)
	if sub.Join != nil {
		jAlias := sub.Join.Alias
		if jAlias == "" && sub.Join.TableFunc != nil {
			jAlias = strings.ToLower(sub.Join.TableFunc.Name)
		}
		registerScopeSourceAlias(aliases, sub.Join.Table, jAlias)
	}
	for _, ej := range sub.ExtraJoins {
		ejAlias := ej.Alias
		if ejAlias == "" && ej.TableFunc != nil {
			ejAlias = strings.ToLower(ej.TableFunc.Name)
		}
		registerScopeSourceAlias(aliases, ej.Table, ejAlias)
	}

	// Incorporate locally declared sub.With CTE schemas before collecting inner columns.
	scopeCTEs := ctes
	if len(sub.With) > 0 {
		scopeCTEs = make(map[string]*memTable, len(ctes)+len(sub.With))
		for k, v := range ctes {
			scopeCTEs[k] = v
		}
		for _, cte := range sub.With {
			advanceLocalCTESchema(scopeCTEs, cte, mgr)
		}
	}

	// Collect known inner column names when available (no FROM -> known empty,
	// derived tables, CTEs, or strict RowSchema tables). Schemaless collections remain nil (unknown).
	var allJoins []*JoinClause
	if sub.Join != nil {
		allJoins = append(allJoins, sub.Join)
	}
	allJoins = append(allJoins, sub.ExtraJoins...)

	if sub.From.Name == "" && sub.From.Subquery == nil && sub.From.TableFunc == nil && len(allJoins) == 0 {
		cols = make(map[string]bool)
	} else {
		fromCols, fromKnown := collectTableRefColumns(sub.From, mgr, scopeCTEs)
		if fromKnown {
			if len(allJoins) == 0 {
				cols = fromCols
			} else {
				merged := make(map[string]bool, len(fromCols))
				for k := range fromCols {
					merged[k] = true
				}
				allKnown := true
				for _, j := range allJoins {
					joinRef := TableRef{Name: j.Table, Subquery: j.Subquery, TableFunc: j.TableFunc, Alias: j.Alias, ColumnAliases: j.ColumnAliases}
					joinCols, joinKnown := collectTableRefColumns(joinRef, mgr, scopeCTEs)
					if !joinKnown {
						allKnown = false
						break
					}
					for k := range joinCols {
						merged[k] = true
					}
				}
				if allKnown {
					cols = merged
				}
			}
		}
	}
	if includeUnnest && sub.Unnest != nil && sub.Unnest.Alias != "" {
		aliases[sub.Unnest.Alias] = true
		if cols != nil {
			cols[sub.Unnest.Alias] = true
		}
	}
	// Physical collections expose the virtual _doc column locally even though
	// SELECT * omits it; include _doc in inner correlation scope so unqualified
	// _doc references against physical tables are classified as local.
	if cols != nil && mgr != nil {
		fromIsCol := sub.From.Subquery == nil && sub.From.Name != "" && scopeCTEs[sub.From.Name] == nil
		if fromIsCol {
			if _, err := mgr.OpenCollection(sub.From.Name); err == nil {
				cols["_doc"] = true
			}
		}
		for _, j := range allJoins {
			if cols["_doc"] {
				break
			}
			if j.Subquery == nil && j.Table != "" && scopeCTEs[j.Table] == nil {
				if _, err := mgr.OpenCollection(j.Table); err == nil {
					cols["_doc"] = true
				}
			}
		}
	}
	return aliases, cols
}

func collectTableRefColumns(ref TableRef, mgr *collections.CollectionManager, ctes map[string]*memTable) (map[string]bool, bool) {
	return collectTableRefColumnsSeen(ref, mgr, ctes, nil)
}

func collectTableRefColumnsSeen(ref TableRef, mgr *collections.CollectionManager, ctes map[string]*memTable, seenViews map[string]bool) (map[string]bool, bool) {
	if ref.TableFunc != nil {
		cols := make(map[string]bool, 4)
		for _, c := range tableFuncColumnNames(ref.TableFunc, ref.Alias, ref.ColumnAliases) {
			cols[c] = true
		}
		return cols, true
	}
	if ref.Subquery != nil {
		if len(ref.ColumnAliases) > 0 {
			return collectAliasedSelectOutputColumnsSeen(ref.Subquery, ref.ColumnAliases, mgr, ctes, seenViews)
		}
		return collectSelectOutputColumnsSeen(ref.Subquery, mgr, ctes, seenViews)
	}
	if ref.Name == "" {
		return make(map[string]bool), true
	}
	if cteTbl, ok := ctes[ref.Name]; ok {
		cols := make(map[string]bool, len(cteTbl.columns))
		for i, c := range cteTbl.columns {
			if i < len(cteTbl.hidden) && cteTbl.hidden[i] {
				continue
			}
			cols[c] = true
		}
		return cols, true
	}
	if mgr != nil {
		if col, err := mgr.OpenCollection(ref.Name); err == nil {
			meta := col.Meta()
			if rs := meta.Options.RowSchema; rs != nil {
				cols := make(map[string]bool, len(rs.Columns)+1)
				cols["_id"] = true
				for _, c := range rs.Columns {
					cols[c.Name] = true
				}
				return cols, true
			}
			if layout, lErr := collections.ResolveTypedStorageLayout(meta); lErr == nil && layout.Enabled && len(layout.Fields) > 0 {
				cols := make(map[string]bool, len(layout.Fields)+1)
				cols["_id"] = true
				for _, f := range layout.Fields {
					if f.Name != "" {
						cols[f.Name] = true
					}
					if f.Path != "" {
						cols[f.Path] = true
					}
				}
				return cols, true
			}
		} else if !seenViews[ref.Name] {
			if viewSQL, isView, vErr := lookupView(context.Background(), mgr, ref.Name); vErr == nil && isView && viewSQL != "" {
				if parsed, pErr := Parse(viewSQL); pErr == nil {
					if viewSel, ok := parsed.(*SelectStmt); ok {
						nextSeen := make(map[string]bool, len(seenViews)+1)
						for k := range seenViews {
							nextSeen[k] = true
						}
						nextSeen[ref.Name] = true
						return collectSelectOutputColumnsSeen(viewSel, mgr, nil, nextSeen)
					}
				}
			}
		}
	}
	return nil, false
}

func collectAliasedSelectOutputColumnsSeen(sel *SelectStmt, colAliases []string, mgr *collections.CollectionManager, ctes map[string]*memTable, seenViews map[string]bool) (map[string]bool, bool) {
	if sel == nil {
		return nil, false
	}
	hasStar := false
	for _, item := range sel.Select {
		if item.Star {
			hasStar = true
			break
		}
	}
	if !hasStar {
		cols := make(map[string]bool, len(sel.Select))
		for i, item := range sel.Select {
			if i < len(colAliases) {
				cols[colAliases[i]] = true
				continue
			}
			if item.Alias != "" {
				cols[item.Alias] = true
				continue
			}
			if ident, ok := item.Expr.(*IdentExpr); ok && len(ident.Parts) > 0 {
				cols[ident.Parts[len(ident.Parts)-1]] = true
				continue
			}
			cols[defaultExprName(item.Expr, fmt.Sprintf("col%d", i))] = true
		}
		return cols, true
	}
	ordered, ok := collectOrderedSelectOutputColumnsSeen(sel, mgr, ctes, seenViews)
	if !ok {
		return nil, false
	}
	cols := make(map[string]bool, len(ordered)+len(colAliases))
	for i, c := range ordered {
		if i < len(colAliases) {
			cols[colAliases[i]] = true
		} else {
			cols[c] = true
		}
	}
	for i := len(ordered); i < len(colAliases); i++ {
		cols[colAliases[i]] = true
	}
	return cols, true
}

func collectOrderedTableRefColumnsSeen(ref TableRef, mgr *collections.CollectionManager, ctes map[string]*memTable, seenViews map[string]bool) ([]string, bool) {
	if ref.TableFunc != nil {
		return tableFuncColumnNames(ref.TableFunc, ref.Alias, ref.ColumnAliases), true
	}
	if ref.Subquery != nil {
		ordered, ok := collectOrderedSelectOutputColumnsSeen(ref.Subquery, mgr, ctes, seenViews)
		if !ok {
			return nil, false
		}
		if len(ref.ColumnAliases) > 0 {
			renamed := append([]string(nil), ordered...)
			for i := 0; i < len(renamed) && i < len(ref.ColumnAliases); i++ {
				renamed[i] = ref.ColumnAliases[i]
			}
			return renamed, true
		}
		return ordered, true
	}
	if ref.Name == "" {
		return nil, true
	}
	if cteTbl, ok := ctes[ref.Name]; ok {
		cols := make([]string, 0, len(cteTbl.columns))
		for i, c := range cteTbl.columns {
			if i < len(cteTbl.hidden) && cteTbl.hidden[i] {
				continue
			}
			cols = append(cols, c)
		}
		return cols, true
	}
	if mgr != nil {
		if col, err := mgr.OpenCollection(ref.Name); err == nil {
			meta := col.Meta()
			if rs := meta.Options.RowSchema; rs != nil {
				hasID := false
				for _, c := range rs.Columns {
					if c.Name == "_id" {
						hasID = true
						break
					}
				}
				cols := make([]string, 0, len(rs.Columns)+1)
				if !hasID {
					cols = append(cols, "_id")
				}
				for _, c := range rs.Columns {
					cols = append(cols, c.Name)
				}
				return cols, true
			}
			if layout, lErr := collections.ResolveTypedStorageLayout(meta); lErr == nil && layout.Enabled && len(layout.Fields) > 0 {
				cols := make([]string, 0, len(layout.Fields)+1)
				cols = append(cols, "_id")
				for _, f := range layout.Fields {
					if f.Name != "" {
						cols = append(cols, f.Name)
					} else if f.Path != "" {
						cols = append(cols, f.Path)
					}
				}
				return cols, true
			}
		} else if !seenViews[ref.Name] {
			if viewSQL, isView, vErr := lookupView(context.Background(), mgr, ref.Name); vErr == nil && isView && viewSQL != "" {
				if parsed, pErr := Parse(viewSQL); pErr == nil {
					if viewSel, ok := parsed.(*SelectStmt); ok {
						nextSeen := make(map[string]bool, len(seenViews)+1)
						for k := range seenViews {
							nextSeen[k] = true
						}
						nextSeen[ref.Name] = true
						return collectOrderedSelectOutputColumnsSeen(viewSel, mgr, nil, nextSeen)
					}
				}
			}
		}
	}
	return nil, false
}

func collectOrderedSelectOutputColumnsSeen(sel *SelectStmt, mgr *collections.CollectionManager, ctes map[string]*memTable, seenViews map[string]bool) ([]string, bool) {
	if sel == nil {
		return nil, false
	}
	scopeCTEs := ctes
	if len(sel.With) > 0 {
		scopeCTEs = make(map[string]*memTable, len(ctes)+len(sel.With))
		for k, v := range ctes {
			scopeCTEs[k] = v
		}
		for _, cte := range sel.With {
			if len(cte.Columns) > 0 {
				scopeCTEs[cte.Name] = &memTable{columns: cte.Columns}
			} else if cteCols, ok := collectOrderedSelectOutputColumnsSeen(cte.Query, mgr, scopeCTEs, seenViews); ok {
				scopeCTEs[cte.Name] = &memTable{columns: cteCols}
			} else {
				delete(scopeCTEs, cte.Name)
			}
		}
	}
	var out []string
	for i, item := range sel.Select {
		if q, isQual := starQualifier(item); isQual {
			qCols, ok := qualifiedStarOrderedColumns(sel, q, mgr, scopeCTEs, seenViews)
			if !ok {
				return nil, false
			}
			out = append(out, qCols...)
			continue
		}
		if item.Star {
			fromCols, ok := collectOrderedTableRefColumnsSeen(sel.From, mgr, scopeCTEs, seenViews)
			if !ok {
				return nil, false
			}
			out = append(out, fromCols...)
			if sel.Unnest != nil && !sel.Unnest.AfterJoin {
				uCol := sel.Unnest.Alias
				if uCol == "" {
					uCol = sel.Unnest.Path
				}
				if uCol != "" {
					out = append(out, uCol)
				}
			}
			allJoins := make([]*JoinClause, 0, 1+len(sel.ExtraJoins))
			if sel.Join != nil {
				allJoins = append(allJoins, sel.Join)
			}
			allJoins = append(allJoins, sel.ExtraJoins...)
			for _, j := range allJoins {
				jRef := TableRef{Name: j.Table, Subquery: j.Subquery, TableFunc: j.TableFunc, Alias: j.Alias, ColumnAliases: j.ColumnAliases}
				jCols, ok := collectOrderedTableRefColumnsSeen(jRef, mgr, scopeCTEs, seenViews)
				if !ok {
					return nil, false
				}
				out = append(out, jCols...)
			}
			if sel.Unnest != nil && sel.Unnest.AfterJoin {
				uCol := sel.Unnest.Alias
				if uCol == "" {
					uCol = sel.Unnest.Path
				}
				if uCol != "" {
					out = append(out, uCol)
				}
			}
			continue
		}
		if item.Alias != "" {
			out = append(out, item.Alias)
			continue
		}
		if ident, ok := item.Expr.(*IdentExpr); ok && len(ident.Parts) > 0 {
			out = append(out, ident.Parts[len(ident.Parts)-1])
			continue
		}
		out = append(out, defaultExprName(item.Expr, fmt.Sprintf("col%d", i)))
	}
	return out, true
}

func collectSelectOutputColumns(sel *SelectStmt, mgr *collections.CollectionManager, ctes map[string]*memTable) (map[string]bool, bool) {
	return collectSelectOutputColumnsSeen(sel, mgr, ctes, nil)
}

func collectSelectOutputColumnsSeen(sel *SelectStmt, mgr *collections.CollectionManager, ctes map[string]*memTable, seenViews map[string]bool) (map[string]bool, bool) {
	if sel == nil {
		return nil, false
	}
	if selectHasQualifiedStar(sel) {
		ordered, ok := collectOrderedSelectOutputColumnsSeen(sel, mgr, ctes, seenViews)
		if !ok {
			return nil, false
		}
		cols := make(map[string]bool, len(ordered))
		for _, c := range ordered {
			cols[c] = true
		}
		return cols, true
	}
	scopeCTEs := ctes
	if len(sel.With) > 0 {
		scopeCTEs = make(map[string]*memTable, len(ctes)+len(sel.With))
		for k, v := range ctes {
			scopeCTEs[k] = v
		}
		for _, cte := range sel.With {
			if len(cte.Columns) > 0 {
				scopeCTEs[cte.Name] = &memTable{columns: cte.Columns}
			} else if cteCols, ok := collectSelectOutputColumnsSeen(cte.Query, mgr, scopeCTEs, seenViews); ok {
				colList := make([]string, 0, len(cteCols))
				for cn := range cteCols {
					colList = append(colList, cn)
				}
				scopeCTEs[cte.Name] = &memTable{columns: colList}
			} else {
				delete(scopeCTEs, cte.Name)
			}
		}
	}
	cols := make(map[string]bool, len(sel.Select))
	for i, item := range sel.Select {
		if item.Star {
			fromCols, ok := collectTableRefColumnsSeen(sel.From, mgr, scopeCTEs, seenViews)
			if !ok {
				return nil, false
			}
			for k := range fromCols {
				cols[k] = true
			}
			var allJoins []*JoinClause
			if sel.Join != nil {
				allJoins = append(allJoins, sel.Join)
			}
			allJoins = append(allJoins, sel.ExtraJoins...)
			for _, j := range allJoins {
				joinRef := TableRef{Name: j.Table, Subquery: j.Subquery, TableFunc: j.TableFunc, Alias: j.Alias, ColumnAliases: j.ColumnAliases}
				joinCols, ok := collectTableRefColumnsSeen(joinRef, mgr, scopeCTEs, seenViews)
				if !ok {
					return nil, false
				}
				for k := range joinCols {
					cols[k] = true
				}
			}
			if sel.Unnest != nil && sel.Unnest.Alias != "" {
				cols[sel.Unnest.Alias] = true
			}
			continue
		}
		if item.Alias != "" {
			cols[item.Alias] = true
			continue
		}
		if ident, ok := item.Expr.(*IdentExpr); ok && len(ident.Parts) > 0 {
			cols[ident.Parts[len(ident.Parts)-1]] = true
			continue
		}
		cols[defaultExprName(item.Expr, fmt.Sprintf("col%d", i))] = true
	}
	return cols, true
}

func exprRefsOuter(e Expr, outer *outerScope, innerAliases, innerCols map[string]bool, mgr *collections.CollectionManager, ctes map[string]*memTable) bool {
	return exprRefsOuterWithAliases(e, outer, innerAliases, innerCols, nil, mgr, ctes)
}

func exprRefsOuterWithAliases(e Expr, outer *outerScope, innerAliases, innerCols, localAliases map[string]bool, mgr *collections.CollectionManager, ctes map[string]*memTable) bool {
	if e == nil || outer == nil {
		return false
	}
	switch n := e.(type) {
	case *IdentExpr:
		if len(n.Parts) >= 3 {
			qual := n.Parts[0] + "." + n.Parts[1]
			if innerAliases[qual] || localAliases[qual] {
				return false
			}
			if outer.aliases[qual] {
				return true
			}
			if strings.EqualFold(n.Parts[0], "public") && !innerAliases[n.Parts[0]] && !localAliases[n.Parts[0]] && !outer.aliases[n.Parts[0]] {
				if innerAliases[n.Parts[1]] || localAliases[n.Parts[1]] {
					return false
				}
				if outer.aliases[n.Parts[1]] {
					return true
				}
			}
		}
		if len(n.Parts) >= 2 {
			root := n.Parts[0]
			if innerAliases[root] || localAliases[root] {
				return false
			}
			if outer.aliases[root] {
				return true
			}
			if innerCols != nil {
				return !innerCols[root] && outer.columns[root]
			}
			// Schemaless inner source: _id and _doc are always local on physical collections;
			// any other unqualified root matching an outer column is potentially correlated.
			if root == "_id" || root == "_doc" {
				return false
			}
			return outer.columns[root]
		}
		if len(n.Parts) == 1 {
			name := n.Parts[0]
			if localAliases[name] {
				return false
			}
			if innerCols != nil {
				return !innerCols[name] && outer.columns[name]
			}
			if name == "_id" || name == "_doc" {
				return false
			}
			return outer.columns[name]
		}
		return false
	case *BinaryExpr:
		return exprRefsOuterWithAliases(n.Left, outer, innerAliases, innerCols, localAliases, mgr, ctes) ||
			exprRefsOuterWithAliases(n.Right, outer, innerAliases, innerCols, localAliases, mgr, ctes)
	case *UnaryExpr:
		return exprRefsOuterWithAliases(n.Child, outer, innerAliases, innerCols, localAliases, mgr, ctes)
	case *BetweenExpr:
		return exprRefsOuterWithAliases(n.Child, outer, innerAliases, innerCols, localAliases, mgr, ctes) ||
			exprRefsOuterWithAliases(n.Low, outer, innerAliases, innerCols, localAliases, mgr, ctes) ||
			exprRefsOuterWithAliases(n.High, outer, innerAliases, innerCols, localAliases, mgr, ctes)
	case *InExpr:
		if exprRefsOuterWithAliases(n.Child, outer, innerAliases, innerCols, localAliases, mgr, ctes) {
			return true
		}
		for _, item := range n.List {
			if exprRefsOuterWithAliases(item, outer, innerAliases, innerCols, localAliases, mgr, ctes) {
				return true
			}
		}
		return false
	case *InSubqueryExpr:
		if exprRefsOuterWithAliases(n.Child, outer, innerAliases, innerCols, localAliases, mgr, ctes) {
			return true
		}
		nAliases, nCols := collectNestedSubqueryScope(n.Query, innerAliases, innerCols, mgr, ctes)
		return selectRefsOuter(n.Query, outer, nAliases, nCols, mgr, ctes)
	case *ExistsExpr:
		nAliases, nCols := collectNestedSubqueryScope(n.Query, innerAliases, innerCols, mgr, ctes)
		return selectRefsOuter(n.Query, outer, nAliases, nCols, mgr, ctes)
	case *SubqueryExpr:
		nAliases, nCols := collectNestedSubqueryScope(n.Query, innerAliases, innerCols, mgr, ctes)
		return selectRefsOuter(n.Query, outer, nAliases, nCols, mgr, ctes)
	case *LikeExpr:
		return exprRefsOuterWithAliases(n.Child, outer, innerAliases, innerCols, localAliases, mgr, ctes) ||
			exprRefsOuterWithAliases(n.Pattern, outer, innerAliases, innerCols, localAliases, mgr, ctes)
	case *JSONPathExpr:
		if id, ok := n.Target.(*IdentExpr); ok && len(id.Parts) == 1 {
			root := id.Parts[0]
			if innerAliases[root] || localAliases[root] || (innerCols != nil && innerCols[root]) {
				return false
			}
			if outer.aliases[root] {
				return true
			}
		}
		return exprRefsOuterWithAliases(n.Target, outer, innerAliases, innerCols, localAliases, mgr, ctes)
	case *FuncExpr:
		for i, a := range n.Args {
			if i == 0 && n.Name == "JSON_EXTRACT" {
				if id, ok := a.(*IdentExpr); ok && len(id.Parts) == 1 {
					root := id.Parts[0]
					if innerAliases[root] || localAliases[root] || (innerCols != nil && innerCols[root]) {
						continue
					}
					if outer.aliases[root] {
						return true
					}
				}
			}
			if exprRefsOuterWithAliases(a, outer, innerAliases, innerCols, localAliases, mgr, ctes) {
				return true
			}
		}
		return false
	case *CastExpr:
		return exprRefsOuterWithAliases(n.Expr, outer, innerAliases, innerCols, localAliases, mgr, ctes)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if exprRefsOuterWithAliases(elem, outer, innerAliases, innerCols, localAliases, mgr, ctes) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return exprRefsOuterWithAliases(n.Target, outer, innerAliases, innerCols, localAliases, mgr, ctes) ||
			exprRefsOuterWithAliases(n.Index, outer, innerAliases, innerCols, localAliases, mgr, ctes)
	case *CaseExpr:
		if exprRefsOuterWithAliases(n.Operand, outer, innerAliases, innerCols, localAliases, mgr, ctes) ||
			exprRefsOuterWithAliases(n.Else, outer, innerAliases, innerCols, localAliases, mgr, ctes) {
			return true
		}
		for _, w := range n.Whens {
			if exprRefsOuterWithAliases(w.Cond, outer, innerAliases, innerCols, localAliases, mgr, ctes) ||
				exprRefsOuterWithAliases(w.Result, outer, innerAliases, innerCols, localAliases, mgr, ctes) {
				return true
			}
		}
		return false
	case *WindowExpr:
		if exprRefsOuterWithAliases(n.Func, outer, innerAliases, innerCols, localAliases, mgr, ctes) {
			return true
		}
		for _, p := range n.Over.PartitionBy {
			if exprRefsOuterWithAliases(p, outer, innerAliases, innerCols, localAliases, mgr, ctes) {
				return true
			}
		}
		for _, o := range n.Over.OrderBy {
			if exprRefsOuterWithAliases(o.Expr, outer, innerAliases, innerCols, localAliases, mgr, ctes) {
				return true
			}
		}
		if n.Over.Frame != nil {
			if exprRefsOuterWithAliases(n.Over.Frame.Start.Offset, outer, innerAliases, innerCols, localAliases, mgr, ctes) ||
				exprRefsOuterWithAliases(n.Over.Frame.End.Offset, outer, innerAliases, innerCols, localAliases, mgr, ctes) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func collectNestedSubqueryScope(sub *SelectStmt, parentAliases, parentCols map[string]bool, mgr *collections.CollectionManager, ctes map[string]*memTable) (map[string]bool, map[string]bool) {
	subAliases, subCols := collectInnerScope(sub, mgr, ctes)
	mergedAliases := make(map[string]bool, len(parentAliases)+len(subAliases))
	for k := range parentAliases {
		mergedAliases[k] = true
	}
	for k := range subAliases {
		mergedAliases[k] = true
	}
	var mergedCols map[string]bool
	if parentCols != nil && subCols != nil {
		mergedCols = make(map[string]bool, len(parentCols)+len(subCols))
		for k := range parentCols {
			mergedCols[k] = true
		}
		for k := range subCols {
			mergedCols[k] = true
		}
	}
	return mergedAliases, mergedCols
}

func registerScopeSourceAlias(aliases map[string]bool, tableName, alias string) {
	if alias != "" {
		aliases[alias] = true
		if tableName != "" && strings.Contains(tableName, ".") && alias == bareTableQualifier(tableName) {
			aliases[tableName] = true
		}
	} else if tableName != "" {
		aliases[tableName] = true
	}
}

func joinRefsOuter(j *JoinClause, outer *outerScope, innerAliases, innerCols map[string]bool, mgr *collections.CollectionManager, ctes map[string]*memTable) bool {
	if j == nil || outer == nil {
		return false
	}
	if j.Subquery != nil {
		dAliases, dCols := collectInnerScope(j.Subquery, mgr, ctes)
		if selectRefsOuter(j.Subquery, outer, dAliases, dCols, mgr, ctes) {
			return true
		}
	}
	if j.TableFunc != nil {
		for _, arg := range j.TableFunc.Args {
			if exprRefsOuter(arg, outer, nil, nil, mgr, ctes) {
				return true
			}
		}
	}
	if j.OnExpr != nil && exprRefsOuter(j.OnExpr, outer, innerAliases, innerCols, mgr, ctes) {
		return true
	}
	for _, f := range []string{j.LeftField, j.RightField} {
		if f == "" {
			continue
		}
		if exprRefsOuter(&IdentExpr{Parts: strings.Split(f, ".")}, outer, innerAliases, innerCols, mgr, ctes) {
			return true
		}
	}
	return false
}

func selectRefsOuter(sub *SelectStmt, outer *outerScope, innerAliases, innerCols map[string]bool, mgr *collections.CollectionManager, ctes map[string]*memTable) bool {
	if sub == nil || outer == nil {
		return false
	}
	scopeCTEs := ctes
	if len(sub.With) > 0 {
		scopeCTEs = make(map[string]*memTable, len(ctes)+len(sub.With))
		for k, v := range ctes {
			scopeCTEs[k] = v
		}
		for _, cte := range sub.With {
			if cte.Query != nil {
				cAliases, cCols := collectInnerScope(cte.Query, mgr, scopeCTEs)
				if selectRefsOuter(cte.Query, outer, cAliases, cCols, mgr, scopeCTEs) {
					return true
				}
			}
			advanceLocalCTESchema(scopeCTEs, cte, mgr)
		}
	}
	if sub.recursive != nil && sub.recursive.term != nil {
		termCTEs := make(map[string]*memTable, len(scopeCTEs)+1)
		for k, v := range scopeCTEs {
			termCTEs[k] = v
		}
		advanceLocalCTESchema(termCTEs, &CTEDef{Name: sub.recursive.name, Columns: sub.recursive.columns, Query: sub}, mgr)
		tAliases, tCols := collectInnerScope(sub.recursive.term, mgr, termCTEs)
		if selectRefsOuter(sub.recursive.term, outer, tAliases, tCols, mgr, termCTEs) {
			return true
		}
	}
	if joinRefsOuter(sub.Join, outer, innerAliases, innerCols, mgr, scopeCTEs) {
		return true
	}
	for _, ej := range sub.ExtraJoins {
		if joinRefsOuter(ej, outer, innerAliases, innerCols, mgr, scopeCTEs) {
			return true
		}
	}
	if sub.Unnest != nil && sub.Unnest.Path != "" {
		// Check UNNEST input against sources available before UNNEST emits its output alias.
		uAliases, uCols := innerAliases, innerCols
		if sub.Unnest.Alias != "" {
			preAliases, preCols := collectInnerScopeWithUnnest(sub, mgr, scopeCTEs, false)
			if !preAliases[sub.Unnest.Alias] && innerAliases[sub.Unnest.Alias] {
				uAliases = make(map[string]bool, len(innerAliases))
				for k, v := range innerAliases {
					if k != sub.Unnest.Alias {
						uAliases[k] = v
					}
				}
			}
			if preCols != nil && !preCols[sub.Unnest.Alias] && innerCols != nil && innerCols[sub.Unnest.Alias] {
				uCols = make(map[string]bool, len(innerCols))
				for k, v := range innerCols {
					if k != sub.Unnest.Alias {
						uCols[k] = v
					}
				}
			}
		}
		if exprRefsOuter(&IdentExpr{Parts: strings.Split(sub.Unnest.Path, ".")}, outer, uAliases, uCols, mgr, scopeCTEs) {
			return true
		}
	}
	if sub.From.Subquery != nil {
		dAliases, dCols := collectInnerScope(sub.From.Subquery, mgr, scopeCTEs)
		if selectRefsOuter(sub.From.Subquery, outer, dAliases, dCols, mgr, scopeCTEs) {
			return true
		}
	}
	if sub.From.TableFunc != nil {
		for _, arg := range sub.From.TableFunc.Args {
			if exprRefsOuter(arg, outer, nil, nil, mgr, scopeCTEs) {
				return true
			}
		}
	}
	for _, item := range sub.Select {
		if !item.Star && exprRefsOuter(item.Expr, outer, innerAliases, innerCols, mgr, scopeCTEs) {
			return true
		}
	}
	// Select carries only VALUES row 0; walk every row.
	for _, row := range sub.Values {
		for _, e := range row {
			if exprRefsOuter(e, outer, innerAliases, innerCols, mgr, scopeCTEs) {
				return true
			}
		}
	}
	if exprRefsOuter(sub.Where, outer, innerAliases, innerCols, mgr, scopeCTEs) {
		return true
	}
	allAliases, unambigAliases, hasAgg := collectSelectAliases(sub)
	for _, ge := range sub.GroupBy {
		if groupByExprRefsOuter(ge, outer, innerAliases, innerCols, unambigAliases, mgr, scopeCTEs) {
			return true
		}
	}
	if exprRefsOuterWithAliases(sub.Having, outer, innerAliases, innerCols, unambigAliases, mgr, scopeCTEs) {
		return true
	}
	for _, ob := range sub.OrderBy {
		if orderByExprRefsOuter(ob.Expr, outer, innerAliases, innerCols, allAliases, unambigAliases, hasAgg, mgr, scopeCTEs) {
			return true
		}
	}
	return false
}

func collectSelectAliases(sub *SelectStmt) (allAliases, unambigAliases map[string]bool, hasAgg bool) {
	hasAgg = len(sub.GroupBy) > 0 || sub.Having != nil
	seen := make(map[string]int, len(sub.Select))
	for _, item := range sub.Select {
		if item.Star {
			continue
		}
		if !hasAgg && containsNonWindowAggregate(item.Expr) {
			hasAgg = true
		}
		if item.Alias != "" {
			seen[item.Alias]++
		}
	}
	if !hasAgg {
		for _, ob := range sub.OrderBy {
			if containsNonWindowAggregate(ob.Expr) {
				hasAgg = true
				break
			}
		}
	}
	if len(seen) > 0 {
		allAliases = make(map[string]bool, len(seen))
		unambigAliases = make(map[string]bool, len(seen))
		for k, cnt := range seen {
			allAliases[k] = true
			if cnt == 1 {
				unambigAliases[k] = true
			}
		}
	}
	return allAliases, unambigAliases, hasAgg
}

func groupByExprRefsOuter(ge Expr, outer *outerScope, innerAliases, innerCols, unambigAliases map[string]bool, mgr *collections.CollectionManager, scopeCTEs map[string]*memTable) bool {
	if id, ok := ge.(*IdentExpr); ok && len(id.Parts) == 1 && unambigAliases[id.Parts[0]] {
		return false
	}
	return exprRefsOuter(ge, outer, innerAliases, innerCols, mgr, scopeCTEs)
}

func orderByExprRefsOuter(oe Expr, outer *outerScope, innerAliases, innerCols, allAliases, unambigAliases map[string]bool, hasAgg bool, mgr *collections.CollectionManager, scopeCTEs map[string]*memTable) bool {
	if id, ok := oe.(*IdentExpr); ok && len(id.Parts) == 1 && allAliases[id.Parts[0]] {
		return false
	}
	if hasAgg {
		return exprRefsOuterWithAliases(oe, outer, innerAliases, innerCols, unambigAliases, mgr, scopeCTEs)
	}
	return exprRefsOuter(oe, outer, innerAliases, innerCols, mgr, scopeCTEs)
}

func exprRefsInner(e Expr, innerAliases, innerCols map[string]bool, outer *outerScope) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *IdentExpr:
		if len(n.Parts) >= 2 {
			root := n.Parts[0]
			if innerAliases[root] {
				return true
			}
			if outer != nil && outer.aliases[root] {
				return false
			}
			if innerCols != nil {
				return innerCols[root]
			}
			// Schemaless inner source: any unqualified root may exist on inner documents.
			return true
		}
		if len(n.Parts) == 1 {
			if innerCols != nil {
				return innerCols[n.Parts[0]]
			}
			// Schemaless inner source: any unqualified identifier may exist on inner documents.
			return true
		}
		return false
	case *BinaryExpr:
		return exprRefsInner(n.Left, innerAliases, innerCols, outer) || exprRefsInner(n.Right, innerAliases, innerCols, outer)
	case *UnaryExpr:
		return exprRefsInner(n.Child, innerAliases, innerCols, outer)
	case *BetweenExpr:
		return exprRefsInner(n.Child, innerAliases, innerCols, outer) ||
			exprRefsInner(n.Low, innerAliases, innerCols, outer) ||
			exprRefsInner(n.High, innerAliases, innerCols, outer)
	case *InExpr:
		if exprRefsInner(n.Child, innerAliases, innerCols, outer) {
			return true
		}
		for _, item := range n.List {
			if exprRefsInner(item, innerAliases, innerCols, outer) {
				return true
			}
		}
		return false
	case *InSubqueryExpr:
		return exprRefsInner(n.Child, innerAliases, innerCols, outer)
	case *LikeExpr:
		return exprRefsInner(n.Child, innerAliases, innerCols, outer) || exprRefsInner(n.Pattern, innerAliases, innerCols, outer)
	case *JSONPathExpr:
		if id, ok := n.Target.(*IdentExpr); ok && len(id.Parts) == 1 {
			root := id.Parts[0]
			if innerAliases[root] || (innerCols != nil && innerCols[root]) {
				return true
			}
			if outer != nil && outer.aliases[root] {
				return false
			}
		}
		return exprRefsInner(n.Target, innerAliases, innerCols, outer)
	case *FuncExpr:
		for i, a := range n.Args {
			if i == 0 && n.Name == "JSON_EXTRACT" {
				if id, ok := a.(*IdentExpr); ok && len(id.Parts) == 1 {
					root := id.Parts[0]
					if innerAliases[root] || (innerCols != nil && innerCols[root]) {
						return true
					}
					if outer != nil && outer.aliases[root] {
						continue
					}
				}
			}
			if exprRefsInner(a, innerAliases, innerCols, outer) {
				return true
			}
		}
		return false
	case *CastExpr:
		return exprRefsInner(n.Expr, innerAliases, innerCols, outer)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if exprRefsInner(elem, innerAliases, innerCols, outer) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return exprRefsInner(n.Target, innerAliases, innerCols, outer) ||
			exprRefsInner(n.Index, innerAliases, innerCols, outer)
	case *CaseExpr:
		if exprRefsInner(n.Operand, innerAliases, innerCols, outer) || exprRefsInner(n.Else, innerAliases, innerCols, outer) {
			return true
		}
		for _, w := range n.Whens {
			if exprRefsInner(w.Cond, innerAliases, innerCols, outer) || exprRefsInner(w.Result, innerAliases, innerCols, outer) {
				return true
			}
		}
		return false
	case *WindowExpr:
		if exprRefsInner(n.Func, innerAliases, innerCols, outer) {
			return true
		}
		for _, p := range n.Over.PartitionBy {
			if exprRefsInner(p, innerAliases, innerCols, outer) {
				return true
			}
		}
		for _, o := range n.Over.OrderBy {
			if exprRefsInner(o.Expr, innerAliases, innerCols, outer) {
				return true
			}
		}
		if n.Over.Frame != nil {
			if exprRefsInner(n.Over.Frame.Start.Offset, innerAliases, innerCols, outer) ||
				exprRefsInner(n.Over.Frame.End.Offset, innerAliases, innerCols, outer) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func splitAndConjuncts(e Expr) []Expr {
	if e == nil {
		return nil
	}
	if bin, ok := e.(*BinaryExpr); ok && bin.Op == query.OpAnd {
		return append(splitAndConjuncts(bin.Left), splitAndConjuncts(bin.Right)...)
	}
	return []Expr{e}
}

func combineAndConjuncts(conjs []Expr) Expr {
	if len(conjs) == 0 {
		return nil
	}
	cur := conjs[0]
	for i := 1; i < len(conjs); i++ {
		cur = &BinaryExpr{Op: query.OpAnd, Left: cur, Right: conjs[i]}
	}
	return cur
}

func collectMemTableCols(tbl *memTable) map[string]bool {
	cols := make(map[string]bool, len(tbl.columns))
	for i, c := range tbl.columns {
		if i < len(tbl.hidden) && tbl.hidden[i] {
			continue
		}
		cols[c] = true
	}
	return cols
}

func (ec *extendedExecCtx) resolveInnerScope(sub *SelectStmt, outer *outerScope, scopeCTEs map[string]*memTable) (map[string]bool, map[string]bool, error) {
	return ec.resolveInnerScopeWithUnnest(sub, outer, scopeCTEs, true, nil)
}

func (ec *extendedExecCtx) resolveInnerScopeWithUnnest(sub *SelectStmt, outer *outerScope, scopeCTEs map[string]*memTable, includeUnnest bool, unnestPathExpr Expr) (map[string]bool, map[string]bool, error) {
	innerAliases, innerCols := collectInnerScopeWithUnnest(sub, ec.mgr, scopeCTEs, includeUnnest)
	if innerCols != nil {
		return innerAliases, innerCols, nil
	}
	// Only materialize schemaless inner sources when an outer reference is actually
	// possible; uncorrelated subqueries (e.g. LIMIT 0 over a huge schemaless collection)
	// must not scan the source just to classify correlation.
	if outer == nil {
		return innerAliases, nil, nil
	}
	if unnestPathExpr != nil {
		if !exprRefsOuter(unnestPathExpr, outer, innerAliases, nil, ec.mgr, scopeCTEs) {
			return innerAliases, nil, nil
		}
	} else if !selectRefsOuter(sub, outer, innerAliases, nil, ec.mgr, scopeCTEs) {
		return innerAliases, nil, nil
	}

	// Build local CTE scope (keeping unknown-schema local CTE names distinct from
	// physical collections so a local CTE is never misresolved via loadTableSource).
	effCTEs := scopeCTEs
	localCTENames := make(map[string]bool, len(sub.With))
	if len(sub.With) > 0 {
		effCTEs = make(map[string]*memTable, len(scopeCTEs)+len(sub.With))
		for k, v := range scopeCTEs {
			effCTEs[k] = v
		}
		for _, cte := range sub.With {
			localCTENames[cte.Name] = true
			advanceLocalCTESchema(effCTEs, cte, ec.mgr)
		}
		// Materialize local CTEs in declaration order whenever any local CTE has
		// an unknown schema so dependent CTEs (e.g. b referencing earlier CTE a)
		// resolve their dependencies in the exact same local CTE environment.
		needMatCTE := false
		for _, cte := range sub.With {
			if cte.Query != nil {
				if _, hasSchema := effCTEs[cte.Name]; !hasSchema {
					needMatCTE = true
					break
				}
			}
		}
		if needMatCTE {
			prevCTEs := ec.ctes
			matCTEs := make(map[string]*memTable, len(ec.ctes)+len(sub.With))
			for k, v := range ec.ctes {
				matCTEs[k] = v
			}
			ec.ctes = matCTEs
			for _, cte := range sub.With {
				if cte.Query == nil {
					continue
				}
				cAliases, cCols, cErr := ec.resolveInnerScope(cte.Query, outer, matCTEs)
				if cErr != nil {
					ec.ctes = prevCTEs
					return nil, nil, cErr
				}
				if selectRefsOuter(cte.Query, outer, cAliases, cCols, ec.mgr, matCTEs) {
					continue
				}
				tbl, evalErr := ec.evalSelect(cte.Query, nil)
				if evalErr != nil {
					ec.ctes = prevCTEs
					return nil, nil, evalErr
				}
				matCTEs[cte.Name] = tbl
				colMap := collectMemTableCols(tbl)
				colList := make([]string, 0, len(colMap))
				for cn := range colMap {
					colList = append(colList, cn)
				}
				effCTEs[cte.Name] = &memTable{columns: colList}
			}
			ec.ctes = prevCTEs
		}
	}

	// Resolve materialized column names for schemaless inner collections/views
	// so unqualified correlation checks classify local vs outer columns accurately.
	fromCols, fromKnown := collectTableRefColumns(sub.From, ec.mgr, effCTEs)
	if !fromKnown && sub.From.Subquery == nil && sub.From.Name != "" && effCTEs[sub.From.Name] == nil && !localCTENames[sub.From.Name] {
		tbl, err := ec.loadTableSource(sub.From.Name, sub.From.Alias)
		if err != nil {
			return nil, nil, err
		}
		fromCols = collectMemTableCols(tbl)
		if _, openErr := ec.mgr.OpenCollection(sub.From.Name); openErr == nil {
			fromCols["_doc"] = true
		}
		fromKnown = true
	}
	if !fromKnown {
		return innerAliases, nil, nil
	}
	var allJoins []*JoinClause
	if sub.Join != nil {
		allJoins = append(allJoins, sub.Join)
	}
	allJoins = append(allJoins, sub.ExtraJoins...)

	var cols map[string]bool
	if len(allJoins) == 0 {
		cols = fromCols
	} else {
		cols = make(map[string]bool, len(fromCols))
		for k := range fromCols {
			cols[k] = true
		}
		for _, j := range allJoins {
			joinRef := TableRef{Name: j.Table, Subquery: j.Subquery, TableFunc: j.TableFunc, Alias: j.Alias, ColumnAliases: j.ColumnAliases}
			joinCols, joinKnown := collectTableRefColumns(joinRef, ec.mgr, effCTEs)
			if !joinKnown && j.Subquery == nil && j.Table != "" && effCTEs[j.Table] == nil && !localCTENames[j.Table] {
				tbl, err := ec.loadTableSource(j.Table, j.Alias)
				if err != nil {
					return nil, nil, err
				}
				joinCols = collectMemTableCols(tbl)
				if _, openErr := ec.mgr.OpenCollection(j.Table); openErr == nil {
					joinCols["_doc"] = true
				}
				joinKnown = true
			}
			if !joinKnown {
				return innerAliases, nil, nil
			}
			for k := range joinCols {
				cols[k] = true
			}
		}
	}
	if includeUnnest && sub.Unnest != nil && sub.Unnest.Alias != "" {
		cols[sub.Unnest.Alias] = true
	}
	return innerAliases, cols, nil
}

func (ec *extendedExecCtx) resolveSubqueriesInExpr(e Expr, outer *outerScope, outerTbl *memTable) (Expr, error) {
	if e == nil {
		return nil, nil
	}
	switch n := e.(type) {
	case *SubqueryExpr:
		innerAliases, innerCols, err := ec.resolveInnerScope(n.Query, outer, ec.ctes)
		if err != nil {
			return nil, err
		}
		if selectRefsOuter(n.Query, outer, innerAliases, innerCols, ec.mgr, ec.ctes) {
			return nil, fmt.Errorf("%w: correlated scalar subqueries are not supported", ErrUnsupportedSQL)
		}
		tbl, err := ec.evalSelect(n.Query, nil)
		if err != nil {
			return nil, err
		}
		if len(tbl.columns) != 1 {
			return nil, fmt.Errorf("%w: scalar subquery must return exactly 1 column, got %d", ErrSyntax, len(tbl.columns))
		}
		if len(tbl.rows) == 0 {
			return &LiteralExpr{Val: query.NullValue(), AsPGArray: tbl.isPGArray(0)}, nil
		}
		if len(tbl.rows) > 1 {
			return nil, fmt.Errorf("treedb/sql: scalar subquery returned more than one row (%d rows)", len(tbl.rows))
		}
		return &LiteralExpr{Val: tbl.rows[0][0], AsPGArray: tbl.isPGArray(0)}, nil

	case *InSubqueryExpr:
		innerAliases, innerCols, err := ec.resolveInnerScope(n.Query, outer, ec.ctes)
		if err != nil {
			return nil, err
		}
		if selectRefsOuter(n.Query, outer, innerAliases, innerCols, ec.mgr, ec.ctes) {
			return nil, fmt.Errorf("%w: correlated IN subqueries are not supported", ErrUnsupportedSQL)
		}
		ch, err := ec.resolveSubqueriesInExpr(n.Child, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		tbl, err := ec.evalSelect(n.Query, nil)
		if err != nil {
			return nil, err
		}
		if len(tbl.columns) != 1 {
			return nil, fmt.Errorf("%w: IN subquery must return exactly 1 column, got %d", ErrSyntax, len(tbl.columns))
		}
		valSlotBytes := int64(unsafe.Sizeof(query.Value{}))
		if nRows := int64(len(tbl.rows)); nRows > 0 {
			// Reserve copied Values slice + compileCustomMemExpr hash-bucket lookup storage.
			if err := ec.budget.addBytes(nRows*(2*valSlotBytes+32) + 64); err != nil {
				return nil, err
			}
		}
		vals := make([]query.Value, 0, len(tbl.rows))
		hasNull := false
		for _, r := range tbl.rows {
			if r[0].IsNullOrMissing() {
				hasNull = true
			} else {
				if extra := estimateValueBytes(r[0]) - valSlotBytes; extra > 0 {
					if err := ec.budget.addBytes(extra); err != nil {
						return nil, err
					}
				}
				vals = append(vals, r[0])
			}
		}
		return &resolvedInSubqueryExpr{
			Child:   ch,
			Values:  vals,
			HasNull: hasNull,
			Negated: n.Negated,
		}, nil

	case *ExistsExpr:
		return ec.resolveExistsSubquery(n, outer)

	case *BinaryExpr:
		l, err := ec.resolveSubqueriesInExpr(n.Left, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		r, err := ec.resolveSubqueriesInExpr(n.Right, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		if l == n.Left && r == n.Right {
			return n, nil
		}
		return &BinaryExpr{Op: n.Op, Left: l, Right: r}, nil

	case *UnaryExpr:
		ch, err := ec.resolveSubqueriesInExpr(n.Child, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		if ch == n.Child {
			return n, nil
		}
		return &UnaryExpr{Op: n.Op, Child: ch}, nil

	case *BetweenExpr:
		ch, err := ec.resolveSubqueriesInExpr(n.Child, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		lo, err := ec.resolveSubqueriesInExpr(n.Low, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		hi, err := ec.resolveSubqueriesInExpr(n.High, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		return &BetweenExpr{Child: ch, Low: lo, High: hi, Negated: n.Negated}, nil

	case *InExpr:
		ch, err := ec.resolveSubqueriesInExpr(n.Child, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		list := make([]Expr, len(n.List))
		for i, item := range n.List {
			ri, err := ec.resolveSubqueriesInExpr(item, outer, outerTbl)
			if err != nil {
				return nil, err
			}
			list[i] = ri
		}
		return &InExpr{Child: ch, List: list, Negated: n.Negated}, nil

	case *LikeExpr:
		ch, err := ec.resolveSubqueriesInExpr(n.Child, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		pat, err := ec.resolveSubqueriesInExpr(n.Pattern, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		return &LikeExpr{Child: ch, Pattern: pat, CaseInsensitive: n.CaseInsensitive, Negated: n.Negated}, nil

	case *FuncExpr:
		args := make([]Expr, len(n.Args))
		changed := false
		for i, a := range n.Args {
			ra, err := ec.resolveSubqueriesInExpr(a, outer, outerTbl)
			if err != nil {
				return nil, err
			}
			args[i] = ra
			if ra != a {
				changed = true
			}
		}
		if !changed {
			return n, nil
		}
		cp := *n
		cp.Args = args
		return &cp, nil

	case *CastExpr:
		ch, err := ec.resolveSubqueriesInExpr(n.Expr, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		return &CastExpr{Expr: ch, TargetType: n.TargetType}, nil

	case *ArrayExpr:
		elems := make([]Expr, len(n.Elements))
		changed := false
		for i, elem := range n.Elements {
			re, err := ec.resolveSubqueriesInExpr(elem, outer, outerTbl)
			if err != nil {
				return nil, err
			}
			elems[i] = re
			if re != elem {
				changed = true
			}
		}
		if !changed {
			return n, nil
		}
		return &ArrayExpr{Elements: elems}, nil

	case *SubscriptExpr:
		t, err := ec.resolveSubqueriesInExpr(n.Target, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		idx, err := ec.resolveSubqueriesInExpr(n.Index, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		if t == n.Target && idx == n.Index {
			return n, nil
		}
		return &SubscriptExpr{Target: t, Index: idx}, nil

	case *CaseExpr:
		op, err := ec.resolveSubqueriesInExpr(n.Operand, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		el, err := ec.resolveSubqueriesInExpr(n.Else, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		whens := make([]CaseWhen, len(n.Whens))
		for i, w := range n.Whens {
			c, err := ec.resolveSubqueriesInExpr(w.Cond, outer, outerTbl)
			if err != nil {
				return nil, err
			}
			r, err := ec.resolveSubqueriesInExpr(w.Result, outer, outerTbl)
			if err != nil {
				return nil, err
			}
			whens[i] = CaseWhen{Cond: c, Result: r}
		}
		return &CaseExpr{Operand: op, Whens: whens, Else: el}, nil

	case *WindowExpr:
		fnExpr, err := ec.resolveSubqueriesInExpr(n.Func, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		overCopy := *n.Over
		if len(n.Over.PartitionBy) > 0 {
			partBy := make([]Expr, len(n.Over.PartitionBy))
			for i, p := range n.Over.PartitionBy {
				rp, err := ec.resolveSubqueriesInExpr(p, outer, outerTbl)
				if err != nil {
					return nil, err
				}
				partBy[i] = rp
			}
			overCopy.PartitionBy = partBy
		}
		if len(n.Over.OrderBy) > 0 {
			orderBy := make([]OrderByItem, len(n.Over.OrderBy))
			for i, ob := range n.Over.OrderBy {
				ro, err := ec.resolveSubqueriesInExpr(ob.Expr, outer, outerTbl)
				if err != nil {
					return nil, err
				}
				item := ob
				item.Expr = ro
				orderBy[i] = item
			}
			overCopy.OrderBy = orderBy
		}
		if n.Over.Frame != nil {
			fc := *n.Over.Frame
			if fc.Start.Offset != nil {
				rs, err := ec.resolveSubqueriesInExpr(fc.Start.Offset, outer, outerTbl)
				if err != nil {
					return nil, err
				}
				fc.Start.Offset = rs
			}
			if fc.End.Offset != nil {
				re, err := ec.resolveSubqueriesInExpr(fc.End.Offset, outer, outerTbl)
				if err != nil {
					return nil, err
				}
				fc.End.Offset = re
			}
			overCopy.Frame = &fc
		}
		return &WindowExpr{Func: fnExpr.(*FuncExpr), Over: &overCopy}, nil

	case *JSONPathExpr:
		t, err := ec.resolveSubqueriesInExpr(n.Target, outer, outerTbl)
		if err != nil {
			return nil, err
		}
		if t == n.Target {
			return n, nil
		}
		return &JSONPathExpr{Target: t, Path: n.Path, AsText: n.AsText}, nil

	default:
		return e, nil
	}
}

func (ec *extendedExecCtx) resolveExistsSubquery(ex *ExistsExpr, outer *outerScope) (Expr, error) {
	sub := ex.Query
	scopeCTEs := ec.ctes
	if len(sub.With) > 0 {
		scopeCTEs = make(map[string]*memTable, len(ec.ctes)+len(sub.With))
		for k, v := range ec.ctes {
			scopeCTEs[k] = v
		}
		for _, cte := range sub.With {
			if cte.Query != nil {
				cAliases, cCols := collectInnerScope(cte.Query, ec.mgr, scopeCTEs)
				if selectRefsOuter(cte.Query, outer, cAliases, cCols, ec.mgr, scopeCTEs) {
					return nil, fmt.Errorf("%w: correlated EXISTS does not support outer references in CTEs", ErrUnsupportedSQL)
				}
			}
			advanceLocalCTESchema(scopeCTEs, cte, ec.mgr)
		}
	}
	innerAliases, innerCols, err := ec.resolveInnerScope(sub, outer, scopeCTEs)
	if err != nil {
		return nil, err
	}

	// Non-WHERE clauses referencing outer are unsupported.
	if sub.From.Subquery != nil {
		dAliases, dCols := collectInnerScope(sub.From.Subquery, ec.mgr, scopeCTEs)
		if selectRefsOuter(sub.From.Subquery, outer, dAliases, dCols, ec.mgr, scopeCTEs) {
			return nil, fmt.Errorf("%w: correlated EXISTS does not support outer references in derived FROM", ErrUnsupportedSQL)
		}
	}
	if sub.From.TableFunc != nil {
		for _, arg := range sub.From.TableFunc.Args {
			if exprRefsOuter(arg, outer, nil, nil, ec.mgr, scopeCTEs) {
				return nil, fmt.Errorf("%w: correlated EXISTS does not support outer references in table function arguments", ErrUnsupportedSQL)
			}
		}
	}
	if joinRefsOuter(sub.Join, outer, innerAliases, innerCols, ec.mgr, scopeCTEs) {
		return nil, fmt.Errorf("%w: correlated EXISTS does not support outer references in JOIN ON", ErrUnsupportedSQL)
	}
	for _, ej := range sub.ExtraJoins {
		if joinRefsOuter(ej, outer, innerAliases, innerCols, ec.mgr, scopeCTEs) {
			return nil, fmt.Errorf("%w: correlated EXISTS does not support outer references in JOIN ON", ErrUnsupportedSQL)
		}
	}
	if sub.Unnest != nil && sub.Unnest.Path != "" {
		unnestExpr := &IdentExpr{Parts: strings.Split(sub.Unnest.Path, ".")}
		preAliases, preCols, err := ec.resolveInnerScopeWithUnnest(sub, outer, scopeCTEs, false, unnestExpr)
		if err != nil {
			return nil, err
		}
		if exprRefsOuter(unnestExpr, outer, preAliases, preCols, ec.mgr, scopeCTEs) {
			return nil, fmt.Errorf("%w: correlated EXISTS does not support outer references in UNNEST", ErrUnsupportedSQL)
		}
	}
	for _, item := range sub.Select {
		if !item.Star && exprRefsOuter(item.Expr, outer, innerAliases, innerCols, ec.mgr, scopeCTEs) {
			return nil, fmt.Errorf("%w: correlated EXISTS only supports equality predicates in WHERE", ErrUnsupportedSQL)
		}
	}
	allAliases, unambigAliases, hasAgg := collectSelectAliases(sub)
	for _, ge := range sub.GroupBy {
		if groupByExprRefsOuter(ge, outer, innerAliases, innerCols, unambigAliases, ec.mgr, scopeCTEs) {
			return nil, fmt.Errorf("%w: correlated EXISTS does not support outer references in GROUP BY", ErrUnsupportedSQL)
		}
	}
	if exprRefsOuterWithAliases(sub.Having, outer, innerAliases, innerCols, unambigAliases, ec.mgr, scopeCTEs) {
		return nil, fmt.Errorf("%w: correlated EXISTS does not support outer references in HAVING", ErrUnsupportedSQL)
	}
	for _, ob := range sub.OrderBy {
		if orderByExprRefsOuter(ob.Expr, outer, innerAliases, innerCols, allAliases, unambigAliases, hasAgg, ec.mgr, scopeCTEs) {
			return nil, fmt.Errorf("%w: correlated EXISTS does not support outer references in ORDER BY", ErrUnsupportedSQL)
		}
	}

	// Uncorrelated EXISTS: evaluate once.
	if !exprRefsOuter(sub.Where, outer, innerAliases, innerCols, ec.mgr, scopeCTEs) {
		evalSub := *sub
		if evalSub.Limit == nil && evalSub.Offset == nil && len(evalSub.GroupBy) == 0 && evalSub.Having == nil {
			evalSub.Limit = &LiteralExpr{Val: query.Int64Value(1)}
		}
		tbl, err := ec.evalSelect(&evalSub, nil)
		if err != nil {
			return nil, err
		}
		res := len(tbl.rows) > 0
		if ex.Negated {
			res = !res
		}
		return &LiteralExpr{Val: query.BoolValue(res)}, nil
	}

	// Correlated EXISTS: only allow simple equality conjuncts (inner.fk = outer.pk).
	if len(sub.GroupBy) > 0 || sub.Having != nil || sub.Limit != nil || sub.Offset != nil {
		return nil, fmt.Errorf("%w: correlated EXISTS with GROUP BY/HAVING/LIMIT/OFFSET is not supported", ErrUnsupportedSQL)
	}

	// Validate the correlation predicate shape before any scalar-aggregate shortcut
	// so unsupported correlated inequalities (e.g. i.x < o.id) are always rejected.
	conjs := splitAndConjuncts(sub.Where)
	var innerOnly []Expr
	var innerCorrExprs []Expr
	var outerCorrExprs []Expr

	for _, conj := range conjs {
		if !exprRefsOuter(conj, outer, innerAliases, innerCols, ec.mgr, scopeCTEs) {
			innerOnly = append(innerOnly, conj)
			continue
		}
		bin, ok := conj.(*BinaryExpr)
		if !ok || bin.Op != query.OpEq {
			return nil, fmt.Errorf("%w: correlated EXISTS only supports equality predicates (inner.col = outer.col)", ErrUnsupportedSQL)
		}
		lOuter := exprRefsOuter(bin.Left, outer, innerAliases, innerCols, ec.mgr, scopeCTEs)
		rOuter := exprRefsOuter(bin.Right, outer, innerAliases, innerCols, ec.mgr, scopeCTEs)
		lInner := exprRefsInner(bin.Left, innerAliases, innerCols, outer)
		rInner := exprRefsInner(bin.Right, innerAliases, innerCols, outer)
		if lOuter && !lInner && !rOuter {
			outerCorrExprs = append(outerCorrExprs, bin.Left)
			innerCorrExprs = append(innerCorrExprs, bin.Right)
		} else if rOuter && !rInner && !lOuter {
			outerCorrExprs = append(outerCorrExprs, bin.Right)
			innerCorrExprs = append(innerCorrExprs, bin.Left)
		} else {
			return nil, fmt.Errorf("%w: correlated EXISTS equality must equate an inner expression to an outer expression", ErrUnsupportedSQL)
		}
	}
	if len(innerCorrExprs) == 0 {
		return nil, fmt.Errorf("%w: correlated EXISTS requires an equality predicate referencing an outer column", ErrUnsupportedSQL)
	}

	// Scalar aggregate without GROUP BY / HAVING / LIMIT / OFFSET always produces
	// 1 row even when 0 inner rows match the correlation predicate, so EXISTS is
	// unconditionally true (and NOT EXISTS unconditionally false) once the
	// correlation predicate and inner source are validated.
	hasScalarAgg := false
	for _, item := range sub.Select {
		if !item.Star && containsNonWindowAggregate(item.Expr) {
			hasScalarAgg = true
			break
		}
	}
	if !hasScalarAgg {
		for _, ob := range sub.OrderBy {
			if containsNonWindowAggregate(ob.Expr) {
				hasScalarAgg = true
				break
			}
		}
	}
	if hasScalarAgg {
		if len(sub.With) > 0 {
			prevCTEs := make(map[string]*memTable, len(ec.ctes))
			for k, v := range ec.ctes {
				prevCTEs[k] = v
			}
			defer func() { ec.ctes = prevCTEs }()
			for _, cte := range sub.With {
				mat, err := ec.evalSelect(cte.Query, nil)
				if err != nil {
					return nil, err
				}
				if len(cte.Columns) > 0 {
					if len(cte.Columns) != len(mat.columns) {
						return nil, fmt.Errorf("%w: CTE %q declares %d columns, query produces %d", ErrSyntax, cte.Name, len(cte.Columns), len(mat.columns))
					}
					renamed := newMemTable(cte.Columns)
					renamed.asPGArrayCols = mat.asPGArrayCols
					renamed.asJSONBCols = mat.asJSONBCols
					renamed.rows = mat.rows
					mat = renamed
				} else {
					mat = normalizeDerivedMemTable(mat, cte.Query)
				}
				ec.ctes[cte.Name] = mat
			}
		}
		if sub.From.TableFunc != nil {
			if _, err := ec.evalTableFunc(sub.From.TableFunc, sub.From.Alias, sub.From.ColumnAliases, nil); err != nil {
				return nil, err
			}
		} else if sub.From.Subquery != nil {
			if _, err := ec.evalSelect(sub.From.Subquery, nil); err != nil {
				return nil, err
			}
		} else if sub.From.Name != "" {
			if _, err := ec.loadTableSource(sub.From.Name, sub.From.Alias); err != nil {
				return nil, err
			}
		}
		validateJoinSource := func(j *JoinClause) error {
			if j.TableFunc != nil {
				_, err := ec.evalTableFunc(j.TableFunc, j.Alias, j.ColumnAliases, nil)
				return err
			}
			if j.Subquery != nil {
				_, err := ec.evalSelect(j.Subquery, outer)
				return err
			}
			_, err := ec.loadTableSource(j.Table, j.Alias)
			return err
		}
		if sub.Join != nil {
			if err := validateJoinSource(sub.Join); err != nil {
				return nil, err
			}
		}
		for _, ej := range sub.ExtraJoins {
			if err := validateJoinSource(ej); err != nil {
				return nil, err
			}
		}
		return &LiteralExpr{Val: query.BoolValue(!ex.Negated)}, nil
	}

	// Execute inner query once projecting the inner correlation keys.
	innerProj := make([]SelectItem, len(innerCorrExprs))
	for i, ie := range innerCorrExprs {
		innerProj[i] = SelectItem{Expr: ie, Alias: fmt.Sprintf("__corr_%d", i)}
	}
	innerCopy := *sub
	innerCopy.Select = innerProj
	innerCopy.Where = combineAndConjuncts(innerOnly)
	innerCopy.OrderBy = nil
	innerCopy.HasExtended = true

	innerTbl, err := ec.evalSelect(&innerCopy, nil)
	if err != nil {
		return nil, err
	}

	if nRows := int64(len(innerTbl.rows)); nRows > 0 {
		if err := ec.budget.addBytes(nRows*56 + 64); err != nil {
			return nil, err
		}
	}
	keySet := make(map[uint64][][]query.Value, len(innerTbl.rows))
	for _, r := range innerTbl.rows {
		hasNull := false
		for _, v := range r {
			if v.IsNullOrMissing() {
				hasNull = true
				break
			}
		}
		if hasNull {
			continue
		}
		h := query.HashValueTuple(r)
		keySet[h] = append(keySet[h], r)
	}

	return &resolvedExistsExpr{
		OuterExprs: outerCorrExprs,
		KeySet:     keySet,
		Negated:    ex.Negated,
	}, nil
}

// --- In-memory GROUP BY & Aggregates ---

func containsNonWindowAggregate(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *WindowExpr:
		if n.Func != nil {
			for _, a := range n.Func.Args {
				if containsNonWindowAggregate(a) {
					return true
				}
			}
		}
		if n.Over != nil {
			for _, p := range n.Over.PartitionBy {
				if containsNonWindowAggregate(p) {
					return true
				}
			}
			for _, o := range n.Over.OrderBy {
				if containsNonWindowAggregate(o.Expr) {
					return true
				}
			}
			if n.Over.Frame != nil {
				if containsNonWindowAggregate(n.Over.Frame.Start.Offset) ||
					containsNonWindowAggregate(n.Over.Frame.End.Offset) {
					return true
				}
			}
		}
		return false
	case *FuncExpr:
		switch n.Name {
		case "COUNT", "SUM", "AVG", "MIN", "MAX",
			"ARRAY_AGG", "STRING_AGG", "JSONB_AGG", "JSON_AGG",
			"PERCENTILE_CONT", "PERCENTILE_DISC":
			return true
		}
		for _, a := range n.Args {
			if containsNonWindowAggregate(a) {
				return true
			}
		}
	case *BinaryExpr:
		return containsNonWindowAggregate(n.Left) || containsNonWindowAggregate(n.Right)
	case *UnaryExpr:
		return containsNonWindowAggregate(n.Child)
	case *BetweenExpr:
		return containsNonWindowAggregate(n.Child) || containsNonWindowAggregate(n.Low) || containsNonWindowAggregate(n.High)
	case *InExpr:
		if containsNonWindowAggregate(n.Child) {
			return true
		}
		for _, item := range n.List {
			if containsNonWindowAggregate(item) {
				return true
			}
		}
		return false
	case *JSONPathExpr:
		return containsNonWindowAggregate(n.Target)
	case *LikeExpr:
		return containsNonWindowAggregate(n.Child) || containsNonWindowAggregate(n.Pattern)
	case *CastExpr:
		return containsNonWindowAggregate(n.Expr)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if containsNonWindowAggregate(elem) {
				return true
			}
		}
	case *SubscriptExpr:
		return containsNonWindowAggregate(n.Target) || containsNonWindowAggregate(n.Index)
	case *CaseExpr:
		if containsNonWindowAggregate(n.Operand) || containsNonWindowAggregate(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if containsNonWindowAggregate(w.Cond) || containsNonWindowAggregate(w.Result) {
				return true
			}
		}
	case *resolvedInSubqueryExpr:
		return containsNonWindowAggregate(n.Child)
	case *resolvedExistsExpr:
		for _, oe := range n.OuterExprs {
			if containsNonWindowAggregate(oe) {
				return true
			}
		}
	}
	return false
}

type memAggSpec struct {
	name          string
	fn            *FuncExpr
	argExpr       *compiledMemExpr
	arg2Expr      *compiledMemExpr
	orderExprs    []*compiledMemExpr
	orderItems    []OrderByItem
	distinct      bool
	isExtendedAgg bool
	argIsJSON     bool
}

type memOrderedAggItem struct {
	val   query.Value
	delim query.Value
	keys  []query.Value
}

type memExtAggState struct {
	op            string
	frac          float64
	hasFrac       bool
	fracNull      bool
	seenNull      bool
	distinctPairs map[uint64][][]query.Value
	items         []memOrderedAggItem
}

func exprIsJSONTyped(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *CastExpr:
		return n.TargetType == "JSON" || n.TargetType == "JSONB"
	case *JSONPathExpr:
		return !n.AsText
	case *FuncExpr:
		switch n.Name {
		case "JSONB_SET", "JSONB_INSERT", "JSONB_PATH_QUERY", "JSONB_PATH_QUERY_FIRST",
			"JSONB_PATH_QUERY_ARRAY", "JSON_QUERY", "JSONB_AGG", "JSON_AGG",
			"TO_JSON", "TO_JSONB", "JSON_BUILD_OBJECT", "JSONB_BUILD_OBJECT",
			"JSON_BUILD_ARRAY", "JSONB_BUILD_ARRAY", "JSON_OBJECT", "JSONB_OBJECT",
			"ROW_TO_JSON", "ARRAY_TO_JSON", "JSONB_STRIP_NULLS", "JSONB_PRETTY":
			return true
		case "COALESCE", "NULLIF":
			for _, a := range n.Args {
				if exprIsJSONTyped(a) {
					return true
				}
			}
		}
	case *CaseExpr:
		for _, w := range n.Whens {
			if exprIsJSONTyped(w.Result) {
				return true
			}
		}
		return exprIsJSONTyped(n.Else)
	}
	return false
}

func decodeJSONAnyToQueryValue(v any) query.Value {
	switch x := v.(type) {
	case nil:
		return query.NullValue()
	case bool:
		return query.BoolValue(x)
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return query.Int64Value(i)
		}
		if f, err := x.Float64(); err == nil {
			return query.Float64Value(f)
		}
		return query.StringValue(x.String())
	case float64:
		return query.Float64Value(x)
	case string:
		return query.StringValue(x)
	case []any:
		elems := make([]query.Value, len(x))
		for i, e := range x {
			elems[i] = decodeJSONAnyToQueryValue(e)
		}
		return query.ArrayValue(elems)
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		elems := make([]query.Value, 0, len(keys)*2)
		for _, k := range keys {
			elems = append(elems, query.StringValue(k), decodeJSONAnyToQueryValue(x[k]))
		}
		return query.ObjectValue(elems)
	default:
		return query.StringValue(fmt.Sprint(x))
	}
}

func decodeJSONStringToQueryValue(raw []byte) (query.Value, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var parsed any
	if err := dec.Decode(&parsed); err != nil {
		return query.Value{}, err
	}
	return decodeJSONAnyToQueryValue(parsed), nil
}

func memAggValueToString(v query.Value) string {
	switch v.Kind {
	case query.KindString, query.KindBytes:
		return v.AsString()
	case query.KindInt64:
		return strconv.FormatInt(v.I64, 10)
	case query.KindUint64:
		return strconv.FormatUint(v.U64, 10)
	case query.KindFloat64:
		return strconv.FormatFloat(v.F64, 'g', -1, 64)
	case query.KindBool:
		if v.Bool {
			return "true"
		}
		return "false"
	default:
		return v.AsString()
	}
}

func finalizeMemExtAgg(st *memExtAggState, orderItems []OrderByItem) (query.Value, error) {
	if st == nil || len(st.items) == 0 {
		return query.NullValue(), nil
	}
	switch st.op {
	case "ARRAY_AGG", "JSONB_AGG", "JSON_AGG":
		if len(orderItems) > 0 {
			sort.SliceStable(st.items, func(i, j int) bool {
				ki, kj := st.items[i].keys, st.items[j].keys
				for k, ob := range orderItems {
					nullsLast := ob.NullsLast
					if !ob.HasNullsOrder {
						nullsLast = !ob.Desc
					}
					if cmp := query.CompareForSort(ki[k], kj[k], query.NullSemanticsSQL, ob.Desc, nullsLast); cmp != 0 {
						return cmp < 0
					}
				}
				return false
			})
		}
		elems := make([]query.Value, len(st.items))
		for i, it := range st.items {
			elems[i] = it.val
		}
		return query.ArrayValue(elems), nil

	case "STRING_AGG":
		if len(orderItems) > 0 {
			sort.SliceStable(st.items, func(i, j int) bool {
				ki, kj := st.items[i].keys, st.items[j].keys
				for k, ob := range orderItems {
					nullsLast := ob.NullsLast
					if !ob.HasNullsOrder {
						nullsLast = !ob.Desc
					}
					if cmp := query.CompareForSort(ki[k], kj[k], query.NullSemanticsSQL, ob.Desc, nullsLast); cmp != 0 {
						return cmp < 0
					}
				}
				return false
			})
		}
		var b strings.Builder
		for i, it := range st.items {
			if i > 0 && !it.delim.IsNullOrMissing() {
				b.WriteString(memAggValueToString(it.delim))
			}
			b.WriteString(memAggValueToString(it.val))
		}
		return query.StringValue(b.String()), nil

	case "PERCENTILE_CONT", "PERCENTILE_DISC":
		if st.fracNull {
			return query.NullValue(), nil
		}
		desc := len(orderItems) > 0 && orderItems[0].Desc
		sort.SliceStable(st.items, func(i, j int) bool {
			return query.CompareForSort(st.items[i].val, st.items[j].val, query.NullSemanticsSQL, desc, !desc) < 0
		})
		n := len(st.items)
		if st.op == "PERCENTILE_DISC" {
			if st.frac == 0 {
				return st.items[0].val, nil
			}
			idx := int(math.Ceil(st.frac*float64(n))) - 1
			if idx < 0 {
				idx = 0
			}
			if idx >= n {
				idx = n - 1
			}
			return st.items[idx].val, nil
		}
		// PERCENTILE_CONT linear interpolation.
		nums := make([]float64, n)
		for i, it := range st.items {
			f, ok := it.val.AsFloat64()
			if !ok {
				return query.Value{}, fmt.Errorf("percentile_cont requires numeric ORDER BY values, got %s", it.val.Kind)
			}
			nums[i] = f
		}
		rn := st.frac * float64(n-1)
		frn := int(math.Floor(rn))
		crn := int(math.Ceil(rn))
		if frn == crn {
			return query.Float64Value(nums[frn]), nil
		}
		return query.Float64Value(nums[frn] + (rn-float64(frn))*(nums[crn]-nums[frn])), nil
	default:
		return query.NullValue(), nil
	}
}

func (ec *extendedExecCtx) execMemGroupBy(
	src *memTable,
	selItems []SelectItem,
	groupBy []Expr,
	groupByPositional []bool,
	having Expr,
	orderBy []OrderByItem,
	orderByPositional []bool,
) (*memTable, []SelectItem, []OrderByItem, error) {
	// Collect SELECT aliases for GROUP BY alias resolution (with input-column precedence).
	selectAliases := make(map[string]Expr, len(selItems))
	selectAliasAgg := make(map[string]bool)
	selectAliasWin := make(map[string]bool)
	ambiguousAlias := make(map[string]bool)
	for _, item := range selItems {
		if item.Star || item.Alias == "" {
			continue
		}
		if _, exists := selectAliases[item.Alias]; exists {
			ambiguousAlias[item.Alias] = true
			continue
		}
		selectAliases[item.Alias] = item.Expr
		if containsNonWindowAggregate(item.Expr) {
			selectAliasAgg[item.Alias] = true
		}
		if exprContainsWindow(item.Expr) {
			selectAliasWin[item.Alias] = true
		}
	}

	// Compile GROUP BY key expressions (resolving positional GROUP BY 1..N and SELECT aliases first).
	grpExprs := make([]*compiledMemExpr, len(groupBy))
	grpKeyIsArray := make([]bool, len(groupBy))
	grpKeyNames := make([]string, len(groupBy))
	grpCanon := make(map[string]string, len(groupBy))
	grpSlotToName := make(map[int]string, len(groupBy))
	normGroupIdent := func(path string) string {
		if slot, subPath, ok := src.resolvePath(path); ok {
			if subPath == "" {
				return fmt.Sprintf("#slot:%d", slot)
			}
			return fmt.Sprintf("#slot:%d.%s", slot, subPath)
		}
		return path
	}
	for i, ge := range groupBy {
		origExpr := ge
		if i < len(groupByPositional) && groupByPositional[i] {
			if lit, ok := ge.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
				if lit.Val.I64 < 1 || lit.Val.I64 > int64(len(selItems)) {
					return nil, nil, nil, fmt.Errorf("%w: GROUP BY position %d is not in select list (1..%d)", ErrSyntax, lit.Val.I64, len(selItems))
				}
				selItem := selItems[int(lit.Val.I64)-1]
				if selItem.Star || containsAggregate(selItem.Expr) || exprContainsWindow(selItem.Expr) {
					return nil, nil, nil, fmt.Errorf("%w: GROUP BY position %d cannot reference *, an aggregate, or a window expression", ErrUnsupportedSQL, lit.Val.I64)
				}
				ge = selItem.Expr
			}
		} else if id, ok := ge.(*IdentExpr); ok && len(id.Parts) == 1 {
			if src.resolveSlot(id.Parts[0]) < 0 {
				if aliasExpr, found := selectAliases[id.Parts[0]]; found && !ambiguousAlias[id.Parts[0]] {
					if selectAliasAgg[id.Parts[0]] || selectAliasWin[id.Parts[0]] {
						return nil, nil, nil, fmt.Errorf("%w: GROUP BY alias %q cannot reference an aggregate or window expression", ErrUnsupportedSQL, id.Parts[0])
					}
					ge = aliasExpr
				}
			}
		}
		ce, err := compileMemExpr(ge, src, ec.params)
		if err != nil {
			return nil, nil, nil, err
		}
		grpExprs[i] = ce
		if (ce != nil && ce.slotOnly && src.isPGArray(ce.slotIdx)) || exprProducesPGArray(ge, func(id *IdentExpr) bool {
			if slot, subPath, ok := src.resolvePath(id.Path()); ok && subPath == "" {
				return src.isPGArray(slot)
			}
			return false
		}) {
			grpKeyIsArray[i] = true
		}
		kName := fmt.Sprintf("__grp_%d", i)
		grpKeyNames[i] = kName
		grpCanon[exprCanonicalKeyWith(ge, normGroupIdent)] = kName
		if id, ok := ge.(*IdentExpr); ok {
			grpCanon[id.Path()] = kName
			if len(id.Parts) > 1 {
				grpCanon[id.Parts[len(id.Parts)-1]] = kName
			}
			if slot := src.resolveSlot(id.Path()); slot >= 0 {
				if _, exists := grpSlotToName[slot]; !exists {
					grpSlotToName[slot] = kName
				}
			}
		}
		if origIdent, isIdent := origExpr.(*IdentExpr); isIdent && origExpr != ge {
			grpCanon[exprCanonicalKeyWith(origExpr, normGroupIdent)] = kName
			grpCanon[origIdent.Path()] = kName
		}
	}

	// Collect all non-window aggregate calls and rewrite expressions to reference __agg_N / __grp_N.
	var aggs []memAggSpec
	aggCanon := make(map[string]string)
	rewrittenSelectAliases := make(map[string]Expr, len(selItems))

	var rewriteAggExpr func(e Expr, resolveAliases bool) (Expr, error)
	rewriteAggExpr = func(e Expr, resolveAliases bool) (Expr, error) {
		if e == nil {
			return nil, nil
		}
		if kName, ok := grpCanon[exprCanonicalKeyWith(e, normGroupIdent)]; ok {
			return &IdentExpr{Parts: []string{kName}}, nil
		}
		if id, ok := e.(*IdentExpr); ok {
			if kName, found := grpCanon[id.Path()]; found {
				return &IdentExpr{Parts: []string{kName}}, nil
			}
			if slot, subPath, ok := src.resolvePath(id.Path()); ok {
				if kName, found := grpSlotToName[slot]; found {
					if subPath == "" {
						return &IdentExpr{Parts: []string{kName}}, nil
					}
					return &IdentExpr{Parts: append([]string{kName}, strings.Split(subPath, ".")...)}, nil
				}
			}
			if len(id.Parts) > 1 {
				for k := len(id.Parts) - 1; k >= 1; k-- {
					prefix := &IdentExpr{Parts: id.Parts[:k]}
					if kName, found := grpCanon[exprCanonicalKeyWith(prefix, normGroupIdent)]; found {
						return &IdentExpr{Parts: append([]string{kName}, id.Parts[k:]...)}, nil
					}
				}
			}
			if resolveAliases {
				if len(id.Parts) == 1 {
					if aliased, found := rewrittenSelectAliases[id.Parts[0]]; found {
						return aliased, nil
					}
				} else if len(id.Parts) > 1 {
					if aliased, found := rewrittenSelectAliases[id.Parts[0]]; found {
						if rid, ok := aliased.(*IdentExpr); ok {
							parts := make([]string, 0, len(rid.Parts)+len(id.Parts)-1)
							parts = append(parts, rid.Parts...)
							parts = append(parts, id.Parts[1:]...)
							return &IdentExpr{Parts: parts}, nil
						}
						path := append([]string(nil), id.Parts[1:]...)
						return &JSONPathExpr{Target: aliased, Path: path}, nil
					}
				}
			}
		}
		switch n := e.(type) {
		case *WindowExpr:
			newArgs := make([]Expr, len(n.Func.Args))
			for i, a := range n.Func.Args {
				ra, err := rewriteAggExpr(a, resolveAliases)
				if err != nil {
					return nil, err
				}
				newArgs[i] = ra
			}
			newFn := *n.Func
			newFn.Args = newArgs
			newPart := make([]Expr, len(n.Over.PartitionBy))
			for i, p := range n.Over.PartitionBy {
				rp, err := rewriteAggExpr(p, resolveAliases)
				if err != nil {
					return nil, err
				}
				newPart[i] = rp
			}
			newOrd := make([]OrderByItem, len(n.Over.OrderBy))
			for i, o := range n.Over.OrderBy {
				ro, err := rewriteAggExpr(o.Expr, resolveAliases)
				if err != nil {
					return nil, err
				}
				newOrd[i] = o
				newOrd[i].Expr = ro
			}
			var newFrame *WindowFrame
			if n.Over.Frame != nil {
				fc := *n.Over.Frame
				if fc.Start.Offset != nil {
					ro, err := rewriteAggExpr(fc.Start.Offset, resolveAliases)
					if err != nil {
						return nil, err
					}
					fc.Start.Offset = ro
				}
				if fc.End.Offset != nil {
					ro, err := rewriteAggExpr(fc.End.Offset, resolveAliases)
					if err != nil {
						return nil, err
					}
					fc.End.Offset = ro
				}
				newFrame = &fc
			}
			return &WindowExpr{Func: &newFn, Over: &WindowSpec{PartitionBy: newPart, OrderBy: newOrd, Frame: newFrame}}, nil

		case *FuncExpr:
			switch n.Name {
			case "COUNT", "SUM", "AVG", "MIN", "MAX":
				ck := exprCanonicalKey(n)
				if existing, ok := aggCanon[ck]; ok {
					return &IdentExpr{Parts: []string{existing}}, nil
				}
				var argCE *compiledMemExpr
				if !n.Star {
					if len(n.Args) != 1 {
						return nil, fmt.Errorf("%w: %s requires 1 argument", ErrSyntax, n.Name)
					}
					var err error
					argCE, err = compileMemExpr(n.Args[0], src, ec.params)
					if err != nil {
						return nil, err
					}
				}
				aName := fmt.Sprintf("__agg_%d", len(aggs))
				aggs = append(aggs, memAggSpec{
					name:     aName,
					fn:       n,
					argExpr:  argCE,
					distinct: n.Distinct,
				})
				aggCanon[ck] = aName
				return &IdentExpr{Parts: []string{aName}}, nil
			case "ARRAY_AGG", "STRING_AGG", "JSONB_AGG", "JSON_AGG", "PERCENTILE_CONT", "PERCENTILE_DISC":
				ck := exprCanonicalKey(n)
				if existing, ok := aggCanon[ck]; ok {
					return &IdentExpr{Parts: []string{existing}}, nil
				}
				spec := memAggSpec{
					fn:            n,
					distinct:      n.Distinct,
					isExtendedAgg: true,
				}
				switch n.Name {
				case "ARRAY_AGG", "JSONB_AGG", "JSON_AGG":
					if len(n.Args) != 1 {
						return nil, fmt.Errorf("%w: %s requires 1 argument", ErrSyntax, n.Name)
					}
					var err error
					spec.argExpr, err = compileMemExpr(n.Args[0], src, ec.params)
					if err != nil {
						return nil, err
					}
					spec.orderItems = n.OrderBy
					if n.Name == "JSONB_AGG" || n.Name == "JSON_AGG" {
						spec.argIsJSON = exprIsJSONTyped(n.Args[0])
					}
				case "STRING_AGG":
					if len(n.Args) != 2 {
						return nil, fmt.Errorf("%w: STRING_AGG requires 2 arguments", ErrSyntax)
					}
					var err error
					spec.argExpr, err = compileMemExpr(n.Args[0], src, ec.params)
					if err != nil {
						return nil, err
					}
					spec.arg2Expr, err = compileMemExpr(n.Args[1], src, ec.params)
					if err != nil {
						return nil, err
					}
					spec.orderItems = n.OrderBy
				case "PERCENTILE_CONT", "PERCENTILE_DISC":
					if len(n.Args) != 1 {
						return nil, fmt.Errorf("%w: %s requires 1 fraction argument", ErrSyntax, n.Name)
					}
					if len(n.WithinGroup) != 1 {
						return nil, fmt.Errorf("%w: %s requires WITHIN GROUP (ORDER BY expr)", ErrSyntax, n.Name)
					}
					var err error
					spec.argExpr, err = compileMemExpr(n.Args[0], src, ec.params)
					if err != nil {
						return nil, err
					}
					spec.orderItems = n.WithinGroup
				}
				if len(spec.orderItems) > 0 {
					spec.orderExprs = make([]*compiledMemExpr, len(spec.orderItems))
					for k, ob := range spec.orderItems {
						oe, err := compileMemExpr(ob.Expr, src, ec.params)
						if err != nil {
							return nil, err
						}
						spec.orderExprs[k] = oe
					}
				}
				aName := fmt.Sprintf("__agg_%d", len(aggs))
				spec.name = aName
				aggs = append(aggs, spec)
				aggCanon[ck] = aName
				return &IdentExpr{Parts: []string{aName}}, nil
			default:
				newArgs := make([]Expr, len(n.Args))
				for i, a := range n.Args {
					ra, err := rewriteAggExpr(a, resolveAliases)
					if err != nil {
						return nil, err
					}
					newArgs[i] = ra
				}
				cp := *n
				cp.Args = newArgs
				return &cp, nil
			}

		case *BinaryExpr:
			l, err := rewriteAggExpr(n.Left, resolveAliases)
			if err != nil {
				return nil, err
			}
			r, err := rewriteAggExpr(n.Right, resolveAliases)
			if err != nil {
				return nil, err
			}
			return &BinaryExpr{Op: n.Op, Left: l, Right: r}, nil

		case *UnaryExpr:
			ch, err := rewriteAggExpr(n.Child, resolveAliases)
			if err != nil {
				return nil, err
			}
			return &UnaryExpr{Op: n.Op, Child: ch}, nil

		case *BetweenExpr:
			ch, err := rewriteAggExpr(n.Child, resolveAliases)
			if err != nil {
				return nil, err
			}
			lo, err := rewriteAggExpr(n.Low, resolveAliases)
			if err != nil {
				return nil, err
			}
			hi, err := rewriteAggExpr(n.High, resolveAliases)
			if err != nil {
				return nil, err
			}
			return &BetweenExpr{Child: ch, Low: lo, High: hi, Negated: n.Negated}, nil

		case *InExpr:
			ch, err := rewriteAggExpr(n.Child, resolveAliases)
			if err != nil {
				return nil, err
			}
			list := make([]Expr, len(n.List))
			for i, item := range n.List {
				ri, err := rewriteAggExpr(item, resolveAliases)
				if err != nil {
					return nil, err
				}
				list[i] = ri
			}
			return &InExpr{Child: ch, List: list, Negated: n.Negated}, nil

		case *LikeExpr:
			ch, err := rewriteAggExpr(n.Child, resolveAliases)
			if err != nil {
				return nil, err
			}
			pat, err := rewriteAggExpr(n.Pattern, resolveAliases)
			if err != nil {
				return nil, err
			}
			return &LikeExpr{Child: ch, Pattern: pat, CaseInsensitive: n.CaseInsensitive, Negated: n.Negated}, nil

		case *JSONPathExpr:
			t, err := rewriteAggExpr(n.Target, resolveAliases)
			if err != nil {
				return nil, err
			}
			return &JSONPathExpr{Target: t, Path: n.Path, AsText: n.AsText}, nil

		case *CastExpr:
			ch, err := rewriteAggExpr(n.Expr, resolveAliases)
			if err != nil {
				return nil, err
			}
			return &CastExpr{Expr: ch, TargetType: n.TargetType}, nil

		case *ArrayExpr:
			elems := make([]Expr, len(n.Elements))
			for i, elem := range n.Elements {
				re, err := rewriteAggExpr(elem, resolveAliases)
				if err != nil {
					return nil, err
				}
				elems[i] = re
			}
			return &ArrayExpr{Elements: elems}, nil

		case *SubscriptExpr:
			t, err := rewriteAggExpr(n.Target, resolveAliases)
			if err != nil {
				return nil, err
			}
			idx, err := rewriteAggExpr(n.Index, resolveAliases)
			if err != nil {
				return nil, err
			}
			return &SubscriptExpr{Target: t, Index: idx}, nil

		case *CaseExpr:
			op, err := rewriteAggExpr(n.Operand, resolveAliases)
			if err != nil {
				return nil, err
			}
			el, err := rewriteAggExpr(n.Else, resolveAliases)
			if err != nil {
				return nil, err
			}
			whens := make([]CaseWhen, len(n.Whens))
			for i, w := range n.Whens {
				c, err := rewriteAggExpr(w.Cond, resolveAliases)
				if err != nil {
					return nil, err
				}
				r, err := rewriteAggExpr(w.Result, resolveAliases)
				if err != nil {
					return nil, err
				}
				whens[i] = CaseWhen{Cond: c, Result: r}
			}
			return &CaseExpr{Operand: op, Whens: whens, Else: el}, nil

		case *resolvedExistsExpr:
			outerExprs := make([]Expr, len(n.OuterExprs))
			for i, oe := range n.OuterExprs {
				re, err := rewriteAggExpr(oe, resolveAliases)
				if err != nil {
					return nil, err
				}
				outerExprs[i] = re
			}
			return &resolvedExistsExpr{
				OuterExprs: outerExprs,
				KeySet:     n.KeySet,
				Negated:    n.Negated,
			}, nil

		case *resolvedInSubqueryExpr:
			ch, err := rewriteAggExpr(n.Child, resolveAliases)
			if err != nil {
				return nil, err
			}
			return &resolvedInSubqueryExpr{
				Child:   ch,
				Values:  n.Values,
				HasNull: n.HasNull,
				Negated: n.Negated,
			}, nil

		default:
			return e, nil
		}
	}

	newSel := make([]SelectItem, len(selItems))
	for i, item := range selItems {
		newSel[i] = item
		if !item.Star && item.Expr != nil {
			re, err := rewriteAggExpr(item.Expr, false)
			if err != nil {
				return nil, nil, nil, err
			}
			newSel[i].Expr = re
			if item.Alias != "" && !ambiguousAlias[item.Alias] {
				rewrittenSelectAliases[item.Alias] = re
			}
		}
	}
	var newHaving Expr
	if having != nil {
		var err error
		newHaving, err = rewriteAggExpr(having, true)
		if err != nil {
			return nil, nil, nil, err
		}
	}
	newOrd := make([]OrderByItem, len(orderBy))
	for i, ob := range orderBy {
		newOrd[i] = ob
		if i < len(orderByPositional) && orderByPositional[i] {
			continue
		}
		if id, ok := ob.Expr.(*IdentExpr); ok && len(id.Parts) == 1 {
			if aliased, found := rewrittenSelectAliases[id.Parts[0]]; found {
				newOrd[i].Expr = aliased
				continue
			}
		}
		re, err := rewriteAggExpr(ob.Expr, true)
		if err != nil {
			return nil, nil, nil, err
		}
		newOrd[i].Expr = re
	}

	// Build groups.
	type groupState struct {
		keys         []query.Value
		accs         []windowAggAcc
		extAccs      []*memExtAggState
		distinctSets []map[uint64][]query.Value
	}
	distinctAggCount := 0
	extAggCount := 0
	for _, a := range aggs {
		if a.distinct {
			distinctAggCount++
		}
		if a.isExtendedAgg {
			extAggCount++
		}
	}
	perGroupBaseBytes := int64(unsafe.Sizeof(groupState{})) +
		int64(len(aggs))*int64(unsafe.Sizeof(windowAggAcc{})) +
		int64(distinctAggCount)*64 + int64(extAggCount)*64 + 32
	if distinctAggCount > 0 {
		perGroupBaseBytes += int64(len(aggs)) * 8
	}
	newGroupState := func(keys []query.Value) (*groupState, error) {
		charge := perGroupBaseBytes + int64(len(keys))*int64(unsafe.Sizeof(query.Value{}))
		if err := ec.budget.addBytes(charge); err != nil {
			return nil, err
		}
		accs := make([]windowAggAcc, len(aggs))
		var extAccs []*memExtAggState
		var dSets []map[uint64][]query.Value
		for i, a := range aggs {
			if a.isExtendedAgg {
				if extAccs == nil {
					extAccs = make([]*memExtAggState, len(aggs))
				}
				extAccs[i] = &memExtAggState{op: a.fn.Name}
			} else {
				accs[i] = windowAggAcc{op: a.fn.Name, star: a.fn.Star}
			}
			if a.distinct {
				if dSets == nil {
					dSets = make([]map[uint64][]query.Value, len(aggs))
				}
				dSets[i] = make(map[uint64][]query.Value)
			}
		}
		return &groupState{keys: keys, accs: accs, extAccs: extAccs, distinctSets: dSets}, nil
	}

	buckets := make(map[uint64][]*groupState)
	var groups []*groupState
	keyBuf := make([]query.Value, len(grpExprs))

	for _, row := range src.rows {
		for i, ce := range grpExprs {
			v, err := ce.eval(row)
			if err != nil {
				return nil, nil, nil, err
			}
			keyBuf[i] = v
		}
		var gs *groupState
		if len(grpExprs) == 0 {
			if len(groups) == 0 {
				var err error
				gs, err = newGroupState(nil)
				if err != nil {
					return nil, nil, nil, err
				}
				groups = append(groups, gs)
			} else {
				gs = groups[0]
			}
		} else {
			h := query.HashValueTuple(keyBuf)
			for _, cand := range buckets[h] {
				if valueTuplesEqual(cand.keys, keyBuf) {
					gs = cand
					break
				}
			}
			if gs == nil {
				kCopy := make([]query.Value, len(keyBuf))
				copy(kCopy, keyBuf)
				var err error
				gs, err = newGroupState(kCopy)
				if err != nil {
					return nil, nil, nil, err
				}
				groups = append(groups, gs)
				buckets[h] = append(buckets[h], gs)
			}
		}

		for i, a := range aggs {
			if a.isExtendedAgg {
				st := gs.extAccs[i]
				if a.fn.Name == "PERCENTILE_CONT" || a.fn.Name == "PERCENTILE_DISC" {
					if !st.hasFrac {
						fv, err := a.argExpr.eval(row)
						if err != nil {
							return nil, nil, nil, err
						}
						st.hasFrac = true
						if fv.IsNullOrMissing() {
							st.fracNull = true
						} else {
							f, ok := fv.AsFloat64()
							if !ok || math.IsNaN(f) || f < 0 || f > 1 {
								return nil, nil, nil, fmt.Errorf("percentile value must be between 0 and 1")
							}
							st.frac = f
						}
					}
					ov, err := a.orderExprs[0].eval(row)
					if err != nil {
						return nil, nil, nil, err
					}
					if ov.IsNullOrMissing() {
						continue
					}
					if err := ec.budget.addBytes(estimateValueBytes(ov) + 24); err != nil {
						return nil, nil, nil, err
					}
					st.items = append(st.items, memOrderedAggItem{val: ov})
					continue
				}
				v, err := a.argExpr.eval(row)
				if err != nil {
					return nil, nil, nil, err
				}
				if a.argIsJSON && (v.Kind == query.KindString || v.Kind == query.KindBytes) {
					decoded, err := decodeJSONStringToQueryValue(v.Bytes)
					if err != nil {
						return nil, nil, nil, fmt.Errorf("invalid input syntax for type json: %w", err)
					}
					v = decoded
				}
				if a.fn.Name == "STRING_AGG" && v.IsNullOrMissing() {
					continue
				}
				var delim query.Value
				if a.arg2Expr != nil {
					delim, err = a.arg2Expr.eval(row)
					if err != nil {
						return nil, nil, nil, err
					}
				}
				if a.distinct {
					if a.fn.Name == "STRING_AGG" {
						pair := []query.Value{v, delim}
						h := query.HashValueTuple(pair)
						if st.distinctPairs == nil {
							st.distinctPairs = make(map[uint64][][]query.Value)
						}
						dup := false
						for _, prev := range st.distinctPairs[h] {
							if valueTuplesEqual(prev, pair) {
								dup = true
								break
							}
						}
						if dup {
							continue
						}
						inc := estimateValueBytes(v) + estimateValueBytes(delim) + 32
						if err := ec.budget.addBytes(inc); err != nil {
							return nil, nil, nil, err
						}
						st.distinctPairs[h] = append(st.distinctPairs[h], pair)
					} else if v.IsNullOrMissing() {
						if st.seenNull {
							continue
						}
						st.seenNull = true
					} else {
						h := query.HashValue(v)
						dup := false
						for _, prev := range gs.distinctSets[i][h] {
							if query.ValuesEqualForGroup(prev, v, query.NullSemanticsSQL) {
								dup = true
								break
							}
						}
						if dup {
							continue
						}
						inc := estimateValueBytes(v)
						if len(gs.distinctSets[i][h]) == 0 {
							inc += 32
						}
						if err := ec.budget.addBytes(inc); err != nil {
							return nil, nil, nil, err
						}
						gs.distinctSets[i][h] = append(gs.distinctSets[i][h], v)
					}
				}
				var keys []query.Value
				var keyBytes int64
				if len(a.orderExprs) > 0 {
					keys = make([]query.Value, len(a.orderExprs))
					for k, oe := range a.orderExprs {
						kv, err := oe.eval(row)
						if err != nil {
							return nil, nil, nil, err
						}
						keys[k] = kv
						keyBytes += estimateValueBytes(kv)
					}
				}
				if err := ec.budget.addBytes(estimateValueBytes(v) + estimateValueBytes(delim) + keyBytes + 32); err != nil {
					return nil, nil, nil, err
				}
				st.items = append(st.items, memOrderedAggItem{val: v, delim: delim, keys: keys})
				continue
			}
			if a.fn.Star {
				gs.accs[i].add(query.Int64Value(1))
				continue
			}
			v, err := a.argExpr.eval(row)
			if err != nil {
				return nil, nil, nil, err
			}
			if a.distinct {
				if v.IsNullOrMissing() {
					continue
				}
				h := query.HashValue(v)
				dup := false
				for _, prev := range gs.distinctSets[i][h] {
					if query.ValuesEqualForGroup(prev, v, query.NullSemanticsSQL) {
						dup = true
						break
					}
				}
				if dup {
					continue
				}
				inc := estimateValueBytes(v)
				if len(gs.distinctSets[i][h]) == 0 {
					inc += 32
				}
				if err := ec.budget.addBytes(inc); err != nil {
					return nil, nil, nil, err
				}
				gs.distinctSets[i][h] = append(gs.distinctSets[i][h], v)
			}
			gs.accs[i].add(v)
		}
	}

	// Scalar aggregate without GROUP BY on empty input produces 1 row.
	if len(groups) == 0 && len(grpExprs) == 0 {
		gs, err := newGroupState(nil)
		if err != nil {
			return nil, nil, nil, err
		}
		groups = append(groups, gs)
	}

	// Build grouped memTable.
	outCols := make([]string, 0, len(grpKeyNames)+len(aggs))
	outCols = append(outCols, grpKeyNames...)
	for _, a := range aggs {
		outCols = append(outCols, a.name)
	}
	grpTbl := newMemTable(outCols)
	for i, isArr := range grpKeyIsArray {
		if isArr {
			markAsPGArrayCol(&grpTbl.asPGArrayCols, i)
		}
	}
	for i, a := range aggs {
		if a.fn != nil && exprProducesPGArray(a.fn, func(id *IdentExpr) bool {
			if slot, subPath, ok := src.resolvePath(id.Path()); ok && subPath == "" {
				return src.isPGArray(slot)
			}
			return false
		}) {
			markAsPGArrayCol(&grpTbl.asPGArrayCols, len(grpKeyNames)+i)
		}
	}
	grpTbl.databaseName = src.databaseName
	grpTbl.sessionLookup = src.sessionLookup
	grpTbl.rows = make([][]query.Value, 0, len(groups))
	for _, gs := range groups {
		row := make([]query.Value, len(outCols))
		copy(row, gs.keys)
		for i, a := range aggs {
			if a.isExtendedAgg {
				val, err := finalizeMemExtAgg(gs.extAccs[i], a.orderItems)
				if err != nil {
					return nil, nil, nil, err
				}
				row[len(grpKeyNames)+i] = val
			} else {
				row[len(grpKeyNames)+i] = gs.accs[i].result()
			}
		}
		if err := ec.budget.addValues(row); err != nil {
			return nil, nil, nil, err
		}
		grpTbl.rows = append(grpTbl.rows, row)
	}

	// Apply HAVING filter.
	if newHaving != nil {
		hCE, err := compileMemExpr(newHaving, grpTbl, ec.params)
		if err != nil {
			return nil, nil, nil, err
		}
		filtered := make([][]query.Value, 0, len(grpTbl.rows))
		for _, row := range grpTbl.rows {
			ok, err := hCE.evalBool(row)
			if err != nil {
				return nil, nil, nil, err
			}
			if ok {
				filtered = append(filtered, row)
			}
		}
		grpTbl.rows = filtered
	}

	return grpTbl, newSel, newOrd, nil
}

// --- Expression Evaluator over memTable rows ---

type compiledMemExpr struct {
	slotOnly bool
	slotIdx  int
	qExpr    *query.CompiledExpr
	custom   func(row []query.Value) (query.Value, error)
}

func (c *compiledMemExpr) eval(row []query.Value) (query.Value, error) {
	if c.slotOnly {
		if c.slotIdx < 0 || c.slotIdx >= len(row) {
			return query.NullValue(), nil
		}
		return row[c.slotIdx], nil
	}
	if c.custom != nil {
		return c.custom(row)
	}
	return c.qExpr.Eval(row, query.RowMeta{}, nil, query.NullSemanticsSQL)
}

// sqlValueTriBool converts a query.Value to SQL three-valued truthiness
// (-1 = UNKNOWN/NULL, 0 = FALSE, 1 = TRUE), mirroring query.CompiledExpr.EvalBool.
func sqlValueTriBool(v query.Value) int8 {
	switch v.Kind {
	case query.KindMissing, query.KindNull:
		return -1
	case query.KindBool:
		if v.Bool {
			return 1
		}
		return 0
	case query.KindInt64:
		if v.I64 != 0 {
			return 1
		}
		return 0
	case query.KindUint64:
		if v.U64 != 0 {
			return 1
		}
		return 0
	case query.KindFloat64:
		if v.F64 != 0 && !math.IsNaN(v.F64) {
			return 1
		}
		return 0
	default:
		return 0
	}
}

func (c *compiledMemExpr) evalBool(row []query.Value) (bool, error) {
	v, err := c.eval(row)
	if err != nil {
		return false, err
	}
	return sqlValueTriBool(v) == 1, nil
}

func exprHasCustomNode(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *resolvedInSubqueryExpr, *resolvedExistsExpr:
		return true
	case *BinaryExpr:
		return exprHasCustomNode(n.Left) || exprHasCustomNode(n.Right)
	case *UnaryExpr:
		return exprHasCustomNode(n.Child)
	case *CaseExpr:
		if exprHasCustomNode(n.Operand) || exprHasCustomNode(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if exprHasCustomNode(w.Cond) || exprHasCustomNode(w.Result) {
				return true
			}
		}
		return false
	case *FuncExpr:
		for _, a := range n.Args {
			if exprHasCustomNode(a) {
				return true
			}
		}
		return false
	case *CastExpr:
		return exprHasCustomNode(n.Expr)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if exprHasCustomNode(elem) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return exprHasCustomNode(n.Target) || exprHasCustomNode(n.Index)
	case *BetweenExpr:
		return exprHasCustomNode(n.Child) || exprHasCustomNode(n.Low) || exprHasCustomNode(n.High)
	case *InExpr:
		if exprHasCustomNode(n.Child) {
			return true
		}
		for _, item := range n.List {
			if exprHasCustomNode(item) {
				return true
			}
		}
		return false
	case *LikeExpr:
		return exprHasCustomNode(n.Child) || exprHasCustomNode(n.Pattern)
	case *JSONPathExpr:
		return exprHasCustomNode(n.Target)
	default:
		return false
	}
}

func compileMemExpr(e Expr, tbl *memTable, params []ParamValue) (*compiledMemExpr, error) {
	if id, ok := e.(*IdentExpr); ok {
		if slot, subPath, found := tbl.resolvePath(id.Path()); found {
			if subPath == "" {
				return &compiledMemExpr{slotOnly: true, slotIdx: slot}, nil
			}
			return &compiledMemExpr{
				custom: func(row []query.Value) (query.Value, error) {
					if slot < 0 || slot >= len(row) {
						return query.NullValue(), nil
					}
					v := lookupOrderedJSONPathValue(row[slot], subPath)
					if v.IsNullOrMissing() {
						return query.NullValue(), nil
					}
					return v, nil
				},
			}, nil
		}
	}
	if exprHasCustomNode(e) {
		fn, err := compileCustomMemExpr(e, tbl, params)
		if err != nil {
			return nil, err
		}
		return &compiledMemExpr{custom: fn}, nil
	}
	qe, err := lowerExprForMem(e, tbl, params)
	if err != nil {
		return nil, err
	}
	qParams := make([]query.Value, len(params))
	for i, p := range params {
		if p.IsVec {
			qParams[i] = query.NullValue()
		} else {
			qParams[i] = p.Val
		}
	}
	ce, err := query.CompileExpr(qe, func(path string) int {
		if strings.HasPrefix(path, "__slot_") {
			if idx, err := strconv.Atoi(path[len("__slot_"):]); err == nil && idx >= 0 && idx < len(tbl.columns) {
				return idx
			}
		}
		if slot := tbl.resolveSlot(path); slot >= 0 {
			return slot
		}
		// Avoid returning -1/-2/-3 which collide with query's special _id/_score/_doc slots.
		return math.MinInt
	}, qParams)
	if err != nil {
		return nil, err
	}
	return &compiledMemExpr{qExpr: ce}, nil
}

func compileCustomMemExpr(e Expr, tbl *memTable, params []ParamValue) (func(row []query.Value) (query.Value, error), error) {
	switch n := e.(type) {
	case *resolvedInSubqueryExpr:
		chCE, err := compileMemExpr(n.Child, tbl, params)
		if err != nil {
			return nil, err
		}
		// Pre-index non-null values in a hash map for O(1) lookup.
		valBuckets := make(map[uint64][]query.Value, len(n.Values))
		for _, v := range n.Values {
			h := query.HashValue(v)
			valBuckets[h] = append(valBuckets[h], v)
		}
		totalLen := len(n.Values)
		if n.HasNull {
			totalLen++
		}
		return func(row []query.Value) (query.Value, error) {
			lhs, err := chCE.eval(row)
			if err != nil {
				return query.Value{}, err
			}
			// SQL 3-valued NULL semantics for IN / NOT IN:
			if totalLen == 0 {
				return query.BoolValue(n.Negated), nil
			}
			if lhs.IsNullOrMissing() {
				return query.NullValue(), nil
			}
			h := query.HashValue(lhs)
			matched := false
			for _, cand := range valBuckets[h] {
				if cmp, ok := query.CompareValues(lhs, cand, query.NullSemanticsSQL); ok && cmp == 0 {
					matched = true
					break
				}
			}
			if matched {
				return query.BoolValue(!n.Negated), nil
			}
			if n.HasNull {
				return query.NullValue(), nil
			}
			return query.BoolValue(n.Negated), nil
		}, nil

	case *resolvedExistsExpr:
		outerCEs := make([]*compiledMemExpr, len(n.OuterExprs))
		for i, oe := range n.OuterExprs {
			ce, err := compileMemExpr(oe, tbl, params)
			if err != nil {
				return nil, err
			}
			outerCEs[i] = ce
		}
		return func(row []query.Value) (query.Value, error) {
			tuple := make([]query.Value, len(outerCEs))
			for i, ce := range outerCEs {
				v, err := ce.eval(row)
				if err != nil {
					return query.Value{}, err
				}
				if v.IsNullOrMissing() {
					return query.BoolValue(n.Negated), nil
				}
				tuple[i] = v
			}
			h := query.HashValueTuple(tuple)
			found := false
			for _, cand := range n.KeySet[h] {
				if valueTuplesEqual(cand, tuple) {
					found = true
					break
				}
			}
			if n.Negated {
				found = !found
			}
			return query.BoolValue(found), nil
		}, nil

	case *BinaryExpr:
		lCE, err := compileMemExpr(n.Left, tbl, params)
		if err != nil {
			return nil, err
		}
		rCE, err := compileMemExpr(n.Right, tbl, params)
		if err != nil {
			return nil, err
		}
		if n.Op == query.OpAnd {
			return func(row []query.Value) (query.Value, error) {
				lv, err := lCE.eval(row)
				if err != nil {
					return query.Value{}, err
				}
				lt := sqlValueTriBool(lv)
				if lt == 0 {
					return query.BoolValue(false), nil
				}
				rv, err := rCE.eval(row)
				if err != nil {
					return query.Value{}, err
				}
				rt := sqlValueTriBool(rv)
				if rt == 0 {
					return query.BoolValue(false), nil
				}
				if lt == 1 && rt == 1 {
					return query.BoolValue(true), nil
				}
				return query.NullValue(), nil
			}, nil
		}
		if n.Op == query.OpOr {
			return func(row []query.Value) (query.Value, error) {
				lv, err := lCE.eval(row)
				if err != nil {
					return query.Value{}, err
				}
				lt := sqlValueTriBool(lv)
				if lt == 1 {
					return query.BoolValue(true), nil
				}
				rv, err := rCE.eval(row)
				if err != nil {
					return query.Value{}, err
				}
				rt := sqlValueTriBool(rv)
				if rt == 1 {
					return query.BoolValue(true), nil
				}
				if lt == 0 && rt == 0 {
					return query.BoolValue(false), nil
				}
				return query.NullValue(), nil
			}, nil
		}
		return liftAndCompileCustomMemExpr(e, tbl, params)

	case *UnaryExpr:
		chCE, err := compileMemExpr(n.Child, tbl, params)
		if err != nil {
			return nil, err
		}
		if n.Op == query.OpNot {
			return func(row []query.Value) (query.Value, error) {
				v, err := chCE.eval(row)
				if err != nil {
					return query.Value{}, err
				}
				tb := sqlValueTriBool(v)
				if tb < 0 {
					return query.NullValue(), nil
				}
				return query.BoolValue(tb == 0), nil
			}, nil
		}
		return liftAndCompileCustomMemExpr(e, tbl, params)

	case *CaseExpr:
		var opCE *compiledMemExpr
		if n.Operand != nil {
			var err error
			opCE, err = compileMemExpr(n.Operand, tbl, params)
			if err != nil {
				return nil, err
			}
		}
		condCEs := make([]*compiledMemExpr, len(n.Whens))
		resCEs := make([]*compiledMemExpr, len(n.Whens))
		for i, w := range n.Whens {
			var err error
			condCEs[i], err = compileMemExpr(w.Cond, tbl, params)
			if err != nil {
				return nil, err
			}
			resCEs[i], err = compileMemExpr(w.Result, tbl, params)
			if err != nil {
				return nil, err
			}
		}
		var elseCE *compiledMemExpr
		if n.Else != nil {
			var err error
			elseCE, err = compileMemExpr(n.Else, tbl, params)
			if err != nil {
				return nil, err
			}
		}
		return func(row []query.Value) (query.Value, error) {
			var opVal query.Value
			if opCE != nil {
				var err error
				opVal, err = opCE.eval(row)
				if err != nil {
					return query.Value{}, err
				}
			}
			for i := range condCEs {
				cv, err := condCEs[i].eval(row)
				if err != nil {
					return query.Value{}, err
				}
				matched := false
				if opCE != nil {
					if cmp, ok := query.CompareValues(opVal, cv, query.NullSemanticsSQL); ok && cmp == 0 {
						matched = true
					}
				} else {
					matched = sqlValueTriBool(cv) == 1
				}
				if matched {
					return resCEs[i].eval(row)
				}
			}
			if elseCE != nil {
				return elseCE.eval(row)
			}
			return query.NullValue(), nil
		}, nil

	default:
		if exprHasCustomNode(e) {
			return liftAndCompileCustomMemExpr(e, tbl, params)
		}
		ce, err := compileMemExpr(e, tbl, params)
		if err != nil {
			return nil, err
		}
		return ce.eval, nil
	}
}

// liftAndCompileCustomMemExpr replaces embedded resolved subquery predicate
// nodes with synthetic column slots in a shallow-extended memTable so arbitrary
// surrounding scalar expressions (COALESCE, CAST, comparisons, etc.) compile
// through the standard query expression engine.
func liftAndCompileCustomMemExpr(e Expr, tbl *memTable, params []ParamValue) (func(row []query.Value) (query.Value, error), error) {
	baseCols := 0
	usedNames := make(map[string]bool)
	if tbl != nil {
		baseCols = len(tbl.columns)
		for _, c := range tbl.columns {
			usedNames[c] = true
		}
		for k := range tbl.colIndex {
			usedNames[k] = true
		}
	}
	nextCustomID := 0
	allocCustomName := func() string {
		for {
			name := fmt.Sprintf("__custom_sub_%d", nextCustomID)
			nextCustomID++
			if !usedNames[name] {
				usedNames[name] = true
				return name
			}
		}
	}
	var lifted []func(row []query.Value) (query.Value, error)
	var liftedNames []string
	var walk func(node Expr) (Expr, error)
	walk = func(node Expr) (Expr, error) {
		if node == nil {
			return nil, nil
		}
		switch x := node.(type) {
		case *resolvedInSubqueryExpr, *resolvedExistsExpr:
			fn, err := compileCustomMemExpr(x, tbl, params)
			if err != nil {
				return nil, err
			}
			name := allocCustomName()
			lifted = append(lifted, fn)
			liftedNames = append(liftedNames, name)
			return &IdentExpr{Parts: []string{name}}, nil
		case *BinaryExpr:
			l, err := walk(x.Left)
			if err != nil {
				return nil, err
			}
			r, err := walk(x.Right)
			if err != nil {
				return nil, err
			}
			cp := *x
			cp.Left = l
			cp.Right = r
			return &cp, nil
		case *UnaryExpr:
			ch, err := walk(x.Child)
			if err != nil {
				return nil, err
			}
			cp := *x
			cp.Child = ch
			return &cp, nil
		case *FuncExpr:
			args := make([]Expr, len(x.Args))
			for i, a := range x.Args {
				na, err := walk(a)
				if err != nil {
					return nil, err
				}
				args[i] = na
			}
			cp := *x
			cp.Args = args
			return &cp, nil
		case *CastExpr:
			ch, err := walk(x.Expr)
			if err != nil {
				return nil, err
			}
			cp := *x
			cp.Expr = ch
			return &cp, nil
		case *ArrayExpr:
			elems := make([]Expr, len(x.Elements))
			for i, elem := range x.Elements {
				ne, err := walk(elem)
				if err != nil {
					return nil, err
				}
				elems[i] = ne
			}
			return &ArrayExpr{Elements: elems}, nil
		case *SubscriptExpr:
			t, err := walk(x.Target)
			if err != nil {
				return nil, err
			}
			idx, err := walk(x.Index)
			if err != nil {
				return nil, err
			}
			return &SubscriptExpr{Target: t, Index: idx}, nil
		case *BetweenExpr:
			ch, err := walk(x.Child)
			if err != nil {
				return nil, err
			}
			lo, err := walk(x.Low)
			if err != nil {
				return nil, err
			}
			hi, err := walk(x.High)
			if err != nil {
				return nil, err
			}
			cp := *x
			cp.Child = ch
			cp.Low = lo
			cp.High = hi
			return &cp, nil
		case *InExpr:
			ch, err := walk(x.Child)
			if err != nil {
				return nil, err
			}
			list := make([]Expr, len(x.List))
			for i, item := range x.List {
				ni, err := walk(item)
				if err != nil {
					return nil, err
				}
				list[i] = ni
			}
			cp := *x
			cp.Child = ch
			cp.List = list
			return &cp, nil
		case *LikeExpr:
			ch, err := walk(x.Child)
			if err != nil {
				return nil, err
			}
			pat, err := walk(x.Pattern)
			if err != nil {
				return nil, err
			}
			cp := *x
			cp.Child = ch
			cp.Pattern = pat
			return &cp, nil
		case *JSONPathExpr:
			t, err := walk(x.Target)
			if err != nil {
				return nil, err
			}
			cp := *x
			cp.Target = t
			return &cp, nil
		case *CaseExpr:
			op, err := walk(x.Operand)
			if err != nil {
				return nil, err
			}
			el, err := walk(x.Else)
			if err != nil {
				return nil, err
			}
			whens := make([]CaseWhen, len(x.Whens))
			for i, w := range x.Whens {
				c, err := walk(w.Cond)
				if err != nil {
					return nil, err
				}
				r, err := walk(w.Result)
				if err != nil {
					return nil, err
				}
				whens[i] = CaseWhen{Cond: c, Result: r}
			}
			return &CaseExpr{Operand: op, Whens: whens, Else: el}, nil
		default:
			return node, nil
		}
	}
	rewritten, err := walk(e)
	if err != nil {
		return nil, err
	}
	extCols := make([]string, baseCols+len(liftedNames))
	extIdx := make(map[string]int, baseCols+len(liftedNames))
	var extRoots map[string]bool
	var extDBName string
	var extSessionLookup func(string) (string, bool)
	if tbl != nil {
		copy(extCols, tbl.columns)
		for k, v := range tbl.colIndex {
			extIdx[k] = v
		}
		extRoots = tbl.rootAliases
		extDBName = tbl.databaseName
		extSessionLookup = tbl.sessionLookup
	}
	for i, name := range liftedNames {
		slot := baseCols + i
		extCols[slot] = name
		extIdx[name] = slot
	}
	extTbl := &memTable{
		columns:       extCols,
		colIndex:      extIdx,
		rootAliases:   extRoots,
		databaseName:  extDBName,
		sessionLookup: extSessionLookup,
	}
	ce, err := compileMemExpr(rewritten, extTbl, params)
	if err != nil {
		return nil, err
	}
	return func(row []query.Value) (query.Value, error) {
		extRow := make([]query.Value, baseCols+len(lifted))
		copy(extRow, row)
		for i, fn := range lifted {
			v, err := fn(row)
			if err != nil {
				return query.Value{}, err
			}
			extRow[baseCols+i] = v
		}
		return ce.eval(extRow)
	}, nil
}

func lowerExprForMem(e Expr, tbl *memTable, params []ParamValue) (*query.Expr, error) {
	if e == nil {
		return nil, nil
	}
	switch n := e.(type) {
	case *LiteralExpr:
		return query.Lit(n.Val), nil
	case *ParamExpr:
		if n.Index < 0 || n.Index >= len(params) {
			return nil, fmt.Errorf("%w: parameter index %d out of range", ErrSyntax, n.Index+1)
		}
		return query.Param(n.Index), nil
	case *IdentExpr:
		if tbl != nil {
			if slot, subPath, ok := tbl.resolvePath(n.Path()); ok {
				if subPath != "" {
					return query.Call("JSON_EXTRACT", query.Field(fmt.Sprintf("__slot_%d", slot)), query.Lit(query.StringValue("$."+subPath))), nil
				}
				return query.Field(fmt.Sprintf("__slot_%d", slot)), nil
			}
			return query.Lit(query.NullValue()), nil
		}
		return query.Field(n.Path()), nil
	case *BinaryExpr:
		l, err := lowerExprForMem(n.Left, tbl, params)
		if err != nil {
			return nil, err
		}
		if quant, arrArg, ok := isQuantifiedArrayFunc(n.Right); ok {
			arrExpr, err := lowerExprForMem(arrArg, tbl, params)
			if err != nil {
				return nil, err
			}
			return lowerQuantifiedArrayCompare(n.Op, quant, l, arrExpr)
		}
		r, err := lowerExprForMem(n.Right, tbl, params)
		if err != nil {
			return nil, err
		}
		var colLookup sqlColTypeLookup
		if tbl != nil {
			colLookup = tbl.lookupColumnType
		}
		return lowerSQLBinaryExprChecked(n.Op, n.Left, n.Right, l, r, colLookup)
	case *UnaryExpr:
		ch, err := lowerExprForMem(n.Child, tbl, params)
		if err != nil {
			return nil, err
		}
		return &query.Expr{Kind: query.ExprUnary, UnOp: n.Op, Child: ch}, nil
	case *BetweenExpr:
		ch, err := lowerExprForMem(n.Child, tbl, params)
		if err != nil {
			return nil, err
		}
		lo, err := lowerExprForMem(n.Low, tbl, params)
		if err != nil {
			return nil, err
		}
		hi, err := lowerExprForMem(n.High, tbl, params)
		if err != nil {
			return nil, err
		}
		expr := query.And(lowerSQLBinaryExpr(query.OpGte, n.Child, n.Low, ch, lo), lowerSQLBinaryExpr(query.OpLte, n.Child, n.High, ch, hi))
		if n.Negated {
			return query.Not(expr), nil
		}
		return expr, nil
	case *InExpr:
		ch, err := lowerExprForMem(n.Child, tbl, params)
		if err != nil {
			return nil, err
		}
		vals := make([]query.Value, len(n.List))
		for i, item := range n.List {
			var lookup func(string) (string, bool)
			if tbl != nil {
				lookup = tbl.sessionLookup
			}
			v, err := evalStaticParamExprWithLookup(item, params, lookup)
			if err != nil {
				var stateErr *SQLStateError
				if errors.As(err, &stateErr) {
					return nil, err
				}
				return nil, fmt.Errorf("%w: IN list elements must be literals or parameters", ErrUnsupportedSQL)
			}
			vals[i] = v
		}
		if n.Negated {
			return query.NotIn(ch, vals...), nil
		}
		return query.In(ch, vals...), nil
	case *LikeExpr:
		ch, err := lowerExprForMem(n.Child, tbl, params)
		if err != nil {
			return nil, err
		}
		pv, err := evalStaticParamExpr(n.Pattern, params)
		if err != nil || pv.Kind != query.KindString {
			return nil, fmt.Errorf("%w: LIKE/ILIKE pattern must be a string literal or parameter", ErrUnsupportedSQL)
		}
		return &query.Expr{
			Kind:            query.ExprLike,
			Child:           ch,
			Pattern:         pv.AsString(),
			CaseInsensitive: n.CaseInsensitive,
			Negated:         n.Negated,
		}, nil
	case *JSONPathExpr:
		for _, seg := range n.Path {
			if seg == "" || strings.Contains(seg, ".") {
				return nil, fmt.Errorf("%w: JSON path key %q containing '.' or empty segment is not supported", ErrUnsupportedSQL, seg)
			}
		}
		var out *query.Expr
		if tbl != nil && len(n.Path) > 0 {
			if id, ok := n.Target.(*IdentExpr); ok && len(id.Parts) == 1 {
				base := id.Parts[0]
				if tbl.rootAliases[base] {
					if slot, exists := tbl.colIndex[base+"."+n.Path[0]]; exists {
						if len(n.Path) == 1 {
							out = query.Field(fmt.Sprintf("__slot_%d", slot))
						} else {
							out = query.Call("JSON_EXTRACT", query.Field(fmt.Sprintf("__slot_%d", slot)), query.Lit(query.StringValue("$."+strings.Join(n.Path[1:], "."))))
						}
					} else if docSlot, exists := tbl.colIndex[base+"._doc"]; exists {
						out = query.Call("JSON_EXTRACT", query.Field(fmt.Sprintf("__slot_%d", docSlot)), query.Lit(query.StringValue("$."+strings.Join(n.Path, "."))))
					} else {
						out = query.Lit(query.NullValue())
					}
				} else if base == "_doc" || (base == "doc" && tbl.resolveSlot("doc") < 0) {
					if slot, exists := tbl.colIndex[n.Path[0]]; exists {
						if len(n.Path) == 1 {
							out = query.Field(fmt.Sprintf("__slot_%d", slot))
						} else {
							out = query.Call("JSON_EXTRACT", query.Field(fmt.Sprintf("__slot_%d", slot)), query.Lit(query.StringValue("$."+strings.Join(n.Path[1:], "."))))
						}
					} else if docSlot, exists := tbl.colIndex["_doc"]; exists {
						out = query.Call("JSON_EXTRACT", query.Field(fmt.Sprintf("__slot_%d", docSlot)), query.Lit(query.StringValue("$."+strings.Join(n.Path, "."))))
					} else {
						out = query.Lit(query.NullValue())
					}
				}
			}
		}
		if out == nil {
			target, err := lowerExprForMem(n.Target, tbl, params)
			if err != nil {
				return nil, err
			}
			out = query.Call("JSON_EXTRACT", target, query.Lit(query.StringValue("$."+strings.Join(n.Path, "."))))
		}
		if n.AsText {
			return query.Call("JSON_TEXT", out), nil
		}
		return out, nil
	case *CastExpr:
		ch, err := lowerExprForMem(n.Expr, tbl, params)
		if err != nil {
			return nil, err
		}
		var lookup func(string) (string, bool)
		if tbl != nil {
			lookup = tbl.sessionLookup
		}
		return lowerSQLCastExprWithLookup(n.Expr, ch, n.TargetType, lookup)
	case *ArrayExpr:
		args := make([]*query.Expr, len(n.Elements))
		allLit := true
		for i, elem := range n.Elements {
			le, err := lowerExprForMem(elem, tbl, params)
			if err != nil {
				return nil, err
			}
			if le == nil || le.Kind != query.ExprLiteral {
				allLit = false
			}
			args[i] = le
		}
		if allLit {
			vals := make([]query.Value, len(args))
			for i, a := range args {
				if a.Lit.Kind == query.KindMissing {
					vals[i] = query.NullValue()
				} else {
					vals[i] = a.Lit
				}
			}
			return query.Lit(query.ArrayValue(vals)), nil
		}
		return query.Call("MAKE_ARRAY", args...), nil
	case *SubscriptExpr:
		target, err := lowerExprForMem(n.Target, tbl, params)
		if err != nil {
			return nil, err
		}
		idx, err := lowerExprForMem(n.Index, tbl, params)
		if err != nil {
			return nil, err
		}
		if target != nil && target.Kind == query.ExprLiteral && idx != nil && idx.Kind == query.ExprLiteral {
			v, err := query.EvalArraySubscript(target.Lit, idx.Lit)
			if err != nil {
				return nil, err
			}
			return query.Lit(v), nil
		}
		return query.Call("ARRAY_SUBSCRIPT", target, idx), nil
	case *CaseExpr:
		var args []*query.Expr
		var opExpr *query.Expr
		if n.Operand != nil {
			var err error
			opExpr, err = lowerExprForMem(n.Operand, tbl, params)
			if err != nil {
				return nil, err
			}
		}
		for _, w := range n.Whens {
			cond, err := lowerExprForMem(w.Cond, tbl, params)
			if err != nil {
				return nil, err
			}
			if opExpr != nil {
				cond = query.Eq(opExpr, cond)
			}
			res, err := lowerExprForMem(w.Result, tbl, params)
			if err != nil {
				return nil, err
			}
			args = append(args, cond, res)
		}
		if n.Else != nil {
			el, err := lowerExprForMem(n.Else, tbl, params)
			if err != nil {
				return nil, err
			}
			args = append(args, el)
		}
		return query.Call("CASE", args...), nil
	case *FuncExpr:
		if n.Name == "VERSION" {
			if len(n.Args) != 0 {
				return nil, fmt.Errorf("%w: VERSION() takes no arguments", ErrSyntax)
			}
			return query.Lit(query.StringValue("PostgreSQL 17.0 (TreeDB)")), nil
		}
		if n.Name == "CURRENT_DATABASE" {
			if len(n.Args) != 0 {
				return nil, fmt.Errorf("%w: CURRENT_DATABASE() takes no arguments", ErrSyntax)
			}
			dbName := "postgres"
			if tbl != nil && tbl.databaseName != "" {
				dbName = tbl.databaseName
			}
			return query.Lit(query.StringValue(dbName)), nil
		}
		if n.Name == "JSON_EXTRACT" {
			if len(n.Args) != 2 {
				return nil, fmt.Errorf("%w: JSON_EXTRACT requires 2 arguments", ErrSyntax)
			}
			if tbl != nil {
				if id, ok := n.Args[0].(*IdentExpr); ok && len(id.Parts) == 1 {
					base := id.Parts[0]
					isRoot := tbl.rootAliases[base]
					isDoc := !isRoot && (base == "_doc" || (base == "doc" && tbl.resolveSlot("doc") < 0))
					if isRoot || isDoc {
						if pv, err := evalStaticParamExpr(n.Args[1], params); err == nil && pv.Kind == query.KindString {
							p := strings.TrimPrefix(pv.AsString(), "$.")
							p = strings.TrimPrefix(p, "$")
							if p != "" && !strings.ContainsAny(p, "[]*") {
								segs := strings.Split(p, ".")
								if isRoot {
									if slot, exists := tbl.colIndex[base+"."+segs[0]]; exists {
										if len(segs) == 1 {
											return query.Field(fmt.Sprintf("__slot_%d", slot)), nil
										}
										return query.Call("JSON_EXTRACT", query.Field(fmt.Sprintf("__slot_%d", slot)), query.Lit(query.StringValue("$."+strings.Join(segs[1:], ".")))), nil
									}
									if docSlot, exists := tbl.colIndex[base+"._doc"]; exists {
										return query.Call("JSON_EXTRACT", query.Field(fmt.Sprintf("__slot_%d", docSlot)), query.Lit(pv)), nil
									}
									return query.Lit(query.NullValue()), nil
								}
								if slot, exists := tbl.colIndex[segs[0]]; exists {
									if len(segs) == 1 {
										return query.Field(fmt.Sprintf("__slot_%d", slot)), nil
									}
									return query.Call("JSON_EXTRACT", query.Field(fmt.Sprintf("__slot_%d", slot)), query.Lit(query.StringValue("$."+strings.Join(segs[1:], ".")))), nil
								}
								if docSlot, exists := tbl.colIndex["_doc"]; exists {
									return query.Call("JSON_EXTRACT", query.Field(fmt.Sprintf("__slot_%d", docSlot)), query.Lit(pv)), nil
								}
								return query.Lit(query.NullValue()), nil
							}
						}
						if isRoot {
							if docSlot, exists := tbl.colIndex[base+"._doc"]; exists {
								a1, err := lowerExprForMem(n.Args[1], tbl, params)
								if err != nil {
									return nil, err
								}
								return query.Call("JSON_EXTRACT", query.Field(fmt.Sprintf("__slot_%d", docSlot)), a1), nil
							}
						}
					}
				}
			}
		}
		args := make([]*query.Expr, len(n.Args))
		for i, a := range n.Args {
			qa, err := lowerExprForMem(a, tbl, params)
			if err != nil {
				return nil, err
			}
			args[i] = qa
		}
		var sessionLookup func(string) (string, bool)
		if tbl != nil {
			sessionLookup = tbl.sessionLookup
		}
		if qe, ok, err := lowerPGCatalogFunc(n.Name, args, sessionLookup); ok {
			return qe, err
		}
		return query.Call(n.Name, args...), nil
	default:
		return nil, fmt.Errorf("%w: unsupported expression %T", ErrUnsupportedSQL, e)
	}
}

func evalStaticParamExpr(e Expr, params []ParamValue) (query.Value, error) {
	return evalStaticParamExprWithLookup(e, params, nil)
}

func evalStaticParamExprWithLookup(e Expr, params []ParamValue, lookup func(string) (string, bool)) (query.Value, error) {
	switch n := e.(type) {
	case *LiteralExpr:
		return n.Val, nil
	case *ParamExpr:
		if n.Index < 0 || n.Index >= len(params) {
			return query.Value{}, fmt.Errorf("%w: parameter index %d out of range", ErrSyntax, n.Index+1)
		}
		return params[n.Index].Val, nil
	case *CastExpr:
		v, err := evalStaticParamExprWithLookup(n.Expr, params, lookup)
		if err != nil {
			return query.Value{}, err
		}
		return evalSQLCastExprValueWithLookup(n.Expr, v, n.TargetType, lookup)
	case *ArrayExpr:
		vals := make([]query.Value, len(n.Elements))
		for i, elem := range n.Elements {
			v, err := evalStaticParamExprWithLookup(elem, params, lookup)
			if err != nil {
				return query.Value{}, err
			}
			if v.Kind == query.KindMissing {
				v = query.NullValue()
			}
			vals[i] = v
		}
		return query.ArrayValue(vals), nil
	case *SubscriptExpr:
		arr, err := evalStaticParamExprWithLookup(n.Target, params, lookup)
		if err != nil {
			return query.Value{}, err
		}
		idx, err := evalStaticParamExprWithLookup(n.Index, params, lookup)
		if err != nil {
			return query.Value{}, err
		}
		return query.EvalArraySubscript(arr, idx)
	case *UnaryExpr:
		v, err := evalStaticParamExprWithLookup(n.Child, params, lookup)
		if err != nil {
			return query.Value{}, err
		}
		return evalStaticUnaryValue(n.Op, v)
	default:
		return query.Value{}, fmt.Errorf("%w: expected literal or parameter", ErrSyntax)
	}
}

var _ = math.MaxInt64

// evalValuesList materializes a VALUES (...), (...) list as a memTable with
// default column names column1, column2, ...
func (ec *extendedExecCtx) evalValuesList(stmt *SelectStmt, outer *outerScope) (*memTable, error) {
	if len(stmt.Values) == 0 {
		return nil, fmt.Errorf("%w: VALUES requires at least one row", ErrSyntax)
	}
	emptyTbl := newMemTable(nil)
	emptyTbl.databaseName = DatabaseNameFromContext(ec.ctx)
	cols := make([]string, len(stmt.Values[0]))
	for i := range cols {
		cols[i] = fmt.Sprintf("column%d", i+1)
	}
	tbl := newMemTable(cols)
	tbl.databaseName = emptyTbl.databaseName
	tbl.rows = make([][]query.Value, 0, len(stmt.Values))
	for _, row := range stmt.Values {
		if len(row) != len(cols) {
			return nil, fmt.Errorf("%w: VALUES lists must all be the same length", ErrSyntax)
		}
		out := make([]query.Value, len(row))
		for i, e := range row {
			re, err := ec.resolveSubqueriesInExpr(e, outer, emptyTbl)
			if err != nil {
				return nil, err
			}
			if exprHasIdent(re) {
				return nil, fmt.Errorf("%w: VALUES expressions cannot reference columns", ErrUnsupportedSQL)
			}
			ce, err := compileMemExpr(re, emptyTbl, ec.params)
			if err != nil {
				return nil, err
			}
			if out[i], err = ce.eval(nil); err != nil {
				return nil, err
			}
		}
		if ec.budget != nil {
			if err := ec.budget.addBytes(estimateRowBytes(out)); err != nil {
				return nil, err
			}
		}
		tbl.rows = append(tbl.rows, out)
	}
	return tbl, nil
}
