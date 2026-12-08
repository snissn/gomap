package sql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

const (
	reservedMatViewsCollection = "_treedb_sql_matviews"

	matViewSQLStateNotPopulated     = "55000"
	matViewSQLStateWrongObjectType  = "42809"
	matViewSQLStateDuplicateTable   = "42P07"
	matViewSQLStateUndefinedTable   = "42P01"
	matViewSQLStateDependentObjects = "2BP01"
	matViewSQLStateDuplicateColumn  = "42701"
	matViewSQLStateSyntaxError      = "42601"
	matViewSQLStateFeatureNotSupp   = "0A000"
)

// CreateMaterializedViewStmt represents CREATE MATERIALIZED VIEW [IF NOT EXISTS] name [(cols)] AS query [WITH [NO] DATA].
type CreateMaterializedViewStmt struct {
	Name        string
	IfNotExists bool
	Columns     []string
	QuerySQL    string
	Query       *SelectStmt
	WithNoData  bool
	SearchPath  []string
}

func (*CreateMaterializedViewStmt) stmtNode() {}

// RefreshMaterializedViewStmt represents REFRESH MATERIALIZED VIEW [CONCURRENTLY] name [WITH [NO] DATA].
type RefreshMaterializedViewStmt struct {
	Name         string
	Concurrently bool
	WithNoData   bool
}

func (*RefreshMaterializedViewStmt) stmtNode() {}

// DropMaterializedViewStmt represents DROP MATERIALIZED VIEW [IF EXISTS] name [, ...] [CASCADE | RESTRICT].
type DropMaterializedViewStmt struct {
	Names    []string
	IfExists bool
	Cascade  bool
}

func (*DropMaterializedViewStmt) stmtNode() {}

type persistedMatViewRecord struct {
	Name       string   `json:"name"`
	SQL        string   `json:"sql"`
	Columns    []string `json:"columns,omitempty"`
	Populated  bool     `json:"populated"`
	SearchPath []string `json:"search_path,omitempty"`
}

type matViewWrappedStateErr struct {
	state *SQLStateError
	wrap  error
}

func (e *matViewWrappedStateErr) Error() string    { return e.state.Message }
func (e *matViewWrappedStateErr) SQLState() string { return e.state.Code }
func (e *matViewWrappedStateErr) Unwrap() []error  { return []error{e.state, e.wrap} }

func matViewErr(code, format string, a ...any) error {
	return &SQLStateError{Code: code, Message: fmt.Sprintf(format, a...)}
}

func matViewWrapErr(code string, wrap error, format string, a ...any) error {
	return &matViewWrappedStateErr{
		state: &SQLStateError{Code: code, Message: fmt.Sprintf(format, a...)},
		wrap:  wrap,
	}
}

// --- Parsing ---

func (p *parser) parseOptionalWithData(stmtLabel string) (bool, error) {
	if p.cur.Kind != TokWith {
		return false, nil
	}
	p.advance()
	if p.isIdentWord("NO") {
		p.advance()
		if !p.isIdentWord("DATA") {
			return false, fmt.Errorf("%w: expected DATA after WITH NO in %s, got %q at offset %d", ErrSyntax, stmtLabel, p.cur.Raw, p.cur.Pos)
		}
		p.advance()
		return true, nil
	}
	if p.isIdentWord("DATA") {
		p.advance()
		return false, nil
	}
	return false, fmt.Errorf("%w: expected DATA or NO DATA after WITH in %s, got %q at offset %d", ErrSyntax, stmtLabel, p.cur.Raw, p.cur.Pos)
}

func (p *parser) parseCreateMaterializedView() (*CreateMaterializedViewStmt, error) {
	p.advance() // consume MATERIALIZED
	if _, err := p.expect(TokView); err != nil {
		return nil, err
	}
	var ifNotExists bool
	if p.isIdentWord("IF") {
		p.advance()
		if _, err := p.expect(TokNot); err != nil {
			return nil, err
		}
		if _, err := p.expect(TokExists); err != nil {
			return nil, err
		}
		ifNotExists = true
	}
	name, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	var cols []string
	if p.cur.Kind == TokLParen {
		p.advance()
		if p.cur.Kind == TokRParen {
			return nil, fmt.Errorf("%w: empty column list in CREATE MATERIALIZED VIEW at offset %d", ErrSyntax, p.cur.Pos)
		}
		for {
			col, err := p.expectIdent()
			if err != nil {
				return nil, err
			}
			cols = append(cols, col)
			if p.cur.Kind == TokComma {
				p.advance()
				continue
			}
			break
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
	}
	if _, err := p.expect(TokAs); err != nil {
		return nil, err
	}
	if !p.isQueryStart() && p.cur.Kind != TokLParen {
		return nil, fmt.Errorf("%w: CREATE MATERIALIZED VIEW requires a SELECT query at offset %d", ErrSyntax, p.cur.Pos)
	}
	startPos := p.cur.Pos
	sub, err := p.parseSubquerySelect()
	if err != nil {
		return nil, err
	}
	if sub.NumParam > 0 {
		return nil, fmt.Errorf("%w: CREATE MATERIALIZED VIEW query cannot contain parameters", ErrUnsupportedSQL)
	}
	endPos := len(p.lex.src)
	if p.cur.Kind != TokEOF {
		endPos = p.cur.Pos
	}
	querySQL := strings.TrimSpace(p.lex.src[startPos:endPos])
	withNoData, err := p.parseOptionalWithData("CREATE MATERIALIZED VIEW")
	if err != nil {
		return nil, err
	}
	return &CreateMaterializedViewStmt{
		Name: name, IfNotExists: ifNotExists, Columns: cols,
		QuerySQL: querySQL, Query: sub, WithNoData: withNoData,
	}, nil
}

func (p *parser) parseRefreshMaterializedView() (*RefreshMaterializedViewStmt, error) {
	p.advance() // consume REFRESH
	if !p.isIdentWord("MATERIALIZED") {
		return nil, fmt.Errorf("%w: expected MATERIALIZED after REFRESH, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
	p.advance()
	if _, err := p.expect(TokView); err != nil {
		return nil, err
	}
	var concurrently bool
	if p.isIdentWord("CONCURRENTLY") {
		concurrently = true
		p.advance()
	}
	name, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	withNoData, err := p.parseOptionalWithData("REFRESH MATERIALIZED VIEW")
	if err != nil {
		return nil, err
	}
	return &RefreshMaterializedViewStmt{Name: name, Concurrently: concurrently, WithNoData: withNoData}, nil
}

func (p *parser) parseDropMaterializedView() (*DropMaterializedViewStmt, error) {
	p.advance() // consume MATERIALIZED
	if _, err := p.expect(TokView); err != nil {
		return nil, err
	}
	var ifExists bool
	if p.isIdentWord("IF") {
		p.advance()
		if _, err := p.expect(TokExists); err != nil {
			return nil, err
		}
		ifExists = true
	}
	var names []string
	for {
		name, err := p.parseTableName()
		if err != nil {
			return nil, err
		}
		names = append(names, name)
		if p.cur.Kind == TokComma {
			p.advance()
			continue
		}
		break
	}
	var cascade bool
	if p.isIdentWord("CASCADE") {
		cascade = true
		p.advance()
	} else if p.isIdentWord("RESTRICT") {
		p.advance()
	}
	return &DropMaterializedViewStmt{Names: names, IfExists: ifExists, Cascade: cascade}, nil
}

// --- Catalog persistence ---

func openOrCreateMatViewsCollection(mgr *collections.CollectionManager) (*collections.Collection, error) {
	if col, err := mgr.OpenCollection(reservedMatViewsCollection); err == nil {
		return col, nil
	} else if !errors.Is(err, collections.ErrCollectionNotFound) {
		return nil, err
	}
	meta := collections.CollectionMeta{
		Name:    reservedMatViewsCollection,
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}
	if _, _, err := mgr.CreateCollectionWithStatus(meta); err != nil {
		return nil, err
	}
	return mgr.OpenCollection(reservedMatViewsCollection)
}

func lookupMatViewInCol(col *collections.Collection, name string) (persistedMatViewRecord, bool, error) {
	raw, err := col.Get([]byte(name))
	if err != nil || len(raw) == 0 {
		return persistedMatViewRecord{}, false, err
	}
	var rec persistedMatViewRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return persistedMatViewRecord{}, false, fmt.Errorf("treedb/sql: corrupt materialized view metadata for %q: %w", name, err)
	}
	return rec, true, nil
}

func lookupMatView(ctx context.Context, mgr *collections.CollectionManager, name string) (persistedMatViewRecord, bool, error) {
	if err := ctx.Err(); err != nil || mgr == nil || name == "" || isReservedInternalCollection(name) {
		return persistedMatViewRecord{}, false, err
	}
	col, err := mgr.OpenCollection(reservedMatViewsCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return persistedMatViewRecord{}, false, nil
		}
		return persistedMatViewRecord{}, false, err
	}
	return lookupMatViewInCol(col, name)
}

func putMatViewRecord(col *collections.Collection, rec persistedMatViewRecord) error {
	payload, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if matched, err := col.Replace([]byte(rec.Name), payload); err != nil || matched {
		return err
	}
	_, err = col.InsertBatch([][]byte{[]byte(rec.Name)}, [][]byte{payload})
	return err
}

func listMatViews(ctx context.Context, mgr *collections.CollectionManager) ([]persistedMatViewRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	col, err := mgr.OpenCollection(reservedMatViewsCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, nil
		}
		return nil, err
	}
	var out []persistedMatViewRecord
	_, err = col.ScanDocumentsFunc(math.MaxInt, func(doc collections.DocumentRecord) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if len(doc.Document) == 0 {
			return true, nil
		}
		var rec persistedMatViewRecord
		if err := json.Unmarshal(doc.Document, &rec); err != nil {
			return false, fmt.Errorf("treedb/sql: corrupt materialized view metadata: %w", err)
		}
		out = append(out, rec)
		return true, nil
	})
	return out, err
}

// --- Guards (unpopulated SELECT & direct DML rejection) ---

func checkNotMatViewDML(ctx context.Context, mgr *collections.CollectionManager, stmt Stmt) error {
	if mgr == nil || stmt == nil {
		return nil
	}
	mvCol, err := mgr.OpenCollection(reservedMatViewsCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil
		}
		return err
	}
	var target string
	var notTable bool
	switch s := stmt.(type) {
	case *InsertStmt:
		target = s.Table
		if _, ok, err := lookupMatViewInCol(mvCol, target); err != nil {
			return err
		} else if ok {
			return matViewWrapErr(matViewSQLStateWrongObjectType, ErrUnsupportedSQL, "cannot change materialized view %q", target)
		}
		if s.Select != nil {
			if err := checkSelectMatViewsPopulatedWithCol(ctx, mgr, mvCol, s.Select); err != nil {
				return err
			}
		}
		var refs []string
		seen := make(map[string]bool)
		cteScope := make(map[string]bool)
		for _, row := range s.Rows {
			for _, e := range row {
				walkExprTableRefs(e, cteScope, seen, &refs)
			}
		}
		for _, item := range s.Returning {
			walkExprTableRefs(item.Expr, cteScope, seen, &refs)
		}
		return checkTableRefsPopulated(ctx, mgr, mvCol, refs, make(map[string]bool))
	case *UpdateStmt:
		target = s.Table
		if _, ok, err := lookupMatViewInCol(mvCol, target); err != nil {
			return err
		} else if ok {
			return matViewWrapErr(matViewSQLStateWrongObjectType, ErrUnsupportedSQL, "cannot change materialized view %q", target)
		}
		var refs []string
		seen := make(map[string]bool)
		cteScope := make(map[string]bool)
		walkTableRefPtr(s.From, cteScope, seen, &refs)
		for _, j := range s.FromJoins {
			walkJoinTableRefs(j, cteScope, seen, &refs)
		}
		for _, a := range s.Assignments {
			walkExprTableRefs(a.Value, cteScope, seen, &refs)
		}
		walkExprTableRefs(s.Where, cteScope, seen, &refs)
		for _, item := range s.Returning {
			walkExprTableRefs(item.Expr, cteScope, seen, &refs)
		}
		return checkTableRefsPopulated(ctx, mgr, mvCol, refs, make(map[string]bool))
	case *DeleteStmt:
		target = s.Table
		if _, ok, err := lookupMatViewInCol(mvCol, target); err != nil {
			return err
		} else if ok {
			return matViewWrapErr(matViewSQLStateWrongObjectType, ErrUnsupportedSQL, "cannot change materialized view %q", target)
		}
		var refs []string
		seen := make(map[string]bool)
		cteScope := make(map[string]bool)
		walkTableRefPtr(s.Using, cteScope, seen, &refs)
		for _, j := range s.UsingJoins {
			walkJoinTableRefs(j, cteScope, seen, &refs)
		}
		walkExprTableRefs(s.Where, cteScope, seen, &refs)
		for _, item := range s.Returning {
			walkExprTableRefs(item.Expr, cteScope, seen, &refs)
		}
		return checkTableRefsPopulated(ctx, mgr, mvCol, refs, make(map[string]bool))
	case *DropTableStmt:
		target, notTable = s.Name, true
	case *TruncateTableStmt:
		target, notTable = s.Table, true
	case *CreateTableStmt:
		if s.AsSelect != nil && !s.WithNoData {
			return checkSelectMatViewsPopulatedWithCol(ctx, mgr, mvCol, s.AsSelect)
		}
		return nil
	default:
		return nil
	}
	if _, ok, err := lookupMatViewInCol(mvCol, target); err != nil {
		return err
	} else if ok {
		if notTable {
			return matViewWrapErr(matViewSQLStateWrongObjectType, ErrUnsupportedSQL, "%q is not a table", target)
		}
		return matViewWrapErr(matViewSQLStateWrongObjectType, ErrUnsupportedSQL, "cannot change materialized view %q", target)
	}
	return nil
}

func checkSelectMatViewsPopulated(ctx context.Context, mgr *collections.CollectionManager, sel *SelectStmt) error {
	if mgr == nil || sel == nil {
		return nil
	}
	mvCol, err := mgr.OpenCollection(reservedMatViewsCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil
		}
		return err
	}
	return checkSelectMatViewsPopulatedWithCol(ctx, mgr, mvCol, sel)
}

func checkSelectMatViewsPopulatedWithCol(ctx context.Context, mgr *collections.CollectionManager, mvCol *collections.Collection, sel *SelectStmt) error {
	return checkTableRefsPopulated(ctx, mgr, mvCol, collectSelectTableRefs(sel), make(map[string]bool))
}

func checkTableRefsPopulated(ctx context.Context, mgr *collections.CollectionManager, mvCol *collections.Collection, refs []string, seenViews map[string]bool) error {
	for _, name := range refs {
		if name == "" {
			continue
		}
		if rec, ok, err := lookupMatViewInCol(mvCol, name); err != nil {
			return err
		} else if ok {
			if !rec.Populated {
				return matViewErr(matViewSQLStateNotPopulated, "materialized view %q has not been populated", rec.Name)
			}
			continue
		}
		if !seenViews[name] {
			if viewSQL, isView, vErr := lookupView(ctx, mgr, name); vErr == nil && isView {
				seenViews[name] = true
				if parsed, pErr := Parse(viewSQL); pErr == nil {
					if vSel, ok := parsed.(*SelectStmt); ok {
						if err := checkTableRefsPopulated(ctx, mgr, mvCol, collectSelectTableRefs(vSel), seenViews); err != nil {
							return err
						}
					}
				}
			}
		}
	}
	return nil
}

func collectSelectTableRefs(sel *SelectStmt) []string {
	var refs []string
	walkSelectTableRefs(sel, make(map[string]bool), make(map[string]bool), &refs)
	return refs
}

func walkTableRefPtr(ref *TableRef, cteScope, seen map[string]bool, out *[]string) {
	if ref == nil {
		return
	}
	if ref.Subquery != nil {
		walkSelectTableRefs(ref.Subquery, cteScope, seen, out)
	} else if ref.TableFunc != nil {
		for _, a := range ref.TableFunc.Args {
			walkExprTableRefs(a, cteScope, seen, out)
		}
	} else if ref.Name != "" && !cteScope[strings.ToLower(ref.Name)] && !seen[ref.Name] {
		seen[ref.Name] = true
		*out = append(*out, ref.Name)
	}
}

func walkJoinTableRefs(j *JoinClause, cteScope, seen map[string]bool, out *[]string) {
	if j == nil {
		return
	}
	if j.Subquery != nil {
		walkSelectTableRefs(j.Subquery, cteScope, seen, out)
	} else if j.TableFunc != nil {
		for _, a := range j.TableFunc.Args {
			walkExprTableRefs(a, cteScope, seen, out)
		}
	} else if j.Table != "" && !cteScope[strings.ToLower(j.Table)] && !seen[j.Table] {
		seen[j.Table] = true
		*out = append(*out, j.Table)
	}
	walkExprTableRefs(j.OnExpr, cteScope, seen, out)
}

func walkSelectTableRefs(sel *SelectStmt, outerCTEs, seen map[string]bool, out *[]string) {
	if sel == nil {
		return
	}
	cteScope := outerCTEs
	if len(sel.With) > 0 {
		cteScope = make(map[string]bool, len(outerCTEs)+len(sel.With))
		for k := range outerCTEs {
			cteScope[k] = true
		}
		for _, cte := range sel.With {
			if cte == nil {
				continue
			}
			if cte.Query != nil && cte.Query.recursive != nil {
				cteScope[strings.ToLower(cte.Name)] = true
				walkSelectTableRefs(cte.Query, cteScope, seen, out)
			} else {
				walkSelectTableRefs(cte.Query, cteScope, seen, out)
				cteScope[strings.ToLower(cte.Name)] = true
			}
		}
	}
	walkTableRefPtr(&sel.From, cteScope, seen, out)
	walkJoinTableRefs(sel.Join, cteScope, seen, out)
	for _, ej := range sel.ExtraJoins {
		walkJoinTableRefs(ej, cteScope, seen, out)
	}
	for _, item := range sel.Select {
		walkExprTableRefs(item.Expr, cteScope, seen, out)
	}
	walkExprTableRefs(sel.Where, cteScope, seen, out)
	walkExprTableRefs(sel.Having, cteScope, seen, out)
	for _, g := range sel.GroupBy {
		walkExprTableRefs(g, cteScope, seen, out)
	}
	for _, ob := range sel.OrderBy {
		walkExprTableRefs(ob.Expr, cteScope, seen, out)
	}
	if sel.recursive != nil && sel.recursive.term != nil {
		walkSelectTableRefs(sel.recursive.term, cteScope, seen, out)
	}
}

func walkExprTableRefs(e Expr, cteScope, seen map[string]bool, out *[]string) {
	if e == nil {
		return
	}
	switch n := e.(type) {
	case *SubqueryExpr:
		walkSelectTableRefs(n.Query, cteScope, seen, out)
	case *InSubqueryExpr:
		walkExprTableRefs(n.Child, cteScope, seen, out)
		walkSelectTableRefs(n.Query, cteScope, seen, out)
	case *ExistsExpr:
		walkSelectTableRefs(n.Query, cteScope, seen, out)
	case *BinaryExpr:
		walkExprTableRefs(n.Left, cteScope, seen, out)
		walkExprTableRefs(n.Right, cteScope, seen, out)
	case *UnaryExpr:
		walkExprTableRefs(n.Child, cteScope, seen, out)
	case *InExpr:
		walkExprTableRefs(n.Child, cteScope, seen, out)
		for _, item := range n.List {
			walkExprTableRefs(item, cteScope, seen, out)
		}
	case *BetweenExpr:
		walkExprTableRefs(n.Child, cteScope, seen, out)
		walkExprTableRefs(n.Low, cteScope, seen, out)
		walkExprTableRefs(n.High, cteScope, seen, out)
	case *LikeExpr:
		walkExprTableRefs(n.Child, cteScope, seen, out)
		walkExprTableRefs(n.Pattern, cteScope, seen, out)
	case *JSONPathExpr:
		walkExprTableRefs(n.Target, cteScope, seen, out)
	case *FuncExpr:
		for _, a := range n.Args {
			walkExprTableRefs(a, cteScope, seen, out)
		}
	case *CastExpr:
		walkExprTableRefs(n.Expr, cteScope, seen, out)
	case *ArrayExpr:
		for _, el := range n.Elements {
			walkExprTableRefs(el, cteScope, seen, out)
		}
	case *SubscriptExpr:
		walkExprTableRefs(n.Target, cteScope, seen, out)
		walkExprTableRefs(n.Index, cteScope, seen, out)
	case *CaseExpr:
		walkExprTableRefs(n.Operand, cteScope, seen, out)
		for _, w := range n.Whens {
			walkExprTableRefs(w.Cond, cteScope, seen, out)
			walkExprTableRefs(w.Result, cteScope, seen, out)
		}
		walkExprTableRefs(n.Else, cteScope, seen, out)
	case *WindowExpr:
		if n.Func != nil {
			for _, a := range n.Func.Args {
				walkExprTableRefs(a, cteScope, seen, out)
			}
		}
	}
}

// --- Execution ---

func applyMatViewColumnAliases(cols, aliases []string) ([]string, error) {
	if len(aliases) == 0 {
		return cols, nil
	}
	seenAlias := make(map[string]bool, len(aliases))
	for _, a := range aliases {
		low := strings.ToLower(a)
		if seenAlias[low] {
			return nil, matViewErr(matViewSQLStateDuplicateColumn, "column %q specified more than once", a)
		}
		seenAlias[low] = true
	}
	if len(aliases) > len(cols) {
		return nil, matViewErr(matViewSQLStateSyntaxError, "CREATE MATERIALIZED VIEW specifies more column names than columns")
	}
	out := append([]string(nil), cols...)
	copy(out, aliases)
	seenFinal := make(map[string]bool, len(out))
	for _, c := range out {
		low := strings.ToLower(c)
		if seenFinal[low] {
			return nil, matViewErr(matViewSQLStateDuplicateColumn, "column %q specified more than once", c)
		}
		seenFinal[low] = true
	}
	return out, nil
}

type matViewMaterialized struct {
	colDefs    []ColumnDef
	colNames   []string
	projTypes  []string
	rows       [][]query.Value
	mixedTypes bool
}

func materializeMatViewQuery(ctx context.Context, mgr *collections.CollectionManager, sel *SelectStmt, aliases []string, name string, withNoData bool, qOpts query.QueryOptions) (matViewMaterialized, error) {
	if expanded, err := expandUserFunctionsInStmt(ctx, mgr, sel); err != nil {
		return matViewMaterialized{}, err
	} else if expSel, ok := expanded.(*SelectStmt); ok {
		sel = expSel
	}
	var (
		cols      []string
		projTypes []string
		rows      [][]query.Value
		err       error
	)
	if withNoData {
		if cols, projTypes, err = inferCTASProjectionSchema(ctx, mgr, sel, nil, nil, nil); err != nil {
			return matViewMaterialized{}, err
		}
		if err = validateSelectForWithNoData(ctx, mgr, sel, nil, qOpts); err != nil {
			return matViewMaterialized{}, err
		}
	} else {
		if err = checkSelectMatViewsPopulated(ctx, mgr, sel); err != nil {
			return matViewMaterialized{}, err
		}
		projCols, pTypes, projErr := inferCTASProjectionSchema(ctx, mgr, sel, nil, nil, nil)
		if cols, rows, err = materializeSelectWithCols(ctx, mgr, sel, nil, qOpts); err != nil {
			return matViewMaterialized{}, err
		}
		if projErr == nil && len(projCols) == len(cols) {
			projTypes = pTypes
		}
	}
	aliased, err := applyMatViewColumnAliases(cols, aliases)
	if err != nil {
		return matViewMaterialized{}, err
	}
	colDefs, colNames, mixedTypes, err := inferCTASColumns(aliased, projTypes, rows, name)
	if err != nil {
		return matViewMaterialized{}, err
	}
	return matViewMaterialized{colDefs: colDefs, colNames: colNames, projTypes: projTypes, rows: rows, mixedTypes: mixedTypes}, nil
}

func buildMatViewBackingCreateStmt(name string, m matViewMaterialized, sel *SelectStmt) (CreateTableStmt, error) {
	createStmt := CreateTableStmt{Name: name, Columns: m.colDefs}
	hasBytes, needsBSON, hasLargeUint64 := ctasInspectBSONRequirements(m.colDefs, m.projTypes, m.rows, sel)
	if m.mixedTypes || needsBSON {
		if hasBytes || needsBSON {
			if hasLargeUint64 {
				return CreateTableStmt{}, fmt.Errorf("%w: CREATE MATERIALIZED VIEW %q cannot preserve native BSON/BYTEA values with large uint64", ErrUnsupportedSQL, name)
			}
			createStmt.Options = append(createStmt.Options, DDLOption{Key: "document_format", Value: "bson"})
		}
		createStmt.Engine = "document"
		createStmt.HasEngine = true
	}
	return createStmt, nil
}

func matViewRelationExists(ctx context.Context, mgr *collections.CollectionManager, name string) (bool, error) {
	if _, ok, err := lookupMatView(ctx, mgr, name); err != nil || ok {
		return ok, err
	}
	if _, ok, err := lookupView(ctx, mgr, name); err != nil || ok {
		return ok, err
	}
	return tableExists(mgr, name)
}

func matViewNotFoundOrWrongTypeErr(ctx context.Context, mgr *collections.CollectionManager, name, missingFmt string) error {
	if _, isView, err := lookupView(ctx, mgr, name); err == nil && isView {
		return matViewErr(matViewSQLStateWrongObjectType, "%q is not a materialized view", name)
	}
	if existsTable, err := tableExists(mgr, name); err == nil && existsTable {
		return matViewErr(matViewSQLStateWrongObjectType, "%q is not a materialized view", name)
	}
	return matViewWrapErr(matViewSQLStateUndefinedTable, collections.ErrCollectionNotFound, missingFmt, name)
}

// ExecCreateMaterializedView executes CREATE MATERIALIZED VIEW [IF NOT EXISTS] name [(cols)] AS query [WITH [NO] DATA].
func ExecCreateMaterializedView(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateMaterializedViewStmt, defaultFormat collections.DocumentFormat, qOpts query.QueryOptions) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if mgr == nil || stmt == nil || stmt.Query == nil {
		return 0, fmt.Errorf("%w: invalid CREATE MATERIALIZED VIEW statement", ErrSyntax)
	}
	if err := collections.ValidateCollectionName(stmt.Name); err != nil {
		return 0, err
	}
	if isReservedInternalCollection(stmt.Name) {
		return 0, fmt.Errorf("treedb/sql: materialized view name %q is reserved", stmt.Name)
	}
	if stmt.Query.Explain {
		return 0, fmt.Errorf("%w: EXPLAIN is not allowed in CREATE MATERIALIZED VIEW", ErrUnsupportedSQL)
	}
	if exists, err := matViewRelationExists(ctx, mgr, stmt.Name); err != nil {
		return 0, err
	} else if exists {
		if stmt.IfNotExists {
			return 0, nil
		}
		return 0, matViewErr(matViewSQLStateDuplicateTable, "relation %q already exists", stmt.Name)
	}

	m, err := materializeMatViewQuery(ctx, mgr, stmt.Query, stmt.Columns, stmt.Name, stmt.WithNoData, qOpts)
	if err != nil {
		return 0, err
	}
	createStmt, err := buildMatViewBackingCreateStmt(stmt.Name, m, stmt.Query)
	if err != nil {
		return 0, err
	}

	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Name)
	if err != nil {
		return 0, err
	}
	defer unlock()

	if exists, err := matViewRelationExists(ctx, mgr, stmt.Name); err != nil {
		return 0, err
	} else if exists {
		if stmt.IfNotExists {
			return 0, nil
		}
		return 0, matViewErr(matViewSQLStateDuplicateTable, "relation %q already exists", stmt.Name)
	}

	var created bool
	if err := execCreateTableWithCreatedLocked(ctx, mgr, &createStmt, nil, &created, true); err != nil || !created {
		return 0, err
	}
	var inserted int64
	if !stmt.WithNoData && len(m.rows) > 0 {
		insStmt := &InsertStmt{Table: stmt.Name, Columns: m.colNames, Rows: valuesToLiteralExprRows(m.rows)}
		n, err := execInsertLocked(ctx, mgr, insStmt, -1, nil, defaultFormat, qOpts)
		if err != nil {
			_, _ = mgr.DropCollection(stmt.Name)
			return 0, err
		}
		inserted = n
	}
	mvCol, err := openOrCreateMatViewsCollection(mgr)
	if err != nil {
		_, _ = mgr.DropCollection(stmt.Name)
		return 0, err
	}
	rec := persistedMatViewRecord{
		Name:       stmt.Name,
		SQL:        stmt.QuerySQL,
		Columns:    stmt.Columns,
		Populated:  !stmt.WithNoData,
		SearchPath: append([]string(nil), stmt.SearchPath...),
	}
	if err := putMatViewRecord(mvCol, rec); err != nil {
		_, _ = mgr.DropCollection(stmt.Name)
		return 0, err
	}
	return inserted, nil
}

func clearMatViewBackingLocked(ctx context.Context, col *collections.Collection) error {
	var ids [][]byte
	if _, err := col.ScanDocumentIDsFunc(math.MaxInt, func(id []byte) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		cp := make([]byte, len(id))
		copy(cp, id)
		ids = append(ids, cp)
		return true, nil
	}); err != nil {
		return err
	}
	for start := 0; start < len(ids); start += 1024 {
		end := start + 1024
		if end > len(ids) {
			end = len(ids)
		}
		if _, err := col.DeleteBatch(ids[start:end]); err != nil {
			return err
		}
	}
	return nil
}

func backingSchemaMatchesCols(col *collections.Collection, colNames []string) bool {
	if col == nil {
		return false
	}
	rs := col.Meta().Options.RowSchema
	if rs == nil {
		return true
	}
	if len(rs.Columns) != len(colNames) {
		return false
	}
	for i, c := range rs.Columns {
		if c.Name != colNames[i] {
			return false
		}
	}
	return true
}

// ExecRefreshMaterializedView executes REFRESH MATERIALIZED VIEW [CONCURRENTLY] name [WITH [NO] DATA].
func ExecRefreshMaterializedView(ctx context.Context, mgr *collections.CollectionManager, stmt *RefreshMaterializedViewStmt, defaultFormat collections.DocumentFormat, qOpts query.QueryOptions) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if mgr == nil || stmt == nil {
		return fmt.Errorf("%w: invalid REFRESH MATERIALIZED VIEW statement", ErrSyntax)
	}
	rec, ok, err := lookupMatView(ctx, mgr, stmt.Name)
	if err != nil {
		return err
	}
	if !ok {
		return matViewNotFoundOrWrongTypeErr(ctx, mgr, stmt.Name, "relation %q does not exist")
	}
	if stmt.Concurrently && stmt.WithNoData {
		return matViewWrapErr(matViewSQLStateFeatureNotSupp, ErrUnsupportedSQL, "CONCURRENTLY and WITH NO DATA options cannot be used together")
	}
	if stmt.Concurrently && !rec.Populated {
		return matViewWrapErr(matViewSQLStateFeatureNotSupp, ErrUnsupportedSQL, "CONCURRENTLY cannot be used when the materialized view is not populated")
	}
	if stmt.WithNoData {
		unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Name)
		if err != nil {
			return err
		}
		defer unlock()
		col, err := mgr.OpenCollection(stmt.Name)
		if err != nil {
			return err
		}
		if err := clearMatViewBackingLocked(ctx, col); err != nil {
			return err
		}
		mvCol, err := openOrCreateMatViewsCollection(mgr)
		if err != nil {
			return err
		}
		rec.Populated = false
		return putMatViewRecord(mvCol, rec)
	}

	parsed, err := Parse(rec.SQL)
	if err != nil {
		return err
	}
	sel, ok := parsed.(*SelectStmt)
	if !ok {
		return fmt.Errorf("treedb/sql: materialized view %q does not contain a SELECT statement", stmt.Name)
	}
	if len(rec.SearchPath) > 0 {
		if resolved, rErr := resolveSelectWithSearchPath(ctx, mgr, rec.SearchPath, sel); rErr != nil {
			return rErr
		} else if resolved != nil {
			sel = resolved
		}
	}
	m, err := materializeMatViewQuery(ctx, mgr, sel, rec.Columns, stmt.Name, false, qOpts)
	if err != nil {
		return err
	}

	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Name)
	if err != nil {
		return err
	}
	defer unlock()

	mvCol, err := openOrCreateMatViewsCollection(mgr)
	if err != nil {
		return err
	}
	if rec, ok, err = lookupMatViewInCol(mvCol, stmt.Name); err != nil {
		return err
	} else if !ok {
		return matViewWrapErr(matViewSQLStateUndefinedTable, collections.ErrCollectionNotFound, "relation %q does not exist", stmt.Name)
	}

	col, err := mgr.OpenCollection(stmt.Name)
	if err != nil && !errors.Is(err, collections.ErrCollectionNotFound) {
		return err
	}
	recreate := err != nil || !backingSchemaMatchesCols(col, m.colNames)

	// Stage the refreshed rows in a temporary collection and atomically swap it
	// into place via RenameCollection so a failed refresh (e.g. unique index
	// violation) never clears or corrupts the existing materialized snapshot.
	var tempName string
	for attempt := 0; attempt < 32; attempt++ {
		cand := fmt.Sprintf("__treedb_sql_alter_%d_%d", time.Now().UnixNano(), alterTempSeq.Add(1))
		if recreate {
			createStmt, bErr := buildMatViewBackingCreateStmt(cand, m, sel)
			if bErr != nil {
				return bErr
			}
			var created bool
			if cErr := execCreateTableWithCreatedLocked(ctx, mgr, &createStmt, nil, &created, true); cErr != nil {
				return cErr
			}
			if created {
				tempName = cand
				break
			}
		} else {
			tempMeta := col.Meta()
			tempMeta.Name = cand
			_, existed, cErr := mgr.CreateCollectionWithStatus(tempMeta)
			if cErr != nil {
				return cErr
			}
			if !existed {
				tempName = cand
				break
			}
		}
	}
	if tempName == "" {
		return fmt.Errorf("treedb/sql: failed to allocate staging collection for REFRESH MATERIALIZED VIEW %q", stmt.Name)
	}
	published := false
	defer func() {
		if !published {
			_, _ = mgr.DropCollection(tempName)
		}
	}()

	if len(m.rows) > 0 {
		insStmt := &InsertStmt{Table: tempName, Columns: m.colNames, Rows: valuesToLiteralExprRows(m.rows)}
		if _, err := execInsertLocked(ctx, mgr, insStmt, -1, nil, defaultFormat, qOpts); err != nil {
			return err
		}
	}
	if err := mgr.RenameCollection(tempName, stmt.Name, true); err != nil {
		if errors.Is(err, collections.ErrRenameCollectionUnsupported) {
			return fmt.Errorf("%w: %v", ErrUnsupportedSQL, err)
		}
		return err
	}
	published = true
	rec.Populated = true
	return putMatViewRecord(mvCol, rec)
}

// ExecDropMaterializedView executes DROP MATERIALIZED VIEW [IF EXISTS] name [, ...] [CASCADE | RESTRICT].
func ExecDropMaterializedView(ctx context.Context, mgr *collections.CollectionManager, stmt *DropMaterializedViewStmt) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if mgr == nil || stmt == nil || len(stmt.Names) == 0 {
		return nil, fmt.Errorf("%w: invalid DROP MATERIALIZED VIEW statement", ErrSyntax)
	}

	dropSet := make(map[string]bool)
	var dropOrder []string
	seen := make(map[string]bool, len(stmt.Names))
	for _, name := range stmt.Names {
		if seen[name] {
			continue
		}
		seen[name] = true
		_, isMV, err := lookupMatView(ctx, mgr, name)
		if err != nil {
			return nil, err
		}
		if !isMV {
			if _, isView, vErr := lookupView(ctx, mgr, name); vErr == nil && isView {
				return nil, matViewErr(matViewSQLStateWrongObjectType, "%q is not a materialized view", name)
			}
			if existsTable, tErr := tableExists(mgr, name); tErr == nil && existsTable {
				return nil, matViewErr(matViewSQLStateWrongObjectType, "%q is not a materialized view", name)
			}
			if !stmt.IfExists {
				return nil, matViewWrapErr(matViewSQLStateUndefinedTable, collections.ErrCollectionNotFound, "materialized view %q does not exist", name)
			}
			continue
		}
		dropSet[name] = true
		dropOrder = append(dropOrder, name)
	}
	if len(dropOrder) == 0 {
		return nil, nil
	}

	allMVs, err := listMatViews(ctx, mgr)
	if err != nil {
		return nil, err
	}
	mvDeps := make(map[string][]string, len(allMVs))
	for _, mv := range allMVs {
		if parsed, pErr := Parse(mv.SQL); pErr == nil {
			if sel, ok := parsed.(*SelectStmt); ok {
				if len(mv.SearchPath) > 0 {
					if resolved, rErr := resolveSelectWithSearchPath(ctx, mgr, mv.SearchPath, sel); rErr == nil && resolved != nil {
						sel = resolved
					}
				}
				mvDeps[mv.Name] = collectSelectTableRefs(sel)
			}
		}
	}

	var allViews []persistedViewRecord
	viewDeps := make(map[string][]string)
	if vCol, vErr := mgr.OpenCollection(reservedViewsCollection); vErr == nil {
		_, scanErr := vCol.ScanDocumentsFunc(math.MaxInt, func(doc collections.DocumentRecord) (bool, error) {
			var vRec persistedViewRecord
			if len(doc.Document) == 0 || json.Unmarshal(doc.Document, &vRec) != nil {
				return true, nil
			}
			allViews = append(allViews, vRec)
			if parsed, pErr := Parse(vRec.SQL); pErr == nil {
				if sel, ok := parsed.(*SelectStmt); ok {
					viewDeps[vRec.Name] = collectSelectTableRefs(sel)
				}
			}
			return true, nil
		})
		if scanErr != nil {
			return nil, scanErr
		}
	}

	// Fixed-point dependency closure across both materialized views and ordinary views.
	var viewsToDrop []string
	for changed := true; changed; {
		changed = false
		for _, mv := range allMVs {
			if dropSet[mv.Name] {
				continue
			}
			for _, ref := range mvDeps[mv.Name] {
				if dropSet[ref] {
					if !stmt.Cascade {
						return nil, matViewErr(matViewSQLStateDependentObjects, "cannot drop materialized view %q because other objects depend on it", ref)
					}
					dropSet[mv.Name] = true
					dropOrder = append(dropOrder, mv.Name)
					changed = true
					break
				}
			}
		}
		for _, vRec := range allViews {
			if dropSet[vRec.Name] {
				continue
			}
			for _, ref := range viewDeps[vRec.Name] {
				if dropSet[ref] {
					if !stmt.Cascade {
						return nil, matViewErr(matViewSQLStateDependentObjects, "cannot drop materialized view %q because other objects depend on it", ref)
					}
					dropSet[vRec.Name] = true
					viewsToDrop = append(viewsToDrop, vRec.Name)
					changed = true
					break
				}
			}
		}
	}

	mvCol, err := mgr.OpenCollection(reservedMatViewsCollection)
	if err != nil && !errors.Is(err, collections.ErrCollectionNotFound) {
		return nil, err
	}
	for _, name := range dropOrder {
		unlock, err := acquireTableWriteLock(ctx, mgr, name)
		if err != nil {
			return nil, err
		}
		if mvCol != nil {
			if _, dErr := mvCol.DeleteDocument([]byte(name)); dErr != nil {
				unlock()
				return nil, dErr
			}
		}
		if _, dErr := mgr.DropCollection(name); dErr != nil && !errors.Is(dErr, collections.ErrCollectionNotFound) {
			unlock()
			return nil, dErr
		}
		unlock()
	}
	if len(viewsToDrop) > 0 {
		if vCol, vErr := mgr.OpenCollection(reservedViewsCollection); vErr == nil {
			for _, vName := range viewsToDrop {
				_, _ = vCol.DeleteDocument([]byte(vName))
			}
		}
	}
	return dropOrder, nil
}
