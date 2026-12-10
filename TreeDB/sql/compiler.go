package sql

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

// ParamValue holds a bound SQL parameter value. When IsVec is true, Vec holds
// a float32 vector directly without string conversion.
type ParamValue struct {
	Val   query.Value
	Vec   []float32
	IsVec bool
}

// joinFieldExtract records a post-extraction from a Lookup join object slot.
type joinFieldExtract struct {
	OutColIdx    int
	SourceColIdx int
	Field        string // empty means whole object
}

// CompiledSelect pairs a compiled TreeDB/query physical plan with SQL-level
// output metadata (EXPLAIN mode, column names, join field extraction, star format).
type CompiledSelect struct {
	Plan          *query.CompiledPlan
	Explain       bool
	LimitZero     bool
	PostDistinct  bool
	PostLimit     int
	PostOffset    int
	Columns       []string
	JoinExtracts  []joinFieldExtract
	AsTextCols    []bool
	AsPGArrayCols []bool
	AsJSONBCols   []bool
	DocColIdx     int // >= 0 if SELECT * projects _doc that may need JSON materialization
	DocFormat     collections.DocumentFormat
	Collection    *collections.Collection
}

// CompileSelect lowers a parsed SelectStmt onto a TreeDB/query CompiledPlan
// with NullSemanticsSQL.
type databaseNameCtxKey struct{}

// WithDatabaseName attaches the active connection database name to ctx so
// scalar functions such as current_database() reflect the session database.
func WithDatabaseName(ctx context.Context, name string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if name == "" {
		return ctx
	}
	return context.WithValue(ctx, databaseNameCtxKey{}, name)
}

// DatabaseNameFromContext returns the active database name attached to ctx, or
// "postgres" when none is set.
func DatabaseNameFromContext(ctx context.Context) string {
	if ctx != nil {
		if name, ok := ctx.Value(databaseNameCtxKey{}).(string); ok && name != "" {
			return name
		}
	}
	return "postgres"
}

func CompileSelect(
	col *collections.Collection,
	resolver query.CollectionResolver,
	stmt *SelectStmt,
	params []ParamValue,
	opts query.QueryOptions,
) (*CompiledSelect, error) {
	return compileSelectWithDatabase(col, resolver, stmt, params, opts, "postgres")
}

func compileSelectWithDatabase(
	col *collections.Collection,
	resolver query.CollectionResolver,
	stmt *SelectStmt,
	params []ParamValue,
	opts query.QueryOptions,
	databaseName string,
) (*CompiledSelect, error) {
	return compileSelectWithContext(context.Background(), col, resolver, stmt, params, opts, databaseName)
}

func compileSelectWithContext(
	ctx context.Context,
	col *collections.Collection,
	resolver query.CollectionResolver,
	stmt *SelectStmt,
	params []ParamValue,
	opts query.QueryOptions,
	databaseName string,
) (*CompiledSelect, error) {
	if col == nil {
		return nil, fmt.Errorf("%w: nil collection", ErrSyntax)
	}
	if stmt == nil {
		return nil, fmt.Errorf("%w: nil select statement", ErrSyntax)
	}
	if stmt.HasExtended || len(stmt.With) > 0 || stmt.From.Subquery != nil || stmt.From.Name == "" || (stmt.Join != nil && (stmt.Join.IsRight || stmt.Join.IsFull)) {
		return nil, fmt.Errorf("%w: extended SELECT features (CTEs, subqueries, windows, RIGHT/FULL JOIN, literal SELECT) require execution via database/sql rather than CompileSelect", ErrUnsupportedSQL)
	}

	opts.NullSemantics = query.NullSemanticsSQL
	qParams := make([]query.Value, len(params))
	for i, p := range params {
		if p.IsVec {
			qParams[i] = query.NullValue()
		} else {
			qParams[i] = p.Val
		}
	}
	opts.Params = qParams

	c := &selectCompiler{
		col:           col,
		databaseName:  databaseName,
		sessionLookup: SessionParamLookupFromContext(ctx),
		meta:          col.Meta(),
		stmt:          stmt,
		params:        params,
		primaryTable:  stmt.From.Name,
		primaryAlias:  stmt.From.Alias,
		aggIndex:      make(map[string]string),
		docColIdx:     -1,
	}
	if stmt.Unnest != nil {
		c.unnestAlias = stmt.Unnest.Alias
	}
	if stmt.Join != nil {
		c.joinTable = stmt.Join.Table
		c.joinAlias = stmt.Join.Alias
		if resolver != nil && stmt.Join.Table != "" {
			if jcol, jerr := resolver.OpenCollection(stmt.Join.Table); jerr == nil && jcol != nil {
				c.joinSchema = jcol.Meta().Options.RowSchema
			}
		}
	}
	if stmt.Unnest != nil && stmt.Unnest.Path != "" {
		uPath := stmt.Unnest.Path
		var decodeTarget string
		if c.joinAlias != "" && strings.HasPrefix(uPath, c.joinAlias+".") {
			if t, ok := rowSchemaArrayReadDecodeTarget(c.joinSchema, strings.TrimPrefix(uPath, c.joinAlias+".")); ok {
				decodeTarget = strings.TrimSuffix(t, "[]")
			}
		} else if c.joinTable != "" && strings.HasPrefix(uPath, c.joinTable+".") {
			if t, ok := rowSchemaArrayReadDecodeTarget(c.joinSchema, strings.TrimPrefix(uPath, c.joinTable+".")); ok {
				decodeTarget = strings.TrimSuffix(t, "[]")
			}
		} else if t, ok := rowSchemaArrayReadDecodeTarget(c.meta.Options.RowSchema, c.stripPrimaryPrefix(uPath)); ok {
			decodeTarget = strings.TrimSuffix(t, "[]")
		}
		c.unnestDecodeTarget = decodeTarget
	}

	plan, err := c.buildPlan()
	if err != nil {
		return nil, err
	}
	rewritePlanPrimaryKeyPredicates(&plan, c.meta, qParams)

	cp, err := query.Compile(col, resolver, plan, opts)
	if err != nil {
		return nil, err
	}
	if (plan.TextSearch != nil || plan.HybridSearch != nil) && plan.Filter != nil {
		return nil, fmt.Errorf("%w: scalar WHERE predicates cannot be combined with TopK MATCH/hybrid text search", ErrUnsupportedSQL)
	}
	if plan.VectorSearch != nil && plan.Filter != nil {
		exp := cp.Explain()
		if len(exp.PushedPredicates) == 0 || !filterFullyPushed(plan.Filter, exp.PushedPredicates) {
			return nil, fmt.Errorf("%w: unindexed or residual scalar WHERE predicate cannot be combined with TopK VECTOR_DISTANCE search", ErrUnsupportedSQL)
		}
	}

	docFmt := col.StorageLayoutSummary().DocumentFormat
	if docFmt == collections.DocumentFormatDefault {
		docFmt = collections.DocumentFormatJSON
	}

	return &CompiledSelect{
		Plan:          cp,
		Explain:       stmt.Explain,
		LimitZero:     c.limitZero,
		PostDistinct:  c.postDistinct,
		PostLimit:     c.postLimit,
		PostOffset:    c.postOffset,
		Columns:       c.outColumns,
		JoinExtracts:  c.joinExtracts,
		AsTextCols:    c.asTextCols,
		AsPGArrayCols: c.asPGArrayCols,
		AsJSONBCols:   c.asJSONBCols,
		DocColIdx:     c.docColIdx,
		DocFormat:     docFmt,
		Collection:    col,
	}, nil
}

type selectCompiler struct {
	col                *collections.Collection
	databaseName       string
	sessionLookup      func(string) (string, bool)
	meta               collections.CollectionMeta
	stmt               *SelectStmt
	params             []ParamValue
	primaryTable       string
	primaryAlias       string
	unnestAlias        string
	unnestDecodeTarget string
	joinTable          string
	joinAlias          string
	joinSchema         *collections.RowSchema

	textSearch            *query.TextSearchSpec
	vectorSearch          *query.VectorSearchSpec
	vectorMetric          string
	vectorDistanceExposed bool
	inBareOrderBy         bool

	hasAgg   bool
	aggs     []query.AggSpec
	aggIndex map[string]string // canonical key -> synthetic agg column name

	limitZero            bool
	postDistinct         bool
	postLimit            int
	postOffset           int
	joinNeedsFullObj     bool
	joinFieldsNeeded     []string
	joinFieldsSeen       map[string]struct{}
	joinExtracts         []joinFieldExtract
	asTextCols           []bool
	asPGArrayCols        []bool
	asJSONBCols          []bool
	outColumns           []string
	outColExprs          []*query.Expr
	outColIsVecDist      []bool
	aliasIsVecDist       map[string]bool
	docColIdx            int
	aliasToExpr          map[string]*query.Expr
	ambiguousSelectAlias map[string]bool
}

func (c *selectCompiler) buildPlan() (query.QueryPlan, error) {
	plan := query.QueryPlan{
		CollectionName: c.stmt.From.Name,
		Distinct:       c.stmt.Distinct,
	}

	// LIMIT and OFFSET.
	if c.stmt.Limit != nil {
		n, err := c.evalIntParam(c.stmt.Limit, "LIMIT")
		if err != nil {
			return plan, err
		}
		if n == 0 {
			c.limitZero = true
		}
		plan.Limit = n
	}
	if c.stmt.Offset != nil {
		n, err := c.evalIntParam(c.stmt.Offset, "OFFSET")
		if err != nil {
			return plan, err
		}
		plan.Offset = n
	}

	// UNNEST.
	if c.stmt.Unnest != nil {
		if c.stmt.Join != nil {
			if dot := strings.IndexByte(c.stmt.Unnest.Path, '.'); dot >= 0 {
				first := c.stmt.Unnest.Path[:dot]
				if c.isForeignPrefix(first) {
					return plan, fmt.Errorf("%w: UNNEST on joined table %q is not supported", ErrUnsupportedSQL, first)
				}
			}
		}
		plan.Unnest = &query.UnnestSpec{
			Path:  c.stripPrimaryPrefix(c.stmt.Unnest.Path),
			Alias: c.stmt.Unnest.Alias,
		}
	}

	// JOIN -> Lookup.
	if c.stmt.Join != nil {
		j := c.stmt.Join
		if j.OnExpr != nil {
			return plan, fmt.Errorf("%w: general JOIN ON conditions require execution via database/sql rather than CompileSelect", ErrUnsupportedSQL)
		}
		localField, foreignField, err := c.resolveJoinOn(j.LeftField, j.RightField)
		if err != nil {
			return plan, err
		}
		plan.Lookup = &query.LookupSpec{
			ForeignCollection: j.Table,
			LocalField:        localField,
			ForeignField:      foreignField,
			As:                j.Alias,
			JoinKind:          j.Kind,
		}
	}

	// Detect whether this is an aggregate query.
	c.hasAgg = len(c.stmt.GroupBy) > 0 || c.stmt.Having != nil
	if !c.hasAgg {
		for _, item := range c.stmt.Select {
			if !item.Star && containsAggregate(item.Expr) {
				c.hasAgg = true
				break
			}
		}
	}
	if !c.hasAgg {
		for _, ob := range c.stmt.OrderBy {
			if containsAggregate(ob.Expr) {
				c.hasAgg = true
				break
			}
		}
	}

	// Scan for MATCH / VECTOR_DISTANCE in WHERE, SELECT, ORDER BY.
	if c.stmt.Where != nil {
		if c.stmt.Join != nil && c.exprReferencesForeign(c.stmt.Where) {
			return plan, fmt.Errorf("%w: WHERE predicates referencing joined table %q are not supported", ErrUnsupportedSQL, c.joinAlias)
		}
		if c.stmt.Unnest != nil && c.exprReferencesAlias(c.stmt.Where, c.unnestAlias) {
			return plan, fmt.Errorf("%w: WHERE predicates referencing UNNEST alias %q are not supported", ErrUnsupportedSQL, c.unnestAlias)
		}
		filt, err := c.lowerWhere(c.stmt.Where)
		if err != nil {
			return plan, err
		}
		plan.Filter = filt
	}

	// Compile GROUP BY keys first so SELECT / HAVING / ORDER BY can reference them.
	var groupKeyNames map[string]string
	if c.hasAgg {
		groupKeyNames = make(map[string]string, len(c.stmt.GroupBy))
		selectAliases := make(map[string]Expr, len(c.stmt.Select))
		selectAliasAgg := make(map[string]bool)
		ambiguousAlias := make(map[string]bool)
		for _, item := range c.stmt.Select {
			if item.Star || item.Alias == "" {
				continue
			}
			if _, exists := selectAliases[item.Alias]; exists {
				ambiguousAlias[item.Alias] = true
				continue
			}
			selectAliases[item.Alias] = item.Expr
			if containsAggregate(item.Expr) {
				selectAliasAgg[item.Alias] = true
			}
		}
		referencedInputCols := make(map[string]bool)
		for _, item := range c.stmt.Select {
			if !item.Star && item.Expr != nil {
				c.collectReferencedInputCols(item.Expr, referencedInputCols)
			}
		}
		if c.stmt.Where != nil {
			c.collectReferencedInputCols(c.stmt.Where, referencedInputCols)
		}
		gb := &query.GroupBySpec{}
		for i, ge := range c.stmt.GroupBy {
			origExpr := ge
			if lit, ok := ge.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
				if lit.Val.I64 < 1 || lit.Val.I64 > int64(len(c.stmt.Select)) {
					return plan, fmt.Errorf("%w: GROUP BY position %d is not in select list (1..%d)", ErrSyntax, lit.Val.I64, len(c.stmt.Select))
				}
				selItem := c.stmt.Select[int(lit.Val.I64)-1]
				if selItem.Star || containsAggregate(selItem.Expr) {
					return plan, fmt.Errorf("%w: GROUP BY position %d cannot reference * or an aggregate expression", ErrUnsupportedSQL, lit.Val.I64)
				}
				ge = selItem.Expr
			} else if id, ok := ge.(*IdentExpr); ok && len(id.Parts) == 1 {
				if aliasExpr, found := selectAliases[id.Parts[0]]; found && !ambiguousAlias[id.Parts[0]] && !referencedInputCols[id.Parts[0]] {
					if selectAliasAgg[id.Parts[0]] {
						return plan, fmt.Errorf("%w: GROUP BY alias %q cannot reference an aggregate expression", ErrUnsupportedSQL, id.Parts[0])
					}
					ge = aliasExpr
				}
			}
			qe, err := c.lowerExpr(ge, false)
			if err != nil {
				return plan, err
			}
			keyName := fmt.Sprintf("__grp_%d", i)
			gb.Keys = append(gb.Keys, query.NamedExpr{
				Name: keyName,
				Expr: qe,
			})
			groupKeyNames[c.canonicalKey(ge)] = keyName
			if _, isIdent := origExpr.(*IdentExpr); isIdent && origExpr != ge {
				groupKeyNames[c.canonicalKey(origExpr)] = keyName
			}
		}
		plan.GroupBy = gb
	}

	// Compile SELECT list into PostProject.
	c.aliasToExpr = make(map[string]*query.Expr, len(c.stmt.Select))
	var postProject []query.NamedExpr
	joinObjColIdx := -1

	ensureJoinObjCol := func() int {
		if joinObjColIdx >= 0 {
			return joinObjColIdx
		}
		joinObjColIdx = len(postProject)
		postProject = append(postProject, query.NamedExpr{
			Name: "__join_obj_" + c.joinAlias,
			Expr: query.Field(c.joinAlias),
		})
		return joinObjColIdx
	}

	for i, item := range c.stmt.Select {
		if item.Star {
			if isExplicitZeroColumnTable(c.meta) {
				continue
			}
			if c.meta.Options.RowSchema != nil && len(c.meta.Options.RowSchema.Columns) > 0 {
				for _, col := range c.meta.Options.RowSchema.Columns {
					colName := col.Name
					ident := &IdentExpr{Parts: []string{colName}}
					qe, err := c.lowerExprWithGroup(ident, c.hasAgg, groupKeyNames)
					if err != nil {
						return plan, err
					}
					outIdx := len(c.outColumns)
					srcIdx := len(postProject)
					postProject = append(postProject, query.NamedExpr{
						Name: colName,
						Expr: qe,
					})
					c.outColumns = append(c.outColumns, colName)
					if rowSchemaHasArrayCol(c.meta.Options.RowSchema, colName) {
						markAsPGArrayCol(&c.asPGArrayCols, outIdx)
					}
					c.outColExprs = append(c.outColExprs, qe)
					c.outColIsVecDist = append(c.outColIsVecDist, false)
					if outIdx != srcIdx {
						c.joinExtracts = append(c.joinExtracts, joinFieldExtract{
							OutColIdx:    outIdx,
							SourceColIdx: srcIdx,
							Field:        "",
						})
					}
				}
				continue
			}
			if cs := c.meta.Options.ColumnStore; cs != nil && cs.Enabled && len(cs.Columns) > 0 &&
				(c.meta.Options.Engine == collections.EngineColumn || cs.OmitPrimaryKeyIndex) {
				type starCol struct {
					label string
					path  string
				}
				pathByName := make(map[string]string, len(cs.Columns))
				for _, col := range cs.Columns {
					p := col.Path
					if p == "" {
						p = col.Name
					}
					if col.Name != "" {
						pathByName[col.Name] = p
					}
					if col.Path != "" {
						if _, exists := pathByName[col.Path]; !exists {
							pathByName[col.Path] = col.Path
						}
					}
				}
				var expanded []starCol
				if c.meta.Options.DeclaredColumns != nil && len(*c.meta.Options.DeclaredColumns) > 0 {
					expanded = make([]starCol, 0, len(*c.meta.Options.DeclaredColumns))
					for _, colName := range *c.meta.Options.DeclaredColumns {
						p := pathByName[colName]
						if p == "" {
							p = colName
						}
						expanded = append(expanded, starCol{label: colName, path: p})
					}
				} else {
					expanded = make([]starCol, 0, len(cs.Columns))
					for _, col := range cs.Columns {
						colName := col.Name
						if colName == "" {
							colName = col.Path
						}
						p := col.Path
						if p == "" {
							p = colName
						}
						expanded = append(expanded, starCol{label: colName, path: p})
					}
				}
				for _, sc := range expanded {
					ident := &IdentExpr{Parts: []string{sc.path}}
					qe, err := c.lowerExprWithGroup(ident, c.hasAgg, groupKeyNames)
					if err != nil {
						return plan, err
					}
					outIdx := len(c.outColumns)
					srcIdx := len(postProject)
					postProject = append(postProject, query.NamedExpr{
						Name: sc.label,
						Expr: qe,
					})
					c.outColumns = append(c.outColumns, sc.label)
					c.outColExprs = append(c.outColExprs, qe)
					c.outColIsVecDist = append(c.outColIsVecDist, false)
					if outIdx != srcIdx {
						c.joinExtracts = append(c.joinExtracts, joinFieldExtract{
							OutColIdx:    outIdx,
							SourceColIdx: srcIdx,
							Field:        "",
						})
					}
				}
				continue
			}
			outIDIdx := len(c.outColumns)
			srcIDIdx := len(postProject)
			postProject = append(postProject,
				query.NamedExpr{Name: "_id", Expr: query.Field("_id")},
				query.NamedExpr{Name: "_doc", Expr: query.Field("_doc")},
			)
			c.docColIdx = outIDIdx + 1
			c.outColumns = append(c.outColumns, "_id", "_doc")
			c.outColExprs = append(c.outColExprs, query.Field("_id"), query.Field("_doc"))
			c.outColIsVecDist = append(c.outColIsVecDist, false, false)
			if outIDIdx != srcIDIdx {
				c.joinExtracts = append(c.joinExtracts,
					joinFieldExtract{OutColIdx: outIDIdx, SourceColIdx: srcIDIdx},
					joinFieldExtract{OutColIdx: outIDIdx + 1, SourceColIdx: srcIDIdx + 1},
				)
			}
			continue
		}

		colName := item.Alias
		if colName == "" {
			colName = defaultExprName(item.Expr, fmt.Sprintf("col%d", i))
		}

		// Check if this SELECT item is a direct reference to a joined foreign field (e.g. u.name).
		// When DISTINCT is set, project individual expressions directly so deduplication
		// compares only visible SQL columns rather than the hidden joined object.
		if c.joinAlias != "" && !c.hasAgg && !c.stmt.Distinct {
			if fField, ok := c.matchJoinField(item.Expr); ok {
				if _, needsDecode := rowSchemaArrayReadDecodeTarget(c.joinSchema, fField); !needsDecode {
					c.recordJoinField(fField)
					srcIdx := ensureJoinObjCol()
					outIdx := len(c.outColumns)
					c.outColumns = append(c.outColumns, colName)
					if rowSchemaHasArrayCol(c.joinSchema, fField) {
						markAsPGArrayCol(&c.asPGArrayCols, outIdx)
					} else if rowSchemaHasJSONBCol(c.joinSchema, fField) {
						markAsPGArrayCol(&c.asJSONBCols, outIdx)
					}
					jExpr := query.Field(c.joinAlias + "." + fField)
					c.outColExprs = append(c.outColExprs, jExpr)
					c.outColIsVecDist = append(c.outColIsVecDist, false)
					c.joinExtracts = append(c.joinExtracts, joinFieldExtract{
						OutColIdx:    outIdx,
						SourceColIdx: srcIdx,
						Field:        fField,
					})
					if item.Alias != "" {
						c.registerSelectAlias(item.Alias, jExpr, false)
					}
					continue
				}
			}
		}

		isPGArrayOut := exprProducesPGArray(item.Expr, func(id *IdentExpr) bool {
			if fField, ok := c.matchJoinField(id); ok {
				return rowSchemaHasArrayCol(c.joinSchema, fField)
			}
			return rowSchemaHasArrayCol(c.meta.Options.RowSchema, c.stripPrimaryPrefix(id.Path()))
		})
		qe, err := c.lowerExprWithGroup(item.Expr, c.hasAgg, groupKeyNames)
		if err != nil {
			return plan, err
		}
		outIdx := len(c.outColumns)
		srcIdx := len(postProject)
		postProject = append(postProject, query.NamedExpr{
			Name: colName,
			Expr: qe,
		})
		c.outColumns = append(c.outColumns, colName)
		if isPGArrayOut || (qe != nil && qe.Kind == query.ExprFieldRef && rowSchemaHasArrayCol(c.meta.Options.RowSchema, qe.Path)) {
			markAsPGArrayCol(&c.asPGArrayCols, outIdx)
		} else if classifySQLJSONBExpr(item.Expr, c.lookupColumnType) == sqlJSONBYes {
			markAsPGArrayCol(&c.asJSONBCols, outIdx)
		}
		orderExpr := qe
		isVecDist := exprContainsVectorDistance(item.Expr)
		c.outColExprs = append(c.outColExprs, orderExpr)
		c.outColIsVecDist = append(c.outColIsVecDist, isVecDist)
		if outIdx != srcIdx {
			// Record pass-through mapping when join extracts shifted indices.
			c.joinExtracts = append(c.joinExtracts, joinFieldExtract{
				OutColIdx:    outIdx,
				SourceColIdx: srcIdx,
				Field:        "",
			})
		}
		if item.Alias != "" {
			c.registerSelectAlias(item.Alias, orderExpr, isVecDist)
		}
	}

	// If any joinExtracts were added, ensure all non-join columns also have an
	// entry in joinExtracts? Actually, cleaner: if len(c.joinExtracts) > 0,
	// we rebuild a dense mapping of length len(c.outColumns) in rows.go.
	// Let's track dense projection entries directly when joinExtracts is non-empty!
	if len(c.joinExtracts) > 0 {
		dense := make([]joinFieldExtract, len(c.outColumns))
		assigned := make([]bool, len(c.outColumns))
		for _, je := range c.joinExtracts {
			dense[je.OutColIdx] = je
			assigned[je.OutColIdx] = true
		}
		for i := range dense {
			if !assigned[i] {
				dense[i] = joinFieldExtract{OutColIdx: i, SourceColIdx: i}
			}
		}
		c.joinExtracts = dense
	}

	if plan.Lookup != nil {
		for _, item := range c.stmt.Select {
			if !item.Star {
				c.collectForeignFields(item.Expr)
			}
		}
		for _, ge := range c.stmt.GroupBy {
			c.collectForeignFields(ge)
		}
		c.collectForeignFields(c.stmt.Having)
		for _, ob := range c.stmt.OrderBy {
			c.collectForeignFields(ob.Expr)
		}
		if !c.joinNeedsFullObj && len(c.joinFieldsNeeded) > 0 {
			plan.Lookup.ForeignFields = c.joinFieldsNeeded
		}
	}

	// HAVING.
	if c.stmt.Having != nil {
		he, err := c.lowerExprWithGroup(c.stmt.Having, true, groupKeyNames)
		if err != nil {
			return plan, err
		}
		plan.Having = he
	}

	// ORDER BY.
	for _, ob := range c.stmt.OrderBy {
		var qe *query.Expr
		refsVecDist := false
		if lit, ok := ob.Expr.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
			if lit.Val.I64 < 1 || lit.Val.I64 > int64(len(c.outColExprs)) {
				return plan, fmt.Errorf("%w: ORDER BY position %d is not in select list (1..%d)", ErrSyntax, lit.Val.I64, len(c.outColExprs))
			}
			pos := int(lit.Val.I64)
			qe = c.outColExprs[pos-1]
			refsVecDist = c.outColIsVecDist[pos-1]
		}
		if qe == nil {
			if id, ok := ob.Expr.(*IdentExpr); ok && len(id.Parts) == 1 {
				if c.ambiguousSelectAlias[id.Parts[0]] {
					return plan, fmt.Errorf("%w: ORDER BY alias %q is ambiguous", ErrSyntax, id.Parts[0])
				}
				if aliased, found := c.aliasToExpr[id.Parts[0]]; found {
					qe = aliased
					refsVecDist = c.aliasIsVecDist[id.Parts[0]]
				}
			}
		}
		if qe == nil {
			var err error
			refsVecDist = exprContainsVectorDistance(ob.Expr)
			if fn, isFn := ob.Expr.(*FuncExpr); isFn && fn.Name == "VECTOR_DISTANCE" {
				c.inBareOrderBy = true
			}
			qe, err = c.lowerExprWithGroup(ob.Expr, c.hasAgg, groupKeyNames)
			c.inBareOrderBy = false
			if err != nil {
				return plan, err
			}
		}
		if ob.Desc && refsVecDist {
			return plan, fmt.Errorf("%w: ORDER BY VECTOR_DISTANCE(...) DESC is not supported (vector search selects nearest neighbors in ascending distance order)", ErrUnsupportedSQL)
		}
		nullsLast := ob.NullsLast
		if !ob.HasNullsOrder {
			// Standard SQL default: ASC puts NULLS LAST, DESC puts NULLS FIRST.
			nullsLast = !ob.Desc
		}
		spec := query.OrderBySpec{
			Expr:      qe,
			Desc:      ob.Desc,
			NullsLast: nullsLast,
		}
		// If simple field ref, also populate Field for planner fast-path recognition
		// (e.g. Late-Materialized Top-N).
		if qe != nil && qe.Kind == query.ExprFieldRef {
			spec.Field = qe.Path
		}
		plan.OrderBy = append(plan.OrderBy, spec)
	}

	// Finalize GroupBy aggregates.
	if plan.GroupBy != nil {
		plan.GroupBy.Aggs = c.aggs
	}
	plan.PostProject = postProject
	if plan.Distinct && len(c.asTextCols) > 0 {
		c.postDistinct = true
		c.postLimit = plan.Limit
		c.postOffset = plan.Offset
		plan.Distinct = false
		plan.Limit = 0
		plan.Offset = 0
	}

	// Reject aggregates, DISTINCT, and incompatible ORDER BY combined with TopK-ranked
	// search so results are never silently truncated before deduplication or re-sorting.
	if c.textSearch != nil || c.vectorSearch != nil {
		if c.hasAgg {
			return plan, fmt.Errorf("%w: aggregates/GROUP BY cannot be combined with ranked search (MATCH/VECTOR_DISTANCE)", ErrUnsupportedSQL)
		}
		if c.stmt.Distinct {
			return plan, fmt.Errorf("%w: SELECT DISTINCT cannot be combined with TopK ranked search (MATCH/VECTOR_DISTANCE)", ErrUnsupportedSQL)
		}
		if plan.Lookup != nil || plan.Unnest != nil {
			return plan, fmt.Errorf("%w: JOIN/UNNEST cannot be combined with TopK ranked search (MATCH/VECTOR_DISTANCE)", ErrUnsupportedSQL)
		}
		if len(plan.OrderBy) > 1 {
			return plan, fmt.Errorf("%w: multi-column ORDER BY is not supported with TopK ranked search (MATCH/VECTOR_DISTANCE)", ErrUnsupportedSQL)
		}
		if len(plan.OrderBy) == 1 {
			ob := plan.OrderBy[0]
			compatible := false
			if c.textSearch != nil && c.vectorSearch != nil {
				// Hybrid RRF: allow score DESC or VECTOR_DISTANCE ASC.
				compatible = (ob.Desc && exprIsScoreRef(ob.Expr)) || (!ob.Desc && exprIsVectorDistanceOrder(ob.Expr))
			} else if c.vectorSearch != nil {
				// Vector ANN: allow VECTOR_DISTANCE ASC only.
				compatible = !ob.Desc && exprIsVectorDistanceOrder(ob.Expr)
			} else {
				// Text BM25F: allow BM25_SCORE() DESC only.
				compatible = ob.Desc && exprIsScoreRef(ob.Expr)
			}
			if !compatible {
				return plan, fmt.Errorf("%w: ORDER BY conflicts with TopK ranked search ordering", ErrUnsupportedSQL)
			}
		}
	}

	// Attach TextSearch / VectorSearch / HybridSearch.
	if c.textSearch != nil || c.vectorSearch != nil {
		lim := plan.Limit
		if lim <= 0 {
			lim = 10
		}
		topK := plan.Offset + lim
		if c.textSearch != nil && c.vectorSearch != nil {
			if c.vectorDistanceExposed {
				return plan, fmt.Errorf("%w: projecting or filtering by VECTOR_DISTANCE() in a hybrid MATCH + VECTOR_DISTANCE query is not supported (use ORDER BY VECTOR_DISTANCE(...) for hybrid RRF ranking)", ErrUnsupportedSQL)
			}
			c.textSearch.TopK = topK
			c.vectorSearch.TopK = topK
			plan.HybridSearch = &query.HybridSearchSpec{
				Text:   c.textSearch,
				Vector: c.vectorSearch,
				TopK:   topK,
			}
		} else if c.vectorSearch != nil {
			c.vectorSearch.TopK = topK
			plan.VectorSearch = c.vectorSearch
		} else {
			c.textSearch.TopK = topK
			plan.TextSearch = c.textSearch
		}
	}

	return plan, nil
}

func (c *selectCompiler) stripPrimaryPrefix(path string) string {
	if c.primaryAlias != "" {
		if strings.HasPrefix(path, c.primaryAlias+".") {
			return path[len(c.primaryAlias)+1:]
		}
	}
	if c.joinAlias != "" && strings.HasPrefix(path, c.joinAlias+".") {
		return path
	}
	if c.unnestAlias != "" && strings.HasPrefix(path, c.unnestAlias+".") {
		return path
	}
	if c.primaryTable != "" {
		if strings.HasPrefix(path, c.primaryTable+".") {
			return path[len(c.primaryTable)+1:]
		}
		if !strings.Contains(c.primaryTable, ".") && len(path) > 7 && strings.EqualFold(path[:7], "public.") {
			rest := path[7:]
			if strings.HasPrefix(rest, c.primaryTable+".") {
				return rest[len(c.primaryTable)+1:]
			}
		}
	}
	if c.joinTable != "" && c.joinAlias != "" {
		if c.joinTable != c.joinAlias && c.isForeignPrefix(c.joinTable) {
			if path == c.joinTable {
				return c.joinAlias
			}
			if strings.HasPrefix(path, c.joinTable+".") {
				return c.joinAlias + path[len(c.joinTable):]
			}
		}
		if !strings.Contains(c.joinTable, ".") && len(path) > 7 && strings.EqualFold(path[:7], "public.") {
			rest := path[7:]
			if strings.HasPrefix(rest, c.joinTable+".") {
				return c.joinAlias + rest[len(c.joinTable):]
			}
		}
	}
	return path
}

func (c *selectCompiler) matchJoinField(e Expr) (string, bool) {
	id, ok := e.(*IdentExpr)
	if !ok || len(id.Parts) < 2 {
		return "", false
	}
	if c.isForeignPrefix(id.Parts[0]) {
		return strings.Join(id.Parts[1:], "."), true
	}
	return "", false
}

func (c *selectCompiler) recordJoinField(field string) {
	if field == "" {
		return
	}
	if field == "_id" {
		// Foreign "_id" may live only in primary record metadata (JSON/template-v1),
		// so decode full foreign objects where decodeDocumentAsObject injects "_id".
		c.joinNeedsFullObj = true
		return
	}
	if c.joinFieldsSeen == nil {
		c.joinFieldsSeen = make(map[string]struct{})
	}
	if _, ok := c.joinFieldsSeen[field]; !ok {
		c.joinFieldsSeen[field] = struct{}{}
		c.joinFieldsNeeded = append(c.joinFieldsNeeded, field)
	}
}

func (c *selectCompiler) resolveJoinOn(left, right string) (localField, foreignField string, err error) {
	isForeign := func(path string) (string, bool) {
		if c.joinAlias != "" && strings.HasPrefix(path, c.joinAlias+".") {
			return path[len(c.joinAlias)+1:], true
		}
		// Check explicit local alias before falling back to physical join table name (self-join support).
		if c.primaryAlias != "" && strings.HasPrefix(path, c.primaryAlias+".") {
			return "", false
		}
		if c.joinTable != "" {
			if strings.HasPrefix(path, c.joinTable+".") {
				return path[len(c.joinTable)+1:], true
			}
			if !strings.Contains(c.joinTable, ".") && len(path) > 7 && strings.EqualFold(path[:7], "public.") {
				rest := path[7:]
				if strings.HasPrefix(rest, c.joinTable+".") {
					return rest[len(c.joinTable)+1:], true
				}
			}
		}
		return "", false
	}
	leftFF, leftIsForeign := isForeign(left)
	rightFF, rightIsForeign := isForeign(right)
	if leftIsForeign && rightIsForeign {
		return "", "", fmt.Errorf("%w: JOIN ON must reference one local and one foreign operand (got %s = %s)", ErrUnsupportedSQL, left, right)
	}
	if rightIsForeign {
		return c.stripPrimaryPrefix(left), rightFF, nil
	}
	if leftIsForeign {
		return c.stripPrimaryPrefix(right), leftFF, nil
	}
	return "", "", fmt.Errorf("%w: JOIN ON must reference joined table %q (got %s = %s)", ErrSyntax, c.joinAlias, left, right)
}

func (c *selectCompiler) lowerWhere(e Expr) (*query.Expr, error) {
	if e == nil {
		return nil, nil
	}
	// Check for MATCH(field_or_index, query) predicate.
	if fn, ok := e.(*FuncExpr); ok && fn.Name == "MATCH" {
		if err := c.registerTextSearch(fn); err != nil {
			return nil, err
		}
		return nil, nil
	}
	// Flatten AND conjunctions containing MATCH(...).
	if bin, ok := e.(*BinaryExpr); ok && bin.Op == query.OpAnd {
		l, err := c.lowerWhere(bin.Left)
		if err != nil {
			return nil, err
		}
		r, err := c.lowerWhere(bin.Right)
		if err != nil {
			return nil, err
		}
		if l == nil {
			return r, nil
		}
		if r == nil {
			return l, nil
		}
		return query.And(l, r), nil
	}
	return c.lowerExpr(e, false)
}

func (c *selectCompiler) registerTextSearch(fn *FuncExpr) error {
	if len(fn.Args) != 2 {
		return fmt.Errorf("%w: MATCH requires 2 arguments: MATCH(field_or_index, query)", ErrSyntax)
	}
	target, err := c.extractIdentOrString(fn.Args[0])
	if err != nil {
		return fmt.Errorf("%w: MATCH first argument must be an index or field name: %v", ErrSyntax, err)
	}
	qVal, err := c.evalStaticValue(fn.Args[1])
	if err != nil {
		return fmt.Errorf("%w: MATCH query must be a string literal or parameter: %v", ErrSyntax, err)
	}
	if qVal.Kind != query.KindString {
		return fmt.Errorf("%w: MATCH query must be a string", ErrSyntax)
	}
	idxName, err := c.resolveTextIndex(target)
	if err != nil {
		return err
	}
	if c.textSearch != nil {
		return fmt.Errorf("%w: multiple MATCH predicates are not supported in a single query", ErrUnsupportedSQL)
	}
	c.textSearch = &query.TextSearchSpec{
		IndexName: idxName,
		Query:     qVal.AsString(),
	}
	return nil
}

func float32SlicesEqual(a, b []float32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (c *selectCompiler) registerVectorSearch(fn *FuncExpr) (*query.Expr, error) {
	if len(fn.Args) < 2 || len(fn.Args) > 3 {
		return nil, fmt.Errorf("%w: VECTOR_DISTANCE requires 2 or 3 arguments", ErrSyntax)
	}
	target, err := c.extractIdentOrString(fn.Args[0])
	if err != nil {
		return nil, fmt.Errorf("%w: VECTOR_DISTANCE first argument must be an index or field name: %v", ErrSyntax, err)
	}
	vec, err := c.evalVectorArg(fn.Args[1])
	if err != nil {
		return nil, err
	}
	idxDef, err := c.resolveVectorIndex(target)
	if err != nil {
		return nil, err
	}
	reqMetric := idxDef.Metric
	if len(fn.Args) == 3 {
		mv, err := c.evalStaticValue(fn.Args[2])
		if err != nil || mv.Kind != query.KindString {
			return nil, fmt.Errorf("%w: VECTOR_DISTANCE metric must be a string ('cosine', 'l2', 'dot', or 'inner_product')", ErrSyntax)
		}
		metricStr := strings.ToLower(strings.TrimSpace(mv.AsString()))
		switch metricStr {
		case "cosine":
			reqMetric = collections.VectorMetricCosine
		case "l2", "euclidean":
			reqMetric = collections.VectorMetricL2
		case "ip", "inner_product", "dot":
			reqMetric = collections.VectorMetricInnerProduct
		default:
			return nil, fmt.Errorf("%w: unsupported VECTOR_DISTANCE metric %q", ErrUnsupportedSQL, metricStr)
		}
		if reqMetric != idxDef.Metric {
			return nil, fmt.Errorf("%w: VECTOR_DISTANCE metric %q does not match vector index %q metric %q", ErrUnsupportedSQL, metricStr, idxDef.Name, idxDef.Metric.String())
		}
	}
	metric := reqMetric.String()
	if !c.inBareOrderBy {
		c.vectorDistanceExposed = true
	}
	if c.vectorSearch != nil {
		if c.vectorSearch.IndexName != idxDef.Name || c.vectorMetric != metric || !float32SlicesEqual(c.vectorSearch.Query, vec) {
			return nil, fmt.Errorf("%w: conflicting VECTOR_DISTANCE calls are not supported in a single query", ErrUnsupportedSQL)
		}
	} else {
		var efSearch int
		var queryMode collections.VectorIndexQueryMode
		var quantIdxName string
		var rerankCand int
		if c.sessionLookup != nil {
			if raw, ok := c.sessionLookup("hnsw.ef_search"); ok {
				if v, parseErr := strconv.Atoi(strings.TrimSpace(raw)); parseErr == nil && v > 0 {
					efSearch = v
				}
			}
			if raw, ok := c.sessionLookup("hnsw.query_mode"); ok {
				switch strings.ToLower(strings.TrimSpace(raw)) {
				case "exact":
					queryMode = collections.VectorIndexQueryModeExact
				case "quantized_only":
					queryMode = collections.VectorIndexQueryModeQuantizedOnly
				case "quantized_rerank":
					queryMode = collections.VectorIndexQueryModeQuantizedRerank
				}
			}
			if raw, ok := c.sessionLookup("hnsw.quantized_index"); ok {
				quantIdxName = strings.TrimSpace(raw)
			}
			if raw, ok := c.sessionLookup("hnsw.rerank_candidates"); ok {
				if v, parseErr := strconv.Atoi(strings.TrimSpace(raw)); parseErr == nil && v > 0 {
					rerankCand = v
				}
			}
		}
		if queryMode != collections.VectorIndexQueryModeQuantizedRerank {
			rerankCand = 0
		}
		if queryMode != collections.VectorIndexQueryModeQuantizedOnly && queryMode != collections.VectorIndexQueryModeQuantizedRerank {
			quantIdxName = ""
		} else if quantIdxName == "" && len(idxDef.QuantizedIndexes) > 0 {
			quantIdxName = idxDef.QuantizedIndexes[0].Name
		}
		c.vectorSearch = &query.VectorSearchSpec{
			IndexName:                 idxDef.Name,
			Query:                     vec,
			EfSearch:                  efSearch,
			QueryMode:                 queryMode,
			QuantizedIndexName:        quantIdxName,
			QuantizedRerankCandidates: rerankCand,
		}
		c.vectorMetric = metric
	}
	// TreeDB vector search scores are higher-is-closer for all metrics:
	// - cosine: _score = cosine_similarity -> distance = 1.0 - _score
	// - l2:     _score = -l2_squared       -> distance = -_score
	// - ip:     _score = inner_product     -> distance = -_score
	if reqMetric == collections.VectorMetricL2 || reqMetric == collections.VectorMetricInnerProduct {
		return query.Neg(query.Field("_score")), nil
	}
	return query.Bin(query.OpSub, query.Lit(query.Float64Value(1.0)), query.Field("_score")), nil
}

func (c *selectCompiler) resolveTextIndex(target string) (string, error) {
	target = c.stripPrimaryPrefix(target)
	for _, idx := range c.meta.TextIndexes {
		if idx.Name == target {
			return idx.Name, nil
		}
	}
	for _, idx := range c.meta.TextIndexes {
		for _, f := range idx.Fields {
			if f.Field == target {
				return idx.Name, nil
			}
		}
	}
	if len(c.meta.TextIndexes) == 1 && target == "" {
		return c.meta.TextIndexes[0].Name, nil
	}
	return "", fmt.Errorf("%w: no text index matching %q on collection %q", ErrUnsupportedSQL, target, c.meta.Name)
}

func (c *selectCompiler) resolveVectorIndex(target string) (collections.VectorIndexDefinition, error) {
	target = c.stripPrimaryPrefix(target)
	for _, idx := range c.meta.VectorIndexes {
		if idx.Name == target {
			return idx, nil
		}
	}
	for _, idx := range c.meta.VectorIndexes {
		if idx.Field == target {
			return idx, nil
		}
	}
	if len(c.meta.VectorIndexes) == 1 && target == "" {
		return c.meta.VectorIndexes[0], nil
	}
	return collections.VectorIndexDefinition{}, fmt.Errorf("%w: no vector index matching %q on collection %q", ErrUnsupportedSQL, target, c.meta.Name)
}

func (c *selectCompiler) lowerExpr(e Expr, inPostGroup bool) (*query.Expr, error) {
	return c.lowerExprWithGroup(e, inPostGroup, nil)
}

func (c *selectCompiler) lowerExprWithGroup(e Expr, inPostGroup bool, groupKeyNames map[string]string) (*query.Expr, error) {
	if e == nil {
		return nil, nil
	}

	// If inPostGroup, check if the expression matches a GROUP BY key.
	if inPostGroup && groupKeyNames != nil {
		if keyName, ok := groupKeyNames[c.canonicalKey(e)]; ok {
			return query.Field(keyName), nil
		}
	}

	switch n := e.(type) {
	case *LiteralExpr:
		return query.Lit(n.Val), nil

	case *ParamExpr:
		if n.Index < 0 || n.Index >= len(c.params) {
			return nil, fmt.Errorf("%w: parameter index %d out of range (have %d)", ErrSyntax, n.Index+1, len(c.params))
		}
		return query.Param(n.Index), nil

	case *IdentExpr:
		if inPostGroup && len(n.Parts) == 1 && c.aliasToExpr != nil && !c.ambiguousSelectAlias[n.Parts[0]] {
			if aliased, found := c.aliasToExpr[n.Parts[0]]; found {
				return aliased, nil
			}
		}
		if inPostGroup && len(n.Parts) > 1 {
			if groupKeyNames != nil {
				for k := len(n.Parts) - 1; k >= 1; k-- {
					prefix := &IdentExpr{Parts: n.Parts[:k]}
					if keyName, found := groupKeyNames[c.canonicalKey(prefix)]; found {
						return query.Field(keyName + "." + strings.Join(n.Parts[k:], ".")), nil
					}
				}
			}
			if c.aliasToExpr != nil && !c.ambiguousSelectAlias[n.Parts[0]] {
				if aliased, found := c.aliasToExpr[n.Parts[0]]; found {
					if aliased.Kind == query.ExprFieldRef {
						return query.Field(aliased.Path + "." + strings.Join(n.Parts[1:], ".")), nil
					}
					return query.Call("JSON_EXTRACT", aliased, query.Lit(query.StringValue("$."+strings.Join(n.Parts[1:], ".")))), nil
				}
			}
		}
		if fField, ok := c.matchJoinField(n); ok {
			if castTarget, needsDecode := rowSchemaArrayReadDecodeTarget(c.joinSchema, fField); needsDecode {
				return query.Call("CAST", query.Field(c.joinAlias+"."+fField), query.Lit(query.StringValue(castTarget))), nil
			}
		}
		path := c.stripPrimaryPrefix(n.Path())
		if c.unnestAlias != "" && c.unnestDecodeTarget != "" && path == c.unnestAlias {
			return query.Call("CAST", query.Field(path), query.Lit(query.StringValue(c.unnestDecodeTarget))), nil
		}
		if castTarget, needsDecode := rowSchemaArrayReadDecodeTarget(c.meta.Options.RowSchema, path); needsDecode {
			return query.Call("CAST", query.Field(path), query.Lit(query.StringValue(castTarget))), nil
		}
		return query.Field(path), nil

	case *JSONPathExpr:
		for _, seg := range n.Path {
			if seg == "" || strings.Contains(seg, ".") {
				return nil, fmt.Errorf("%w: JSON path key %q containing '.' or empty segment is not supported", ErrUnsupportedSQL, seg)
			}
		}
		// Lower doc->'user'->>'country' or field->'a'->>'b' directly onto dotted Field path
		// when target is _doc, doc, table alias, or an identifier path.
		var out *query.Expr
		if id, ok := n.Target.(*IdentExpr); ok {
			if inPostGroup && groupKeyNames != nil {
				for k := len(id.Parts); k >= 1; k-- {
					prefix := &IdentExpr{Parts: id.Parts[:k]}
					if keyName, found := groupKeyNames[c.canonicalKey(prefix)]; found {
						base := strings.Join(append([]string{keyName}, id.Parts[k:]...), ".")
						full := append([]string{base}, n.Path...)
						out = query.Call("COALESCE", query.Field(strings.Join(full, ".")), query.Call("JSON_EXTRACT", query.Field(base), query.Lit(query.StringValue("$."+strings.Join(n.Path, ".")))))
						break
					}
				}
			}
			if out == nil && inPostGroup && len(id.Parts) >= 1 && c.aliasToExpr != nil && !c.ambiguousSelectAlias[id.Parts[0]] {
				if aliased, found := c.aliasToExpr[id.Parts[0]]; found {
					suffix := append(append([]string(nil), id.Parts[1:]...), n.Path...)
					if aliased.Kind == query.ExprFieldRef {
						full := append([]string{aliased.Path}, suffix...)
						out = query.Call("COALESCE", query.Field(strings.Join(full, ".")), query.Call("JSON_EXTRACT", query.Field(aliased.Path), query.Lit(query.StringValue("$."+strings.Join(suffix, ".")))))
					} else {
						out = query.Call("JSON_EXTRACT", aliased, query.Lit(query.StringValue("$."+strings.Join(suffix, "."))))
					}
				}
			}
			if out == nil {
				base := id.Path()
				if !c.isForeignPrefix(base) && !(c.unnestAlias != "" && base == c.unnestAlias) && (base == "_doc" || (base == "doc" && !c.hasRowSchemaColumn("doc")) || base == c.primaryAlias || base == c.primaryTable) {
					out = query.Field(strings.Join(n.Path, "."))
				} else {
					base = c.stripPrimaryPrefix(base)
					full := append([]string{base}, n.Path...)
					out = query.Call("COALESCE", query.Field(strings.Join(full, ".")), query.Call("JSON_EXTRACT", query.Field(base), query.Lit(query.StringValue("$."+strings.Join(n.Path, ".")))))
				}
			}
		} else {
			targetExpr, err := c.lowerExprWithGroup(n.Target, inPostGroup, groupKeyNames)
			if err != nil {
				return nil, err
			}
			out = query.Call("JSON_EXTRACT", targetExpr, query.Lit(query.StringValue("$."+strings.Join(n.Path, "."))))
		}
		if n.AsText {
			return query.Call("JSON_TEXT", out), nil
		}
		return out, nil

	case *BinaryExpr:
		l, err := c.lowerExprWithGroup(n.Left, inPostGroup, groupKeyNames)
		if err != nil {
			return nil, err
		}
		if quant, arrArg, ok := isQuantifiedArrayFunc(n.Right); ok {
			arrExpr, err := c.lowerExprWithGroup(arrArg, inPostGroup, groupKeyNames)
			if err != nil {
				return nil, err
			}
			return lowerQuantifiedArrayCompare(n.Op, quant, l, arrExpr)
		}
		r, err := c.lowerExprWithGroup(n.Right, inPostGroup, groupKeyNames)
		if err != nil {
			return nil, err
		}
		return lowerSQLBinaryExprChecked(n.Op, n.Left, n.Right, l, r, c.lookupColumnType)

	case *UnaryExpr:
		ch, err := c.lowerExprWithGroup(n.Child, inPostGroup, groupKeyNames)
		if err != nil {
			return nil, err
		}
		return &query.Expr{Kind: query.ExprUnary, UnOp: n.Op, Child: ch}, nil

	case *BetweenExpr:
		ch, err := c.lowerExprWithGroup(n.Child, inPostGroup, groupKeyNames)
		if err != nil {
			return nil, err
		}
		lo, err := c.lowerExprWithGroup(n.Low, inPostGroup, groupKeyNames)
		if err != nil {
			return nil, err
		}
		hi, err := c.lowerExprWithGroup(n.High, inPostGroup, groupKeyNames)
		if err != nil {
			return nil, err
		}
		expr := query.And(lowerSQLBinaryExpr(query.OpGte, n.Child, n.Low, ch, lo), lowerSQLBinaryExpr(query.OpLte, n.Child, n.High, ch, hi))
		if n.Negated {
			return query.Not(expr), nil
		}
		return expr, nil

	case *InExpr:
		ch, err := c.lowerExprWithGroup(n.Child, inPostGroup, groupKeyNames)
		if err != nil {
			return nil, err
		}
		vals := make([]query.Value, len(n.List))
		for i, item := range n.List {
			v, err := c.evalStaticValue(item)
			if err != nil {
				return nil, fmt.Errorf("%w: IN list elements must be literals or parameters: %v", ErrUnsupportedSQL, err)
			}
			vals[i] = v
		}
		if n.Negated {
			return query.NotIn(ch, vals...), nil
		}
		return query.In(ch, vals...), nil

	case *LikeExpr:
		ch, err := c.lowerExprWithGroup(n.Child, inPostGroup, groupKeyNames)
		if err != nil {
			return nil, err
		}
		pv, err := c.evalStaticValue(n.Pattern)
		if err != nil || pv.Kind != query.KindString {
			return nil, fmt.Errorf("%w: LIKE/ILIKE pattern must be a string literal or parameter", ErrUnsupportedSQL)
		}
		qe := &query.Expr{
			Kind:            query.ExprLike,
			Child:           ch,
			Pattern:         pv.AsString(),
			CaseInsensitive: n.CaseInsensitive,
			Negated:         n.Negated,
		}
		return qe, nil

	case *CastExpr:
		inner, err := c.lowerExprWithGroup(n.Expr, inPostGroup, groupKeyNames)
		if err != nil {
			return nil, err
		}
		return lowerSQLCastExprWithLookup(n.Expr, inner, n.TargetType, c.sessionLookup)

	case *ArrayExpr:
		args := make([]*query.Expr, len(n.Elements))
		allLit := true
		for i, elem := range n.Elements {
			le, err := c.lowerExprWithGroup(elem, inPostGroup, groupKeyNames)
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
		target, err := c.lowerExprWithGroup(n.Target, inPostGroup, groupKeyNames)
		if err != nil {
			return nil, err
		}
		idx, err := c.lowerExprWithGroup(n.Index, inPostGroup, groupKeyNames)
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
			opExpr, err = c.lowerExprWithGroup(n.Operand, inPostGroup, groupKeyNames)
			if err != nil {
				return nil, err
			}
		}
		for _, w := range n.Whens {
			cond, err := c.lowerExprWithGroup(w.Cond, inPostGroup, groupKeyNames)
			if err != nil {
				return nil, err
			}
			if opExpr != nil {
				cond = query.Eq(opExpr, cond)
			}
			res, err := c.lowerExprWithGroup(w.Result, inPostGroup, groupKeyNames)
			if err != nil {
				return nil, err
			}
			args = append(args, cond, res)
		}
		if n.Else != nil {
			el, err := c.lowerExprWithGroup(n.Else, inPostGroup, groupKeyNames)
			if err != nil {
				return nil, err
			}
			args = append(args, el)
		}
		return query.Call("CASE", args...), nil

	case *FuncExpr:
		return c.lowerFunc(n, inPostGroup, groupKeyNames)

	default:
		return nil, fmt.Errorf("%w: unsupported expression %T", ErrUnsupportedSQL, e)
	}
}

func (c *selectCompiler) lowerFunc(fn *FuncExpr, inPostGroup bool, groupKeyNames map[string]string) (*query.Expr, error) {
	switch fn.Name {
	case "BM25_SCORE":
		if len(fn.Args) != 0 {
			return nil, fmt.Errorf("%w: BM25_SCORE() takes no arguments", ErrSyntax)
		}
		return query.Field("_score"), nil

	case "VERSION":
		if len(fn.Args) != 0 {
			return nil, fmt.Errorf("%w: VERSION() takes no arguments", ErrSyntax)
		}
		return query.Lit(query.StringValue("PostgreSQL 17.0 (TreeDB)")), nil

	case "CURRENT_DATABASE":
		if len(fn.Args) != 0 {
			return nil, fmt.Errorf("%w: CURRENT_DATABASE() takes no arguments", ErrSyntax)
		}
		dbName := c.databaseName
		if dbName == "" {
			dbName = "postgres"
		}
		return query.Lit(query.StringValue(dbName)), nil

	case "VECTOR_DISTANCE":
		return c.registerVectorSearch(fn)

	case "MATCH":
		return nil, fmt.Errorf("%w: MATCH(...) must appear in WHERE", ErrUnsupportedSQL)

	case "JSON_EXTRACT":
		if len(fn.Args) != 2 {
			return nil, fmt.Errorf("%w: JSON_EXTRACT requires 2 arguments", ErrSyntax)
		}
		pv, err := c.evalStaticValue(fn.Args[1])
		if err == nil && pv.Kind == query.KindString {
			path := strings.TrimPrefix(pv.AsString(), "$.")
			path = strings.TrimPrefix(path, "$")
			if id, ok := fn.Args[0].(*IdentExpr); ok && path != "" && !strings.ContainsAny(path, "[]*") {
				base := id.Path()
				if inPostGroup && groupKeyNames != nil {
					if keyName, found := groupKeyNames[c.canonicalKey(id)]; found {
						a0 := query.Field(keyName)
						a1, err := c.lowerExprWithGroup(fn.Args[1], inPostGroup, groupKeyNames)
						if err != nil {
							return nil, err
						}
						return query.Call("COALESCE", query.Field(keyName+"."+path), query.Call("JSON_EXTRACT", a0, a1)), nil
					}
				}
				if inPostGroup && len(id.Parts) == 1 && c.aliasToExpr != nil && !c.ambiguousSelectAlias[id.Parts[0]] {
					if aliased, found := c.aliasToExpr[id.Parts[0]]; found {
						a1, err := c.lowerExprWithGroup(fn.Args[1], inPostGroup, groupKeyNames)
						if err != nil {
							return nil, err
						}
						if aliased.Kind == query.ExprFieldRef {
							return query.Call("COALESCE", query.Field(aliased.Path+"."+path), query.Call("JSON_EXTRACT", aliased, a1)), nil
						}
						return query.Call("JSON_EXTRACT", aliased, a1), nil
					}
				}
				if !c.isForeignPrefix(base) && !(c.unnestAlias != "" && base == c.unnestAlias) && (base == "_doc" || base == "doc" || base == c.primaryAlias || base == c.primaryTable) {
					return query.Field(path), nil
				}
				base = c.stripPrimaryPrefix(base)
				a0, err := c.lowerExprWithGroup(fn.Args[0], inPostGroup, groupKeyNames)
				if err != nil {
					return nil, err
				}
				a1, err := c.lowerExprWithGroup(fn.Args[1], inPostGroup, groupKeyNames)
				if err != nil {
					return nil, err
				}
				return query.Call("COALESCE", query.Field(base+"."+path), query.Call("JSON_EXTRACT", a0, a1)), nil
			}
		}
		var a0 *query.Expr
		if id, ok := fn.Args[0].(*IdentExpr); ok {
			if inPostGroup && groupKeyNames != nil {
				if keyName, found := groupKeyNames[c.canonicalKey(id)]; found {
					a0 = query.Field(keyName)
				}
			}
			if a0 == nil && inPostGroup && len(id.Parts) == 1 && c.aliasToExpr != nil && !c.ambiguousSelectAlias[id.Parts[0]] {
				if aliased, found := c.aliasToExpr[id.Parts[0]]; found {
					a0 = aliased
				}
			}
			if a0 == nil {
				base := id.Path()
				if !c.isForeignPrefix(base) && !(c.unnestAlias != "" && base == c.unnestAlias) && (base == "_doc" || base == "doc" || base == c.primaryAlias || base == c.primaryTable) {
					a0 = query.Field("_doc")
				}
			}
		}
		if a0 == nil {
			var err error
			a0, err = c.lowerExprWithGroup(fn.Args[0], inPostGroup, groupKeyNames)
			if err != nil {
				return nil, err
			}
		}
		a1, err := c.lowerExprWithGroup(fn.Args[1], inPostGroup, groupKeyNames)
		if err != nil {
			return nil, err
		}
		return query.Call("JSON_EXTRACT", a0, a1), nil

	case "COUNT", "SUM", "AVG", "MIN", "MAX", "UNIQEXACT":
		if !inPostGroup {
			return nil, fmt.Errorf("%w: aggregate %s() not permitted in this clause", ErrSyntax, fn.Name)
		}
		return c.registerAggregate(fn)

	default:
		args := make([]*query.Expr, len(fn.Args))
		for i, a := range fn.Args {
			qa, err := c.lowerExprWithGroup(a, inPostGroup, groupKeyNames)
			if err != nil {
				return nil, err
			}
			args[i] = qa
		}
		if qe, ok, err := lowerPGCatalogFunc(fn.Name, args, c.sessionLookup); ok {
			return qe, err
		}
		return query.Call(fn.Name, args...), nil
	}
}

func (c *selectCompiler) registerAggregate(fn *FuncExpr) (*query.Expr, error) {
	canon := c.canonicalKey(fn)
	if existing, ok := c.aggIndex[canon]; ok {
		return query.Field(existing), nil
	}

	var op query.AggOp
	var argExpr *query.Expr
	var err error
	switch fn.Name {
	case "COUNT":
		if fn.Star || (len(fn.Args) == 0 && !fn.Distinct) {
			op = query.AggCountStar
		} else {
			if len(fn.Args) != 1 {
				return nil, fmt.Errorf("%w: COUNT requires 1 argument", ErrSyntax)
			}
			argExpr, err = c.lowerExpr(fn.Args[0], false)
			if err != nil {
				return nil, err
			}
			if fn.Distinct {
				op = query.AggCountDistinct
			} else {
				op = query.AggCount
			}
		}
	case "UNIQEXACT":
		if len(fn.Args) != 1 {
			return nil, fmt.Errorf("%w: UNIQEXACT requires 1 argument", ErrSyntax)
		}
		op = query.AggCountDistinct
		argExpr, err = c.lowerExpr(fn.Args[0], false)
	case "SUM":
		if len(fn.Args) != 1 {
			return nil, fmt.Errorf("%w: SUM requires 1 argument", ErrSyntax)
		}
		if fn.Distinct {
			return nil, fmt.Errorf("%w: SUM(DISTINCT ...) is not supported", ErrUnsupportedSQL)
		}
		op = query.AggSum
		argExpr, err = c.lowerExpr(fn.Args[0], false)
	case "AVG":
		if len(fn.Args) != 1 {
			return nil, fmt.Errorf("%w: AVG requires 1 argument", ErrSyntax)
		}
		if fn.Distinct {
			return nil, fmt.Errorf("%w: AVG(DISTINCT ...) is not supported", ErrUnsupportedSQL)
		}
		op = query.AggAvg
		argExpr, err = c.lowerExpr(fn.Args[0], false)
	case "MIN":
		if len(fn.Args) != 1 {
			return nil, fmt.Errorf("%w: MIN requires 1 argument", ErrSyntax)
		}
		op = query.AggMin
		argExpr, err = c.lowerExpr(fn.Args[0], false)
	case "MAX":
		if len(fn.Args) != 1 {
			return nil, fmt.Errorf("%w: MAX requires 1 argument", ErrSyntax)
		}
		op = query.AggMax
		argExpr, err = c.lowerExpr(fn.Args[0], false)
	}
	if err != nil {
		return nil, err
	}

	aggName := fmt.Sprintf("__agg_%d", len(c.aggs))
	c.aggs = append(c.aggs, query.AggSpec{
		Name: aggName,
		Op:   op,
		Expr: argExpr,
	})
	c.aggIndex[canon] = aggName
	return query.Field(aggName), nil
}

func (c *selectCompiler) evalStaticValue(e Expr) (query.Value, error) {
	switch n := e.(type) {
	case *LiteralExpr:
		return n.Val, nil
	case *ParamExpr:
		if n.Index < 0 || n.Index >= len(c.params) {
			return query.Value{}, fmt.Errorf("%w: parameter index %d out of range", ErrSyntax, n.Index+1)
		}
		return c.params[n.Index].Val, nil
	case *CastExpr:
		v, err := c.evalStaticValue(n.Expr)
		if err != nil {
			return query.Value{}, err
		}
		return evalSQLCastExprValueWithLookup(n.Expr, v, n.TargetType, c.sessionLookup)
	case *ArrayExpr:
		vals := make([]query.Value, len(n.Elements))
		for i, elem := range n.Elements {
			v, err := c.evalStaticValue(elem)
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
		arr, err := c.evalStaticValue(n.Target)
		if err != nil {
			return query.Value{}, err
		}
		idx, err := c.evalStaticValue(n.Index)
		if err != nil {
			return query.Value{}, err
		}
		return query.EvalArraySubscript(arr, idx)
	case *UnaryExpr:
		v, err := c.evalStaticValue(n.Child)
		if err != nil {
			return query.Value{}, err
		}
		return evalStaticUnaryValue(n.Op, v)
	default:
		return query.Value{}, fmt.Errorf("%w: expected literal or parameter", ErrSyntax)
	}
}

func evalStaticUnaryValue(op query.UnaryOp, v query.Value) (query.Value, error) {
	switch op {
	case query.OpNeg:
		if v.IsNullOrMissing() {
			return query.NullValue(), nil
		}
		switch v.Kind {
		case query.KindInt64:
			if v.I64 == math.MinInt64 {
				return query.Uint64Value(uint64(1) << 63), nil
			}
			return query.Int64Value(-v.I64), nil
		case query.KindUint64:
			if v.U64 <= math.MaxInt64 {
				return query.Int64Value(-int64(v.U64)), nil
			}
			if v.U64 == uint64(1)<<63 {
				return query.Int64Value(math.MinInt64), nil
			}
			return query.Float64Value(-float64(v.U64)), nil
		case query.KindFloat64:
			return query.Float64Value(-v.F64), nil
		default:
			return query.Value{}, fmt.Errorf("%w: cannot negate value of kind %s", ErrSyntax, v.Kind)
		}
	case query.OpNot:
		if v.IsNullOrMissing() {
			return query.NullValue(), nil
		}
		if v.Kind == query.KindBool {
			return query.BoolValue(!v.Bool), nil
		}
		return query.Value{}, fmt.Errorf("%w: NOT requires boolean operand, got %s", ErrSyntax, v.Kind)
	case query.OpBitNot:
		if v.IsNullOrMissing() {
			return query.NullValue(), nil
		}
		switch v.Kind {
		case query.KindInt64:
			return query.Int64Value(^v.I64), nil
		case query.KindUint64:
			return query.Uint64Value(^v.U64), nil
		default:
			return query.Value{}, fmt.Errorf("%w: bitwise NOT requires integer operand, got %s", ErrSyntax, v.Kind)
		}
	default:
		return query.Value{}, fmt.Errorf("%w: unsupported static unary operator", ErrSyntax)
	}
}

const maxSQLCharTypmod = 10485760

// normalizeCastTargetType maps PostgreSQL and SQL cast target type names onto
// canonical TreeDB/query CAST target types while preserving and validating
// type modifiers (VARCHAR(N), CHAR(N), NUMERIC(P,S)).
func normalizeCastTargetType(raw string) (string, error) {
	upper := strings.ToUpper(strings.TrimSpace(raw))
	arrayDims := 0
	for strings.HasSuffix(upper, "[]") {
		upper = strings.TrimSpace(strings.TrimSuffix(upper, "[]"))
		arrayDims++
	}
	if arrayDims > 0 {
		if arrayDims > 32 {
			return "", fmt.Errorf("%w: array cast nesting depth exceeds maximum (32)", ErrSyntax)
		}
		elemNorm, err := normalizeCastTargetType(upper)
		if err != nil {
			return "", err
		}
		return elemNorm + strings.Repeat("[]", arrayDims), nil
	}
	base := upper
	var mods []int
	if lp := strings.IndexByte(upper, '('); lp >= 0 {
		rp := strings.IndexByte(upper[lp+1:], ')')
		if rp < 0 {
			return "", fmt.Errorf("%w: malformed cast target type %q", ErrSyntax, raw)
		}
		rp += lp + 1
		base = strings.TrimSpace(upper[:lp] + upper[rp+1:])
		modStr := strings.TrimSpace(upper[lp+1 : rp])
		for _, part := range strings.Split(modStr, ",") {
			n, err := strconv.Atoi(strings.TrimSpace(part))
			if err != nil {
				return "", fmt.Errorf("%w: invalid type modifier %q in %q", ErrSyntax, part, raw)
			}
			mods = append(mods, n)
		}
	}

	switch base {
	case "INT2", "SMALLINT", "SMALLSERIAL":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return "INT2", nil
	case "INT", "INT4", "INTEGER", "SERIAL":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return "INT4", nil
	case "INT8", "INT64", "BIGINT", "BIGSERIAL":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return "INT64", nil
	case "NUMERIC", "DECIMAL":
		if len(mods) == 0 {
			return "FLOAT64", nil
		}
		if len(mods) > 2 {
			return "", fmt.Errorf("%w: type %s accepts at most 2 modifiers (precision, scale)", ErrSyntax, base)
		}
		prec := mods[0]
		scale := 0
		if len(mods) == 2 {
			scale = mods[1]
		}
		if prec < 1 || prec > 1000 {
			return "", fmt.Errorf("%w: NUMERIC precision %d must be between 1 and 1000", ErrSyntax, prec)
		}
		if scale < 0 || scale > prec {
			return "", fmt.Errorf("%w: NUMERIC scale %d must be between 0 and precision %d", ErrSyntax, scale, prec)
		}
		return fmt.Sprintf("NUMERIC(%d,%d)", prec, scale), nil
	case "FLOAT":
		if len(mods) > 1 {
			return "", fmt.Errorf("%w: type FLOAT accepts at most 1 precision modifier", ErrSyntax)
		}
		if len(mods) == 1 {
			if mods[0] < 1 || mods[0] > 53 {
				return "", fmt.Errorf("%w: FLOAT precision %d must be between 1 and 53", ErrSyntax, mods[0])
			}
			if mods[0] <= 24 {
				return "FLOAT4", nil
			}
		}
		return "FLOAT64", nil
	case "FLOAT4", "REAL":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return "FLOAT4", nil
	case "FLOAT8", "FLOAT64", "DOUBLE", "DOUBLE PRECISION":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return "FLOAT64", nil
	case "VARCHAR", "CHARACTER VARYING":
		if len(mods) == 0 {
			return "TEXT", nil
		}
		if len(mods) != 1 || mods[0] < 1 || mods[0] > maxSQLCharTypmod {
			return "", fmt.Errorf("%w: length for type %s must be between 1 and %d", ErrSyntax, base, maxSQLCharTypmod)
		}
		return fmt.Sprintf("VARCHAR(%d)", mods[0]), nil
	case "CHAR", "CHARACTER":
		if len(mods) == 0 {
			return "CHAR(1)", nil
		}
		if len(mods) != 1 || mods[0] < 1 || mods[0] > maxSQLCharTypmod {
			return "", fmt.Errorf("%w: length for type %s must be between 1 and %d", ErrSyntax, base, maxSQLCharTypmod)
		}
		return fmt.Sprintf("CHAR(%d)", mods[0]), nil
	case "BPCHAR":
		if len(mods) == 0 {
			return "TEXT", nil
		}
		if len(mods) != 1 || mods[0] < 1 || mods[0] > maxSQLCharTypmod {
			return "", fmt.Errorf("%w: length for type %s must be between 1 and %d", ErrSyntax, base, maxSQLCharTypmod)
		}
		return fmt.Sprintf("CHAR(%d)", mods[0]), nil
	case "TIME", "TIME WITHOUT TIME ZONE",
		"TIMESTAMP", "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE", "TIMESTAMP WITHOUT TIME ZONE":
		if len(mods) > 1 || (len(mods) == 1 && (mods[0] < 0 || mods[0] > 6)) {
			return "", fmt.Errorf("%w: precision for type %s must be between 0 and 6", ErrSyntax, base)
		}
		return "TEXT", nil
	case "TEXT", "STRING", "DATE", "JSON", "JSONB", "UUID":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return "TEXT", nil
	case "NAME":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return "NAME", nil
	case "TIMETZ", "TIME WITH TIME ZONE":
		if len(mods) > 1 || (len(mods) == 1 && (mods[0] < 0 || mods[0] > 6)) {
			return "", fmt.Errorf("%w: precision for type %s must be between 0 and 6", ErrSyntax, base)
		}
		return "TIMETZ", nil
	case "INET", "CIDR", "MACADDR", "MACADDR8", "MONEY", "REGCLASS", "REGTYPE", "REGPROC", "JSONPATH", "TSVECTOR", "TSQUERY", "REGCONFIG":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return base, nil
	case "BIT":
		if len(mods) == 0 {
			return "BIT(1)", nil
		}
		if len(mods) != 1 || mods[0] < 1 || mods[0] > 1<<20 {
			return "", fmt.Errorf("%w: length for type BIT must be between 1 and %d", ErrSyntax, 1<<20)
		}
		return fmt.Sprintf("BIT(%d)", mods[0]), nil
	case "VARBIT", "BIT VARYING":
		if len(mods) == 0 {
			return "VARBIT", nil
		}
		if len(mods) != 1 || mods[0] < 1 || mods[0] > 1<<20 {
			return "", fmt.Errorf("%w: length for type %s must be between 1 and %d", ErrSyntax, base, 1<<20)
		}
		return fmt.Sprintf("VARBIT(%d)", mods[0]), nil
	case "INTERVAL":
		if len(mods) > 1 || (len(mods) == 1 && (mods[0] < 0 || mods[0] > 6)) {
			return "", fmt.Errorf("%w: precision for type %s must be between 0 and 6", ErrSyntax, base)
		}
		return "INTERVAL", nil
	case "BYTEA":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return "BYTEA", nil
	case "OID":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return "OID", nil
	case "BOOL", "BOOLEAN":
		if len(mods) > 0 {
			return "", fmt.Errorf("%w: type %s does not accept type modifiers", ErrSyntax, base)
		}
		return "BOOL", nil
	default:
		return "", fmt.Errorf("%w: unsupported cast target type %q", ErrUnsupportedSQL, raw)
	}
}

// evalSQLCastValue evaluates a cast of a scalar query.Value to a normalized
// canonical target type using the shared TreeDB/query cast evaluator.
func evalSQLCastValue(v query.Value, normTarget string) (query.Value, error) {
	return query.EvalCastValue(v, normTarget, nil)
}

func isFixedCharNormTarget(normTarget string) bool {
	return normTarget == "CHAR" || normTarget == "BPCHAR" ||
		strings.HasPrefix(normTarget, "CHAR(") ||
		strings.HasPrefix(normTarget, "BPCHAR(")
}

func isTextOrVarcharNormTarget(normTarget string) bool {
	return normTarget == "TEXT" || normTarget == "VARCHAR" || strings.HasPrefix(normTarget, "VARCHAR(")
}

func isFixedCharCastExpr(e Expr) bool {
	c, ok := e.(*CastExpr)
	if !ok {
		return false
	}
	norm, err := normalizeCastTargetType(c.TargetType)
	if err != nil {
		return false
	}
	return isFixedCharNormTarget(norm)
}

func trimTrailingSpacesValue(v query.Value) query.Value {
	if v.Kind == query.KindString {
		return query.StringValue(strings.TrimRight(v.AsString(), " "))
	}
	return v
}

func trimTrailingSpacesExpr(e *query.Expr) *query.Expr {
	if e != nil && e.Kind == query.ExprLiteral {
		return query.Lit(trimTrailingSpacesValue(e.Lit))
	}
	return query.Call("RTRIM_SPACES", e)
}

func isComparisonBinaryOp(op query.BinaryOp) bool {
	switch op {
	case query.OpEq, query.OpNeq, query.OpLt, query.OpLte, query.OpGt, query.OpGte, query.OpIsDistinctFrom, query.OpIsNotDistinctFrom:
		return true
	default:
		return false
	}
}

type sqlColTypeLookup func(id *IdentExpr) (collections.RowColumnType, bool, bool)

type sqlJSONBClass uint8

const (
	sqlJSONBUnknown sqlJSONBClass = iota
	sqlJSONBYes
	sqlJSONBNo
)

func rowSchemaHasJSONBCol(schema *collections.RowSchema, colName string) bool {
	if schema == nil || colName == "" {
		return false
	}
	for _, col := range schema.Columns {
		if col.Name == colName {
			return col.Type == collections.RowColJSON && col.ArrayElementType == ""
		}
	}
	return false
}

func (c *selectCompiler) hasRowSchemaColumn(colName string) bool {
	if c == nil || c.meta.Options.RowSchema == nil || colName == "" {
		return false
	}
	for _, col := range c.meta.Options.RowSchema.Columns {
		if col.Name == colName {
			return true
		}
	}
	return false
}

func (c *selectCompiler) lookupColumnType(id *IdentExpr) (collections.RowColumnType, bool, bool) {
	if c == nil || id == nil {
		return "", false, false
	}
	var schema *collections.RowSchema
	var colName string
	if len(id.Parts) == 2 && c.isForeignPrefix(id.Parts[0]) {
		schema = c.joinSchema
		colName = id.Parts[1]
	} else {
		schema = c.meta.Options.RowSchema
		colName = c.stripPrimaryPrefix(id.Path())
	}
	if schema == nil || colName == "" {
		return "", false, false
	}
	for _, col := range schema.Columns {
		if col.Name == colName {
			return col.Type, col.ArrayElementType != "", true
		}
	}
	return "", false, false
}

func classifySQLJSONBExpr(e Expr, lookupCol sqlColTypeLookup) sqlJSONBClass {
	if e == nil {
		return sqlJSONBUnknown
	}
	switch n := e.(type) {
	case *CastExpr:
		upper := strings.ToUpper(strings.TrimSpace(n.TargetType))
		if upper == "JSONB" {
			return sqlJSONBYes
		}
		return sqlJSONBNo
	case *ArrayExpr:
		return sqlJSONBNo
	case *LiteralExpr:
		switch n.Val.Kind {
		case query.KindNull, query.KindMissing, query.KindString:
			return sqlJSONBUnknown
		default:
			return sqlJSONBNo
		}
	case *ParamExpr:
		return sqlJSONBUnknown
	case *JSONPathExpr:
		if n.AsText {
			return sqlJSONBNo
		}
		return sqlJSONBYes
	case *IdentExpr:
		if lookupCol != nil {
			if rowType, isArr, ok := lookupCol(n); ok {
				if rowType == collections.RowColJSON && !isArr {
					return sqlJSONBYes
				}
				return sqlJSONBNo
			}
		}
		return sqlJSONBUnknown
	case *BinaryExpr:
		switch n.Op {
		case query.OpJSONBDeletePath, query.OpJSONBConcat:
			return sqlJSONBYes
		case query.OpConcat:
			if classifySQLJSONBExpr(n.Left, lookupCol) == sqlJSONBYes || classifySQLJSONBExpr(n.Right, lookupCol) == sqlJSONBYes {
				return sqlJSONBYes
			}
			return sqlJSONBNo
		default:
			return sqlJSONBNo
		}
	case *UnaryExpr, *InExpr, *BetweenExpr, *LikeExpr, *ExistsExpr:
		return sqlJSONBNo
	case *CaseExpr:
		hasYes := false
		for _, w := range n.Whens {
			c := classifySQLJSONBExpr(w.Result, lookupCol)
			if c == sqlJSONBYes {
				hasYes = true
			} else if c == sqlJSONBNo {
				return sqlJSONBNo
			}
		}
		if n.Else != nil {
			c := classifySQLJSONBExpr(n.Else, lookupCol)
			if c == sqlJSONBYes {
				hasYes = true
			} else if c == sqlJSONBNo {
				return sqlJSONBNo
			}
		}
		if hasYes {
			return sqlJSONBYes
		}
		return sqlJSONBUnknown
	case *FuncExpr:
		switch strings.ToUpper(n.Name) {
		case "TO_JSONB", "JSONB_BUILD_OBJECT", "JSONB_BUILD_ARRAY", "JSONB_OBJECT",
			"JSONB_SET", "JSONB_SET_LAX", "JSONB_INSERT", "JSONB_STRIP_NULLS",
			"JSONB_PATH_QUERY_FIRST", "JSONB_PATH_QUERY_FIRST_TZ",
			"JSONB_PATH_QUERY_ARRAY", "JSONB_PATH_QUERY_ARRAY_TZ",
			"JSONB_AGG", "JSONB_OBJECT_AGG", "JSON_QUERY", "JSON_OBJECT", "JSON_ARRAY":
			return sqlJSONBYes
		case "COALESCE", "NULLIF":
			hasYes := false
			for _, a := range n.Args {
				c := classifySQLJSONBExpr(a, lookupCol)
				if c == sqlJSONBYes {
					hasYes = true
				} else if c == sqlJSONBNo {
					return sqlJSONBNo
				}
			}
			if hasYes {
				return sqlJSONBYes
			}
			return sqlJSONBUnknown
		case "INT4RANGE", "INT8RANGE", "NUMRANGE", "TSRANGE", "TSTZRANGE", "DATERANGE",
			"INT4MULTIRANGE", "INT8MULTIRANGE", "NUMMULTIRANGE", "TSMULTIRANGE", "TSTZMULTIRANGE", "DATEMULTIRANGE",
			"POINT", "BOX", "CIRCLE", "POLYGON", "PATH", "LSEG", "LINE",
			"STRING_TO_ARRAY", "ARRAY_AGG", "ARRAY_CAT", "ARRAY_APPEND", "ARRAY_PREPEND", "ARRAY_REMOVE", "ARRAY_REPLACE":
			return sqlJSONBNo
		default:
			return sqlJSONBUnknown
		}
	default:
		return sqlJSONBUnknown
	}
}

func lowerSQLBinaryExprChecked(op query.BinaryOp, leftAST, rightAST Expr, l, r *query.Expr, lookupCol sqlColTypeLookup) (*query.Expr, error) {
	switch op {
	case query.OpJSONBContains, query.OpJSONBContainedBy:
		lc := classifySQLJSONBExpr(leftAST, lookupCol)
		rc := classifySQLJSONBExpr(rightAST, lookupCol)
		if lc == sqlJSONBNo || rc == sqlJSONBNo {
			return nil, fmt.Errorf("%w: %s operator is only supported for JSONB operands", ErrUnsupportedSQL, op)
		}
		if lc == sqlJSONBUnknown && rc == sqlJSONBUnknown {
			_, lLit := leftAST.(*LiteralExpr)
			_, rLit := rightAST.(*LiteralExpr)
			if lLit && rLit {
				return nil, fmt.Errorf("%w: %s operator requires JSONB operands", ErrUnsupportedSQL, op)
			}
		}
	case query.OpConcat:
		if classifySQLJSONBExpr(leftAST, lookupCol) == sqlJSONBYes || classifySQLJSONBExpr(rightAST, lookupCol) == sqlJSONBYes {
			op = query.OpJSONBConcat
		}
	}
	return lowerSQLBinaryExpr(op, leftAST, rightAST, l, r), nil
}

func lowerSQLBinaryExpr(op query.BinaryOp, leftAST, rightAST Expr, l, r *query.Expr) *query.Expr {
	if isComparisonBinaryOp(op) && isFixedCharCastExpr(leftAST) && isFixedCharCastExpr(rightAST) {
		l = trimTrailingSpacesExpr(l)
		r = trimTrailingSpacesExpr(r)
	} else if op == query.OpConcat {
		if isFixedCharCastExpr(leftAST) {
			l = trimTrailingSpacesExpr(l)
		}
		if isFixedCharCastExpr(rightAST) {
			r = trimTrailingSpacesExpr(r)
		}
	} else if op == query.OpTextSearchMatch {
		if isExplicitTextFTSOperand(leftAST) {
			l = query.Call("TO_TSVECTOR", l)
		}
		if isExplicitTextFTSOperand(rightAST) {
			r = query.Call("PLAINTO_TSQUERY", r)
		}
	}
	return query.Bin(op, l, r)
}

func evalSQLCastExprValue(innerAST Expr, v query.Value, targetType string) (query.Value, error) {
	normTarget, err := normalizeCastTargetType(targetType)
	if err != nil {
		return query.Value{}, err
	}
	if isFixedCharCastExpr(innerAST) && isTextOrVarcharNormTarget(normTarget) {
		v = trimTrailingSpacesValue(v)
	}
	return evalSQLCastValue(v, normTarget)
}

// lowerSQLCastExpr lowers a SQL CastExpr to a TreeDB/query expression. Static
// literal operands are folded eagerly using PostgreSQL cast semantics so both
// FROM-less and FROM-backed queries evaluate identically and reject invalid
// literal casts such as `bool 'test'`. When casting a fixed-length CHAR
// expression to TEXT or VARCHAR, trailing pad spaces are stripped first to
// match PostgreSQL bpchar->text/varchar conversion semantics.
func lowerSQLCastExpr(innerAST Expr, inner *query.Expr, targetType string) (*query.Expr, error) {
	normTarget, err := normalizeCastTargetType(targetType)
	if err != nil {
		return nil, err
	}
	if isFixedCharCastExpr(innerAST) && isTextOrVarcharNormTarget(normTarget) {
		inner = trimTrailingSpacesExpr(inner)
	}
	if inner != nil && inner.Kind == query.ExprLiteral {
		v, err := evalSQLCastValue(inner.Lit, normTarget)
		if err != nil {
			return nil, err
		}
		return query.Lit(v), nil
	}
	return query.Call("CAST", inner, query.Lit(query.StringValue(normTarget))), nil
}

func (c *selectCompiler) evalIntParam(e Expr, clause string) (int, error) {
	v, err := c.evalStaticValue(e)
	if err != nil {
		return 0, fmt.Errorf("%w: %s requires integer literal or parameter", ErrSyntax, clause)
	}
	if v.Kind != query.KindInt64 || v.I64 < 0 {
		return 0, fmt.Errorf("%w: %s must be a non-negative integer", ErrSyntax, clause)
	}
	return int(v.I64), nil
}

func (c *selectCompiler) evalVectorArg(e Expr) ([]float32, error) {
	if p, ok := e.(*ParamExpr); ok {
		if p.Index < 0 || p.Index >= len(c.params) {
			return nil, fmt.Errorf("%w: vector parameter index %d out of range", ErrSyntax, p.Index+1)
		}
		pv := c.params[p.Index]
		if pv.IsVec {
			return pv.Vec, nil
		}
		if pv.Val.Kind == query.KindString {
			return parseFloat32VectorJSON(pv.Val.AsString())
		}
		if pv.Val.Kind == query.KindBytes {
			return parseFloat32VectorJSON(string(pv.Val.Bytes))
		}
		return nil, fmt.Errorf("%w: VECTOR_DISTANCE parameter must be []float32 or JSON float array", ErrSyntax)
	}
	if lit, ok := e.(*LiteralExpr); ok && lit.Val.Kind == query.KindString {
		return parseFloat32VectorJSON(lit.Val.AsString())
	}
	return nil, fmt.Errorf("%w: VECTOR_DISTANCE query vector must be a []float32 parameter or JSON array string", ErrSyntax)
}

func parseFloat32VectorJSON(s string) ([]float32, error) {
	var vec []float32
	if err := json.Unmarshal([]byte(s), &vec); err != nil {
		return nil, fmt.Errorf("%w: invalid vector JSON: %v", ErrSyntax, err)
	}
	if len(vec) == 0 {
		return nil, fmt.Errorf("%w: query vector must be non-empty", ErrSyntax)
	}
	return vec, nil
}

func (c *selectCompiler) extractIdentOrString(e Expr) (string, error) {
	switch n := e.(type) {
	case *IdentExpr:
		return n.Path(), nil
	case *LiteralExpr:
		if n.Val.Kind == query.KindString {
			return n.Val.AsString(), nil
		}
	}
	return "", fmt.Errorf("expected identifier or string literal")
}

func containsAggregate(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *FuncExpr:
		switch n.Name {
		case "COUNT", "SUM", "AVG", "MIN", "MAX", "UNIQEXACT",
			"ARRAY_AGG", "STRING_AGG", "JSONB_AGG", "JSON_AGG",
			"PERCENTILE_CONT", "PERCENTILE_DISC":
			return true
		}
		for _, a := range n.Args {
			if containsAggregate(a) {
				return true
			}
		}
	case *BinaryExpr:
		return containsAggregate(n.Left) || containsAggregate(n.Right)
	case *UnaryExpr:
		return containsAggregate(n.Child)
	case *BetweenExpr:
		return containsAggregate(n.Child) || containsAggregate(n.Low) || containsAggregate(n.High)
	case *InExpr:
		return containsAggregate(n.Child)
	case *LikeExpr:
		return containsAggregate(n.Child)
	case *JSONPathExpr:
		return containsAggregate(n.Target)
	case *CastExpr:
		return containsAggregate(n.Expr)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if containsAggregate(elem) {
				return true
			}
		}
	case *SubscriptExpr:
		return containsAggregate(n.Target) || containsAggregate(n.Index)
	case *CaseExpr:
		if containsAggregate(n.Operand) || containsAggregate(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if containsAggregate(w.Cond) || containsAggregate(w.Result) {
				return true
			}
		}
	}
	return false
}

func defaultExprName(e Expr, fallback string) string {
	switch n := e.(type) {
	case *IdentExpr:
		return n.Path()
	case *JSONPathExpr:
		return strings.Join(n.Path, ".")
	case *FuncExpr:
		if n.Star {
			return strings.ToLower(n.Name) + "(*)"
		}
		return strings.ToLower(n.Name)
	default:
		return fallback
	}
}

func (c *selectCompiler) exprReferencesAlias(e Expr, alias string) bool {
	if e == nil || alias == "" {
		return false
	}
	switch n := e.(type) {
	case *IdentExpr:
		return len(n.Parts) > 0 && n.Parts[0] == alias
	case *JSONPathExpr:
		return c.exprReferencesAlias(n.Target, alias)
	case *BinaryExpr:
		return c.exprReferencesAlias(n.Left, alias) || c.exprReferencesAlias(n.Right, alias)
	case *UnaryExpr:
		return c.exprReferencesAlias(n.Child, alias)
	case *InExpr:
		if c.exprReferencesAlias(n.Child, alias) {
			return true
		}
		for _, item := range n.List {
			if c.exprReferencesAlias(item, alias) {
				return true
			}
		}
		return false
	case *BetweenExpr:
		return c.exprReferencesAlias(n.Child, alias) || c.exprReferencesAlias(n.Low, alias) || c.exprReferencesAlias(n.High, alias)
	case *LikeExpr:
		return c.exprReferencesAlias(n.Child, alias) || c.exprReferencesAlias(n.Pattern, alias)
	case *FuncExpr:
		for _, a := range n.Args {
			if c.exprReferencesAlias(a, alias) {
				return true
			}
		}
		return false
	case *CastExpr:
		return c.exprReferencesAlias(n.Expr, alias)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if c.exprReferencesAlias(elem, alias) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return c.exprReferencesAlias(n.Target, alias) || c.exprReferencesAlias(n.Index, alias)
	case *CaseExpr:
		if c.exprReferencesAlias(n.Operand, alias) || c.exprReferencesAlias(n.Else, alias) {
			return true
		}
		for _, w := range n.Whens {
			if c.exprReferencesAlias(w.Cond, alias) || c.exprReferencesAlias(w.Result, alias) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func (c *selectCompiler) isForeignPrefix(name string) bool {
	if name == "" {
		return false
	}
	if c.joinAlias != "" && name == c.joinAlias {
		return true
	}
	if c.primaryAlias != "" && name == c.primaryAlias {
		return false
	}
	return c.joinTable != "" && name == c.joinTable
}

func (c *selectCompiler) exprReferencesForeign(e Expr) bool {
	if e == nil || (c.joinAlias == "" && c.joinTable == "") {
		return false
	}
	switch n := e.(type) {
	case *IdentExpr:
		return len(n.Parts) > 0 && c.isForeignPrefix(n.Parts[0])
	case *JSONPathExpr:
		return c.exprReferencesForeign(n.Target)
	case *BinaryExpr:
		return c.exprReferencesForeign(n.Left) || c.exprReferencesForeign(n.Right)
	case *UnaryExpr:
		return c.exprReferencesForeign(n.Child)
	case *InExpr:
		if c.exprReferencesForeign(n.Child) {
			return true
		}
		for _, item := range n.List {
			if c.exprReferencesForeign(item) {
				return true
			}
		}
		return false
	case *BetweenExpr:
		return c.exprReferencesForeign(n.Child) || c.exprReferencesForeign(n.Low) || c.exprReferencesForeign(n.High)
	case *LikeExpr:
		return c.exprReferencesForeign(n.Child) || c.exprReferencesForeign(n.Pattern)
	case *FuncExpr:
		for _, a := range n.Args {
			if c.exprReferencesForeign(a) {
				return true
			}
		}
		return false
	case *CastExpr:
		return c.exprReferencesForeign(n.Expr)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if c.exprReferencesForeign(elem) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return c.exprReferencesForeign(n.Target) || c.exprReferencesForeign(n.Index)
	case *CaseExpr:
		if c.exprReferencesForeign(n.Operand) || c.exprReferencesForeign(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if c.exprReferencesForeign(w.Cond) || c.exprReferencesForeign(w.Result) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func (c *selectCompiler) collectForeignFields(e Expr) {
	if e == nil || (c.joinAlias == "" && c.joinTable == "") {
		return
	}
	switch n := e.(type) {
	case *IdentExpr:
		norm := c.stripPrimaryPrefix(n.Path())
		if c.joinAlias != "" && (norm == c.joinAlias || strings.HasPrefix(norm, c.joinAlias+".")) {
			if norm == c.joinAlias {
				c.joinNeedsFullObj = true
			} else {
				c.recordJoinField(norm[len(c.joinAlias)+1:])
			}
		} else if len(n.Parts) > 0 && c.isForeignPrefix(n.Parts[0]) {
			if len(n.Parts) == 1 {
				c.joinNeedsFullObj = true
			} else {
				c.recordJoinField(strings.Join(n.Parts[1:], "."))
			}
		}
	case *JSONPathExpr:
		if id, ok := n.Target.(*IdentExpr); ok {
			norm := c.stripPrimaryPrefix(id.Path())
			if c.joinAlias != "" && (norm == c.joinAlias || strings.HasPrefix(norm, c.joinAlias+".")) {
				var baseParts []string
				if norm != c.joinAlias {
					sub := norm[len(c.joinAlias)+1:]
					c.recordJoinField(sub)
					baseParts = strings.Split(sub, ".")
				}
				parts := append(baseParts, n.Path...)
				if len(parts) == 0 {
					c.joinNeedsFullObj = true
				} else {
					c.recordJoinField(strings.Join(parts, "."))
				}
				return
			}
			if len(id.Parts) > 0 && c.isForeignPrefix(id.Parts[0]) {
				if len(id.Parts) > 1 {
					c.recordJoinField(strings.Join(id.Parts[1:], "."))
				}
				parts := append([]string(nil), id.Parts[1:]...)
				parts = append(parts, n.Path...)
				if len(parts) == 0 {
					c.joinNeedsFullObj = true
				} else {
					c.recordJoinField(strings.Join(parts, "."))
				}
				return
			}
		}
		c.collectForeignFields(n.Target)
	case *BinaryExpr:
		c.collectForeignFields(n.Left)
		c.collectForeignFields(n.Right)
	case *UnaryExpr:
		c.collectForeignFields(n.Child)
	case *InExpr:
		c.collectForeignFields(n.Child)
		for _, item := range n.List {
			c.collectForeignFields(item)
		}
	case *BetweenExpr:
		c.collectForeignFields(n.Child)
		c.collectForeignFields(n.Low)
		c.collectForeignFields(n.High)
	case *LikeExpr:
		c.collectForeignFields(n.Child)
		c.collectForeignFields(n.Pattern)
	case *FuncExpr:
		for _, a := range n.Args {
			c.collectForeignFields(a)
		}
	case *CastExpr:
		c.collectForeignFields(n.Expr)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			c.collectForeignFields(elem)
		}
	case *SubscriptExpr:
		c.collectForeignFields(n.Target)
		c.collectForeignFields(n.Index)
	case *CaseExpr:
		c.collectForeignFields(n.Operand)
		for _, w := range n.Whens {
			c.collectForeignFields(w.Cond)
			c.collectForeignFields(w.Result)
		}
		c.collectForeignFields(n.Else)
	}
}

func (c *selectCompiler) canonicalKey(e Expr) string {
	return exprCanonicalKeyWith(e, c.stripPrimaryPrefix)
}

func exprCanonicalKey(e Expr) string {
	return exprCanonicalKeyWith(e, nil)
}

func exprCanonicalKeyWith(e Expr, normIdent func(string) string) string {
	if e == nil {
		return "nil"
	}
	switch n := e.(type) {
	case *IdentExpr:
		p := n.Path()
		if normIdent != nil {
			p = normIdent(p)
		}
		return fmt.Sprintf("id:%d:%s", len(p), p)
	case *LiteralExpr:
		return "lit:" + canonicalQueryValueKey(n.Val)
	case *ParamExpr:
		return fmt.Sprintf("param:%d", n.Index)
	case *JSONPathExpr:
		jp := strings.Join(n.Path, ".")
		return fmt.Sprintf("jp:%v:%s:%d:%s", n.AsText, exprCanonicalKeyWith(n.Target, normIdent), len(jp), jp)
	case *BinaryExpr:
		return fmt.Sprintf("bin:%d(%s,%s)", n.Op, exprCanonicalKeyWith(n.Left, normIdent), exprCanonicalKeyWith(n.Right, normIdent))
	case *UnaryExpr:
		return fmt.Sprintf("un:%d(%s)", n.Op, exprCanonicalKeyWith(n.Child, normIdent))
	case *InExpr:
		var b strings.Builder
		fmt.Fprintf(&b, "in:%v(%s:[", n.Negated, exprCanonicalKeyWith(n.Child, normIdent))
		for i, item := range n.List {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(exprCanonicalKeyWith(item, normIdent))
		}
		b.WriteString("])")
		return b.String()
	case *BetweenExpr:
		return fmt.Sprintf("between:%v(%s,%s,%s)", n.Negated, exprCanonicalKeyWith(n.Child, normIdent), exprCanonicalKeyWith(n.Low, normIdent), exprCanonicalKeyWith(n.High, normIdent))
	case *LikeExpr:
		return fmt.Sprintf("like:%v:%v(%s,%s)", n.Negated, n.CaseInsensitive, exprCanonicalKeyWith(n.Child, normIdent), exprCanonicalKeyWith(n.Pattern, normIdent))
	case *FuncExpr:
		var b strings.Builder
		b.WriteString("fn:")
		b.WriteString(n.Name)
		if n.Distinct {
			b.WriteString(":D")
		}
		if n.Star {
			b.WriteString(":*")
		}
		b.WriteByte('(')
		for i, a := range n.Args {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(exprCanonicalKeyWith(a, normIdent))
		}
		b.WriteByte(')')
		if len(n.OrderBy) > 0 {
			b.WriteString(":OB[")
			for i, ob := range n.OrderBy {
				if i > 0 {
					b.WriteByte(',')
				}
				fmt.Fprintf(&b, "%s:%v:%v:%v", exprCanonicalKeyWith(ob.Expr, normIdent), ob.Desc, ob.HasNullsOrder, ob.NullsLast)
			}
			b.WriteByte(']')
		}
		if len(n.WithinGroup) > 0 {
			b.WriteString(":WG[")
			for i, ob := range n.WithinGroup {
				if i > 0 {
					b.WriteByte(',')
				}
				fmt.Fprintf(&b, "%s:%v:%v:%v", exprCanonicalKeyWith(ob.Expr, normIdent), ob.Desc, ob.HasNullsOrder, ob.NullsLast)
			}
			b.WriteByte(']')
		}
		return b.String()
	case *CastExpr:
		return "cast:" + n.TargetType + "(" + exprCanonicalKeyWith(n.Expr, normIdent) + ")"
	case *ArrayExpr:
		var b strings.Builder
		b.WriteString("arr[")
		for i, elem := range n.Elements {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(exprCanonicalKeyWith(elem, normIdent))
		}
		b.WriteByte(']')
		return b.String()
	case *SubscriptExpr:
		return "sub(" + exprCanonicalKeyWith(n.Target, normIdent) + "[" + exprCanonicalKeyWith(n.Index, normIdent) + "])"
	case *CaseExpr:
		var b strings.Builder
		b.WriteString("case(")
		b.WriteString(exprCanonicalKeyWith(n.Operand, normIdent))
		for _, w := range n.Whens {
			b.WriteString("|when:")
			b.WriteString(exprCanonicalKeyWith(w.Cond, normIdent))
			b.WriteString("=>")
			b.WriteString(exprCanonicalKeyWith(w.Result, normIdent))
		}
		b.WriteString("|else:")
		b.WriteString(exprCanonicalKeyWith(n.Else, normIdent))
		b.WriteByte(')')
		return b.String()
	case *resolvedInSubqueryExpr:
		valKeys := make([]string, len(n.Values))
		for i, v := range n.Values {
			valKeys[i] = canonicalQueryValueKey(v)
		}
		sort.Strings(valKeys)
		var b strings.Builder
		fmt.Fprintf(&b, "res_in:%v:%v(%s:[", n.Negated, n.HasNull, exprCanonicalKeyWith(n.Child, normIdent))
		for i, vk := range valKeys {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(vk)
		}
		b.WriteString("])")
		return b.String()
	case *resolvedExistsExpr:
		var tupleKeys []string
		for _, bucket := range n.KeySet {
			for _, tup := range bucket {
				var tb strings.Builder
				for i, v := range tup {
					if i > 0 {
						tb.WriteByte('|')
					}
					tb.WriteString(canonicalQueryValueKey(v))
				}
				tupleKeys = append(tupleKeys, tb.String())
			}
		}
		sort.Strings(tupleKeys)
		var b strings.Builder
		fmt.Fprintf(&b, "res_ex:%v(", n.Negated)
		for i, oe := range n.OuterExprs {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(exprCanonicalKeyWith(oe, normIdent))
		}
		b.WriteString(":[")
		for i, tk := range tupleKeys {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(tk)
		}
		b.WriteString("])")
		return b.String()
	default:
		return fmt.Sprintf("%T:%p", e, e)
	}
}

func canonicalQueryValueKey(v query.Value) string {
	switch v.Kind {
	case query.KindNull, query.KindMissing:
		return fmt.Sprintf("%d", v.Kind)
	case query.KindBool:
		return fmt.Sprintf("%d:%v", v.Kind, v.Bool)
	case query.KindInt64:
		return fmt.Sprintf("%d:%d", v.Kind, v.I64)
	case query.KindUint64:
		return fmt.Sprintf("%d:%d", v.Kind, v.U64)
	case query.KindFloat64:
		return fmt.Sprintf("%d:%g", v.Kind, v.F64)
	case query.KindArray:
		var b strings.Builder
		fmt.Fprintf(&b, "%d:[", v.Kind)
		for i, elem := range v.Elems {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(canonicalQueryValueKey(elem))
		}
		b.WriteByte(']')
		return b.String()
	case query.KindObject:
		pairs := make([]string, 0, len(v.Elems)/2)
		for i := 0; i+1 < len(v.Elems); i += 2 {
			k := v.Elems[i].AsString()
			pairs = append(pairs, fmt.Sprintf("%d:%s=%s", len(k), k, canonicalQueryValueKey(v.Elems[i+1])))
		}
		var b strings.Builder
		fmt.Fprintf(&b, "%d:{", v.Kind)
		for i, p := range pairs {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(p)
		}
		b.WriteByte('}')
		return b.String()
	default:
		return fmt.Sprintf("%d:%d:%d:%x", v.Kind, v.I64, v.U64, v.Bytes)
	}
}

func exprContainsVectorDistance(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *FuncExpr:
		if n.Name == "VECTOR_DISTANCE" {
			return true
		}
		for _, a := range n.Args {
			if exprContainsVectorDistance(a) {
				return true
			}
		}
	case *BinaryExpr:
		return exprContainsVectorDistance(n.Left) || exprContainsVectorDistance(n.Right)
	case *UnaryExpr:
		return exprContainsVectorDistance(n.Child)
	case *CastExpr:
		return exprContainsVectorDistance(n.Expr)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if exprContainsVectorDistance(elem) {
				return true
			}
		}
	case *SubscriptExpr:
		return exprContainsVectorDistance(n.Target) || exprContainsVectorDistance(n.Index)
	case *CaseExpr:
		if exprContainsVectorDistance(n.Operand) || exprContainsVectorDistance(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if exprContainsVectorDistance(w.Cond) || exprContainsVectorDistance(w.Result) {
				return true
			}
		}
	}
	return false
}

func exprIsScoreRef(e *query.Expr) bool {
	return e != nil && e.Kind == query.ExprFieldRef && e.Path == "_score"
}

func exprIsVectorDistanceOrder(e *query.Expr) bool {
	if e == nil {
		return false
	}
	// Cosine distance lowers to (1.0 - _score); L2/IP lowers to (-_score).
	if e.Kind == query.ExprUnary && e.UnOp == query.OpNeg && exprIsScoreRef(e.Child) {
		return true
	}
	if e.Kind == query.ExprBinary && e.BinOp == query.OpSub &&
		e.Left != nil && e.Left.Kind == query.ExprLiteral && e.Left.Lit.Kind == query.KindFloat64 && e.Left.Lit.F64 == 1.0 &&
		exprIsScoreRef(e.Right) {
		return true
	}
	return false
}

// filterFullyPushed checks that every predicate in a scalar WHERE filter is
// consumed by a pushed index predicate in exp.PushedPredicates with no
// multi-constraint residual on any field (e.g. x >= 2 AND x >= 1).
func filterFullyPushed(e *query.Expr, pushedPredicates []string) bool {
	if e == nil {
		return true
	}
	pushedEq := make(map[string]bool, len(pushedPredicates))
	pushedIn := make(map[string]bool, len(pushedPredicates))
	pushedRange := make(map[string]bool, len(pushedPredicates))
	for _, p := range pushedPredicates {
		parts := strings.Fields(p)
		if len(parts) < 2 {
			continue
		}
		switch parts[1] {
		case "=", "==":
			pushedEq[parts[0]] = true
		case "IN":
			pushedIn[parts[0]] = true
		case "RANGE":
			pushedRange[parts[0]] = true
		}
	}
	type fieldCounts struct {
		eq, in, lower, upper int
	}
	counts := make(map[string]*fieldCounts)
	getCounts := func(f string) *fieldCounts {
		fc := counts[f]
		if fc == nil {
			fc = &fieldCounts{}
			counts[f] = fc
		}
		return fc
	}
	var check func(ex *query.Expr) bool
	check = func(ex *query.Expr) bool {
		if ex == nil {
			return true
		}
		switch ex.Kind {
		case query.ExprBinary:
			switch ex.BinOp {
			case query.OpAnd:
				return check(ex.Left) && check(ex.Right)
			case query.OpEq, query.OpLt, query.OpLte, query.OpGt, query.OpGte:
				var field string
				op := ex.BinOp
				if ex.Left != nil && ex.Left.Kind == query.ExprFieldRef && ex.Right != nil && (ex.Right.Kind == query.ExprLiteral || ex.Right.Kind == query.ExprParamRef) {
					field = ex.Left.Path
				} else if ex.Right != nil && ex.Right.Kind == query.ExprFieldRef && ex.Left != nil && (ex.Left.Kind == query.ExprLiteral || ex.Left.Kind == query.ExprParamRef) {
					field = ex.Right.Path
					switch op {
					case query.OpLt:
						op = query.OpGt
					case query.OpLte:
						op = query.OpGte
					case query.OpGt:
						op = query.OpLt
					case query.OpGte:
						op = query.OpLte
					}
				} else {
					return false
				}
				fc := getCounts(field)
				switch op {
				case query.OpEq:
					fc.eq++
					return pushedEq[field]
				case query.OpGt, query.OpGte:
					fc.lower++
					return pushedRange[field]
				case query.OpLt, query.OpLte:
					fc.upper++
					return pushedRange[field]
				}
				return false
			default:
				return false
			}
		case query.ExprInList:
			if ex.Negated || ex.Child == nil || ex.Child.Kind != query.ExprFieldRef {
				return false
			}
			fc := getCounts(ex.Child.Path)
			fc.in++
			return pushedIn[ex.Child.Path]
		default:
			return false
		}
	}
	if !check(e) {
		return false
	}
	for _, fc := range counts {
		// Reject multiple equality/IN constraints, duplicate lower/upper bounds,
		// or mixed equality/IN with range on the same field (all leave residuals).
		if fc.eq > 1 || fc.in > 1 || fc.lower > 1 || fc.upper > 1 {
			return false
		}
		if (fc.eq > 0 && fc.in > 0) || ((fc.eq > 0 || fc.in > 0) && (fc.lower > 0 || fc.upper > 0)) {
			return false
		}
	}
	return true
}

func (c *selectCompiler) registerSelectAlias(alias string, expr *query.Expr, isVecDist bool) {
	if alias == "" {
		return
	}
	if _, exists := c.aliasToExpr[alias]; exists {
		if c.ambiguousSelectAlias == nil {
			c.ambiguousSelectAlias = make(map[string]bool)
		}
		c.ambiguousSelectAlias[alias] = true
		return
	}
	c.aliasToExpr[alias] = expr
	if isVecDist {
		if c.aliasIsVecDist == nil {
			c.aliasIsVecDist = make(map[string]bool)
		}
		c.aliasIsVecDist[alias] = true
	}
}

func (c *selectCompiler) collectReferencedInputCols(e Expr, out map[string]bool) {
	if e == nil {
		return
	}
	switch n := e.(type) {
	case *IdentExpr:
		p := c.stripPrimaryPrefix(n.Path())
		if dot := strings.IndexByte(p, '.'); dot > 0 {
			out[p[:dot]] = true
		} else if p != "" {
			out[p] = true
		}
	case *JSONPathExpr:
		c.collectReferencedInputCols(n.Target, out)
	case *BinaryExpr:
		c.collectReferencedInputCols(n.Left, out)
		c.collectReferencedInputCols(n.Right, out)
	case *UnaryExpr:
		c.collectReferencedInputCols(n.Child, out)
	case *InExpr:
		c.collectReferencedInputCols(n.Child, out)
		for _, v := range n.List {
			c.collectReferencedInputCols(v, out)
		}
	case *BetweenExpr:
		c.collectReferencedInputCols(n.Child, out)
		c.collectReferencedInputCols(n.Low, out)
		c.collectReferencedInputCols(n.High, out)
	case *LikeExpr:
		c.collectReferencedInputCols(n.Child, out)
	case *FuncExpr:
		for _, a := range n.Args {
			c.collectReferencedInputCols(a, out)
		}
	case *CastExpr:
		c.collectReferencedInputCols(n.Expr, out)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			c.collectReferencedInputCols(elem, out)
		}
	case *SubscriptExpr:
		c.collectReferencedInputCols(n.Target, out)
		c.collectReferencedInputCols(n.Index, out)
	case *CaseExpr:
		c.collectReferencedInputCols(n.Operand, out)
		for _, w := range n.Whens {
			c.collectReferencedInputCols(w.Cond, out)
			c.collectReferencedInputCols(w.Result, out)
		}
		c.collectReferencedInputCols(n.Else, out)
	}
}

func ftsCastBaseType(raw string) string {
	upper := strings.ToUpper(strings.TrimSpace(raw))
	if lp := strings.IndexByte(upper, '('); lp >= 0 {
		if rp := strings.IndexByte(upper[lp+1:], ')'); rp >= 0 {
			upper = strings.TrimSpace(upper[:lp] + upper[lp+1+rp+1:])
		}
	}
	return upper
}

func isExplicitFTSExpr(e Expr) bool {
	switch n := e.(type) {
	case *CastExpr:
		base := ftsCastBaseType(n.TargetType)
		return base == "TSVECTOR" || base == "TSQUERY"
	case *FuncExpr:
		switch strings.ToUpper(n.Name) {
		case "TO_TSVECTOR", "TO_TSQUERY", "PLAINTO_TSQUERY", "PHRASETO_TSQUERY", "WEBSEARCH_TO_TSQUERY":
			return true
		}
	}
	return false
}

// isExplicitTextFTSOperand reports whether e is an explicitly text-typed SQL
// expression (e.g. ::text/::varchar cast or non-FTS string function) that must
// be coerced via to_tsvector/plainto_tsquery on @@ regardless of its content.
func isExplicitTextFTSOperand(e Expr) bool {
	switch n := e.(type) {
	case *CastExpr:
		switch ftsCastBaseType(n.TargetType) {
		case "TEXT", "STRING", "VARCHAR", "CHARACTER VARYING", "CHAR", "CHARACTER", "BPCHAR", "NAME":
			return true
		}
		return false
	case *FuncExpr:
		switch strings.ToUpper(n.Name) {
		case "TO_TSVECTOR", "TO_TSQUERY", "PLAINTO_TSQUERY", "PHRASETO_TSQUERY", "WEBSEARCH_TO_TSQUERY":
			return false
		case "COALESCE", "NULLIF":
			hasText := false
			for _, a := range n.Args {
				if isExplicitFTSExpr(a) {
					return false
				}
				if isExplicitTextFTSOperand(a) {
					hasText = true
				}
			}
			return hasText
		default:
			return true
		}
	case *BinaryExpr:
		if n.Op == query.OpConcat {
			return !isExplicitFTSExpr(n.Left) && !isExplicitFTSExpr(n.Right)
		}
		return false
	case *CaseExpr:
		hasText := false
		for _, w := range n.Whens {
			if isExplicitFTSExpr(w.Result) {
				return false
			}
			if isExplicitTextFTSOperand(w.Result) {
				hasText = true
			}
		}
		if n.Else != nil {
			if isExplicitFTSExpr(n.Else) {
				return false
			}
			if isExplicitTextFTSOperand(n.Else) {
				hasText = true
			}
		}
		return hasText
	default:
		return false
	}
}
