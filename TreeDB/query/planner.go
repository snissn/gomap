package query

import (
	"fmt"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
)

// CompiledPlan holds the cost-based physical execution plan produced by Compile.
type CompiledPlan struct {
	col      *collections.Collection
	resolver CollectionResolver
	plan     QueryPlan
	opts     QueryOptions
	explain  ExplainPlan

	// Projected document fields (excluding special fields _id/_score/_doc and computed PreProject/Unnest/Lookup aliases).
	projectedFields []string
	slotIndex       map[string]int
	totalRowSlots   int

	// Compiled expressions over row tuple.
	filterExpr     *CompiledExpr
	preProject     []compiledNamedExpr
	unnestAliasIdx int
	unnestIndexIdx int
	lookupLocalIdx int
	lookupAsIdx    int

	// Compiled GroupBy (input exprs over row tuple; Having/PostProject/OrderBy over group tuple if GroupBy != nil).
	hasGroupBy   bool
	groupKeys    []compiledNamedExpr
	groupAggs    []compiledAggSpec
	groupColumns []string

	// Compiled post-stage expressions (against group tuple if hasGroupBy, else row tuple).
	havingExpr   *CompiledExpr
	postProject  []compiledNamedExpr
	orderBy      []compiledOrderBy
	outputCols   []string
	needsFullDoc bool

	// Route-specific lowered requests.
	columnReq       *collections.ColumnPhysicalQueryRequest
	columnAggMap    []int // maps AggSpec index -> column result kind (0=count, 1=distinct, 2=int64)
	coveringReq     *collections.CoveringIndexQueryRequest
	coveringPlan    *coveringLoweringInfo
	lateMatReq      *collections.LateMaterializedQueryRequest
	indexPreds      []collections.IndexedScalarPredicate
	indexCombinator collections.IndexedPredicateCombinator
	indexResidual   bool // true if filter has predicates not fully covered by indexPreds
	vectorIndex     string
	textIndex       string
}

type compiledNamedExpr struct {
	name    string
	slotIdx int // target slot in row tuple for PreProject
	expr    *CompiledExpr
}

type compiledAggSpec struct {
	name string
	op   AggOp
	expr *CompiledExpr
}

type compiledOrderBy struct {
	expr      *CompiledExpr
	desc      bool
	nullsLast bool
}

type coveringLoweringInfo struct {
	kind          collections.CoveringIndexQueryKind
	keyCount      int
	aggOps        []AggOp
	distinctCol   string
	targetSlotIdx int
}

// Explain returns a copy of the planner's ExplainPlan.
func (cp *CompiledPlan) Explain() ExplainPlan {
	if cp == nil {
		return ExplainPlan{}
	}
	return ExplainPlan{
		Route:            cp.explain.Route,
		SelectedIndexes:  append([]string(nil), cp.explain.SelectedIndexes...),
		PushedPredicates: append([]string(nil), cp.explain.PushedPredicates...),
		Notes:            append([]string(nil), cp.explain.Notes...),
	}
}

// Compile validates plan and selects the lowest-cost physical execution route
// for col given its indexes, typed storage layout, and query options.
func Compile(col *collections.Collection, resolver CollectionResolver, plan QueryPlan, opts QueryOptions) (*CompiledPlan, error) {
	if col == nil {
		return nil, fmt.Errorf("%w: collection is nil", ErrUnsupportedPlan)
	}
	if plan.Offset < 0 {
		return nil, fmt.Errorf("%w: negative offset %d", ErrUnsupportedPlan, plan.Offset)
	}
	if plan.Limit < 0 {
		return nil, fmt.Errorf("%w: negative limit %d", ErrUnsupportedPlan, plan.Limit)
	}
	if plan.Unnest != nil {
		if strings.TrimSpace(plan.Unnest.Path) == "" || strings.TrimSpace(plan.Unnest.Alias) == "" {
			return nil, fmt.Errorf("%w: unnest requires non-empty Path and Alias", ErrUnsupportedPlan)
		}
	}
	if plan.Lookup != nil {
		if resolver == nil {
			return nil, fmt.Errorf("%w: lookup requires a non-nil CollectionResolver", ErrUnsupportedPlan)
		}
		if strings.TrimSpace(plan.Lookup.ForeignCollection) == "" ||
			strings.TrimSpace(plan.Lookup.LocalField) == "" ||
			strings.TrimSpace(plan.Lookup.ForeignField) == "" ||
			strings.TrimSpace(plan.Lookup.As) == "" {
			return nil, fmt.Errorf("%w: lookup requires ForeignCollection, LocalField, ForeignField, and As", ErrUnsupportedPlan)
		}
	}
	if plan.GroupBy != nil && len(plan.GroupBy.Keys) == 0 && len(plan.GroupBy.Aggs) == 0 {
		return nil, fmt.Errorf("%w: GroupBy requires at least one key or aggregate", ErrUnsupportedPlan)
	}
	if plan.Having != nil && plan.GroupBy == nil {
		return nil, fmt.Errorf("%w: Having requires GroupBy", ErrUnsupportedPlan)
	}

	cp := &CompiledPlan{
		col:             col,
		resolver:        resolver,
		plan:            plan,
		opts:            opts,
		slotIndex:       make(map[string]int),
		unnestAliasIdx:  -1,
		unnestIndexIdx:  -1,
		lookupLocalIdx:  -1,
		lookupAsIdx:     -1,
		indexCombinator: collections.IndexedPredicateAnd,
	}

	// Track virtual/computed slots that should NOT be requested from RowFieldProjector.
	virtualSlots := make(map[string]struct{})

	// Register document-projected slots first so projector output aligns 1:1 with tuple[0:len(projectedFields)].
	addRowSlot := func(path string) int {
		if idx, ok := cp.slotIndex[path]; ok {
			return idx
		}
		if _, isVirt := virtualSlots[path]; isVirt {
			// Virtual slots are assigned after projected slots; placeholder resolved below.
			return -100
		}
		idx := len(cp.projectedFields)
		cp.projectedFields = append(cp.projectedFields, path)
		cp.slotIndex[path] = idx
		return idx
	}

	// Pre-scan ASTs in execution-stage order so PreProject/Unnest/Lookup output
	// aliases never shadow document input fields needed by Filter or earlier
	// PreProject expressions (e.g. PreProject{Name: "x", Expr: Field("x") + 1}).
	var discoverFields func(e *Expr)
	discoverFields = func(e *Expr) {
		if e == nil {
			return
		}
		switch e.Kind {
		case ExprFieldRef:
			if e.Path == "_doc" {
				cp.needsFullDoc = true
				return
			}
			if e.Path == "_id" || e.Path == "_score" || e.Path == "" {
				return
			}
			addRowSlot(e.Path)
		case ExprBinary:
			discoverFields(e.Left)
			discoverFields(e.Right)
		case ExprUnary:
			discoverFields(e.Child)
		case ExprInList, ExprLike, ExprRegex:
			discoverFields(e.Child)
		case ExprFunc:
			if strings.EqualFold(e.FuncName, "META") && len(e.Args) == 1 && e.Args[0].Kind == ExprLiteral && strings.EqualFold(e.Args[0].Lit.AsString(), "doc") {
				cp.needsFullDoc = true
			}
			for _, a := range e.Args {
				discoverFields(a)
			}
		}
	}

	// Stage 1: Filter always reads raw document fields.
	discoverFields(plan.Filter)

	// Stage 2: Unnest produces its alias/index slots before PreProject.
	if plan.Unnest != nil {
		virtualSlots[plan.Unnest.Alias] = struct{}{}
		if plan.Unnest.IndexAlias != "" {
			virtualSlots[plan.Unnest.IndexAlias] = struct{}{}
		}
	}

	// Stage 3: Each PreProject reads inputs before shadowing its own output name.
	for _, pp := range plan.PreProject {
		discoverFields(pp.Expr)
		if pp.Name != "" {
			virtualSlots[pp.Name] = struct{}{}
		}
	}

	// Stage 4: Lookup reads LocalField (from doc/Unnest/PreProject) and produces As.
	if plan.Lookup != nil {
		if plan.Lookup.LocalField != "_id" {
			addRowSlot(plan.Lookup.LocalField)
		}
		virtualSlots[plan.Lookup.As] = struct{}{}
	}
	if plan.GroupBy != nil {
		for _, k := range plan.GroupBy.Keys {
			discoverFields(k.Expr)
		}
		for _, a := range plan.GroupBy.Aggs {
			discoverFields(a.Expr)
		}
	} else {
		discoverFields(plan.Having)
		for _, p := range plan.PostProject {
			discoverFields(p.Expr)
		}
		for _, o := range plan.OrderBy {
			if o.Expr != nil {
				discoverFields(o.Expr)
			} else if o.Field != "" && o.Field != "_id" && o.Field != "_score" && o.Field != "_doc" {
				addRowSlot(o.Field)
			}
		}
	}

	// Now assign virtual slot indices right after projectedFields.
	nextSlot := len(cp.projectedFields)
	assignVirtualSlot := func(name string) int {
		if idx, ok := cp.slotIndex[name]; ok {
			return idx
		}
		idx := nextSlot
		nextSlot++
		cp.slotIndex[name] = idx
		return idx
	}
	if plan.Unnest != nil {
		cp.unnestAliasIdx = assignVirtualSlot(plan.Unnest.Alias)
		if plan.Unnest.IndexAlias != "" {
			cp.unnestIndexIdx = assignVirtualSlot(plan.Unnest.IndexAlias)
		}
	}
	for _, pp := range plan.PreProject {
		if pp.Name == "" {
			return nil, fmt.Errorf("%w: PreProject item requires non-empty Name", ErrUnsupportedPlan)
		}
		assignVirtualSlot(pp.Name)
	}
	if plan.Lookup != nil {
		if plan.Lookup.LocalField == "_id" {
			cp.lookupLocalIdx = specialSlotID
		} else {
			idx, ok := cp.slotIndex[plan.Lookup.LocalField]
			if !ok {
				return nil, fmt.Errorf("%w: lookup LocalField %q could not be resolved", ErrUnsupportedPlan, plan.Lookup.LocalField)
			}
			cp.lookupLocalIdx = idx
		}
		cp.lookupAsIdx = assignVirtualSlot(plan.Lookup.As)
	}
	cp.totalRowSlots = nextSlot

	resolveRowSlot := func(path string) int {
		if idx, ok := cp.slotIndex[path]; ok {
			return idx
		}
		// Should not happen because we discovered all fields; fallback safely.
		return -100
	}

	// Compile row-level expressions.
	var err error
	if plan.Filter != nil {
		cp.filterExpr, err = CompileExpr(plan.Filter, resolveRowSlot, opts.Params)
		if err != nil {
			return nil, err
		}
	}
	if len(plan.PreProject) > 0 {
		cp.preProject = make([]compiledNamedExpr, len(plan.PreProject))
		for i, pp := range plan.PreProject {
			ce, err := CompileExpr(pp.Expr, resolveRowSlot, opts.Params)
			if err != nil {
				return nil, err
			}
			cp.preProject[i] = compiledNamedExpr{
				name:    pp.Name,
				slotIdx: cp.slotIndex[pp.Name],
				expr:    ce,
			}
		}
	}

	// Compile GroupBy or direct post-stage expressions.
	postSlotMap := cp.slotIndex
	if plan.GroupBy != nil {
		cp.hasGroupBy = true
		cp.groupKeys = make([]compiledNamedExpr, len(plan.GroupBy.Keys))
		cp.groupAggs = make([]compiledAggSpec, len(plan.GroupBy.Aggs))
		groupSlotMap := make(map[string]int, len(plan.GroupBy.Keys)+len(plan.GroupBy.Aggs))
		cp.groupColumns = make([]string, 0, len(plan.GroupBy.Keys)+len(plan.GroupBy.Aggs))
		for i, k := range plan.GroupBy.Keys {
			ce, err := CompileExpr(k.Expr, resolveRowSlot, opts.Params)
			if err != nil {
				return nil, err
			}
			name := k.Name
			if name == "" && k.Expr != nil && k.Expr.Kind == ExprFieldRef {
				name = k.Expr.Path
			}
			if name == "" {
				name = fmt.Sprintf("key_%d", i)
			}
			cp.groupKeys[i] = compiledNamedExpr{name: name, slotIdx: i, expr: ce}
			groupSlotMap[name] = i
			cp.groupColumns = append(cp.groupColumns, name)
		}
		for i, a := range plan.GroupBy.Aggs {
			if a.Op == 0 {
				return nil, fmt.Errorf("%w: GroupBy aggregate %q missing Op", ErrUnsupportedPlan, a.Name)
			}
			if a.Op != AggCountStar && a.Expr == nil {
				return nil, fmt.Errorf("%w: GroupBy aggregate %q requires Expr", ErrUnsupportedPlan, a.Name)
			}
			var ce *CompiledExpr
			if a.Expr != nil {
				ce, err = CompileExpr(a.Expr, resolveRowSlot, opts.Params)
				if err != nil {
					return nil, err
				}
			}
			name := a.Name
			if name == "" {
				name = fmt.Sprintf("agg_%d", i)
			}
			idx := len(plan.GroupBy.Keys) + i
			cp.groupAggs[i] = compiledAggSpec{name: name, op: a.Op, expr: ce}
			groupSlotMap[name] = idx
			cp.groupColumns = append(cp.groupColumns, name)
		}
		postSlotMap = groupSlotMap
	}

	resolvePostSlot := func(path string) int {
		if idx, ok := postSlotMap[path]; ok {
			return idx
		}
		return -100
	}

	if plan.Having != nil {
		cp.havingExpr, err = CompileExpr(plan.Having, resolvePostSlot, opts.Params)
		if err != nil {
			return nil, err
		}
	}

	if len(plan.PostProject) > 0 {
		cp.postProject = make([]compiledNamedExpr, len(plan.PostProject))
		cp.outputCols = make([]string, len(plan.PostProject))
		for i, p := range plan.PostProject {
			ce, err := CompileExpr(p.Expr, resolvePostSlot, opts.Params)
			if err != nil {
				return nil, err
			}
			name := p.Name
			if name == "" && p.Expr != nil && p.Expr.Kind == ExprFieldRef {
				name = p.Expr.Path
			}
			if name == "" {
				name = fmt.Sprintf("col_%d", i)
			}
			cp.postProject[i] = compiledNamedExpr{name: name, expr: ce}
			cp.outputCols[i] = name
		}
	} else if cp.hasGroupBy {
		cp.outputCols = append([]string(nil), cp.groupColumns...)
	} else {
		cp.outputCols = append([]string(nil), cp.projectedFields...)
		for _, pp := range plan.PreProject {
			cp.outputCols = append(cp.outputCols, pp.Name)
		}
		if plan.Unnest != nil {
			cp.outputCols = append(cp.outputCols, plan.Unnest.Alias)
			if plan.Unnest.IndexAlias != "" {
				cp.outputCols = append(cp.outputCols, plan.Unnest.IndexAlias)
			}
		}
		if plan.Lookup != nil {
			cp.outputCols = append(cp.outputCols, plan.Lookup.As)
		}
	}

	// Resolve OrderBy against PostProject aliases first (if PostProject is set), then postSlotMap.
	postProjectAliasExpr := make(map[string]*CompiledExpr, len(cp.postProject))
	for _, p := range cp.postProject {
		postProjectAliasExpr[p.name] = p.expr
	}
	if len(plan.OrderBy) > 0 {
		cp.orderBy = make([]compiledOrderBy, len(plan.OrderBy))
		for i, ob := range plan.OrderBy {
			var ce *CompiledExpr
			if ob.Expr != nil {
				ce, err = CompileExpr(ob.Expr, resolvePostSlot, opts.Params)
				if err != nil {
					return nil, err
				}
			} else if ob.Field != "" {
				if aliasCE, ok := postProjectAliasExpr[ob.Field]; ok {
					ce = aliasCE
				} else {
					ce, err = CompileExpr(Field(ob.Field), resolvePostSlot, opts.Params)
					if err != nil {
						return nil, err
					}
				}
			} else {
				return nil, fmt.Errorf("%w: OrderBy[%d] requires Expr or Field", ErrUnsupportedPlan, i)
			}
			cp.orderBy[i] = compiledOrderBy{
				expr:      ce,
				desc:      ob.Desc,
				nullsLast: ob.NullsLast,
			}
		}
	}

	// Cost-based physical route selection.
	if err := cp.selectRoute(); err != nil {
		return nil, err
	}
	return cp, nil
}

func (cp *CompiledPlan) selectRoute() error {
	meta := cp.col.Meta()
	plan := cp.plan

	// 1. Hybrid RRF (explicit HybridSearch or combined TextSearch + VectorSearch).
	if plan.HybridSearch != nil || (plan.TextSearch != nil && plan.VectorSearch != nil) {
		var textSpec *TextSearchSpec
		var vecSpec *VectorSearchSpec
		if plan.HybridSearch != nil {
			textSpec = plan.HybridSearch.Text
			vecSpec = plan.HybridSearch.Vector
		} else {
			textSpec = plan.TextSearch
			vecSpec = plan.VectorSearch
		}
		if textSpec == nil && vecSpec == nil {
			return fmt.Errorf("%w: hybrid search requires at least one text or vector spec", ErrUnsupportedPlan)
		}
		cp.explain.Route = RouteHybridRRF
		if textSpec != nil {
			ti, err := resolveTextIndexName(meta, textSpec.IndexName)
			if err != nil {
				return err
			}
			cp.textIndex = ti
			cp.explain.SelectedIndexes = append(cp.explain.SelectedIndexes, ti)
		}
		if vecSpec != nil {
			vi, err := resolveVectorIndexName(meta, vecSpec.IndexName)
			if err != nil {
				return err
			}
			cp.vectorIndex = vi
			cp.explain.SelectedIndexes = append(cp.explain.SelectedIndexes, vi)
		}
		cp.extractIndexPredicates(meta)
		cp.explain.Notes = append(cp.explain.Notes, "lowered onto Collection.SearchHybrid")
		return nil
	}

	// 2. Vector Filtered ANN.
	if plan.VectorSearch != nil {
		vi, err := resolveVectorIndexName(meta, plan.VectorSearch.IndexName)
		if err != nil {
			return err
		}
		cp.vectorIndex = vi
		cp.explain.Route = RouteVectorFilteredANN
		cp.explain.SelectedIndexes = append(cp.explain.SelectedIndexes, vi)
		cp.extractIndexPredicates(meta)
		cp.explain.Notes = append(cp.explain.Notes, "lowered onto Collection.SearchVectorIndexFiltered")
		return nil
	}

	// 3. Text BM25F.
	if plan.TextSearch != nil {
		ti, err := resolveTextIndexName(meta, plan.TextSearch.IndexName)
		if err != nil {
			return err
		}
		cp.textIndex = ti
		cp.explain.Route = RouteTextBM25F
		cp.explain.SelectedIndexes = append(cp.explain.SelectedIndexes, ti)
		cp.explain.Notes = append(cp.explain.Notes, "lowered onto Collection.SearchText")
		return nil
	}

	// 4. Column Sidecar / Typed Storage Analytical Query.
	if cp.tryPlanColumnSidecar(meta) {
		return nil
	}

	// 5. Covering Index-Only Query (PrimaryDocsRead == 0).
	if cp.tryPlanCoveringIndex(meta) {
		return nil
	}

	// Extract scalar index predicates for Routes 6 and 7.
	cp.extractIndexPredicates(meta)

	// 6. Late-Materialized Top-N.
	if cp.tryPlanLateMaterializedTopN() {
		return nil
	}

	// 7. Indexed Row Scan.
	if len(cp.indexPreds) > 0 && plan.Unnest == nil && !cp.needsFullDoc {
		cp.explain.Route = RouteIndexedRowScan
		cp.explain.Notes = append(cp.explain.Notes, "lowered onto Collection.QueryRowsWithIndexes")
		return nil
	}

	// 8. Parallel Projected Scan fallback.
	cp.explain.Route = RouteParallelProjectedScan
	cp.explain.Notes = append(cp.explain.Notes, "lowered onto Collection.ScanBorrowedDocumentsParallel + RowFieldProjector")
	return nil
}

func resolveTextIndexName(meta collections.CollectionMeta, requested string) (string, error) {
	if requested != "" {
		for _, idx := range meta.TextIndexes {
			if idx.Name == requested {
				return idx.Name, nil
			}
		}
		return "", fmt.Errorf("%w: text index %q not found", ErrUnsupportedPlan, requested)
	}
	if len(meta.TextIndexes) == 1 {
		return meta.TextIndexes[0].Name, nil
	}
	return "", fmt.Errorf("%w: text search requires an explicit text index name", ErrUnsupportedPlan)
}

func resolveVectorIndexName(meta collections.CollectionMeta, requested string) (string, error) {
	if requested != "" {
		for _, idx := range meta.VectorIndexes {
			if idx.Name == requested {
				return idx.Name, nil
			}
		}
		return "", fmt.Errorf("%w: vector index %q not found", ErrUnsupportedPlan, requested)
	}
	if len(meta.VectorIndexes) == 1 {
		return meta.VectorIndexes[0].Name, nil
	}
	return "", fmt.Errorf("%w: vector search requires an explicit vector index name", ErrUnsupportedPlan)
}

// --- Predicate Decomposition ---

type fieldConstraint struct {
	field  string
	op     BinaryOp // OpEq, OpLt, OpLte, OpGt, OpGte; or 0 for IN
	isIn   bool
	val    Value
	inVals []Value
}

func resolveLiteralOrParam(e *Expr, params []Value) (Value, bool) {
	if e == nil {
		return Value{}, false
	}
	switch e.Kind {
	case ExprLiteral:
		return e.Lit, true
	case ExprParamRef:
		if e.ParamIndex >= 0 && e.ParamIndex < len(params) {
			return params[e.ParamIndex], true
		}
	}
	return Value{}, false
}

func flipComparisonOp(op BinaryOp) BinaryOp {
	switch op {
	case OpLt:
		return OpGt
	case OpLte:
		return OpGte
	case OpGt:
		return OpLt
	case OpGte:
		return OpLte
	default:
		return op
	}
}

func extractConjunctiveConstraints(e *Expr, params []Value) (constraints []fieldConstraint, hasResidual bool) {
	if e == nil {
		return nil, false
	}
	switch e.Kind {
	case ExprBinary:
		if e.BinOp == OpAnd {
			lc, lr := extractConjunctiveConstraints(e.Left, params)
			rc, rr := extractConjunctiveConstraints(e.Right, params)
			return append(lc, rc...), lr || rr
		}
		switch e.BinOp {
		case OpEq, OpLt, OpLte, OpGt, OpGte:
			if e.Left != nil && e.Left.Kind == ExprFieldRef {
				if v, ok := resolveLiteralOrParam(e.Right, params); ok && !v.IsNullOrMissing() {
					return []fieldConstraint{{field: e.Left.Path, op: e.BinOp, val: v}}, false
				}
			}
			if e.Right != nil && e.Right.Kind == ExprFieldRef {
				if v, ok := resolveLiteralOrParam(e.Left, params); ok && !v.IsNullOrMissing() {
					return []fieldConstraint{{field: e.Right.Path, op: flipComparisonOp(e.BinOp), val: v}}, false
				}
			}
		}
		return nil, true

	case ExprInList:
		if !e.Negated && e.Child != nil && e.Child.Kind == ExprFieldRef && len(e.List) > 0 {
			allNonNull := true
			for _, v := range e.List {
				if v.IsNullOrMissing() {
					allNonNull = false
					break
				}
			}
			if allNonNull {
				return []fieldConstraint{{field: e.Child.Path, isIn: true, inVals: e.List}}, false
			}
		}
		return nil, true

	default:
		return nil, true
	}
}

func indexComponentFields(idx collections.IndexDefinition) []string {
	if len(idx.Components) > 0 {
		out := make([]string, len(idx.Components))
		for i, c := range idx.Components {
			out[i] = c.Field
		}
		return out
	}
	if idx.Field != "" {
		return []string{idx.Field}
	}
	return nil
}

func (cp *CompiledPlan) extractIndexPredicates(meta collections.CollectionMeta) {
	if cp.plan.Filter == nil || len(meta.Indexes) == 0 {
		cp.indexResidual = cp.plan.Filter != nil
		return
	}
	constraints, residual := extractConjunctiveConstraints(cp.plan.Filter, cp.opts.Params)
	if len(constraints) == 0 {
		cp.indexResidual = true
		return
	}

	// Group constraints by field name. If any field has >1 constraint (e.g.
	// price > 50 AND price > 10, status = 'a' AND status = 'b', x = 5 AND x > 10,
	// or multiple IN lists), always mark residual so cp.filterExpr.EvalBool runs
	// on candidate rows.
	byField := make(map[string][]fieldConstraint, len(constraints))
	for _, c := range constraints {
		byField[c.field] = append(byField[c.field], c)
		if len(byField[c.field]) > 1 {
			residual = true
		}
	}

	usedConstraints := make(map[string]bool)
	for _, idx := range meta.Indexes {
		if idx.Sparse || idx.PartialFilter != nil || idx.MultiKey || meta.Options.AllowArrayValuesInIndex {
			continue
		}
		comps := indexComponentFields(idx)
		if len(comps) == 0 {
			continue
		}
		// Try to match leading equality prefix + optional trailing eq/in/range.
		var prefix []any
		var pushed []string
		matchedAny := false
		var pred collections.IndexedScalarPredicate
		pred.IndexName = idx.Name

		for ci, field := range comps {
			cs := byField[field]
			if len(cs) == 0 {
				break
			}
			// Check for equality first.
			var eqVal *Value
			var inVals []Value
			lower := collections.IndexRangeBound{Unbounded: true}
			upper := collections.IndexRangeBound{Unbounded: true}
			for _, c := range cs {
				if c.isIn {
					inVals = c.inVals
				} else {
					switch c.op {
					case OpEq:
						v := c.val
						eqVal = &v
					case OpGt:
						lower = collections.IndexRangeBound{Value: ValueToAny(c.val), Inclusive: false}
					case OpGte:
						lower = collections.IndexRangeBound{Value: ValueToAny(c.val), Inclusive: true}
					case OpLt:
						upper = collections.IndexRangeBound{Value: ValueToAny(c.val), Inclusive: false}
					case OpLte:
						upper = collections.IndexRangeBound{Value: ValueToAny(c.val), Inclusive: true}
					}
				}
			}

			if eqVal != nil && lower.Unbounded && upper.Unbounded && len(inVals) == 0 {
				usedConstraints[field] = true
				pushed = append(pushed, fmt.Sprintf("%s == %v", field, ValueToAny(*eqVal)))
				matchedAny = true
				if ci == len(comps)-1 || len(byField[comps[ci+1]]) == 0 {
					pred.Op = collections.IndexedPredicateEq
					pred.Prefix = prefix
					pred.Value = ValueToAny(*eqVal)
					break
				}
				prefix = append(prefix, ValueToAny(*eqVal))
				continue
			}

			if len(inVals) > 0 && lower.Unbounded && upper.Unbounded && eqVal == nil {
				usedConstraints[field] = true
				vals := make([]any, len(inVals))
				for i, v := range inVals {
					vals[i] = ValueToAny(v)
				}
				pred.Op = collections.IndexedPredicateIn
				pred.Prefix = prefix
				pred.Values = vals
				pushed = append(pushed, fmt.Sprintf("%s IN (%d)", field, len(vals)))
				matchedAny = true
				break
			}

			if !lower.Unbounded || !upper.Unbounded {
				usedConstraints[field] = true
				pred.Op = collections.IndexedPredicateRange
				pred.Prefix = prefix
				pred.Lower = lower
				pred.Upper = upper
				// BSONOrderedV2 indexes order heterogeneous types (Missing < Null <
				// Number < String < Bool), so range scans with an unbounded lower or
				// upper end can visit Null/Missing or other-typed entries that SQL or
				// Mongo comparison semantics must exclude via residual evaluation.
				if idx.ValueType == collections.IndexValueBSONOrderedV2 {
					residual = true
				}
				pushed = append(pushed, fmt.Sprintf("%s RANGE", field))
				matchedAny = true
				break
			}
			break
		}

		if matchedAny && pred.Op != "" {
			cp.indexPreds = append(cp.indexPreds, pred)
			cp.explain.SelectedIndexes = append(cp.explain.SelectedIndexes, idx.Name)
			cp.explain.PushedPredicates = append(cp.explain.PushedPredicates, pushed...)
		}
	}

	if residual {
		cp.indexResidual = true
	} else {
		for f := range byField {
			if !usedConstraints[f] {
				cp.indexResidual = true
				break
			}
		}
	}
}

// --- Route 4: Column Sidecar / Typed Storage Analytical Query ---

func (cp *CompiledPlan) tryPlanColumnSidecar(meta collections.CollectionMeta) bool {
	plan := cp.plan
	if plan.GroupBy == nil || plan.Unnest != nil || plan.Lookup != nil || len(plan.PreProject) > 0 || plan.Distinct {
		return false
	}
	if cp.opts.MaxScanDocs > 0 {
		return false
	}
	layout, err := collections.ResolveTypedStorageLayout(meta)
	if err != nil || !layout.Enabled || len(layout.Fields) == 0 {
		return false
	}

	// Build map of declared typed fields by path and name.
	fieldByPath := make(map[string]collections.TypedStorageField, len(layout.Fields))
	for _, f := range layout.Fields {
		if f.Path != "" {
			fieldByPath[f.Path] = f
		}
		if f.Name != "" {
			fieldByPath[f.Name] = f
		}
	}

	// Must have exactly 1 group key referencing a dictionary-encoded string column.
	if len(plan.GroupBy.Keys) != 1 || plan.GroupBy.Keys[0].Expr == nil || plan.GroupBy.Keys[0].Expr.Kind != ExprFieldRef {
		return false
	}
	gkField, ok := fieldByPath[plan.GroupBy.Keys[0].Expr.Path]
	if !ok || !gkField.Dictionary || gkField.ValueType != "string" {
		return false
	}
	groupColName := gkField.Name
	if groupColName == "" {
		groupColName = gkField.Path
	}

	// Check predicates: nil, or AND of string equality / IN on declared dictionary string columns.
	var colPreds []collections.ColumnPhysicalQueryPredicate
	var pushed []string
	if plan.Filter != nil {
		constraints, residual := extractConjunctiveConstraints(plan.Filter, cp.opts.Params)
		if residual {
			return false
		}
		seenCol := make(map[string]struct{}, len(constraints))
		for _, c := range constraints {
			f, ok := fieldByPath[c.field]
			if !ok || !f.Dictionary || f.ValueType != "string" {
				return false
			}
			colName := f.Name
			if colName == "" {
				colName = f.Path
			}
			if _, dup := seenCol[colName]; dup {
				return false
			}
			seenCol[colName] = struct{}{}
			if c.isIn {
				if len(c.inVals) == 0 || len(c.inVals) > 64 {
					return false
				}
				vals := make([]string, len(c.inVals))
				for i, v := range c.inVals {
					if v.Kind != KindString {
						return false
					}
					vals[i] = v.AsString()
				}
				colPreds = append(colPreds, collections.ColumnPhysicalQueryPredicate{
					Column: colName,
					Kind:   collections.ColumnPhysicalQueryPredicateInList,
					Values: vals,
				})
				pushed = append(pushed, fmt.Sprintf("%s IN (%d)", colName, len(vals)))
			} else if c.op == OpEq && c.val.Kind == KindString {
				colPreds = append(colPreds, collections.ColumnPhysicalQueryPredicate{
					Column: colName,
					Kind:   collections.ColumnPhysicalQueryPredicateEqual,
					Value:  c.val.AsString(),
				})
				pushed = append(pushed, fmt.Sprintf("%s == %q", colName, c.val.AsString()))
			} else {
				return false
			}
		}
	}

	// Match supported aggregate shapes.
	req := collections.ColumnPhysicalQueryRequest{
		GroupColumn: groupColName,
		Predicates:  colPreds,
	}
	aggs := plan.GroupBy.Aggs
	aggMap := make([]int, len(aggs)) // 0=Count, 1=DistinctCount, 2=Int64

	switch len(aggs) {
	case 1:
		a := aggs[0]
		switch a.Op {
		case AggCountStar:
			req.Kind = collections.ColumnPhysicalQueryGroupCount
			aggMap[0] = 0
		case AggCountDistinct:
			if a.Expr == nil || a.Expr.Kind != ExprFieldRef {
				return false
			}
			df, ok := fieldByPath[a.Expr.Path]
			if !ok || !df.Dictionary || df.ValueType != "string" {
				return false
			}
			req.Kind = collections.ColumnPhysicalQueryGroupCountDistinct
			req.DistinctColumn = df.Name
			if req.DistinctColumn == "" {
				req.DistinctColumn = df.Path
			}
			aggMap[0] = 1
		case AggMin, AggMax:
			if a.Expr == nil || a.Expr.Kind != ExprFieldRef {
				return false
			}
			vf, ok := fieldByPath[a.Expr.Path]
			if !ok || vf.ValueType != "int64" {
				return false
			}
			if a.Op == AggMin {
				req.Kind = collections.ColumnPhysicalQueryGroupMinInt64
			} else {
				req.Kind = collections.ColumnPhysicalQueryGroupMaxInt64
			}
			req.ValueColumn = vf.Name
			if req.ValueColumn == "" {
				req.ValueColumn = vf.Path
			}
			aggMap[0] = 2
		default:
			return false
		}
	case 2:
		// Support CountStar + CountDistinct in either order.
		var countIdx, distIdx = -1, -1
		for i, a := range aggs {
			if a.Op == AggCountStar {
				countIdx = i
			} else if a.Op == AggCountDistinct && a.Expr != nil && a.Expr.Kind == ExprFieldRef {
				distIdx = i
			}
		}
		if countIdx < 0 || distIdx < 0 {
			return false
		}
		df, ok := fieldByPath[aggs[distIdx].Expr.Path]
		if !ok || !df.Dictionary || df.ValueType != "string" {
			return false
		}
		req.Kind = collections.ColumnPhysicalQueryGroupCountAndDistinct
		req.DistinctColumn = df.Name
		if req.DistinctColumn == "" {
			req.DistinctColumn = df.Path
		}
		aggMap[countIdx] = 0
		aggMap[distIdx] = 1
	default:
		return false
	}

	// Optional TopK pushdown for Min/Max int64 when no Having and Offset == 0.
	if (req.Kind == collections.ColumnPhysicalQueryGroupMinInt64 || req.Kind == collections.ColumnPhysicalQueryGroupMaxInt64) &&
		plan.Having == nil && plan.Offset == 0 && plan.Limit > 0 && len(plan.OrderBy) == 1 {
		ob := plan.OrderBy[0]
		aggName := cp.groupAggs[0].name
		shadowed := false
		if ob.Field == aggName {
			for i, p := range cp.postProject {
				if p.name == aggName {
					raw := plan.PostProject[i].Expr
					if raw == nil || raw.Kind != ExprFieldRef || raw.Path != aggName {
						shadowed = true
					}
					break
				}
			}
		}
		if !shadowed && (ob.Field == aggName || (ob.Expr != nil && ob.Expr.Kind == ExprFieldRef && ob.Expr.Path == aggName)) {
			req.TopK = plan.Limit
			if ob.Desc {
				req.TopKOrder = collections.ColumnPhysicalQueryTopKInt64Desc
			} else {
				req.TopKOrder = collections.ColumnPhysicalQueryTopKInt64Asc
			}
		}
	}

	cp.columnReq = &req
	cp.columnAggMap = aggMap
	cp.explain.Route = RouteColumnSidecar
	cp.explain.PushedPredicates = pushed
	cp.explain.Notes = append(cp.explain.Notes, fmt.Sprintf("lowered onto Collection.RunColumnAnalyticalQuery (%s)", req.Kind))
	return true
}

// --- Route 5: Covering Index-Only Query (PrimaryDocsRead == 0) ---

func (cp *CompiledPlan) tryPlanCoveringIndex(meta collections.CollectionMeta) bool {
	plan := cp.plan
	if plan.Unnest != nil || plan.Lookup != nil || len(plan.PreProject) > 0 || plan.Having != nil {
		return false
	}
	if cp.opts.MaxScanDocs > 0 {
		return false
	}
	if len(meta.Indexes) == 0 {
		return false
	}

	var constraints []fieldConstraint
	if plan.Filter != nil {
		var residual bool
		constraints, residual = extractConjunctiveConstraints(plan.Filter, cp.opts.Params)
		if residual {
			return false
		}
	}
	byField := make(map[string][]fieldConstraint, len(constraints))
	for _, c := range constraints {
		if c.isIn {
			// RunCoveringIndexQuery supports prefix equalities + single range, not IN.
			return false
		}
		byField[c.field] = append(byField[c.field], c)
	}

	// Determine what covering shape the query wants.
	var wantKind collections.CoveringIndexQueryKind
	var wantGroupFields []string
	var wantTargetField string
	var wantAggOps []AggOp
	var wantDistinctCol string

	if plan.GroupBy != nil {
		if len(plan.GroupBy.Keys) == 0 {
			if len(plan.GroupBy.Aggs) != 1 {
				return false
			}
			a := plan.GroupBy.Aggs[0]
			wantAggOps = []AggOp{a.Op}
			switch a.Op {
			case AggCountStar:
				wantKind = collections.CoveringIndexQueryCount
			case AggMin:
				if a.Expr == nil || a.Expr.Kind != ExprFieldRef {
					return false
				}
				wantKind = collections.CoveringIndexQueryMin
				wantTargetField = a.Expr.Path
			case AggMax:
				if a.Expr == nil || a.Expr.Kind != ExprFieldRef {
					return false
				}
				wantKind = collections.CoveringIndexQueryMax
				wantTargetField = a.Expr.Path
			default:
				return false
			}
		} else {
			wantKind = collections.CoveringIndexQueryGroupBy
			wantGroupFields = make([]string, len(plan.GroupBy.Keys))
			for i, k := range plan.GroupBy.Keys {
				if k.Expr == nil || k.Expr.Kind != ExprFieldRef {
					return false
				}
				wantGroupFields[i] = k.Expr.Path
			}
			for _, a := range plan.GroupBy.Aggs {
				wantAggOps = append(wantAggOps, a.Op)
				switch a.Op {
				case AggCountStar:
					// supported
				case AggMin, AggMax:
					if a.Expr == nil || a.Expr.Kind != ExprFieldRef {
						return false
					}
					if wantTargetField != "" && wantTargetField != a.Expr.Path {
						return false
					}
					wantTargetField = a.Expr.Path
				default:
					return false
				}
			}
		}
	} else if plan.Distinct && len(plan.PostProject) == 1 && plan.PostProject[0].Expr != nil && plan.PostProject[0].Expr.Kind == ExprFieldRef {
		wantKind = collections.CoveringIndexQueryDistinct
		wantTargetField = plan.PostProject[0].Expr.Path
		wantDistinctCol = cp.postProject[0].name
		if _, hasSlot := cp.slotIndex[wantTargetField]; !hasSlot {
			return false
		}
		for _, ob := range plan.OrderBy {
			if ob.Expr != nil {
				if ob.Expr.Kind != ExprFieldRef || (ob.Expr.Path != wantTargetField && ob.Expr.Path != wantDistinctCol) {
					return false
				}
			} else if ob.Field != "" {
				if ob.Field != wantTargetField && ob.Field != wantDistinctCol {
					return false
				}
			} else {
				return false
			}
		}
	} else {
		return false
	}

	// Search for a non-sparse, non-partial, non-multikey index that covers this query.
	for _, idx := range meta.Indexes {
		if idx.Sparse || idx.PartialFilter != nil || idx.MultiKey || meta.Options.AllowArrayValuesInIndex {
			continue
		}
		comps := indexComponentFields(idx)
		if len(comps) == 0 {
			continue
		}

		// Match filter constraints against leading components of idx.
		var prefix []any
		lower := collections.IndexRangeBound{Unbounded: true}
		upper := collections.IndexRangeBound{Unbounded: true}
		matchedFields := make(map[string]bool)
		var pushed []string
		validFilter := true

		for ci, f := range comps {
			cs := byField[f]
			if len(cs) == 0 {
				break
			}
			var eqVal *Value
			eqCount := 0
			loCount := 0
			hiCount := 0
			lo := collections.IndexRangeBound{Unbounded: true}
			hi := collections.IndexRangeBound{Unbounded: true}
			for _, c := range cs {
				switch c.op {
				case OpEq:
					eqCount++
					v := c.val
					eqVal = &v
				case OpGt:
					loCount++
					lo = collections.IndexRangeBound{Value: ValueToAny(c.val), Inclusive: false}
				case OpGte:
					loCount++
					lo = collections.IndexRangeBound{Value: ValueToAny(c.val), Inclusive: true}
				case OpLt:
					hiCount++
					hi = collections.IndexRangeBound{Value: ValueToAny(c.val), Inclusive: false}
				case OpLte:
					hiCount++
					hi = collections.IndexRangeBound{Value: ValueToAny(c.val), Inclusive: true}
				}
			}
			if eqCount > 1 || loCount > 1 || hiCount > 1 || (eqCount > 0 && (loCount > 0 || hiCount > 0)) {
				validFilter = false
				break
			}
			if eqVal != nil && lo.Unbounded && hi.Unbounded {
				prefix = append(prefix, ValueToAny(*eqVal))
				matchedFields[f] = true
				pushed = append(pushed, fmt.Sprintf("%s == %v", f, ValueToAny(*eqVal)))
				continue
			}
			if !lo.Unbounded || !hi.Unbounded {
				if idx.ValueType == collections.IndexValueBSONOrderedV2 {
					validFilter = false
					break
				}
				if eqVal != nil {
					validFilter = false
					break
				}
				if ci != len(prefix) {
					validFilter = false
					break
				}
				lower = lo
				upper = hi
				matchedFields[f] = true
				pushed = append(pushed, fmt.Sprintf("%s RANGE", f))
				break
			}
		}
		if !validFilter || len(matchedFields) != len(byField) {
			continue
		}

		req := collections.CoveringIndexQueryRequest{
			IndexName:       idx.Name,
			Kind:            wantKind,
			Prefix:          prefix,
			Lower:           lower,
			Upper:           upper,
			TargetComponent: -1,
		}

		switch wantKind {
		case collections.CoveringIndexQueryCount:
			// Any non-sparse, non-partial index covers COUNT(*) if all filter fields matched!
		case collections.CoveringIndexQueryMin, collections.CoveringIndexQueryMax, collections.CoveringIndexQueryDistinct:
			targetIdx := -1
			for ci, f := range comps {
				if f == wantTargetField {
					targetIdx = ci
					break
				}
			}
			if targetIdx < 0 {
				continue
			}
			req.TargetComponent = targetIdx
		case collections.CoveringIndexQueryGroupBy:
			if len(wantGroupFields) > len(comps) {
				continue
			}
			matchPrefix := true
			for i, gf := range wantGroupFields {
				if comps[i] != gf {
					matchPrefix = false
					break
				}
			}
			if !matchPrefix {
				continue
			}
			req.GroupByComponents = len(wantGroupFields)
			if wantTargetField != "" {
				targetIdx := -1
				for ci := len(wantGroupFields); ci < len(comps); ci++ {
					if comps[ci] == wantTargetField {
						targetIdx = ci
						break
					}
				}
				if targetIdx < 0 {
					continue
				}
				req.TargetComponent = targetIdx
				for _, op := range wantAggOps {
					if op == AggMin {
						req.GroupByComputeMin = true
					}
					if op == AggMax {
						req.GroupByComputeMax = true
					}
				}
			}
		}

		// Push Limit only when there is no OrderBy/Offset that could reorder groups
		// (and not Distinct on GroupBy, which may collapse post-projected groups).
		if plan.Limit > 0 && plan.Offset == 0 && len(plan.OrderBy) == 0 &&
			(wantKind == collections.CoveringIndexQueryDistinct || (wantKind == collections.CoveringIndexQueryGroupBy && !plan.Distinct)) {
			req.Limit = plan.Limit
		}

		targetSlotIdx := -1
		if wantKind == collections.CoveringIndexQueryDistinct {
			targetSlotIdx = cp.slotIndex[wantTargetField]
		}

		cp.coveringReq = &req
		cp.coveringPlan = &coveringLoweringInfo{
			kind:          wantKind,
			keyCount:      len(wantGroupFields),
			aggOps:        wantAggOps,
			distinctCol:   wantDistinctCol,
			targetSlotIdx: targetSlotIdx,
		}
		cp.explain.Route = RouteCoveringIndex
		cp.explain.SelectedIndexes = []string{idx.Name}
		cp.explain.PushedPredicates = pushed
		cp.explain.Notes = append(cp.explain.Notes, fmt.Sprintf("lowered onto Collection.RunCoveringIndexQuery (%s, PrimaryDocsRead=0)", wantKind))
		return true
	}

	return false
}

// --- Route 6: Late-Materialized Top-N ---

func lowerExprToScalarFilter(e *Expr, params []Value, semantics NullSemantics) (*collections.ScalarFilterExpr, bool) {
	if e == nil {
		return nil, true
	}
	switch e.Kind {
	case ExprBinary:
		if e.BinOp == OpAnd {
			l, ok := lowerExprToScalarFilter(e.Left, params, semantics)
			if !ok {
				return nil, false
			}
			r, ok := lowerExprToScalarFilter(e.Right, params, semantics)
			if !ok {
				return nil, false
			}
			out := collections.FilterAnd(*l, *r)
			return &out, true
		}
		if e.BinOp == OpOr {
			l, ok := lowerExprToScalarFilter(e.Left, params, semantics)
			if !ok {
				return nil, false
			}
			r, ok := lowerExprToScalarFilter(e.Right, params, semantics)
			if !ok {
				return nil, false
			}
			out := collections.FilterOr(*l, *r)
			return &out, true
		}
		var field string
		var op BinaryOp
		var lit Value
		if e.Left != nil && e.Left.Kind == ExprFieldRef && e.Left.Path != "_id" && e.Left.Path != "_score" && e.Left.Path != "_doc" {
			v, ok := resolveLiteralOrParam(e.Right, params)
			if !ok {
				return nil, false
			}
			field, op, lit = e.Left.Path, e.BinOp, v
		} else if e.Right != nil && e.Right.Kind == ExprFieldRef && e.Right.Path != "_id" && e.Right.Path != "_score" && e.Right.Path != "_doc" {
			v, ok := resolveLiteralOrParam(e.Left, params)
			if !ok {
				return nil, false
			}
			field, op, lit = e.Right.Path, flipComparisonOp(e.BinOp), v
		} else {
			return nil, false
		}
		if lit.IsNullOrMissing() {
			return nil, false
		}
		ps, ok := ValueToProjectedScalar(lit)
		if !ok {
			return nil, false
		}
		var sfOp collections.ScalarFilterOp
		switch op {
		case OpEq:
			sfOp = collections.ScalarFilterOpEq
		case OpNeq:
			// ScalarFilterOpNe treats NULL/Missing as != non-null (true), which breaks SQL 3VL;
			// and under Mongo we conservatively avoid lowering Neq/range comparisons.
			return nil, false
		case OpLt:
			if semantics == NullSemanticsMongo {
				return nil, false
			}
			sfOp = collections.ScalarFilterOpLt
		case OpLte:
			if semantics == NullSemanticsMongo {
				return nil, false
			}
			sfOp = collections.ScalarFilterOpLte
		case OpGt:
			if semantics == NullSemanticsMongo {
				return nil, false
			}
			sfOp = collections.ScalarFilterOpGt
		case OpGte:
			if semantics == NullSemanticsMongo {
				return nil, false
			}
			sfOp = collections.ScalarFilterOpGte
		default:
			return nil, false
		}
		out := collections.FilterLeaf(field, sfOp, ps)
		return &out, true

	case ExprUnary:
		if e.UnOp == OpNot {
			if semantics == NullSemanticsSQL {
				return nil, false
			}
			c, ok := lowerExprToScalarFilter(e.Child, params, semantics)
			if !ok {
				return nil, false
			}
			out := collections.FilterNot(*c)
			return &out, true
		}
		if e.UnOp == OpExists && e.Child != nil && e.Child.Kind == ExprFieldRef {
			out := collections.FilterExists(e.Child.Path, true)
			return &out, true
		}
		return nil, false

	case ExprInList:
		if e.Negated {
			return nil, false
		}
		if e.Child == nil || e.Child.Kind != ExprFieldRef || e.Child.Path == "_id" || len(e.List) == 0 {
			return nil, false
		}
		vals := make([]collections.ProjectedScalar, len(e.List))
		for i, v := range e.List {
			if v.IsNullOrMissing() {
				return nil, false
			}
			ps, ok := ValueToProjectedScalar(v)
			if !ok {
				return nil, false
			}
			vals[i] = ps
		}
		out := collections.FilterIn(e.Child.Path, vals...)
		return &out, true

	default:
		return nil, false
	}
}

func (cp *CompiledPlan) tryPlanLateMaterializedTopN() bool {
	plan := cp.plan
	if plan.GroupBy != nil || plan.Unnest != nil || plan.Lookup != nil || plan.Distinct || len(plan.PreProject) > 0 {
		return false
	}
	if len(plan.OrderBy) == 0 || plan.Limit <= 0 {
		return false
	}
	// If MaxScanDocs is set, we need direct scan counting in ParallelProjectedScan.
	if cp.opts.MaxScanDocs > 0 {
		return false
	}

	postProjectRawExpr := make(map[string]*Expr, len(cp.postProject))
	for i, p := range cp.postProject {
		postProjectRawExpr[p.name] = plan.PostProject[i].Expr
	}
	sortSpecs := make([]collections.SortSpec, len(plan.OrderBy))
	for i, ob := range plan.OrderBy {
		field := ob.Field
		if field != "" {
			if rawExpr, isAlias := postProjectRawExpr[field]; isAlias {
				if rawExpr == nil || rawExpr.Kind != ExprFieldRef {
					return false
				}
				field = rawExpr.Path
			}
		} else if ob.Expr != nil && ob.Expr.Kind == ExprFieldRef {
			field = ob.Expr.Path
		}
		if field == "" || field == "_id" || field == "_score" || field == "_doc" {
			return false
		}
		sortSpecs[i] = collections.SortSpec{
			Field:     field,
			Desc:      ob.Desc,
			NullsLast: ob.NullsLast,
		}
	}

	var sf *collections.ScalarFilterExpr
	if plan.Filter != nil {
		var ok bool
		sf, ok = lowerExprToScalarFilter(plan.Filter, cp.opts.Params, cp.opts.NullSemantics)
		if !ok {
			return false
		}
	}

	cp.lateMatReq = &collections.LateMaterializedQueryRequest{
		IndexPredicates:     cp.indexPreds,
		IndexCombinator:     cp.indexCombinator,
		Filter:              sf,
		OrderBy:             sortSpecs,
		Offset:              plan.Offset,
		Limit:               plan.Limit,
		ProjectFields:       cp.projectedFields,
		MaterializeFullDocs: true,
		Workers:             cp.opts.Workers,
	}
	cp.explain.Route = RouteLateMaterializedTopN
	cp.explain.Notes = append(cp.explain.Notes, fmt.Sprintf("lowered onto Collection.QueryLateMaterialized (Limit=%d)", plan.Limit))
	return true
}
