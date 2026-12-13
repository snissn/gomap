package query

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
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
	filterExpr         *CompiledExpr
	preProject         []compiledNamedExpr
	unnestAliasIdx     int
	unnestIndexIdx     int
	lookupLocalIdx     int
	lookupLocalSubPath []string
	lookupAsIdx        int

	// Compiled GroupBy (input exprs over row tuple; Having/PostProject/OrderBy over group tuple if GroupBy != nil).
	hasGroupBy   bool
	groupKeys    []compiledNamedExpr
	groupAggs    []compiledAggSpec
	groupColumns []string

	// Compiled post-stage expressions (against group tuple if hasGroupBy, else row tuple).
	havingExpr      *CompiledExpr
	postProject     []compiledNamedExpr
	orderBy         []compiledOrderBy
	outputCols      []string
	needsFullDoc    bool
	scanNeedsRawDoc bool

	// Route-specific lowered requests.
	columnReq                 *collections.ColumnPhysicalQueryRequest
	columnKeyKinds            []int // per GroupBy key: 0=Key(string), 1=Hour(int64)
	columnAggMap              []int // maps AggSpec index -> column result kind (0=count, 1=distinct, 2=int64, 3=zero for span min slot)
	columnNullableGroup       bool  // true if any group/distinct key column is Nullable:true
	columnarFields            []string
	colTopN                   *columnarLateTopNSpec
	coveringReq               *collections.CoveringIndexQueryRequest
	coveringPlan              *coveringLoweringInfo
	pkRange                   *pkRangeSpec
	lateMatScanFields         []string
	lateMatFilter             *CompiledExpr
	lateMatOrderBy            []compiledOrderBy
	lateMatColumnarCols       []string
	lateMatColumnarFastFilter []columnarFastPred
	indexPreds                []collections.IndexedScalarPredicate
	indexCombinator           collections.IndexedPredicateCombinator
	indexResidual             bool // true if filter has predicates not fully covered by indexPreds
	vectorIndex               string
	textIndex                 string
	rlsReadCheck              func(doc []byte) (bool, error)
}

type compiledNamedExpr struct {
	name     string
	slotIdx  int // target slot in row tuple for PreProject
	expr     *CompiledExpr
	fastSlot int // >= 0 when expr is a direct tuple FieldRef
}

type aggFastKind uint8

const (
	aggFastNone aggFastKind = iota
	aggFastField
	aggFastFieldAddInt
	aggFastFieldSubInt
	aggFastFieldMulInt
)

type compiledAggSpec struct {
	name      string
	op        AggOp
	expr      *CompiledExpr
	fastKind  aggFastKind
	fastSlot  int
	fastConst int64
}

func directFieldSlot(ce *CompiledExpr) int {
	if ce != nil && ce.kind == ExprFieldRef && ce.slotIdx >= 0 && len(ce.subPath) == 0 {
		return ce.slotIdx
	}
	return -1
}

func classifyAggFastExpr(ce *CompiledExpr) (aggFastKind, int, int64) {
	if ce == nil {
		return aggFastNone, -1, 0
	}
	if slot := directFieldSlot(ce); slot >= 0 {
		return aggFastField, slot, 0
	}
	if ce.kind == ExprBinary && ce.left != nil && ce.right != nil {
		if slot := directFieldSlot(ce.left); slot >= 0 && ce.right.kind == ExprLiteral && ce.right.lit.Kind == KindInt64 {
			switch ce.binOp {
			case OpAdd:
				return aggFastFieldAddInt, slot, ce.right.lit.I64
			case OpSub:
				return aggFastFieldSubInt, slot, ce.right.lit.I64
			case OpMul:
				return aggFastFieldMulInt, slot, ce.right.lit.I64
			}
		}
		if slot := directFieldSlot(ce.right); slot >= 0 && ce.left.kind == ExprLiteral && ce.left.lit.Kind == KindInt64 {
			switch ce.binOp {
			case OpAdd:
				return aggFastFieldAddInt, slot, ce.left.lit.I64
			case OpMul:
				return aggFastFieldMulInt, slot, ce.left.lit.I64
			}
		}
	}
	return aggFastNone, -1, 0
}

type compiledOrderBy struct {
	expr      *CompiledExpr
	desc      bool
	nullsLast bool
}

type coveringNumericSchemaKind uint8

const (
	coveringNumericUnknown coveringNumericSchemaKind = iota
	coveringNumericUint64
	coveringNumericFloat64
)

type coveringLoweringInfo struct {
	kind              collections.CoveringIndexQueryKind
	keyCount          int
	aggOps            []AggOp
	distinctCol       string
	targetSlotIdx     int
	targetNumericKind coveringNumericSchemaKind
	groupNumericKinds []coveringNumericSchemaKind
	aggNumericKind    coveringNumericSchemaKind
}

type pkRangeSpec struct {
	start          []byte
	hasStart       bool
	startInclusive bool
	end            []byte
	hasEnd         bool
	endInclusive   bool
	empty          bool
	residualFilter bool
	reverse        bool
	orderSatisfied bool
}

// Explain returns a copy of the planner's ExplainPlan.
func (cp *CompiledPlan) Explain() ExplainPlan {
	if cp == nil {
		return ExplainPlan{}
	}
	return ExplainPlan{
		Engine:                cp.explain.Engine,
		Route:                 cp.explain.Route,
		SelectedIndexes:       append([]string(nil), cp.explain.SelectedIndexes...),
		PushedPredicates:      append([]string(nil), cp.explain.PushedPredicates...),
		Notes:                 append([]string(nil), cp.explain.Notes...),
		AggregateMetadataName: cp.explain.AggregateMetadataName,
	}
}

// Compile validates plan and selects the lowest-cost physical execution route
// for col given its indexes, typed storage layout, and query options.
func Compile(col *collections.Collection, resolver CollectionResolver, plan QueryPlan, opts QueryOptions) (*CompiledPlan, error) {
	return compileInternal(col, resolver, plan, opts, nil)
}

func compileInternal(col *collections.Collection, resolver CollectionResolver, plan QueryPlan, opts QueryOptions, rlsReadCheck func(doc []byte) (bool, error)) (*CompiledPlan, error) {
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

	plan = rewriteQueryPlanForExecution(plan)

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
		rlsReadCheck:    rlsReadCheck,
		scanNeedsRawDoc: rlsReadCheck != nil,
	}

	// Track virtual/computed slots that should NOT be requested from RowFieldProjector.
	virtualSlots := make(map[string]struct{})

	// Register document-projected slots first so projector output aligns 1:1 with tuple[0:len(projectedFields)].
	addRowSlot := func(path string) int {
		if idx, ok := cp.slotIndex[path]; ok {
			return idx
		}
		if hasVirtualAliasPrefix(path, virtualSlots) {
			// Virtual slots (and dotted paths beneath computed object aliases) are resolved below.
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
	var discoverFields func(e *Expr, retainFullDoc bool)
	discoverFields = func(e *Expr, retainFullDoc bool) {
		if e == nil {
			return
		}
		switch e.Kind {
		case ExprFieldRef:
			if e.Path == "_doc" {
				if retainFullDoc {
					cp.needsFullDoc = true
				} else {
					cp.scanNeedsRawDoc = true
				}
				return
			}
			if (e.Path == "_id" && opts.NullSemantics != NullSemanticsMongo) || e.Path == "_score" || e.Path == "" {
				return
			}
			addRowSlot(e.Path)
		case ExprBinary:
			discoverFields(e.Left, retainFullDoc)
			discoverFields(e.Right, retainFullDoc)
		case ExprUnary:
			discoverFields(e.Child, retainFullDoc)
		case ExprInList, ExprLike:
			discoverFields(e.Child, retainFullDoc)
		case ExprRegex:
			isBSON := isBSONDocFormat(col.StorageLayoutSummary().DocumentFormat)
			if isBSON && mongoRegexUsesRawBSON(e) {
				if retainFullDoc {
					cp.needsFullDoc = true
				} else {
					cp.scanNeedsRawDoc = true
				}
				if e.Child != nil && e.Child.Kind == ExprFieldRef && isMongoRawTargetField(e.Child.Path) {
					if _, isVirt := virtualSlots[e.Child.Path]; !isVirt {
						return
					}
				}
			}
			discoverFields(e.Child, retainFullDoc)
		case ExprFunc:
			isBSON := isBSONDocFormat(col.StorageLayoutSummary().DocumentFormat)
			if metaArgNeedsFullDoc(e, cp.opts.Params) ||
				(isBSON && (mongoTypeNeedsFullDoc(e, cp.opts.Params) || mongoModUsesRawBSON(e) || mongoAllUsesRawBSON(e) || mongoElemMatchUsesRawBSON(e, cp.opts.Params))) {
				if retainFullDoc {
					cp.needsFullDoc = true
				} else {
					cp.scanNeedsRawDoc = true
				}
			}
			if isBSON && len(e.Args) >= 2 && e.Args[0] != nil && e.Args[0].Kind == ExprFieldRef && isMongoRawTargetField(e.Args[0].Path) {
				if _, isVirt := virtualSlots[e.Args[0].Path]; !isVirt {
					if mongoTypeGuaranteedRawBSON(e, cp.opts.Params) {
						discoverFields(e.Args[1], retainFullDoc)
						return
					}
					if mongoModUsesRawBSON(e) {
						for _, a := range e.Args[1:] {
							discoverFields(a, retainFullDoc)
						}
						return
					}
					if mongoAllUsesRawBSON(e) {
						discoverFields(e.Args[1], retainFullDoc)
						return
					}
					if mongoElemMatchUsesRawBSON(e, cp.opts.Params) {
						return
					}
				}
			}
			if isMongoElemMatchFuncName(e.FuncName) {
				if len(e.Args) > 0 {
					discoverFields(e.Args[0], retainFullDoc)
				}
				return
			}
			for _, a := range e.Args {
				discoverFields(a, retainFullDoc)
			}
		}
	}

	// Stage 1: Filter runs during scan with borrowed raw document bytes, so it does
	// not require retaining full cloned documents in post-scan staged rows.
	discoverFields(plan.Filter, false)

	// Stage 2: Unnest produces its alias/index slots before PreProject.
	if plan.Unnest != nil {
		virtualSlots[plan.Unnest.Alias] = struct{}{}
		if plan.Unnest.IndexAlias != "" {
			virtualSlots[plan.Unnest.IndexAlias] = struct{}{}
		}
	}

	// Stage 3: Each PreProject reads inputs before shadowing its own output name.
	for _, pp := range plan.PreProject {
		discoverFields(pp.Expr, true)
		if pp.Name != "" {
			virtualSlots[pp.Name] = struct{}{}
		}
	}

	// Stage 4: Lookup reads LocalField (from doc/Unnest/PreProject) and produces As.
	if plan.Lookup != nil {
		if plan.Lookup.LocalField != "_id" || opts.NullSemantics == NullSemanticsMongo {
			addRowSlot(plan.Lookup.LocalField)
		}
		virtualSlots[plan.Lookup.As] = struct{}{}
	}
	if plan.GroupBy != nil {
		for _, k := range plan.GroupBy.Keys {
			discoverFields(k.Expr, true)
		}
		for _, a := range plan.GroupBy.Aggs {
			discoverFields(a.Expr, true)
		}
	} else {
		discoverFields(plan.Having, true)
		for _, p := range plan.PostProject {
			discoverFields(p.Expr, true)
		}
		for _, o := range plan.OrderBy {
			if o.Expr != nil {
				discoverFields(o.Expr, true)
			} else if o.Field == "_doc" {
				cp.needsFullDoc = true
			} else if o.Field != "" && (o.Field != "_id" || opts.NullSemantics == NullSemanticsMongo) && o.Field != "_score" {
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
		cp.lookupAsIdx = assignVirtualSlot(plan.Lookup.As)
	}
	cp.totalRowSlots = nextSlot

	makeStageResolver := func(active map[string]struct{}) func(string) int {
		return func(path string) int {
			if isMetadataField(path) && !(path == "_id" && opts.NullSemantics == NullSemanticsMongo) {
				if _, exact := active[path]; !exact {
					return -100
				}
			}
			if len(active) > 0 {
				if _, exact := active[path]; !exact && hasVirtualAliasPrefix(path, active) {
					return -100
				}
			}
			if idx, ok := cp.slotIndex[path]; ok {
				return idx
			}
			return -100
		}
	}

	activeVirtual := make(map[string]struct{})
	var err error
	if plan.Filter != nil {
		cp.filterExpr, err = CompileExpr(plan.Filter, makeStageResolver(activeVirtual), opts.Params)
		if err != nil {
			return nil, err
		}
	}
	if plan.Unnest != nil {
		activeVirtual[plan.Unnest.Alias] = struct{}{}
		if plan.Unnest.IndexAlias != "" {
			activeVirtual[plan.Unnest.IndexAlias] = struct{}{}
		}
	}
	if len(plan.PreProject) > 0 {
		cp.preProject = make([]compiledNamedExpr, len(plan.PreProject))
		for i, pp := range plan.PreProject {
			ce, err := CompileExpr(pp.Expr, makeStageResolver(activeVirtual), opts.Params)
			if err != nil {
				return nil, err
			}
			ce.stripShadowedMongoRawBindings(activeVirtual, false)
			cp.preProject[i] = compiledNamedExpr{
				name:    pp.Name,
				slotIdx: cp.slotIndex[pp.Name],
				expr:    ce,
			}
			activeVirtual[pp.Name] = struct{}{}
		}
	}
	if plan.Lookup != nil {
		if plan.Lookup.LocalField == "_id" && opts.NullSemantics != NullSemanticsMongo {
			if _, exact := activeVirtual["_id"]; exact {
				cp.lookupLocalIdx = cp.slotIndex["_id"]
			} else {
				cp.lookupLocalIdx = specialSlotID
			}
		} else {
			lf := plan.Lookup.LocalField
			var idx int
			var ok bool
			// Prefer active computed object alias prefix over any earlier raw field slot.
			if _, exact := activeVirtual[lf]; !exact && hasVirtualAliasPrefix(lf, activeVirtual) {
				for i := len(lf) - 1; i > 0; i-- {
					if lf[i] == '.' {
						if _, inActive := activeVirtual[lf[:i]]; inActive {
							if baseIdx, baseOK := cp.slotIndex[lf[:i]]; baseOK {
								idx = baseIdx
								ok = true
								cp.lookupLocalSubPath = strings.Split(lf[i+1:], ".")
								break
							}
						}
					}
				}
			}
			if !ok {
				idx, ok = cp.slotIndex[lf]
			}
			if !ok {
				for i := len(lf) - 1; i > 0; i-- {
					if lf[i] == '.' {
						if baseIdx, baseOK := cp.slotIndex[lf[:i]]; baseOK {
							idx = baseIdx
							ok = true
							cp.lookupLocalSubPath = strings.Split(lf[i+1:], ".")
							break
						}
					}
				}
			}
			if !ok {
				return nil, fmt.Errorf("%w: lookup LocalField %q could not be resolved", ErrUnsupportedPlan, plan.Lookup.LocalField)
			}
			cp.lookupLocalIdx = idx
		}
		activeVirtual[plan.Lookup.As] = struct{}{}
	}

	resolveRowSlot := makeStageResolver(activeVirtual)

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
			ce.stripShadowedMongoRawBindings(activeVirtual, false)
			name := k.Name
			if name == "" && k.Expr != nil && k.Expr.Kind == ExprFieldRef {
				name = k.Expr.Path
			}
			if name == "" {
				name = fmt.Sprintf("key_%d", i)
			}
			cp.groupKeys[i] = compiledNamedExpr{
				name:     name,
				slotIdx:  i,
				expr:     ce,
				fastSlot: directFieldSlot(ce),
			}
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
				ce.stripShadowedMongoRawBindings(activeVirtual, false)
			}
			name := a.Name
			if name == "" {
				name = fmt.Sprintf("agg_%d", i)
			}
			idx := len(plan.GroupBy.Keys) + i
			fastKind, fastSlot, fastConst := classifyAggFastExpr(ce)
			cp.groupAggs[i] = compiledAggSpec{
				name:      name,
				op:        a.Op,
				expr:      ce,
				fastKind:  fastKind,
				fastSlot:  fastSlot,
				fastConst: fastConst,
			}
			groupSlotMap[name] = idx
			cp.groupColumns = append(cp.groupColumns, name)
		}
		postSlotMap = groupSlotMap
	}

	resolvePostSlot := resolveRowSlot
	if cp.hasGroupBy {
		resolvePostSlot = func(path string) int {
			if idx, ok := postSlotMap[path]; ok {
				return idx
			}
			return -100
		}
	}

	if plan.Having != nil {
		cp.havingExpr, err = CompileExpr(plan.Having, resolvePostSlot, opts.Params)
		if err != nil {
			return nil, err
		}
		cp.havingExpr.stripShadowedMongoRawBindings(activeVirtual, cp.hasGroupBy)
	}

	if len(plan.PostProject) > 0 {
		cp.postProject = make([]compiledNamedExpr, len(plan.PostProject))
		cp.outputCols = make([]string, len(plan.PostProject))
		for i, p := range plan.PostProject {
			ce, err := CompileExpr(p.Expr, resolvePostSlot, opts.Params)
			if err != nil {
				return nil, err
			}
			ce.stripShadowedMongoRawBindings(activeVirtual, cp.hasGroupBy)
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
				ce.stripShadowedMongoRawBindings(activeVirtual, cp.hasGroupBy)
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
	cp.explain.Engine = collections.InferCollectionEngine(meta)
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
	if cp.rlsReadCheck == nil && cp.tryPlanColumnSidecar(meta) {
		return nil
	}

	// 5. Covering Index-Only Query (PrimaryDocsRead == 0).
	if cp.rlsReadCheck == nil && cp.tryPlanCoveringIndex(meta) {
		return nil
	}

	// 5b. Primary Key (_id) Bounded Range Scan.
	if cp.tryPlanPrimaryKeyRange() {
		return nil
	}

	// Extract scalar index predicates for Routes 6 and 7.
	cp.extractIndexPredicates(meta)

	// 5b. General Columnar Projected Scan over typedcolumn granules (PrimaryDocsRead == 0).
	// Preserve selective indexed scans (Route 7) when index predicates are present.
	if cp.rlsReadCheck == nil && len(cp.indexPreds) == 0 && cp.tryPlanColumnarScan(meta) {
		return nil
	}

	// 5c. Ordered Indexed Row Scan early-stop: when secondary index predicates
	// exist and ORDER BY is already satisfied by ascending _id / ordered PK,
	// RouteIndexedRowScan fetches only Offset+Limit primary documents in a
	// single pass with zero heap or second-pass refetch (strictly dominating
	// two-pass RouteLateMaterializedTopN).
	if len(cp.indexPreds) > 0 && !cp.indexResidual && !cp.hasGroupBy && plan.Lookup == nil && !plan.Distinct && plan.Unnest == nil && !cp.needsFullDoc && !cp.scanNeedsRawDoc && len(plan.OrderBy) > 0 && cp.orderByMatchesPrimaryKeyAsc() {
		cp.explain.Route = RouteIndexedRowScan
		cp.explain.Notes = append(cp.explain.Notes, "lowered onto Collection.QueryRowsWithIndexes (order satisfied by primary key)")
		return nil
	}

	// 6. Late-Materialized Top-N.
	if cp.rlsReadCheck == nil && cp.tryPlanLateMaterializedTopN(meta) {
		return nil
	}

	// 7. Indexed Row Scan.
	if len(cp.indexPreds) > 0 && plan.Unnest == nil && !cp.needsFullDoc && !cp.scanNeedsRawDoc {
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

func isMetadataField(path string) bool {
	return path == "_id" || path == "_score" || path == "_doc"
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
			if e.Left != nil && e.Left.Kind == ExprFieldRef && !isMetadataField(e.Left.Path) {
				if v, ok := resolveLiteralOrParam(e.Right, params); ok && !v.IsNullOrMissing() {
					return []fieldConstraint{{field: e.Left.Path, op: e.BinOp, val: v}}, false
				}
			}
			if e.Right != nil && e.Right.Kind == ExprFieldRef && !isMetadataField(e.Right.Path) {
				if v, ok := resolveLiteralOrParam(e.Left, params); ok && !v.IsNullOrMissing() {
					return []fieldConstraint{{field: e.Right.Path, op: flipComparisonOp(e.BinOp), val: v}}, false
				}
			}
		}
		return nil, true

	case ExprInList:
		if !e.Negated && e.Child != nil && e.Child.Kind == ExprFieldRef && !isMetadataField(e.Child.Path) && len(e.List) > 0 {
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

func hasVirtualAliasPrefix(path string, virtualSlots map[string]struct{}) bool {
	if _, ok := virtualSlots[path]; ok {
		return true
	}
	for i := len(path) - 1; i > 0; i-- {
		if path[i] == '.' {
			if _, ok := virtualSlots[path[:i]]; ok {
				return true
			}
		}
	}
	return false
}

func metaArgNeedsFullDoc(e *Expr, params []Value) bool {
	if e == nil || e.Kind != ExprFunc || len(e.Args) != 1 {
		return false
	}
	if fid, ok := lookupFuncID(e.FuncName); !ok || fid != fnMeta {
		return false
	}
	if v, ok := resolveLiteralOrParam(e.Args[0], params); ok {
		if v.Kind == KindString || v.Kind == KindBytes {
			s := strings.ToLower(v.AsStringUnsafe())
			return s == "doc" || s == "_doc"
		}
		return false
	}
	// Dynamic META(...) argument may evaluate to "doc" or "_doc".
	return true
}

func exprNeedsFullDoc(e *Expr, docFmt collections.DocumentFormat, params []Value) bool {
	if e == nil {
		return false
	}
	switch e.Kind {
	case ExprFieldRef:
		return e.Path == "_doc"
	case ExprBinary:
		return exprNeedsFullDoc(e.Left, docFmt, params) || exprNeedsFullDoc(e.Right, docFmt, params)
	case ExprUnary, ExprInList, ExprLike:
		return exprNeedsFullDoc(e.Child, docFmt, params)
	case ExprRegex:
		if isBSONDocFormat(docFmt) && mongoRegexUsesRawBSON(e) {
			return true
		}
		return exprNeedsFullDoc(e.Child, docFmt, params)
	case ExprFunc:
		if metaArgNeedsFullDoc(e, params) ||
			(isBSONDocFormat(docFmt) && (mongoTypeNeedsFullDoc(e, params) || mongoModUsesRawBSON(e) || mongoAllUsesRawBSON(e) || mongoElemMatchUsesRawBSON(e, params))) {
			return true
		}
		for _, a := range e.Args {
			if exprNeedsFullDoc(a, docFmt, params) {
				return true
			}
		}
	}
	return false
}

func isBSONDocFormat(fmt collections.DocumentFormat) bool {
	return strings.EqualFold(string(fmt), string(collections.DocumentFormatBSON))
}

const (
	// uint64 values above math.MaxInt64 project to float64 in [2^63, 2^64]
	// (row_field_projector.go) while BSONOrderedV2 indexes retain exact decimal
	// unsigned integers. Decline BSONOrderedV2 predicate pushdown for float64
	// literals inside this rounding range so indexed and unindexed queries match.
	uint64ProjectedFloatMin = 9223372036854775808.0  // 2^63
	uint64ProjectedFloatMax = 18446744073709551616.0 // 2^64 (float64(math.MaxUint64))
)

func float64OverlapsProjectedUint64(f float64) bool {
	return f >= uint64ProjectedFloatMin && f <= uint64ProjectedFloatMax
}

// valueCompatibleForIndexEquality reports whether an equality/IN literal v can
// be lowered onto an index of type vt on a collection with document format docFmt
// without missing documents whose decoded query Value equals v.
func valueCompatibleForIndexEquality(vt collections.IndexValueType, docFmt collections.DocumentFormat, v Value) bool {
	if !valueCompatibleWithIndexType(vt, v) {
		return false
	}
	// On DocumentFormatBSON, DateTime decodes to KindInt64 in query evaluation
	// but is indexed under the BSON DateTime tag rather than Number, so numeric
	// index equality/IN would miss matching DateTime documents.
	if isBSONDocFormat(docFmt) && (v.Kind == KindInt64 || v.Kind == KindUint64 || v.Kind == KindFloat64) {
		return false
	}
	if vt == collections.IndexValueBSONOrderedV2 && v.Kind == KindFloat64 && float64OverlapsProjectedUint64(v.F64) {
		return false
	}
	return true
}

func int64ExactAsFloat64(v int64) bool {
	const int64UpperBoundAsFloat64 = 9223372036854775808.0
	f := float64(v)
	if math.IsNaN(f) || math.IsInf(f, 0) || math.Trunc(f) != f ||
		f < -int64UpperBoundAsFloat64 || f >= int64UpperBoundAsFloat64 {
		return false
	}
	return int64(f) == v
}

func valueCompatibleWithIndexType(vt collections.IndexValueType, v Value) bool {
	switch vt {
	case collections.IndexValueBSONOrderedV2:
		switch v.Kind {
		case KindInt64, KindUint64, KindString, KindBytes, KindBool:
			return true
		case KindFloat64:
			return !math.IsNaN(v.F64)
		default:
			return false
		}
	case collections.IndexValueInt64:
		return v.Kind == KindInt64
	case collections.IndexValueDouble:
		return (v.Kind == KindInt64 && int64ExactAsFloat64(v.I64)) || (v.Kind == KindFloat64 && !math.IsNaN(v.F64))
	case collections.IndexValueString:
		return v.Kind == KindString
	case collections.IndexValueBool:
		return v.Kind == KindBool
	default:
		return false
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
	if exprNeedsFullDoc(cp.plan.Filter, cp.col.StorageLayoutSummary().DocumentFormat, cp.opts.Params) {
		cp.indexResidual = true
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
		var idxUsedFields []string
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
			var lowerVal, upperVal *Value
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
						v := c.val
						lowerVal = &v
						lower = collections.IndexRangeBound{Value: ValueToAny(c.val), Inclusive: false}
					case OpGte:
						v := c.val
						lowerVal = &v
						lower = collections.IndexRangeBound{Value: ValueToAny(c.val), Inclusive: true}
					case OpLt:
						v := c.val
						upperVal = &v
						upper = collections.IndexRangeBound{Value: ValueToAny(c.val), Inclusive: false}
					case OpLte:
						v := c.val
						upperVal = &v
						upper = collections.IndexRangeBound{Value: ValueToAny(c.val), Inclusive: true}
					}
				}
			}

			if eqVal != nil && lower.Unbounded && upper.Unbounded && len(inVals) == 0 {
				if !valueCompatibleForIndexEquality(idx.ValueType, meta.Options.DocumentFormat, *eqVal) {
					break
				}
				idxUsedFields = append(idxUsedFields, field)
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
				allCompat := true
				for _, v := range inVals {
					if !valueCompatibleForIndexEquality(idx.ValueType, meta.Options.DocumentFormat, v) {
						allCompat = false
						break
					}
				}
				if !allCompat {
					break
				}
				idxUsedFields = append(idxUsedFields, field)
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
				// Legacy typed indexes omit null/missing and other-typed values that can
				// satisfy cross-type or Mongo-nullish range comparisons; and on BSON
				// collections DateTime sorts differently in BSONOrderedV2 vs query KindInt64.
				if idx.ValueType != collections.IndexValueBSONOrderedV2 || isBSONDocFormat(meta.Options.DocumentFormat) {
					break
				}
				if (lowerVal != nil && (!valueCompatibleWithIndexType(idx.ValueType, *lowerVal) || (lowerVal.Kind == KindFloat64 && float64OverlapsProjectedUint64(lowerVal.F64)))) ||
					(upperVal != nil && (!valueCompatibleWithIndexType(idx.ValueType, *upperVal) || (upperVal.Kind == KindFloat64 && float64OverlapsProjectedUint64(upperVal.F64)))) {
					break
				}
				idxUsedFields = append(idxUsedFields, field)
				pred.Op = collections.IndexedPredicateRange
				pred.Prefix = prefix
				pred.Lower = lower
				pred.Upper = upper
				// BSONOrderedV2 indexes order heterogeneous types (Missing < Null <
				// Number < String < Binary < Bool), so range scans with an unbounded lower or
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

		if matchedAny && pred.Op == "" && len(prefix) > 0 {
			pred.Op = collections.IndexedPredicateEq
			pred.Value = prefix[len(prefix)-1]
			pred.Prefix = prefix[:len(prefix)-1]
		}
		if matchedAny && pred.Op != "" {
			// Legacy untagged IndexValueString indexes on template-v1/auto collections
			// can index native TD1D bytes alongside strings, and IndexValueDouble can
			// round int64 values > 2^53 to float64. Retain the type-aware residual
			// filter so adding a legacy index never changes query results.
			if (idx.ValueType == collections.IndexValueString &&
				meta.Options.DocumentFormat != collections.DocumentFormatJSON &&
				meta.Options.DocumentFormat != collections.DocumentFormatBSON) ||
				idx.ValueType == collections.IndexValueDouble ||
				(idx.ValueType == collections.IndexValueInt64 && meta.Options.RowSchema == nil) {
				residual = true
			}
			for _, f := range idxUsedFields {
				usedConstraints[f] = true
			}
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

	// Check predicates: nil, or AND of string equality / IN on declared dictionary string columns
	// (plus optional `groupCol != ''` which maps to SkipEmptyGroupKey).
	var colPreds []collections.ColumnPhysicalQueryPredicate
	var pushed []string
	predCols := make(map[string]struct{})
	skipEmptyCols := make(map[string]struct{})
	if plan.Filter != nil {
		constraints, residual := extractColumnSidecarConstraints(plan.Filter, cp.opts.Params)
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
			if !c.isIn && c.op == OpNeq && c.val.Kind == KindString && c.val.AsString() == "" {
				skipEmptyCols[colName] = struct{}{}
				pushed = append(pushed, fmt.Sprintf("%s != \"\"", colName))
				continue
			}
			if _, dup := seenCol[colName]; dup {
				return false
			}
			seenCol[colName] = struct{}{}
			predCols[colName] = struct{}{}
			if c.isIn {
				if len(c.inVals) == 0 || len(c.inVals) > 64 {
					return false
				}
				vals := make([]string, len(c.inVals))
				for i, v := range c.inVals {
					if v.Kind != KindString {
						return false
					}
					s := v.AsString()
					if f.Nullable && s == "" {
						return false
					}
					vals[i] = s
				}
				colPreds = append(colPreds, collections.ColumnPhysicalQueryPredicate{
					Column: colName,
					Kind:   collections.ColumnPhysicalQueryPredicateInList,
					Values: vals,
				})
				pushed = append(pushed, fmt.Sprintf("%s IN (%d)", colName, len(vals)))
			} else if c.op == OpEq && c.val.Kind == KindString {
				s := c.val.AsString()
				if f.Nullable && s == "" {
					return false
				}
				colPreds = append(colPreds, collections.ColumnPhysicalQueryPredicate{
					Column: colName,
					Kind:   collections.ColumnPhysicalQueryPredicateEqual,
					Value:  s,
				})
				pushed = append(pushed, fmt.Sprintf("%s == %q", colName, s))
			} else {
				return false
			}
		}
	}

	allowNullableStringCol := func(f collections.TypedStorageField, colName string, coalescedEmpty bool) bool {
		if !f.Nullable {
			return true
		}
		if coalescedEmpty {
			return true
		}
		if _, constrained := predCols[colName]; constrained {
			return true
		}
		if _, nonEmpty := skipEmptyCols[colName]; nonEmpty {
			return true
		}
		return false
	}

	req := collections.ColumnPhysicalQueryRequest{
		Predicates: colPreds,
	}
	aggs := plan.GroupBy.Aggs
	aggMap := make([]int, len(aggs)) // 0=Count, 1=DistinctCount, 2=Int64, 3=Zero(span min slot)
	var keyKinds []int
	nullableGroup := false
	spanMinName := ""
	spanMaxName := ""

	switch len(plan.GroupBy.Keys) {
	case 0:
		// Global int64 expression sum (qexpr: SUM(second_of_day * second_of_day)).
		if len(colPreds) != 0 || len(skipEmptyCols) != 0 || len(aggs) != 1 || aggs[0].Op != AggSum {
			return false
		}
		colPath, ok := matchColumnSidecarSecondOfDaySquareExpr(aggs[0].Expr)
		if !ok || isMetadataField(colPath) {
			return false
		}
		vf, ok := fieldByPath[colPath]
		if !ok || vf.ValueType != "int64" || vf.Nullable {
			return false
		}
		valColName := vf.Name
		if valColName == "" {
			valColName = vf.Path
		}
		req.Kind = collections.ColumnPhysicalQuerySumSecondOfDaySquare
		req.ValueColumn = valColName
		aggMap[0] = 2

	case 1:
		gkPath, coalescedEmpty, ok := unwrapColumnSidecarStringField(plan.GroupBy.Keys[0].Expr)
		if !ok || isMetadataField(gkPath) {
			return false
		}
		gkField, ok := fieldByPath[gkPath]
		if !ok || !gkField.Dictionary || gkField.ValueType != "string" {
			return false
		}
		groupColName := gkField.Name
		if groupColName == "" {
			groupColName = gkField.Path
		}
		if !allowNullableStringCol(gkField, groupColName, coalescedEmpty) {
			return false
		}
		if gkField.Nullable {
			nullableGroup = true
		}
		// Any != '' filter must only target the group column.
		for sc := range skipEmptyCols {
			if sc != groupColName {
				return false
			}
			req.SkipEmptyGroupKey = true
		}
		req.GroupColumn = groupColName
		keyKinds = []int{0}

		switch len(aggs) {
		case 1:
			a := aggs[0]
			switch a.Op {
			case AggCountStar:
				req.Kind = collections.ColumnPhysicalQueryGroupCount
				aggMap[0] = 0
			case AggCountDistinct:
				dPath, dCoalesced, ok := unwrapColumnSidecarStringField(a.Expr)
				if !ok || isMetadataField(dPath) {
					return false
				}
				df, ok := fieldByPath[dPath]
				if !ok || !df.Dictionary || df.ValueType != "string" {
					return false
				}
				distColName := df.Name
				if distColName == "" {
					distColName = df.Path
				}
				if !allowNullableStringCol(df, distColName, dCoalesced) {
					return false
				}
				if df.Nullable {
					nullableGroup = true
				}
				req.Kind = collections.ColumnPhysicalQueryGroupCountDistinct
				req.DistinctColumn = distColName
				if req.DistinctColumn == groupColName {
					return false
				}
				aggMap[0] = 1
			case AggMin, AggMax, AggSum:
				var vPath string
				var ok bool
				if a.Op == AggMin || a.Op == AggMax {
					vPath, ok = unwrapColumnSidecarInt64Field(a.Expr)
				} else if a.Expr != nil && a.Expr.Kind == ExprFieldRef {
					vPath, ok = a.Expr.Path, true
				}
				if !ok || isMetadataField(vPath) {
					return false
				}
				vf, ok := fieldByPath[vPath]
				if !ok || vf.ValueType != "int64" || vf.Nullable {
					return false
				}
				switch a.Op {
				case AggMin:
					req.Kind = collections.ColumnPhysicalQueryGroupMinInt64
				case AggMax:
					req.Kind = collections.ColumnPhysicalQueryGroupMaxInt64
				case AggSum:
					req.Kind = collections.ColumnPhysicalQueryGroupSumInt64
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
			// Shape 2a: CountStar + CountDistinct in either order.
			countIdx, distIdx := -1, -1
			// Shape 2b: Min(col) + Max(col) span in either order.
			minIdx, maxIdx := -1, -1
			for i, a := range aggs {
				switch a.Op {
				case AggCountStar:
					countIdx = i
				case AggCountDistinct:
					distIdx = i
				case AggMin:
					minIdx = i
				case AggMax:
					maxIdx = i
				}
			}
			if countIdx >= 0 && distIdx >= 0 {
				dPath, dCoalesced, ok := unwrapColumnSidecarStringField(aggs[distIdx].Expr)
				if !ok || isMetadataField(dPath) {
					return false
				}
				df, ok := fieldByPath[dPath]
				if !ok || !df.Dictionary || df.ValueType != "string" {
					return false
				}
				distColName := df.Name
				if distColName == "" {
					distColName = df.Path
				}
				if !allowNullableStringCol(df, distColName, dCoalesced) {
					return false
				}
				if df.Nullable {
					nullableGroup = true
				}
				req.Kind = collections.ColumnPhysicalQueryGroupCountAndDistinct
				req.DistinctColumn = distColName
				if req.DistinctColumn == groupColName {
					return false
				}
				aggMap[countIdx] = 0
				aggMap[distIdx] = 1
			} else if minIdx >= 0 && maxIdx >= 0 {
				if len(plan.PostProject) == 0 {
					return false
				}
				minPath, okMin := unwrapColumnSidecarInt64Field(aggs[minIdx].Expr)
				maxPath, okMax := unwrapColumnSidecarInt64Field(aggs[maxIdx].Expr)
				if !okMin || !okMax || minPath != maxPath || isMetadataField(minPath) {
					return false
				}
				vf, ok := fieldByPath[minPath]
				if !ok || vf.ValueType != "int64" || vf.Nullable {
					return false
				}
				minName := cp.groupAggs[minIdx].name
				maxName := cp.groupAggs[maxIdx].name
				// Verify every reference to minName/maxName in Having/PostProject/OrderBy
				// occurs exclusively inside a valid span expression (max - min or DATE_DIFF(unit, min, max)).
				// Decline span lowering when PostProject is empty, since emitGroupedRows would expose
				// the raw [MIN, MAX] aggregate tuple directly.
				if len(plan.PostProject) == 0 || !exprOnlyUsesSpanPair(plan.Having, minName, maxName) {
					return false
				}
				for _, pp := range plan.PostProject {
					if !exprOnlyUsesSpanPair(pp.Expr, minName, maxName) {
						return false
					}
				}
				for _, ob := range plan.OrderBy {
					if ob.Field == minName || ob.Field == maxName {
						return false
					}
					if !exprOnlyUsesSpanPair(ob.Expr, minName, maxName) {
						return false
					}
				}
				req.Kind = collections.ColumnPhysicalQueryGroupInt64Span
				req.ValueColumn = vf.Name
				if req.ValueColumn == "" {
					req.ValueColumn = vf.Path
				}
				aggMap[maxIdx] = 2
				aggMap[minIdx] = 3
				spanMinName = minName
				spanMaxName = maxName
			} else {
				return false
			}
		default:
			return false
		}

	case 2:
		// Grouped hour-of-day count (q3): one dictionary string column + one UTC hour-of-day expression on int64 column.
		if len(aggs) != 1 || aggs[0].Op != AggCountStar {
			return false
		}
		strIdx, hourIdx := -1, -1
		var gkPath, hourPath string
		var coalescedEmpty bool
		for i, k := range plan.GroupBy.Keys {
			if hp, ok := matchColumnSidecarHourExpr(k.Expr); ok && !isMetadataField(hp) {
				if hourIdx >= 0 {
					return false
				}
				hourIdx = i
				hourPath = hp
			} else if sp, ce, ok := unwrapColumnSidecarStringField(k.Expr); ok && !isMetadataField(sp) {
				if strIdx >= 0 {
					return false
				}
				strIdx = i
				gkPath = sp
				coalescedEmpty = ce
			} else {
				return false
			}
		}
		if strIdx < 0 || hourIdx < 0 {
			return false
		}
		gkField, ok := fieldByPath[gkPath]
		if !ok || !gkField.Dictionary || gkField.ValueType != "string" {
			return false
		}
		groupColName := gkField.Name
		if groupColName == "" {
			groupColName = gkField.Path
		}
		if !allowNullableStringCol(gkField, groupColName, coalescedEmpty) {
			return false
		}
		if gkField.Nullable {
			nullableGroup = true
		}
		for sc := range skipEmptyCols {
			if sc != groupColName {
				return false
			}
			req.SkipEmptyGroupKey = true
		}
		vf, ok := fieldByPath[hourPath]
		if !ok || vf.ValueType != "int64" || vf.Nullable {
			return false
		}
		valColName := vf.Name
		if valColName == "" {
			valColName = vf.Path
		}
		req.Kind = collections.ColumnPhysicalQueryGroupHourCount
		req.GroupColumn = groupColName
		req.ValueColumn = valColName
		keyKinds = make([]int, 2)
		keyKinds[strIdx] = 0
		keyKinds[hourIdx] = 1
		aggMap[0] = 0

	default:
		return false
	}

	// Optional TopK pushdown for Min/Max/Sum/Span int64 when no Having and Offset == 0.
	if plan.Having == nil && plan.Offset == 0 && plan.Limit > 0 && len(plan.OrderBy) == 1 {
		ob := plan.OrderBy[0]
		switch req.Kind {
		case collections.ColumnPhysicalQueryGroupMinInt64, collections.ColumnPhysicalQueryGroupMaxInt64, collections.ColumnPhysicalQueryGroupSumInt64:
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
		case collections.ColumnPhysicalQueryGroupInt64Span:
			if matchColumnSidecarSpanExpr(ob.Expr, spanMinName, spanMaxName) {
				req.TopK = plan.Limit
				if ob.Desc {
					req.TopKOrder = collections.ColumnPhysicalQueryTopKInt64Desc
				} else {
					req.TopKOrder = collections.ColumnPhysicalQueryTopKInt64Asc
				}
			}
		}
	}

	// Automatically attach declared AggregateMetadata when available and RLS is disabled.
	if !cp.opts.DisableAggregateMetadata && !cp.col.RLSEnabled() && len(layout.DerivedAccelerators) > 0 {
		if aggMetaName := matchColumnAggregateMetadataName(meta, req); aggMetaName != "" {
			req.AggregateMetadataName = aggMetaName
			cp.explain.AggregateMetadataName = aggMetaName
		}
	}

	cp.columnReq = &req
	cp.columnKeyKinds = keyKinds
	cp.columnAggMap = aggMap
	cp.columnNullableGroup = nullableGroup
	if colFields, ok := cp.resolveColumnarFields(meta); ok {
		cp.columnarFields = colFields
	}
	cp.explain.Route = RouteColumnSidecar
	cp.explain.PushedPredicates = pushed
	cp.explain.Notes = append(cp.explain.Notes, fmt.Sprintf("lowered onto Collection.RunColumnAnalyticalQuery (%s)", req.Kind))
	return true
}

func unwrapColumnSidecarStringField(e *Expr) (path string, coalescedEmpty bool, ok bool) {
	if e == nil {
		return "", false, false
	}
	switch e.Kind {
	case ExprFieldRef:
		return e.Path, false, true
	case ExprFunc:
		switch strings.ToUpper(e.FuncName) {
		case "CAST":
			if len(e.Args) == 2 && e.Args[1] != nil && e.Args[1].Kind == ExprLiteral &&
				e.Args[1].Lit.Kind == KindString && strings.EqualFold(e.Args[1].Lit.AsString(), "TEXT") {
				return unwrapColumnSidecarStringField(e.Args[0])
			}
		case "COALESCE":
			if len(e.Args) == 2 && e.Args[1] != nil && e.Args[1].Kind == ExprLiteral &&
				e.Args[1].Lit.Kind == KindString && e.Args[1].Lit.AsString() == "" {
				p, _, ok := unwrapColumnSidecarStringField(e.Args[0])
				return p, true, ok
			}
		}
	}
	return "", false, false
}

func unwrapColumnSidecarInt64Field(e *Expr) (path string, ok bool) {
	if e == nil {
		return "", false
	}
	switch e.Kind {
	case ExprFieldRef:
		return e.Path, true
	case ExprFunc:
		switch strings.ToUpper(e.FuncName) {
		case "FROMUNIXTIMESTAMP64MICRO", "FROM_UNIX_TIMESTAMP64_MICRO":
			if len(e.Args) == 1 && e.Args[0] != nil && e.Args[0].Kind == ExprFieldRef {
				return e.Args[0].Path, true
			}
		}
	}
	return "", false
}

func extractColumnSidecarConstraints(e *Expr, params []Value) (constraints []fieldConstraint, hasResidual bool) {
	if e == nil {
		return nil, false
	}
	if e.Kind == ExprBinary {
		if e.BinOp == OpAnd {
			lc, lr := extractColumnSidecarConstraints(e.Left, params)
			rc, rr := extractColumnSidecarConstraints(e.Right, params)
			return append(lc, rc...), lr || rr
		}
		if e.BinOp == OpNeq {
			if e.Left != nil && e.Left.Kind == ExprFieldRef && !isMetadataField(e.Left.Path) {
				if v, ok := resolveLiteralOrParam(e.Right, params); ok && v.Kind == KindString && v.AsString() == "" {
					return []fieldConstraint{{field: e.Left.Path, op: OpNeq, val: v}}, false
				}
			}
			if e.Right != nil && e.Right.Kind == ExprFieldRef && !isMetadataField(e.Right.Path) {
				if v, ok := resolveLiteralOrParam(e.Left, params); ok && v.Kind == KindString && v.AsString() == "" {
					return []fieldConstraint{{field: e.Right.Path, op: OpNeq, val: v}}, false
				}
			}
		}
	}
	return extractConjunctiveConstraints(e, params)
}

func exprIsInt64Literal(e *Expr, want int64) bool {
	return e != nil && e.Kind == ExprLiteral && e.Lit.Kind == KindInt64 && e.Lit.I64 == want
}

func matchColumnSidecarWholeDiv(e *Expr, divisor int64) (path string, ok bool) {
	if e == nil || e.Kind != ExprFunc {
		return "", false
	}
	switch strings.ToUpper(e.FuncName) {
	case "FLOOR":
		if len(e.Args) == 1 && e.Args[0] != nil && e.Args[0].Kind == ExprBinary && e.Args[0].BinOp == OpDiv &&
			exprIsInt64Literal(e.Args[0].Right, divisor) &&
			e.Args[0].Left != nil && e.Args[0].Left.Kind == ExprFieldRef {
			return e.Args[0].Left.Path, true
		}
	case "DIV", "INTDIV":
		if len(e.Args) == 2 && e.Args[0] != nil && e.Args[0].Kind == ExprFieldRef && exprIsInt64Literal(e.Args[1], divisor) {
			return e.Args[0].Path, true
		}
	}
	return "", false
}

func matchColumnSidecarMod(e *Expr, modulus int64) (*Expr, bool) {
	if e == nil {
		return nil, false
	}
	if e.Kind == ExprBinary && e.BinOp == OpMod && exprIsInt64Literal(e.Right, modulus) {
		return e.Left, true
	}
	if e.Kind == ExprFunc && strings.EqualFold(e.FuncName, "MOD") && len(e.Args) == 2 && exprIsInt64Literal(e.Args[1], modulus) {
		return e.Args[0], true
	}
	return nil, false
}

func matchColumnSidecarHourExpr(e *Expr) (path string, ok bool) {
	if e == nil {
		return "", false
	}
	if e.Kind == ExprFunc {
		switch strings.ToUpper(e.FuncName) {
		case "TOHOUR", "TO_HOUR":
			if len(e.Args) == 1 && e.Args[0] != nil && e.Args[0].Kind == ExprFunc {
				fn := strings.ToUpper(e.Args[0].FuncName)
				if (fn == "FROMUNIXTIMESTAMP64MICRO" || fn == "FROM_UNIX_TIMESTAMP64_MICRO") &&
					len(e.Args[0].Args) == 1 && e.Args[0].Args[0] != nil && e.Args[0].Args[0].Kind == ExprFieldRef {
					return e.Args[0].Args[0].Path, true
				}
			}
		case "EXTRACT":
			if len(e.Args) == 2 && e.Args[0] != nil && e.Args[0].Kind == ExprLiteral &&
				e.Args[0].Lit.Kind == KindString && strings.EqualFold(strings.TrimSpace(e.Args[0].Lit.AsString()), "hour") {
				if e.Args[1] != nil && e.Args[1].Kind == ExprFunc {
					fn := strings.ToUpper(e.Args[1].FuncName)
					if (fn == "FROMUNIXTIMESTAMP64MICRO" || fn == "FROM_UNIX_TIMESTAMP64_MICRO") &&
						len(e.Args[1].Args) == 1 && e.Args[1].Args[0] != nil && e.Args[1].Args[0].Kind == ExprFieldRef {
						return e.Args[1].Args[0].Path, true
					}
				}
			}
		}
	}
	// Whole-hour integer division modulo 24: FLOOR(time_us / 3600000000) % 24 or intDiv(time_us, 3600000000) % 24.
	// Deliberately rejects bare (time_us / 3600000000) % 24 because OpDiv is floating-point.
	if lhs, ok := matchColumnSidecarMod(e, 24); ok {
		if lhs != nil && lhs.Kind == ExprBinary && lhs.BinOp == OpAdd && exprIsInt64Literal(lhs.Right, 24) {
			if inner, ok2 := matchColumnSidecarMod(lhs.Left, 24); ok2 {
				return matchColumnSidecarWholeDiv(inner, 3_600_000_000)
			}
		}
		return matchColumnSidecarWholeDiv(lhs, 3_600_000_000)
	}
	return "", false
}

func matchColumnSidecarSecondOfDayExpr(e *Expr) (path string, ok bool) {
	if e == nil {
		return "", false
	}
	lhs, ok := matchColumnSidecarMod(e, 86400)
	if !ok || lhs == nil {
		return "", false
	}
	// Optional non-negative wrap: (((whole_sec % 86400) + 86400) % 86400)
	if lhs.Kind == ExprBinary && lhs.BinOp == OpAdd && exprIsInt64Literal(lhs.Right, 86400) {
		return matchColumnSidecarSecondOfDayExpr(lhs.Left)
	}
	// Whole-second forms: FLOOR(time_us / 1000000), intDiv(time_us, 1000000), DIV(time_us, 1000000),
	// or toUnixTimestamp(fromUnixTimestamp64Micro(time_us)).
	// Deliberately rejects bare (time_us / 1000000) % 86400 because OpDiv is floating-point.
	if p, ok := matchColumnSidecarWholeDiv(lhs, 1_000_000); ok {
		return p, true
	}
	if lhs.Kind == ExprFunc {
		switch strings.ToUpper(lhs.FuncName) {
		case "TOUNIXTIMESTAMP", "TO_UNIX_TIMESTAMP":
			if len(lhs.Args) == 1 && lhs.Args[0] != nil && lhs.Args[0].Kind == ExprFunc {
				inner := strings.ToUpper(lhs.Args[0].FuncName)
				if (inner == "FROMUNIXTIMESTAMP64MICRO" || inner == "FROM_UNIX_TIMESTAMP64_MICRO") &&
					len(lhs.Args[0].Args) == 1 && lhs.Args[0].Args[0] != nil && lhs.Args[0].Args[0].Kind == ExprFieldRef {
					return lhs.Args[0].Args[0].Path, true
				}
			}
		}
	}
	return "", false
}

func matchColumnSidecarSecondOfDaySquareExpr(e *Expr) (path string, ok bool) {
	if e == nil {
		return "", false
	}
	switch e.Kind {
	case ExprBinary:
		if e.BinOp == OpMul {
			p1, ok1 := matchColumnSidecarSecondOfDayExpr(e.Left)
			p2, ok2 := matchColumnSidecarSecondOfDayExpr(e.Right)
			if ok1 && ok2 && p1 == p2 {
				return p1, true
			}
		}
	case ExprFunc:
		switch strings.ToUpper(e.FuncName) {
		case "POWER", "POW":
			if len(e.Args) == 2 && (exprIsInt64Literal(e.Args[1], 2) ||
				(e.Args[1] != nil && e.Args[1].Kind == ExprLiteral && e.Args[1].Lit.Kind == KindFloat64 && e.Args[1].Lit.F64 == 2.0)) {
				return matchColumnSidecarSecondOfDayExpr(e.Args[0])
			}
		}
	}
	return "", false
}

func matchColumnSidecarSpanExpr(e *Expr, minName, maxName string) bool {
	if e == nil {
		return false
	}
	if e.Kind == ExprBinary && e.BinOp == OpSub &&
		e.Left != nil && e.Left.Kind == ExprFieldRef && e.Left.Path == maxName &&
		e.Right != nil && e.Right.Kind == ExprFieldRef && e.Right.Path == minName {
		return true
	}
	if e.Kind == ExprFunc {
		fn := strings.ToUpper(e.FuncName)
		if (fn == "DATE_DIFF" || fn == "DATEDIFF") && len(e.Args) == 3 &&
			e.Args[0] != nil && e.Args[0].Kind == ExprLiteral && e.Args[0].Lit.Kind == KindString &&
			e.Args[1] != nil && e.Args[1].Kind == ExprFieldRef && e.Args[1].Path == minName &&
			e.Args[2] != nil && e.Args[2].Kind == ExprFieldRef && e.Args[2].Path == maxName {
			switch strings.ToLower(strings.TrimSpace(e.Args[0].Lit.AsString())) {
			case "microsecond", "microseconds", "us",
				"millisecond", "milliseconds", "ms",
				"second", "seconds", "s",
				"minute", "minutes",
				"hour", "hours",
				"day", "days":
				return true
			}
		}
	}
	return false
}

func exprOnlyUsesSpanPair(e *Expr, minName, maxName string) bool {
	if e == nil {
		return true
	}
	if matchColumnSidecarSpanExpr(e, minName, maxName) {
		return true
	}
	switch e.Kind {
	case ExprLiteral:
		return true
	case ExprFieldRef:
		return e.Path != minName && e.Path != maxName
	case ExprBinary:
		return exprOnlyUsesSpanPair(e.Left, minName, maxName) && exprOnlyUsesSpanPair(e.Right, minName, maxName)
	case ExprUnary, ExprInList, ExprLike, ExprRegex:
		return exprOnlyUsesSpanPair(e.Child, minName, maxName)
	case ExprFunc:
		for _, a := range e.Args {
			if !exprOnlyUsesSpanPair(a, minName, maxName) {
				return false
			}
		}
		return true
	default:
		// Fail closed on any other expression kind so MIN/MAX references cannot
		// bypass the span-only check.
		return false
	}
}

func matchColumnAggregateMetadataName(meta collections.CollectionMeta, req collections.ColumnPhysicalQueryRequest) string {
	var aggregates []collections.ColumnAggregateMetadata
	if meta.Options.ColumnSidecars != nil && len(meta.Options.ColumnSidecars.AggregateMetadata) > 0 {
		aggregates = meta.Options.ColumnSidecars.AggregateMetadata
	} else {
		raw, err := json.Marshal(meta.Options)
		if err != nil {
			return ""
		}
		var env struct {
			Typed struct {
				AggregateMetadata []collections.ColumnAggregateMetadata `json:"aggregate_metadata"`
			} `json:"column_store"`
		}
		if err := json.Unmarshal(raw, &env); err != nil {
			return ""
		}
		aggregates = env.Typed.AggregateMetadata
	}
	if len(aggregates) == 0 {
		return ""
	}
	for _, agg := range aggregates {
		if agg.Name == "" || agg.GroupColumn != req.GroupColumn || agg.Column != req.ValueColumn {
			continue
		}
		kindMatch := false
		switch req.Kind {
		case collections.ColumnPhysicalQueryGroupCount:
			kindMatch = agg.Kind == collections.ColumnAggregateCount
		case collections.ColumnPhysicalQueryGroupHourCount:
			kindMatch = agg.Kind == collections.ColumnAggregateGroupHourCount
		case collections.ColumnPhysicalQueryGroupMinInt64:
			kindMatch = agg.Kind == collections.ColumnAggregateMin
		case collections.ColumnPhysicalQueryGroupMaxInt64:
			kindMatch = agg.Kind == collections.ColumnAggregateMax
		case collections.ColumnPhysicalQueryGroupInt64Span:
			kindMatch = agg.Kind == collections.ColumnAggregateMin || agg.Kind == collections.ColumnAggregateMax
		}
		if !kindMatch {
			continue
		}
		if columnSidecarPredicatesEqual(agg.Predicates, req.Predicates) {
			return agg.Name
		}
	}
	return ""
}

func columnSidecarPredicatesEqual(a, b []collections.ColumnPhysicalQueryPredicate) bool {
	if len(a) != len(b) {
		return false
	}
	used := make([]bool, len(b))
	for _, pa := range a {
		ka := pa.Kind
		if ka == "" {
			ka = collections.ColumnPhysicalQueryPredicateEqual
		}
		matched := false
		for j, pb := range b {
			if used[j] || pa.Column != pb.Column {
				continue
			}
			kb := pb.Kind
			if kb == "" {
				kb = collections.ColumnPhysicalQueryPredicateEqual
			}
			if ka != kb {
				continue
			}
			if ka == collections.ColumnPhysicalQueryPredicateEqual {
				if pa.Value != pb.Value {
					continue
				}
			} else {
				if len(pa.Values) != len(pb.Values) {
					continue
				}
				setA := make(map[string]struct{}, len(pa.Values))
				for _, v := range pa.Values {
					setA[v] = struct{}{}
				}
				same := true
				for _, v := range pb.Values {
					if _, ok := setA[v]; !ok {
						same = false
						break
					}
				}
				if !same {
					continue
				}
			}
			used[j] = true
			matched = true
			break
		}
		if !matched {
			return false
		}
	}
	return true
}

// --- Route 5b: General Projected Columnar Scan over typedcolumn parts ---

func (cp *CompiledPlan) resolveColumnarFields(meta collections.CollectionMeta) ([]string, bool) {
	plan := cp.plan
	if cp.needsFullDoc || plan.Unnest != nil || plan.Lookup != nil {
		return nil, false
	}
	layout, err := collections.ResolveTypedStorageLayout(meta)
	if err != nil || !layout.Enabled || len(layout.Fields) == 0 {
		return nil, false
	}
	fieldByPath := make(map[string]collections.TypedStorageField, len(layout.Fields))
	for _, f := range layout.Fields {
		key := f.Path
		if key == "" {
			key = f.Name
		}
		if key != "" {
			fieldByPath[key] = f
		}
	}
	colFields := make([]string, len(cp.projectedFields))
	for i, path := range cp.projectedFields {
		if isMetadataField(path) {
			return nil, false
		}
		f, ok := fieldByPath[path]
		if !ok || f.Owner != collections.TypedStorageOwnerColumnPart || !collections.ColumnarProjectedScanSupportsType(f.ValueType) {
			return nil, false
		}
		name := f.Name
		if name == "" {
			name = f.Path
		}
		colFields[i] = name
	}
	// Do not route when expressions reference _id or _score metadata directly.
	if exprReferencesMetadata(plan.Filter) || exprReferencesMetadata(plan.Having) {
		return nil, false
	}
	for _, pp := range plan.PreProject {
		if exprReferencesMetadata(pp.Expr) {
			return nil, false
		}
	}
	for _, pp := range plan.PostProject {
		if exprReferencesMetadata(pp.Expr) {
			return nil, false
		}
	}
	for _, ob := range plan.OrderBy {
		if isMetadataField(ob.Field) || exprReferencesMetadata(ob.Expr) {
			return nil, false
		}
	}
	if plan.GroupBy != nil {
		for _, k := range plan.GroupBy.Keys {
			if exprReferencesMetadata(k.Expr) {
				return nil, false
			}
		}
		for _, a := range plan.GroupBy.Aggs {
			if exprReferencesMetadata(a.Expr) {
				return nil, false
			}
		}
	}
	return colFields, true
}

func (cp *CompiledPlan) tryPlanColumnarScan(meta collections.CollectionMeta) bool {
	colFields, ok := cp.resolveColumnarFields(meta)
	if !ok {
		return false
	}
	cp.columnarFields = colFields
	cp.explain.Route = RouteColumnarScan
	cp.explain.Notes = append(cp.explain.Notes, fmt.Sprintf("lowered onto Collection.ScanProjectedColumnsParallel (%d columns)", len(colFields)))
	cp.tryPlanColumnarLateTopN(meta)
	return true
}

func exprReferencesMetadata(e *Expr) bool {
	if e == nil {
		return false
	}
	if e.Kind == ExprFieldRef && isMetadataField(e.Path) {
		return true
	}
	if e.Kind == ExprFunc && strings.EqualFold(e.FuncName, "meta") {
		return true
	}
	if exprReferencesMetadata(e.Left) || exprReferencesMetadata(e.Right) || exprReferencesMetadata(e.Child) {
		return true
	}
	for _, a := range e.Args {
		if exprReferencesMetadata(a) {
			return true
		}
	}
	return false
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

	// Secondary indexes store document fields rather than primary record metadata
	// (_id, _score, _doc). Decline value-returning covering plans referencing
	// metadata fields so grouping/MIN/MAX/DISTINCT stay faithful to record metadata.
	if wantTargetField != "" && isMetadataField(wantTargetField) {
		return false
	}
	for _, gf := range wantGroupFields {
		if isMetadataField(gf) {
			return false
		}
	}

	// On DocumentFormatBSON collections, BSONOrderedV2 orders DateTime/ObjectID/
	// Decimal128 by BSON type tag whereas TreeDB/query maps DateTime -> KindInt64
	// and ObjectID/Decimal128 -> KindNull. Restrict BSON covering lowering to
	// COUNT(*) so value ordering and bucket grouping stay 100% equivalent to scan.
	if strings.EqualFold(string(meta.Options.DocumentFormat), string(collections.DocumentFormatBSON)) &&
		wantKind != collections.CoveringIndexQueryCount {
		return false
	}
	// When a tight custom MaxMemoryBytes budget is configured, stream DISTINCT and
	// GROUP BY through the memory-bounded scan/group-table executor rather than
	// materializing all index groups upfront in RunCoveringIndexQuery.
	if (wantKind == collections.CoveringIndexQueryDistinct || wantKind == collections.CoveringIndexQueryGroupBy) &&
		cp.opts.MaxMemoryBytes > 0 && cp.opts.MaxMemoryBytes < DefaultMaxMemoryBytes {
		return false
	}

	// Search for a non-sparse, non-partial, non-multikey BSONOrderedV2 or safe
	// single-field typed index (Int64/Double/Bool/String) that covers this query.
	for _, idx := range meta.Indexes {
		if idx.Sparse || idx.PartialFilter != nil || idx.MultiKey || meta.Options.AllowArrayValuesInIndex {
			continue
		}
		isTypedSingleField := idx.ValueType == collections.IndexValueInt64 ||
			idx.ValueType == collections.IndexValueDouble ||
			idx.ValueType == collections.IndexValueBool ||
			idx.ValueType == collections.IndexValueString
		if idx.ValueType != collections.IndexValueBSONOrderedV2 && !isTypedSingleField {
			continue
		}
		comps := indexComponentFields(idx)
		if len(comps) == 0 {
			continue
		}
		if isTypedSingleField {
			if len(comps) != 1 || (len(idx.Components) == 1 && idx.Components[0].Direction < 0) {
				continue
			}
		}

		// Match filter constraints against leading components of idx.
		var prefix []any
		lower := collections.IndexRangeBound{Unbounded: true}
		upper := collections.IndexRangeBound{Unbounded: true}
		matchedFields := make(map[string]bool)
		var pushed []string
		validFilter := true
		typedFilterEqOnly := false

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
				if !valueCompatibleForIndexEquality(idx.ValueType, meta.Options.DocumentFormat, c.val) {
					validFilter = false
					break
				}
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
				vAny := ValueToAny(*eqVal)
				if isTypedSingleField {
					lower = collections.IndexRangeBound{Value: vAny, Inclusive: true}
					upper = collections.IndexRangeBound{Value: vAny, Inclusive: true}
					typedFilterEqOnly = true
				} else {
					prefix = append(prefix, vAny)
				}
				matchedFields[f] = true
				pushed = append(pushed, fmt.Sprintf("%s == %v", f, vAny))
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

		allowPartialOrSparse := false
		if isTypedSingleField {
			f := comps[0]
			hasMatchingRowCol, isNonNullRowCol := collections.RowSchemaTypedIndexColumnInfo(meta, f, idx.ValueType)
			hasFilterOnField := matchedFields[f]
			if meta.Options.RowSchema != nil {
				if !hasMatchingRowCol {
					continue
				}
				if isNonNullRowCol {
					if wantKind == collections.CoveringIndexQueryCount && !hasFilterOnField {
						allowPartialOrSparse = true
					}
				} else {
					// Nullable RowSchema column: MIN/MAX ignore NULLs; COUNT/DISTINCT/GROUP BY
					// require a filter that strictly excludes NULLs on this field.
					filterExcludesNull := hasFilterOnField && (cp.opts.NullSemantics == NullSemanticsSQL || typedFilterEqOnly)
					switch wantKind {
					case collections.CoveringIndexQueryMin, collections.CoveringIndexQueryMax:
						if hasFilterOnField && !filterExcludesNull {
							continue
						}
					default:
						if !filterExcludesNull {
							continue
						}
					}
				}
			} else {
				// Schemaless collection: guard against Extended JSON numeric wrapper objects
				// (e.g. {"$numberLong":"1"}) normalized by IndexValueInt64/Double, TD1D bytes
				// in IndexValueString, and int64>2^53 rounding in IndexValueDouble; require
				// equality filter so NULL, missing, and wrong-type rows are strictly excluded.
				if idx.ValueType == collections.IndexValueDouble || idx.ValueType == collections.IndexValueInt64 {
					continue
				}
				if idx.ValueType == collections.IndexValueString &&
					meta.Options.DocumentFormat != collections.DocumentFormatJSON {
					continue
				}
				if !typedFilterEqOnly {
					continue
				}
			}
		}

		req := collections.CoveringIndexQueryRequest{
			IndexName:            idx.Name,
			Kind:                 wantKind,
			Prefix:               prefix,
			Lower:                lower,
			Upper:                upper,
			TargetComponent:      -1,
			AllowPartialOrSparse: allowPartialOrSparse,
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

		// Do not push Limit into CoveringIndexQueryDistinct/GroupBy: BSONOrderedV2
		// distinguishes Missing from Null entries, which must be merged into one
		// bucket before Offset/Limit applies in finalization.

		targetSlotIdx := -1
		if wantKind == collections.CoveringIndexQueryDistinct {
			targetSlotIdx = cp.slotIndex[wantTargetField]
		}

		numericKindForField := func(field string) coveringNumericSchemaKind {
			if field == "" || cp.col == nil {
				return coveringNumericUnknown
			}
			meta := cp.col.Meta()
			if rs := meta.Options.RowSchema; rs != nil {
				for _, c := range rs.Columns {
					if c.Name == field {
						switch c.Type {
						case collections.RowColUint64:
							return coveringNumericUint64
						case collections.RowColFloat64:
							return coveringNumericFloat64
						}
					}
				}
				return coveringNumericUnknown
			}
			return coveringNumericUnknown
		}
		var groupNumericKinds []coveringNumericSchemaKind
		if len(wantGroupFields) > 0 {
			groupNumericKinds = make([]coveringNumericSchemaKind, len(wantGroupFields))
			for i, gf := range wantGroupFields {
				groupNumericKinds[i] = numericKindForField(gf)
			}
		}

		cp.coveringReq = &req
		cp.coveringPlan = &coveringLoweringInfo{
			kind:              wantKind,
			keyCount:          len(wantGroupFields),
			aggOps:            wantAggOps,
			distinctCol:       wantDistinctCol,
			targetSlotIdx:     targetSlotIdx,
			targetNumericKind: numericKindForField(wantTargetField),
			groupNumericKinds: groupNumericKinds,
			aggNumericKind:    numericKindForField(wantTargetField),
		}
		cp.explain.Route = RouteCoveringIndex
		cp.explain.SelectedIndexes = []string{idx.Name}
		cp.explain.PushedPredicates = pushed
		cp.explain.Notes = append(cp.explain.Notes, fmt.Sprintf("lowered onto Collection.RunCoveringIndexQuery (%s, PrimaryDocsRead=0)", wantKind))
		return true
	}

	return false
}

// --- Route 5b: Primary Key (_id) Bounded Range Scan ---

func (cp *CompiledPlan) tryPlanPrimaryKeyRange() bool {
	plan := cp.plan
	if plan.Filter == nil || plan.Unnest != nil {
		return false
	}
	// In MongoDB semantics, "_id" resolves to the document field rather than strictly
	// primary-key record metadata bytes; fall back cleanly.
	if cp.opts.NullSemantics == NullSemanticsMongo {
		return false
	}
	spec, pushed, ok := extractPKRangeSpec(plan.Filter, cp.opts.Params)
	if !ok {
		return false
	}

	if len(plan.OrderBy) == 0 {
		spec.orderSatisfied = true
	} else if len(plan.OrderBy) == 1 && !cp.hasGroupBy && len(cp.orderBy) == 1 {
		ce := cp.orderBy[0].expr
		if ce != nil && ce.kind == ExprFieldRef && ce.slotIdx == specialSlotID && len(ce.subPath) == 0 {
			spec.orderSatisfied = true
			spec.reverse = cp.orderBy[0].desc
		}
	}

	cp.pkRange = &spec
	cp.explain.Route = RoutePrimaryKeyRange
	cp.explain.PushedPredicates = pushed
	if spec.reverse {
		cp.explain.Notes = append(cp.explain.Notes, "lowered onto Collection.ScanBorrowedDocumentsRangeFunc (reverse)")
	} else {
		cp.explain.Notes = append(cp.explain.Notes, "lowered onto Collection.ScanBorrowedDocumentsRangeFunc")
	}
	return true
}

func extractPKRangeSpec(filter *Expr, params []Value) (pkRangeSpec, []string, bool) {
	var spec pkRangeSpec
	var pushed []string

	tightenLower := func(b []byte, inc bool) {
		if !spec.hasStart {
			spec.start = bytes.Clone(b)
			spec.hasStart = true
			spec.startInclusive = inc
			return
		}
		cmp := bytes.Compare(b, spec.start)
		if cmp > 0 {
			spec.start = bytes.Clone(b)
			spec.startInclusive = inc
		} else if cmp == 0 && !inc {
			spec.startInclusive = false
		}
	}
	tightenUpper := func(b []byte, inc bool) {
		if !spec.hasEnd {
			spec.end = bytes.Clone(b)
			spec.hasEnd = true
			spec.endInclusive = inc
			return
		}
		cmp := bytes.Compare(b, spec.end)
		if cmp < 0 {
			spec.end = bytes.Clone(b)
			spec.endInclusive = inc
		} else if cmp == 0 && !inc {
			spec.endInclusive = false
		}
	}

	var walk func(e *Expr)
	walk = func(e *Expr) {
		if e == nil {
			return
		}
		if e.Kind == ExprBinary && e.BinOp == OpAnd {
			walk(e.Left)
			walk(e.Right)
			return
		}
		if e.Kind == ExprBinary {
			switch e.BinOp {
			case OpEq, OpLt, OpLte, OpGt, OpGte:
				var op BinaryOp
				var val Value
				matched := false
				if e.Left != nil && e.Left.Kind == ExprFieldRef && e.Left.Path == "_id" {
					if v, ok := resolveLiteralOrParam(e.Right, params); ok {
						op = e.BinOp
						val = v
						matched = true
					}
				} else if e.Right != nil && e.Right.Kind == ExprFieldRef && e.Right.Path == "_id" {
					if v, ok := resolveLiteralOrParam(e.Left, params); ok {
						op = flipComparisonOp(e.BinOp)
						val = v
						matched = true
					}
				}
				// specialSlotID evaluates to KindString (rank 3). Only KindString literals
				// compare byte-lexicographically against primary keys.
				if matched && val.Kind == KindString {
					switch op {
					case OpEq:
						tightenLower(val.Bytes, true)
						tightenUpper(val.Bytes, true)
						pushed = append(pushed, fmt.Sprintf("_id == %q", string(val.Bytes)))
					case OpGt:
						tightenLower(val.Bytes, false)
						pushed = append(pushed, fmt.Sprintf("_id > %q", string(val.Bytes)))
					case OpGte:
						tightenLower(val.Bytes, true)
						pushed = append(pushed, fmt.Sprintf("_id >= %q", string(val.Bytes)))
					case OpLt:
						tightenUpper(val.Bytes, false)
						pushed = append(pushed, fmt.Sprintf("_id < %q", string(val.Bytes)))
					case OpLte:
						tightenUpper(val.Bytes, true)
						pushed = append(pushed, fmt.Sprintf("_id <= %q", string(val.Bytes)))
					}
					return
				}
			}
		}
		spec.residualFilter = true
	}
	walk(filter)

	if !spec.hasStart && !spec.hasEnd {
		return pkRangeSpec{}, nil, false
	}
	if spec.hasEnd && !spec.endInclusive && len(spec.end) == 0 {
		spec.empty = true
	}
	if spec.hasStart && spec.hasEnd {
		cmp := bytes.Compare(spec.start, spec.end)
		if cmp > 0 || (cmp == 0 && (!spec.startInclusive || !spec.endInclusive)) {
			spec.empty = true
		}
	}
	return spec, pushed, true
}

// --- Route 6: Late-Materialized Top-N ---

func (cp *CompiledPlan) tryPlanLateMaterializedTopN(meta collections.CollectionMeta) bool {
	plan := cp.plan
	if plan.GroupBy != nil || plan.Unnest != nil || plan.Lookup != nil || plan.Distinct || len(plan.PreProject) > 0 {
		return false
	}
	if len(plan.OrderBy) == 0 || plan.Limit <= 0 || plan.Offset < 0 || plan.Offset > math.MaxInt-plan.Limit {
		return false
	}
	if cp.opts.NullSemantics == NullSemanticsMongo && exprRefsFieldName(plan.Filter, "_id") {
		return false
	}

	postProjectRawExpr := make(map[string]*Expr, len(cp.postProject))
	for i, p := range cp.postProject {
		postProjectRawExpr[p.name] = plan.PostProject[i].Expr
	}

	orderExprs := make([]*Expr, len(plan.OrderBy))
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
		orderExprs[i] = Field(field)
	}

	// Build minimal Phase-1 projection list: ONLY fields referenced by Filter + OrderBy,
	// eliding top-level BSON fields evaluated directly against raw BSON documents.
	var scanFields []string
	scanSlots := make(map[string]int, len(orderExprs)+4)
	addScanSlot := func(path string) {
		if isMetadataField(path) || path == "" {
			return
		}
		if _, ok := scanSlots[path]; ok {
			return
		}
		scanSlots[path] = len(scanFields)
		scanFields = append(scanFields, path)
	}
	isBSON := isBSONDocFormat(cp.col.StorageLayoutSummary().DocumentFormat)
	var discoverScanFields func(e *Expr)
	discoverScanFields = func(e *Expr) {
		if e == nil {
			return
		}
		switch e.Kind {
		case ExprFieldRef:
			addScanSlot(e.Path)
		case ExprBinary:
			discoverScanFields(e.Left)
			discoverScanFields(e.Right)
		case ExprUnary, ExprInList, ExprLike:
			discoverScanFields(e.Child)
		case ExprRegex:
			if isBSON && mongoRegexUsesRawBSON(e) && e.Child != nil && e.Child.Kind == ExprFieldRef && isMongoRawTargetField(e.Child.Path) {
				return
			}
			discoverScanFields(e.Child)
		case ExprFunc:
			if isBSON && len(e.Args) >= 2 && e.Args[0] != nil && e.Args[0].Kind == ExprFieldRef && isMongoRawTargetField(e.Args[0].Path) {
				if mongoTypeGuaranteedRawBSON(e, cp.opts.Params) {
					discoverScanFields(e.Args[1])
					return
				}
				if mongoModUsesRawBSON(e) {
					for _, a := range e.Args[1:] {
						discoverScanFields(a)
					}
					return
				}
				if mongoAllUsesRawBSON(e) {
					discoverScanFields(e.Args[1])
					return
				}
				if mongoElemMatchUsesRawBSON(e, cp.opts.Params) {
					return
				}
			}
			if isMongoElemMatchFuncName(e.FuncName) {
				if len(e.Args) > 0 {
					discoverScanFields(e.Args[0])
				}
				return
			}
			for _, a := range e.Args {
				discoverScanFields(a)
			}
		}
	}
	discoverScanFields(plan.Filter)
	for _, oe := range orderExprs {
		discoverScanFields(oe)
	}
	resolveScanSlot := func(path string) int {
		if isMetadataField(path) {
			return -100
		}
		if idx, ok := scanSlots[path]; ok {
			return idx
		}
		return -100
	}

	var filterExpr *CompiledExpr
	if plan.Filter != nil {
		var err error
		filterExpr, err = CompileExpr(plan.Filter, resolveScanSlot, cp.opts.Params)
		if err != nil {
			return false
		}
	}

	compiledOrders := make([]compiledOrderBy, len(plan.OrderBy))
	for i, ob := range plan.OrderBy {
		ce, err := CompileExpr(orderExprs[i], resolveScanSlot, cp.opts.Params)
		if err != nil {
			return false
		}
		compiledOrders[i] = compiledOrderBy{
			expr:      ce,
			desc:      ob.Desc,
			nullsLast: ob.NullsLast,
		}
	}

	cp.lateMatScanFields = scanFields
	cp.lateMatFilter = filterExpr
	cp.lateMatOrderBy = compiledOrders
	if len(cp.indexPreds) == 0 && len(scanFields) > 0 && !cp.scanNeedsRawDoc && !exprReferencesMetadata(plan.Filter) {
		if layout, err := collections.ResolveTypedStorageLayout(meta); err == nil && layout.Enabled && len(layout.Fields) > 0 {
			fieldByPath := make(map[string]collections.TypedStorageField, len(layout.Fields))
			for _, f := range layout.Fields {
				key := f.Path
				if key == "" {
					key = f.Name
				}
				if key != "" {
					fieldByPath[key] = f
				}
			}
			colCols := make([]string, len(scanFields))
			allCovered := true
			for i, path := range scanFields {
				f, ok := fieldByPath[path]
				if !ok || f.Owner != collections.TypedStorageOwnerColumnPart || !collections.ColumnarProjectedScanSupportsType(f.ValueType) {
					allCovered = false
					break
				}
				name := f.Name
				if name == "" {
					name = f.Path
				}
				colCols[i] = name
			}
			if allCovered {
				cp.lateMatColumnarCols = colCols
				if fastPreds, ok := compileColumnarFastFilter(filterExpr); ok {
					cp.lateMatColumnarFastFilter = fastPreds
				}
			}
		}
	}
	cp.explain.Route = RouteLateMaterializedTopN
	cp.explain.Notes = append(cp.explain.Notes, fmt.Sprintf("two-phase late-materialized Top-N (Limit=%d, scanFields=%d)", plan.Limit, len(scanFields)))
	return true
}

func exprRefsFieldName(e *Expr, name string) bool {
	if e == nil {
		return false
	}
	if e.Kind == ExprFieldRef && e.Path == name {
		return true
	}
	if exprRefsFieldName(e.Left, name) || exprRefsFieldName(e.Right, name) || exprRefsFieldName(e.Child, name) {
		return true
	}
	if e.Kind == ExprFunc && isMongoElemMatchFuncName(e.FuncName) {
		return len(e.Args) > 0 && exprRefsFieldName(e.Args[0], name)
	}
	for _, a := range e.Args {
		if exprRefsFieldName(a, name) {
			return true
		}
	}
	return false
}
