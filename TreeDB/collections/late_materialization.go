package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sort"
	"strings"
	"sync/atomic"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/tree"
)

const (
	LateMaterializationRouteIndexOrderEarlyStop = "index_order_early_stop"
	LateMaterializationRouteIndexedLateTopN     = "indexed_late_topn"
	LateMaterializationRouteParallelScanTopN    = "parallel_scan_late_topn"
)

// SortSpec specifies one sort key for late-materialized queries.
type SortSpec struct {
	Field     string
	Desc      bool
	NullsLast bool
}

// ScalarFilterOp selects the predicate operator for a ScalarFilterLeaf.
type ScalarFilterOp uint8

const (
	ScalarFilterOpInvalid ScalarFilterOp = iota
	ScalarFilterOpEq
	ScalarFilterOpNe
	ScalarFilterOpGt
	ScalarFilterOpGte
	ScalarFilterOpLt
	ScalarFilterOpLte
	ScalarFilterOpIn
	ScalarFilterOpExists
	ScalarFilterOpPrefix
)

// ScalarNull constructs a ProjectedScalar representing JSON null.
func ScalarNull() ProjectedScalar { return ProjectedScalar{Kind: ProjectedScalarNull} }

// ScalarBool constructs a ProjectedScalar representing a boolean.
func ScalarBool(v bool) ProjectedScalar { return ProjectedScalar{Kind: ProjectedScalarBool, Bool: v} }

// ScalarInt64 constructs a ProjectedScalar representing an int64.
func ScalarInt64(v int64) ProjectedScalar {
	return ProjectedScalar{Kind: ProjectedScalarInt64, Int64: v}
}

// ScalarUint64 constructs a ProjectedScalar representing a uint64.
func ScalarUint64(v uint64) ProjectedScalar {
	return ProjectedScalar{Kind: ProjectedScalarUint64, Uint64: v}
}

// ScalarFloat64 constructs a ProjectedScalar representing a float64.
func ScalarFloat64(v float64) ProjectedScalar {
	return ProjectedScalar{Kind: ProjectedScalarFloat64, Float64: v}
}

// ScalarString constructs a ProjectedScalar representing a UTF-8 string.
func ScalarString(v string) ProjectedScalar {
	return ProjectedScalar{Kind: ProjectedScalarString, Bytes: []byte(v)}
}

// ScalarBytes constructs a ProjectedScalar representing raw binary bytes.
func ScalarBytes(v []byte) ProjectedScalar {
	return ProjectedScalar{Kind: ProjectedScalarBytes, Bytes: v}
}

// ScalarFilterLeaf is a value-typed scalar predicate evaluated directly on
// []ProjectedScalar with zero heap allocations per row.
type ScalarFilterLeaf struct {
	Field  string
	Op     ScalarFilterOp
	Value  ProjectedScalar
	Values []ProjectedScalar
}

// ScalarFilterExpr is a boolean expression tree over ScalarFilterLeaf predicates.
type ScalarFilterExpr struct {
	And  []ScalarFilterExpr
	Or   []ScalarFilterExpr
	Not  *ScalarFilterExpr
	Leaf *ScalarFilterLeaf
}

// FilterAnd constructs a conjunction of ScalarFilterExpr children.
func FilterAnd(children ...ScalarFilterExpr) ScalarFilterExpr {
	return ScalarFilterExpr{And: children}
}

// FilterOr constructs a disjunction of ScalarFilterExpr children.
func FilterOr(children ...ScalarFilterExpr) ScalarFilterExpr {
	return ScalarFilterExpr{Or: children}
}

// FilterNot constructs a negation of a ScalarFilterExpr.
func FilterNot(child ScalarFilterExpr) ScalarFilterExpr {
	return ScalarFilterExpr{Not: &child}
}

// FilterLeaf constructs a leaf scalar comparison predicate.
func FilterLeaf(field string, op ScalarFilterOp, val ProjectedScalar) ScalarFilterExpr {
	return ScalarFilterExpr{
		Leaf: &ScalarFilterLeaf{Field: field, Op: op, Value: val},
	}
}

// FilterIn constructs a membership predicate over a set of scalar values.
func FilterIn(field string, vals ...ProjectedScalar) ScalarFilterExpr {
	return ScalarFilterExpr{
		Leaf: &ScalarFilterLeaf{Field: field, Op: ScalarFilterOpIn, Values: vals},
	}
}

// FilterExists constructs a field-existence predicate.
func FilterExists(field string, exists bool) ScalarFilterExpr {
	return ScalarFilterExpr{
		Leaf: &ScalarFilterLeaf{Field: field, Op: ScalarFilterOpExists, Value: ScalarBool(exists)},
	}
}

// LateMaterializedQueryRequest configures Collection.QueryLateMaterialized.
type LateMaterializedQueryRequest struct {
	IndexPredicates     []IndexedScalarPredicate
	IndexCombinator     IndexedPredicateCombinator // defaults to IndexedPredicateAnd
	Filter              *ScalarFilterExpr
	OrderBy             []SortSpec
	Offset              int
	Limit               int // 0 = unlimited
	ProjectFields       []string
	MaterializeFullDocs bool
	Workers             int // <= 0 defaults to runtime.GOMAXPROCS(0)
}

// LateMaterializedRow holds one winning row from QueryLateMaterialized.
type LateMaterializedRow struct {
	ID       []byte
	Values   []ProjectedScalar
	Document []byte
}

// LateMaterializationStats reports execution diagnostics for QueryLateMaterialized.
type LateMaterializationStats struct {
	Route                string
	RowsExamined         int64
	IndexCandidates      int64
	FilterMatched        int64
	HeapAdmitted         int64
	FullDocsMaterialized int64
	PointerSortedReads   int64
}

// LateMaterializedQueryResult is returned by Collection.QueryLateMaterialized.
type LateMaterializedQueryResult struct {
	Rows  []LateMaterializedRow
	Stats LateMaterializationStats
}

// --- Compiled zero-alloc scalar filter ---

type compiledScalarFilterKind uint8

const (
	compiledFilterAnd compiledScalarFilterKind = iota + 1
	compiledFilterOr
	compiledFilterNot
	compiledFilterLeaf
)

type compiledScalarFilter struct {
	kind     compiledScalarFilterKind
	children []compiledScalarFilter
	notChild *compiledScalarFilter
	slotIdx  int
	op       ScalarFilterOp
	value    ProjectedScalar
	values   []ProjectedScalar
}

func compileScalarFilterExpr(expr *ScalarFilterExpr, addField func(string) int) (*compiledScalarFilter, error) {
	if expr == nil {
		return nil, nil
	}
	setCount := 0
	if len(expr.And) > 0 {
		setCount++
	}
	if len(expr.Or) > 0 {
		setCount++
	}
	if expr.Not != nil {
		setCount++
	}
	if expr.Leaf != nil {
		setCount++
	}
	if setCount != 1 {
		return nil, errors.New("collections: ScalarFilterExpr must set exactly one of And, Or, Not, or Leaf")
	}
	if len(expr.And) > 0 {
		out := &compiledScalarFilter{
			kind:     compiledFilterAnd,
			children: make([]compiledScalarFilter, len(expr.And)),
		}
		for i := range expr.And {
			c, err := compileScalarFilterExpr(&expr.And[i], addField)
			if err != nil {
				return nil, err
			}
			out.children[i] = *c
		}
		return out, nil
	}
	if len(expr.Or) > 0 {
		out := &compiledScalarFilter{
			kind:     compiledFilterOr,
			children: make([]compiledScalarFilter, len(expr.Or)),
		}
		for i := range expr.Or {
			c, err := compileScalarFilterExpr(&expr.Or[i], addField)
			if err != nil {
				return nil, err
			}
			out.children[i] = *c
		}
		return out, nil
	}
	if expr.Not != nil {
		c, err := compileScalarFilterExpr(expr.Not, addField)
		if err != nil {
			return nil, err
		}
		return &compiledScalarFilter{
			kind:     compiledFilterNot,
			notChild: c,
		}, nil
	}

	leaf := expr.Leaf
	if strings.TrimSpace(leaf.Field) == "" {
		return nil, errors.New("collections: ScalarFilterLeaf field cannot be empty")
	}
	switch leaf.Op {
	case ScalarFilterOpEq, ScalarFilterOpNe, ScalarFilterOpGt, ScalarFilterOpGte, ScalarFilterOpLt, ScalarFilterOpLte:
		if leaf.Value.Kind == ProjectedScalarFloat64 && (math.IsNaN(leaf.Value.Float64) || math.IsInf(leaf.Value.Float64, 0)) {
			return nil, errors.New("collections: ScalarFilterLeaf float64 cannot be NaN or Inf")
		}
	case ScalarFilterOpIn:
		for _, v := range leaf.Values {
			if v.Kind == ProjectedScalarFloat64 && (math.IsNaN(v.Float64) || math.IsInf(v.Float64, 0)) {
				return nil, errors.New("collections: ScalarFilterLeaf In float64 cannot be NaN or Inf")
			}
		}
	case ScalarFilterOpExists:
		if leaf.Value.Kind != ProjectedScalarBool {
			return nil, errors.New("collections: ScalarFilterOpExists requires a boolean operand")
		}
		// Value.Bool selects true (must exist) vs false (must be missing).
	case ScalarFilterOpPrefix:
		if leaf.Value.Kind != ProjectedScalarString {
			return nil, errors.New("collections: ScalarFilterOpPrefix requires a string value")
		}
	default:
		return nil, fmt.Errorf("collections: unsupported ScalarFilterOp %d", leaf.Op)
	}

	slotIdx := addField(leaf.Field)
	return &compiledScalarFilter{
		kind:    compiledFilterLeaf,
		slotIdx: slotIdx,
		op:      leaf.Op,
		value:   leaf.Value,
		values:  leaf.Values,
	}, nil
}

func (f *compiledScalarFilter) eval(slots []ProjectedScalar) bool {
	if f == nil {
		return true
	}
	switch f.kind {
	case compiledFilterAnd:
		for i := range f.children {
			if !f.children[i].eval(slots) {
				return false
			}
		}
		return true
	case compiledFilterOr:
		for i := range f.children {
			if f.children[i].eval(slots) {
				return true
			}
		}
		return false
	case compiledFilterNot:
		return !f.notChild.eval(slots)
	case compiledFilterLeaf:
		return evalScalarFilterLeaf(slots[f.slotIdx], f.op, f.value, f.values)
	default:
		return false
	}
}

func evalScalarFilterLeaf(sv ProjectedScalar, op ScalarFilterOp, val ProjectedScalar, vals []ProjectedScalar) bool {
	switch op {
	case ScalarFilterOpExists:
		exists := sv.Kind != ProjectedScalarMissing
		return exists == val.Bool
	case ScalarFilterOpEq:
		return projectedScalarsEqual(sv, val)
	case ScalarFilterOpNe:
		return !projectedScalarsEqual(sv, val)
	case ScalarFilterOpGt:
		cmp, ok := compareComparableScalars(sv, val)
		return ok && cmp > 0
	case ScalarFilterOpGte:
		cmp, ok := compareComparableScalars(sv, val)
		return ok && cmp >= 0
	case ScalarFilterOpLt:
		cmp, ok := compareComparableScalars(sv, val)
		return ok && cmp < 0
	case ScalarFilterOpLte:
		cmp, ok := compareComparableScalars(sv, val)
		return ok && cmp <= 0
	case ScalarFilterOpIn:
		for i := range vals {
			if projectedScalarsEqual(sv, vals[i]) {
				return true
			}
		}
		return false
	case ScalarFilterOpPrefix:
		return sv.Kind == ProjectedScalarString && bytes.HasPrefix(sv.Bytes, val.Bytes)
	default:
		return false
	}
}

func lmCompareInt64Float64(i int64, f float64) int {
	if math.IsNaN(f) {
		return -1
	}
	if f < -9223372036854775808.0 {
		return 1
	}
	if f >= 9223372036854775808.0 {
		return -1
	}
	fi := float64(i)
	if fi < f {
		return -1
	}
	if fi > f {
		return 1
	}
	// fi == f: check exact integer truncation in case |i| > 2^53.
	ti := int64(f)
	if i < ti {
		return -1
	}
	if i > ti {
		return 1
	}
	return 0
}

func lmCompareInt64Uint64(i int64, u uint64) int {
	if i < 0 {
		return -1
	}
	ui := uint64(i)
	if ui < u {
		return -1
	}
	if ui > u {
		return 1
	}
	return 0
}

func lmCompareUint64Float64(u uint64, f float64) int {
	if math.IsNaN(f) {
		return 1
	}
	if math.IsInf(f, 1) {
		return -1
	}
	if math.IsInf(f, -1) || f < 0 {
		return 1
	}
	if f >= 18446744073709551616.0 { // 2^64
		return -1
	}
	trunc := math.Trunc(f)
	fu := uint64(trunc)
	if u < fu {
		return -1
	}
	if u > fu {
		return 1
	}
	if f > trunc {
		return -1
	}
	return 0
}

func projectedScalarsEqual(a, b ProjectedScalar) bool {
	if a.Kind == b.Kind {
		switch a.Kind {
		case ProjectedScalarMissing, ProjectedScalarNull:
			return true
		case ProjectedScalarBool:
			return a.Bool == b.Bool
		case ProjectedScalarInt64:
			return a.Int64 == b.Int64
		case ProjectedScalarUint64:
			return a.Uint64 == b.Uint64
		case ProjectedScalarFloat64:
			return a.Float64 == b.Float64
		case ProjectedScalarString, ProjectedScalarBytes:
			return bytes.Equal(a.Bytes, b.Bytes)
		default:
			return false
		}
	}
	if a.Kind == ProjectedScalarInt64 && b.Kind == ProjectedScalarUint64 {
		return lmCompareInt64Uint64(a.Int64, b.Uint64) == 0
	}
	if a.Kind == ProjectedScalarUint64 && b.Kind == ProjectedScalarInt64 {
		return lmCompareInt64Uint64(b.Int64, a.Uint64) == 0
	}
	if a.Kind == ProjectedScalarUint64 && b.Kind == ProjectedScalarFloat64 {
		return !math.IsNaN(b.Float64) && lmCompareUint64Float64(a.Uint64, b.Float64) == 0
	}
	if a.Kind == ProjectedScalarFloat64 && b.Kind == ProjectedScalarUint64 {
		return !math.IsNaN(a.Float64) && lmCompareUint64Float64(b.Uint64, a.Float64) == 0
	}
	if a.Kind == ProjectedScalarInt64 && b.Kind == ProjectedScalarFloat64 {
		return lmCompareInt64Float64(a.Int64, b.Float64) == 0
	}
	if a.Kind == ProjectedScalarFloat64 && b.Kind == ProjectedScalarInt64 {
		return lmCompareInt64Float64(b.Int64, a.Float64) == 0
	}
	return false
}

func compareComparableScalars(a, b ProjectedScalar) (int, bool) {
	if a.Kind == ProjectedScalarMissing || a.Kind == ProjectedScalarNull ||
		b.Kind == ProjectedScalarMissing || b.Kind == ProjectedScalarNull {
		return 0, false
	}
	if (a.Kind == ProjectedScalarFloat64 && math.IsNaN(a.Float64)) ||
		(b.Kind == ProjectedScalarFloat64 && math.IsNaN(b.Float64)) {
		return 0, false
	}
	if a.Kind == b.Kind {
		switch a.Kind {
		case ProjectedScalarBool:
			if a.Bool == b.Bool {
				return 0, true
			}
			if !a.Bool {
				return -1, true
			}
			return 1, true
		case ProjectedScalarInt64:
			if a.Int64 < b.Int64 {
				return -1, true
			}
			if a.Int64 > b.Int64 {
				return 1, true
			}
			return 0, true
		case ProjectedScalarUint64:
			if a.Uint64 < b.Uint64 {
				return -1, true
			}
			if a.Uint64 > b.Uint64 {
				return 1, true
			}
			return 0, true
		case ProjectedScalarFloat64:
			if a.Float64 < b.Float64 {
				return -1, true
			}
			if a.Float64 > b.Float64 {
				return 1, true
			}
			return 0, true
		case ProjectedScalarString, ProjectedScalarBytes:
			return bytes.Compare(a.Bytes, b.Bytes), true
		default:
			return 0, false
		}
	}
	if a.Kind == ProjectedScalarInt64 && b.Kind == ProjectedScalarUint64 {
		return lmCompareInt64Uint64(a.Int64, b.Uint64), true
	}
	if a.Kind == ProjectedScalarUint64 && b.Kind == ProjectedScalarInt64 {
		return -lmCompareInt64Uint64(b.Int64, a.Uint64), true
	}
	if a.Kind == ProjectedScalarUint64 && b.Kind == ProjectedScalarFloat64 {
		return lmCompareUint64Float64(a.Uint64, b.Float64), true
	}
	if a.Kind == ProjectedScalarFloat64 && b.Kind == ProjectedScalarUint64 {
		return -lmCompareUint64Float64(b.Uint64, a.Float64), true
	}
	if a.Kind == ProjectedScalarInt64 && b.Kind == ProjectedScalarFloat64 {
		return lmCompareInt64Float64(a.Int64, b.Float64), true
	}
	if a.Kind == ProjectedScalarFloat64 && b.Kind == ProjectedScalarInt64 {
		return -lmCompareInt64Float64(b.Int64, a.Float64), true
	}
	return 0, false
}

func scalarSortRank(k ProjectedScalarKind) int {
	switch k {
	case ProjectedScalarBool:
		return 1
	case ProjectedScalarInt64, ProjectedScalarUint64, ProjectedScalarFloat64:
		return 2
	case ProjectedScalarString:
		return 3
	case ProjectedScalarBytes:
		return 4
	case ProjectedScalarOther:
		return 5
	default:
		return 0
	}
}

func compareSortScalars(a, b ProjectedScalar, spec SortSpec) int {
	aNull := a.Kind == ProjectedScalarMissing || a.Kind == ProjectedScalarNull
	bNull := b.Kind == ProjectedScalarMissing || b.Kind == ProjectedScalarNull
	if aNull || bNull {
		if aNull && bNull {
			return 0
		}
		if aNull {
			if spec.NullsLast {
				return 1
			}
			return -1
		}
		if spec.NullsLast {
			return -1
		}
		return 1
	}
	var cmp int
	aNaN := a.Kind == ProjectedScalarFloat64 && math.IsNaN(a.Float64)
	bNaN := b.Kind == ProjectedScalarFloat64 && math.IsNaN(b.Float64)
	if aNaN || bNaN {
		if aNaN && bNaN {
			cmp = 0
		} else if aNaN {
			if rb := scalarSortRank(b.Kind); rb < 2 {
				cmp = 1
			} else {
				cmp = -1 // NaN < finite/inf numbers and higher-ranked types
			}
		} else {
			if ra := scalarSortRank(a.Kind); ra < 2 {
				cmp = -1
			} else {
				cmp = 1 // finite/inf numbers and higher-ranked types > NaN
			}
		}
	} else if c, ok := compareComparableScalars(a, b); ok {
		cmp = c
	} else {
		ra, rb := scalarSortRank(a.Kind), scalarSortRank(b.Kind)
		if ra < rb {
			cmp = -1
		} else if ra > rb {
			cmp = 1
		}
	}
	if spec.Desc {
		return -cmp
	}
	return cmp
}

// --- Bounded topKHeap with heap-owned byte storage ---

type topKEntry struct {
	docID  []byte
	keys   []ProjectedScalar
	strBuf []byte // owned backing buffer for any ProjectedScalarString keys in this entry
}

type topKHeap struct {
	specs     []SortSpec
	limit     int // 0 = unbounded
	entries   []topKEntry
	admitted  int64
	unlimited bool
}

func newTopKHeap(specs []SortSpec, limit int) *topKHeap {
	h := &topKHeap{
		specs:     specs,
		limit:     limit,
		unlimited: limit <= 0,
	}
	if limit > 0 {
		initCap := limit
		if initCap > 1024 {
			initCap = 1024
		}
		h.entries = make([]topKEntry, 0, initCap)
	}
	return h
}

func compareTopKKeysAndID(aKeys []ProjectedScalar, aID []byte, bKeys []ProjectedScalar, bID []byte, specs []SortSpec) int {
	for i := range specs {
		if c := compareSortScalars(aKeys[i], bKeys[i], specs[i]); c != 0 {
			return c
		}
	}
	return bytes.Compare(aID, bID)
}

func (e *topKEntry) assignFrom(docID []byte, keys []ProjectedScalar) {
	e.docID = append(e.docID[:0], docID...)
	if cap(e.keys) < len(keys) {
		e.keys = make([]ProjectedScalar, len(keys))
	} else {
		e.keys = e.keys[:len(keys)]
	}
	// Copy all borrowed string bytes into this entry's owned strBuf so advancing
	// the per-worker RowFieldProjector never aliases or corrupts heap entries.
	totalStr := 0
	for i := range keys {
		if keys[i].Kind == ProjectedScalarString || keys[i].Kind == ProjectedScalarBytes {
			totalStr += len(keys[i].Bytes)
		}
	}
	if cap(e.strBuf) < totalStr {
		e.strBuf = make([]byte, 0, totalStr)
	} else {
		e.strBuf = e.strBuf[:0]
	}
	for i := range keys {
		sv := keys[i]
		if sv.Kind == ProjectedScalarString || sv.Kind == ProjectedScalarBytes {
			start := len(e.strBuf)
			e.strBuf = append(e.strBuf, sv.Bytes...)
			sv.Bytes = e.strBuf[start:len(e.strBuf)]
		}
		e.keys[i] = sv
	}
}

// consider evaluates a candidate against the bounded max-heap (where entries[0]
// is the worst currently admitted entry). Rejected candidates perform 0 allocs.
func (h *topKHeap) consider(docID []byte, keys []ProjectedScalar) {
	if h.unlimited {
		var e topKEntry
		e.assignFrom(docID, keys)
		h.entries = append(h.entries, e)
		h.admitted++
		return
	}
	if len(h.entries) < h.limit {
		var e topKEntry
		e.assignFrom(docID, keys)
		h.entries = append(h.entries, e)
		h.siftUp(len(h.entries) - 1)
		h.admitted++
		return
	}
	// Fast reject before copying anything!
	worst := &h.entries[0]
	if compareTopKKeysAndID(keys, docID, worst.keys, worst.docID, h.specs) >= 0 {
		return
	}
	// Replace worst entry in-place (reusing its docID and strBuf slices).
	worst.assignFrom(docID, keys)
	h.siftDown(0)
	h.admitted++
}

func (h *topKHeap) siftUp(idx int) {
	for idx > 0 {
		parent := (idx - 1) / 2
		// Max-heap: parent must be >= child (worse).
		if compareTopKKeysAndID(h.entries[parent].keys, h.entries[parent].docID, h.entries[idx].keys, h.entries[idx].docID, h.specs) >= 0 {
			break
		}
		h.entries[parent], h.entries[idx] = h.entries[idx], h.entries[parent]
		idx = parent
	}
}

func (h *topKHeap) siftDown(idx int) {
	n := len(h.entries)
	for {
		left := 2*idx + 1
		if left >= n {
			break
		}
		largest := left
		right := left + 1
		if right < n && compareTopKKeysAndID(h.entries[right].keys, h.entries[right].docID, h.entries[left].keys, h.entries[left].docID, h.specs) > 0 {
			largest = right
		}
		if compareTopKKeysAndID(h.entries[idx].keys, h.entries[idx].docID, h.entries[largest].keys, h.entries[largest].docID, h.specs) >= 0 {
			break
		}
		h.entries[idx], h.entries[largest] = h.entries[largest], h.entries[idx]
		idx = largest
	}
}

func (h *topKHeap) sortedEntries() []topKEntry {
	sort.Slice(h.entries, func(i, j int) bool {
		return compareTopKKeysAndID(h.entries[i].keys, h.entries[i].docID, h.entries[j].keys, h.entries[j].docID, h.specs) < 0
	})
	return h.entries
}

// --- Route 1 eligibility: index_order_early_stop ---

type indexOrderPlan struct {
	idx             IndexDefinition
	ranges          []rawKeyRange
	reverse         bool
	requireFullTopK bool
}

func matchIndexOrderEarlyStop(meta CollectionMeta, req LateMaterializedQueryRequest) (indexOrderPlan, bool) {
	if req.Limit <= 0 || len(req.OrderBy) == 0 || len(req.IndexPredicates) > 1 {
		return indexOrderPlan{}, false
	}
	// If there is a single predicate, it must be Eq or Range on one index.
	var pred *IndexedScalarPredicate
	if len(req.IndexPredicates) == 1 {
		p := req.IndexPredicates[0]
		if p.Op != IndexedPredicateEq && p.Op != IndexedPredicateRange {
			return indexOrderPlan{}, false
		}
		pred = &p
	}

	for _, idx := range meta.Indexes {
		if pred != nil && idx.Name != pred.IndexName {
			continue
		}
		// Never use a multikey index for index-order early stop (one doc can
		// emit multiple keys at different sort positions).
		if idx.MultiKey || meta.Options.AllowArrayValuesInIndex {
			continue
		}
		// Never use a partial index unless the query explicitly selected it via IndexPredicates.
		if idx.PartialFilter != nil && pred == nil {
			continue
		}

		// Route 1 early-stop requires a single-field typed homogeneous scalar index.
		// BSONOrderedV2 indexes use heterogeneous BSON type ordering (null < number
		// < string < bool) which differs from scalarSortRank (bool < number < string),
		// and compound indexes can carry unconstrained trailing components (breaking
		// ID tie-breaking) or sparse-compound exclusions; those indexes still execute
		// via Route 2 (indexed_late_topn) or Route 3 (parallel_scan_late_topn).
		if idx.ValueType == IndexValueBSONOrderedV2 || len(idx.Components) > 0 || idx.Field == "" {
			continue
		}
		if len(req.OrderBy) != 1 || req.OrderBy[0].Field != idx.Field {
			continue
		}
		if pred != nil && len(pred.Prefix) > 0 {
			continue
		}
		spec := req.OrderBy[0]
		// Secondary indexes omit missing/null values; early stop is exact when
		// NullsLast is true (with fallback to Route 3 if fewer than Offset+Limit
		// indexed rows exist) OR when a range/eq predicate excludes nulls/missing.
		if !spec.NullsLast && pred == nil {
			continue
		}
		var ranges []rawKeyRange
		if pred != nil {
			var err error
			ranges, err = predicateScanRanges(idx, *pred)
			if err != nil || len(ranges) != 1 {
				continue
			}
		} else {
			ranges = []rawKeyRange{{start: nil, end: nil}}
		}
		return indexOrderPlan{
			idx:             idx,
			ranges:          ranges,
			reverse:         spec.Desc,
			requireFullTopK: pred == nil && spec.NullsLast,
		}, true
	}
	return indexOrderPlan{}, false
}

// --- Public API ---

// QueryLateMaterialized executes a filter + order-by + offset/limit query under
// ONE consistent MVCC snapshot, projecting only Filter + OrderBy fields during
// candidate evaluation and materializing full documents and/or ProjectFields
// ONLY for the final winning <= Limit rows.
func (c *Collection) QueryLateMaterialized(ctx context.Context, req LateMaterializedQueryRequest) (LateMaterializedQueryResult, error) {
	if c == nil {
		return LateMaterializedQueryResult{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return LateMaterializedQueryResult{}, err
	}
	_, policy, bypassRLS, err := c.ResolveRLSPrincipal(ctx)
	if err != nil {
		return LateMaterializedQueryResult{}, err
	}
	if policy.Enabled && !bypassRLS {
		return LateMaterializedQueryResult{}, ErrRLSDenied
	}
	if req.Offset < 0 {
		return LateMaterializedQueryResult{}, errors.New("collections: QueryLateMaterialized offset cannot be negative")
	}
	if req.Limit < 0 {
		return LateMaterializedQueryResult{}, errors.New("collections: QueryLateMaterialized limit cannot be negative")
	}
	if req.Limit > 0 && req.Offset > math.MaxInt-req.Limit {
		return LateMaterializedQueryResult{}, errors.New("collections: QueryLateMaterialized offset + limit overflows int")
	}
	for _, spec := range req.OrderBy {
		if strings.TrimSpace(spec.Field) == "" {
			return LateMaterializedQueryResult{}, errors.New("collections: QueryLateMaterialized OrderBy field cannot be empty")
		}
	}
	for _, pf := range req.ProjectFields {
		if _, err := projSplitEscapedFieldPath(pf); err != nil {
			return LateMaterializedQueryResult{}, err
		}
	}
	combinator := req.IndexCombinator
	if combinator == "" {
		combinator = IndexedPredicateAnd
	}
	if combinator != IndexedPredicateAnd && combinator != IndexedPredicateOr {
		return LateMaterializedQueryResult{}, fmt.Errorf("collections: unsupported index combinator %q", combinator)
	}

	// Build minimal scan-phase field list: ONLY Filter + OrderBy fields!
	scanFields := make([]string, 0, len(req.OrderBy)+4)
	scanFieldToSlot := make(map[string]int, len(req.OrderBy)+4)
	addScanField := func(field string) int {
		if idx, ok := scanFieldToSlot[field]; ok {
			return idx
		}
		idx := len(scanFields)
		scanFieldToSlot[field] = idx
		scanFields = append(scanFields, field)
		return idx
	}

	compiledFilter, err := compileScalarFilterExpr(req.Filter, addScanField)
	if err != nil {
		return LateMaterializedQueryResult{}, err
	}
	orderSlots := make([]int, len(req.OrderBy))
	for i, spec := range req.OrderBy {
		orderSlots[i] = addScanField(spec.Field)
	}

	workers := req.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	if workers < 1 {
		workers = 1
	}

	if c.nativeJSON != nil {
		return c.queryNativeLateMaterialized(ctx, req, combinator, compiledFilter, scanFields, orderSlots, workers)
	}
	return c.queryLegacyLateMaterialized(ctx, req, combinator, compiledFilter, scanFields, orderSlots, workers)
}

// newUnlockedNativeTemplateResolver reads template records directly from r's
// captured immutable collection + MVCC snapshot without acquiring r.mu or
// mutating r.domain, avoiding deadlocks when invoked from callbacks running
// under r.mu (such as index scans or single-worker borrowed scans).
func newUnlockedNativeTemplateResolver(r *NativeJSONRead) templateV1Resolver {
	snap := r.capture.Snapshot()
	readLeaf := nativeParReadLeafFunc(r.capture, snap)
	physicalVal, _ := r.capture.(backenddb.NativePhysicalValueReader)
	return &nativeTemplateResolver{
		read: func(key []byte) ([]byte, error) {
			if r.collection == nil {
				return nil, errTemplateV1MissingTemplateRoot
			}
			domain, ok := r.collection.domains.Get("templates")
			if !ok {
				return nil, tree.ErrKeyNotFound
			}
			domRead, err := newNativeDomainRead(domain, snap)
			if err != nil {
				return nil, err
			}
			entry, resolved, err := domRead.memoryEntry(key)
			if !resolved {
				var scratch nativeDomainReadScratch
				entry, err = domRead.baseEntry(key, &scratch, readLeaf)
			}
			if err != nil {
				return nil, err
			}
			if entry.Flags&node.FlagTombstone != 0 {
				return nil, tree.ErrKeyNotFound
			}
			if entry.Flags&node.FlagPointer != 0 {
				if physicalVal == nil {
					return nil, backenddb.ErrNativeSemanticUnsupported
				}
				return physicalVal.NativeValueAtPointer(entry.ValuePtr, nil)
			}
			return bytes.Clone(entry.Value), nil
		},
		admit: func(uint64) error { return nil },
	}
}

func (c *Collection) newLateMatProjectorForNativeRead(fields []string, opts RowFieldProjectorOptions, r *NativeJSONRead) (*RowFieldProjector, error) {
	p, err := c.newRowFieldProjectorWithNativeRead(fields, opts, r)
	if err != nil {
		return nil, err
	}
	if p != nil && p.shared != nil && p.shared.nativeRead != nil {
		p.shared.nativeRead = nil
		p.shared.templateResolver = newUnlockedNativeTemplateResolver(r)
	}
	return p, nil
}

func (c *Collection) queryNativeLateMaterialized(
	ctx context.Context,
	req LateMaterializedQueryRequest,
	combinator IndexedPredicateCombinator,
	compiledFilter *compiledScalarFilter,
	scanFields []string,
	orderSlots []int,
	workers int,
) (res LateMaterializedQueryResult, resultErr error) {
	r, err := c.nativeJSON.Capture(c.name)
	if err != nil {
		return res, err
	}
	defer func() { resultErr = errors.Join(resultErr, r.Close()) }()
	if r.collection == nil {
		return res, backenddb.ErrNativeSemanticUnsupported
	}

	format := normalizedDocumentFormat(r.meta.Options.DocumentFormat)
	topKLimit := 0
	if req.Limit > 0 {
		topKLimit = req.Offset + req.Limit
	}

	var scanProjector *RowFieldProjector
	if len(scanFields) > 0 {
		scanProjector, err = c.newLateMatProjectorForNativeRead(scanFields, RowFieldProjectorOptions{NormalizeExtendedJSONNumbers: true}, r)
		if err != nil {
			return res, err
		}
		defer func() { _ = scanProjector.Close() }()
	}

	// Route 1: index_order_early_stop
	if plan, ok := matchIndexOrderEarlyStop(r.meta, req); ok {
		res.Stats.Route = LateMaterializationRouteIndexOrderEarlyStop
		winners, complete, err := c.runNativeIndexOrderEarlyStop(ctx, r, plan, req, compiledFilter, scanProjector, len(scanFields), orderSlots, topKLimit, &res.Stats)
		if err != nil {
			return res, err
		}
		if complete {
			return c.materializeNativeWinners(ctx, r, format, req, winners, res.Stats)
		}
		// Unindexed null/missing rows may trail at the end; fall back to full parallel scan.
		res.Stats = LateMaterializationStats{}
	}

	// Route 2: indexed_late_topn
	if len(req.IndexPredicates) > 0 {
		res.Stats.Route = LateMaterializationRouteIndexedLateTopN
		winners, err := c.runNativeIndexedLateTopN(ctx, r, req, combinator, compiledFilter, scanProjector, len(scanFields), orderSlots, topKLimit, &res.Stats)
		if err != nil {
			return res, err
		}
		return c.materializeNativeWinners(ctx, r, format, req, winners, res.Stats)
	}

	// Route 3: parallel_scan_late_topn
	res.Stats.Route = LateMaterializationRouteParallelScanTopN
	winners, err := c.runNativeParallelScanLateTopN(ctx, r, req, compiledFilter, scanProjector, len(scanFields), orderSlots, topKLimit, workers, &res.Stats)
	if err != nil {
		return res, err
	}
	return c.materializeNativeWinners(ctx, r, format, req, winners, res.Stats)
}

func (c *Collection) runNativeIndexOrderEarlyStop(
	ctx context.Context,
	r *NativeJSONRead,
	plan indexOrderPlan,
	req LateMaterializedQueryRequest,
	compiledFilter *compiledScalarFilter,
	scanProjector *RowFieldProjector,
	numScanFields int,
	orderSlots []int,
	topKLimit int,
	stats *LateMaterializationStats,
) ([][]byte, bool, error) {
	r.mu.Lock()
	if r.capture == nil || r.failure != nil || r.closing || r.visits == ^uint32(0) {
		r.mu.Unlock()
		return nil, false, backenddb.ErrClosed
	}
	r.visits++
	locked := true
	unlock := func() {
		if locked {
			r.visits--
			r.mu.Unlock()
			locked = false
		}
	}
	defer unlock()

	primDomain, ok := r.collection.domains.Get("primary")
	if !ok {
		return nil, true, nil
	}
	primRead, err := newNativeDomainRead(primDomain, r.capture.Snapshot())
	if err != nil {
		return nil, false, err
	}
	scratch, err := r.physicalScratch()
	if err != nil {
		return nil, false, err
	}
	physicalVal, _ := r.capture.(backenddb.NativePhysicalValueReader)

	seenCap := topKLimit
	if seenCap > 1024 {
		seenCap = 1024
	}
	seen := make(map[string]struct{}, seenCap)
	var collected []topKEntry
	var revHeap *topKHeap
	if plan.reverse {
		revHeap = newTopKHeap(req.OrderBy, topKLimit)
	}
	var slots []ProjectedScalar
	var candKeys []ProjectedScalar
	if numScanFields > 0 {
		slots = make([]ProjectedScalar, numScanFields)
		candKeys = make([]ProjectedScalar, len(orderSlots))
	}
	var boundaryKeys []ProjectedScalar
	haveBoundary := false

	for _, rng := range plan.ranges {
		err := visitNativeReadSecondaryIndexRangeLocked(ctx, r, plan.idx.Name, rng.start, rng.end, plan.reverse, func(key []byte) (bool, error) {
			docID, err := indexKeyDocumentID(plan.idx.ValueType, key)
			if err != nil {
				return false, err
			}
			stats.IndexCandidates++
			if _, dup := seen[string(docID)]; dup {
				return true, nil
			}
			seen[string(docID)] = struct{}{}

			// Need primary doc if we have a filter OR if reverse scan needs boundary tie check.
			needProject := compiledFilter != nil || plan.reverse
			var rawDoc []byte
			if needProject {
				var pendingHandled bool
				if nativeTypedMeta(r.meta) {
					var pErr error
					rawDoc, pendingHandled, pErr = r.pendingTypedValueLocked(docID, true, nil)
					if pErr != nil {
						return false, pErr
					}
					if pendingHandled && rawDoc == nil {
						return true, nil
					}
				}
				if !pendingHandled {
					entry, err := primRead.getEntry(docID, scratch, r.readLeaf)
					if err != nil {
						if errors.Is(err, tree.ErrKeyNotFound) {
							return true, nil
						}
						return false, err
					}
					if entry.Flags&node.FlagTombstone != 0 {
						return true, nil
					}
					if entry.Flags&node.FlagPointer != 0 {
						if physicalVal == nil {
							return false, backenddb.ErrNativeSemanticUnsupported
						}
						rawDoc, err = physicalVal.NativeValueAtPointer(entry.ValuePtr, nil)
						if err != nil {
							return false, err
						}
						stats.PointerSortedReads++
					} else {
						rawDoc = entry.Value
					}
					if nativeColumnNeedsReconstruct(&r.meta) {
						rawDoc, err = r.reconstructColumnDocument(docID, rawDoc)
						if err != nil {
							return false, err
						}
					}
				}
				stats.RowsExamined++
				if scanProjector != nil {
					if _, err := scanProjector.Extract(rawDoc, slots); err != nil {
						return false, err
					}
					if compiledFilter != nil && !compiledFilter.eval(slots) {
						return true, nil
					}
					for k, sIdx := range orderSlots {
						candKeys[k] = slots[sIdx]
					}
				}
			} else {
				stats.RowsExamined++
			}

			// In reverse scan, once we have >= topKLimit matches, stop as soon as
			// the sort key moves strictly past the boundary sort key (so any tie
			// group on the boundary key is included for deterministic _id asc order).
			if plan.reverse && haveBoundary {
				pastBoundary := false
				for k, spec := range req.OrderBy {
					if c := compareSortScalars(candKeys[k], boundaryKeys[k], spec); c > 0 {
						pastBoundary = true
						break
					} else if c < 0 {
						break
					}
				}
				if pastBoundary {
					return false, nil
				}
			}

			stats.FilterMatched++
			if plan.reverse {
				revHeap.consider(docID, candKeys)
				stats.HeapAdmitted = revHeap.admitted
				if !haveBoundary && len(revHeap.entries) >= topKLimit {
					haveBoundary = true
					var bEntry topKEntry
					bEntry.assignFrom(docID, candKeys)
					boundaryKeys = bEntry.keys
				}
			} else {
				stats.HeapAdmitted++
				collected = append(collected, topKEntry{docID: bytes.Clone(docID)})
				if len(collected) >= topKLimit {
					return false, nil
				}
			}
			return true, nil
		})
		if err != nil {
			return nil, false, err
		}
	}

	if plan.reverse {
		if plan.requireFullTopK && len(revHeap.entries) < topKLimit {
			return nil, false, nil
		}
		return sliceWinnerIDs(revHeap.sortedEntries(), req.Offset, req.Limit), true, nil
	}
	if plan.requireFullTopK && len(collected) < topKLimit {
		return nil, false, nil
	}
	return sliceWinnerIDs(collected, req.Offset, req.Limit), true, nil
}

func (c *Collection) runNativeIndexedLateTopN(
	ctx context.Context,
	r *NativeJSONRead,
	req LateMaterializedQueryRequest,
	combinator IndexedPredicateCombinator,
	compiledFilter *compiledScalarFilter,
	scanProjector *RowFieldProjector,
	numScanFields int,
	orderSlots []int,
	topKLimit int,
	stats *LateMaterializationStats,
) ([][]byte, error) {
	r.mu.Lock()
	if r.capture == nil || r.failure != nil || r.closing || r.visits == ^uint32(0) {
		r.mu.Unlock()
		return nil, backenddb.ErrClosed
	}
	r.visits++
	locked := true
	unlock := func() {
		if locked {
			r.visits--
			r.mu.Unlock()
			locked = false
		}
	}
	defer unlock()

	sets := make([]SortedDocIDSet, len(req.IndexPredicates))
	for i, pred := range req.IndexPredicates {
		idx, ok := findIndex(r.meta.Indexes, pred.IndexName)
		if !ok {
			return nil, fmt.Errorf("collections: index %q not found", pred.IndexName)
		}
		ranges, err := predicateScanRanges(idx, pred)
		if err != nil {
			return nil, err
		}
		var ids [][]byte
		for _, rng := range ranges {
			err := visitNativeReadSecondaryIndexRangeLocked(ctx, r, idx.Name, rng.start, rng.end, false, func(key []byte) (bool, error) {
				docID, err := indexKeyDocumentID(idx.ValueType, key)
				if err != nil {
					return false, err
				}
				ids = append(ids, bytes.Clone(docID))
				return true, nil
			})
			if err != nil {
				return nil, err
			}
		}
		sets[i] = NewSortedDocIDSet(ids)
		stats.IndexCandidates += int64(sets[i].Len())
	}

	var candidates SortedDocIDSet
	if combinator == IndexedPredicateAnd {
		candidates = IntersectSortedDocIDSets(sets...)
	} else {
		candidates = UnionSortedDocIDSets(sets...)
	}
	if candidates.Len() == 0 {
		return nil, nil
	}

	// If no filter and no OrderBy, we can slice Offset/Limit directly on sorted _id!
	if compiledFilter == nil && len(req.OrderBy) == 0 {
		stats.RowsExamined = int64(candidates.Len())
		stats.FilterMatched = int64(candidates.Len())
		return sliceRawIDs(candidates.IDs, req.Offset, req.Limit), nil
	}

	docs, ptrReads, err := fetchNativePrimaryDocsLocked(ctx, r, candidates.IDs)
	if err != nil {
		return nil, err
	}
	stats.PointerSortedReads += ptrReads
	unlock()

	heap := newTopKHeap(req.OrderBy, topKLimit)
	slots := make([]ProjectedScalar, numScanFields)
	candKeys := make([]ProjectedScalar, len(orderSlots))
	for _, doc := range docs {
		stats.RowsExamined++
		if scanProjector != nil {
			if _, err := scanProjector.Extract(doc.rawDoc, slots); err != nil {
				return nil, err
			}
		}
		if compiledFilter != nil && !compiledFilter.eval(slots) {
			continue
		}
		stats.FilterMatched++
		for k, sIdx := range orderSlots {
			candKeys[k] = slots[sIdx]
		}
		heap.consider(doc.id, candKeys)
	}
	stats.HeapAdmitted = heap.admitted
	return sliceWinnerIDs(heap.sortedEntries(), req.Offset, req.Limit), nil
}

func (c *Collection) runNativeParallelScanLateTopN(
	ctx context.Context,
	r *NativeJSONRead,
	req LateMaterializedQueryRequest,
	compiledFilter *compiledScalarFilter,
	scanProjector *RowFieldProjector,
	numScanFields int,
	orderSlots []int,
	topKLimit int,
	workers int,
	stats *LateMaterializationStats,
) ([][]byte, error) {
	workerHeaps := make([]*topKHeap, workers)
	var totalExamined atomic.Int64
	var totalMatched atomic.Int64

	err := r.scanBorrowedDocumentsRange(ctx, workers, nil, nil, func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error {
		var localProj *RowFieldProjector
		if scanProjector != nil {
			var err error
			localProj, err = scanProjector.Clone()
			if err != nil {
				return err
			}
			defer func() { _ = localProj.Close() }()
		}
		localHeap := newTopKHeap(req.OrderBy, topKLimit)
		workerHeaps[workerID] = localHeap
		var slots []ProjectedScalar
		if numScanFields > 0 {
			slots = make([]ProjectedScalar, numScanFields)
		}
		var candKeys []ProjectedScalar
		if len(orderSlots) > 0 {
			candKeys = make([]ProjectedScalar, len(orderSlots))
		}
		var examined, matched int64
		for {
			rec, ok, err := next()
			if err != nil {
				return err
			}
			if !ok {
				break
			}
			examined++
			if localProj != nil {
				if _, err := localProj.Extract(rec.Document, slots); err != nil {
					return err
				}
			}
			if compiledFilter != nil && !compiledFilter.eval(slots) {
				continue
			}
			matched++
			for k, sIdx := range orderSlots {
				candKeys[k] = slots[sIdx]
			}
			localHeap.consider(rec.ID, candKeys)
		}
		totalExamined.Add(examined)
		totalMatched.Add(matched)
		return nil
	})
	if err != nil {
		return nil, err
	}

	stats.RowsExamined = totalExamined.Load()
	stats.FilterMatched = totalMatched.Load()

	// Merge per-worker bounded heaps into a single final bounded heap.
	merged := newTopKHeap(req.OrderBy, topKLimit)
	var workerAdmitted int64
	for _, wh := range workerHeaps {
		if wh == nil {
			continue
		}
		workerAdmitted += wh.admitted
		for i := range wh.entries {
			merged.consider(wh.entries[i].docID, wh.entries[i].keys)
		}
	}
	stats.HeapAdmitted = workerAdmitted
	return sliceWinnerIDs(merged.sortedEntries(), req.Offset, req.Limit), nil
}

func fetchNativePrimaryDocsLocked(ctx context.Context, r *NativeJSONRead, ids [][]byte) ([]resolvedPrimaryDoc, int64, error) {
	primDomain, ok := r.collection.domains.Get("primary")
	if !ok {
		return nil, 0, nil
	}
	primRead, err := newNativeDomainRead(primDomain, r.capture.Snapshot())
	if err != nil {
		return nil, 0, err
	}
	scratch, err := r.physicalScratch()
	if err != nil {
		return nil, 0, err
	}

	docs := make([]resolvedPrimaryDoc, 0, len(ids))
	ptrIndices := make([]int, 0)
	typedMeta := nativeTypedMeta(r.meta)
	for i, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		if typedMeta {
			if val, handled, err := r.pendingTypedValueLocked(id, true, nil); err != nil {
				return nil, 0, err
			} else if handled {
				if val != nil {
					docs = append(docs, resolvedPrimaryDoc{
						idIndex:       i,
						id:            id,
						rawDoc:        val,
						reconstructed: true,
					})
				}
				continue
			}
		}
		entry, err := primRead.getEntry(id, scratch, r.readLeaf)
		if err != nil {
			if errors.Is(err, tree.ErrKeyNotFound) {
				continue
			}
			return nil, 0, err
		}
		if entry.Flags&node.FlagTombstone != 0 {
			continue
		}
		rec := resolvedPrimaryDoc{
			idIndex: i,
			id:      id,
			entry:   entry,
			isPtr:   entry.Flags&node.FlagPointer != 0,
		}
		if !rec.isPtr {
			rec.rawDoc = bytes.Clone(entry.Value)
		} else {
			ptrIndices = append(ptrIndices, len(docs))
		}
		docs = append(docs, rec)
	}

	var ptrReads int64
	if len(ptrIndices) > 0 {
		sort.Slice(ptrIndices, func(i, j int) bool {
			a := docs[ptrIndices[i]].entry.ValuePtr
			b := docs[ptrIndices[j]].entry.ValuePtr
			if a.FileID != b.FileID {
				return a.FileID < b.FileID
			}
			return a.Offset < b.Offset
		})
		physicalVal, ok := r.capture.(backenddb.NativePhysicalValueReader)
		if !ok {
			return nil, 0, backenddb.ErrNativeSemanticUnsupported
		}
		for _, idx := range ptrIndices {
			if err := ctx.Err(); err != nil {
				return nil, 0, err
			}
			val, err := physicalVal.NativeValueAtPointer(docs[idx].entry.ValuePtr, nil)
			if err != nil {
				return nil, 0, err
			}
			docs[idx].rawDoc = val
			ptrReads++
		}
	}
	if nativeColumnNeedsReconstruct(&r.meta) {
		for i := range docs {
			if err := ctx.Err(); err != nil {
				return nil, 0, err
			}
			if docs[i].reconstructed {
				continue
			}
			reconstructed, err := r.reconstructColumnDocument(docs[i].id, docs[i].rawDoc)
			if err != nil {
				return nil, 0, err
			}
			docs[i].rawDoc = reconstructed
		}
	}
	return docs, ptrReads, nil
}

func (c *Collection) materializeNativeWinners(
	ctx context.Context,
	r *NativeJSONRead,
	format DocumentFormat,
	req LateMaterializedQueryRequest,
	winnerIDs [][]byte,
	stats LateMaterializationStats,
) (LateMaterializedQueryResult, error) {
	res := LateMaterializedQueryResult{Stats: stats}
	if len(winnerIDs) == 0 {
		return res, nil
	}

	needFetch := req.MaterializeFullDocs || len(req.ProjectFields) > 0
	if !needFetch {
		res.Rows = make([]LateMaterializedRow, len(winnerIDs))
		for i, id := range winnerIDs {
			res.Rows[i] = LateMaterializedRow{ID: bytes.Clone(id)}
		}
		return res, nil
	}

	r.mu.Lock()
	if r.capture == nil || r.failure != nil || r.closing || r.visits == ^uint32(0) {
		r.mu.Unlock()
		return res, backenddb.ErrClosed
	}
	r.visits++
	docs, ptrReads, err := fetchNativePrimaryDocsLocked(ctx, r, winnerIDs)
	r.visits--
	r.mu.Unlock()
	if err != nil {
		return res, err
	}
	res.Stats.PointerSortedReads += ptrReads

	var outProjector *RowFieldProjector
	if len(req.ProjectFields) > 0 {
		outProjector, err = c.newLateMatProjectorForNativeRead(req.ProjectFields, RowFieldProjectorOptions{}, r)
		if err != nil {
			return res, err
		}
		defer func() { _ = outProjector.Close() }()
	}
	var resolver templateV1Resolver
	if req.MaterializeFullDocs && format == DocumentFormatTemplateV1 {
		resolver = r.templateResolver(func(uint64) error { return nil })
	}

	return buildMaterializedRows(docs, format, req, outProjector, resolver, res.Stats)
}

// --- Legacy (non-native) snapshot-pinned execution ---

func (c *Collection) queryLegacyLateMaterialized(
	ctx context.Context,
	req LateMaterializedQueryRequest,
	combinator IndexedPredicateCombinator,
	compiledFilter *compiledScalarFilter,
	scanFields []string,
	orderSlots []int,
	workers int,
) (LateMaterializedQueryResult, error) {
	const maxConcurrentRetries = 32
	for attempt := 0; attempt < maxConcurrentRetries; attempt++ {
		res, err := c.queryLegacyLateMaterializedOnce(ctx, req, combinator, compiledFilter, scanFields, orderSlots, workers)
		if err == nil || (!errors.Is(err, ErrConcurrentMutation) && !isConcurrentRootModification(err)) {
			return res, err
		}
		if err := ctx.Err(); err != nil {
			return LateMaterializedQueryResult{}, err
		}
		runtime.Gosched()
	}
	return c.queryLegacyLateMaterializedOnce(ctx, req, combinator, compiledFilter, scanFields, orderSlots, workers)
}

func (c *Collection) queryLegacyLateMaterializedOnce(
	ctx context.Context,
	req LateMaterializedQueryRequest,
	combinator IndexedPredicateCombinator,
	compiledFilter *compiledScalarFilter,
	scanFields []string,
	orderSlots []int,
	workers int,
) (res LateMaterializedQueryResult, resultErr error) {
	if c.db == nil {
		return res, errCollectionDBNil
	}
	if err := c.flushBufferedWrites(); err != nil {
		return res, err
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return res, backenddb.ErrClosed
	}
	defer func() { resultErr = errors.Join(resultErr, snap.Close()) }()

	catalog, err := c.catalogForSnapshot(snap)
	if err != nil {
		return res, err
	}
	if catalog == nil {
		return res, errCollectionNotFound
	}
	format := normalizedDocumentFormat(catalog.meta.Options.DocumentFormat)
	topKLimit := 0
	if req.Limit > 0 {
		topKLimit = req.Offset + req.Limit
	}

	var scanProjector *RowFieldProjector
	if len(scanFields) > 0 {
		scanProjector, err = c.newRowFieldProjectorWithSnapshot(scanFields, RowFieldProjectorOptions{NormalizeExtendedJSONNumbers: true}, snap, catalog)
		if err != nil {
			return res, err
		}
		defer func() { _ = scanProjector.Close() }()
	}

	var winnerIDs [][]byte
	route1Complete := false
	if plan, ok := matchIndexOrderEarlyStop(catalog.meta, req); ok {
		res.Stats.Route = LateMaterializationRouteIndexOrderEarlyStop
		winnerIDs, route1Complete, err = c.runLegacyIndexOrderEarlyStop(ctx, snap, catalog, plan, req, compiledFilter, scanProjector, len(scanFields), orderSlots, topKLimit, &res.Stats)
		if err != nil {
			return res, err
		}
		if !route1Complete {
			res.Stats = LateMaterializationStats{}
		}
	}
	if route1Complete {
		// winners already populated by Route 1
	} else if len(req.IndexPredicates) > 0 {
		res.Stats.Route = LateMaterializationRouteIndexedLateTopN
		winnerIDs, err = c.runLegacyIndexedLateTopN(ctx, snap, catalog, req, combinator, compiledFilter, scanProjector, len(scanFields), orderSlots, topKLimit, &res.Stats)
		if err != nil {
			return res, err
		}
	} else {
		res.Stats.Route = LateMaterializationRouteParallelScanTopN
		winnerIDs, err = c.runLegacyParallelScanLateTopN(ctx, snap, catalog, req, compiledFilter, scanProjector, len(scanFields), orderSlots, topKLimit, workers, &res.Stats)
		if err != nil {
			return res, err
		}
	}

	if len(winnerIDs) == 0 {
		return res, nil
	}
	needFetch := req.MaterializeFullDocs || len(req.ProjectFields) > 0
	if !needFetch {
		res.Rows = make([]LateMaterializedRow, len(winnerIDs))
		for i, id := range winnerIDs {
			res.Rows[i] = LateMaterializedRow{ID: bytes.Clone(id)}
		}
		return res, nil
	}

	docs, ptrReads, err := c.fetchLegacyPrimaryDocs(ctx, snap, catalog, winnerIDs)
	if err != nil {
		return res, err
	}
	res.Stats.PointerSortedReads += ptrReads

	var outProjector *RowFieldProjector
	if len(req.ProjectFields) > 0 {
		outProjector, err = c.newRowFieldProjectorWithSnapshot(req.ProjectFields, RowFieldProjectorOptions{}, snap, catalog)
		if err != nil {
			return res, err
		}
		defer func() { _ = outProjector.Close() }()
	}
	var resolver templateV1Resolver
	if req.MaterializeFullDocs && format == DocumentFormatTemplateV1 {
		opts := collectionOptionsWithTemplateV1Resolver(collectionOptions{documentFormat: format}, snap, catalog)
		resolver = opts.templateResolver
	}

	return buildMaterializedRows(docs, format, req, outProjector, resolver, res.Stats)
}

func (c *Collection) runLegacyIndexOrderEarlyStop(
	ctx context.Context,
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	plan indexOrderPlan,
	req LateMaterializedQueryRequest,
	compiledFilter *compiledScalarFilter,
	scanProjector *RowFieldProjector,
	numScanFields int,
	orderSlots []int,
	topKLimit int,
	stats *LateMaterializationStats,
) ([][]byte, bool, error) {
	primRootName := collectionPrimaryRootName(catalog.meta.Name)
	seenCap := topKLimit
	if seenCap > 1024 {
		seenCap = 1024
	}
	seen := make(map[string]struct{}, seenCap)
	var collected []topKEntry
	var revHeap *topKHeap
	if plan.reverse {
		revHeap = newTopKHeap(req.OrderBy, topKLimit)
	}
	var slots []ProjectedScalar
	var candKeys []ProjectedScalar
	if numScanFields > 0 {
		slots = make([]ProjectedScalar, numScanFields)
		candKeys = make([]ProjectedScalar, len(orderSlots))
	}
	var boundaryKeys []ProjectedScalar
	haveBoundary := false
	var valBuf []byte

	for _, rng := range plan.ranges {
		err := visitLegacySecondaryIndexRangeWithSnapshotLocked(ctx, snap, catalog, nil, plan.idx.Name, rng.start, rng.end, plan.reverse, func(key []byte) (bool, error) {
			docID, err := indexKeyDocumentID(plan.idx.ValueType, key)
			if err != nil {
				return false, err
			}
			stats.IndexCandidates++
			if _, dup := seen[string(docID)]; dup {
				return true, nil
			}
			seen[string(docID)] = struct{}{}

			needProject := compiledFilter != nil || plan.reverse
			if needProject {
				entry, _, err := collectionGetEntryAtCatalogRoot(snap, catalog, primRootName, docID)
				if err != nil {
					if errors.Is(err, tree.ErrKeyNotFound) {
						return true, nil
					}
					return false, err
				}
				if entry.Flags&node.FlagTombstone != 0 {
					return true, nil
				}
				var rawDoc []byte
				if entry.Flags&node.FlagPointer != 0 {
					valBuf, err = c.db.ReadValueLogRecordAppend(entry.ValuePtr, valBuf[:0])
					if err != nil {
						return false, err
					}
					rawDoc = valBuf
					stats.PointerSortedReads++
				} else {
					rawDoc = entry.Value
				}
				if columnStoreCanReconstructDocument(catalog.meta) {
					rawDoc, err = c.reconstructColumnDocumentAtSnapshot(snap, catalog, docID, rawDoc)
					if err != nil {
						return false, err
					}
				}
				stats.RowsExamined++
				if scanProjector != nil {
					if _, err := scanProjector.Extract(rawDoc, slots); err != nil {
						return false, err
					}
					if compiledFilter != nil && !compiledFilter.eval(slots) {
						return true, nil
					}
					for k, sIdx := range orderSlots {
						candKeys[k] = slots[sIdx]
					}
				}
			} else {
				stats.RowsExamined++
			}

			if plan.reverse && haveBoundary {
				pastBoundary := false
				for k, spec := range req.OrderBy {
					if c := compareSortScalars(candKeys[k], boundaryKeys[k], spec); c > 0 {
						pastBoundary = true
						break
					} else if c < 0 {
						break
					}
				}
				if pastBoundary {
					return false, nil
				}
			}

			stats.FilterMatched++
			if plan.reverse {
				revHeap.consider(docID, candKeys)
				stats.HeapAdmitted = revHeap.admitted
				if !haveBoundary && len(revHeap.entries) >= topKLimit {
					haveBoundary = true
					var bEntry topKEntry
					bEntry.assignFrom(docID, candKeys)
					boundaryKeys = bEntry.keys
				}
			} else {
				stats.HeapAdmitted++
				collected = append(collected, topKEntry{docID: bytes.Clone(docID)})
				if len(collected) >= topKLimit {
					return false, nil
				}
			}
			return true, nil
		})
		if err != nil {
			return nil, false, err
		}
	}

	if plan.reverse {
		if plan.requireFullTopK && len(revHeap.entries) < topKLimit {
			return nil, false, nil
		}
		return sliceWinnerIDs(revHeap.sortedEntries(), req.Offset, req.Limit), true, nil
	}
	if plan.requireFullTopK && len(collected) < topKLimit {
		return nil, false, nil
	}
	return sliceWinnerIDs(collected, req.Offset, req.Limit), true, nil
}

func (c *Collection) runLegacyIndexedLateTopN(
	ctx context.Context,
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	req LateMaterializedQueryRequest,
	combinator IndexedPredicateCombinator,
	compiledFilter *compiledScalarFilter,
	scanProjector *RowFieldProjector,
	numScanFields int,
	orderSlots []int,
	topKLimit int,
	stats *LateMaterializationStats,
) ([][]byte, error) {
	sets := make([]SortedDocIDSet, len(req.IndexPredicates))
	for i, pred := range req.IndexPredicates {
		idx, ok := findIndex(catalog.meta.Indexes, pred.IndexName)
		if !ok {
			return nil, fmt.Errorf("collections: index %q not found", pred.IndexName)
		}
		ranges, err := predicateScanRanges(idx, pred)
		if err != nil {
			return nil, err
		}
		var ids [][]byte
		for _, rng := range ranges {
			err := visitLegacySecondaryIndexRangeWithSnapshotLocked(ctx, snap, catalog, nil, idx.Name, rng.start, rng.end, false, func(key []byte) (bool, error) {
				docID, err := indexKeyDocumentID(idx.ValueType, key)
				if err != nil {
					return false, err
				}
				ids = append(ids, bytes.Clone(docID))
				return true, nil
			})
			if err != nil {
				return nil, err
			}
		}
		sets[i] = NewSortedDocIDSet(ids)
		stats.IndexCandidates += int64(sets[i].Len())
	}

	var candidates SortedDocIDSet
	if combinator == IndexedPredicateAnd {
		candidates = IntersectSortedDocIDSets(sets...)
	} else {
		candidates = UnionSortedDocIDSets(sets...)
	}
	if candidates.Len() == 0 {
		return nil, nil
	}

	if compiledFilter == nil && len(req.OrderBy) == 0 {
		stats.RowsExamined = int64(candidates.Len())
		stats.FilterMatched = int64(candidates.Len())
		return sliceRawIDs(candidates.IDs, req.Offset, req.Limit), nil
	}

	docs, ptrReads, err := c.fetchLegacyPrimaryDocs(ctx, snap, catalog, candidates.IDs)
	if err != nil {
		return nil, err
	}
	stats.PointerSortedReads += ptrReads

	heap := newTopKHeap(req.OrderBy, topKLimit)
	slots := make([]ProjectedScalar, numScanFields)
	candKeys := make([]ProjectedScalar, len(orderSlots))
	for _, doc := range docs {
		stats.RowsExamined++
		if scanProjector != nil {
			if _, err := scanProjector.Extract(doc.rawDoc, slots); err != nil {
				return nil, err
			}
		}
		if compiledFilter != nil && !compiledFilter.eval(slots) {
			continue
		}
		stats.FilterMatched++
		for k, sIdx := range orderSlots {
			candKeys[k] = slots[sIdx]
		}
		heap.consider(doc.id, candKeys)
	}
	stats.HeapAdmitted = heap.admitted
	return sliceWinnerIDs(heap.sortedEntries(), req.Offset, req.Limit), nil
}

func (c *Collection) runLegacyParallelScanLateTopN(
	ctx context.Context,
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	req LateMaterializedQueryRequest,
	compiledFilter *compiledScalarFilter,
	scanProjector *RowFieldProjector,
	numScanFields int,
	orderSlots []int,
	topKLimit int,
	workers int,
	stats *LateMaterializationStats,
) ([][]byte, error) {
	workerHeaps := make([]*topKHeap, 1)
	var totalExamined atomic.Int64
	var totalMatched atomic.Int64

	// Legacy Snapshot iterators share value-log scratch buffers across concurrent
	// iterators on the same Snapshot; keep legacy scan single-worker while native
	// mode runs full multi-worker parallel range scans.
	err := c.scanBorrowedDocumentsParallelWithSnapshot(ctx, snap, catalog, 1, nil, nil, func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error {
		var localProj *RowFieldProjector
		if scanProjector != nil {
			var err error
			localProj, err = scanProjector.Clone()
			if err != nil {
				return err
			}
			defer func() { _ = localProj.Close() }()
		}
		localHeap := newTopKHeap(req.OrderBy, topKLimit)
		workerHeaps[workerID] = localHeap
		var slots []ProjectedScalar
		if numScanFields > 0 {
			slots = make([]ProjectedScalar, numScanFields)
		}
		var candKeys []ProjectedScalar
		if len(orderSlots) > 0 {
			candKeys = make([]ProjectedScalar, len(orderSlots))
		}
		var examined, matched int64
		for {
			rec, ok, err := next()
			if err != nil {
				return err
			}
			if !ok {
				break
			}
			examined++
			if localProj != nil {
				if _, err := localProj.Extract(rec.Document, slots); err != nil {
					return err
				}
			}
			if compiledFilter != nil && !compiledFilter.eval(slots) {
				continue
			}
			matched++
			for k, sIdx := range orderSlots {
				candKeys[k] = slots[sIdx]
			}
			localHeap.consider(rec.ID, candKeys)
		}
		totalExamined.Add(examined)
		totalMatched.Add(matched)
		return nil
	})
	if err != nil {
		return nil, err
	}

	stats.RowsExamined = totalExamined.Load()
	stats.FilterMatched = totalMatched.Load()

	merged := newTopKHeap(req.OrderBy, topKLimit)
	var workerAdmitted int64
	for _, wh := range workerHeaps {
		if wh == nil {
			continue
		}
		workerAdmitted += wh.admitted
		for i := range wh.entries {
			merged.consider(wh.entries[i].docID, wh.entries[i].keys)
		}
	}
	stats.HeapAdmitted = workerAdmitted
	return sliceWinnerIDs(merged.sortedEntries(), req.Offset, req.Limit), nil
}

func (c *Collection) fetchLegacyPrimaryDocs(ctx context.Context, snap *backenddb.Snapshot, catalog *collectionCatalog, ids [][]byte) ([]resolvedPrimaryDoc, int64, error) {
	primRootName := collectionPrimaryRootName(catalog.meta.Name)
	docs := make([]resolvedPrimaryDoc, 0, len(ids))
	ptrIndices := make([]int, 0)
	for i, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		entry, _, err := collectionGetEntryAtCatalogRoot(snap, catalog, primRootName, id)
		if err != nil {
			if errors.Is(err, tree.ErrKeyNotFound) {
				continue
			}
			return nil, 0, err
		}
		if entry.Flags&node.FlagTombstone != 0 {
			continue
		}
		rec := resolvedPrimaryDoc{
			idIndex: i,
			id:      id,
			entry:   entry,
			isPtr:   entry.Flags&node.FlagPointer != 0,
		}
		if !rec.isPtr {
			rec.rawDoc = bytes.Clone(entry.Value)
		} else {
			ptrIndices = append(ptrIndices, len(docs))
		}
		docs = append(docs, rec)
	}

	var ptrReads int64
	if len(ptrIndices) > 0 {
		sort.Slice(ptrIndices, func(i, j int) bool {
			a := docs[ptrIndices[i]].entry.ValuePtr
			b := docs[ptrIndices[j]].entry.ValuePtr
			if a.FileID != b.FileID {
				return a.FileID < b.FileID
			}
			return a.Offset < b.Offset
		})
		for _, idx := range ptrIndices {
			if err := ctx.Err(); err != nil {
				return nil, 0, err
			}
			val, err := c.db.ReadValueLogRecordAppend(docs[idx].entry.ValuePtr, nil)
			if err != nil {
				return nil, 0, err
			}
			docs[idx].rawDoc = val
			ptrReads++
		}
	}
	if columnStoreCanReconstructDocument(catalog.meta) {
		for i := range docs {
			if err := ctx.Err(); err != nil {
				return nil, 0, err
			}
			reconstructed, err := c.reconstructColumnDocumentAtSnapshot(snap, catalog, docs[i].id, docs[i].rawDoc)
			if err != nil {
				return nil, 0, err
			}
			docs[i].rawDoc = reconstructed
		}
	}
	return docs, ptrReads, nil
}

// --- Shared final winning-K materialization helpers ---

func sliceWinnerIDs(sorted []topKEntry, offset, limit int) [][]byte {
	if offset >= len(sorted) {
		return nil
	}
	end := len(sorted)
	if limit > 0 && offset+limit < end {
		end = offset + limit
	}
	out := make([][]byte, end-offset)
	for i := offset; i < end; i++ {
		out[i-offset] = bytes.Clone(sorted[i].docID)
	}
	return out
}

func sliceRawIDs(ids [][]byte, offset, limit int) [][]byte {
	if offset >= len(ids) {
		return nil
	}
	end := len(ids)
	if limit > 0 && offset+limit < end {
		end = offset + limit
	}
	out := make([][]byte, end-offset)
	for i := offset; i < end; i++ {
		out[i-offset] = bytes.Clone(ids[i])
	}
	return out
}

func buildMaterializedRows(
	docs []resolvedPrimaryDoc,
	format DocumentFormat,
	req LateMaterializedQueryRequest,
	outProjector *RowFieldProjector,
	resolver templateV1Resolver,
	stats LateMaterializationStats,
) (LateMaterializedQueryResult, error) {
	res := LateMaterializedQueryResult{
		Rows:  make([]LateMaterializedRow, 0, len(docs)),
		Stats: stats,
	}
	var slots []ProjectedScalar
	if outProjector != nil {
		slots = make([]ProjectedScalar, len(req.ProjectFields))
	}

	for _, doc := range docs {
		row := LateMaterializedRow{
			ID: bytes.Clone(doc.id),
		}
		if outProjector != nil {
			if _, err := outProjector.Extract(doc.rawDoc, slots); err != nil {
				return res, err
			}
			vals := make([]ProjectedScalar, len(slots))
			for i, sv := range slots {
				if (sv.Kind == ProjectedScalarString || sv.Kind == ProjectedScalarBytes) && len(sv.Bytes) > 0 {
					sv.Bytes = bytes.Clone(sv.Bytes)
				}
				vals[i] = sv
			}
			row.Values = vals
		}
		if req.MaterializeFullDocs {
			if format == DocumentFormatTemplateV1 {
				jsonBytes, err := templateV1StoredDocumentJSON(doc.rawDoc, resolver)
				if err != nil {
					return res, err
				}
				row.Document = jsonBytes
			} else {
				row.Document = bytes.Clone(doc.rawDoc)
			}
			res.Stats.FullDocsMaterialized++
		}
		res.Rows = append(res.Rows, row)
	}
	return res, nil
}
