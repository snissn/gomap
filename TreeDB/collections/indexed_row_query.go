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

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/tree"
)

// IndexedPredicateOp selects the secondary-index predicate operator.
type IndexedPredicateOp string

const (
	IndexedPredicateEq    IndexedPredicateOp = "eq"
	IndexedPredicateIn    IndexedPredicateOp = "in"
	IndexedPredicateRange IndexedPredicateOp = "range"
)

// IndexedPredicateCombinator selects how multiple index predicates combine.
type IndexedPredicateCombinator string

const (
	IndexedPredicateAnd IndexedPredicateCombinator = "and"
	IndexedPredicateOr  IndexedPredicateCombinator = "or"
)

// IndexedScalarPredicate describes one secondary-index predicate (eq, in, range,
// or compound prefix+range) evaluated into a sorted document-ID set.
type IndexedScalarPredicate struct {
	IndexName string
	Op        IndexedPredicateOp
	// Prefix fixes leading equality components on compound ordered v2 indexes.
	Prefix []any
	// Value is used when Op == IndexedPredicateEq.
	Value any
	// Values is used when Op == IndexedPredicateIn.
	Values []any
	// Lower and Upper are used when Op == IndexedPredicateRange.
	Lower IndexRangeBound
	Upper IndexRangeBound
}

// SortedDocIDSet is a compact, sorted, deduplicated set of document IDs
// produced by secondary index evaluation, supporting fast AND intersection and
// OR union. Exported so downstream query planners (e.g. hybrid vector/text/scalar
// planners) can reuse scalar index posting sets directly.
type SortedDocIDSet struct {
	IDs [][]byte
}

// Len returns the number of unique document IDs in the set.
func (s SortedDocIDSet) Len() int {
	return len(s.IDs)
}

// NewSortedDocIDSet sorts and deduplicates raw document IDs into a SortedDocIDSet.
func NewSortedDocIDSet(ids [][]byte) SortedDocIDSet {
	if len(ids) == 0 {
		return SortedDocIDSet{}
	}
	out := make([][]byte, len(ids))
	copy(out, ids)
	sort.Slice(out, func(i, j int) bool {
		return bytes.Compare(out[i], out[j]) < 0
	})
	w := 1
	for i := 1; i < len(out); i++ {
		if !bytes.Equal(out[i], out[w-1]) {
			out[w] = out[i]
			w++
		}
	}
	return SortedDocIDSet{IDs: out[:w]}
}

// IntersectSortedDocIDSets returns the sorted AND intersection of sets.
// Evaluates smallest sets first to minimize comparisons.
func IntersectSortedDocIDSets(sets ...SortedDocIDSet) SortedDocIDSet {
	if len(sets) == 0 {
		return SortedDocIDSet{}
	}
	ordered := make([]SortedDocIDSet, len(sets))
	copy(ordered, sets)
	sort.Slice(ordered, func(i, j int) bool {
		return len(ordered[i].IDs) < len(ordered[j].IDs)
	})
	if len(ordered[0].IDs) == 0 {
		return SortedDocIDSet{}
	}
	acc := ordered[0].IDs
	for sIdx := 1; sIdx < len(ordered); sIdx++ {
		other := ordered[sIdx].IDs
		if len(acc) == 0 || len(other) == 0 {
			return SortedDocIDSet{}
		}
		next := make([][]byte, 0, min(len(acc), len(other)))
		i, j := 0, 0
		for i < len(acc) && j < len(other) {
			cmp := bytes.Compare(acc[i], other[j])
			if cmp == 0 {
				next = append(next, acc[i])
				i++
				j++
			} else if cmp < 0 {
				i++
			} else {
				j++
			}
		}
		acc = next
	}
	return SortedDocIDSet{IDs: acc}
}

// UnionSortedDocIDSets returns the sorted, deduplicated OR union of sets.
func UnionSortedDocIDSets(sets ...SortedDocIDSet) SortedDocIDSet {
	total := 0
	for _, s := range sets {
		total += len(s.IDs)
	}
	if total == 0 {
		return SortedDocIDSet{}
	}
	all := make([][]byte, 0, total)
	for _, s := range sets {
		all = append(all, s.IDs...)
	}
	return NewSortedDocIDSet(all)
}

// IndexedRowQueryRequest configures Collection.QueryRowsWithIndexes.
type IndexedRowQueryRequest struct {
	Predicates     []IndexedScalarPredicate
	Combinator     IndexedPredicateCombinator // defaults to IndexedPredicateAnd
	ProjectFields  []string
	ResidualFilter *IndexPartialFilter
	OrderBy        []SortSpec
	Offset         int
	Limit          int // 0 = unlimited
}

// IndexedRowResult holds one projected row returned by QueryRowsWithIndexes.
type IndexedRowResult struct {
	ID     []byte
	Values []ProjectedScalar
}

// IndexedRowQueryDiagnostics reports execution counters for QueryRowsWithIndexes.
type IndexedRowQueryDiagnostics struct {
	IndexCandidates    int64
	IntersectedDocs    int64
	RowsFetched        int64
	PointerSortedReads int64
}

// IndexedRowQueryResult is returned by Collection.QueryRowsWithIndexes.
type IndexedRowQueryResult struct {
	Rows        []IndexedRowResult
	Diagnostics IndexedRowQueryDiagnostics
}

// EvaluateIndexPredicate evaluates a single secondary-index scalar predicate
// (eq, in, range, or compound prefix+range) into a sorted, deduplicated
// SortedDocIDSet at a single consistent MVCC snapshot.
func (c *Collection) EvaluateIndexPredicate(ctx context.Context, pred IndexedScalarPredicate) (SortedDocIDSet, error) {
	if c == nil {
		return SortedDocIDSet{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return SortedDocIDSet{}, err
	}
	p, policy, bypassRLS, err := c.ResolveRLSPrincipal(ctx)
	if err != nil {
		return SortedDocIDSet{}, err
	}
	set, err := c.evaluateIndexPredicateUnchecked(ctx, pred)
	if err != nil || !policy.Enabled || bypassRLS {
		return set, err
	}
	return c.buildRLSAllowedDocIDSet(ctx, p, policy, &set)
}

func (c *Collection) evaluateIndexPredicateUnchecked(ctx context.Context, pred IndexedScalarPredicate) (SortedDocIDSet, error) {
	if c == nil {
		return SortedDocIDSet{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return SortedDocIDSet{}, err
	}
	if c.nativeJSON != nil {
		return c.evaluateNativeIndexPredicate(ctx, pred)
	}
	return c.evaluateLegacyIndexPredicate(ctx, pred)
}

func (c *Collection) evaluateNativeIndexPredicate(ctx context.Context, pred IndexedScalarPredicate) (out SortedDocIDSet, resultErr error) {
	r, err := c.nativeJSON.Capture(c.name)
	if err != nil {
		return SortedDocIDSet{}, err
	}
	defer func() { resultErr = errors.Join(resultErr, r.Close()) }()
	r.mu.Lock()
	if r.capture == nil || r.failure != nil || r.closing || r.visits == ^uint32(0) {
		r.mu.Unlock()
		return SortedDocIDSet{}, backenddb.ErrClosed
	}
	r.visits++
	defer func() { r.visits--; r.mu.Unlock() }()
	if r.collection == nil {
		return SortedDocIDSet{}, backenddb.ErrNativeSemanticUnsupported
	}
	idx, ok := findIndex(r.meta.Indexes, pred.IndexName)
	if !ok {
		return SortedDocIDSet{}, fmt.Errorf("collections: index %q not found", pred.IndexName)
	}
	ranges, err := predicateScanRanges(idx, pred)
	if err != nil {
		return SortedDocIDSet{}, err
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
			return SortedDocIDSet{}, err
		}
	}
	return NewSortedDocIDSet(ids), nil
}

func (c *Collection) evaluateLegacyIndexPredicate(ctx context.Context, pred IndexedScalarPredicate) (SortedDocIDSet, error) {
	if err := c.flushBufferedNoIndex(); err != nil {
		return SortedDocIDSet{}, err
	}
	domain := c.writeDomain
	if domain != nil {
		domain.mu.RLock()
		defer domain.mu.RUnlock()
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return SortedDocIDSet{}, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()
	catalog, err := c.catalogForSnapshotWithWriteDomainLocked(snap)
	if err != nil {
		return SortedDocIDSet{}, err
	}
	if catalog == nil {
		return SortedDocIDSet{}, errCollectionNotFound
	}
	idx, ok := findIndex(catalog.meta.Indexes, pred.IndexName)
	if !ok {
		return SortedDocIDSet{}, fmt.Errorf("collections: index %q not found", pred.IndexName)
	}
	ranges, err := predicateScanRanges(idx, pred)
	if err != nil {
		return SortedDocIDSet{}, err
	}
	var ids [][]byte
	for _, rng := range ranges {
		err := visitLegacySecondaryIndexRangeWithSnapshotLocked(ctx, snap, catalog, domain, idx.Name, rng.start, rng.end, false, func(key []byte) (bool, error) {
			docID, err := indexKeyDocumentID(idx.ValueType, key)
			if err != nil {
				return false, err
			}
			ids = append(ids, bytes.Clone(docID))
			return true, nil
		})
		if err != nil {
			return SortedDocIDSet{}, err
		}
	}
	return NewSortedDocIDSet(ids), nil
}

// QueryRowsWithIndexes evaluates 1..N secondary index predicates into sorted
// candidate document-ID sets, combines them via AND intersection or OR union,
// resolves primary B+Tree entries at the SAME consistent MVCC snapshot, sorts
// any external value-log ValuePtrs by (FileID, Offset) for sequential
// grouped-frame batch reads, and projects requested fields via RowFieldProjector
// across json, template-v1, and bson.
func (c *Collection) QueryRowsWithIndexes(ctx context.Context, req IndexedRowQueryRequest) (IndexedRowQueryResult, error) {
	if c == nil {
		return IndexedRowQueryResult{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return IndexedRowQueryResult{}, err
	}
	p, policy, bypassRLS, err := c.ResolveRLSPrincipal(ctx)
	if err != nil {
		return IndexedRowQueryResult{}, err
	}
	var rlsCheck func([]byte) (bool, error)
	if policy.Enabled && !bypassRLS {
		rlsCheck = func(rawDoc []byte) (bool, error) {
			return c.CheckRLSRead(ctx, p, policy, rawDoc)
		}
	}
	if len(req.Predicates) == 0 {
		return IndexedRowQueryResult{}, errors.New("collections: QueryRowsWithIndexes requires at least one predicate")
	}
	if req.Offset < 0 {
		return IndexedRowQueryResult{}, errors.New("collections: QueryRowsWithIndexes offset cannot be negative")
	}
	if req.Limit < 0 {
		return IndexedRowQueryResult{}, errors.New("collections: QueryRowsWithIndexes limit cannot be negative")
	}
	if len(req.OrderBy) > 0 || req.Offset > 0 {
		if req.ResidualFilter == nil && rlsCheck == nil {
			return c.queryRowsWithIndexesLateMaterialized(ctx, req)
		}
		return c.queryRowsWithIndexesResidualOrdered(ctx, req, rlsCheck)
	}
	combinator := req.Combinator
	if combinator == "" {
		combinator = IndexedPredicateAnd
	}
	if combinator != IndexedPredicateAnd && combinator != IndexedPredicateOr {
		return IndexedRowQueryResult{}, fmt.Errorf("collections: unsupported predicate combinator %q", combinator)
	}

	var compiledResidual *compiledPartialFilter
	if req.ResidualFilter != nil {
		var err error
		compiledResidual, err = compilePartialFilter(req.ResidualFilter)
		if err != nil {
			return IndexedRowQueryResult{}, fmt.Errorf("collections: invalid residual filter: %w", err)
		}
	}

	// Build unified projector field list: req.ProjectFields + any residual filter fields.
	allFields := make([]string, 0, len(req.ProjectFields)+4)
	fieldToSlot := make(map[string]int, len(req.ProjectFields)+4)
	for _, f := range req.ProjectFields {
		if _, exists := fieldToSlot[f]; !exists {
			fieldToSlot[f] = len(allFields)
			allFields = append(allFields, f)
		}
	}
	if compiledResidual != nil {
		for _, cond := range compiledResidual.conditions {
			if _, exists := fieldToSlot[cond.field]; !exists {
				fieldToSlot[cond.field] = len(allFields)
				allFields = append(allFields, cond.field)
			}
		}
	}

	res, _, err := c.queryRowsWithIndexesWithOrder(ctx, req, combinator, compiledResidual, allFields, fieldToSlot, nil, rlsCheck)
	return res, err
}

// QueryRowsWithIndexes evaluates secondary index predicates and resolves
// matching rows against this view's pinned snapshot without acquiring a new
// snapshot or observing concurrent writes committed after OpenCollectionReadView.
func (v *CollectionReadView) QueryRowsWithIndexes(ctx context.Context, req IndexedRowQueryRequest) (IndexedRowQueryResult, error) {
	if v == nil || v.collection == nil {
		return IndexedRowQueryResult{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return IndexedRowQueryResult{}, err
	}
	var rlsCheck func([]byte) (bool, error)
	if policy := v.collection.RLSPolicy(); policy.Enabled && !v.rlsBypass {
		if v.rlsEnforce {
			rlsCheck = func(rawDoc []byte) (bool, error) {
				return v.collection.CheckRLSRead(v.rlsCtx, v.rlsPrincipal, policy, rawDoc)
			}
		} else {
			p, curPolicy, bypassRLS, err := v.collection.ResolveRLSPrincipal(ctx)
			if err != nil {
				return IndexedRowQueryResult{}, err
			}
			if curPolicy.Enabled && !bypassRLS {
				rlsCheck = func(rawDoc []byte) (bool, error) {
					return v.collection.CheckRLSRead(ctx, p, curPolicy, rawDoc)
				}
			}
		}
	}
	if len(req.Predicates) == 0 {
		return IndexedRowQueryResult{}, errors.New("collections: QueryRowsWithIndexes requires at least one predicate")
	}
	if req.Offset < 0 {
		return IndexedRowQueryResult{}, errors.New("collections: QueryRowsWithIndexes offset cannot be negative")
	}
	if req.Limit < 0 {
		return IndexedRowQueryResult{}, errors.New("collections: QueryRowsWithIndexes limit cannot be negative")
	}
	if len(req.OrderBy) > 0 || req.Offset > 0 {
		return IndexedRowQueryResult{}, errors.New("collections: CollectionReadView.QueryRowsWithIndexes does not support OrderBy or Offset")
	}
	combinator := req.Combinator
	if combinator == "" {
		combinator = IndexedPredicateAnd
	}
	if combinator != IndexedPredicateAnd && combinator != IndexedPredicateOr {
		return IndexedRowQueryResult{}, fmt.Errorf("collections: unsupported predicate combinator %q", combinator)
	}
	var compiledResidual *compiledPartialFilter
	if req.ResidualFilter != nil {
		var err error
		compiledResidual, err = compilePartialFilter(req.ResidualFilter)
		if err != nil {
			return IndexedRowQueryResult{}, fmt.Errorf("collections: invalid residual filter: %w", err)
		}
	}
	allFields := make([]string, 0, len(req.ProjectFields)+4)
	fieldToSlot := make(map[string]int, len(req.ProjectFields)+4)
	for _, f := range req.ProjectFields {
		if _, exists := fieldToSlot[f]; !exists {
			fieldToSlot[f] = len(allFields)
			allFields = append(allFields, f)
		}
	}
	if compiledResidual != nil {
		for _, cond := range compiledResidual.conditions {
			if _, exists := fieldToSlot[cond.field]; !exists {
				fieldToSlot[cond.field] = len(allFields)
				allFields = append(allFields, cond.field)
			}
		}
	}
	if v.nativeRead != nil {
		if v.closed {
			return IndexedRowQueryResult{}, backenddb.ErrClosed
		}
		res, _, err := v.collection.queryNativeReadRowsWithIndexes(ctx, v.nativeRead, req, combinator, compiledResidual, allFields, fieldToSlot, nil, rlsCheck)
		return res, err
	}
	if err := v.validateOpen(); err != nil {
		return IndexedRowQueryResult{}, err
	}
	endForegroundRead := v.beginForegroundRead()
	defer endForegroundRead()
	res, _, err := v.collection.queryLegacySnapshotRowsWithIndexes(ctx, v.snapshot, v.catalog, nil, nil, req, combinator, compiledResidual, allFields, fieldToSlot, nil, rlsCheck)
	return res, err
}

func (c *Collection) queryRowsWithIndexesWithOrder(
	ctx context.Context,
	req IndexedRowQueryRequest,
	combinator IndexedPredicateCombinator,
	compiledResidual *compiledPartialFilter,
	allFields []string,
	fieldToSlot map[string]int,
	orderFields []string,
	rlsCheck func([]byte) (bool, error),
) (IndexedRowQueryResult, [][]ProjectedScalar, error) {
	if c.nativeJSON != nil {
		return c.queryNativeRowsWithIndexes(ctx, req, combinator, compiledResidual, allFields, fieldToSlot, orderFields, rlsCheck)
	}
	return c.queryLegacyRowsWithIndexes(ctx, req, combinator, compiledResidual, allFields, fieldToSlot, orderFields, rlsCheck)
}

func predicateScanRanges(idx IndexDefinition, pred IndexedScalarPredicate) ([]rawKeyRange, error) {
	switch pred.Op {
	case IndexedPredicateEq:
		if idx.ValueType == IndexValueBSONOrderedV2 {
			prefix := make([]any, 0, len(pred.Prefix)+1)
			prefix = append(prefix, pred.Prefix...)
			prefix = append(prefix, pred.Value)
			start, end, empty, err := coveringQueryScanBounds(idx, prefix, IndexRangeBound{Unbounded: true}, IndexRangeBound{Unbounded: true})
			if err != nil || empty {
				return nil, err
			}
			return []rawKeyRange{{start: start, end: end}}, nil
		}
		if len(pred.Prefix) > 0 {
			return nil, errors.New("collections: prefix predicates require an ordered v2 index")
		}
		enc, err := encodeIndexScalar(idx.ValueType, pred.Value)
		if err != nil {
			return nil, err
		}
		return []rawKeyRange{{start: enc, end: prefixEnd(enc)}}, nil

	case IndexedPredicateIn:
		if len(pred.Values) == 0 {
			return nil, nil
		}
		out := make([]rawKeyRange, 0, len(pred.Values))
		for _, val := range pred.Values {
			sub, err := predicateScanRanges(idx, IndexedScalarPredicate{
				IndexName: pred.IndexName,
				Op:        IndexedPredicateEq,
				Prefix:    pred.Prefix,
				Value:     val,
			})
			if err != nil {
				return nil, err
			}
			out = append(out, sub...)
		}
		return out, nil

	case IndexedPredicateRange:
		start, end, empty, err := coveringQueryScanBounds(idx, pred.Prefix, pred.Lower, pred.Upper)
		if err != nil || empty {
			return nil, err
		}
		return []rawKeyRange{{start: start, end: end}}, nil

	default:
		return nil, fmt.Errorf("collections: unsupported indexed predicate op %q", pred.Op)
	}
}

type resolvedPrimaryDoc struct {
	idIndex       int
	id            []byte
	entry         node.LeafEntry
	isPtr         bool
	reconstructed bool
	rawDoc        []byte
}

func (c *Collection) queryNativeRowsWithIndexes(
	ctx context.Context,
	req IndexedRowQueryRequest,
	combinator IndexedPredicateCombinator,
	compiledResidual *compiledPartialFilter,
	allFields []string,
	fieldToSlot map[string]int,
	orderFields []string,
	rlsCheck func([]byte) (bool, error),
) (res IndexedRowQueryResult, orderKeys [][]ProjectedScalar, resultErr error) {
	r, err := c.nativeJSON.Capture(c.name)
	if err != nil {
		return res, nil, err
	}
	defer func() { resultErr = errors.Join(resultErr, r.Close()) }()
	return c.queryNativeReadRowsWithIndexes(ctx, r, req, combinator, compiledResidual, allFields, fieldToSlot, orderFields, rlsCheck)
}

func (c *Collection) queryNativeReadRowsWithIndexes(
	ctx context.Context,
	r *NativeJSONRead,
	req IndexedRowQueryRequest,
	combinator IndexedPredicateCombinator,
	compiledResidual *compiledPartialFilter,
	allFields []string,
	fieldToSlot map[string]int,
	orderFields []string,
	rlsCheck func([]byte) (bool, error),
) (res IndexedRowQueryResult, orderKeys [][]ProjectedScalar, resultErr error) {
	r.mu.Lock()
	if r.capture == nil || r.failure != nil || r.closing || r.visits == ^uint32(0) {
		r.mu.Unlock()
		return res, nil, backenddb.ErrClosed
	}
	r.visits++
	locked := true
	unlockRead := func() {
		if locked {
			r.visits--
			r.mu.Unlock()
			locked = false
		}
	}
	defer unlockRead()
	if r.collection == nil {
		return res, nil, backenddb.ErrNativeSemanticUnsupported
	}

	// 1. Evaluate all secondary index predicates at this single snapshot.
	sets := make([]SortedDocIDSet, len(req.Predicates))
	for i, pred := range req.Predicates {
		idx, ok := findIndex(r.meta.Indexes, pred.IndexName)
		if !ok {
			return res, nil, fmt.Errorf("collections: index %q not found", pred.IndexName)
		}
		ranges, err := predicateScanRanges(idx, pred)
		if err != nil {
			return res, nil, err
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
				return res, nil, err
			}
		}
		sets[i] = NewSortedDocIDSet(ids)
		res.Diagnostics.IndexCandidates += int64(sets[i].Len())
	}

	var winners SortedDocIDSet
	if combinator == IndexedPredicateAnd {
		winners = IntersectSortedDocIDSets(sets...)
	} else {
		winners = UnionSortedDocIDSets(sets...)
	}
	res.Diagnostics.IntersectedDocs = int64(winners.Len())
	if winners.Len() == 0 {
		return res, nil, nil
	}

	// 2. Resolve primary B+Tree entries for winning IDs at the SAME snapshot.
	primDomain, ok := r.collection.domains.Get("primary")
	if !ok {
		return res, nil, nil
	}
	primRead, err := newNativeDomainRead(primDomain, r.capture.Snapshot())
	if err != nil {
		return res, nil, err
	}
	scratch, err := r.physicalScratch()
	if err != nil {
		return res, nil, err
	}

	earlyStopDocs := 0
	if req.Limit > 0 && compiledResidual == nil && len(req.OrderBy) == 0 && rlsCheck == nil {
		if req.Offset >= 0 && req.Offset <= math.MaxInt-req.Limit {
			earlyStopDocs = req.Offset + req.Limit
		}
	}
	initDocCap := winners.Len()
	if earlyStopDocs > 0 && earlyStopDocs < initDocCap {
		initDocCap = earlyStopDocs
	}
	docs := make([]resolvedPrimaryDoc, 0, initDocCap)
	ptrIndices := make([]int, 0)
	typedMeta := nativeTypedMeta(r.meta)
	for i, id := range winners.IDs {
		if err := ctx.Err(); err != nil {
			return res, nil, err
		}
		if typedMeta {
			if val, handled, err := r.pendingTypedValueLocked(id, true, nil); err != nil {
				return res, nil, err
			} else if handled {
				if val != nil {
					docs = append(docs, resolvedPrimaryDoc{
						idIndex:       i,
						id:            id,
						rawDoc:        val,
						reconstructed: true,
					})
					if earlyStopDocs > 0 && len(docs) >= earlyStopDocs {
						break
					}
				}
				continue
			}
		}
		entry, err := primRead.getEntry(id, scratch, r.readLeaf)
		if err != nil {
			if errors.Is(err, tree.ErrKeyNotFound) {
				continue
			}
			return res, nil, err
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
		if earlyStopDocs > 0 && len(docs) >= earlyStopDocs {
			break
		}
	}

	// 3. Sort external ValuePtr reads by (FileID, Offset) for sequential
	// grouped-frame batch reads from the value log.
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
			return res, nil, backenddb.ErrNativeSemanticUnsupported
		}
		valInto, hasValInto := r.capture.(nativePhysicalValueIntoReader)
		var valBuf []byte
		for _, idx := range ptrIndices {
			if err := ctx.Err(); err != nil {
				return res, nil, err
			}
			ptr := docs[idx].entry.ValuePtr
			var val []byte
			if hasValInto {
				valBuf, err = valInto.NativeValueAtPointerInto(ptr, valBuf[:0], nil)
				if err != nil {
					return res, nil, err
				}
				val = bytes.Clone(valBuf)
			} else {
				val, err = physicalVal.NativeValueAtPointer(ptr, nil)
				if err != nil {
					return res, nil, err
				}
			}
			docs[idx].rawDoc = val
			res.Diagnostics.PointerSortedReads++
		}
	}
	if nativeColumnNeedsReconstruct(&r.meta) {
		for i := range docs {
			if err := ctx.Err(); err != nil {
				return res, nil, err
			}
			if docs[i].reconstructed {
				continue
			}
			reconstructed, err := r.reconstructColumnDocument(docs[i].id, docs[i].rawDoc)
			if err != nil {
				return res, nil, err
			}
			docs[i].rawDoc = reconstructed
		}
	}

	// Release r.mu before constructing/running RowFieldProjector while keeping r
	// open so template-v1 lookups bind to this exact same MVCC snapshot without
	// re-entering r.mu.
	unlockRead()
	var projector *RowFieldProjector
	if len(allFields) > 0 {
		projector, err = c.newRowFieldProjectorWithNativeRead(allFields, RowFieldProjectorOptions{}, r)
		if err != nil {
			return res, nil, err
		}
		defer func() { resultErr = errors.Join(resultErr, projector.Close()) }()
	}

	var orderProjector *RowFieldProjector
	if len(orderFields) > 0 {
		orderProjector, err = c.newRowFieldProjectorWithNativeRead(orderFields, RowFieldProjectorOptions{NormalizeExtendedJSONNumbers: true}, r)
		if err != nil {
			return res, nil, err
		}
		defer func() { resultErr = errors.Join(resultErr, orderProjector.Close()) }()
	}

	// 4. Project fields via RowFieldProjector, apply optional ResidualFilter & Limit.
	return projectResolvedPrimaryDocs(docs, req, compiledResidual, projector, allFields, fieldToSlot, orderProjector, len(orderFields), res.Diagnostics, rlsCheck)
}

func (c *Collection) queryLegacyRowsWithIndexes(
	ctx context.Context,
	req IndexedRowQueryRequest,
	combinator IndexedPredicateCombinator,
	compiledResidual *compiledPartialFilter,
	allFields []string,
	fieldToSlot map[string]int,
	orderFields []string,
	rlsCheck func([]byte) (bool, error),
) (IndexedRowQueryResult, [][]ProjectedScalar, error) {
	const maxConcurrentRetries = 32
	for attempt := 0; attempt < maxConcurrentRetries; attempt++ {
		res, keys, err := c.queryLegacyRowsWithIndexesOnce(ctx, req, combinator, compiledResidual, allFields, fieldToSlot, orderFields, rlsCheck)
		if err == nil || (!errors.Is(err, ErrConcurrentMutation) && !isConcurrentRootModification(err)) {
			return res, keys, err
		}
		if err := ctx.Err(); err != nil {
			return IndexedRowQueryResult{}, nil, err
		}
		runtime.Gosched()
	}
	return c.queryLegacyRowsWithIndexesOnce(ctx, req, combinator, compiledResidual, allFields, fieldToSlot, orderFields, rlsCheck)
}

func (c *Collection) queryLegacyRowsWithIndexesOnce(
	ctx context.Context,
	req IndexedRowQueryRequest,
	combinator IndexedPredicateCombinator,
	compiledResidual *compiledPartialFilter,
	allFields []string,
	fieldToSlot map[string]int,
	orderFields []string,
	rlsCheck func([]byte) (bool, error),
) (IndexedRowQueryResult, [][]ProjectedScalar, error) {
	var res IndexedRowQueryResult
	if err := c.flushBufferedWrites(); err != nil {
		return res, nil, err
	}
	domain := c.writeDomain
	domainLocked := false
	unlockDomain := func() {
		if domainLocked {
			domain.mu.RUnlock()
			domainLocked = false
		}
	}
	if domain != nil {
		domain.mu.RLock()
		domainLocked = true
		defer unlockDomain()
		if domain.count != 0 {
			return res, nil, ErrConcurrentMutation
		}
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return res, nil, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()
	catalog, err := c.catalogForSnapshotWithWriteDomainLocked(snap)
	if err != nil {
		return res, nil, err
	}
	if catalog == nil {
		return res, nil, errCollectionNotFound
	}
	return c.queryLegacySnapshotRowsWithIndexes(ctx, snap, catalog, domain, unlockDomain, req, combinator, compiledResidual, allFields, fieldToSlot, orderFields, rlsCheck)
}

func (c *Collection) queryLegacySnapshotRowsWithIndexes(
	ctx context.Context,
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	domain *collectionWriteDomain,
	unlockDomain func(),
	req IndexedRowQueryRequest,
	combinator IndexedPredicateCombinator,
	compiledResidual *compiledPartialFilter,
	allFields []string,
	fieldToSlot map[string]int,
	orderFields []string,
	rlsCheck func([]byte) (bool, error),
) (res IndexedRowQueryResult, orderKeys [][]ProjectedScalar, resultErr error) {
	// 1. Evaluate all secondary index predicates at this single snapshot.
	sets := make([]SortedDocIDSet, len(req.Predicates))
	for i, pred := range req.Predicates {
		idx, ok := findIndex(catalog.meta.Indexes, pred.IndexName)
		if !ok {
			return res, nil, fmt.Errorf("collections: index %q not found", pred.IndexName)
		}
		ranges, err := predicateScanRanges(idx, pred)
		if err != nil {
			return res, nil, err
		}
		var ids [][]byte
		for _, rng := range ranges {
			err := visitLegacySecondaryIndexRangeWithSnapshotLocked(ctx, snap, catalog, domain, idx.Name, rng.start, rng.end, false, func(key []byte) (bool, error) {
				docID, err := indexKeyDocumentID(idx.ValueType, key)
				if err != nil {
					return false, err
				}
				ids = append(ids, bytes.Clone(docID))
				return true, nil
			})
			if err != nil {
				return res, nil, err
			}
		}
		sets[i] = NewSortedDocIDSet(ids)
		res.Diagnostics.IndexCandidates += int64(sets[i].Len())
	}

	var winners SortedDocIDSet
	if combinator == IndexedPredicateAnd {
		winners = IntersectSortedDocIDSets(sets...)
	} else {
		winners = UnionSortedDocIDSets(sets...)
	}
	res.Diagnostics.IntersectedDocs = int64(winners.Len())
	if winners.Len() == 0 {
		return res, nil, nil
	}

	// 2. Resolve primary B+Tree entries for winning IDs at the SAME snapshot.
	primRootName := collectionPrimaryRootName(catalog.meta.Name)
	earlyStopDocs := 0
	if req.Limit > 0 && compiledResidual == nil && len(req.OrderBy) == 0 && rlsCheck == nil {
		if req.Offset >= 0 && req.Offset <= math.MaxInt-req.Limit {
			earlyStopDocs = req.Offset + req.Limit
		}
	}
	initDocCap := winners.Len()
	if earlyStopDocs > 0 && earlyStopDocs < initDocCap {
		initDocCap = earlyStopDocs
	}
	docs := make([]resolvedPrimaryDoc, 0, initDocCap)
	ptrIndices := make([]int, 0)
	for i, id := range winners.IDs {
		if err := ctx.Err(); err != nil {
			return res, nil, err
		}
		entry, _, err := collectionGetEntryAtCatalogRoot(snap, catalog, primRootName, id)
		if err != nil {
			if errors.Is(err, tree.ErrKeyNotFound) {
				continue
			}
			return res, nil, err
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
		if earlyStopDocs > 0 && len(docs) >= earlyStopDocs {
			break
		}
	}

	// 3. Sort external ValuePtr reads by (FileID, Offset).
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
				return res, nil, err
			}
			val, err := c.db.ReadValueLogRecordAppend(docs[idx].entry.ValuePtr, nil)
			if err != nil {
				return res, nil, err
			}
			docs[idx].rawDoc = val
			res.Diagnostics.PointerSortedReads++
		}
	}
	if columnStoreCanReconstructDocument(catalog.meta) {
		for i := range docs {
			if err := ctx.Err(); err != nil {
				return res, nil, err
			}
			reconstructed, err := c.reconstructColumnDocumentAtSnapshot(snap, catalog, docs[i].id, docs[i].rawDoc)
			if err != nil {
				return res, nil, err
			}
			docs[i].rawDoc = reconstructed
		}
	}

	// Release domain.mu before constructing RowFieldProjector so template-v1
	// buffer cloning never re-enters domain.mu.RLock while a writer is queued.
	if unlockDomain != nil {
		unlockDomain()
	}
	var (
		projector *RowFieldProjector
		err       error
	)
	if len(allFields) > 0 {
		projector, err = c.newRowFieldProjectorWithSnapshot(allFields, RowFieldProjectorOptions{}, snap, catalog)
		if err != nil {
			return res, nil, err
		}
		defer func() { _ = projector.Close() }()
	}
	var orderProjector *RowFieldProjector
	if len(orderFields) > 0 {
		orderProjector, err = c.newRowFieldProjectorWithSnapshot(orderFields, RowFieldProjectorOptions{NormalizeExtendedJSONNumbers: true}, snap, catalog)
		if err != nil {
			return res, nil, err
		}
		defer func() { _ = orderProjector.Close() }()
	}
	return projectResolvedPrimaryDocs(docs, req, compiledResidual, projector, allFields, fieldToSlot, orderProjector, len(orderFields), res.Diagnostics, rlsCheck)
}

func projectResolvedPrimaryDocs(
	docs []resolvedPrimaryDoc,
	req IndexedRowQueryRequest,
	compiledResidual *compiledPartialFilter,
	projector *RowFieldProjector,
	allFields []string,
	fieldToSlot map[string]int,
	orderProjector *RowFieldProjector,
	numOrderFields int,
	diag IndexedRowQueryDiagnostics,
	rlsCheck func([]byte) (bool, error),
) (IndexedRowQueryResult, [][]ProjectedScalar, error) {
	res := IndexedRowQueryResult{Diagnostics: diag}
	slots := make([]ProjectedScalar, len(allFields))
	var orderSlots []ProjectedScalar
	var orderKeys [][]ProjectedScalar
	if orderProjector != nil && numOrderFields > 0 {
		orderSlots = make([]ProjectedScalar, numOrderFields)
		orderKeys = make([][]ProjectedScalar, 0, len(docs))
	}
	outSlots := make([]int, len(req.ProjectFields))
	for i, f := range req.ProjectFields {
		outSlots[i] = fieldToSlot[f]
	}

	for _, doc := range docs {
		if req.Limit > 0 && len(res.Rows) >= req.Limit {
			break
		}
		if rlsCheck != nil {
			allowed, err := rlsCheck(doc.rawDoc)
			if err != nil {
				return res, nil, err
			}
			if !allowed {
				continue
			}
		}
		res.Diagnostics.RowsFetched++
		if projector != nil {
			if _, err := projector.Extract(doc.rawDoc, slots); err != nil {
				return res, nil, err
			}
			if compiledResidual != nil {
				matched, needsFallback := compiledResidual.matchesProjectedSlots(slots, fieldToSlot)
				if needsFallback {
					var resolver templateV1Resolver
					if projector.shared != nil {
						if projector.shared.nativeRead != nil {
							resolver = projector.shared.nativeRead.templateResolver(func(uint64) error { return nil })
						} else {
							resolver = projector.shared.templateResolver
						}
					}
					var err error
					matched, err = compiledResidual.matchesDocumentBytes(doc.rawDoc, projector.format, resolver)
					if err != nil {
						return res, nil, err
					}
				}
				if !matched {
					continue
				}
			}
		}
		rowVals := make([]ProjectedScalar, len(outSlots))
		for i, slotIdx := range outSlots {
			sv := slots[slotIdx]
			if (sv.Kind == ProjectedScalarString || sv.Kind == ProjectedScalarBytes) && len(sv.Bytes) > 0 {
				sv.Bytes = bytes.Clone(sv.Bytes)
			}
			rowVals[i] = sv
		}
		if orderProjector != nil && numOrderFields > 0 {
			if _, err := orderProjector.Extract(doc.rawDoc, orderSlots); err != nil {
				return res, nil, err
			}
			k := make([]ProjectedScalar, numOrderFields)
			for i := 0; i < numOrderFields; i++ {
				sv := orderSlots[i]
				if (sv.Kind == ProjectedScalarString || sv.Kind == ProjectedScalarBytes) && len(sv.Bytes) > 0 {
					sv.Bytes = bytes.Clone(sv.Bytes)
				}
				k[i] = sv
			}
			orderKeys = append(orderKeys, k)
		}
		res.Rows = append(res.Rows, IndexedRowResult{
			ID:     bytes.Clone(doc.id),
			Values: rowVals,
		})
	}
	return res, orderKeys, nil
}

func partialFilterToScalarFilterExpr(compiled *compiledPartialFilter) (*ScalarFilterExpr, error) {
	if compiled == nil || len(compiled.conditions) == 0 {
		return nil, nil
	}
	convertScalar := func(v partialScalarValue) (ProjectedScalar, error) {
		switch v.kind {
		case partialScalarNull:
			return ScalarNull(), nil
		case partialScalarBool:
			return ScalarBool(v.b), nil
		case partialScalarInt64:
			return ScalarInt64(v.i64), nil
		case partialScalarFloat64:
			return ScalarFloat64(v.f64), nil
		case partialScalarString:
			return ScalarString(v.str), nil
		default:
			return ProjectedScalar{}, fmt.Errorf("collections: unsupported residual scalar kind %d", v.kind)
		}
	}
	children := make([]ScalarFilterExpr, 0, len(compiled.conditions))
	for _, cond := range compiled.conditions {
		switch cond.op {
		case IndexPartialOpExists:
			children = append(children, FilterExists(cond.field, cond.value.b))
		case IndexPartialOpIsNull:
			if cond.value.b {
				children = append(children, FilterOr(
					FilterExists(cond.field, false),
					FilterLeaf(cond.field, ScalarFilterOpEq, ScalarNull()),
				))
			} else {
				children = append(children, FilterAnd(
					FilterExists(cond.field, true),
					FilterLeaf(cond.field, ScalarFilterOpNe, ScalarNull()),
				))
			}
		case IndexPartialOpIn:
			vals := make([]ProjectedScalar, len(cond.values))
			for i, v := range cond.values {
				sv, err := convertScalar(v)
				if err != nil {
					return nil, err
				}
				vals[i] = sv
			}
			children = append(children, FilterIn(cond.field, vals...))
		default:
			var op ScalarFilterOp
			switch cond.op {
			case IndexPartialOpEq:
				op = ScalarFilterOpEq
			case IndexPartialOpNe:
				op = ScalarFilterOpNe
			case IndexPartialOpGt:
				op = ScalarFilterOpGt
			case IndexPartialOpGte:
				op = ScalarFilterOpGte
			case IndexPartialOpLt:
				op = ScalarFilterOpLt
			case IndexPartialOpLte:
				op = ScalarFilterOpLte
			default:
				return nil, fmt.Errorf("collections: unsupported residual filter op %q", cond.op)
			}
			sv, err := convertScalar(cond.value)
			if err != nil {
				return nil, err
			}
			children = append(children, FilterLeaf(cond.field, op, sv))
		}
	}
	if len(children) == 1 {
		return &children[0], nil
	}
	expr := FilterAnd(children...)
	return &expr, nil
}

func (c *Collection) queryRowsWithIndexesLateMaterialized(ctx context.Context, req IndexedRowQueryRequest) (IndexedRowQueryResult, error) {
	var filterExpr *ScalarFilterExpr
	if req.ResidualFilter != nil {
		compiled, err := compilePartialFilter(req.ResidualFilter)
		if err != nil {
			return IndexedRowQueryResult{}, fmt.Errorf("collections: invalid residual filter: %w", err)
		}
		filterExpr, err = partialFilterToScalarFilterExpr(compiled)
		if err != nil {
			return IndexedRowQueryResult{}, err
		}
	}
	lmRes, err := c.QueryLateMaterialized(ctx, LateMaterializedQueryRequest{
		IndexPredicates: req.Predicates,
		IndexCombinator: req.Combinator,
		Filter:          filterExpr,
		OrderBy:         req.OrderBy,
		Offset:          req.Offset,
		Limit:           req.Limit,
		ProjectFields:   req.ProjectFields,
	})
	if err != nil {
		return IndexedRowQueryResult{}, err
	}
	out := IndexedRowQueryResult{
		Rows: make([]IndexedRowResult, len(lmRes.Rows)),
		Diagnostics: IndexedRowQueryDiagnostics{
			IndexCandidates:    lmRes.Stats.IndexCandidates,
			IntersectedDocs:    lmRes.Stats.RowsExamined,
			RowsFetched:        int64(len(lmRes.Rows)),
			PointerSortedReads: lmRes.Stats.PointerSortedReads,
		},
	}
	for i, r := range lmRes.Rows {
		out.Rows[i] = IndexedRowResult{
			ID:     r.ID,
			Values: r.Values,
		}
	}
	return out, nil
}

func (c *Collection) queryRowsWithIndexesResidualOrdered(ctx context.Context, req IndexedRowQueryRequest, rlsCheck func([]byte) (bool, error)) (IndexedRowQueryResult, error) {
	if c == nil {
		return IndexedRowQueryResult{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return IndexedRowQueryResult{}, err
	}
	if len(req.Predicates) == 0 {
		return IndexedRowQueryResult{}, errors.New("collections: QueryRowsWithIndexes requires at least one predicate")
	}
	for _, spec := range req.OrderBy {
		if strings.TrimSpace(spec.Field) == "" {
			return IndexedRowQueryResult{}, errors.New("collections: OrderBy field cannot be empty")
		}
	}
	combinator := req.Combinator
	if combinator == "" {
		combinator = IndexedPredicateAnd
	}
	if combinator != IndexedPredicateAnd && combinator != IndexedPredicateOr {
		return IndexedRowQueryResult{}, fmt.Errorf("collections: unsupported indexed predicate combinator %q", combinator)
	}
	var compiledResidual *compiledPartialFilter
	if req.ResidualFilter != nil {
		var err error
		compiledResidual, err = compilePartialFilter(req.ResidualFilter)
		if err != nil {
			return IndexedRowQueryResult{}, err
		}
	}
	allFields := make([]string, 0, len(req.ProjectFields))
	fieldToSlot := make(map[string]int, len(req.ProjectFields))
	for _, f := range req.ProjectFields {
		if _, exists := fieldToSlot[f]; !exists {
			fieldToSlot[f] = len(allFields)
			allFields = append(allFields, f)
		}
	}
	if compiledResidual != nil {
		for _, cond := range compiledResidual.conditions {
			if _, exists := fieldToSlot[cond.field]; !exists {
				fieldToSlot[cond.field] = len(allFields)
				allFields = append(allFields, cond.field)
			}
		}
	}
	orderFields := make([]string, len(req.OrderBy))
	for i, spec := range req.OrderBy {
		orderFields[i] = spec.Field
	}
	inner := req
	inner.OrderBy = nil
	inner.Offset = 0
	inner.Limit = 0
	res, keys, err := c.queryRowsWithIndexesWithOrder(ctx, inner, combinator, compiledResidual, allFields, fieldToSlot, orderFields, rlsCheck)
	if err != nil {
		return IndexedRowQueryResult{}, err
	}
	if len(req.OrderBy) > 0 && len(res.Rows) > 1 {
		order := make([]int, len(res.Rows))
		for i := range order {
			order[i] = i
		}
		sort.Slice(order, func(i, j int) bool {
			ai, aj := order[i], order[j]
			return compareTopKKeysAndID(keys[ai], res.Rows[ai].ID, keys[aj], res.Rows[aj].ID, req.OrderBy) < 0
		})
		sorted := make([]IndexedRowResult, len(res.Rows))
		for i, idx := range order {
			sorted[i] = res.Rows[idx]
		}
		res.Rows = sorted
	}
	if req.Offset >= len(res.Rows) {
		res.Rows = nil
	} else {
		res.Rows = res.Rows[req.Offset:]
		if req.Limit > 0 && len(res.Rows) > req.Limit {
			res.Rows = res.Rows[:req.Limit]
		}
	}
	return res, nil
}
