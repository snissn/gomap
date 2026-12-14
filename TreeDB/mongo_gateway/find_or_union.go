package mongogateway

import (
	"errors"
	"fmt"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

const orUnionDefaultFetchBatchSize = 128

var errOrUnionStop = errors.New("mongo gateway or union early stop")

type orUnionBranchKind uint8

const (
	orUnionBranchEmpty orUnionBranchKind = iota + 1
	orUnionBranchPrimary
	orUnionBranchIndexEq
	orUnionBranchIndexRange
)

type orUnionBranchPlan struct {
	kind      orUnionBranchKind
	pred      findPredicate
	idx       collections.IndexDefinition
	rangeOpts collections.IndexRangeOptions
}

type orUnionPlan struct {
	branches []orUnionBranchPlan
	allEmpty bool
}

// planOrUnion determines whether every branch in plan.orBranches can be served
// by a primary _id lookup, a usable single-field secondary index (equality,
// $in, range, or anchored $regex prefix), or is provably empty. If any branch
// lacks a usable candidate path, ok is false and the caller must fall back to
// bounded_scan.
func planOrUnion(meta collections.CollectionMeta, plan findPlan) (orUnionPlan, bool, error) {
	if len(plan.orBranches) == 0 || plan.hint.present {
		return orUnionPlan{}, false, nil
	}
	branches := make([]orUnionBranchPlan, len(plan.orBranches))
	var combined []findPredicate
	if len(plan.predicates) > 0 {
		combined = make([]findPredicate, 0, len(plan.predicates)+4)
	}
	allEmpty := true
	for i, branch := range plan.orBranches {
		preds := branch
		if len(plan.predicates) > 0 {
			combined = append(combined[:0], branch...)
			combined = append(combined, plan.predicates...)
			preds = combined
		}
		bp, ok, err := planOrUnionBranch(meta, preds, plan.norBranches)
		if err != nil {
			return orUnionPlan{}, false, err
		}
		if !ok {
			return orUnionPlan{}, false, nil
		}
		branches[i] = bp
		if bp.kind != orUnionBranchEmpty {
			allEmpty = false
		}
	}
	return orUnionPlan{branches: branches, allEmpty: allEmpty}, true, nil
}

func isFiniteConcreteScalarRawValue(v bson.RawValue) bool {
	switch v.Type {
	case bson.TypeInt32, bson.TypeInt64, bson.TypeString, bson.TypeBoolean, bson.TypeDateTime, bson.TypeObjectID, bson.TypeTimestamp, bson.TypeBinary:
		return true
	case bson.TypeDouble:
		f, ok := v.DoubleOK()
		return ok && f == f // exclude NaN
	case bson.TypeDecimal128:
		_, nonFinite := rawNumberNonFiniteRank(v)
		return !nonFinite
	default:
		return false
	}
}

func rawValuesSameCompareBracket(a, b bson.RawValue) bool {
	if a.IsNumber() && b.IsNumber() {
		return true
	}
	return a.Type == b.Type
}

// rawScalarSatisfiesPositiveScalarPred reports whether a concrete finite scalar
// value provably satisfies a positive scalar comparison predicate (ignoring
// pred.negate). Used only to prove contradiction with $not / $nor / $ne / $nin:
// even if the field holds an array containing val, matching the inner positive
// predicate guarantees the negated predicate is false.
func rawScalarSatisfiesPositiveScalarPred(val bson.RawValue, pred findPredicate) bool {
	if !isFiniteConcreteScalarRawValue(val) {
		return false
	}
	switch pred.op {
	case findPredicateEq:
		if len(pred.values) != 1 || !isFiniteConcreteScalarRawValue(pred.values[0]) {
			return false
		}
		if !rawValuesSameCompareBracket(val, pred.values[0]) {
			return false
		}
		return compareRawValues(val, pred.values[0]) == 0
	case findPredicateIn:
		for _, candidate := range pred.values {
			if isFiniteConcreteScalarRawValue(candidate) && rawValuesSameCompareBracket(val, candidate) && compareRawValues(val, candidate) == 0 {
				return true
			}
		}
		return false
	case findPredicateLT, findPredicateLTE, findPredicateGT, findPredicateGTE:
		if len(pred.values) != 1 || !isFiniteConcreteScalarRawValue(pred.values[0]) {
			return false
		}
		if !rawValuesSameCompareBracket(val, pred.values[0]) {
			return false
		}
		cmp := compareRawValues(val, pred.values[0])
		switch pred.op {
		case findPredicateLT:
			return cmp < 0
		case findPredicateLTE:
			return cmp <= 0
		case findPredicateGT:
			return cmp > 0
		case findPredicateGTE:
			return cmp >= 0
		}
	}
	return false
}

func orUnionEqContradictsNegations(field string, val bson.RawValue, predicates []findPredicate, norBranches [][]findPredicate) bool {
	if !isFiniteConcreteScalarRawValue(val) {
		return false
	}
	for _, p := range predicates {
		if p.field != field {
			continue
		}
		if p.negate {
			if rawScalarSatisfiesPositiveScalarPred(val, p) {
				return true
			}
			continue
		}
		switch p.op {
		case findPredicateNE:
			if len(p.values) == 1 && isFiniteConcreteScalarRawValue(p.values[0]) && rawValuesSameCompareBracket(val, p.values[0]) && compareRawValues(val, p.values[0]) == 0 {
				return true
			}
		case findPredicateNIN:
			for _, candidate := range p.values {
				if isFiniteConcreteScalarRawValue(candidate) && rawValuesSameCompareBracket(val, candidate) && compareRawValues(val, candidate) == 0 {
					return true
				}
			}
		}
	}
	for _, nb := range norBranches {
		if len(nb) != 1 || nb[0].negate || nb[0].field != field {
			continue
		}
		if rawScalarSatisfiesPositiveScalarPred(val, nb[0]) {
			return true
		}
	}
	return false
}

func planOrUnionBranch(meta collections.CollectionMeta, predicates []findPredicate, norBranches [][]findPredicate) (orUnionBranchPlan, bool, error) {
	for _, pred := range predicates {
		if !pred.negate && pred.op == findPredicateIn && len(pred.values) == 0 {
			return orUnionBranchPlan{kind: orUnionBranchEmpty}, true, nil
		}
		if !pred.negate && pred.op == findPredicateEq && len(pred.values) == 1 {
			if orUnionEqContradictsNegations(pred.field, pred.values[0], predicates, norBranches) {
				return orUnionBranchPlan{kind: orUnionBranchEmpty}, true, nil
			}
		}
	}

	primaryPred, hasPrimary := primaryCandidatePredicate(predicates)
	if hasPrimary && !orUnionPrimaryPredicateExact(primaryPred) {
		hasPrimary = false
	}

	var (
		bestEq    orUnionBranchPlan
		hasEq     bool
		bestRange orUnionBranchPlan
		hasRange  bool
	)
	for _, idx := range meta.Indexes {
		if !legacyFindPlannerIndexUsable(idx) {
			continue
		}
		for _, pred := range predicates {
			if pred.field != idx.Field || pred.negate || predicateContainsNull(pred) {
				continue
			}
			if pred.op != findPredicateEq && pred.op != findPredicateIn {
				continue
			}
			if !orUnionIndexEqPredicateUsable(pred, idx) {
				continue
			}
			if !hasEq || len(pred.values) < len(bestEq.pred.values) {
				bestEq = orUnionBranchPlan{
					kind: orUnionBranchIndexEq,
					pred: pred,
					idx:  idx,
				}
				hasEq = true
			}
		}
		arrayCapable := idx.MultiKey || meta.Options.AllowArrayValuesInIndex
		if arrayCapable {
			// Array-capable (multikey) indexes evaluate each predicate
			// independently across array elements: a document like
			// {score: [2, 9]} satisfies {$gt: 5, $lt: 3} and {$gt: 3, $lt: 5}
			// even though no single element lies in the intersected interval.
			// Never intersect multiple range predicates on an array-capable
			// index; probe a single safe individual predicate instead and let
			// full residual filtering check the remaining bounds.
			for i := range predicates {
				pred := predicates[i]
				if pred.field != idx.Field || pred.negate || (!isRangePredicate(pred.op) && !predicateHasRegexPrefixRange(pred)) {
					continue
				}
				opts, ok, empty, err := indexRangeOptionsForPredicates(predicates[i:i+1], idx)
				if err != nil {
					return orUnionBranchPlan{}, false, err
				}
				if ok && empty {
					return orUnionBranchPlan{kind: orUnionBranchEmpty}, true, nil
				}
				if ok && !hasRange {
					bestRange = orUnionBranchPlan{
						kind:      orUnionBranchIndexRange,
						idx:       idx,
						rangeOpts: opts,
					}
					hasRange = true
				}
			}
		} else {
			opts, ok, empty, err := indexRangeOptionsForPredicates(predicates, idx)
			if err != nil {
				return orUnionBranchPlan{}, false, err
			}
			if ok && empty {
				return orUnionBranchPlan{kind: orUnionBranchEmpty}, true, nil
			}
			if ok && !hasRange {
				bestRange = orUnionBranchPlan{
					kind:      orUnionBranchIndexRange,
					idx:       idx,
					rangeOpts: opts,
				}
				hasRange = true
			}
		}
	}

	if hasPrimary {
		return orUnionBranchPlan{kind: orUnionBranchPrimary, pred: primaryPred}, true, nil
	}
	if hasEq {
		return bestEq, true, nil
	}
	if hasRange {
		return bestRange, true, nil
	}
	return orUnionBranchPlan{}, false, nil
}

// orUnionIndexEqPredicateUsable reports whether every operand in an equality/$in
// predicate can be encoded as an index scalar for idx. Whole-array, document,
// regex, null/undefined, or otherwise unencodable operands must not be silently
// skipped during index probing; decline the index candidate so another probe or
// bounded_scan handles the branch.
func orUnionIndexEqPredicateUsable(pred findPredicate, idx collections.IndexDefinition) bool {
	for _, value := range pred.values {
		switch value.Type {
		case bson.TypeNull, bson.TypeUndefined, bson.TypeRegex, bson.TypeArray, bson.TypeEmbeddedDocument:
			return false
		}
		if _, ok := indexScalarForBSONValue(value, idx.ValueType); !ok {
			return false
		}
	}
	return true
}

// orUnionPrimaryPredicateExact reports whether every value in a primary _id
// equality/$in predicate can be looked up soundly by exact encodePrimaryKey
// bytes. Only scalar BSON types with strict byte-for-byte equality under
// rawScalarValuesEqualModeBudget are allowed; numeric, embedded-document
// (which compares nested numeric fields recursively), array, regex, and
// null/undefined _id values are declined so the branch uses a secondary index
// or falls back to bounded_scan.
func orUnionPrimaryPredicateExact(pred findPredicate) bool {
	for _, value := range pred.values {
		switch value.Type {
		case bson.TypeObjectID, bson.TypeString, bson.TypeBoolean,
			bson.TypeDateTime, bson.TypeTimestamp, bson.TypeBinary:
		default:
			return false
		}
	}
	return true
}

func (s *Server) findOrUnionUnsortedDocuments(col *collections.Collection, meta collections.CollectionMeta, view *collections.CollectionReadView, decoder findDocumentDecoder, plan findPlan) ([]wire.Document, bool, error) {
	if col == nil || len(plan.orBranches) == 0 || plan.hint.present || plan.sort.field != "" {
		return nil, false, nil
	}
	orPlan, ok, err := planOrUnion(meta, plan)
	if err != nil || !ok {
		return nil, ok, err
	}
	plan.recordWinner("or_index_union", "")
	if orPlan.allEmpty {
		return nil, true, nil
	}
	docs, err := s.executeOrUnion(col, meta, view, decoder, plan, orPlan, true, s.maxFindScanDocuments())
	return docs, true, err
}

func (s *Server) findOrUnionCandidateDocuments(col *collections.Collection, meta collections.CollectionMeta, view *collections.CollectionReadView, decoder findDocumentDecoder, plan findPlan, maxDocuments int) ([]wire.Document, bool, error) {
	if col == nil || len(plan.orBranches) == 0 || plan.hint.present {
		return nil, false, nil
	}
	orPlan, ok, err := planOrUnion(meta, plan)
	if err != nil || !ok {
		return nil, ok, err
	}
	plan.recordWinner("or_index_union", "")
	if orPlan.allEmpty {
		return nil, true, nil
	}
	docs, err := s.executeOrUnion(col, meta, view, decoder, plan, orPlan, false, maxDocuments)
	return docs, true, err
}

func (s *Server) executeOrUnion(col *collections.Collection, meta collections.CollectionMeta, view *collections.CollectionReadView, decoder findDocumentDecoder, plan findPlan, orPlan orUnionPlan, unsorted bool, maxDocuments int) ([]wire.Document, error) {
	if view == nil {
		localView, err := col.OpenCollectionReadView()
		if err != nil {
			return nil, err
		}
		defer func() { _ = localView.Close() }()
		view = localView
	}
	initDocsCap := 16
	if unsorted && plan.limit > 0 {
		initDocsCap = min(int(plan.limit), orUnionDefaultFetchBatchSize)
	}
	nonEmptyBranches := 0
	for _, b := range orPlan.branches {
		if b.kind != orUnionBranchEmpty {
			nonEmptyBranches++
		}
	}
	exec := orUnionExecutor{
		col:               col,
		view:              view,
		decoder:           decoder,
		plan:              plan,
		matcher:           compileSinglePassBSONPlanMatcher(plan),
		maxDocuments:      maxDocuments,
		unsorted:          unsorted,
		allowArrayInIndex: meta.Options.AllowArrayValuesInIndex,
		nonEmptyBranches:  nonEmptyBranches,
		initDocsCap:       initDocsCap,
		pendingIDs:        make([][]byte, 0, min(orUnionDefaultFetchBatchSize, max(initDocsCap, 16))),
		pendingScratch:    make([]byte, 0, min(orUnionDefaultFetchBatchSize, max(initDocsCap, 16))*16),
		docs:              make([]wire.Document, 0, initDocsCap),
	}
	if err := exec.run(orPlan); err != nil {
		return nil, err
	}
	return exec.docs, nil
}

type orUnionExecutor struct {
	col               *collections.Collection
	view              *collections.CollectionReadView
	decoder           findDocumentDecoder
	plan              findPlan
	matcher           singlePassBSONPlanMatcher
	maxDocuments      int
	unsorted          bool
	allowArrayInIndex bool
	nonEmptyBranches  int
	initDocsCap       int

	seenIDs           map[string]struct{}
	skipDedupBranch   bool
	recordFirstBranch bool
	firstBranchIDs    [][]byte
	firstBranchArena  []byte

	pendingIDs     [][]byte
	pendingScratch []byte
	docScratch     []byte
	docArena       []byte

	inspected int
	matched   int
	docs      []wire.Document
	done      bool
	overflow  bool
}

func (e *orUnionExecutor) branchUniqueIDs(branch orUnionBranchPlan) bool {
	if e.allowArrayInIndex {
		return false
	}
	if branch.kind == orUnionBranchIndexEq && !branch.idx.MultiKey && len(branch.pred.values) == 1 {
		return true
	}
	if branch.kind == orUnionBranchPrimary && len(branch.pred.values) == 1 {
		return true
	}
	return false
}

func (e *orUnionExecutor) ensureSeenIDs() {
	if e.seenIDs != nil {
		return
	}
	capHint := max(len(e.firstBranchIDs)*2, min(orUnionDefaultFetchBatchSize, max(e.maxDocuments, 16)))
	e.seenIDs = make(map[string]struct{}, capHint)
	for _, id := range e.firstBranchIDs {
		e.seenIDs[string(id)] = struct{}{}
	}
	e.firstBranchIDs = nil
	e.firstBranchArena = nil
}

func (e *orUnionExecutor) run(orPlan orUnionPlan) error {
	nonEmptySeen := 0
	for _, branch := range orPlan.branches {
		if e.done {
			break
		}
		if branch.kind == orUnionBranchEmpty {
			continue
		}
		if nonEmptySeen == 0 && e.branchUniqueIDs(branch) {
			e.skipDedupBranch = true
			e.recordFirstBranch = e.nonEmptyBranches > 1
		} else {
			e.skipDedupBranch = false
			e.recordFirstBranch = false
			e.ensureSeenIDs()
		}
		nonEmptySeen++
		if err := e.runBranch(branch); err != nil {
			return err
		}
	}
	return nil
}

func (e *orUnionExecutor) runBranch(branch orUnionBranchPlan) error {
	switch branch.kind {
	case orUnionBranchEmpty:
		return nil
	case orUnionBranchPrimary:
		for _, value := range branch.pred.values {
			if e.done {
				return nil
			}
			key, err := encodePrimaryKey(value)
			if err != nil {
				return err
			}
			stop, err := e.enqueueAndMaybeFlush(key)
			if err != nil {
				return err
			}
			if stop {
				break
			}
		}
		return e.flushPending()
	case orUnionBranchIndexEq:
		for _, value := range branch.pred.values {
			if e.done {
				return nil
			}
			scalar, ok := indexScalarForBSONValue(value, branch.idx.ValueType)
			if !ok {
				continue
			}
			err := e.view.VisitIndexValueIDs(branch.idx.Name, scalar, func(id []byte) error {
				stop, err := e.enqueueAndMaybeFlush(id)
				if err != nil {
					return err
				}
				if stop {
					return errOrUnionStop
				}
				return nil
			})
			if err != nil && !errors.Is(err, errOrUnionStop) {
				if isMissingIndexLookupError(e.view, branch.idx.Name, err) {
					e.clearPending()
					continue
				}
				return err
			}
			if err := e.flushPending(); err != nil {
				return err
			}
		}
		return nil
	case orUnionBranchIndexRange:
		opts := branch.rangeOpts
		opts.Limit = 0
		_, err := e.view.VisitIndexRangeIDs(branch.idx.Name, opts, func(id []byte) (bool, error) {
			stop, err := e.enqueueAndMaybeFlush(id)
			if err != nil {
				return false, err
			}
			if stop {
				return false, nil
			}
			return true, nil
		})
		if err != nil {
			if isMissingIndexLookupError(e.view, branch.idx.Name, err) {
				e.clearPending()
				return nil
			}
			return err
		}
		return e.flushPending()
	default:
		return nil
	}
}

func (e *orUnionExecutor) currentBatchSize() int {
	batchSize := orUnionDefaultFetchBatchSize
	if e.unsorted && e.plan.limit > 0 {
		remaining := int(e.plan.skip) + int(e.plan.limit) - e.matched
		if remaining < 1 {
			remaining = 1
		}
		// Keep a small minimum batch (8) to amortize FetchDocumentsByID when
		// residual filters reject early candidates, while staying well within
		// the 64-doc batch ceiling.
		target := max(remaining, 8)
		if target < batchSize {
			batchSize = target
		}
	}
	if e.maxDocuments > 0 {
		budgetLeft := e.maxDocuments - e.inspected
		if budgetLeft < 1 {
			budgetLeft = 1
		}
		if budgetLeft < batchSize {
			batchSize = budgetLeft
		}
	}
	return batchSize
}

// enqueueAndMaybeFlush deduplicates id against seenIDs, appends unseen IDs
// into pendingIDs up to maxDocuments, and flushes bounded batches during
// enumeration so unsorted queries with small limits stop early without
// accumulating up to maxDocuments IDs.
func (e *orUnionExecutor) enqueueAndMaybeFlush(id []byte) (bool, error) {
	if e.done {
		return true, nil
	}
	if !e.skipDedupBranch {
		if _, dup := e.seenIDs[string(id)]; dup {
			return false, nil
		}
	}
	if e.maxDocuments > 0 && e.inspected+len(e.pendingIDs) >= e.maxDocuments {
		if len(e.pendingIDs) > 0 && e.unsorted && e.plan.limit > 0 {
			if err := e.flushPending(); err != nil {
				return true, err
			}
			if e.done {
				return true, nil
			}
		}
		e.overflow = true
		return true, nil
	}
	if e.skipDedupBranch {
		if e.recordFirstBranch {
			fStart := len(e.firstBranchArena)
			e.firstBranchArena = append(e.firstBranchArena, id...)
			e.firstBranchIDs = append(e.firstBranchIDs, e.firstBranchArena[fStart:len(e.firstBranchArena):len(e.firstBranchArena)])
		}
	} else {
		e.seenIDs[string(id)] = struct{}{}
	}
	start := len(e.pendingScratch)
	e.pendingScratch = append(e.pendingScratch, id...)
	e.pendingIDs = append(e.pendingIDs, e.pendingScratch[start:len(e.pendingScratch):len(e.pendingScratch)])

	if len(e.pendingIDs) >= e.currentBatchSize() {
		if err := e.flushPending(); err != nil {
			return true, err
		}
		if e.done {
			return true, nil
		}
	}
	return false, nil
}

func (e *orUnionExecutor) clearPending() {
	e.pendingIDs = e.pendingIDs[:0]
	e.pendingScratch = e.pendingScratch[:0]
	e.overflow = false
}

func (e *orUnionExecutor) flushPending() error {
	defer e.clearPending()

	// On sorted queries or unlimited queries, overflow cannot be avoided by
	// early limit termination; account for the remaining examined candidates
	// and fail immediately without decoding.
	if e.overflow && (!e.unsorted || e.plan.limit <= 0) {
		if e.plan.stats != nil {
			for range e.pendingIDs {
				e.plan.recordCandidate()
			}
		}
		e.inspected += len(e.pendingIDs)
		return fmt.Errorf("%w: Mongo gateway find candidate set exceeded %d documents", errMongoFindScanCapExceeded, e.maxDocuments)
	}

	hasStats := e.plan.stats != nil
	format := e.decoder.format
	isBSON := format == collections.DocumentFormatBSON
	if isBSON {
		for _, id := range e.pendingIDs {
			stored, storedFormat, found, err := e.view.GetIntoWithFormat(id, e.docScratch[:0])
			e.docScratch = stored
			if err != nil {
				return err
			}
			e.inspected++
			if hasStats {
				e.plan.recordCandidate()
			}
			if !found || len(stored) == 0 {
				continue
			}
			var doc wire.Document
			if storedFormat == collections.DocumentFormatBSON {
				if err := validateStoredBSONFrame(stored); err != nil {
					return err
				}
				doc = wire.Document(stored)
			} else {
				decoded, err := e.decoder.decode(stored)
				if err != nil {
					return err
				}
				doc = decoded
			}
			budget := mongoQueryMaxDecimal128Normalizations
			match, err := e.matcher.matchWithBudget(doc, &budget)
			if err != nil {
				return err
			}
			if !match {
				continue
			}
			if e.unsorted && e.matched < int(e.plan.skip) {
				e.matched++
				continue
			}
			if hasStats {
				e.plan.recordMaterialized()
				e.plan.recordMaterializedBytes(len(doc))
			}
			if storedFormat == collections.DocumentFormatBSON {
				if e.docArena == nil {
					const maxInitialDocArenaBytes = 256 << 10
					perDoc := len(doc) + 16
					count := max(e.initDocsCap, 16)
					initBytes := min(count*perDoc, maxInitialDocArenaBytes)
					if initBytes < len(doc) {
						initBytes = len(doc)
					}
					e.docArena = make([]byte, 0, initBytes)
				}
				start := len(e.docArena)
				e.docArena = append(e.docArena, doc...)
				end := len(e.docArena)
				doc = wire.Document(e.docArena[start:end:end])
			}
			e.docs = append(e.docs, doc)
			if e.unsorted {
				e.matched++
				if e.plan.limit > 0 && len(e.docs) >= int(e.plan.limit) {
					e.done = true
					return nil
				}
			}
		}
		if e.overflow && !e.done {
			return fmt.Errorf("%w: Mongo gateway find candidate set exceeded %d documents", errMongoFindScanCapExceeded, e.maxDocuments)
		}
		return nil
	}
	hasTopPreds := len(e.plan.predicates) > 0
	offset := 0
	for offset < len(e.pendingIDs) {
		batchSize := orUnionDefaultFetchBatchSize
		if e.unsorted && e.plan.limit > 0 {
			remaining := int(e.plan.skip) + int(e.plan.limit) - e.matched
			if remaining < 1 {
				remaining = 1
			}
			if remaining < batchSize {
				batchSize = remaining
			}
		}
		end := offset + batchSize
		if end > len(e.pendingIDs) {
			end = len(e.pendingIDs)
		}
		chunk := e.pendingIDs[offset:end]
		offset = end

		resp, err := e.view.FetchDocumentsByID(chunk, collections.DocumentFetchOptions{})
		if err != nil {
			return err
		}
		for _, item := range resp.Results {
			e.inspected++
			if hasStats {
				e.plan.recordCandidate()
			}
			if !item.Found || len(item.Document) == 0 {
				continue
			}
			if isBSON {
				if err := validateStoredBSONFrame(item.Document); err != nil {
					return err
				}
				doc := wire.Document(item.Document)
				budget := mongoQueryMaxDecimal128Normalizations
				match, err := documentMatchesPlanWithBudget(doc, e.plan, &budget)
				if err != nil {
					return err
				}
				if !match {
					continue
				}
				if e.unsorted && e.matched < int(e.plan.skip) {
					e.matched++
					continue
				}
				if hasStats {
					e.plan.recordMaterialized()
					e.plan.recordMaterializedBytes(len(doc))
				}
				e.docs = append(e.docs, doc)
				if e.unsorted {
					e.matched++
					if e.plan.limit > 0 && len(e.docs) >= int(e.plan.limit) {
						e.done = true
						return nil
					}
				}
				continue
			}
			if hasTopPreds {
				preMatch, ok, err := storedDocumentMatchesPredicatesForFormat(format, item.Document, e.plan.predicates)
				if err != nil {
					return err
				}
				if ok && !preMatch {
					continue
				}
			}
			doc, err := e.decoder.decode(item.Document)
			if err != nil {
				return err
			}
			if hasStats {
				e.plan.recordMaterialized()
				e.plan.recordMaterializedBytes(len(doc))
			}
			if !e.unsorted {
				e.docs = append(e.docs, doc)
				continue
			}
			budget := mongoQueryMaxDecimal128Normalizations
			match, err := documentMatchesPlanWithBudget(doc, e.plan, &budget)
			if err != nil {
				return err
			}
			if !match {
				continue
			}
			if e.matched < int(e.plan.skip) {
				e.matched++
				continue
			}
			e.docs = append(e.docs, doc)
			e.matched++
			if e.plan.limit > 0 && len(e.docs) >= int(e.plan.limit) {
				e.done = true
				return nil
			}
		}
	}

	if e.overflow && !e.done {
		return fmt.Errorf("%w: Mongo gateway find candidate set exceeded %d documents", errMongoFindScanCapExceeded, e.maxDocuments)
	}
	return nil
}
