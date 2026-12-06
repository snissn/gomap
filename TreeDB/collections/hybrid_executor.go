package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"sync"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/collections/chunking"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
)

const (
	hybridDefaultCandidateLimitMultiplier = 4
	// hybridCandidatePreallocLimit caps speculative combined text+vector
	// candidate preallocation. Candidate limits are caller-controlled; keep the
	// optimization bounded and let appends grow proportionally to actual source
	// results for unusually large requests.
	hybridCandidatePreallocLimit = 4 * 1024
	// hybridScalarDefaultLookupLimit is the finite indexed allow-set guardrail
	// for default scalar prefilters. Broader filters still fail closed as
	// scalar_filter_unbounded instead of falling back to document scans.
	hybridScalarDefaultLookupLimit = 4 * 1024
	// hybridScalarMaxConjuncts bounds multi-field lookup fan-out and therefore
	// caps aggregate retained IDs at lookup_limit*hybridScalarMaxConjuncts.
	hybridScalarMaxConjuncts = 16
)

type hybridSearchExecutionPlan struct {
	public HybridSearchPlan

	context                       context.Context
	readView                      *CollectionReadView
	nativeScratch                 *hybridNativeScratch
	readOwnerAcquireNanos         int64
	text                          *HybridTextQuery
	textCandidateScanBudget       int
	vector                        *HybridVectorQuery
	vectorCandidateAllowSetBudget int
	scalarFilter                  *HybridScalarFilter
	scalarFilterStrategy          HybridScalarFilterStrategy
	nativeColumnGraph             bool
	ownerBoundVectorScalar        bool
	fusion                        HybridFusionOptions
	resultMode                    HybridResultMode
	maxChunksPerParent            int
	topK                          int
	scalarLookupLimit             int
	scalarAggregateLimit          int
	rlsAllowedIDs                 hybridScalarIDs
}

var hybridSearchAfterReadOwnerAcquiredHookForTest struct {
	sync.RWMutex
	fn func(*Collection, *CollectionReadView)
}

func runHybridSearchAfterReadOwnerAcquiredHookForTest(c *Collection, view *CollectionReadView) {
	hybridSearchAfterReadOwnerAcquiredHookForTest.RLock()
	fn := hybridSearchAfterReadOwnerAcquiredHookForTest.fn
	hybridSearchAfterReadOwnerAcquiredHookForTest.RUnlock()
	if fn != nil {
		fn(c, view)
	}
}

type hybridSearchStateToken struct {
	native                                           bool
	logicalSequence, incarnation, documentGeneration uint64
	state                                            backenddb.StateToken
	available                                        bool
}

func hybridSearchDBStateToken(db *backenddb.DB) hybridSearchStateToken {
	if db == nil {
		return hybridSearchStateToken{}
	}
	state, ok := db.StateToken()
	return hybridSearchStateToken{state: state, available: ok}
}

func hybridSearchSnapshotStateToken(snapshot *backenddb.Snapshot) hybridSearchStateToken {
	if snapshot == nil {
		return hybridSearchStateToken{}
	}
	state, ok := snapshot.StateToken()
	return hybridSearchStateToken{state: state, available: ok}
}

func (c *Collection) searchHybrid(opts HybridSearchOptions) (HybridSearchResponse, error) {
	return c.searchHybridWithCandidateBudgetPolicy(opts, hybridCandidateBudgetPolicyDefault)
}

func (c *Collection) searchHybridWithCandidateBudgetPolicy(opts HybridSearchOptions, budgetPolicy hybridCandidateBudgetPolicyMode) (response HybridSearchResponse, err error) {
	plan, err := planHybridSearch(opts)
	response = HybridSearchResponse{Plan: plan.public}
	if err != nil {
		return hybridSearchFailClosed(response, hybridPlanFailClosedReason(err), err)
	}
	if plan.vector != nil && plan.scalarFilter != nil && c.typedGraphServingPolicy() == nil && hybridVectorQuerySelectsQuantizedRerank(plan.vector) && (c.nativeJSON != nil || !bufferedNonColumnJSONNeedsReconstruction(c.currentMeta())) {
		return hybridSearchFailClosed(response, HybridFailClosedReasonUnsupported, fmt.Errorf("%w: ordinary filtered quantized hybrid search is not implemented", ErrHybridSearchUnsupported))
	}

	var baseState hybridSearchStateToken
	if c.nativeJSON != nil {
		view, openErr := c.openCollectionReadViewUnchecked()
		if openErr != nil {
			return hybridSearchFailClosed(response, HybridFailClosedReasonSnapshotMismatch, openErr)
		}
		plan.readView = view
		defer func() {
			// Catalog and operation scratch borrow this view only; no aliases are
			// installed on the facade or its shared native decoder.
			view.catalog = nil
			if plan.nativeScratch != nil {
				plan.nativeScratch.scalarForwardBuild = nativeScalarForwardPlan{}
			}
			plan.nativeScratch = nil
			if closeErr := view.Close(); closeErr != nil {
				if err == nil {
					response, err = hybridSearchFailClosed(response, HybridFailClosedReasonSnapshotMismatch, closeErr)
				} else {
					err = errors.Join(err, closeErr)
				}
			}
		}()
		plan.nativeScratch, err = newHybridNativeScratch(view)
		if err != nil {
			return hybridSearchFailClosed(response, HybridFailClosedReasonUnsupported, err)
		}
		view.catalog, err = newNativeTextCatalog(view.nativeRead, plan.nativeScratch.admitFn)
		if err != nil {
			return hybridSearchFailClosed(response, HybridFailClosedReasonUnsupported, err)
		}
		if plan.vector != nil {
			def, ok := findVectorIndex(view.nativeRead.meta.VectorIndexes, plan.vector.IndexName)
			plan.nativeColumnGraph = ok && nativeOrdinaryColumnGraphMeta(view.nativeRead.meta) && def.Strategy == VectorIndexStrategyColumnGraph
			validMetric := def.Metric == VectorMetricCosine || def.Metric == VectorMetricL2 || def.Metric == VectorMetricInnerProduct
			if !ok || !plan.nativeColumnGraph || !validMetric || def.Encoding != VectorIndexEncodingFloat32 || def.Representation != "" || len(def.QuantizedIndexes) != 0 || hybridVectorQuerySelectsQuantizedRerank(plan.vector) {
				return hybridSearchFailClosed(response, HybridFailClosedReasonVectorIndexUnavailable, fmt.Errorf("%w: ordinary native vector declaration required", ErrHybridSearchUnsupported))
			}
		}
		baseState = hybridSearchReadViewStateToken(view)
		runHybridSearchAfterReadOwnerAcquiredHookForTest(c, view)
	} else {
		if err := c.flushBufferedWrites(); err != nil {
			return hybridSearchFailClosed(response, HybridFailClosedReasonSnapshotMismatch, fmt.Errorf("%w: hybrid search cannot flush current snapshot: %w", ErrHybridSearchIndexUnavailable, err))
		}
		baseState = hybridSearchDBStateToken(c.db)
	}
	if hybridVectorQuerySelectsQuantizedRerank(plan.vector) && c.typedGraphServingPolicy() != nil {
		view, acquiredNanos, openErr := c.openTypedGraphHybridReadView(plan.context, plan.vector.IndexName)
		if openErr != nil {
			return hybridSearchFailClosed(response, HybridFailClosedReasonVectorIndexUnavailable, hybridVectorCandidateError(openErr, plan.vector.IndexName))
		}
		plan.readView = view
		plan.readOwnerAcquireNanos = acquiredNanos
		defer func() {
			if closeErr := view.Close(); closeErr != nil {
				if err == nil {
					response, err = hybridSearchFailClosed(response, HybridFailClosedReasonSnapshotMismatch, closeErr)
				} else {
					err = errors.Join(err, closeErr)
				}
			}
		}()
		if validateErr := validateTypedGraphHybridSelectedAsset(plan.context, view, *plan.vector); validateErr != nil {
			return hybridSearchFailClosed(response, HybridFailClosedReasonVectorIndexUnavailable, hybridVectorCandidateError(validateErr, plan.vector.IndexName))
		}
		runHybridSearchAfterReadOwnerAcquiredHookForTest(c, view)
		baseState = hybridSearchSnapshotStateToken(view.snapshot)
	}
	response.Snapshot = hybridSearchSnapshotFromState(baseState)
	if !baseState.available {
		return hybridSearchFailClosed(response, HybridFailClosedReasonSnapshotMismatch, fmt.Errorf("%w: hybrid search current snapshot unavailable", ErrHybridSearchIndexUnavailable))
	}

	var allowSet hybridScalarIDs
	var scalarStats HybridSearchStats
	var compiledIndexState compiledHybridIndexStateFilter
	if plan.scalarFilterStrategy == HybridScalarFilterStrategyIndexStatePostfilter {
		compiledIndexState, err = c.compileHybridIndexStateFilterForPlan(plan)
		if err != nil {
			reason := HybridFailClosedReasonUnsupported
			if errors.Is(err, ErrHybridSearchIndexUnavailable) {
				reason = HybridFailClosedReasonScalarFilterUnbounded
			}
			return hybridSearchFailClosed(response, reason, err)
		}
	} else {
		nativeVectorOnlyShape := plan.text == nil && plan.vector != nil
		if nativeVectorOnlyShape {
			// Selected typed serving owns vector-only scalar preparation.
			plan.ownerBoundVectorScalar = !plan.rlsAllowedIDs.present() &&
				plan.readView != nil &&
				!plan.nativeColumnGraph &&
				plan.scalarFilter != nil &&
				plan.scalarFilterStrategy == HybridScalarFilterStrategyPrefilter
		}
		if !plan.ownerBoundVectorScalar {
			if plan.readView != nil {
				allowSet, scalarStats, err = c.hybridScalarAllowSetAtReadView(plan, plan.readView)
			} else {
				allowSet, scalarStats, err = c.hybridScalarAllowSet(plan)
			}
			hybridMergeStats(&response.Stats, scalarStats)
			if err != nil {
				reason := HybridFailClosedReasonScalarFilterUnbounded
				if errors.Is(err, ErrHybridSearchStaleIndex) {
					reason = HybridFailClosedReasonSnapshotMismatch
				}
				return hybridSearchFailClosed(response, reason, err)
			}
		}
	}
	if err := hybridSearchCheckExecutionSnapshot(c, plan, baseState); err != nil {
		return hybridSearchFailClosed(response, HybridFailClosedReasonSnapshotMismatch, err)
	}

	var candidateAllowSet hybridScalarIDs
	if plan.scalarFilterStrategy == HybridScalarFilterStrategyPrefilter {
		candidateAllowSet = allowSet
	}
	filterAllowSet := allowSet
	if plan.rlsAllowedIDs.present() {
		candidateAllowSet = intersectHybridScalarIDs(candidateAllowSet, plan.rlsAllowedIDs)
		filterAllowSet = intersectHybridScalarIDs(filterAllowSet, plan.rlsAllowedIDs)
	}
	candidates, candidateStats, err := c.hybridSearchCandidatesWithBudgetPolicy(plan, candidateAllowSet, filterAllowSet, budgetPolicy)
	hybridMergeStats(&response.Stats, candidateStats)
	if err != nil {
		return hybridSearchFailClosed(response, hybridStatsFailClosedReason(candidateStats, hybridCandidateErrorFailClosedReason(err)), err)
	}
	if err := hybridSearchCheckExecutionSnapshot(c, plan, baseState); err != nil {
		return hybridSearchFailClosed(response, HybridFailClosedReasonSnapshotMismatch, err)
	}

	fusionCandidates := candidates
	if plan.rlsAllowedIDs.present() {
		fusionCandidates = hybridFilterCandidatesByRLSAllowSet(fusionCandidates, plan.rlsAllowedIDs)
	}
	if allowSet.present() && plan.scalarFilterStrategy != HybridScalarFilterStrategyPostfilter {
		fusionCandidates = hybridFilterCandidatesByScalarAllowSet(fusionCandidates, allowSet, &response.Stats)
		response.Stats.CandidatesAfterFilter = uint64(len(fusionCandidates))
	}

	results, fusionStats, err := hybridFusePlannedCandidates(fusionCandidates, plan)
	hybridMergeStats(&response.Stats, fusionStats)
	if err != nil {
		return hybridSearchFailClosed(response, HybridFailClosedReasonUnsupported, err)
	}
	if opts.Debug.IncludeCandidates {
		response.Candidates = cloneHybridSearchCandidates(fusionCandidates)
	}
	if plan.scalarFilterStrategy == HybridScalarFilterStrategyIndexStatePostfilter {
		filterTopK := plan.topK
		if hybridParentCollapseBinding(plan.topK, plan.maxChunksPerParent) {
			filterTopK = len(results)
		}
		results, err = c.filterHybridResultsByIndexState(plan, compiledIndexState, results, filterTopK, baseState, &response.Stats)
		if err != nil {
			reason := HybridFailClosedReasonScalarFilterUnbounded
			if errors.Is(err, ErrHybridSearchStaleIndex) {
				reason = HybridFailClosedReasonSnapshotMismatch
			} else if errors.Is(err, memtable.ErrCOWCapacity) {
				reason = HybridFailClosedReasonUnsupported
			}
			return hybridSearchFailClosed(response, reason, err)
		}
	} else if allowSet.present() && plan.scalarFilterStrategy == HybridScalarFilterStrategyPostfilter {
		filterTopK := plan.topK
		if hybridParentCollapseBinding(plan.topK, plan.maxChunksPerParent) {
			filterTopK = len(results)
		}
		results = hybridFilterResultsByScalarAllowSet(results, allowSet, filterTopK, &response.Stats)
	} else if response.Stats.CandidatesAfterFilter == 0 {
		response.Stats.CandidatesAfterFilter = uint64(len(results))
	}
	var collapseAdmit func(uint64) error
	if plan.nativeScratch != nil {
		collapseAdmit = plan.nativeScratch.admitFn
	}
	results, err = hybridCollapseResultsByParentAdmitted(results, plan.topK, plan.maxChunksPerParent, &response.Stats, collapseAdmit)
	if err != nil {
		return hybridSearchFailClosed(response, HybridFailClosedReasonUnsupported, err)
	}
	if plan.resultMode == HybridResultModeScoreOnly {
		hybridStripResultSources(results)
	}
	response.Results = results

	if err := hybridSearchCheckExecutionSnapshot(c, plan, baseState); err != nil {
		return hybridSearchFailClosed(response, HybridFailClosedReasonSnapshotMismatch, err)
	}
	if plan.resultMode == HybridResultModeFull {
		var fetchErr error
		fetchOpts := opts.DocumentFetchOptions
		if plan.nativeScratch != nil && fetchOpts.Context == nil {
			fetchOpts.Context = plan.context
		}
		if plan.readView != nil {
			fetchErr = c.hybridFetchResultDocumentsAtReadView(&response, fetchOpts, baseState, plan.readView)
		} else {
			fetchErr = c.hybridFetchResultDocuments(&response, opts.DocumentFetchOptions, baseState)
		}
		if fetchErr != nil {
			reason := HybridFailClosedReasonDocumentFetchUnavailable
			if errors.Is(fetchErr, ErrHybridSearchStaleIndex) {
				reason = HybridFailClosedReasonSnapshotMismatch
			}
			return hybridSearchFailClosed(response, reason, fetchErr)
		}
	}
	if plan.nativeScratch != nil {
		if err := hybridSearchCheckExecutionSnapshot(c, plan, baseState); err != nil {
			return hybridSearchFailClosed(response, HybridFailClosedReasonSnapshotMismatch, err)
		}
	}
	hybridSetScalarFilterSelectivity(&response.Stats)
	if plan.nativeScratch != nil {
		nativeScalarForwardFinish(plan.readView.nativeRead, &plan.nativeScratch.scalarForwardBuild)
	}
	return response, nil
}

func hybridSearchCheckExecutionSnapshot(c *Collection, plan hybridSearchExecutionPlan, baseState hybridSearchStateToken) error {
	if err := plan.context.Err(); err != nil {
		return err
	}
	if plan.readView != nil && plan.readView.nativeRead != nil {
		if err := validateHybridReadView(plan.readView); err != nil {
			return err
		}
		probe, err := c.nativeJSON.db.CaptureNativeSemanticState()
		if err != nil {
			if probe != nil {
				return errors.Join(err, probe.Close())
			}
			return err
		}
		current := hybridSearchStateToken{native: true, available: true, logicalSequence: probe.LogicalSequence()}
		return errors.Join(hybridSearchCheckCurrentSnapshot(current, baseState), probe.Close())
	}
	if plan.readView != nil {
		if err := plan.readView.validateOpen(); err != nil {
			return err
		}
		return hybridSearchCheckCurrentSnapshot(hybridSearchSnapshotStateToken(plan.readView.snapshot), baseState)
	}
	return hybridSearchCheckCurrentSnapshot(hybridSearchDBStateToken(c.db), baseState)
}

func planHybridSearch(opts HybridSearchOptions) (hybridSearchExecutionPlan, error) {
	var plan hybridSearchExecutionPlan
	plan.context = opts.Context
	if plan.context == nil {
		plan.context = context.Background()
	}
	if err := plan.context.Err(); err != nil {
		return plan, err
	}
	if opts.TopK <= 0 {
		return plan, fmt.Errorf("%w: hybrid search top_k must be positive", ErrHybridSearchUnsupported)
	}
	mode := opts.Consistency.Mode
	if mode == "" {
		mode = HybridConsistencyCurrentSnapshot
	}
	if mode != HybridConsistencyCurrentSnapshot {
		return plan, fmt.Errorf("%w: hybrid search consistency mode %q requires an explicit bound snapshot API", ErrHybridSearchUnsupported, mode)
	}
	if opts.Text == nil && opts.Vector == nil {
		return plan, fmt.Errorf("%w: hybrid search requires at least one text or vector source", ErrHybridSearchUnsupported)
	}

	resultMode, err := normalizeHybridResultMode(opts.ResultMode, opts.IncludeDocuments, opts.DocumentFetchOptions)
	if err != nil {
		return plan, err
	}

	if opts.MaxChunksPerParent < 0 {
		return plan, fmt.Errorf("%w: max_chunks_per_parent cannot be negative", ErrHybridSearchUnsupported)
	}
	plan.topK = opts.TopK
	plan.rlsAllowedIDs = opts.rlsAllowedIDs
	plan.fusion = opts.Fusion
	plan.resultMode = resultMode
	plan.maxChunksPerParent = opts.MaxChunksPerParent
	plan.public.FinalTopK = opts.TopK
	plan.public.MaxChunksPerParent = opts.MaxChunksPerParent
	plan.public.ResultMode = resultMode
	plan.public.FusionMethod = opts.Fusion.Method
	if plan.public.FusionMethod == "" {
		plan.public.FusionMethod = HybridFusionMethodRRF
	}
	plan.public.FusionTiePolicy = opts.Fusion.TiePolicy
	if plan.public.FusionTiePolicy == "" {
		plan.public.FusionTiePolicy = HybridFusionTiePolicyScoreBestRankSourceID
	}

	if opts.Text != nil {
		text := *opts.Text
		if text.CandidateLimit < 0 {
			return plan, fmt.Errorf("%w: text candidate limit cannot be negative", ErrHybridSearchUnsupported)
		}
		if text.CandidateLimit == 0 {
			text.CandidateLimit = hybridDefaultCandidateLimit(opts.TopK)
		}
		if err := validateHybridTextCandidateQuery(text); err != nil {
			return plan, err
		}
		plan.text = &text
		plan.textCandidateScanBudget = text.CandidateLimit
		plan.public.TextCandidateLimit = text.CandidateLimit
	}
	if opts.Vector != nil {
		vector := *opts.Vector
		if vector.CandidateLimit < 0 {
			return plan, fmt.Errorf("%w: vector candidate limit cannot be negative", ErrHybridSearchUnsupported)
		}
		if vector.CandidateLimit == 0 {
			vector.CandidateLimit = hybridDefaultCandidateLimit(opts.TopK)
		}
		if err := validateHybridVectorCandidateQuery(vector); err != nil {
			return plan, err
		}
		plan.vector = &vector
		plan.vectorCandidateAllowSetBudget = vector.CandidateLimit
		plan.public.VectorCandidateLimit = vector.CandidateLimit
		plan.public.VectorQueryMode = vector.QueryMode
		if plan.public.VectorQueryMode == "" {
			plan.public.VectorQueryMode = VectorIndexQueryModeExact
		}
		plan.public.QuantizedIndexName = vector.QuantizedIndexName
		plan.public.QuantizedRerankCandidates = vector.QuantizedRerankCandidates
	}

	strategy, err := normalizeHybridScalarFilterStrategy(opts.ScalarFilterStrategy, plan.text != nil, plan.vector != nil, opts.ScalarFilter != nil)
	if err != nil {
		return plan, err
	}
	if strategy == HybridScalarFilterStrategyIndexStatePostfilter {
		if plan.text == nil || plan.vector != nil {
			return plan, fmt.Errorf("%w: index_state_postfilter requires a text-only hybrid query", ErrHybridSearchUnsupported)
		}
		if opts.ScalarFilter == nil {
			return plan, fmt.Errorf("%w: index_state_postfilter requires a scalar filter", ErrHybridSearchUnsupported)
		}
	}
	plan.scalarFilterStrategy = strategy
	plan.public.ScalarFilterStrategy = strategy

	if opts.ScalarFilter != nil {
		filter := *opts.ScalarFilter
		if err := validateHybridScalarFilter(filter); err != nil {
			return plan, err
		}
		plan.scalarFilter = &filter
		plan.scalarLookupLimit = hybridScalarLookupLimit(plan)
		lookupCount := hybridScalarFilterLookupCount(filter)
		plan.scalarAggregateLimit = hybridScalarAggregateLimit(plan.scalarLookupLimit, lookupCount)
		plan.public.ScalarFilterLookupCount = lookupCount
		plan.public.ScalarFilterLookupLimit = plan.scalarLookupLimit
		plan.public.ScalarFilterAggregateLimit = plan.scalarAggregateLimit
	}
	return plan, nil
}

func normalizeHybridResultMode(mode HybridResultMode, includeDocuments bool, fetchOptions DocumentFetchOptions) (HybridResultMode, error) {
	if mode == "" {
		if includeDocuments {
			return HybridResultModeFull, nil
		}
		if vectorIndexDocumentFetchOptionsNonZero(fetchOptions) {
			return "", fmt.Errorf("%w: hybrid result mode %q cannot set document_fetch_options", ErrHybridSearchUnsupported, HybridResultModeCompact)
		}
		return HybridResultModeCompact, nil
	}
	switch mode {
	case HybridResultModeCompact, HybridResultModeScoreOnly:
		if includeDocuments {
			return "", fmt.Errorf("%w: hybrid result mode %q conflicts with include_documents=true", ErrHybridSearchUnsupported, mode)
		}
		if vectorIndexDocumentFetchOptionsNonZero(fetchOptions) {
			return "", fmt.Errorf("%w: hybrid result mode %q cannot set document_fetch_options", ErrHybridSearchUnsupported, mode)
		}
		return mode, nil
	case HybridResultModeFull:
		return mode, nil
	default:
		return "", fmt.Errorf("%w: hybrid result mode %q", ErrHybridSearchUnsupported, mode)
	}
}

func hybridDefaultCandidateLimit(topK int) int {
	if topK <= 0 {
		return 0
	}
	if topK > maxCollectionInt/hybridDefaultCandidateLimitMultiplier {
		return maxCollectionInt
	}
	return topK * hybridDefaultCandidateLimitMultiplier
}

func normalizeHybridScalarFilterStrategy(strategy HybridScalarFilterStrategy, hasText, hasVector, hasScalar bool) (HybridScalarFilterStrategy, error) {
	if strategy != "" {
		switch strategy {
		case HybridScalarFilterStrategyPrefilter,
			HybridScalarFilterStrategyPostfilter,
			HybridScalarFilterStrategyTextFirst,
			HybridScalarFilterStrategyVectorFirst,
			HybridScalarFilterStrategyUnionFusion,
			HybridScalarFilterStrategyIndexStatePostfilter:
			return strategy, nil
		default:
			return "", fmt.Errorf("%w: hybrid scalar filter strategy %q", ErrHybridSearchUnsupported, strategy)
		}
	}
	if hasScalar {
		return HybridScalarFilterStrategyPrefilter, nil
	}
	if hasText && hasVector {
		return HybridScalarFilterStrategyUnionFusion, nil
	}
	if hasText {
		return HybridScalarFilterStrategyTextFirst, nil
	}
	return HybridScalarFilterStrategyVectorFirst, nil
}

func validateHybridScalarFilter(filter HybridScalarFilter) error {
	if len(filter.And) == 0 {
		return validateHybridScalarFilterLeaf(filter)
	}
	if filter.IndexName != "" || filter.Value != nil || filter.Range != nil {
		return fmt.Errorf("%w: hybrid scalar conjunction cannot also set index_name, value, or range", ErrHybridSearchUnsupported)
	}
	if len(filter.And) < 2 {
		return fmt.Errorf("%w: hybrid scalar conjunction requires at least two leaves", ErrHybridSearchUnsupported)
	}
	if len(filter.And) > hybridScalarMaxConjuncts {
		return fmt.Errorf("%w: hybrid scalar conjunction has %d leaves; maximum is %d", ErrHybridSearchUnsupported, len(filter.And), hybridScalarMaxConjuncts)
	}
	for i := range filter.And {
		if len(filter.And[i].And) != 0 {
			return fmt.Errorf("%w: hybrid scalar conjunction leaf %d cannot contain a nested conjunction", ErrHybridSearchUnsupported, i)
		}
		if err := validateHybridScalarFilterLeaf(filter.And[i]); err != nil {
			return fmt.Errorf("hybrid scalar conjunction leaf %d: %w", i, err)
		}
	}
	return nil
}

func validateHybridScalarFilterLeaf(filter HybridScalarFilter) error {
	if filter.IndexName == "" {
		return fmt.Errorf("%w: hybrid scalar filter requires an index name", ErrHybridSearchUnsupported)
	}
	if err := ValidateIndexName(filter.IndexName); err != nil {
		return fmt.Errorf("%w: hybrid scalar filter index name %q is invalid: %v", ErrHybridSearchUnsupported, filter.IndexName, err)
	}
	if filter.Range != nil && filter.Value != nil {
		return fmt.Errorf("%w: hybrid scalar filter cannot set both value and range", ErrHybridSearchUnsupported)
	}
	if filter.Range == nil && filter.Value == nil {
		return fmt.Errorf("%w: hybrid scalar equality filter requires a value", ErrHybridSearchUnsupported)
	}
	if filter.Range != nil {
		if filter.Range.Limit < 0 {
			return fmt.Errorf("%w: hybrid scalar filter range limit cannot be negative", ErrHybridSearchUnsupported)
		}
		if filter.Range.Lower.Unbounded && filter.Range.Upper.Unbounded {
			return fmt.Errorf("%w: hybrid scalar filter range requires at least one bound", ErrHybridSearchUnsupported)
		}
		if !filter.Range.Lower.Unbounded && filter.Range.Lower.Value == nil {
			return fmt.Errorf("%w: hybrid scalar filter lower bound requires a value", ErrHybridSearchUnsupported)
		}
		if !filter.Range.Upper.Unbounded && filter.Range.Upper.Value == nil {
			return fmt.Errorf("%w: hybrid scalar filter upper bound requires a value", ErrHybridSearchUnsupported)
		}
	}
	return nil
}

func hybridScalarFilterLookupCount(filter HybridScalarFilter) int {
	if len(filter.And) != 0 {
		return len(filter.And)
	}
	return 1
}

func hybridScalarAggregateLimit(lookupLimit, lookupCount int) int {
	if lookupLimit <= 0 || lookupCount <= 0 {
		return 0
	}
	if lookupLimit > maxCollectionInt/lookupCount {
		return maxCollectionInt
	}
	return lookupLimit * lookupCount
}

func hybridScalarLookupLimit(plan hybridSearchExecutionPlan) int {
	limit := plan.topK
	if plan.text != nil {
		if limit > maxCollectionInt-plan.text.CandidateLimit {
			return maxCollectionInt
		}
		limit += plan.text.CandidateLimit
	}
	if plan.vector != nil {
		if limit > maxCollectionInt-plan.vector.CandidateLimit {
			return maxCollectionInt
		}
		limit += plan.vector.CandidateLimit
	}
	if limit <= 0 {
		limit = plan.topK
	}
	if limit < hybridScalarDefaultLookupLimit {
		limit = hybridScalarDefaultLookupLimit
	}
	return limit
}

type hybridScalarAllowSet map[string]struct{}

type hybridScalarLookupView struct {
	context  context.Context
	domain   *collectionWriteDomain
	snapshot *backenddb.Snapshot
	catalog  *collectionCatalog
}

func (c *Collection) openHybridScalarLookupView() (*hybridScalarLookupView, error) {
	if c == nil {
		return nil, errCollectionNil
	}
	if c.db == nil {
		return nil, errCollectionDBNil
	}
	if err := c.flushBufferedNoIndex(); err != nil {
		return nil, err
	}
	domain := c.writeDomain
	if domain != nil {
		domain.mu.RLock()
	}
	unlockOnError := func() {
		if domain != nil {
			domain.mu.RUnlock()
		}
	}
	snapshot := c.db.AcquireSnapshot()
	if snapshot == nil {
		unlockOnError()
		return nil, backenddb.ErrClosed
	}
	catalog, err := c.catalogForSnapshotWithWriteDomainLocked(snapshot)
	if err != nil {
		_ = snapshot.Close()
		unlockOnError()
		return nil, err
	}
	if catalog == nil {
		_ = snapshot.Close()
		unlockOnError()
		return nil, errCollectionNotFound
	}
	return &hybridScalarLookupView{domain: domain, snapshot: snapshot, catalog: catalog}, nil
}

func (view *hybridScalarLookupView) close() {
	if view == nil {
		return
	}
	if view.snapshot != nil {
		_ = view.snapshot.Close()
		view.snapshot = nil
	}
	if view.domain != nil {
		view.domain.mu.RUnlock()
		view.domain = nil
	}
}

func (c *Collection) hybridScalarAllowSet(plan hybridSearchExecutionPlan) (hybridScalarIDs, HybridSearchStats, error) {
	if plan.scalarFilter == nil {
		return hybridScalarIDs{}, HybridSearchStats{}, nil
	}
	limit := plan.scalarLookupLimit
	if limit <= 0 {
		limit = plan.topK
	}
	aggregateLimit := plan.scalarAggregateLimit
	if aggregateLimit <= 0 {
		aggregateLimit = hybridScalarAggregateLimit(limit, hybridScalarFilterLookupCount(*plan.scalarFilter))
	}
	filters := plan.scalarFilter.And
	if len(filters) == 0 {
		filters = []HybridScalarFilter{*plan.scalarFilter}
	}
	stats := HybridSearchStats{}
	if len(filters) == 1 {
		stats.ScalarFilterLookups = 1
		set, inputIDs, truncated, err := c.hybridScalarLeafAllowSet(filters[0], limit)
		stats.ScalarFilterInputIDs = inputIDs
		if truncated {
			stats.Truncated = 1
		}
		if err != nil {
			return hybridScalarIDs{}, stats, err
		}
		stats.ScalarFilterFinalIDs = uint64(set.len())
		if plan.scalarFilterStrategy == HybridScalarFilterStrategyPrefilter {
			stats.ScalarPrefilterIDs = uint64(set.len())
		}
		return set, stats, nil
	}
	view, err := c.openHybridScalarLookupView()
	if err != nil {
		return hybridScalarIDs{}, HybridSearchStats{}, fmt.Errorf("%w: hybrid scalar lookup snapshot unavailable: %v", ErrHybridSearchStaleIndex, err)
	}
	defer view.close()

	sets := make([]hybridScalarIDs, 0, len(filters))
	for i := range filters {
		stats.ScalarFilterLookups++
		set, inputIDs, truncated, err := view.leafAllowSet(filters[i], limit)
		stats.ScalarFilterInputIDs += inputIDs
		if truncated {
			stats.Truncated++
		}
		if err != nil {
			return hybridScalarIDs{}, stats, err
		}
		if stats.ScalarFilterInputIDs > uint64(aggregateLimit) {
			stats.Truncated++
			return hybridScalarIDs{}, stats, fmt.Errorf("%w: hybrid scalar conjunction exceeded aggregate input-ID limit %d", ErrHybridSearchIndexUnavailable, aggregateLimit)
		}
		sets = append(sets, set)
	}

	sort.SliceStable(sets, func(i, j int) bool {
		return sets[i].len() < sets[j].len()
	})
	allowSet := sets[0]
	for i := 1; i < len(sets); i++ {
		stats.ScalarFilterIntersectionSteps++
		for id := range allowSet.all {
			if ok := sets[i].contains(id); !ok {
				allowSet.delete(id)
			}
		}
	}
	stats.ScalarFilterFinalIDs = uint64(allowSet.len())
	if plan.scalarFilterStrategy == HybridScalarFilterStrategyPrefilter {
		stats.ScalarPrefilterIDs = uint64(allowSet.len())
	}
	return allowSet, stats, nil
}

func (c *Collection) hybridScalarAllowSetAtReadView(plan hybridSearchExecutionPlan, readView *CollectionReadView) (hybridScalarIDs, HybridSearchStats, error) {
	if plan.scalarFilter == nil {
		return hybridScalarIDs{}, HybridSearchStats{}, nil
	}
	if readView == nil || readView.collection != c {
		return hybridScalarIDs{}, HybridSearchStats{}, ErrVectorIndexSnapshotMismatch
	}
	if err := validateHybridReadView(readView); err != nil {
		return hybridScalarIDs{}, HybridSearchStats{}, err
	}
	limit := plan.scalarLookupLimit
	if limit <= 0 {
		limit = plan.topK
	}
	aggregateLimit := plan.scalarAggregateLimit
	if aggregateLimit <= 0 {
		aggregateLimit = hybridScalarAggregateLimit(limit, hybridScalarFilterLookupCount(*plan.scalarFilter))
	}
	filters := plan.scalarFilter.And
	if len(filters) == 0 {
		filters = []HybridScalarFilter{*plan.scalarFilter}
	}
	lookup := hybridScalarLookupView{context: plan.context, snapshot: readView.snapshot, catalog: readView.catalog}
	if plan.nativeScratch != nil {
		if err := plan.nativeScratch.admit(memtable.COWAllocationCharge(uint64(len(filters)) * uint64(unsafe.Sizeof(hybridScalarIDs{})))); err != nil {
			return hybridScalarIDs{}, HybridSearchStats{}, err
		}
	}
	endRead := readView.beginForegroundRead()
	defer endRead()
	stats := HybridSearchStats{}
	if plan.context != nil {
		if err := plan.context.Err(); err != nil {
			return hybridScalarIDs{}, stats, err
		}
	}
	forwardEligible := nativeScalarForwardEligible(plan, readView, filters)
	if forwardEligible {
		if cached := nativeScalarForwardLookup(readView.nativeRead, plan.text.IndexName, filters, limit, aggregateLimit, &stats); cached != nil {
			ids := cached.ids
			ids.forwardPlan = cached
			return ids, stats, nil
		}
	}
	sets := make([]hybridScalarIDs, 0, len(filters))
	for i := range filters {
		stats.ScalarFilterLookups++
		var set hybridScalarIDs
		var inputIDs uint64
		var truncated bool
		var err error
		if plan.nativeScratch != nil {
			inspectLimit := limit
			if inspectLimit < maxCollectionInt {
				inspectLimit++
			}
			set, inputIDs, truncated, err = lookup.leafProbeBeforeCopy(filters[i], limit, inspectLimit, nil, nil)
			if truncated && err == nil {
				err = fmt.Errorf("%w: scalar lookup limit %d", ErrHybridSearchIndexUnavailable, limit)
			}
		} else {
			set, inputIDs, truncated, err = lookup.leafAllowSet(filters[i], limit)
		}
		stats.ScalarFilterInputIDs += inputIDs
		if truncated {
			stats.Truncated++
		}
		if err != nil {
			return hybridScalarIDs{}, stats, err
		}
		if stats.ScalarFilterInputIDs > uint64(aggregateLimit) {
			stats.Truncated++
			return hybridScalarIDs{}, stats, fmt.Errorf("%w: hybrid scalar conjunction exceeded aggregate input-ID limit %d", ErrHybridSearchIndexUnavailable, aggregateLimit)
		}
		sets = append(sets, set)
	}
	if plan.nativeScratch != nil {
		slices.SortStableFunc(sets, func(a, b hybridScalarIDs) int { return a.len() - b.len() })
	} else {
		sort.SliceStable(sets, func(i, j int) bool { return sets[i].len() < sets[j].len() })
	}
	allowSet := sets[0]
	for i := 1; i < len(sets); i++ {
		stats.ScalarFilterIntersectionSteps++
		for id := range allowSet.all {
			if ok := sets[i].contains(id); !ok {
				allowSet.delete(id)
			}
		}
	}
	stats.ScalarFilterFinalIDs = uint64(allowSet.len())
	if plan.scalarFilterStrategy == HybridScalarFilterStrategyPrefilter {
		stats.ScalarPrefilterIDs = uint64(allowSet.len())
	}
	if forwardEligible && allowSet.present() && allowSet.len() != 0 {
		build := &plan.nativeScratch.scalarForwardBuild
		*build = nativeScalarForwardPlan{textIndex: plan.text.IndexName, lookupLimit: limit, aggregateLimit: aggregateLimit, rawFilters: filters, ids: allowSet}
		allowSet.forwardPlan = build
	}
	return allowSet, stats, nil
}

func (view *hybridScalarLookupView) leafProbe(filter HybridScalarFilter, limit int) (hybridScalarIDs, uint64, bool, error) {
	return view.leafProbeBeforeCopy(filter, limit, 0, nil, nil)
}

// beforeCopy lets bounded prepared consumers charge borrowed posting IDs before
// the existing owning set copies them. Ordinary lookup semantics are unchanged.
func (view *hybridScalarLookupView) leafProbeBeforeCopy(filter HybridScalarFilter, limit, maxInspected int, inspected *int, beforeCopy func([]byte) error) (hybridScalarIDs, uint64, bool, error) {
	var set hybridScalarIDs
	var admit func(uint64) error
	if view.catalog.nativeText != nil {
		admit = view.catalog.nativeText.admit
	}
	inputIDs, truncated, err := view.visitLeafIDs(filter, limit, maxInspected, inspected, func(id []byte) error {
		if beforeCopy != nil {
			if err := beforeCopy(id); err != nil {
				return err
			}
		}
		if !set.present() {
			if admit != nil {
				index, err := newLocalIDIndex(max(0, min(limit, 64)), admit)
				if err != nil {
					return err
				}
				set = nativeScalarIDs(index)
			} else {
				set = legacyScalarIDs(make(hybridScalarAllowSet, max(0, min(limit, 64))))
			}
		}
		if set.native != nil {
			return set.native.setCopy(id, 0)
		}
		set.legacy[string(id)] = struct{}{}
		return nil
	})
	if err != nil {
		return hybridScalarIDs{}, inputIDs, false, err
	}
	if !set.present() {
		if admit != nil {
			index, err := newLocalIDIndex(0, admit)
			if err != nil {
				return hybridScalarIDs{}, inputIDs, false, err
			}
			set = nativeScalarIDs(index)
		} else {
			set = legacyScalarIDs(hybridScalarAllowSet{})
		}
	}
	return set, inputIDs, truncated, nil
}

// visitLeafIDs borrows each ID only for the synchronous callback. The owning
// leaf probe and bounded prepared consumer share the same iterator contract.
func (view *hybridScalarLookupView) visitLeafIDs(filter HybridScalarFilter, limit, maxInspected int, inspected *int, visit func([]byte) error) (uint64, bool, error) {
	if err := ValidateIndexName(filter.IndexName); err != nil {
		return 0, false, fmt.Errorf("%w: hybrid scalar filter index %q lookup failed: %w", ErrHybridSearchIndexUnavailable, filter.IndexName, err)
	}
	idx, ok := findIndex(view.catalog.meta.Indexes, filter.IndexName)
	if !ok {
		return 0, false, fmt.Errorf("%w: hybrid scalar filter index %q is unavailable", ErrHybridSearchIndexUnavailable, filter.IndexName)
	}
	if orderedBSONIndexRequiresCompoundRangeAPI(idx) {
		return 0, false, fmt.Errorf("%w: hybrid scalar filter index %q requires compound range lookup", ErrHybridSearchIndexUnavailable, filter.IndexName)
	}
	opts := IndexRangeOptions{
		Lower: IndexRangeBound{Value: filter.Value, Inclusive: true},
		Upper: IndexRangeBound{Value: filter.Value, Inclusive: true},
		Limit: limit,
	}
	if filter.Range != nil {
		opts = *filter.Range
		opts.Limit = limit
	}
	// Bound encoding uses the captured declaration and the same allowance as
	// ordinary native index reads. Admit before allocating encoded range keys.
	if view.catalog.nativeText != nil {
		for _, bound := range []IndexRangeBound{opts.Lower, opts.Upper} {
			if bound.Unbounded {
				continue
			}
			charge, err := nativeIndexQueryCharge(idx, bound.Value)
			if err != nil {
				return 0, false, err
			}
			if err := view.catalog.nativeText.admit(charge); err != nil {
				return 0, false, err
			}
		}
	}
	start, end, empty, err := indexRangeScanBounds(idx.ValueType, opts)
	if err != nil {
		return 0, false, fmt.Errorf("%w: hybrid scalar filter index %q lookup failed: %w", ErrHybridSearchIndexUnavailable, filter.IndexName, err)
	}
	if empty {
		return 0, false, nil
	}
	exactPrefix, exactPrefixScan, err := exactIndexRangePrefix(idx.ValueType, opts)
	if err != nil {
		return 0, false, fmt.Errorf("%w: hybrid scalar filter index %q lookup failed: %w", ErrHybridSearchIndexUnavailable, filter.IndexName, err)
	}
	var bufferedTable memtable.Table
	if exactPrefixScan {
		bufferedTable, err = bufferedIndexPrefixTableLocked(view.domain, view.catalog.meta.Name, filter.IndexName, false, exactPrefix, 0)
	} else {
		bufferedTable, err = bufferedIndexRangeTableLocked(view.domain, view.catalog.meta.Name, filter.IndexName, start, end, 0, nil)
	}
	if err != nil {
		return 0, false, fmt.Errorf("%w: hybrid scalar filter index %q lookup failed: %w", ErrHybridSearchIndexUnavailable, filter.IndexName, err)
	}
	if bufferedTable != nil {
		defer resetCollectionRunTable(bufferedTable)
	}
	var bufferedIt iterator.UnsafeIterator
	if bufferedTable != nil {
		bufferedIt = bufferedTable.NewIterator(start, end)
		defer func() { _ = bufferedIt.Close() }()
	}
	var persistedIt iterator.UnsafeIterator
	if view.catalog.nativeText != nil {
		persistedIt, err = collectionIteratorAtCatalogRootWithInspectionError(view.snapshot, view.catalog, collectionSecondaryRootName(view.catalog.meta.Name, idx.Name), start, end, true, maxInspected, nil, view.context.Err)
		// Native seek already counts shadowed and tombstoned physical sources.
		maxInspected, inspected = 0, nil
	} else {
		persistedIt, err = collectionIteratorAtCatalogRoot(view.snapshot, view.catalog, collectionSecondaryRootName(view.catalog.meta.Name, idx.Name), start, end, true)
	}
	if err != nil {
		return 0, false, fmt.Errorf("%w: hybrid scalar filter index %q lookup failed: %w", ErrHybridSearchIndexUnavailable, filter.IndexName, err)
	}
	if persistedIt != nil {
		defer func() { _ = persistedIt.Close() }()
	}
	var admitTemporary func(uint64) error
	if view.catalog.nativeText != nil {
		admitTemporary = view.catalog.nativeText.admit
	}
	var inputIDs uint64
	truncated, err := scanMergedCollectionIndexIDsWithOptionsAndDirectionWorkCap(bufferedIt, persistedIt, idx.ValueType, limit, false, maxInspected, scanMergedCollectionIndexIDOptions{Context: view.context, DedupeDocumentID: shouldDedupeIndexDocumentIDs(idx, view.catalog.meta.Options), Inspected: inspected, admitTemporary: admitTemporary}, func(id []byte) (bool, error) {
		inputIDs++
		err := visit(id)
		return err == nil, err
	})
	if err != nil {
		return inputIDs, false, fmt.Errorf("%w: hybrid scalar filter index %q lookup failed: %w", ErrHybridSearchIndexUnavailable, filter.IndexName, err)
	}
	return inputIDs, truncated, nil
}

func (view *hybridScalarLookupView) leafAllowSet(filter HybridScalarFilter, limit int) (hybridScalarIDs, uint64, bool, error) {
	set, inputIDs, truncated, err := view.leafProbe(filter, limit)
	if err != nil {
		return hybridScalarIDs{}, inputIDs, false, err
	}
	if truncated {
		return hybridScalarIDs{}, inputIDs, true, fmt.Errorf("%w: hybrid scalar filter index %q exceeded bounded lookup limit %d", ErrHybridSearchIndexUnavailable, filter.IndexName, limit)
	}
	return set, inputIDs, false, nil
}

func (c *Collection) hybridScalarLeafAllowSet(filter HybridScalarFilter, limit int) (hybridScalarIDs, uint64, bool, error) {
	exists, err := c.hybridScalarIndexExists(filter.IndexName)
	if err != nil {
		return hybridScalarIDs{}, 0, false, fmt.Errorf("%w: hybrid scalar filter index %q lookup failed: %w", ErrHybridSearchIndexUnavailable, filter.IndexName, err)
	}
	if !exists {
		return hybridScalarIDs{}, 0, false, fmt.Errorf("%w: hybrid scalar filter index %q is unavailable", ErrHybridSearchIndexUnavailable, filter.IndexName)
	}
	var ids [][]byte
	var truncated bool
	if filter.Range != nil {
		rangeOpts := *filter.Range
		rangeOpts.Limit = limit
		ids, truncated, err = c.findByIndexRange(filter.IndexName, rangeOpts)
	} else {
		ids, truncated, err = c.findByIndexValue(filter.IndexName, filter.Value, limit)
	}
	inputIDs := uint64(len(ids))
	if err != nil {
		return hybridScalarIDs{}, inputIDs, false, fmt.Errorf("%w: hybrid scalar filter index %q lookup failed: %w", ErrHybridSearchIndexUnavailable, filter.IndexName, err)
	}
	if truncated {
		return hybridScalarIDs{}, inputIDs, true, fmt.Errorf("%w: hybrid scalar filter index %q exceeded bounded lookup limit %d", ErrHybridSearchIndexUnavailable, filter.IndexName, limit)
	}
	set := make(hybridScalarAllowSet, len(ids))
	for _, id := range ids {
		set[string(id)] = struct{}{}
	}
	return legacyScalarIDs(set), inputIDs, false, nil
}

func (c *Collection) hybridScalarIndexExists(indexName string) (bool, error) {
	if err := ValidateIndexName(indexName); err != nil {
		return false, err
	}
	if c == nil {
		return false, errCollectionNil
	}
	if c.db == nil {
		return false, errCollectionDBNil
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return false, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()
	catalog, err := c.catalogForSnapshot(snap)
	if err != nil {
		return false, err
	}
	if catalog == nil {
		return false, errCollectionNotFound
	}
	_, ok := findIndex(catalog.meta.Indexes, indexName)
	return ok, nil
}

func (c *Collection) hybridSearchCandidates(plan hybridSearchExecutionPlan, allowSet hybridScalarIDs) ([]HybridSearchCandidate, HybridSearchStats, error) {
	var out []HybridSearchCandidate
	if capHint := hybridSearchCandidatePreallocHint(plan); capHint > 0 {
		out = make([]HybridSearchCandidate, 0, capHint)
	}
	var stats HybridSearchStats
	var textResponse, vectorResponse HybridCandidateResponse
	var textErr, vectorErr error
	var acquisition *nativeColumnGraphPreparedSearchAcquisition
	searchVector := func() (HybridCandidateResponse, error) {
		selectedTyped := c.typedGraphServingPolicy() != nil
		if plan.nativeColumnGraph || selectedTyped {
			var filter *HybridScalarFilter
			// Keep prefilter admission/order in the executor, but let the
			// selected owner search its captured base and current mutations.
			if plan.ownerBoundVectorScalar || (selectedTyped && allowSet.present()) {
				filter = plan.scalarFilter
			}
			if plan.readView != nil {
				vectorAllowSet := allowSet
				return c.searchHybridVectorCandidatesDeclaredScalarAtReadViewWithAllowSet(plan.context, *plan.vector, filter, plan.readView, plan.readOwnerAcquireNanos, plan.ownerBoundVectorScalar, vectorAllowSet, acquisition)
			}
			return c.searchHybridVectorCandidatesDeclaredScalar(*plan.vector, filter)
		}
		return c.searchHybridVectorCandidatesWithAllowSetBudget(*plan.vector, allowSet, plan.vectorCandidateAllowSetBudget)
	}

	// Explicit source-order strategies retain sequential short-circuit
	// semantics. Other strategies can overlap independent candidate reads.
	switch plan.scalarFilterStrategy {
	case HybridScalarFilterStrategyTextFirst:
		if plan.text != nil {
			textResponse, textErr = c.searchHybridTextCandidatesWithScanBudgetAndRLSAtReadView(*plan.text, allowSet, plan.rlsAllowedIDs, plan.textCandidateScanBudget, plan.readView)
		}
		if textErr == nil && plan.vector != nil {
			vectorResponse, vectorErr = searchVector()
		}
	case HybridScalarFilterStrategyVectorFirst:
		if plan.vector != nil {
			vectorResponse, vectorErr = searchVector()
		}
		if vectorErr == nil && plan.text != nil {
			textResponse, textErr = c.searchHybridTextCandidatesWithScanBudgetAndRLSAtReadView(*plan.text, allowSet, plan.rlsAllowedIDs, plan.textCandidateScanBudget, plan.readView)
		}
	default:
		if plan.text != nil && plan.vector != nil {
			if plan.nativeColumnGraph {
				// Finish cold pack validation before text scratch grows on this
				// same captured cut. Only preparation is ordered: warm traversal
				// and text candidates still execute concurrently below. Hand the
				// actual acquisition statistics to traversal exactly once.
				prepareErr := validateHybridVectorCandidateQuery(*plan.vector)
				if prepareErr == nil {
					prepareErr = plan.nativeScratch.admit(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeColumnGraphPreparedSearchAcquisition{}))))
				}
				if prepareErr != nil {
					vectorResponse.Stats = hybridVectorCandidateStatsFromSearch(plan.vector.CandidateLimit, VectorIndexSearchStats{}, 0)
					vectorResponse.Stats.FailClosed = 1
					vectorResponse.Stats.FailClosedReason = hybridVectorCandidateFailClosedReason(prepareErr)
					vectorErr = hybridVectorCandidateError(prepareErr, plan.vector.IndexName)
				} else {
					acquisition = &nativeColumnGraphPreparedSearchAcquisition{}
					opts := hybridVectorSearchOptions(*plan.vector)
					opts.Context = plan.context
					opts.StatsMode = VectorIndexSearchStatsModeProduction
					acquisition.prepared, acquisition.response, acquisition.stats, acquisition.err = c.acquireNativeColumnGraphPreparedSearchAtRead(opts, plan.readView.nativeRead)
				}
			}
			var wg sync.WaitGroup
			if vectorErr == nil {
				wg.Add(1)
				go func() {
					defer wg.Done()
					vectorResponse, vectorErr = searchVector()
				}()
			}
			textResponse, textErr = c.searchHybridTextCandidatesWithScanBudgetAndRLSAtReadView(*plan.text, allowSet, plan.rlsAllowedIDs, plan.textCandidateScanBudget, plan.readView)
			wg.Wait()
		} else {
			if plan.text != nil {
				textResponse, textErr = c.searchHybridTextCandidatesWithScanBudgetAndRLSAtReadView(*plan.text, allowSet, plan.rlsAllowedIDs, plan.textCandidateScanBudget, plan.readView)
			}
			if plan.vector != nil {
				vectorResponse, vectorErr = searchVector()
			}
		}
	}
	if plan.scalarFilterStrategy == HybridScalarFilterStrategyVectorFirst {
		hybridMergeStats(&stats, vectorResponse.Stats)
		hybridMergeStats(&stats, textResponse.Stats)
	} else {
		hybridMergeStats(&stats, textResponse.Stats)
		hybridMergeStats(&stats, vectorResponse.Stats)
	}
	if plan.scalarFilterStrategy == HybridScalarFilterStrategyVectorFirst {
		if vectorErr != nil {
			return nil, stats, hybridCandidateSourceError{source: HybridCandidateSourceVector, err: vectorErr}
		}
		if textErr != nil {
			return nil, stats, hybridCandidateSourceError{source: HybridCandidateSourceText, err: textErr}
		}
		out = appendHybridSearchCandidates(out, vectorResponse.Candidates)
		out = appendHybridSearchCandidates(out, textResponse.Candidates)
		return out, stats, nil
	}
	if textErr != nil {
		return nil, stats, hybridCandidateSourceError{source: HybridCandidateSourceText, err: textErr}
	}
	if vectorErr != nil {
		return nil, stats, hybridCandidateSourceError{source: HybridCandidateSourceVector, err: vectorErr}
	}
	out = appendHybridSearchCandidates(out, textResponse.Candidates)
	out = appendHybridSearchCandidates(out, vectorResponse.Candidates)
	return out, stats, nil
}

func hybridSearchCandidatePreallocHint(plan hybridSearchExecutionPlan) int {
	if plan.text == nil || plan.vector == nil {
		return 0
	}
	hint := 0
	if plan.text.CandidateLimit > 0 {
		hint = plan.text.CandidateLimit
		if hint >= hybridCandidatePreallocLimit {
			return hybridCandidatePreallocLimit
		}
	}
	if plan.vector.CandidateLimit > 0 {
		if plan.vector.CandidateLimit >= hybridCandidatePreallocLimit-hint {
			return hybridCandidatePreallocLimit
		}
		hint += plan.vector.CandidateLimit
	}
	return hint
}

func appendHybridSearchCandidates(dst, src []HybridSearchCandidate) []HybridSearchCandidate {
	if len(src) == 0 {
		return dst
	}
	if dst == nil {
		return src
	}
	return append(dst, src...)
}

func hybridFilterCandidatesByRLSAllowSet(candidates []HybridSearchCandidate, allowSet hybridScalarIDs) []HybridSearchCandidate {
	if !allowSet.present() || len(candidates) == 0 {
		return candidates
	}
	filtered := make([]HybridSearchCandidate, 0, len(candidates))
	for _, cand := range candidates {
		if allowSet.contains(string(cand.ID)) {
			filtered = append(filtered, cand)
		}
	}
	return filtered
}

func intersectHybridScalarIDs(a, b hybridScalarIDs) hybridScalarIDs {
	if !a.present() {
		return b
	}
	if !b.present() {
		return a
	}
	if b.sorted != nil {
		var ids [][]byte
		for _, id := range b.sorted.IDs {
			if a.contains(string(id)) {
				ids = append(ids, id)
			}
		}
		set := SortedDocIDSet{IDs: ids}
		return sortedScalarIDs(&set)
	}
	if a.sorted != nil {
		var ids [][]byte
		for _, id := range a.sorted.IDs {
			if b.contains(string(id)) {
				ids = append(ids, id)
			}
		}
		set := SortedDocIDSet{IDs: ids}
		return sortedScalarIDs(&set)
	}
	var ids [][]byte
	a.all(func(id string) bool {
		if b.contains(id) {
			ids = append(ids, []byte(id))
		}
		return true
	})
	set := NewSortedDocIDSet(ids)
	return sortedScalarIDs(&set)
}

func hybridFilterCandidatesByScalarAllowSet(candidates []HybridSearchCandidate, allowSet hybridScalarIDs, stats *HybridSearchStats) []HybridSearchCandidate {
	if !allowSet.present() {
		return candidates
	}
	out := candidates[:0]
	for _, candidate := range candidates {
		if stats != nil {
			stats.ScalarPostfilterChecks++
		}
		if ok := allowSet.contains(string(candidate.ID)); ok {
			if stats != nil {
				stats.ScalarFilterMatched++
			}
			out = append(out, candidate)
		} else if stats != nil {
			stats.ScalarFilterRejected++
		}
	}
	return out
}

func hybridParentCollapseBinding(topK, maxChunksPerParent int) bool {
	return maxChunksPerParent > 0 && maxChunksPerParent < topK
}

func hybridFusePlannedCandidates(candidates []HybridSearchCandidate, plan hybridSearchExecutionPlan) ([]HybridSearchResult, HybridSearchStats, error) {
	topK := plan.topK
	if hybridParentCollapseBinding(plan.topK, plan.maxChunksPerParent) || (plan.scalarFilter != nil && (plan.scalarFilterStrategy == HybridScalarFilterStrategyPostfilter || plan.scalarFilterStrategy == HybridScalarFilterStrategyIndexStatePostfilter)) {
		topK = len(candidates)
	}
	if plan.nativeScratch != nil {
		if err := plan.nativeScratch.admitFusion(candidates); err != nil {
			return nil, HybridSearchStats{}, err
		}
		return fuseHybridSearchCandidatesAdmitted(candidates, plan.fusion, topK, plan.nativeScratch.admitFn)
	}
	return FuseHybridSearchCandidates(candidates, plan.fusion, topK)
}

func hybridFilterResultsByScalarAllowSet(results []HybridSearchResult, allowSet hybridScalarIDs, topK int, stats *HybridSearchStats) []HybridSearchResult {
	if !allowSet.present() {
		return results
	}
	filtered := results[:0]
	for _, result := range results {
		if stats != nil {
			stats.ScalarPostfilterChecks++
		}
		if ok := allowSet.contains(string(result.ID)); ok {
			if stats != nil {
				stats.ScalarFilterMatched++
			}
			filtered = append(filtered, result)
		} else if stats != nil {
			stats.ScalarFilterRejected++
		}
	}
	limit := topK
	if limit < 0 {
		limit = 0
	}
	if limit > len(filtered) {
		limit = len(filtered)
	}
	if stats != nil {
		stats.CandidatesAfterFilter = uint64(limit)
		if limit < len(filtered) {
			stats.Truncated += uint64(len(filtered) - limit)
		}
	}
	out := filtered[:limit]
	for i := range out {
		out[i].Rank = i + 1
	}
	return out
}

// hybridCollapseResultsByParent preserves fused order while enforcing the
// canonical built-in <parent>#<ordinal> chunk identity. IDs that do not both
// parse and round-trip through ChildDocumentID are independent documents and
// never share a parent-count key.
func hybridCollapseResultsByParent(results []HybridSearchResult, topK, maxChunksPerParent int, stats *HybridSearchStats) []HybridSearchResult {
	out, _ := hybridCollapseResultsByParentAdmitted(results, topK, maxChunksPerParent, stats, nil)
	return out
}

func hybridCollapseResultsByParentAdmitted(results []HybridSearchResult, topK, maxChunksPerParent int, stats *HybridSearchStats, admit func(uint64) error) ([]HybridSearchResult, error) {
	if !hybridParentCollapseBinding(topK, maxChunksPerParent) {
		return results, nil
	}
	var parentCounts map[string]int
	var parents *localIDIndex
	var counts []int
	if admit != nil {
		bound := min(len(results), topK)
		if err := admitLocalIDArray(admit, bound, uint64(unsafe.Sizeof(int(0)))); err != nil {
			return nil, err
		}
		var err error
		parents, err = newLocalIDIndex(bound, admit)
		if err != nil {
			return nil, err
		}
		counts = make([]int, bound)
	} else {
		parentCounts = make(map[string]int, min(len(results), topK))
	}
	out := results[:0]
	for _, result := range results {
		if len(out) == topK {
			break
		}
		id := unsafeStringFromBytes(result.ID)
		if parents == nil {
			id = string(result.ID)
		}
		if admit != nil {
			// Atoi's error header/string copy, Itoa's bounded integer bytes,
			// canonical concatenation, and invalid-parent error are independent
			// allocations. Reserve before invoking the unchanged validators.
			for _, n := range [5]uint64{uint64(unsafe.Sizeof(strconv.NumError{})), uint64(len(id)), 20, uint64(len(id)), uint64(unsafe.Sizeof(chunking.ParentIDError{}))} {
				if err := admit(memtable.COWAllocationCharge(n)); err != nil {
					return nil, err
				}
			}
		}
		parentID, ordinal, child := chunking.ParseChildID(id)
		if child && chunking.ChildDocumentID(parentID, ordinal) == id && chunking.ValidateParentID(parentID) == nil {
			count, ordinal := 0, 0
			if parents != nil {
				var ok bool
				ordinal, ok = parents.lookup(parentID)
				if !ok {
					ordinal = parents.count
					if err := parents.setBorrowed(parentID, ordinal); err != nil {
						return nil, err
					}
				}
				count = counts[ordinal]
			} else {
				count = parentCounts[parentID]
			}
			if count >= maxChunksPerParent {
				if stats != nil {
					stats.CollapseRejections++
				}
				continue
			}
			if parents != nil {
				counts[ordinal]++
			} else {
				parentCounts[parentID]++
			}
		}
		result.Rank = len(out) + 1
		out = append(out, result)
	}
	if stats != nil {
		stats.Truncated += uint64(len(results) - len(out))
		if len(out) < topK {
			stats.CollapseExhaustions++
		}
	}
	return out, nil
}

func (c *Collection) hybridFetchResultDocuments(response *HybridSearchResponse, opts DocumentFetchOptions, baseState hybridSearchStateToken) error {
	if response == nil || len(response.Results) == 0 {
		return nil
	}
	view, err := c.openCollectionReadViewUnchecked()
	if err != nil {
		return fmt.Errorf("%w: hybrid final document read view unavailable: %w", ErrHybridSearchIndexUnavailable, err)
	}
	defer func() { _ = view.Close() }()
	return c.hybridFetchResultDocumentsAtReadView(response, opts, baseState, view)
}

func (c *Collection) hybridFetchResultDocumentsAtReadView(response *HybridSearchResponse, opts DocumentFetchOptions, baseState hybridSearchStateToken, view *CollectionReadView) error {
	if response == nil || len(response.Results) == 0 {
		return nil
	}
	if view == nil || view.collection != c {
		return fmt.Errorf("%w: hybrid final document read view unavailable", ErrHybridSearchIndexUnavailable)
	}
	ids := make([][]byte, len(response.Results))
	for i := range response.Results {
		ids[i] = response.Results[i].ID
	}
	if err := hybridSearchCheckCurrentSnapshot(hybridSearchReadViewStateToken(view), baseState); err != nil {
		return err
	}
	fetch, err := view.fetchDocumentsByIDUnchecked(ids, opts)
	hybridMergeDocumentFetchStats(&response.Stats, fetch.Stats)
	if err != nil {
		return fmt.Errorf("%w: hybrid final document fetch failed: %w", ErrHybridSearchIndexUnavailable, err)
	}
	if len(fetch.Results) != len(response.Results) {
		return fmt.Errorf("%w: hybrid final document fetch returned %d results for %d ids", ErrHybridSearchIndexUnavailable, len(fetch.Results), len(response.Results))
	}
	for i := range fetch.Results {
		if !fetch.Results[i].Found {
			return fmt.Errorf("%w: hybrid final document %q not found", ErrHybridSearchIndexUnavailable, string(fetch.Results[i].ID))
		}
		if view.nativeRead != nil {
			// Fetch owns independent output; this private response has no other
			// escaping owner. Transfer it without a second full document copy and
			// limit capacity so caller appends cannot expose unrelated backing.
			doc := fetch.Results[i].Document
			response.Results[i].Document = doc[:len(doc):len(doc)]
			fetch.Results[i].Document = nil
		} else {
			response.Results[i].Document = bytes.Clone(fetch.Results[i].Document)
		}
		response.Results[i].DocumentFound = true
	}
	return nil
}

func hybridSearchSnapshotFromState(token hybridSearchStateToken) HybridSearchSnapshot {
	snapshot := HybridSearchSnapshot{Consistency: HybridConsistencyCurrentSnapshot}
	if !token.available {
		return snapshot
	}
	state := token.state
	snapshot.CommitSeq = state.CommitSeq
	snapshot.SystemRootPageID = state.SystemRootPageID
	if token.native {
		snapshot.Native = true
		snapshot.NativeLogicalSequence = token.logicalSequence
		snapshot.CollectionIncarnation = token.incarnation
		snapshot.DocumentGeneration = token.documentGeneration
	} else {
		snapshot.CollectionGeneration = state.CommitSeq
	}
	return snapshot
}

func hybridSearchCheckCurrentSnapshot(current, base hybridSearchStateToken) error {
	if !current.available || !base.available {
		return fmt.Errorf("%w: hybrid search current snapshot disappeared", ErrHybridSearchStaleIndex)
	}
	if current.native || base.native {
		if !current.native || !base.native || current.logicalSequence != base.logicalSequence {
			return fmt.Errorf("%w: native hybrid logical sequence changed from %d to %d", ErrHybridSearchStaleIndex, base.logicalSequence, current.logicalSequence)
		}
		return nil
	}
	currentState := current.state
	baseState := base.state
	if currentState.CommitSeq != baseState.CommitSeq || currentState.SystemRootPageID != baseState.SystemRootPageID || currentState.RootPageID != baseState.RootPageID {
		return fmt.Errorf("%w: hybrid search snapshot changed from commit=%d system_root=%d root=%d to commit=%d system_root=%d root=%d", ErrHybridSearchStaleIndex, baseState.CommitSeq, baseState.SystemRootPageID, baseState.RootPageID, currentState.CommitSeq, currentState.SystemRootPageID, currentState.RootPageID)
	}
	return nil
}

func hybridMergeStats(dst *HybridSearchStats, src HybridSearchStats) {
	if dst == nil {
		return
	}
	dst.TextCandidatesRequested += src.TextCandidatesRequested
	dst.TextCandidateBudgetEffective += src.TextCandidateBudgetEffective
	dst.TextCandidatesReturned += src.TextCandidatesReturned
	dst.TextPostingsScanned += src.TextPostingsScanned
	dst.TextPostingBlocksVisited += src.TextPostingBlocksVisited
	dst.TextPostingBlocksSkipped += src.TextPostingBlocksSkipped
	dst.TextBlockMaxFallbacks += src.TextBlockMaxFallbacks
	dst.TextBlockMaxThresholds += src.TextBlockMaxThresholds
	dst.TextWANDPivots += src.TextWANDPivots
	dst.TextScalarPrefilterIDs += src.TextScalarPrefilterIDs
	dst.TextScalarPostingBlocksSkipped += src.TextScalarPostingBlocksSkipped
	dst.TextScalarPostingsRejected += src.TextScalarPostingsRejected
	dst.TextCandidatesScored += src.TextCandidatesScored
	dst.TextStateLookups += src.TextStateLookups
	dst.TextNormLookups += src.TextNormLookups
	dst.TextMatchDetailsBuilt += src.TextMatchDetailsBuilt
	dst.TextPositionLookups += src.TextPositionLookups
	dst.TextPhraseCandidatesChecked += src.TextPhraseCandidatesChecked
	dst.TextPhraseCandidatesMatched += src.TextPhraseCandidatesMatched
	dst.VectorCandidatesRequested += src.VectorCandidatesRequested
	dst.VectorCandidateBudgetEffective += src.VectorCandidateBudgetEffective
	dst.VectorCandidatesReturned += src.VectorCandidatesReturned
	dst.VectorCandidatesExamined += src.VectorCandidatesExamined
	dst.VectorEdgesVisited += src.VectorEdgesVisited
	if src.VectorRoute != nil {
		receipt := *src.VectorRoute
		dst.VectorRoute = &receipt
	}
	dst.VectorQuantizedScoreCalls += src.VectorQuantizedScoreCalls
	dst.VectorQuantizedCodeBytesRead += src.VectorQuantizedCodeBytesRead
	dst.VectorQuantizedRerankCandidates += src.VectorQuantizedRerankCandidates
	dst.VectorQuantizedRerankExactScoreCalls += src.VectorQuantizedRerankExactScoreCalls
	dst.VectorPackedExactScoreCalls += src.VectorPackedExactScoreCalls
	dst.VectorPackedExactScoreCandidates += src.VectorPackedExactScoreCandidates
	dst.VectorPackedExactVectorBytesRead += src.VectorPackedExactVectorBytesRead
	if src.VectorFilteredRoute != FilteredVectorRouteNone {
		dst.VectorFilteredRoute = src.VectorFilteredRoute
	}
	if src.VectorFilteredEligibleDocs > dst.VectorFilteredEligibleDocs {
		dst.VectorFilteredEligibleDocs = src.VectorFilteredEligibleDocs
	}
	if src.VectorFilteredTotalLiveVectors > dst.VectorFilteredTotalLiveVectors {
		dst.VectorFilteredTotalLiveVectors = src.VectorFilteredTotalLiveVectors
	}
	dst.VectorFilteredTopUpFallback += src.VectorFilteredTopUpFallback
	dst.ScalarPrefilterIDs += src.ScalarPrefilterIDs
	dst.ScalarFilterLookups += src.ScalarFilterLookups
	dst.ScalarFilterInputIDs += src.ScalarFilterInputIDs
	dst.ScalarFilterIntersectionSteps += src.ScalarFilterIntersectionSteps
	dst.ScalarFilterFinalIDs += src.ScalarFilterFinalIDs
	dst.ScalarPostfilterChecks += src.ScalarPostfilterChecks
	dst.ScalarFilterMatched += src.ScalarFilterMatched
	dst.ScalarFilterRejected += src.ScalarFilterRejected
	if src.ScalarFilterPlan != "" && src.ScalarFilterPlan != NativeScalarFilterPlanNone {
		dst.ScalarFilterPlan = src.ScalarFilterPlan
	}
	dst.ScalarFilterProbeTruncated += src.ScalarFilterProbeTruncated
	dst.ScalarFilterVisited += src.ScalarFilterVisited
	dst.ScalarFilterUnderfill += src.ScalarFilterUnderfill
	dst.ScalarFilterExactScoring += src.ScalarFilterExactScoring
	dst.ScalarFilterPlanCacheHits += src.ScalarFilterPlanCacheHits
	dst.ScalarFilterPlanCacheMisses += src.ScalarFilterPlanCacheMisses
	dst.ScalarFilterPlanCacheInvalidations += src.ScalarFilterPlanCacheInvalidations
	dst.ScalarFilterPlanCacheGenerationBypasses += src.ScalarFilterPlanCacheGenerationBypasses
	dst.ScalarFilterPlanCacheEvictions += src.ScalarFilterPlanCacheEvictions
	dst.ScalarFilterPlanCacheEntries = max(dst.ScalarFilterPlanCacheEntries, src.ScalarFilterPlanCacheEntries)
	dst.ScalarFilterPlanCacheRetainedBytes = max(dst.ScalarFilterPlanCacheRetainedBytes, src.ScalarFilterPlanCacheRetainedBytes)
	if src.ScalarFilterSelectivityPPM != 0 {
		dst.ScalarFilterSelectivityPPM = src.ScalarFilterSelectivityPPM
	}
	dst.CandidatesFused += src.CandidatesFused
	dst.CandidatesAfterFusion += src.CandidatesAfterFusion
	dst.FusionTextOnly += src.FusionTextOnly
	dst.FusionVectorOnly += src.FusionVectorOnly
	dst.FusionBoth += src.FusionBoth
	dst.CollapseRejections += src.CollapseRejections
	dst.CollapseExhaustions += src.CollapseExhaustions
	dst.FusionDuplicateCandidates += src.FusionDuplicateCandidates
	dst.CandidatesAfterFilter += src.CandidatesAfterFilter
	dst.DocumentsFetched += src.DocumentsFetched
	dst.DocumentsMissing += src.DocumentsMissing
	dst.FullDocumentScanFallbacks += src.FullDocumentScanFallbacks
	dst.Truncated += src.Truncated
	if dst.CandidateBudgetPolicy == "" {
		dst.CandidateBudgetPolicy = src.CandidateBudgetPolicy
	}
	if dst.CandidateBudgetStopReason == "" || dst.CandidateBudgetStopReason == HybridCandidateBudgetStopReasonNone {
		dst.CandidateBudgetStopReason = src.CandidateBudgetStopReason
	}
	dst.CandidateBudgetFallbacks += src.CandidateBudgetFallbacks
	if dst.CandidateBudgetFallbackReason == "" || dst.CandidateBudgetFallbackReason == HybridCandidateBudgetStopReasonNone {
		dst.CandidateBudgetFallbackReason = src.CandidateBudgetFallbackReason
	}
	dst.CandidateBudgetIterations += src.CandidateBudgetIterations
	dst.FailClosed += src.FailClosed
	if dst.FailClosedReason == "" || dst.FailClosedReason == HybridFailClosedReasonNone {
		dst.FailClosedReason = src.FailClosedReason
	}
}

func hybridSetScalarFilterSelectivity(stats *HybridSearchStats) {
	if stats == nil {
		return
	}
	total := stats.ScalarFilterMatched + stats.ScalarFilterRejected
	if total == 0 {
		return
	}
	stats.ScalarFilterSelectivityPPM = stats.ScalarFilterMatched * 1_000_000 / total
}

func hybridMergeDocumentFetchStats(dst *HybridSearchStats, src DocumentMaterializationStats) {
	if dst == nil {
		return
	}
	dst.DocumentsFetched += src.DocumentsFetched
	dst.DocumentsMissing += src.DocumentsMissing
	dst.EmbeddingOutputBytes += src.EmbeddingOutputBytes
}

func hybridSearchFailClosed(response HybridSearchResponse, reason HybridFailClosedReason, err error) (HybridSearchResponse, error) {
	if reason == "" {
		reason = HybridFailClosedReasonUnsupported
	}
	if response.Stats.FailClosed != 1 {
		response.Stats.FailClosed = 1
	}
	response.Stats.FailClosedReason = reason
	response.Results = nil
	response.Candidates = nil
	return response, err
}

func hybridPlanFailClosedReason(err error) HybridFailClosedReason {
	if err == nil {
		return HybridFailClosedReasonNone
	}
	if stringsContainsSnapshotMode(err.Error()) {
		return HybridFailClosedReasonSnapshotMismatch
	}
	return HybridFailClosedReasonUnsupported
}

func stringsContainsSnapshotMode(s string) bool {
	return bytes.Contains([]byte(s), []byte("consistency mode")) || bytes.Contains([]byte(s), []byte("snapshot"))
}

func hybridStatsFailClosedReason(stats HybridSearchStats, fallback HybridFailClosedReason) HybridFailClosedReason {
	if stats.FailClosedReason != "" && stats.FailClosedReason != HybridFailClosedReasonNone {
		return stats.FailClosedReason
	}
	return fallback
}

type hybridCandidateSourceError struct {
	source HybridCandidateSource
	err    error
}

func (e hybridCandidateSourceError) Error() string {
	if e.err == nil {
		return ""
	}
	return e.err.Error()
}

func (e hybridCandidateSourceError) Unwrap() error { return e.err }

func hybridCandidateErrorFailClosedReason(err error) HybridFailClosedReason {
	switch {
	case err == nil:
		return HybridFailClosedReasonNone
	case errors.Is(err, ErrHybridSearchStaleIndex):
		return HybridFailClosedReasonSnapshotMismatch
	case errors.Is(err, ErrHybridSearchIndexUnavailable):
		var sourceErr hybridCandidateSourceError
		if errors.As(err, &sourceErr) {
			switch sourceErr.source {
			case HybridCandidateSourceText:
				return HybridFailClosedReasonTextIndexUnavailable
			case HybridCandidateSourceVector:
				return HybridFailClosedReasonVectorIndexUnavailable
			}
		}
		if errors.Is(err, ErrIndexNotFound) {
			return HybridFailClosedReasonTextIndexUnavailable
		}
		return HybridFailClosedReasonVectorIndexUnavailable
	default:
		return HybridFailClosedReasonUnsupported
	}
}

func hybridStripResultSources(results []HybridSearchResult) {
	for i := range results {
		results[i].Sources = nil
	}
}

func cloneHybridSearchCandidates(in []HybridSearchCandidate) []HybridSearchCandidate {
	if len(in) == 0 {
		return nil
	}
	out := make([]HybridSearchCandidate, len(in))
	for i := range in {
		out[i] = in[i]
		out[i].ID = bytes.Clone(in[i].ID)
		out[i].TextMatches = cloneHybridTextMatches(in[i].TextMatches)
	}
	return out
}

// validateHybridReadView is deliberately local: legacy-only users of
// CollectionReadView.validateOpen still reject native views.
func validateHybridReadView(view *CollectionReadView) error {
	if view != nil && view.nativeRead != nil {
		if view.closed || view.collection == nil || view.nativeLease == nil || view.nativeRead.capture == nil || view.nativeRead.collection == nil {
			return backenddb.ErrClosed
		}
		return nil
	}
	return view.validateOpen()
}

func hybridSearchReadViewStateToken(view *CollectionReadView) hybridSearchStateToken {
	if view != nil && view.nativeRead != nil {
		r := view.nativeRead
		token := hybridSearchSnapshotStateToken(r.capture.Snapshot())
		token.native, token.available = true, true
		token.logicalSequence = r.capture.LogicalSequence()
		token.incarnation, token.documentGeneration = r.collection.incarnation, r.collection.documentGeneration
		return token
	}
	return hybridSearchSnapshotStateToken(view.snapshot)
}

// This operation-private scope grows the view's original receipt. Charges are
// cumulative across serial phases: retired Go backing may coexist until GC.
// No receipt, scratch pool or mutable decoder is installed on a shared owner.
type hybridNativeScratch struct {
	mu                 sync.Mutex
	view               *CollectionReadView
	charged            uint64
	admitFn            func(uint64) error
	scalarForwardBuild nativeScalarForwardPlan
}

func newHybridNativeScratch(view *CollectionReadView) (*hybridNativeScratch, error) {
	n := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(CollectionReadView{}))) + memtable.COWAllocationCharge(uint64(unsafe.Sizeof(hybridNativeScratch{}))) + memtable.COWAllocationCharge(2*uint64(unsafe.Sizeof(uintptr(0))))
	if err := view.nativeLease.Resize(n); err != nil {
		return nil, err
	}
	s := &hybridNativeScratch{view: view, charged: n}
	s.admitFn = s.admit // one admitted method-value closure for this read
	return s, nil
}
func (s *hybridNativeScratch) admit(n uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n > ^uint64(0)-s.charged {
		return memtable.ErrCOWCapacity
	}
	if err := s.view.nativeLease.Resize(s.charged + n); err != nil {
		return err
	}
	s.charged += n
	return nil
}

func (s *hybridNativeScratch) admitFusion(candidates []HybridSearchCandidate) error {
	for _, width := range []uint64{uint64(unsafe.Sizeof(HybridSearchResult{})), uint64(unsafe.Sizeof(HybridSearchCandidate{})), uint64(unsafe.Sizeof([]byte{}))} {
		if err := admitLocalIDArray(s.admitFn, len(candidates), width); err != nil {
			return err
		}
	}
	for _, c := range candidates {
		if err := admitLocalIDArray(s.admitFn, 2, uint64(unsafe.Sizeof(HybridSourceContribution{}))); err != nil {
			return err
		}
		for i := 0; i < 2; i++ {
			if err := s.admit(memtable.COWAllocationCharge(uint64(len(c.ID)))); err != nil {
				return err
			}
			if err := admitLocalIDArray(s.admitFn, len(c.TextMatches), uint64(unsafe.Sizeof(HybridTextMatch{}))); err != nil {
				return err
			}
			for _, m := range c.TextMatches {
				if err := admitLocalIDArray(s.admitFn, len(m.Terms), uint64(unsafe.Sizeof(string("")))); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
