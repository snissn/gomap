package collections

import (
	"errors"
	"fmt"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"unsafe"
)

// hybridTextCandidateDefaultScanCandidateLimit is the finite internal
// postings/scoring guardrail used to produce exact top-N hybrid text candidates
// for modest common-term corpora without changing the public returned-candidate
// budget.
const hybridTextCandidateDefaultScanCandidateLimit = 8 * 1024

// SearchHybridTextCandidates adapts collection-native ranked text search into
// the shared hybrid candidate shape. It is candidate-only: it requests no
// documents from SearchText, reuses response-owned result IDs for response-owned
// HybridSearchCandidate values, assigns one-based source ranks, and fails closed
// if the backing text path reports any full document materialization or scan
// fallback. Match attribution is opt-in through HybridTextQuery.IncludeTextMatches;
// the default candidate path is score-only.
func (c *Collection) SearchHybridTextCandidates(query HybridTextQuery) (HybridCandidateResponse, error) {
	if c != nil && c.RLSEnabled() {
		return HybridCandidateResponse{}, ErrRLSMissingPrincipal
	}
	return c.searchHybridTextCandidates(query, hybridScalarIDs{})
}

func (c *Collection) searchHybridTextCandidates(query HybridTextQuery, allowSet hybridScalarIDs) (HybridCandidateResponse, error) {
	return c.searchHybridTextCandidatesWithScanBudget(query, allowSet, query.CandidateLimit)
}

func (c *Collection) searchHybridTextCandidatesWithScanBudget(query HybridTextQuery, allowSet hybridScalarIDs, scanBudget int) (HybridCandidateResponse, error) {
	return c.searchHybridTextCandidatesWithScanBudgetAtReadView(query, allowSet, scanBudget, nil)
}

func (c *Collection) searchHybridTextCandidatesWithScanBudgetAtReadView(query HybridTextQuery, allowSet hybridScalarIDs, scanBudget int, view *CollectionReadView) (HybridCandidateResponse, error) {
	return c.searchHybridTextCandidatesWithScanBudgetAndRLSAtReadView(query, allowSet, hybridScalarIDs{}, scanBudget, view)
}

func (c *Collection) searchHybridTextCandidatesWithScanBudgetAndRLSAtReadView(query HybridTextQuery, allowSet, rlsAllowedIDs hybridScalarIDs, scanBudget int, view *CollectionReadView) (HybridCandidateResponse, error) {
	if c == nil {
		return HybridCandidateResponse{}, errCollectionNil
	}
	if c.db == nil && (view == nil || view.nativeRead == nil) {
		return HybridCandidateResponse{}, errCollectionDBNil
	}
	requested := query.CandidateLimit
	if err := validateHybridTextCandidateQuery(query); err != nil {
		response := HybridCandidateResponse{Stats: hybridTextCandidateStatsFromSearch(requested, TextSearchStats{}, 0)}
		response.Stats.FailClosed = 1
		response.Stats.FailClosedReason = HybridFailClosedReasonUnsupported
		return response, err
	}
	if scanBudget < requested {
		scanBudget = requested
	}

	resultMode := textSearchResultScoreOnly
	if query.IncludeTextMatches {
		resultMode = textSearchResultTextMatchesOnly
	}
	scanCandidateLimit := hybridTextCandidateScanCandidateLimit(scanBudget)
	if query.ScanCandidateLimit > 0 {
		scanCandidateLimit = query.ScanCandidateLimit
		if scanCandidateLimit < requested {
			scanCandidateLimit = requested
		}
	}
	textOpts := TextSearchOptions{
		IndexName:          query.IndexName,
		Query:              query.Query,
		Fuzzy:              query.Fuzzy,
		Phrase:             query.Phrase,
		QueryMode:          query.QueryMode,
		Operator:           query.Operator,
		TopK:               requested,
		CandidateLimit:     scanCandidateLimit,
		MaxPostingsScanned: query.MaxPostingsScanned,
		IncludeDocuments:   false,
		textV2AllowedIDs:   allowSet,
		rlsAllowedIDs:      rlsAllowedIDs,
	}
	var textResponse TextSearchResponse
	var err error
	if view == nil {
		textResponse, err = c.searchText(textOpts, resultMode)
	} else {
		textResponse, err = c.searchTextAtReadView(textOpts, resultMode, view)
	}
	if err != nil {
		response := HybridCandidateResponse{Stats: hybridTextCandidateStatsFromSearch(requested, textResponse.Stats, 0)}
		response.Stats.FailClosed = 1
		response.Stats.FailClosedReason = hybridTextCandidateFailClosedReason(err)
		return response, hybridTextCandidateError(err, query.IndexName)
	}

	if view != nil && view.nativeRead != nil {
		admit := view.catalog.nativeText.admit
		if err := admit(memtable.COWAllocationCharge(uint64(len(textResponse.Results)) * uint64(unsafe.Sizeof(HybridSearchCandidate{})))); err != nil {
			return HybridCandidateResponse{}, err
		}
		for _, result := range textResponse.Results {
			if err := admit(memtable.COWAllocationCharge(uint64(len(result.DocumentID))) + memtable.COWAllocationCharge(uint64(len(result.TextMatches))*uint64(unsafe.Sizeof(HybridTextMatch{})))); err != nil {
				return HybridCandidateResponse{}, err
			}
			for _, match := range result.TextMatches {
				if err := admit(memtable.COWAllocationCharge(uint64(len(match.Terms)) * uint64(unsafe.Sizeof(string(""))))); err != nil {
					return HybridCandidateResponse{}, err
				}
			}
		}
	}
	return hybridTextCandidatesFromSearchResponse(requested, query.IndexName, textResponse)
}

func validateHybridTextCandidateQuery(query HybridTextQuery) error {
	if query.CandidateLimit <= 0 {
		return fmt.Errorf("%w: text candidate limit must be positive", ErrHybridSearchUnsupported)
	}
	if query.ScanCandidateLimit < 0 {
		return fmt.Errorf("%w: text scan_candidate_limit must be non-negative", ErrHybridSearchUnsupported)
	}
	if query.MaxPostingsScanned < 0 {
		return fmt.Errorf("%w: text max_postings_scanned must be non-negative", ErrHybridSearchUnsupported)
	}
	if _, err := normalizeTextSearchFuzzyMode(query.Fuzzy); err != nil {
		return fmt.Errorf("%w: unsupported fuzzy mode %q", ErrHybridSearchUnsupported, query.Fuzzy)
	}
	if query.Phrase != nil {
		if err := validateTextSearchPhraseOptions(TextSearchOptions{
			Query:     query.Query,
			Phrase:    query.Phrase,
			Operator:  query.Operator,
			QueryMode: query.QueryMode,
		}); err != nil {
			return fmt.Errorf("%w: %v", ErrHybridSearchUnsupported, err)
		}
		return nil
	}
	mode, err := normalizeTextSearchQueryMode(query.QueryMode)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrHybridSearchUnsupported, err)
	}
	if _, err := normalizeTextSearchOperator(query.Operator); err != nil {
		return fmt.Errorf("%w: %v", ErrHybridSearchUnsupported, err)
	}
	if mode == TextSearchQueryModeBoolean {
		if err := validateTextSearchBooleanQuerySyntax(query.Query, query.Operator); err != nil {
			return fmt.Errorf("%w: %v", ErrHybridSearchUnsupported, err)
		}
	}
	return nil
}

// validateHybridTextCandidateQueryAtReadView runs the analyzer-dependent parse
// that planning cannot perform. It is used only when an empty scalar allow-set
// skips normal candidate generation. A non-nil view is borrowed, not closed.
func (c *Collection) validateHybridTextCandidateQueryAtReadView(query HybridTextQuery, view *CollectionReadView) error {
	if c == nil || (c.db == nil && (view == nil || view.nativeRead == nil)) {
		return hybridTextCandidateError(ErrTextIndexUnavailable, query.IndexName)
	}
	if view != nil {
		if view.collection != c || validateHybridReadView(view) != nil {
			return hybridTextCandidateError(ErrTextIndexUnavailable, query.IndexName)
		}
		if view.nativeRead != nil {
			// Empty allow-sets still perform the same analyzer validation; its
			// query/definition scratch remains admitted through this operation.
			unit := uint64(unsafe.Sizeof(TextToken{})) + uint64(unsafe.Sizeof(textV2SearchCandidate{})) + uint64(unsafe.Sizeof(TextSearchResult{}))
			size := uint64(len(query.Query)) + 1
			if query.Phrase != nil {
				size += uint64(len(query.Phrase.Query))
			}
			if size > ^uint64(0)/unit/2 {
				return memtable.ErrCOWCapacity
			}
			if err := view.catalog.nativeText.admit(memtable.COWAllocationCharge(size * unit * 2)); err != nil {
				return err
			}
			if def, ok := findTextIndex(view.nativeRead.meta.TextIndexes, query.IndexName); ok {
				charge, err := nativeTextDefinitionCharge(def, 2)
				if err != nil {
					return err
				}
				if err = view.catalog.nativeText.admit(charge); err != nil {
					return err
				}
			}
		}
		return validateHybridTextCandidateQueryAgainstCatalog(query, view.catalog)
	}
	snapshot := c.db.AcquireSnapshot()
	if snapshot == nil {
		return hybridTextCandidateError(ErrTextIndexUnavailable, query.IndexName)
	}
	defer func() { _ = snapshot.Close() }()
	catalog, err := c.catalogForSnapshot(snapshot)
	if err != nil || catalog == nil {
		return hybridTextCandidateError(ErrTextIndexUnavailable, query.IndexName)
	}
	return validateHybridTextCandidateQueryAgainstCatalog(query, catalog)
}

func validateHybridTextCandidateQueryAgainstCatalog(query HybridTextQuery, catalog *collectionCatalog) error {
	index, ok := findTextIndex(catalog.meta.TextIndexes, query.IndexName)
	if !ok {
		return hybridTextCandidateError(ErrIndexNotFound, query.IndexName)
	}
	if fuzzyMode, err := normalizeTextSearchFuzzyMode(query.Fuzzy); err != nil {
		return hybridTextCandidateError(fmt.Errorf("%w: unsupported fuzzy mode %q", ErrTextIndexUnavailable, query.Fuzzy), query.IndexName)
	} else if fuzzyMode != TextSearchFuzzyOff && index.Version != TextIndexVersionV2 {
		return hybridTextCandidateError(fmt.Errorf("%w: fuzzy search requires text-v2 index", ErrTextIndexUnavailable), query.IndexName)
	}
	if query.Phrase != nil {
		if index.Version != TextIndexVersionV2 || !index.StorePositions {
			return hybridTextCandidateError(fmt.Errorf("%w: phrase search requires text-v2 with store_positions", ErrTextIndexUnavailable), query.IndexName)
		}
		if _, err := parseTextSearchPhraseQuery(index, *query.Phrase); err != nil {
			return hybridTextCandidateError(err, query.IndexName)
		}
		return nil
	}
	_, _, err := parseTextSearchQueryWithModeAndOptions(index.Analyzer, index.AnalyzerOptions, query.Query, query.Operator, query.QueryMode)
	if err != nil {
		return hybridTextCandidateError(err, query.IndexName)
	}
	return nil
}

func hybridTextCandidateScanCandidateLimit(requested int) int {
	if requested <= 0 {
		return 0
	}
	limit := textSearchDefaultMinCandidateLimit
	if requested > maxCollectionInt/64 {
		limit = maxCollectionInt
	} else if scaled := requested * 64; scaled > limit {
		limit = scaled
	}
	if limit < hybridTextCandidateDefaultScanCandidateLimit {
		limit = hybridTextCandidateDefaultScanCandidateLimit
	}
	return limit
}

func hybridTextCandidatesFromSearchResponse(requested int, textIndexName string, textResponse TextSearchResponse) (HybridCandidateResponse, error) {
	stats := hybridTextCandidateStatsFromSearch(requested, textResponse.Stats, 0)
	if !hybridTextCandidateNoDocumentGuardrailsOK(textResponse) {
		stats.FailClosed = 1
		stats.FailClosedReason = HybridFailClosedReasonFullDocumentScanForbidden
		return HybridCandidateResponse{Stats: stats}, fmt.Errorf("%w: text candidate generation fetched documents or used a full-document fallback", ErrHybridSearchUnsupported)
	}

	indexName := textResponse.IndexName
	if indexName == "" {
		indexName = textIndexName
	}
	candidates := make([]HybridSearchCandidate, len(textResponse.Results))
	for i, result := range textResponse.Results {
		id := result.DocumentID
		id = id[:len(id):len(id)]
		rank := result.Rank
		if rank <= 0 {
			rank = i + 1
		}
		scoreKind := result.ScoreKind
		if scoreKind == "" {
			scoreKind = HybridScoreKindBM25F
		}
		candidates[i] = HybridSearchCandidate{
			ID:          id,
			Source:      HybridCandidateSourceText,
			IndexName:   indexName,
			SourceRank:  rank,
			Score:       result.Score,
			ScoreKind:   scoreKind,
			TextMatches: hybridTextMatchesFromSearchResult(result),
		}
	}
	stats = hybridTextCandidateStatsFromSearch(requested, textResponse.Stats, len(candidates))
	return HybridCandidateResponse{Stats: stats, Candidates: candidates}, nil
}

func hybridTextCandidateStatsFromSearch(requested int, textStats TextSearchStats, returned int) HybridSearchStats {
	var requested64 uint64
	if requested > 0 {
		requested64 = uint64(requested)
	}
	returned64 := uint64(returned)
	textCandidatesScored := hybridMaxUint64(textStats.TextCandidatesScored, textStats.CandidatesScored)
	stats := HybridSearchStats{
		TextCandidatesRequested:        requested64,
		TextCandidateBudgetEffective:   requested64,
		TextCandidatesReturned:         returned64,
		TextPostingsScanned:            hybridMaxUint64(textStats.TextPostingsScanned, textStats.PostingsScanned),
		TextPostingBlocksVisited:       textStats.TextPostingBlocksVisited,
		TextPostingBlocksSkipped:       textStats.TextPostingBlocksSkipped,
		TextBlockMaxFallbacks:          textStats.TextBlockMaxFallbacks,
		TextBlockMaxThresholds:         textStats.TextBlockMaxThresholds,
		TextWANDPivots:                 textStats.TextWANDPivots,
		TextScalarPrefilterIDs:         textStats.TextScalarPrefilterIDs,
		TextScalarPostingBlocksSkipped: textStats.TextScalarPostingBlocksSkipped,
		TextScalarPostingsRejected:     textStats.TextScalarPostingsRejected,
		TextCandidatesScored:           textCandidatesScored,
		TextStateLookups:               textStats.TextStateLookups,
		TextNormLookups:                textStats.TextNormLookups,
		TextMatchDetailsBuilt:          textStats.TextMatchDetailsBuilt,
		TextPositionLookups:            textStats.TextPositionLookups,
		TextPhraseCandidatesChecked:    textStats.TextPhraseCandidatesChecked,
		TextPhraseCandidatesMatched:    textStats.TextPhraseCandidatesMatched,
		DocumentsFetched:               textStats.DocumentsFetched,
		DocumentsMissing:               textStats.DocumentsMissing,
		FullDocumentScanFallbacks:      textStats.FullDocumentScanFallbacks,
	}
	if textCandidatesScored > returned64 {
		stats.Truncated = textCandidatesScored - returned64
	}
	if textStats.Truncated && stats.Truncated == 0 {
		stats.Truncated = 1
	}
	if textStats.FailClosed != 0 {
		stats.FailClosed = textStats.FailClosed
		stats.FailClosedReason = HybridFailClosedReasonTextIndexUnavailable
	}
	return stats
}

func hybridTextCandidateNoDocumentGuardrailsOK(response TextSearchResponse) bool {
	stats := response.Stats
	if stats.DocumentsFetched != 0 || stats.DocumentsMissing != 0 || stats.DocumentFetchNanos != 0 || stats.FullDocumentScanFallbacks != 0 {
		return false
	}
	for _, result := range response.Results {
		if len(result.Document) != 0 {
			return false
		}
	}
	return true
}

func hybridTextMatchesFromSearchResult(result TextSearchResult) []HybridTextMatch {
	if len(result.TextMatches) == 0 {
		return nil
	}
	matches := make([]HybridTextMatch, len(result.TextMatches))
	for i, match := range result.TextMatches {
		terms := match.Terms
		if len(terms) > 0 {
			terms = terms[:len(terms):len(terms)]
		}
		matches[i] = HybridTextMatch{Field: match.Field, Terms: terms}
	}
	return matches
}

func hybridTextCandidateFailClosedReason(err error) HybridFailClosedReason {
	if errors.Is(err, ErrTextIndexUnavailable) || errors.Is(err, ErrIndexNotFound) {
		return HybridFailClosedReasonTextIndexUnavailable
	}
	return HybridFailClosedReasonUnsupported
}

func hybridTextCandidateError(err error, indexName string) error {
	if errors.Is(err, ErrTextIndexUnavailable) || errors.Is(err, ErrIndexNotFound) {
		return fmt.Errorf("%w: text index %q candidate generation unavailable: %w", ErrHybridSearchIndexUnavailable, indexName, err)
	}
	return fmt.Errorf("%w: text index %q candidate generation unsupported: %w", ErrHybridSearchUnsupported, indexName, err)
}
