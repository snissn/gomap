package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/tree"
)

type filterIndexBranchPlan struct {
	idx  IndexDefinition
	opts IndexRangeOptions
}

type pinnedIndexRangeScanner func(indexName string, opts IndexRangeOptions, fn func(BorrowedDocumentRecord) (bool, error)) (bool, error)

func isFiniteConcreteFieldValue(v FieldValue) bool {
	switch v.Kind {
	case FieldValueInt64, FieldValueString, FieldValueBool:
		return true
	case FieldValueFloat64:
		return !math.IsNaN(v.Float64)
	default:
		return false
	}
}

func fieldValuesSameCompareBracket(a, b FieldValue) bool {
	ra, okA := fieldValueBSONRankOf(a)
	rb, okB := fieldValueBSONRankOf(b)
	return okA && okB && ra == rb
}

func fieldValueSatisfiesPositiveScalarPred(val FieldValue, pred FieldPredicate) bool {
	if !isFiniteConcreteFieldValue(val) {
		return false
	}
	switch pred.Op {
	case FilterOpEq:
		return isFiniteConcreteFieldValue(pred.Value) && fieldValuesSameCompareBracket(val, pred.Value) && compareFieldValues(val, pred.Value) == 0
	case FilterOpIn:
		for _, cand := range pred.Values {
			if isFiniteConcreteFieldValue(cand) && fieldValuesSameCompareBracket(val, cand) && compareFieldValues(val, cand) == 0 {
				return true
			}
		}
		return false
	case FilterOpLt, FilterOpLte, FilterOpGt, FilterOpGte:
		if !isFiniteConcreteFieldValue(pred.Value) || !fieldValuesSameCompareBracket(val, pred.Value) {
			return false
		}
		cmp := compareFieldValues(val, pred.Value)
		switch pred.Op {
		case FilterOpLt:
			return cmp < 0
		case FilterOpLte:
			return cmp <= 0
		case FilterOpGt:
			return cmp > 0
		case FilterOpGte:
			return cmp >= 0
		}
	}
	return false
}

func filterBranchPredsContradictNegations(preds []FieldPredicate, notFilter *DocumentFilter, norFilters []DocumentFilter) bool {
	for _, p := range preds {
		if p.Op != FilterOpEq || !isFiniteConcreteFieldValue(p.Value) {
			continue
		}
		// Check sibling $ne / $nin on same field.
		for _, sib := range preds {
			if sib.Field != p.Field {
				continue
			}
			switch sib.Op {
			case FilterOpNe:
				if isFiniteConcreteFieldValue(sib.Value) && fieldValuesSameCompareBracket(p.Value, sib.Value) && compareFieldValues(p.Value, sib.Value) == 0 {
					return true
				}
			case FilterOpNin:
				for _, cand := range sib.Values {
					if isFiniteConcreteFieldValue(cand) && fieldValuesSameCompareBracket(p.Value, cand) && compareFieldValues(p.Value, cand) == 0 {
						return true
					}
				}
			}
		}
		// Check single-predicate top-level Not (e.g. !{age < 20}).
		if notFilter != nil && len(notFilter.Or) == 0 && len(notFilter.Nor) == 0 && notFilter.Not == nil && len(notFilter.Predicates) == 1 {
			np := notFilter.Predicates[0]
			if np.Field == p.Field && fieldValueSatisfiesPositiveScalarPred(p.Value, np) {
				return true
			}
		}
		// Check single-predicate top-level Nor branches.
		for i := range norFilters {
			nf := &norFilters[i]
			if len(nf.Or) == 0 && len(nf.Nor) == 0 && nf.Not == nil && len(nf.Predicates) == 1 {
				np := nf.Predicates[0]
				if np.Field == p.Field && fieldValueSatisfiesPositiveScalarPred(p.Value, np) {
					return true
				}
			}
		}
	}
	return false
}

func planFilterIndexUnion(meta CollectionMeta, filter DocumentFilter, maxScan int) (branches []filterIndexBranchPlan, allEmpty bool, ok bool) {
	if len(filter.Or) == 0 {
		return nil, false, false
	}
	if layout, err := ResolveTypedStorageLayout(meta); err == nil && layout.Enabled && layout.RetainedPayload != ColumnRetainedPayloadFull {
		return nil, false, false
	}
	branches = make([]filterIndexBranchPlan, 0, len(filter.Or))
	for _, branch := range filter.Or {
		if len(branch.Or) > 0 {
			return nil, false, false
		}
		var preds []FieldPredicate
		switch {
		case len(filter.Predicates) == 0:
			preds = branch.Predicates
		case len(branch.Predicates) == 0:
			preds = filter.Predicates
		default:
			preds = make([]FieldPredicate, 0, len(branch.Predicates)+len(filter.Predicates))
			preds = append(preds, branch.Predicates...)
			preds = append(preds, filter.Predicates...)
		}
		if filterBranchPredsContradictNegations(preds, filter.Not, filter.Nor) {
			continue
		}
		idx, opts, empty, planOK := planFilterIndexScan(meta, DocumentFilter{Predicates: preds}, maxScan)
		if !planOK {
			return nil, false, false
		}
		if empty {
			continue
		}
		branches = append(branches, filterIndexBranchPlan{
			idx:  idx,
			opts: opts,
		})
	}
	if len(branches) == 0 {
		return nil, true, true
	}
	return branches, false, true
}

func (c *Collection) withPinnedIndexRangeScanner(fn func(scan pinnedIndexRangeScanner) error) error {
	if c == nil {
		return errCollectionNil
	}
	if c.nativeJSON != nil {
		return c.nativeJSON.withOneShotRead(c.name, func(read *NativeJSONRead) error {
			return fn(func(indexName string, opts IndexRangeOptions, visit func(BorrowedDocumentRecord) (bool, error)) (bool, error) {
				if err := ValidateIndexName(indexName); err != nil {
					return false, err
				}
				if opts.Limit < 0 {
					return false, errors.New("collections: index range limit cannot be negative")
				}
				if opts.Limit == 0 {
					return false, errors.New("collections: document index range reads require a positive limit")
				}
				if opts.Desc {
					return false, errors.New("collections: descending index range scans are not supported")
				}
				truncated, _, err := read.scanIndexRangeWithBorrow(indexName, opts, true, true, func(id, document []byte) (bool, error) {
					return visit(BorrowedDocumentRecord{ID: id, Document: document})
				})
				return truncated, err
			})
		})
	}
	if c.db == nil {
		return errCollectionDBNil
	}
	if err := c.flushBufferedNoIndex(); err != nil {
		return err
	}
	domain := c.writeDomain
	domainLocked := false
	if domain != nil {
		domain.mu.RLock()
		domainLocked = true
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		if domainLocked {
			domain.mu.RUnlock()
		}
		return backenddb.ErrClosed
	}
	defer func() {
		if domainLocked {
			domain.mu.RUnlock()
		}
		_ = snap.Close()
	}()
	catalog, err := c.catalogForSnapshotWithWriteDomainLocked(snap)
	if err != nil {
		return err
	}
	if catalog == nil {
		return errCollectionNotFound
	}
	primaryRootName := catalog.primaryRootName
	if primaryRootName == "" {
		primaryRootName = collectionPrimaryRootName(catalog.meta.Name)
	}
	var primaryReader backenddb.SnapshotRootReader
	primaryReaderOK := false
	primaryRootMissing := false
	if len(catalog.overlayRootIDs(primaryRootName)) == 0 {
		primaryRootID := catalog.rootID(primaryRootName)
		if primaryRootID == 0 {
			primaryRootMissing = true
		} else {
			primaryReader, err = snap.ReaderAtRoot(primaryRootID)
			if err != nil {
				return err
			}
			primaryReaderOK = true
		}
	}
	var scratch []byte
	return fn(func(indexName string, opts IndexRangeOptions, visit func(BorrowedDocumentRecord) (bool, error)) (bool, error) {
		if err := ValidateIndexName(indexName); err != nil {
			return false, err
		}
		if opts.Limit < 0 {
			return false, errors.New("collections: index range limit cannot be negative")
		}
		if opts.Limit == 0 {
			return false, errors.New("collections: document index range reads require a positive limit")
		}
		if opts.Desc {
			return false, errors.New("collections: descending index range scans are not supported")
		}
		secIdx, ok := catalog.secondaryIndex(indexName)
		if !ok {
			return false, nil
		}
		idx := secIdx.def
		if orderedBSONIndexRequiresCompoundRangeAPI(idx) {
			return false, errors.New("collections: compound or descending BSON v2 indexes require FindByCompoundIndexRange")
		}
		var startBuf [128]byte
		var endBuf [128]byte
		start, end, exactPrefix, exactPrefixScan, empty, err := indexRangeScanBoundsInto(idx.ValueType, opts, startBuf[:0], endBuf[:0])
		if err != nil {
			return false, err
		}
		if empty {
			return false, nil
		}
		var bufferedTable memtable.Table
		var bufferedIt iterator.UnsafeIterator
		var persistedIt iterator.UnsafeIterator
		defer func() {
			if persistedIt != nil {
				_ = persistedIt.Close()
			}
			if bufferedIt != nil {
				_ = bufferedIt.Close()
			}
			if bufferedTable != nil {
				resetCollectionRunTable(bufferedTable)
			}
		}()
		if exactPrefixScan {
			bufferedTable, err = bufferedIndexPrefixTableLocked(domain, catalog.meta.Name, indexName, false, exactPrefix, 0)
		} else {
			bufferedTable, err = bufferedIndexRangeTableLocked(domain, catalog.meta.Name, indexName, start, end, 0, nil)
		}
		if err != nil {
			return false, err
		}
		if bufferedTable != nil {
			bufferedIt = bufferedTable.NewIterator(start, end)
		}
		persistedIt, err = collectionIteratorAtCatalogRoot(snap, catalog, secIdx.rootName, start, end, true)
		if err != nil {
			return false, err
		}
		dedupeDocumentIDs := shouldDedupeIndexDocumentIDs(idx, catalog.meta.Options)
		documentCount := 0
		documentTruncated := false
		truncated, err := scanMergedCollectionIndexIDsBorrowed(bufferedIt, persistedIt, idx.ValueType, 0, dedupeDocumentIDs, func(id []byte) (bool, error) {
			var value []byte
			var buffered, found bool
			if domainLocked {
				var bufferedErr error
				value, buffered, found, bufferedErr = c.getBufferedDocumentIntoLocked(domain, id, scratch[:0])
				if bufferedErr != nil {
					return false, bufferedErr
				}
			}
			if !buffered {
				if primaryReaderOK {
					var getErr error
					value, getErr = primaryReader.GetAppend(id, scratch[:0])
					if errors.Is(getErr, tree.ErrKeyNotFound) {
						found = false
					} else if getErr != nil {
						return false, getErr
					} else {
						found = true
					}
				} else if primaryRootMissing {
					found = false
				} else {
					var getErr error
					value, found, getErr = collectionGetAppendAtCatalogRoot(snap, catalog, primaryRootName, id, scratch[:0])
					if getErr != nil {
						return false, getErr
					}
				}
			}
			if !found {
				return true, nil
			}
			if opts.Limit > 0 && documentCount >= opts.Limit {
				documentTruncated = true
				return false, nil
			}
			scratch = value
			cont, err := visit(BorrowedDocumentRecord{
				ID:       id,
				Document: value,
			})
			if err != nil {
				return false, err
			}
			if !cont {
				return false, nil
			}
			documentCount++
			return true, nil
		})
		if err != nil {
			return false, err
		}
		if documentTruncated {
			return true, nil
		}
		return truncated, nil
	})
}

func (c *Collection) scanDocumentsByIndexPlan(
	ctx context.Context,
	meta CollectionMeta,
	format DocumentFormat,
	compiledFilter *compiledDocumentFilter,
	idx IndexDefinition,
	rangeOpts IndexRangeOptions,
	empty bool,
	maxResults int,
	scanCap int,
) ([]DocumentRecord, bool, error) {
	if empty {
		return nil, false, nil
	}
	var mat *StoredDocumentJSONMaterializer
	if format == DocumentFormatTemplateV1 {
		var err error
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, false, err
		}
		defer func() { _ = mat.Close() }()
	}
	var jsonScratch []byte
	initialCap := 16
	if maxResults > 0 && maxResults < initialCap {
		initialCap = maxResults
	}
	out := make([]DocumentRecord, 0, initialCap)
	var seenIDs map[string]struct{}
	if shouldDedupeIndexDocumentIDs(idx, meta.Options) {
		seenIDs = make(map[string]struct{}, initialCap)
	}
	rangeOpts.Limit = scanCap
	reachedLimit := false
	scanTruncated, _, err := c.scanDocumentsByIndexRange(idx.Name, rangeOpts, func(rec BorrowedDocumentRecord) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if seenIDs != nil {
			if _, dup := seenIDs[string(rec.ID)]; dup {
				return true, nil
			}
			seenIDs[string(rec.ID)] = struct{}{}
		}
		ok, err := matchCompiledStoredDocumentFilter(format, rec.Document, compiledFilter, mat, &jsonScratch)
		if err != nil {
			return false, err
		}
		if !ok {
			return true, nil
		}
		out = append(out, DocumentRecord{
			ID:       bytes.Clone(rec.ID),
			Document: bytes.Clone(rec.Document),
		})
		if maxResults > 0 && len(out) >= maxResults {
			reachedLimit = true
			return false, nil
		}
		return true, nil
	})
	if err != nil {
		return nil, false, err
	}
	if reachedLimit {
		scanTruncated = false
	}
	return out, scanTruncated, nil
}

func (c *Collection) scanDocumentsByIndexUnion(
	ctx context.Context,
	meta CollectionMeta,
	format DocumentFormat,
	compiledFilter *compiledDocumentFilter,
	branches []filterIndexBranchPlan,
	allEmpty bool,
	maxResults int,
	scanCap int,
) ([]DocumentRecord, bool, error) {
	if allEmpty || len(branches) == 0 {
		return nil, false, nil
	}
	if len(branches) == 1 {
		return c.scanDocumentsByIndexPlan(ctx, meta, format, compiledFilter, branches[0].idx, branches[0].opts, false, maxResults, scanCap)
	}
	var mat *StoredDocumentJSONMaterializer
	if format == DocumentFormatTemplateV1 {
		var err error
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, false, err
		}
		defer func() { _ = mat.Close() }()
	}
	var jsonScratch []byte
	initialCap := 16
	if maxResults > 0 && maxResults < initialCap {
		initialCap = maxResults
	}
	out := make([]DocumentRecord, 0, initialCap)
	seenIDs := make(map[string]struct{}, initialCap)
	inspected := 0
	reachedLimit := false
	scanTruncated := false

	err := c.withPinnedIndexRangeScanner(func(scan pinnedIndexRangeScanner) error {
		for _, branch := range branches {
			if err := ctx.Err(); err != nil {
				return err
			}
			remaining := scanCap - inspected
			if remaining <= 0 {
				probeOpts := branch.opts
				probeOpts.Limit = 1
				hasMore := false
				_, err := scan(branch.idx.Name, probeOpts, func(_ BorrowedDocumentRecord) (bool, error) {
					if err := ctx.Err(); err != nil {
						return false, err
					}
					hasMore = true
					return false, nil
				})
				if err != nil {
					return err
				}
				if hasMore {
					scanTruncated = true
					break
				}
				continue
			}
			branchOpts := branch.opts
			branchOpts.Limit = remaining
			branchTruncated, err := scan(branch.idx.Name, branchOpts, func(rec BorrowedDocumentRecord) (bool, error) {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				inspected++
				if _, dup := seenIDs[string(rec.ID)]; dup {
					return true, nil
				}
				seenIDs[string(rec.ID)] = struct{}{}
				ok, err := matchCompiledStoredDocumentFilter(format, rec.Document, compiledFilter, mat, &jsonScratch)
				if err != nil {
					return false, err
				}
				if !ok {
					return true, nil
				}
				out = append(out, DocumentRecord{
					ID:       bytes.Clone(rec.ID),
					Document: bytes.Clone(rec.Document),
				})
				if maxResults > 0 && len(out) >= maxResults {
					reachedLimit = true
					return false, nil
				}
				return true, nil
			})
			if err != nil {
				return err
			}
			if reachedLimit {
				scanTruncated = false
				return nil
			}
			if branchTruncated {
				scanTruncated = true
				break
			}
		}
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	return out, scanTruncated, nil
}

func (c *Collection) countDocumentsByIndexUnion(
	ctx context.Context,
	meta CollectionMeta,
	format DocumentFormat,
	compiledFilter *compiledDocumentFilter,
	mat *StoredDocumentJSONMaterializer,
	jsonScratch *[]byte,
	branches []filterIndexBranchPlan,
	allEmpty bool,
	limit int64,
	maxScan int,
	rlsEnforce bool,
	rlsPrincipal Principal,
	rlsPolicy RLSPolicy,
) (CountResult, error) {
	if allEmpty || len(branches) == 0 {
		return CountResult{}, nil
	}
	scanCap := maxScan
	if scanCap <= 0 {
		scanCap = math.MaxInt
	}
	var seenIDs map[string]struct{}
	if len(branches) > 1 || shouldDedupeIndexDocumentIDs(branches[0].idx, meta.Options) {
		seenIDs = make(map[string]struct{}, 16)
	}
	var res CountResult
	inspected := 0
	reachedLimit := false

	err := c.withPinnedIndexRangeScanner(func(scan pinnedIndexRangeScanner) error {
		for _, branch := range branches {
			if err := ctx.Err(); err != nil {
				return err
			}
			remaining := scanCap - inspected
			if remaining <= 0 {
				probeOpts := branch.opts
				probeOpts.Limit = 1
				hasMore := false
				_, err := scan(branch.idx.Name, probeOpts, func(_ BorrowedDocumentRecord) (bool, error) {
					if err := ctx.Err(); err != nil {
						return false, err
					}
					hasMore = true
					return false, nil
				})
				if err != nil {
					return err
				}
				if hasMore && maxScan > 0 {
					return fmt.Errorf("collections: count exceeded max scan limit %d", maxScan)
				}
				continue
			}
			branchOpts := branch.opts
			branchOpts.Limit = remaining
			branchTruncated, err := scan(branch.idx.Name, branchOpts, func(rec BorrowedDocumentRecord) (bool, error) {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				inspected++
				res.IndexEntriesScanned++
				res.PrimaryDocsRead++
				if seenIDs != nil {
					if _, dup := seenIDs[string(rec.ID)]; dup {
						return true, nil
					}
					seenIDs[string(rec.ID)] = struct{}{}
				}
				if rlsEnforce {
					allowed, err := c.checkRLSReadWithMaterializer(ctx, rlsPrincipal, rlsPolicy, format, rec.Document, mat, jsonScratch)
					if err != nil {
						return false, err
					}
					if !allowed {
						return true, nil
					}
				}
				ok, err := matchCompiledStoredDocumentFilter(format, rec.Document, compiledFilter, mat, jsonScratch)
				if err != nil {
					return false, err
				}
				if ok {
					res.Count++
					if limit > 0 && res.Count >= limit {
						reachedLimit = true
						return false, nil
					}
				}
				return true, nil
			})
			if err != nil {
				return err
			}
			if reachedLimit {
				return nil
			}
			if branchTruncated && maxScan > 0 {
				return fmt.Errorf("collections: count exceeded max scan limit %d", maxScan)
			}
		}
		return nil
	})
	if err != nil {
		return CountResult{}, err
	}
	return res, nil
}
