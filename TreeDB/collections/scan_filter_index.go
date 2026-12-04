package collections

import (
	"bytes"
	"context"
	"fmt"
	"math"
)

type filterIndexBranchPlan struct {
	idx  IndexDefinition
	opts IndexRangeOptions
}

func planFilterIndexUnion(meta CollectionMeta, filter DocumentFilter, maxScan int) (branches []filterIndexBranchPlan, allEmpty bool, ok bool) {
	if len(filter.Or) == 0 {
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
	scanTruncated, err := c.ScanBorrowedDocumentsByIndexRange(idx.Name, rangeOpts, func(rec BorrowedDocumentRecord) (bool, error) {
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

	for _, branch := range branches {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		remaining := scanCap - inspected
		if remaining <= 0 {
			probeOpts := branch.opts
			probeOpts.Limit = 1
			hasMore := false
			_, err := c.ScanBorrowedDocumentsByIndexRange(branch.idx.Name, probeOpts, func(_ BorrowedDocumentRecord) (bool, error) {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				hasMore = true
				return false, nil
			})
			if err != nil {
				return nil, false, err
			}
			if hasMore {
				scanTruncated = true
				break
			}
			continue
		}
		branchOpts := branch.opts
		branchOpts.Limit = remaining
		branchTruncated, err := c.ScanBorrowedDocumentsByIndexRange(branch.idx.Name, branchOpts, func(rec BorrowedDocumentRecord) (bool, error) {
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
			return nil, false, err
		}
		if reachedLimit {
			return out, false, nil
		}
		if branchTruncated {
			scanTruncated = true
			break
		}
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

	for _, branch := range branches {
		if err := ctx.Err(); err != nil {
			return CountResult{}, err
		}
		remaining := scanCap - inspected
		if remaining <= 0 {
			probeOpts := branch.opts
			probeOpts.Limit = 1
			hasMore := false
			_, err := c.ScanBorrowedDocumentsByIndexRange(branch.idx.Name, probeOpts, func(_ BorrowedDocumentRecord) (bool, error) {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				hasMore = true
				return false, nil
			})
			if err != nil {
				return CountResult{}, err
			}
			if hasMore && maxScan > 0 {
				return CountResult{}, fmt.Errorf("collections: count exceeded max scan limit %d", maxScan)
			}
			continue
		}
		branchOpts := branch.opts
		branchOpts.Limit = remaining
		branchTruncated, err := c.ScanBorrowedDocumentsByIndexRange(branch.idx.Name, branchOpts, func(rec BorrowedDocumentRecord) (bool, error) {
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
			return CountResult{}, err
		}
		if reachedLimit {
			return res, nil
		}
		if branchTruncated && maxScan > 0 {
			return CountResult{}, fmt.Errorf("collections: count exceeded max scan limit %d", maxScan)
		}
	}
	return res, nil
}
