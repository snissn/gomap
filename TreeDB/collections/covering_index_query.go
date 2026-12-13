package collections

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"unsafe"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/tree"
)

// CoveringIndexQueryKind selects the index-only aggregation executed by
// Collection.RunCoveringIndexQuery.
type CoveringIndexQueryKind string

const (
	CoveringIndexQueryCount    CoveringIndexQueryKind = "count"
	CoveringIndexQueryMin      CoveringIndexQueryKind = "min"
	CoveringIndexQueryMax      CoveringIndexQueryKind = "max"
	CoveringIndexQueryDistinct CoveringIndexQueryKind = "distinct"
	CoveringIndexQueryGroupBy  CoveringIndexQueryKind = "group_by"
)

// CoveringIndexGroup holds one ordered prefix group produced by
// CoveringIndexQueryGroupBy.
type CoveringIndexGroup struct {
	Keys   []CoveringIndexValue
	Count  int64
	HasMin bool
	Min    CoveringIndexValue
	HasMax bool
	Max    CoveringIndexValue
}

// CoveringIndexQueryDiagnostics reports execution counters for
// RunCoveringIndexQuery. PrimaryDocsRead is guaranteed to be 0.
type CoveringIndexQueryDiagnostics struct {
	PrimaryDocsRead     int64
	IndexEntriesScanned int64
}

// ErrCoveringIndexScanLimitExceeded is returned by RunCoveringIndexQuery when
// MaxScanEntries > 0 is reached during index iteration.
var ErrCoveringIndexScanLimitExceeded = errors.New("collections: covering index query scan limit exceeded")

// CoveringIndexQueryRequest configures Collection.RunCoveringIndexQuery.
type CoveringIndexQueryRequest struct {
	IndexName string
	Kind      CoveringIndexQueryKind
	// Prefix fixes leading equality components (0..len(Components)-1) for
	// compound ordered v2 indexes.
	Prefix []any
	// Lower and Upper bound the component at index len(Prefix) (or component 0
	// for single-field indexes).
	Lower IndexRangeBound
	Upper IndexRangeBound
	// TargetComponent selects the 0-based index component to aggregate for
	// Min/Max/Distinct, or the trailing metric component for GroupBy when
	// GroupByComputeMin or GroupByComputeMax is true. When negative, defaults
	// to len(Prefix) (for Min/Max/Distinct) or GroupByComponents (for GroupBy).
	TargetComponent int
	// GroupByComponents specifies how many leading index components form the
	// ordered GROUP BY key (1..len(Components)). Zero defaults to max(1, len(Prefix)).
	GroupByComponents int
	GroupByComputeMin bool
	GroupByComputeMax bool
	// AllowPartialOrSparse explicitly opts into executing covering queries
	// against a Sparse or PartialFilter index.
	AllowPartialOrSparse bool
	// QueryPartialFilter optionally declares the query filter; if the index is
	// non-sparse and its PartialFilter equals QueryPartialFilter, the covering
	// query is admitted without setting AllowPartialOrSparse.
	QueryPartialFilter *IndexPartialFilter
	// Limit caps the number of distinct values or groups returned (0 = unlimited).
	// For CoveringIndexQueryCount, Limit > 0 stops counting once Limit entries are
	// counted.
	Limit int
	// DistinctExcludeMissing skips ProjectedScalarMissing sentinels during
	// CoveringIndexQueryDistinct before counting toward Limit.
	DistinctExcludeMissing bool
	// MaxScanEntries caps the number of index entries scanned during execution
	// (0 = unlimited). When exceeded, RunCoveringIndexQuery stops immediately and
	// returns ErrCoveringIndexScanLimitExceeded.
	MaxScanEntries int64
}

// CoveringIndexQueryResult is returned by Collection.RunCoveringIndexQuery.
type CoveringIndexQueryResult struct {
	Count          int64
	HasScalar      bool
	Scalar         CoveringIndexValue
	DistinctValues []CoveringIndexValue
	Groups         []CoveringIndexGroup
	Diagnostics    CoveringIndexQueryDiagnostics
}

// RunCoveringIndexQuery executes a zero-row-read covering index-only query
// (COUNT, MIN, MAX, DISTINCT, or ordered prefix GROUP BY) by decoding component
// values directly from secondary B+Tree keys across base + overlay roots at a
// single consistent MVCC snapshot. It never reads the primary B+Tree or value log.
func (c *Collection) RunCoveringIndexQuery(ctx context.Context, req CoveringIndexQueryRequest) (CoveringIndexQueryResult, error) {
	if c == nil {
		return CoveringIndexQueryResult{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return CoveringIndexQueryResult{}, err
	}
	if err := ValidateIndexName(req.IndexName); err != nil {
		return CoveringIndexQueryResult{}, err
	}
	if req.Limit < 0 {
		return CoveringIndexQueryResult{}, errors.New("collections: covering index query limit cannot be negative")
	}
	if req.MaxScanEntries < 0 {
		return CoveringIndexQueryResult{}, errors.New("collections: covering index query max scan entries cannot be negative")
	}
	if c.RLSEnabled() {
		p, policy, bypass, rlsErr := c.ResolveRLSPrincipal(ctx)
		if rlsErr != nil {
			return CoveringIndexQueryResult{}, rlsErr
		}
		if !bypass {
			if policy.ReadPredicate != nil {
				return CoveringIndexQueryResult{}, ErrRLSDenied
			}
			// Require the covering index to enforce strict leading equality on
			// the tenant field for the authenticated principal.
			meta := c.currentMeta()
			var idxDef IndexDefinition
			foundIdx := false
			for _, candidate := range meta.Indexes {
				if candidate.Name == req.IndexName {
					idxDef = candidate
					foundIdx = true
					break
				}
			}
			if !foundIdx {
				return CoveringIndexQueryResult{}, ErrIndexNotFound
			}
			if shouldDedupeIndexDocumentIDs(idxDef, meta.Options) {
				return CoveringIndexQueryResult{}, ErrRLSDenied
			}
			tenantField := policy.EffectiveTenantField()
			compFields := make([]string, 0, max(1, len(idxDef.Components)))
			if len(idxDef.Components) > 0 {
				for _, comp := range idxDef.Components {
					compFields = append(compFields, comp.Field)
				}
			} else if idxDef.Field != "" {
				compFields = append(compFields, idxDef.Field)
			}
			tenantBound := false
			for i, field := range compFields {
				if field == tenantField {
					if i < len(req.Prefix) {
						if s, ok := req.Prefix[i].(string); ok && s == p.TenantID {
							tenantBound = true
						}
					} else if i == len(req.Prefix) && !req.Lower.Unbounded && !req.Upper.Unbounded && req.Lower.Inclusive && req.Upper.Inclusive {
						if ls, lok := req.Lower.Value.(string); lok && ls == p.TenantID {
							if us, uok := req.Upper.Value.(string); uok && us == p.TenantID {
								tenantBound = true
							}
						}
					}
					break
				}
			}
			if !tenantBound {
				return CoveringIndexQueryResult{}, ErrRLSDenied
			}
		}
	}

	if c.nativeJSON != nil {
		return c.runNativeCoveringIndexQuery(ctx, req)
	}
	return c.runLegacyCoveringIndexQuery(ctx, req)
}

type coveringIndexVisitFn func(indexName string, start, end []byte, desc bool, visit func(key []byte) (bool, error)) error
type coveringIndexSkipVisitFn func(indexName string, start, end []byte, visit func(key []byte) (nextSeek []byte, cont bool, err error)) error
type coveringIndexCountFn func(indexName string, start, end []byte, limit, maxScan int64) (count int64, ok bool, err error)

type coveringCountScratch struct {
	key  [page.PageSize]byte
	leaf [page.PageSize]byte
}

var coveringCountScratchPool = sync.Pool{
	New: func() any {
		return new(coveringCountScratch)
	},
}

func (c *Collection) runNativeCoveringIndexQuery(ctx context.Context, req CoveringIndexQueryRequest) (res CoveringIndexQueryResult, resultErr error) {
	r, err := c.nativeJSON.Capture(c.name)
	if err != nil {
		return res, err
	}
	defer func() { resultErr = errors.Join(resultErr, r.Close()) }()
	r.mu.Lock()
	if r.capture == nil || r.failure != nil || r.closing || r.visits == ^uint32(0) {
		r.mu.Unlock()
		return res, backenddb.ErrClosed
	}
	r.visits++
	defer func() { r.visits--; r.mu.Unlock() }()
	if r.collection == nil {
		return res, backenddb.ErrNativeSemanticUnsupported
	}
	return runCoveringIndexQueryAtSnapshotWithFastPaths(ctx, req, r.meta, func(indexName string, start, end []byte, desc bool, visit func(key []byte) (bool, error)) error {
		return visitNativeReadSecondaryIndexRangeLocked(ctx, r, indexName, start, end, desc, visit)
	}, func(indexName string, start, end []byte, visit func(key []byte) ([]byte, bool, error)) error {
		return visitNativeReadSecondaryIndexRangeSkipLocked(ctx, r, indexName, start, end, visit)
	}, func(indexName string, start, end []byte, limit, maxScan int64) (int64, bool, error) {
		return countNativeReadSecondaryIndexRangeLocked(ctx, r, indexName, start, end, limit, maxScan)
	})
}

func (c *Collection) runLegacyCoveringIndexQuery(ctx context.Context, req CoveringIndexQueryRequest) (CoveringIndexQueryResult, error) {
	if err := c.flushBufferedNoIndex(); err != nil {
		return CoveringIndexQueryResult{}, err
	}
	domain := c.writeDomain
	if domain != nil {
		domain.mu.RLock()
		defer domain.mu.RUnlock()
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return CoveringIndexQueryResult{}, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()
	catalog, err := c.catalogForSnapshotWithWriteDomainLocked(snap)
	if err != nil {
		return CoveringIndexQueryResult{}, err
	}
	if catalog == nil {
		return CoveringIndexQueryResult{}, errCollectionNotFound
	}
	if parRes, ok, parErr := tryRunParallelLegacyInt64GroupByLocked(ctx, snap, catalog, domain, req); ok || parErr != nil {
		return parRes, parErr
	}
	return runCoveringIndexQueryAtSnapshotWithSkip(ctx, req, catalog.meta, func(indexName string, start, end []byte, desc bool, visit func(key []byte) (bool, error)) error {
		return visitLegacySecondaryIndexRangeWithSnapshotLocked(ctx, snap, catalog, domain, indexName, start, end, desc, visit)
	}, func(indexName string, start, end []byte, visit func(key []byte) ([]byte, bool, error)) error {
		return visitLegacySecondaryIndexRangeSkipWithSnapshotLocked(ctx, snap, catalog, domain, indexName, start, end, visit)
	})
}

func runCoveringIndexQueryAtSnapshot(ctx context.Context, req CoveringIndexQueryRequest, meta CollectionMeta, visitRange coveringIndexVisitFn) (CoveringIndexQueryResult, error) {
	return runCoveringIndexQueryAtSnapshotWithFastPaths(ctx, req, meta, visitRange, nil, nil)
}

func runCoveringIndexQueryAtSnapshotWithSkip(ctx context.Context, req CoveringIndexQueryRequest, meta CollectionMeta, visitRange coveringIndexVisitFn, visitSkip coveringIndexSkipVisitFn) (CoveringIndexQueryResult, error) {
	return runCoveringIndexQueryAtSnapshotWithFastPaths(ctx, req, meta, visitRange, visitSkip, nil)
}

func runCoveringIndexQueryAtSnapshotWithFastPaths(ctx context.Context, req CoveringIndexQueryRequest, meta CollectionMeta, visitRange coveringIndexVisitFn, visitSkip coveringIndexSkipVisitFn, countRange coveringIndexCountFn) (CoveringIndexQueryResult, error) {
	idx, ok := findIndex(meta.Indexes, req.IndexName)
	if !ok {
		return CoveringIndexQueryResult{}, fmt.Errorf("collections: index %q not found", req.IndexName)
	}

	// Fail closed on explicit or implicit (AllowArrayValuesInIndex) multikey
	// indexes for COUNT / GROUP BY where 1 doc can emit N entries.
	if shouldDedupeIndexDocumentIDs(idx, meta.Options) && (req.Kind == CoveringIndexQueryCount || req.Kind == CoveringIndexQueryGroupBy) {
		return CoveringIndexQueryResult{}, fmt.Errorf("collections: covering index query %q cannot run on multikey index %q (one document may emit multiple entries)", req.Kind, idx.Name)
	}

	// Legacy single-field typed indexes (string/int64/double/bool) omit missing
	// and null fields even when Sparse==false, so an unbounded COUNT(*) would
	// undercount unless the caller explicitly opts in or supplies a range bound.
	unboundedRange := len(req.Prefix) == 0 && (req.Lower.Unbounded || req.Lower.Value == nil) && (req.Upper.Unbounded || req.Upper.Value == nil)
	if idx.ValueType != IndexValueBSONOrderedV2 && req.Kind == CoveringIndexQueryCount && unboundedRange && !req.AllowPartialOrSparse {
		return CoveringIndexQueryResult{}, fmt.Errorf("collections: unbounded covering count on legacy typed index %q omits missing/null documents; set AllowPartialOrSparse=true or provide a range bound", idx.Name)
	}

	// Fail closed on Sparse or PartialFilter unless explicitly opted in or matched.
	if idx.Sparse {
		if !req.AllowPartialOrSparse {
			return CoveringIndexQueryResult{}, fmt.Errorf("collections: covering index query on sparse index %q requires AllowPartialOrSparse=true", idx.Name)
		}
	} else if idx.PartialFilter != nil {
		if !req.AllowPartialOrSparse {
			var normQueryPF *IndexPartialFilter
			if req.QueryPartialFilter != nil {
				var err error
				normQueryPF, err = normalizeIndexPartialFilter(req.QueryPartialFilter)
				if err != nil {
					return CoveringIndexQueryResult{}, fmt.Errorf("collections: invalid QueryPartialFilter: %w", err)
				}
			}
			if normQueryPF == nil || !indexPartialFilterValuesEqual(normQueryPF, idx.PartialFilter) {
				return CoveringIndexQueryResult{}, fmt.Errorf("collections: covering index query on partial index %q requires matching QueryPartialFilter or AllowPartialOrSparse=true", idx.Name)
			}
		}
	}

	numComponents := max(1, len(idx.Components))
	if len(req.Prefix) > numComponents {
		return CoveringIndexQueryResult{}, errors.New("collections: covering query prefix exceeds index component count")
	}

	targetComp := req.TargetComponent
	if req.Kind == CoveringIndexQueryGroupBy {
		groupComps := req.GroupByComponents
		if groupComps == 0 {
			groupComps = max(1, len(req.Prefix))
		}
		if groupComps < 1 || groupComps > numComponents {
			return CoveringIndexQueryResult{}, fmt.Errorf("collections: group_by_components %d out of range [1,%d]", groupComps, numComponents)
		}
		req.GroupByComponents = groupComps
		if req.GroupByComputeMin || req.GroupByComputeMax {
			if targetComp <= 0 && groupComps < numComponents {
				targetComp = groupComps
			}
			if targetComp < 0 || targetComp >= numComponents {
				return CoveringIndexQueryResult{}, fmt.Errorf("collections: group_by target component %d out of range [0,%d)", targetComp, numComponents)
			}
		}
	} else {
		if targetComp < 0 {
			targetComp = len(req.Prefix)
		}
		if targetComp >= numComponents {
			targetComp = numComponents - 1
		}
	}

	start, end, empty, err := coveringQueryScanBounds(idx, req.Prefix, req.Lower, req.Upper)
	if err != nil {
		return CoveringIndexQueryResult{}, err
	}
	if empty {
		return CoveringIndexQueryResult{}, nil
	}

	var res CoveringIndexQueryResult
	switch req.Kind {
	case CoveringIndexQueryCount:
		if countRange != nil {
			count, ok, countErr := countRange(idx.Name, start, end, int64(req.Limit), req.MaxScanEntries)
			if ok {
				res.Count = count
				res.Diagnostics.IndexEntriesScanned = count
				return res, countErr
			}
		}
		err = visitRange(idx.Name, start, end, false, func(key []byte) (bool, error) {
			if req.MaxScanEntries > 0 && res.Diagnostics.IndexEntriesScanned >= req.MaxScanEntries {
				return false, ErrCoveringIndexScanLimitExceeded
			}
			res.Diagnostics.IndexEntriesScanned++
			res.Count++
			if req.Limit > 0 && res.Count >= int64(req.Limit) {
				return false, nil
			}
			return true, nil
		})
		return res, err

	case CoveringIndexQueryMin, CoveringIndexQueryMax:
		wantMax := req.Kind == CoveringIndexQueryMax
		err = visitRange(idx.Name, start, end, false, func(key []byte) (bool, error) {
			if req.MaxScanEntries > 0 && res.Diagnostics.IndexEntriesScanned >= req.MaxScanEntries {
				return false, ErrCoveringIndexScanLimitExceeded
			}
			res.Diagnostics.IndexEntriesScanned++
			vals, _, decErr := decodeSecondaryIndexKeyComponents(idx, key)
			if decErr != nil {
				return false, decErr
			}
			if targetComp >= len(vals) {
				return true, nil
			}
			v := vals[targetComp]
			if v.Kind == ProjectedScalarMissing || v.Kind == ProjectedScalarNull {
				return true, nil
			}
			if !res.HasScalar {
				res.HasScalar = true
				res.Scalar = v
				return true, nil
			}
			cmp, ok := compareCoveringIndexValues(v, res.Scalar)
			if !ok {
				return true, nil
			}
			if (!wantMax && cmp < 0) || (wantMax && cmp > 0) {
				res.Scalar = v
			}
			return true, nil
		})
		return res, err

	case CoveringIndexQueryDistinct:
		orderedAdjacent := targetComp == len(req.Prefix) || (numComponents == 1 && targetComp == 0)
		var lastVal CoveringIndexValue
		hasLast := false
		if orderedAdjacent {
			// B-tree skip-scan (DISTINCT_SCAN): after reading the first entry
			// for an encoded component value, seek directly past all duplicate
			// document IDs sharing that prefix instead of scanning linearly.
			var nextSeekBuf []byte
			if visitSkip != nil {
				err = visitSkip(idx.Name, start, end, func(key []byte) ([]byte, bool, error) {
					if req.MaxScanEntries > 0 && res.Diagnostics.IndexEntriesScanned >= req.MaxScanEntries {
						return nil, false, ErrCoveringIndexScanLimitExceeded
					}
					res.Diagnostics.IndexEntriesScanned++
					v, prefixEnd, hasComp, decErr := decodeSecondaryIndexKeyTargetWithPrefixEnd(idx, key, targetComp)
					if decErr != nil {
						return nil, false, decErr
					}
					if !hasComp {
						return nil, true, nil
					}
					if !(req.DistinctExcludeMissing && v.Kind == ProjectedScalarMissing) {
						if !hasLast || !lastVal.equal(v) {
							lastVal = v
							hasLast = true
							res.DistinctValues = append(res.DistinctValues, v)
							if req.Limit > 0 && len(res.DistinctValues) >= req.Limit {
								return nil, false, nil
							}
						}
					}
					nextKey, ok := incrementIndexKeyPrefix(nextSeekBuf, key[:prefixEnd])
					if !ok {
						return nil, false, nil
					}
					nextSeekBuf = nextKey
					return nextSeekBuf, true, nil
				})
				return res, err
			}
			// Legacy snapshot skip-scan: reuse the already-held snapshot & lock
			// and seek one distinct prefix per range call.
			curStart := start
			for {
				if ctx != nil {
					if cerr := ctx.Err(); cerr != nil {
						return res, cerr
					}
				}
				foundAny := false
				shouldStop := false
				var nextKey []byte
				err = visitRange(idx.Name, curStart, end, false, func(key []byte) (bool, error) {
					if req.MaxScanEntries > 0 && res.Diagnostics.IndexEntriesScanned >= req.MaxScanEntries {
						return false, ErrCoveringIndexScanLimitExceeded
					}
					res.Diagnostics.IndexEntriesScanned++
					v, prefixEnd, hasComp, decErr := decodeSecondaryIndexKeyTargetWithPrefixEnd(idx, key, targetComp)
					if decErr != nil {
						return false, decErr
					}
					if !hasComp {
						return true, nil
					}
					foundAny = true
					if !(req.DistinctExcludeMissing && v.Kind == ProjectedScalarMissing) {
						if !hasLast || !lastVal.equal(v) {
							lastVal = v
							hasLast = true
							res.DistinctValues = append(res.DistinctValues, v)
							if req.Limit > 0 && len(res.DistinctValues) >= req.Limit {
								shouldStop = true
								return false, nil
							}
						}
					}
					var ok bool
					nextKey, ok = incrementIndexKeyPrefix(nextSeekBuf, key[:prefixEnd])
					if !ok {
						shouldStop = true
					} else {
						nextSeekBuf = nextKey
					}
					return false, nil
				})
				if err != nil || !foundAny || shouldStop {
					return res, err
				}
				if len(end) > 0 && bytes.Compare(nextKey, end) >= 0 {
					return res, nil
				}
				curStart = nextKey
			}
		}
		var seen []CoveringIndexValue
		err = visitRange(idx.Name, start, end, false, func(key []byte) (bool, error) {
			if req.MaxScanEntries > 0 && res.Diagnostics.IndexEntriesScanned >= req.MaxScanEntries {
				return false, ErrCoveringIndexScanLimitExceeded
			}
			res.Diagnostics.IndexEntriesScanned++
			vals, _, decErr := decodeSecondaryIndexKeyComponents(idx, key)
			if decErr != nil {
				return false, decErr
			}
			if targetComp >= len(vals) {
				return true, nil
			}
			v := vals[targetComp]
			if req.DistinctExcludeMissing && v.Kind == ProjectedScalarMissing {
				return true, nil
			}
			for _, prev := range seen {
				if prev.equal(v) {
					return true, nil
				}
			}
			seen = append(seen, v)
			res.DistinctValues = append(res.DistinctValues, v)
			if req.Limit > 0 && len(res.DistinctValues) >= req.Limit {
				return false, nil
			}
			return true, nil
		})
		return res, err

	case CoveringIndexQueryGroupBy:
		groupComps := req.GroupByComponents
		// Zero-allocation fast path for single-field typed secondary indexes
		// (Int64/Double/Bool/String): avoids per-key []CoveringIndexValue slice
		// allocation and compares values directly on the stack.
		if idx.ValueType == IndexValueInt64 && groupComps == 1 && !req.GroupByComputeMin && !req.GroupByComputeMax {
			var curGroup *CoveringIndexGroup
			var curRaw uint64
			hasCur := false
			err = visitRange(idx.Name, start, end, false, func(key []byte) (bool, error) {
				if req.MaxScanEntries > 0 && res.Diagnostics.IndexEntriesScanned >= req.MaxScanEntries {
					return false, ErrCoveringIndexScanLimitExceeded
				}
				res.Diagnostics.IndexEntriesScanned++
				if len(key) <= 8 {
					return false, errors.New("collections: malformed secondary index key: missing document id")
				}
				raw := binary.BigEndian.Uint64(key[:8])
				if !hasCur || raw != curRaw {
					if req.Limit > 0 && len(res.Groups) >= req.Limit {
						return false, nil
					}
					curRaw = raw
					hasCur = true
					val := CoveringIndexValue{Kind: ProjectedScalarInt64, Int64: int64(raw ^ (uint64(1) << 63))}
					res.Groups = append(res.Groups, CoveringIndexGroup{Keys: []CoveringIndexValue{val}})
					curGroup = &res.Groups[len(res.Groups)-1]
				}
				curGroup.Count++
				return true, nil
			})
			return res, err
		}
		if idx.ValueType != IndexValueBSONOrderedV2 && groupComps == 1 && !req.GroupByComputeMin && !req.GroupByComputeMax {
			var curGroup *CoveringIndexGroup
			var curVal CoveringIndexValue
			err = visitRange(idx.Name, start, end, false, func(key []byte) (bool, error) {
				if req.MaxScanEntries > 0 && res.Diagnostics.IndexEntriesScanned >= req.MaxScanEntries {
					return false, ErrCoveringIndexScanLimitExceeded
				}
				res.Diagnostics.IndexEntriesScanned++
				val, prefixLen, decErr := decodeLegacyIndexKeyComponent(idx.ValueType, key)
				if decErr != nil {
					return false, decErr
				}
				if prefixLen >= len(key) {
					return false, errors.New("collections: malformed secondary index key: missing document id")
				}
				if curGroup == nil || !curVal.equal(val) {
					if req.Limit > 0 && len(res.Groups) >= req.Limit {
						return false, nil
					}
					curVal = val
					res.Groups = append(res.Groups, CoveringIndexGroup{Keys: []CoveringIndexValue{val}})
					curGroup = &res.Groups[len(res.Groups)-1]
				}
				curGroup.Count++
				return true, nil
			})
			return res, err
		}
		var curGroup *CoveringIndexGroup
		err = visitRange(idx.Name, start, end, false, func(key []byte) (bool, error) {
			if req.MaxScanEntries > 0 && res.Diagnostics.IndexEntriesScanned >= req.MaxScanEntries {
				return false, ErrCoveringIndexScanLimitExceeded
			}
			res.Diagnostics.IndexEntriesScanned++
			vals, _, decErr := decodeSecondaryIndexKeyComponents(idx, key)
			if decErr != nil {
				return false, decErr
			}
			if len(vals) < groupComps {
				return true, nil
			}
			groupKey := vals[:groupComps]
			if curGroup == nil || !coveringValuesSliceEqual(curGroup.Keys, groupKey) {
				if req.Limit > 0 && len(res.Groups) >= req.Limit {
					return false, nil
				}
				keysCopy := make([]CoveringIndexValue, groupComps)
				copy(keysCopy, groupKey)
				res.Groups = append(res.Groups, CoveringIndexGroup{Keys: keysCopy})
				curGroup = &res.Groups[len(res.Groups)-1]
			}
			curGroup.Count++
			if (req.GroupByComputeMin || req.GroupByComputeMax) && targetComp < len(vals) {
				mv := vals[targetComp]
				if mv.Kind != ProjectedScalarMissing && mv.Kind != ProjectedScalarNull {
					if req.GroupByComputeMin {
						if !curGroup.HasMin {
							curGroup.HasMin = true
							curGroup.Min = mv
						} else if cmp, ok := compareCoveringIndexValues(mv, curGroup.Min); ok && cmp < 0 {
							curGroup.Min = mv
						}
					}
					if req.GroupByComputeMax {
						if !curGroup.HasMax {
							curGroup.HasMax = true
							curGroup.Max = mv
						} else if cmp, ok := compareCoveringIndexValues(mv, curGroup.Max); ok && cmp > 0 {
							curGroup.Max = mv
						}
					}
				}
			}
			return true, nil
		})
		return res, err

	default:
		return CoveringIndexQueryResult{}, fmt.Errorf("collections: unsupported covering index query kind %q", req.Kind)
	}
}

func coveringValuesSliceEqual(a, b []CoveringIndexValue) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !a[i].equal(b[i]) {
			return false
		}
	}
	return true
}

func coveringQueryScanBounds(idx IndexDefinition, prefix []any, lower, upper IndexRangeBound) ([]byte, []byte, bool, error) {
	if idx.ValueType == IndexValueBSONOrderedV2 {
		return compoundIndexRangeScanBounds(idx, CompoundIndexRangeOptions{
			PrefixValues: prefix,
			Lower:        lower,
			Upper:        upper,
		})
	}
	if len(prefix) > 0 {
		return nil, nil, false, errors.New("collections: prefix bounds require an ordered v2 index")
	}
	lowerUnbounded := lower.Unbounded || lower.Value == nil
	upperUnbounded := upper.Unbounded || upper.Value == nil
	if lowerUnbounded && upperUnbounded {
		return nil, nil, false, nil
	}
	return indexRangeScanBounds(idx.ValueType, IndexRangeOptions{
		Lower: IndexRangeBound{Value: lower.Value, Inclusive: lower.Inclusive, Unbounded: lowerUnbounded},
		Upper: IndexRangeBound{Value: upper.Value, Inclusive: upper.Inclusive, Unbounded: upperUnbounded},
		Limit: 1,
	})
}

// visitSecondaryIndexRange streams every live secondary index key in [start, end)
// across base + overlay + buffered delta roots at a single consistent MVCC
// snapshot, never reading the primary B+Tree or value log.
func (c *Collection) visitSecondaryIndexRange(
	ctx context.Context,
	indexName string,
	start, end []byte,
	desc bool,
	visit func(key []byte) (bool, error),
) error {
	if c.nativeJSON != nil {
		return c.visitNativeSecondaryIndexRange(ctx, indexName, start, end, desc, visit)
	}
	return c.visitLegacySecondaryIndexRange(ctx, indexName, start, end, desc, visit)
}

func (c *Collection) visitNativeSecondaryIndexRange(
	ctx context.Context,
	indexName string,
	start, end []byte,
	desc bool,
	visit func(key []byte) (bool, error),
) (resultErr error) {
	r, err := c.nativeJSON.Capture(c.name)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, r.Close()) }()
	r.mu.Lock()
	if r.capture == nil || r.failure != nil || r.closing || r.visits == ^uint32(0) {
		r.mu.Unlock()
		return backenddb.ErrClosed
	}
	r.visits++
	defer func() { r.visits--; r.mu.Unlock() }()
	if r.collection == nil {
		return backenddb.ErrNativeSemanticUnsupported
	}
	return visitNativeReadSecondaryIndexRangeLocked(ctx, r, indexName, start, end, desc, visit)
}

func decodeSecondaryIndexKeyTargetWithPrefixEnd(idx IndexDefinition, key []byte, targetComp int) (CoveringIndexValue, int, bool, error) {
	if idx.ValueType == IndexValueBSONOrderedV2 {
		offset := 0
		comp := 0
		for offset < len(key) && key[offset] != bsonIndexKeyDocumentIDSuffixMarkerV2 {
			val, consumed, err := decodeBSONIndexKeyValueV2(key[offset:])
			if err != nil {
				return CoveringIndexValue{}, 0, false, err
			}
			offset += consumed
			if comp == targetComp {
				return val, offset, true, nil
			}
			comp++
		}
		if comp == 0 {
			return CoveringIndexValue{}, 0, false, errBSONIndexKeyV2Malformed
		}
		return CoveringIndexValue{}, 0, false, nil
	}
	if targetComp != 0 {
		return CoveringIndexValue{}, 0, false, nil
	}
	val, prefixLen, err := decodeLegacyIndexKeyComponent(idx.ValueType, key)
	if err != nil {
		return CoveringIndexValue{}, 0, false, err
	}
	if prefixLen >= len(key) {
		return CoveringIndexValue{}, 0, false, errors.New("collections: malformed secondary index key: missing document id")
	}
	return val, prefixLen, true, nil
}

func incrementIndexKeyPrefix(dst, prefix []byte) ([]byte, bool) {
	if len(prefix) == 0 {
		return nil, false
	}
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] < 0xff {
			dst = append(dst[:0], prefix[:i+1]...)
			dst[i]++
			return dst, true
		}
	}
	return nil, false
}

func visitNativeReadSecondaryIndexRangeSkipLocked(
	ctx context.Context,
	r *NativeJSONRead,
	indexName string,
	start, end []byte,
	visit func(key []byte) (nextSeek []byte, cont bool, err error),
) (resultErr error) {
	domain, ok := r.collection.domains.Get("index/" + indexName)
	if !ok {
		return nil
	}
	read, err := newNativeDomainRead(domain, r.capture.Snapshot())
	if err != nil {
		return err
	}
	csc := indexRangeCursorScratchPool.Get().(*indexRangeCursorScratch)
	charge := memtable.COWAllocationCharge(page.PageSize+1) +
		memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeDomainCursor{})))
	lease, err := r.capture.NativeAllocator().AdmitNativeBytes(charge)
	if err != nil {
		indexRangeCursorScratchPool.Put(csc)
		return err
	}
	admit := func(n uint64) error {
		if n > ^uint64(0)-charge {
			return memtable.ErrCOWCapacity
		}
		if err := lease.Resize(charge + n); err != nil {
			return err
		}
		charge += n
		return nil
	}
	csc.physical = nativeDomainCursor{read: read, start: start, end: end}
	readLeaf := r.cursorReadLeaf()
	defer func() {
		resultErr = errors.Join(resultErr, csc.physical.close())
		indexRangeCursorScratchPool.Put(csc)
		lease.Close()
	}()
	cursor := csc.cursor[:]
	curStart, curEnd := start, end
	forward := false
	for {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if r.closing || r.failure != nil {
			return backenddb.ErrClosed
		}
		entry, found, err := csc.physical.read.seekWithCursor(curStart, curEnd, nil, readLeaf, false, nil, &csc.physical, forward, admit)
		if err != nil || !found {
			return err
		}
		if len(entry.Key) >= len(cursor) {
			return memtable.ErrCOWCapacity
		}
		n := copy(cursor, entry.Key)
		if entry.Flags&node.FlagTombstone != 0 {
			cursor[n] = 0
			curStart = cursor[:n+1]
			forward = true
			continue
		}
		nextSeek, cont, err := visit(cursor[:n])
		if err != nil || !cont {
			return err
		}
		if len(nextSeek) > 0 && bytes.Compare(nextSeek, cursor[:n]) > 0 {
			if len(curEnd) > 0 && bytes.Compare(nextSeek, curEnd) >= 0 {
				return nil
			}
			if len(nextSeek) > len(cursor) {
				return memtable.ErrCOWCapacity
			}
			m := copy(cursor, nextSeek)
			curStart = cursor[:m]
			forward = false
		} else {
			cursor[n] = 0
			curStart = cursor[:n+1]
			forward = true
		}
	}
}

func countNativeReadSecondaryIndexRangeLocked(
	ctx context.Context,
	r *NativeJSONRead,
	indexName string,
	start, end []byte,
	limit, maxScan int64,
) (int64, bool, error) {
	if r.closing || r.failure != nil {
		return 0, true, backenddb.ErrClosed
	}
	domain, ok := r.collection.domains.Get("index/" + indexName)
	if !ok {
		return 0, true, nil
	}
	if domain == nil || domain.typed != nil {
		return 0, false, nil
	}
	if _, hasMem := domain.seekMemoryGE(start, end); hasMem {
		return 0, false, nil
	}
	read, err := newNativeDomainRead(domain, r.capture.Snapshot())
	if err != nil {
		return 0, true, err
	}
	if !read.hasBase {
		return 0, true, nil
	}
	sc := coveringCountScratchPool.Get().(*coveringCountScratch)
	defer coveringCountScratchPool.Put(sc)
	var lease *memtable.COWExternalLease
	if alloc := r.capture.NativeAllocator(); alloc != nil {
		charge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(coveringCountScratch{})))
		lease, err = alloc.AdmitNativeBytes(charge)
		if err != nil {
			return 0, true, err
		}
		defer lease.Close()
	}
	count, supported, err := read.countRangePhysical(ctx, start, end, limit, maxScan, sc.key[:], sc.leaf[:], r.cursorReadLeaf())
	if errors.Is(err, tree.ErrRangeCountScanLimitExceeded) {
		return count, true, ErrCoveringIndexScanLimitExceeded
	}
	return count, supported, err
}

func visitNativeReadSecondaryIndexRangeLocked(
	ctx context.Context,
	r *NativeJSONRead,
	indexName string,
	start, end []byte,
	desc bool,
	visit func(key []byte) (bool, error),
) (resultErr error) {
	domain, ok := r.collection.domains.Get("index/" + indexName)
	if !ok {
		return nil
	}
	read, err := newNativeDomainRead(domain, r.capture.Snapshot())
	if err != nil {
		return err
	}
	csc := indexRangeCursorScratchPool.Get().(*indexRangeCursorScratch)
	var (
		scratch  *nativeDomainReadScratch
		readLeaf func(page.LeafLogPtr, []byte) ([]byte, error)
		admit    func(uint64) error
		lease    *memtable.COWExternalLease
	)
	if !desc {
		charge := memtable.COWAllocationCharge(page.PageSize+1) +
			memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeDomainCursor{})))
		lease, err = r.capture.NativeAllocator().AdmitNativeBytes(charge)
		if err != nil {
			indexRangeCursorScratchPool.Put(csc)
			return err
		}
		admit = func(n uint64) error {
			if n > ^uint64(0)-charge {
				return memtable.ErrCOWCapacity
			}
			if err := lease.Resize(charge + n); err != nil {
				return err
			}
			charge += n
			return nil
		}
		csc.physical = nativeDomainCursor{read: read, start: start, end: end}
		readLeaf = r.cursorReadLeaf()
	} else {
		scratch, err = r.physicalScratch()
		if err != nil {
			indexRangeCursorScratchPool.Put(csc)
			return err
		}
		readLeaf = r.readLeaf
	}
	defer func() {
		if !desc {
			resultErr = errors.Join(resultErr, csc.physical.close())
		}
		indexRangeCursorScratchPool.Put(csc)
		if lease != nil {
			lease.Close()
		}
	}()
	cursor := csc.cursor[:]
	curStart, curEnd := start, end
	forward := false
	for {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if r.closing || r.failure != nil {
			return backenddb.ErrClosed
		}
		var entry node.LeafEntry
		var found bool
		if !desc {
			entry, found, err = csc.physical.read.seekWithCursor(curStart, curEnd, nil, readLeaf, false, nil, &csc.physical, forward, admit)
		} else {
			entry, found, err = read.seek(curStart, curEnd, scratch, readLeaf, true, nil)
		}
		if err != nil || !found {
			return err
		}
		if len(entry.Key) >= len(cursor) {
			return memtable.ErrCOWCapacity
		}
		n := copy(cursor, entry.Key)
		if desc {
			curEnd = cursor[:n]
		} else {
			cursor[n] = 0
			curStart = cursor[:n+1]
			forward = true
		}
		if entry.Flags&node.FlagTombstone != 0 {
			continue
		}
		cont, err := visit(cursor[:n])
		if err != nil || !cont {
			return err
		}
	}
}

func (c *Collection) visitLegacySecondaryIndexRange(
	ctx context.Context,
	indexName string,
	start, end []byte,
	desc bool,
	visit func(key []byte) (bool, error),
) error {
	if err := c.flushBufferedNoIndex(); err != nil {
		return err
	}
	domain := c.writeDomain
	if domain != nil {
		domain.mu.RLock()
		defer domain.mu.RUnlock()
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()
	catalog, err := c.catalogForSnapshotWithWriteDomainLocked(snap)
	if err != nil {
		return err
	}
	if catalog == nil {
		return errCollectionNotFound
	}
	return visitLegacySecondaryIndexRangeWithSnapshotLocked(ctx, snap, catalog, domain, indexName, start, end, desc, visit)
}

// visitLegacySecondaryIndexRangeSkipWithSnapshotLocked performs B-tree skip-scan
// (DISTINCT_SCAN) over a legacy snapshot + optional buffered index runs.
// When buffered index writes exist, it materializes the merged buffered table
// once (not per seek) and seeks directly to each next distinct prefix.
func visitLegacySecondaryIndexRangeSkipWithSnapshotLocked(
	ctx context.Context,
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	domain *collectionWriteDomain,
	indexName string,
	start, end []byte,
	visit func(key []byte) (nextSeek []byte, cont bool, err error),
) error {
	bufferedTable, err := bufferedIndexRangeTableLocked(domain, catalog.meta.Name, indexName, start, end, 0, nil)
	if err != nil {
		return err
	}
	if bufferedTable != nil {
		defer resetCollectionRunTable(bufferedTable)
	}
	rootName := collectionSecondaryRootName(catalog.meta.Name, indexName)
	curStart := start
	var keyCopy []byte
	for {
		if ctx != nil {
			if cerr := ctx.Err(); cerr != nil {
				return cerr
			}
		}
		var bufferedIt iterator.UnsafeIterator
		if bufferedTable != nil {
			bufferedIt = bufferedTable.NewIterator(curStart, end)
		}
		includeDeleted := bufferedIt != nil
		persistedIt, err := collectionIteratorAtCatalogRootWithWorkCapAndInspect(snap, catalog, rootName, curStart, end, includeDeleted, 0, nil)
		if err != nil {
			if bufferedIt != nil {
				_ = bufferedIt.Close()
			}
			return err
		}
		var foundKey []byte
		found := false
		if bufferedIt == nil {
			if persistedIt != nil && persistedIt.Valid() {
				keyCopy = append(keyCopy[:0], persistedIt.UnsafeKey()...)
				foundKey = keyCopy
				found = true
			}
		} else {
			for {
				bValid := bufferedIt.Valid()
				pValid := persistedIt != nil && persistedIt.Valid()
				if !bValid && !pValid {
					break
				}
				var chosenKey []byte
				var tombstone bool
				var advB, advP bool
				if bValid && pValid {
					bk := bufferedIt.UnsafeKey()
					pk := persistedIt.UnsafeKey()
					cmp := bytes.Compare(bk, pk)
					if cmp == 0 {
						chosenKey = bk
						_, _, flags := bufferedIt.UnsafeEntry()
						tombstone = flags&node.FlagTombstone != 0
						advB, advP = true, true
					} else if cmp < 0 {
						chosenKey = bk
						_, _, flags := bufferedIt.UnsafeEntry()
						tombstone = flags&node.FlagTombstone != 0
						advB = true
					} else {
						chosenKey = pk
						tombstone = persistedIt.IsDeleted()
						advP = true
					}
				} else if bValid {
					chosenKey = bufferedIt.UnsafeKey()
					_, _, flags := bufferedIt.UnsafeEntry()
					tombstone = flags&node.FlagTombstone != 0
					advB = true
				} else {
					chosenKey = persistedIt.UnsafeKey()
					tombstone = persistedIt.IsDeleted()
					advP = true
				}
				if !tombstone {
					keyCopy = append(keyCopy[:0], chosenKey...)
					foundKey = keyCopy
					found = true
					break
				}
				if advB {
					bufferedIt.Next()
				}
				if advP {
					persistedIt.Next()
				}
			}
		}
		var iterErr error
		if bufferedIt != nil {
			iterErr = bufferedIt.Error()
			_ = bufferedIt.Close()
		}
		if persistedIt != nil {
			if iterErr == nil {
				iterErr = persistedIt.Error()
			}
			_ = persistedIt.Close()
		}
		if iterErr != nil {
			return iterErr
		}
		if !found {
			return nil
		}
		nextSeek, cont, verr := visit(foundKey)
		if verr != nil || !cont {
			return verr
		}
		if len(nextSeek) > 0 && bytes.Compare(nextSeek, foundKey) > 0 {
			if len(end) > 0 && bytes.Compare(nextSeek, end) >= 0 {
				return nil
			}
			curStart = nextSeek
		} else {
			keyCopy = append(keyCopy, 0)
			curStart = keyCopy
		}
	}
}

func visitLegacySecondaryIndexRangeWithSnapshotLocked(
	ctx context.Context,
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	domain *collectionWriteDomain,
	indexName string,
	start, end []byte,
	desc bool,
	visit func(key []byte) (bool, error),
) error {
	bufferedTable, err := bufferedIndexRangeTableLocked(domain, catalog.meta.Name, indexName, start, end, 0, nil)
	if err != nil {
		return err
	}
	if bufferedTable != nil {
		defer resetCollectionRunTable(bufferedTable)
	}
	var bufferedIt iterator.UnsafeIterator
	if bufferedTable != nil {
		if desc {
			bufferedIt = bufferedTable.NewReverseIterator(start, end)
		} else {
			bufferedIt = bufferedTable.NewIterator(start, end)
		}
		defer func() { _ = bufferedIt.Close() }()
	}
	rootName := collectionSecondaryRootName(catalog.meta.Name, indexName)
	includeDeleted := bufferedIt != nil
	var persistedIt iterator.UnsafeIterator
	if desc {
		persistedIt, err = collectionReverseIteratorAtCatalogRootWithWorkCapAndInspect(snap, catalog, rootName, start, end, includeDeleted, 0, nil)
	} else {
		persistedIt, err = collectionIteratorAtCatalogRootWithWorkCapAndInspect(snap, catalog, rootName, start, end, includeDeleted, 0, nil)
	}
	if err != nil {
		return err
	}
	if persistedIt != nil {
		defer func() { _ = persistedIt.Close() }()
	}
	// Fast path: no buffered index writes -> persistedIt already skips tombstones,
	// so we only call UnsafeKey() without loading empty secondary index values.
	if bufferedIt == nil {
		if persistedIt == nil {
			return nil
		}
		var step uint32
		for persistedIt.Valid() {
			if ctx != nil && (step&1023) == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			step++
			cont, verr := visit(persistedIt.UnsafeKey())
			if verr != nil || !cont {
				return verr
			}
			persistedIt.Next()
		}
		return persistedIt.Error()
	}

	// Merge buffered (higher precedence) over persisted (base + overlays).
	for {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		bValid := bufferedIt != nil && bufferedIt.Valid()
		pValid := persistedIt != nil && persistedIt.Valid()
		if !bValid && !pValid {
			if bufferedIt != nil {
				if err := bufferedIt.Error(); err != nil {
					return err
				}
			}
			if persistedIt != nil {
				if err := persistedIt.Error(); err != nil {
					return err
				}
			}
			return nil
		}
		var chosenKey []byte
		var tombstone bool
		var advanceBuffered, advancePersisted bool
		if bValid && pValid {
			bk := bufferedIt.UnsafeKey()
			pk := persistedIt.UnsafeKey()
			cmp := bytes.Compare(bk, pk)
			if desc {
				cmp = -cmp
			}
			if cmp == 0 {
				chosenKey = bk
				_, _, flags := bufferedIt.UnsafeEntry()
				tombstone = flags&node.FlagTombstone != 0
				advanceBuffered = true
				advancePersisted = true
			} else if cmp < 0 {
				chosenKey = bk
				_, _, flags := bufferedIt.UnsafeEntry()
				tombstone = flags&node.FlagTombstone != 0
				advanceBuffered = true
			} else {
				chosenKey = pk
				_, _, flags := persistedIt.UnsafeEntry()
				tombstone = flags&node.FlagTombstone != 0
				advancePersisted = true
			}
		} else if bValid {
			chosenKey = bufferedIt.UnsafeKey()
			_, _, flags := bufferedIt.UnsafeEntry()
			tombstone = flags&node.FlagTombstone != 0
			advanceBuffered = true
		} else {
			chosenKey = persistedIt.UnsafeKey()
			_, _, flags := persistedIt.UnsafeEntry()
			tombstone = flags&node.FlagTombstone != 0
			advancePersisted = true
		}
		// Consume borrowed UnsafeKey() bytes BEFORE advancing the iterator, as
		// Next() may overwrite the reusable prefix-compressed scratch.
		if !tombstone {
			cont, err := visit(chosenKey)
			if err != nil || !cont {
				return err
			}
		}
		if advanceBuffered {
			bufferedIt.Next()
		}
		if advancePersisted {
			persistedIt.Next()
		}
	}
}

func tryRunParallelLegacyInt64GroupByLocked(
	ctx context.Context,
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	domain *collectionWriteDomain,
	req CoveringIndexQueryRequest,
) (CoveringIndexQueryResult, bool, error) {
	if req.Kind != CoveringIndexQueryGroupBy || (req.GroupByComponents != 0 && req.GroupByComponents != 1) ||
		req.GroupByComputeMin || req.GroupByComputeMax || req.Limit > 0 || req.MaxScanEntries > 0 {
		return CoveringIndexQueryResult{}, false, nil
	}
	workers := runtime.GOMAXPROCS(0)
	if workers < 2 {
		return CoveringIndexQueryResult{}, false, nil
	}
	if workers > 8 {
		workers = 8
	}
	idx, ok := findIndex(catalog.meta.Indexes, req.IndexName)
	if !ok || idx.ValueType != IndexValueInt64 || len(req.Prefix) != 0 ||
		shouldDedupeIndexDocumentIDs(idx, catalog.meta.Options) || idx.Sparse || idx.PartialFilter != nil {
		return CoveringIndexQueryResult{}, false, nil
	}
	start, end, empty, err := coveringQueryScanBounds(idx, req.Prefix, req.Lower, req.Upper)
	if err != nil {
		return CoveringIndexQueryResult{}, true, err
	}
	if empty {
		return CoveringIndexQueryResult{}, true, nil
	}
	// Only use parallel persisted scan when no buffered index writes overlap.
	bufferedTable, err := bufferedIndexRangeTableLocked(domain, catalog.meta.Name, idx.Name, start, end, 0, nil)
	if err != nil {
		return CoveringIndexQueryResult{}, true, err
	}
	if bufferedTable != nil {
		resetCollectionRunTable(bufferedTable)
		return CoveringIndexQueryResult{}, false, nil
	}
	rootName := collectionSecondaryRootName(catalog.meta.Name, idx.Name)
	// Probe first and last key in O(log N) to find [minRaw, maxRaw].
	fwdIt, err := collectionIteratorAtCatalogRootWithWorkCapAndInspect(snap, catalog, rootName, start, end, false, 0, nil)
	if err != nil {
		return CoveringIndexQueryResult{}, true, err
	}
	if fwdIt == nil {
		return CoveringIndexQueryResult{}, true, nil
	}
	if !fwdIt.Valid() {
		fErr := fwdIt.Error()
		_ = fwdIt.Close()
		return CoveringIndexQueryResult{}, true, fErr
	}
	fk := fwdIt.UnsafeKey()
	if len(fk) <= 8 {
		_ = fwdIt.Close()
		return CoveringIndexQueryResult{}, false, nil
	}
	minRaw := binary.BigEndian.Uint64(fk[:8])
	_ = fwdIt.Close()

	revIt, err := collectionReverseIteratorAtCatalogRootWithWorkCapAndInspect(snap, catalog, rootName, start, end, false, 0, nil)
	if err != nil {
		return CoveringIndexQueryResult{}, true, err
	}
	if revIt == nil {
		return CoveringIndexQueryResult{}, true, nil
	}
	if !revIt.Valid() {
		rErr := revIt.Error()
		_ = revIt.Close()
		return CoveringIndexQueryResult{}, true, rErr
	}
	lk := revIt.UnsafeKey()
	if len(lk) <= 8 {
		_ = revIt.Close()
		return CoveringIndexQueryResult{}, false, nil
	}
	maxRaw := binary.BigEndian.Uint64(lk[:8])
	_ = revIt.Close()

	span := maxRaw - minRaw
	if span < uint64(workers) {
		return CoveringIndexQueryResult{}, false, nil
	}

	type shardResult struct {
		groups  []CoveringIndexGroup
		scanned int64
		err     error
	}
	shards := make([]shardResult, workers)
	var wg sync.WaitGroup
	// Partition [minRaw, maxRaw] into disjoint ordered ranges [lo_w, hi_w].
	// Use exclusive upper bound (hi_w+1) as an 8-byte key prefix for w < workers-1,
	// and original `end` for the last shard so every key in [start, end) is visited exactly once.
	// Exact overflow-free half-open interior split boundaries:
	// b_w = minRaw + (span/W)*w + ((span%W)*w)/W.
	// Since span >= W, minRaw < b_1 < ... < b_{W-1} < maxRaw strictly holds
	// with zero overlap, zero missed keys, and zero uint64 overflow even across
	// [math.MinInt64, math.MaxInt64].
	W := uint64(workers)
	quot := span / W
	rem := span % W
	boundary := func(w int) uint64 {
		uw := uint64(w)
		return minRaw + quot*uw + (rem*uw)/W
	}
	for w := 0; w < workers; w++ {
		var sStart, sEnd []byte
		if w == 0 {
			sStart = start
		} else {
			var b [8]byte
			binary.BigEndian.PutUint64(b[:], boundary(w))
			sStart = b[:]
		}
		if w == workers-1 {
			sEnd = end
		} else {
			var b [8]byte
			binary.BigEndian.PutUint64(b[:], boundary(w+1))
			sEnd = b[:]
		}
		wg.Add(1)
		go func(idxW int, shStart, shEnd []byte) {
			defer wg.Done()
			it, ierr := collectionIteratorAtCatalogRootWithWorkCapAndInspect(snap, catalog, rootName, shStart, shEnd, false, 0, nil)
			if ierr != nil {
				shards[idxW].err = ierr
				return
			}
			if it == nil {
				return
			}
			defer func() { _ = it.Close() }()
			var groups []CoveringIndexGroup
			var curGroup *CoveringIndexGroup
			var curRaw uint64
			hasCur := false
			var scanned int64
			for it.Valid() {
				if ctx != nil && (scanned&1023) == 0 {
					if cerr := ctx.Err(); cerr != nil {
						shards[idxW].err = cerr
						return
					}
				}
				k := it.UnsafeKey()
				scanned++
				if len(k) <= 8 {
					shards[idxW].err = errors.New("collections: malformed secondary index key: missing document id")
					return
				}
				raw := binary.BigEndian.Uint64(k[:8])
				if !hasCur || raw != curRaw {
					curRaw = raw
					hasCur = true
					val := CoveringIndexValue{Kind: ProjectedScalarInt64, Int64: int64(raw ^ (uint64(1) << 63))}
					groups = append(groups, CoveringIndexGroup{Keys: []CoveringIndexValue{val}})
					curGroup = &groups[len(groups)-1]
				}
				curGroup.Count++
				it.Next()
			}
			if ierr := it.Error(); ierr != nil {
				shards[idxW].err = ierr
				return
			}
			shards[idxW].groups = groups
			shards[idxW].scanned = scanned
		}(w, sStart, sEnd)
	}
	wg.Wait()

	var res CoveringIndexQueryResult
	totalGroups := 0
	for w := 0; w < workers; w++ {
		if shards[w].err != nil {
			return CoveringIndexQueryResult{}, true, shards[w].err
		}
		res.Diagnostics.IndexEntriesScanned += shards[w].scanned
		totalGroups += len(shards[w].groups)
	}
	res.Groups = make([]CoveringIndexGroup, 0, totalGroups)
	for w := 0; w < workers; w++ {
		res.Groups = append(res.Groups, shards[w].groups...)
	}
	return res, true, nil
}
