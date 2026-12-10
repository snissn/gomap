package collections

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/snissn/gomap/TreeDB/internal/mappedresource"
)

type columnAggregateMetadataRunnerEntry struct {
	groupCode int
	count     int
	min       int64
	max       int64
}

type columnAggregateMetadataRunner struct {
	kind                     ColumnPhysicalQueryKind
	workerCount              int
	assetBytes               int64
	decodedMetadataBytes     uint64
	mappedBytes              uint64
	heapCopyBytes            uint64
	metadataHits             int
	metadataEntries          int
	rows                     int
	scheduledGranules        int
	groupKeys                []string
	groupHours               []int
	entries                  []columnAggregateMetadataRunnerEntry
	seenGeneration           []uint32
	runGeneration            uint32
	touchedCodes             []int
	counts                   []int
	mins                     []int64
	maxs                     []int64
	resultGroups             []ColumnPhysicalQueryGroup
	columnAssetReadIntegrity string
	predicateDiagnostics     columnPhysicalQueryPredicateDiagnosticPlan
}

type columnAggregateMetadataPreparePartitionResult struct {
	acc           *columnPhysicalQueryMetadataAccumulator
	assetBytes    int64
	decodedBytes  uint64
	mappedBytes   uint64
	heapCopyBytes uint64
	metadataHits  int
	err           error
}

func runColumnAggregateMetadataPreparePartition(
	view columnPhysicalScanSnapshotView,
	req ColumnPhysicalQueryRequest,
	aggregate ColumnAggregateMetadata,
	refs []columnManifestAggregateMetadataSnapshot,
	template *columnPhysicalAssetReadCache,
	useTemplateCache bool,
	workerIdx int,
	shouldCancel func() bool,
) (res columnAggregateMetadataPreparePartitionResult) {
	var cache *columnPhysicalAssetReadCache
	if useTemplateCache {
		cache = template
		if cache.resourceManager == nil {
			mgr := mappedresource.NewManager()
			if err := cache.useMappedResourceManager(mgr, mappedresource.Scope{Kind: mappedresource.ScopeColumnPartReader, ID: "column-aggregate-metadata-runner-prepare", Collection: view.CollectionName, Namespace: view.AssetNamespace, Generation: view.Diagnostics.ManifestGeneration, Reason: "prepared column aggregate metadata query"}, "prepared column aggregate metadata query"); err != nil {
				res.err = err
				return res
			}
		}
	} else {
		wCache, err := newColumnPhysicalAssetReadCacheForView(view, req.ColumnAssetReadIntegrity)
		if err != nil {
			res.err = err
			return res
		}
		wCache.returnViews = template.returnViews
		wCache.forceReadAtFallback = template.forceReadAtFallback
		wCache.operationLocal = template.operationLocal
		wCache.trustCachedVerifyFileIdentity = template.trustCachedVerifyFileIdentity
		wCache.closeError = template.closeError
		mgr := mappedresource.NewManager()
		scopeID := fmt.Sprintf("column-aggregate-metadata-runner-prepare-w%d", workerIdx)
		if err := wCache.useMappedResourceManager(mgr, mappedresource.Scope{Kind: mappedresource.ScopeColumnPartReader, ID: scopeID, Collection: view.CollectionName, Namespace: view.AssetNamespace, Generation: view.Diagnostics.ManifestGeneration, Reason: "prepared column aggregate metadata query"}, "prepared column aggregate metadata query"); err != nil {
			_ = wCache.close()
			res.err = err
			return res
		}
		cache = &wCache
		defer func() {
			stats := cache.mappedResourceStats()
			res.mappedBytes = stats.TotalMappedBytes
			res.heapCopyBytes = stats.TotalHeapCopyBytes
			if closeErr := cache.close(); closeErr != nil && res.err == nil {
				res.err = closeErr
			}
		}()
	}

	acc := newColumnPhysicalQueryMetadataAccumulator(req.Kind)
	var rawScratch []byte
	for _, metadataRef := range refs {
		if shouldCancel != nil && shouldCancel() {
			res.err = errColumnPhysicalScanCancelled
			return res
		}
		raw, err := cache.read(metadataRef.AssetRef, rawScratch)
		if err != nil {
			res.err = fmt.Errorf("collections: aggregate metadata read %q generation=%d part_id=%d: %w", metadataRef.Name, metadataRef.AssetRef.Generation, metadataRef.AssetRef.PartID, err)
			return res
		}
		rawScratch = raw
		res.assetBytes += int64(len(raw))
		res.decodedBytes += uint64(len(raw))
		if _, _, _, err := decodeColumnAggregateMetadataAssetInto(raw, metadataRef.AssetRef, view.FullConfig, view.CollectionName, aggregate, req, acc); err != nil {
			res.err = err
			return res
		}
		res.metadataHits++
	}
	res.acc = acc
	if useTemplateCache {
		stats := cache.mappedResourceStats()
		res.mappedBytes = stats.TotalMappedBytes
		res.heapCopyBytes = stats.TotalHeapCopyBytes
	}
	return res
}

func prepareColumnAggregateMetadataRunner(view columnPhysicalScanSnapshotView, req ColumnPhysicalQueryRequest, readCache *columnPhysicalAssetReadCache) (*columnAggregateMetadataRunner, error) {
	if view.rlsEnforced {
		return nil, fmt.Errorf("%w: aggregate metadata shortcut is disabled when RLS is enabled", ErrColumnQueryPlanUnsupported)
	}
	if view.MutationParts != 0 {
		return nil, fmt.Errorf("%w: prepared aggregate metadata query requires insert-only manifest", ErrColumnQueryPlanUnsupported)
	}
	if readCache == nil {
		return nil, fmt.Errorf("collections: prepared aggregate metadata query requires read cache")
	}
	aggregate, ok := columnPhysicalQueryAggregateMetadataConfig(view.FullConfig, req)
	if !ok {
		return nil, fmt.Errorf("%w: aggregate metadata %q does not match physical query shape", ErrColumnQueryPlanUnsupported, req.AggregateMetadataName)
	}
	refs := columnPhysicalQueryAggregateMetadataRefs(view.AggregateMetadata, aggregate.Name)
	if len(refs) == 0 {
		return nil, nil
	}
	serialOnly := view.nativePhysical != nil || readCache.serialPartDecode || readCache.resourceManager != nil
	workers := columnAggregateMetadataWorkerCountForRefs(refs, 0, serialOnly)
	var partitions [][]columnManifestAggregateMetadataSnapshot
	if workers >= 2 {
		partitions = partitionColumnAggregateMetadataRefs(refs, workers)
		workers = len(partitions)
	}

	runner := &columnAggregateMetadataRunner{
		kind:                     req.Kind,
		workerCount:              workers,
		scheduledGranules:        len(refs),
		columnAssetReadIntegrity: columnAssetReadIntegrityLabel(req.ColumnAssetReadIntegrity),
		predicateDiagnostics:     newColumnPhysicalQueryPredicateDiagnosticPlan(req),
	}

	var acc *columnPhysicalQueryMetadataAccumulator
	if workers == 1 {
		partRes := runColumnAggregateMetadataPreparePartition(view, req, aggregate, refs, readCache, true, 0, nil)
		if partRes.err != nil {
			return nil, partRes.err
		}
		acc = partRes.acc
		runner.assetBytes = partRes.assetBytes
		runner.decodedMetadataBytes = partRes.decodedBytes
		runner.mappedBytes = partRes.mappedBytes
		runner.heapCopyBytes = partRes.heapCopyBytes
		runner.metadataHits = partRes.metadataHits
	} else {
		results := make([]columnAggregateMetadataPreparePartitionResult, workers)
		var cancel atomic.Bool
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			w := w
			wg.Add(1)
			go func() {
				defer wg.Done()
				partRes := runColumnAggregateMetadataPreparePartition(view, req, aggregate, partitions[w], readCache, false, w, cancel.Load)
				if partRes.err != nil {
					cancel.Store(true)
				}
				results[w] = partRes
			}()
		}
		wg.Wait()

		var firstErr error
		acc = newColumnPhysicalQueryMetadataAccumulator(req.Kind)
		for w := range results {
			partRes := results[w]
			if partRes.err != nil {
				if firstErr == nil || errors.Is(firstErr, errColumnPhysicalScanCancelled) {
					firstErr = partRes.err
				}
				continue
			}
			runner.assetBytes += partRes.assetBytes
			runner.decodedMetadataBytes += partRes.decodedBytes
			runner.mappedBytes += partRes.mappedBytes
			runner.heapCopyBytes += partRes.heapCopyBytes
			runner.metadataHits += partRes.metadataHits
			acc.mergeFrom(partRes.acc)
		}
		if firstErr != nil {
			return nil, firstErr
		}
	}

	runner.metadataEntries = acc.entries
	runner.rows = acc.rows

	groupCount := acc.groupCount()
	runner.groupKeys = make([]string, 0, groupCount)
	runner.groupHours = make([]int, 0, groupCount)
	runner.entries = make([]columnAggregateMetadataRunnerEntry, 0, groupCount)
	switch req.Kind {
	case ColumnPhysicalQueryGroupCount:
		for i, key := range acc.groupKeys {
			code := len(runner.groupKeys)
			runner.groupKeys = append(runner.groupKeys, key)
			runner.groupHours = append(runner.groupHours, 0)
			runner.entries = append(runner.entries, columnAggregateMetadataRunnerEntry{
				groupCode: code,
				count:     acc.counts[i],
			})
		}
	case ColumnPhysicalQueryGroupHourCount:
		for i, key := range acc.groupKeys {
			mask := acc.hourMasks[i]
			for h := 0; h < 24; h++ {
				if mask&(uint32(1)<<uint(h)) == 0 {
					continue
				}
				code := len(runner.groupKeys)
				runner.groupKeys = append(runner.groupKeys, key)
				runner.groupHours = append(runner.groupHours, h)
				runner.entries = append(runner.entries, columnAggregateMetadataRunnerEntry{
					groupCode: code,
					count:     acc.hourCounts[i][h],
				})
			}
		}
	case ColumnPhysicalQueryGroupMinInt64:
		for i, key := range acc.groupKeys {
			code := len(runner.groupKeys)
			runner.groupKeys = append(runner.groupKeys, key)
			runner.groupHours = append(runner.groupHours, 0)
			runner.entries = append(runner.entries, columnAggregateMetadataRunnerEntry{
				groupCode: code,
				min:       acc.int64Values[i],
			})
		}
	case ColumnPhysicalQueryGroupMaxInt64:
		for i, key := range acc.groupKeys {
			code := len(runner.groupKeys)
			runner.groupKeys = append(runner.groupKeys, key)
			runner.groupHours = append(runner.groupHours, 0)
			runner.entries = append(runner.entries, columnAggregateMetadataRunnerEntry{
				groupCode: code,
				max:       acc.int64Values[i],
			})
		}
	case ColumnPhysicalQueryGroupInt64Span:
		for i, key := range acc.groupKeys {
			code := len(runner.groupKeys)
			runner.groupKeys = append(runner.groupKeys, key)
			runner.groupHours = append(runner.groupHours, 0)
			runner.entries = append(runner.entries, columnAggregateMetadataRunnerEntry{
				groupCode: code,
				min:       acc.spans[i].min,
				max:       acc.spans[i].max,
			})
		}
	}

	runner.seenGeneration = make([]uint32, len(runner.groupKeys))
	runner.touchedCodes = make([]int, 0, len(runner.groupKeys))
	if req.Kind == ColumnPhysicalQueryGroupCount || req.Kind == ColumnPhysicalQueryGroupHourCount {
		runner.counts = make([]int, len(runner.groupKeys))
	}
	runner.mins = make([]int64, len(runner.groupKeys))
	runner.maxs = make([]int64, len(runner.groupKeys))
	resultCap := len(runner.groupKeys)
	if req.TopK > 0 && req.TopK < resultCap {
		resultCap = req.TopK
	}
	runner.resultGroups = make([]ColumnPhysicalQueryGroup, 0, resultCap)
	return runner, nil
}

func (r *columnAggregateMetadataRunner) run(view columnPhysicalScanSnapshotView, req ColumnPhysicalQueryRequest) ColumnPhysicalQueryResult {
	start := time.Now()
	reduceStart := start
	r.reduceEntries()
	reduceNanos := time.Since(reduceStart).Nanoseconds()

	shapeStart := time.Now()
	r.resultGroups = r.resultGroups[:0]
	if req.TopK > 0 {
		r.appendTopKGroups(req)
	} else {
		r.appendAllGroups(req.SkipEmptyGroupKey)
	}
	shapeNanos := time.Since(shapeStart).Nanoseconds()

	diag := columnPhysicalQueryDiagnosticsFromScan(view.Diagnostics)
	diag.WorkerCount = r.workerCount
	if diag.WorkerCount < 1 {
		diag.WorkerCount = 1
	}
	projectedColumns := 2
	if req.Kind == ColumnPhysicalQueryGroupCount {
		projectedColumns = 1
	}
	diag.ProjectedColumns = columnPhysicalQueryDiagnosticProjectedColumns(r.predicateDiagnostics, projectedColumns)
	diag.MetadataHits = r.metadataHits
	diag.MetadataEntries = r.metadataEntries
	diag.ScheduledGranules = r.scheduledGranules
	diag.PhysicalBytesScanned = r.assetBytes
	diag.DecodedMetadataBytes = r.decodedMetadataBytes
	diag.MappedBytes = r.mappedBytes
	diag.HeapCopyBytes = r.heapCopyBytes
	diag.ReduceRows = r.rows
	applyColumnPhysicalQueryPredicateDiagnostics(&diag, r.predicateDiagnostics, r.rows, 0)
	diag.ResultGroups = len(r.resultGroups)
	diag.TopKLimit = req.TopK
	diag.TopKCandidates = columnPhysicalTopKCandidates(req, r.touchedCodes, r.groupKeys)
	diag.TopKOrder = string(req.TopKOrder)
	diag.ColumnAssetReadIntegrity = r.columnAssetReadIntegrity
	diag.ScanNanos = time.Since(start).Nanoseconds()
	diag.ReduceNanos = reduceNanos
	diag.ResultShapeNanos = shapeNanos
	return ColumnPhysicalQueryResult{Groups: r.resultGroups, Diagnostics: diag}
}

func (r *columnAggregateMetadataRunner) reduceEntries() {
	generation := r.nextGeneration()
	r.touchedCodes = r.touchedCodes[:0]
	for _, entry := range r.entries {
		code := entry.groupCode
		if r.seenGeneration[code] != generation {
			r.seenGeneration[code] = generation
			r.touchedCodes = append(r.touchedCodes, code)
			if r.kind == ColumnPhysicalQueryGroupCount || r.kind == ColumnPhysicalQueryGroupHourCount {
				r.counts[code] = entry.count
				continue
			}
			r.mins[code] = entry.min
			r.maxs[code] = entry.max
			continue
		}
		if r.kind == ColumnPhysicalQueryGroupCount || r.kind == ColumnPhysicalQueryGroupHourCount {
			r.counts[code] += entry.count
			continue
		}
		if entry.min < r.mins[code] {
			r.mins[code] = entry.min
		}
		if entry.max > r.maxs[code] {
			r.maxs[code] = entry.max
		}
	}
}

func (r *columnAggregateMetadataRunner) nextGeneration() uint32 {
	r.runGeneration++
	if r.runGeneration == 0 {
		clear(r.seenGeneration)
		r.runGeneration = 1
	}
	return r.runGeneration
}

func (r *columnAggregateMetadataRunner) appendAllGroups(skipEmpty bool) {
	for _, code := range r.touchedCodes {
		if skipEmpty && r.groupKeys[code] == "" {
			continue
		}
		r.resultGroups = append(r.resultGroups, r.groupForCode(code))
	}
	if r.kind == ColumnPhysicalQueryGroupHourCount {
		sortColumnPhysicalQueryGroupsByKeyHour(r.resultGroups)
	} else {
		sortColumnPhysicalQueryGroupsByKey(r.resultGroups)
	}
}

func (r *columnAggregateMetadataRunner) appendTopKGroups(req ColumnPhysicalQueryRequest) {
	for _, code := range r.touchedCodes {
		key := r.groupKeys[code]
		if req.SkipEmptyGroupKey && key == "" {
			continue
		}
		insertColumnPhysicalTopKGroup(&r.resultGroups, r.groupForCode(code), req.TopK, req.TopKOrder)
	}
}

func (r *columnAggregateMetadataRunner) groupForCode(code int) ColumnPhysicalQueryGroup {
	group := ColumnPhysicalQueryGroup{Key: r.groupKeys[code]}
	switch r.kind {
	case ColumnPhysicalQueryGroupCount:
		group.Count = r.counts[code]
	case ColumnPhysicalQueryGroupHourCount:
		group.Hour = r.groupHours[code]
		group.Count = r.counts[code]
	case ColumnPhysicalQueryGroupMinInt64:
		group.Int64 = r.mins[code]
	case ColumnPhysicalQueryGroupMaxInt64:
		group.Int64 = r.maxs[code]
	case ColumnPhysicalQueryGroupInt64Span:
		group.Int64 = r.maxs[code] - r.mins[code]
	}
	return group
}

func columnPhysicalTopKCandidates(req ColumnPhysicalQueryRequest, touched []int, groupKeys []string) int {
	if req.TopK <= 0 {
		return 0
	}
	if !req.SkipEmptyGroupKey {
		return len(touched)
	}
	candidates := 0
	for _, code := range touched {
		if groupKeys[code] != "" {
			candidates++
		}
	}
	return candidates
}

func insertColumnPhysicalTopKGroup(groups *[]ColumnPhysicalQueryGroup, group ColumnPhysicalQueryGroup, limit int, order ColumnPhysicalQueryTopKOrder) {
	if limit <= 0 {
		return
	}
	out := *groups
	if len(out) < limit {
		out = append(out, group)
		for i := len(out) - 1; i > 0 && columnPhysicalTopKLess(order, out[i], out[i-1]); i-- {
			out[i], out[i-1] = out[i-1], out[i]
		}
		*groups = out
		return
	}
	if !columnPhysicalTopKLess(order, group, out[len(out)-1]) {
		return
	}
	out[len(out)-1] = group
	for i := len(out) - 1; i > 0 && columnPhysicalTopKLess(order, out[i], out[i-1]); i-- {
		out[i], out[i-1] = out[i-1], out[i]
	}
	*groups = out
}

func columnPhysicalTopKLess(order ColumnPhysicalQueryTopKOrder, a, b ColumnPhysicalQueryGroup) bool {
	if a.Int64 != b.Int64 {
		if order == ColumnPhysicalQueryTopKInt64Desc {
			return a.Int64 > b.Int64
		}
		return a.Int64 < b.Int64
	}
	return a.Key < b.Key
}
