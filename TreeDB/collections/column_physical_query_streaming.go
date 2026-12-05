package collections

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

type denseInt64SpanKeyEntry struct {
	key  string
	span columnPhysicalQuerySpan
}

type denseInt64SpanShard struct {
	mu    sync.Mutex
	spans map[string]columnPhysicalQuerySpan
}

func denseInt64SpanShardIndex(key string) int {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	var h uint64 = offset64
	for i := 0; i < len(key); i++ {
		h ^= uint64(key[i])
		h *= prime64
	}
	return int(h & (columnTypedColumnDenseInt64SpanShardCount - 1))
}

func reduceDenseInt64SpanPartIntoShards(
	req ColumnPhysicalQueryRequest,
	partIdx int,
	part columnTypedColumnPhysicalQueryPart,
	localSpans *[]columnPhysicalQuerySpan,
	localSpanSeen *[]bool,
	shardBufs *[columnTypedColumnDenseInt64SpanShardCount][]denseInt64SpanKeyEntry,
	shards []denseInt64SpanShard,
) (int, int, int, error) {
	dense := part.DenseInt64Span
	if dense == nil {
		return 0, 0, 0, fmt.Errorf("collections: dense typed-column int64-span missing prepared part %d", partIdx)
	}
	if len(dense.GroupCodes) != len(dense.Values) {
		return 0, 0, 0, fmt.Errorf("collections: dense typed-column int64-span part %d group/value rows=%d/%d", partIdx, len(dense.GroupCodes), len(dense.Values))
	}
	if cap(*localSpans) < dense.Cardinality || cap(*localSpanSeen) < dense.Cardinality {
		*localSpans = make([]columnPhysicalQuerySpan, dense.Cardinality)
		*localSpanSeen = make([]bool, dense.Cardinality)
	} else {
		*localSpans = (*localSpans)[:dense.Cardinality]
		clear(*localSpans)
		*localSpanSeen = (*localSpanSeen)[:dense.Cardinality]
		clear(*localSpanSeen)
	}
	spans := *localSpans
	seen := *localSpanSeen

	rowsScanned := 0
	matchedRows := 0
	reduceRows := 0
	preAppliedPredicates := dense.PredicatesPreApplied
	if preAppliedPredicates {
		rowsScanned += dense.PreAppliedRowsScanned
	} else if columnTypedColumnDensePredicatesRejectAll(dense.Predicates) {
		rowsScanned += len(dense.GroupCodes)
		return rowsScanned, 0, 0, nil
	}
	rowCount := len(dense.GroupCodes)
	if preAppliedPredicates {
		rowCount = len(dense.PredicateRows)
	}
	for selectedIdx := 0; selectedIdx < rowCount; selectedIdx++ {
		rowIdx := selectedIdx
		if preAppliedPredicates {
			rowIdx = int(dense.PredicateRows[selectedIdx])
		} else {
			rowsScanned++
		}
		if !preAppliedPredicates && !columnTypedColumnDensePredicatesMatch(dense.Predicates, rowIdx) {
			continue
		}
		if len(dense.Predicates) != 0 {
			matchedRows++
		}
		reduceRows++
		code := dense.GroupCodes[rowIdx]
		if !columnTypedColumnDenseCodeValid(dense.GroupValid, rowIdx) {
			if req.SkipEmptyGroupKey {
				continue
			}
			return rowsScanned, matchedRows, reduceRows, fmt.Errorf("%w: dense typed-column int64-span nullable group column requires skip-empty group key", ErrColumnQueryPlanUnsupported)
		}
		localIdx, ok := columnDictionaryCodeIndex(code, len(spans))
		if !ok {
			return rowsScanned, matchedRows, reduceRows, fmt.Errorf("collections: dense typed-column int64-span part %d code[%d]=%d outside cardinality=%d", partIdx, rowIdx, code, len(spans))
		}
		value := dense.Values[rowIdx]
		if !seen[localIdx] {
			spans[localIdx] = columnPhysicalQuerySpan{min: value, max: value}
			seen[localIdx] = true
			continue
		}
		span := spans[localIdx]
		if value < span.min {
			span.min = value
		}
		if value > span.max {
			span.max = value
		}
		spans[localIdx] = span
	}

	for localCode, wasSeen := range seen {
		if !wasSeen {
			continue
		}
		key, ok := columnTypedColumnDenseInt64SpanDictionaryValue(dense, localCode)
		if !ok {
			return rowsScanned, matchedRows, reduceRows, fmt.Errorf("collections: dense typed-column int64-span part %d dictionary missing local code %d", partIdx, localCode)
		}
		shardIdx := denseInt64SpanShardIndex(key)
		shardBufs[shardIdx] = append(shardBufs[shardIdx], denseInt64SpanKeyEntry{
			key:  key,
			span: spans[localCode],
		})
	}

	for shardIdx := range shardBufs {
		entries := shardBufs[shardIdx]
		if len(entries) == 0 {
			continue
		}
		shard := &shards[shardIdx]
		shard.mu.Lock()
		if shard.spans == nil {
			shard.spans = make(map[string]columnPhysicalQuerySpan, len(entries))
		}
		for _, entry := range entries {
			cur, ok := shard.spans[entry.key]
			if !ok {
				shard.spans[entry.key] = entry.span
				continue
			}
			if entry.span.min < cur.min {
				cur.min = entry.span.min
			}
			if entry.span.max > cur.max {
				cur.max = entry.span.max
			}
			shard.spans[entry.key] = cur
		}
		shard.mu.Unlock()
		clear(entries)
		shardBufs[shardIdx] = entries[:0]
	}

	return rowsScanned, matchedRows, reduceRows, nil
}

func decodeAndReduceColumnTypedColumnDenseInt64SpanStreaming(
	view columnPhysicalScanSnapshotView,
	req ColumnPhysicalQueryRequest,
	plan columnTypedColumnPhysicalQueryPlan,
	inputs []columnTypedColumnPhysicalQueryPartDecodeInput,
	readCache *columnPhysicalAssetReadCache,
	prepareDiagnostics *columnTypedColumnPhysicalQueryPrepareDiagnostics,
) (*columnTypedColumnPhysicalQueryRunner, error) {
	runner := &columnTypedColumnPhysicalQueryRunner{plan: plan}
	shards := make([]denseInt64SpanShard, columnTypedColumnDenseInt64SpanShardCount)
	decodeOpts := columnTypedColumnPhysicalQueryPartDecodeOptions{
		compactDenseInt64SpanPredicateRows: true,
	}

	useParallel := readCache.resourceManager == nil &&
		!readCache.serialPartDecode &&
		typedColumnStringUseTargetedRanges(req.ColumnAssetReadIntegrity) &&
		columnTypedColumnPhysicalQueryPartDecodeWorkers(len(inputs)) >= 2

	var totalRowsScanned int
	var totalMatchedRows int
	var totalReduceRows int

	if useParallel {
		workers := columnTypedColumnPhysicalQueryPartDecodeWorkers(len(inputs))
		if prepareDiagnostics != nil && workers > prepareDiagnostics.WorkerCount {
			prepareDiagnostics.WorkerCount = workers
		}
		workerCaches := make([]columnPhysicalAssetReadCache, workers)
		for workerIdx := range workerCaches {
			workerCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(readCache.rootDir, readCache.namespace, readCache.readIntegrity)
			if err != nil {
				for j := 0; j < workerIdx; j++ {
					_ = workerCaches[j].close()
				}
				return nil, err
			}
			workerCache.operationLocal = readCache.operationLocal
			workerCache.closeError = readCache.closeError
			workerCache.returnViews = false
			workerCache.forceReadAtFallback = readCache.forceReadAtFallback
			workerCache.trustCachedVerifyFileIdentity = readCache.trustCachedVerifyFileIdentity
			workerCaches[workerIdx] = workerCache
		}

		type workerResult struct {
			runnerPartDiag columnTypedColumnPhysicalQueryRunner
			prepDiag       columnTypedColumnPhysicalQueryPrepareDiagnostics
			rowsScanned    int
			matchedRows    int
			reduceRows     int
		}
		workerResults := make([]workerResult, workers)
		jobs := make(chan columnTypedColumnPhysicalQueryPartDecodeInput)
		var wg sync.WaitGroup
		var firstErr error
		var errOnce sync.Once
		setErr := func(err error) {
			if err == nil {
				return
			}
			errOnce.Do(func() {
				firstErr = err
			})
		}

		for workerIdx := range workerCaches {
			wg.Add(1)
			go func(workerIdx int) {
				defer wg.Done()
				cache := &workerCaches[workerIdx]
				defer func() {
					setErr(cache.close())
				}()
				res := &workerResults[workerIdx]
				var rawScratch []byte
				var localSpans []columnPhysicalQuerySpan
				var localSpanSeen []bool
				var shardBufs [columnTypedColumnDenseInt64SpanShardCount][]denseInt64SpanKeyEntry
				for input := range jobs {
					var partDiag columnTypedColumnPhysicalQueryPrepareDiagnostics
					part, scratch, err := decodeColumnTypedColumnPhysicalQueryRunnerPart(view, req, plan, input.typedRef, input.physical, cache, false, true, decodeOpts, rawScratch, &partDiag)
					if err != nil {
						setErr(err)
						continue
					}
					rawScratch = scratch
					rowsScanned, matchedRows, reduceRows, err := reduceDenseInt64SpanPartIntoShards(req, input.outputIdx, part, &localSpans, &localSpanSeen, &shardBufs, shards)
					if err != nil {
						setErr(err)
						continue
					}
					res.runnerPartDiag.addDecodedPartDiagnostics(part)
					res.prepDiag.add(partDiag)
					res.rowsScanned += rowsScanned
					res.matchedRows += matchedRows
					res.reduceRows += reduceRows
				}
			}(workerIdx)
		}
		for _, input := range inputs {
			jobs <- input
		}
		close(jobs)
		wg.Wait()
		if firstErr != nil {
			return nil, firstErr
		}
		var hits uint64
		var misses uint64
		for workerIdx := range workerCaches {
			hits += workerCaches[workerIdx].hits
			misses += workerCaches[workerIdx].misses
			res := &workerResults[workerIdx]
			runner.assetBytes += res.runnerPartDiag.assetBytes
			runner.sections += res.runnerPartDiag.sections
			runner.sectionBytes += res.runnerPartDiag.sectionBytes
			runner.granulesConsidered += res.runnerPartDiag.granulesConsidered
			runner.granulesDecoded += res.runnerPartDiag.granulesDecoded
			runner.granulesSkipped += res.runnerPartDiag.granulesSkipped
			runner.decodedBlocks += res.runnerPartDiag.decodedBlocks
			runner.decodedPayloadBytes += res.runnerPartDiag.decodedPayloadBytes
			runner.denseInt64SpanPredicateBlocksSkipped += res.runnerPartDiag.denseInt64SpanPredicateBlocksSkipped
			runner.sortKeyMarkChecks += res.runnerPartDiag.sortKeyMarkChecks
			runner.sortKeyMarkMatches += res.runnerPartDiag.sortKeyMarkMatches
			runner.sortKeyMarkSkips += res.runnerPartDiag.sortKeyMarkSkips
			runner.sortKeyMarkFallbackReason = mergeColumnPhysicalSortKeyFallbackReason(runner.sortKeyMarkFallbackReason, res.runnerPartDiag.sortKeyMarkFallbackReason)
			if prepareDiagnostics != nil {
				prepareDiagnostics.add(res.prepDiag)
			}
			totalRowsScanned += res.rowsScanned
			totalMatchedRows += res.matchedRows
			totalReduceRows += res.reduceRows
		}
		runner.segmentFileCacheHits = hits
		runner.segmentFileCacheMisses = misses
	} else {
		if prepareDiagnostics != nil && len(inputs) > 0 && prepareDiagnostics.WorkerCount < 1 {
			prepareDiagnostics.WorkerCount = 1
		}
		var rawScratch []byte
		var localSpans []columnPhysicalQuerySpan
		var localSpanSeen []bool
		var shardBufs [columnTypedColumnDenseInt64SpanShardCount][]denseInt64SpanKeyEntry
		for _, input := range inputs {
			part, scratch, err := decodeColumnTypedColumnPhysicalQueryRunnerPart(view, req, plan, input.typedRef, input.physical, readCache, false, true, decodeOpts, rawScratch, prepareDiagnostics)
			runner.segmentFileCacheHits = readCache.hits
			runner.segmentFileCacheMisses = readCache.misses
			if err != nil {
				return nil, err
			}
			rawScratch = scratch
			rowsScanned, matchedRows, reduceRows, err := reduceDenseInt64SpanPartIntoShards(req, input.outputIdx, part, &localSpans, &localSpanSeen, &shardBufs, shards)
			if err != nil {
				return nil, err
			}
			runner.addDecodedPartDiagnostics(part)
			totalRowsScanned += rowsScanned
			totalMatchedRows += matchedRows
			totalReduceRows += reduceRows
		}
	}

	var groups []ColumnPhysicalQueryGroup
	var topKLimit int
	var topKOrder string
	var topKCandidates int
	var shapeNanos int64

	if req.TopK > 0 {
		shapeStart := time.Now()
		groups = make([]ColumnPhysicalQueryGroup, 0, req.TopK)
		for shardIdx := range shards {
			for key, span := range shards[shardIdx].spans {
				if req.SkipEmptyGroupKey && key == "" {
					continue
				}
				topKCandidates++
				insertColumnPhysicalTopKGroup(&groups, ColumnPhysicalQueryGroup{Key: key, Int64: span.max - span.min}, req.TopK, req.TopKOrder)
			}
			shards[shardIdx].spans = nil
		}
		shapeNanos = time.Since(shapeStart).Nanoseconds()
		topKLimit = req.TopK
		topKOrder = string(req.TopKOrder)
	} else {
		totalGroups := 0
		for shardIdx := range shards {
			totalGroups += len(shards[shardIdx].spans)
		}
		groups = make([]ColumnPhysicalQueryGroup, 0, totalGroups)
		for shardIdx := range shards {
			for key, span := range shards[shardIdx].spans {
				if req.SkipEmptyGroupKey && key == "" {
					continue
				}
				groups = append(groups, ColumnPhysicalQueryGroup{Key: key, Int64: span.max - span.min})
			}
			shards[shardIdx].spans = nil
		}
		sortColumnPhysicalQueryGroupsByKey(groups)
	}

	runner.aggregateSummary = &columnTypedColumnPhysicalAggregateSummary{
		groups:                groups,
		rowsScanned:           totalRowsScanned,
		matchedRows:           totalMatchedRows,
		reduceRows:            totalReduceRows,
		denseInt64Span:        true,
		denseInt64SpanReducer: columnTypedColumnDenseInt64SpanReducerLocalMap,
		topKLimit:             topKLimit,
		topKOrder:             topKOrder,
		topKCandidates:        topKCandidates,
		shapeNanos:            shapeNanos,
		alreadyFinalized:      true,
	}
	return runner, nil
}

func decodeAndRunColumnTypedColumnTimeOrderTopKStreaming(
	view columnPhysicalScanSnapshotView,
	req ColumnPhysicalQueryRequest,
	plan columnTypedColumnPhysicalQueryPlan,
	inputs []columnTypedColumnPhysicalQueryPartDecodeInput,
	readCache *columnPhysicalAssetReadCache,
	prepareDiagnostics *columnTypedColumnPhysicalQueryPrepareDiagnostics,
) (*columnTypedColumnPhysicalQueryRunner, bool, error) {
	if readCache == nil {
		return nil, false, errors.New("collections: typed-column part physical query missing read cache")
	}

	metas := make([]columnTypedColumnTimeOrderTopKPartMeta, len(inputs))
	fallback := false
	var metaHits uint64
	var metaMisses uint64

	useParallel := readCache.resourceManager == nil &&
		!readCache.serialPartDecode &&
		columnTypedColumnPhysicalQueryPartDecodeWorkers(len(inputs)) >= 2

	if useParallel {
		workers := columnTypedColumnPhysicalQueryPartDecodeWorkers(len(inputs))
		if prepareDiagnostics != nil && workers > prepareDiagnostics.WorkerCount {
			prepareDiagnostics.WorkerCount = workers
		}
		workerCaches := make([]columnPhysicalAssetReadCache, workers)
		for workerIdx := range workerCaches {
			workerCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(readCache.rootDir, readCache.namespace, readCache.readIntegrity)
			if err != nil {
				for j := 0; j < workerIdx; j++ {
					_ = workerCaches[j].close()
				}
				return nil, false, err
			}
			workerCache.operationLocal = readCache.operationLocal
			workerCache.closeError = readCache.closeError
			workerCache.returnViews = false
			workerCache.forceReadAtFallback = readCache.forceReadAtFallback
			workerCache.trustCachedVerifyFileIdentity = readCache.trustCachedVerifyFileIdentity
			workerCaches[workerIdx] = workerCache
		}

		jobs := make(chan int)
		var wg sync.WaitGroup
		var firstErr error
		var errOnce sync.Once
		var fallbackMu sync.Mutex
		setErr := func(err error) {
			if err == nil {
				return
			}
			errOnce.Do(func() {
				firstErr = err
			})
		}
		markFallback := func() {
			fallbackMu.Lock()
			fallback = true
			fallbackMu.Unlock()
		}

		for workerIdx := range workerCaches {
			wg.Add(1)
			go func(workerIdx int) {
				defer wg.Done()
				cache := &workerCaches[workerIdx]
				defer func() {
					setErr(cache.close())
				}()
				for idx := range jobs {
					var partDiag columnTypedColumnPhysicalQueryPrepareDiagnostics
					meta, rangeOK, err := decodeTypedColumnPhysicalQueryTimeOrderTopKPartMetaFromRanges(plan, req, view.FullConfig.SchemaHash, inputs[idx], cache, &partDiag)
					if err != nil {
						setErr(err)
						continue
					}
					if !rangeOK {
						markFallback()
						continue
					}
					meta.prepareDiagnostics = partDiag
					metas[idx] = meta
				}
			}(workerIdx)
		}
		for idx := range inputs {
			jobs <- idx
		}
		close(jobs)
		wg.Wait()
		if firstErr != nil {
			return nil, false, firstErr
		}
		for workerIdx := range workerCaches {
			metaHits += workerCaches[workerIdx].hits
			metaMisses += workerCaches[workerIdx].misses
		}
	} else {
		if prepareDiagnostics != nil && len(inputs) > 0 && prepareDiagnostics.WorkerCount < 1 {
			prepareDiagnostics.WorkerCount = 1
		}
		for idx := range inputs {
			var partDiag columnTypedColumnPhysicalQueryPrepareDiagnostics
			meta, rangeOK, err := decodeTypedColumnPhysicalQueryTimeOrderTopKPartMetaFromRanges(plan, req, view.FullConfig.SchemaHash, inputs[idx], readCache, &partDiag)
			if err != nil {
				return nil, false, err
			}
			if !rangeOK {
				fallback = true
				break
			}
			meta.prepareDiagnostics = partDiag
			metas[idx] = meta
		}
	}
	if fallback {
		return nil, false, nil
	}

	runner := &columnTypedColumnPhysicalQueryRunner{plan: plan}
	nonEmptyMetas := make([]columnTypedColumnTimeOrderTopKPartMeta, 0, len(metas))
	for _, meta := range metas {
		runner.assetBytes += meta.metaBytes
		runner.sections += meta.sections
		runner.sectionBytes += meta.sectionBytes
		runner.granulesConsidered += meta.granulesConsidered
		runner.sortKeyMarkChecks += meta.sortKeyMarkChecks
		if prepareDiagnostics != nil {
			prepareDiagnostics.add(meta.prepareDiagnostics)
		}
		if meta.hasRows {
			nonEmptyMetas = append(nonEmptyMetas, meta)
		}
	}

	sort.Slice(nonEmptyMetas, func(i, j int) bool {
		if nonEmptyMetas[i].minTime != nonEmptyMetas[j].minTime {
			return nonEmptyMetas[i].minTime < nonEmptyMetas[j].minTime
		}
		return nonEmptyMetas[i].input.outputIdx < nonEmptyMetas[j].input.outputIdx
	})

	minValues := make(map[string]int64, req.TopK+1)
	var topKScratch []ColumnPhysicalQueryGroup
	var heap columnTypedColumnTimeOrderTopKHeap
	iterators := make([]columnTypedColumnTimeOrderTopKIterator, 0, 8)
	openedParts := make([]columnTypedColumnPhysicalQueryPart, 0, 8)

	var doneRowsScanned int
	var doneMatchedRows int
	var doneDecodedGranules int
	var doneDecodedBlocks int
	var doneDecodedBytes uint64
	var doneLazyPayloadBytes int64
	var rawScratch []byte
	decodeOpts := columnTypedColumnPhysicalQueryPartDecodeOptions{
		eagerTimeOrderTopKPayloads: false,
	}

	releaseOpenedPart := func(idx int) {
		it := &iterators[idx]
		doneRowsScanned += it.rowsScanned
		doneMatchedRows += it.matchedRows
		doneDecodedGranules += it.decodedGranules
		doneDecodedBlocks += it.decodedBlocks
		doneDecodedBytes += it.decodedPayloadBytes
		it.rowsScanned = 0
		it.matchedRows = 0
		it.decodedGranules = 0
		it.decodedBlocks = 0
		it.decodedPayloadBytes = 0
		if openedParts[idx].TimeOrderTopK != nil && openedParts[idx].TimeOrderTopK.PayloadLoader != nil {
			doneLazyPayloadBytes += openedParts[idx].TimeOrderTopK.PayloadLoader.bytesRead
		}
		it.part = nil
		openedParts[idx] = columnTypedColumnPhysicalQueryPart{}
	}

	openMetaPart := func(meta columnTypedColumnTimeOrderTopKPartMeta) error {
		var partDiag columnTypedColumnPhysicalQueryPrepareDiagnostics
		part, scratch, err := decodeColumnTypedColumnPhysicalQueryRunnerPart(view, req, plan, meta.input.typedRef, meta.input.physical, readCache, false, true, decodeOpts, rawScratch, &partDiag)
		if err != nil {
			return err
		}
		rawScratch = scratch
		if prepareDiagnostics != nil {
			prepareDiagnostics.add(partDiag)
		}
		runner.assetBytes += part.Bytes
		if part.TimeOrderTopK == nil {
			return fmt.Errorf("collections: time-order topK missing prepared part %d", meta.input.outputIdx)
		}
		iterator, err := newColumnTypedColumnTimeOrderTopKIterator(meta.input.outputIdx, part.TimeOrderTopK, nil)
		if err != nil {
			return err
		}
		if iterator.done {
			doneRowsScanned += iterator.rowsScanned
			doneMatchedRows += iterator.matchedRows
			doneDecodedGranules += iterator.decodedGranules
			doneDecodedBlocks += iterator.decodedBlocks
			doneDecodedBytes += iterator.decodedPayloadBytes
			if part.TimeOrderTopK.PayloadLoader != nil {
				doneLazyPayloadBytes += part.TimeOrderTopK.PayloadLoader.bytesRead
			}
			return nil
		}
		idx := len(iterators)
		iterators = append(iterators, iterator)
		openedParts = append(openedParts, part)
		heap.push(idx, iterators)
		return nil
	}

	haveKth := false
	kthTime := int64(0)
	nextMetaIdx := 0

	for {
		for nextMetaIdx < len(nonEmptyMetas) {
			meta := nonEmptyMetas[nextMetaIdx]
			if haveKth && meta.minTime > kthTime {
				nextMetaIdx = len(nonEmptyMetas)
				break
			}
			if heap.len() != 0 && meta.minTime > iterators[heap.peek()].currentTime {
				break
			}
			if err := openMetaPart(meta); err != nil {
				return nil, false, err
			}
			nextMetaIdx++
		}
		if heap.len() == 0 {
			break
		}
		iteratorIdx := heap.peek()
		if iteratorIdx < 0 {
			break
		}
		if haveKth && iterators[iteratorIdx].currentTime > kthTime {
			break
		}
		iteratorIdx = heap.pop(iterators)
		iterator := &iterators[iteratorIdx]
		group, matched, err := iterator.evaluateCurrent(len(plan.PredicateSpecs) != 0)
		if err != nil {
			return nil, false, err
		}
		if matched {
			if !(req.SkipEmptyGroupKey && group == "") {
				if _, exists := minValues[group]; !exists {
					minValues[group] = iterator.currentTime
					var ok bool
					kthTime, ok, topKScratch = columnTypedColumnTimeOrderTopKKthTime(minValues, req, topKScratch)
					haveKth = ok
				}
			}
		}
		if err := iterator.advance(); err != nil {
			return nil, false, err
		}
		if iterator.done {
			releaseOpenedPart(iteratorIdx)
		} else {
			heap.push(iteratorIdx, iterators)
		}
	}

	for idx := range iterators {
		if iterators[idx].part != nil || openedParts[idx].TimeOrderTopK != nil {
			releaseOpenedPart(idx)
		}
	}

	reduceRows := doneMatchedRows
	if len(plan.PredicateSpecs) == 0 {
		reduceRows = doneRowsScanned
	}
	runner.assetBytes += doneLazyPayloadBytes
	runner.granulesDecoded = doneDecodedGranules
	runner.decodedBlocks = doneDecodedBlocks
	runner.decodedPayloadBytes = doneDecodedBytes
	if runner.granulesConsidered >= doneDecodedGranules {
		runner.granulesSkipped = runner.granulesConsidered - doneDecodedGranules
	} else {
		runner.granulesSkipped = 0
	}
	runner.segmentFileCacheHits = metaHits + readCache.hits
	runner.segmentFileCacheMisses = metaMisses + readCache.misses

	groups := make([]ColumnPhysicalQueryGroup, 0, len(minValues))
	for key, value := range minValues {
		groups = append(groups, ColumnPhysicalQueryGroup{Key: key, Int64: value})
	}
	tmpResult := ColumnPhysicalQueryResult{Groups: groups}
	finalizeColumnPhysicalQueryResultGroups(req, &tmpResult)

	runner.aggregateSummary = &columnTypedColumnPhysicalAggregateSummary{
		groups:           tmpResult.Groups,
		rowsScanned:      doneRowsScanned,
		matchedRows:      doneMatchedRows,
		reduceRows:       reduceRows,
		timeOrderTopK:    true,
		topKLimit:        tmpResult.Diagnostics.TopKLimit,
		topKOrder:        tmpResult.Diagnostics.TopKOrder,
		topKCandidates:   tmpResult.Diagnostics.TopKCandidates,
		shapeNanos:       tmpResult.Diagnostics.ResultShapeNanos,
		alreadyFinalized: true,
	}
	return runner, true, nil
}
