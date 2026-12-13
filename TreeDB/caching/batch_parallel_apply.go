package caching

import (
	"bytes"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/snissn/gomap/TreeDB/batch"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/page"
)

const (
	batchParallelApplyMinEntries      = 1024
	batchParallelApplyMinActiveShards = 4
	batchParallelHashMinEntries       = 2048
	batchParallelApplyMaxWorkers      = 16
	batchParallelStackShardCap        = 64
)

type indexedBatchApplier interface {
	ApplyIndexedBatch(
		entries []batch.Entry,
		idxs []int,
		hashes []uint64,
		hasHashes bool,
		trustedSorted bool,
		borrowValues bool,
		copyValue func([]byte) []byte,
		storeInlinePtrValues bool,
	) (borrowed bool)
}

type batchShardApplyResult struct {
	retainMainMem            memtable.Table
	retainStableViewValueMem memtable.Table
	err                      error
	firstKey                 []byte
	lastKey                  []byte
	entryCount               int
}

func (s *memShard) copyValueToAppendOnlyDirectArena(value []byte) []byte {
	if s == nil || len(value) == 0 {
		return nil
	}
	owned := s.appendOnlyDirectValueArena.alloc(len(value))
	copy(owned, value)
	return owned
}

func (s *memShard) appendOnlyDirectValueCopierFn() func([]byte) []byte {
	if s == nil {
		return nil
	}
	if s.appendOnlyDirectValueCopier == nil {
		s.appendOnlyDirectValueCopier = s.copyValueToAppendOnlyDirectArena
	}
	return s.appendOnlyDirectValueCopier
}

func batchParallelApplyWorkers(activeShards, entryCount int) int {
	if activeShards < batchParallelApplyMinActiveShards || entryCount < batchParallelApplyMinEntries {
		return 1
	}
	procs := runtime.GOMAXPROCS(0)
	if procs <= 1 {
		return 1
	}
	workers := activeShards
	if workers > procs {
		workers = procs
	}
	if workers > batchParallelApplyMaxWorkers {
		workers = batchParallelApplyMaxWorkers
	}
	return workers
}

func batchParallelHashWorkers(shardCount, entryCount int) int {
	if shardCount < batchParallelApplyMinActiveShards || entryCount < batchParallelHashMinEntries {
		return 1
	}
	procs := runtime.GOMAXPROCS(0)
	if procs <= 1 {
		return 1
	}
	workers := entryCount / 1024
	if workers < 2 {
		workers = 2
	}
	if workers > procs {
		workers = procs
	}
	if workers > 8 {
		workers = 8
	}
	return workers
}

// classifyBatchEntriesParallel hashes keys and computes per-shard counts/adds
// across disjoint entry ranges when journal-off non-COW batches are large
// enough to amortize worker fan-out.
func (b *Batch) classifyBatchEntriesParallel(
	shardCount int,
	shardIdxs []int,
	shardHashes []uint64,
	shardCounts []int,
	shardAdds []int64,
) (allDeletes bool, allFullKeyHashes bool, maxPutValLen int, allLegacyRevisions bool) {
	n := len(b.entries)
	workers := batchParallelHashWorkers(shardCount, n)
	if workers <= 1 || shardCount > batchParallelStackShardCap {
		allDeletes = true
		allFullKeyHashes = shardHashes != nil
		maxPutValLen = -1
		allLegacyRevisions = true
		for i := range b.entries {
			op := &b.entries[i]
			if op.Type != batch.OpDelete {
				allDeletes = false
			}
			if op.Type == batch.OpDeleteRange || op.Revision != page.LegacyEntryRevision {
				allLegacyRevisions = false
			}
			idx, h, hasHash := b.db.shardIndexAndKeyHash(op.Key)
			shardIdxs[i] = idx
			if shardHashes != nil {
				if hasHash {
					shardHashes[i] = h
				} else {
					allFullKeyHashes = false
				}
			}
			shardCounts[idx]++
			add := int64(len(op.Key))
			if op.Type == batch.OpPut {
				valLen := len(op.Value)
				add += int64(valLen)
				if valLen > maxPutValLen {
					maxPutValLen = valLen
				}
			}
			shardAdds[idx] += add
		}
		return allDeletes, allFullKeyHashes, maxPutValLen, allLegacyRevisions
	}

	type hashWorkerState struct {
		counts             [batchParallelStackShardCap]int
		adds               [batchParallelStackShardCap]int64
		allDeletes         bool
		allFullKeyHashes   bool
		maxPutValLen       int
		allLegacyRevisions bool
	}
	var states [8]hashWorkerState
	chunk := (n + workers - 1) / workers
	entries := b.entries
	db := b.db
	hasHashes := shardHashes != nil

	runChunk := func(w int) {
		start := w * chunk
		if start >= n {
			states[w].allDeletes = true
			states[w].allFullKeyHashes = hasHashes
			states[w].maxPutValLen = -1
			states[w].allLegacyRevisions = true
			return
		}
		end := start + chunk
		if end > n {
			end = n
		}
		st := &states[w]
		localAllDeletes := true
		localAllFull := hasHashes
		localMaxPut := -1
		localAllLegacy := true
		for i := start; i < end; i++ {
			op := &entries[i]
			if op.Type != batch.OpDelete {
				localAllDeletes = false
			}
			if op.Type == batch.OpDeleteRange || op.Revision != page.LegacyEntryRevision {
				localAllLegacy = false
			}
			idx, h, hasHash := db.shardIndexAndKeyHash(op.Key)
			shardIdxs[i] = idx
			if hasHashes {
				if hasHash {
					shardHashes[i] = h
				} else {
					localAllFull = false
				}
			}
			st.counts[idx]++
			add := int64(len(op.Key))
			if op.Type == batch.OpPut {
				valLen := len(op.Value)
				add += int64(valLen)
				if valLen > localMaxPut {
					localMaxPut = valLen
				}
			}
			st.adds[idx] += add
		}
		st.allDeletes = localAllDeletes
		st.allFullKeyHashes = localAllFull
		st.maxPutValLen = localMaxPut
		st.allLegacyRevisions = localAllLegacy
	}

	var wg sync.WaitGroup
	wg.Add(workers - 1)
	for w := 1; w < workers; w++ {
		workerID := w
		go func() {
			defer wg.Done()
			runChunk(workerID)
		}()
	}
	runChunk(0)
	wg.Wait()

	allDeletes = true
	allFullKeyHashes = hasHashes
	maxPutValLen = -1
	allLegacyRevisions = true
	for w := 0; w < workers; w++ {
		st := &states[w]
		if !st.allDeletes {
			allDeletes = false
		}
		if !st.allFullKeyHashes {
			allFullKeyHashes = false
		}
		if st.maxPutValLen > maxPutValLen {
			maxPutValLen = st.maxPutValLen
		}
		if !st.allLegacyRevisions {
			allLegacyRevisions = false
		}
		for s := 0; s < shardCount; s++ {
			shardCounts[s] += st.counts[s]
			shardAdds[s] += st.adds[s]
		}
	}
	return allDeletes, allFullKeyHashes, maxPutValLen, allLegacyRevisions
}

func (db *DB) noteWriteKeysBatch(entries []batch.Entry) {
	if !db.memtableAdaptive || !db.memtableAdaptiveObserve.Load() || len(entries) == 0 {
		return
	}
	stats := &db.memtableStats
	stats.writes.Add(uint64(len(entries)))
	var seqAdds, overwriteAdds uint64
	stats.lastKeyMu.Lock()
	lastKey := stats.lastKey
	hasLastKey := stats.hasLastKey
	var lastNonEmpty []byte
	lastWasEmpty := false
	for i := range entries {
		key := entries[i].Key
		if len(key) == 0 {
			hasLastKey = false
			lastNonEmpty = nil
			lastWasEmpty = true
			continue
		}
		if hasLastKey {
			if bytes.Equal(lastKey, key) {
				overwriteAdds++
			} else if bytes.Compare(lastKey, key) < 0 {
				seqAdds++
			}
		}
		lastKey = key
		lastNonEmpty = key
		lastWasEmpty = false
		hasLastKey = true
	}
	if lastWasEmpty {
		stats.hasLastKey = false
	} else if lastNonEmpty != nil {
		stats.lastKey = append(stats.lastKey[:0], lastNonEmpty...)
		stats.hasLastKey = true
	}
	stats.lastKeyMu.Unlock()
	if seqAdds > 0 {
		stats.seqWrites.Add(seqAdds)
	}
	if overwriteAdds > 0 {
		stats.overwriteWrites.Add(overwriteAdds)
	}
}

func (b *Batch) applyShardDeleteIdxsLocked(
	shardIdx int,
	idxs []int,
	shardHashes []uint64,
	allFullKeyHashes bool,
	allowBatchArenaBorrow bool,
) batchShardApplyResult {
	var res batchShardApplyResult
	shard := &b.db.mutableShards[shardIdx]
	reserveMemtableEntries(b.db, shard.mem, len(idxs))
	useSteal, stealSuppressedDeferred := cachedBatchWriteUseSteal(b.db, shard.mem)
	useSteal = allowBatchArenaBorrow && useSteal
	if stealSuppressedDeferred && allowBatchArenaBorrow {
		batchArenaStealSuppressedDeferredTotal.Add(1)
		batchArenaStealSuppressedDeferredEntriesTotal.Add(uint64(len(idxs)))
	}
	if useSteal && cachedBatchWriteNeedsBatchArenaRetention(shard.mem) {
		res.retainMainMem = shard.mem
	}
	if b.streamEligible {
		first := b.entries[idxs[0]].Key
		last := first
		for _, entryIdx := range idxs {
			key := b.entries[entryIdx].Key
			last = key
			var keyHash uint64
			if allFullKeyHashes {
				keyHash = shardHashes[entryIdx]
			}
			if err := memtableBatchDeleteWithHash(shard.mem, useSteal, key, b.entries[entryIdx].Revision, keyHash, allFullKeyHashes); err != nil {
				newBytes := shard.mem.Size()
				b.db.noteMutableShardWrittenLocked(shard)
				b.db.mutableBytes.Add(newBytes - shard.bytes)
				shard.bytes = newBytes
				res.err = err
				return res
			}
		}
		shard.rng.add(first)
		if len(idxs) > 1 {
			shard.rng.add(last)
		}
		res.firstKey = first
		res.lastKey = last
		res.entryCount = len(idxs)
	} else {
		for _, entryIdx := range idxs {
			key := b.entries[entryIdx].Key
			var keyHash uint64
			if allFullKeyHashes {
				keyHash = shardHashes[entryIdx]
			}
			if err := memtableBatchDeleteWithHash(shard.mem, useSteal, key, b.entries[entryIdx].Revision, keyHash, allFullKeyHashes); err != nil {
				newBytes := shard.mem.Size()
				b.db.noteMutableShardWrittenLocked(shard)
				b.db.mutableBytes.Add(newBytes - shard.bytes)
				shard.bytes = newBytes
				res.err = err
				return res
			}
			shard.rng.add(key)
		}
	}
	newBytes := shard.mem.Size()
	delta := newBytes - shard.bytes
	shard.bytes = newBytes
	b.db.noteMutableShardWrittenLocked(shard)
	b.db.mutableBytes.Add(delta)
	return res
}

func (b *Batch) applyShardEntriesLocked(
	shardIdx int,
	entries []batch.Entry,
	entryHashes []uint64,
	useEntryHashes bool,
	allowBatchArenaBorrow bool,
	allowStableViewValueBorrow bool,
) batchShardApplyResult {
	var res batchShardApplyResult
	shard := &b.db.mutableShards[shardIdx]
	reserveMemtableEntries(b.db, shard.mem, len(entries))
	useStream := b.streamEligible
	useSteal, stealSuppressedDeferred := cachedBatchWriteUseSteal(b.db, shard.mem)
	useSteal = allowBatchArenaBorrow && useSteal
	if stealSuppressedDeferred && allowBatchArenaBorrow {
		batchArenaStealSuppressedDeferredTotal.Add(1)
		batchArenaStealSuppressedDeferredEntriesTotal.Add(uint64(len(entries)))
	}
	if useSteal && cachedBatchWriteNeedsBatchArenaRetention(shard.mem) {
		res.retainMainMem = shard.mem
	}
	const storeInlinePtrValues = false
	appliedSortedRun := false
	if useStream {
		if useSteal {
			if applier, ok := shard.mem.(memtable.TrustedSortedBatchApplier); ok {
				applier.ApplyStealSortedBatchTrusted(entries, nil)
			} else if applier, ok := shard.mem.(memtable.SortedBatchApplier); ok {
				applier.ApplyStealSortedBatch(entries, nil)
			} else {
				for _, op := range entries {
					if op.Type == batch.OpDelete {
						if err := memtableBatchDelete(shard.mem, true, op.Key, op.Revision); err != nil {
							newBytes := shard.mem.Size()
							b.db.noteMutableShardWrittenLocked(shard)
							b.db.mutableBytes.Add(newBytes - shard.bytes)
							shard.bytes = newBytes
							res.err = err
							return res
						}
					} else {
						memtableBatchSet(shard.mem, true, allowBatchArenaBorrow, storeInlinePtrValues, op)
					}
				}
			}
			appliedSortedRun = true
		} else {
			if allowStableViewValueBorrow {
				if applier, ok := shard.mem.(memtable.CopySortedBatchApplier); ok {
					if borrowed := applier.ApplyCopySortedBatchTrusted(entries, true, storeInlinePtrValues, nil); borrowed {
						res.retainStableViewValueMem = shard.mem
					}
					appliedSortedRun = true
				}
			}
			if !appliedSortedRun && !allowBatchArenaBorrow {
				if applier, ok := shard.mem.(memtable.CopySortedBatchValueCopier); ok {
					applier.ApplyCopySortedBatchWithValueCopierTrusted(entries, shard.appendOnlyDirectValueCopierFn(), storeInlinePtrValues, nil)
					appliedSortedRun = true
				}
			}
			if !appliedSortedRun {
				if applier, ok := shard.mem.(memtable.CopySortedBatchApplier); ok {
					if borrowed := applier.ApplyCopySortedBatchTrusted(entries, allowBatchArenaBorrow, storeInlinePtrValues, nil); borrowed {
						res.retainMainMem = shard.mem
					}
					appliedSortedRun = true
				}
			}
		}
	}
	if !appliedSortedRun {
		_, isValueBorrower := shard.mem.(memtable.ValueBorrower)
		allowValueBorrow := allowBatchArenaBorrow
		canBorrowStable := !allowValueBorrow && allowStableViewValueBorrow && !useSteal
		if canBorrowStable {
			allowValueBorrow = true
		}
		canBorrowMain := allowBatchArenaBorrow && !useSteal
		borrowedMainArena := false
		borrowedStableViewValue := false
		for opIdx, op := range entries {
			var keyHash uint64
			hasHash := useEntryHashes && opIdx < len(entryHashes)
			if hasHash {
				keyHash = entryHashes[opIdx]
			}
			if op.Type == batch.OpDelete {
				if err := memtableBatchDeleteWithHash(shard.mem, useSteal, op.Key, op.Revision, keyHash, hasHash); err != nil {
					if borrowedMainArena {
						res.retainMainMem = shard.mem
					}
					if borrowedStableViewValue {
						res.retainStableViewValueMem = shard.mem
					}
					newBytes := shard.mem.Size()
					b.db.noteMutableShardWrittenLocked(shard)
					b.db.mutableBytes.Add(newBytes - shard.bytes)
					shard.bytes = newBytes
					res.err = err
					return res
				}
			} else {
				if isValueBorrower && !op.IsPtr && len(op.Value) > 0 {
					if canBorrowStable {
						borrowedStableViewValue = true
					}
					if canBorrowMain {
						borrowedMainArena = true
					}
				}
				memtableBatchSetWithHash(shard.mem, useSteal, allowValueBorrow, storeInlinePtrValues, op, keyHash, hasHash)
			}
			if !useStream {
				shard.rng.add(op.Key)
			}
		}
		if borrowedMainArena {
			res.retainMainMem = shard.mem
		}
		if borrowedStableViewValue {
			res.retainStableViewValueMem = shard.mem
		}
	}
	if useStream {
		first := entries[0].Key
		last := entries[len(entries)-1].Key
		shard.rng.add(first)
		if len(entries) > 1 {
			shard.rng.add(last)
		}
		res.firstKey = first
		res.lastKey = last
		res.entryCount = len(entries)
	}
	newBytes := shard.mem.Size()
	delta := newBytes - shard.bytes
	shard.bytes = newBytes
	b.db.noteMutableShardWrittenLocked(shard)
	b.db.mutableBytes.Add(delta)
	return res
}

func (b *Batch) applyShardDeleteIdxSets(
	shardIdxSets [][]int,
	shardHashes []uint64,
	allFullKeyHashes bool,
	allowBatchArenaBorrow bool,
	retainMainMems *[]memtable.Table,
) error {
	var activeStack [batchParallelStackShardCap]int
	activeShards := activeStack[:0]
	if len(shardIdxSets) > len(activeStack) {
		activeShards = make([]int, 0, len(shardIdxSets))
	}
	for i := range shardIdxSets {
		if len(shardIdxSets[i]) > 0 {
			activeShards = append(activeShards, i)
		}
	}
	if len(activeShards) == 0 {
		return nil
	}

	var resultStack [batchParallelStackShardCap]batchShardApplyResult
	var results []batchShardApplyResult
	if len(activeShards) <= len(resultStack) {
		results = resultStack[:len(activeShards)]
	} else {
		results = make([]batchShardApplyResult, len(activeShards))
	}

	// Lock all touched shards in strictly ascending index order so the batch
	// publishes atomically across shards against concurrent point writes and
	// point reads, while still applying disjoint shards in parallel.
	for _, shardIdx := range activeShards {
		b.db.mutableShards[shardIdx].mu.Lock()
	}
	defer func() {
		for i := len(activeShards) - 1; i >= 0; i-- {
			b.db.mutableShards[activeShards[i]].mu.Unlock()
		}
	}()

	workers := batchParallelApplyWorkers(len(activeShards), len(b.entries))
	if workers <= 1 {
		for slot, shardIdx := range activeShards {
			res := b.applyShardDeleteIdxsLocked(shardIdx, shardIdxSets[shardIdx], shardHashes, allFullKeyHashes, allowBatchArenaBorrow)
			results[slot] = res
			if res.retainMainMem != nil {
				*retainMainMems = appendUniqueMemtable(*retainMainMems, res.retainMainMem)
			}
			if res.err != nil {
				return res.err
			}
		}
	} else {
		var nextSlot atomic.Int32
		var wg sync.WaitGroup
		wg.Add(workers - 1)
		runWorker := func() {
			for {
				slot := int(nextSlot.Add(1) - 1)
				if slot >= len(activeShards) {
					return
				}
				shardIdx := activeShards[slot]
				results[slot] = b.applyShardDeleteIdxsLocked(shardIdx, shardIdxSets[shardIdx], shardHashes, allFullKeyHashes, allowBatchArenaBorrow)
			}
		}
		for w := 1; w < workers; w++ {
			go func() {
				defer wg.Done()
				runWorker()
			}()
		}
		runWorker()
		wg.Wait()

		var firstErr error
		for i := range results {
			res := &results[i]
			if res.retainMainMem != nil {
				*retainMainMems = appendUniqueMemtable(*retainMainMems, res.retainMainMem)
			}
			if firstErr == nil && res.err != nil {
				firstErr = res.err
			}
		}
		if firstErr != nil {
			return firstErr
		}
	}

	if b.db.memtableAdaptive && b.db.memtableAdaptiveObserve.Load() {
		if b.streamEligible {
			for i := range results {
				res := &results[i]
				if res.entryCount > 0 {
					b.db.noteWriteSortedRun(res.firstKey, res.lastKey, res.entryCount)
				}
			}
		} else {
			b.db.noteWriteKeysBatch(b.entries)
		}
	}
	return nil
}

func (b *Batch) applyShardEntriesGroups(
	shardEntries [][]batch.Entry,
	shardEntryHashes [][]uint64,
	useEntryHashes bool,
	allowBatchArenaBorrow bool,
	allowStableViewValueBorrow bool,
	retainMainMems *[]memtable.Table,
	retainStableViewValueMems *[]memtable.Table,
) error {
	var activeStack [batchParallelStackShardCap]int
	activeShards := activeStack[:0]
	if len(shardEntries) > len(activeStack) {
		activeShards = make([]int, 0, len(shardEntries))
	}
	for i := range shardEntries {
		if len(shardEntries[i]) > 0 {
			activeShards = append(activeShards, i)
		}
	}
	if len(activeShards) == 0 {
		return nil
	}

	var resultStack [batchParallelStackShardCap]batchShardApplyResult
	var results []batchShardApplyResult
	if len(activeShards) <= len(resultStack) {
		results = resultStack[:len(activeShards)]
	} else {
		results = make([]batchShardApplyResult, len(activeShards))
	}

	// Lock all touched shards in strictly ascending index order so the batch
	// publishes atomically across shards against concurrent point writes and
	// point reads, while still applying disjoint shards in parallel.
	for _, shardIdx := range activeShards {
		b.db.mutableShards[shardIdx].mu.Lock()
	}
	defer func() {
		for i := len(activeShards) - 1; i >= 0; i-- {
			b.db.mutableShards[activeShards[i]].mu.Unlock()
		}
	}()

	workers := batchParallelApplyWorkers(len(activeShards), len(b.entries))
	if workers <= 1 {
		for slot, shardIdx := range activeShards {
			var hashes []uint64
			if useEntryHashes {
				hashes = shardEntryHashes[shardIdx]
			}
			res := b.applyShardEntriesLocked(shardIdx, shardEntries[shardIdx], hashes, useEntryHashes, allowBatchArenaBorrow, allowStableViewValueBorrow)
			results[slot] = res
			if res.retainMainMem != nil {
				*retainMainMems = appendUniqueMemtable(*retainMainMems, res.retainMainMem)
			}
			if res.retainStableViewValueMem != nil {
				*retainStableViewValueMems = appendUniqueMemtable(*retainStableViewValueMems, res.retainStableViewValueMem)
			}
			if res.err != nil {
				return res.err
			}
		}
	} else {
		var nextSlot atomic.Int32
		var wg sync.WaitGroup
		wg.Add(workers - 1)
		runWorker := func() {
			for {
				slot := int(nextSlot.Add(1) - 1)
				if slot >= len(activeShards) {
					return
				}
				shardIdx := activeShards[slot]
				var hashes []uint64
				if useEntryHashes {
					hashes = shardEntryHashes[shardIdx]
				}
				results[slot] = b.applyShardEntriesLocked(shardIdx, shardEntries[shardIdx], hashes, useEntryHashes, allowBatchArenaBorrow, allowStableViewValueBorrow)
			}
		}
		for w := 1; w < workers; w++ {
			go func() {
				defer wg.Done()
				runWorker()
			}()
		}
		runWorker()
		wg.Wait()

		var firstErr error
		for i := range results {
			res := &results[i]
			if res.retainMainMem != nil {
				*retainMainMems = appendUniqueMemtable(*retainMainMems, res.retainMainMem)
			}
			if res.retainStableViewValueMem != nil {
				*retainStableViewValueMems = appendUniqueMemtable(*retainStableViewValueMems, res.retainStableViewValueMem)
			}
			if firstErr == nil && res.err != nil {
				firstErr = res.err
			}
		}
		if firstErr != nil {
			return firstErr
		}
	}

	if b.db.memtableAdaptive && b.db.memtableAdaptiveObserve.Load() {
		if b.streamEligible {
			for i := range results {
				res := &results[i]
				if res.entryCount > 0 {
					b.db.noteWriteSortedRun(res.firstKey, res.lastKey, res.entryCount)
				}
			}
		} else {
			b.db.noteWriteKeysBatch(b.entries)
		}
	}
	return nil
}

// tryApplySmallFlatIndexedBatch applies any small batch (1..128 entries across
// 1..64 shards, sorted or unsorted) using a single-pass O(N) stack-backed
// counting sort into flatIdxs, locking all active shards once in strictly
// ascending order and applying each shard directly without heap-allocating
// per-shard entry slices.
func (b *Batch) tryApplySmallFlatIndexedBatch(
	shardCounts []int,
	shardIdxs []int,
	shardHashes []uint64,
	allFullKeyHashes bool,
	allowBatchArenaBorrow bool,
	allowStableViewValueBorrow bool,
	retainMainMems *[]memtable.Table,
	retainStableViewValueMems *[]memtable.Table,
) (bool, error) {
	if b == nil || b.db == nil || len(b.entries) == 0 || len(b.entries) > batchSelectedSortedShardMaxEntries ||
		len(shardCounts) > batchParallelStackShardCap || len(shardIdxs) < len(b.entries) {
		return false, nil
	}

	var starts [batchParallelStackShardCap]int
	var cursors [batchParallelStackShardCap]int
	var activeStack [batchParallelStackShardCap]int
	var flatIdxs [batchSelectedSortedShardMaxEntries]int

	activeShards := activeStack[:0]
	offset := 0
	for s, count := range shardCounts {
		if count <= 0 {
			continue
		}
		starts[s] = offset
		cursors[s] = offset
		offset += count
		activeShards = append(activeShards, s)
	}
	if offset > len(flatIdxs) {
		return false, nil
	}
	if len(activeShards) == 0 {
		return true, nil
	}
	for i := range b.entries {
		s := shardIdxs[i]
		if s < 0 || s >= len(shardCounts) {
			return false, nil
		}
		pos := cursors[s]
		flatIdxs[pos] = i
		cursors[s] = pos + 1
	}

	// Lock all touched shards once in strictly ascending index order so the batch
	// publishes atomically across shards against concurrent point writes and
	// point reads.
	for _, shardIdx := range activeShards {
		b.db.mutableShards[shardIdx].mu.Lock()
	}
	locked := true
	unlockAll := func() {
		if !locked {
			return
		}
		for i := len(activeShards) - 1; i >= 0; i-- {
			b.db.mutableShards[activeShards[i]].mu.Unlock()
		}
		locked = false
	}
	defer unlockAll()

	useStream := b.streamEligible
	const storeInlinePtrValues = false
	for _, shardIdx := range activeShards {
		idxs := flatIdxs[starts[shardIdx]:cursors[shardIdx]]
		if len(idxs) == 0 {
			continue
		}
		shard := &b.db.mutableShards[shardIdx]
		reserveMemtableEntries(b.db, shard.mem, len(idxs))
		useSteal, stealSuppressedDeferred := cachedBatchWriteUseSteal(b.db, shard.mem)
		useSteal = allowBatchArenaBorrow && useSteal
		if stealSuppressedDeferred && allowBatchArenaBorrow {
			batchArenaStealSuppressedDeferredTotal.Add(1)
			batchArenaStealSuppressedDeferredEntriesTotal.Add(uint64(len(idxs)))
		}
		if useSteal && cachedBatchWriteNeedsBatchArenaRetention(shard.mem) {
			*retainMainMems = appendUniqueMemtable(*retainMainMems, shard.mem)
		}

		appliedFast := false
		if !useSteal {
			if applier, ok := shard.mem.(indexedBatchApplier); ok {
				switch {
				case allowStableViewValueBorrow:
					if borrowed := applier.ApplyIndexedBatch(b.entries, idxs, shardHashes, allFullKeyHashes, useStream, true, nil, storeInlinePtrValues); borrowed {
						*retainStableViewValueMems = appendUniqueMemtable(*retainStableViewValueMems, shard.mem)
					}
				case !allowBatchArenaBorrow:
					applier.ApplyIndexedBatch(b.entries, idxs, shardHashes, allFullKeyHashes, useStream, false, shard.appendOnlyDirectValueCopierFn(), storeInlinePtrValues)
				default:
					if borrowed := applier.ApplyIndexedBatch(b.entries, idxs, shardHashes, allFullKeyHashes, useStream, allowBatchArenaBorrow, nil, storeInlinePtrValues); borrowed {
						*retainMainMems = appendUniqueMemtable(*retainMainMems, shard.mem)
					}
				}
				appliedFast = true
			} else if useStream {
				first := b.entries[idxs[0]].Key
				switch {
				case allowStableViewValueBorrow:
					if applier, ok := shard.mem.(memtable.CopySelectedSortedBatchApplier); ok {
						if borrowed := applier.ApplyCopySelectedSortedBatchTrusted(b.entries, shardIdxs, shardIdx, len(idxs), first, true, storeInlinePtrValues, nil); borrowed {
							*retainStableViewValueMems = appendUniqueMemtable(*retainStableViewValueMems, shard.mem)
						}
						appliedFast = true
					}
				case !allowBatchArenaBorrow:
					if applier, ok := shard.mem.(memtable.CopySelectedSortedBatchValueCopier); ok {
						applier.ApplyCopySelectedSortedBatchWithValueCopierTrusted(b.entries, shardIdxs, shardIdx, len(idxs), first, shard.appendOnlyDirectValueCopierFn(), storeInlinePtrValues, nil)
						appliedFast = true
					}
				default:
					if applier, ok := shard.mem.(memtable.CopySelectedSortedBatchApplier); ok {
						if borrowed := applier.ApplyCopySelectedSortedBatchTrusted(b.entries, shardIdxs, shardIdx, len(idxs), first, allowBatchArenaBorrow, storeInlinePtrValues, nil); borrowed {
							*retainMainMems = appendUniqueMemtable(*retainMainMems, shard.mem)
						}
						appliedFast = true
					}
				}
				if !appliedFast {
					var stackEntries [batchSelectedSortedShardMaxEntries]batch.Entry
					var shardEntries []batch.Entry
					if len(idxs) == len(b.entries) {
						shardEntries = b.entries
					} else {
						shardEntries = stackEntries[:len(idxs)]
						for j, idx := range idxs {
							shardEntries[j] = b.entries[idx]
						}
					}
					if allowStableViewValueBorrow {
						if applier, ok := shard.mem.(memtable.CopySortedBatchApplier); ok {
							if borrowed := applier.ApplyCopySortedBatchTrusted(shardEntries, true, storeInlinePtrValues, nil); borrowed {
								*retainStableViewValueMems = appendUniqueMemtable(*retainStableViewValueMems, shard.mem)
							}
							appliedFast = true
						}
					}
					if !appliedFast && !allowBatchArenaBorrow {
						if applier, ok := shard.mem.(memtable.CopySortedBatchValueCopier); ok {
							applier.ApplyCopySortedBatchWithValueCopierTrusted(shardEntries, shard.appendOnlyDirectValueCopierFn(), storeInlinePtrValues, nil)
							appliedFast = true
						}
					}
					if !appliedFast {
						if applier, ok := shard.mem.(memtable.CopySortedBatchApplier); ok {
							if borrowed := applier.ApplyCopySortedBatchTrusted(shardEntries, allowBatchArenaBorrow, storeInlinePtrValues, nil); borrowed {
								*retainMainMems = appendUniqueMemtable(*retainMainMems, shard.mem)
							}
							appliedFast = true
						}
					}
				}
			}
			if appliedFast {
				if useStream {
					first := b.entries[idxs[0]].Key
					shard.rng.add(first)
					if len(idxs) > 1 {
						shard.rng.add(b.entries[idxs[len(idxs)-1]].Key)
					}
				} else {
					for _, idx := range idxs {
						shard.rng.add(b.entries[idx].Key)
					}
				}
			}
		}

		if !appliedFast {
			_, isValueBorrower := shard.mem.(memtable.ValueBorrower)
			allowValueBorrow := allowBatchArenaBorrow
			canBorrowStable := !allowValueBorrow && allowStableViewValueBorrow && !useSteal
			if canBorrowStable {
				allowValueBorrow = true
			}
			canBorrowMain := allowBatchArenaBorrow && !useSteal
			borrowedMainArena := false
			borrowedStableViewValue := false
			for _, entryIdx := range idxs {
				op := b.entries[entryIdx]
				var keyHash uint64
				hasHash := allFullKeyHashes && entryIdx < len(shardHashes)
				if hasHash {
					keyHash = shardHashes[entryIdx]
				}
				if op.Type == batch.OpDelete {
					if err := memtableBatchDeleteWithHash(shard.mem, useSteal, op.Key, op.Revision, keyHash, hasHash); err != nil {
						if borrowedMainArena {
							*retainMainMems = appendUniqueMemtable(*retainMainMems, shard.mem)
						}
						if borrowedStableViewValue {
							*retainStableViewValueMems = appendUniqueMemtable(*retainStableViewValueMems, shard.mem)
						}
						newBytes := shard.mem.Size()
						b.db.noteMutableShardWrittenLocked(shard)
						b.db.mutableBytes.Add(newBytes - shard.bytes)
						shard.bytes = newBytes
						return true, err
					}
				} else {
					if isValueBorrower && !op.IsPtr && len(op.Value) > 0 {
						if canBorrowStable {
							borrowedStableViewValue = true
						}
						if canBorrowMain {
							borrowedMainArena = true
						}
					}
					memtableBatchSetWithHash(shard.mem, useSteal, allowValueBorrow, storeInlinePtrValues, op, keyHash, hasHash)
				}
				if !useStream {
					shard.rng.add(op.Key)
				}
			}
			if borrowedMainArena {
				*retainMainMems = appendUniqueMemtable(*retainMainMems, shard.mem)
			}
			if borrowedStableViewValue {
				*retainStableViewValueMems = appendUniqueMemtable(*retainStableViewValueMems, shard.mem)
			}
			if useStream {
				first := b.entries[idxs[0]].Key
				shard.rng.add(first)
				if len(idxs) > 1 {
					shard.rng.add(b.entries[idxs[len(idxs)-1]].Key)
				}
			}
		}

		newBytes := shard.mem.Size()
		delta := newBytes - shard.bytes
		shard.bytes = newBytes
		b.db.noteMutableShardWrittenLocked(shard)
		b.db.mutableBytes.Add(delta)
	}

	unlockAll()

	if b.db.memtableAdaptive && b.db.memtableAdaptiveObserve.Load() {
		if useStream {
			for _, shardIdx := range activeShards {
				idxs := flatIdxs[starts[shardIdx]:cursors[shardIdx]]
				if len(idxs) > 0 {
					b.db.noteWriteSortedRun(b.entries[idxs[0]].Key, b.entries[idxs[len(idxs)-1]].Key, len(idxs))
				}
			}
		} else {
			b.db.noteWriteKeysBatch(b.entries)
		}
	}
	return true, nil
}
