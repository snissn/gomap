package db

import (
	"context"
	"errors"
	"runtime"
	"sync"

	batchpkg "github.com/snissn/gomap/TreeDB/batch"
	"github.com/snissn/gomap/TreeDB/internal/adaptive"
	"github.com/snissn/gomap/TreeDB/internal/bulk"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/tree"
)

const nativeOrderedRootMaxLeafLanes = 16

func nativeOrderedRootLeafLaneLimit() int {
	return min(max(1, runtime.GOMAXPROCS(0)), nativeOrderedRootMaxLeafLanes)
}

type nativeLeafLaneSlotPool struct {
	mu    sync.Mutex
	inUse []int
}

var nativeOrderedRootLeafLaneSlots nativeLeafLaneSlotPool

func (p *nativeLeafLaneSlotPool) acquire(maxSlots int) (laneIdx int, tracked bool) {
	if maxSlots <= 1 {
		return 0, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.inUse) < maxSlots {
		grown := make([]int, maxSlots)
		copy(grown, p.inUse)
		p.inUse = grown
	}
	bestIdx := 0
	bestCount := p.inUse[0]
	if bestCount > 0 {
		for i := 1; i < maxSlots; i++ {
			if p.inUse[i] < bestCount {
				bestIdx = i
				bestCount = p.inUse[i]
				if bestCount == 0 {
					break
				}
			}
		}
	}
	p.inUse[bestIdx]++
	return bestIdx, true
}

func (p *nativeLeafLaneSlotPool) release(laneIdx int, tracked bool) {
	if !tracked || laneIdx < 0 {
		return
	}
	p.mu.Lock()
	if laneIdx < len(p.inUse) && p.inUse[laneIdx] > 0 {
		p.inUse[laneIdx]--
	}
	p.mu.Unlock()
}

func leafPageLogSupportsConcurrentNativeOrderedRootBuilds(log bulk.LeafPageAppender) bool {
	if log == nil {
		return false
	}
	concurrent, ok := log.(LeafPageConcurrentAppendLog)
	if !ok || !concurrent.ConcurrentLeafPageAppends() {
		return false
	}
	if _, hasRecLen := log.(leafPageLogRecordLengthProvider); hasRecLen {
		return false
	}
	if wrapped, ok := log.(*leafPageLogWithRecordLengthHints); ok {
		if wrapped.inner == nil {
			return false
		}
		if _, hasRecLen := wrapped.inner.(leafPageLogRecordLengthProvider); hasRecLen {
			return false
		}
	}
	return true
}

func selectNativeOrderedRootLeafPageLog(db *DB, base bulk.LeafPageAppender, workerIndex int, skipReadCache bool) bulk.LeafPageAppender {
	if base == nil {
		return nil
	}
	selected := base
	if provider, ok := selected.(LeafPageLogLaneProvider); ok {
		if lane, ok := provider.LeafPageLogLane(workerIndex); ok && lane != nil {
			selected = lane
		}
	}
	if skipReadCache && db != nil && db.nativeSemanticActive.Load() {
		if hintLog, ok := selected.(*leafPageLogWithRecordLengthHints); ok {
			selected = hintLog.withoutReadCache()
		}
	}
	return selected
}

// MarkNativeSemanticBuildRecoveryRequired fences the original backend before
// abandoning a failed materialization of an already installed logical plan.
// Original native/group owners retain their own failure custody; these atomic
// flags neither destroy resources nor invoke callbacks under build locks.
func (group *RootPublicationBuildGroup) MarkNativeSemanticBuildRecoveryRequired() {
	group.db.MarkNativeSemanticRecoveryRequired()
}

// MarkNativeSemanticRecoveryRequired fences all publication on this original
// backend after accepted native materialization or handoff failure. The original
// sparse Work retains the exact failure resources and accounting authority.
func (db *DB) MarkNativeSemanticRecoveryRequired() {
	db.publicationPoisoned.Store(true)
	db.MarkCommandWALRecoveryRequired()
}

// SupportsConcurrentNativeOrderedRootBuilds reports whether independent
// non-system native ordered root builds in this group may execute concurrently
// across worker goroutines.
func (group *RootPublicationBuildGroup) SupportsConcurrentNativeOrderedRootBuilds() bool {
	if group == nil {
		return false
	}
	group.mu.Lock()
	defer group.mu.Unlock()
	return group.supportsConcurrentNativeOrderedRootBuildsLocked()
}

func (group *RootPublicationBuildGroup) supportsConcurrentNativeOrderedRootBuildsLocked() bool {
	if group == nil || group.db == nil || group.closed || group.failed || !group.writeLocked || !group.durablePublishLocked || group.tracker == nil {
		return false
	}
	if durabilitycut.Enabled() {
		return false
	}
	if group.db.indexOuterLeavesInValueLog {
		return leafPageLogSupportsConcurrentNativeOrderedRootBuilds(group.db.leafPageLog)
	}
	if group.db.leafPageLog != nil && !leafPageLogSupportsConcurrentNativeOrderedRootBuilds(group.db.leafPageLog) {
		return false
	}
	return true
}

func (group *RootPublicationBuildGroup) supportsConcurrentNativeOrderedRootBuildsForOptionsLocked(opts orderedRootPublishOptions) bool {
	if durabilitycut.Enabled() {
		return false
	}
	if opts.outerLeavesInValueLog {
		return leafPageLogSupportsConcurrentNativeOrderedRootBuilds(opts.leafPageLog)
	}
	return true
}

func (group *RootPublicationBuildGroup) markFailed() {
	if group == nil {
		return
	}
	group.mu.Lock()
	group.failed = true
	group.mu.Unlock()
}

func (group *RootPublicationBuildGroup) pinValueLogSegmentConcurrent(fileID uint32) error {
	group.mu.Lock()
	defer group.mu.Unlock()
	if group.db == nil || group.closed || group.failed || !group.writeLocked || !group.durablePublishLocked || group.tracker == nil {
		return ErrNativeSemanticUnsupported
	}
	group.pinValueLogSegmentLocked(fileID)
	return nil
}

// BuildNativeOrderedRoot builds a captured native projection within the SAME
// physical build group as raw effects. Input owns its immutable base root and
// bounded delta; this never samples a live collection catalog or publishes.
func (group *RootPublicationBuildGroup) BuildNativeOrderedRoot(input OrderedRootDeltaBatchPublishInput) (uint64, error) {
	if group == nil {
		return 0, errors.New("invalid captured native root build")
	}
	group.mu.Lock()
	if group.db == nil || group.closed || group.failed || !group.writeLocked || !group.durablePublishLocked || group.tracker == nil || input.Delta == nil {
		group.mu.Unlock()
		return 0, errors.New("invalid captured native root build")
	}
	opts, err := group.db.orderedRootPublishOptionsForPolicy(input.StoragePolicy)
	if err != nil {
		group.mu.Unlock()
		return 0, err
	}
	if !group.supportsConcurrentNativeOrderedRootBuildsForOptionsLocked(opts) {
		defer group.mu.Unlock()
		return group.buildNativeOrderedRootLocked(input, false)
	}
	// Pin submitted pointers before releasing group.mu and starting fallible
	// physical construction. Oversized values promoted below are pinned inside
	// appendNativeValueLogValuesConcurrent's protect callback.
	if input.Delta.HasValueLogPointers() {
		for _, entry := range input.Delta.OrderedEntries() {
			if entry.Type == batchpkg.OpPut && entry.IsPtr && page.IsValueLogFileID(entry.ValuePtr.FileID) {
				group.pinValueLogSegmentLocked(entry.ValuePtr.FileID)
			}
		}
	}
	group.pinBatchValueLogSegmentsLocked(input.Delta)
	db := group.db
	idx := group.idx
	tracker := group.tracker
	baseSeq := group.baseSeq
	collectRefDelta := db.shouldCollectValueLogRefDelta(baseSeq)
	active := group.activeConcurrentNativeBuilds.Add(1)
	group.mu.Unlock()
	defer group.activeConcurrentNativeBuilds.Add(-1)

	if !input.Delta.IsEmpty() {
		if err := promoteOversizedNativeDeltaEntriesWithAppender(db, input.Delta, input.CheckInlineThreshold, group.appendNativeValueLogValuesConcurrent); err != nil {
			group.markFailed()
			return 0, err
		}
	}
	if opts.outerLeavesInValueLog {
		laneIdx, tracked := nativeOrderedRootLeafLaneSlots.acquire(nativeOrderedRootLeafLaneLimit())
		defer nativeOrderedRootLeafLaneSlots.release(laneIdx, tracked)
		opts.leafPageLog = selectNativeOrderedRootLeafPageLog(db, opts.leafPageLog, laneIdx, true)
	}
	if input.SerialApply || active > 1 || group.activeConcurrentNativeBuilds.Load() > 1 {
		opts.serialApply = true
	}
	// Native roots use the existing ordered-root DATA builder. PRIMARY private
	// construction belongs only to the group's raw user-root path.
	root, retired, metrics, result, err := db.publishOrderedRootDeltaBatchWithAllocatorResult(idx, input.BaseRoot, input.Delta, opts, tracker, tracker, input.IncludeDeletedOnColdBuild, collectRefDelta)
	if err != nil {
		group.markFailed()
		return 0, err
	}
	delta, err := db.buildAppliedOrderedRootDeltaBatchValueLogRefDeltaWithOuterLeaves(idx, baseSeq, input, orderedRootDeltaBatchGroupApplyResult{rootID: root, retired: retired, metrics: metrics, applyResult: result}, opts.outerLeavesInValueLog)
	if err != nil {
		group.markFailed()
		return 0, err
	}

	group.mu.Lock()
	defer group.mu.Unlock()
	if group.closed || group.failed {
		releaseValueLogRefDelta(delta)
		return 0, errors.New("invalid captured native root build")
	}
	group.commitNativeOrderedRootLocked(input, root, retired, metrics, delta, collectRefDelta)
	return root, nil
}

// BuildNativeOrderedRootColdScan builds a cold (BaseRoot == 0) native ordered
// root directly from a push-based sorted entry scan, avoiding intermediate
// batch.Batch materialization.
func (group *RootPublicationBuildGroup) BuildNativeOrderedRootColdScan(input OrderedRootColdScanPublishInput) (uint64, error) {
	if group == nil {
		return 0, errors.New("invalid captured native root cold build")
	}
	group.mu.Lock()
	if group.db == nil || group.closed || group.failed || !group.writeLocked || !group.durablePublishLocked || group.tracker == nil || input.Scan == nil {
		group.mu.Unlock()
		return 0, errors.New("invalid captured native root cold build")
	}
	if input.EntryCount <= 0 {
		group.mu.Unlock()
		return 0, nil
	}
	opts, err := group.db.orderedRootPublishOptionsForPolicy(input.StoragePolicy)
	if err != nil {
		group.mu.Unlock()
		return 0, err
	}
	if opts.outerLeavesInValueLog && opts.leafPageLog == nil {
		group.mu.Unlock()
		return 0, errors.New("ordered root value-log leaf storage requires a leaf page log")
	}
	db := group.db
	idx := group.idx
	tracker := group.tracker
	baseSeq := group.baseSeq
	concurrent := group.supportsConcurrentNativeOrderedRootBuildsForOptionsLocked(opts)
	if concurrent {
		group.mu.Unlock()
	} else {
		defer group.mu.Unlock()
	}

	db.observeOrderedRootSpanNativeEligibility(db.orderedRootSpanNativeEligibility(orderedRootSpanNativeEligibilityRequest{
		Route:          OrderedRootSpanNativeRouteOverlayColdBuild,
		Context:        "ordered-root cold scan build",
		DeltaOps:       input.EntryCount,
		ForceColdBuild: true,
	}))
	var leafPageLog bulk.LeafPageAppender
	if opts.outerLeavesInValueLog {
		// Native COW readers strictly require CRC-verified read-cache entries
		// with COW shape certificates and cannot reuse unverified write-side
		// cache copies. Skipping write-side cache population during cold native
		// builds avoids 4 KiB memmoves and slab churn while keeping dependency
		// cuts and leaf-generation record-length accounting intact.
		if concurrent {
			laneIdx, tracked := nativeOrderedRootLeafLaneSlots.acquire(nativeOrderedRootLeafLaneLimit())
			defer nativeOrderedRootLeafLaneSlots.release(laneIdx, tracked)
			leafPageLog = selectNativeOrderedRootLeafPageLog(db, opts.leafPageLog, laneIdx, true)
		} else if hintLog, ok := opts.leafPageLog.(*leafPageLogWithRecordLengthHints); ok && db.nativeSemanticActive.Load() {
			leafPageLog = hintLog.withoutReadCache()
		} else {
			leafPageLog = opts.leafPageLog
		}
	}
	collectRefDelta := opts.outerLeavesInValueLog || db.shouldCollectValueLogRefDelta(baseSeq)
	var refDelta *valueLogRefDelta
	if collectRefDelta {
		refDelta = newValueLogRefDelta()
		refDelta.allowEmptyDependencyReuse = true
		refDelta.outerLeafDependencyReuse = opts.outerLeavesInValueLog
		refDelta.requiresCandidateProjection = false
	}
	appendValues := group.appendNativeValueLogValuesLocked
	pinSegment := func(fileID uint32) error {
		group.pinValueLogSegmentLocked(fileID)
		return nil
	}
	if concurrent {
		appendValues = group.appendNativeValueLogValuesConcurrent
		pinSegment = group.pinValueLogSegmentConcurrent
	}
	baseInlineThreshold := db.InlineThreshold()
	domainInlineThresholds := db.valueLogDomainThresholds
	hasDomainInlineThresholds := len(domainInlineThresholds) > 0
	const maxInlineBase = page.PageSize - node.NodeHeaderSize - node.DirectoryEntrySize - 7 - page.EntryRevisionSize
	const (
		coldScanVlogBatchMaxRecords = 2048
		coldScanVlogBatchMaxBytes   = 2 << 20
	)
	type coldScanPendingEntry struct {
		key       []byte
		val       []byte
		ptr       page.ValuePtr
		flags     byte
		rev       page.EntryRevision
		needsVlog bool
	}
	type coldScanReadyBatch struct {
		entries   []coldScanPendingEntry
		vlogVals  [][]byte
		vlogBytes int
		arena     []byte
		ptrs      []page.ValuePtr
		appendErr error
		done      chan struct{}
	}
	pipelined := input.EntryCount >= 4096 && input.CheckInlineThreshold && input.ImmutableSlices && !durabilitycut.Enabled()
	root, err := bulk.BuildWithScan(func(emit bulk.EntryEmitter) error {
		var emptyBytes [0]byte
		if pipelined {
			// 3-stage ordered FIFO pipeline:
			// 1) Scanner clones entries into a reusable per-batch arena (safe even
			//    if Scan overwrites its backing buffer in defer on return)
			// 2) Up to 4 batches run appendValues concurrently when concurrent==true
			// 3) Consumer drains slots in strict FIFO order, updates refDelta on one
			//    goroutine (zero lock), and emits sorted entries into bulk.BuildWithScan.
			bufCount := 2
			parallelAppend := concurrent && runtime.GOMAXPROCS(0) > 1
			if parallelAppend {
				bufCount = 4
			}
			bufs := make([]coldScanReadyBatch, bufCount)
			freeCh := make(chan *coldScanReadyBatch, bufCount)
			orderedCh := make(chan *coldScanReadyBatch, bufCount)
			stopCh := make(chan struct{})
			producerDone := make(chan struct{})
			for i := range bufs {
				bufs[i].entries = make([]coldScanPendingEntry, 0, coldScanVlogBatchMaxRecords)
				freeCh <- &bufs[i]
			}
			var producerErr error
			var appendWG sync.WaitGroup
			go func() {
				defer close(producerDone)
				defer func() {
					appendWG.Wait()
					close(orderedCh)
				}()
				var cur *coldScanReadyBatch
				select {
				case cur = <-freeCh:
				case <-stopCh:
					return
				}
				cloneIntoArena := func(src []byte) []byte {
					if len(src) == 0 {
						return emptyBytes[:]
					}
					if input.ImmutableForBuild {
						return src
					}
					off := len(cur.arena)
					cur.arena = append(cur.arena, src...)
					return cur.arena[off:len(cur.arena):len(cur.arena)]
				}
				flushBatch := func() bool {
					if cur == nil || len(cur.entries) == 0 {
						return true
					}
					batch := cur
					cur = nil
					batch.ptrs = nil
					batch.appendErr = nil
					if len(batch.vlogVals) > 0 {
						if parallelAppend {
							done := make(chan struct{})
							batch.done = done
							appendWG.Add(1)
							go func(b *coldScanReadyBatch, ch chan struct{}) {
								defer appendWG.Done()
								defer close(ch)
								b.ptrs, b.appendErr = appendValues(b.vlogVals)
							}(batch, done)
						} else {
							batch.done = nil
							batch.ptrs, batch.appendErr = appendValues(batch.vlogVals)
						}
					} else {
						batch.done = nil
					}
					select {
					case orderedCh <- batch:
					case <-stopCh:
						return false
					}
					select {
					case cur = <-freeCh:
						cur.entries = cur.entries[:0]
						cur.vlogVals = cur.vlogVals[:0]
						cur.vlogBytes = 0
						cur.arena = cur.arena[:0]
						cur.ptrs = nil
						cur.appendErr = nil
						cur.done = nil
						return true
					case <-stopCh:
						return false
					}
				}
				errStopped := errors.New("cold scan consumer stopped")
				scanErr := input.Scan(func(key, val []byte, ptr page.ValuePtr, flags byte, rev page.EntryRevision) error {
					if len(key) == 0 {
						key = emptyBytes[:]
					}
					if flags&node.FlagPointer != 0 {
						if !page.IsValueLogFileID(ptr.FileID) {
							return ErrNativeSemanticUnsupported
						}
						if !concurrent {
							if pinErr := pinSegment(ptr.FileID); pinErr != nil {
								return pinErr
							}
						}
						cur.entries = append(cur.entries, coldScanPendingEntry{
							key:   cloneIntoArena(key),
							ptr:   ptr,
							flags: node.FlagPointer,
							rev:   rev,
						})
						if len(cur.entries) >= coldScanVlogBatchMaxRecords {
							if !flushBatch() {
								return errStopped
							}
						}
						return nil
					}
					if len(val) == 0 {
						val = emptyBytes[:]
					}
					threshold := max(0, maxInlineBase-len(key))
					inlineLimit := baseInlineThreshold
					if hasDomainInlineThresholds {
						inlineLimit = ResolveInlineThresholdForKey(baseInlineThreshold, key, domainInlineThresholds)
					}
					if inlineLimit < threshold {
						threshold = inlineLimit
					}
					if len(val) > threshold {
						if len(cur.vlogVals) > 0 && cur.vlogBytes+len(val) > coldScanVlogBatchMaxBytes {
							if !flushBatch() {
								return errStopped
							}
						}
						cur.entries = append(cur.entries, coldScanPendingEntry{
							key:       cloneIntoArena(key),
							rev:       rev,
							needsVlog: true,
						})
						vlogVal := val
						if parallelAppend {
							vlogVal = cloneIntoArena(val)
						}
						cur.vlogVals = append(cur.vlogVals, vlogVal)
						cur.vlogBytes += len(val)
						if len(cur.entries) >= coldScanVlogBatchMaxRecords || cur.vlogBytes >= coldScanVlogBatchMaxBytes {
							if !flushBatch() {
								return errStopped
							}
						}
						return nil
					}
					cur.entries = append(cur.entries, coldScanPendingEntry{
						key:   cloneIntoArena(key),
						val:   cloneIntoArena(val),
						flags: node.FlagInline,
						rev:   rev,
					})
					if len(cur.entries) >= coldScanVlogBatchMaxRecords {
						if !flushBatch() {
							return errStopped
						}
					}
					return nil
				})
				if scanErr != nil {
					if scanErr != errStopped && producerErr == nil {
						producerErr = scanErr
					}
					return
				}
				flushBatch()
			}()

			var emitErr error
			var appendFailure error
			stopClosed := false
			stopProducer := func() {
				if !stopClosed {
					close(stopCh)
					stopClosed = true
				}
			}
			for batch := range orderedCh {
				if batch.done != nil {
					<-batch.done
				}
				if batch.appendErr != nil && emitErr != nil && appendFailure == nil {
					appendFailure = batch.appendErr
				}
				if emitErr == nil {
					if batch.appendErr != nil {
						emitErr = batch.appendErr
						stopProducer()
					} else {
						vlogIdx := 0
						for i := range batch.entries {
							e := &batch.entries[i]
							if e.needsVlog {
								ptr := batch.ptrs[vlogIdx]
								vlogIdx++
								if refDelta != nil {
									refDelta.add(ptr.FileID, 1)
								}
								emitErr = emit(e.key, nil, ptr, node.FlagPointer, e.rev)
							} else if e.flags&node.FlagPointer != 0 {
								if concurrent {
									if pinErr := pinSegment(e.ptr.FileID); pinErr != nil {
										emitErr = pinErr
									}
								}
								if emitErr == nil {
									if refDelta != nil {
										refDelta.add(e.ptr.FileID, 1)
									}
									emitErr = emit(e.key, nil, e.ptr, node.FlagPointer, e.rev)
								}
							} else {
								emitErr = emit(e.key, e.val, page.ValuePtr{}, node.FlagInline, e.rev)
							}
							if emitErr != nil {
								stopProducer()
								break
							}
						}
					}
				}
				clear(batch.entries)
				batch.entries = batch.entries[:0]
				clear(batch.vlogVals)
				batch.vlogVals = batch.vlogVals[:0]
				batch.ptrs = nil
				batch.appendErr = nil
				batch.done = nil
				freeCh <- batch
			}
			<-producerDone
			if appendFailure != nil {
				return errors.Join(emitErr, appendFailure)
			}
			if emitErr != nil {
				return emitErr
			}
			return producerErr
		}
		var (
			pending          []coldScanPendingEntry
			pendingVlogVals  [][]byte
			pendingVlogBytes int
			pendingArena     []byte
		)
		clonePending := func(src []byte) []byte {
			if input.ImmutableSlices || len(src) == 0 {
				return src
			}
			start := len(pendingArena)
			pendingArena = append(pendingArena, src...)
			return pendingArena[start:len(pendingArena):len(pendingArena)]
		}
		flushPending := func() error {
			if len(pending) == 0 {
				return nil
			}
			var ptrs []page.ValuePtr
			if len(pendingVlogVals) > 0 {
				var appendErr error
				ptrs, appendErr = appendValues(pendingVlogVals)
				if appendErr != nil {
					clear(pending)
					clear(pendingVlogVals)
					pending = pending[:0]
					pendingVlogVals = pendingVlogVals[:0]
					pendingVlogBytes = 0
					pendingArena = pendingArena[:0]
					return appendErr
				}
			}
			vlogIdx := 0
			var emitErr error
			for i := range pending {
				entry := &pending[i]
				if entry.needsVlog {
					ptr := ptrs[vlogIdx]
					vlogIdx++
					if refDelta != nil {
						refDelta.add(ptr.FileID, 1)
					}
					if emitErr = emit(entry.key, nil, ptr, node.FlagPointer, entry.rev); emitErr != nil {
						break
					}
					continue
				}
				if entry.flags&node.FlagPointer != 0 {
					if emitErr = emit(entry.key, nil, entry.ptr, node.FlagPointer, entry.rev); emitErr != nil {
						break
					}
					continue
				}
				if emitErr = emit(entry.key, entry.val, page.ValuePtr{}, node.FlagInline, entry.rev); emitErr != nil {
					break
				}
			}
			clear(pending)
			clear(pendingVlogVals)
			pending = pending[:0]
			pendingVlogVals = pendingVlogVals[:0]
			pendingVlogBytes = 0
			pendingArena = pendingArena[:0]
			return emitErr
		}
		scanErr := input.Scan(func(key, val []byte, ptr page.ValuePtr, flags byte, rev page.EntryRevision) error {
			if len(key) == 0 {
				key = emptyBytes[:]
			}
			if flags&node.FlagPointer != 0 {
				if !page.IsValueLogFileID(ptr.FileID) {
					return ErrNativeSemanticUnsupported
				}
				if pinErr := pinSegment(ptr.FileID); pinErr != nil {
					return pinErr
				}
				if refDelta != nil {
					refDelta.add(ptr.FileID, 1)
				}
				if len(pending) == 0 {
					return emit(key, nil, ptr, node.FlagPointer, rev)
				}
				pending = append(pending, coldScanPendingEntry{
					key:   clonePending(key),
					ptr:   ptr,
					flags: node.FlagPointer,
					rev:   rev,
				})
				if len(pending) >= coldScanVlogBatchMaxRecords {
					return flushPending()
				}
				return nil
			}
			if len(val) == 0 {
				val = emptyBytes[:]
			}
			threshold := max(0, maxInlineBase-len(key))
			if input.CheckInlineThreshold {
				inlineLimit := baseInlineThreshold
				if hasDomainInlineThresholds {
					inlineLimit = ResolveInlineThresholdForKey(baseInlineThreshold, key, domainInlineThresholds)
				}
				if inlineLimit < threshold {
					threshold = inlineLimit
				}
			}
			if len(val) > threshold {
				if len(pending) == 0 && len(val) >= coldScanVlogBatchMaxBytes {
					var single [1][]byte
					single[0] = val
					ptrs, appendErr := appendValues(single[:])
					if appendErr != nil {
						return appendErr
					}
					ptr = ptrs[0]
					if refDelta != nil {
						refDelta.add(ptr.FileID, 1)
					}
					return emit(key, nil, ptr, node.FlagPointer, rev)
				}
				if len(pendingVlogVals) > 0 && pendingVlogBytes+len(val) > coldScanVlogBatchMaxBytes {
					if err := flushPending(); err != nil {
						return err
					}
					if len(val) >= coldScanVlogBatchMaxBytes {
						var single [1][]byte
						single[0] = val
						ptrs, appendErr := appendValues(single[:])
						if appendErr != nil {
							return appendErr
						}
						ptr = ptrs[0]
						if refDelta != nil {
							refDelta.add(ptr.FileID, 1)
						}
						return emit(key, nil, ptr, node.FlagPointer, rev)
					}
				}
				valCopy := clonePending(val)
				pending = append(pending, coldScanPendingEntry{
					key:       clonePending(key),
					rev:       rev,
					needsVlog: true,
				})
				pendingVlogVals = append(pendingVlogVals, valCopy)
				pendingVlogBytes += len(valCopy)
				if len(pending) >= coldScanVlogBatchMaxRecords || pendingVlogBytes >= coldScanVlogBatchMaxBytes {
					return flushPending()
				}
				return nil
			}
			if len(pending) == 0 {
				return emit(key, val, page.ValuePtr{}, node.FlagInline, rev)
			}
			pending = append(pending, coldScanPendingEntry{
				key:   clonePending(key),
				val:   clonePending(val),
				flags: node.FlagInline,
				rev:   rev,
			})
			if len(pending) >= coldScanVlogBatchMaxRecords {
				return flushPending()
			}
			return nil
		})
		if scanErr != nil {
			clear(pending)
			clear(pendingVlogVals)
			return scanErr
		}
		return flushPending()
	}, tracker, idx.pager, bulk.BuildOptions{
		LeafPrefixCompression:     opts.leafPrefixCompression,
		LeafColumnar:              opts.leafColumnar,
		PackedValuePtr:            opts.packedValuePtr,
		InternalBaseDelta:         opts.internalBaseDelta && !opts.outerLeavesInValueLog,
		InternalPrefixCompression: opts.internalPrefixCompression,
		InternalCompactChildRefs:  opts.internalCompactChildRefs,
		ShortestSeparators:        opts.shortestSeparators,
		LeafPageLog:               leafPageLog,
		MaxOutputPages:            opts.maxOutputPages,
	})
	if concurrent {
		group.mu.Lock()
		defer group.mu.Unlock()
	}
	if err != nil {
		releaseValueLogRefDelta(refDelta)
		group.failed = true
		return 0, err
	}
	if group.closed || group.failed {
		releaseValueLogRefDelta(refDelta)
		return 0, errors.New("invalid captured native root cold build")
	}
	group.nativeRootTransitions = append(group.nativeRootTransitions, nativeOrderedRootTransition{
		base: 0,
		next: root,
	})
	group.mergeValueLogRefDeltaLocked(refDelta)
	releaseValueLogRefDelta(refDelta)
	if root != 0 {
		count := int(group.nativeBuiltRootCount)
		if count == len(group.nativeBuiltRoots) {
			copy(group.nativeBuiltRoots[:count-1], group.nativeBuiltRoots[1:count])
			count--
		}
		group.nativeBuiltRoots[count] = root
		count++
		group.nativeBuiltRootCount = uint8(count)
	}
	return root, nil
}

func (group *RootPublicationBuildGroup) promoteOversizedNativeDeltaEntriesLocked(delta *batchpkg.Batch, checkInlineThreshold bool) error {
	return promoteOversizedNativeDeltaEntriesWithAppender(group.db, delta, checkInlineThreshold, group.appendNativeValueLogValuesLocked)
}

func promoteOversizedNativeDeltaEntriesWithAppender(db *DB, delta *batchpkg.Batch, checkInlineThreshold bool, appendValues func([][]byte) ([]page.ValuePtr, error)) error {
	if delta == nil || delta.IsEmpty() {
		return nil
	}
	const (
		maxInlineBase     = page.PageSize - node.NodeHeaderSize - node.DirectoryEntrySize - 7 - page.EntryRevisionSize
		vlogBatchMaxRecs  = 2048
		vlogBatchMaxBytes = 2 << 20
	)
	baseInlineThreshold := db.InlineThreshold()
	domainInlineThresholds := db.valueLogDomainThresholds
	hasDomainInlineThresholds := len(domainInlineThresholds) > 0
	entries := delta.OrderedEntries()
	var (
		vals       [][]byte
		idxs       []int
		batchBytes int
	)
	flush := func() error {
		if len(vals) == 0 {
			return nil
		}
		ptrs, err := appendValues(vals)
		if err != nil {
			return err
		}
		for k, idx := range idxs {
			delta.PromoteEntryToPointerTrusted(idx, ptrs[k])
		}
		clear(vals)
		vals = vals[:0]
		idxs = idxs[:0]
		batchBytes = 0
		return nil
	}
	for i := range entries {
		entry := &entries[i]
		if entry.Type != batchpkg.OpPut || entry.IsPtr {
			continue
		}
		threshold := max(0, maxInlineBase-len(entry.Key))
		if checkInlineThreshold {
			inlineLimit := baseInlineThreshold
			if hasDomainInlineThresholds {
				inlineLimit = ResolveInlineThresholdForKey(baseInlineThreshold, entry.Key, domainInlineThresholds)
			}
			if inlineLimit < threshold {
				threshold = inlineLimit
			}
		}
		if len(entry.Value) <= threshold {
			continue
		}
		if len(vals) > 0 && (len(vals) >= vlogBatchMaxRecs || batchBytes+len(entry.Value) > vlogBatchMaxBytes) {
			if err := flush(); err != nil {
				return err
			}
		}
		vals = append(vals, entry.Value)
		idxs = append(idxs, i)
		batchBytes += len(entry.Value)
	}
	return flush()
}

func (group *RootPublicationBuildGroup) commitNativeOrderedRootLocked(input OrderedRootDeltaBatchPublishInput, root uint64, retired []uint64, metrics adaptive.Metrics, delta *valueLogRefDelta, collectRefDelta bool) {
	chained := false
	if input.BaseRoot != 0 {
		for i := range group.nativeRootTransitions {
			if group.nativeRootTransitions[i].next == input.BaseRoot {
				group.nativeRootTransitions[i].next = root
				chained = true
				break
			}
		}
	}
	if !chained {
		group.nativeRootTransitions = append(group.nativeRootTransitions, nativeOrderedRootTransition{
			base: input.BaseRoot,
			next: root,
		})
	}
	if delta != nil {
		delta.requiresCandidateProjection = false
	} else if collectRefDelta {
		group.vlogRefDeltaUncovered = true
	}
	group.mergeValueLogRefDeltaLocked(delta)
	releaseValueLogRefDelta(delta)
	group.recordNativeOrderedRootOutputLocked(input.BaseRoot, root, retired, metrics)
}

func (group *RootPublicationBuildGroup) recordNativeOrderedRootOutputLocked(baseRoot, root uint64, retired []uint64, metrics adaptive.Metrics) {
	// Replace superseded outputs in-place. A fifth distinct current output
	// evicts only the oldest READ capability; original construction is unchanged.
	if root != baseRoot {
		count := int(group.nativeBuiltRootCount)
		for i := 0; i < count; i++ {
			if group.nativeBuiltRoots[i] != baseRoot {
				continue
			}
			copy(group.nativeBuiltRoots[i:count-1], group.nativeBuiltRoots[i+1:count])
			count--
			group.nativeBuiltRoots[count] = 0
			break
		}
		if root != 0 {
			if count == len(group.nativeBuiltRoots) {
				copy(group.nativeBuiltRoots[:count-1], group.nativeBuiltRoots[1:count])
				count--
			}
			group.nativeBuiltRoots[count] = root
			count++
		}
		group.nativeBuiltRootCount = uint8(count)
	}
	group.retired = append(group.retired, retired...)
	mergeOrderedRootPublishMetrics(&group.metrics, metrics)
}

func (group *RootPublicationBuildGroup) buildNativeOrderedRootLocked(input OrderedRootDeltaBatchPublishInput, systemRoot bool) (uint64, error) {
	if group == nil || group.db == nil || group.closed || group.failed || !group.writeLocked || !group.durablePublishLocked || group.tracker == nil || input.Delta == nil {
		return 0, errors.New("invalid captured native root build")
	}
	opts, err := group.db.orderedRootPublishOptionsForPolicy(input.StoragePolicy)
	if err != nil {
		return 0, err
	}
	if systemRoot {
		opts = systemRootOrderedPublishOptions(group.db)
	} else if !input.Delta.IsEmpty() {
		if err := group.promoteOversizedNativeDeltaEntriesLocked(input.Delta, input.CheckInlineThreshold); err != nil {
			group.failed = true
			return 0, err
		}
	}
	if input.SerialApply {
		opts.serialApply = true
	}
	// Pin submitted pointers before fallible physical construction. The original
	// stream needs no sort/range plan; superseded puts conservatively retain a
	// group-lifetime GC pin without changing the exact logical reference delta.
	if input.Delta.HasValueLogPointers() {
		for _, entry := range input.Delta.OrderedEntries() {
			if entry.Type == batchpkg.OpPut && entry.IsPtr && page.IsValueLogFileID(entry.ValuePtr.FileID) {
				group.pinValueLogSegmentLocked(entry.ValuePtr.FileID)
			}
		}
	}
	// Metadata may name a file absent from the submitted pointer entries.
	group.pinBatchValueLogSegmentsLocked(input.Delta)
	var (
		baseDescriptorEntries []collectionEntry
		baseDescriptorErr     error
		mayChangeDescriptors  bool
	)
	collectRefDelta := group.db.shouldCollectValueLogRefDelta(group.baseSeq)
	if systemRoot && collectRefDelta {
		mayChangeDescriptors = orderedRootDeltaMayChangeCollectionRootDescriptors(input.Delta)
		if mayChangeDescriptors {
			baseDescriptorEntries, baseDescriptorErr = vacuumCollectCollectionEntriesFromRoot(context.Background(), group.idx.pager, group.db.valueLogManager, input.BaseRoot)
		}
	}
	// Native roots use the existing ordered-root DATA builder. PRIMARY private
	// construction belongs only to the group's raw user-root path.
	root, retired, metrics, result, err := group.db.publishOrderedRootDeltaBatchWithAllocatorResult(group.idx, input.BaseRoot, input.Delta, opts, group.tracker, group.tracker, input.IncludeDeletedOnColdBuild, collectRefDelta)
	if err != nil {
		group.failed = true
		return 0, err
	}
	delta, err := group.db.buildAppliedOrderedRootDeltaBatchValueLogRefDeltaWithOuterLeaves(group.idx, group.baseSeq, input, orderedRootDeltaBatchGroupApplyResult{rootID: root, retired: retired, metrics: metrics, applyResult: result}, opts.outerLeavesInValueLog)
	if err != nil {
		group.failed = true
		return 0, err
	}
	if !systemRoot {
		group.commitNativeOrderedRootLocked(input, root, retired, metrics, delta, collectRefDelta)
		return root, nil
	}
	baseRoots := make([]uint64, len(group.nativeRootTransitions))
	newRoots := make([]uint64, len(group.nativeRootTransitions))
	for i, transition := range group.nativeRootTransitions {
		baseRoots[i] = transition.base
		newRoots[i] = transition.next
	}
	transitionsChanged := orderedRootTransitionsChanged(baseRoots, newRoots)
	covered := false
	if group.currentRoot == group.baseRoot {
		if !mayChangeDescriptors && !transitionsChanged {
			covered = true
		} else if baseDescriptorErr == nil && orderedRootCollectionDescriptorTransitionsCoveredByDelta(
			baseDescriptorEntries,
			input.Delta,
			group.currentRoot,
			input.BaseRoot,
			root,
			baseRoots,
			newRoots,
		) {
			covered = true
		}
	}
	if delta == nil {
		if collectRefDelta {
			group.vlogRefDeltaUncovered = true
		}
	} else if covered {
		delta.requiresCandidateProjection = false
		group.nativeRootTransitions = group.nativeRootTransitions[:0]
	} else {
		delta.requiresCandidateProjection = true
		group.vlogRefDeltaUncovered = true
	}
	group.mergeValueLogRefDeltaLocked(delta)
	releaseValueLogRefDelta(delta)
	group.recordNativeOrderedRootOutputLocked(input.BaseRoot, root, retired, metrics)
	return root, nil
}

// BuildNativeSystemDelta applies captured logical catalog/schema/outcome
// effects to the exact captured system basis. The caller supplies only those
// effects covered by this finite T, after obtaining its private domain roots.
func (group *RootPublicationBuildGroup) BuildNativeSystemDelta(delta *batchpkg.Batch) error {
	group.mu.Lock()
	defer group.mu.Unlock()
	root, err := group.buildNativeOrderedRootLocked(OrderedRootDeltaBatchPublishInput{BaseRoot: group.systemRoot, Delta: delta}, true)
	if err == nil {
		group.systemRoot = root
	}
	return err
}

// SetNativeDurableResources transfers one already prepared complete native
// closure to this original build group. The final candidate adopts that exact
// closure; an abandoned group releases it through existing failure custody.
func (group *RootPublicationBuildGroup) SetNativeDurableResources(resources *rootpublication.StableResourceSet, requirements rootpublication.StableLogicalObligationRequirements) error {
	group.mu.Lock()
	defer group.mu.Unlock()
	if group.closed || group.failed || group.nativeResources != nil {
		return errors.New("invalid captured native resource transfer")
	}
	group.nativeResources = resources
	group.nativeRequirements = requirements
	return nil
}

// SetNativeDurableResourceAppend transfers the same native closure together
// with collections' root-validated append proof. Its exact fallback borrows the
// group's captured basis only until synchronous finalization/cleanup. Callers
// preadmit the fallback cursor/decoder and bounded fresh records before any
// assets or closure are adopted; retained desired history stays streamed.
// Ordinary complete-closure callers retain SetNativeDurableResources.
func (group *RootPublicationBuildGroup) SetNativeDurableResourceAppend(resources *rootpublication.StableResourceSet, requirements rootpublication.StableLogicalObligationRequirements, mutation rootpublication.StableLogicalObligationMutation, work rootpublication.StableResourceClosureWork, fallback func() (rootpublication.StableLogicalObligationRequirements, rootpublication.StableResourceClosureWork, error)) error {
	if group == nil {
		return rootpublication.ErrResourceOwnership
	}
	group.mu.Lock()
	defer group.mu.Unlock()
	if group.db == nil || group.closed || group.failed || group.nativeResources != nil || !group.writeLocked || !group.durablePublishLocked {
		return rootpublication.ErrResourceOwnership
	}
	ctx := CommandWALPublishContext{durableResourceAppendMutation: &group.nativeAppend, durableResourceRequirementWork: &group.nativeRequirementWork, durableResourceRequirementsFallback: &group.nativeRequirementsFallback}
	if err := ctx.RegisterDurableLogicalObligationAppendMutation(mutation, work, fallback); err != nil {
		return err
	}
	group.nativeResources, group.nativeRequirements = resources, requirements
	return nil
}

// NativeColumnAssetBuildContext borrows the original build group's physical
// namespace and pin authority for synchronous captured typed materialization.
// Neither capability may be retained in logical deltas or used to publish.
func (group *RootPublicationBuildGroup) NativeColumnAssetBuildContext() (string, *rootpublication.IdentityPinRegistry, error) {
	if group == nil {
		return "", nil, ErrNativeSemanticUnsupported
	}
	group.mu.Lock()
	defer group.mu.Unlock()
	if group.db == nil || group.closed || group.failed || !group.writeLocked || !group.durablePublishLocked || group.tracker == nil || group.db.publicationPoisoned.Load() {
		return "", nil, ErrNativeSemanticUnsupported
	}
	root := group.db.ColumnAssetRootDir()
	registry := group.db.StableResourceIdentityPinRegistry()
	if root == "" || registry == nil {
		return "", nil, ErrNativeSemanticUnsupported
	}
	return root, registry, nil
}

// NativeInlineThresholdForKey returns the maintained physical value placement
// policy. It is independent of the inline logical BSON/WAL representation.
func (group *RootPublicationBuildGroup) NativeInlineThresholdForKey(key []byte) int {
	group.mu.Lock()
	defer group.mu.Unlock()
	return group.db.InlineThresholdForKey(key)
}

// HasValueLogAppender reports whether the underlying DB has a persistent
// value-log appender available for oversized native values.
func (group *RootPublicationBuildGroup) HasValueLogAppender() bool {
	if group == nil || group.db == nil {
		return false
	}
	return group.db.HasValueLogAppender()
}

// AppendNativeValueLogValues prepares physical projection values. The existing
// append owner fences GC until these per-pointer pins have been transferred to
// this group's segment ledger. Finalize includes those segments in its ordinary
// dependency flush/sync; Close releases them on success and abandon alike.
func (group *RootPublicationBuildGroup) AppendNativeValueLogValues(values [][]byte) ([]page.ValuePtr, error) {
	if group == nil {
		return nil, ErrNativeSemanticUnsupported
	}
	return group.appendNativeValueLogValuesConcurrent(values)
}

func (group *RootPublicationBuildGroup) appendNativeValueLogValuesConcurrent(values [][]byte) ([]page.ValuePtr, error) {
	group.mu.Lock()
	if group.db == nil || group.closed || group.failed || !group.writeLocked || !group.durablePublishLocked || group.tracker == nil {
		group.mu.Unlock()
		return nil, ErrNativeSemanticUnsupported
	}
	db := group.db
	group.mu.Unlock()

	ptrs, err := db.appendValueLogValuesWithProtect(values, func(ptrs []page.ValuePtr) error {
		if len(ptrs) != len(values) {
			return errors.New("native physical value append returned an invalid pointer count")
		}
		for _, ptr := range ptrs {
			if !page.IsValueLogFileID(ptr.FileID) {
				return errors.New("native physical value append returned an invalid value-log pointer")
			}
		}
		group.mu.Lock()
		defer group.mu.Unlock()
		if group.db == nil || group.closed || group.failed || !group.writeLocked || !group.durablePublishLocked || group.tracker == nil {
			return ErrNativeSemanticUnsupported
		}
		var lastPinnedFileID uint32
		for _, ptr := range ptrs {
			if ptr.FileID == lastPinnedFileID {
				continue
			}
			group.pinValueLogSegmentLocked(ptr.FileID)
			lastPinnedFileID = ptr.FileID
		}
		return nil
	})
	if err != nil {
		group.markFailed()
		return nil, err
	}
	return ptrs, nil
}

func (group *RootPublicationBuildGroup) appendNativeValueLogValuesLocked(values [][]byte) ([]page.ValuePtr, error) {
	if group.db == nil || group.closed || group.failed || !group.writeLocked || !group.durablePublishLocked || group.tracker == nil {
		return nil, ErrNativeSemanticUnsupported
	}
	ptrs, err := group.db.appendValueLogValuesWithProtect(values, func(ptrs []page.ValuePtr) error {
		if len(ptrs) != len(values) {
			return errors.New("native physical value append returned an invalid pointer count")
		}
		for _, ptr := range ptrs {
			if !page.IsValueLogFileID(ptr.FileID) {
				return errors.New("native physical value append returned an invalid value-log pointer")
			}
		}
		var lastPinnedFileID uint32
		for _, ptr := range ptrs {
			if ptr.FileID == lastPinnedFileID {
				continue
			}
			group.pinValueLogSegmentLocked(ptr.FileID)
			lastPinnedFileID = ptr.FileID
		}
		return nil
	})
	if err != nil {
		group.failed = true
		return nil, err
	}
	return ptrs, nil
}

// WithNativeConstructionRoots borrows current roots produced by this same
// group synchronously, restricted to its four newest current outputs. Evicted,
// superseded and foreign roots refuse; zero denotes an empty tree.
// The original basis owns old files; durablePublishMu
// excludes reclamation and the maintained Manager reads newly registered leaf
// segments through its writable-read barrier. No Snapshot is acquired.
// visit must not retain an iterator or its borrowed key/value views.
func (group *RootPublicationBuildGroup) WithNativeConstructionRoots(roots []uint64, visit func([]iterator.UnsafeIterator) error) (resultErr error) {
	if group == nil {
		return ErrNativeSemanticUnsupported
	}
	group.mu.Lock()
	defer group.mu.Unlock()
	if group.db == nil || group.closed || group.failed || !group.writeLocked || !group.durablePublishLocked || group.tracker == nil || group.idx == nil || group.capturedBasis == nil || visit == nil || len(roots) > len(group.nativeBuiltRoots) {
		return ErrNativeSemanticUnsupported
	}
	for _, root := range roots {
		if root == 0 {
			continue
		}
		found := false
		for _, owned := range group.nativeBuiltRoots[:group.nativeBuiltRootCount] {
			if root == owned {
				found = true
				break
			}
		}
		if !found {
			return ErrRootPublicationBasisMismatch
		}
	}
	// Make freshly appended leaf segments available through the SAME maintained
	// Manager/barrier; this registers physical files without selecting any catalog.
	if _, err := group.db.registerLeafPageLogSegmentsForPublish(); err != nil {
		return err
	}
	var readerStorage [4]iterator.UnsafeIterator
	readers := readerStorage[:len(roots)]
	defer func() {
		for _, it := range readers {
			if it != nil {
				resultErr = errors.Join(resultErr, it.Close())
			}
		}
		clear(readers)
	}()
	for i, root := range roots {
		if root == 0 {
			continue
		}
		tr := tree.New(group.idx.pager, newValueReader(group.db.valueLogManager), root)
		readers[i] = tr.Iterator(nil, nil)
		if err := readers[i].Error(); err != nil {
			return err
		}
	}
	return visit(readers)
}
