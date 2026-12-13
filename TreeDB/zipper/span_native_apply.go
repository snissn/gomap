package zipper

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/snissn/gomap/TreeDB/batch"
	"github.com/snissn/gomap/TreeDB/internal/adaptive"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
)

var (
	// ErrSpanNativeOutputOwnership marks failures where a span-native worker
	// produced durable output whose child-ref kind/ownership cannot be accepted by
	// the reducer for the configured output mode.
	ErrSpanNativeOutputOwnership = errors.New("zipper: span-native output ownership failure")
	// ErrSpanNativeReducerValidation marks fail-closed reducer validation failures
	// before publishing a reconstructed root.
	ErrSpanNativeReducerValidation = errors.New("zipper: span-native reducer validation failed")
)

// spanNativeLeafLogOutputGate prepares leaf-log payloads in span-native
// workers, then bounds the durable append fan-out to the apply worker count.
// The resulting refs are still only published by the coordinator after every
// worker succeeds and the reducer validates the replacement root; any output
// written before a later failure is accounted as abandoned by the DB flush path.
type spanNativeLeafLogOutputGate struct {
	sem chan struct{}
}

type spanNativeLeafLogOutputLane struct {
	gate *spanNativeLeafLogOutputGate
	log  LeafPageLog
}

const (
	spanNativeRangeLeafBatchCap   = 64
	spanNativeRangeFlushThreshold = 48
	spanNativeDeferredFileID      = ^uint32(0)

	// spanNativeSingleSpanParallelMinOps is the minimum pure-tail point op count
	// required to partition a single large prepared leaf span across workers.
	spanNativeSingleSpanParallelMinOps = 2048
	// spanNativeSingleSpanMinOpsPerChunk bounds single-span chunk fan-out so each
	// worker builds enough leaf pages to amortize dispatch and keep boundary fill
	// overhead negligible.
	spanNativeSingleSpanMinOpsPerChunk = 1024
)

type spanNativeDeferredPatch struct {
	isSplit  bool
	spanIdx  int
	relSpan  int
	splitIdx int
	slot     uint16
}

type spanNativeRangeLeafBatcher struct {
	inner       leafPagePersistSink
	backing     [spanNativeRangeLeafBatchCap][page.PageSize]byte
	pages       [spanNativeRangeLeafBatchCap][]byte
	refsScratch [spanNativeRangeLeafBatchCap]page.ChildRef
	pending     []spanNativeDeferredPatch
	count       int
}

var spanNativeRangeLeafBatcherPool = sync.Pool{
	New: func() any {
		return &spanNativeRangeLeafBatcher{
			pending: make([]spanNativeDeferredPatch, 0, spanNativeRangeLeafBatchCap),
		}
	},
}

func acquireSpanNativeRangeLeafBatcher(inner leafPagePersistSink) *spanNativeRangeLeafBatcher {
	b := spanNativeRangeLeafBatcherPool.Get().(*spanNativeRangeLeafBatcher)
	b.inner = inner
	b.count = 0
	b.pending = b.pending[:0]
	return b
}

func releaseSpanNativeRangeLeafBatcher(b *spanNativeRangeLeafBatcher) {
	if b == nil {
		return
	}
	b.inner = nil
	b.count = 0
	b.pending = b.pending[:0]
	clear(b.pages[:])
	spanNativeRangeLeafBatcherPool.Put(b)
}

func (b *spanNativeRangeLeafBatcher) persistLeafPageData(z *Zipper, leafPage []byte, metrics *adaptive.Metrics) (page.ChildRef, error) {
	if len(leafPage) != page.PageSize || b.count >= spanNativeRangeLeafBatchCap {
		return b.inner.persistLeafPageData(z, leafPage, metrics)
	}
	slot := b.count
	copy(b.backing[slot][:], leafPage)
	b.pages[slot] = b.backing[slot][:]
	b.count++
	return page.LeafLogChildRef(page.LeafLogPtr{
		FileID:   spanNativeDeferredFileID,
		SubIndex: uint16(slot),
	}), nil
}

func (b *spanNativeRangeLeafBatcher) persistLeafPageBatchDataTo(z *Zipper, leafPages [][]byte, refs []page.ChildRef, metrics *adaptive.Metrics) ([]page.ChildRef, error) {
	if b.count+len(leafPages) > spanNativeRangeLeafBatchCap {
		return b.inner.persistLeafPageBatchDataTo(z, leafPages, refs, metrics)
	}
	for _, lp := range leafPages {
		if len(lp) != page.PageSize {
			return b.inner.persistLeafPageBatchDataTo(z, leafPages, refs, metrics)
		}
	}
	refs = refs[:0]
	for _, lp := range leafPages {
		slot := b.count
		copy(b.backing[slot][:], lp)
		b.pages[slot] = b.backing[slot][:]
		b.count++
		refs = append(refs, page.LeafLogChildRef(page.LeafLogPtr{
			FileID:   spanNativeDeferredFileID,
			SubIndex: uint16(slot),
		}))
	}
	return refs, nil
}

func (b *spanNativeRangeLeafBatcher) flush(z *Zipper, outputs *spanNativeLeafOutputs, localSplits [][]Split, metrics *adaptive.Metrics) error {
	if b.count == 0 {
		return nil
	}
	refs, err := b.inner.persistLeafPageBatchDataTo(z, b.pages[:b.count], b.refsScratch[:0], metrics)
	if err != nil {
		b.count = 0
		b.pending = b.pending[:0]
		return err
	}
	for _, p := range b.pending {
		realRef := refs[p.slot]
		if !p.isSplit {
			if err := outputs.setRef(p.spanIdx, realRef); err != nil {
				b.count = 0
				b.pending = b.pending[:0]
				return err
			}
			continue
		}
		localSplits[p.relSpan][p.splitIdx].Ref = realRef
	}
	b.count = 0
	b.pending = b.pending[:0]
	return nil
}

const (
	// Keep serial leaf batches bounded (128 KiB backing) and flush just below
	// cachingLeafPageLog.appendLeafPages inner worker fan-out (>=16 pages) so
	// concurrent multi-domain serial root builds coalesce into full 8-record
	// value-log frames without oversubscribing CPU cores.
	serialLeafBatchCap            = 32
	serialLeafBatchFlushThreshold = 15
	serialDeferredLeafFileID      = spanNativeDeferredFileID
)

type serialStagedInternalEntry struct {
	key         []byte
	ref         page.ChildRef
	sourceIndex uint16
	existing    bool
}

type serialLeafBatcher struct {
	backing     [serialLeafBatchCap][page.PageSize]byte
	pages       [serialLeafBatchCap][]byte
	refsScratch [serialLeafBatchCap]page.ChildRef
	staged      []serialStagedInternalEntry
	count       int
}

var serialLeafBatcherPool = sync.Pool{
	New: func() any {
		return &serialLeafBatcher{
			staged: make([]serialStagedInternalEntry, 0, serialLeafBatchCap),
		}
	},
}

func acquireSerialLeafBatcher() *serialLeafBatcher {
	b := serialLeafBatcherPool.Get().(*serialLeafBatcher)
	b.count = 0
	b.staged = b.staged[:0]
	return b
}

func releaseSerialLeafBatcher(b *serialLeafBatcher) {
	if b == nil {
		return
	}
	b.count = 0
	clear(b.staged)
	b.staged = b.staged[:0]
	clear(b.pages[:])
	if cap(b.staged) > 1024 {
		b.staged = make([]serialStagedInternalEntry, 0, serialLeafBatchCap)
	}
	serialLeafBatcherPool.Put(b)
}

func isSerialDeferredLeafRef(ref page.ChildRef) bool {
	return ref.Kind == page.ChildRefLeafLog && ref.Log.FileID == serialDeferredLeafFileID
}

func (z *Zipper) leafPageLogSupportsBatch() bool {
	if z == nil || z.leafPageLog == nil {
		return false
	}
	if _, ok := z.leafPageLog.(LeafPageBatchLog); ok {
		return true
	}
	return leafPageLogConsumesPreparedPayloads(z.leafPageLog, true)
}

func (z *Zipper) persistSerialLeafPageBatchDataToLog(log LeafPageLog, leafPages [][]byte, refs []page.ChildRef, metrics *adaptive.Metrics) ([]page.ChildRef, error) {
	if len(leafPages) > 1 && leafPageLogConsumesPreparedPayloads(log, true) {
		payloadLease := acquireSpanNativeLeafLogPayloadSlice(len(leafPages))
		payloads := payloadLease.items
		payloadArena := acquireSpanNativeLeafLogPayloadArena(estimateSpanNativeLeafLogPayloadArenaCap(leafPages))
		for i, leafPage := range leafPages {
			var err error
			payloadArena.buf, payloads[i], _, err = valuelog.MaybeAppendCompactLeafLogPayloadTo(payloadArena.buf, leafPage)
			if err != nil {
				releaseSpanNativeLeafLogPayloadSlice(payloadLease)
				releaseSpanNativeLeafLogPayloadArena(payloadArena)
				return nil, err
			}
		}
		out, err := z.persistPreparedLeafPageBatchDataToLog(log, leafPages, payloads, refs, metrics)
		releaseSpanNativeLeafLogPayloadSlice(payloadLease)
		releaseSpanNativeLeafLogPayloadArena(payloadArena)
		return out, err
	}
	return z.persistLeafPageBatchDataToLog(log, leafPages, refs, metrics)
}

func (b *serialLeafBatcher) persistLeafPageData(z *Zipper, leafPage []byte, metrics *adaptive.Metrics) (page.ChildRef, error) {
	if len(leafPage) != page.PageSize || b.count >= serialLeafBatchCap {
		return z.persistLeafPageData(leafPage, metrics)
	}
	slot := b.count
	copy(b.backing[slot][:], leafPage)
	b.pages[slot] = b.backing[slot][:]
	b.count++
	return page.LeafLogChildRef(page.LeafLogPtr{
		FileID:   serialDeferredLeafFileID,
		SubIndex: uint16(slot),
	}), nil
}

func (b *serialLeafBatcher) persistLeafPageBatchDataTo(z *Zipper, leafPages [][]byte, refs []page.ChildRef, metrics *adaptive.Metrics) ([]page.ChildRef, error) {
	if b.count+len(leafPages) > serialLeafBatchCap {
		return z.persistSerialLeafPageBatchDataToLog(z.leafPageLog, leafPages, refs, metrics)
	}
	for _, lp := range leafPages {
		if len(lp) != page.PageSize {
			return z.persistSerialLeafPageBatchDataToLog(z.leafPageLog, leafPages, refs, metrics)
		}
	}
	refs = refs[:0]
	for _, lp := range leafPages {
		slot := b.count
		copy(b.backing[slot][:], lp)
		b.pages[slot] = b.backing[slot][:]
		b.count++
		refs = append(refs, page.LeafLogChildRef(page.LeafLogPtr{
			FileID:   serialDeferredLeafFileID,
			SubIndex: uint16(slot),
		}))
	}
	return refs, nil
}

func (b *serialLeafBatcher) flush(z *Zipper, metrics *adaptive.Metrics, rawLeaves *rawLeafEvidence) ([]page.ChildRef, error) {
	if b == nil || b.count == 0 {
		return nil, nil
	}
	refs, err := z.persistSerialLeafPageBatchDataToLog(z.leafPageLog, b.pages[:b.count], b.refsScratch[:0], metrics)
	b.count = 0
	if err != nil {
		return nil, err
	}
	for _, ref := range refs {
		recordZipperLeafLogPageRecordHintWrite(metrics, ref)
		if rawLeaves != nil && ref.Kind == page.ChildRefLeafLog {
			if err := checkedRawCount(&rawLeaves.next, ref.Log.ValueLogFileID(), 1); err != nil {
				return nil, err
			}
		}
	}
	return refs, nil
}

func (b *serialLeafBatcher) resetStaged() {
	if b == nil {
		return
	}
	clear(b.staged)
	b.staged = b.staged[:0]
}

func recordRawLeafReplacement(raw *rawLeafEvidence, old, next page.ChildRef, splits []Split) error {
	hasDeferred := isSerialDeferredLeafRef(next)
	if !hasDeferred {
		for _, s := range splits {
			if isSerialDeferredLeafRef(s.Ref) {
				hasDeferred = true
				break
			}
		}
	}
	if !hasDeferred {
		return raw.replacement(old, next, splits)
	}
	if err := raw.remove(old); err != nil {
		return err
	}
	if next.Kind == page.ChildRefLeafLog && !isSerialDeferredLeafRef(next) {
		if err := checkedRawCount(&raw.next, next.Log.ValueLogFileID(), 1); err != nil {
			return err
		}
	}
	for _, s := range splits {
		if s.Ref.Kind == page.ChildRefLeafLog && !isSerialDeferredLeafRef(s.Ref) {
			if err := checkedRawCount(&raw.next, s.Ref.Log.ValueLogFileID(), 1); err != nil {
				return err
			}
		}
	}
	return nil
}

const spanNativeLeafLogPayloadArenaMaxCap = 16 << 20

var spanNativeLeafLogPayloadArenaBucketCaps = [...]int{
	16 << 10,
	32 << 10,
	64 << 10,
	128 << 10,
	256 << 10,
	512 << 10,
	1 << 20,
	2 << 20,
	4 << 20,
	8 << 20,
	spanNativeLeafLogPayloadArenaMaxCap,
}

type spanNativeLeafLogPayloadScratch struct {
	buf []byte
}

type spanNativeLeafLogPayloadArena struct {
	buf []byte
}

type spanNativeLeafLogPayloadSlice struct {
	items [][]byte
}

var (
	spanNativeLeafLogPayloadScratchPool sync.Pool
	spanNativeLeafLogPayloadArenaPools  [len(spanNativeLeafLogPayloadArenaBucketCaps)]sync.Pool
	spanNativeLeafLogPayloadSlicePool   sync.Pool
)

const (
	spanNativeLeafLogPayloadArenaStrongMaxSlots = 4
	spanNativeLeafLogPayloadArenaStrongMaxBytes = 8 << 20
)

var (
	spanNativeLeafLogPayloadArenaStrongMu    sync.Mutex
	spanNativeLeafLogPayloadArenaStrongSlots [spanNativeLeafLogPayloadArenaStrongMaxSlots]*spanNativeLeafLogPayloadArena
	spanNativeLeafLogPayloadArenaStrongCount int
	spanNativeLeafLogPayloadArenaStrongBytes int
)

func spanNativeLeafLogPayloadArenaAcquireBucket(need int) int {
	for i, capLimit := range spanNativeLeafLogPayloadArenaBucketCaps {
		if need <= capLimit {
			return i
		}
	}
	return -1
}

func spanNativeLeafLogPayloadArenaReleaseBucket(capacity int) int {
	for i := len(spanNativeLeafLogPayloadArenaBucketCaps) - 1; i >= 0; i-- {
		if capacity >= spanNativeLeafLogPayloadArenaBucketCaps[i] {
			return i
		}
	}
	return -1
}

func newSpanNativeLeafLogOutputGate(limit int) *spanNativeLeafLogOutputGate {
	if limit <= 0 {
		return &spanNativeLeafLogOutputGate{}
	}
	return &spanNativeLeafLogOutputGate{sem: make(chan struct{}, limit)}
}

func acquireSpanNativeLeafLogPayloadScratch() *spanNativeLeafLogPayloadScratch {
	if v := spanNativeLeafLogPayloadScratchPool.Get(); v != nil {
		if scratch, ok := v.(*spanNativeLeafLogPayloadScratch); ok && scratch != nil && cap(scratch.buf) <= page.PageSize*2 {
			scratch.buf = scratch.buf[:0]
			return scratch
		}
	}
	return &spanNativeLeafLogPayloadScratch{buf: make([]byte, 0, page.PageSize)}
}

func releaseSpanNativeLeafLogPayloadScratch(scratch *spanNativeLeafLogPayloadScratch) {
	if scratch == nil || cap(scratch.buf) == 0 || cap(scratch.buf) > page.PageSize*2 {
		return
	}
	scratch.buf = scratch.buf[:0]
	spanNativeLeafLogPayloadScratchPool.Put(scratch)
}

func acquireSpanNativeLeafLogPayloadArena(need int) *spanNativeLeafLogPayloadArena {
	if need <= 0 {
		return &spanNativeLeafLogPayloadArena{}
	}
	if bucket := spanNativeLeafLogPayloadArenaAcquireBucket(need); bucket >= 0 {
		capLimit := spanNativeLeafLogPayloadArenaBucketCaps[bucket]
		maxAccept := capLimit
		if bucket+1 < len(spanNativeLeafLogPayloadArenaBucketCaps) {
			maxAccept = spanNativeLeafLogPayloadArenaBucketCaps[bucket+1]
		}
		spanNativeLeafLogPayloadArenaStrongMu.Lock()
		best := -1
		for idx := spanNativeLeafLogPayloadArenaStrongCount - 1; idx >= 0; idx-- {
			c := cap(spanNativeLeafLogPayloadArenaStrongSlots[idx].buf)
			if c >= need && c <= maxAccept {
				if best < 0 || c < cap(spanNativeLeafLogPayloadArenaStrongSlots[best].buf) {
					best = idx
					if c == capLimit {
						break
					}
				}
			}
		}
		if best >= 0 {
			arena := spanNativeLeafLogPayloadArenaStrongSlots[best]
			last := spanNativeLeafLogPayloadArenaStrongCount - 1
			spanNativeLeafLogPayloadArenaStrongSlots[best] = spanNativeLeafLogPayloadArenaStrongSlots[last]
			spanNativeLeafLogPayloadArenaStrongSlots[last] = nil
			spanNativeLeafLogPayloadArenaStrongCount = last
			spanNativeLeafLogPayloadArenaStrongBytes -= cap(arena.buf)
			spanNativeLeafLogPayloadArenaStrongMu.Unlock()
			arena.buf = arena.buf[:0]
			return arena
		}
		spanNativeLeafLogPayloadArenaStrongMu.Unlock()

		for try := bucket; try <= bucket+1 && try < len(spanNativeLeafLogPayloadArenaPools); try++ {
			if v := spanNativeLeafLogPayloadArenaPools[try].Get(); v != nil {
				if arena, ok := v.(*spanNativeLeafLogPayloadArena); ok && arena != nil && cap(arena.buf) >= need && cap(arena.buf) <= spanNativeLeafLogPayloadArenaMaxCap {
					arena.buf = arena.buf[:0]
					return arena
				}
			}
		}
		return &spanNativeLeafLogPayloadArena{buf: make([]byte, 0, capLimit)}
	}
	return &spanNativeLeafLogPayloadArena{buf: make([]byte, 0, need)}
}

func releaseSpanNativeLeafLogPayloadArena(arena *spanNativeLeafLogPayloadArena) {
	if arena == nil || cap(arena.buf) > spanNativeLeafLogPayloadArenaMaxCap {
		return
	}
	c := cap(arena.buf)
	bucket := spanNativeLeafLogPayloadArenaReleaseBucket(c)
	if bucket < 0 {
		return
	}
	arena.buf = arena.buf[:0]
	if c >= 256<<10 {
		spanNativeLeafLogPayloadArenaStrongMu.Lock()
		if spanNativeLeafLogPayloadArenaStrongCount < spanNativeLeafLogPayloadArenaStrongMaxSlots && spanNativeLeafLogPayloadArenaStrongBytes+c <= spanNativeLeafLogPayloadArenaStrongMaxBytes {
			spanNativeLeafLogPayloadArenaStrongSlots[spanNativeLeafLogPayloadArenaStrongCount] = arena
			spanNativeLeafLogPayloadArenaStrongCount++
			spanNativeLeafLogPayloadArenaStrongBytes += c
			spanNativeLeafLogPayloadArenaStrongMu.Unlock()
			return
		}
		spanNativeLeafLogPayloadArenaStrongMu.Unlock()
	}
	spanNativeLeafLogPayloadArenaPools[bucket].Put(arena)
}

// ReleaseQuiescentSpanNativeLeafLogPayloadArenas trims the strong global
// span-native leaf-log payload arena slots down to at most maxBytes, evicting
// the largest arenas first. Intended for explicit Checkpoint/CompactStorage
// boundaries so quiescent heaps do not retain multi-MiB flush scratch arenas.
func ReleaseQuiescentSpanNativeLeafLogPayloadArenas(maxBytes int) int {
	if maxBytes < 0 {
		maxBytes = 0
	}
	spanNativeLeafLogPayloadArenaStrongMu.Lock()
	defer spanNativeLeafLogPayloadArenaStrongMu.Unlock()

	var dropped int
	for spanNativeLeafLogPayloadArenaStrongCount > 0 && spanNativeLeafLogPayloadArenaStrongBytes > maxBytes {
		largestIdx := 0
		largestCap := cap(spanNativeLeafLogPayloadArenaStrongSlots[0].buf)
		for idx := 1; idx < spanNativeLeafLogPayloadArenaStrongCount; idx++ {
			if c := cap(spanNativeLeafLogPayloadArenaStrongSlots[idx].buf); c > largestCap {
				largestIdx = idx
				largestCap = c
			}
		}
		last := spanNativeLeafLogPayloadArenaStrongCount - 1
		spanNativeLeafLogPayloadArenaStrongSlots[largestIdx] = spanNativeLeafLogPayloadArenaStrongSlots[last]
		spanNativeLeafLogPayloadArenaStrongSlots[last] = nil
		spanNativeLeafLogPayloadArenaStrongCount = last
		spanNativeLeafLogPayloadArenaStrongBytes -= largestCap
		if spanNativeLeafLogPayloadArenaStrongBytes < 0 {
			spanNativeLeafLogPayloadArenaStrongBytes = 0
		}
		dropped += largestCap
	}
	return dropped
}

func acquireSpanNativeLeafLogPayloadSlice(n int) *spanNativeLeafLogPayloadSlice {
	if n <= 0 {
		return &spanNativeLeafLogPayloadSlice{}
	}
	if v := spanNativeLeafLogPayloadSlicePool.Get(); v != nil {
		if lease, ok := v.(*spanNativeLeafLogPayloadSlice); ok && lease != nil && cap(lease.items) >= n && cap(lease.items) <= 1<<20 {
			lease.items = lease.items[:n]
			return lease
		}
	}
	return &spanNativeLeafLogPayloadSlice{items: make([][]byte, n)}
}

func releaseSpanNativeLeafLogPayloadSlice(lease *spanNativeLeafLogPayloadSlice) {
	if lease == nil || cap(lease.items) == 0 || cap(lease.items) > 1<<20 {
		return
	}
	clear(lease.items[:cap(lease.items)])
	lease.items = lease.items[:0]
	spanNativeLeafLogPayloadSlicePool.Put(lease)
}

func estimateSpanNativeLeafLogPayloadArenaCap(leafPages [][]byte) int {
	if len(leafPages) == 0 {
		return 0
	}
	samples := len(leafPages)
	if samples > 8 {
		samples = 8
	}
	compactSamples := 0
	totalCompactLen := 0
	for i := 0; i < samples; i++ {
		compactLen, compacted := valuelog.MaybeCompactLeafLogPayloadLength(leafPages[i])
		if !compacted {
			continue
		}
		compactSamples++
		totalCompactLen += compactLen
	}
	if compactSamples != samples {
		for i := samples; i < len(leafPages); i++ {
			compactLen, compacted := valuelog.MaybeCompactLeafLogPayloadLength(leafPages[i])
			if !compacted {
				continue
			}
			totalCompactLen += compactLen
		}
		maxCap := page.PageSize * len(leafPages)
		if totalCompactLen > maxCap {
			return maxCap
		}
		return totalCompactLen
	}
	avgCompactLen := (totalCompactLen + compactSamples - 1) / compactSamples
	avgCompactLen += avgCompactLen >> 3
	maxCap := page.PageSize * len(leafPages)
	if avgCompactLen > maxCap/len(leafPages) {
		return maxCap
	}
	return avgCompactLen * len(leafPages)
}

func (g *spanNativeLeafLogOutputGate) selectedLeafPageLogForWorker(z *Zipper, workerIndex int) (LeafPageLog, bool) {
	if z == nil || z.leafPageLog == nil || workerIndex <= 0 {
		return nil, false
	}
	if provider, ok := z.leafPageLog.(LeafPageLogLaneProvider); ok {
		if laneLog, ok := provider.LeafPageLogLane(workerIndex); ok && laneLog != nil {
			return laneLog, true
		}
	}
	if provider, ok := z.leafPageLog.(leafPageLogLaneAnyProvider); ok {
		if lane, ok := provider.LeafPageLogLaneAny(workerIndex); ok && lane != nil {
			if laneLog, ok := lane.(LeafPageLog); ok && laneLog != nil {
				return laneLog, true
			}
		}
	}
	return nil, false
}

func (g *spanNativeLeafLogOutputGate) leafPageLogForWorker(z *Zipper, workerIndex int) LeafPageLog {
	if laneLog, ok := g.selectedLeafPageLogForWorker(z, workerIndex); ok {
		return laneLog
	}
	if z == nil {
		return nil
	}
	return z.leafPageLog
}

func (g *spanNativeLeafLogOutputGate) persistLeafPageData(z *Zipper, leafPage []byte, metrics *adaptive.Metrics) (page.ChildRef, error) {
	return g.persistLeafPageDataForWorker(z, 0, leafPage, metrics)
}

func (g *spanNativeLeafLogOutputLane) persistLeafPageData(z *Zipper, leafPage []byte, metrics *adaptive.Metrics) (page.ChildRef, error) {
	if g == nil || g.gate == nil {
		return z.persistLeafPageData(leafPage, metrics)
	}
	return g.gate.persistLeafPageDataToLog(z, g.log, leafPage, metrics)
}

func (g *spanNativeLeafLogOutputGate) persistLeafPageDataForWorker(z *Zipper, workerIndex int, leafPage []byte, metrics *adaptive.Metrics) (page.ChildRef, error) {
	return g.persistLeafPageDataToLog(z, g.leafPageLogForWorker(z, workerIndex), leafPage, metrics)
}

func (g *spanNativeLeafLogOutputGate) persistLeafPageDataToLog(z *Zipper, log LeafPageLog, leafPage []byte, metrics *adaptive.Metrics) (page.ChildRef, error) {
	prepared := leafPageLogConsumesPreparedPayloads(log, false)
	var payload []byte
	var scratch *spanNativeLeafLogPayloadScratch
	if prepared {
		scratch = acquireSpanNativeLeafLogPayloadScratch()
		var err error
		payload, _, err = valuelog.MaybeCompactLeafLogPayloadTo(scratch.buf[:0], leafPage)
		if err != nil {
			releaseSpanNativeLeafLogPayloadScratch(scratch)
			return page.ChildRef{}, err
		}
	}
	waitStart := time.Now()
	if g != nil && g.sem != nil {
		g.sem <- struct{}{}
		defer func() { <-g.sem }()
	}
	reservationWait := time.Since(waitStart)
	if metrics != nil && reservationWait > 0 {
		metrics.ZipperLeafLogOutputReservationWaitNs += reservationWait.Nanoseconds()
	}
	if !prepared {
		return z.persistLeafPageDataToLog(log, leafPage, metrics)
	}
	ref, err := z.persistPreparedLeafPageDataToLog(log, leafPage, payload, metrics)
	releaseSpanNativeLeafLogPayloadScratch(scratch)
	return ref, err
}

func (g *spanNativeLeafLogOutputGate) persistLeafPageBatchDataTo(z *Zipper, leafPages [][]byte, refs []page.ChildRef, metrics *adaptive.Metrics) ([]page.ChildRef, error) {
	return g.persistLeafPageBatchDataToForWorker(z, 0, leafPages, refs, metrics)
}

func (g *spanNativeLeafLogOutputLane) persistLeafPageBatchDataTo(z *Zipper, leafPages [][]byte, refs []page.ChildRef, metrics *adaptive.Metrics) ([]page.ChildRef, error) {
	if g == nil || g.gate == nil {
		return z.persistLeafPageBatchDataTo(leafPages, refs, metrics)
	}
	return g.gate.persistLeafPageBatchDataToLog(z, g.log, leafPages, refs, metrics)
}

func (g *spanNativeLeafLogOutputGate) persistLeafPageBatchDataToForWorker(z *Zipper, workerIndex int, leafPages [][]byte, refs []page.ChildRef, metrics *adaptive.Metrics) ([]page.ChildRef, error) {
	return g.persistLeafPageBatchDataToLog(z, g.leafPageLogForWorker(z, workerIndex), leafPages, refs, metrics)
}

func (g *spanNativeLeafLogOutputGate) persistLeafPageBatchDataToLog(z *Zipper, log LeafPageLog, leafPages [][]byte, refs []page.ChildRef, metrics *adaptive.Metrics) ([]page.ChildRef, error) {
	refs = refs[:0]
	if len(leafPages) == 0 {
		return refs, nil
	}
	if len(leafPages) == 1 {
		ref, err := g.persistLeafPageDataToLog(z, log, leafPages[0], metrics)
		if err != nil {
			return nil, err
		}
		return append(refs, ref), nil
	}
	prepared := leafPageLogConsumesPreparedPayloads(log, true)
	var payloads [][]byte
	var payloadSlice *spanNativeLeafLogPayloadArena
	var payloadLease *spanNativeLeafLogPayloadSlice
	if prepared {
		payloadLease = acquireSpanNativeLeafLogPayloadSlice(len(leafPages))
		payloads = payloadLease.items
		payloadSlice = acquireSpanNativeLeafLogPayloadArena(estimateSpanNativeLeafLogPayloadArenaCap(leafPages))
		for i, leafPage := range leafPages {
			var err error
			payloadSlice.buf, payloads[i], _, err = valuelog.MaybeAppendCompactLeafLogPayloadTo(payloadSlice.buf, leafPage)
			if err != nil {
				releaseSpanNativeLeafLogPayloadSlice(payloadLease)
				releaseSpanNativeLeafLogPayloadArena(payloadSlice)
				return nil, err
			}
		}
	}
	waitStart := time.Now()
	acquiredSemaphore := false
	if g != nil && g.sem != nil {
		g.sem <- struct{}{}
		acquiredSemaphore = true
	}
	reservationWait := time.Since(waitStart)
	if metrics != nil && reservationWait > 0 {
		metrics.ZipperLeafLogOutputReservationWaitNs += reservationWait.Nanoseconds()
	}
	var out []page.ChildRef
	var err error
	if prepared {
		out, err = z.persistPreparedLeafPageBatchDataToLog(log, leafPages, payloads, refs, metrics)
	} else {
		out, err = z.persistLeafPageBatchDataToLog(log, leafPages, refs, metrics)
	}
	if acquiredSemaphore {
		<-g.sem
	}
	releaseSpanNativeLeafLogPayloadSlice(payloadLease)
	releaseSpanNativeLeafLogPayloadArena(payloadSlice)
	return out, err
}

func (z *Zipper) applySpanNativeWithPrepared(rootID uint64, ops []batch.Entry, prepared ReadOnlyPrepareResult, opts ApplyOptions, workers int, workerPool *ApplyWorkerPool) (ApplyResult, bool, error) {
	if !validateSpanNativePreparedPlan(ops, prepared, opts) {
		return ApplyResult{}, false, nil
	}

	applyStart := time.Now()
	var metrics adaptive.Metrics
	metrics.ZipperApplyOps = len(ops)
	coordinatorScratch := z.acquireApplyScratch()
	defer z.releaseApplyScratch(coordinatorScratch)

	leafSpans := prepared.LeafSpans
	spanCount := len(leafSpans)
	if workers <= 0 {
		workers = 1
	}
	if spanCount == 1 && workers > 1 && !z.outerLeavesInValueLog && !prepared.Maintenance && (z.outputPageLimit == nil || z.outputPageLimit.max == 0) && len(ops) >= spanNativeSingleSpanParallelMinOps {
		if res, handled, err := z.applySpanNativeSingleSpanParallel(rootID, ops, prepared, opts, workers, workerPool, applyStart, coordinatorScratch); handled {
			return res, true, err
		}
	}
	if workers > spanCount {
		workers = spanCount
	}

	rangeCapacity := workers
	if rangeCapacity > spanCount {
		rangeCapacity = spanCount
	}
	workerRanges := coordinatorScratch.acquireSpanWorkerRanges(rangeCapacity)
	workerRanges = prepared.AppendLeafSpanWorkUnitRanges(workerRanges, workers)
	if len(workerRanges) == 0 {
		workerRanges = append(workerRanges, ReadOnlyLeafSpanWorkerRange{FirstSpan: 0, SpanCount: spanCount, Ops: len(ops)})
	}
	defer coordinatorScratch.releaseSpanWorkerRanges(workerRanges)
	scheduledWorkers := workers
	if scheduledWorkers > len(workerRanges) {
		scheduledWorkers = len(workerRanges)
	}
	if scheduledWorkers <= 0 {
		scheduledWorkers = 1
	}
	outputs := coordinatorScratch.acquireSpanNativeLeafOutputs(spanCount, z.outerLeavesInValueLog)
	defer outputs.release()
	var leafLogOutput *spanNativeLeafLogOutputGate
	if z.outerLeavesInValueLog {
		if z.leafPageLog == nil {
			return ApplyResult{}, true, errors.New("zipper: outer leaves in value log enabled without leaf page log")
		}
		appendLimit := 1
		if concurrent, ok := z.leafPageLog.(LeafPageConcurrentAppendLog); ok && concurrent.ConcurrentLeafPageAppends() {
			appendLimit = scheduledWorkers
		}
		leafLogOutput = newSpanNativeLeafLogOutputGate(appendLimit)
	}
	workerScratches := coordinatorScratch.acquireSpanWorkerScratchSlots(len(workerRanges))
	defer func() {
		for i := range workerScratches {
			z.releaseApplyScratch(workerScratches[i])
			workerScratches[i] = nil
		}
		coordinatorScratch.releaseSpanWorkerScratchSlots(workerScratches)
	}()
	rangeMetrics := coordinatorScratch.acquireSpanRangeMetrics(len(workerRanges))
	defer coordinatorScratch.releaseSpanRangeMetrics(rangeMetrics)
	rangeRetired := coordinatorScratch.acquireSpanRangeRetired(len(workerRanges))
	defer coordinatorScratch.releaseSpanRangeRetired(rangeRetired)
	rangeSplits := coordinatorScratch.acquireSpanRangeSplits(len(workerRanges))
	defer coordinatorScratch.releaseSpanRangeSplits(rangeSplits)
	var rangeOldPointerRefs []PointerRefCounts
	var rangeOldEntriesRemoved []uint64
	if opts.CollectOldPointerRefs {
		rangeOldPointerRefs = make([]PointerRefCounts, len(workerRanges))
		rangeOldEntriesRemoved = make([]uint64, len(workerRanges))
	}
	var firstErr error
	var errOnce sync.Once
	var workerBusyNs atomic.Int64
	var dispatchedTasks atomic.Uint64
	var completedTasks atomic.Uint64
	runRange := func(workerID int, job int) {
		dispatchedTasks.Add(1)
		busyStart := time.Now()
		defer func() {
			workerBusyNs.Add(int64(elapsedNsSince(busyStart)))
			completedTasks.Add(1)
		}()
		workerScratch := z.acquireApplyScratch()
		workerScratches[job] = workerScratch
		workerRange := workerRanges[job]
		end := workerRange.FirstSpan + workerRange.SpanCount
		var localMetrics adaptive.Metrics
		var localRetired []uint64
		var localSplits [][]Split
		releaseLocalSplits := func() {
			if localSplits != nil {
				releaseSpanNativeSplitSlices(localSplits)
				localSplits = nil
			}
		}
		recordFailedRange := func() {
			rangeMetrics[job] = localMetrics
			rangeRetired[job] = localRetired
		}
		var leafPagePersister leafPagePersistSink = leafLogOutput
		targetLeafLog := z.leafPageLog
		if leafLogOutput != nil && scheduledWorkers > 1 {
			laneIndex := workerID + 1
			if laneLog, ok := leafLogOutput.selectedLeafPageLogForWorker(z, laneIndex); ok {
				localMetrics.ZipperLeafLogOutputLaneTaskTotal++
				if laneIndex >= 0 && laneIndex <= adaptive.ZipperLeafLogOutputLaneStatsMax {
					localMetrics.ZipperLeafLogOutputLaneTasks[laneIndex]++
				} else {
					localMetrics.ZipperLeafLogOutputLaneTaskOverflow++
				}
				leafPagePersister = &spanNativeLeafLogOutputLane{gate: leafLogOutput, log: laneLog}
				targetLeafLog = laneLog
			}
		}
		var rangeBatcher *spanNativeRangeLeafBatcher
		if outputs.mode == spanNativeLeafOutputLeafLogs && leafLogOutput != nil && workerRange.SpanCount > 1 && (z.outputPageLimit == nil || z.outputPageLimit.max == 0) {
			if _, ok := targetLeafLog.(LeafPageBatchLog); ok {
				rangeBatcher = acquireSpanNativeRangeLeafBatcher(leafPagePersister)
				defer releaseSpanNativeRangeLeafBatcher(rangeBatcher)
				leafPagePersister = rangeBatcher
			}
		}
		workerApplyCfg := applyRunConfig{maxParallelWorkers: 1, leafPagePersister: leafPagePersister}
		if rangeOldPointerRefs != nil {
			workerApplyCfg.oldPointerRefs = &rangeOldPointerRefs[job]
			workerApplyCfg.oldEntriesRemoved = &rangeOldEntriesRemoved[job]
		}
		for i := workerRange.FirstSpan; i < end; i++ {
			if rangeBatcher != nil && rangeBatcher.count >= spanNativeRangeFlushThreshold {
				if err := rangeBatcher.flush(z, &outputs, localSplits, &localMetrics); err != nil {
					recordFailedRange()
					releaseLocalSplits()
					errOnce.Do(func() { firstErr = err })
					return
				}
			}
			span := leafSpans[i]
			newRef, splits, err := z.writeRecursive(span.Ref, ops[span.PointOpStart:span.PointOpEnd], nil, false, nil, &localMetrics, span.LowKey, span.HighKey, &localRetired, workerScratch, false, workerApplyCfg)
			if err != nil {
				recordFailedRange()
				releaseLocalSplits()
				errOnce.Do(func() { firstErr = err })
				return
			}
			if rangeBatcher != nil && newRef.Kind == page.ChildRefLeafLog && newRef.Log.FileID == spanNativeDeferredFileID {
				rangeBatcher.pending = append(rangeBatcher.pending, spanNativeDeferredPatch{
					spanIdx: i,
					slot:    newRef.Log.SubIndex,
				})
			} else if err := outputs.setRef(i, newRef); err != nil {
				recordFailedRange()
				releaseLocalSplits()
				errOnce.Do(func() {
					firstErr = fmt.Errorf("%w: span %d ref kind %d: %v", ErrSpanNativeOutputOwnership, i, newRef.Kind, err)
				})
				return
			}
			if len(splits) > 0 {
				if localSplits == nil {
					localSplits = acquireSpanNativeSplitSlices(workerRange.SpanCount)
				}
				relSpan := i - workerRange.FirstSpan
				localSplits[relSpan] = splits
				if rangeBatcher != nil {
					for sIdx := range splits {
						ref := splits[sIdx].Ref
						if ref.Kind == page.ChildRefLeafLog && ref.Log.FileID == spanNativeDeferredFileID {
							rangeBatcher.pending = append(rangeBatcher.pending, spanNativeDeferredPatch{
								isSplit:  true,
								relSpan:  relSpan,
								splitIdx: sIdx,
								slot:     ref.Log.SubIndex,
							})
						}
					}
				}
			}
		}
		if rangeBatcher != nil {
			if err := rangeBatcher.flush(z, &outputs, localSplits, &localMetrics); err != nil {
				recordFailedRange()
				releaseLocalSplits()
				errOnce.Do(func() { firstErr = err })
				return
			}
		}
		rangeMetrics[job] = localMetrics
		rangeRetired[job] = localRetired
		if localSplits != nil {
			rangeSplits[job] = spanNativeLeafSplitRange{start: workerRange.FirstSpan, splits: localSplits}
		}
	}
	scheduleStart := time.Now()
	finishScheduleStats := func() {
		waitNs := int64(elapsedNsSince(scheduleStart))
		busyNs := workerBusyNs.Load()
		idleNs := waitNs*int64(scheduledWorkers) - busyNs
		if idleNs < 0 {
			idleNs = 0
		}
		metrics.ZipperSpanNativeWorkerBusyNs += busyNs
		metrics.ZipperSpanNativeWorkerIdleNs += idleNs
		metrics.ZipperSpanNativeWorkerWaitNs += waitNs
		metrics.ZipperSpanNativeReadyTasks += len(workerRanges)
		metrics.ZipperSpanNativeDispatchedTasks += int(dispatchedTasks.Load())
		metrics.ZipperSpanNativeCompletedTasks += int(completedTasks.Load())
		if len(workerRanges) > metrics.ZipperSpanNativeQueueDepthMax {
			metrics.ZipperSpanNativeQueueDepthMax = len(workerRanges)
		}
		metrics.ZipperSpanNativeScheduledWorkers += scheduledWorkers
		if scheduledWorkers > metrics.ZipperSpanNativeScheduledWorkersMax {
			metrics.ZipperSpanNativeScheduledWorkersMax = scheduledWorkers
		}
		recordSpanNativeWorkUnitMetrics(&metrics, workerRanges)
	}
	if workerPool != nil {
		var err error
		if leafLogOutput != nil && scheduledWorkers > 1 {
			err = workerPool.RunSeeded(scheduledWorkers, len(workerRanges), runRange)
		} else {
			err = workerPool.Run(scheduledWorkers, len(workerRanges), runRange)
		}
		if err != nil {
			finishScheduleStats()
			metrics.ZipperApplyWallNs = time.Since(applyStart).Nanoseconds()
			return ApplyResult{Metrics: metrics}, true, err
		}
	} else if scheduledWorkers <= 1 {
		for job := range workerRanges {
			runRange(0, job)
		}
	} else if leafLogOutput != nil {
		var nextJob int64 = int64(scheduledWorkers - 1)
		var wg sync.WaitGroup
		worker := func(workerID int) {
			defer wg.Done()
			if workerID < len(workerRanges) {
				runRange(workerID, workerID)
			}
			for {
				job := int(atomic.AddInt64(&nextJob, 1))
				if job >= len(workerRanges) {
					return
				}
				runRange(workerID, job)
			}
		}
		for workerID := 0; workerID < scheduledWorkers; workerID++ {
			wg.Add(1)
			go worker(workerID)
		}
		wg.Wait()
	} else {
		var nextJob int64 = -1
		var wg sync.WaitGroup
		worker := func(workerID int) {
			defer wg.Done()
			for {
				job := int(atomic.AddInt64(&nextJob, 1))
				if job >= len(workerRanges) {
					return
				}
				runRange(workerID, job)
			}
		}
		for workerID := 0; workerID < scheduledWorkers; workerID++ {
			wg.Add(1)
			go worker(workerID)
		}
		wg.Wait()
	}
	finishScheduleStats()

	var retired []uint64
	for i := range rangeMetrics {
		mergeMetrics(&metrics, &rangeMetrics[i])
		if len(rangeRetired[i]) > 0 {
			retired = append(retired, rangeRetired[i]...)
		}
		if len(rangeSplits[i].splits) > 0 {
			outputs.splitRanges = append(outputs.splitRanges, rangeSplits[i])
		}
	}
	if firstErr != nil {
		metrics.ZipperApplyWallNs = time.Since(applyStart).Nanoseconds()
		return ApplyResult{Metrics: metrics, PendingRetiredPages: retired}, true, firstErr
	}
	var oldPointerRefs PointerRefCounts
	var oldEntriesRemoved uint64
	if opts.CollectOldPointerRefs {
		for i := range rangeOldPointerRefs {
			oldPointerRefs.merge(&rangeOldPointerRefs[i])
			oldEntriesRemoved += rangeOldEntriesRemoved[i]
		}
	}
	rootReduceStart := time.Now()
	newRootID, err := z.reduceSpanNativeRootWithContext(rootID, spanNativeLeafReplacements{spans: prepared.LeafSpans, outputs: &outputs}, &metrics, &retired, coordinatorScratch)
	metrics.ZipperRootReduceNs += time.Since(rootReduceStart).Nanoseconds()
	metrics.ZipperApplyWallNs = time.Since(applyStart).Nanoseconds()
	if err != nil {
		return ApplyResult{Metrics: metrics, PendingRetiredPages: retired}, true, err
	}
	// Collect the reducer's final leaf edges while its prepared spans and
	// outputs are still owned. Append receipts include abandoned intermediate
	// records and cannot prove reachability. The span-native reducer replaces
	// each prepared leaf span with its worker output + splits without leaf
	// coalescing, so both point puts and point deletes yield an exact receipt.
	var raw rawLeafEvidence
	if opts.CollectOldPointerRefs && z.outerLeavesInValueLog && !z.primaryDirectory && rootID != 0 {
		pointOnly := true
		for _, op := range ops {
			if op.Type != batch.OpPut && op.Type != batch.OpDelete {
				pointOnly = false
				break
			}
		}
		if pointOnly {
			for i, span := range prepared.LeafSpans {
				out := outputs.output(i)
				if err := raw.replacement(span.Ref, out.ref, out.splits); err != nil {
					return ApplyResult{Metrics: metrics, PendingRetiredPages: retired}, true, err
				}
			}
			raw.pager, raw.input, raw.output = z.pager, rootID, newRootID
		}
	}
	return ApplyResult{
		rawLeaves:               raw,
		RootID:                  newRootID,
		PendingRetiredPages:     retired,
		Metrics:                 metrics,
		SpanNativeEligible:      true,
		SpanNativeWorkers:       scheduledWorkers,
		SpanNativeUsed:          true,
		OldPointerRefs:          oldPointerRefs,
		OldEntriesRemoved:       oldEntriesRemoved,
		OldPointerRefsCollected: opts.CollectOldPointerRefs,
	}, true, nil
}

type singleSpanChunkResult struct {
	firstRef page.ChildRef
	splits   []Split
}

func (z *Zipper) applySpanNativeSingleSpanParallel(rootID uint64, ops []batch.Entry, prepared ReadOnlyPrepareResult, opts ApplyOptions, workers int, workerPool *ApplyWorkerPool, applyStart time.Time, coordinatorScratch *mergeScratch) (ApplyResult, bool, error) {
	if z.outerLeavesInValueLog {
		return ApplyResult{}, false, nil
	}
	span := prepared.LeafSpans[0]
	if span.PointOpStart != 0 || span.PointOpEnd != len(ops) {
		return ApplyResult{}, false, nil
	}

	// Inspect the single old leaf read-only to find the pure right-append tail
	// (ops strictly greater than oldNode's max key). Fail closed to the normal
	// single-span path on any unexpected condition before writing any output.
	oldNode, _, leafScratch, leafScratchRef, _, err := z.loadNodeRef(span.Ref, coordinatorScratch)
	if err != nil {
		return ApplyResult{}, false, nil
	}
	if oldNode.Type() != page.PageTypeLeaf && oldNode.Type() != 0 {
		if leafScratchRef {
			releaseLeafPageScratch(coordinatorScratch, leafScratch)
		}
		return ApplyResult{}, false, nil
	}
	oldCount := oldNode.Count()
	oldEntryRevisions := oldNode.LeafEntryRevisionsEnabled()
	tailStart := 0
	if oldCount > 0 {
		if coordinatorScratch != nil {
			if keyScratch := coordinatorScratch.acquireNodeKeyScratch(); keyScratch != nil {
				oldNode.SetKeyScratch(keyScratch)
			}
		}
		oldMaxKey, _, keyErr := oldNode.GetLeafKeyFlagsView(oldCount - 1)
		if keyErr == nil {
			tailStart = sort.Search(len(ops), func(i int) bool {
				return bytes.Compare(ops[i].Key, oldMaxKey) > 0
			})
		}
		if coordinatorScratch != nil {
			coordinatorScratch.releaseNodeKeyScratch(oldNode.TakeKeyScratch())
		}
		if keyErr != nil {
			if leafScratchRef {
				releaseLeafPageScratch(coordinatorScratch, leafScratch)
			}
			return ApplyResult{}, false, nil
		}
	}
	if leafScratchRef {
		releaseLeafPageScratch(coordinatorScratch, leafScratch)
	}

	tailCount := len(ops) - tailStart
	if tailCount < spanNativeSingleSpanParallelMinOps {
		return ApplyResult{}, false, nil
	}
	chunks := workers
	maxChunks := tailCount / spanNativeSingleSpanMinOpsPerChunk
	if chunks > maxChunks {
		chunks = maxChunks
	}
	if chunks < 2 {
		return ApplyResult{}, false, nil
	}

	// Partition ops into chunks contiguous slices. Worker 0 merges oldNode with
	// ops[:chunkStarts[1]] where chunkStarts[1] >= tailStart+1 so worker 0's
	// maximum written key is guaranteed to be ops[chunkStarts[1]-1].Key.
	// Workers 1..chunks-1 build pure-new leaves strictly above oldMaxKey.
	chunkStarts := make([]int, chunks+1)
	chunkStarts[0] = 0
	chunkStarts[chunks] = len(ops)
	totalWork := int(oldCount) + len(ops)
	targetPerWorker := (totalWork + chunks - 1) / chunks
	chunk0End := tailStart + 1
	if int(oldCount)+tailStart < targetPerWorker {
		desiredEnd := targetPerWorker - int(oldCount)
		if desiredEnd > chunk0End {
			chunk0End = desiredEnd
		}
	}
	maxChunk0End := len(ops) - (chunks - 1)
	if chunk0End > maxChunk0End {
		chunk0End = maxChunk0End
	}
	chunkStarts[1] = chunk0End
	rem := len(ops) - chunk0End
	remChunks := chunks - 1
	for c := 2; c < chunks; c++ {
		chunkStarts[c] = chunk0End + (rem*(c-1))/remChunks
	}

	var metrics adaptive.Metrics
	metrics.ZipperApplyOps = len(ops)
	scheduledWorkers := chunks

	outputs := coordinatorScratch.acquireSpanNativeLeafOutputs(1, z.outerLeavesInValueLog)
	defer outputs.release()
	var leafLogOutput *spanNativeLeafLogOutputGate
	if z.outerLeavesInValueLog {
		if z.leafPageLog == nil {
			return ApplyResult{}, true, errors.New("zipper: outer leaves in value log enabled without leaf page log")
		}
		// Keep single-span parallel leaf builds on the primary leaf-page log
		// (lane 0) rather than fanning out across worker lanes. Workers still
		// build leaf pages and compact payloads in parallel before serializing
		// appends to z.leafPageLog, preserving primary lane segment creation
		// and dictionary-training sample collection.
		leafLogOutput = newSpanNativeLeafLogOutputGate(1)
	}

	workerScratches := coordinatorScratch.acquireSpanWorkerScratchSlots(chunks)
	defer func() {
		for i := range workerScratches {
			z.releaseApplyScratch(workerScratches[i])
			workerScratches[i] = nil
		}
		coordinatorScratch.releaseSpanWorkerScratchSlots(workerScratches)
	}()
	rangeMetrics := coordinatorScratch.acquireSpanRangeMetrics(chunks)
	defer coordinatorScratch.releaseSpanRangeMetrics(rangeMetrics)
	rangeRetired := coordinatorScratch.acquireSpanRangeRetired(chunks)
	defer coordinatorScratch.releaseSpanRangeRetired(rangeRetired)
	chunkResults := make([]singleSpanChunkResult, chunks)
	chunkBytes := make([]int, chunks)

	var oldPointerRefs PointerRefCounts
	var oldEntriesRemoved uint64
	var firstErr error
	var errOnce sync.Once
	var workerBusyNs atomic.Int64
	var dispatchedTasks atomic.Uint64
	var completedTasks atomic.Uint64

	runChunk := func(workerID int, job int) {
		dispatchedTasks.Add(1)
		busyStart := time.Now()
		defer func() {
			workerBusyNs.Add(int64(elapsedNsSince(busyStart)))
			completedTasks.Add(1)
		}()

		workerScratch := z.acquireApplyScratch()
		workerScratches[job] = workerScratch
		var localMetrics adaptive.Metrics
		var localRetired []uint64

		var leafPagePersister leafPagePersistSink = leafLogOutput
		workerApplyCfg := applyRunConfig{maxParallelWorkers: 1, leafPagePersister: leafPagePersister}
		chunkOps := ops[chunkStarts[job]:chunkStarts[job+1]]
		var bytesInChunk int
		for i := range chunkOps {
			bytesInChunk += readOnlyPrepareEntryBytes(chunkOps[i])
		}
		chunkBytes[job] = bytesInChunk

		var (
			firstRef page.ChildRef
			splits   []Split
			runErr   error
		)
		if job == 0 {
			if opts.CollectOldPointerRefs {
				workerApplyCfg.oldPointerRefs = &oldPointerRefs
				workerApplyCfg.oldEntriesRemoved = &oldEntriesRemoved
			}
			firstRef, splits, runErr = z.writeRecursive(span.Ref, chunkOps, nil, false, nil, &localMetrics, span.LowKey, span.HighKey, &localRetired, workerScratch, false, workerApplyCfg)
		} else {
			firstRef, splits, runErr = z.buildPureNewLeaves(chunkOps, oldEntryRevisions, &localMetrics, workerScratch, workerApplyCfg)
		}
		rangeMetrics[job] = localMetrics
		rangeRetired[job] = localRetired
		if runErr != nil {
			errOnce.Do(func() { firstErr = runErr })
			return
		}
		chunkResults[job] = singleSpanChunkResult{firstRef: firstRef, splits: splits}
	}

	scheduleStart := time.Now()
	finishScheduleStats := func() {
		waitNs := int64(elapsedNsSince(scheduleStart))
		busyNs := workerBusyNs.Load()
		idleNs := waitNs*int64(scheduledWorkers) - busyNs
		if idleNs < 0 {
			idleNs = 0
		}
		metrics.ZipperSpanNativeWorkerBusyNs += busyNs
		metrics.ZipperSpanNativeWorkerIdleNs += idleNs
		metrics.ZipperSpanNativeWorkerWaitNs += waitNs
		metrics.ZipperSpanNativeReadyTasks += chunks
		metrics.ZipperSpanNativeDispatchedTasks += int(dispatchedTasks.Load())
		metrics.ZipperSpanNativeCompletedTasks += int(completedTasks.Load())
		if chunks > metrics.ZipperSpanNativeQueueDepthMax {
			metrics.ZipperSpanNativeQueueDepthMax = chunks
		}
		metrics.ZipperSpanNativeScheduledWorkers += scheduledWorkers
		if scheduledWorkers > metrics.ZipperSpanNativeScheduledWorkersMax {
			metrics.ZipperSpanNativeScheduledWorkersMax = scheduledWorkers
		}
		recordSpanNativeSingleSpanChunkMetrics(&metrics, chunkStarts, chunkBytes)
	}

	if workerPool != nil {
		if runErr := workerPool.Run(scheduledWorkers, chunks, runChunk); runErr != nil {
			finishScheduleStats()
			metrics.ZipperApplyWallNs = time.Since(applyStart).Nanoseconds()
			return ApplyResult{Metrics: metrics}, true, runErr
		}
	} else {
		var wg sync.WaitGroup
		for workerID := 0; workerID < scheduledWorkers; workerID++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				runChunk(id, id)
			}(workerID)
		}
		wg.Wait()
	}
	finishScheduleStats()

	var retired []uint64
	for i := range rangeMetrics {
		mergeMetrics(&metrics, &rangeMetrics[i])
		if len(rangeRetired[i]) > 0 {
			retired = append(retired, rangeRetired[i]...)
		}
	}
	if firstErr != nil {
		metrics.ZipperApplyWallNs = time.Since(applyStart).Nanoseconds()
		return ApplyResult{Metrics: metrics, PendingRetiredPages: retired}, true, firstErr
	}

	if err := outputs.setRef(0, chunkResults[0].firstRef); err != nil {
		metrics.ZipperApplyWallNs = time.Since(applyStart).Nanoseconds()
		return ApplyResult{Metrics: metrics, PendingRetiredPages: retired}, true, fmt.Errorf("%w: span 0 ref kind %d: %v", ErrSpanNativeOutputOwnership, chunkResults[0].firstRef.Kind, err)
	}
	totalSplits := len(chunkResults[0].splits)
	for c := 1; c < chunks; c++ {
		totalSplits += 1 + len(chunkResults[c].splits)
	}
	stitchedSplits := make([]Split, 0, totalSplits)
	for _, s := range chunkResults[0].splits {
		if err := outputs.validateRef(s.Ref); err != nil {
			metrics.ZipperApplyWallNs = time.Since(applyStart).Nanoseconds()
			return ApplyResult{Metrics: metrics, PendingRetiredPages: retired}, true, fmt.Errorf("%w: span 0 split ref kind %d: %v", ErrSpanNativeOutputOwnership, s.Ref.Kind, err)
		}
		stitchedSplits = append(stitchedSplits, s)
	}
	for c := 1; c < chunks; c++ {
		if err := outputs.validateRef(chunkResults[c].firstRef); err != nil {
			metrics.ZipperApplyWallNs = time.Since(applyStart).Nanoseconds()
			return ApplyResult{Metrics: metrics, PendingRetiredPages: retired}, true, fmt.Errorf("%w: span 0 chunk %d ref kind %d: %v", ErrSpanNativeOutputOwnership, c, chunkResults[c].firstRef.Kind, err)
		}
		prevLastKey := ops[chunkStarts[c]-1].Key
		nextFirstKey := ops[chunkStarts[c]].Key
		var sepKey []byte
		if z.indexShortestSeparators && len(prevLastKey) > 0 {
			sepKey = coordinatorScratch.shortestSplitKey(prevLastKey, nextFirstKey)
		} else {
			sepKey = coordinatorScratch.cloneSplitKey(nextFirstKey)
		}
		stitchedSplits = append(stitchedSplits, Split{Key: sepKey, Ref: chunkResults[c].firstRef})
		for _, s := range chunkResults[c].splits {
			if err := outputs.validateRef(s.Ref); err != nil {
				metrics.ZipperApplyWallNs = time.Since(applyStart).Nanoseconds()
				return ApplyResult{Metrics: metrics, PendingRetiredPages: retired}, true, fmt.Errorf("%w: span 0 chunk %d split ref kind %d: %v", ErrSpanNativeOutputOwnership, c, s.Ref.Kind, err)
			}
			stitchedSplits = append(stitchedSplits, s)
		}
	}
	if len(stitchedSplits) > 0 {
		singleSplitSlice := acquireSpanNativeSplitSlices(1)
		singleSplitSlice[0] = stitchedSplits
		outputs.splitRanges = append(outputs.splitRanges, spanNativeLeafSplitRange{start: 0, splits: singleSplitSlice})
	}

	rootReduceStart := time.Now()
	newRootID, err := z.reduceSpanNativeRootWithContext(rootID, spanNativeLeafReplacements{spans: prepared.LeafSpans, outputs: &outputs}, &metrics, &retired, coordinatorScratch)
	metrics.ZipperRootReduceNs += time.Since(rootReduceStart).Nanoseconds()
	metrics.ZipperApplyWallNs = time.Since(applyStart).Nanoseconds()
	if err != nil {
		return ApplyResult{Metrics: metrics, PendingRetiredPages: retired}, true, err
	}

	var raw rawLeafEvidence
	if opts.CollectOldPointerRefs && z.outerLeavesInValueLog && !z.primaryDirectory && rootID != 0 {
		out := outputs.output(0)
		if err := raw.replacement(span.Ref, out.ref, out.splits); err != nil {
			return ApplyResult{Metrics: metrics, PendingRetiredPages: retired}, true, err
		}
		raw.pager, raw.input, raw.output = z.pager, rootID, newRootID
	}

	return ApplyResult{
		rawLeaves:               raw,
		RootID:                  newRootID,
		PendingRetiredPages:     retired,
		Metrics:                 metrics,
		SpanNativeEligible:      true,
		SpanNativeWorkers:       scheduledWorkers,
		SpanNativeUsed:          true,
		OldPointerRefs:          oldPointerRefs,
		OldEntriesRemoved:       oldEntriesRemoved,
		OldPointerRefsCollected: opts.CollectOldPointerRefs,
	}, true, nil
}

func recordSpanNativeSingleSpanChunkMetrics(metrics *adaptive.Metrics, chunkStarts []int, chunkBytes []int) {
	if metrics == nil || len(chunkStarts) < 2 {
		return
	}
	chunks := len(chunkStarts) - 1
	metrics.ZipperSpanNativeTaskSpansTotal += 1
	if metrics.ZipperSpanNativeTaskSpansMin == 0 || 1 < metrics.ZipperSpanNativeTaskSpansMin {
		metrics.ZipperSpanNativeTaskSpansMin = 1
	}
	if 1 > metrics.ZipperSpanNativeTaskSpansMax {
		metrics.ZipperSpanNativeTaskSpansMax = 1
	}
	metrics.ZipperSpanNativeSingleSpanTasks += chunks
	for c := 0; c < chunks; c++ {
		cOps := chunkStarts[c+1] - chunkStarts[c]
		cBytes := chunkBytes[c]
		metrics.ZipperSpanNativeTaskOpsTotal += cOps
		metrics.ZipperSpanNativeTaskBytesTotal += cBytes
		if c == 0 || cOps < metrics.ZipperSpanNativeTaskOpsMin {
			metrics.ZipperSpanNativeTaskOpsMin = cOps
		}
		if cOps > metrics.ZipperSpanNativeTaskOpsMax {
			metrics.ZipperSpanNativeTaskOpsMax = cOps
		}
		if c == 0 || cBytes < metrics.ZipperSpanNativeTaskBytesMin {
			metrics.ZipperSpanNativeTaskBytesMin = cBytes
		}
		if cBytes > metrics.ZipperSpanNativeTaskBytesMax {
			metrics.ZipperSpanNativeTaskBytesMax = cBytes
		}
	}
}

// buildPureNewLeaves builds one or more leaf pages from a non-empty sorted
// slice of pure point puts (no existing old leaf entries, no deletes). Each
// emitted page is counted as a split page relative to the parent span.
func (z *Zipper) buildPureNewLeaves(ops []batch.Entry, entryRevisions bool, metrics *adaptive.Metrics, scratch *mergeScratch, cfg applyRunConfig) (page.ChildRef, []Split, error) {
	if len(ops) == 0 {
		return page.ChildRef{}, nil, errors.New("zipper: buildPureNewLeaves called with empty ops")
	}

	var (
		firstRef                page.ChildRef
		splits                  []Split
		splitSegment            mergeSplitSegment
		pendingSplitIdx         = -1
		pendingLeafPagePersists []pendingLeafPagePersist
		currentOuterLeafData    *outerLeafBuildPage
		currentOuterLeafPooled  bool
	)
	batchLeafPagePersists := z.outerLeavesInValueLog
	defer func() {
		if currentOuterLeafPooled && currentOuterLeafData != nil && scratch != nil {
			scratch.releaseOuterLeafBuildPage(currentOuterLeafData)
			currentOuterLeafData = nil
			currentOuterLeafPooled = false
		}
		for i := range pendingLeafPagePersists {
			if pendingLeafPagePersists[i].pooled != nil && scratch != nil {
				scratch.releaseOuterLeafBuildPage(pendingLeafPagePersists[i].pooled)
				pendingLeafPagePersists[i].pooled = nil
			}
		}
		if scratch != nil {
			scratch.releasePendingLeafPagePersists(pendingLeafPagePersists)
		}
	}()

	var (
		firstPageID uint64
		firstData   []byte
		err         error
	)
	if z.outerLeavesInValueLog {
		currentOuterLeafData = scratch.acquireOuterLeafBuildPage()
		currentOuterLeafPooled = true
		firstData = currentOuterLeafData.buf[:]
	} else {
		firstPageID, err = z.allocator.Alloc(0)
		if err != nil {
			return page.ChildRef{}, nil, err
		}
		firstData, err = z.pager.GetForWrite(firstPageID)
		if err != nil {
			return page.ChildRef{}, nil, err
		}
		firstRef = page.PageChildRef(firstPageID)
	}

	builder := z.newPooledLeafBuilderWithEntryRevisions(firstData, ops, entryRevisions)
	defer releasePooledLeafBuilder(builder)
	builder.SetPageID(firstPageID)

	persistCurrent := func() error {
		builder.FinishNoNode()
		metrics.IndexWriteBytes += page.PageSize
		metrics.LeafFill += float64(page.PageSize-builder.FreeSpace()) / float64(page.PageSize)
		recordZipperLeafPageWrite(metrics, z.outerLeavesInValueLog)
		metrics.Splits++

		if batchLeafPagePersists {
			if pendingLeafPagePersists == nil && scratch != nil {
				pendingLeafPagePersists = scratch.acquirePendingLeafPagePersists(mergePendingLeafPersistInit)
			}
			pending := pendingLeafPagePersist{
				data:     builder.Data(),
				splitIdx: pendingSplitIdx,
				root:     pendingSplitIdx < 0,
			}
			if currentOuterLeafPooled {
				pending.pooled = currentOuterLeafData
				currentOuterLeafPooled = false
				currentOuterLeafData = nil
			}
			pendingLeafPagePersists = append(pendingLeafPagePersists, pending)
			return nil
		}

		nodeRef, persistErr := z.persistLeafPageWithConfigAndCacheOwnership(builder, metrics, cfg, leafPageCacheClone)
		if persistErr != nil {
			return persistErr
		}
		recordZipperLeafLogPageRecordHintWrite(metrics, nodeRef)
		if pendingSplitIdx < 0 {
			firstRef = nodeRef
		} else if pendingSplitIdx < len(splits) {
			splits[pendingSplitIdx].Ref = nodeRef
		}
		return nil
	}

	var (
		prevLeafKeyStack [64]byte
		prevLeafKeyBuf   = prevLeafKeyStack[:0]
		hasPrevLeafKey   bool
	)
	trackPrevLeafKeyPerEntry := z.indexShortestSeparators && (!z.leafPrefixCompression || z.adaptiveLeafEncoding)

	for opIdx := 0; opIdx < len(ops); opIdx++ {
		op := ops[opIdx]
		if op.Type != batch.OpPut {
			continue
		}
		key := op.Key
		var val []byte
		var valPtr page.ValuePtr
		var flags byte
		if op.IsPtr {
			flags = node.FlagPointer
			valPtr = op.ValuePtr
		} else {
			flags = node.FlagInline
			val = op.Value
		}
		revision := op.Revision

		reserve := z.leafReserveBytes
		if builder.Count() == 0 {
			reserve = 0
		}
		addErr := builder.TryAddLeafEntryWithRevisionReserve(key, val, flags, valPtr, revision, reserve)
		if addErr == node.ErrNodeFull {
			allocHint := uint64(0)
			if !z.outerLeavesInValueLog {
				allocHint = builder.PageID()
			}
			targetEntryRevisions := builder.LeafEntryRevisionsEnabled()
			if z.indexShortestSeparators && !trackPrevLeafKeyPerEntry {
				if prev := builder.LeafPrevKey(); len(prev) > 0 {
					prevLeafKeyBuf = append(prevLeafKeyBuf[:0], prev...)
					hasPrevLeafKey = true
				} else {
					hasPrevLeafKey = false
				}
			}

			if err := persistCurrent(); err != nil {
				return page.ChildRef{}, nil, err
			}

			var (
				sid    uint64
				sdata  []byte
				splitE Split
			)
			if z.outerLeavesInValueLog {
				currentOuterLeafData = scratch.acquireOuterLeafBuildPage()
				currentOuterLeafPooled = true
				sdata = currentOuterLeafData.buf[:]
			} else {
				sid, err = z.allocator.Alloc(allocHint)
				if err != nil {
					return page.ChildRef{}, nil, err
				}
				sdata, err = z.pager.GetForWrite(sid)
				if err != nil {
					return page.ChildRef{}, nil, err
				}
				splitE.Ref = page.PageChildRef(sid)
			}

			builder.ResetWithOptions(sdata, page.PageTypeLeaf, z.leafBuilderOptionsWithEntryRevisions(ops[opIdx:], targetEntryRevisions))
			builder.SetPageID(sid)

			if z.indexShortestSeparators && hasPrevLeafKey {
				splitE.Key = scratch.shortestSplitKey(prevLeafKeyBuf, key)
			} else {
				splitE.Key = scratch.cloneSplitKey(key)
			}
			if splits == nil {
				splitSegment = newMergeSplitSegment(scratch)
				splits = splitSegment.data
			}
			splits = splitSegment.append(splitE)
			pendingSplitIdx = len(splits) - 1

			addErr = builder.TryAddLeafEntryWithRevisionReserve(key, val, flags, valPtr, revision, 0)
			if addErr != nil {
				entrySize := builder.LeafEntrySize(key, val, flags)
				if revision != page.LegacyEntryRevision && !builder.LeafEntryRevisionsEnabled() {
					entrySize = builder.LeafEntrySizeWithRevision(key, val, flags, revision)
				}
				return page.ChildRef{}, nil, fmt.Errorf("zipper: pure-new leaf split retry key_len=%d val_len=%d flags=%d entry_size=%d free=%d: %w", len(key), len(val), flags, entrySize, builder.FreeSpace(), addErr)
			}
		} else if addErr != nil {
			return page.ChildRef{}, nil, addErr
		}
		if trackPrevLeafKeyPerEntry {
			prevLeafKeyBuf = append(prevLeafKeyBuf[:0], key...)
			hasPrevLeafKey = true
		}
	}

	if err := persistCurrent(); err != nil {
		return page.ChildRef{}, nil, err
	}

	if len(pendingLeafPagePersists) == 1 {
		pending := pendingLeafPagePersists[0]
		ref, persistErr := z.persistLeafPageDataWithConfig(pending.data, metrics, cfg)
		if persistErr != nil {
			return page.ChildRef{}, nil, persistErr
		}
		recordZipperLeafLogPageRecordHintWrite(metrics, ref)
		if pending.root {
			firstRef = ref
		} else if pending.splitIdx >= 0 && pending.splitIdx < len(splits) {
			splits[pending.splitIdx].Ref = ref
		}
	} else if len(pendingLeafPagePersists) > 1 {
		var leafPages [][]byte
		if scratch != nil {
			leafPages = scratch.acquireLeafPageBatch(len(pendingLeafPagePersists))
		} else {
			leafPages = make([][]byte, 0, len(pendingLeafPagePersists))
		}
		leafPages = leafPages[:len(pendingLeafPagePersists)]
		for i := range pendingLeafPagePersists {
			leafPages[i] = pendingLeafPagePersists[i].data
		}
		var refScratch []page.ChildRef
		if scratch != nil {
			refScratch = scratch.acquireChildRefBatch(len(pendingLeafPagePersists))
		}
		refs, persistErr := z.persistLeafPageBatchDataToWithConfig(leafPages, refScratch, metrics, cfg)
		if scratch != nil {
			scratch.releaseLeafPageBatch(leafPages)
		}
		if persistErr != nil {
			if scratch != nil {
				scratch.releaseChildRefBatch(refScratch)
			}
			return page.ChildRef{}, nil, persistErr
		}
		if len(refs) != len(pendingLeafPagePersists) {
			if scratch != nil {
				scratch.releaseChildRefBatch(refs)
			}
			return page.ChildRef{}, nil, fmt.Errorf("zipper: leaf page batch returned %d refs for %d pages", len(refs), len(pendingLeafPagePersists))
		}
		for i, pending := range pendingLeafPagePersists {
			ref := refs[i]
			recordZipperLeafLogPageRecordHintWrite(metrics, ref)
			if pending.root {
				firstRef = ref
				continue
			}
			if pending.splitIdx >= 0 && pending.splitIdx < len(splits) {
				splits[pending.splitIdx].Ref = ref
			}
		}
		if scratch != nil {
			scratch.releaseChildRefBatch(refs)
		}
	}

	return firstRef, splits, nil
}

func recordSpanNativeWorkUnitMetrics(metrics *adaptive.Metrics, ranges []ReadOnlyLeafSpanWorkerRange) {
	if metrics == nil || len(ranges) == 0 {
		return
	}
	observed := 0
	for i := range ranges {
		r := ranges[i]
		if r.SpanCount <= 0 {
			continue
		}
		metrics.ZipperSpanNativeTaskSpansTotal += r.SpanCount
		metrics.ZipperSpanNativeTaskOpsTotal += r.Ops
		metrics.ZipperSpanNativeTaskBytesTotal += r.Bytes
		if observed == 0 || r.SpanCount < metrics.ZipperSpanNativeTaskSpansMin {
			metrics.ZipperSpanNativeTaskSpansMin = r.SpanCount
		}
		if r.SpanCount > metrics.ZipperSpanNativeTaskSpansMax {
			metrics.ZipperSpanNativeTaskSpansMax = r.SpanCount
		}
		if observed == 0 || r.Ops < metrics.ZipperSpanNativeTaskOpsMin {
			metrics.ZipperSpanNativeTaskOpsMin = r.Ops
		}
		if r.Ops > metrics.ZipperSpanNativeTaskOpsMax {
			metrics.ZipperSpanNativeTaskOpsMax = r.Ops
		}
		if observed == 0 || r.Bytes < metrics.ZipperSpanNativeTaskBytesMin {
			metrics.ZipperSpanNativeTaskBytesMin = r.Bytes
		}
		if r.Bytes > metrics.ZipperSpanNativeTaskBytesMax {
			metrics.ZipperSpanNativeTaskBytesMax = r.Bytes
		}
		if r.SpanCount == 1 {
			metrics.ZipperSpanNativeSingleSpanTasks++
		}
		observed++
	}
}

func validateSpanNativePreparedPlan(ops []batch.Entry, prepared ReadOnlyPrepareResult, opts ApplyOptions) bool {
	if prepared.OmitKeys || prepared.DeleteRanges != 0 || prepared.ColdBuild || !prepared.ExactLeafSpans || len(prepared.LeafSpans) == 0 {
		return false
	}
	if prepared.Maintenance && !(opts.SpanNativeAllowMaintenancePointOps && prepared.PointOps > 0) {
		return false
	}
	spans := prepared.LeafSpans
	expectedPointStart := 0
	var prevHigh []byte
	for i := range spans {
		span := spans[i]
		if span.DeleteRangeStart != span.DeleteRangeEnd || span.PointOpStart < 0 || span.PointOpEnd < 0 || span.PointOpStart != expectedPointStart || span.PointOpEnd > len(ops) || span.PointOpEnd <= span.PointOpStart {
			return false
		}
		if span.LowKey != nil && span.HighKey != nil && bytes.Compare(span.LowKey, span.HighKey) >= 0 {
			return false
		}
		if i > 0 {
			if prevHigh == nil || span.LowKey == nil || bytes.Compare(span.LowKey, prevHigh) < 0 {
				return false
			}
		}
		if span.LowKey != nil && bytes.Compare(ops[span.PointOpStart].Key, span.LowKey) < 0 {
			return false
		}
		if span.HighKey != nil && bytes.Compare(ops[span.PointOpEnd-1].Key, span.HighKey) >= 0 {
			return false
		}
		prevHigh = span.HighKey
		expectedPointStart = span.PointOpEnd
	}
	return expectedPointStart == len(ops)
}

type spanNativeLeafOutput struct {
	ref    page.ChildRef
	splits []Split
}

type spanNativeLeafOutputMode uint8

const (
	spanNativeLeafOutputPages spanNativeLeafOutputMode = iota
	spanNativeLeafOutputLeafLogs
)

type spanNativeLeafSplitRange struct {
	start  int
	splits [][]Split
}

type spanNativeLeafOutputs struct {
	mode        spanNativeLeafOutputMode
	pageIDs     []uint64
	leafLogRefs []byte
	splitRanges []spanNativeLeafSplitRange
}

const spanNativeOutputPoolKeep = 8

var (
	spanNativeLogRefPool     spanNativeByteSlicePool
	spanNativePageIDPool     spanNativeUint64SlicePool
	spanNativeSplitSlicePool spanNativeSplitSlicePoolType
)

type spanNativeByteSlicePool struct {
	mu   sync.Mutex
	bufs [][]byte
}

func (p *spanNativeByteSlicePool) get(size int) []byte {
	if size <= 0 {
		return nil
	}
	p.mu.Lock()
	for i := len(p.bufs) - 1; i >= 0; i-- {
		buf := p.bufs[i]
		if cap(buf) >= size {
			last := len(p.bufs) - 1
			p.bufs[i] = p.bufs[last]
			p.bufs[last] = nil
			p.bufs = p.bufs[:last]
			p.mu.Unlock()
			return buf[:size]
		}
	}
	p.mu.Unlock()
	return make([]byte, size)
}

func (p *spanNativeByteSlicePool) put(buf []byte, maxCap int) {
	if cap(buf) == 0 || cap(buf) > maxCap {
		return
	}
	p.mu.Lock()
	if len(p.bufs) < spanNativeOutputPoolKeep {
		p.bufs = append(p.bufs, buf[:0])
	}
	p.mu.Unlock()
}

type spanNativeUint64SlicePool struct {
	mu   sync.Mutex
	bufs [][]uint64
}

func (p *spanNativeUint64SlicePool) get(size int) []uint64 {
	if size <= 0 {
		return nil
	}
	p.mu.Lock()
	for i := len(p.bufs) - 1; i >= 0; i-- {
		buf := p.bufs[i]
		if cap(buf) >= size {
			last := len(p.bufs) - 1
			p.bufs[i] = p.bufs[last]
			p.bufs[last] = nil
			p.bufs = p.bufs[:last]
			p.mu.Unlock()
			return buf[:size]
		}
	}
	p.mu.Unlock()
	return make([]uint64, size)
}

func (p *spanNativeUint64SlicePool) put(buf []uint64, maxCap int) {
	if cap(buf) == 0 || cap(buf) > maxCap {
		return
	}
	p.mu.Lock()
	if len(p.bufs) < spanNativeOutputPoolKeep {
		p.bufs = append(p.bufs, buf[:0])
	}
	p.mu.Unlock()
}

type spanNativeSplitSlicePoolType struct {
	mu   sync.Mutex
	bufs [][][]Split
}

func acquireSpanNativeSplitSlices(size int) [][]Split {
	if size <= 0 {
		return nil
	}
	spanNativeSplitSlicePool.mu.Lock()
	for i := len(spanNativeSplitSlicePool.bufs) - 1; i >= 0; i-- {
		buf := spanNativeSplitSlicePool.bufs[i]
		if cap(buf) >= size {
			last := len(spanNativeSplitSlicePool.bufs) - 1
			spanNativeSplitSlicePool.bufs[i] = spanNativeSplitSlicePool.bufs[last]
			spanNativeSplitSlicePool.bufs[last] = nil
			spanNativeSplitSlicePool.bufs = spanNativeSplitSlicePool.bufs[:last]
			spanNativeSplitSlicePool.mu.Unlock()
			return buf[:size]
		}
	}
	spanNativeSplitSlicePool.mu.Unlock()
	return make([][]Split, size)
}

func releaseSpanNativeSplitSlices(buf [][]Split) {
	if cap(buf) == 0 || cap(buf) > mergeSpanNativeOutputKeepCap {
		return
	}
	clear(buf)
	spanNativeSplitSlicePool.mu.Lock()
	if len(spanNativeSplitSlicePool.bufs) < spanNativeOutputPoolKeep {
		spanNativeSplitSlicePool.bufs = append(spanNativeSplitSlicePool.bufs, buf[:0])
	}
	spanNativeSplitSlicePool.mu.Unlock()
}

func (s *mergeScratch) acquireSpanNativeLeafOutputs(count int, leafLogs bool) spanNativeLeafOutputs {
	if count <= 0 {
		return spanNativeLeafOutputs{}
	}
	if leafLogs {
		bytesNeeded := count * page.LogRecordRefSize
		return spanNativeLeafOutputs{mode: spanNativeLeafOutputLeafLogs, leafLogRefs: spanNativeLogRefPool.get(bytesNeeded)}
	}
	return spanNativeLeafOutputs{mode: spanNativeLeafOutputPages, pageIDs: spanNativePageIDPool.get(count)}
}

func (o *spanNativeLeafOutputs) release() {
	if o == nil {
		return
	}
	switch o.mode {
	case spanNativeLeafOutputLeafLogs:
		spanNativeLogRefPool.put(o.leafLogRefs, mergeSpanNativeOutputLogKeepBytes)
	case spanNativeLeafOutputPages:
		spanNativePageIDPool.put(o.pageIDs, mergeSpanNativeOutputPageKeepCap)
	}
	for i := range o.splitRanges {
		releaseSpanNativeSplitSlices(o.splitRanges[i].splits)
		o.splitRanges[i] = spanNativeLeafSplitRange{}
	}
	*o = spanNativeLeafOutputs{}
}

func (o *spanNativeLeafOutputs) validateRef(ref page.ChildRef) error {
	if o == nil {
		return page.ErrInvalidPageType
	}
	switch o.mode {
	case spanNativeLeafOutputLeafLogs:
		if ref.Kind != page.ChildRefLeafLog {
			return page.ErrInvalidPageType
		}
		return nil
	case spanNativeLeafOutputPages:
		if ref.Kind != page.ChildRefPage {
			return page.ErrInvalidPageType
		}
		return nil
	default:
		return page.ErrInvalidPageType
	}
}

func (o *spanNativeLeafOutputs) setRef(index int, ref page.ChildRef) error {
	if o == nil || index < 0 {
		return page.ErrInvalidPageType
	}
	switch o.mode {
	case spanNativeLeafOutputLeafLogs:
		if ref.Kind != page.ChildRefLeafLog {
			return page.ErrInvalidPageType
		}
		offset := index * page.LogRecordRefSize
		if offset < 0 || offset+page.LogRecordRefSize > len(o.leafLogRefs) {
			return page.ErrInvalidPageType
		}
		page.EncodeLogRecordRef(o.leafLogRefs[offset:offset+page.LogRecordRefSize], ref.Log)
		return nil
	case spanNativeLeafOutputPages:
		if ref.Kind != page.ChildRefPage || index >= len(o.pageIDs) {
			return page.ErrInvalidPageType
		}
		o.pageIDs[index] = ref.Page
		return nil
	default:
		return page.ErrInvalidPageType
	}
}

func (o *spanNativeLeafOutputs) output(index int) spanNativeLeafOutput {
	if o == nil || index < 0 {
		return spanNativeLeafOutput{}
	}
	out := spanNativeLeafOutput{splits: o.splits(index)}
	switch o.mode {
	case spanNativeLeafOutputLeafLogs:
		offset := index * page.LogRecordRefSize
		if offset >= 0 && offset+page.LogRecordRefSize <= len(o.leafLogRefs) {
			out.ref = page.LeafLogChildRef(page.DecodeLogRecordRef(o.leafLogRefs[offset : offset+page.LogRecordRefSize]))
		}
	case spanNativeLeafOutputPages:
		if index < len(o.pageIDs) {
			out.ref = page.PageChildRef(o.pageIDs[index])
		}
	}
	return out
}

func (o *spanNativeLeafOutputs) splits(index int) []Split {
	if o == nil || len(o.splitRanges) == 0 {
		return nil
	}
	for i := range o.splitRanges {
		r := &o.splitRanges[i]
		if index < r.start {
			return nil
		}
		local := index - r.start
		if local >= 0 && local < len(r.splits) {
			return r.splits[local]
		}
	}
	return nil
}

type spanNativeLeafReplacements struct {
	spans   []ReadOnlyLeafSpan
	outputs *spanNativeLeafOutputs
	start   int
}

func (r spanNativeLeafReplacements) len() int {
	return len(r.spans)
}

func (r spanNativeLeafReplacements) output(index int) spanNativeLeafOutput {
	if r.outputs == nil || index < 0 || index >= len(r.spans) {
		return spanNativeLeafOutput{}
	}
	return r.outputs.output(r.start + index)
}

func (r spanNativeLeafReplacements) slice(start, end int) spanNativeLeafReplacements {
	return spanNativeLeafReplacements{spans: r.spans[start:end], outputs: r.outputs, start: r.start + start}
}

func (z *Zipper) reduceSpanNativeRootWithContext(rootID uint64, replacements spanNativeLeafReplacements, metrics *adaptive.Metrics, retired *[]uint64, scratch *mergeScratch) (uint64, error) {
	if replacements.len() == 0 {
		return 0, page.ErrInvalidPageType
	}
	defer scratch.resetInternalKeyScratch()
	if spanNativeReplacementsCoverWholeRoot(replacements) {
		if err := z.retireSpanNativeWholeRootInternalPages(rootID, replacements, retired, scratch); err != nil {
			return 0, err
		}
		if replacements.len() == 1 {
			out := replacements.output(0)
			if len(out.splits) == 0 {
				var one [1]Split
				one[0] = spanNativeReplacementHeadSplit(replacements.spans[0], out)
				return z.reduceSpanNativeRootWithScratch(one[:], metrics, scratch)
			}
		}
		refCap := replacements.len()
		for i := 0; i < replacements.len(); i++ {
			refCap += len(replacements.output(i).splits)
		}
		refs := scratch.acquireSpanRootRefs(refCap)
		defer scratch.releaseSpanRootRefs(refs)
		for i := 0; i < replacements.len(); i++ {
			out := replacements.output(i)
			refs = append(refs, spanNativeReplacementHeadSplit(replacements.spans[i], out))
			refs = append(refs, out.splits...)
		}
		return z.reduceSpanNativeRootWithScratch(refs, metrics, scratch)
	}
	ref, splits, changed, err := z.stitchSpanNativeRecursive(page.PageChildRef(rootID), nil, nil, replacements, metrics, retired, scratch)
	if err != nil {
		return 0, err
	}
	if !changed {
		return 0, fmt.Errorf("%w: no replacement changed root", ErrSpanNativeReducerValidation)
	}
	if len(splits) == 0 {
		var one [1]Split
		one[0] = Split{Key: []byte{}, Ref: ref}
		return z.reduceSpanNativeRootWithScratch(one[:], metrics, scratch)
	}
	refs := scratch.acquireSpanRootRefs(len(splits) + 1)
	defer scratch.releaseSpanRootRefs(refs)
	refs = append(refs, Split{Key: []byte{}, Ref: ref})
	refs = append(refs, splits...)
	return z.reduceSpanNativeRootWithScratch(refs, metrics, scratch)
}

func spanNativeReplacementHeadSplit(span ReadOnlyLeafSpan, output spanNativeLeafOutput) Split {
	spanKey := span.LowKey
	if spanKey == nil {
		spanKey = []byte{}
	}
	return Split{Key: spanKey, Ref: output.ref}
}

func spanNativeReplacementParentKey(currentKey []byte, replacements spanNativeLeafReplacements) []byte {
	if replacements.len() == 0 {
		return currentKey
	}
	low := replacements.spans[0].LowKey
	if low == nil {
		return []byte{}
	}
	if currentKey == nil || bytes.Compare(low, currentKey) < 0 {
		return low
	}
	return currentKey
}

func (z *Zipper) retireSpanNativeWholeRootInternalPages(rootID uint64, replacements spanNativeLeafReplacements, retired *[]uint64, scratch *mergeScratch) error {
	if retired == nil || replacements.len() == 0 {
		return nil
	}
	spanIdx := 0
	var walk func(page.ChildRef) error
	walk = func(ref page.ChildRef) error {
		if spanIdx < replacements.len() && replacements.spans[spanIdx].Ref == ref {
			spanIdx++
			return nil
		}
		if ref.Kind != page.ChildRefPage {
			return nil
		}
		oldNode, oldFromPager, leafScratch, leafScratchRef, _, err := z.loadNodeRef(ref, scratch)
		if err != nil {
			return err
		}
		if leafScratchRef {
			defer releaseLeafPageScratch(scratch, leafScratch)
		}
		switch oldNode.Type() {
		case page.PageTypeLeaf, 0:
			return nil
		case page.PageTypeInternal:
			if oldFromPager && ref.Page != 0 {
				*retired = append(*retired, ref.Page)
			}
			for i := uint16(0); i < oldNode.Count(); i++ {
				childRef, err := oldNode.GetInternalChildRef(i)
				if err != nil {
					return err
				}
				if err := walk(childRef); err != nil {
					return err
				}
			}
			return nil
		default:
			return page.ErrInvalidPageType
		}
	}
	if err := walk(page.PageChildRef(rootID)); err != nil {
		return err
	}
	if spanIdx != replacements.len() {
		return fmt.Errorf("%w: whole-root replacement coverage mismatch", ErrSpanNativeReducerValidation)
	}
	return nil
}

func spanNativeReplacementsCoverWholeRoot(replacements spanNativeLeafReplacements) bool {
	if replacements.len() == 0 || replacements.spans[0].LowKey != nil || replacements.spans[replacements.len()-1].HighKey != nil {
		return false
	}
	prevHigh := replacements.spans[0].HighKey
	for i := 1; i < replacements.len(); i++ {
		if !bytes.Equal(replacements.spans[i].LowKey, prevHigh) {
			return false
		}
		prevHigh = replacements.spans[i].HighKey
	}
	return true
}

func (z *Zipper) stitchSpanNativeRecursive(ref page.ChildRef, low, high []byte, replacements spanNativeLeafReplacements, metrics *adaptive.Metrics, retired *[]uint64, scratch *mergeScratch) (page.ChildRef, []Split, bool, error) {
	oldNode, oldFromPager, leafScratch, leafScratchRef, loadSource, err := z.loadNodeRef(ref, scratch)
	if err != nil {
		return page.ChildRef{}, nil, false, err
	}
	recordZipperNodeLoad(metrics, ref, oldNode, loadSource)
	if leafScratchRef {
		defer releaseLeafPageScratch(scratch, leafScratch)
	}

	switch oldNode.Type() {
	case page.PageTypeLeaf, 0:
		for i := 0; i < replacements.len(); i++ {
			if replacements.spans[i].Ref == ref {
				out := replacements.output(i)
				return out.ref, out.splits, true, nil
			}
		}
		return ref, nil, false, nil
	case page.PageTypeInternal:
		count := oldNode.Count()
		copyKeys := oldNode.InternalKeysScratchBacked()
		writer := spanNativeSplitLevelWriter{z: z, metrics: metrics, scratch: scratch}
		defer writer.abort()
		changed := false
		replacementIdx := 0
		for i := uint16(0); i < count; i++ {
			key, childRef, err := oldNode.GetInternalEntryRefView(i)
			if err != nil {
				return page.ChildRef{}, nil, false, err
			}
			if key == nil {
				key = []byte{}
			} else if copyKeys {
				// The empty left-edge separator is present; nil means absent
				// to spanNativeReplacementParentKey and would shift the fence.
				key = scratch.cloneInternalKey(key)
			}
			childLow := low
			if len(key) != 0 {
				childLow = key
			}
			childHigh := high
			if i+1 < count {
				nextKey, _, err := oldNode.GetInternalEntryRefView(i + 1)
				if err != nil {
					return page.ChildRef{}, nil, false, err
				}
				if nextKey == nil {
					nextKey = []byte{}
				} else if copyKeys {
					nextKey = scratch.cloneInternalKey(nextKey)
				}
				childHigh = nextKey
			}

			for replacementIdx < replacements.len() && spanNativeReplacementBeforeRange(replacements.spans[replacementIdx], childLow) {
				replacementIdx++
			}
			childReplacementStart := replacementIdx
			childReplacementEnd := childReplacementStart
			for childReplacementEnd < replacements.len() && spanNativeReplacementOverlapsRange(replacements.spans[childReplacementEnd], childLow, childHigh) {
				childReplacementEnd++
			}
			childReplacements := replacements.slice(childReplacementStart, childReplacementEnd)
			replacementIdx = childReplacementEnd
			if childReplacements.len() == 0 {
				if err := writer.append(Split{Key: key, Ref: childRef}); err != nil {
					return page.ChildRef{}, nil, false, err
				}
				continue
			}
			if childReplacements.len() == 1 && childReplacements.spans[0].Ref == childRef {
				changed = true
				out := childReplacements.output(0)
				if err := writer.append(Split{Key: spanNativeReplacementParentKey(key, childReplacements), Ref: out.ref}); err != nil {
					return page.ChildRef{}, nil, false, err
				}
				for _, s := range out.splits {
					if err := writer.append(s); err != nil {
						return page.ChildRef{}, nil, false, err
					}
				}
				continue
			}

			newRef, childSplits, childChanged, err := z.stitchSpanNativeRecursive(childRef, childLow, childHigh, childReplacements, metrics, retired, scratch)
			if err != nil {
				return page.ChildRef{}, nil, false, err
			}
			if !childChanged {
				return page.ChildRef{}, nil, false, fmt.Errorf("%w: replacement span did not match child range", ErrSpanNativeReducerValidation)
			}
			changed = true
			if err := writer.append(Split{Key: spanNativeReplacementParentKey(key, childReplacements), Ref: newRef}); err != nil {
				return page.ChildRef{}, nil, false, err
			}
			for _, s := range childSplits {
				if err := writer.append(s); err != nil {
					return page.ChildRef{}, nil, false, err
				}
			}
		}
		if !changed {
			return ref, nil, false, nil
		}
		if oldFromPager && retired != nil && ref.Kind == page.ChildRefPage && ref.Page != 0 {
			*retired = append(*retired, ref.Page)
		}
		refs, err := writer.finish()
		if err != nil {
			return page.ChildRef{}, nil, false, err
		}
		if len(refs) == 0 {
			return page.ChildRef{}, nil, false, fmt.Errorf("%w: empty stitched split level", ErrSpanNativeReducerValidation)
		}
		return refs[0].Ref, refs[1:], true, nil
	default:
		return page.ChildRef{}, nil, false, page.ErrInvalidPageType
	}
}

type spanNativeSplitLevelWriter struct {
	z                *Zipper
	metrics          *adaptive.Metrics
	scratch          *mergeScratch
	nextLevelSegment mergeSplitSegment
	nextLevelNodes   []Split
	currentBuilder   *node.Builder
	currentStartKey  []byte
}

func (w *spanNativeSplitLevelWriter) append(child Split) error {
	if w.currentBuilder == nil {
		allocHint := uint64(0)
		if child.Ref.Kind == page.ChildRefPage {
			allocHint = child.Ref.Page
		}
		pid, err := w.z.allocator.Alloc(allocHint)
		if err != nil {
			return err
		}
		data, err := w.z.pager.GetForWrite(pid)
		if err != nil {
			return err
		}
		w.currentBuilder = w.z.newPooledBuilderForType(data, page.PageTypeInternal, nil)
		w.currentBuilder.SetPageID(pid)
		w.currentStartKey = child.Key
		w.currentBuilder.SetInternalFenceBoundsBorrowed(w.currentStartKey, nil)
	}

	childKey := child.Key
	if childKey == nil {
		childKey = []byte{}
	}
	childSize := 2 + 8 + len(childKey)
	if child.Ref.Kind == page.ChildRefLeafLog {
		childSize = 2 + page.LogRecordRefSize + len(childKey)
	} else if w.z.indexInternalBaseDelta {
		childSize = 2 + 4 + len(childKey)
	}
	var err error
	if w.z.internalSoftFull(w.currentBuilder, childSize) {
		err = node.ErrNodeFull
	} else {
		err = w.currentBuilder.AddInternalChildRef(childKey, child.Ref)
		if err == nil {
			recordZipperInternalChildRef(w.metrics, child.Ref)
		}
	}
	if err == node.ErrNodeFull {
		finishedPageID := w.finishCurrent()

		pid, allocErr := w.z.allocator.Alloc(finishedPageID)
		if allocErr != nil {
			return allocErr
		}
		data, getErr := w.z.pager.GetForWrite(pid)
		if getErr != nil {
			return getErr
		}
		w.currentBuilder = w.z.newPooledBuilderForType(data, page.PageTypeInternal, nil)
		w.currentBuilder.SetPageID(pid)
		w.currentStartKey = child.Key
		w.currentBuilder.SetInternalFenceBoundsBorrowed(w.currentStartKey, nil)

		if addErr := w.currentBuilder.AddInternalChildRef(childKey, child.Ref); addErr != nil {
			return fmt.Errorf("zipper: span split retry page=%d key_len=%d ref=%+v: %w", pid, len(childKey), child.Ref, addErr)
		}
		recordZipperInternalChildRef(w.metrics, child.Ref)
	} else if err != nil {
		return err
	}
	return nil
}

func (w *spanNativeSplitLevelWriter) finishCurrent() uint64 {
	pageID := w.currentBuilder.PageID()
	w.currentBuilder.FinishNoNode()
	recordZipperInternalPageWrite(w.metrics)
	if w.nextLevelNodes == nil {
		w.nextLevelSegment = newMergeSplitSegment(w.scratch)
		w.nextLevelNodes = w.nextLevelSegment.data
	}
	w.nextLevelNodes = w.nextLevelSegment.append(Split{Key: w.currentStartKey, Ref: page.PageChildRef(pageID)})
	releasePooledBuilder(w.currentBuilder)
	w.currentBuilder = nil
	return pageID
}

func (w *spanNativeSplitLevelWriter) finish() ([]Split, error) {
	if w.currentBuilder != nil {
		w.finishCurrent()
	}
	return w.nextLevelNodes, nil
}

func (w *spanNativeSplitLevelWriter) abort() {
	if w.currentBuilder != nil {
		releasePooledBuilder(w.currentBuilder)
		w.currentBuilder = nil
	}
}

func spanNativeReplacementBeforeRange(span ReadOnlyLeafSpan, low []byte) bool {
	return span.HighKey != nil && low != nil && bytes.Compare(span.HighKey, low) <= 0
}

func spanNativeReplacementOverlapsRange(span ReadOnlyLeafSpan, low, high []byte) bool {
	if span.HighKey != nil && low != nil && bytes.Compare(span.HighKey, low) <= 0 {
		return false
	}
	if high != nil && span.LowKey != nil && bytes.Compare(span.LowKey, high) >= 0 {
		return false
	}
	return true
}

func (z *Zipper) reduceSpanNativeRoot(currentLevelNodes []Split, metrics *adaptive.Metrics) (uint64, error) {
	return z.reduceSpanNativeRootWithScratch(currentLevelNodes, metrics, nil)
}

func (z *Zipper) reduceSpanNativeRootWithScratch(currentLevelNodes []Split, metrics *adaptive.Metrics, scratch *mergeScratch) (uint64, error) {
	if err := validateSpanNativeReducerRefs(currentLevelNodes); err != nil {
		return 0, fmt.Errorf("%w: %v", ErrSpanNativeReducerValidation, err)
	}
	for {
		if len(currentLevelNodes) == 1 {
			return z.ensureRootPage(currentLevelNodes[0].Key, currentLevelNodes[0].Ref, metrics)
		}
		metrics.ZipperRootSplitLevels++
		nextLevelNodes, err := z.reduceSpanNativeSplitLevel(currentLevelNodes, metrics, scratch)
		if err != nil {
			return 0, err
		}
		currentLevelNodes = nextLevelNodes
	}
}

func validateSpanNativeReducerRefs(refs []Split) error {
	if len(refs) == 0 {
		return page.ErrInvalidPageType
	}
	if len(refs[0].Key) != 0 {
		return page.ErrInvalidPageType
	}
	prev := refs[0].Key
	for i := 1; i < len(refs); i++ {
		if len(refs[i].Key) == 0 || bytes.Compare(refs[i].Key, prev) <= 0 {
			return page.ErrInvalidPageType
		}
		prev = refs[i].Key
	}
	return nil
}

func (z *Zipper) reduceSpanNativeSplitLevel(currentLevelNodes []Split, metrics *adaptive.Metrics, scratch *mergeScratch) ([]Split, error) {
	nextLevelSegment := newMergeSplitSegment(scratch)
	nextLevelNodes := nextLevelSegment.data
	var currentBuilder *node.Builder
	var currentStartKey []byte

	for i, child := range currentLevelNodes {
		if currentBuilder == nil {
			allocHint := uint64(0)
			if child.Ref.Kind == page.ChildRefPage {
				allocHint = child.Ref.Page
			}
			pid, err := z.allocator.Alloc(allocHint)
			if err != nil {
				return nil, err
			}
			data, err := z.pager.GetForWrite(pid)
			if err != nil {
				return nil, err
			}
			currentBuilder = z.newBuilderForType(data, page.PageTypeInternal, nil)
			currentBuilder.SetPageID(pid)
			currentStartKey = child.Key
			currentBuilder.SetInternalFenceBoundsBorrowed(currentStartKey, nil)
		}

		childKey := child.Key
		if childKey == nil {
			childKey = []byte{}
		}
		childSize := 2 + 8 + len(childKey)
		if child.Ref.Kind == page.ChildRefLeafLog {
			childSize = 2 + page.LogRecordRefSize + len(childKey)
		} else if z.indexInternalBaseDelta {
			childSize = 2 + 4 + len(childKey)
		}
		var err error
		if z.internalSoftFull(currentBuilder, childSize) {
			err = node.ErrNodeFull
		} else {
			err = currentBuilder.AddInternalChildRef(childKey, child.Ref)
			if err == nil {
				recordZipperInternalChildRef(metrics, child.Ref)
			}
		}
		if err == node.ErrNodeFull {
			currentBuilder.FinishNoNode()
			recordZipperInternalPageWrite(metrics)
			nextLevelNodes = nextLevelSegment.append(Split{Key: currentStartKey, Ref: page.PageChildRef(currentBuilder.PageID())})

			pid, allocErr := z.allocator.Alloc(currentBuilder.PageID())
			if allocErr != nil {
				return nil, allocErr
			}
			data, getErr := z.pager.GetForWrite(pid)
			if getErr != nil {
				return nil, getErr
			}
			currentBuilder = z.newBuilderForType(data, page.PageTypeInternal, nil)
			currentBuilder.SetPageID(pid)
			currentStartKey = child.Key
			currentBuilder.SetInternalFenceBoundsBorrowed(currentStartKey, nil)

			if addErr := currentBuilder.AddInternalChildRef(childKey, child.Ref); addErr != nil {
				return nil, fmt.Errorf("zipper: span root retry page=%d key_len=%d ref=%+v: %w", pid, len(childKey), child.Ref, addErr)
			}
			recordZipperInternalChildRef(metrics, child.Ref)
		} else if err != nil {
			return nil, err
		}

		if i == len(currentLevelNodes)-1 {
			currentBuilder.FinishNoNode()
			recordZipperInternalPageWrite(metrics)
			nextLevelNodes = nextLevelSegment.append(Split{Key: currentStartKey, Ref: page.PageChildRef(currentBuilder.PageID())})
			currentBuilder = nil
		}
	}
	return nextLevelNodes, nil
}
