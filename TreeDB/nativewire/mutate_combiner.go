package nativewire

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/buger/jsonparser"
	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

const (
	mutateCombinerSlowWaveThreshold = 1 * time.Millisecond
	mutateCombinerLingerMin         = 100 * time.Microsecond
	mutateCombinerLingerMax         = 500 * time.Microsecond
	mutateCombinerRecentTTL         = 10 * time.Millisecond
	mutateCombinerMaxRecentEntries  = 64
)

type mutateCombineLaneKey struct {
	server         *Server
	collectionName string
}

type mutateCombineRecentWave struct {
	lastWaveDur     time.Duration
	lastWaveEnd     time.Time
	recentMaxBatch  int
	consecutiveSlow int
}

type nativewireMutateCombiner struct {
	mu     sync.Mutex
	lanes  map[mutateCombineLaneKey]*mutateCombineLane
	recent map[mutateCombineLaneKey]mutateCombineRecentWave
}

type mutateCombineLane struct {
	draining bool
	lingers  bool
	target   int
	notify   chan struct{}
	queue    []*mutateCombineItem
}

type mutateCombineRequest struct {
	collectionName string
	collection     *collections.Collection
	docID          []byte
	mutation       collections.DocumentMutation
	ack            iwire.AckPolicy
}

type mutateCombineResult struct {
	res collections.MutateResult
	err error
}

type mutateCombineItem struct {
	req     mutateCombineRequest
	done    chan mutateCombineResult
	promote chan struct{}

	// Pre-prepared BSON $set state populated on the caller goroutine before
	// entering the serialized combiner lock.
	bsonSetAttempted bool
	bsonSetOK        bool
	bsonSetSpec      collections.BSONSetUpdateSpec
	bsonSetFieldsBuf [4]collections.BSONSetField
	bsonSetRawBuf    [256]byte
	bsonSetFieldsExt []collections.BSONSetField
	bsonSetRawExt    []byte
}

func (item *mutateCombineItem) prepareBSONSet() {
	if item == nil || item.bsonSetAttempted {
		return
	}
	item.bsonSetAttempted = true
	item.bsonSetOK = false
	if err := item.req.mutation.Validate(); err != nil {
		return
	}
	fieldsDst := item.bsonSetFieldsBuf[:0]
	if len(item.req.mutation.Ops) > len(item.bsonSetFieldsBuf) && cap(item.bsonSetFieldsExt) >= len(item.req.mutation.Ops) {
		fieldsDst = item.bsonSetFieldsExt[:0]
	}
	rawDst := item.bsonSetRawBuf[:0]
	var fields []collections.BSONSetField
	var ok bool
	fieldsDst, rawDst, fields, ok = appendMutationAsBSONSetFields(fieldsDst, rawDst, item.req.mutation)
	if cap(fieldsDst) > len(item.bsonSetFieldsBuf) && cap(fieldsDst) <= 32 {
		item.bsonSetFieldsExt = fieldsDst
	}
	if cap(rawDst) > len(item.bsonSetRawBuf) && cap(rawDst) <= 4096 {
		item.bsonSetRawExt = rawDst
	}
	if !ok {
		return
	}
	spec, err := collections.PrepareBSONSetUpdateSpec(fields)
	if err != nil {
		return
	}
	item.bsonSetSpec = spec
	item.bsonSetOK = true
}

// defaultMutateCombiner coalesces concurrent single-document MutateDocument
// requests per (Server, collection) into shared collection batch calls and
// shared durability ack barriers. Active lane entries are deleted as soon as
// their queue drains; recent-wave hints are bounded and lazily expired.
var defaultMutateCombiner nativewireMutateCombiner

// run keeps each request handler blocked until its item is applied, so decoded
// docID/mutation slices may safely borrow from the request frame buffer without
// sharing connState scratch buffers across callers.
func (c *nativewireMutateCombiner) run(s *Server, req mutateCombineRequest) (mutateCombineResult, bool) {
	if !canCombineMutateRequest(s, req) {
		return mutateCombineResult{}, false
	}

	durable := mutateCombineUsesDurableSync(s, req.ack)
	nonDurableVisible := !durable && (req.ack == 0 || req.ack == iwire.AckVisible)
	key := mutateCombineLaneKey{server: s, collectionName: req.collectionName}

	// Prepare BSON $set specs on the already-running caller goroutine before
	// acquiring the combiner mutex so validation, BSON value encoding, and
	// duplicate-key checks stay off the serialized combiner core with zero
	// extra goroutine wakeups.
	var item *mutateCombineItem
	if inFlightHint := s.inFlight.Load(); (!nonDurableVisible && inFlightHint > 1) || (nonDurableVisible && inFlightHint > 2) {
		item = acquireMutateCombineItem(req)
		if req.collection.MetaView().Options.DocumentFormat == collections.DocumentFormatBSON {
			item.prepareBSONSet()
		}
	}

	c.mu.Lock()
	lane := c.lanes[key]
	recent, hasRecent := c.recent[key]
	// Fast bypass:
	// - In non-durable visible-ack mode (relaxed / fast), low-concurrency
	//   workloads (w <= 2) run faster directly in parallel on caller goroutines
	//   without combiner queueing/goroutine handoff, while w >= 3 enters tight
	//   batch coalescing to eliminate the w=4 contention dip and scale smoothly
	//   through w=32.
	// - In durable / flushed mode, bypass only when w == 1 and there is no
	//   fresh sustained durable slow-wave multi-writer history.
	if lane == nil {
		inFlight := s.inFlight.Load()
		if nonDurableVisible {
			if inFlight <= 1 || (inFlight <= 2 && (!hasRecent || recent.recentMaxBatch <= 2 || time.Since(recent.lastWaveEnd) > mutateCombinerRecentTTL)) {
				c.mu.Unlock()
				if item != nil {
					releaseMutateCombineItem(item)
				}
				return mutateCombineResult{}, false
			}
		} else if inFlight <= 1 {
			if !durable || !hasRecent || recent.recentMaxBatch <= 1 || recent.consecutiveSlow < 2 || time.Since(recent.lastWaveEnd) > mutateCombinerRecentTTL {
				c.mu.Unlock()
				if item != nil {
					releaseMutateCombineItem(item)
				}
				return mutateCombineResult{}, false
			}
		}
	}

	if item == nil {
		item = acquireMutateCombineItem(req)
	}
	defer releaseMutateCombineItem(item)

	if c.lanes == nil {
		c.lanes = make(map[mutateCombineLaneKey]*mutateCombineLane)
	}
	if lane == nil {
		lane = acquireMutateCombineLane()
		c.lanes[key] = lane
	}
	lane.queue = append(lane.queue, item)
	if lane.lingers && len(lane.queue) >= lane.target {
		select {
		case lane.notify <- struct{}{}:
		default:
		}
	}
	isLeader := !lane.draining
	if isLeader {
		lane.draining = true
	}
	c.mu.Unlock()

	if nonDurableVisible {
		promoted := false
		if !isLeader {
			select {
			case res := <-item.done:
				return res, true
			case <-item.promote:
				promoted = true
			}
		}
		c.drainNonDurableOneAndHandoff(s, key, lane, promoted)
		return <-item.done, true
	}

	promoted := false
	if !isLeader {
		select {
		case res := <-item.done:
			return res, true
		case <-item.promote:
			promoted = true
		}
	}

	c.drainOneAndHandoff(s, key, lane, promoted)
	return <-item.done, true
}

func canCombineMutateRequest(s *Server, req mutateCombineRequest) bool {
	if s == nil || s.insertBatchCombineMaxBatch <= 1 {
		return false
	}
	if s.clusterSubmitter != nil {
		return false
	}
	if req.collection == nil || req.collectionName == "" || len(req.docID) == 0 {
		return false
	}
	if len(req.mutation.Ops) == 0 {
		return false
	}
	return true
}

func (c *nativewireMutateCombiner) drainNonDurableOneAndHandoff(s *Server, key mutateCombineLaneKey, lane *mutateCombineLane, promoted bool) {
	var batchBuf [64]*mutateCombineItem
	c.mu.Lock()
	if len(lane.queue) == 0 {
		lane.draining = false
		delete(c.lanes, key)
		releaseMutateCombineLane(lane)
		c.mu.Unlock()
		return
	}
	if mutateCombineLaneUsesDurableSyncLocked(s, lane) {
		c.mu.Unlock()
		c.drainOneAndHandoff(s, key, lane, true)
		return
	}
	maxBatch := s.insertBatchCombineMaxBatch
	if maxBatch <= 0 {
		maxBatch = len(batchBuf)
	}
	inFlight := int(s.inFlight.Load())
	// Only yield once on an unpromoted fresh leader with a singleton queue
	// when other requests are already in flight on the server. Promoted
	// leaders and already-queued multi-item waves execute immediately without
	// paying per-wave Gosched stalls.
	if !promoted && len(lane.queue) == 1 && inFlight > 1 && maxBatch > 1 {
		c.mu.Unlock()
		runtime.Gosched()
		c.mu.Lock()
		if len(lane.queue) == 0 {
			lane.draining = false
			delete(c.lanes, key)
			releaseMutateCombineLane(lane)
			c.mu.Unlock()
			return
		}
		if mutateCombineLaneUsesDurableSyncLocked(s, lane) {
			c.mu.Unlock()
			c.drainOneAndHandoff(s, key, lane, true)
			return
		}
		if cur := int(s.inFlight.Load()); cur > inFlight {
			inFlight = cur
		}
	}
	batch := popMutateCombineItems(lane, maxBatch, batchBuf[:0])
	c.mu.Unlock()

	defer func() {
		clear(batch)
		c.mu.Lock()
		if inFlight > 2 {
			c.recordWaveLocked(key, inFlight, 0, time.Now())
		}
		if len(lane.queue) == 0 {
			lane.draining = false
			delete(c.lanes, key)
			releaseMutateCombineLane(lane)
		} else {
			lane.queue[0].promote <- struct{}{}
		}
		c.mu.Unlock()
	}()

	if len(batch) == 0 {
		return
	}
	applyMutateCombineBatch(s, batch)
}

func (c *nativewireMutateCombiner) drainOneAndHandoff(s *Server, key mutateCombineLaneKey, lane *mutateCombineLane, promoted bool) {
	c.waitForCoalesceWindow(s, key, lane, promoted)

	var batchBuf [64]*mutateCombineItem
	c.mu.Lock()
	batch := popMutateCombineItems(lane, s.insertBatchCombineMaxBatch, batchBuf[:0])
	c.mu.Unlock()

	waveStart := time.Now()
	defer func() {
		waveDur := time.Since(waveStart)
		batchSize := len(batch)
		clear(batch)

		c.mu.Lock()
		if batchSize > 0 {
			c.recordWaveLocked(key, batchSize, waveDur, time.Now())
		}
		if len(lane.queue) == 0 {
			lane.draining = false
			delete(c.lanes, key)
			releaseMutateCombineLane(lane)
		} else {
			lane.queue[0].promote <- struct{}{}
		}
		c.mu.Unlock()
	}()

	if len(batch) == 0 {
		return
	}
	applyMutateCombineBatch(s, batch)
}

func mutateCombineServerUsesDurableSync(s *Server) bool {
	if s == nil || s.backend == nil {
		return false
	}
	return s.backend.DurabilityMode() == backenddb.DurabilityDurable ||
		s.backend.ResolvedProfile() == backenddb.ProfileCommandWALDurable
}

func mutateCombineUsesDurableSync(s *Server, ack iwire.AckPolicy) bool {
	if ack == iwire.AckSynced {
		return true
	}
	return mutateCombineServerUsesDurableSync(s)
}

func mutateCombineLaneUsesDurableSyncLocked(s *Server, lane *mutateCombineLane) bool {
	if mutateCombineServerUsesDurableSync(s) {
		return true
	}
	if lane == nil {
		return false
	}
	for _, item := range lane.queue {
		if item != nil && item.req.ack == iwire.AckSynced {
			return true
		}
	}
	return false
}

func (c *nativewireMutateCombiner) waitForCoalesceWindow(s *Server, key mutateCombineLaneKey, lane *mutateCombineLane, promoted bool) bool {
	c.mu.Lock()
	recent, hasRecent := c.recent[key]
	qLen := len(lane.queue)
	now := time.Now()

	// Adaptive linger is strictly gated to synced/durable writes (AckSynced or
	// backend durable sync such as command_wal_durable) with sustained slow
	// commit waves (>= 1ms across >= 2 consecutive waves): break the 1-3-1-3
	// TCP convoy by waiting briefly until the recently observed concurrent
	// writer cohort re-arrives, waking immediately once target batch size is
	// reached. Relaxed and fast modes never arm linger timers even after
	// transient background-flush or GC slow waves.
	if mutateCombineLaneUsesDurableSyncLocked(s, lane) && hasRecent && recent.consecutiveSlow >= 2 && now.Sub(recent.lastWaveEnd) <= mutateCombinerRecentTTL {
		target := recent.recentMaxBatch
		if target < 2 && promoted {
			target = 2
		}
		if target > s.insertBatchCombineMaxBatch {
			target = s.insertBatchCombineMaxBatch
		}
		if qLen < target {
			linger := recent.lastWaveDur / 8
			if linger < mutateCombinerLingerMin {
				linger = mutateCombinerLingerMin
			} else if linger > mutateCombinerLingerMax {
				linger = mutateCombinerLingerMax
			}
			// Drain any stale wakeup signal before arming linger.
			select {
			case <-lane.notify:
			default:
			}
			lane.lingers = true
			lane.target = target
			c.mu.Unlock()
			if s != nil {
				s.counters.add("mutate_combiner.linger_total", 1)
			}

			timer := time.NewTimer(linger)
			select {
			case <-lane.notify:
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
			case <-timer.C:
			}

			c.mu.Lock()
			lane.lingers = false
			lane.target = 0
			c.mu.Unlock()
			return true
		}
	}
	c.mu.Unlock()

	if promoted {
		yieldMutateCombiner(s)
	}
	return false
}

func (c *nativewireMutateCombiner) recordWaveLocked(key mutateCombineLaneKey, batchSize int, waveDur time.Duration, now time.Time) {
	if c.recent == nil {
		c.recent = make(map[mutateCombineLaneKey]mutateCombineRecentWave, 8)
	}
	if len(c.recent) >= mutateCombinerMaxRecentEntries {
		for k, v := range c.recent {
			if k.server == nil || k.server.closed.Load() || now.Sub(v.lastWaveEnd) > mutateCombinerRecentTTL*5 {
				delete(c.recent, k)
			}
		}
	}
	prev := c.recent[key]
	maxBatch := batchSize
	if prev.recentMaxBatch > maxBatch && now.Sub(prev.lastWaveEnd) <= mutateCombinerRecentTTL*2 {
		// Decay peak slowly when batch shrinks so transient 1-item waves do not
		// immediately collapse the cohort target.
		if batchSize == 1 {
			maxBatch = prev.recentMaxBatch
		} else {
			maxBatch = (prev.recentMaxBatch + batchSize + 1) / 2
		}
	}
	consecutiveSlow := 0
	if waveDur >= mutateCombinerSlowWaveThreshold {
		if now.Sub(prev.lastWaveEnd) <= mutateCombinerRecentTTL*5 {
			consecutiveSlow = prev.consecutiveSlow + 1
		} else {
			consecutiveSlow = 1
		}
	}
	c.recent[key] = mutateCombineRecentWave{
		lastWaveDur:     waveDur,
		lastWaveEnd:     now,
		recentMaxBatch:  maxBatch,
		consecutiveSlow: consecutiveSlow,
	}
}

func popMutateCombineItems(lane *mutateCombineLane, max int, dst []*mutateCombineItem) []*mutateCombineItem {
	if lane == nil || len(lane.queue) == 0 {
		return nil
	}
	if max <= 0 || max > len(lane.queue) {
		max = len(lane.queue)
	}
	out := append(dst[:0], lane.queue[:max]...)
	copy(lane.queue, lane.queue[max:])
	clear(lane.queue[len(lane.queue)-max:])
	lane.queue = lane.queue[:len(lane.queue)-max]
	return out
}

func yieldMutateCombiner(s *Server) {
	yields := defaultInsertBatchCombineDrainYields
	if s != nil {
		yields = s.insertBatchCombineDrainYields
	}
	for i := 0; i < yields; i++ {
		runtime.Gosched()
	}
}

func applyMutateCombineBatch(s *Server, batch []*mutateCombineItem) {
	if len(batch) == 0 {
		return
	}
	if err := s.rejectClusterLocalMutation("mutate_documents combiner"); err != nil {
		for _, item := range batch {
			item.done <- mutateCombineResult{err: err}
		}
		return
	}
	if len(batch) == 1 {
		applySingleMutateCombineItem(s, batch[0])
		if s != nil {
			s.counters.add("mutate_combiner.single_requests_total", 1)
		}
		return
	}

	// Fast path: if all doc IDs in the batch are unique and target the same
	// collection incarnation, run as a single wave.
	if !hasDuplicateMutateDocIDs(batch) && mutateCombineWaveUsesSingleCollection(batch) {
		applyMutateCombineWaveKnownSingleCollection(s, batch, true)
		return
	}

	// Partition duplicate _ids and distinct collection incarnations (e.g. across
	// a concurrent drop/recreate) into FIFO-ordered waves where every wave has
	// unique _ids and one collection incarnation.
	var remBuf [64]*mutateCombineItem
	var waveBuf [64]*mutateCombineItem
	var nextBuf [64]*mutateCombineItem
	remaining := append(remBuf[:0], batch...)
	wave := waveBuf[:0]
	next := nextBuf[:0]
	seen := make(map[string]struct{}, len(batch))

	for len(remaining) > 0 {
		wave = wave[:0]
		next = next[:0]
		clear(seen)
		var waveCol *collections.Collection
		for _, item := range remaining {
			if waveCol != nil && !mutateCombineSameCollection(waveCol, item.req.collection) {
				next = append(next, item)
				continue
			}
			if _, dup := seen[string(item.req.docID)]; dup {
				next = append(next, item)
			} else {
				if waveCol == nil {
					waveCol = item.req.collection
				}
				seen[string(item.req.docID)] = struct{}{}
				wave = append(wave, item)
			}
		}
		applyMutateCombineWaveKnownSingleCollection(s, wave, true)
		remaining = append(remaining[:0], next...)
	}
}

func mutateCombineSameCollection(a, b *collections.Collection) bool {
	if a == nil || b == nil {
		return false
	}
	return a == b || a.SameCachedCatalog(b)
}

func mutateCombineWaveUsesSingleCollection(wave []*mutateCombineItem) bool {
	if len(wave) == 0 {
		return true
	}
	col := wave[0].req.collection
	if col == nil {
		return false
	}
	for i := 1; i < len(wave); i++ {
		if !mutateCombineSameCollection(col, wave[i].req.collection) {
			return false
		}
	}
	return true
}

func fnv1a64Bytes(b []byte) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for _, c := range b {
		h ^= uint64(c)
		h *= prime64
	}
	return h
}

func hasDuplicateMutateDocIDs(batch []*mutateCombineItem) bool {
	if len(batch) <= 1 {
		return false
	}
	if len(batch) <= 8 {
		for i := 0; i < len(batch); i++ {
			id := batch[i].req.docID
			for j := i + 1; j < len(batch); j++ {
				if bytes.Equal(id, batch[j].req.docID) {
					return true
				}
			}
		}
		return false
	}
	if len(batch) <= 64 {
		var table [128]uint8
		var hashes [64]uint64
		for i, item := range batch {
			id := item.req.docID
			h := fnv1a64Bytes(id)
			hashes[i] = h
			slot := int(h & 127)
			for {
				entry := table[slot]
				if entry == 0 {
					table[slot] = uint8(i + 1)
					break
				}
				prev := int(entry - 1)
				if hashes[prev] == h && bytes.Equal(batch[prev].req.docID, id) {
					return true
				}
				slot = (slot + 1) & 127
			}
		}
		return false
	}
	seen := make(map[string]struct{}, len(batch))
	for _, item := range batch {
		if _, dup := seen[string(item.req.docID)]; dup {
			return true
		}
		seen[string(item.req.docID)] = struct{}{}
	}
	return false
}

func applyMutateCombineWave(s *Server, wave []*mutateCombineItem) {
	applyMutateCombineWaveKnownSingleCollection(s, wave, false)
}

func applyMutateCombineWaveKnownSingleCollection(s *Server, wave []*mutateCombineItem, singleCollectionKnown bool) {
	if len(wave) == 0 {
		return
	}
	if len(wave) == 1 {
		applySingleMutateCombineItem(s, wave[0])
		if s != nil {
			s.counters.add("mutate_combiner.single_requests_total", 1)
		}
		return
	}

	if !singleCollectionKnown && !mutateCombineWaveUsesSingleCollection(wave) {
		for _, item := range wave {
			applySingleMutateCombineItem(s, item)
		}
		if s != nil {
			s.counters.add("mutate_combiner.fallback_requests_total", uint64(len(wave)))
		}
		return
	}

	col := wave[0].req.collection
	format := col.MetaView().Options.DocumentFormat
	var (
		results []collections.UpdateBatchResult
		batched bool
		err     error
	)

	switch format {
	case collections.DocumentFormatBSON:
		results, batched, err = tryApplyBSONSetMutateWave(col, wave)
	case collections.DocumentFormatTemplateV1:
		results, batched, err = tryApplyTemplateV1MutateWave(s, col, wave)
	default:
		results, batched, err = tryApplyJSONSetMutateWave(col, wave)
	}

	if err != nil {
		// Splitting is safe only when staging explicitly rejected the whole group
		// pre-commit. Generic or commit-ambiguous errors are never replayed.
		if isSafeToSplitMutateBatchError(err) {
			for _, item := range wave {
				applySingleMutateCombineItem(s, item)
			}
			if s != nil {
				s.counters.add("mutate_combiner.fallback_requests_total", uint64(len(wave)))
			}
			return
		}
		for _, item := range wave {
			item.done <- mutateCombineResult{err: err}
		}
		return
	}

	if !batched {
		for _, item := range wave {
			applySingleMutateCombineItem(s, item)
		}
		if s != nil {
			s.counters.add("mutate_combiner.fallback_requests_total", uint64(len(wave)))
		}
		return
	}

	// Satisfy durability ack barriers once for the combined wave while
	// preserving per-caller ack error isolation.
	maxAck := iwire.AckVisible
	for _, item := range wave {
		if item.req.ack > maxAck {
			maxAck = item.req.ack
		}
	}
	var flushErr, syncErr error
	if maxAck >= iwire.AckFlushed {
		flushErr = col.Flush()
	}
	if maxAck == iwire.AckSynced && flushErr == nil {
		if admitErr := s.admitSyncedAck(); admitErr != nil {
			syncErr = admitErr
		} else if cpErr := s.checkpointStorage(); cpErr != nil {
			syncErr = metadataWrap(cpErr)
		}
	}

	for i, item := range wave {
		var ackErr error
		switch item.req.ack {
		case iwire.AckSynced:
			if flushErr != nil {
				ackErr = flushErr
			} else {
				ackErr = syncErr
			}
		case iwire.AckFlushed:
			ackErr = flushErr
		}
		if ackErr != nil {
			item.done <- mutateCombineResult{err: ackErr}
			continue
		}
		var res collections.MutateResult
		if i < len(results) {
			if results[i].Matched {
				res.MatchedCount = 1
			}
			if results[i].Modified {
				res.ModifiedCount = 1
			}
		}
		item.done <- mutateCombineResult{res: res}
	}
	if s != nil {
		s.counters.add("mutate_combiner.batches_total", 1)
		s.counters.add("mutate_combiner.requests_total", uint64(len(wave)))
	}
}

func applySingleMutateCombineItem(s *Server, item *mutateCombineItem) {
	if item == nil {
		return
	}
	res, err := item.req.collection.MutateDocument(item.req.docID, item.req.mutation, collections.MutateOptions{})
	if err != nil {
		item.done <- mutateCombineResult{err: err}
		return
	}
	if ackErr := satisfySingleMutateAck(s, item.req.collection, item.req.ack); ackErr != nil {
		item.done <- mutateCombineResult{err: ackErr}
		return
	}
	item.done <- mutateCombineResult{res: res}
}

func satisfySingleMutateAck(s *Server, col *collections.Collection, ack iwire.AckPolicy) error {
	switch ack {
	case 0, iwire.AckVisible:
		return nil
	case iwire.AckFlushed:
		if col != nil {
			return col.Flush()
		}
		if s != nil && s.collections != nil {
			return s.collections.FlushAll()
		}
		return nil
	case iwire.AckSynced:
		if col != nil {
			if err := col.Flush(); err != nil {
				return err
			}
		} else if s != nil && s.collections != nil {
			if err := s.collections.FlushAll(); err != nil {
				return err
			}
		}
		if err := s.admitSyncedAck(); err != nil {
			return err
		}
		if err := s.checkpointStorage(); err != nil {
			return metadataWrap(err)
		}
		return nil
	case iwire.AckRaftCommitted:
		return protocolError(iwire.ErrDurabilityUnavailable, "raft_committed ack requires replicated cluster")
	default:
		return protocolError(iwire.ErrInvalidCommand, "unsupported ack policy %d", ack)
	}
}

func isSafeToSplitMutateBatchError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, collections.ErrCommitAmbiguous) ||
		errors.Is(err, collections.ErrRecoveryRequired) ||
		errors.Is(err, backenddb.ErrRecoveryRequired) ||
		backenddb.CommitPublicationAccepted(err) {
		return false
	}
	if errors.Is(err, collections.ErrMutationNotAccepted) {
		return true
	}
	var itemErr *collections.UpdateBatchItemError
	return errors.As(err, &itemErr)
}

func tryApplyBSONSetMutateWave(col *collections.Collection, wave []*mutateCombineItem) ([]collections.UpdateBatchResult, bool, error) {
	var inlineItems [64]collections.BSONSetUpdateBatchItem
	items := inlineItems[:0]
	if len(wave) > len(inlineItems) {
		items = make([]collections.BSONSetUpdateBatchItem, 0, len(wave))
	}
	var inlineFields [192]collections.BSONSetField
	fieldsPool := inlineFields[:0]
	var inlineRaw [2048]byte
	rawPool := inlineRaw[:0]
	for _, item := range wave {
		if item.bsonSetAttempted {
			if !item.bsonSetOK {
				return nil, false, nil
			}
			items = append(items, collections.BSONSetUpdateBatchItem{
				DocumentID: item.req.docID,
				Fields:     item.bsonSetSpec.Fields(),
				Spec:       item.bsonSetSpec,
			})
			continue
		}
		if err := item.req.mutation.Validate(); err != nil {
			return nil, false, nil
		}
		var fields []collections.BSONSetField
		var ok bool
		fieldsPool, rawPool, fields, ok = appendMutationAsBSONSetFields(fieldsPool, rawPool, item.req.mutation)
		if !ok {
			return nil, false, nil
		}
		items = append(items, collections.BSONSetUpdateBatchItem{
			DocumentID: item.req.docID,
			Fields:     fields,
		})
	}
	return col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(items)
}

func appendMutationAsBSONSetFields(fieldsDst []collections.BSONSetField, rawDst []byte, mut collections.DocumentMutation) ([]collections.BSONSetField, []byte, []collections.BSONSetField, bool) {
	if hasDuplicateOrConflictingMutationPaths(mut.Ops) {
		return fieldsDst, rawDst, nil, false
	}
	startFields := len(fieldsDst)
	for i := range mut.Ops {
		op := &mut.Ops[i]
		if op.Op == collections.FieldOpSetOnInsert {
			continue
		}
		if op.Op != collections.FieldOpSet || strings.ContainsRune(op.Path, '.') {
			return fieldsDst[:startFields], rawDst, nil, false
		}
		rawStart := len(rawDst)
		var typ byte
		switch op.Value.Kind {
		case collections.FieldValueNull:
			typ = byte(bson.TypeNull)
		case collections.FieldValueBool:
			typ = byte(bson.TypeBoolean)
			rawDst = bsoncore.AppendBoolean(rawDst, op.Value.Bool)
		case collections.FieldValueInt32:
			typ = byte(bson.TypeInt32)
			rawDst = bsoncore.AppendInt32(rawDst, int32(op.Value.Int64))
		case collections.FieldValueInt64:
			typ = byte(bson.TypeInt64)
			rawDst = bsoncore.AppendInt64(rawDst, op.Value.Int64)
		case collections.FieldValueFloat64:
			if math.IsNaN(op.Value.Float64) || math.IsInf(op.Value.Float64, 0) {
				return fieldsDst[:startFields], rawDst, nil, false
			}
			typ = byte(bson.TypeDouble)
			rawDst = bsoncore.AppendDouble(rawDst, op.Value.Float64)
		case collections.FieldValueString:
			typ = byte(bson.TypeString)
			rawDst = bsoncore.AppendString(rawDst, op.Value.Str)
		case collections.FieldValueBytes:
			typ = byte(bson.TypeBinary)
			rawDst = bsoncore.AppendBinary(rawDst, 0, op.Value.Bytes)
		case collections.FieldValueDateTime:
			typ = byte(bson.TypeDateTime)
			rawDst = bsoncore.AppendDateTime(rawDst, op.Value.Int64)
		case collections.FieldValueTimestamp:
			typ = byte(bson.TypeTimestamp)
			rawDst = bsoncore.AppendTimestamp(rawDst, op.Value.TimestampT, op.Value.TimestampI)
		case collections.FieldValueObjectID:
			typ = byte(bson.TypeObjectID)
			rawDst = bsoncore.AppendObjectID(rawDst, bson.ObjectID(op.Value.ObjectID))
		case collections.FieldValueRawBSON:
			if op.Value.BSONType == 0 {
				return fieldsDst[:startFields], rawDst, nil, false
			}
			typ = op.Value.BSONType
			rawDst = append(rawDst, op.Value.Bytes...)
		default:
			return fieldsDst[:startFields], rawDst, nil, false
		}
		fieldsDst = append(fieldsDst, collections.BSONSetField{
			Key:   op.Path,
			Value: bson.RawValue{Type: bson.Type(typ), Value: rawDst[rawStart:len(rawDst):len(rawDst)]},
		})
	}
	if len(fieldsDst) == startFields {
		return fieldsDst, rawDst, nil, false
	}
	return fieldsDst, rawDst, fieldsDst[startFields:len(fieldsDst):len(fieldsDst)], true
}

func tryApplyTemplateV1MutateWave(s *Server, col *collections.Collection, wave []*mutateCombineItem) ([]collections.UpdateBatchResult, bool, error) {
	var inlineItems [64]collections.TemplateV1PatchBatchItem
	items := inlineItems[:0]
	if len(wave) > len(inlineItems) {
		items = make([]collections.TemplateV1PatchBatchItem, 0, len(wave))
	}
	var inlinePatches [192]collections.TemplateV1FieldPatch
	patchesPool := inlinePatches[:0]
	for _, item := range wave {
		if err := item.req.mutation.Validate(); err != nil {
			return nil, false, nil
		}
		start := len(patchesPool)
		var ok bool
		patchesPool, ok = appendMutationToTemplateV1Patches(patchesPool, item.req.mutation)
		if !ok {
			return nil, false, nil
		}
		items = append(items, collections.TemplateV1PatchBatchItem{
			DocumentID: item.req.docID,
			Patches:    patchesPool[start:len(patchesPool):len(patchesPool)],
		})
	}
	if s != nil {
		s.metadataMu.RLock()
		defer s.metadataMu.RUnlock()
	}
	if templateV1PatchWaveTouchesUniqueIndex(col.MetaView().Indexes, items) {
		return nil, false, nil
	}
	results, _, err := col.UpdateTemplateV1PatchBatch(items)
	if err != nil {
		return nil, false, err
	}
	return results, true, nil
}

func templateV1PatchWaveTouchesUniqueIndex(indexes []collections.IndexDefinition, items []collections.TemplateV1PatchBatchItem) bool {
	for i := range indexes {
		idx := &indexes[i]
		if !idx.Unique {
			continue
		}
		hasInspectableField := false
		if idx.Field != "" {
			hasInspectableField = true
			if templateV1PatchItemsOverlapField(items, idx.Field) {
				return true
			}
		}
		for j := range idx.Components {
			if field := idx.Components[j].Field; field != "" {
				hasInspectableField = true
				if templateV1PatchItemsOverlapField(items, field) {
					return true
				}
			}
		}
		if idx.PartialFilter != nil {
			for j := range idx.PartialFilter.Conditions {
				if field := idx.PartialFilter.Conditions[j].Field; field != "" {
					if templateV1PatchItemsOverlapField(items, field) {
						return true
					}
				}
			}
		}
		if !hasInspectableField {
			// Fail closed if a unique index has no inspectable field paths.
			return true
		}
	}
	return false
}

func templateV1PatchItemsOverlapField(items []collections.TemplateV1PatchBatchItem, field string) bool {
	for i := range items {
		for j := range items[i].Patches {
			p := items[i].Patches[j].Path
			if p == field || strings.HasPrefix(p, field+".") || strings.HasPrefix(field, p+".") {
				return true
			}
		}
	}
	return false
}

func tryApplyJSONSetMutateWave(col *collections.Collection, wave []*mutateCombineItem) ([]collections.UpdateBatchResult, bool, error) {
	var inlineItems [64]collections.JSONMutationBatchItem
	items := inlineItems[:0]
	if len(wave) > len(inlineItems) {
		items = make([]collections.JSONMutationBatchItem, 0, len(wave))
	}
	for _, item := range wave {
		if err := item.req.mutation.Validate(); err != nil {
			return nil, false, nil
		}
		if !canBatchJSONSimpleSetMutation(item.req.mutation) {
			return nil, false, nil
		}
		items = append(items, collections.JSONMutationBatchItem{
			DocumentID: item.req.docID,
			Mutation:   item.req.mutation,
		})
	}
	return col.UpdateJSONMutationBatchIfNoSecondaryUniqueIndexChanges(items)
}

func hasDuplicateOrConflictingMutationPaths(ops []collections.FieldMutation) bool {
	for i := range ops {
		if ops[i].Op == collections.FieldOpSetOnInsert {
			continue
		}
		pi := ops[i].Path
		for j := i + 1; j < len(ops); j++ {
			if ops[j].Op == collections.FieldOpSetOnInsert {
				continue
			}
			pj := ops[j].Path
			if pi == pj || strings.HasPrefix(pi, pj+".") || strings.HasPrefix(pj, pi+".") {
				return true
			}
		}
	}
	return false
}

func convertMutationToBSONSetFields(mut collections.DocumentMutation) ([]collections.BSONSetField, bool) {
	if hasDuplicateOrConflictingMutationPaths(mut.Ops) {
		return nil, false
	}
	fields := make([]collections.BSONSetField, 0, len(mut.Ops))
	for i := range mut.Ops {
		op := &mut.Ops[i]
		if op.Op == collections.FieldOpSetOnInsert {
			continue
		}
		if op.Op != collections.FieldOpSet || strings.ContainsRune(op.Path, '.') {
			return nil, false
		}
		typ, val, ok := encodeMutateFieldValueBSON(op.Value)
		if !ok {
			return nil, false
		}
		fields = append(fields, collections.BSONSetField{
			Key:   op.Path,
			Value: bson.RawValue{Type: bson.Type(typ), Value: val},
		})
	}
	return fields, len(fields) > 0
}

func encodeMutateFieldValueBSON(v collections.FieldValue) (byte, []byte, bool) {
	switch v.Kind {
	case collections.FieldValueNull:
		return byte(bson.TypeNull), nil, true
	case collections.FieldValueBool:
		return byte(bson.TypeBoolean), bsoncore.AppendBoolean(nil, v.Bool), true
	case collections.FieldValueInt32:
		return byte(bson.TypeInt32), bsoncore.AppendInt32(nil, int32(v.Int64)), true
	case collections.FieldValueInt64:
		return byte(bson.TypeInt64), bsoncore.AppendInt64(nil, v.Int64), true
	case collections.FieldValueFloat64:
		return byte(bson.TypeDouble), bsoncore.AppendDouble(nil, v.Float64), true
	case collections.FieldValueString:
		return byte(bson.TypeString), bsoncore.AppendString(nil, v.Str), true
	case collections.FieldValueBytes:
		return byte(bson.TypeBinary), bsoncore.AppendBinary(nil, 0x00, v.Bytes), true
	case collections.FieldValueDateTime:
		return byte(bson.TypeDateTime), bsoncore.AppendDateTime(nil, v.Int64), true
	case collections.FieldValueTimestamp:
		return byte(bson.TypeTimestamp), bsoncore.AppendTimestamp(nil, v.TimestampT, v.TimestampI), true
	case collections.FieldValueObjectID:
		return byte(bson.TypeObjectID), bsoncore.AppendObjectID(nil, bson.ObjectID(v.ObjectID)), true
	case collections.FieldValueRawBSON:
		if v.BSONType == 0 {
			return 0, nil, false
		}
		return v.BSONType, v.Bytes, true
	default:
		return 0, nil, false
	}
}

func isValidTemplateV1PatchPath(path string) bool {
	if path == "" || path == "_id" || strings.HasPrefix(path, "$") || strings.IndexByte(path, '\\') >= 0 || strings.IndexByte(path, '\x00') >= 0 {
		return false
	}
	if strings.HasPrefix(path, ".") || strings.HasSuffix(path, ".") || strings.Contains(path, "..") {
		return false
	}
	return true
}

func convertMutationToTemplateV1Patches(mut collections.DocumentMutation) ([]collections.TemplateV1FieldPatch, bool) {
	return appendMutationToTemplateV1Patches(make([]collections.TemplateV1FieldPatch, 0, len(mut.Ops)), mut)
}

func appendMutationToTemplateV1Patches(dst []collections.TemplateV1FieldPatch, mut collections.DocumentMutation) ([]collections.TemplateV1FieldPatch, bool) {
	if hasDuplicateOrConflictingMutationPaths(mut.Ops) {
		return dst, false
	}
	start := len(dst)
	var now time.Time
	for i := range mut.Ops {
		op := &mut.Ops[i]
		if op.Op == collections.FieldOpSetOnInsert {
			continue
		}
		if !isValidTemplateV1PatchPath(op.Path) {
			return dst[:start], false
		}
		switch op.Op {
		case collections.FieldOpSet:
			pv, ok := fieldValueToTemplateV1PatchValue(op.Value)
			if !ok {
				return dst[:start], false
			}
			dst = append(dst, collections.TemplateV1FieldPatch{Path: op.Path, Op: collections.TemplateV1PatchSet, Value: pv})
		case collections.FieldOpUnset:
			dst = append(dst, collections.PatchUnset(op.Path))
		case collections.FieldOpInc:
			pv, ok := fieldValueToTemplateV1NumericPatchValue(op.Value)
			if !ok {
				return dst[:start], false
			}
			dst = append(dst, collections.TemplateV1FieldPatch{Path: op.Path, Op: collections.TemplateV1PatchInc, Value: pv})
		case collections.FieldOpMul:
			pv, ok := fieldValueToTemplateV1NumericPatchValue(op.Value)
			if !ok {
				return dst[:start], false
			}
			dst = append(dst, collections.TemplateV1FieldPatch{Path: op.Path, Op: collections.TemplateV1PatchMul, Value: pv})
		case collections.FieldOpMin:
			if op.Value.Kind == collections.FieldValueRawJSON {
				return dst[:start], false
			}
			pv, ok := fieldValueToTemplateV1PatchValue(op.Value)
			if !ok {
				return dst[:start], false
			}
			dst = append(dst, collections.TemplateV1FieldPatch{Path: op.Path, Op: collections.TemplateV1PatchMin, Value: pv})
		case collections.FieldOpMax:
			if op.Value.Kind == collections.FieldValueRawJSON {
				return dst[:start], false
			}
			pv, ok := fieldValueToTemplateV1PatchValue(op.Value)
			if !ok {
				return dst[:start], false
			}
			dst = append(dst, collections.TemplateV1FieldPatch{Path: op.Path, Op: collections.TemplateV1PatchMax, Value: pv})
		case collections.FieldOpCurrentDate:
			if now.IsZero() {
				if !mut.Now.IsZero() {
					now = mut.Now.UTC()
				} else {
					now = time.Now().UTC()
				}
			}
			var pv collections.TemplateV1PatchValue
			if op.CurrentDateTimestamp {
				pv = collections.TemplateV1PatchValue{Kind: collections.TemplateV1PatchValueInt64, Int64: now.Unix()}
			} else {
				pv = collections.TemplateV1PatchValue{Kind: collections.TemplateV1PatchValueString, Str: now.Format(time.RFC3339Nano)}
			}
			dst = append(dst, collections.TemplateV1FieldPatch{Path: op.Path, Op: collections.TemplateV1PatchCurrentDate, Value: pv})
		default:
			return dst[:start], false
		}
	}
	return dst, len(dst) > start
}

func fieldValueToTemplateV1PatchValue(v collections.FieldValue) (collections.TemplateV1PatchValue, bool) {
	switch v.Kind {
	case collections.FieldValueNull:
		return collections.TemplateV1PatchValue{Kind: collections.TemplateV1PatchValueNull}, true
	case collections.FieldValueBool:
		return collections.TemplateV1PatchValue{Kind: collections.TemplateV1PatchValueBool, Bool: v.Bool}, true
	case collections.FieldValueInt32:
		return collections.TemplateV1PatchValue{Kind: collections.TemplateV1PatchValueInt64, Int64: int64(int32(v.Int64))}, true
	case collections.FieldValueInt64:
		return collections.TemplateV1PatchValue{Kind: collections.TemplateV1PatchValueInt64, Int64: v.Int64}, true
	case collections.FieldValueFloat64:
		if math.IsNaN(v.Float64) || math.IsInf(v.Float64, 0) {
			return collections.TemplateV1PatchValue{}, false
		}
		return collections.TemplateV1PatchValue{Kind: collections.TemplateV1PatchValueFloat64, Float64: v.Float64}, true
	case collections.FieldValueString:
		return collections.TemplateV1PatchValue{Kind: collections.TemplateV1PatchValueString, Str: v.Str}, true
	case collections.FieldValueRawJSON:
		trimmed := bytes.TrimSpace(v.Bytes)
		if len(trimmed) == 0 || !json.Valid(trimmed) {
			return collections.TemplateV1PatchValue{}, false
		}
		return collections.TemplateV1PatchValue{Kind: collections.TemplateV1PatchValueRawJSON, RawJSON: trimmed}, true
	default:
		return collections.TemplateV1PatchValue{}, false
	}
}

func fieldValueToTemplateV1NumericPatchValue(v collections.FieldValue) (collections.TemplateV1PatchValue, bool) {
	switch v.Kind {
	case collections.FieldValueInt32:
		return collections.TemplateV1PatchValue{Kind: collections.TemplateV1PatchValueInt64, Int64: int64(int32(v.Int64))}, true
	case collections.FieldValueInt64:
		return collections.TemplateV1PatchValue{Kind: collections.TemplateV1PatchValueInt64, Int64: v.Int64}, true
	case collections.FieldValueFloat64:
		if math.IsNaN(v.Float64) || math.IsInf(v.Float64, 0) {
			return collections.TemplateV1PatchValue{}, false
		}
		return collections.TemplateV1PatchValue{Kind: collections.TemplateV1PatchValueFloat64, Float64: v.Float64}, true
	default:
		return collections.TemplateV1PatchValue{}, false
	}
}

func canBatchJSONSimpleSetMutation(mut collections.DocumentMutation) bool {
	if hasDuplicateOrConflictingMutationPaths(mut.Ops) {
		return false
	}
	setCount := 0
	for i := range mut.Ops {
		op := &mut.Ops[i]
		if op.Op == collections.FieldOpSetOnInsert {
			continue
		}
		if op.Op != collections.FieldOpSet || strings.ContainsRune(op.Path, '.') {
			return false
		}
		switch op.Value.Kind {
		case collections.FieldValueNull,
			collections.FieldValueBool,
			collections.FieldValueInt32,
			collections.FieldValueInt64,
			collections.FieldValueString:
		case collections.FieldValueFloat64:
			if math.IsNaN(op.Value.Float64) || math.IsInf(op.Value.Float64, 0) {
				return false
			}
		case collections.FieldValueRawJSON:
			trimmed := bytes.TrimSpace(op.Value.Bytes)
			if len(trimmed) == 0 || !json.Valid(trimmed) {
				return false
			}
		default:
			return false
		}
		setCount++
	}
	return setCount > 0
}

func applyJSONSimpleSetMutation(current []byte, mut collections.DocumentMutation) ([]byte, bool, error) {
	var seenInline [8]bool
	seen := seenInline[:0]
	if len(mut.Ops) <= len(seenInline) {
		seen = seenInline[:len(mut.Ops)]
	} else {
		seen = make([]bool, len(mut.Ops))
	}

	dst := make([]byte, 0, len(current)+64)
	dst = append(dst, '{')
	first := true
	changed := false
	var valBuf [64]byte

	err := jsonparser.ObjectEach(current, func(key []byte, value []byte, dataType jsonparser.ValueType, _ int) error {
		matchedIdx := -1
		for i := range mut.Ops {
			if mut.Ops[i].Op == collections.FieldOpSetOnInsert {
				continue
			}
			if len(mut.Ops[i].Path) == len(key) && string(key) == mut.Ops[i].Path {
				matchedIdx = i
				break
			}
		}
		if !first {
			dst = append(dst, ',')
		}
		first = false
		dst = appendJSONQuotedString(dst, string(key))
		dst = append(dst, ':')
		if matchedIdx < 0 {
			if dataType == jsonparser.String {
				dst = append(dst, '"')
				dst = append(dst, value...)
				dst = append(dst, '"')
			} else {
				dst = append(dst, value...)
			}
			return nil
		}
		seen[matchedIdx] = true
		val := mut.Ops[matchedIdx].Value
		encoded := appendJSONFieldValue(valBuf[:0], val)
		opChanged := jsonSimpleSetValueChanged(value, dataType, val, encoded)
		if opChanged {
			changed = true
			dst = append(dst, encoded...)
		} else if dataType == jsonparser.String {
			dst = append(dst, '"')
			dst = append(dst, value...)
			dst = append(dst, '"')
		} else {
			dst = append(dst, value...)
		}
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	for i := range mut.Ops {
		if mut.Ops[i].Op == collections.FieldOpSetOnInsert || seen[i] {
			continue
		}
		if !first {
			dst = append(dst, ',')
		}
		first = false
		dst = appendJSONQuotedString(dst, mut.Ops[i].Path)
		dst = append(dst, ':')
		dst = appendJSONFieldValue(dst, mut.Ops[i].Value)
		changed = true
	}
	dst = append(dst, '}')
	if !changed {
		return current, false, nil
	}
	return dst, true, nil
}

func jsonSimpleSetValueChanged(raw []byte, dataType jsonparser.ValueType, v collections.FieldValue, encoded []byte) bool {
	if dataType == jsonparser.String {
		switch v.Kind {
		case collections.FieldValueString:
			if bytes.IndexByte(raw, '\\') < 0 {
				return string(raw) != v.Str
			}
			var unescBuf [64]byte
			if unesc, err := jsonparser.Unescape(raw, unescBuf[:0]); err == nil {
				return string(unesc) != v.Str
			}
			return true
		case collections.FieldValueRawJSON:
			if len(encoded) >= 2 && encoded[0] == '"' {
				var want string
				if json.Unmarshal(encoded, &want) == nil {
					if bytes.IndexByte(raw, '\\') < 0 {
						return string(raw) != want
					}
					var unescBuf [64]byte
					if unesc, err := jsonparser.Unescape(raw, unescBuf[:0]); err == nil {
						return string(unesc) != want
					}
				}
			}
			return true
		default:
			return true
		}
	}
	if len(encoded) == 0 || encoded[0] != '"' {
		return !bytes.Equal(bytes.TrimSpace(raw), encoded)
	}
	return true
}

func appendJSONFieldValue(dst []byte, v collections.FieldValue) []byte {
	switch v.Kind {
	case collections.FieldValueNull:
		return append(dst, "null"...)
	case collections.FieldValueBool:
		if v.Bool {
			return append(dst, "true"...)
		}
		return append(dst, "false"...)
	case collections.FieldValueInt32, collections.FieldValueInt64:
		return strconv.AppendInt(dst, v.Int64, 10)
	case collections.FieldValueFloat64:
		return strconv.AppendFloat(dst, v.Float64, 'g', -1, 64)
	case collections.FieldValueString:
		return appendJSONQuotedString(dst, v.Str)
	case collections.FieldValueRawJSON:
		return append(dst, bytes.TrimSpace(v.Bytes)...)
	default:
		return append(dst, "null"...)
	}
}

func appendJSONQuotedString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 0x20 && c != '"' && c != '\\' {
			continue
		}
		dst = append(dst, s[start:i]...)
		switch c {
		case '"':
			dst = append(dst, '\\', '"')
		case '\\':
			dst = append(dst, '\\', '\\')
		case '\b':
			dst = append(dst, '\\', 'b')
		case '\f':
			dst = append(dst, '\\', 'f')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		default:
			const hex = "0123456789abcdef"
			dst = append(dst, '\\', 'u', '0', '0', hex[c>>4], hex[c&0x0f])
		}
		start = i + 1
	}
	dst = append(dst, s[start:]...)
	dst = append(dst, '"')
	return dst
}

var nativewireMutateCombineItemPool sync.Pool
var nativewireMutateCombineLanePool sync.Pool

func acquireMutateCombineLane() *mutateCombineLane {
	if pooled := nativewireMutateCombineLanePool.Get(); pooled != nil {
		lane := pooled.(*mutateCombineLane)
		lane.draining = false
		lane.lingers = false
		lane.target = 0
		lane.queue = lane.queue[:0]
		if lane.notify == nil {
			lane.notify = make(chan struct{}, 1)
		}
		return lane
	}
	return &mutateCombineLane{
		notify: make(chan struct{}, 1),
	}
}

func releaseMutateCombineLane(lane *mutateCombineLane) {
	if lane == nil {
		return
	}
	clear(lane.queue)
	lane.queue = lane.queue[:0]
	lane.draining = false
	lane.lingers = false
	lane.target = 0
	nativewireMutateCombineLanePool.Put(lane)
}

func acquireMutateCombineItem(req mutateCombineRequest) *mutateCombineItem {
	if pooled := nativewireMutateCombineItemPool.Get(); pooled != nil {
		item := pooled.(*mutateCombineItem)
		item.req = req
		if item.done == nil {
			item.done = make(chan mutateCombineResult, 1)
		}
		if item.promote == nil {
			item.promote = make(chan struct{}, 1)
		}
		return item
	}
	return &mutateCombineItem{
		req:     req,
		done:    make(chan mutateCombineResult, 1),
		promote: make(chan struct{}, 1),
	}
}

func releaseMutateCombineItem(item *mutateCombineItem) {
	if item == nil {
		return
	}
	item.req = mutateCombineRequest{}
	item.bsonSetAttempted = false
	item.bsonSetOK = false
	item.bsonSetSpec = collections.BSONSetUpdateSpec{}
	clear(item.bsonSetFieldsBuf[:])
	if item.bsonSetFieldsExt != nil {
		clear(item.bsonSetFieldsExt[:cap(item.bsonSetFieldsExt)])
		if cap(item.bsonSetFieldsExt) > 32 {
			item.bsonSetFieldsExt = nil
		} else {
			item.bsonSetFieldsExt = item.bsonSetFieldsExt[:0]
		}
	}
	if cap(item.bsonSetRawExt) > 4096 {
		item.bsonSetRawExt = nil
	} else if item.bsonSetRawExt != nil {
		item.bsonSetRawExt = item.bsonSetRawExt[:0]
	}
	nativewireMutateCombineItemPool.Put(item)
}
