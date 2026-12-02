package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/vectorops"
)

const (
	// DefaultOnlineVectorDeltaMaxVectors is the default bounded capacity of the
	// contiguous float32 online delta buffer before automatic compaction triggers.
	DefaultOnlineVectorDeltaMaxVectors = 4096
	// DefaultOnlineVectorTombstoneRatio is the default base-graph tombstone ratio
	// (20%) that triggers automatic background compaction.
	DefaultOnlineVectorTombstoneRatio = 0.20

	// VectorIndexSearchPathOnlineDelta indicates a search served directly from
	// the online float32 delta buffer before any base column_graph is built.
	VectorIndexSearchPathOnlineDelta = VectorIndexSearchPath("online_delta")
	// VectorIndexSearchPathOnlineHybridHNSW indicates a search that traversed a
	// base column_graph with tombstone skipping and merged live online delta rows.
	VectorIndexSearchPathOnlineHybridHNSW = VectorIndexSearchPath("online_hybrid_hnsw")
)

func onlineBitsetContains(bits []uint64, idx int) bool {
	if idx < 0 {
		return false
	}
	word := idx >> 6
	if word >= len(bits) {
		return false
	}
	return bits[word]&(uint64(1)<<(uint(idx)&63)) != 0
}

func onlineBitsetCloneAndSet(bits []uint64, idx int) ([]uint64, bool) {
	if idx < 0 {
		return bits, false
	}
	word := idx >> 6
	mask := uint64(1) << (uint(idx) & 63)
	if word < len(bits) && bits[word]&mask != 0 {
		return bits, false
	}
	needed := word + 1
	if needed < len(bits) {
		needed = len(bits)
	}
	cloned := make([]uint64, needed)
	copy(cloned, bits)
	cloned[word] |= mask
	return cloned, true
}

func onlineVectorDeltaMaxVectorsForDef(def VectorIndexDefinition) int {
	if def.OnlineDeltaMaxVectors > 0 {
		return def.OnlineDeltaMaxVectors
	}
	return DefaultOnlineVectorDeltaMaxVectors
}

// onlineVectorDeltaBuffer is an immutable snapshot of the bounded contiguous
// float32 delta arena. Readers access it completely lock-free.
type onlineVectorDeltaBuffer struct {
	dims      int
	metric    VectorMetric
	count     int
	liveCount int
	vectors   []float32 // 3-index sliced to [:count*dims : count*dims]
	invNorms  []float32 // 3-index sliced to [:count : count]
	normSq    []float64 // 3-index sliced to [:count : count]
	docIDs    [][]byte  // 3-index sliced to [:count : count]
	slotDead  []uint64  // bitset of dead/superseded slots in [0..count)
}

func (b *onlineVectorDeltaBuffer) IsSlotDead(slot int) bool {
	if b == nil || slot < 0 || slot >= b.count {
		return true
	}
	return onlineBitsetContains(b.slotDead, slot)
}

func (b *onlineVectorDeltaBuffer) LiveCount() int {
	if b == nil {
		return 0
	}
	return b.liveCount
}

// ScoreAll scores all live vectors in the contiguous float32 delta buffer using
// SIMD batch scoring for Cosine/InnerProduct and exact squared L2 for L2.
// If allowDoc is non-nil, only documents for which allowDoc(docID) returns true
// are admitted (reused by filtered ANN routes).
func (b *onlineVectorDeltaBuffer) ScoreAll(query []float32, metric VectorMetric, topK int, allowDoc func(docID []byte) bool) ([]VectorIndexSearchResult, error) {
	if topK <= 0 {
		return nil, errors.New("collections: vector index search TopK must be positive")
	}
	if len(query) == 0 {
		return nil, errors.New("collections: vector query cannot be empty")
	}
	if err := validateFloat32Vector(query); err != nil {
		return nil, fmt.Errorf("collections: vector query: %w", err)
	}
	normalizedMetric, err := normalizeVectorMetric(metric)
	if err != nil {
		return nil, err
	}
	var queryInvNorm float32 = 1
	if normalizedMetric == VectorMetricCosine {
		queryInvNorm, err = columnVectorGraphInvNorm(query)
		if err != nil {
			return nil, fmt.Errorf("collections: cosine vector query: %w", err)
		}
	}
	if b == nil || b.liveCount == 0 || b.count == 0 {
		return nil, nil
	}
	if len(query) != b.dims {
		return nil, fmt.Errorf("collections: vector query has dimension %d, want %d", len(query), b.dims)
	}

	limit := min(topK, b.liveCount)
	results := make([]VectorIndexSearchResult, 0, limit)
	admit := func(docID []byte, score float64) {
		cand := VectorIndexSearchResult{
			ID:      bytes.Clone(docID),
			Ordinal: -1,
			Score:   score,
		}
		results = appendBoundedOnlineVectorResult(results, cand, limit)
	}

	switch normalizedMetric {
	case VectorMetricCosine, VectorMetricInnerProduct:
		dots := make([]float32, b.count)
		status := vectorops.DotFloat32Strided(dots, b.vectors, query, b.count, b.dims, b.dims)
		useBatch := !status.Invalid && status.Rows == b.count
		for slot := 0; slot < b.count; slot++ {
			if onlineBitsetContains(b.slotDead, slot) {
				continue
			}
			docID := b.docIDs[slot]
			if allowDoc != nil && !allowDoc(docID) {
				continue
			}
			vec := b.vectors[slot*b.dims : (slot+1)*b.dims]
			var dot float64
			if useBatch {
				dot = float64(dots[slot])
			} else {
				dot = float64(vectorDotProductFloat32(query, vec))
			}
			if math.IsNaN(dot) || math.IsInf(dot, 0) {
				dot = columnVectorGraphNativeDotProductFloat64(query, vec)
			}
			score := dot
			if normalizedMetric == VectorMetricCosine {
				score = dot * float64(queryInvNorm) * float64(b.invNorms[slot])
			}
			if math.IsNaN(score) || math.IsInf(score, 0) {
				continue
			}
			admit(docID, score)
		}
	case VectorMetricL2:
		for slot := 0; slot < b.count; slot++ {
			if onlineBitsetContains(b.slotDead, slot) {
				continue
			}
			docID := b.docIDs[slot]
			if allowDoc != nil && !allowDoc(docID) {
				continue
			}
			vec := b.vectors[slot*b.dims : (slot+1)*b.dims]
			score := -columnVectorGraphNativeL2SquaredFloat64(query, vec)
			if math.IsNaN(score) || math.IsInf(score, 0) {
				continue
			}
			admit(docID, score)
		}
	}
	return results, nil
}

// onlineVectorIndexSnapshot is an immutable point-in-time view of one vector
// index online serving state (base generation + tombstones + delta buffer).
// Published via atomic.Pointer so readers never acquire a lock.
type onlineVectorIndexSnapshot struct {
	indexName           string
	def                 VectorIndexDefinition
	generation          uint64
	baseGraphGeneration uint64
	baseRowCount        int
	tombstones          []uint64
	tombstoneCount      int
	delta               *onlineVectorDeltaBuffer
	hydrated            bool
}

// IsBaseOrdinalTombstoned reports whether a base column_graph ordinal has been
// overwritten or deleted since the base graph generation was built.
func (s *onlineVectorIndexSnapshot) IsBaseOrdinalTombstoned(ordinal int) bool {
	if s == nil {
		return false
	}
	return onlineBitsetContains(s.tombstones, ordinal)
}

// TombstoneBitset returns the immutable base-ordinal tombstone bitset (or nil).
func (s *onlineVectorIndexSnapshot) TombstoneBitset() []uint64 {
	if s == nil || s.tombstoneCount == 0 {
		return nil
	}
	return s.tombstones
}

// TombstoneCount returns the number of tombstoned base graph ordinals.
func (s *onlineVectorIndexSnapshot) TombstoneCount() int {
	if s == nil {
		return 0
	}
	return s.tombstoneCount
}

// TombstoneRatio returns the fraction of base graph ordinals tombstoned.
func (s *onlineVectorIndexSnapshot) TombstoneRatio() float64 {
	if s == nil || s.baseRowCount <= 0 {
		return 0
	}
	return float64(s.tombstoneCount) / float64(s.baseRowCount)
}

// DeltaLiveCount returns the number of live vectors in the online delta buffer.
func (s *onlineVectorIndexSnapshot) DeltaLiveCount() int {
	if s == nil || s.delta == nil {
		return 0
	}
	return s.delta.LiveCount()
}

// HasOnlineOverlay reports whether the snapshot has any base tombstones or live
// delta vectors that must be applied on top of the base graph.
func (s *onlineVectorIndexSnapshot) HasOnlineOverlay() bool {
	if s == nil {
		return false
	}
	return s.tombstoneCount > 0 || (s.delta != nil && s.delta.liveCount > 0)
}

// ScoreDeltaFiltered scores live online delta vectors with an optional
// document-ID filter predicate (hook for filtered ANN routes).
func (s *onlineVectorIndexSnapshot) ScoreDeltaFiltered(query []float32, topK int, allowDoc func(docID []byte) bool) ([]VectorIndexSearchResult, error) {
	if s == nil || s.delta == nil {
		return nil, nil
	}
	return s.delta.ScoreAll(query, s.def.Metric, topK, allowDoc)
}

type onlineVectorIndexState struct {
	indexName string
	mu        sync.Mutex
	snapshot  atomic.Pointer[onlineVectorIndexSnapshot]

	def                 VectorIndexDefinition
	maxDeltaVectors     int
	baseGraphGeneration uint64
	baseRowCount        int
	baseDocIDToOrdinal  map[string]int
	tombstones          []uint64
	tombstoneCount      int

	// Append-only contiguous arena; existing published snapshots only read
	// [:oldCount*dims], so appending at arenaCount is race-free.
	arenaVectors  []float32
	arenaInvNorms []float32
	arenaNormSq   []float64
	arenaDocIDs   [][]byte
	arenaCount    int
	arenaCap      int
	arenaSlotDead []uint64
	arenaLive     int
	docIDToSlot   map[string]int

	genSeq     uint64
	hydrated   bool
	compacting atomic.Bool
}

func newOnlineVectorIndexState(def VectorIndexDefinition) *onlineVectorIndexState {
	s := &onlineVectorIndexState{
		indexName:       def.Name,
		def:             def,
		maxDeltaVectors: onlineVectorDeltaMaxVectorsForDef(def),
		docIDToSlot:     make(map[string]int),
	}
	s.publishLocked()
	return s
}

func (s *onlineVectorIndexState) ensureArenaCapacityLocked(additional int) {
	dims := s.def.Dimensions
	if dims <= 0 {
		return
	}
	needed := s.arenaCount + additional
	if needed <= s.arenaCap {
		return
	}
	liveNeeded := s.arenaLive + additional
	nextCap := s.arenaCap
	if nextCap < 64 {
		nextCap = 64
	}
	for nextCap < liveNeeded {
		nextCap *= 2
	}
	newVectors := make([]float32, nextCap*dims)
	newInvNorms := make([]float32, nextCap)
	newNormSq := make([]float64, nextCap)
	newDocIDs := make([][]byte, nextCap)
	newDocIDToSlot := make(map[string]int, liveNeeded)

	dstSlot := 0
	for srcSlot := 0; srcSlot < s.arenaCount; srcSlot++ {
		if onlineBitsetContains(s.arenaSlotDead, srcSlot) {
			continue
		}
		copy(newVectors[dstSlot*dims:(dstSlot+1)*dims], s.arenaVectors[srcSlot*dims:(srcSlot+1)*dims])
		newInvNorms[dstSlot] = s.arenaInvNorms[srcSlot]
		newNormSq[dstSlot] = s.arenaNormSq[srcSlot]
		newDocIDs[dstSlot] = s.arenaDocIDs[srcSlot]
		newDocIDToSlot[string(newDocIDs[dstSlot])] = dstSlot
		dstSlot++
	}
	s.arenaVectors = newVectors
	s.arenaInvNorms = newInvNorms
	s.arenaNormSq = newNormSq
	s.arenaDocIDs = newDocIDs
	s.arenaCount = dstSlot
	s.arenaCap = nextCap
	s.arenaSlotDead = nil
	s.arenaLive = dstSlot
	s.docIDToSlot = newDocIDToSlot
}

func (s *onlineVectorIndexState) upsertLocked(docID []byte, vector []float32) bool {
	dims := s.def.Dimensions
	if dims <= 0 || len(vector) != dims {
		return false
	}
	if err := validateFloat32Vector(vector); err != nil {
		return false
	}
	normSq := vectorNormSquared(vector)
	var invNorm float32 = 1
	if s.def.Metric == VectorMetricCosine {
		if normSq == 0 || math.IsNaN(normSq) || math.IsInf(normSq, 0) {
			return false
		}
		inv := 1 / math.Sqrt(normSq)
		if math.IsNaN(inv) || math.IsInf(inv, 0) || inv > math.MaxFloat32 {
			return false
		}
		invNorm = float32(inv)
	}

	key := string(docID)
	if baseOrd, ok := s.baseDocIDToOrdinal[key]; ok {
		var changed bool
		s.tombstones, changed = onlineBitsetCloneAndSet(s.tombstones, baseOrd)
		if changed {
			s.tombstoneCount++
		}
	}
	if oldSlot, ok := s.docIDToSlot[key]; ok {
		var changed bool
		s.arenaSlotDead, changed = onlineBitsetCloneAndSet(s.arenaSlotDead, oldSlot)
		if changed {
			s.arenaLive--
		}
	}
	s.ensureArenaCapacityLocked(1)
	slot := s.arenaCount
	copy(s.arenaVectors[slot*dims:(slot+1)*dims], vector)
	s.arenaInvNorms[slot] = invNorm
	s.arenaNormSq[slot] = normSq
	ownedID := bytes.Clone(docID)
	s.arenaDocIDs[slot] = ownedID
	s.docIDToSlot[string(ownedID)] = slot
	s.arenaCount++
	s.arenaLive++
	return true
}

func (s *onlineVectorIndexState) deleteLocked(docID []byte) bool {
	key := string(docID)
	mutated := false
	if baseOrd, ok := s.baseDocIDToOrdinal[key]; ok {
		var changed bool
		s.tombstones, changed = onlineBitsetCloneAndSet(s.tombstones, baseOrd)
		if changed {
			s.tombstoneCount++
			mutated = true
		}
	}
	if oldSlot, ok := s.docIDToSlot[key]; ok {
		var changed bool
		s.arenaSlotDead, changed = onlineBitsetCloneAndSet(s.arenaSlotDead, oldSlot)
		if changed {
			s.arenaLive--
			mutated = true
		}
		delete(s.docIDToSlot, key)
	}
	return mutated
}

func (s *onlineVectorIndexState) compactDeltaArenaLocked() {
	dims := s.def.Dimensions
	if dims <= 0 || s.arenaLive == s.arenaCount {
		return
	}
	if s.arenaLive == 0 {
		s.arenaVectors = nil
		s.arenaInvNorms = nil
		s.arenaNormSq = nil
		s.arenaDocIDs = nil
		s.arenaCount = 0
		s.arenaCap = 0
		s.arenaSlotDead = nil
		s.docIDToSlot = make(map[string]int)
		return
	}
	nextCap := 64
	for nextCap < s.arenaLive {
		nextCap *= 2
	}
	newVectors := make([]float32, nextCap*dims)
	newInvNorms := make([]float32, nextCap)
	newNormSq := make([]float64, nextCap)
	newDocIDs := make([][]byte, nextCap)
	newDocIDToSlot := make(map[string]int, s.arenaLive)
	dst := 0
	for src := 0; src < s.arenaCount; src++ {
		if onlineBitsetContains(s.arenaSlotDead, src) {
			continue
		}
		copy(newVectors[dst*dims:(dst+1)*dims], s.arenaVectors[src*dims:(src+1)*dims])
		newInvNorms[dst] = s.arenaInvNorms[src]
		newNormSq[dst] = s.arenaNormSq[src]
		newDocIDs[dst] = s.arenaDocIDs[src]
		newDocIDToSlot[string(newDocIDs[dst])] = dst
		dst++
	}
	s.arenaVectors = newVectors
	s.arenaInvNorms = newInvNorms
	s.arenaNormSq = newNormSq
	s.arenaDocIDs = newDocIDs
	s.arenaCount = dst
	s.arenaCap = nextCap
	s.arenaSlotDead = nil
	s.arenaLive = dst
	s.docIDToSlot = newDocIDToSlot
}

func (s *onlineVectorIndexState) publishLocked() *onlineVectorIndexSnapshot {
	s.genSeq++
	dims := s.def.Dimensions
	var delta *onlineVectorDeltaBuffer
	if s.arenaCount > 0 && dims > 0 {
		vecEnd := s.arenaCount * dims
		delta = &onlineVectorDeltaBuffer{
			dims:      dims,
			metric:    s.def.Metric,
			count:     s.arenaCount,
			liveCount: s.arenaLive,
			vectors:   s.arenaVectors[:vecEnd:vecEnd],
			invNorms:  s.arenaInvNorms[:s.arenaCount:s.arenaCount],
			normSq:    s.arenaNormSq[:s.arenaCount:s.arenaCount],
			docIDs:    s.arenaDocIDs[:s.arenaCount:s.arenaCount],
			slotDead:  s.arenaSlotDead,
		}
	}
	snap := &onlineVectorIndexSnapshot{
		indexName:           s.indexName,
		def:                 s.def,
		generation:          s.genSeq,
		baseGraphGeneration: s.baseGraphGeneration,
		baseRowCount:        s.baseRowCount,
		tombstones:          s.tombstones,
		tombstoneCount:      s.tombstoneCount,
		delta:               delta,
		hydrated:            s.hydrated,
	}
	s.snapshot.Store(snap)
	return snap
}

func (s *onlineVectorIndexState) shouldAutoCompactLocked() bool {
	if !s.hydrated {
		return false
	}
	if s.maxDeltaVectors > 0 && s.arenaLive >= s.maxDeltaVectors {
		return true
	}
	if s.baseRowCount > 0 && float64(s.tombstoneCount)/float64(s.baseRowCount) >= DefaultOnlineVectorTombstoneRatio {
		return true
	}
	return false
}

// onlineVectorCollectionState holds per-collection online vector index states
// and coordinates background compaction lifecycle cleanly on Close.
type onlineVectorCollectionState struct {
	mu       sync.RWMutex
	indexes  map[string]*onlineVectorIndexState
	bgMu     sync.Mutex
	bgCtx    context.Context
	bgCancel context.CancelFunc
	bgWG     sync.WaitGroup
	closed   atomic.Bool
}

func newOnlineVectorCollectionState() *onlineVectorCollectionState {
	ctx, cancel := context.WithCancel(context.Background())
	return &onlineVectorCollectionState{
		indexes:  make(map[string]*onlineVectorIndexState),
		bgCtx:    ctx,
		bgCancel: cancel,
	}
}

func (cs *onlineVectorCollectionState) close() {
	if cs == nil {
		return
	}
	cs.bgMu.Lock()
	alreadyClosed := cs.closed.Swap(true)
	cancel := cs.bgCancel
	cs.bgMu.Unlock()
	if !alreadyClosed && cancel != nil {
		cancel()
	}
	cs.bgWG.Wait()
}

func (cs *onlineVectorCollectionState) getOrCreate(def VectorIndexDefinition) *onlineVectorIndexState {
	cs.mu.RLock()
	st := cs.indexes[def.Name]
	cs.mu.RUnlock()
	if st != nil {
		return st
	}
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if st = cs.indexes[def.Name]; st != nil {
		return st
	}
	st = newOnlineVectorIndexState(def)
	cs.indexes[def.Name] = st
	return st
}

func (cs *onlineVectorCollectionState) markAllUnhydrated() {
	if cs == nil {
		return
	}
	cs.mu.RLock()
	states := make([]*onlineVectorIndexState, 0, len(cs.indexes))
	for _, st := range cs.indexes {
		states = append(states, st)
	}
	cs.mu.RUnlock()
	for _, st := range states {
		st.mu.Lock()
		st.hydrated = false
		st.publishLocked()
		st.mu.Unlock()
	}
}

func (c *Collection) getOnlineVectorCollectionState() *onlineVectorCollectionState {
	if c == nil {
		return nil
	}
	if c.writeDomain != nil {
		c.writeDomain.onlineVectorStateMu.Lock()
		if c.writeDomain.onlineVectorState == nil {
			c.writeDomain.onlineVectorState = newOnlineVectorCollectionState()
		}
		st := c.writeDomain.onlineVectorState
		c.writeDomain.onlineVectorStateMu.Unlock()
		return st
	}
	c.onlineVectorStateMu.Lock()
	if c.onlineVectorState == nil {
		c.onlineVectorState = newOnlineVectorCollectionState()
	}
	st := c.onlineVectorState
	c.onlineVectorStateMu.Unlock()
	return st
}

func (c *Collection) closeOnlineVectorState() {
	if c == nil {
		return
	}
	if c.writeDomain != nil {
		c.writeDomain.onlineVectorStateMu.Lock()
		st := c.writeDomain.onlineVectorState
		c.writeDomain.onlineVectorStateMu.Unlock()
		if st != nil {
			st.close()
		}
		return
	}
	c.onlineVectorStateMu.Lock()
	st := c.onlineVectorState
	c.onlineVectorStateMu.Unlock()
	if st != nil {
		st.close()
	}
}

func (m *CollectionManager) closeOnlineVectorStates() {
	if m == nil {
		return
	}
	m.domainMu.RLock()
	domains := make([]*collectionWriteDomain, 0, len(m.domains))
	for _, domain := range m.domains {
		if domain != nil {
			domains = append(domains, domain)
		}
	}
	m.domainMu.RUnlock()
	for _, domain := range domains {
		domain.onlineVectorStateMu.Lock()
		st := domain.onlineVectorState
		domain.onlineVectorStateMu.Unlock()
		if st != nil {
			st.close()
		}
	}
}

func (c *Collection) currentVectorIndexDefinitions() ([]VectorIndexDefinition, DocumentFormat) {
	if c == nil {
		return nil, DocumentFormatJSON
	}
	meta := c.meta.Load()
	if meta == nil || len(meta.VectorIndexes) == 0 {
		return nil, DocumentFormatJSON
	}
	return meta.VectorIndexes, normalizedDocumentFormat(meta.Options.DocumentFormat)
}

func (c *Collection) invalidateOnlineVectorStates() {
	if c == nil {
		return
	}
	if c.writeDomain != nil {
		c.writeDomain.onlineVectorStateMu.Lock()
		st := c.writeDomain.onlineVectorState
		c.writeDomain.onlineVectorStateMu.Unlock()
		if st != nil {
			st.markAllUnhydrated()
		}
		return
	}
	c.onlineVectorStateMu.Lock()
	st := c.onlineVectorState
	c.onlineVectorStateMu.Unlock()
	if st != nil {
		st.markAllUnhydrated()
	}
}

func extractOnlineDeltaVector(format DocumentFormat, document []byte, fieldPath []string) ([]float32, bool, error) {
	if len(document) == 0 {
		return nil, false, nil
	}
	if format == DocumentFormatBSON {
		return vectorFromBSONField(document, fieldPath)
	}
	return vectorFromJSONField(document, fieldPath)
}

func (c *Collection) recordOnlineVectorUpsert(docID, document []byte) {
	if c == nil || len(docID) == 0 {
		return
	}
	defs, format := c.currentVectorIndexDefinitions()
	if len(defs) == 0 {
		return
	}
	cs := c.getOnlineVectorCollectionState()
	if cs == nil {
		return
	}
	for _, def := range defs {
		if def.Strategy != "" && def.Strategy != VectorIndexStrategyColumnGraph {
			continue
		}
		st := cs.getOrCreate(def)
		fieldPath, err := parseVectorFieldPath(def.Field)
		if err != nil {
			continue
		}
		vec, ok, vecErr := extractOnlineDeltaVector(format, document, fieldPath)
		st.mu.Lock()
		if !st.hydrated {
			st.mu.Unlock()
			continue
		}
		if vecErr != nil || !ok {
			if st.deleteLocked(docID) {
				st.publishLocked()
			}
		} else if st.upsertLocked(docID, vec) {
			st.publishLocked()
		}
		shouldCompact := st.shouldAutoCompactLocked()
		st.mu.Unlock()
		if shouldCompact {
			c.maybeTriggerAutoCompaction(cs, st)
		}
	}
}

func (c *Collection) recordOnlineVectorUpserts(docIDs, documents [][]byte) {
	if c == nil || len(docIDs) == 0 || len(docIDs) != len(documents) {
		return
	}
	defs, format := c.currentVectorIndexDefinitions()
	if len(defs) == 0 {
		return
	}
	cs := c.getOnlineVectorCollectionState()
	if cs == nil {
		return
	}
	for _, def := range defs {
		if def.Strategy != "" && def.Strategy != VectorIndexStrategyColumnGraph {
			continue
		}
		st := cs.getOrCreate(def)
		fieldPath, err := parseVectorFieldPath(def.Field)
		if err != nil {
			continue
		}
		st.mu.Lock()
		if !st.hydrated {
			st.mu.Unlock()
			continue
		}
		changed := false
		for i := range docIDs {
			if len(docIDs[i]) == 0 {
				continue
			}
			vec, ok, vecErr := extractOnlineDeltaVector(format, documents[i], fieldPath)
			if vecErr != nil || !ok {
				if st.deleteLocked(docIDs[i]) {
					changed = true
				}
			} else if st.upsertLocked(docIDs[i], vec) {
				changed = true
			}
		}
		if changed {
			st.publishLocked()
		}
		shouldCompact := st.shouldAutoCompactLocked()
		st.mu.Unlock()
		if shouldCompact {
			c.maybeTriggerAutoCompaction(cs, st)
		}
	}
}

func (c *Collection) recordOnlineVectorDelete(docID []byte) {
	if c == nil || len(docID) == 0 {
		return
	}
	defs, _ := c.currentVectorIndexDefinitions()
	if len(defs) == 0 {
		return
	}
	cs := c.getOnlineVectorCollectionState()
	if cs == nil {
		return
	}
	for _, def := range defs {
		if def.Strategy != "" && def.Strategy != VectorIndexStrategyColumnGraph {
			continue
		}
		st := cs.getOrCreate(def)
		st.mu.Lock()
		if !st.hydrated {
			st.mu.Unlock()
			continue
		}
		if st.deleteLocked(docID) {
			st.publishLocked()
		}
		shouldCompact := st.shouldAutoCompactLocked()
		st.mu.Unlock()
		if shouldCompact {
			c.maybeTriggerAutoCompaction(cs, st)
		}
	}
}

func (c *Collection) recordOnlineVectorDeletes(docIDs [][]byte) {
	if c == nil || len(docIDs) == 0 {
		return
	}
	defs, _ := c.currentVectorIndexDefinitions()
	if len(defs) == 0 {
		return
	}
	cs := c.getOnlineVectorCollectionState()
	if cs == nil {
		return
	}
	for _, def := range defs {
		if def.Strategy != "" && def.Strategy != VectorIndexStrategyColumnGraph {
			continue
		}
		st := cs.getOrCreate(def)
		st.mu.Lock()
		if !st.hydrated {
			st.mu.Unlock()
			continue
		}
		changed := false
		for _, id := range docIDs {
			if len(id) == 0 {
				continue
			}
			if st.deleteLocked(id) {
				changed = true
			}
		}
		if changed {
			st.publishLocked()
		}
		shouldCompact := st.shouldAutoCompactLocked()
		st.mu.Unlock()
		if shouldCompact {
			c.maybeTriggerAutoCompaction(cs, st)
		}
	}
}

func isOnlineVectorFailClosedReason(reason VectorIndexReason) bool {
	switch reason {
	case VectorIndexReasonColumnGraphCorrupt,
		VectorIndexReasonColumnGraphAssetMismatch,
		VectorIndexReasonColumnGraphUnsupportedMetric,
		VectorIndexReasonUnsupportedStrategy:
		return true
	default:
		return false
	}
}

// onlineVectorSnapshot returns the hydrated lock-free snapshot for indexName
// (clean helper hook for both SearchVectorIndex and Wave B3 filtered ANN).
func (c *Collection) onlineVectorSnapshot(indexName string) (*onlineVectorIndexSnapshot, VectorIndexStatus, error) {
	if c == nil {
		return nil, VectorIndexStatus{}, errCollectionNil
	}
	if c.db == nil {
		return nil, VectorIndexStatus{}, errCollectionDBNil
	}
	if err := c.flushBufferedWrites(); err != nil {
		return nil, VectorIndexStatus{}, err
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return nil, VectorIndexStatus{}, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()

	catalog, err := c.catalogForSnapshot(snap)
	if err != nil {
		return nil, VectorIndexStatus{}, err
	}
	if catalog == nil {
		return nil, VectorIndexStatus{}, errCollectionNotFound
	}
	def, ok := findVectorIndex(catalog.meta.VectorIndexes, indexName)
	if !ok {
		return nil, VectorIndexStatus{}, ErrIndexNotFound
	}
	if def.Strategy != "" && def.Strategy != VectorIndexStrategyColumnGraph {
		status := VectorIndexStatus{
			Name:     def.Name,
			Strategy: def.Strategy,
			State:    VectorIndexStateColumnGraphUnavailable,
			Reason:   VectorIndexReasonUnsupportedStrategy,
		}
		return nil, status, fmt.Errorf("%w: vector index %q uses unsupported strategy %q", ErrVectorIndexSearchUnavailable, def.Name, def.Strategy)
	}
	if _, err := normalizeVectorMetric(def.Metric); err != nil {
		status := VectorIndexStatus{
			Name:     def.Name,
			Strategy: def.Strategy,
			State:    VectorIndexStateColumnGraphUnavailable,
			Reason:   VectorIndexReasonColumnGraphUnsupportedMetric,
		}
		return nil, status, fmt.Errorf("%w: column_graph vector index %q uses unsupported metric %q", ErrVectorIndexSearchUnavailable, def.Name, def.Metric)
	}
	status, statusErr := c.columnGraphVectorIndexStatusAtSnapshot(def.Name, snap)
	if statusErr != nil {
		return nil, status, statusErr
	}
	if isOnlineVectorFailClosedReason(status.Reason) {
		return nil, status, fmt.Errorf("%w: column_graph %q fail-closed: state=%s reason=%s", ErrVectorIndexSearchUnavailable, def.Name, status.State, status.Reason)
	}

	cs := c.getOnlineVectorCollectionState()
	st := cs.getOrCreate(def)
	cur := st.snapshot.Load()
	if status.Loaded {
		// Base column_graph matches the current manifest snapshot 100%.
		// If there is no active online overlay, let the caller take the
		// existing zero-overhead fast path directly.
		if cur == nil || !cur.hydrated || !cur.HasOnlineOverlay() {
			return nil, status, nil
		}
	}
	if cur != nil && cur.hydrated && cur.def.Metric == def.Metric && cur.def.Dimensions == def.Dimensions && cur.def.Field == def.Field {
		if !status.Loaded && status.Reason != VectorIndexReasonColumnGraphUnsupportedVisibility {
			return cur, status, nil
		}
		if status.Reason == VectorIndexReasonColumnGraphUnsupportedVisibility && cur.baseGraphGeneration != 0 {
			return cur, status, nil
		}
	}
	hydratedSnap, err := c.rehydrateOnlineVectorIndexStateAtSnapshot(st, def, status, snap)
	if err != nil {
		return nil, status, err
	}
	return hydratedSnap, status, nil
}

func onlineBasePackVectorMatchesPrimary(metric VectorMetric, packVec, primaryVec []float32) bool {
	if len(packVec) != len(primaryVec) {
		return false
	}
	if metric != VectorMetricCosine {
		return slices.Equal(packVec, primaryVec)
	}
	invNorm, err := columnVectorGraphInvNorm(primaryVec)
	if err != nil {
		return false
	}
	for i, v := range primaryVec {
		normalized := v * invNorm
		if math.Abs(float64(packVec[i]-normalized)) > 1e-5 {
			return false
		}
	}
	return true
}

// rehydrateOnlineVectorIndexStateAtSnapshot deterministically reconciles the
// in-memory online delta buffer and base-ordinal tombstone bitmap against the
// persisted primary collection documents and (optional) base hnsw_search_pack.
func (c *Collection) rehydrateOnlineVectorIndexStateAtSnapshot(st *onlineVectorIndexState, def VectorIndexDefinition, status VectorIndexStatus, snap *backenddb.Snapshot) (*onlineVectorIndexSnapshot, error) {
	fieldPath, err := parseVectorFieldPath(def.Field)
	if err != nil {
		return nil, err
	}

	var baseGen uint64
	var baseRowCount int
	var baseDocIDToOrdinal map[string]int
	var basePack *columnHNSWSearchPackPreparedView

	if status.Loaded || status.Reason == VectorIndexReasonColumnGraphUnsupportedVisibility {
		if pack, gen, ok := c.openOnlineBaseHNSWSearchPackAtSnapshot(def, snap); ok {
			basePack = pack
			defer func() { _ = basePack.Close() }()
			baseGen = gen
			baseRowCount = pack.Header.Rows
			baseDocIDToOrdinal = make(map[string]int, baseRowCount)
			for ord := 0; ord < baseRowCount; ord++ {
				if id, ok := pack.documentIDForOrdinal(ord); ok {
					baseDocIDToOrdinal[string(id)] = ord
				}
			}
		}
	}

	materializer, err := c.NewStoredDocumentJSONMaterializer()
	if err != nil {
		return nil, err
	}
	defer func() { _ = materializer.Close() }()

	type deltaEntry struct {
		id  []byte
		vec []float32
	}
	var deltaEntries []deltaEntry
	seenBase := make([]bool, baseRowCount)
	var tombstones []uint64
	tombstoneCount := 0

	_, scanErr := c.ScanDocumentsFunc(maxCollectionInt, func(record DocumentRecord) (bool, error) {
		vec, ok, vecErr := vectorFromStoredDocument(materializer, record.Document, fieldPath)
		if vecErr != nil {
			ok = false
		}
		if baseOrd, inBase := baseDocIDToOrdinal[string(record.ID)]; inBase {
			seenBase[baseOrd] = true
			if !ok || len(vec) != def.Dimensions {
				var changed bool
				tombstones, changed = onlineBitsetCloneAndSet(tombstones, baseOrd)
				if changed {
					tombstoneCount++
				}
				return true, nil
			}
			packVec, hasPackVec := basePack.normalizedVectorForOrdinal(baseOrd)
			if !hasPackVec || !onlineBasePackVectorMatchesPrimary(def.Metric, packVec, vec) {
				var changed bool
				tombstones, changed = onlineBitsetCloneAndSet(tombstones, baseOrd)
				if changed {
					tombstoneCount++
				}
				deltaEntries = append(deltaEntries, deltaEntry{
					id:  bytes.Clone(record.ID),
					vec: append([]float32(nil), vec...),
				})
			}
			return true, nil
		}
		if ok && len(vec) == def.Dimensions {
			deltaEntries = append(deltaEntries, deltaEntry{
				id:  bytes.Clone(record.ID),
				vec: append([]float32(nil), vec...),
			})
		}
		return true, nil
	})
	if scanErr != nil {
		return nil, scanErr
	}
	for ord := 0; ord < baseRowCount; ord++ {
		if !seenBase[ord] {
			var changed bool
			tombstones, changed = onlineBitsetCloneAndSet(tombstones, ord)
			if changed {
				tombstoneCount++
			}
		}
	}

	st.mu.Lock()
	defer st.mu.Unlock()
	st.def = def
	st.maxDeltaVectors = onlineVectorDeltaMaxVectorsForDef(def)
	st.baseGraphGeneration = baseGen
	st.baseRowCount = baseRowCount
	st.baseDocIDToOrdinal = baseDocIDToOrdinal
	st.tombstones = tombstones
	st.tombstoneCount = tombstoneCount
	st.arenaVectors = nil
	st.arenaInvNorms = nil
	st.arenaNormSq = nil
	st.arenaDocIDs = nil
	st.arenaCount = 0
	st.arenaCap = 0
	st.arenaSlotDead = nil
	st.arenaLive = 0
	st.docIDToSlot = make(map[string]int, len(deltaEntries))
	for _, entry := range deltaEntries {
		st.upsertLocked(entry.id, entry.vec)
	}
	st.hydrated = true
	return st.publishLocked(), nil
}

func compareOnlineVectorResults(left, right VectorIndexSearchResult) int {
	if left.Score > right.Score {
		return -1
	}
	if left.Score < right.Score {
		return 1
	}
	return bytes.Compare(left.ID, right.ID)
}

func appendBoundedOnlineVectorResult(matches []VectorIndexSearchResult, result VectorIndexSearchResult, limit int) []VectorIndexSearchResult {
	if limit <= 0 {
		return matches
	}
	if len(matches) == limit && compareOnlineVectorResults(result, matches[len(matches)-1]) >= 0 {
		return matches
	}
	matches = append(matches, result)
	for i := len(matches) - 1; i > 0 && compareOnlineVectorResults(matches[i], matches[i-1]) < 0; i-- {
		matches[i], matches[i-1] = matches[i-1], matches[i]
	}
	if len(matches) > limit {
		matches = matches[:limit]
	}
	return matches
}

// mergeOnlineVectorSearchResults merges base HNSW results and online delta
// results into a deterministic top-K ordered by (Score desc, ID asc).
// If the same document ID appears in both, the online delta result wins.
func mergeOnlineVectorSearchResults(base, delta []VectorIndexSearchResult, topK int) []VectorIndexSearchResult {
	if topK <= 0 {
		return nil
	}
	if len(delta) == 0 {
		if len(base) > topK {
			return base[:topK]
		}
		return base
	}
	if len(base) == 0 {
		if len(delta) > topK {
			return delta[:topK]
		}
		return delta
	}
	deltaIDs := make(map[string]struct{}, len(delta))
	combined := make([]VectorIndexSearchResult, 0, len(base)+len(delta))
	for _, r := range delta {
		deltaIDs[string(r.ID)] = struct{}{}
		combined = append(combined, r)
	}
	for _, r := range base {
		if _, superseded := deltaIDs[string(r.ID)]; superseded {
			continue
		}
		combined = append(combined, r)
	}
	slices.SortFunc(combined, compareOnlineVectorResults)
	if len(combined) > topK {
		combined = combined[:topK]
	}
	return combined
}

func (c *Collection) populateOnlineVectorResultDocuments(results []VectorIndexSearchResult) error {
	if len(results) == 0 {
		return nil
	}
	for i := range results {
		if len(results[i].Document) > 0 {
			continue
		}
		doc, err := c.Get(results[i].ID)
		if err != nil {
			return err
		}
		results[i].Document = doc
	}
	return nil
}

// searchVectorIndexOnlineDeltaOnly serves a query directly from the hydrated
// online delta buffer when no base column_graph has been built yet.
func (c *Collection) searchVectorIndexOnlineDeltaOnly(opts VectorIndexSearchOptions, onlineSnap *onlineVectorIndexSnapshot) (VectorIndexSearchResponse, error) {
	results, err := onlineSnap.ScoreDeltaFiltered(opts.Query, opts.TopK, nil)
	if err != nil {
		return VectorIndexSearchResponse{}, err
	}
	if opts.IncludeDocuments && len(results) > 0 {
		if err := c.populateOnlineVectorResultDocuments(results); err != nil {
			return VectorIndexSearchResponse{}, err
		}
	}
	resp := VectorIndexSearchResponse{
		IndexName: onlineSnap.def.Name,
		Strategy:  onlineSnap.def.Strategy,
		Path:      VectorIndexSearchPathOnlineDelta,
		Status: VectorIndexStatus{
			Name:     onlineSnap.def.Name,
			Strategy: onlineSnap.def.Strategy,
			State:    VectorIndexStateColumnGraphLoaded,
			Loaded:   true,
		},
		Results: results,
	}
	resp.Stats.Candidates = uint64(onlineSnap.DeltaLiveCount())
	return resp, nil
}

// recordOnlineVectorUpsertIDs updates hydrated per-index online delta buffers
// and base-ordinal tombstones from the committed snapshot without acquiring
// schema or admission locks.
func (c *Collection) recordOnlineVectorUpsertIDs(documentIDs [][]byte) {
	if c == nil || c.db == nil || len(documentIDs) == 0 {
		return
	}
	defs, _ := c.currentVectorIndexDefinitions()
	if len(defs) == 0 {
		return
	}
	cs := c.getOnlineVectorCollectionState()
	if cs == nil {
		return
	}
	type activeIndex struct {
		def       VectorIndexDefinition
		st        *onlineVectorIndexState
		fieldPath []string
	}
	var active []activeIndex
	for _, def := range defs {
		if def.Strategy != "" && def.Strategy != VectorIndexStrategyColumnGraph {
			continue
		}
		st := cs.getOrCreate(def)
		cur := st.snapshot.Load()
		if cur == nil || !cur.hydrated {
			continue
		}
		fieldPath, err := parseVectorFieldPath(def.Field)
		if err != nil {
			continue
		}
		active = append(active, activeIndex{def: def, st: st, fieldPath: fieldPath})
	}
	if len(active) == 0 {
		return
	}

	materializer, err := c.NewStoredDocumentJSONMaterializer()
	if err != nil {
		cs.markAllUnhydrated()
		return
	}
	defer func() { _ = materializer.Close() }()

	docs := make([][]byte, len(documentIDs))
	found := make([]bool, len(documentIDs))
	anyMissing := false
	var scratch []byte
	for i, id := range documentIDs {
		if len(id) == 0 {
			continue
		}
		raw, ok, getErr := c.GetInto(id, scratch[:0])
		if getErr != nil {
			cs.markAllUnhydrated()
			return
		}
		if !ok {
			anyMissing = true
			continue
		}
		docs[i] = bytes.Clone(raw)
		found[i] = true
		scratch = raw
	}
	if anyMissing {
		cs.markAllUnhydrated()
		return
	}

	for _, idx := range active {
		idx.st.mu.Lock()
		if !idx.st.hydrated {
			idx.st.mu.Unlock()
			continue
		}
		changed := false
		for i, id := range documentIDs {
			if !found[i] {
				continue
			}
			vec, ok, vecErr := vectorFromStoredDocument(materializer, docs[i], idx.fieldPath)
			if vecErr != nil || !ok {
				if idx.st.deleteLocked(id) {
					changed = true
				}
			} else if idx.st.upsertLocked(id, vec) {
				changed = true
			}
		}
		if changed {
			idx.st.publishLocked()
		}
		shouldCompact := idx.st.shouldAutoCompactLocked()
		idx.st.mu.Unlock()
		if shouldCompact {
			c.maybeTriggerAutoCompaction(cs, idx.st)
		}
	}
}

// searchVectorIndexOnlineHybrid traverses the persisted base hnsw_search_pack
// with tombstone skipping (preserving graph connectivity by expanding tombstoned
// neighbors) and merges live online delta vectors into a deterministic top-K.
func (c *Collection) searchVectorIndexOnlineHybrid(opts VectorIndexSearchOptions, onlineSnap *onlineVectorIndexSnapshot) (VectorIndexSearchResponse, error) {
	if err := validateVectorIndexSearchRequest(opts.TopK, opts.EfSearch); err != nil {
		return VectorIndexSearchResponse{}, err
	}
	if !opts.IncludeDocuments && documentFetchOptionsHasProjection(opts.DocumentFetchOptions) {
		return VectorIndexSearchResponse{}, errors.New("collections: vector index document projection requires IncludeDocuments")
	}
	statsMode, err := columnVectorGraphNativeSearchStatsModeFromPublic(opts.StatsMode)
	if err != nil {
		return VectorIndexSearchResponse{}, err
	}
	queryMode, err := normalizeVectorIndexSearchQueryMode(opts.QueryMode, opts.QuantizedIndexName, opts.QuantizedRerankCandidates, opts.TopK)
	if err != nil {
		return VectorIndexSearchResponse{}, err
	}

	efSearch := opts.EfSearch
	if efSearch == 0 {
		efSearch = onlineSnap.def.EfSearch
	}
	if efSearch < opts.TopK {
		efSearch = opts.TopK
	}
	if onlineSnap.tombstoneCount > 0 && onlineSnap.baseRowCount > 0 {
		liveRatio := float64(onlineSnap.baseRowCount-onlineSnap.tombstoneCount) / float64(onlineSnap.baseRowCount)
		if liveRatio > 0 && liveRatio < 1 {
			boosted := int(math.Ceil(float64(efSearch) / liveRatio))
			if boosted > efSearch {
				efSearch = min(boosted, onlineSnap.baseRowCount)
			}
		}
	}

	baseResp := VectorIndexSearchResponse{
		IndexName: onlineSnap.def.Name,
		Strategy:  onlineSnap.def.Strategy,
		Path:      VectorIndexSearchPathOnlineHybridHNSW,
		Status: VectorIndexStatus{
			Name:     onlineSnap.def.Name,
			Strategy: onlineSnap.def.Strategy,
			State:    VectorIndexStateColumnGraphLoaded,
			Loaded:   true,
		},
	}

	var baseResults []VectorIndexSearchResult
	if onlineSnap.baseGraphGeneration != 0 && onlineSnap.baseRowCount > onlineSnap.tombstoneCount {
		snap := c.db.AcquireSnapshot()
		if snap == nil {
			return baseResp, backenddb.ErrClosed
		}
		pack, _, ok := c.openOnlineBaseHNSWSearchPackAtSnapshot(onlineSnap.def, snap)
		_ = snap.Close()
		if ok && pack != nil {
			defer func() { _ = pack.Close() }()
			var scratch columnVectorGraphNativeSearchScratch
			rawBase, searchStats, searchErr := pack.searchCosineWithContext(context.Background(), opts.Query, columnVectorGraphNativeSearchOptions{
				TopK:                      opts.TopK,
				EfSearch:                  efSearch,
				ScoreBatchMode:            opts.scoreBatchMode,
				StatsMode:                 statsMode,
				QueryMode:                 queryMode,
				QuantizedIndexName:        opts.QuantizedIndexName,
				QuantizedRerankCandidates: opts.QuantizedRerankCandidates,
				TombstonedOrdinals:        onlineSnap.TombstoneBitset(),
			}, &scratch)
			baseResp.Stats = vectorIndexSearchStatsFromInternal(searchStats, columnPhysicalRowReaderStats{})
			if searchErr != nil {
				return baseResp, searchErr
			}
			if len(rawBase) > 0 {
				baseResults, err = copyVectorIndexSearchResultsToOwned(rawBase)
				if err != nil {
					return baseResp, err
				}
			}
		}
	}

	deltaResults, err := onlineSnap.ScoreDeltaFiltered(opts.Query, opts.TopK, nil)
	if err != nil {
		return baseResp, err
	}
	merged := mergeOnlineVectorSearchResults(baseResults, deltaResults, opts.TopK)
	if opts.IncludeDocuments && len(merged) > 0 {
		if err := c.populateOnlineVectorResultDocuments(merged); err != nil {
			return baseResp, err
		}
	}
	baseResp.Results = merged
	baseResp.Stats.Candidates += uint64(onlineSnap.DeltaLiveCount())
	return baseResp, nil
}

func copyOnlineVectorResultsToBuffer(results []VectorIndexSearchResult, buffer *VectorIndexSearchBuffer) []VectorIndexSearchResult {
	if buffer == nil {
		return results
	}
	buffer.resetSearch()
	if len(results) == 0 {
		buffer.results = buffer.results[:0]
		return buffer.results
	}
	totalIDBytes := 0
	for _, r := range results {
		totalIDBytes += len(r.ID)
	}
	buffer.results = resizeVectorIndexSearchResultBuffer(buffer.results, len(results))
	buffer.idBytes = resizeVectorIndexSearchByteBuffer(buffer.idBytes, totalIDBytes)
	offset := 0
	for i, r := range results {
		end := offset + len(r.ID)
		copy(buffer.idBytes[offset:end], r.ID)
		buffer.results[i] = VectorIndexSearchResult{
			ID:       buffer.idBytes[offset:end:end],
			Ordinal:  r.Ordinal,
			Score:    r.Score,
			Document: r.Document,
		}
		offset = end
	}
	return buffer.results
}
