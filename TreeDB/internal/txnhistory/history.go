// Package txnhistory owns the engine's bounded mutation FIFO and its derived
// latest-key index. Callers serialize prepare/validation/install with publication.
package txnhistory

import (
	"encoding/binary"
	"errors"
	"github.com/snissn/gomap/TreeDB/batch"
	"hash/maphash"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"
)

var ErrTooOld = errors.New("treedb: transaction conflict history expired")

type Lease interface{ Close() }
type Admit func(uint64, uint64, uint64, uint64, uint64) (Lease, error)
type Range struct{ Start, End []byte }
type barrierReason uint8

const (
	barrierLogicalReplacement barrierReason = iota + 1
	barrierEffectCapacity
	barrierByteCapacity

	bulkPointChunkThreshold       = 64
	bulkIndexSlot           int32 = -2
	bulkExternalSlot        int32 = -3

	latestHomeBits      = 19
	latestHomeMask      = (1 << latestHomeBits) - 1
	latestSlotBits      = 18
	latestSlotMask      = (1 << latestSlotBits) - 1
	latestSlotShift     = 19
	latestTagBits       = 12
	latestTagMask       = (1 << latestTagBits) - 1
	latestTagShift      = 37
	latestNSBits        = 15
	latestNSMask        = (1 << latestNSBits) - 1
	latestNSShift       = 49
	latestTagHomeNSMask = uint64(latestHomeMask) | (uint64(latestTagMask) << latestTagShift) | (uint64(latestNSMask) << latestNSShift)
	maxRingCapacity     = 1 << latestSlotBits // 262144 (4x MaxJournalCapacity)
	batchEvictMinRing   = 256
	batchEvictMax       = 64
	minFreeNSIDs        = 64
)

type bulkPointChunk struct {
	seq         uint64
	startSlot   int32
	pointsCount int32
	nsKindMask  uint8
	singleNS    bool
	ns          Namespace
	external    []effect
	prebuilt    *PrebuiltEffects
}

func bulkChunkCapacity(n int) int {
	if n < bulkPointChunkThreshold {
		return 0
	}
	return n / bulkPointChunkThreshold
}

// BarrierStats distinguishes accepted conservative fallbacks from real point
// overlap. Canceled preparation never advances these publication counters.
type BarrierStats struct {
	LogicalReplacement, EffectCapacity, ByteCapacity, Conflicts uint64
	Active                                                      bool
}
type effect struct {
	namespace                        Namespace
	key, end                         string
	rangeEffect, barrier, endBounded bool
	barrierReason                    barrierReason
}
type mutation struct {
	effect
	seq          uint64
	chunkEnd     int
	releaseBytes uint64
	lease        Lease
	indexSlot    int32 // -1 when not indexed or superseded
	bulkSlot     int32 // valid when indexSlot == bulkExternalSlot
	// Short singleton keys belong to their original FIFO slot. The slot is
	// not reused until its record and any matching latest-index alias retire.
	inlineKey [32]byte
}
type latest struct {
	key  string
	seq  uint64
	meta uint64 // [0..18]: home, [19..36]: recordSlot, [37..48]: hashTag (12 bits), [49..63]: nsID (15 bits)
}

func packLatestTagHomeNS(home uint32, fullHash uint64, nsID uint16) uint64 {
	tag := (fullHash >> 52) & latestTagMask
	return uint64(home&latestHomeMask) | (tag << latestTagShift) | (uint64(nsID&latestNSMask) << latestNSShift)
}

func packLatestMeta(tagHomeNS uint64, recordSlot int32) uint64 {
	return tagHomeNS | (uint64(uint32(recordSlot)&latestSlotMask) << latestSlotShift)
}

func (l latest) home() uint32      { return uint32(l.meta & latestHomeMask) }
func (l latest) recordSlot() int32 { return int32((l.meta >> latestSlotShift) & latestSlotMask) }
func (l latest) nsID() uint16      { return uint16(l.meta >> latestNSShift) }

type nsEntry struct {
	ns   Namespace
	hash uint64
}

// Prepared is a by-value capability for one serialized preaccept reservation.
// Copies become inert after Install/Cancel, including after later preparations.
// Its nonce is ownership identity, never a logical transaction/commit clock.
type Prepared struct {
	history *History
	token   uint64
}

func (p Prepared) Valid() bool {
	return p.history != nil && p.token != 0 && p.history.pending.token == p.token
}
func (p Prepared) Cancel() {
	if p.Valid() {
		p.history.clearPending(true)
	}
}

type preparation struct {
	effects  []effect
	prebuilt *PrebuiltEffects
	bytes    uint64
	lease    Lease
	token    uint64
	inline   bool
	borrowed bool
	// One private singleton staging buffer preserves accepted slot/index bytes
	// until Install. It belongs to the already admitted History allocation.
	inlineKey [32]byte
}

// PrebuiltEffects holds an immutable, sorted, deduplicated native effect set
// whose key arena was allocated and populated off-lock before acquiring writer
// exclusion. It is safe to reuse across conflict retries.
const (
	prebuiltEffectsPoolMinCap = 64
	prebuiltEffectsPoolMaxCap = 65536
	prebuiltEffectsPoolCount  = 11 // 64, 128, 256, ..., 65536
)

var prebuiltEffectsSlicePools [prebuiltEffectsPoolCount]sync.Pool

func prebuiltEffectsPoolBucket(n int) (bucket int, capSize int, ok bool) {
	if n <= 0 || n > prebuiltEffectsPoolMaxCap {
		return -1, n, false
	}
	capSize = prebuiltEffectsPoolMinCap
	for bucket = 0; bucket < prebuiltEffectsPoolCount; bucket++ {
		if n <= capSize {
			return bucket, capSize, true
		}
		capSize <<= 1
	}
	return -1, n, false
}

type PrebuiltEffects struct {
	effects         []effect
	pooled          *[]effect
	poolBucket      int
	namespaces      []Namespace
	rawCount        int
	pointCount      int
	pointNSKindMask uint8
	pointSingleNS   bool
	pointFirstNS    Namespace
	keyBytes        uint64
	effBytes        uint64
	nsBytes         uint64
	wrapBytes       uint64
	hdrBytes        uint64
	charge          uint64
	rawCharge       uint64
	refs            atomic.Int32
	callerReleased  atomic.Bool
}

// Release relinquishes the caller's ownership of the PrebuiltEffects. When no
// History chunk retains a reference, the temporary []effect slice backing is
// returned to its size-classed pool. Key strings copied into History records
// reference the separately allocated immutable arena and remain valid.
func (p *PrebuiltEffects) Release() {
	if p == nil || !p.callerReleased.CompareAndSwap(false, true) {
		return
	}
	p.releaseRef(true)
}

func (p *PrebuiltEffects) retainRef() {
	if p != nil {
		p.refs.Add(1)
	}
}

func (p *PrebuiltEffects) releaseRef(clearOnPool bool) {
	if p == nil || p.refs.Add(-1) != 0 {
		return
	}
	sp := p.pooled
	bucket := p.poolBucket
	p.pooled = nil
	p.effects = nil
	if sp == nil {
		return
	}
	s := *sp
	if bucket >= 0 && bucket < len(prebuiltEffectsSlicePools) && cap(s) == (prebuiltEffectsPoolMinCap<<bucket) {
		if clearOnPool {
			clear(s)
			*sp = s[:0]
		}
		prebuiltEffectsSlicePools[bucket].Put(sp)
	}
}

// PreparationAllocationSizes reports the concrete external backing sizes that
// PreparePrebuiltEffects will admit for a History with the given ring capacity
// and byte limit, in O(1) time without rescanning the source Effect slice.
func (p *PrebuiltEffects) PreparationAllocationSizes(capacity int, maxBytes uint64) [5]uint64 {
	if p == nil || len(p.effects) == 0 {
		return [5]uint64{}
	}
	if p.rawCount > capacity || p.keyBytes > maxBytes/2 || p.rawCharge > maxBytes {
		return [5]uint64{}
	}
	if p.pointCount >= bulkPointChunkThreshold {
		return [5]uint64{p.keyBytes, p.effBytes, p.nsBytes, p.wrapBytes, p.hdrBytes}
	}
	if p.keyBytes == 0 {
		return [5]uint64{}
	}
	return [5]uint64{0, 0, p.keyBytes, 0, 0}
}

// MeasurePrebuiltEffects returns the per-allocation backing sizes required to
// build a PrebuiltEffects for native (key arena, full-capacity effect slice,
// namespace slice, pooled slice wrapper, and PrebuiltEffects header) so callers
// can round and admit each allocation separately.
func MeasurePrebuiltEffects(native []Effect) ([5]uint64, bool) {
	if len(native) == 0 {
		return [5]uint64{}, false
	}
	var keyBytes uint64
	var uniqueNS [8]Namespace
	var lastNS Namespace
	nsCount := 0
	var extraNS []Namespace
	for i := range native {
		e := &native[i]
		kind := e.Kind
		if kind < PointEffect || kind > CapacityBarrierEffect {
			return [5]uint64{}, false
		}
		ns := e.Namespace
		if nsCount == 0 || ns != lastNS {
			lastNS = ns
			seen := false
			for j := 0; j < nsCount && j < len(uniqueNS); j++ {
				if uniqueNS[j] == ns {
					seen = true
					break
				}
			}
			if !seen {
				for _, existing := range extraNS {
					if existing == ns {
						seen = true
						break
					}
				}
			}
			if !seen {
				if nsCount < len(uniqueNS) {
					uniqueNS[nsCount] = ns
				} else {
					extraNS = append(extraNS, ns)
				}
				nsCount++
			}
		}
		if kind == PointEffect {
			kl := uint64(len(e.Key))
			if kl > ^uint64(0)-keyBytes {
				return [5]uint64{}, false
			}
			keyBytes += kl
		} else if kind == RangeEffect {
			kl := uint64(len(e.Key))
			if kl > ^uint64(0)-keyBytes {
				return [5]uint64{}, false
			}
			keyBytes += kl
			el := uint64(len(e.End))
			if el > ^uint64(0)-keyBytes {
				return [5]uint64{}, false
			}
			keyBytes += el
		}
	}
	_, allocCap, usePool := prebuiltEffectsPoolBucket(len(native))
	effSize := uint64(unsafe.Sizeof(effect{}))
	if uint64(allocCap) > ^uint64(0)/effSize {
		return [5]uint64{}, false
	}
	effBytes := uint64(allocCap) * effSize
	nsSize := uint64(unsafe.Sizeof(Namespace{}))
	if uint64(nsCount) > ^uint64(0)/nsSize {
		return [5]uint64{}, false
	}
	nsBytes := uint64(nsCount) * nsSize
	var wrapBytes uint64
	if usePool {
		wrapBytes = uint64(unsafe.Sizeof([]effect{}))
	}
	hdrBytes := uint64(unsafe.Sizeof(PrebuiltEffects{}))
	return [5]uint64{keyBytes, effBytes, nsBytes, wrapBytes, hdrBytes}, true
}

// BuildPrebuiltEffects validates, copies into a single contiguous key arena,
// and canonically orders/deduplicates native effects off-lock.
func BuildPrebuiltEffects(native []Effect) (*PrebuiltEffects, error) {
	if len(native) == 0 {
		return nil, nil
	}
	var keyBytes uint64
	// Collect unique namespaces into a stack scratch first, then copy once to an
	// exact-capacity slice matching MeasurePrebuiltEffects's nsBytes charge.
	var uniqueNS [8]Namespace
	var lastNS Namespace
	nsCount := 0
	var extraNS []Namespace
	allPoints := true
	for i := range native {
		e := &native[i]
		kind := e.Kind
		if kind < PointEffect || kind > CapacityBarrierEffect {
			return nil, ErrInvalidEffect
		}
		ns := e.Namespace
		if nsCount == 0 || ns != lastNS {
			lastNS = ns
			seen := false
			for j := 0; j < nsCount && j < len(uniqueNS); j++ {
				if uniqueNS[j] == ns {
					seen = true
					break
				}
			}
			if !seen {
				for _, existing := range extraNS {
					if existing == ns {
						seen = true
						break
					}
				}
			}
			if !seen {
				if nsCount < len(uniqueNS) {
					uniqueNS[nsCount] = ns
				} else {
					extraNS = append(extraNS, ns)
				}
				nsCount++
			}
		}
		if kind == PointEffect {
			kl := uint64(len(e.Key))
			if kl > ^uint64(0)-keyBytes {
				return nil, ErrEffectCapacity
			}
			keyBytes += kl
		} else {
			allPoints = false
			if kind == RangeEffect {
				kl := uint64(len(e.Key))
				if kl > ^uint64(0)-keyBytes {
					return nil, ErrEffectCapacity
				}
				keyBytes += kl
				el := uint64(len(e.End))
				if el > ^uint64(0)-keyBytes {
					return nil, ErrEffectCapacity
				}
				keyBytes += el
			}
		}
	}
	namespaces := make([]Namespace, 0, nsCount)
	for i := 0; i < nsCount && i < len(uniqueNS); i++ {
		namespaces = append(namespaces, uniqueNS[i])
	}
	namespaces = append(namespaces, extraNS...)
	rawCount := len(native)
	effSize := uint64(unsafe.Sizeof(effect{}))
	if uint64(rawCount) > (^uint64(0)-256)/effSize {
		return nil, ErrEffectCapacity
	}
	rawEffBytes := uint64(rawCount) * effSize
	if keyBytes > ^uint64(0)-rawEffBytes-256 {
		return nil, ErrEffectCapacity
	}
	rawCharge := rawEffBytes + keyBytes + 256

	var arena []byte
	if keyBytes > 0 {
		arena = make([]byte, keyBytes)
	}
	off := 0
	own := func(key []byte) string {
		if len(key) == 0 {
			return ""
		}
		copy(arena[off:], key)
		part := arena[off : off+len(key)]
		off += len(key)
		return unsafe.String(unsafe.SliceData(part), len(part))
	}
	var pooled *[]effect
	var effects []effect
	prevPooledLen := 0
	bucket, capSize, usePool := prebuiltEffectsPoolBucket(rawCount)
	if usePool {
		if v := prebuiltEffectsSlicePools[bucket].Get(); v != nil {
			pooled = v.(*[]effect)
			if cap(*pooled) == capSize {
				prevPooledLen = len(*pooled)
				effects = (*pooled)[:0]
			} else {
				effects = make([]effect, 0, capSize)
				*pooled = effects
			}
		} else {
			effects = make([]effect, 0, capSize)
			pooled = &effects
		}
	} else {
		effects = make([]effect, 0, rawCount)
	}
	strictSortedPoints := allPoints
	if allPoints {
		// Pooled slices returned from under-lock eviction may retain prior
		// entries, so overwrite every field of effects[i] in the fused pass.
		effects = effects[:rawCount]
		var prevNS Namespace
		var prevKey string
		for i := range native {
			e := &native[i]
			ns := e.Namespace
			var kStr string
			if kl := len(e.Key); kl != 0 {
				part := arena[off : off+kl]
				copy(part, e.Key)
				off += kl
				kStr = unsafe.String(unsafe.SliceData(part), kl)
			}
			effects[i] = effect{namespace: ns, key: kStr}
			if strictSortedPoints && i > 0 {
				if prevNS == ns {
					if prevKey >= kStr {
						strictSortedPoints = false
					}
				} else if compareNamespace(prevNS, ns) > 0 {
					strictSortedPoints = false
				}
			}
			prevNS = ns
			prevKey = kStr
		}
	} else {
		for i := range native {
			e := &native[i]
			switch e.Kind {
			case PointEffect:
				effects = append(effects, effect{namespace: e.Namespace, key: own(e.Key)})
			case RangeEffect:
				if !batch.IsDeleteRangeNoop(e.Key, e.End) {
					effects = append(effects, effect{namespace: e.Namespace, key: own(e.Key), end: own(e.End), rangeEffect: true, endBounded: e.End != nil})
				}
			case BarrierEffect:
				effects = append(effects, effect{namespace: e.Namespace, barrier: true, barrierReason: barrierLogicalReplacement})
			case CapacityBarrierEffect:
				effects = append(effects, effect{namespace: e.Namespace, barrier: true, barrierReason: barrierEffectCapacity})
			}
		}
	}
	if !strictSortedPoints {
		slices.SortFunc(effects, func(a, b effect) int {
			ap, bp := !a.rangeEffect && !a.barrier, !b.rangeEffect && !b.barrier
			if ap != bp {
				if ap {
					return -1
				}
				return 1
			}
			if c := compareNamespace(a.namespace, b.namespace); c != 0 {
				return c
			}
			return strings.Compare(a.key, b.key)
		})
		out := effects[:0]
		for _, e := range effects {
			if e.rangeEffect || e.barrier || len(out) == 0 || out[len(out)-1].namespace != e.namespace || out[len(out)-1].key != e.key {
				out = append(out, e)
			}
		}
		clear(effects[len(out):])
		effects = out
	}
	if prevPooledLen > len(effects) {
		clear(effects[len(effects):prevPooledLen])
	}
	if len(effects) == 0 {
		if pooled != nil && usePool {
			*pooled = effects[:0]
			prebuiltEffectsSlicePools[bucket].Put(pooled)
		}
		return nil, nil
	}
	if pooled != nil {
		*pooled = effects
	}
	pointCount := len(effects)
	var pointNSKindMask uint8
	var pointSingleNS bool
	var pointFirstNS Namespace
	if allPoints {
		pointFirstNS = effects[0].namespace
		pointSingleNS = len(namespaces) == 1
		for _, ns := range namespaces {
			pointNSKindMask |= uint8(1) << ns.Kind
		}
	} else {
		for pointCount > 0 && (effects[pointCount-1].rangeEffect || effects[pointCount-1].barrier) {
			pointCount--
		}
		if pointCount > 0 {
			pointFirstNS = effects[0].namespace
			pointSingleNS = true
			for i := 0; i < pointCount; i++ {
				ns := effects[i].namespace
				pointNSKindMask |= uint8(1) << ns.Kind
				if pointSingleNS && ns != pointFirstNS {
					pointSingleNS = false
				}
			}
		}
	}
	effBytes := uint64(cap(effects)) * effSize
	nsBytes := uint64(len(namespaces)) * uint64(unsafe.Sizeof(Namespace{}))
	var wrapBytes uint64
	if usePool {
		wrapBytes = uint64(unsafe.Sizeof([]effect{}))
	}
	hdrBytes := uint64(unsafe.Sizeof(PrebuiltEffects{}))
	pb := &PrebuiltEffects{
		effects:         effects,
		pooled:          pooled,
		poolBucket:      bucket,
		namespaces:      namespaces,
		rawCount:        rawCount,
		pointCount:      pointCount,
		pointNSKindMask: pointNSKindMask,
		pointSingleNS:   pointSingleNS,
		pointFirstNS:    pointFirstNS,
		keyBytes:        keyBytes,
		effBytes:        effBytes,
		nsBytes:         nsBytes,
		wrapBytes:       wrapBytes,
		hdrBytes:        hdrBytes,
		charge:          rawCharge,
		rawCharge:       rawCharge,
	}
	pb.refs.Store(1)
	return pb, nil
}

type History struct {
	records                                      []mutation
	index                                        []latest
	staging                                      []effect
	bulkChunks                                   []bulkPointChunk
	pending                                      preparation
	nextToken                                    uint64
	head, count, logicalCount, points, ranges    int
	bulkHead, bulkCount, bulkPoints              int
	bulkMaxSeq                                   uint64
	floor, barrierSeq, rangeSeq, bytes, maxBytes uint64
	seed                                         maphash.Seed
	lease                                        Lease
	admit                                        Admit
	barriers                                     BarrierStats
	nsInline                                     [16]nsEntry
	nsTable                                      []nsEntry
	nsIndex                                      []uint16
	nsLen                                        int
	nsCompactions                                uint64
}

func nsTableCap(n int) int {
	if n > latestNSMask {
		return latestNSMask
	}
	return n
}

func nsIndexCap(nsCap int) int {
	if nsCap <= len(History{}.nsInline) {
		return 0
	}
	capSize := 1
	for capSize < 2*nsCap {
		capSize <<= 1
	}
	return capSize
}

func nsTableAllocationSizes(n int) (tableBytes, indexBytes uint64) {
	nsCap := nsTableCap(n)
	if nsCap <= len(History{}.nsInline) {
		return 0, 0
	}
	return uint64(nsCap) * uint64(unsafe.Sizeof(nsEntry{})), uint64(nsIndexCap(nsCap)) * uint64(unsafe.Sizeof(uint16(0)))
}

// ControlAllocationSizes reports the same concrete original arrays that New
// admits before allocation. Finite callers use it to select a fitting ring
// after record layouts change; n must satisfy New's ring-size contract.
func ControlAllocationSizes(n int) [5]uint64 {
	bulkBytes := uint64(bulkChunkCapacity(n)) * uint64(unsafe.Sizeof(bulkPointChunk{}))
	nsTableBytes, nsIndexBytes := nsTableAllocationSizes(n)
	return [5]uint64{
		uint64(unsafe.Sizeof(History{})),
		uint64(n) * uint64(unsafe.Sizeof(mutation{})),
		uint64(2*n) * uint64(unsafe.Sizeof(latest{})),
		uint64(n) * uint64(unsafe.Sizeof(effect{})),
		2*uint64(unsafe.Sizeof(uintptr(0))) + bulkBytes + nsTableBytes + nsIndexBytes,
	}
}

func New(n int, maxBytes uint64, admit Admit) (*History, error) {
	if n < 8 || n&(n-1) != 0 || n > maxRingCapacity || maxBytes == 0 {
		panic("invalid finite transaction history limits")
	}
	var lease Lease
	var err error
	if admit != nil {
		s := ControlAllocationSizes(n)
		lease, err = admit(s[0], s[1], s[2], s[3], s[4])
		if err != nil {
			return nil, err
		}
	}
	var bulkChunks []bulkPointChunk
	if bulkCap := bulkChunkCapacity(n); bulkCap > 0 {
		bulkChunks = make([]bulkPointChunk, bulkCap)
	}
	h := &History{
		records:    make([]mutation, n),
		index:      make([]latest, 2*n),
		staging:    make([]effect, n),
		bulkChunks: bulkChunks,
		seed:       maphash.MakeSeed(),
		lease:      lease,
		admit:      admit,
		maxBytes:   maxBytes,
	}
	nsCap := nsTableCap(n)
	if nsCap <= len(h.nsInline) {
		h.nsTable = h.nsInline[:nsCap]
	} else {
		h.nsTable = make([]nsEntry, nsCap)
		h.nsIndex = make([]uint16, nsIndexCap(nsCap))
	}
	return h, nil
}
func (j *History) clearPending(closeLease bool) {
	if !j.pending.borrowed {
		clear(j.pending.effects)
	}
	lease := j.pending.lease
	j.pending = preparation{}
	if closeLease && lease != nil {
		lease.Close()
	}
}
func (j *History) hashNamespace(namespace Namespace) uint64 {
	if namespace == (Namespace{}) {
		return 0
	}
	var identity [25]byte
	identity[0] = byte(namespace.Kind)
	binary.LittleEndian.PutUint64(identity[1:9], namespace.Collection)
	binary.LittleEndian.PutUint64(identity[9:17], namespace.Domain)
	binary.LittleEndian.PutUint64(identity[17:25], namespace.Interpretation)
	return maphash.Bytes(j.seed, identity[:])
}
func (j *History) hashKey(namespace Namespace, key string) uint64 {
	hash := maphash.String(j.seed, key)
	if namespace != (Namespace{}) {
		hash ^= j.hashNamespace(namespace)
	}
	return hash
}
func (j *History) namespaceForID(id uint16) Namespace {
	if id == 0 {
		return Namespace{}
	}
	return j.nsTable[id-1].ns
}

func (j *History) nsEntryForID(id uint16) nsEntry {
	if id == 0 {
		return nsEntry{}
	}
	return j.nsTable[id-1]
}

func (j *History) lookupNamespace(ns Namespace) (uint16, uint64, bool) {
	if ns == (Namespace{}) {
		return 0, 0, true
	}
	if j.nsIndex == nil || j.nsLen <= 8 {
		for i := 0; i < j.nsLen; i++ {
			if j.nsTable[i].ns == ns {
				return uint16(i + 1), j.nsTable[i].hash, true
			}
		}
		return 0, 0, false
	}
	hash := j.hashNamespace(ns)
	nsMask := uint64(len(j.nsIndex) - 1)
	slot := int(hash & nsMask)
	for {
		id := j.nsIndex[slot]
		if id == 0 {
			return 0, 0, false
		}
		ent := j.nsTable[id-1]
		if ent.hash == hash && ent.ns == ns {
			return id, ent.hash, true
		}
		slot = (slot + 1) & int(nsMask)
	}
}

func (j *History) compactNamespaces() {
	j.nsCompactions++
	oldLen := j.nsLen
	if oldLen == 0 {
		return
	}
	if j.nsIndex == nil {
		// Inline mode (n <= len(j.nsInline)): use a stack-allocated remap table
		// and compact j.nsTable (backed by j.nsInline[:n]) in place with zero
		// heap allocations.
		var remap [len(History{}.nsInline) + 1]uint16
		for i := range j.index {
			ent := &j.index[i]
			if ent.seq == 0 {
				continue
			}
			if oldID := ent.nsID(); oldID != 0 {
				remap[oldID] = 1
			}
		}
		newLen := 0
		for oldID := 1; oldID <= oldLen; oldID++ {
			if remap[oldID] != 0 {
				j.nsTable[newLen] = j.nsTable[oldID-1]
				newLen++
				remap[oldID] = uint16(newLen)
			}
		}
		clear(j.nsTable[newLen:oldLen])
		for i := range j.index {
			ent := &j.index[i]
			if ent.seq == 0 {
				continue
			}
			if oldID := ent.nsID(); oldID != 0 {
				newID := remap[oldID]
				ent.meta = (ent.meta &^ (uint64(latestNSMask) << latestNSShift)) | (uint64(newID) << latestNSShift)
			}
		}
		j.nsLen = newLen
		return
	}

	// Preallocated table mode (n > len(j.nsInline)): reuse j.nsIndex as a
	// zero-allocation remap table (len(j.nsIndex) >= 2*len(j.nsTable) > oldLen),
	// compact j.nsTable in place, rewrite j.index nsIDs, and rebuild j.nsIndex.
	clear(j.nsIndex)
	for i := range j.index {
		ent := &j.index[i]
		if ent.seq == 0 {
			continue
		}
		if oldID := ent.nsID(); oldID != 0 {
			j.nsIndex[oldID] = 1
		}
	}
	newLen := 0
	for oldID := 1; oldID <= oldLen; oldID++ {
		if j.nsIndex[oldID] != 0 {
			j.nsTable[newLen] = j.nsTable[oldID-1]
			newLen++
			j.nsIndex[oldID] = uint16(newLen)
		}
	}
	clear(j.nsTable[newLen:oldLen])
	for i := range j.index {
		ent := &j.index[i]
		if ent.seq == 0 {
			continue
		}
		if oldID := ent.nsID(); oldID != 0 {
			newID := j.nsIndex[oldID]
			ent.meta = (ent.meta &^ (uint64(latestNSMask) << latestNSShift)) | (uint64(newID) << latestNSShift)
		}
	}
	clear(j.nsIndex[:oldLen+1])
	j.nsLen = newLen
	nsMask := uint64(len(j.nsIndex) - 1)
	for i := 0; i < newLen; i++ {
		slot := int(j.nsTable[i].hash & nsMask)
		for j.nsIndex[slot] != 0 {
			slot = (slot + 1) & int(nsMask)
		}
		j.nsIndex[slot] = uint16(i + 1)
	}
}

func (j *History) internNamespace(ns Namespace) (uint16, uint64) {
	if ns == (Namespace{}) {
		return 0, 0
	}
	if id, hash, ok := j.lookupNamespace(ns); ok {
		return id, hash
	}
	nsCap := len(j.nsTable)
	if j.nsLen >= nsCap {
		j.compactNamespaces()
		// Keep bounded headroom when distinct live namespaces saturate the
		// 15-bit nsID space (rings with n > latestNSMask): retire oldest
		// history in chunks (advancing floor conservatively) and re-compact
		// so a nonzero namespace is never truncated to ID 0 and subsequent
		// installs do not thrash compaction.
		if nsCap == latestNSMask {
			targetMaxNS := latestNSMask - minFreeNSIDs
			if j.nsLen > targetMaxNS && j.count > 0 {
				evictChunk := len(j.records) / 16
				if evictChunk < minFreeNSIDs {
					evictChunk = minFreeNSIDs
				}
				for j.nsLen > targetMaxNS && j.count > 0 {
					remaining := evictChunk
					if remaining > j.count {
						remaining = j.count
					}
					for remaining > 0 && j.count > 0 {
						before := j.count
						if headSlot := j.records[j.head].indexSlot; headSlot == bulkIndexSlot || headSlot == bulkExternalSlot {
							j.evictBulkPointsHead()
						} else {
							j.evictRegularBatch(remaining)
						}
						remaining -= before - j.count
					}
					j.compactNamespaces()
				}
			}
		}
	}
	hash := j.hashNamespace(ns)
	j.nsTable[j.nsLen] = nsEntry{ns: ns, hash: hash}
	j.nsLen++
	id := uint16(j.nsLen)
	if j.nsIndex != nil {
		nsMask := uint64(len(j.nsIndex) - 1)
		slot := int(hash & nsMask)
		for j.nsIndex[slot] != 0 {
			slot = (slot + 1) & int(nsMask)
		}
		j.nsIndex[slot] = id
	}
	return id, hash
}

func (j *History) slot(key string) int { return j.slotIn(Namespace{}, key) }
func (j *History) slotIn(namespace Namespace, key string) int {
	mask := uint32(len(j.index) - 1)
	nsID, nsHash, ok := j.lookupNamespace(namespace)
	if !ok {
		i := int(uint32(j.hashKey(namespace, key)) & mask)
		for j.index[i].seq != 0 {
			i = (i + 1) & int(mask)
		}
		return i
	}
	fullHash := maphash.String(j.seed, key) ^ nsHash
	home := uint32(fullHash) & mask
	wantTagHomeNS := packLatestTagHomeNS(home, fullHash, nsID)
	i := int(home)
	for {
		ent := &j.index[i]
		if ent.seq == 0 {
			return i
		}
		if ent.meta&latestTagHomeNSMask == wantTagHomeNS && ent.key == key {
			return i
		}
		i = (i + 1) & int(mask)
	}
}
func (j *History) lookupLatestSeq(namespace Namespace, key string) uint64 {
	nsID, nsHash, ok := j.lookupNamespace(namespace)
	if !ok {
		return 0
	}
	mask := uint32(len(j.index) - 1)
	fullHash := maphash.String(j.seed, key) ^ nsHash
	home := uint32(fullHash) & mask
	wantTagHomeNS := packLatestTagHomeNS(home, fullHash, nsID)
	i := int(home)
	for {
		ent := &j.index[i]
		if ent.seq == 0 {
			return 0
		}
		if ent.meta&latestTagHomeNSMask == wantTagHomeNS && ent.key == key {
			return ent.seq
		}
		i = (i + 1) & int(mask)
	}
}
func (j *History) removeSlot(slot int) {
	mask := uint32(len(j.index) - 1)
	hole := slot
	j.points--
	for k := (hole + 1) & int(mask); j.index[k].seq != 0; k = (k + 1) & int(mask) {
		h := j.index[k].home()
		if (uint32(hole)-h)&mask < (uint32(k)-h)&mask {
			j.index[hole] = j.index[k]
			j.records[j.index[hole].recordSlot()].indexSlot = int32(hole)
			hole = k
		}
	}
	j.index[hole] = latest{}
}

func (j *History) evictRegularBatch(target int) {
	recordLen := len(j.records)
	recordMask := recordLen - 1
	head := j.head
	if target > j.count {
		target = j.count
	}
	if target > batchEvictMax {
		target = batchEvictMax
	}
	if target <= 0 {
		return
	}
	var maxSeq uint64
	var totalReleaseBytes uint64
	var leases [batchEvictMax]Lease
	leaseCount := 0
	rangeCount := 0
	n := 0
	for n < target {
		rec := &j.records[(head+n)&recordMask]
		slot := rec.indexSlot
		if slot == bulkIndexSlot || slot == bulkExternalSlot {
			break
		}
		if rec.seq > maxSeq {
			maxSeq = rec.seq
		}
		if !rec.rangeEffect && !rec.barrier {
			if slot >= 0 {
				j.removeSlot(int(slot))
			}
		} else if rec.rangeEffect {
			rangeCount++
		}
		totalReleaseBytes += rec.releaseBytes
		if rec.lease != nil {
			leases[leaseCount] = rec.lease
			leaseCount++
		}
		n++
	}
	if n == 0 {
		return
	}
	if head+n <= recordLen {
		clear(j.records[head : head+n])
	} else {
		clear(j.records[head:])
		clear(j.records[:(head+n)&recordMask])
	}
	j.head = (head + n) & recordMask
	j.count -= n
	j.logicalCount -= n
	j.ranges -= rangeCount
	if maxSeq > j.floor {
		j.floor = maxSeq
	}
	if totalReleaseBytes != 0 {
		j.bytes -= totalReleaseBytes
	}
	// Release charged leases only after index entries, FIFO record aliases,
	// and accounting counters have been cleared (matching Evict's contract).
	for k := 0; k < leaseCount; k++ {
		leases[k].Close()
	}
}

func (j *History) evictForInstall(logicalNeeded, physicalNeeded int, bytesNeeded uint64, needBulkSlot bool) {
	if len(j.records) < batchEvictMinRing {
		for j.count > 0 && (j.logicalCount+logicalNeeded > len(j.records) || j.count+physicalNeeded > len(j.records) || j.bytes > j.maxBytes-bytesNeeded || (needBulkSlot && j.bulkCount >= len(j.bulkChunks))) {
			if headSlot := j.records[j.head].indexSlot; headSlot == bulkIndexSlot || headSlot == bulkExternalSlot {
				j.evictBulkPointsHead()
			} else {
				j.Evict()
			}
		}
		return
	}
	batchTarget := len(j.records) / 16
	if batchTarget > batchEvictMax {
		batchTarget = batchEvictMax
	}
	for j.count > 0 && (j.logicalCount+logicalNeeded > len(j.records) || j.count+physicalNeeded > len(j.records) || j.bytes > j.maxBytes-bytesNeeded || (needBulkSlot && j.bulkCount >= len(j.bulkChunks))) {
		if headSlot := j.records[j.head].indexSlot; headSlot == bulkIndexSlot || headSlot == bulkExternalSlot {
			j.evictBulkPointsHead()
		} else {
			j.evictRegularBatch(batchTarget)
		}
	}
}
func (j *History) Evict() {
	if j.records[j.head].indexSlot == bulkExternalSlot {
		j.evictBulkPointsHead()
		return
	}
	e := j.records[j.head]
	if e.seq > j.floor {
		j.floor = e.seq
	}
	if !e.rangeEffect && !e.barrier {
		if e.indexSlot >= 0 {
			j.removeSlot(int(e.indexSlot))
		} else if e.indexSlot == bulkIndexSlot {
			j.bulkPoints--
			if j.bulkCount > 0 {
				ch := &j.bulkChunks[j.bulkHead]
				ch.pointsCount--
				ch.startSlot = int32((int(ch.startSlot) + 1) & (len(j.records) - 1))
				if ch.pointsCount == 0 {
					*ch = bulkPointChunk{}
					j.bulkHead = (j.bulkHead + 1) & (len(j.bulkChunks) - 1)
					j.bulkCount--
					if j.bulkCount == 0 {
						j.bulkMaxSeq = 0
					}
				}
			}
		}
	}
	if e.rangeEffect {
		j.ranges--
	}
	j.records[j.head] = mutation{}
	j.head = (j.head + 1) & (len(j.records) - 1)
	j.count--
	j.logicalCount--
	// The final slot survives every earlier fragment of this command. Its
	// original key arena/lease is released only after index and ring aliases clear.
	if e.releaseBytes != 0 {
		j.bytes -= e.releaseBytes
	}
	if e.lease != nil {
		e.lease.Close()
	}
}

func (j *History) evictBulkPointsHead() {
	ch := j.bulkChunks[j.bulkHead]
	n := int(ch.pointsCount)
	if n <= 0 {
		j.Evict()
		return
	}
	if ch.seq > j.floor {
		j.floor = ch.seq
	}
	recordLen := len(j.records)
	recordMask := recordLen - 1
	start := j.head
	var releaseBytes uint64
	var lease Lease
	if ch.external != nil {
		releaseBytes = j.records[start].releaseBytes
		lease = j.records[start].lease
		j.records[start] = mutation{}
		j.head = (start + 1) & recordMask
		j.count--
		j.logicalCount -= n
		j.bulkPoints -= n
		ch.prebuilt.releaseRef(false)
	} else {
		lastSlot := (start + n - 1) & recordMask
		releaseBytes = j.records[lastSlot].releaseBytes
		lease = j.records[lastSlot].lease
		if start+n <= recordLen {
			clear(j.records[start : start+n])
		} else {
			clear(j.records[start:])
			clear(j.records[:(start+n)&recordMask])
		}
		j.head = (start + n) & recordMask
		j.count -= n
		j.logicalCount -= n
		j.bulkPoints -= n
	}
	j.bulkChunks[j.bulkHead] = bulkPointChunk{}
	j.bulkHead = (j.bulkHead + 1) & (len(j.bulkChunks) - 1)
	j.bulkCount--
	if j.bulkCount == 0 {
		j.bulkMaxSeq = 0
	}
	if releaseBytes != 0 {
		j.bytes -= releaseBytes
	}
	if lease != nil {
		lease.Close()
	}
}

func preparationShape(capacity int, maxBytes uint64, entries []batch.Entry, ranges []batch.DeleteRange, barrier bool, native []Effect) (int, bool, barrierReason, uint64) {
	reason := barrierLogicalReplacement
	collapse := false
	// Arithmetic is checked against finite ring capacity before addition.
	n := len(entries)
	if len(ranges) > capacity || n > capacity-len(ranges) {
		collapse = true
	} else {
		n += len(ranges)
		if len(native) > capacity-n {
			collapse = true
		} else {
			n += len(native)
		}
	}
	if barrier {
		if n >= capacity {
			collapse = true
		} else {
			n++
		}
	}
	if collapse {
		reason = barrierEffectCapacity
	}
	keyBytes := uint64(0)
	addKey := func(key []byte) {
		if collapse {
			return
		}
		if uint64(len(key)) > maxBytes/2-keyBytes {
			collapse = true
			reason = barrierByteCapacity
			return
		}
		keyBytes += uint64(len(key))
	}
	for _, e := range entries {
		addKey(e.Key)
		if e.Type == batch.OpDeleteRange {
			addKey(e.Value)
		}
	}
	for _, r := range ranges {
		addKey(r.Start)
		addKey(r.End)
	}
	for _, e := range native {
		if e.Kind != BarrierEffect && e.Kind != CapacityBarrierEffect {
			addKey(e.Key)
			if e.Kind == RangeEffect {
				addKey(e.End)
			}
		}
	}
	if !collapse && uint64(n)*uint64(unsafe.Sizeof(effect{}))+keyBytes+256 > maxBytes {
		collapse = true
		reason = barrierByteCapacity
	}
	return n, collapse, reason, keyBytes
}
func preparationInline(collapse, barrier bool, entries []batch.Entry, ranges []batch.DeleteRange, native []Effect, keyBytes uint64) bool {
	return !collapse && !barrier && len(native) == 0 && len(entries) == 1 && len(ranges) == 0 && entries[0].Type != batch.OpDeleteRange && keyBytes <= uint64(len(mutation{}.inlineKey))
}

// PreparationAllocationSizes reports only not-yet-owned key arena backing.
// Collapsed barriers and inline singletons use the original admitted ring.
func PreparationAllocationSizes(capacity int, maxBytes uint64, entries []batch.Entry, ranges []batch.DeleteRange, barrier bool, native []Effect) [5]uint64 {
	_, collapse, _, keyBytes := preparationShape(capacity, maxBytes, entries, ranges, barrier, native)
	if collapse || keyBytes == 0 || preparationInline(collapse, barrier, entries, ranges, native, keyBytes) {
		return [5]uint64{}
	}
	return [5]uint64{0, 0, keyBytes, 0, 0}
}

// PreparePrebuiltEffects reserves a pre-sorted, pre-copied native effect set
// built off-lock via BuildPrebuiltEffects without allocating arenas, copying
// keys, or sorting under writer exclusion. Overflow collapses to identical
// per-namespace barriers as PrepareEffects.
func (j *History) PreparePrebuiltEffects(prebuilt *PrebuiltEffects) (Prepared, error) {
	if j == nil || len(j.records) == 0 {
		return Prepared{}, errors.New("treedb: transaction history closed")
	}
	if j.pending.token != 0 {
		return Prepared{}, errors.New("treedb: transaction history preparation already pending")
	}
	if j.nextToken == ^uint64(0) {
		return Prepared{}, errors.New("treedb: transaction history preparation identity exhausted")
	}
	if prebuilt == nil || len(prebuilt.effects) == 0 {
		return Prepared{}, nil
	}
	collapse := false
	var reason barrierReason
	if prebuilt.rawCount > len(j.records) {
		collapse = true
		reason = barrierEffectCapacity
	} else if prebuilt.keyBytes > j.maxBytes/2 || prebuilt.rawCharge > j.maxBytes {
		collapse = true
		reason = barrierByteCapacity
	}
	if collapse {
		if len(prebuilt.namespaces) > len(j.records) {
			return Prepared{}, ErrEffectCapacity
		}
		effects := j.staging[:0]
		for _, ns := range prebuilt.namespaces {
			effects = append(effects, effect{namespace: ns, barrier: true, barrierReason: reason})
		}
		charge := uint64(len(effects))*uint64(unsafe.Sizeof(effect{})) + 256
		if charge > j.maxBytes {
			clear(effects)
			return Prepared{}, ErrEffectCapacity
		}
		slices.SortFunc(effects, func(a, b effect) int {
			return compareNamespace(a.namespace, b.namespace)
		})
		j.pending = preparation{effects: effects, bytes: charge}
		j.nextToken++
		j.pending.token = j.nextToken
		return Prepared{history: j, token: j.nextToken}, nil
	}
	sizes := prebuilt.PreparationAllocationSizes(len(j.records), j.maxBytes)
	var lease Lease
	var err error
	if j.admit != nil && sizes != ([5]uint64{}) {
		lease, err = j.admit(sizes[0], sizes[1], sizes[2], sizes[3], sizes[4])
		if err != nil {
			return Prepared{}, err
		}
	}
	j.pending = preparation{
		effects:  prebuilt.effects,
		prebuilt: prebuilt,
		bytes:    prebuilt.charge,
		lease:    lease,
		borrowed: true,
	}
	j.nextToken++
	j.pending.token = j.nextToken
	return Prepared{history: j, token: j.nextToken}, nil
}

// Prepare preserves the raw-key API. Semantic participants use PrepareEffects
// so raw byte keys never carry catalog or collection identities.
func (j *History) Prepare(entries []batch.Entry, ranges []batch.DeleteRange, barrier bool) (Prepared, error) {
	return j.PrepareEffects(entries, ranges, barrier, nil)
}

// PrepareEffects reserves one command in the SAME FIFO and latest-key index.
// All backing is owned before Install. Overflow collapses only the affected
// namespaces to conservative barriers; it never turns semantic keys into raw
// entries or changes the history floor for an unaccepted command.
func (j *History) PrepareEffects(entries []batch.Entry, ranges []batch.DeleteRange, barrier bool, native []Effect) (Prepared, error) {
	if j == nil || len(j.records) == 0 {
		return Prepared{}, errors.New("treedb: transaction history closed")
	}
	if j.pending.token != 0 {
		return Prepared{}, errors.New("treedb: transaction history preparation already pending")
	}
	if j.nextToken == ^uint64(0) {
		return Prepared{}, errors.New("treedb: transaction history preparation identity exhausted")
	}
	if len(entries) == 1 && len(ranges) == 0 && !barrier && len(native) == 0 && entries[0].Type != batch.OpDeleteRange {
		key := entries[0].Key
		keyBytes := uint64(len(key))
		if keyBytes <= uint64(len(mutation{}.inlineKey)) && keyBytes <= j.maxBytes/2 {
			if charge := uint64(unsafe.Sizeof(effect{})) + keyBytes + 256; charge <= j.maxBytes {
				j.pending = preparation{effects: j.staging[:1], bytes: charge, inline: true}
				copy(j.pending.inlineKey[:], key)
				var owned string
				if len(key) != 0 {
					owned = unsafe.String(&j.pending.inlineKey[0], len(key))
				}
				j.staging[0] = effect{key: owned}
				j.nextToken++
				j.pending.token = j.nextToken
				return Prepared{history: j, token: j.nextToken}, nil
			}
		}
	}
	for _, e := range native {
		if e.Kind < PointEffect || e.Kind > CapacityBarrierEffect {
			return Prepared{}, ErrInvalidEffect
		}
	}
	n, collapse, reason, keyBytes := preparationShape(len(j.records), j.maxBytes, entries, ranges, barrier, native)
	effects := j.staging[:0]
	if collapse {
		addNamespace := func(ns Namespace) bool {
			for _, e := range effects {
				if e.namespace == ns {
					return true
				}
			}
			if len(effects) == len(j.records) {
				return false
			}
			effects = append(effects, effect{namespace: ns, barrier: true, barrierReason: reason})
			return true
		}
		if len(entries) != 0 || len(ranges) != 0 || barrier {
			addNamespace(Namespace{})
		}
		for _, e := range native {
			if !addNamespace(e.Namespace) {
				clear(effects)
				return Prepared{}, ErrEffectCapacity
			}
		}
		n = len(effects)
		keyBytes = 0
	}
	if n == 0 {
		return Prepared{}, nil
	}
	charge := uint64(n)*uint64(unsafe.Sizeof(effect{})) + keyBytes + 256
	if charge > j.maxBytes {
		clear(effects)
		return Prepared{}, ErrEffectCapacity
	}
	var lease Lease
	var err error
	inline := preparationInline(collapse, barrier, entries, ranges, native, keyBytes)
	if j.admit != nil && keyBytes != 0 && !inline {
		lease, err = j.admit(0, 0, keyBytes, 0, 0)
		if err != nil {
			clear(effects)
			return Prepared{}, err
		}
	}
	j.pending = preparation{effects: effects, bytes: charge, lease: lease, inline: inline}
	if !collapse {
		var arena []byte
		if inline {
			arena = j.pending.inlineKey[:keyBytes]
		} else {
			arena = make([]byte, keyBytes)
		}
		off := 0
		own := func(key []byte) string {
			copy(arena[off:], key)
			part := arena[off : off+len(key)]
			off += len(key)
			if len(part) == 0 {
				return ""
			}
			return unsafe.String(unsafe.SliceData(part), len(part))
		}
		if barrier {
			j.pending.effects = append(j.pending.effects, effect{barrier: true, barrierReason: barrierLogicalReplacement})
		}
		for _, e := range entries {
			if e.Type == batch.OpDeleteRange {
				if !batch.IsDeleteRangeNoop(e.Key, e.Value) {
					j.pending.effects = append(j.pending.effects, effect{key: own(e.Key), end: own(e.Value), rangeEffect: true, endBounded: e.Value != nil})
				}
			} else {
				j.pending.effects = append(j.pending.effects, effect{key: own(e.Key)})
			}
		}
		for _, r := range ranges {
			if !batch.IsDeleteRangeNoop(r.Start, r.End) {
				j.pending.effects = append(j.pending.effects, effect{key: own(r.Start), end: own(r.End), rangeEffect: true, endBounded: r.End != nil})
			}
		}
		for _, e := range native {
			switch e.Kind {
			case PointEffect:
				j.pending.effects = append(j.pending.effects, effect{namespace: e.Namespace, key: own(e.Key)})
			case RangeEffect:
				if !batch.IsDeleteRangeNoop(e.Key, e.End) {
					j.pending.effects = append(j.pending.effects, effect{namespace: e.Namespace, key: own(e.Key), end: own(e.End), rangeEffect: true, endBounded: e.End != nil})
				}
			case BarrierEffect:
				j.pending.effects = append(j.pending.effects, effect{namespace: e.Namespace, barrier: true, barrierReason: barrierLogicalReplacement})
			case CapacityBarrierEffect:
				j.pending.effects = append(j.pending.effects, effect{namespace: e.Namespace, barrier: true, barrierReason: barrierEffectCapacity})
			}
		}
	}
	// Points precede ranges/barriers for the existing chunk binary search. Within
	// points use the explicit namespace tuple and then canonical byte ordering.
	// Bulk native inserts already emit strictly sorted point effects; skip the
	// O(N log N) sort and deduplication pass when that holds.
	strictSortedPoints := true
	for i, e := range j.pending.effects {
		if e.rangeEffect || e.barrier {
			strictSortedPoints = false
			break
		}
		if i > 0 {
			prev := j.pending.effects[i-1]
			c := compareNamespace(prev.namespace, e.namespace)
			if c > 0 || (c == 0 && prev.key >= e.key) {
				strictSortedPoints = false
				break
			}
		}
	}
	if !strictSortedPoints {
		slices.SortFunc(j.pending.effects, func(a, b effect) int {
			ap, bp := !a.rangeEffect && !a.barrier, !b.rangeEffect && !b.barrier
			if ap != bp {
				if ap {
					return -1
				}
				return 1
			}
			if c := compareNamespace(a.namespace, b.namespace); c != 0 {
				return c
			}
			return strings.Compare(a.key, b.key)
		})
		out := j.pending.effects[:0]
		for _, e := range j.pending.effects {
			if e.rangeEffect || e.barrier || len(out) == 0 || out[len(out)-1].namespace != e.namespace || out[len(out)-1].key != e.key {
				out = append(out, e)
			}
		}
		clear(j.pending.effects[len(out):])
		j.pending.effects = out
	}
	if len(j.pending.effects) == 0 {
		j.clearPending(true)
		return Prepared{}, nil
	}
	j.nextToken++
	j.pending.token = j.nextToken
	return Prepared{history: j, token: j.nextToken}, nil
}

// Install consumes the capability once. A stale copied capability cannot
// publish or cancel a later reservation. Actual accepted callers retain their
// serialized live capability through this nonallocating installation.
func (j *History) Install(p Prepared, seq uint64) bool {
	if p.history != j || !p.Valid() {
		return false
	}
	if j.pending.inline {
		bytes := j.pending.bytes
		if j.count > 0 && (j.logicalCount+1 > len(j.records) || j.count+1 > len(j.records) || j.bytes > j.maxBytes-bytes) {
			j.evictForInstall(1, 1, bytes, false)
		}
		recordMask := len(j.records) - 1
		slot := (j.head + j.count) & recordMask
		record := &j.records[slot]
		keyLen := len(j.staging[0].key)
		*record = mutation{
			seq:          seq,
			chunkEnd:     slot,
			releaseBytes: bytes,
			indexSlot:    -1,
		}
		var key string
		if keyLen != 0 {
			copy(record.inlineKey[:keyLen], j.pending.inlineKey[:keyLen])
			key = unsafe.String(&record.inlineKey[0], keyLen)
			record.key = key
		}
		j.count++
		j.logicalCount++
		j.bytes += bytes
		indexMask := uint32(len(j.index) - 1)
		fullHash := maphash.String(j.seed, key)
		home := uint32(fullHash) & indexMask
		wantTagHomeNS := packLatestTagHomeNS(home, fullHash, 0)
		i := int(home)
		for {
			ent := &j.index[i]
			if ent.seq == 0 {
				j.points++
				break
			}
			if ent.meta&latestTagHomeNSMask == wantTagHomeNS && ent.key == key {
				j.records[ent.recordSlot()].indexSlot = -1
				break
			}
			i = (i + 1) & int(indexMask)
		}
		j.index[i] = latest{
			key:  key,
			seq:  seq,
			meta: packLatestMeta(wantTagHomeNS, int32(slot)),
		}
		record.indexSlot = int32(i)
		j.staging[0] = effect{}
		j.pending = preparation{}
		return true
	}
	// Preparation owns all new backing before final validation, but cannot
	// expire another transaction or discard accepted evidence. Only an accepted
	// installation retires old records. Callers keep writer exclusion here and
	// invoke Install outside the view-install latch; lease release may lock.
	var pointCount int
	if j.pending.prebuilt != nil {
		pointCount = j.pending.prebuilt.pointCount
	} else {
		pointCount = len(j.pending.effects)
		for pointCount > 0 && (j.pending.effects[pointCount-1].rangeEffect || j.pending.effects[pointCount-1].barrier) {
			pointCount--
		}
	}
	externalBulk := j.pending.prebuilt != nil && pointCount >= bulkPointChunkThreshold && len(j.bulkChunks) > 0
	physicalNeeded := len(j.pending.effects)
	if externalBulk {
		physicalNeeded = 1 + (len(j.pending.effects) - pointCount)
	}
	if j.count > 0 && (j.logicalCount+len(j.pending.effects) > len(j.records) || j.count+physicalNeeded > len(j.records) || j.bytes > j.maxBytes-j.pending.bytes || (externalBulk && j.bulkCount >= len(j.bulkChunks))) {
		j.evictForInstall(len(j.pending.effects), physicalNeeded, j.pending.bytes, externalBulk)
	}
	recordMask := len(j.records) - 1
	indexMask := uint32(len(j.index) - 1)
	end := (j.head + j.count + physicalNeeded - 1) & recordMask
	j.bytes += j.pending.bytes
	if externalBulk {
		// PrebuiltEffects already holds a sorted, immutable []effect slice and
		// precomputed namespace metadata from off-lock construction. Retaining a
		// reference in one ring slot + one bulkPointChunk installs and evicts
		// large native batches in O(1) time under writer exclusion.
		pb := j.pending.prebuilt
		pb.retainRef()
		slot := (j.head + j.count) & recordMask
		bulkSlot := (j.bulkHead + j.bulkCount) & (len(j.bulkChunks) - 1)
		j.records[slot] = mutation{seq: seq, chunkEnd: end, indexSlot: bulkExternalSlot, bulkSlot: int32(bulkSlot)}
		j.count++
		j.logicalCount += pointCount
		j.bulkChunks[bulkSlot] = bulkPointChunk{
			seq:         seq,
			startSlot:   int32(slot),
			pointsCount: int32(pointCount),
			nsKindMask:  pb.pointNSKindMask,
			singleNS:    pb.pointSingleNS,
			ns:          pb.pointFirstNS,
			external:    pb.effects[:pointCount],
			prebuilt:    pb,
		}
		j.bulkCount++
		j.bulkPoints += pointCount
		j.bulkMaxSeq = seq
		for _, e := range j.pending.effects[pointCount:] {
			slot := (j.head + j.count) & recordMask
			j.records[slot] = mutation{effect: e, seq: seq, chunkEnd: end, indexSlot: -1}
			j.count++
			j.logicalCount++
			if e.barrier {
				if e.namespace == (Namespace{}) {
					j.barrierSeq = seq
				}
				j.rangeSeq = seq
				switch e.barrierReason {
				case barrierEffectCapacity:
					j.barriers.EffectCapacity++
				case barrierByteCapacity:
					j.barriers.ByteCapacity++
				case barrierLogicalReplacement:
					j.barriers.LogicalReplacement++
				}
			} else if e.rangeEffect {
				j.ranges++
				j.rangeSeq = seq
			}
		}
	} else if pointCount >= bulkPointChunkThreshold && len(j.bulkChunks) > 0 && j.bulkCount < len(j.bulkChunks) {
		// PrepareEffects strictly sorts all point effects by (namespace, key)
		// before any ranges/barriers. Recording one sorted bulk chunk avoids
		// O(N) hash-table inserts on install and O(N) backward-shift deletes on
		// eviction while preserving exact point/range conflict detection via
		// O(log N) binary search over active chunks.
		chunkStart := (j.head + j.count) & recordMask
		firstNS := j.pending.effects[0].namespace
		singleNS := true
		nsKindMask := uint8(0)
		for i := 0; i < pointCount; i++ {
			e := j.pending.effects[i]
			slot := (j.head + j.count) & recordMask
			j.records[slot] = mutation{effect: e, seq: seq, chunkEnd: end, indexSlot: bulkIndexSlot}
			j.count++
			j.logicalCount++
			nsKindMask |= uint8(1) << e.namespace.Kind
			if singleNS && e.namespace != firstNS {
				singleNS = false
			}
		}
		bulkSlot := (j.bulkHead + j.bulkCount) & (len(j.bulkChunks) - 1)
		j.bulkChunks[bulkSlot] = bulkPointChunk{
			seq:         seq,
			startSlot:   int32(chunkStart),
			pointsCount: int32(pointCount),
			nsKindMask:  nsKindMask,
			singleNS:    singleNS,
			ns:          firstNS,
		}
		j.bulkCount++
		j.bulkPoints += pointCount
		j.bulkMaxSeq = seq
		for _, e := range j.pending.effects[pointCount:] {
			slot := (j.head + j.count) & recordMask
			j.records[slot] = mutation{effect: e, seq: seq, chunkEnd: end, indexSlot: -1}
			j.count++
			j.logicalCount++
			if e.barrier {
				if e.namespace == (Namespace{}) {
					j.barrierSeq = seq
				}
				j.rangeSeq = seq
				switch e.barrierReason {
				case barrierEffectCapacity:
					j.barriers.EffectCapacity++
				case barrierByteCapacity:
					j.barriers.ByteCapacity++
				case barrierLogicalReplacement:
					j.barriers.LogicalReplacement++
				}
			} else if e.rangeEffect {
				j.ranges++
				j.rangeSeq = seq
			}
		}
	} else {
		var cachedNS Namespace
		var cachedNSID uint16
		var cachedNSHash uint64
		hasCachedNS := false
		for _, e := range j.pending.effects {
			var nsID uint16
			var nsHash uint64
			if !e.barrier && !e.rangeEffect {
				if !hasCachedNS || e.namespace != cachedNS {
					cachedNS = e.namespace
					cachedNSID, cachedNSHash = j.internNamespace(e.namespace)
					hasCachedNS = true
				}
				nsID, nsHash = cachedNSID, cachedNSHash
			}
			slot := (j.head + j.count) & recordMask
			record := &j.records[slot]
			*record = mutation{effect: e, seq: seq, chunkEnd: end, indexSlot: -1}
			j.count++
			j.logicalCount++
			if e.barrier {
				if e.namespace == (Namespace{}) {
					j.barrierSeq = seq
				}
				j.rangeSeq = seq
				switch e.barrierReason {
				case barrierEffectCapacity:
					j.barriers.EffectCapacity++
				case barrierByteCapacity:
					j.barriers.ByteCapacity++
				case barrierLogicalReplacement:
					j.barriers.LogicalReplacement++
				}
			} else if e.rangeEffect {
				j.ranges++
				j.rangeSeq = seq
			} else {
				fullHash := maphash.String(j.seed, e.key) ^ nsHash
				home := uint32(fullHash) & indexMask
				wantTagHomeNS := packLatestTagHomeNS(home, fullHash, nsID)
				i := int(home)
				for {
					ent := &j.index[i]
					if ent.seq == 0 {
						j.points++
						break
					}
					if ent.meta&latestTagHomeNSMask == wantTagHomeNS && ent.key == e.key {
						j.records[ent.recordSlot()].indexSlot = -1
						break
					}
					i = (i + 1) & int(indexMask)
				}
				j.index[i] = latest{
					key:  e.key,
					seq:  seq,
					meta: packLatestMeta(wantTagHomeNS, int32(slot)),
				}
				record.indexSlot = int32(i)
			}
		}
	}
	j.records[end].releaseBytes = j.pending.bytes
	j.records[end].lease = j.pending.lease
	j.clearPending(false)
	return true
}
func (j *History) Check(start uint64) error {
	if j != nil && start < j.floor {
		return ErrTooOld
	}
	return nil
}

// BarrierConflict is called once per validation after Check has distinguished
// history expiry. Callers serialize it with accepted publication.
func (j *History) BarrierConflict(start uint64) bool {
	if j != nil && start >= j.floor && j.barrierSeq > start {
		j.barriers.Conflicts++
		return true
	}
	return false
}
func (j *History) BarrierStats() BarrierStats {
	if j == nil {
		return BarrierStats{}
	}
	s := j.barriers
	s.Active = j.barrierSeq > j.floor
	return s
}

// firstNewer searches logical FIFO order even when physical storage wraps.
// Old retained effects are irrelevant to validation of a newer opening view.
func (j *History) firstNewer(start uint64) int {
	mask := len(j.records) - 1
	lo, hi := 0, j.count
	for lo < hi {
		mid := lo + (hi-lo)/2
		if j.records[(j.head+mid)&mask].seq <= start {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// A command occupies one contiguous logical ring span. Its physical final slot
// is unique among retained commands: reusing it first evicts the old command.
// Prepare places sorted points before native ranges, so both boundaries can be
// found without inspecting a large unrelated point chunk entry by entry.
func (j *History) chunkBounds(begin int) (pointsEnd, end int) {
	mask := len(j.records) - 1
	endSlot := j.records[(j.head+begin)&mask].chunkEnd
	lo, hi := begin+1, j.count
	for lo < hi {
		mid := lo + (hi-lo)/2
		if j.records[(j.head+mid)&mask].chunkEnd == endSlot {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	end = lo
	lo, hi = begin, end
	for lo < hi {
		mid := lo + (hi-lo)/2
		e := &j.records[(j.head+mid)&mask]
		if !e.rangeEffect && !e.barrier {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, end
}
func (j *History) pointWrittenAfter(start uint64, namespace Namespace, key string) bool {
	if j.lookupLatestSeq(namespace, key) > start {
		return true
	}
	if j.bulkCount == 0 || j.bulkMaxSeq <= start {
		return false
	}
	nsBit := uint8(1) << namespace.Kind
	recordMask := len(j.records) - 1
	bulkMask := len(j.bulkChunks) - 1
	for idx := j.bulkCount - 1; idx >= 0; idx-- {
		ch := &j.bulkChunks[(j.bulkHead+idx)&bulkMask]
		if ch.seq <= start {
			break
		}
		if ch.nsKindMask&nsBit == 0 {
			continue
		}
		if ch.singleNS && ch.ns != namespace {
			continue
		}
		if ch.external != nil {
			effs := ch.external[:ch.pointsCount]
			lo, hi := 0, len(effs)
			for lo < hi {
				mid := lo + (hi-lo)/2
				e := &effs[mid]
				c := compareNamespace(e.namespace, namespace)
				if c < 0 || (c == 0 && e.key < key) {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			if lo < len(effs) {
				e := &effs[lo]
				if e.namespace == namespace && e.key == key {
					return true
				}
			}
			continue
		}
		lo, hi := 0, int(ch.pointsCount)
		base := int(ch.startSlot)
		for lo < hi {
			mid := lo + (hi-lo)/2
			rec := &j.records[(base+mid)&recordMask]
			c := compareNamespace(rec.namespace, namespace)
			if c < 0 || (c == 0 && rec.key < key) {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo < int(ch.pointsCount) {
			rec := &j.records[(base+lo)&recordMask]
			if rec.namespace == namespace && rec.key == key {
				return true
			}
		}
	}
	return false
}

func (j *History) PointChanged(start uint64, key []byte) bool {
	return j.PointChangedIn(start, Namespace{}, key)
}
func (j *History) PointChangedIn(start uint64, namespace Namespace, key []byte) bool {
	if j == nil {
		return false
	}
	if start < j.floor || (namespace == (Namespace{}) && j.barrierSeq > start) {
		return true
	}
	if j.pointWrittenAfter(start, namespace, string(key)) {
		return true
	}
	return j.pointCoveredByRange(start, namespace, key)
}

func (j *History) pointCoveredByRange(start uint64, namespace Namespace, key []byte) bool {
	if j.rangeSeq <= start {
		return false
	}
	mask := len(j.records) - 1
	for k := j.firstNewer(start); k < j.count; {
		pointsEnd, end := j.chunkBounds(k)
		for r := pointsEnd; r < end; r++ {
			e := &j.records[(j.head+r)&mask]
			if e.namespace == namespace && (e.barrier || e.rangeEffect && string(key) >= e.key && (!e.endBounded || string(key) < e.end)) {
				return true
			}
		}
		k = end
	}
	return false
}
func (j *History) RangeChanged(start uint64, lo, hi []byte) bool {
	return j.RangeChangedIn(start, Namespace{}, lo, hi)
}
func (j *History) RangeChangedIn(start uint64, namespace Namespace, lo, hi []byte) bool {
	if j == nil {
		return false
	}
	if start < j.floor || (namespace == (Namespace{}) && j.barrierSeq > start) {
		return true
	}
	if batch.IsDeleteRangeNoop(lo, hi) {
		return false
	}
	mask := len(j.records) - 1
	for k := j.firstNewer(start); k < j.count; {
		pointsEnd, end := j.chunkBounds(k)
		if k < pointsEnd && j.records[(j.head+k)&mask].indexSlot == bulkExternalSlot {
			ch := &j.bulkChunks[j.records[(j.head+k)&mask].bulkSlot]
			if ch.nsKindMask&(uint8(1)<<namespace.Kind) != 0 && (!ch.singleNS || ch.ns == namespace) {
				effs := ch.external[:ch.pointsCount]
				lower, upper := 0, len(effs)
				for lower < upper {
					mid := lower + (upper-lower)/2
					e := &effs[mid]
					c := compareNamespace(e.namespace, namespace)
					if c < 0 || c == 0 && e.key < string(lo) {
						lower = mid + 1
					} else {
						upper = mid
					}
				}
				if lower < len(effs) {
					e := &effs[lower]
					if e.namespace == namespace && (hi == nil || e.key < string(hi)) {
						return true
					}
				}
			}
		} else {
			lower, upper := k, pointsEnd
			for lower < upper {
				mid := lower + (upper-lower)/2
				e := &j.records[(j.head+mid)&mask]
				c := compareNamespace(e.namespace, namespace)
				if c < 0 || c == 0 && e.key < string(lo) {
					lower = mid + 1
				} else {
					upper = mid
				}
			}
			if lower < pointsEnd {
				e := &j.records[(j.head+lower)&mask]
				if e.namespace == namespace && (hi == nil || e.key < string(hi)) {
					return true
				}
			}
		}
		for r := pointsEnd; r < end; r++ {
			e := &j.records[(j.head+r)&mask]
			if e.namespace == namespace && (e.barrier || e.rangeEffect && (hi == nil || e.key < string(hi)) && (!e.endBounded || string(lo) < e.end)) {
				return true
			}
		}
		k = end
	}
	return false
}
func (j *History) Counts() (points, ranges int, barrier bool) {
	if j == nil {
		return
	}
	return j.points + j.bulkPoints, j.ranges, j.barrierSeq > j.floor
}
func (j *History) State() (count int, bytes, floor uint64) {
	if j == nil {
		return
	}
	return j.logicalCount, j.bytes, j.floor
}
func (j *History) Close() {
	if j == nil {
		return
	}
	if len(j.records) > 0 {
		recordMask := len(j.records) - 1
		for k := 0; k < j.count; k++ {
			rec := &j.records[(j.head+k)&recordMask]
			if rec.seq > j.floor {
				j.floor = rec.seq
			}
			lease := rec.lease
			*rec = mutation{}
			if lease != nil {
				lease.Close()
			}
		}
	}
	if len(j.bulkChunks) > 0 {
		bulkMask := len(j.bulkChunks) - 1
		for k := 0; k < j.bulkCount; k++ {
			ch := &j.bulkChunks[(j.bulkHead+k)&bulkMask]
			if ch.seq > j.floor {
				j.floor = ch.seq
			}
			ch.prebuilt.releaseRef(false)
		}
	}
	j.head = 0
	j.count = 0
	j.logicalCount = 0
	j.points = 0
	j.ranges = 0
	j.bytes = 0
	if j.pending.token != 0 {
		j.clearPending(true)
	}
	j.records = nil
	j.index = nil
	j.staging = nil
	j.bulkChunks = nil
	j.bulkHead = 0
	j.bulkCount = 0
	j.bulkPoints = 0
	j.bulkMaxSeq = 0
	j.nsLen = 0
	j.nsInline = [16]nsEntry{}
	j.nsTable = nil
	j.nsIndex = nil
	j.admit = nil
	if j.lease != nil {
		j.lease.Close()
		j.lease = nil
	}
}
