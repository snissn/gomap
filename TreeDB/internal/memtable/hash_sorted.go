package memtable

import (
	"bytes"
	"math/bits"
	"slices"
	"sort"
	"sync"

	"github.com/cespare/xxhash/v2"
	batchpkg "github.com/snissn/gomap/TreeDB/batch"
	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
)

const (
	// Heuristic for initial hash table sizing from configured memtable capacity.
	// Hash-sorted entries carry table overhead beyond key/value payload,
	// so use a conservative bytes-per-entry estimate to avoid over-allocation.
	hashSortedEstimatedBytesPerEntry  = 64
	hashSortedMinInitialEntries       = 128
	hashSortedMaxInitialEntries       = 1 << 20
	hashSortedLazyInitialEntries      = 1024 // cap eager entry preallocation on NewHashSortedWithCapacityAndIndexer
	hashArenaMinChunkCap              = 64 * 1024
	hashArenaMaxChunkCap              = 4 << 20 // 4 MiB cap per chunk
	hashArenaMaxRetainedFirstChunkCap = 256 * 1024

	// Power-of-two pool size classes for hashArena chunks: 64 KiB .. 4 MiB.
	hashArenaPoolMinShift   = 16 // 64 KiB
	hashArenaPoolMaxShift   = 22 // 4 MiB
	hashArenaPoolClassCount = hashArenaPoolMaxShift - hashArenaPoolMinShift + 1

	// Power-of-two pool size classes for []hashSortedEntry: 128 .. 65536 entries.
	hashSortedEntryPoolMinShift   = 7  // 128
	hashSortedEntryPoolMaxShift   = 16 // 65536 (~3 MiB)
	hashSortedEntryPoolClassCount = hashSortedEntryPoolMaxShift - hashSortedEntryPoolMinShift + 1

	// Power-of-two pool size classes for []hashSortedHashSlot: 128 .. 262144 slots.
	hashSortedSlotPoolMinShift   = 7  // 128 (2 KiB)
	hashSortedSlotPoolMaxShift   = 18 // 262144 (4 MiB)
	hashSortedSlotPoolClassCount = hashSortedSlotPoolMaxShift - hashSortedSlotPoolMinShift + 1

	hashSortedHashMinCap    = 128
	hashSortedHashInitSlots = 1024
	// Keep max load factor at 70% (7/10) so linear probing stays short and at
	// least 30% of slots remain empty (guaranteeing termination).
	hashSortedHashLoadNum = 7
	hashSortedHashLoadDen = 10

	// keyLoc bit layout (uint32):
	//   bit 31:     1 = external slice in HashSorted.extKeys, 0 = HashSorted.arena.chunks
	//   bits 0..30: chunk or external slice index
	hashSortedKeyLocExtBit  = uint32(1 << 31)
	hashSortedKeyLocIdxMask = hashSortedKeyLocExtBit - 1

	// valLoc bit layout (uint32):
	//   bits 24..31: entry flags byte (node.FlagInline / FlagTombstone / FlagPointer)
	//   bit 23:      1 = external slice in HashSorted.extVals, 0 = HashSorted.arena.chunks
	//   bits 0..22:  chunk or external slice index (up to 8,388,607)
	hashSortedValLocFlagsShift = 24
	hashSortedValLocExtBit     = uint32(1 << 23)
	hashSortedValLocIdxMask    = hashSortedValLocExtBit - 1
)

var hashSortedEmptyKey = []byte{}

// hashSortedEntry is a compact (48 B), 100% pointer-free (noscan) record so
// Go's GC completely skips scanning HashSorted.entries regardless of table size.
type hashSortedEntry struct {
	ptr      page.ValuePtr
	revision page.EntryRevision
	keyLoc   uint32
	keyOff   uint32
	keyLen   uint32
	valLoc   uint32
	valOff   uint32
	valLen   uint32
}

func (e *hashSortedEntry) flags() byte {
	return byte(e.valLoc >> hashSortedValLocFlagsShift)
}

func hashSortedEntryValueSize(flags byte, valLen int) int {
	if flags&node.FlagPointer != 0 {
		return page.ValuePtrSize + valLen
	}
	if flags&node.FlagTombstone != 0 {
		return 0
	}
	return valLen
}

// --- Bounded power-of-two sync.Pools for arena chunks, entries, and hash slots ---

var hashArenaPools [hashArenaPoolClassCount]sync.Pool

func hashArenaPoolClass(capacity int) (int, bool) {
	if capacity < (1<<hashArenaPoolMinShift) || capacity > (1<<hashArenaPoolMaxShift) {
		return 0, false
	}
	if capacity&(capacity-1) != 0 {
		return 0, false
	}
	return bits.TrailingZeros(uint(capacity)) - hashArenaPoolMinShift, true
}

func getHashArenaChunk(capacity int) []byte {
	if capacity <= (1 << hashArenaPoolMaxShift) {
		pow2 := capacity
		if pow2 < (1 << hashArenaPoolMinShift) {
			pow2 = 1 << hashArenaPoolMinShift
		} else if pow2&(pow2-1) != 0 {
			pow2 = 1 << bits.Len(uint(pow2-1))
		}
		if idx, ok := hashArenaPoolClass(pow2); ok {
			if v := hashArenaPools[idx].Get(); v != nil {
				if bp, ok := v.(*[]byte); ok && bp != nil && cap(*bp) >= pow2 {
					b := *bp
					return b[:cap(b)]
				}
			}
			return make([]byte, pow2)
		}
	}
	return make([]byte, capacity)
}

func putHashArenaChunk(chunk []byte) {
	if chunk == nil {
		return
	}
	if idx, ok := hashArenaPoolClass(cap(chunk)); ok {
		b := chunk[:0]
		hashArenaPools[idx].Put(&b)
	}
}

var hashSortedEntryPools [hashSortedEntryPoolClassCount]sync.Pool

func hashSortedEntryPoolClass(capacity int) (int, bool) {
	if capacity < (1<<hashSortedEntryPoolMinShift) || capacity > (1<<hashSortedEntryPoolMaxShift) {
		return 0, false
	}
	if capacity&(capacity-1) != 0 {
		return 0, false
	}
	return bits.TrailingZeros(uint(capacity)) - hashSortedEntryPoolMinShift, true
}

func getHashSortedEntries(capacity int) []hashSortedEntry {
	if capacity <= 0 {
		return nil
	}
	pow2 := capacity
	if pow2 < (1 << hashSortedEntryPoolMinShift) {
		pow2 = 1 << hashSortedEntryPoolMinShift
	} else if pow2&(pow2-1) != 0 {
		pow2 = 1 << bits.Len(uint(pow2-1))
	}
	if idx, ok := hashSortedEntryPoolClass(pow2); ok {
		if v := hashSortedEntryPools[idx].Get(); v != nil {
			if sp, ok := v.(*[]hashSortedEntry); ok && sp != nil && cap(*sp) >= pow2 {
				return (*sp)[:0]
			}
		}
		return make([]hashSortedEntry, 0, pow2)
	}
	return make([]hashSortedEntry, 0, capacity)
}

func putHashSortedEntries(entries []hashSortedEntry) {
	if cap(entries) == 0 {
		return
	}
	if idx, ok := hashSortedEntryPoolClass(cap(entries)); ok {
		s := entries[:0]
		hashSortedEntryPools[idx].Put(&s)
	}
}

var hashSortedSlotPools [hashSortedSlotPoolClassCount]sync.Pool

func hashSortedSlotPoolClass(capacity int) (int, bool) {
	if capacity < (1<<hashSortedSlotPoolMinShift) || capacity > (1<<hashSortedSlotPoolMaxShift) {
		return 0, false
	}
	if capacity&(capacity-1) != 0 {
		return 0, false
	}
	return bits.TrailingZeros(uint(capacity)) - hashSortedSlotPoolMinShift, true
}

func getHashSortedSlots(capacity int) []hashSortedHashSlot {
	if idx, ok := hashSortedSlotPoolClass(capacity); ok {
		if v := hashSortedSlotPools[idx].Get(); v != nil {
			if sp, ok := v.(*[]hashSortedHashSlot); ok && sp != nil && len(*sp) == capacity {
				slots := *sp
				clear(slots)
				return slots
			}
		}
	}
	return make([]hashSortedHashSlot, capacity)
}

func putHashSortedSlots(slots []hashSortedHashSlot) {
	if len(slots) == 0 {
		return
	}
	if idx, ok := hashSortedSlotPoolClass(len(slots)); ok {
		s := slots
		hashSortedSlotPools[idx].Put(&s)
	}
}

// --- Pointer-free open-addressed hash table ---

// hashSortedHashSlot is a 100% pointer-free hash table slot (16 bytes, 4 slots
// per 64-byte cache line) so Go's GC completely skips scanning the slot array.
type hashSortedHashSlot struct {
	hash       uint64
	entryPlus1 uint32
	_          uint32
}

type hashSortedHashIndex struct {
	slots []hashSortedHashSlot
	count int
}

func hashSortedHashMaxLoad(capacity int) int {
	return (capacity * hashSortedHashLoadNum) / hashSortedHashLoadDen
}

func hashSortedHashCapForEntries(n int) int {
	if n <= 0 {
		return hashSortedHashMinCap
	}
	maxInt := int(^uint(0) >> 1)
	var minSlots int
	if n > (maxInt-6)/hashSortedHashLoadDen {
		minSlots = maxInt
	} else {
		minSlots = (n*hashSortedHashLoadDen + hashSortedHashLoadNum - 1) / hashSortedHashLoadNum
	}
	if minSlots <= hashSortedHashMinCap {
		return hashSortedHashMinCap
	}
	shift := bits.Len(uint(minSlots - 1))
	if shift >= bits.UintSize-1 {
		return 1 << (bits.UintSize - 2)
	}
	return 1 << shift
}

func (t *hashSortedHashIndex) len() int {
	return t.count
}

func (t *hashSortedHashIndex) cap() int {
	return len(t.slots)
}

func (t *hashSortedHashIndex) clear() {
	if len(t.slots) > 0 {
		clear(t.slots)
	}
	t.count = 0
}

func (t *hashSortedHashIndex) drop(poolSlots bool) {
	if poolSlots && len(t.slots) > 0 {
		putHashSortedSlots(t.slots)
	}
	t.slots = nil
	t.count = 0
}

func (t *hashSortedHashIndex) grow(newCap int) {
	if newCap < hashSortedHashMinCap {
		newCap = hashSortedHashMinCap
	}
	oldSlots := t.slots
	newSlots := getHashSortedSlots(newCap)
	mask := uint64(newCap - 1)
	for _, slot := range oldSlots {
		if slot.entryPlus1 == 0 {
			continue
		}
		pos := int(slot.hash & mask)
		for newSlots[pos].entryPlus1 != 0 {
			pos = int(uint64(pos+1) & mask)
		}
		newSlots[pos] = slot
	}
	t.slots = newSlots
	if len(oldSlots) > 0 {
		putHashSortedSlots(oldSlots)
	}
}

func (t *hashSortedHashIndex) getWithHash(entries []hashSortedEntry, chunks, extKeys [][]byte, key []byte, h uint64) (idx uint32, pos int, stale bool, found bool) {
	slots := t.slots
	n := len(slots)
	if t.count == 0 || n == 0 {
		return 0, -1, false, false
	}
	mask := uint64(n - 1)
	pos = int(h & mask)
	for {
		slot := slots[pos]
		if slot.entryPlus1 == 0 {
			return 0, -1, false, false
		}
		if slot.hash == h {
			idx = slot.entryPlus1 - 1
			if int(idx) >= len(entries) {
				return idx, pos, true, false
			}
			ent := &entries[idx]
			if int(ent.keyLen) == len(key) && bytes.Equal(hashSortedEntryKeyView(ent, chunks, extKeys), key) {
				return idx, pos, false, true
			}
		}
		pos = int(uint64(pos+1) & mask)
	}
}

// deleteAt removes the slot at pos using backward-shift deletion so open-addressed
// linear-probing chains remain intact without tombstones. Only used on corrupted
// stale-index recovery.
func (t *hashSortedHashIndex) deleteAt(pos int) {
	slots := t.slots
	n := len(slots)
	if n == 0 || pos < 0 || pos >= n || slots[pos].entryPlus1 == 0 {
		return
	}
	mask := uint64(n - 1)
	cur := pos
	for {
		next := int(uint64(cur+1) & mask)
		slot := slots[next]
		if slot.entryPlus1 == 0 {
			slots[cur] = hashSortedHashSlot{}
			if t.count > 0 {
				t.count--
			}
			return
		}
		natural := int(slot.hash & mask)
		// Move slot back to cur if cur lies cyclically in [natural, next).
		distNext := int(uint64(next-natural) & mask)
		distCur := int(uint64(cur-natural) & mask)
		if distCur < distNext {
			slots[cur] = slot
			cur = next
		} else {
			// Advance probe to check whether later slots in the cluster need shifting.
			// Keep cur fixed as the hole and advance scan pointer.
			scan := int(uint64(next+1) & mask)
			moved := false
			for {
				s := slots[scan]
				if s.entryPlus1 == 0 {
					break
				}
				nat := int(s.hash & mask)
				dScan := int(uint64(scan-nat) & mask)
				dCur := int(uint64(cur-nat) & mask)
				if dCur < dScan {
					slots[cur] = s
					cur = scan
					moved = true
					break
				}
				scan = int(uint64(scan+1) & mask)
			}
			if !moved {
				slots[cur] = hashSortedHashSlot{}
				if t.count > 0 {
					t.count--
				}
				return
			}
		}
	}
}

func (t *hashSortedHashIndex) insertNewWithHash(h uint64, idx uint32) {
	if len(t.slots) == 0 {
		t.slots = getHashSortedSlots(hashSortedHashInitSlots)
	}
	if t.count+1 > hashSortedHashMaxLoad(len(t.slots)) {
		t.grow(len(t.slots) * 2)
	}
	slots := t.slots
	mask := uint64(len(slots) - 1)
	pos := int(h & mask)
	for slots[pos].entryPlus1 != 0 {
		pos = int(uint64(pos+1) & mask)
	}
	slots[pos] = hashSortedHashSlot{
		hash:       h,
		entryPlus1: idx + 1,
	}
	t.count++
}

func (t *hashSortedHashIndex) forEach(fn func(idx uint32)) {
	if t.count == 0 {
		return
	}
	for _, slot := range t.slots {
		if slot.entryPlus1 != 0 {
			fn(slot.entryPlus1 - 1)
		}
	}
}

// --- Entry key/value view helpers ---

func hashSortedEntryKeyView(ent *hashSortedEntry, chunks, extKeys [][]byte) []byte {
	n := ent.keyLen
	if n == 0 {
		return hashSortedEmptyKey
	}
	loc := ent.keyLoc
	if loc&hashSortedKeyLocExtBit != 0 {
		return extKeys[loc&hashSortedKeyLocIdxMask]
	}
	off := ent.keyOff
	return chunks[loc][off : off+n]
}

func hashSortedEntryKeyFrom(ent *hashSortedEntry, chunks, extKeys [][]byte) []byte {
	n := ent.keyLen
	if n == 0 {
		return hashSortedEmptyKey
	}
	loc := ent.keyLoc
	if loc&hashSortedKeyLocExtBit != 0 {
		return extKeys[loc&hashSortedKeyLocIdxMask]
	}
	off := ent.keyOff
	return chunks[loc][off : off+n : off+n]
}

func hashSortedEntryValueFrom(ent *hashSortedEntry, chunks, extVals [][]byte) []byte {
	n := ent.valLen
	if n == 0 {
		return nil
	}
	loc := ent.valLoc
	idx := loc & hashSortedValLocIdxMask
	if loc&hashSortedValLocExtBit != 0 {
		return extVals[idx]
	}
	off := ent.valOff
	return chunks[idx][off : off+n : off+n]
}

// --- Pooled byte arena ---

type hashArena struct {
	chunks  [][]byte
	curIdx  int
	cur     []byte
	off     int
	nextCap int
}

func (a *hashArena) activeChunks() [][]byte {
	if a.cur == nil || len(a.chunks) == 0 {
		return nil
	}
	return a.chunks[:a.curIdx+1]
}

func (a *hashArena) allocWithLoc(n int) (chunkIdx uint32, off uint32, dst []byte) {
	if n <= 0 {
		return 0, 0, nil
	}
	if a.cur == nil || cap(a.cur)-a.off < n {
		reused := false
		for a.curIdx+1 < len(a.chunks) {
			a.curIdx++
			c := a.chunks[a.curIdx]
			c = c[:cap(c)]
			a.chunks[a.curIdx] = c
			if cap(c) >= n {
				a.cur = c
				a.off = 0
				reused = true
				break
			}
		}
		if !reused {
			c := a.nextCap
			if c < hashArenaMinChunkCap {
				c = hashArenaMinChunkCap
			}
			if c > hashArenaMaxChunkCap {
				c = hashArenaMaxChunkCap
			}
			if c < n {
				c = n
			}
			a.cur = getHashArenaChunk(c)
			a.chunks = append(a.chunks, a.cur)
			a.curIdx = len(a.chunks) - 1
			a.off = 0
			next := cap(a.cur) * 2
			if next > hashArenaMaxChunkCap {
				next = hashArenaMaxChunkCap
			}
			a.nextCap = next
		}
	}
	start := a.off
	b := a.cur[start : start+n]
	a.off = start + n
	return uint32(a.curIdx), uint32(start), b
}

func (a *hashArena) alloc(n int) []byte {
	_, _, b := a.allocWithLoc(n)
	return b
}

func (a *hashArena) copyBytesWithLoc(src []byte) (chunkIdx uint32, off uint32, dst []byte) {
	if len(src) == 0 {
		return 0, 0, nil
	}
	chunkIdx, off, dst = a.allocWithLoc(len(src))
	copy(dst, src)
	return chunkIdx, off, dst
}

func (a *hashArena) releaseAll(poolChunks bool) {
	if poolChunks {
		for _, c := range a.chunks {
			putHashArenaChunk(c)
		}
	}
	clear(a.chunks)
	a.chunks = nil
	a.curIdx = 0
	a.cur = nil
	a.off = 0
	a.nextCap = 0
}

func (a *hashArena) resetWithLimit(maxBytes int) {
	if maxBytes <= 0 || len(a.chunks) == 0 {
		a.releaseAll(true)
		return
	}
	keep := 0
	total := 0
	for i, c := range a.chunks {
		cc := cap(c)
		if cc <= 0 {
			continue
		}
		if total+cc > maxBytes {
			for j := i; j < len(a.chunks); j++ {
				putHashArenaChunk(a.chunks[j])
			}
			break
		}
		c = c[:cc]
		a.chunks[keep] = c
		keep++
		total += cc
	}
	if keep == 0 {
		a.releaseAll(false)
		return
	}
	clear(a.chunks[keep:])
	a.chunks = a.chunks[:keep]
	a.curIdx = 0
	a.cur = a.chunks[0]
	a.off = 0
	next := cap(a.chunks[keep-1]) * 2
	if next > hashArenaMaxChunkCap {
		next = hashArenaMaxChunkCap
	}
	a.nextCap = next
}

func (a *hashArena) retainedBytes() int64 {
	var total int64
	for _, c := range a.chunks {
		total += int64(cap(c))
	}
	return total
}

func (a *hashArena) resetKeepFirstChunk() {
	if len(a.chunks) == 0 {
		a.releaseAll(false)
		return
	}
	first := a.chunks[0]
	if cap(first) > hashArenaMaxRetainedFirstChunkCap {
		a.releaseAll(true)
		return
	}
	for _, c := range a.chunks[1:] {
		putHashArenaChunk(c)
	}
	first = first[:cap(first)]
	clear(a.chunks[1:])
	a.chunks = a.chunks[:1]
	a.chunks[0] = first
	a.curIdx = 0
	a.cur = first
	a.off = 0
	next := cap(first) * 2
	if next > hashArenaMaxChunkCap {
		next = hashArenaMaxChunkCap
	}
	a.nextCap = next
}

// --- HashSorted memtable ---

type HashSorted struct {
	mu            sync.RWMutex
	indexTable    hashSortedHashIndex
	entries       []hashSortedEntry
	extKeys       [][]byte
	extVals       [][]byte
	extValFree    []uint32
	sizeBytes     int64
	maxKeyIdx     uint32
	hasMaxKey     bool
	sortedEntries []uint32
	sortedValid   bool
	frozen        bool
	hasDeletes    bool
	arena         hashArena

	// Incremental ordering:
	// We record first-seen entry indices into pendingEntries and seal them into
	// chunk slices. A global background worker sorts those chunks and stores
	// them as sorted runs of uint32 entry indices.
	pendingEntries []uint32
	pendingBytes   int
	pendingSorted  bool
	nextSeq        uint64
	index          hashSortedIndex
	indexer        *HashSortedIndexer

	finalizeOnce sync.Once
	finalizeDone chan struct{}
}

func (*HashSorted) StableUnsafeIteratorSlices() bool { return true }

type hashSortedIndex struct {
	mu      sync.Mutex
	cond    *sync.Cond
	waiters int
	done    map[uint64]struct{}
	doneTo  uint64

	// runs stores sorted entry-index chunks indexed by sequence number (seq-1).
	// When doneTo >= N, runs[0:N] are populated.
	runs [][]uint32
}

func NewHashSorted() *HashSorted {
	return NewHashSortedWithCapacityAndIndexer(0, nil)
}

func NewHashSortedWithIndexer(indexer *HashSortedIndexer) *HashSorted {
	return NewHashSortedWithCapacityAndIndexer(0, indexer)
}

func NewHashSortedWithCapacityAndIndexer(capacity int, indexer *HashSortedIndexer) *HashSorted {
	if indexer == nil {
		indexer = sharedHashSortedIndexer()
	}
	initialEntries := hashSortedInitialEntries(capacity)
	if initialEntries > hashSortedLazyInitialEntries {
		initialEntries = hashSortedLazyInitialEntries
	}
	var entries []hashSortedEntry
	if initialEntries > 0 {
		entries = getHashSortedEntries(initialEntries)
	}
	m := &HashSorted{
		entries:     entries,
		sortedValid: true,
		indexer:     indexer,
	}
	m.index.cond = sync.NewCond(&m.index.mu)
	return m
}

func hashSortedInitialEntries(capacity int) int {
	if capacity <= 0 {
		return 0
	}
	entries := capacity / hashSortedEstimatedBytesPerEntry
	if entries < hashSortedMinInitialEntries {
		entries = hashSortedMinInitialEntries
	}
	if entries > hashSortedMaxInitialEntries {
		entries = hashSortedMaxInitialEntries
	}
	return entries
}

func (m *HashSorted) entryKeyViewLocked(idx uint32) []byte {
	return hashSortedEntryKeyView(&m.entries[idx], m.arena.chunks, m.extKeys)
}

func (m *HashSorted) entryKeyLocked(idx uint32) []byte {
	return hashSortedEntryKeyFrom(&m.entries[idx], m.arena.chunks, m.extKeys)
}

func (m *HashSorted) entryValueLocked(ent *hashSortedEntry) []byte {
	return hashSortedEntryValueFrom(ent, m.arena.chunks, m.extVals)
}

func (m *HashSorted) keySnapshotLocked() hashSortedKeySnapshot {
	return hashSortedKeySnapshot{
		entries: m.entries,
		chunks:  m.arena.activeChunks(),
		extKeys: m.extKeys,
	}
}

func (m *HashSorted) waitIndexerAndFinalize() {
	m.mu.RLock()
	finalizeDone := m.finalizeDone
	target := m.nextSeq
	m.mu.RUnlock()
	if finalizeDone != nil {
		<-finalizeDone
		m.mu.RLock()
		target = m.nextSeq
		m.mu.RUnlock()
	}
	m.index.wait(target)
}

// Reset clears all entries while retaining internal allocations.
func (m *HashSorted) Reset() {
	// Reset can be used to reuse the same memtable instance for full clears.
	// Because incremental indexing is asynchronous, wait for in-flight chunks to
	// finish before reusing the arena memory.
	m.waitIndexerAndFinalize()

	m.mu.Lock()
	m.indexTable.clear()
	m.entries = m.entries[:0]
	clear(m.extKeys)
	m.extKeys = m.extKeys[:0]
	clear(m.extVals)
	m.extVals = m.extVals[:0]
	m.extValFree = m.extValFree[:0]
	m.sizeBytes = 0
	m.sortedEntries = m.sortedEntries[:0]
	m.sortedValid = true
	m.frozen = false
	m.hasDeletes = false
	m.maxKeyIdx = 0
	m.hasMaxKey = false
	m.pendingEntries = nil
	m.pendingBytes = 0
	m.pendingSorted = false
	m.nextSeq = 0
	m.index.reset()
	m.finalizeOnce = sync.Once{}
	m.finalizeDone = nil
	m.arena.resetKeepFirstChunk()
	m.mu.Unlock()
}

// ResetWithCapacityLimit clears all entries after waiting for any pending
// asynchronous indexer/finalizer work and bounds retained hash table, slice, and
// arena capacity to the target byte budget. When capacity <= 0, all backing
// storage is released (and eligible buffers are returned to bounded pools).
func (m *HashSorted) ResetWithCapacityLimit(capacity int) {
	m.waitIndexerAndFinalize()

	m.mu.Lock()
	defer m.mu.Unlock()

	clear(m.extKeys)
	clear(m.extVals)

	if capacity <= 0 {
		m.indexTable.drop(true)
		putHashSortedEntries(m.entries)
		m.entries = nil
		m.extKeys = nil
		m.extVals = nil
		m.extValFree = nil
		m.sortedEntries = nil
		m.arena.releaseAll(true)
	} else {
		targetEntries := hashSortedInitialEntries(capacity)
		maxRetainEntries := targetEntries * 2
		if maxRetainEntries < hashSortedMinInitialEntries*2 {
			maxRetainEntries = hashSortedMinInitialEntries * 2
		}
		maxRetainSlots := hashSortedHashCapForEntries(maxRetainEntries)
		if m.indexTable.cap() > maxRetainSlots {
			m.indexTable.drop(true)
		} else {
			m.indexTable.clear()
		}

		if cap(m.entries) > maxRetainEntries {
			putHashSortedEntries(m.entries)
			retainEntries := targetEntries
			if retainEntries > hashSortedLazyInitialEntries {
				retainEntries = hashSortedLazyInitialEntries
			}
			m.entries = getHashSortedEntries(retainEntries)
		} else {
			m.entries = m.entries[:0]
		}

		if cap(m.extKeys) > maxRetainEntries {
			m.extKeys = nil
		} else {
			m.extKeys = m.extKeys[:0]
		}
		if cap(m.extVals) > maxRetainEntries {
			m.extVals = nil
		} else {
			m.extVals = m.extVals[:0]
		}
		if cap(m.extValFree) > maxRetainEntries {
			m.extValFree = nil
		} else {
			m.extValFree = m.extValFree[:0]
		}

		if cap(m.sortedEntries) > maxRetainEntries {
			m.sortedEntries = nil
		} else {
			m.sortedEntries = m.sortedEntries[:0]
		}

		m.arena.resetWithLimit(capacity)
	}

	m.sizeBytes = 0
	m.sortedValid = true
	m.frozen = false
	m.hasDeletes = false
	m.maxKeyIdx = 0
	m.hasMaxKey = false
	m.pendingEntries = nil
	m.pendingBytes = 0
	m.pendingSorted = false
	m.nextSeq = 0
	if capacity <= 0 {
		m.index.resetDropDone()
	} else {
		m.index.reset()
	}
	m.finalizeOnce = sync.Once{}
	m.finalizeDone = nil
}

// TrimQuiescent releases arena chunks and replaces oversized table/slice
// backings directly to GC when the table is empty and not frozen so idle RSS
// returns to baseline.
func (m *HashSorted) TrimQuiescent() bool {
	if m == nil {
		return false
	}
	m.waitIndexerAndFinalize()

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.indexTable.len() != 0 || m.frozen {
		return false
	}
	m.indexTable.drop(false)
	m.entries = nil
	clear(m.extKeys)
	m.extKeys = nil
	clear(m.extVals)
	m.extVals = nil
	m.extValFree = nil
	m.sortedEntries = nil
	m.pendingEntries = nil
	m.pendingBytes = 0
	m.pendingSorted = false
	m.sizeBytes = 0
	m.sortedValid = true
	m.hasDeletes = false
	m.maxKeyIdx = 0
	m.hasMaxKey = false
	m.nextSeq = 0
	m.index.resetDropDone()
	m.finalizeOnce = sync.Once{}
	m.finalizeDone = nil
	m.arena.releaseAll(false)
	return true
}

// ArenaRetainedBytes returns the total byte capacity of arena chunks retained
// by this HashSorted table.
func (m *HashSorted) ArenaRetainedBytes() int64 {
	if m == nil {
		return 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.arena.retainedBytes()
}

// EntryCapacity returns the capacity of the internal entries slice.
func (m *HashSorted) EntryCapacity() int {
	if m == nil {
		return 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return cap(m.entries)
}

func (m *HashSorted) ApplyStealSortedBatch(entries []batchpkg.Entry, onKey func(key []byte)) {
	m.applyStealSortedBatch(entries, onKey, false)
}

func (m *HashSorted) ApplyStealSortedBatchTrusted(entries []batchpkg.Entry, onKey func(key []byte)) {
	m.applyStealSortedBatch(entries, onKey, true)
}

func (m *HashSorted) ApplyCopySortedBatchTrusted(entries []batchpkg.Entry, borrowValues bool, storeInlinePtrValues bool, onKey func(key []byte)) bool {
	borrowedValues := false
	var chunks []hashSortedIndexWork

	m.mu.Lock()
	if m.canAppendAfterMaxLocked(entries) {
		m.preparePendingAppendLocked(len(entries), entries[0].Key, true)
		addedBytes := 0
		for _, op := range entries {
			if idx, n, borrowed, ok := m.setEntryNewCopyNoChunkLocked(op, borrowValues, storeInlinePtrValues); ok {
				m.pendingEntries = append(m.pendingEntries, idx)
				addedBytes += n
				borrowedValues = borrowedValues || borrowed
			}
			if onKey != nil {
				onKey(op.Key)
			}
		}
		if chunk, seq, snap, sorted := m.finishPendingBatchLocked(addedBytes); seq != 0 {
			chunks = append(chunks, hashSortedIndexWork{mt: m, seq: seq, entries: chunk, snap: snap, sorted: sorted})
		}
	} else {
		for _, op := range entries {
			value, ptr, flags := hashSortedBatchEntryPayload(op, storeInlinePtrValues)
			borrowValue := borrowValues && hashSortedCanBorrowEntryValue(value, flags)
			if chunk, seq, snap := m.setEntryCopyKeyLocked(op.Key, value, ptr, flags, op.Revision, borrowValue); seq != 0 {
				chunks = append(chunks, hashSortedIndexWork{mt: m, seq: seq, entries: chunk, snap: snap})
			}
			borrowedValues = borrowedValues || borrowValue
			if onKey != nil {
				onKey(op.Key)
			}
		}
	}
	m.mu.Unlock()

	for _, c := range chunks {
		c.mt.indexer.enqueue(c.mt, c.seq, c.entries, c.snap, c.sorted)
	}
	return borrowedValues
}

func (m *HashSorted) applyStealSortedBatch(entries []batchpkg.Entry, onKey func(key []byte), trustedOrder bool) {
	var chunks []hashSortedIndexWork

	m.mu.Lock()
	canAppend := false
	if trustedOrder {
		canAppend = m.canAppendAfterMaxLocked(entries)
	} else {
		canAppend = m.canAppendSortedBatchLocked(entries)
	}
	if canAppend {
		m.preparePendingAppendLocked(len(entries), entries[0].Key, true)
		addedBytes := 0
		for _, op := range entries {
			if idx, n, ok := m.setEntryNewStealNoChunkLocked(op); ok {
				m.pendingEntries = append(m.pendingEntries, idx)
				addedBytes += n
			}
			if onKey != nil {
				onKey(op.Key)
			}
		}
		if chunk, seq, snap, sorted := m.finishPendingBatchLocked(addedBytes); seq != 0 {
			chunks = append(chunks, hashSortedIndexWork{mt: m, seq: seq, entries: chunk, snap: snap, sorted: sorted})
		}
	} else {
		for _, op := range entries {
			if op.Type == batchpkg.OpDelete {
				if chunk, seq, snap := m.setEntryLocked(op.Key, nil, page.ValuePtr{}, node.FlagTombstone, op.Revision, true); seq != 0 {
					chunks = append(chunks, hashSortedIndexWork{mt: m, seq: seq, entries: chunk, snap: snap})
				}
			} else if op.IsPtr {
				if chunk, seq, snap := m.setEntryLocked(op.Key, nil, op.ValuePtr, node.FlagPointer, op.Revision, true); seq != 0 {
					chunks = append(chunks, hashSortedIndexWork{mt: m, seq: seq, entries: chunk, snap: snap})
				}
			} else {
				if chunk, seq, snap := m.setEntryLocked(op.Key, op.Value, page.ValuePtr{}, node.FlagInline, op.Revision, true); seq != 0 {
					chunks = append(chunks, hashSortedIndexWork{mt: m, seq: seq, entries: chunk, snap: snap})
				}
			}
			if onKey != nil {
				onKey(op.Key)
			}
		}
	}
	m.mu.Unlock()

	for _, c := range chunks {
		c.mt.indexer.enqueue(c.mt, c.seq, c.entries, c.snap, c.sorted)
	}
}

func (m *HashSorted) indexApplySortedChunk(seq uint64, entries []uint32) {
	m.index.apply(seq, entries)
}

func (m *HashSorted) Set(key, value []byte) {
	m.SetEntry(key, value, page.ValuePtr{}, node.FlagInline)
}

func (m *HashSorted) SetSteal(key, value []byte) {
	m.SetEntrySteal(key, value, page.ValuePtr{}, node.FlagInline)
}

func (m *HashSorted) SetEntry(key, value []byte, ptr page.ValuePtr, flags byte) {
	m.SetEntryWithRevision(key, value, ptr, flags, page.LegacyEntryRevision)
}

func (m *HashSorted) SetEntryWithRevision(key, value []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision) {
	m.mu.Lock()
	chunk, seq, snap := m.setEntryLocked(key, value, ptr, flags, revision, false)
	m.mu.Unlock()
	if seq != 0 {
		m.indexer.enqueue(m, seq, chunk, snap, false)
	}
}

func (m *HashSorted) SetEntrySteal(key, value []byte, ptr page.ValuePtr, flags byte) {
	m.SetEntryStealWithRevision(key, value, ptr, flags, page.LegacyEntryRevision)
}

func (m *HashSorted) SetEntryStealWithRevision(key, value []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision) {
	m.mu.Lock()
	chunk, seq, snap := m.setEntryLocked(key, value, ptr, flags, revision, true)
	m.mu.Unlock()
	if seq != 0 {
		m.indexer.enqueue(m, seq, chunk, snap, false)
	}
}

func (m *HashSorted) entryForWriteLocked(key []byte, h uint64) (uint32, *hashSortedEntry, bool) {
	for {
		idx, pos, stale, ok := m.indexTable.getWithHash(m.entries, m.arena.chunks, m.extKeys, key, h)
		if stale {
			m.indexTable.deleteAt(pos)
			continue
		}
		if !ok {
			return 0, nil, false
		}
		return idx, &m.entries[idx], true
	}
}

func (m *HashSorted) entryForReadLocked(key []byte, h uint64) (hashSortedEntry, bool) {
	for {
		idx, pos, stale, ok := m.indexTable.getWithHash(m.entries, m.arena.chunks, m.extKeys, key, h)
		if stale {
			m.indexTable.deleteAt(pos)
			continue
		}
		if !ok {
			return hashSortedEntry{}, false
		}
		return m.entries[idx], true
	}
}

func (m *HashSorted) storeKeyLocked(key []byte, steal bool) (keyLoc uint32, keyOff uint32, keyLen uint32, stored []byte) {
	if len(key) == 0 {
		return 0, 0, 0, hashSortedEmptyKey
	}
	if steal {
		extIdx := uint32(len(m.extKeys))
		m.extKeys = append(m.extKeys, key)
		return hashSortedKeyLocExtBit | extIdx, 0, uint32(len(key)), key
	}
	chunkIdx, off, dst := m.arena.copyBytesWithLoc(key)
	return chunkIdx, off, uint32(len(key)), dst
}

func (m *HashSorted) releaseExtValLocked(valLoc uint32) {
	if valLoc&hashSortedValLocExtBit == 0 {
		return
	}
	idx := valLoc & hashSortedValLocIdxMask
	if int(idx) < len(m.extVals) {
		m.extVals[idx] = nil
		m.extValFree = append(m.extValFree, idx)
	}
}

func (m *HashSorted) allocExtValSlotLocked(value []byte) uint32 {
	if n := len(m.extValFree); n > 0 {
		idx := m.extValFree[n-1]
		m.extValFree = m.extValFree[:n-1]
		m.extVals[idx] = value
		return idx
	}
	idx := uint32(len(m.extVals))
	m.extVals = append(m.extVals, value)
	return idx
}

func (m *HashSorted) storeValueLocked(value []byte, flags byte, steal bool) (valLoc uint32, valOff uint32, valLen uint32, stored []byte) {
	flagBits := uint32(flags) << hashSortedValLocFlagsShift
	if flags&node.FlagTombstone != 0 || len(value) == 0 {
		return flagBits, 0, 0, nil
	}
	if steal {
		extIdx := m.allocExtValSlotLocked(value)
		return flagBits | hashSortedValLocExtBit | extIdx, 0, uint32(len(value)), value
	}
	chunkIdx, off, dst := m.arena.copyBytesWithLoc(value)
	return flagBits | chunkIdx, off, uint32(len(value)), dst
}

func (m *HashSorted) replaceEntryValueLocked(ent *hashSortedEntry, value []byte, flags byte, steal bool) (valLoc uint32, valOff uint32, valLen uint32) {
	flagBits := uint32(flags) << hashSortedValLocFlagsShift
	if flags&node.FlagTombstone == 0 && len(value) > 0 && steal && ent.valLoc&hashSortedValLocExtBit != 0 {
		extIdx := ent.valLoc & hashSortedValLocIdxMask
		if int(extIdx) < len(m.extVals) {
			m.extVals[extIdx] = value
			return flagBits | hashSortedValLocExtBit | extIdx, 0, uint32(len(value))
		}
	}
	m.releaseExtValLocked(ent.valLoc)
	valLoc, valOff, valLen, _ = m.storeValueLocked(value, flags, steal)
	return valLoc, valOff, valLen
}

func (m *HashSorted) PutWithCallback(key, value []byte, cb func(k, v []byte) error) error {
	if key == nil {
		return nil
	}

	var chunk []uint32
	var seq uint64
	var snap hashSortedKeySnapshot

	h := xxhash.Sum64(key)
	m.mu.Lock()
	if idx, ent, ok := m.entryForWriteLocked(key, h); ok {
		valLoc, valOff, valLen, valCopy := m.storeValueLocked(value, node.FlagInline, false)
		if cb != nil {
			keyView := m.entryKeyLocked(idx)
			if err := cb(keyView, valCopy); err != nil {
				m.mu.Unlock()
				return err
			}
		}
		oldLen := hashSortedEntryValueSize(ent.flags(), int(ent.valLen))
		m.releaseExtValLocked(ent.valLoc)
		// Update only value/metadata fields; never mutate keyLoc/keyOff/keyLen
		// so concurrent background indexer snapshots remain race-free.
		ent.valLoc = valLoc
		ent.valOff = valOff
		ent.valLen = valLen
		ent.ptr = page.ValuePtr{}
		ent.revision = page.LegacyEntryRevision
		m.sizeBytes += int64(hashSortedEntryValueSize(node.FlagInline, int(valLen)) - oldLen)
		m.mu.Unlock()
		return nil
	}

	keyLoc, keyOff, keyLen, keyCopy := m.storeKeyLocked(key, false)
	valLoc, valOff, valLen, valCopy := m.storeValueLocked(value, node.FlagInline, false)
	if cb != nil {
		cbKey := keyCopy
		if len(key) == 0 {
			cbKey = nil
		}
		if err := cb(cbKey, valCopy); err != nil {
			m.mu.Unlock()
			return err
		}
	}
	newIdx := uint32(len(m.entries))
	m.entries = append(m.entries, hashSortedEntry{
		revision: page.LegacyEntryRevision,
		keyLoc:   keyLoc,
		keyOff:   keyOff,
		keyLen:   keyLen,
		valLoc:   valLoc,
		valOff:   valOff,
		valLen:   valLen,
	})
	m.indexTable.insertNewWithHash(h, newIdx)
	m.sizeBytes += int64(int(keyLen) + hashSortedEntryValueSize(node.FlagInline, int(valLen)))
	m.updateMaxKeyLocked(newIdx, keyCopy)
	chunk, seq, snap = m.noteNewEntryLocked(newIdx, keyCopy)
	m.mu.Unlock()

	if seq != 0 {
		m.indexer.enqueue(m, seq, chunk, snap, false)
	}
	return nil
}

func (m *HashSorted) Delete(key []byte) {
	m.SetEntry(key, nil, page.ValuePtr{}, node.FlagTombstone)
}

func (m *HashSorted) DeleteSteal(key []byte) {
	m.SetEntrySteal(key, nil, page.ValuePtr{}, node.FlagTombstone)
}

func (m *HashSorted) DeleteWithCallback(key []byte, cb func(k, v []byte) error) error {
	if key == nil {
		return nil
	}
	var chunk []uint32
	var seq uint64
	var snap hashSortedKeySnapshot

	h := xxhash.Sum64(key)
	m.mu.Lock()
	m.hasDeletes = true

	if idx, ent, ok := m.entryForWriteLocked(key, h); ok {
		if cb != nil {
			keyView := m.entryKeyLocked(idx)
			if err := cb(keyView, nil); err != nil {
				m.mu.Unlock()
				return err
			}
		}
		if ent.flags()&node.FlagTombstone == 0 {
			m.sizeBytes -= int64(hashSortedEntryValueSize(ent.flags(), int(ent.valLen)))
			m.releaseExtValLocked(ent.valLoc)
			ent.valLoc = uint32(node.FlagTombstone) << hashSortedValLocFlagsShift
			ent.valOff = 0
			ent.valLen = 0
			ent.ptr = page.ValuePtr{}
		}
		ent.revision = page.LegacyEntryRevision
		m.mu.Unlock()
		return nil
	}

	keyLoc, keyOff, keyLen, keyCopy := m.storeKeyLocked(key, false)
	if cb != nil {
		cbKey := keyCopy
		if len(key) == 0 {
			cbKey = nil
		}
		if err := cb(cbKey, nil); err != nil {
			m.mu.Unlock()
			return err
		}
	}
	newIdx := uint32(len(m.entries))
	m.entries = append(m.entries, hashSortedEntry{
		revision: page.LegacyEntryRevision,
		keyLoc:   keyLoc,
		keyOff:   keyOff,
		keyLen:   keyLen,
		valLoc:   uint32(node.FlagTombstone) << hashSortedValLocFlagsShift,
	})
	m.indexTable.insertNewWithHash(h, newIdx)
	m.sizeBytes += int64(keyLen)
	m.updateMaxKeyLocked(newIdx, keyCopy)
	chunk, seq, snap = m.noteNewEntryLocked(newIdx, keyCopy)
	m.mu.Unlock()
	if seq != 0 {
		m.indexer.enqueue(m, seq, chunk, snap, false)
	}
	return nil
}

func (m *HashSorted) Get(key []byte) ([]byte, bool, bool) {
	h := xxhash.Sum64(key)

	m.mu.RLock()
	idx, _, stale, ok := m.indexTable.getWithHash(m.entries, m.arena.chunks, m.extKeys, key, h)
	if stale {
		m.mu.RUnlock()
		m.mu.Lock()
		ent, ok := m.entryForReadLocked(key, h)
		var val []byte
		if ok {
			val = m.entryValueLocked(&ent)
		}
		m.mu.Unlock()
		if !ok {
			return nil, false, false
		}
		return val, ent.flags()&node.FlagTombstone != 0, true
	}
	if !ok {
		m.mu.RUnlock()
		return nil, false, false
	}
	ent := m.entries[idx]
	val := m.entryValueLocked(&ent)
	m.mu.RUnlock()
	return val, ent.flags()&node.FlagTombstone != 0, true
}

func (m *HashSorted) GetEntry(key []byte) ([]byte, page.ValuePtr, byte, bool) {
	val, ptr, flags, _, found := m.GetEntryWithRevision(key)
	return val, ptr, flags, found
}

func (m *HashSorted) GetEntryWithRevision(key []byte) ([]byte, page.ValuePtr, byte, page.EntryRevision, bool) {
	h := xxhash.Sum64(key)

	m.mu.RLock()
	idx, _, stale, ok := m.indexTable.getWithHash(m.entries, m.arena.chunks, m.extKeys, key, h)
	if stale {
		m.mu.RUnlock()
		m.mu.Lock()
		ent, ok := m.entryForReadLocked(key, h)
		var val []byte
		if ok {
			val = m.entryValueLocked(&ent)
		}
		m.mu.Unlock()
		if !ok {
			return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false
		}
		flags := ent.flags()
		if flags&node.FlagPointer != 0 {
			return val, ent.ptr, flags, ent.revision, true
		}
		return val, page.ValuePtr{}, flags, ent.revision, true
	}
	if !ok {
		m.mu.RUnlock()
		return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false
	}
	ent := m.entries[idx]
	val := m.entryValueLocked(&ent)
	m.mu.RUnlock()
	flags := ent.flags()
	if flags&node.FlagPointer != 0 {
		return val, ent.ptr, flags, ent.revision, true
	}
	return val, page.ValuePtr{}, flags, ent.revision, true
}

func (m *HashSorted) SeekGE(start, end []byte) ([]byte, []byte, page.ValuePtr, byte, page.EntryRevision, bool) {
	if end != nil && bytes.Compare(start, end) >= 0 {
		return nil, nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false
	}
	m.mu.RLock()
	frozen := m.frozen
	finalizeDone := m.finalizeDone
	m.mu.RUnlock()
	if frozen && finalizeDone != nil {
		<-finalizeDone
		m.ensureIndexFrozen()
	}

	h := xxhash.Sum64(start)
	m.mu.Lock()
	defer m.mu.Unlock()
	// CommitAt/GetAt commonly seeks the physical key it just wrote. Resolve that
	// exact hit from the hash index before rebuilding sortedEntries: every new
	// key invalidates the sorted index, so sorting here would turn an interleaved
	// write/read workload into an O(n log n) rebuild per read.
	if ent, ok := m.entryForReadLocked(start, h); ok {
		return hashSortedSeekResult(start, &ent, m.entryValueLocked(&ent))
	}
	if !m.sortedValid {
		m.ensureSortedLocked()
	}
	pos := sort.Search(len(m.sortedEntries), func(i int) bool {
		return bytes.Compare(m.entryKeyViewLocked(m.sortedEntries[i]), start) >= 0
	})
	if pos >= len(m.sortedEntries) {
		return nil, nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false
	}
	entryIdx := m.sortedEntries[pos]
	key := m.entryKeyLocked(entryIdx)
	if end != nil && bytes.Compare(key, end) >= 0 {
		return nil, nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false
	}
	ent := &m.entries[entryIdx]
	return hashSortedSeekResult(key, ent, m.entryValueLocked(ent))
}

func hashSortedSeekResult(key []byte, ent *hashSortedEntry, val []byte) ([]byte, []byte, page.ValuePtr, byte, page.EntryRevision, bool) {
	flags := ent.flags()
	if flags&node.FlagTombstone != 0 {
		return key, nil, page.ValuePtr{}, flags, ent.revision, true
	}
	if flags&node.FlagPointer != 0 {
		return key, val, ent.ptr, flags, ent.revision, true
	}
	return key, val, page.ValuePtr{}, flags, ent.revision, true
}

func (m *HashSorted) Size() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.sizeBytes
}

func (m *HashSorted) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.indexTable.len()
}

func (m *HashSorted) Freeze() {
	m.mu.Lock()
	if m.frozen {
		m.mu.Unlock()
		return
	}
	m.frozen = true
	m.mu.Unlock()
	m.startFinalize()
}

// PreferSortedPointProbes reports whether a sorted batch of point probes should
// use individual hash lookups instead of one iterator scan. Frozen hash-sorted
// tables have stable indexes; sparse random batches avoid scanning large key gaps.
func (m *HashSorted) PreferSortedPointProbes(first, last []byte, refCount int) bool {
	if m == nil || refCount <= 0 {
		return false
	}
	if refCount == 1 {
		return true
	}
	m.mu.RLock()
	frozen := m.frozen
	count := m.indexTable.len()
	m.mu.RUnlock()
	// Mutable HashSorted tables do not have a finalized sorted slice;
	// NewIterator copies and sorts the entire table. Prefer O(1) hash probes.
	if !frozen {
		return refCount <= 256 || refCount < count
	}
	if first64, ok := appendOnlyKeyU64(first); ok {
		if last64, ok := appendOnlyKeyU64(last); ok && last64 >= first64 {
			span := last64 - first64 + 1
			if span <= uint64(refCount*4) {
				return false
			}
		}
	}
	return refCount*4 < count || refCount <= 256
}

func (m *HashSorted) NewIterator(start, end []byte) iterator.UnsafeIterator {
	m.mu.RLock()
	frozen := m.frozen
	finalizeDone := m.finalizeDone
	sortedValid := m.sortedValid
	m.mu.RUnlock()

	if frozen {
		if finalizeDone != nil {
			<-finalizeDone
		}
		m.ensureIndexFrozen()

		m.mu.RLock()
		it := hashIteratorPool.Get().(*hashIterator)
		*it = hashIterator{
			mt:      m,
			entries: m.sortedEntries,
			end:     end,
			hasEnd:  end != nil,
			mu:      &m.mu,
		}
		it.Seek(start)
		return it
	}

	if !sortedValid {
		m.mu.Lock()
		m.ensureSortedLocked()
		m.mu.Unlock()
	}

	m.mu.RLock()
	sorted := m.sortedEntries
	idx := 0
	if len(start) != 0 {
		idx = sort.Search(len(sorted), func(i int) bool {
			return bytes.Compare(m.entryKeyViewLocked(sorted[i]), start) >= 0
		})
	}

	it := hashIteratorPool.Get().(*hashIterator)
	*it = hashIterator{
		mt:      m,
		entries: sorted,
		idx:     idx,
		end:     end,
		hasEnd:  end != nil,
		mu:      &m.mu,
	}
	it.refresh()
	return it
}

func (m *HashSorted) NewReverseIterator(start, end []byte) iterator.UnsafeIterator {
	m.mu.RLock()
	frozen := m.frozen
	finalizeDone := m.finalizeDone
	sortedValid := m.sortedValid
	m.mu.RUnlock()

	hasStart := start != nil
	hasEnd := end != nil

	if frozen {
		if finalizeDone != nil {
			<-finalizeDone
		}
		m.ensureIndexFrozen()

		m.mu.RLock()
		sorted := m.sortedEntries
		idx := len(sorted) - 1
		if hasEnd {
			pos := sort.Search(len(sorted), func(i int) bool {
				return bytes.Compare(m.entryKeyViewLocked(sorted[i]), end) >= 0
			})
			idx = pos - 1
		}
		it := hashReverseIteratorPool.Get().(*hashReverseIterator)
		*it = hashReverseIterator{
			mt:       m,
			entries:  sorted,
			idx:      idx,
			start:    start,
			hasStart: hasStart,
			end:      end,
			hasEnd:   hasEnd,
			mu:       &m.mu,
		}
		it.refresh()
		return it
	}

	if !sortedValid {
		m.mu.Lock()
		m.ensureSortedLocked()
		m.mu.Unlock()
	}

	m.mu.RLock()
	sorted := m.sortedEntries
	idx := len(sorted) - 1
	if hasEnd {
		pos := sort.Search(len(sorted), func(i int) bool {
			return bytes.Compare(m.entryKeyViewLocked(sorted[i]), end) >= 0
		})
		idx = pos - 1
	}
	it := hashReverseIteratorPool.Get().(*hashReverseIterator)
	*it = hashReverseIterator{
		mt:       m,
		entries:  sorted,
		idx:      idx,
		start:    start,
		hasStart: hasStart,
		end:      end,
		hasEnd:   hasEnd,
		mu:       &m.mu,
	}
	it.refresh()
	return it
}

func (m *HashSorted) ensureSortedLocked() {
	if m.sortedValid {
		return
	}
	count := m.indexTable.len()
	if cap(m.sortedEntries) < count {
		m.sortedEntries = make([]uint32, 0, count)
	} else {
		m.sortedEntries = m.sortedEntries[:0]
	}
	m.indexTable.forEach(func(idx uint32) {
		if int(idx) < len(m.entries) {
			m.sortedEntries = append(m.sortedEntries, idx)
		}
	})
	snap := m.keySnapshotLocked()
	slices.SortFunc(m.sortedEntries, func(a, b uint32) int {
		return bytes.Compare(snap.keyView(a), snap.keyView(b))
	})
	m.sortedValid = true
}

func (m *HashSorted) ensureIndexFrozen() {
	m.mu.RLock()
	if m.sortedValid {
		m.mu.RUnlock()
		return
	}
	m.mu.RUnlock()

	m.mu.Lock()
	if m.sortedValid {
		m.mu.Unlock()
		return
	}
	target := m.nextSeq
	pending := m.pendingEntries
	pendingSorted := m.pendingSorted
	dst := m.sortedEntries
	snap := m.keySnapshotLocked()
	m.pendingEntries = nil
	m.pendingBytes = 0
	m.pendingSorted = false
	m.mu.Unlock()

	m.index.wait(target)

	// Seal any remaining entries locally as a final chunk after prior chunks have
	// completed to preserve the seq->run mapping.
	if len(pending) > 0 {
		if !pendingSorted {
			slices.SortFunc(pending, func(a, b uint32) int {
				return bytes.Compare(snap.keyView(a), snap.keyView(b))
			})
		}
		finalSeq := target + 1
		m.index.apply(finalSeq, pending)
		target = finalSeq
		m.mu.Lock()
		if m.nextSeq < target {
			m.nextSeq = target
		}
		m.mu.Unlock()
	}

	runs, total := m.index.snapshotRuns(target)
	if total == 0 {
		m.mu.Lock()
		m.sortedEntries = m.sortedEntries[:0]
		m.sortedValid = true
		m.mu.Unlock()
		m.index.dropRuns()
		return
	}

	dst = mergeSortedEntryRunsInto(dst, runs, total, snap)

	m.mu.Lock()
	if !m.sortedEntriesMatchItemsLocked(dst, total) {
		// Safety fallback: if indexing missed or corrupted entries, rebuild
		// directly from the hash table.
		rebuilt := m.sortedEntries
		count := m.indexTable.len()
		if cap(rebuilt) < count {
			rebuilt = make([]uint32, 0, count)
		} else {
			rebuilt = rebuilt[:0]
		}
		m.indexTable.forEach(func(idx uint32) {
			if int(idx) < len(m.entries) {
				rebuilt = append(rebuilt, idx)
			}
		})
		curSnap := m.keySnapshotLocked()
		m.mu.Unlock()

		slices.SortFunc(rebuilt, func(a, b uint32) int {
			return bytes.Compare(curSnap.keyView(a), curSnap.keyView(b))
		})

		m.mu.Lock()
		m.sortedEntries = rebuilt
		m.sortedValid = true
		m.mu.Unlock()
		m.index.dropRuns()
		return
	}
	m.sortedEntries = dst
	m.sortedValid = true
	m.mu.Unlock()
	m.index.dropRuns()
}

func (m *HashSorted) sortedEntriesMatchItemsLocked(sorted []uint32, total int) bool {
	if m.indexTable.len() != total || len(sorted) != total {
		return false
	}
	var prev []byte
	for i, idx := range sorted {
		if int(idx) >= len(m.entries) {
			return false
		}
		k := m.entryKeyViewLocked(idx)
		if i > 0 && bytes.Compare(prev, k) >= 0 {
			return false
		}
		gotIdx, _, stale, ok := m.indexTable.getWithHash(m.entries, m.arena.chunks, m.extKeys, k, xxhash.Sum64(k))
		if stale || !ok || gotIdx != idx {
			return false
		}
		prev = k
	}
	return true
}

func (m *HashSorted) startFinalize() {
	m.finalizeOnce.Do(func() {
		done := make(chan struct{})
		m.mu.Lock()
		m.finalizeDone = done
		m.mu.Unlock()
		go func() {
			m.ensureIndexFrozen()
			close(done)
		}()
	})
}

func (m *HashSorted) notePendingOrderLocked(key []byte) {
	if len(m.pendingEntries) == 0 {
		m.pendingSorted = true
		return
	}
	lastKey := m.entryKeyViewLocked(m.pendingEntries[len(m.pendingEntries)-1])
	if m.pendingSorted && bytes.Compare(lastKey, key) < 0 {
		return
	}
	m.pendingSorted = false
}

func (m *HashSorted) noteNewEntryLocked(entryIdx uint32, key []byte) (chunk []uint32, seq uint64, snap hashSortedKeySnapshot) {
	m.sortedValid = false
	if m.pendingEntries == nil {
		m.pendingEntries = make([]uint32, 0, hashSortedPendingKeysInitialCap(1))
	}
	m.maybeUpgradePendingEntriesLocked(1)
	m.notePendingOrderLocked(key)
	m.pendingEntries = append(m.pendingEntries, entryIdx)
	m.pendingBytes += len(key)
	if m.pendingBytes < hashSortedSealBytesThreshold && len(m.pendingEntries) < hashSortedSealKeysThreshold {
		return nil, 0, hashSortedKeySnapshot{}
	}

	chunk = m.pendingEntries
	snap = m.keySnapshotLocked()
	m.pendingEntries = nil
	m.pendingBytes = 0
	m.pendingSorted = false
	m.nextSeq++
	return chunk, m.nextSeq, snap
}

func (m *HashSorted) preparePendingAppendLocked(batchLen int, firstKey []byte, keysSorted bool) {
	if batchLen <= 0 {
		return
	}
	m.sortedValid = false
	if m.pendingEntries == nil {
		m.pendingEntries = make([]uint32, 0, hashSortedPendingKeysInitialCap(batchLen))
	} else {
		m.maybeUpgradePendingEntriesLocked(batchLen)
	}
	if len(m.pendingEntries) == 0 {
		m.pendingSorted = keysSorted
	} else {
		lastKey := m.entryKeyViewLocked(m.pendingEntries[len(m.pendingEntries)-1])
		if !(m.pendingSorted && keysSorted && bytes.Compare(lastKey, firstKey) < 0) {
			m.pendingSorted = false
		}
	}
}

func (m *HashSorted) finishPendingBatchLocked(addedBytes int) (chunk []uint32, seq uint64, snap hashSortedKeySnapshot, sorted bool) {
	m.pendingBytes += addedBytes
	if m.pendingBytes < hashSortedSealBytesThreshold && len(m.pendingEntries) < hashSortedSealKeysThreshold {
		return nil, 0, hashSortedKeySnapshot{}, false
	}
	chunk = m.pendingEntries
	sorted = m.pendingSorted
	snap = m.keySnapshotLocked()
	m.pendingEntries = nil
	m.pendingBytes = 0
	m.pendingSorted = false
	m.nextSeq++
	return chunk, m.nextSeq, snap, sorted
}

func hashSortedPendingKeysInitialCap(keys int) int {
	if keys >= hashSortedPendingKeysUpgradeThreshold {
		if keys > hashSortedSealKeysThreshold {
			return keys
		}
		return hashSortedSealKeysThreshold
	}
	if keys > hashSortedPendingKeysInitCap {
		return keys
	}
	return hashSortedPendingKeysInitCap
}

func (m *HashSorted) maybeUpgradePendingEntriesLocked(additional int) {
	if additional <= 0 {
		return
	}
	required := len(m.pendingEntries) + additional
	if required >= hashSortedPendingKeysUpgradeThreshold {
		if cap(m.pendingEntries) >= hashSortedSealKeysThreshold {
			return
		}
		nextCap := hashSortedSealKeysThreshold
		if required > nextCap {
			nextCap = required
		}
		next := make([]uint32, len(m.pendingEntries), nextCap)
		copy(next, m.pendingEntries)
		m.pendingEntries = next
		return
	}
	if required <= cap(m.pendingEntries) {
		return
	}
	nextCap := hashSortedPendingKeysUpgradeThreshold
	next := make([]uint32, len(m.pendingEntries), nextCap)
	copy(next, m.pendingEntries)
	m.pendingEntries = next
}

func (m *HashSorted) setEntryLocked(key, value []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision, steal bool) ([]uint32, uint64, hashSortedKeySnapshot) {
	return m.setEntryLockedWithOwnership(key, value, ptr, flags, revision, steal, steal)
}

func (m *HashSorted) setEntryCopyKeyLocked(key, value []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision, borrowValue bool) ([]uint32, uint64, hashSortedKeySnapshot) {
	return m.setEntryLockedWithOwnership(key, value, ptr, flags, revision, false, borrowValue)
}

func (m *HashSorted) setEntryLockedWithOwnership(key, value []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision, stealKey bool, borrowValue bool) ([]uint32, uint64, hashSortedKeySnapshot) {
	if key == nil {
		return nil, 0, hashSortedKeySnapshot{}
	}
	h := xxhash.Sum64(key)
	if _, ent, ok := m.entryForWriteLocked(key, h); ok {
		oldLen := hashSortedEntryValueSize(ent.flags(), int(ent.valLen))
		valLoc, valOff, valLen := m.replaceEntryValueLocked(ent, value, flags, borrowValue)
		// Mutate only value/metadata fields; keyLoc/keyOff/keyLen remain immutable
		// for concurrent background indexer snapshots.
		ent.valLoc = valLoc
		ent.valOff = valOff
		ent.valLen = valLen
		if flags&node.FlagPointer != 0 {
			ent.ptr = ptr
		} else {
			ent.ptr = page.ValuePtr{}
		}
		ent.revision = revision
		m.sizeBytes += int64(hashSortedEntryValueSize(flags, int(valLen)) - oldLen)
		if flags&node.FlagTombstone != 0 {
			m.hasDeletes = true
		}
		return nil, 0, hashSortedKeySnapshot{}
	}

	keyLoc, keyOff, keyLen, keyCopy := m.storeKeyLocked(key, stealKey)
	valLoc, valOff, valLen, _ := m.storeValueLocked(value, flags, borrowValue)
	ent := hashSortedEntry{
		revision: revision,
		keyLoc:   keyLoc,
		keyOff:   keyOff,
		keyLen:   keyLen,
		valLoc:   valLoc,
		valOff:   valOff,
		valLen:   valLen,
	}
	if flags&node.FlagPointer != 0 {
		ent.ptr = ptr
	}
	newIdx := uint32(len(m.entries))
	m.entries = append(m.entries, ent)
	m.indexTable.insertNewWithHash(h, newIdx)
	m.sizeBytes += int64(int(keyLen) + hashSortedEntryValueSize(flags, int(valLen)))
	if flags&node.FlagTombstone != 0 {
		m.hasDeletes = true
	}
	m.updateMaxKeyLocked(newIdx, keyCopy)
	return m.noteNewEntryLocked(newIdx, keyCopy)
}

func hashSortedBatchEntryPayload(op batchpkg.Entry, storeInlinePtrValues bool) (value []byte, ptr page.ValuePtr, flags byte) {
	return batchEntryPayload(op, storeInlinePtrValues)
}

func (m *HashSorted) setEntryNewCopyNoChunkLocked(op batchpkg.Entry, borrowValues bool, storeInlinePtrValues bool) (uint32, int, bool, bool) {
	if op.Key == nil {
		return 0, 0, false, false
	}
	h := xxhash.Sum64(op.Key)
	keyLoc, keyOff, keyLen, _ := m.storeKeyLocked(op.Key, false)
	value, ptr, flags := hashSortedBatchEntryPayload(op, storeInlinePtrValues)
	borrowValue := borrowValues && hashSortedCanBorrowEntryValue(value, flags)
	valLoc, valOff, valLen, _ := m.storeValueLocked(value, flags, borrowValue)
	ent := hashSortedEntry{
		revision: op.Revision,
		keyLoc:   keyLoc,
		keyOff:   keyOff,
		keyLen:   keyLen,
		valLoc:   valLoc,
		valOff:   valOff,
		valLen:   valLen,
	}
	if flags&node.FlagPointer != 0 {
		ent.ptr = ptr
	}
	newIdx := uint32(len(m.entries))
	m.entries = append(m.entries, ent)
	m.indexTable.insertNewWithHash(h, newIdx)
	m.sizeBytes += int64(int(keyLen) + hashSortedEntryValueSize(flags, int(valLen)))
	if flags&node.FlagTombstone != 0 {
		m.hasDeletes = true
	}
	// The fast path is append-only and entries are strictly increasing.
	m.maxKeyIdx = newIdx
	m.hasMaxKey = true
	return newIdx, int(keyLen), borrowValue, true
}

func (m *HashSorted) setEntryNewStealNoChunkLocked(op batchpkg.Entry) (uint32, int, bool) {
	if op.Key == nil {
		return 0, 0, false
	}
	h := xxhash.Sum64(op.Key)
	keyLoc, keyOff, keyLen, _ := m.storeKeyLocked(op.Key, true)
	flags := byte(node.FlagInline)
	val := op.Value
	ptr := page.ValuePtr{}
	switch {
	case op.Type == batchpkg.OpDelete:
		flags = node.FlagTombstone
		val = nil
	case op.IsPtr:
		flags = node.FlagPointer
		ptr = op.ValuePtr
	}
	valLoc, valOff, valLen, _ := m.storeValueLocked(val, flags, true)
	ent := hashSortedEntry{
		revision: op.Revision,
		keyLoc:   keyLoc,
		keyOff:   keyOff,
		keyLen:   keyLen,
		valLoc:   valLoc,
		valOff:   valOff,
		valLen:   valLen,
	}
	if flags&node.FlagPointer != 0 {
		ent.ptr = ptr
	}
	newIdx := uint32(len(m.entries))
	m.entries = append(m.entries, ent)
	m.indexTable.insertNewWithHash(h, newIdx)
	m.sizeBytes += int64(int(keyLen) + hashSortedEntryValueSize(flags, int(valLen)))
	if flags&node.FlagTombstone != 0 {
		m.hasDeletes = true
	}
	// The fast path is append-only and entries are strictly increasing.
	m.maxKeyIdx = newIdx
	m.hasMaxKey = true
	return newIdx, int(keyLen), true
}

func (m *HashSorted) canAppendSortedBatchLocked(entries []batchpkg.Entry) bool {
	if len(entries) == 0 || entries[0].Key == nil {
		return false
	}
	prev := entries[0].Key
	for i := 1; i < len(entries); i++ {
		cur := entries[i].Key
		if cur == nil || bytes.Compare(cur, prev) <= 0 {
			return false
		}
		prev = cur
	}
	return m.canAppendAfterMaxLocked(entries)
}

func (m *HashSorted) canAppendAfterMaxLocked(entries []batchpkg.Entry) bool {
	if len(entries) == 0 || entries[0].Key == nil {
		return false
	}
	if m.indexTable.len() == 0 {
		return true
	}
	if !m.hasMaxKey {
		return false
	}
	return bytes.Compare(entries[0].Key, m.entryKeyViewLocked(m.maxKeyIdx)) > 0
}

func (m *HashSorted) updateMaxKeyLocked(idx uint32, key []byte) {
	if !m.hasMaxKey || bytes.Compare(key, m.entryKeyViewLocked(m.maxKeyIdx)) > 0 {
		m.maxKeyIdx = idx
		m.hasMaxKey = true
	}
}

func hashSortedCanBorrowEntryValue(value []byte, flags byte) bool {
	return len(value) > 0 && flags&node.FlagTombstone == 0
}

func (idx *hashSortedIndex) reset() {
	idx.mu.Lock()
	idx.runs = nil
	idx.doneTo = 0
	if idx.done != nil {
		clear(idx.done)
	}
	idx.mu.Unlock()
}

func (idx *hashSortedIndex) resetDropDone() {
	idx.mu.Lock()
	idx.runs = nil
	idx.doneTo = 0
	idx.done = nil
	idx.mu.Unlock()
}

func (idx *hashSortedIndex) wait(target uint64) {
	if target == 0 || idx.cond == nil {
		return
	}
	idx.mu.Lock()
	for idx.doneTo < target {
		idx.waiters++
		idx.cond.Wait()
		idx.waiters--
	}
	idx.mu.Unlock()
}

func (idx *hashSortedIndex) apply(seq uint64, entries []uint32) {
	if len(entries) == 0 || seq == 0 {
		return
	}
	idx.mu.Lock()
	if int(seq) > len(idx.runs) {
		newRuns := make([][]uint32, seq)
		copy(newRuns, idx.runs)
		idx.runs = newRuns
	}
	idx.runs[seq-1] = entries
	idx.markDoneLocked(seq)
	if idx.waiters > 0 {
		idx.cond.Broadcast()
	}
	idx.mu.Unlock()
}

func (idx *hashSortedIndex) markDoneLocked(seq uint64) {
	if seq <= idx.doneTo {
		return
	}
	if seq == idx.doneTo+1 {
		idx.doneTo = seq
		for idx.done != nil {
			next := idx.doneTo + 1
			if _, ok := idx.done[next]; !ok {
				break
			}
			delete(idx.done, next)
			idx.doneTo = next
		}
		return
	}
	if idx.done == nil {
		idx.done = make(map[uint64]struct{}, 8)
	}
	idx.done[seq] = struct{}{}
}

func (idx *hashSortedIndex) snapshotRuns(target uint64) (runs [][]uint32, total int) {
	if target == 0 {
		return nil, 0
	}

	idx.mu.Lock()
	if int(target) > len(idx.runs) {
		target = uint64(len(idx.runs))
	}
	runs = make([][]uint32, 0, target)
	for i := uint64(0); i < target; i++ {
		run := idx.runs[i]
		if len(run) == 0 {
			continue
		}
		runs = append(runs, run)
		total += len(run)
	}
	idx.mu.Unlock()
	return runs, total
}

func (idx *hashSortedIndex) dropRuns() {
	idx.mu.Lock()
	idx.runs = nil
	idx.mu.Unlock()
}

type hashRunMergeItem struct {
	key      []byte
	entryIdx uint32
	run      int
	pos      int
}

func heapPushMerge(h []hashRunMergeItem, item hashRunMergeItem) []hashRunMergeItem {
	h = append(h, item)
	i := len(h) - 1
	for i > 0 {
		p := (i - 1) / 2
		if bytes.Compare(h[p].key, h[i].key) <= 0 {
			break
		}
		h[p], h[i] = h[i], h[p]
		i = p
	}
	return h
}

func heapPopMerge(h []hashRunMergeItem) (hashRunMergeItem, []hashRunMergeItem) {
	n := len(h)
	out := h[0]
	last := h[n-1]
	h = h[:n-1]
	if n-1 == 0 {
		return out, h
	}
	h[0] = last
	i := 0
	for {
		l := 2*i + 1
		r := l + 1
		if l >= len(h) {
			break
		}
		small := l
		if r < len(h) && bytes.Compare(h[r].key, h[l].key) < 0 {
			small = r
		}
		if bytes.Compare(h[i].key, h[small].key) <= 0 {
			break
		}
		h[i], h[small] = h[small], h[i]
		i = small
	}
	return out, h
}

func mergeSortedEntryRunsInto(dst []uint32, runs [][]uint32, total int, snap hashSortedKeySnapshot) []uint32 {
	if total <= 0 {
		return dst[:0]
	}

	if cap(dst) < total {
		dst = make([]uint32, total)
	} else {
		dst = dst[:total]
	}

	if len(runs) == 1 {
		copy(dst, runs[0])
		return dst
	}

	h := make([]hashRunMergeItem, 0, len(runs))
	for runIdx, run := range runs {
		if len(run) == 0 {
			continue
		}
		firstIdx := run[0]
		h = heapPushMerge(h, hashRunMergeItem{
			key:      snap.keyView(firstIdx),
			entryIdx: firstIdx,
			run:      runIdx,
			pos:      0,
		})
	}

	out := 0
	for len(h) > 0 {
		var item hashRunMergeItem
		item, h = heapPopMerge(h)
		dst[out] = item.entryIdx
		out++

		run := runs[item.run]
		nextPos := item.pos + 1
		if nextPos < len(run) {
			nextIdx := run[nextPos]
			h = heapPushMerge(h, hashRunMergeItem{
				key:      snap.keyView(nextIdx),
				entryIdx: nextIdx,
				run:      item.run,
				pos:      nextPos,
			})
		}
	}

	return dst[:out]
}

// --- Iterators (direct []uint32 entry-index access, zero hash lookups) ---

type hashIterator struct {
	mt      *HashSorted
	entries []uint32
	idx     int
	end     []byte
	hasEnd  bool
	curIdx  uint32
	valid   bool
	mu      *sync.RWMutex
}

var hashIteratorPool = sync.Pool{
	New: func() any {
		return new(hashIterator)
	},
}

type hashReverseIterator struct {
	mt       *HashSorted
	entries  []uint32
	idx      int
	start    []byte
	hasStart bool
	end      []byte
	hasEnd   bool
	curIdx   uint32
	valid    bool
	mu       *sync.RWMutex
}

var hashReverseIteratorPool = sync.Pool{
	New: func() any {
		return new(hashReverseIterator)
	},
}

func (it *hashReverseIterator) Seek(key []byte) {
	if it.entries == nil {
		it.valid = false
		return
	}
	if key == nil || (it.hasEnd && bytes.Compare(key, it.end) >= 0) {
		if it.hasEnd {
			it.idx = sort.Search(len(it.entries), func(i int) bool {
				return bytes.Compare(it.mt.entryKeyViewLocked(it.entries[i]), it.end) >= 0
			}) - 1
		} else {
			it.idx = len(it.entries) - 1
		}
		it.refresh()
		return
	}
	pos := sort.Search(len(it.entries), func(i int) bool {
		return bytes.Compare(it.mt.entryKeyViewLocked(it.entries[i]), key) > 0
	})
	it.idx = pos - 1
	it.refresh()
}

func (it *hashReverseIterator) Next() {
	it.idx--
	it.refresh()
}

func (it *hashReverseIterator) Valid() bool {
	return it.valid
}

func (it *hashReverseIterator) UnsafeKey() []byte {
	if !it.valid {
		return nil
	}
	return it.mt.entryKeyLocked(it.curIdx)
}

func (it *hashReverseIterator) UnsafeValue() []byte {
	if !it.valid {
		return nil
	}
	ent := &it.mt.entries[it.curIdx]
	return it.mt.entryValueLocked(ent)
}

func (it *hashReverseIterator) UnsafeEntry() ([]byte, page.ValuePtr, byte) {
	val, ptr, flags, _ := it.UnsafeEntryWithRevision()
	return val, ptr, flags
}

func (it *hashReverseIterator) UnsafeEntryWithRevision() ([]byte, page.ValuePtr, byte, page.EntryRevision) {
	if !it.valid {
		return nil, page.ValuePtr{}, node.FlagTombstone, page.LegacyEntryRevision
	}
	ent := &it.mt.entries[it.curIdx]
	flags := ent.flags()
	if flags&node.FlagTombstone != 0 {
		return nil, page.ValuePtr{}, node.FlagTombstone, ent.revision
	}
	val := it.mt.entryValueLocked(ent)
	if flags&node.FlagPointer != 0 {
		return val, ent.ptr, flags, ent.revision
	}
	return val, page.ValuePtr{}, node.FlagInline, ent.revision
}

func (it *hashReverseIterator) Key() []byte {
	return it.UnsafeKey()
}

func (it *hashReverseIterator) Value() []byte {
	return it.UnsafeValue()
}

func (it *hashReverseIterator) KeyCopy(dst []byte) []byte {
	k := it.UnsafeKey()
	if k == nil {
		return nil
	}
	return append(dst[:0], k...)
}

func (it *hashReverseIterator) ValueCopy(dst []byte) []byte {
	v := it.UnsafeValue()
	if v == nil {
		return nil
	}
	return append(dst[:0], v...)
}

func (it *hashReverseIterator) IsDeleted() bool {
	if !it.valid {
		return false
	}
	if !it.mt.hasDeletes {
		return false
	}
	return it.mt.entries[it.curIdx].flags()&node.FlagTombstone != 0
}

func (it *hashReverseIterator) Error() error {
	return nil
}

func (it *hashReverseIterator) Close() error {
	if it.mu != nil {
		it.mu.RUnlock()
	}
	*it = hashReverseIterator{}
	hashReverseIteratorPool.Put(it)
	return nil
}

func (it *hashReverseIterator) Domain() (start, end []byte) {
	if !it.hasStart && !it.hasEnd {
		return nil, nil
	}
	var s []byte
	if it.hasStart {
		s = bytes.Clone(it.start)
	}
	var e []byte
	if it.hasEnd {
		e = bytes.Clone(it.end)
	}
	return s, e
}

func (it *hashReverseIterator) refresh() {
	it.valid = false
	if it.idx < 0 || it.idx >= len(it.entries) {
		return
	}
	entryIdx := it.entries[it.idx]
	k := it.mt.entryKeyViewLocked(entryIdx)
	if it.hasEnd && bytes.Compare(k, it.end) >= 0 {
		return
	}
	if it.hasStart && bytes.Compare(k, it.start) < 0 {
		return
	}
	it.curIdx = entryIdx
	it.valid = true
}

func (it *hashIterator) Seek(key []byte) {
	if it.entries == nil {
		it.valid = false
		return
	}
	if len(key) == 0 {
		it.idx = 0
	} else {
		it.idx = sort.Search(len(it.entries), func(i int) bool {
			return bytes.Compare(it.mt.entryKeyViewLocked(it.entries[i]), key) >= 0
		})
	}
	it.refresh()
}

func (it *hashIterator) Next() {
	it.idx++
	it.refresh()
}

func (it *hashIterator) Valid() bool {
	return it.valid
}

func (it *hashIterator) UnsafeKey() []byte {
	if !it.valid {
		return nil
	}
	return it.mt.entryKeyLocked(it.curIdx)
}

func (it *hashIterator) UnsafeValue() []byte {
	if !it.valid {
		return nil
	}
	ent := &it.mt.entries[it.curIdx]
	return it.mt.entryValueLocked(ent)
}

func (it *hashIterator) UnsafeEntry() ([]byte, page.ValuePtr, byte) {
	val, ptr, flags, _ := it.UnsafeEntryWithRevision()
	return val, ptr, flags
}

func (it *hashIterator) UnsafeEntryWithRevision() ([]byte, page.ValuePtr, byte, page.EntryRevision) {
	if !it.valid {
		return nil, page.ValuePtr{}, node.FlagTombstone, page.LegacyEntryRevision
	}
	ent := &it.mt.entries[it.curIdx]
	flags := ent.flags()
	if flags&node.FlagTombstone != 0 {
		return nil, page.ValuePtr{}, node.FlagTombstone, ent.revision
	}
	val := it.mt.entryValueLocked(ent)
	if flags&node.FlagPointer != 0 {
		return val, ent.ptr, flags, ent.revision
	}
	return val, page.ValuePtr{}, node.FlagInline, ent.revision
}

func (it *hashIterator) Key() []byte {
	return it.UnsafeKey()
}

func (it *hashIterator) Value() []byte {
	return it.UnsafeValue()
}

func (it *hashIterator) KeyCopy(dst []byte) []byte {
	k := it.UnsafeKey()
	if k == nil {
		return nil
	}
	return append(dst[:0], k...)
}

func (it *hashIterator) ValueCopy(dst []byte) []byte {
	v := it.UnsafeValue()
	if v == nil {
		return nil
	}
	return append(dst[:0], v...)
}

func (it *hashIterator) IsDeleted() bool {
	if !it.valid {
		return false
	}
	if !it.mt.hasDeletes {
		return false
	}
	return it.mt.entries[it.curIdx].flags()&node.FlagTombstone != 0
}

func (it *hashIterator) Error() error {
	return nil
}

func (it *hashIterator) Close() error {
	if it.mu != nil {
		it.mu.RUnlock()
	}
	*it = hashIterator{}
	hashIteratorPool.Put(it)
	return nil
}

func (it *hashIterator) Domain() (start, end []byte) {
	if !it.hasEnd {
		return nil, nil
	}
	return nil, bytes.Clone(it.end)
}

func (it *hashIterator) refresh() {
	it.valid = false
	if it.idx < 0 || it.idx >= len(it.entries) {
		return
	}
	entryIdx := it.entries[it.idx]
	if it.hasEnd && bytes.Compare(it.mt.entryKeyViewLocked(entryIdx), it.end) >= 0 {
		return
	}
	it.curIdx = entryIdx
	it.valid = true
}
