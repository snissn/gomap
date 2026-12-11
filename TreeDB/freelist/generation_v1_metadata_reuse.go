package freelist

import (
	"maps"
	"math/bits"
	"sort"
)

// detachMetadataSiblings is called immediately after successful metadata
// mutation copied the selected path. Other dirty branches still need isolation.
func detachMetadataSiblings(n *stateNode, _ int, chunkNo uint64) *stateNode {
	if n == nil || n.chunk != nil {
		return n
	}
	selected := chunkNibble(chunkNo, int(n.depth))
	for i, child := range n.child {
		if i == selected {
			n.child[i] = detachMetadataSiblings(child, 0, chunkNo)
		} else {
			n.child[i] = detachUnmaterialized(child, 0)
		}
	}
	return n
}

// A bounded placement attempt, not a full free-set search. Each visited chunk
// has 256 bits; larger/fragmented requests retain the existing tail fallback.
const metadataReuseChunkAttempts = 4

type metadataChunkSearch struct {
	initial, lower, last uint64
	wrapped              bool
	attempts             int
}

func (t *FreelistTxn) metadataChunkSearch() metadataChunkSearch {
	t.ledger.mu.Lock()
	hint := t.ledger.nextReuseChunk
	t.ledger.mu.Unlock()
	return metadataChunkSearch{initial: hint, lower: hint}
}

func (s *metadataChunkSearch) next(t *FreelistTxn) *stateChunk {
	if s.attempts >= metadataReuseChunkAttempts {
		return nil
	}
	chunk := findFreeGE(t.root, s.lower, 0, &t.stats.PageVisits)
	if chunk == nil && !s.wrapped {
		s.wrapped, s.lower = true, 0
		chunk = findFreeGE(t.root, 0, 0, &t.stats.PageVisits)
	}
	if chunk == nil || s.wrapped && chunk.chunkNo >= s.initial {
		return nil
	}
	// Chunk IDs use at most 56 bits, so the successor sentinel fits uint64.
	s.lower = chunk.chunkNo + 1
	s.last = chunk.chunkNo
	s.attempts++
	return chunk
}

func (s *metadataChunkSearch) finish(t *FreelistTxn, success bool) {
	if s.attempts == 0 {
		return
	}
	hint := s.last
	if !success {
		hint++
	}
	t.ledger.mu.Lock()
	defer t.ledger.mu.Unlock()
	// Advisory compare/update: preserve another search's changed hint.
	// Numeric ABA only affects placement, never reservation authority.
	if t.ledger.nextReuseChunk == s.initial {
		t.ledger.nextReuseChunk = hint
	}
}

func (t *FreelistTxn) unreservedChunkFreeBitmap(chunk *stateChunk) [4]uint64 {
	t.ledger.mu.Lock()
	defer t.ledger.mu.Unlock()
	free := chunk.free
	base := chunk.chunkNo << freelistChunkShift
	for _, burned := range t.ledger.burnedTails {
		clearReservedChunkRange(&free, base, burned.start, burned.count)
	}
	if tails := t.ledger.activeTails; len(tails) > 0 {
		idx := sort.Search(len(tails), func(i int) bool { return tails[i].start > base })
		if idx > 0 {
			idx--
		}
		for ; idx < len(tails); idx++ {
			tail := tails[idx]
			if tail.start >= base && tail.start-base >= freelistChunkSize {
				break
			}
			clearReservedChunkRange(&free, base, tail.start, tail.count)
		}
	}
	if len(t.ledger.owners) > 0 {
		for wordIdx := uint64(0); wordIdx < 4; wordIdx++ {
			w := free[wordIdx]
			for w != 0 {
				bit := uint64(bits.TrailingZeros64(w))
				id := base | (wordIdx*64 + bit)
				if _, owned := t.ledger.owners[id]; owned {
					free[wordIdx] &^= uint64(1) << bit
				}
				w &= w - 1
			}
		}
	}
	return free
}

func (t *FreelistTxn) reusableChunkRun(chunk *stateChunk) (start, count uint64) {
	free := t.unreservedChunkFreeBitmap(chunk)
	base := chunk.chunkNo << freelistChunkShift
	var run, runStart uint64
	for wordIdx := uint64(0); wordIdx < 4; wordIdx++ {
		w := free[wordIdx]
		wordBase := base | (wordIdx * 64)
		if w == ^uint64(0) {
			if run == 0 {
				runStart = wordBase
			}
			run += 64
			if run > count {
				start, count = runStart, run
			}
			continue
		}
		if w == 0 {
			run = 0
			continue
		}
		for bit := uint64(0); bit < 64; {
			if w&(uint64(1)<<bit) == 0 {
				run = 0
				rem := w >> bit
				if rem == 0 {
					break
				}
				bit += uint64(bits.TrailingZeros64(rem))
				continue
			}
			ones := uint64(bits.TrailingZeros64(^(w >> bit)))
			if bit+ones > 64 {
				ones = 64 - bit
			}
			if run == 0 {
				runStart = wordBase | bit
			}
			run += ones
			if run > count {
				start, count = runStart, run
			}
			bit += ones
		}
	}
	return start, count
}

// Clip by subtraction, preserving reservedLocked's semantics even when an
// interval's absolute end would overflow. Only this chunk's four words change.
func clearReservedChunkRange(free *[4]uint64, base, start, count uint64) {
	var offset uint64
	if start < base {
		skipped := base - start
		if skipped >= count {
			return
		}
		count -= skipped
	} else {
		offset = start - base
		if offset >= freelistChunkSize {
			return
		}
	}
	end := offset + min(count, freelistChunkSize-offset)
	for offset < end {
		next := min(end, (offset/64+1)*64)
		mask := (^uint64(0) >> (64 - (next - offset))) << (offset % 64)
		free[offset/64] &^= mask
		offset = next
	}
}

// claimReusedMetadata atomically owns data plus the metadata interval. Even
// this candidate's own data reservations cannot overlap its metadata.
func (l *ReservationLedger) claimReusedMetadata(candidate CandidateIDV1, start, count, highWater uint64, data []allocatedPage, abandoned []ReservationExtentV1) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	// A failed physical tail write may be ahead of this transaction. Let the
	// existing tail reservation encode and discharge that abandoned coverage.
	// Check under the claim lock, not merely during speculative placement.
	for _, burned := range l.burnedTails {
		if burned.start >= highWater || burned.count > highWater-burned.start {
			return false
		}
	}
	r := l.candidates[candidate]
	if count == 0 || start < 2 || start+count < start || (r != nil && (r.state != CandidatePreVisible || r.tailReserved)) {
		return false
	}
	for _, allocation := range data {
		if allocation.id >= start && allocation.id-start < count || l.reservedByOtherLocked(candidate, allocation.id) {
			return false
		}
	}
	for id := start; id < start+count; id++ {
		if l.reservedLocked(id) {
			return false
		}
	}
	if r == nil {
		r = &reservation{state: CandidatePreVisible}
		l.candidates[candidate] = r
	}
	for _, allocation := range data {
		if _, exists := l.owners[allocation.id]; !exists {
			l.setOwnerLocked(allocation.id, candidate)
			r.ids = append(r.ids, allocation.id)
		}
	}
	r.tailReserved, r.reusedMetadata, r.tailStart, r.tailCount = true, true, start, count
	l.addActiveTailLocked(start, count, candidate)
	for _, extent := range abandoned {
		if extent.Kind == ReservationAbandonedAppend {
			r.abandonedCoverage = append(r.abandonedCoverage, reservationInterval{start: extent.StartPageID, count: uint64(extent.Count)})
		}
	}
	return true
}

func (t *FreelistTxn) tryReusedMetadata(candidate CandidateIDV1) (uint64, uint64, []ReservationExtentV1, bool) {
	search := t.metadataChunkSearch()
	success := false
	defer func() { search.finish(t, success) }()
	for chunk := search.next(t); chunk != nil; chunk = search.next(t) {
		start, run := t.reusableChunkRun(chunk)
		// Keep the chunk alive throughout sizing and final mutation.
		if run < 3 || chunk.freeCount() < 4 {
			continue
		}
		// Count the exact additional dirty path without cloning it for sizing.
		// The selected chunk stays nonempty, so the eventual mutation neither
		// creates nor removes a node; already dirty nodes are counted once.
		statePages := countUnmaterializedStatePages(t.root, 0)
		for n := t.root; n != nil; {
			if n.pageID != 0 {
				statePages++
			}
			if n.chunk != nil {
				break
			}
			n = n.child[chunkNibble(chunk.chunkNo, int(n.depth))]
		}
		// Even one reservation page plus the header cannot fit. Reject before
		// allocating a private plan or constructing its reservation extents.
		if minimum := statePages + 2; minimum > run || minimum >= chunk.freeCount() {
			continue
		}
		// Sizing mutates only the replacement set. Keep all other transaction
		// state read-only until the atomic claim succeeds.
		planned := *t
		planned.replacedMetadata = maps.Clone(t.replacedMetadata)
		planned.markReplacedPath(chunk.chunkNo)
		extents, err := planned.reservationExtents()
		if err != nil {
			return 0, 0, nil, false
		}
		count := statePages + reservationPagesForEntries(uint64(len(extents))+1) + 1
		if count > run || count >= chunk.freeCount() {
			continue
		}
		if !t.ledger.claimReusedMetadata(candidate, start, count, t.highWater, t.allocated, t.abandonedAppends) {
			continue
		}
		t.mutate(chunk.chunkNo, func(c *stateChunk) {
			for id := start; id < start+count; id++ {
				c.setFree(id&(freelistChunkSize-1), false)
			}
		})
		success = true
		return start, count, extents, true
	}
	return 0, 0, nil, false
}

const maxReusedRangeChunkAttempts = 2048

func (t *FreelistTxn) allocateReusedRange(count int) ([]uint64, bool) {
	if count <= 0 || t.root == nil || t.root.freeCount < uint64(count) {
		return nil, false
	}
	want := uint64(count)
	neededChunks := (want + freelistChunkSize - 1) / freelistChunkSize
	if neededChunks > maxReusedRangeChunkAttempts {
		return nil, false
	}
	maxAttempts := metadataReuseChunkAttempts
	if want > 16 {
		budget := int(neededChunks)*4 + 16
		if budget > maxAttempts {
			maxAttempts = budget
		}
		if maxAttempts > maxReusedRangeChunkAttempts {
			maxAttempts = maxReusedRangeChunkAttempts
		}
	}

	t.ledger.mu.Lock()
	initial := t.ledger.nextReuseChunk
	t.ledger.mu.Unlock()

	lower := initial
	wrapped := false
	attempts := 0
	var (
		hasPrev  bool
		prevNo   uint64
		lastNo   uint64
		runStart uint64
		runLen   uint64
		found    bool
	)

	for attempts < maxAttempts {
		chunk := findFreeGE(t.root, lower, 0, &t.stats.PageVisits)
		if chunk == nil && !wrapped {
			wrapped = true
			lower = 0
			runLen = 0
			hasPrev = false
			chunk = findFreeGE(t.root, 0, 0, &t.stats.PageVisits)
		}
		if chunk == nil {
			break
		}
		if wrapped && chunk.chunkNo >= initial {
			// Only continue past initial while extending an active run that
			// began before initial and straddles the cursor boundary.
			if runLen == 0 || !hasPrev || chunk.chunkNo <= prevNo || chunk.chunkNo-prevNo != 1 {
				break
			}
		}
		if !hasPrev || chunk.chunkNo <= prevNo || chunk.chunkNo-prevNo != 1 {
			runLen = 0
		}
		lower = chunk.chunkNo + 1
		lastNo = chunk.chunkNo
		prevNo = chunk.chunkNo
		hasPrev = true
		attempts++

		free := t.unreservedChunkFreeBitmap(chunk)
		chunkBase := chunk.chunkNo << freelistChunkShift
		for wordIdx := uint64(0); wordIdx < 4; wordIdx++ {
			w := free[wordIdx]
			wordBase := chunkBase | (wordIdx * 64)
			if w == ^uint64(0) {
				if runLen == 0 {
					runStart = wordBase
				}
				runLen += 64
				if runLen >= want {
					found = true
					break
				}
				continue
			}
			if w == 0 {
				runLen = 0
				if wrapped && chunk.chunkNo >= initial {
					break
				}
				continue
			}
			for bit := uint64(0); bit < 64; {
				if w&(uint64(1)<<bit) == 0 {
					runLen = 0
					if wrapped && chunk.chunkNo >= initial {
						break
					}
					rem := w >> bit
					if rem == 0 {
						break
					}
					bit += uint64(bits.TrailingZeros64(rem))
					continue
				}
				ones := uint64(bits.TrailingZeros64(^(w >> bit)))
				if bit+ones > 64 {
					ones = 64 - bit
				}
				if runLen == 0 {
					runStart = wordBase | bit
				}
				runLen += ones
				if runLen >= want {
					found = true
					break
				}
				bit += ones
			}
			if found || (wrapped && chunk.chunkNo >= initial && runLen == 0) {
				break
			}
		}
		if found || (wrapped && chunk.chunkNo >= initial && runLen == 0) {
			break
		}
	}

	if attempts > 0 {
		hint := lastNo + 1
		if found {
			hint = (runStart + want - 1) >> freelistChunkShift
		}
		t.ledger.mu.Lock()
		if t.ledger.nextReuseChunk == initial {
			t.ledger.nextReuseChunk = hint
		}
		t.ledger.mu.Unlock()
	}
	if !found {
		return nil, false
	}

	ids := make([]uint64, count)
	for i := range ids {
		ids[i] = runStart + uint64(i)
	}
	for pos := uint64(0); pos < want; {
		id := runStart + pos
		chunkNo := id >> freelistChunkShift
		offset := id & (freelistChunkSize - 1)
		take := min(want-pos, freelistChunkSize-offset)
		t.mutateMany(chunkNo, take, func(c *stateChunk) {
			for bit := offset; bit < offset+take; bit++ {
				c.setFree(bit, false)
			}
		})
		pos += take
	}
	for _, id := range ids {
		t.allocated = append(t.allocated, allocatedPage{id, ReservationReusedData})
	}
	t.stats.ReuseAllocations += want
	return ids, true
}
