package merging

import (
	"bytes"
	"errors"
	"sync"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/page"
)

const (
	mergingIteratorMaxPooledHeapCap = 64
	mergingHeapFreeListMax          = 64
)

var (
	mergingHeapPoolMu   sync.Mutex
	mergingHeapFreeList []iteratorHeap
)

func getMergingHeap(minCap int) iteratorHeap {
	mergingHeapPoolMu.Lock()
	if n := len(mergingHeapFreeList); n > 0 {
		h := mergingHeapFreeList[n-1]
		mergingHeapFreeList[n-1] = nil
		mergingHeapFreeList = mergingHeapFreeList[:n-1]
		mergingHeapPoolMu.Unlock()
		if cap(h) >= minCap {
			return h[:0]
		}
		// Keep the smaller buffer out of the way; allocate a larger one below.
	} else {
		mergingHeapPoolMu.Unlock()
	}
	if minCap < 8 {
		minCap = 8
	}
	return make(iteratorHeap, 0, minCap)
}

func putMergingHeap(h iteratorHeap) {
	if cap(h) == 0 || cap(h) > mergingIteratorMaxPooledHeapCap {
		return
	}
	full := h[:cap(h)]
	clear(full)
	h = full[:0]
	mergingHeapPoolMu.Lock()
	if len(mergingHeapFreeList) < mergingHeapFreeListMax {
		mergingHeapFreeList = append(mergingHeapFreeList, h)
	}
	mergingHeapPoolMu.Unlock()
}

// Iterator represents a generic iterator that yields key-value pairs.
// Key/Value are views, valid until the next Next()/Close().
type Iterator interface {
	Next()
	Seek(key []byte)
	Valid() bool
	Key() []byte
	Value() []byte
	KeyCopy(dst []byte) []byte
	ValueCopy(dst []byte) []byte
	Close() error
	Error() error
	Domain() (start, end []byte)
}

// ForwardSeeker optionally reuses aligned forward source positions. Callers
// still get ordinary Seek semantics; unsupported or unsafe states fall back.
type ForwardSeeker interface {
	SeekForward(key []byte)
}

// A source-private head operation combines eligibility, movement and the
// resulting borrowed key under the source's existing synchronization.
type forwardHeadSeeker interface {
	SeekForwardHead(key []byte) (head []byte, valid bool, err error)
}

func iteratorHead(iter iterator.UnsafeIterator) (key []byte, valid bool) {
	valid = iter.Valid()
	if valid {
		key = iter.UnsafeKey()
	}
	return key, valid
}

func seekForwardHead(iter iterator.UnsafeIterator, key []byte) ([]byte, bool, error) {
	if source, ok := iter.(forwardHeadSeeker); ok {
		return source.SeekForwardHead(key)
	}
	iter.Seek(key)
	if err := iter.Error(); err != nil {
		return nil, false, err
	}
	head, valid := iteratorHead(iter)
	return head, valid, nil
}

// IteratorSource wraps an internal UnsafeIterator with a priority level.
type IteratorSource struct {
	Iter     iterator.UnsafeIterator
	Priority int
}

func joinIteratorError(current, next error) error {
	if next == nil {
		return current
	}
	if current == nil {
		return next
	}
	return errors.Join(current, next)
}

func twoIteratorErrors(first, second iterator.UnsafeIterator) error {
	var err error
	if first != nil {
		err = joinIteratorError(err, first.Error())
	}
	if second != nil {
		err = joinIteratorError(err, second.Error())
	}
	return err
}

func sourceIteratorErrors(sources []IteratorSource) error {
	var err error
	for _, src := range sources {
		if src.Iter != nil {
			err = joinIteratorError(err, src.Iter.Error())
		}
	}
	return err
}

// heapItem is an internal wrapper for the min-heap.
type heapItem struct {
	iter     iterator.UnsafeIterator
	priority int
	key      []byte // Cached Key from iter.UnsafeKey()
}

type iteratorHeap []heapItem

func (h iteratorHeap) Len() int { return len(h) }

func (h iteratorHeap) Less(i, j int) bool {
	// 1. Primary sort key: Key (lexicographical)
	cmp := bytes.Compare(h[i].key, h[j].key)
	if cmp != 0 {
		return cmp < 0
	}
	// 2. Secondary sort key: Priority (Lower is better/newer)
	// We want the newest version (lowest priority number) to come first
	// so we can deduplicate.
	return h[i].priority < h[j].priority
}

func (h iteratorHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
}

func (h *iteratorHeap) push(x heapItem) {
	*h = append(*h, x)
	h.up(len(*h) - 1)
}

func (h *iteratorHeap) pop() heapItem {
	old := *h
	n := len(old)
	if n == 0 {
		return heapItem{}
	}
	old.Swap(0, n-1)
	h.down(0, n-1)
	x := old[n-1]
	*h = old[:n-1]
	return x
}

func (h iteratorHeap) peek() *heapItem {
	if len(h) == 0 {
		return nil
	}
	return &h[0]
}

func (h *iteratorHeap) up(j int) {
	for {
		i := (j - 1) / 2 // parent
		if i == j || !h.Less(j, i) {
			break
		}
		h.Swap(i, j)
		j = i
	}
}

func (h *iteratorHeap) down(i0, n int) bool {
	i := i0
	for {
		j1 := 2*i + 1
		if j1 >= n || j1 < 0 {
			break
		}
		j := j1 // left child
		if j2 := j1 + 1; j2 < n && h.Less(j2, j1) {
			j = j2 // right child
		}
		if !h.Less(j, i) {
			break
		}
		h.Swap(i, j)
		i = j
	}
	return i > i0
}

// MergingIterator merges multiple sorted iterators.
type MergingIterator struct {
	sources        []IteratorSource
	h              iteratorHeap
	cur            heapItem
	hasCur         bool
	valid          bool
	forwardAligned bool
	pooledHeap     bool
	closed         bool
	err            error
	start          []byte
	end            []byte
}

// ForwardAllocationSizes describes the raw retained wrapper and heap sizes of
// NewMergingIteratorWithFixedHeap. Callers round each allocation independently
// and admit them before constructing source iterators.
func ForwardAllocationSizes(sourceCount int) (wrapper, heap uint64) {
	if sourceCount == 1 {
		return uint64(unsafe.Sizeof(SingleSourceMerger{})), 0
	}
	if sourceCount == 2 {
		return uint64(unsafe.Sizeof(TwoWayMerger{})), 0
	}
	return uint64(unsafe.Sizeof(MergingIterator{})), uint64(sourceCount) * uint64(unsafe.Sizeof(heapItem{}))
}

// NewMergingIteratorWithFixedHeap allocates a source-bounded heap only when
// arbitration needs it. Seek reuses that storage; no geometric growth arrays
// need separate ownership.
func NewMergingIteratorWithFixedHeap(sources []IteratorSource, start, end []byte) Iterator {
	if len(sources) == 1 {
		return newSingleSourceMerger(sources, start, end)
	}
	if len(sources) == 2 {
		return NewTwoWayMerger(sources[0].Iter, sources[1].Iter, start, end)
	}
	mi := &MergingIterator{sources: sources, h: make(iteratorHeap, 0, len(sources)), start: start, end: end}
	mi.rebuildHeap()
	mi.advance()
	return mi
}

func NewMergingIterator(sources []IteratorSource, start, end []byte) Iterator {
	if len(sources) == 1 {
		return newSingleSourceMerger(sources, start, end)
	}
	// Optimization for the common two-source case
	if len(sources) == 2 {
		// Assume sources[0] has higher priority (lower number)
		return NewTwoWayMerger(sources[0].Iter, sources[1].Iter, start, end)
	}

	mi := &MergingIterator{
		sources:    sources,
		h:          getMergingHeap(len(sources)),
		pooledHeap: true,
		start:      start,
		end:        end,
	}
	mi.rebuildHeap()
	mi.advance()
	return mi
}

func (mi *MergingIterator) rebuildHeap() {
	mi.h = mi.h[:0]
	for _, src := range mi.sources {
		if src.Iter.Valid() {
			mi.h = append(mi.h, heapItem{
				iter:     src.Iter,
				priority: src.Priority,
				key:      src.Iter.UnsafeKey(),
			})
		}
	}
	for i := len(mi.h)/2 - 1; i >= 0; i-- {
		(&mi.h).down(i, len(mi.h))
	}
}

// Seek positions the iterator at the first visible key greater than or equal
// to key, restricted to the iterator's original [start, end) domain.
func (mi *MergingIterator) Seek(key []byte) {
	mi.forwardAligned = false
	mi.err = nil
	mi.hasCur = false
	mi.valid = false
	if mi.start != nil && (key == nil || bytes.Compare(key, mi.start) < 0) {
		key = mi.start
	}
	for _, src := range mi.sources {
		src.Iter.Seek(key)
	}
	mi.err = sourceIteratorErrors(mi.sources)
	if mi.err != nil {
		mi.h = mi.h[:0]
		return
	}
	mi.rebuildHeap()
	mi.advance()
	mi.forwardAligned = mi.err == nil
}

// SeekForward retains an already-ahead source only after a complete Seek has
// aligned every original child. Constructor positions alone prove nothing.
func (mi *MergingIterator) SeekForward(key []byte) {
	if !mi.forwardAligned || !mi.valid || mi.err != nil || bytes.Compare(key, mi.cur.key) <= 0 || sourceIteratorErrors(mi.sources) != nil {
		mi.Seek(key)
		return
	}
	mi.hasCur, mi.valid = false, false
	mi.h = mi.h[:0]
	for _, src := range mi.sources {
		head, valid, err := seekForwardHead(src.Iter, key)
		mi.err = joinIteratorError(mi.err, err)
		if valid {
			mi.h = append(mi.h, heapItem{iter: src.Iter, priority: src.Priority, key: head})
		}
	}
	if mi.err != nil {
		mi.h = mi.h[:0]
		mi.forwardAligned = false
		return
	}
	for i := len(mi.h)/2 - 1; i >= 0; i-- {
		mi.h.down(i, len(mi.h))
	}
	mi.advance()
}

func (mi *MergingIterator) Next() {
	if !mi.valid {
		panic("merging iterator invalid")
	}
	if mi.err != nil {
		mi.valid = false
		return
	}

	if !mi.hasCur {
		mi.advance()
		return
	}

	cur := mi.cur
	mi.hasCur = false
	cur.iter.Next()
	if mi.captureIteratorError(cur.iter) {
		return
	}
	if !cur.iter.Valid() {
		mi.advance()
		return
	}
	cur.key = cur.iter.UnsafeKey()
	if len(mi.h) == 0 {
		mi.advanceWithTop(cur)
		return
	}
	cmp := bytes.Compare(cur.key, mi.h[0].key)
	if cmp < 0 {
		if mi.end != nil && bytes.Compare(cur.key, mi.end) >= 0 {
			mi.h.push(cur)
			mi.valid = false
			return
		}
		if !cur.iter.IsDeleted() {
			mi.cur = cur
			mi.hasCur = true
			mi.valid = true
			return
		}
		mi.advanceWithTop(cur)
		return
	}
	if cmp == 0 && cur.priority < mi.h[0].priority {
		mi.advanceWithTop(cur)
		return
	}
	top := mi.h[0]
	mi.h[0] = cur
	mi.h.down(0, len(mi.h))
	mi.advanceWithTop(top)
}

func (mi *MergingIterator) advance() {
	mi.valid = false
	mi.hasCur = false
	if len(mi.h) == 0 {
		return
	}
	mi.advanceWithTop(mi.h.pop())
}

func (mi *MergingIterator) advanceWithTop(top heapItem) {
	mi.valid = false
	mi.hasCur = false

	for {
		currentKey := top.key

		if mi.end != nil && bytes.Compare(currentKey, mi.end) >= 0 {
			// Preserve the source position; Seek may reactivate it later.
			mi.h.push(top)
			return
		}

		// Consume shadows (same key, lower precedence).
		for len(mi.h) > 0 && bytes.Equal(mi.h[0].key, currentKey) {
			shadowIter := mi.h[0].iter
			shadowIter.Next()
			if mi.captureIteratorError(shadowIter) {
				return
			}
			if shadowIter.Valid() {
				mi.h[0].key = shadowIter.UnsafeKey()
				mi.h.down(0, len(mi.h))
			} else {
				_ = mi.h.pop()
			}
		}

		// If tombstone, advance winner and continue.
		if top.iter.IsDeleted() {
			top.iter.Next()
			if mi.captureIteratorError(top.iter) {
				return
			}
			if top.iter.Valid() {
				top.key = top.iter.UnsafeKey()
				if len(mi.h) == 0 {
					continue
				}
				cmp := bytes.Compare(top.key, mi.h[0].key)
				if cmp < 0 || (cmp == 0 && top.priority < mi.h[0].priority) {
					continue
				}
				nextTop := mi.h[0]
				mi.h[0] = top
				mi.h.down(0, len(mi.h))
				top = nextTop
				continue
			}
			if len(mi.h) == 0 {
				return
			}
			top = mi.h.pop()
			continue
		}

		// Found current item. Keep the winner positioned here; Value() loads lazily.
		mi.cur = top
		mi.hasCur = true
		mi.valid = true
		return
	}
}

func (mi *MergingIterator) captureIteratorError(iter iterator.UnsafeIterator) bool {
	if iter == nil {
		return false
	}
	err := iter.Error()
	if err == nil {
		return false
	}
	mi.err = joinIteratorError(mi.err, err)
	mi.cur = heapItem{}
	mi.hasCur = false
	mi.valid = false
	return true
}

func (mi *MergingIterator) Valid() bool {
	return mi.valid
}

func (mi *MergingIterator) Key() []byte {
	if !mi.valid {
		panic("merging iterator invalid")
	}
	return mi.cur.key
}

func (mi *MergingIterator) Value() []byte {
	if !mi.valid {
		panic("merging iterator invalid")
	}
	if !mi.hasCur {
		return nil
	}
	value := mi.cur.iter.UnsafeValue()
	if err := mi.cur.iter.Error(); err != nil {
		mi.err = err
	}
	return value
}

func (mi *MergingIterator) UnsafeEntryWithRevision() ([]byte, page.ValuePtr, byte, page.EntryRevision) {
	if !mi.valid || !mi.hasCur {
		return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision
	}
	value, ptr, flags, revision := iterator.UnsafeEntryWithRevision(mi.cur.iter)
	if err := mi.cur.iter.Error(); err != nil {
		mi.err = err
	}
	return value, ptr, flags, revision
}

func (mi *MergingIterator) KeyCopy(dst []byte) []byte {
	if !mi.valid {
		panic("merging iterator invalid")
	}
	return append(dst[:0], mi.Key()...)
}

func (mi *MergingIterator) ValueCopy(dst []byte) []byte {
	if !mi.valid {
		panic("merging iterator invalid")
	}
	return append(dst[:0], mi.Value()...)
}

func (mi *MergingIterator) Error() error {
	if mi.err != nil {
		return mi.err
	}
	if mi.hasCur {
		return mi.cur.iter.Error()
	}
	return mi.err
}

func (mi *MergingIterator) Close() error {
	if mi == nil || mi.closed {
		return nil
	}
	mi.closed = true
	var firstErr error
	for _, src := range mi.sources {
		if src.Iter != nil {
			if err := src.Iter.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	if mi.pooledHeap {
		h := mi.h
		mi.pooledHeap = false
		mi.h = nil
		putMergingHeap(h)
	} else {
		mi.h = nil
	}
	mi.sources = nil
	mi.cur = heapItem{}
	mi.hasCur = false
	mi.valid = false
	return firstErr
}

func (mi *MergingIterator) Domain() (start, end []byte) {
	return mi.start, mi.end
}
