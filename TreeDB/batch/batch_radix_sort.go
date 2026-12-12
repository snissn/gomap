package batch

import (
	"bytes"
	"math"
	"slices"
	"sync"
)

const (
	batchEntryRadixMinN     = 65
	batchEntryRadixCutoff   = 24
	batchEntryRadixMaxDepth = 64
	batchEntryPoolMaxItems  = 65536
)

type batchEntrySortItem struct {
	key []byte
	idx uint32
}

type batchEntrySortScratch struct {
	items []batchEntrySortItem
	tmp   []batchEntrySortItem
	copy  []Entry
}

var batchEntrySortScratchPool = sync.Pool{
	New: func() any {
		return &batchEntrySortScratch{}
	},
}

func acquireBatchEntrySortScratch(n int) *batchEntrySortScratch {
	if n > batchEntryPoolMaxItems {
		return &batchEntrySortScratch{
			items: make([]batchEntrySortItem, n),
			tmp:   make([]batchEntrySortItem, n),
			copy:  make([]Entry, n),
		}
	}
	s := batchEntrySortScratchPool.Get().(*batchEntrySortScratch)
	if cap(s.items) < n {
		s.items = make([]batchEntrySortItem, n)
	} else {
		s.items = s.items[:n]
	}
	if cap(s.tmp) < n {
		s.tmp = make([]batchEntrySortItem, n)
	} else {
		s.tmp = s.tmp[:n]
	}
	if cap(s.copy) < n {
		s.copy = make([]Entry, n)
	} else {
		s.copy = s.copy[:n]
	}
	return s
}

func releaseBatchEntrySortScratch(s *batchEntrySortScratch) {
	if s == nil || cap(s.items) > batchEntryPoolMaxItems || cap(s.tmp) > batchEntryPoolMaxItems || cap(s.copy) > batchEntryPoolMaxItems {
		return
	}
	clear(s.items)
	clear(s.tmp)
	clear(s.copy)
	s.items = s.items[:0]
	s.tmp = s.tmp[:0]
	s.copy = s.copy[:0]
	batchEntrySortScratchPool.Put(s)
}

func compareEntryKeys(a, b Entry) int {
	return bytes.Compare(a.Key, b.Key)
}

func compareEntrySortItems(a, b batchEntrySortItem) int {
	return bytes.Compare(a.key, b.key)
}

// sortAndCompactBatchEntriesStable stably sorts entries by Key (last write wins
// for duplicate keys) and compacts duplicates in place, clearing the compacted
// tail so stale pointers are not retained.
func sortAndCompactBatchEntriesStable(entries []Entry) []Entry {
	n := len(entries)
	if n <= 1 {
		return entries
	}
	if n < batchEntryRadixMinN || uint64(n) > math.MaxUint32 {
		slices.SortStableFunc(entries, compareEntryKeys)
		out := entries[:0]
		for i := 0; i < n; i++ {
			if i+1 < n && bytes.Equal(entries[i].Key, entries[i+1].Key) {
				continue
			}
			out = append(out, entries[i])
		}
		clear(entries[len(out):n])
		return out
	}

	s := acquireBatchEntrySortScratch(n)
	defer releaseBatchEntrySortScratch(s)

	items := s.items[:n]
	for i := 0; i < n; i++ {
		items[i] = batchEntrySortItem{key: entries[i].Key, idx: uint32(i)}
	}
	msdRadixSortEntryItemsStable(items, s.tmp[:n], 0)

	src := s.copy[:n]
	copy(src, entries)

	out := entries[:0]
	for i := 0; i < n; i++ {
		if i+1 < n && bytes.Equal(items[i].key, items[i+1].key) {
			continue
		}
		out = append(out, src[items[i].idx])
	}
	clear(entries[len(out):n])
	return out
}

func msdRadixSortEntryItemsStable(items, tmp []batchEntrySortItem, depth int) {
	n := len(items)
	if n <= batchEntryRadixCutoff {
		insertionSortEntryItemsStable(items, depth)
		return
	}
	if depth >= batchEntryRadixMaxDepth {
		slices.SortStableFunc(items, compareEntrySortItems)
		return
	}

	first := items[0].key
	for depth < len(first) {
		b := first[depth]
		allSame := true
		for i := 1; i < n; i++ {
			k := items[i].key
			if depth >= len(k) || k[depth] != b {
				allSame = false
				break
			}
		}
		if !allSame {
			break
		}
		depth++
	}

	var counts [257]int // bucket 0 = len(key) <= depth; buckets 1..256 = key[depth]+1
	for i := 0; i < n; i++ {
		k := items[i].key
		if depth >= len(k) {
			counts[0]++
		} else {
			counts[int(k[depth])+1]++
		}
	}

	var offsets [257]int
	pos := 0
	for b := 0; b < 257; b++ {
		offsets[b] = pos
		pos += counts[b]
	}
	starts := offsets

	// Forward scatter preserves relative order of equal keys (stable).
	for i := 0; i < n; i++ {
		it := items[i]
		bucket := 0
		if depth < len(it.key) {
			bucket = int(it.key[depth]) + 1
		}
		dst := offsets[bucket]
		tmp[dst] = it
		offsets[bucket] = dst + 1
	}
	copy(items, tmp[:n])

	nextDepth := depth + 1
	for b := 1; b < 257; b++ {
		c := counts[b]
		if c <= 1 {
			continue
		}
		start := starts[b]
		if c <= batchEntryRadixCutoff {
			insertionSortEntryItemsStable(items[start:start+c], nextDepth)
		} else {
			msdRadixSortEntryItemsStable(items[start:start+c], tmp[start:start+c], nextDepth)
		}
	}
}

func insertionSortEntryItemsStable(items []batchEntrySortItem, prefix int) {
	for i := 1; i < len(items); i++ {
		v := items[i]
		vt := v.key
		if prefix <= len(vt) {
			vt = vt[prefix:]
		} else {
			vt = nil
		}
		j := i - 1
		for j >= 0 {
			kt := items[j].key
			if prefix <= len(kt) {
				kt = kt[prefix:]
			} else {
				kt = nil
			}
			// Strict <= preserves stability for equal keys.
			if bytes.Compare(kt, vt) <= 0 {
				break
			}
			items[j+1] = items[j]
			j--
		}
		items[j+1] = v
	}
}
