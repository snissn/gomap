package memtable

import (
	"bytes"
	"slices"
	"sync"
)

type appendOnlySortItem64 struct {
	key uint64
	idx int
}

var appendOnlySortItem64Pool sync.Pool

func getAppendOnlySortItems64(need int) (*[]appendOnlySortItem64, []appendOnlySortItem64) {
	if need <= 0 {
		return nil, nil
	}
	if need <= appendOnlyResetDropThresholdEntries {
		if v := appendOnlySortItem64Pool.Get(); v != nil {
			if ptr, ok := v.(*[]appendOnlySortItem64); ok && ptr != nil {
				s := *ptr
				if cap(s) >= need && cap(s) <= appendOnlyMaxReuseEntries(need) {
					return ptr, s[:0]
				}
			}
		}
	}
	s := make([]appendOnlySortItem64, 0, need)
	return &s, s
}

func putAppendOnlySortItems64(ptr *[]appendOnlySortItem64, items []appendOnlySortItem64) {
	if ptr == nil || cap(items) == 0 || cap(items) > appendOnlyResetDropThresholdEntries {
		return
	}
	*ptr = items[:0]
	appendOnlySortItem64Pool.Put(ptr)
}

func insertionSortAppendOnlySortItems64(items []appendOnlySortItem64) {
	for i := 1; i < len(items); i++ {
		cur := items[i]
		j := i - 1
		for j >= 0 && items[j].key > cur.key {
			items[j+1] = items[j]
			j--
		}
		items[j+1] = cur
	}
}

// sortAppendOnlySortItems64 sorts pointer-free (uint64, int) pairs in ascending
// key order using an adaptive 8-bit LSD radix sort that skips any byte position
// where all keys share the same byte value.
func sortAppendOnlySortItems64(items []appendOnlySortItem64) {
	n := len(items)
	if n <= 1 {
		return
	}
	if n <= 48 {
		insertionSortAppendOnlySortItems64(items)
		return
	}
	if n < 256 {
		slices.SortFunc(items, func(a, b appendOnlySortItem64) int {
			if a.key < b.key {
				return -1
			}
			if a.key > b.key {
				return 1
			}
			return 0
		})
		return
	}

	// Compute all 8 byte histograms in a single pass and skip constant bytes.
	var hist [8][256]int
	for i := range items {
		k := items[i].key
		hist[0][byte(k)]++
		hist[1][byte(k>>8)]++
		hist[2][byte(k>>16)]++
		hist[3][byte(k>>24)]++
		hist[4][byte(k>>32)]++
		hist[5][byte(k>>40)]++
		hist[6][byte(k>>48)]++
		hist[7][byte(k>>56)]++
	}

	scratchPtr, scratchBuf := getAppendOnlySortItems64(n)
	scratch := scratchBuf[:n]
	defer putAppendOnlySortItems64(scratchPtr, scratchBuf)

	src := items
	dst := scratch
	swapped := false
	for pass := 0; pass < 8; pass++ {
		h := &hist[pass]
		// If any single bucket contains all n elements, this byte is constant.
		shift := uint(pass * 8)
		if h[byte(src[0].key>>shift)] == n {
			continue
		}
		var off [256]int
		sum := 0
		for b := 0; b < 256; b++ {
			off[b] = sum
			sum += h[b]
		}
		for i := range src {
			item := src[i]
			b := byte(item.key >> shift)
			pos := off[b]
			off[b] = pos + 1
			dst[pos] = item
		}
		src, dst = dst, src
		swapped = !swapped
	}
	if swapped {
		copy(items, src)
	}
}

func insertionSortAppendOnlySortItems(items []appendOnlySortItem, depth int) {
	for i := 1; i < len(items); i++ {
		cur := items[i]
		j := i - 1
		for j >= 0 && compareAppendOnlyKeyFrom(items[j].key, cur.key, depth) > 0 {
			items[j+1] = items[j]
			j--
		}
		items[j+1] = cur
	}
}

func compareAppendOnlyKeyFrom(a, b []byte, depth int) int {
	if depth > 0 {
		if depth >= len(a) {
			if depth >= len(b) {
				return 0
			}
			return -1
		}
		if depth >= len(b) {
			return 1
		}
		a = a[depth:]
		b = b[depth:]
	}
	return bytes.Compare(a, b)
}

// sortAppendOnlySortItems sorts arbitrary byte keys in ascending order using
// a pooled-scratch 256-way MSD radix sort with common-prefix skipping for
// large memtables (>=256 items), falling back to insertion/pdqsort on small slices.
func sortAppendOnlySortItems(items []appendOnlySortItem) {
	n := len(items)
	if n <= 1 {
		return
	}
	if n <= 32 {
		insertionSortAppendOnlySortItems(items, 0)
		return
	}
	if n < 256 {
		slices.SortFunc(items, func(a, b appendOnlySortItem) int {
			return bytes.Compare(a.key, b.key)
		})
		return
	}
	scratchPtr, scratchBuf := getAppendOnlySortItems(n)
	scratch := scratchBuf[:n]
	defer func() {
		clear(scratch)
		putAppendOnlySortItems(scratchPtr, scratchBuf)
	}()
	msdRadixSortAppendOnlyItems(items, scratch, 0)
}

func msdRadixSortAppendOnlyItems(items, scratch []appendOnlySortItem, depth int) {
	n := len(items)
	if n <= 32 {
		insertionSortAppendOnlySortItems(items, depth)
		return
	}
	// Skip shared common prefix across this bucket (fast-paths prefixed keys).
	first := items[0].key
	for depth < len(first) {
		b0 := first[depth]
		same := true
		for i := 1; i < n; i++ {
			k := items[i].key
			if depth >= len(k) || k[depth] != b0 {
				same = false
				break
			}
		}
		if !same {
			break
		}
		depth++
	}

	// 257 buckets: 0 = key exhausted (len <= depth), 1..256 = byte value + 1.
	var counts [257]int
	for i := 0; i < n; i++ {
		k := items[i].key
		if depth >= len(k) {
			counts[0]++
		} else {
			counts[int(k[depth])+1]++
		}
	}
	var starts [257]int
	var curs [257]int
	sum := 0
	for b := 0; b < 257; b++ {
		starts[b] = sum
		curs[b] = sum
		sum += counts[b]
	}
	for i := 0; i < n; i++ {
		item := items[i]
		k := item.key
		var b int
		if depth < len(k) {
			b = int(k[depth]) + 1
		}
		pos := curs[b]
		curs[b] = pos + 1
		scratch[pos] = item
	}
	copy(items, scratch[:n])

	nextDepth := depth + 1
	for b := 1; b < 257; b++ {
		c := counts[b]
		if c <= 1 {
			continue
		}
		lo := starts[b]
		hi := lo + c
		if c <= 32 {
			insertionSortAppendOnlySortItems(items[lo:hi], nextDepth)
		} else {
			msdRadixSortAppendOnlyItems(items[lo:hi], scratch[:c], nextDepth)
		}
	}
}
