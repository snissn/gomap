package collections

import (
	"bytes"
	"slices"
)

const (
	secondaryKeyRadixCutoff   = 24
	secondaryKeyRadixMaxDepth = 64
)

// sortSecondaryByteKeysRadix sorts secondary index byte keys in lexicographical
// order using a pooled-scratch 256-way MSD radix sort with common-prefix
// skipping, falling back to insertion sort for tiny partitions and
// slices.SortFunc at deep prefix depths.
//
// Returns the scratch slice (possibly grown) for reuse by the caller.
func sortSecondaryByteKeysRadix(keys, scratch [][]byte) [][]byte {
	n := len(keys)
	if n <= 1 {
		return scratch
	}
	if n <= secondaryKeyRadixCutoff {
		insertionSortByteKeys(keys, 0)
		return scratch
	}
	if cap(scratch) < n {
		scratch = make([][]byte, n)
	} else {
		scratch = scratch[:n]
	}
	msdRadixSortByteKeys(keys, scratch, 0)
	clear(scratch)
	return scratch[:0]
}

func msdRadixSortByteKeys(keys, tmp [][]byte, depth int) {
	n := len(keys)
	if n <= secondaryKeyRadixCutoff {
		insertionSortByteKeys(keys, depth)
		return
	}
	if depth >= secondaryKeyRadixMaxDepth {
		slices.SortFunc(keys, bytes.Compare)
		return
	}

	// Skip any common prefix shared by all keys in this partition so encoded
	// type-tag bytes or shared string prefixes don't waste radix passes.
	first := keys[0]
	for depth < len(first) {
		b := first[depth]
		allSame := true
		for i := 1; i < n; i++ {
			k := keys[i]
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

	var counts [257]int // bucket 0 = len(k) <= depth; buckets 1..256 = k[depth]+1
	for i := 0; i < n; i++ {
		k := keys[i]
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

	for i := 0; i < n; i++ {
		k := keys[i]
		bucket := 0
		if depth < len(k) {
			bucket = int(k[depth]) + 1
		}
		dst := offsets[bucket]
		tmp[dst] = k
		offsets[bucket] = dst + 1
	}
	copy(keys, tmp[:n])

	nextDepth := depth + 1
	for b := 1; b < 257; b++ {
		c := counts[b]
		if c <= 1 {
			continue
		}
		start := starts[b]
		if c <= secondaryKeyRadixCutoff {
			insertionSortByteKeys(keys[start:start+c], nextDepth)
		} else {
			msdRadixSortByteKeys(keys[start:start+c], tmp[start:start+c], nextDepth)
		}
	}
}

func insertionSortByteKeys(keys [][]byte, prefix int) {
	for i := 1; i < len(keys); i++ {
		v := keys[i]
		vt := v
		if prefix <= len(vt) {
			vt = vt[prefix:]
		} else {
			vt = nil
		}
		j := i - 1
		for j >= 0 {
			kt := keys[j]
			if prefix <= len(kt) {
				kt = kt[prefix:]
			} else {
				kt = nil
			}
			if bytes.Compare(kt, vt) <= 0 {
				break
			}
			keys[j+1] = keys[j]
			j--
		}
		keys[j+1] = v
	}
}
