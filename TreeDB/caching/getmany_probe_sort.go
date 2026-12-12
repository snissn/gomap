package caching

import (
	"bytes"
	"slices"
	"sync"
)

const (
	getManyProbeScratchMaxCap = 65536
	getManyProbeRadixCutoff   = 24
	getManyProbeRadixMinN     = 65
	getManyProbeRadixMaxDepth = 64
	getManyProbeMaxShardCount = 256
)

type getManyProbeScratch struct {
	refs        []getManyProbeRef
	tmp         []getManyProbeRef
	unique      []getManyProbeRef
	groupStarts []int
	results     []rootDomainProbeResult
	backendIdx  []int
	backendKeys [][]byte
}

var getManyProbeScratchPool = sync.Pool{
	New: func() any {
		return &getManyProbeScratch{}
	},
}

func acquireGetManyProbeScratch(n int) *getManyProbeScratch {
	if n > getManyProbeScratchMaxCap {
		return &getManyProbeScratch{
			refs:        make([]getManyProbeRef, n),
			tmp:         make([]getManyProbeRef, n),
			unique:      make([]getManyProbeRef, 0, n),
			groupStarts: make([]int, 0, n),
			results:     make([]rootDomainProbeResult, n),
			backendIdx:  make([]int, 0, n),
			backendKeys: make([][]byte, 0, n),
		}
	}
	s := getManyProbeScratchPool.Get().(*getManyProbeScratch)
	if cap(s.refs) < n {
		s.refs = make([]getManyProbeRef, n)
	} else {
		s.refs = s.refs[:n]
	}
	if cap(s.tmp) < n {
		s.tmp = make([]getManyProbeRef, n)
	} else {
		s.tmp = s.tmp[:n]
	}
	if cap(s.unique) < n {
		s.unique = make([]getManyProbeRef, 0, n)
	} else {
		s.unique = s.unique[:0]
	}
	if cap(s.groupStarts) < n {
		s.groupStarts = make([]int, 0, n)
	} else {
		s.groupStarts = s.groupStarts[:0]
	}
	if cap(s.results) < n {
		s.results = make([]rootDomainProbeResult, n)
	} else {
		s.results = s.results[:n]
	}
	if cap(s.backendIdx) < n {
		s.backendIdx = make([]int, 0, n)
	} else {
		s.backendIdx = s.backendIdx[:0]
	}
	if cap(s.backendKeys) < n {
		s.backendKeys = make([][]byte, 0, n)
	} else {
		s.backendKeys = s.backendKeys[:0]
	}
	return s
}

func releaseGetManyProbeScratch(s *getManyProbeScratch, n int) {
	if s == nil || cap(s.refs) > getManyProbeScratchMaxCap || cap(s.tmp) > getManyProbeScratchMaxCap || cap(s.unique) > getManyProbeScratchMaxCap || cap(s.results) > getManyProbeScratchMaxCap || cap(s.backendKeys) > getManyProbeScratchMaxCap {
		return
	}
	if n < 0 {
		n = 0
	}
	clear(s.refs[:min(cap(s.refs), n)])
	clear(s.tmp[:min(cap(s.tmp), n)])
	clear(s.unique[:min(cap(s.unique), n)])
	clear(s.results[:min(cap(s.results), n)])
	clear(s.backendKeys[:min(cap(s.backendKeys), n)])
	s.refs = s.refs[:0]
	s.tmp = s.tmp[:0]
	s.unique = s.unique[:0]
	s.groupStarts = s.groupStarts[:0]
	s.results = s.results[:0]
	s.backendIdx = s.backendIdx[:0]
	s.backendKeys = s.backendKeys[:0]
	getManyProbeScratchPool.Put(s)
}

func compareGetManyProbeRefs(a, b getManyProbeRef) int {
	if a.shard != b.shard {
		if a.shard < b.shard {
			return -1
		}
		return 1
	}
	return bytes.Compare(a.key, b.key)
}

func compareGetManyProbeRefKeys(a, b getManyProbeRef) int {
	return bytes.Compare(a.key, b.key)
}

// sortGetManyProbeRefs sorts refs by (shard, key). When shardCount is in
// [2, 256] and len(refs) >= 32, it performs an O(N) counting-sort bucket pass
// by shard followed by per-shard key sorting (MSD radix sort for larger
// buckets, slices.SortFunc / insertion sort for small buckets).
func sortGetManyProbeRefs(refs, tmp []getManyProbeRef, shardCount int) {
	n := len(refs)
	if n <= 1 {
		return
	}
	if shardCount <= 1 {
		sortGetManyProbeRefsByKey(refs, tmp)
		return
	}
	if shardCount > getManyProbeMaxShardCount || n < 32 || len(tmp) < n {
		slices.SortFunc(refs, compareGetManyProbeRefs)
		return
	}

	var counts [getManyProbeMaxShardCount]int
	for i := 0; i < n; i++ {
		sh := refs[i].shard
		if sh < 0 || sh >= shardCount {
			slices.SortFunc(refs, compareGetManyProbeRefs)
			return
		}
		counts[sh]++
	}

	var offsets [getManyProbeMaxShardCount]int
	pos := 0
	for sh := 0; sh < shardCount; sh++ {
		offsets[sh] = pos
		pos += counts[sh]
	}
	starts := offsets

	for i := 0; i < n; i++ {
		ref := refs[i]
		dst := offsets[ref.shard]
		tmp[dst] = ref
		offsets[ref.shard] = dst + 1
	}
	copy(refs, tmp[:n])

	for sh := 0; sh < shardCount; sh++ {
		c := counts[sh]
		if c <= 1 {
			continue
		}
		start := starts[sh]
		sortGetManyProbeRefsByKey(refs[start:start+c], tmp[start:start+c])
	}
}

func sortGetManyProbeRefsByKey(refs, tmp []getManyProbeRef) {
	n := len(refs)
	if n <= 1 {
		return
	}
	if n <= getManyProbeRadixCutoff {
		insertionSortGetManyProbeRefs(refs, 0)
		return
	}
	if n < getManyProbeRadixMinN || len(tmp) < n {
		slices.SortFunc(refs, compareGetManyProbeRefKeys)
		return
	}
	msdRadixSortGetManyProbeRefs(refs, tmp[:n], 0)
}

func msdRadixSortGetManyProbeRefs(refs, tmp []getManyProbeRef, depth int) {
	n := len(refs)
	if n <= getManyProbeRadixCutoff {
		insertionSortGetManyProbeRefs(refs, depth)
		return
	}
	if depth >= getManyProbeRadixMaxDepth {
		slices.SortFunc(refs, compareGetManyProbeRefKeys)
		return
	}

	first := refs[0].key
	for depth < len(first) {
		b := first[depth]
		allSame := true
		for i := 1; i < n; i++ {
			k := refs[i].key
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

	var counts [257]int
	for i := 0; i < n; i++ {
		k := refs[i].key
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
		ref := refs[i]
		bucket := 0
		if depth < len(ref.key) {
			bucket = int(ref.key[depth]) + 1
		}
		dst := offsets[bucket]
		tmp[dst] = ref
		offsets[bucket] = dst + 1
	}
	copy(refs, tmp[:n])

	nextDepth := depth + 1
	for b := 1; b < 257; b++ {
		c := counts[b]
		if c <= 1 {
			continue
		}
		start := starts[b]
		if c <= getManyProbeRadixCutoff {
			insertionSortGetManyProbeRefs(refs[start:start+c], nextDepth)
		} else {
			msdRadixSortGetManyProbeRefs(refs[start:start+c], tmp[start:start+c], nextDepth)
		}
	}
}

func insertionSortGetManyProbeRefs(refs []getManyProbeRef, prefix int) {
	for i := 1; i < len(refs); i++ {
		v := refs[i]
		vt := v.key
		if prefix <= len(vt) {
			vt = vt[prefix:]
		} else {
			vt = nil
		}
		j := i - 1
		for j >= 0 {
			kt := refs[j].key
			if prefix <= len(kt) {
				kt = kt[prefix:]
			} else {
				kt = nil
			}
			if bytes.Compare(kt, vt) <= 0 {
				break
			}
			refs[j+1] = refs[j]
			j--
		}
		refs[j+1] = v
	}
}
