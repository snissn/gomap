package memtable

import (
	"math"
	"math/bits"
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"

	btree "github.com/snissn/gomap/TreeDB/internal/cowbtree"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
)

// Bounded tiered sorted-run front buffer for raw (non-ordered) COWWriter /
// COWRoot bulk non-delete sorted batches.
//
// Large sorted non-delete batches (>= cowBulkMinBatchEntries) arriving on an
// already-populated B-tree (>= cowBulkMinTreeEntries) append as an immutable
// sorted run instead of path-copying hundreds of shared degree-32 B-tree
// leaves. Base-cowBulkTierFanout geometric compaction keeps the number of runs
// O(log_8 N) (bounded by cowBulkMaxRuns) and total historical slice overhead
// small enough that bulk loads avoid mid-load rollovers and warm leaf merges.
//
// Precedence order across all layers:
//
//	L0 (delta) > L1 (l1) > bulk.runs[len-1] > ... > bulk.runs[0] > tree
const (
	cowBulkMinBatchEntries = 64
	cowBulkMinTreeEntries  = 512
	cowBulkTierFanout      = 8
	cowBulkMaxRuns         = 24
)

type cowBulkRun struct {
	minKey    string
	maxKey    string
	entries   []cowDeltaEntry
	tier      uint8
	rawInline bool // when true, entries[i].value stores raw FlagInline payload bytes with Ptr=={}, Revision==0
}

// COWPrebuiltBulk holds an off-gate pre-encoded sorted non-delete bulk run
// ready to be adopted in O(1) by COWWriter.prepare without allocating arenas
// or copying payloads inside the serialized writer lock.
type COWPrebuiltBulk struct {
	entries       []cowDeltaEntry
	minKey        string
	maxKey        string
	payloadCharge uint64
	sliceCharge   uint64
	logicalDelta  cowLogicalDelta
	consumed      atomic.Bool
	rawInline     bool
}

// RawInline reports whether the prebuilt bulk run borrows caller-owned inline
// payload slices without a separate valArena copy.
func (b *COWPrebuiltBulk) RawInline() bool {
	return b != nil && b.rawInline
}

// MeasureCOWPrebuiltBulk validates that entries is eligible for bulk-run
// prebuilding and returns the exact payload and slice allocation charges.
func MeasureCOWPrebuiltBulk(entries []COWMutation) (payloadCharge, sliceCharge uint64, ok bool) {
	if len(entries) < cowBulkMinBatchEntries || !cowEntriesStrictlySortedNonDelete(entries) {
		return 0, 0, false
	}
	var perKeyAdmitted, perValAdmitted, totalKeyBytes, totalValBytes uint64
	add := func(dst *uint64, n uint64) bool { v, ok := cowAdd(*dst, n); *dst = v; return ok }
	for _, e := range entries {
		valueSize, vok := cowValueSize(len(e.Value))
		if !vok {
			return 0, 0, false
		}
		kLen := uint64(len(e.Key))
		if !add(&totalKeyBytes, kLen) || !add(&perKeyAdmitted, cowAllocation(kLen)) {
			return 0, 0, false
		}
		if _, isConst := cowIsEmptyConstantValue(e); !isConst {
			vLen := uint64(valueSize)
			if !add(&totalValBytes, vLen) || !add(&perValAdmitted, cowAllocation(vLen)) {
				return 0, 0, false
			}
		}
	}
	keyPayload := perKeyAdmitted
	valPayload := perValAdmitted
	if bytesToStringZeroCopy {
		if totalValBytes > 0 {
			if vc := cowAllocation(totalValBytes); vc < valPayload {
				valPayload = vc
			}
		}
		if totalKeyBytes > 0 {
			if kc := cowAllocation(totalKeyBytes); kc < keyPayload {
				keyPayload = kc
			}
		}
	}
	payload, pok := cowAdd(keyPayload, valPayload)
	if !pok {
		return 0, 0, false
	}
	return payload, cowDeltaCharge(len(entries)), true
}

// BuildCOWPrebuiltBulk encodes entries into immutable arenas off-gate so
// COWWriter.prepare can adopt the sorted run without per-entry copies under
// the writer lock. Callers must first admit payloadCharge + sliceCharge from
// MeasureCOWPrebuiltBulk.
func BuildCOWPrebuiltBulk(entries []COWMutation, payloadCharge uint64) *COWPrebuiltBulk {
	if len(entries) == 0 {
		return nil
	}
	mid := len(entries) / 2
	var totalKeyBytes, totalValBytes, perValAdmitted, perKeyAdmitted uint64
	var midKeyOff, midValOff uint64
	for i, e := range entries {
		if i == mid {
			midKeyOff = totalKeyBytes
			midValOff = totalValBytes
		}
		kLen := uint64(len(e.Key))
		totalKeyBytes += kLen
		perKeyAdmitted += cowAllocation(kLen)
		if _, isConst := cowIsEmptyConstantValue(e); !isConst {
			vSize := uint64(cowValueMetadataBytes + len(e.Value))
			totalValBytes += vSize
			perValAdmitted += cowAllocation(vSize)
		}
	}
	var valArena, keyArena []byte
	if bytesToStringZeroCopy {
		valSide := perValAdmitted
		if totalValBytes > 0 {
			valCharge := cowAllocation(totalValBytes)
			if valCharge <= perValAdmitted && valCharge <= payloadCharge {
				valArena = make([]byte, totalValBytes)
				valSide = valCharge
			}
		}
		if totalKeyBytes > 0 && valSide < payloadCharge {
			keyCharge := cowAllocation(totalKeyBytes)
			if keyCharge <= perKeyAdmitted && keyCharge <= payloadCharge-valSide {
				keyArena = make([]byte, totalKeyBytes)
			}
		}
	}
	runEntries := make([]cowDeltaEntry, len(entries))
	encodeRange := func(lo, hi, kOff, vOff int) cowLogicalDelta {
		var delta cowLogicalDelta
		for i := lo; i < hi; i++ {
			e := entries[i]
			var ownedKey string
			if keyArena != nil && len(e.Key) > 0 {
				dst := keyArena[kOff : kOff+len(e.Key)]
				copy(dst, e.Key)
				kOff += len(e.Key)
				ownedKey = bytesToStringNoCopy(dst)
			} else {
				ownedKey = string(e.Key)
			}
			var val cowValue
			if valArena != nil {
				val, vOff = cowEncodeValueInto(valArena, vOff, e)
			} else {
				val = cowEncodeValue(e)
			}
			runEntries[i] = cowDeltaEntry{key: ownedKey, value: val}
			delta.replace(len(e.Key), val, "")
		}
		return delta
	}
	var logicalDelta cowLogicalDelta
	if len(entries) >= 512 && totalValBytes >= 512<<10 && valArena != nil && runtime.GOMAXPROCS(0) > 1 {
		var rightDelta cowLogicalDelta
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			rightDelta = encodeRange(mid, len(entries), int(midKeyOff), int(midValOff))
		}()
		logicalDelta = encodeRange(0, mid, 0, 0)
		wg.Wait()
		if logicalDelta.overflow || rightDelta.overflow || (rightDelta.bytes > 0 && logicalDelta.bytes > math.MaxInt64-rightDelta.bytes) || (rightDelta.bytes < 0 && logicalDelta.bytes < math.MinInt64-rightDelta.bytes) {
			logicalDelta.overflow = true
		} else {
			logicalDelta.bytes += rightDelta.bytes
		}
	} else {
		logicalDelta = encodeRange(0, len(entries), 0, 0)
	}
	return &COWPrebuiltBulk{
		entries:       runEntries,
		minKey:        runEntries[0].key,
		maxKey:        runEntries[len(runEntries)-1].key,
		payloadCharge: payloadCharge,
		sliceCharge:   cowDeltaCharge(len(entries)),
		logicalDelta:  logicalDelta,
	}
}

// BuildCOWPrebuiltBulkOwnedValues builds a zero-copy rawInline COWPrebuiltBulk
// when the caller transfers immutable ownership of every entry's Value backing
// buffer (such as a detached wire request body) and every entry is a plain
// inline value (FlagInline, zero ValuePtr, zero Revision). It avoids allocating
// and copying valArena while retaining the exact payloadCharge budget bound.
// Falls back to BuildCOWPrebuiltBulk when any entry requires metadata or zero-copy
// string aliasing is disabled.
// ownedBackingBytes, when > 0, is the full capacity of the shared backing
// buffer (e.g., wire request body) that rawInline aliases would keep alive.
// Zero-copy adoption proceeds only when cowAllocation(ownedBackingBytes) fits
// within the value portion of payloadCharge; oversized/reused buffers fall back
// to BuildCOWPrebuiltBulk so retained memory never exceeds COW budget admission.
func BuildCOWPrebuiltBulkOwnedValues(entries []COWMutation, payloadCharge, ownedBackingBytes uint64) *COWPrebuiltBulk {
	if len(entries) == 0 {
		return nil
	}
	if !bytesToStringZeroCopy {
		return BuildCOWPrebuiltBulk(entries, payloadCharge)
	}
	var totalKeyBytes, perKeyAdmitted uint64
	for i := range entries {
		e := entries[i]
		if e.Flags != node.FlagInline || e.Ptr != (page.ValuePtr{}) || e.Revision != 0 {
			return BuildCOWPrebuiltBulk(entries, payloadCharge)
		}
		kLen := uint64(len(e.Key))
		totalKeyBytes += kLen
		perKeyAdmitted += cowAllocation(kLen)
	}
	keySide := perKeyAdmitted
	useKeyArena := false
	if totalKeyBytes > 0 {
		keyCharge := cowAllocation(totalKeyBytes)
		if keyCharge <= perKeyAdmitted && keyCharge <= payloadCharge {
			keySide = keyCharge
			useKeyArena = true
		}
	}
	if ownedBackingBytes > 0 {
		backingCharge := cowAllocation(ownedBackingBytes)
		if keySide > payloadCharge || backingCharge > payloadCharge-keySide {
			return BuildCOWPrebuiltBulk(entries, payloadCharge)
		}
	}
	var keyArena []byte
	if useKeyArena {
		keyArena = make([]byte, totalKeyBytes)
	}
	runEntries := make([]cowDeltaEntry, len(entries))
	keyOff := 0
	var logicalDelta cowLogicalDelta
	for i := range entries {
		e := entries[i]
		var ownedKey string
		if keyArena != nil && len(e.Key) > 0 {
			dst := keyArena[keyOff : keyOff+len(e.Key)]
			copy(dst, e.Key)
			keyOff += len(e.Key)
			ownedKey = bytesToStringNoCopy(dst)
		} else {
			ownedKey = string(e.Key)
		}
		var rawVal cowValue
		if len(e.Value) > 0 {
			rawVal = cowValue(bytesToStringNoCopy(e.Value))
		}
		runEntries[i] = cowDeltaEntry{key: ownedKey, value: rawVal}
		logicalDelta.replaceWithRaw(len(e.Key), rawVal, true, true, "", false, false)
	}
	return &COWPrebuiltBulk{
		entries:       runEntries,
		minKey:        runEntries[0].key,
		maxKey:        runEntries[len(runEntries)-1].key,
		payloadCharge: payloadCharge,
		sliceCharge:   cowDeltaCharge(len(entries)),
		logicalDelta:  logicalDelta,
		rawInline:     true,
	}
}

func cowBulkEntriesRawInlineNormalizeCharge(entries []cowDeltaEntry) (uint64, bool) {
	var total uint64
	for _, de := range entries {
		if len(de.value) == 0 {
			continue
		}
		vSize, ok := cowValueSize(len(de.value))
		if !ok {
			return 0, false
		}
		next, ok := cowAdd(total, cowAllocation(uint64(vSize)))
		if !ok {
			return 0, false
		}
		total = next
	}
	return total, true
}

func cowBulkRunsRawInlineNormalizeCharge(runs []cowBulkRun) (uint64, bool) {
	var total uint64
	for i := range runs {
		if !runs[i].rawInline {
			continue
		}
		runCharge, ok := cowBulkEntriesRawInlineNormalizeCharge(runs[i].entries)
		if !ok {
			return 0, false
		}
		next, ok := cowAdd(total, runCharge)
		if !ok {
			return 0, false
		}
		total = next
	}
	return total, true
}

type cowBulkRuns struct {
	runs   []cowBulkRun // oldest (runs[0]) to newest (runs[len-1]), tiers non-increasing
	count  int          // sum of len(run.entries) across all runs
	minKey string
	maxKey string
}

type cowBulkAppendPlan struct {
	mergeStart  int
	mergeMaxLen int
	outRuns     int
	outTier     uint8
	compact     bool
	nodeCharge  uint64
}

func cowBulkRunsHeaderCharge(numRuns int) uint64 {
	return cowAllocation(uint64(unsafe.Sizeof(cowBulkRuns{}))) +
		cowAllocation(uint64(numRuns)*uint64(unsafe.Sizeof(cowBulkRun{})))
}

func (b *cowBulkRuns) len() int {
	if b == nil {
		return 0
	}
	return b.count
}

func (b *cowBulkRuns) get(key []byte) (cowDeltaEntry, bool, bool) {
	if b == nil || len(b.runs) == 0 {
		return cowDeltaEntry{}, false, false
	}
	if cowKeyCompare(b.maxKey, key) < 0 || cowKeyCompare(b.minKey, key) > 0 {
		return cowDeltaEntry{}, false, false
	}
	for i := len(b.runs) - 1; i >= 0; i-- {
		run := &b.runs[i]
		if cowKeyCompare(run.maxKey, key) < 0 || cowKeyCompare(run.minKey, key) > 0 {
			continue
		}
		if idx, ok := cowDeltaFind(run.entries, key); ok {
			return run.entries[idx], run.rawInline, true
		}
	}
	return cowDeltaEntry{}, false, false
}

func (b *cowBulkRuns) getRecord(key []byte) (COWRecord, bool) {
	e, rawInline, ok := b.get(key)
	if !ok {
		return COWRecord{}, false
	}
	if rawInline {
		return cowRawInlineRecord(e.key, e.value), true
	}
	return e.value.record(e.key), true
}

func (b *cowBulkRuns) hasKey(key []byte) bool {
	_, _, ok := b.get(key)
	return ok
}

// cowBulkPlanAppend plans appending a sorted non-delete batch of batchLen
// entries to old, computing cascading base-8 geometric compaction and exact
// structural allocation charge without allocating.
func cowBulkPlanAppend(old *cowBulkRuns, batchLen int) (cowBulkAppendPlan, bool) {
	if batchLen <= 0 {
		return cowBulkAppendPlan{}, false
	}
	var oldRuns []cowBulkRun
	if old != nil {
		oldRuns = old.runs
	}
	tier := uint8(0)
	mergeStart := len(oldRuns)
	mergeMaxLen := batchLen
	maxInt := int(^uint(0) >> 1)
	for {
		same := 0
		for mergeStart-same > 0 && oldRuns[mergeStart-same-1].tier == tier {
			same++
		}
		if same+1 < cowBulkTierFanout {
			break
		}
		for i := mergeStart - same; i < mergeStart; i++ {
			n := len(oldRuns[i].entries)
			if n > maxInt-mergeMaxLen {
				return cowBulkAppendPlan{}, false
			}
			mergeMaxLen += n
		}
		mergeStart -= same
		tier++
	}
	outRuns := mergeStart + 1
	if outRuns > cowBulkMaxRuns {
		return cowBulkAppendPlan{}, false
	}
	header := cowBulkRunsHeaderCharge(outRuns)
	sliceBytes := cowDeltaCharge(mergeMaxLen)
	nodeCharge, ok := cowAdd(header, sliceBytes)
	if !ok {
		return cowBulkAppendPlan{}, false
	}
	return cowBulkAppendPlan{
		mergeStart:  mergeStart,
		mergeMaxLen: mergeMaxLen,
		outRuns:     outRuns,
		outTier:     tier,
		compact:     mergeStart < len(oldRuns),
		nodeCharge:  nodeCharge,
	}, true
}

// cowBulkAdvanceFind advances pos in sorted entries to the first index >= key
// using exponential galloping search followed by binary search. Zero-alloc.
func cowBulkAdvanceFind(entries []cowDeltaEntry, pos int, key []byte) (int, bool) {
	n := len(entries)
	if pos >= n {
		return n, false
	}
	c := cowKeyCompare(entries[pos].key, key)
	if c >= 0 {
		return pos, c == 0
	}
	step := 1
	lo := pos + 1
	hi := lo + step
	for hi < n && cowKeyCompare(entries[hi].key, key) < 0 {
		lo = hi + 1
		step <<= 1
		hi = lo + step
	}
	if hi > n {
		hi = n
	}
	for lo < hi {
		mid := lo + (hi-lo)/2
		if cowKeyCompare(entries[mid].key, key) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < n && cowKeyCompare(entries[lo].key, key) == 0 {
		return lo, true
	}
	return lo, false
}

// cowBulkBuildAppend materializes the planned sorted-run append (and optional
// cascading geometric compaction), returning the immutable successor *cowBulkRuns,
// exact count of brand-new distinct keys added, exact cowLogicalDelta, and
// exact structural allocation charge (equal to plan.nodeCharge).
func cowBulkBuildAppend(
	private *btree.Map[string, cowValue],
	privateMaxKey string,
	hasPrivateMax bool,
	old *cowBulkRuns,
	entries []COWMutation,
	plan cowBulkAppendPlan,
	admittedPayload uint64,
	knownBrandNewKeys bool,
	prebuilt *COWPrebuiltBulk,
) (*cowBulkRuns, int, cowLogicalDelta, uint64) {
	if prebuilt != nil && (len(prebuilt.entries) != len(entries) || !prebuilt.consumed.CompareAndSwap(false, true)) {
		prebuilt = nil
	}
	var valArena, keyArena []byte
	valOff := 0
	keyOff := 0
	if prebuilt == nil {
		var totalKeyBytes, totalValBytes, perValAdmitted, perKeyAdmitted uint64
		for _, e := range entries {
			kLen := uint64(len(e.Key))
			totalKeyBytes += kLen
			perKeyAdmitted += cowAllocation(kLen)
			if _, isConst := cowIsEmptyConstantValue(e); !isConst {
				vSize := uint64(cowValueMetadataBytes + len(e.Value))
				totalValBytes += vSize
				perValAdmitted += cowAllocation(vSize)
			}
		}
		if bytesToStringZeroCopy {
			valSide := perValAdmitted
			if totalValBytes > 0 {
				valCharge := cowAllocation(totalValBytes)
				if valCharge <= perValAdmitted && valCharge <= admittedPayload {
					valArena = make([]byte, totalValBytes)
					valSide = valCharge
				}
			}
			if totalKeyBytes > 0 && valSide < admittedPayload {
				keyCharge := cowAllocation(totalKeyBytes)
				if keyCharge <= perKeyAdmitted && keyCharge <= admittedPayload-valSide {
					keyArena = make([]byte, totalKeyBytes)
				}
			}
		}
	}
	encodeEntry := func(e COWMutation) cowDeltaEntry {
		var ownedKey string
		if keyArena != nil && len(e.Key) > 0 {
			dst := keyArena[keyOff : keyOff+len(e.Key)]
			copy(dst, e.Key)
			keyOff += len(e.Key)
			ownedKey = bytesToStringNoCopy(dst)
		} else {
			ownedKey = string(e.Key)
		}
		var val cowValue
		if valArena != nil {
			val, valOff = cowEncodeValueInto(valArena, valOff, e)
		} else {
			val = cowEncodeValue(e)
		}
		return cowDeltaEntry{key: ownedKey, value: val}
	}

	var oldRuns []cowBulkRun
	if old != nil {
		oldRuns = old.runs
	}
	disjointStrictlyGreater := knownBrandNewKeys ||
		((!hasPrivateMax || cowKeyCompare(privateMaxKey, entries[0].Key) < 0) &&
			(old == nil || cowKeyCompare(old.maxKey, entries[0].Key) < 0))

	// Pre-filter older runs outside the compacted tail (or all old runs when not
	// compacting) that overlap [entries[0].Key, entries[last].Key].
	probeLimit := len(oldRuns)
	if plan.compact {
		probeLimit = plan.mergeStart
	}
	var probePos [cowBulkMaxRuns]int
	var probeActive [cowBulkMaxRuns]bool
	firstKey := entries[0].Key
	lastKey := entries[len(entries)-1].Key
	if !disjointStrictlyGreater {
		for r := 0; r < probeLimit; r++ {
			run := &oldRuns[r]
			if cowKeyCompare(run.maxKey, firstKey) >= 0 && cowKeyCompare(run.minKey, lastKey) <= 0 {
				probeActive[r] = true
			}
		}
	}
	checkPrivate := !disjointStrictlyGreater && private.Len() > 0 &&
		(!hasPrivateMax || cowKeyCompare(privateMaxKey, firstKey) >= 0)

	lookupOlderPrev := func(key []byte) (cowValue, bool, bool) {
		if disjointStrictlyGreater {
			return "", false, false
		}
		for r := probeLimit - 1; r >= 0; r-- {
			if !probeActive[r] {
				continue
			}
			nextPos, found := cowBulkAdvanceFind(oldRuns[r].entries, probePos[r], key)
			probePos[r] = nextPos
			if found {
				return oldRuns[r].entries[nextPos].value, oldRuns[r].rawInline, true
			}
		}
		if checkPrivate && (!hasPrivateMax || cowKeyCompare(privateMaxKey, key) >= 0) {
			if _, tv, found := btree.GetEntryBytes(private, key); found {
				return tv, false, true
			}
		}
		return "", false, false
	}

	var added int
	var logicalDelta cowLogicalDelta
	var builtRun cowBulkRun

	if !plan.compact {
		if prebuilt != nil {
			if disjointStrictlyGreater {
				added = len(prebuilt.entries)
				logicalDelta = prebuilt.logicalDelta
			} else {
				for i, e := range entries {
					de := prebuilt.entries[i]
					prev, prevRaw, hasPrev := lookupOlderPrev(e.Key)
					if !hasPrev {
						added++
					}
					logicalDelta.replaceWithRaw(len(e.Key), de.value, prebuilt.rawInline, true, prev, prevRaw, hasPrev)
				}
			}
			builtRun = cowBulkRun{
				minKey:    prebuilt.minKey,
				maxKey:    prebuilt.maxKey,
				entries:   prebuilt.entries,
				tier:      plan.outTier,
				rawInline: prebuilt.rawInline,
			}
		} else {
			runEntries := make([]cowDeltaEntry, len(entries))
			for i, e := range entries {
				de := encodeEntry(e)
				runEntries[i] = de
				prev, prevRaw, hasPrev := lookupOlderPrev(e.Key)
				if !hasPrev {
					added++
				}
				logicalDelta.replaceWithRaw(len(e.Key), de.value, false, true, prev, prevRaw, hasPrev)
			}
			builtRun = cowBulkRun{
				minKey:  runEntries[0].key,
				maxKey:  runEntries[len(runEntries)-1].key,
				entries: runEntries,
				tier:    plan.outTier,
			}
		}
	} else if prebuilt != nil && disjointStrictlyGreater {
		tailRuns := oldRuns[plan.mergeStart:]
		allRawInline := prebuilt.rawInline
		anyRawInline := prebuilt.rawInline
		for i := range tailRuns {
			if tailRuns[i].rawInline {
				anyRawInline = true
			} else {
				allRawInline = false
			}
		}
		mergeTail := tailRuns
		mergePB := prebuilt
		if anyRawInline && !allRawInline {
			// Normalize any rawInline runs into standard metadata-prefixed cowValues
			// when compacting mixed rawInline and metadata runs together.
			mergeTail = make([]cowBulkRun, len(tailRuns))
			for i := range tailRuns {
				if !tailRuns[i].rawInline {
					mergeTail[i] = tailRuns[i]
					continue
				}
				norm := make([]cowDeltaEntry, len(tailRuns[i].entries))
				for j, de := range tailRuns[i].entries {
					norm[j] = cowDeltaEntry{key: de.key, value: cowEncodeRawInlineValue(de.value)}
				}
				mergeTail[i] = cowBulkRun{minKey: tailRuns[i].minKey, maxKey: tailRuns[i].maxKey, entries: norm, tier: tailRuns[i].tier}
			}
			if prebuilt.rawInline {
				norm := make([]cowDeltaEntry, len(prebuilt.entries))
				for j, de := range prebuilt.entries {
					norm[j] = cowDeltaEntry{key: de.key, value: cowEncodeRawInlineValue(de.value)}
				}
				mergePB = &COWPrebuiltBulk{entries: norm, minKey: prebuilt.minKey, maxKey: prebuilt.maxKey}
			}
		}
		merged := cowBulkMergePrebuiltDisjoint(mergeTail, mergePB, plan.mergeMaxLen)
		added = len(prebuilt.entries)
		logicalDelta = prebuilt.logicalDelta
		builtRun = cowBulkRun{
			minKey:    merged[0].key,
			maxKey:    merged[len(merged)-1].key,
			entries:   merged,
			tier:      plan.outTier,
			rawInline: allRawInline,
		}
	} else {
		// K-way merge oldRuns[plan.mergeStart:] + entries (newest) into one
		// compacted run of tier plan.outTier using a zero-alloc stack tournament
		// loser tree + strictly-dominant winner-sticky bulk copy.
		const cowBulkCompactMaxTree = 32 // next power of 2 >= cowBulkMaxRuns (24)
		tailRuns := oldRuns[plan.mergeStart:]
		numTail := len(tailRuns)
		var tailIdx [cowBulkMaxRuns]int
		var tailCurKey [cowBulkMaxRuns]string
		var lt [cowBulkCompactMaxTree]int8
		treeSize := 0
		winner := int8(-1)
		stickyValid := false
		hasBound := false
		var bound string

		tailRunBeats := func(a, b int8) bool {
			if a < 0 {
				return false
			}
			if b < 0 {
				return true
			}
			ka := tailCurKey[a]
			kb := tailCurKey[b]
			return ka < kb || (ka == kb && a > b)
		}
		if numTail == 1 {
			if len(tailRuns[0].entries) > 0 {
				winner = 0
				tailCurKey[0] = tailRuns[0].entries[0].key
				stickyValid = true
			}
		} else if numTail >= 2 && numTail <= cowBulkCompactMaxTree {
			treeSize = 1 << bits.Len(uint(numTail-1))
			var winners [cowBulkCompactMaxTree * 2]int8
			for i := 0; i < treeSize; i++ {
				if i < numTail && len(tailRuns[i].entries) > 0 {
					winners[treeSize+i] = int8(i)
					tailCurKey[i] = tailRuns[i].entries[0].key
				} else {
					winners[treeSize+i] = -1
				}
			}
			for node := treeSize - 1; node >= 1; node-- {
				left := winners[node*2]
				right := winners[node*2+1]
				if tailRunBeats(left, right) {
					winners[node] = left
					lt[node] = right
				} else {
					winners[node] = right
					lt[node] = left
				}
			}
			winner = winners[1]
		}
		replayTailWinner := func(r int8) {
			if numTail == 1 {
				if tailIdx[0] >= len(tailRuns[0].entries) {
					winner = -1
					stickyValid = false
				} else {
					tailCurKey[0] = tailRuns[0].entries[tailIdx[0]].key
					stickyValid = true
				}
				return
			}
			w := r
			if tailIdx[r] >= len(tailRuns[r].entries) {
				w = -1
			} else {
				tailCurKey[r] = tailRuns[r].entries[tailIdx[r]].key
			}
			samePath := true
			newHasBound := false
			var newBound string
			for node := (treeSize + int(r)) >> 1; node >= 1; node >>= 1 {
				opp := lt[node]
				if opp >= 0 {
					if w < 0 || tailRunBeats(opp, w) {
						lt[node] = w
						w = opp
						samePath = false
					} else if samePath {
						lk := tailCurKey[opp]
						if !newHasBound || lk < newBound {
							newBound = lk
							newHasBound = true
						}
					}
				}
			}
			winner = w
			if samePath && w >= 0 {
				stickyValid = true
				hasBound = newHasBound
				bound = newBound
			} else {
				stickyValid = false
			}
		}

		newIdx := 0
		merged := make([]cowDeltaEntry, 0, plan.mergeMaxLen)

		for {
			hasNew := newIdx < len(entries)
			if winner < 0 && !hasNew {
				break
			}

			// Sticky bulk-copy fast path: runs with ZERO extra ancestor compares
			// whenever winner survived its replay path (samePath == true).
			if stickyValid && winner >= 0 && !tailRuns[winner].rawInline {
				hasStop := hasBound
				stopBound := bound
				if hasNew {
					k := entries[newIdx].Key
					var nk string
					if len(k) > 0 {
						nk = unsafe.String(unsafe.SliceData(k), len(k))
					}
					if !hasStop || nk < stopBound {
						stopBound = nk
						hasStop = true
					}
				}
				if !hasStop || tailCurKey[winner] < stopBound {
					wEntries := tailRuns[winner].entries
					startIdx := tailIdx[winner]
					wi := startIdx
					wLen := len(wEntries)
					if hasStop {
						for wi < wLen && wEntries[wi].key < stopBound {
							wi++
						}
					} else {
						wi = wLen
					}
					merged = append(merged, wEntries[startIdx:wi]...)
					tailIdx[winner] = wi
					replayTailWinner(winner)
					continue
				}
			}

			useNew := false
			shadowedTail := false
			var bestKey string
			var bestVal cowValue
			var bestRaw bool
			if winner < 0 {
				useNew = true
			} else {
				e := tailRuns[winner].entries[tailIdx[winner]]
				bestKey = e.key
				bestVal = e.value
				bestRaw = tailRuns[winner].rawInline
				if hasNew {
					cmp := cowKeyCompare(bestKey, entries[newIdx].Key)
					if cmp > 0 {
						useNew = true
					} else if cmp == 0 {
						useNew = true
						shadowedTail = true
					}
				}
			}

			if useNew {
				raw := entries[newIdx]
				var de cowDeltaEntry
				if prebuilt != nil {
					de = prebuilt.entries[newIdx]
					if prebuilt.rawInline {
						de.value = cowEncodeRawInlineValue(de.value)
					}
				} else {
					de = encodeEntry(raw)
				}
				var prev cowValue
				var prevRaw, hasPrev bool
				if shadowedTail {
					prev, prevRaw, hasPrev = bestVal, bestRaw, true
					for winner >= 0 && tailCurKey[winner] == bestKey {
						tailIdx[winner]++
						replayTailWinner(winner)
					}
				} else {
					prev, prevRaw, hasPrev = lookupOlderPrev(raw.Key)
				}
				if !hasPrev {
					added++
				}
				logicalDelta.replaceWithRaw(len(raw.Key), de.value, false, true, prev, prevRaw, hasPrev)
				merged = append(merged, de)
				newIdx++
			} else {
				outVal := bestVal
				if bestRaw {
					outVal = cowEncodeRawInlineValue(bestVal)
				}
				merged = append(merged, cowDeltaEntry{key: bestKey, value: outVal})
				for winner >= 0 && tailCurKey[winner] == bestKey {
					tailIdx[winner]++
					replayTailWinner(winner)
				}
			}
		}

		builtRun = cowBulkRun{
			minKey:  merged[0].key,
			maxKey:  merged[len(merged)-1].key,
			entries: merged,
			tier:    plan.outTier,
		}
	}

	outRuns := make([]cowBulkRun, plan.outRuns)
	copy(outRuns, oldRuns[:plan.mergeStart])
	outRuns[plan.mergeStart] = builtRun

	totalCount := 0
	minKey := outRuns[0].minKey
	maxKey := outRuns[0].maxKey
	for i := range outRuns {
		totalCount += len(outRuns[i].entries)
		if outRuns[i].minKey < minKey {
			minKey = outRuns[i].minKey
		}
		if outRuns[i].maxKey > maxKey {
			maxKey = outRuns[i].maxKey
		}
	}
	next := &cowBulkRuns{
		runs:   outRuns,
		count:  totalCount,
		minKey: minKey,
		maxKey: maxKey,
	}
	return next, added, logicalDelta, plan.nodeCharge
}

// cowBulkMergePrebuiltDisjoint compacts tailRuns (oldest..newest) plus a
// prebuilt brand-new run (newest, strictly disjoint from all older layers
// including tailRuns) into a single sorted slice of capacity mergeMaxLen.
//
// When all runs are pairwise strictly disjoint in key range (either already in
// ascending order or after sorting the <= cowBulkMaxRuns+1 run indices by
// minKey), it concatenates runs via O(N) slice copy with zero per-entry key
// comparisons. Otherwise it merges them via a zero-alloc fixed-stack
// tournament loser tree with newest-run-wins tie-breaking so any internal
// duplicates among older tailRuns remain exact.
func cowBulkMergePrebuiltDisjoint(
	tailRuns []cowBulkRun,
	prebuilt *COWPrebuiltBulk,
	mergeMaxLen int,
) []cowDeltaEntry {
	numTail := len(tailRuns)
	numRuns := numTail + 1

	var entries [cowBulkMaxRuns + 1][]cowDeltaEntry
	var minKeys [cowBulkMaxRuns + 1]string
	var maxKeys [cowBulkMaxRuns + 1]string
	for i := 0; i < numTail; i++ {
		entries[i] = tailRuns[i].entries
		minKeys[i] = tailRuns[i].minKey
		maxKeys[i] = tailRuns[i].maxKey
	}
	entries[numTail] = prebuilt.entries
	minKeys[numTail] = prebuilt.minKey
	maxKeys[numTail] = prebuilt.maxKey

	// Fast path 1: already strictly ascending and pairwise disjoint (common
	// monotonic primary-key append case).
	alreadyDisjoint := true
	for i := 0; i < numRuns-1; i++ {
		if maxKeys[i] >= minKeys[i+1] {
			alreadyDisjoint = false
			break
		}
	}
	if alreadyDisjoint {
		merged := make([]cowDeltaEntry, mergeMaxLen)
		off := 0
		for i := 0; i < numRuns; i++ {
			off += copy(merged[off:], entries[i])
		}
		return merged[:off]
	}

	// Fast path 2: pairwise strictly disjoint after sorting run indices by minKey
	// (e.g. out-of-order monotonic ranges from concurrent producers).
	var order [cowBulkMaxRuns + 1]int
	for i := 0; i < numRuns; i++ {
		order[i] = i
	}
	for i := 1; i < numRuns; i++ {
		idx := order[i]
		k := minKeys[idx]
		j := i - 1
		for j >= 0 && minKeys[order[j]] > k {
			order[j+1] = order[j]
			j--
		}
		order[j+1] = idx
	}
	sortedDisjoint := true
	for i := 0; i < numRuns-1; i++ {
		if maxKeys[order[i]] >= minKeys[order[i+1]] {
			sortedDisjoint = false
			break
		}
	}
	if sortedDisjoint {
		merged := make([]cowDeltaEntry, mergeMaxLen)
		off := 0
		for i := 0; i < numRuns; i++ {
			off += copy(merged[off:], entries[order[i]])
		}
		return merged[:off]
	}

	// Overlapping runs: zero-alloc fixed-stack tournament loser tree.
	// Total order: (exhausted, key asc, runIdx desc) so equal keys across older
	// tailRuns always emit the highest-precedence (newest) run first, and any
	// shadowed older duplicates arrive immediately after and are skipped.
	var curKey [cowBulkMaxRuns + 1]string
	var pos [cowBulkMaxRuns + 1]int
	var tree [cowBulkMaxRuns + 1]int
	for i := 0; i < numRuns; i++ {
		curKey[i] = entries[i][0].key
		tree[i] = -1
	}

	for r := 0; r < numRuns; r++ {
		w := r
		wKey := curKey[w]
		p := (numRuns + r) >> 1
		for p > 0 {
			loser := tree[p]
			if loser < 0 {
				tree[p] = w
				w = -1
				break
			}
			lKey := curKey[loser]
			if lKey < wKey || (loser > w && lKey == wKey) {
				tree[p] = w
				w = loser
				wKey = lKey
			}
			p >>= 1
		}
		if w >= 0 {
			tree[0] = w
		}
	}

	merged := make([]cowDeltaEntry, mergeMaxLen)
	outLen := 0
	var lastKey string

	w := tree[0]
	if numRuns == 8 {
		for {
			runEntries := entries[w]
			idx := pos[w]
			e := runEntries[idx]
			if outLen == 0 || e.key != lastKey {
				merged[outLen] = e
				outLen++
				lastKey = e.key
			}
			idx++
			if idx >= len(runEntries) {
				pos[w] = idx
				// First run exhausted; replay exhaustion and finish in general loop.
				p := (8 + w) >> 1
				w = -1
				var wKey string
				for p > 0 {
					loser := tree[p]
					if loser >= 0 {
						if w < 0 {
							tree[p] = -1
							w = loser
							wKey = curKey[loser]
						} else {
							lKey := curKey[loser]
							if lKey < wKey || (loser > w && lKey == wKey) {
								tree[p] = w
								w = loser
								wKey = lKey
							}
						}
					}
					p >>= 1
				}
				break
			}
			wKey := runEntries[idx].key

			// Strictly-dominant 3-level loser tree replay: when w still beats
			// all 3 ancestors (wKey < lKey1, lKey2, lKey3), bulk-copy the entire
			// winning suffix < min(lKey1, lKey2, lKey3) in one memmove without
			// replaying the tree; when w loses at any level, zero extra compares
			// are performed compared to standard replay.
			p1 := (8 + w) >> 1
			loser1 := tree[p1]
			lKey1 := curKey[loser1]
			if wKey < lKey1 {
				p2 := p1 >> 1
				loser2 := tree[p2]
				lKey2 := curKey[loser2]
				if wKey < lKey2 {
					loser3 := tree[1]
					lKey3 := curKey[loser3]
					if wKey < lKey3 {
						bound := lKey1
						if lKey2 < bound {
							bound = lKey2
						}
						if lKey3 < bound {
							bound = lKey3
						}
						startIdx := idx
						idx++
						for idx < len(runEntries) && runEntries[idx].key < bound {
							idx++
						}
						outLen += copy(merged[outLen:], runEntries[startIdx:idx])
						lastKey = runEntries[idx-1].key
						pos[w] = idx
						if idx >= len(runEntries) {
							p := p1
							w = -1
							var remKey string
							for p > 0 {
								loser := tree[p]
								if loser >= 0 {
									if w < 0 {
										tree[p] = -1
										w = loser
										remKey = curKey[loser]
									} else {
										lKey := curKey[loser]
										if lKey < remKey || (loser > w && lKey == remKey) {
											tree[p] = w
											w = loser
											remKey = lKey
										}
									}
								}
								p >>= 1
							}
							break
						}
						wKey = runEntries[idx].key
						curKey[w] = wKey
						// Replay the boundary key (>= bound) through all 3 levels.
						if lKey1 < wKey || (loser1 > w && lKey1 == wKey) {
							tree[p1] = w
							w = loser1
							wKey = lKey1
						}
						if lKey2 < wKey || (loser2 > w && lKey2 == wKey) {
							tree[p2] = w
							w = loser2
							wKey = lKey2
						}
						if lKey3 < wKey || (loser3 > w && lKey3 == wKey) {
							tree[1] = w
							w = loser3
						}
						continue
					}
					// Beat levels 1 & 2, lost/tied level 3.
					pos[w] = idx
					curKey[w] = wKey
					if lKey3 < wKey || (loser3 > w && lKey3 == wKey) {
						tree[1] = w
						w = loser3
					}
					continue
				}
				// Beat level 1, lost/tied level 2.
				pos[w] = idx
				curKey[w] = wKey
				if lKey2 < wKey || (loser2 > w && lKey2 == wKey) {
					tree[p2] = w
					w = loser2
					wKey = lKey2
				}
				loser3 := tree[1]
				lKey3 := curKey[loser3]
				if lKey3 < wKey || (loser3 > w && lKey3 == wKey) {
					tree[1] = w
					w = loser3
				}
				continue
			}
			// Lost/tied at level 1.
			pos[w] = idx
			curKey[w] = wKey
			if lKey1 < wKey || (loser1 > w && lKey1 == wKey) {
				tree[p1] = w
				w = loser1
				wKey = lKey1
			}
			p2 := p1 >> 1
			loser2 := tree[p2]
			lKey2 := curKey[loser2]
			if lKey2 < wKey || (loser2 > w && lKey2 == wKey) {
				tree[p2] = w
				w = loser2
				wKey = lKey2
			}
			loser3 := tree[1]
			lKey3 := curKey[loser3]
			if lKey3 < wKey || (loser3 > w && lKey3 == wKey) {
				tree[1] = w
				w = loser3
			}
		}
	}
	for w >= 0 {
		runEntries := entries[w]
		idx := pos[w]
		e := runEntries[idx]
		if outLen == 0 || e.key != lastKey {
			merged[outLen] = e
			outLen++
			lastKey = e.key
		}
		idx++
		if idx < len(runEntries) {
			hasBound := false
			var bound string
			for bp := (numRuns + w) >> 1; bp > 0; bp >>= 1 {
				if opp := tree[bp]; opp >= 0 {
					k := curKey[opp]
					if !hasBound || k < bound {
						hasBound = true
						bound = k
					}
				}
			}
			if !hasBound {
				// Last remaining active run: copy entire tail in one memmove.
				outLen += copy(merged[outLen:], runEntries[idx:])
				break
			}
			if runEntries[idx].key < bound {
				startIdx := idx
				idx++
				for idx < len(runEntries) && runEntries[idx].key < bound {
					idx++
				}
				outLen += copy(merged[outLen:], runEntries[startIdx:idx])
				lastKey = runEntries[idx-1].key
			}
		}
		pos[w] = idx
		p := (numRuns + w) >> 1
		if idx < len(runEntries) {
			wKey := runEntries[idx].key
			curKey[w] = wKey
			for p > 0 {
				loser := tree[p]
				if loser >= 0 {
					lKey := curKey[loser]
					if lKey < wKey || (loser > w && lKey == wKey) {
						tree[p] = w
						w = loser
						wKey = lKey
					}
				}
				p >>= 1
			}
		} else {
			w = -1
			var wKey string
			for p > 0 {
				loser := tree[p]
				if loser >= 0 {
					if w < 0 {
						tree[p] = -1
						w = loser
						wKey = curKey[loser]
					} else {
						lKey := curKey[loser]
						if lKey < wKey || (loser > w && lKey == wKey) {
							tree[p] = w
							w = loser
							wKey = lKey
						}
					}
				}
				p >>= 1
			}
		}
	}
	return merged[:outLen]
}

// cowDeltaScanMergedWithBulk performs a zero-allocation k-way streaming merge
// across tree, bulk runs, L1, and L0 (precedence L0 > L1 > bulk[len-1] > ... >
// bulk[0] > tree).
func cowDeltaScanMergedWithBulk(
	tree *btree.Map[string, cowValue],
	l0 []cowDeltaEntry,
	l1 *cowDeltaL1,
	bulk *cowBulkRuns,
	iter func(COWRecord) bool,
) {
	di := 0
	ci, ei := 0, 0
	l1Valid := l1 != nil && len(l1.chunks) > 0
	const cowBulkScanMaxTree = 32 // next power of 2 >= cowBulkMaxRuns (24)
	var bulkIdx [cowBulkMaxRuns]int
	var bulkCurKey [cowBulkMaxRuns]string
	var lt [cowBulkScanMaxTree]int8
	numRuns := 0
	if bulk != nil {
		numRuns = len(bulk.runs)
	}
	treeSize := 0
	winner := int8(-1)
	stickyValid := false
	hasBound := false
	var bound string

	// Ascending precedence among bulk runs: smaller key wins; on equal key,
	// higher run index wins so the highest-precedence duplicate always surfaces
	// first and any lower-index duplicates immediately follow and are drained.
	bulkRunBeats := func(a, b int8) bool {
		if a < 0 {
			return false
		}
		if b < 0 {
			return true
		}
		ka := bulkCurKey[a]
		kb := bulkCurKey[b]
		return ka < kb || (ka == kb && a > b)
	}

	if numRuns == 1 {
		if len(bulk.runs[0].entries) > 0 {
			winner = 0
			bulkCurKey[0] = bulk.runs[0].entries[0].key
			stickyValid = true
		}
	} else if numRuns >= 2 && numRuns <= cowBulkScanMaxTree {
		treeSize = 1 << bits.Len(uint(numRuns-1))
		var winners [cowBulkScanMaxTree * 2]int8
		for i := 0; i < treeSize; i++ {
			if i < numRuns && len(bulk.runs[i].entries) > 0 {
				winners[treeSize+i] = int8(i)
				bulkCurKey[i] = bulk.runs[i].entries[0].key
			} else {
				winners[treeSize+i] = -1
			}
		}
		for node := treeSize - 1; node >= 1; node-- {
			left := winners[node*2]
			right := winners[node*2+1]
			if bulkRunBeats(left, right) {
				winners[node] = left
				lt[node] = right
			} else {
				winners[node] = right
				lt[node] = left
			}
		}
		winner = winners[1]
	}

	replayBulkWinner := func(r int8) {
		if numRuns == 1 {
			if bulkIdx[0] >= len(bulk.runs[0].entries) {
				winner = -1
				stickyValid = false
			} else {
				bulkCurKey[0] = bulk.runs[0].entries[bulkIdx[0]].key
				stickyValid = true
			}
			return
		}
		w := r
		if bulkIdx[r] >= len(bulk.runs[r].entries) {
			w = -1
		} else {
			bulkCurKey[r] = bulk.runs[r].entries[bulkIdx[r]].key
		}
		samePath := true
		newHasBound := false
		var newBound string
		for node := (treeSize + int(r)) >> 1; node >= 1; node >>= 1 {
			opp := lt[node]
			if opp >= 0 {
				if w < 0 || bulkRunBeats(opp, w) {
					lt[node] = w
					w = opp
					samePath = false
				} else if samePath {
					lk := bulkCurKey[opp]
					if !newHasBound || lk < newBound {
						newBound = lk
						newHasBound = true
					}
				}
			}
		}
		winner = w
		if samePath && w >= 0 {
			stickyValid = true
			hasBound = newHasBound
			bound = newBound
		} else {
			stickyValid = false
		}
	}

	stopped := false

	emitBufferBefore := func(limit string, hasLimit bool) (matchedLimit bool) {
		for {
			l0Ok := di < len(l0)
			if !l0Ok && !l1Valid && winner < 0 {
				return false
			}

			// Sticky winner fast path: runs with ZERO extra ancestor compares
			// whenever winner survived its replay path (samePath == true).
			if stickyValid && winner >= 0 {
				hasStop := hasBound
				stopBound := bound
				if hasLimit && (!hasStop || limit < stopBound) {
					stopBound = limit
					hasStop = true
				}
				if l1Valid {
					k1 := l1.chunks[ci].entries[ei].key
					if !hasStop || k1 < stopBound {
						stopBound = k1
						hasStop = true
					}
				}
				if l0Ok {
					k0 := l0[di].key
					if !hasStop || k0 < stopBound {
						stopBound = k0
						hasStop = true
					}
				}
				if !hasStop || bulkCurKey[winner] < stopBound {
					wRun := &bulk.runs[winner]
					wEntries := wRun.entries
					wi := bulkIdx[winner]
					wLen := len(wEntries)
					if wRun.rawInline {
						if hasStop {
							for wi < wLen {
								e := wEntries[wi]
								if e.key >= stopBound {
									break
								}
								if !iter(cowRawInlineRecord(e.key, e.value)) {
									stopped = true
									return false
								}
								wi++
							}
						} else {
							for wi < wLen {
								e := wEntries[wi]
								if !iter(cowRawInlineRecord(e.key, e.value)) {
									stopped = true
									return false
								}
								wi++
							}
						}
					} else if hasStop {
						for wi < wLen {
							e := wEntries[wi]
							if e.key >= stopBound {
								break
							}
							if !iter(e.value.record(e.key)) {
								stopped = true
								return false
							}
							wi++
						}
					} else {
						for wi < wLen {
							e := wEntries[wi]
							if !iter(e.value.record(e.key)) {
								stopped = true
								return false
							}
							wi++
						}
					}
					bulkIdx[winner] = wi
					replayBulkWinner(winner)
					continue
				}
			}

			// Slow path: resolve boundary/tie across winner, L1, L0, and limit
			// using ascending precedence bulk < L1 < L0.
			var bestKey string
			var bestVal cowValue
			bestRaw := false
			found := false
			useBulk, useL1, useL0 := false, false, false
			if winner >= 0 {
				e := bulk.runs[winner].entries[bulkIdx[winner]]
				bestKey, bestVal, bestRaw, found = e.key, e.value, bulk.runs[winner].rawInline, true
				useBulk = true
			}
			if l1Valid {
				e1 := l1.chunks[ci].entries[ei]
				if !found || e1.key < bestKey {
					bestKey, bestVal, bestRaw, found = e1.key, e1.value, false, true
					useBulk = false
					useL1 = true
				} else if e1.key == bestKey {
					bestVal, bestRaw = e1.value, false
					useL1 = true
				}
			}
			if l0Ok {
				e0 := l0[di]
				if !found || e0.key < bestKey {
					bestKey, bestVal, bestRaw, found = e0.key, e0.value, false, true
					useBulk = false
					useL1 = false
					useL0 = true
				} else if e0.key == bestKey {
					bestVal, bestRaw = e0.value, false
					useL0 = true
				}
			}

			if hasLimit && bestKey > limit {
				return false
			}
			var rec COWRecord
			if bestRaw {
				rec = cowRawInlineRecord(bestKey, bestVal)
			} else {
				rec = bestVal.record(bestKey)
			}
			if !iter(rec) {
				stopped = true
				return false
			}
			if useL0 {
				di++
			}
			if useL1 {
				ci, ei, l1Valid = l1.nextPos(ci, ei)
			}
			if useBulk {
				for winner >= 0 && bulkCurKey[winner] == bestKey {
					bulkIdx[winner]++
					replayBulkWinner(winner)
				}
			}
			if hasLimit && bestKey == limit {
				return true
			}
		}
	}

	tree.Scan(func(key string, value cowValue) bool {
		shadowed := emitBufferBefore(key, true)
		if stopped {
			return false
		}
		if shadowed {
			return true
		}
		if !iter(value.record(key)) {
			stopped = true
			return false
		}
		return true
	})
	if stopped {
		return
	}
	emitBufferBefore("", false)
}

// --- Work-charged resumable traversal state for bulk sorted runs ---
// Allocated and budget-admitted in COWRoot.NewTraversal only when r.bulk != nil,
// keeping sizeof(cowDeltaTraversal) < 256B.
type cowBulkTraversal struct {
	runs       *cowBulkRuns
	idx        [cowBulkMaxRuns]int
	validMask  uint32
	winMask    uint32
	seekMask   uint32
	skipMask   uint32
	cmpMask    uint32
	cmpWinMask uint32
	winRun     int8
	curRun     int8
	cmpWinRun  int8
}

func (bt *cowBulkTraversal) allMask() uint32 {
	if bt == nil || bt.runs == nil || len(bt.runs.runs) == 0 {
		return 0
	}
	return (uint32(1) << uint(len(bt.runs.runs))) - 1
}

func (bt *cowBulkTraversal) currentEntry() cowDeltaEntry {
	r := bt.winRun
	return bt.runs.runs[r].entries[bt.idx[r]]
}

func (bt *cowBulkTraversal) currentRecord() COWRecord {
	r := bt.winRun
	run := &bt.runs.runs[r]
	e := run.entries[bt.idx[r]]
	if run.rawInline {
		return cowRawInlineRecord(e.key, e.value)
	}
	return e.value.record(e.key)
}

func (bt *cowBulkTraversal) positionFirst() {
	if bt == nil || bt.runs == nil {
		return
	}
	n := len(bt.runs.runs)
	bt.validMask = 0
	for r := 0; r < n; r++ {
		if len(bt.runs.runs[r].entries) > 0 {
			bt.idx[r] = 0
			bt.validMask |= uint32(1) << uint(r)
		}
	}
	bt.winRun = -1
	bt.winMask = 0
}

func (bt *cowBulkTraversal) positionLast() {
	if bt == nil || bt.runs == nil {
		return
	}
	n := len(bt.runs.runs)
	bt.validMask = 0
	for r := 0; r < n; r++ {
		if l := len(bt.runs.runs[r].entries); l > 0 {
			bt.idx[r] = l - 1
			bt.validMask |= uint32(1) << uint(r)
		}
	}
	bt.winRun = -1
	bt.winMask = 0
}

func (bt *cowBulkTraversal) stepRunForward(r int) {
	bit := uint32(1) << uint(r)
	if bt.validMask&bit == 0 {
		return
	}
	bt.idx[r]++
	if bt.idx[r] >= len(bt.runs.runs[r].entries) {
		bt.validMask &^= bit
	}
}

func (bt *cowBulkTraversal) stepRunBackward(r int) {
	bit := uint32(1) << uint(r)
	if bt.validMask&bit == 0 {
		return
	}
	bt.idx[r]--
	if bt.idx[r] < 0 {
		bt.validMask &^= bit
	}
}

func (bt *cowBulkTraversal) stepWinForward() {
	for m := bt.winMask; m != 0; {
		r := bits.TrailingZeros32(m)
		m &^= uint32(1) << uint(r)
		bt.stepRunForward(r)
	}
}

func (bt *cowBulkTraversal) stepWinBackward() {
	for m := bt.winMask; m != 0; {
		r := bits.TrailingZeros32(m)
		m &^= uint32(1) << uint(r)
		bt.stepRunBackward(r)
	}
}
