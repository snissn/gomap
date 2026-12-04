package main

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"runtime"
	"sync"
	"sync/atomic"

	td "github.com/snissn/gomap/TreeDB"
)

const (
	aggOpGroupKey byte = 0
	aggOpCount    byte = 1
	aggOpSum      byte = 2
	aggOpMin      byte = 3
	aggOpMax      byte = 4

	aggColNone   byte = 0
	aggColID     byte = 1
	aggColBucket byte = 2

	maxAggSpecs     = 32
	maxAggWorkers   = 4
	minParallelSpan = 4
	aggRespHdrLen   = 20 // [cursor_id:u64][rows_scanned:u64][num_groups:u32]
)

var (
	// aggPageMaxBytes caps encoded response body bytes per aggregate page
	// (safely below maxFrame - frameHeaderLen). Overridable in tests.
	aggPageMaxBytes = 2 << 20

	errAggPageOverflow = errors.New("aggregate page limit reached")

	aggActiveQueries atomic.Int32
	aggHelperSemOnce sync.Once
	aggHelperSem     chan struct{}
)

// keyScanner is an optional fast-path implemented by TreeDB snapshot-bound
// iterators to amortize read-gate locking across bounded key chunks.
type keyScanner interface {
	ForEachKey(fn func(key []byte) bool) error
}

type aggSpec struct {
	op  byte
	col byte
}

func getAggHelperSem() chan struct{} {
	aggHelperSemOnce.Do(func() {
		n := runtime.GOMAXPROCS(0) - 1
		if n > maxAggWorkers-1 {
			n = maxAggWorkers - 1
		}
		if n > 0 {
			aggHelperSem = make(chan struct{}, n)
		}
	})
	return aggHelperSem
}

func scanKeys(it td.Iterator, fn func(key []byte) bool) error {
	if ks, ok := it.(keyScanner); ok {
		return ks.ForEachKey(fn)
	}
	for ; it.Valid(); it.Next() {
		if !fn(it.Key()) {
			break
		}
	}
	return it.Error()
}

func rangeBoundsInto(startBuf, endBuf *[17]byte, kind byte, lo, hi int64) ([]byte, []byte) {
	startBuf[0] = kind
	binary.BigEndian.PutUint64(startBuf[1:9], uint64(lo)^(1<<63))
	if hi != math.MaxInt64 {
		endBuf[0] = kind
		binary.BigEndian.PutUint64(endBuf[1:9], uint64(hi+1)^(1<<63))
		return startBuf[:9], endBuf[:9]
	}
	endBuf[0] = kind + 1
	return startBuf[:9], endBuf[:1]
}

func compositeBoundsInto(startBuf, endBuf *[17]byte, bucket, lo, hi int64) ([]byte, []byte) {
	startBuf[0] = secondary
	binary.BigEndian.PutUint64(startBuf[1:9], uint64(bucket)^(1<<63))
	binary.BigEndian.PutUint64(startBuf[9:17], uint64(lo)^(1<<63))
	if hi < math.MaxInt64 {
		endBuf[0] = secondary
		binary.BigEndian.PutUint64(endBuf[1:9], uint64(bucket)^(1<<63))
		binary.BigEndian.PutUint64(endBuf[9:17], uint64(hi+1)^(1<<63))
		return startBuf[:17], endBuf[:17]
	}
	if bucket < math.MaxInt64 {
		endBuf[0] = secondary
		binary.BigEndian.PutUint64(endBuf[1:9], uint64(bucket+1)^(1<<63))
		return startBuf[:17], endBuf[:9]
	}
	endBuf[0] = secondary + 1
	return startBuf[:17], endBuf[:1]
}

func addInt128(hi int64, lo uint64, v int64) (int64, uint64) {
	vLo := uint64(v)
	vHi := uint64(v >> 63)
	var carry uint64
	lo, carry = bits.Add64(lo, vLo, 0)
	hi = int64(uint64(hi) + vHi + carry)
	return hi, lo
}

func addInt128Pair(hiA int64, loA uint64, hiB int64, loB uint64) (int64, uint64) {
	lo, carry := bits.Add64(loA, loB, 0)
	hi := int64(uint64(hiA) + uint64(hiB) + carry)
	return hi, lo
}

// mul64Signed computes count * val as a signed 128-bit two's-complement integer
// for non-negative count >= 0 and arbitrary signed int64 val (including MinInt64).
func mul64Signed(count int64, val int64) (int64, uint64) {
	if count == 0 || val == 0 {
		return 0, 0
	}
	if val > 0 {
		uHi, uLo := bits.Mul64(uint64(count), uint64(val))
		return int64(uHi), uLo
	}
	// uint64(-val) equals 1<<63 when val == math.MinInt64.
	uHi, uLo := bits.Mul64(uint64(count), uint64(-val))
	negLo := ^uLo + 1
	negHi := ^uHi
	if negLo == 0 {
		negHi++
	}
	return int64(negHi), negLo
}

func appendAggEmptyUngrouped(out []byte, specs []aggSpec) []byte {
	for _, sp := range specs {
		switch sp.op {
		case aggOpCount:
			out = append(out, 0)
			out = add64(out, 0)
		case aggOpSum:
			out = append(out, 1)
			out = add64(out, 0)
			out = le.AppendUint64(out, 0)
		default:
			out = append(out, 1)
			out = add64(out, 0)
		}
	}
	return out
}

func appendAggRow(
	out []byte,
	specs []aggSpec,
	bucket int64,
	count int64,
	minID, maxID int64,
	minBucket, maxBucket int64,
	sumIDHi int64, sumIDLo uint64,
	sumBucketHi int64, sumBucketLo uint64,
) []byte {
	for _, sp := range specs {
		switch sp.op {
		case aggOpGroupKey:
			out = append(out, 0)
			out = add64(out, bucket)
		case aggOpCount:
			out = append(out, 0)
			out = add64(out, count)
		case aggOpSum:
			out = append(out, 0)
			if sp.col == aggColID {
				out = add64(out, sumIDHi)
				out = le.AppendUint64(out, sumIDLo)
			} else {
				out = add64(out, sumBucketHi)
				out = le.AppendUint64(out, sumBucketLo)
			}
		case aggOpMin:
			out = append(out, 0)
			if sp.col == aggColID {
				out = add64(out, minID)
			} else {
				out = add64(out, minBucket)
			}
		case aggOpMax:
			out = append(out, 0)
			if sp.col == aggColID {
				out = add64(out, maxID)
			} else {
				out = add64(out, maxBucket)
			}
		}
	}
	return out
}

func effectiveAggPageLimit() int {
	limit := aggPageMaxBytes
	maxBody := maxFrame - frameHeaderLen
	if limit <= 0 || limit > maxBody {
		limit = maxBody
	}
	return limit
}

// scanGroupedSecondaryBounded scans complete bucket groups into out up to
// maxOutLen. If overflowed is non-nil and becomes true (from this or a sibling
// shard), scanning stops cleanly with errAggPageOverflow.
func scanGroupedSecondaryBounded(
	it td.Iterator,
	specSlice []aggSpec,
	needSumID, needSumBucket bool,
	recordBytes, maxOutLen int,
	out []byte,
	overflowed *atomic.Bool,
) ([]byte, uint64, uint32, error) {
	var rowsScanned uint64
	var numGroups uint32
	var hasGroup bool
	var curBucket, groupCount, firstID, lastID int64
	var sumIDHi int64
	var sumIDLo uint64
	var scanErr error

	err := scanKeys(it, func(k []byte) bool {
		if len(k) != 17 || k[0] != secondary {
			scanErr = errBadIndexedKey
			return false
		}
		b := decodeInt64(k[1:9])
		id := decodeInt64(k[9:17])
		if !hasGroup {
			hasGroup = true
			curBucket = b
			firstID = id
			lastID = id
			groupCount = 1
			if needSumID {
				sumIDHi, sumIDLo = addInt128(0, 0, id)
			}
		} else if b != curBucket {
			if overflowed != nil && overflowed.Load() {
				scanErr = errAggPageOverflow
				return false
			}
			if len(out)+recordBytes > maxOutLen {
				if overflowed != nil {
					overflowed.Store(true)
				}
				scanErr = errAggPageOverflow
				return false
			}
			var sumBHi int64
			var sumBLo uint64
			if needSumBucket {
				sumBHi, sumBLo = mul64Signed(groupCount, curBucket)
			}
			out = appendAggRow(out, specSlice, curBucket, groupCount, firstID, lastID, curBucket, curBucket, sumIDHi, sumIDLo, sumBHi, sumBLo)
			numGroups++

			curBucket = b
			firstID = id
			lastID = id
			groupCount = 1
			if needSumID {
				sumIDHi, sumIDLo = addInt128(0, 0, id)
			}
		} else {
			lastID = id
			groupCount++
			if needSumID {
				sumIDHi, sumIDLo = addInt128(sumIDHi, sumIDLo, id)
			}
		}
		rowsScanned++
		return true
	})
	if scanErr != nil {
		return nil, 0, 0, scanErr
	}
	if err != nil {
		return nil, 0, 0, err
	}
	if hasGroup {
		if overflowed != nil && overflowed.Load() {
			return nil, 0, 0, errAggPageOverflow
		}
		if len(out)+recordBytes > maxOutLen {
			if overflowed != nil {
				overflowed.Store(true)
			}
			return nil, 0, 0, errAggPageOverflow
		}
		var sumBHi int64
		var sumBLo uint64
		if needSumBucket {
			sumBHi, sumBLo = mul64Signed(groupCount, curBucket)
		}
		out = appendAggRow(out, specSlice, curBucket, groupCount, firstID, lastID, curBucket, curBucket, sumIDHi, sumIDLo, sumBHi, sumBLo)
		numGroups++
	}
	return out, rowsScanned, numGroups, nil
}

// pageAggSlot emits one bounded page of complete bucket groups from an open
// aggMode cursorSlot. On EOF the slot (and any owned Snapshot) is closed and
// cursor_id=0 is encoded; otherwise the iterator stays positioned on the first
// key of the next bucket and cursor_id=c.id is encoded for subsequent 'U' calls.
func (s *conn) pageAggSlot(out []byte, slot int) ([]byte, error) {
	c := &s.cursors[slot]
	if !c.active || !c.aggMode {
		return nil, errUnknownCursor
	}
	hdrPos := len(out)
	out = add64(out, 0) // cursor_id
	out = add64(out, 0) // rows_scanned
	out = add32(out, 0) // num_groups

	maxOutLen := frameHeaderLen + effectiveAggPageLimit()
	specSlice := c.aggSpecs[:c.aggNumSpecs]

	var rowsScanned uint64
	var numGroups uint32
	var hasGroup bool
	var curBucket, groupCount, firstID, lastID int64
	var sumIDHi int64
	var sumIDLo uint64
	var pageFull bool
	var scanErr error

	err := scanKeys(c.it, func(k []byte) bool {
		if len(k) != 17 || k[0] != secondary {
			scanErr = errBadIndexedKey
			return false
		}
		b := decodeInt64(k[1:9])
		id := decodeInt64(k[9:17])
		if !hasGroup {
			hasGroup = true
			curBucket = b
			firstID = id
			lastID = id
			groupCount = 1
			if c.aggNeedSumID {
				sumIDHi, sumIDLo = addInt128(0, 0, id)
			}
			rowsScanned++
			return true
		}
		if b != curBucket {
			// Flush the completed bucket curBucket first (guarantees >=1 group per page).
			var sumBHi int64
			var sumBLo uint64
			if c.aggNeedSumBucket {
				sumBHi, sumBLo = mul64Signed(groupCount, curBucket)
			}
			out = appendAggRow(out, specSlice, curBucket, groupCount, firstID, lastID, curBucket, curBucket, sumIDHi, sumIDLo, sumBHi, sumBLo)
			numGroups++

			// Check if another group would fit on this page BEFORE consuming (b, id).
			// Returning false leaves c.it positioned at (b, id) for the next 'U' call.
			if len(out)+c.aggRecordBytes > maxOutLen {
				hasGroup = false
				pageFull = true
				return false
			}

			curBucket = b
			firstID = id
			lastID = id
			groupCount = 1
			if c.aggNeedSumID {
				sumIDHi, sumIDLo = addInt128(0, 0, id)
			}
			rowsScanned++
			return true
		}
		lastID = id
		groupCount++
		if c.aggNeedSumID {
			sumIDHi, sumIDLo = addInt128(sumIDHi, sumIDLo, id)
		}
		rowsScanned++
		return true
	})
	if scanErr != nil {
		s.closeSlot(slot)
		return nil, scanErr
	}
	if err != nil {
		s.closeSlot(slot)
		return nil, err
	}

	if !pageFull {
		if hasGroup {
			var sumBHi int64
			var sumBLo uint64
			if c.aggNeedSumBucket {
				sumBHi, sumBLo = mul64Signed(groupCount, curBucket)
			}
			out = appendAggRow(out, specSlice, curBucket, groupCount, firstID, lastID, curBucket, curBucket, sumIDHi, sumIDLo, sumBHi, sumBLo)
			numGroups++
		}
		s.closeSlot(slot)
		le.PutUint64(out[hdrPos:hdrPos+8], 0)
		le.PutUint64(out[hdrPos+8:hdrPos+16], rowsScanned)
		le.PutUint32(out[hdrPos+16:hdrPos+20], numGroups)
		return out, nil
	}

	le.PutUint64(out[hdrPos:hdrPos+8], c.id)
	le.PutUint64(out[hdrPos+8:hdrPos+16], rowsScanned)
	le.PutUint32(out[hdrPos+16:hdrPos+20], numGroups)
	return out, nil
}

// openAggCursor creates a paginated grouped-aggregate cursor owning its own
// startBuf/endBuf (and taking ownership of snap if non-nil on success).
func (s *conn) openAggCursor(
	out []byte,
	snap td.Snapshot,
	lo, hi int64,
	specs [maxAggSpecs]aggSpec,
	numSpecs, recordBytes int,
	needSumID, needSumBucket bool,
) ([]byte, bool, error) {
	slot := s.allocCursorSlot()
	if slot < 0 {
		return nil, false, errBadRequest
	}
	c := &s.cursors[slot]
	startKey, endKey := rangeBoundsInto(&c.startBuf, &c.endBuf, secondary, lo, hi)
	var it td.Iterator
	var err error
	if snap != nil {
		it, err = snap.Iterator(startKey, endKey)
	} else {
		it, err = s.tx.Iterator(startKey, endKey)
	}
	if err != nil {
		*c = cursorSlot{}
		return nil, false, err
	}
	c.id = s.nextCursorID()
	c.it = it
	c.snap = snap // cursorSlot now owns snap
	c.kind = secondary
	c.active = true
	c.aggMode = true
	c.aggSpecs = specs
	c.aggNumSpecs = numSpecs
	c.aggRecordBytes = recordBytes
	c.aggNeedSumID = needSumID
	c.aggNeedSumBucket = needSumBucket
	s.cursorCount++

	resp, err := s.pageAggSlot(out, slot)
	return resp, true, err
}

type ungroupedSecondaryResult struct {
	hasAny      bool
	rowsScanned uint64
	totalCount  int64
	minID       int64
	maxID       int64
	firstBucket int64
	lastBucket  int64
	sumIDHi     int64
	sumIDLo     uint64
	sumBucketHi int64
	sumBucketLo uint64
	err         error
}

func scanUngroupedSecondary(it td.Iterator, needSumID, needSumBucket bool) ungroupedSecondaryResult {
	var r ungroupedSecondaryResult
	var curBucket, runCount, runFirstID, runLastID int64
	var hasMinMax bool
	var scanErr error

	err := scanKeys(it, func(k []byte) bool {
		if len(k) != 17 || k[0] != secondary {
			scanErr = errBadIndexedKey
			return false
		}
		b := decodeInt64(k[1:9])
		id := decodeInt64(k[9:17])
		if !r.hasAny {
			r.hasAny = true
			r.firstBucket = b
			curBucket = b
			runFirstID = id
			runLastID = id
			runCount = 1
		} else if b != curBucket {
			if !hasMinMax {
				r.minID = runFirstID
				r.maxID = runLastID
				hasMinMax = true
			} else {
				if runFirstID < r.minID {
					r.minID = runFirstID
				}
				if runLastID > r.maxID {
					r.maxID = runLastID
				}
			}
			if needSumBucket {
				bHi, bLo := mul64Signed(runCount, curBucket)
				r.sumBucketHi, r.sumBucketLo = addInt128Pair(r.sumBucketHi, r.sumBucketLo, bHi, bLo)
			}
			curBucket = b
			runFirstID = id
			runLastID = id
			runCount = 1
		} else {
			runLastID = id
			runCount++
		}
		if needSumID {
			r.sumIDHi, r.sumIDLo = addInt128(r.sumIDHi, r.sumIDLo, id)
		}
		r.totalCount++
		r.rowsScanned++
		return true
	})
	if scanErr != nil {
		r.err = scanErr
		return r
	}
	if err != nil {
		r.err = err
		return r
	}
	if !r.hasAny {
		return r
	}
	r.lastBucket = curBucket
	if !hasMinMax {
		r.minID = runFirstID
		r.maxID = runLastID
	} else {
		if runFirstID < r.minID {
			r.minID = runFirstID
		}
		if runLastID > r.maxID {
			r.maxID = runLastID
		}
	}
	if needSumBucket {
		bHi, bLo := mul64Signed(runCount, curBucket)
		r.sumBucketHi, r.sumBucketLo = addInt128Pair(r.sumBucketHi, r.sumBucketLo, bHi, bLo)
	}
	return r
}

func (s *conn) execAggParallelSecondary(
	out []byte,
	hdrPos int,
	snap td.Snapshot,
	startKey, endKey []byte,
	grouped byte,
	specSlice []aggSpec,
	needSumID, needSumBucket bool,
	recordBytes int,
	wantHelpers int,
) ([]byte, bool, error) {
	sem := getAggHelperSem()
	if sem == nil || wantHelpers <= 0 {
		return out, false, nil
	}

	// Probe minBucket (forward) and maxBucket (reverse) on the pinned snapshot.
	itFirst, err := snap.Iterator(startKey, endKey)
	if err != nil {
		return nil, true, err
	}
	if !itFirst.Valid() {
		err = itFirst.Error()
		_ = itFirst.Close()
		if err != nil {
			return nil, true, err
		}
		if grouped == 0 {
			le.PutUint32(out[hdrPos+16:hdrPos+20], 1)
			out = appendAggEmptyUngrouped(out, specSlice)
		}
		return out, true, nil
	}
	kFirst := itFirst.Key()
	if len(kFirst) != 17 || kFirst[0] != secondary {
		_ = itFirst.Close()
		return nil, true, errBadIndexedKey
	}
	minBucket := decodeInt64(kFirst[1:9])
	_ = itFirst.Close()

	itLast, err := snap.ReverseIterator(startKey, endKey)
	if err != nil {
		return nil, true, err
	}
	maxBucket := minBucket
	if itLast.Valid() {
		kLast := itLast.Key()
		if len(kLast) != 17 || kLast[0] != secondary {
			_ = itLast.Close()
			return nil, true, errBadIndexedKey
		}
		maxBucket = decodeInt64(kLast[1:9])
	}
	if err := itLast.Error(); err != nil {
		_ = itLast.Close()
		return nil, true, err
	}
	_ = itLast.Close()

	span := uint64(maxBucket) - uint64(minBucket)
	if span < minParallelSpan {
		return out, false, nil
	}

	// Non-blocking acquire of up to wantHelpers tokens from the shared pool.
	acquired := 0
	for acquired < wantHelpers {
		select {
		case sem <- struct{}{}:
			acquired++
		default:
			goto doneAcquire
		}
	}
doneAcquire:
	if acquired == 0 {
		return out, false, nil
	}
	defer func() {
		for i := 0; i < acquired; i++ {
			<-sem
		}
	}()

	workers := acquired + 1
	if span < uint64(workers) {
		workers = int(span)
	}
	if workers <= 1 {
		return out, false, nil
	}

	var loBounds [maxAggWorkers]int64
	var hiBounds [maxAggWorkers]int64
	step := span / uint64(workers)
	for i := 0; i < workers; i++ {
		if i == 0 {
			loBounds[i] = minBucket
		} else {
			loBounds[i] = hiBounds[i-1] + 1
		}
		if i == workers-1 {
			hiBounds[i] = maxBucket
		} else {
			hiBounds[i] = int64(uint64(minBucket) + uint64(i+1)*step - 1)
		}
	}

	if grouped == 1 {
		pageLimit := effectiveAggPageLimit()
		maxPayloadBytes := pageLimit - aggRespHdrLen
		if maxPayloadBytes < recordBytes {
			// Single-page budget too small for parallel fast-path; use paginated cursor.
			return out, false, nil
		}

		type groupedShard struct {
			buf         []byte
			rowsScanned uint64
			numGroups   uint32
			err         error
		}
		var shards [maxAggWorkers]groupedShard
		var overflowed atomic.Bool
		runShard := func(idx int) {
			var sStart, sEnd [17]byte
			sk, ek := rangeBoundsInto(&sStart, &sEnd, secondary, loBounds[idx], hiBounds[idx])
			it, err := snap.Iterator(sk, ek)
			if err != nil {
				shards[idx].err = err
				return
			}
			defer func() { _ = it.Close() }()
			buf, rows, groups, err := scanGroupedSecondaryBounded(it, specSlice, needSumID, needSumBucket, recordBytes, maxPayloadBytes, make([]byte, 0, 2048), &overflowed)
			shards[idx] = groupedShard{buf: buf, rowsScanned: rows, numGroups: groups, err: err}
		}

		var wg sync.WaitGroup
		wg.Add(workers - 1)
		for i := 1; i < workers; i++ {
			go func(idx int) {
				defer wg.Done()
				runShard(idx)
			}(i)
		}
		runShard(0)
		wg.Wait()

		// If any shard overflowed the single-page cap, fall back cleanly to a
		// paginated cursor on the exact same pinned snapshot!
		if overflowed.Load() {
			return out, false, nil
		}
		totalBufBytes := 0
		for i := 0; i < workers; i++ {
			if errors.Is(shards[i].err, errAggPageOverflow) {
				return out, false, nil
			}
			if shards[i].err != nil {
				return nil, true, shards[i].err
			}
			totalBufBytes += len(shards[i].buf)
		}
		if totalBufBytes > maxPayloadBytes {
			return out, false, nil
		}

		var totalRows uint64
		var totalGroups uint32
		for i := 0; i < workers; i++ {
			out = append(out, shards[i].buf...)
			totalRows += shards[i].rowsScanned
			totalGroups += shards[i].numGroups
		}
		le.PutUint64(out[hdrPos:hdrPos+8], 0)
		le.PutUint64(out[hdrPos+8:hdrPos+16], totalRows)
		le.PutUint32(out[hdrPos+16:hdrPos+20], totalGroups)
		return out, true, nil
	}

	// Parallel ungrouped secondary scan: merge per-shard accumulators.
	var shards [maxAggWorkers]ungroupedSecondaryResult
	runShard := func(idx int) {
		var sStart, sEnd [17]byte
		sk, ek := rangeBoundsInto(&sStart, &sEnd, secondary, loBounds[idx], hiBounds[idx])
		it, err := snap.Iterator(sk, ek)
		if err != nil {
			shards[idx].err = err
			return
		}
		defer func() { _ = it.Close() }()
		shards[idx] = scanUngroupedSecondary(it, needSumID, needSumBucket)
	}

	var wg sync.WaitGroup
	wg.Add(workers - 1)
	for i := 1; i < workers; i++ {
		go func(idx int) {
			defer wg.Done()
			runShard(idx)
		}(i)
	}
	runShard(0)
	wg.Wait()

	var merged ungroupedSecondaryResult
	for i := 0; i < workers; i++ {
		if shards[i].err != nil {
			return nil, true, shards[i].err
		}
		if !shards[i].hasAny {
			continue
		}
		if !merged.hasAny {
			merged = shards[i]
		} else {
			merged.rowsScanned += shards[i].rowsScanned
			merged.totalCount += shards[i].totalCount
			if shards[i].minID < merged.minID {
				merged.minID = shards[i].minID
			}
			if shards[i].maxID > merged.maxID {
				merged.maxID = shards[i].maxID
			}
			merged.lastBucket = shards[i].lastBucket
			if needSumID {
				merged.sumIDHi, merged.sumIDLo = addInt128Pair(merged.sumIDHi, merged.sumIDLo, shards[i].sumIDHi, shards[i].sumIDLo)
			}
			if needSumBucket {
				merged.sumBucketHi, merged.sumBucketLo = addInt128Pair(merged.sumBucketHi, merged.sumBucketLo, shards[i].sumBucketHi, shards[i].sumBucketLo)
			}
		}
	}

	le.PutUint64(out[hdrPos:hdrPos+8], 0)
	le.PutUint64(out[hdrPos+8:hdrPos+16], merged.rowsScanned)
	le.PutUint32(out[hdrPos+16:hdrPos+20], 1)
	if !merged.hasAny {
		out = appendAggEmptyUngrouped(out, specSlice)
	} else {
		out = appendAggRow(out, specSlice, 0, merged.totalCount, merged.minID, merged.maxID, merged.firstBucket, merged.lastBucket, merged.sumIDHi, merged.sumIDLo, merged.sumBucketHi, merged.sumBucketLo)
	}
	return out, true, nil
}

func (s *conn) execAgg(out []byte, p []byte, oneshot bool) ([]byte, error) {
	if len(p) < 20 {
		return nil, errBadRequest
	}
	indexKind := p[0]
	grouped := p[1]
	flags := p[2]
	lo := int64(le.Uint64(p[3:11]))
	hi := int64(le.Uint64(p[11:19]))
	numSpecs := int(p[19])
	if numSpecs == 0 || numSpecs > maxAggSpecs || len(p) != 20+2*numSpecs {
		return nil, errBadRequest
	}
	if (indexKind != primary && indexKind != secondary) || grouped > 1 {
		return nil, errBadRequest
	}
	if grouped == 1 && indexKind != secondary {
		return nil, errBadRequest
	}

	var specs [maxAggSpecs]aggSpec
	recordBytes := 0
	needSumID := false
	needSumBucket := false
	for i := 0; i < numSpecs; i++ {
		op := p[20+2*i]
		col := p[20+2*i+1]
		switch op {
		case aggOpGroupKey:
			if grouped != 1 || col != aggColBucket {
				return nil, errBadRequest
			}
			recordBytes += 9
		case aggOpCount:
			if col > aggColBucket || (indexKind == primary && col == aggColBucket) {
				return nil, errBadRequest
			}
			recordBytes += 9
		case aggOpSum:
			if (col != aggColID && col != aggColBucket) || (indexKind == primary && col == aggColBucket) {
				return nil, errBadRequest
			}
			if col == aggColID {
				needSumID = true
			} else {
				needSumBucket = true
			}
			recordBytes += 17
		case aggOpMin, aggOpMax:
			if (col != aggColID && col != aggColBucket) || (indexKind == primary && col == aggColBucket) {
				return nil, errBadRequest
			}
			recordBytes += 9
		default:
			return nil, errBadRequest
		}
		specs[i] = aggSpec{op: op, col: col}
	}
	specSlice := specs[:numSpecs]

	if oneshot {
		if s.active || flags != 0 {
			return nil, errBadRequest
		}
	} else {
		if (flags &^ scanFlagImplicitBegin) != 0 {
			return nil, errBadRequest
		}
		if (flags & scanFlagImplicitBegin) != 0 {
			if s.active || s.cursorCount > 0 {
				return nil, errBadRequest
			}
			if err := s.beginBenchTxn(); err != nil {
				return nil, err
			}
		} else if !s.active || s.echo {
			return nil, errBadRequest
		}
	}

	if lo > hi {
		hdrPos := len(out)
		out = add64(out, 0)
		out = add64(out, 0)
		out = add32(out, 0)
		if grouped == 0 {
			le.PutUint32(out[hdrPos+16:hdrPos+20], 1)
			out = appendAggEmptyUngrouped(out, specSlice)
		}
		return out, nil
	}

	var startBuf, endBuf [17]byte
	startKey, endKey := rangeBoundsInto(&startBuf, &endBuf, indexKind, lo, hi)

	var snap td.Snapshot
	if oneshot {
		active := aggActiveQueries.Add(1)
		defer aggActiveQueries.Add(-1)

		snap = s.db.AcquireSnapshot()
		if snap == nil {
			return nil, errSnapshotUnavailable
		}
		defer func() {
			if snap != nil {
				_ = snap.Close()
			}
		}()

		if indexKind == secondary && uint64(hi)-uint64(lo) >= minParallelSpan {
			wantHelpers := runtime.GOMAXPROCS(0) - int(active)
			if wantHelpers > maxAggWorkers-1 {
				wantHelpers = maxAggWorkers - 1
			}
			if wantHelpers > 0 {
				hdrPos := len(out)
				pOut := add64(out, 0)
				pOut = add64(pOut, 0)
				pOut = add32(pOut, 0)
				pOut, handled, pErr := s.execAggParallelSecondary(
					pOut, hdrPos, snap, startKey, endKey, grouped,
					specSlice, needSumID, needSumBucket, recordBytes, wantHelpers,
				)
				if handled {
					return pOut, pErr
				}
			}
		}
	}

	// Grouped secondary scan (serial or fallback from parallel overflow):
	// always goes through paginated agg cursor (1-RTT cursor_id=0 when <= 1 page!).
	if grouped == 1 {
		resp, tookSnap, err := s.openAggCursor(out, snap, lo, hi, specs, numSpecs, recordBytes, needSumID, needSumBucket)
		if tookSnap {
			snap = nil // ownership transferred to cursorSlot (already closed if terminal)
		}
		return resp, err
	}

	// Ungrouped scans always return exactly 1 row (never paginate).
	hdrPos := len(out)
	out = add64(out, 0) // cursor_id = 0
	out = add64(out, 0) // rows_scanned
	out = add32(out, 0) // num_groups

	var it td.Iterator
	var err error
	if oneshot {
		it, err = snap.Iterator(startKey, endKey)
	} else {
		it, err = s.tx.Iterator(startKey, endKey)
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()

	// Ungrouped primary scan.
	if indexKind == primary {
		var rowsScanned uint64
		var count, firstID, lastID int64
		var sumIDHi int64
		var sumIDLo uint64
		var scanErr error

		err := scanKeys(it, func(k []byte) bool {
			if len(k) != 9 || k[0] != primary {
				scanErr = errBadIndexedKey
				return false
			}
			id := decodeInt64(k[1:9])
			if count == 0 {
				firstID = id
			}
			lastID = id
			count++
			if needSumID {
				sumIDHi, sumIDLo = addInt128(sumIDHi, sumIDLo, id)
			}
			rowsScanned++
			return true
		})
		if scanErr != nil {
			return nil, scanErr
		}
		if err != nil {
			return nil, err
		}
		le.PutUint64(out[hdrPos+8:hdrPos+16], rowsScanned)
		le.PutUint32(out[hdrPos+16:hdrPos+20], 1)
		if count == 0 {
			out = appendAggEmptyUngrouped(out, specSlice)
		} else {
			out = appendAggRow(out, specSlice, 0, count, firstID, lastID, 0, 0, sumIDHi, sumIDLo, 0, 0)
		}
		return out, nil
	}

	// Ungrouped secondary (bucket, id) scan.
	res := scanUngroupedSecondary(it, needSumID, needSumBucket)
	if res.err != nil {
		return nil, res.err
	}
	le.PutUint64(out[hdrPos+8:hdrPos+16], res.rowsScanned)
	le.PutUint32(out[hdrPos+16:hdrPos+20], 1)
	if !res.hasAny {
		out = appendAggEmptyUngrouped(out, specSlice)
	} else {
		out = appendAggRow(out, specSlice, 0, res.totalCount, res.minID, res.maxID, res.firstBucket, res.lastBucket, res.sumIDHi, res.sumIDLo, res.sumBucketHi, res.sumBucketLo)
	}
	return out, nil
}
