package main

import (
	"errors"
	"math/bits"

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

	maxAggSpecs = 32
)

var errAggFrameOverflow = errors.New("aggregate result exceeds IPC frame limit")

type aggSpec struct {
	op  byte
	col byte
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

	hdrPos := len(out)
	out = add64(out, 0)
	out = add32(out, 0)

	if lo > hi {
		if grouped == 0 {
			le.PutUint32(out[hdrPos+8:hdrPos+12], 1)
			out = appendAggEmptyUngrouped(out, specSlice)
		}
		return out, nil
	}

	startKey, endKey := s.rangeBounds(indexKind, lo, hi)
	var snap td.Snapshot
	var it td.Iterator
	var err error
	if oneshot {
		snap = s.db.AcquireSnapshot()
		if snap == nil {
			return nil, errSnapshotUnavailable
		}
		defer func() { _ = snap.Close() }()
		it, err = snap.Iterator(startKey, endKey)
	} else {
		it, err = s.tx.Iterator(startKey, endKey)
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()

	const maxBody = maxFrame - frameHeaderLen

	if grouped == 1 {
		var rowsScanned uint64
		var numGroups uint32
		var hasGroup bool
		var curBucket, groupCount, firstID, lastID int64
		var sumIDHi int64
		var sumIDLo uint64

		for ; it.Valid(); it.Next() {
			k := it.Key()
			if len(k) != 17 || k[0] != secondary {
				return nil, errBadIndexedKey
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
				if len(out)-frameHeaderLen+recordBytes > maxBody {
					return nil, errAggFrameOverflow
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
		}
		if err := it.Error(); err != nil {
			return nil, err
		}
		if hasGroup {
			if len(out)-frameHeaderLen+recordBytes > maxBody {
				return nil, errAggFrameOverflow
			}
			var sumBHi int64
			var sumBLo uint64
			if needSumBucket {
				sumBHi, sumBLo = mul64Signed(groupCount, curBucket)
			}
			out = appendAggRow(out, specSlice, curBucket, groupCount, firstID, lastID, curBucket, curBucket, sumIDHi, sumIDLo, sumBHi, sumBLo)
			numGroups++
		}
		le.PutUint64(out[hdrPos:hdrPos+8], rowsScanned)
		le.PutUint32(out[hdrPos+8:hdrPos+12], numGroups)
		return out, nil
	}

	// Ungrouped aggregation.
	if indexKind == primary {
		var rowsScanned uint64
		var count, firstID, lastID int64
		var sumIDHi int64
		var sumIDLo uint64

		for ; it.Valid(); it.Next() {
			k := it.Key()
			if len(k) != 9 || k[0] != primary {
				return nil, errBadIndexedKey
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
		}
		if err := it.Error(); err != nil {
			return nil, err
		}
		le.PutUint64(out[hdrPos:hdrPos+8], rowsScanned)
		le.PutUint32(out[hdrPos+8:hdrPos+12], 1)
		if count == 0 {
			out = appendAggEmptyUngrouped(out, specSlice)
		} else {
			out = appendAggRow(out, specSlice, 0, count, firstID, lastID, 0, 0, sumIDHi, sumIDLo, 0, 0)
		}
		return out, nil
	}

	// Ungrouped secondary (bucket, id) scan.
	var rowsScanned uint64
	var totalCount int64
	var hasRun bool
	var curBucket, runCount, runFirstID, runLastID int64
	var firstBucket, lastBucket int64
	var minID, maxID int64
	var hasMinMax bool
	var sumIDHi, sumBucketHi int64
	var sumIDLo, sumBucketLo uint64

	for ; it.Valid(); it.Next() {
		k := it.Key()
		if len(k) != 17 || k[0] != secondary {
			return nil, errBadIndexedKey
		}
		b := decodeInt64(k[1:9])
		id := decodeInt64(k[9:17])
		if !hasRun {
			hasRun = true
			firstBucket = b
			curBucket = b
			runFirstID = id
			runLastID = id
			runCount = 1
		} else if b != curBucket {
			if !hasMinMax {
				minID = runFirstID
				maxID = runLastID
				hasMinMax = true
			} else {
				if runFirstID < minID {
					minID = runFirstID
				}
				if runLastID > maxID {
					maxID = runLastID
				}
			}
			if needSumBucket {
				bHi, bLo := mul64Signed(runCount, curBucket)
				sumBucketHi, sumBucketLo = addInt128Pair(sumBucketHi, sumBucketLo, bHi, bLo)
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
			sumIDHi, sumIDLo = addInt128(sumIDHi, sumIDLo, id)
		}
		totalCount++
		rowsScanned++
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	le.PutUint64(out[hdrPos:hdrPos+8], rowsScanned)
	le.PutUint32(out[hdrPos+8:hdrPos+12], 1)
	if !hasRun {
		out = appendAggEmptyUngrouped(out, specSlice)
		return out, nil
	}
	lastBucket = curBucket
	if !hasMinMax {
		minID = runFirstID
		maxID = runLastID
	} else {
		if runFirstID < minID {
			minID = runFirstID
		}
		if runLastID > maxID {
			maxID = runLastID
		}
	}
	if needSumBucket {
		bHi, bLo := mul64Signed(runCount, curBucket)
		sumBucketHi, sumBucketLo = addInt128Pair(sumBucketHi, sumBucketLo, bHi, bLo)
	}
	out = appendAggRow(out, specSlice, 0, totalCount, minID, maxID, firstBucket, lastBucket, sumIDHi, sumIDLo, sumBucketHi, sumBucketLo)
	return out, nil
}
