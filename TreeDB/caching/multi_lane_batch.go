package caching

import (
	"sync"

	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/page"
)

type laneValueLogBatch struct {
	laneID      int
	idxs        []int
	records     []valuelog.Record
	safeNoClear bool
	ptrs        []page.ValuePtr
	err         error
}

type multiLanePointerScratch struct {
	laneCounts    []int
	laneBatches   []laneValueLogBatch
	activeLaneIDs []int
	allIdxs       []int
}

var multiLanePointerScratchPool = sync.Pool{
	New: func() any {
		return &multiLanePointerScratch{}
	},
}

func getMultiLanePointerScratch(numLanes, eligibleCount int) *multiLanePointerScratch {
	s := multiLanePointerScratchPool.Get().(*multiLanePointerScratch)
	if cap(s.laneCounts) < numLanes {
		s.laneCounts = make([]int, numLanes)
	} else {
		s.laneCounts = s.laneCounts[:numLanes]
		clear(s.laneCounts)
	}
	if cap(s.laneBatches) < numLanes {
		s.laneBatches = make([]laneValueLogBatch, numLanes)
	} else {
		s.laneBatches = s.laneBatches[:numLanes]
	}
	if cap(s.activeLaneIDs) < numLanes {
		s.activeLaneIDs = make([]int, 0, numLanes)
	} else {
		s.activeLaneIDs = s.activeLaneIDs[:0]
	}
	if cap(s.allIdxs) < eligibleCount {
		s.allIdxs = make([]int, eligibleCount)
	} else {
		s.allIdxs = s.allIdxs[:eligibleCount]
	}
	return s
}

func putMultiLanePointerScratch(s *multiLanePointerScratch) {
	if s == nil {
		return
	}
	for _, laneID := range s.activeLaneIDs {
		lb := &s.laneBatches[laneID]
		if lb.records != nil {
			if lb.safeNoClear {
				putValueLogRecordsNoClear(lb.records)
			} else {
				putValueLogRecords(lb.records)
			}
			lb.records = nil
		}
		if lb.ptrs != nil {
			putValueLogPtrs(lb.ptrs)
			lb.ptrs = nil
		}
		lb.idxs = nil
		lb.err = nil
		lb.safeNoClear = false
	}
	s.activeLaneIDs = s.activeLaneIDs[:0]
	const maxPooledIdxsCap = 1 << 16 // 64K ints (~512 KiB)
	if cap(s.allIdxs) > maxPooledIdxsCap {
		s.allIdxs = nil
	} else {
		s.allIdxs = s.allIdxs[:0]
	}
	multiLanePointerScratchPool.Put(s)
}

func (b *Batch) writeMultiLaneValueLogPointers(
	eligibleIdxs []int,
	shardIdxs []int,
	rids []uint64,
	durability journalDurability,
	debugPtr bool,
	materializeCommandWALPointers bool,
) error {
	numLanes := len(b.db.lanes)
	scratch := getMultiLanePointerScratch(numLanes, len(eligibleIdxs))
	defer putMultiLanePointerScratch(scratch)

	laneCounts := scratch.laneCounts
	for _, idx := range eligibleIdxs {
		laneID := b.db.laneForShardIndex(shardIdxs[idx])
		if laneID < 0 || laneID >= numLanes {
			laneID = 0
		}
		laneCounts[laneID]++
	}

	laneBatches := scratch.laneBatches
	activeLaneIDs := scratch.activeLaneIDs
	idxOffset := 0
	for laneID, count := range laneCounts {
		if count == 0 {
			continue
		}
		lb := &laneBatches[laneID]
		lb.laneID = laneID
		lb.idxs = scratch.allIdxs[idxOffset : idxOffset : idxOffset+count]
		idxOffset += count
		lb.records = getValueLogRecordsCap(count)
		lb.safeNoClear = true
		lb.ptrs = nil
		lb.err = nil
		activeLaneIDs = append(activeLaneIDs, laneID)
	}
	scratch.activeLaneIDs = activeLaneIDs

	for _, idx := range eligibleIdxs {
		op := &b.entries[idx]
		rid := b.db.nextRID.Add(1)
		if rids != nil {
			rids[idx] = rid
		}
		laneID := b.db.laneForShardIndex(shardIdxs[idx])
		if laneID < 0 || laneID >= numLanes {
			laneID = 0
		}
		lb := &laneBatches[laneID]
		payload := op.Value
		if lb.safeNoClear && (len(payload) > 64 || cap(payload) > 64) {
			lb.safeNoClear = false
		}
		lb.idxs = append(lb.idxs, idx)
		lb.records = append(lb.records, valuelog.Record{RID: rid, Value: payload})
	}

	if len(activeLaneIDs) == 1 {
		lb := &laneBatches[activeLaneIDs[0]]
		lb.ptrs, lb.err = b.db.appendValueLogForRecords(&b.db.lanes[lb.laneID], lb.records, durability)
	} else if len(activeLaneIDs) > 1 {
		var wg sync.WaitGroup
		wg.Add(len(activeLaneIDs) - 1)
		for _, laneID := range activeLaneIDs[1:] {
			lb := &laneBatches[laneID]
			go func(batch *laneValueLogBatch) {
				defer wg.Done()
				batch.ptrs, batch.err = b.db.appendValueLogForRecords(&b.db.lanes[batch.laneID], batch.records, durability)
			}(lb)
		}
		first := &laneBatches[activeLaneIDs[0]]
		first.ptrs, first.err = b.db.appendValueLogForRecords(&b.db.lanes[first.laneID], first.records, durability)
		wg.Wait()
	}

	for _, laneID := range activeLaneIDs {
		lb := &laneBatches[laneID]
		if lb.err != nil {
			return lb.err
		}
	}

	for _, laneID := range activeLaneIDs {
		lb := &laneBatches[laneID]
		if len(lb.ptrs) != len(lb.idxs) {
			if debugPtr {
				b.db.debugPtrNoPtr.Add(int64(len(lb.idxs)))
			}
			continue
		}
		for i, idx := range lb.idxs {
			op := &b.entries[idx]
			op.ValuePtr = lb.ptrs[i]
			op.IsPtr = true
			if b.db.cow == nil && !materializeCommandWALPointers {
				op.Value = nil
			}
		}
		if debugPtr {
			b.db.debugPtrUsed.Add(int64(len(lb.idxs)))
		}
		retainPath := b.db.currentValueLogPath(&b.db.lanes[lb.laneID])
		if retainPath != "" {
			b.db.markValueLogRetain(retainPath)
		}
		putValueLogPtrs(lb.ptrs)
		lb.ptrs = nil
	}
	return nil
}
