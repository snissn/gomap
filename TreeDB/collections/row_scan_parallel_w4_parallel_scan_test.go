package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestScanBorrowedDocumentsParallelPartitions_OrderParityAndEarlyStop(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()

	mgr := NewCollectionManager(db)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "items"}); err != nil {
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("open collection: %v", err)
	}

	const totalDocs = 3000
	const batchSize = 200
	for start := 0; start < totalDocs; start += batchSize {
		end := min(start+batchSize, totalDocs)
		ids := make([][]byte, 0, end-start)
		docs := make([][]byte, 0, end-start)
		for i := start; i < end; i++ {
			ids = append(ids, []byte(fmt.Sprintf("k-%06d", i)))
			docs = append(docs, []byte(fmt.Sprintf(`{"_id":"k-%06d","v":%d,"pad":"0123456789abcdef0123456789abcdef"}`, i, i)))
		}
		insertDocBatch(t, col, ids, docs)
	}

	// Delete every 7th document to exercise tombstones across partitions.
	for i := 0; i < totalDocs; i += 7 {
		if err := col.Delete([]byte(fmt.Sprintf("k-%06d", i))); err != nil {
			t.Fatalf("delete %d: %v", i, err)
		}
	}

	// Collect sequential ground truth.
	var seqIDs [][]byte
	var seqDocs [][]byte
	truncated, err := col.ScanBorrowedDocumentsFunc(totalDocs*2, func(rec BorrowedDocumentRecord) (bool, error) {
		seqIDs = append(seqIDs, bytes.Clone(rec.ID))
		seqDocs = append(seqDocs, bytes.Clone(rec.Document))
		return true, nil
	})
	if err != nil {
		t.Fatalf("sequential scan: %v", err)
	}
	if truncated {
		t.Fatalf("unexpected truncation")
	}

	// 1. Full parallel partitioned scan must match sequential ID and document order exactly.
	var (
		initOnce   sync.Once
		gotParts   int
		partIDs    [][][]byte
		partDocs   [][][]byte
		partCounts []atomic.Int64
	)
	err = col.ScanBorrowedDocumentsParallelPartitions(context.Background(), ParallelRowScanOptions{
		Workers:       4,
		MinPartitions: 2,
	}, func(partitionID, numPartitions int, next func() (BorrowedDocumentRecord, bool, error)) error {
		initOnce.Do(func() {
			gotParts = numPartitions
			partIDs = make([][][]byte, numPartitions)
			partDocs = make([][][]byte, numPartitions)
			partCounts = make([]atomic.Int64, numPartitions)
		})
		partCounts[partitionID].Add(1)
		for {
			rec, ok, err := next()
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
			partIDs[partitionID] = append(partIDs[partitionID], bytes.Clone(rec.ID))
			partDocs[partitionID] = append(partDocs[partitionID], bytes.Clone(rec.Document))
		}
	})
	if err != nil {
		t.Fatalf("parallel partitioned scan: %v", err)
	}
	if gotParts < 2 {
		t.Fatalf("expected >= 2 partitions, got %d", gotParts)
	}
	var mergedIDs, mergedDocs [][]byte
	for p := 0; p < gotParts; p++ {
		if c := partCounts[p].Load(); c != 1 {
			t.Fatalf("partition %d invoked %d times, want 1", p, c)
		}
		mergedIDs = append(mergedIDs, partIDs[p]...)
		mergedDocs = append(mergedDocs, partDocs[p]...)
	}
	if len(mergedIDs) != len(seqIDs) {
		t.Fatalf("merged len=%d want %d", len(mergedIDs), len(seqIDs))
	}
	for i := range seqIDs {
		if !bytes.Equal(mergedIDs[i], seqIDs[i]) {
			t.Fatalf("id[%d]=%q want %q", i, mergedIDs[i], seqIDs[i])
		}
		if !bytes.Equal(mergedDocs[i], seqDocs[i]) {
			t.Fatalf("doc[%d] mismatch", i)
		}
	}

	// 2. ErrStopParallelPartitionScan cancels remaining work cleanly and returns nil.
	var scanned atomic.Int64
	err = col.ScanBorrowedDocumentsParallelPartitions(context.Background(), ParallelRowScanOptions{
		Workers:       4,
		MinPartitions: 2,
	}, func(partitionID, numPartitions int, next func() (BorrowedDocumentRecord, bool, error)) error {
		for {
			_, ok, err := next()
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
			if scanned.Add(1) >= 20 {
				return ErrStopParallelPartitionScan
			}
		}
	})
	if err != nil {
		t.Fatalf("early stop returned err=%v want nil", err)
	}

	// 3. MinPartitions higher than available partitions falls back to single partition (0, 1).
	var fallbackParts int
	err = col.ScanBorrowedDocumentsParallelPartitions(context.Background(), ParallelRowScanOptions{
		Workers:       4,
		MinPartitions: 10000,
	}, func(partitionID, numPartitions int, next func() (BorrowedDocumentRecord, bool, error)) error {
		fallbackParts = numPartitions
		if partitionID != 0 || numPartitions != 1 {
			return fmt.Errorf("unexpected fallback partition (%d, %d)", partitionID, numPartitions)
		}
		return ErrStopParallelPartitionScan
	})
	if err != nil {
		t.Fatalf("fallback scan err=%v", err)
	}
	if fallbackParts != 1 {
		t.Fatalf("fallbackParts=%d want 1", fallbackParts)
	}

	// 4. Context cancellation propagates context.Canceled.
	ctx, cancel := context.WithCancel(context.Background())
	var seenBeforeCancel atomic.Int64
	err = col.ScanBorrowedDocumentsParallelPartitions(ctx, ParallelRowScanOptions{
		Workers:       4,
		MinPartitions: 2,
	}, func(partitionID, numPartitions int, next func() (BorrowedDocumentRecord, bool, error)) error {
		for {
			_, ok, err := next()
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
			if seenBeforeCancel.Add(1) == 50 {
				cancel()
			}
		}
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled scan err=%v want context.Canceled", err)
	}

	// 5. ProbeFirstPartition stops after partition 0 without invoking partitions 1..N-1.
	var probeInvocations atomic.Int64
	err = col.ScanBorrowedDocumentsParallelPartitions(context.Background(), ParallelRowScanOptions{
		Workers:             4,
		MinPartitions:       2,
		ProbeFirstPartition: true,
	}, func(partitionID, numPartitions int, next func() (BorrowedDocumentRecord, bool, error)) error {
		probeInvocations.Add(1)
		if partitionID != 0 {
			return fmt.Errorf("unexpected speculative partition %d invoked when partition 0 stopped early", partitionID)
		}
		if numPartitions < 2 {
			return fmt.Errorf("expected >= 2 partitions, got %d", numPartitions)
		}
		return ErrStopParallelPartitionScan
	})
	if err != nil {
		t.Fatalf("probe early stop err=%v want nil", err)
	}
	if got := probeInvocations.Load(); got != 1 {
		t.Fatalf("probe early stop invoked %d partitions, want 1", got)
	}

	// 6. ProbeFirstPartition fans out partitions 1..N-1 with exact parity when partition 0 continues.
	var (
		probeInitOnce sync.Once
		probeParts    int
		probePartIDs  [][][]byte
		probeCounts   []atomic.Int64
	)
	err = col.ScanBorrowedDocumentsParallelPartitions(context.Background(), ParallelRowScanOptions{
		Workers:             4,
		MinPartitions:       2,
		ProbeFirstPartition: true,
	}, func(partitionID, numPartitions int, next func() (BorrowedDocumentRecord, bool, error)) error {
		probeInitOnce.Do(func() {
			probeParts = numPartitions
			probePartIDs = make([][][]byte, numPartitions)
			probeCounts = make([]atomic.Int64, numPartitions)
		})
		probeCounts[partitionID].Add(1)
		for {
			rec, ok, err := next()
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
			probePartIDs[partitionID] = append(probePartIDs[partitionID], bytes.Clone(rec.ID))
		}
	})
	if err != nil {
		t.Fatalf("probe full scan err=%v", err)
	}
	if probeParts < 2 {
		t.Fatalf("expected >= 2 partitions, got %d", probeParts)
	}
	var probeMergedIDs [][]byte
	for p := 0; p < probeParts; p++ {
		if c := probeCounts[p].Load(); c != 1 {
			t.Fatalf("probe partition %d invoked %d times, want 1", p, c)
		}
		probeMergedIDs = append(probeMergedIDs, probePartIDs[p]...)
	}
	if len(probeMergedIDs) != len(seqIDs) {
		t.Fatalf("probe merged len=%d want %d", len(probeMergedIDs), len(seqIDs))
	}
	for i := range seqIDs {
		if !bytes.Equal(probeMergedIDs[i], seqIDs[i]) {
			t.Fatalf("probe id[%d]=%q want %q", i, probeMergedIDs[i], seqIDs[i])
		}
	}
}
