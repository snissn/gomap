package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

func nativeParInsertDataset(tb testing.TB, col *Collection, format DocumentFormat, count int) int64 {
	tb.Helper()
	const batchSize = 256
	ids := make([][]byte, 0, batchSize)
	docs := make([][]byte, 0, batchSize)
	var sum int64
	for i := 0; i < count; i++ {
		id := []byte(fmt.Sprintf("doc-%06d", i))
		score := int64((i%97)+1) * 3
		sum += score
		raw := []byte(fmt.Sprintf(`{"user":{"name":"user-%06d"},"score":%d,"pad":"%096d"}`, i, score, i))
		var doc []byte
		if format == DocumentFormatTemplateV1 {
			enc, err := EncodeTemplateV1DocumentJSON(raw)
			if err != nil {
				tb.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
			}
			doc = enc
		} else {
			doc = raw
		}
		ids = append(ids, id)
		docs = append(docs, doc)
		if len(ids) == batchSize {
			if _, err := col.InsertBatch(ids, docs); err != nil {
				tb.Fatalf("InsertBatch: %v", err)
			}
			ids = ids[:0]
			docs = docs[:0]
		}
	}
	if len(ids) > 0 {
		if _, err := col.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("InsertBatch tail: %v", err)
		}
	}
	return sum
}

func nativeParCollectScan(t *testing.T, col *Collection, ctx context.Context, opts ParallelRowScanOptions) (map[string]string, int) {
	t.Helper()
	var mu sync.Mutex
	got := make(map[string]string)
	var workerCalls atomic.Int64
	err := col.ScanBorrowedDocumentsParallel(ctx, opts, func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error {
		workerCalls.Add(1)
		local := make(map[string]string)
		for {
			rec, ok, err := next()
			if err != nil {
				return err
			}
			if !ok {
				break
			}
			k := string(rec.ID)
			if _, dup := local[k]; dup {
				return fmt.Errorf("worker %d saw duplicate key %q", workerID, k)
			}
			local[k] = string(rec.Document)
		}
		mu.Lock()
		defer mu.Unlock()
		for k, v := range local {
			if _, dup := got[k]; dup {
				return fmt.Errorf("duplicate key %q across workers", k)
			}
			got[k] = v
		}
		return nil
	})
	if err != nil {
		t.Fatalf("ScanBorrowedDocumentsParallel(%+v): %v", opts, err)
	}
	return got, int(workerCalls.Load())
}

func nativeParCollectSequential(t *testing.T, col *Collection, startID, endID []byte) map[string]string {
	t.Helper()
	want := make(map[string]string)
	_, err := col.ScanBorrowedDocumentsFunc(1<<30, func(rec BorrowedDocumentRecord) (bool, error) {
		if len(startID) > 0 && bytes.Compare(rec.ID, startID) < 0 {
			return true, nil
		}
		if len(endID) > 0 && bytes.Compare(rec.ID, endID) >= 0 {
			return false, nil
		}
		want[string(rec.ID)] = string(rec.Document)
		return true, nil
	})
	if err != nil {
		t.Fatalf("ScanBorrowedDocumentsFunc: %v", err)
	}
	return want
}

func nativeParAssertEqual(t *testing.T, got, want map[string]string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("doc count got=%d want=%d", len(got), len(want))
	}
	for k, wv := range want {
		gv, ok := got[k]
		if !ok {
			t.Fatalf("missing key %q", k)
		}
		if gv != wv {
			t.Fatalf("key %q: got %q want %q", k, gv, wv)
		}
	}
}

func TestScanBorrowedDocumentsParallel_NativeCommandWAL_ParityBoundsTombstonesAndTemplateClone(t *testing.T) {
	formats := []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1}
	thresholds := []int{4096, 1}
	const numDocs = 2000

	for _, format := range formats {
		for _, threshold := range thresholds {
			name := fmt.Sprintf("fmt_%s_ptr_%d", format, threshold)
			t.Run(name, func(t *testing.T) {
				owner, manager, col := openBorrowedScanFixture(t, t.TempDir(), true, threshold, format, true)
				defer func() {
					_ = manager.Close()
					_ = owner.Close()
				}()

				wantTotalSum := nativeParInsertDataset(t, col, format, numDocs)

				// Delete every 11th doc to exercise persisted tombstones.
				var deletedSum int64
				var liveCount int64
				for i := 0; i < numDocs; i++ {
					score := int64((i%97)+1) * 3
					if i%11 == 0 {
						if err := col.Delete([]byte(fmt.Sprintf("doc-%06d", i))); err != nil {
							t.Fatalf("Delete(%d): %v", i, err)
						}
						deletedSum += score
					} else {
						liveCount++
					}
				}
				wantLiveSum := wantTotalSum - deletedSum

				if err := owner.Checkpoint(); err != nil {
					t.Fatalf("Checkpoint: %v", err)
				}

				// Full scan parity: workers=1 vs workers=8 vs sequential.
				wantFull := nativeParCollectSequential(t, col, nil, nil)
				got1, calls1 := nativeParCollectScan(t, col, context.Background(), ParallelRowScanOptions{Workers: 1})
				if calls1 != 1 {
					t.Fatalf("workers=1 invoked %d worker calls, want 1", calls1)
				}
				nativeParAssertEqual(t, got1, wantFull)

				got8, calls8 := nativeParCollectScan(t, col, context.Background(), ParallelRowScanOptions{Workers: 8})
				if calls8 <= 1 {
					t.Fatalf("workers=8 on clean persisted native cut invoked only %d worker(s), want >1", calls8)
				}
				nativeParAssertEqual(t, got8, wantFull)

				// Bounded ranges: [start, end), start-only, end-only, empty.
				bounds := []struct {
					name  string
					start []byte
					end   []byte
				}{
					{name: "mid", start: []byte("doc-000300"), end: []byte("doc-001500")},
					{name: "start_only", start: []byte("doc-001200"), end: nil},
					{name: "end_only", start: nil, end: []byte("doc-000600")},
					{name: "empty_after", start: []byte("doc-999999"), end: nil},
				}
				for _, b := range bounds {
					wantRange := nativeParCollectSequential(t, col, b.start, b.end)
					gotRange, _ := nativeParCollectScan(t, col, context.Background(), ParallelRowScanOptions{
						Workers: 8,
						StartID: b.start,
						EndID:   b.end,
					})
					nativeParAssertEqual(t, gotRange, wantRange)
				}

				// Concurrent RowFieldProjector.Clone() across 8 workers (including TemplateV1 resolution).
				baseProj, err := col.NewRowFieldProjector([]string{"user.name", "score"}, RowFieldProjectorOptions{})
				if err != nil {
					t.Fatalf("NewRowFieldProjector: %v", err)
				}
				defer func() { _ = baseProj.Close() }()

				var projSum atomic.Int64
				var projCount atomic.Int64
				var projWorkers atomic.Int64
				err = col.ScanBorrowedDocumentsParallel(context.Background(), ParallelRowScanOptions{Workers: 8}, func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error {
					projWorkers.Add(1)
					proj, err := baseProj.Clone()
					if err != nil {
						return err
					}
					defer func() { _ = proj.Close() }()
					out := make([]ProjectedScalar, 2)
					var localSum, localCount int64
					for {
						rec, ok, err := next()
						if err != nil {
							return err
						}
						if !ok {
							break
						}
						matched, err := proj.Extract(rec.Document, out)
						if err != nil {
							return err
						}
						if !matched {
							return fmt.Errorf("worker %d: projector did not match doc %q", workerID, string(rec.ID))
						}
						if out[0].Kind != ProjectedScalarString || out[1].Kind != ProjectedScalarInt64 {
							return fmt.Errorf("worker %d: unexpected kinds %v, %v", workerID, out[0].Kind, out[1].Kind)
						}
						localSum += out[1].Int64
						localCount++
					}
					projSum.Add(localSum)
					projCount.Add(localCount)
					return nil
				})
				if err != nil {
					t.Fatalf("ScanBorrowedDocumentsParallel with RowFieldProjector.Clone: %v", err)
				}
				if projWorkers.Load() <= 1 {
					t.Fatalf("projector scan invoked %d worker(s), want >1", projWorkers.Load())
				}
				if projCount.Load() != liveCount || projSum.Load() != wantLiveSum {
					t.Fatalf("projector got count=%d sum=%d want count=%d sum=%d", projCount.Load(), projSum.Load(), liveCount, wantLiveSum)
				}
			})
		}
	}
}

func TestScanBorrowedDocumentsParallel_NativeCommandWAL_MemoryLayersFallback(t *testing.T) {
	owner, manager, col := openBorrowedScanFixture(t, t.TempDir(), true, 1, DocumentFormatJSON, true)
	defer func() {
		_ = manager.Close()
		_ = owner.Close()
	}()

	const baseDocs = 1500
	nativeParInsertDataset(t, col, DocumentFormatJSON, baseDocs)
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(1): %v", err)
	}

	// Clean persisted cut uses parallel workers.
	_, cleanCalls := nativeParCollectScan(t, col, context.Background(), ParallelRowScanOptions{Workers: 8})
	if cleanCalls <= 1 {
		t.Fatalf("clean cut expected >1 workers, got %d", cleanCalls)
	}

	// Add uncommitted/pending writes (insert, update, delete) without checkpointing.
	if _, err := col.Insert([]byte("doc-900001"), []byte(`{"user":{"name":"pending-new"},"score":777}`)); err != nil {
		t.Fatalf("Insert pending: %v", err)
	}
	if _, err := col.Replace([]byte("doc-000100"), []byte(`{"user":{"name":"pending-updated"},"score":888}`)); err != nil {
		t.Fatalf("Replace pending: %v", err)
	}
	if err := col.Delete([]byte("doc-000200")); err != nil {
		t.Fatalf("Delete pending: %v", err)
	}

	wantPending := nativeParCollectSequential(t, col, nil, nil)
	gotPending, pendingCalls := nativeParCollectScan(t, col, context.Background(), ParallelRowScanOptions{Workers: 8})
	if pendingCalls != 1 {
		t.Fatalf("pending memory-layer cut expected single-worker fallback (1), got %d", pendingCalls)
	}
	nativeParAssertEqual(t, gotPending, wantPending)

	// After checkpointing again, parallel scan resumes with exact parity.
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(2): %v", err)
	}
	gotAfter, afterCalls := nativeParCollectScan(t, col, context.Background(), ParallelRowScanOptions{Workers: 8})
	if afterCalls <= 1 {
		t.Fatalf("post-checkpoint cut expected >1 workers, got %d", afterCalls)
	}
	nativeParAssertEqual(t, gotAfter, wantPending)
}

func TestScanBorrowedDocumentsParallel_NativeCommandWAL_ContextCancellation(t *testing.T) {
	owner, manager, col := openBorrowedScanFixture(t, t.TempDir(), true, 1, DocumentFormatJSON, true)
	defer func() {
		_ = manager.Close()
		_ = owner.Close()
	}()

	nativeParInsertDataset(t, col, DocumentFormatJSON, 2500)
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Context cancellation mid-scan.
	ctx, cancel := context.WithCancel(context.Background())
	var seen atomic.Int64
	err := col.ScanBorrowedDocumentsParallel(ctx, ParallelRowScanOptions{Workers: 8}, func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error {
		for {
			_, ok, err := next()
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
			if seen.Add(1) == 50 {
				cancel()
			}
		}
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("context cancel: got %v want context.Canceled", err)
	}

	// Worker error propagation cancels sibling workers.
	sentinel := errors.New("native-par-sentinel")
	var seenErr atomic.Int64
	err = col.ScanBorrowedDocumentsParallel(context.Background(), ParallelRowScanOptions{Workers: 8}, func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error {
		for {
			_, ok, err := next()
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
			if seenErr.Add(1) == 40 {
				return sentinel
			}
		}
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("worker sentinel error: got %v want %v", err, sentinel)
	}
}

func BenchmarkScanBorrowedDocumentsParallel_NativeCommandWAL(b *testing.B) {
	const numDocs = 50000
	owner, manager, col := openBorrowedScanFixture(b, b.TempDir(), true, 1, DocumentFormatJSON, true)
	defer func() {
		_ = manager.Close()
		_ = owner.Close()
	}()

	wantSum := nativeParInsertDataset(b, col, DocumentFormatJSON, numDocs)
	if err := owner.Checkpoint(); err != nil {
		b.Fatalf("Checkpoint: %v", err)
	}

	baseProj, err := col.NewRowFieldProjector([]string{"user.name", "score"}, RowFieldProjectorOptions{})
	if err != nil {
		b.Fatalf("NewRowFieldProjector: %v", err)
	}
	defer func() { _ = baseProj.Close() }()

	for _, workers := range []int{1, 8, 16} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var totalRows atomic.Int64
				var totalScore atomic.Int64
				err := col.ScanBorrowedDocumentsParallel(context.Background(), ParallelRowScanOptions{Workers: workers}, func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error {
					proj, err := baseProj.Clone()
					if err != nil {
						return err
					}
					defer func() { _ = proj.Close() }()
					out := make([]ProjectedScalar, 2)
					var localRows, localScore int64
					for {
						rec, ok, err := next()
						if err != nil {
							return err
						}
						if !ok {
							break
						}
						matched, err := proj.Extract(rec.Document, out)
						if err != nil {
							return err
						}
						if matched {
							localScore += out[1].Int64
						}
						localRows++
					}
					totalRows.Add(localRows)
					totalScore.Add(localScore)
					return nil
				})
				if err != nil {
					b.Fatalf("ScanBorrowedDocumentsParallel(workers=%d): %v", workers, err)
				}
				if totalRows.Load() != numDocs || totalScore.Load() != wantSum {
					b.Fatalf("got rows=%d score=%d want rows=%d score=%d", totalRows.Load(), totalScore.Load(), numDocs, wantSum)
				}
			}
		})
	}
}
