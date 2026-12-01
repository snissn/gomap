package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func encodeParallelTestDocForFormat(t *testing.T, format DocumentFormat, jsonDoc []byte) []byte {
	t.Helper()
	switch format {
	case DocumentFormatJSON:
		return jsonDoc
	case DocumentFormatTemplateV1:
		enc, err := EncodeTemplateV1DocumentJSON(jsonDoc)
		if err != nil {
			t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
		}
		return enc
	case DocumentFormatBSON:
		var m bson.M
		if err := bson.UnmarshalExtJSON(jsonDoc, false, &m); err != nil {
			t.Fatalf("UnmarshalExtJSON: %v", err)
		}
		enc, err := bson.Marshal(m)
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		return enc
	default:
		t.Fatalf("unsupported format %q", format)
		return nil
	}
}

func insertDocBatch(tb testing.TB, col *Collection, ids, docs [][]byte) {
	tb.Helper()
	if _, err := col.InsertBatch(ids, docs); err != nil {
		tb.Fatalf("InsertBatch: %v", err)
	}
}

func collectParallelScanMap(t *testing.T, col *Collection, ctx context.Context, opts ParallelRowScanOptions) (map[string]string, int) {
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

func collectSequentialRangeMap(t *testing.T, col *Collection, startID, endID []byte) map[string]string {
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

func assertDocMapEqual(t *testing.T, got, want map[string]string) {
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

func TestScanBorrowedDocumentsParallel_ValidationAndEmpty(t *testing.T) {
	var nilCol *Collection
	if err := nilCol.ScanBorrowedDocumentsParallel(context.Background(), ParallelRowScanOptions{}, func(int, func() (BorrowedDocumentRecord, bool, error)) error {
		return nil
	}); !errors.Is(err, errCollectionNil) {
		t.Fatalf("nil collection: got %v want %v", err, errCollectionNil)
	}

	owner, manager, col := openBorrowedScanFixture(t, t.TempDir(), false, 128, DocumentFormatJSON, true)
	defer func() {
		_ = manager.Close()
		_ = owner.Close()
	}()

	if err := col.ScanBorrowedDocumentsParallel(context.Background(), ParallelRowScanOptions{}, nil); err == nil {
		t.Fatalf("expected error for nil workerFn")
	}

	// Empty collection.
	got, _ := collectParallelScanMap(t, col, nil, ParallelRowScanOptions{Workers: 0})
	if len(got) != 0 {
		t.Fatalf("empty collection got %d rows", len(got))
	}

	// Single-row collection.
	if _, err := col.Insert([]byte("only-1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("PutDocument: %v", err)
	}
	got, _ = collectParallelScanMap(t, col, context.Background(), ParallelRowScanOptions{Workers: 8})
	assertDocMapEqual(t, got, map[string]string{"only-1": `{"v":1}`})

	// start >= end returns empty without error.
	got, _ = collectParallelScanMap(t, col, context.Background(), ParallelRowScanOptions{
		Workers: 4,
		StartID: []byte("only-1"),
		EndID:   []byte("only-1"),
	})
	if len(got) != 0 {
		t.Fatalf("start==end got %d rows", len(got))
	}
	got, _ = collectParallelScanMap(t, col, context.Background(), ParallelRowScanOptions{
		Workers: 4,
		StartID: []byte("z"),
		EndID:   []byte("a"),
	})
	if len(got) != 0 {
		t.Fatalf("start>end got %d rows", len(got))
	}
}

func TestScanBorrowedDocumentsParallel_ParityBoundsTombstonesValueLog(t *testing.T) {
	for _, pointerThreshold := range []int{4096, 1} {
		name := fmt.Sprintf("ptr_%d", pointerThreshold)
		t.Run(name, func(t *testing.T) {
			owner, manager, col := openBorrowedScanFixture(t, t.TempDir(), false, pointerThreshold, DocumentFormatJSON, true)
			defer func() {
				_ = manager.Close()
				_ = owner.Close()
			}()

			// Insert 1200 documents to ensure multi-level B+Tree internal routing pages.
			const totalDocs = 1200
			ids := make([][]byte, 0, 200)
			docs := make([][]byte, 0, 200)
			for i := 0; i < totalDocs; i++ {
				ids = append(ids, []byte(fmt.Sprintf("doc-%06d", i)))
				docs = append(docs, []byte(fmt.Sprintf(`{"id":%d,"group":"g%02d","payload":"%064d"}`, i, i%16, i)))
				if len(ids) == 200 {
					insertDocBatch(t, col, ids, docs)
					ids, docs = ids[:0], docs[:0]
				}
			}
			// Delete every 7th document to exercise tombstones.
			for i := 0; i < totalDocs; i += 7 {
				if err := col.Delete([]byte(fmt.Sprintf("doc-%06d", i))); err != nil {
					t.Fatalf("DeleteDocument(%d): %v", i, err)
				}
			}

			bounds := [][2][]byte{
				{nil, nil},
				{[]byte("doc-000100"), nil},
				{nil, []byte("doc-000900")},
				{[]byte("doc-000250"), []byte("doc-000750")},
				{[]byte("doc-000001"), []byte("doc-000002")},
			}
			for _, b := range bounds {
				want := collectSequentialRangeMap(t, col, b[0], b[1])
				for _, workers := range []int{1, 2, 4, 8, 16} {
					got, _ := collectParallelScanMap(t, col, context.Background(), ParallelRowScanOptions{
						Workers: workers,
						StartID: b[0],
						EndID:   b[1],
					})
					assertDocMapEqual(t, got, want)
				}
			}
		})
	}
}

func TestScanBorrowedDocumentsParallel_ContextCancelAndWorkerError(t *testing.T) {
	owner, manager, col := openBorrowedScanFixture(t, t.TempDir(), false, 4096, DocumentFormatJSON, true)
	defer func() {
		_ = manager.Close()
		_ = owner.Close()
	}()

	ids := make([][]byte, 0, 1000)
	docs := make([][]byte, 0, 1000)
	for i := 0; i < 1000; i++ {
		ids = append(ids, []byte(fmt.Sprintf("k-%06d", i)))
		docs = append(docs, []byte(fmt.Sprintf(`{"i":%d,"pad":"%048d"}`, i, i)))
	}
	insertDocBatch(t, col, ids, docs)

	// Pre-cancelled context.
	cancelledCtx, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	if err := col.ScanBorrowedDocumentsParallel(cancelledCtx, ParallelRowScanOptions{Workers: 4}, func(int, func() (BorrowedDocumentRecord, bool, error)) error {
		return nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-cancelled ctx: got %v want context.Canceled", err)
	}

	// Mid-scan cancellation.
	midCtx, midCancel := context.WithCancel(context.Background())
	var seen atomic.Int64
	err := col.ScanBorrowedDocumentsParallel(midCtx, ParallelRowScanOptions{Workers: 8}, func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error {
		for {
			_, ok, err := next()
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
			if seen.Add(1) == 50 {
				midCancel()
			}
		}
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("mid-scan cancel: unexpected err %v", err)
	}

	// Worker error propagation.
	errBoom := errors.New("worker boom")
	var tripped atomic.Bool
	err = col.ScanBorrowedDocumentsParallel(context.Background(), ParallelRowScanOptions{Workers: 8}, func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error {
		for {
			_, ok, err := next()
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
			if tripped.CompareAndSwap(false, true) {
				return errBoom
			}
		}
	})
	if !errors.Is(err, errBoom) {
		t.Fatalf("worker error propagation: got %v want %v", err, errBoom)
	}
}

func TestScanBorrowedDocumentsParallel_OverlayAndNativeFallbacks(t *testing.T) {
	t.Run("overlay_fallback", func(t *testing.T) {
		dir := t.TempDir()
		db, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("backenddb.Open: %v", err)
		}
		defer func() { _ = db.Close() }()
		manager := NewCollectionManager(db)
		defer func() { _ = manager.Close() }()
		if _, err := manager.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := manager.OpenCollection("docs")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.Insert([]byte("a"), []byte(`{"v":1}`)); err != nil {
			t.Fatalf("PutDocument a: %v", err)
		}
		if _, err := col.Insert([]byte("b"), []byte(`{"v":2}`)); err != nil {
			t.Fatalf("PutDocument b: %v", err)
		}
		if err := col.flushBufferedWrites(); err != nil {
			t.Fatalf("flushBufferedWrites: %v", err)
		}

		// Publish an overlay root on top of the primary root.
		primaryOverlay := newCollectionRunTable(1)
		setCollectionRunValue(primaryOverlay, []byte("b"), []byte(`{"v":20}`))
		setCollectionRunValue(primaryOverlay, []byte("c"), []byte(`{"v":30}`))
		primaryOverlay.Freeze()
		defer resetCollectionRunTable(primaryOverlay)

		primaryRootName := collectionPrimaryRootName("docs")
		_, overlayRootIDs, err := db.PublishOrderedRootGroupWithSystemBuilder([]backenddb.OrderedRootPublishInput{
			{BaseRoot: 0, Iter: primaryOverlay.NewIterator(nil, nil)},
		}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
			snap := db.AcquireSnapshot()
			if snap == nil {
				return nil, backenddb.ErrClosed
			}
			defer func() { _ = snap.Close() }()
			return buildSystemTargetIterator(snap, map[string][]byte{
				systemCollectionRootOverlayKey(primaryRootName): encodeRootIDList([]uint64{rootIDs[0]}),
			})
		})
		if err != nil || len(overlayRootIDs) != 1 {
			t.Fatalf("PublishOrderedRootGroupWithSystemBuilder: ids=%v err=%v", overlayRootIDs, err)
		}

		got, workerCalls := collectParallelScanMap(t, col, context.Background(), ParallelRowScanOptions{Workers: 8})
		if workerCalls != 1 {
			t.Fatalf("overlay fallback expected 1 worker, got %d", workerCalls)
		}
		assertDocMapEqual(t, got, map[string]string{
			"a": `{"v":1}`,
			"b": `{"v":20}`,
			"c": `{"v":30}`,
		})
	})

	t.Run("native_fallback", func(t *testing.T) {
		owner, manager, col := openBorrowedScanFixture(t, t.TempDir(), true, 64, DocumentFormatJSON, true)
		defer func() {
			_ = manager.Close()
			_ = owner.Close()
		}()
		for i := 0; i < 40; i++ {
			if _, err := col.Insert([]byte(fmt.Sprintf("n-%03d", i)), []byte(fmt.Sprintf(`{"i":%d}`, i))); err != nil {
				t.Fatalf("PutDocument(%d): %v", i, err)
			}
		}
		if err := col.Delete([]byte("n-015")); err != nil {
			t.Fatalf("DeleteDocument: %v", err)
		}
		want := collectSequentialRangeMap(t, col, []byte("n-010"), []byte("n-025"))
		got, workerCalls := collectParallelScanMap(t, col, context.Background(), ParallelRowScanOptions{
			Workers: 8,
			StartID: []byte("n-010"),
			EndID:   []byte("n-025"),
		})
		if workerCalls != 1 {
			t.Fatalf("native fallback expected 1 worker, got %d", workerCalls)
		}
		assertDocMapEqual(t, got, want)
	})
}

func TestRowFieldProjector_CloneConcurrentParallelScan(t *testing.T) {
	for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1, DocumentFormatBSON} {
		t.Run(string(format), func(t *testing.T) {
			owner, manager, col := openBorrowedScanFixture(t, t.TempDir(), false, 4096, format, true)
			defer func() {
				_ = manager.Close()
				_ = owner.Close()
			}()

			const numDocs = 800
			ids := make([][]byte, 0, 200)
			docs := make([][]byte, 0, 200)
			var wantSum int64
			for i := 0; i < numDocs; i++ {
				var doc []byte
				if i%2 == 0 {
					doc = []byte(fmt.Sprintf(`{"user":{"name":"u%d"},"score":%d}`, i, i))
				} else {
					// Second template shape for template-v1.
					doc = []byte(fmt.Sprintf(`{"extra":true,"user":{"name":"u%d"},"score":%d}`, i, i))
				}
				wantSum += int64(i)
				ids = append(ids, []byte(fmt.Sprintf("p-%06d", i)))
				docs = append(docs, encodeParallelTestDocForFormat(t, format, doc))
				if len(ids) == 200 {
					insertDocBatch(t, col, ids, docs)
					ids, docs = ids[:0], docs[:0]
				}
			}

			baseProj, err := col.NewRowFieldProjector([]string{"user.name", "score"}, RowFieldProjectorOptions{})
			if err != nil {
				t.Fatalf("NewRowFieldProjector: %v", err)
			}

			// Clone one projector BEFORE closing parent to verify refcount lifetime
			// survives parent Close().
			postCloseClone, err := baseProj.Clone()
			if err != nil {
				t.Fatalf("baseProj.Clone: %v", err)
			}
			defer func() { _ = postCloseClone.Close() }()

			var gotSum atomic.Int64
			var gotCount atomic.Int64
			err = col.ScanBorrowedDocumentsParallel(context.Background(), ParallelRowScanOptions{Workers: 8}, func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error {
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
						continue
					}
					if out[0].Kind != ProjectedScalarString || out[1].Kind != ProjectedScalarInt64 {
						return fmt.Errorf("unexpected kinds: %v, %v", out[0].Kind, out[1].Kind)
					}
					localSum += out[1].Int64
					localCount++
				}
				gotSum.Add(localSum)
				gotCount.Add(localCount)
				return nil
			})
			if err != nil {
				t.Fatalf("ScanBorrowedDocumentsParallel: %v", err)
			}
			if gotCount.Load() != numDocs || gotSum.Load() != wantSum {
				t.Fatalf("got count=%d sum=%d want count=%d sum=%d", gotCount.Load(), gotSum.Load(), numDocs, wantSum)
			}

			// Close parent, then verify postCloseClone still works and parent.Clone() fails.
			if err := baseProj.Close(); err != nil {
				t.Fatalf("baseProj.Close: %v", err)
			}
			if _, err := baseProj.Clone(); !errors.Is(err, backenddb.ErrClosed) {
				t.Fatalf("Clone after Close: got %v want ErrClosed", err)
			}
			rawDoc, err := col.Get([]byte("p-000001"))
			if err != nil {
				t.Fatalf("GetDocument: %v", err)
			}
			// Extract using a borrowed doc directly from ScanBorrowedDocumentsFunc.
			var firstRaw []byte
			_, err = col.ScanBorrowedDocumentsFunc(1, func(rec BorrowedDocumentRecord) (bool, error) {
				firstRaw = bytes.Clone(rec.Document)
				return false, nil
			})
			if err != nil || len(firstRaw) == 0 || len(rawDoc) == 0 {
				t.Fatalf("read first raw doc: err=%v len=%d", err, len(firstRaw))
			}
			out := make([]ProjectedScalar, 2)
			if matched, err := postCloseClone.Extract(firstRaw, out); err != nil || !matched || out[1].Kind != ProjectedScalarInt64 {
				t.Fatalf("postCloseClone.Extract after parent Close: matched=%v kind=%v err=%v", matched, out[1].Kind, err)
			}
		})
	}
}

func BenchmarkScanBorrowedDocumentsParallel(b *testing.B) {
	owner, manager, col := openBorrowedScanFixture(b, b.TempDir(), false, 4096, DocumentFormatJSON, true)
	defer func() {
		_ = manager.Close()
		_ = owner.Close()
	}()

	const numDocs = 100_000
	const batchSize = 2000
	ids := make([][]byte, 0, batchSize)
	docs := make([][]byte, 0, batchSize)
	for i := 0; i < numDocs; i++ {
		ids = append(ids, []byte(fmt.Sprintf("doc-%08d", i)))
		docs = append(docs, []byte(fmt.Sprintf(`{"id":%d,"acct":"acct-%04d","amount":%d,"active":true,"note":"benchmark payload %08d"}`, i, i%1000, i%10000, i)))
		if len(ids) == batchSize {
			insertDocBatch(b, col, ids, docs)
			ids, docs = ids[:0], docs[:0]
		}
	}

	baseProj, err := col.NewRowFieldProjector([]string{"acct", "amount"}, RowFieldProjectorOptions{})
	if err != nil {
		b.Fatalf("NewRowFieldProjector: %v", err)
	}
	defer func() { _ = baseProj.Close() }()

	workerCounts := []int{1, 16}
	sort.Ints(workerCounts)
	for _, workers := range workerCounts {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var totalRows atomic.Int64
				var totalAmount atomic.Int64
				err := col.ScanBorrowedDocumentsParallel(context.Background(), ParallelRowScanOptions{Workers: workers}, func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error {
					proj, err := baseProj.Clone()
					if err != nil {
						return err
					}
					defer func() { _ = proj.Close() }()
					out := make([]ProjectedScalar, 2)
					var rows, sum int64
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
						if matched && out[1].Kind == ProjectedScalarInt64 {
							sum += out[1].Int64
						}
						rows++
					}
					totalRows.Add(rows)
					totalAmount.Add(sum)
					return nil
				})
				if err != nil {
					b.Fatalf("ScanBorrowedDocumentsParallel: %v", err)
				}
				if totalRows.Load() != numDocs {
					b.Fatalf("rows=%d want=%d", totalRows.Load(), numDocs)
				}
			}
		})
	}
}
