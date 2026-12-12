package collections

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func exactPrimaryScanCount(t testing.TB, col *Collection) int64 {
	t.Helper()
	var n int64
	if _, err := col.ScanDocumentIDsFunc(math.MaxInt, func(_ []byte) (bool, error) {
		n++
		return true, nil
	}); err != nil {
		t.Fatalf("ScanDocumentIDsFunc: %v", err)
	}
	return n
}

func assertEstimatedAndEmptyCount(t testing.TB, col *Collection, want int64, label string) {
	t.Helper()
	got, err := col.EstimatedDocumentCount()
	if err != nil {
		t.Fatalf("%s: EstimatedDocumentCount: %v", label, err)
	}
	if got != want {
		t.Fatalf("%s: EstimatedDocumentCount=%d want %d (scan=%d)", label, got, want, exactPrimaryScanCount(t, col))
	}
	res, err := col.CountDocuments(context.Background(), DocumentFilter{}, CountOptions{})
	if err != nil {
		t.Fatalf("%s: CountDocuments(empty): %v", label, err)
	}
	if res.Count != want || !res.Covering || res.PrimaryDocsRead != 0 {
		t.Fatalf("%s: CountDocuments(empty)=%+v want Count=%d Covering=true PrimaryDocsRead=0", label, res, want)
	}
}

func TestEstimatedDocumentCount_ExactnessMatrix(t *testing.T) {
	modes := []struct {
		name   string
		native bool
	}{
		{name: "legacy", native: false},
		{name: "native", native: true},
	}
	formats := []DocumentFormat{DocumentFormatTemplateV1, DocumentFormatBSON, DocumentFormatJSON}
	ctx := context.Background()

	for _, mode := range modes {
		for _, format := range formats {
			t.Run(fmt.Sprintf("%s/%s", mode.name, format), func(t *testing.T) {
				mgr, cleanup := openTestCollectionManagerForTier1(t, mode.native)
				defer cleanup()

				_, err := mgr.CreateCollection(&CollectionMeta{
					Name:    "items",
					Options: CollectionOptions{DocumentFormat: format},
					Indexes: []IndexDefinition{
						{Name: "age_1", Field: "age", ValueType: IndexValueInt64},
					},
				})
				if err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				col1, err := mgr.OpenCollection("items")
				if err != nil {
					t.Fatalf("OpenCollection(1): %v", err)
				}
				col2, err := mgr.OpenCollection("items")
				if err != nil {
					t.Fatalf("OpenCollection(2): %v", err)
				}

				// 1. Empty collection lazy-init.
				assertEstimatedAndEmptyCount(t, col1, 0, "initial")
				assertEstimatedAndEmptyCount(t, col2, 0, "initial-handle2")

				// 2. Single Insert + duplicate Insert (must not increment).
				doc1 := encodeTestDocForFormat(t, format, `{"_id":"d1","age":20,"tag":"a"}`)
				if _, err := col1.Insert([]byte("d1"), doc1); err != nil {
					t.Fatalf("Insert d1: %v", err)
				}
				assertEstimatedAndEmptyCount(t, col1, 1, "after-insert-d1")
				assertEstimatedAndEmptyCount(t, col2, 1, "after-insert-d1-handle2")

				if _, err := col2.Insert([]byte("d1"), doc1); err == nil {
					t.Fatalf("expected duplicate insert error for d1")
				}
				assertEstimatedAndEmptyCount(t, col1, 1, "after-dup-insert-d1")

				// 3. InsertBatch + duplicate batch conflict (must not increment).
				doc2 := encodeTestDocForFormat(t, format, `{"_id":"d2","age":25,"tag":"b"}`)
				doc3 := encodeTestDocForFormat(t, format, `{"_id":"d3","age":25,"tag":"c"}`)
				if _, err := col2.InsertBatch([][]byte{[]byte("d2"), []byte("d3")}, [][]byte{doc2, doc3}); err != nil {
					t.Fatalf("InsertBatch d2,d3: %v", err)
				}
				assertEstimatedAndEmptyCount(t, col1, 3, "after-insert-batch")

				doc4 := encodeTestDocForFormat(t, format, `{"_id":"d4","age":30,"tag":"d"}`)
				if _, err := col1.InsertBatch([][]byte{[]byte("d4"), []byte("d2")}, [][]byte{doc4, doc2}); err == nil {
					t.Fatalf("expected duplicate batch insert error")
				}
				assertEstimatedAndEmptyCount(t, col1, 3, "after-dup-batch")

				// 4. InsertBatchFromWire and NativewireInsertBatchNoResultIDs.
				if _, err := col1.InsertBatchFromWire([][]byte{[]byte("d4")}, [][]byte{doc4}); err != nil {
					t.Fatalf("InsertBatchFromWire d4: %v", err)
				}
				assertEstimatedAndEmptyCount(t, col2, 4, "after-wire-insert")

				doc5 := encodeTestDocForFormat(t, format, `{"_id":"d5","age":30,"tag":"e"}`)
				if err := col2.NativewireInsertBatchNoResultIDs([][]byte{[]byte("d5")}, [][]byte{doc5}, format == DocumentFormatBSON); err != nil {
					t.Fatalf("NativewireInsertBatchNoResultIDs d5: %v", err)
				}
				assertEstimatedAndEmptyCount(t, col1, 5, "after-nativewire-noresult")

				if format == DocumentFormatBSON {
					doc6 := encodeTestDocForFormat(t, format, `{"_id":"d6","age":30,"tag":"f"}`)
					if _, err := col1.InsertBatchValidatedBSON([][]byte{[]byte("d6")}, [][]byte{doc6}); err != nil {
						t.Fatalf("InsertBatchValidatedBSON d6: %v", err)
					}
					assertEstimatedAndEmptyCount(t, col2, 6, "after-validated-bson")
				}

				expected := exactPrimaryScanCount(t, col1)
				assertEstimatedAndEmptyCount(t, col1, expected, "pre-delete-check")

				// 5. Covering filtered CountDocuments.
				covRes, err := col1.CountDocuments(ctx, DocumentFilter{
					Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(25)}},
				}, CountOptions{})
				if err != nil {
					t.Fatalf("CountDocuments(age=25): %v", err)
				}
				if covRes.Count != 2 || !covRes.Covering || covRes.PrimaryDocsRead != 0 {
					t.Fatalf("CountDocuments(age=25)=%+v want Count=2 Covering=true PrimaryDocsRead=0", covRes)
				}

				// 6. Empty filter with Limit still respects Limit.
				limRes, err := col1.CountDocuments(ctx, DocumentFilter{}, CountOptions{Limit: 2})
				if err != nil {
					t.Fatalf("CountDocuments(limit=2): %v", err)
				}
				if limRes.Count != 2 {
					t.Fatalf("CountDocuments(limit=2)=%d want 2", limRes.Count)
				}

				// 7. Missing delete (no-op) and existing Delete.
				deleted, err := col1.DeleteDocument([]byte("missing-id"))
				if err != nil || deleted {
					t.Fatalf("DeleteDocument(missing)=(%v,%v) want (false,nil)", deleted, err)
				}
				assertEstimatedAndEmptyCount(t, col2, expected, "after-missing-delete")

				if err := col2.Delete([]byte("d1")); err != nil {
					t.Fatalf("Delete(d1): %v", err)
				}
				expected--
				assertEstimatedAndEmptyCount(t, col1, expected, "after-delete-d1")

				// 8. DeleteDocumentIf: false predicate vs true predicate.
				deleted, err = col1.DeleteDocumentIf([]byte("d2"), func(_ []byte) (bool, error) { return false, nil })
				if err != nil || deleted {
					t.Fatalf("DeleteDocumentIf(false)=(%v,%v)", deleted, err)
				}
				assertEstimatedAndEmptyCount(t, col1, expected, "after-deleteif-false")

				deleted, err = col2.DeleteDocumentIf([]byte("d2"), func(_ []byte) (bool, error) { return true, nil })
				if err != nil || !deleted {
					t.Fatalf("DeleteDocumentIf(true)=(%v,%v)", deleted, err)
				}
				expected--
				assertEstimatedAndEmptyCount(t, col1, expected, "after-deleteif-true")

				// 9. DeleteBatch with mix of existing and missing IDs.
				delN, err := col1.DeleteBatch([][]byte{[]byte("d3"), []byte("does-not-exist")})
				if err != nil || delN != 1 {
					t.Fatalf("DeleteBatch=(%d,%v) want (1,nil)", delN, err)
				}
				expected--
				assertEstimatedAndEmptyCount(t, col2, expected, "after-delete-batch")

				// 10. MutateDocument upsert (+1) and update existing (0).
				mRes, err := col1.MutateDocument([]byte("u1"), DocumentMutation{
					Ops: []FieldMutation{
						{Op: FieldOpSet, Path: "age", Value: FieldInt64(40)},
						{Op: FieldOpSet, Path: "tag", Value: FieldString("upserted")},
					},
				}, MutateOptions{Upsert: true})
				if err != nil || !mRes.Upserted {
					t.Fatalf("MutateDocument(upsert)=(%+v,%v)", mRes, err)
				}
				expected++
				assertEstimatedAndEmptyCount(t, col2, expected, "after-mutate-upsert")

				mRes, err = col2.MutateDocument([]byte("u1"), DocumentMutation{
					Ops: []FieldMutation{{Op: FieldOpSet, Path: "age", Value: FieldInt64(41)}},
				}, MutateOptions{Upsert: true})
				if err != nil || mRes.Upserted || mRes.ModifiedCount != 1 {
					t.Fatalf("MutateDocument(update)=(%+v,%v)", mRes, err)
				}
				assertEstimatedAndEmptyCount(t, col1, expected, "after-mutate-update")

				// 11. FindAndModify upsert (+1) and remove (-1).
				famRes, err := col1.FindAndModify(ctx, FindAndModifyRequest{
					Filter: DocumentFilter{Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(99)}}},
					Mutation: &DocumentMutation{
						Ops: []FieldMutation{
							{Op: FieldOpSet, Path: "age", Value: FieldInt64(99)},
							{Op: FieldOpSet, Path: "tag", Value: FieldString("fam")},
						},
					},
					Upsert:   true,
					UpsertID: []byte("fam1"),
				})
				if err != nil || !famRes.Upserted {
					t.Fatalf("FindAndModify(upsert)=(%+v,%v)", famRes, err)
				}
				expected++
				assertEstimatedAndEmptyCount(t, col2, expected, "after-fam-upsert")

				famRes, err = col2.FindAndModify(ctx, FindAndModifyRequest{
					Filter: DocumentFilter{Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(99)}}},
					Remove: true,
				})
				if err != nil || !famRes.Found {
					t.Fatalf("FindAndModify(remove)=(%+v,%v)", famRes, err)
				}
				expected--
				assertEstimatedAndEmptyCount(t, col1, expected, "after-fam-remove")

				// 12. DeleteByFilter.
				delByFilter, err := col1.DeleteByFilter(ctx, DocumentFilter{
					Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(30)}},
				}, DeleteByFilterOptions{})
				if err != nil || delByFilter == 0 {
					t.Fatalf("DeleteByFilter=(%d,%v)", delByFilter, err)
				}
				expected -= delByFilter
				assertEstimatedAndEmptyCount(t, col2, expected, "after-delete-by-filter")

				// 13. DropCollection + recreate must start at 0, not stale count.
				dropped, err := mgr.DropCollection("items")
				if err != nil || !dropped {
					t.Fatalf("DropCollection=(%v,%v)", dropped, err)
				}
				if _, err := col1.EstimatedDocumentCount(); err == nil {
					t.Fatalf("expected error from stale handle after DropCollection")
				}
				_, err = mgr.CreateCollection(&CollectionMeta{
					Name:    "items",
					Options: CollectionOptions{DocumentFormat: format},
				})
				if err != nil {
					t.Fatalf("recreate collection: %v", err)
				}
				col3, err := mgr.OpenCollection("items")
				if err != nil {
					t.Fatalf("reopen collection: %v", err)
				}
				assertEstimatedAndEmptyCount(t, col3, 0, "after-drop-recreate")
			})
		}
	}
}

func TestEstimatedDocumentCount_ReopenAndRecovery(t *testing.T) {
	modes := []struct {
		name   string
		native bool
	}{
		{name: "legacy", native: false},
		{name: "native", native: true},
	}
	formats := []DocumentFormat{DocumentFormatTemplateV1, DocumentFormatBSON, DocumentFormatJSON}

	openAtDir := func(t *testing.T, dir string, native bool) (*CollectionManager, func()) {
		t.Helper()
		if !native {
			db, err := backenddb.Open(backenddb.Options{Dir: dir})
			if err != nil {
				t.Fatalf("open legacy db: %v", err)
			}
			mgr := NewCollectionManager(db)
			return mgr, func() {
				_ = mgr.Close()
				_ = db.Close()
			}
		}
		opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
		opts.ValueLog.PointerThreshold = 128
		opts.MemtableMode = "cow_btree"
		opts.FlushThreshold = 1 << 30
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("open native db: %v", err)
		}
		d, err := owner.NativeSemanticBackend()
		if err != nil {
			_ = owner.Close()
			t.Fatalf("native backend: %v", err)
		}
		mgr := NewCollectionManager(d)
		return mgr, func() {
			_ = mgr.Close()
			_ = owner.Close()
		}
	}

	for _, mode := range modes {
		for _, format := range formats {
			t.Run(fmt.Sprintf("%s/%s", mode.name, format), func(t *testing.T) {
				dir := t.TempDir()
				mgr, closeDB := openAtDir(t, dir, mode.native)
				_, err := mgr.CreateCollection(&CollectionMeta{
					Name:    "reopen_items",
					Options: CollectionOptions{DocumentFormat: format},
				})
				if err != nil {
					closeDB()
					t.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection("reopen_items")
				if err != nil {
					closeDB()
					t.Fatalf("OpenCollection: %v", err)
				}
				ids := make([][]byte, 12)
				docs := make([][]byte, 12)
				for i := range ids {
					ids[i] = []byte(fmt.Sprintf("k%02d", i))
					docs[i] = encodeTestDocForFormat(t, format, fmt.Sprintf(`{"_id":"k%02d","age":%d}`, i, 20+i))
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					closeDB()
					t.Fatalf("InsertBatch: %v", err)
				}
				if _, err := col.DeleteBatch([][]byte{[]byte("k01"), []byte("k05"), []byte("k99")}); err != nil {
					closeDB()
					t.Fatalf("DeleteBatch: %v", err)
				}
				assertEstimatedAndEmptyCount(t, col, 10, "before-close")
				closeDB()

				// Reopen: fresh coordinator must lazy-init to 10, then track new mutations.
				mgr2, closeDB2 := openAtDir(t, dir, mode.native)
				defer closeDB2()
				col2, err := mgr2.OpenCollection("reopen_items")
				if err != nil {
					t.Fatalf("reopen OpenCollection: %v", err)
				}
				assertEstimatedAndEmptyCount(t, col2, 10, "after-reopen")

				extra := encodeTestDocForFormat(t, format, `{"_id":"k99","age":99}`)
				if _, err := col2.Insert([]byte("k99"), extra); err != nil {
					t.Fatalf("post-reopen Insert: %v", err)
				}
				assertEstimatedAndEmptyCount(t, col2, 11, "post-reopen-insert")
			})
		}
	}
}

func TestEstimatedDocumentCount_ConcurrentWriters(t *testing.T) {
	modes := []struct {
		name   string
		native bool
	}{
		{name: "legacy", native: false},
		{name: "native", native: true},
	}
	formats := []DocumentFormat{DocumentFormatTemplateV1, DocumentFormatBSON, DocumentFormatJSON}

	for _, mode := range modes {
		for _, format := range formats {
			t.Run(fmt.Sprintf("%s/%s", mode.name, format), func(t *testing.T) {
				mgr, cleanup := openTestCollectionManagerForTier1(t, mode.native)
				defer cleanup()

				_, err := mgr.CreateCollection(&CollectionMeta{
					Name:    "concurrent_items",
					Options: CollectionOptions{DocumentFormat: format},
					Indexes: []IndexDefinition{
						{Name: "age_1", Field: "age", ValueType: IndexValueInt64},
					},
				})
				if err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}

				workers := 4
				perWorker := 25
				if !mode.native {
					// Legacy buffered indexed write domain is single-producer; test
					// concurrent readers + alternating handles alongside an active writer.
					workers = 1
					perWorker = 30
				}
				var stopReaders atomic.Bool
				var wg sync.WaitGroup
				errCh := make(chan error, workers*2+4)

				// Start readers BEFORE lazy-init so lazy-init races with active writers.
				for r := 0; r < 2; r++ {
					col, err := mgr.OpenCollection("concurrent_items")
					if err != nil {
						t.Fatalf("OpenCollection(reader): %v", err)
					}
					wg.Add(1)
					go func(c *Collection) {
						defer wg.Done()
						for !stopReaders.Load() {
							n, err := c.EstimatedDocumentCount()
							if err != nil {
								if errors.Is(err, ErrConcurrentMutation) {
									continue
								}
								errCh <- fmt.Errorf("EstimatedDocumentCount: %w", err)
								return
							}
							if n < 0 {
								errCh <- fmt.Errorf("negative EstimatedDocumentCount: %d", n)
								return
							}
							time.Sleep(time.Millisecond)
						}
					}(col)
				}

				var writerWG sync.WaitGroup
				for w := 0; w < workers; w++ {
					col, err := mgr.OpenCollection("concurrent_items")
					if err != nil {
						t.Fatalf("OpenCollection(writer): %v", err)
					}
					writerWG.Add(1)
					go func(worker int, c *Collection) {
						defer writerWG.Done()
						for i := 0; i < perWorker; i++ {
							id := []byte(fmt.Sprintf("w%d-k%03d", worker, i))
							doc := encodeTestDocForFormat(t, format, fmt.Sprintf(`{"_id":"w%d-k%03d","age":%d}`, worker, i, 20+(i%40)))
							inserted := false
							var lastInsertErr error
							for attempt := 0; attempt < 32; attempt++ {
								_, err := c.Insert(id, doc)
								if err == nil {
									inserted = true
									break
								}
								if errors.Is(err, backenddb.ErrConcurrentModification) || errors.Is(err, ErrConcurrentMutation) {
									lastInsertErr = err
									time.Sleep(time.Millisecond)
									continue
								}
								errCh <- fmt.Errorf("Insert(%s): %w", id, err)
								return
							}
							if !inserted {
								errCh <- fmt.Errorf("Insert(%s): retry budget exhausted: %v", id, lastInsertErr)
								return
							}
							// Intentional duplicate insert (must fail without changing count).
							if mode.native {
								if _, err := c.Insert(id, doc); err == nil {
									errCh <- fmt.Errorf("expected duplicate error for %s", id)
									return
								}
							}
							// Delete every 3rd key; attempt missing delete on others.
							delID := id
							if i%3 != 0 {
								delID = []byte(fmt.Sprintf("missing-%d-%d", worker, i))
							}
							deleted := false
							for attempt := 0; attempt < 32; attempt++ {
								_, err := c.DeleteDocument(delID)
								if err == nil {
									deleted = true
									break
								}
								if errors.Is(err, backenddb.ErrConcurrentModification) || errors.Is(err, ErrConcurrentMutation) {
									time.Sleep(time.Millisecond)
									continue
								}
								errCh <- fmt.Errorf("DeleteDocument(%s): %w", delID, err)
								return
							}
							if !deleted {
								errCh <- fmt.Errorf("DeleteDocument(%s): retry budget exhausted", delID)
								return
							}
						}
					}(w, col)
				}

				writerWG.Wait()
				stopReaders.Store(true)
				wg.Wait()
				close(errCh)
				for err := range errCh {
					t.Fatal(err)
				}

				verifyCol, err := mgr.OpenCollection("concurrent_items")
				if err != nil {
					t.Fatalf("OpenCollection(verify): %v", err)
				}
				want := exactPrimaryScanCount(t, verifyCol)
				assertEstimatedAndEmptyCount(t, verifyCol, want, "post-concurrent")
			})
		}
	}
}

func TestCoveringCountDocuments_AfterCheckpoint(t *testing.T) {
	formats := []DocumentFormat{DocumentFormatTemplateV1, DocumentFormatBSON, DocumentFormatJSON}
	ctx := context.Background()

	for _, format := range formats {
		t.Run(string(format), func(t *testing.T) {
			opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, t.TempDir())
			opts.ValueLog.PointerThreshold = 128
			opts.MemtableMode = "cow_btree"
			opts.FlushThreshold = 1 << 30
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1
			owner, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("open native db: %v", err)
			}
			defer func() { _ = owner.Close() }()
			d, err := owner.NativeSemanticBackend()
			if err != nil {
				t.Fatalf("native backend: %v", err)
			}
			mgr := NewCollectionManager(d)
			defer func() { _ = mgr.Close() }()

			_, err = mgr.CreateCollection(&CollectionMeta{
				Name:    "ckpt_items",
				Options: CollectionOptions{DocumentFormat: format},
				Indexes: []IndexDefinition{
					{Name: "age_1", Field: "age", ValueType: IndexValueInt64},
				},
			})
			if err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("ckpt_items")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			const n = 120
			ids := make([][]byte, n)
			docs := make([][]byte, n)
			for i := 0; i < n; i++ {
				ids[i] = []byte(fmt.Sprintf("k%03d", i))
				docs[i] = encodeTestDocForFormat(t, format, fmt.Sprintf(`{"_id":"k%03d","age":%d}`, i, 20+(i%6)))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}
			if err := owner.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}

			// Persisted base root exercises nativeDomainCursor.physicalEntry + admit callback.
			res, err := col.CountDocuments(ctx, DocumentFilter{
				Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(22)}},
			}, CountOptions{})
			if err != nil {
				t.Fatalf("CountDocuments(age=22) after Checkpoint: %v", err)
			}
			if res.Count != 20 || !res.Covering || res.PrimaryDocsRead != 0 {
				t.Fatalf("CountDocuments(age=22)=%+v want Count=20 Covering=true PrimaryDocsRead=0", res)
			}
			assertEstimatedAndEmptyCount(t, col, n, "after-checkpoint")
		})
	}
}

func TestEstimatedDocumentCount_DeleteChunkedDocument(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	_, err = mgr.CreateCollection(&CollectionMeta{
		Name:    "chunked_items",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("chunked_items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("parent-1"), []byte(`{"_id":"parent-1","body":"hello"}`)); err != nil {
		t.Fatalf("Insert parent-1: %v", err)
	}
	assertEstimatedAndEmptyCount(t, col, 1, "before-delete-chunked")

	deleted, err := col.DeleteChunkedDocument([]byte("parent-1"))
	if err != nil {
		t.Fatalf("DeleteChunkedDocument: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("DeleteChunkedDocument deleted=%d want 1", deleted)
	}
	assertEstimatedAndEmptyCount(t, col, 0, "after-delete-chunked")
}

func TestEstimatedDocumentCount_PreparedInsertCommitWithSealReceipt(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	_, err = mgr.CreateCollection(&CollectionMeta{
		Name:    "prep_items",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("prep_items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Initialize cached liveDocCount to 0.
	assertEstimatedAndEmptyCount(t, col, 0, "before-prepared-insert")

	prepared, err := col.PrepareInsertBatchOwned(
		[][]byte{[]byte("p1")},
		[][]byte{[]byte(`{"_id":"p1","age":30}`)},
		preparedInsertTestRequestLimit,
	)
	if err != nil {
		t.Fatalf("PrepareInsertBatchOwned: %v", err)
	}
	ids, receipt, err := prepared.CommitWithSealReceipt()
	if err != nil {
		t.Fatalf("CommitWithSealReceipt: %v", err)
	}
	if err := receipt.Wait(context.Background()); err != nil {
		t.Fatalf("receipt.Wait: %v", err)
	}
	if len(ids) != 1 {
		t.Fatalf("CommitWithSealReceipt returned %d ids want 1", len(ids))
	}
	assertEstimatedAndEmptyCount(t, col, 1, "after-prepared-insert")
}

func TestEstimatedDocumentCount_EmptyFilterContextCancellation(t *testing.T) {
	modes := []struct {
		name   string
		native bool
	}{
		{name: "legacy", native: false},
		{name: "native", native: true},
	}
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			mgr, cleanup := openTestCollectionManagerForTier1(t, mode.native)
			defer cleanup()

			_, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "cancel_items",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			})
			if err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("cancel_items")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			const n = 20
			ids := make([][]byte, n)
			docs := make([][]byte, n)
			for i := 0; i < n; i++ {
				ids[i] = []byte(fmt.Sprintf("c%02d", i))
				docs[i] = []byte(fmt.Sprintf(`{"_id":"c%02d","age":%d}`, i, 20+i))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			// Simulate cold counter (e.g. after reopen) by invalidating liveDocCount.
			// An already-canceled context must return context.Canceled without
			// initializing/caching a partial count.
			if coord := col.collectionSchemaCoordinator(); coord != nil {
				coord.liveDocCount.invalidate()
			}
			canceledCtx, cancel := context.WithCancel(context.Background())
			cancel()
			if _, err := col.CountDocuments(canceledCtx, DocumentFilter{}, CountOptions{}); !errors.Is(err, context.Canceled) {
				t.Fatalf("CountDocuments(canceled)=%v want context.Canceled", err)
			}
			if coord := col.collectionSchemaCoordinator(); coord == nil || coord.liveDocCount.val.Load() != 0 {
				t.Fatalf("expected liveDocCount to remain uninitialized after canceled cold count")
			}

			// A context with an expired deadline must return context.DeadlineExceeded
			// and still leave liveDocCount uninitialized.
			expiredCtx, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			defer cancelExpired()
			if _, err := col.CountDocuments(expiredCtx, DocumentFilter{}, CountOptions{}); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("CountDocuments(expired)=%v want context.DeadlineExceeded", err)
			}
			if coord := col.collectionSchemaCoordinator(); coord == nil || coord.liveDocCount.val.Load() != 0 {
				t.Fatalf("expected liveDocCount to remain uninitialized after expired cold count")
			}

			// Subsequent valid empty-filter CountDocuments and EstimatedDocumentCount
			// must initialize cleanly and return the exact full count.
			assertEstimatedAndEmptyCount(t, col, n, "after-canceled-cold-counts")
		})
	}
}

func TestEstimatedDocumentCount_LegacyInsertBatchEdgeShapes(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	_, err = mgr.CreateCollection(&CollectionMeta{
		Name:    "edge_batch_items",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("edge_batch_items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Initialize cached liveDocCount to 0.
	assertEstimatedAndEmptyCount(t, col, 0, "initial")

	// Non-empty ids with nil documents is a legacy no-op and must not increment count.
	if _, err := col.InsertBatch([][]byte{[]byte("x")}, nil); err != nil {
		t.Fatalf("InsertBatch(ids, nil): %v", err)
	}
	assertEstimatedAndEmptyCount(t, col, 0, "after-empty-docs-batch")

	// Mismatched nil ids with non-empty documents fails and must not increment count.
	docs := [][]byte{
		[]byte(`{"name":"a"}`),
		[]byte(`{"name":"b"}`),
	}
	if _, err := col.InsertBatch(nil, docs); err == nil {
		t.Fatalf("expected error for InsertBatch(nil, docs)")
	}
	assertEstimatedAndEmptyCount(t, col, 0, "after-mismatched-nil-ids-batch")

	// Valid batch + omit-result-IDs batch must increment by len(documents).
	insertedIDs, err := col.InsertBatch([][]byte{[]byte("a"), []byte("b")}, docs)
	if err != nil {
		t.Fatalf("InsertBatch(ids, docs): %v", err)
	}
	if len(insertedIDs) != 2 {
		t.Fatalf("InsertBatch(ids, docs) returned %d ids want 2", len(insertedIDs))
	}
	assertEstimatedAndEmptyCount(t, col, 2, "after-valid-batch")

	if err := col.NativewireInsertBatchNoResultIDs([][]byte{[]byte("c"), []byte("d")}, docs, false); err != nil {
		t.Fatalf("NativewireInsertBatchNoResultIDs: %v", err)
	}
	assertEstimatedAndEmptyCount(t, col, 4, "after-no-result-ids-batch")
}

func TestLiveDocCount_WaiterContextCancellation(t *testing.T) {
	var lc collectionLiveDocCount

	scanStarted := make(chan struct{})
	releaseScan := make(chan struct{})
	firstDone := make(chan struct{})
	var firstCount int64
	var firstErr error
	go func() {
		defer close(firstDone)
		firstCount, firstErr = lc.getOrInit(context.Background(), func() (int64, error) {
			close(scanStarted)
			<-releaseScan
			return 42, nil
		})
	}()

	<-scanStarted

	// Second caller waits on initCh and cancels while first scan is still blocked.
	waiterCtx, cancelWaiter := context.WithCancel(context.Background())
	waiterDone := make(chan error, 1)
	go func() {
		_, err := lc.getOrInit(waiterCtx, func() (int64, error) {
			t.Error("waiter should not run scanFn while first scan is active")
			return 0, nil
		})
		waiterDone <- err
	}()

	time.Sleep(5 * time.Millisecond)
	cancelWaiter()

	select {
	case err := <-waiterDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("waiter err=%v want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatalf("waiter did not unblock promptly after context cancellation")
	}

	// Unblock first scan and verify it completes and caches 42.
	close(releaseScan)
	<-firstDone
	if firstErr != nil || firstCount != 42 {
		t.Fatalf("first getOrInit=(%d,%v) want (42,nil)", firstCount, firstErr)
	}

	// A canceled context must still return context.Canceled even after count is cached.
	if _, err := lc.getOrInit(waiterCtx, func() (int64, error) { return 0, nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("cached getOrInit(canceled)=%v want context.Canceled", err)
	}
	if got, err := lc.getOrInit(context.Background(), func() (int64, error) { return 0, nil }); err != nil || got != 42 {
		t.Fatalf("cached getOrInit=(%d,%v) want (42,nil)", got, err)
	}
}

func BenchmarkEstimatedDocumentCount(b *testing.B) {
	sizes := []int{100, 5000}
	modes := []struct {
		name   string
		native bool
	}{
		{name: "native", native: true},
		{name: "legacy", native: false},
	}
	for _, mode := range modes {
		for _, n := range sizes {
			b.Run(fmt.Sprintf("%s/docs=%d", mode.name, n), func(b *testing.B) {
				mgr, cleanup := openTestCollectionManagerForTier1(b, mode.native)
				defer cleanup()
				_, err := mgr.CreateCollection(&CollectionMeta{
					Name:    "bench_est",
					Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
				})
				if err != nil {
					b.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection("bench_est")
				if err != nil {
					b.Fatalf("OpenCollection: %v", err)
				}
				for start := 0; start < n; start += 500 {
					end := min(start+500, n)
					ids := make([][]byte, end-start)
					docs := make([][]byte, end-start)
					for i := start; i < end; i++ {
						ids[i-start] = []byte(fmt.Sprintf("doc-%06d", i))
						docs[i-start] = encodeTestDocForFormat(b, DocumentFormatTemplateV1, fmt.Sprintf(`{"_id":"doc-%06d","age":%d}`, i, 18+(i%60)))
					}
					if _, err := col.InsertBatch(ids, docs); err != nil {
						b.Fatalf("InsertBatch: %v", err)
					}
				}
				// Warm lazy-init once.
				got, err := col.EstimatedDocumentCount()
				if err != nil || got != int64(n) {
					b.Fatalf("warmup EstimatedDocumentCount=(%d,%v) want %d", got, err, n)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					cnt, err := col.EstimatedDocumentCount()
					if err != nil || cnt != int64(n) {
						b.Fatalf("EstimatedDocumentCount=(%d,%v) want %d", cnt, err, n)
					}
				}
			})
		}
	}
}

func BenchmarkCoveringCountDocuments(b *testing.B) {
	formats := []DocumentFormat{DocumentFormatTemplateV1, DocumentFormatBSON, DocumentFormatJSON}
	ctx := context.Background()
	const n = 3000
	for _, format := range formats {
		b.Run(fmt.Sprintf("native/%s", format), func(b *testing.B) {
			mgr, cleanup := openTestCollectionManagerForTier1(b, true)
			defer cleanup()
			_, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "bench_cov_count",
				Options: CollectionOptions{DocumentFormat: format},
				Indexes: []IndexDefinition{
					{Name: "age_1", Field: "age", ValueType: IndexValueInt64},
				},
			})
			if err != nil {
				b.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("bench_cov_count")
			if err != nil {
				b.Fatalf("OpenCollection: %v", err)
			}
			for start := 0; start < n; start += 500 {
				end := min(start+500, n)
				ids := make([][]byte, end-start)
				docs := make([][]byte, end-start)
				for i := start; i < end; i++ {
					ids[i-start] = []byte(fmt.Sprintf("doc-%06d", i))
					docs[i-start] = encodeTestDocForFormat(b, format, fmt.Sprintf(`{"_id":"doc-%06d","age":%d}`, i, 18+(i%60)))
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					b.Fatalf("InsertBatch: %v", err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				age := int64(18 + (i % 60))
				res, err := col.CountDocuments(ctx, DocumentFilter{
					Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(age)}},
				}, CountOptions{})
				if err != nil || !res.Covering || res.Count != 50 {
					b.Fatalf("CountDocuments=(%+v,%v) want Count=50 Covering=true", res, err)
				}
			}
		})
	}
}
