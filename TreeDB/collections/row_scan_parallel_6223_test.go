package collections

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestScanBorrowedDocumentsParallel_ValueLogPrefixCompressedKeys_6223(t *testing.T) {
	runCase := func(t *testing.T, name string, openBackend func(t *testing.T) (*backenddb.DB, func())) {
		t.Run(name, func(t *testing.T) {
			backend, cleanup := openBackend(t)
			defer cleanup()

			manager := NewCollectionManager(backend)
			defer func() { _ = manager.Close() }()

			if _, err := manager.CreateCollection(&CollectionMeta{
				Name: "items_6223",
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatJSON,
				},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := manager.OpenCollection("items_6223")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			const totalDocs = 2000
			pad := strings.Repeat("x", 256)
			want := make(map[string]string, totalDocs)
			ids := make([][]byte, 0, 200)
			docs := make([][]byte, 0, 200)
			for i := 0; i < totalDocs; i++ {
				id := fmt.Sprintf("doc-%06d", i)
				doc := fmt.Sprintf(`{"id":"%s","seq":%d,"pad":"%s"}`, id, i, pad)
				want[id] = doc
				ids = append(ids, []byte(id))
				docs = append(docs, []byte(doc))
				if len(ids) == 200 {
					insertDocBatch(t, col, ids, docs)
					ids, docs = ids[:0], docs[:0]
				}
			}
			if len(ids) > 0 {
				insertDocBatch(t, col, ids, docs)
			}

			verifyScan := func(t *testing.T, scanName string, opts ParallelRowScanOptions, wantSubset map[string]string) {
				t.Helper()
				t.Run(scanName, func(t *testing.T) {
					var mu sync.Mutex
					got := make(map[string]string, len(wantSubset))
					mismatches := 0
					var firstMismatch string
					err := col.ScanBorrowedDocumentsParallel(context.Background(), opts, func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error {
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
							v := string(rec.Document)
							if wv, exists := wantSubset[k]; !exists || wv != v {
								mu.Lock()
								mismatches++
								if firstMismatch == "" {
									firstMismatch = fmt.Sprintf("worker=%d key=%q got=%q want=%q", workerID, k, v, wv)
								}
								mu.Unlock()
							}
							if _, dup := local[k]; dup {
								return fmt.Errorf("worker %d saw duplicate key %q", workerID, k)
							}
							local[k] = v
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
						t.Fatalf("ScanBorrowedDocumentsParallel: %v", err)
					}
					if mismatches > 0 {
						t.Fatalf("saw %d mismatched (ID, Document) pairs; first: %s", mismatches, firstMismatch)
					}
					assertDocMapEqual(t, got, wantSubset)
				})
			}

			verifyScan(t, "full_4_workers", ParallelRowScanOptions{Workers: 4}, want)

			boundedWant := make(map[string]string, 1500)
			for i := 250; i < 1750; i++ {
				id := fmt.Sprintf("doc-%06d", i)
				boundedWant[id] = want[id]
			}
			verifyScan(t, "bounded_4_workers", ParallelRowScanOptions{
				Workers: 4,
				StartID: []byte("doc-000250"),
				EndID:   []byte("doc-001750"),
			}, boundedWant)
		})
	}

	runCase(t, "backend_prefix_compressed", func(t *testing.T) (*backenddb.DB, func()) {
		db, err := backenddb.Open(backenddb.Options{
			Dir:                   t.TempDir(),
			LeafPrefixCompression: true,
			ValueLog: backenddb.ValueLogOptions{
				PointerThreshold: 1,
			},
		})
		if err != nil {
			t.Fatalf("backenddb.Open: %v", err)
		}
		return db, func() { _ = db.Close() }
	})

	runCase(t, "cached_leaflog_profile", func(t *testing.T) (*backenddb.DB, func()) {
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.ValueLog.PointerThreshold = 1
		opts.ValueLog.Compression = treedb.ValueLogCompressionOff
		backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
		}
		return backend, func() { _ = cleanup() }
	})
}

func TestScanBorrowedDocumentsParallel_ShardBoundaryExactRowCount_6223(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.ValueLog.PointerThreshold = 1
	opts.ValueLog.Compression = treedb.ValueLogCompressionOff
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	manager := NewCollectionManager(backend)
	defer func() { _ = manager.Close() }()

	if _, err := manager.CreateCollection(&CollectionMeta{
		Name: "shard_boundary_6223",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := manager.OpenCollection("shard_boundary_6223")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const totalDocs = 12000
	pad := strings.Repeat("y", 256)
	want := make(map[string]string, totalDocs)
	ids := make([][]byte, 0, 500)
	docs := make([][]byte, 0, 500)
	for i := 0; i < totalDocs; i++ {
		id := fmt.Sprintf("doc-%06d", i)
		doc := fmt.Sprintf(`{"id":"%s","seq":%d,"pad":"%s"}`, id, i, pad)
		want[id] = doc
		ids = append(ids, []byte(id))
		docs = append(docs, []byte(doc))
		if len(ids) == 500 {
			insertDocBatch(t, col, ids, docs)
			ids, docs = ids[:0], docs[:0]
		}
	}
	if len(ids) > 0 {
		insertDocBatch(t, col, ids, docs)
	}

	midWant := make(map[string]string, 200)
	for i := 5000; i < 5200; i++ {
		id := fmt.Sprintf("doc-%06d", i)
		midWant[id] = want[id]
	}

	for _, workers := range []int{1, 4, 8, 12} {
		for _, tc := range []struct {
			name    string
			startID []byte
			endID   []byte
			want    map[string]string
		}{
			{name: "full", want: want},
			{name: "midpoint_200", startID: []byte("doc-005000"), endID: []byte("doc-005200"), want: midWant},
		} {
			t.Run(fmt.Sprintf("%s_w%d", tc.name, workers), func(t *testing.T) {
				var mu sync.Mutex
				got := make(map[string]string, len(tc.want))
				totalYielded := 0
				err := col.ScanBorrowedDocumentsParallel(context.Background(), ParallelRowScanOptions{
					Workers: workers,
					StartID: tc.startID,
					EndID:   tc.endID,
				}, func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error {
					local := make(map[string]string)
					localCount := 0
					for {
						rec, ok, err := next()
						if err != nil {
							return err
						}
						if !ok {
							break
						}
						localCount++
						k := string(rec.ID)
						v := string(rec.Document)
						if _, dup := local[k]; dup {
							return fmt.Errorf("worker %d duplicate key %q", workerID, k)
						}
						local[k] = v
					}
					mu.Lock()
					defer mu.Unlock()
					totalYielded += localCount
					for k, v := range local {
						if _, dup := got[k]; dup {
							return fmt.Errorf("cross-worker duplicate key %q", k)
						}
						got[k] = v
					}
					return nil
				})
				if err != nil {
					t.Fatalf("ScanBorrowedDocumentsParallel: %v", err)
				}
				if totalYielded != len(tc.want) {
					t.Fatalf("totalYielded=%d want=%d (unique=%d)", totalYielded, len(tc.want), len(got))
				}
				assertDocMapEqual(t, got, tc.want)
			})
		}
	}
}
