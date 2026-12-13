package collections

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
)

func openBorrowedScan7444Fixture(tb testing.TB, dir string) (*treedb.DB, *CollectionManager, *Collection) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
	opts.MemtableMode = "cow_btree"
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.Compression = treedb.ValueLogCompressionBlock
	opts.ValueLog.BlockCodec = treedb.ValueLogBlockLZ4
	db, err := treedb.Open(opts)
	if err != nil {
		tb.Fatal(err)
	}
	backend, err := db.NativeSemanticBackend()
	if err != nil {
		_ = db.Close()
		tb.Fatal(err)
	}
	mgr := NewCollectionManager(backend)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "docs7444",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
	}); err != nil {
		_ = mgr.Close()
		_ = db.Close()
		tb.Fatal(err)
	}
	col, err := mgr.OpenCollection("docs7444")
	if err != nil {
		_ = mgr.Close()
		_ = db.Close()
		tb.Fatal(err)
	}
	return db, mgr, col
}

func makeBorrowedScan7444Doc(i int, payloadPad string) []byte {
	tag := "normal"
	if i%100 == 0 {
		tag = "target_1pct"
	}
	return []byte(fmt.Sprintf(`{"id":%d,"tag":"%s","did":"did:plc:user%06d","time_us":%d,"kind":"commit","payload":"%s"}`, i, tag, i, 1730000000000000+i, payloadPad))
}

func TestScanBorrowedDocuments_7444_ConcurrentCheckpointAndCompactStorage(t *testing.T) {
	db, mgr, col := openBorrowedScan7444Fixture(t, t.TempDir())
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()

	const nDocs = 512
	pad := string(bytes.Repeat([]byte("a"), 512))
	ids := make([][]byte, 0, 64)
	docs := make([][]byte, 0, 64)
	for i := 0; i < nDocs; i++ {
		ids = append(ids, []byte(fmt.Sprintf("doc-%06d", i)))
		docs = append(docs, makeBorrowedScan7444Doc(i, pad))
		if len(ids) == 64 || i == nDocs-1 {
			if err := col.nativeJSON.InsertBatch(col.name, ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}
			ids = ids[:0]
			docs = docs[:0]
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	var stop atomic.Bool
	var errCh = make(chan error, 8)
	var wg sync.WaitGroup

	// Concurrent borrowed scanners exercising grouped-frame borrowed reads.
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			needle := []byte(`"tag":"target_1pct"`)
			for !stop.Load() {
				count := 0
				matches := 0
				_, err := col.ScanBorrowedDocumentsFunc(nDocs+1, func(rec BorrowedDocumentRecord) (bool, error) {
					if len(rec.ID) == 0 || len(rec.Document) < 64 || rec.Document[0] != '{' || rec.Document[len(rec.Document)-1] != '}' {
						return false, fmt.Errorf("corrupt borrowed doc id=%q len=%d", rec.ID, len(rec.Document))
					}
					count++
					if bytes.Contains(rec.Document, needle) {
						matches++
					}
					return true, nil
				})
				if err != nil {
					errCh <- err
					return
				}
				if count < nDocs || matches < 6 {
					errCh <- fmt.Errorf("unexpected scan count=%d matches=%d", count, matches)
					return
				}
			}
		}()
	}

	// Concurrent Checkpoint + CompactStorage clearing/rotating grouped-frame caches.
	for iter := 0; iter < 4; iter++ {
		extraID := []byte(fmt.Sprintf("doc-extra-%03d", iter))
		extraDoc := makeBorrowedScan7444Doc(nDocs+iter, pad)
		if _, err := col.Insert(extraID, extraDoc); err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("Insert extra %d: %v", iter, err)
		}
		if err := db.Checkpoint(); err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("Checkpoint %d: %v", iter, err)
		}
		if _, err := db.CompactStorage(context.Background(), treedb.CompactStorageOptions{}); err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("CompactStorage %d: %v", iter, err)
		}
	}

	stop.Store(true)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func BenchmarkScanBorrowedDocuments_7444_OnePercentSelectivity(b *testing.B) {
	db, mgr, col := openBorrowedScan7444Fixture(b, b.TempDir())
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()

	const nDocs = 4000
	pad := string(bytes.Repeat([]byte("p"), 1024))
	ids := make([][]byte, 0, 128)
	docs := make([][]byte, 0, 128)
	for i := 0; i < nDocs; i++ {
		ids = append(ids, []byte(fmt.Sprintf("doc-%06d", i)))
		docs = append(docs, makeBorrowedScan7444Doc(i, pad))
		if len(ids) == 128 || i == nDocs-1 {
			if err := col.nativeJSON.InsertBatch(col.name, ids, docs); err != nil {
				b.Fatalf("InsertBatch: %v", err)
			}
			ids = ids[:0]
			docs = docs[:0]
		}
	}
	if err := db.Checkpoint(); err != nil {
		b.Fatalf("Checkpoint: %v", err)
	}

	needle := []byte(`"tag":"target_1pct"`)
	// Warm grouped-frame cache once before timing.
	var warmMatches int
	if _, err := col.ScanBorrowedDocumentsFunc(nDocs+1, func(rec BorrowedDocumentRecord) (bool, error) {
		if bytes.Contains(rec.Document, needle) {
			warmMatches++
		}
		return true, nil
	}); err != nil {
		b.Fatal(err)
	}
	if warmMatches != nDocs/100 {
		b.Fatalf("warmMatches=%d want %d", warmMatches, nDocs/100)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		matches := 0
		if _, err := col.ScanBorrowedDocumentsFunc(nDocs+1, func(rec BorrowedDocumentRecord) (bool, error) {
			if bytes.Contains(rec.Document, needle) {
				matches++
			}
			return true, nil
		}); err != nil {
			b.Fatal(err)
		}
		if matches != nDocs/100 {
			b.Fatalf("matches=%d want %d", matches, nDocs/100)
		}
	}
}
