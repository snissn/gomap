package collections

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

type borrowedScanFixtureDB interface {
	Checkpoint() error
	Close() error
}

type backendFixtureDB struct {
	db *backenddb.DB
}

func (b backendFixtureDB) Checkpoint() error { return nil }
func (b backendFixtureDB) Close() error      { return b.db.Close() }

func openBorrowedScanFixture(tb testing.TB, dir string, native bool, pointerThreshold int, format DocumentFormat, create bool) (borrowedScanFixtureDB, *CollectionManager, *Collection) {
	tb.Helper()
	var owner borrowedScanFixtureDB
	var backend *backenddb.DB
	if native {
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
		opts.MemtableMode = "cow_btree"
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.ValueLog.PointerThreshold = pointerThreshold
		db, err := treedb.Open(opts)
		if err != nil {
			tb.Fatal(err)
		}
		backend, err = db.NativeSemanticBackend()
		if err != nil {
			_ = db.Close()
			tb.Fatal(err)
		}
		owner = db
	} else {
		db, err := backenddb.Open(backenddb.Options{
			Dir: dir,
			ValueLog: backenddb.ValueLogOptions{
				PointerThreshold: pointerThreshold,
			},
		})
		if err != nil {
			tb.Fatal(err)
		}
		backend = db
		owner = backendFixtureDB{db: db}
	}
	manager := NewCollectionManager(backend)
	if create {
		if _, err := manager.CreateCollection(&CollectionMeta{
			Name: "docs",
			Options: CollectionOptions{
				DocumentFormat: format,
			},
		}); err != nil {
			_ = manager.Close()
			_ = owner.Close()
			tb.Fatal(err)
		}
	}
	col, err := manager.OpenCollection("docs")
	if err != nil {
		_ = manager.Close()
		_ = owner.Close()
		tb.Fatal(err)
	}
	return owner, manager, col
}

func TestScanBorrowedDocuments_Contracts(t *testing.T) {
	var nilCol *Collection
	if _, err := nilCol.ScanBorrowedDocumentsFunc(1, func(BorrowedDocumentRecord) (bool, error) { return true, nil }); !errors.Is(err, errCollectionNil) {
		t.Fatalf("nil collection err=%v, want errCollectionNil", err)
	}
	if _, err := nilCol.ScanBorrowedDocumentsAfterFunc([]byte("a"), 1, func(BorrowedDocumentRecord) (bool, error) { return true, nil }); !errors.Is(err, errCollectionNil) {
		t.Fatalf("nil collection after err=%v, want errCollectionNil", err)
	}

	nilDBCol := &Collection{name: "docs"}
	if _, err := nilDBCol.ScanBorrowedDocumentsFunc(1, func(BorrowedDocumentRecord) (bool, error) { return true, nil }); !errors.Is(err, errCollectionDBNil) {
		t.Fatalf("nil db err=%v, want errCollectionDBNil", err)
	}

	for _, native := range []bool{false, true} {
		name := "backend"
		if native {
			name = "native"
		}
		t.Run(name, func(t *testing.T) {
			owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), native, 64, DocumentFormatJSON, true)
			defer func() {
				_ = mgr.Close()
				_ = owner.Close()
			}()

			for _, maxDocs := range []int{0, -1, -100} {
				if _, err := col.ScanBorrowedDocumentsFunc(maxDocs, func(BorrowedDocumentRecord) (bool, error) { return true, nil }); err == nil {
					t.Fatalf("maxDocuments=%d: expected error, got nil", maxDocs)
				}
				if _, err := col.ScanBorrowedDocumentsAfterFunc([]byte("a"), maxDocs, func(BorrowedDocumentRecord) (bool, error) { return true, nil }); err == nil {
					t.Fatalf("after maxDocuments=%d: expected error, got nil", maxDocs)
				}
			}
			if _, err := col.ScanBorrowedDocumentsFunc(10, nil); err == nil {
				t.Fatalf("nil fn: expected error, got nil")
			}
			if _, err := col.ScanBorrowedDocumentsAfterFunc([]byte("a"), 10, nil); err == nil {
				t.Fatalf("after nil fn: expected error, got nil")
			}

			// Empty collection.
			called := 0
			truncated, err := col.ScanBorrowedDocumentsFunc(10, func(BorrowedDocumentRecord) (bool, error) {
				called++
				return true, nil
			})
			if err != nil || truncated || called != 0 {
				t.Fatalf("empty scan: truncated=%v called=%d err=%v", truncated, called, err)
			}
		})
	}
}

func TestScanBorrowedDocuments_ParityPaginationTombstonesAndReopen(t *testing.T) {
	for _, native := range []bool{false, true} {
		for _, pointerThreshold := range []int{1, 65536} {
			name := fmt.Sprintf("native=%v/ptr=%d", native, pointerThreshold)
			t.Run(name, func(t *testing.T) {
				dir := t.TempDir()
				owner, mgr, col := openBorrowedScanFixture(t, dir, native, pointerThreshold, DocumentFormatJSON, true)

				const total = 40
				for i := 0; i < total; i++ {
					id := []byte(fmt.Sprintf("doc-%03d", i))
					doc := []byte(fmt.Sprintf(`{"id":%d,"kind":"commit","payload":"%s"}`, i, bytes.Repeat([]byte("x"), 128+(i%5)*64)))
					if _, err := col.Insert(id, doc); err != nil {
						t.Fatalf("insert %d: %v", i, err)
					}
				}
				// Update a few and delete a few (including first, middle, last).
				for _, idx := range []int{0, 5, 19, 39} {
					id := []byte(fmt.Sprintf("doc-%03d", idx))
					if err := col.Delete(id); err != nil {
						t.Fatalf("delete %d: %v", idx, err)
					}
				}
				for _, idx := range []int{1, 10, 38} {
					id := []byte(fmt.Sprintf("doc-%03d", idx))
					doc := []byte(fmt.Sprintf(`{"id":%d,"kind":"updated","payload":"%s"}`, idx, bytes.Repeat([]byte("u"), 200)))
					if _, _, err := col.Update(id, func([]byte) ([]byte, bool, error) { return doc, true, nil }); err != nil {
						t.Fatalf("update %d: %v", idx, err)
					}
				}

				verifyAll := func(c *Collection, phase string) {
					t.Helper()
					var want []DocumentRecord
					wantTrunc, err := c.ScanDocumentsFunc(1000, func(rec DocumentRecord) (bool, error) {
						want = append(want, DocumentRecord{
							ID:       bytes.Clone(rec.ID),
							Document: bytes.Clone(rec.Document),
						})
						return true, nil
					})
					if err != nil || wantTrunc {
						t.Fatalf("%s oracle ScanDocumentsFunc: trunc=%v err=%v", phase, wantTrunc, err)
					}
					if len(want) != total-4 {
						t.Fatalf("%s want %d live docs, got %d", phase, total-4, len(want))
					}

					// Full scan.
					var got []DocumentRecord
					trunc, err := c.ScanBorrowedDocumentsFunc(1000, func(rec BorrowedDocumentRecord) (bool, error) {
						got = append(got, DocumentRecord{
							ID:       bytes.Clone(rec.ID),
							Document: bytes.Clone(rec.Document),
						})
						return true, nil
					})
					if err != nil || trunc {
						t.Fatalf("%s full borrowed scan: trunc=%v err=%v", phase, trunc, err)
					}
					if len(got) != len(want) {
						t.Fatalf("%s full borrowed scan len=%d want=%d", phase, len(got), len(want))
					}
					for i := range want {
						if !bytes.Equal(got[i].ID, want[i].ID) || !bytes.Equal(got[i].Document, want[i].Document) {
							t.Fatalf("%s mismatch at %d: got (%q,%q) want (%q,%q)", phase, i, got[i].ID, got[i].Document, want[i].ID, want[i].Document)
						}
					}

					// Exact limit == len(want) must NOT report truncated.
					count := 0
					trunc, err = c.ScanBorrowedDocumentsFunc(len(want), func(BorrowedDocumentRecord) (bool, error) {
						count++
						return true, nil
					})
					if err != nil || trunc || count != len(want) {
						t.Fatalf("%s exact limit: trunc=%v count=%d err=%v", phase, trunc, count, err)
					}

					// Limit == len(want)-1 MUST report truncated == true.
					count = 0
					trunc, err = c.ScanBorrowedDocumentsFunc(len(want)-1, func(BorrowedDocumentRecord) (bool, error) {
						count++
						return true, nil
					})
					if err != nil || !trunc || count != len(want)-1 {
						t.Fatalf("%s limit-1: trunc=%v count=%d err=%v", phase, trunc, count, err)
					}

					// Early stop returns (false, nil) even when more docs exist.
					count = 0
					trunc, err = c.ScanBorrowedDocumentsFunc(len(want), func(BorrowedDocumentRecord) (bool, error) {
						count++
						return count < 3, nil
					})
					if err != nil || trunc || count != 3 {
						t.Fatalf("%s early stop: trunc=%v count=%d err=%v", phase, trunc, count, err)
					}

					// Callback error propagates.
					sentinel := errors.New("stop-callback")
					count = 0
					trunc, err = c.ScanBorrowedDocumentsFunc(len(want), func(BorrowedDocumentRecord) (bool, error) {
						count++
						if count == 2 {
							return false, sentinel
						}
						return true, nil
					})
					if !errors.Is(err, sentinel) || trunc {
						t.Fatalf("%s callback err: trunc=%v err=%v", phase, trunc, err)
					}

					// Cursor pagination with ScanBorrowedDocumentsAfterFunc.
					var paged []DocumentRecord
					var cursor []byte
					for {
						var pageTrunc bool
						var pageErr error
						if cursor == nil {
							pageTrunc, pageErr = c.ScanBorrowedDocumentsFunc(7, func(rec BorrowedDocumentRecord) (bool, error) {
								paged = append(paged, DocumentRecord{ID: bytes.Clone(rec.ID), Document: bytes.Clone(rec.Document)})
								cursor = append(cursor[:0], rec.ID...)
								return true, nil
							})
						} else {
							pageTrunc, pageErr = c.ScanBorrowedDocumentsAfterFunc(cursor, 7, func(rec BorrowedDocumentRecord) (bool, error) {
								paged = append(paged, DocumentRecord{ID: bytes.Clone(rec.ID), Document: bytes.Clone(rec.Document)})
								cursor = append(cursor[:0], rec.ID...)
								return true, nil
							})
						}
						if pageErr != nil {
							t.Fatalf("%s paged scan err: %v", phase, pageErr)
						}
						if !pageTrunc {
							break
						}
					}
					if len(paged) != len(want) {
						t.Fatalf("%s paged len=%d want=%d", phase, len(paged), len(want))
					}
					for i := range want {
						if !bytes.Equal(paged[i].ID, want[i].ID) || !bytes.Equal(paged[i].Document, want[i].Document) {
							t.Fatalf("%s paged mismatch at %d", phase, i)
						}
					}
				}

				verifyAll(col, "before-checkpoint")
				if err := owner.Checkpoint(); err != nil {
					t.Fatalf("checkpoint: %v", err)
				}
				verifyAll(col, "after-checkpoint")
				if err := mgr.Close(); err != nil {
					t.Fatalf("mgr close: %v", err)
				}
				if err := owner.Close(); err != nil {
					t.Fatalf("owner close: %v", err)
				}

				owner2, mgr2, col2 := openBorrowedScanFixture(t, dir, native, pointerThreshold, DocumentFormatJSON, false)
				defer func() {
					_ = mgr2.Close()
					_ = owner2.Close()
				}()
				verifyAll(col2, "after-reopen")
			})
		}
	}
}

func BenchmarkScanBorrowedDocuments(b *testing.B) {
	for _, native := range []bool{false, true} {
		mode := "backend"
		if native {
			mode = "native"
		}
		b.Run(mode, func(b *testing.B) {
			owner, mgr, col := openBorrowedScanFixture(b, b.TempDir(), native, 64, DocumentFormatJSON, true)
			defer func() {
				_ = mgr.Close()
				_ = owner.Close()
			}()
			const nDocs = 2000
			for i := 0; i < nDocs; i++ {
				id := []byte(fmt.Sprintf("doc-%06d", i))
				doc := []byte(fmt.Sprintf(`{"did":"did:plc:user%06d","time_us":%d,"kind":"commit","commit":{"collection":"app.bsky.feed.post","operation":"create","record":{"text":"hello world %d"}}}`, i, 1730000000000000+i, i))
				if _, err := col.Insert(id, doc); err != nil {
					b.Fatal(err)
				}
			}
			if err := owner.Checkpoint(); err != nil {
				b.Fatal(err)
			}

			b.Run("ScanDocumentsFunc", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					var totalBytes int
					if _, err := col.ScanDocumentsFunc(nDocs+1, func(rec DocumentRecord) (bool, error) {
						totalBytes += len(rec.ID) + len(rec.Document)
						return true, nil
					}); err != nil {
						b.Fatal(err)
					}
					if totalBytes == 0 {
						b.Fatal("empty scan")
					}
				}
			})

			b.Run("ScanBorrowedDocumentsFunc", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					var totalBytes int
					if _, err := col.ScanBorrowedDocumentsFunc(nDocs+1, func(rec BorrowedDocumentRecord) (bool, error) {
						totalBytes += len(rec.ID) + len(rec.Document)
						return true, nil
					}); err != nil {
						b.Fatal(err)
					}
					if totalBytes == 0 {
						b.Fatal("empty scan")
					}
				}
			})
		})
	}
}
