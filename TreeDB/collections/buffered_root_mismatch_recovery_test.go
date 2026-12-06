package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func openBufferedIndexedRecoveryTestCollection(t *testing.T, d *backenddb.DB) (*CollectionManager, *Collection) {
	t.Helper()
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "users",
		Options: CollectionOptions{
			BufferedIndexedWrites: true,
		},
		Indexes: []IndexDefinition{
			{Name: "email", Field: "email", ValueType: IndexValueString, Unique: true},
			{Name: "city", Field: "city", ValueType: IndexValueString},
		},
	}); err != nil {
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("users")
	if err != nil {
		t.Fatalf("open collection: %v", err)
	}
	return mgr, col
}

func TestCollectionBufferedIndexedRootAdvanceByConcurrentHandleRecoversOnFlushAndInsertBatch(t *testing.T) {
	t.Run("flush_rebases_non_conflicting_inserts", func(t *testing.T) {
		d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = d.Close() }()

		_, left := openBufferedIndexedRecoveryTestCollection(t, d)
		if _, err := left.InsertBatch(
			[][]byte{[]byte("u1")},
			[][]byte{[]byte(`{"email":"ada@example.com","city":"hnl"}`)},
		); err != nil {
			t.Fatalf("left stage u1: %v", err)
		}

		right, err := NewCollectionManager(d).OpenCollection("users")
		if err != nil {
			t.Fatalf("open right collection: %v", err)
		}
		if _, err := right.InsertBatch(
			[][]byte{[]byte("u2")},
			[][]byte{[]byte(`{"email":"grace@example.com","city":"nyc"}`)},
		); err != nil {
			t.Fatalf("right insert u2: %v", err)
		}
		if err := right.Flush(); err != nil {
			t.Fatalf("right flush: %v", err)
		}

		if err := left.Flush(); err != nil {
			t.Fatalf("left Flush after concurrent root advance: %v", err)
		}

		verify, err := NewCollectionManager(d).OpenCollection("users")
		if err != nil {
			t.Fatalf("open verify collection: %v", err)
		}
		for _, tc := range []struct {
			id    string
			email string
			city  string
		}{
			{id: "u1", email: "ada@example.com", city: "hnl"},
			{id: "u2", email: "grace@example.com", city: "nyc"},
		} {
			got, err := verify.Get([]byte(tc.id))
			if err != nil {
				t.Fatalf("verify Get(%s): %v", tc.id, err)
			}
			want := fmt.Sprintf(`{"email":%q,"city":%q}`, tc.email, tc.city)
			if string(got) != want {
				t.Fatalf("verify Get(%s)=%q want %q", tc.id, got, want)
			}
			ids, err := verify.FindByIndexValue("email", tc.email)
			if err != nil {
				t.Fatalf("verify FindByIndexValue(email=%s): %v", tc.email, err)
			}
			if len(ids) != 1 || string(ids[0]) != tc.id {
				t.Fatalf("verify email=%s ids=%q want [%s]", tc.email, ids, tc.id)
			}
		}
	})

	t.Run("insert_batch_drains_and_recovers_without_wedge", func(t *testing.T) {
		d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = d.Close() }()

		_, left := openBufferedIndexedRecoveryTestCollection(t, d)
		if _, err := left.InsertBatch(
			[][]byte{[]byte("u1")},
			[][]byte{[]byte(`{"email":"ada@example.com","city":"hnl"}`)},
		); err != nil {
			t.Fatalf("left stage u1: %v", err)
		}

		right, err := NewCollectionManager(d).OpenCollection("users")
		if err != nil {
			t.Fatalf("open right collection: %v", err)
		}
		if _, err := right.InsertBatch(
			[][]byte{[]byte("u2")},
			[][]byte{[]byte(`{"email":"grace@example.com","city":"nyc"}`)},
		); err != nil {
			t.Fatalf("right insert u2: %v", err)
		}
		if err := right.Flush(); err != nil {
			t.Fatalf("right flush: %v", err)
		}

		if _, err := left.InsertBatch(
			[][]byte{[]byte("u3")},
			[][]byte{[]byte(`{"email":"lin@example.com","city":"sfo"}`)},
		); err != nil {
			t.Fatalf("left InsertBatch after concurrent root advance: %v", err)
		}
		if err := left.Flush(); err != nil {
			t.Fatalf("left Flush after recovery InsertBatch: %v", err)
		}

		verify, err := NewCollectionManager(d).OpenCollection("users")
		if err != nil {
			t.Fatalf("open verify collection: %v", err)
		}
		for _, tc := range []struct {
			id    string
			email string
		}{
			{id: "u1", email: "ada@example.com"},
			{id: "u2", email: "grace@example.com"},
			{id: "u3", email: "lin@example.com"},
		} {
			got, err := verify.Get([]byte(tc.id))
			if err != nil {
				t.Fatalf("verify Get(%s): %v", tc.id, err)
			}
			if !strings.Contains(string(got), tc.email) {
				t.Fatalf("verify Get(%s)=%q missing %q", tc.id, got, tc.email)
			}
			ids, err := verify.FindByIndexValue("email", tc.email)
			if err != nil {
				t.Fatalf("verify FindByIndexValue(email=%s): %v", tc.email, err)
			}
			if len(ids) != 1 || string(ids[0]) != tc.id {
				t.Fatalf("verify email=%s ids=%q want [%s]", tc.email, ids, tc.id)
			}
		}
	})

	t.Run("duplicate_primary_id_conflict_rejected", func(t *testing.T) {
		d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = d.Close() }()

		_, left := openBufferedIndexedRecoveryTestCollection(t, d)
		if _, err := left.InsertBatch(
			[][]byte{[]byte("u1")},
			[][]byte{[]byte(`{"email":"ada@example.com","city":"hnl"}`)},
		); err != nil {
			t.Fatalf("left stage u1: %v", err)
		}

		right, err := NewCollectionManager(d).OpenCollection("users")
		if err != nil {
			t.Fatalf("open right collection: %v", err)
		}
		if _, err := right.InsertBatch(
			[][]byte{[]byte("u1")},
			[][]byte{[]byte(`{"email":"other@example.com","city":"nyc"}`)},
		); err != nil {
			t.Fatalf("right insert u1: %v", err)
		}
		if err := right.Flush(); err != nil {
			t.Fatalf("right flush: %v", err)
		}

		err = left.Flush()
		if !errors.Is(err, ErrDocumentExists) {
			t.Fatalf("left Flush with conflicting primary ID err=%v want ErrDocumentExists", err)
		}
		got, err := right.Get([]byte("u1"))
		if err != nil {
			t.Fatalf("right Get(u1): %v", err)
		}
		if want := []byte(`{"email":"other@example.com","city":"nyc"}`); !bytes.Equal(got, want) {
			t.Fatalf("right u1=%q want %q", got, want)
		}
	})

	t.Run("unique_index_conflict_rejected", func(t *testing.T) {
		d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = d.Close() }()

		_, left := openBufferedIndexedRecoveryTestCollection(t, d)
		if _, err := left.InsertBatch(
			[][]byte{[]byte("u1")},
			[][]byte{[]byte(`{"email":"ada@example.com","city":"hnl"}`)},
		); err != nil {
			t.Fatalf("left stage u1: %v", err)
		}

		right, err := NewCollectionManager(d).OpenCollection("users")
		if err != nil {
			t.Fatalf("open right collection: %v", err)
		}
		if _, err := right.InsertBatch(
			[][]byte{[]byte("u2")},
			[][]byte{[]byte(`{"email":"ada@example.com","city":"nyc"}`)},
		); err != nil {
			t.Fatalf("right insert u2: %v", err)
		}
		if err := right.Flush(); err != nil {
			t.Fatalf("right flush: %v", err)
		}

		err = left.Flush()
		if !errors.Is(err, ErrUniqueIndexConflict) {
			t.Fatalf("left Flush with conflicting unique email err=%v want ErrUniqueIndexConflict", err)
		}
	})

	t.Run("tombstoned_primary_id_allows_rebase_insert", func(t *testing.T) {
		d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = d.Close() }()

		_, left := openBufferedIndexedRecoveryTestCollection(t, d)
		right, err := NewCollectionManager(d).OpenCollection("users")
		if err != nil {
			t.Fatalf("open right collection: %v", err)
		}
		// Insert and delete u1 via right so the persisted root holds a tombstone.
		if _, err := right.InsertBatch(
			[][]byte{[]byte("u1")},
			[][]byte{[]byte(`{"email":"old@example.com","city":"hnl"}`)},
		); err != nil {
			t.Fatalf("right seed u1: %v", err)
		}
		if err := right.Flush(); err != nil {
			t.Fatalf("right seed flush: %v", err)
		}
		if err := right.Delete([]byte("u1")); err != nil {
			t.Fatalf("right delete u1: %v", err)
		}
		if err := right.Flush(); err != nil {
			t.Fatalf("right delete flush: %v", err)
		}

		// Left buffers a re-insert of u1, then right advances the root with u2.
		if _, err := left.InsertBatch(
			[][]byte{[]byte("u1")},
			[][]byte{[]byte(`{"email":"new@example.com","city":"sea"}`)},
		); err != nil {
			t.Fatalf("left reinsert u1: %v", err)
		}
		if _, err := right.InsertBatch(
			[][]byte{[]byte("u2")},
			[][]byte{[]byte(`{"email":"grace@example.com","city":"nyc"}`)},
		); err != nil {
			t.Fatalf("right insert u2: %v", err)
		}
		if err := right.Flush(); err != nil {
			t.Fatalf("right u2 flush: %v", err)
		}

		if err := left.Flush(); err != nil {
			t.Fatalf("left Flush after tombstoned re-insert + root advance: %v", err)
		}
		got, err := right.Get([]byte("u1"))
		if err != nil {
			t.Fatalf("right Get(u1): %v", err)
		}
		if want := []byte(`{"email":"new@example.com","city":"sea"}`); !bytes.Equal(got, want) {
			t.Fatalf("u1=%q want %q", got, want)
		}
	})
}

func TestCollectionBufferedIndexedRootAdvanceByValueLogRewriteRecoversWithoutWedge(t *testing.T) {
	for _, mode := range []string{"buffered_insert", "buffered_update"} {
		t.Run(mode, func(t *testing.T) {
			opts := treedb.Options{
				Dir: t.TempDir(),
				ValueLog: treedb.ValueLogOptions{
					PointerThreshold: 1,
					ForcePointers:    true,
				},
			}
			d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			defer func() { _ = cleanup() }()

			_, col := openBufferedIndexedRecoveryTestCollection(t, d)
			pad := strings.Repeat("x", 2048)
			seedIDs := make([][]byte, 0, 8)
			seedDocs := make([][]byte, 0, 8)
			for i := 0; i < 8; i++ {
				seedIDs = append(seedIDs, []byte(fmt.Sprintf("seed-%02d", i)))
				seedDocs = append(seedDocs, []byte(fmt.Sprintf(`{"email":"seed%02d@example.com","city":"hnl","pad":%q}`, i, pad)))
			}
			if _, err := col.InsertBatch(seedIDs, seedDocs); err != nil {
				t.Fatalf("seed InsertBatch: %v", err)
			}
			if err := col.Flush(); err != nil {
				t.Fatalf("seed Flush: %v", err)
			}
			if err := d.Checkpoint(); err != nil {
				t.Fatalf("seed Checkpoint: %v", err)
			}

			// Stage a buffered indexed write so domain.count > 0.
			if mode == "buffered_insert" {
				if _, err := col.InsertBatch(
					[][]byte{[]byte("buf-1")},
					[][]byte{[]byte(`{"email":"buf1@example.com","city":"sea"}`)},
				); err != nil {
					t.Fatalf("stage buf-1: %v", err)
				}
			} else {
				if _, batched, err := col.UpdateBatchIfNoSecondaryUniqueIndexChanges([]UpdateBatchItem{
					{DocumentID: []byte("seed-00"), Update: setJSONCity("sea")},
				}); err != nil {
					t.Fatalf("stage buffered update: %v", err)
				} else if !batched {
					t.Fatal("expected buffered update to be batched")
				}
			}

			snapBefore := d.AcquireSnapshot()
			if snapBefore == nil {
				t.Fatal("AcquireSnapshot before returned nil")
			}
			catBefore, err := loadCollectionCatalog(snapBefore, "users")
			if err != nil {
				_ = snapBefore.Close()
				t.Fatalf("loadCollectionCatalog before: %v", err)
			}
			rootBefore := catBefore.rootID(collectionPrimaryRootName("users"))
			pagerBefore := snapBefore.Pager()
			_ = snapBefore.Close()

			ptr := requireColumnRetainedPlacementPointer(t, d, "users", []byte("seed-00"))
			// Run online value-log rewrite directly on DB while col has buffered writes.
			if _, err := d.ValueLogRewriteOnline(context.Background(), backenddb.ValueLogRewriteOnlineOptions{
				SourceFileIDs: []uint32{ptr.FileID},
				BatchSize:     16,
				SyncEachBatch: true,
			}); err != nil {
				t.Fatalf("ValueLogRewriteOnline: %v", err)
			}

			snapAfter := d.AcquireSnapshot()
			if snapAfter == nil {
				t.Fatal("AcquireSnapshot after returned nil")
			}
			catAfter, err := loadCollectionCatalog(snapAfter, "users")
			if err != nil {
				_ = snapAfter.Close()
				t.Fatalf("loadCollectionCatalog after: %v", err)
			}
			rootAfter := catAfter.rootID(collectionPrimaryRootName("users"))
			pagerAfter := snapAfter.Pager()
			_ = snapAfter.Close()

			if pagerBefore != pagerAfter {
				t.Fatalf("expected same pager across ValueLogRewriteOnline")
			}
			if rootAfter == rootBefore {
				t.Fatalf("expected ValueLogRewriteOnline to advance users/primary root ID (stayed %d)", rootBefore)
			}

			// Subsequent InsertBatch and Flush must succeed cleanly without wedging.
			if _, err := col.InsertBatch(
				[][]byte{[]byte("buf-2")},
				[][]byte{[]byte(`{"email":"buf2@example.com","city":"sfo"}`)},
			); err != nil {
				t.Fatalf("InsertBatch after ValueLogRewriteOnline: %v", err)
			}
			if err := col.Flush(); err != nil {
				t.Fatalf("Flush after ValueLogRewriteOnline: %v", err)
			}

			verify, err := NewCollectionManager(d).OpenCollection("users")
			if err != nil {
				t.Fatalf("open verify collection: %v", err)
			}
			gotBuf2, err := verify.Get([]byte("buf-2"))
			if err != nil {
				t.Fatalf("verify Get(buf-2): %v", err)
			}
			if want := []byte(`{"email":"buf2@example.com","city":"sfo"}`); !bytes.Equal(gotBuf2, want) {
				t.Fatalf("verify Get(buf-2)=%q want %q", gotBuf2, want)
			}
			if mode == "buffered_insert" {
				ids, err := verify.FindByIndexValue("email", "buf1@example.com")
				if err != nil || len(ids) != 1 || string(ids[0]) != "buf-1" {
					t.Fatalf("verify email=buf1 ids=%q err=%v want [buf-1]", ids, err)
				}
			} else {
				ids, err := verify.FindByIndexValue("city", "sea")
				if err != nil || len(ids) != 1 || string(ids[0]) != "seed-00" {
					t.Fatalf("verify city=sea ids=%q err=%v want [seed-00]", ids, err)
				}
			}
		})
	}
}
