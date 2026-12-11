package collections

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
)

func TestCollectionReadViewVisitIndexRangeIDs_SnapshotIsolationAndReentrantFetch(t *testing.T) {
	run := func(t *testing.T, col *Collection) {
		t.Helper()
		for _, item := range []struct {
			id  string
			doc string
		}{
			{"d1", `{"score": 10}`},
			{"d2", `{"score": 20}`},
			{"d3", `{"score": 30}`},
			{"d4", `{"score": 40}`},
		} {
			if _, err := col.Insert([]byte(item.id), []byte(item.doc)); err != nil {
				t.Fatalf("insert %s: %v", item.id, err)
			}
		}

		view, err := col.OpenCollectionReadView()
		if err != nil {
			t.Fatalf("open read view: %v", err)
		}
		defer func() { _ = view.Close() }()

		// Mutate after capturing view:
		// - d2 moves out of [15, 35]
		// - d3 is deleted
		// - d5 is inserted into [15, 35]
		if _, err := col.Replace([]byte("d2"), []byte(`{"score": 99}`)); err != nil {
			t.Fatalf("update d2: %v", err)
		}
		if err := col.Delete([]byte("d3")); err != nil {
			t.Fatalf("delete d3: %v", err)
		}
		if _, err := col.Insert([]byte("d5"), []byte(`{"score": 25}`)); err != nil {
			t.Fatalf("insert d5: %v", err)
		}

		opts := IndexRangeOptions{
			Lower: IndexRangeBound{Value: int64(15), Inclusive: true},
			Upper: IndexRangeBound{Value: int64(35), Inclusive: true},
		}
		var gotIDs []string
		truncated, err := view.VisitIndexRangeIDs("score_idx", opts, func(id []byte) (bool, error) {
			// Verify re-entrant FetchDocumentsByID inside the callback does not deadlock
			// and observes the same captured snapshot.
			resp, fetchErr := view.FetchDocumentsByID([][]byte{id}, DocumentFetchOptions{})
			if fetchErr != nil {
				return false, fetchErr
			}
			if len(resp.Results) != 1 || !resp.Results[0].Found {
				t.Errorf("re-entrant fetch for %q not found in captured view", id)
			}
			gotIDs = append(gotIDs, string(id))
			return true, nil
		})
		if err != nil {
			t.Fatalf("VisitIndexRangeIDs: %v", err)
		}
		if truncated {
			t.Fatalf("truncated=true want false")
		}
		slices.Sort(gotIDs)
		wantIDs := []string{"d2", "d3"}
		if !slices.Equal(gotIDs, wantIDs) {
			t.Fatalf("gotIDs=%v want %v", gotIDs, wantIDs)
		}

		// Verify early stop via callback returning (false, nil).
		visited := 0
		if _, err := view.VisitIndexRangeIDs("score_idx", opts, func(id []byte) (bool, error) {
			visited++
			return false, nil
		}); err != nil {
			t.Fatalf("VisitIndexRangeIDs early stop: %v", err)
		}
		if visited != 1 {
			t.Fatalf("early stop visited=%d want 1", visited)
		}
	}

	meta := &CollectionMeta{
		Name: "items",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
		Indexes: []IndexDefinition{
			{Name: "score_idx", Field: "score", ValueType: IndexValueInt64},
		},
	}

	t.Run("StandardReadView", func(t *testing.T) {
		db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = db.Close() }()
		mgr := NewCollectionManager(db)
		if _, err := mgr.CreateCollection(meta); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("items")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		run(t, col)
	})

	t.Run("NativeJSONReadView", func(t *testing.T) {
		_, _, col := openNativeProducerAdmissionFixture(t, meta)
		run(t, col)
	})
}

func TestCollectionReadViewVisitIndexRangeIDs_NativeMultikeyDedupCOWBudget(t *testing.T) {
	meta := &CollectionMeta{
		Name: "multikey_items",
		Options: CollectionOptions{
			DocumentFormat:          DocumentFormatJSON,
			AllowArrayValuesInIndex: true,
		},
		Indexes: []IndexDefinition{
			{Name: "score_idx", Field: "score", ValueType: IndexValueInt64, MultiKey: true},
		},
	}
	backend, _, col := openNativeProducerAdmissionFixture(t, meta)

	for i := 0; i < 64; i++ {
		id := fmt.Sprintf("doc-%03d", i)
		doc := fmt.Sprintf(`{"score": [%d, %d]}`, 10+i, 20+i)
		if _, err := col.Insert([]byte(id), []byte(doc)); err != nil {
			t.Fatalf("insert %s: %v", id, err)
		}
	}
	// Drain asynchronous semantic cleanup from the seed inserts so background
	// COW lease releases cannot race with avail sizing or the before/after leak check.
	if err := backend.JoinNativeSemanticCleanupForTest(); err != nil {
		t.Fatalf("join semantic cleanup: %v", err)
	}

	view, err := col.OpenCollectionReadView()
	if err != nil {
		t.Fatalf("open read view: %v", err)
	}
	defer func() { _ = view.Close() }()

	budget := view.nativeRead.capture.NativeAllocator().(nativeHNSWAdmissionBudget)
	avail := budget.Limits().MaxInFlightBytes - budget.Stats().ReservedBytes
	const headroom = 16 << 10 // enough for cursor/projection, not 64 multikey dedup entries
	if avail <= headroom {
		t.Fatalf("unexpectedly tight budget: avail=%d headroom=%d", avail, headroom)
	}
	blocker, err := view.nativeRead.capture.NativeAllocator().AdmitNativeBytes(avail - headroom)
	if err != nil {
		t.Fatalf("admit blocker: %v", err)
	}
	before := budget.Stats()

	opts := IndexRangeOptions{
		Lower: IndexRangeBound{Value: int64(0), Inclusive: true},
		Upper: IndexRangeBound{Value: int64(200), Inclusive: true},
	}
	_, err = view.VisitIndexRangeIDs("score_idx", opts, func(id []byte) (bool, error) {
		return true, nil
	})
	after := budget.Stats()
	blocker.Close()

	if !errors.Is(err, memtable.ErrCOWCapacity) {
		t.Fatalf("VisitIndexRangeIDs err=%v want ErrCOWCapacity", err)
	}
	if after.ReservedBytes != before.ReservedBytes || after.ExternalLeases != before.ExternalLeases {
		t.Fatalf("COW lease leaked: before=%+v after=%+v", before, after)
	}
}
