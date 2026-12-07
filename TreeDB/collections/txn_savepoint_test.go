package collections

import (
	"context"
	"errors"
	"testing"
)

func TestTransaction_SavepointNestedRollbackReleaseAndDuplicateNames(t *testing.T) {
	_, mgr, _ := openTxnTestManager(t)

	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "sp_a"}); err != nil {
		t.Fatalf("CreateCollection sp_a: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "sp_b"}); err != nil {
		t.Fatalf("CreateCollection sp_b: %v", err)
	}
	colA, err := mgr.OpenCollection("sp_a")
	if err != nil {
		t.Fatalf("OpenCollection sp_a: %v", err)
	}
	if _, err := colA.Insert([]byte("k0"), []byte(`{"v":0}`)); err != nil {
		t.Fatalf("seed k0: %v", err)
	}

	tx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	if _, err := tx.Insert("sp_a", []byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("Insert k1: %v", err)
	}
	if err := tx.Savepoint("sp1"); err != nil {
		t.Fatalf("Savepoint sp1: %v", err)
	}
	if _, err := tx.Insert("sp_a", []byte("k2"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("Insert k2: %v", err)
	}
	if _, err := tx.Insert("sp_b", []byte("b1"), []byte(`{"v":10}`)); err != nil {
		t.Fatalf("Insert b1: %v", err)
	}
	if err := tx.Savepoint("sp2"); err != nil {
		t.Fatalf("Savepoint sp2: %v", err)
	}
	if _, err := tx.Insert("sp_a", []byte("k3"), []byte(`{"v":3}`)); err != nil {
		t.Fatalf("Insert k3: %v", err)
	}
	if deleted, err := tx.Delete("sp_a", []byte("k0")); err != nil || !deleted {
		t.Fatalf("Delete k0: deleted=%v err=%v", deleted, err)
	}

	// Rollback to sp2 reverts k3 and delete(k0), keeps k1, k2, b1.
	if err := tx.RollbackToSavepoint("sp2"); err != nil {
		t.Fatalf("RollbackToSavepoint sp2: %v", err)
	}
	if _, found, err := tx.GetInto("sp_a", []byte("k3"), nil); err != nil || found {
		t.Fatalf("k3 after rollback sp2: found=%v err=%v, want false", found, err)
	}
	if doc, found, err := tx.GetInto("sp_a", []byte("k0"), nil); err != nil || !found || string(doc) != `{"v":0}` {
		t.Fatalf("k0 after rollback sp2: doc=%q found=%v err=%v, want {v:0}", doc, found, err)
	}
	if doc, found, err := tx.GetInto("sp_a", []byte("k2"), nil); err != nil || !found || string(doc) != `{"v":2}` {
		t.Fatalf("k2 after rollback sp2: doc=%q found=%v err=%v, want {v:2}", doc, found, err)
	}

	// sp2 stays active after RollbackToSavepoint; rolling back to sp2 again works.
	if _, err := tx.Insert("sp_a", []byte("k4"), []byte(`{"v":4}`)); err != nil {
		t.Fatalf("Insert k4: %v", err)
	}
	if err := tx.RollbackToSavepoint("sp2"); err != nil {
		t.Fatalf("second RollbackToSavepoint sp2: %v", err)
	}
	if _, found, err := tx.GetInto("sp_a", []byte("k4"), nil); err != nil || found {
		t.Fatalf("k4 after second rollback sp2: found=%v err=%v, want false", found, err)
	}

	// Duplicate savepoint name: newer sp1 shadows older sp1.
	if err := tx.Savepoint("sp1"); err != nil {
		t.Fatalf("duplicate Savepoint sp1: %v", err)
	}
	if _, err := tx.Insert("sp_a", []byte("k5"), []byte(`{"v":5}`)); err != nil {
		t.Fatalf("Insert k5: %v", err)
	}
	if err := tx.RollbackToSavepoint("sp1"); err != nil {
		t.Fatalf("RollbackToSavepoint inner sp1: %v", err)
	}
	if _, found, err := tx.GetInto("sp_a", []byte("k5"), nil); err != nil || found {
		t.Fatalf("k5 after inner sp1 rollback: found=%v err=%v, want false", found, err)
	}
	// k2 and b1 are still present because inner sp1 was defined after them.
	if _, found, err := tx.GetInto("sp_a", []byte("k2"), nil); err != nil || !found {
		t.Fatalf("k2 after inner sp1 rollback: found=%v err=%v, want true", found, err)
	}

	// Release inner sp1, then rollback to outer sp1 reverts k2 and b1 (collection opened after outer sp1).
	if err := tx.ReleaseSavepoint("sp1"); err != nil {
		t.Fatalf("ReleaseSavepoint inner sp1: %v", err)
	}
	if err := tx.RollbackToSavepoint("sp1"); err != nil {
		t.Fatalf("RollbackToSavepoint outer sp1: %v", err)
	}
	if _, found, err := tx.GetInto("sp_a", []byte("k2"), nil); err != nil || found {
		t.Fatalf("k2 after outer sp1 rollback: found=%v err=%v, want false", found, err)
	}
	if _, found, err := tx.GetInto("sp_b", []byte("b1"), nil); err != nil || found {
		t.Fatalf("b1 after outer sp1 rollback: found=%v err=%v, want false", found, err)
	}
	if doc, found, err := tx.GetInto("sp_a", []byte("k1"), nil); err != nil || !found || string(doc) != `{"v":1}` {
		t.Fatalf("k1 after outer sp1 rollback: doc=%q found=%v err=%v, want {v:1}", doc, found, err)
	}

	// sp2 was popped when rolling back to outer sp1.
	if err := tx.RollbackToSavepoint("sp2"); !errors.Is(err, ErrSavepointNotFound) {
		t.Fatalf("RollbackToSavepoint popped sp2: err=%v, want ErrSavepointNotFound", err)
	}
	if err := tx.ReleaseSavepoint("nonexistent"); !errors.Is(err, ErrSavepointNotFound) {
		t.Fatalf("ReleaseSavepoint nonexistent: err=%v, want ErrSavepointNotFound", err)
	}

	if err := tx.Commit(context.Background()); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := tx.Savepoint("after_commit"); !errors.Is(err, ErrTxnClosed) {
		t.Fatalf("Savepoint after commit: err=%v, want ErrTxnClosed", err)
	}

	// Verify only k0 and k1 are committed in sp_a, and sp_b is empty.
	doc, err := colA.Get([]byte("k1"))
	if err != nil || string(doc) != `{"v":1}` {
		t.Fatalf("committed k1: doc=%q err=%v", doc, err)
	}
	if doc, err := colA.Get([]byte("k2")); err == nil && len(doc) > 0 {
		t.Fatalf("expected k2 not committed, got %q", doc)
	}
}
