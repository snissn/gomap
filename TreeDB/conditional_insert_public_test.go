package treedb

import (
	"errors"
	"fmt"
	"testing"
)

func setIfAbsentWant(t *testing.T, tx *ConditionalTxn, key, value []byte, want bool) {
	t.Helper()
	if got, err := tx.SetIfAbsent(key, value); err != nil || got != want {
		t.Fatalf("SetIfAbsent(%q) = (%t, %v), want (%t, nil)", key, got, err, want)
	}
}

func checkConditionalInsertValues(t *testing.T, reader interface {
	Get([]byte) ([]byte, error)
}, values map[string]string) {
	t.Helper()
	for k, want := range values {
		got, err := reader.Get([]byte(k))
		if err != nil || string(got) != want {
			t.Fatalf("Get(%q) = (%q, %v), want %q", k, got, err, want)
		}
	}
}

func conditionalInsertConflict(t *testing.T, tx *ConditionalTxn) {
	t.Helper()
	if err := tx.CommitSync(); !errors.Is(err, ErrConcurrentModification) {
		t.Fatalf("CommitSync = %v, want ErrConcurrentModification", err)
	}
}

func TestConditionalSetIfAbsentCOWCut(t *testing.T) {
	db, opts, _ := cowPublicContractOpen(t, ProfileCommandWALDurable)
	key, value := []byte("owned"), []byte("original")
	tx := cowTxnOpen(t, db)
	setIfAbsentWant(t, tx, key, value, true)
	setIfAbsentWant(t, tx, key, []byte("never overwrite"), false)
	key[0] = 'O'
	value[0] = 'X'
	// Crossing the staged-index promotion threshold must preserve both the
	// old key and all subsequent duplicate decisions.
	for i := 0; i < 24; i++ {
		k := []byte(fmt.Sprintf("prefill/%03d", i))
		setIfAbsentWant(t, tx, k, []byte("other"), true)
	}
	setIfAbsentWant(t, tx, []byte("owned"), []byte("no"), false)
	checkConditionalInsertValues(t, tx, map[string]string{"owned": "original"})
	if err := tx.Delete([]byte("owned")); err != nil {
		t.Fatal(err)
	}
	setIfAbsentWant(t, tx, []byte("owned"), []byte("after tombstone"), true)
	setIfAbsentWant(t, tx, nil, nil, true)
	setIfAbsentWant(t, tx, []byte{}, []byte("empty key exists"), false)
	if err := tx.CommitSync(); err != nil {
		t.Fatal(err)
	}
	if got, err := tx.SetIfAbsent([]byte("closed"), nil); got || !errors.Is(err, ErrConditionalTxnClosed) {
		t.Fatalf("closed SetIfAbsent = (%t, %v)", got, err)
	}

	// A previously absent key is still absent in the original read cut,
	// but inserting it may not overwrite a concurrent winner at commit.
	before, winner := cowTxnOpen(t, db), cowTxnOpen(t, db)
	setIfAbsentWant(t, winner, []byte("contended"), []byte("winner"), true)
	if err := winner.CommitSync(); err != nil {
		t.Fatal(err)
	}
	setIfAbsentWant(t, before, []byte("contended"), []byte("loser"), true)
	conditionalInsertConflict(t, before)

	// False is actionable evidence, not just a no-op: it must hold even
	// when the caller's eventual write is to a different key.
	duplicate, deleter := cowTxnOpen(t, db), cowTxnOpen(t, db)
	setIfAbsentWant(t, duplicate, []byte("contended"), nil, false)
	if err := deleter.Delete([]byte("contended")); err != nil {
		t.Fatal(err)
	}
	if err := deleter.CommitSync(); err != nil {
		t.Fatal(err)
	}
	setIfAbsentWant(t, duplicate, []byte("must abort"), []byte("wrong"), true)
	conditionalInsertConflict(t, duplicate)

	absent, transient := cowTxnOpen(t, db), cowTxnOpen(t, db)
	setIfAbsentWant(t, absent, []byte("transient"), []byte("txn"), true)
	// Returning to the same absence does not erase the intervening point effect.
	setIfAbsentWant(t, transient, []byte("transient"), []byte("once"), true)
	if err := transient.Delete([]byte("transient")); err != nil {
		t.Fatal(err)
	}
	if err := transient.CommitSync(); err != nil {
		t.Fatal(err)
	}
	conditionalInsertConflict(t, absent)

	rangeTxn := cowTxnOpen(t, db)
	it, err := rangeTxn.Iterator([]byte("range/"), []byte("range0"))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := rangeTxn.SetIfAbsent([]byte("no while open"), nil); got || !errors.Is(err, ErrTxnIteratorOpen) {
		t.Fatalf("SetIfAbsent with open iterator = (%t,%v)", got, err)
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	setIfAbsentWant(t, rangeTxn, []byte("must still abort"), nil, true)
	if err := db.SetSync([]byte("range/phantom"), []byte("outside")); err != nil {
		t.Fatal(err)
	}
	conditionalInsertConflict(t, rangeTxn)

	aborted := cowTxnOpen(t, db)
	setIfAbsentWant(t, aborted, []byte("aborted"), nil, true)
	if err := aborted.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	checkConditionalInsertValues(t, reopened, map[string]string{
		"": "", "owned": "after tombstone", "range/phantom": "outside", "prefill/023": "other",
	})
	if found, err := reopened.Has(nil); err != nil || !found {
		t.Fatalf("empty durable key: found=%t err=%v", found, err)
	}
	for _, key := range []string{"contended", "must abort", "transient", "no while open", "must still abort", "aborted", "Owned"} {
		if found, err := reopened.Has([]byte(key)); err != nil || found {
			t.Fatalf("unexpected durable key %q: found=%t, err=%v", key, found, err)
		}
	}
}

func TestConditionalSetIfAbsentCOWReadSet(t *testing.T) {
	db, _, _ := cowPublicContractOpen(t, ProfileCommandWALDurable)
	const stat = "treedb.cache.conditional_txn.read_set.entries_total"
	a := db.Stats()[stat]
	tx := cowTxnOpen(t, db)
	setIfAbsentWant(t, tx, []byte("point"), []byte("value"), true)
	if err := tx.CommitSync(); err != nil {
		t.Fatal(err)
	}
	if b := db.Stats()[stat]; a == "" || b != a {
		t.Fatalf("successful insert tracked a redundant read: %q -> %q", a, b)
	}
	tx = cowTxnOpen(t, db)
	setIfAbsentWant(t, tx, []byte("point"), []byte("ignored"), false)
	if err := tx.CommitSync(); err != nil {
		t.Fatal(err)
	}
	if b := db.Stats()[stat]; b == a {
		t.Fatalf("duplicate observation did not track a read: %q -> %q", a, b)
	}
}

func TestConditionalSetIfAbsentLegacyFallback(t *testing.T) {
	for _, cached := range []bool{true, false} {
		t.Run(fmt.Sprintf("cached=%t", cached), func(t *testing.T) {
			opts := OptionsFor(ProfileNoWALFast, t.TempDir())
			opts.MemtableMode = "skiplist"
			opts.IndexOuterLeavesInValueLog = false
			var db *DB
			if cached {
				var err error
				db, err = Open(opts)
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				if db.cached == nil || db.cached.COWMode() {
					t.Fatal("expected the legacy cached fallback")
				}
			} else {
				backend, closeBackend, err := OpenBackend(opts)
				if err != nil {
					t.Fatal(err)
				}
				defer closeBackend()
				db = &DB{backend: backend}
			}
			tx := cowTxnOpen(t, db)
			setIfAbsentWant(t, tx, []byte("x"), []byte("first"), true)
			setIfAbsentWant(t, tx, []byte("x"), []byte("second"), false)
			if err := tx.CommitSync(); err != nil {
				t.Fatal(err)
			}
			checkConditionalInsertValues(t, db, map[string]string{"x": "first"})
			tx = cowTxnOpen(t, db)
			setIfAbsentWant(t, tx, []byte("x"), nil, false)
			if err := db.DeleteSync([]byte("x")); err != nil {
				t.Fatal(err)
			}
			setIfAbsentWant(t, tx, []byte("y"), []byte("no stale decision"), true)
			conditionalInsertConflict(t, tx)
			if found, err := db.Has([]byte("y")); err != nil || found {
				t.Fatalf("conflicting fallback wrote y: %t %v", found, err)
			}
		})
	}
	var nilTxn *ConditionalTxn
	var zero ConditionalTxn
	for i, tx := range []*ConditionalTxn{nilTxn, &zero} {
		got, err := tx.SetIfAbsent(nil, nil)
		if got || !errors.Is(err, ErrConditionalTxnClosed) {
			t.Fatalf("inactive txn %d SetIfAbsent = (%t,%v)", i, got, err)
		}
	}
}
