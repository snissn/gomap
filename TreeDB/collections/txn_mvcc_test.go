package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func openTxnTestManager(t *testing.T) (*backenddb.DB, *CollectionManager, string) {
	t.Helper()
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(db)
	t.Cleanup(func() {
		_ = mgr.Close()
		_ = db.Close()
	})
	return db, mgr, dir
}

func TestCollectionTxn_MultiDocMultiCollectionAtomicCommit(t *testing.T) {
	_, mgr, _ := openTxnTestManager(t)

	_, err := mgr.CreateCollection(&CollectionMeta{
		Name: "accounts",
		Indexes: []IndexDefinition{
			{Name: "owner_idx", Field: "owner", ValueType: IndexValueString},
		},
	})
	if err != nil {
		t.Fatalf("create accounts: %v", err)
	}
	_, err = mgr.CreateCollection(&CollectionMeta{
		Name: "ledger",
		Indexes: []IndexDefinition{
			{Name: "kind_idx", Field: "kind", ValueType: IndexValueString},
		},
	})
	if err != nil {
		t.Fatalf("create ledger: %v", err)
	}

	accounts, err := mgr.OpenCollection("accounts")
	if err != nil {
		t.Fatalf("open accounts: %v", err)
	}
	ledger, err := mgr.OpenCollection("ledger")
	if err != nil {
		t.Fatalf("open ledger: %v", err)
	}

	if _, err := accounts.Insert([]byte("a1"), []byte(`{"owner":"alice","balance":100}`)); err != nil {
		t.Fatalf("insert a1: %v", err)
	}
	if _, err := accounts.Insert([]byte("a2"), []byte(`{"owner":"bob","balance":50}`)); err != nil {
		t.Fatalf("insert a2: %v", err)
	}
	if _, err := accounts.Insert([]byte("a3"), []byte(`{"owner":"temp","balance":10}`)); err != nil {
		t.Fatalf("insert a3: %v", err)
	}

	tx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Update a1, Replace a2, Delete a3, Insert a4 in accounts; Insert l1 in ledger.
	matched, modified, err := tx.Update("accounts", []byte("a1"), func(cur []byte) ([]byte, bool, error) {
		return []byte(`{"owner":"alice_v2","balance":75}`), true, nil
	})
	if err != nil || !matched || !modified {
		t.Fatalf("tx.Update a1: matched=%v modified=%v err=%v", matched, modified, err)
	}
	replaced, err := tx.Replace("accounts", []byte("a2"), []byte(`{"owner":"bob","balance":75}`))
	if err != nil || !replaced {
		t.Fatalf("tx.Replace a2: replaced=%v err=%v", replaced, err)
	}
	deleted, err := tx.Delete("accounts", []byte("a3"))
	if err != nil || !deleted {
		t.Fatalf("tx.Delete a3: deleted=%v err=%v", deleted, err)
	}
	if _, err := tx.Insert("accounts", []byte("a4"), []byte(`{"owner":"carol","balance":20}`)); err != nil {
		t.Fatalf("tx.Insert a4: %v", err)
	}
	if _, err := tx.Insert("ledger", []byte("l1"), []byte(`{"kind":"transfer","amount":25}`)); err != nil {
		t.Fatalf("tx.Insert l1: %v", err)
	}

	// Read-your-own-writes inside tx: Get, GetInto, Scan.
	gotA1, err := tx.Get("accounts", []byte("a1"))
	if err != nil || string(gotA1) != `{"owner":"alice_v2","balance":75}` {
		t.Fatalf("tx.Get a1 = %q, err=%v", gotA1, err)
	}
	buf, found, err := tx.GetInto("accounts", []byte("a4"), make([]byte, 0, 64))
	if err != nil || !found || string(buf) != `{"owner":"carol","balance":20}` {
		t.Fatalf("tx.GetInto a4 = %q found=%v err=%v", buf, found, err)
	}
	gotA3, err := tx.Get("accounts", []byte("a3"))
	if err != nil || gotA3 != nil {
		t.Fatalf("tx.Get deleted a3 = %q, err=%v", gotA3, err)
	}

	var scannedIDs []string
	_, err = tx.Scan("accounts", 10, func(rec DocumentRecord) (bool, error) {
		scannedIDs = append(scannedIDs, string(rec.ID))
		return true, nil
	})
	if err != nil {
		t.Fatalf("tx.Scan: %v", err)
	}
	wantIDs := []string{"a1", "a2", "a4"}
	if fmt.Sprint(scannedIDs) != fmt.Sprint(wantIDs) {
		t.Fatalf("tx.Scan IDs = %v, want %v", scannedIDs, wantIDs)
	}

	// External reader must NOT see uncommitted writes.
	extA1, err := accounts.Get([]byte("a1"))
	if err != nil || string(extA1) != `{"owner":"alice","balance":100}` {
		t.Fatalf("external a1 before commit = %q, err=%v", extA1, err)
	}
	extL1, err := ledger.Get([]byte("l1"))
	if err != nil || extL1 != nil {
		t.Fatalf("external l1 before commit = %q, err=%v", extL1, err)
	}

	// Commit atomically.
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatalf("tx.Commit: %v", err)
	}

	// External readers now see all committed mutations and updated secondary indexes.
	extA1, err = accounts.Get([]byte("a1"))
	if err != nil || string(extA1) != `{"owner":"alice_v2","balance":75}` {
		t.Fatalf("external a1 after commit = %q, err=%v", extA1, err)
	}
	extA3, err := accounts.Get([]byte("a3"))
	if err != nil || extA3 != nil {
		t.Fatalf("external a3 after commit = %q, err=%v", extA3, err)
	}
	extL1, err = ledger.Get([]byte("l1"))
	if err != nil || string(extL1) != `{"kind":"transfer","amount":25}` {
		t.Fatalf("external l1 after commit = %q, err=%v", extL1, err)
	}

	// Verify secondary indexes were atomically updated.
	oldOwnerIDs, err := accounts.FindByIndex("owner_idx", "alice")
	if err != nil || len(oldOwnerIDs) != 0 {
		t.Fatalf("old owner_idx alice = %v, err=%v", oldOwnerIDs, err)
	}
	newOwnerIDs, err := accounts.FindByIndex("owner_idx", "alice_v2")
	if err != nil || len(newOwnerIDs) != 1 || string(newOwnerIDs[0]) != "a1" {
		t.Fatalf("new owner_idx alice_v2 = %v, err=%v", newOwnerIDs, err)
	}
	carolIDs, err := accounts.FindByIndex("owner_idx", "carol")
	if err != nil || len(carolIDs) != 1 || string(carolIDs[0]) != "a4" {
		t.Fatalf("owner_idx carol = %v, err=%v", carolIDs, err)
	}
	tempIDs, err := accounts.FindByIndex("owner_idx", "temp")
	if err != nil || len(tempIDs) != 0 {
		t.Fatalf("deleted owner_idx temp = %v, err=%v", tempIDs, err)
	}
	transferIDs, err := ledger.FindByIndex("kind_idx", "transfer")
	if err != nil || len(transferIDs) != 1 || string(transferIDs[0]) != "l1" {
		t.Fatalf("ledger kind_idx transfer = %v, err=%v", transferIDs, err)
	}
}

func TestCollectionTxn_AbortRollback(t *testing.T) {
	_, mgr, _ := openTxnTestManager(t)

	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "items"}); err != nil {
		t.Fatalf("create items: %v", err)
	}
	items, err := mgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("open items: %v", err)
	}
	if _, err := items.Insert([]byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("insert k1: %v", err)
	}

	tx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if _, err := tx.Replace("items", []byte("k1"), []byte(`{"v":999}`)); err != nil {
		t.Fatalf("tx.Replace: %v", err)
	}
	if _, err := tx.Insert("items", []byte("k2"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("tx.Insert: %v", err)
	}
	if err := tx.Abort(); err != nil {
		t.Fatalf("tx.Abort: %v", err)
	}
	// Idempotent second abort.
	if err := tx.Abort(); err != nil {
		t.Fatalf("second tx.Abort: %v", err)
	}
	// Commit after abort returns ErrTxnClosed.
	if err := tx.Commit(context.Background()); !errors.Is(err, ErrTxnClosed) {
		t.Fatalf("Commit after Abort err=%v, want ErrTxnClosed", err)
	}

	gotK1, err := items.Get([]byte("k1"))
	if err != nil || string(gotK1) != `{"v":1}` {
		t.Fatalf("k1 after abort = %q, err=%v", gotK1, err)
	}
	gotK2, err := items.Get([]byte("k2"))
	if err != nil || gotK2 != nil {
		t.Fatalf("k2 after abort = %q, err=%v", gotK2, err)
	}
}

func TestCollectionTxn_SnapshotIsolation(t *testing.T) {
	_, mgr, _ := openTxnTestManager(t)

	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "c1"}); err != nil {
		t.Fatalf("create c1: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "c2"}); err != nil {
		t.Fatalf("create c2: %v", err)
	}
	c1, err := mgr.OpenCollection("c1")
	if err != nil {
		t.Fatalf("open c1: %v", err)
	}
	if _, err := c1.Insert([]byte("k1"), []byte(`{"v":"v1"}`)); err != nil {
		t.Fatalf("insert k1: %v", err)
	}

	tx1, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction tx1: %v", err)
	}
	defer func() { _ = tx1.Abort() }()

	// Concurrent transaction modifies c1/k1 and inserts c2/k2 and commits.
	tx2, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction tx2: %v", err)
	}
	if _, err := tx2.Replace("c1", []byte("k1"), []byte(`{"v":"v2"}`)); err != nil {
		t.Fatalf("tx2.Replace: %v", err)
	}
	if _, err := tx2.Insert("c2", []byte("k2"), []byte(`{"v":"new"}`)); err != nil {
		t.Fatalf("tx2.Insert: %v", err)
	}
	if err := tx2.Commit(context.Background()); err != nil {
		t.Fatalf("tx2.Commit: %v", err)
	}

	// tx1 must still see v1 in c1 and NOT see k2 in c2 (cross-collection snapshot isolation).
	gotC1, err := tx1.Get("c1", []byte("k1"))
	if err != nil || string(gotC1) != `{"v":"v1"}` {
		t.Fatalf("tx1.Get c1/k1 = %q, want v1 (err=%v)", gotC1, err)
	}
	gotC2, err := tx1.Get("c2", []byte("k2"))
	if err != nil || gotC2 != nil {
		t.Fatalf("tx1.Get c2/k2 = %q, want nil (err=%v)", gotC2, err)
	}
}

func TestCollectionTxn_WriteWriteConflict(t *testing.T) {
	_, mgr, _ := openTxnTestManager(t)

	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "c1"}); err != nil {
		t.Fatalf("create c1: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "c2"}); err != nil {
		t.Fatalf("create c2: %v", err)
	}
	c1, _ := mgr.OpenCollection("c1")
	c2, _ := mgr.OpenCollection("c2")
	if _, err := c1.Insert([]byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("insert k1: %v", err)
	}
	if _, err := c1.Insert([]byte("k2"), []byte(`{"v":10}`)); err != nil {
		t.Fatalf("insert k2: %v", err)
	}

	// 1. Two concurrent txns writing the same key -> second returns ErrTxnConflict with ZERO partial mutations.
	tx1, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("begin tx1: %v", err)
	}
	tx2, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("begin tx2: %v", err)
	}
	if _, err := tx1.Replace("c1", []byte("k1"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("tx1 replace: %v", err)
	}
	if _, err := tx2.Replace("c1", []byte("k1"), []byte(`{"v":3}`)); err != nil {
		t.Fatalf("tx2 replace: %v", err)
	}
	if _, err := tx2.Insert("c2", []byte("side_effect"), []byte(`{"should_not_exist":true}`)); err != nil {
		t.Fatalf("tx2 insert c2: %v", err)
	}
	if err := tx1.Commit(context.Background()); err != nil {
		t.Fatalf("tx1 commit: %v", err)
	}
	if err := tx2.Commit(context.Background()); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("tx2 commit err=%v, want ErrTxnConflict", err)
	}
	// Verify zero partial mutations from tx2.
	if got, err := c2.Get([]byte("side_effect")); err != nil || got != nil {
		t.Fatalf("c2/side_effect = %q, err=%v; want nil", got, err)
	}
	if got, err := c1.Get([]byte("k1")); err != nil || string(got) != `{"v":2}` {
		t.Fatalf("c1/k1 = %q, err=%v; want v:2", got, err)
	}

	// 2. Concurrent non-transactional write to k1 causes ErrTxnConflict.
	tx3, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("begin tx3: %v", err)
	}
	if _, err := tx3.Replace("c1", []byte("k1"), []byte(`{"v":4}`)); err != nil {
		t.Fatalf("tx3 replace: %v", err)
	}
	if _, err := c1.Replace([]byte("k1"), []byte(`{"v":99}`)); err != nil {
		t.Fatalf("direct replace: %v", err)
	}
	if err := tx3.Commit(context.Background()); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("tx3 commit after direct write err=%v, want ErrTxnConflict", err)
	}

	// 3. Disjoint keys (k1 vs k2) commit cleanly without conflict.
	txA, _ := mgr.BeginTransaction()
	txB, _ := mgr.BeginTransaction()
	if _, err := txA.Replace("c1", []byte("k1"), []byte(`{"v":100}`)); err != nil {
		t.Fatalf("txA replace: %v", err)
	}
	if _, err := txB.Replace("c1", []byte("k2"), []byte(`{"v":200}`)); err != nil {
		t.Fatalf("txB replace: %v", err)
	}
	if err := txA.Commit(context.Background()); err != nil {
		t.Fatalf("txA commit: %v", err)
	}
	if err := txB.Commit(context.Background()); err != nil {
		t.Fatalf("txB commit: %v", err)
	}
}

func TestCollectionTxn_TrackReadSetAndReadOnly(t *testing.T) {
	_, mgr, _ := openTxnTestManager(t)

	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "kv"}); err != nil {
		t.Fatalf("create kv: %v", err)
	}
	kv, _ := mgr.OpenCollection("kv")
	if _, err := kv.Insert([]byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("insert k1: %v", err)
	}
	if _, err := kv.Insert([]byte("k2"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("insert k2: %v", err)
	}

	// ReadOnly rejects writes.
	ro, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("begin ro: %v", err)
	}
	if _, err := ro.Insert("kv", []byte("k3"), []byte(`{"v":3}`)); !errors.Is(err, ErrTxnReadOnly) {
		t.Fatalf("ro.Insert err=%v, want ErrTxnReadOnly", err)
	}
	if got, err := ro.Get("kv", []byte("k1")); err != nil || string(got) != `{"v":1}` {
		t.Fatalf("ro.Get k1 = %q, err=%v", got, err)
	}
	if err := ro.Commit(context.Background()); err != nil {
		t.Fatalf("ro.Commit: %v", err)
	}

	// TrackReadSet detects read-write conflict.
	tx1, err := mgr.BeginTransaction(TransactionOptions{TrackReadSet: true})
	if err != nil {
		t.Fatalf("begin tx1: %v", err)
	}
	if _, err := tx1.Get("kv", []byte("k1")); err != nil {
		t.Fatalf("tx1.Get k1: %v", err)
	}
	if _, err := tx1.Replace("kv", []byte("k2"), []byte(`{"v":20}`)); err != nil {
		t.Fatalf("tx1.Replace k2: %v", err)
	}
	// Concurrent txn updates k1.
	tx2, _ := mgr.BeginTransaction()
	if _, err := tx2.Replace("kv", []byte("k1"), []byte(`{"v":10}`)); err != nil {
		t.Fatalf("tx2.Replace k1: %v", err)
	}
	if err := tx2.Commit(context.Background()); err != nil {
		t.Fatalf("tx2.Commit: %v", err)
	}
	if err := tx1.Commit(context.Background()); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("tx1.Commit with read-set conflict err=%v, want ErrTxnConflict", err)
	}
}

func TestCollectionTxn_DurabilityReopen(t *testing.T) {
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(db)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "orders",
		Indexes: []IndexDefinition{
			{Name: "status_idx", Field: "status", ValueType: IndexValueString},
		},
	}); err != nil {
		t.Fatalf("create orders: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "audit"}); err != nil {
		t.Fatalf("create audit: %v", err)
	}

	tx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if _, err := tx.Insert("orders", []byte("o1"), []byte(`{"status":"paid","total":42}`)); err != nil {
		t.Fatalf("insert o1: %v", err)
	}
	if _, err := tx.Insert("audit", []byte("e1"), []byte(`{"order":"o1","event":"paid"}`)); err != nil {
		t.Fatalf("insert e1: %v", err)
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	// Reopen and verify full durability across both collections and secondary index.
	db2, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer func() { _ = db2.Close() }()
	mgr2 := NewCollectionManager(db2)
	defer func() { _ = mgr2.Close() }()

	orders2, err := mgr2.OpenCollection("orders")
	if err != nil {
		t.Fatalf("reopen orders: %v", err)
	}
	audit2, err := mgr2.OpenCollection("audit")
	if err != nil {
		t.Fatalf("reopen audit: %v", err)
	}
	gotO1, err := orders2.Get([]byte("o1"))
	if err != nil || string(gotO1) != `{"status":"paid","total":42}` {
		t.Fatalf("reopen orders/o1 = %q, err=%v", gotO1, err)
	}
	gotE1, err := audit2.Get([]byte("e1"))
	if err != nil || string(gotE1) != `{"order":"o1","event":"paid"}` {
		t.Fatalf("reopen audit/e1 = %q, err=%v", gotE1, err)
	}
	paidIDs, err := orders2.FindByIndex("status_idx", "paid")
	if err != nil || len(paidIDs) != 1 || string(paidIDs[0]) != "o1" {
		t.Fatalf("reopen status_idx paid = %v, err=%v", paidIDs, err)
	}
}

func TestCollectionTxn_ConcurrentStress(t *testing.T) {
	_, mgr, _ := openTxnTestManager(t)

	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "acct"}); err != nil {
		t.Fatalf("create acct: %v", err)
	}
	acct, _ := mgr.OpenCollection("acct")
	const numAccounts = 6
	const initialBalance = 1000
	for i := 0; i < numAccounts; i++ {
		id := []byte(fmt.Sprintf("a%d", i))
		doc := []byte(fmt.Sprintf(`{"bal":%d}`, initialBalance))
		if _, err := acct.Insert(id, doc); err != nil {
			t.Fatalf("insert %s: %v", id, err)
		}
	}

	type acctDoc struct {
		Bal int `json:"bal"`
	}

	const workers = 6
	const transfersPerWorker = 15
	var committed atomic.Int64
	var conflicts atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < transfersPerWorker; i++ {
				fromID := []byte(fmt.Sprintf("a%d", (workerID+i)%numAccounts))
				toID := []byte(fmt.Sprintf("a%d", (workerID+i+1)%numAccounts))
				for attempt := 0; attempt < 20; attempt++ {
					tx, err := mgr.BeginTransaction()
					if err != nil {
						t.Errorf("BeginTransaction: %v", err)
						return
					}
					fromRaw, err := tx.Get("acct", fromID)
					if err != nil {
						_ = tx.Abort()
						t.Errorf("Get from: %v", err)
						return
					}
					toRaw, err := tx.Get("acct", toID)
					if err != nil {
						_ = tx.Abort()
						t.Errorf("Get to: %v", err)
						return
					}
					var fromDoc, toDoc acctDoc
					if err := json.Unmarshal(fromRaw, &fromDoc); err != nil {
						_ = tx.Abort()
						t.Errorf("unmarshal from: %v", err)
						return
					}
					if err := json.Unmarshal(toRaw, &toDoc); err != nil {
						_ = tx.Abort()
						t.Errorf("unmarshal to: %v", err)
						return
					}
					fromDoc.Bal -= 10
					toDoc.Bal += 10
					fromOut, _ := json.Marshal(fromDoc)
					toOut, _ := json.Marshal(toDoc)
					if _, err := tx.Replace("acct", fromID, fromOut); err != nil {
						_ = tx.Abort()
						t.Errorf("Replace from: %v", err)
						return
					}
					if _, err := tx.Replace("acct", toID, toOut); err != nil {
						_ = tx.Abort()
						t.Errorf("Replace to: %v", err)
						return
					}
					err = tx.Commit(context.Background())
					if errors.Is(err, ErrTxnConflict) {
						conflicts.Add(1)
						continue
					}
					if err != nil {
						t.Errorf("Commit: %v", err)
						return
					}
					committed.Add(1)
					break
				}
			}
		}(w)
	}
	wg.Wait()

	if committed.Load() == 0 {
		t.Fatalf("expected committed transfers > 0")
	}
	total := 0
	for i := 0; i < numAccounts; i++ {
		raw, err := acct.Get([]byte(fmt.Sprintf("a%d", i)))
		if err != nil {
			t.Fatalf("final get a%d: %v", i, err)
		}
		var d acctDoc
		if err := json.Unmarshal(raw, &d); err != nil {
			t.Fatalf("final unmarshal a%d: %v", i, err)
		}
		total += d.Bal
	}
	wantTotal := numAccounts * initialBalance
	if total != wantTotal {
		t.Fatalf("total balance = %d, want %d (committed=%d conflicts=%d)", total, wantTotal, committed.Load(), conflicts.Load())
	}
}

func BenchmarkCollectionTxnCommit(b *testing.B) {
	dir := b.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		b.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "accounts"}); err != nil {
		b.Fatalf("create accounts: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "ledger"}); err != nil {
		b.Fatalf("create ledger: %v", err)
	}
	accounts, _ := mgr.OpenCollection("accounts")
	if _, err := accounts.Insert([]byte("a1"), []byte(`{"bal":1000000}`)); err != nil {
		b.Fatalf("seed a1: %v", err)
	}
	if _, err := accounts.Insert([]byte("a2"), []byte(`{"bal":1000000}`)); err != nil {
		b.Fatalf("seed a2: %v", err)
	}

	ctx := context.Background()
	idA1 := []byte("a1")
	idA2 := []byte("a2")
	docA1 := []byte(`{"bal":999990}`)
	docA2 := []byte(`{"bal":1000010}`)
	ledgerDoc := []byte(`{"amount":10}`)
	var ledgerIDBuf bytes.Buffer

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := mgr.BeginTransaction()
		if err != nil {
			b.Fatalf("BeginTransaction: %v", err)
		}
		if _, err := tx.Replace("accounts", idA1, docA1); err != nil {
			b.Fatalf("Replace a1: %v", err)
		}
		if _, err := tx.Replace("accounts", idA2, docA2); err != nil {
			b.Fatalf("Replace a2: %v", err)
		}
		ledgerIDBuf.Reset()
		fmt.Fprintf(&ledgerIDBuf, "l%08d", i)
		if _, err := tx.Insert("ledger", ledgerIDBuf.Bytes(), ledgerDoc); err != nil {
			b.Fatalf("Insert ledger: %v", err)
		}
		if err := tx.Commit(ctx); err != nil {
			b.Fatalf("Commit: %v", err)
		}
	}
}
