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

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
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

func TestCollectionTxn_ConcurrentNonTransactionalStress(t *testing.T) {
	_, mgr, _ := openTxnTestManager(t)

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "col_a",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("create col_a: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "col_b",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("create col_b: %v", err)
	}
	colA, err := mgr.OpenCollection("col_a")
	if err != nil {
		t.Fatalf("open col_a: %v", err)
	}
	colB, err := mgr.OpenCollection("col_b")
	if err != nil {
		t.Fatalf("open col_b: %v", err)
	}

	const numKeys = 16
	for i := 0; i < numKeys; i++ {
		id := []byte(fmt.Sprintf("k%02d", i))
		doc := []byte(fmt.Sprintf(`{"v":%d}`, i))
		if _, err := colA.Insert(id, doc); err != nil {
			t.Fatalf("seed col_a %s: %v", id, err)
		}
		if _, err := colB.Insert(id, doc); err != nil {
			t.Fatalf("seed col_b %s: %v", id, err)
		}
	}

	ctx := context.Background()
	var wg sync.WaitGroup
	var txnCommitted atomic.Int64
	var nonTxnWrites atomic.Int64
	errCh := make(chan error, 16)

	// Transactional workers touching both col_a and col_b.
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for iter := 0; iter < 30; iter++ {
				tx, err := mgr.BeginTransaction()
				if err != nil {
					errCh <- fmt.Errorf("BeginTransaction: %w", err)
					return
				}
				idA := []byte(fmt.Sprintf("k%02d", (worker+iter)%numKeys))
				idB := []byte(fmt.Sprintf("k%02d", (worker+iter+1)%numKeys))
				doc := []byte(fmt.Sprintf(`{"w":%d,"i":%d}`, worker, iter))
				if _, err := tx.Replace("col_a", idA, doc); err != nil {
					_ = tx.Abort()
					errCh <- fmt.Errorf("tx.Replace col_a: %w", err)
					return
				}
				if _, err := tx.Replace("col_b", idB, doc); err != nil {
					_ = tx.Abort()
					errCh <- fmt.Errorf("tx.Replace col_b: %w", err)
					return
				}
				err = tx.Commit(ctx)
				if err == nil {
					txnCommitted.Add(1)
				} else if !errors.Is(err, ErrTxnConflict) {
					errCh <- fmt.Errorf("tx.Commit unexpected err: %w", err)
					return
				}
			}
		}(w)
	}

	// Non-transactional writers concurrently mutating col_a and col_b.
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			target := colA
			if worker%2 == 1 {
				target = colB
			}
			for iter := 0; iter < 40; iter++ {
				id := []byte(fmt.Sprintf("k%02d", (worker*3+iter)%numKeys))
				doc := []byte(fmt.Sprintf(`{"nontxn":%d,"i":%d}`, worker, iter))
				if _, err := target.Replace(id, doc); err != nil {
					errCh <- fmt.Errorf("non-txn Replace: %w", err)
					return
				}
				nonTxnWrites.Add(1)
			}
		}(w)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if txnCommitted.Load() == 0 {
		t.Fatal("expected at least one committed transaction")
	}
	if nonTxnWrites.Load() == 0 {
		t.Fatal("expected non-transactional writes to succeed")
	}

	// Verify all keys remain valid JSON across both collections.
	for i := 0; i < numKeys; i++ {
		id := []byte(fmt.Sprintf("k%02d", i))
		for _, col := range []*Collection{colA, colB} {
			got, err := col.Get(id)
			if err != nil {
				t.Fatalf("Get(%s, %s): %v", col.Name(), id, err)
			}
			if !json.Valid(got) {
				t.Fatalf("corrupted JSON for %s/%s: %q", col.Name(), id, got)
			}
		}
	}
}

func TestCollectionTxn_NativeModeCrossCollectionSnapshotIsolation(t *testing.T) {
	_, mgr, _, _ := nativeCatalogFixture(t, t.TempDir(), true)
	if mgr.nativeJSON == nil {
		t.Fatal("expected nativeJSON mode")
	}

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "accounts",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("create accounts: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "ledger",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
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
	if _, err := accounts.Insert([]byte("a1"), []byte(`{"bal":100}`)); err != nil {
		t.Fatalf("seed accounts: %v", err)
	}
	if _, err := ledger.Insert([]byte("l1"), []byte(`{"bal":0}`)); err != nil {
		t.Fatalf("seed ledger: %v", err)
	}

	// Open read transaction and read ONLY accounts/a1 before concurrent commit.
	txRead, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTransaction(txRead): %v", err)
	}
	defer func() { _ = txRead.Abort() }()

	gotA, err := txRead.Get("accounts", []byte("a1"))
	if err != nil {
		t.Fatalf("txRead.Get(accounts/a1): %v", err)
	}
	if string(gotA) != `{"bal":100}` {
		t.Fatalf("accounts/a1 = %q, want {\"bal\":100}", gotA)
	}

	// Commit a cross-collection transfer in another transaction.
	txWrite, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction(txWrite): %v", err)
	}
	if _, err := txWrite.Replace("accounts", []byte("a1"), []byte(`{"bal":50}`)); err != nil {
		t.Fatalf("txWrite.Replace(accounts/a1): %v", err)
	}
	if _, err := txWrite.Replace("ledger", []byte("l1"), []byte(`{"bal":50}`)); err != nil {
		t.Fatalf("txWrite.Replace(ledger/l1): %v", err)
	}
	if err := txWrite.Commit(context.Background()); err != nil {
		t.Fatalf("txWrite.Commit: %v", err)
	}

	// Now txRead opens ledger for the first time; it MUST still observe the
	// snapshot pinned at BeginTransaction time ({"bal":0}), not the committed
	// {"bal":50} (no torn cross-collection read).
	gotL, err := txRead.Get("ledger", []byte("l1"))
	if err != nil {
		t.Fatalf("txRead.Get(ledger/l1): %v", err)
	}
	if string(gotL) != `{"bal":0}` {
		t.Fatalf("torn cross-collection read in nativeJSON mode: ledger/l1 = %q, want {\"bal\":0}", gotL)
	}
	if err := txRead.Commit(context.Background()); err != nil {
		t.Fatalf("txRead.Commit: %v", err)
	}
}

func TestCollectionTxn_ReadOnlyTrackReadSetDetectsNonTransactionalWrite(t *testing.T) {
	runCase := func(t *testing.T, mgr *CollectionManager, readOnly bool) {
		t.Helper()
		colName := fmt.Sprintf("ro_track_%v", readOnly)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    colName,
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("create %s: %v", colName, err)
		}
		col, err := mgr.OpenCollection(colName)
		if err != nil {
			t.Fatalf("open %s: %v", colName, err)
		}
		if _, err := col.Insert([]byte("k1"), []byte(`{"v":1}`)); err != nil {
			t.Fatalf("seed k1: %v", err)
		}

		tx, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: readOnly, TrackReadSet: true})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		got, err := tx.Get(colName, []byte("k1"))
		if err != nil || string(got) != `{"v":1}` {
			t.Fatalf("tx.Get(k1) = %q, %v; want {\"v\":1}", got, err)
		}

		// Concurrent non-transactional write modifies k1.
		if _, err := col.Replace([]byte("k1"), []byte(`{"v":2}`)); err != nil {
			t.Fatalf("non-txn Replace: %v", err)
		}

		err = tx.Commit(context.Background())
		if !errors.Is(err, ErrTxnConflict) {
			t.Fatalf("expected ErrTxnConflict on read-only/no-write TrackReadSet commit after non-txn write, got %v", err)
		}
	}

	t.Run("legacy_readonly", func(t *testing.T) {
		_, mgr, _ := openTxnTestManager(t)
		runCase(t, mgr, true)
	})
	t.Run("legacy_nowrite", func(t *testing.T) {
		_, mgr, _ := openTxnTestManager(t)
		runCase(t, mgr, false)
	})
	t.Run("native_readonly", func(t *testing.T) {
		_, mgr, _, _ := nativeCatalogFixture(t, t.TempDir(), true)
		runCase(t, mgr, true)
	})
}

func TestCollectionTxn_UpdateTrackReadSetMissingAndUnchanged(t *testing.T) {
	_, mgr, _ := openTxnTestManager(t)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "items",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("create items: %v", err)
	}
	col, err := mgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("open items: %v", err)
	}
	if _, err := col.Insert([]byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("seed k1: %v", err)
	}

	// Case 1: Update on a missing key must record the read key in st.reads.
	tx1, err := mgr.BeginTransaction(TransactionOptions{TrackReadSet: true})
	if err != nil {
		t.Fatalf("BeginTransaction tx1: %v", err)
	}
	found, changed, err := tx1.Update("items", []byte("missing"), func(cur []byte) ([]byte, bool, error) {
		return cur, true, nil
	})
	if err != nil || found || changed {
		t.Fatalf("tx1.Update(missing) = (%v, %v, %v), want (false, false, nil)", found, changed, err)
	}
	if _, err := col.Insert([]byte("missing"), []byte(`{"v":99}`)); err != nil {
		t.Fatalf("non-txn Insert(missing): %v", err)
	}
	if err := tx1.Commit(context.Background()); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("tx1.Commit after concurrent insert of missing key = %v, want ErrTxnConflict", err)
	}

	// Case 2: Update where callback returns changed == false must still record read key.
	tx2, err := mgr.BeginTransaction(TransactionOptions{TrackReadSet: true})
	if err != nil {
		t.Fatalf("BeginTransaction tx2: %v", err)
	}
	found, changed, err = tx2.Update("items", []byte("k1"), func(cur []byte) ([]byte, bool, error) {
		return nil, false, nil
	})
	if err != nil || !found || changed {
		t.Fatalf("tx2.Update(k1) = (%v, %v, %v), want (true, false, nil)", found, changed, err)
	}
	if _, err := col.Replace([]byte("k1"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("non-txn Replace(k1): %v", err)
	}
	if err := tx2.Commit(context.Background()); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("tx2.Commit after concurrent replace of unchanged key = %v, want ErrTxnConflict", err)
	}
}

func TestCollectionTxn_RejectsBufferedIndexedOverlayRoots(t *testing.T) {
	_, mgr, _ := openTxnTestManager(t)

	meta := &CollectionMeta{
		Name: "overlay_items",
		Options: CollectionOptions{
			DocumentFormat:                   DocumentFormatJSON,
			BufferedIndexedWrites:            true,
			BufferedIndexedOverlayRoots:      true,
			BufferedIndexedWriteMaxDocuments: 1,
			BufferedIndexedWriteMaxRootRuns:  1,
			DisableBufferedIndexedAsyncFlush: true,
		},
		Indexes: []IndexDefinition{
			{Name: "tag_idx", Field: "tag", ValueType: IndexValueString},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("overlay_items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("k1"), []byte(`{"tag":"a","v":1}`)); err != nil {
		t.Fatalf("Insert k1: %v", err)
	}
	if err := col.flushBufferedWrites(); err != nil {
		t.Fatalf("FlushBufferedWrites: %v", err)
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	if _, err := tx.Insert("overlay_items", []byte("k2"), []byte(`{"tag":"b","v":2}`)); !errors.Is(err, ErrTxnUnsupportedSchema) {
		t.Fatalf("tx.Insert on overlay collection = %v, want ErrTxnUnsupportedSchema", err)
	}

	// Verify the existing overlay document is still intact.
	got, err := col.Get([]byte("k1"))
	if err != nil {
		t.Fatalf("col.Get(k1) after rejected txn: %v", err)
	}
	if string(got) != `{"tag":"a","v":1}` {
		t.Fatalf("col.Get(k1) = %s, want %s", got, `{"tag":"a","v":1}`)
	}
}

func openNativeTxnTestManager(t *testing.T) *CollectionManager {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open native db: %v", err)
	}
	t.Cleanup(func() {
		if err := owner.Close(); err != nil {
			t.Errorf("close native db: %v", err)
		}
	})
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr
}

func TestCollectionTxn_LegacyTemplateV1FailClosed(t *testing.T) {
	_, mgr, _ := openTxnTestManager(t)

	meta := &CollectionMeta{
		Name: "tpl_items",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("tpl_items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	seedEnv, err := EncodeTemplateV1DocumentJSON([]byte(`{"kind":"seed","v":1}`))
	if err != nil {
		t.Fatalf("EncodeTemplateV1InputJSON seed: %v", err)
	}
	if _, err := col.Insert([]byte("seed"), seedEnv); err != nil {
		t.Fatalf("Insert seed: %v", err)
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	stagedEnv, err := EncodeTemplateV1DocumentJSON([]byte(`{"kind":"txn","v":2}`))
	if err != nil {
		t.Fatalf("EncodeTemplateV1InputJSON staged: %v", err)
	}
	if _, err := tx.Insert("tpl_items", []byte("k1"), stagedEnv); !errors.Is(err, ErrTxnUnsupportedSchema) {
		t.Fatalf("tx.Insert on legacy template-v1 collection = %v, want ErrTxnUnsupportedSchema", err)
	}
	if _, err := tx.Get("tpl_items", []byte("seed")); !errors.Is(err, ErrTxnUnsupportedSchema) {
		t.Fatalf("tx.Get on legacy template-v1 collection = %v, want ErrTxnUnsupportedSchema", err)
	}

	// Ensure k1 was not written and seed remains readable via normal materializer.
	if got, err := col.Get([]byte("k1")); err != nil || got != nil {
		t.Fatalf("col.Get(k1) = (%x, %v), want (nil, nil)", got, err)
	}
	rawSeed, err := col.Get([]byte("seed"))
	if err != nil || rawSeed == nil {
		t.Fatalf("col.Get(seed) = (%x, %v), want non-nil", rawSeed, err)
	}
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()
	jsonBytes, err := mat.StoredDocumentJSON(rawSeed)
	if err != nil {
		t.Fatalf("MaterializeJSON(seed): %v", err)
	}
	if !bytes.Contains(jsonBytes, []byte(`"seed"`)) {
		t.Fatalf("MaterializeJSON(seed) = %s, want seed", jsonBytes)
	}
}

func TestCollectionTxn_LegacyTypedStorageFullPayloadFailClosed(t *testing.T) {
	_, mgr, _ := openTxnTestManager(t)

	opts, err := NewHybridCollectionOptions(EnginePresetConfig{
		DocumentFormat:  DocumentFormatJSON,
		RetainedPayload: ColumnRetainedPayloadFull,
		Columns:         testTypedStorageCompatibilityConfig(ColumnRetainedPayloadFull).Columns,
	})
	if err != nil {
		t.Fatalf("NewHybridCollectionOptions: %v", err)
	}
	meta := &CollectionMeta{
		Name:    "typed_full_items",
		Options: opts,
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("typed_full_items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	curMeta := col.Meta()
	if !columnStoreWriteEnabled(curMeta) {
		t.Fatalf("expected typed storage enabled on collection metadata")
	}
	if columnStoreCanReconstructDocument(curMeta) {
		t.Fatalf("expected full retained payload (no columnar reconstruction)")
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	if _, err := tx.Insert("typed_full_items", []byte("k1"), []byte(`{"time_us":1,"tag":"alpha"}`)); !errors.Is(err, ErrTxnUnsupportedSchema) {
		t.Fatalf("tx.Insert on legacy typed-storage full-payload collection = %v, want ErrTxnUnsupportedSchema", err)
	}
	if _, err := tx.Get("typed_full_items", []byte("k1")); !errors.Is(err, ErrTxnUnsupportedSchema) {
		t.Fatalf("tx.Get on legacy typed-storage full-payload collection = %v, want ErrTxnUnsupportedSchema", err)
	}

	if got, err := col.Get([]byte("k1")); err != nil || got != nil {
		t.Fatalf("col.Get(k1) = (%s, %v), want (nil, nil)", got, err)
	}
}

func TestCollectionTxn_DropAndRecreateCollectionConflicts(t *testing.T) {
	modes := []struct {
		name string
		open func(t *testing.T) *CollectionManager
	}{
		{
			name: "legacy",
			open: func(t *testing.T) *CollectionManager {
				_, mgr, _ := openTxnTestManager(t)
				return mgr
			},
		},
		{
			name: "native",
			open: openNativeTxnTestManager,
		},
	}

	for _, mode := range modes {
		t.Run(mode.name+"/staged_insert", func(t *testing.T) {
			mgr := mode.open(t)
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "items"}); err != nil {
				t.Fatalf("CreateCollection items: %v", err)
			}

			tx, err := mgr.BeginTransaction(TransactionOptions{})
			if err != nil {
				t.Fatalf("BeginTransaction: %v", err)
			}
			if _, err := tx.Insert("items", []byte("k1"), []byte(`{"v":1}`)); err != nil {
				t.Fatalf("tx.Insert: %v", err)
			}

			// Drop and recreate the collection under the same name before Commit.
			dropped, err := mgr.DropCollection("items")
			if err != nil || !dropped {
				t.Fatalf("DropCollection = (%v, %v), want (true, nil)", dropped, err)
			}
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "items"}); err != nil {
				t.Fatalf("recreate items: %v", err)
			}

			if err := tx.Commit(context.Background()); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("tx.Commit after drop+recreate = %v, want ErrTxnConflict", err)
			}

			// Replacement collection must remain empty.
			col, err := mgr.OpenCollection("items")
			if err != nil {
				t.Fatalf("OpenCollection replacement: %v", err)
			}
			got, err := col.Get([]byte("k1"))
			if err != nil {
				t.Fatalf("replacement col.Get(k1): %v", err)
			}
			if got != nil {
				t.Fatalf("replacement col unexpectedly contains k1=%s", got)
			}
		})

		t.Run(mode.name+"/read_then_write_other", func(t *testing.T) {
			mgr := mode.open(t)
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "items"}); err != nil {
				t.Fatalf("CreateCollection items: %v", err)
			}
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "other"}); err != nil {
				t.Fatalf("CreateCollection other: %v", err)
			}
			itemsCol, err := mgr.OpenCollection("items")
			if err != nil {
				t.Fatalf("OpenCollection items: %v", err)
			}
			if _, err := itemsCol.Insert([]byte("k0"), []byte(`{"v":0}`)); err != nil {
				t.Fatalf("Insert k0: %v", err)
			}

			tx, err := mgr.BeginTransaction(TransactionOptions{TrackReadSet: true})
			if err != nil {
				t.Fatalf("BeginTransaction: %v", err)
			}
			if _, err := tx.Get("items", []byte("k0")); err != nil {
				t.Fatalf("tx.Get(items, k0): %v", err)
			}
			if _, err := tx.Insert("other", []byte("o1"), []byte(`{"v":1}`)); err != nil {
				t.Fatalf("tx.Insert(other, o1): %v", err)
			}

			dropped, err := mgr.DropCollection("items")
			if err != nil || !dropped {
				t.Fatalf("DropCollection items = (%v, %v), want (true, nil)", dropped, err)
			}
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "items"}); err != nil {
				t.Fatalf("recreate items: %v", err)
			}

			if err := tx.Commit(context.Background()); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("tx.Commit after read collection drop+recreate = %v, want ErrTxnConflict", err)
			}

			otherCol, err := mgr.OpenCollection("other")
			if err != nil {
				t.Fatalf("OpenCollection other: %v", err)
			}
			got, err := otherCol.Get([]byte("o1"))
			if err != nil {
				t.Fatalf("other.Get(o1): %v", err)
			}
			if got != nil {
				t.Fatalf("other col unexpectedly contains o1=%s", got)
			}
		})

		t.Run(mode.name+"/read_absent_then_write_other", func(t *testing.T) {
			mgr := mode.open(t)
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "items"}); err != nil {
				t.Fatalf("CreateCollection items: %v", err)
			}
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "other"}); err != nil {
				t.Fatalf("CreateCollection other: %v", err)
			}

			tx, err := mgr.BeginTransaction(TransactionOptions{TrackReadSet: true})
			if err != nil {
				t.Fatalf("BeginTransaction: %v", err)
			}
			if got, err := tx.Get("items", []byte("missing")); err != nil || got != nil {
				t.Fatalf("tx.Get(items, missing) = (%s, %v), want (nil, nil)", got, err)
			}
			if _, err := tx.Insert("other", []byte("o2"), []byte(`{"v":2}`)); err != nil {
				t.Fatalf("tx.Insert(other, o2): %v", err)
			}

			dropped, err := mgr.DropCollection("items")
			if err != nil || !dropped {
				t.Fatalf("DropCollection items = (%v, %v), want (true, nil)", dropped, err)
			}
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "items"}); err != nil {
				t.Fatalf("recreate items: %v", err)
			}

			if err := tx.Commit(context.Background()); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("tx.Commit after read-absent collection drop+recreate = %v, want ErrTxnConflict", err)
			}
		})
	}
}

func TestCollectionTxn_LegacyLiveDocCountUpdatedOnCommit(t *testing.T) {
	_, mgr, _ := openTxnTestManager(t)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "items"}); err != nil {
		t.Fatalf("CreateCollection items: %v", err)
	}
	col, err := mgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("OpenCollection items: %v", err)
	}

	assertCounts := func(want int64, label string) {
		t.Helper()
		est, err := col.EstimatedDocumentCount()
		if err != nil {
			t.Fatalf("%s EstimatedDocumentCount: %v", label, err)
		}
		if est != want {
			t.Fatalf("%s EstimatedDocumentCount = %d, want %d", label, est, want)
		}
		cnt, err := col.CountDocuments(context.Background(), DocumentFilter{}, CountOptions{})
		if err != nil {
			t.Fatalf("%s CountDocuments: %v", label, err)
		}
		if cnt.Count != want {
			t.Fatalf("%s CountDocuments = %d, want %d", label, cnt.Count, want)
		}
	}

	// Initialize cached liveDocCount on empty collection.
	assertCounts(0, "empty")

	// Commit transaction inserting 2 docs.
	tx1, err := mgr.BeginTransaction(TransactionOptions{})
	if err != nil {
		t.Fatalf("BeginTransaction tx1: %v", err)
	}
	if _, err := tx1.Insert("items", []byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("tx1.Insert k1: %v", err)
	}
	if _, err := tx1.Insert("items", []byte("k2"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("tx1.Insert k2: %v", err)
	}
	if err := tx1.Commit(context.Background()); err != nil {
		t.Fatalf("tx1.Commit: %v", err)
	}
	assertCounts(2, "after insert commit")

	// Aborted transaction must leave count unchanged.
	tx2, err := mgr.BeginTransaction(TransactionOptions{})
	if err != nil {
		t.Fatalf("BeginTransaction tx2: %v", err)
	}
	if _, err := tx2.Insert("items", []byte("k3"), []byte(`{"v":3}`)); err != nil {
		t.Fatalf("tx2.Insert k3: %v", err)
	}
	if _, err := tx2.Delete("items", []byte("k1")); err != nil {
		t.Fatalf("tx2.Delete k1: %v", err)
	}
	if err := tx2.Abort(); err != nil {
		t.Fatalf("tx2.Abort: %v", err)
	}
	assertCounts(2, "after abort")

	// Commit transaction replacing 1 doc and deleting 1 doc -> net delta -1.
	tx3, err := mgr.BeginTransaction(TransactionOptions{})
	if err != nil {
		t.Fatalf("BeginTransaction tx3: %v", err)
	}
	if _, err := tx3.Replace("items", []byte("k2"), []byte(`{"v":20}`)); err != nil {
		t.Fatalf("tx3.Replace k2: %v", err)
	}
	if _, err := tx3.Delete("items", []byte("k1")); err != nil {
		t.Fatalf("tx3.Delete k1: %v", err)
	}
	if err := tx3.Commit(context.Background()); err != nil {
		t.Fatalf("tx3.Commit: %v", err)
	}
	assertCounts(1, "after replace+delete commit")

	// Commit transaction inserting then deleting the same new key -> net delta 0.
	tx4, err := mgr.BeginTransaction(TransactionOptions{})
	if err != nil {
		t.Fatalf("BeginTransaction tx4: %v", err)
	}
	if _, err := tx4.Insert("items", []byte("k4"), []byte(`{"v":4}`)); err != nil {
		t.Fatalf("tx4.Insert k4: %v", err)
	}
	if _, err := tx4.Delete("items", []byte("k4")); err != nil {
		t.Fatalf("tx4.Delete k4: %v", err)
	}
	if err := tx4.Commit(context.Background()); err != nil {
		t.Fatalf("tx4.Commit: %v", err)
	}
	assertCounts(1, "after insert+delete same key")
}

func TestCollectionTxn_LegacyCommandWALCommitAndReopen(t *testing.T) {
	dir := t.TempDir()
	opts := backenddb.Options{
		Dir:                    dir,
		CommandWAL:             true,
		DisableBackgroundPrune: true,
	}
	db, err := backenddb.Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(db)
	if mgr.nativeJSON != nil {
		_ = mgr.Close()
		_ = db.Close()
		t.Fatal("expected legacy-backed CollectionManager")
	}
	if !db.CommandWALEnabled() {
		_ = mgr.Close()
		_ = db.Close()
		t.Fatal("expected CommandWALEnabled()")
	}

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "accounts",
		Indexes: []IndexDefinition{
			{Name: "owner_idx", Field: "owner", ValueType: IndexValueString},
		},
	}); err != nil {
		t.Fatalf("create accounts: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "ledger",
		Indexes: []IndexDefinition{
			{Name: "ref_idx", Field: "ref", ValueType: IndexValueString, Unique: true},
		},
	}); err != nil {
		t.Fatalf("create ledger: %v", err)
	}

	accounts, err := mgr.OpenCollection("accounts")
	if err != nil {
		t.Fatalf("open accounts: %v", err)
	}
	if _, err := accounts.Insert([]byte("a1"), []byte(`{"owner":"alice","bal":100}`)); err != nil {
		t.Fatalf("ordinary insert a1: %v", err)
	}
	if _, err := accounts.Insert([]byte("a2"), []byte(`{"owner":"bob","bal":50}`)); err != nil {
		t.Fatalf("ordinary insert a2: %v", err)
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if _, err := tx.Insert("accounts", []byte("a3"), []byte(`{"owner":"carol","bal":25}`)); err != nil {
		t.Fatalf("tx.Insert a3: %v", err)
	}
	if _, err := tx.Replace("accounts", []byte("a1"), []byte(`{"owner":"alice","bal":75}`)); err != nil {
		t.Fatalf("tx.Replace a1: %v", err)
	}
	if _, err := tx.Delete("accounts", []byte("a2")); err != nil {
		t.Fatalf("tx.Delete a2: %v", err)
	}
	if _, err := tx.Insert("ledger", []byte("l1"), []byte(`{"ref":"tx-1","amount":25}`)); err != nil {
		t.Fatalf("tx.Insert l1: %v", err)
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatalf("tx.Commit with CommandWAL: %v", err)
	}

	// Verify live state before close.
	gotA1, err := accounts.Get([]byte("a1"))
	if err != nil || string(gotA1) != `{"owner":"alice","bal":75}` {
		t.Fatalf("live a1=%q err=%v", gotA1, err)
	}
	gotA2, err := accounts.Get([]byte("a2"))
	if err != nil || gotA2 != nil {
		t.Fatalf("live a2=%q err=%v want nil", gotA2, err)
	}
	gotA3, err := accounts.Get([]byte("a3"))
	if err != nil || string(gotA3) != `{"owner":"carol","bal":25}` {
		t.Fatalf("live a3=%q err=%v", gotA3, err)
	}

	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	// Reopen and verify committed state survives reopen.
	db2, err := backenddb.Open(opts)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer func() { _ = db2.Close() }()
	mgr2 := NewCollectionManager(db2)
	defer func() { _ = mgr2.Close() }()

	accounts2, err := mgr2.OpenCollection("accounts")
	if err != nil {
		t.Fatalf("reopen accounts: %v", err)
	}
	ledger2, err := mgr2.OpenCollection("ledger")
	if err != nil {
		t.Fatalf("reopen ledger: %v", err)
	}
	if got, err := accounts2.Get([]byte("a1")); err != nil || string(got) != `{"owner":"alice","bal":75}` {
		t.Fatalf("reopen a1=%q err=%v", got, err)
	}
	if got, err := accounts2.Get([]byte("a2")); err != nil || got != nil {
		t.Fatalf("reopen a2=%q err=%v want nil", got, err)
	}
	if got, err := accounts2.Get([]byte("a3")); err != nil || string(got) != `{"owner":"carol","bal":25}` {
		t.Fatalf("reopen a3=%q err=%v", got, err)
	}
	if got, err := ledger2.Get([]byte("l1")); err != nil || string(got) != `{"ref":"tx-1","amount":25}` {
		t.Fatalf("reopen l1=%q err=%v", got, err)
	}
	nextLSN := db2.CommandWALNextLSN()
	if err := mgr2.Close(); err != nil {
		t.Fatalf("mgr2.Close: %v", err)
	}
	if err := db2.Close(); err != nil {
		t.Fatalf("db2.Close: %v", err)
	}

	// Append an unapplied CommandKindCollectionTxnBatch frame and reopen to verify
	// crash-recovery replay applies multi-collection puts and deletes atomically.
	replayPayload, err := commitlog.EncodeCollectionTxnBatchPayload([]commitlog.CollectionTxnBatch{
		{
			Collection: "accounts",
			Puts: []commitlog.CollectionDocument{
				{ID: []byte("a1"), Document: []byte(`{"owner":"alice","bal":60}`)},
				{ID: []byte("a4"), Document: []byte(`{"owner":"dave","bal":15}`)},
			},
			Deletes: [][]byte{[]byte("a3")},
		},
		{
			Collection: "ledger",
			Puts: []commitlog.CollectionDocument{
				{ID: []byte("l2"), Document: []byte(`{"ref":"tx-2","amount":15}`)},
			},
		},
	})
	if err != nil {
		t.Fatalf("EncodeCollectionTxnBatchPayload: %v", err)
	}
	writeCollectionCommandWALFrame(t, dir, nextLSN, commitlog.CommandKindCollectionTxnBatch, commitlog.PayloadFormatCollectionTxnBatchV1, replayPayload)

	db3, err := backenddb.Open(opts)
	if err != nil {
		t.Fatalf("reopen db3 for replay: %v", err)
	}
	defer func() { _ = db3.Close() }()
	mgr3 := NewCollectionManager(db3)
	defer func() { _ = mgr3.Close() }()

	accounts3, err := mgr3.OpenCollection("accounts")
	if err != nil {
		t.Fatalf("reopen accounts3: %v", err)
	}
	ledger3, err := mgr3.OpenCollection("ledger")
	if err != nil {
		t.Fatalf("reopen ledger3: %v", err)
	}
	if got, err := accounts3.Get([]byte("a1")); err != nil || string(got) != `{"owner":"alice","bal":60}` {
		t.Fatalf("replay a1=%q err=%v", got, err)
	}
	if got, err := accounts3.Get([]byte("a3")); err != nil || got != nil {
		t.Fatalf("replay a3=%q err=%v want nil", got, err)
	}
	if got, err := accounts3.Get([]byte("a4")); err != nil || string(got) != `{"owner":"dave","bal":15}` {
		t.Fatalf("replay a4=%q err=%v", got, err)
	}
	if got, err := ledger3.Get([]byte("l2")); err != nil || string(got) != `{"ref":"tx-2","amount":15}` {
		t.Fatalf("replay l2=%q err=%v", got, err)
	}
}

func TestCollectionTxn_NativeNoNetMutationsCommit(t *testing.T) {
	mgr := openNativeTxnTestManager(t)
	if mgr.nativeJSON == nil {
		t.Fatal("expected nativeJSON manager")
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "items"}); err != nil {
		t.Fatalf("create items: %v", err)
	}
	col, err := mgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("open items: %v", err)
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if _, err := tx.Insert("items", []byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("tx.Insert k1: %v", err)
	}
	if _, err := tx.Delete("items", []byte("k1")); err != nil {
		t.Fatalf("tx.Delete k1: %v", err)
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatalf("tx.Commit with 0 net mutations: %v", err)
	}

	got, err := col.Get([]byte("k1"))
	if err != nil {
		t.Fatalf("col.Get k1: %v", err)
	}
	if got != nil {
		t.Fatalf("k1=%q, want absent (nil)", got)
	}
}

func TestCollectionTxn_EmptyDocumentPreservedNotTombstone(t *testing.T) {
	for _, tc := range []struct {
		name       string
		commandWAL bool
	}{
		{name: "LegacyWALOff", commandWAL: false},
		{name: "LegacyCommandWAL", commandWAL: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := backenddb.Options{
				Dir:                    dir,
				CommandWAL:             tc.commandWAL,
				DisableBackgroundPrune: true,
			}
			db, err := backenddb.Open(opts)
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			mgr := NewCollectionManager(db)
			if mgr.nativeJSON != nil {
				_ = mgr.Close()
				_ = db.Close()
				t.Fatal("expected legacy-backed CollectionManager")
			}

			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "blobs"}); err != nil {
				_ = mgr.Close()
				_ = db.Close()
				t.Fatalf("create blobs: %v", err)
			}
			col, err := mgr.OpenCollection("blobs")
			if err != nil {
				_ = mgr.Close()
				_ = db.Close()
				t.Fatalf("open blobs: %v", err)
			}
			if _, err := col.Insert([]byte("existing_replace"), []byte("non-empty-1")); err != nil {
				t.Fatalf("seed existing_replace: %v", err)
			}
			if _, err := col.Insert([]byte("existing_update"), []byte("non-empty-2")); err != nil {
				t.Fatalf("seed existing_update: %v", err)
			}

			tx, err := mgr.BeginTransaction(TransactionOptions{})
			if err != nil {
				t.Fatalf("BeginTransaction: %v", err)
			}
			if _, err := tx.Insert("blobs", []byte("empty_insert"), []byte{}); err != nil {
				t.Fatalf("tx.Insert empty_insert: %v", err)
			}
			if ok, err := tx.Replace("blobs", []byte("existing_replace"), []byte{}); err != nil || !ok {
				t.Fatalf("tx.Replace existing_replace: ok=%v err=%v", ok, err)
			}
			if found, changed, err := tx.Update("blobs", []byte("existing_update"), func(current []byte) ([]byte, bool, error) {
				if string(current) != "non-empty-2" {
					t.Fatalf("unexpected current doc %q", current)
				}
				return []byte{}, true, nil
			}); err != nil || !found || !changed {
				t.Fatalf("tx.Update existing_update: found=%v changed=%v err=%v", found, changed, err)
			}

			// Verify read-your-own-writes inside the transaction via Get, GetInto, and Scan.
			for _, id := range []string{"empty_insert", "existing_replace", "existing_update"} {
				got, err := tx.Get("blobs", []byte(id))
				if err != nil {
					t.Fatalf("in-txn tx.Get(%s): %v", id, err)
				}
				if got == nil || len(got) != 0 {
					t.Fatalf("in-txn tx.Get(%s) = %#v, want non-nil empty []byte{}", id, got)
				}
				gotInto, ok, err := tx.GetInto("blobs", []byte(id), nil)
				if err != nil || !ok || gotInto == nil || len(gotInto) != 0 {
					t.Fatalf("in-txn tx.GetInto(%s) = (%#v, %v, %v), want ([]byte{}, true, nil)", id, gotInto, ok, err)
				}
			}
			var scanned []DocumentRecord
			if _, err := tx.Scan("blobs", 16, func(rec DocumentRecord) (bool, error) {
				scanned = append(scanned, rec)
				return true, nil
			}); err != nil {
				t.Fatalf("in-txn tx.Scan: %v", err)
			}
			if len(scanned) != 3 {
				t.Fatalf("in-txn tx.Scan count=%d, want 3", len(scanned))
			}
			for _, rec := range scanned {
				if rec.Document == nil || len(rec.Document) != 0 {
					t.Fatalf("in-txn tx.Scan(%s) doc=%#v, want non-nil empty []byte{}", rec.ID, rec.Document)
				}
			}

			if err := tx.Commit(context.Background()); err != nil {
				t.Fatalf("tx.Commit: %v", err)
			}

			verifyEmptyDocs := func(phase string, c *Collection, m *CollectionManager, ids ...string) {
				t.Helper()
				readTx, err := m.BeginTransaction(TransactionOptions{ReadOnly: true})
				if err != nil {
					t.Fatalf("%s: BeginTransaction: %v", phase, err)
				}
				defer func() { _ = readTx.Abort() }()
				for _, id := range ids {
					got, err := c.Get([]byte(id))
					if err != nil {
						t.Fatalf("%s: col.Get(%s): %v", phase, id, err)
					}
					if got == nil || len(got) != 0 {
						t.Fatalf("%s: col.Get(%s) = %#v, want non-nil empty []byte{}", phase, id, got)
					}
					gotInto, ok, err := readTx.GetInto("blobs", []byte(id), nil)
					if err != nil || !ok || gotInto == nil || len(gotInto) != 0 {
						t.Fatalf("%s: readTx.GetInto(%s) = (%#v, %v, %v), want ([]byte{}, true, nil)", phase, id, gotInto, ok, err)
					}
				}
			}

			verifyEmptyDocs("post-commit", col, mgr, "empty_insert", "existing_replace", "existing_update")

			nextLSN := uint64(0)
			if tc.commandWAL {
				nextLSN = db.CommandWALNextLSN()
			}
			if err := mgr.Close(); err != nil {
				t.Fatalf("mgr.Close: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("db.Close: %v", err)
			}

			if tc.commandWAL {
				// Also verify unapplied CommandKindCollectionTxnBatch replay preserves []byte{}.
				replayPayload, err := commitlog.EncodeCollectionTxnBatchPayload([]commitlog.CollectionTxnBatch{
					{
						Collection: "blobs",
						Puts: []commitlog.CollectionDocument{
							{ID: []byte("replayed_empty"), Document: []byte{}},
						},
					},
				})
				if err != nil {
					t.Fatalf("EncodeCollectionTxnBatchPayload: %v", err)
				}
				decoded, err := commitlog.DecodeCollectionTxnBatchPayload(replayPayload)
				if err != nil {
					t.Fatalf("DecodeCollectionTxnBatchPayload: %v", err)
				}
				if len(decoded) != 1 || len(decoded[0].Puts) != 1 || decoded[0].Puts[0].Document == nil || len(decoded[0].Puts[0].Document) != 0 {
					t.Fatalf("decoded empty doc = %#v, want non-nil empty []byte{}", decoded)
				}
				writeCollectionCommandWALFrame(t, dir, nextLSN, commitlog.CommandKindCollectionTxnBatch, commitlog.PayloadFormatCollectionTxnBatchV1, replayPayload)
			}

			db2, err := backenddb.Open(opts)
			if err != nil {
				t.Fatalf("reopen db2: %v", err)
			}
			defer func() { _ = db2.Close() }()
			mgr2 := NewCollectionManager(db2)
			defer func() { _ = mgr2.Close() }()
			col2, err := mgr2.OpenCollection("blobs")
			if err != nil {
				t.Fatalf("reopen blobs: %v", err)
			}
			ids := []string{"empty_insert", "existing_replace", "existing_update"}
			if tc.commandWAL {
				ids = append(ids, "replayed_empty")
			}
			verifyEmptyDocs("post-reopen", col2, mgr2, ids...)
		})
	}
}

func TestCollectionTxn_NativeTrackReadSetReadOnlyCollectionAtomicValidation(t *testing.T) {
	mgr := openNativeTxnTestManager(t)
	if mgr.nativeJSON == nil {
		t.Fatal("expected nativeJSON manager")
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "colA"}); err != nil {
		t.Fatalf("create colA: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "colB"}); err != nil {
		t.Fatalf("create colB: %v", err)
	}
	colA, err := mgr.OpenCollection("colA")
	if err != nil {
		t.Fatalf("open colA: %v", err)
	}
	colB, err := mgr.OpenCollection("colB")
	if err != nil {
		t.Fatalf("open colB: %v", err)
	}
	if _, err := colA.Insert([]byte("a1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("seed colA/a1: %v", err)
	}

	t.Run("concurrent_write_in_commit_window", func(t *testing.T) {
		tx, err := mgr.BeginTransaction(TransactionOptions{TrackReadSet: true})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		got, err := tx.Get("colA", []byte("a1"))
		if err != nil {
			t.Fatalf("tx.Get colA/a1: %v", err)
		}
		if string(got) != `{"v":1}` {
			t.Fatalf("tx.Get colA/a1 = %q, want %q", got, `{"v":1}`)
		}
		if _, err := tx.Insert("colB", []byte("b_window"), []byte(`{"from":"a1"}`)); err != nil {
			t.Fatalf("tx.Insert colB/b_window: %v", err)
		}

		var hookErr error
		tx.beforeNativeCommit = func() {
			_, hookErr = colA.Replace([]byte("a1"), []byte(`{"v":2}`))
		}

		err = tx.Commit(context.Background())
		if hookErr != nil {
			t.Fatalf("concurrent colA.Replace in commit window: %v", hookErr)
		}
		if !errors.Is(err, ErrTxnConflict) {
			t.Fatalf("Commit() = %v, want ErrTxnConflict", err)
		}
		gotB, err := colB.Get([]byte("b_window"))
		if err != nil {
			t.Fatalf("colB.Get b_window: %v", err)
		}
		if gotB != nil {
			t.Fatalf("colB/b_window = %q, want nil (uncommitted)", gotB)
		}
	})

	t.Run("concurrent_insert_missing_key_in_commit_window", func(t *testing.T) {
		tx, err := mgr.BeginTransaction(TransactionOptions{TrackReadSet: true})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		got, err := tx.Get("colA", []byte("a_missing"))
		if err != nil {
			t.Fatalf("tx.Get colA/a_missing: %v", err)
		}
		if got != nil {
			t.Fatalf("tx.Get colA/a_missing = %q, want nil", got)
		}
		if _, err := tx.Insert("colB", []byte("b_missing_window"), []byte(`{"from":"missing"}`)); err != nil {
			t.Fatalf("tx.Insert colB/b_missing_window: %v", err)
		}

		var hookErr error
		tx.beforeNativeCommit = func() {
			_, hookErr = colA.Insert([]byte("a_missing"), []byte(`{"v":99}`))
		}

		err = tx.Commit(context.Background())
		if hookErr != nil {
			t.Fatalf("concurrent colA.Insert in commit window: %v", hookErr)
		}
		if !errors.Is(err, ErrTxnConflict) {
			t.Fatalf("Commit() = %v, want ErrTxnConflict", err)
		}
		gotB, err := colB.Get([]byte("b_missing_window"))
		if err != nil {
			t.Fatalf("colB.Get b_missing_window: %v", err)
		}
		if gotB != nil {
			t.Fatalf("colB/b_missing_window = %q, want nil (uncommitted)", gotB)
		}
	})

	t.Run("concurrent_write_between_begin_and_commit", func(t *testing.T) {
		tx, err := mgr.BeginTransaction(TransactionOptions{TrackReadSet: true})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		got, err := tx.Get("colA", []byte("a1"))
		if err != nil {
			t.Fatalf("tx.Get colA/a1: %v", err)
		}
		if string(got) != `{"v":2}` {
			t.Fatalf("tx.Get colA/a1 = %q, want %q", got, `{"v":2}`)
		}
		if _, err := colA.Replace([]byte("a1"), []byte(`{"v":3}`)); err != nil {
			t.Fatalf("concurrent colA.Replace: %v", err)
		}
		if _, err := tx.Insert("colB", []byte("b_between"), []byte(`{"from":"a1"}`)); err != nil {
			t.Fatalf("tx.Insert colB/b_between: %v", err)
		}
		err = tx.Commit(context.Background())
		if !errors.Is(err, ErrTxnConflict) {
			t.Fatalf("Commit() = %v, want ErrTxnConflict", err)
		}
		gotB, err := colB.Get([]byte("b_between"))
		if err != nil {
			t.Fatalf("colB.Get b_between: %v", err)
		}
		if gotB != nil {
			t.Fatalf("colB/b_between = %q, want nil (uncommitted)", gotB)
		}
	})

	t.Run("non_conflicting_read_only_and_write", func(t *testing.T) {
		tx, err := mgr.BeginTransaction(TransactionOptions{TrackReadSet: true})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		got, err := tx.Get("colA", []byte("a1"))
		if err != nil {
			t.Fatalf("tx.Get colA/a1: %v", err)
		}
		if string(got) != `{"v":3}` {
			t.Fatalf("tx.Get colA/a1 = %q, want %q", got, `{"v":3}`)
		}
		if _, err := tx.Insert("colB", []byte("b_ok"), []byte(`{"from":"a1","v":3}`)); err != nil {
			t.Fatalf("tx.Insert colB/b_ok: %v", err)
		}
		if err := tx.Commit(context.Background()); err != nil {
			t.Fatalf("Commit() = %v, want nil", err)
		}
		gotB, err := colB.Get([]byte("b_ok"))
		if err != nil {
			t.Fatalf("colB.Get b_ok: %v", err)
		}
		if string(gotB) != `{"from":"a1","v":3}` {
			t.Fatalf("colB/b_ok = %q, want %q", gotB, `{"from":"a1","v":3}`)
		}
	})
}

func TestCollectionTxn_LegacyCommitSerializesWithCreateIndex(t *testing.T) {
	_, mgr, _ := openTxnTestManager(t)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "items"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const numTxns = 30
	var (
		mu        sync.Mutex
		committed []string
		wg        sync.WaitGroup
	)
	indexCreated := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(indexCreated)
		_, idxErr := col.CreateIndex(IndexDefinition{
			Name:      "tag_idx",
			Field:     "tag",
			ValueType: IndexValueString,
		})
		if idxErr != nil {
			t.Errorf("CreateIndex: %v", idxErr)
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < numTxns; i++ {
			id := fmt.Sprintf("doc-%02d", i)
			tx, err := mgr.BeginTransaction()
			if err != nil {
				t.Errorf("BeginTransaction(%d): %v", i, err)
				return
			}
			if _, err := tx.Insert("items", []byte(id), []byte(`{"tag":"hot"}`)); err != nil {
				_ = tx.Abort()
				t.Errorf("Insert(%s): %v", id, err)
				return
			}
			err = tx.Commit(context.Background())
			if err == nil {
				mu.Lock()
				committed = append(committed, id)
				mu.Unlock()
			} else if !errors.Is(err, ErrTxnConflict) {
				t.Errorf("Commit(%s): unexpected err %v", id, err)
				return
			}
		}
	}()
	wg.Wait()
	<-indexCreated

	if len(committed) == 0 {
		t.Fatal("expected at least one committed transaction")
	}
	indexedIDs, err := col.FindByIndex("tag_idx", "hot")
	if err != nil {
		t.Fatalf("FindByIndex: %v", err)
	}
	indexedSet := make(map[string]struct{}, len(indexedIDs))
	for _, raw := range indexedIDs {
		indexedSet[string(raw)] = struct{}{}
	}
	for _, id := range committed {
		if _, ok := indexedSet[id]; !ok {
			t.Fatalf("committed doc %q missing from newly created index tag_idx (indexed=%d committed=%d)", id, len(indexedSet), len(committed))
		}
	}
}

func TestCollectionTxn_InsertReturnedIDIsIsolatedCopy(t *testing.T) {
	_, mgr, _ := openTxnTestManager(t)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "items"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	tx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	retID, err := tx.Insert("items", []byte("doc1"), []byte(`{"v":1}`))
	if err != nil {
		t.Fatalf("Insert: %v", err)
	}
	// Mutating the returned slice must not corrupt the staged document ID.
	retID[0] = 'X'
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	got, err := col.Get([]byte("doc1"))
	if err != nil || string(got) != `{"v":1}` {
		t.Fatalf("col.Get(doc1) = (%q, %v), want (%q, nil)", got, err, `{"v":1}`)
	}
	gotMut, err := col.Get([]byte("Xoc1"))
	if err != nil || gotMut != nil {
		t.Fatalf("col.Get(Xoc1) = (%q, %v), want (nil, nil)", gotMut, err)
	}
}

func TestCollectionTxn_UpdateTargetIDFixedAcrossCallback(t *testing.T) {
	_, mgr, _ := openTxnTestManager(t)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "items"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("doc1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("col.Insert: %v", err)
	}

	tx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	callerID := []byte("doc1")
	found, changed, err := tx.Update("items", callerID, func(current []byte) ([]byte, bool, error) {
		// Mutate caller-provided ID slice inside callback.
		callerID[0] = 'Z'
		return []byte(`{"v":2}`), true, nil
	})
	if err != nil || !found || !changed {
		t.Fatalf("tx.Update = (found=%v, changed=%v, err=%v), want (true, true, nil)", found, changed, err)
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	got, err := col.Get([]byte("doc1"))
	if err != nil || string(got) != `{"v":2}` {
		t.Fatalf("col.Get(doc1) = (%q, %v), want (%q, nil)", got, err, `{"v":2}`)
	}
	gotMut, err := col.Get([]byte("Zoc1"))
	if err != nil || gotMut != nil {
		t.Fatalf("col.Get(Zoc1) = (%q, %v), want (nil, nil)", gotMut, err)
	}
}

func TestCollectionTxn_NativeRejectsReplayIntent(t *testing.T) {
	mgr := openNativeTxnTestManager(t)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "items"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	tx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if _, err := tx.Insert("items", []byte("doc1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	err = tx.commitWithCommandWALIntent(context.Background(), &backenddb.CommandWALIntent{})
	if !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
		t.Fatalf("commitWithCommandWALIntent with replayIntent on native manager = %v, want ErrNativeSemanticUnsupported", err)
	}
}

func TestCollectionTxn_CommittedCleanupErrorMarkedAccepted(t *testing.T) {
	sentinel := errors.New("synthetic close failure")
	err := &txnCommittedCleanupError{err: sentinel}
	if !backenddb.CommitPublicationAccepted(err) {
		t.Fatalf("expected backenddb.CommitPublicationAccepted(%v) == true", err)
	}
	if !errors.Is(err, sentinel) {
		t.Fatalf("expected errors.Is(%v, sentinel) == true", err)
	}
}

func TestCollectionTxn_NativeMultiCollectionReadOnlyTrackReadSet(t *testing.T) {
	mgr := openNativeTxnTestManager(t)
	for _, name := range []string{"roA", "roB"} {
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: name}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
	}
	colA, err := mgr.OpenCollection("roA")
	if err != nil {
		t.Fatalf("OpenCollection(roA): %v", err)
	}
	colB, err := mgr.OpenCollection("roB")
	if err != nil {
		t.Fatalf("OpenCollection(roB): %v", err)
	}
	if _, err := colA.Insert([]byte("a1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("colA.Insert: %v", err)
	}
	if _, err := colB.Insert([]byte("b1"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("colB.Insert: %v", err)
	}

	// Clean multi-collection read-only commit succeeds via a single native snapshot cut.
	txClean, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true, TrackReadSet: true})
	if err != nil {
		t.Fatalf("BeginTransaction clean: %v", err)
	}
	if _, err := txClean.Get("roA", []byte("a1")); err != nil {
		t.Fatalf("txClean.Get roA/a1: %v", err)
	}
	if _, err := txClean.Get("roB", []byte("b1")); err != nil {
		t.Fatalf("txClean.Get roB/b1: %v", err)
	}
	if err := txClean.Commit(context.Background()); err != nil {
		t.Fatalf("txClean.Commit: %v", err)
	}

	// Conflicting read-only commit detects concurrent modification in second collection.
	txConflict, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true, TrackReadSet: true})
	if err != nil {
		t.Fatalf("BeginTransaction conflict: %v", err)
	}
	if _, err := txConflict.Get("roA", []byte("a1")); err != nil {
		t.Fatalf("txConflict.Get roA/a1: %v", err)
	}
	if _, err := txConflict.Get("roB", []byte("b1")); err != nil {
		t.Fatalf("txConflict.Get roB/b1: %v", err)
	}
	if _, _, err := colB.Update([]byte("b1"), func([]byte) ([]byte, bool, error) {
		return []byte(`{"v":99}`), true, nil
	}); err != nil {
		t.Fatalf("colB.Update: %v", err)
	}
	if err := txConflict.Commit(context.Background()); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("txConflict.Commit = %v, want ErrTxnConflict", err)
	}
}

func TestCollectionTxn_ReadCommitted_RefreshSnapshot(t *testing.T) {
	for _, mode := range []string{"legacy", "native"} {
		t.Run(mode, func(t *testing.T) {
			var mgr *CollectionManager
			if mode == "native" {
				mgr = openNativeTxnTestManager(t)
			} else {
				_, mgr, _ = openTxnTestManager(t)
			}
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "rc"}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("rc")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			if _, err := col.Insert([]byte("k1"), []byte(`{"v":10}`)); err != nil {
				t.Fatalf("seed k1: %v", err)
			}
			if _, err := col.Insert([]byte("k2"), []byte(`{"v":20}`)); err != nil {
				t.Fatalf("seed k2: %v", err)
			}
			if _, err := col.Insert([]byte("k3"), []byte(`{"v":30}`)); err != nil {
				t.Fatalf("seed k3: %v", err)
			}

			// 1. Default REPEATABLE READ: RefreshSnapshot is a no-op.
			rrTx, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("BeginTransaction RR: %v", err)
			}
			if rrTx.Isolation() != IsolationRepeatableRead {
				t.Fatalf("default Isolation() = %v, want IsolationRepeatableRead", rrTx.Isolation())
			}
			if got, err := rrTx.Get("rc", []byte("k1")); err != nil || string(got) != `{"v":10}` {
				t.Fatalf("rrTx initial Get k1 = %q, %v", got, err)
			}

			// 2. READ COMMITTED: observes newly committed writes after RefreshSnapshot
			// while preserving own staged writes (RYOW), savepoints, and conflict detection.
			rcTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatalf("BeginTransaction RC: %v", err)
			}
			if rcTx.Isolation() != IsolationReadCommitted {
				t.Fatalf("RC Isolation() = %v, want IsolationReadCommitted", rcTx.Isolation())
			}
			if got, err := rcTx.Get("rc", []byte("k1")); err != nil || string(got) != `{"v":10}` {
				t.Fatalf("rcTx initial Get k1 = %q, %v", got, err)
			}

			// Stage a write on k1 and a savepointed write on k3 in rcTx.
			if ok, err := rcTx.Replace("rc", []byte("k1"), []byte(`{"v":11}`)); err != nil || !ok {
				t.Fatalf("rcTx Replace k1: ok=%v err=%v", ok, err)
			}
			if err := rcTx.Savepoint("sp1"); err != nil {
				t.Fatalf("rcTx Savepoint: %v", err)
			}
			if ok, err := rcTx.Replace("rc", []byte("k3"), []byte(`{"v":31}`)); err != nil || !ok {
				t.Fatalf("rcTx Replace k3: ok=%v err=%v", ok, err)
			}
			if err := rcTx.RollbackToSavepoint("sp1"); err != nil {
				t.Fatalf("rcTx RollbackToSavepoint: %v", err)
			}

			// Concurrent transaction commits updates to k2 and k3 and inserts k4.
			t2, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("BeginTransaction t2: %v", err)
			}
			if ok, err := t2.Replace("rc", []byte("k2"), []byte(`{"v":22}`)); err != nil || !ok {
				t.Fatalf("t2 Replace k2: ok=%v err=%v", ok, err)
			}
			if ok, err := t2.Replace("rc", []byte("k3"), []byte(`{"v":33}`)); err != nil || !ok {
				t.Fatalf("t2 Replace k3: ok=%v err=%v", ok, err)
			}
			if _, err := t2.Insert("rc", []byte("k4"), []byte(`{"v":44}`)); err != nil {
				t.Fatalf("t2 Insert k4: %v", err)
			}
			if err := t2.Commit(context.Background()); err != nil {
				t.Fatalf("t2 Commit: %v", err)
			}

			// RR tx ignores RefreshSnapshot and still sees old k2.
			if err := rrTx.RefreshSnapshot(); err != nil {
				t.Fatalf("rrTx RefreshSnapshot: %v", err)
			}
			if got, err := rrTx.Get("rc", []byte("k2")); err != nil || string(got) != `{"v":20}` {
				t.Fatalf("rrTx Get k2 after refresh = %q, %v (want old 20)", got, err)
			}
			_ = rrTx.Abort()

			// RC tx refreshes snapshot: sees k2=22, k3=33, k4=44, AND preserves RYOW k1=11.
			if err := rcTx.RefreshSnapshot(); err != nil {
				t.Fatalf("rcTx RefreshSnapshot: %v", err)
			}
			if got, err := rcTx.Get("rc", []byte("k1")); err != nil || string(got) != `{"v":11}` {
				t.Fatalf("rcTx RYOW k1 after refresh = %q, %v (want 11)", got, err)
			}
			if got, err := rcTx.Get("rc", []byte("k2")); err != nil || string(got) != `{"v":22}` {
				t.Fatalf("rcTx Get k2 after refresh = %q, %v (want 22)", got, err)
			}
			if got, err := rcTx.Get("rc", []byte("k3")); err != nil || string(got) != `{"v":33}` {
				t.Fatalf("rcTx Get k3 after refresh = %q, %v (want 33)", got, err)
			}
			if got, err := rcTx.Get("rc", []byte("k4")); err != nil || string(got) != `{"v":44}` {
				t.Fatalf("rcTx Get k4 after refresh = %q, %v (want 44)", got, err)
			}

			// Updating k2 and k3 after refresh captures fresh baselines and commits cleanly!
			if ok, err := rcTx.Replace("rc", []byte("k2"), []byte(`{"v":25}`)); err != nil || !ok {
				t.Fatalf("rcTx Replace k2: ok=%v err=%v", ok, err)
			}
			if ok, err := rcTx.Replace("rc", []byte("k3"), []byte(`{"v":35}`)); err != nil || !ok {
				t.Fatalf("rcTx Replace k3: ok=%v err=%v", ok, err)
			}
			if err := rcTx.Commit(context.Background()); err != nil {
				t.Fatalf("rcTx Commit: %v", err)
			}
			if err := rcTx.RefreshSnapshot(); !errors.Is(err, ErrTxnClosed) {
				t.Fatalf("closed rcTx RefreshSnapshot = %v, want ErrTxnClosed", err)
			}

			// 3. Write-write conflict (including ABA) on a key modified before refresh is still detected.
			rcConflict, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatalf("BeginTransaction rcConflict: %v", err)
			}
			if ok, err := rcConflict.Replace("rc", []byte("k1"), []byte(`{"v":100}`)); err != nil || !ok {
				t.Fatalf("rcConflict Replace k1: ok=%v err=%v", ok, err)
			}
			// Concurrent ABA on k1: 11 -> 999 -> 11.
			for _, val := range []string{`{"v":999}`, `{"v":11}`} {
				cTx, err := mgr.BeginTransaction()
				if err != nil {
					t.Fatalf("BeginTransaction ABA: %v", err)
				}
				if ok, err := cTx.Replace("rc", []byte("k1"), []byte(val)); err != nil || !ok {
					t.Fatalf("ABA Replace k1=%s: ok=%v err=%v", val, ok, err)
				}
				if err := cTx.Commit(context.Background()); err != nil {
					t.Fatalf("ABA Commit k1=%s: %v", val, err)
				}
			}
			if err := rcConflict.RefreshSnapshot(); err != nil {
				t.Fatalf("rcConflict RefreshSnapshot: %v", err)
			}
			if err := rcConflict.Commit(context.Background()); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("rcConflict Commit = %v, want ErrTxnConflict", err)
			}
		})
	}
}

func TestCollectionTxn_SerializableSSI(t *testing.T) {
	for _, mode := range []string{"legacy", "native"} {
		t.Run(mode, func(t *testing.T) {
			var mgr *CollectionManager
			if mode == "native" {
				mgr = openNativeTxnTestManager(t)
			} else {
				_, mgr, _ = openTxnTestManager(t)
			}

			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "ssi_a"}); err != nil {
				t.Fatalf("CreateCollection ssi_a: %v", err)
			}
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "ssi_b"}); err != nil {
				t.Fatalf("CreateCollection ssi_b: %v", err)
			}
			colA, err := mgr.OpenCollection("ssi_a")
			if err != nil {
				t.Fatalf("OpenCollection ssi_a: %v", err)
			}
			colB, err := mgr.OpenCollection("ssi_b")
			if err != nil {
				t.Fatalf("OpenCollection ssi_b: %v", err)
			}
			if _, err := colA.Insert([]byte("k1"), []byte(`{"v":10}`)); err != nil {
				t.Fatalf("seed ssi_a k1: %v", err)
			}
			if _, err := colA.Insert([]byte("k2"), []byte(`{"v":20}`)); err != nil {
				t.Fatalf("seed ssi_a k2: %v", err)
			}
			if _, err := colB.Insert([]byte("b1"), []byte(`{"v":1}`)); err != nil {
				t.Fatalf("seed ssi_b b1: %v", err)
			}

			ctx := context.Background()

			// 1. G2-item (write skew on point reads): T1 reads k1 & writes k2; T2 reads k2 & writes k1.
			t1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
			if err != nil {
				t.Fatalf("BeginTransaction t1: %v", err)
			}
			if t1.Isolation() != IsolationSerializable {
				t.Fatalf("t1.Isolation() = %v, want IsolationSerializable", t1.Isolation())
			}
			t2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
			if err != nil {
				t.Fatalf("BeginTransaction t2: %v", err)
			}
			if _, err := t1.Get("ssi_a", []byte("k1")); err != nil {
				t.Fatalf("t1 Get k1: %v", err)
			}
			if _, err := t2.Get("ssi_a", []byte("k2")); err != nil {
				t.Fatalf("t2 Get k2: %v", err)
			}
			if ok, err := t1.Replace("ssi_a", []byte("k2"), []byte(`{"v":120}`)); err != nil || !ok {
				t.Fatalf("t1 Replace k2: ok=%v err=%v", ok, err)
			}
			if ok, err := t2.Replace("ssi_a", []byte("k1"), []byte(`{"v":110}`)); err != nil || !ok {
				t.Fatalf("t2 Replace k1: ok=%v err=%v", ok, err)
			}
			if err := t1.Commit(ctx); err != nil {
				t.Fatalf("t1 Commit: %v", err)
			}
			if err := t2.Commit(ctx); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("t2 Commit (G2-item write skew) = %v, want ErrTxnConflict", err)
			}

			// 2. G2 (phantom anti-dependency via Scan): T1 scans ssi_a and inserts k3; T2 scans ssi_a and inserts k4.
			p1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
			if err != nil {
				t.Fatalf("BeginTransaction p1: %v", err)
			}
			p2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
			if err != nil {
				t.Fatalf("BeginTransaction p2: %v", err)
			}
			if _, err := p1.Scan("ssi_a", 100, func(DocumentRecord) (bool, error) { return true, nil }); err != nil {
				t.Fatalf("p1 Scan: %v", err)
			}
			if _, err := p2.Scan("ssi_a", 100, func(DocumentRecord) (bool, error) { return true, nil }); err != nil {
				t.Fatalf("p2 Scan: %v", err)
			}
			if _, err := p1.Insert("ssi_a", []byte("k3"), []byte(`{"v":30}`)); err != nil {
				t.Fatalf("p1 Insert k3: %v", err)
			}
			if _, err := p2.Insert("ssi_a", []byte("k4"), []byte(`{"v":40}`)); err != nil {
				t.Fatalf("p2 Insert k4: %v", err)
			}
			if err := p1.Commit(ctx); err != nil {
				t.Fatalf("p1 Commit: %v", err)
			}
			if err := p2.Commit(ctx); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("p2 Commit (G2 phantom) = %v, want ErrTxnConflict", err)
			}

			// 3. Scan conflict also detects concurrent non-transactional writes.
			ntx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
			if err != nil {
				t.Fatalf("BeginTransaction ntx1: %v", err)
			}
			if _, err := ntx1.Scan("ssi_a", 100, func(DocumentRecord) (bool, error) { return true, nil }); err != nil {
				t.Fatalf("ntx1 Scan: %v", err)
			}
			if _, err := colA.Insert([]byte("k_non_txn"), []byte(`{"v":999}`)); err != nil {
				t.Fatalf("non-txn Insert: %v", err)
			}
			if _, err := ntx1.Insert("ssi_b", []byte("b_after_scan"), []byte(`{"v":2}`)); err != nil {
				t.Fatalf("ntx1 Insert ssi_b: %v", err)
			}
			if err := ntx1.Commit(ctx); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("ntx1 Commit after non-txn write to scanned collection = %v, want ErrTxnConflict", err)
			}

			// 4. Savepoint rollback preserves point-read and scan conflict tracking (cannot bypass SSI).
			sp1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
			if err != nil {
				t.Fatalf("BeginTransaction sp1: %v", err)
			}
			sp2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
			if err != nil {
				t.Fatalf("BeginTransaction sp2: %v", err)
			}
			if err := sp2.Savepoint("s1"); err != nil {
				t.Fatalf("sp2 Savepoint: %v", err)
			}
			if _, err := sp2.Get("ssi_a", []byte("k1")); err != nil {
				t.Fatalf("sp2 Get k1: %v", err)
			}
			if err := sp2.RollbackToSavepoint("s1"); err != nil {
				t.Fatalf("sp2 RollbackToSavepoint: %v", err)
			}
			if ok, err := sp1.Replace("ssi_a", []byte("k1"), []byte(`{"v":500}`)); err != nil || !ok {
				t.Fatalf("sp1 Replace k1: ok=%v err=%v", ok, err)
			}
			if err := sp1.Commit(ctx); err != nil {
				t.Fatalf("sp1 Commit: %v", err)
			}
			if _, err := sp2.Insert("ssi_b", []byte("b_sp"), []byte(`{"v":3}`)); err != nil {
				t.Fatalf("sp2 Insert ssi_b: %v", err)
			}
			if err := sp2.Commit(ctx); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("sp2 Commit after savepoint rollback = %v, want ErrTxnConflict", err)
			}

			// 5. Disjoint point-read/write keys on same collection AND disjoint collections both commit cleanly.
			d1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
			if err != nil {
				t.Fatalf("BeginTransaction d1: %v", err)
			}
			d2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
			if err != nil {
				t.Fatalf("BeginTransaction d2: %v", err)
			}
			if _, err := d1.Get("ssi_a", []byte("k1")); err != nil {
				t.Fatalf("d1 Get k1: %v", err)
			}
			if ok, err := d1.Replace("ssi_a", []byte("k1"), []byte(`{"v":501}`)); err != nil || !ok {
				t.Fatalf("d1 Replace k1: ok=%v err=%v", ok, err)
			}
			if _, err := d2.Get("ssi_a", []byte("k2")); err != nil {
				t.Fatalf("d2 Get k2: %v", err)
			}
			if ok, err := d2.Replace("ssi_a", []byte("k2"), []byte(`{"v":502}`)); err != nil || !ok {
				t.Fatalf("d2 Replace k2: ok=%v err=%v", ok, err)
			}
			if err := d1.Commit(ctx); err != nil {
				t.Fatalf("d1 Commit (disjoint point keys): %v", err)
			}
			if err := d2.Commit(ctx); err != nil {
				t.Fatalf("d2 Commit (disjoint point keys): %v", err)
			}

			// Disjoint collections with full scans also both commit cleanly.
			c1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
			if err != nil {
				t.Fatalf("BeginTransaction c1: %v", err)
			}
			c2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
			if err != nil {
				t.Fatalf("BeginTransaction c2: %v", err)
			}
			if _, err := c1.Scan("ssi_a", 100, func(DocumentRecord) (bool, error) { return true, nil }); err != nil {
				t.Fatalf("c1 Scan ssi_a: %v", err)
			}
			if _, err := c1.Insert("ssi_a", []byte("k_disjoint_a"), []byte(`{"v":1}`)); err != nil {
				t.Fatalf("c1 Insert ssi_a: %v", err)
			}
			if _, err := c2.Scan("ssi_b", 100, func(DocumentRecord) (bool, error) { return true, nil }); err != nil {
				t.Fatalf("c2 Scan ssi_b: %v", err)
			}
			if _, err := c2.Insert("ssi_b", []byte("b_disjoint_b"), []byte(`{"v":2}`)); err != nil {
				t.Fatalf("c2 Insert ssi_b: %v", err)
			}
			if err := c1.Commit(ctx); err != nil {
				t.Fatalf("c1 Commit (disjoint collections): %v", err)
			}
			if err := c2.Commit(ctx); err != nil {
				t.Fatalf("c2 Commit (disjoint collections): %v", err)
			}

			// 6. Read-only SERIALIZABLE transaction on a consistent snapshot commits cleanly even during concurrent writes.
			ro, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable, ReadOnly: true})
			if err != nil {
				t.Fatalf("BeginTransaction ro: %v", err)
			}
			if _, err := ro.Scan("ssi_a", 100, func(DocumentRecord) (bool, error) { return true, nil }); err != nil {
				t.Fatalf("ro Scan ssi_a: %v", err)
			}
			wTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
			if err != nil {
				t.Fatalf("BeginTransaction wTx: %v", err)
			}
			if _, err := wTx.Insert("ssi_a", []byte("k_during_ro"), []byte(`{"v":77}`)); err != nil {
				t.Fatalf("wTx Insert: %v", err)
			}
			if err := wTx.Commit(ctx); err != nil {
				t.Fatalf("wTx Commit: %v", err)
			}
			if err := ro.Commit(ctx); err != nil {
				t.Fatalf("ro Commit: %v", err)
			}
		})
	}
}
