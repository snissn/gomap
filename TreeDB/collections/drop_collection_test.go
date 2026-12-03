package collections

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
)

func TestDropCollectionAndReopen(t *testing.T) {
	dir := t.TempDir()
	opts := backenddb.Options{Dir: dir}
	db, err := backenddb.Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(db)

	meta := &CollectionMeta{
		Name:    "app.items",
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("app.items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("k1"), []byte("\x05\x00\x00\x00\x00")); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	dropped, err := mgr.DropCollection("app.items")
	if err != nil {
		t.Fatalf("DropCollection: %v", err)
	}
	if !dropped {
		t.Fatalf("expected dropped=true")
	}

	droppedAgain, err := mgr.DropCollection("app.items")
	if err != nil {
		t.Fatalf("DropCollection second call: %v", err)
	}
	if droppedAgain {
		t.Fatalf("expected dropped=false for missing collection")
	}

	if _, err := mgr.OpenCollection("app.items"); err == nil {
		t.Fatalf("expected OpenCollection to fail after DropCollection")
	}

	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	db2, err := backenddb.Open(opts)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer func() { _ = db2.Close() }()
	mgr2 := NewCollectionManager(db2)
	if _, err := mgr2.OpenCollection("app.items"); err == nil {
		t.Fatalf("expected dropped collection to stay absent after reopen")
	}
	// Recreating the same collection name must succeed cleanly.
	if _, err := mgr2.CreateCollection(meta); err != nil {
		t.Fatalf("recreate after drop: %v", err)
	}
}

func TestDropCollectionCommandWALRecoveryWithoutCheckpoint(t *testing.T) {
	t.Run("UnappliedCommandWALTailReplay", func(t *testing.T) {
		dir := t.TempDir()
		if err := saveCollectionCommandWALFormat(dir); err != nil {
			t.Fatalf("SaveFormatConfig: %v", err)
		}
		meta := CollectionMeta{
			Name:    "app.ephemeral",
			Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		}
		writeCollectionCommandWALFrame(t, dir, 1, commitlog.CommandKindCatalogCreateCollection, commitlog.PayloadFormatCatalogCreateCollectionV1, catalogCreateCollectionPayload(t, meta))
		writeCollectionCommandWALFrame(t, dir, 2, commitlog.CommandKindCatalogDropCollection, commitlog.PayloadFormatCatalogDropCollectionV1, []byte(meta.Name))
		// Idempotent replay of a second drop for an already-absent collection must still advance AppliedCommandLSN.
		writeCollectionCommandWALFrame(t, dir, 3, commitlog.CommandKindCatalogDropCollection, commitlog.PayloadFormatCatalogDropCollectionV1, []byte(meta.Name))

		reopen := openCollectionCommandWALDB(t, dir)
		defer func() { _ = reopen.Close() }()
		if got := reopen.State().AppliedCommandLSN; got != 3 {
			t.Fatalf("AppliedCommandLSN=%d, want 3", got)
		}
		mgr := NewCollectionManager(reopen)
		if _, err := mgr.OpenCollection(meta.Name); !errors.Is(err, ErrCollectionNotFound) {
			t.Fatalf("expected ErrCollectionNotFound after WAL replay drop, got %v", err)
		}
	})

	t.Run("LiveDurableDropReopenWithoutCheckpoint", func(t *testing.T) {
		dir := t.TempDir()
		if err := saveCollectionCommandWALFormat(dir); err != nil {
			t.Fatalf("SaveFormatConfig: %v", err)
		}
		db := openCollectionCommandWALDB(t, dir)
		mgr := NewCollectionManager(db)
		meta := &CollectionMeta{
			Name:    "app.live_drop",
			Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		}
		if _, err := mgr.CreateCollection(meta); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection(meta.Name)
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.Insert([]byte("k1"), []byte("\x05\x00\x00\x00\x00")); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		dropped, err := mgr.DropCollection(meta.Name)
		if err != nil {
			t.Fatalf("DropCollection: %v", err)
		}
		if !dropped {
			t.Fatalf("expected dropped=true")
		}
		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		reopen := openCollectionCommandWALDB(t, dir)
		defer func() { _ = reopen.Close() }()
		mgr2 := NewCollectionManager(reopen)
		if _, err := mgr2.OpenCollection(meta.Name); !errors.Is(err, ErrCollectionNotFound) {
			t.Fatalf("expected ErrCollectionNotFound after reopen, got %v", err)
		}
	})
}

func TestDropCollectionTombstonesRootOverlaysOnRecreate(t *testing.T) {
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)

	meta := &CollectionMeta{
		Name: "app.overlay_items",
		Options: CollectionOptions{
			DocumentFormat:              DocumentFormatJSON,
			BufferedIndexedOverlayRoots: true,
		},
		Indexes: []IndexDefinition{
			{Name: "tag_1", Field: "tag", ValueType: IndexValueString},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("k1"), []byte(`{"_id":"k1","tag":"alpha"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	dropped, err := mgr.DropCollection(meta.Name)
	if err != nil || !dropped {
		t.Fatalf("DropCollection dropped=%v err=%v", dropped, err)
	}

	// Recreating the same collection name must NOT resurrect documents or index
	// entries from prior root overlays.
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("recreate CreateCollection: %v", err)
	}
	recreated, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("recreate OpenCollection: %v", err)
	}
	doc, err := recreated.Get([]byte("k1"))
	if err != nil {
		t.Fatalf("recreate Get: %v", err)
	}
	if len(doc) != 0 {
		t.Fatalf("expected dropped document k1 to stay absent after recreate, got doc=%q", doc)
	}
	cntRes, err := recreated.RunCoveringIndexQuery(context.Background(), CoveringIndexQueryRequest{
		IndexName: "tag_1",
		Kind:      CoveringIndexQueryCount,
		Lower:     IndexRangeBound{Value: "alpha", Inclusive: true},
		Upper:     IndexRangeBound{Value: "alpha", Inclusive: true},
	})
	if err != nil {
		t.Fatalf("recreate RunCoveringIndexQuery: %v", err)
	}
	if cntRes.Count != 0 {
		t.Fatalf("expected dropped index entries to stay absent after recreate, got count=%d", cntRes.Count)
	}
}

func TestDropCollectionRetiresCoordinatorDomains(t *testing.T) {
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)

	meta := &CollectionMeta{
		Name:    "app.churn",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}
	for i := 0; i < 10; i++ {
		if _, err := mgr.CreateCollection(meta); err != nil {
			t.Fatalf("cycle %d CreateCollection: %v", i, err)
		}
		col, err := mgr.OpenCollection(meta.Name)
		if err != nil {
			t.Fatalf("cycle %d OpenCollection: %v", i, err)
		}
		if _, err := col.Insert([]byte("k1"), []byte(`{"_id":"k1"}`)); err != nil {
			t.Fatalf("cycle %d Insert: %v", i, err)
		}
		dropped, err := mgr.DropCollection(meta.Name)
		if err != nil || !dropped {
			t.Fatalf("cycle %d DropCollection dropped=%v err=%v", i, dropped, err)
		}
	}
	coord := collectionSchemaCoordinatorForDBCollection(db, meta.Name)
	if domains := coord.snapshotDomains(); len(domains) != 0 {
		t.Fatalf("expected 0 retained coordinator domains after drop cycles, got %d", len(domains))
	}
}

func TestDropCollectionRetiresDomainsAcrossManagers(t *testing.T) {
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()

	mgrA := NewCollectionManager(db)
	mgrB := NewCollectionManager(db)
	meta := &CollectionMeta{
		Name: "app.shared_drop",
		Options: CollectionOptions{
			DocumentFormat:        DocumentFormatJSON,
			BufferedIndexedWrites: true,
		},
		Indexes: []IndexDefinition{
			{Name: "tag_1", Field: "tag", ValueType: IndexValueString},
		},
	}
	if _, err := mgrA.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	colB, err := mgrB.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("mgrB OpenCollection: %v", err)
	}
	// Buffer a JSON insert through manager B without flushing.
	if _, err := colB.Insert([]byte("k1"), []byte(`{"_id":"k1","tag":"stale"}`)); err != nil {
		t.Fatalf("colB Insert: %v", err)
	}

	// Drop and recreate through manager A.
	dropped, err := mgrA.DropCollection(meta.Name)
	if err != nil || !dropped {
		t.Fatalf("mgrA DropCollection dropped=%v err=%v", dropped, err)
	}
	if _, err := mgrA.CreateCollection(meta); err != nil {
		t.Fatalf("mgrA recreate CreateCollection: %v", err)
	}

	// Flushing manager B's stale handle must NOT resurrect k1 in the recreated collection.
	_ = colB.Flush()

	recreated, err := mgrA.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("mgrA reopen: %v", err)
	}
	doc, err := recreated.Get([]byte("k1"))
	if err != nil {
		t.Fatalf("recreated Get: %v", err)
	}
	if len(doc) != 0 {
		t.Fatalf("stale sibling manager Flush resurrected dropped document: %q", doc)
	}
}

func TestDropCollectionConcurrentQueuedUpdatesDoNotDeadlockOrResurrect(t *testing.T) {
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()

	mgr := NewCollectionManager(db)
	meta := &CollectionMeta{
		Name: "app.combiner_drop",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	for i := 0; i < 8; i++ {
		id := fmt.Sprintf("k%d", i)
		if _, err := col.Insert([]byte(id), []byte(fmt.Sprintf(`{"_id":%q,"v":0}`, id))); err != nil {
			t.Fatalf("Insert %s: %v", id, err)
		}
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			id := []byte(fmt.Sprintf("k%d", worker))
			for i := 1; !stop.Load() && i <= 200; i++ {
				_, _, err := col.Update(id, func(current []byte) ([]byte, bool, error) {
					return []byte(fmt.Sprintf(`{"_id":"k%d","v":%d}`, worker, i)), true, nil
				})
				if err != nil {
					return
				}
			}
		}(w)
	}

	// Let queued updates reach the combiner before dropping.
	time.Sleep(15 * time.Millisecond)

	dropDone := make(chan error, 1)
	go func() {
		dropped, dropErr := mgr.DropCollection(meta.Name)
		if dropErr != nil {
			dropDone <- dropErr
			return
		}
		if !dropped {
			dropDone <- errors.New("expected DropCollection to return dropped=true")
			return
		}
		dropDone <- nil
	}()

	select {
	case dropErr := <-dropDone:
		if dropErr != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("DropCollection failed: %v", dropErr)
		}
	case <-time.After(10 * time.Second):
		stop.Store(true)
		t.Fatal("DropCollection deadlocked with concurrent queued updates")
	}
	stop.Store(true)
	wg.Wait()

	// Recreate and verify no pre-drop update resurrected any document.
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("recreate CreateCollection: %v", err)
	}
	recreated, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("recreate OpenCollection: %v", err)
	}
	for i := 0; i < 8; i++ {
		doc, err := recreated.Get([]byte(fmt.Sprintf("k%d", i)))
		if err != nil {
			t.Fatalf("recreate Get k%d: %v", i, err)
		}
		if len(doc) != 0 {
			t.Fatalf("pre-drop update resurrected k%d after recreate: %q", i, doc)
		}
	}
}

func TestDropCollectionFailedFlushLeavesDomainsWritable(t *testing.T) {
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()

	mgrA := NewCollectionManager(db)
	mgrB := NewCollectionManager(db)
	meta := &CollectionMeta{
		Name: "app.failed_drop",
		Options: CollectionOptions{
			DocumentFormat:        DocumentFormatJSON,
			BufferedIndexedWrites: true,
		},
		Indexes: []IndexDefinition{
			{Name: "tag_1", Field: "tag", ValueType: IndexValueString},
		},
	}
	if _, err := mgrA.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	colA, err := mgrA.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("mgrA OpenCollection: %v", err)
	}
	colB, err := mgrB.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("mgrB OpenCollection: %v", err)
	}
	if _, err := colA.Insert([]byte("k1"), []byte(`{"_id":"k1","tag":"a"}`)); err != nil {
		t.Fatalf("colA Insert: %v", err)
	}
	// Flush colA before opening/buffering on colB so both domains share a clean
	// base root while remaining registered in the schema coordinator.
	if err := colA.Flush(); err != nil {
		t.Fatalf("colA Flush: %v", err)
	}
	if _, err := colA.Insert([]byte("k2"), []byte(`{"_id":"k2","tag":"b"}`)); err != nil {
		t.Fatalf("colA second Insert: %v", err)
	}

	// Inject a flush failure on colB's domain so DropCollection fails partway
	// through flushing retiring domains (after colA's domain was already flushed).
	colB.writeDomain.indexedAsyncMu.Lock()
	colB.writeDomain.indexedAsyncErr = errors.New("injected flush failure")
	colB.writeDomain.indexedAsyncMu.Unlock()

	dropped, err := mgrA.DropCollection(meta.Name)
	if err == nil || dropped {
		t.Fatalf("expected DropCollection to fail on injected flush error, got dropped=%v err=%v", dropped, err)
	}
	if colA.writeDomain.closingWrites.Load() || colA.writeDomain.dropped.Load() {
		t.Fatal("failed DropCollection left colA domain closed/dropped")
	}
	if colB.writeDomain.closingWrites.Load() || colB.writeDomain.dropped.Load() {
		t.Fatal("failed DropCollection left colB domain closed/dropped")
	}

	// Both live domains must remain writable after a failed drop.
	if _, err := colA.Insert([]byte("k3"), []byte(`{"_id":"k3","tag":"a2"}`)); err != nil {
		t.Fatalf("colA Insert after failed drop: %v", err)
	}
	if err := colA.Flush(); err != nil {
		t.Fatalf("colA Flush after failed drop: %v", err)
	}
	if _, err := colB.Insert([]byte("k4"), []byte(`{"_id":"k4","tag":"b2"}`)); err != nil {
		t.Fatalf("colB Insert after failed drop: %v", err)
	}
}
