package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func openStandaloneCommandWALDurableForBasisRefreshTest(t *testing.T) (*treedb.DB, *CollectionManager) {
	t.Helper()
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.MaxWALBytes = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	if !mgr.UsesNativeCommandWALApply() {
		_ = mgr.Close()
		_ = owner.Close()
		t.Fatal("expected native command WAL apply")
	}
	t.Cleanup(func() {
		if err := mgr.Close(); err != nil {
			t.Errorf("mgr.Close: %v", err)
		}
		if err := owner.Close(); err != nil {
			t.Errorf("owner.Close: %v", err)
		}
	})
	return owner, mgr
}

// Regression test for snissn/gomap#6872:
// Background CompactStorage (runWithBackendMaintenanceOptions with skipCheckpoint=true)
// refreshes the COW physical basis while an unflushed DropCollection + CreateCollection
// under the same name is pending in the COW memtable. Before the fix,
// prepareNativeEnginePhysicalBasisRefresh saw the superseded incarnation in before/after
// and returned ErrRootPublicationBasisMismatch, poisoning the DB handle with
// ErrRecoveryRequired (nativewire code 18: durability unavailable).
func TestNativeBasisRefreshAfterUnflushedDropRecreateAndCompactStorage(t *testing.T) {
	owner, mgr := openStandaloneCommandWALDurableForBasisRefreshTest(t)

	const collName = "tier1_drop_scratch"
	meta := &CollectionMeta{
		Name: collName,
		Indexes: []IndexDefinition{
			{Name: "email_1", Field: "email", ValueType: IndexValueString},
		},
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
	}

	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection #1: %v", err)
	}
	col1, err := mgr.OpenCollection(collName)
	if err != nil {
		t.Fatalf("OpenCollection #1: %v", err)
	}
	if _, err := col1.InsertBatch(
		[][]byte{[]byte("doc-1")},
		[][]byte{[]byte(`{"_id":"doc-1","email":"a@example.com","v":"v1"}`)},
	); err != nil {
		t.Fatalf("InsertBatch #1: %v", err)
	}
	// Persist incarnation 1 and its physical roots to the backend snapshot.
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint #1: %v", err)
	}

	// Drop and recreate the same collection name WITHOUT flushing/checkpointing.
	if dropped, err := mgr.DropCollection(collName); err != nil || !dropped {
		t.Fatalf("DropCollection: dropped=%v err=%v", dropped, err)
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection #2: %v", err)
	}
	col2, err := mgr.OpenCollection(collName)
	if err != nil {
		t.Fatalf("OpenCollection #2: %v", err)
	}
	if _, err := col2.InsertBatch(
		[][]byte{[]byte("doc-2")},
		[][]byte{[]byte(`{"_id":"doc-2","email":"b@example.com","v":"v2"}`)},
	); err != nil {
		t.Fatalf("InsertBatch #2: %v", err)
	}

	// Trigger the same CompactStorage path used by bgStorageMaintainWorker.
	if _, err := owner.CompactStorage(context.Background(), treedb.CompactStorageOptions{
		Mode: treedb.CompactStorageQuick,
	}); err != nil {
		t.Fatalf("CompactStorage after unflushed drop+recreate failed: %v", err)
	}

	// Verify the handle is NOT poisoned and subsequent mutations + reads succeed.
	if _, err := col2.InsertBatch(
		[][]byte{[]byte("doc-3")},
		[][]byte{[]byte(`{"_id":"doc-3","email":"c@example.com","v":"v3"}`)},
	); err != nil {
		if errors.Is(err, backenddb.ErrRecoveryRequired) || errors.Is(err, ErrRecoveryRequired) {
			t.Fatalf("DB handle was poisoned with ErrRecoveryRequired: %v", err)
		}
		t.Fatalf("InsertBatch #3 after CompactStorage: %v", err)
	}

	raw, err := col2.Get([]byte("doc-2"))
	if err != nil {
		t.Fatalf("Get doc-2: %v", err)
	}
	if !bytes.Contains(raw, []byte(`"v2"`)) {
		t.Fatalf("Get doc-2 = %q, want v2", raw)
	}
	if raw, err := col2.Get([]byte("doc-1")); err != nil || raw != nil {
		t.Fatalf("Get doc-1 from recreated collection = (%q, %v), want (nil, nil)", raw, err)
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint #2: %v", err)
	}
}

func TestNativeBasisRefreshAfterUnflushedDropRecreateIndexAndCompactStorage(t *testing.T) {
	owner, mgr := openStandaloneCommandWALDurableForBasisRefreshTest(t)

	const collName = "idx_recreate_scratch"
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: collName,
		Indexes: []IndexDefinition{
			{Name: "email_1", Field: "email", ValueType: IndexValueString},
		},
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(collName)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("doc-1")},
		[][]byte{[]byte(`{"_id":"doc-1","email":"a@example.com"}`)},
	); err != nil {
		t.Fatalf("InsertBatch #1: %v", err)
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint #1: %v", err)
	}

	// Drop and recreate the same index name without an intervening checkpoint.
	if _, err := col.DropIndex("email_1"); err != nil {
		t.Fatalf("DropIndex: %v", err)
	}
	if _, err := col.CreateIndex(IndexDefinition{Name: "email_1", Field: "email", ValueType: IndexValueString}); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}

	if _, err := owner.CompactStorage(context.Background(), treedb.CompactStorageOptions{
		Mode: treedb.CompactStorageQuick,
	}); err != nil {
		t.Fatalf("CompactStorage after unflushed index drop+recreate failed: %v", err)
	}

	if _, err := col.InsertBatch(
		[][]byte{[]byte("doc-2")},
		[][]byte{[]byte(`{"_id":"doc-2","email":"b@example.com"}`)},
	); err != nil {
		t.Fatalf("InsertBatch #2 after CompactStorage: %v", err)
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint #2: %v", err)
	}
}

func TestNativeBasisRefreshAfterUnflushedRenameAndCompactStorage(t *testing.T) {
	owner, mgr := openStandaloneCommandWALDurableForBasisRefreshTest(t)

	const oldName = "rename_src"
	const newName = "rename_dst"
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: oldName,
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(oldName)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	for i := 0; i < 8; i++ {
		id := fmt.Sprintf("doc-%d", i)
		doc, _ := json.Marshal(map[string]any{"_id": id, "v": i})
		if _, err := col.InsertBatch([][]byte{[]byte(id)}, [][]byte{doc}); err != nil {
			t.Fatalf("InsertBatch %s: %v", id, err)
		}
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint #1: %v", err)
	}

	// Rename without an intervening checkpoint, then run CompactStorage.
	if err := mgr.RenameCollection(oldName, newName, false); err != nil {
		t.Fatalf("RenameCollection: %v", err)
	}
	if _, err := owner.CompactStorage(context.Background(), treedb.CompactStorageOptions{
		Mode: treedb.CompactStorageQuick,
	}); err != nil {
		t.Fatalf("CompactStorage after unflushed rename failed: %v", err)
	}

	renamed, err := mgr.OpenCollection(newName)
	if err != nil {
		t.Fatalf("OpenCollection(%q): %v", newName, err)
	}
	if _, err := renamed.InsertBatch(
		[][]byte{[]byte("doc-after")},
		[][]byte{[]byte(`{"_id":"doc-after","v":99}`)},
	); err != nil {
		t.Fatalf("InsertBatch after rename+CompactStorage: %v", err)
	}
	if raw, err := renamed.Get([]byte("doc-0")); err != nil || !bytes.Contains(raw, []byte(`"doc-0"`)) {
		t.Fatalf("Get doc-0 after rename+CompactStorage: raw=%q err=%v", raw, err)
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint #2: %v", err)
	}
}

// Regression test for Codex P1 finding on PR #7011:
// When skip-checkpoint CompactStorage packs leaf generations and moves the
// physical root of a collection with an unflushed RenameCollection pending,
// prepareNativeEnginePhysicalBasisRefresh must also rebind the pending catalog
// root descriptor under the new collection name so a subsequent Checkpoint()
// without any intervening writes to the renamed domain publishes the moved
// root (and survives close + reopen).
func TestNativeBasisRefreshAfterUnflushedRenameLeafPackAndCheckpointReopen(t *testing.T) {
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.MaxWALBytes = -1

	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open #1: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		t.Fatalf("NativeSemanticBackend #1: %v", err)
	}
	mgr := NewCollectionManager(backend)

	const oldName = "rename_pack_src"
	const newName = "rename_pack_dst"
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: oldName,
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
	}); err != nil {
		_ = mgr.Close()
		_ = owner.Close()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(oldName)
	if err != nil {
		_ = mgr.Close()
		_ = owner.Close()
		t.Fatalf("OpenCollection: %v", err)
	}
	// Populate and overwrite across checkpoints so exhaustive CompactStorage
	// packs leaf generations and moves the collection's primary physical root.
	const numDocs = 128
	for round := 0; round < 3; round++ {
		ids := make([][]byte, numDocs)
		docs := make([][]byte, numDocs)
		for i := 0; i < numDocs; i++ {
			id := fmt.Sprintf("doc-%04d", i)
			ids[i] = []byte(id)
			docs[i], _ = json.Marshal(map[string]any{
				"_id":     id,
				"round":   round,
				"payload": fmt.Sprintf("r%d-item-%04d-padding-for-leaf-pages", round, i),
			})
		}
		if round == 0 {
			if _, err := col.InsertBatch(ids, docs); err != nil {
				_ = mgr.Close()
				_ = owner.Close()
				t.Fatalf("InsertBatch round %d: %v", round, err)
			}
		} else {
			for i := 0; i < numDocs; i++ {
				if _, err := col.Replace(ids[i], docs[i]); err != nil {
					_ = mgr.Close()
					_ = owner.Close()
					t.Fatalf("Replace round %d doc %d: %v", round, i, err)
				}
			}
		}
		if err := owner.Checkpoint(); err != nil {
			_ = mgr.Close()
			_ = owner.Close()
			t.Fatalf("Checkpoint round %d: %v", round, err)
		}
	}

	// Rename without checkpointing, then run exhaustive CompactStorage to move
	// physical roots via leaf-generation packing.
	if err := mgr.RenameCollection(oldName, newName, false); err != nil {
		_ = mgr.Close()
		_ = owner.Close()
		t.Fatalf("RenameCollection: %v", err)
	}
	if _, err := owner.CompactStorage(context.Background(), treedb.CompactStorageOptions{
		Mode:          treedb.CompactStorageFull,
		LeafPackForce: true,
	}); err != nil {
		_ = mgr.Close()
		_ = owner.Close()
		t.Fatalf("CompactStorage(full, LeafPackForce) after unflushed rename: %v", err)
	}

	// Checkpoint WITHOUT any intervening writes to newName — must publish the
	// rebound post-pack physical root rather than the stale pre-pack root.
	if err := owner.Checkpoint(); err != nil {
		_ = mgr.Close()
		_ = owner.Close()
		t.Fatalf("Checkpoint after rename+CompactStorage (no intervening writes): %v", err)
	}
	if err := mgr.Close(); err != nil {
		_ = owner.Close()
		t.Fatalf("mgr.Close #1: %v", err)
	}
	if err := owner.Close(); err != nil {
		t.Fatalf("owner.Close #1: %v", err)
	}

	// Reopen and verify all renamed documents survive recovery cleanly.
	owner2, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open #2: %v", err)
	}
	defer func() {
		if err := owner2.Close(); err != nil {
			t.Errorf("owner2.Close: %v", err)
		}
	}()
	backend2, err := owner2.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend #2: %v", err)
	}
	mgr2 := NewCollectionManager(backend2)
	defer func() {
		if err := mgr2.Close(); err != nil {
			t.Errorf("mgr2.Close: %v", err)
		}
	}()
	reopened, err := mgr2.OpenCollection(newName)
	if err != nil {
		t.Fatalf("OpenCollection(%q) after reopen: %v", newName, err)
	}
	for _, id := range []string{"doc-0000", "doc-0063", "doc-0127"} {
		raw, err := reopened.Get([]byte(id))
		if err != nil {
			t.Fatalf("Get(%q) after reopen: %v", id, err)
		}
		if !bytes.Contains(raw, []byte(`"round":2`)) {
			t.Fatalf("Get(%q) after reopen = %q, want round:2", id, raw)
		}
	}
}
