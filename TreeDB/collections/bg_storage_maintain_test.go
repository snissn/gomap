package collections

import (
	"context"
	"testing"
)

func TestCollectionManagerAutoRegistersStorageMaintenanceHook(t *testing.T) {
	dir := t.TempDir()
	d, closeDB := openIndexBloatTestDB(t, "durable", dir)
	defer func() { _ = closeDB() }()

	mgr := NewCollectionManager(d)
	if mgr.storageMaintainUnregister == nil {
		t.Fatal("expected NewCollectionManager to auto-register storage maintenance hook on writable DB")
	}

	// Clean DB: running hooks should be an idempotent no-op.
	acted, err := d.RunStorageMaintenanceHooks(context.Background())
	if err != nil {
		t.Fatalf("RunStorageMaintenanceHooks clean: %v", err)
	}
	if acted {
		t.Fatal("expected clean CollectionManager hook to report acted=false")
	}

	// Closing the manager must unregister the hook cleanly.
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if mgr.storageMaintainUnregister != nil {
		t.Fatal("expected mgr.Close to clear storageMaintainUnregister")
	}
}
