package collections

import (
	"context"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestCollectionManagerAutoRegistersStorageMaintenanceHook(t *testing.T) {
	dir := t.TempDir()
	d, closeDB := openIndexBloatTestDB(t, "durable", dir)
	defer func() { _ = closeDB() }()

	mgr := NewCollectionManager(d)
	if mgr.storageMaintainUnregister == nil {
		t.Fatal("expected NewCollectionManager to auto-register storage maintenance hook on writable DB")
	}

	// Settle any initial platform-dependent slack (e.g. Windows chunk_slack)
	// before asserting that an immediately following pass is an idempotent no-op.
	if _, err := d.RunStorageMaintenanceHooks(context.Background()); err != nil {
		t.Fatalf("RunStorageMaintenanceHooks settle: %v", err)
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

func TestHasActionableCollectionMaintenanceDebt_IgnoresUnsupportedIndexVacuum(t *testing.T) {
	unsupportedOnly := CompactStorageStats{
		Storage: backenddb.CompactStorageStats{
			RemainingDebt: backenddb.CompactStorageDebt{
				IndexVacuumRequired: true,
				IndexVacuumReason:   "chunk_slack",
			},
			Phases: []backenddb.CompactStoragePhaseStats{{
				Name:     "index-vacuum",
				Required: true,
				Status:   backenddb.CompactStoragePhaseStatusUnsupported,
				Skipped:  true,
			}},
		},
	}
	if hasActionableCollectionMaintenanceDebt(unsupportedOnly) {
		t.Fatal("expected unsupported index-vacuum-only debt not to be actionable")
	}

	plannedVacuum := unsupportedOnly
	plannedVacuum.Storage.Phases = []backenddb.CompactStoragePhaseStats{{
		Name:     "index-vacuum",
		Required: true,
		Status:   backenddb.CompactStoragePhaseStatusPlanned,
	}}
	if !hasActionableCollectionMaintenanceDebt(plannedVacuum) {
		t.Fatal("expected planned index-vacuum debt to be actionable")
	}

	withOtherDebt := unsupportedOnly
	withOtherDebt.Storage.RemainingDebt.ValueLogGCSegments = 1
	if !hasActionableCollectionMaintenanceDebt(withOtherDebt) {
		t.Fatal("expected non-vacuum storage debt to remain actionable even when index-vacuum is unsupported")
	}
}
