package collections

import (
	"context"
	"fmt"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestCollectionManagerAutoRegistersStorageMaintenanceHook(t *testing.T) {
	dir := t.TempDir()
	d, closeDB := openIndexBloatTestDB(t, "durable", dir)
	defer func() { _ = closeDB() }()

	mgr := NewCollectionManager(d)
	if mgr.storageMaintainUnregister == nil {
		t.Fatal("expected NewCollectionManager to auto-register storage maintenance coordinator hook on writable DB")
	}

	// Clean DB: coordinator hook plan must report zero collection debt and
	// running it must report didWork=false (never unconditionally true).
	plan, err := d.PlanStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		t.Fatalf("PlanStorageMaintenanceCoordinatorHooks clean: %v", err)
	}
	if plan.HasPendingOverlays || plan.StructuralDebt || plan.ReclaimableBytes > 0 {
		t.Fatalf("expected clean CollectionManager coordinator plan to have no debt, got %+v", plan)
	}
	acted, err := d.RunStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks clean: %v", err)
	}
	if acted {
		t.Fatal("expected clean CollectionManager coordinator hook to report acted=false")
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

func TestCollectionManager_E2E_OpenBackendWithCachedLeafLog_HeldSnapshotAndReopen(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}

	mgr := NewCollectionManager(backend)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("OpenCollection: %v", err)
	}

	// Write documents and verify PublishedWriteBytes advances on backend commits.
	beforeBytes := backend.PublishedWriteBytes()
	for i := 0; i < 30; i++ {
		doc := []byte(fmt.Sprintf(`{"_id":"doc-%03d","payload":"%0256d"}`, i, i))
		if _, err := col.Insert([]byte(fmt.Sprintf("doc-%03d", i)), doc); err != nil {
			_ = mgr.Close()
			_ = cleanup()
			t.Fatalf("Insert %d: %v", i, err)
		}
	}
	if err := backend.Checkpoint(); err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("Checkpoint: %v", err)
	}
	if afterBytes := backend.PublishedWriteBytes(); afterBytes <= beforeBytes {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("expected PublishedWriteBytes to advance on OpenBackendWithCachedLeafLog commits (before=%d after=%d)", beforeBytes, afterBytes)
	}

	// Hold a snapshot across concurrent appends and coordinator maintenance.
	snap := backend.AcquireSnapshot()
	if snap == nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatal("AcquireSnapshot returned nil")
	}
	for i := 30; i < 40; i++ {
		doc := []byte(fmt.Sprintf(`{"_id":"doc-%03d","payload":"%0256d"}`, i, i))
		if _, err := col.Insert([]byte(fmt.Sprintf("doc-%03d", i)), doc); err != nil {
			_ = snap.Close()
			_ = mgr.Close()
			_ = cleanup()
			t.Fatalf("Insert while snapshot held %d: %v", i, err)
		}
	}
	if _, err := backend.RunStorageMaintenanceCoordinatorHooks(context.Background()); err != nil {
		_ = snap.Close()
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks under held snapshot: %v", err)
	}
	_ = snap.Close()

	// Second coordinator pass on settled DB must report acted=false (no 53r/53c spin).
	if err := backend.Checkpoint(); err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("Checkpoint 2: %v", err)
	}
	_, _ = backend.RunStorageMaintenanceCoordinatorHooks(context.Background())
	acted, err := backend.RunStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks idle: %v", err)
	}
	if acted {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatal("expected settled CollectionManager coordinator hook to report acted=false")
	}

	if err := mgr.Close(); err != nil {
		_ = cleanup()
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := cleanup(); err != nil {
		t.Fatalf("cleanup: %v", err)
	}

	// Reopen and verify all 40 documents survived cleanly.
	backend2, cleanup2, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("reopen OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup2() }()
	mgr2 := NewCollectionManager(backend2)
	defer func() { _ = mgr2.Close() }()
	col2, err := mgr2.OpenCollection("docs")
	if err != nil {
		t.Fatalf("reopen OpenCollection: %v", err)
	}
	for i := 0; i < 40; i++ {
		got, err := col2.Get([]byte(fmt.Sprintf("doc-%03d", i)))
		if err != nil || len(got) == 0 {
			t.Fatalf("reopen Get doc-%03d: len=%d err=%v", i, len(got), err)
		}
	}
}
