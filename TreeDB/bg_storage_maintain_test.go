package treedb

import (
	"bytes"
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	treedbdb "github.com/snissn/gomap/TreeDB/db"
)

func TestBackgroundStorageCompactionDefaultOnAndOptOut(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                           dir,
		BackgroundIndexVacuumInterval: -1,
	})
	if err != nil {
		t.Fatalf("Open default: %v", err)
	}
	if !db.bgStorageMaintain.Enabled() {
		_ = db.Close()
		t.Fatal("expected background storage compaction enabled by default for writable DB")
	}
	stats := db.Stats()
	if stats["treedb.bg_storage_compact.enabled"] != "true" {
		_ = db.Close()
		t.Fatalf("expected treedb.bg_storage_compact.enabled=true, got %q", stats["treedb.bg_storage_compact.enabled"])
	}
	if backendStats := db.backend.Stats(); backendStats["treedb.bg_storage_compact.enabled"] != "true" {
		_ = db.Close()
		t.Fatalf("expected backend treedb.bg_storage_compact.enabled=true, got %q", backendStats["treedb.bg_storage_compact.enabled"])
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close default: %v", err)
	}

	// Opt-out via negative interval.
	dbOff, err := Open(Options{
		Dir:                                 t.TempDir(),
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	})
	if err != nil {
		t.Fatalf("Open opt-out: %v", err)
	}
	defer func() { _ = dbOff.Close() }()
	if dbOff.bgStorageMaintain.Enabled() {
		t.Fatal("expected background storage compaction disabled when interval < 0")
	}
	if backendStats := dbOff.backend.Stats(); backendStats["treedb.bg_storage_compact.enabled"] != "false" {
		t.Fatalf("expected opt-out backend treedb.bg_storage_compact.enabled=false, got %q", backendStats["treedb.bg_storage_compact.enabled"])
	}

	// ReadOnly automatically disables background storage compaction.
	dbRO, err := Open(Options{
		Dir:      dir,
		ReadOnly: true,
	})
	if err != nil {
		t.Fatalf("Open ReadOnly: %v", err)
	}
	defer func() { _ = dbRO.Close() }()
	if dbRO.bgStorageMaintain.Enabled() {
		t.Fatal("expected background storage compaction disabled for ReadOnly DB")
	}
	if backendStats := dbRO.backend.Stats(); backendStats["treedb.bg_storage_compact.enabled"] != "false" {
		t.Fatalf("expected ReadOnly backend treedb.bg_storage_compact.enabled=false, got %q", backendStats["treedb.bg_storage_compact.enabled"])
	}

	// ProfileBenchUnsafe disables background storage compaction by default.
	benchOpts := OptionsForBenchmark(ProfileBenchUnsafe, t.TempDir())
	if benchOpts.BackgroundStorageCompactionInterval >= 0 {
		t.Fatalf("expected ProfileBenchUnsafe to set BackgroundStorageCompactionInterval < 0, got %v", benchOpts.BackgroundStorageCompactionInterval)
	}
}

func TestBackgroundStorageCompactionHookAndIdempotentCleanNoOp(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	// Settle any initial platform-dependent slack (e.g. Windows chunk_slack)
	// before asserting that an immediately following pass is an idempotent no-op.
	if _, err := db.RunBackgroundStorageCompactionOnce(context.Background()); err != nil {
		t.Fatalf("RunBackgroundStorageCompactionOnce settle: %v", err)
	}
	compacted, err := db.RunBackgroundStorageCompactionOnce(context.Background())
	if err != nil {
		t.Fatalf("RunBackgroundStorageCompactionOnce clean: %v", err)
	}
	if compacted {
		t.Fatal("expected clean DB to skip compaction")
	}

	// Register a higher-layer hook (mirroring CollectionManager) and verify
	// KickBackgroundStorageCompaction invokes it asynchronously.
	var hookCalls atomic.Int32
	unreg := db.backend.RegisterStorageMaintenanceHook("test-hook", func(ctx context.Context) (bool, error) {
		hookCalls.Add(1)
		return true, nil
	})
	defer unreg()

	db.KickBackgroundStorageCompaction()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if hookCalls.Load() > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if hookCalls.Load() == 0 {
		t.Fatal("expected KickBackgroundStorageCompaction to invoke registered storage maintenance hook")
	}
	stats := db.Stats()
	if stats["treedb.bg_storage_compact.compactions"] == "0" {
		t.Fatalf("expected compactions > 0 after hook acted, got %+v", stats)
	}

	// Unregistering stops future invocations.
	unreg()
	before := hookCalls.Load()
	if _, err := db.RunBackgroundStorageCompactionOnce(context.Background()); err != nil {
		t.Fatalf("RunBackgroundStorageCompactionOnce after unreg: %v", err)
	}
	if hookCalls.Load() != before {
		t.Fatalf("expected unregistered hook not to run again (before=%d after=%d)", before, hookCalls.Load())
	}
}

func TestBackgroundStorageCompactionCloseCancelsInFlightHook(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	started := make(chan struct{})
	canceled := make(chan struct{})
	unreg := db.backend.RegisterStorageMaintenanceHook("blocking-hook", func(ctx context.Context) (bool, error) {
		select {
		case <-started:
		default:
			close(started)
		}
		<-ctx.Done()
		select {
		case <-canceled:
		default:
			close(canceled)
		}
		return false, ctx.Err()
	})
	defer unreg()

	db.KickBackgroundStorageCompaction()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("blocking hook did not start in time")
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- db.Close()
	}()

	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not cancel in-flight background storage compaction hook")
	}
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close hung waiting on background storage compaction worker")
	}
}

func TestBackgroundStorageCompactionReclaimsCoreStorageDebt(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	// Create value-log churn across multiple checkpoints so CompactStoragePlan reports debt.
	val := bytes.Repeat([]byte("a"), 16*1024)
	for round := 0; round < 3; round++ {
		for i := 0; i < 40; i++ {
			k := []byte(fmt.Sprintf("k-%03d", i))
			if err := db.Set(k, val); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint %d: %v", round, err)
		}
	}
	for i := 0; i < 38; i++ {
		if err := db.Delete([]byte(fmt.Sprintf("k-%03d", i))); err != nil {
			t.Fatalf("Delete: %v", err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint delete: %v", err)
	}

	if _, err := db.RunBackgroundStorageCompactionOnce(context.Background()); err != nil {
		t.Fatalf("RunBackgroundStorageCompactionOnce: %v", err)
	}
	// Verify surviving keys remain intact after background compaction.
	for i := 38; i < 40; i++ {
		got, err := db.Get([]byte(fmt.Sprintf("k-%03d", i)))
		if err != nil || !bytes.Equal(got, val) {
			t.Fatalf("Get surviving key k-%03d: len=%d err=%v", i, len(got), err)
		}
	}
}

func TestCompactStorageDidWork(t *testing.T) {
	if compactStorageDidWork(CompactStorageStats{}) {
		t.Fatal("empty CompactStorageStats must not report work")
	}
	if compactStorageDidWork(CompactStorageStats{
		Phases: []CompactStoragePhaseStats{
			{Name: "value-log-rewrite", Status: CompactStoragePhaseStatusNotRequired},
			{Name: "index-vacuum", Status: CompactStoragePhaseStatusUnsupported},
		},
	}) {
		t.Fatal("unsupported/not-required phases must not report compaction work")
	}
	if !compactStorageDidWork(CompactStorageStats{
		Phases: []CompactStoragePhaseStats{
			{Name: "value-log-gc", Status: CompactStoragePhaseStatusSucceeded},
		},
	}) {
		t.Fatal("succeeded phase must report compaction work")
	}
	if !compactStorageDidWork(CompactStorageStats{ZeroByteValueLogFilesDeleted: 1}) {
		t.Fatal("deleted zero-byte value-log files must report compaction work")
	}
	if !compactStorageDidWork(CompactStorageStats{
		ValueLogGC: treedbdb.ValueLogGCStats{SegmentsDeleted: 1},
		Phases: []CompactStoragePhaseStats{
			{Name: "value-log-gc"},
			{Name: "index-vacuum", Status: CompactStoragePhaseStatusUnsupported},
		},
	}) {
		t.Fatal("value-log GC deleting segments must report compaction work even when index vacuum is unsupported")
	}
	if !compactStorageDidWork(CompactStorageStats{
		ValueLogRewrite: treedbdb.ValueLogRewriteStats{RecordsCopied: 4},
	}) {
		t.Fatal("value-log rewrite copying records must report compaction work")
	}
	if !compactStorageDidWork(CompactStorageStats{
		LeafGenerationGC: treedbdb.LeafGenerationGCStats{FilesDeleted: 1},
	}) {
		t.Fatal("leaf-generation GC deleting files must report compaction work")
	}
	if !compactStorageDidWork(CompactStorageStats{
		SystemMetadataGC: treedbdb.SystemMetadataGCStats{OpsCommitted: 1},
	}) {
		t.Fatal("system-metadata GC committing ops must report compaction work")
	}
	if compactStorageDidWork(CompactStorageStats{
		LeafGenerationPacks: []treedbdb.LeafGenerationPackRunOnceStats{
			{Ran: false, SkipReason: "below_threshold"},
		},
	}) {
		t.Fatal("skipped leaf-generation pack must not report compaction work")
	}
	if !compactStorageDidWork(CompactStorageStats{
		LeafGenerationPacks: []treedbdb.LeafGenerationPackRunOnceStats{
			{Ran: true},
		},
	}) {
		t.Fatal("executed leaf-generation pack must report compaction work")
	}
}
