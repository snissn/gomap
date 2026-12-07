package main

import (
	"context"
	"runtime"
	"strings"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestParseConfigTreeDBOpenModeValidation(t *testing.T) {
	t.Run("default legacy", func(t *testing.T) {
		cfg, err := parseConfig([]string{"-target", "treedb"})
		if err != nil {
			t.Fatalf("parseConfig default: %v", err)
		}
		if cfg.TreeDBOpenMode != treeDBOpenModeLegacy {
			t.Fatalf("TreeDBOpenMode=%q, want %q", cfg.TreeDBOpenMode, treeDBOpenModeLegacy)
		}
	})

	t.Run("standalone with COW production profiles", func(t *testing.T) {
		for _, prof := range []treedb.Profile{treedb.ProfileCommandWALRelaxed, treedb.ProfileCommandWALDurable, treedb.ProfileNoWALFast} {
			cfg, err := parseConfig([]string{
				"-target", "treedb",
				"-treedb-open-mode", "standalone",
				"-treedb-profile", string(prof),
				"-treedb-document-format", "bson",
			})
			if err != nil {
				t.Fatalf("parseConfig(standalone, %s): %v", prof, err)
			}
			if cfg.TreeDBOpenMode != treeDBOpenModeStandalone {
				t.Fatalf("TreeDBOpenMode=%q, want standalone", cfg.TreeDBOpenMode)
			}
		}
	})

	t.Run("reject invalid open mode", func(t *testing.T) {
		if _, err := parseConfig([]string{"-target", "treedb", "-treedb-open-mode", "bogus"}); err == nil {
			t.Fatal("expected error for unknown -treedb-open-mode")
		}
	})

	t.Run("reject standalone with bench_unsafe", func(t *testing.T) {
		_, err := parseConfig([]string{"-target", "treedb", "-treedb-open-mode", "standalone", "-treedb-profile", "bench_unsafe"})
		if err == nil || !strings.Contains(err.Error(), "COW production") {
			t.Fatalf("expected bench_unsafe rejection for standalone, got %v", err)
		}
	})

	t.Run("reject standalone with route-mode production", func(t *testing.T) {
		_, err := parseConfig([]string{
			"-target", "treedb",
			"-treedb-open-mode", "standalone",
			"-treedb-profile", "command_wal_relaxed",
			"-route-mode", "production",
		})
		if err == nil || !strings.Contains(err.Error(), "route-mode production") {
			t.Fatalf("expected route-mode production rejection for standalone, got %v", err)
		}
	})
	t.Run("accept standalone with explicit maintenance full", func(t *testing.T) {
		for _, prof := range []treedb.Profile{treedb.ProfileCommandWALRelaxed, treedb.ProfileCommandWALDurable, treedb.ProfileNoWALFast} {
			cfg, err := parseConfig([]string{
				"-target", "treedb",
				"-treedb-open-mode", "standalone",
				"-treedb-profile", string(prof),
				"-treedb-maintenance", "full",
			})
			if err != nil {
				t.Fatalf("parseConfig(standalone, %s, full): %v", prof, err)
			}
			if cfg.TreeDBMaintenance != treeDBMaintenanceFull {
				t.Fatalf("TreeDBMaintenance(%s)=%q, want %q", prof, cfg.TreeDBMaintenance, treeDBMaintenanceFull)
			}
		}
	})
}

func TestStandaloneBackendOptionsWiring(t *testing.T) {
	wantLimits := treedb.StandaloneCOWMemtableLimits()
	cases := []struct {
		profile             treedb.Profile
		format              collections.DocumentFormat
		wantSystemPagerLeaf bool
		wantRelaxedWAL      bool
	}{
		{profile: treedb.ProfileCommandWALRelaxed, format: collections.DocumentFormatBSON, wantSystemPagerLeaf: true, wantRelaxedWAL: true},
		{profile: treedb.ProfileNoWALFast, format: collections.DocumentFormatBSON, wantSystemPagerLeaf: true, wantRelaxedWAL: false},
		{profile: treedb.ProfileCommandWALDurable, format: collections.DocumentFormatBSON, wantSystemPagerLeaf: false, wantRelaxedWAL: false},
		{profile: treedb.ProfileCommandWALRelaxed, format: collections.DocumentFormatJSON, wantSystemPagerLeaf: true, wantRelaxedWAL: true},
		{profile: treedb.ProfileNoWALFast, format: collections.DocumentFormatJSON, wantSystemPagerLeaf: true, wantRelaxedWAL: false},
		{profile: treedb.ProfileCommandWALDurable, format: collections.DocumentFormatJSON, wantSystemPagerLeaf: false, wantRelaxedWAL: false},
		{profile: treedb.ProfileCommandWALRelaxed, format: collections.DocumentFormatTemplateV1, wantSystemPagerLeaf: true, wantRelaxedWAL: true},
		{profile: treedb.ProfileNoWALFast, format: collections.DocumentFormatTemplateV1, wantSystemPagerLeaf: true, wantRelaxedWAL: false},
		{profile: treedb.ProfileCommandWALDurable, format: collections.DocumentFormatTemplateV1, wantSystemPagerLeaf: false, wantRelaxedWAL: false},
	}
	for _, tc := range cases {
		cfg := config{
			TreeDBProfile:        tc.profile,
			TreeDBDocumentFormat: tc.format,
		}
		opts := standaloneBackendOptions(cfg, t.TempDir())
		if opts.COWMemtableLimits != wantLimits {
			t.Fatalf("%s/%s COWMemtableLimits=%+v, want %+v", tc.profile, tc.format, opts.COWMemtableLimits, wantLimits)
		}
		if opts.FreshSystemPagerLeaves != tc.wantSystemPagerLeaf {
			t.Fatalf("%s/%s FreshSystemPagerLeaves=%v, want %v", tc.profile, tc.format, opts.FreshSystemPagerLeaves, tc.wantSystemPagerLeaf)
		}
		if opts.FreshRelaxedStandaloneWALStream != tc.wantRelaxedWAL {
			t.Fatalf("%s/%s FreshRelaxedStandaloneWALStream=%v, want %v", tc.profile, tc.format, opts.FreshRelaxedStandaloneWALStream, tc.wantRelaxedWAL)
		}
	}
}

func TestRunBenchmarkStandaloneOpenModeSmoke(t *testing.T) {
	cases := []struct {
		name        string
		clientMode  string
		profile     string
		maintenance string
		updates     string
		linuxOnly   bool
	}{
		{name: "direct_relaxed_checkpoint", clientMode: clientModeDirect, profile: string(treedb.ProfileCommandWALRelaxed), maintenance: treeDBMaintenanceCheckpoint, updates: "8"},
		{name: "driver_relaxed_checkpoint", clientMode: clientModeDriverCommandRaw, profile: string(treedb.ProfileCommandWALRelaxed), maintenance: treeDBMaintenanceCheckpoint, updates: "8"},
		{name: "direct_nowal_checkpoint", clientMode: clientModeDirect, profile: string(treedb.ProfileNoWALFast), maintenance: treeDBMaintenanceCheckpoint, updates: "8"},
		{name: "direct_relaxed_full", clientMode: clientModeDirect, profile: string(treedb.ProfileCommandWALRelaxed), maintenance: treeDBMaintenanceFull, updates: "0"},
		{name: "direct_nowal_full", clientMode: clientModeDirect, profile: string(treedb.ProfileNoWALFast), maintenance: treeDBMaintenanceFull, updates: "0"},
		{name: "direct_relaxed_full_with_updates", clientMode: clientModeDirect, profile: string(treedb.ProfileCommandWALRelaxed), maintenance: treeDBMaintenanceFull, updates: "8", linuxOnly: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.linuxOnly && runtime.GOOS != "linux" {
				t.Skip("partially-live leaf generation pack promotion requires Linux renameat2(RENAME_NOREPLACE)")
			}
			cfg, err := parseConfig([]string{
				"-target", "treedb",
				"-treedb-open-mode", "standalone",
				"-treedb-profile", tc.profile,
				"-treedb-document-format", "bson",
				"-client-mode", tc.clientMode,
				"-documents", "64",
				"-batch-size", "32",
				"-insert-producers", "2",
				"-secondary-indexes", "2",
				"-range-index",
				"-reads", "16",
				"-range-reads", "8",
				"-updates", tc.updates,
				"-treedb-maintenance", tc.maintenance,
				"-treedb-read-state", "settled",
				"-timeout", "60s",
			})
			if err != nil {
				t.Fatalf("parseConfig: %v", err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()

			target, err := openTarget(ctx, cfg)
			if err != nil {
				t.Fatalf("openTarget(standalone, %s): %v", tc.name, err)
			}
			defer func() {
				closeCtx, closeCancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer closeCancel()
				if err := closeBenchTarget(closeCtx, target); err != nil {
					t.Errorf("closeBenchTarget: %v", err)
				}
			}()
			if target.owner == nil {
				t.Fatal("expected non-nil target.owner in standalone mode")
			}

			result, err := runBenchmark(ctx, cfg, target, nil)
			if err != nil {
				t.Fatalf("runBenchmark(standalone, %s): %v", tc.name, err)
			}
			if result.TreeDBOpenMode != treeDBOpenModeStandalone {
				t.Fatalf("result.TreeDBOpenMode=%q, want standalone", result.TreeDBOpenMode)
			}
			if result.TreeDBDocumentFormat != string(collections.DocumentFormatBSON) {
				t.Fatalf("result.TreeDBDocumentFormat=%q, want bson", result.TreeDBDocumentFormat)
			}
			if got := result.TreeDBStatsAfterLoad["treedb.cache.memtable_mode"]; got != "cow_btree" {
				t.Fatalf("TreeDBStatsAfterLoad[treedb.cache.memtable_mode]=%q, want cow_btree (stats=%v)", got, result.TreeDBStatsAfterLoad)
			}
			minPhases := 4
			if tc.updates == "0" {
				minPhases = 3
			}
			if len(result.Phases) < minPhases {
				t.Fatalf("expected >= %d phases, got %d", minPhases, len(result.Phases))
			}
			if tc.maintenance == treeDBMaintenanceFull {
				var sawCompact, sawOffline bool
				for _, step := range result.TreeDBMaintenance {
					switch step.Name {
					case "compact_storage":
						sawCompact = true
					case "index_vacuum_offline":
						sawOffline = true
					}
				}
				if !sawCompact || !sawOffline {
					t.Fatalf("expected compact_storage and index_vacuum_offline maintenance steps, got %+v", result.TreeDBMaintenance)
				}
				if len(result.TreeDBStatsFinal) == 0 {
					t.Fatal("expected non-empty TreeDBStatsFinal after standalone full maintenance")
				}
			}
		})
	}
}

func TestStandaloneLoadForegroundAndSettledSymmetry(t *testing.T) {
	runCase := func(t *testing.T, phaseCheckpoint bool) *benchmarkResult {
		t.Helper()
		args := []string{
			"-target", "treedb",
			"-treedb-open-mode", "standalone",
			"-treedb-profile", string(treedb.ProfileCommandWALRelaxed),
			"-treedb-document-format", "bson",
			"-client-mode", clientModeDirect,
			"-documents", "64",
			"-batch-size", "32",
			"-reads", "8",
			"-updates", "8",
			"-treedb-maintenance", treeDBMaintenanceCheckpoint,
			"-treedb-read-state", "settled",
			"-timeout", "60s",
		}
		if phaseCheckpoint {
			args = append(args, "-treedb-phase-checkpoint")
		}
		cfg, err := parseConfig(args)
		if err != nil {
			t.Fatalf("parseConfig: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()

		target, err := openTarget(ctx, cfg)
		if err != nil {
			t.Fatalf("openTarget: %v", err)
		}
		defer func() {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer closeCancel()
			if err := closeBenchTarget(closeCtx, target); err != nil {
				t.Errorf("closeBenchTarget: %v", err)
			}
		}()

		result, err := runBenchmark(ctx, cfg, target, nil)
		if err != nil {
			t.Fatalf("runBenchmark: %v", err)
		}
		return result
	}

	phaseByName := func(res *benchmarkResult, name string) (phaseResult, bool) {
		for _, p := range res.Phases {
			if p.Name == name {
				return p, true
			}
		}
		return phaseResult{}, false
	}

	t.Run("default_foreground", func(t *testing.T) {
		res := runCase(t, false)
		if res.TreeDBDiskAfterLoad == nil {
			t.Fatal("expected non-nil TreeDBDiskAfterLoad")
		}
		load, ok := phaseByName(res, "load_insert_many")
		if !ok {
			t.Fatal("missing load_insert_many phase")
		}
		if got := load.TreeDBMetrics["settled_drain_included"]; got != 0 {
			t.Fatalf("load settled_drain_included=%v, want 0", got)
		}
		if load.SettledCheckpointMillis < 0 {
			t.Fatalf("load SettledCheckpointMillis=%v, want >= 0", load.SettledCheckpointMillis)
		}
		if load.SettledDurationMillis < load.DurationMillis {
			t.Fatalf("load SettledDurationMillis=%v < DurationMillis=%v", load.SettledDurationMillis, load.DurationMillis)
		}
		if load.SettledOpsPerSecond <= 0 || load.SettledOpsPerSecond > load.OpsPerSecond {
			t.Fatalf("load SettledOpsPerSecond=%v, OpsPerSecond=%v", load.SettledOpsPerSecond, load.OpsPerSecond)
		}

		for _, phaseName := range []string{"id_find_one", "id_update_set"} {
			p, ok := phaseByName(res, phaseName)
			if !ok {
				t.Fatalf("missing %s phase", phaseName)
			}
			if got := p.TreeDBMetrics["settled_drain_included"]; got == 1 {
				t.Fatalf("%s unexpectedly had settled_drain_included=1", phaseName)
			}
		}
	})

	t.Run("explicit_phase_checkpoint", func(t *testing.T) {
		res := runCase(t, true)
		load, ok := phaseByName(res, "load_insert_many")
		if !ok {
			t.Fatal("missing load_insert_many phase")
		}
		if got := load.TreeDBMetrics["settled_drain_included"]; got != 1 {
			t.Fatalf("load settled_drain_included=%v, want 1", got)
		}
		if load.SettledOpsPerSecond != load.OpsPerSecond {
			t.Fatalf("load SettledOpsPerSecond=%v, want %v", load.SettledOpsPerSecond, load.OpsPerSecond)
		}
		upd, ok := phaseByName(res, "id_update_set")
		if !ok {
			t.Fatal("missing id_update_set phase")
		}
		if got := upd.TreeDBMetrics["settled_drain_included"]; got != 1 {
			t.Fatalf("id_update_set settled_drain_included=%v, want 1", got)
		}
	})
}

func TestMongoSettleAfterLoadRecordsFsyncMetrics(t *testing.T) {
	orig := runMongoCommandDecode
	t.Cleanup(func() { runMongoCommandDecode = orig })

	called := false
	runMongoCommandDecode = func(_ context.Context, db *mongo.Database, command bson.D, _ any) error {
		called = true
		if db == nil || db.Name() != "admin" {
			t.Fatalf("expected admin database, got %v", db)
		}
		if len(command) != 1 || command[0].Key != "fsync" || command[0].Value != 1 {
			t.Fatalf("unexpected command: %v", command)
		}
		time.Sleep(2 * time.Millisecond)
		return nil
	}

	client, err := mongo.Connect(options.Client().ApplyURI("mongodb://127.0.0.1:27017"))
	if err != nil {
		t.Fatalf("mongo.Connect: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Disconnect(context.Background())
	})

	target := &benchTarget{client: client}
	cfg := config{Target: "mongo", MongoSettleAfterLoad: true}
	loadPhase := phaseResult{
		Name:           "load_insert_many",
		Operations:     1000,
		DurationMillis: 10,
		OpsPerSecond:   100000,
	}

	if err := settleLoadPhaseAfterRun(context.Background(), cfg, target, &loadPhase, false); err != nil {
		t.Fatalf("settleLoadPhaseAfterRun: %v", err)
	}
	if !called {
		t.Fatal("expected runMongoCommandDecode to be called for fsync:1")
	}
	if loadPhase.OpsPerSecond != 100000 {
		t.Fatalf("OpsPerSecond=%v, want unchanged 100000", loadPhase.OpsPerSecond)
	}
	if loadPhase.SettledCheckpointMillis <= 0 {
		t.Fatalf("SettledCheckpointMillis=%v, want > 0", loadPhase.SettledCheckpointMillis)
	}
	if loadPhase.SettledDurationMillis <= loadPhase.DurationMillis {
		t.Fatalf("SettledDurationMillis=%v, want > %v", loadPhase.SettledDurationMillis, loadPhase.DurationMillis)
	}
	if loadPhase.SettledOpsPerSecond <= 0 || loadPhase.SettledOpsPerSecond >= loadPhase.OpsPerSecond {
		t.Fatalf("SettledOpsPerSecond=%v, want in (0, %v)", loadPhase.SettledOpsPerSecond, loadPhase.OpsPerSecond)
	}
}

func TestZeroOperationPhaseSkipsTreeDBDrain(t *testing.T) {
	target := &benchTarget{}
	res, err := runTreeDBProfiledPhaseWithDrain(target, nil, "id_find_one", true, func() (phaseResult, error) {
		return phaseResult{Name: "id_find_one", Operations: 0}, nil
	})
	if err != nil {
		t.Fatalf("runTreeDBProfiledPhaseWithDrain: %v", err)
	}
	if _, ok := res.TreeDBMetrics["settled_drain_included"]; ok {
		t.Fatalf("zero-op phase should not set settled_drain_included, got %v", res.TreeDBMetrics)
	}
}
