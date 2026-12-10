package main

import (
	"context"
	"math"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/snissn/gomap/kvstore"
)

func memReportWriteSampleKeys(t *testing.T, db kvstore.DB, n int) {
	t.Helper()
	val := []byte(strings.Repeat("v", 128))
	for i := 0; i < n; i++ {
		k := []byte("memreport-key-" + strings.Repeat("0", 4) + string(rune('a'+(i%26))) + "-" + string(rune('0'+(i/26)%10)) + string(rune('0'+i%10)))
		if err := db.Set(k, val); err != nil {
			t.Fatalf("set %d on %s: %v", i, db.Name(), err)
		}
	}
}

func TestMemReport_CompactorDispatch(t *testing.T) {
	engines := []struct {
		name    string
		factory func(string) (kvstore.DB, error)
	}{
		{name: "treedb", factory: NewTreeDB},
		{name: "pebble", factory: NewPebble},
		{name: "leveldb", factory: NewLevelDB},
	}
	if yogaFactory, err := GetDBFactory("yogadb"); err == nil {
		engines = append(engines, struct {
			name    string
			factory func(string) (kvstore.DB, error)
		}{name: "yogadb", factory: yogaFactory})
	}

	for _, tc := range engines {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			db, err := tc.factory(dir)
			if err != nil {
				t.Fatalf("open %s: %v", tc.name, err)
			}
			defer func() {
				if err := db.Close(); err != nil {
					t.Errorf("close %s: %v", tc.name, err)
				}
			}()

			compactor, ok := db.(kvstore.Compactor)
			if !ok {
				t.Fatalf("%s (%T) does not implement kvstore.Compactor", tc.name, db)
			}
			memReportWriteSampleKeys(t, db, 64)
			if err := compactor.CompactStorage(context.Background()); err != nil {
				t.Fatalf("CompactStorage on %s: %v", tc.name, err)
			}
		})
	}
}

func TestMemReport_ParseProcStatusKB(t *testing.T) {
	sample := []byte("Name:\tunified-bench\nVmPeak:\t  512000 kB\nVmHWM:\t   98304 kB\nVmRSS:\t   65536 kB\nThreads:\t8\n")

	rss, ok, err := parseProcStatusKB(sample, "VmRSS:")
	if err != nil || !ok {
		t.Fatalf("parseProcStatusKB VmRSS: ok=%v err=%v", ok, err)
	}
	if want := uint64(65536) * 1024; rss != want {
		t.Fatalf("VmRSS = %d, want %d", rss, want)
	}

	hwm, ok, err := parseProcStatusKB(sample, "VmHWM:")
	if err != nil || !ok {
		t.Fatalf("parseProcStatusKB VmHWM: ok=%v err=%v", ok, err)
	}
	if want := uint64(98304) * 1024; hwm != want {
		t.Fatalf("VmHWM = %d, want %d", hwm, want)
	}

	if _, ok, err := parseProcStatusKB(sample, "VmMissing:"); err == nil || ok {
		t.Fatalf("expected error for missing field, got ok=%v err=%v", ok, err)
	}

	if _, ok, err := parseProcStatusKB([]byte("VmRSS:\n"), "VmRSS:"); err == nil || ok {
		t.Fatalf("expected error for malformed line, got ok=%v err=%v", ok, err)
	}
}

func TestMemReport_PeakRSSPlatformSupport(t *testing.T) {
	peak, ok, err := peakRSSBytes()
	switch runtime.GOOS {
	case "linux", "darwin":
		if err != nil {
			t.Fatalf("peakRSSBytes on %s: %v", runtime.GOOS, err)
		}
		if !ok || peak == 0 {
			t.Fatalf("peakRSSBytes on %s = (%d, %v), want positive bytes", runtime.GOOS, peak, ok)
		}
	default:
		if err != nil || ok || peak != 0 {
			t.Fatalf("peakRSSBytes on %s = (%d, %v, %v), want (0, false, nil)", runtime.GOOS, peak, ok, err)
		}
	}
}

func TestMemReport_ComputeTestAllocMetrics(t *testing.T) {
	before := runtime.MemStats{TotalAlloc: 1000, Mallocs: 10}
	after := runtime.MemStats{TotalAlloc: 5000, Mallocs: 30}

	got := computeTestAllocMetrics(before, after, 100)
	if got.TotalAllocBytes != 4000 || got.Mallocs != 20 || got.Ops != 100 {
		t.Fatalf("unexpected raw deltas: %+v", got)
	}
	if got.BytesPerOp != 40.0 || got.AllocsPerOp != 0.2 {
		t.Fatalf("unexpected per-op metrics: B/op=%v allocs/op=%v", got.BytesPerOp, got.AllocsPerOp)
	}

	zeroOps := computeTestAllocMetrics(before, after, 0)
	if zeroOps.BytesPerOp != 0 || zeroOps.AllocsPerOp != 0 {
		t.Fatalf("expected zero per-op metrics when ops=0, got %+v", zeroOps)
	}
}

func TestMemReport_BuildIsolatedChildArgs(t *testing.T) {
	parent := []string{
		"-dbs", "treedb,pebble",
		"-exclude-dbs=leveldb",
		"-keys", "50000",
		"-seed", "0",
		"-profile", "fast",
		"-isolate-db-processes",
		"-compact-after-run",
		"-progress=true",
		"-format", "markdown",
		"-test", "batch_write,random_read",
	}

	got := buildIsolatedChildArgs(parent, "pebble", "/tmp/pebble.json", 20000, 987654321)
	want := []string{
		"-profile", "fast",
		"-compact-after-run",
		"-test", "batch_write,random_read",
		"-dbs=pebble",
		"-keys=20000",
		"-seed=987654321",
		"-isolate-db-processes=false",
		"-progress=false",
		"-isolated-result-json=/tmp/pebble.json",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("buildIsolatedChildArgs mismatch:\n got: %#v\nwant: %#v", got, want)
	}
}

func TestMemReport_TestFixturePreMaterializationPredicates(t *testing.T) {
	wantPool := []string{
		"sequential_write",
		"random_write",
		"batch_write",
		"batch_write_steady",
		"batch_random",
		"batch_small_seq",
		"update_fork_choice",
		"dataset_update_fork_choice",
	}
	for _, name := range wantPool {
		if !testUsesWriteValuePool(name) {
			t.Fatalf("testUsesWriteValuePool(%q) = false, want true", name)
		}
	}
	for _, name := range []string{"random_write_parallel", "random_read", "full_scan", "prefix_scan", "dataset_write_random"} {
		if testUsesWriteValuePool(name) {
			t.Fatalf("testUsesWriteValuePool(%q) = true, want false", name)
		}
	}

	for _, name := range []string{"dataset_write_random", "dataset_write_sorted", "dataset_read_random"} {
		if !testUsesWriteDatasets(name) {
			t.Fatalf("testUsesWriteDatasets(%q) = false, want true", name)
		}
	}
	for _, name := range []string{"random_write_parallel", "batch_write", "dataset_update_fork_choice", "random_read"} {
		if testUsesWriteDatasets(name) {
			t.Fatalf("testUsesWriteDatasets(%q) = true, want false", name)
		}
	}
}

func TestMemReport_EstimateTestOpCountParallelReads(t *testing.T) {
	cfg := BenchConfig{Keys: 5000, ReadWorkers: 4}
	for _, testName := range []string{"random_read_parallel", "random_read_parallel_acquire_snapshot"} {
		if got := estimateTestOpCount(testName, cfg, 100000, 0, nil, "TreeDB"); got != 20000 {
			t.Fatalf("estimateTestOpCount(%s, workers=4) = %d, want 20000", testName, got)
		}
	}
}

func TestMemReport_EstimateTestOpCountForkChoiceCap(t *testing.T) {
	cappedCfg := BenchConfig{Keys: 50_000, BatchSize: 1}
	uncappedCfg := BenchConfig{Keys: 50_000, BatchSize: 100}
	for _, testName := range []string{"update_fork_choice", "dataset_update_fork_choice"} {
		if got := estimateTestOpCount(testName, cappedCfg, 10_000, 0, nil, "TreeDB"); got != 20_000 {
			t.Fatalf("estimateTestOpCount(%s, batchsize=1) = %d, want 20000", testName, got)
		}
		if got := estimateTestOpCount(testName, uncappedCfg, 10_000, 0, nil, "TreeDB"); got != 50_000 {
			t.Fatalf("estimateTestOpCount(%s, batchsize=100) = %d, want 50000", testName, got)
		}
	}
}

func TestMemReport_ValidateIsolateDBProcessesConfig(t *testing.T) {
	if err := validateIsolateDBProcessesConfig(BenchConfig{IsolateDBProcesses: true}, "", ""); err != nil {
		t.Fatalf("expected isolated mode without suite/global profiles to be valid, got: %v", err)
	}
	if err := validateIsolateDBProcessesConfig(BenchConfig{IsolateDBProcesses: false, BlockProfile: "block.pprof"}, "/tmp/prof", "churn"); err != nil {
		t.Fatalf("expected non-isolated mode with suite/profiles to be valid, got: %v", err)
	}

	cases := []struct {
		name       string
		cfg        BenchConfig
		profileDir string
		suite      string
		wantSubstr string
	}{
		{name: "suite", cfg: BenchConfig{IsolateDBProcesses: true}, suite: "churn", wantSubstr: "-suite"},
		{name: "profile_dir", cfg: BenchConfig{IsolateDBProcesses: true}, profileDir: "/tmp/prof", wantSubstr: "-profile-dir"},
		{name: "blockprofile", cfg: BenchConfig{IsolateDBProcesses: true, BlockProfile: "block.pprof"}, wantSubstr: "-blockprofile"},
		{name: "mutexprofile", cfg: BenchConfig{IsolateDBProcesses: true, MutexProfile: "mutex.pprof"}, wantSubstr: "-mutexprofile"},
		{name: "trace", cfg: BenchConfig{IsolateDBProcesses: true, TraceProfile: "trace.out"}, wantSubstr: "-trace"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateIsolateDBProcessesConfig(tc.cfg, tc.profileDir, tc.suite)
			if err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
			if !strings.Contains(err.Error(), tc.wantSubstr) {
				t.Fatalf("error %q missing expected flag %q", err.Error(), tc.wantSubstr)
			}
		})
	}
}

func TestMemReport_IsolatedJSONRoundTripAndMerge(t *testing.T) {
	dir := t.TempDir()
	pathA := filepath.Join(dir, "treedb.json")
	pathB := filepath.Join(dir, "pebble.json")

	runA := BenchRun{
		Config: BenchConfig{Keys: 1000, CompactAfterRun: true},
		Instances: []*DBInstance{
			{Name: "treedb", Wrapper: &stubBenchDB{name: "TreeDB"}, Dir: "/tmp/t"},
		},
		TestOrder:    []string{"batch_write", "random_read"},
		DisplayNames: map[string]string{"batch_write": "Batch Write", "random_read": "Random Read"},
		Results: map[string]map[string]float64{
			"batch_write": {"TreeDB": 120000},
			"random_read": {"TreeDB": 250000},
		},
		DiskUsage: map[string]dirDiskUsage{
			"TreeDB": {TotalBytes: 2 << 20, TotalFiles: 5},
		},
		CompactionReport: map[string]dbCompactionReport{
			"TreeDB": {Supported: true, BeforeBytes: 4 << 20, AfterBytes: 2 << 20, CompactMs: 12.5},
		},
		MemoryUsage: map[string]dbMemoryReport{
			"TreeDB": {HeapAllocBytes: 10 << 20, HeapInuseBytes: 16 << 20, LiveRSSBytes: 32 << 20, LiveRSSValid: true, PeakRSSBytes: 48 << 20, PeakRSSValid: true, Isolated: true},
		},
		TestAllocs: map[string]map[string]testAllocMetrics{
			"batch_write": {"TreeDB": {TotalAllocBytes: 100000, Mallocs: 1000, Ops: 1000, BytesPerOp: 100, AllocsPerOp: 1.0}},
			"random_read": {"TreeDB": {TotalAllocBytes: 64000, Mallocs: 500, Ops: 1000, BytesPerOp: 64, AllocsPerOp: 0.5}},
		},
	}

	runB := BenchRun{
		Config: BenchConfig{Keys: 1000, CompactAfterRun: true},
		Instances: []*DBInstance{
			{Name: "pebble", Wrapper: &stubBenchDB{name: "Pebble"}, Dir: "/tmp/p"},
		},
		TestOrder:    []string{"batch_write", "random_read"},
		DisplayNames: map[string]string{"batch_write": "Batch Write", "random_read": "Random Read"},
		Results: map[string]map[string]float64{
			"batch_write": {"Pebble": 95000},
			"random_read": {"Pebble": math.NaN()},
		},
		DiskUsage: map[string]dirDiskUsage{
			"Pebble": {TotalBytes: 3 << 20, TotalFiles: 4},
		},
		CompactionReport: map[string]dbCompactionReport{
			"Pebble": {Supported: true, BeforeBytes: 5 << 20, AfterBytes: 3 << 20, CompactMs: 9.2},
		},
		MemoryUsage: map[string]dbMemoryReport{
			"Pebble": {HeapAllocBytes: 12 << 20, HeapInuseBytes: 18 << 20, PeakRSSBytes: 40 << 20, PeakRSSValid: true, Isolated: true},
		},
		TestAllocs: map[string]map[string]testAllocMetrics{
			"batch_write": {"Pebble": {TotalAllocBytes: 200000, Mallocs: 2000, Ops: 1000, BytesPerOp: 200, AllocsPerOp: 2.0}},
		},
	}

	if err := writeIsolatedBenchRunJSON(pathA, runA); err != nil {
		t.Fatalf("write runA: %v", err)
	}
	if err := writeIsolatedBenchRunJSON(pathB, runB); err != nil {
		t.Fatalf("write runB: %v", err)
	}

	pA, err := readIsolatedBenchRunJSON(pathA)
	if err != nil {
		t.Fatalf("read runA: %v", err)
	}
	pB, err := readIsolatedBenchRunJSON(pathB)
	if err != nil {
		t.Fatalf("read runB: %v", err)
	}

	merged := mergeIsolatedBenchRuns(BenchConfig{Keys: 1000, CompactAfterRun: true}, []isolatedBenchRunPayload{pA, pB})
	if len(merged.Instances) != 2 {
		t.Fatalf("merged instances = %d, want 2", len(merged.Instances))
	}
	if merged.Results["batch_write"]["TreeDB"] != 120000 || merged.Results["batch_write"]["Pebble"] != 95000 {
		t.Fatalf("unexpected merged batch_write results: %+v", merged.Results["batch_write"])
	}
	if !math.IsNaN(merged.Results["random_read"]["Pebble"]) {
		t.Fatalf("expected Pebble random_read to preserve NaN, got %v", merged.Results["random_read"]["Pebble"])
	}
	if len(merged.CompactionReport) != 2 || len(merged.MemoryUsage) != 2 {
		t.Fatalf("expected 2 compaction & memory reports, got compact=%d mem=%d", len(merged.CompactionReport), len(merged.MemoryUsage))
	}
	if merged.TestAllocs["batch_write"]["Pebble"].BytesPerOp != 200 {
		t.Fatalf("unexpected merged Pebble B/op: %+v", merged.TestAllocs["batch_write"]["Pebble"])
	}

	md := renderMarkdownSingle(merged)
	for _, section := range []string{
		"## Compaction & Disk Summary",
		"## Memory Usage Summary",
		"## Per-Test Allocations (B/op, allocs/op)",
	} {
		if !strings.Contains(md, section) {
			t.Fatalf("markdown output missing section %q:\n%s", section, md)
		}
	}
}

func TestMemReport_RunBenchmarkPopulatesTelemetryAndCompaction(t *testing.T) {
	cfg := BenchConfig{
		Keys:            200,
		ValueSize:       64,
		BatchSize:       100,
		ReadWorkers:     1,
		RangeQueries:    10,
		RangeSpan:       10,
		ValuePattern:    "zero",
		DBsArg:          "pebble",
		TestsArg:        "batch_write,random_read",
		SeedUsed:        1,
		CompactAfterRun: true,
	}
	run, err := runBenchmark(cfg)
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if rep, ok := run.CompactionReport["Pebble"]; !ok || !rep.Supported || rep.BeforeBytes == 0 || rep.AfterBytes == 0 {
		t.Fatalf("unexpected Pebble CompactionReport: ok=%v rep=%+v", ok, rep)
	}
	if mem, ok := run.MemoryUsage["Pebble"]; !ok || mem.HeapAllocBytes == 0 || !mem.Isolated {
		t.Fatalf("unexpected Pebble MemoryUsage: ok=%v mem=%+v", ok, mem)
	}
	if alloc, ok := run.TestAllocs["batch_write"]["Pebble"]; !ok || alloc.Ops != 200 || alloc.TotalAllocBytes == 0 {
		t.Fatalf("unexpected Pebble batch_write TestAllocs: ok=%v alloc=%+v", ok, alloc)
	}
	for _, scanTest := range []string{"full_scan", "full_scan2", "prefix_scan", "prefix_scan2"} {
		if est := estimateTestOpCount(scanTest, cfg, 10000, 200, nil, "Pebble"); est != 200 {
			t.Fatalf("estimateTestOpCount(%s, actualOps=200) = %d, want 200", scanTest, est)
		}
		if est := estimateTestOpCount(scanTest, cfg, 10000, 0, nil, "Pebble"); est != 0 {
			t.Fatalf("estimateTestOpCount(%s, actualOps=0) = %d, want 0", scanTest, est)
		}
	}
}

func TestMemReport_ScanAllocsUseExactVisitedItemCount(t *testing.T) {
	cfg := BenchConfig{
		Keys:         200,
		ValueSize:    64,
		BatchSize:    50,
		ReadWorkers:  1,
		RangeQueries: 10,
		RangeSpan:    15,
		ValuePattern: "zero",
		DBsArg:       "leveldb",
		TestsArg:     "sequential_write,full_scan,full_scan2,prefix_scan,prefix_scan2",
		SeedUsed:     1,
	}
	run, err := runBenchmark(cfg)
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	for _, scanTest := range []string{"full_scan", "full_scan2"} {
		alloc, ok := run.TestAllocs[scanTest]["LevelDB"]
		if !ok {
			t.Fatalf("missing TestAllocs for %s", scanTest)
		}
		if alloc.Ops != 200 {
			t.Fatalf("%s Ops = %d, want exact visited item count 200", scanTest, alloc.Ops)
		}
	}
	for _, prefixTest := range []string{"prefix_scan", "prefix_scan2"} {
		alloc, ok := run.TestAllocs[prefixTest]["LevelDB"]
		if !ok {
			t.Fatalf("missing TestAllocs for %s", prefixTest)
		}
		if alloc.Ops <= 0 || alloc.Ops > cfg.RangeQueries*cfg.RangeSpan {
			t.Fatalf("%s Ops = %d, want in (0, %d]", prefixTest, alloc.Ops, cfg.RangeQueries*cfg.RangeSpan)
		}
	}
}

func TestMemReport_SharedProcessMemoryCapturedBeforeClose(t *testing.T) {
	closed := false
	captureCalls := 0
	instances := []*DBInstance{
		{Name: "leveldb", Wrapper: &stubBenchDB{name: "LevelDB"}},
		{Name: "pebble", Wrapper: &stubBenchDB{name: "Pebble"}},
	}

	got := captureEndOfRunMemoryUsage(instances, func(isolated bool) dbMemoryReport {
		captureCalls++
		if isolated {
			t.Fatalf("expected isolated=false for multi-DB shared process")
		}
		if closed {
			t.Fatalf("memory snapshot captured after Close()")
		}
		return dbMemoryReport{
			HeapAllocBytes: 42 << 20,
			HeapInuseBytes: 64 << 20,
			Isolated:       isolated,
		}
	})
	closed = true

	if captureCalls != 1 {
		t.Fatalf("captureCalls = %d, want 1", captureCalls)
	}
	if len(got) != 2 {
		t.Fatalf("got %d memory entries, want 2", len(got))
	}
	if got["LevelDB"] != got["Pebble"] {
		t.Fatalf("shared-process snapshots differ across DBs: leveldb=%+v pebble=%+v", got["LevelDB"], got["Pebble"])
	}
	if got["LevelDB"].Isolated || got["LevelDB"].HeapAllocBytes != 42<<20 {
		t.Fatalf("unexpected shared-process snapshot: %+v", got["LevelDB"])
	}

	// End-to-end check: multi-DB non-isolated runBenchmark produces identical
	// shared-process snapshots for all DBs.
	multiCfg := BenchConfig{
		Keys:         100,
		ValueSize:    64,
		BatchSize:    50,
		ReadWorkers:  1,
		RangeQueries: 5,
		RangeSpan:    5,
		ValuePattern: "zero",
		DBsArg:       "leveldb,pebble",
		TestsArg:     "batch_write",
		SeedUsed:     1,
	}
	run, err := runBenchmark(multiCfg)
	if err != nil {
		t.Fatalf("multi-DB runBenchmark: %v", err)
	}
	if len(run.MemoryUsage) != 2 {
		t.Fatalf("multi-DB MemoryUsage count = %d, want 2", len(run.MemoryUsage))
	}
	if run.MemoryUsage["LevelDB"] != run.MemoryUsage["Pebble"] {
		t.Fatalf("multi-DB shared MemoryUsage mismatch: leveldb=%+v pebble=%+v", run.MemoryUsage["LevelDB"], run.MemoryUsage["Pebble"])
	}
	if run.MemoryUsage["LevelDB"].Isolated {
		t.Fatalf("expected Isolated=false for multi-DB non-isolated run, got %+v", run.MemoryUsage["LevelDB"])
	}
}

func TestMemReport_SingleDBIsolatedSpawnsChild(t *testing.T) {
	parentArgs := []string{"-dbs=treedb", "-keycounts=1000,10000", "-isolate-db-processes", "-test=batch_write"}
	var spawned []string
	var seenKeys []string
	for _, kc := range []int{1000, 10000} {
		cfg := BenchConfig{
			Keys:               kc,
			DBsArg:             "treedb",
			TestsArg:           "batch_write",
			SeedUsed:           42,
			IsolateDBProcesses: true,
		}
		run, err := runIsolatedDBBenchmarksWithRunner(cfg, parentArgs, func(dbName string, childArgs []string, resultPath string) error {
			spawned = append(spawned, dbName)
			for _, a := range childArgs {
				if strings.HasPrefix(a, "-keys=") {
					seenKeys = append(seenKeys, a)
				}
			}
			return writeIsolatedBenchRunJSON(resultPath, BenchRun{
				Config:       cfg,
				Instances:    []*DBInstance{{Name: dbName, Wrapper: &stubBenchDB{name: "TreeDB"}}},
				TestOrder:    []string{"batch_write"},
				DisplayNames: map[string]string{"batch_write": "Batch Write"},
				Results:      map[string]map[string]float64{"batch_write": {"TreeDB": float64(kc * 10)}},
				MemoryUsage:  map[string]dbMemoryReport{"TreeDB": {HeapAllocBytes: uint64(kc), Isolated: true}},
			})
		})
		if err != nil {
			t.Fatalf("runIsolatedDBBenchmarksWithRunner(keys=%d): %v", kc, err)
		}
		if !run.MemoryUsage["TreeDB"].Isolated || run.MemoryUsage["TreeDB"].HeapAllocBytes != uint64(kc) {
			t.Fatalf("unexpected isolated MemoryUsage for keys=%d: %+v", kc, run.MemoryUsage["TreeDB"])
		}
	}
	if !reflect.DeepEqual(spawned, []string{"treedb", "treedb"}) {
		t.Fatalf("expected isolated child spawn for each single-DB sweep iteration, got %#v", spawned)
	}
	if !reflect.DeepEqual(seenKeys, []string{"-keys=1000", "-keys=10000"}) {
		t.Fatalf("unexpected child -keys flags: %#v", seenKeys)
	}
}
