package main

import (
	"bytes"
	"encoding/json"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/snissn/gomap/internal/benchprof"
)

type profilingFlagSnapshot struct {
	cpu        string
	allocs     string
	checkpoint string
	block      string
	mutex      string
	trace      string
}

func snapshotProfilingFlags() profilingFlagSnapshot {
	return profilingFlagSnapshot{
		cpu:        *cpuProfile,
		allocs:     *allocsProfile,
		checkpoint: *checkpointCPUProfile,
		block:      *blockProfile,
		mutex:      *mutexProfile,
		trace:      *traceProfile,
	}
}

func restoreProfilingFlags(s profilingFlagSnapshot) {
	*cpuProfile = s.cpu
	*allocsProfile = s.allocs
	*checkpointCPUProfile = s.checkpoint
	*blockProfile = s.block
	*mutexProfile = s.mutex
	*traceProfile = s.trace
}

func TestApplyProfileArtifactDir_SetsAllProfilingOutputs(t *testing.T) {
	snap := snapshotProfilingFlags()
	defer restoreProfilingFlags(snap)

	*cpuProfile = ""
	*allocsProfile = ""
	*checkpointCPUProfile = ""
	*blockProfile = ""
	*mutexProfile = ""
	*traceProfile = ""

	dir := filepath.Join(t.TempDir(), "profiles", "run1")
	if err := applyProfileArtifactDir(dir, map[string]bool{}); err != nil {
		t.Fatalf("applyProfileArtifactDir: %v", err)
	}

	info, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("expected profile dir to exist: %v", err)
	}
	if !info.IsDir() {
		t.Fatalf("expected %q to be a directory", dir)
	}

	if got, want := *cpuProfile, filepath.Join(dir, "cpu"); got != want {
		t.Fatalf("cpuprofile = %q, want %q", got, want)
	}
	if got, want := *allocsProfile, filepath.Join(dir, "allocs"); got != want {
		t.Fatalf("allocsprofile = %q, want %q", got, want)
	}
	if got, want := *checkpointCPUProfile, filepath.Join(dir, "checkpoint_cpu"); got != want {
		t.Fatalf("checkpoint-cpuprofile = %q, want %q", got, want)
	}
	if got, want := *blockProfile, filepath.Join(dir, "block.pprof"); got != want {
		t.Fatalf("blockprofile = %q, want %q", got, want)
	}
	if got, want := *mutexProfile, filepath.Join(dir, "mutex.pprof"); got != want {
		t.Fatalf("mutexprofile = %q, want %q", got, want)
	}
	if got, want := *traceProfile, filepath.Join(dir, "trace.out"); got != want {
		t.Fatalf("trace = %q, want %q", got, want)
	}
}

func TestApplyProfileArtifactDir_RespectsExplicitFlags(t *testing.T) {
	snap := snapshotProfilingFlags()
	defer restoreProfilingFlags(snap)

	*cpuProfile = "manual/cpu"
	*allocsProfile = "manual/allocs"
	*checkpointCPUProfile = "manual/checkpoint"
	*blockProfile = "manual/block.pprof"
	*mutexProfile = ""
	*traceProfile = ""

	dir := filepath.Join(t.TempDir(), "profiles")
	isSet := map[string]bool{
		"cpuprofile":            true,
		"allocsprofile":         true,
		"checkpoint-cpuprofile": true,
		"blockprofile":          true,
	}
	if err := applyProfileArtifactDir(dir, isSet); err != nil {
		t.Fatalf("applyProfileArtifactDir: %v", err)
	}

	if got, want := *cpuProfile, "manual/cpu"; got != want {
		t.Fatalf("cpuprofile = %q, want %q", got, want)
	}
	if got, want := *allocsProfile, "manual/allocs"; got != want {
		t.Fatalf("allocsprofile = %q, want %q", got, want)
	}
	if got, want := *checkpointCPUProfile, "manual/checkpoint"; got != want {
		t.Fatalf("checkpoint-cpuprofile = %q, want %q", got, want)
	}
	if got, want := *blockProfile, "manual/block.pprof"; got != want {
		t.Fatalf("blockprofile = %q, want %q", got, want)
	}
	if got, want := *mutexProfile, filepath.Join(dir, "mutex.pprof"); got != want {
		t.Fatalf("mutexprofile = %q, want %q", got, want)
	}
	if got, want := *traceProfile, filepath.Join(dir, "trace.out"); got != want {
		t.Fatalf("trace = %q, want %q", got, want)
	}
}

func TestCollectionStorageProfileArtifactPaths(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "run")
	cfg := BenchConfig{
		CPUProfile:           filepath.Join(dir, "cpu"),
		AllocsProfile:        filepath.Join(dir, "allocs"),
		CheckpointCPUProfile: filepath.Join(dir, "checkpoint_cpu"),
		BlockProfile:         filepath.Join(dir, "block.pprof"),
		MutexProfile:         filepath.Join(dir, "mutex.pprof"),
		TraceProfile:         filepath.Join(dir, "trace.out"),
	}
	paths := collectionStorageArtifactPathsForProfileDir(dir, cfg, true)
	want := map[string]string{
		"collection_json":         filepath.Join(dir, "collection_storage_results.json"),
		"collection_markdown":     filepath.Join(dir, "collection_storage_results.md"),
		"collection_html":         filepath.Join(dir, "collection_storage_results.html"),
		"benchprof_json":          filepath.Join(dir, "benchprof_results.json"),
		"benchprof_markdown":      filepath.Join(dir, "benchprof_results.md"),
		"cpu":                     filepath.Join(dir, "cpu_collection_storage_treedb_collection_storage.pprof"),
		"allocs":                  filepath.Join(dir, "allocs_collection_storage_treedb_collection_storage.pprof"),
		"checkpoint_cpu":          filepath.Join(dir, "checkpoint_cpu_checkpoint_collection_storage_treedb_collection_storage.pprof"),
		"block":                   filepath.Join(dir, "block.pprof"),
		"mutex":                   filepath.Join(dir, "mutex.pprof"),
		"trace":                   filepath.Join(dir, "trace.out"),
		"benchprof_insights_md":   filepath.Join(dir, "insights.md"),
		"benchprof_insights_json": filepath.Join(dir, "insights.json"),
		"benchprof_insights_html": filepath.Join(dir, "insights.html"),
	}
	got := map[string]string{
		"collection_json":         paths.CollectionJSON,
		"collection_markdown":     paths.CollectionMarkdown,
		"collection_html":         paths.CollectionHTML,
		"benchprof_json":          paths.BenchprofJSON,
		"benchprof_markdown":      paths.BenchprofMarkdown,
		"cpu":                     paths.CPUProfile,
		"allocs":                  paths.AllocsProfile,
		"checkpoint_cpu":          paths.CheckpointCPUProfile,
		"block":                   paths.BlockProfile,
		"mutex":                   paths.MutexProfile,
		"trace":                   paths.TraceProfile,
		"benchprof_insights_md":   paths.InsightsMarkdown,
		"benchprof_insights_json": paths.InsightsJSON,
		"benchprof_insights_html": paths.InsightsHTML,
	}
	for key, wantPath := range want {
		if got[key] != wantPath {
			t.Fatalf("%s path=%q want %q", key, got[key], wantPath)
		}
	}
}

func TestWriteBenchprofArtifacts_DefaultKeyShapeVarlenMixed(t *testing.T) {
	dir := t.TempDir()
	run, err := runBenchmark(BenchConfig{
		Keys:         200,
		ValueSize:    32,
		BatchSize:    50,
		RangeQueries: 10,
		RangeSpan:    10,
		DBsArg:       "treedb",
		TestsArg:     "batch_write,full_scan,prefix_scan",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if run.Config.KeyShape != defaultBenchKeyShapeName {
		t.Fatalf("default Config.KeyShape = %q, want %q", run.Config.KeyShape, defaultBenchKeyShapeName)
	}

	jsonPath := filepath.Join(dir, "benchprof_results.json")
	mdPath := filepath.Join(dir, "benchprof_results.md")
	if err := writeBenchprofArtifacts(dir, "", []BenchRun{run}); err != nil {
		t.Fatalf("writeBenchprofArtifacts: %v", err)
	}

	rawJSON, err := os.ReadFile(jsonPath)
	if err != nil {
		t.Fatalf("read benchprof_results.json: %v", err)
	}
	var exported benchprofExport
	if err := json.Unmarshal(rawJSON, &exported); err != nil {
		t.Fatalf("unmarshal benchprof_results.json: %v", err)
	}
	if len(exported.Runs) != 1 || exported.Runs[0].KeyShape != "varlen_mixed" {
		t.Fatalf("exported runs[0].key_shape = %+v, want varlen_mixed", exported.Runs)
	}

	rawMD, err := os.ReadFile(mdPath)
	if err != nil {
		t.Fatalf("read benchprof_results.md: %v", err)
	}
	if !strings.Contains(string(rawMD), "- key-shape: varlen_mixed") {
		t.Fatalf("benchprof_results.md missing default key-shape line:\n%s", rawMD)
	}

	if err := benchprof.RunFromProfilesDir(dir); err != nil {
		t.Fatalf("benchprof.RunFromProfilesDir: %v", err)
	}

	insightsJSON, err := os.ReadFile(filepath.Join(dir, "insights.json"))
	if err != nil {
		t.Fatalf("read insights.json: %v", err)
	}
	var insights struct {
		KeyShape string `json:"key_shape"`
		OpsRows  []struct {
			Label string `json:"label"`
		} `json:"ops_rows"`
	}
	if err := json.Unmarshal(insightsJSON, &insights); err != nil {
		t.Fatalf("unmarshal insights.json: %v", err)
	}
	if insights.KeyShape != "varlen_mixed" {
		t.Fatalf("insights.json key_shape = %q, want %q", insights.KeyShape, "varlen_mixed")
	}
	if len(insights.OpsRows) == 0 {
		t.Fatalf("expected non-empty ops_rows in insights.json")
	}

	insightsMD, err := os.ReadFile(filepath.Join(dir, "insights.md"))
	if err != nil {
		t.Fatalf("read insights.md: %v", err)
	}
	if !strings.Contains(string(insightsMD), "- key shape: `varlen_mixed`") {
		t.Fatalf("insights.md missing key shape header:\n%s", insightsMD)
	}
}

func TestContentionProfilePath(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "run")
	got := contentionProfilePath(filepath.Join(dir, "block.pprof"), "block", "random_read_batch", "TreeDB (vlog=off)")
	want := filepath.Join(dir, "block_random_read_batch_treedb__vlog_off_.pprof")
	if got != want {
		t.Fatalf("contentionProfilePath = %q, want %q", got, want)
	}
}

func TestQuicksilverCLIProfileArtifacts(t *testing.T) {
	binaryPath := filepath.Join(t.TempDir(), "unified-bench")
	build := exec.Command("go", "build", "-o", binaryPath, ".")
	build.Env = append(os.Environ(), "GOWORK=off")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v: %s", err, out)
	}
	for _, bad := range [][]string{{"-keys=0"}, {"-quicksilver-case=bad"}, {"-dbs=not_registered"}, {"-quicksilver-read-batch=0"}, {"-quicksilver-duration=0"}, {"-checkpoint-settle-before-tests=all"}, {"-range-span=50"}, {"-format=markdown"}} {
		args := append([]string{"-suite=quicksilver", "-dbs=treedb"}, bad...)
		if out, err := exec.Command(binaryPath, args...).CombinedOutput(); err == nil {
			t.Fatalf("invalid args %v succeeded: %s", bad, out)
		}
	}
	for _, batch := range []string{"1", "64"} {
		for _, selection := range [][]string{{"-dbs=leveldb"}, {"-dbs=leveldb_block_comp_on"}, {"-dbs=leveldb_block_comp_off"}, {"-dbs=treedb,leveldb", "-leveldb-block-compression=both"}, {"-dbs=all"}} {
			args := append([]string{"-suite=quicksilver", "-keys=17", "-quicksilver-reads=41", "-quicksilver-duration=1ms", "-quicksilver-read-batch=" + batch}, selection...)
			out, err := exec.Command(binaryPath, args...).CombinedOutput()
			if err == nil || !strings.Contains(string(out), "checkpoint closes/reopens") || strings.Contains(string(out), "failed DB retained") {
				t.Fatalf("LevelDB must fail before opening: args=%v err=%v: %s", args, err, out[:min(len(out), 1500)])
			}
		}
	}

	dir := t.TempDir()
	cmd := exec.Command(binaryPath, "-suite=quicksilver", "-dbs=treedb,treedb_bench_unsafe", "-profile=durable", "-keys=17", "-read-workers=3", "-quicksilver-case=structured256", "-quicksilver-reads=41", "-quicksilver-duration=10ms", "-profile-dir="+dir)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdout, err := cmd.Output()
	if err != nil {
		t.Fatalf("CLI: %v: %s", err, stderr.String())
	}
	var stdoutReports []quicksilverResult
	if err := json.Unmarshal(stdout, &stdoutReports); err != nil {
		t.Fatalf("stdout must be JSON: %v: %s", err, stdout[:min(len(stdout), 512)])
	}
	if len(stdoutReports) != 2 {
		t.Fatalf("stdout reports: %s", stdout)
	}
	for _, name := range []string{"quicksilver_results.json", "benchprof_results.json", "benchprof_results.md", "insights.json", "insights.md", "insights.html", "block.pprof", "mutex.pprof", "trace.out", "cpu_quicksilver_hits_treedb.pprof", "allocs_quicksilver_hits_treedb.pprof", "checkpoint_cpu_checkpoint_quicksilver_initial_treedb.pprof", "checkpoint_cpu_checkpoint_quicksilver_final_treedb.pprof"} {
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil || info.Size() == 0 {
			t.Fatalf("missing artifact %s: %v", name, err)
		}
	}
	raw, err := os.ReadFile(filepath.Join(dir, "quicksilver_results.json"))
	if err != nil {
		t.Fatal(err)
	}
	var reports []quicksilverResult
	if err = json.Unmarshal(raw, &reports); err != nil {
		t.Fatal(err)
	}
	canonicalRaw, err := os.ReadFile(filepath.Join(dir, "benchprof_results.json"))
	if err != nil {
		t.Fatal(err)
	}
	var canonical benchprofExport
	if err := json.Unmarshal(canonicalRaw, &canonical); err != nil || len(canonical.Runs) != 1 {
		t.Fatalf("canonical export: %v: %s", err, canonicalRaw)
	}
	run := canonical.Runs[0]
	markdown, err := os.ReadFile(filepath.Join(dir, "benchprof_results.md"))
	if err != nil {
		t.Fatal(err)
	}
	lines := map[string]bool{}
	for _, line := range strings.Split(string(markdown), "\n") {
		lines[strings.Join(strings.Fields(line), " ")] = true
	}
	if !lines["Test TreeDB TreeDB (bench_unsafe)"] {
		t.Fatalf("variant columns lost: %s", markdown)
	}
	if len(reports) != 2 || len(run.TreeDBStats) != 2 {
		t.Fatalf("variant reports/stats lost: %s", canonicalRaw)
	}
	for i, r := range reports {
		wantName, wantProfile := "TreeDB", "command_wal_durable"
		if i == 1 {
			wantName, wantProfile = "TreeDB (bench_unsafe)", "bench_unsafe"
		}
		if r.DBName != wantName || stdoutReports[i].DBName != wantName || r.FinalStats["treedb.profile.resolved"] != wantProfile || r.VerifiedKeys != 17 || r.VerifiedMisses != 17 || r.Config.Reads != 41 {
			t.Fatalf("incorrect variant settings/counts: %+v", r)
		}
		for _, p := range r.Phases {
			if len(run.Results[p.Name]) != 2 || run.Results[p.Name][wantName] != p.OpsPerSec {
				t.Fatalf("variant result lost: %+v", run.Results[p.Name])
			}
			for _, prefix := range []string{"cpu_", "allocs_"} {
				name := prefix + p.Name + "_" + r.Engine + ".pprof"
				info, err := os.Stat(filepath.Join(dir, name))
				if err != nil || info.Size() == 0 {
					t.Fatalf("missing artifact %s: %v", name, err)
				}
			}
		}
		for _, p := range r.Phases[:3] {
			if p.Ops != 41 {
				t.Fatalf("aggregate count %d", p.Ops)
			}
		}
		for phase, ms := range map[string]float64{"quicksilver_initial": r.InitialCheckpointMS, "quicksilver_final": r.FinalCheckpointMS} {
			seconds := run.CheckpointDurationsSeconds[phase]
			if len(seconds) != 2 || math.Abs(seconds[wantName]-ms/1000) > 1e-9 {
				t.Fatalf("variant checkpoint lost: %s: %+v", phase, seconds)
			}
		}
	}
	for _, name := range quicksilverPhaseNames {
		row := name + " " + formatFloat(run.Results[name]["TreeDB"]) + " " + formatFloat(run.Results[name]["TreeDB (bench_unsafe)"])
		if !lines[row] {
			t.Fatalf("actual variant values missing: %s", row)
		}
	}
	insightsRaw, err := os.ReadFile(filepath.Join(dir, "insights.json"))
	if err != nil {
		t.Fatal(err)
	}
	var insights struct {
		Rows []struct {
			Phase     string  `json:"phase"`
			Engine    string  `json:"engine"`
			OpsPerSec float64 `json:"ops_per_sec"`
		} `json:"quicksilver_ops"`
	}
	if err := json.Unmarshal(insightsRaw, &insights); err != nil || len(insights.Rows) != 8 {
		t.Fatalf("consumer lost variants: %v: %s", err, insightsRaw)
	}
	for _, row := range insights.Rows {
		if run.Results[row.Phase][row.Engine] != row.OpsPerSec {
			t.Fatalf("consumer changed result: %+v", row)
		}
	}
	t.Run("retained-final", func(t *testing.T) {
		c := quicksilverRealisticSmokeConfig()
		c.Keys, c.Updates = 17, 13
		fixtureDir := t.TempDir()
		if _, err := runQuicksilverEngine(BenchConfig{}, c, "treedb", NewTreeDBPublicCommandWAL, fixtureDir); err != nil {
			t.Fatal(err)
		}
		outputDir := t.TempDir()
		args := []string{"-suite=quicksilver", "-dbs=treedb", "-profile=durable", "-seed=24", "-keys=17", "-read-workers=2", "-quicksilver-reads=41", "-quicksilver-updates=13", "-quicksilver-duration=10ms", "-quicksilver-measure-dir=" + fixtureDir, "-profile-dir=" + outputDir}
		cmd := exec.Command(binaryPath, args...)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		raw, err := cmd.Output()
		if err != nil {
			t.Fatalf("retained CLI: %v %s", err, stderr.String())
		}
		var reports []quicksilverResult
		if err := json.Unmarshal(raw, &reports); err != nil || len(reports) != 1 {
			t.Fatalf("retained JSON: %v", err)
		}
		r := reports[0]
		if !r.Config.FinalFixture || r.DataDir != fixtureDir || r.LoadSeconds != 0 || r.InitialCheckpointMS != 0 || r.InitialVerifiedMisses != r.VerifiedMisses {
			t.Fatal("retained state/setup mismatch")
		}
		for _, phase := range quicksilverPhaseNames {
			for _, prefix := range []string{"cpu", "allocs"} {
				if info, err := os.Stat(filepath.Join(outputDir, prefix+"_"+phase+"_treedb.pprof")); err != nil || info.Size() == 0 {
					t.Fatalf("retained read profile %s/%s: %v", prefix, phase, err)
				}
			}
		}
		if _, err := os.Stat(filepath.Join(outputDir, "checkpoint_cpu_checkpoint_quicksilver_initial_treedb.pprof")); !os.IsNotExist(err) {
			t.Fatal("retained mode fabricated initial checkpoint profile")
		}
		for _, name := range []string{"checkpoint_cpu_checkpoint_quicksilver_final_treedb.pprof", "quicksilver_results.json", "benchprof_results.json", "insights.json"} {
			if info, err := os.Stat(filepath.Join(outputDir, name)); err != nil || info.Size() == 0 {
				t.Fatalf("retained artifact %s: %v", name, err)
			}
		}
		bad := append(append([]string{}, args...), "-checkpoint-cpuprofile-tests=quicksilver_initial")
		if out, err := exec.Command(binaryPath, bad...).CombinedOutput(); err == nil || !strings.Contains(string(out), "no initial checkpoint") {
			t.Fatalf("retained initial-profile rejection: %v %s", err, out)
		}
	})

}

func TestWriteBenchprofArtifacts_ReadRegimesAndPrefixScanKeysOnly(t *testing.T) {
	dir := t.TempDir()
	run, err := runBenchmark(BenchConfig{
		Keys:         200,
		ValueSize:    32,
		BatchSize:    50,
		RangeQueries: 10,
		RangeSpan:    10,
		DBsArg:       "treedb",
		TestsArg:     "batch_write,random_read,random_read_mixed,random_read_low_hit,random_read_miss,prefix_scan,prefix_scan_keys_only",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     7,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if err := writeBenchprofArtifacts(dir, "", []BenchRun{run}); err != nil {
		t.Fatalf("writeBenchprofArtifacts: %v", err)
	}
	rawJSON, err := os.ReadFile(filepath.Join(dir, "benchprof_results.json"))
	if err != nil {
		t.Fatalf("read benchprof_results.json: %v", err)
	}
	var exported benchprofExport
	if err := json.Unmarshal(rawJSON, &exported); err != nil {
		t.Fatalf("unmarshal benchprof_results.json: %v", err)
	}
	if len(exported.Runs) != 1 {
		t.Fatalf("expected 1 run, got %d", len(exported.Runs))
	}
	for _, tn := range []string{"random_read", "random_read_mixed", "random_read_low_hit", "random_read_miss", "prefix_scan_keys_only"} {
		if _, ok := exported.Runs[0].Results[tn]; !ok {
			t.Fatalf("benchprof_results.json missing results for %q", tn)
		}
	}
	for _, tn := range []string{"random_read", "random_read_mixed", "random_read_low_hit", "random_read_miss"} {
		if len(exported.Runs[0].ReadHitReports[tn]) == 0 {
			t.Fatalf("benchprof_results.json missing read_hit_reports for %q", tn)
		}
	}
	rawMD, err := os.ReadFile(filepath.Join(dir, "benchprof_results.md"))
	if err != nil {
		t.Fatalf("read benchprof_results.md: %v", err)
	}
	if !strings.Contains(string(rawMD), "## Read Hit/Miss Verification") {
		t.Fatalf("benchprof_results.md missing Read Hit/Miss Verification section")
	}
	if err := benchprof.RunFromProfilesDir(dir); err != nil {
		t.Fatalf("benchprof.RunFromProfilesDir: %v", err)
	}
}
