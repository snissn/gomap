package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestParseTier1Phases(t *testing.T) {
	phases, err := parseTier1Phases("baseline")
	if err != nil {
		t.Fatalf("parseTier1Phases(baseline): %v", err)
	}
	if len(phases) != len(tier1BaselinePhases) {
		t.Fatalf("got %d baseline phases, want %d", len(phases), len(tier1BaselinePhases))
	}

	all, err := parseTier1Phases("all")
	if err != nil {
		t.Fatalf("parseTier1Phases(all): %v", err)
	}
	if len(all) != len(tier1AllPhases) {
		t.Fatalf("got %d all phases, want %d", len(all), len(tier1AllPhases))
	}

	dedup, err := parseTier1Phases("tier1_update_inc, tier1_update_inc, tier1_find_and_modify")
	if err != nil {
		t.Fatalf("parseTier1Phases(dedup): %v", err)
	}
	if len(dedup) != 2 {
		t.Fatalf("got %d dedup phases, want 2", len(dedup))
	}

	if _, err := parseTier1Phases("tier1_not_a_real_phase"); err == nil {
		t.Fatalf("expected error for unknown tier1 phase")
	}
}

func TestTier1BaselinePhasesAndProfilingSmoke(t *testing.T) {
	profileDir := filepath.Join(t.TempDir(), "profiles")
	cfg, err := parseConfig([]string{
		"-target", "treedb",
		"-treedb-document-format", "bson",
		"-documents", "128",
		"-range-index",
		"-batch-size", "32",
		"-reads", "16",
		"-range-reads", "0",
		"-updates", "16",
		"-deletes", "0",
		"-secondary-indexes", "2",
		"-tier1-phases", "baseline",
		"-tier1-ops", "32",
		"-profile-dir", profileDir,
	})
	if err != nil {
		t.Fatalf("parseConfig: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	target, err := openTarget(ctx, cfg)
	if err != nil {
		t.Fatalf("openTarget: %v", err)
	}
	defer func() {
		if target.cleanup != nil {
			if closeErr := target.cleanup(context.Background()); closeErr != nil {
				t.Errorf("target.cleanup: %v", closeErr)
			}
		}
	}()

	profiler, err := newProfileRecorder(cfg)
	if err != nil {
		t.Fatalf("newProfileRecorder: %v", err)
	}
	defer profiler.Close()
	res, err := runBenchmark(ctx, cfg, target, profiler)
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if err := profiler.WriteManifest(res, nil); err != nil {
		t.Fatalf("profiler.WriteManifest: %v", err)
	}

	gotPhases := make(map[string]phaseResult, len(res.Phases))
	for _, p := range res.Phases {
		gotPhases[p.Name] = p
	}
	for _, want := range tier1BaselinePhases {
		p, ok := gotPhases[want]
		if !ok {
			t.Fatalf("missing Tier 1 phase %q in result", want)
		}
		if p.Operations <= 0 {
			t.Fatalf("Tier 1 phase %q recorded %d ops, want > 0", want, p.Operations)
		}
	}
	if _, err := os.Stat(filepath.Join(profileDir, profileManifestFile)); err != nil {
		t.Fatalf("expected profile manifest: %v", err)
	}
}
