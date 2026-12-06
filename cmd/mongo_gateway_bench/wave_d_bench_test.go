package main

import (
	"context"
	"testing"
	"time"
)

func TestWaveDFlagDefaultsAndValidation(t *testing.T) {
	cfg, err := parseConfig([]string{"-target", "treedb"})
	if err != nil {
		t.Fatalf("parseConfig default: %v", err)
	}
	if cfg.WaveDPhases {
		t.Fatalf("expected default -wave-d-phases=false, got true")
	}
	if cfg.WaveDOps != 500 {
		t.Fatalf("expected default -wave-d-ops=500, got %d", cfg.WaveDOps)
	}

	if _, err := parseConfig([]string{"-target", "treedb", "-wave-d-phases", "-wave-d-ops", "-1"}); err == nil {
		t.Fatalf("expected error for negative -wave-d-ops")
	}

	for _, name := range waveDAllPhases {
		if !isBudgetedBenchmarkPhase(name) {
			t.Fatalf("expected %q to be a budgeted benchmark phase", name)
		}
	}
}

func TestWaveDPhasesEndToEnd(t *testing.T) {
	cases := []struct {
		name     string
		openMode string
		profile  string
	}{
		{
			name:     "legacy_command_wal_relaxed",
			openMode: treeDBOpenModeLegacy,
			profile:  "command_wal_relaxed",
		},
		{
			name:     "legacy_command_wal_durable",
			openMode: treeDBOpenModeLegacy,
			profile:  "command_wal_durable",
		},
		{
			name:     "standalone_command_wal_relaxed",
			openMode: treeDBOpenModeStandalone,
			profile:  "command_wal_relaxed",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()

			const waveDOps = 20
			cfg, err := parseConfig([]string{
				"-target", "treedb",
				"-treedb-open-mode", tc.openMode,
				"-treedb-profile", tc.profile,
				"-documents", "32",
				"-batch-size", "16",
				"-reads", "4",
				"-range-reads", "0",
				"-updates", "4",
				"-deletes", "0",
				"-secondary-indexes", "0",
				"-wave-d-phases",
				"-wave-d-ops", "20",
			})
			if err != nil {
				t.Fatalf("parseConfig: %v", err)
			}
			if !cfg.WaveDPhases {
				t.Fatalf("expected cfg.WaveDPhases=true")
			}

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

			res, err := runBenchmark(ctx, cfg, target, nil)
			if err != nil {
				t.Fatalf("runBenchmark: %v", err)
			}

			gotPhases := make(map[string]phaseResult, len(res.Phases))
			for _, p := range res.Phases {
				gotPhases[p.Name] = p
			}
			for _, want := range waveDAllPhases {
				p, ok := gotPhases[want]
				if !ok {
					t.Fatalf("missing Wave D phase %q in result", want)
				}
				if p.Operations != waveDOps {
					t.Fatalf("Wave D phase %q recorded %d ops, want %d", want, p.Operations, waveDOps)
				}
				if p.OpsPerSecond <= 0 {
					t.Fatalf("Wave D phase %q recorded ops/sec=%v, want > 0", want, p.OpsPerSecond)
				}
			}
		})
	}
}
