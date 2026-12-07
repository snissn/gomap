package main

import (
	"context"
	"testing"
	"time"
)

func TestParseConfigPingSweep(t *testing.T) {
	cfg, err := parseConfig([]string{
		"-target", "treedb",
		"-documents", "10",
		"-ping-sweep", "1,2,4,8,16,32,64",
		"-ping-ops", "200",
	})
	if err != nil {
		t.Fatalf("parseConfig: %v", err)
	}
	want := []int{1, 2, 4, 8, 16, 32, 64}
	if len(cfg.PingSweep) != len(want) {
		t.Fatalf("PingSweep len=%d want %d (%v)", len(cfg.PingSweep), len(want), cfg.PingSweep)
	}
	for i := range want {
		if cfg.PingSweep[i] != want[i] {
			t.Fatalf("PingSweep[%d]=%d want %d", i, cfg.PingSweep[i], want[i])
		}
	}
	if cfg.PingOps != 200 {
		t.Fatalf("PingOps=%d want 200", cfg.PingOps)
	}

	opts := mongoClientOptions("mongodb://127.0.0.1:27017", cfg, nil)
	if opts.MaxPoolSize == nil || *opts.MaxPoolSize < 128 {
		t.Fatalf("expected MaxPoolSize >= 128 for ping sweep, got %v", opts.MaxPoolSize)
	}
	if opts.MaxConnecting == nil || *opts.MaxConnecting < 64 {
		t.Fatalf("expected MaxConnecting >= 64 for ping sweep, got %v", opts.MaxConnecting)
	}
}

func TestRunBenchmarkPingSweepAndIdx0PreCreate(t *testing.T) {
	cfg, err := parseConfig([]string{
		"-target", "treedb",
		"-documents", "10",
		"-batch-size", "10",
		"-secondary-indexes", "0",
		"-reads", "0",
		"-range-reads", "0",
		"-updates", "0",
		"-deletes", "0",
		"-ping-sweep", "1,4",
		"-ping-ops", "20",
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
	defer func() { _ = closeBenchTarget(context.Background(), target) }()

	res, err := runBenchmark(ctx, cfg, target, nil)
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	foundPing1 := false
	foundPing4 := false
	for _, p := range res.Phases {
		if p.Name == "concurrent_ping_c1" && p.Operations == 20 && p.OpsPerSecond > 0 {
			foundPing1 = true
		}
		if p.Name == "concurrent_ping_c4" && p.Operations == 20 && p.OpsPerSecond > 0 {
			foundPing4 = true
		}
	}
	if !foundPing1 || !foundPing4 {
		t.Fatalf("expected concurrent_ping_c1 and concurrent_ping_c4 phases, got %+v", res.Phases)
	}
	if !isReadOnlyBenchmarkPhase("concurrent_ping_c1") || !isReadOnlyBenchmarkPhase("concurrent_ping_c64") {
		t.Fatalf("expected concurrent_ping_* phases to be classified as read-only")
	}
}

func TestRunBenchmarkNativeWireTCPPingSweep(t *testing.T) {
	cfg, err := parseConfig([]string{
		"-target", "treedb",
		"-client-mode", "native-wire-tcp",
		"-documents", "10",
		"-batch-size", "10",
		"-secondary-indexes", "0",
		"-reads", "0",
		"-range-reads", "0",
		"-updates", "0",
		"-deletes", "0",
		"-ping-sweep", "1,4,8",
		"-ping-ops", "40",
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
	defer func() { _ = closeBenchTarget(context.Background(), target) }()

	res, err := runBenchmark(ctx, cfg, target, nil)
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	want := map[string]bool{
		"concurrent_ping_c1": false,
		"concurrent_ping_c4": false,
		"concurrent_ping_c8": false,
	}
	for _, p := range res.Phases {
		if _, ok := want[p.Name]; ok && p.Operations == 40 && p.OpsPerSecond > 0 {
			want[p.Name] = true
		}
	}
	for name, found := range want {
		if !found {
			t.Fatalf("missing or invalid phase %s in %+v", name, res.Phases)
		}
	}
}
