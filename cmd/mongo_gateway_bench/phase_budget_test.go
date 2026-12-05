package main

import (
	"context"
	"math"
	"sync/atomic"
	"testing"
	"time"
)

func TestMongoServerSelectionTimeout(t *testing.T) {
	cases := []struct {
		name    string
		timeout time.Duration
		want    time.Duration
	}{
		{name: "zero defaults to 30s", timeout: 0, want: 30 * time.Second},
		{name: "sub-5s keeps 5s", timeout: 2 * time.Second, want: 5 * time.Second},
		{name: "20s raises to 30s", timeout: 20 * time.Second, want: 30 * time.Second},
		{name: "60s uses timeout", timeout: 60 * time.Second, want: 60 * time.Second},
		{name: "10m caps at 2m", timeout: 10 * time.Minute, want: 2 * time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := mongoServerSelectionTimeout(config{Timeout: tc.timeout})
			if got != tc.want {
				t.Fatalf("mongoServerSelectionTimeout(%v) = %v, want %v", tc.timeout, got, tc.want)
			}
		})
	}
}

func TestIsBudgetedBenchmarkPhase(t *testing.T) {
	budgeted := []string{
		"id_find_one",
		"email_find_one",
		"age_range_indexed",
		"age_range_scan",
		"id_update_set",
		"id_delete_one",
		"concurrent_id_find_one_r8",
		"concurrent_email_find_one_r8",
		"concurrent_age_range_indexed_r8",
		"concurrent_id_update_set_w8",
		"tier1_update_many_indexed",
		"tier1_drop_recreate",
		"tier2_regex_anchored",
		"tier2_elem_match",
		"tier2_type_size_all",
		"tier2_or_negation",
	}
	for _, name := range budgeted {
		if !isBudgetedBenchmarkPhase(name) {
			t.Fatalf("expected phase %q to be budgeted", name)
		}
	}
	neverBudgeted := []string{
		"load_insert_many",
		"load_insert_one_routed_ring",
		"concurrent_ping_w1",
		"concurrent_ping_w16",
	}
	for _, name := range neverBudgeted {
		if isBudgetedBenchmarkPhase(name) {
			t.Fatalf("expected phase %q to NEVER be budgeted", name)
		}
	}
}

func TestPhaseBudgetParseFlagsDefaults(t *testing.T) {
	cfg, err := parseConfig([]string{"-target=treedb"})
	if err != nil {
		t.Fatalf("parseConfig default: %v", err)
	}
	if cfg.PhaseMaxDuration != 0 || cfg.PhaseHardMaxDuration != 0 || cfg.PhaseMinOps != 1000 {
		t.Fatalf("unexpected defaults: max=%v min=%d hard=%v", cfg.PhaseMaxDuration, cfg.PhaseMinOps, cfg.PhaseHardMaxDuration)
	}

	cfg, err = parseConfig([]string{"-target=treedb", "-phase-max-duration=3s"})
	if err != nil {
		t.Fatalf("parseConfig with phase-max-duration: %v", err)
	}
	if cfg.PhaseMaxDuration != 3*time.Second || cfg.PhaseHardMaxDuration != 15*time.Second || cfg.PhaseMinOps != 1000 {
		t.Fatalf("unexpected budgeted defaults: max=%v min=%d hard=%v", cfg.PhaseMaxDuration, cfg.PhaseMinOps, cfg.PhaseHardMaxDuration)
	}

	cfg, err = parseConfig([]string{"-target=treedb", "-phase-max-duration=3s", "-phase-hard-max-duration=7s", "-phase-min-ops=250"})
	if err != nil {
		t.Fatalf("parseConfig explicit: %v", err)
	}
	if cfg.PhaseMaxDuration != 3*time.Second || cfg.PhaseHardMaxDuration != 7*time.Second || cfg.PhaseMinOps != 250 {
		t.Fatalf("unexpected explicit values: max=%v min=%d hard=%v", cfg.PhaseMaxDuration, cfg.PhaseMinOps, cfg.PhaseHardMaxDuration)
	}
}

func TestMeasurePhaseWithBudgetStopsCleanlyAndComputesExactOpsPerSec(t *testing.T) {
	cfg := config{
		PhaseMaxDuration:     25 * time.Millisecond,
		PhaseMinOps:          5,
		PhaseHardMaxDuration: 200 * time.Millisecond,
	}
	budget := newPhaseBudget(cfg, "id_find_one")
	res, err := measurePhaseWithBudget("id_find_one", 10000, budget, func(sample func(time.Duration), shouldStop func() bool) error {
		for i := 0; i < 10000; i++ {
			if i > 0 && shouldStop() {
				break
			}
			begin := time.Now()
			time.Sleep(4 * time.Millisecond)
			sample(time.Since(begin))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("measurePhaseWithBudget: %v", err)
	}
	if res.Operations < 5 || res.Operations >= 10000 {
		t.Fatalf("expected early clean stop with Operations in [5, 10000), got %d", res.Operations)
	}
	if res.DriverCalls != res.Operations {
		t.Fatalf("DriverCalls=%d != Operations=%d", res.DriverCalls, res.Operations)
	}
	wantOpsPerSec := float64(res.Operations) / (res.DurationMillis / 1000.0)
	if math.Abs(res.OpsPerSecond-wantOpsPerSec)/wantOpsPerSec > 0.01 {
		t.Fatalf("OpsPerSecond=%.3f does not match Operations/Duration=%.3f", res.OpsPerSecond, wantOpsPerSec)
	}
}

func TestMeasurePhaseWithBudgetHardCapAfterOneOp(t *testing.T) {
	cfg := config{
		PhaseMaxDuration:     10 * time.Millisecond,
		PhaseMinOps:          1000,
		PhaseHardMaxDuration: 25 * time.Millisecond,
	}
	budget := newPhaseBudget(cfg, "id_update_set")
	res, err := measurePhaseWithBudget("id_update_set", 1000, budget, func(sample func(time.Duration), shouldStop func() bool) error {
		for i := 0; i < 1000; i++ {
			if i > 0 && shouldStop() {
				break
			}
			begin := time.Now()
			time.Sleep(15 * time.Millisecond)
			sample(time.Since(begin))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("measurePhaseWithBudget hard cap: %v", err)
	}
	if res.Operations < 1 || res.Operations > 10 {
		t.Fatalf("expected hard cap stop after a few ops, got %d", res.Operations)
	}
	if res.DriverCalls != res.Operations {
		t.Fatalf("DriverCalls=%d != Operations=%d", res.DriverCalls, res.Operations)
	}
}

func TestRunConcurrentOperationsWithStopDoesNotCancelInFlight(t *testing.T) {
	cfg := config{
		PhaseMaxDuration:     20 * time.Millisecond,
		PhaseMinOps:          4,
		PhaseHardMaxDuration: 200 * time.Millisecond,
	}
	budget := newPhaseBudget(cfg, "concurrent_id_find_one_r4")
	var cancelledInFlight atomic.Int64
	res, err := measurePhaseWithBudget("concurrent_id_find_one_r4", 10000, budget, func(sample func(time.Duration), shouldStop func() bool) error {
		return runConcurrentOperationsWithStop(context.Background(), 4, 10000, shouldStop, func(op int) error {
			begin := time.Now()
			time.Sleep(5 * time.Millisecond)
			if context.Background().Err() != nil {
				cancelledInFlight.Add(1)
			}
			sample(time.Since(begin))
			return nil
		})
	})
	if err != nil {
		t.Fatalf("concurrent budgeted phase: %v", err)
	}
	if cancelledInFlight.Load() != 0 {
		t.Fatalf("unexpected in-flight cancellations: %d", cancelledInFlight.Load())
	}
	if res.Operations < 4 || res.Operations >= 10000 {
		t.Fatalf("expected early clean concurrent stop, got %d ops", res.Operations)
	}
	if res.DriverCalls != res.Operations {
		t.Fatalf("DriverCalls=%d != Operations=%d", res.DriverCalls, res.Operations)
	}
}

func TestMeasureTreeDBProfiledPhaseWithBudgetRangePhase(t *testing.T) {
	cfg := config{
		RangeIndex:           true,
		PhaseMaxDuration:     20 * time.Millisecond,
		PhaseMinOps:          3,
		PhaseHardMaxDuration: 200 * time.Millisecond,
	}
	res, err := measureTreeDBProfiledPhaseWithBudget(nil, nil, cfg, rangePhaseName(cfg), 5000, func(sample func(time.Duration), shouldStop func() bool) error {
		for i := 0; i < 5000; i++ {
			if i > 0 && shouldStop() {
				break
			}
			begin := time.Now()
			time.Sleep(5 * time.Millisecond)
			sample(time.Since(begin))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("measureTreeDBProfiledPhaseWithBudget(range): %v", err)
	}
	if res.Name != "age_range_indexed_limit_10" {
		t.Fatalf("phase name = %q, want age_range_indexed_limit_10", res.Name)
	}
	if res.Operations < 3 || res.Operations >= 5000 {
		t.Fatalf("expected early clean stop for range phase, got %d ops", res.Operations)
	}
	if res.DriverCalls != res.Operations {
		t.Fatalf("DriverCalls=%d != Operations=%d", res.DriverCalls, res.Operations)
	}
}
