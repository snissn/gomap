package main

import (
	"strings"
	"testing"
)

func TestRenderPingSweepTableAndFairDiskSummary(t *testing.T) {
	cells := []cellComparison{
		{
			Key: cellKey{Documents: 100000, SecondaryIndexes: 0, TreeDBConfig: "treedb_default"},
			TreeDB: &runRecord{
				Row: matrixRow{Documents: 100000, SecondaryIndexes: 0, PhysicalBytes: 24_000_000},
				Result: benchmarkResult{
					Phases: []phaseResult{
						{Name: "load_insert_many", OpsPerSecond: 500000},
						{Name: "id_update_set", OpsPerSecond: 30000},
						{Name: "concurrent_ping_c1", OpsPerSecond: 40000, LatencyMicros: latencySummary{P50: 20, P95: 45}},
						{Name: "concurrent_ping_c8", OpsPerSecond: 180000, LatencyMicros: latencySummary{P50: 35, P95: 90}},
					},
				},
				PhaseMap: map[string]phaseResult{
					"load_insert_many":   {Name: "load_insert_many", OpsPerSecond: 500000},
					"id_update_set":      {Name: "id_update_set", OpsPerSecond: 30000},
					"concurrent_ping_c1": {Name: "concurrent_ping_c1", OpsPerSecond: 40000, LatencyMicros: latencySummary{P50: 20, P95: 45}},
					"concurrent_ping_c8": {Name: "concurrent_ping_c8", OpsPerSecond: 180000, LatencyMicros: latencySummary{P50: 35, P95: 90}},
				},
			},
			Mongo: &runRecord{
				Row: matrixRow{Config: "mongo_default", Documents: 100000, SecondaryIndexes: 0, PhysicalBytes: 120_000_000},
				Result: benchmarkResult{
					Phases: []phaseResult{
						{Name: "load_insert_many", OpsPerSecond: 300000},
						{Name: "id_update_set", OpsPerSecond: 20000},
						{Name: "concurrent_ping_c1", OpsPerSecond: 35000, LatencyMicros: latencySummary{P50: 25, P95: 60}},
						{Name: "concurrent_ping_c8", OpsPerSecond: 140000, LatencyMicros: latencySummary{P50: 45, P95: 120}},
					},
				},
				PhaseMap: map[string]phaseResult{
					"load_insert_many":   {Name: "load_insert_many", OpsPerSecond: 300000},
					"id_update_set":      {Name: "id_update_set", OpsPerSecond: 20000},
					"concurrent_ping_c1": {Name: "concurrent_ping_c1", OpsPerSecond: 35000, LatencyMicros: latencySummary{P50: 25, P95: 60}},
					"concurrent_ping_c8": {Name: "concurrent_ping_c8", OpsPerSecond: 140000, LatencyMicros: latencySummary{P50: 45, P95: 120}},
				},
			},
		},
		{
			Key: cellKey{Documents: 100000, SecondaryIndexes: 32, TreeDBConfig: "treedb_default"},
			TreeDB: &runRecord{
				Row: matrixRow{Documents: 100000, SecondaryIndexes: 32, PhysicalBytes: 90_000_000},
				Result: benchmarkResult{
					Phases: []phaseResult{
						{Name: "load_insert_many", OpsPerSecond: 120000},
					},
				},
				PhaseMap: map[string]phaseResult{
					"load_insert_many": {Name: "load_insert_many", OpsPerSecond: 120000},
				},
			},
		},
	}

	var b strings.Builder
	renderDiskTable(&b, cells)
	renderPingSweepTable(&b, cells)
	out := b.String()
	for _, want := range []string{
		"### Post-Load Data + Index Storage (WAL/Journal-excluded + du)",
		"### Post-Update Storage (WAL/Journal-excluded + du)",
		"## Concurrent Ping Control Sweep",
		"| 100000 | 0 | `treedb_default` | `mongo_default` | 1 |",
		"| 100000 | 0 | `treedb_default` | `mongo_default` | 8 |",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected markdown to contain %q, got:\n%s", want, out)
		}
	}
}
