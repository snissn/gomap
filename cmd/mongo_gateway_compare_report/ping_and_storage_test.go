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
						{Name: "load_insert_many", Operations: 100000, OpsPerSecond: 500000},
						{Name: "id_update_set", Operations: 1000, OpsPerSecond: 30000},
						{Name: "concurrent_ping_c1", Operations: 4000, OpsPerSecond: 40000, LatencyMicros: latencySummary{P50: 20, P95: 45}},
						{Name: "concurrent_ping_c8", Operations: 4000, OpsPerSecond: 180000, LatencyMicros: latencySummary{P50: 35, P95: 90}},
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
						{Name: "load_insert_many", Operations: 100000, OpsPerSecond: 120000},
						{Name: "id_update_set", Operations: 0, OpsPerSecond: 0},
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

func TestTreeDBWALExcludedDataIndexAndDistinctAfterLoadSnapshots(t *testing.T) {
	afterLoad := &diskSnapshot{
		TotalBytes: 35_000_000,
		Paths: map[string]int64{
			"maindb":                                30_000_000,
			"maindb/index.db":                       8_000_000,
			"maindb/value_vlog":                     10_000_000,
			"maindb/value_vlog/value-l0-000001.log": 10_000_000,
			"maindb/leaf_vlog":                      2_000_000,
			"maindb/leaf_vlog/leaf-l0-000001.log":   2_000_000,
			"maindb/wal":                            10_000_000,
			"maindb/wal/commit-l0-000001.log":       10_000_000,
			"command_wal":                           5_000_000,
			"command_wal/seg-000001.log":            5_000_000,
		},
	}
	afterCheckpoint := &diskSnapshot{
		TotalBytes: 42_000_000,
		Paths: map[string]int64{
			"maindb":                                42_000_000,
			"maindb/index.db":                       9_000_000,
			"maindb/value_vlog":                     15_000_000,
			"maindb/value_vlog/value-l0-000001.log": 15_000_000,
			"maindb/leaf_vlog":                      3_000_000,
			"maindb/leaf_vlog/leaf-l0-000001.log":   3_000_000,
			"maindb/wal":                            15_000_000,
			"maindb/wal/commit-l0-000002.log":       15_000_000,
		},
	}
	res := benchmarkResult{
		TreeDBDiskAfterLoad:       afterLoad,
		TreeDBDiskAfterCheckpoint: afterCheckpoint,
		MongoDBStatsAfterLoad:     map[string]any{"totalSize": float64(25_000_000)},
		MongoDBStatsFinal:         map[string]any{"totalSize": float64(31_000_000)},
	}

	gotAfterLoad, ok := treeDBAfterLoadDataIndexBytes(res)
	if !ok || gotAfterLoad != 20_000_000 {
		t.Fatalf("treeDBAfterLoadDataIndexBytes=(%d, %t) want (20000000, true)", gotAfterLoad, ok)
	}
	gotFinal, snap, ok := treeDBFinalDataIndexBytes(res)
	if !ok || snap != "checkpoint" || gotFinal != 27_000_000 {
		t.Fatalf("treeDBFinalDataIndexBytes=(%d, %q, %t) want (27000000, checkpoint, true)", gotFinal, snap, ok)
	}
	gotMongoLoad, ok := mongoDBStatsAfterLoadTotalBytes(res)
	if !ok || gotMongoLoad != 25_000_000 {
		t.Fatalf("mongoDBStatsAfterLoadTotalBytes=(%d, %t) want (25000000, true)", gotMongoLoad, ok)
	}
	gotMongoFinal, ok := mongoDBStatsTotalBytes(res)
	if !ok || gotMongoFinal != 31_000_000 {
		t.Fatalf("mongoDBStatsTotalBytes=(%d, %t) want (31000000, true)", gotMongoFinal, ok)
	}
}
