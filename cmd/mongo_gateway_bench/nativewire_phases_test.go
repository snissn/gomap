package main

import (
	"context"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
)

func TestNativeWireCoreAndTier1AllFormats(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	formats := []collections.DocumentFormat{
		collections.DocumentFormatTemplateV1,
		collections.DocumentFormatBSON,
		collections.DocumentFormatJSON,
	}
	modes := []string{clientModeNativeWireInproc, clientModeNativeWireTCP, clientModeDirect}

	for _, mode := range modes {
		for _, format := range formats {
			t.Run(mode+"_"+string(format), func(t *testing.T) {
				cfg := config{
					Target:               "treedb",
					Database:             "bench",
					Collection:           "items",
					ClientMode:           mode,
					TreeDBDocumentFormat: format,
					TreeDBOpenMode:       treeDBOpenModeStandalone,
					TreeDBProfile:        "fast",
					Documents:            40,
					BatchSize:            20,
					InsertProducers:      1,
					Reads:                10,
					RangeReads:           5,
					Updates:              10,
					Deletes:              5,
					SecondaryIndexes:     2,
					RangeIndex:           true,
					ConcurrentReaders:    2,
					ConcurrentReads:      10,
					ConcurrentReadKinds:  []string{concurrentReadKindID},
					ConcurrentWriters:    2,
					ConcurrentWrites:     10,
					Tier1Phases:          append([]string(nil), tier1AllPhases...),
					Tier1Ops:             10,
				}
				target, err := openTreeDBTarget(ctx, cfg)
				if err != nil {
					t.Fatalf("openTreeDBTarget: %v", err)
				}
				defer func() { _ = target.cleanup(context.Background()) }()

				res, err := runBenchmark(ctx, cfg, target, nil)
				if err != nil {
					t.Fatalf("runBenchmark: %v", err)
				}
				seen := make(map[string]bool, len(res.Phases))
				for _, p := range res.Phases {
					seen[p.Name] = true
					if p.Operations <= 0 || p.OpsPerSecond <= 0 {
						t.Fatalf("phase %s invalid metrics: ops=%d ops/s=%v", p.Name, p.Operations, p.OpsPerSecond)
					}
				}
				for _, want := range append([]string{"load_insert_many", "id_find_one", "email_find_one", "age_range_indexed_limit_10", "id_update_set", "id_delete_one"}, tier1AllPhases...) {
					if !seen[want] {
						t.Fatalf("missing expected phase %q in result phases %v", want, seen)
					}
				}
			})
		}
	}
}

func TestNativeWireUnindexedRangeScanAllFormats(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	formats := []collections.DocumentFormat{
		collections.DocumentFormatTemplateV1,
		collections.DocumentFormatBSON,
		collections.DocumentFormatJSON,
	}
	modes := []string{clientModeNativeWireInproc, clientModeNativeWireTCP}

	for _, mode := range modes {
		for _, format := range formats {
			t.Run(mode+"_"+string(format), func(t *testing.T) {
				cfg := config{
					Target:                 "treedb",
					Database:               "bench",
					Collection:             "items",
					ClientMode:             mode,
					TreeDBDocumentFormat:   format,
					TreeDBOpenMode:         treeDBOpenModeStandalone,
					TreeDBProfile:          "fast",
					Documents:              40,
					BatchSize:              20,
					InsertProducers:        1,
					Reads:                  5,
					RangeReads:             5,
					Updates:                5,
					Deletes:                2,
					SecondaryIndexes:       1,
					RangeIndex:             false,
					ConcurrentRangeReaders: 2,
					ConcurrentRangeReads:   6,
				}
				target, err := openTreeDBTarget(ctx, cfg)
				if err != nil {
					t.Fatalf("openTreeDBTarget: %v", err)
				}
				defer func() { _ = target.cleanup(context.Background()) }()

				res, err := runBenchmark(ctx, cfg, target, nil)
				if err != nil {
					t.Fatalf("runBenchmark: %v", err)
				}
				seen := make(map[string]bool, len(res.Phases))
				for _, p := range res.Phases {
					seen[p.Name] = true
					if p.Operations <= 0 || p.OpsPerSecond <= 0 {
						t.Fatalf("phase %s invalid metrics: ops=%d ops/s=%v", p.Name, p.Operations, p.OpsPerSecond)
					}
				}
				for _, want := range []string{"age_range_scan_limit_10", "concurrent_age_range_scan_limit_10_r2"} {
					if !seen[want] {
						t.Fatalf("missing expected phase %q in result phases %v", want, seen)
					}
				}
			})
		}
	}
}
