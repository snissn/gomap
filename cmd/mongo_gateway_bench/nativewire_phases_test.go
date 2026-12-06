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

func TestNativeWireSetUpdateMutationDistinctAcrossWorkerCounts(t *testing.T) {
	const (
		docCount         = 100000
		concurrentWrites = 100000
		op               = 42
		ordinal          = 7
	)

	// Verify non-concurrent field contract (non-indexed).
	nonConc := nativeWireSetUpdateMutation(op, ordinal, docCount, false, false, nil)
	if len(nonConc.Ops) != 2 {
		t.Fatalf("non-concurrent non-indexed mutation ops=%d, want 2 (%+v)", len(nonConc.Ops), nonConc.Ops)
	}
	if nonConc.Ops[0].Path != "updated" || nonConc.Ops[0].Value.Kind != collections.FieldValueBool || !nonConc.Ops[0].Value.Bool {
		t.Fatalf("non-concurrent op[0]=%+v, want updated=true", nonConc.Ops[0])
	}
	if nonConc.Ops[1].Path != "update_seq" || nonConc.Ops[1].Value.Kind != collections.FieldValueInt64 || nonConc.Ops[1].Value.Int64 != op {
		t.Fatalf("non-concurrent op[1]=%+v, want update_seq=%d", nonConc.Ops[1], op)
	}

	// Verify concurrent field contract produces distinct mutations across w=1,2,4,8,16,32
	// even when ConcurrentWrites=100000 is divisible by 1000.
	seenSeqs := make(map[int64]int)
	for _, w := range []int{1, 2, 4, 8, 16, 32} {
		effOp := concurrentUpdateOperation(op, w, concurrentWrites)
		mut := nativeWireSetUpdateMutation(effOp, ordinal, docCount, true, false, nil)
		if len(mut.Ops) != 2 {
			t.Fatalf("w=%d concurrent non-indexed mutation ops=%d, want 2 (%+v)", w, len(mut.Ops), mut.Ops)
		}
		if mut.Ops[0].Path != "concurrent_updated" || mut.Ops[0].Value.Kind != collections.FieldValueBool || !mut.Ops[0].Value.Bool {
			t.Fatalf("w=%d op[0]=%+v, want concurrent_updated=true", w, mut.Ops[0])
		}
		if mut.Ops[1].Path != "concurrent_update_seq" || mut.Ops[1].Value.Kind != collections.FieldValueInt64 || mut.Ops[1].Value.Int64 != int64(effOp) {
			t.Fatalf("w=%d op[1]=%+v, want concurrent_update_seq=%d", w, mut.Ops[1], effOp)
		}
		if prevW, dup := seenSeqs[mut.Ops[1].Value.Int64]; dup {
			t.Fatalf("w=%d duplicated concurrent_update_seq=%d from w=%d", w, mut.Ops[1].Value.Int64, prevW)
		}
		seenSeqs[mut.Ops[1].Value.Int64] = w
	}

	// Verify indexed field mutation adds city only when updateIndexedField is true.
	withCity := nativeWireSetUpdateMutation(op, ordinal, docCount, true, true, []string{"city-a", "city-b"})
	if len(withCity.Ops) != 3 || withCity.Ops[2].Path != "city" || withCity.Ops[2].Value.Kind != collections.FieldValueString || withCity.Ops[2].Value.Str == "" {
		t.Fatalf("indexed mutation=%+v, want 3rd op setting non-empty city", withCity.Ops)
	}
}
