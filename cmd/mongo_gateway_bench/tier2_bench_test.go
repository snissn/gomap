package main

import (
	"context"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
)

func TestParseTier2Phases(t *testing.T) {
	empty, err := parseTier2Phases("")
	if err != nil {
		t.Fatalf("parseTier2Phases(empty): %v", err)
	}
	if len(empty) != 0 {
		t.Fatalf("got %d empty phases, want 0", len(empty))
	}

	phases, err := parseTier2Phases("baseline")
	if err != nil {
		t.Fatalf("parseTier2Phases(baseline): %v", err)
	}
	if len(phases) != len(tier2BaselinePhases) {
		t.Fatalf("got %d baseline phases, want %d", len(phases), len(tier2BaselinePhases))
	}

	all, err := parseTier2Phases("all")
	if err != nil {
		t.Fatalf("parseTier2Phases(all): %v", err)
	}
	if len(all) != len(tier2AllPhases) {
		t.Fatalf("got %d all phases, want %d", len(all), len(tier2AllPhases))
	}

	dedup, err := parseTier2Phases("tier2_regex_anchored, tier2_regex_anchored, tier2_or_negation")
	if err != nil {
		t.Fatalf("parseTier2Phases(dedup): %v", err)
	}
	if len(dedup) != 2 {
		t.Fatalf("got %d dedup phases, want 2", len(dedup))
	}

	if _, err := parseTier2Phases("tier2_not_a_real_phase"); err == nil {
		t.Fatalf("expected error for unknown tier2 phase")
	}
}

func TestTier2QueryHelpersEdgeCases(t *testing.T) {
	if _, want := tier2RegexAnchoredQuery(0, 0); want != 0 {
		t.Fatalf("tier2RegexAnchoredQuery(0, 0) want=%d, expected 0", want)
	}
	if _, want := tier2RegexAnchoredQuery(0, 5); want != 5 {
		t.Fatalf("tier2RegexAnchoredQuery(0, 5) want=%d, expected 5", want)
	}
	if _, _, want := tier2ElemMatchQuery(0, 0, tier2ScanResultLimit); want != 0 {
		t.Fatalf("tier2ElemMatchQuery(0, 0) want=%d, expected 0", want)
	}
	if _, _, want := tier2ElemMatchQuery(0, 64, tier2ScanResultLimit); want != 4 {
		t.Fatalf("tier2ElemMatchQuery(0, 64) want=%d, expected 4", want)
	}
	if _, _, _, want := tier2TypeSizeAllQuery(0, 0, tier2ScanResultLimit); want != 0 {
		t.Fatalf("tier2TypeSizeAllQuery(0, 0) want=%d, expected 0", want)
	}
	if _, _, _, _, _, want := tier2OrNegationQuery(0, 0, tier2ScanResultLimit); want != 0 {
		t.Fatalf("tier2OrNegationQuery(0, 0) want=%d, expected 0", want)
	}
}

func TestTier2QueryPredicateParityAcrossAllTreeDBTargets(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	cases := []struct {
		name       string
		clientMode string
		format     collections.DocumentFormat
	}{
		{
			name:       "treedb_mongo_bson",
			clientMode: clientModeDriverCommandRaw,
			format:     collections.DocumentFormatBSON,
		},
		{
			name:       "treedb_native_bson",
			clientMode: clientModeNativeWireTCP,
			format:     collections.DocumentFormatBSON,
		},
		{
			name:       "treedb_native_json",
			clientMode: clientModeNativeWireTCP,
			format:     collections.DocumentFormatJSON,
		},
		{
			name:       "treedb_native_template_v1",
			clientMode: clientModeNativeWireTCP,
			format:     collections.DocumentFormatTemplateV1,
		},
		{
			name:       "treedb_direct_bson",
			clientMode: clientModeDirect,
			format:     collections.DocumentFormatBSON,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := parseConfig([]string{
				"-target", "treedb",
				"-client-mode", tc.clientMode,
				"-treedb-document-format", string(tc.format),
				"-documents", "128",
				"-batch-size", "32",
				"-reads", "8",
				"-range-reads", "4",
				"-updates", "8",
				"-deletes", "0",
				"-secondary-indexes", "2",
				"-range-index",
				"-tier2-phases", "all",
				"-tier2-ops", "32",
			})
			if err != nil {
				t.Fatalf("parseConfig: %v", err)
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
			for _, want := range tier2AllPhases {
				p, ok := gotPhases[want]
				if !ok {
					t.Fatalf("missing Tier 2 phase %q in result", want)
				}
				if p.Operations != 32 {
					t.Fatalf("Tier 2 phase %q recorded %d ops, want 32", want, p.Operations)
				}
				if p.OpsPerSecond <= 0 {
					t.Fatalf("Tier 2 phase %q recorded ops/sec=%v, want > 0", want, p.OpsPerSecond)
				}
			}
		})
	}
}
