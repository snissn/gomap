package typedcolumn

import (
	"fmt"
	"math"
	"slices"
	"testing"
)

type dynamicTopKTestRow struct {
	did   string
	kind  string
	op    string
	event string
	ts    int64
}

func buildDynamicTopKBaseReader(t *testing.T, rawParts [][]dynamicTopKTestRow) *QueryReadyBaseDeltaReader {
	t.Helper()
	var baseParts []QueryReadyBasePartInput
	totalRows := 0
	for p, rows := range rawParts {
		n := len(rows)
		totalRows += n
		ids := make([]int64, n)
		event := make([]string, n)
		did := make([]string, n)
		kind := make([]string, n)
		op := make([]string, n)
		times := make([]int64, n)
		for i, r := range rows {
			ids[i] = int64(p+1)*1_000_000 + int64(i)
			event[i] = r.event
			did[i] = r.did
			kind[i] = r.kind
			op[i] = r.op
			times[i] = r.ts
		}
		baseParts = append(baseParts, QueryReadyBasePartInput{
			SourceGeneration: 1,
			Image:            queryReadyJSONBenchImageWithGranules(t, uint64(9801+p), ids, event, did, kind, op, times, 64),
		})
	}
	built, err := BuildQueryReadyBaseGeneration(queryReadyBaseTestIdentity(1), baseParts)
	if err != nil {
		t.Fatalf("BuildQueryReadyBaseGeneration: %v", err)
	}
	base, err := OpenQueryReadyBaseGeneration(built.Bytes, queryReadyBaseTestIdentity(1))
	if err != nil {
		t.Fatalf("OpenQueryReadyBaseGeneration: %v", err)
	}
	reader, err := NewQueryReadyBaseDeltaReader(base, nil, QueryReadyBaseDeltaOptions{
		SnapshotGeneration: 1,
		Bound:              QueryReadyDeltaBoundPolicy{MaxVisibleGenerations: 1, MaxAccumulatedDeltaParts: 1, MaxRows: int64(totalRows), MaxBytes: 1 << 28},
	})
	if err != nil {
		t.Fatalf("NewQueryReadyBaseDeltaReader: %v", err)
	}
	return reader
}

func referenceGroupMinMaxTopK(parts [][]dynamicTopKTestRow, isMin bool, topK int, skipEmpty bool, filterPost bool) []QueryReadyOperatorGroup {
	best := make(map[string]int64)
	for _, rows := range parts {
		for _, r := range rows {
			if filterPost && (r.kind != "commit" || r.op != "create" || r.event != "app.bsky.feed.post") {
				continue
			}
			if skipEmpty && r.did == "" {
				continue
			}
			if cur, ok := best[r.did]; !ok || (isMin && r.ts < cur) || (!isMin && r.ts > cur) {
				best[r.did] = r.ts
			}
		}
	}
	out := make([]QueryReadyOperatorGroup, 0, len(best))
	for k, v := range best {
		out = append(out, QueryReadyOperatorGroup{Key: k, Int64: v})
	}
	slices.SortFunc(out, func(a, b QueryReadyOperatorGroup) int {
		if a.Int64 != b.Int64 {
			if isMin {
				if a.Int64 < b.Int64 {
					return -1
				}
				return 1
			}
			if a.Int64 > b.Int64 {
				return -1
			}
			return 1
		}
		if a.Key < b.Key {
			return -1
		}
		if a.Key > b.Key {
			return 1
		}
		return 0
	})
	if len(out) > topK {
		out = out[:topK]
	}
	return out
}

func TestQueryReadyDynamicTopKMinMax_ParityTiesEdgesAndPruning(t *testing.T) {
	// Build 12 parts with intentionally reversed time ranges, ties at cutoff,
	// improving mins for duplicate groups, empty dids, and disjoint ranges so
	// best-first zone-map ordering picks the optimal part first and prunes the rest.
	rawParts := make([][]dynamicTopKTestRow, 12)
	for p := 0; p < 12; p++ {
		baseTS := int64(11-p) * 1_000_000
		rows := make([]dynamicTopKTestRow, 0, 200)
		for i := 0; i < 200; i++ {
			did := fmt.Sprintf("did:plc:p%02d_u%03d", p, i%50)
			if i%37 == 0 {
				did = ""
			}
			ev := "app.bsky.feed.post"
			if i%3 == 0 {
				ev = "app.bsky.feed.like"
			}
			ts := baseTS + int64(i)*10
			// Deliberate 4-way tie at K=3 boundary across part 11 and part 10,
			// plus an improving min for tie_3 in part 10.
			if p == 11 && i >= 1 && i <= 3 {
				ts = 500
				did = fmt.Sprintf("did:plc:tie_%d", i)
				ev = "app.bsky.feed.post"
			}
			if p == 10 && i == 1 {
				ts = 500
				did = "did:plc:tie_0" // lexicographically smaller than tie_1..3
				ev = "app.bsky.feed.post"
			}
			if p == 10 && i == 2 {
				ts = 400
				did = "did:plc:tie_3" // improves tie_3 below 500
				ev = "app.bsky.feed.post"
			}
			rows = append(rows, dynamicTopKTestRow{
				did:   did,
				kind:  "commit",
				op:    "create",
				event: ev,
				ts:    ts,
			})
		}
		rawParts[p] = rows
	}

	edgePart := []dynamicTopKTestRow{
		{did: "did:plc:edge_max", kind: "commit", op: "create", event: "app.bsky.feed.post", ts: math.MaxInt64},
		{did: "did:plc:edge_min", kind: "commit", op: "create", event: "app.bsky.feed.post", ts: math.MinInt64},
	}

	t.Run("ZoneMapPruningAndTies", func(t *testing.T) {
		reader := buildDynamicTopKBaseReader(t, rawParts)
		for _, tc := range []struct {
			name  string
			kind  QueryReadyOperatorKind
			order QueryReadyOperatorOrder
			isMin bool
			topK  int
		}{
			{"min_top3", QueryReadyOperatorGroupMinInt64, QueryReadyOrderInt64Asc, true, 3},
			{"min_top5", QueryReadyOperatorGroupMinInt64, QueryReadyOrderInt64Asc, true, 5},
			{"max_top3", QueryReadyOperatorGroupMaxInt64, QueryReadyOrderInt64Desc, false, 3},
		} {
			t.Run(tc.name, func(t *testing.T) {
				req := QueryReadyOperatorRequest{
					Kind:              tc.kind,
					GroupColumn:       "did",
					ValueColumn:       "time_us",
					TopK:              tc.topK,
					Order:             tc.order,
					SkipEmptyGroupKey: true,
					Predicates:        queryReadyPostPredicates(),
				}
				op, err := PrepareQueryReadyOperator(reader, req)
				if err != nil {
					t.Fatalf("PrepareQueryReadyOperator: %v", err)
				}
				if op.int64Values != nil || op.fusedSeen != nil || op.fusedMin != nil {
					t.Fatalf("dynamic Top-K should not allocate full-cardinality scratch arrays")
				}
				want := referenceGroupMinMaxTopK(rawParts, tc.isMin, tc.topK, true, true)
				totalRows := 12 * 200
				for run := 0; run < 3; run++ {
					res, err := op.Run()
					if err != nil {
						t.Fatalf("Run %d: %v", run, err)
					}
					if !slices.Equal(res.Groups, want) {
						t.Fatalf("run %d groups mismatch:\ngot =%+v\nwant=%+v", run, res.Groups, want)
					}
					// Best-first zone-map pruning + threshold pushdown must skip the
					// majority of parts/translations compared to a full 12-part scan.
					if res.Stats.CodeTranslations >= totalRows/2 {
						t.Fatalf("expected dynamic Top-K pruning to skip translations: translated=%d rowsScanned=%d totalRows=%d",
							res.Stats.CodeTranslations, res.Stats.RowsScanned, totalRows)
					}
				}
			})
		}
	})

	t.Run("Int64MinMaxEdgeValuesAndFewGroups", func(t *testing.T) {
		reader := buildDynamicTopKBaseReader(t, [][]dynamicTopKTestRow{edgePart})
		for _, tc := range []struct {
			name  string
			kind  QueryReadyOperatorKind
			order QueryReadyOperatorOrder
			isMin bool
			topK  int
		}{
			{"min_top5_fewer_than_k", QueryReadyOperatorGroupMinInt64, QueryReadyOrderInt64Asc, true, 5},
			{"max_top5_fewer_than_k", QueryReadyOperatorGroupMaxInt64, QueryReadyOrderInt64Desc, false, 5},
			{"min_top1", QueryReadyOperatorGroupMinInt64, QueryReadyOrderInt64Asc, true, 1},
			{"max_top1", QueryReadyOperatorGroupMaxInt64, QueryReadyOrderInt64Desc, false, 1},
		} {
			req := QueryReadyOperatorRequest{
				Kind:              tc.kind,
				GroupColumn:       "did",
				ValueColumn:       "time_us",
				TopK:              tc.topK,
				Order:             tc.order,
				SkipEmptyGroupKey: true,
				Predicates:        queryReadyPostPredicates(),
			}
			op, err := PrepareQueryReadyOperator(reader, req)
			if err != nil {
				t.Fatalf("%s Prepare: %v", tc.name, err)
			}
			res, err := op.Run()
			if err != nil {
				t.Fatalf("%s Run: %v", tc.name, err)
			}
			want := referenceGroupMinMaxTopK([][]dynamicTopKTestRow{edgePart}, tc.isMin, tc.topK, true, true)
			if !slices.Equal(res.Groups, want) {
				t.Fatalf("%s mismatch:\ngot =%+v\nwant=%+v", tc.name, res.Groups, want)
			}
		}
	})

	t.Run("ConstantValueHighCardinalityTiesBounded", func(t *testing.T) {
		const nGroups = 2000
		rows := make([]dynamicTopKTestRow, nGroups)
		for i := 0; i < nGroups; i++ {
			// Reverse lexicographic insertion order so earlier groups are replaced by smaller keys.
			rows[i] = dynamicTopKTestRow{
				did:   fmt.Sprintf("did:plc:const_%05d", nGroups-1-i),
				kind:  "commit",
				op:    "create",
				event: "app.bsky.feed.post",
				ts:    1725500000000000,
			}
		}
		reader := buildDynamicTopKBaseReader(t, [][]dynamicTopKTestRow{rows})
		req := QueryReadyOperatorRequest{
			Kind:              QueryReadyOperatorGroupMinInt64,
			GroupColumn:       "did",
			ValueColumn:       "time_us",
			TopK:              5,
			Order:             QueryReadyOrderInt64Asc,
			SkipEmptyGroupKey: true,
			Predicates:        queryReadyPostPredicates(),
		}
		op, err := PrepareQueryReadyOperator(reader, req)
		if err != nil {
			t.Fatalf("Prepare: %v", err)
		}
		res, err := op.Run()
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		want := referenceGroupMinMaxTopK([][]dynamicTopKTestRow{rows}, true, 5, true, true)
		if !slices.Equal(res.Groups, want) {
			t.Fatalf("constant-value ties mismatch:\ngot =%+v\nwant=%+v", res.Groups, want)
		}
		if res.Stats.GroupsConsidered > 5 {
			t.Fatalf("expected bounded candidate retention <= TopK (5), got GroupsConsidered=%d", res.Stats.GroupsConsidered)
		}
	})
}
