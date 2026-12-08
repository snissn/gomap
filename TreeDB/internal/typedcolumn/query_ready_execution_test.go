package typedcolumn

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
)

func TestQueryReadyGenerationOpenBuildsExecutionDomainsExactlyOnce(t *testing.T) {
	requireQueryReadyGenerationFileOpen(t)
	image := queryReadyJSONBenchImage(t, 8999,
		[]int64{1, 2, 3},
		[]string{"post", "like", "post"},
		[]string{"did:1", "did:2", "did:1"},
		[]string{"commit", "commit", "identity"},
		[]string{"create", "delete", "create"},
		[]int64{11, 22, 33},
	)
	identity := queryReadyBaseTestIdentity(1)
	built, err := BuildQueryReadyBaseGeneration(identity, []QueryReadyBasePartInput{{SourceGeneration: 1, Image: image}})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "base.qrbg")
	if err := os.WriteFile(path, built.Bytes, 0o600); err != nil {
		t.Fatal(err)
	}
	key := QueryReadyGenerationOpenKey{Identity: identity, ManifestHash: sha256.Sum256([]byte("open-execution-domains"))}
	cache := NewQueryReadyGenerationOpenCache(key)
	t.Cleanup(func() { _ = cache.Close() })
	prepared, err := cache.Open(QueryReadyGenerationOpenFiles{
		Key:                key,
		Base:               QueryReadyGenerationFile{Path: path, Identity: identity, Kind: QueryReadyGenerationBase},
		SnapshotGeneration: identity.Generation,
		Bound:              QueryReadyDeltaBoundPolicy{MaxVisibleGenerations: 1, MaxAccumulatedDeltaParts: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	before := cache.Stats()
	if before.PartsDecoded != 1 || before.DomainsConstructed != 0 || before.PayloadBytesDecoded != 0 || before.WholePartDecodesDuringOpen != 0 {
		t.Fatalf("open stats=%+v", before)
	}
	requests := []QueryReadyOperatorRequest{
		{Kind: QueryReadyOperatorGroupCount, GroupColumn: "event"},
		{Kind: QueryReadyOperatorSumSecondOfDaySquare, ValueColumn: "time_us"},
	}
	for repeat := 0; repeat < 3; repeat++ {
		for _, request := range requests {
			runner, err := prepared.PrepareOperator(request)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := runner.Run(); err != nil {
				t.Fatal(err)
			}
		}
	}
	after := cache.Stats()
	if after.PartsDecoded != before.PartsDecoded || after.PayloadBytesDecoded != before.PayloadBytesDecoded || after.DomainsConstructed != before.DomainsConstructed || after.WholePartDecodesAfterOpen != 0 {
		t.Fatalf("query preparation rebuilt open state: before=%+v after=%+v", before, after)
	}
	if got := prepared.execution.Stats().GlobalDictionaryConstructions; got != 1 {
		t.Fatalf("lazy GlobalDictionaryConstructions=%d want 1 (only event, cached across repeats)", got)
	}
}

func TestQueryReadyBaseDeltaJSONBenchQ1ToQ5Parity(t *testing.T) {
	reader := queryReadyJSONBenchReader(t)
	base, delta := queryReadyJSONBenchBase(t), queryReadyJSONBenchDelta(t)
	consolidatedBuild, err := ConsolidateQueryReadyBaseDelta(base, []*QueryReadyDeltaGeneration{delta}, 2)
	if err != nil {
		t.Fatal(err)
	}
	consolidated, err := OpenQueryReadyConsolidatedBaseGeneration(consolidatedBuild.Bytes, queryReadyBaseTestIdentity(2))
	if err != nil {
		t.Fatal(err)
	}
	consolidatedReader, err := NewQueryReadyConsolidatedBaseDeltaReader(consolidated, nil, QueryReadyBaseDeltaOptions{
		SnapshotGeneration: 2,
		Bound:              QueryReadyDeltaBoundPolicy{MaxVisibleGenerations: 4, MaxAccumulatedDeltaParts: 4, MaxRows: 64, MaxBytes: 1 << 20},
	})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		req  QueryReadyOperatorRequest
		want []QueryReadyOperatorGroup
	}{
		{
			name: "q1",
			req:  QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupCount, GroupColumn: "event"},
			want: []QueryReadyOperatorGroup{{Key: "app.bsky.feed.follow", Count: 1}, {Key: "app.bsky.feed.post", Count: 4}, {Key: "app.bsky.feed.repost", Count: 1}},
		},
		{
			name: "q2",
			req: QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupCountAndDistinct, GroupColumn: "event", DistinctColumn: "did", Predicates: []QueryReadyStringPredicate{
				{Column: "kind", Values: []string{"commit"}}, {Column: "operation", Values: []string{"create"}},
			}},
			want: []QueryReadyOperatorGroup{{Key: "app.bsky.feed.post", Count: 4, DistinctCount: 2}, {Key: "app.bsky.feed.repost", Count: 1, DistinctCount: 1}},
		},
		{
			name: "q2-distinct-only",
			req: QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupCountDistinct, GroupColumn: "event", DistinctColumn: "did", Predicates: []QueryReadyStringPredicate{
				{Column: "kind", Values: []string{"commit"}}, {Column: "operation", Values: []string{"create"}},
			}},
			want: []QueryReadyOperatorGroup{{Key: "app.bsky.feed.post", Count: 2}, {Key: "app.bsky.feed.repost", Count: 1}},
		},
		{
			name: "q3",
			req: QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupHourCount, GroupColumn: "event", ValueColumn: "time_us", Predicates: []QueryReadyStringPredicate{
				{Column: "kind", Values: []string{"commit"}}, {Column: "operation", Values: []string{"create"}},
				{Column: "event", Values: []string{"app.bsky.feed.post", "app.bsky.feed.repost", "app.bsky.feed.like"}},
			}},
			want: []QueryReadyOperatorGroup{
				{Key: "app.bsky.feed.post", Hour: 1, Count: 1},
				{Key: "app.bsky.feed.post", Hour: 7, Count: 1},
				{Key: "app.bsky.feed.post", Hour: 8, Count: 1},
				{Key: "app.bsky.feed.post", Hour: 9, Count: 1},
				{Key: "app.bsky.feed.repost", Hour: 6, Count: 1},
			},
		},
		{
			name: "q3-hour-only",
			req:  QueryReadyOperatorRequest{Kind: QueryReadyOperatorHourCount, ValueColumn: "time_us"},
			want: []QueryReadyOperatorGroup{
				{Hour: 1, Count: 1}, {Hour: 5, Count: 1}, {Hour: 6, Count: 1},
				{Hour: 7, Count: 1}, {Hour: 8, Count: 1}, {Hour: 9, Count: 1},
			},
		},
		{
			name: "q4",
			req:  QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupMinInt64, GroupColumn: "did", ValueColumn: "time_us", TopK: 3, Order: QueryReadyOrderInt64Asc, SkipEmptyGroupKey: true, Predicates: queryReadyPostPredicates()},
			want: []QueryReadyOperatorGroup{{Key: "alice", Int64: 3_600_000_000}, {Key: "dave", Int64: 28_800_000_000}},
		},
		{
			name: "q4b",
			req:  QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupMaxInt64, GroupColumn: "did", ValueColumn: "time_us", TopK: 3, Order: QueryReadyOrderInt64Desc, SkipEmptyGroupKey: true, Predicates: queryReadyPostPredicates()},
			want: []QueryReadyOperatorGroup{{Key: "alice", Int64: 32_400_000_000}, {Key: "dave", Int64: 28_800_000_000}},
		},
		{
			name: "q5",
			req:  QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupInt64Span, GroupColumn: "did", ValueColumn: "time_us", TopK: 3, Order: QueryReadyOrderInt64Desc, SkipEmptyGroupKey: true, Predicates: queryReadyPostPredicates()},
			want: []QueryReadyOperatorGroup{{Key: "alice", Int64: 28_800_000_000}, {Key: "dave", Int64: 0}},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for _, prepared := range []struct {
				name   string
				reader *QueryReadyBaseDeltaReader
			}{{"base-plus-delta", reader}, {"post-consolidation", consolidatedReader}} {
				runner, err := PrepareQueryReadyOperator(prepared.reader, tc.req)
				if err != nil {
					t.Fatalf("%s prepare: %v", prepared.name, err)
				}
				got, err := runner.Run()
				if err != nil {
					t.Fatalf("%s run: %v", prepared.name, err)
				}
				if !slices.Equal(got.Groups, tc.want) {
					t.Fatalf("%s groups=%+v want %+v", prepared.name, got.Groups, tc.want)
				}
				if got.Stats.EncodedBaseDeltaExecutions != 1 || got.Stats.DocumentMaterializations != 0 || got.Stats.LegacyScanFallbacks != 0 || got.Stats.RowsVisible != 6 {
					t.Fatalf("%s stats=%+v", prepared.name, got.Stats)
				}
				wantFused := tc.name == "q4" || tc.name == "q4b" || tc.name == "q5"
				if gotFused := got.Stats.FusedPredicateReductionExecutions == 1; gotFused != wantFused {
					t.Fatalf("%s fused predicate/reduction=%v want %v stats=%+v", prepared.name, gotFused, wantFused, got.Stats)
				}
				// Sub-millisecond fixtures can legitimately measure as zero on
				// Windows' coarser monotonic clock. Route and work counters are
				// the deterministic proof that fused execution ran.
				if wantFused && (got.Stats.FusedPredicateReductionWorkers != 1 || got.Stats.DecodedBlocks == 0) {
					t.Fatalf("%s fused predicate/reduction work counters missing stats=%+v", prepared.name, got.Stats)
				}
				if wantFused && got.Stats.FusedPredicateReductionNanos > 0 &&
					got.Stats.BaseScanNanos+got.Stats.DeltaMergeNanos < got.Stats.FusedPredicateReductionNanos {
					t.Fatalf("%s public scan timing omits decoded fused interval stats=%+v", prepared.name, got.Stats)
				}
			}
		})
	}
}

func TestQueryReadyExecutionTreatsMissingDictionaryAsEmptyForAllNullNullableColumn(t *testing.T) {
	opts := Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone},
			{Name: "group", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingNullableInt64, Compression: CompressionNone, Cardinality: 0},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 2},
	}
	part, err := BuildColumnPart(9051, opts, Batch{
		Rows:     2,
		Columns:  map[string][]int64{"id": {1, 2}, "group": {0, 0}},
		Nulls:    map[string][]bool{"group": {true, true}},
		Defaults: map[string][]bool{"group": {false, false}},
	})
	if err != nil {
		t.Fatal(err)
	}
	image, err := BuildColumnPartImage(part, ColumnPartImageOptions{Dictionaries: map[string]map[string]int64{}})
	if err != nil {
		t.Fatal(err)
	}
	built, err := BuildQueryReadyBaseGeneration(queryReadyBaseTestIdentity(1), []QueryReadyBasePartInput{{SourceGeneration: 1, Image: image}})
	if err != nil {
		t.Fatal(err)
	}
	base, err := OpenQueryReadyBaseGeneration(built.Bytes, queryReadyBaseTestIdentity(1))
	if err != nil {
		t.Fatal(err)
	}
	reader, err := NewQueryReadyBaseDeltaReader(base, nil, QueryReadyBaseDeltaOptions{SnapshotGeneration: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name string
		req  QueryReadyOperatorRequest
	}{
		{name: "group", req: QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupCount, GroupColumn: "group"}},
		{name: "predicate", req: QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupCount, GroupColumn: "group", Predicates: []QueryReadyStringPredicate{{Column: "group", Values: []string{""}}}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			runner, err := PrepareQueryReadyOperator(reader, test.req)
			if err != nil {
				t.Fatal(err)
			}
			result, err := runner.Run()
			if err != nil {
				t.Fatal(err)
			}
			want := []QueryReadyOperatorGroup{{Key: "", Count: 2}}
			if !slices.Equal(result.Groups, want) {
				t.Fatalf("groups=%+v want %+v", result.Groups, want)
			}
		})
	}
}

func TestQueryReadyExecutionPreservesPhysicalOrderingWithoutTopK(t *testing.T) {
	tests := []struct {
		name string
		req  QueryReadyOperatorRequest
		want []QueryReadyOperatorGroup
	}{
		{
			name: "group count by key",
			req:  QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupCount, GroupColumn: "event"},
			want: []QueryReadyOperatorGroup{
				{Key: "app.bsky.feed.follow", Count: 1},
				{Key: "app.bsky.feed.post", Count: 4},
				{Key: "app.bsky.feed.repost", Count: 1},
			},
		},
		{
			name: "group hour by key then hour",
			req: QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupHourCount, GroupColumn: "event", ValueColumn: "time_us", Predicates: []QueryReadyStringPredicate{
				{Column: "kind", Values: []string{"commit"}}, {Column: "operation", Values: []string{"create"}},
				{Column: "event", Values: []string{"app.bsky.feed.post", "app.bsky.feed.repost", "app.bsky.feed.like"}},
			}},
			want: []QueryReadyOperatorGroup{
				{Key: "app.bsky.feed.post", Hour: 1, Count: 1},
				{Key: "app.bsky.feed.post", Hour: 7, Count: 1},
				{Key: "app.bsky.feed.post", Hour: 8, Count: 1},
				{Key: "app.bsky.feed.post", Hour: 9, Count: 1},
				{Key: "app.bsky.feed.repost", Hour: 6, Count: 1},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			runner, err := PrepareQueryReadyOperator(queryReadyJSONBenchReader(t), tc.req)
			if err != nil {
				t.Fatal(err)
			}
			result, err := runner.Run()
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(result.Groups, tc.want) {
				t.Fatalf("groups=%+v want %+v", result.Groups, tc.want)
			}
		})
	}
}

func TestQueryReadyBaseDeltaQExprParityWithoutPrecomputedAnswer(t *testing.T) {
	runner, err := PrepareQueryReadyOperator(queryReadyJSONBenchReader(t), QueryReadyOperatorRequest{Kind: QueryReadyOperatorSumSecondOfDaySquare, ValueColumn: "time_us"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := runner.Run()
	if err != nil {
		t.Fatal(err)
	}
	want := int64(3_600*3_600 + 21_600*21_600 + 25_200*25_200 + 18_000*18_000 + 28_800*28_800 + 32_400*32_400)
	if !slices.Equal(result.Groups, []QueryReadyOperatorGroup{{Count: 6, Int64: want}}) {
		t.Fatalf("groups=%+v want sum=%d", result.Groups, want)
	}
	if result.Stats.PrecomputedAnswers != 0 || result.Stats.RowsMatched != 6 {
		t.Fatalf("stats=%+v", result.Stats)
	}
}

func TestQueryReadySumSecondOfDaySquareOmitsEmptyResult(t *testing.T) {
	runner, err := PrepareQueryReadyOperator(queryReadyJSONBenchReader(t), QueryReadyOperatorRequest{
		Kind:        QueryReadyOperatorSumSecondOfDaySquare,
		ValueColumn: "time_us",
		Predicates:  []QueryReadyStringPredicate{{Column: "kind", Values: []string{"no-such-kind"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	result, err := runner.Run()
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Groups) != 0 || result.Stats.RowsMatched != 0 {
		t.Fatalf("empty expression result=%+v", result)
	}
}

func TestQueryReadySumSecondOfDaySquareChecksOverflow(t *testing.T) {
	const secondOfDay = int64(86_399)
	term := secondOfDay * secondOfDay
	sum := int64(math.MaxInt64) - term + 1
	wantSum := sum
	runner := &QueryReadyOperator{request: QueryReadyOperatorRequest{Kind: QueryReadyOperatorSumSecondOfDaySquare}, valueProjected: 0}
	part := &queryReadyExecutionPart{values: [][]int64{{secondOfDay * 1_000_000}}}
	if err := runner.reduceRow(0, part, 0, &sum, &QueryReadyExecutionStats{}); err == nil {
		t.Fatal("expected expression sum overflow")
	}
	if sum != wantSum {
		t.Fatalf("overflow mutated sum=%d want %d", sum, wantSum)
	}
}

func TestQueryReadyGroupHourNormalizesNegativeTimestamps(t *testing.T) {
	image := queryReadyJSONBenchImage(t, 9003,
		[]int64{1, 2, 3, 4},
		[]string{"event", "event", "event", "event"},
		[]string{"did", "did", "did", "did"},
		[]string{"commit", "commit", "commit", "commit"},
		[]string{"create", "create", "create", "create"},
		[]int64{-1, -1_000_000, -3_599_000_000, -86_400_000_000})
	built, err := BuildQueryReadyBaseGeneration(queryReadyBaseTestIdentity(1), []QueryReadyBasePartInput{{SourceGeneration: 1, Image: image}})
	if err != nil {
		t.Fatal(err)
	}
	base, err := OpenQueryReadyBaseGeneration(built.Bytes, queryReadyBaseTestIdentity(1))
	if err != nil {
		t.Fatal(err)
	}
	reader, err := NewQueryReadyBaseDeltaReader(base, nil, QueryReadyBaseDeltaOptions{SnapshotGeneration: 1})
	if err != nil {
		t.Fatal(err)
	}
	runner, err := PrepareQueryReadyOperator(reader, QueryReadyOperatorRequest{
		Kind: QueryReadyOperatorGroupHourCount, GroupColumn: "event", ValueColumn: "time_us",
	})
	if err != nil {
		t.Fatal(err)
	}
	result, err := runner.Run()
	if err != nil {
		t.Fatal(err)
	}
	want := []QueryReadyOperatorGroup{{Key: "event", Hour: 0, Count: 1}, {Key: "event", Hour: 23, Count: 3}}
	if !slices.Equal(result.Groups, want) {
		t.Fatalf("groups=%+v want %+v", result.Groups, want)
	}
	hourRunner, err := PrepareQueryReadyOperator(reader, QueryReadyOperatorRequest{Kind: QueryReadyOperatorHourCount, ValueColumn: "time_us"})
	if err != nil {
		t.Fatal(err)
	}
	hourResult, err := hourRunner.Run()
	if err != nil {
		t.Fatal(err)
	}
	hourWant := []QueryReadyOperatorGroup{{Hour: 0, Count: 1}, {Hour: 23, Count: 3}}
	if !slices.Equal(hourResult.Groups, hourWant) {
		t.Fatalf("hour groups=%+v want %+v", hourResult.Groups, hourWant)
	}
}

func TestQueryReadyGroupInt64SpanRejectsOverflow(t *testing.T) {
	image := queryReadyJSONBenchImage(t, 9004,
		[]int64{1, 2},
		[]string{"event", "event"},
		[]string{"did", "did"},
		[]string{"commit", "commit"},
		[]string{"create", "create"},
		[]int64{math.MinInt64, math.MaxInt64})
	built, err := BuildQueryReadyBaseGeneration(queryReadyBaseTestIdentity(1), []QueryReadyBasePartInput{{SourceGeneration: 1, Image: image}})
	if err != nil {
		t.Fatal(err)
	}
	base, err := OpenQueryReadyBaseGeneration(built.Bytes, queryReadyBaseTestIdentity(1))
	if err != nil {
		t.Fatal(err)
	}
	reader, err := NewQueryReadyBaseDeltaReader(base, nil, QueryReadyBaseDeltaOptions{SnapshotGeneration: 1})
	if err != nil {
		t.Fatal(err)
	}
	runner, err := PrepareQueryReadyOperator(reader, QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupInt64Span, GroupColumn: "did", ValueColumn: "time_us"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runner.Run(); err == nil || !strings.Contains(err.Error(), "span overflow") {
		t.Fatalf("span overflow err=%v", err)
	}
}

func TestQueryReadyExecutionAppliesUpdatesDeletesAndTombstones(t *testing.T) {
	runner, err := PrepareQueryReadyOperator(queryReadyJSONBenchReader(t), QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupCount, GroupColumn: "event"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := runner.Run()
	if err != nil {
		t.Fatal(err)
	}
	if result.Stats.RowsCandidate != 9 || result.Stats.RowsVisible != 6 || result.Stats.RowsSuperseded != 2 || result.Stats.RowsDeleted != 1 {
		t.Fatalf("visibility stats=%+v", result.Stats)
	}
}

func TestQueryReadyExecutionUsesNoDocumentOrLegacyScanFallback(t *testing.T) {
	runner, err := PrepareQueryReadyOperator(queryReadyJSONBenchReader(t), QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupCount, GroupColumn: "event"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := runner.Run()
	if err != nil {
		t.Fatal(err)
	}
	if result.Stats.DocumentMaterializations != 0 || result.Stats.LegacyScanFallbacks != 0 || result.Stats.Fallbacks != 0 {
		t.Fatalf("fallback stats=%+v", result.Stats)
	}
}

func TestQueryReadyHotExecutionAllocationBound(t *testing.T) {
	runner, err := PrepareQueryReadyOperator(queryReadyJSONBenchReader(t), QueryReadyOperatorRequest{
		Kind: QueryReadyOperatorGroupCountAndDistinct, GroupColumn: "event", DistinctColumn: "did",
		Predicates: []QueryReadyStringPredicate{{Column: "kind", Values: []string{"commit"}}, {Column: "operation", Values: []string{"create"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(100, func() {
		result, runErr := runner.Run()
		if runErr != nil || len(result.Groups) == 0 {
			panic("query-ready allocation probe failed")
		}
	})
	if allocs > 1 {
		t.Fatalf("hot execution allocations/run=%f want <=1", allocs)
	}
}

func TestQueryReadyNullableStringsPreserveEmptyNullAndMissingSemantics(t *testing.T) {
	opts := Options{SchemaVersion: 1, SchemaMode: ColumnSchemaFixed, Columns: []ColumnDefinition{
		{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone},
		{Name: "event", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingNullableInt64, Compression: CompressionNone, Cardinality: 2},
		{Name: "did", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingNullableInt64, Compression: CompressionNone, Cardinality: 2},
		{Name: "kind", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Compression: CompressionNone, Cardinality: 1},
		{Name: "operation", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Compression: CompressionNone, Cardinality: 1},
	}, LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}}, SortKey: SortKey{Columns: []SortKeyColumn{{Column: "id"}}}, PartPolicy: ColumnPartPolicy{RowsPerGranule: 2}}
	part, err := BuildColumnPart(9301, opts, Batch{Rows: 4,
		Columns:  map[string][]int64{"id": {1, 2, 3, 4}, "event": {0, 0, 0, 1}, "did": {0, 0, 0, 1}, "kind": {0, 0, 0, 0}, "operation": {0, 0, 0, 0}},
		Nulls:    map[string][]bool{"event": {false, false, true, false}, "did": {false, false, true, false}},
		Defaults: map[string][]bool{"event": {false, true, false, false}, "did": {false, true, false, false}},
	})
	if err != nil {
		t.Fatal(err)
	}
	image, err := BuildColumnPartImage(part, ColumnPartImageOptions{Dictionaries: map[string]map[string]int64{
		"event": {"post": 0, "": 1}, "did": {"alice": 0, "": 1}, "kind": {"commit": 0}, "operation": {"create": 0},
	}})
	if err != nil {
		t.Fatal(err)
	}
	built, err := BuildQueryReadyBaseGeneration(queryReadyBaseTestIdentity(1), []QueryReadyBasePartInput{{SourceGeneration: 1, Image: image}})
	if err != nil {
		t.Fatal(err)
	}
	base, err := OpenQueryReadyBaseGeneration(built.Bytes, queryReadyBaseTestIdentity(1))
	if err != nil {
		t.Fatal(err)
	}
	reader, err := NewQueryReadyBaseDeltaReader(base, nil, QueryReadyBaseDeltaOptions{SnapshotGeneration: 1, Bound: QueryReadyDeltaBoundPolicy{MaxVisibleGenerations: 1, MaxAccumulatedDeltaParts: 1, MaxRows: 4, MaxBytes: 1 << 20}})
	if err != nil {
		t.Fatal(err)
	}
	q1, err := PrepareQueryReadyOperator(reader, QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupCount, GroupColumn: "event"})
	if err != nil {
		t.Fatal(err)
	}
	q1Result, err := q1.Run()
	if err != nil {
		t.Fatal(err)
	}
	if want := []QueryReadyOperatorGroup{{Key: "", Count: 3}, {Key: "post", Count: 1}}; !slices.Equal(q1Result.Groups, want) {
		t.Fatalf("q1 groups=%+v want %+v", q1Result.Groups, want)
	}
	q2, err := PrepareQueryReadyOperator(reader, QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupCountAndDistinct, GroupColumn: "event", DistinctColumn: "did", Predicates: []QueryReadyStringPredicate{{Column: "kind", Values: []string{"commit"}}, {Column: "operation", Values: []string{"create"}}}})
	if err != nil {
		t.Fatal(err)
	}
	q2Result, err := q2.Run()
	if err != nil {
		t.Fatal(err)
	}
	if want := []QueryReadyOperatorGroup{{Key: "", Count: 3, DistinctCount: 1}, {Key: "post", Count: 1, DistinctCount: 1}}; !slices.Equal(q2Result.Groups, want) {
		t.Fatalf("q2 groups=%+v want %+v", q2Result.Groups, want)
	}
}

func TestQueryReadyEncodedPredicatesGroupingRandomizedDifferential(t *testing.T) {
	type row struct {
		event, did, kind, operation string
		timeUS                      int64
	}
	rng := rand.New(rand.NewSource(3699))
	events := []string{"", "post", "like", "repost", "follow"}
	dids := []string{"", "alice", "bob", "carol", "dave", "eve"}
	kinds := []string{"commit", "identity"}
	operations := []string{"create", "delete"}
	baseRows := make(map[int64]row)
	for id := int64(1); id <= 40; id++ {
		baseRows[id] = row{events[rng.Intn(len(events))], dids[rng.Intn(len(dids))], kinds[rng.Intn(len(kinds))], operations[rng.Intn(len(operations))], int64(rng.Intn(86_400)) * 1_000_000}
	}
	deltaRows := make(map[int64]row)
	for id := int64(1); id <= 10; id++ {
		deltaRows[id] = row{events[rng.Intn(len(events))], dids[rng.Intn(len(dids))], kinds[rng.Intn(len(kinds))], operations[rng.Intn(len(operations))], int64(rng.Intn(86_400)) * 1_000_000}
	}
	for id := int64(41); id <= 50; id++ {
		deltaRows[id] = row{events[rng.Intn(len(events))], dids[rng.Intn(len(dids))], kinds[rng.Intn(len(kinds))], operations[rng.Intn(len(operations))], int64(rng.Intn(86_400)) * 1_000_000}
	}
	buildImage := func(partID uint64, rows map[int64]row) ColumnPartImage {
		ids := make([]int64, 0, len(rows))
		for id := range rows {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		event, did, kind, operation := make([]string, len(ids)), make([]string, len(ids)), make([]string, len(ids)), make([]string, len(ids))
		times := make([]int64, len(ids))
		for i, id := range ids {
			current := rows[id]
			event[i], did[i], kind[i], operation[i], times[i] = current.event, current.did, current.kind, current.operation, current.timeUS
		}
		return queryReadyJSONBenchImage(t, partID, ids, event, did, kind, operation, times)
	}
	baseBuilt, err := BuildQueryReadyBaseGeneration(queryReadyBaseTestIdentity(1), []QueryReadyBasePartInput{{SourceGeneration: 1, Image: buildImage(9101, baseRows)}})
	if err != nil {
		t.Fatal(err)
	}
	base, err := OpenQueryReadyBaseGeneration(baseBuilt.Bytes, queryReadyBaseTestIdentity(1))
	if err != nil {
		t.Fatal(err)
	}
	tombstones := []Tombstone{{PrimaryID: 11, GenerationID: 2}, {PrimaryID: 12, GenerationID: 2}, {PrimaryID: 13, GenerationID: 2}, {PrimaryID: 14, GenerationID: 2}, {PrimaryID: 15, GenerationID: 2}}
	deltaBuilt, err := BuildQueryReadyDeltaGeneration(queryReadyBaseTestIdentity(2), []QueryReadyBasePartInput{{SourceGeneration: 2, Image: buildImage(9102, deltaRows)}}, tombstones)
	if err != nil {
		t.Fatal(err)
	}
	delta, err := OpenQueryReadyDeltaGeneration(deltaBuilt.Bytes, queryReadyBaseTestIdentity(2))
	if err != nil {
		t.Fatal(err)
	}
	reader, err := NewQueryReadyBaseDeltaReader(base, []*QueryReadyDeltaGeneration{delta}, QueryReadyBaseDeltaOptions{SnapshotGeneration: 2, Bound: QueryReadyDeltaBoundPolicy{MaxVisibleGenerations: 4, MaxAccumulatedDeltaParts: 4, MaxRows: 100, MaxBytes: 1 << 20}})
	if err != nil {
		t.Fatal(err)
	}
	runner, err := PrepareQueryReadyOperator(reader, QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupCountAndDistinct, GroupColumn: "event", DistinctColumn: "did", Predicates: []QueryReadyStringPredicate{{Column: "kind", Values: []string{"commit"}}, {Column: "operation", Values: []string{"create"}}}})
	if err != nil {
		t.Fatal(err)
	}
	result, err := runner.Run()
	if err != nil {
		t.Fatal(err)
	}
	latest := make(map[int64]row, len(baseRows)+len(deltaRows))
	for id, current := range baseRows {
		latest[id] = current
	}
	for id, current := range deltaRows {
		latest[id] = current
	}
	for _, tombstone := range tombstones {
		delete(latest, tombstone.PrimaryID)
	}
	type aggregate struct {
		count    int
		distinct map[string]struct{}
	}
	aggregates := map[string]*aggregate{}
	for _, current := range latest {
		if current.kind != "commit" || current.operation != "create" {
			continue
		}
		agg := aggregates[current.event]
		if agg == nil {
			agg = &aggregate{distinct: map[string]struct{}{}}
			aggregates[current.event] = agg
		}
		agg.count++
		agg.distinct[current.did] = struct{}{}
	}
	want := make([]QueryReadyOperatorGroup, 0, len(aggregates))
	for key, aggregate := range aggregates {
		want = append(want, QueryReadyOperatorGroup{Key: key, Count: aggregate.count, DistinctCount: len(aggregate.distinct)})
	}
	slices.SortFunc(want, func(left, right QueryReadyOperatorGroup) int {
		if left.Key < right.Key {
			return -1
		}
		if left.Key > right.Key {
			return 1
		}
		return 0
	})
	if !slices.Equal(result.Groups, want) {
		t.Fatalf("groups=%+v want %+v", result.Groups, want)
	}
}

func queryReadyPostPredicates() []QueryReadyStringPredicate {
	return []QueryReadyStringPredicate{
		{Column: "kind", Values: []string{"commit"}},
		{Column: "operation", Values: []string{"create"}},
		{Column: "event", Values: []string{"app.bsky.feed.post"}},
	}
}

func queryReadyJSONBenchReader(t testing.TB) *QueryReadyBaseDeltaReader {
	t.Helper()
	base := queryReadyJSONBenchBase(t)
	delta := queryReadyJSONBenchDelta(t)
	reader, err := NewQueryReadyBaseDeltaReader(base, []*QueryReadyDeltaGeneration{delta}, QueryReadyBaseDeltaOptions{
		SnapshotGeneration: 2,
		Bound:              QueryReadyDeltaBoundPolicy{MaxVisibleGenerations: 4, MaxAccumulatedDeltaParts: 4, MaxRows: 64, MaxBytes: 1 << 20},
	})
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	return reader
}

func queryReadyJSONBenchBase(t testing.TB) *QueryReadyBaseGeneration {
	t.Helper()
	image := queryReadyJSONBenchImage(t, 9001,
		[]int64{1, 2, 3, 4, 5},
		[]string{"app.bsky.feed.post", "app.bsky.feed.like", "app.bsky.feed.post", "app.bsky.feed.post", "app.bsky.feed.follow"},
		[]string{"alice", "bob", "alice", "", "carol"},
		[]string{"commit", "commit", "commit", "commit", "identity"},
		[]string{"create", "create", "delete", "create", "create"},
		[]int64{3_600_000_000, 7_200_000_000, 10_800_000_000, 14_400_000_000, 18_000_000_000})
	built, err := BuildQueryReadyBaseGeneration(queryReadyBaseTestIdentity(1), []QueryReadyBasePartInput{{SourceGeneration: 1, Image: image}})
	if err != nil {
		t.Fatal(err)
	}
	base, err := OpenQueryReadyBaseGeneration(built.Bytes, queryReadyBaseTestIdentity(1))
	if err != nil {
		t.Fatal(err)
	}
	return base
}

func queryReadyJSONBenchDelta(t testing.TB) *QueryReadyDeltaGeneration {
	t.Helper()
	image := queryReadyJSONBenchImage(t, 9002,
		[]int64{2, 3, 6, 7},
		[]string{"app.bsky.feed.repost", "app.bsky.feed.post", "app.bsky.feed.post", "app.bsky.feed.post"},
		[]string{"bob", "alice", "dave", "alice"},
		[]string{"commit", "commit", "commit", "commit"},
		[]string{"create", "create", "create", "create"},
		[]int64{21_600_000_000, 25_200_000_000, 28_800_000_000, 32_400_000_000})
	built, err := BuildQueryReadyDeltaGeneration(queryReadyBaseTestIdentity(2), []QueryReadyBasePartInput{{SourceGeneration: 2, Image: image}}, []Tombstone{{PrimaryID: 4, GenerationID: 2}})
	if err != nil {
		t.Fatal(err)
	}
	delta, err := OpenQueryReadyDeltaGeneration(built.Bytes, queryReadyBaseTestIdentity(2))
	if err != nil {
		t.Fatal(err)
	}
	return delta
}

func queryReadyJSONBenchImage(t testing.TB, partID uint64, ids []int64, event, did, kind, operation []string, timeUS []int64) ColumnPartImage {
	return queryReadyJSONBenchImageWithGranules(t, partID, ids, event, did, kind, operation, timeUS, 3)
}

func queryReadyJSONBenchImageWithGranules(t testing.TB, partID uint64, ids []int64, event, did, kind, operation []string, timeUS []int64, rowsPerGranule int) ColumnPartImage {
	t.Helper()
	dictionaries := map[string]map[string]int64{}
	columns := map[string][]int64{"id": ids, "time_us": timeUS}
	nulls, defaults := map[string][]bool{}, map[string][]bool{}
	for name, values := range map[string][]string{"event": event, "did": did, "kind": kind, "operation": operation} {
		dict := map[string]int64{}
		codes := make([]int64, len(values))
		for i, value := range values {
			code, ok := dict[value]
			if !ok {
				code = int64(len(dict))
				dict[value] = code
			}
			codes[i] = code
		}
		dictionaries[name] = dict
		columns[name] = codes
		nulls[name], defaults[name] = make([]bool, len(values)), make([]bool, len(values))
	}
	opts := Options{SchemaVersion: 1, SchemaMode: ColumnSchemaFixed, Columns: []ColumnDefinition{
		{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone},
		{Name: "event", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingNullableInt64, Compression: CompressionNone, Cardinality: uint32(len(dictionaries["event"]))},
		{Name: "did", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingNullableInt64, Compression: CompressionNone, Cardinality: uint32(len(dictionaries["did"]))},
		{Name: "kind", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingNullableInt64, Compression: CompressionNone, Cardinality: uint32(len(dictionaries["kind"]))},
		{Name: "operation", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingNullableInt64, Compression: CompressionNone, Cardinality: uint32(len(dictionaries["operation"]))},
		{Name: "time_us", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone},
	}, LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}}, SortKey: SortKey{Columns: []SortKeyColumn{{Column: "id"}}}, PartPolicy: ColumnPartPolicy{RowsPerGranule: rowsPerGranule}}
	part, err := BuildColumnPart(partID, opts, Batch{Rows: len(ids), Columns: columns, Nulls: nulls, Defaults: defaults})
	if err != nil {
		t.Fatal(err)
	}
	image, err := BuildColumnPartImage(part, ColumnPartImageOptions{Dictionaries: dictionaries})
	if err != nil {
		t.Fatal(err)
	}
	return image
}

func TestQueryReadyBaseGenerationPersistsQueryIndependentExecutionColumns(t *testing.T) {
	image := queryReadyJSONBenchImage(t, 9901,
		[]int64{0, 1, 2, 3},
		[]string{"post", "like", "post", "repost"},
		[]string{"did:1", "did:2", "did:1", "did:3"},
		[]string{"commit", "commit", "identity", "commit"},
		[]string{"create", "delete", "", "create"},
		[]int64{11, 22, 33, 44},
	)
	built, err := BuildQueryReadyBaseGeneration(queryReadyBaseTestIdentity(1), []QueryReadyBasePartInput{{
		SourceGeneration: 1,
		Image:            image,
	}})
	if err != nil {
		t.Fatal(err)
	}
	base, err := OpenQueryReadyBaseGeneration(built.Bytes, queryReadyBaseTestIdentity(1))
	if err != nil {
		t.Fatal(err)
	}
	if len(base.Parts) != 1 || base.Parts[0].Execution.Rows() != 4 {
		t.Fatalf("execution view parts=%d rows=%d", len(base.Parts), base.Parts[0].Execution.Rows())
	}
	event, ok := base.Parts[0].Execution.Column("event")
	if !ok || event.Kind() != QueryReadyExecutionColumnCode || event.CodeWidth() != 1 {
		t.Fatalf("event execution column=%+v ok=%v", event, ok)
	}
	if got, absent, err := event.CodeAt(2); err != nil || absent || got != 0 {
		t.Fatalf("event row 2 code=%d absent=%v err=%v", got, absent, err)
	}
	timeUS, ok := base.Parts[0].Execution.Column("time_us")
	if !ok || timeUS.Kind() != QueryReadyExecutionColumnInt64 {
		t.Fatalf("time_us execution column=%+v ok=%v", timeUS, ok)
	}
	if got, absent, err := timeUS.Int64At(3); err != nil || absent || got != 44 {
		t.Fatalf("time_us row 3 value=%d absent=%v err=%v", got, absent, err)
	}
}

func TestQueryReadyExecutionImageUpperBoundCoversBuiltSidecarWithoutAllocating(t *testing.T) {
	image := queryReadyJSONBenchImage(t, 9902,
		[]int64{0, 1, 2, 3},
		[]string{"post", "like", "post", "repost"},
		[]string{"did:1", "did:2", "did:1", "did:3"},
		[]string{"commit", "commit", "identity", "commit"},
		[]string{"create", "delete", "", "create"},
		[]int64{11, 22, 33, 44},
	)
	upper, err := EstimateQueryReadyExecutionImageUpperBound(image)
	if err != nil {
		t.Fatal(err)
	}
	built, err := BuildQueryReadyBaseGeneration(queryReadyBaseTestIdentity(1), []QueryReadyBasePartInput{{SourceGeneration: 1, Image: image}})
	if err != nil {
		t.Fatal(err)
	}
	if built.Stats.ExecutionBytes <= 0 || built.Stats.ExecutionBytes > upper {
		t.Fatalf("execution bytes=%d upper=%d", built.Stats.ExecutionBytes, upper)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		if _, err := EstimateQueryReadyExecutionImageUpperBound(image); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("upper-bound estimate allocated %.1f times", allocs)
	}
}

func TestQueryReadyExecutionImageRejectsOverflowingVectorRange(t *testing.T) {
	image := queryReadyJSONBenchImage(t, 9903,
		[]int64{0, 1, 2, 3},
		[]string{"post", "like", "post", "repost"},
		[]string{"did:1", "did:2", "did:1", "did:3"},
		[]string{"commit", "commit", "identity", "commit"},
		[]string{"create", "delete", "", "create"},
		[]int64{11, 22, 33, 44},
	)
	part, err := ColumnPartFromImage(image)
	if err != nil {
		t.Fatal(err)
	}
	execution, _, err := buildQueryReadyExecutionImage(part)
	if err != nil {
		t.Fatal(err)
	}
	corrupt := append([]byte(nil), execution...)
	descriptorOffset := queryReadyExecutionImageHeaderBytes + 4*queryReadyExecutionImageColumnBytes
	descriptor := corrupt[descriptorOffset : descriptorOffset+queryReadyExecutionImageColumnBytes]
	binary.LittleEndian.PutUint64(descriptor[16:24], math.MaxUint64-31)
	if _, err := parseQueryReadyExecutionImage(corrupt, part.Descriptor.RowCount); err == nil {
		t.Fatal("overflowing vector range was accepted")
	}
}

func TestQueryReadyExecutionImageRejectsNonCanonicalRangesAndPadding(t *testing.T) {
	image := queryReadyJSONBenchImage(t, 9904,
		[]int64{0, 1, 2, 3},
		[]string{"post", "like", "post", "repost"},
		[]string{"did:1", "did:2", "did:1", "did:3"},
		[]string{"commit", "commit", "identity", "commit"},
		[]string{"create", "delete", "", "create"},
		[]int64{11, 22, 33, 44},
	)
	part, err := ColumnPartFromImage(image)
	if err != nil {
		t.Fatal(err)
	}
	execution, _, err := buildQueryReadyExecutionImage(part)
	if err != nil {
		t.Fatal(err)
	}
	descriptor := func(data []byte, index int) []byte {
		start := queryReadyExecutionImageHeaderBytes + index*queryReadyExecutionImageColumnBytes
		return data[start : start+queryReadyExecutionImageColumnBytes]
	}
	tests := []struct {
		name    string
		corrupt func([]byte)
	}{
		{
			name: "name gap",
			corrupt: func(data []byte) {
				first := descriptor(data, 0)
				binary.LittleEndian.PutUint32(first[4:8], binary.LittleEndian.Uint32(first[4:8])-1)
			},
		},
		{
			name: "nonzero name padding",
			corrupt: func(data []byte) {
				last := descriptor(data, int(binary.LittleEndian.Uint32(data[16:20]))-1)
				nameEnd := binary.LittleEndian.Uint32(last[0:4]) + binary.LittleEndian.Uint32(last[4:8])
				data[nameEnd] = 1
			},
		},
		{
			name: "overlapping values",
			corrupt: func(data []byte) {
				first, second := descriptor(data, 0), descriptor(data, 1)
				copy(second[16:24], first[16:24])
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			corrupt := append([]byte(nil), execution...)
			tc.corrupt(corrupt)
			if _, err := parseQueryReadyExecutionImage(corrupt, part.Descriptor.RowCount); err == nil {
				t.Fatal("non-canonical execution image was accepted")
			}
		})
	}
}

var queryReadyBenchmarkResult QueryReadyOperatorResult

func TestQueryReadyEncodedFusedParallelGroupedInt64Parity(t *testing.T) {
	serialReader := queryReadyJSONBenchBenchmarkReaderParts(t, 32_768, 0, 32_768)
	parallelReader := queryReadyJSONBenchBenchmarkReaderParts(t, 32_768, 0, 4_096)
	requests := []QueryReadyOperatorRequest{
		{Kind: QueryReadyOperatorGroupMinInt64, GroupColumn: "did", ValueColumn: "time_us", TopK: 10, Order: QueryReadyOrderInt64Asc, SkipEmptyGroupKey: true, Predicates: queryReadyPostPredicates()},
		{Kind: QueryReadyOperatorGroupMaxInt64, GroupColumn: "did", ValueColumn: "time_us", TopK: 10, Order: QueryReadyOrderInt64Desc, SkipEmptyGroupKey: true, Predicates: queryReadyPostPredicates()},
		{Kind: QueryReadyOperatorGroupInt64Span, GroupColumn: "did", ValueColumn: "time_us", TopK: 10, Order: QueryReadyOrderInt64Desc, SkipEmptyGroupKey: true, Predicates: queryReadyPostPredicates()},
	}
	for _, request := range requests {
		serial, err := PrepareQueryReadyOperator(serialReader, request)
		if err != nil {
			t.Fatal(err)
		}
		want, err := serial.Run()
		if err != nil {
			t.Fatal(err)
		}
		parallel, err := PrepareQueryReadyOperator(parallelReader, request)
		if err != nil {
			t.Fatal(err)
		}
		for attempt := 0; attempt < 2; attempt++ {
			got, err := parallel.Run()
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got.Groups, want.Groups) {
				t.Fatalf("kind=%s attempt=%d groups=%+v want %+v", request.Kind, attempt, got.Groups, want.Groups)
			}
			wantFused := runtime.GOMAXPROCS(0) > 1
			dynamicPruned := parallel.usesDynamicTopKMinMaxPushdown()
			rowsOK := got.Stats.RowsScanned == want.Stats.RowsScanned && got.Stats.RowsMatched == want.Stats.RowsMatched && got.Stats.DecodedBytes == want.Stats.DecodedBytes
			if dynamicPruned {
				rowsOK = got.Stats.RowsScanned > 0 && got.Stats.RowsScanned <= want.Stats.RowsScanned &&
					got.Stats.RowsMatched <= want.Stats.RowsMatched &&
					got.Stats.DecodedBytes <= want.Stats.DecodedBytes
			}
			if (got.Stats.FusedPredicateReductionExecutions == 1) != wantFused || (wantFused && got.Stats.FusedPredicateReductionWorkers <= 1) ||
				!rowsOK ||
				got.Stats.EncodedBaseDeltaExecutions != want.Stats.EncodedBaseDeltaExecutions ||
				got.Stats.ScratchBytes <= 0 ||
				got.Stats.DocumentMaterializations != 0 || got.Stats.LegacyScanFallbacks != 0 || got.Stats.PrecomputedAnswers != 0 {
				t.Fatalf("kind=%s attempt=%d stats=%+v want parity with %+v", request.Kind, attempt, got.Stats, want.Stats)
			}
		}
	}
}

func TestQueryReadyEncodedFusedParallelMixedBaseDeltaTiming(t *testing.T) {
	reader := queryReadyJSONBenchBenchmarkReaderParts(t, 32_768, 1, 4_096)
	operator, err := PrepareQueryReadyOperator(reader, QueryReadyOperatorRequest{
		Kind: QueryReadyOperatorGroupInt64Span, GroupColumn: "did", ValueColumn: "time_us",
		TopK: 10, Order: QueryReadyOrderInt64Desc, SkipEmptyGroupKey: true,
		Predicates: queryReadyPostPredicates(),
	})
	if err != nil {
		t.Fatal(err)
	}
	result, err := operator.Run()
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOMAXPROCS(0) <= 1 {
		return
	}
	stats := result.Stats
	if stats.FusedPredicateReductionExecutions != 1 || stats.BaseRowsScanned == 0 || stats.DeltaRowsScanned == 0 {
		t.Fatalf("mixed fused route stats=%+v", stats)
	}
	if got := stats.BaseScanNanos + stats.DeltaMergeNanos; got != stats.FusedPredicateReductionNanos {
		t.Fatalf("public scan timing=%d want fused interval %d", got, stats.FusedPredicateReductionNanos)
	}
}

func TestQueryReadyDirectParallelEdgeCasesAndAtomicFallbackParity(t *testing.T) {
	// Build 6 dense base parts with:
	// - negative pre-1970, zero, and positive timestamps (including math.MinInt64/math.MaxInt64 for Min/Max)
	// - >256 distinct dids (codeWidth=2) and 1-byte event/kind/operation (codeWidth=1)
	const (
		numParts    = 6
		rowsPerPart = 600
		totalRows   = numParts * rowsPerPart
	)
	baseParts := make([]QueryReadyBasePartInput, 0, numParts)
	events := [...]string{"app.bsky.feed.post", "app.bsky.feed.like", "app.bsky.feed.repost"}
	for p := 0; p < numParts; p++ {
		ids := make([]int64, rowsPerPart)
		event := make([]string, rowsPerPart)
		did := make([]string, rowsPerPart)
		kind := make([]string, rowsPerPart)
		operation := make([]string, rowsPerPart)
		times := make([]int64, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			globalRow := p*rowsPerPart + i
			ids[i] = int64(globalRow + 1)
			event[i] = events[globalRow%len(events)]
			did[i] = fmt.Sprintf("did:plc:%04d", globalRow%400)
			if globalRow%5 == 0 {
				kind[i] = "identity"
			} else {
				kind[i] = "commit"
			}
			if globalRow%7 == 0 {
				operation[i] = "delete"
			} else {
				operation[i] = "create"
			}
			switch globalRow % 6 {
			case 0:
				times[i] = -1 // 1969-12-31 23:59:59.999999 -> sod=86399, hour=23
			case 1:
				times[i] = -1_000_000 // sod=86399, hour=23
			case 2:
				times[i] = -3_600_000_000 // sod=82800, hour=23
			case 3:
				times[i] = 0 // sod=0, hour=0
			case 4:
				times[i] = int64(globalRow%86_400) * 1_000_000
			default:
				times[i] = 1_700_000_000_000_000 + int64(globalRow)*1_000_000
			}
		}
		baseParts = append(baseParts, QueryReadyBasePartInput{
			SourceGeneration: 1,
			Image:            queryReadyJSONBenchImageWithGranules(t, uint64(9501+p), ids, event, did, kind, operation, times, 256),
		})
	}
	built, err := BuildQueryReadyBaseGeneration(queryReadyBaseTestIdentity(1), baseParts)
	if err != nil {
		t.Fatal(err)
	}
	base, err := OpenQueryReadyBaseGeneration(built.Bytes, queryReadyBaseTestIdentity(1))
	if err != nil {
		t.Fatal(err)
	}
	reader, err := NewQueryReadyBaseDeltaReader(base, nil, QueryReadyBaseDeltaOptions{
		SnapshotGeneration: 1,
		Bound:              QueryReadyDeltaBoundPolicy{MaxVisibleGenerations: 1, MaxAccumulatedDeltaParts: 1, MaxRows: totalRows, MaxBytes: 1 << 28},
	})
	if err != nil {
		t.Fatal(err)
	}

	requests := []struct {
		name string
		req  QueryReadyOperatorRequest
	}{
		{"q1", QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupCount, GroupColumn: "event"}},
		{"q1-width2", QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupCount, GroupColumn: "did"}},
		{"q2", QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupCountAndDistinct, GroupColumn: "event", DistinctColumn: "did", Predicates: []QueryReadyStringPredicate{{Column: "kind", Values: []string{"commit"}}, {Column: "operation", Values: []string{"create"}}}}},
		{"q2-nopred", QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupCountDistinct, GroupColumn: "event", DistinctColumn: "did"}},
		{"q3", QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupHourCount, GroupColumn: "event", ValueColumn: "time_us", Predicates: []QueryReadyStringPredicate{{Column: "kind", Values: []string{"commit"}}, {Column: "operation", Values: []string{"create"}}, {Column: "event", Values: []string{"app.bsky.feed.post", "app.bsky.feed.repost"}}}}},
		{"q4", QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupMinInt64, GroupColumn: "did", ValueColumn: "time_us", TopK: 10, Order: QueryReadyOrderInt64Asc, SkipEmptyGroupKey: true, Predicates: queryReadyPostPredicates()}},
		{"q4b", QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupMaxInt64, GroupColumn: "did", ValueColumn: "time_us", TopK: 10, Order: QueryReadyOrderInt64Desc, SkipEmptyGroupKey: true, Predicates: queryReadyPostPredicates()}},
		{"q5", QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupInt64Span, GroupColumn: "did", ValueColumn: "time_us", TopK: 10, Order: QueryReadyOrderInt64Desc, SkipEmptyGroupKey: true, Predicates: queryReadyPostPredicates()}},
		{"qexpr", QueryReadyOperatorRequest{Kind: QueryReadyOperatorSumSecondOfDaySquare, ValueColumn: "time_us"}},
	}

	for _, tc := range requests {
		t.Run(tc.name, func(t *testing.T) {
			op, err := PrepareQueryReadyOperator(reader, tc.req)
			if err != nil {
				t.Fatal(err)
			}
			first, err := op.Run()
			if err != nil {
				t.Fatal(err)
			}
			firstGroups := slices.Clone(first.Groups)
			// Second run verifies scratch reset produces identical results.
			second, err := op.Run()
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(firstGroups, second.Groups) {
				t.Fatalf("repeat run mismatch: first=%+v second=%+v", firstGroups, second.Groups)
			}
			if !op.usesDynamicTopKMinMaxPushdown() && (first.Stats.CodeTranslations != second.Stats.CodeTranslations || first.Stats.RowsMatched != second.Stats.RowsMatched) {
				t.Fatalf("repeat stats mismatch: first=%+v second=%+v", first.Stats, second.Stats)
			}
			// Compare against sequential direct path by disabling parallel route via GOMAXPROCS(1).
			prev := runtime.GOMAXPROCS(1)
			seqOp, err := PrepareQueryReadyOperator(reader, tc.req)
			if err != nil {
				runtime.GOMAXPROCS(prev)
				t.Fatal(err)
			}
			seqRes, err := seqOp.Run()
			runtime.GOMAXPROCS(prev)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(firstGroups, seqRes.Groups) {
				t.Fatalf("parallel vs sequential mismatch:\nparallel=%+v\nsequential=%+v", firstGroups, seqRes.Groups)
			}
			if !op.usesDynamicTopKMinMaxPushdown() && (first.Stats.RowsMatched != seqRes.Stats.RowsMatched || first.Stats.CodeTranslations != seqRes.Stats.CodeTranslations) {
				t.Fatalf("parallel vs sequential stats mismatch: par=(matched=%d tr=%d) seq=(matched=%d tr=%d)",
					first.Stats.RowsMatched, first.Stats.CodeTranslations, seqRes.Stats.RowsMatched, seqRes.Stats.CodeTranslations)
			}
			// For fused operators, also exercise the shared-atomic fallback path.
			if op.fusedWorkerLocal {
				groups := op.groupDomain.len()
				op.fusedWorkerLocal = false
				op.fusedWorkerValBuf = nil
				op.fusedWorkerMaxBuf = nil
				op.fusedWorkerSeenBuf = nil
				op.fusedMin = make([]atomic.Int64, groups)
				op.fusedSeen = make([]atomic.Bool, groups)
				if tc.req.Kind == QueryReadyOperatorGroupMaxInt64 || tc.req.Kind == QueryReadyOperatorGroupInt64Span {
					op.fusedMax = make([]atomic.Int64, groups)
				}
				atomicRes, err := op.Run()
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(firstGroups, atomicRes.Groups) {
					t.Fatalf("local vs atomic fallback mismatch:\nlocal=%+v\natomic=%+v", firstGroups, atomicRes.Groups)
				}
			}
		})
	}
}

func TestQueryReadyEncodedDirectParallelHighCardinalityMatchesSequential(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		t.Skip("parallel direct test requires at least two runnable workers")
	}
	// 60,000 unique DIDs across 8 parts exercises:
	// - parallel mergeFusedWorkerLocal (groups >= 16384)
	// - parallel shapeBoundedTopKInt64 / shapeBoundedTopKSpan (groups >= 16384)
	// - parallel distinct bitset OR merge (bitWords = 5*60000/64 >= 4096)
	reader := queryReadyJSONBenchBenchmarkReaderPartsWithCardinality(t, 64_000, 0, 8_000, 60_000)
	requests := []struct {
		name string
		req  QueryReadyOperatorRequest
	}{
		{"q2", QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupCountAndDistinct, GroupColumn: "event", DistinctColumn: "did", Predicates: []QueryReadyStringPredicate{{Column: "kind", Values: []string{"commit"}}, {Column: "operation", Values: []string{"create"}}}}},
		{"q2-nopred", QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupCountDistinct, GroupColumn: "event", DistinctColumn: "did"}},
		{"q4", QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupMinInt64, GroupColumn: "did", ValueColumn: "time_us", TopK: 10, Order: QueryReadyOrderInt64Asc, SkipEmptyGroupKey: true, Predicates: queryReadyPostPredicates()}},
		{"q4b", QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupMaxInt64, GroupColumn: "did", ValueColumn: "time_us", TopK: 10, Order: QueryReadyOrderInt64Desc, SkipEmptyGroupKey: true, Predicates: queryReadyPostPredicates()}},
		{"q5", QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupInt64Span, GroupColumn: "did", ValueColumn: "time_us", TopK: 10, Order: QueryReadyOrderInt64Desc, SkipEmptyGroupKey: true, Predicates: queryReadyPostPredicates()}},
	}
	for _, tc := range requests {
		t.Run(tc.name, func(t *testing.T) {
			op, err := PrepareQueryReadyOperator(reader, tc.req)
			if err != nil {
				t.Fatal(err)
			}
			first, err := op.Run()
			if err != nil {
				t.Fatal(err)
			}
			firstGroups := slices.Clone(first.Groups)
			if len(firstGroups) == 0 || first.Stats.RowsMatched == 0 {
				t.Fatalf("expected non-empty groups and matched rows, got groups=%d matched=%d", len(firstGroups), first.Stats.RowsMatched)
			}
			second, err := op.Run()
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(firstGroups, second.Groups) {
				t.Fatalf("repeat run mismatch: first=%+v second=%+v", firstGroups, second.Groups)
			}
			if !op.usesDynamicTopKMinMaxPushdown() && (first.Stats.GroupsConsidered != second.Stats.GroupsConsidered || first.Stats.RowsMatched != second.Stats.RowsMatched || first.Stats.CodeTranslations != second.Stats.CodeTranslations) {
				t.Fatalf("repeat stats mismatch: first=%+v second=%+v", first.Stats, second.Stats)
			}
			prev := runtime.GOMAXPROCS(1)
			seqOp, err := PrepareQueryReadyOperator(reader, tc.req)
			if err != nil {
				runtime.GOMAXPROCS(prev)
				t.Fatal(err)
			}
			seqRes, err := seqOp.Run()
			runtime.GOMAXPROCS(prev)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(firstGroups, seqRes.Groups) {
				t.Fatalf("parallel vs sequential mismatch:\nparallel=%+v\nsequential=%+v", firstGroups, seqRes.Groups)
			}
			if !op.usesDynamicTopKMinMaxPushdown() && (first.Stats.GroupsConsidered != seqRes.Stats.GroupsConsidered || first.Stats.RowsMatched != seqRes.Stats.RowsMatched || first.Stats.CodeTranslations != seqRes.Stats.CodeTranslations) {
				t.Fatalf("parallel vs sequential stats mismatch: par=(considered=%d matched=%d tr=%d) seq=(considered=%d matched=%d tr=%d)",
					first.Stats.GroupsConsidered, first.Stats.RowsMatched, first.Stats.CodeTranslations,
					seqRes.Stats.GroupsConsidered, seqRes.Stats.RowsMatched, seqRes.Stats.CodeTranslations)
			}
			// For high-cardinality fused operators, also exercise the parallel
			// shared-atomic init/reduce/finalize path across repeat runs.
			if op.fusedWorkerLocal {
				groups := op.groupDomain.len()
				op.fusedWorkerLocal = false
				op.fusedWorkerValBuf = nil
				op.fusedWorkerMaxBuf = nil
				op.fusedWorkerSeenBuf = nil
				op.fusedSeen = make([]atomic.Bool, groups)
				if tc.req.Kind != QueryReadyOperatorGroupMaxInt64 {
					op.fusedMin = make([]atomic.Int64, groups)
				}
				if tc.req.Kind == QueryReadyOperatorGroupMaxInt64 || tc.req.Kind == QueryReadyOperatorGroupInt64Span {
					op.fusedMax = make([]atomic.Int64, groups)
				}
				for run := 0; run < 2; run++ {
					atomicRes, err := op.Run()
					if err != nil {
						t.Fatal(err)
					}
					if !slices.Equal(firstGroups, atomicRes.Groups) {
						t.Fatalf("high-cardinality atomic run %d mismatch:\nlocal=%+v\natomic=%+v", run, firstGroups, atomicRes.Groups)
					}
					if first.Stats.GroupsConsidered != atomicRes.Stats.GroupsConsidered || first.Stats.RowsMatched != atomicRes.Stats.RowsMatched || first.Stats.CodeTranslations != atomicRes.Stats.CodeTranslations {
						t.Fatalf("high-cardinality atomic run %d stats mismatch: local=%+v atomic=%+v", run, first.Stats, atomicRes.Stats)
					}
				}
			}
		})
	}
}

func TestQueryReadyEncodedDirectParallelLargeTopKCap(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		t.Skip("parallel direct test requires at least two runnable workers")
	}
	// 20,000 groups >= queryReadyParallelGroupMergeThreshold (16384) with TopK = 1<<30
	// verifies worker-local TopK slices are capped by chunk group count rather than TopK.
	reader := queryReadyJSONBenchBenchmarkReaderPartsWithCardinality(t, 20_000, 0, 5_000, 20_000)
	const hugeTopK = 1 << 30
	cases := []struct {
		name string
		req  QueryReadyOperatorRequest
	}{
		{
			name: "min_int64",
			req: QueryReadyOperatorRequest{
				Kind:              QueryReadyOperatorGroupMinInt64,
				GroupColumn:       "did",
				ValueColumn:       "time_us",
				TopK:              hugeTopK,
				Order:             QueryReadyOrderInt64Asc,
				SkipEmptyGroupKey: true,
				Predicates:        queryReadyPostPredicates(),
			},
		},
		{
			name: "int64_span",
			req: QueryReadyOperatorRequest{
				Kind:              QueryReadyOperatorGroupInt64Span,
				GroupColumn:       "did",
				ValueColumn:       "time_us",
				TopK:              hugeTopK,
				Order:             QueryReadyOrderInt64Desc,
				SkipEmptyGroupKey: true,
				Predicates:        queryReadyPostPredicates(),
			},
		},
		{
			name: "min_int64_no_matches",
			req: QueryReadyOperatorRequest{
				Kind:              QueryReadyOperatorGroupMinInt64,
				GroupColumn:       "did",
				ValueColumn:       "time_us",
				TopK:              hugeTopK,
				Order:             QueryReadyOrderInt64Asc,
				SkipEmptyGroupKey: true,
				Predicates: []QueryReadyStringPredicate{
					{Column: "kind", Values: []string{"commit"}},
					{Column: "operation", Values: []string{"create"}},
					{Column: "event", Values: []string{"nonexistent.event"}},
				},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			op, err := PrepareQueryReadyOperator(reader, tc.req)
			if err != nil {
				t.Fatal(err)
			}
			parRes, err := op.Run()
			if err != nil {
				t.Fatal(err)
			}
			if tc.name != "min_int64_no_matches" && len(parRes.Groups) == 0 {
				t.Fatalf("expected non-empty result groups for %s", tc.name)
			}
			prev := runtime.GOMAXPROCS(1)
			seqOp, err := PrepareQueryReadyOperator(reader, tc.req)
			if err != nil {
				runtime.GOMAXPROCS(prev)
				t.Fatal(err)
			}
			seqRes, err := seqOp.Run()
			runtime.GOMAXPROCS(prev)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(parRes.Groups, seqRes.Groups) {
				t.Fatalf("parallel vs sequential mismatch: par len=%d seq len=%d", len(parRes.Groups), len(seqRes.Groups))
			}
			if parRes.Stats.GroupsConsidered != seqRes.Stats.GroupsConsidered {
				t.Fatalf("considered mismatch: par=%d seq=%d", parRes.Stats.GroupsConsidered, seqRes.Stats.GroupsConsidered)
			}
		})
	}
}

func BenchmarkQueryReadyEncodedJSONBenchOperators(b *testing.B) {
	reader := queryReadyJSONBenchBenchmarkReader(b, 100_000, 20_000)
	requests := map[string]QueryReadyOperatorRequest{
		"q2":            {Kind: QueryReadyOperatorGroupCountAndDistinct, GroupColumn: "event", DistinctColumn: "did", Predicates: []QueryReadyStringPredicate{{Column: "kind", Values: []string{"commit"}}, {Column: "operation", Values: []string{"create"}}}},
		"q3":            {Kind: QueryReadyOperatorGroupHourCount, GroupColumn: "event", ValueColumn: "time_us", Predicates: []QueryReadyStringPredicate{{Column: "kind", Values: []string{"commit"}}, {Column: "operation", Values: []string{"create"}}, {Column: "event", Values: []string{"app.bsky.feed.post", "app.bsky.feed.repost", "app.bsky.feed.like"}}}},
		"q5":            {Kind: QueryReadyOperatorGroupInt64Span, GroupColumn: "did", ValueColumn: "time_us", TopK: 3, Order: QueryReadyOrderInt64Desc, SkipEmptyGroupKey: true, Predicates: queryReadyPostPredicates()},
		"canonical-q2":  {Kind: QueryReadyOperatorGroupCountDistinct, GroupColumn: "kind", DistinctColumn: "did"},
		"canonical-q3":  {Kind: QueryReadyOperatorHourCount, ValueColumn: "time_us"},
		"canonical-q4b": {Kind: QueryReadyOperatorGroupMaxInt64, GroupColumn: "did", ValueColumn: "time_us"},
	}
	for _, name := range []string{"q2", "q3", "q5", "canonical-q2", "canonical-q3", "canonical-q4b"} {
		b.Run(name, func(b *testing.B) {
			runner, err := PrepareQueryReadyOperator(reader, requests[name])
			if err != nil {
				b.Fatal(err)
			}
			warm, err := runner.Run()
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(warm.Stats.RowsScanned))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				queryReadyBenchmarkResult, err = runner.Run()
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(warm.Stats.ScratchBytes), "scratch_B")
		})
	}
}

func BenchmarkQueryReadyEncodedFusedGroupedInt64(b *testing.B) {
	if runtime.GOMAXPROCS(0) < 2 {
		b.Skip("parallel fused benchmark requires at least two runnable workers")
	}
	reader := queryReadyJSONBenchBenchmarkReaderParts(b, 1_000_000, 0, 16_000)
	requests := map[string]QueryReadyOperatorRequest{
		"q4": {Kind: QueryReadyOperatorGroupMinInt64, GroupColumn: "did", ValueColumn: "time_us", TopK: 10, Order: QueryReadyOrderInt64Asc, SkipEmptyGroupKey: true, Predicates: queryReadyPostPredicates()},
		"q5": {Kind: QueryReadyOperatorGroupInt64Span, GroupColumn: "did", ValueColumn: "time_us", TopK: 10, Order: QueryReadyOrderInt64Desc, SkipEmptyGroupKey: true, Predicates: queryReadyPostPredicates()},
	}
	for _, name := range []string{"q4", "q5"} {
		b.Run(name, func(b *testing.B) {
			runner, err := PrepareQueryReadyOperator(reader, requests[name])
			if err != nil {
				b.Fatal(err)
			}
			warm, err := runner.Run()
			if err != nil {
				b.Fatal(err)
			}
			if warm.Stats.FusedPredicateReductionExecutions != 1 {
				b.Fatalf("fused predicate/reduction executions=%d want 1", warm.Stats.FusedPredicateReductionExecutions)
			}
			b.ReportAllocs()
			b.SetBytes(int64(warm.Stats.RowsScanned))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				queryReadyBenchmarkResult, err = runner.Run()
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(warm.Stats.DecodedBytes), "decoded_B/op")
			b.ReportMetric(float64(warm.Stats.ScratchBytes), "scratch_B")
		})
	}
}

func BenchmarkQueryReadyEncodedFusedGroupedInt64HighCardinality(b *testing.B) {
	if runtime.GOMAXPROCS(0) < 2 {
		b.Skip("parallel fused benchmark requires at least two runnable workers")
	}
	reader := queryReadyJSONBenchBenchmarkReaderPartsWithCardinality(b, 1_000_000, 0, 16_000, 250_000)
	requests := map[string]QueryReadyOperatorRequest{
		"q2": {Kind: QueryReadyOperatorGroupCountAndDistinct, GroupColumn: "event", DistinctColumn: "did", Predicates: []QueryReadyStringPredicate{{Column: "kind", Values: []string{"commit"}}, {Column: "operation", Values: []string{"create"}}}},
		"q4": {Kind: QueryReadyOperatorGroupMinInt64, GroupColumn: "did", ValueColumn: "time_us", TopK: 10, Order: QueryReadyOrderInt64Asc, SkipEmptyGroupKey: true, Predicates: queryReadyPostPredicates()},
		"q5": {Kind: QueryReadyOperatorGroupInt64Span, GroupColumn: "did", ValueColumn: "time_us", TopK: 10, Order: QueryReadyOrderInt64Desc, SkipEmptyGroupKey: true, Predicates: queryReadyPostPredicates()},
	}
	for _, name := range []string{"q2", "q4", "q5"} {
		b.Run(name, func(b *testing.B) {
			runner, err := PrepareQueryReadyOperator(reader, requests[name])
			if err != nil {
				b.Fatal(err)
			}
			warm, err := runner.Run()
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(warm.Stats.RowsScanned))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				queryReadyBenchmarkResult, err = runner.Run()
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(warm.Stats.DecodedBytes), "decoded_B/op")
			b.ReportMetric(float64(warm.Stats.ScratchBytes), "scratch_B")
		})
	}
}

func BenchmarkQueryReadyEncodedDirectParallel(b *testing.B) {
	if runtime.GOMAXPROCS(0) < 2 {
		b.Skip("parallel direct benchmark requires at least two runnable workers")
	}
	reader := queryReadyJSONBenchBenchmarkReaderParts(b, 1_000_000, 0, 16_000)
	requests := map[string]QueryReadyOperatorRequest{
		"q1":    {Kind: QueryReadyOperatorGroupCount, GroupColumn: "event"},
		"q2":    {Kind: QueryReadyOperatorGroupCountAndDistinct, GroupColumn: "event", DistinctColumn: "did", Predicates: []QueryReadyStringPredicate{{Column: "kind", Values: []string{"commit"}}, {Column: "operation", Values: []string{"create"}}}},
		"q3":    {Kind: QueryReadyOperatorGroupHourCount, GroupColumn: "event", ValueColumn: "time_us", Predicates: []QueryReadyStringPredicate{{Column: "kind", Values: []string{"commit"}}, {Column: "operation", Values: []string{"create"}}, {Column: "event", Values: []string{"app.bsky.feed.post", "app.bsky.feed.repost", "app.bsky.feed.like"}}}},
		"q4":    {Kind: QueryReadyOperatorGroupMinInt64, GroupColumn: "did", ValueColumn: "time_us", TopK: 10, Order: QueryReadyOrderInt64Asc, SkipEmptyGroupKey: true, Predicates: queryReadyPostPredicates()},
		"q5":    {Kind: QueryReadyOperatorGroupInt64Span, GroupColumn: "did", ValueColumn: "time_us", TopK: 10, Order: QueryReadyOrderInt64Desc, SkipEmptyGroupKey: true, Predicates: queryReadyPostPredicates()},
		"qexpr": {Kind: QueryReadyOperatorSumSecondOfDaySquare, ValueColumn: "time_us"},
	}
	for _, name := range []string{"q1", "q2", "q3", "q4", "q5", "qexpr"} {
		b.Run(name, func(b *testing.B) {
			runner, err := PrepareQueryReadyOperator(reader, requests[name])
			if err != nil {
				b.Fatal(err)
			}
			warm, err := runner.Run()
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(warm.Stats.RowsScanned))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				queryReadyBenchmarkResult, err = runner.Run()
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(warm.Stats.DecodedBytes), "decoded_B/op")
			b.ReportMetric(float64(warm.Stats.ScratchBytes), "scratch_B")
		})
	}
}

func BenchmarkQueryReadyEncodedDeltaDepthCurve(b *testing.B) {
	base, deltas := queryReadyDeltaBenchmarkFixture(b, 4, "low_cardinality")
	for _, depth := range []int{0, 1, 2, 4} {
		b.Run(fmt.Sprintf("N=%d", depth), func(b *testing.B) {
			reader, err := NewQueryReadyBaseDeltaReader(base, deltas[:depth], QueryReadyBaseDeltaOptions{
				SnapshotGeneration: uint64(depth + 1),
				Bound:              QueryReadyDeltaBoundPolicy{MaxVisibleGenerations: 4, MaxAccumulatedDeltaParts: 8},
			})
			if err != nil {
				b.Fatal(err)
			}
			runner, err := PrepareQueryReadyOperator(reader, QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupCount, GroupColumn: "kind_code"})
			if err != nil {
				b.Fatal(err)
			}
			warm, err := runner.Run()
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(warm.Stats.DecodedBytes))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				queryReadyBenchmarkResult, err = runner.Run()
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(warm.Stats.RowsScanned), "rows/op")
			b.ReportMetric(float64(warm.Stats.ScratchBytes), "scratch_B")
		})
	}
}

func queryReadyJSONBenchBenchmarkReader(b testing.TB, baseRows, deltaRows int) *QueryReadyBaseDeltaReader {
	return queryReadyJSONBenchBenchmarkReaderParts(b, baseRows, deltaRows, baseRows)
}

func queryReadyJSONBenchBenchmarkReaderParts(b testing.TB, baseRows, deltaRows, basePartRows int) *QueryReadyBaseDeltaReader {
	return queryReadyJSONBenchBenchmarkReaderPartsWithCardinality(b, baseRows, deltaRows, basePartRows, 2048)
}

func queryReadyJSONBenchBenchmarkReaderPartsWithCardinality(b testing.TB, baseRows, deltaRows, basePartRows, didCardinality int) *QueryReadyBaseDeltaReader {
	b.Helper()
	didTable := make([]string, didCardinality)
	for i := range didTable {
		if didCardinality <= 2048 {
			didTable[i] = "did:plc:" + string(rune(0x1000+i))
		} else {
			didTable[i] = fmt.Sprintf("did:plc:%06d", i)
		}
	}
	buildRows := func(firstID int64, rows int) ([]int64, []string, []string, []string, []string, []int64) {
		ids := make([]int64, rows)
		event, did, kind, operation := make([]string, rows), make([]string, rows), make([]string, rows), make([]string, rows)
		times := make([]int64, rows)
		events := [...]string{"app.bsky.feed.post", "app.bsky.feed.like", "app.bsky.feed.repost", "app.bsky.feed.follow", "app.bsky.graph.block"}
		for i := 0; i < rows; i++ {
			ids[i] = firstID + int64(i)
			event[i] = events[i%len(events)]
			did[i] = didTable[i%didCardinality]
			if i%6 == 0 {
				kind[i] = "identity"
			} else {
				kind[i] = "commit"
			}
			if i%7 == 0 {
				operation[i] = "delete"
			} else {
				operation[i] = "create"
			}
			times[i] = int64(i%86_400) * 1_000_000
		}
		return ids, event, did, kind, operation, times
	}
	ids, event, did, kind, operation, times := buildRows(1, baseRows)
	if basePartRows <= 0 {
		b.Fatal("base part rows must be positive")
	}
	baseParts := make([]QueryReadyBasePartInput, 0, (baseRows+basePartRows-1)/basePartRows)
	for first, partID := 0, uint64(9201); first < baseRows; first, partID = first+basePartRows, partID+1 {
		limit := min(first+basePartRows, baseRows)
		baseParts = append(baseParts, QueryReadyBasePartInput{
			SourceGeneration: 1,
			Image: queryReadyJSONBenchImageWithGranules(b, partID,
				ids[first:limit], event[first:limit], did[first:limit], kind[first:limit], operation[first:limit], times[first:limit], 8_192),
		})
	}
	baseBuilt, err := BuildQueryReadyBaseGeneration(queryReadyBaseTestIdentity(1), baseParts)
	if err != nil {
		b.Fatal(err)
	}
	base, err := OpenQueryReadyBaseGeneration(baseBuilt.Bytes, queryReadyBaseTestIdentity(1))
	if err != nil {
		b.Fatal(err)
	}
	if deltaRows == 0 {
		reader, err := NewQueryReadyBaseDeltaReader(base, nil, QueryReadyBaseDeltaOptions{
			SnapshotGeneration: 1,
			Bound:              QueryReadyDeltaBoundPolicy{MaxVisibleGenerations: 1, MaxAccumulatedDeltaParts: 1, MaxRows: int64(baseRows), MaxBytes: 1 << 30},
		})
		if err != nil {
			b.Fatal(err)
		}
		return reader
	}
	updates := deltaRows / 2
	ids, event, did, kind, operation, times = buildRows(1, updates)
	newIDs, newEvent, newDid, newKind, newOperation, newTimes := buildRows(int64(baseRows)+1, deltaRows-updates)
	ids, event, did, kind, operation, times = append(ids, newIDs...), append(event, newEvent...), append(did, newDid...), append(kind, newKind...), append(operation, newOperation...), append(times, newTimes...)
	deltaImage := queryReadyJSONBenchImageWithGranules(b, 9202, ids, event, did, kind, operation, times, 8_192)
	deltaBuilt, err := BuildQueryReadyDeltaGeneration(queryReadyBaseTestIdentity(2), []QueryReadyBasePartInput{{SourceGeneration: 2, Image: deltaImage}}, nil)
	if err != nil {
		b.Fatal(err)
	}
	delta, err := OpenQueryReadyDeltaGeneration(deltaBuilt.Bytes, queryReadyBaseTestIdentity(2))
	if err != nil {
		b.Fatal(err)
	}
	reader, err := NewQueryReadyBaseDeltaReader(base, []*QueryReadyDeltaGeneration{delta}, QueryReadyBaseDeltaOptions{SnapshotGeneration: 2, Bound: QueryReadyDeltaBoundPolicy{MaxVisibleGenerations: 4, MaxAccumulatedDeltaParts: 4, MaxRows: int64(baseRows + deltaRows), MaxBytes: 1 << 30}})
	if err != nil {
		b.Fatal(err)
	}
	return reader
}

func TestNextMatchedDirectBatchSWARMatchesScalar(t *testing.T) {
	makePart := func(vals []byte, target uint8, singleCode bool) queryReadyDirectPredicatePart {
		table := new([256]bool)
		table[target] = true
		return queryReadyDirectPredicatePart{
			column: QueryReadyExecutionColumnView{
				kind:      QueryReadyExecutionColumnCode,
				codeWidth: 1,
				rows:      len(vals),
				values:    vals,
			},
			allowed8:   table,
			singleCode: singleCode,
			targetCode: target,
		}
	}

	collect2 := func(start, rows, limit int, p0, p1 *queryReadyDirectPredicatePart) []int {
		dst := make([]int, limit)
		var out []int
		for cursor := start; cursor < rows; {
			next, n := nextMatchedDirectBatch2(cursor, rows, p0, p1, dst)
			if n == 0 {
				if next != rows {
					t.Fatalf("batch2 zero matches did not advance to rows: next=%d rows=%d", next, rows)
				}
				break
			}
			out = append(out, dst[:n]...)
			if next <= cursor {
				t.Fatalf("batch2 cursor did not advance: cursor=%d next=%d", cursor, next)
			}
			cursor = next
		}
		return out
	}

	collect3 := func(start, rows, limit int, p0, p1, p2 *queryReadyDirectPredicatePart) []int {
		dst := make([]int, limit)
		var out []int
		for cursor := start; cursor < rows; {
			next, n := nextMatchedDirectBatch3(cursor, rows, p0, p1, p2, dst)
			if n == 0 {
				if next != rows {
					t.Fatalf("batch3 zero matches did not advance to rows: next=%d rows=%d", next, rows)
				}
				break
			}
			out = append(out, dst[:n]...)
			if next <= cursor {
				t.Fatalf("batch3 cursor did not advance: cursor=%d next=%d", cursor, next)
			}
			cursor = next
		}
		return out
	}

	targets := [][3]uint8{
		{0x00, 0x01, 0x02},
		{0x01, 0x00, 0x7f},
		{0x7f, 0x80, 0xff},
		{0xff, 0xfe, 0x00},
	}

	type pattern struct {
		name string
		fill func(n int, c0, c1, c2 uint8) (v0, v1, v2 []byte)
	}
	patterns := []pattern{
		{
			name: "all_match",
			fill: func(n int, c0, c1, c2 uint8) ([]byte, []byte, []byte) {
				v0, v1, v2 := make([]byte, n), make([]byte, n), make([]byte, n)
				for i := 0; i < n; i++ {
					v0[i], v1[i], v2[i] = c0, c1, c2
				}
				return v0, v1, v2
			},
		},
		{
			name: "zero_match",
			fill: func(n int, c0, c1, c2 uint8) ([]byte, []byte, []byte) {
				v0, v1, v2 := make([]byte, n), make([]byte, n), make([]byte, n)
				for i := 0; i < n; i++ {
					v0[i], v1[i], v2[i] = c0^0x01, c1^0x01, c2^0x01
				}
				return v0, v1, v2
			},
		},
		{
			name: "borrow_trap_and_sparse",
			fill: func(n int, c0, c1, c2 uint8) ([]byte, []byte, []byte) {
				v0, v1, v2 := make([]byte, n), make([]byte, n), make([]byte, n)
				for i := 0; i < n; i++ {
					// Deliberately place target followed by target^0x01 in adjacent bytes
					// to catch any SWAR inter-byte borrow bugs.
					switch i % 11 {
					case 0:
						v0[i], v1[i], v2[i] = c0, c1, c2
					case 1:
						v0[i], v1[i], v2[i] = c0, c1^0x01, c2^0x01
					case 3:
						v0[i], v1[i], v2[i] = c0^0x01, c1, c2
					case 5:
						v0[i], v1[i], v2[i] = c0, c1^0x80, c2
					case 7:
						v0[i], v1[i], v2[i] = c0, c1, c2
					case 8:
						v0[i], v1[i], v2[i] = c0^0x01, c1^0x01, c2^0x01
					default:
						v0[i], v1[i], v2[i] = c0, c1, c2^uint8((i%7)+1)
					}
				}
				return v0, v1, v2
			},
		},
		{
			name: "alternating_dense",
			fill: func(n int, c0, c1, c2 uint8) ([]byte, []byte, []byte) {
				v0, v1, v2 := make([]byte, n), make([]byte, n), make([]byte, n)
				for i := 0; i < n; i++ {
					v0[i] = c0
					if i%6 == 0 {
						v0[i] = c0 ^ 0x01
					}
					v1[i] = c1
					if i%7 == 0 {
						v1[i] = c1 ^ 0x01
					}
					v2[i] = c2
					if i%2 == 0 {
						v2[i] = c2 ^ 0x01
					}
				}
				return v0, v1, v2
			},
		},
	}

	lengths := []int{0, 1, 7, 8, 9, 15, 16, 17, 31, 32, 33, 67, 131}
	limits := []int{1, 2, 7, 8, 9, 15, 16, 17, 31, 64, 256}
	starts := []int{0, 1, 3, 7, 8, 9}

	for _, pat := range patterns {
		t.Run(pat.name, func(t *testing.T) {
			for _, tc := range targets {
				c0, c1, c2 := tc[0], tc[1], tc[2]
				for _, n := range lengths {
					v0, v1, v2 := pat.fill(n, c0, c1, c2)
					p0Swar := makePart(v0, c0, true)
					p1Swar := makePart(v1, c1, true)
					p2Swar := makePart(v2, c2, true)
					p0Scalar := makePart(v0, c0, false)
					p1Scalar := makePart(v1, c1, false)
					p2Scalar := makePart(v2, c2, false)

					for _, start := range starts {
						if start > n {
							continue
						}
						for _, limit := range limits {
							got2 := collect2(start, n, limit, &p0Swar, &p1Swar)
							want2 := collect2(start, n, limit, &p0Scalar, &p1Scalar)
							if !slices.Equal(got2, want2) {
								t.Fatalf("batch2 mismatch (pat=%s c=%v n=%d start=%d limit=%d):\ngot =%v\nwant=%v",
									pat.name, tc, n, start, limit, got2, want2)
							}
							got3 := collect3(start, n, limit, &p0Swar, &p1Swar, &p2Swar)
							want3 := collect3(start, n, limit, &p0Scalar, &p1Scalar, &p2Scalar)
							if !slices.Equal(got3, want3) {
								t.Fatalf("batch3 mismatch (pat=%s c=%v n=%d start=%d limit=%d):\ngot =%v\nwant=%v",
									pat.name, tc, n, start, limit, got3, want3)
							}
						}
					}
				}
			}
		})
	}
}

func BenchmarkQueryReadyDirectHighCardinalityQ4Q5(b *testing.B) {
	const (
		totalRows      = 2_000_000
		partRows       = 125_000
		didCardinality = 600_000
	)
	reader := queryReadyJSONBenchBenchmarkReaderPartsWithCardinality(b, totalRows, 0, partRows, didCardinality)
	cases := []struct {
		name string
		req  QueryReadyOperatorRequest
	}{
		{
			name: "q2",
			req: QueryReadyOperatorRequest{
				Kind:           QueryReadyOperatorGroupCountAndDistinct,
				GroupColumn:    "event",
				DistinctColumn: "did",
				Predicates: []QueryReadyStringPredicate{
					{Column: "kind", Values: []string{"commit"}},
					{Column: "operation", Values: []string{"create"}},
				},
			},
		},
		{
			name: "q4",
			req: QueryReadyOperatorRequest{
				Kind:              QueryReadyOperatorGroupMinInt64,
				GroupColumn:       "did",
				ValueColumn:       "time_us",
				TopK:              10,
				Order:             QueryReadyOrderInt64Asc,
				SkipEmptyGroupKey: true,
				Predicates:        queryReadyPostPredicates(),
			},
		},
		{
			name: "q5",
			req: QueryReadyOperatorRequest{
				Kind:              QueryReadyOperatorGroupInt64Span,
				GroupColumn:       "did",
				ValueColumn:       "time_us",
				TopK:              10,
				Order:             QueryReadyOrderInt64Desc,
				SkipEmptyGroupKey: true,
				Predicates:        queryReadyPostPredicates(),
			},
		},
	}
	for _, tc := range cases {
		b.Run(tc.name+"/run", func(b *testing.B) {
			runner, err := PrepareQueryReadyOperator(reader, tc.req)
			if err != nil {
				b.Fatal(err)
			}
			warm, err := runner.Run()
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(warm.Stats.RowsScanned))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				queryReadyBenchmarkResult, err = runner.Run()
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(warm.Stats.ScratchBytes), "scratch_B")
			b.ReportMetric(float64(warm.Stats.FusedPredicateReductionWorkers), "fused_workers")
		})
		b.Run(tc.name+"/prepare_and_run", func(b *testing.B) {
			runner, err := PrepareQueryReadyOperator(reader, tc.req)
			if err != nil {
				b.Fatal(err)
			}
			warm, err := runner.Run()
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(warm.Stats.RowsScanned))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				op, err := PrepareQueryReadyOperator(reader, tc.req)
				if err != nil {
					b.Fatal(err)
				}
				queryReadyBenchmarkResult, err = op.Run()
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(warm.Stats.ScratchBytes), "scratch_B")
			b.ReportMetric(float64(warm.Stats.FusedPredicateReductionWorkers), "fused_workers")
		})
	}
}

func queryReadyQ2BenchmarkReader(b testing.TB, totalRows, partRows, groupCardinality, didCardinality int) *QueryReadyBaseDeltaReader {
	b.Helper()
	events := make([]string, groupCardinality)
	for i := range events {
		events[i] = fmt.Sprintf("app.bsky.feed.event_%02d", i)
	}
	didTable := make([]string, didCardinality)
	for i := range didTable {
		didTable[i] = fmt.Sprintf("did:plc:%06d", i)
	}
	ids := make([]int64, totalRows)
	event := make([]string, totalRows)
	did := make([]string, totalRows)
	kind := make([]string, totalRows)
	operation := make([]string, totalRows)
	times := make([]int64, totalRows)
	for i := 0; i < totalRows; i++ {
		ids[i] = int64(i + 1)
		event[i] = events[i%groupCardinality]
		did[i] = didTable[(i*7)%didCardinality]
		if i%6 == 0 {
			kind[i] = "identity"
		} else {
			kind[i] = "commit"
		}
		if i%7 == 0 {
			operation[i] = "delete"
		} else {
			operation[i] = "create"
		}
		times[i] = int64(i%86_400) * 1_000_000
	}
	baseParts := make([]QueryReadyBasePartInput, 0, (totalRows+partRows-1)/partRows)
	for first, partID := 0, uint64(9801); first < totalRows; first, partID = first+partRows, partID+1 {
		limit := min(first+partRows, totalRows)
		baseParts = append(baseParts, QueryReadyBasePartInput{
			SourceGeneration: 1,
			Image: queryReadyJSONBenchImageWithGranules(b, partID,
				ids[first:limit], event[first:limit], did[first:limit], kind[first:limit], operation[first:limit], times[first:limit], 8_192),
		})
	}
	baseBuilt, err := BuildQueryReadyBaseGeneration(queryReadyBaseTestIdentity(1), baseParts)
	if err != nil {
		b.Fatal(err)
	}
	base, err := OpenQueryReadyBaseGeneration(baseBuilt.Bytes, queryReadyBaseTestIdentity(1))
	if err != nil {
		b.Fatal(err)
	}
	reader, err := NewQueryReadyBaseDeltaReader(base, nil, QueryReadyBaseDeltaOptions{
		SnapshotGeneration: 1,
		Bound:              QueryReadyDeltaBoundPolicy{MaxVisibleGenerations: 1, MaxAccumulatedDeltaParts: 1, MaxRows: int64(totalRows), MaxBytes: 1 << 30},
	})
	if err != nil {
		b.Fatal(err)
	}
	return reader
}

func BenchmarkQueryReadyDirectHighCardinalityQ2(b *testing.B) {
	const (
		totalRows      = 2_000_000
		partRows       = 125_000
		didCardinality = 600_000
	)
	req := QueryReadyOperatorRequest{
		Kind:           QueryReadyOperatorGroupCountAndDistinct,
		GroupColumn:    "event",
		DistinctColumn: "did",
		Predicates: []QueryReadyStringPredicate{
			{Column: "kind", Values: []string{"commit"}},
			{Column: "operation", Values: []string{"create"}},
		},
	}
	shapes := []struct {
		name             string
		groupCardinality int
	}{
		// 16 groups x 600k dids (~1.2 MiB/worker bitset: worker-local on <=28 cores).
		{name: "16g_600k", groupCardinality: 16},
		// 80 groups x 600k dids (~6 MiB bitset, matching 100M Bluesky 16g x 3M dids: shared-atomic on >=7 cores).
		{name: "80g_600k", groupCardinality: 80},
	}
	for _, shape := range shapes {
		b.Run(shape.name, func(b *testing.B) {
			reader := queryReadyQ2BenchmarkReader(b, totalRows, partRows, shape.groupCardinality, didCardinality)
			b.Run("run", func(b *testing.B) {
				runner, err := PrepareQueryReadyOperator(reader, req)
				if err != nil {
					b.Fatal(err)
				}
				warm, err := runner.Run()
				if err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				b.SetBytes(int64(warm.Stats.RowsScanned))
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					queryReadyBenchmarkResult, err = runner.Run()
					if err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(warm.Stats.ScratchBytes), "scratch_B")
				b.ReportMetric(float64(warm.Stats.FusedPredicateReductionWorkers), "fused_workers")
			})
			b.Run("prepare_and_run", func(b *testing.B) {
				runner, err := PrepareQueryReadyOperator(reader, req)
				if err != nil {
					b.Fatal(err)
				}
				warm, err := runner.Run()
				if err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				b.SetBytes(int64(warm.Stats.RowsScanned))
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					op, err := PrepareQueryReadyOperator(reader, req)
					if err != nil {
						b.Fatal(err)
					}
					queryReadyBenchmarkResult, err = op.Run()
					if err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(warm.Stats.ScratchBytes), "scratch_B")
				b.ReportMetric(float64(warm.Stats.FusedPredicateReductionWorkers), "fused_workers")
			})
		})
	}
}

func TestQueryReadyDirectGroupDistinctSharedAtomicParity(t *testing.T) {
	origThreshold := queryReadyMaxDistinctParallelWorkerBytes
	defer func() { queryReadyMaxDistinctParallelWorkerBytes = origThreshold }()

	// Helper that runs both worker-local (reference) and shared-atomic paths and
	// verifies exact parity, repeated-run buffer reuse/reset, and scratch sizing.
	assertParity := func(t *testing.T, reader *QueryReadyBaseDeltaReader, req QueryReadyOperatorRequest) {
		t.Helper()
		queryReadyMaxDistinctParallelWorkerBytes = 1 << 30
		refOp, err := PrepareQueryReadyOperator(reader, req)
		if err != nil {
			t.Fatalf("prepare reference: %v", err)
		}
		refRes, err := refOp.Run()
		if err != nil {
			t.Fatalf("run reference: %v", err)
		}

		queryReadyMaxDistinctParallelWorkerBytes = 1
		atomicOp, err := PrepareQueryReadyOperator(reader, req)
		if err != nil {
			t.Fatalf("prepare atomic: %v", err)
		}
		for iter := 0; iter < 3; iter++ {
			gotRes, err := atomicOp.Run()
			if err != nil {
				t.Fatalf("run atomic iter=%d: %v", iter, err)
			}
			if !slices.Equal(gotRes.Groups, refRes.Groups) {
				t.Fatalf("iter=%d groups mismatch:\ngot =%+v\nwant=%+v", iter, gotRes.Groups, refRes.Groups)
			}
			if gotRes.Stats.RowsMatched != refRes.Stats.RowsMatched {
				t.Fatalf("iter=%d rowsMatched=%d want %d", iter, gotRes.Stats.RowsMatched, refRes.Stats.RowsMatched)
			}
			if atomicOp.distinctBitWords > 0 && gotRes.Stats.FusedPredicateReductionWorkers >= 2 {
				if cap(atomicOp.distinctBits) != 0 {
					t.Fatalf("iter=%d shared-atomic path allocated non-atomic distinctBits cap=%d", iter, cap(atomicOp.distinctBits))
				}
				if cap(atomicOp.distinctWorkerBits) != 0 {
					t.Fatalf("iter=%d shared-atomic path allocated distinctWorkerBits cap=%d", iter, cap(atomicOp.distinctWorkerBits))
				}
				if cap(atomicOp.distinctAtomicBits) != atomicOp.distinctBitWords {
					t.Fatalf("iter=%d distinctAtomicBits cap=%d want %d", iter, cap(atomicOp.distinctAtomicBits), atomicOp.distinctBitWords)
				}
				wantMinBitsetBytes := int64(atomicOp.distinctBitWords) * 8
				if gotRes.Stats.ScratchBytes < wantMinBitsetBytes {
					t.Fatalf("iter=%d ScratchBytes=%d < atomic bitset bytes=%d", iter, gotRes.Stats.ScratchBytes, wantMinBitsetBytes)
				}
			}
		}
	}

	buildDenseReader := func(t *testing.T, numParts, rowsPerPart, groupCard, didCard int) *QueryReadyBaseDeltaReader {
		t.Helper()
		baseParts := make([]QueryReadyBasePartInput, 0, numParts)
		for p := 0; p < numParts; p++ {
			ids := make([]int64, rowsPerPart)
			event := make([]string, rowsPerPart)
			did := make([]string, rowsPerPart)
			kind := make([]string, rowsPerPart)
			operation := make([]string, rowsPerPart)
			times := make([]int64, rowsPerPart)
			for i := 0; i < rowsPerPart; i++ {
				row := p*rowsPerPart + i
				ids[i] = int64(row + 1)
				event[i] = fmt.Sprintf("evt_%04d", (row*3+p)%groupCard)
				did[i] = fmt.Sprintf("did:plc:%06d", (row*7+p*13)%didCard)
				if row%5 == 0 {
					kind[i] = "identity"
				} else {
					kind[i] = "commit"
				}
				if row%7 == 0 {
					operation[i] = "delete"
				} else {
					operation[i] = "create"
				}
				times[i] = int64(row%86_400) * 1_000_000
			}
			baseParts = append(baseParts, QueryReadyBasePartInput{
				SourceGeneration: 1,
				Image:            queryReadyJSONBenchImageWithGranules(t, uint64(9901+p), ids, event, did, kind, operation, times, 256),
			})
		}
		built, err := BuildQueryReadyBaseGeneration(queryReadyBaseTestIdentity(1), baseParts)
		if err != nil {
			t.Fatal(err)
		}
		base, err := OpenQueryReadyBaseGeneration(built.Bytes, queryReadyBaseTestIdentity(1))
		if err != nil {
			t.Fatal(err)
		}
		reader, err := NewQueryReadyBaseDeltaReader(base, nil, QueryReadyBaseDeltaOptions{
			SnapshotGeneration: 1,
			Bound:              QueryReadyDeltaBoundPolicy{MaxVisibleGenerations: 1, MaxAccumulatedDeltaParts: 1, MaxRows: int64(numParts * rowsPerPart), MaxBytes: 1 << 29},
		})
		if err != nil {
			t.Fatal(err)
		}
		return reader
	}

	predSets := []struct {
		name  string
		preds []QueryReadyStringPredicate
	}{
		{name: "pred0", preds: nil},
		{name: "pred1", preds: []QueryReadyStringPredicate{{Column: "kind", Values: []string{"commit"}}}},
		{name: "pred2", preds: []QueryReadyStringPredicate{{Column: "kind", Values: []string{"commit"}}, {Column: "operation", Values: []string{"create"}}}},
		{name: "pred3", preds: []QueryReadyStringPredicate{{Column: "kind", Values: []string{"commit"}}, {Column: "operation", Values: []string{"create"}}, {Column: "event", Values: []string{"evt_0000", "evt_0001", "evt_0002", "evt_0003"}}}},
	}

	t.Run("code1_group_code1_distinct", func(t *testing.T) {
		reader := buildDenseReader(t, 6, 400, 12, 80)
		for _, kind := range []QueryReadyOperatorKind{QueryReadyOperatorGroupCountDistinct, QueryReadyOperatorGroupCountAndDistinct} {
			for _, ps := range predSets {
				t.Run(string(kind)+"/"+ps.name, func(t *testing.T) {
					assertParity(t, reader, QueryReadyOperatorRequest{
						Kind: kind, GroupColumn: "event", DistinctColumn: "did", Predicates: ps.preds,
					})
				})
			}
		}
	})

	t.Run("code1_group_code2_distinct", func(t *testing.T) {
		reader := buildDenseReader(t, 6, 600, 16, 400)
		for _, ps := range predSets {
			t.Run(ps.name, func(t *testing.T) {
				assertParity(t, reader, QueryReadyOperatorRequest{
					Kind: QueryReadyOperatorGroupCountAndDistinct, GroupColumn: "event", DistinctColumn: "did", Predicates: ps.preds,
				})
			})
		}
	})

	t.Run("code2_group_code2_distinct_non_fastCode1", func(t *testing.T) {
		reader := buildDenseReader(t, 6, 600, 300, 400)
		for _, ps := range predSets {
			t.Run(ps.name, func(t *testing.T) {
				assertParity(t, reader, QueryReadyOperatorRequest{
					Kind: QueryReadyOperatorGroupCountAndDistinct, GroupColumn: "event", DistinctColumn: "did", Predicates: ps.preds,
				})
			})
		}
	})

	t.Run("code1_group_code4_distinct_parallel_clear_and_popcount", func(t *testing.T) {
		// 66,000 distinct values forces 4-byte codes (>65535) and >= 8192 bitWords
		// (10 groups * 66,000 = 660,000 bits = 10,313 words) for parallel clear + popcount.
		// Build 1 part with >65535 distincts and 5 smaller parts so codeWidth=4 is hit.
		const numParts = 6
		const bigPartRows = 66_000
		const smallPartRows = 2_000
		baseParts := make([]QueryReadyBasePartInput, 0, numParts)
		totalRows := 0
		for p := 0; p < numParts; p++ {
			rows := smallPartRows
			if p == 0 {
				rows = bigPartRows
			}
			ids := make([]int64, rows)
			event := make([]string, rows)
			did := make([]string, rows)
			kind := make([]string, rows)
			operation := make([]string, rows)
			times := make([]int64, rows)
			for i := 0; i < rows; i++ {
				ids[i] = int64(totalRows + i + 1)
				event[i] = fmt.Sprintf("evt_%02d", i%10)
				if p == 0 {
					did[i] = fmt.Sprintf("did:plc:%06d", i)
				} else {
					did[i] = fmt.Sprintf("did:plc:%06d", (i*31+p)%bigPartRows)
				}
				if i%4 == 0 {
					kind[i] = "identity"
				} else {
					kind[i] = "commit"
				}
				if i%5 == 0 {
					operation[i] = "delete"
				} else {
					operation[i] = "create"
				}
				times[i] = int64(i%86_400) * 1_000_000
			}
			totalRows += rows
			baseParts = append(baseParts, QueryReadyBasePartInput{
				SourceGeneration: 1,
				Image:            queryReadyJSONBenchImageWithGranules(t, uint64(9951+p), ids, event, did, kind, operation, times, 4096),
			})
		}
		built, err := BuildQueryReadyBaseGeneration(queryReadyBaseTestIdentity(1), baseParts)
		if err != nil {
			t.Fatal(err)
		}
		base, err := OpenQueryReadyBaseGeneration(built.Bytes, queryReadyBaseTestIdentity(1))
		if err != nil {
			t.Fatal(err)
		}
		reader, err := NewQueryReadyBaseDeltaReader(base, nil, QueryReadyBaseDeltaOptions{
			SnapshotGeneration: 1,
			Bound:              QueryReadyDeltaBoundPolicy{MaxVisibleGenerations: 1, MaxAccumulatedDeltaParts: 1, MaxRows: int64(totalRows), MaxBytes: 1 << 29},
		})
		if err != nil {
			t.Fatal(err)
		}
		// 10 active groups (>= workers on <=10 cores) and 2 active groups (< workers)
		// to exercise both branches of computeDistinctCountsAtomic.
		assertParity(t, reader, QueryReadyOperatorRequest{
			Kind: QueryReadyOperatorGroupCountAndDistinct, GroupColumn: "event", DistinctColumn: "did",
		})
		assertParity(t, reader, QueryReadyOperatorRequest{
			Kind: QueryReadyOperatorGroupCountAndDistinct, GroupColumn: "event", DistinctColumn: "did",
			Predicates: []QueryReadyStringPredicate{
				{Column: "kind", Values: []string{"commit"}},
				{Column: "operation", Values: []string{"create"}},
			},
		})
		assertParity(t, reader, QueryReadyOperatorRequest{
			Kind: QueryReadyOperatorGroupCountAndDistinct, GroupColumn: "event", DistinctColumn: "did",
			Predicates: []QueryReadyStringPredicate{
				{Column: "event", Values: []string{"evt_00", "evt_01"}},
			},
		})
	})

	t.Run("nullable_empty_and_absent_values", func(t *testing.T) {
		const numParts = 6
		const rowsPerPart = 120
		opts := Options{
			SchemaVersion: 1, SchemaMode: ColumnSchemaFixed,
			Columns: []ColumnDefinition{
				{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone},
				{Name: "event", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingNullableInt64, Compression: CompressionNone, Cardinality: 3},
				{Name: "did", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingNullableInt64, Compression: CompressionNone, Cardinality: 4},
				{Name: "kind", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Compression: CompressionNone, Cardinality: 2},
				{Name: "operation", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Compression: CompressionNone, Cardinality: 2},
			},
			LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
			SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
			PartPolicy:        ColumnPartPolicy{RowsPerGranule: 32},
		}
		baseParts := make([]QueryReadyBasePartInput, 0, numParts)
		for p := 0; p < numParts; p++ {
			ids := make([]int64, rowsPerPart)
			evCodes := make([]int64, rowsPerPart)
			evNulls := make([]bool, rowsPerPart)
			evDefs := make([]bool, rowsPerPart)
			didCodes := make([]int64, rowsPerPart)
			didNulls := make([]bool, rowsPerPart)
			didDefs := make([]bool, rowsPerPart)
			kindCodes := make([]int64, rowsPerPart)
			opCodes := make([]int64, rowsPerPart)
			for i := 0; i < rowsPerPart; i++ {
				row := p*rowsPerPart + i
				ids[i] = int64(row + 1)
				switch row % 5 {
				case 0:
					evNulls[i] = true
				case 1:
					evDefs[i] = true
				default:
					evCodes[i] = int64(row % 3)
				}
				switch row % 6 {
				case 0:
					didNulls[i] = true
				case 1:
					didDefs[i] = true
				default:
					didCodes[i] = int64(row % 4)
				}
				kindCodes[i] = int64(row % 2)
				opCodes[i] = int64((row / 2) % 2)
			}
			part, err := BuildColumnPart(uint64(9981+p), opts, Batch{
				Rows: rowsPerPart,
				Columns: map[string][]int64{
					"id": ids, "event": evCodes, "did": didCodes, "kind": kindCodes, "operation": opCodes,
				},
				Nulls:    map[string][]bool{"event": evNulls, "did": didNulls},
				Defaults: map[string][]bool{"event": evDefs, "did": didDefs},
			})
			if err != nil {
				t.Fatal(err)
			}
			img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
				Dictionaries: map[string]map[string]int64{
					"event":     {"post": 0, "like": 1, "": 2},
					"did":       {"alice": 0, "bob": 1, "carol": 2, "": 3},
					"kind":      {"commit": 0, "identity": 1},
					"operation": {"create": 0, "delete": 1},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			baseParts = append(baseParts, QueryReadyBasePartInput{SourceGeneration: 1, Image: img})
		}
		built, err := BuildQueryReadyBaseGeneration(queryReadyBaseTestIdentity(1), baseParts)
		if err != nil {
			t.Fatal(err)
		}
		base, err := OpenQueryReadyBaseGeneration(built.Bytes, queryReadyBaseTestIdentity(1))
		if err != nil {
			t.Fatal(err)
		}
		reader, err := NewQueryReadyBaseDeltaReader(base, nil, QueryReadyBaseDeltaOptions{
			SnapshotGeneration: 1,
			Bound:              QueryReadyDeltaBoundPolicy{MaxVisibleGenerations: 1, MaxAccumulatedDeltaParts: 1, MaxRows: numParts * rowsPerPart, MaxBytes: 1 << 24},
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, ps := range predSets[:3] {
			t.Run(ps.name, func(t *testing.T) {
				assertParity(t, reader, QueryReadyOperatorRequest{
					Kind: QueryReadyOperatorGroupCountAndDistinct, GroupColumn: "event", DistinctColumn: "did", Predicates: ps.preds,
				})
			})
		}
	})
}

func TestQueryReadyGroupDistinctCellBound(t *testing.T) {
	if queryReadyMaxGroupDistinctCells != 1024<<20 {
		t.Fatalf("queryReadyMaxGroupDistinctCells=%d want %d", queryReadyMaxGroupDistinctCells, 1024<<20)
	}

	t.Run("helper_bounds_and_overflow_safety", func(t *testing.T) {
		validCases := []struct {
			name      string
			groups    int
			distinct  int
			wantWords int
		}{
			{name: "zero_groups", groups: 0, distinct: 10_255_905, wantWords: 0},
			{name: "zero_distinct", groups: 45, distinct: 0, wantWords: 0},
			{name: "bluesky_1b_q2", groups: 45, distinct: 10_255_905, wantWords: (45*10_255_905 + 63) / 64},
			{name: "exact_cell_bound_square", groups: 32_768, distinct: 32_768, wantWords: (1024 << 20) / 64},
			{name: "exact_cell_bound_1024x1M", groups: 1024, distinct: 1 << 20, wantWords: (1024 << 20) / 64},
			{name: "exact_cell_bound_1xMax", groups: 1, distinct: queryReadyMaxGroupDistinctCells, wantWords: queryReadyMaxGroupDistinctCells / 64},
		}
		for _, tc := range validCases {
			t.Run(tc.name, func(t *testing.T) {
				words, err := queryReadyGroupDistinctBitWords(tc.groups, tc.distinct)
				if err != nil {
					t.Fatalf("queryReadyGroupDistinctBitWords(%d, %d) unexpected error: %v", tc.groups, tc.distinct, err)
				}
				if words != tc.wantWords {
					t.Fatalf("queryReadyGroupDistinctBitWords(%d, %d)=%d want %d", tc.groups, tc.distinct, words, tc.wantWords)
				}
			})
		}

		exceedCases := []struct {
			name     string
			groups   int
			distinct int
		}{
			{name: "one_over_bound", groups: 1, distinct: queryReadyMaxGroupDistinctCells + 1},
			{name: "bluesky_groups_over_bound", groups: 45, distinct: queryReadyMaxGroupDistinctCells/45 + 1},
			{name: "square_plus_one", groups: 32_769, distinct: 32_768},
			{name: "overflow_2xMaxInt", groups: 2, distinct: math.MaxInt},
			{name: "overflow_MaxIntx2", groups: math.MaxInt, distinct: 2},
			{name: "overflow_MaxIntx1", groups: math.MaxInt, distinct: 1},
			{name: "overflow_1Mx1M", groups: 1 << 20, distinct: 1 << 20},
		}
		for _, tc := range exceedCases {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := queryReadyGroupDistinctBitWords(tc.groups, tc.distinct); err == nil || !strings.Contains(err.Error(), "exceed cell bound") {
					t.Fatalf("queryReadyGroupDistinctBitWords(%d, %d) err=%v want error containing %q", tc.groups, tc.distinct, err, "exceed cell bound")
				}
			})
		}

		if _, err := queryReadyGroupDistinctBitWords(-1, 10); err == nil {
			t.Fatalf("expected error for negative groups")
		}
		if _, err := queryReadyGroupDistinctBitWords(10, -1); err == nil {
			t.Fatalf("expected error for negative distinct")
		}
	})

	t.Run("prepare_operator_enforces_bound", func(t *testing.T) {
		buildReader := func(t *testing.T, groupCount, distinctCount int) *QueryReadyBaseDeltaReader {
			t.Helper()
			rows := max(groupCount, distinctCount)
			ids := make([]int64, rows)
			event := make([]string, rows)
			did := make([]string, rows)
			kind := make([]string, rows)
			operation := make([]string, rows)
			times := make([]int64, rows)
			for i := 0; i < rows; i++ {
				ids[i] = int64(i + 1)
				event[i] = fmt.Sprintf("g%d", i%groupCount)
				did[i] = fmt.Sprintf("d%d", i%distinctCount)
				kind[i] = "commit"
				operation[i] = "create"
				times[i] = int64(i)
			}
			img := queryReadyJSONBenchImageWithGranules(t, uint64(9991+groupCount), ids, event, did, kind, operation, times, 4096)
			built, err := BuildQueryReadyBaseGeneration(queryReadyBaseTestIdentity(1), []QueryReadyBasePartInput{
				{SourceGeneration: 1, Image: img},
			})
			if err != nil {
				t.Fatal(err)
			}
			base, err := OpenQueryReadyBaseGeneration(built.Bytes, queryReadyBaseTestIdentity(1))
			if err != nil {
				t.Fatal(err)
			}
			reader, err := NewQueryReadyBaseDeltaReader(base, nil, QueryReadyBaseDeltaOptions{
				SnapshotGeneration: 1,
				Bound:              QueryReadyDeltaBoundPolicy{MaxVisibleGenerations: 1, MaxAccumulatedDeltaParts: 1, MaxRows: int64(rows), MaxBytes: 1 << 28},
			})
			if err != nil {
				t.Fatal(err)
			}
			return reader
		}

		// 32,767 non-empty values + 1 empty domain slot = 32,768 per dimension:
		// 32,768 x 32,768 = 1,073,741,824 = 1024 << 20 (exact bound, above old 64 << 20).
		atBound := buildReader(t, 32_767, 32_767)
		for _, kind := range []QueryReadyOperatorKind{QueryReadyOperatorGroupCountDistinct, QueryReadyOperatorGroupCountAndDistinct} {
			op, err := PrepareQueryReadyOperator(atBound, QueryReadyOperatorRequest{
				Kind: kind, GroupColumn: "event", DistinctColumn: "did",
			})
			if err != nil {
				t.Fatalf("PrepareQueryReadyOperator(%s) at exact bound failed: %v", kind, err)
			}
			if op.groupDomain.len() != 32_768 || op.distinctDomain.len() != 32_768 {
				t.Fatalf("PrepareQueryReadyOperator(%s) domain lens=%dx%d want 32768x32768", kind, op.groupDomain.len(), op.distinctDomain.len())
			}
			if op.distinctBitWords != (1024<<20)/64 {
				t.Fatalf("PrepareQueryReadyOperator(%s) distinctBitWords=%d want %d", kind, op.distinctBitWords, (1024<<20)/64)
			}
		}

		// 32,769 x 32,768 = 1,073,774,592 > 1024 << 20 (must fail closed).
		overBound := buildReader(t, 32_768, 32_767)
		for _, kind := range []QueryReadyOperatorKind{QueryReadyOperatorGroupCountDistinct, QueryReadyOperatorGroupCountAndDistinct} {
			if _, err := PrepareQueryReadyOperator(overBound, QueryReadyOperatorRequest{
				Kind: kind, GroupColumn: "event", DistinctColumn: "did",
			}); err == nil || !strings.Contains(err.Error(), "exceed cell bound") {
				t.Fatalf("PrepareQueryReadyOperator(%s) over bound err=%v want error containing %q", kind, err, "exceed cell bound")
			}
		}
	})
}

func TestQueryReadyDirectGroupCountParallelPartLocalHistogramEdgeCases(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		t.Skip("parallel direct test requires at least two runnable workers")
	}

	buildParts := func(t *testing.T, rowCounts []int, absentFn func(partIdx, row int) bool) (*QueryReadyOperator, map[string]int, int) {
		t.Helper()
		dictVals := []string{"app.bsky.feed.like", "app.bsky.graph.follow", "app.bsky.feed.post", "app.bsky.feed.repost"}
		want := make(map[string]int)
		wantTranslated := 0
		var parts []queryReadyExecutionPart
		byPart := make([][]int, len(rowCounts))
		for p, rows := range rowCounts {
			vals := make([]byte, rows)
			var abs []byte
			if absentFn != nil {
				abs = make([]byte, (rows+7)/8)
			}
			for r := 0; r < rows; r++ {
				if absentFn != nil && absentFn(p, r) {
					abs[r>>3] |= 1 << uint(r&7)
					want[""]++
					continue
				}
				code := byte((p + r*3) % len(dictVals))
				vals[r] = code
				want[dictVals[code]]++
				wantTranslated++
			}
			parts = append(parts, queryReadyExecutionPart{
				role: PartRoleBase,
				part: &ColumnPart{Descriptor: ColumnPartDescriptor{RowCount: rows}},
				direct: []QueryReadyExecutionColumnView{{
					codeWidth: 1,
					values:    vals,
					absent:    abs,
				}},
			})
			// Map local codes 0..3 -> global codes 0..3 (emptyGlobal = 4).
			byPart[p] = []int{0, 1, 2, 3}
		}
		values := append([]string(nil), dictVals...)
		values = append(values, "")
		op := &QueryReadyOperator{
			request:        QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupCount, GroupColumn: "event"},
			parts:          parts,
			groupProjected: 0,
			counts:         make([]int, len(values)),
			groupDomain: queryReadyExecutionDomain{
				values:      values,
				byPart:      byPart,
				emptyGlobal: len(dictVals),
			},
		}
		return op, want, wantTranslated
	}

	cases := []struct {
		name      string
		rowCounts []int
		absentFn  func(partIdx, row int) bool
	}{
		{name: "non_nullable_various_lengths", rowCounts: []int{0, 1, 7, 8, 9, 63, 64, 65, 131, 513}, absentFn: nil},
		{name: "nullable_zero_absent", rowCounts: []int{0, 1, 7, 63, 64, 65, 131, 513}, absentFn: func(int, int) bool { return false }},
		{name: "nullable_sparse_bluesky", rowCounts: []int{1, 7, 63, 64, 65, 131, 513, 1029}, absentFn: func(p, r int) bool { return (p+r)%137 == 0 }},
		{name: "nullable_mixed_byte_and_word", rowCounts: []int{7, 63, 64, 65, 131, 257}, absentFn: func(p, r int) bool {
			// Exercise all-absent 64-row blocks, all-present 64-row blocks, all-absent 8-row bytes, and mixed bits.
			blk := r / 64
			switch blk % 4 {
			case 0:
				return false
			case 1:
				return true
			case 2:
				return (r/8)%2 == 1
			default:
				return (p+r)%3 == 0
			}
		}},
		{name: "nullable_all_absent", rowCounts: []int{1, 7, 63, 64, 65, 131}, absentFn: func(int, int) bool { return true }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			op, want, wantTranslated := buildParts(t, tc.rowCounts, tc.absentFn)
			res, ok := op.runDirectGroupCountParallel(QueryReadyExecutionStats{}, 4)
			if !ok {
				t.Fatalf("runDirectGroupCountParallel returned ok=false")
			}
			if res.err != nil {
				t.Fatalf("runDirectGroupCountParallel err=%v", res.err)
			}
			if res.result.Stats.CodeTranslations != wantTranslated {
				t.Fatalf("CodeTranslations=%d want %d", res.result.Stats.CodeTranslations, wantTranslated)
			}
			got := make(map[string]int, len(res.result.Groups))
			for _, g := range res.result.Groups {
				got[g.Key] = g.Count
			}
			if len(got) != len(want) {
				t.Fatalf("groups len=%d want %d (got=%v want=%v)", len(got), len(want), got, want)
			}
			for k, w := range want {
				if got[k] != w {
					t.Fatalf("group %q count=%d want %d", k, got[k], w)
				}
			}
		})
	}

	t.Run("nullable_missing_empty_domain_errors", func(t *testing.T) {
		op, _, _ := buildParts(t, []int{65, 70}, func(_, r int) bool { return r == 64 })
		op.groupDomain.emptyGlobal = -1
		res, ok := op.runDirectGroupCountParallel(QueryReadyExecutionStats{}, 2)
		if !ok || res.err == nil || !strings.Contains(res.err.Error(), "no empty domain") {
			t.Fatalf("got ok=%v err=%v want no empty domain error", ok, res.err)
		}
	})

	t.Run("out_of_domain_code_errors", func(t *testing.T) {
		for _, nullable := range []bool{false, true} {
			var fn func(int, int) bool
			if nullable {
				fn = func(_, r int) bool { return r == 0 }
			}
			op, _, _ := buildParts(t, []int{65, 70}, fn)
			op.parts[1].direct[0].values[66] = 99
			res, ok := op.runDirectGroupCountParallel(QueryReadyExecutionStats{}, 2)
			if !ok || res.err == nil || !strings.Contains(res.err.Error(), "outside domain") {
				t.Fatalf("nullable=%v: got ok=%v err=%v want outside domain error", nullable, ok, res.err)
			}
		}
	})
}

func BenchmarkQueryReadyDirectGroupCountParallelNullable(b *testing.B) {
	if runtime.GOMAXPROCS(0) < 2 {
		b.Skip("parallel direct benchmark requires at least two runnable workers")
	}
	const (
		totalRows = 1_000_000
		partRows  = 16_000
		numParts  = totalRows / partRows
		dictSize  = 45
	)
	values := make([]string, dictSize+1)
	for i := 0; i < dictSize; i++ {
		values[i] = fmt.Sprintf("app.bsky.feed.event_%02d", i)
	}
	parts := make([]queryReadyExecutionPart, numParts)
	byPart := make([][]int, numParts)
	for p := 0; p < numParts; p++ {
		vals := make([]byte, partRows)
		abs := make([]byte, (partRows+7)/8)
		for r := 0; r < partRows; r++ {
			if (p*partRows+r)%160 == 0 {
				abs[r>>3] |= 1 << uint(r&7)
				continue
			}
			vals[r] = byte((r * 7) % dictSize)
		}
		parts[p] = queryReadyExecutionPart{
			role: PartRoleBase,
			part: &ColumnPart{Descriptor: ColumnPartDescriptor{RowCount: partRows}},
			direct: []QueryReadyExecutionColumnView{{
				codeWidth: 1,
				values:    vals,
				absent:    abs,
			}},
		}
		tr := make([]int, dictSize)
		for i := range tr {
			tr[i] = i
		}
		byPart[p] = tr
	}
	op := &QueryReadyOperator{
		request:        QueryReadyOperatorRequest{Kind: QueryReadyOperatorGroupCount, GroupColumn: "event"},
		parts:          parts,
		groupProjected: 0,
		counts:         make([]int, len(values)),
		groupDomain: queryReadyExecutionDomain{
			values:      values,
			byPart:      byPart,
			emptyGlobal: dictSize,
		},
	}
	workers := runtime.GOMAXPROCS(0)
	b.ReportAllocs()
	b.SetBytes(totalRows)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		clear(op.counts)
		op.resultGroups = op.resultGroups[:0]
		res, ok := op.runDirectGroupCountParallel(QueryReadyExecutionStats{}, workers)
		if !ok || res.err != nil {
			b.Fatalf("ok=%v err=%v", ok, res.err)
		}
		queryReadyBenchmarkResult = res.result
	}
}

func TestQueryReadyDirectGroupInt64AndPred1ParallelParity(t *testing.T) {
	// Build 4 parts with codeWidth=1 and codeWidth=2, testing Sum/Min/Max (unfiltered + 1-pred filtered)
	// and Count (1-pred filtered), including MinInt64/MaxInt64 edge values and overflow.
	buildOp := func(kind QueryReadyOperatorKind, codeWidth int, withPred bool, valsByPart [][]int64, gCodesByPart [][]int, pCodesByPart [][]byte) *QueryReadyOperator {
		dictVals := []string{"g0", "g1", "g2", "g3"}
		parts := make([]queryReadyExecutionPart, len(valsByPart))
		byPart := make([][]int, len(valsByPart))
		for pi := range valsByPart {
			rows := len(valsByPart[pi])
			var gBytes []byte
			if codeWidth == 1 {
				gBytes = make([]byte, rows)
				for r, c := range gCodesByPart[pi] {
					gBytes[r] = byte(c)
				}
			} else {
				gBytes = make([]byte, rows*2)
				for r, c := range gCodesByPart[pi] {
					binary.LittleEndian.PutUint16(gBytes[r*2:], uint16(c))
				}
			}
			vBytes := make([]byte, rows*8)
			for r, v := range valsByPart[pi] {
				binary.LittleEndian.PutUint64(vBytes[r*8:], uint64(v))
			}
			part := queryReadyExecutionPart{
				part: &ColumnPart{Descriptor: ColumnPartDescriptor{RowCount: rows}},
				role: PartRoleBase,
				direct: []QueryReadyExecutionColumnView{
					{kind: QueryReadyExecutionColumnCode, codeWidth: codeWidth, values: gBytes},
					{kind: QueryReadyExecutionColumnInt64, values: vBytes},
				},
			}
			if withPred {
				var allow [256]bool
				allow[1] = true // match code 1 only
				part.predicates = []queryReadyDirectPredicatePart{{
					allowed8: &allow,
					column:   QueryReadyExecutionColumnView{kind: QueryReadyExecutionColumnCode, codeWidth: 1, values: pCodesByPart[pi]},
				}}
			}
			parts[pi] = part
			byPart[pi] = []int{0, 1, 2, 3}
		}
		op := &QueryReadyOperator{
			request:        QueryReadyOperatorRequest{Kind: kind},
			parts:          parts,
			groupProjected: 0,
			valueProjected: 1,
			counts:         make([]int, len(dictVals)),
			int64Values:    make([]int64, len(dictVals)),
			seenBits:       make([]uint64, 1),
			groupDomain: queryReadyExecutionDomain{
				values:      dictVals,
				byPart:      byPart,
				emptyGlobal: -1,
			},
		}
		if withPred {
			op.predicates = []queryReadyExecutionPredicate{{}}
		}
		return op
	}

	valsByPart := [][]int64{
		{10, -5, math.MinInt64, 100, 7, 3},
		{20, 15, math.MinInt64, -50, 8, 4},
		{30, -25, 0, 200, 9, 5},
		{40, 35, 1, -100, 10, 6},
	}
	gCodesByPart := [][]int{
		{0, 1, 2, 3, 0, 1},
		{0, 1, 2, 3, 0, 1},
		{0, 1, 2, 3, 0, 1},
		{0, 1, 2, 3, 0, 1},
	}
	pCodesByPart := [][]byte{
		{1, 0, 1, 1, 0, 1},
		{0, 1, 1, 0, 1, 1},
		{1, 1, 0, 1, 1, 0},
		{1, 0, 1, 1, 0, 1},
	}

	for _, codeWidth := range []int{1, 2} {
		for _, withPred := range []bool{false, true} {
			for _, kind := range []QueryReadyOperatorKind{
				QueryReadyOperatorGroupSumInt64,
				QueryReadyOperatorGroupMinInt64,
				QueryReadyOperatorGroupMaxInt64,
			} {
				if kind == QueryReadyOperatorGroupSumInt64 {
					// Avoid MinInt64 + MinInt64 overflow in normal parity case
					valsCopy := make([][]int64, len(valsByPart))
					for i := range valsByPart {
						valsCopy[i] = append([]int64(nil), valsByPart[i]...)
						if valsCopy[i][2] == math.MinInt64 {
							valsCopy[i][2] = -1000
						}
					}
					opPar := buildOp(kind, codeWidth, withPred, valsCopy, gCodesByPart, pCodesByPart)
					resPar, ok := opPar.runDirectGroupInt64Parallel(QueryReadyExecutionStats{}, 4)
					if !ok || resPar.err != nil {
						t.Fatalf("kind=%v cw=%d pred=%v: ok=%v err=%v", kind, codeWidth, withPred, ok, resPar.err)
					}
					// Reference expected values
					want := make(map[string]int64)
					for pi := range valsCopy {
						for r, v := range valsCopy[pi] {
							if withPred && pCodesByPart[pi][r] != 1 {
								continue
							}
							k := fmt.Sprintf("g%d", gCodesByPart[pi][r])
							want[k] += v
						}
					}
					if len(resPar.result.Groups) != len(want) {
						t.Fatalf("sum groups=%d want %d", len(resPar.result.Groups), len(want))
					}
					for _, g := range resPar.result.Groups {
						if g.Int64 != want[g.Key] {
							t.Fatalf("sum cw=%d pred=%v key=%s got %d want %d", codeWidth, withPred, g.Key, g.Int64, want[g.Key])
						}
					}
					continue
				}
				opPar := buildOp(kind, codeWidth, withPred, valsByPart, gCodesByPart, pCodesByPart)
				resPar, ok := opPar.runDirectGroupInt64Parallel(QueryReadyExecutionStats{}, 4)
				if !ok || resPar.err != nil {
					t.Fatalf("kind=%v cw=%d pred=%v: ok=%v err=%v", kind, codeWidth, withPred, ok, resPar.err)
				}
				want := make(map[string]int64)
				for pi := range valsByPart {
					for r, v := range valsByPart[pi] {
						if withPred && pCodesByPart[pi][r] != 1 {
							continue
						}
						k := fmt.Sprintf("g%d", gCodesByPart[pi][r])
						cur, exists := want[k]
						if !exists || (kind == QueryReadyOperatorGroupMinInt64 && v < cur) || (kind == QueryReadyOperatorGroupMaxInt64 && v > cur) {
							want[k] = v
						}
					}
				}
				for _, g := range resPar.result.Groups {
					if g.Int64 != want[g.Key] {
						t.Fatalf("kind=%v cw=%d pred=%v key=%s got %d want %d", kind, codeWidth, withPred, g.Key, g.Int64, want[g.Key])
					}
				}
			}
		}

		// Filtered GroupCount (1 predicate)
		opCnt := buildOp(QueryReadyOperatorGroupCount, codeWidth, true, valsByPart, gCodesByPart, pCodesByPart)
		resCnt, ok := opCnt.runDirectGroupCountPred1Parallel(QueryReadyExecutionStats{}, 4)
		if !ok || resCnt.err != nil {
			t.Fatalf("count pred1 cw=%d: ok=%v err=%v", codeWidth, ok, resCnt.err)
		}
		wantCnt := make(map[string]int)
		for pi := range valsByPart {
			for r := range valsByPart[pi] {
				if pCodesByPart[pi][r] == 1 {
					wantCnt[fmt.Sprintf("g%d", gCodesByPart[pi][r])]++
				}
			}
		}
		for _, g := range resCnt.result.Groups {
			if g.Count != wantCnt[g.Key] {
				t.Fatalf("count pred1 cw=%d key=%s got %d want %d", codeWidth, g.Key, g.Count, wantCnt[g.Key])
			}
		}
	}

	// Overflow falls back to serial reduction (ok=false) so part-order cancellation is preserved
	opOvf := buildOp(QueryReadyOperatorGroupSumInt64, 1, false,
		[][]int64{{math.MaxInt64, 1}, {0, 0}},
		[][]int{{0, 0}, {0, 0}},
		nil)
	if _, ok := opOvf.runDirectGroupInt64Parallel(QueryReadyExecutionStats{}, 2); ok {
		t.Fatalf("expected ok=false fallback to serial on part-local overflow")
	}
	if _, err := opOvf.runDirect(QueryReadyExecutionStats{}); !errors.Is(err, ErrQueryReadyInt64SumOverflow) {
		t.Fatalf("serial fallback true overflow got err=%v want ErrQueryReadyInt64SumOverflow", err)
	}

	// Cross-part cancelling sum: [-MaxInt64] in part 0, [MaxInt64, 1] in part 1 -> succeeds with 1 via serial fallback
	opCancel := buildOp(QueryReadyOperatorGroupSumInt64, 1, false,
		[][]int64{{-math.MaxInt64}, {math.MaxInt64, 1}},
		[][]int{{0}, {0, 0}},
		nil)
	if _, ok := opCancel.runDirectGroupInt64Parallel(QueryReadyExecutionStats{}, 2); ok {
		t.Fatalf("expected ok=false fallback on cancelling partial overflow")
	}
	gotCancel, err := opCancel.runDirect(QueryReadyExecutionStats{})
	if err != nil {
		t.Fatalf("cancelling sum via serial fallback err=%v", err)
	}
	if len(gotCancel.Groups) != 1 || gotCancel.Groups[0].Int64 != 1 {
		t.Fatalf("cancelling sum got %+v want [{g0 1}]", gotCancel.Groups)
	}

	// Cancelling part prefix that overflows serially: [MaxInt64] in part 0, [1, -1] in part 1
	// Must fall back to serial and return ErrQueryReadyInt64SumOverflow identically to GOMAXPROCS=1.
	opPrefixOvf := buildOp(QueryReadyOperatorGroupSumInt64, 1, false,
		[][]int64{{math.MaxInt64}, {1, -1}},
		[][]int{{0}, {0, 0}},
		nil)
	if _, ok := opPrefixOvf.runDirectGroupInt64Parallel(QueryReadyExecutionStats{}, 2); ok {
		t.Fatalf("expected ok=false fallback on cancelling-prefix overflow")
	}
	if _, err := opPrefixOvf.runDirect(QueryReadyExecutionStats{}); !errors.Is(err, ErrQueryReadyInt64SumOverflow) {
		t.Fatalf("cancelling-prefix overflow got err=%v want ErrQueryReadyInt64SumOverflow", err)
	}

	// MinInt64 + MinInt64 wraps to 0 in two's complement; must still detect overflow!
	opMinOvf := buildOp(QueryReadyOperatorGroupSumInt64, 1, false,
		[][]int64{{math.MinInt64, math.MinInt64}, {0}},
		[][]int{{0, 0}, {0}},
		nil)
	if _, ok := opMinOvf.runDirectGroupInt64Parallel(QueryReadyExecutionStats{}, 2); ok {
		t.Fatalf("expected ok=false fallback on MinInt64+MinInt64 overflow")
	}
	if _, err := opMinOvf.runDirect(QueryReadyExecutionStats{}); !errors.Is(err, ErrQueryReadyInt64SumOverflow) {
		t.Fatalf("MinInt64+MinInt64 got err=%v want ErrQueryReadyInt64SumOverflow", err)
	}
}
