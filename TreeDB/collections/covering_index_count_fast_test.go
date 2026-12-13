package collections

import (
	"context"
	"errors"
	"fmt"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func coveringCountFastMarshalDoc(tb testing.TB, id string, age int32, city string) []byte {
	tb.Helper()
	raw, err := bson.Marshal(bson.D{
		{Key: "_id", Value: id},
		{Key: "age", Value: age},
		{Key: "city", Value: city},
	})
	if err != nil {
		tb.Fatalf("marshal bson doc: %v", err)
	}
	return raw
}

func coveringCountFastSetupNativeCollection(tb testing.TB, name string, n int) (*Collection, func()) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, tb.TempDir())
	opts.ValueLog.PointerThreshold = 128
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		tb.Fatalf("open native db: %v", err)
	}
	d, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		tb.Fatalf("native backend: %v", err)
	}
	mgr := NewCollectionManager(d)
	cleanup := func() {
		_ = mgr.Close()
		_ = owner.Close()
	}
	col := createTier2TestCollection(tb, mgr, &CollectionMeta{
		Name: name,
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatBSON,
		},
		Indexes: []IndexDefinition{
			{Name: "age_v2", Field: "age", ValueType: IndexValueBSONOrderedV2},
			{Name: "age_int64", Field: "age", ValueType: IndexValueInt64},
			{Name: "city_age", Components: []IndexComponent{{Field: "city", Direction: 1}, {Field: "age", Direction: 1}}, ValueType: IndexValueBSONOrderedV2},
		},
	})
	cities := []string{"austin", "boston", "chicago", "denver"}
	const batch = 2500
	for start := 0; start < n; start += batch {
		end := start + batch
		if end > n {
			end = n
		}
		sz := end - start
		ids := make([][]byte, sz)
		docs := make([][]byte, sz)
		for i := 0; i < sz; i++ {
			id := start + i
			idStr := fmt.Sprintf("doc-%06d", id)
			ids[i] = []byte(idStr)
			docs[i] = coveringCountFastMarshalDoc(tb, idStr, int32(id%150), cities[id%len(cities)])
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			cleanup()
			tb.Fatalf("InsertBatch[%d:%d]: %v", start, end, err)
		}
	}
	if err := owner.Checkpoint(); err != nil {
		cleanup()
		tb.Fatalf("Checkpoint: %v", err)
	}
	return col, cleanup
}

// coveringCountFastReferenceCount runs the exact key-by-key visitRange path to
// serve as an oracle for parity assertions.
func coveringCountFastReferenceCount(tb testing.TB, col *Collection, req CoveringIndexQueryRequest) (CoveringIndexQueryResult, error) {
	tb.Helper()
	ctx := context.Background()
	r, err := col.nativeJSON.Capture(col.name)
	if err != nil {
		tb.Fatalf("Capture: %v", err)
	}
	defer func() { _ = r.Close() }()
	r.mu.Lock()
	defer r.mu.Unlock()
	return runCoveringIndexQueryAtSnapshot(ctx, req, r.meta, func(indexName string, start, end []byte, desc bool, visit func(key []byte) (bool, error)) error {
		return visitNativeReadSecondaryIndexRangeLocked(ctx, r, indexName, start, end, desc, visit)
	})
}

func TestCoveringIndexCountFastParity(t *testing.T) {
	const totalDocs = 15000
	col, cleanup := coveringCountFastSetupNativeCollection(t, "covering_count_fast_parity", totalDocs)
	defer cleanup()

	ctx := context.Background()
	cases := []struct {
		name string
		req  CoveringIndexQueryRequest
	}{
		{
			name: "full_unbounded_v2",
			req: CoveringIndexQueryRequest{
				IndexName: "age_v2",
				Kind:      CoveringIndexQueryCount,
			},
		},
		{
			name: "empty_outside_range",
			req: CoveringIndexQueryRequest{
				IndexName: "age_v2",
				Kind:      CoveringIndexQueryCount,
				Lower:     IndexRangeBound{Value: int64(500), Inclusive: true},
				Upper:     IndexRangeBound{Value: int64(600), Inclusive: true},
			},
		},
		{
			name: "empty_inverted_range",
			req: CoveringIndexQueryRequest{
				IndexName: "age_v2",
				Kind:      CoveringIndexQueryCount,
				Lower:     IndexRangeBound{Value: int64(50), Inclusive: true},
				Upper:     IndexRangeBound{Value: int64(40), Inclusive: true},
			},
		},
		{
			name: "single_value_inclusive",
			req: CoveringIndexQueryRequest{
				IndexName: "age_v2",
				Kind:      CoveringIndexQueryCount,
				Lower:     IndexRangeBound{Value: int64(42), Inclusive: true},
				Upper:     IndexRangeBound{Value: int64(42), Inclusive: true},
			},
		},
		{
			name: "single_value_exclusive_empty",
			req: CoveringIndexQueryRequest{
				IndexName: "age_v2",
				Kind:      CoveringIndexQueryCount,
				Lower:     IndexRangeBound{Value: int64(42), Inclusive: false},
				Upper:     IndexRangeBound{Value: int64(42), Inclusive: false},
			},
		},
		{
			name: "multi_leaf_inclusive_both",
			req: CoveringIndexQueryRequest{
				IndexName: "age_v2",
				Kind:      CoveringIndexQueryCount,
				Lower:     IndexRangeBound{Value: int64(20), Inclusive: true},
				Upper:     IndexRangeBound{Value: int64(119), Inclusive: true},
			},
		},
		{
			name: "multi_leaf_exclusive_both",
			req: CoveringIndexQueryRequest{
				IndexName: "age_v2",
				Kind:      CoveringIndexQueryCount,
				Lower:     IndexRangeBound{Value: int64(20), Inclusive: false},
				Upper:     IndexRangeBound{Value: int64(119), Inclusive: false},
			},
		},
		{
			name: "multi_leaf_lower_only",
			req: CoveringIndexQueryRequest{
				IndexName: "age_v2",
				Kind:      CoveringIndexQueryCount,
				Lower:     IndexRangeBound{Value: int64(100), Inclusive: true},
				Upper:     IndexRangeBound{Unbounded: true},
			},
		},
		{
			name: "multi_leaf_upper_only",
			req: CoveringIndexQueryRequest{
				IndexName: "age_v2",
				Kind:      CoveringIndexQueryCount,
				Lower:     IndexRangeBound{Unbounded: true},
				Upper:     IndexRangeBound{Value: int64(30), Inclusive: false},
			},
		},
		{
			name: "int64_index_range",
			req: CoveringIndexQueryRequest{
				IndexName: "age_int64",
				Kind:      CoveringIndexQueryCount,
				Lower:     IndexRangeBound{Value: int64(10), Inclusive: true},
				Upper:     IndexRangeBound{Value: int64(90), Inclusive: false},
			},
		},
		{
			name: "compound_prefix_range",
			req: CoveringIndexQueryRequest{
				IndexName: "city_age",
				Kind:      CoveringIndexQueryCount,
				Prefix:    []any{"boston"},
				Lower:     IndexRangeBound{Value: int64(15), Inclusive: true},
				Upper:     IndexRangeBound{Value: int64(105), Inclusive: true},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want, wantErr := coveringCountFastReferenceCount(t, col, tc.req)
			if wantErr != nil {
				t.Fatalf("reference count failed: %v", wantErr)
			}
			got, err := col.RunCoveringIndexQuery(ctx, tc.req)
			if err != nil {
				t.Fatalf("RunCoveringIndexQuery: %v", err)
			}
			if got.Count != want.Count {
				t.Fatalf("Count=%d want %d", got.Count, want.Count)
			}
			if got.Diagnostics.IndexEntriesScanned != want.Diagnostics.IndexEntriesScanned {
				t.Fatalf("IndexEntriesScanned=%d want %d", got.Diagnostics.IndexEntriesScanned, want.Diagnostics.IndexEntriesScanned)
			}
			if got.Diagnostics.PrimaryDocsRead != 0 {
				t.Fatalf("PrimaryDocsRead=%d want 0", got.Diagnostics.PrimaryDocsRead)
			}
		})
	}
}

func TestCoveringIndexCountFastOverlaySafety(t *testing.T) {
	col, cleanup := coveringCountFastSetupNativeCollection(t, "covering_count_fast_overlay", 5000)
	defer cleanup()

	ctx := context.Background()

	// Mutate WITHOUT flushing so d.pending contains adds, overwrites, and tombstones:
	// 1. Add 3 new docs with age=50 (inside [40, 60]).
	for i := 0; i < 3; i++ {
		id := fmt.Sprintf("new-50-%d", i)
		if _, err := col.Insert([]byte(id), coveringCountFastMarshalDoc(t, id, 50, "austin")); err != nil {
			t.Fatalf("Insert add: %v", err)
		}
	}
	// 2. Delete 2 existing docs with age=45 (creates tombstones in [40, 60]).
	// Docs with id % 150 == 45 are doc-000045 and doc-000195.
	for _, id := range []string{"doc-000045", "doc-000195"} {
		if err := col.Delete([]byte(id)); err != nil {
			t.Fatalf("Delete %s: %v", id, err)
		}
	}
	// 3. Move 1 doc from age=46 to age=140 (tombstone in [40, 60], add in [130, 149]).
	if _, err := col.Replace([]byte("doc-000046"), coveringCountFastMarshalDoc(t, "doc-000046", 140, "denver")); err != nil {
		t.Fatalf("Replace move: %v", err)
	}

	queries := []struct {
		name string
		req  CoveringIndexQueryRequest
	}{
		{
			name: "overlapping_adds_and_tombstones",
			req: CoveringIndexQueryRequest{
				IndexName: "age_v2",
				Kind:      CoveringIndexQueryCount,
				Lower:     IndexRangeBound{Value: int64(40), Inclusive: true},
				Upper:     IndexRangeBound{Value: int64(60), Inclusive: true},
			},
		},
		{
			name: "overlapping_move_destination",
			req: CoveringIndexQueryRequest{
				IndexName: "age_v2",
				Kind:      CoveringIndexQueryCount,
				Lower:     IndexRangeBound{Value: int64(130), Inclusive: true},
				Upper:     IndexRangeBound{Value: int64(149), Inclusive: true},
			},
		},
		{
			name: "disjoint_from_overlay_uses_fast_path",
			req: CoveringIndexQueryRequest{
				IndexName: "age_v2",
				Kind:      CoveringIndexQueryCount,
				Lower:     IndexRangeBound{Value: int64(70), Inclusive: true},
				Upper:     IndexRangeBound{Value: int64(120), Inclusive: true},
			},
		},
		{
			name: "full_unbounded_with_overlay",
			req: CoveringIndexQueryRequest{
				IndexName: "age_v2",
				Kind:      CoveringIndexQueryCount,
			},
		},
	}

	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			want, wantErr := coveringCountFastReferenceCount(t, col, tc.req)
			if wantErr != nil {
				t.Fatalf("reference count: %v", wantErr)
			}
			got, err := col.RunCoveringIndexQuery(ctx, tc.req)
			if err != nil {
				t.Fatalf("RunCoveringIndexQuery: %v", err)
			}
			if got.Count != want.Count {
				t.Fatalf("Count=%d want %d", got.Count, want.Count)
			}
			if got.Diagnostics.IndexEntriesScanned != want.Diagnostics.IndexEntriesScanned {
				t.Fatalf("IndexEntriesScanned=%d want %d", got.Diagnostics.IndexEntriesScanned, want.Diagnostics.IndexEntriesScanned)
			}
		})
	}
}

func TestCoveringIndexCountFastLimitAndMaxScan(t *testing.T) {
	col, cleanup := coveringCountFastSetupNativeCollection(t, "covering_count_fast_limits", 5000)
	defer cleanup()

	ctx := context.Background()
	// Range [10, 59] has 50 ages * (5000/150 ≈ 33.33) ~ 1667 entries.
	baseReq := CoveringIndexQueryRequest{
		IndexName: "age_v2",
		Kind:      CoveringIndexQueryCount,
		Lower:     IndexRangeBound{Value: int64(10), Inclusive: true},
		Upper:     IndexRangeBound{Value: int64(59), Inclusive: true},
	}
	full, err := col.RunCoveringIndexQuery(ctx, baseReq)
	if err != nil {
		t.Fatalf("full count: %v", err)
	}
	if full.Count < 1000 {
		t.Fatalf("expected >=1000 entries in range, got %d", full.Count)
	}

	cases := []struct {
		name    string
		limit   int
		maxScan int64
	}{
		{name: "limit_1", limit: 1},
		{name: "limit_500", limit: 500},
		{name: "limit_exact", limit: int(full.Count)},
		{name: "limit_above", limit: int(full.Count) + 50},
		{name: "maxscan_exceeded", maxScan: 500},
		{name: "maxscan_exact", maxScan: full.Count},
		{name: "maxscan_above", maxScan: full.Count + 50},
		{name: "limit_equals_maxscan", limit: 500, maxScan: 500},
		{name: "limit_below_maxscan", limit: 300, maxScan: 500},
		{name: "limit_above_maxscan", limit: 700, maxScan: 500},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := baseReq
			req.Limit = tc.limit
			req.MaxScanEntries = tc.maxScan
			want, wantErr := coveringCountFastReferenceCount(t, col, req)
			got, gotErr := col.RunCoveringIndexQuery(ctx, req)
			if wantErr != nil {
				if !errors.Is(gotErr, ErrCoveringIndexScanLimitExceeded) {
					t.Fatalf("err=%v want %v", gotErr, wantErr)
				}
			} else if gotErr != nil {
				t.Fatalf("unexpected err=%v", gotErr)
			}
			if got.Count != want.Count {
				t.Fatalf("Count=%d want %d", got.Count, want.Count)
			}
			if got.Diagnostics.IndexEntriesScanned != want.Diagnostics.IndexEntriesScanned {
				t.Fatalf("IndexEntriesScanned=%d want %d", got.Diagnostics.IndexEntriesScanned, want.Diagnostics.IndexEntriesScanned)
			}
		})
	}
}

func TestCoveringIndexCountFastContextCancel(t *testing.T) {
	col, cleanup := coveringCountFastSetupNativeCollection(t, "covering_count_fast_ctx", 1000)
	defer cleanup()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
		IndexName: "age_v2",
		Kind:      CoveringIndexQueryCount,
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err=%v want context.Canceled", err)
	}
}

func TestCoveringIndexCountFastPathActivated(t *testing.T) {
	col, cleanup := coveringCountFastSetupNativeCollection(t, "covering_count_fast_active", 15000)
	defer cleanup()

	ctx := context.Background()
	checkFastPath := func(reqLower, reqUpper IndexRangeBound, wantOK bool, wantCount int64) {
		t.Helper()
		r, err := col.nativeJSON.Capture(col.name)
		if err != nil {
			t.Fatalf("Capture: %v", err)
		}
		defer func() { _ = r.Close() }()
		r.mu.Lock()
		defer r.mu.Unlock()
		idx, ok := findIndex(r.meta.Indexes, "age_v2")
		if !ok {
			t.Fatalf("index age_v2 not found")
		}
		start, end, _, err := coveringQueryScanBounds(idx, nil, reqLower, reqUpper)
		if err != nil {
			t.Fatalf("coveringQueryScanBounds: %v", err)
		}
		count, fastOK, err := countNativeReadSecondaryIndexRangeLocked(ctx, r, "age_v2", start, end, 0, 0)
		if err != nil {
			t.Fatalf("countNativeReadSecondaryIndexRangeLocked: %v", err)
		}
		if fastOK != wantOK {
			t.Fatalf("fastOK=%v want %v", fastOK, wantOK)
		}
		if wantOK && count != wantCount {
			t.Fatalf("count=%d want %d", count, wantCount)
		}
	}

	// After Checkpoint, baseRoot is populated and overlays are empty -> fast path activates.
	checkFastPath(IndexRangeBound{}, IndexRangeBound{}, true, 15000)
	checkFastPath(IndexRangeBound{Value: int64(25), Inclusive: true}, IndexRangeBound{Value: int64(124), Inclusive: true}, true, 10000)

	// Insert an uncheckpointed doc at age=50 -> overlapping range falls back, disjoint range stays fast.
	if _, err := col.Insert([]byte("overlay-doc-50"), coveringCountFastMarshalDoc(t, "overlay-doc-50", 50, "austin")); err != nil {
		t.Fatalf("Insert overlay doc: %v", err)
	}
	checkFastPath(IndexRangeBound{Value: int64(25), Inclusive: true}, IndexRangeBound{Value: int64(124), Inclusive: true}, false, 0)
	checkFastPath(IndexRangeBound{Value: int64(130), Inclusive: true}, IndexRangeBound{Value: int64(149), Inclusive: true}, true, 2000)
}

func BenchmarkCoveringIndexQueryCount15k(b *testing.B) {
	const totalDocs = 15000
	col, cleanup := coveringCountFastSetupNativeCollection(b, "covering_count_bench_15k", totalDocs)
	defer cleanup()

	ctx := context.Background()
	b.Run("Full15k", func(b *testing.B) {
		req := CoveringIndexQueryRequest{
			IndexName: "age_v2",
			Kind:      CoveringIndexQueryCount,
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := col.RunCoveringIndexQuery(ctx, req)
			if err != nil || res.Count != totalDocs {
				b.Fatalf("count=%d err=%v want %d", res.Count, err, totalDocs)
			}
		}
	})

	b.Run("Range10k", func(b *testing.B) {
		req := CoveringIndexQueryRequest{
			IndexName: "age_v2",
			Kind:      CoveringIndexQueryCount,
			Lower:     IndexRangeBound{Value: int64(25), Inclusive: true},
			Upper:     IndexRangeBound{Value: int64(124), Inclusive: true},
		}
		const wantCount = 10000
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := col.RunCoveringIndexQuery(ctx, req)
			if err != nil || res.Count != wantCount {
				b.Fatalf("count=%d err=%v want %d", res.Count, err, wantCount)
			}
		}
	})
}
