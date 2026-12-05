package collections

import (
	"fmt"
	"runtime"
	"sort"
	"testing"
)

func TestColumnPhysicalQueryStreamingMultiPartQ4Q5ParityAndBoundedCache6308(t *testing.T) {
	if oldProcs := runtime.GOMAXPROCS(0); oldProcs < 2 {
		runtime.GOMAXPROCS(2)
		defer runtime.GOMAXPROCS(oldProcs)
	}

	const (
		partCount   = 24
		rowsPerPart = 120
		baseTimeUS  = int64(1_700_000_000_000_000)
		timeStepUS  = int64(1_000)
		sharedDids  = 15
		perPartDids = 40
	)

	batches := make([][]columnPhysicalJSONBenchParityEventP0, partCount)
	eventSeq := 0
	for p := 0; p < partCount; p++ {
		batch := make([]columnPhysicalJSONBenchParityEventP0, 0, rowsPerPart)
		for r := 0; r < rowsPerPart; r++ {
			eventSeq++
			ts := baseTimeUS + int64(p*rowsPerPart+r)*timeStepUS
			kind := "commit"
			operation := "create"
			collection := "app.bsky.feed.post"
			switch r % 5 {
			case 1:
				collection = "app.bsky.feed.like"
			case 2:
				operation = "delete"
			case 3:
				kind = "identity"
			}
			var did string
			if r%3 == 0 {
				did = fmt.Sprintf("did:plc:shared_%02d", (p+r)%sharedDids)
			} else {
				did = fmt.Sprintf("did:plc:p%02d_u%03d", p, r%perPartDids)
			}
			batch = append(batch, columnPhysicalJSONBenchParityEventP0{
				ID:         fmt.Sprintf("e_%06d", eventSeq),
				TimeUS:     ts,
				Kind:       kind,
				Operation:  operation,
				Collection: collection,
				Did:        did,
			})
		}
		batches[p] = batch
	}

	events := flattenColumnPhysicalEvents1950(batches)
	_, col, closeFn := openTypedColumnSortKeyFixtureBatches1950(t, []ColumnSortKey{{Column: "time_us"}}, batches)
	defer closeFn()

	scanned := scanColumnPhysicalJSONBenchParityEventsP0(t, col, len(events))
	assertColumnPhysicalJSONBenchRowScanPreservesFullPredicateColumnsP0(t, events, scanned)

	t.Run("q4_time_order_topk_streaming", func(t *testing.T) {
		req := columnPhysicalQ4ATimeOrderRequest1950()
		req.ColumnAssetReadIntegrity = ColumnAssetReadIntegritySkipChecksums
		want := columnPhysicalQ4ATimeOrderReferenceGroups1950(scanned, req.TopK)
		wantCandidates := columnPhysicalQ4ATimeOrderReferenceEarlyCandidates1950(scanned, req.TopK)

		first, err := col.RunColumnPhysicalQuery(req)
		if err != nil {
			t.Fatalf("first RunColumnPhysicalQuery(q4 streaming): %v", err)
		}
		assertColumnPhysicalQ4ATimeOrderResult1950(t, "q4 streaming first", first, want, len(events), wantCandidates)
		assertStreamingOneShotCacheDropsDecodedParts6308(t, col, req)

		second, err := col.RunColumnPhysicalQuery(req)
		if err != nil {
			t.Fatalf("second RunColumnPhysicalQuery(q4 streaming): %v", err)
		}
		assertColumnPhysicalQ4ATimeOrderResult1950(t, "q4 streaming second", second, want, len(events), wantCandidates)
		if !second.Diagnostics.TypedColumnOneShotCacheHit {
			t.Fatalf("q4 streaming second run expected cache hit, diag=%+v", second.Diagnostics)
		}

		runner, err := col.PrepareColumnPhysicalQuery(req)
		if err != nil {
			t.Fatalf("PrepareColumnPhysicalQuery(q4 streaming): %v", err)
		}
		defer func() { _ = runner.Close() }()
		prepared, err := runner.Run()
		if err != nil {
			t.Fatalf("prepared q4 streaming run: %v", err)
		}
		assertColumnPhysicalQ4ATimeOrderResult1950(t, "q4 streaming prepared", prepared, want, len(events), wantCandidates)
	})

	t.Run("q5_dense_int64_span_topk_streaming", func(t *testing.T) {
		req := columnPhysicalQ5DenseRequest1950()
		req.ColumnAssetReadIntegrity = ColumnAssetReadIntegritySkipChecksums
		want := columnPhysicalQ5DenseReferenceGroups1950(scanned, req.TopK)
		matchedRows := columnPhysicalJSONBenchReferenceMatchedRowsP0("q5", scanned)

		first, err := col.RunColumnPhysicalQuery(req)
		if err != nil {
			t.Fatalf("first RunColumnPhysicalQuery(q5 streaming): %v", err)
		}
		assertColumnPhysicalQ5DenseResult1950(t, "q5 streaming first", first, want, len(events), matchedRows, columnTypedColumnDenseInt64SpanReducerLocalMap)
		assertStreamingOneShotCacheDropsDecodedParts6308(t, col, req)

		second, err := col.RunColumnPhysicalQuery(req)
		if err != nil {
			t.Fatalf("second RunColumnPhysicalQuery(q5 streaming): %v", err)
		}
		assertColumnPhysicalQ5DenseResult1950(t, "q5 streaming second", second, want, len(events), matchedRows, columnTypedColumnDenseInt64SpanReducerLocalMap)
		if !second.Diagnostics.TypedColumnOneShotCacheHit {
			t.Fatalf("q5 streaming second run expected cache hit, diag=%+v", second.Diagnostics)
		}

		runner, err := col.PrepareColumnPhysicalQuery(req)
		if err != nil {
			t.Fatalf("PrepareColumnPhysicalQuery(q5 streaming): %v", err)
		}
		defer func() { _ = runner.Close() }()
		prepared, err := runner.Run()
		if err != nil {
			t.Fatalf("prepared q5 streaming run: %v", err)
		}
		assertColumnPhysicalQ5DenseResult1950(t, "q5 streaming prepared", prepared, want, len(events), matchedRows, columnTypedColumnDenseInt64SpanReducerLocalMap)
	})

	t.Run("q5_dense_int64_span_all_groups_streaming", func(t *testing.T) {
		req := columnPhysicalQ5DenseRequest1950()
		req.ColumnAssetReadIntegrity = ColumnAssetReadIntegritySkipChecksums
		req.TopK = 0
		req.TopKOrder = ""
		want := columnPhysicalQ5AllGroupsReference6308(scanned)

		res, err := col.RunColumnPhysicalQuery(req)
		if err != nil {
			t.Fatalf("RunColumnPhysicalQuery(q5 all groups streaming): %v", err)
		}
		if len(res.Groups) != len(want) {
			t.Fatalf("q5 all groups count=%d want %d", len(res.Groups), len(want))
		}
		for i := range want {
			if res.Groups[i].Key != want[i].Key || res.Groups[i].Int64 != want[i].Int64 {
				t.Fatalf("q5 all groups[%d]=%+v want %+v", i, res.Groups[i], want[i])
			}
		}
		if !res.Diagnostics.DenseInt64SpanUsed || res.Diagnostics.DenseInt64SpanReducer != columnTypedColumnDenseInt64SpanReducerLocalMap {
			t.Fatalf("q5 all groups diag=%+v want dense int64 span local_map", res.Diagnostics)
		}
		assertStreamingOneShotCacheDropsDecodedParts6308(t, col, req)
	})
}

func TestColumnPhysicalQueryStreamingQ4OverlappingTimestampsTieBreak6308(t *testing.T) {
	const (
		partCount   = 20
		rowsPerPart = 60
		baseTimeUS  = int64(1_700_000_000_000_000)
	)
	batches := make([][]columnPhysicalJSONBenchParityEventP0, partCount)
	seq := 0
	for p := 0; p < partCount; p++ {
		batch := make([]columnPhysicalJSONBenchParityEventP0, 0, rowsPerPart)
		for r := 0; r < rowsPerPart; r++ {
			seq++
			// All parts overlap at the exact same starting timestamp to verify
			// exact tie-breaking across on-demand opened parts.
			ts := baseTimeUS + int64(r)*100
			batch = append(batch, columnPhysicalJSONBenchParityEventP0{
				ID:         fmt.Sprintf("ov_%06d", seq),
				TimeUS:     ts,
				Kind:       "commit",
				Operation:  "create",
				Collection: "app.bsky.feed.post",
				Did:        fmt.Sprintf("did:plc:ov_p%02d_r%02d", p, r%10),
			})
		}
		batches[p] = batch
	}

	events := flattenColumnPhysicalEvents1950(batches)
	_, col, closeFn := openTypedColumnSortKeyFixtureBatches1950(t, []ColumnSortKey{{Column: "time_us"}}, batches)
	defer closeFn()

	scanned := scanColumnPhysicalJSONBenchParityEventsP0(t, col, len(events))
	req := columnPhysicalQ4ATimeOrderRequest1950()
	req.ColumnAssetReadIntegrity = ColumnAssetReadIntegritySkipChecksums
	want := columnPhysicalQ4ATimeOrderReferenceGroups1950(scanned, req.TopK)

	got, err := col.RunColumnPhysicalQuery(req)
	if err != nil {
		t.Fatalf("RunColumnPhysicalQuery(q4 overlapping): %v", err)
	}
	if len(got.Groups) != len(want) {
		t.Fatalf("q4 overlapping groups=%+v want %+v", got.Groups, want)
	}
	for i := range want {
		if got.Groups[i].Key != want[i].Key || got.Groups[i].Int64 != want[i].Int64 {
			t.Fatalf("q4 overlapping groups=%+v want %+v", got.Groups, want)
		}
	}
	assertStreamingOneShotCacheDropsDecodedParts6308(t, col, req)
}

func assertStreamingOneShotCacheDropsDecodedParts6308(tb testing.TB, col *Collection, req ColumnPhysicalQueryRequest) {
	tb.Helper()
	wantPredicates := collectionTypedColumnOneShotPredicateKey(req)
	var entry *collectionTypedColumnOneShotCacheEntry
	col.typedColumnOneShotMu.Lock()
	for slot, current := range col.typedColumnOneShot {
		if slot.kind == req.Kind &&
			slot.groupColumn == req.GroupColumn &&
			slot.valueColumn == req.ValueColumn &&
			slot.topK == req.TopK &&
			slot.topKOrder == req.TopKOrder &&
			slot.readIntegrity == req.ColumnAssetReadIntegrity &&
			slot.predicates == wantPredicates {
			entry = current
			break
		}
	}
	col.typedColumnOneShotMu.Unlock()
	if entry == nil {
		tb.Fatalf("typed-column one-shot cache entry not found for kind=%s", req.Kind)
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.runner == nil {
		tb.Fatalf("typed-column one-shot cache entry has nil runner for kind=%s", req.Kind)
	}
	if len(entry.runner.parts) != 0 {
		tb.Fatalf("streaming one-shot runner retained %d decoded parts for kind=%s; want 0 to bound memory", len(entry.runner.parts), req.Kind)
	}
	if entry.runner.aggregateSummary == nil {
		tb.Fatalf("streaming one-shot runner missing compact aggregateSummary for kind=%s", req.Kind)
	}
}

func columnPhysicalQ5AllGroupsReference6308(events []columnPhysicalJSONBenchParityEventP0) []ColumnPhysicalQueryGroup {
	type span struct {
		min int64
		max int64
	}
	byDid := make(map[string]span)
	for _, ev := range events {
		if ev.Kind != "commit" || ev.Operation != "create" || ev.Collection != "app.bsky.feed.post" || ev.Did == "" {
			continue
		}
		cur, ok := byDid[ev.Did]
		if !ok {
			byDid[ev.Did] = span{min: ev.TimeUS, max: ev.TimeUS}
			continue
		}
		if ev.TimeUS < cur.min {
			cur.min = ev.TimeUS
		}
		if ev.TimeUS > cur.max {
			cur.max = ev.TimeUS
		}
		byDid[ev.Did] = cur
	}
	out := make([]ColumnPhysicalQueryGroup, 0, len(byDid))
	for k, s := range byDid {
		out = append(out, ColumnPhysicalQueryGroup{Key: k, Int64: s.max - s.min})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}
