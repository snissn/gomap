package zipper

import (
	"fmt"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/adaptive"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
)

func TestSpanNativeApplyEligibilityStrictPointSpans(t *testing.T) {
	summary := ReadOnlyLeafSpanSummary{
		Ops:            4,
		PointOps:       4,
		Spans:          2,
		SpanOps:        4,
		ExactLeafSpans: true,
	}
	workers, reason := spanNativeApplyFallbackReason(ApplyOptions{SpanNativeApply: true, ParallelApplyConcurrency: 8}, summary, nil, false)
	if reason != "" {
		t.Fatalf("reason=%q want eligible", reason)
	}
	if workers != 2 {
		t.Fatalf("workers=%d want bounded by spans=2", workers)
	}
}

func TestSpanNativeApplyEligibilityFallbackReasons(t *testing.T) {
	base := ReadOnlyLeafSpanSummary{Ops: 1, PointOps: 1, Spans: 1, SpanOps: 1, ExactLeafSpans: true}
	cases := []struct {
		name              string
		opts              ApplyOptions
		summary           ReadOnlyLeafSpanSummary
		validationFailure bool
		want              string
	}{
		{name: "disabled", opts: ApplyOptions{}, summary: base, want: "disabled"},
		{name: "validation", opts: ApplyOptions{SpanNativeApply: true}, summary: base, validationFailure: true, want: "validation_failed"},
		{name: "forced-memory", opts: ApplyOptions{SpanNativeApply: true, SpanNativeForceFallbackReason: "memory_or_emergency_cap"}, summary: base, want: "memory_or_emergency_cap"},
		{name: "forced-close", opts: ApplyOptions{SpanNativeApply: true, SpanNativeForceFallbackReason: "close_or_checkpoint"}, summary: base, want: "close_or_checkpoint"},
		{name: "cold", opts: ApplyOptions{SpanNativeApply: true}, summary: withSpanNativeSummary(base, func(s *ReadOnlyLeafSpanSummary) { s.ColdBuild = true }), want: "cold_build"},
		{name: "point-delete-maintenance-bit-default", opts: ApplyOptions{SpanNativeApply: true}, summary: withSpanNativeSummary(base, func(s *ReadOnlyLeafSpanSummary) { s.Maintenance = true }), want: "maintenance"},
		{name: "point-delete-maintenance-bit-ordered-root-opt-in", opts: ApplyOptions{SpanNativeApply: true, SpanNativeAllowMaintenancePointOps: true}, summary: withSpanNativeSummary(base, func(s *ReadOnlyLeafSpanSummary) { s.Maintenance = true }), want: ""},
		{name: "maintenance-opt-in-without-point-ops", opts: ApplyOptions{SpanNativeApply: true, SpanNativeAllowMaintenancePointOps: true}, summary: withSpanNativeSummary(base, func(s *ReadOnlyLeafSpanSummary) {
			s.Maintenance = true
			s.PointOps = 0
		}), want: "maintenance"},
		{name: "range", opts: ApplyOptions{SpanNativeApply: true}, summary: withSpanNativeSummary(base, func(s *ReadOnlyLeafSpanSummary) { s.DeleteRanges = 1 }), want: "range_delete_barrier"},
		{name: "inexact", opts: ApplyOptions{SpanNativeApply: true}, summary: withSpanNativeSummary(base, func(s *ReadOnlyLeafSpanSummary) { s.ExactLeafSpans = false }), want: "inexact_leaf_spans"},
		{name: "empty", opts: ApplyOptions{SpanNativeApply: true}, summary: withSpanNativeSummary(base, func(s *ReadOnlyLeafSpanSummary) { s.PointOps = 0 }), want: "below_threshold"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, reason := spanNativeApplyFallbackReason(tc.opts, tc.summary, nil, tc.validationFailure)
			if reason != tc.want {
				t.Fatalf("reason=%q want %q", reason, tc.want)
			}
		})
	}
}

func withSpanNativeSummary(in ReadOnlyLeafSpanSummary, mutate func(*ReadOnlyLeafSpanSummary)) ReadOnlyLeafSpanSummary {
	mutate(&in)
	return in
}

func buildTestInternalTreeForStitch(tb testing.TB, baseDelta bool, numChildren int) (*Zipper, uint64, []uint64, [][]byte) {
	tb.Helper()
	_, z := newReadOnlyPrepareZipper(tb)
	z.SetIndexInternalBaseDelta(baseDelta)

	leafIDs := make([]uint64, numChildren)
	keys := make([][]byte, numChildren)
	for i := 0; i < numChildren; i++ {
		if i == 0 {
			keys[i] = []byte{}
		} else {
			keys[i] = []byte(fmt.Sprintf("key-%08d-separator-padding", i))
		}
		id, err := z.allocator.Alloc(0)
		if err != nil {
			tb.Fatal(err)
		}
		data, err := z.pager.GetForWrite(id)
		if err != nil {
			tb.Fatal(err)
		}
		b := node.NewBuilder(data, page.PageTypeLeaf)
		b.SetPageID(id)
		k := keys[i]
		if len(k) == 0 {
			k = []byte("key-00000000-separator-padding")
		}
		if err := b.AddLeafEntry(k, []byte("val"), 0, page.ValuePtr{}); err != nil {
			tb.Fatal(err)
		}
		b.Finish()
		leafIDs[i] = id
	}

	rootID, err := z.allocator.Alloc(0)
	if err != nil {
		tb.Fatal(err)
	}
	rootData, err := z.pager.GetForWrite(rootID)
	if err != nil {
		tb.Fatal(err)
	}
	rb := node.NewBuilderWithOptions(rootData, page.PageTypeInternal, node.BuilderOptions{InternalBaseDelta: baseDelta})
	rb.SetPageID(rootID)
	for i := 0; i < numChildren; i++ {
		if err := rb.AddInternalChild(keys[i], leafIDs[i]); err != nil {
			tb.Fatal(err)
		}
	}
	built := rb.Finish()
	if baseDelta && !built.InternalBaseDeltaEnabled() {
		tb.Fatal("expected base-delta encoded internal root")
	}
	return z, rootID, leafIDs, keys
}

func TestStitchSpanNative_ZeroCloneAllocs(t *testing.T) {
	const numChildren = 64

	measure := func(baseDelta bool) float64 {
		z, rootID, leafIDs, keys := buildTestInternalTreeForStitch(t, baseDelta, numChildren)
		scratch := newMergeScratch()
		var metrics adaptive.Metrics
		retired := make([]uint64, 0, 16)

		targetIdx := numChildren / 2
		repl := spanNativeLeafReplacements{
			spans: []ReadOnlyLeafSpan{{
				Ref:     page.PageChildRef(leafIDs[targetIdx]),
				LowKey:  keys[targetIdx],
				HighKey: keys[targetIdx+1],
			}},
			outputs: &spanNativeLeafOutputs{
				pageIDs: []uint64{leafIDs[targetIdx]},
			},
		}

		// Warm scratch buffers (splitKeyArena, internalKeyScratch, spanRootRefsScratch, etc.).
		for i := 0; i < 3; i++ {
			retired = retired[:0]
			if _, err := z.reduceSpanNativeRootWithContext(rootID, repl, &metrics, &retired, scratch); err != nil {
				t.Fatalf("warm reduceSpanNativeRootWithContext(baseDelta=%v): %v", baseDelta, err)
			}
			scratch.reset()
		}

		return testing.AllocsPerRun(20, func() {
			retired = retired[:0]
			if _, err := z.reduceSpanNativeRootWithContext(rootID, repl, &metrics, &retired, scratch); err != nil {
				t.Fatalf("reduceSpanNativeRootWithContext(baseDelta=%v): %v", baseDelta, err)
			}
			scratch.reset()
		})
	}

	plainAllocs := measure(false)
	baseDeltaAllocs := measure(true)
	t.Logf("stitchSpanNativeRecursive allocs/run: plain=%.1f baseDelta=%.1f (delta=%.1f)", plainAllocs, baseDeltaAllocs, baseDeltaAllocs-plainAllocs)

	// Base-delta internal nodes have scratch-backed separator keys; with
	// mergeScratch.cloneInternalKey, base-delta stitching must not perform
	// per-separator bytes.Clone heap allocations (127 before fix).
	maxDelta := 2.0
	if testRaceEnabled {
		// Under -race, Go's race detector adds ~2-3 runtime allocations.
		maxDelta = 8.0
	}
	if baseDeltaAllocs > plainAllocs+maxDelta {
		t.Fatalf("base-delta stitchSpanNativeRecursive had excess heap allocations: baseDelta=%.1f plain=%.1f (want <= plain+%.0f)", baseDeltaAllocs, plainAllocs, maxDelta)
	}
}

func BenchmarkStitchSpanNativeBaseDelta(b *testing.B) {
	const numChildren = 64
	z, rootID, leafIDs, keys := buildTestInternalTreeForStitch(b, true, numChildren)
	scratch := newMergeScratch()
	var metrics adaptive.Metrics
	retired := make([]uint64, 0, 16)

	targetIdx := numChildren / 2
	repl := spanNativeLeafReplacements{
		spans: []ReadOnlyLeafSpan{{
			Ref:     page.PageChildRef(leafIDs[targetIdx]),
			LowKey:  keys[targetIdx],
			HighKey: keys[targetIdx+1],
		}},
		outputs: &spanNativeLeafOutputs{
			pageIDs: []uint64{leafIDs[targetIdx]},
		},
	}

	// Warm once.
	if _, err := z.reduceSpanNativeRootWithContext(rootID, repl, &metrics, &retired, scratch); err != nil {
		b.Fatal(err)
	}
	scratch.reset()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		retired = retired[:0]
		if _, err := z.reduceSpanNativeRootWithContext(rootID, repl, &metrics, &retired, scratch); err != nil {
			b.Fatal(err)
		}
		scratch.reset()
	}
}
