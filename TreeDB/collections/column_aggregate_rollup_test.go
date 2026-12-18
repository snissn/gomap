package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/remotecolumn"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

type tcamRollup7100QueryCase struct {
	name      string
	req       ColumnPhysicalQueryRequest
	allowZero bool
}

func tcamRollup7100QueryCases() []tcamRollup7100QueryCase {
	return []tcamRollup7100QueryCase{
		{
			name: "group_count",
			req: ColumnPhysicalQueryRequest{
				Kind:                  ColumnPhysicalQueryGroupCount,
				GroupColumn:           "collection",
				AggregateMetadataName: "event_count",
			},
		},
		{
			name: "group_count_inlist_predicate",
			req: ColumnPhysicalQueryRequest{
				Kind:                  ColumnPhysicalQueryGroupCount,
				GroupColumn:           "collection",
				AggregateMetadataName: "inlist_count",
				Predicates: []ColumnPhysicalQueryPredicate{
					{
						Column: "operation",
						Kind:   ColumnPhysicalQueryPredicateInList,
						Values: []string{"create", "update"},
					},
				},
			},
		},
		{
			name: "group_hour_count_predicates",
			req: ColumnPhysicalQueryRequest{
				Kind:                  ColumnPhysicalQueryGroupHourCount,
				GroupColumn:           "collection",
				ValueColumn:           "time_us",
				AggregateMetadataName: "feed_hour_count",
				Predicates: []ColumnPhysicalQueryPredicate{
					{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
					{Column: "operation", Kind: ColumnPhysicalQueryPredicateEqual, Value: "create"},
				},
			},
		},
		{
			name: "empty_predicate_match",
			req: ColumnPhysicalQueryRequest{
				Kind:                  ColumnPhysicalQueryGroupCount,
				GroupColumn:           "collection",
				AggregateMetadataName: "empty_pred_count",
				Predicates: []ColumnPhysicalQueryPredicate{
					{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "no_such_kind"},
				},
			},
			allowZero: true,
		},
		{
			name: "group_min_int64",
			req: ColumnPhysicalQueryRequest{
				Kind:                  ColumnPhysicalQueryGroupMinInt64,
				GroupColumn:           "did",
				ValueColumn:           "time_us",
				AggregateMetadataName: "min_time_us",
			},
		},
		{
			name: "group_max_int64_topk",
			req: ColumnPhysicalQueryRequest{
				Kind:                  ColumnPhysicalQueryGroupMaxInt64,
				GroupColumn:           "did",
				ValueColumn:           "time_us",
				AggregateMetadataName: "max_time_us",
				TopK:                  5,
				TopKOrder:             ColumnPhysicalQueryTopKInt64Desc,
				SkipEmptyGroupKey:     true,
			},
		},
		{
			name: "group_int64_span_topk",
			req: ColumnPhysicalQueryRequest{
				Kind:                  ColumnPhysicalQueryGroupInt64Span,
				GroupColumn:           "did",
				ValueColumn:           "time_us",
				AggregateMetadataName: "min_time_us",
				TopK:                  5,
				TopKOrder:             ColumnPhysicalQueryTopKInt64Desc,
				SkipEmptyGroupKey:     true,
			},
		},
	}
}

func tcamRollup7100BuildConfig() *ColumnStoreConfig {
	cfg := testColumnStoreConfig(nil)
	cfg.RetainedPayload = ColumnRetainedPayloadNonColumn
	cfg.Columns = []ColumnStoreColumn{
		{Name: "did", Path: "did", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
		{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
		{Name: "collection", Path: "collection", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
		{Name: "operation", Path: "operation", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
	}
	cfg.SortKey = nil
	cfg.AggregateMetadata = []ColumnAggregateMetadata{
		{
			Name:        "event_count",
			Kind:        ColumnAggregateCount,
			GroupColumn: "collection",
		},
		{
			Name:        "inlist_count",
			Kind:        ColumnAggregateCount,
			GroupColumn: "collection",
			Predicates: []ColumnPhysicalQueryPredicate{
				{
					Column: "operation",
					Kind:   ColumnPhysicalQueryPredicateInList,
					Values: []string{"create", "update"},
				},
			},
		},
		{
			Name:        "feed_hour_count",
			Kind:        ColumnAggregateGroupHourCount,
			GroupColumn: "collection",
			Column:      "time_us",
			Predicates: []ColumnPhysicalQueryPredicate{
				{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
				{Column: "operation", Kind: ColumnPhysicalQueryPredicateEqual, Value: "create"},
			},
		},
		{
			Name:        "empty_pred_count",
			Kind:        ColumnAggregateCount,
			GroupColumn: "collection",
			Predicates: []ColumnPhysicalQueryPredicate{
				{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "no_such_kind"},
			},
		},
		{
			Name:        "min_time_us",
			Kind:        ColumnAggregateMin,
			GroupColumn: "did",
			Column:      "time_us",
		},
		{
			Name:        "max_time_us",
			Kind:        ColumnAggregateMax,
			GroupColumn: "did",
			Column:      "time_us",
		},
	}
	return cfg
}

type tcamRollup7100Fixture struct {
	dir            string
	db             *backenddb.DB
	col            *Collection
	nextRowSeq     int
	didCardinality int
}

func tcamRollup7100OpenFixture(tb testing.TB, parts, rowsPerPart, didCardinality int) *tcamRollup7100Fixture {
	tb.Helper()
	dir := tb.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		tb.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		tb.Fatalf("Open DB: %v", err)
	}
	cfg := tcamRollup7100BuildConfig()
	col := createAggregateMetadataCollection1786(tb, d, cfg)
	f := &tcamRollup7100Fixture{
		dir:            dir,
		db:             d,
		col:            col,
		didCardinality: didCardinality,
	}
	f.insertBatches(tb, parts, rowsPerPart)
	return f
}

func (f *tcamRollup7100Fixture) insertBatches(tb testing.TB, batches, rowsPerBatch int) {
	tb.Helper()
	// Register a temporary non-segment sentinel in the segment directory so
	// defaultWritableColumnAssetSegmentFileID rotates to a fresh segment file on
	// every InsertBatch (matching production multi-segment ingest), then
	// unregister before queries/GC/rewrite run.
	ns, err := columnAssetManagerNamespaceForRoot(f.db.ColumnAssetRootDir(), f.col.Meta().Options.ColumnStore.AssetManager.Namespace)
	if err != nil {
		tb.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
	}
	unregister := remotecolumn.Register(filepath.Join(ns.SegmentDir, "rotation-sentinel.tmp"), 0, bytes.NewReader(nil), nil)
	defer func() { _ = unregister() }()

	collectionsList := []string{
		"app.bsky.feed.post",
		"app.bsky.feed.like",
		"app.bsky.feed.repost",
		"app.bsky.graph.follow",
		"app.bsky.actor.profile",
	}
	const baseTimeUS = int64(1_730_000_000_000_000)
	for b := 0; b < batches; b++ {
		ids := make([][]byte, rowsPerBatch)
		docs := make([][]byte, rowsPerBatch)
		for i := 0; i < rowsPerBatch; i++ {
			seq := f.nextRowSeq
			f.nextRowSeq++
			ids[i] = []byte(fmt.Sprintf("evt_%07d", seq))
			kind := "commit"
			if seq%5 == 0 {
				kind = "identity"
			}
			op := "create"
			switch seq % 7 {
			case 0:
				op = "delete"
			case 1:
				op = "update"
			}
			coll := collectionsList[seq%len(collectionsList)]
			did := fmt.Sprintf("did:plc:user%05d", seq%f.didCardinality)
			if seq%19 == 0 {
				did = ""
			}
			ts := baseTimeUS + int64(seq%24)*columnPhysicalQueryHourUS + int64((seq*997)%1_000_000)
			docs[i] = []byte(fmt.Sprintf(`{"did":"%s","time_us":%d,"kind":"%s","collection":"%s","operation":"%s"}`, did, ts, kind, coll, op))
		}
		if _, err := f.col.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("InsertBatch(batch=%d): %v", b, err)
		}
	}
}

func (f *tcamRollup7100Fixture) close(tb testing.TB) {
	tb.Helper()
	if f.db != nil {
		if err := f.db.Close(); err != nil {
			tb.Fatalf("Close DB: %v", err)
		}
		f.db = nil
		f.col = nil
	}
}

func (f *tcamRollup7100Fixture) reopen(tb testing.TB) {
	tb.Helper()
	if f.db != nil {
		if err := f.db.Checkpoint(); err != nil {
			tb.Fatalf("Checkpoint before reopen: %v", err)
		}
		f.close(tb)
	}
	d, err := backenddb.Open(backenddb.Options{Dir: f.dir, DisableBackgroundPrune: true})
	if err != nil {
		tb.Fatalf("Reopen DB: %v", err)
	}
	mgr := NewCollectionManager(d)
	col, err := mgr.OpenCollection("events")
	if err != nil {
		_ = d.Close()
		tb.Fatalf("OpenCollection after reopen: %v", err)
	}
	f.db = d
	f.col = col
}

func tcamRollup7100RunAllModes(t *testing.T, col *Collection, tc tcamRollup7100QueryCase, wantHits int) (ColumnPhysicalQueryResult, ColumnPhysicalQueryResult, ColumnPhysicalQueryResult) {
	t.Helper()
	oneShot, err := col.RunColumnPhysicalQuery(tc.req)
	if err != nil {
		t.Fatalf("%s one-shot RunColumnPhysicalQuery: %v", tc.name, err)
	}
	if !tc.allowZero && len(oneShot.Groups) == 0 {
		t.Fatalf("%s one-shot returned 0 groups", tc.name)
	}
	if oneShot.Diagnostics.MetadataHits != wantHits || oneShot.Diagnostics.ScheduledGranules != wantHits {
		t.Fatalf("%s one-shot hits=%d scheduled=%d want %d (diag=%+v)", tc.name, oneShot.Diagnostics.MetadataHits, oneShot.Diagnostics.ScheduledGranules, wantHits, oneShot.Diagnostics)
	}
	if oneShot.Diagnostics.SegmentFileCacheMisses != uint64(wantHits) {
		t.Fatalf("%s one-shot segment misses=%d want %d", tc.name, oneShot.Diagnostics.SegmentFileCacheMisses, wantHits)
	}

	parallelRes, err := col.RunColumnPhysicalQueryParallel(tc.req, 4)
	if err != nil {
		t.Fatalf("%s RunColumnPhysicalQueryParallel: %v", tc.name, err)
	}
	if !reflect.DeepEqual(parallelRes.Groups, oneShot.Groups) {
		t.Fatalf("%s parallel parity mismatch:\n got=%+v\nwant=%+v", tc.name, parallelRes.Groups, oneShot.Groups)
	}
	if parallelRes.Diagnostics.MetadataHits != wantHits || parallelRes.Diagnostics.ScheduledGranules != wantHits {
		t.Fatalf("%s parallel hits=%d scheduled=%d want %d", tc.name, parallelRes.Diagnostics.MetadataHits, parallelRes.Diagnostics.ScheduledGranules, wantHits)
	}

	runner, err := col.PrepareColumnPhysicalQuery(tc.req)
	if err != nil {
		t.Fatalf("%s PrepareColumnPhysicalQuery: %v", tc.name, err)
	}
	defer func() {
		if closeErr := runner.Close(); closeErr != nil {
			t.Fatalf("%s runner.Close: %v", tc.name, closeErr)
		}
	}()
	preparedRes, err := runner.Run()
	if err != nil {
		t.Fatalf("%s prepared Run: %v", tc.name, err)
	}
	if !reflect.DeepEqual(preparedRes.Groups, oneShot.Groups) {
		t.Fatalf("%s prepared parity mismatch:\n got=%+v\nwant=%+v", tc.name, preparedRes.Groups, oneShot.Groups)
	}
	if preparedRes.Diagnostics.MetadataHits != wantHits || preparedRes.Diagnostics.ScheduledGranules != wantHits {
		t.Fatalf("%s prepared hits=%d scheduled=%d want %d", tc.name, preparedRes.Diagnostics.MetadataHits, preparedRes.Diagnostics.ScheduledGranules, wantHits)
	}
	return oneShot, parallelRes, preparedRes
}

func TestColumnAggregateRollupSingleReadConsolidation(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		prev := runtime.GOMAXPROCS(4)
		defer runtime.GOMAXPROCS(prev)
	}
	ctx := context.Background()
	const initialParts = 32
	const rowsPerPart = 32
	f := tcamRollup7100OpenFixture(t, initialParts, rowsPerPart, 24)
	defer func() {
		if f.db != nil {
			_ = f.db.Close()
		}
	}()

	// Verify 32 distinct segment files hold the per-part TCAM assets before consolidation.
	beforeView, closeBeforeView, err := f.col.prepareColumnPhysicalScanSnapshotView()
	if err != nil {
		t.Fatalf("prepareColumnPhysicalScanSnapshotView before: %v", err)
	}
	beforeFiles := make(map[uint32]struct{})
	for _, ref := range beforeView.AggregateMetadata {
		if ref.Name == "event_count" {
			beforeFiles[ref.AssetRef.FileID] = struct{}{}
		}
	}
	closeBeforeView()
	if len(beforeFiles) != initialParts {
		t.Fatalf("distinct segment files for event_count=%d want %d", len(beforeFiles), initialParts)
	}

	cases := tcamRollup7100QueryCases()
	baseline := make(map[string]ColumnPhysicalQueryResult, len(cases))
	for _, tc := range cases {
		res, _, _ := tcamRollup7100RunAllModes(t, f.col, tc, initialParts)
		baseline[tc.name] = res
	}

	// Consolidate all 32 parts into 1 segment file.
	stats, err := f.col.ConsolidateColumnAggregateMetadata(ctx)
	if err != nil {
		t.Fatalf("ConsolidateColumnAggregateMetadata: %v", err)
	}
	wantAggregates := len(tcamRollup7100BuildConfig().AggregateMetadata)
	if !stats.Published {
		t.Fatalf("expected Published=true, got %+v", stats)
	}
	if stats.AggregatesConsolidated != wantAggregates {
		t.Fatalf("AggregatesConsolidated=%d want %d (stats=%+v)", stats.AggregatesConsolidated, wantAggregates, stats)
	}
	if stats.PartsMerged != initialParts*wantAggregates {
		t.Fatalf("PartsMerged=%d want %d", stats.PartsMerged, initialParts*wantAggregates)
	}
	if stats.SegmentFileID == 0 {
		t.Fatalf("expected non-zero SegmentFileID")
	}
	firstRollupSegmentID := stats.SegmentFileID

	// Verify idempotency: second consolidation is a no-op.
	idemStats, err := f.col.ConsolidateColumnAggregateMetadata(ctx)
	if err != nil {
		t.Fatalf("ConsolidateColumnAggregateMetadata idempotent: %v", err)
	}
	if idemStats.Published || idemStats.AggregatesConsolidated != 0 || idemStats.AggregatesAlreadyCovered != wantAggregates {
		t.Fatalf("expected idempotent no-op, got %+v", idemStats)
	}

	// Verify all queries now read 1 consolidated TCAM asset with exact parity and lower bytes scanned.
	for _, tc := range cases {
		after, _, _ := tcamRollup7100RunAllModes(t, f.col, tc, 1)
		if !reflect.DeepEqual(after.Groups, baseline[tc.name].Groups) {
			t.Fatalf("%s post-consolidation parity mismatch:\n got=%+v\nwant=%+v", tc.name, after.Groups, baseline[tc.name].Groups)
		}
		if after.Diagnostics.PhysicalBytesScanned >= baseline[tc.name].Diagnostics.PhysicalBytesScanned {
			t.Fatalf("%s consolidated bytes=%d want < baseline bytes=%d", tc.name, after.Diagnostics.PhysicalBytesScanned, baseline[tc.name].Diagnostics.PhysicalBytesScanned)
		}
	}

	// Verify accounting includes rollup refs.
	acct, err := f.col.ColumnStorePhysicalAccounting(ctx, ColumnStorePhysicalAccountingOptions{})
	if err != nil {
		t.Fatalf("ColumnStorePhysicalAccounting: %v", err)
	}
	if acct.AggregateMetadataRefs != initialParts*wantAggregates+wantAggregates {
		t.Fatalf("accounting AggregateMetadataRefs=%d want %d", acct.AggregateMetadataRefs, initialParts*wantAggregates+wantAggregates)
	}

	// Verify active rollup segment survives ColumnAssetGC.
	gcStats1, err := f.col.ColumnAssetGC(ctx, ColumnAssetGCOptions{})
	if err != nil {
		t.Fatalf("ColumnAssetGC after first consolidation: %v", err)
	}
	if gcStats1.SegmentsDeleted != 0 {
		t.Fatalf("expected active rollup segment to survive GC, deleted=%d", gcStats1.SegmentsDeleted)
	}
	firstRollupPath := tcamRollup7100SegmentPath(t, f.db.ColumnAssetRootDir(), f.col, firstRollupSegmentID)
	if _, statErr := os.Stat(firstRollupPath); statErr != nil {
		t.Fatalf("active rollup segment missing after GC: %v", statErr)
	}

	// Post-consolidation delta inserts (2 more batches -> 1 consolidated + 2 delta = 3 refs read).
	f.insertBatches(t, 2, rowsPerPart)
	deltaResults := make(map[string]ColumnPhysicalQueryResult, len(cases))
	for _, tc := range cases {
		res, _, _ := tcamRollup7100RunAllModes(t, f.col, tc, 3)
		deltaResults[tc.name] = res
	}

	// Reopen preserves 1 consolidated + 2 delta = 3 reads with exact parity.
	f.reopen(t)
	for _, tc := range cases {
		reopenRes, _, _ := tcamRollup7100RunAllModes(t, f.col, tc, 3)
		if !reflect.DeepEqual(reopenRes.Groups, deltaResults[tc.name].Groups) {
			t.Fatalf("%s reopen delta parity mismatch", tc.name)
		}
	}

	// Second consolidation covers all 34 parts into a new segment file and supersedes the first rollup segment.
	stats2, err := f.col.ConsolidateColumnAggregateMetadata(ctx)
	if err != nil {
		t.Fatalf("second ConsolidateColumnAggregateMetadata: %v", err)
	}
	if !stats2.Published || stats2.SegmentFileID == 0 || stats2.SegmentFileID == firstRollupSegmentID {
		t.Fatalf("unexpected second consolidation stats: %+v (firstSeg=%d)", stats2, firstRollupSegmentID)
	}
	if len(stats2.SupersededRefs) != wantAggregates {
		t.Fatalf("SupersededRefs=%d want %d", len(stats2.SupersededRefs), wantAggregates)
	}
	for _, tc := range cases {
		res2, _, _ := tcamRollup7100RunAllModes(t, f.col, tc, 1)
		if !reflect.DeepEqual(res2.Groups, deltaResults[tc.name].Groups) {
			t.Fatalf("%s second consolidation parity mismatch:\n got=%+v\nwant=%+v", tc.name, res2.Groups, deltaResults[tc.name].Groups)
		}
	}

	// Converge the dual-slot fallback durable root past the pre-consolidation
	// root, deterministically releasing its pin on the superseded first rollup
	// segment so ColumnAssetGC can reclaim it immediately.
	if err := f.col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
		t.Fatalf("AdvanceColumnAssetDurableFallback before GC: %v", err)
	}
	gcStats2, err := f.col.ColumnAssetGC(ctx, ColumnAssetGCOptions{
		CandidateRefs: stats2.SupersededRefs,
	})
	if rootpublication.StableRelativeNamespaceSupported() {
		if err != nil {
			t.Fatalf("ColumnAssetGC for superseded rollup: %v", err)
		}
		if gcStats2.SegmentsDeleted == 0 {
			t.Fatalf("expected superseded rollup segment %d to be deleted by GC, stats=%+v", firstRollupSegmentID, gcStats2)
		}
		if _, statErr := os.Stat(firstRollupPath); !os.IsNotExist(statErr) {
			t.Fatalf("expected superseded rollup segment %s to be removed, stat err=%v", firstRollupPath, statErr)
		}
	} else {
		if !errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) || gcStats2.SegmentsDeleted != 0 {
			t.Fatalf("expected destructive GC to refuse deletion, stats=%+v err=%v", gcStats2, err)
		}
		if _, statErr := os.Stat(firstRollupPath); statErr != nil {
			t.Fatalf("superseded rollup segment missing after refused GC: %v", statErr)
		}
	}
	secondRollupPath := tcamRollup7100SegmentPath(t, f.db.ColumnAssetRootDir(), f.col, stats2.SegmentFileID)
	if _, statErr := os.Stat(secondRollupPath); statErr != nil {
		t.Fatalf("active second rollup segment missing after GC: %v", statErr)
	}

	// Reopen preserves 1-read consolidation after GC.
	f.reopen(t)
	for _, tc := range cases {
		reopenRes, _, _ := tcamRollup7100RunAllModes(t, f.col, tc, 1)
		if !reflect.DeepEqual(reopenRes.Groups, deltaResults[tc.name].Groups) {
			t.Fatalf("%s post-GC reopen parity mismatch", tc.name)
		}
	}

	// ColumnAssetRewrite remaps rollup AssetRef while preserving 1-read usability.
	rewriteStats, err := f.col.ColumnAssetRewrite(ctx, ColumnAssetRewriteOptions{
		ForceRewriteAll: true,
	})
	if err != nil {
		t.Fatalf("ColumnAssetRewrite: %v", err)
	}
	if rewriteStats.RemapSegmentFileID == 0 {
		t.Fatalf("expected non-zero RemapSegmentFileID from ColumnAssetRewrite")
	}
	afterRewriteView, closeAfterRewriteView, err := f.col.prepareColumnPhysicalScanSnapshotView()
	if err != nil {
		t.Fatalf("prepareColumnPhysicalScanSnapshotView after rewrite: %v", err)
	}
	if len(afterRewriteView.AggregateRollups) != wantAggregates {
		closeAfterRewriteView()
		t.Fatalf("AggregateRollups after rewrite=%d want %d", len(afterRewriteView.AggregateRollups), wantAggregates)
	}
	var rewrittenRollupRef ColumnAssetRef
	for _, rollup := range afterRewriteView.AggregateRollups {
		if rollup.AssetRef.FileID != rewriteStats.RemapSegmentFileID {
			closeAfterRewriteView()
			t.Fatalf("rollup %q FileID=%d want remapped segment %d", rollup.Name, rollup.AssetRef.FileID, rewriteStats.RemapSegmentFileID)
		}
		if rollup.Name == "event_count" {
			rewrittenRollupRef = rollup.AssetRef
		}
	}
	closeAfterRewriteView()
	for _, tc := range cases {
		afterRewriteRes, _, _ := tcamRollup7100RunAllModes(t, f.col, tc, 1)
		if !reflect.DeepEqual(afterRewriteRes.Groups, deltaResults[tc.name].Groups) {
			t.Fatalf("%s post-rewrite parity mismatch", tc.name)
		}
	}

	// Corrupt rollup TCAM payload MUST fail closed with an error (never silently masked).
	rewrittenPath := tcamRollup7100SegmentPath(t, f.db.ColumnAssetRootDir(), f.col, rewrittenRollupRef.FileID)
	file, err := os.OpenFile(rewrittenPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("open rewritten segment for corruption test: %v", err)
	}
	var byteBuf [1]byte
	corruptOffset := rewrittenRollupRef.Offset + 4 // corrupt inside TCAM header/payload
	if _, err := file.ReadAt(byteBuf[:], corruptOffset); err != nil {
		_ = file.Close()
		t.Fatalf("ReadAt corruptOffset: %v", err)
	}
	byteBuf[0] ^= 0xff
	if _, err := file.WriteAt(byteBuf[:], corruptOffset); err != nil {
		_ = file.Close()
		t.Fatalf("WriteAt corruptOffset: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("Close corrupted segment: %v", err)
	}
	corruptReq := cases[0].req
	if _, err := f.col.RunColumnPhysicalQuery(corruptReq); err == nil {
		t.Fatalf("expected RunColumnPhysicalQuery to fail closed on corrupt rollup payload")
	}
	if _, err := f.col.RunColumnPhysicalQueryParallel(corruptReq, 4); err == nil {
		t.Fatalf("expected RunColumnPhysicalQueryParallel to fail closed on corrupt rollup payload")
	}
	if runner, err := f.col.PrepareColumnPhysicalQuery(corruptReq); err == nil {
		_ = runner.Close()
		t.Fatalf("expected PrepareColumnPhysicalQuery to fail closed on corrupt rollup payload")
	}
}

func TestColumnAggregateRollupInvalidationOnUpdateAndDelete(t *testing.T) {
	ctx := context.Background()
	for _, mutation := range []string{"update", "delete"} {
		t.Run(mutation, func(t *testing.T) {
			f := tcamRollup7100OpenFixture(t, 6, 16, 8)
			defer func() {
				if f.db != nil {
					_ = f.db.Close()
				}
			}()
			stats, err := f.col.ConsolidateColumnAggregateMetadata(ctx)
			if err != nil {
				t.Fatalf("ConsolidateColumnAggregateMetadata: %v", err)
			}
			if !stats.Published {
				t.Fatalf("expected Published=true")
			}

			if mutation == "update" {
				if _, _, err := f.col.Update([]byte("evt_0000000"), func(_ []byte) ([]byte, bool, error) {
					return []byte(`{"did":"did:plc:user99999","time_us":1730000000000000,"kind":"commit","collection":"app.bsky.feed.post","operation":"create"}`), true, nil
				}); err != nil {
					t.Fatalf("Update: %v", err)
				}
			} else {
				if err := f.col.Delete([]byte("evt_0000000")); err != nil {
					t.Fatalf("Delete: %v", err)
				}
			}

			view, closeView, err := f.col.prepareColumnPhysicalScanSnapshotView()
			if err != nil {
				t.Fatalf("prepareColumnPhysicalScanSnapshotView after %s: %v", mutation, err)
			}
			defer closeView()
			if view.MutationParts == 0 {
				t.Fatalf("expected MutationParts > 0 after %s", mutation)
			}
			if len(view.AggregateRollups) != 0 {
				t.Fatalf("expected AggregateRollups dropped after %s, got %d", mutation, len(view.AggregateRollups))
			}

			// Consolidation skips cleanly when mutation parts exist.
			mutStats, err := f.col.ConsolidateColumnAggregateMetadata(ctx)
			if err != nil {
				t.Fatalf("ConsolidateColumnAggregateMetadata after %s: %v", mutation, err)
			}
			if mutStats.Published {
				t.Fatalf("expected no publication when MutationParts > 0")
			}
		})
	}
}

func TestColumnAggregateRollupFailClosedCoverageValidation(t *testing.T) {
	perPart := []columnManifestAggregateMetadataSnapshot{
		{Name: "event_count", Rows: 100, AssetRef: ColumnAssetRef{Kind: ColumnAssetKindTCS1AggregateMetadata, Namespace: "ns", Generation: 1, PartID: 1, FileID: 2, Offset: 0, Length: 64, Checksum: 11}},
		{Name: "event_count", Rows: 200, AssetRef: ColumnAssetRef{Kind: ColumnAssetKindTCS1AggregateMetadata, Namespace: "ns", Generation: 2, PartID: 1, FileID: 3, Offset: 0, Length: 64, Checksum: 22}},
		{Name: "event_count", Rows: 150, AssetRef: ColumnAssetRef{Kind: ColumnAssetKindTCS1AggregateMetadata, Namespace: "ns", Generation: 3, PartID: 1, FileID: 4, Offset: 0, Length: 64, Checksum: 33}},
	}
	digest12 := columnAggregateRollupCoveredPartsDigest(perPart[:2])
	if digest12 == 0 {
		t.Fatal("expected non-zero covered parts digest")
	}

	// Verify digest is invariant across physical segment rewrites (FileID/Offset/Length/Checksum).
	rewritten := append([]columnManifestAggregateMetadataSnapshot(nil), perPart[:2]...)
	rewritten[0].AssetRef.FileID = 99
	rewritten[0].AssetRef.Offset = 4096
	rewritten[0].AssetRef.Length = 128
	rewritten[0].AssetRef.Checksum = 999
	if got := columnAggregateRollupCoveredPartsDigest(rewritten); got != digest12 {
		t.Fatalf("digest changed across physical rewrite: got=%d want=%d", got, digest12)
	}
	// Verify digest changes when Rows or PartID changes.
	mutatedRows := append([]columnManifestAggregateMetadataSnapshot(nil), perPart[:2]...)
	mutatedRows[1].Rows++
	if got := columnAggregateRollupCoveredPartsDigest(mutatedRows); got == digest12 {
		t.Fatalf("digest did not change when Rows changed")
	}

	validRollup := columnManifestAggregateRollupSnapshot{
		Name:               "event_count",
		CoveredGeneration:  2,
		CoveredPartCount:   2,
		CoveredRows:        300,
		CoveredPartsDigest: digest12,
		AssetRef: ColumnAssetRef{
			Kind:       ColumnAssetKindTCS1AggregateMetadata,
			Namespace:  "ns",
			Generation: 2,
			PartID:     columnAggregateMetadataConsolidatedPartID,
			FileID:     10,
			Offset:     0,
			Length:     96,
			Checksum:   44,
		},
		Bytes: 96,
	}
	baseView := columnPhysicalScanSnapshotView{
		AssetNamespace:    "ns",
		AggregateMetadata: perPart,
		AggregateRollups:  []columnManifestAggregateRollupSnapshot{validRollup},
		Diagnostics:       columnPhysicalScanDiagnostics{ManifestGeneration: 3},
	}

	// Happy path: 1 rollup + 1 delta = 2 effective refs.
	refs, used := resolveColumnPhysicalQueryAggregateMetadataRefs(baseView, "event_count")
	if !used || len(refs) != 2 || refs[0].AssetRef != validRollup.AssetRef || refs[1].AssetRef != perPart[2].AssetRef {
		t.Fatalf("valid rollup resolution failed: used=%v refs=%+v", used, refs)
	}

	// Fail-closed cases: each must ignore the rollup and return all 3 per-part refs.
	badViews := []struct {
		name   string
		mutate func(*columnPhysicalScanSnapshotView)
	}{
		{"mutation_parts", func(v *columnPhysicalScanSnapshotView) { v.MutationParts = 1 }},
		{"covered_gen_exceeds_manifest", func(v *columnPhysicalScanSnapshotView) { v.Diagnostics.ManifestGeneration = 1 }},
		{"covered_part_count_lt_2", func(v *columnPhysicalScanSnapshotView) { v.AggregateRollups[0].CoveredPartCount = 1 }},
		{"covered_part_count_mismatch", func(v *columnPhysicalScanSnapshotView) { v.AggregateRollups[0].CoveredPartCount = 3 }},
		{"covered_rows_mismatch", func(v *columnPhysicalScanSnapshotView) { v.AggregateRollups[0].CoveredRows = 299 }},
		{"covered_digest_mismatch", func(v *columnPhysicalScanSnapshotView) { v.AggregateRollups[0].CoveredPartsDigest ^= 1 }},
		{"namespace_mismatch", func(v *columnPhysicalScanSnapshotView) { v.AggregateRollups[0].AssetRef.Namespace = "other" }},
		{"duplicate_rollup", func(v *columnPhysicalScanSnapshotView) {
			v.AggregateRollups = append(v.AggregateRollups, v.AggregateRollups[0])
		}},
	}
	for _, tc := range badViews {
		t.Run(tc.name, func(t *testing.T) {
			v := baseView
			v.AggregateRollups = append([]columnManifestAggregateRollupSnapshot(nil), baseView.AggregateRollups...)
			tc.mutate(&v)
			got, usedRollup := resolveColumnPhysicalQueryAggregateMetadataRefs(v, "event_count")
			if usedRollup || len(got) != len(perPart) {
				t.Fatalf("%s: expected fallback to %d per-part refs, got used=%v len=%d", tc.name, len(perPart), usedRollup, len(got))
			}
		})
	}
}

func TestColumnAggregateRollupAutoConsolidateOnQueryReady(t *testing.T) {
	ctx := context.Background()
	const initialParts = 12
	f := tcamRollup7100OpenFixture(t, initialParts, 32, 16)
	defer func() {
		if f.db != nil {
			_ = f.db.Close()
		}
	}()

	files1, stats1, err := f.col.EnsureQueryReadyColumnGeneration(ctx, QueryReadyColumnPreparationOptions{})
	wantPartsRead := initialParts
	if typedcolumn.QueryReadyGenerationFileOpenSupported() {
		if err != nil {
			t.Fatalf("first EnsureQueryReadyColumnGeneration: %v", err)
		}
		// The second call must reuse the cached generation.
		files2, stats2, err := f.col.EnsureQueryReadyColumnGeneration(ctx, QueryReadyColumnPreparationOptions{})
		if err != nil {
			t.Fatalf("second EnsureQueryReadyColumnGeneration: %v", err)
		}
		if files1.Base.Path == "" || files2.Base != files1.Base || stats2 != stats1 {
			t.Fatalf("expected second EnsureQueryReadyColumnGeneration to hit QRBG cache without rebuild, files1=%+v files2=%+v", files1.Base, files2.Base)
		}
		wantPartsRead = 1
	} else if !errors.Is(err, ErrColumnQueryPlanUnsupported) || files1.Base.Path != "" || f.col.HasPreparedQueryReadyColumnGeneration() {
		t.Fatalf("expected query-ready generation to be unsupported, files=%+v err=%v", files1, err)
	}

	for _, tc := range tcamRollup7100QueryCases() {
		tcamRollup7100RunAllModes(t, f.col, tc, wantPartsRead)
	}

	// Also exercise TCMO segment-ownership witness binding with consolidated rollups
	// (ColumnRetainedPayloadNonColumn enables segment-reuse TCMO markers).
	t.Run("with_segment_ownership_tcmo_witness", func(t *testing.T) {
		dir := t.TempDir()
		if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
			t.Fatalf("SaveFormatConfig: %v", err)
		}
		d, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
		if err != nil {
			t.Fatalf("Open DB: %v", err)
		}
		defer func() { _ = d.Close() }()
		cfg := tcamRollup7100BuildConfig()
		cfg.RetainedPayload = ColumnRetainedPayloadNonColumn
		col := createAggregateMetadataCollection1786(t, d, cfg)
		fx := &tcamRollup7100Fixture{dir: dir, db: d, col: col, didCardinality: 12}
		fx.insertBatches(t, 8, 16)

		stats, err := col.ConsolidateColumnAggregateMetadata(ctx)
		if err != nil {
			t.Fatalf("ConsolidateColumnAggregateMetadata: %v", err)
		}
		if !stats.Published {
			t.Fatalf("expected Published=true")
		}
		if _, err := col.PlanColumnAssetReachability(ctx, ColumnAssetReachabilityOptions{Detailed: true}); err != nil {
			t.Fatalf("PlanColumnAssetReachability with TCMO + TCMR: %v", err)
		}
		if _, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{}); err != nil {
			t.Fatalf("ColumnAssetGC with TCMO + TCMR: %v", err)
		}
		for _, tc := range tcamRollup7100QueryCases() {
			tcamRollup7100RunAllModes(t, col, tc, 1)
		}
	})
}

func tcamRollup7100SegmentPath(tb testing.TB, rootDir string, col *Collection, fileID uint32) string {
	tb.Helper()
	ns, err := columnAssetManagerNamespaceForRoot(rootDir, col.Meta().Options.ColumnStore.AssetManager.Namespace)
	if err != nil {
		tb.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
	}
	return filepath.Join(ns.SegmentDir, columnAssetSegmentFileName(fileID))
}

func BenchmarkColumnAggregateRollupConsolidatedVsParts(b *testing.B) {
	const parts = 48
	const rowsPerPart = 256
	const didCardinality = 256

	reqLow := ColumnPhysicalQueryRequest{
		Kind:                  ColumnPhysicalQueryGroupCount,
		GroupColumn:           "collection",
		AggregateMetadataName: "event_count",
	}
	reqHigh := ColumnPhysicalQueryRequest{
		Kind:                  ColumnPhysicalQueryGroupInt64Span,
		GroupColumn:           "did",
		ValueColumn:           "time_us",
		AggregateMetadataName: "min_time_us",
		TopK:                  10,
		TopKOrder:             ColumnPhysicalQueryTopKInt64Desc,
		SkipEmptyGroupKey:     true,
	}

	runBenchSuite := func(b *testing.B, col *Collection) {
		b.Run("oneshot_low_card", func(b *testing.B) {
			var last ColumnPhysicalQueryResult
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := col.RunColumnPhysicalQuery(reqLow)
				if err != nil {
					b.Fatal(err)
				}
				last = res
			}
			b.StopTimer()
			b.ReportMetric(float64(last.Diagnostics.MetadataHits), "refs/op")
			b.ReportMetric(float64(last.Diagnostics.SegmentFileCacheMisses), "seg_misses/op")
			b.ReportMetric(float64(last.Diagnostics.PhysicalBytesScanned), "asset_bytes/op")
		})
		b.Run("oneshot_high_card", func(b *testing.B) {
			var last ColumnPhysicalQueryResult
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := col.RunColumnPhysicalQuery(reqHigh)
				if err != nil {
					b.Fatal(err)
				}
				last = res
			}
			b.StopTimer()
			b.ReportMetric(float64(last.Diagnostics.MetadataHits), "refs/op")
			b.ReportMetric(float64(last.Diagnostics.SegmentFileCacheMisses), "seg_misses/op")
			b.ReportMetric(float64(last.Diagnostics.PhysicalBytesScanned), "asset_bytes/op")
		})
		b.Run("prepare_low_card", func(b *testing.B) {
			var last ColumnPhysicalQueryResult
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				runner, err := col.PrepareColumnPhysicalQuery(reqLow)
				if err != nil {
					b.Fatal(err)
				}
				res, err := runner.Run()
				if err != nil {
					_ = runner.Close()
					b.Fatal(err)
				}
				if err := runner.Close(); err != nil {
					b.Fatal(err)
				}
				last = res
			}
			b.StopTimer()
			b.ReportMetric(float64(last.Diagnostics.MetadataHits), "refs/op")
			b.ReportMetric(float64(last.Diagnostics.PhysicalBytesScanned), "asset_bytes/op")
		})
		b.Run("prepare_high_card", func(b *testing.B) {
			var last ColumnPhysicalQueryResult
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				runner, err := col.PrepareColumnPhysicalQuery(reqHigh)
				if err != nil {
					b.Fatal(err)
				}
				res, err := runner.Run()
				if err != nil {
					_ = runner.Close()
					b.Fatal(err)
				}
				if err := runner.Close(); err != nil {
					b.Fatal(err)
				}
				last = res
			}
			b.StopTimer()
			b.ReportMetric(float64(last.Diagnostics.MetadataHits), "refs/op")
			b.ReportMetric(float64(last.Diagnostics.PhysicalBytesScanned), "asset_bytes/op")
		})
		b.Run("warm_low_card", func(b *testing.B) {
			runner, err := col.PrepareColumnPhysicalQuery(reqLow)
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = runner.Close() }()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := runner.Run(); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("warm_high_card", func(b *testing.B) {
			runner, err := col.PrepareColumnPhysicalQuery(reqHigh)
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = runner.Close() }()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := runner.Run(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}

	f := tcamRollup7100OpenFixture(b, parts, rowsPerPart, didCardinality)
	defer func() {
		if f.db != nil {
			_ = f.db.Close()
		}
	}()

	b.Run("before_parts_48", func(b *testing.B) {
		runBenchSuite(b, f.col)
	})

	if _, err := f.col.ConsolidateColumnAggregateMetadata(context.Background()); err != nil {
		b.Fatalf("ConsolidateColumnAggregateMetadata: %v", err)
	}

	b.Run("after_consolidated_1", func(b *testing.B) {
		runBenchSuite(b, f.col)
	})
}
