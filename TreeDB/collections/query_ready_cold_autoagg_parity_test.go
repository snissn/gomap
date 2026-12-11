package collections

import (
	"context"
	"fmt"
	"slices"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestColdAutoAggregateMetadataVsNoAggregateMetadataDualOrderParity(t *testing.T) {
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	db, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	mgr := NewCollectionManager(db)
	cfg := testColumnStoreConfig(nil)
	cfg.RetainedPayload = ColumnRetainedPayloadNonColumn
	cfg.Columns = []ColumnStoreColumn{
		{Name: "did", Path: "did", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
		{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
		{Name: "event", Path: "event", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
		{Name: "operation", Path: "operation", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
	}
	cfg.SortKey = nil
	cfg.AggregateMetadata = []ColumnAggregateMetadata{
		{Name: "event_count", GroupColumn: "event", Kind: ColumnAggregateCount},
		{
			Name:        "feed_event_hour_count",
			GroupColumn: "event",
			Column:      "time_us",
			Kind:        ColumnAggregateGroupHourCount,
			Predicates: []ColumnPhysicalQueryPredicate{
				{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
				{Column: "operation", Kind: ColumnPhysicalQueryPredicateEqual, Value: "create"},
				{Column: "event", Kind: ColumnPhysicalQueryPredicateInList, Values: []string{"app.bsky.feed.post", "app.bsky.feed.repost", "app.bsky.feed.like"}},
			},
		},
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "bluesky", Options: CollectionOptions{ColumnStore: cfg}}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("bluesky")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const numParts = 64
	const rowsPerPart = 32
	events := []string{"app.bsky.feed.like", "app.bsky.graph.follow", "app.bsky.feed.post", "app.bsky.feed.repost"}
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for r := 0; r < rowsPerPart; r++ {
			id := p*rowsPerPart + r + 1
			did := fmt.Sprintf("did:plc:%06d", (p*19+r)%1500)
			ev := events[r%len(events)]
			ts := int64(1700000000000000) + int64(p*100000+r*1000)
			ids[r] = []byte(fmt.Sprintf("%08d", id))
			docs[r] = []byte(fmt.Sprintf(`{"id":%d,"did":"%s","time_us":%d,"kind":"commit","event":"%s","operation":"create"}`, id, did, ts, ev))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}
	if _, err := col.ConsolidateColumnAggregateMetadata(context.Background()); err != nil {
		t.Fatalf("ConsolidateColumnAggregateMetadata: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	qrPrep, err := col.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{})
	if err != nil {
		t.Fatalf("PrepareQueryReadyColumnGeneration: %v", err)
	}
	defer func() { _ = qrPrep.Close() }()
	qrFiles := qrPrep.Files()

	makeReq := func(q string, autoAgg bool) ColumnPhysicalQueryRequest {
		switch q {
		case "q1":
			r := ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupCount, GroupColumn: "event", ColumnAssetReadIntegrity: ColumnAssetReadIntegritySkipChecksums}
			if autoAgg {
				r.AggregateMetadataName = "event_count"
			}
			return r
		case "q2":
			return ColumnPhysicalQueryRequest{
				Kind: ColumnPhysicalQueryGroupCountAndDistinct, GroupColumn: "event", DistinctColumn: "did",
				ColumnAssetReadIntegrity: ColumnAssetReadIntegritySkipChecksums,
				Predicates: []ColumnPhysicalQueryPredicate{
					{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
					{Column: "operation", Kind: ColumnPhysicalQueryPredicateEqual, Value: "create"},
				},
			}
		case "q3":
			r := ColumnPhysicalQueryRequest{
				Kind: ColumnPhysicalQueryGroupHourCount, GroupColumn: "event", ValueColumn: "time_us",
				ColumnAssetReadIntegrity: ColumnAssetReadIntegritySkipChecksums,
				Predicates: []ColumnPhysicalQueryPredicate{
					{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
					{Column: "operation", Kind: ColumnPhysicalQueryPredicateEqual, Value: "create"},
					{Column: "event", Kind: ColumnPhysicalQueryPredicateInList, Values: []string{"app.bsky.feed.post", "app.bsky.feed.repost", "app.bsky.feed.like"}},
				},
			}
			if autoAgg {
				r.AggregateMetadataName = "feed_event_hour_count"
			}
			return r
		case "q4":
			return ColumnPhysicalQueryRequest{
				Kind: ColumnPhysicalQueryGroupMinInt64, GroupColumn: "did", ValueColumn: "time_us",
				TopK: 3, TopKOrder: ColumnPhysicalQueryTopKInt64Asc, SkipEmptyGroupKey: true,
				ColumnAssetReadIntegrity: ColumnAssetReadIntegritySkipChecksums,
				Predicates: []ColumnPhysicalQueryPredicate{
					{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
					{Column: "operation", Kind: ColumnPhysicalQueryPredicateEqual, Value: "create"},
					{Column: "event", Kind: ColumnPhysicalQueryPredicateEqual, Value: "app.bsky.feed.post"},
				},
			}
		case "q5":
			return ColumnPhysicalQueryRequest{
				Kind: ColumnPhysicalQueryGroupInt64Span, GroupColumn: "did", ValueColumn: "time_us",
				TopK: 3, TopKOrder: ColumnPhysicalQueryTopKInt64Desc, SkipEmptyGroupKey: true,
				ColumnAssetReadIntegrity: ColumnAssetReadIntegritySkipChecksums,
				Predicates: []ColumnPhysicalQueryPredicate{
					{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
					{Column: "operation", Kind: ColumnPhysicalQueryPredicateEqual, Value: "create"},
					{Column: "event", Kind: ColumnPhysicalQueryPredicateEqual, Value: "app.bsky.feed.post"},
				},
			}
		default:
			panic(q)
		}
	}

	queries := []string{"q1", "q2", "q3", "q4", "q5"}
	baseline := make(map[string][]ColumnPhysicalQueryGroup, len(queries))
	runSweep := func(label string, autoAgg, freshHandle bool) {
		for _, q := range queries {
			targetCol := col
			if freshHandle {
				var openErr error
				targetCol, openErr = mgr.OpenCollection("bluesky")
				if openErr != nil {
					t.Fatalf("%s %s OpenCollection: %v", label, q, openErr)
				}
			}
			req := makeReq(q, autoAgg)
			var res ColumnPhysicalQueryResult
			var err error
			if req.AggregateMetadataName == "" {
				res, err = targetCol.RunQueryReadyColumnPhysicalQuery(qrFiles, req)
			} else {
				res, err = targetCol.RunColumnPhysicalQuery(req)
			}
			if err != nil {
				t.Fatalf("%s %s: %v", label, q, err)
			}
			if autoAgg && (q == "q1" || q == "q3") {
				if res.Diagnostics.StorageSource != ColumnPhysicalQueryStorageSourceAggregateMetadata {
					t.Fatalf("%s %s storage source = %q, want aggregate_metadata", label, q, res.Diagnostics.StorageSource)
				}
			} else {
				if res.Diagnostics.StorageSource != ColumnPhysicalQueryStorageSourceQueryReadyBaseDelta {
					t.Fatalf("%s %s storage source = %q, want query_ready_base_delta", label, q, res.Diagnostics.StorageSource)
				}
			}
			if prev, ok := baseline[q]; !ok {
				baseline[q] = slices.Clone(res.Groups)
			} else if !slices.Equal(prev, res.Groups) {
				t.Fatalf("%s %s parity mismatch:\ngot =%+v\nwant=%+v", label, q, res.Groups, prev)
			}
		}
	}

	// Order A: auto -> noagg; Order B: noagg -> auto; plus fresh OpenCollection per query.
	runSweep("orderA_auto", true, false)
	runSweep("orderA_noagg", false, false)
	runSweep("orderB_noagg", false, false)
	runSweep("orderB_auto", true, false)
	runSweep("fresh_auto", true, true)
	runSweep("fresh_noagg", false, true)
}
