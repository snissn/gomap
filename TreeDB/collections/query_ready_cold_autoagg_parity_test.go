package collections

import (
	"context"
	"slices"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

func TestColdAutoAggregateMetadataVsNoAggregateMetadataDualOrderParity(t *testing.T) {
	f := tcamRollup7100OpenFixture(t, 64, 32, 1500)
	defer func() { _ = f.db.Close() }()

	if _, err := f.col.ConsolidateColumnAggregateMetadata(context.Background()); err != nil {
		t.Fatalf("ConsolidateColumnAggregateMetadata: %v", err)
	}
	if err := f.db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	mapped := typedcolumn.QueryReadyGenerationFileOpenSupported()
	var qrFiles QueryReadyColumnGenerationFiles
	if mapped {
		qrPrep, err := f.col.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{})
		if err != nil {
			t.Fatalf("PrepareQueryReadyColumnGeneration: %v", err)
		}
		defer func() { _ = qrPrep.Close() }()
		qrFiles = qrPrep.Files()
	}
	mgr := NewCollectionManager(f.db)
	defer func() { _ = mgr.Close() }()
	colName := f.col.Meta().Name

	makeReq := func(q string, autoAgg bool) ColumnPhysicalQueryRequest {
		switch q {
		case "q1":
			r := ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupCount, GroupColumn: "collection", ColumnAssetReadIntegrity: ColumnAssetReadIntegritySkipChecksums}
			if autoAgg {
				r.AggregateMetadataName = "event_count"
			}
			return r
		case "q2":
			return ColumnPhysicalQueryRequest{
				Kind: ColumnPhysicalQueryGroupCountAndDistinct, GroupColumn: "collection", DistinctColumn: "did",
				ColumnAssetReadIntegrity: ColumnAssetReadIntegritySkipChecksums,
				Predicates: []ColumnPhysicalQueryPredicate{
					{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
					{Column: "operation", Kind: ColumnPhysicalQueryPredicateEqual, Value: "create"},
				},
			}
		case "q3":
			r := ColumnPhysicalQueryRequest{
				Kind: ColumnPhysicalQueryGroupHourCount, GroupColumn: "collection", ValueColumn: "time_us",
				ColumnAssetReadIntegrity: ColumnAssetReadIntegritySkipChecksums,
				Predicates: []ColumnPhysicalQueryPredicate{
					{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
					{Column: "operation", Kind: ColumnPhysicalQueryPredicateEqual, Value: "create"},
				},
			}
			if autoAgg {
				r.AggregateMetadataName = "feed_hour_count"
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
					{Column: "collection", Kind: ColumnPhysicalQueryPredicateEqual, Value: "app.bsky.feed.post"},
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
					{Column: "collection", Kind: ColumnPhysicalQueryPredicateEqual, Value: "app.bsky.feed.post"},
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
			targetCol := f.col
			if freshHandle {
				var openErr error
				targetCol, openErr = mgr.OpenCollection(colName)
				if openErr != nil {
					t.Fatalf("%s %s OpenCollection: %v", label, q, openErr)
				}
			}
			req := makeReq(q, autoAgg)
			var res ColumnPhysicalQueryResult
			var err error
			if mapped && req.AggregateMetadataName == "" {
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
			} else if !mapped {
				if res.Diagnostics.StorageSource != ColumnPhysicalQueryStorageSourceTypedColumnPartSection {
					t.Fatalf("%s %s unmapped storage source = %q, want typed column part section", label, q, res.Diagnostics.StorageSource)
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
