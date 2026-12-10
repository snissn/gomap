package collections

import (
	"bytes"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

func tcamMerge7099Aggregates() []ColumnAggregateMetadata {
	return []ColumnAggregateMetadata{
		{
			Name:        "collection_count",
			GroupColumn: "collection",
			Kind:        ColumnAggregateCount,
		},
		{
			Name:        "collection_hour_count",
			Column:      "time_us",
			GroupColumn: "collection",
			Kind:        ColumnAggregateGroupHourCount,
		},
		{
			Name:        "did_min_time",
			Column:      "time_us",
			GroupColumn: "did",
			Kind:        ColumnAggregateMin,
		},
		{
			Name:        "did_max_time",
			Column:      "time_us",
			GroupColumn: "did",
			Kind:        ColumnAggregateMax,
		},
		{
			Name:        "commit_create_count",
			GroupColumn: "collection",
			Kind:        ColumnAggregateCount,
			Predicates: []ColumnPhysicalQueryPredicate{
				{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
				{Column: "operation", Kind: ColumnPhysicalQueryPredicateEqual, Value: "create"},
			},
		},
		{
			Name:        "commit_create_min_time",
			Column:      "time_us",
			GroupColumn: "did",
			Kind:        ColumnAggregateMin,
			Predicates: []ColumnPhysicalQueryPredicate{
				{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
				{Column: "operation", Kind: ColumnPhysicalQueryPredicateEqual, Value: "create"},
			},
		},
		{
			Name:        "zero_match_count",
			GroupColumn: "collection",
			Kind:        ColumnAggregateCount,
			Predicates: []ColumnPhysicalQueryPredicate{
				{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "no_such_kind"},
			},
		},
		{
			Name:        "single_granule_count",
			GroupColumn: "collection",
			Kind:        ColumnAggregateCount,
			Predicates: []ColumnPhysicalQueryPredicate{
				{Column: "operation", Kind: ColumnPhysicalQueryPredicateEqual, Value: "once"},
			},
		},
	}
}

func tcamMerge7099DeclaredRows(totalRows, numGroups, numHours int, withDeleted bool) []columnDeclaredRow {
	const baseTimeUS = int64(1_730_000_000_000_000)
	rows := make([]columnDeclaredRow, totalRows)
	for i := 0; i < totalRows; i++ {
		// Scramble timestamps so SortKey(time_us) reorders rows across granules.
		scrambled := (i*7919 + 104729) % totalRows
		hour := i % numHours
		ts := baseTimeUS + int64(hour)*columnPhysicalQueryHourUS + int64(scrambled)
		kind := "commit"
		if i%5 == 0 {
			kind = "identity"
		}
		op := "create"
		if i%3 == 0 {
			op = "delete"
		}
		if i == 17 {
			op = "once"
		}
		groupIdx := i % numGroups
		coll := fmt.Sprintf("app.bsky.col%02d", groupIdx)
		did := fmt.Sprintf("did:plc:user%02d", groupIdx)
		deleted := withDeleted && i%1009 == 0 && i != 17
		rows[i] = columnDeclaredRow{
			ID:      []byte(fmt.Sprintf("row_%06d", i)),
			Deleted: deleted,
			Values: []columnDeclaredValue{
				{Type: "int64", Present: true, Int64: ts},
				{Type: "string", Present: true, String: kind},
				{Type: "string", Present: true, String: op},
				{Type: "string", Present: true, String: coll},
				{Type: "string", Present: true, String: did},
			},
		}
	}
	return rows
}

func tcamMerge7099AssertStrictlySorted(t *testing.T, name string, entries []columnAggregateMetadataEntry) {
	t.Helper()
	for i := 1; i < len(entries); i++ {
		prev, cur := entries[i-1], entries[i]
		if prev.Group > cur.Group || (prev.Group == cur.Group && prev.Hour >= cur.Hour) {
			t.Fatalf("%s entries not strictly sorted/deduplicated at %d: prev=%+v cur=%+v", name, i, prev, cur)
		}
	}
}

func tcamMerge7099AssertAssetsBitEqual(t *testing.T, label string, got, want []columnAggregateMetadataAsset) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s assets mismatch\ngot:  %+v\nwant: %+v", label, got, want)
	}
	for idx := range got {
		gotRaw, err := encodeColumnAggregateMetadataAsset(got[idx])
		if err != nil {
			t.Fatalf("%s encode got[%d]: %v", label, idx, err)
		}
		wantRaw, err := encodeColumnAggregateMetadataAsset(want[idx])
		if err != nil {
			t.Fatalf("%s encode want[%d]: %v", label, idx, err)
		}
		if !bytes.Equal(gotRaw, wantRaw) {
			t.Fatalf("%s encoded TCAM bytes mismatch at asset[%d] (%s)", label, idx, got[idx].AggregateName)
		}
	}
}

func TestColumnAggregateMetadataPerPartMergeDeduplicatesGranules(t *testing.T) {
	granuleSize := typedColumnDefaultRowsPerGranule()
	const (
		granules  = 4
		numGroups = 16
		numHours  = 6
	)
	totalRows := granules * granuleSize
	cfgPtr := typedColumnSortKeyConfig1948([]ColumnSortKey{{Column: "time_us"}})
	cfgPtr.SchemaHash = 7099
	cfgPtr.AssetManager = &ColumnAssetManagerConfig{Namespace: "events/column-assets"}
	cfgPtr.AggregateMetadata = tcamMerge7099Aggregates()
	cfg := *cfgPtr
	rows := tcamMerge7099DeclaredRows(totalRows, numGroups, numHours, false)

	for _, agg := range cfg.AggregateMetadata {
		if !columnAggregateMetadataUsesTypedColumnGranules(cfg, agg) {
			t.Fatalf("aggregate %s did not select typed-column granule path", agg.Name)
		}
	}

	typedPart, err := buildTypedColumnPartImageForDeclaredRowsWithResult(cfg, 1, typedColumnPartAssetPartID, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnPartImageForDeclaredRowsWithResult: %v", err)
	}
	if len(typedPart.TypedGranuleRowOrder) != totalRows {
		t.Fatalf("typed granule row order len=%d want %d", len(typedPart.TypedGranuleRowOrder), totalRows)
	}

	// Build via all 5 paths:
	// 1) sequential single-spec fallback
	seqSingle, err := buildColumnAggregateMetadataAssetsSequential(cfg, rows, cfg.AggregateMetadata, "events", cfg.AssetManager.Namespace, 1, typedColumnPartAssetPartID, 1)
	if err != nil {
		t.Fatalf("buildColumnAggregateMetadataAssetsSequential: %v", err)
	}

	// 2) sequential multi-spec & 3) sequential row-order (GOMAXPROCS=1)
	prevProcs := runtime.GOMAXPROCS(1)
	seqMulti, err := buildColumnAggregateMetadataAssets(cfg, rows, cfg.AggregateMetadata, "events", cfg.AssetManager.Namespace, 1, typedColumnPartAssetPartID, 1)
	if err != nil {
		runtime.GOMAXPROCS(prevProcs)
		t.Fatalf("buildColumnAggregateMetadataAssets (GOMAXPROCS=1): %v", err)
	}
	seqOrder, err := buildColumnAggregateMetadataAssetsWithOptions(cfg, rows, cfg.AggregateMetadata, "events", cfg.AssetManager.Namespace, 1, typedColumnPartAssetPartID, 1, columnAggregateMetadataAssetBuildOptions{
		TypedGranuleRowOrder: typedPart.TypedGranuleRowOrder,
	})
	runtime.GOMAXPROCS(prevProcs)
	if err != nil {
		t.Fatalf("buildColumnAggregateMetadataAssetsWithOptions (GOMAXPROCS=1): %v", err)
	}

	// 4) parallel multi-spec & 5) parallel row-order (GOMAXPROCS=4)
	prevProcs = runtime.GOMAXPROCS(4)
	parMulti, err := buildColumnAggregateMetadataAssets(cfg, rows, cfg.AggregateMetadata, "events", cfg.AssetManager.Namespace, 1, typedColumnPartAssetPartID, 1)
	if err != nil {
		runtime.GOMAXPROCS(prevProcs)
		t.Fatalf("buildColumnAggregateMetadataAssets (GOMAXPROCS=4): %v", err)
	}
	parOrder, err := buildColumnAggregateMetadataAssetsWithOptions(cfg, rows, cfg.AggregateMetadata, "events", cfg.AssetManager.Namespace, 1, typedColumnPartAssetPartID, 1, columnAggregateMetadataAssetBuildOptions{
		TypedGranuleRowOrder: typedPart.TypedGranuleRowOrder,
	})
	runtime.GOMAXPROCS(prevProcs)
	if err != nil {
		t.Fatalf("buildColumnAggregateMetadataAssetsWithOptions (GOMAXPROCS=4): %v", err)
	}

	// Verify bit-for-bit parity across all 5 builder paths.
	tcamMerge7099AssertAssetsBitEqual(t, "seqMulti vs seqSingle", seqMulti, seqSingle)
	tcamMerge7099AssertAssetsBitEqual(t, "seqOrder vs seqSingle", seqOrder, seqSingle)
	tcamMerge7099AssertAssetsBitEqual(t, "parMulti vs seqSingle", parMulti, seqSingle)
	tcamMerge7099AssertAssetsBitEqual(t, "parOrder vs seqSingle", parOrder, seqSingle)

	// Verify exact deduplicated entry counts, strict ordering, and single-pass ground truth.
	for idx, agg := range cfg.AggregateMetadata {
		asset := parOrder[idx]
		tcamMerge7099AssertStrictlySorted(t, agg.Name, asset.Entries)

		spec, ok, err := newColumnAggregateMetadataBuildSpec(cfg, agg)
		if err != nil || !ok {
			t.Fatalf("newColumnAggregateMetadataBuildSpec(%s) ok=%v err=%v", agg.Name, ok, err)
		}
		// Build single-chunk ground truth using rowsPerMetadataEntrySet = len(rows).
		wantEntries, err := buildColumnAggregateMetadataEntriesForSpec(spec, rows, len(rows))
		if err != nil {
			t.Fatalf("single-chunk ground truth(%s): %v", agg.Name, err)
		}
		if !reflect.DeepEqual(asset.Entries, wantEntries) {
			t.Fatalf("%s entries mismatch vs single-chunk ground truth: got len=%d want len=%d", agg.Name, len(asset.Entries), len(wantEntries))
		}

		switch agg.Name {
		case "collection_count", "did_min_time", "did_max_time", "commit_create_count", "commit_create_min_time":
			if got := len(asset.Entries); got != numGroups {
				t.Fatalf("%s entry count=%d want %d (deduplicated across %d granules)", agg.Name, got, numGroups, granules)
			}
		case "collection_hour_count":
			// gcd(numGroups=16, numHours=6) = 2 -> lcm = 48 unique (group, hour) pairs.
			wantPairs := 48
			if got := len(asset.Entries); got != wantPairs {
				t.Fatalf("%s entry count=%d want %d unique (group, hour) pairs", agg.Name, got, wantPairs)
			}
		case "zero_match_count":
			if asset.Entries != nil {
				t.Fatalf("%s entries=%+v want nil", agg.Name, asset.Entries)
			}
		case "single_granule_count":
			if got := len(asset.Entries); got != 1 || asset.Entries[0].Count != 1 {
				t.Fatalf("%s entries=%+v want 1 entry with count=1", agg.Name, asset.Entries)
			}
		}
	}

	// Verify deleted rows are skipped consistently across sequential & parallel multi-granule builds.
	t.Run("deleted_rows_multi_granule_parity", func(t *testing.T) {
		delRows := tcamMerge7099DeclaredRows(totalRows, numGroups, numHours, true)
		delSeq, err := buildColumnAggregateMetadataAssetsSequential(cfg, delRows, cfg.AggregateMetadata, "events", cfg.AssetManager.Namespace, 1, typedColumnPartAssetPartID, 1)
		if err != nil {
			t.Fatalf("sequential with deleted rows: %v", err)
		}
		prev := runtime.GOMAXPROCS(4)
		delPar, err := buildColumnAggregateMetadataAssets(cfg, delRows, cfg.AggregateMetadata, "events", cfg.AssetManager.Namespace, 1, typedColumnPartAssetPartID, 1)
		runtime.GOMAXPROCS(prev)
		if err != nil {
			t.Fatalf("parallel with deleted rows: %v", err)
		}
		tcamMerge7099AssertAssetsBitEqual(t, "deleted par vs seq", delPar, delSeq)
		if got := len(delPar[0].Entries); got != numGroups {
			t.Fatalf("deleted collection_count entries=%d want %d", got, numGroups)
		}
	})

	// End-to-end persisted query parity on 2 multi-granule typed-column parts
	// (2 parts x 16,384 rows = 32,768 rows / 4 granules total), exercising both
	// per-part deduplication and RunColumnPhysicalQueryParallel (>1 asset ref).
	t.Run("persisted_query_parity", func(t *testing.T) {
		d := openTypedColumnInt64ScanDB(t)
		defer func() { _ = d.Close() }()

		persistedCfg := typedColumnSortKeyConfig1948([]ColumnSortKey{{Column: "time_us"}})
		persistedCfg.SchemaHash = 7099
		persistedCfg.AssetManager = &ColumnAssetManagerConfig{Namespace: "events/column-assets"}
		persistedCfg.AggregateMetadata = tcamMerge7099Aggregates()
		col := createAggregateMetadataCollection1786(t, d, persistedCfg)

		const (
			baseTimeUS = int64(1_730_000_000_000_000)
			numParts   = 2
		)
		rowsPerPart := totalRows / numParts
		for partIdx := 0; partIdx < numParts; partIdx++ {
			ids := make([][]byte, rowsPerPart)
			docs := make([][]byte, rowsPerPart)
			for localIdx := 0; localIdx < rowsPerPart; localIdx++ {
				i := partIdx*rowsPerPart + localIdx
				scrambled := (i*7919 + 104729) % totalRows
				hour := i % numHours
				ts := baseTimeUS + int64(hour)*columnPhysicalQueryHourUS + int64(scrambled)
				kind := "commit"
				if i%5 == 0 {
					kind = "identity"
				}
				op := "create"
				if i%3 == 0 {
					op = "delete"
				}
				if i == 17 {
					op = "once"
				}
				groupIdx := i % numGroups
				ids[localIdx] = []byte(fmt.Sprintf("evt_%06d", i))
				docs[localIdx] = []byte(fmt.Sprintf(`{"time_us":%d,"kind":"%s","operation":"%s","collection":"app.bsky.col%02d","did":"did:plc:user%02d"}`, ts, kind, op, groupIdx, groupIdx))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch(part=%d, %d rows): %v", partIdx, rowsPerPart, err)
			}
		}

		queries := []struct {
			name        string
			full        ColumnPhysicalQueryRequest
			meta        ColumnPhysicalQueryRequest
			wantEntries int
		}{
			{
				name:        "group_count",
				full:        ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupCount, GroupColumn: "collection"},
				meta:        ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupCount, GroupColumn: "collection", AggregateMetadataName: "collection_count"},
				wantEntries: numParts * numGroups,
			},
			{
				name:        "group_hour_count",
				full:        ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupHourCount, GroupColumn: "collection", ValueColumn: "time_us"},
				meta:        ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupHourCount, GroupColumn: "collection", ValueColumn: "time_us", AggregateMetadataName: "collection_hour_count"},
				wantEntries: numParts * 48,
			},
			{
				name:        "group_min",
				full:        ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupMinInt64, GroupColumn: "did", ValueColumn: "time_us"},
				meta:        ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupMinInt64, GroupColumn: "did", ValueColumn: "time_us", AggregateMetadataName: "did_min_time"},
				wantEntries: numParts * numGroups,
			},
			{
				name:        "group_max",
				full:        ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupMaxInt64, GroupColumn: "did", ValueColumn: "time_us"},
				meta:        ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupMaxInt64, GroupColumn: "did", ValueColumn: "time_us", AggregateMetadataName: "did_max_time"},
				wantEntries: numParts * numGroups,
			},
			{
				name:        "group_span",
				full:        ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupInt64Span, GroupColumn: "did", ValueColumn: "time_us"},
				meta:        ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupInt64Span, GroupColumn: "did", ValueColumn: "time_us", AggregateMetadataName: "did_min_time"},
				wantEntries: numParts * numGroups,
			},
			{
				name: "predicate_count",
				full: ColumnPhysicalQueryRequest{
					Kind:        ColumnPhysicalQueryGroupCount,
					GroupColumn: "collection",
					Predicates: []ColumnPhysicalQueryPredicate{
						{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
						{Column: "operation", Kind: ColumnPhysicalQueryPredicateEqual, Value: "create"},
					},
				},
				meta: ColumnPhysicalQueryRequest{
					Kind:                  ColumnPhysicalQueryGroupCount,
					GroupColumn:           "collection",
					AggregateMetadataName: "commit_create_count",
					Predicates: []ColumnPhysicalQueryPredicate{
						{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
						{Column: "operation", Kind: ColumnPhysicalQueryPredicateEqual, Value: "create"},
					},
				},
				wantEntries: numParts * numGroups,
			},
			{
				name: "predicate_min",
				full: ColumnPhysicalQueryRequest{
					Kind:        ColumnPhysicalQueryGroupMinInt64,
					GroupColumn: "did",
					ValueColumn: "time_us",
					Predicates: []ColumnPhysicalQueryPredicate{
						{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
						{Column: "operation", Kind: ColumnPhysicalQueryPredicateEqual, Value: "create"},
					},
				},
				meta: ColumnPhysicalQueryRequest{
					Kind:                  ColumnPhysicalQueryGroupMinInt64,
					GroupColumn:           "did",
					ValueColumn:           "time_us",
					AggregateMetadataName: "commit_create_min_time",
					Predicates: []ColumnPhysicalQueryPredicate{
						{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
						{Column: "operation", Kind: ColumnPhysicalQueryPredicateEqual, Value: "create"},
					},
				},
				wantEntries: numParts * numGroups,
			},
		}

		for _, tc := range queries {
			t.Run(tc.name, func(t *testing.T) {
				fullRes, err := col.RunColumnPhysicalQuery(tc.full)
				if err != nil {
					t.Fatalf("full scan %s: %v", tc.name, err)
				}
				directRes, err := col.RunColumnPhysicalQuery(tc.meta)
				if err != nil {
					t.Fatalf("RunColumnPhysicalQuery %s: %v", tc.name, err)
				}
				if directRes.Diagnostics.StorageSource != ColumnPhysicalQueryStorageSourceAggregateMetadata {
					t.Fatalf("%s did not use aggregate metadata: %+v", tc.name, directRes.Diagnostics)
				}
				if directRes.Diagnostics.MetadataEntries != tc.wantEntries {
					t.Fatalf("%s metadata entries=%d want %d (merged per part)", tc.name, directRes.Diagnostics.MetadataEntries, tc.wantEntries)
				}
				if !reflect.DeepEqual(directRes.Groups, fullRes.Groups) {
					t.Fatalf("%s direct metadata groups mismatch vs full scan", tc.name)
				}

				parRes, err := col.RunColumnPhysicalQueryParallel(tc.meta, 4)
				if err != nil {
					t.Fatalf("RunColumnPhysicalQueryParallel %s: %v", tc.name, err)
				}
				if !reflect.DeepEqual(parRes.Groups, fullRes.Groups) {
					t.Fatalf("%s parallel metadata groups mismatch vs full scan", tc.name)
				}

				runner, err := col.PrepareColumnPhysicalQuery(tc.meta)
				if err != nil {
					t.Fatalf("PrepareColumnPhysicalQuery %s: %v", tc.name, err)
				}
				defer func() { _ = runner.Close() }()
				for run := 0; run < 2; run++ {
					prepRes, err := runner.Run()
					if err != nil {
						t.Fatalf("prepared runner %s run %d: %v", tc.name, run, err)
					}
					if prepRes.Diagnostics.MetadataEntries != tc.wantEntries {
						t.Fatalf("%s prepared run %d metadata entries=%d want %d", tc.name, run, prepRes.Diagnostics.MetadataEntries, tc.wantEntries)
					}
					if !reflect.DeepEqual(prepRes.Groups, fullRes.Groups) {
						t.Fatalf("%s prepared run %d groups mismatch vs full scan", tc.name, run)
					}
				}
			})
		}
	})
}

func TestColumnAggregateMetadataMergeEntrySlicesEdgeCases7099(t *testing.T) {
	// 0 chunks & all empty chunks -> nil.
	if got, err := mergeColumnAggregateMetadataEntrySlices(nil); err != nil || got != nil {
		t.Fatalf("merge nil chunks = (%+v, %v), want (nil, nil)", got, err)
	}
	if got, err := mergeColumnAggregateMetadataEntrySlices([][]columnAggregateMetadataEntry{nil, {}, nil}); err != nil || got != nil {
		t.Fatalf("merge empty chunks = (%+v, %v), want (nil, nil)", got, err)
	}

	// 1 non-empty chunk among empty chunks -> zero-alloc direct return.
	single := []columnAggregateMetadataEntry{
		{Group: "a", Hour: 1, Count: 5, Min: -10, Max: 10},
		{Group: "b", Hour: 2, Count: 3, Min: 0, Max: 7},
	}
	gotSingle, err := mergeColumnAggregateMetadataEntrySlices([][]columnAggregateMetadataEntry{nil, single, {}})
	if err != nil {
		t.Fatalf("merge single chunk err: %v", err)
	}
	if !reflect.DeepEqual(gotSingle, single) || &gotSingle[0] != &single[0] {
		t.Fatalf("single non-empty chunk did not return input slice directly")
	}

	// Odd/even chunk counts (2, 3, 5, 8) with extreme int64 bounds, empty group, and multi-hour keys.
	baseChunks := [][]columnAggregateMetadataEntry{
		{
			{Group: "", Hour: 0, Count: 2, Min: -5, Max: 5},
			{Group: "a", Hour: 0, Count: 1, Min: math.MaxInt64, Max: math.MaxInt64},
			{Group: "a", Hour: 23, Count: 4, Min: -100, Max: -10},
		},
		{
			{Group: "a", Hour: 0, Count: 3, Min: math.MinInt64, Max: 0},
			{Group: "b", Hour: 12, Count: 7, Min: 10, Max: 20},
		},
		{
			{Group: "", Hour: 0, Count: 1, Min: -50, Max: 50},
			{Group: "c", Hour: 5, Count: 2, Min: 1, Max: 9},
		},
		{
			{Group: "a", Hour: 23, Count: 6, Min: -200, Max: 300},
			{Group: "d", Hour: 1, Count: 1, Min: 42, Max: 42},
		},
		{
			{Group: "b", Hour: 12, Count: 3, Min: -1, Max: 100},
			{Group: "e", Hour: 0, Count: 5, Min: 0, Max: 0},
		},
	}
	// Snapshot original chunks to verify merge never mutates caller slices.
	snapshot := make([][]columnAggregateMetadataEntry, len(baseChunks))
	for i, c := range baseChunks {
		snapshot[i] = append([]columnAggregateMetadataEntry(nil), c...)
	}

	got5, err := mergeColumnAggregateMetadataEntrySlices(baseChunks)
	if err != nil {
		t.Fatalf("merge 5 chunks err: %v", err)
	}
	want5 := []columnAggregateMetadataEntry{
		{Group: "", Hour: 0, Count: 3, Min: -50, Max: 50},
		{Group: "a", Hour: 0, Count: 4, Min: math.MinInt64, Max: math.MaxInt64},
		{Group: "a", Hour: 23, Count: 10, Min: -200, Max: 300},
		{Group: "b", Hour: 12, Count: 10, Min: -1, Max: 100},
		{Group: "c", Hour: 5, Count: 2, Min: 1, Max: 9},
		{Group: "d", Hour: 1, Count: 1, Min: 42, Max: 42},
		{Group: "e", Hour: 0, Count: 5, Min: 0, Max: 0},
	}
	if !reflect.DeepEqual(got5, want5) {
		t.Fatalf("merge 5 chunks mismatch\ngot:  %+v\nwant: %+v", got5, want5)
	}
	if !reflect.DeepEqual(baseChunks, snapshot) {
		t.Fatalf("merge mutated input chunks")
	}

	// Overflow check against maxCollectionInt.
	overflowChunks := [][]columnAggregateMetadataEntry{
		{{Group: "g", Hour: 0, Count: maxCollectionInt, Min: 1, Max: 1}},
		{{Group: "g", Hour: 0, Count: 1, Min: 2, Max: 2}},
	}
	if _, err := mergeColumnAggregateMetadataEntrySlices(overflowChunks); err == nil || !strings.Contains(err.Error(), "overflows") {
		t.Fatalf("overflow merge err=%v want overflow error", err)
	}

	// Negative count check.
	negChunks := [][]columnAggregateMetadataEntry{
		{{Group: "g", Hour: 0, Count: -1, Min: 1, Max: 1}},
		{{Group: "g", Hour: 0, Count: 1, Min: 2, Max: 2}},
	}
	if _, err := mergeColumnAggregateMetadataEntrySlices(negChunks); err == nil {
		t.Fatalf("negative count merge unexpectedly succeeded")
	}
}

func BenchmarkColumnAggregateMetadataPerPartMerge(b *testing.B) {
	const (
		granules  = 8
		numGroups = 45
		numHours  = 12
	)
	totalRows := granules * typedColumnDefaultRowsPerGranule() // 65,536 rows across 8 granules
	cfg := *typedColumnSortKeyConfig1948(nil)
	cfg.SchemaHash = 7099
	cfg.AssetManager = &ColumnAssetManagerConfig{Namespace: "events/column-assets"}
	cfg.AggregateMetadata = []ColumnAggregateMetadata{
		{
			Name:        "collection_count",
			GroupColumn: "collection",
			Kind:        ColumnAggregateCount,
		},
	}

	b.Run("build_and_encode_65536rows_45groups", func(b *testing.B) {
		rows := tcamMerge7099DeclaredRows(totalRows, numGroups, numHours, false)
		preview, err := buildColumnAggregateMetadataAssets(cfg, rows, cfg.AggregateMetadata, "events", cfg.AssetManager.Namespace, 1, typedColumnPartAssetPartID, 1)
		if err != nil {
			b.Fatalf("preview build: %v", err)
		}
		previewRaw, err := encodeColumnAggregateMetadataAsset(preview[0])
		if err != nil {
			b.Fatalf("preview encode: %v", err)
		}
		entryCount := len(preview[0].Entries)
		encodedBytes := len(previewRaw)

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			assets, err := buildColumnAggregateMetadataAssets(cfg, rows, cfg.AggregateMetadata, "events", cfg.AssetManager.Namespace, 1, typedColumnPartAssetPartID, 1)
			if err != nil {
				b.Fatalf("buildColumnAggregateMetadataAssets: %v", err)
			}
			raw, err := encodeColumnAggregateMetadataAsset(assets[0])
			if err != nil {
				b.Fatalf("encodeColumnAggregateMetadataAsset: %v", err)
			}
			encodedBytes = len(raw)
			entryCount = len(assets[0].Entries)
		}
		b.ReportMetric(float64(encodedBytes), "tcam_bytes/part")
		b.ReportMetric(float64(entryCount), "tcam_entries/part")
	})

	const parts = 4
	d := openTypedColumnInt64ScanDB(b)
	defer func() { _ = d.Close() }()
	col := createAggregateMetadataCollection1786(b, d, &cfg)

	const baseTimeUS = int64(1_730_000_000_000_000)
	rowSeq := 0
	for p := 0; p < parts; p++ {
		ids := make([][]byte, totalRows)
		docs := make([][]byte, totalRows)
		for i := 0; i < totalRows; i++ {
			groupIdx := rowSeq % numGroups
			ts := baseTimeUS + int64(rowSeq%numHours)*columnPhysicalQueryHourUS + int64(rowSeq)
			ids[i] = []byte(fmt.Sprintf("evt_%07d", rowSeq))
			docs[i] = []byte(fmt.Sprintf(`{"time_us":%d,"kind":"commit","operation":"create","collection":"app.bsky.col%02d","did":"did:plc:user%02d"}`, ts, groupIdx, groupIdx))
			rowSeq++
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch(part=%d): %v", p, err)
		}
	}

	req := ColumnPhysicalQueryRequest{
		Kind:                     ColumnPhysicalQueryGroupCount,
		GroupColumn:              "collection",
		AggregateMetadataName:    "collection_count",
		ColumnAssetReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
	}

	b.Run("query_oneshot_4parts_65536rows_45groups", func(b *testing.B) {
		preview, err := col.RunColumnPhysicalQuery(req)
		if err != nil {
			b.Fatalf("preview query: %v", err)
		}
		var last ColumnPhysicalQueryDiagnostics
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := col.RunColumnPhysicalQuery(req)
			if err != nil {
				b.Fatalf("RunColumnPhysicalQuery: %v", err)
			}
			last = res.Diagnostics
		}
		b.ReportMetric(float64(last.DecodedMetadataBytes)/float64(parts), "tcam_bytes/part")
		b.ReportMetric(float64(last.MetadataEntries)/float64(parts), "tcam_entries/part")
		b.ReportMetric(float64(last.MetadataEntries), "tcam_entries/op")
		b.ReportMetric(float64(last.DecodedMetadataBytes), "metadata_decoded_bytes/op")
		_ = preview
	})

	b.Run("query_prepared_4parts_65536rows_45groups", func(b *testing.B) {
		runner, err := col.PrepareColumnPhysicalQuery(req)
		if err != nil {
			b.Fatalf("PrepareColumnPhysicalQuery: %v", err)
		}
		defer func() { _ = runner.Close() }()
		if _, err := runner.Run(); err != nil {
			b.Fatalf("preview prepared query: %v", err)
		}
		var last ColumnPhysicalQueryDiagnostics
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := runner.Run()
			if err != nil {
				b.Fatalf("runner.Run: %v", err)
			}
			last = res.Diagnostics
		}
		b.ReportMetric(float64(last.DecodedMetadataBytes)/float64(parts), "tcam_bytes/part")
		b.ReportMetric(float64(last.MetadataEntries)/float64(parts), "tcam_entries/part")
		b.ReportMetric(float64(last.MetadataEntries), "tcam_entries/op")
		b.ReportMetric(float64(last.DecodedMetadataBytes), "metadata_decoded_bytes/op")
	})
}
