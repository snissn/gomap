package collections

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

func TestEngineHybridInsertRowBatchColumnarExecution(t *testing.T) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		t.Skip("query-ready generation file open requires read-only mmap support")
	}

	makeOpts := func(t *testing.T, owner TypedStorageFieldOwner, profileSupport ColumnStoreProfileSupport) CollectionOptions {
		t.Helper()
		opts, err := NewHybridCollectionOptions(EnginePresetConfig{
			DocumentFormat: DocumentFormatTemplateV1,
			RowSchema: &RowSchema{
				Columns: []RowColumnDef{
					{Name: "id", Type: RowColInt64, Nullable: false, PrimaryKey: true},
					{Name: "kind", Type: RowColString, Nullable: false},
					{Name: "bucket", Type: RowColInt64, Nullable: false},
					{Name: "amount", Type: RowColInt64, Nullable: false},
				},
			},
			Columns: []ColumnStoreColumn{
				{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: owner, Dictionary: true},
				{Name: "bucket", Path: "bucket", ValueType: ColumnStoreValueInt64, Owner: owner},
				{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: owner},
			},
			ProfileSupport: profileSupport,
		})
		if err != nil {
			t.Fatalf("NewHybridCollectionOptions: %v", err)
		}
		return opts
	}

	runCase := func(t *testing.T, mgr *CollectionManager, opts CollectionOptions, wantSource ColumnPhysicalQueryStorageSource) {
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "events_hybrid", Options: opts}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("events_hybrid")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		kinds := []string{"click", "view", "purchase", "signup"}
		wantCount := map[string]int{}
		wantSum := map[string]int64{}
		wantMax := map[string]int64{}
		for batch := 0; batch < 2; batch++ {
			ids := make([][]byte, 200)
			rows := make([][]RowValue, 200)
			for i := 0; i < 200; i++ {
				idNum := int64(batch*200 + i)
				k := kinds[i%len(kinds)]
				amt := (idNum % 50) - 20 // includes negative, zero, positive values
				ids[i] = []byte(fmt.Sprintf("ev-%06d", idNum))
				rows[i] = []RowValue{
					RowInt64(idNum),
					RowString(k),
					RowInt64(idNum % 16),
					RowInt64(amt),
				}
				wantCount[k]++
				wantSum[k] += amt
				if prev, ok := wantMax[k]; !ok || amt > prev {
					wantMax[k] = amt
				}
			}
			if _, err := col.InsertRowBatch(ids, rows); err != nil {
				t.Fatalf("InsertRowBatch[%d]: %v", batch, err)
			}
		}

		// Verify point read preserves RetainedPayload=Full.
		gotRow, found, err := col.GetRow([]byte("ev-000042"), nil)
		if err != nil || !found {
			t.Fatalf("GetRow ev-000042: found=%v err=%v", found, err)
		}
		if gotRow[0].Int64 != 42 || gotRow[1].String != kinds[42%len(kinds)] || gotRow[3].Int64 != (42%50)-20 {
			t.Fatalf("GetRow ev-000042 = %+v, unexpected values", gotRow)
		}

		ctx := context.Background()
		for _, tc := range []struct {
			name string
			req  ColumnPhysicalQueryRequest
		}{
			{"group_count", ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupCount, GroupColumn: "kind"}},
			{"group_max", ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupMaxInt64, GroupColumn: "kind", ValueColumn: "amount"}},
			{"group_sum", ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupSumInt64, GroupColumn: "kind", ValueColumn: "amount"}},
		} {
			res, err := col.RunColumnAnalyticalQuery(ctx, tc.req)
			if err != nil {
				t.Fatalf("RunColumnAnalyticalQuery(%s): %v", tc.name, err)
			}
			if res.Diagnostics.StorageSource == ColumnPhysicalQueryStorageSourceRowScan {
				t.Fatalf("%s: EngineHybrid fell back to row_scan", tc.name)
			}
			if res.Diagnostics.StorageSource != wantSource {
				t.Fatalf("%s: StorageSource=%q, want %q", tc.name, res.Diagnostics.StorageSource, wantSource)
			}
			for _, g := range res.Groups {
				switch tc.req.Kind {
				case ColumnPhysicalQueryGroupCount:
					if g.Count != wantCount[g.Key] {
						t.Fatalf("count[%s]=%d want %d", g.Key, g.Count, wantCount[g.Key])
					}
				case ColumnPhysicalQueryGroupMaxInt64:
					if g.Int64 != wantMax[g.Key] {
						t.Fatalf("max[%s]=%d want %d", g.Key, g.Int64, wantMax[g.Key])
					}
				case ColumnPhysicalQueryGroupSumInt64:
					if g.Int64 != wantSum[g.Key] {
						t.Fatalf("sum[%s]=%d want %d", g.Key, g.Int64, wantSum[g.Key])
					}
				}
			}
		}

		// Verify post-mutation (PatchRow + Delete) parity.
		// ev-000000 has kind="click", amount=-20 -> patch amount to +100.
		if _, _, err := col.PatchRow([]byte("ev-000000"), []RowFieldPatch{{Column: "amount", Value: RowInt64(100)}}); err != nil {
			t.Fatalf("PatchRow: %v", err)
		}
		wantSum["click"] += 120
		// ev-000001 has kind="view", amount=-19 -> delete.
		if err := col.Delete([]byte("ev-000001")); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		wantSum["view"] -= -19
		wantCount["view"]--

		resSum, err := col.RunColumnAnalyticalQuery(ctx, ColumnPhysicalQueryRequest{
			Kind:        ColumnPhysicalQueryGroupSumInt64,
			GroupColumn: "kind",
			ValueColumn: "amount",
		})
		if err != nil {
			t.Fatalf("RunColumnAnalyticalQuery(post-mutation sum): %v", err)
		}
		for _, g := range resSum.Groups {
			if g.Int64 != wantSum[g.Key] {
				t.Fatalf("post-mutation sum[%s]=%d want %d", g.Key, g.Int64, wantSum[g.Key])
			}
		}
	}

	t.Run("default_owner_row_asset_like_fdw", func(t *testing.T) {
		_, mgr := openRowSchemaTestDB(t)
		runCase(t, mgr, makeOpts(t, "", ""), ColumnPhysicalQueryStorageSourceCompatibilityDictionaryCodeInt64Asset)
	})

	t.Run("explicit_column_part_owner_qrbg", func(t *testing.T) {
		_, mgr := openRowSchemaTestDB(t)
		runCase(t, mgr, makeOpts(t, TypedStorageOwnerColumnPart, ""), ColumnPhysicalQueryStorageSourceQueryReadyBaseDelta)
	})

	t.Run("default_owner_command_wal", func(t *testing.T) {
		dir := t.TempDir()
		if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
			t.Fatalf("SaveFormatConfig: %v", err)
		}
		d, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
		if err != nil {
			t.Fatalf("Open DB: %v", err)
		}
		mgr := NewCollectionManager(d)
		t.Cleanup(func() {
			_ = mgr.Close()
			_ = d.Close()
		})
		runCase(t, mgr, makeOpts(t, "", ColumnStoreProfileDurableOnly), ColumnPhysicalQueryStorageSourceCompatibilityDictionaryCodeInt64Asset)
	})
}

func TestColumnPhysicalQueryGroupSumInt64ParityAndOverflow(t *testing.T) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		t.Skip("query-ready generation file open requires read-only mmap support")
	}

	type mode struct {
		name       string
		useSidecar bool
		owner      TypedStorageFieldOwner
	}
	modes := []mode{
		{name: "row_fallback", useSidecar: false},
		{name: "row_asset_sidecar", useSidecar: true, owner: ""},
		{name: "qrbg_column_part", useSidecar: true, owner: TypedStorageOwnerColumnPart},
	}

	var baseline []ColumnPhysicalQueryGroup
	var baselineTopK []ColumnPhysicalQueryGroup
	var baselinePred []ColumnPhysicalQueryGroup

	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			_, mgr := openRowSchemaTestDB(t)
			var opts CollectionOptions
			if m.useSidecar {
				var err error
				opts, err = NewHybridCollectionOptions(EnginePresetConfig{
					DocumentFormat: DocumentFormatTemplateV1,
					RowSchema: &RowSchema{
						Columns: []RowColumnDef{
							{Name: "kind", Type: RowColString, Nullable: false},
							{Name: "region", Type: RowColString, Nullable: false},
							{Name: "amount", Type: RowColInt64, Nullable: false},
						},
					},
					Columns: []ColumnStoreColumn{
						{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: m.owner, Dictionary: true},
						{Name: "region", Path: "region", ValueType: ColumnStoreValueString, Owner: m.owner, Dictionary: true},
						{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: m.owner},
					},
				})
				if err != nil {
					t.Fatalf("NewHybridCollectionOptions: %v", err)
				}
			} else {
				var err error
				opts, err = CollectionOptionsForEngine(EngineRow, EnginePresetConfig{
					DocumentFormat: DocumentFormatTemplateV1,
					RowSchema: &RowSchema{
						Columns: []RowColumnDef{
							{Name: "kind", Type: RowColString, Nullable: false},
							{Name: "region", Type: RowColString, Nullable: false},
							{Name: "amount", Type: RowColInt64, Nullable: false},
						},
					},
				})
				if err != nil {
					t.Fatalf("NewRowCollectionOptions: %v", err)
				}
			}
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "sums", Options: opts}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("sums")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			ids := [][]byte{[]byte("1"), []byte("2"), []byte("3"), []byte("4"), []byte("5"), []byte("6")}
			rows := [][]RowValue{
				{RowString("a"), RowString("us"), RowInt64(10)},
				{RowString("a"), RowString("eu"), RowInt64(-25)},
				{RowString("b"), RowString("us"), RowInt64(100)},
				{RowString("b"), RowString("us"), RowInt64(50)},
				{RowString("c"), RowString("eu"), RowInt64(0)},
				{RowString("d"), RowString("us"), RowInt64(-7)},
			}
			if _, err := col.InsertRowBatch(ids, rows); err != nil {
				t.Fatalf("InsertRowBatch: %v", err)
			}
			ctx := context.Background()

			res, err := col.RunColumnAnalyticalQuery(ctx, ColumnPhysicalQueryRequest{
				Kind:        ColumnPhysicalQueryGroupSumInt64,
				GroupColumn: "kind",
				ValueColumn: "amount",
			})
			if err != nil {
				t.Fatalf("GroupSumInt64: %v", err)
			}
			if baseline == nil {
				baseline = res.Groups
			} else if !reflect.DeepEqual(res.Groups, baseline) {
				t.Fatalf("groups=%v, want %v", res.Groups, baseline)
			}

			resTopK, err := col.RunColumnAnalyticalQuery(ctx, ColumnPhysicalQueryRequest{
				Kind:        ColumnPhysicalQueryGroupSumInt64,
				GroupColumn: "kind",
				ValueColumn: "amount",
				TopK:        2,
				TopKOrder:   ColumnPhysicalQueryTopKInt64Desc,
			})
			if err != nil {
				t.Fatalf("GroupSumInt64 TopK: %v", err)
			}
			if baselineTopK == nil {
				baselineTopK = resTopK.Groups
			} else if !reflect.DeepEqual(resTopK.Groups, baselineTopK) {
				t.Fatalf("topK=%v, want %v", resTopK.Groups, baselineTopK)
			}

			resPred, err := col.RunColumnAnalyticalQuery(ctx, ColumnPhysicalQueryRequest{
				Kind:        ColumnPhysicalQueryGroupSumInt64,
				GroupColumn: "kind",
				ValueColumn: "amount",
				Predicates: []ColumnPhysicalQueryPredicate{
					{Column: "region", Kind: ColumnPhysicalQueryPredicateEqual, Value: "us"},
				},
			})
			if err != nil {
				t.Fatalf("GroupSumInt64 pred: %v", err)
			}
			if baselinePred == nil {
				baselinePred = resPred.Groups
			} else if !reflect.DeepEqual(resPred.Groups, baselinePred) {
				t.Fatalf("pred=%v, want %v", resPred.Groups, baselinePred)
			}

			// Overflow positive: math.MaxInt64 + 1 -> ErrColumnInt64SumOverflow.
			if _, err := col.InsertRowBatch(
				[][]byte{[]byte("ov1"), []byte("ov2")},
				[][]RowValue{
					{RowString("overflow_pos"), RowString("us"), RowInt64(math.MaxInt64)},
					{RowString("overflow_pos"), RowString("us"), RowInt64(1)},
				},
			); err != nil {
				t.Fatalf("InsertRowBatch overflow_pos: %v", err)
			}
			_, err = col.RunColumnAnalyticalQuery(ctx, ColumnPhysicalQueryRequest{
				Kind:        ColumnPhysicalQueryGroupSumInt64,
				GroupColumn: "kind",
				ValueColumn: "amount",
			})
			if !errors.Is(err, ErrColumnInt64SumOverflow) {
				t.Fatalf("expected ErrColumnInt64SumOverflow, got %v", err)
			}
		})
	}
}

func BenchmarkEngineHybridVsEngineColumn100k(b *testing.B) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		b.Skip("query-ready generation file open requires read-only mmap support")
	}
	const numRows = 100_000
	const batchSize = 5_000
	kinds := []string{"click", "view", "purchase", "signup", "refund", "search", "share", "bookmark"}

	for _, ownerCase := range []struct {
		name  string
		owner TypedStorageFieldOwner
	}{
		{name: "default_owner", owner: ""},
		{name: "column_part_qrbg", owner: TypedStorageOwnerColumnPart},
	} {
		b.Run(ownerCase.name, func(b *testing.B) {
			cols := []ColumnStoreColumn{
				{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: ownerCase.owner, Dictionary: true},
				{Name: "bucket", Path: "bucket", ValueType: ColumnStoreValueInt64, Owner: ownerCase.owner},
				{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: ownerCase.owner},
			}

			// Build EngineHybrid collection via InsertRowBatch.
			_, hybridMgr := openRowSchemaTestDB(b)
			hybridOpts, err := NewHybridCollectionOptions(EnginePresetConfig{
				DocumentFormat: DocumentFormatTemplateV1,
				RowSchema: &RowSchema{
					Columns: []RowColumnDef{
						{Name: "id", Type: RowColInt64, Nullable: false, PrimaryKey: true},
						{Name: "kind", Type: RowColString, Nullable: false},
						{Name: "bucket", Type: RowColInt64, Nullable: false},
						{Name: "amount", Type: RowColInt64, Nullable: false},
					},
				},
				Columns: cols,
			})
			if err != nil {
				b.Fatalf("NewHybridCollectionOptions: %v", err)
			}
			if _, err := hybridMgr.CreateCollection(&CollectionMeta{Name: "events_hybrid", Options: hybridOpts}); err != nil {
				b.Fatalf("CreateCollection hybrid: %v", err)
			}
			hybridCol, err := hybridMgr.OpenCollection("events_hybrid")
			if err != nil {
				b.Fatalf("OpenCollection hybrid: %v", err)
			}

			// Build EngineColumn collection via InsertBatch.
			_, colMgr := openRowSchemaTestDB(b)
			colOpts, err := NewColumnCollectionOptions(EnginePresetConfig{
				DocumentFormat:  DocumentFormatJSON,
				RetainedPayload: ColumnRetainedPayloadNonColumn,
				Columns:         cols,
			})
			if err != nil {
				b.Fatalf("NewColumnCollectionOptions: %v", err)
			}
			if _, err := colMgr.CreateCollection(&CollectionMeta{Name: "events_column", Options: colOpts}); err != nil {
				b.Fatalf("CreateCollection column: %v", err)
			}
			colCol, err := colMgr.OpenCollection("events_column")
			if err != nil {
				b.Fatalf("OpenCollection column: %v", err)
			}

			for base := 0; base < numRows; base += batchSize {
				ids := make([][]byte, batchSize)
				rows := make([][]RowValue, batchSize)
				docs := make([][]byte, batchSize)
				for i := 0; i < batchSize; i++ {
					idNum := int64(base + i)
					k := kinds[idNum%int64(len(kinds))]
					bkt := idNum % 64
					amt := (idNum % 1000) + 1
					ids[i] = []byte(fmt.Sprintf("ev-%08d", idNum))
					rows[i] = []RowValue{RowInt64(idNum), RowString(k), RowInt64(bkt), RowInt64(amt)}
					docs[i] = []byte(fmt.Sprintf(`{"id":%d,"kind":%q,"bucket":%d,"amount":%d}`, idNum, k, bkt, amt))
				}
				if _, err := hybridCol.InsertRowBatch(ids, rows); err != nil {
					b.Fatalf("hybrid InsertRowBatch: %v", err)
				}
				if _, err := colCol.InsertBatch(ids, docs); err != nil {
					b.Fatalf("column InsertBatch: %v", err)
				}
			}

			ctx := context.Background()
			queries := []struct {
				name string
				req  ColumnPhysicalQueryRequest
			}{
				{"group_count", ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupCount, GroupColumn: "kind"}},
				{"group_max", ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupMaxInt64, GroupColumn: "kind", ValueColumn: "amount"}},
				{"group_sum", ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupSumInt64, GroupColumn: "kind", ValueColumn: "amount"}},
			}

			for _, q := range queries {
				// Warm up QRBG/caches once before timing.
				if _, err := hybridCol.RunColumnAnalyticalQuery(ctx, q.req); err != nil {
					b.Fatalf("hybrid warmup %s: %v", q.name, err)
				}
				if _, err := colCol.RunColumnAnalyticalQuery(ctx, q.req); err != nil {
					b.Fatalf("column warmup %s: %v", q.name, err)
				}

				b.Run("EngineHybrid/"+q.name, func(b *testing.B) {
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						res, err := hybridCol.RunColumnAnalyticalQuery(ctx, q.req)
						if err != nil {
							b.Fatal(err)
						}
						if res.Diagnostics.StorageSource == ColumnPhysicalQueryStorageSourceRowScan {
							b.Fatalf("unexpected row_scan fallback")
						}
					}
				})
				b.Run("EngineColumn/"+q.name, func(b *testing.B) {
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						if _, err := colCol.RunColumnAnalyticalQuery(ctx, q.req); err != nil {
							b.Fatal(err)
						}
					}
				})
			}

			b.Run("EngineHybrid/point_get_row", func(b *testing.B) {
				target := []byte("ev-00054321")
				var dst [4]RowValue
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					got, found, err := hybridCol.GetRow(target, dst[:0])
					if err != nil || !found || len(got) != 4 {
						b.Fatalf("GetRow: found=%v len=%d err=%v", found, len(got), err)
					}
				}
			})
		})
	}
}
