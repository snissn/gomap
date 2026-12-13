package query

import (
	"context"
	"fmt"
	"testing"
)

func TestColumnarRadixGroupBy_TopKHarvestComprehensiveParity(t *testing.T) {
	// Build a rich dataset with:
	// - high-cardinality unique pairs, skewed keys, ties
	// - NULLs in int64 keys, string keys, int64 aggs, float64 aggs
	// - negative and positive numbers
	rows := make([]map[string]any, 0, 2600)
	for i := 0; i < 2400; i++ {
		rec := map[string]any{
			"WatchID":         int64(i),
			"UserID":          int64(i % 120),
			"ClientIP":        int64(i % 45),
			"SearchEngineID":  int64(i % 7),
			"IsRefresh":       int64((i % 5) - 2),
			"ResolutionWidth": int64(800 + (i%13)*100),
			"BigVal":          int64(i * 10),
			"Score":           float64((i%31)-15) * 1.25,
			"EventTime":       fmt.Sprintf("2013-07-%02d %02d:%02d:00", 1+(i%28), i%24, i%60),
			"SearchPhrase":    fmt.Sprintf("phrase-%03d", i%90),
			"URL":             fmt.Sprintf("https://example.com/%03d", i%150),
			"PlainTag":        fmt.Sprintf("tag-%02d", i%30),
		}
		if i%17 == 0 {
			rec["UserID"] = nil
		}
		if i%19 == 0 {
			rec["ClientIP"] = nil
		}
		if i%23 == 0 {
			rec["URL"] = nil
		}
		if i%11 == 0 {
			rec["IsRefresh"] = nil
		}
		if i%13 == 0 {
			rec["Score"] = nil
		}
		// Ensure some groups have ALL-NULL aggregate inputs (so SUM/AVG/MIN/MAX -> NULL in SQL, SUM -> 0 in Mongo).
		if i%120 == 7 {
			rec["IsRefresh"] = nil
			rec["Score"] = nil
		}
		rows = append(rows, rec)
	}
	// Add extra rows to create heavy hitters with distinct counts.
	for rep := 0; rep < 200; rep++ {
		uid := int64(rep % 5)
		rows = append(rows, map[string]any{
			"WatchID":         int64(100000 + rep),
			"UserID":          uid,
			"ClientIP":        int64(uid * 3),
			"SearchEngineID":  int64(1),
			"IsRefresh":       int64(10),
			"ResolutionWidth": int64(1920),
			"BigVal":          int64(500),
			"Score":           float64(99.5),
			"EventTime":       "2013-07-15 12:00:00",
			"SearchPhrase":    fmt.Sprintf("hot-%d", uid),
			"URL":             fmt.Sprintf("https://hot.example/%d", uid),
			"PlainTag":        "hot",
		})
	}

	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	type tc struct {
		name string
		plan QueryPlan
		sem  NullSemantics
	}

	cases := []tc{
		{
			name: "CountStar_DESC_TieBreak_KeyASC",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "u", Expr: Field("UserID")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("u"), Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
		},
		{
			name: "CountStar_ASC_TieBreak_KeyDESC",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "u", Expr: Field("UserID")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: false},
					{Expr: Field("u"), Desc: true, NullsLast: false},
				},
				Limit: 10,
			},
		},
		{
			name: "MultiAgg_SumInt_DESC_NullsLast",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "u", Expr: Field("UserID")}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
						{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("s"), Desc: true, NullsLast: true},
					{Expr: Field("u"), Desc: false, NullsLast: true},
				},
				Limit: 12,
			},
		},
		{
			name: "MultiAgg_SumInt_ASC_NullsFirst",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "u", Expr: Field("UserID")}},
					Aggs: []AggSpec{
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
						{Name: "mn", Op: AggMin, Expr: Field("IsRefresh")},
						{Name: "mx", Op: AggMax, Expr: Field("IsRefresh")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("s"), Desc: false, NullsLast: false},
					{Expr: Field("u"), Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
		},
		{
			name: "MultiAgg_SumInt_MongoNullSemantics",
			sem:  NullSemanticsMongo,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "u", Expr: Field("UserID")}},
					Aggs: []AggSpec{
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
						{Name: "cn", Op: AggCount, Expr: Field("IsRefresh")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("s"), Desc: false, NullsLast: true},
					{Expr: Field("u"), Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
		},
		{
			name: "MultiAgg_AvgFloat_DESC",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "u", Expr: Field("UserID")}},
					Aggs: []AggSpec{
						{Name: "af", Op: AggAvg, Expr: Field("Score")},
						{Name: "sf", Op: AggSum, Expr: Field("Score")},
						{Name: "mnf", Op: AggMin, Expr: Field("Score")},
						{Name: "mxf", Op: AggMax, Expr: Field("Score")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("af"), Desc: true, NullsLast: true},
					{Expr: Field("u"), Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
		},
		{
			name: "MultiAgg_MinMaxFloat_ASC_NullsFirst",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "u", Expr: Field("UserID")}},
					Aggs: []AggSpec{
						{Name: "mnf", Op: AggMin, Expr: Field("Score")},
						{Name: "mxf", Op: AggMax, Expr: Field("Score")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("mnf"), Desc: false, NullsLast: false},
					{Expr: Field("u"), Desc: false, NullsLast: true},
				},
				Limit: 8,
			},
		},
		{
			name: "OrderBy_GroupKey_Int0_DESC_NullsLast",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "u", Expr: Field("UserID")},
						{Name: "ip", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("u"), Desc: true, NullsLast: true},
					{Expr: Field("ip"), Desc: false, NullsLast: true},
				},
				Limit: 15,
			},
		},
		{
			name: "OrderBy_GroupKey_Int1_ASC_NullsFirst",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "u", Expr: Field("UserID")},
						{Name: "ip", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("ip"), Desc: false, NullsLast: false},
					{Expr: Field("u"), Desc: false, NullsLast: true},
				},
				Limit: 15,
			},
		},
		{
			name: "OrderBy_GroupKey_String_DESC_NullsLast",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "url", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("url"), Desc: true, NullsLast: true},
				},
				Limit: 10,
			},
		},
		{
			name: "OrderBy_GroupKey_String_ASC_NullsFirst",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "u", Expr: Field("UserID")},
						{Name: "url", Expr: Field("URL")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("url"), Desc: false, NullsLast: false},
					{Expr: Field("u"), Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
		},
		{
			name: "Offset_And_Limit",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "url", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("url"), Desc: false, NullsLast: true},
				},
				Offset: 7,
				Limit:  10,
			},
		},
		{
			name: "Offset_Beyond_TotalGroups",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "se", Expr: Field("SearchEngineID")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
				Offset:  100,
				Limit:   10,
			},
		},
		{
			name: "Limit_Larger_Than_Groups",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "se", Expr: Field("SearchEngineID")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("se"), Desc: false},
				},
				Limit: 50,
			},
		},
		{
			name: "Having_Infallible_With_OrderBy_Offset_Limit",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "u", Expr: Field("UserID")}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
					},
				},
				Having: Bin(OpAnd,
					Bin(OpGt, Field("c"), Lit(Int64Value(15))),
					Bin(OpGte, Field("s"), Lit(Int64Value(0))),
				),
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("u"), Desc: false, NullsLast: true},
				},
				Offset: 2,
				Limit:  8,
			},
		},
		{
			name: "Having_Rejects_All_Groups",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "u", Expr: Field("UserID")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				Having:  Bin(OpGt, Field("c"), Lit(Int64Value(100000))),
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
				Limit:   10,
			},
		},
		{
			name: "ThreeKey_Int64Int64String_TopK",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "u", Expr: Field("UserID")},
						{Name: "se", Expr: Field("SearchEngineID")},
						{Name: "sp", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("u"), Desc: false, NullsLast: true},
					{Expr: Field("se"), Desc: false, NullsLast: true},
					{Expr: Field("sp"), Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
		},
		{
			name: "Pair_AllUnique_TieBreak_OrderBy2",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "w", Expr: Field("WatchID")},
						{Name: "ip", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
						{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("w"), Desc: false},
				},
				Limit: 10,
			},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			sem := c.sem
			if sem == 0 {
				sem = NullSemanticsSQL
			}
			opts := QueryOptions{
				Workers:       8,
				NullSemantics: sem,
			}
			got, _, tel := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, c.plan, opts, false)
			if !tel.usedRadix {
				t.Fatalf("%s: expected radix path to be used", c.name)
			}
			want, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, c.plan, opts, true)
			assertRowsExactMatch(t, c.name, got, want, true)
		})
	}
}

func TestColumnarRadixGroupBy_TopKHarvest_AllTiesSingleOrderByAndEmpty(t *testing.T) {
	// All-ties high-cardinality (every (WatchID, ClientIP) group has COUNT(*) == 1):
	// single ORDER BY c DESC LIMIT 10 exercises both local and cross-partition
	// equal-tie pruning.
	const nRows = 3000
	rows := make([]map[string]any, nRows)
	for i := 0; i < nRows; i++ {
		rows[i] = map[string]any{
			"WatchID":         int64(i + 1),
			"ClientIP":        int64((i * 37) % 997),
			"IsRefresh":       int64(i % 2),
			"ResolutionWidth": int64(1000 + i%500),
		}
	}
	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "w", Expr: Field("WatchID")},
				{Name: "ip", Expr: Field("ClientIP")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
				{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
			},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
		Limit:   10,
	}
	got, stats, tel := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, plan, QueryOptions{Workers: 8}, false)
	if !tel.usedRadix {
		t.Fatalf("expected radix path")
	}
	if len(got) != 10 {
		t.Fatalf("got %d rows, want 10", len(got))
	}
	if stats.GroupsCreated != nRows {
		t.Fatalf("GroupsCreated=%d want %d", stats.GroupsCreated, nRows)
	}
	seen := make(map[int64]bool, 10)
	for idx, r := range got {
		w := r.Values[0].I64
		ip := r.Values[1].I64
		cnt := r.Values[2].I64
		sum := r.Values[3].I64
		avg := r.Values[4].F64
		if cnt != 1 {
			t.Fatalf("row %d: count=%d want 1", idx, cnt)
		}
		if seen[w] {
			t.Fatalf("duplicate WatchID %d in top-10", w)
		}
		seen[w] = true
		origIdx := int(w - 1)
		if origIdx < 0 || origIdx >= nRows {
			t.Fatalf("row %d: invalid WatchID %d", idx, w)
		}
		if ip != int64((origIdx*37)%997) {
			t.Fatalf("row %d: ClientIP=%d want %d", idx, ip, (origIdx*37)%997)
		}
		if sum != int64(origIdx%2) {
			t.Fatalf("row %d: sum=%d want %d", idx, sum, origIdx%2)
		}
		if avg != float64(1000+origIdx%500) {
			t.Fatalf("row %d: avg=%v want %v", idx, avg, float64(1000+origIdx%500))
		}
	}

	// Empty collection / filtered-to-empty should return 0 rows cleanly.
	emptyPlan := plan
	emptyPlan.Filter = Bin(OpGt, Field("WatchID"), Lit(Int64Value(nRows+1000)))
	gotEmpty, _, telEmpty := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, emptyPlan, QueryOptions{Workers: 4}, false)
	if !telEmpty.usedRadix {
		t.Fatalf("expected radix path on empty result")
	}
	if len(gotEmpty) != 0 {
		t.Fatalf("got %d rows on empty filter, want 0", len(gotEmpty))
	}
}

func TestColumnarRadixGroupBy_TopKHarvest_FallibleHavingStillErrors(t *testing.T) {
	// Ensure fast-pruning does NOT skip a fallible HAVING expression (e.g. div by zero).
	rows := make([]map[string]any, 64)
	for i := 0; i < len(rows); i++ {
		rows[i] = map[string]any{
			"UserID":    int64(i),
			"IsRefresh": int64(0),
		}
	}
	for rep := 0; rep < 9; rep++ {
		rows = append(rows, map[string]any{
			"UserID":    int64(0),
			"IsRefresh": int64(1),
		})
	}
	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "u", Expr: Field("UserID")}},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
			},
		},
		Having:  Bin(OpGt, Bin(OpDiv, Lit(Int64Value(1)), Field("s")), Lit(Int64Value(0))),
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
		Limit:   1,
	}
	cp, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{Workers: 4, NullSemantics: NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	_, execErr := cp.Execute(context.Background())
	radixTestHooks.Store(&radixSpillTestHooks{forceDisable: true})
	cpBase, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{Workers: 4, NullSemantics: NullSemanticsSQL})
	if err != nil {
		radixTestHooks.Store(nil)
		t.Fatalf("Compile base: %v", err)
	}
	_, baseErr := cpBase.Execute(context.Background())
	radixTestHooks.Store(nil)
	if (execErr == nil) != (baseErr == nil) {
		t.Fatalf("error parity mismatch: radixErr=%v baseErr=%v", execErr, baseErr)
	}
}

func TestColumnarRadixGroupBy_TopKHarvest_FallibleSecondaryOrderByStillErrors(t *testing.T) {
	// Ensure fast-pruning on orderBy[0] does NOT skip a fallible secondary
	// ORDER BY expression (e.g. division/modulo by zero on a pruned group).
	rows := make([]map[string]any, 0, 64)
	rows = append(rows, map[string]any{
		"UserID":    int64(0),
		"IsRefresh": int64(1),
	})
	for i := 1; i < 64; i++ {
		rows = append(rows, map[string]any{
			"UserID":    int64(i),
			"IsRefresh": int64(0),
		})
	}
	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "u", Expr: Field("UserID")}},
			Aggs: []AggSpec{
				{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
			},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("u"), Desc: false},
			{Expr: Call("MOD", Lit(Int64Value(1)), Field("s")), Desc: false},
		},
		Limit: 1,
	}
	cp, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{Workers: 4, NullSemantics: NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	_, execErr := cp.Execute(context.Background())
	radixTestHooks.Store(&radixSpillTestHooks{forceDisable: true})
	cpBase, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{Workers: 4, NullSemantics: NullSemanticsSQL})
	if err != nil {
		radixTestHooks.Store(nil)
		t.Fatalf("Compile base: %v", err)
	}
	_, baseErr := cpBase.Execute(context.Background())
	radixTestHooks.Store(nil)
	if (execErr == nil) != (baseErr == nil) {
		t.Fatalf("secondary ORDER BY error parity mismatch: radixErr=%v baseErr=%v", execErr, baseErr)
	}
	if execErr == nil {
		t.Fatalf("expected error from fallible secondary ORDER BY MOD(1, 0), got nil")
	}
}

func BenchmarkRadixPhase2HarvestTopK(b *testing.B) {
	const (
		numParts   = 16
		perPartGrp = 50000
		keep       = 10
	)

	plan := &radixGroupByPlan{
		shape:       radixShapeInt64Pair,
		numIntKeys:  2,
		origKeyRole: []uint8{0, 1},
		aggs: []radixAggSpec{
			{op: AggCountStar, colSlot: -1, inputIdx: -1, valPos: -1},
			{op: AggSum, colSlot: 2, inputIdx: 0, valPos: 0, isFloat: false},
			{op: AggAvg, colSlot: 3, inputIdx: 1, valPos: 1, isFloat: false},
		},
	}

	buildTables := func(skewed bool) []*radixPartTable {
		tbls := make([]*radixPartTable, numParts)
		for p := 0; p < numParts; p++ {
			tbl := &radixPartTable{
				plan:      plan,
				semantics: NullSemanticsSQL,
				count:     perPartGrp,
				entPair:   make([]radixEntryI64Pair, perPartGrp),
				aggs:      make([]radixAggState, perPartGrp*3),
			}
			for i := 0; i < perPartGrp; i++ {
				tbl.entPair[i] = radixEntryI64Pair{
					k0: int64(p*perPartGrp + i),
					k1: int64(i * 31),
				}
				cnt := int64(1)
				if skewed {
					if i%10000 == 0 {
						cnt = int64(500 + p*10 + i/10000)
					} else if i%100 == 0 {
						cnt = int64(2 + (i % 50))
					}
				}
				base := i * 3
				tbl.aggs[base] = radixAggState{count: cnt}
				tbl.aggs[base+1] = radixAggState{count: cnt, i64: cnt * int64(i%7)}
				tbl.aggs[base+2] = radixAggState{count: cnt, i64: cnt * int64(1000+i%500)}
			}
			tbls[p] = tbl
		}
		return tbls
	}

	allTiesTbls := buildTables(false)
	skewedTbls := buildTables(true)

	runBench := func(b *testing.B, tbls []*radixPartTable, orderBy []compiledOrderBy) {
		cp := &CompiledPlan{
			orderBy: orderBy,
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL},
		}
		ctx := context.Background()
		scratch := AcquireExecutorScratch(0)
		defer scratch.Release()

		b.ReportAllocs()
		b.ResetTimer()
		for iter := 0; iter < b.N; iter++ {
			collector := &radixPhase2Collector{
				cp:   cp,
				mode: radixOutTopK,
				keep: keep,
			}
			for p, tbl := range tbls {
				if err := collector.harvestTable(ctx, tbl, int64(p), scratch); err != nil {
					b.Fatalf("harvestTable: %v", err)
				}
			}
			if len(collector.topKHeap) != keep {
				b.Fatalf("got %d items, want %d", len(collector.topKHeap), keep)
			}
		}
	}

	b.Run("AllTies_OrderByCountDESC_Limit10", func(b *testing.B) {
		runBench(b, allTiesTbls, []compiledOrderBy{
			{expr: &CompiledExpr{kind: ExprFieldRef, slotIdx: 2}, desc: true},
		})
	})
	b.Run("Skewed_OrderByCountDESC_Limit10", func(b *testing.B) {
		runBench(b, skewedTbls, []compiledOrderBy{
			{expr: &CompiledExpr{kind: ExprFieldRef, slotIdx: 2}, desc: true},
		})
	})
	b.Run("Skewed_OrderByCountDESC_Key0ASC_Limit10", func(b *testing.B) {
		runBench(b, skewedTbls, []compiledOrderBy{
			{expr: &CompiledExpr{kind: ExprFieldRef, slotIdx: 2}, desc: true},
			{expr: &CompiledExpr{kind: ExprFieldRef, slotIdx: 0}, desc: false},
		})
	})
	b.Run("OrderByKey0DESC_Limit10", func(b *testing.B) {
		runBench(b, allTiesTbls, []compiledOrderBy{
			{expr: &CompiledExpr{kind: ExprFieldRef, slotIdx: 0}, desc: true},
		})
	})
}

func BenchmarkRadixGroupBy_HighCardAllTiesPair_Top10(b *testing.B) {
	const nRows = 100000
	rows := make([]map[string]any, nRows)
	for i := 0; i < nRows; i++ {
		rows[i] = map[string]any{
			"WatchID":         int64(i + 1),
			"ClientIP":        int64((i * 2654435761) & 0x7fffffff),
			"IsRefresh":       int64(i & 1),
			"ResolutionWidth": int64(1024 + (i % 900)),
		}
	}
	fx := openCB4TestFixture(b, rows)
	defer fx.close()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "w", Expr: Field("WatchID")},
				{Name: "ip", Expr: Field("ClientIP")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
				{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
			},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
		Limit:   10,
	}
	cp, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{Workers: 4})
	if err != nil {
		b.Fatalf("Compile: %v", err)
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := cp.Execute(ctx)
		if err != nil {
			b.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 10 {
			b.Fatalf("got %d rows, want 10", len(res.Rows))
		}
	}
}
