package query_test

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

func TestColumnarMetadataAggs_Q3OverflowAvgAndQ6DateMinMaxAndPruningStats(t *testing.T) {
	ctx := context.Background()
	optsDB := treedb.Options{Dir: t.TempDir()}
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(optsDB)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "EventDate", "path": "EventDate", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "OptDate", "path": "OptDate", "value_type": "string", "nullable": true, "dictionary": true, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "owner": "typed_column_part"}
			],
			"sort_key": [
				{"column": "CounterID"},
				{"column": "EventDate"},
				{"column": "UserID"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "hits", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection hits: %v", err)
	}
	col, err := mgr.OpenCollection("hits")
	if err != nil {
		t.Fatalf("OpenCollection hits: %v", err)
	}

	// Insert 4 disjoint parts with large 64-bit UserID values whose per-part sum
	// overflows int64, plus varying EventDate ranges and a nullable OptDate
	// column (with one all-null part).
	type partSpec struct {
		counterID int64
		dates     []string
		optNull   bool
		userBase  int64
	}
	specs := []partSpec{
		{counterID: 10, dates: []string{"2013-06-28", "2013-06-30"}, optNull: true, userBase: math.MaxInt64 - 1000},
		{counterID: 62, dates: []string{"2013-07-01", "2013-07-15"}, optNull: false, userBase: 435090932899640449},
		{counterID: 62, dates: []string{"2013-07-16", "2013-07-31"}, optNull: false, userBase: math.MaxInt64 - 50000},
		{counterID: 99, dates: []string{"2013-08-01", "2013-08-10"}, optNull: false, userBase: 7123456789012345678},
	}
	sumBig := new(big.Int)
	var totalRows int64
	var wantMinDate, wantMaxDate string
	var wantMinOpt, wantMaxOpt string
	rowSeq := 0
	for pIdx, ps := range specs {
		const n = 20
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		for i := 0; i < n; i++ {
			dt := ps.dates[i%len(ps.dates)]
			uid := ps.userBase - int64(i*17)
			sumBig.Add(sumBig, big.NewInt(uid))
			totalRows++
			if wantMinDate == "" || dt < wantMinDate {
				wantMinDate = dt
			}
			if wantMaxDate == "" || dt > wantMaxDate {
				wantMaxDate = dt
			}
			ids[i] = []byte(fmt.Sprintf("p%d-r%04d", pIdx, rowSeq))
			rowSeq++
			if ps.optNull {
				docs[i] = []byte(fmt.Sprintf(`{"CounterID":%d,"EventDate":%q,"OptDate":null,"UserID":%d}`, ps.counterID, dt, uid))
			} else {
				if wantMinOpt == "" || dt < wantMinOpt {
					wantMinOpt = dt
				}
				if wantMaxOpt == "" || dt > wantMaxOpt {
					wantMaxOpt = dt
				}
				docs[i] = []byte(fmt.Sprintf(`{"CounterID":%d,"EventDate":%q,"OptDate":%q,"UserID":%d}`, ps.counterID, dt, dt, uid))
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", pIdx, err)
		}
	}

	// 1. Q3: SELECT AVG(UserID) FROM hits (int64 sum overflows inside every part).
	wantAvg, _ := new(big.Rat).SetFrac(sumBig, big.NewInt(totalRows)).Float64()
	q3Plan := query.QueryPlan{
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{
				{Name: "avg_uid", Op: query.AggAvg, Expr: query.Field("UserID")},
			},
		},
	}
	q3Compiled, err := query.Compile(col, nil, q3Plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile Q3: %v", err)
	}
	q3Res, err := q3Compiled.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute Q3: %v", err)
	}
	if len(q3Res.Rows) != 1 || q3Res.Rows[0].Values[0].Kind != query.KindFloat64 {
		t.Fatalf("unexpected Q3 rows: %+v", q3Res.Rows)
	}
	if gotAvg := q3Res.Rows[0].Values[0].F64; gotAvg != wantAvg {
		t.Fatalf("Q3 AVG(UserID) = %.17g, want %.17g", gotAvg, wantAvg)
	}
	if q3Res.Stats.PartsTotal != int64(len(specs)) || q3Res.Stats.PartsPruned != int64(len(specs)) {
		t.Fatalf("Q3 expected metadata fast path (PartsTotal=%d PartsPruned=%d), want %d/%d",
			q3Res.Stats.PartsTotal, q3Res.Stats.PartsPruned, len(specs), len(specs))
	}
	if q3Res.Stats.PrimaryDocsRead != 0 {
		t.Fatalf("Q3 PrimaryDocsRead=%d want 0", q3Res.Stats.PrimaryDocsRead)
	}

	// 2. Q6: SELECT MIN(EventDate), MAX(EventDate), MIN(OptDate), MAX(OptDate) FROM hits.
	q6Plan := query.QueryPlan{
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{
				{Name: "min_d", Op: query.AggMin, Expr: query.Field("EventDate")},
				{Name: "max_d", Op: query.AggMax, Expr: query.Field("EventDate")},
				{Name: "min_opt", Op: query.AggMin, Expr: query.Field("OptDate")},
				{Name: "max_opt", Op: query.AggMax, Expr: query.Field("OptDate")},
			},
		},
	}
	q6Compiled, err := query.Compile(col, nil, q6Plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile Q6: %v", err)
	}
	q6Res, err := q6Compiled.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute Q6: %v", err)
	}
	if len(q6Res.Rows) != 1 {
		t.Fatalf("Q6 rows=%d want 1", len(q6Res.Rows))
	}
	vals := q6Res.Rows[0].Values
	if vals[0].AsString() != wantMinDate || vals[1].AsString() != wantMaxDate ||
		vals[2].AsString() != wantMinOpt || vals[3].AsString() != wantMaxOpt {
		t.Fatalf("Q6 got (%q, %q, %q, %q) want (%q, %q, %q, %q)",
			vals[0].AsString(), vals[1].AsString(), vals[2].AsString(), vals[3].AsString(),
			wantMinDate, wantMaxDate, wantMinOpt, wantMaxOpt)
	}
	if q6Res.Stats.PartsTotal != int64(len(specs)) || q6Res.Stats.PartsPruned != int64(len(specs)) {
		t.Fatalf("Q6 expected metadata fast path (PartsTotal=%d PartsPruned=%d), want %d/%d",
			q6Res.Stats.PartsTotal, q6Res.Stats.PartsPruned, len(specs), len(specs))
	}

	// 3. Selective query (Q36-like): CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-15'
	// Should prune 3 of the 4 disjoint parts and populate ExecutionStats.PartsTotal / PartsPruned.
	q36Plan := query.QueryPlan{
		Filter: query.And(
			query.Eq(query.Field("CounterID"), query.Lit(query.Int64Value(62))),
			query.And(
				query.Gte(query.Field("EventDate"), query.Lit(query.StringValue("2013-07-01"))),
				query.Lte(query.Field("EventDate"), query.Lit(query.StringValue("2013-07-15"))),
			),
		),
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{
				{Name: "cnt", Op: query.AggCountStar},
			},
		},
	}
	q36Compiled, err := query.Compile(col, nil, q36Plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile Q36: %v", err)
	}
	q36Res, err := q36Compiled.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute Q36: %v", err)
	}
	if len(q36Res.Rows) != 1 || q36Res.Rows[0].Values[0].I64 != 20 {
		t.Fatalf("Q36 count=%+v want 20", q36Res.Rows)
	}
	if q36Res.Stats.PartsTotal != int64(len(specs)) {
		t.Fatalf("Q36 PartsTotal=%d want %d", q36Res.Stats.PartsTotal, len(specs))
	}
	if q36Res.Stats.PartsPruned < 2 {
		t.Fatalf("Q36 expected PartsPruned >= 2 (CounterID=10, CounterID=99, and 2013-07-16..31), got %d", q36Res.Stats.PartsPruned)
	}
}

func TestColumnarMetadataAggs_Q6NullsEmptyUTF8TimestampsAndNonDictFallback(t *testing.T) {
	ctx := context.Background()
	optsDB := treedb.Options{Dir: t.TempDir()}
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(optsDB)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"typed_column_section_compression": "zstd",
			"columns": [
				{"name": "EventDate", "path": "EventDate", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "EventTime", "path": "EventTime", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "AllNullStr", "path": "AllNullStr", "value_type": "string", "nullable": true, "dictionary": true, "owner": "typed_column_part"},
				{"name": "EmptyCol", "path": "EmptyCol", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "UTF8Col", "path": "UTF8Col", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "NonDictStr", "path": "NonDictStr", "value_type": "string", "dictionary": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "q6_edges", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("q6_edges")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	batches := [][]string{
		{
			`{"EventDate":"2013-07-10","EventTime":"2013-07-10 08:15:00","AllNullStr":null,"EmptyCol":"b","UTF8Col":"β","NonDictStr":"mid"}`,
			`{"EventDate":"2013-07-01","EventTime":"2013-07-01 00:00:01","AllNullStr":null,"EmptyCol":"","UTF8Col":"ASCII","NonDictStr":"aaa"}`,
		},
		{
			`{"EventDate":"2013-07-31","EventTime":"2013-07-31 23:59:59","AllNullStr":null,"EmptyCol":"z","UTF8Col":"🚀","NonDictStr":"zzz"}`,
			`{"EventDate":"2013-07-15","EventTime":"2013-07-15 12:00:00","AllNullStr":null,"EmptyCol":"m","UTF8Col":"α","NonDictStr":"mmm"}`,
		},
	}
	seq := 0
	for pIdx, docsStr := range batches {
		ids := make([][]byte, len(docsStr))
		docs := make([][]byte, len(docsStr))
		for i, s := range docsStr {
			ids[i] = []byte(fmt.Sprintf("p%d-r%02d", pIdx, seq))
			docs[i] = []byte(s)
			seq++
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(%d): %v", pIdx, err)
		}
	}

	// 1. Dictionary-backed string / DATE / TIMESTAMP / empty-string / all-null / UTF-8 metadata fast path.
	metaPlan := query.QueryPlan{
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{
				{Name: "min_d", Op: query.AggMin, Expr: query.Field("EventDate")},
				{Name: "max_d", Op: query.AggMax, Expr: query.Field("EventDate")},
				{Name: "min_t", Op: query.AggMin, Expr: query.Field("EventTime")},
				{Name: "max_t", Op: query.AggMax, Expr: query.Field("EventTime")},
				{Name: "min_null", Op: query.AggMin, Expr: query.Field("AllNullStr")},
				{Name: "max_null", Op: query.AggMax, Expr: query.Field("AllNullStr")},
				{Name: "min_emp", Op: query.AggMin, Expr: query.Field("EmptyCol")},
				{Name: "max_emp", Op: query.AggMax, Expr: query.Field("EmptyCol")},
				{Name: "min_u8", Op: query.AggMin, Expr: query.Field("UTF8Col")},
				{Name: "max_u8", Op: query.AggMax, Expr: query.Field("UTF8Col")},
			},
		},
	}
	cp, err := query.Compile(col, nil, metaPlan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile metaPlan: %v", err)
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute metaPlan: %v", err)
	}
	if len(res.Rows) != 1 {
		t.Fatalf("rows=%d want 1", len(res.Rows))
	}
	v := res.Rows[0].Values
	if v[0].AsString() != "2013-07-01" || v[1].AsString() != "2013-07-31" {
		t.Fatalf("EventDate got (%q, %q)", v[0].AsString(), v[1].AsString())
	}
	if v[2].AsString() != "2013-07-01 00:00:01" || v[3].AsString() != "2013-07-31 23:59:59" {
		t.Fatalf("EventTime got (%q, %q)", v[2].AsString(), v[3].AsString())
	}
	if v[4].Kind != query.KindNull || v[5].Kind != query.KindNull {
		t.Fatalf("AllNullStr expected NULL, got (%+v, %+v)", v[4], v[5])
	}
	if v[6].Kind != query.KindString || v[6].AsString() != "" || v[7].AsString() != "z" {
		t.Fatalf("EmptyCol got (%+v, %+v) want (\"\", \"z\")", v[6], v[7])
	}
	if v[8].AsString() != "ASCII" || v[9].AsString() != "🚀" {
		t.Fatalf("UTF8Col got (%q, %q) want (\"ASCII\", \"🚀\")", v[8].AsString(), v[9].AsString())
	}
	if res.Stats.PartsTotal != 2 || res.Stats.PartsPruned != 2 || res.Stats.PrimaryDocsRead != 0 {
		t.Fatalf("expected metadata fast path stats, got %+v", res.Stats)
	}

	// 2. Non-dictionary string column cleanly falls back to columnar scan with exact parity.
	nonDictPlan := query.QueryPlan{
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{
				{Name: "min_nd", Op: query.AggMin, Expr: query.Field("NonDictStr")},
				{Name: "max_nd", Op: query.AggMax, Expr: query.Field("NonDictStr")},
			},
		},
	}
	ndCP, err := query.Compile(col, nil, nonDictPlan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile nonDictPlan: %v", err)
	}
	ndRes, err := ndCP.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute nonDictPlan: %v", err)
	}
	if len(ndRes.Rows) != 1 || ndRes.Rows[0].Values[0].AsString() != "aaa" || ndRes.Rows[0].Values[1].AsString() != "zzz" {
		t.Fatalf("NonDictStr got %+v want (aaa, zzz)", ndRes.Rows)
	}
}
