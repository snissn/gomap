package query

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestAggSumExactIntSumStringOverflow(t *testing.T) {
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()
	mgr := collections.NewCollectionManager(db)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "sum_ovf",
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("sum_ovf")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Group "u64": 2 * MaxInt64 = 18446744073709551614 (fits uint64, overflows int64)
	// Group "bigpos": 3 * MaxInt64 = 27670116110564327421 (overflows uint64 -> exact decimal string)
	// Group "bigneg": 2 * MinInt64 = -18446744073709551616 (underflows int64 -> exact decimal string)
	// Group "normal": 100 + 250 = 350 (fits int64)
	// Group "allnull": nil -> NULL
	rows := []map[string]any{
		{"g": "u64", "v": int64(math.MaxInt64)},
		{"g": "u64", "v": int64(math.MaxInt64)},
		{"g": "bigpos", "v": int64(math.MaxInt64)},
		{"g": "bigpos", "v": int64(math.MaxInt64)},
		{"g": "bigpos", "v": int64(math.MaxInt64)},
		{"g": "bigneg", "v": int64(math.MinInt64)},
		{"g": "bigneg", "v": int64(math.MinInt64)},
		{"g": "normal", "v": int64(100)},
		{"g": "normal", "v": int64(250)},
		{"g": "allnull", "v": nil},
	}
	for i, r := range rows {
		raw, err := json.Marshal(r)
		if err != nil {
			t.Fatalf("marshal %d: %v", i, err)
		}
		if _, err := col.Insert([]byte(fmt.Sprintf("k%02d", i)), raw); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "g", Expr: Field("g")}},
			Aggs: []AggSpec{{Name: "s", Op: AggSum, Expr: Field("v")}},
		},
	}
	cp, err := Compile(col, mgr, plan, QueryOptions{
		NullSemantics:     NullSemanticsSQL,
		ExactIntSumString: true,
	})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	res, err := cp.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	got := make(map[string]Value, len(res.Rows))
	for _, r := range res.Rows {
		got[r.Values[0].AsString()] = r.Values[1]
	}
	if v := got["normal"]; v.Kind != KindInt64 || v.I64 != 350 {
		t.Fatalf("normal: got (%s, %v), want (int64, 350)", v.Kind, v)
	}
	if v := got["u64"]; v.Kind != KindUint64 || v.U64 != uint64(math.MaxInt64)*2 {
		t.Fatalf("u64: got (%s, %v), want (uint64, 18446744073709551614)", v.Kind, v)
	}
	if v := got["bigpos"]; v.Kind != KindString || v.AsString() != "27670116110564327421" {
		t.Fatalf("bigpos: got (%s, %q), want (string, 27670116110564327421)", v.Kind, v.AsString())
	}
	if v := got["bigneg"]; v.Kind != KindString || v.AsString() != "-18446744073709551616" {
		t.Fatalf("bigneg: got (%s, %q), want (string, -18446744073709551616)", v.Kind, v.AsString())
	}
	if v := got["allnull"]; v.Kind != KindNull {
		t.Fatalf("allnull: got %s, want null", v.Kind)
	}
}
