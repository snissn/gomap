package mongogateway

import (
	"context"
	"fmt"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestAggregateQueryIR_Tier2MatchOperators(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatBSON,
	})
	defer cleanup()

	ctx := context.Background()
	coll := client.Database("app").Collection("tier2_agg")

	docs := []any{
		bson.D{
			{Key: "_id", Value: "d1"},
			{Key: "val", Value: "hello"},
			{Key: "n", Value: int32(10)},
			{Key: "tags", Value: bson.A{"go", "db", "fast"}},
			{Key: "scores", Value: bson.A{int32(5), int32(15), int32(25)}},
			{Key: "items", Value: bson.A{
				bson.D{{Key: "sku", Value: "a"}, {Key: "qty", Value: int32(3)}, {Key: "meta", Value: bson.D{{Key: "tier", Value: "gold"}}}},
				bson.D{{Key: "sku", Value: "b"}, {Key: "qty", Value: int32(1)}},
			}},
		},
		bson.D{
			{Key: "_id", Value: "d2"},
			{Key: "val", Value: bson.A{int32(1), "nested", true}},
			{Key: "n", Value: bson.A{int32(4), int32(13), "skip"}},
			{Key: "tags", Value: bson.A{"go", "rust"}},
			{Key: "scores", Value: bson.A{int32(5), int32(25)}},
			{Key: "items", Value: bson.A{
				bson.D{{Key: "sku", Value: "a"}, {Key: "qty", Value: int32(1)}},
				bson.D{{Key: "sku", Value: "b"}, {Key: "qty", Value: int32(5)}},
			}},
		},
		bson.D{
			{Key: "_id", Value: "d3"},
			{Key: "val", Value: nil},
			{Key: "n", Value: float64(10.9)},
			{Key: "tags", Value: "go"},
			{Key: "scores", Value: bson.A{int32(10), int32(19)}},
			{Key: "items", Value: bson.A{int32(1), int32(2), int32(3)}},
		},
		bson.D{
			{Key: "_id", Value: "d4"},
			{Key: "n", Value: int64(7)},
			{Key: "tags", Value: bson.A{}},
			{Key: "scores", Value: bson.A{int32(20), int32(30)}},
			{Key: "items", Value: bson.A{
				bson.D{{Key: "qty", Value: int32(4)}},
			}},
		},
	}
	if _, err := coll.InsertMany(ctx, docs); err != nil {
		t.Fatalf("InsertMany: %v", err)
	}

	aggIDs := func(name string, matchDoc bson.D) []string {
		t.Helper()
		cur, err := coll.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: matchDoc}},
			{{Key: "$sort", Value: bson.D{{Key: "_id", Value: 1}}}},
			{{Key: "$project", Value: bson.D{{Key: "_id", Value: 1}}}},
		})
		if err != nil {
			t.Fatalf("%s: Aggregate: %v", name, err)
		}
		defer cur.Close(ctx)
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("%s: All: %v", name, err)
		}
		out := make([]string, len(rows))
		for i, r := range rows {
			out[i], _ = r["_id"].(string)
		}
		return out
	}

	assertEq := func(name string, got, want []string) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s: got %v, want %v", name, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s: got %v, want %v", name, got, want)
			}
		}
	}

	// $type: alias, code, array of aliases/codes, array-element matching
	assertEq("type_string", aggIDs("type_string", bson.D{{Key: "val", Value: bson.D{{Key: "$type", Value: "string"}}}}), []string{"d1", "d2"})
	assertEq("type_array_code", aggIDs("type_array_code", bson.D{{Key: "val", Value: bson.D{{Key: "$type", Value: int32(4)}}}}), []string{"d2"})
	assertEq("type_array_alias", aggIDs("type_array_alias", bson.D{{Key: "val", Value: bson.D{{Key: "$type", Value: "array"}}}}), []string{"d2"})
	assertEq("type_list", aggIDs("type_list", bson.D{{Key: "val", Value: bson.D{{Key: "$type", Value: bson.A{"bool", "null"}}}}}), []string{"d2", "d3"})
	assertEq("type_long", aggIDs("type_long", bson.D{{Key: "n", Value: bson.D{{Key: "$type", Value: "long"}}}}), []string{"d4"})
	assertEq("type_number", aggIDs("type_number", bson.D{{Key: "n", Value: bson.D{{Key: "$type", Value: "number"}}}}), []string{"d1", "d2", "d3", "d4"})

	// $mod: scalar, array element, float truncation
	assertEq("mod_3_1", aggIDs("mod_3_1", bson.D{{Key: "n", Value: bson.D{{Key: "$mod", Value: bson.A{int32(3), int32(1)}}}}}), []string{"d1", "d2", "d3", "d4"})
	assertEq("mod_5_0", aggIDs("mod_5_0", bson.D{{Key: "n", Value: bson.D{{Key: "$mod", Value: bson.A{int32(5), int32(0)}}}}}), []string{"d1", "d3"})

	// $all: array superset, scalar match, empty, $all with $elemMatch
	assertEq("all_go_db", aggIDs("all_go_db", bson.D{{Key: "tags", Value: bson.D{{Key: "$all", Value: bson.A{"go", "db"}}}}}), []string{"d1"})
	assertEq("all_go", aggIDs("all_go", bson.D{{Key: "tags", Value: bson.D{{Key: "$all", Value: bson.A{"go"}}}}}), []string{"d1", "d2", "d3"})
	assertEq("all_empty", aggIDs("all_empty", bson.D{{Key: "tags", Value: bson.D{{Key: "$all", Value: bson.A{}}}}}), nil)
	assertEq("all_elemMatch", aggIDs("all_elemMatch", bson.D{{Key: "items", Value: bson.D{{Key: "$all", Value: bson.A{
		bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "sku", Value: "a"}, {Key: "qty", Value: bson.D{{Key: "$gt", Value: int32(2)}}}}}},
		bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "sku", Value: "b"}}}},
	}}}}}), []string{"d1"})

	// $elemMatch: scalar operators & document predicates & dotted path & $exists: false
	assertEq("elemMatch_scalar", aggIDs("elemMatch_scalar", bson.D{{Key: "scores", Value: bson.D{{Key: "$elemMatch", Value: bson.D{
		{Key: "$gte", Value: int32(10)},
		{Key: "$lt", Value: int32(20)},
	}}}}}), []string{"d1", "d3"})
	assertEq("elemMatch_doc", aggIDs("elemMatch_doc", bson.D{{Key: "items", Value: bson.D{{Key: "$elemMatch", Value: bson.D{
		{Key: "sku", Value: "a"},
		{Key: "qty", Value: bson.D{{Key: "$gt", Value: int32(2)}}},
	}}}}}), []string{"d1"})
	assertEq("elemMatch_doc_dotted", aggIDs("elemMatch_doc_dotted", bson.D{{Key: "items", Value: bson.D{{Key: "$elemMatch", Value: bson.D{
		{Key: "sku", Value: "a"},
		{Key: "meta.tier", Value: "gold"},
	}}}}}), []string{"d1"})
	assertEq("elemMatch_doc_exists_false", aggIDs("elemMatch_doc_exists_false", bson.D{{Key: "items", Value: bson.D{{Key: "$elemMatch", Value: bson.D{
		{Key: "sku", Value: bson.D{{Key: "$exists", Value: false}}},
	}}}}}), []string{"d4"})
	assertEq("not_mod_5_0", aggIDs("not_mod_5_0", bson.D{{Key: "n", Value: bson.D{{Key: "$not", Value: bson.D{
		{Key: "$mod", Value: bson.A{int32(5), int32(0)}},
	}}}}}), []string{"d2", "d4"})
}

func TestAggregateQueryIR_Tier2LateMaterializedTopN(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatBSON,
	})
	defer cleanup()

	ctx := context.Background()
	coll := client.Database("app").Collection("tier2_topn")

	const totalDocs = 200
	docs := make([]any, totalDocs)
	for i := 0; i < totalDocs; i++ {
		val := any(int32(i))
		if i%2 == 0 {
			val = fmt.Sprintf("str-%d", i)
		}
		tags := bson.A{"common"}
		if i%3 == 0 {
			tags = bson.A{"common", "alpha", "beta"}
		}
		items := bson.A{bson.D{{Key: "sku", Value: "x"}, {Key: "qty", Value: int32(1)}}}
		if i%4 == 0 {
			items = bson.A{bson.D{{Key: "sku", Value: "a"}, {Key: "qty", Value: int32(5)}}}
		}
		docs[i] = bson.D{
			{Key: "_id", Value: fmt.Sprintf("doc-%04d", i)},
			{Key: "val", Value: val},
			{Key: "n", Value: int32(i)},
			{Key: "tags", Value: tags},
			{Key: "items", Value: items},
			{Key: "score", Value: int32(i * 10)},
			{Key: "payload", Value: fmt.Sprintf("heavy-payload-%04d", i)},
		}
	}
	if _, err := coll.InsertMany(ctx, docs); err != nil {
		t.Fatalf("InsertMany: %v", err)
	}

	cases := []struct {
		name  string
		match bson.D
		want  []string
	}{
		{
			name:  "type",
			match: bson.D{{Key: "val", Value: bson.D{{Key: "$type", Value: "string"}}}},
			want:  []string{"doc-0198", "doc-0196", "doc-0194", "doc-0192", "doc-0190"},
		},
		{
			name:  "mod",
			match: bson.D{{Key: "n", Value: bson.D{{Key: "$mod", Value: bson.A{int32(10), int32(7)}}}}},
			want:  []string{"doc-0197", "doc-0187", "doc-0177", "doc-0167", "doc-0157"},
		},
		{
			name:  "all",
			match: bson.D{{Key: "tags", Value: bson.D{{Key: "$all", Value: bson.A{"alpha", "beta"}}}}},
			want:  []string{"doc-0198", "doc-0195", "doc-0192", "doc-0189", "doc-0186"},
		},
		{
			name: "elemMatch",
			match: bson.D{{Key: "items", Value: bson.D{{Key: "$elemMatch", Value: bson.D{
				{Key: "sku", Value: "a"},
				{Key: "qty", Value: bson.D{{Key: "$gt", Value: int32(2)}}},
			}}}}},
			want: []string{"doc-0196", "doc-0192", "doc-0188", "doc-0184", "doc-0180"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pipeline := bson.A{
				bson.D{{Key: "$match", Value: tc.match}},
				bson.D{{Key: "$sort", Value: bson.D{{Key: "score", Value: -1}}}},
				bson.D{{Key: "$limit", Value: 5}},
			}

			var explainDoc bson.M
			err := client.Database("app").RunCommand(ctx, bson.D{
				{Key: "explain", Value: bson.D{
					{Key: "aggregate", Value: "tier2_topn"},
					{Key: "pipeline", Value: pipeline},
					{Key: "cursor", Value: bson.D{}},
				}},
				{Key: "verbosity", Value: "executionStats"},
			}).Decode(&explainDoc)
			if err != nil {
				t.Fatalf("explain: %v", err)
			}
			qp := bsonDocToMap(t, explainDoc["queryPlanner"])
			if qp["treedbQueryRoute"] != "late_materialized_topn" {
				t.Fatalf("treedbQueryRoute = %v, want late_materialized_topn", qp["treedbQueryRoute"])
			}
			es := bsonDocToMap(t, explainDoc["executionStats"])
			rawMat, ok := es["fullDocsMaterialized"]
			if !ok {
				t.Fatalf("executionStats has no fullDocsMaterialized, want a numeric value")
			}
			switch rawMat.(type) {
			case int32, int64, float64:
			default:
				t.Fatalf("fullDocsMaterialized has type %T, want a numeric value", rawMat)
			}
			if got := toInt64Test(rawMat); got != int64(len(tc.want)) {
				t.Fatalf("fullDocsMaterialized = %d, want %d", got, len(tc.want))
			}

			cur, err := coll.Aggregate(ctx, pipeline)
			if err != nil {
				t.Fatalf("Aggregate: %v", err)
			}
			defer cur.Close(ctx)
			var rows []bson.M
			if err := cur.All(ctx, &rows); err != nil {
				t.Fatalf("All: %v", err)
			}
			if len(rows) != len(tc.want) {
				t.Fatalf("got %d rows, want %d", len(rows), len(tc.want))
			}
			for i, wantID := range tc.want {
				if gotID, _ := rows[i]["_id"].(string); gotID != wantID {
					t.Fatalf("row[%d]._id = %q, want %q", i, gotID, wantID)
				}
			}
		})
	}
}

func TestAggregateTier2ReviewRegression_TypeLongTopN_EmptyElemMatch_AllNull(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatBSON,
	})
	defer cleanup()

	ctx := context.Background()
	col := client.Database("qref_reg").Collection("docs")
	_, err := col.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "i32"}, {Key: "n", Value: int32(7)}, {Key: "score", Value: int32(10)}, {Key: "items", Value: bson.A{bson.D{{Key: "k", Value: 1}}}}},
		bson.D{{Key: "_id", Value: "i64"}, {Key: "n", Value: int64(7)}, {Key: "score", Value: int32(20)}, {Key: "items", Value: bson.A{bson.D{{Key: "k", Value: 2}}}}},
		bson.D{{Key: "_id", Value: "missing"}, {Key: "score", Value: int32(30)}},
	})
	if err != nil {
		t.Fatalf("InsertMany: %v", err)
	}

	// 1. $type: "long" with $sort+$limit must match ONLY i64, and $type: "int" must match ONLY i32.
	for _, tc := range []struct {
		typeName string
		wantID   string
	}{
		{"long", "i64"},
		{"int", "i32"},
	} {
		cur, err := col.Aggregate(ctx, bson.A{
			bson.D{{Key: "$match", Value: bson.D{{Key: "n", Value: bson.D{{Key: "$type", Value: tc.typeName}}}}}},
			bson.D{{Key: "$sort", Value: bson.D{{Key: "score", Value: -1}}}},
			bson.D{{Key: "$limit", Value: 5}},
		})
		if err != nil {
			t.Fatalf("Aggregate $type=%s: %v", tc.typeName, err)
		}
		var out []bson.M
		if err := cur.All(ctx, &out); err != nil {
			t.Fatalf("cur.All $type=%s: %v", tc.typeName, err)
		}
		if len(out) != 1 || out[0]["_id"] != tc.wantID {
			t.Fatalf("$type=%s got %v, want [%s]", tc.typeName, out, tc.wantID)
		}
	}

	// 2. Empty $elemMatch $and/$or/$nor must return a clean error (no panic).
	for _, op := range []string{"$and", "$or", "$nor"} {
		_, err := col.Aggregate(ctx, bson.A{
			bson.D{{Key: "$match", Value: bson.D{{Key: "items", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: op, Value: bson.A{}}}}}}}}},
		})
		if err == nil {
			t.Fatalf("expected error for empty $elemMatch %s", op)
		}
	}

	// 3. $elemMatch with {$and: [{}]} must not panic and must match docs with object elements.
	cur, err := col.Aggregate(ctx, bson.A{
		bson.D{{Key: "$match", Value: bson.D{{Key: "items", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$and", Value: bson.A{bson.D{}}}}}}}}}},
	})
	if err != nil {
		t.Fatalf("Aggregate $elemMatch {$and:[{}]}: %v", err)
	}
	var emOut []bson.M
	if err := cur.All(ctx, &emOut); err != nil {
		t.Fatalf("cur.All $elemMatch {$and:[{}]}: %v", err)
	}
	if len(emOut) != 2 {
		t.Fatalf("$elemMatch {$and:[{}]} got %d docs, want 2", len(emOut))
	}

	// 4. $all: [null] matches missing field.
	cur, err = col.Aggregate(ctx, bson.A{
		bson.D{{Key: "$match", Value: bson.D{{Key: "n", Value: bson.D{{Key: "$all", Value: bson.A{nil}}}}}}},
	})
	if err != nil {
		t.Fatalf("Aggregate $all:[null]: %v", err)
	}
	var allOut []bson.M
	if err := cur.All(ctx, &allOut); err != nil {
		t.Fatalf("cur.All $all:[null]: %v", err)
	}
	if len(allOut) != 1 || allOut[0]["_id"] != "missing" {
		t.Fatalf("$all:[null] got %v, want [missing]", allOut)
	}
}

func TestAggregateTier2CodexRegression_NestedTypeLong_WholeArrayAll(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatBSON,
	})
	defer cleanup()

	ctx := context.Background()
	col := client.Database("qref_codex").Collection("docs")
	_, err := col.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "sub32"}, {Key: "sub", Value: bson.D{{Key: "x", Value: int32(7)}}}, {Key: "tags", Value: bson.A{"a", "b"}}},
		bson.D{{Key: "_id", Value: "sub64"}, {Key: "sub", Value: bson.D{{Key: "x", Value: int64(7)}}}, {Key: "tags", Value: bson.A{"b", "a"}}},
	})
	if err != nil {
		t.Fatalf("InsertMany: %v", err)
	}

	// 1. Nested dotted path "sub.x": {$type: "long"} vs "int"
	for _, tc := range []struct {
		typ    string
		wantID string
	}{
		{"long", "sub64"},
		{"int", "sub32"},
	} {
		cur, err := col.Aggregate(ctx, bson.A{
			bson.D{{Key: "$match", Value: bson.D{{Key: "sub.x", Value: bson.D{{Key: "$type", Value: tc.typ}}}}}},
		})
		if err != nil {
			t.Fatalf("Aggregate sub.x $type=%s: %v", tc.typ, err)
		}
		var out []bson.M
		if err := cur.All(ctx, &out); err != nil {
			t.Fatalf("cur.All: %v", err)
		}
		if len(out) != 1 || out[0]["_id"] != tc.wantID {
			t.Fatalf("sub.x $type=%s got %v, want [%s]", tc.typ, out, tc.wantID)
		}
	}

	// 2. Whole-array $all: {tags: {$all: [["a", "b"]]}} matches {tags: ["a", "b"]}
	cur, err := col.Aggregate(ctx, bson.A{
		bson.D{{Key: "$match", Value: bson.D{{Key: "tags", Value: bson.D{{Key: "$all", Value: bson.A{bson.A{"a", "b"}}}}}}}},
	})
	if err != nil {
		t.Fatalf("Aggregate whole-array $all: %v", err)
	}
	var out []bson.M
	if err := cur.All(ctx, &out); err != nil {
		t.Fatalf("cur.All: %v", err)
	}
	if len(out) != 1 || out[0]["_id"] != "sub32" {
		t.Fatalf("whole-array $all got %v, want [sub32]", out)
	}
}

func TestAggregateTier2CodexRound2_DottedArrayBoundaries_Decimal128Mod(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatBSON,
	})
	defer cleanup()

	ctx := context.Background()
	col := client.Database("qref_codex2").Collection("docs")
	d10, err := bson.ParseDecimal128("10")
	if err != nil {
		t.Fatalf("ParseDecimal128: %v", err)
	}
	d11, err := bson.ParseDecimal128("11")
	if err != nil {
		t.Fatalf("ParseDecimal128: %v", err)
	}
	_, err = col.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "obj_leaf"}, {Key: "a", Value: bson.A{bson.D{{Key: "b", Value: bson.D{{Key: "x", Value: int32(1)}}}}}}, {Key: "n", Value: d10}, {Key: "score", Value: int32(10)}},
		bson.D{{Key: "_id", Value: "scalar_leaves"}, {Key: "a", Value: bson.A{bson.D{{Key: "b", Value: int32(1)}}, bson.D{{Key: "b", Value: int32(2)}}}}, {Key: "n", Value: d11}, {Key: "score", Value: int32(20)}},
		bson.D{{Key: "_id", Value: "arr_leaf"}, {Key: "a", Value: bson.A{bson.D{{Key: "b", Value: bson.A{bson.D{{Key: "x", Value: int32(1)}}}}}}}, {Key: "score", Value: int32(30)}},
	})
	if err != nil {
		t.Fatalf("InsertMany: %v", err)
	}

	// 1. Dotted $elemMatch must NOT treat synthesized array of {b: {x: 1}} as an array leaf.
	cur, err := col.Aggregate(ctx, bson.A{
		bson.D{{Key: "$match", Value: bson.D{{Key: "a.b", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "x", Value: int32(1)}}}}}}}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "score", Value: -1}}}},
		bson.D{{Key: "$limit", Value: 5}},
	})
	if err != nil {
		t.Fatalf("Aggregate dotted $elemMatch: %v", err)
	}
	var out []bson.M
	if err := cur.All(ctx, &out); err != nil {
		t.Fatalf("cur.All: %v", err)
	}
	if len(out) != 1 || out[0]["_id"] != "arr_leaf" {
		t.Fatalf("dotted $elemMatch got %v, want [arr_leaf]", out)
	}

	// 2. Dotted $type: "array" must NOT match scalar leaves {a: [{b: 1}, {b: 2}]}.
	cur, err = col.Aggregate(ctx, bson.A{
		bson.D{{Key: "$match", Value: bson.D{{Key: "a.b", Value: bson.D{{Key: "$type", Value: "array"}}}}}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "score", Value: -1}}}},
		bson.D{{Key: "$limit", Value: 5}},
	})
	if err != nil {
		t.Fatalf("Aggregate dotted $type array: %v", err)
	}
	out = nil
	if err := cur.All(ctx, &out); err != nil {
		t.Fatalf("cur.All: %v", err)
	}
	if len(out) != 1 || out[0]["_id"] != "arr_leaf" {
		t.Fatalf("dotted $type array got %v, want [arr_leaf]", out)
	}

	// 3. Decimal128 $mod with $sort+$limit must match d10 without error.
	cur, err = col.Aggregate(ctx, bson.A{
		bson.D{{Key: "$match", Value: bson.D{{Key: "n", Value: bson.D{{Key: "$mod", Value: bson.A{int32(5), int32(0)}}}}}}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "score", Value: -1}}}},
		bson.D{{Key: "$limit", Value: 5}},
	})
	if err != nil {
		t.Fatalf("Aggregate Decimal128 $mod: %v", err)
	}
	out = nil
	if err := cur.All(ctx, &out); err != nil {
		t.Fatalf("cur.All: %v", err)
	}
	if len(out) != 1 || out[0]["_id"] != "obj_leaf" {
		t.Fatalf("Decimal128 $mod got %v, want [obj_leaf]", out)
	}
}

func TestAggregateTier2CodexRound3_Decimal128BigInt_RegexType_DottedAll(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatBSON,
	})
	defer cleanup()

	ctx := context.Background()
	col := client.Database("qref_codex3").Collection("docs")
	bigOdd, err := bson.ParseDecimal128("9007199254740993")
	if err != nil {
		t.Fatalf("ParseDecimal128: %v", err)
	}
	_, err = col.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "bigodd"}, {Key: "n", Value: bigOdd}, {Key: "rx", Value: bson.Regex{Pattern: "abc", Options: "i"}}, {Key: "score", Value: int32(10)}},
		bson.D{{Key: "_id", Value: "nested_arr"}, {Key: "a", Value: bson.A{bson.D{{Key: "b", Value: bson.A{int32(1), int32(3)}}}, bson.D{{Key: "b", Value: bson.A{int32(2), int32(4)}}}}}, {Key: "score", Value: int32(20)}},
	})
	if err != nil {
		t.Fatalf("InsertMany: %v", err)
	}

	// 1. Decimal128("9007199254740993") $mod [2, 1] preserves exact 64-bit integer precision.
	cur, err := col.Aggregate(ctx, bson.A{
		bson.D{{Key: "$match", Value: bson.D{{Key: "n", Value: bson.D{{Key: "$mod", Value: bson.A{int32(2), int32(1)}}}}}}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "score", Value: -1}}}},
		bson.D{{Key: "$limit", Value: 5}},
	})
	if err != nil {
		t.Fatalf("Aggregate bigodd $mod: %v", err)
	}
	var out []bson.M
	if err := cur.All(ctx, &out); err != nil {
		t.Fatalf("cur.All: %v", err)
	}
	if len(out) != 1 || out[0]["_id"] != "bigodd" {
		t.Fatalf("bigodd $mod got %v, want [bigodd]", out)
	}

	// 2. rx: {$type: "regex"} with $sort+$limit succeeds without failing BSON decode.
	cur, err = col.Aggregate(ctx, bson.A{
		bson.D{{Key: "$match", Value: bson.D{{Key: "rx", Value: bson.D{{Key: "$type", Value: "regex"}}}}}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "score", Value: -1}}}},
		bson.D{{Key: "$limit", Value: 5}},
	})
	if err != nil {
		t.Fatalf("Aggregate $type regex: %v", err)
	}
	out = nil
	if err := cur.All(ctx, &out); err != nil {
		t.Fatalf("cur.All: %v", err)
	}
	if len(out) != 1 || out[0]["_id"] != "bigodd" {
		t.Fatalf("$type regex got %v, want [bigodd]", out)
	}

	// 3. Dotted $all: {"a.b": {$all: [[1, 3]]}} matches {a: [{b: [1, 3]}, {b: [2, 4]}]}.
	cur, err = col.Aggregate(ctx, bson.A{
		bson.D{{Key: "$match", Value: bson.D{{Key: "a.b", Value: bson.D{{Key: "$all", Value: bson.A{bson.A{int32(1), int32(3)}}}}}}}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "score", Value: -1}}}},
		bson.D{{Key: "$limit", Value: 5}},
	})
	if err != nil {
		t.Fatalf("Aggregate dotted $all: %v", err)
	}
	out = nil
	if err := cur.All(ctx, &out); err != nil {
		t.Fatalf("cur.All: %v", err)
	}
	if len(out) != 1 || out[0]["_id"] != "nested_arr" {
		t.Fatalf("dotted $all got %v, want [nested_arr]", out)
	}
}

func TestAggregateTier2ReviewRound4_ScalarElemMatch_DocElemMatchDecimal128_AllMix_ModTrunc_TypeArrays(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatBSON,
	})
	defer cleanup()

	ctx := context.Background()
	col := client.Database("qref_review4").Collection("docs")

	dec10, err := bson.ParseDecimal128("10")
	if err != nil {
		t.Fatalf("ParseDecimal128(10): %v", err)
	}
	dec999, err := bson.ParseDecimal128("9.999999999999999999")
	if err != nil {
		t.Fatalf("ParseDecimal128(9.999...): %v", err)
	}

	_, err = col.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "str_elem"}, {Key: "a", Value: bson.A{"z"}}, {Key: "score", Value: int32(10)}},
		bson.D{{Key: "_id", Value: "num_elem"}, {Key: "a", Value: bson.A{int32(20)}}, {Key: "score", Value: int32(20)}},
		bson.D{{Key: "_id", Value: "nested_mod"}, {Key: "a", Value: bson.A{bson.A{int32(1), int32(2)}}}, {Key: "score", Value: int32(30)}},
		bson.D{{Key: "_id", Value: "doc_mod"}, {Key: "items", Value: bson.A{bson.D{{Key: "vals", Value: bson.A{int32(1), int32(2)}}}}}, {Key: "score", Value: int32(35)}},
		bson.D{{Key: "_id", Value: "dec_item"}, {Key: "items", Value: bson.A{bson.D{{Key: "qty", Value: int32(1)}, {Key: "price", Value: dec10}}}}, {Key: "score", Value: int32(40)}},
		bson.D{{Key: "_id", Value: "dec_trunc"}, {Key: "n", Value: dec999}, {Key: "score", Value: int32(50)}},
		bson.D{{Key: "_id", Value: "arr_in_arr"}, {Key: "a", Value: bson.A{bson.A{int32(7)}}}, {Key: "score", Value: int32(60)}},
		bson.D{{Key: "_id", Value: "nested_doc_arr"}, {Key: "a", Value: bson.A{bson.A{bson.D{{Key: "b", Value: int32(7)}}}}}, {Key: "score", Value: int32(70)}},
		bson.D{{Key: "_id", Value: "flat_doc_arr"}, {Key: "a", Value: bson.A{bson.D{{Key: "b", Value: int32(7)}}}}, {Key: "score", Value: int32(80)}},
	})
	if err != nil {
		t.Fatalf("InsertMany: %v", err)
	}

	runTopN := func(name string, match bson.D) []string {
		t.Helper()
		cur, err := col.Aggregate(ctx, bson.A{
			bson.D{{Key: "$match", Value: match}},
			bson.D{{Key: "$sort", Value: bson.D{{Key: "score", Value: -1}}}},
			bson.D{{Key: "$limit", Value: 10}},
		})
		if err != nil {
			t.Fatalf("%s Aggregate: %v", name, err)
		}
		defer cur.Close(ctx)
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("%s All: %v", name, err)
		}
		ids := make([]string, len(rows))
		for i, r := range rows {
			ids[i], _ = r["_id"].(string)
		}
		return ids
	}

	// 1. Codex #1: scalar $elemMatch preserves Mongo range type bracketing ({a: ["z"]} must NOT match $gt: 10).
	if got := runTopN("scalar_elemMatch_gt", bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$gt", Value: int32(10)}}}}}}); len(got) != 1 || got[0] != "num_elem" {
		t.Fatalf("scalar $elemMatch $gt got %v, want [num_elem]", got)
	}

	// 2. Codex #2 / CR #2: scalar $elemMatch $mod must NOT descend into nested sub-arrays ({a: [[1, 2]]}).
	if got := runTopN("scalar_elemMatch_mod", bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$mod", Value: bson.A{int32(2), int32(0)}}}}}}}); len(got) != 1 || got[0] != "num_elem" {
		t.Fatalf("scalar $elemMatch $mod got %v, want [num_elem]", got)
	}
	// Document-mode $elemMatch field $mod still matches array-valued subfields.
	if got := runTopN("doc_elemMatch_mod", bson.D{{Key: "items", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "vals", Value: bson.D{{Key: "$mod", Value: bson.A{int32(2), int32(0)}}}}}}}}}); len(got) != 1 || got[0] != "doc_mod" {
		t.Fatalf("doc $elemMatch $mod got %v, want [doc_mod]", got)
	}

	// 3. Codex #3: document $elemMatch on BSON ignores uninspected Decimal128 fields.
	if got := runTopN("doc_elemMatch_decimal128", bson.D{{Key: "items", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "qty", Value: int32(1)}}}}}}); len(got) != 1 || got[0] != "dec_item" {
		t.Fatalf("doc $elemMatch uninspected Decimal128 got %v, want [dec_item]", got)
	}

	// 4. CR #3: $all mixing $elemMatch and ordinary values is rejected in both Aggregate and Find.
	mixedAllFilter := bson.D{{Key: "items", Value: bson.D{{Key: "$all", Value: bson.A{
		bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "qty", Value: int32(1)}}}},
		int32(7),
	}}}}}
	if cur, err := col.Aggregate(ctx, bson.A{
		bson.D{{Key: "$match", Value: mixedAllFilter}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "score", Value: -1}}}},
		bson.D{{Key: "$limit", Value: 5}},
	}); err == nil {
		var rows []bson.M
		if cerr := cur.All(ctx, &rows); cerr == nil {
			t.Fatalf("expected error for mixed $all/$elemMatch in Aggregate, got %v", rows)
		}
	}
	if cur, err := col.Find(ctx, mixedAllFilter); err == nil {
		var rows []bson.M
		if cerr := cur.All(ctx, &rows); cerr == nil {
			t.Fatalf("expected error for mixed $all/$elemMatch in Find, got %v", rows)
		}
	}

	// 5. CR #5: Decimal128("9.999999999999999999") truncates to 9 (NOT float64 10) for $mod [5, 4].
	if got := runTopN("dec_trunc_mod", bson.D{{Key: "n", Value: bson.D{{Key: "$mod", Value: bson.A{int32(5), int32(4)}}}}}); len(got) != 1 || got[0] != "dec_trunc" {
		t.Fatalf("Decimal128 truncation $mod got %v, want [dec_trunc]", got)
	}

	// 6. CR #6: terminal array index a.0 tests selected element type directly ({a: [[7]]} is array, NOT int).
	if got := runTopN("type_a0_int", bson.D{{Key: "a.0", Value: bson.D{{Key: "$type", Value: "int"}}}}); len(got) != 1 || got[0] != "num_elem" {
		t.Fatalf("a.0 $type int got %v, want [num_elem]", got)
	}
	if got := runTopN("type_a0_array", bson.D{{Key: "a.0", Value: bson.D{{Key: "$type", Value: "array"}}}}); len(got) != 3 {
		t.Fatalf("a.0 $type array got %v, want 3 docs [nested_doc_arr arr_in_arr nested_mod]", got)
	}

	// 7. CR #7: a.b must NOT descend into unindexed nested array ({a: [[{b: 7}]]}); a.0.b MUST match it.
	if got := runTopN("type_ab_int", bson.D{{Key: "a.b", Value: bson.D{{Key: "$type", Value: "int"}}}}); len(got) != 1 || got[0] != "flat_doc_arr" {
		t.Fatalf("a.b $type int got %v, want [flat_doc_arr]", got)
	}
	if got := runTopN("type_a0b_int", bson.D{{Key: "a.0.b", Value: bson.D{{Key: "$type", Value: "int"}}}}); len(got) != 2 {
		t.Fatalf("a.0.b $type int got %v, want 2 docs [flat_doc_arr nested_doc_arr]", got)
	}
}

func TestAggregateTier2ReviewRound5_IDType_StructuralType_NumericArrayStop(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatBSON,
	})
	defer cleanup()

	ctx := context.Background()
	col := client.Database("qref_review5").Collection("docs")

	dec10, err := bson.ParseDecimal128("10")
	if err != nil {
		t.Fatalf("ParseDecimal128(10): %v", err)
	}

	_, err = col.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: int32(7)}, {Key: "score", Value: int32(100)}},
		bson.D{{Key: "_id", Value: int64(8)}, {Key: "score", Value: int32(90)}},
		bson.D{{Key: "_id", Value: "dec_arr"}, {Key: "a", Value: bson.A{dec10}}, {Key: "score", Value: int32(80)}},
		bson.D{{Key: "_id", Value: "dec_obj"}, {Key: "o", Value: bson.D{{Key: "p", Value: dec10}}}, {Key: "score", Value: int32(70)}},
		bson.D{{Key: "_id", Value: "arr_doc_zero"}, {Key: "a", Value: bson.A{bson.D{{Key: "0", Value: int32(10)}, {Key: "1", Value: int32(10)}}}}, {Key: "score", Value: int32(60)}},
		bson.D{{Key: "_id", Value: "arr_int_zero"}, {Key: "a", Value: bson.A{int32(10)}}, {Key: "score", Value: int32(50)}},
	})
	if err != nil {
		t.Fatalf("InsertMany: %v", err)
	}

	runTopN := func(name string, match bson.D) []any {
		t.Helper()
		cur, err := col.Aggregate(ctx, bson.A{
			bson.D{{Key: "$match", Value: match}},
			bson.D{{Key: "$sort", Value: bson.D{{Key: "score", Value: -1}}}},
			bson.D{{Key: "$limit", Value: 10}},
		})
		if err != nil {
			t.Fatalf("%s Aggregate: %v", name, err)
		}
		defer cur.Close(ctx)
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("%s All: %v", name, err)
		}
		ids := make([]any, len(rows))
		for i, r := range rows {
			ids[i] = r["_id"]
		}
		return ids
	}

	// 1. r4804152678: BSON _id preserved for $type predicates.
	if got := runTopN("id_type_int", bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: "int"}}}}); len(got) != 1 || got[0] != int32(7) {
		t.Fatalf("_id $type int got %v, want [7]", got)
	}
	if got := runTopN("id_type_long", bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: "long"}}}}); len(got) != 1 || got[0] != int64(8) {
		t.Fatalf("_id $type long got %v, want [8]", got)
	}

	// 2. r4804152688: structural BSON type checks ($type "array"/"object") do not decode contents.
	if got := runTopN("type_array_dec128", bson.D{{Key: "a", Value: bson.D{{Key: "$type", Value: "array"}}}}); len(got) != 3 || got[0] != "dec_arr" {
		t.Fatalf("a $type array got %v, want [dec_arr arr_doc_zero arr_int_zero]", got)
	}
	if got := runTopN("type_object_dec128", bson.D{{Key: "o", Value: bson.D{{Key: "$type", Value: "object"}}}}); len(got) != 1 || got[0] != "dec_obj" {
		t.Fatalf("o $type object got %v, want [dec_obj]", got)
	}

	// 3. r4804152700: numeric array component stops traversal (no fallback to embedded-doc field "0"/"1").
	if got := runTopN("a0_type_int", bson.D{{Key: "a.0", Value: bson.D{{Key: "$type", Value: "int"}}}}); len(got) != 1 || got[0] != "arr_int_zero" {
		t.Fatalf("a.0 $type int got %v, want [arr_int_zero]", got)
	}
	if got := runTopN("a0_mod_5_0", bson.D{{Key: "a.0", Value: bson.D{{Key: "$mod", Value: bson.A{int32(5), int32(0)}}}}}); len(got) != 2 || got[0] != "dec_arr" || got[1] != "arr_int_zero" {
		t.Fatalf("a.0 $mod [5,0] got %v, want [dec_arr arr_int_zero]", got)
	}
	if got := runTopN("a1_type_int_oob", bson.D{{Key: "a.1", Value: bson.D{{Key: "$type", Value: "int"}}}}); len(got) != 0 {
		t.Fatalf("a.1 $type int got %v, want []", got)
	}
	if got := runTopN("a1_mod_5_0_oob", bson.D{{Key: "a.1", Value: bson.D{{Key: "$mod", Value: bson.A{int32(5), int32(0)}}}}}); len(got) != 0 {
		t.Fatalf("a.1 $mod [5,0] got %v, want []", got)
	}
}

func TestAggregateTier2ReviewFixesRound22(t *testing.T) {
	_, client, cleanup := startOfficialDriverServerWithOptions(t, collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatBSON,
	})
	defer cleanup()

	ctx := context.Background()
	coll := client.Database("app").Collection("tier2_r22")

	docs := []any{
		// Item 1 (Codex P2 r4805294968): {a: [{b: [{"0": 10}]}]}
		bson.D{{Key: "_id", Value: "nested_b_zero_key"}, {Key: "a", Value: bson.A{bson.D{{Key: "b", Value: bson.A{bson.D{{Key: "0", Value: int32(10)}}}}}}}, {Key: "score", Value: int32(100)}},
		// Item 2 (CR 4805322345): {a: [10]} vs {a: {"00": 10}}
		bson.D{{Key: "_id", Value: "arr_zero"}, {Key: "a", Value: bson.A{int32(10)}}, {Key: "score", Value: int32(90)}},
		bson.D{{Key: "_id", Value: "obj_00"}, {Key: "a", Value: bson.D{{Key: "00", Value: int32(10)}}}, {Key: "score", Value: int32(80)}},
		// Item 5 (CR 4805322288): regex field for $match + computed $project
		bson.D{{Key: "_id", Value: "rx_doc"}, {Key: "rx", Value: bson.Regex{Pattern: "^foo", Options: "i"}}, {Key: "score", Value: int32(70)}},
		// Item 8a (CR 4805322320): [<BSON regex>, 20]
		bson.D{{Key: "_id", Value: "rx_and_int"}, {Key: "vals", Value: bson.A{bson.Regex{Pattern: "abc"}, int32(20)}}, {Key: "score", Value: int32(60)}},
		// Item 8b (CR 4805322366): {items: [{meta: {tier: "gold", rx: <BSON regex>}}]}
		bson.D{{Key: "_id", Value: "nested_meta_rx"}, {Key: "items", Value: bson.A{bson.D{{Key: "meta", Value: bson.D{{Key: "tier", Value: "gold"}, {Key: "rx", Value: bson.Regex{Pattern: "abc"}}}}}}}, {Key: "score", Value: int32(50)}},
	}
	if _, err := coll.InsertMany(ctx, docs); err != nil {
		t.Fatalf("InsertMany: %v", err)
	}

	assertFindAggTopNParity := func(t *testing.T, name string, filter bson.D, want []string) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			fcur, err := coll.Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "score", Value: -1}}).SetLimit(10))
			if err != nil {
				t.Fatalf("Find(%s): %v", name, err)
			}
			var frows []bson.M
			if err := fcur.All(ctx, &frows); err != nil {
				t.Fatalf("Find.All(%s): %v", name, err)
			}
			var fids []string
			for _, r := range frows {
				fids = append(fids, fmt.Sprint(r["_id"]))
			}

			pipeline := bson.A{
				bson.D{{Key: "$match", Value: filter}},
				bson.D{{Key: "$sort", Value: bson.D{{Key: "score", Value: -1}}}},
				bson.D{{Key: "$limit", Value: 10}},
			}
			acur, err := coll.Aggregate(ctx, pipeline)
			if err != nil {
				t.Fatalf("Aggregate(%s): %v", name, err)
			}
			var arows []bson.M
			if err := acur.All(ctx, &arows); err != nil {
				t.Fatalf("Aggregate.All(%s): %v", name, err)
			}
			var aids []string
			for _, r := range arows {
				aids = append(aids, fmt.Sprint(r["_id"]))
			}

			if fmt.Sprint(fids) != fmt.Sprint(want) {
				t.Fatalf("Find(%s) got %v, want %v", name, fids, want)
			}
			if fmt.Sprint(aids) != fmt.Sprint(want) {
				t.Fatalf("Aggregate(%s) got %v, want %v (find=%v)", name, aids, want, fids)
			}
		})
	}

	// 1. Codex P2 r4805294968: positional index b.0 must stop before embedded-doc fan-out for key "0".
	assertFindAggTopNParity(t, "codex_p2_elemMatch_b0_stops_positional",
		bson.D{{Key: "a", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "b.0", Value: bson.D{{Key: "$gt", Value: int32(5)}}}}}}}},
		nil,
	)

	// 2. CR 4805322345: "00" is NOT array index 0.
	assertFindAggTopNParity(t, "leading_zero_00_type_int",
		bson.D{{Key: "a.00", Value: bson.D{{Key: "$type", Value: "int"}}}},
		[]string{"obj_00"},
	)
	assertFindAggTopNParity(t, "leading_zero_00_mod_5_0",
		bson.D{{Key: "a.00", Value: bson.D{{Key: "$mod", Value: bson.A{int32(5), int32(0)}}}}},
		[]string{"obj_00"},
	)

	// 5. CR 4805322288: $match {rx: {$type: "regex"}} + computed $project succeeds.
	t.Run("type_regex_with_computed_project", func(t *testing.T) {
		pipeline := bson.A{
			bson.D{{Key: "$match", Value: bson.D{{Key: "rx", Value: bson.D{{Key: "$type", Value: "regex"}}}}}},
			bson.D{{Key: "$project", Value: bson.D{{Key: "matched", Value: bson.D{{Key: "$literal", Value: true}}}}}},
		}
		cur, err := coll.Aggregate(ctx, pipeline)
		if err != nil {
			t.Fatalf("Aggregate $type regex + computed $project: %v", err)
		}
		defer cur.Close(ctx)
		var rows []bson.M
		if err := cur.All(ctx, &rows); err != nil {
			t.Fatalf("All: %v", err)
		}
		if len(rows) != 1 || rows[0]["_id"] != "rx_doc" || rows[0]["matched"] != true {
			t.Fatalf("got %+v, want [{_id:rx_doc matched:true}]", rows)
		}
	})

	// 8a. CR 4805322320: scalar $elemMatch skips non-matching regex in [<regex>, 20].
	assertFindAggTopNParity(t, "scalar_elemMatch_regex_and_int_gt10",
		bson.D{{Key: "vals", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$gt", Value: int32(10)}}}}}},
		[]string{"rx_and_int"},
	)

	// 8b. CR 4805322366: doc $elemMatch skips unreferenced nested regex meta.rx.
	assertFindAggTopNParity(t, "doc_elemMatch_nested_meta_tier_skips_rx",
		bson.D{{Key: "items", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "meta.tier", Value: "gold"}}}}}},
		[]string{"nested_meta_rx"},
	)
}
