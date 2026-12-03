package mongogateway

import (
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestCoveringCountAndDistinctParity(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	docs := make(bson.A, 0, 200)
	for i := 0; i < 200; i++ {
		docs = append(docs, bson.D{
			{Key: "_id", Value: int32(i)},
			{Key: "age", Value: int64(20 + (i % 15))},
			{Key: "city", Value: []string{"hnl", "sfo", "nyc", "sea"}[i%4]},
		})
	}
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "indexed"},
		{Key: "documents", Value: docs},
		{Key: "$db", Value: "covdb"},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "unindexed"},
		{Key: "documents", Value: docs},
		{Key: "$db", Value: "covdb"},
	}))
	assertOK(t, serveCommand(t, server, 3, bson.D{
		{Key: "createIndexes", Value: "indexed"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "age", Value: int32(1)}}}, {Key: "name", Value: "age_1"}},
			bson.D{{Key: "key", Value: bson.D{{Key: "city", Value: int32(1)}}}, {Key: "name", Value: "city_1"}},
		}},
		{Key: "$db", Value: "covdb"},
	}))

	// 1. Count parity: equality + range + skip/limit.
	countQueries := []bson.D{
		{{Key: "age", Value: int64(25)}},
		{{Key: "age", Value: bson.D{{Key: "$gte", Value: int64(22)}, {Key: "$lte", Value: int64(27)}}}},
		{{Key: "city", Value: "hnl"}},
	}
	for i, q := range countQueries {
		gotIdx := serveCommand(t, server, int32(10+i), bson.D{{Key: "count", Value: "indexed"}, {Key: "query", Value: q}, {Key: "$db", Value: "covdb"}})
		gotRaw := serveCommand(t, server, int32(20+i), bson.D{{Key: "count", Value: "unindexed"}, {Key: "query", Value: q}, {Key: "$db", Value: "covdb"}})
		assertOK(t, gotIdx)
		assertOK(t, gotRaw)
		nIdx, _ := gotIdx.Lookup("n").AsInt64OK()
		nRaw, _ := gotRaw.Lookup("n").AsInt64OK()
		if nIdx != nRaw {
			t.Fatalf("count query %d mismatch: indexed=%d unindexed=%d", i, nIdx, nRaw)
		}
	}

	// 2. Aggregate CountDocuments shape parity.
	aggIdx := serveCommand(t, server, 30, bson.D{
		{Key: "aggregate", Value: "indexed"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$match", Value: bson.D{{Key: "age", Value: int64(25)}}}},
			bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: int32(1)}, {Key: "n", Value: bson.D{{Key: "$sum", Value: int32(1)}}}}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "covdb"},
	})
	assertOK(t, aggIdx)
	batch := cursorFirstBatch(t, aggIdx)
	if len(batch) != 1 {
		t.Fatalf("expected 1 count doc, got %d", len(batch))
	}
	aggN, _ := batch[0].Lookup("n").AsInt64OK()
	if aggN != 13 {
		t.Fatalf("aggregate countDocuments got %d want 13", aggN)
	}

	// 3. Distinct parity: unfiltered and range-filtered on indexed scalar fields.
	distIdx := serveCommand(t, server, 40, bson.D{{Key: "distinct", Value: "indexed"}, {Key: "key", Value: "age"}, {Key: "$db", Value: "covdb"}})
	distRaw := serveCommand(t, server, 41, bson.D{{Key: "distinct", Value: "unindexed"}, {Key: "key", Value: "age"}, {Key: "$db", Value: "covdb"}})
	assertOK(t, distIdx)
	assertOK(t, distRaw)
	valsIdx, _ := distIdx.Lookup("values").ArrayOK()
	valsRaw, _ := distRaw.Lookup("values").ArrayOK()
	elemsIdx, _ := valsIdx.Values()
	elemsRaw, _ := valsRaw.Values()
	if len(elemsIdx) != len(elemsRaw) || len(elemsIdx) != 15 {
		t.Fatalf("distinct age len mismatch: indexed=%d unindexed=%d want 15", len(elemsIdx), len(elemsRaw))
	}
}

func TestCoveringCountAndDistinctMixedTypeBSONBracketing(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	docs := bson.A{
		bson.D{{Key: "_id", Value: int32(1)}, {Key: "age", Value: int64(15)}},
		bson.D{{Key: "_id", Value: int32(2)}, {Key: "age", Value: int64(25)}},
		bson.D{{Key: "_id", Value: int32(3)}, {Key: "age", Value: "hello"}},
		bson.D{{Key: "_id", Value: int32(4)}, {Key: "age", Value: true}},
	}
	for _, coll := range []string{"indexed", "unindexed"} {
		assertOK(t, serveCommand(t, server, 1, bson.D{
			{Key: "insert", Value: coll},
			{Key: "documents", Value: docs},
			{Key: "$db", Value: "mixdb"},
		}))
	}
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "createIndexes", Value: "indexed"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "age", Value: int32(1)}}}, {Key: "name", Value: "age_1"}},
		}},
		{Key: "$db", Value: "mixdb"},
	}))

	// One-sided numeric ranges must NOT match strings or booleans on BSON v2 indexes.
	queries := []struct {
		name  string
		query bson.D
		want  int64
	}{
		{name: "gte_20", query: bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: int64(20)}}}}, want: 1},
		{name: "lt_20", query: bson.D{{Key: "age", Value: bson.D{{Key: "$lt", Value: int64(20)}}}}, want: 1},
		{name: "between_10_30", query: bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: int64(10)}, {Key: "$lte", Value: int64(30)}}}}, want: 2},
		{name: "gte_string", query: bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: "a"}}}}, want: 1},
	}
	for i, tc := range queries {
		gotIdx := serveCommand(t, server, int32(10+i), bson.D{{Key: "count", Value: "indexed"}, {Key: "query", Value: tc.query}, {Key: "$db", Value: "mixdb"}})
		gotRaw := serveCommand(t, server, int32(20+i), bson.D{{Key: "count", Value: "unindexed"}, {Key: "query", Value: tc.query}, {Key: "$db", Value: "mixdb"}})
		assertOK(t, gotIdx)
		assertOK(t, gotRaw)
		nIdx, _ := gotIdx.Lookup("n").AsInt64OK()
		nRaw, _ := gotRaw.Lookup("n").AsInt64OK()
		if nIdx != tc.want || nIdx != nRaw {
			t.Fatalf("%s: count indexed=%d unindexed=%d want=%d", tc.name, nIdx, nRaw, tc.want)
		}
	}

	// Distinct with one-sided numeric range must return only [25], matching unindexed.
	distIdx := serveCommand(t, server, 30, bson.D{
		{Key: "distinct", Value: "indexed"},
		{Key: "key", Value: "age"},
		{Key: "query", Value: bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: int64(20)}}}}},
		{Key: "$db", Value: "mixdb"},
	})
	distRaw := serveCommand(t, server, 31, bson.D{
		{Key: "distinct", Value: "unindexed"},
		{Key: "key", Value: "age"},
		{Key: "query", Value: bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: int64(20)}}}}},
		{Key: "$db", Value: "mixdb"},
	})
	assertOK(t, distIdx)
	assertOK(t, distRaw)
	valsIdx, _ := distIdx.Lookup("values").ArrayOK()
	valsRaw, _ := distRaw.Lookup("values").ArrayOK()
	elemsIdx, _ := valsIdx.Values()
	elemsRaw, _ := valsRaw.Values()
	if len(elemsIdx) != 1 || len(elemsRaw) != 1 {
		t.Fatalf("distinct mixed-type gte_20 len indexed=%d unindexed=%d want 1", len(elemsIdx), len(elemsRaw))
	}
	if v, _ := elemsIdx[0].AsInt64OK(); v != 25 {
		t.Fatalf("distinct mixed-type gte_20 val=%v want 25", elemsIdx[0])
	}
}

func TestCoveringCountLimitAndMaxScanStopEarly(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	docs := make(bson.A, 0, 50)
	for i := 0; i < 50; i++ {
		docs = append(docs, bson.D{
			{Key: "_id", Value: int32(i)},
			{Key: "age", Value: int64(25)},
		})
	}
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "bounded"},
		{Key: "documents", Value: docs},
		{Key: "$db", Value: "bnddb"},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "createIndexes", Value: "bounded"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "age", Value: int32(1)}}}, {Key: "name", Value: "age_1"}},
		}},
		{Key: "$db", Value: "bnddb"},
	}))

	// With MaxFindScanDocuments=5, a limited count (limit=2) succeeds by stopping early,
	// while an unbounded count over 50 matching entries fails closed with BadValue.
	server.MaxFindScanDocuments = 5
	limited := serveCommand(t, server, 3, bson.D{
		{Key: "count", Value: "bounded"},
		{Key: "query", Value: bson.D{{Key: "age", Value: int64(25)}}},
		{Key: "limit", Value: int32(2)},
		{Key: "$db", Value: "bnddb"},
	})
	assertOK(t, limited)
	if n, _ := limited.Lookup("n").AsInt64OK(); n != 2 {
		t.Fatalf("limited covering count got %d want 2", n)
	}

	unbounded := serveCommand(t, server, 4, bson.D{
		{Key: "count", Value: "bounded"},
		{Key: "query", Value: bson.D{{Key: "age", Value: int64(25)}}},
		{Key: "$db", Value: "bnddb"},
	})
	assertCommandError(t, unbounded, "BadValue")
}

func TestCoveringDistinctLegacyTypedIndexPreservesNull(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	// Create a collection with a legacy IndexValueInt64 index (which omits null entries).
	if _, err := server.Collections.CreateCollection(&collections.CollectionMeta{
		Name:    "legacydb.items",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		Indexes: []collections.IndexDefinition{
			{Name: "v_1", Field: "v", ValueType: collections.IndexValueInt64},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: int32(1)}, {Key: "v", Value: int64(1)}},
			bson.D{{Key: "_id", Value: int32(2)}, {Key: "v", Value: nil}},
		}},
		{Key: "$db", Value: "legacydb"},
	}))

	dist := serveCommand(t, server, 2, bson.D{
		{Key: "distinct", Value: "items"},
		{Key: "key", Value: "v"},
		{Key: "$db", Value: "legacydb"},
	})
	assertOK(t, dist)
	vals, ok := dist.Lookup("values").ArrayOK()
	if !ok {
		t.Fatalf("expected values array, got %s", dist)
	}
	elems, err := vals.Values()
	if err != nil {
		t.Fatalf("values.Values: %v", err)
	}
	if len(elems) != 2 {
		t.Fatalf("expected 2 distinct values ([1, null]) on legacy typed index, got %d: %v", len(elems), elems)
	}
}

func TestCoveringDistinctPreservesTimestampAndNumericBSONTypes(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "typed"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: int32(1)}, {Key: "ts", Value: bson.Timestamp{T: 100, I: 1}}, {Key: "dbl", Value: float64(1.5)}, {Key: "i32", Value: int32(5)}},
			bson.D{{Key: "_id", Value: int32(2)}, {Key: "ts", Value: bson.Timestamp{T: 100, I: 2}}, {Key: "dbl", Value: float64(2.25)}, {Key: "i32", Value: int32(7)}},
		}},
		{Key: "$db", Value: "typeddb"},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "createIndexes", Value: "typed"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "ts", Value: int32(1)}}}, {Key: "name", Value: "ts_1"}},
			bson.D{{Key: "key", Value: bson.D{{Key: "dbl", Value: int32(1)}}}, {Key: "name", Value: "dbl_1"}},
			bson.D{{Key: "key", Value: bson.D{{Key: "i32", Value: int32(1)}}}, {Key: "name", Value: "i32_1"}},
		}},
		{Key: "$db", Value: "typeddb"},
	}))

	// 1. BSON Timestamp must preserve TypeTimestamp and distinct increments on covering path.
	tsDist := serveCommand(t, server, 3, bson.D{{Key: "distinct", Value: "typed"}, {Key: "key", Value: "ts"}, {Key: "$db", Value: "typeddb"}})
	assertOK(t, tsDist)
	tsArr, _ := tsDist.Lookup("values").ArrayOK()
	tsVals, _ := tsArr.Values()
	if len(tsVals) != 2 {
		t.Fatalf("expected 2 distinct timestamps, got %d: %v", len(tsVals), tsVals)
	}
	for i, v := range tsVals {
		if v.Type != bson.TypeTimestamp {
			t.Fatalf("ts[%d] type=%s want timestamp", i, v.Type)
		}
		sec, inc, ok := v.TimestampOK()
		if !ok || sec != 100 || inc != uint32(i+1) {
			t.Fatalf("ts[%d]=(%d,%d) ok=%v want (100,%d)", i, sec, inc, ok, i+1)
		}
	}

	// 2. Indexed double must remain bson.TypeDouble (not Decimal128).
	dblDist := serveCommand(t, server, 4, bson.D{{Key: "distinct", Value: "typed"}, {Key: "key", Value: "dbl"}, {Key: "$db", Value: "typeddb"}})
	assertOK(t, dblDist)
	dblArr, _ := dblDist.Lookup("values").ArrayOK()
	dblVals, _ := dblArr.Values()
	if len(dblVals) != 2 {
		t.Fatalf("expected 2 distinct doubles, got %d", len(dblVals))
	}
	for i, v := range dblVals {
		if v.Type != bson.TypeDouble {
			t.Fatalf("dbl[%d] type=%s want double", i, v.Type)
		}
	}

	// 3. Indexed int32 must remain bson.TypeInt32 (not widened to int64).
	i32Dist := serveCommand(t, server, 5, bson.D{{Key: "distinct", Value: "typed"}, {Key: "key", Value: "i32"}, {Key: "$db", Value: "typeddb"}})
	assertOK(t, i32Dist)
	i32Arr, _ := i32Dist.Lookup("values").ArrayOK()
	i32Vals, _ := i32Arr.Values()
	if len(i32Vals) != 2 {
		t.Fatalf("expected 2 distinct int32s, got %d", len(i32Vals))
	}
	for i, v := range i32Vals {
		if v.Type != bson.TypeInt32 {
			t.Fatalf("i32[%d] type=%s want int32", i, v.Type)
		}
	}

	// 4. Legacy IndexValueDouble index storing int32 must preserve bson.TypeInt32
	// on filtered distinct rather than widening to double.
	if _, err := server.Collections.CreateCollection(&collections.CollectionMeta{
		Name:    "typeddb.legacy_dbl",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		Indexes: []collections.IndexDefinition{
			{Name: "v_1", Field: "v", ValueType: collections.IndexValueDouble},
		},
	}); err != nil {
		t.Fatalf("CreateCollection legacy_dbl: %v", err)
	}
	assertOK(t, serveCommand(t, server, 6, bson.D{
		{Key: "insert", Value: "legacy_dbl"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: int32(1)}, {Key: "v", Value: int32(5)}},
		}},
		{Key: "$db", Value: "typeddb"},
	}))
	legDist := serveCommand(t, server, 7, bson.D{
		{Key: "distinct", Value: "legacy_dbl"},
		{Key: "key", Value: "v"},
		{Key: "query", Value: bson.D{{Key: "v", Value: float64(5.0)}}},
		{Key: "$db", Value: "typeddb"},
	})
	assertOK(t, legDist)
	legArr, _ := legDist.Lookup("values").ArrayOK()
	legVals, _ := legArr.Values()
	if len(legVals) != 1 || legVals[0].Type != bson.TypeInt32 {
		t.Fatalf("legacy IndexValueDouble distinct values=%v want single int32(5)", legVals)
	}
	if v, ok := legVals[0].Int32OK(); !ok || v != 5 {
		t.Fatalf("legacy IndexValueDouble distinct value=%v ok=%v want 5", v, ok)
	}
}

func TestCoveringDistinctSkipsExplicitMultiKeyIndex(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	if _, err := server.Collections.CreateCollection(&collections.CollectionMeta{
		Name: "mkdb.docs",
		Options: collections.CollectionOptions{
			DocumentFormat:          collections.DocumentFormatBSON,
			AllowArrayValuesInIndex: false,
		},
		Indexes: []collections.IndexDefinition{
			{Name: "tag_1", Field: "tag", ValueType: collections.IndexValueBSONOrderedV2, MultiKey: true},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "docs"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: int32(1)}, {Key: "tag", Value: bson.A{"a", "b"}}},
		}},
		{Key: "$db", Value: "mkdb"},
	}))

	dist := serveCommand(t, server, 2, bson.D{
		{Key: "distinct", Value: "docs"},
		{Key: "key", Value: "tag"},
		{Key: "query", Value: bson.D{{Key: "tag", Value: "a"}}},
		{Key: "$db", Value: "mkdb"},
	})
	assertOK(t, dist)
	arr, _ := dist.Lookup("values").ArrayOK()
	vals, _ := arr.Values()
	if len(vals) != 2 {
		t.Fatalf("filtered distinct on explicit MultiKey index got %d values (%v), want 2 ([a, b])", len(vals), vals)
	}
}
