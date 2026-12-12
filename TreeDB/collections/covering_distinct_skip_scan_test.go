package collections

import (
	"context"
	"fmt"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestCoveringDistinctSkipScanCorrectness(t *testing.T) {
	mgr, cleanup := openTestCollectionManagerForTier1(t, false)
	defer cleanup()
	col := createTier2TestCollection(t, mgr, &CollectionMeta{
		Name: "distinct_skip_scan",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatBSON,
		},
		Indexes: []IndexDefinition{
			{Name: "age_v2", Field: "age", ValueType: IndexValueBSONOrderedV2},
			{Name: "age_int64", Field: "age", ValueType: IndexValueInt64},
			{Name: "city_v2", Field: "city", ValueType: IndexValueBSONOrderedV2},
			{Name: "city_desc", Components: []IndexComponent{{Field: "city", Direction: -1}}, ValueType: IndexValueBSONOrderedV2},
			{Name: "city_age", Components: []IndexComponent{{Field: "city", Direction: 1}, {Field: "age", Direction: 1}}, ValueType: IndexValueBSONOrderedV2},
		},
	})
	const n = 5000
	cities := []string{"austin", "boston", "chicago", "denver"}
	ids := make([][]byte, n)
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("doc-%06d", i))
		docs[i] = b1MarshalDoc(t, DocumentFormatBSON, map[string]any{
			"_id":  string(ids[i]),
			"age":  int32(18 + (i % 67)),
			"city": cities[i%len(cities)],
		})
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	ctx := context.Background()

	// 1. Range [25, 35] on BSONOrderedV2 and Int64: exactly 11 distinct values, scanned <= 12 entries (NOT ~820!).
	for _, idxName := range []string{"age_v2", "age_int64"} {
		res, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
			IndexName: idxName,
			Kind:      CoveringIndexQueryDistinct,
			Lower:     IndexRangeBound{Value: int64(25), Inclusive: true},
			Upper:     IndexRangeBound{Value: int64(35), Inclusive: true},
		})
		if err != nil {
			t.Fatalf("%s distinct: %v", idxName, err)
		}
		if len(res.DistinctValues) != 11 {
			t.Fatalf("%s distinct len=%d want 11 (%+v)", idxName, len(res.DistinctValues), res.DistinctValues)
		}
		if res.Diagnostics.IndexEntriesScanned > 12 {
			t.Fatalf("%s expected skip-scan <=12 entries, scanned %d", idxName, res.Diagnostics.IndexEntriesScanned)
		}
		for i := 0; i < 11; i++ {
			if res.DistinctValues[i].Int64 != int64(25+i) {
				t.Fatalf("%s val[%d]=%+v want %d", idxName, i, res.DistinctValues[i], 25+i)
			}
		}
	}

	// 2. Ascending & descending string indexes.
	ascRes, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
		IndexName: "city_v2",
		Kind:      CoveringIndexQueryDistinct,
	})
	if err != nil || len(ascRes.DistinctValues) != 4 || ascRes.Diagnostics.IndexEntriesScanned > 5 {
		t.Fatalf("city_v2 distinct=%+v diag=%+v err=%v", ascRes.DistinctValues, ascRes.Diagnostics, err)
	}
	descRes, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
		IndexName: "city_desc",
		Kind:      CoveringIndexQueryDistinct,
	})
	if err != nil || len(descRes.DistinctValues) != 4 || descRes.Diagnostics.IndexEntriesScanned > 5 {
		t.Fatalf("city_desc distinct=%+v diag=%+v err=%v", descRes.DistinctValues, descRes.Diagnostics, err)
	}
	if descRes.DistinctValues[0].String != "denver" || descRes.DistinctValues[3].String != "austin" {
		t.Fatalf("city_desc order mismatch: %+v", descRes.DistinctValues)
	}

	// 3. Compound prefix (city="boston") distinct on component 1 (age).
	compRes, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
		IndexName:       "city_age",
		Kind:            CoveringIndexQueryDistinct,
		Prefix:          []any{"boston"},
		Lower:           IndexRangeBound{Value: int64(25), Inclusive: true},
		Upper:           IndexRangeBound{Value: int64(35), Inclusive: true},
		TargetComponent: 1,
	})
	if err != nil || len(compRes.DistinctValues) != 11 || compRes.Diagnostics.IndexEntriesScanned > 12 {
		t.Fatalf("city_age distinct=%d diag=%+v err=%v", len(compRes.DistinctValues), compRes.Diagnostics, err)
	}
}

func BenchmarkCoveringDistinctSkipScan100K(b *testing.B) {
	mgr, cleanup := openTestCollectionManagerForTier1(b, false)
	defer cleanup()
	col := createTier2TestCollection(b, mgr, &CollectionMeta{
		Name: "distinct_skip_bench",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatBSON,
		},
		Indexes: []IndexDefinition{
			{Name: "age_v2", Field: "age", ValueType: IndexValueBSONOrderedV2},
		},
	})
	const n = 100000
	const batch = 10000
	for start := 0; start < n; start += batch {
		ids := make([][]byte, batch)
		docs := make([][]byte, batch)
		for i := 0; i < batch; i++ {
			id := start + i
			ids[i] = []byte(fmt.Sprintf("doc-%07d", id))
			raw, err := bson.Marshal(bson.D{{Key: "_id", Value: string(ids[i])}, {Key: "age", Value: int32(18 + (id % 67))}})
			if err != nil {
				b.Fatal(err)
			}
			docs[i] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch: %v", err)
		}
	}
	ctx := context.Background()
	req := CoveringIndexQueryRequest{
		IndexName: "age_v2",
		Kind:      CoveringIndexQueryDistinct,
		Lower:     IndexRangeBound{Value: int64(25), Inclusive: true},
		Upper:     IndexRangeBound{Value: int64(35), Inclusive: true},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := col.RunCoveringIndexQuery(ctx, req)
		if err != nil || len(res.DistinctValues) != 11 {
			b.Fatalf("distinct failed: len=%d err=%v", len(res.DistinctValues), err)
		}
	}
}

func BenchmarkCoveringDistinctSkipScan100KPersisted(b *testing.B) {
	for _, native := range []bool{false, true} {
		name := "legacy"
		if native {
			name = "native"
		}
		b.Run(name, func(b *testing.B) {
			mgr, cleanup := openTestCollectionManagerForTier1(b, native)
			defer cleanup()
			col := createTier2TestCollection(b, mgr, &CollectionMeta{
				Name: "distinct_skip_bench_" + name,
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatBSON,
				},
				Indexes: []IndexDefinition{
					{Name: "age_v2", Field: "age", ValueType: IndexValueBSONOrderedV2},
				},
			})
			const n = 100000
			const batch = 10000
			for start := 0; start < n; start += batch {
				ids := make([][]byte, batch)
				docs := make([][]byte, batch)
				for i := 0; i < batch; i++ {
					id := start + i
					ids[i] = []byte(fmt.Sprintf("doc-%07d", id))
					raw, err := bson.Marshal(bson.D{{Key: "_id", Value: string(ids[i])}, {Key: "age", Value: int32(18 + (id % 67))}})
					if err != nil {
						b.Fatal(err)
					}
					docs[i] = raw
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					b.Fatalf("InsertBatch: %v", err)
				}
			}
			if err := col.Flush(); err != nil {
				b.Fatalf("FlushBufferedWrites: %v", err)
			}
			ctx := context.Background()
			req := CoveringIndexQueryRequest{
				IndexName: "age_v2",
				Kind:      CoveringIndexQueryDistinct,
				Lower:     IndexRangeBound{Value: int64(25), Inclusive: true},
				Upper:     IndexRangeBound{Value: int64(35), Inclusive: true},
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := col.RunCoveringIndexQuery(ctx, req)
				if err != nil || len(res.DistinctValues) != 11 {
					b.Fatalf("distinct failed: len=%d err=%v", len(res.DistinctValues), err)
				}
			}
		})
	}
}
