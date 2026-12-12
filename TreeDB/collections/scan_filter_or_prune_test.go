package collections

import (
	"context"
	"fmt"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestOrUnionPrunesContradictedNotBranch(t *testing.T) {
	mgr, cleanup := openTestCollectionManagerForTier1(t, true)
	defer cleanup()
	col := createTier2TestCollection(t, mgr, &CollectionMeta{
		Name: "or_neg_prune",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatBSON,
		},
		Indexes: []IndexDefinition{
			{Name: "age_1", Field: "age", ValueType: IndexValueBSONOrderedV2},
		},
	})
	const n = 2000
	ids := make([][]byte, n)
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("doc-%06d", i))
		raw, err := bson.Marshal(bson.D{
			{Key: "_id", Value: string(ids[i])},
			{Key: "age", Value: int32(18 + (i % 67))},
			{Key: "active", Value: i%2 == 0},
			{Key: "profile", Value: bson.D{{Key: "rank", Value: int64(i % 1000)}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		docs[i] = raw
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatal(err)
	}
	// Verify branch 0 (age == 18) is pruned by Not(age < 20), returning only branch 1 (age == 45).
	filter := DocumentFilter{
		Or: []DocumentFilter{
			{Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(18)}, {Field: "active", Op: FilterOpEq, Value: FieldBool(true)}}},
			{Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(45)}, {Field: "active", Op: FilterOpNe, Value: FieldBool(false)}}},
		},
		Not: &DocumentFilter{
			Predicates: []FieldPredicate{{Field: "age", Op: FilterOpLt, Value: FieldInt64(20)}},
		},
		Nor: []DocumentFilter{
			{Predicates: []FieldPredicate{{Field: "profile.rank", Op: FilterOpEq, Value: FieldInt64(0)}}},
		},
		Predicates: []FieldPredicate{
			{Field: "profile.rank", Op: FilterOpNin, Values: []FieldValue{FieldInt64(1), FieldInt64(2)}},
			{Field: "nonexistent_tier2_field", Op: FilterOpExists, Value: FieldBool(false)},
		},
	}
	branches, allEmpty, ok := planFilterIndexUnion(col.MetaView(), filter, 10000)
	if !ok || allEmpty || len(branches) != 1 {
		t.Fatalf("expected 1 surviving branch after pruning age==18, got ok=%v allEmpty=%v len=%d", ok, allEmpty, len(branches))
	}
	recs, _, err := col.ScanDocumentsByFilter(context.Background(), filter, 128, 10000)
	if err != nil {
		t.Fatalf("ScanDocumentsByFilter: %v", err)
	}
	if len(recs) == 0 {
		t.Fatalf("expected matching records from age==45 branch")
	}
}

func BenchmarkTier2OrNegationScanFilter100K(b *testing.B) {
	mgr, cleanup := openTestCollectionManagerForTier1(b, true)
	defer cleanup()
	col := createTier2TestCollection(b, mgr, &CollectionMeta{
		Name: "or_neg_bench",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatBSON,
		},
		Indexes: []IndexDefinition{
			{Name: "age_1", Field: "age", ValueType: IndexValueBSONOrderedV2},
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
			raw, err := bson.Marshal(bson.D{
				{Key: "_id", Value: string(ids[i])},
				{Key: "age", Value: int32(18 + (id % 67))},
				{Key: "active", Value: id%2 == 0},
				{Key: "profile", Value: bson.D{{Key: "rank", Value: int64(id % 1000)}}},
			})
			if err != nil {
				b.Fatal(err)
			}
			docs[i] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatal(err)
		}
	}
	if err := col.Flush(); err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ageA := int64(18 + (i % 20))
		ageB := int64(45 + (i % 20))
		filter := DocumentFilter{
			Or: []DocumentFilter{
				{Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(ageA)}, {Field: "active", Op: FilterOpEq, Value: FieldBool(true)}}},
				{Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(ageB)}, {Field: "active", Op: FilterOpNe, Value: FieldBool(false)}}},
			},
			Not: &DocumentFilter{
				Predicates: []FieldPredicate{{Field: "age", Op: FilterOpLt, Value: FieldInt64(20)}},
			},
			Nor: []DocumentFilter{
				{Predicates: []FieldPredicate{{Field: "profile.rank", Op: FilterOpEq, Value: FieldInt64(int64(i % 10))}}},
			},
			Predicates: []FieldPredicate{
				{Field: "profile.rank", Op: FilterOpNin, Values: []FieldValue{FieldInt64(int64((i + 1) % 10)), FieldInt64(int64((i + 2) % 10))}},
				{Field: "nonexistent_tier2_field", Op: FilterOpExists, Value: FieldBool(false)},
			},
		}
		recs, _, err := col.ScanDocumentsByFilter(ctx, filter, 128, n)
		if err != nil || len(recs) != 128 {
			b.Fatalf("op=%d ageA=%d ageB=%d len=%d err=%v", i, ageA, ageB, len(recs), err)
		}
	}
}
