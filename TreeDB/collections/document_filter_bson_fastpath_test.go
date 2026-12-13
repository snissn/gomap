package collections

import (
	"fmt"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

func TestCompiledDocumentFilter_BSONFastPathsAndOrdering(t *testing.T) {
	f := DocumentFilter{
		Predicates: []FieldPredicate{
			{Field: "tags", Op: FilterOpAll, Values: []FieldValue{FieldString("hnl"), FieldString("b0")}},
			{Field: "tags", Op: FilterOpSize, Value: FieldInt64(2)},
			{Field: "tags", Op: FilterOpType, Value: FieldString("array")},
			{Field: "age", Op: FilterOpMod, ModDivisor: 3, ModRemainder: 1},
		},
	}
	cf, err := compileDocumentFilter(f)
	if err != nil {
		t.Fatalf("compileDocumentFilter: %v", err)
	}
	wantFields := []string{"age", "tags", "tags", "tags"}
	wantOps := []FilterOp{FilterOpMod, FilterOpType, FilterOpSize, FilterOpAll}
	for i := range cf.predicates {
		if cf.predicates[i].field != wantFields[i] || cf.predicates[i].op != wantOps[i] {
			t.Fatalf("pred[%d]=(%s,%d) want (%s,%d)", i, cf.predicates[i].field, cf.predicates[i].op, wantFields[i], wantOps[i])
		}
	}
	if !cf.predicates[3].allPureStrings {
		t.Fatal("expected allPureStrings=true")
	}

	mkDoc := func(age int32, tags bson.A) bsoncore.Document {
		raw, err := bson.Marshal(bson.D{
			{Key: "_id", Value: "u1"},
			{Key: "age", Value: age},
			{Key: "extra", Value: "pad"},
			{Key: "tags", Value: tags},
		})
		if err != nil {
			t.Fatal(err)
		}
		return bsoncore.Document(raw)
	}

	if ok, err := cf.matchBSON(mkDoc(31, bson.A{"b0", "hnl"})); err != nil || !ok {
		t.Fatalf("expected match for age=31 tags=[b0,hnl]: ok=%t err=%v", ok, err)
	}
	if ok, err := cf.matchBSON(mkDoc(30, bson.A{"b0", "hnl"})); err != nil || ok {
		t.Fatalf("expected miss for age=30: ok=%t err=%v", ok, err)
	}
	if ok, err := cf.matchBSON(mkDoc(31, bson.A{"b0", "hnl", "x"})); err != nil || ok {
		t.Fatalf("expected miss for size=3: ok=%t err=%v", ok, err)
	}
	if ok, err := cf.matchBSON(mkDoc(31, bson.A{"b0", "sea"})); err != nil || ok {
		t.Fatalf("expected miss for missing $all target: ok=%t err=%v", ok, err)
	}

	// NUL byte in field name must never match across element boundaries.
	if _, found := lookupTopLevelBSONCoreValue(mkDoc(31, bson.A{"b0", "hnl"}), "age\x00extra"); found {
		t.Fatal("expected field containing NUL to not match")
	}

	// $elemMatch pure string-range fast path (inclusive, exclusive, contradictory, mixed types).
	emCF, err := compileDocumentFilter(DocumentFilter{
		Predicates: []FieldPredicate{{
			Field: "tags",
			Op:    FilterOpElemMatch,
			ElemMatch: &DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "", Op: FilterOpGte, Value: FieldString("b2")},
					{Field: "", Op: FilterOpLt, Value: FieldString("b5")},
				},
			},
		}},
	})
	if err != nil {
		t.Fatalf("compile elemMatch: %v", err)
	}
	if !emCF.predicates[0].elemStrRangeFast || emCF.predicates[0].elemStrRangeEmpty {
		t.Fatalf("unexpected elemStrRangeFast=%t empty=%t", emCF.predicates[0].elemStrRangeFast, emCF.predicates[0].elemStrRangeEmpty)
	}
	if ok, err := emCF.matchBSON(mkDoc(31, bson.A{int32(99), "b2"})); err != nil || !ok {
		t.Fatalf("expected match on inclusive lower bound b2: ok=%t err=%v", ok, err)
	}
	if ok, err := emCF.matchBSON(mkDoc(31, bson.A{"b5", "b1"})); err != nil || ok {
		t.Fatalf("expected miss on exclusive upper bound b5: ok=%t err=%v", ok, err)
	}

	// Contradictory range ($gt "z" AND $lt "a") must set elemStrRangeEmpty and never match.
	emptyEM, err := compileDocumentFilter(DocumentFilter{
		Predicates: []FieldPredicate{{
			Field: "tags",
			Op:    FilterOpElemMatch,
			ElemMatch: &DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "", Op: FilterOpGt, Value: FieldString("z")},
					{Field: "", Op: FilterOpLt, Value: FieldString("a")},
				},
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !emptyEM.predicates[0].elemStrRangeFast || !emptyEM.predicates[0].elemStrRangeEmpty {
		t.Fatal("expected elemStrRangeEmpty=true")
	}
	if ok, err := emptyEM.matchBSON(mkDoc(31, bson.A{"m"})); err != nil || ok {
		t.Fatalf("expected miss for contradictory range: ok=%t err=%v", ok, err)
	}
	// Nested arrays must still fall back to generic element evaluation.
	if ok, err := emCF.matchBSON(mkDoc(31, bson.A{bson.A{"b3"}})); err != nil || !ok {
		t.Fatalf("expected nested array [[b3]] to match $elemMatch range: ok=%t err=%v", ok, err)
	}
	if ok, err := emptyEM.matchBSON(mkDoc(31, bson.A{bson.A{"zz", "00"}})); err != nil || !ok {
		t.Fatalf("expected nested array [[zz,00]] to match split bounds via generic fallback: ok=%t err=%v", ok, err)
	}
}

func BenchmarkCompiledDocumentFilter_BSONTier2(b *testing.B) {
	const numDocs = 256
	docs := make([]bsoncore.Document, numDocs)
	for i := 0; i < numDocs; i++ {
		d := bson.D{
			{Key: "_id", Value: fmt.Sprintf("user-%06d", i)},
			{Key: "email", Value: fmt.Sprintf("user-%06d@example.com", i)},
			{Key: "age", Value: int32(18 + (i % 67))},
		}
		for f := 0; f < 32; f++ {
			d = append(d, bson.E{Key: fmt.Sprintf("f%02d", f), Value: int32(i + f)})
		}
		d = append(d, bson.E{Key: "tags", Value: bson.A{fmt.Sprintf("city-%d", i%16), fmt.Sprintf("b%d", i%8)}})
		raw, err := bson.Marshal(d)
		if err != nil {
			b.Fatal(err)
		}
		docs[i] = bsoncore.Document(raw)
	}

	tsaCF, err := compileDocumentFilter(DocumentFilter{
		Predicates: []FieldPredicate{
			{Field: "tags", Op: FilterOpType, Value: FieldString("array")},
			{Field: "tags", Op: FilterOpSize, Value: FieldInt64(2)},
			{Field: "tags", Op: FilterOpAll, Values: []FieldValue{FieldString("city-3"), FieldString("b3")}},
			{Field: "age", Op: FilterOpMod, ModDivisor: 3, ModRemainder: 1},
		},
	})
	if err != nil {
		b.Fatal(err)
	}
	emCF, err := compileDocumentFilter(DocumentFilter{
		Predicates: []FieldPredicate{{
			Field: "tags",
			Op:    FilterOpElemMatch,
			ElemMatch: &DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "", Op: FilterOpGte, Value: FieldString("city-2")},
					{Field: "", Op: FilterOpLte, Value: FieldString("city-5")},
				},
			},
		}},
	})
	if err != nil {
		b.Fatal(err)
	}

	b.Run("TypeSizeAllMod", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := tsaCF.matchBSON(docs[i&(numDocs-1)]); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ElemMatchStrRange", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := emCF.matchBSON(docs[i&(numDocs-1)]); err != nil {
				b.Fatal(err)
			}
		}
	})
}
