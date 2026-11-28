package collections

import (
	"bytes"
	"fmt"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

func buildTestBSONDoc32(tb testing.TB, withArrayField string) []byte {
	tb.Helper()
	var d bson.D
	d = append(d,
		bson.E{Key: "_id", Value: "doc-000001"},
		bson.E{Key: "email", Value: "user000001@example.com"},
		bson.E{Key: "city", Value: "honolulu"},
		bson.E{Key: "active", Value: true},
		bson.E{Key: "age", Value: int32(42)},
		bson.E{Key: "score", Value: 98.5},
	)
	for i := 3; i < 32; i++ {
		name := fmt.Sprintf("idx_f%02d", i)
		if name == withArrayField {
			d = append(d, bson.E{Key: name, Value: bson.A{"x", "y"}})
		} else {
			d = append(d, bson.E{Key: name, Value: fmt.Sprintf("val-%02d-payload", i)})
		}
	}
	raw, err := bson.Marshal(d)
	if err != nil {
		tb.Fatal(err)
	}
	return raw
}

func buildTestMeta32() CollectionMeta {
	indexes := []IndexDefinition{
		{Name: "email_1", Field: "email", ValueType: IndexValueBSONOrderedV2, Unique: true},
		{Name: "city_1", Field: "city", ValueType: IndexValueBSONOrderedV2},
		{Name: "active_1", Field: "active", ValueType: IndexValueBSONOrderedV2},
		{Name: "age_1", Field: "age", ValueType: IndexValueBSONOrderedV2},
	}
	for i := 3; i < 32; i++ {
		name := fmt.Sprintf("idx_f%02d", i)
		indexes = append(indexes, IndexDefinition{Name: name + "_1", Field: name, ValueType: IndexValueBSONOrderedV2})
	}
	return CollectionMeta{
		Name:    "docs",
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		Indexes: indexes,
	}
}

func TestNativeJSONIndexedDocumentSourceFastParity(t *testing.T) {
	meta32 := buildTestMeta32()
	doc32 := buildTestBSONDoc32(t, "")
	docArr := buildTestBSONDoc32(t, "idx_f19")

	// Document with duplicate keys (first wins) and missing indexed fields.
	idx, dupDoc := bsoncore.AppendDocumentStart(nil)
	dupDoc = bsoncore.AppendStringElement(dupDoc, "email", "first@example.com")
	dupDoc = bsoncore.AppendArrayElement(dupDoc, "email", bsoncore.NewArrayBuilder().AppendString("second").Build())
	dupDoc = bsoncore.AppendInt64Element(dupDoc, "age", 123456789)
	dupDoc, err := bsoncore.AppendDocumentEnd(dupDoc, idx)
	if err != nil {
		t.Fatal(err)
	}

	// Meta with duplicate index fields + compound top-level index.
	metaDupAndCompound := CollectionMeta{
		Name:    "docs",
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		Indexes: []IndexDefinition{
			{Name: "email_asc", Field: "email", ValueType: IndexValueBSONOrderedV2},
			{Name: "email_dup", Field: "email", ValueType: IndexValueBSONOrderedV2},
			{Name: "compound_city_age", ValueType: IndexValueBSONOrderedV2, Components: []IndexComponent{
				{Field: "city", Direction: IndexDirectionAscending},
				{Field: "age", Direction: IndexDirectionDescending},
			}},
			{Name: "missing_field", Field: "does_not_exist", ValueType: IndexValueBSONOrderedV2},
		},
	}

	// Meta with dotted path (must fall back cleanly).
	metaDotted := CollectionMeta{
		Name:    "docs",
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		Indexes: []IndexDefinition{
			{Name: "email_1", Field: "email", ValueType: IndexValueBSONOrderedV2},
			{Name: "nested_1", Field: "nested.field", ValueType: IndexValueBSONOrderedV2},
		},
	}

	// Length-prefix mismatch (header claims different length than len(doc)).
	badLenDoc := append([]byte(nil), doc32...)
	badLenDoc[0] ^= 0xff

	// Corrupt mid-document element after valid scalar field and after valid array field.
	corruptAfterScalar := append([]byte(nil), doc32[:len(doc32)-10]...)
	corruptAfterScalar = append(corruptAfterScalar, 0)
	corruptAfterArray := append([]byte(nil), docArr[:len(docArr)-10]...)
	corruptAfterArray = append(corruptAfterArray, 0)

	// 0 indexes, 64 distinct fields (fast path), and 65 distinct fields (slow fallback).
	metaZero := CollectionMeta{Name: "docs", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}}
	makeMetaN := func(n int) CollectionMeta {
		idxs := make([]IndexDefinition, n)
		for i := 0; i < n; i++ {
			f := fmt.Sprintf("f_%02d", i)
			idxs[i] = IndexDefinition{Name: f + "_1", Field: f, ValueType: IndexValueBSONOrderedV2}
		}
		return CollectionMeta{Name: "docs", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}, Indexes: idxs}
	}

	cases := []struct {
		name string
		doc  []byte
		meta CollectionMeta
	}{
		{name: "0_indexes", doc: doc32, meta: metaZero},
		{name: "32_indexes_scalar", doc: doc32, meta: meta32},
		{name: "32_indexes_array", doc: docArr, meta: meta32},
		{name: "64_indexes_fast_boundary", doc: doc32, meta: makeMetaN(64)},
		{name: "65_indexes_slow_fallback", doc: doc32, meta: makeMetaN(65)},
		{name: "dup_key_first_wins_and_missing", doc: dupDoc, meta: meta32},
		{name: "dup_and_compound_indexes", doc: doc32, meta: metaDupAndCompound},
		{name: "dup_and_compound_missing", doc: dupDoc, meta: metaDupAndCompound},
		{name: "dotted_fallback", doc: doc32, meta: metaDotted},
		{name: "truncated_bson_fallback", doc: doc32[:len(doc32)-2], meta: meta32},
		{name: "length_prefix_mismatch_fallback", doc: badLenDoc, meta: meta32},
		{name: "corrupt_mid_doc_after_scalar", doc: corruptAfterScalar, meta: meta32},
		{name: "corrupt_mid_doc_after_array", doc: corruptAfterArray, meta: meta32},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotSource, gotScalar := nativeJSONIndexedDocumentSource(tc.doc, tc.meta)
			wantSource, wantScalar := nativeJSONIndexedDocumentSourceSlow(tc.doc, tc.meta)
			if gotSource != wantSource || gotScalar != wantScalar {
				t.Fatalf("parity mismatch: got=(%d,%t) want=(%d,%t)", gotSource, gotScalar, wantSource, wantScalar)
			}
		})
	}
}

func TestBSONOrderedIndexStateHashMatchesLinear(t *testing.T) {
	meta := buildTestMeta32()
	// Add a second index on the same field ("email") to prove hash chaining populates all matching runtimes.
	meta.Indexes = append(meta.Indexes, IndexDefinition{
		Name:      "email_secondary",
		Field:     "email",
		ValueType: IndexValueBSONOrderedV2,
	})
	opts := collectionOptions{documentFormat: DocumentFormatBSON}
	planner, err := nativeJSONInsertPlanner(meta)
	if err != nil {
		t.Fatal(err)
	}
	runtimes, err := planner.indexRuntimes()
	if err != nil {
		t.Fatal(err)
	}
	doc := buildTestBSONDoc32(t, "")

	var hashArena indexEncodeArena
	gotState, err := bsonOrderedIndexStateForDocumentWithArena(doc, runtimes, opts, &hashArena)
	if err != nil {
		t.Fatal(err)
	}
	if !hashArena.bsonFieldPlan.useHash {
		t.Fatal("expected hash field plan for 34 top-level simple runtimes")
	}

	var refArena indexEncodeArena
	refState := refArena.appendState(len(runtimes))
	for i, rt := range runtimes {
		if err := appendBSONIndexRuntimeState(bson.Raw(doc), refState, i, rt, opts, &refArena); err != nil {
			t.Fatal(err)
		}
	}
	if len(gotState) != len(refState) {
		t.Fatalf("state len=%d want %d", len(gotState), len(refState))
	}
	for i := range gotState {
		gotVals := gotState.valuesAt(i)
		refVals := refState.valuesAt(i)
		if len(gotVals) != len(refVals) {
			t.Fatalf("runtime %d (%s) values=%d want %d", i, runtimes[i].def.name, len(gotVals), len(refVals))
		}
		for j := range gotVals {
			if !bytes.Equal(gotVals[j], refVals[j]) {
				t.Fatalf("runtime %d (%s) val[%d] mismatch", i, runtimes[i].def.name, j)
			}
		}
	}
}

func BenchmarkNativeJSONIndexedDocumentSource32(b *testing.B) {
	meta := buildTestMeta32()
	doc := buildTestBSONDoc32(b, "")
	b.Run("fast", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, ok := nativeJSONIndexedDocumentSource(doc, meta); !ok {
				b.Fatal("expected scalar")
			}
		}
	})
	b.Run("slow_ref", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, ok := nativeJSONIndexedDocumentSourceSlow(doc, meta); !ok {
				b.Fatal("expected scalar")
			}
		}
	})
}

func BenchmarkBSONOrderedIndexState32(b *testing.B) {
	meta := buildTestMeta32()
	opts := collectionOptions{documentFormat: DocumentFormatBSON}
	planner, err := nativeJSONInsertPlanner(meta)
	if err != nil {
		b.Fatal(err)
	}
	runtimes, err := planner.indexRuntimes()
	if err != nil {
		b.Fatal(err)
	}
	doc := buildTestBSONDoc32(b, "")
	var arena indexEncodeArena
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		arena.buf = arena.buf[:0]
		arena.states = arena.states[:0]
		arena.valueRefs = arena.valueRefs[:0]
		if _, err := bsonOrderedIndexStateForDocumentWithArena(doc, runtimes, opts, &arena); err != nil {
			b.Fatal(err)
		}
	}
}
