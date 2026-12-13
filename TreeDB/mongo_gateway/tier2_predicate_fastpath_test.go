package mongogateway

import (
	"fmt"
	"testing"

	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestOrderPredicatesForFastEval(t *testing.T) {
	mustPlan := func(filter bson.D) []findPredicate {
		t.Helper()
		raw, err := bson.Marshal(filter)
		if err != nil {
			t.Fatalf("marshal filter: %v", err)
		}
		preds, _, _, err := parseFindFilter(wire.Document(raw))
		if err != nil {
			t.Fatalf("parseFindFilter: %v", err)
		}
		return preds
	}

	// tags ($type, $size, $all) followed by age ($mod):
	// scalar group "age" ($mod) must be moved ahead of array group "tags" ($type, $size, $all),
	// and within "tags" $type (cost 0) -> $size (cost 1) -> $all (cost 2).
	preds := mustPlan(bson.D{
		{Key: "tags", Value: bson.D{
			{Key: "$all", Value: bson.A{"hnl", "b0"}},
			{Key: "$size", Value: int32(2)},
			{Key: "$type", Value: "array"},
		}},
		{Key: "age", Value: bson.D{
			{Key: "$mod", Value: bson.A{int64(3), int64(1)}},
		}},
	})
	var buf [8]findPredicate
	ordered := orderPredicatesForFastEval(preds, buf[:0])
	if len(ordered) != 4 {
		t.Fatalf("ordered len=%d want 4", len(ordered))
	}
	wantFields := []string{"age", "tags", "tags", "tags"}
	wantOps := []findPredicateOp{findPredicateMod, findPredicateType, findPredicateSize, findPredicateAll}
	for i := range ordered {
		if ordered[i].field != wantFields[i] || ordered[i].op != wantOps[i] {
			t.Fatalf("ordered[%d]=(%s, %v) want (%s, %v)", i, ordered[i].field, ordered[i].op, wantFields[i], wantOps[i])
		}
	}
	if ordered[3].tier2 == nil || !ordered[3].tier2.allPureStrings {
		t.Fatalf("expected allPureStrings=true for string-only $all")
	}

	// Already optimally ordered slice must be returned unchanged without copying.
	same := orderPredicatesForFastEval(ordered, buf[:0])
	if &same[0] != &ordered[0] {
		t.Fatalf("expected already-ordered predicates to be returned without copy")
	}

	// Dotted fields must NOT be reordered (preserves exact array-traversal error precedence).
	dotted := mustPlan(bson.D{
		{Key: "tags", Value: bson.D{{Key: "$size", Value: int32(2)}}},
		{Key: "profile.age", Value: int32(30)},
	})
	kept := orderPredicatesForFastEval(dotted, buf[:0])
	if kept[0].field != "tags" || kept[1].field != "profile.age" {
		t.Fatalf("dotted predicates were unexpectedly reordered: %+v", kept)
	}
}

func TestValueMatchesSizeAndAllPureStringsFastPath(t *testing.T) {
	docBytes, err := bson.Marshal(bson.D{
		{Key: "_id", Value: "doc-1"},
		{Key: "age", Value: int32(31)},
		{Key: "tags", Value: bson.A{"hnl", "b0"}},
		{Key: "mixed", Value: bson.A{"hnl", int32(7), "b0"}},
		{Key: "empty", Value: bson.A{}},
	})
	if err != nil {
		t.Fatal(err)
	}
	rawDoc := bson.Raw(docBytes)

	// $size checks
	tagsVal, ok := lookupTopLevelRawValue(rawDoc, "tags")
	if !ok {
		t.Fatal("missing tags")
	}
	for _, tc := range []struct {
		want int64
		ok   bool
	}{
		{0, false}, {1, false}, {2, true}, {3, false},
	} {
		got, err := valueMatchesSize(tagsVal, tc.want)
		if err != nil || got != tc.ok {
			t.Fatalf("valueMatchesSize(tags, %d) = (%t, %v), want (%t, nil)", tc.want, got, err, tc.ok)
		}
	}

	// $all pure strings fast path (matches both exact order, reverse order, duplicate req, mixed-type array, and misses)
	makeAll := func(items bson.A) findPredicate {
		raw, err := bson.Marshal(bson.D{{Key: "tags", Value: bson.D{{Key: "$all", Value: items}}}})
		if err != nil {
			t.Fatal(err)
		}
		preds, _, _, err := parseFindFilter(wire.Document(raw))
		if err != nil {
			t.Fatal(err)
		}
		return preds[0]
	}

	pMatch := makeAll(bson.A{"b0", "hnl"})
	if !pMatch.tier2.allPureStrings {
		t.Fatal("expected allPureStrings=true")
	}
	if ok, err := valueMatchesAllSpec(tagsVal, pMatch.tier2, nil); err != nil || !ok {
		t.Fatalf("expected match for [b0, hnl]: ok=%t err=%v", ok, err)
	}
	pDup := makeAll(bson.A{"hnl", "hnl"})
	if ok, err := valueMatchesAllSpec(tagsVal, pDup.tier2, nil); err != nil || !ok {
		t.Fatalf("expected match for duplicate [hnl, hnl]: ok=%t err=%v", ok, err)
	}
	pMiss := makeAll(bson.A{"hnl", "sea"})
	if ok, err := valueMatchesAllSpec(tagsVal, pMiss.tier2, nil); err != nil || ok {
		t.Fatalf("expected miss for [hnl, sea]: ok=%t err=%v", ok, err)
	}
	mixedVal, _ := lookupTopLevelRawValue(rawDoc, "mixed")
	if ok, err := valueMatchesAllSpec(mixedVal, pMatch.tier2, nil); err != nil || !ok {
		t.Fatalf("expected match on mixed-type array: ok=%t err=%v", ok, err)
	}
	emptyVal, _ := lookupTopLevelRawValue(rawDoc, "empty")
	if ok, err := valueMatchesAllSpec(emptyVal, pMatch.tier2, nil); err != nil || ok {
		t.Fatalf("expected miss on empty array: ok=%t err=%v", ok, err)
	}
	// Non-string $all item must NOT take pure-strings fast path, and must still work.
	pInt := makeAll(bson.A{"hnl", int32(7)})
	if pInt.tier2.allPureStrings {
		t.Fatal("expected allPureStrings=false when non-string item present")
	}
	budget := 100
	if ok, err := valueMatchesAllSpec(mixedVal, pInt.tier2, &budget); err != nil || !ok {
		t.Fatalf("expected match for mixed $all [hnl, 7]: ok=%t err=%v", ok, err)
	}
}

func BenchmarkTier2TypeSizeAllDocumentMatch(b *testing.B) {
	// Build realistic 32-extra-field BSON documents matching mongo_gateway_bench shape.
	const numDocs = 256
	docs := make([]wire.Document, numDocs)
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
		docs[i] = wire.Document(raw)
	}
	filterRaw, err := bson.Marshal(bson.D{
		{Key: "tags", Value: bson.D{
			{Key: "$type", Value: "array"},
			{Key: "$size", Value: int32(2)},
			{Key: "$all", Value: bson.A{"city-3", "b3"}},
		}},
		{Key: "age", Value: bson.D{
			{Key: "$mod", Value: bson.A{int64(3), int64(1)}},
		}},
	})
	if err != nil {
		b.Fatal(err)
	}
	preds, _, _, err := parseFindFilter(wire.Document(filterRaw))
	if err != nil {
		b.Fatal(err)
	}
	var orderedBuf [8]findPredicate
	ordered := orderPredicatesForFastEval(preds, orderedBuf[:0])

	b.Run("OrderedAndFastAll", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := documentMatchesPredicates(docs[i&(numDocs-1)], ordered); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("Unordered", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := documentMatchesPredicates(docs[i&(numDocs-1)], preds); err != nil {
				b.Fatal(err)
			}
		}
	})
}
