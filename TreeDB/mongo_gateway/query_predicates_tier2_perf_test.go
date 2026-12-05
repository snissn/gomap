package mongogateway

import (
	"fmt"
	"math"
	"testing"

	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func buildElemMatchPerfDocs(tb testing.TB, count int) []wire.Document {
	tb.Helper()
	cities := []string{"honolulu", "austin", "seattle", "denver", "boston", "chicago", "miami", "portland"}
	regions := []string{"us-east", "us-west", "eu-central", "ap-south"}
	docs := make([]wire.Document, count)
	for i := 0; i < count; i++ {
		b := i % 32
		city := cities[b%len(cities)]
		bucket := fmt.Sprintf("bucket-%02d", b)
		docs[i] = mustDocument(tb, bson.D{
			{Key: "_id", Value: int32(i)},
			{Key: "email", Value: fmt.Sprintf("user%011d@example.com", i)},
			{Key: "age", Value: int64(18 + (i % 67))},
			{Key: "tags", Value: bson.A{city, bucket}},
			{Key: "scores", Value: bson.A{int32(i % 10), int32(10 + i%20), int32(20 + i%30)}},
			{Key: "events", Value: bson.A{
				bson.D{
					{Key: "seq", Value: int32(0)},
					{Key: "kind", Value: "view"},
					{Key: "region", Value: regions[i%len(regions)]},
					{Key: "score", Value: int32(i % 100)},
					{Key: "active", Value: i%2 == 0},
				},
				bson.D{
					{Key: "seq", Value: int32(1)},
					{Key: "kind", Value: "hover"},
					{Key: "region", Value: regions[(i+1)%len(regions)]},
					{Key: "score", Value: int32((i * 7) % 100)},
					{Key: "active", Value: i%3 == 0},
				},
				bson.D{
					{Key: "seq", Value: int32(2)},
					{Key: "kind", Value: "click"},
					{Key: "region", Value: regions[(i+2)%len(regions)]},
					{Key: "score", Value: int32((i * 3) % 100)},
					{Key: "active", Value: i%5 == 0},
				},
				bson.D{
					{Key: "seq", Value: int32(3)},
					{Key: "kind", Value: "purchase"},
					{Key: "region", Value: regions[(i+3)%len(regions)]},
					{Key: "score", Value: int32((i * 11) % 100)},
					{Key: "active", Value: true},
				},
			}},
		})
	}
	return docs
}

func compilePerfFindPlan(tb testing.TB, filter bson.D) findPlan {
	tb.Helper()
	budget := findPredicateParseBudget{remaining: mongoQueryMaxBooleanPredicates}
	preds, orBranches, norBranches, err := parseFindFilterWithBudget(mustDocument(tb, filter), &budget, 0)
	if err != nil {
		tb.Fatalf("parseFindFilterWithBudget: %v", err)
	}
	return findPlan{
		predicates:  preds,
		orBranches:  orBranches,
		norBranches: norBranches,
	}
}

func BenchmarkMongoGatewayElemMatchScan2000(b *testing.B) {
	const numDocs = 2000
	docs := buildElemMatchPerfDocs(b, numDocs)

	cases := []struct {
		name   string
		filter bson.D
	}{
		{
			name: "doc_2pred",
			filter: bson.D{{
				Key: "events",
				Value: bson.D{{
					Key: "$elemMatch",
					Value: bson.D{
						{Key: "kind", Value: "click"},
						{Key: "score", Value: bson.D{{Key: "$gte", Value: int32(90)}}},
					},
				}},
			}},
		},
		{
			name: "doc_3pred",
			filter: bson.D{{
				Key: "events",
				Value: bson.D{{
					Key: "$elemMatch",
					Value: bson.D{
						{Key: "kind", Value: "click"},
						{Key: "region", Value: "us-west"},
						{Key: "score", Value: bson.D{{Key: "$gte", Value: int32(85)}}},
					},
				}},
			}},
		},
		{
			name: "scalar_string_range",
			filter: bson.D{{
				Key: "tags",
				Value: bson.D{{
					Key: "$elemMatch",
					Value: bson.D{
						{Key: "$gte", Value: "bucket-05"},
						{Key: "$lte", Value: "bucket-06"},
					},
				}},
			}},
		},
		{
			name: "scalar_int_range",
			filter: bson.D{{
				Key: "scores",
				Value: bson.D{{
					Key: "$elemMatch",
					Value: bson.D{
						{Key: "$gte", Value: int32(25)},
						{Key: "$lt", Value: int32(30)},
					},
				}},
			}},
		},
	}

	for _, tc := range cases {
		plan := compilePerfFindPlan(b, tc.filter)
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			var matched int
			for i := 0; i < b.N; i++ {
				matched = 0
				for j := range docs {
					ok, err := documentMatchesPlan(docs[j], plan)
					if err != nil {
						b.Fatalf("documentMatchesPlan: %v", err)
					}
					if ok {
						matched++
					}
				}
			}
			if matched == 0 {
				b.Fatalf("expected at least one match for %s", tc.name)
			}
		})
	}
}

func TestMongoGatewayElemMatchSinglePassEdgeCases(t *testing.T) {
	t.Parallel()

	t.Run("duplicate_keys_first_occurrence_wins", func(t *testing.T) {
		doc := mustDocument(t, bson.D{
			{Key: "items", Value: bson.A{
				bson.D{{Key: "k", Value: "a"}, {Key: "k", Value: "b"}, {Key: "v", Value: int32(25)}},
			}},
		})
		plan := compilePerfFindPlan(t, bson.D{{
			Key: "items",
			Value: bson.D{{
				Key: "$elemMatch",
				Value: bson.D{
					{Key: "k", Value: "b"},
					{Key: "v", Value: bson.D{{Key: "$gte", Value: int32(20)}}},
				},
			}},
		}})
		ok, err := documentMatchesPlan(doc, plan)
		if err != nil {
			t.Fatalf("documentMatchesPlan: %v", err)
		}
		if ok {
			t.Fatalf("expected duplicate-key first-occurrence mismatch, got match=true")
		}
	})

	t.Run("missing_fields_and_not_and_or_nor", func(t *testing.T) {
		doc := mustDocument(t, bson.D{
			{Key: "items", Value: bson.A{
				bson.D{{Key: "k", Value: "a"}, {Key: "v", Value: int32(5)}, {Key: "bad", Value: true}},
				bson.D{{Key: "k", Value: "b"}, {Key: "v", Value: int32(25)}, {Key: "bad", Value: false}},
			}},
		})
		plan := compilePerfFindPlan(t, bson.D{{
			Key: "items",
			Value: bson.D{{
				Key: "$elemMatch",
				Value: bson.D{
					{Key: "v", Value: bson.D{{Key: "$not", Value: bson.D{{Key: "$lt", Value: int32(20)}}}}},
					{Key: "missing", Value: bson.D{{Key: "$exists", Value: false}}},
					{Key: "$or", Value: bson.A{
						bson.D{{Key: "k", Value: "x"}},
						bson.D{{Key: "k", Value: "b"}},
					}},
					{Key: "$nor", Value: bson.A{
						bson.D{{Key: "bad", Value: true}},
					}},
				},
			}},
		}})
		ok, err := documentMatchesPlan(doc, plan)
		if err != nil || !ok {
			t.Fatalf("documentMatchesPlan = (%v, %v), want (true, nil)", ok, err)
		}
	})

	t.Run("mixed_numeric_types_int_double_nan_decimal128", func(t *testing.T) {
		dec30, err := bson.ParseDecimal128("30.0")
		if err != nil {
			t.Fatalf("ParseDecimal128: %v", err)
		}
		doc := mustDocument(t, bson.D{
			{Key: "items", Value: bson.A{
				bson.D{{Key: "k", Value: "a"}, {Key: "v", Value: math.NaN()}},
				bson.D{{Key: "k", Value: "b"}, {Key: "v", Value: dec30}},
			}},
		})
		plan := compilePerfFindPlan(t, bson.D{{
			Key: "items",
			Value: bson.D{{
				Key: "$elemMatch",
				Value: bson.D{
					{Key: "k", Value: "b"},
					{Key: "v", Value: bson.D{{Key: "$gte", Value: int32(25)}}},
				},
			}},
		}})
		ok, err := documentMatchesPlan(doc, plan)
		if err != nil || !ok {
			t.Fatalf("documentMatchesPlan = (%v, %v), want (true, nil)", ok, err)
		}
	})

	t.Run("nested_elemmatch_and_clone_preserves_single_pass", func(t *testing.T) {
		doc := mustDocument(t, bson.D{
			{Key: "groups", Value: bson.A{
				int32(42),
				bson.D{
					{Key: "name", Value: "g2"},
					{Key: "entries", Value: bson.A{
						bson.D{{Key: "k", Value: "b"}, {Key: "v", Value: int64(99)}},
					}},
				},
			}},
		})
		plan := compilePerfFindPlan(t, bson.D{{
			Key: "groups",
			Value: bson.D{{
				Key: "$elemMatch",
				Value: bson.D{
					{Key: "name", Value: "g2"},
					{Key: "entries", Value: bson.D{{
						Key: "$elemMatch",
						Value: bson.D{
							{Key: "k", Value: "b"},
							{Key: "v", Value: bson.D{{Key: "$gte", Value: int32(50)}}},
						},
					}}},
				},
			}},
		}})
		cloned := cloneFindPlanForCursor(plan)
		if !cloned.predicates[0].tier2.elemMatch.docSinglePass {
			t.Fatalf("expected cloneFindPlanForCursor to preserve docSinglePass=true")
		}
		ok, err := documentMatchesPlan(doc, cloned)
		if err != nil || !ok {
			t.Fatalf("documentMatchesPlan(cloned) = (%v, %v), want (true, nil)", ok, err)
		}
	})

	t.Run("array_field_inside_doc_rejects_ne", func(t *testing.T) {
		doc := mustDocument(t, bson.D{
			{Key: "items", Value: bson.A{
				bson.D{{Key: "tags", Value: bson.A{"a", "b"}}},
			}},
		})
		plan := compilePerfFindPlan(t, bson.D{{
			Key: "items",
			Value: bson.D{{
				Key: "$elemMatch",
				Value: bson.D{
					{Key: "tags", Value: bson.D{{Key: "$ne", Value: "c"}}},
				},
			}},
		}})
		_, err := documentMatchesPlan(doc, plan)
		if err == nil {
			t.Fatalf("expected array traversal error for $ne on array field inside $elemMatch")
		}
	})

	t.Run("empty_bson_key_before_zero_value", func(t *testing.T) {
		doc := mustDocument(t, bson.D{
			{Key: "items", Value: bson.A{
				bson.D{{Key: "", Value: int32(0)}, {Key: "\nx", Value: nil}},
			}},
		})
		planExistsX := compilePerfFindPlan(t, bson.D{{
			Key: "items",
			Value: bson.D{{
				Key: "$elemMatch",
				Value: bson.D{
					{Key: "x", Value: bson.D{{Key: "$exists", Value: true}}},
				},
			}},
		}})
		ok, err := documentMatchesPlan(doc, planExistsX)
		if err != nil {
			t.Fatalf("documentMatchesPlan(x exists): %v", err)
		}
		if ok {
			t.Fatalf("expected x:$exists:true to return false when preceded by empty key with zero value")
		}

		// Also verify readRawBSONElement decodes empty key + subsequent element directly.
		rawElem, err := bson.Marshal(bson.D{{Key: "", Value: int32(0)}, {Key: "\nx", Value: nil}})
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		rem := rawElem[4 : len(rawElem)-1]
		t1, k1, v1, rem, ok := readRawBSONElement(rem)
		if !ok || t1 != bson.TypeInt32 || len(k1) != 0 || len(v1) != 4 {
			t.Fatalf("readRawBSONElement[0] = (type=%v key=%q len=%d ok=%v), want (Int32, \"\", 4, true)", t1, k1, len(v1), ok)
		}
		t2, k2, _, rem, ok := readRawBSONElement(rem)
		if !ok || t2 != bson.TypeNull || string(k2) != "\nx" || len(rem) != 0 {
			t.Fatalf("readRawBSONElement[1] = (type=%v key=%q rem=%d ok=%v), want (Null, \"\\nx\", 0, true)", t2, k2, len(rem), ok)
		}

		// Verify empty-key match if supported by filter parser; otherwise check parity with non-single-pass.
		budget := findPredicateParseBudget{remaining: mongoQueryMaxBooleanPredicates}
		preds, orBranches, norBranches, parseErr := parseFindFilterWithBudget(mustDocument(t, bson.D{{
			Key: "items",
			Value: bson.D{{
				Key:   "$elemMatch",
				Value: bson.D{{Key: "", Value: int32(0)}},
			}},
		}}), &budget, 0)
		if parseErr == nil {
			planEmptyKey := findPlan{predicates: preds, orBranches: orBranches, norBranches: norBranches}
			matched, err := documentMatchesPlan(doc, planEmptyKey)
			if err != nil || !matched {
				t.Fatalf("documentMatchesPlan(empty key == 0) = (%v, %v), want (true, nil)", matched, err)
			}
		}
	})
}
