package collections

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

func insertTier2FixtureDocs(t *testing.T, col *Collection, format DocumentFormat) {
	t.Helper()
	fixtures := []struct {
		id  string
		doc string
	}{
		{"d1", `{"_id":"d1","name":"Alpha-01","dept":"eng","score":10,"big":5000000000,"ratio":10.5,"active":true,"note":"first line\nsecond line","tags":["go","db","fast"],"nums":[6,9,12],"items":[{"k":"a","v":10},{"k":"b","v":25}],"meta":{"tier":1}}`},
		{"d2", `{"_id":"d2","name":"alpha-02","dept":"eng","score":15,"big":15,"ratio":3.0,"active":false,"note":"hello world","tags":["go","net"],"nums":[4,7],"items":[{"k":"a","v":30},{"k":"c","v":5}],"meta":{"tier":2}}`},
		{"d3", `{"_id":"d3","name":"Beta-01","dept":"ops","score":21,"ratio":7.9,"active":true,"tags":["ops"],"nums":[10,20,30],"items":[{"k":"b","v":10}],"meta":null}`},
		{"d4", `{"_id":"d4","name":"Gamma-99","dept":"sales","score":0,"active":null,"tags":[],"nums":[],"items":[]}`},
		{"d5", `{"_id":"d5","name":"Delta-05","dept":"ops","score":-6,"tags":["db","go","ops"],"nums":[2,5,8],"items":[{"k":"a","v":12,"flag":true}]}`},
		{"d6", `{"_id":"d6","name":"Alpha-99","dept":"sales","score":"not-a-num","tags":"not-an-array","nums":[15,25],"items":"not-an-array"}`},
	}
	for _, f := range fixtures {
		if _, err := col.Insert([]byte(f.id), encodeTestDocForFormat(t, format, f.doc)); err != nil {
			t.Fatalf("Insert %s: %v", f.id, err)
		}
	}
}

func sortedIDsFromRecords(recs []DocumentRecord) []string {
	out := make([]string, len(recs))
	for i, r := range recs {
		out[i] = string(r.ID)
	}
	sort.Strings(out)
	return out
}

func createTier2TestCollection(t testing.TB, mgr *CollectionManager, meta *CollectionMeta) *Collection {
	t.Helper()
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection(%q): %v", meta.Name, err)
	}
	return col
}

func TestDocumentFilterTier2MultiFormatParity(t *testing.T) {
	formats := []DocumentFormat{DocumentFormatBSON, DocumentFormatJSON, DocumentFormatTemplateV1}
	ctx := context.Background()

	type filterCase struct {
		name   string
		filter DocumentFilter
		want   []string
	}
	cases := []filterCase{
		{
			name: "regex_anchored_case_sensitive",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "name", Op: FilterOpRegex, Value: FieldString("^Alpha-")},
				},
			},
			want: []string{"d1", "d6"},
		},
		{
			name: "regex_case_insensitive",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "name", Op: FilterOpRegex, Value: FieldString("^alpha-"), RegexOptions: "i"},
				},
			},
			want: []string{"d1", "d2", "d6"},
		},
		{
			name: "regex_multiline_and_dotall",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "note", Op: FilterOpRegex, Value: FieldString("^second"), RegexOptions: "m"},
					{Field: "note", Op: FilterOpRegex, Value: FieldString("first.*second"), RegexOptions: "s"},
				},
			},
			want: []string{"d1"},
		},
		{
			name: "regex_on_string_array",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "tags", Op: FilterOpRegex, Value: FieldString("^op")},
				},
			},
			want: []string{"d3", "d5"},
		},
		{
			name: "elemMatch_object_array",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{
						Field: "items",
						Op:    FilterOpElemMatch,
						ElemMatch: &DocumentFilter{
							Predicates: []FieldPredicate{
								{Field: "k", Op: FilterOpEq, Value: FieldString("a")},
								{Field: "v", Op: FilterOpGte, Value: FieldInt64(12)},
							},
						},
					},
				},
			},
			want: []string{"d2", "d5"},
		},
		{
			name: "elemMatch_scalar_array",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{
						Field: "nums",
						Op:    FilterOpElemMatch,
						ElemMatch: &DocumentFilter{
							Predicates: []FieldPredicate{
								{Field: "", Op: FilterOpGte, Value: FieldInt64(7)},
								{Field: "", Op: FilterOpLt, Value: FieldInt64(10)},
							},
						},
					},
				},
			},
			want: []string{"d1", "d2", "d5"},
		},
		{
			name: "size_exact_3",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "tags", Op: FilterOpSize, Value: FieldInt64(3)},
				},
			},
			want: []string{"d1", "d5"},
		},
		{
			name: "size_zero",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "tags", Op: FilterOpSize, Value: FieldInt64(0)},
				},
			},
			want: []string{"d4"},
		},
		{
			name: "type_string_name_number",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "score", Op: FilterOpType, Value: FieldString("number")},
				},
			},
			want: []string{"d1", "d2", "d3", "d4", "d5"},
		},
		{
			name: "type_string_code_2",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "score", Op: FilterOpType, Value: FieldInt32(2)},
				},
			},
			want: []string{"d6"},
		},
		{
			name: "type_multi_array_and_null",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "meta", Op: FilterOpType, Values: []FieldValue{FieldString("object"), FieldString("null")}},
				},
			},
			want: []string{"d1", "d2", "d3"},
		},
		{
			name: "type_long_big_int",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "big", Op: FilterOpType, Value: FieldString("long")},
				},
			},
			want: []string{"d1"},
		},
		{
			name: "type_double",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "ratio", Op: FilterOpType, Value: FieldString("double")},
				},
			},
			want: []string{"d1", "d2", "d3"},
		},
		{
			name: "type_array",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "tags", Op: FilterOpType, Value: FieldString("array")},
				},
			},
			want: []string{"d1", "d2", "d3", "d4", "d5"},
		},
		{
			name: "all_subset_order_independent",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "tags", Op: FilterOpAll, Values: []FieldValue{FieldString("db"), FieldString("go")}},
				},
			},
			want: []string{"d1", "d5"},
		},
		{
			name: "all_empty_matches_none",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "tags", Op: FilterOpAll, Values: nil},
				},
			},
			want: []string{},
		},
		{
			name: "mod_div3_rem0",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "score", Op: FilterOpMod, ModDivisor: 3, ModRemainder: 0},
				},
			},
			want: []string{"d2", "d3", "d4", "d5"},
		},
		{
			name: "mod_float_truncation",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "ratio", Op: FilterOpMod, ModDivisor: 3, ModRemainder: 1},
				},
			},
			want: []string{"d1", "d3"},
		},
		{
			name: "mod_on_array",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "nums", Op: FilterOpMod, ModDivisor: 10, ModRemainder: 0},
				},
			},
			want: []string{"d3"},
		},
		{
			name: "ne_scalar_and_missing",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "active", Op: FilterOpNe, Value: FieldBool(true)},
				},
			},
			want: []string{"d2", "d4", "d5", "d6"},
		},
		{
			name: "ne_null_excludes_missing_and_null",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "active", Op: FilterOpNe, Value: FieldNull()},
				},
			},
			want: []string{"d1", "d2", "d3"},
		},
		{
			name: "ne_on_array",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "tags", Op: FilterOpNe, Value: FieldString("go")},
				},
			},
			want: []string{"d3", "d4", "d6"},
		},
		{
			name: "nin_scalar_and_array",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "dept", Op: FilterOpNin, Values: []FieldValue{FieldString("eng"), FieldString("ops")}},
				},
			},
			want: []string{"d4", "d6"},
		},
		{
			name: "exists_true_includes_null",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "meta", Op: FilterOpExists, Value: FieldBool(true)},
				},
			},
			want: []string{"d1", "d2", "d3"},
		},
		{
			name: "exists_false_only_missing",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "meta", Op: FilterOpExists, Value: FieldBool(false)},
				},
			},
			want: []string{"d4", "d5", "d6"},
		},
		{
			name: "or_without_top_level_predicates",
			filter: DocumentFilter{
				Or: []DocumentFilter{
					{Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpEq, Value: FieldString("sales")}}},
					{Predicates: []FieldPredicate{{Field: "score", Op: FilterOpEq, Value: FieldInt64(10)}}},
				},
			},
			want: []string{"d1", "d4", "d6"},
		},
		{
			name: "nor_without_top_level_predicates",
			filter: DocumentFilter{
				Nor: []DocumentFilter{
					{Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpEq, Value: FieldString("eng")}}},
					{Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpEq, Value: FieldString("ops")}}},
				},
			},
			want: []string{"d4", "d6"},
		},
		{
			name: "not_without_top_level_predicates",
			filter: DocumentFilter{
				Not: &DocumentFilter{
					Predicates: []FieldPredicate{
						{Field: "dept", Op: FilterOpIn, Values: []FieldValue{FieldString("eng"), FieldString("sales")}},
					},
				},
			},
			want: []string{"d3", "d5"},
		},
		{
			name: "combined_predicates_and_or_and_not",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "score", Op: FilterOpType, Value: FieldString("number")},
				},
				Or: []DocumentFilter{
					{Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpEq, Value: FieldString("eng")}}},
					{Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpEq, Value: FieldString("ops")}}},
				},
				Not: &DocumentFilter{
					Predicates: []FieldPredicate{{Field: "score", Op: FilterOpLt, Value: FieldInt64(0)}},
				},
			},
			want: []string{"d1", "d2", "d3"},
		},
	}

	for _, native := range []bool{false, true} {
		mode := "legacy"
		if native {
			mode = "cow"
		}
		for _, format := range formats {
			t.Run(fmt.Sprintf("%s_%s", mode, format), func(t *testing.T) {
				mgr, cleanup := openTestCollectionManagerForTier1(t, native)
				defer cleanup()

				col := createTier2TestCollection(t, mgr, &CollectionMeta{
					Name:    "tier2_docs",
					Options: CollectionOptions{DocumentFormat: format},
					Indexes: []IndexDefinition{
						{Name: "name_1", Field: "name", ValueType: IndexValueBSONOrderedV2},
						{Name: "dept_1", Field: "dept", ValueType: IndexValueBSONOrderedV2},
						{Name: "score_1", Field: "score", ValueType: IndexValueBSONOrderedV2},
					},
				})
				insertTier2FixtureDocs(t, col, format)

				for _, tc := range cases {
					t.Run(tc.name, func(t *testing.T) {
						cnt, err := col.CountDocuments(ctx, tc.filter, CountOptions{})
						if err != nil {
							t.Fatalf("CountDocuments: %v", err)
						}
						if cnt.Count != int64(len(tc.want)) {
							t.Fatalf("CountDocuments = %d, want %d", cnt.Count, len(tc.want))
						}
						// Verify anchored ^prefix regex pushes down to the name_1 index.
						if tc.name == "regex_anchored_case_sensitive" && cnt.PrimaryDocsRead > 2 {
							t.Fatalf("expected anchored ^prefix index pushdown (PrimaryDocsRead <= 2), got %d", cnt.PrimaryDocsRead)
						}

						recs, truncated, err := col.ScanDocumentsByFilter(ctx, tc.filter, 0, 0)
						if err != nil {
							t.Fatalf("ScanDocumentsByFilter: %v", err)
						}
						if truncated {
							t.Fatalf("ScanDocumentsByFilter unexpectedly truncated")
						}
						got := sortedIDsFromRecords(recs)
						if !equalStringSlices(got, tc.want) {
							t.Fatalf("ScanDocumentsByFilter IDs = %v, want %v", got, tc.want)
						}
					})
				}

				// Verify MutateByFilter, FindAndModify, and DeleteByFilter with Tier 2 filters.
				mutFilter := DocumentFilter{
					Or: []DocumentFilter{
						{Predicates: []FieldPredicate{{Field: "tags", Op: FilterOpAll, Values: []FieldValue{FieldString("go"), FieldString("db")}}}},
						{Predicates: []FieldPredicate{{Field: "name", Op: FilterOpRegex, Value: FieldString("^Beta-")}}},
					},
				}
				mutRes, err := col.MutateByFilter(ctx, mutFilter, DocumentMutation{
					Ops: []FieldMutation{{Op: FieldOpSet, Path: "marked", Value: FieldBool(true)}},
				}, MutateByFilterOptions{Multi: true})
				if err != nil {
					t.Fatalf("MutateByFilter: %v", err)
				}
				if mutRes.MatchedCount != 3 || mutRes.ModifiedCount != 3 {
					t.Fatalf("MutateByFilter = %+v, want matched=3 modified=3", mutRes)
				}

				// FindAndModify with $not + sort on score.
				famRes, err := col.FindAndModify(ctx, FindAndModifyRequest{
					Filter: DocumentFilter{
						Not: &DocumentFilter{
							Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpEq, Value: FieldString("sales")}},
						},
						Predicates: []FieldPredicate{
							{Field: "score", Op: FilterOpMod, ModDivisor: 5, ModRemainder: 0},
						},
					},
					Sort: &FindAndModifySort{Field: "score", Descending: true},
					Mutation: &DocumentMutation{
						Ops: []FieldMutation{{Op: FieldOpSet, Path: "picked", Value: FieldBool(true)}},
					},
					ReturnNew: true,
				})
				if err != nil {
					t.Fatalf("FindAndModify: %v", err)
				}
				if !famRes.Found {
					t.Fatalf("FindAndModify Found=false, want true")
				}
				famDoc := decodeTestDocToMap(t, col, format, famRes.Document)
				if famDoc["_id"] != "d2" || famDoc["picked"] != true {
					t.Fatalf("FindAndModify doc=%v, want _id=d2 picked=true", famDoc)
				}

				// DeleteByFilter with $nor (deletes d4, d6).
				deleted, err := col.DeleteByFilter(ctx, DocumentFilter{
					Nor: []DocumentFilter{
						{Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpEq, Value: FieldString("eng")}}},
						{Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpEq, Value: FieldString("ops")}}},
					},
				}, DeleteByFilterOptions{Multi: true})
				if err != nil {
					t.Fatalf("DeleteByFilter: %v", err)
				}
				if deleted != 2 {
					t.Fatalf("DeleteByFilter deleted=%d, want 2", deleted)
				}
			})
		}
	}
}

func TestDocumentFilterTier2BSONSpecialTypes(t *testing.T) {
	mgr, cleanup := openTestCollectionManagerForTier1(t, false)
	defer cleanup()

	col := createTier2TestCollection(t, mgr, &CollectionMeta{
		Name:    "bson_types",
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
	})
	oid := bson.NewObjectID()
	doc, err := bson.Marshal(bson.D{
		{Key: "_id", Value: "b1"},
		{Key: "dt", Value: bson.NewDateTimeFromTime(time.Unix(1700000000, 0).UTC())},
		{Key: "oid", Value: oid},
		{Key: "bin", Value: bson.Binary{Subtype: 0, Data: []byte{1, 2, 3}}},
		{Key: "rx", Value: bson.Regex{Pattern: "^abc", Options: "i"}},
		{Key: "ts", Value: bson.Timestamp{T: 100, I: 1}},
	})
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	if _, err := col.Insert([]byte("b1"), doc); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	ctx := context.Background()
	checks := []struct {
		field string
		name  string
		code  int32
	}{
		{"dt", "date", 9},
		{"oid", "objectId", 7},
		{"bin", "binData", 5},
		{"rx", "regex", 11},
		{"ts", "timestamp", 17},
	}
	for _, ch := range checks {
		for _, v := range []FieldValue{FieldString(ch.name), FieldInt32(ch.code)} {
			res, err := col.CountDocuments(ctx, DocumentFilter{
				Predicates: []FieldPredicate{{Field: ch.field, Op: FilterOpType, Value: v}},
			}, CountOptions{})
			if err != nil {
				t.Fatalf("CountDocuments(%s, %v): %v", ch.field, v, err)
			}
			if res.Count != 1 {
				t.Fatalf("CountDocuments(%s, %v) = %d, want 1", ch.field, v, res.Count)
			}
		}
	}
}

func TestDocumentFilterTier2FailClosed(t *testing.T) {
	mgr, cleanup := openTestCollectionManagerForTier1(t, false)
	defer cleanup()

	col := createTier2TestCollection(t, mgr, &CollectionMeta{
		Name:    "fail_closed",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	})

	// Build a filter exceeding max nesting depth (17 levels of $not).
	deep := DocumentFilter{Predicates: []FieldPredicate{{Field: "a", Op: FilterOpEq, Value: FieldInt64(1)}}}
	for i := 0; i <= documentFilterMaxDepth; i++ {
		next := deep
		deep = DocumentFilter{Not: &next}
	}

	invalidFilters := []struct {
		name   string
		filter DocumentFilter
	}{
		{"mod_divisor_zero", DocumentFilter{Predicates: []FieldPredicate{{Field: "x", Op: FilterOpMod, ModDivisor: 0, ModRemainder: 0}}}},
		{"regex_invalid_syntax", DocumentFilter{Predicates: []FieldPredicate{{Field: "x", Op: FilterOpRegex, Value: FieldString("[unclosed")}}}},
		{"regex_invalid_option", DocumentFilter{Predicates: []FieldPredicate{{Field: "x", Op: FilterOpRegex, Value: FieldString("abc"), RegexOptions: "x"}}}},
		{"regex_pattern_too_long", DocumentFilter{Predicates: []FieldPredicate{{Field: "x", Op: FilterOpRegex, Value: FieldString(strings.Repeat("a", documentFilterMaxRegexPatternLen+1))}}}},
		{"regex_non_string", DocumentFilter{Predicates: []FieldPredicate{{Field: "x", Op: FilterOpRegex, Value: FieldInt64(123)}}}},
		{"size_negative", DocumentFilter{Predicates: []FieldPredicate{{Field: "x", Op: FilterOpSize, Value: FieldInt64(-1)}}}},
		{"size_non_int", DocumentFilter{Predicates: []FieldPredicate{{Field: "x", Op: FilterOpSize, Value: FieldString("2")}}}},
		{"type_unknown_name", DocumentFilter{Predicates: []FieldPredicate{{Field: "x", Op: FilterOpType, Value: FieldString("bogus")}}}},
		{"type_unknown_code", DocumentFilter{Predicates: []FieldPredicate{{Field: "x", Op: FilterOpType, Value: FieldInt32(99)}}}},
		{"exists_non_bool", DocumentFilter{Predicates: []FieldPredicate{{Field: "x", Op: FilterOpExists, Value: FieldInt64(1)}}}},
		{"elemMatch_nil", DocumentFilter{Predicates: []FieldPredicate{{Field: "x", Op: FilterOpElemMatch, ElemMatch: nil}}}},
		{"empty_top_level_field", DocumentFilter{Predicates: []FieldPredicate{{Field: "", Op: FilterOpEq, Value: FieldInt64(1)}}}},
		{"excessive_nesting_depth", deep},
	}

	ctx := context.Background()
	for _, tc := range invalidFilters {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.filter.Validate(); err == nil {
				t.Fatalf("Validate() succeeded, want error")
			}
			if _, err := col.CountDocuments(ctx, tc.filter, CountOptions{}); err == nil {
				t.Fatalf("CountDocuments succeeded, want error")
			}
			if _, _, err := col.ScanDocumentsByFilter(ctx, tc.filter, 10, 10); err == nil {
				t.Fatalf("ScanDocumentsByFilter succeeded, want error")
			}
			if _, err := col.MutateByFilter(ctx, tc.filter, DocumentMutation{
				Ops: []FieldMutation{{Op: FieldOpSet, Path: "v", Value: FieldInt64(1)}},
			}, MutateByFilterOptions{Multi: true}); err == nil {
				t.Fatalf("MutateByFilter succeeded, want error")
			}
			if _, err := col.DeleteByFilter(ctx, tc.filter, DeleteByFilterOptions{Multi: true}); err == nil {
				t.Fatalf("DeleteByFilter succeeded, want error")
			}
			if _, err := col.FindAndModify(ctx, FindAndModifyRequest{
				Filter: tc.filter,
				Remove: true,
			}); err == nil {
				t.Fatalf("FindAndModify succeeded, want error")
			}
			if _, err := col.Distinct(ctx, "x", tc.filter, DistinctOptions{}); err == nil {
				t.Fatalf("Distinct succeeded, want error")
			}
		})
	}
}

func TestDocumentFilterTier2RegexLRUCacheConcurrent(t *testing.T) {
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 150; i++ {
				pat := fmt.Sprintf("^prefix_%d_%d_[a-z]+$", worker, i)
				re, err := compileFilterRegex(pat, "i")
				if err != nil {
					t.Errorf("compileFilterRegex(%q): %v", pat, err)
					return
				}
				if !re.MatchString(fmt.Sprintf("PREFIX_%d_%d_hello", worker, i)) {
					t.Errorf("regex %q did not match", pat)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	globalFilterRegexCache.mu.Lock()
	size := len(globalFilterRegexCache.items)
	capLimit := globalFilterRegexCache.capacity
	globalFilterRegexCache.mu.Unlock()
	if size > capLimit {
		t.Fatalf("regex LRU cache size %d exceeded capacity %d", size, capLimit)
	}
}

func TestDocumentFilterTier2ElemMatchRejectsScalarsForFieldPredicates(t *testing.T) {
	formats := []DocumentFormat{DocumentFormatBSON, DocumentFormatJSON, DocumentFormatTemplateV1}
	ctx := context.Background()

	cases := []struct {
		name   string
		filter DocumentFilter
		want   []string
	}{
		{
			name: "exists_false",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{
						Field: "items",
						Op:    FilterOpElemMatch,
						ElemMatch: &DocumentFilter{
							Predicates: []FieldPredicate{
								{Field: "k", Op: FilterOpExists, Value: FieldBool(false)},
							},
						},
					},
				},
			},
			want: []string{"d1", "d2"},
		},
		{
			name: "ne_field",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{
						Field: "items",
						Op:    FilterOpElemMatch,
						ElemMatch: &DocumentFilter{
							Predicates: []FieldPredicate{
								{Field: "k", Op: FilterOpNe, Value: FieldInt64(1)},
							},
						},
					},
				},
			},
			want: []string{"d1", "d2"},
		},
		{
			name: "not_nested_field",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{
						Field: "items",
						Op:    FilterOpElemMatch,
						ElemMatch: &DocumentFilter{
							Not: &DocumentFilter{
								Predicates: []FieldPredicate{
									{Field: "k", Op: FilterOpEq, Value: FieldInt64(1)},
								},
							},
						},
					},
				},
			},
			want: []string{"d1", "d2"},
		},
		{
			name: "or_nested_field",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{
						Field: "items",
						Op:    FilterOpElemMatch,
						ElemMatch: &DocumentFilter{
							Or: []DocumentFilter{
								{Predicates: []FieldPredicate{{Field: "k", Op: FilterOpExists, Value: FieldBool(false)}}},
							},
						},
					},
				},
			},
			want: []string{"d1", "d2"},
		},
		{
			name: "scalar_empty_field_still_matches_scalars",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{
						Field: "items",
						Op:    FilterOpElemMatch,
						ElemMatch: &DocumentFilter{
							Predicates: []FieldPredicate{
								{Field: "", Op: FilterOpEq, Value: FieldInt64(5)},
							},
						},
					},
				},
			},
			want: []string{"s1"},
		},
	}

	for _, format := range formats {
		t.Run(string(format), func(t *testing.T) {
			mgr, cleanup := openTestCollectionManagerForTier1(t, false)
			defer cleanup()
			col := createTier2TestCollection(t, mgr, &CollectionMeta{
				Name:    "elem_match_scalars",
				Options: CollectionOptions{DocumentFormat: format},
			})
			docs := []struct {
				id  string
				doc string
			}{
				{"s1", `{"_id":"s1","items":[5]}`},
				{"s2", `{"_id":"s2","items":["str",null]}`},
				{"s3", `{"_id":"s3","items":[true,[1,2]]}`},
				{"d1", `{"_id":"d1","items":[{}]}`},
				{"d2", `{"_id":"d2","items":[{"other":1}]}`},
				{"d3", `{"_id":"d3","items":[{"k":1}]}`},
			}
			for _, d := range docs {
				if _, err := col.Insert([]byte(d.id), encodeTestDocForFormat(t, format, d.doc)); err != nil {
					t.Fatalf("Insert %s: %v", d.id, err)
				}
			}

			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					recs, _, err := col.ScanDocumentsByFilter(ctx, tc.filter, 0, 0)
					if err != nil {
						t.Fatalf("ScanDocumentsByFilter: %v", err)
					}
					got := sortedIDsFromRecords(recs)
					if !equalStringSlices(got, tc.want) {
						t.Fatalf("ScanDocumentsByFilter = %v, want %v", got, tc.want)
					}
					cnt, err := col.CountDocuments(ctx, tc.filter, CountOptions{})
					if err != nil {
						t.Fatalf("CountDocuments: %v", err)
					}
					if cnt.Count != int64(len(tc.want)) {
						t.Fatalf("CountDocuments = %d, want %d", cnt.Count, len(tc.want))
					}
				})
			}
		})
	}
}

func TestDocumentFilterTier2AnchoredRegexPrefixExtractionAndPushdown(t *testing.T) {
	prefixCases := []struct {
		pattern    string
		options    string
		wantPrefix string
		wantOK     bool
	}{
		{"^Alpha-.*", "", "Alpha-", true},
		{"^Alpha-[0-9]+", "", "Alpha-", true},
		{"^Alpha-?", "", "Alpha", true},
		{"^(Alpha-).*", "", "Alpha-", true},
		{"^Alpha-(?:01|02)", "", "Alpha-0", true},
		{"^Alpha-(?:a1|b2)", "", "Alpha-", true},
		{"^Alpha-.*", "s", "Alpha-", true},
		{"^Alpha-|Beta", "", "", false},
		{"(?i)^Alpha-.*", "", "", false},
		{"(?m)^Alpha-.*", "", "", false},
		{"^Alpha-.*", "i", "", false},
		{"^Alpha-.*", "m", "", false},
		{"^.*", "", "", false},
	}
	for _, tc := range prefixCases {
		got, _, _, ok := extractAnchoredRegexPrefix(tc.pattern, tc.options)
		if ok != tc.wantOK || got != tc.wantPrefix {
			t.Fatalf("extractAnchoredRegexPrefix(%q, %q) = (%q, ok=%v), want (%q, ok=%v)",
				tc.pattern, tc.options, got, ok, tc.wantPrefix, tc.wantOK)
		}
	}

	ctx := context.Background()
	for _, format := range []DocumentFormat{DocumentFormatBSON, DocumentFormatJSON, DocumentFormatTemplateV1} {
		t.Run(string(format), func(t *testing.T) {
			mgr, cleanup := openTestCollectionManagerForTier1(t, false)
			defer cleanup()
			col := createTier2TestCollection(t, mgr, &CollectionMeta{
				Name:    "regex_pushdown",
				Options: CollectionOptions{DocumentFormat: format},
				Indexes: []IndexDefinition{
					{Name: "name_1", Field: "name", ValueType: IndexValueBSONOrderedV2},
				},
			})
			for i := 0; i < 20; i++ {
				id := fmt.Sprintf("b%02d", i)
				doc := fmt.Sprintf(`{"_id":%q,"name":"Beta-%02d"}`, id, i)
				if _, err := col.Insert([]byte(id), encodeTestDocForFormat(t, format, doc)); err != nil {
					t.Fatalf("Insert %s: %v", id, err)
				}
			}
			for i := 1; i <= 2; i++ {
				id := fmt.Sprintf("a%02d", i)
				doc := fmt.Sprintf(`{"_id":%q,"name":"Alpha-%02d"}`, id, i)
				if _, err := col.Insert([]byte(id), encodeTestDocForFormat(t, format, doc)); err != nil {
					t.Fatalf("Insert %s: %v", id, err)
				}
			}

			for _, pattern := range []string{"^Alpha-.*", "^Alpha-[0-9]+", "^Alpha-?"} {
				cnt, err := col.CountDocuments(ctx, DocumentFilter{
					Predicates: []FieldPredicate{
						{Field: "name", Op: FilterOpRegex, Value: FieldString(pattern)},
					},
					MaxScanDocuments: 5,
				}, CountOptions{})
				if err != nil {
					t.Fatalf("CountDocuments(%q) with MaxScanDocuments=5 failed: %v", pattern, err)
				}
				if cnt.Count != 2 {
					t.Fatalf("CountDocuments(%q) = %d, want 2", pattern, cnt.Count)
				}
				if cnt.PrimaryDocsRead > 2 {
					t.Fatalf("CountDocuments(%q) PrimaryDocsRead = %d, want <= 2 (index pushdown)", pattern, cnt.PrimaryDocsRead)
				}
			}
		})
	}
}

func TestDocumentFilterTier2JSONRawBSONStringOperands(t *testing.T) {
	mgr, cleanup := openTestCollectionManagerForTier1(t, false)
	defer cleanup()

	col := createTier2TestCollection(t, mgr, &CollectionMeta{
		Name:    "json_raw_bson_string",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	})
	insertTier2FixtureDocs(t, col, DocumentFormatJSON)

	rawStr := func(s string) FieldValue {
		return FieldRawBSON(byte(bson.TypeString), bsoncore.AppendString(nil, s))
	}

	ctx := context.Background()
	cases := []struct {
		name   string
		filter DocumentFilter
		want   []string
	}{
		{
			name: "eq_raw_bson_string",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "dept", Op: FilterOpEq, Value: rawStr("eng")},
				},
			},
			want: []string{"d1", "d2"},
		},
		{
			name: "ne_raw_bson_string",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "dept", Op: FilterOpNe, Value: rawStr("eng")},
				},
			},
			want: []string{"d3", "d4", "d5", "d6"},
		},
		{
			name: "in_raw_bson_string",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "dept", Op: FilterOpIn, Values: []FieldValue{rawStr("eng"), rawStr("ops")}},
				},
			},
			want: []string{"d1", "d2", "d3", "d5"},
		},
		{
			name: "nin_raw_bson_string",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "dept", Op: FilterOpNin, Values: []FieldValue{rawStr("eng"), rawStr("ops")}},
				},
			},
			want: []string{"d4", "d6"},
		},
		{
			name: "nin_array_raw_bson_string",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "tags", Op: FilterOpNin, Values: []FieldValue{rawStr("go"), rawStr("ops")}},
				},
			},
			want: []string{"d4", "d6"},
		},
		{
			name: "all_raw_bson_string",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "tags", Op: FilterOpAll, Values: []FieldValue{rawStr("db"), rawStr("go")}},
				},
			},
			want: []string{"d1", "d5"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			recs, truncated, err := col.ScanDocumentsByFilter(ctx, tc.filter, 0, 0)
			if err != nil {
				t.Fatalf("ScanDocumentsByFilter: %v", err)
			}
			if truncated {
				t.Fatalf("ScanDocumentsByFilter unexpectedly truncated")
			}
			if got := sortedIDsFromRecords(recs); !equalStringSlices(got, tc.want) {
				t.Fatalf("ScanDocumentsByFilter IDs = %v, want %v", got, tc.want)
			}
			cnt, err := col.CountDocuments(ctx, tc.filter, CountOptions{})
			if err != nil {
				t.Fatalf("CountDocuments: %v", err)
			}
			if cnt.Count != int64(len(tc.want)) {
				t.Fatalf("CountDocuments = %d, want %d", cnt.Count, len(tc.want))
			}
		})
	}
}

func TestScanDocumentsByFilterBorrowedSafetyAndBounds(t *testing.T) {
	formats := []DocumentFormat{DocumentFormatBSON, DocumentFormatJSON, DocumentFormatTemplateV1}
	ctx := context.Background()

	filter := DocumentFilter{
		Predicates: []FieldPredicate{
			{Field: "dept", Op: FilterOpEq, Value: FieldString("eng")},
			{Field: "tags", Op: FilterOpAll, Values: []FieldValue{FieldString("go"), FieldString("db")}},
			{Field: "meta.tier", Op: FilterOpEq, Value: FieldInt64(2)},
		},
	}

	for _, native := range []bool{false, true} {
		mode := "legacy"
		if native {
			mode = "cow"
		}
		for _, format := range formats {
			t.Run(fmt.Sprintf("%s_%s", mode, format), func(t *testing.T) {
				mgr, cleanup := openTestCollectionManagerForTier1(t, native)
				defer cleanup()

				col := createTier2TestCollection(t, mgr, &CollectionMeta{
					Name:    "borrowed_scan_safety",
					Options: CollectionOptions{DocumentFormat: format},
				})

				const totalDocs = 30
				wantMatchIDs := make([]string, 0, 6)
				for i := 0; i < totalDocs; i++ {
					id := fmt.Sprintf("k%03d", i)
					dept := "ops"
					tier := 1
					tags := `["ops","net"]`
					if i%5 == 0 {
						dept = "eng"
						tier = 2
						tags = `["go","db","fast"]`
						wantMatchIDs = append(wantMatchIDs, id)
					}
					docJSON := fmt.Sprintf(`{"_id":%q,"dept":%q,"tags":%s,"meta":{"tier":%d},"seq":%d}`, id, dept, tags, tier, i)
					if _, err := col.Insert([]byte(id), encodeTestDocForFormat(t, format, docJSON)); err != nil {
						t.Fatalf("Insert %s: %v", id, err)
					}
				}

				// Full unindexed scan.
				recs, truncated, err := col.ScanDocumentsByFilter(ctx, filter, 0, 0)
				if err != nil {
					t.Fatalf("ScanDocumentsByFilter: %v", err)
				}
				if truncated {
					t.Fatalf("ScanDocumentsByFilter unexpectedly truncated")
				}
				if got := sortedIDsFromRecords(recs); !equalStringSlices(got, wantMatchIDs) {
					t.Fatalf("ScanDocumentsByFilter IDs = %v, want %v", got, wantMatchIDs)
				}

				// Snapshot returned bytes to verify no aliasing with iterator buffers or subsequent operations.
				snapIDs := make([][]byte, len(recs))
				snapDocs := make([][]byte, len(recs))
				for i := range recs {
					snapIDs[i] = bytes.Clone(recs[i].ID)
					snapDocs[i] = bytes.Clone(recs[i].Document)
				}

				// Run another scan and verify first scan's slices were not overwritten.
				recs2, truncated2, err := col.ScanDocumentsByFilter(ctx, filter, 0, 0)
				if err != nil || truncated2 || len(recs2) != len(recs) {
					t.Fatalf("second ScanDocumentsByFilter: len=%d truncated=%v err=%v", len(recs2), truncated2, err)
				}
				for i := range recs {
					if !bytes.Equal(recs[i].ID, snapIDs[i]) {
						t.Fatalf("recs[%d].ID mutated after second scan: got %q, want %q", i, recs[i].ID, snapIDs[i])
					}
					if !bytes.Equal(recs[i].Document, snapDocs[i]) {
						t.Fatalf("recs[%d].Document mutated after second scan", i)
					}
				}

				// Mutate returned slices in-place and verify stored documents are unaffected.
				for i := range recs {
					for j := range recs[i].ID {
						recs[i].ID[j] ^= 0xff
					}
					for j := range recs[i].Document {
						recs[i].Document[j] ^= 0xff
					}
				}
				recs3, _, err := col.ScanDocumentsByFilter(ctx, filter, 0, 0)
				if err != nil {
					t.Fatalf("third ScanDocumentsByFilter: %v", err)
				}
				if len(recs3) != len(snapIDs) {
					t.Fatalf("third ScanDocumentsByFilter len=%d, want %d", len(recs3), len(snapIDs))
				}
				for i := range recs3 {
					if !bytes.Equal(recs3[i].ID, snapIDs[i]) {
						t.Fatalf("stored ID corrupted by mutating returned slice: got %q, want %q", recs3[i].ID, snapIDs[i])
					}
					if !bytes.Equal(recs3[i].Document, snapDocs[i]) {
						t.Fatalf("stored Document corrupted by mutating returned slice")
					}
				}

				// Verify maxResults early stop sets truncated=false.
				limited, truncLimited, err := col.ScanDocumentsByFilter(ctx, filter, 2, 0)
				if err != nil {
					t.Fatalf("ScanDocumentsByFilter(maxResults=2): %v", err)
				}
				if truncLimited {
					t.Fatalf("ScanDocumentsByFilter(maxResults=2) truncated=true, want false")
				}
				if len(limited) != 2 {
					t.Fatalf("ScanDocumentsByFilter(maxResults=2) len=%d, want 2", len(limited))
				}

				// Verify maxScan truncation sets truncated=true when more docs exist.
				capped, truncCapped, err := col.ScanDocumentsByFilter(ctx, filter, 0, 6)
				if err != nil {
					t.Fatalf("ScanDocumentsByFilter(maxScan=6): %v", err)
				}
				if !truncCapped {
					t.Fatalf("ScanDocumentsByFilter(maxScan=6) truncated=false, want true")
				}
				if len(capped) != 2 {
					t.Fatalf("ScanDocumentsByFilter(maxScan=6) len=%d, want 2 (k000, k005)", len(capped))
				}

				// Verify reaching maxResults before exhausting maxScan sets truncated=false.
				both, truncBoth, err := col.ScanDocumentsByFilter(ctx, filter, 2, 6)
				if err != nil {
					t.Fatalf("ScanDocumentsByFilter(maxResults=2, maxScan=6): %v", err)
				}
				if truncBoth {
					t.Fatalf("ScanDocumentsByFilter(maxResults=2, maxScan=6) truncated=true, want false")
				}
				if len(both) != 2 {
					t.Fatalf("ScanDocumentsByFilter(maxResults=2, maxScan=6) len=%d, want 2", len(both))
				}

				// Delete a matching document and verify recs2 snapshots remain intact.
				if err := col.Delete(snapIDs[0]); err != nil {
					t.Fatalf("Delete: %v", err)
				}
				if !bytes.Equal(recs2[0].ID, snapIDs[0]) || !bytes.Equal(recs2[0].Document, snapDocs[0]) {
					t.Fatalf("recs2[0] mutated after Delete")
				}
			})
		}
	}
}

func TestDocumentFilterTier2JSONSinglePassEdgeCases(t *testing.T) {
	t.Run("duplicate_keys_first_wins", func(t *testing.T) {
		raw := []byte(`{"a":1,"b":2,"a":99,"b":100}`)
		cfMatch, err := compileDocumentFilter(DocumentFilter{
			Predicates: []FieldPredicate{
				{Field: "a", Op: FilterOpEq, Value: FieldInt64(1)},
				{Field: "b", Op: FilterOpEq, Value: FieldInt64(2)},
			},
		})
		if err != nil {
			t.Fatalf("compileDocumentFilter: %v", err)
		}
		if !cfMatch.jsonSinglePass {
			t.Fatalf("expected jsonSinglePass=true")
		}
		ok, err := cfMatch.matchJSON(raw)
		if err != nil || !ok {
			t.Fatalf("matchJSON(first key match) = (%v, %v), want (true, nil)", ok, err)
		}

		cfNoMatch, err := compileDocumentFilter(DocumentFilter{
			Predicates: []FieldPredicate{
				{Field: "a", Op: FilterOpEq, Value: FieldInt64(99)},
				{Field: "b", Op: FilterOpEq, Value: FieldInt64(2)},
			},
		})
		if err != nil {
			t.Fatalf("compileDocumentFilter: %v", err)
		}
		ok, err = cfNoMatch.matchJSON(raw)
		if err != nil || ok {
			t.Fatalf("matchJSON(second duplicate key) = (%v, %v), want (false, nil)", ok, err)
		}
	})

	t.Run("escaped_keys", func(t *testing.T) {
		raw := []byte(`{"\u0074ags":["go","db","fast"],"sc\u006fre":15}`)
		cf, err := compileDocumentFilter(DocumentFilter{
			Predicates: []FieldPredicate{
				{Field: "tags", Op: FilterOpAll, Values: []FieldValue{FieldString("db"), FieldString("go")}},
				{Field: "tags", Op: FilterOpSize, Value: FieldInt64(3)},
				{Field: "score", Op: FilterOpType, Value: FieldString("number")},
				{Field: "score", Op: FilterOpMod, ModDivisor: 5, ModRemainder: 0},
			},
		})
		if err != nil {
			t.Fatalf("compileDocumentFilter: %v", err)
		}
		ok, err := cf.matchJSON(raw)
		if err != nil || !ok {
			t.Fatalf("matchJSON(escaped keys) = (%v, %v), want (true, nil)", ok, err)
		}
	})

	t.Run("missing_fields_and_mixed_nested", func(t *testing.T) {
		raw := []byte(`{"dept":"eng","meta":{"tier":2}}`)
		cf, err := compileDocumentFilter(DocumentFilter{
			Predicates: []FieldPredicate{
				{Field: "dept", Op: FilterOpEq, Value: FieldString("eng")},
				{Field: "meta.tier", Op: FilterOpEq, Value: FieldInt64(2)},
				{Field: "absent", Op: FilterOpExists, Value: FieldBool(false)},
				{Field: "other", Op: FilterOpNe, Value: FieldString("x")},
				{Field: "nullable", Op: FilterOpEq, Value: FieldNull()},
			},
		})
		if err != nil {
			t.Fatalf("compileDocumentFilter: %v", err)
		}
		ok, err := cf.matchJSON(raw)
		if err != nil || !ok {
			t.Fatalf("matchJSON(missing+nested) = (%v, %v), want (true, nil)", ok, err)
		}

		// Non-object parent for nested predicate treats nested path as missing.
		rawNonObj := []byte(`{"dept":"eng","meta":42}`)
		ok, err = cf.matchJSON(rawNonObj)
		if err != nil || ok {
			t.Fatalf("matchJSON(non-object parent) = (%v, %v), want (false, nil)", ok, err)
		}
	})

	t.Run("more_than_64_predicates_fallback", func(t *testing.T) {
		preds := make([]FieldPredicate, 65)
		var b strings.Builder
		b.WriteByte('{')
		for i := range preds {
			if i > 0 {
				b.WriteByte(',')
			}
			k := fmt.Sprintf("f%02d", i)
			fmt.Fprintf(&b, "%q:%d", k, i)
			preds[i] = FieldPredicate{Field: k, Op: FilterOpEq, Value: FieldInt64(int64(i))}
		}
		b.WriteByte('}')
		cf, err := compileDocumentFilter(DocumentFilter{Predicates: preds})
		if err != nil {
			t.Fatalf("compileDocumentFilter(65 preds): %v", err)
		}
		if cf.jsonSinglePass {
			t.Fatalf("expected jsonSinglePass=false for >64 predicates")
		}
		ok, err := cf.matchJSON([]byte(b.String()))
		if err != nil || !ok {
			t.Fatalf("matchJSON(65 preds) = (%v, %v), want (true, nil)", ok, err)
		}
	})

	t.Run("non_object_json_fallback", func(t *testing.T) {
		cf, err := compileDocumentFilter(DocumentFilter{
			Predicates: []FieldPredicate{
				{Field: "a", Op: FilterOpExists, Value: FieldBool(false)},
				{Field: "b", Op: FilterOpNe, Value: FieldInt64(1)},
			},
		})
		if err != nil {
			t.Fatalf("compileDocumentFilter: %v", err)
		}
		ok, err := cf.matchJSON([]byte(`[1,2,3]`))
		if err != nil || !ok {
			t.Fatalf("matchJSON(array fallback) = (%v, %v), want (true, nil)", ok, err)
		}
	})

	t.Run("indexed_array_parent_path", func(t *testing.T) {
		raw := []byte(`{"items":[{"k":"a"}],"dept":"eng"}`)
		cfMatch, err := compileDocumentFilter(DocumentFilter{
			Predicates: []FieldPredicate{
				{Field: "items.[0].k", Op: FilterOpEq, Value: FieldString("a")},
				{Field: "dept", Op: FilterOpEq, Value: FieldString("eng")},
			},
		})
		if err != nil {
			t.Fatalf("compileDocumentFilter(match): %v", err)
		}
		if cfMatch.jsonSinglePass {
			t.Fatalf("expected jsonSinglePass=false for multi-segment path")
		}
		ok, err := cfMatch.matchJSON(raw)
		if err != nil || !ok {
			t.Fatalf("matchJSON(items.[0].k==a) = (%v, %v), want (true, nil)", ok, err)
		}

		cfExistsFalse, err := compileDocumentFilter(DocumentFilter{
			Predicates: []FieldPredicate{
				{Field: "items.[0].k", Op: FilterOpExists, Value: FieldBool(false)},
				{Field: "dept", Op: FilterOpEq, Value: FieldString("eng")},
			},
		})
		if err != nil {
			t.Fatalf("compileDocumentFilter(exists=false): %v", err)
		}
		ok, err = cfExistsFalse.matchJSON(raw)
		if err != nil || ok {
			t.Fatalf("matchJSON(items.[0].k exists=false) = (%v, %v), want (false, nil)", ok, err)
		}
	})

	t.Run("duplicate_parent_keys_nested_path", func(t *testing.T) {
		raw := []byte(`{"a":{},"a":{"x":1},"b":2}`)
		cfMatch, err := compileDocumentFilter(DocumentFilter{
			Predicates: []FieldPredicate{
				{Field: "a.x", Op: FilterOpEq, Value: FieldInt64(1)},
				{Field: "b", Op: FilterOpEq, Value: FieldInt64(2)},
			},
		})
		if err != nil {
			t.Fatalf("compileDocumentFilter(match): %v", err)
		}
		if cfMatch.jsonSinglePass {
			t.Fatalf("expected jsonSinglePass=false for multi-segment path")
		}
		ok, err := cfMatch.matchJSON(raw)
		if err != nil || !ok {
			t.Fatalf("matchJSON(a.x==1 && b==2) = (%v, %v), want (true, nil)", ok, err)
		}

		cfExistsFalse, err := compileDocumentFilter(DocumentFilter{
			Predicates: []FieldPredicate{
				{Field: "a.x", Op: FilterOpExists, Value: FieldBool(false)},
				{Field: "b", Op: FilterOpEq, Value: FieldInt64(2)},
			},
		})
		if err != nil {
			t.Fatalf("compileDocumentFilter(exists=false): %v", err)
		}
		ok, err = cfExistsFalse.matchJSON(raw)
		if err != nil || ok {
			t.Fatalf("matchJSON(a.x exists=false && b==2) = (%v, %v), want (false, nil)", ok, err)
		}
	})
}

func TestDocumentFilterTier2ZeroAllocs(t *testing.T) {
	if collectionsRaceEnabled {
		t.Skip("AllocsPerRun is not stable under -race")
	}

	docJSON := `{"_id":"u1","name":"Alpha-01","dept":"eng","score":15,"ratio":10.5,"tags":["go","db","fast"],"items":[{"k":"aa","v":10,"meta":{"tier":1}},{"k":"bb","v":25,"meta":{"tier":2}}],"meta":{"tier":2}}`
	formats := []DocumentFormat{DocumentFormatBSON, DocumentFormatJSON, DocumentFormatTemplateV1}

	cases := []struct {
		name   string
		filter DocumentFilter
	}{
		{
			name: "regex",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{Field: "name", Op: FilterOpRegex, Value: FieldString("^Alpha-[0-9]+$")}},
			},
		},
		{
			name: "elem_match_nested",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "items",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "k", Op: FilterOpEq, Value: FieldString("bb")},
							{Field: "meta.tier", Op: FilterOpEq, Value: FieldInt64(2)},
						},
					},
				}},
			},
		},
		{
			name: "all_size_type_mod",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "tags", Op: FilterOpAll, Values: []FieldValue{FieldString("go"), FieldString("db")}},
					{Field: "tags", Op: FilterOpSize, Value: FieldInt64(3)},
					{Field: "score", Op: FilterOpType, Value: FieldString("number")},
					{Field: "score", Op: FilterOpMod, ModDivisor: 5, ModRemainder: 0},
					{Field: "ratio", Op: FilterOpMod, ModDivisor: 3, ModRemainder: 1},
				},
			},
		},
		{
			name: "logical_or_not",
			filter: DocumentFilter{
				Or: []DocumentFilter{
					{Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpEq, Value: FieldString("ops")}}},
					{Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpEq, Value: FieldString("eng")}}},
				},
				Not: &DocumentFilter{
					Predicates: []FieldPredicate{{Field: "score", Op: FilterOpLt, Value: FieldInt64(0)}},
				},
			},
		},
		{
			name: "in_nin_ne",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "dept", Op: FilterOpIn, Values: []FieldValue{FieldString("ops"), FieldString("eng")}},
					{Field: "tags", Op: FilterOpNin, Values: []FieldValue{FieldString("rust"), FieldString("java")}},
					{Field: "tags", Op: FilterOpNe, Value: FieldString("python")},
					{Field: "meta.tier", Op: FilterOpEq, Value: FieldInt64(2)},
				},
			},
		},
	}

	for _, format := range formats {
		raw := encodeTestDocForFormat(t, format, docJSON)
		var mat *StoredDocumentJSONMaterializer
		var cleanup func()
		if format == DocumentFormatTemplateV1 {
			mgr, c := openTestCollectionManagerForTier1(t, false)
			cleanup = c
			col := createTier2TestCollection(t, mgr, &CollectionMeta{
				Name:    "zero_alloc_t2",
				Options: CollectionOptions{DocumentFormat: format},
			})
			if _, err := col.Insert([]byte("u1"), raw); err != nil {
				t.Fatalf("Insert: %v", err)
			}
			stored, found, err := col.GetInto([]byte("u1"), nil)
			if err != nil || !found {
				t.Fatalf("GetInto: found=%v err=%v", found, err)
			}
			raw = stored
			mat, err = col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
			}
		}

		for _, tc := range cases {
			compiled, err := compileDocumentFilter(tc.filter)
			if err != nil {
				t.Fatalf("compileDocumentFilter(%s): %v", tc.name, err)
			}
			t.Run(fmt.Sprintf("%s/%s", format, tc.name), func(t *testing.T) {
				var scratch []byte
				ok, err := matchCompiledStoredDocumentFilter(format, raw, compiled, mat, &scratch)
				if err != nil || !ok {
					t.Fatalf("warm match=%v err=%v", ok, err)
				}
				allocs := testing.AllocsPerRun(100, func() {
					matched, matchErr := matchCompiledStoredDocumentFilter(format, raw, compiled, mat, &scratch)
					if matchErr != nil || !matched {
						t.Fatalf("match=%v err=%v", matched, matchErr)
					}
				})
				if allocs != 0 {
					t.Fatalf("allocs/op = %.1f, want 0", allocs)
				}
			})
		}

		if mat != nil {
			_ = mat.Close()
		}
		if cleanup != nil {
			cleanup()
		}
	}
}

func BenchmarkDocumentFilterTier2(b *testing.B) {
	docJSON := `{"_id":"u1","name":"Alpha-01","dept":"eng","score":15,"tags":["go","db","fast"],"items":[{"k":"a","v":10,"meta":{"tier":1}},{"k":"b","v":25,"meta":{"tier":2}}],"meta":{"tier":2}}`
	formats := []DocumentFormat{DocumentFormatBSON, DocumentFormatJSON, DocumentFormatTemplateV1}

	filters := []struct {
		name   string
		filter DocumentFilter
	}{
		{
			name: "regex",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{Field: "name", Op: FilterOpRegex, Value: FieldString("^Alpha-[0-9]+$")}},
			},
		},
		{
			name: "elemMatch",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "items",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "k", Op: FilterOpEq, Value: FieldString("b")},
							{Field: "v", Op: FilterOpGte, Value: FieldInt64(20)},
						},
					},
				}},
			},
		},
		{
			name: "elem_match_nested",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "items",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "k", Op: FilterOpEq, Value: FieldString("b")},
							{Field: "meta.tier", Op: FilterOpEq, Value: FieldInt64(2)},
						},
					},
				}},
			},
		},
		{
			name: "all_size_type_mod",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "tags", Op: FilterOpAll, Values: []FieldValue{FieldString("go"), FieldString("db")}},
					{Field: "tags", Op: FilterOpSize, Value: FieldInt64(3)},
					{Field: "score", Op: FilterOpType, Value: FieldString("number")},
					{Field: "score", Op: FilterOpMod, ModDivisor: 5, ModRemainder: 0},
				},
			},
		},
		{
			name: "logical_or_not",
			filter: DocumentFilter{
				Or: []DocumentFilter{
					{Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpEq, Value: FieldString("ops")}}},
					{Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpEq, Value: FieldString("eng")}}},
				},
				Not: &DocumentFilter{
					Predicates: []FieldPredicate{{Field: "score", Op: FilterOpLt, Value: FieldInt64(0)}},
				},
			},
		},
	}

	for _, format := range formats {
		raw := encodeTestDocForFormat(b, format, docJSON)
		var mat *StoredDocumentJSONMaterializer
		var cleanup func()
		if format == DocumentFormatTemplateV1 {
			mgr, c := openTestCollectionManagerForTier1(b, false)
			cleanup = c
			col := createTier2TestCollection(b, mgr, &CollectionMeta{
				Name:    "bench_t2",
				Options: CollectionOptions{DocumentFormat: format},
			})
			if _, err := col.Insert([]byte("u1"), raw); err != nil {
				b.Fatalf("Insert: %v", err)
			}
			stored, found, err := col.GetInto([]byte("u1"), nil)
			if err != nil || !found {
				b.Fatalf("GetInto: found=%v err=%v", found, err)
			}
			raw = stored
			mat, err = col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				b.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
			}
		}

		for _, fc := range filters {
			compiled, err := compileDocumentFilter(fc.filter)
			if err != nil {
				b.Fatalf("compileDocumentFilter(%s): %v", fc.name, err)
			}
			b.Run(fmt.Sprintf("%s/%s", format, fc.name), func(b *testing.B) {
				var scratch []byte
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					ok, err := matchCompiledStoredDocumentFilter(format, raw, compiled, mat, &scratch)
					if err != nil || !ok {
						b.Fatalf("match=%v err=%v", ok, err)
					}
				}
			})
		}
		if mat != nil {
			_ = mat.Close()
		}
		if cleanup != nil {
			cleanup()
		}
	}
}

func BenchmarkScanDocumentsByFilter(b *testing.B) {
	const numDocs = 200
	formats := []DocumentFormat{DocumentFormatBSON, DocumentFormatJSON, DocumentFormatTemplateV1}
	ctx := context.Background()

	// Unindexed filter matching ~5% of documents (10 / 200) and exercising
	// Tier 2 predicates ($all, $size, $mod, nested path).
	filter := DocumentFilter{
		Predicates: []FieldPredicate{
			{Field: "dept", Op: FilterOpEq, Value: FieldString("eng")},
			{Field: "tags", Op: FilterOpAll, Values: []FieldValue{FieldString("go"), FieldString("db")}},
			{Field: "tags", Op: FilterOpSize, Value: FieldInt64(3)},
			{Field: "score", Op: FilterOpMod, ModDivisor: 10, ModRemainder: 0},
			{Field: "meta.tier", Op: FilterOpEq, Value: FieldInt64(2)},
		},
	}

	for _, format := range formats {
		b.Run(string(format), func(b *testing.B) {
			mgr, cleanup := openTestCollectionManagerForTier1(b, false)
			defer cleanup()

			col := createTier2TestCollection(b, mgr, &CollectionMeta{
				Name:    "bench_scan_filter_" + string(format),
				Options: CollectionOptions{DocumentFormat: format},
			})

			depts := [4]string{"eng", "ops", "sales", "ml"}
			for i := 0; i < numDocs; i++ {
				id := fmt.Sprintf("doc-%04d", i)
				dept := depts[i%len(depts)]
				tier := 1
				tags := `["ops","net"]`
				if i%20 == 0 {
					dept = "eng"
					tier = 2
					tags = `["go","db","fast"]`
				}
				docJSON := fmt.Sprintf(
					`{"_id":%q,"name":"User-%04d","dept":%q,"score":%d,"tags":%s,"meta":{"tier":%d},"payload":"%s"}`,
					id, i, dept, i*10, tags, tier, strings.Repeat("x", 128),
				)
				if _, err := col.Insert([]byte(id), encodeTestDocForFormat(b, format, docJSON)); err != nil {
					b.Fatalf("Insert %s: %v", id, err)
				}
			}

			recs, truncated, err := col.ScanDocumentsByFilter(ctx, filter, 0, 0)
			if err != nil {
				b.Fatalf("warm ScanDocumentsByFilter: %v", err)
			}
			if truncated || len(recs) != numDocs/20 {
				b.Fatalf("warm ScanDocumentsByFilter: len=%d truncated=%v, want len=%d truncated=false", len(recs), truncated, numDocs/20)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				got, trunc, err := col.ScanDocumentsByFilter(ctx, filter, 0, 0)
				if err != nil || trunc || len(got) != numDocs/20 {
					b.Fatalf("ScanDocumentsByFilter: len=%d trunc=%v err=%v", len(got), trunc, err)
				}
			}
		})
	}
}
