package collections

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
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

func BenchmarkDocumentFilterTier2(b *testing.B) {
	docJSON := `{"_id":"u1","name":"Alpha-01","dept":"eng","score":15,"tags":["go","db","fast"],"items":[{"k":"a","v":10},{"k":"b","v":25}]}`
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
