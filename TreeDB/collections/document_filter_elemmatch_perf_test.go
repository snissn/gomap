package collections

import (
	"fmt"
	"testing"
)

func TestDocumentFilterJSONElemMatchEdgeCases(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		doc    string
		filter DocumentFilter
		want   bool
	}{
		{
			name: "scalar_string_range_match",
			doc:  `{"_id":1,"tags":["honolulu","bucket-05"]}`,
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "tags",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Op: FilterOpGte, Value: FieldString("bucket-05")},
							{Op: FilterOpLte, Value: FieldString("bucket-06")},
						},
					},
				}},
			},
			want: true,
		},
		{
			name: "scalar_string_range_no_match",
			doc:  `{"_id":2,"tags":["honolulu","bucket-07"]}`,
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "tags",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Op: FilterOpGte, Value: FieldString("bucket-05")},
							{Op: FilterOpLte, Value: FieldString("bucket-06")},
						},
					},
				}},
			},
			want: false,
		},
		{
			name: "scalar_escaped_string",
			doc:  `{"tags":["nope","a\"b\\c\u0021"]}`,
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "tags",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Op: FilterOpEq, Value: FieldString(`a"b\c!`)},
						},
					},
				}},
			},
			want: true,
		},
		{
			name: "object_early_fail_with_braces_in_string",
			doc:  `{"items":[{"k":"a","note":"} { \" }","nested":{"x":{"y":1}}},{"k":"b","v":25,"tail":{"z":9}}]}`,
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
			want: true,
		},
		{
			name: "object_duplicate_keys_first_wins",
			doc:  `{"items":[{"k":"a","k":"b","v":25}]}`,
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
			want: false,
		},
		{
			name: "object_escaped_key_and_value",
			doc:  `{"items":[{"k\u0065y":"val\"1","n":10}]}`,
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "items",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "key", Op: FilterOpEq, Value: FieldString(`val"1`)},
							{Field: "n", Op: FilterOpEq, Value: FieldInt64(10)},
						},
					},
				}},
			},
			want: true,
		},
		{
			name: "object_missing_field_exists_false_and_null_eq",
			doc:  `{"items":[{"k":"a","extra":1},{"k":"b"}]}`,
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "items",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "k", Op: FilterOpEq, Value: FieldString("b")},
							{Field: "extra", Op: FilterOpExists, Value: FieldBool(false)},
							{Field: "missing", Op: FilterOpEq, Value: FieldNull()},
						},
					},
				}},
			},
			want: true,
		},
		{
			name: "object_mixed_with_scalars_in_array",
			doc:  `{"items":[null,42,"str",[1,2],{"k":"b","v":30}]}`,
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "items",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "k", Op: FilterOpEq, Value: FieldString("b")},
							{Field: "v", Op: FilterOpEq, Value: FieldInt64(30)},
						},
					},
				}},
			},
			want: true,
		},
		{
			name: "nested_elemmatch",
			doc:  `{"groups":[{"name":"g1","entries":[{"k":"a","v":1}]},{"name":"g2","entries":[{"k":"b","v":99}]}]}`,
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "groups",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "name", Op: FilterOpEq, Value: FieldString("g2")},
							{
								Field: "entries",
								Op:    FilterOpElemMatch,
								ElemMatch: &DocumentFilter{
									Predicates: []FieldPredicate{
										{Field: "k", Op: FilterOpEq, Value: FieldString("b")},
										{Field: "v", Op: FilterOpGte, Value: FieldInt64(50)},
									},
								},
							},
						},
					},
				}},
			},
			want: true,
		},
		{
			name: "elemmatch_with_or_nor_not",
			doc:  `{"items":[{"k":"a","v":5,"bad":true},{"k":"b","v":15,"bad":false}]}`,
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "items",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "v", Op: FilterOpGte, Value: FieldInt64(10)},
						},
						Or: []DocumentFilter{
							{Predicates: []FieldPredicate{{Field: "k", Op: FilterOpEq, Value: FieldString("x")}}},
							{Predicates: []FieldPredicate{{Field: "k", Op: FilterOpEq, Value: FieldString("b")}}},
						},
						Nor: []DocumentFilter{
							{Predicates: []FieldPredicate{{Field: "bad", Op: FilterOpEq, Value: FieldBool(true)}}},
						},
						Not: &DocumentFilter{
							Predicates: []FieldPredicate{{Field: "v", Op: FilterOpGt, Value: FieldInt64(100)}},
						},
					},
				}},
			},
			want: true,
		},
		{
			name: "elemmatch_non_array_field",
			doc:  `{"items":{"k":"b","v":25}}`,
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "items",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "k", Op: FilterOpEq, Value: FieldString("b")},
						},
					},
				}},
			},
			want: false,
		},
		{
			name: "elemmatch_empty_array",
			doc:  `{"items":[]}`,
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "items",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "k", Op: FilterOpEq, Value: FieldString("b")},
						},
					},
				}},
			},
			want: false,
		},
		{
			name: "elemmatch_boolean_and_float_number",
			doc:  `{"items":[{"ok":true,"score":12.5},{"ok":false,"score":25.5}]}`,
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "items",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "ok", Op: FilterOpEq, Value: FieldBool(true)},
							{Field: "score", Op: FilterOpGt, Value: FieldInt64(12)},
						},
					},
				}},
			},
			want: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cf, err := compileDocumentFilter(tc.filter)
			if err != nil {
				t.Fatalf("compileDocumentFilter: %v", err)
			}
			got, err := cf.matchJSON([]byte(tc.doc))
			if err != nil {
				t.Fatalf("matchJSON: %v", err)
			}
			if got != tc.want {
				t.Fatalf("matchJSON = %v, want %v (doc=%s)", got, tc.want, tc.doc)
			}
		})
	}
}

func BenchmarkDocumentFilterJSONElemMatchScan2000(b *testing.B) {
	const numDocs = 2000
	cities := []string{"honolulu", "austin", "seattle", "denver", "boston", "chicago", "miami", "portland"}
	regions := []string{"us-east", "us-west", "eu-central", "ap-south"}
	docs := make([][]byte, numDocs)
	for i := 0; i < numDocs; i++ {
		idx := i % 32
		city := cities[idx%len(cities)]
		bucket := fmt.Sprintf("bucket-%02d", idx)
		docs[i] = []byte(fmt.Sprintf(
			`{"_id":%d,"email":"user%011d@example.com","age":%d,"tags":[%q,%q],"events":[{"seq":0,"kind":"view","region":%q,"score":%d},{"seq":1,"kind":"hover","region":%q,"score":%d},{"seq":2,"kind":"click","region":%q,"score":%d},{"seq":3,"kind":"purchase","region":%q,"score":%d}]}`,
			i, i, 18+(i%67), city, bucket,
			regions[i%len(regions)], i%100,
			regions[(i+1)%len(regions)], (i*7)%100,
			regions[(i+2)%len(regions)], (i*3)%100,
			regions[(i+3)%len(regions)], (i*11)%100,
		))
	}

	cases := []struct {
		name   string
		filter DocumentFilter
	}{
		{
			name: "scalar_tier2_elem_match",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "tags",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Op: FilterOpGte, Value: FieldString("bucket-05")},
							{Op: FilterOpLte, Value: FieldString("bucket-06")},
						},
					},
				}},
			},
		},
		{
			name: "doc_2pred",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "events",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "kind", Op: FilterOpEq, Value: FieldString("click")},
							{Field: "score", Op: FilterOpGte, Value: FieldInt64(90)},
						},
					},
				}},
			},
		},
		{
			name: "doc_3pred",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "events",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "kind", Op: FilterOpEq, Value: FieldString("click")},
							{Field: "region", Op: FilterOpEq, Value: FieldString("us-west")},
							{Field: "score", Op: FilterOpGte, Value: FieldInt64(85)},
						},
					},
				}},
			},
		},
	}

	for _, tc := range cases {
		compiled, err := compileDocumentFilter(tc.filter)
		if err != nil {
			b.Fatalf("compileDocumentFilter(%s): %v", tc.name, err)
		}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			var matched int
			for i := 0; i < b.N; i++ {
				matched = 0
				for j := range docs {
					ok, err := compiled.matchJSON(docs[j])
					if err != nil {
						b.Fatalf("matchJSON: %v", err)
					}
					if ok {
						matched++
					}
				}
			}
			if matched == 0 {
				b.Fatalf("expected matches for %s", tc.name)
			}
		})
	}
}
