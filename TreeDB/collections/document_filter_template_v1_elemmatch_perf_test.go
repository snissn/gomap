package collections

import (
	"encoding/binary"
	"fmt"
	"strings"
	"testing"
)

func encodeTestTemplateV1Doc(tb testing.TB, docJSON string) ([]byte, *StoredDocumentJSONMaterializer, func()) {
	tb.Helper()
	mgr, cleanup := openTestCollectionManagerForTier1(tb, false)
	col := createTier2TestCollection(tb, mgr, &CollectionMeta{
		Name:    "tv1_em_test",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	})
	raw := encodeTestDocForFormat(tb, DocumentFormatTemplateV1, docJSON)
	if _, err := col.Insert([]byte("doc1"), raw); err != nil {
		cleanup()
		tb.Fatalf("Insert: %v", err)
	}
	stored, found, err := col.GetInto([]byte("doc1"), nil)
	if err != nil || !found {
		cleanup()
		tb.Fatalf("GetInto: found=%v err=%v", found, err)
	}
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		cleanup()
		tb.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	return stored, mat, func() {
		_ = mat.Close()
		cleanup()
	}
}

func TestDocumentFilterTemplateV1ElemMatchEdgeCases(t *testing.T) {
	t.Parallel()

	// Build a >64-field object to exercise the cachedUseMask==false path.
	var wideObjFields []string
	for i := 0; i < 66; i++ {
		wideObjFields = append(wideObjFields, fmt.Sprintf(`"f%02d":%d`, i, i))
	}
	wideDoc := fmt.Sprintf(`{"_id":1,"items":[{%s,"target":"no"},{%s,"target":"yes"}]}`,
		strings.Join(wideObjFields, ","), strings.Join(wideObjFields, ","))

	cases := []struct {
		name   string
		doc    string
		filter DocumentFilter
		want   bool
	}{
		{
			name: "unslotted_3_fields_match_second",
			doc:  `{"_id":1,"items":[{"k":"a","v":10,"meta":{"tier":1}},{"k":"b","v":25,"meta":{"tier":2}}]}`,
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
			name: "unslotted_nested_path_match",
			doc:  `{"_id":1,"items":[{"k":"a","v":10,"meta":{"tier":1}},{"k":"b","v":25,"meta":{"tier":2}}]}`,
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
			want: true,
		},
		{
			name: "unslotted_nested_path_missing_and_null_meta",
			doc:  `{"_id":1,"items":[{"k":"b","meta":null},{"k":"b","meta":42},{"k":"b","meta":{"other":1}},{"k":"b","meta":{"tier":2}}]}`,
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
			want: true,
		},
		{
			name: "slotted_objects_match_and_heterogeneous_templates",
			doc:  `{"_id":1,"items":[{"a":1,"b":"x","c":10,"d":true,"e":5},{"a":2,"b":"y","c":20,"d":false,"e":15,"extra":9},{"a":3,"b":"z","c":30,"d":true,"e":25}]}`,
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "items",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "b", Op: FilterOpEq, Value: FieldString("z")},
							{Field: "c", Op: FilterOpGte, Value: FieldInt64(25)},
							{Field: "d", Op: FilterOpEq, Value: FieldBool(true)},
						},
					},
				}},
			},
			want: true,
		},
		{
			name: "slotted_objects_missing_required_field_skipped",
			doc:  `{"_id":1,"items":[{"a":1,"b":"x","c":10,"d":true},{"a":2,"b":"y","c":20,"d":false,"target":99}]}`,
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "items",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "target", Op: FilterOpEq, Value: FieldInt64(99)},
							{Field: "d", Op: FilterOpEq, Value: FieldBool(false)},
						},
					},
				}},
			},
			want: true,
		},
		{
			name: "multiple_predicates_same_field",
			doc:  `{"_id":1,"items":[{"k":"a","v":5},{"k":"a","v":15},{"k":"a","v":35}]}`,
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "items",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "v", Op: FilterOpGte, Value: FieldInt64(10)},
							{Field: "v", Op: FilterOpLte, Value: FieldInt64(20)},
						},
					},
				}},
			},
			want: true,
		},
		{
			name: "multiple_predicates_same_field_no_match",
			doc:  `{"_id":1,"items":[{"k":"a","v":5},{"k":"a","v":35}]}`,
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "items",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "v", Op: FilterOpGte, Value: FieldInt64(10)},
							{Field: "v", Op: FilterOpLte, Value: FieldInt64(20)},
						},
					},
				}},
			},
			want: false,
		},
		{
			name: "scalar_string_range_match",
			doc:  `{"_id":1,"tags":["honolulu","bucket-05","z"]}`,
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
			name: "scalar_int_range_no_match",
			doc:  `{"_id":1,"nums":[1,5,30]}`,
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "nums",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Op: FilterOpGt, Value: FieldInt64(10)},
							{Op: FilterOpLt, Value: FieldInt64(20)},
						},
					},
				}},
			},
			want: false,
		},
		{
			name: "missing_field_exists_false_and_null_eq",
			doc:  `{"_id":1,"items":[{"k":"a","extra":1},{"k":"b"}]}`,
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
			name: "all_predicates_missing_on_object",
			doc:  `{"_id":1,"items":[{"a":1,"b":2}]}`,
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "items",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "nope", Op: FilterOpExists, Value: FieldBool(false)},
						},
					},
				}},
			},
			want: true,
		},
		{
			name: "mixed_scalars_and_objects_in_array",
			doc:  `{"_id":1,"items":[null,42,"str",[1,2],{"k":"b","v":30}]}`,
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
			doc:  `{"_id":1,"groups":[{"name":"g1","entries":[{"k":"a","v":1}]},{"name":"g2","entries":[{"k":"b","v":99}]}]}`,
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
			doc:  `{"_id":1,"items":[{"k":"a","v":5,"bad":true},{"k":"b","v":15,"bad":false}]}`,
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
			name: "non_ascii_utf8_fields_and_values",
			doc:  `{"_id":1,"items":[{"café":"naïve","n":1},{"café":"über","n":2}]}`,
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "items",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "café", Op: FilterOpEq, Value: FieldString("über")},
							{Field: "n", Op: FilterOpEq, Value: FieldInt64(2)},
						},
					},
				}},
			},
			want: true,
		},
		{
			name: "wide_object_over_64_fields",
			doc:  wideDoc,
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "items",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "f65", Op: FilterOpEq, Value: FieldInt64(65)},
							{Field: "target", Op: FilterOpEq, Value: FieldString("yes")},
						},
					},
				}},
			},
			want: true,
		},
		{
			name: "empty_array",
			doc:  `{"_id":1,"items":[]}`,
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
			name: "non_array_field",
			doc:  `{"_id":1,"items":{"k":"b","v":25}}`,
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
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			compiled, err := compileDocumentFilter(tc.filter)
			if err != nil {
				t.Fatalf("compileDocumentFilter: %v", err)
			}
			// Verify parity with JSON format.
			var jsonScratch []byte
			jsonGot, err := matchCompiledStoredDocumentFilter(DocumentFormatJSON, []byte(tc.doc), compiled, nil, &jsonScratch)
			if err != nil {
				t.Fatalf("JSON match: %v", err)
			}
			if jsonGot != tc.want {
				t.Fatalf("JSON got=%v want=%v", jsonGot, tc.want)
			}

			raw, mat, cleanup := encodeTestTemplateV1Doc(t, tc.doc)
			defer cleanup()
			var tv1Scratch []byte
			tv1Got, err := matchCompiledStoredDocumentFilter(DocumentFormatTemplateV1, raw, compiled, mat, &tv1Scratch)
			if err != nil {
				t.Fatalf("TemplateV1 match: %v", err)
			}
			if tv1Got != tc.want {
				t.Fatalf("TemplateV1 got=%v want=%v", tv1Got, tc.want)
			}
		})
	}
}

func TestDocumentFilterTemplateV1ElemMatchNativeTypes(t *testing.T) {
	t.Parallel()

	elemTpl := &templateV1Template{id: 2, fields: []string{"bin", "id", "u"}}
	rootTpl := &templateV1Template{id: 1, fields: []string{"items"}}
	resolver := &templateV1MemoryResolver{
		templatesByID: map[uint64]*templateV1Template{
			rootTpl.id: rootTpl,
			elemTpl.id: elemTpl,
		},
	}

	var elem1 []byte
	elem1 = append(elem1, templateV1KindObject)
	elem1 = appendTemplateV1Uvarint(elem1, elemTpl.id)
	elem1 = append(elem1, templateV1KindBytes)
	elem1 = appendTemplateV1Uvarint(elem1, 2)
	elem1 = append(elem1, 0x01, 0x02)
	negFive := int64(-5)
	elem1 = append(elem1, templateV1KindInt64)
	elem1 = binary.LittleEndian.AppendUint64(elem1, uint64(negFive))
	elem1 = append(elem1, templateV1KindUint64)
	elem1 = binary.LittleEndian.AppendUint64(elem1, 100)

	var elem2 []byte
	elem2 = append(elem2, templateV1KindObject)
	elem2 = appendTemplateV1Uvarint(elem2, elemTpl.id)
	elem2 = append(elem2, templateV1KindBytes)
	elem2 = appendTemplateV1Uvarint(elem2, 2)
	elem2 = append(elem2, 0xAA, 0xBB)
	elem2 = append(elem2, templateV1KindInt64)
	elem2 = binary.LittleEndian.AppendUint64(elem2, 42)
	elem2 = append(elem2, templateV1KindUint64)
	elem2 = binary.LittleEndian.AppendUint64(elem2, uint64(1)<<63+7)

	var rootValues []byte
	rootValues = append(rootValues, templateV1KindArray)
	rootValues = appendTemplateV1Uvarint(rootValues, 2)
	rootValues = append(rootValues, elem1...)
	rootValues = append(rootValues, elem2...)

	root := templateV1ObjectRef{
		templateID: rootTpl.id,
		values:     rootValues,
	}

	compiled, err := compileDocumentFilter(DocumentFilter{
		Predicates: []FieldPredicate{{
			Field: "items",
			Op:    FilterOpElemMatch,
			ElemMatch: &DocumentFilter{
				Predicates: []FieldPredicate{
					{Field: "bin", Op: FilterOpEq, Value: FieldBinary([]byte{0xAA, 0xBB})},
					{Field: "id", Op: FilterOpEq, Value: FieldInt64(42)},
					{Field: "u", Op: FilterOpGt, Value: FieldInt64(1 << 62)},
				},
			},
		}},
	})
	if err != nil {
		t.Fatalf("compileDocumentFilter: %v", err)
	}
	ok, err := compiled.matchTemplateV1(root, resolver)
	if err != nil {
		t.Fatalf("matchTemplateV1: %v", err)
	}
	if !ok {
		t.Fatalf("expected match on native TD1D bytes/int64/uint64 elemMatch")
	}
}

func TestDocumentFilterTemplateV1ElemMatchZeroAllocs(t *testing.T) {
	docJSON := `{"_id":"u1","items":[{"k":"a","v":10,"meta":{"tier":1}},{"k":"b","v":25,"meta":{"tier":2}}],"slotted":[{"a":1,"b":"x","c":10,"d":true,"e":5},{"a":2,"b":"y","c":25,"d":false,"e":15}],"tags":["go","db","fast"]}`
	raw, mat, cleanup := encodeTestTemplateV1Doc(t, docJSON)
	defer cleanup()

	filters := []struct {
		name   string
		filter DocumentFilter
	}{
		{
			name: "unslotted_elemMatch",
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
			name: "unslotted_elem_match_nested",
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
			name: "slotted_elemMatch",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "slotted",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "b", Op: FilterOpEq, Value: FieldString("y")},
							{Field: "c", Op: FilterOpGte, Value: FieldInt64(20)},
						},
					},
				}},
			},
		},
		{
			name: "scalar_elemMatch",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "tags",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Op: FilterOpGte, Value: FieldString("db")},
							{Op: FilterOpLte, Value: FieldString("fast")},
						},
					},
				}},
			},
		},
	}

	for _, tc := range filters {
		compiled, err := compileDocumentFilter(tc.filter)
		if err != nil {
			t.Fatalf("compileDocumentFilter(%s): %v", tc.name, err)
		}
		var scratch []byte
		allocs := testing.AllocsPerRun(100, func() {
			ok, err := matchCompiledStoredDocumentFilter(DocumentFormatTemplateV1, raw, compiled, mat, &scratch)
			if err != nil || !ok {
				t.Fatalf("%s: ok=%v err=%v", tc.name, ok, err)
			}
		})
		if allocs != 0 {
			t.Fatalf("%s: got %.1f allocs/op, want 0", tc.name, allocs)
		}
	}
}

func BenchmarkDocumentFilterTemplateV1ElemMatch(b *testing.B) {
	docJSON := `{"_id":"u1","items":[{"k":"a","v":10,"meta":{"tier":1}},{"k":"b","v":25,"meta":{"tier":2}}],"slotted":[{"a":1,"b":"x","c":10,"d":true,"e":5},{"a":2,"b":"y","c":15,"d":true,"e":8},{"a":3,"b":"z","c":20,"d":false,"e":12},{"a":4,"b":"w","c":30,"d":true,"e":25}],"tags":["honolulu","bucket-05","z"]}`
	raw, mat, cleanup := encodeTestTemplateV1Doc(b, docJSON)
	defer cleanup()

	cases := []struct {
		name   string
		filter DocumentFilter
	}{
		{
			name: "unslotted_2elem",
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
			name: "unslotted_nested",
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
			name: "slotted_4elem",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "slotted",
					Op:    FilterOpElemMatch,
					ElemMatch: &DocumentFilter{
						Predicates: []FieldPredicate{
							{Field: "b", Op: FilterOpEq, Value: FieldString("w")},
							{Field: "c", Op: FilterOpGte, Value: FieldInt64(25)},
							{Field: "d", Op: FilterOpEq, Value: FieldBool(true)},
						},
					},
				}},
			},
		},
		{
			name: "scalar_tags",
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
	}

	for _, tc := range cases {
		compiled, err := compileDocumentFilter(tc.filter)
		if err != nil {
			b.Fatalf("compileDocumentFilter(%s): %v", tc.name, err)
		}
		b.Run(tc.name, func(b *testing.B) {
			var scratch []byte
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				ok, err := matchCompiledStoredDocumentFilter(DocumentFormatTemplateV1, raw, compiled, mat, &scratch)
				if err != nil || !ok {
					b.Fatalf("%s: ok=%v err=%v", tc.name, ok, err)
				}
			}
		})
	}
}
