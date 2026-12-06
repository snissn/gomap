package collections

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
)

func buildUnslottedTD1D(t testing.TB, mem *templateV1MemoryResolver, id uint64, fields []string, encodedValues []byte) []byte {
	t.Helper()
	tpl := &templateV1Template{id: id, fields: fields}
	if err := mem.addTemplate(tpl); err != nil {
		t.Fatalf("addTemplate(%d): %v", id, err)
	}
	out := make([]byte, 0, len(templateV1StoredMagic)+1+len(encodedValues))
	out = append(out, templateV1StoredMagic...)
	out = appendTemplateV1Uvarint(out, id)
	out = append(out, encodedValues...)
	return out
}

func appendEncodedTD1String(dst []byte, s string) []byte {
	dst = append(dst, templateV1KindString)
	dst = appendTemplateV1Uvarint(dst, uint64(len(s)))
	return append(dst, s...)
}

func appendEncodedTD1Bytes(dst []byte, b []byte) []byte {
	dst = append(dst, templateV1KindBytes)
	dst = appendTemplateV1Uvarint(dst, uint64(len(b)))
	return append(dst, b...)
}

func appendEncodedTD1Float64(dst []byte, v float64) []byte {
	dst = append(dst, templateV1KindFloat64)
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], math.Float64bits(v))
	return append(dst, buf[:]...)
}

func appendEncodedTD1Int64(dst []byte, v int64) []byte {
	dst = append(dst, templateV1KindInt64)
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], uint64(v))
	return append(dst, buf[:]...)
}

func appendEncodedTD1Uint64(dst []byte, v uint64) []byte {
	dst = append(dst, templateV1KindUint64)
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], v)
	return append(dst, buf[:]...)
}

func appendEncodedTD1JSONNumber(dst []byte, num string) []byte {
	dst = append(dst, templateV1KindJSONNumber)
	dst = appendTemplateV1Uvarint(dst, uint64(len(num)))
	return append(dst, num...)
}

func TestDocumentFilterTemplateV1DirectParityWithJSON(t *testing.T) {
	mgr, cleanup := openTestCollectionManagerForTier1(t, false)
	defer cleanup()

	col := createTier2TestCollection(t, mgr, &CollectionMeta{
		Name:    "t2_direct_parity",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	})

	// Wide slotted document (> 65535 bytes of values forces uint32 offsets).
	widePad := strings.Repeat("x", 70000)

	jsonDocs := []struct {
		id  string
		doc string
	}{
		// Slotted normal (>= 4 fields) with nested objects, arrays, escaped strings, numbers, bools, null.
		{
			id: "slotted_normal_1",
			doc: `{"_id":"slotted_normal_1","name":"Alpha-01","dept":"eng","score":15,"big":5000000000,"ratio":10.5,"active":true,` +
				`"special":"quote\"slash\\line1\nline2\ttab\u0007café🚀",` +
				`"tags":["go","db","fast"],"nums":[6,9,12],"items":[{"k":"a","v":10},{"k":"b","v":25}],` +
				`"profile":{"rank":7,"deep":{"tag":"gold","flag":true}},"meta":null}`,
		},
		{
			id: "slotted_normal_2",
			doc: `{"_id":"slotted_normal_2","name":"alpha-02","dept":"ops","score":-6,"big":15,"ratio":3.0,"active":false,` +
				`"special":"plain text","tags":["ops","go"],"nums":[4,7],"items":[{"k":"a","v":30},{"k":"c","v":5}],` +
				`"profile":{"rank":2,"deep":{"tag":"silver","flag":false}}}`,
		},
		{
			id: "slotted_normal_3",
			doc: `{"_id":"slotted_normal_3","name":"Beta-99","dept":"sales","score":"not-a-num","ratio":7.9,"active":null,` +
				`"tags":[],"nums":[],"items":[5,"str",null,true,[1,2],{},{"other":1}],"profile":null}`,
		},
		// Unslotted root (< 4 fields) with nested unslotted object.
		{
			id:  "unslotted_small_1",
			doc: `{"_id":"unslotted_small_1","name":"Alpha-03","profile":{"rank":9}}`,
		},
		{
			id:  "unslotted_small_2",
			doc: `{"_id":"unslotted_small_2","score":0}`,
		},
	}

	type storedFixture struct {
		id  string
		raw []byte
		mat *StoredDocumentJSONMaterializer
	}
	storedDocs := make([]storedFixture, 0, len(jsonDocs)+1)

	for _, d := range jsonDocs {
		if _, err := col.Insert([]byte(d.id), encodeTestDocForFormat(t, DocumentFormatTemplateV1, d.doc)); err != nil {
			t.Fatalf("Insert(%s): %v", d.id, err)
		}
		raw, found, err := col.GetInto([]byte(d.id), nil)
		if err != nil || !found {
			t.Fatalf("GetInto(%s): found=%v err=%v", d.id, found, err)
		}
		storedDocs = append(storedDocs, storedFixture{id: d.id, raw: bytes.Clone(raw)})
	}

	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()
	for i := range storedDocs {
		storedDocs[i].mat = mat
	}

	// Prepare a slotted wide TD1D document (> 65535 value bytes, uint32 offset table)
	// directly in memory so it is not constrained by inline page size without a value log.
	wideJSON := fmt.Sprintf(`{"_id":"slotted_wide_1","blob":%q,"dept":"eng","name":"Alpha-77","profile":{"rank":11},"score":25,"tags":["wide","go","db"]}`, widePad)
	wideInput := encodeTestDocForFormat(t, DocumentFormatTemplateV1, wideJSON)
	widePrepared, _, _, wideResolver, err := prepareTemplateV1InsertDocuments([][]byte{wideInput}, nil, false, false)
	if err != nil {
		t.Fatalf("prepareTemplateV1InsertDocuments(slotted_wide_1): %v", err)
	}
	storedDocs = append(storedDocs, storedFixture{
		id:  "slotted_wide_1",
		raw: widePrepared[0],
		mat: &StoredDocumentJSONMaterializer{
			documentFormat:   DocumentFormatTemplateV1,
			templateResolver: wideResolver,
		},
	})

	// Verify we actually exercised slotted normal, slotted wide, and unslotted TD1D.
	var sawSlottedNormal, sawSlottedWide, sawUnslotted bool
	for _, sd := range storedDocs {
		ref, err := parseTemplateV1StoredDocument(sd.raw)
		if err != nil {
			t.Fatalf("parseTemplateV1StoredDocument(%s): %v", sd.id, err)
		}
		switch {
		case ref.slotted && ref.wide:
			sawSlottedWide = true
		case ref.slotted && !ref.wide:
			sawSlottedNormal = true
		default:
			sawUnslotted = true
		}
	}
	if !sawSlottedNormal || !sawSlottedWide || !sawUnslotted {
		t.Fatalf("expected all TD1D encodings exercised: slottedNormal=%v slottedWide=%v unslotted=%v",
			sawSlottedNormal, sawSlottedWide, sawUnslotted)
	}

	filters := []struct {
		name   string
		filter DocumentFilter
	}{
		{"eq_string", DocumentFilter{Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpEq, Value: FieldString("eng")}}}},
		{"eq_int", DocumentFilter{Predicates: []FieldPredicate{{Field: "score", Op: FilterOpEq, Value: FieldInt64(15)}}}},
		{"eq_float_integral", DocumentFilter{Predicates: []FieldPredicate{{Field: "ratio", Op: FilterOpEq, Value: FieldInt64(3)}}}},
		{"eq_null", DocumentFilter{Predicates: []FieldPredicate{{Field: "meta", Op: FilterOpEq, Value: FieldNull()}}}},
		{"eq_bool", DocumentFilter{Predicates: []FieldPredicate{{Field: "active", Op: FilterOpEq, Value: FieldBool(true)}}}},
		{"eq_escaped_string", DocumentFilter{Predicates: []FieldPredicate{{Field: "special", Op: FilterOpEq, Value: FieldString("quote\"slash\\line1\nline2\ttab\u0007café🚀")}}}},
		{"ne_string", DocumentFilter{Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpNe, Value: FieldString("eng")}}}},
		{"ne_null", DocumentFilter{Predicates: []FieldPredicate{{Field: "active", Op: FilterOpNe, Value: FieldNull()}}}},
		{"ne_array", DocumentFilter{Predicates: []FieldPredicate{{Field: "tags", Op: FilterOpNe, Value: FieldString("go")}}}},
		{"gt_int", DocumentFilter{Predicates: []FieldPredicate{{Field: "score", Op: FilterOpGt, Value: FieldInt64(10)}}}},
		{"gte_int", DocumentFilter{Predicates: []FieldPredicate{{Field: "score", Op: FilterOpGte, Value: FieldInt64(15)}}}},
		{"lt_int", DocumentFilter{Predicates: []FieldPredicate{{Field: "score", Op: FilterOpLt, Value: FieldInt64(0)}}}},
		{"lte_int", DocumentFilter{Predicates: []FieldPredicate{{Field: "score", Op: FilterOpLte, Value: FieldInt64(0)}}}},
		{"in_strings", DocumentFilter{Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpIn, Values: []FieldValue{FieldString("eng"), FieldString("ops")}}}}},
		{"in_null", DocumentFilter{Predicates: []FieldPredicate{{Field: "meta", Op: FilterOpIn, Values: []FieldValue{FieldNull()}}}}},
		{"nin_strings", DocumentFilter{Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpNin, Values: []FieldValue{FieldString("eng"), FieldString("ops")}}}}},
		{"nin_array", DocumentFilter{Predicates: []FieldPredicate{{Field: "tags", Op: FilterOpNin, Values: []FieldValue{FieldString("db"), FieldString("ops")}}}}},
		{"exists_true", DocumentFilter{Predicates: []FieldPredicate{{Field: "meta", Op: FilterOpExists, Value: FieldBool(true)}}}},
		{"exists_false", DocumentFilter{Predicates: []FieldPredicate{{Field: "meta", Op: FilterOpExists, Value: FieldBool(false)}}}},
		{"regex_anchored", DocumentFilter{Predicates: []FieldPredicate{{Field: "name", Op: FilterOpRegex, Value: FieldString("^Alpha-[0-9]+$")}}}},
		{"regex_case_insensitive", DocumentFilter{Predicates: []FieldPredicate{{Field: "name", Op: FilterOpRegex, Value: FieldString("^alpha-"), RegexOptions: "i"}}}},
		{"regex_multiline_escaped", DocumentFilter{Predicates: []FieldPredicate{{Field: "special", Op: FilterOpRegex, Value: FieldString("^line2\\ttab"), RegexOptions: "m"}}}},
		{"regex_dotall_unicode", DocumentFilter{Predicates: []FieldPredicate{{Field: "special", Op: FilterOpRegex, Value: FieldString("quote\".*café🚀"), RegexOptions: "s"}}}},
		{"regex_array", DocumentFilter{Predicates: []FieldPredicate{{Field: "tags", Op: FilterOpRegex, Value: FieldString("^wi")}}}},
		{"size_3", DocumentFilter{Predicates: []FieldPredicate{{Field: "tags", Op: FilterOpSize, Value: FieldInt64(3)}}}},
		{"size_0", DocumentFilter{Predicates: []FieldPredicate{{Field: "tags", Op: FilterOpSize, Value: FieldInt64(0)}}}},
		{"size_non_array", DocumentFilter{Predicates: []FieldPredicate{{Field: "name", Op: FilterOpSize, Value: FieldInt64(8)}}}},
		{"type_number", DocumentFilter{Predicates: []FieldPredicate{{Field: "score", Op: FilterOpType, Value: FieldString("number")}}}},
		{"type_int", DocumentFilter{Predicates: []FieldPredicate{{Field: "score", Op: FilterOpType, Value: FieldString("int")}}}},
		{"type_long", DocumentFilter{Predicates: []FieldPredicate{{Field: "big", Op: FilterOpType, Value: FieldString("long")}}}},
		{"type_double", DocumentFilter{Predicates: []FieldPredicate{{Field: "ratio", Op: FilterOpType, Value: FieldString("double")}}}},
		{"type_string", DocumentFilter{Predicates: []FieldPredicate{{Field: "score", Op: FilterOpType, Value: FieldString("string")}}}},
		{"type_bool", DocumentFilter{Predicates: []FieldPredicate{{Field: "active", Op: FilterOpType, Value: FieldString("bool")}}}},
		{"type_null", DocumentFilter{Predicates: []FieldPredicate{{Field: "active", Op: FilterOpType, Value: FieldString("null")}}}},
		{"type_object", DocumentFilter{Predicates: []FieldPredicate{{Field: "profile", Op: FilterOpType, Value: FieldString("object")}}}},
		{"type_array", DocumentFilter{Predicates: []FieldPredicate{{Field: "tags", Op: FilterOpType, Value: FieldString("array")}}}},
		{"type_array_elem_match", DocumentFilter{Predicates: []FieldPredicate{{Field: "items", Op: FilterOpType, Value: FieldString("bool")}}}},
		{"all_subset", DocumentFilter{Predicates: []FieldPredicate{{Field: "tags", Op: FilterOpAll, Values: []FieldValue{FieldString("db"), FieldString("go")}}}}},
		{"all_empty", DocumentFilter{Predicates: []FieldPredicate{{Field: "tags", Op: FilterOpAll, Values: nil}}}},
		{"all_scalar_single", DocumentFilter{Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpAll, Values: []FieldValue{FieldString("eng")}}}}},
		{"mod_int", DocumentFilter{Predicates: []FieldPredicate{{Field: "score", Op: FilterOpMod, ModDivisor: 5, ModRemainder: 0}}}},
		{"mod_neg_int", DocumentFilter{Predicates: []FieldPredicate{{Field: "score", Op: FilterOpMod, ModDivisor: 3, ModRemainder: 0}}}},
		{"mod_float_trunc", DocumentFilter{Predicates: []FieldPredicate{{Field: "ratio", Op: FilterOpMod, ModDivisor: 3, ModRemainder: 1}}}},
		{"mod_array", DocumentFilter{Predicates: []FieldPredicate{{Field: "nums", Op: FilterOpMod, ModDivisor: 4, ModRemainder: 0}}}},
		{"nested_object_path", DocumentFilter{Predicates: []FieldPredicate{{Field: "profile.rank", Op: FilterOpGte, Value: FieldInt64(7)}}}},
		{"nested_deep_path", DocumentFilter{Predicates: []FieldPredicate{{Field: "profile.deep.tag", Op: FilterOpEq, Value: FieldString("gold")}}}},
		{"nested_missing_intermediate", DocumentFilter{Predicates: []FieldPredicate{{Field: "profile.deep.tag", Op: FilterOpExists, Value: FieldBool(false)}}}},
		{"dotted_array_bracket_0", DocumentFilter{Predicates: []FieldPredicate{{Field: "items.[0].k", Op: FilterOpEq, Value: FieldString("a")}}}},
		{"dotted_array_bracket_1", DocumentFilter{Predicates: []FieldPredicate{{Field: "items.[1].v", Op: FilterOpEq, Value: FieldInt64(25)}}}},
		{"dotted_array_bracket_oob", DocumentFilter{Predicates: []FieldPredicate{{Field: "items.[99].k", Op: FilterOpExists, Value: FieldBool(true)}}}},
		{"dotted_array_non_bracket", DocumentFilter{Predicates: []FieldPredicate{{Field: "items.k", Op: FilterOpEq, Value: FieldString("a")}}}},
		{
			"elemMatch_object",
			DocumentFilter{Predicates: []FieldPredicate{{
				Field: "items", Op: FilterOpElemMatch,
				ElemMatch: &DocumentFilter{Predicates: []FieldPredicate{
					{Field: "k", Op: FilterOpEq, Value: FieldString("b")},
					{Field: "v", Op: FilterOpGte, Value: FieldInt64(20)},
				}},
			}}},
		},
		{
			"elemMatch_scalar",
			DocumentFilter{Predicates: []FieldPredicate{{
				Field: "nums", Op: FilterOpElemMatch,
				ElemMatch: &DocumentFilter{Predicates: []FieldPredicate{
					{Field: "", Op: FilterOpGte, Value: FieldInt64(7)},
					{Field: "", Op: FilterOpLt, Value: FieldInt64(10)},
				}},
			}}},
		},
		{
			"elemMatch_scalar_rejection_exists_false",
			DocumentFilter{Predicates: []FieldPredicate{{
				Field: "items", Op: FilterOpElemMatch,
				ElemMatch: &DocumentFilter{Predicates: []FieldPredicate{
					{Field: "k", Op: FilterOpExists, Value: FieldBool(false)},
				}},
			}}},
		},
		{
			"elemMatch_scalar_rejection_not",
			DocumentFilter{Predicates: []FieldPredicate{{
				Field: "items", Op: FilterOpElemMatch,
				ElemMatch: &DocumentFilter{Not: &DocumentFilter{Predicates: []FieldPredicate{
					{Field: "k", Op: FilterOpEq, Value: FieldString("a")},
				}}},
			}}},
		},
		{
			"logical_or_nor_not",
			DocumentFilter{
				Or: []DocumentFilter{
					{Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpEq, Value: FieldString("eng")}}},
					{Predicates: []FieldPredicate{{Field: "profile.rank", Op: FilterOpGte, Value: FieldInt64(9)}}},
				},
				Nor: []DocumentFilter{
					{Predicates: []FieldPredicate{{Field: "score", Op: FilterOpLt, Value: FieldInt64(0)}}},
				},
				Not: &DocumentFilter{
					Predicates: []FieldPredicate{{Field: "name", Op: FilterOpRegex, Value: FieldString("^Beta")}},
				},
			},
		},
	}

	for _, tc := range filters {
		compiled, err := compileDocumentFilter(tc.filter)
		if err != nil {
			t.Fatalf("compileDocumentFilter(%s): %v", tc.name, err)
		}
		for _, sd := range storedDocs {
			jsonBytes, err := sd.mat.MaterializeJSONInto(nil, sd.raw)
			if err != nil {
				t.Fatalf("MaterializeJSONInto(%s): %v", sd.id, err)
			}
			want, wantErr := compiled.matchJSON(jsonBytes)

			root, err := parseTemplateV1StoredDocument(sd.raw)
			if err != nil {
				t.Fatalf("parseTemplateV1StoredDocument(%s): %v", sd.id, err)
			}
			got, gotErr := compiled.matchTemplateV1(root, sd.mat.activeTemplateV1Resolver())
			if (gotErr != nil) != (wantErr != nil) || got != want {
				t.Fatalf("parity mismatch filter=%s doc=%s: direct=(%v, %v) json=(%v, %v)",
					tc.name, sd.id, got, gotErr, want, wantErr)
			}

			var scratch []byte
			gotDispatch, gotDispatchErr := matchCompiledStoredDocumentFilter(DocumentFormatTemplateV1, sd.raw, compiled, sd.mat, &scratch)
			if (gotDispatchErr != nil) != (wantErr != nil) || gotDispatch != want {
				t.Fatalf("dispatch mismatch filter=%s doc=%s: dispatch=(%v, %v) json=(%v, %v)",
					tc.name, sd.id, gotDispatch, gotDispatchErr, want, wantErr)
			}
		}
	}
}

func TestDocumentFilterTemplateV1NumericAndBytesKindsParity(t *testing.T) {
	mem := &templateV1MemoryResolver{
		templatesByID:   make(map[uint64]*templateV1Template),
		templatesByHash: make(map[[32]byte]*templateV1Template),
	}
	fields := []string{
		"b",
		"f_big_int",
		"f_frac",
		"f_int32",
		"f_neg_zero",
		"f_over64",
		"f_sci",
		"i32",
		"i64",
		"j_frac",
		"u32",
		"u64",
		"u_over64",
	}
	var vals []byte
	vals = appendEncodedTD1Bytes(vals, []byte("hello-bytes"))
	vals = appendEncodedTD1Float64(vals, 5000000000.0)
	vals = appendEncodedTD1Float64(vals, 10.75)
	vals = appendEncodedTD1Float64(vals, 42.0)
	vals = appendEncodedTD1Float64(vals, math.Copysign(0, -1))
	vals = appendEncodedTD1Float64(vals, 1e19)
	vals = appendEncodedTD1Float64(vals, 1e22)
	vals = appendEncodedTD1Int64(vals, 123)
	vals = appendEncodedTD1Int64(vals, 5000000000)
	vals = appendEncodedTD1JSONNumber(vals, "3.0")
	vals = appendEncodedTD1Uint64(vals, 456)
	vals = appendEncodedTD1Uint64(vals, 6000000000)
	vals = appendEncodedTD1Uint64(vals, uint64(math.MaxInt64)+100)

	raw := buildUnslottedTD1D(t, mem, 1, fields, vals)
	jsonBytes, err := appendTemplateV1StoredDocumentJSON(nil, raw, mem)
	if err != nil {
		t.Fatalf("appendTemplateV1StoredDocumentJSON: %v", err)
	}
	root, err := parseTemplateV1StoredDocument(raw)
	if err != nil {
		t.Fatalf("parseTemplateV1StoredDocument: %v", err)
	}

	typeNames := []string{"int", "long", "double", "number", "string", "binData"}
	for _, f := range fields {
		for _, tn := range typeNames {
			compiled, err := compileDocumentFilter(DocumentFilter{
				Predicates: []FieldPredicate{{Field: f, Op: FilterOpType, Value: FieldString(tn)}},
			})
			if err != nil {
				t.Fatalf("compile($type %s=%s): %v", f, tn, err)
			}
			got, gotErr := compiled.matchTemplateV1(root, mem)
			if f == "b" {
				wantBin := tn == "binData"
				if gotErr != nil || got != wantBin {
					t.Fatalf("native TD1D bytes $type=%s: got=(%v,%v), want=(%v,nil)", tn, got, gotErr, wantBin)
				}
				continue
			}
			want, wantErr := compiled.matchJSON(jsonBytes)
			if (gotErr != nil) != (wantErr != nil) || got != want {
				t.Fatalf("$type parity mismatch field=%s type=%s: direct=(%v,%v) json=(%v,%v) jsonDoc=%s",
					f, tn, got, gotErr, want, wantErr, string(jsonBytes))
			}
		}

		// $mod parity across all numeric kinds (and non-numeric bytes).
		compiledMod, err := compileDocumentFilter(DocumentFilter{
			Predicates: []FieldPredicate{{Field: f, Op: FilterOpMod, ModDivisor: 3, ModRemainder: 0}},
		})
		if err != nil {
			t.Fatalf("compile($mod %s): %v", f, err)
		}
		wantMod, wantModErr := compiledMod.matchJSON(jsonBytes)
		gotMod, gotModErr := compiledMod.matchTemplateV1(root, mem)
		if (gotModErr != nil) != (wantModErr != nil) || gotMod != wantMod {
			t.Fatalf("$mod parity mismatch field=%s: direct=(%v,%v) json=(%v,%v)",
				f, gotMod, gotModErr, wantMod, wantModErr)
		}
	}

	// Native TD1D bytes matches raw FieldBinary, not base64 FieldString or $regex.
	for _, tc := range []struct {
		name string
		flt  DocumentFilter
		want bool
	}{
		{"bytes_eq_raw", DocumentFilter{Predicates: []FieldPredicate{{Field: "b", Op: FilterOpEq, Value: FieldBinary([]byte("hello-bytes"))}}}, true},
		{"bytes_eq_b64_str", DocumentFilter{Predicates: []FieldPredicate{{Field: "b", Op: FilterOpEq, Value: FieldString("aGVsbG8tYnl0ZXM=")}}}, false},
		{"bytes_regex", DocumentFilter{Predicates: []FieldPredicate{{Field: "b", Op: FilterOpRegex, Value: FieldString("^aGVsbG8")}}}, false},
	} {
		compiled, err := compileDocumentFilter(tc.flt)
		if err != nil {
			t.Fatalf("compile(%s): %v", tc.name, err)
		}
		got, gotErr := compiled.matchTemplateV1(root, mem)
		if gotErr != nil || got != tc.want {
			t.Fatalf("%s: got=(%v,%v), want=(%v,nil)", tc.name, got, gotErr, tc.want)
		}
	}
	for _, flt := range []DocumentFilter{
		{Predicates: []FieldPredicate{{Field: "f_int32", Op: FilterOpEq, Value: FieldInt64(42)}}},
		{Predicates: []FieldPredicate{{Field: "f_neg_zero", Op: FilterOpEq, Value: FieldInt64(0)}}},
		{Predicates: []FieldPredicate{{Field: "u_over64", Op: FilterOpGt, Value: FieldInt64(math.MaxInt64)}}},
	} {
		compiled, err := compileDocumentFilter(flt)
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		want, wantErr := compiled.matchJSON(jsonBytes)
		got, gotErr := compiled.matchTemplateV1(root, mem)
		if (gotErr != nil) != (wantErr != nil) || got != want {
			t.Fatalf("parity mismatch filter=%+v: direct=(%v,%v) json=(%v,%v)",
				flt, got, gotErr, want, wantErr)
		}
	}
}

func TestDocumentFilterTemplateV1ColumnReconstructedDirectJSON(t *testing.T) {
	compiled, err := compileDocumentFilter(DocumentFilter{
		Predicates: []FieldPredicate{
			{Field: "name", Op: FilterOpRegex, Value: FieldString("^Alpha-")},
			{Field: "score", Op: FilterOpGte, Value: FieldInt64(10)},
		},
	})
	if err != nil {
		t.Fatalf("compileDocumentFilter: %v", err)
	}
	mat := &StoredDocumentJSONMaterializer{
		documentFormat:      DocumentFormatTemplateV1,
		columnReconstructed: true,
	}
	var scratch []byte
	ok, err := matchCompiledStoredDocumentFilter(
		DocumentFormatTemplateV1,
		[]byte(`{"_id":"c1","name":"Alpha-01","score":15}`),
		compiled,
		mat,
		&scratch,
	)
	if err != nil || !ok {
		t.Fatalf("columnReconstructed match = (%v, %v), want (true, nil)", ok, err)
	}
	if len(scratch) != 0 {
		t.Fatalf("expected zero scratch materialization for columnReconstructed JSON, got %d bytes", len(scratch))
	}
}

func TestDocumentFilterTemplateV1DirectZeroAllocs(t *testing.T) {
	docJSON := `{"_id":"u1","name":"Alpha-01","dept":"eng","score":15,"tags":["go","db","fast"],"items":[{"k":"a","v":10},{"k":"b","v":25}]}`
	mgr, cleanup := openTestCollectionManagerForTier1(t, false)
	defer cleanup()
	col := createTier2TestCollection(t, mgr, &CollectionMeta{
		Name:    "zero_alloc_t2",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	})
	if _, err := col.Insert([]byte("u1"), encodeTestDocForFormat(t, DocumentFormatTemplateV1, docJSON)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	stored, found, err := col.GetInto([]byte("u1"), nil)
	if err != nil || !found {
		t.Fatalf("GetInto: found=%v err=%v", found, err)
	}
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()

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
			name: "elemMatch",
			filter: DocumentFilter{
				Predicates: []FieldPredicate{{
					Field: "items", Op: FilterOpElemMatch,
					ElemMatch: &DocumentFilter{Predicates: []FieldPredicate{
						{Field: "k", Op: FilterOpEq, Value: FieldString("b")},
						{Field: "v", Op: FilterOpGte, Value: FieldInt64(20)},
					}},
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

	for _, tc := range cases {
		compiled, err := compileDocumentFilter(tc.filter)
		if err != nil {
			t.Fatalf("compileDocumentFilter(%s): %v", tc.name, err)
		}
		var scratch []byte
		allocs := testing.AllocsPerRun(100, func() {
			ok, err := matchCompiledStoredDocumentFilter(DocumentFormatTemplateV1, stored, compiled, mat, &scratch)
			if err != nil || !ok {
				t.Fatalf("%s: match=%v err=%v", tc.name, ok, err)
			}
		})
		if allocs != 0 {
			t.Fatalf("%s: expected 0 allocs/op, got %.2f", tc.name, allocs)
		}
	}
}

func TestDocumentFilterTemplateV1LargeFloat64CanonicalJSONParity(t *testing.T) {
	// float64(1000000000000000128) is above 2^53 and materializes via
	// appendTemplateV1Float64JSON as "1000000000000000100".
	const largeFloat = float64(1000000000000000128)
	const jsonInt int64 = 1000000000000000100
	const exactFloatInt int64 = 1000000000000000128

	mem := &templateV1MemoryResolver{
		templatesByID:   make(map[uint64]*templateV1Template),
		templatesByHash: make(map[[32]byte]*templateV1Template),
	}
	fields := []string{"arr", "neg", "pos"}
	var vals []byte
	vals = append(vals, templateV1KindArray, 1)
	vals = appendEncodedTD1Float64(vals, largeFloat)
	vals = appendEncodedTD1Float64(vals, -largeFloat)
	vals = appendEncodedTD1Float64(vals, largeFloat)

	raw := buildUnslottedTD1D(t, mem, 1, fields, vals)
	jsonBytes, err := appendTemplateV1StoredDocumentJSON(nil, raw, mem)
	if err != nil {
		t.Fatalf("appendTemplateV1StoredDocumentJSON: %v", err)
	}
	root, err := parseTemplateV1StoredDocument(raw)
	if err != nil {
		t.Fatalf("parseTemplateV1StoredDocument: %v", err)
	}

	filters := []struct {
		name      string
		filter    DocumentFilter
		wantMatch bool
	}{
		{"eq_json_int", DocumentFilter{Predicates: []FieldPredicate{{Field: "pos", Op: FilterOpEq, Value: FieldInt64(jsonInt)}}}, true},
		{"eq_exact_float_int", DocumentFilter{Predicates: []FieldPredicate{{Field: "pos", Op: FilterOpEq, Value: FieldInt64(exactFloatInt)}}}, false},
		{"ne_json_int", DocumentFilter{Predicates: []FieldPredicate{{Field: "pos", Op: FilterOpNe, Value: FieldInt64(jsonInt)}}}, false},
		{"gt_json_int_minus_1", DocumentFilter{Predicates: []FieldPredicate{{Field: "pos", Op: FilterOpGt, Value: FieldInt64(jsonInt - 1)}}}, true},
		{"lt_exact_float_int", DocumentFilter{Predicates: []FieldPredicate{{Field: "pos", Op: FilterOpLt, Value: FieldInt64(exactFloatInt)}}}, true},
		{"in_json_int", DocumentFilter{Predicates: []FieldPredicate{{Field: "pos", Op: FilterOpIn, Values: []FieldValue{FieldInt64(1), FieldInt64(jsonInt)}}}}, true},
		{"nin_json_int", DocumentFilter{Predicates: []FieldPredicate{{Field: "pos", Op: FilterOpNin, Values: []FieldValue{FieldInt64(jsonInt)}}}}, false},
		{"all_arr_json_int", DocumentFilter{Predicates: []FieldPredicate{{Field: "arr", Op: FilterOpAll, Values: []FieldValue{FieldInt64(jsonInt)}}}}, true},
		{"mod_3_rem_2", DocumentFilter{Predicates: []FieldPredicate{{Field: "pos", Op: FilterOpMod, ModDivisor: 3, ModRemainder: 2}}}, true},
		{"mod_3_rem_0", DocumentFilter{Predicates: []FieldPredicate{{Field: "pos", Op: FilterOpMod, ModDivisor: 3, ModRemainder: 0}}}, false},
		{"neg_eq_neg_json_int", DocumentFilter{Predicates: []FieldPredicate{{Field: "neg", Op: FilterOpEq, Value: FieldInt64(-jsonInt)}}}, true},
		{"neg_mod_3_rem_neg2", DocumentFilter{Predicates: []FieldPredicate{{Field: "neg", Op: FilterOpMod, ModDivisor: 3, ModRemainder: -2}}}, true},
		{"type_long", DocumentFilter{Predicates: []FieldPredicate{{Field: "pos", Op: FilterOpType, Value: FieldString("long")}}}, true},
		{"type_double", DocumentFilter{Predicates: []FieldPredicate{{Field: "pos", Op: FilterOpType, Value: FieldString("double")}}}, false},
		{"type_number", DocumentFilter{Predicates: []FieldPredicate{{Field: "pos", Op: FilterOpType, Value: FieldString("number")}}}, true},
	}

	for _, tc := range filters {
		compiled, err := compileDocumentFilter(tc.filter)
		if err != nil {
			t.Fatalf("compile(%s): %v", tc.name, err)
		}
		want, wantErr := compiled.matchJSON(jsonBytes)
		got, gotErr := compiled.matchTemplateV1(root, mem)
		if (gotErr != nil) != (wantErr != nil) || got != want {
			t.Fatalf("large float parity mismatch %s: direct=(%v,%v) json=(%v,%v) jsonDoc=%s",
				tc.name, got, gotErr, want, wantErr, string(jsonBytes))
		}
		if got != tc.wantMatch {
			t.Fatalf("large float %s = %v, want %v (jsonDoc=%s)", tc.name, got, tc.wantMatch, string(jsonBytes))
		}
	}
}

func TestDocumentFilterTemplateV1InvalidUTF8NormalizationParity(t *testing.T) {
	input, err := EncodeTemplateV1Document(
		[]string{"_id", "multi", "s", "tags"},
		[]any{"badutf8", "x\xff\xfey", "a\xffb", []any{"a\xffb", "ok"}},
	)
	if err != nil {
		t.Fatalf("EncodeTemplateV1Document: %v", err)
	}
	prepared, _, _, resolver, err := prepareTemplateV1InsertDocuments([][]byte{input}, nil, false, false)
	if err != nil {
		t.Fatalf("prepareTemplateV1InsertDocuments: %v", err)
	}
	raw := prepared[0]
	mat := &StoredDocumentJSONMaterializer{
		documentFormat:   DocumentFormatTemplateV1,
		templateResolver: resolver,
	}
	jsonBytes, err := mat.MaterializeJSONInto(nil, raw)
	if err != nil {
		t.Fatalf("MaterializeJSONInto: %v", err)
	}
	root, err := parseTemplateV1StoredDocument(raw)
	if err != nil {
		t.Fatalf("parseTemplateV1StoredDocument: %v", err)
	}

	filters := []struct {
		name      string
		filter    DocumentFilter
		wantMatch bool
	}{
		{"eq_replacement", DocumentFilter{Predicates: []FieldPredicate{{Field: "s", Op: FilterOpEq, Value: FieldString("a\ufffdb")}}}, true},
		{"eq_raw_invalid", DocumentFilter{Predicates: []FieldPredicate{{Field: "s", Op: FilterOpEq, Value: FieldString("a\xffb")}}}, false},
		{"ne_replacement", DocumentFilter{Predicates: []FieldPredicate{{Field: "s", Op: FilterOpNe, Value: FieldString("a\ufffdb")}}}, false},
		{"in_replacement", DocumentFilter{Predicates: []FieldPredicate{{Field: "s", Op: FilterOpIn, Values: []FieldValue{FieldString("other"), FieldString("a\ufffdb")}}}}, true},
		{"nin_replacement", DocumentFilter{Predicates: []FieldPredicate{{Field: "s", Op: FilterOpNin, Values: []FieldValue{FieldString("a\ufffdb")}}}}, false},
		{"all_tags_replacement", DocumentFilter{Predicates: []FieldPredicate{{Field: "tags", Op: FilterOpAll, Values: []FieldValue{FieldString("a\ufffdb"), FieldString("ok")}}}}, true},
		{"regex_replacement", DocumentFilter{Predicates: []FieldPredicate{{Field: "s", Op: FilterOpRegex, Value: FieldString("^a\ufffdb$")}}}, true},
		{"multi_consecutive_invalid_bytes", DocumentFilter{Predicates: []FieldPredicate{{Field: "multi", Op: FilterOpEq, Value: FieldString("x\ufffd\ufffdy")}}}, true},
	}

	for _, tc := range filters {
		compiled, err := compileDocumentFilter(tc.filter)
		if err != nil {
			t.Fatalf("compile(%s): %v", tc.name, err)
		}
		want, wantErr := compiled.matchJSON(jsonBytes)
		got, gotErr := compiled.matchTemplateV1(root, resolver)
		if (gotErr != nil) != (wantErr != nil) || got != want {
			t.Fatalf("invalid UTF-8 parity mismatch %s: direct=(%v,%v) json=(%v,%v) jsonDoc=%s",
				tc.name, got, gotErr, want, wantErr, string(jsonBytes))
		}
		if got != tc.wantMatch {
			t.Fatalf("invalid UTF-8 %s = %v, want %v (jsonDoc=%s)", tc.name, got, tc.wantMatch, string(jsonBytes))
		}
	}
}

func TestDocumentFilterTemplateV1InvalidUTF8FieldNameParity(t *testing.T) {
	input, err := EncodeTemplateV1Document(
		[]string{"_id", "a\xffb", "nested\xffk", "x\xff\xfey"},
		[]any{
			"badkey",
			int64(7),
			map[string]any{"inner\xfek": int64(42)},
			int64(99),
		},
	)
	if err != nil {
		t.Fatalf("EncodeTemplateV1Document: %v", err)
	}
	prepared, _, _, resolver, err := prepareTemplateV1InsertDocuments([][]byte{input}, nil, false, false)
	if err != nil {
		t.Fatalf("prepareTemplateV1InsertDocuments: %v", err)
	}
	raw := prepared[0]
	mat := &StoredDocumentJSONMaterializer{
		documentFormat:   DocumentFormatTemplateV1,
		templateResolver: resolver,
	}
	jsonBytes, err := mat.MaterializeJSONInto(nil, raw)
	if err != nil {
		t.Fatalf("MaterializeJSONInto: %v", err)
	}
	root, err := parseTemplateV1StoredDocument(raw)
	if err != nil {
		t.Fatalf("parseTemplateV1StoredDocument: %v", err)
	}

	filters := []struct {
		name      string
		filter    DocumentFilter
		wantMatch bool
	}{
		{"eq_normalized_key", DocumentFilter{Predicates: []FieldPredicate{{Field: "a\ufffdb", Op: FilterOpEq, Value: FieldInt64(7)}}}, true},
		{"eq_raw_invalid_key", DocumentFilter{Predicates: []FieldPredicate{{Field: "a\xffb", Op: FilterOpEq, Value: FieldInt64(7)}}}, false},
		{"exists_true_normalized_key", DocumentFilter{Predicates: []FieldPredicate{{Field: "a\ufffdb", Op: FilterOpExists, Value: FieldBool(true)}}}, true},
		{"exists_false_normalized_key", DocumentFilter{Predicates: []FieldPredicate{{Field: "a\ufffdb", Op: FilterOpExists, Value: FieldBool(false)}}}, false},
		{"exists_true_raw_invalid_key", DocumentFilter{Predicates: []FieldPredicate{{Field: "a\xffb", Op: FilterOpExists, Value: FieldBool(true)}}}, false},
		{"exists_false_raw_invalid_key", DocumentFilter{Predicates: []FieldPredicate{{Field: "a\xffb", Op: FilterOpExists, Value: FieldBool(false)}}}, true},
		{"eq_multi_invalid_key", DocumentFilter{Predicates: []FieldPredicate{{Field: "x\ufffd\ufffdy", Op: FilterOpEq, Value: FieldInt64(99)}}}, true},
		{"nested_normalized_path", DocumentFilter{Predicates: []FieldPredicate{{Field: "nested\ufffdk.inner\ufffdk", Op: FilterOpEq, Value: FieldInt64(42)}}}, true},
		{"nested_raw_invalid_path", DocumentFilter{Predicates: []FieldPredicate{{Field: "nested\xffk.inner\xfek", Op: FilterOpEq, Value: FieldInt64(42)}}}, false},
		{"nested_exists_true_normalized", DocumentFilter{Predicates: []FieldPredicate{{Field: "nested\ufffdk.inner\ufffdk", Op: FilterOpExists, Value: FieldBool(true)}}}, true},
	}

	for _, tc := range filters {
		compiled, err := compileDocumentFilter(tc.filter)
		if err != nil {
			t.Fatalf("compile(%s): %v", tc.name, err)
		}
		want, wantErr := compiled.matchJSON(jsonBytes)
		got, gotErr := compiled.matchTemplateV1(root, resolver)
		if (gotErr != nil) != (wantErr != nil) || got != want {
			t.Fatalf("invalid UTF-8 field name parity mismatch %s: direct=(%v,%v) json=(%v,%v) jsonDoc=%s",
				tc.name, got, gotErr, want, wantErr, string(jsonBytes))
		}
		if got != tc.wantMatch {
			t.Fatalf("invalid UTF-8 field name %s = %v, want %v (jsonDoc=%s)", tc.name, got, tc.wantMatch, string(jsonBytes))
		}
	}
}

func TestDocumentFilterTemplateV1NativeAdmissionBudgetEnforced(t *testing.T) {
	mgr, cleanup := openTestCollectionManagerForTier1(t, true)
	defer cleanup()

	col := createTier2TestCollection(t, mgr, &CollectionMeta{
		Name:    "t2_native_admission",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	})
	docJSON := `{"_id":"n1","name":"Alpha-01","dept":"eng","score":15,"tags":["go","db"]}`
	if _, err := col.Insert([]byte("n1"), encodeTestDocForFormat(t, DocumentFormatTemplateV1, docJSON)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	stored, found, err := col.GetInto([]byte("n1"), nil)
	if err != nil || !found {
		t.Fatalf("GetInto: found=%v err=%v", found, err)
	}
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()
	if mat.nativeRead == nil {
		t.Fatalf("expected nativeRead to be populated in native COW mode")
	}

	compiled, err := compileDocumentFilter(DocumentFilter{
		Predicates: []FieldPredicate{
			{Field: "name", Op: FilterOpRegex, Value: FieldString("^Alpha-")},
			{Field: "score", Op: FilterOpEq, Value: FieldInt64(15)},
		},
	})
	if err != nil {
		t.Fatalf("compileDocumentFilter: %v", err)
	}

	if err := mat.nativeRead.database.JoinNativeSemanticCleanup(); err != nil && !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
		t.Fatalf("JoinNativeSemanticCleanup: %v", err)
	}
	budget, ok := mat.nativeRead.capture.NativeAllocator().(*memtable.COWBudget)
	if !ok {
		t.Fatalf("expected *memtable.COWBudget, got %T", mat.nativeRead.capture.NativeAllocator())
	}
	blocker, err := budget.AcquireExternal(0)
	if err != nil {
		t.Fatalf("AcquireExternal(0): %v", err)
	}
	var held uint64
	for {
		avail := budget.Limits().MaxInFlightBytes - budget.Stats().ReservedBytes
		if avail > 0 {
			held += avail
			if err := blocker.Resize(held); err != nil {
				blocker.Close()
				t.Fatalf("Resize(%d): %v", held, err)
			}
		}
		probe, probeErr := budget.AcquireExternal(0)
		if errors.Is(probeErr, memtable.ErrCOWCapacity) {
			break
		}
		if probeErr != nil {
			blocker.Close()
			t.Fatalf("probe AcquireExternal(0): %v", probeErr)
		}
		probe.Close()
	}

	var scratch []byte
	matched, matchErr := matchCompiledStoredDocumentFilter(DocumentFormatTemplateV1, stored, compiled, mat, &scratch)
	blocker.Close()
	if !errors.Is(matchErr, memtable.ErrCOWCapacity) {
		t.Fatalf("expected memtable.ErrCOWCapacity under exhausted native budget, got matched=%v err=%v", matched, matchErr)
	}

	// After releasing capacity, direct native evaluation succeeds cleanly.
	matched, matchErr = matchCompiledStoredDocumentFilter(DocumentFormatTemplateV1, stored, compiled, mat, &scratch)
	if matchErr != nil || !matched {
		t.Fatalf("post-release direct native filter = (%v, %v), want (true, nil)", matched, matchErr)
	}
}

func TestDocumentFilterTemplateV1NativeBytesConversionBufferAdmission(t *testing.T) {
	mgr, cleanup := openTestCollectionManagerForTier1(t, true)
	defer cleanup()

	col := createTier2TestCollection(t, mgr, &CollectionMeta{
		Name:    "t2_native_bytes_admit",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	})
	payload := bytes.Repeat([]byte{'A'}, 64*1024)
	input, err := EncodeTemplateV1Document(
		[]string{"_id", "blob"},
		[]any{"b1", payload},
	)
	if err != nil {
		t.Fatalf("EncodeTemplateV1Document: %v", err)
	}
	if _, err := col.Insert([]byte("b1"), input); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	stored, found, err := col.GetInto([]byte("b1"), nil)
	if err != nil || !found {
		t.Fatalf("GetInto: found=%v err=%v", found, err)
	}
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()

	compiledRegex, err := compileDocumentFilter(DocumentFilter{
		Predicates: []FieldPredicate{
			{Field: "blob", Op: FilterOpRegex, Value: FieldString("^QUFB")},
		},
	})
	if err != nil {
		t.Fatalf("compileDocumentFilter(regex): %v", err)
	}
	compiledEq, err := compileDocumentFilter(DocumentFilter{
		Predicates: []FieldPredicate{
			{Field: "blob", Op: FilterOpEq, Value: FieldString("nope")},
		},
	})
	if err != nil {
		t.Fatalf("compileDocumentFilter(eq): %v", err)
	}

	compiledBinEq, err := compileDocumentFilter(DocumentFilter{
		Predicates: []FieldPredicate{
			{Field: "blob", Op: FilterOpEq, Value: FieldBinary(bytes.Repeat([]byte("A"), 64*1024))},
		},
	})
	if err != nil {
		t.Fatalf("compileDocumentFilter(bin eq): %v", err)
	}

	// Warm the template cache on mat.nativeRead first; native TD1D bytes compare
	// directly without base64 conversion, so $regex and FieldString do not match.
	var scratch []byte
	if ok, err := matchCompiledStoredDocumentFilter(DocumentFormatTemplateV1, stored, compiledBinEq, mat, &scratch); err != nil || !ok {
		t.Fatalf("warm bin eq filter = (%v, %v), want (true, nil)", ok, err)
	}
	if ok, err := matchCompiledStoredDocumentFilter(DocumentFormatTemplateV1, stored, compiledRegex, mat, &scratch); err != nil || ok {
		t.Fatalf("warm regex filter = (%v, %v), want (false, nil)", ok, err)
	}

	// Leave only 16 KiB headroom — enough for cached template lookup, far below
	// the ~87 KiB legacy base64 conversion buffer. Direct raw-byte comparison
	// allocates zero conversion buffer, so all filters succeed under tight budget.
	budget := mat.nativeRead.capture.NativeAllocator().(*memtable.COWBudget)
	blocker, err := budget.AcquireExternal(0)
	if err != nil {
		t.Fatalf("AcquireExternal(0): %v", err)
	}
	const headroom = 16 * 1024
	avail := budget.Limits().MaxInFlightBytes - budget.Stats().ReservedBytes
	if avail > headroom {
		if err := blocker.Resize(avail - headroom); err != nil {
			blocker.Close()
			t.Fatalf("Resize: %v", err)
		}
	}

	binOK, binErr := matchCompiledStoredDocumentFilter(DocumentFormatTemplateV1, stored, compiledBinEq, mat, &scratch)
	regexOK, regexErr := matchCompiledStoredDocumentFilter(DocumentFormatTemplateV1, stored, compiledRegex, mat, &scratch)
	eqOK, eqErr := matchCompiledStoredDocumentFilter(DocumentFormatTemplateV1, stored, compiledEq, mat, &scratch)
	blocker.Close()

	if binErr != nil || !binOK {
		t.Fatalf("tight-budget bin eq = (%v, %v), want (true, nil)", binOK, binErr)
	}
	if regexErr != nil || regexOK {
		t.Fatalf("tight-budget regex = (%v, %v), want (false, nil)", regexOK, regexErr)
	}
	if eqErr != nil || eqOK {
		t.Fatalf("tight-budget string eq = (%v, %v), want (false, nil)", eqOK, eqErr)
	}
}

func TestDocumentFilterTemplateV1SignedBracketArrayIndexParity(t *testing.T) {
	input := encodeTestDocForFormat(t, DocumentFormatTemplateV1, `{"_id":"s1","arr":[7,11]}`)
	prepared, _, _, resolver, err := prepareTemplateV1InsertDocuments([][]byte{input}, nil, false, false)
	if err != nil {
		t.Fatalf("prepareTemplateV1InsertDocuments: %v", err)
	}
	raw := prepared[0]
	mat := &StoredDocumentJSONMaterializer{
		documentFormat:   DocumentFormatTemplateV1,
		templateResolver: resolver,
	}
	jsonBytes, err := mat.MaterializeJSONInto(nil, raw)
	if err != nil {
		t.Fatalf("MaterializeJSONInto: %v", err)
	}
	root, err := parseTemplateV1StoredDocument(raw)
	if err != nil {
		t.Fatalf("parseTemplateV1StoredDocument: %v", err)
	}

	cases := []struct {
		name      string
		field     string
		wantVal   int64
		wantMatch bool
	}{
		{"plus_zero", "arr.[+0]", 7, true},
		{"minus_zero", "arr.[-0]", 7, true},
		{"plus_one", "arr.[+1]", 11, true},
		{"minus_one", "arr.[-1]", 7, false},
	}
	for _, tc := range cases {
		compiled, err := compileDocumentFilter(DocumentFilter{
			Predicates: []FieldPredicate{{Field: tc.field, Op: FilterOpEq, Value: FieldInt64(tc.wantVal)}},
		})
		if err != nil {
			t.Fatalf("compile(%s): %v", tc.name, err)
		}
		want, wantErr := compiled.matchJSON(jsonBytes)
		got, gotErr := compiled.matchTemplateV1(root, resolver)
		if (gotErr != nil) != (wantErr != nil) || got != want {
			t.Fatalf("signed bracket index parity mismatch %s (%s): direct=(%v,%v) json=(%v,%v)",
				tc.name, tc.field, got, gotErr, want, wantErr)
		}
		if got != tc.wantMatch {
			t.Fatalf("signed bracket index %s (%s) = %v, want %v", tc.name, tc.field, got, tc.wantMatch)
		}
	}
}
