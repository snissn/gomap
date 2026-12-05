package collections

import (
	"bytes"
	"context"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestDocumentFilterTD1DBytesVsBase64String(t *testing.T) {
	ctx := context.Background()
	_, mgr := openRowSchemaTestDB(t)

	// Schemaless TemplateV1 collections (unindexed + BSONOrderedV2 indexed).
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "td1d_bytes_unindexed",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}); err != nil {
		t.Fatalf("CreateCollection unindexed: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "td1d_bytes_indexed",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
		Indexes: []IndexDefinition{
			{Name: "idx_val", Field: "val", ValueType: IndexValueBSONOrderedV2},
		},
	}); err != nil {
		t.Fatalf("CreateCollection indexed: %v", err)
	}

	uCol, err := mgr.OpenCollection("td1d_bytes_unindexed")
	if err != nil {
		t.Fatalf("OpenCollection unindexed: %v", err)
	}
	iCol, err := mgr.OpenCollection("td1d_bytes_indexed")
	if err != nil {
		t.Fatalf("OpenCollection indexed: %v", err)
	}

	docBin := mustEncodeTemplateV1Val(t, []byte("abc"))
	docStr := mustEncodeTemplateV1Val(t, "YWJj") // base64("abc")
	for _, col := range []*Collection{uCol, iCol} {
		if _, err := col.Insert([]byte("d_bin"), docBin); err != nil {
			t.Fatalf("Insert d_bin: %v", err)
		}
		if _, err := col.Insert([]byte("d_str"), docStr); err != nil {
			t.Fatalf("Insert d_str: %v", err)
		}
	}

	// 1. FieldBinary([]byte("abc")) must match ONLY d_bin, NOT d_str.
	binFilter := DocumentFilter{
		Predicates: []FieldPredicate{{Field: "val", Op: FilterOpEq, Value: FieldBinary([]byte("abc"))}},
	}
	uBinCnt, err := uCol.CountDocuments(ctx, binFilter, CountOptions{})
	if err != nil {
		t.Fatalf("unindexed CountDocuments(bin): %v", err)
	}
	iBinCnt, err := iCol.CountDocuments(ctx, binFilter, CountOptions{})
	if err != nil {
		t.Fatalf("indexed CountDocuments(bin): %v", err)
	}
	if uBinCnt.Count != 1 || iBinCnt.Count != 1 {
		t.Fatalf("CountDocuments(bin): unindexed=%d indexed=%d want=1", uBinCnt.Count, iBinCnt.Count)
	}
	if !iBinCnt.Covering || iBinCnt.PrimaryDocsRead != 0 {
		t.Fatalf("expected covering CountDocuments(bin), got %+v", iBinCnt)
	}

	// 2. FieldString("YWJj") must match ONLY d_str, NOT d_bin.
	strFilter := DocumentFilter{
		Predicates: []FieldPredicate{{Field: "val", Op: FilterOpEq, Value: FieldString("YWJj")}},
	}
	uStrCnt, err := uCol.CountDocuments(ctx, strFilter, CountOptions{})
	if err != nil {
		t.Fatalf("unindexed CountDocuments(str): %v", err)
	}
	iStrCnt, err := iCol.CountDocuments(ctx, strFilter, CountOptions{})
	if err != nil {
		t.Fatalf("indexed CountDocuments(str): %v", err)
	}
	if uStrCnt.Count != 1 || iStrCnt.Count != 1 {
		t.Fatalf("CountDocuments(str): unindexed=%d indexed=%d want=1", uStrCnt.Count, iStrCnt.Count)
	}
	if !iStrCnt.Covering || iStrCnt.PrimaryDocsRead != 0 {
		t.Fatalf("expected covering CountDocuments(str), got %+v", iStrCnt)
	}

	// 3. $type: "binData" matches ONLY d_bin; $type: "string" matches ONLY d_str; $regex matches ONLY d_str.
	for _, tc := range []struct {
		name   string
		filter DocumentFilter
		wantID string
	}{
		{"type_binData", DocumentFilter{Predicates: []FieldPredicate{{Field: "val", Op: FilterOpType, Value: FieldString("binData")}}}, "d_bin"},
		{"type_string", DocumentFilter{Predicates: []FieldPredicate{{Field: "val", Op: FilterOpType, Value: FieldString("string")}}}, "d_str"},
		{"regex_b64", DocumentFilter{Predicates: []FieldPredicate{{Field: "val", Op: FilterOpRegex, Value: FieldString("^YWJj$")}}}, "d_str"},
	} {
		recs, _, err := uCol.ScanDocumentsByFilter(ctx, tc.filter, 10, 100)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if len(recs) != 1 || string(recs[0].ID) != tc.wantID {
			t.Fatalf("%s: got %d docs, want [%s]", tc.name, len(recs), tc.wantID)
		}
	}
}

func TestQueryRowsWithIndexes_Uint64ResidualFilter(t *testing.T) {
	ctx := context.Background()
	_, mgr := openRowSchemaTestDB(t)

	meta := &CollectionMeta{
		Name: "uint64_residual_f5",
		Options: CollectionOptions{
			Engine:         EngineRow,
			DocumentFormat: DocumentFormatTemplateV1,
			RowSchema: &RowSchema{
				Columns: []RowColumnDef{
					{Name: "k", Type: RowColInt64},
					{Name: "u", Type: RowColUint64},
				},
			},
		},
		Indexes: []IndexDefinition{
			{Name: "idx_k", Field: "k", ValueType: IndexValueInt64},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("uint64_residual_f5")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const bigU64 uint64 = 9223372036854775808 // 2^63 (> math.MaxInt64)
	if _, err := col.InsertRowBatch(
		[][]byte{[]byte("r1"), []byte("r2")},
		[][]RowValue{
			{RowInt64(1), RowUint64(bigU64)},
			{RowInt64(1), RowUint64(0)},
		},
	); err != nil {
		t.Fatalf("InsertRowBatch: %v", err)
	}

	res, err := col.QueryRowsWithIndexes(ctx, IndexedRowQueryRequest{
		Predicates: []IndexedScalarPredicate{
			{IndexName: "idx_k", Op: IndexedPredicateEq, Value: int64(1)},
		},
		ResidualFilter: &IndexPartialFilter{
			Conditions: []IndexPartialCondition{
				{Field: "u", Op: IndexPartialOpGt, Value: int64(0)},
			},
		},
		ProjectFields: []string{"k", "u"},
	})
	if err != nil {
		t.Fatalf("QueryRowsWithIndexes: %v", err)
	}
	if len(res.Rows) != 1 {
		t.Fatalf("got %d rows, want 1", len(res.Rows))
	}
	if string(res.Rows[0].ID) != "r1" {
		t.Fatalf("got ID %q, want r1", res.Rows[0].ID)
	}
	gotU := res.Rows[0].Values[1]
	if gotU.Kind != ProjectedScalarUint64 || gotU.Uint64 != bigU64 {
		t.Fatalf("got u=%+v, want ProjectedScalarUint64(%d)", gotU, bigU64)
	}
}

func TestDistinct_TemplateV1Bytes_CoveringAndFallbackParity(t *testing.T) {
	ctx := context.Background()
	_, mgr := openRowSchemaTestDB(t)

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "td1d_distinct_bytes_f5",
		Options: CollectionOptions{
			Engine:         EngineRow,
			DocumentFormat: DocumentFormatTemplateV1,
			RowSchema: &RowSchema{
				Columns: []RowColumnDef{
					{Name: "k", Type: RowColInt64},
					{Name: "bin", Type: RowColBytes},
				},
			},
		},
		Indexes: []IndexDefinition{
			{Name: "idx_bin", Field: "bin", ValueType: IndexValueBSONOrderedV2},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("td1d_distinct_bytes_f5")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertRowBatch(
		[][]byte{[]byte("d1")},
		[][]RowValue{{RowInt64(1), RowBytes([]byte("abc"))}},
	); err != nil {
		t.Fatalf("InsertRowBatch: %v", err)
	}

	covRes, err := col.Distinct(ctx, "bin", DocumentFilter{}, DistinctOptions{})
	if err != nil {
		t.Fatalf("covering Distinct: %v", err)
	}
	if !covRes.Covering || covRes.PrimaryDocsRead != 0 {
		t.Fatalf("expected covering Distinct, got %+v", covRes)
	}

	fbRes, err := col.Distinct(ctx, "bin", DocumentFilter{
		Predicates: []FieldPredicate{{Field: "k", Op: FilterOpGt, Value: FieldInt64(0)}},
	}, DistinctOptions{})
	if err != nil {
		t.Fatalf("fallback Distinct: %v", err)
	}
	if fbRes.Covering || fbRes.PrimaryDocsRead == 0 {
		t.Fatalf("expected fallback Distinct, got %+v", fbRes)
	}

	for _, tc := range []struct {
		name string
		vals []FieldValue
	}{
		{"covering", covRes.Values},
		{"fallback", fbRes.Values},
	} {
		if len(tc.vals) != 1 {
			t.Fatalf("%s: got %d distinct values, want 1 (%+v)", tc.name, len(tc.vals), tc.vals)
		}
		if tc.vals[0].Kind != FieldValueBytes || !bytes.Equal(tc.vals[0].Bytes, []byte("abc")) {
			t.Fatalf("%s: got %+v, want FieldValueBytes(abc)", tc.name, tc.vals[0])
		}
	}
}

func TestDistinct_TemplateV1ArrayIndexTraversal(t *testing.T) {
	ctx := context.Background()
	_, mgr := openRowSchemaTestDB(t)

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "td1d_distinct_arr_f5",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("td1d_distinct_arr_f5")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("d1"), mustEncodeTemplateV1Val(t, []any{int64(10), int64(20)})); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	res, err := col.Distinct(ctx, "val.[0]", DocumentFilter{}, DistinctOptions{})
	if err != nil {
		t.Fatalf("Distinct(a.[0]): %v", err)
	}
	if len(res.Values) != 1 || res.Values[0].Kind != FieldValueInt64 || res.Values[0].Int64 != 10 {
		t.Fatalf("Distinct(a.[0]) = %+v, want [10]", res.Values)
	}
}

func TestDocumentFilterBSONBinarySubtypeEquality(t *testing.T) {
	ctx := context.Background()
	_, mgr := openRowSchemaTestDB(t)

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "bson_bin_subtype_f5",
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("bson_bin_subtype_f5")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	docSub0, err := bson.Marshal(bson.D{{Key: "val", Value: bson.Binary{Subtype: 0, Data: []byte("abc")}}})
	if err != nil {
		t.Fatalf("Marshal sub0: %v", err)
	}
	docSub128, err := bson.Marshal(bson.D{{Key: "val", Value: bson.Binary{Subtype: 128, Data: []byte("abc")}}})
	if err != nil {
		t.Fatalf("Marshal sub128: %v", err)
	}
	if _, err := col.Insert([]byte("d0"), docSub0); err != nil {
		t.Fatalf("Insert d0: %v", err)
	}
	if _, err := col.Insert([]byte("d128"), docSub128); err != nil {
		t.Fatalf("Insert d128: %v", err)
	}
	cnt, err := col.CountDocuments(ctx, DocumentFilter{
		Predicates: []FieldPredicate{{Field: "val", Op: FilterOpEq, Value: FieldBinary([]byte("abc"))}},
	}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments: %v", err)
	}
	if cnt.Count != 1 {
		t.Fatalf("got count=%d, want 1 (only subtype 0)", cnt.Count)
	}
}

func TestDistinct_TemplateV1IntegralFloat64Parity(t *testing.T) {
	ctx := context.Background()
	_, mgr := openRowSchemaTestDB(t)

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "td1d_distinct_f64_int_f5",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
		Indexes: []IndexDefinition{
			{Name: "idx_v", Field: "v", ValueType: IndexValueBSONOrderedV2},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("td1d_distinct_f64_int_f5")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	doc, err := EncodeTemplateV1Document([]string{"k", "v"}, []any{int64(1), float64(10)})
	if err != nil {
		t.Fatalf("EncodeTemplateV1Document: %v", err)
	}
	if _, err := col.Insert([]byte("d1"), doc); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	covRes, err := col.Distinct(ctx, "v", DocumentFilter{}, DistinctOptions{})
	if err != nil {
		t.Fatalf("covering Distinct: %v", err)
	}
	fbRes, err := col.Distinct(ctx, "v", DocumentFilter{
		Predicates: []FieldPredicate{{Field: "k", Op: FilterOpGt, Value: FieldInt64(0)}},
	}, DistinctOptions{})
	if err != nil {
		t.Fatalf("fallback Distinct: %v", err)
	}
	for _, tc := range []struct {
		name string
		vals []FieldValue
	}{
		{"covering", covRes.Values},
		{"fallback", fbRes.Values},
	} {
		if len(tc.vals) != 1 || tc.vals[0].Kind != FieldValueInt64 || tc.vals[0].Int64 != 10 {
			t.Fatalf("%s: got %+v, want [FieldValueInt64(10)]", tc.name, tc.vals)
		}
	}
}

func TestDocumentFilterJSONUint64Float64RoundingIndexParity(t *testing.T) {
	ctx := context.Background()
	_, mgr := openRowSchemaTestDB(t)

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "json_u64_round_unidx_f5",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection unindexed: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "json_u64_round_idx_f5",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		Indexes: []IndexDefinition{
			{Name: "idx_n", Field: "n", ValueType: IndexValueBSONOrderedV2},
		},
	}); err != nil {
		t.Fatalf("CreateCollection indexed: %v", err)
	}
	uCol, err := mgr.OpenCollection("json_u64_round_unidx_f5")
	if err != nil {
		t.Fatalf("OpenCollection unindexed: %v", err)
	}
	iCol, err := mgr.OpenCollection("json_u64_round_idx_f5")
	if err != nil {
		t.Fatalf("OpenCollection indexed: %v", err)
	}
	for _, col := range []*Collection{uCol, iCol} {
		if _, err := col.Insert([]byte("d1"), []byte(`{"n":9223372036854775809}`)); err != nil {
			t.Fatalf("Insert: %v", err)
		}
	}
	filter := DocumentFilter{
		Predicates: []FieldPredicate{{Field: "n", Op: FilterOpEq, Value: FieldFloat64(9223372036854775808.0)}},
	}
	uCnt, err := uCol.CountDocuments(ctx, filter, CountOptions{})
	if err != nil {
		t.Fatalf("unindexed CountDocuments: %v", err)
	}
	iCnt, err := iCol.CountDocuments(ctx, filter, CountOptions{})
	if err != nil {
		t.Fatalf("indexed CountDocuments: %v", err)
	}
	if uCnt.Count != 1 || iCnt.Count != 1 {
		t.Fatalf("CountDocuments parity mismatch: unindexed=%d indexed=%d want=1", uCnt.Count, iCnt.Count)
	}
}

func TestDistinct_JSONUint64RoundingCoveringDedupAndLimit(t *testing.T) {
	ctx := context.Background()
	_, mgr := openRowSchemaTestDB(t)

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "json_u64_distinct_dedup_f5",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		Indexes: []IndexDefinition{
			{Name: "idx_n", Field: "n", ValueType: IndexValueBSONOrderedV2},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("json_u64_distinct_dedup_f5")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	for id, raw := range map[string]string{
		"d1": `{"n":9223372036854775809}`,
		"d2": `{"n":9223372036854775810}`,
		"d3": `{"n":"extra"}`,
	} {
		if _, err := col.Insert([]byte(id), []byte(raw)); err != nil {
			t.Fatalf("Insert %s: %v", id, err)
		}
	}
	res, err := col.Distinct(ctx, "n", DocumentFilter{}, DistinctOptions{Limit: 2})
	if err != nil {
		t.Fatalf("Distinct: %v", err)
	}
	if len(res.Values) != 2 {
		t.Fatalf("got %d distinct values (%+v), want 2", len(res.Values), res.Values)
	}
	if fieldValuesEqual(res.Values[0], res.Values[1]) {
		t.Fatalf("Distinct returned duplicate values: %+v", res.Values)
	}
}

func TestDistinct_TemplateV1IndexedArrayBytes(t *testing.T) {
	ctx := context.Background()
	_, mgr := openRowSchemaTestDB(t)

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "td1d_arr_bytes_f5",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("td1d_arr_bytes_f5")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	doc, err := EncodeTemplateV1Document([]string{"items"}, []any{[]any{[]byte("abc")}})
	if err != nil {
		t.Fatalf("EncodeTemplateV1Document: %v", err)
	}
	if _, err := col.Insert([]byte("d1"), doc); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	res, err := col.Distinct(ctx, "items.[0]", DocumentFilter{}, DistinctOptions{})
	if err != nil {
		t.Fatalf("Distinct(items.[0]): %v", err)
	}
	if len(res.Values) != 1 || res.Values[0].Kind != FieldValueBytes || !bytes.Equal(res.Values[0].Bytes, []byte("abc")) {
		t.Fatalf("Distinct(items.[0]) = %+v, want [FieldBinary(abc)]", res.Values)
	}
}
