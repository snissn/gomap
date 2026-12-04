package collections

import (
	"context"
	"testing"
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
