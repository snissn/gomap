package collections

import (
	"bytes"
	"context"
	"math"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestScanBorrowedDocumentsRangeFunc_BoundsAndReverse(t *testing.T) {
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	mgr := NewCollectionManager(db)
	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "bucket", Type: RowColInt64, Nullable: false},
			{Name: "opt", Type: RowColInt64, Nullable: true},
		},
	}
	opts, err := NewRowCollectionOptionsWithSchema(DocumentFormatTemplateV1, schema)
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	col := mustCreateAndOpenRowCol(t, mgr, &CollectionMeta{
		Name:    "pk_bounds",
		Options: opts,
		Indexes: []IndexDefinition{
			{Name: "idx_bucket", Field: "bucket", ValueType: IndexValueInt64},
			{Name: "idx_opt", Field: "opt", ValueType: IndexValueInt64},
		},
	})

	// Include NUL-byte edge keys to verify exact lexicographic immediate-successor bounds.
	keys := [][]byte{
		[]byte("a"),
		[]byte("a\x00"),
		[]byte("a\x00b"),
		[]byte("b"),
		[]byte("c"),
	}
	rows := [][]RowValue{
		{{Int64: 1}, {Int64: 10}, {Int64: 100}},
		{{Int64: 2}, {Int64: 10}, RowNull()},
		{{Int64: 3}, {Int64: 20}, {Int64: 200}},
		{{Int64: 4}, {Int64: 20}, RowNull()},
		{{Int64: 5}, {Int64: 30}, {Int64: 300}},
	}
	if _, err := col.InsertRowBatch(keys, rows); err != nil {
		t.Fatalf("InsertRowBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	collect := func(t *testing.T, ropts PrimaryKeyRangeScanOptions, maxDocs int) ([][]byte, bool) {
		t.Helper()
		var got [][]byte
		trunc, err := col.ScanBorrowedDocumentsRangeFunc(ropts, maxDocs, func(rec BorrowedDocumentRecord) (bool, error) {
			got = append(got, bytes.Clone(rec.ID))
			return true, nil
		})
		if err != nil {
			t.Fatalf("ScanBorrowedDocumentsRangeFunc: %v", err)
		}
		return got, trunc
	}

	assertKeys := func(t *testing.T, name string, got, want [][]byte) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s: len=%d want=%d (got=%q want=%q)", name, len(got), len(want), got, want)
		}
		for i := range got {
			if !bytes.Equal(got[i], want[i]) {
				t.Fatalf("%s[%d]: got=%q want=%q", name, i, got[i], want[i])
			}
		}
	}

	// ("a", "b"] -> "a\x00", "a\x00b", "b"
	got, trunc := collect(t, PrimaryKeyRangeScanOptions{
		Start: []byte("a"), HasStart: true, StartInclusive: false,
		End: []byte("b"), HasEnd: true, EndInclusive: true,
	}, math.MaxInt)
	if trunc {
		t.Fatal("unexpected truncation")
	}
	assertKeys(t, "gt_a_lte_b", got, [][]byte{[]byte("a\x00"), []byte("a\x00b"), []byte("b")})

	// Reverse ["a", "a\x00b"] with maxDocs=2 -> "a\x00b", "a\x00", truncated=true
	gotRev, truncRev := collect(t, PrimaryKeyRangeScanOptions{
		Start: []byte("a"), HasStart: true, StartInclusive: true,
		End: []byte("a\x00b"), HasEnd: true, EndInclusive: true,
		Reverse: true,
	}, 2)
	if !truncRev {
		t.Fatal("expected truncation on reverse maxDocs=2")
	}
	assertKeys(t, "rev_a_to_a0b", gotRev, [][]byte{[]byte("a\x00b"), []byte("a\x00")})

	// Empty range: > "b" and <= "b"
	gotEmpty, _ := collect(t, PrimaryKeyRangeScanOptions{
		Start: []byte("b"), HasStart: true, StartInclusive: false,
		End: []byte("b"), HasEnd: true, EndInclusive: true,
	}, math.MaxInt)
	if len(gotEmpty) != 0 {
		t.Fatalf("expected empty range, got %q", gotEmpty)
	}

	// Distinct covering on NOT NULL typed index vs fallback on Nullable typed index.
	ctx := context.Background()
	distNotNull, err := col.Distinct(ctx, "bucket", DocumentFilter{}, DistinctOptions{})
	if err != nil {
		t.Fatalf("Distinct(bucket): %v", err)
	}
	if !distNotNull.Covering || distNotNull.PrimaryDocsRead != 0 || len(distNotNull.Values) != 3 {
		t.Fatalf("expected covering Distinct(bucket) with 3 values, got covering=%v read=%d vals=%d", distNotNull.Covering, distNotNull.PrimaryDocsRead, len(distNotNull.Values))
	}

	distNullable, err := col.Distinct(ctx, "opt", DocumentFilter{}, DistinctOptions{})
	if err != nil {
		t.Fatalf("Distinct(opt): %v", err)
	}
	if distNullable.Covering {
		t.Fatalf("nullable typed index must not cover unbounded Distinct(opt)")
	}
}
