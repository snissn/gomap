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

func TestScanBorrowedDocumentsRangeFunc_CheckpointedNativeReverseStreaming(t *testing.T) {
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "rev_native",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rev_native")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	for _, k := range []string{"a", "b", "c", "d"} {
		if _, err := col.Insert([]byte(k), []byte(`{"k":"`+k+`"}`)); err != nil {
			t.Fatalf("Insert %s: %v", k, err)
		}
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	opts := PrimaryKeyRangeScanOptions{
		Start:          []byte("a"),
		HasStart:       true,
		StartInclusive: true,
		End:            []byte("c"),
		HasEnd:         true,
		EndInclusive:   true,
		Reverse:        true,
	}

	// Full reverse range [a, c] on checkpointed physical base must return c, b, a.
	var got []string
	trunc, err := col.ScanBorrowedDocumentsRangeFunc(opts, 100, func(rec BorrowedDocumentRecord) (bool, error) {
		got = append(got, string(rec.ID))
		return true, nil
	})
	if err != nil {
		t.Fatalf("ScanBorrowedDocumentsRangeFunc reverse: %v", err)
	}
	if trunc {
		t.Fatalf("expected truncated=false, got true")
	}
	want := []string{"c", "b", "a"}
	if len(got) != len(want) || got[0] != "c" || got[1] != "b" || got[2] != "a" {
		t.Fatalf("reverse [a,c] got=%v want=%v", got, want)
	}

	// Streaming early-stop with maxDocuments=1 must return only c and truncated=true.
	got = got[:0]
	trunc, err = col.ScanBorrowedDocumentsRangeFunc(opts, 1, func(rec BorrowedDocumentRecord) (bool, error) {
		got = append(got, string(rec.ID))
		return true, nil
	})
	if err != nil {
		t.Fatalf("ScanBorrowedDocumentsRangeFunc reverse limit 1: %v", err)
	}
	if !trunc || len(got) != 1 || got[0] != "c" {
		t.Fatalf("reverse limit 1 got=%v trunc=%v want=[c] trunc=true", got, trunc)
	}
}

func TestPrimaryKeyRangeCursor(t *testing.T) {
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "v", Type: RowColInt64, Nullable: false},
		},
	}
	opts, err := NewRowCollectionOptionsWithSchema(DocumentFormatTemplateV1, schema)
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	col := mustCreateAndOpenRowCol(t, mgr, &CollectionMeta{
		Name:    "pk_cur_test",
		Options: opts,
	})
	var keys [][]byte
	var rows [][]RowValue
	for i := 0; i < 10; i++ {
		keys = append(keys, []byte{byte('a' + i)})
		rows = append(rows, []RowValue{{Int64: int64(i)}, {Int64: int64(i * 10)}})
	}
	if _, err := col.InsertRowBatch(keys, rows); err != nil {
		t.Fatalf("InsertRowBatch: %v", err)
	}
	if err := col.Delete([]byte("d")); err != nil {
		t.Fatalf("delete d: %v", err)
	}

	cur, err := col.OpenPrimaryKeyRangeCursor(PrimaryKeyRangeScanOptions{
		Start:          []byte("b"),
		HasStart:       true,
		StartInclusive: true,
		End:            []byte("g"),
		HasEnd:         true,
		EndInclusive:   false,
	})
	if err != nil || cur == nil {
		t.Fatalf("OpenPrimaryKeyRangeCursor: cur=%v err=%v", cur, err)
	}
	var got []string
	for {
		rec, ok, err := cur.Next()
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if !ok {
			break
		}
		got = append(got, string(rec.ID))
	}
	if err := cur.Close(); err != nil {
		t.Fatalf("Close 1: %v", err)
	}
	if err := cur.Close(); err != nil {
		t.Fatalf("Close 2: %v", err)
	}
	want := []string{"b", "c", "e", "f"}
	if len(got) != len(want) {
		t.Fatalf("forward got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("forward[%d] = %q, want %q", i, got[i], want[i])
		}
	}

	rcur, err := col.OpenPrimaryKeyRangeCursor(PrimaryKeyRangeScanOptions{
		Start:          []byte("b"),
		HasStart:       true,
		StartInclusive: true,
		End:            []byte("g"),
		HasEnd:         true,
		EndInclusive:   false,
		Reverse:        true,
	})
	if err != nil || rcur == nil {
		t.Fatalf("reverse OpenPrimaryKeyRangeCursor: cur=%v err=%v", rcur, err)
	}
	var rgot []string
	for {
		rec, ok, err := rcur.Next()
		if err != nil {
			t.Fatalf("reverse Next: %v", err)
		}
		if !ok {
			break
		}
		rgot = append(rgot, string(rec.ID))
	}
	_ = rcur.Close()
	rwant := []string{"f", "e", "c", "b"}
	if len(rgot) != len(rwant) {
		t.Fatalf("reverse got %v, want %v", rgot, rwant)
	}
	for i := range rwant {
		if rgot[i] != rwant[i] {
			t.Fatalf("reverse[%d] = %q, want %q", i, rgot[i], rwant[i])
		}
	}
}
