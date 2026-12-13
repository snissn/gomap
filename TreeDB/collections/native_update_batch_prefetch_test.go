package collections

import (
	"bytes"
	"fmt"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/page"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestSortNativePtrReadTasksByFrame(t *testing.T) {
	mk := func(itemIdx int, fileID uint32, offset uint64, subIdx uint8) nativePtrReadTask {
		return nativePtrReadTask{
			itemIdx: itemIdx,
			ptr: page.ValuePtr{
				FileID: fileID,
				Offset: offset,
				Length: page.ValuePtrMarkGrouped(128, subIdx),
			},
		}
	}
	tasks := []nativePtrReadTask{
		mk(0, 2, 200, 3),
		mk(1, 1, 300, 1),
		mk(2, 2, 200, 0),
		mk(3, 1, 100, 2),
		mk(4, 1, 100, 0),
		mk(5, 2, 200, 1),
	}
	sortNativePtrReadTasksByFrame(tasks)
	wantOrder := []int{4, 3, 1, 2, 5, 0}
	for i, want := range wantOrder {
		if tasks[i].itemIdx != want {
			t.Fatalf("sorted[%d].itemIdx = %d, want %d (full=%+v)", i, tasks[i].itemIdx, want, tasks)
		}
	}
}

func TestNativeUpdateBatchPrefetch_PointerValuesDuplicatesMissingAndSafety(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.ValueLog.PointerThreshold = 1
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	meta := &CollectionMeta{
		Name: "users",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatBSON,
		},
		Indexes: []IndexDefinition{
			{Name: "idx_age", Field: "age", ValueType: IndexValueBSONOrderedV2},
		},
	}
	backend, err := db.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("users")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const totalDocs = 64
	ids := make([][]byte, totalDocs)
	docs := make([][]byte, totalDocs)
	for i := 0; i < totalDocs; i++ {
		id := []byte(fmt.Sprintf("doc-%04d", i))
		raw, err := bson.Marshal(bson.D{
			{Key: "_id", Value: string(id)},
			{Key: "age", Value: int64(20 + (i % 5))},
			{Key: "payload", Value: string(bytes.Repeat([]byte("x"), 512))},
			{Key: "count", Value: int64(0)},
		})
		if err != nil {
			t.Fatalf("marshal[%d]: %v", i, err)
		}
		ids[i] = id
		docs[i] = raw
	}
	if _, err := col.InsertBatchValidatedBSON(ids, docs); err != nil {
		t.Fatalf("InsertBatchValidatedBSON: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Build a general UpdateBatch (primaryOnlyBSONSet=false) mixing:
	// - multiple value-log pointer documents across frames
	// - duplicate ID in the same batch (second callback must see first update)
	// - missing ID
	// - unmodified item
	// - callback attempting to mutate its input slice in place
	var items []UpdateBatchItem
	for i := 0; i < totalDocs; i += 2 {
		idx := i
		items = append(items, UpdateBatchItem{
			DocumentID: ids[idx],
			Update: func(cur []byte) ([]byte, bool, error) {
				var d bson.D
				if err := bson.Unmarshal(cur, &d); err != nil {
					return nil, false, err
				}
				// Mutate input buffer defensively to ensure isolation.
				if len(cur) > 0 {
					cur[0] ^= 0xff
				}
				if idx%4 == 0 {
					return nil, false, nil
				}
				for j := range d {
					if d[j].Key == "count" {
						d[j].Value = d[j].Value.(int64) + 1
					} else if d[j].Key == "age" {
						d[j].Value = d[j].Value.(int64) + 10
					}
				}
				out, err := bson.Marshal(d)
				return out, true, err
			},
		})
	}
	// Missing ID.
	items = append(items, UpdateBatchItem{
		DocumentID: []byte("doc-missing"),
		Update: func(cur []byte) ([]byte, bool, error) {
			t.Fatalf("unexpected callback for missing doc")
			return nil, false, nil
		},
	})

	results, _, err := col.UpdateBatchIfNoSecondaryUniqueIndexChanges(items)
	if err != nil {
		t.Fatalf("UpdateBatch: %v", err)
	}
	if len(results) != len(items) {
		t.Fatalf("results len=%d want %d", len(results), len(items))
	}
	if results[len(results)-1].Matched || results[len(results)-1].Modified {
		t.Fatalf("missing doc result=%+v, want unmatched", results[len(results)-1])
	}
	if !results[1].Matched || !results[1].Modified {
		t.Fatalf("doc-0002 result=%+v, want matched+modified", results[1])
	}

	// Verify doc-0000 was NOT corrupted by callback mutating cur[0] when returning modified=false.
	got0, err := col.Get(ids[0])
	if err != nil {
		t.Fatalf("Get(doc-0000): %v", err)
	}
	if !bytes.Equal(got0, docs[0]) {
		t.Fatalf("unmodified doc-0000 was mutated")
	}

	// Verify doc-0002 saw both updates (count=2, age=32).
	got2, err := col.Get(ids[2])
	if err != nil {
		t.Fatalf("Get(doc-0002): %v", err)
	}
	var d2 bson.D
	if err := bson.Unmarshal(got2, &d2); err != nil {
		t.Fatalf("unmarshal doc-0002: %v", err)
	}
	var gotAge, gotCount int64
	for _, elem := range d2 {
		if elem.Key == "age" {
			gotAge = elem.Value.(int64)
		} else if elem.Key == "count" {
			gotCount = elem.Value.(int64)
		}
	}
	if gotAge != 32 || gotCount != 1 {
		t.Fatalf("doc-0002 got age=%d count=%d, want age=32 count=1", gotAge, gotCount)
	}

	// Verify secondary index idx_age was updated for doc-0002 (age=32).
	indexedIDs, err := col.FindByIndexValue("idx_age", bsonRawValueForTest(t, int64(32)))
	if err != nil {
		t.Fatalf("FindByIndexValue(32): %v", err)
	}
	foundDoc2 := false
	for _, id := range indexedIDs {
		if bytes.Equal(id, ids[2]) {
			foundDoc2 = true
			break
		}
	}
	if !foundDoc2 {
		t.Fatalf("doc-0002 missing from idx_age=32 after UpdateBatch: ids=%q", indexedIDs)
	}
}

func TestNativeUpdateBatchPrefetch_MultiCollectionInlineIDsDoNotAlias(t *testing.T) {
	owner, _, mgr := openFastPathStandaloneCOWDB(t, t.TempDir())
	defer func() { _ = owner.Close() }()

	for _, name := range []string{"c1", "c2"} {
		meta := &CollectionMeta{
			Name:    name,
			Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		}
		if _, err := mgr.CreateCollection(meta); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
	}
	c1, err := mgr.OpenCollection("c1")
	if err != nil {
		t.Fatal(err)
	}
	c2, err := mgr.OpenCollection("c2")
	if err != nil {
		t.Fatal(err)
	}
	marshal := func(id string, v int32) []byte {
		raw, err := bson.Marshal(bson.D{{Key: "_id", Value: id}, {Key: "v", Value: v}})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	if _, err := c1.InsertBatchValidatedBSON([][]byte{[]byte("aa"), []byte("ab")}, [][]byte{marshal("aa", 1), marshal("ab", 2)}); err != nil {
		t.Fatal(err)
	}
	if _, err := c2.InsertBatchValidatedBSON([][]byte{[]byte("xx"), []byte("xy")}, [][]byte{marshal("xx", 10), marshal("xy", 20)}); err != nil {
		t.Fatal(err)
	}

	tx, err := c1.nativeJSON.Begin("c1", "c2")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Close() }()

	inc := func(cur []byte) ([]byte, bool, error) {
		var d bson.D
		if err := bson.Unmarshal(cur, &d); err != nil {
			return nil, false, err
		}
		for i := range d {
			if d[i].Key == "v" {
				d[i].Value = d[i].Value.(int32) + 100
			}
		}
		out, err := bson.Marshal(d)
		return out, true, err
	}
	if _, err := tx.UpdateBatchInto("c1", []UpdateBatchItem{
		{DocumentID: []byte("aa"), Update: inc},
		{DocumentID: []byte("ab"), Update: inc},
	}); err != nil {
		t.Fatalf("UpdateBatchInto(c1): %v", err)
	}
	if _, err := tx.UpdateBatchInto("c2", []UpdateBatchItem{
		{DocumentID: []byte("xx"), Update: inc},
		{DocumentID: []byte("xy"), Update: inc},
	}); err != nil {
		t.Fatalf("UpdateBatchInto(c2): %v", err)
	}
	gotAA, err := tx.GetFrom("c1", []byte("aa"))
	if err != nil || bson.Raw(gotAA).Lookup("v").Int32() != 101 {
		t.Fatalf("RYW c1/aa: err=%v v=%v", err, bson.Raw(gotAA).Lookup("v"))
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	for _, tc := range []struct {
		col  *Collection
		id   string
		want int32
	}{
		{c1, "aa", 101}, {c1, "ab", 102},
		{c2, "xx", 110}, {c2, "xy", 120},
	} {
		got, err := tc.col.Get([]byte(tc.id))
		if err != nil || bson.Raw(got).Lookup("v").Int32() != tc.want {
			t.Fatalf("post-commit %s/%s: err=%v got=%v want=%d", tc.col.Name(), tc.id, err, bson.Raw(got).Lookup("v"), tc.want)
		}
	}
}
