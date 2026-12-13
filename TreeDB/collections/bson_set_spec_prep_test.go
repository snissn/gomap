package collections

import (
	"bytes"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

func bsonSetSpecPrepRawInt64(v int64) bson.RawValue {
	return bson.RawValue{Type: bson.TypeInt64, Value: bsoncore.AppendInt64(nil, v)}
}

func bsonSetSpecPrepRawString(s string) bson.RawValue {
	return bson.RawValue{Type: bson.TypeString, Value: bsoncore.AppendString(nil, s)}
}

func bsonSetSpecPrepOpenCollection(tb testing.TB) (*Collection, func()) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, tb.TempDir())
	opts.DisableBackgroundPrune = true
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("open backend: %v", err)
	}
	manager := NewCollectionManager(backend)
	meta := &CollectionMeta{
		Name: "spec_prep.docs",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatBSON,
		},
	}
	if _, err := manager.CreateCollection(meta); err != nil {
		_ = cleanup()
		tb.Fatalf("create collection: %v", err)
	}
	col, err := manager.OpenCollection("spec_prep.docs")
	if err != nil {
		_ = cleanup()
		tb.Fatalf("open collection: %v", err)
	}
	return col, func() { _ = cleanup() }
}

func TestBSONSetUpdateSpecPrepValidationParity(t *testing.T) {
	t.Parallel()

	invalidCases := []struct {
		name   string
		fields []BSONSetField
	}{
		{
			name:   "empty_field_name",
			fields: []BSONSetField{{Key: "", Value: bsonSetSpecPrepRawInt64(1)}},
		},
		{
			name:   "modify_id",
			fields: []BSONSetField{{Key: "_id", Value: bsonSetSpecPrepRawInt64(1)}},
		},
		{
			name:   "dotted_field",
			fields: []BSONSetField{{Key: "a.b", Value: bsonSetSpecPrepRawInt64(1)}},
		},
		{
			name:   "dollar_prefix",
			fields: []BSONSetField{{Key: "$set", Value: bsonSetSpecPrepRawInt64(1)}},
		},
		{
			name:   "nul_in_field",
			fields: []BSONSetField{{Key: "a\x00b", Value: bsonSetSpecPrepRawInt64(1)}},
		},
		{
			name:   "malformed_bson_string_truncated",
			fields: []BSONSetField{{Key: "name", Value: bson.RawValue{Type: bson.TypeString, Value: []byte{0x05, 0x00, 0x00, 0x00, 'a'}}}},
		},
		{
			name:   "malformed_bson_trailing_bytes",
			fields: []BSONSetField{{Key: "n", Value: bson.RawValue{Type: bson.TypeInt32, Value: []byte{1, 2, 3, 4, 5}}}},
		},
		{
			name: "duplicate_small",
			fields: []BSONSetField{
				{Key: "a", Value: bsonSetSpecPrepRawInt64(1)},
				{Key: "b", Value: bsonSetSpecPrepRawInt64(2)},
				{Key: "a", Value: bsonSetSpecPrepRawInt64(3)},
			},
		},
		{
			name: "duplicate_large_map_path",
			fields: func() []BSONSetField {
				out := make([]BSONSetField, 10)
				for i := 0; i < 9; i++ {
					out[i] = BSONSetField{Key: fmt.Sprintf("f%d", i), Value: bsonSetSpecPrepRawInt64(int64(i))}
				}
				out[9] = BSONSetField{Key: "f3", Value: bsonSetSpecPrepRawInt64(99)}
				return out
			}(),
		},
	}

	for _, tc := range invalidCases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, wantErr := newBSONSetUpdate(tc.fields)
			if wantErr == nil {
				t.Fatalf("expected newBSONSetUpdate error for %s", tc.name)
			}
			spec, gotErr := PrepareBSONSetUpdateSpec(tc.fields)
			if gotErr == nil {
				t.Fatalf("expected PrepareBSONSetUpdateSpec error for %s", tc.name)
			}
			if spec.Prepared() {
				t.Fatalf("failed PrepareBSONSetUpdateSpec returned Prepared()=true")
			}
			if gotErr.Error() != wantErr.Error() {
				t.Fatalf("error mismatch:\n got: %q\nwant: %q", gotErr.Error(), wantErr.Error())
			}
			item := BSONSetUpdateBatchItem{DocumentID: []byte("doc1"), Fields: tc.fields}
			itemErr := item.Prepare()
			if itemErr == nil || itemErr.Error() != wantErr.Error() {
				t.Fatalf("item.Prepare() error=%v want %v", itemErr, wantErr)
			}
			if item.Spec.Prepared() {
				t.Fatalf("failed item.Prepare() left Spec.Prepared()=true")
			}
		})
	}

	// Nil receiver check.
	var nilItem *BSONSetUpdateBatchItem
	if err := nilItem.Prepare(); err == nil {
		t.Fatal("expected error for nil BSONSetUpdateBatchItem.Prepare()")
	}

	// Empty $set check.
	emptySpec, err := PrepareBSONSetUpdateSpec(nil)
	if err != nil {
		t.Fatalf("PrepareBSONSetUpdateSpec(nil): %v", err)
	}
	if !emptySpec.Prepared() || len(emptySpec.Fields()) != 0 {
		t.Fatalf("unexpected empty spec: prepared=%v len=%d", emptySpec.Prepared(), len(emptySpec.Fields()))
	}
}

func TestBSONSetUpdateSpecPrepSliceReplacementAndSpecOnly(t *testing.T) {
	t.Parallel()

	col, cleanup := bsonSetSpecPrepOpenCollection(t)
	defer cleanup()

	doc, err := bson.Marshal(bson.D{
		{Key: "_id", Value: "d1"},
		{Key: "a", Value: int64(1)},
		{Key: "b", Value: int64(2)},
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if _, err := col.InsertBatchValidatedBSON([][]byte{[]byte("d1")}, [][]byte{doc}); err != nil {
		t.Fatalf("insert: %v", err)
	}

	// 1. Spec-only item (Fields: nil, Spec: prepared) applies cleanly.
	specOnly, err := PrepareBSONSetUpdateSpec([]BSONSetField{
		{Key: "a", Value: bsonSetSpecPrepRawInt64(10)},
	})
	if err != nil {
		t.Fatalf("prepare specOnly: %v", err)
	}
	res, batched, err := col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges([]BSONSetUpdateBatchItem{
		{DocumentID: []byte("d1"), Spec: specOnly},
	})
	if err != nil || !batched || len(res) != 1 || !res[0].Matched || !res[0].Modified {
		t.Fatalf("specOnly update: res=%+v batched=%v err=%v", res, batched, err)
	}

	// 2. Replacing item.Fields with a different slice after Prepare() invalidates the fast path.
	item := BSONSetUpdateBatchItem{
		DocumentID: []byte("d1"),
		Fields:     []BSONSetField{{Key: "a", Value: bsonSetSpecPrepRawInt64(20)}},
	}
	if err := item.Prepare(); err != nil {
		t.Fatalf("item.Prepare: %v", err)
	}
	// Replace Fields with an invalid field name — must still fail validation.
	item.Fields = []BSONSetField{{Key: "$bad", Value: bsonSetSpecPrepRawInt64(1)}}
	if _, _, err := col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges([]BSONSetUpdateBatchItem{item}); err == nil {
		t.Fatal("expected validation error after replacing item.Fields with invalid field")
	}
	// Replace Fields with a different valid slice — must apply new fields, not stale spec.
	item.Fields = []BSONSetField{{Key: "b", Value: bsonSetSpecPrepRawInt64(99)}}
	res, batched, err = col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges([]BSONSetUpdateBatchItem{item})
	if err != nil || !batched || len(res) != 1 || !res[0].Modified {
		t.Fatalf("replaced valid fields update: res=%+v batched=%v err=%v", res, batched, err)
	}

	gotBytes, err := col.Get([]byte("d1"))
	if err != nil {
		t.Fatalf("get d1: %v", err)
	}
	var got struct {
		A int64 `bson:"a"`
		B int64 `bson:"b"`
	}
	if err := bson.Unmarshal(gotBytes, &got); err != nil {
		t.Fatalf("unmarshal d1: %v", err)
	}
	if got.A != 10 || got.B != 99 {
		t.Fatalf("got a=%d b=%d want a=10 b=99", got.A, got.B)
	}
}

func TestBSONSetUpdateSpecPrepDuplicateIDsAndLargeBatch(t *testing.T) {
	t.Parallel()

	fields := []BSONSetField{{Key: "a", Value: bsonSetSpecPrepRawInt64(7)}}
	spec, err := PrepareBSONSetUpdateSpec(fields)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	// Test all size tiers in prepareBSONSetUpdateSpecsInto: 2 (<=8), 16 (<=64), 48 (<=64), 70 (>64).
	for _, n := range []int{2, 16, 48, 70} {
		items := make([]BSONSetUpdateBatchItem, n)
		for i := 0; i < n; i++ {
			items[i] = BSONSetUpdateBatchItem{
				DocumentID: []byte(fmt.Sprintf("doc-%04d", i)),
				Fields:     fields,
				Spec:       spec,
			}
		}
		specs, err := prepareBSONSetUpdateSpecsInto(items, nil)
		if err != nil {
			t.Fatalf("n=%d unique items failed: %v", n, err)
		}
		if len(specs) != n {
			t.Fatalf("n=%d got %d specs", n, len(specs))
		}
		// Introduce duplicate at last slot.
		items[n-1].DocumentID = items[0].DocumentID
		_, err = prepareBSONSetUpdateSpecsInto(items, nil)
		if !errors.Is(err, ErrDuplicateDocumentID) {
			t.Fatalf("n=%d duplicate err=%v want ErrDuplicateDocumentID", n, err)
		}
		// Empty DocumentID at index 1.
		items[n-1].DocumentID = []byte(fmt.Sprintf("doc-%04d", n-1))
		items[1].DocumentID = nil
		if _, err := prepareBSONSetUpdateSpecsInto(items, nil); err == nil {
			t.Fatalf("n=%d expected empty DocumentID error", n)
		}
	}
}

func TestBSONSetUpdateSpecPrepZeroAllocs(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping alloc count check in short mode")
	}
	var fieldsBuf [4]BSONSetField
	fieldsBuf[0] = BSONSetField{Key: "f0", Value: bsonSetSpecPrepRawInt64(1)}
	fieldsBuf[1] = BSONSetField{Key: "f1", Value: bsonSetSpecPrepRawString("hello")}
	fieldsBuf[2] = BSONSetField{Key: "f2", Value: bsonSetSpecPrepRawInt64(3)}
	fieldsBuf[3] = BSONSetField{Key: "f3", Value: bsonSetSpecPrepRawString("world")}
	fields := fieldsBuf[:]

	allocs := testing.AllocsPerRun(100, func() {
		spec, err := PrepareBSONSetUpdateSpec(fields)
		if err != nil || !spec.Prepared() {
			t.Fatalf("unexpected spec err=%v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("PrepareBSONSetUpdateSpec(4 fields) allocs=%.1f want 0", allocs)
	}

	var items [32]BSONSetUpdateBatchItem
	spec, err := PrepareBSONSetUpdateSpec(fields)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	for i := range items {
		items[i] = BSONSetUpdateBatchItem{
			DocumentID: []byte("doc-" + strconv.Itoa(i)),
			Fields:     fields,
			Spec:       spec,
		}
	}
	var dst [32]bsonSetUpdate
	allocs = testing.AllocsPerRun(100, func() {
		out, err := prepareBSONSetUpdateSpecsInto(items[:], dst[:0])
		if err != nil || len(out) != len(items) {
			t.Fatalf("prepareBSONSetUpdateSpecsInto err=%v len=%d", err, len(out))
		}
	})
	if allocs != 0 {
		t.Fatalf("prepareBSONSetUpdateSpecsInto(32 prepared items) allocs=%.1f want 0", allocs)
	}
}

func TestBSONSetUpdateSpecPrepConcurrentWorkers(t *testing.T) {
	t.Parallel()

	for _, workers := range []int{1, 4, 16, 32} {
		workers := workers
		t.Run(fmt.Sprintf("w%d", workers), func(t *testing.T) {
			t.Parallel()
			col, cleanup := bsonSetSpecPrepOpenCollection(t)
			defer cleanup()

			const docsPerWorker = 4
			totalDocs := workers * docsPerWorker
			ids := make([][]byte, totalDocs)
			docs := make([][]byte, totalDocs)
			for i := 0; i < totalDocs; i++ {
				id := fmt.Sprintf("u%04d", i)
				ids[i] = []byte(id)
				raw, err := bson.Marshal(bson.D{
					{Key: "_id", Value: id},
					{Key: "v", Value: int64(0)},
					{Key: "tag", Value: "init"},
				})
				if err != nil {
					t.Fatalf("marshal %d: %v", i, err)
				}
				docs[i] = raw
			}
			if _, err := col.InsertBatchValidatedBSON(ids, docs); err != nil {
				t.Fatalf("insert: %v", err)
			}

			var wg sync.WaitGroup
			errCh := make(chan error, workers)
			for w := 0; w < workers; w++ {
				w := w
				wg.Add(1)
				go func() {
					defer wg.Done()
					base := w * docsPerWorker
					items := make([]BSONSetUpdateBatchItem, docsPerWorker)
					for round := 1; round <= 5; round++ {
						for j := 0; j < docsPerWorker; j++ {
							idx := base + j
							fields := []BSONSetField{
								{Key: "v", Value: bsonSetSpecPrepRawInt64(int64(idx*100 + round))},
								{Key: "tag", Value: bsonSetSpecPrepRawString(fmt.Sprintf("w%d-r%d", w, round))},
							}
							items[j] = BSONSetUpdateBatchItem{
								DocumentID: ids[idx],
								Fields:     fields,
							}
							if err := items[j].Prepare(); err != nil {
								errCh <- fmt.Errorf("prepare worker %d item %d: %w", w, j, err)
								return
							}
						}
						res, batched, err := col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(items)
						if err != nil || !batched || len(res) != docsPerWorker {
							errCh <- fmt.Errorf("batch worker %d round %d: batched=%v len=%d err=%v", w, round, batched, len(res), err)
							return
						}
						for j, r := range res {
							if !r.Matched || !r.Modified {
								errCh <- fmt.Errorf("worker %d round %d item %d: matched=%v modified=%v", w, round, j, r.Matched, r.Modified)
								return
							}
						}
					}
				}()
			}
			wg.Wait()
			close(errCh)
			for err := range errCh {
				t.Fatal(err)
			}

			for i := 0; i < totalDocs; i++ {
				raw, err := col.Get(ids[i])
				if err != nil {
					t.Fatalf("get %d: %v", i, err)
				}
				var got struct {
					V int64 `bson:"v"`
				}
				if err := bson.Unmarshal(raw, &got); err != nil {
					t.Fatalf("unmarshal %d: %v", i, err)
				}
				want := int64(i*100 + 5)
				if got.V != want {
					t.Fatalf("doc %d v=%d want %d", i, got.V, want)
				}
			}
		})
	}
}

func BenchmarkPrepareBSONSetUpdateSpecsInto(b *testing.B) {
	for _, batchSize := range []int{16, 64} {
		for _, fieldCount := range []int{4, 10} {
			fields := make([]BSONSetField, fieldCount)
			for f := 0; f < fieldCount; f++ {
				if f%2 == 0 {
					fields[f] = BSONSetField{Key: fmt.Sprintf("field%d", f), Value: bsonSetSpecPrepRawInt64(int64(f + 1))}
				} else {
					fields[f] = BSONSetField{Key: fmt.Sprintf("field%d", f), Value: bsonSetSpecPrepRawString("payload-value-0123456789")}
				}
			}
			unprepared := make([]BSONSetUpdateBatchItem, batchSize)
			prepared := make([]BSONSetUpdateBatchItem, batchSize)
			for i := 0; i < batchSize; i++ {
				id := []byte(fmt.Sprintf("doc-%06d", i))
				unprepared[i] = BSONSetUpdateBatchItem{DocumentID: id, Fields: fields}
				prepared[i] = BSONSetUpdateBatchItem{DocumentID: id, Fields: fields}
				if err := prepared[i].Prepare(); err != nil {
					b.Fatalf("prepare: %v", err)
				}
			}
			b.Run(fmt.Sprintf("n%d_f%d/unprepared", batchSize, fieldCount), func(b *testing.B) {
				var dst [64]bsonSetUpdate
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					out, err := prepareBSONSetUpdateSpecsInto(unprepared, dst[:0])
					if err != nil || len(out) != batchSize {
						b.Fatalf("err=%v len=%d", err, len(out))
					}
				}
			})
			b.Run(fmt.Sprintf("n%d_f%d/prepared", batchSize, fieldCount), func(b *testing.B) {
				var dst [64]bsonSetUpdate
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					out, err := prepareBSONSetUpdateSpecsInto(prepared, dst[:0])
					if err != nil || len(out) != batchSize {
						b.Fatalf("err=%v len=%d", err, len(out))
					}
				}
			})
		}
	}
}

func BenchmarkBSONSetSpecPrepBatch16(b *testing.B) {
	for _, fieldCount := range []int{4, 10} {
		for _, prepped := range []bool{false, true} {
			mode := "unprepared"
			if prepped {
				mode = "prepared"
			}
			b.Run(fmt.Sprintf("f%d/%s", fieldCount, mode), func(b *testing.B) {
				col, cleanup := bsonSetSpecPrepOpenCollection(b)
				defer cleanup()

				const batchSize = 16
				ids := make([][]byte, batchSize)
				docs := make([][]byte, batchSize)
				for i := 0; i < batchSize; i++ {
					id := fmt.Sprintf("u%04d", i)
					ids[i] = []byte(id)
					doc := bson.D{{Key: "_id", Value: id}}
					for f := 0; f < fieldCount; f++ {
						doc = append(doc, bson.E{Key: fmt.Sprintf("field%d", f), Value: bytes.Repeat([]byte{'a'}, 32)})
					}
					raw, err := bson.Marshal(doc)
					if err != nil {
						b.Fatalf("marshal: %v", err)
					}
					docs[i] = raw
				}
				if _, err := col.InsertBatchValidatedBSON(ids, docs); err != nil {
					b.Fatalf("insert: %v", err)
				}

				valA := bson.RawValue{Type: bson.TypeBinary, Value: bsoncore.AppendBinary(nil, 0, bytes.Repeat([]byte{'x'}, 32))}
				valB := bson.RawValue{Type: bson.TypeBinary, Value: bsoncore.AppendBinary(nil, 0, bytes.Repeat([]byte{'y'}, 32))}
				itemsA := make([]BSONSetUpdateBatchItem, batchSize)
				itemsB := make([]BSONSetUpdateBatchItem, batchSize)
				for i := 0; i < batchSize; i++ {
					fA := make([]BSONSetField, fieldCount)
					fB := make([]BSONSetField, fieldCount)
					for f := 0; f < fieldCount; f++ {
						key := fmt.Sprintf("field%d", f)
						fA[f] = BSONSetField{Key: key, Value: valA}
						fB[f] = BSONSetField{Key: key, Value: valB}
					}
					itemsA[i] = BSONSetUpdateBatchItem{DocumentID: ids[i], Fields: fA}
					itemsB[i] = BSONSetUpdateBatchItem{DocumentID: ids[i], Fields: fB}
					if prepped {
						if err := itemsA[i].Prepare(); err != nil {
							b.Fatalf("prepare A: %v", err)
						}
						if err := itemsB[i].Prepare(); err != nil {
							b.Fatalf("prepare B: %v", err)
						}
					}
				}

				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					items := itemsA
					if i&1 == 1 {
						items = itemsB
					}
					res, batched, err := col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(items)
					if err != nil || !batched || len(res) != batchSize {
						b.Fatalf("batch update: batched=%v len=%d err=%v", batched, len(res), err)
					}
				}
			})
		}
	}
}

func TestBSONSetUpdateSpecOnlyNativeSecondaryAndUniqueIndexes(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	opts := treedb.OptionsForBenchmark(treedb.ProfileCommandWALRelaxed, dir)
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open treedb: %v", err)
	}
	defer func() { _ = owner.Close() }()

	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("native semantic backend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "spec_only_idx.docs",
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("spec_only_idx.docs")
	if err != nil {
		t.Fatalf("open collection: %v", err)
	}
	if col.nativeJSON == nil {
		t.Fatal("expected native JSON backend for BSON collection")
	}

	if _, err := col.CreateIndex(IndexDefinition{
		Name:      "city_idx",
		Field:     "city",
		ValueType: IndexValueString,
		Unique:    false,
	}); err != nil {
		t.Fatalf("create city_idx: %v", err)
	}
	if _, err := col.CreateIndex(IndexDefinition{
		Name:      "email_idx",
		Field:     "email",
		ValueType: IndexValueString,
		Unique:    true,
	}); err != nil {
		t.Fatalf("create email_idx: %v", err)
	}

	doc1, err := bson.Marshal(bson.D{
		{Key: "_id", Value: "d1"},
		{Key: "city", Value: "NYC"},
		{Key: "email", Value: "a@example.com"},
		{Key: "note", Value: "n1"},
	})
	if err != nil {
		t.Fatalf("marshal d1: %v", err)
	}
	doc2, err := bson.Marshal(bson.D{
		{Key: "_id", Value: "d2"},
		{Key: "city", Value: "LA"},
		{Key: "email", Value: "b@example.com"},
		{Key: "note", Value: "n2"},
	})
	if err != nil {
		t.Fatalf("marshal d2: %v", err)
	}
	if _, err := col.InsertBatchValidatedBSON([][]byte{[]byte("d1"), []byte("d2")}, [][]byte{doc1, doc2}); err != nil {
		t.Fatalf("insert docs: %v", err)
	}

	// Verify dependency predicates directly for spec-only items (Fields == nil).
	specCity, err := PrepareBSONSetUpdateSpec([]BSONSetField{
		{Key: "city", Value: bsonSetSpecPrepRawString("SF")},
	})
	if err != nil {
		t.Fatalf("prepare specCity: %v", err)
	}
	specDupEmail, err := PrepareBSONSetUpdateSpec([]BSONSetField{
		{Key: "email", Value: bsonSetSpecPrepRawString("b@example.com")},
	})
	if err != nil {
		t.Fatalf("prepare specDupEmail: %v", err)
	}
	specNote, err := PrepareBSONSetUpdateSpec([]BSONSetField{
		{Key: "note", Value: bsonSetSpecPrepRawString("updated")},
	})
	if err != nil {
		t.Fatalf("prepare specNote: %v", err)
	}

	cityOnlyItems := []BSONSetUpdateBatchItem{{DocumentID: []byte("d1"), Spec: specCity}}
	emailOnlyItems := []BSONSetUpdateBatchItem{{DocumentID: []byte("d1"), Spec: specDupEmail}}
	noteOnlyItems := []BSONSetUpdateBatchItem{{DocumentID: []byte("d1"), Spec: specNote}}

	col.WithMetaView(func(meta *CollectionMeta) {
		if len(meta.Indexes) != 2 {
			t.Fatalf("WithMetaView indexes=%d, want 2", len(meta.Indexes))
		}
		if !bsonSetFieldsMayTouchAnyIndexPtr(meta, cityOnlyItems) {
			t.Fatal("bsonSetFieldsMayTouchAnyIndexPtr(specCity) = false, want true")
		}
		if bsonSetFieldsMayTouchSecondaryUniqueIndex(*meta, cityOnlyItems) {
			t.Fatal("bsonSetFieldsMayTouchSecondaryUniqueIndex(specCity) = true, want false")
		}
		if !bsonSetFieldsMayTouchAnyIndexPtr(meta, emailOnlyItems) {
			t.Fatal("bsonSetFieldsMayTouchAnyIndexPtr(specDupEmail) = false, want true")
		}
		if !bsonSetFieldsMayTouchSecondaryUniqueIndex(*meta, emailOnlyItems) {
			t.Fatal("bsonSetFieldsMayTouchSecondaryUniqueIndex(specDupEmail) = false, want true")
		}
		if bsonSetFieldsMayTouchAnyIndexPtr(meta, noteOnlyItems) {
			t.Fatal("bsonSetFieldsMayTouchAnyIndexPtr(specNote) = true, want false")
		}
		if bsonSetFieldsMayTouchSecondaryUniqueIndex(*meta, noteOnlyItems) {
			t.Fatal("bsonSetFieldsMayTouchSecondaryUniqueIndex(specNote) = true, want false")
		}
	})

	// 1. Spec-only update touching a non-unique secondary index must maintain the index.
	res, batched, err := col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(cityOnlyItems)
	if err != nil || !batched || len(res) != 1 || !res[0].Matched || !res[0].Modified {
		t.Fatalf("specCity update: res=%+v batched=%v err=%v", res, batched, err)
	}
	ids, err := col.FindByIndex("city_idx", "NYC")
	if err != nil || len(ids) != 0 {
		t.Fatalf("FindByIndex(city_idx, NYC) after spec-only update = (%v, %v), want empty", ids, err)
	}
	ids, err = col.FindByIndex("city_idx", "SF")
	if err != nil || len(ids) != 1 || string(ids[0]) != "d1" {
		t.Fatalf("FindByIndex(city_idx, SF) after spec-only update = (%v, %v), want [d1]", ids, err)
	}

	// 2. Spec-only update touching a unique secondary index must return batched=false
	//    on UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges and leave state unchanged.
	res, batched, err = col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(emailOnlyItems)
	if err != nil || batched {
		t.Fatalf("specDupEmail IfNoSecondaryUniqueIndexChanges: res=%+v batched=%v err=%v, want batched=false err=nil", res, batched, err)
	}
	// Mixed batch: one item with Fields touching city_idx (forces non-primary-only)
	// plus a spec-only item touching email_idx must still return batched=false.
	mixedItems := []BSONSetUpdateBatchItem{
		{DocumentID: []byte("d2"), Fields: []BSONSetField{{Key: "city", Value: bsonSetSpecPrepRawString("BOS")}}},
		{DocumentID: []byte("d1"), Spec: specDupEmail},
	}
	res, batched, err = col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(mixedItems)
	if err != nil || batched {
		t.Fatalf("mixed specDupEmail IfNoSecondaryUniqueIndexChanges: res=%+v batched=%v err=%v, want batched=false err=nil", res, batched, err)
	}

	// Direct unguarded native batch mode with spec-only duplicate unique value must reject with ErrUniqueIndexConflict.
	_, _, dupErr := col.nativeUpdateBatchMode(nil, updateBatchModeAny, emailOnlyItems)
	if !errors.Is(dupErr, ErrUniqueIndexConflict) {
		t.Fatalf("nativeUpdateBatchMode(specDupEmail) err=%v, want ErrUniqueIndexConflict", dupErr)
	}

	// Verify unique index entries and d1 email were not corrupted.
	ids, err = col.FindByIndex("email_idx", "a@example.com")
	if err != nil || len(ids) != 1 || string(ids[0]) != "d1" {
		t.Fatalf("FindByIndex(email_idx, a@example.com) = (%v, %v), want [d1]", ids, err)
	}
	ids, err = col.FindByIndex("email_idx", "b@example.com")
	if err != nil || len(ids) != 1 || string(ids[0]) != "d2" {
		t.Fatalf("FindByIndex(email_idx, b@example.com) = (%v, %v), want [d2]", ids, err)
	}

	// 3. Spec-only update touching only a non-indexed field succeeds on the primary-only path.
	res, batched, err = col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(noteOnlyItems)
	if err != nil || !batched || len(res) != 1 || !res[0].Matched || !res[0].Modified {
		t.Fatalf("specNote update: res=%+v batched=%v err=%v", res, batched, err)
	}
	gotRaw, err := col.Get([]byte("d1"))
	if err != nil {
		t.Fatalf("Get(d1): %v", err)
	}
	var got struct {
		City  string `bson:"city"`
		Email string `bson:"email"`
		Note  string `bson:"note"`
	}
	if err := bson.Unmarshal(gotRaw, &got); err != nil {
		t.Fatalf("unmarshal d1: %v", err)
	}
	if got.City != "SF" || got.Email != "a@example.com" || got.Note != "updated" {
		t.Fatalf("got %+v, want {City:SF Email:a@example.com Note:updated}", got)
	}
}
