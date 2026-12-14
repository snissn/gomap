package collections

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestBSONSetBatchMatchAndPrefetchOrdering(t *testing.T) {
	modes := []struct {
		name          string
		standaloneCOW bool
	}{
		{name: "standalone_cow", standaloneCOW: true},
		{name: "legacy", standaloneCOW: false},
	}

	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			var mgr *CollectionManager
			var closeFn func() error
			if mode.standaloneCOW {
				opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, t.TempDir())
				opts.MemtableMode = "cow_btree"
				opts.ValueLog.PointerThreshold = 1
				opts.BackgroundCheckpointInterval = -1
				opts.BackgroundCheckpointIdleDuration = -1
				db, err := treedb.Open(opts)
				if err != nil {
					t.Fatalf("treedb.Open: %v", err)
				}
				backend, err := db.NativeSemanticBackend()
				if err != nil {
					_ = db.Close()
					t.Fatalf("NativeSemanticBackend: %v", err)
				}
				mgr = NewCollectionManager(backend)
				closeFn = db.Close
			} else {
				db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
				if err != nil {
					t.Fatalf("backenddb.Open: %v", err)
				}
				mgr = NewCollectionManager(db)
				closeFn = db.Close
			}
			defer func() {
				if err := closeFn(); err != nil {
					t.Errorf("close db: %v", err)
				}
			}()

			meta := &CollectionMeta{
				Name: "items",
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatBSON,
				},
				Indexes: []IndexDefinition{
					{Name: "age_1", Field: "age", ValueType: IndexValueInt64},
					{Name: "email_1", Field: "email", ValueType: IndexValueString, Unique: true},
				},
			}
			if _, err := mgr.CreateCollection(meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("items")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			const totalDocs = 96
			ids := make([][]byte, totalDocs)
			docs := make([][]byte, totalDocs)
			for i := 0; i < totalDocs; i++ {
				id := []byte(fmt.Sprintf("doc-%04d", i))
				raw, err := bson.Marshal(bson.D{
					{Key: "_id", Value: string(id)},
					{Key: "age", Value: int64(20 + (i % 4))},
					{Key: "email", Value: fmt.Sprintf("u%04d@example.com", i)},
					{Key: "payload", Value: string(bytes.Repeat([]byte("p"), 256))},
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

			// Match only age == 20 (every 4th doc), passed in sorted order with a missing ID.
			tagVal := mustBSONRawValue(t, int32(7))
			fields := []BSONSetField{{Key: "batch_tag", Value: tagVal}}
			spec, err := PrepareBSONSetUpdateSpec(fields)
			if err != nil {
				t.Fatalf("PrepareBSONSetUpdateSpec: %v", err)
			}
			matchAge20 := func(cur []byte) (bool, error) {
				v, ok := bson.Raw(cur).Lookup("age").Int64OK()
				return ok && v == 20, nil
			}
			items := make([]BSONSetUpdateBatchItem, 0, totalDocs+1)
			for i := 0; i < totalDocs; i++ {
				items = append(items, BSONSetUpdateBatchItem{
					DocumentID: ids[i],
					Fields:     fields,
					Spec:       spec,
					Match:      matchAge20,
				})
			}
			items = append(items, BSONSetUpdateBatchItem{
				DocumentID: []byte("doc-9999-missing"),
				Fields:     fields,
				Spec:       spec,
				Match:      matchAge20,
			})

			results, batched, err := col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(items)
			if err != nil || !batched {
				t.Fatalf("UpdateBSONSetBatch (pure-append + Match): batched=%v err=%v", batched, err)
			}
			matchedCnt, modifiedCnt := 0, 0
			for i, r := range results {
				want := i < totalDocs && i%4 == 0
				if r.Matched != want || r.Modified != want {
					t.Fatalf("result[%d]=%+v want matched=%v modified=%v", i, r, want, want)
				}
				if r.Matched {
					matchedCnt++
				}
				if r.Modified {
					modifiedCnt++
				}
			}
			if matchedCnt != totalDocs/4 || modifiedCnt != totalDocs/4 {
				t.Fatalf("counts matched=%d modified=%d want %d", matchedCnt, modifiedCnt, totalDocs/4)
			}

			// Reverse order (unsorted >64 items) same-shape overwrite of batch_tag: 7 -> 9.
			tagVal9 := mustBSONRawValue(t, int32(9))
			fields9 := []BSONSetField{{Key: "batch_tag", Value: tagVal9}}
			spec9, err := PrepareBSONSetUpdateSpec(fields9)
			if err != nil {
				t.Fatalf("PrepareBSONSetUpdateSpec(9): %v", err)
			}
			revItems := make([]BSONSetUpdateBatchItem, totalDocs)
			for i := 0; i < totalDocs; i++ {
				revItems[i] = BSONSetUpdateBatchItem{
					DocumentID: ids[totalDocs-1-i],
					Fields:     fields9,
					Spec:       spec9,
					Match:      matchAge20,
				}
			}
			results, batched, err = col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(revItems)
			if err != nil || !batched {
				t.Fatalf("UpdateBSONSetBatch (reverse same-shape): batched=%v err=%v", batched, err)
			}
			for i := 0; i < totalDocs; i++ {
				raw, err := col.Get(ids[i])
				if err != nil {
					t.Fatalf("Get(%d): %v", i, err)
				}
				tag := bson.Raw(raw).Lookup("batch_tag")
				if i%4 == 0 {
					if v, ok := tag.Int32OK(); !ok || v != 9 {
						t.Fatalf("doc %d batch_tag=%v ok=%v want 9", i, v, ok)
					}
				} else if !tag.IsZero() {
					t.Fatalf("doc %d unexpectedly modified: %s", i, bson.Raw(raw))
				}
			}

			// Indexed-field update with Match (age: 20 -> 25).
			age25Fields := []BSONSetField{{Key: "age", Value: mustBSONRawValue(t, int64(25))}}
			idxItems := []BSONSetUpdateBatchItem{
				{DocumentID: ids[0], Fields: age25Fields, Match: matchAge20}, // matches age==20
				{DocumentID: ids[1], Fields: age25Fields, Match: matchAge20}, // does NOT match (age==21)
			}
			results, batched, err = col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(idxItems)
			if err != nil || !batched {
				t.Fatalf("indexed UpdateBSONSetBatch with Match: batched=%v err=%v", batched, err)
			}
			if !results[0].Matched || !results[0].Modified {
				t.Fatalf("results[0]=%+v want matched+modified", results[0])
			}
			if results[1].Matched || results[1].Modified {
				t.Fatalf("results[1]=%+v want unmatched", results[1])
			}
			got25, err := col.FindByIndexValue("age_1", int64(25))
			if err != nil {
				t.Fatalf("FindByIndexValue(age=25): %v", err)
			}
			if len(got25) != 1 || !bytes.Equal(got25[0], ids[0]) {
				t.Fatalf("age=25 index ids=%v want [%s]", got25, ids[0])
			}

			// Match callback error aborts batch cleanly without mutating earlier items.
			sentinelErr := errors.New("match boom")
			errItems := []BSONSetUpdateBatchItem{
				{DocumentID: ids[4], Fields: fields, Match: func([]byte) (bool, error) { return true, nil }},
				{DocumentID: ids[8], Fields: fields, Match: func([]byte) (bool, error) { return false, sentinelErr }},
			}
			if _, _, err := col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(errItems); !errors.Is(err, sentinelErr) {
				t.Fatalf("expected sentinelErr, got %v", err)
			}
			raw4, err := col.Get(ids[4])
			if err != nil {
				t.Fatalf("Get(ids[4]): %v", err)
			}
			if v, ok := bson.Raw(raw4).Lookup("batch_tag").Int32OK(); !ok || v != 9 {
				t.Fatalf("ids[4] mutated despite batch error: batch_tag=%v ok=%v want 9", v, ok)
			}
		})
	}
}
