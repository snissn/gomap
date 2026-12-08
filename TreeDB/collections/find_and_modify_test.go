package collections

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

func TestFindAndModifySortedScanNoBorrowedAliasing(t *testing.T) {
	ctx := context.Background()
	formats := []DocumentFormat{DocumentFormatBSON, DocumentFormatJSON, DocumentFormatTemplateV1}

	for _, standalone := range []bool{false, true} {
		mode := "legacy"
		if standalone {
			mode = "cow"
		}
		for _, format := range formats {
			t.Run(fmt.Sprintf("%s_%s", mode, format), func(t *testing.T) {
				mgr, cleanup := openTestCollectionManagerForTier1(t, standalone)
				defer cleanup()

				col := createTier2TestCollection(t, mgr, &CollectionMeta{
					Name:    "fam_borrowed_aliasing",
					Options: CollectionOptions{DocumentFormat: format},
				})

				// Insert docs with varied string and integer sort keys, ties, and missing sort fields.
				docs := []struct {
					id  string
					doc string
				}{
					{"d01", `{"_id":"d01","dept":"eng","score":10,"label":"charlie","payload":"aaaaaaaaaa"}`},
					{"d02", `{"_id":"d02","dept":"eng","score":50,"label":"alpha","payload":"bbbbbbbbbb"}`},
					{"d03", `{"_id":"d03","dept":"ops","score":99,"label":"aaa","payload":"cccccccccc"}`},
					{"d04", `{"_id":"d04","dept":"eng","score":50,"label":"alpha","payload":"dddddddddd"}`},
					{"d05", `{"_id":"d05","dept":"eng","score":30,"label":"bravo","payload":"eeeeeeeeee"}`},
					{"d06", `{"_id":"d06","dept":"eng","score":20,"payload":"ffffffffff"}`},
				}
				for _, d := range docs {
					if _, err := col.Insert([]byte(d.id), encodeTestDocForFormat(t, format, d.doc)); err != nil {
						t.Fatalf("Insert %s: %v", d.id, err)
					}
				}

				engFilter := DocumentFilter{
					Predicates: []FieldPredicate{
						{Field: "dept", Op: FilterOpEq, Value: FieldString("eng")},
						{Field: "score", Op: FilterOpGte, Value: FieldInt64(10)},
					},
				}

				// Descending score tie-break: d02 and d04 both have score=50; d02 < d04 by ID.
				res1, err := col.FindAndModify(ctx, FindAndModifyRequest{
					Filter: engFilter,
					Sort:   &FindAndModifySort{Field: "score", Descending: true},
					Remove: true,
				})
				if err != nil || !res1.Found {
					t.Fatalf("FindAndModify(score desc #1) = (%+v, %v), want Found=true", res1, err)
				}
				m1 := decodeTestDocToMap(t, col, format, res1.Document)
				if m1["_id"] != "d02" {
					t.Fatalf("FindAndModify(score desc #1) _id=%v, want d02", m1["_id"])
				}

				// Mutating returned slice must not affect remaining stored documents.
				snap1 := bytes.Clone(res1.Document)
				for i := range res1.Document {
					res1.Document[i] ^= 0xff
				}

				// Second descending pop must select d04 (score=50).
				res2, err := col.FindAndModify(ctx, FindAndModifyRequest{
					Filter: engFilter,
					Sort:   &FindAndModifySort{Field: "score", Descending: true},
					Remove: true,
				})
				if err != nil || !res2.Found {
					t.Fatalf("FindAndModify(score desc #2) = (%+v, %v), want Found=true", res2, err)
				}
				m2 := decodeTestDocToMap(t, col, format, res2.Document)
				if m2["_id"] != "d04" {
					t.Fatalf("FindAndModify(score desc #2) _id=%v, want d04", m2["_id"])
				}
				if bytes.Equal(snap1, res2.Document) {
					t.Fatalf("expected distinct documents for d02 and d04")
				}

				// Ascending string sort with missing label: d06 has missing label (null < string).
				res3, err := col.FindAndModify(ctx, FindAndModifyRequest{
					Filter: engFilter,
					Sort:   &FindAndModifySort{Field: "label", Descending: false},
					Remove: true,
				})
				if err != nil || !res3.Found {
					t.Fatalf("FindAndModify(label asc #1) = (%+v, %v), want Found=true", res3, err)
				}
				m3 := decodeTestDocToMap(t, col, format, res3.Document)
				if m3["_id"] != "d06" {
					t.Fatalf("FindAndModify(label asc #1) _id=%v, want d06 (missing label sorts first)", m3["_id"])
				}

				// Next ascending string sort selects d05 ("bravo" < "charlie").
				res4, err := col.FindAndModify(ctx, FindAndModifyRequest{
					Filter: engFilter,
					Sort:   &FindAndModifySort{Field: "label", Descending: false},
					Mutation: &DocumentMutation{
						Ops: []FieldMutation{{Op: FieldOpSet, Path: "claimed", Value: FieldBool(true)}},
					},
					ReturnNew: true,
				})
				if err != nil || !res4.Found {
					t.Fatalf("FindAndModify(label asc #2) = (%+v, %v), want Found=true", res4, err)
				}
				m4 := decodeTestDocToMap(t, col, format, res4.Document)
				if m4["_id"] != "d05" || m4["claimed"] != true {
					t.Fatalf("FindAndModify(label asc #2) doc=%v, want _id=d05 claimed=true", m4)
				}
			})
		}
	}
}

func TestFindAndModifySortedScanConcurrentRace(t *testing.T) {
	ctx := context.Background()
	for _, format := range []DocumentFormat{DocumentFormatBSON, DocumentFormatJSON, DocumentFormatTemplateV1} {
		t.Run(string(format), func(t *testing.T) {
			mgr, cleanup := openTestCollectionManagerForTier1(t, false)
			defer cleanup()

			col := createTier2TestCollection(t, mgr, &CollectionMeta{
				Name:    "fam_concurrent_race",
				Options: CollectionOptions{DocumentFormat: format},
			})

			const totalDocs = 24
			for i := 0; i < totalDocs; i++ {
				id := fmt.Sprintf("job-%03d", i)
				doc := fmt.Sprintf(`{"_id":%q,"state":"ready","priority":%d}`, id, i)
				if _, err := col.Insert([]byte(id), encodeTestDocForFormat(t, format, doc)); err != nil {
					t.Fatalf("Insert %s: %v", id, err)
				}
			}

			var removedCount atomic.Int64
			var mu sync.Mutex
			seen := make(map[string]int, totalDocs)
			var wg sync.WaitGroup
			for g := 0; g < 4; g++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for {
						res, err := col.FindAndModify(ctx, FindAndModifyRequest{
							Filter: DocumentFilter{
								Predicates: []FieldPredicate{
									{Field: "state", Op: FilterOpEq, Value: FieldString("ready")},
								},
							},
							Sort:   &FindAndModifySort{Field: "priority", Descending: true},
							Remove: true,
						})
						if err != nil {
							// Concurrent drift retry exhaustion is acceptable under heavy contention; retry.
							continue
						}
						if !res.Found {
							return
						}
						m := decodeTestDocToMap(t, col, format, res.Document)
						id, _ := m["_id"].(string)
						mu.Lock()
						seen[id]++
						mu.Unlock()
						removedCount.Add(1)
					}
				}()
			}
			wg.Wait()

			if got := removedCount.Load(); got != totalDocs {
				t.Fatalf("removedCount = %d, want %d", got, totalDocs)
			}
			for id, n := range seen {
				if n != 1 {
					t.Fatalf("doc %q removed %d times, want 1", id, n)
				}
			}
		})
	}
}

func BenchmarkFindAndModifySortedScan(b *testing.B) {
	const numDocs = 200
	ctx := context.Background()
	formats := []DocumentFormat{DocumentFormatBSON, DocumentFormatJSON, DocumentFormatTemplateV1}

	filter := DocumentFilter{
		Predicates: []FieldPredicate{
			{Field: "dept", Op: FilterOpEq, Value: FieldString("eng")},
			{Field: "score", Op: FilterOpGte, Value: FieldInt64(100)},
		},
	}
	req := FindAndModifyRequest{
		Filter: filter,
		Sort:   &FindAndModifySort{Field: "priority", Descending: true},
		Mutation: &DocumentMutation{
			Ops: []FieldMutation{{Op: FieldOpSet, Path: "claimed", Value: FieldBool(true)}},
		},
		ReturnNew: true,
	}

	for _, format := range formats {
		b.Run(string(format), func(b *testing.B) {
			mgr, cleanup := openTestCollectionManagerForTier1(b, false)
			defer cleanup()

			col := createTier2TestCollection(b, mgr, &CollectionMeta{
				Name:    "bench_fam_sorted_" + string(format),
				Options: CollectionOptions{DocumentFormat: format},
			})
			depts := [4]string{"eng", "ops", "sales", "ml"}
			for i := 0; i < numDocs; i++ {
				id := fmt.Sprintf("doc-%04d", i)
				doc := fmt.Sprintf(`{"_id":%q,"dept":%q,"score":%d,"priority":%d,"payload":"0123456789abcdef0123456789abcdef"}`,
					id, depts[i%len(depts)], i*2, i)
				if _, err := col.Insert([]byte(id), encodeTestDocForFormat(b, format, doc)); err != nil {
					b.Fatalf("Insert %s: %v", id, err)
				}
			}

			// Warm up once so the top-1 doc has claimed=true (steady-state unchanged update).
			res, err := col.FindAndModify(ctx, req)
			if err != nil || !res.Found {
				b.Fatalf("warm FindAndModify = (%+v, %v), want Found=true", res, err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := col.FindAndModify(ctx, req)
				if err != nil || !res.Found {
					b.Fatalf("FindAndModify = (%+v, %v), want Found=true", res, err)
				}
			}
		})
	}
}

func BenchmarkFindAndModifyRemoveSort(b *testing.B) {
	const numDocs = 200
	ctx := context.Background()
	formats := []DocumentFormat{DocumentFormatBSON, DocumentFormatJSON, DocumentFormatTemplateV1}

	filter := DocumentFilter{
		Predicates: []FieldPredicate{
			{Field: "state", Op: FilterOpEq, Value: FieldString("ready")},
			{Field: "score", Op: FilterOpGte, Value: FieldInt64(50)},
		},
	}
	req := FindAndModifyRequest{
		Filter: filter,
		Sort:   &FindAndModifySort{Field: "priority", Descending: false},
		Remove: true,
	}

	for _, format := range formats {
		b.Run(string(format), func(b *testing.B) {
			mgr, cleanup := openTestCollectionManagerForTier1(b, false)
			defer cleanup()

			col := createTier2TestCollection(b, mgr, &CollectionMeta{
				Name:    "bench_fam_remove_sort_" + string(format),
				Options: CollectionOptions{DocumentFormat: format},
				Indexes: []IndexDefinition{
					{Name: "priority_1", Field: "priority", ValueType: IndexValueBSONOrderedV2},
				},
			})

			var targetID []byte
			var targetDoc []byte
			for i := 0; i < numDocs; i++ {
				id := fmt.Sprintf("job-%04d", i)
				state := "skip"
				if i == 25 {
					state = "ready"
				}
				rawJSON := fmt.Sprintf(`{"_id":%q,"state":%q,"score":%d,"priority":%d,"payload":"0123456789abcdef0123456789abcdef"}`,
					id, state, i*3, i)
				enc := encodeTestDocForFormat(b, format, rawJSON)
				if i == 25 {
					targetID = []byte(id)
					targetDoc = enc
				}
				if _, err := col.Insert([]byte(id), enc); err != nil {
					b.Fatalf("Insert %s: %v", id, err)
				}
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := col.FindAndModify(ctx, req)
				if err != nil || !res.Found {
					b.Fatalf("FindAndModify = (%+v, %v), want Found=true", res, err)
				}
				b.StopTimer()
				if _, err := col.Insert(targetID, targetDoc); err != nil {
					b.Fatalf("re-Insert: %v", err)
				}
				b.StartTimer()
			}
		})
	}
}

func TestFindAndModifyDirectDocumentIDFastPath(t *testing.T) {
	ctx := context.Background()
	formats := []DocumentFormat{DocumentFormatBSON, DocumentFormatJSON, DocumentFormatTemplateV1}

	for _, standalone := range []bool{false, true} {
		mode := "legacy"
		if standalone {
			mode = "cow"
		}
		for _, format := range formats {
			t.Run(fmt.Sprintf("%s_%s", mode, format), func(t *testing.T) {
				mgr, cleanup := openTestCollectionManagerForTier1(t, standalone)
				defer cleanup()

				col := createTier2TestCollection(t, mgr, &CollectionMeta{
					Name:    "fam_direct_id",
					Options: CollectionOptions{DocumentFormat: format},
				})

				for i := 0; i < 32; i++ {
					id := fmt.Sprintf("d%02d", i)
					raw := fmt.Sprintf(`{"_id":%q,"seq":%d,"dept":"eng"}`, id, i)
					if _, err := col.Insert([]byte(id), encodeTestDocForFormat(t, format, raw)); err != nil {
						t.Fatalf("Insert %s: %v", id, err)
					}
				}

				// Direct DocumentID lookup must bypass collection scans even with MaxScanDocuments=1
				// and no secondary indexes.
				mut := DocumentMutation{
					Ops: []FieldMutation{{Op: FieldOpInc, Path: "seq", Value: FieldInt64(5)}},
				}
				res, err := col.FindAndModify(ctx, FindAndModifyRequest{
					DocumentID:       []byte("d25"),
					Mutation:         &mut,
					ReturnNew:        true,
					MaxScanDocuments: 1,
				})
				if err != nil || !res.Found {
					t.Fatalf("FindAndModify(DocumentID=d25) = (%+v, %v), want Found=true", res, err)
				}
				m := decodeTestDocToMap(t, col, format, res.Document)
				if m["_id"] != "d25" {
					t.Fatalf("got _id=%v want d25", m["_id"])
				}
				if got, ok := m["seq"].(float64); !ok || int64(got) != 30 {
					t.Fatalf("got seq=%v (%T) want 30", m["seq"], m["seq"])
				}

				// Filter is still enforced on the direct DocumentID target.
				miss, err := col.FindAndModify(ctx, FindAndModifyRequest{
					DocumentID: []byte("d25"),
					Filter: DocumentFilter{
						Predicates: []FieldPredicate{{Field: "dept", Op: FilterOpEq, Value: FieldString("ops")}},
					},
					Mutation:  &mut,
					ReturnNew: true,
				})
				if err != nil || miss.Found {
					t.Fatalf("FindAndModify(DocumentID=d25, non-matching filter) = (%+v, %v), want Found=false", miss, err)
				}

				// Upsert with DocumentID defaults UpsertID to DocumentID when unset.
				upsertRes, err := col.FindAndModify(ctx, FindAndModifyRequest{
					DocumentID: []byte("d99"),
					Mutation: &DocumentMutation{
						Ops: []FieldMutation{{Op: FieldOpSet, Path: "dept", Value: FieldString("new")}},
					},
					Upsert:    true,
					ReturnNew: true,
				})
				if err != nil || !upsertRes.Upserted || !bytes.Equal(upsertRes.UpsertedID, []byte("d99")) {
					t.Fatalf("FindAndModify(DocumentID=d99, upsert) = (%+v, %v), want Upserted=true id=d99", upsertRes, err)
				}

				// Remove with DocumentID removes only the targeted document.
				remRes, err := col.FindAndModify(ctx, FindAndModifyRequest{
					DocumentID: []byte("d25"),
					Remove:     true,
				})
				if err != nil || !remRes.Found {
					t.Fatalf("FindAndModify(DocumentID=d25, remove) = (%+v, %v), want Found=true", remRes, err)
				}
				afterRem, err := col.FindAndModify(ctx, FindAndModifyRequest{
					DocumentID: []byte("d25"),
					Remove:     true,
				})
				if err != nil || afterRem.Found {
					t.Fatalf("second Remove(DocumentID=d25) = (%+v, %v), want Found=false", afterRem, err)
				}
			})
		}
	}
}
