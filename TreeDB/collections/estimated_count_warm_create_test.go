package collections

import (
	"fmt"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestEstimatedDocumentCount_WarmImmediatelyAfterCreateAndBulkInsert(t *testing.T) {
	for _, native := range []bool{false, true} {
		name := "legacy"
		if native {
			name = "native"
		}
		t.Run(name, func(t *testing.T) {
			mgr, cleanup := openTestCollectionManagerForTier1(t, native)
			defer cleanup()
			col := createTier2TestCollection(t, mgr, &CollectionMeta{
				Name: "warm_count_" + name,
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatBSON,
				},
			})
			coord := col.collectionSchemaCoordinator()
			if coord == nil || coord.liveDocCount.val.Load() != 1 {
				t.Fatalf("expected liveDocCount initialized to 0 (encoded 1) on fresh CreateCollection, got %v", coord)
			}
			const n = 500
			ids := make([][]byte, n)
			docs := make([][]byte, n)
			for i := 0; i < n; i++ {
				ids[i] = []byte(fmt.Sprintf("k-%06d", i))
				raw, err := bson.Marshal(bson.D{{Key: "_id", Value: string(ids[i])}, {Key: "age", Value: int32(20 + i%50)}})
				if err != nil {
					t.Fatal(err)
				}
				docs[i] = raw
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatal(err)
			}
			if got := coord.liveDocCount.val.Load(); got != int64(n)+1 {
				t.Fatalf("expected liveDocCount=%d after InsertBatch without cold scan, got %d", n+1, got)
			}
			cnt, err := col.EstimatedDocumentCount()
			if err != nil || cnt != n {
				t.Fatalf("EstimatedDocumentCount=(%d, %v) want (%d, nil)", cnt, err, n)
			}
			// Drop and recreate must reset cleanly to 0 (encoded 1).
			if dropped, err := mgr.DropCollection("warm_count_" + name); err != nil || !dropped {
				t.Fatalf("DropCollection: dropped=%v err=%v", dropped, err)
			}
			col2 := createTier2TestCollection(t, mgr, &CollectionMeta{
				Name: "warm_count_" + name,
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatBSON,
				},
			})
			cnt2, err := col2.EstimatedDocumentCount()
			if err != nil || cnt2 != 0 {
				t.Fatalf("after drop+recreate EstimatedDocumentCount=(%d, %v) want (0, nil)", cnt2, err)
			}
		})
	}
}

func BenchmarkFirstEstimatedDocumentCountAfter50KInserts(b *testing.B) {
	for _, native := range []bool{false, true} {
		name := "legacy"
		if native {
			name = "native"
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for iter := 0; iter < b.N; iter++ {
				b.StopTimer()
				mgr, cleanup := openTestCollectionManagerForTier1(b, native)
				col := createTier2TestCollection(b, mgr, &CollectionMeta{
					Name: fmt.Sprintf("bench_est_%s_%d", name, iter),
					Options: CollectionOptions{
						DocumentFormat: DocumentFormatBSON,
					},
				})
				const n = 50000
				const batch = 10000
				for start := 0; start < n; start += batch {
					ids := make([][]byte, batch)
					docs := make([][]byte, batch)
					for i := 0; i < batch; i++ {
						id := start + i
						ids[i] = []byte(fmt.Sprintf("k-%06d", id))
						raw, err := bson.Marshal(bson.D{{Key: "_id", Value: string(ids[i])}, {Key: "age", Value: int32(20 + id%50)}})
						if err != nil {
							b.Fatal(err)
						}
						docs[i] = raw
					}
					if _, err := col.InsertBatch(ids, docs); err != nil {
						b.Fatal(err)
					}
				}
				if err := col.Flush(); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
				cnt, err := col.EstimatedDocumentCount()
				b.StopTimer()
				cleanup()
				if err != nil || cnt != n {
					b.Fatalf("EstimatedDocumentCount=(%d, %v) want %d", cnt, err, n)
				}
			}
		})
	}
}
