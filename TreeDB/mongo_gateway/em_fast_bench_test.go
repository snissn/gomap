package mongogateway

import (
	"context"
	"fmt"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func BenchmarkTier2ElemMatchGateway(b *testing.B) {
	db, err := backenddb.Open(backenddb.Options{Dir: b.TempDir()})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	mgr := collections.NewCollectionManager(db)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "bench",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		},
		Indexes: []collections.IndexDefinition{
			{Name: "age_1", Field: "age", ValueType: collections.IndexValueBSONOrderedV2},
			{Name: "email_1", Field: "email", ValueType: collections.IndexValueBSONOrderedV2, Unique: true},
		},
	}); err != nil {
		b.Fatal(err)
	}
	col, err := mgr.OpenCollection("bench")
	if err != nil {
		b.Fatal(err)
	}
	const n = 20000
	const batch = 5000
	for start := 0; start < n; start += batch {
		ids := make([][]byte, batch)
		docs := make([][]byte, batch)
		for i := 0; i < batch; i++ {
			j := start + i
			idStr := fmt.Sprintf("doc-%07d", j)
			ids[i] = []byte(idStr)
			doc := bson.D{
				{Key: "_id", Value: idStr},
				{Key: "age", Value: int32(18 + j%67)},
				{Key: "email", Value: fmt.Sprintf("user%012d@example.com", j)},
				{Key: "tags", Value: bson.A{fmt.Sprintf("city-%02d", j%10), fmt.Sprintf("bucket-%02d", j%32)}},
			}
			for f := 0; f < 32; f++ {
				doc = append(doc, bson.E{Key: fmt.Sprintf("extra_%02d", f), Value: fmt.Sprintf("val-%02d-%d", f, j%100)})
			}
			raw, err := bson.Marshal(doc)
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
	srv := NewServer()
	srv.Collections = mgr
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bk := i % 31
		lo := fmt.Sprintf("bucket-%02d", bk)
		hi := fmt.Sprintf("bucket-%02d", bk+1)
		rawF, _ := bson.Marshal(bson.D{{Key: "tags", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$gte", Value: lo}, {Key: "$lte", Value: hi}}}}}})
		preds, ob, nb, err := parseFindFilter(rawF)
		if err != nil {
			b.Fatal(err)
		}
		res, err := srv.executeFindContext(ctx, col, finalizeFindPlan(findPlan{
			predicates:  preds,
			orBranches:  ob,
			norBranches: nb,
			limit:       128,
		}))
		if err != nil || len(res.docs) != 128 {
			b.Fatalf("got=%d err=%v", len(res.docs), err)
		}
	}
}
