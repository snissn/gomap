package mongogateway

import (
	"fmt"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func newW55aBenchServer(tb testing.TB, totalDocs int, createIndexes bool) *Server {
	tb.Helper()
	db, err := backenddb.Open(backenddb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("open db: %v", err)
	}
	tb.Cleanup(func() { _ = db.Close() })

	server := NewServer()
	server.DefaultCollectionOptions = collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatBSON,
	}
	server.MaxFindScanDocuments = max(totalDocs*2, 10000)
	server.Collections = collections.NewCollectionManager(db)
	cities := []string{"honolulu", "austin", "seattle", "denver", "boston", "chicago", "miami", "portland"}

	if createIndexes {
		assertOK(tb, serveCommand(tb, server, 1, bson.D{
			{Key: "createIndexes", Value: "users"},
			{Key: "indexes", Value: bson.A{
				bson.D{{Key: "key", Value: bson.D{{Key: "email", Value: int32(1)}}}, {Key: "name", Value: "email_1"}, {Key: "unique", Value: true}},
				bson.D{{Key: "key", Value: bson.D{{Key: "age", Value: int32(1)}}}, {Key: "name", Value: "age_1"}},
			}},
			{Key: "$db", Value: "app"},
		}))
	}

	const batchSize = 500
	reqID := int32(10)
	for start := 0; start < totalDocs; start += batchSize {
		end := min(start+batchSize, totalDocs)
		docs := make(bson.A, 0, end-start)
		for j := start; j < end; j++ {
			b := j % 32
			city := cities[b%len(cities)]
			bucket := fmt.Sprintf("bucket-%02d", b)
			docs = append(docs, bson.D{
				{Key: "_id", Value: int32(j)},
				{Key: "email", Value: fmt.Sprintf("user%011d@example.com", j)},
				{Key: "age", Value: int64(18 + (j % 67))},
				{Key: "active", Value: j%2 == 0},
				{Key: "tags", Value: bson.A{city, bucket}},
				{Key: "profile", Value: bson.D{
					{Key: "rank", Value: int64(j % 1000)},
					{Key: "city", Value: city},
				}},
			})
		}
		assertOK(tb, serveCommand(tb, server, reqID, bson.D{
			{Key: "insert", Value: "users"},
			{Key: "documents", Value: docs},
			{Key: "$db", Value: "app"},
		}))
		reqID++
	}
	return server
}

func BenchmarkMongoGatewayW55aTargets(b *testing.B) {
	const (
		totalDocs   = 20000
		resultLimit = int32(128)
	)
	indexedServer := newW55aBenchServer(b, totalDocs, true)
	unindexedServer := newW55aBenchServer(b, totalDocs, false)

	b.Run("tier2_regex_anchored_indexed", func(b *testing.B) {
		cmds := make([][]byte, 256)
		for i := range cmds {
			group := (i * 7) % (totalDocs / 10)
			pattern := fmt.Sprintf("^user%011d", group)
			cmds[i] = mustDocument(b, bson.D{
				{Key: "find", Value: "users"},
				{Key: "filter", Value: bson.D{{Key: "email", Value: bson.D{{Key: "$regex", Value: pattern}}}}},
				{Key: "$db", Value: "app"},
			})
		}
		var dst []byte
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var err error
			var ok bool
			dst, ok, err = indexedServer.findMsgResponseInto(b.Context(), dst[:0], cmds[i&255], int32(i+1), int32(i+1), 0)
			if err != nil || !ok {
				b.Fatalf("findMsgResponseInto: ok=%v err=%v", ok, err)
			}
		}
	})

	b.Run("tier2_regex_anchored_unindexed", func(b *testing.B) {
		cmds := make([][]byte, 64)
		for i := range cmds {
			group := (i * 7) % (totalDocs / 10)
			pattern := fmt.Sprintf("^user%011d", group)
			cmds[i] = mustDocument(b, bson.D{
				{Key: "find", Value: "users"},
				{Key: "filter", Value: bson.D{{Key: "email", Value: bson.D{{Key: "$regex", Value: pattern}}}}},
				{Key: "$db", Value: "app"},
			})
		}
		var dst []byte
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var err error
			var ok bool
			dst, ok, err = unindexedServer.findMsgResponseInto(b.Context(), dst[:0], cmds[i&63], int32(i+1), int32(i+1), 0)
			if err != nil || !ok {
				b.Fatalf("findMsgResponseInto: ok=%v err=%v", ok, err)
			}
		}
	})

	b.Run("tier2_or_negation_indexed", func(b *testing.B) {
		cmds := make([][]byte, 64)
		for i := range cmds {
			ageA := int64(18 + (i % 20))
			ageB := int64(45 + (i % 20))
			norRank := int64(i % 10)
			ninRank1 := int64((i + 1) % 10)
			ninRank2 := int64((i + 2) % 10)
			cmds[i] = mustDocument(b, bson.D{
				{Key: "find", Value: "users"},
				{Key: "filter", Value: bson.D{
					{Key: "$or", Value: bson.A{
						bson.D{{Key: "age", Value: ageA}, {Key: "active", Value: true}},
						bson.D{{Key: "age", Value: ageB}, {Key: "active", Value: bson.D{{Key: "$ne", Value: false}}}},
					}},
					{Key: "$nor", Value: bson.A{
						bson.D{{Key: "profile.rank", Value: norRank}},
					}},
					{Key: "profile.rank", Value: bson.D{{Key: "$nin", Value: bson.A{ninRank1, ninRank2}}}},
					{Key: "age", Value: bson.D{{Key: "$not", Value: bson.D{{Key: "$lt", Value: int64(20)}}}}},
					{Key: "nonexistent_tier2_field", Value: bson.D{{Key: "$exists", Value: false}}},
				}},
				{Key: "limit", Value: resultLimit},
				{Key: "batchSize", Value: resultLimit},
				{Key: "$db", Value: "app"},
			})
		}
		var dst []byte
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var err error
			var ok bool
			dst, ok, err = indexedServer.findMsgResponseInto(b.Context(), dst[:0], cmds[i&63], int32(i+1), int32(i+1), 0)
			if err != nil || !ok {
				b.Fatalf("findMsgResponseInto: ok=%v err=%v", ok, err)
			}
		}
	})

	b.Run("tier1_distinct_indexed", func(b *testing.B) {
		cmdDoc := mustDocument(b, bson.D{
			{Key: "distinct", Value: "users"},
			{Key: "key", Value: "age"},
			{Key: "query", Value: bson.D{
				{Key: "age", Value: bson.D{
					{Key: "$gte", Value: int32(25)},
					{Key: "$lte", Value: int32(35)},
				}},
			}},
			{Key: "$db", Value: "app"},
		})
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			resp, err := indexedServer.distinctResponse(b.Context(), cmdDoc)
			if err != nil {
				b.Fatalf("distinctResponse: %v", err)
			}
			if okVal, _ := bson.Raw(resp).Lookup("ok").DoubleOK(); okVal != 1.0 {
				b.Fatalf("distinct failed: %s", resp)
			}
		}
	})
}
