package mongogateway

import (
	"context"
	"fmt"
	"testing"

	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func BenchmarkMongoGatewayTier2Predicates(b *testing.B) {
	server := newMongoCompatibilityMatrixServer(b)
	const totalDocs = 512
	server.MaxFindScanDocuments = totalDocs

	docs := make(bson.A, totalDocs)
	for i := 0; i < totalDocs; i++ {
		prefix := "user_"
		if i < 8 {
			prefix = "alice_"
		}
		name := fmt.Sprintf("%s%04d", prefix, i)
		tags := bson.A{"go", "treedb"}
		if i%4 == 0 {
			tags = bson.A{"go", "treedb", "fast"}
		}
		docs[i] = bson.D{
			{Key: "_id", Value: fmt.Sprintf("doc_%04d", i)},
			{Key: "name", Value: name},
			{Key: "tags", Value: tags},
			{Key: "scores", Value: bson.A{int32(i % 10), int32(10 + i%20)}},
			{Key: "events", Value: bson.A{
				bson.D{{Key: "kind", Value: "view"}, {Key: "score", Value: int32(i % 100)}},
				bson.D{{Key: "kind", Value: "click"}, {Key: "score", Value: int32((i * 3) % 100)}},
			}},
			{Key: "n", Value: int32(i)},
		}
	}
	assertOK(b, serveCommand(b, server, 1, bson.D{{Key: "insert", Value: "bench_t2"}, {Key: "documents", Value: docs}, {Key: "$db", Value: "app"}}))
	assertOK(b, serveCommand(b, server, 2, bson.D{
		{Key: "createIndexes", Value: "bench_t2"},
		{Key: "indexes", Value: bson.A{bson.D{{Key: "key", Value: bson.D{{Key: "name", Value: int32(1)}}}, {Key: "name", Value: "name_1"}}}},
		{Key: "$db", Value: "app"},
	}))

	shapes := []struct {
		name string
		spec bson.D
	}{
		{
			name: "regex_anchored_indexed",
			spec: bson.D{{Key: "find", Value: "bench_t2"}, {Key: "filter", Value: bson.D{{Key: "name", Value: bson.D{{Key: "$regex", Value: "^alice_000[0-3]$"}}}}}, {Key: "$db", Value: "app"}},
		},
		{
			name: "regex_unanchored_scan",
			spec: bson.D{{Key: "find", Value: "bench_t2"}, {Key: "filter", Value: bson.D{{Key: "name", Value: bson.D{{Key: "$regex", Value: "alice_000[0-3]$"}}}}}, {Key: "$db", Value: "app"}},
		},
		{
			name: "regex_case_insensitive_scan",
			spec: bson.D{{Key: "find", Value: "bench_t2"}, {Key: "filter", Value: bson.D{{Key: "name", Value: bson.D{{Key: "$regex", Value: "^ALICE_000[0-3]$"}, {Key: "$options", Value: "i"}}}}}, {Key: "$db", Value: "app"}},
		},
		{
			name: "elem_match_doc",
			spec: bson.D{{Key: "find", Value: "bench_t2"}, {Key: "filter", Value: bson.D{{Key: "events", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "kind", Value: "click"}, {Key: "score", Value: bson.D{{Key: "$gte", Value: int32(90)}}}}}}}}}, {Key: "$db", Value: "app"}},
		},
		{
			name: "elem_match_scalar",
			spec: bson.D{{Key: "find", Value: "bench_t2"}, {Key: "filter", Value: bson.D{{Key: "scores", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$gte", Value: int32(25)}, {Key: "$lt", Value: int32(30)}}}}}}}, {Key: "$db", Value: "app"}},
		},
		{
			name: "size",
			spec: bson.D{{Key: "find", Value: "bench_t2"}, {Key: "filter", Value: bson.D{{Key: "tags", Value: bson.D{{Key: "$size", Value: int32(3)}}}}}, {Key: "$db", Value: "app"}},
		},
		{
			name: "type_alias",
			spec: bson.D{{Key: "find", Value: "bench_t2"}, {Key: "filter", Value: bson.D{{Key: "n", Value: bson.D{{Key: "$type", Value: "number"}}}}}, {Key: "limit", Value: int32(20)}, {Key: "$db", Value: "app"}},
		},
		{
			name: "all_tags",
			spec: bson.D{{Key: "find", Value: "bench_t2"}, {Key: "filter", Value: bson.D{{Key: "tags", Value: bson.D{{Key: "$all", Value: bson.A{"go", "fast"}}}}}}, {Key: "$db", Value: "app"}},
		},
		{
			name: "mod",
			spec: bson.D{{Key: "find", Value: "bench_t2"}, {Key: "filter", Value: bson.D{{Key: "n", Value: bson.D{{Key: "$mod", Value: bson.A{int32(16), int32(0)}}}}}}, {Key: "$db", Value: "app"}},
		},
	}

	for _, shape := range shapes {
		b.Run(shape.name, func(b *testing.B) {
			metrics := benchmarkMongoExplainMetrics(b, server, shape.spec)
			cmd := mustDocument(b, shape.spec)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out, err := server.commandResponse(context.Background(), "find", cmd, nil, 0)
				if err != nil {
					b.Fatal(err)
				}
				benchmarkMongoReadCommandSink = wire.Document(out)
			}
			b.ReportMetric(totalDocs, "fixture_docs")
			b.ReportMetric(float64(metrics.returned), "returned_docs")
			b.ReportMetric(float64(metrics.examined), "candidate_docs")
		})
	}

	b.Run("regex_cache_lookup", func(b *testing.B) {
		if _, err := compileCachedRegex("^alice_000[0-3]$", ""); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			entry, err := compileCachedRegex("^alice_000[0-3]$", "")
			if err != nil || entry == nil {
				b.Fatal(err)
			}
		}
	})
}
