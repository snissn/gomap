package mongogateway

import (
	"fmt"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func newTier2ScanBenchServer(tb testing.TB, totalDocs int, createAgeIndex bool) *Server {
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

	const batchSize = 100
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

	if createAgeIndex {
		assertOK(tb, serveCommand(tb, server, reqID, bson.D{
			{Key: "createIndexes", Value: "users"},
			{Key: "indexes", Value: bson.A{
				bson.D{{Key: "key", Value: bson.D{{Key: "age", Value: int32(1)}}}, {Key: "name", Value: "age_1"}},
			}},
			{Key: "$db", Value: "app"},
		}))
	}
	return server
}

func BenchmarkMongoGatewayTier2ScanShapes(b *testing.B) {
	const (
		totalDocs   = 5000
		resultLimit = int32(128)
	)

	indexedServer := newTier2ScanBenchServer(b, totalDocs, true)
	unindexedServer := newTier2ScanBenchServer(b, totalDocs, false)

	cases := []struct {
		name      string
		server    *Server
		wantStage string
		filter    bson.D
	}{
		{
			name:      "tier2_elem_match",
			server:    indexedServer,
			wantStage: "bounded_scan",
			filter: bson.D{
				{Key: "tags", Value: bson.D{
					{Key: "$elemMatch", Value: bson.D{
						{Key: "$gte", Value: "bucket-05"},
						{Key: "$lte", Value: "bucket-06"},
					}},
				}},
			},
		},
		{
			name:      "tier2_type_size_all",
			server:    indexedServer,
			wantStage: "bounded_scan",
			filter: bson.D{
				{Key: "tags", Value: bson.D{
					{Key: "$type", Value: "array"},
					{Key: "$size", Value: int32(2)},
					{Key: "$all", Value: bson.A{"chicago", "bucket-05"}},
				}},
				{Key: "age", Value: bson.D{
					{Key: "$mod", Value: bson.A{int64(3), int64(1)}},
				}},
			},
		},
		{
			name:      "tier2_or_negation_indexed",
			server:    indexedServer,
			wantStage: "or_index_union",
			filter: bson.D{
				{Key: "$or", Value: bson.A{
					bson.D{{Key: "age", Value: int64(25)}, {Key: "active", Value: true}},
					bson.D{{Key: "age", Value: int64(52)}, {Key: "active", Value: bson.D{{Key: "$ne", Value: false}}}},
				}},
				{Key: "$nor", Value: bson.A{
					bson.D{{Key: "profile.rank", Value: int64(3)}},
				}},
				{Key: "profile.rank", Value: bson.D{{Key: "$nin", Value: bson.A{int64(4), int64(5)}}}},
				{Key: "age", Value: bson.D{{Key: "$not", Value: bson.D{{Key: "$lt", Value: int64(20)}}}}},
				{Key: "nonexistent_tier2_field", Value: bson.D{{Key: "$exists", Value: false}}},
			},
		},
		{
			name:      "tier2_or_negation_unindexed",
			server:    unindexedServer,
			wantStage: "bounded_scan",
			filter: bson.D{
				{Key: "$or", Value: bson.A{
					bson.D{{Key: "age", Value: int64(25)}, {Key: "active", Value: true}},
					bson.D{{Key: "age", Value: int64(52)}, {Key: "active", Value: bson.D{{Key: "$ne", Value: false}}}},
				}},
				{Key: "$nor", Value: bson.A{
					bson.D{{Key: "profile.rank", Value: int64(3)}},
				}},
				{Key: "profile.rank", Value: bson.D{{Key: "$nin", Value: bson.A{int64(4), int64(5)}}}},
				{Key: "age", Value: bson.D{{Key: "$not", Value: bson.D{{Key: "$lt", Value: int64(20)}}}}},
				{Key: "nonexistent_tier2_field", Value: bson.D{{Key: "$exists", Value: false}}},
			},
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			findCmd := bson.D{
				{Key: "find", Value: "users"},
				{Key: "filter", Value: tc.filter},
				{Key: "limit", Value: resultLimit},
				{Key: "batchSize", Value: resultLimit},
				{Key: "$db", Value: "app"},
			}
			explainResp := serveCommand(b, tc.server, 1, bson.D{
				{Key: "explain", Value: findCmd},
				{Key: "verbosity", Value: "executionStats"},
				{Key: "$db", Value: "app"},
			})
			assertOK(b, explainResp)
			stage, _ := bson.Raw(explainResp).Lookup("queryPlanner", "winningPlan", "stage").StringValueOK()
			if stage != tc.wantStage {
				b.Fatalf("stage=%q want %q", stage, tc.wantStage)
			}
			returned, _ := bson.Raw(explainResp).Lookup("executionStats", "nReturned").Int64OK()
			if returned == 0 {
				b.Fatalf("expected non-zero nReturned for %s", tc.name)
			}
			examined, _ := bson.Raw(explainResp).Lookup("executionStats", "candidateDocumentsExamined").Int64OK()

			cmdDoc := mustDocument(b, findCmd)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				resp, err := tc.server.findResponse(b.Context(), cmdDoc, 0)
				if err != nil {
					b.Fatalf("findResponse: %v", err)
				}
				if okVal, _ := bson.Raw(resp).Lookup("ok").DoubleOK(); okVal != 1.0 {
					b.Fatalf("command failed: %s", resp)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(examined), "candidate_docs/op")
			b.ReportMetric(float64(returned), "returned_docs/op")
		})
	}
}
