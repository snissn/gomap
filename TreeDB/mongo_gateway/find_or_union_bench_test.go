package mongogateway

import (
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func BenchmarkMongoGatewayOrIndexUnion(b *testing.B) {
	const totalDocs = 5000

	tier2Filter := bson.D{
		{Key: "$or", Value: bson.A{
			bson.D{{Key: "age", Value: int32(25)}, {Key: "active", Value: true}},
			bson.D{{Key: "age", Value: int32(42)}, {Key: "active", Value: bson.D{{Key: "$ne", Value: false}}}},
		}},
		{Key: "$nor", Value: bson.A{
			bson.D{{Key: "status", Value: "suspended"}},
		}},
		{Key: "status", Value: bson.D{{Key: "$nin", Value: bson.A{"archived"}}}},
		{Key: "score", Value: bson.D{{Key: "$not", Value: bson.D{{Key: "$lt", Value: int32(10)}}}}},
		{Key: "deletedAt", Value: bson.D{{Key: "$exists", Value: false}}},
	}

	for _, tc := range []struct {
		name          string
		createIndexes bool
		wantStage     string
	}{
		{name: "IndexedOrUnion", createIndexes: true, wantStage: "or_index_union"},
		{name: "UnindexedBoundedScan", createIndexes: false, wantStage: "bounded_scan"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			server := newOrUnionTestServer(b, totalDocs, tc.createIndexes)
			findCmd := bson.D{
				{Key: "find", Value: "users"},
				{Key: "filter", Value: tier2Filter},
				{Key: "$db", Value: "app"},
			}
			// Verify activation and capture candidate_docs once outside the timed loop.
			explainResp := serveCommand(b, server, 1, bson.D{
				{Key: "explain", Value: findCmd},
				{Key: "verbosity", Value: "executionStats"},
				{Key: "$db", Value: "app"},
			})
			assertOK(b, explainResp)
			stage, _ := bson.Raw(explainResp).Lookup("queryPlanner", "winningPlan", "stage").StringValueOK()
			if stage != tc.wantStage {
				b.Fatalf("stage=%q want %q", stage, tc.wantStage)
			}
			examined, _ := bson.Raw(explainResp).Lookup("executionStats", "candidateDocumentsExamined").Int64OK()

			cmdDoc := mustDocument(b, findCmd)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				resp, err := server.findResponse(b.Context(), cmdDoc, 0)
				if err != nil {
					b.Fatalf("findResponse: %v", err)
				}
				if okVal, _ := bson.Raw(resp).Lookup("ok").DoubleOK(); okVal != 1.0 {
					b.Fatalf("command failed: %s", resp)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(examined), "candidate_docs/op")
		})
	}
}
