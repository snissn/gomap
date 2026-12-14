package mongogateway

import (
	"context"
	"fmt"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func openUpdateManyIndexedTestServer(tb testing.TB, standaloneCOW bool, profile treedb.Profile) *Server {
	tb.Helper()
	if !standaloneCOW {
		srv := newUpdateManyPerfTestServer(tb)
		srv.MaxFindScanDocuments = 200_000
		return srv
	}
	standalone, err := OpenStandaloneServer(StandaloneOptions{
		Dir:     tb.TempDir(),
		Profile: profile,
	})
	if err != nil {
		tb.Fatalf("OpenStandaloneServer: %v", err)
	}
	tb.Cleanup(func() {
		if err := standalone.Close(); err != nil {
			tb.Errorf("Close standalone server: %v", err)
		}
	})
	standalone.Server.DefaultCollectionOptions = collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatBSON,
	}
	standalone.Server.MaxFindScanDocuments = 200_000
	return standalone.Server
}

func TestMongoFilterUpdateManyBSONSetFastPathEdgeCases(t *testing.T) {
	modes := []struct {
		name          string
		standaloneCOW bool
	}{
		{name: "standalone_cow", standaloneCOW: true},
		{name: "legacy", standaloneCOW: false},
	}

	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			server := openUpdateManyIndexedTestServer(t, mode.standaloneCOW, treedb.ProfileCommandWALRelaxed)
			server.DefaultCollectionOptions.AllowArrayValuesInIndex = true

			assertOK(t, serveCommand(t, server, 1, bson.D{
				{Key: "createIndexes", Value: "users"},
				{Key: "indexes", Value: bson.A{
					bson.D{{Key: "key", Value: bson.D{{Key: "email", Value: int32(1)}}}, {Key: "name", Value: "email_1"}, {Key: "unique", Value: true}},
					bson.D{{Key: "key", Value: bson.D{{Key: "city", Value: int32(1)}}}, {Key: "name", Value: "city_1"}},
					bson.D{{Key: "key", Value: bson.D{{Key: "age", Value: int32(1)}}}, {Key: "name", Value: "age_1"}},
				}},
				{Key: "$db", Value: "app"},
			}))

			dec25, err := bson.ParseDecimal128("25.0")
			if err != nil {
				t.Fatalf("ParseDecimal128: %v", err)
			}
			assertOK(t, serveCommand(t, server, 2, bson.D{
				{Key: "insert", Value: "users"},
				{Key: "documents", Value: bson.A{
					bson.D{{Key: "_id", Value: "u_i32"}, {Key: "age", Value: int32(25)}, {Key: "email", Value: "i32@x.com"}, {Key: "city", Value: "nyc"}},
					bson.D{{Key: "_id", Value: "u_i64"}, {Key: "age", Value: int64(25)}, {Key: "email", Value: "i64@x.com"}, {Key: "city", Value: "nyc"}},
					bson.D{{Key: "_id", Value: "u_f64"}, {Key: "age", Value: float64(25.0)}, {Key: "email", Value: "f64@x.com"}, {Key: "city", Value: "sfo"}},
					bson.D{{Key: "_id", Value: "u_dec"}, {Key: "age", Value: dec25}, {Key: "email", Value: "dec@x.com"}, {Key: "city", Value: "sfo"}},
					bson.D{{Key: "_id", Value: "u_arr"}, {Key: "age", Value: bson.A{int32(20), int32(25)}}, {Key: "email", Value: "arr@x.com"}, {Key: "city", Value: "bos"}},
					bson.D{{Key: "_id", Value: "u_arr_miss"}, {Key: "age", Value: bson.A{int32(20), int32(26)}}, {Key: "email", Value: "arrmiss@x.com"}, {Key: "city", Value: "bos"}},
					bson.D{{Key: "_id", Value: "u_other"}, {Key: "age", Value: int32(30)}, {Key: "email", Value: "other@x.com"}, {Key: "city", Value: "lax"}},
					bson.D{{Key: "_id", Value: "u_str"}, {Key: "age", Value: "25"}, {Key: "email", Value: "str@x.com"}, {Key: "city", Value: "lax"}},
					bson.D{{Key: "_id", Value: "u_drift"}, {Key: "age", Value: int32(25)}, {Key: "email", Value: "drift@x.com"}, {Key: "city", Value: "nyc"}},
					bson.D{{Key: "_id", Value: "u_del"}, {Key: "age", Value: int32(25)}, {Key: "email", Value: "del@x.com"}, {Key: "city", Value: "nyc"}},
				}},
				{Key: "$db", Value: "app"},
			}))

			findDoc := func(id string) bson.Raw {
				t.Helper()
				res := serveCommand(t, server, 100, bson.D{
					{Key: "find", Value: "users"},
					{Key: "filter", Value: bson.D{{Key: "_id", Value: id}}},
					{Key: "$db", Value: "app"},
				})
				assertOK(t, res)
				batch := cursorFirstBatch(t, res)
				if len(batch) != 1 {
					t.Fatalf("find %s len=%d want 1", id, len(batch))
				}
				return batch[0]
			}

			// 1. Non-indexed-field $set with mixed numeric types, array match,
			// concurrent predicate drift (u_drift changes age 25->99), and
			// concurrent deletion (u_del removed) between selection and apply.
			sawBSONSetBatch := false
			prevHook := mongoFilterUpdateManyChunkHook
			mongoFilterUpdateManyChunkHook = func(_ int, bsonSetBatch bool) error {
				sawBSONSetBatch = bsonSetBatch
				return nil
			}
			defer func() { mongoFilterUpdateManyChunkHook = prevHook }()

			driftedOnce := false
			server.filterWriteSelectedHook = func() {
				if driftedOnce {
					return
				}
				driftedOnce = true
				assertOK(t, serveCommand(t, server, 10, bson.D{
					{Key: "update", Value: "users"},
					{Key: "updates", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{{Key: "_id", Value: "u_drift"}}},
						{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "age", Value: int32(99)}}}}},
					}}},
					{Key: "$db", Value: "app"},
				}))
				assertOK(t, serveCommand(t, server, 11, bson.D{
					{Key: "delete", Value: "users"},
					{Key: "deletes", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{{Key: "_id", Value: "u_del"}}},
						{Key: "limit", Value: int32(1)},
					}}},
					{Key: "$db", Value: "app"},
				}))
			}

			// Pure-append non-indexed $set.
			res := serveCommand(t, server, 12, bson.D{
				{Key: "update", Value: "users"},
				{Key: "updates", Value: bson.A{bson.D{
					{Key: "q", Value: bson.D{{Key: "age", Value: int32(25)}}},
					{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "tier1_batch_tag", Value: int32(1)}}}}},
					{Key: "multi", Value: true},
				}}},
				{Key: "$db", Value: "app"},
			})
			server.filterWriteSelectedHook = nil
			assertOK(t, res)
			if !sawBSONSetBatch {
				t.Fatalf("expected filtered pure $set to use UpdateBSONSetBatch fast path")
			}
			// 5 matching docs: u_i32, u_i64, u_f64, u_dec, u_arr (u_drift drifted, u_del deleted).
			assertInt32(t, res, "n", 5)
			assertInt32(t, res, "nModified", 5)

			for _, id := range []string{"u_i32", "u_i64", "u_f64", "u_dec", "u_arr"} {
				doc := findDoc(id)
				if v, ok := doc.Lookup("tier1_batch_tag").Int32OK(); !ok || v != 1 {
					t.Fatalf("%s tier1_batch_tag=%v ok=%v want 1", id, v, ok)
				}
			}
			for _, id := range []string{"u_arr_miss", "u_other", "u_str", "u_drift"} {
				doc := findDoc(id)
				if !doc.Lookup("tier1_batch_tag").IsZero() {
					t.Fatalf("%s unexpectedly mutated: %s", id, doc)
				}
			}

			// 2. Same-shape overwrite of tier1_batch_tag: 1 -> 2.
			res = serveCommand(t, server, 13, bson.D{
				{Key: "update", Value: "users"},
				{Key: "updates", Value: bson.A{bson.D{
					{Key: "q", Value: bson.D{{Key: "age", Value: int32(25)}}},
					{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "tier1_batch_tag", Value: int32(2)}}}}},
					{Key: "multi", Value: true},
				}}},
				{Key: "$db", Value: "app"},
			})
			assertOK(t, res)
			assertInt32(t, res, "n", 5)
			assertInt32(t, res, "nModified", 5)

			// 3. No-op same value reports n=5, nModified=0.
			res = serveCommand(t, server, 14, bson.D{
				{Key: "update", Value: "users"},
				{Key: "updates", Value: bson.A{bson.D{
					{Key: "q", Value: bson.D{{Key: "age", Value: int32(25)}}},
					{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "tier1_batch_tag", Value: int32(2)}}}}},
					{Key: "multi", Value: true},
				}}},
				{Key: "$db", Value: "app"},
			})
			assertOK(t, res)
			assertInt32(t, res, "n", 5)
			assertInt32(t, res, "nModified", 0)

			// 4. Indexed-field $set (city -> "austin") must still update city_1 secondary index.
			res = serveCommand(t, server, 15, bson.D{
				{Key: "update", Value: "users"},
				{Key: "updates", Value: bson.A{bson.D{
					{Key: "q", Value: bson.D{{Key: "age", Value: int32(25)}}},
					{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "city", Value: "austin"}}}}},
					{Key: "multi", Value: true},
				}}},
				{Key: "$db", Value: "app"},
			})
			assertOK(t, res)
			assertInt32(t, res, "n", 5)
			assertInt32(t, res, "nModified", 5)

			austinFind := serveCommand(t, server, 16, bson.D{
				{Key: "find", Value: "users"},
				{Key: "filter", Value: bson.D{{Key: "city", Value: "austin"}}},
				{Key: "$db", Value: "app"},
			})
			assertOK(t, austinFind)
			if got := len(cursorFirstBatch(t, austinFind)); got != 5 {
				t.Fatalf("city=austin count=%d want 5", got)
			}
			nycFind := serveCommand(t, server, 17, bson.D{
				{Key: "find", Value: "users"},
				{Key: "filter", Value: bson.D{{Key: "city", Value: "nyc"}}},
				{Key: "$db", Value: "app"},
			})
			assertOK(t, nycFind)
			// Only u_drift remains in nyc.
			if got := len(cursorFirstBatch(t, nycFind)); got != 1 {
				t.Fatalf("city=nyc count=%d want 1", got)
			}

			// 5. Unique-index conflict fallback ($set: {email: "dup@x.com"})
			// must fall back sequentially and report writeErrors with n=1, nModified=1.
			dupRes := serveCommand(t, server, 18, bson.D{
				{Key: "update", Value: "users"},
				{Key: "updates", Value: bson.A{bson.D{
					{Key: "q", Value: bson.D{{Key: "age", Value: int32(25)}}},
					{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "email", Value: "dup@x.com"}}}}},
					{Key: "multi", Value: true},
				}}},
				{Key: "$db", Value: "app"},
			})
			assertOK(t, dupRes)
			assertIndexedWriteError(t, dupRes, 0)
			assertInt32(t, dupRes, "n", 1)
			assertInt32(t, dupRes, "nModified", 1)
		})
	}
}

func BenchmarkMongoGatewayUpdateManyIndexed(b *testing.B) {
	modes := []struct {
		name          string
		standaloneCOW bool
		profile       treedb.Profile
	}{
		{name: "standalone_cow_relaxed", standaloneCOW: true, profile: treedb.ProfileCommandWALRelaxed},
		{name: "standalone_cow_fast", standaloneCOW: true, profile: treedb.ProfileNoWALFast},
		{name: "legacy", standaloneCOW: false},
	}

	const (
		totalDocs   = 150_000
		ageBuckets  = 10 // 15,000 matching docs per UpdateMany op
		insertBatch = 2500
	)
	cities := [...]string{"nyc", "sfo", "bos", "lax", "sea", "aus", "chi", "den"}

	for _, mode := range modes {
		b.Run(mode.name, func(b *testing.B) {
			server := openUpdateManyIndexedTestServer(b, mode.standaloneCOW, mode.profile)

			assertOK(b, serveCommand(b, server, 1, bson.D{
				{Key: "createIndexes", Value: "users"},
				{Key: "indexes", Value: bson.A{
					bson.D{{Key: "key", Value: bson.D{{Key: "email", Value: int32(1)}}}, {Key: "name", Value: "email_1"}, {Key: "unique", Value: true}, {Key: "treedbValueType", Value: string(collections.IndexValueString)}},
					bson.D{{Key: "key", Value: bson.D{{Key: "city", Value: int32(1)}}}, {Key: "name", Value: "city_1"}, {Key: "treedbValueType", Value: string(collections.IndexValueString)}},
					bson.D{{Key: "key", Value: bson.D{{Key: "age", Value: int32(1)}}}, {Key: "name", Value: "age_1"}, {Key: "treedbValueType", Value: string(collections.IndexValueInt64)}},
				}},
				{Key: "$db", Value: "app"},
			}))

			reqID := int32(2)
			for start := 0; start < totalDocs; start += insertBatch {
				end := min(start+insertBatch, totalDocs)
				docs := make(bson.A, 0, end-start)
				for i := start; i < end; i++ {
					docs = append(docs, bson.D{
						{Key: "_id", Value: int32(i)},
						{Key: "email", Value: fmt.Sprintf("user-%07d@example.com", i)},
						{Key: "city", Value: cities[i%len(cities)]},
						{Key: "age", Value: int32(18 + (i % ageBuckets))},
						{Key: "active", Value: i%2 == 0},
						{Key: "name", Value: fmt.Sprintf("User Name %07d", i)},
					})
				}
				assertOK(b, serveCommand(b, server, reqID, bson.D{
					{Key: "insert", Value: "users"},
					{Key: "documents", Value: docs},
					{Key: "$db", Value: "app"},
				}))
				reqID++
			}

			type encodedMsg struct {
				hdr  wire.Header
				body []byte
			}
			msgs := make([]encodedMsg, ageBuckets*2)
			for i := range msgs {
				age := int32(18 + (i % ageBuckets))
				hdr, body := makeFilterWriteWireMsg(b, bson.D{
					{Key: "update", Value: "users"},
					{Key: "updates", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{{Key: "age", Value: age}}},
						{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "tier1_batch_tag", Value: int32(i + 1)}}}}},
						{Key: "multi", Value: true},
					}}},
					{Key: "$db", Value: "app"},
				})
				msgs[i] = encodedMsg{hdr: hdr, body: body}
			}

			// Verify a real 15,000-doc UpdateMany succeeds before timing.
			checkResp := serveCommand(b, server, reqID, bson.D{
				{Key: "update", Value: "users"},
				{Key: "updates", Value: bson.A{bson.D{
					{Key: "q", Value: bson.D{{Key: "age", Value: int32(18)}}},
					{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "tier1_batch_tag", Value: int32(999)}}}}},
					{Key: "multi", Value: true},
				}}},
				{Key: "$db", Value: "app"},
			})
			assertOK(b, checkResp)
			assertInt32(b, checkResp, "n", totalDocs/ageBuckets)
			assertInt32(b, checkResp, "nModified", totalDocs/ageBuckets)

			dst := make([]byte, 0, 4096)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				m := msgs[i%len(msgs)]
				resp, _, err := server.handleMessageInto(context.Background(), dst[:0], m.hdr, m.body, 0)
				if err != nil {
					b.Fatal(err)
				}
				benchmarkUpdateManyReplySink = resp
			}
			b.StopTimer()
			if b.Elapsed() > 0 {
				b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
			}
		})
	}
}
