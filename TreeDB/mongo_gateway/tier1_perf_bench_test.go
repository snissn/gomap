package mongogateway

import (
	"context"
	"testing"

	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

var benchmarkTier1ReplySink []byte

func BenchmarkMongoGatewayTier1HotPaths(b *testing.B) {
	server := newMongoCompatibilityMatrixServer(b)
	const fixtureDocs = 512
	docs := make(bson.A, fixtureDocs)
	for i := 0; i < fixtureDocs; i++ {
		docs[i] = bson.D{
			{Key: "_id", Value: int32(i)},
			{Key: "age", Value: int32(18 + (i % 60))},
			{Key: "counter", Value: int64(0)},
			{Key: "tags", Value: bson.A{"alpha", "beta"}},
		}
	}
	assertOK(b, serveCommand(b, server, 1, bson.D{
		{Key: "insert", Value: "tier1_bench"},
		{Key: "documents", Value: docs},
		{Key: "$db", Value: "app"},
	}))
	assertOK(b, serveCommand(b, server, 2, bson.D{
		{Key: "createIndexes", Value: "tier1_bench"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "age", Value: int32(1)}}}, {Key: "name", Value: "age_1"}},
		}},
		{Key: "$db", Value: "app"},
	}))

	cases := []struct {
		name    string
		cmdName string
		cmd     bson.D
	}{
		{
			name:    "ping",
			cmdName: "ping",
			cmd:     bson.D{{Key: "ping", Value: int32(1)}, {Key: "$db", Value: "admin"}},
		},
		{
			name:    "find_by_id",
			cmdName: "find",
			cmd:     bson.D{{Key: "find", Value: "tier1_bench"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: int32(42)}}}, {Key: "$db", Value: "app"}},
		},
		{
			name:    "update_inc_by_id",
			cmdName: "update",
			cmd: bson.D{
				{Key: "update", Value: "tier1_bench"},
				{Key: "updates", Value: bson.A{bson.D{
					{Key: "q", Value: bson.D{{Key: "_id", Value: int32(42)}}},
					{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "counter", Value: int64(1)}}}}},
				}}},
				{Key: "$db", Value: "app"},
			},
		},
		{
			name:    "update_extended_min_max_date",
			cmdName: "update",
			cmd: bson.D{
				{Key: "update", Value: "tier1_bench"},
				{Key: "updates", Value: bson.A{bson.D{
					{Key: "q", Value: bson.D{{Key: "_id", Value: int32(42)}}},
					{Key: "u", Value: bson.D{
						{Key: "$min", Value: bson.D{{Key: "low", Value: int64(10)}}},
						{Key: "$max", Value: bson.D{{Key: "high", Value: int64(100)}}},
						{Key: "$currentDate", Value: bson.D{{Key: "ts", Value: true}}},
					}},
				}}},
				{Key: "$db", Value: "app"},
			},
		},
		{
			name:    "find_and_modify_inc",
			cmdName: "findAndModify",
			cmd: bson.D{
				{Key: "findAndModify", Value: "tier1_bench"},
				{Key: "query", Value: bson.D{{Key: "_id", Value: int32(42)}}},
				{Key: "update", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "counter", Value: int64(1)}}}}},
				{Key: "new", Value: true},
				{Key: "$db", Value: "app"},
			},
		},
		{
			name:    "count_indexed",
			cmdName: "count",
			cmd:     bson.D{{Key: "count", Value: "tier1_bench"}, {Key: "query", Value: bson.D{{Key: "age", Value: int32(25)}}}, {Key: "$db", Value: "app"}},
		},
		{
			name:    "distinct_indexed",
			cmdName: "distinct",
			cmd:     bson.D{{Key: "distinct", Value: "tier1_bench"}, {Key: "key", Value: "age"}, {Key: "$db", Value: "app"}},
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			rawCmd := mustDocument(b, tc.cmd)
			msgBytes, err := wire.AppendMsgMessage(nil, 1, 0, 0, rawCmd)
			if err != nil {
				b.Fatalf("AppendMsgMessage: %v", err)
			}
			hdr, err := wire.ParseHeader(msgBytes[:wire.HeaderLen])
			if err != nil {
				b.Fatalf("ParseHeader: %v", err)
			}
			body := msgBytes[wire.HeaderLen:]
			dst := make([]byte, 0, 4096)

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				resp, _, err := server.handleMessageInto(context.Background(), dst[:0], hdr, body, 0)
				if err != nil {
					b.Fatal(err)
				}
				benchmarkTier1ReplySink = resp
			}
		})
	}

	b.Run("op_compressed_zstd_find_by_id", func(b *testing.B) {
		rawCmd := mustDocument(b, bson.D{{Key: "find", Value: "tier1_bench"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: int32(42)}}}, {Key: "$db", Value: "app"}})
		inner, err := wire.AppendMsgMessage(nil, 1, 0, 0, rawCmd)
		if err != nil {
			b.Fatalf("AppendMsgMessage: %v", err)
		}
		compBytes, err := wire.AppendCompressedMessage(nil, inner, wire.CompressorZstd)
		if err != nil {
			b.Fatalf("AppendCompressedMessage: %v", err)
		}
		hdr, err := wire.ParseHeader(compBytes[:wire.HeaderLen])
		if err != nil {
			b.Fatalf("ParseHeader: %v", err)
		}
		body := compBytes[wire.HeaderLen:]
		dst := make([]byte, 0, 4096)

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			resp, _, err := server.handleMessageInto(context.Background(), dst[:0], hdr, body, 0)
			if err != nil {
				b.Fatal(err)
			}
			benchmarkTier1ReplySink = resp
		}
	})

	b.Run("retryable_write_replay", func(b *testing.B) {
		lsid := bson.D{{Key: "id", Value: bson.Binary{Subtype: 0x04, Data: []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}}}}
		rawCmd := mustDocument(b, bson.D{
			{Key: "update", Value: "tier1_bench"},
			{Key: "updates", Value: bson.A{bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: int32(42)}}},
				{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "counter", Value: int64(1)}}}}},
			}}},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: int64(1)},
			{Key: "$db", Value: "app"},
		})
		msgBytes, err := wire.AppendMsgMessage(nil, 1, 0, 0, rawCmd)
		if err != nil {
			b.Fatalf("AppendMsgMessage: %v", err)
		}
		hdr, err := wire.ParseHeader(msgBytes[:wire.HeaderLen])
		if err != nil {
			b.Fatalf("ParseHeader: %v", err)
		}
		body := msgBytes[wire.HeaderLen:]
		dst := make([]byte, 0, 4096)
		// Prime the retry cache once.
		if _, _, err := server.handleMessageInto(context.Background(), dst[:0], hdr, body, 0); err != nil {
			b.Fatal(err)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			resp, _, err := server.handleMessageInto(context.Background(), dst[:0], hdr, body, 0)
			if err != nil {
				b.Fatal(err)
			}
			benchmarkTier1ReplySink = resp
		}
	})
}
