package mongogateway

import (
	"context"
	"testing"

	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

var benchmarkFindAndModifyItemSink mongoUpdateItem
var benchmarkFindAndModifyReplySink []byte

func BenchmarkFindAndModifyUpdateParse(b *testing.B) {
	command, err := marshalDocument(bson.D{{Key: "q", Value: bson.D{{Key: "_id", Value: "benchmark-user"}}}, {Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "count", Value: int32(1)}}}}}})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		item, err := parseMongoUpdateItem(0, wire.Document(command))
		if err != nil {
			b.Fatal(err)
		}
		benchmarkFindAndModifyItemSink = item
	}
}

func BenchmarkMongoGatewayFindAndModifyRemoveSort(b *testing.B) {
	server := newMongoCompatibilityMatrixServer(b)
	const queueSize = 500
	seedDocs := make(bson.A, queueSize)
	for i := 0; i < queueSize; i++ {
		seedDocs[i] = bson.D{
			{Key: "_id", Value: int32(i)},
			{Key: "priority", Value: int32(queueSize - i)},
		}
	}
	seedCmd := bson.D{
		{Key: "insert", Value: "queue"},
		{Key: "documents", Value: seedDocs},
		{Key: "$db", Value: "benchdb"},
	}
	rawCmd := mustDocument(b, bson.D{
		{Key: "findAndModify", Value: "queue"},
		{Key: "query", Value: bson.D{}},
		{Key: "sort", Value: bson.D{{Key: "priority", Value: int32(1)}}},
		{Key: "remove", Value: true},
		{Key: "$db", Value: "benchdb"},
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

	reseed := func() {
		assertOK(b, serveCommand(b, server, 1, seedCmd))
	}
	reseed()
	remaining := queueSize

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if remaining == 0 {
			b.StopTimer()
			reseed()
			remaining = queueSize
			b.StartTimer()
		}
		resp, _, err := server.handleMessageInto(context.Background(), dst[:0], hdr, body, 0)
		if err != nil {
			b.Fatal(err)
		}
		benchmarkFindAndModifyReplySink = resp
		remaining--
	}
}
