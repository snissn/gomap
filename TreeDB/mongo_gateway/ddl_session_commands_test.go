package mongogateway

import (
	"context"
	"net"
	"testing"

	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestDropAndDropDatabaseCommands(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "a"}}}},
		{Key: "$db", Value: "dropdb"},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "other"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "b"}}}},
		{Key: "$db", Value: "dropdb"},
	}))

	dropResp := serveCommand(t, server, 3, bson.D{{Key: "drop", Value: "items"}, {Key: "$db", Value: "dropdb"}})
	assertOK(t, dropResp)
	if ns, _ := dropResp.Lookup("ns").StringValueOK(); ns != "dropdb.items" {
		t.Fatalf("unexpected drop ns=%q", ns)
	}

	// Second drop returns NamespaceNotFound (code 26).
	missing := serveCommand(t, server, 4, bson.D{{Key: "drop", Value: "items"}, {Key: "$db", Value: "dropdb"}})
	assertCommandError(t, missing, "NamespaceNotFound")

	// dropDatabase removes remaining collections in dropdb.
	dropDBResp := serveCommand(t, server, 5, bson.D{{Key: "dropDatabase", Value: int32(1)}, {Key: "$db", Value: "dropdb"}})
	assertOK(t, dropDBResp)
	if dropped, _ := dropDBResp.Lookup("dropped").StringValueOK(); dropped != "dropdb" {
		t.Fatalf("unexpected dropped db=%q", dropped)
	}
	missingOther := serveCommand(t, server, 6, bson.D{{Key: "drop", Value: "other"}, {Key: "$db", Value: "dropdb"}})
	assertCommandError(t, missingOther, "NamespaceNotFound")
}

func TestListCommandsAndSessionCommands(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	listResp := serveCommand(t, server, 1, bson.D{{Key: "listCommands", Value: int32(1)}, {Key: "$db", Value: "admin"}})
	assertOK(t, listResp)
	cmds, ok := listResp.Lookup("commands").DocumentOK()
	if !ok {
		t.Fatalf("expected commands document in listCommands response")
	}
	if _, err := cmds.LookupErr("drop"); err != nil {
		t.Fatalf("expected drop in listCommands: %v", err)
	}

	startResp := serveCommand(t, server, 2, bson.D{{Key: "startSession", Value: int32(1)}, {Key: "$db", Value: "admin"}})
	assertOK(t, startResp)
	idDoc, ok := startResp.Lookup("id").DocumentOK()
	if !ok {
		t.Fatalf("expected id document in startSession response")
	}

	refreshResp := serveCommand(t, server, 3, bson.D{
		{Key: "refreshSessions", Value: bson.A{idDoc}},
		{Key: "$db", Value: "admin"},
	})
	assertOK(t, refreshResp)
}

func TestOpCompressedOfficialDriverZstdAndSnappy(t *testing.T) {
	standalone, err := OpenStandaloneServer(StandaloneOptions{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenStandaloneServer: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = standalone.Close()
		t.Fatalf("net.Listen: %v", err)
	}
	serveCtx, cancelServe := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() { serveDone <- standalone.Serve(serveCtx, ln) }()
	defer func() {
		cancelServe()
		_ = ln.Close()
		_ = standalone.Close()
		<-serveDone
	}()
	addr := ln.Addr().String()

	for _, compressor := range []string{"zstd", "snappy", "zlib"} {
		t.Run(compressor, func(t *testing.T) {
			ctx := context.Background()
			client, err := mongo.Connect(options.Client().
				ApplyURI("mongodb://" + addr + "/?directConnection=true").
				SetCompressors([]string{compressor}))
			if err != nil {
				t.Fatalf("mongo.Connect(%s): %v", compressor, err)
			}
			defer func() { _ = client.Disconnect(ctx) }()

			coll := client.Database("compdb_" + compressor).Collection("docs")
			if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "k1"}, {Key: "msg", Value: "hello compressed world"}}); err != nil {
				t.Fatalf("InsertOne(%s): %v", compressor, err)
			}
			var got bson.M
			if err := coll.FindOne(ctx, bson.D{{Key: "_id", Value: "k1"}}).Decode(&got); err != nil {
				t.Fatalf("FindOne(%s): %v", compressor, err)
			}
			if got["msg"] != "hello compressed world" {
				t.Fatalf("unexpected doc: %v", got)
			}
			if err := coll.Drop(ctx); err != nil {
				t.Fatalf("Drop(%s): %v", compressor, err)
			}
		})
	}
}

func TestOpCompressedWireRoundTrip(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	pingDoc := mustDocument(t, bson.D{{Key: "ping", Value: int32(1)}, {Key: "$db", Value: "admin"}})
	inner, err := wire.AppendMsgMessage(nil, 11, 0, 0, pingDoc)
	if err != nil {
		t.Fatalf("AppendMsgMessage: %v", err)
	}
	compReq, err := wire.AppendCompressedMessage(nil, inner, wire.CompressorZstd)
	if err != nil {
		t.Fatalf("AppendCompressedMessage: %v", err)
	}
	h, err := wire.ParseHeader(compReq[:wire.HeaderLen])
	if err != nil {
		t.Fatalf("ParseHeader: %v", err)
	}
	reply, _, err := server.handleMessageInto(context.Background(), nil, h, compReq[wire.HeaderLen:], 0)
	if err != nil {
		t.Fatalf("handleMessageInto(OP_COMPRESSED): %v", err)
	}
	rh, err := wire.ParseHeader(reply[:wire.HeaderLen])
	if err != nil {
		t.Fatalf("ParseHeader(reply): %v", err)
	}
	if rh.OpCode != wire.OpCompressed {
		t.Fatalf("expected OP_COMPRESSED reply, got opcode %d", rh.OpCode)
	}
	uncomp, err := wire.ParseCompressedInto(reply[wire.HeaderLen:], nil, wire.DefaultMaxMessageLength)
	if err != nil {
		t.Fatalf("ParseCompressedInto(reply): %v", err)
	}
	if uncomp.OriginalOpCode != wire.OpMsg || uncomp.CompressorID != wire.CompressorZstd {
		t.Fatalf("unexpected reply wrapper: %+v", uncomp)
	}
}
