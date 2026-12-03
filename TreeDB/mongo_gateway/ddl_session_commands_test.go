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

	// Dropping a collection must invalidate open cursors on that namespace.
	assertOK(t, serveCommand(t, server, 7, bson.D{
		{Key: "insert", Value: "curtest"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "c1"}},
			bson.D{{Key: "_id", Value: "c2"}},
		}},
		{Key: "$db", Value: "dropdb"},
	}))
	findResp := serveCommand(t, server, 8, bson.D{
		{Key: "find", Value: "curtest"},
		{Key: "batchSize", Value: int32(1)},
		{Key: "$db", Value: "dropdb"},
	})
	assertOK(t, findResp)
	cursorID := cursorIDFromResponse(t, findResp)
	if cursorID == 0 {
		t.Fatalf("expected open cursorID for batchSize=1 find")
	}
	assertOK(t, serveCommand(t, server, 9, bson.D{{Key: "drop", Value: "curtest"}, {Key: "$db", Value: "dropdb"}}))
	getMore := serveCommand(t, server, 10, bson.D{
		{Key: "getMore", Value: cursorID},
		{Key: "collection", Value: "curtest"},
		{Key: "$db", Value: "dropdb"},
	})
	assertCommandError(t, getMore, "CursorNotFound")
}

func TestDropAndDropDatabaseWriteConcern(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "wc_items"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "a"}}}},
		{Key: "$db", Value: "wcdb"},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "wc_other"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "b"}}}},
		{Key: "$db", Value: "wcdb"},
	}))

	// Unsupported writeConcern must fail closed BEFORE dropping.
	badDrop := serveCommand(t, server, 3, bson.D{
		{Key: "drop", Value: "wc_items"},
		{Key: "writeConcern", Value: bson.D{{Key: "w", Value: "majority"}}},
		{Key: "$db", Value: "wcdb"},
	})
	assertCommandError(t, badDrop, "WriteConcernFailed")

	badDropDB := serveCommand(t, server, 4, bson.D{
		{Key: "dropDatabase", Value: int32(1)},
		{Key: "writeConcern", Value: bson.D{{Key: "j", Value: "notabool"}}},
		{Key: "$db", Value: "wcdb"},
	})
	assertCommandError(t, badDropDB, "FailedToParse")

	// Collection must still exist after rejected writeConcern drops.
	stillThere := serveCommand(t, server, 5, bson.D{
		{Key: "find", Value: "wc_items"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "a"}}},
		{Key: "$db", Value: "wcdb"},
	})
	if len(cursorFirstBatch(t, stillThere)) != 1 {
		t.Fatalf("expected wc_items document to remain after rejected writeConcern drop")
	}

	// Valid {w: 1, j: true} must execute and record journal sync acknowledgements.
	beforeStats := server.StandaloneWriteConcernStats()
	assertOK(t, serveCommand(t, server, 6, bson.D{
		{Key: "drop", Value: "wc_items"},
		{Key: "writeConcern", Value: bson.D{{Key: "w", Value: int32(1)}, {Key: "j", Value: true}}},
		{Key: "$db", Value: "wcdb"},
	}))
	assertOK(t, serveCommand(t, server, 7, bson.D{
		{Key: "dropDatabase", Value: int32(1)},
		{Key: "writeConcern", Value: bson.D{{Key: "w", Value: int32(1)}, {Key: "j", Value: true}}},
		{Key: "$db", Value: "wcdb"},
	}))
	afterStats := server.StandaloneWriteConcernStats()
	if afterStats.JournalAcknowledgements < beforeStats.JournalAcknowledgements+2 {
		t.Fatalf("expected >=2 journal acknowledgements for drop + dropDatabase, got before=%d after=%d",
			beforeStats.JournalAcknowledgements, afterStats.JournalAcknowledgements)
	}
	if afterStats.SyncAttempts < beforeStats.SyncAttempts+2 {
		t.Fatalf("expected >=2 sync attempts for drop + dropDatabase, got before=%d after=%d",
			beforeStats.SyncAttempts, afterStats.SyncAttempts)
	}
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
