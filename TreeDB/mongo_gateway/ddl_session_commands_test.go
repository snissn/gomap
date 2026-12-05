package mongogateway

import (
	"context"
	"net"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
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
	if _, err := cmds.LookupErr("renameCollection"); err != nil {
		t.Fatalf("expected renameCollection in listCommands: %v", err)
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

func TestRenameCollectionCommand(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	// Seed source collection with a secondary index.
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "src"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "u1"}, {Key: "city", Value: "LA"}},
			bson.D{{Key: "_id", Value: "u2"}, {Key: "city", Value: "SF"}},
		}},
		{Key: "$db", Value: "rendb"},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "createIndexes", Value: "src"},
		{Key: "indexes", Value: bson.A{
			bson.D{{Key: "key", Value: bson.D{{Key: "city", Value: int32(1)}}}, {Key: "name", Value: "city_1"}},
		}},
		{Key: "$db", Value: "rendb"},
	}))

	// Open a cursor on source before rename to verify cursor invalidation.
	findBefore := serveCommand(t, server, 3, bson.D{
		{Key: "find", Value: "src"},
		{Key: "batchSize", Value: int32(1)},
		{Key: "$db", Value: "rendb"},
	})
	assertOK(t, findBefore)
	srcCursorID := cursorIDFromResponse(t, findBefore)
	if srcCursorID == 0 {
		t.Fatalf("expected open cursorID on rendb.src")
	}

	// Same-DB rename succeeds and preserves data + secondary index.
	assertOK(t, serveCommand(t, server, 4, bson.D{
		{Key: "renameCollection", Value: "rendb.src"},
		{Key: "to", Value: "rendb.dst"},
		{Key: "$db", Value: "admin"},
	}))

	// Open cursor on old namespace is invalidated.
	staleGetMore := serveCommand(t, server, 5, bson.D{
		{Key: "getMore", Value: srcCursorID},
		{Key: "collection", Value: "src"},
		{Key: "$db", Value: "rendb"},
	})
	assertCommandError(t, staleGetMore, "CursorNotFound")

	// Source is gone; target has both documents and the city_1 index.
	srcFind := serveCommand(t, server, 6, bson.D{{Key: "find", Value: "src"}, {Key: "$db", Value: "rendb"}})
	assertOK(t, srcFind)
	if got := len(cursorFirstBatch(t, srcFind)); got != 0 {
		t.Fatalf("expected 0 docs in old namespace rendb.src, got %d", got)
	}
	dstFind := serveCommand(t, server, 7, bson.D{
		{Key: "find", Value: "dst"},
		{Key: "filter", Value: bson.D{{Key: "city", Value: "LA"}}},
		{Key: "$db", Value: "rendb"},
	})
	assertOK(t, dstFind)
	if got := len(cursorFirstBatch(t, dstFind)); got != 1 {
		t.Fatalf("expected 1 doc matching city=LA in rendb.dst, got %d", got)
	}
	listIdx := serveCommand(t, server, 8, bson.D{{Key: "listIndexes", Value: "dst"}, {Key: "$db", Value: "rendb"}})
	assertOK(t, listIdx)
	foundCityIdx := false
	for _, raw := range cursorFirstBatch(t, listIdx) {
		if name, _ := raw.Lookup("name").StringValueOK(); name == "city_1" {
			foundCityIdx = true
		}
	}
	if !foundCityIdx {
		t.Fatalf("expected city_1 index to be preserved after renameCollection")
	}

	// Target conflict with dropTarget=false (default) returns NamespaceExists (code 48).
	assertOK(t, serveCommand(t, server, 9, bson.D{
		{Key: "insert", Value: "other"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "o1"}}}},
		{Key: "$db", Value: "rendb"},
	}))
	existsResp := serveCommand(t, server, 10, bson.D{
		{Key: "renameCollection", Value: "rendb.other"},
		{Key: "to", Value: "rendb.dst"},
		{Key: "$db", Value: "admin"},
	})
	assertCommandErrorCode(t, existsResp, commandCodeNamespaceExists, "NamespaceExists")

	// Target replacement with dropTarget=true succeeds across databases.
	assertOK(t, serveCommand(t, server, 11, bson.D{
		{Key: "renameCollection", Value: "rendb.other"},
		{Key: "to", Value: "rendb.dst"},
		{Key: "dropTarget", Value: true},
		{Key: "$db", Value: "admin"},
	}))
	replacedFind := serveCommand(t, server, 12, bson.D{{Key: "find", Value: "dst"}, {Key: "$db", Value: "rendb"}})
	assertOK(t, replacedFind)
	batch := cursorFirstBatch(t, replacedFind)
	if len(batch) != 1 {
		t.Fatalf("expected 1 doc after dropTarget=true replace, got %d", len(batch))
	}
	if id, _ := batch[0].Lookup("_id").StringValueOK(); id != "o1" {
		t.Fatalf("expected _id=o1 after replace, got %q", id)
	}

	// Cross-DB rename works cleanly.
	assertOK(t, serveCommand(t, server, 13, bson.D{
		{Key: "renameCollection", Value: "rendb.dst"},
		{Key: "to", Value: "otherdb.moved"},
		{Key: "$db", Value: "admin"},
	}))
	crossFind := serveCommand(t, server, 14, bson.D{{Key: "find", Value: "moved"}, {Key: "$db", Value: "otherdb"}})
	assertOK(t, crossFind)
	if len(cursorFirstBatch(t, crossFind)) != 1 {
		t.Fatalf("expected 1 doc in otherdb.moved after cross-DB rename")
	}

	// Missing source returns NamespaceNotFound (code 26).
	missingResp := serveCommand(t, server, 15, bson.D{
		{Key: "renameCollection", Value: "rendb.does_not_exist"},
		{Key: "to", Value: "rendb.target"},
		{Key: "$db", Value: "admin"},
	})
	assertCommandErrorCode(t, missingResp, commandCodeNamespaceNotFound, "NamespaceNotFound")

	// Validation error cases.
	assertCommandError(t, serveCommand(t, server, 16, bson.D{
		{Key: "renameCollection", Value: "otherdb.moved"},
		{Key: "to", Value: "otherdb.moved2"},
		{Key: "$db", Value: "otherdb"},
	}), "BadValue")
	assertCommandErrorCode(t, serveCommand(t, server, 17, bson.D{
		{Key: "renameCollection", Value: "otherdb.moved"},
		{Key: "to", Value: "otherdb.moved"},
		{Key: "$db", Value: "admin"},
	}), commandCodeIllegalOperation, "IllegalOperation")
	assertCommandErrorCode(t, serveCommand(t, server, 18, bson.D{
		{Key: "renameCollection", Value: "nodot"},
		{Key: "to", Value: "otherdb.x"},
		{Key: "$db", Value: "admin"},
	}), commandCodeInvalidNamespace, "InvalidNamespace")
	assertCommandErrorCode(t, serveCommand(t, server, 19, bson.D{
		{Key: "renameCollection", Value: "otherdb.moved"},
		{Key: "to", Value: "otherdb.system.views"},
		{Key: "$db", Value: "admin"},
	}), commandCodeInvalidNamespace, "InvalidNamespace")
	assertCommandError(t, serveCommand(t, server, 20, bson.D{
		{Key: "renameCollection", Value: "otherdb.moved"},
		{Key: "to", Value: "otherdb.moved2"},
		{Key: "dropTarget", Value: "yes"},
		{Key: "$db", Value: "admin"},
	}), "FailedToParse")
	assertCommandError(t, serveCommand(t, server, 21, bson.D{
		{Key: "renameCollection", Value: "otherdb.moved"},
		{Key: "to", Value: "otherdb.moved2"},
		{Key: "unknownOption", Value: true},
		{Key: "$db", Value: "admin"},
	}), "BadValue")

	// WriteConcern admission is respected.
	assertCommandError(t, serveCommand(t, server, 22, bson.D{
		{Key: "renameCollection", Value: "otherdb.moved"},
		{Key: "to", Value: "otherdb.moved_wc"},
		{Key: "writeConcern", Value: bson.D{{Key: "w", Value: "majority"}}},
		{Key: "$db", Value: "admin"},
	}), "WriteConcernFailed")
	beforeStats := server.StandaloneWriteConcernStats()
	assertOK(t, serveCommand(t, server, 23, bson.D{
		{Key: "renameCollection", Value: "otherdb.moved"},
		{Key: "to", Value: "otherdb.moved_wc"},
		{Key: "writeConcern", Value: bson.D{{Key: "w", Value: int32(1)}, {Key: "j", Value: true}}},
		{Key: "$db", Value: "admin"},
	}))
	afterStats := server.StandaloneWriteConcernStats()
	if afterStats.JournalAcknowledgements <= beforeStats.JournalAcknowledgements {
		t.Fatalf("expected journal acknowledgement for renameCollection with j:true")
	}

	// Collections with vector indexes fail closed with CommandNotSupported (code 115).
	vecMeta := &collections.CollectionMeta{
		Name: "vecdb.docs",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
		VectorIndexes: []collections.VectorIndexDefinition{{
			Name:       "emb_vec",
			Field:      "emb",
			Dimensions: 2,
			Metric:     collections.VectorMetricCosine,
		}},
	}
	if _, err := server.Collections.CreateCollection(vecMeta); err != nil {
		t.Fatalf("CreateCollection(vector): %v", err)
	}
	unsupportedResp := serveCommand(t, server, 24, bson.D{
		{Key: "renameCollection", Value: "vecdb.docs"},
		{Key: "to", Value: "vecdb.docs_renamed"},
		{Key: "$db", Value: "admin"},
	})
	assertCommandErrorCode(t, unsupportedResp, commandCodeCommandNotSupported, "CommandNotSupported")
}

func TestRenameCollectionOfficialGoDriver(t *testing.T) {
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

	ctx := context.Background()
	client, err := mongo.Connect(options.Client().ApplyURI("mongodb://" + ln.Addr().String() + "/?directConnection=true"))
	if err != nil {
		t.Fatalf("mongo.Connect: %v", err)
	}
	defer func() { _ = client.Disconnect(ctx) }()

	src := client.Database("driverren").Collection("old_items")
	if _, err := src.InsertOne(ctx, bson.D{{Key: "_id", Value: "k1"}, {Key: "v", Value: int32(42)}}); err != nil {
		t.Fatalf("InsertOne: %v", err)
	}
	if err := client.Database("admin").RunCommand(ctx, bson.D{
		{Key: "renameCollection", Value: "driverren.old_items"},
		{Key: "to", Value: "driverren.new_items"},
	}).Err(); err != nil {
		t.Fatalf("RunCommand(renameCollection): %v", err)
	}
	var doc bson.M
	if err := client.Database("driverren").Collection("new_items").FindOne(ctx, bson.D{{Key: "_id", Value: "k1"}}).Decode(&doc); err != nil {
		t.Fatalf("FindOne after rename: %v", err)
	}
	if doc["v"] != int32(42) {
		t.Fatalf("unexpected renamed doc: %v", doc)
	}
}

func TestRenameCollectionPreservesCursorsOnRejectedRename(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "src"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "s1"}},
			bson.D{{Key: "_id", Value: "s2"}},
		}},
		{Key: "$db", Value: "curpres"},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "dst"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "d1"}},
			bson.D{{Key: "_id", Value: "d2"}},
		}},
		{Key: "$db", Value: "curpres"},
	}))

	srcFind := serveCommand(t, server, 3, bson.D{{Key: "find", Value: "src"}, {Key: "batchSize", Value: int32(1)}, {Key: "$db", Value: "curpres"}})
	assertOK(t, srcFind)
	srcCursorID := cursorIDFromResponse(t, srcFind)
	dstFind := serveCommand(t, server, 4, bson.D{{Key: "find", Value: "dst"}, {Key: "batchSize", Value: int32(1)}, {Key: "$db", Value: "curpres"}})
	assertOK(t, dstFind)
	dstCursorID := cursorIDFromResponse(t, dstFind)

	// Rejected rename (target exists, dropTarget=false) must NOT invalidate ordinary cursors.
	assertCommandErrorCode(t, serveCommand(t, server, 5, bson.D{
		{Key: "renameCollection", Value: "curpres.src"},
		{Key: "to", Value: "curpres.dst"},
		{Key: "$db", Value: "admin"},
	}), commandCodeNamespaceExists, "NamespaceExists")

	// Rejected rename (missing source) must NOT invalidate ordinary cursors on target.
	assertCommandErrorCode(t, serveCommand(t, server, 6, bson.D{
		{Key: "renameCollection", Value: "curpres.missing"},
		{Key: "to", Value: "curpres.dst"},
		{Key: "$db", Value: "admin"},
	}), commandCodeNamespaceNotFound, "NamespaceNotFound")

	// Both ordinary cursors must still advance cleanly via getMore.
	srcMore := serveCommand(t, server, 7, bson.D{{Key: "getMore", Value: srcCursorID}, {Key: "collection", Value: "src"}, {Key: "$db", Value: "curpres"}})
	assertOK(t, srcMore)
	dstMore := serveCommand(t, server, 8, bson.D{{Key: "getMore", Value: dstCursorID}, {Key: "collection", Value: "dst"}, {Key: "$db", Value: "curpres"}})
	assertOK(t, dstMore)
}

func TestRenameCollectionChangeStreamInvalidation(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "src"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "s1"}}}},
		{Key: "$db", Value: "csren"},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "dst"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "d1"}}}},
		{Key: "$db", Value: "csren"},
	}))

	// Open collection-level change streams on both src and dst.
	srcWatch := serveCommand(t, server, 3, bson.D{
		{Key: "aggregate", Value: "src"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "csren"},
	})
	assertOK(t, srcWatch)
	srcCSID := cursorIDFromResponse(t, srcWatch)

	dstWatch := serveCommand(t, server, 4, bson.D{
		{Key: "aggregate", Value: "dst"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "csren"},
	})
	assertOK(t, dstWatch)
	dstCSID := cursorIDFromResponse(t, dstWatch)

	// Rename src -> dst with dropTarget=true.
	assertOK(t, serveCommand(t, server, 5, bson.D{
		{Key: "renameCollection", Value: "csren.src"},
		{Key: "to", Value: "csren.dst"},
		{Key: "dropTarget", Value: true},
		{Key: "$db", Value: "admin"},
	}))

	// Source change stream must emit rename (with to:{db,coll}) + invalidate and close (cursor.id == 0).
	srcMore := serveCommand(t, server, 6, bson.D{
		{Key: "getMore", Value: srcCSID},
		{Key: "collection", Value: "src"},
		{Key: "maxTimeMS", Value: int32(100)},
		{Key: "$db", Value: "csren"},
	})
	assertOK(t, srcMore)
	if cursorIDFromResponse(t, srcMore) != 0 {
		t.Fatalf("expected invalidated source change stream cursor to close (id=0)")
	}
	srcCur, _ := srcMore.Lookup("cursor").DocumentOK()
	srcBatchArr, _ := srcCur.Lookup("nextBatch").ArrayOK()
	srcVals, _ := srcBatchArr.Values()
	if len(srcVals) != 2 {
		t.Fatalf("expected 2 events (rename + invalidate) on src, got %d", len(srcVals))
	}
	ev0, _ := srcVals[0].DocumentOK()
	ev1, _ := srcVals[1].DocumentOK()
	if op0, _ := ev0.Lookup("operationType").StringValueOK(); op0 != "rename" {
		t.Fatalf("src ev0 operationType=%q want rename", op0)
	}
	toDoc, ok := ev0.Lookup("to").DocumentOK()
	if !ok {
		t.Fatalf("rename event missing to document: %s", ev0)
	}
	if toDB, _ := toDoc.Lookup("db").StringValueOK(); toDB != "csren" {
		t.Fatalf("rename event to.db=%q want csren", toDB)
	}
	if toColl, _ := toDoc.Lookup("coll").StringValueOK(); toColl != "dst" {
		t.Fatalf("rename event to.coll=%q want dst", toColl)
	}
	if op1, _ := ev1.Lookup("operationType").StringValueOK(); op1 != "invalidate" {
		t.Fatalf("src ev1 operationType=%q want invalidate", op1)
	}

	// Overwritten destination change stream must emit drop + invalidate and close (cursor.id == 0).
	dstMore := serveCommand(t, server, 7, bson.D{
		{Key: "getMore", Value: dstCSID},
		{Key: "collection", Value: "dst"},
		{Key: "maxTimeMS", Value: int32(100)},
		{Key: "$db", Value: "csren"},
	})
	assertOK(t, dstMore)
	if cursorIDFromResponse(t, dstMore) != 0 {
		t.Fatalf("expected invalidated destination change stream cursor to close (id=0)")
	}
	dstCur, _ := dstMore.Lookup("cursor").DocumentOK()
	dstBatchArr, _ := dstCur.Lookup("nextBatch").ArrayOK()
	dstVals, _ := dstBatchArr.Values()
	if len(dstVals) != 2 {
		t.Fatalf("expected 2 events (drop + invalidate) on dst, got %d", len(dstVals))
	}
	dev0, _ := dstVals[0].DocumentOK()
	dev1, _ := dstVals[1].DocumentOK()
	if op0, _ := dev0.Lookup("operationType").StringValueOK(); op0 != "drop" {
		t.Fatalf("dst ev0 operationType=%q want drop", op0)
	}
	if op1, _ := dev1.Lookup("operationType").StringValueOK(); op1 != "invalidate" {
		t.Fatalf("dst ev1 operationType=%q want invalidate", op1)
	}
}
