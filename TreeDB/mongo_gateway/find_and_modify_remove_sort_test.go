package mongogateway

import (
	"context"
	"net"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestFindAndModifyRemoveAndSort(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "jobs"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "j1"}, {Key: "priority", Value: int32(30)}, {Key: "status", Value: "queued"}},
			bson.D{{Key: "_id", Value: "j2"}, {Key: "priority", Value: int32(10)}, {Key: "status", Value: "queued"}},
			bson.D{{Key: "_id", Value: "j3"}, {Key: "priority", Value: int32(20)}, {Key: "status", Value: "queued"}},
		}},
		{Key: "$db", Value: "queuedb"},
	}))

	// 1. findAndModify with sort + update picks priority=10 (j2) first.
	upd := serveCommand(t, server, 2, bson.D{
		{Key: "findAndModify", Value: "jobs"},
		{Key: "query", Value: bson.D{{Key: "status", Value: "queued"}}},
		{Key: "sort", Value: bson.D{{Key: "priority", Value: int32(1)}}},
		{Key: "update", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: "running"}}}}},
		{Key: "new", Value: true},
		{Key: "$db", Value: "queuedb"},
	})
	assertOK(t, upd)
	valDoc, ok := upd.Lookup("value").DocumentOK()
	if !ok {
		t.Fatalf("expected document value, got %s", upd)
	}
	if id, _ := valDoc.Lookup("_id").StringValueOK(); id != "j2" {
		t.Fatalf("expected j2 (priority 10), got %q", id)
	}

	// 2. findAndModify with remove: true + sort picks priority=20 (j3) next and deletes it.
	rem := serveCommand(t, server, 3, bson.D{
		{Key: "findAndModify", Value: "jobs"},
		{Key: "query", Value: bson.D{{Key: "status", Value: "queued"}}},
		{Key: "sort", Value: bson.D{{Key: "priority", Value: int32(1)}}},
		{Key: "remove", Value: true},
		{Key: "fields", Value: bson.D{{Key: "priority", Value: int32(1)}}},
		{Key: "$db", Value: "queuedb"},
	})
	assertOK(t, rem)
	remDoc, ok := rem.Lookup("value").DocumentOK()
	if !ok {
		t.Fatalf("expected removed doc value, got %s", rem)
	}
	if id, _ := remDoc.Lookup("_id").StringValueOK(); id != "j3" {
		t.Fatalf("expected j3 (priority 20), got %q", id)
	}
	if !remDoc.Lookup("status").IsZero() {
		t.Fatalf("expected status projected out")
	}

	// Verify j3 is actually gone.
	check := serveCommand(t, server, 4, bson.D{{Key: "find", Value: "jobs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "j3"}}}, {Key: "$db", Value: "queuedb"}})
	if len(cursorFirstBatch(t, check)) != 0 {
		t.Fatalf("expected j3 to be deleted")
	}

	// 3. Invalid combinations reject.
	bad1 := serveCommand(t, server, 5, bson.D{
		{Key: "findAndModify", Value: "jobs"},
		{Key: "query", Value: bson.D{}},
		{Key: "remove", Value: true},
		{Key: "update", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "x", Value: int32(1)}}}}},
		{Key: "$db", Value: "queuedb"},
	})
	assertCommandError(t, bad1, "BadValue")
}

func TestOfficialDriverFindOneAndDeleteSorted(t *testing.T) {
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

	coll := client.Database("qdb").Collection("tasks")
	if _, err := coll.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "a"}, {Key: "p", Value: int32(5)}},
		bson.D{{Key: "_id", Value: "b"}, {Key: "p", Value: int32(1)}},
	}); err != nil {
		t.Fatalf("InsertMany: %v", err)
	}
	var popped bson.M
	err = coll.FindOneAndDelete(ctx, bson.D{}, options.FindOneAndDelete().SetSort(bson.D{{Key: "p", Value: int32(1)}})).Decode(&popped)
	if err != nil {
		t.Fatalf("FindOneAndDelete: %v", err)
	}
	if popped["_id"] != "b" {
		t.Fatalf("expected _id=b, got %v", popped["_id"])
	}
}

func TestFindAndModifyRemoveAtomicDriftAndConcurrentDelete(t *testing.T) {
	t.Run("PredicateDriftRetriesNextMatch", func(t *testing.T) {
		server := newMongoCompatibilityMatrixServer(t)
		assertOK(t, serveCommand(t, server, 1, bson.D{
			{Key: "insert", Value: "jobs"},
			{Key: "documents", Value: bson.A{
				bson.D{{Key: "_id", Value: "j1"}, {Key: "priority", Value: int32(1)}, {Key: "status", Value: "queued"}},
				bson.D{{Key: "_id", Value: "j2"}, {Key: "priority", Value: int32(2)}, {Key: "status", Value: "queued"}},
			}},
			{Key: "$db", Value: "driftdb"},
		}))

		mutatedOnce := false
		server.filterWriteSelectedHook = func() {
			if mutatedOnce {
				return
			}
			mutatedOnce = true
			// Concurrently mark j1 as claimed before DeleteDocumentIf executes.
			assertOK(t, serveCommand(t, server, 2, bson.D{
				{Key: "update", Value: "jobs"},
				{Key: "updates", Value: bson.A{bson.D{
					{Key: "q", Value: bson.D{{Key: "_id", Value: "j1"}}},
					{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: "claimed"}}}}},
				}}},
				{Key: "$db", Value: "driftdb"},
			}))
		}
		defer func() { server.filterWriteSelectedHook = nil }()

		rem := serveCommand(t, server, 3, bson.D{
			{Key: "findAndModify", Value: "jobs"},
			{Key: "query", Value: bson.D{{Key: "status", Value: "queued"}}},
			{Key: "sort", Value: bson.D{{Key: "priority", Value: int32(1)}}},
			{Key: "remove", Value: true},
			{Key: "$db", Value: "driftdb"},
		})
		assertOK(t, rem)
		valDoc, ok := rem.Lookup("value").DocumentOK()
		if !ok {
			t.Fatalf("expected document value, got %s", rem)
		}
		if id, _ := valDoc.Lookup("_id").StringValueOK(); id != "j2" {
			t.Fatalf("expected drift retry to remove j2, got %q", id)
		}
		// j1 must NOT have been deleted.
		j1 := serveCommand(t, server, 4, bson.D{{Key: "find", Value: "jobs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "j1"}}}, {Key: "$db", Value: "driftdb"}})
		if len(cursorFirstBatch(t, j1)) != 1 {
			t.Fatalf("expected drifted doc j1 to remain intact")
		}
	})

	t.Run("CapturesLivePreImage", func(t *testing.T) {
		server := newMongoCompatibilityMatrixServer(t)
		assertOK(t, serveCommand(t, server, 1, bson.D{
			{Key: "insert", Value: "jobs"},
			{Key: "documents", Value: bson.A{
				bson.D{{Key: "_id", Value: "j1"}, {Key: "status", Value: "queued"}, {Key: "payload", Value: "v1"}},
			}},
			{Key: "$db", Value: "livedb"},
		}))

		updatedOnce := false
		server.filterWriteSelectedHook = func() {
			if updatedOnce {
				return
			}
			updatedOnce = true
			assertOK(t, serveCommand(t, server, 2, bson.D{
				{Key: "update", Value: "jobs"},
				{Key: "updates", Value: bson.A{bson.D{
					{Key: "q", Value: bson.D{{Key: "_id", Value: "j1"}}},
					{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "payload", Value: "v2"}}}}},
				}}},
				{Key: "$db", Value: "livedb"},
			}))
		}
		defer func() { server.filterWriteSelectedHook = nil }()

		rem := serveCommand(t, server, 3, bson.D{
			{Key: "findAndModify", Value: "jobs"},
			{Key: "query", Value: bson.D{{Key: "status", Value: "queued"}}},
			{Key: "remove", Value: true},
			{Key: "$db", Value: "livedb"},
		})
		assertOK(t, rem)
		valDoc, ok := rem.Lookup("value").DocumentOK()
		if !ok {
			t.Fatalf("expected document value, got %s", rem)
		}
		if payload, _ := valDoc.Lookup("payload").StringValueOK(); payload != "v2" {
			t.Fatalf("expected live pre-image payload=v2, got %q", payload)
		}
	})

	t.Run("ConcurrentDeleteReturnsNotRemoved", func(t *testing.T) {
		server := newMongoCompatibilityMatrixServer(t)
		assertOK(t, serveCommand(t, server, 1, bson.D{
			{Key: "insert", Value: "jobs"},
			{Key: "documents", Value: bson.A{
				bson.D{{Key: "_id", Value: "j1"}, {Key: "status", Value: "queued"}},
			}},
			{Key: "$db", Value: "racedb"},
		}))

		deletedOnce := false
		server.filterWriteSelectedHook = func() {
			if deletedOnce {
				return
			}
			deletedOnce = true
			assertOK(t, serveCommand(t, server, 2, bson.D{
				{Key: "delete", Value: "jobs"},
				{Key: "deletes", Value: bson.A{bson.D{{Key: "q", Value: bson.D{{Key: "_id", Value: "j1"}}}, {Key: "limit", Value: int32(1)}}}},
				{Key: "$db", Value: "racedb"},
			}))
		}
		defer func() { server.filterWriteSelectedHook = nil }()

		rem := serveCommand(t, server, 3, bson.D{
			{Key: "findAndModify", Value: "jobs"},
			{Key: "query", Value: bson.D{{Key: "status", Value: "queued"}}},
			{Key: "remove", Value: true},
			{Key: "$db", Value: "racedb"},
		})
		assertOK(t, rem)
		leo, _ := rem.Lookup("lastErrorObject").DocumentOK()
		if n, _ := leo.Lookup("n").AsInt64OK(); n != 0 {
			t.Fatalf("expected n=0 when doc was concurrently deleted, got %d", n)
		}
		if rem.Lookup("value").Type != bson.TypeNull {
			t.Fatalf("expected value=null when doc was concurrently deleted, got %v", rem.Lookup("value").Type)
		}
	})
}
