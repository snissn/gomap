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
