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

func TestFindAndModifyRemoveSortFastPathSemantics(t *testing.T) {
	t.Run("AscDescAndTieBreak", func(t *testing.T) {
		server := newMongoCompatibilityMatrixServer(t)
		assertOK(t, serveCommand(t, server, 1, bson.D{
			{Key: "insert", Value: "q"},
			{Key: "documents", Value: bson.A{
				bson.D{{Key: "_id", Value: int32(4)}, {Key: "priority", Value: int32(20)}},
				bson.D{{Key: "_id", Value: int32(2)}, {Key: "priority", Value: int32(10)}},
				bson.D{{Key: "_id", Value: int32(1)}, {Key: "priority", Value: int32(10)}},
				bson.D{{Key: "_id", Value: int32(3)}, {Key: "priority", Value: int32(30)}},
			}},
			{Key: "$db", Value: "sortdb"},
		}))

		// Asc: priority=10 ties break by _id asc -> 1, then 2.
		for _, wantID := range []int32{1, 2} {
			rem := serveCommand(t, server, 10, bson.D{
				{Key: "findAndModify", Value: "q"},
				{Key: "query", Value: bson.D{}},
				{Key: "sort", Value: bson.D{{Key: "priority", Value: int32(1)}}},
				{Key: "remove", Value: true},
				{Key: "$db", Value: "sortdb"},
			})
			assertOK(t, rem)
			valDoc, ok := rem.Lookup("value").DocumentOK()
			if !ok {
				t.Fatalf("expected doc value, got %s", rem)
			}
			if got, _ := valDoc.Lookup("_id").Int32OK(); got != wantID {
				t.Fatalf("asc pop _id=%d want %d", got, wantID)
			}
		}

		// Desc: remaining are _id=4 (priority 20) and _id=3 (priority 30) -> 3, then 4.
		for _, wantID := range []int32{3, 4} {
			rem := serveCommand(t, server, 11, bson.D{
				{Key: "findAndModify", Value: "q"},
				{Key: "query", Value: bson.D{}},
				{Key: "sort", Value: bson.D{{Key: "priority", Value: int32(-1)}}},
				{Key: "remove", Value: true},
				{Key: "$db", Value: "sortdb"},
			})
			assertOK(t, rem)
			valDoc, ok := rem.Lookup("value").DocumentOK()
			if !ok {
				t.Fatalf("expected doc value, got %s", rem)
			}
			if got, _ := valDoc.Lookup("_id").Int32OK(); got != wantID {
				t.Fatalf("desc pop _id=%d want %d", got, wantID)
			}
		}

		// Now empty: returns n=0, value=null.
		empty := serveCommand(t, server, 12, bson.D{
			{Key: "findAndModify", Value: "q"},
			{Key: "query", Value: bson.D{}},
			{Key: "sort", Value: bson.D{{Key: "priority", Value: int32(1)}}},
			{Key: "remove", Value: true},
			{Key: "$db", Value: "sortdb"},
		})
		assertOK(t, empty)
		leo, _ := empty.Lookup("lastErrorObject").DocumentOK()
		if n, _ := leo.Lookup("n").Int32OK(); n != 0 {
			t.Fatalf("empty n=%d want 0", n)
		}
		if empty.Lookup("value").Type != bson.TypeNull {
			t.Fatalf("empty value type=%v want null", empty.Lookup("value").Type)
		}
	})

	t.Run("MissingSortField", func(t *testing.T) {
		server := newMongoCompatibilityMatrixServer(t)
		assertOK(t, serveCommand(t, server, 1, bson.D{
			{Key: "insert", Value: "miss"},
			{Key: "documents", Value: bson.A{
				bson.D{{Key: "_id", Value: "has_num"}, {Key: "priority", Value: int32(-100)}},
				bson.D{{Key: "_id", Value: "missing_b"}},
				bson.D{{Key: "_id", Value: "missing_a"}},
			}},
			{Key: "$db", Value: "sortdb"},
		}))
		// Null/missing sorts before numbers in ascending order, ties break by _id asc.
		for _, want := range []string{"missing_a", "missing_b", "has_num"} {
			rem := serveCommand(t, server, 2, bson.D{
				{Key: "findAndModify", Value: "miss"},
				{Key: "query", Value: bson.D{}},
				{Key: "sort", Value: bson.D{{Key: "priority", Value: int32(1)}}},
				{Key: "remove", Value: true},
				{Key: "$db", Value: "sortdb"},
			})
			assertOK(t, rem)
			valDoc, _ := rem.Lookup("value").DocumentOK()
			if got, _ := valDoc.Lookup("_id").StringValueOK(); got != want {
				t.Fatalf("missing sort pop _id=%q want %q", got, want)
			}
		}
	})

	t.Run("MixedNumericTypes", func(t *testing.T) {
		server := newMongoCompatibilityMatrixServer(t)
		assertOK(t, serveCommand(t, server, 1, bson.D{
			{Key: "insert", Value: "nums"},
			{Key: "documents", Value: bson.A{
				bson.D{{Key: "_id", Value: "i64_hi"}, {Key: "p", Value: int64((1 << 53) + 2)}},
				bson.D{{Key: "_id", Value: "dbl_5_5"}, {Key: "p", Value: float64(5.5)}},
				bson.D{{Key: "_id", Value: "i32_5"}, {Key: "p", Value: int32(5)}},
				bson.D{{Key: "_id", Value: "dbl_4_5"}, {Key: "p", Value: float64(4.5)}},
				bson.D{{Key: "_id", Value: "i64_5"}, {Key: "p", Value: int64(5)}},
				bson.D{{Key: "_id", Value: "dbl_hi"}, {Key: "p", Value: float64(1 << 53)}},
			}},
			{Key: "$db", Value: "sortdb"},
		}))
		// Expected order: 4.5, 5 (i32_5 vs i64_5 -> "i32_5" < "i64_5"), 5.5, 2^53 (double), 2^53+2 (int64)
		wantOrder := []string{"dbl_4_5", "i32_5", "i64_5", "dbl_5_5", "dbl_hi", "i64_hi"}
		for _, want := range wantOrder {
			rem := serveCommand(t, server, 2, bson.D{
				{Key: "findAndModify", Value: "nums"},
				{Key: "query", Value: bson.D{}},
				{Key: "sort", Value: bson.D{{Key: "p", Value: int32(1)}}},
				{Key: "remove", Value: true},
				{Key: "$db", Value: "sortdb"},
			})
			assertOK(t, rem)
			valDoc, _ := rem.Lookup("value").DocumentOK()
			if got, _ := valDoc.Lookup("_id").StringValueOK(); got != want {
				t.Fatalf("mixed numeric pop _id=%q want %q", got, want)
			}
		}
	})

	t.Run("StringSortAndMixedTypes", func(t *testing.T) {
		server := newMongoCompatibilityMatrixServer(t)
		assertOK(t, serveCommand(t, server, 1, bson.D{
			{Key: "insert", Value: "strs"},
			{Key: "documents", Value: bson.A{
				bson.D{{Key: "_id", Value: "s3"}, {Key: "k", Value: "charlie"}},
				bson.D{{Key: "_id", Value: "s2"}, {Key: "k", Value: "bravo"}},
				bson.D{{Key: "_id", Value: "s1"}, {Key: "k", Value: "alpha"}},
				bson.D{{Key: "_id", Value: "n1"}, {Key: "k", Value: int32(99)}},
			}},
			{Key: "$db", Value: "sortdb"},
		}))
		// Numbers sort before strings in BSON type order.
		for _, want := range []string{"n1", "s1", "s2", "s3"} {
			rem := serveCommand(t, server, 2, bson.D{
				{Key: "findAndModify", Value: "strs"},
				{Key: "query", Value: bson.D{}},
				{Key: "sort", Value: bson.D{{Key: "k", Value: int32(1)}}},
				{Key: "remove", Value: true},
				{Key: "$db", Value: "sortdb"},
			})
			assertOK(t, rem)
			valDoc, _ := rem.Lookup("value").DocumentOK()
			if got, _ := valDoc.Lookup("_id").StringValueOK(); got != want {
				t.Fatalf("string/mixed pop _id=%q want %q", got, want)
			}
		}
	})

	t.Run("NonEmptyFilterAndProjectionAndMissingCollection", func(t *testing.T) {
		server := newMongoCompatibilityMatrixServer(t)
		// Missing collection returns n=0, value=null.
		missing := serveCommand(t, server, 1, bson.D{
			{Key: "findAndModify", Value: "no_such_col"},
			{Key: "query", Value: bson.D{}},
			{Key: "sort", Value: bson.D{{Key: "priority", Value: int32(1)}}},
			{Key: "remove", Value: true},
			{Key: "$db", Value: "sortdb"},
		})
		assertOK(t, missing)
		leo, _ := missing.Lookup("lastErrorObject").DocumentOK()
		if n, _ := leo.Lookup("n").Int32OK(); n != 0 {
			t.Fatalf("missing col n=%d want 0", n)
		}
		if missing.Lookup("value").Type != bson.TypeNull {
			t.Fatalf("missing col value type=%v want null", missing.Lookup("value").Type)
		}

		assertOK(t, serveCommand(t, server, 2, bson.D{
			{Key: "insert", Value: "filt"},
			{Key: "documents", Value: bson.A{
				bson.D{{Key: "_id", Value: "a"}, {Key: "status", Value: "done"}, {Key: "priority", Value: int32(1)}, {Key: "secret", Value: "x"}},
				bson.D{{Key: "_id", Value: "b"}, {Key: "status", Value: "queued"}, {Key: "priority", Value: int32(20)}, {Key: "secret", Value: "y"}},
				bson.D{{Key: "_id", Value: "c"}, {Key: "status", Value: "queued"}, {Key: "priority", Value: int32(10)}, {Key: "secret", Value: "z"}},
			}},
			{Key: "$db", Value: "sortdb"},
		}))
		rem := serveCommand(t, server, 3, bson.D{
			{Key: "findAndModify", Value: "filt"},
			{Key: "query", Value: bson.D{{Key: "status", Value: "queued"}}},
			{Key: "sort", Value: bson.D{{Key: "priority", Value: int32(1)}}},
			{Key: "fields", Value: bson.D{{Key: "priority", Value: int32(1)}}},
			{Key: "remove", Value: true},
			{Key: "$db", Value: "sortdb"},
		})
		assertOK(t, rem)
		valDoc, ok := rem.Lookup("value").DocumentOK()
		if !ok {
			t.Fatalf("expected doc value, got %s", rem)
		}
		if got, _ := valDoc.Lookup("_id").StringValueOK(); got != "c" {
			t.Fatalf("filtered pop _id=%q want c", got)
		}
		if !valDoc.Lookup("secret").IsZero() {
			t.Fatalf("expected secret projected out")
		}
	})
}

func TestMarshalFindAndModifyRemoveResponseFastParity(t *testing.T) {
	sampleDoc := mustDocument(t, bson.D{
		{Key: "_id", Value: int32(42)},
		{Key: "priority", Value: int32(7)},
		{Key: "payload", Value: "hello"},
	})
	cases := []struct {
		name    string
		value   wire.Document
		removed bool
	}{
		{name: "removed_doc", value: sampleDoc, removed: true},
		{name: "not_found_nil", value: nil, removed: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fast, err := marshalFindAndModifyRemoveResponseFast(tc.value, tc.removed)
			if err != nil {
				t.Fatalf("marshalFindAndModifyRemoveResponseFast: %v", err)
			}
			if got, want := len(fast), findAndModifyRemoveResponseFastLen(tc.value); got != want {
				t.Fatalf("fastLen=%d want exact len=%d", want, got)
			}
			var output any
			if tc.value != nil {
				output = bson.Raw(tc.value)
			}
			n := int32(0)
			if tc.removed {
				n = 1
			}
			ref, err := marshalDocument(bson.D{
				{Key: "lastErrorObject", Value: bson.D{{Key: "n", Value: n}}},
				{Key: "value", Value: output},
				{Key: "ok", Value: 1.0},
			})
			if err != nil {
				t.Fatalf("marshalDocument ref: %v", err)
			}
			if string(fast) != string(ref) {
				t.Fatalf("fast marshal bytes mismatch:\nfast=%x\nref =%x", fast, ref)
			}
		})
	}
}
