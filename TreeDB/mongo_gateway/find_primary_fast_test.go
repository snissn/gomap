package mongogateway

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func mustMarshalFindDoc(t *testing.T, v any) wire.Document {
	t.Helper()
	raw, err := bson.Marshal(v)
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	return wire.Document(raw)
}

func TestParseFastPrimaryEqualityFind(t *testing.T) {
	valid := []bson.D{
		{
			{Key: "find", Value: "docs"},
			{Key: "filter", Value: bson.D{{Key: "_id", Value: "doc-1"}}},
			{Key: "limit", Value: int32(1)},
			{Key: "singleBatch", Value: true},
			{Key: "$db", Value: "app"},
		},
		{
			{Key: "find", Value: "docs"},
			{Key: "filter", Value: bson.D{{Key: "_id", Value: bson.NewObjectID()}}},
			{Key: "batchSize", Value: int32(10)},
			{Key: "$db", Value: "app"},
		},
		{
			{Key: "find", Value: "docs"},
			{Key: "filter", Value: bson.D{{Key: "_id", Value: true}}},
			{Key: "$db", Value: "app"},
		},
		{
			{Key: "find", Value: "docs"},
			{Key: "filter", Value: bson.D{{Key: "_id", Value: "doc-driver"}}},
			{Key: "limit", Value: int64(1)},
			{Key: "singleBatch", Value: true},
			{Key: "lsid", Value: bson.D{{Key: "id", Value: bson.Binary{Subtype: 4, Data: make([]byte, 16)}}}},
			{Key: "$readPreference", Value: bson.D{{Key: "mode", Value: "primaryPreferred"}}},
			{Key: "$clusterTime", Value: bson.D{{Key: "clusterTime", Value: bson.Timestamp{T: 1, I: 1}}}},
			{Key: "maxTimeMS", Value: int64(30000)},
			{Key: "$db", Value: "app"},
		},
	}
	for i, doc := range valid {
		req, ok := parseFastPrimaryEqualityFind(mustMarshalFindDoc(t, doc))
		if !ok {
			t.Fatalf("case %d: expected fast-path parse ok=true", i)
		}
		if req.collection != "docs" || req.database != "app" {
			t.Fatalf("case %d: got col=%q db=%q want docs/app", i, req.collection, req.database)
		}
	}

	ineligible := []struct {
		name string
		doc  bson.D
	}{
		{"projection", bson.D{{Key: "find", Value: "docs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "a"}}}, {Key: "projection", Value: bson.D{{Key: "_id", Value: 0}}}, {Key: "$db", Value: "app"}}},
		{"sort", bson.D{{Key: "find", Value: "docs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "a"}}}, {Key: "sort", Value: bson.D{{Key: "_id", Value: 1}}}, {Key: "$db", Value: "app"}}},
		{"hint", bson.D{{Key: "find", Value: "docs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "a"}}}, {Key: "hint", Value: "_id_"}, {Key: "$db", Value: "app"}}},
		{"skip", bson.D{{Key: "find", Value: "docs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "a"}}}, {Key: "skip", Value: int32(1)}, {Key: "$db", Value: "app"}}},
		{"negative_limit", bson.D{{Key: "find", Value: "docs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "a"}}}, {Key: "limit", Value: int32(-1)}, {Key: "$db", Value: "app"}}},
		{"zero_batch_size", bson.D{{Key: "find", Value: "docs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "a"}}}, {Key: "batchSize", Value: int32(0)}, {Key: "$db", Value: "app"}}},
		{"non_id_filter", bson.D{{Key: "find", Value: "docs"}, {Key: "filter", Value: bson.D{{Key: "email", Value: "a@b.c"}}}, {Key: "$db", Value: "app"}}},
		{"multi_filter", bson.D{{Key: "find", Value: "docs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "a"}, {Key: "x", Value: int32(1)}}}, {Key: "$db", Value: "app"}}},
		{"operator_filter", bson.D{{Key: "find", Value: "docs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: bson.D{{Key: "$eq", Value: "a"}}}}}, {Key: "$db", Value: "app"}}},
		{"numeric_id", bson.D{{Key: "find", Value: "docs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: int32(42)}}}, {Key: "$db", Value: "app"}}},
		{"null_id", bson.D{{Key: "find", Value: "docs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: nil}}}, {Key: "$db", Value: "app"}}},
		{"read_concern", bson.D{{Key: "find", Value: "docs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "a"}}}, {Key: "readConcern", Value: bson.D{{Key: "level", Value: "majority"}}}, {Key: "$db", Value: "app"}}},
		{"lsid_with_txn_number", bson.D{{Key: "find", Value: "docs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "a"}}}, {Key: "lsid", Value: bson.D{{Key: "id", Value: bson.Binary{Subtype: 4, Data: make([]byte, 16)}}}}, {Key: "txnNumber", Value: int64(1)}, {Key: "$db", Value: "app"}}},
		{"lsid_with_start_transaction", bson.D{{Key: "find", Value: "docs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "a"}}}, {Key: "lsid", Value: bson.D{{Key: "id", Value: bson.Binary{Subtype: 4, Data: make([]byte, 16)}}}}, {Key: "startTransaction", Value: true}, {Key: "$db", Value: "app"}}},
		{"lsid_with_autocommit", bson.D{{Key: "find", Value: "docs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "a"}}}, {Key: "lsid", Value: bson.D{{Key: "id", Value: bson.Binary{Subtype: 4, Data: make([]byte, 16)}}}}, {Key: "autocommit", Value: false}, {Key: "$db", Value: "app"}}},
		{"lsid_non_document", bson.D{{Key: "find", Value: "docs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "a"}}}, {Key: "lsid", Value: "bad"}, {Key: "$db", Value: "app"}}},
		{"read_pref_non_document", bson.D{{Key: "find", Value: "docs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "a"}}}, {Key: "$readPreference", Value: "primary"}, {Key: "$db", Value: "app"}}},
		{"cluster_time_non_document", bson.D{{Key: "find", Value: "docs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "a"}}}, {Key: "$clusterTime", Value: int32(1)}, {Key: "$db", Value: "app"}}},
		{"max_time_zero", bson.D{{Key: "find", Value: "docs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "a"}}}, {Key: "maxTimeMS", Value: int64(0)}, {Key: "$db", Value: "app"}}},
		{"max_time_negative", bson.D{{Key: "find", Value: "docs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "a"}}}, {Key: "maxTimeMS", Value: int32(-5)}, {Key: "$db", Value: "app"}}},
		{"max_time_string", bson.D{{Key: "find", Value: "docs"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "a"}}}, {Key: "maxTimeMS", Value: "100"}, {Key: "$db", Value: "app"}}},
	}
	for _, tc := range ineligible {
		if _, ok := parseFastPrimaryEqualityFind(mustMarshalFindDoc(t, tc.doc)); ok {
			t.Fatalf("%s: expected fast-path parse ok=false", tc.name)
		}
	}
}

func TestFastPrimaryEqualityFindParityBSONAndJSON(t *testing.T) {
	for _, format := range []collections.DocumentFormat{collections.DocumentFormatBSON, collections.DocumentFormatJSON} {
		t.Run(string(format), func(t *testing.T) {
			db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			defer func() { _ = db.Close() }()

			srv := NewServer()
			srv.Collections = collections.NewCollectionManager(db)
			srv.DefaultCollectionOptions = collections.CollectionOptions{DocumentFormat: format}

			insertCmd := mustMarshalFindDoc(t, bson.D{
				{Key: "insert", Value: "items"},
				{Key: "documents", Value: bson.A{
					bson.D{{Key: "_id", Value: "k1"}, {Key: "name", Value: "alpha"}},
					bson.D{{Key: "_id", Value: "k2"}, {Key: "name", Value: "beta"}},
				}},
				{Key: "$db", Value: "testdb"},
			})
			if _, err := srv.commandResponse(context.Background(), "insert", insertCmd, nil, 1); err != nil {
				t.Fatalf("insert: %v", err)
			}

			for _, tc := range []struct {
				name      string
				col       string
				id        string
				wantCount int
				wantName  string
			}{
				{"hit", "items", "k2", 1, "beta"},
				{"miss_doc", "items", "missing", 0, ""},
				{"miss_col", "no_such_col", "k1", 0, ""},
			} {
				cmd := mustMarshalFindDoc(t, bson.D{
					{Key: "find", Value: tc.col},
					{Key: "filter", Value: bson.D{{Key: "_id", Value: tc.id}}},
					{Key: "limit", Value: int32(1)},
					{Key: "singleBatch", Value: true},
					{Key: "$db", Value: "testdb"},
				})
				rawMsg, _, err := srv.findMsgResponseInto(context.Background(), nil, cmd, 7, 3, 1)
				if err != nil {
					t.Fatalf("%s: findMsgResponseInto: %v", tc.name, err)
				}
				h, err := wire.ParseHeader(rawMsg)
				if err != nil {
					t.Fatalf("%s: ParseHeader: %v", tc.name, err)
				}
				if int(h.MessageLength) != len(rawMsg) || h.OpCode != wire.OpMsg {
					t.Fatalf("%s: bad header %+v len=%d", tc.name, h, len(rawMsg))
				}
				msg, err := wire.ParseMsg(rawMsg[wire.HeaderLen:])
				if err != nil {
					t.Fatalf("%s: ParseMsg: %v", tc.name, err)
				}
				body := bson.Raw(msg.Body)
				if okVal, ok := body.Lookup("ok").DoubleOK(); !ok || okVal != 1.0 {
					t.Fatalf("%s: ok=%v (%t)", tc.name, okVal, ok)
				}
				cursor, ok := body.Lookup("cursor").DocumentOK()
				if !ok {
					t.Fatalf("%s: missing cursor", tc.name)
				}
				if ns, _ := cursor.Lookup("ns").StringValueOK(); ns != "testdb."+tc.col {
					t.Fatalf("%s: ns=%q want %q", tc.name, ns, "testdb."+tc.col)
				}
				if cid, ok := cursor.Lookup("id").Int64OK(); !ok || cid != 0 {
					t.Fatalf("%s: cursor.id=%d (%t) want 0", tc.name, cid, ok)
				}
				arr, ok := cursor.Lookup("firstBatch").ArrayOK()
				if !ok {
					t.Fatalf("%s: missing firstBatch", tc.name)
				}
				vals, err := arr.Values()
				if err != nil {
					t.Fatalf("%s: firstBatch values: %v", tc.name, err)
				}
				if len(vals) != tc.wantCount {
					t.Fatalf("%s: count=%d want %d", tc.name, len(vals), tc.wantCount)
				}
				if tc.wantCount == 1 {
					doc, ok := vals[0].DocumentOK()
					if !ok {
						t.Fatalf("%s: batch element not doc", tc.name)
					}
					if got, _ := doc.Lookup("name").StringValueOK(); got != tc.wantName {
						t.Fatalf("%s: name=%q want %q", tc.name, got, tc.wantName)
					}
				}
			}
		})
	}
}

func TestFastPrimaryEqualityFind_OfficialDriverFindOneHitsFastPath(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()

	srv := NewServer()
	srv.Collections = collections.NewCollectionManager(db)
	srv.DefaultCollectionOptions = collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_ = srv.ServeConn(context.Background(), c)
			}(conn)
		}
	}()

	var (
		mu       sync.Mutex
		findCmds []wire.Document
	)
	monitor := &event.CommandMonitor{
		Started: func(_ context.Context, evt *event.CommandStartedEvent) {
			if evt.CommandName == "find" {
				cp := append(wire.Document(nil), evt.Command...)
				mu.Lock()
				findCmds = append(findCmds, cp)
				mu.Unlock()
			}
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := mongo.Connect(options.Client().
		ApplyURI("mongodb://" + ln.Addr().String() + "/?directConnection=true").
		SetMonitor(monitor))
	if err != nil {
		t.Fatalf("mongo.Connect: %v", err)
	}
	defer func() { _ = client.Disconnect(context.Background()) }()

	coll := client.Database("testdb").Collection("items")
	if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "k2"}, {Key: "name", Value: "beta"}}); err != nil {
		t.Fatalf("InsertOne: %v", err)
	}

	var out bson.M
	if err := coll.FindOne(ctx, bson.D{{Key: "_id", Value: "k2"}}).Decode(&out); err != nil {
		t.Fatalf("FindOne: %v", err)
	}
	if out["name"] != "beta" {
		t.Fatalf("FindOne name=%v want beta", out["name"])
	}

	mu.Lock()
	if len(findCmds) == 0 {
		mu.Unlock()
		t.Fatalf("expected captured find command from official driver")
	}
	firstCmd := findCmds[0]
	mu.Unlock()
	if _, ok := parseFastPrimaryEqualityFind(firstCmd); !ok {
		t.Fatalf("official driver FindOne command missed fast path: %s", bson.Raw(firstCmd).String())
	}

	if _, err := coll.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{{Key: "name", Value: 1}},
	}); err != nil {
		t.Fatalf("CreateOne index: %v", err)
	}
	var outByName bson.M
	if err := coll.FindOne(ctx, bson.D{{Key: "name", Value: "beta"}}).Decode(&outByName); err != nil {
		t.Fatalf("FindOne by secondary index: %v", err)
	}
	if outByName["_id"] != "k2" {
		t.Fatalf("FindOne by secondary index _id=%v want k2", outByName["_id"])
	}
	mu.Lock()
	defer mu.Unlock()
	if len(findCmds) < 2 {
		t.Fatalf("expected 2 captured find commands from official driver, got %d", len(findCmds))
	}
	secReq, ok := parseFastEqualityFind(findCmds[1])
	if !ok || secReq.field != "name" || !secReq.hasLimit || secReq.limit != 1 {
		t.Fatalf("official driver secondary FindOne missed fast path: ok=%t req=%+v cmd=%s", ok, secReq, bson.Raw(findCmds[1]).String())
	}
}

func TestFastSecondaryEqualityFind_HitMissAndFallbacks(t *testing.T) {
	standalone, err := OpenStandaloneServer(StandaloneOptions{
		Dir:                      t.TempDir(),
		Profile:                  treedb.ProfileCommandWALRelaxed,
		DefaultCollectionOptions: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
	})
	if err != nil {
		t.Fatalf("OpenStandaloneServer: %v", err)
	}
	defer func() { _ = standalone.Close() }()

	srv := standalone.Server
	mgr := srv.Collections
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "testdb.users",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		},
		Indexes: []collections.IndexDefinition{
			{Name: "email_1", Field: "email", Unique: true, ValueType: collections.IndexValueString},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("testdb.users")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	docBytes, err := bson.Marshal(bson.D{
		{Key: "_id", Value: "u1"},
		{Key: "email", Value: "alice@example.com"},
		{Key: "name", Value: "alice"},
	})
	if err != nil {
		t.Fatalf("marshal doc: %v", err)
	}
	if _, err := col.Insert([]byte("s:u1"), docBytes); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	// Hit on indexed secondary equality with limit=1 + driver metadata.
	hitCmd, err := bson.Marshal(bson.D{
		{Key: "find", Value: "users"},
		{Key: "$db", Value: "testdb"},
		{Key: "filter", Value: bson.D{{Key: "email", Value: "alice@example.com"}}},
		{Key: "limit", Value: int64(1)},
		{Key: "singleBatch", Value: true},
		{Key: "lsid", Value: bson.D{{Key: "id", Value: "sess-1"}}},
		{Key: "maxTimeMS", Value: int64(5000)},
	})
	if err != nil {
		t.Fatalf("marshal hitCmd: %v", err)
	}
	msg, handled, err := srv.tryFastEqualityFindMsgResponseInto(context.Background(), nil, wire.Document(hitCmd), 1, 1)
	if err != nil || !handled {
		t.Fatalf("secondary hit: handled=%t err=%v", handled, err)
	}
	body, err := decodeMsgBody(msg)
	if err != nil {
		t.Fatalf("decodeMsgBody: %v", err)
	}
	vals, err := body.Lookup("cursor", "firstBatch").Array().Values()
	if err != nil || len(vals) != 1 {
		t.Fatalf("secondary hit firstBatch len=%d err=%v", len(vals), err)
	}
	if got, _ := vals[0].Document().Lookup("name").StringValueOK(); got != "alice" {
		t.Fatalf("secondary hit name=%q want alice", got)
	}

	// Miss on indexed secondary equality returns empty firstBatch on fast path.
	missCmd, err := bson.Marshal(bson.D{
		{Key: "find", Value: "users"},
		{Key: "$db", Value: "testdb"},
		{Key: "filter", Value: bson.D{{Key: "email", Value: "nobody@example.com"}}},
		{Key: "limit", Value: int32(1)},
	})
	if err != nil {
		t.Fatalf("marshal missCmd: %v", err)
	}
	msg, handled, err = srv.tryFastEqualityFindMsgResponseInto(context.Background(), nil, wire.Document(missCmd), 2, 2)
	if err != nil || !handled {
		t.Fatalf("secondary miss: handled=%t err=%v", handled, err)
	}
	body, err = decodeMsgBody(msg)
	if err != nil {
		t.Fatalf("decodeMsgBody miss: %v", err)
	}
	vals, err = body.Lookup("cursor", "firstBatch").Array().Values()
	if err != nil || len(vals) != 0 {
		t.Fatalf("secondary miss firstBatch len=%d err=%v", len(vals), err)
	}

	// Fallbacks: limit != 1, unindexed field, cancelled context, projection.
	for _, tc := range []struct {
		name string
		ctx  context.Context
		cmd  bson.D
	}{
		{
			name: "limit_2",
			ctx:  context.Background(),
			cmd: bson.D{
				{Key: "find", Value: "users"},
				{Key: "$db", Value: "testdb"},
				{Key: "filter", Value: bson.D{{Key: "email", Value: "alice@example.com"}}},
				{Key: "limit", Value: int32(2)},
			},
		},
		{
			name: "no_limit",
			ctx:  context.Background(),
			cmd: bson.D{
				{Key: "find", Value: "users"},
				{Key: "$db", Value: "testdb"},
				{Key: "filter", Value: bson.D{{Key: "email", Value: "alice@example.com"}}},
			},
		},
		{
			name: "unindexed_field",
			ctx:  context.Background(),
			cmd: bson.D{
				{Key: "find", Value: "users"},
				{Key: "$db", Value: "testdb"},
				{Key: "filter", Value: bson.D{{Key: "name", Value: "alice"}}},
				{Key: "limit", Value: int32(1)},
			},
		},
		{
			name: "projection_rejected",
			ctx:  context.Background(),
			cmd: bson.D{
				{Key: "find", Value: "users"},
				{Key: "$db", Value: "testdb"},
				{Key: "filter", Value: bson.D{{Key: "email", Value: "alice@example.com"}}},
				{Key: "limit", Value: int32(1)},
				{Key: "projection", Value: bson.D{{Key: "name", Value: 1}}},
			},
		},
		{
			name: "dollar_operator_rejected",
			ctx:  context.Background(),
			cmd: bson.D{
				{Key: "find", Value: "missing"},
				{Key: "$db", Value: "testdb"},
				{Key: "filter", Value: bson.D{{Key: "$where", Value: "true"}}},
				{Key: "limit", Value: int32(1)},
			},
		},
		{
			name: "invalid_dotted_path_rejected",
			ctx:  context.Background(),
			cmd: bson.D{
				{Key: "find", Value: "missing"},
				{Key: "$db", Value: "testdb"},
				{Key: "filter", Value: bson.D{{Key: "a..b", Value: "x"}}},
				{Key: "limit", Value: int32(1)},
			},
		},
		{
			name: "batchsize_overflow_int32_rejected",
			ctx:  context.Background(),
			cmd: bson.D{
				{Key: "find", Value: "users"},
				{Key: "$db", Value: "testdb"},
				{Key: "filter", Value: bson.D{{Key: "email", Value: "alice@example.com"}}},
				{Key: "limit", Value: int32(1)},
				{Key: "batchSize", Value: int64(1 << 32)},
			},
		},
	} {
		raw, err := bson.Marshal(tc.cmd)
		if err != nil {
			t.Fatalf("%s: marshal: %v", tc.name, err)
		}
		if _, handled, err := srv.tryFastEqualityFindMsgResponseInto(tc.ctx, nil, wire.Document(raw), 3, 3); err != nil || handled {
			t.Fatalf("%s: expected fallback (handled=false, err=nil), got handled=%t err=%v", tc.name, handled, err)
		}
	}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, handled, err := srv.tryFastEqualityFindMsgResponseInto(canceledCtx, nil, wire.Document(hitCmd), 4, 4); err != nil || handled {
		t.Fatalf("cancelled ctx: expected fallback, got handled=%t err=%v", handled, err)
	}
}

func decodeMsgBody(msg []byte) (bson.Raw, error) {
	if len(msg) < 21 {
		return nil, fmt.Errorf("short OP_MSG: %d", len(msg))
	}
	return bson.Raw(msg[21:]), nil
}
