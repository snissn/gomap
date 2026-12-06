package mongogateway

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	treenativewire "github.com/snissn/gomap/TreeDB/nativewire"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// driverMultiShardSubmitter wraps testMultiShardSubmitter with
// ClusterAdmissionProvider (so hello advertises isWritablePrimary: true to the
// official mongo-driver/v2) and optional ClusterMultiShardQueryProvider.
type driverMultiShardSubmitter struct {
	*testMultiShardSubmitter
	prepareFailOnceByGroup map[string]error
}

func newDriverMultiShardSubmitter() *driverMultiShardSubmitter {
	return &driverMultiShardSubmitter{
		testMultiShardSubmitter: newTestMultiShardSubmitter(),
		prepareFailOnceByGroup:  make(map[string]error),
	}
}

func (m *driverMultiShardSubmitter) ClusterAdmissionStatus(_ context.Context) (treenativewire.ClusterAdmissionStatus, error) {
	return treenativewire.ClusterAdmissionStatus{
		Leader: true,
	}, nil
}

func (m *driverMultiShardSubmitter) PrepareShardTransaction(ctx context.Context, txnID, groupID string, expectedTerm uint64, writes []ClusterTxnWrite) (ShardPrepareReceipt, error) {
	m.mu.Lock()
	if err, ok := m.prepareFailOnceByGroup[groupID]; ok && err != nil {
		delete(m.prepareFailOnceByGroup, groupID)
		m.prepareCalls[groupID]++
		m.mu.Unlock()
		return ShardPrepareReceipt{}, err
	}
	m.mu.Unlock()
	return m.testMultiShardSubmitter.PrepareShardTransaction(ctx, txnID, groupID, expectedTerm, writes)
}

func (m *driverMultiShardSubmitter) ScanShardDocuments(_ context.Context, groupID, collection string, maxDocs int) ([][]byte, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	prefix := groupID + "\x00" + collection + "\x00"
	var out [][]byte
	for k, v := range m.docs {
		if !strings.HasPrefix(k, prefix) {
			continue
		}
		if maxDocs > 0 && len(out) >= maxDocs {
			return nil, true, nil
		}
		out = append(out, append([]byte(nil), v...))
	}
	return out, false, nil
}

// driverMultiShardNoQuerySubmitter intentionally does NOT implement
// ClusterMultiShardQueryProvider so fail-closed BadValue behavior can be
// verified through the official driver.
type driverMultiShardNoQuerySubmitter struct {
	*testMultiShardSubmitter
}

func (m *driverMultiShardNoQuerySubmitter) ClusterAdmissionStatus(_ context.Context) (treenativewire.ClusterAdmissionStatus, error) {
	return treenativewire.ClusterAdmissionStatus{
		Leader: true,
	}, nil
}

// driverMultiGroupChangeStreamSubmitter wraps testMultiGroupChangeStreamSubmitter
// with ClusterAdmissionProvider so official mongo-driver/v2 connects and runs
// db.Watch() over TCP.
type driverMultiGroupChangeStreamSubmitter struct {
	*testMultiGroupChangeStreamSubmitter
}

func (p *driverMultiGroupChangeStreamSubmitter) ClusterAdmissionStatus(_ context.Context) (treenativewire.ClusterAdmissionStatus, error) {
	return treenativewire.ClusterAdmissionStatus{
		Leader: true,
	}, nil
}

func (p *driverMultiGroupChangeStreamSubmitter) appendEvent(groupID string, ev collections.ChangeEvent) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.shardEvents[groupID] = append(p.shardEvents[groupID], ev)
	if ev.Token.Compare(p.latestScanned[groupID]) > 0 {
		p.latestScanned[groupID] = ev.Token
	}
}

func encodeStringPrimaryKey(t *testing.T, id string) []byte {
	t.Helper()
	vt, val, err := bson.MarshalValue(id)
	if err != nil {
		t.Fatalf("MarshalValue(%q): %v", id, err)
	}
	key, err := encodePrimaryKey(bson.RawValue{Type: vt, Value: val})
	if err != nil {
		t.Fatalf("encodePrimaryKey(%q): %v", id, err)
	}
	return key
}

func startDriverTestGatewayServer(t *testing.T, submitter treenativewire.ClusterSubmitter) (*mongo.Client, func()) {
	t.Helper()

	srv := NewServer()
	srv.ClusterSubmitter = submitter

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				_ = srv.ServeConn(ctx, c)
			}(conn)
		}
	}()

	client, err := mongo.Connect(options.Client().
		ApplyURI("mongodb://" + ln.Addr().String()).
		SetDirect(true).
		SetServerSelectionTimeout(3 * time.Second))
	if err != nil {
		cancel()
		_ = ln.Close()
		t.Fatalf("mongo.Connect: %v", err)
	}

	pingCtx, pingCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer pingCancel()
	if err := client.Ping(pingCtx, nil); err != nil {
		_ = client.Disconnect(context.Background())
		cancel()
		_ = ln.Close()
		t.Fatalf("client.Ping: %v", err)
	}

	cleanup := func() {
		discCtx, discCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer discCancel()
		_ = client.Disconnect(discCtx)
		srv.Close()
		cancel()
		_ = ln.Close()
	}
	return client, cleanup
}

func TestDriverE2E_WithTransactionAutoRetry_TransientAndUnknownCommitResult(t *testing.T) {
	t.Run("TransientTransactionError_WriteConflict", func(t *testing.T) {
		sub := newDriverMultiShardSubmitter()
		sub.setRoute("app", "users", "group-a", 1)
		sub.setRoute("app", "orders", "group-b", 1)
		sub.prepareFailOnceByGroup["group-b"] = collections.ErrTxnConflict

		client, cleanup := startDriverTestGatewayServer(t, sub)
		defer cleanup()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		sess, err := client.StartSession()
		if err != nil {
			t.Fatalf("StartSession: %v", err)
		}
		defer sess.EndSession(ctx)

		var attempts atomic.Int32
		_, err = sess.WithTransaction(ctx, func(sessCtx context.Context) (any, error) {
			attempt := attempts.Add(1)
			if _, err := client.Database("app").Collection("users").InsertOne(sessCtx, bson.D{
				{Key: "_id", Value: "u1"},
				{Key: "attempt", Value: attempt},
			}); err != nil {
				return nil, err
			}
			if _, err := client.Database("app").Collection("orders").InsertOne(sessCtx, bson.D{
				{Key: "_id", Value: "o1"},
				{Key: "user", Value: "u1"},
				{Key: "attempt", Value: attempt},
			}); err != nil {
				return nil, err
			}
			return "ok", nil
		})
		if err != nil {
			t.Fatalf("WithTransaction failed: %v", err)
		}
		if got := attempts.Load(); got != 2 {
			t.Fatalf("expected 2 WithTransaction callback attempts after WriteConflict, got %d", got)
		}

		sub.mu.Lock()
		defer sub.mu.Unlock()
		if len(sub.committed["group-a"]) != 1 || len(sub.committed["group-b"]) != 1 {
			t.Fatalf("expected 1 committed write per shard, got group-a=%d group-b=%d",
				len(sub.committed["group-a"]), len(sub.committed["group-b"]))
		}
		if sub.prepareCalls["group-b"] != 2 {
			t.Fatalf("expected 2 prepare calls on group-b, got %d", sub.prepareCalls["group-b"])
		}
	})

	t.Run("UnknownTransactionCommitResult_Phase2Retry", func(t *testing.T) {
		sub := newDriverMultiShardSubmitter()
		sub.setRoute("app", "users", "group-a", 1)
		sub.setRoute("app", "orders", "group-b", 1)
		sub.commitFailOnce["group-b"] = context.DeadlineExceeded

		client, cleanup := startDriverTestGatewayServer(t, sub)
		defer cleanup()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		sess, err := client.StartSession()
		if err != nil {
			t.Fatalf("StartSession: %v", err)
		}
		defer sess.EndSession(ctx)

		var attempts atomic.Int32
		_, err = sess.WithTransaction(ctx, func(sessCtx context.Context) (any, error) {
			attempts.Add(1)
			if _, err := client.Database("app").Collection("users").InsertOne(sessCtx, bson.D{
				{Key: "_id", Value: "u2"},
				{Key: "name", Value: "bob"},
			}); err != nil {
				return nil, err
			}
			if _, err := client.Database("app").Collection("orders").InsertOne(sessCtx, bson.D{
				{Key: "_id", Value: "o2"},
				{Key: "user", Value: "u2"},
			}); err != nil {
				return nil, err
			}
			return "ok", nil
		})
		if err != nil {
			t.Fatalf("WithTransaction failed on UnknownTransactionCommitResult retry: %v", err)
		}
		if got := attempts.Load(); got != 1 {
			t.Fatalf("expected WithTransaction callback to run once (commitTransaction retried without re-running writes), got %d", got)
		}

		sub.mu.Lock()
		defer sub.mu.Unlock()
		if sub.commitCalls["group-a"] != 1 || sub.commitCalls["group-b"] != 2 {
			t.Fatalf("expected commit calls group-a=1 group-b=2, got group-a=%d group-b=%d",
				sub.commitCalls["group-a"], sub.commitCalls["group-b"])
		}
		if len(sub.committed["group-a"]) != 1 || len(sub.committed["group-b"]) != 1 {
			t.Fatalf("expected 1 committed write per shard, got group-a=%d group-b=%d",
				len(sub.committed["group-a"]), len(sub.committed["group-b"]))
		}
	})
}

func TestDriverE2E_CrossShardRYW_FindAggregateCountUpdateManyDeleteMany(t *testing.T) {
	t.Run("RYW_And_AtomicVisibility", func(t *testing.T) {
		sub := newDriverMultiShardSubmitter()
		sub.setRoute("app", "users", "group-a", 1)
		sub.setRoute("app", "orders", "group-b", 1)

		sub.seedDocument(t, "group-a", "app", "users", bson.D{
			{Key: "_id", Value: "u1"}, {Key: "role", Value: "member"}, {Key: "tier", Value: "silver"}, {Key: "score", Value: int32(10)},
		})
		sub.seedDocument(t, "group-a", "app", "users", bson.D{
			{Key: "_id", Value: "u2"}, {Key: "role", Value: "member"}, {Key: "tier", Value: "bronze"}, {Key: "score", Value: int32(20)},
		})
		sub.seedDocument(t, "group-a", "app", "users", bson.D{
			{Key: "_id", Value: "u3"}, {Key: "role", Value: "admin"}, {Key: "tier", Value: "platinum"}, {Key: "score", Value: int32(50)},
		})
		sub.seedDocument(t, "group-b", "app", "orders", bson.D{
			{Key: "_id", Value: "o1"}, {Key: "status", Value: "cancelled"}, {Key: "amount", Value: int32(100)},
		})
		sub.seedDocument(t, "group-b", "app", "orders", bson.D{
			{Key: "_id", Value: "o2"}, {Key: "status", Value: "cancelled"}, {Key: "amount", Value: int32(200)},
		})
		sub.seedDocument(t, "group-b", "app", "orders", bson.D{
			{Key: "_id", Value: "o3"}, {Key: "status", Value: "open"}, {Key: "amount", Value: int32(300)},
		})

		client, cleanup := startDriverTestGatewayServer(t, sub)
		defer cleanup()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		users := client.Database("app").Collection("users")
		orders := client.Database("app").Collection("orders")

		sess, err := client.StartSession()
		if err != nil {
			t.Fatalf("StartSession: %v", err)
		}
		defer sess.EndSession(ctx)

		_, err = sess.WithTransaction(ctx, func(sessCtx context.Context) (any, error) {
			// 1. InsertOne on both shards.
			if _, err := users.InsertOne(sessCtx, bson.D{
				{Key: "_id", Value: "u4"}, {Key: "role", Value: "member"}, {Key: "tier", Value: "silver"}, {Key: "score", Value: int32(30)},
			}); err != nil {
				return nil, err
			}
			if _, err := orders.InsertOne(sessCtx, bson.D{
				{Key: "_id", Value: "o4"}, {Key: "status", Value: "open"}, {Key: "amount", Value: int32(400)},
			}); err != nil {
				return nil, err
			}

			// 2. UpdateMany with non-exact-_id filter across committed + newly inserted docs.
			updRes, err := users.UpdateMany(sessCtx,
				bson.D{{Key: "role", Value: "member"}},
				bson.D{{Key: "$set", Value: bson.D{{Key: "tier", Value: "gold"}}}},
			)
			if err != nil {
				return nil, err
			}
			if updRes.MatchedCount != 3 || updRes.ModifiedCount != 3 {
				t.Fatalf("UpdateMany expected matched=3 modified=3, got matched=%d modified=%d", updRes.MatchedCount, updRes.ModifiedCount)
			}

			// 3. DeleteMany with non-exact-_id filter on group-b.
			delRes, err := orders.DeleteMany(sessCtx, bson.D{{Key: "status", Value: "cancelled"}})
			if err != nil {
				return nil, err
			}
			if delRes.DeletedCount != 2 {
				t.Fatalf("DeleteMany expected deleted=2, got %d", delRes.DeletedCount)
			}

			// 4. Find with filter, sort, projection, skip, limit over RYW overlay.
			cur, err := users.Find(sessCtx,
				bson.D{{Key: "tier", Value: "gold"}},
				options.Find().
					SetSort(bson.D{{Key: "score", Value: -1}}).
					SetProjection(bson.D{{Key: "_id", Value: 1}, {Key: "tier", Value: 1}, {Key: "score", Value: 1}}).
					SetSkip(1).
					SetLimit(2),
			)
			if err != nil {
				return nil, err
			}
			var foundUsers []bson.M
			if err := cur.All(sessCtx, &foundUsers); err != nil {
				return nil, err
			}
			if len(foundUsers) != 2 || foundUsers[0]["_id"] != "u2" || foundUsers[1]["_id"] != "u1" {
				t.Fatalf("RYW Find expected [u2, u1], got %+v", foundUsers)
			}
			if _, hasRole := foundUsers[0]["role"]; hasRole {
				t.Fatalf("expected projection to omit role, got %+v", foundUsers[0])
			}

			// 5. FindOne by exact _id over RYW overlay.
			var u4 bson.M
			if err := users.FindOne(sessCtx, bson.D{{Key: "_id", Value: "u4"}}).Decode(&u4); err != nil {
				return nil, err
			}
			if u4["tier"] != "gold" {
				t.Fatalf("RYW FindOne expected u4.tier=gold, got %+v", u4)
			}

			// 6. CountDocuments (sends aggregate with [$match, $group: {_id: 1, n: {$sum: 1}}]).
			goldCount, err := users.CountDocuments(sessCtx, bson.D{{Key: "tier", Value: "gold"}})
			if err != nil {
				return nil, err
			}
			if goldCount != 3 {
				t.Fatalf("RYW CountDocuments(users, tier=gold) expected 3, got %d", goldCount)
			}
			openCount, err := orders.CountDocuments(sessCtx, bson.D{{Key: "status", Value: "open"}})
			if err != nil {
				return nil, err
			}
			if openCount != 2 {
				t.Fatalf("RYW CountDocuments(orders, status=open) expected 2, got %d", openCount)
			}

			// 7. Direct count command inside transaction.
			var countRes bson.M
			if err := client.Database("app").RunCommand(sessCtx, bson.D{
				{Key: "count", Value: "orders"},
				{Key: "query", Value: bson.D{{Key: "status", Value: "cancelled"}}},
			}).Decode(&countRes); err != nil {
				return nil, err
			}
			if countRes["n"] != int64(0) && countRes["n"] != int32(0) {
				t.Fatalf("RYW count(orders, status=cancelled) expected 0, got %+v", countRes["n"])
			}

			// 8. Aggregate ($match, $sort, $limit, $count) over RYW overlay.
			aggCur, err := orders.Aggregate(sessCtx, mongo.Pipeline{
				{{Key: "$match", Value: bson.D{{Key: "status", Value: "open"}}}},
				{{Key: "$sort", Value: bson.D{{Key: "amount", Value: -1}}}},
				{{Key: "$limit", Value: 1}},
			})
			if err != nil {
				return nil, err
			}
			var topOrders []bson.M
			if err := aggCur.All(sessCtx, &topOrders); err != nil {
				return nil, err
			}
			if len(topOrders) != 1 || topOrders[0]["_id"] != "o4" {
				t.Fatalf("RYW Aggregate top open order expected [o4], got %+v", topOrders)
			}

			cntCur, err := orders.Aggregate(sessCtx, mongo.Pipeline{
				{{Key: "$match", Value: bson.D{{Key: "amount", Value: bson.D{{Key: "$gte", Value: 300}}}}}},
				{{Key: "$count", Value: "total"}},
			})
			if err != nil {
				return nil, err
			}
			var cntDocs []bson.M
			if err := cntCur.All(sessCtx, &cntDocs); err != nil {
				return nil, err
			}
			if len(cntDocs) != 1 || (cntDocs[0]["total"] != int64(2) && cntDocs[0]["total"] != int32(2)) {
				t.Fatalf("RYW Aggregate $count expected [{total: 2}], got %+v", cntDocs)
			}

			// 9. Verify ZERO external visibility before commit.
			sub.mu.Lock()
			if len(sub.committed["group-a"]) != 0 || len(sub.committed["group-b"]) != 0 {
				sub.mu.Unlock()
				t.Fatalf("expected zero external committed writes before commit")
			}
			sub.mu.Unlock()

			return nil, nil
		})
		if err != nil {
			t.Fatalf("WithTransaction RYW failed: %v", err)
		}

		// Verify atomic visibility after commit across both shards.
		sub.mu.Lock()
		defer sub.mu.Unlock()
		colUsers, _ := gatewayCollectionName("app", "users")
		colOrders, _ := gatewayCollectionName("app", "orders")
		if len(sub.committed["group-a"]) == 0 || len(sub.committed["group-b"]) == 0 {
			t.Fatalf("expected committed writes on both shards after commit")
		}
		for _, id := range []string{"u1", "u2", "u4"} {
			idKey := encodeStringPrimaryKey(t, id)
			raw, ok := sub.docs[testShardDocKey("group-a", colUsers, idKey)]
			if !ok {
				t.Fatalf("expected %s committed on group-a", id)
			}
			if got, _ := bson.Raw(raw).Lookup("tier").StringValueOK(); got != "gold" {
				t.Fatalf("expected %s tier=gold after commit, got %q", id, got)
			}
		}
		for _, id := range []string{"o1", "o2"} {
			idKey := encodeStringPrimaryKey(t, id)
			if _, ok := sub.docs[testShardDocKey("group-b", colOrders, idKey)]; ok {
				t.Fatalf("expected %s deleted on group-b after commit", id)
			}
		}
		o4Key := encodeStringPrimaryKey(t, "o4")
		if _, ok := sub.docs[testShardDocKey("group-b", colOrders, o4Key)]; !ok {
			t.Fatalf("expected o4 committed on group-b after commit")
		}
	})

	t.Run("OCC_WriteConflict_OnNonExactIDFilterMutation", func(t *testing.T) {
		sub := newDriverMultiShardSubmitter()
		sub.setRoute("app", "users", "group-a", 1)
		sub.setRoute("app", "orders", "group-b", 1)
		sub.seedDocument(t, "group-a", "app", "users", bson.D{
			{Key: "_id", Value: "u1"}, {Key: "role", Value: "member"}, {Key: "tier", Value: "silver"},
		})

		client, cleanup := startDriverTestGatewayServer(t, sub)
		defer cleanup()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		sess, err := client.StartSession()
		if err != nil {
			t.Fatalf("StartSession: %v", err)
		}
		defer sess.EndSession(ctx)

		if err := sess.StartTransaction(); err != nil {
			t.Fatalf("StartTransaction: %v", err)
		}

		err = mongo.WithSession(ctx, sess, func(sessCtx context.Context) error {
			updRes, err := client.Database("app").Collection("users").UpdateMany(sessCtx,
				bson.D{{Key: "role", Value: "member"}},
				bson.D{{Key: "$set", Value: bson.D{{Key: "tier", Value: "gold"}}}},
			)
			if err != nil {
				return err
			}
			if updRes.ModifiedCount != 1 {
				t.Fatalf("expected 1 modified doc, got %d", updRes.ModifiedCount)
			}
			if _, err := client.Database("app").Collection("orders").InsertOne(sessCtx, bson.D{
				{Key: "_id", Value: "o-conflict"},
			}); err != nil {
				return err
			}

			// Concurrent external mutation of u1 before commit.
			sub.seedDocument(t, "group-a", "app", "users", bson.D{
				{Key: "_id", Value: "u1"}, {Key: "role", Value: "member"}, {Key: "tier", Value: "platinum"},
			})

			return sess.CommitTransaction(sessCtx)
		})
		if err == nil {
			t.Fatalf("expected WriteConflict error on CommitTransaction after external mutation")
		}
		var cmdErr mongo.CommandError
		if !errors.As(err, &cmdErr) {
			t.Fatalf("expected mongo.CommandError, got %T: %v", err, err)
		}
		if cmdErr.Code != mongoTxnCodeWriteConflict || !cmdErr.HasErrorLabel("TransientTransactionError") {
			t.Fatalf("expected WriteConflict (112) with TransientTransactionError label, got code=%d labels=%v msg=%s",
				cmdErr.Code, cmdErr.Labels, cmdErr.Message)
		}
		sub.mu.Lock()
		defer sub.mu.Unlock()
		if len(sub.committed["group-a"]) != 0 || len(sub.committed["group-b"]) != 0 {
			t.Fatalf("expected zero committed writes after OCC WriteConflict")
		}
	})

	t.Run("BatchSizeAndGetMore_FindAndAggregate", func(t *testing.T) {
		sub := newDriverMultiShardSubmitter()
		sub.setRoute("app", "users", "group-a", 1)
		sub.setRoute("app", "orders", "group-b", 1)
		sub.seedDocument(t, "group-a", "app", "users", bson.D{
			{Key: "_id", Value: "u1"}, {Key: "role", Value: "member"}, {Key: "score", Value: int32(10)},
		})
		sub.seedDocument(t, "group-a", "app", "users", bson.D{
			{Key: "_id", Value: "u2"}, {Key: "role", Value: "member"}, {Key: "score", Value: int32(20)},
		})
		sub.seedDocument(t, "group-a", "app", "users", bson.D{
			{Key: "_id", Value: "u3"}, {Key: "role", Value: "member"}, {Key: "score", Value: int32(30)},
		})

		client, cleanup := startDriverTestGatewayServer(t, sub)
		defer cleanup()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		users := client.Database("app").Collection("users")
		sess, err := client.StartSession()
		if err != nil {
			t.Fatalf("StartSession: %v", err)
		}
		defer sess.EndSession(ctx)

		_, err = sess.WithTransaction(ctx, func(sessCtx context.Context) (any, error) {
			// Find with batchSize=1 forces transactional cursor + getMore calls.
			findCur, err := users.Find(sessCtx,
				bson.D{{Key: "role", Value: "member"}},
				options.Find().SetSort(bson.D{{Key: "score", Value: 1}}).SetBatchSize(1),
			)
			if err != nil {
				return nil, err
			}
			if findCur.ID() == 0 {
				t.Fatalf("expected non-zero cursor ID for batchSize=1 find over 3 docs")
			}
			var found []bson.M
			if err := findCur.All(sessCtx, &found); err != nil {
				return nil, err
			}
			if len(found) != 3 || found[0]["_id"] != "u1" || found[1]["_id"] != "u2" || found[2]["_id"] != "u3" {
				t.Fatalf("expected [u1, u2, u3] across find+getMore, got %+v", found)
			}

			// Aggregate with batchSize=1 forces transactional cursor + getMore calls.
			aggCur, err := users.Aggregate(sessCtx, mongo.Pipeline{
				{{Key: "$match", Value: bson.D{{Key: "role", Value: "member"}}}},
				{{Key: "$sort", Value: bson.D{{Key: "score", Value: -1}}}},
			}, options.Aggregate().SetBatchSize(1))
			if err != nil {
				return nil, err
			}
			if aggCur.ID() == 0 {
				t.Fatalf("expected non-zero cursor ID for batchSize=1 aggregate over 3 docs")
			}
			var aggDocs []bson.M
			if err := aggCur.All(sessCtx, &aggDocs); err != nil {
				return nil, err
			}
			if len(aggDocs) != 3 || aggDocs[0]["_id"] != "u3" || aggDocs[1]["_id"] != "u2" || aggDocs[2]["_id"] != "u1" {
				t.Fatalf("expected [u3, u2, u1] across aggregate+getMore, got %+v", aggDocs)
			}

			// singleBatch=true with batchSize=1 returns only 1 doc and cursor.id=0.
			var singleRes bson.M
			if err := client.Database("app").RunCommand(sessCtx, bson.D{
				{Key: "find", Value: "users"},
				{Key: "filter", Value: bson.D{{Key: "role", Value: "member"}}},
				{Key: "batchSize", Value: int32(1)},
				{Key: "singleBatch", Value: true},
			}).Decode(&singleRes); err != nil {
				return nil, err
			}
			curMap, ok := singleRes["cursor"].(bson.D)
			if !ok {
				t.Fatalf("expected cursor document in singleBatch response, got %+v", singleRes)
			}
			var curID int64
			var firstBatchLen int
			for _, elem := range curMap {
				switch elem.Key {
				case "id":
					curID, _ = elem.Value.(int64)
				case "firstBatch":
					if arr, ok := elem.Value.(bson.A); ok {
						firstBatchLen = len(arr)
					}
				}
			}
			if curID != 0 || firstBatchLen != 1 {
				t.Fatalf("singleBatch find expected id=0 firstBatchLen=1, got id=%d firstBatchLen=%d", curID, firstBatchLen)
			}
			return nil, nil
		})
		if err != nil {
			t.Fatalf("WithTransaction batchSize+getMore failed: %v", err)
		}
	})

	t.Run("SnapshotIsolation_NoPhantomOnRepeatedScan", func(t *testing.T) {
		sub := newDriverMultiShardSubmitter()
		sub.setRoute("app", "users", "group-a", 1)
		sub.seedDocument(t, "group-a", "app", "users", bson.D{
			{Key: "_id", Value: "u1"}, {Key: "role", Value: "member"},
		})
		sub.seedDocument(t, "group-a", "app", "users", bson.D{
			{Key: "_id", Value: "u2"}, {Key: "role", Value: "member"},
		})

		client, cleanup := startDriverTestGatewayServer(t, sub)
		defer cleanup()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		users := client.Database("app").Collection("users")
		sess, err := client.StartSession()
		if err != nil {
			t.Fatalf("StartSession: %v", err)
		}
		defer sess.EndSession(ctx)

		_, err = sess.WithTransaction(ctx, func(sessCtx context.Context) (any, error) {
			firstCount, err := users.CountDocuments(sessCtx, bson.D{{Key: "role", Value: "member"}})
			if err != nil {
				return nil, err
			}
			if firstCount != 2 {
				t.Fatalf("expected initial scan count=2, got %d", firstCount)
			}

			// External committed insert appears after the first collection scan.
			sub.seedDocument(t, "group-a", "app", "users", bson.D{
				{Key: "_id", Value: "u-phantom"}, {Key: "role", Value: "member"},
			})

			// Repeated scan must NOT admit the external phantom document.
			secondCount, err := users.CountDocuments(sessCtx, bson.D{{Key: "role", Value: "member"}})
			if err != nil {
				return nil, err
			}
			if secondCount != 2 {
				t.Fatalf("expected repeated scan count=2 (no phantom), got %d", secondCount)
			}

			cur, err := users.Find(sessCtx, bson.D{{Key: "role", Value: "member"}})
			if err != nil {
				return nil, err
			}
			var docs []bson.M
			if err := cur.All(sessCtx, &docs); err != nil {
				return nil, err
			}
			for _, d := range docs {
				if d["_id"] == "u-phantom" {
					t.Fatalf("phantom external document u-phantom leaked into repeated scan: %+v", docs)
				}
			}

			// In-transaction RYW insert must still be visible on top of frozen snapshot.
			if _, err := users.InsertOne(sessCtx, bson.D{
				{Key: "_id", Value: "u-own"}, {Key: "role", Value: "member"},
			}); err != nil {
				return nil, err
			}
			thirdCount, err := users.CountDocuments(sessCtx, bson.D{{Key: "role", Value: "member"}})
			if err != nil {
				return nil, err
			}
			if thirdCount != 3 {
				t.Fatalf("expected count=3 (2 snapshot + 1 RYW, no phantom), got %d", thirdCount)
			}
			return nil, nil
		})
		if err != nil {
			t.Fatalf("WithTransaction snapshot isolation test failed: %v", err)
		}
	})

	t.Run("ExactIDReads_HonorFrozenCollectionSnapshot", func(t *testing.T) {
		sub := newDriverMultiShardSubmitter()
		sub.setRoute("app", "users", "group-a", 1)

		client, cleanup := startDriverTestGatewayServer(t, sub)
		defer cleanup()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		users := client.Database("app").Collection("users")
		sess, err := client.StartSession()
		if err != nil {
			t.Fatalf("StartSession: %v", err)
		}
		defer sess.EndSession(ctx)

		_, err = sess.WithTransaction(ctx, func(sessCtx context.Context) (any, error) {
			// 1. Scan an empty collection inside the transaction to freeze its snapshot.
			initCount, err := users.CountDocuments(sessCtx, bson.D{})
			if err != nil {
				return nil, err
			}
			if initCount != 0 {
				t.Fatalf("expected empty collection initial count=0, got %d", initCount)
			}

			// 2. External committed insert appears after the snapshot was frozen.
			sub.seedDocument(t, "group-a", "app", "users", bson.D{
				{Key: "_id", Value: "phantom-exact"}, {Key: "role", Value: "member"},
			})

			// 3. Exact-_id find must return 0 docs.
			findCur, err := users.Find(sessCtx, bson.D{{Key: "_id", Value: "phantom-exact"}})
			if err != nil {
				return nil, err
			}
			var findDocs []bson.M
			if err := findCur.All(sessCtx, &findDocs); err != nil {
				return nil, err
			}
			if len(findDocs) != 0 {
				t.Fatalf("exact-_id find leaked phantom doc: %+v", findDocs)
			}

			// 4. Exact-_id count command must return 0.
			var countRes bson.M
			if err := client.Database("app").RunCommand(sessCtx, bson.D{
				{Key: "count", Value: "users"},
				{Key: "query", Value: bson.D{{Key: "_id", Value: "phantom-exact"}}},
			}).Decode(&countRes); err != nil {
				return nil, err
			}
			if countRes["n"] != int64(0) && countRes["n"] != int32(0) {
				t.Fatalf("exact-_id count leaked phantom doc: n=%+v", countRes["n"])
			}

			// 5. Exact-_id $match aggregate must return 0 docs.
			aggCur, err := users.Aggregate(sessCtx, mongo.Pipeline{
				{{Key: "$match", Value: bson.D{{Key: "_id", Value: "phantom-exact"}}}},
			})
			if err != nil {
				return nil, err
			}
			var aggDocs []bson.M
			if err := aggCur.All(sessCtx, &aggDocs); err != nil {
				return nil, err
			}
			if len(aggDocs) != 0 {
				t.Fatalf("exact-_id $match aggregate leaked phantom doc: %+v", aggDocs)
			}
			return nil, nil
		})
		if err != nil {
			t.Fatalf("WithTransaction exact-_id snapshot test failed: %v", err)
		}
	})

	t.Run("ScanBudgetExceeded_FailsClosedWithoutRetainingSnapshot", func(t *testing.T) {
		sub := newDriverMultiShardSubmitter()
		sub.setRoute("app", "users", "group-a", 1)
		for i := 1; i <= 5; i++ {
			sub.seedDocument(t, "group-a", "app", "users", bson.D{
				{Key: "_id", Value: "u" + string(rune('0'+i))},
				{Key: "role", Value: "member"},
			})
		}

		srv := NewServer()
		srv.ClusterSubmitter = sub
		srv.MaxFindScanDocuments = 3

		// Direct helper assertion: scanMultiShardTxnCollection fails closed before retaining snapshot or baselines.
		entry := &mongoActiveTxn{multiShard: true}
		if _, err := scanMultiShardTxnCollection(context.Background(), sub, entry, nil, "group-a", "app.users", srv.maxFindScanDocuments()); err == nil || !strings.Contains(err.Error(), "exceeded 3 documents") {
			t.Fatalf("expected scan-budget error for 5 docs with maxDocs=3, got %v", err)
		}
		if len(entry.multiShardColSnapshots) != 0 || len(entry.multiShardBaselines) != 0 {
			t.Fatalf("expected no retained snapshot or baselines on budget error, got snapshots=%d baselines=%d",
				len(entry.multiShardColSnapshots), len(entry.multiShardBaselines))
		}

		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("net.Listen: %v", err)
		}
		srvCtx, srvCancel := context.WithCancel(context.Background())
		go func() {
			for {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				go func(c net.Conn) {
					_ = srv.ServeConn(srvCtx, c)
				}(conn)
			}
		}()
		defer func() {
			srv.Close()
			srvCancel()
			_ = ln.Close()
		}()

		client, err := mongo.Connect(options.Client().
			ApplyURI("mongodb://" + ln.Addr().String()).
			SetDirect(true).
			SetServerSelectionTimeout(3 * time.Second))
		if err != nil {
			t.Fatalf("mongo.Connect: %v", err)
		}
		defer func() { _ = client.Disconnect(context.Background()) }()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		// Transactional non-exact find must fail closed with scan-budget error.
		sess1, err := client.StartSession()
		if err != nil {
			t.Fatalf("StartSession(find): %v", err)
		}
		defer sess1.EndSession(ctx)
		if err := sess1.StartTransaction(); err != nil {
			t.Fatalf("StartTransaction(find): %v", err)
		}
		findErr := mongo.WithSession(ctx, sess1, func(sessCtx context.Context) error {
			_, err := client.Database("app").Collection("users").Find(sessCtx, bson.D{{Key: "role", Value: "member"}})
			return err
		})
		if findErr == nil || !strings.Contains(findErr.Error(), "exceeded 3 documents") {
			t.Fatalf("expected transactional find scan-budget error, got %v", findErr)
		}

		// Transactional non-exact count must also fail closed with scan-budget error.
		sess2, err := client.StartSession()
		if err != nil {
			t.Fatalf("StartSession(count): %v", err)
		}
		defer sess2.EndSession(ctx)
		if err := sess2.StartTransaction(); err != nil {
			t.Fatalf("StartTransaction(count): %v", err)
		}
		countErr := mongo.WithSession(ctx, sess2, func(sessCtx context.Context) error {
			return client.Database("app").RunCommand(sessCtx, bson.D{
				{Key: "count", Value: "users"},
				{Key: "query", Value: bson.D{{Key: "role", Value: "member"}}},
			}).Err()
		})
		if countErr == nil || !strings.Contains(countErr.Error(), "exceeded 3 documents") {
			t.Fatalf("expected transactional count scan-budget error, got %v", countErr)
		}
	})

	t.Run("FailClosed_WithoutQueryProvider", func(t *testing.T) {
		sub := &driverMultiShardNoQuerySubmitter{testMultiShardSubmitter: newTestMultiShardSubmitter()}
		sub.setRoute("app", "users", "group-a", 1)

		client, cleanup := startDriverTestGatewayServer(t, sub)
		defer cleanup()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		sess, err := client.StartSession()
		if err != nil {
			t.Fatalf("StartSession: %v", err)
		}
		defer sess.EndSession(ctx)

		if err := sess.StartTransaction(); err != nil {
			t.Fatalf("StartTransaction: %v", err)
		}
		err = mongo.WithSession(ctx, sess, func(sessCtx context.Context) error {
			_, err := client.Database("app").Collection("users").UpdateMany(sessCtx,
				bson.D{{Key: "role", Value: "member"}},
				bson.D{{Key: "$set", Value: bson.D{{Key: "tier", Value: "gold"}}}},
			)
			return err
		})
		if err == nil {
			t.Fatalf("expected BadValue error when ClusterMultiShardQueryProvider is not implemented")
		}
		var cmdErr mongo.CommandError
		if !errors.As(err, &cmdErr) || cmdErr.Code != commandCodeBadValue {
			t.Fatalf("expected BadValue (code %d), got %v", commandCodeBadValue, err)
		}
	})
}

func TestDriverE2E_MultiGroupChangeStream_WatchUpdateLookupAndResumeAfterFailover(t *testing.T) {
	base := newTestMultiGroupChangeStreamSubmitter([]string{"group-a", "group-b"})
	sub := &driverMultiGroupChangeStreamSubmitter{testMultiGroupChangeStreamSubmitter: base}

	t0 := time.Unix(1730000000, 0).UTC()
	mkBSON := func(d bson.D) []byte {
		raw, err := bson.Marshal(d)
		if err != nil {
			t.Fatalf("marshal doc: %v", err)
		}
		return raw
	}

	// Seed 3 initial events across group-a and group-b with interleaved LSN/timestamps.
	sub.appendEvent("group-a", collections.ChangeEvent{
		Token:          collections.ChangeResumeToken{LSN: 10, OpIndex: 0},
		OperationType:  collections.ChangeOpInsert,
		Collection:     "app.users",
		DocumentID:     []byte("u1"),
		DocumentFormat: collections.DocumentFormatBSON,
		FullDocument:   mkBSON(bson.D{{Key: "_id", Value: "u1"}, {Key: "name", Value: "alice"}}),
		CommittedLSN:   10,
		ClusterTime:    t0.Add(1 * time.Millisecond),
	})
	sub.appendEvent("group-b", collections.ChangeEvent{
		Token:          collections.ChangeResumeToken{LSN: 11, OpIndex: 0},
		OperationType:  collections.ChangeOpUpdate,
		Collection:     "app.orders",
		DocumentID:     []byte("o1"),
		DocumentFormat: collections.DocumentFormatBSON,
		FullDocument:   mkBSON(bson.D{{Key: "_id", Value: "o1"}, {Key: "status", Value: "shipped"}}),
		CommittedLSN:   11,
		ClusterTime:    t0.Add(2 * time.Millisecond),
	})
	sub.appendEvent("group-a", collections.ChangeEvent{
		Token:          collections.ChangeResumeToken{LSN: 12, OpIndex: 0},
		OperationType:  collections.ChangeOpUpdate,
		Collection:     "app.users",
		DocumentID:     []byte("u1"),
		DocumentFormat: collections.DocumentFormatBSON,
		FullDocument:   mkBSON(bson.D{{Key: "_id", Value: "u1"}, {Key: "name", Value: "alice-v2"}}),
		CommittedLSN:   12,
		ClusterTime:    t0.Add(3 * time.Millisecond),
	})

	client, cleanup := startDriverTestGatewayServer(t, sub)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cs, err := client.Database("app").Watch(ctx, mongo.Pipeline{},
		options.ChangeStream().SetFullDocument(options.UpdateLookup))
	if err != nil {
		t.Fatalf("db.Watch: %v", err)
	}

	type observedEvent struct {
		opType   string
		coll     string
		fullName string
		fullStat string
	}
	readEvent := func(stream *mongo.ChangeStream) observedEvent {
		if !stream.Next(ctx) {
			t.Fatalf("expected next change event, got err=%v", stream.Err())
		}
		var doc bson.M
		if err := stream.Decode(&doc); err != nil {
			t.Fatalf("Decode change event: %v", err)
		}
		ev := observedEvent{
			opType: doc["operationType"].(string),
		}
		if ns, ok := doc["ns"].(bson.D); ok {
			for _, e := range ns {
				if e.Key == "coll" {
					ev.coll, _ = e.Value.(string)
				}
			}
		} else if nsM, ok := doc["ns"].(bson.M); ok {
			ev.coll, _ = nsM["coll"].(string)
		}
		if fd, ok := doc["fullDocument"].(bson.D); ok {
			for _, e := range fd {
				if e.Key == "name" {
					ev.fullName, _ = e.Value.(string)
				}
				if e.Key == "status" {
					ev.fullStat, _ = e.Value.(string)
				}
			}
		} else if fdM, ok := doc["fullDocument"].(bson.M); ok {
			ev.fullName, _ = fdM["name"].(string)
			ev.fullStat, _ = fdM["status"].(string)
		}
		return ev
	}

	ev1 := readEvent(cs)
	ev2 := readEvent(cs)
	ev3 := readEvent(cs)

	if ev1.opType != "insert" || ev1.coll != "users" || ev1.fullName != "alice" {
		t.Fatalf("unexpected ev1: %+v", ev1)
	}
	if ev2.opType != "update" || ev2.coll != "orders" || ev2.fullStat != "shipped" {
		t.Fatalf("unexpected ev2 (updateLookup fullDocument expected): %+v", ev2)
	}
	if ev3.opType != "update" || ev3.coll != "users" || ev3.fullName != "alice-v2" {
		t.Fatalf("unexpected ev3 (updateLookup fullDocument expected): %+v", ev3)
	}

	resumeToken := cs.ResumeToken()
	if len(resumeToken) == 0 {
		t.Fatalf("expected non-empty ResumeToken from official driver")
	}

	// Simulate stream disconnect + shard leader failover while new events commit on both shards.
	if err := cs.Close(ctx); err != nil {
		t.Fatalf("cs.Close: %v", err)
	}

	base.mu.Lock()
	base.failOnceGroup = "group-b"
	base.failOnceAtIdx = 0
	base.failOnceErr = ErrClusterTxnSteppedDown
	base.failTriggered = false
	base.mu.Unlock()

	sub.appendEvent("group-b", collections.ChangeEvent{
		Token:          collections.ChangeResumeToken{LSN: 13, OpIndex: 0},
		OperationType:  collections.ChangeOpUpdate,
		Collection:     "app.orders",
		DocumentID:     []byte("o1"),
		DocumentFormat: collections.DocumentFormatBSON,
		FullDocument:   mkBSON(bson.D{{Key: "_id", Value: "o1"}, {Key: "status", Value: "delivered"}}),
		CommittedLSN:   13,
		ClusterTime:    t0.Add(4 * time.Millisecond),
	})
	sub.appendEvent("group-a", collections.ChangeEvent{
		Token:          collections.ChangeResumeToken{LSN: 14, OpIndex: 0},
		OperationType:  collections.ChangeOpInsert,
		Collection:     "app.users",
		DocumentID:     []byte("u2"),
		DocumentFormat: collections.DocumentFormatBSON,
		FullDocument:   mkBSON(bson.D{{Key: "_id", Value: "u2"}, {Key: "name", Value: "bob"}}),
		CommittedLSN:   14,
		ClusterTime:    t0.Add(5 * time.Millisecond),
	})

	// Reopen with SetResumeAfter(resumeToken) and verify zero drops / zero duplicates.
	cs2, err := client.Database("app").Watch(ctx, mongo.Pipeline{},
		options.ChangeStream().
			SetFullDocument(options.UpdateLookup).
			SetResumeAfter(resumeToken))
	if err != nil {
		t.Fatalf("reopen db.Watch with SetResumeAfter: %v", err)
	}
	defer func() { _ = cs2.Close(context.Background()) }()

	ev4 := readEvent(cs2)
	ev5 := readEvent(cs2)

	if ev4.opType != "update" || ev4.coll != "orders" || ev4.fullStat != "delivered" {
		t.Fatalf("unexpected resumed ev4: %+v", ev4)
	}
	if ev5.opType != "insert" || ev5.coll != "users" || ev5.fullName != "bob" {
		t.Fatalf("unexpected resumed ev5: %+v", ev5)
	}

	// Verify group-b reconnected after simulated leader stepdown and fullDocument="updateLookup" was propagated.
	base.mu.Lock()
	defer base.mu.Unlock()
	if base.openCalls["group-b"] < 3 {
		t.Fatalf("expected group-b to be opened initially, reopened on resume, and reconnected after failover (>=3 opens), got %d", base.openCalls["group-b"])
	}
	for _, g := range []string{"group-a", "group-b"} {
		for _, fd := range base.openFullDocument[g] {
			if fd != "updateLookup" {
				t.Fatalf("expected fullDocument=updateLookup for %s, got %q", g, fd)
			}
		}
	}
}
