package mongogateway

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	treenativewire "github.com/snissn/gomap/TreeDB/nativewire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type bareClusterSubmitterOnly struct{}

func (bareClusterSubmitterOnly) SubmitCommandEntryV1(_ context.Context, _ []byte, _ treenativewire.ClusterRequestMetadata) (treenativewire.ClusterSubmitResult, error) {
	return treenativewire.ClusterSubmitResult{}, nil
}

type testSingleOwnerClusterSubmitter struct {
	mu          sync.RWMutex
	singleOwner bool
	leader      bool
	groupID     string
	leaderHint  string
	reason      string
	routes      map[string]string // "db.collection" -> groupID
}

func newTestSingleOwnerClusterSubmitter(groupID string, leader bool) *testSingleOwnerClusterSubmitter {
	return &testSingleOwnerClusterSubmitter{
		singleOwner: true,
		leader:      leader,
		groupID:     groupID,
		routes:      make(map[string]string),
	}
}

func (s *testSingleOwnerClusterSubmitter) setLeader(leader bool, hint, reason string) {
	s.mu.Lock()
	s.leader = leader
	s.leaderHint = hint
	s.reason = reason
	s.mu.Unlock()
}

func (s *testSingleOwnerClusterSubmitter) setSingleOwner(enabled bool) {
	s.mu.Lock()
	s.singleOwner = enabled
	s.mu.Unlock()
}

func (s *testSingleOwnerClusterSubmitter) setRoute(db, coll, groupID string) {
	s.mu.Lock()
	s.routes[db+"."+coll] = groupID
	s.mu.Unlock()
}

func (s *testSingleOwnerClusterSubmitter) SubmitCommandEntryV1(_ context.Context, _ []byte, _ treenativewire.ClusterRequestMetadata) (treenativewire.ClusterSubmitResult, error) {
	return treenativewire.ClusterSubmitResult{}, nil
}

func (s *testSingleOwnerClusterSubmitter) ClusterSingleOwnerStatus(_ context.Context) (ClusterSingleOwnerStatus, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return ClusterSingleOwnerStatus{
		SingleOwner: s.singleOwner,
		Leader:      s.leader,
		GroupID:     s.groupID,
		LeaderHint:  s.leaderHint,
		Reason:      s.reason,
	}, nil
}

func (s *testSingleOwnerClusterSubmitter) ClusterRoute(_ context.Context, req treenativewire.ClusterRouteRequest) (treenativewire.ClusterRouteTarget, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	gid := s.groupID
	if mapped, ok := s.routes[req.Database+"."+req.Collection]; ok {
		gid = mapped
	}
	return treenativewire.ClusterRouteTarget{
		GroupID: gid,
	}, nil
}

func mustMarshalTestDoc(tb testing.TB, d bson.D) wire.Document {
	tb.Helper()
	doc, err := marshalDocument(d)
	if err != nil {
		tb.Fatalf("marshalDocument: %v", err)
	}
	return doc
}

func testSessionDoc(seed byte) bson.D {
	id := make([]byte, 16)
	for i := range id {
		id[i] = seed + byte(i)
	}
	return bson.D{{Key: "id", Value: bson.Binary{Subtype: 4, Data: id}}}
}

func openClusterTestGatewayServer(tb testing.TB, historyEvents int, submitter treenativewire.ClusterSubmitter) (*Server, *collections.CollectionManager) {
	tb.Helper()
	db, err := backenddb.Open(backenddb.Options{
		Dir:                    tb.TempDir(),
		DisableBackgroundPrune: true,
	})
	if err != nil {
		tb.Fatalf("backenddb.Open: %v", err)
	}
	tb.Cleanup(func() { _ = db.Close() })

	mgr := collections.NewCollectionManager(db)
	if historyEvents > 0 {
		if err := mgr.EnableChangeStreamHistory(historyEvents); err != nil {
			tb.Fatalf("EnableChangeStreamHistory(%d): %v", historyEvents, err)
		}
	}
	srv := NewServer()
	srv.Collections = mgr
	srv.DefaultCollectionOptions = collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON}
	srv.ClusterSubmitter = submitter
	srv.ClusterCatalogVersion = func(context.Context) (uint64, error) { return 1, nil }
	return srv, mgr
}

func TestClusterSingleOwnerMultiDocTransactionCommitAndStepdown(t *testing.T) {
	ctx := context.Background()
	sub := newTestSingleOwnerClusterSubmitter("group-a", true)
	sub.setRoute("app", "accounts", "group-a")
	sub.setRoute("app", "ledger", "group-a")
	sub.setRoute("app", "remote", "group-b")

	server, mgr := openClusterTestGatewayServer(t, 0, sub)

	// Pre-create collections so transaction writes execute against existing collections.
	for _, collName := range []string{"app.accounts", "app.ledger", "app.remote"} {
		if _, err := mgr.CreateCollection(server.defaultCollectionMeta(collName)); err != nil {
			t.Fatalf("CreateCollection(%s): %v", collName, err)
		}
	}

	// 1. Multi-doc single-owner transaction commits cleanly across two collections in group-a.
	lsid1 := testSessionDoc(0x10)
	ins1 := mustMarshalTestDoc(t, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "acct-1"}, {Key: "balance", Value: int32(100)}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid1},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	})
	resp, err := server.DispatchClusterTransactionalCommand(ctx, "insert", ins1, nil, 1)
	if err != nil {
		t.Fatalf("txn1 insert accounts: %v", err)
	}
	assertOK(t, resp)

	ins2 := mustMarshalTestDoc(t, bson.D{
		{Key: "insert", Value: "ledger"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "entry-1"}, {Key: "delta", Value: int32(100)}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid1},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	resp, err = server.DispatchClusterTransactionalCommand(ctx, "insert", ins2, nil, 1)
	if err != nil {
		t.Fatalf("txn1 insert ledger: %v", err)
	}
	assertOK(t, resp)

	commit1 := mustMarshalTestDoc(t, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid1},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	resp, err = server.DispatchClusterTransactionalCommand(ctx, "commitTransaction", commit1, nil, 1)
	if err != nil {
		t.Fatalf("txn1 commitTransaction: %v", err)
	}
	assertOK(t, resp)

	readServer := NewServer()
	readServer.Collections = mgr
	// Verify both committed docs exist.
	for _, check := range []struct{ coll, id string }{{"accounts", "acct-1"}, {"ledger", "entry-1"}} {
		findResp := serveCommand(t, readServer, 50, bson.D{
			{Key: "find", Value: check.coll},
			{Key: "filter", Value: bson.D{{Key: "_id", Value: check.id}}},
			{Key: "$db", Value: "app"},
		})
		assertOK(t, findResp)
		vals, err := bson.Raw(findResp).Lookup("cursor", "firstBatch").Array().Values()
		if err != nil || len(vals) != 1 {
			t.Fatalf("expected app.%s/%s committed, got len=%d err=%v", check.coll, check.id, len(vals), err)
		}
	}

	// 2. Cross-shard write in same transaction fails closed (NotWritablePrimary for remote group).
	lsidCross := testSessionDoc(0x20)
	cross1 := mustMarshalTestDoc(t, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "acct-cross"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsidCross},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	})
	resp, err = server.DispatchClusterTransactionalCommand(ctx, "insert", cross1, nil, 2)
	if err != nil {
		t.Fatalf("cross1: %v", err)
	}
	assertOK(t, resp)

	cross2 := mustMarshalTestDoc(t, bson.D{
		{Key: "insert", Value: "remote"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "rem-1"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsidCross},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	resp, err = server.DispatchClusterTransactionalCommand(ctx, "insert", cross2, nil, 2)
	if err != nil {
		t.Fatalf("cross2: %v", err)
	}
	assertCommandError(t, resp, "NotWritablePrimary")

	abortCross := mustMarshalTestDoc(t, bson.D{
		{Key: "abortTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsidCross},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	resp, err = server.DispatchClusterTransactionalCommand(ctx, "abortTransaction", abortCross, nil, 2)
	if err != nil {
		t.Fatalf("abortCross: %v", err)
	}
	assertOK(t, resp)

	// 3. Leader stepdown before commitTransaction fails closed with TransactionCoordinatorSteppedDown (code 265)
	//    and aborts uncommitted local writes.
	lsid2 := testSessionDoc(0x30)
	stepIns := mustMarshalTestDoc(t, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "acct-stepdown"}, {Key: "balance", Value: int32(999)}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid2},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	})
	resp, err = server.DispatchClusterTransactionalCommand(ctx, "insert", stepIns, nil, 3)
	if err != nil {
		t.Fatalf("stepIns: %v", err)
	}
	assertOK(t, resp)

	// Step down primary before commit.
	sub.setLeader(false, "node-b", "leadership lost")

	stepCommit := mustMarshalTestDoc(t, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid2},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	resp, err = server.DispatchClusterTransactionalCommand(ctx, "commitTransaction", stepCommit, nil, 3)
	if err != nil {
		t.Fatalf("stepCommit: %v", err)
	}
	assertCommandError(t, resp, "TransactionCoordinatorSteppedDown")
	if code := bson.Raw(resp).Lookup("code").Int32(); code != mongoTxnCodeTransactionCoordinatorSteppedDown {
		t.Fatalf("stepdown commit code=%d want %d", code, mongoTxnCodeTransactionCoordinatorSteppedDown)
	}

	// Verify uncommitted doc was aborted and is NOT visible.
	findStepdown := serveCommand(t, readServer, 51, bson.D{
		{Key: "find", Value: "accounts"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "acct-stepdown"}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, findStepdown)
	stepVals, err := bson.Raw(findStepdown).Lookup("cursor", "firstBatch").Array().Values()
	if err != nil {
		t.Fatalf("findStepdown firstBatch: %v", err)
	}
	if len(stepVals) != 0 {
		t.Fatalf("expected acct-stepdown to be aborted after leader stepdown, but found %d docs", len(stepVals))
	}

	// 4. Starting a new transaction on a non-leader fails closed with NotWritablePrimary (code 10107).
	lsid3 := testSessionDoc(0x40)
	followerStart := mustMarshalTestDoc(t, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "acct-follower"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid3},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	})
	resp, err = server.DispatchClusterTransactionalCommand(ctx, "insert", followerStart, nil, 4)
	if err != nil {
		t.Fatalf("followerStart: %v", err)
	}
	assertCommandError(t, resp, "NotWritablePrimary")
	if code := bson.Raw(resp).Lookup("code").Int32(); code != commandCodeNotWritablePrimary {
		t.Fatalf("follower start code=%d want %d", code, commandCodeNotWritablePrimary)
	}

	// 5. Submitter explicitly declining SingleOwner preserves blanket BadValue rejection.
	sub.setSingleOwner(false)
	resp, err = server.DispatchClusterTransactionalCommand(ctx, "commitTransaction", stepCommit, nil, 3)
	if err != nil {
		t.Fatalf("declined commitTransaction: %v", err)
	}
	assertCommandError(t, resp, "BadValue")
}

func TestClusterChangeStreamFailoverContinuityAndHistoryLost(t *testing.T) {
	subA := newTestSingleOwnerClusterSubmitter("group-a", true)
	subB := newTestSingleOwnerClusterSubmitter("group-a", false)
	subC := newTestSingleOwnerClusterSubmitter("group-a", true)

	serverA, mgrA := openClusterTestGatewayServer(t, 64, subA)
	serverB, mgrB := openClusterTestGatewayServer(t, 64, subB)
	serverC, mgrC := openClusterTestGatewayServer(t, 2, subC)

	// Create collection on all 3 replicas in identical order.
	for _, mgr := range []*collections.CollectionManager{mgrA, mgrB, mgrC} {
		if _, err := mgr.CreateCollection(serverA.defaultCollectionMeta("app.events")); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
	}

	replicateInsert := func(id string, seq int32, targets ...*collections.CollectionManager) {
		t.Helper()
		rawDoc, err := bson.Marshal(bson.D{{Key: "_id", Value: id}, {Key: "seq", Value: seq}})
		if err != nil {
			t.Fatalf("bson.Marshal(%s): %v", id, err)
		}
		for _, m := range targets {
			c, err := m.OpenCollection("app.events")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			if _, err := c.Insert([]byte(id), rawDoc); err != nil {
				t.Fatalf("Insert(%s): %v", id, err)
			}
		}
	}

	// 1. Open $changeStream on follower nodeB -> fails closed with NotWritablePrimary (code 10107).
	followerOpen := serveCommand(t, serverB, 100, bson.D{
		{Key: "aggregate", Value: "events"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	assertCommandError(t, followerOpen, "NotWritablePrimary")
	if code := bson.Raw(followerOpen).Lookup("code").Int32(); code != commandCodeNotWritablePrimary {
		t.Fatalf("follower $changeStream code=%d want %d", code, commandCodeNotWritablePrimary)
	}

	// 2. Open $changeStream on primary nodeA.
	openResp := serveCommand(t, serverA, 101, bson.D{
		{Key: "aggregate", Value: "events"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, openResp)
	cursorDoc := bson.Raw(openResp).Lookup("cursor").Document()
	cursorID := cursorDoc.Lookup("id").Int64()
	if cursorID == 0 {
		t.Fatal("expected non-zero changeStream cursor id on cluster primary")
	}

	// Replicate 3 writes across nodeA, nodeB, nodeC.
	replicateInsert("ev-1", 1, mgrA, mgrB, mgrC)
	replicateInsert("ev-2", 2, mgrA, mgrB, mgrC)
	replicateInsert("ev-3", 3, mgrA, mgrB, mgrC)

	// Read first 2 events from nodeA and capture resume token after ev-2.
	gmResp := serveCommand(t, serverA, 102, bson.D{
		{Key: "getMore", Value: cursorID},
		{Key: "collection", Value: "events"},
		{Key: "batchSize", Value: int32(2)},
		{Key: "maxTimeMS", Value: int32(250)},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, gmResp)
	gmCursor := bson.Raw(gmResp).Lookup("cursor").Document()
	nextBatch := gmCursor.Lookup("nextBatch").Array()
	batchVals, err := nextBatch.Values()
	if err != nil {
		t.Fatalf("nextBatch.Values: %v", err)
	}
	if len(batchVals) != 2 {
		t.Fatalf("first getMore batch len=%d want 2", len(batchVals))
	}
	if got := batchVals[0].Document().Lookup("documentKey", "_id").StringValue(); got != "ev-1" {
		t.Fatalf("event[0] _id=%q want ev-1", got)
	}
	if got := batchVals[1].Document().Lookup("documentKey", "_id").StringValue(); got != "ev-2" {
		t.Fatalf("event[1] _id=%q want ev-2", got)
	}
	resumeTokHex := gmCursor.Lookup("postBatchResumeToken", "_data").StringValue()
	if resumeTokHex == "" {
		t.Fatal("expected non-empty postBatchResumeToken after ev-2")
	}

	// 3. Failover: nodeA steps down, nodeB becomes primary.
	subA.setLeader(false, "node-b", "raft leader stepdown")
	subB.setLeader(true, "", "")

	// Existing cursor on stepped-down nodeA fails closed with NotWritablePrimary (code 10107).
	stepdownGM := serveCommand(t, serverA, 103, bson.D{
		{Key: "getMore", Value: cursorID},
		{Key: "collection", Value: "events"},
		{Key: "maxTimeMS", Value: int32(100)},
		{Key: "$db", Value: "app"},
	})
	assertCommandError(t, stepdownGM, "NotWritablePrimary")
	if code := bson.Raw(stepdownGM).Lookup("code").Int32(); code != commandCodeNotWritablePrimary {
		t.Fatalf("stepdown getMore code=%d want %d", code, commandCodeNotWritablePrimary)
	}

	// New primary nodeB commits ev-4 (and nodeC also advances past its 2-event retention window).
	replicateInsert("ev-4", 4, mgrB, mgrC)
	replicateInsert("ev-5", 5, mgrC)

	// 4. Client reconnects to newly elected primary nodeB with resumeAfter: tok2 -> receives ev-3 and ev-4 without loss.
	resumeResp := serveCommand(t, serverB, 104, bson.D{
		{Key: "aggregate", Value: "events"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{
			{Key: "resumeAfter", Value: bson.D{{Key: "_data", Value: resumeTokHex}}},
		}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resumeResp)
	resumeCursor := bson.Raw(resumeResp).Lookup("cursor").Document()
	firstBatchVals, err := resumeCursor.Lookup("firstBatch").Array().Values()
	if err != nil {
		t.Fatalf("resume firstBatch.Values: %v", err)
	}
	if len(firstBatchVals) != 2 {
		t.Fatalf("resumed firstBatch len=%d want 2 (ev-3, ev-4)", len(firstBatchVals))
	}
	if got := firstBatchVals[0].Document().Lookup("documentKey", "_id").StringValue(); got != "ev-3" {
		t.Fatalf("resumed[0] _id=%q want ev-3", got)
	}
	if got := firstBatchVals[1].Document().Lookup("documentKey", "_id").StringValue(); got != "ev-4" {
		t.Fatalf("resumed[1] _id=%q want ev-4", got)
	}

	// 5. Resuming with truncated history on nodeC fails closed with ChangeStreamHistoryLost (code 286).
	lostResp := serveCommand(t, serverC, 105, bson.D{
		{Key: "aggregate", Value: "events"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{
			{Key: "resumeAfter", Value: bson.D{{Key: "_data", Value: resumeTokHex}}},
		}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	assertCommandError(t, lostResp, "ChangeStreamHistoryLost")
	if code := bson.Raw(lostResp).Lookup("code").Int32(); code != commandCodeChangeStreamHistoryLost {
		t.Fatalf("truncated history code=%d want %d", code, commandCodeChangeStreamHistoryLost)
	}

	// 6. Blanket fail-closed when submitter does not implement single-owner/admission
	//    or when s.Collections is nil.
	bareSub := &bareClusterSubmitterOnly{}
	mockServer, _ := openClusterTestGatewayServer(t, 16, bareSub)
	mockResp := serveCommand(t, mockServer, 106, bson.D{
		{Key: "aggregate", Value: "events"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	assertCommandError(t, mockResp, "BadValue")

	nilCollServer := NewServer()
	nilCollServer.ClusterSubmitter = subA
	nilCollResp := serveCommand(t, nilCollServer, 107, bson.D{
		{Key: "aggregate", Value: "events"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	assertCommandError(t, nilCollResp, "BadValue")
}

func BenchmarkClusterSingleOwnerTxnCommit(b *testing.B) {
	ctx := context.Background()
	sub := newTestSingleOwnerClusterSubmitter("group-a", true)
	sub.setRoute("app", "bench_txns", "group-a")
	server, mgr := openClusterTestGatewayServer(b, 0, sub)

	if _, err := mgr.CreateCollection(server.defaultCollectionMeta("app.bench_txns")); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}

	lsid := testSessionDoc(0x55)
	var seq atomic.Int64

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		n := seq.Add(1)
		ins := mustMarshalTestDoc(b, bson.D{
			{Key: "insert", Value: "bench_txns"},
			{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: fmt.Sprintf("k-%d", n)}, {Key: "v", Value: n}}}},
			{Key: "$db", Value: "app"},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: n},
			{Key: "startTransaction", Value: true},
			{Key: "autocommit", Value: false},
		})
		resp, err := server.DispatchClusterTransactionalCommand(ctx, "insert", ins, nil, 1)
		if err != nil || !commandResponseOK(resp) {
			b.Fatalf("insert failed: err=%v resp=%v", err, bson.Raw(resp))
		}
		commit := mustMarshalTestDoc(b, bson.D{
			{Key: "commitTransaction", Value: int32(1)},
			{Key: "$db", Value: "admin"},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: n},
			{Key: "autocommit", Value: false},
		})
		resp, err = server.DispatchClusterTransactionalCommand(ctx, "commitTransaction", commit, nil, 1)
		if err != nil || !commandResponseOK(resp) {
			b.Fatalf("commitTransaction failed: err=%v resp=%v", err, bson.Raw(resp))
		}
	}
}

func BenchmarkClusterChangeStreamDispatch(b *testing.B) {
	sub := newTestSingleOwnerClusterSubmitter("group-a", true)
	sub.setRoute("app", "bench_cs", "group-a")
	server, mgr := openClusterTestGatewayServer(b, 4096, sub)

	if _, err := mgr.CreateCollection(server.defaultCollectionMeta("app.bench_cs")); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}

	openCmd := mustMarshalTestDoc(b, bson.D{
		{Key: "aggregate", Value: "bench_cs"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	stageDoc := mustMarshalTestDoc(b, bson.D{{Key: "$changeStream", Value: bson.D{}}})
	openResp, err := server.changeStreamAggregateResponse(context.Background(), openCmd, []wire.Document{stageDoc}, 0)
	if err != nil || !commandResponseOK(openResp) {
		b.Fatalf("open $changeStream failed: err=%v resp=%v", err, bson.Raw(openResp))
	}
	cursorID := bson.Raw(openResp).Lookup("cursor", "id").Int64()
	coll, err := mgr.OpenCollection("app.bench_cs")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := fmt.Sprintf("cs-%d", i)
		rawDoc, err := bson.Marshal(bson.D{{Key: "_id", Value: id}, {Key: "v", Value: int32(i)}})
		if err != nil {
			b.Fatalf("bson.Marshal: %v", err)
		}
		if _, err := coll.Insert([]byte(id), rawDoc); err != nil {
			b.Fatalf("Insert: %v", err)
		}
		resp, handled, err := server.changeStreamGetMoreResponse(context.Background(), cursorID, "app.bench_cs", 0, 1, 100, true)
		if err != nil || !handled || !commandResponseOK(resp) {
			b.Fatalf("changeStreamGetMoreResponse: handled=%v err=%v resp=%v", handled, err, bson.Raw(resp))
		}
	}
}
