package mongogateway

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	treenativewire "github.com/snissn/gomap/TreeDB/nativewire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type bareClusterSubmitterOnly struct{}

func (bareClusterSubmitterOnly) SubmitCommandEntryV1(_ context.Context, _ []byte, _ treenativewire.ClusterRequestMetadata) (treenativewire.ClusterSubmitResult, error) {
	return treenativewire.ClusterSubmitResult{}, nil
}

// admissionOnlyClusterSubmitter implements ClusterAdmissionProvider and
// ClusterRouteProvider WITHOUT implementing ClusterSingleOwnerProvider.
// Single-owner transactions and $changeStream must fail closed on it so a
// leader of group A can never authorize statements routed to group B.
type admissionOnlyClusterSubmitter struct {
	leader  bool
	groupID string
}

func (a *admissionOnlyClusterSubmitter) SubmitCommandEntryV1(_ context.Context, _ []byte, _ treenativewire.ClusterRequestMetadata) (treenativewire.ClusterSubmitResult, error) {
	return treenativewire.ClusterSubmitResult{}, nil
}

func (a *admissionOnlyClusterSubmitter) ClusterAdmissionStatus(_ context.Context) (treenativewire.ClusterAdmissionStatus, error) {
	return treenativewire.ClusterAdmissionStatus{
		Leader: a.leader,
	}, nil
}

func (a *admissionOnlyClusterSubmitter) ClusterRoute(_ context.Context, _ treenativewire.ClusterRouteRequest) (treenativewire.ClusterRouteTarget, error) {
	return treenativewire.ClusterRouteTarget{GroupID: a.groupID}, nil
}

type recordedClusterTxnCommit struct {
	groupID      string
	expectedTerm uint64
	writes       []ClusterTxnWrite
}

type testSingleOwnerClusterSubmitter struct {
	mu                sync.RWMutex
	singleOwner       bool
	leader            bool
	groupID           string
	term              uint64
	leaderHint        string
	reason            string
	databaseWideOwned bool
	ownsDatabase      func(string) bool
	commitErr         error
	routes            map[string]string // "db.collection" -> groupID
	replicas          []*collections.CollectionManager
	replicatedCommits []recordedClusterTxnCommit
}

func newTestSingleOwnerClusterSubmitter(groupID string, leader bool) *testSingleOwnerClusterSubmitter {
	return &testSingleOwnerClusterSubmitter{
		singleOwner: true,
		leader:      leader,
		groupID:     groupID,
		term:        1,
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

func (s *testSingleOwnerClusterSubmitter) setTerm(term uint64) {
	s.mu.Lock()
	s.term = term
	s.mu.Unlock()
}

func (s *testSingleOwnerClusterSubmitter) setSingleOwner(enabled bool) {
	s.mu.Lock()
	s.singleOwner = enabled
	s.mu.Unlock()
}

func (s *testSingleOwnerClusterSubmitter) setGroupID(groupID string) {
	s.mu.Lock()
	s.groupID = groupID
	s.mu.Unlock()
}

func (s *testSingleOwnerClusterSubmitter) setRoute(db, coll, groupID string) {
	s.mu.Lock()
	s.routes[db+"."+coll] = groupID
	s.mu.Unlock()
}

func (s *testSingleOwnerClusterSubmitter) addReplica(mgr *collections.CollectionManager) {
	s.mu.Lock()
	s.replicas = append(s.replicas, mgr)
	s.mu.Unlock()
}

func (s *testSingleOwnerClusterSubmitter) snapshotReplicatedCommits() []recordedClusterTxnCommit {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]recordedClusterTxnCommit, len(s.replicatedCommits))
	copy(out, s.replicatedCommits)
	return out
}

func (s *testSingleOwnerClusterSubmitter) SubmitCommandEntryV1(_ context.Context, _ []byte, _ treenativewire.ClusterRequestMetadata) (treenativewire.ClusterSubmitResult, error) {
	return treenativewire.ClusterSubmitResult{}, nil
}

func (s *testSingleOwnerClusterSubmitter) setDatabaseWideOwned(owned bool) {
	s.mu.Lock()
	s.databaseWideOwned = owned
	s.mu.Unlock()
}

func (s *testSingleOwnerClusterSubmitter) setOwnsDatabase(fn func(string) bool) {
	s.mu.Lock()
	s.ownsDatabase = fn
	s.mu.Unlock()
}

func (s *testSingleOwnerClusterSubmitter) setCommitErr(err error) {
	s.mu.Lock()
	s.commitErr = err
	s.mu.Unlock()
}

func (s *testSingleOwnerClusterSubmitter) ClusterSingleOwnerStatus(_ context.Context) (ClusterSingleOwnerStatus, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return ClusterSingleOwnerStatus{
		SingleOwner:       s.singleOwner,
		Leader:            s.leader,
		GroupID:           s.groupID,
		Term:              s.term,
		LeaderHint:        s.leaderHint,
		Reason:            s.reason,
		DatabaseWideOwned: s.databaseWideOwned,
		OwnsDatabase:      s.ownsDatabase,
	}, nil
}

func (s *testSingleOwnerClusterSubmitter) SubmitReplicatedTransaction(ctx context.Context, groupID string, expectedTerm uint64, tx *collections.Transaction, writes []ClusterTxnWrite) error {
	s.mu.Lock()
	if !s.singleOwner || !s.leader || s.groupID == "" || groupID != s.groupID || (expectedTerm != 0 && expectedTerm != s.term) {
		s.mu.Unlock()
		return ErrClusterTxnSteppedDown
	}
	if s.commitErr != nil {
		err := s.commitErr
		s.mu.Unlock()
		return err
	}
	replicas := append([]*collections.CollectionManager(nil), s.replicas...)
	s.mu.Unlock()

	if err := tx.Commit(ctx); err != nil {
		return err
	}
	for _, replica := range replicas {
		if err := applyClusterTxnWritesToManager(ctx, replica, writes); err != nil {
			return fmt.Errorf("replicate txn writes to follower: %w", err)
		}
	}

	copiedWrites := make([]ClusterTxnWrite, len(writes))
	for i, w := range writes {
		copiedWrites[i] = ClusterTxnWrite{
			Collection: w.Collection,
			DocumentID: append([]byte(nil), w.DocumentID...),
			Document:   append([]byte(nil), w.Document...),
			Op:         w.Op,
		}
	}
	s.mu.Lock()
	s.replicatedCommits = append(s.replicatedCommits, recordedClusterTxnCommit{
		groupID:      groupID,
		expectedTerm: expectedTerm,
		writes:       copiedWrites,
	})
	s.mu.Unlock()
	return nil
}

func applyClusterTxnWritesToManager(ctx context.Context, mgr *collections.CollectionManager, writes []ClusterTxnWrite) error {
	if len(writes) == 0 {
		return nil
	}
	rtx, err := mgr.BeginTransaction(collections.TransactionOptions{})
	if err != nil {
		return err
	}
	for _, w := range writes {
		switch w.Op {
		case ClusterTxnWriteInsert:
			if _, err := rtx.Insert(w.Collection, w.DocumentID, w.Document); err != nil {
				_ = rtx.Abort()
				return err
			}
		case ClusterTxnWritePut:
			replaced, err := rtx.Replace(w.Collection, w.DocumentID, w.Document)
			if err != nil {
				_ = rtx.Abort()
				return err
			}
			if !replaced {
				if _, err := rtx.Insert(w.Collection, w.DocumentID, w.Document); err != nil {
					_ = rtx.Abort()
					return err
				}
			}
		case ClusterTxnWriteUpdate:
			doc := w.Document
			if _, _, err := rtx.Update(w.Collection, w.DocumentID, func([]byte) ([]byte, bool, error) {
				return doc, true, nil
			}); err != nil {
				_ = rtx.Abort()
				return err
			}
		case ClusterTxnWriteDelete:
			if _, err := rtx.Delete(w.Collection, w.DocumentID); err != nil {
				_ = rtx.Abort()
				return err
			}
		default:
			_ = rtx.Abort()
			return fmt.Errorf("unknown cluster txn write op %d", w.Op)
		}
	}
	return rtx.Commit(ctx)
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
	sub := newTestSingleOwnerClusterSubmitter("group-a", true)
	sub.setTerm(7)
	sub.setRoute("app", "accounts", "group-a")
	sub.setRoute("app", "ledger", "group-a")
	sub.setRoute("app", "remote", "group-b")

	replicaSub := newTestSingleOwnerClusterSubmitter("group-a", false)
	replicaSub.setTerm(7)
	replicaSub.setRoute("app", "accounts", "group-a")
	replicaSub.setRoute("app", "ledger", "group-a")
	replicaSub.setRoute("app", "remote", "group-b")

	server, mgr := openClusterTestGatewayServer(t, 0, sub)
	replicaServer, replicaMgr := openClusterTestGatewayServer(t, 0, replicaSub)
	sub.addReplica(replicaMgr)

	// Pre-create collections on leader and replica so transaction writes execute against existing collections.
	for _, targetMgr := range []*collections.CollectionManager{mgr, replicaMgr} {
		for _, collName := range []string{"app.accounts", "app.ledger", "app.remote"} {
			if _, err := targetMgr.CreateCollection(server.defaultCollectionMeta(collName)); err != nil {
				t.Fatalf("CreateCollection(%s): %v", collName, err)
			}
		}
	}

	// 1. Multi-doc single-owner transaction commits cleanly via real Mongo wire path
	//    (serveCommand -> handleOpMsgInto -> commandResponse) across two collections in group-a,
	//    including an in-transaction find + update, and replicates to the follower manager.
	lsid1 := testSessionDoc(0x10)
	resp := serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "acct-1"}, {Key: "balance", Value: int32(100)}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid1},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, resp)

	resp = serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "ledger"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "entry-1"}, {Key: "delta", Value: int32(100)}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid1},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, resp)

	// Transactional find must go through commandResponse -> dispatchTransactionalCommand and see uncommitted writes.
	txnFindResp := serveCommand(t, server, 3, bson.D{
		{Key: "find", Value: "accounts"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "acct-1"}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid1},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, txnFindResp)
	txnFindVals, err := bson.Raw(txnFindResp).Lookup("cursor", "firstBatch").Array().Values()
	if err != nil || len(txnFindVals) != 1 {
		t.Fatalf("expected in-txn find to see uncommitted acct-1, got len=%d err=%v", len(txnFindVals), err)
	}

	// Update inside the same transaction to verify update mutations are also replicated.
	resp = serveCommand(t, server, 4, bson.D{
		{Key: "update", Value: "accounts"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "acct-1"}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "balance", Value: int32(150)}}}}},
		}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid1},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, resp)

	resp = serveCommand(t, server, 5, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid1},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, resp)

	// Verify SubmitReplicatedTransaction was invoked with exact groupID, expectedTerm, and staged writes.
	commits := sub.snapshotReplicatedCommits()
	if len(commits) != 1 {
		t.Fatalf("expected 1 replicated txn commit, got %d", len(commits))
	}
	if commits[0].groupID != "group-a" || commits[0].expectedTerm != 7 {
		t.Fatalf("replicated commit group=%q term=%d want group-a term=7", commits[0].groupID, commits[0].expectedTerm)
	}
	if len(commits[0].writes) != 3 {
		t.Fatalf("replicated commit writes=%d want 3 (insert accounts, insert ledger, update accounts)", len(commits[0].writes))
	}
	if commits[0].writes[0].Op != ClusterTxnWritePut || commits[0].writes[1].Op != ClusterTxnWritePut || commits[0].writes[2].Op != ClusterTxnWriteUpdate {
		t.Fatalf("replicated commit write ops=[%d,%d,%d] want [Put(%d),Put(%d),Update(%d)]",
			commits[0].writes[0].Op, commits[0].writes[1].Op, commits[0].writes[2].Op,
			ClusterTxnWritePut, ClusterTxnWritePut, ClusterTxnWriteUpdate)
	}

	// Verify both committed docs exist on BOTH the original leader and the promoted replica after failover.
	readServer := NewServer()
	readServer.Collections = mgr
	replicaReadServer := NewServer()
	replicaReadServer.Collections = replicaMgr
	for _, pair := range []struct {
		name string
		srv  *Server
	}{{"leader", readServer}, {"replica", replicaReadServer}} {
		acctResp := serveCommand(t, pair.srv, 50, bson.D{
			{Key: "find", Value: "accounts"},
			{Key: "filter", Value: bson.D{{Key: "_id", Value: "acct-1"}}},
			{Key: "$db", Value: "app"},
		})
		assertOK(t, acctResp)
		vals, err := bson.Raw(acctResp).Lookup("cursor", "firstBatch").Array().Values()
		if err != nil || len(vals) != 1 {
			t.Fatalf("%s: expected app.accounts/acct-1 committed, got len=%d err=%v", pair.name, len(vals), err)
		}
		if bal := vals[0].Document().Lookup("balance").Int32(); bal != 150 {
			t.Fatalf("%s: acct-1 balance=%d want 150", pair.name, bal)
		}

		ledgerResp := serveCommand(t, pair.srv, 51, bson.D{
			{Key: "find", Value: "ledger"},
			{Key: "filter", Value: bson.D{{Key: "_id", Value: "entry-1"}}},
			{Key: "$db", Value: "app"},
		})
		assertOK(t, ledgerResp)
		lvals, err := bson.Raw(ledgerResp).Lookup("cursor", "firstBatch").Array().Values()
		if err != nil || len(lvals) != 1 {
			t.Fatalf("%s: expected app.ledger/entry-1 committed, got len=%d err=%v", pair.name, len(lvals), err)
		}
	}

	// 2. Cross-shard write in same transaction fails closed (NotWritablePrimary for remote group).
	lsidCross := testSessionDoc(0x20)
	resp = serveCommand(t, server, 10, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "acct-cross"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsidCross},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, resp)

	resp = serveCommand(t, server, 11, bson.D{
		{Key: "insert", Value: "remote"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "rem-1"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsidCross},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	assertCommandError(t, resp, "NotWritablePrimary")

	resp = serveCommand(t, server, 12, bson.D{
		{Key: "abortTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsidCross},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, resp)

	// 3. Leader stepdown before commitTransaction fails closed with TransactionCoordinatorSteppedDown (code 265),
	//    aborts uncommitted local writes, and failover to promoted replica preserves only the committed txn.
	lsid2 := testSessionDoc(0x30)
	resp = serveCommand(t, server, 20, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "acct-stepdown"}, {Key: "balance", Value: int32(999)}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid2},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, resp)

	// Failover: old primary steps down, replica is promoted to leader at term 8.
	sub.setLeader(false, "node-b", "leadership lost")
	replicaSub.setTerm(8)
	replicaSub.setLeader(true, "", "")

	stepCommitDoc := bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid2},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}
	resp = serveCommand(t, server, 21, stepCommitDoc)
	assertCommandError(t, resp, "TransactionCoordinatorSteppedDown")
	if code := bson.Raw(resp).Lookup("code").Int32(); code != mongoTxnCodeTransactionCoordinatorSteppedDown {
		t.Fatalf("stepdown commit code=%d want %d", code, mongoTxnCodeTransactionCoordinatorSteppedDown)
	}

	// Verify uncommitted doc was aborted on old primary and never replicated to promoted replica.
	for _, srv := range []*Server{readServer, replicaReadServer} {
		findStepdown := serveCommand(t, srv, 52, bson.D{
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
	}

	// Promoted replica can also read the committed txn1 via a new transaction on term 8.
	lsidReplica := testSessionDoc(0x35)
	replicaTxnFind := serveCommand(t, replicaServer, 53, bson.D{
		{Key: "find", Value: "accounts"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "acct-1"}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsidReplica},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, replicaTxnFind)
	rVals, err := bson.Raw(replicaTxnFind).Lookup("cursor", "firstBatch").Array().Values()
	if err != nil || len(rVals) != 1 || rVals[0].Document().Lookup("balance").Int32() != 150 {
		t.Fatalf("promoted replica txn find after failover: len=%d err=%v", len(rVals), err)
	}
	assertOK(t, serveCommand(t, replicaServer, 54, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsidReplica},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))

	// 4. Starting a new transaction on a non-leader fails closed with NotWritablePrimary (code 10107).
	lsid3 := testSessionDoc(0x40)
	resp = serveCommand(t, server, 30, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "acct-follower"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid3},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	})
	assertCommandError(t, resp, "NotWritablePrimary")
	if code := bson.Raw(resp).Lookup("code").Int32(); code != commandCodeNotWritablePrimary {
		t.Fatalf("follower start code=%d want %d", code, commandCodeNotWritablePrimary)
	}

	// 5. Submitter explicitly declining SingleOwner preserves blanket BadValue rejection.
	sub.setSingleOwner(false)
	resp = serveCommand(t, server, 31, stepCommitDoc)
	assertCommandError(t, resp, "BadValue")

	// 6. Submitter returning SingleOwner=true with an empty GroupID fails closed with BadValue.
	sub.setSingleOwner(true)
	sub.setLeader(true, "", "")
	sub.setGroupID("")
	resp = serveCommand(t, server, 32, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "acct-empty-gid"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: testSessionDoc(0x41)},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	})
	assertCommandError(t, resp, "BadValue")

	// 7. Admission-only submitter (without ClusterSingleOwnerProvider) fails closed with BadValue
	//    even when ClusterAdmissionStatus reports Leader=true.
	admSub := &admissionOnlyClusterSubmitter{leader: true, groupID: "group-b"}
	admServer, _ := openClusterTestGatewayServer(t, 0, admSub)
	admResp := serveCommand(t, admServer, 33, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "acct-adm-only"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: testSessionDoc(0x42)},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	})
	assertCommandError(t, admResp, "BadValue")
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

	// 6. Blanket fail-closed when submitter does not implement ClusterSingleOwnerProvider
	//    (bare submitter or admission-only submitter), returns empty GroupID, or s.Collections is nil.
	bareSub := &bareClusterSubmitterOnly{}
	mockServer, _ := openClusterTestGatewayServer(t, 16, bareSub)
	mockResp := serveCommand(t, mockServer, 106, bson.D{
		{Key: "aggregate", Value: "events"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	assertCommandError(t, mockResp, "BadValue")

	admSub := &admissionOnlyClusterSubmitter{leader: true, groupID: "group-b"}
	admServer, _ := openClusterTestGatewayServer(t, 16, admSub)
	admResp := serveCommand(t, admServer, 107, bson.D{
		{Key: "aggregate", Value: "events"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	assertCommandError(t, admResp, "BadValue")

	emptyGidSub := newTestSingleOwnerClusterSubmitter("", true)
	emptyGidServer, _ := openClusterTestGatewayServer(t, 16, emptyGidSub)
	emptyGidResp := serveCommand(t, emptyGidServer, 108, bson.D{
		{Key: "aggregate", Value: "events"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	assertCommandError(t, emptyGidResp, "BadValue")

	nilCollServer := NewServer()
	nilCollServer.ClusterSubmitter = subA
	nilCollResp := serveCommand(t, nilCollServer, 109, bson.D{
		{Key: "aggregate", Value: "events"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	assertCommandError(t, nilCollResp, "BadValue")
}

func BenchmarkClusterSingleOwnerTxnCommit(b *testing.B) {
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
		resp := serveCommand(b, server, int32(n*2), bson.D{
			{Key: "insert", Value: "bench_txns"},
			{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: fmt.Sprintf("k-%d", n)}, {Key: "v", Value: n}}}},
			{Key: "$db", Value: "app"},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: n},
			{Key: "startTransaction", Value: true},
			{Key: "autocommit", Value: false},
		})
		if !commandResponseOK(resp) {
			b.Fatalf("insert failed: resp=%v", bson.Raw(resp))
		}
		resp = serveCommand(b, server, int32(n*2+1), bson.D{
			{Key: "commitTransaction", Value: int32(1)},
			{Key: "$db", Value: "admin"},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: n},
			{Key: "autocommit", Value: false},
		})
		if !commandResponseOK(resp) {
			b.Fatalf("commitTransaction failed: resp=%v", bson.Raw(resp))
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

func TestClusterSingleOwnerTxnAmbiguousCommitOutcome(t *testing.T) {
	cases := []struct {
		name      string
		commitErr error
	}{
		{
			name: "NativeWireErrorErrCommitAmbiguous",
			commitErr: &treenativewire.WireError{
				Code:      iwire.ErrCommitAmbiguous,
				Retryable: true,
				Message:   "replicated commit outcome unknown",
			},
		},
		{
			name: "NativeProtocolErrorErrCommitAmbiguous",
			commitErr: &iwire.ProtocolError{
				Code:   iwire.ErrCommitAmbiguous,
				Reason: "consensus commit response lost",
			},
		},
		{
			name:      "CollectionsErrCommitAmbiguous",
			commitErr: fmt.Errorf("replicated commit uncertain: %w", collections.ErrCommitAmbiguous),
		},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sub := newTestSingleOwnerClusterSubmitter("group-a", true)
			sub.setCommitErr(tc.commitErr)
			server, mgr := openClusterTestGatewayServer(t, 0, sub)
			if _, err := mgr.CreateCollection(server.defaultCollectionMeta("app.items")); err != nil {
				t.Fatalf("CreateCollection(app.items): %v", err)
			}

			lsid := testSessionDoc(byte(0x70 + i))
			txnNum := int64(1)

			insResp := serveCommand(t, server, 1, bson.D{
				{Key: "insert", Value: "items"},
				{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "k1"}, {Key: "v", Value: int32(1)}}}},
				{Key: "lsid", Value: lsid},
				{Key: "txnNumber", Value: txnNum},
				{Key: "startTransaction", Value: true},
				{Key: "autocommit", Value: false},
				{Key: "$db", Value: "app"},
			})
			assertOK(t, insResp)

			commitCmd := bson.D{
				{Key: "commitTransaction", Value: int32(1)},
				{Key: "lsid", Value: lsid},
				{Key: "txnNumber", Value: txnNum},
				{Key: "autocommit", Value: false},
				{Key: "$db", Value: "admin"},
			}
			firstCommit := serveCommand(t, server, 2, commitCmd)
			assertCommandError(t, firstCommit, "InternalError")
			assertHasErrorLabel(t, bson.Raw(firstCommit), "UnknownTransactionCommitResult")

			// Subsequent commitTransaction retry must preserve the ambiguous outcome
			// and NOT return NoSuchTransaction (which would happen if the txn were marked aborted).
			retryCommit := serveCommand(t, server, 3, commitCmd)
			assertCommandError(t, retryCommit, "InternalError")
			if codeName := bson.Raw(retryCommit).Lookup("codeName").StringValue(); codeName == "NoSuchTransaction" {
				t.Fatalf("retry commitTransaction returned NoSuchTransaction; ambiguous outcome was lost: %v", bson.Raw(retryCommit))
			}
			assertHasErrorLabel(t, bson.Raw(retryCommit), "UnknownTransactionCommitResult")
		})
	}
}

func TestClusterChangeStreamDatabaseWideOwnership(t *testing.T) {
	sub := newTestSingleOwnerClusterSubmitter("group-a", true)
	server, mgr := openClusterTestGatewayServer(t, 16, sub)

	dbWideCmd := func(dbName string) bson.D {
		return bson.D{
			{Key: "aggregate", Value: int32(1)},
			{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
			{Key: "cursor", Value: bson.D{}},
			{Key: "$db", Value: dbName},
		}
	}

	// 1. Default status (DatabaseWideOwned=false, OwnsDatabase=nil) fails closed with BadValue.
	defaultResp := serveCommand(t, server, 1, dbWideCmd("app"))
	assertCommandError(t, defaultResp, "BadValue")
	if msg := bson.Raw(defaultResp).Lookup("errmsg").StringValue(); !strings.Contains(msg, "database-wide $changeStream requires verified single-owner database locality") {
		t.Fatalf("unexpected default db-wide errmsg=%q", msg)
	}

	// 2. OwnsDatabase callback denies multi-group database and admits verified single-owner database.
	sub.setOwnsDatabase(func(dbName string) bool {
		return dbName == "single_db"
	})
	multiResp := serveCommand(t, server, 2, dbWideCmd("multi_db"))
	assertCommandError(t, multiResp, "BadValue")

	singleOpen := serveCommand(t, server, 3, dbWideCmd("single_db"))
	assertOK(t, singleOpen)
	singleCursorID := bson.Raw(singleOpen).Lookup("cursor", "id").Int64()
	if singleCursorID == 0 {
		t.Fatalf("expected non-zero cursor id for verified single_db database-wide $changeStream")
	}

	if _, err := mgr.CreateCollection(server.defaultCollectionMeta("single_db.orders")); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	coll, err := mgr.OpenCollection("single_db.orders")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	rawDoc, err := bson.Marshal(bson.D{{Key: "_id", Value: "ord-1"}, {Key: "v", Value: int32(1)}})
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	if _, err := coll.Insert([]byte("ord-1"), rawDoc); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	singleGM := serveCommand(t, server, 4, bson.D{
		{Key: "getMore", Value: singleCursorID},
		{Key: "collection", Value: "$cmd.aggregate"},
		{Key: "maxTimeMS", Value: int32(250)},
		{Key: "$db", Value: "single_db"},
	})
	assertOK(t, singleGM)
	batchVals, err := bson.Raw(singleGM).Lookup("cursor", "nextBatch").Array().Values()
	if err != nil || len(batchVals) != 1 {
		t.Fatalf("expected 1 db-wide change event, got len=%d err=%v", len(batchVals), err)
	}
	if gotID := batchVals[0].Document().Lookup("documentKey", "_id").StringValue(); gotID != "ord-1" {
		t.Fatalf("db-wide event _id=%q want ord-1", gotID)
	}

	// 3. DatabaseWideOwned=true (with OwnsDatabase=nil) admits db-wide stream,
	//    and revoking DatabaseWideOwned fails closed on subsequent getMore.
	sub.setOwnsDatabase(nil)
	sub.setDatabaseWideOwned(true)
	flagOpen := serveCommand(t, server, 5, dbWideCmd("app"))
	assertOK(t, flagOpen)
	flagCursorID := bson.Raw(flagOpen).Lookup("cursor", "id").Int64()

	sub.setDatabaseWideOwned(false)
	revokedGM := serveCommand(t, server, 6, bson.D{
		{Key: "getMore", Value: flagCursorID},
		{Key: "collection", Value: "$cmd.aggregate"},
		{Key: "maxTimeMS", Value: int32(100)},
		{Key: "$db", Value: "app"},
	})
	assertCommandError(t, revokedGM, "BadValue")
}

func TestClusterTxnRejectsImplicitCollectionCreation(t *testing.T) {
	sub := newTestSingleOwnerClusterSubmitter("group-a", true)
	sub.setTerm(5)
	sub.setRoute("app", "missing_insert", "group-a")
	sub.setRoute("app", "missing_upsert", "group-a")
	sub.setRoute("app", "missing_fam", "group-a")

	server, mgr := openClusterTestGatewayServer(t, 0, sub)

	cases := []struct {
		name    string
		coll    string
		lsidTag byte
		cmd     bson.D
	}{
		{
			name:    "insert",
			coll:    "missing_insert",
			lsidTag: 0x61,
			cmd: bson.D{
				{Key: "insert", Value: "missing_insert"},
				{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "doc-1"}, {Key: "v", Value: int32(1)}}}},
				{Key: "$db", Value: "app"},
				{Key: "txnNumber", Value: int64(1)},
				{Key: "startTransaction", Value: true},
				{Key: "autocommit", Value: false},
			},
		},
		{
			name:    "update_upsert",
			coll:    "missing_upsert",
			lsidTag: 0x62,
			cmd: bson.D{
				{Key: "update", Value: "missing_upsert"},
				{Key: "updates", Value: bson.A{bson.D{
					{Key: "q", Value: bson.D{{Key: "_id", Value: "doc-1"}}},
					{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: int32(1)}}}}},
					{Key: "upsert", Value: true},
				}}},
				{Key: "$db", Value: "app"},
				{Key: "txnNumber", Value: int64(1)},
				{Key: "startTransaction", Value: true},
				{Key: "autocommit", Value: false},
			},
		},
		{
			name:    "findAndModify_upsert",
			coll:    "missing_fam",
			lsidTag: 0x63,
			cmd: bson.D{
				{Key: "findAndModify", Value: "missing_fam"},
				{Key: "query", Value: bson.D{{Key: "_id", Value: "doc-1"}}},
				{Key: "update", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: int32(1)}}}}},
				{Key: "upsert", Value: true},
				{Key: "$db", Value: "app"},
				{Key: "txnNumber", Value: int64(1)},
				{Key: "startTransaction", Value: true},
				{Key: "autocommit", Value: false},
			},
		},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := append(bson.D{}, tc.cmd...)
			cmd = append(cmd, bson.E{Key: "lsid", Value: testSessionDoc(tc.lsidTag)})
			resp := serveCommand(t, server, int32(600+i), cmd)
			assertCommandError(t, resp, "NamespaceNotFound")
			if code := bson.Raw(resp).Lookup("code").Int32(); code != commandCodeNamespaceNotFound {
				t.Fatalf("%s: code=%d want %d", tc.name, code, commandCodeNamespaceNotFound)
			}
			if _, err := mgr.OpenCollection("app." + tc.coll); !errors.Is(err, collections.ErrCollectionNotFound) {
				t.Fatalf("%s: expected app.%s to remain uncreated locally, got err=%v", tc.name, tc.coll, err)
			}
		})
	}
	if commits := sub.snapshotReplicatedCommits(); len(commits) != 0 {
		t.Fatalf("expected 0 replicated commits after rejected implicit collection creates, got %d", len(commits))
	}
}

func TestClusterTxnModifierUpdateReplicatesUpdateSemantics(t *testing.T) {
	sub := newTestSingleOwnerClusterSubmitter("group-a", true)
	sub.setTerm(11)
	sub.setRoute("app", "accounts", "group-a")

	replicaSub := newTestSingleOwnerClusterSubmitter("group-a", false)
	replicaSub.setTerm(11)
	replicaSub.setRoute("app", "accounts", "group-a")

	server, mgr := openClusterTestGatewayServer(t, 64, sub)
	replicaServer, replicaMgr := openClusterTestGatewayServer(t, 64, replicaSub)
	sub.addReplica(replicaMgr)

	for _, targetMgr := range []*collections.CollectionManager{mgr, replicaMgr} {
		if _, err := targetMgr.CreateCollection(server.defaultCollectionMeta("app.accounts")); err != nil {
			t.Fatalf("CreateCollection(app.accounts): %v", err)
		}
	}

	// Open a $changeStream on the leader before committing transactions so we can capture a resume token after Txn 1.
	openResp := serveCommand(t, server, 700, bson.D{
		{Key: "aggregate", Value: "accounts"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, openResp)
	leaderCursorID := bson.Raw(openResp).Lookup("cursor", "id").Int64()

	// Txn 1: insert two documents.
	lsid1 := testSessionDoc(0x71)
	assertOK(t, serveCommand(t, server, 701, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "acct-1"}, {Key: "balance", Value: int32(100)}, {Key: "note", Value: "legacy"}},
			bson.D{{Key: "_id", Value: "acct-2"}, {Key: "balance", Value: int32(50)}, {Key: "tag", Value: "v1"}},
		}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid1},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	}))
	assertOK(t, serveCommand(t, server, 702, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid1},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))

	gm1 := serveCommand(t, server, 703, bson.D{
		{Key: "getMore", Value: leaderCursorID},
		{Key: "collection", Value: "accounts"},
		{Key: "batchSize", Value: int32(2)},
		{Key: "maxTimeMS", Value: int32(250)},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, gm1)
	resumeTokHex := bson.Raw(gm1).Lookup("cursor", "postBatchResumeToken", "_data").StringValue()
	if resumeTokHex == "" {
		t.Fatal("expected non-empty postBatchResumeToken after initial inserts")
	}

	// Txn 2: modifier $set/$unset update on acct-1 and full replacement on acct-2.
	lsid2 := testSessionDoc(0x72)
	assertOK(t, serveCommand(t, server, 704, bson.D{
		{Key: "update", Value: "accounts"},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "acct-1"}}},
				{Key: "u", Value: bson.D{
					{Key: "$set", Value: bson.D{{Key: "balance", Value: int32(250)}}},
					{Key: "$unset", Value: bson.D{{Key: "note", Value: ""}}},
				}},
			},
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "acct-2"}}},
				{Key: "u", Value: bson.D{{Key: "_id", Value: "acct-2"}, {Key: "balance", Value: int32(75)}, {Key: "replaced", Value: true}}},
			},
		}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid2},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	}))
	assertOK(t, serveCommand(t, server, 705, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid2},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))

	commits := sub.snapshotReplicatedCommits()
	if len(commits) != 2 {
		t.Fatalf("expected 2 replicated commits, got %d", len(commits))
	}
	if len(commits[1].writes) != 2 {
		t.Fatalf("expected 2 writes in Txn 2, got %d", len(commits[1].writes))
	}
	if commits[1].writes[0].Op != ClusterTxnWriteUpdate {
		t.Fatalf("Txn 2 write[0] Op=%d want ClusterTxnWriteUpdate(%d)", commits[1].writes[0].Op, ClusterTxnWriteUpdate)
	}
	if commits[1].writes[1].Op != ClusterTxnWritePut {
		t.Fatalf("Txn 2 write[1] Op=%d want ClusterTxnWritePut(%d)", commits[1].writes[1].Op, ClusterTxnWritePut)
	}

	// Fail over to the replica and resume the $changeStream after Txn 1.
	sub.setLeader(false, "replica", "stepped down")
	replicaSub.setLeader(true, "", "")
	replicaSub.setTerm(12)

	resumedOpen := serveCommand(t, replicaServer, 706, bson.D{
		{Key: "aggregate", Value: "accounts"},
		{Key: "pipeline", Value: bson.A{bson.D{
			{Key: "$changeStream", Value: bson.D{
				{Key: "resumeAfter", Value: bson.D{{Key: "_data", Value: resumeTokHex}}},
			}},
		}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resumedOpen)
	vals, err := bson.Raw(resumedOpen).Lookup("cursor", "firstBatch").Array().Values()
	if err != nil {
		t.Fatalf("replica firstBatch.Values: %v", err)
	}
	if len(vals) != 2 {
		t.Fatalf("expected 2 resumed events on follower (update + replace), got %d", len(vals))
	}

	updEvent := vals[0].Document()
	if opType := updEvent.Lookup("operationType").StringValue(); opType != "update" {
		t.Fatalf("follower event[0] operationType=%q want update", opType)
	}
	updDesc := updEvent.Lookup("updateDescription").Document()
	if gotBal := updDesc.Lookup("updatedFields", "balance").Int32(); gotBal != 250 {
		t.Fatalf("follower event[0] updateDescription.updatedFields.balance=%d want 250", gotBal)
	}
	removedVals, err := updDesc.Lookup("removedFields").Array().Values()
	if err != nil || len(removedVals) != 1 || removedVals[0].StringValue() != "note" {
		t.Fatalf("follower event[0] updateDescription.removedFields=%v err=%v want [note]", removedVals, err)
	}

	repEvent := vals[1].Document()
	if opType := repEvent.Lookup("operationType").StringValue(); opType != "replace" {
		t.Fatalf("follower event[1] operationType=%q want replace", opType)
	}
	if !repEvent.Lookup("fullDocument", "replaced").Boolean() {
		t.Fatal("follower event[1] expected fullDocument.replaced == true")
	}
}
