package mongogateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	treenativewire "github.com/snissn/gomap/TreeDB/nativewire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type recordedCoordinatorDecision struct {
	txnID        string
	decision     CoordinatorTxnDecision
	participants []ShardParticipant
}

type testMultiShardSubmitter struct {
	mu sync.Mutex

	routes map[string]string // "db.collection" -> groupID
	terms  map[string]uint64 // groupID -> term

	// Per-shard committed writes applied in order.
	committed map[string][]ClusterTxnWrite
	// Per-shard committed documents keyed by groupID + "\x00" + collection + "\x00" + string(docID).
	docs map[string][]byte
	// In-flight prepared writes per (txnID, groupID).
	prepared map[string]map[string][]ClusterTxnWrite

	// Event timeline for ordering assertions (e.g., "prepare:group-a", "decision:commit", "commit:group-a").
	timeline []string

	prepareCalls map[string]int
	commitCalls  map[string]int
	abortCalls   map[string]int
	decisions    []recordedCoordinatorDecision

	// Fault injection hooks.
	prepareErrByGroup            map[string]error
	prepareDurablyThenErrByGroup map[string]error
	decisionErr                  error
	decisionFailOnce             error
	decisionCalls                int
	commitErrByGroup             map[string]error
	commitFailOnce               map[string]error // fails first commit call for group, succeeds on retry
	abortErrByGroup              map[string]error
	commitTokenCounter           atomic.Uint64
}

func newTestMultiShardSubmitter() *testMultiShardSubmitter {
	return &testMultiShardSubmitter{
		routes:                       make(map[string]string),
		terms:                        make(map[string]uint64),
		committed:                    make(map[string][]ClusterTxnWrite),
		docs:                         make(map[string][]byte),
		prepared:                     make(map[string]map[string][]ClusterTxnWrite),
		prepareCalls:                 make(map[string]int),
		commitCalls:                  make(map[string]int),
		abortCalls:                   make(map[string]int),
		prepareErrByGroup:            make(map[string]error),
		prepareDurablyThenErrByGroup: make(map[string]error),
		commitErrByGroup:             make(map[string]error),
		commitFailOnce:               make(map[string]error),
		abortErrByGroup:              make(map[string]error),
	}
}

func (m *testMultiShardSubmitter) SubmitCommandEntryV1(_ context.Context, _ []byte, _ treenativewire.ClusterRequestMetadata) (treenativewire.ClusterSubmitResult, error) {
	return treenativewire.ClusterSubmitResult{}, nil
}

func (m *testMultiShardSubmitter) setRoute(db, coll, groupID string, term uint64) {
	m.mu.Lock()
	m.routes[db+"."+coll] = groupID
	m.terms[groupID] = term
	m.mu.Unlock()
}

func testShardDocKey(groupID, collection string, docID []byte) string {
	return groupID + "\x00" + collection + "\x00" + string(docID)
}

func (m *testMultiShardSubmitter) seedDocument(t *testing.T, groupID, db, coll string, doc bson.D) {
	t.Helper()
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal seed doc: %v", err)
	}
	id, payload, err := prepareInsertDocument(raw, collections.DocumentFormatBSON)
	if err != nil {
		t.Fatalf("prepareInsertDocument seed doc: %v", err)
	}
	colName, err := gatewayCollectionName(db, coll)
	if err != nil {
		t.Fatalf("gatewayCollectionName: %v", err)
	}
	m.mu.Lock()
	m.docs[testShardDocKey(groupID, colName, id)] = payload
	m.mu.Unlock()
}

func (m *testMultiShardSubmitter) ResolveRouteGroup(_ context.Context, dbName, collection string) (string, uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	gid, ok := m.routes[dbName+"."+collection]
	if !ok {
		return "", 0, fmt.Errorf("no route for %s.%s", dbName, collection)
	}
	return gid, m.terms[gid], nil
}

func (m *testMultiShardSubmitter) GetShardDocument(_ context.Context, groupID, collection string, docID []byte) ([]byte, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	doc, ok := m.docs[testShardDocKey(groupID, collection, docID)]
	if !ok {
		return nil, false, nil
	}
	return append([]byte(nil), doc...), true, nil
}

func (m *testMultiShardSubmitter) PrepareShardTransaction(_ context.Context, txnID, groupID string, expectedTerm uint64, writes []ClusterTxnWrite) (ShardPrepareReceipt, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.prepareCalls[groupID]++
	m.timeline = append(m.timeline, "prepare:"+groupID)
	if err := m.prepareErrByGroup[groupID]; err != nil {
		return ShardPrepareReceipt{}, err
	}
	if curTerm := m.terms[groupID]; expectedTerm != 0 && curTerm != 0 && curTerm != expectedTerm {
		return ShardPrepareReceipt{}, ErrClusterTxnSteppedDown
	}
	for _, w := range writes {
		key := testShardDocKey(groupID, w.Collection, w.DocumentID)
		if w.HasExpectedPrev {
			curDoc, curFound := m.docs[key]
			if w.ExpectedPrevFound != curFound || (w.ExpectedPrevFound && !bytes.Equal(w.ExpectedPrevDocument, curDoc)) {
				return ShardPrepareReceipt{}, collections.ErrTxnConflict
			}
		}
		for otherTxnID, byGroup := range m.prepared {
			if otherTxnID == txnID {
				continue
			}
			for _, ow := range byGroup[groupID] {
				if ow.Collection == w.Collection && bytes.Equal(ow.DocumentID, w.DocumentID) {
					return ShardPrepareReceipt{}, collections.ErrTxnConflict
				}
			}
		}
	}
	if m.prepared[txnID] == nil {
		m.prepared[txnID] = make(map[string][]ClusterTxnWrite)
	}
	copied := make([]ClusterTxnWrite, len(writes))
	copy(copied, writes)
	m.prepared[txnID][groupID] = copied
	if err := m.prepareDurablyThenErrByGroup[groupID]; err != nil {
		return ShardPrepareReceipt{}, err
	}
	tok := m.commitTokenCounter.Add(1)
	return ShardPrepareReceipt{
		GroupID:     groupID,
		Term:        expectedTerm,
		PrepareLSN:  tok * 10,
		CommitToken: tok,
	}, nil
}

func (m *testMultiShardSubmitter) RecordCoordinatorDecision(_ context.Context, txnID string, decision CoordinatorTxnDecision, participants []ShardParticipant) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.decisionCalls++
	label := "decision:abort"
	if decision == DecisionCommit {
		label = "decision:commit"
	}
	m.timeline = append(m.timeline, label)
	if decision == DecisionCommit && m.decisionFailOnce != nil {
		err := m.decisionFailOnce
		m.decisionFailOnce = nil
		return err
	}
	if m.decisionErr != nil {
		return m.decisionErr
	}
	pCopy := make([]ShardParticipant, len(participants))
	copy(pCopy, participants)
	m.decisions = append(m.decisions, recordedCoordinatorDecision{
		txnID:        txnID,
		decision:     decision,
		participants: pCopy,
	})
	return nil
}

func (m *testMultiShardSubmitter) CommitShardTransaction(_ context.Context, txnID, groupID string, _ uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.commitCalls[groupID]++
	m.timeline = append(m.timeline, "commit:"+groupID)
	if err, ok := m.commitFailOnce[groupID]; ok && err != nil {
		delete(m.commitFailOnce, groupID)
		return err
	}
	if err := m.commitErrByGroup[groupID]; err != nil {
		return err
	}
	if byGroup := m.prepared[txnID]; byGroup != nil {
		if ws, ok := byGroup[groupID]; ok {
			m.committed[groupID] = append(m.committed[groupID], ws...)
			for _, w := range ws {
				key := testShardDocKey(groupID, w.Collection, w.DocumentID)
				if w.Op == ClusterTxnWriteDelete {
					delete(m.docs, key)
				} else {
					m.docs[key] = append([]byte(nil), w.Document...)
				}
			}
			delete(byGroup, groupID)
		}
	}
	return nil
}

func (m *testMultiShardSubmitter) AbortShardTransaction(_ context.Context, txnID, groupID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.abortCalls[groupID]++
	m.timeline = append(m.timeline, "abort:"+groupID)
	if err := m.abortErrByGroup[groupID]; err != nil {
		return err
	}
	if byGroup := m.prepared[txnID]; byGroup != nil {
		delete(byGroup, groupID)
	}
	return nil
}

func (m *testMultiShardSubmitter) snapshotCommitted(groupID string) []ClusterTxnWrite {
	m.mu.Lock()
	defer m.mu.Unlock()
	ws := m.committed[groupID]
	out := make([]ClusterTxnWrite, len(ws))
	copy(out, ws)
	return out
}

func TestClusterMultiShard2PCAtomicCommit(t *testing.T) {
	sub := newTestMultiShardSubmitter()
	sub.setRoute("app", "users", "group-a", 3)
	sub.setRoute("app", "orders", "group-b", 5)
	sub.setRoute("app", "audit", "group-c", 9)

	server, localMgr := openClusterTestGatewayServer(t, 0, sub)

	lsid := testSessionDoc(0x31)
	// Write to 3 different shards inside one multi-document transaction.
	resp := serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "users"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "u1"}, {Key: "name", Value: "alice"}},
			bson.D{{Key: "_id", Value: "u2"}, {Key: "name", Value: "bob"}},
		}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, resp)

	resp = serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "o1"}, {Key: "total", Value: int32(42)}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, resp)

	resp = serveCommand(t, server, 3, bson.D{
		{Key: "insert", Value: "audit"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "a1"}, {Key: "event", Value: "order_created"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, resp)

	// Local CollectionManager must NOT have been mutated for foreign shards.
	for _, colName := range []string{"app.users", "app.orders", "app.audit"} {
		if _, err := localMgr.OpenCollection(colName); !errors.Is(err, collections.ErrCollectionNotFound) {
			t.Fatalf("expected local collection %s not to be mutated/created, got err=%v", colName, err)
		}
	}

	commitResp := serveCommand(t, server, 4, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, commitResp)

	// Verify all 3 shards applied writes in order.
	if got := len(sub.snapshotCommitted("group-a")); got != 2 {
		t.Fatalf("group-a committed writes=%d, want 2", got)
	}
	if got := len(sub.snapshotCommitted("group-b")); got != 1 {
		t.Fatalf("group-b committed writes=%d, want 1", got)
	}
	if got := len(sub.snapshotCommitted("group-c")); got != 1 {
		t.Fatalf("group-c committed writes=%d, want 1", got)
	}

	// Verify 2PC ordering invariant: all prepares < decision:commit < all commits.
	sub.mu.Lock()
	timeline := append([]string(nil), sub.timeline...)
	sub.mu.Unlock()
	decisionIdx := -1
	for i, ev := range timeline {
		if ev == "decision:commit" {
			decisionIdx = i
			break
		}
	}
	if decisionIdx < 3 {
		t.Fatalf("expected decision:commit after 3 prepares, timeline=%v", timeline)
	}
	for i := 0; i < decisionIdx; i++ {
		if timeline[i][:8] != "prepare:" {
			t.Fatalf("expected only prepare before decision:commit, got %q in timeline=%v", timeline[i], timeline)
		}
	}
	for i := decisionIdx + 1; i < len(timeline); i++ {
		if timeline[i][:7] != "commit:" {
			t.Fatalf("expected only commit after decision:commit, got %q in timeline=%v", timeline[i], timeline)
		}
	}

	// Idempotent retry of commitTransaction returns ok: 1 without re-driving 2PC.
	retryResp := serveCommand(t, server, 5, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, retryResp)
	sub.mu.Lock()
	if sub.commitCalls["group-a"] != 1 || sub.commitCalls["group-b"] != 1 || sub.commitCalls["group-c"] != 1 {
		t.Fatalf("idempotent retry should not re-commit shards, calls=%v", sub.commitCalls)
	}
	sub.mu.Unlock()
}

func TestClusterMultiShard2PCPrepareFailureAbortsAll(t *testing.T) {
	sub := newTestMultiShardSubmitter()
	sub.setRoute("app", "users", "group-a", 1)
	sub.setRoute("app", "orders", "group-b", 1)
	sub.setRoute("app", "audit", "group-c", 1)
	sub.prepareErrByGroup["group-b"] = collections.ErrTxnConflict

	server, _ := openClusterTestGatewayServer(t, 0, sub)

	lsid := testSessionDoc(0x32)
	for i, coll := range []string{"users", "orders", "audit"} {
		cmd := bson.D{
			{Key: "insert", Value: coll},
			{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: fmt.Sprintf("k-%d", i)}}}},
			{Key: "$db", Value: "app"},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: int64(1)},
			{Key: "autocommit", Value: false},
		}
		if i == 0 {
			cmd = append(cmd, bson.E{Key: "startTransaction", Value: true})
		}
		assertOK(t, serveCommand(t, server, int32(i+1), cmd))
	}

	commitResp := serveCommand(t, server, 10, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	raw := bson.Raw(commitResp)
	if okVal, _ := raw.Lookup("ok").DoubleOK(); okVal != 0 {
		t.Fatalf("expected commit failure on Phase-1 conflict, got ok=%v", okVal)
	}
	if codeName, _ := raw.Lookup("codeName").StringValueOK(); codeName != "WriteConflict" {
		t.Fatalf("expected WriteConflict, got %q", codeName)
	}
	if !responseHasErrorLabel(raw, "TransientTransactionError") {
		t.Fatalf("expected TransientTransactionError label on prepare conflict")
	}

	// Zero partial visibility on any shard, and prepared shards must have been aborted.
	for _, g := range []string{"group-a", "group-b", "group-c"} {
		if got := len(sub.snapshotCommitted(g)); got != 0 {
			t.Fatalf("expected zero committed writes on %s after abort, got %d", g, got)
		}
	}
	sub.mu.Lock()
	if sub.commitCalls["group-a"] != 0 || sub.commitCalls["group-b"] != 0 || sub.commitCalls["group-c"] != 0 {
		t.Fatalf("expected zero Phase-2 commits on prepare failure, got %v", sub.commitCalls)
	}
	if len(sub.prepared) > 0 {
		for txnID, byGroup := range sub.prepared {
			if len(byGroup) > 0 {
				t.Fatalf("expected all prepared shard state cleaned up for txn %s, remaining=%v", txnID, byGroup)
			}
		}
	}
	sub.mu.Unlock()
}

func TestClusterMultiShard2PCPhase2AmbiguousRetryConverges(t *testing.T) {
	sub := newTestMultiShardSubmitter()
	sub.setRoute("app", "users", "group-a", 2)
	sub.setRoute("app", "orders", "group-b", 2)
	sub.setRoute("app", "audit", "group-c", 2)
	// First Phase-2 commit to group-b returns ErrCommitAmbiguous; retry succeeds.
	sub.commitFailOnce["group-b"] = &treenativewire.WireError{
		Code:    iwire.ErrCommitAmbiguous,
		Message: "raft leader lost mid-commit",
	}

	server, _ := openClusterTestGatewayServer(t, 0, sub)

	lsid := testSessionDoc(0x33)
	for i, coll := range []string{"users", "orders", "audit"} {
		cmd := bson.D{
			{Key: "insert", Value: coll},
			{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: fmt.Sprintf("doc-%d", i)}}}},
			{Key: "$db", Value: "app"},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: int64(1)},
			{Key: "autocommit", Value: false},
		}
		if i == 0 {
			cmd = append(cmd, bson.E{Key: "startTransaction", Value: true})
		}
		assertOK(t, serveCommand(t, server, int32(i+1), cmd))
	}

	// First commitTransaction attempt -> UnknownTransactionCommitResult.
	commitResp := serveCommand(t, server, 10, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	raw := bson.Raw(commitResp)
	if okVal, _ := raw.Lookup("ok").DoubleOK(); okVal != 0 {
		t.Fatalf("expected ambiguous commit error on first attempt, got ok=%v", okVal)
	}
	if !responseHasErrorLabel(raw, "UnknownTransactionCommitResult") {
		t.Fatalf("expected UnknownTransactionCommitResult label, got %v", raw)
	}

	// Second idempotent commitTransaction retry -> re-drives Phase-2 for group-b and converges to ok: 1!
	retryResp := serveCommand(t, server, 11, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, retryResp)

	// Verify all 3 shards now have committed writes, and group-a/group-c were NOT re-committed.
	for _, g := range []string{"group-a", "group-b", "group-c"} {
		if got := len(sub.snapshotCommitted(g)); got != 1 {
			t.Fatalf("expected 1 committed write on %s after Phase-2 convergence, got %d", g, got)
		}
	}
	sub.mu.Lock()
	if sub.commitCalls["group-a"] != 1 || sub.commitCalls["group-c"] != 1 || sub.commitCalls["group-b"] != 2 {
		t.Fatalf("expected group-a=1, group-b=2, group-c=1 commit calls, got %v", sub.commitCalls)
	}
	sub.mu.Unlock()
}

func TestClusterMultiShardFailClosedAndV2TokenRejectedOnSingleOwner(t *testing.T) {
	// 1. Submitter without ClusterMultiShardTxnProvider or ClusterMultiGroupChangeStreamProvider fails closed with BadValue.
	bareServer, _ := openClusterTestGatewayServer(t, 64, bareClusterSubmitterOnly{})
	lsid := testSessionDoc(0x34)
	txnResp := serveCommand(t, bareServer, 1, bson.D{
		{Key: "insert", Value: "items"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "x1"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	})
	if codeName, _ := bson.Raw(txnResp).Lookup("codeName").StringValueOK(); codeName != "BadValue" {
		t.Fatalf("expected BadValue for bare cluster submitter txn, got %q", codeName)
	}

	csResp := serveCommand(t, bareServer, 2, bson.D{
		{Key: "aggregate", Value: int32(1)},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	if codeName, _ := bson.Raw(csResp).Lookup("codeName").StringValueOK(); codeName != "BadValue" {
		t.Fatalf("expected BadValue for bare cluster submitter $changeStream, got %q", codeName)
	}

	// 2. Passing a v2 composite token to a standalone or single-owner stream fails closed with InvalidResumeToken (260).
	v2Tok := CompositeResumeToken{
		Groups: map[string]collections.ChangeResumeToken{
			"group-a": {LSN: 10, OpIndex: 0},
			"group-b": {LSN: 20, OpIndex: 1},
		},
	}
	v2Hex := v2Tok.EncodeHex()

	standaloneSrv, _ := openClusterTestGatewayServer(t, 64, nil)
	v2OnStandalone := serveCommand(t, standaloneSrv, 3, bson.D{
		{Key: "aggregate", Value: int32(1)},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{
			{Key: "resumeAfter", Value: bson.D{{Key: "_data", Value: v2Hex}}},
		}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	rawStandalone := bson.Raw(v2OnStandalone)
	if code, _ := rawStandalone.Lookup("code").Int32OK(); code != commandCodeInvalidResumeToken {
		t.Fatalf("expected InvalidResumeToken (260) on standalone stream for v2 token, got code=%d resp=%v", code, rawStandalone)
	}

	singleOwnerSub := newTestSingleOwnerClusterSubmitter("group-a", true)
	singleOwnerSub.databaseWideOwned = true
	singleOwnerSrv, _ := openClusterTestGatewayServer(t, 64, singleOwnerSub)
	v2OnSingleOwner := serveCommand(t, singleOwnerSrv, 4, bson.D{
		{Key: "aggregate", Value: int32(1)},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{
			{Key: "resumeAfter", Value: bson.D{{Key: "_data", Value: v2Hex}}},
		}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	rawSingle := bson.Raw(v2OnSingleOwner)
	if code, _ := rawSingle.Lookup("code").Int32OK(); code != commandCodeInvalidResumeToken {
		t.Fatalf("expected InvalidResumeToken (260) on single-owner stream for v2 token, got code=%d resp=%v", code, rawSingle)
	}
}

// --- Multi-group $changeStream test fixtures ---

type testShardChangeSource struct {
	mu            sync.Mutex
	events        []collections.ChangeEvent
	idx           int
	lastToken     collections.ChangeResumeToken
	latestScanned collections.ChangeResumeToken
	failAtIdx     int
	failErr       error
	failedOnce    bool
	closed        bool
	notifyCh      chan struct{}
}

func (s *testShardChangeSource) TryNext() (collections.ChangeEvent, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return collections.ChangeEvent{}, false, collections.ErrChangeStreamClosed
	}
	if s.failErr != nil && !s.failedOnce && s.idx == s.failAtIdx {
		s.failedOnce = true
		return collections.ChangeEvent{}, false, s.failErr
	}
	if s.idx >= len(s.events) {
		return collections.ChangeEvent{}, false, nil
	}
	ev := s.events[s.idx]
	s.idx++
	s.lastToken = ev.Token
	if ev.Token.Compare(s.latestScanned) > 0 {
		s.latestScanned = ev.Token
	}
	return ev, true, nil
}

func (s *testShardChangeSource) Next(ctx context.Context) (collections.ChangeEvent, error) {
	for {
		ev, ok, err := s.TryNext()
		if err != nil {
			return collections.ChangeEvent{}, err
		}
		if ok {
			return ev, nil
		}
		s.mu.Lock()
		ch := s.notifyCh
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return collections.ChangeEvent{}, ctx.Err()
		case <-ch:
		}
	}
}

func (s *testShardChangeSource) ResumeToken() collections.ChangeResumeToken {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastToken
}

func (s *testShardChangeSource) LatestScannedToken() collections.ChangeResumeToken {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.latestScanned
}

func (s *testShardChangeSource) Close() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	return nil
}

type testMultiGroupChangeStreamSubmitter struct {
	mu sync.Mutex

	groups           []string
	shardEvents      map[string][]collections.ChangeEvent
	latestScanned    map[string]collections.ChangeResumeToken
	headAtNil        bool // when true, nil resumeAfter starts at current head (skipping existing shardEvents)
	failOnceGroup    string
	failOnceAtIdx    int
	failOnceErr      error
	failTriggered    bool
	openCalls        map[string]int
	openResumeTokens map[string][][]byte
	openFullDocument map[string][]string
	activeSources    map[string]*testShardChangeSource
}

func newTestMultiGroupChangeStreamSubmitter(groups []string) *testMultiGroupChangeStreamSubmitter {
	return &testMultiGroupChangeStreamSubmitter{
		groups:           append([]string(nil), groups...),
		shardEvents:      make(map[string][]collections.ChangeEvent),
		latestScanned:    make(map[string]collections.ChangeResumeToken),
		openCalls:        make(map[string]int),
		openResumeTokens: make(map[string][][]byte),
		openFullDocument: make(map[string][]string),
		activeSources:    make(map[string]*testShardChangeSource),
	}
}

func (p *testMultiGroupChangeStreamSubmitter) SubmitCommandEntryV1(_ context.Context, _ []byte, _ treenativewire.ClusterRequestMetadata) (treenativewire.ClusterSubmitResult, error) {
	return treenativewire.ClusterSubmitResult{}, nil
}

func (p *testMultiGroupChangeStreamSubmitter) ListDatabaseGroups(_ context.Context, _ string) ([]string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.groups...), nil
}

func (p *testMultiGroupChangeStreamSubmitter) OpenGroupChangeStream(_ context.Context, groupID, _, _ string, resumeAfter []byte, fullDocument string) (GroupChangeStreamSource, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.openCalls[groupID]++
	var tokCopy []byte
	if resumeAfter != nil {
		tokCopy = append([]byte(nil), resumeAfter...)
	}
	p.openResumeTokens[groupID] = append(p.openResumeTokens[groupID], tokCopy)
	p.openFullDocument[groupID] = append(p.openFullDocument[groupID], fullDocument)

	var afterTok collections.ChangeResumeToken
	if len(resumeAfter) > 0 {
		var err error
		afterTok, err = collections.ParseChangeResumeTokenBytes(resumeAfter)
		if err != nil {
			return nil, err
		}
	}
	var filtered []collections.ChangeEvent
	if resumeAfter == nil && p.headAtNil {
		// Mirror CollectionManager.Watch: nil resumeAfter starts at current head.
		if evs := p.shardEvents[groupID]; len(evs) > 0 {
			afterTok = evs[len(evs)-1].Token
		}
	} else {
		for _, ev := range p.shardEvents[groupID] {
			if ev.Token.Compare(afterTok) > 0 {
				filtered = append(filtered, ev)
			}
		}
	}
	scanned := p.latestScanned[groupID]
	if afterTok.Compare(scanned) > 0 {
		scanned = afterTok
	}
	src := &testShardChangeSource{
		events:        filtered,
		lastToken:     afterTok,
		latestScanned: scanned,
		notifyCh:      make(chan struct{}),
	}
	if p.failOnceGroup == groupID && !p.failTriggered {
		p.failTriggered = true
		src.failAtIdx = p.failOnceAtIdx
		src.failErr = p.failOnceErr
	}
	p.activeSources[groupID] = src
	return src, nil
}

func (p *testMultiGroupChangeStreamSubmitter) advanceLatestScanned(groupID string, tok collections.ChangeResumeToken) {
	p.mu.Lock()
	p.latestScanned[groupID] = tok
	if src := p.activeSources[groupID]; src != nil {
		src.mu.Lock()
		if tok.Compare(src.latestScanned) > 0 {
			src.latestScanned = tok
		}
		src.mu.Unlock()
	}
	p.mu.Unlock()
}

func makeTestChangeEvent(coll, id string, ts time.Time, lsn uint64, opIdx uint32) collections.ChangeEvent {
	rawDoc, _ := bson.Marshal(bson.D{{Key: "_id", Value: id}})
	return collections.ChangeEvent{
		Token:          collections.ChangeResumeToken{LSN: lsn, OpIndex: opIdx},
		OperationType:  collections.ChangeOpInsert,
		Collection:     coll,
		DocumentID:     []byte(id),
		FullDocument:   rawDoc,
		DocumentFormat: collections.DocumentFormatBSON,
		ClusterTime:    ts,
		CommittedLSN:   lsn,
	}
}

func TestClusterMultiGroupChangeStreamMergeResumeAndFailover(t *testing.T) {
	baseTime := time.Unix(1700000000, 0).UTC()
	sub := newTestMultiGroupChangeStreamSubmitter([]string{"group-c", "group-a", "group-b"})
	sub.shardEvents["group-a"] = []collections.ChangeEvent{
		makeTestChangeEvent("app.users", "a1", baseTime.Add(2*time.Millisecond), 20, 0),
		makeTestChangeEvent("app.users", "a2", baseTime.Add(5*time.Millisecond), 50, 0),
	}
	sub.shardEvents["group-b"] = []collections.ChangeEvent{
		makeTestChangeEvent("app.orders", "b1", baseTime.Add(1*time.Millisecond), 10, 0),
		// Tie on ClusterTime + CommittedLSN with group-c to verify GroupID tie-breaker ("group-b" < "group-c").
		makeTestChangeEvent("app.orders", "b2", baseTime.Add(3*time.Millisecond), 30, 0),
	}
	sub.shardEvents["group-c"] = []collections.ChangeEvent{
		makeTestChangeEvent("app.audit", "c1", baseTime.Add(3*time.Millisecond), 30, 0),
		makeTestChangeEvent("app.audit", "c2", baseTime.Add(4*time.Millisecond), 40, 0),
	}
	// Inject leader failover on group-b before its second event (idx 1).
	sub.failOnceGroup = "group-b"
	sub.failOnceAtIdx = 1
	sub.failOnceErr = ErrClusterTxnSteppedDown

	server, _ := openClusterTestGatewayServer(t, 0, sub)

	// 1. Open database-wide $changeStream with batchSize=3 to get first 3 globally ordered events.
	aggResp := serveCommand(t, server, 1, bson.D{
		{Key: "aggregate", Value: int32(1)},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: int32(3)}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, aggResp)

	cursorDoc := bson.Raw(aggResp).Lookup("cursor").Document()
	cursorID := cursorDoc.Lookup("id").Int64()
	if cursorID == 0 {
		t.Fatalf("expected non-zero change stream cursor id")
	}
	firstBatch := extractChangeStreamDocIDs(t, cursorDoc.Lookup("firstBatch").Array())
	wantFirst := []string{"b1", "a1", "b2"}
	if fmt.Sprint(firstBatch) != fmt.Sprint(wantFirst) {
		t.Fatalf("firstBatch order=%v, want %v", firstBatch, wantFirst)
	}
	// Verify shard failover triggered reconnect on group-b.
	sub.mu.Lock()
	if sub.openCalls["group-b"] < 2 {
		t.Fatalf("expected group-b to reconnect after failover, openCalls=%d", sub.openCalls["group-b"])
	}
	sub.mu.Unlock()

	postToken1Hex := cursorDoc.Lookup("postBatchResumeToken", "_data").StringValue()
	parsedTok1, err := ParseCompositeResumeTokenHex(postToken1Hex)
	if err != nil {
		t.Fatalf("ParseCompositeResumeTokenHex(postBatchResumeToken): %v", err)
	}
	if parsedTok1.Groups["group-b"].LSN != 30 || parsedTok1.Groups["group-a"].LSN != 20 {
		t.Fatalf("unexpected composite token after firstBatch: %+v", parsedTok1.Groups)
	}

	// 2. Reconnect a brand new $changeStream using resumeAfter=postToken1Hex and verify remaining 3 events in order.
	resumeResp := serveCommand(t, server, 2, bson.D{
		{Key: "aggregate", Value: int32(1)},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{
			{Key: "resumeAfter", Value: bson.D{{Key: "_data", Value: postToken1Hex}}},
		}}}}},
		{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: int32(10)}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resumeResp)
	resumeCursor := bson.Raw(resumeResp).Lookup("cursor").Document()
	resumeCursorID := resumeCursor.Lookup("id").Int64()
	resumedBatch := extractChangeStreamDocIDs(t, resumeCursor.Lookup("firstBatch").Array())
	wantResumed := []string{"c1", "c2", "a2"}
	if fmt.Sprint(resumedBatch) != fmt.Sprint(wantResumed) {
		t.Fatalf("resumedBatch order=%v, want %v", resumedBatch, wantResumed)
	}

	// 3. Advance LatestScannedToken on group-c with no new events and verify empty-batch getMore advances postBatchResumeToken.
	sub.advanceLatestScanned("group-c", collections.ChangeResumeToken{LSN: 99, OpIndex: 0})
	getMoreResp := serveCommand(t, server, 3, bson.D{
		{Key: "getMore", Value: resumeCursorID},
		{Key: "collection", Value: "$cmd.aggregate"},
		{Key: "maxTimeMS", Value: int64(25)},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, getMoreResp)
	gmCursor := bson.Raw(getMoreResp).Lookup("cursor").Document()
	postToken2Hex := gmCursor.Lookup("postBatchResumeToken", "_data").StringValue()
	parsedTok2, err := ParseCompositeResumeTokenHex(postToken2Hex)
	if err != nil {
		t.Fatalf("ParseCompositeResumeTokenHex(getMore postBatchResumeToken): %v", err)
	}
	if parsedTok2.Groups["group-c"].LSN != 99 {
		t.Fatalf("expected empty-batch postBatchResumeToken to advance group-c LSN to 99, got %+v", parsedTok2.Groups)
	}
}

func extractChangeStreamDocIDs(t *testing.T, arr bson.RawArray) []string {
	t.Helper()
	vals, err := arr.Values()
	if err != nil {
		t.Fatalf("array values: %v", err)
	}
	out := make([]string, 0, len(vals))
	for _, v := range vals {
		doc := v.Document()
		if _, err := ParseCompositeResumeTokenHex(doc.Lookup("_id", "_data").StringValue()); err != nil {
			t.Fatalf("event _id._data is not a valid composite v2 token: %v", err)
		}
		out = append(out, doc.Lookup("documentKey", "_id").StringValue())
	}
	return out
}

func responseHasErrorLabel(raw bson.Raw, label string) bool {
	arr, ok := raw.Lookup("errorLabels").ArrayOK()
	if !ok {
		return false
	}
	vals, err := arr.Values()
	if err != nil {
		return false
	}
	for _, v := range vals {
		if s, ok := v.StringValueOK(); ok && s == label {
			return true
		}
	}
	return false
}

// --- Microbenchmarks ---

func BenchmarkClusterMultiShard2PCCommit(b *testing.B) {
	sub := newTestMultiShardSubmitter()
	sub.setRoute("app", "users", "group-a", 1)
	sub.setRoute("app", "orders", "group-b", 1)
	sub.setRoute("app", "audit", "group-c", 1)

	staged := []stagedMultiShardWrite{
		{groupID: "group-a", term: 1, write: ClusterTxnWrite{Collection: "app.users", DocumentID: []byte("u1"), Document: []byte(`{"_id":"u1"}`), Op: ClusterTxnWritePut}},
		{groupID: "group-b", term: 1, write: ClusterTxnWrite{Collection: "app.orders", DocumentID: []byte("o1"), Document: []byte(`{"_id":"o1"}`), Op: ClusterTxnWritePut}},
		{groupID: "group-c", term: 1, write: ClusterTxnWrite{Collection: "app.audit", DocumentID: []byte("a1"), Document: []byte(`{"_id":"a1"}`), Op: ClusterTxnWritePut}},
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		txnID := fmt.Sprintf("bench-txn-%d", i)
		res := executeMultiShard2PC(ctx, sub, txnID, staged)
		if res.err != nil {
			b.Fatalf("executeMultiShard2PC: %v", res.err)
		}
		// Reset committed slice periodically to keep benchmark memory flat.
		if i&1023 == 1023 {
			sub.mu.Lock()
			for k := range sub.committed {
				sub.committed[k] = sub.committed[k][:0]
			}
			sub.timeline = sub.timeline[:0]
			sub.decisions = sub.decisions[:0]
			sub.mu.Unlock()
		}
	}
}

func BenchmarkClusterMultiGroupChangeStreamMerge(b *testing.B) {
	baseTime := time.Unix(1700000000, 0).UTC()
	groups := []string{"group-a", "group-b", "group-c"}
	sort.Strings(groups)
	const perShard = 64

	eventsByGroup := make(map[string][]collections.ChangeEvent, len(groups))
	for gi, g := range groups {
		evs := make([]collections.ChangeEvent, perShard)
		for i := 0; i < perShard; i++ {
			lsn := uint64(i*len(groups) + gi + 1)
			evs[i] = makeTestChangeEvent("app.c", fmt.Sprintf("%s-%d", g, i), baseTime.Add(time.Duration(lsn)*time.Microsecond), lsn, 0)
		}
		eventsByGroup[g] = evs
	}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sub := newTestMultiGroupChangeStreamSubmitter(groups)
		for g, evs := range eventsByGroup {
			sub.shardEvents[g] = evs
		}
		merger, err := openMultiGroupChangeStream(ctx, sub, "app", "", nil, "default")
		if err != nil {
			b.Fatalf("openMultiGroupChangeStream: %v", err)
		}
		count := 0
		for {
			_, _, ok, err := merger.TryNext(ctx)
			if err != nil {
				b.Fatalf("TryNext: %v", err)
			}
			if !ok {
				break
			}
			count++
		}
		if count != len(groups)*perShard {
			b.Fatalf("merged count=%d, want %d", count, len(groups)*perShard)
		}
		_ = merger.Close()
	}
}

func TestClusterMultiShardTxn_RejectsNonExactIDFilterBeforeStaging(t *testing.T) {
	cases := []struct {
		name string
		cmd  func(lsid bson.D, txnNum int64) bson.D
	}{
		{
			name: "delete_multi_field_filter",
			cmd: func(lsid bson.D, txnNum int64) bson.D {
				return bson.D{
					{Key: "delete", Value: "users"},
					{Key: "deletes", Value: bson.A{
						bson.D{{Key: "q", Value: bson.D{{Key: "_id", Value: "u0"}}}, {Key: "limit", Value: int32(1)}},
						bson.D{{Key: "q", Value: bson.D{{Key: "_id", Value: "u1"}, {Key: "status", Value: "pending"}}}, {Key: "limit", Value: int32(1)}},
					}},
					{Key: "$db", Value: "app"},
					{Key: "lsid", Value: lsid},
					{Key: "txnNumber", Value: txnNum},
					{Key: "autocommit", Value: false},
				}
			},
		},
		{
			name: "update_multi_field_filter",
			cmd: func(lsid bson.D, txnNum int64) bson.D {
				return bson.D{
					{Key: "update", Value: "users"},
					{Key: "updates", Value: bson.A{
						bson.D{
							{Key: "q", Value: bson.D{{Key: "_id", Value: "u1"}, {Key: "status", Value: "pending"}}},
							{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: "done"}}}}},
						},
					}},
					{Key: "$db", Value: "app"},
					{Key: "lsid", Value: lsid},
					{Key: "txnNumber", Value: txnNum},
					{Key: "autocommit", Value: false},
				}
			},
		},
		{
			name: "delete_operator_id_filter",
			cmd: func(lsid bson.D, txnNum int64) bson.D {
				return bson.D{
					{Key: "delete", Value: "users"},
					{Key: "deletes", Value: bson.A{
						bson.D{{Key: "q", Value: bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: bson.A{"u1"}}}}}}, {Key: "limit", Value: int32(1)}},
					}},
					{Key: "$db", Value: "app"},
					{Key: "lsid", Value: lsid},
					{Key: "txnNumber", Value: txnNum},
					{Key: "autocommit", Value: false},
				}
			},
		},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sub := newTestMultiShardSubmitter()
			sub.setRoute("app", "users", "group-a", 1)
			sub.setRoute("app", "orders", "group-b", 1)

			server, _ := openClusterTestGatewayServer(t, 0, sub)
			lsid := testSessionDoc(byte(0x51 + i))
			txnNum := int64(i + 1)

			// Start cross-shard txn with a valid insert on group-b.
			assertOK(t, serveCommand(t, server, 1, bson.D{
				{Key: "insert", Value: "orders"},
				{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "o1"}}}},
				{Key: "$db", Value: "app"},
				{Key: "lsid", Value: lsid},
				{Key: "txnNumber", Value: txnNum},
				{Key: "startTransaction", Value: true},
				{Key: "autocommit", Value: false},
			}))

			// Unsupported filter must fail closed with BadValue before staging any mutation.
			resp := serveCommand(t, server, 2, tc.cmd(lsid, txnNum))
			if code, ok := bson.Raw(resp).Lookup("code").Int32OK(); !ok || code != commandCodeBadValue {
				t.Fatalf("expected BadValue (%d), got resp=%v", commandCodeBadValue, resp)
			}

			// Verify zero writes were prepared or committed on any shard.
			if got := len(sub.snapshotCommitted("group-a")) + len(sub.snapshotCommitted("group-b")); got != 0 {
				t.Fatalf("expected 0 committed writes after rejected filter, got %d", got)
			}
		})
	}
}

func TestClusterMultiShardTxn_AmbiguousCoordinatorDecisionRetryConverges(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "ErrCommitAmbiguous", err: collections.ErrCommitAmbiguous},
		{name: "DeadlineExceeded", err: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sub := newTestMultiShardSubmitter()
			sub.setRoute("app", "users", "group-a", 1)
			sub.setRoute("app", "orders", "group-b", 1)
			sub.decisionFailOnce = tc.err

			server, _ := openClusterTestGatewayServer(t, 0, sub)
			lsid := testSessionDoc(0x52)

			assertOK(t, serveCommand(t, server, 1, bson.D{
				{Key: "insert", Value: "users"},
				{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "u1"}}}},
				{Key: "$db", Value: "app"},
				{Key: "lsid", Value: lsid},
				{Key: "txnNumber", Value: int64(1)},
				{Key: "startTransaction", Value: true},
				{Key: "autocommit", Value: false},
			}))
			assertOK(t, serveCommand(t, server, 2, bson.D{
				{Key: "insert", Value: "orders"},
				{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "o1"}}}},
				{Key: "$db", Value: "app"},
				{Key: "lsid", Value: lsid},
				{Key: "txnNumber", Value: int64(1)},
				{Key: "autocommit", Value: false},
			}))

			// First commitTransaction hits ambiguous coordinator decision -> UnknownTransactionCommitResult.
			firstCommit := serveCommand(t, server, 3, bson.D{
				{Key: "commitTransaction", Value: int32(1)},
				{Key: "$db", Value: "admin"},
				{Key: "lsid", Value: lsid},
				{Key: "txnNumber", Value: int64(1)},
				{Key: "autocommit", Value: false},
			})
			if !responseHasErrorLabel(bson.Raw(firstCommit), "UnknownTransactionCommitResult") {
				t.Fatalf("expected UnknownTransactionCommitResult label on ambiguous decision, got %v", firstCommit)
			}
			// Neither shard should have committed yet.
			if got := len(sub.snapshotCommitted("group-a")) + len(sub.snapshotCommitted("group-b")); got != 0 {
				t.Fatalf("expected 0 committed writes before decision retry, got %d", got)
			}

			// Second idempotent commitTransaction retries RecordCoordinatorDecision and drives Phase-2 commits to ok: 1.
			retryCommit := serveCommand(t, server, 4, bson.D{
				{Key: "commitTransaction", Value: int32(1)},
				{Key: "$db", Value: "admin"},
				{Key: "lsid", Value: lsid},
				{Key: "txnNumber", Value: int64(1)},
				{Key: "autocommit", Value: false},
			})
			assertOK(t, retryCommit)

			sub.mu.Lock()
			decCalls := sub.decisionCalls
			sub.mu.Unlock()
			if decCalls != 2 {
				t.Fatalf("expected 2 RecordCoordinatorDecision calls (initial ambiguous + retry), got %d", decCalls)
			}
			if got := len(sub.snapshotCommitted("group-a")); got != 1 {
				t.Fatalf("group-a committed=%d, want 1", got)
			}
			if got := len(sub.snapshotCommitted("group-b")); got != 1 {
				t.Fatalf("group-b committed=%d, want 1", got)
			}

			// Third commitTransaction is idempotent and returns cached ok: 1 without extra calls.
			thirdCommit := serveCommand(t, server, 5, bson.D{
				{Key: "commitTransaction", Value: int32(1)},
				{Key: "$db", Value: "admin"},
				{Key: "lsid", Value: lsid},
				{Key: "txnNumber", Value: int64(1)},
				{Key: "autocommit", Value: false},
			})
			assertOK(t, thirdCommit)
		})
	}
}

func TestClusterMultiGroupChangeStream_ZeroPositionShardExplicitResume(t *testing.T) {
	baseTime := time.Unix(1700000000, 0).UTC()
	sub := newTestMultiGroupChangeStreamSubmitter([]string{"group-a", "group-b"})
	sub.headAtNil = true
	sub.shardEvents["group-a"] = []collections.ChangeEvent{
		makeTestChangeEvent("app.items", "a1", baseTime.Add(1*time.Millisecond), 1, 0),
		makeTestChangeEvent("app.items", "a2", baseTime.Add(3*time.Millisecond), 3, 0),
	}
	sub.shardEvents["group-b"] = []collections.ChangeEvent{
		makeTestChangeEvent("app.items", "b1", baseTime.Add(2*time.Millisecond), 2, 0),
	}

	// Composite token where group-a is at LSN=1 and group-b is explicitly at zero position (no events at cursor creation).
	compTok := CompositeResumeToken{
		Groups: map[string]collections.ChangeResumeToken{
			"group-a": {LSN: 1, OpIndex: 0},
			"group-b": {},
		},
	}

	ctx := context.Background()
	mg, err := openMultiGroupChangeStream(ctx, sub, "app", "", &compTok, "default")
	if err != nil {
		t.Fatalf("openMultiGroupChangeStream: %v", err)
	}
	defer func() { _ = mg.Close() }()

	// Verify group-b received explicit non-nil 13-byte canonical zero token bytes (not nil).
	wantZeroBytes := (collections.ChangeResumeToken{}).EncodeBytes()
	sub.mu.Lock()
	bTokens := sub.openResumeTokens["group-b"]
	sub.mu.Unlock()
	if len(bTokens) != 1 || bTokens[0] == nil || !bytes.Equal(bTokens[0], wantZeroBytes) {
		t.Fatalf("group-b resumeAfter=%v, want non-nil canonical zero token %x", bTokens, wantZeroBytes)
	}

	// Both b1 (from zero-position group-b) and a2 (from group-a after LSN=1) must be replayed in order.
	var gotIDs []string
	for {
		ev, _, ok, err := mg.TryNext(ctx)
		if err != nil {
			t.Fatalf("TryNext: %v", err)
		}
		if !ok {
			break
		}
		gotIDs = append(gotIDs, string(ev.DocumentID))
	}
	if len(gotIDs) != 2 || gotIDs[0] != "b1" || gotIDs[1] != "a2" {
		t.Fatalf("replayed IDs=%v, want [b1 a2]", gotIDs)
	}

	// Also verify reconnectShard on a zero-position shard passes explicit canonical zero token bytes (not nil).
	sub2 := newTestMultiGroupChangeStreamSubmitter([]string{"group-z"})
	sub2.headAtNil = true
	mg2, err := openMultiGroupChangeStream(ctx, sub2, "app", "", nil, "default")
	if err != nil {
		t.Fatalf("openMultiGroupChangeStream(sub2): %v", err)
	}
	defer func() { _ = mg2.Close() }()

	sub2.mu.Lock()
	sub2.shardEvents["group-z"] = []collections.ChangeEvent{
		makeTestChangeEvent("app.items", "z1", baseTime.Add(5*time.Millisecond), 5, 0),
	}
	sub2.mu.Unlock()
	if err := mg2.reconnectShard(ctx, mg2.shards[0]); err != nil {
		t.Fatalf("reconnectShard: %v", err)
	}
	sub2.mu.Lock()
	zTokens := sub2.openResumeTokens["group-z"]
	sub2.mu.Unlock()
	if len(zTokens) != 2 || zTokens[0] != nil || zTokens[1] == nil || !bytes.Equal(zTokens[1], wantZeroBytes) {
		t.Fatalf("group-z open tokens=%v, want [nil, %x]", zTokens, wantZeroBytes)
	}
	ev, _, ok, err := mg2.TryNext(ctx)
	if err != nil || !ok || string(ev.DocumentID) != "z1" {
		t.Fatalf("expected z1 after zero-position reconnect, got ev=%v ok=%v err=%v", ev, ok, err)
	}
}

func TestClusterMultiGroupChangeStream_ConcurrentNextAndCloseRace(t *testing.T) {
	for iter := 0; iter < 32; iter++ {
		sub := newTestMultiGroupChangeStreamSubmitter([]string{"group-a", "group-b", "group-c"})
		mg, err := openMultiGroupChangeStream(context.Background(), sub, "app", "", nil, "default")
		if err != nil {
			t.Fatalf("openMultiGroupChangeStream: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		errCh := make(chan error, 1)
		go func() {
			_, _, nextErr := mg.Next(ctx)
			errCh <- nextErr
		}()

		// Concurrently close the multi-group stream (simulating killCursors / cursor reap / shutdown).
		if iter%2 == 0 {
			time.Sleep(time.Duration(iter%5) * time.Millisecond)
		}
		if closeErr := mg.Close(); closeErr != nil {
			cancel()
			t.Fatalf("Close: %v", closeErr)
		}
		// Second Close must be a no-op.
		if closeErr := mg.Close(); closeErr != nil {
			cancel()
			t.Fatalf("second Close: %v", closeErr)
		}

		select {
		case nextErr := <-errCh:
			if !errors.Is(nextErr, collections.ErrChangeStreamClosed) {
				cancel()
				t.Fatalf("iter %d: Next() returned %v, want ErrChangeStreamClosed", iter, nextErr)
			}
		case <-time.After(1500 * time.Millisecond):
			cancel()
			t.Fatalf("iter %d: Next() did not wake up promptly after Close()", iter)
		}
		cancel()
	}
}

func TestClusterMultiGroupChangeStream_FullDocumentPropagatedOnOpenAndReconnect(t *testing.T) {
	baseTime := time.Unix(1700000000, 0).UTC()
	sub := newTestMultiGroupChangeStreamSubmitter([]string{"group-a", "group-b"})
	sub.shardEvents["group-a"] = []collections.ChangeEvent{
		makeTestChangeEvent("app.items", "a1", baseTime.Add(1*time.Millisecond), 1, 0),
		makeTestChangeEvent("app.items", "a2", baseTime.Add(2*time.Millisecond), 2, 0),
	}
	sub.shardEvents["group-b"] = []collections.ChangeEvent{
		makeTestChangeEvent("app.items", "b1", baseTime.Add(3*time.Millisecond), 3, 0),
	}
	sub.failOnceGroup = "group-a"
	sub.failOnceAtIdx = 1
	sub.failOnceErr = ErrClusterTxnSteppedDown

	server, _ := openClusterTestGatewayServer(t, 0, sub)
	resp := serveCommand(t, server, 1, bson.D{
		{Key: "aggregate", Value: int32(1)},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$changeStream", Value: bson.D{
				{Key: "fullDocument", Value: "updateLookup"},
			}}},
		}},
		{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: int32(10)}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp)

	sub.mu.Lock()
	aModes := append([]string(nil), sub.openFullDocument["group-a"]...)
	bModes := append([]string(nil), sub.openFullDocument["group-b"]...)
	sub.mu.Unlock()

	// group-a opened initially AND reconnected on failover -> 2 calls, both "updateLookup".
	if len(aModes) != 2 || aModes[0] != "updateLookup" || aModes[1] != "updateLookup" {
		t.Fatalf("group-a fullDocument modes=%v, want [updateLookup updateLookup]", aModes)
	}
	if len(bModes) != 1 || bModes[0] != "updateLookup" {
		t.Fatalf("group-b fullDocument modes=%v, want [updateLookup]", bModes)
	}
}

func TestClusterMultiShard2PCPrepareFailureAbortsEveryAttemptedParticipant(t *testing.T) {
	sub := newTestMultiShardSubmitter()
	sub.setRoute("app", "users", "group-a", 1)
	sub.setRoute("app", "orders", "group-b", 2)
	sub.setRoute("app", "audit", "group-c", 3)
	// group-a succeeds prepare; group-b durably prepares then times out before replying;
	// group-c fails prepare with a write conflict.
	sub.prepareDurablyThenErrByGroup["group-b"] = context.DeadlineExceeded
	sub.prepareErrByGroup["group-c"] = collections.ErrTxnConflict

	server, _ := openClusterTestGatewayServer(t, 0, sub)
	lsid := testSessionDoc(0x61)

	for i, coll := range []string{"users", "orders", "audit"} {
		cmd := bson.D{
			{Key: "insert", Value: coll},
			{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: fmt.Sprintf("p-%d", i)}}}},
			{Key: "$db", Value: "app"},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: int64(1)},
			{Key: "autocommit", Value: false},
		}
		if i == 0 {
			cmd = append(cmd, bson.E{Key: "startTransaction", Value: true})
		}
		assertOK(t, serveCommand(t, server, int32(i+1), cmd))
	}

	commitResp := serveCommand(t, server, 10, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	if okVal, _ := bson.Raw(commitResp).Lookup("ok").DoubleOK(); okVal != 0 {
		t.Fatalf("expected commit failure on Phase-1 failure, got ok=%v", okVal)
	}

	sub.mu.Lock()
	defer sub.mu.Unlock()
	for _, gid := range []string{"group-a", "group-b", "group-c"} {
		if sub.abortCalls[gid] != 1 {
			t.Fatalf("expected AbortShardTransaction invoked on %s (abortCalls=%v)", gid, sub.abortCalls)
		}
		if sub.commitCalls[gid] != 0 {
			t.Fatalf("expected 0 commits on %s, got %d", gid, sub.commitCalls[gid])
		}
	}
	if len(sub.decisions) != 1 || sub.decisions[0].decision != DecisionAbort {
		t.Fatalf("expected 1 DecisionAbort coordinator record, got %+v", sub.decisions)
	}
	if len(sub.decisions[0].participants) != 3 {
		t.Fatalf("expected DecisionAbort to record all 3 attempted participants, got %+v", sub.decisions[0].participants)
	}
	for txnID, byGroup := range sub.prepared {
		if len(byGroup) > 0 {
			t.Fatalf("expected all prepared shard state (including timed-out group-b) cleaned up for txn %s, remaining=%v", txnID, byGroup)
		}
	}
}

func TestClusterMultiShardTxn_InsertOpAndDuplicateKey(t *testing.T) {
	sub := newTestMultiShardSubmitter()
	sub.setRoute("app", "users", "group-a", 1)
	sub.setRoute("app", "orders", "group-b", 1)
	sub.seedDocument(t, "group-a", "app", "users", bson.D{{Key: "_id", Value: "u1"}, {Key: "name", Value: "original"}})

	server, _ := openClusterTestGatewayServer(t, 0, sub)
	lsid := testSessionDoc(0x62)

	// Txn 1: duplicate insert against existing shard document u1 fails with DuplicateKey (11000) without staging.
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "users"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "u2"}, {Key: "name", Value: "bob"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	}))
	dupExisting := serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "users"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "u1"}, {Key: "name", Value: "overwrite"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	if code, ok := bson.Raw(dupExisting).Lookup("code").Int32OK(); !ok || code != mongoTxnCodeDuplicateKey {
		t.Fatalf("expected DuplicateKey (11000) for existing shard doc u1, got resp=%v", bson.Raw(dupExisting))
	}

	// Txn 2: duplicate insert against already-staged doc u2 in the same transaction fails with DuplicateKey (11000).
	assertOK(t, serveCommand(t, server, 3, bson.D{
		{Key: "insert", Value: "users"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "u2"}, {Key: "name", Value: "bob"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	}))
	dupStaged := serveCommand(t, server, 4, bson.D{
		{Key: "insert", Value: "users"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "u2"}, {Key: "name", Value: "bob2"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(2)},
		{Key: "autocommit", Value: false},
	})
	if code, ok := bson.Raw(dupStaged).Lookup("code").Int32OK(); !ok || code != mongoTxnCodeDuplicateKey {
		t.Fatalf("expected DuplicateKey (11000) for already-staged doc u2, got resp=%v", bson.Raw(dupStaged))
	}

	// Txn 3: valid cross-shard inserts commit with ClusterTxnWriteInsert and leave u1 untouched.
	assertOK(t, serveCommand(t, server, 5, bson.D{
		{Key: "insert", Value: "users"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "u2"}, {Key: "name", Value: "bob"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(3)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	}))
	assertOK(t, serveCommand(t, server, 6, bson.D{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "o1"}, {Key: "total", Value: int32(10)}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(3)},
		{Key: "autocommit", Value: false},
	}))
	assertOK(t, serveCommand(t, server, 7, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(3)},
		{Key: "autocommit", Value: false},
	}))

	groupAWrites := sub.snapshotCommitted("group-a")
	if len(groupAWrites) != 1 {
		t.Fatalf("expected 1 committed write on group-a (u2 only), got %d", len(groupAWrites))
	}
	if groupAWrites[0].Op != ClusterTxnWriteInsert {
		t.Fatalf("expected insert to stage ClusterTxnWriteInsert(%d), got %d", ClusterTxnWriteInsert, groupAWrites[0].Op)
	}
	groupBWrites := sub.snapshotCommitted("group-b")
	if len(groupBWrites) != 1 || groupBWrites[0].Op != ClusterTxnWriteInsert {
		t.Fatalf("expected 1 ClusterTxnWriteInsert on group-b, got %+v", groupBWrites)
	}
	// Verify u1 was not overwritten on group-a.
	u1ID, _, _ := prepareInsertDocument(mustMarshalBSON(t, bson.D{{Key: "_id", Value: "u1"}}), collections.DocumentFormatBSON)
	u1Doc, found, err := sub.GetShardDocument(context.Background(), "group-a", "app.users", u1ID)
	if err != nil || !found {
		t.Fatalf("expected u1 to remain present on group-a, found=%v err=%v", found, err)
	}
	if name, _ := bson.Raw(u1Doc).Lookup("name").StringValueOK(); name != "original" {
		t.Fatalf("expected u1 name=original (unmodified), got %q", name)
	}
}

func TestClusterMultiShardTxn_UpdateAndDeleteCountsAndUpsert(t *testing.T) {
	sub := newTestMultiShardSubmitter()
	sub.setRoute("app", "users", "group-a", 1)
	sub.setRoute("app", "orders", "group-b", 1)
	sub.seedDocument(t, "group-a", "app", "users", bson.D{{Key: "_id", Value: "u1"}, {Key: "name", Value: "alice"}, {Key: "count", Value: int32(1)}})
	sub.seedDocument(t, "group-b", "app", "orders", bson.D{{Key: "_id", Value: "o1"}, {Key: "status", Value: "open"}})

	server, _ := openClusterTestGatewayServer(t, 0, sub)
	lsid := testSessionDoc(0x63)

	// 1. Update with upsert: false on nonexistent _id -> n: 0, nModified: 0, 0 writes staged.
	missUpd := serveCommand(t, server, 1, bson.D{
		{Key: "update", Value: "users"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "u-missing"}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "name", Value: "nobody"}}}}},
			{Key: "upsert", Value: false},
		}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, missUpd)
	if n, _ := bson.Raw(missUpd).Lookup("n").Int32OK(); n != 0 {
		t.Fatalf("miss update n=%d, want 0", n)
	}
	if nMod, _ := bson.Raw(missUpd).Lookup("nModified").Int32OK(); nMod != 0 {
		t.Fatalf("miss update nModified=%d, want 0", nMod)
	}

	// 2. Update leaving existing doc unchanged -> n: 1, nModified: 0, 0 writes staged.
	noopUpd := serveCommand(t, server, 2, bson.D{
		{Key: "update", Value: "users"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "u1"}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "name", Value: "alice"}}}}},
		}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, noopUpd)
	if n, _ := bson.Raw(noopUpd).Lookup("n").Int32OK(); n != 1 {
		t.Fatalf("noop update n=%d, want 1", n)
	}
	if nMod, _ := bson.Raw(noopUpd).Lookup("nModified").Int32OK(); nMod != 0 {
		t.Fatalf("noop update nModified=%d, want 0", nMod)
	}

	// 3. Modifying update on existing doc -> n: 1, nModified: 1, stages ClusterTxnWriteUpdate.
	modUpd := serveCommand(t, server, 3, bson.D{
		{Key: "update", Value: "users"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "u1"}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "count", Value: int32(2)}}}}},
		}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, modUpd)
	if n, _ := bson.Raw(modUpd).Lookup("n").Int32OK(); n != 1 {
		t.Fatalf("modifying update n=%d, want 1", n)
	}
	if nMod, _ := bson.Raw(modUpd).Lookup("nModified").Int32OK(); nMod != 1 {
		t.Fatalf("modifying update nModified=%d, want 1", nMod)
	}

	// 4. Upsert on nonexistent _id -> n: 1, nModified: 0, upserted=[{_id: "u-upsert"}], stages ClusterTxnWritePut.
	upsertResp := serveCommand(t, server, 4, bson.D{
		{Key: "update", Value: "users"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "u-upsert"}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "name", Value: "bob"}}}}},
			{Key: "upsert", Value: true},
		}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, upsertResp)
	if n, _ := bson.Raw(upsertResp).Lookup("n").Int32OK(); n != 1 {
		t.Fatalf("upsert n=%d, want 1", n)
	}
	if nMod, _ := bson.Raw(upsertResp).Lookup("nModified").Int32OK(); nMod != 0 {
		t.Fatalf("upsert nModified=%d, want 0", nMod)
	}
	if upsertedArr, ok := bson.Raw(upsertResp).Lookup("upserted").ArrayOK(); !ok || len(upsertedArr) == 0 {
		t.Fatalf("expected upserted array in response, got %v", bson.Raw(upsertResp))
	}

	// 5. Delete on nonexistent _id -> n: 0, 0 writes staged.
	missDel := serveCommand(t, server, 5, bson.D{
		{Key: "delete", Value: "orders"},
		{Key: "deletes", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "o-missing"}}},
			{Key: "limit", Value: int32(1)},
		}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, missDel)
	if n, _ := bson.Raw(missDel).Lookup("n").Int32OK(); n != 0 {
		t.Fatalf("miss delete n=%d, want 0", n)
	}

	// 6. Delete existing o1 -> n: 1; second delete of o1 in same txn -> n: 0 (read-your-writes).
	hitDel := serveCommand(t, server, 6, bson.D{
		{Key: "delete", Value: "orders"},
		{Key: "deletes", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "o1"}}},
			{Key: "limit", Value: int32(1)},
		}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, hitDel)
	if n, _ := bson.Raw(hitDel).Lookup("n").Int32OK(); n != 1 {
		t.Fatalf("existing delete n=%d, want 1", n)
	}
	repeatDel := serveCommand(t, server, 7, bson.D{
		{Key: "delete", Value: "orders"},
		{Key: "deletes", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "o1"}}},
			{Key: "limit", Value: int32(1)},
		}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, repeatDel)
	if n, _ := bson.Raw(repeatDel).Lookup("n").Int32OK(); n != 0 {
		t.Fatalf("repeat delete n=%d, want 0", n)
	}

	assertOK(t, serveCommand(t, server, 8, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))

	groupAWrites := sub.snapshotCommitted("group-a")
	if len(groupAWrites) != 2 {
		t.Fatalf("expected 2 committed writes on group-a (1 update + 1 upsert), got %d", len(groupAWrites))
	}
	if groupAWrites[0].Op != ClusterTxnWriteUpdate || groupAWrites[1].Op != ClusterTxnWritePut {
		t.Fatalf("unexpected group-a ops: [%d, %d], want [Update(%d), Put(%d)]",
			groupAWrites[0].Op, groupAWrites[1].Op, ClusterTxnWriteUpdate, ClusterTxnWritePut)
	}
	groupBWrites := sub.snapshotCommitted("group-b")
	if len(groupBWrites) != 1 || groupBWrites[0].Op != ClusterTxnWriteDelete {
		t.Fatalf("expected 1 ClusterTxnWriteDelete on group-b, got %+v", groupBWrites)
	}
}

func TestClusterMultiShardTxn_ConcurrentUpdateWriteConflict(t *testing.T) {
	sub := newTestMultiShardSubmitter()
	sub.setRoute("app", "users", "group-a", 1)
	sub.setRoute("app", "orders", "group-b", 1)
	sub.seedDocument(t, "group-a", "app", "users", bson.D{{Key: "_id", Value: "u1"}, {Key: "count", Value: int32(0)}})

	server, _ := openClusterTestGatewayServer(t, 0, sub)
	lsid1 := testSessionDoc(0x71)
	lsid2 := testSessionDoc(0x72)

	// Both concurrent transactions read count: 0 and apply $inc: {count: 1}.
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "update", Value: "users"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "u1"}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "count", Value: int32(1)}}}}},
		}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid1},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "o1"}, {Key: "from", Value: "txn1"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid1},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))

	assertOK(t, serveCommand(t, server, 3, bson.D{
		{Key: "update", Value: "users"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "u1"}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "count", Value: int32(1)}}}}},
		}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid2},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	}))
	assertOK(t, serveCommand(t, server, 4, bson.D{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "o2"}, {Key: "from", Value: "txn2"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid2},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))

	// First transaction commits count: 1 and o1.
	assertOK(t, serveCommand(t, server, 5, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid1},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))

	// Second transaction must fail closed at prepare with WriteConflict (code 112).
	conflictResp := serveCommand(t, server, 6, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid2},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	if code, ok := bson.Raw(conflictResp).Lookup("code").Int32OK(); !ok || code != mongoTxnCodeWriteConflict {
		t.Fatalf("expected WriteConflict (%d), got resp=%v", mongoTxnCodeWriteConflict, bson.Raw(conflictResp))
	}
	if !responseHasErrorLabel(conflictResp, "TransientTransactionError") {
		t.Fatalf("expected TransientTransactionError label on WriteConflict, got resp=%v", bson.Raw(conflictResp))
	}

	// Verify count == 1 and o2 was never committed (zero lost updates, atomic abort).
	colUsers, err := gatewayCollectionName("app", "users")
	if err != nil {
		t.Fatalf("gatewayCollectionName(users): %v", err)
	}
	u1ID, _, err := prepareInsertDocument(mustMarshalBSON(t, bson.D{{Key: "_id", Value: "u1"}}), collections.DocumentFormatBSON)
	if err != nil {
		t.Fatalf("prepareInsertDocument(u1): %v", err)
	}
	rawU1, found, err := sub.GetShardDocument(context.Background(), "group-a", colUsers, u1ID)
	if err != nil || !found {
		t.Fatalf("expected u1 to exist, found=%v err=%v", found, err)
	}
	if gotCount, ok := bson.Raw(rawU1).Lookup("count").Int32OK(); !ok || gotCount != 1 {
		t.Fatalf("expected u1 count=1 after conflict abort, got %d (ok=%v)", gotCount, ok)
	}
	if gotOrders := sub.snapshotCommitted("group-b"); len(gotOrders) != 1 {
		t.Fatalf("expected only txn1 order committed on group-b, got %d writes", len(gotOrders))
	}

	// Also verify read-your-writes multi-step $inc in a single transaction preserves
	// the first-observed baseline (count: 1) and commits count: 3 cleanly.
	lsid3 := testSessionDoc(0x73)
	assertOK(t, serveCommand(t, server, 7, bson.D{
		{Key: "update", Value: "users"},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "u1"}}},
				{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "count", Value: int32(1)}}}}},
			},
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "u1"}}},
				{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "count", Value: int32(1)}}}}},
			},
		}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid3},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	}))
	assertOK(t, serveCommand(t, server, 8, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid3},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))
	rawU1After, found, err := sub.GetShardDocument(context.Background(), "group-a", colUsers, u1ID)
	if err != nil || !found {
		t.Fatalf("expected u1 after txn3, found=%v err=%v", found, err)
	}
	if gotCount, ok := bson.Raw(rawU1After).Lookup("count").Int32OK(); !ok || gotCount != 3 {
		t.Fatalf("expected u1 count=3 after RYW double $inc, got %d (ok=%v)", gotCount, ok)
	}
}

func TestClusterMultiShardTxn_DeleteItemValidationFailClosed(t *testing.T) {
	cases := []struct {
		name     string
		deletes  bson.A
		wantCode int32
	}{
		{
			name: "invalid_limit_2",
			deletes: bson.A{
				bson.D{{Key: "q", Value: bson.D{{Key: "_id", Value: "u1"}}}, {Key: "limit", Value: int32(2)}},
			},
			wantCode: commandCodeBadValue,
		},
		{
			name: "omitted_limit",
			deletes: bson.A{
				bson.D{{Key: "q", Value: bson.D{{Key: "_id", Value: "u1"}}}},
			},
			wantCode: commandCodeFailedToParse,
		},
		{
			name: "unsupported_collation",
			deletes: bson.A{
				bson.D{
					{Key: "q", Value: bson.D{{Key: "_id", Value: "u1"}}},
					{Key: "limit", Value: int32(1)},
					{Key: "collation", Value: bson.D{{Key: "locale", Value: "en"}}},
				},
			},
			wantCode: commandCodeBadValue,
		},
		{
			name: "unsupported_hint",
			deletes: bson.A{
				bson.D{
					{Key: "q", Value: bson.D{{Key: "_id", Value: "u1"}}},
					{Key: "limit", Value: int32(1)},
					{Key: "hint", Value: "_id_"},
				},
			},
			wantCode: commandCodeBadValue,
		},
		{
			name: "batch_second_item_invalid_stages_nothing",
			deletes: bson.A{
				bson.D{{Key: "q", Value: bson.D{{Key: "_id", Value: "u0"}}}, {Key: "limit", Value: int32(1)}},
				bson.D{{Key: "q", Value: bson.D{{Key: "_id", Value: "u1"}}}, {Key: "limit", Value: int32(2)}},
			},
			wantCode: commandCodeBadValue,
		},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sub := newTestMultiShardSubmitter()
			sub.setRoute("app", "users", "group-a", 1)
			sub.setRoute("app", "orders", "group-b", 1)
			sub.seedDocument(t, "group-a", "app", "users", bson.D{{Key: "_id", Value: "u0"}, {Key: "name", Value: "zero"}})
			sub.seedDocument(t, "group-a", "app", "users", bson.D{{Key: "_id", Value: "u1"}, {Key: "name", Value: "one"}})

			server, _ := openClusterTestGatewayServer(t, 0, sub)
			lsid := testSessionDoc(byte(0x81 + i))
			txnNum := int64(i + 1)

			assertOK(t, serveCommand(t, server, 1, bson.D{
				{Key: "insert", Value: "orders"},
				{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "o1"}}}},
				{Key: "$db", Value: "app"},
				{Key: "lsid", Value: lsid},
				{Key: "txnNumber", Value: txnNum},
				{Key: "startTransaction", Value: true},
				{Key: "autocommit", Value: false},
			}))

			resp := serveCommand(t, server, 2, bson.D{
				{Key: "delete", Value: "users"},
				{Key: "deletes", Value: tc.deletes},
				{Key: "$db", Value: "app"},
				{Key: "lsid", Value: lsid},
				{Key: "txnNumber", Value: txnNum},
				{Key: "autocommit", Value: false},
			})
			if code, ok := bson.Raw(resp).Lookup("code").Int32OK(); !ok || code != tc.wantCode {
				t.Fatalf("expected error code %d, got resp=%v", tc.wantCode, bson.Raw(resp))
			}

			// Verify zero writes were prepared or committed on any shard and u0/u1 remain intact.
			if got := len(sub.snapshotCommitted("group-a")) + len(sub.snapshotCommitted("group-b")); got != 0 {
				t.Fatalf("expected 0 committed writes after rejected delete, got %d", got)
			}
			colUsers, err := gatewayCollectionName("app", "users")
			if err != nil {
				t.Fatalf("gatewayCollectionName(users): %v", err)
			}
			for _, idStr := range []string{"u0", "u1"} {
				idBytes, _, err := prepareInsertDocument(mustMarshalBSON(t, bson.D{{Key: "_id", Value: idStr}}), collections.DocumentFormatBSON)
				if err != nil {
					t.Fatalf("prepareInsertDocument(%s): %v", idStr, err)
				}
				if _, found, err := sub.GetShardDocument(context.Background(), "group-a", colUsers, idBytes); err != nil || !found {
					t.Fatalf("expected %s to remain intact after rejected delete, found=%v err=%v", idStr, found, err)
				}
			}
		})
	}
}

func TestClusterMultiShardTxn_NoOpUpdateRetainsFirstReadBaseline(t *testing.T) {
	sub := newTestMultiShardSubmitter()
	sub.setRoute("app", "users", "group-a", 1)
	sub.setRoute("app", "orders", "group-b", 1)
	sub.seedDocument(t, "group-a", "app", "users", bson.D{{Key: "_id", Value: "u1"}, {Key: "count", Value: int32(0)}})

	server, _ := openClusterTestGatewayServer(t, 0, sub)
	lsidA := testSessionDoc(0x81)
	lsidB := testSessionDoc(0x82)

	// Txn A performs a no-op $set: {count: 0} against count: 0.
	noopResp := serveCommand(t, server, 1, bson.D{
		{Key: "update", Value: "users"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "u1"}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "count", Value: int32(0)}}}}},
		}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsidA},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, noopResp)
	if n, ok := bson.Raw(noopResp).Lookup("n").Int32OK(); !ok || n != 1 {
		t.Fatalf("expected no-op update n=1, got %d (ok=%v)", n, ok)
	}
	if nMod, ok := bson.Raw(noopResp).Lookup("nModified").Int32OK(); !ok || nMod != 0 {
		t.Fatalf("expected no-op update nModified=0, got %d (ok=%v)", nMod, ok)
	}

	// Txn B concurrently updates u1 to count: 1 and commits.
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "update", Value: "users"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "u1"}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "count", Value: int32(1)}}}}},
		}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsidB},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	}))
	assertOK(t, serveCommand(t, server, 3, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsidB},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))

	// Txn A now increments u1 ($inc: {count: 1}) and writes to group-b.
	// It must compute count: 1 from its first-read baseline (count: 0) rather than
	// re-reading count: 1 from the shard, and therefore fail at prepare with WriteConflict.
	incResp := serveCommand(t, server, 4, bson.D{
		{Key: "update", Value: "users"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "u1"}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "count", Value: int32(1)}}}}},
		}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsidA},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, incResp)
	assertOK(t, serveCommand(t, server, 5, bson.D{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "oA"}, {Key: "from", Value: "txnA"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsidA},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))

	commitResp := serveCommand(t, server, 6, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsidA},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	if code, ok := bson.Raw(commitResp).Lookup("code").Int32OK(); !ok || code != mongoTxnCodeWriteConflict {
		t.Fatalf("expected WriteConflict (%d) after no-op first-read baseline changed, got resp=%v", mongoTxnCodeWriteConflict, bson.Raw(commitResp))
	}
	if !responseHasErrorLabel(commitResp, "TransientTransactionError") {
		t.Fatalf("expected TransientTransactionError label on WriteConflict, got resp=%v", bson.Raw(commitResp))
	}

	// Verify u1 remains count: 1 and oA was never committed on group-b.
	colUsers, err := gatewayCollectionName("app", "users")
	if err != nil {
		t.Fatalf("gatewayCollectionName(users): %v", err)
	}
	u1ID, _, err := prepareInsertDocument(mustMarshalBSON(t, bson.D{{Key: "_id", Value: "u1"}}), collections.DocumentFormatBSON)
	if err != nil {
		t.Fatalf("prepareInsertDocument(u1): %v", err)
	}
	rawU1, found, err := sub.GetShardDocument(context.Background(), "group-a", colUsers, u1ID)
	if err != nil || !found {
		t.Fatalf("expected u1 to exist, found=%v err=%v", found, err)
	}
	if gotCount, ok := bson.Raw(rawU1).Lookup("count").Int32OK(); !ok || gotCount != 1 {
		t.Fatalf("expected u1 count=1 after Txn A conflict abort, got %d (ok=%v)", gotCount, ok)
	}
	if gotOrders := sub.snapshotCommitted("group-b"); len(gotOrders) != 0 {
		t.Fatalf("expected 0 committed writes on group-b after Txn A abort, got %d", len(gotOrders))
	}
}

func TestClusterMultiGroupChangeStream_UnmaterializedRemoteTemplateV1FailsClosed(t *testing.T) {
	baseTime := time.Unix(1700000000, 0).UTC()
	makeTemplateUpdateEvent := func() collections.ChangeEvent {
		ev := makeTestChangeEvent("app.items", "u1", baseTime.Add(1*time.Millisecond), 1, 0)
		ev.OperationType = collections.ChangeOpUpdate
		ev.DocumentFormat = collections.DocumentFormatTemplateV1
		// Non-JSON binary payload simulating an unmaterialized shard-local TemplateV1 document.
		ev.FullDocument = []byte{0x01, 0x00, 0x02, 0x03, 0xff}
		return ev
	}

	t.Run("firstBatch_fails_closed", func(t *testing.T) {
		sub := newTestMultiGroupChangeStreamSubmitter([]string{"group-a", "group-b"})
		sub.shardEvents["group-a"] = []collections.ChangeEvent{makeTemplateUpdateEvent()}

		server, _ := openClusterTestGatewayServer(t, 0, sub)
		server.Collections = nil

		resp := serveCommand(t, server, 1, bson.D{
			{Key: "aggregate", Value: int32(1)},
			{Key: "pipeline", Value: bson.A{
				bson.D{{Key: "$changeStream", Value: bson.D{
					{Key: "fullDocument", Value: "updateLookup"},
				}}},
			}},
			{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: int32(10)}}},
			{Key: "$db", Value: "app"},
		})
		if okVal, ok := bson.Raw(resp).Lookup("ok").DoubleOK(); !ok || okVal != 0 {
			t.Fatalf("expected error (ok=0) for unmaterialized remote TemplateV1 fullDocument, got resp=%v", bson.Raw(resp))
		}
		if code, ok := bson.Raw(resp).Lookup("code").Int32OK(); !ok || code != commandCodeBadValue {
			t.Fatalf("expected BadValue (%d), got code=%d resp=%v", commandCodeBadValue, code, bson.Raw(resp))
		}
		if msg, ok := bson.Raw(resp).Lookup("errmsg").StringValueOK(); !ok || !strings.Contains(msg, "fullDocument") {
			t.Fatalf("expected errmsg mentioning fullDocument, got %q", msg)
		}
	})

	t.Run("getMore_fails_closed_without_acknowledging", func(t *testing.T) {
		sub := newTestMultiGroupChangeStreamSubmitter([]string{"group-a", "group-b"})
		sub.shardEvents["group-a"] = []collections.ChangeEvent{makeTemplateUpdateEvent()}

		server, _ := openClusterTestGatewayServer(t, 0, sub)
		server.Collections = nil

		openResp := serveCommand(t, server, 1, bson.D{
			{Key: "aggregate", Value: int32(1)},
			{Key: "pipeline", Value: bson.A{
				bson.D{{Key: "$changeStream", Value: bson.D{
					{Key: "fullDocument", Value: "updateLookup"},
				}}},
			}},
			{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: int32(0)}}},
			{Key: "$db", Value: "app"},
		})
		assertOK(t, openResp)
		cursorID, ok := bson.Raw(openResp).Lookup("cursor", "id").Int64OK()
		if !ok || cursorID == 0 {
			t.Fatalf("expected open cursor id, got resp=%v", bson.Raw(openResp))
		}

		for attempt := 1; attempt <= 2; attempt++ {
			moreResp := serveCommand(t, server, int32(attempt+1), bson.D{
				{Key: "getMore", Value: cursorID},
				{Key: "collection", Value: "$cmd.aggregate"},
				{Key: "batchSize", Value: int32(10)},
				{Key: "maxTimeMS", Value: int32(50)},
				{Key: "$db", Value: "app"},
			})
			if okVal, ok := bson.Raw(moreResp).Lookup("ok").DoubleOK(); !ok || okVal != 0 {
				t.Fatalf("attempt %d: expected error (ok=0) for unmaterialized remote TemplateV1 fullDocument, got resp=%v", attempt, bson.Raw(moreResp))
			}
			if code, ok := bson.Raw(moreResp).Lookup("code").Int32OK(); !ok || code != commandCodeBadValue {
				t.Fatalf("attempt %d: expected BadValue (%d), got code=%d resp=%v", attempt, commandCodeBadValue, code, bson.Raw(moreResp))
			}
		}
	})
}

func mustMarshalBSON(t *testing.T, doc bson.D) []byte {
	t.Helper()
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	return raw
}

func TestFormatClusterTxnID_PrincipalDisambiguation(t *testing.T) {
	uuid := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	cases := []mongoTxnKey{
		{principal: AuthUser{}, sessionUUID: uuid, txnNumber: 1},
		{principal: AuthUser{AuthDB: "admin", Username: "alice", Incarnation: 1}, sessionUUID: uuid, txnNumber: 1},
		{principal: AuthUser{AuthDB: "app", Username: "alice", Incarnation: 1}, sessionUUID: uuid, txnNumber: 1},
		{principal: AuthUser{AuthDB: "admin", Username: "alice", Incarnation: 2}, sessionUUID: uuid, txnNumber: 1},
		{principal: AuthUser{AuthDB: "a:b", Username: "c", Incarnation: 1}, sessionUUID: uuid, txnNumber: 1},
		{principal: AuthUser{AuthDB: "a", Username: "b:c", Incarnation: 1}, sessionUUID: uuid, txnNumber: 1},
	}
	seen := make(map[string]int, len(cases))
	for i, k := range cases {
		id := formatClusterTxnID(k)
		if prev, dup := seen[id]; dup {
			t.Fatalf("collision between case %d and case %d: id=%q", prev, i, id)
		}
		seen[id] = i
	}
}

func TestClusterMultiShard2PC_PendingRecoverySurvivesOutcomeCacheEvictionAndTTL(t *testing.T) {
	sub := newTestMultiShardSubmitter()
	sub.setRoute("app", "users", "group-a", 1)
	sub.setRoute("app", "orders", "group-b", 1)
	sub.commitErrByGroup["group-b"] = errors.New("transient shard commit timeout")

	server, _ := openClusterTestGatewayServer(t, 0, sub)

	lsid := testSessionDoc(0x9a)
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "users"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "u-evict"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "startTransaction", Value: true},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "o-evict"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))

	// First commitTransaction fails in Phase 2 -> UnknownTransactionCommitResult,
	// retaining recovery state outside the evictable completed outcome cache.
	resp1 := serveCommand(t, server, 3, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	raw1 := bson.Raw(resp1)
	if okVal, _ := raw1.Lookup("ok").DoubleOK(); okVal != 0 {
		t.Fatalf("expected ambiguous commit error on first attempt, got ok=%v", okVal)
	}
	if !responseHasErrorLabel(raw1, "UnknownTransactionCommitResult") {
		t.Fatalf("expected UnknownTransactionCommitResult label")
	}

	// Overflow the completed outcome cache past mongoTxnMaxCompleted and advance
	// past mongoTxnCompletedOutcomeTT to prove pendingRecovery is never evicted.
	mgr := server.txnManagerForServer()
	now := time.Now().UnixNano()
	mgr.mu.Lock()
	if len(mgr.pendingRecovery) != 1 {
		mgr.mu.Unlock()
		t.Fatalf("expected 1 pendingRecovery entry, got %d", len(mgr.pendingRecovery))
	}
	for i := 0; i < mongoTxnMaxCompleted+64; i++ {
		var uuid [16]byte
		uuid[0] = 0xfe
		uuid[1] = byte(i >> 8)
		uuid[2] = byte(i)
		mgr.recordCompletedLocked(mongoTxnKey{sessionUUID: uuid, txnNumber: 1}, mongoTxnOutcomeCommitted, nil, now)
	}
	mgr.sweepLocked(now + int64(2*mongoTxnCompletedOutcomeTT))
	if len(mgr.completed) != 0 {
		mgr.mu.Unlock()
		t.Fatalf("expected evictable completed cache to expire after TTL, got %d entries", len(mgr.completed))
	}
	if len(mgr.pendingRecovery) != 1 {
		mgr.mu.Unlock()
		t.Fatalf("expected pendingRecovery to survive capacity eviction and TTL sweep, got %d", len(mgr.pendingRecovery))
	}
	mgr.mu.Unlock()

	// Clear transient Phase-2 error and retry commitTransaction -> must converge
	// to ok: 1, commit both shards, and move out of pendingRecovery into completed.
	sub.mu.Lock()
	delete(sub.commitErrByGroup, "group-b")
	sub.mu.Unlock()

	resp2 := serveCommand(t, server, 4, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, resp2)

	mgr.mu.Lock()
	if len(mgr.pendingRecovery) != 0 {
		mgr.mu.Unlock()
		t.Fatalf("expected pendingRecovery to be cleared after Phase-2 convergence, got %d", len(mgr.pendingRecovery))
	}
	if len(mgr.completed) != 1 {
		mgr.mu.Unlock()
		t.Fatalf("expected finalized outcome in completed cache, got %d", len(mgr.completed))
	}
	mgr.mu.Unlock()
}

func TestClusterMultiShard2PC_AbortCleanupFailureRetainsRecoveryUntilConverged(t *testing.T) {
	sub := newTestMultiShardSubmitter()
	sub.setRoute("app", "users", "group-a", 1)
	sub.setRoute("app", "orders", "group-b", 1)
	sub.prepareErrByGroup["group-b"] = collections.ErrTxnConflict
	sub.decisionErr = errors.New("coordinator unavailable during abort")
	sub.abortErrByGroup["group-a"] = errors.New("group-a abort timeout")

	server, _ := openClusterTestGatewayServer(t, 0, sub)

	lsid := testSessionDoc(0x9b)
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "users"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "u-abort-rec"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "startTransaction", Value: true},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "o-abort-rec"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))

	// Commit fails in Phase 1, and both DecisionAbort and AbortShardTransaction("group-a") fail.
	commitResp := serveCommand(t, server, 3, bson.D{
		{Key: "commitTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	rawCommit := bson.Raw(commitResp)
	if okVal, _ := rawCommit.Lookup("ok").DoubleOK(); okVal != 0 {
		t.Fatalf("expected commit failure on Phase-1 conflict, got ok=%v", okVal)
	}

	mgr := server.txnManagerForServer()
	mgr.mu.Lock()
	if len(mgr.pendingRecovery) != 1 {
		mgr.mu.Unlock()
		t.Fatalf("expected abort cleanup failure to retain pendingRecovery entry, got %d", len(mgr.pendingRecovery))
	}
	mgr.mu.Unlock()

	// While outage persists, abortTransaction retry MUST NOT return cached ok: 1.
	abortResp1 := serveCommand(t, server, 4, bson.D{
		{Key: "abortTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	rawAbort1 := bson.Raw(abortResp1)
	if okVal, _ := rawAbort1.Lookup("ok").DoubleOK(); okVal != 0 {
		t.Fatalf("expected abortTransaction retry to fail while abort cleanup is unresolved, got ok=%v", okVal)
	}
	mgr.mu.Lock()
	if len(mgr.pendingRecovery) != 1 {
		mgr.mu.Unlock()
		t.Fatalf("expected pendingRecovery to remain retained after failed abort retry, got %d", len(mgr.pendingRecovery))
	}
	mgr.mu.Unlock()

	// Once group-a abort connectivity returns, abortTransaction retry aborts
	// group-a, clears pendingRecovery, and returns ok: 1.
	sub.mu.Lock()
	delete(sub.abortErrByGroup, "group-a")
	sub.mu.Unlock()

	abortResp2 := serveCommand(t, server, 5, bson.D{
		{Key: "abortTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, abortResp2)

	mgr.mu.Lock()
	if len(mgr.pendingRecovery) != 0 {
		mgr.mu.Unlock()
		t.Fatalf("expected pendingRecovery cleared after abort cleanup converged, got %d", len(mgr.pendingRecovery))
	}
	mgr.mu.Unlock()

	sub.mu.Lock()
	abortedA := sub.abortCalls["group-a"]
	sub.mu.Unlock()
	if abortedA < 2 {
		t.Fatalf("expected group-a AbortShardTransaction to be retried until confirmed, calls=%d", abortedA)
	}
}

func TestClusterMultiShard2PC_OverlappingAbortDuringFailingCommitRedrivesRecovery(t *testing.T) {
	sub := newTestMultiShardSubmitter()
	sub.setRoute("app", "users", "group-a", 1)
	sub.setRoute("app", "orders", "group-b", 1)
	sub.prepareErrByGroup["group-b"] = collections.ErrTxnConflict
	sub.decisionErr = errors.New("coordinator unavailable during abort")
	sub.abortErrByGroup["group-a"] = errors.New("group-a abort timeout")

	server, _ := openClusterTestGatewayServer(t, 0, sub)

	lsid := testSessionDoc(0x9c)
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "users"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "u-overlap-abort"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
		{Key: "startTransaction", Value: true},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "o-overlap-abort"}}}},
		{Key: "$db", Value: "app"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))

	// Hold commitTransaction after entry.committing is set so concurrent
	// abortTransaction calls enter the entry.committing wait path.
	commitEntered := make(chan struct{})
	releaseCommit := make(chan struct{})
	mgr := server.txnManagerForServer()
	mgr.mu.Lock()
	mgr.onBeforeCommit = func(mongoTxnKey) {
		close(commitEntered)
		<-releaseCommit
	}
	mgr.mu.Unlock()

	commitDone := make(chan []byte, 1)
	go func() {
		commitDone <- serveCommand(t, server, 3, bson.D{
			{Key: "commitTransaction", Value: int32(1)},
			{Key: "$db", Value: "admin"},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: int64(1)},
			{Key: "autocommit", Value: false},
		})
	}()
	<-commitEntered

	// Launch two concurrent overlapping abortTransaction calls while
	// entry.committing == true to verify both fail closed while outage persists
	// and remain race-free under -race.
	abortDone1 := make(chan []byte, 1)
	abortDone2 := make(chan []byte, 1)
	go func() {
		abortDone1 <- serveCommand(t, server, 4, bson.D{
			{Key: "abortTransaction", Value: int32(1)},
			{Key: "$db", Value: "admin"},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: int64(1)},
			{Key: "autocommit", Value: false},
		})
	}()
	go func() {
		abortDone2 <- serveCommand(t, server, 5, bson.D{
			{Key: "abortTransaction", Value: int32(1)},
			{Key: "$db", Value: "admin"},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: int64(1)},
			{Key: "autocommit", Value: false},
		})
	}()

	// Allow the overlapping abort goroutines to enter the entry.committing wait.
	time.Sleep(15 * time.Millisecond)
	close(releaseCommit)

	commitResp := <-commitDone
	if okVal, _ := bson.Raw(commitResp).Lookup("ok").DoubleOK(); okVal != 0 {
		t.Fatalf("expected commitTransaction failure on Phase-1 conflict, got ok=%v", okVal)
	}

	for idx, resp := range [][]byte{<-abortDone1, <-abortDone2} {
		raw := bson.Raw(resp)
		if okVal, _ := raw.Lookup("ok").DoubleOK(); okVal != 0 {
			t.Fatalf("overlapping abortTransaction #%d returned ok=%v while pendingRecovery was unresolved", idx+1, okVal)
		}
		labelsArr, ok := raw.Lookup("errorLabels").ArrayOK()
		if !ok {
			t.Fatalf("overlapping abortTransaction #%d missing errorLabels: %v", idx+1, raw)
		}
		vals, valsErr := labelsArr.Values()
		if valsErr != nil {
			t.Fatalf("overlapping abortTransaction #%d errorLabels.Values: %v", idx+1, valsErr)
		}
		hasTransient := false
		for _, v := range vals {
			if s, ok := v.StringValueOK(); ok && s == "TransientTransactionError" {
				hasTransient = true
				break
			}
		}
		if !hasTransient {
			t.Fatalf("overlapping abortTransaction #%d missing TransientTransactionError label: %v", idx+1, raw)
		}
	}

	mgr.mu.Lock()
	pendingCount := len(mgr.pendingRecovery)
	mgr.mu.Unlock()
	if pendingCount != 1 {
		t.Fatalf("expected pendingRecovery to remain retained while outage persists, got %d", pendingCount)
	}

	sub.mu.Lock()
	abortsDuringOutage := sub.abortCalls["group-a"]
	sub.mu.Unlock()
	if abortsDuringOutage < 3 {
		t.Fatalf("expected commit cleanup + both overlapping aborts to redrive AbortShardTransaction(group-a), calls=%d", abortsDuringOutage)
	}

	// Once group-a abort connectivity recovers, a subsequent abortTransaction
	// clears pendingRecovery and returns ok: 1.
	sub.mu.Lock()
	delete(sub.abortErrByGroup, "group-a")
	sub.mu.Unlock()

	finalAbort := serveCommand(t, server, 6, bson.D{
		{Key: "abortTransaction", Value: int32(1)},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	assertOK(t, finalAbort)

	mgr.mu.Lock()
	finalPending := len(mgr.pendingRecovery)
	mgr.mu.Unlock()
	if finalPending != 0 {
		t.Fatalf("expected pendingRecovery cleared after abort cleanup converged, got %d", finalPending)
	}
}
