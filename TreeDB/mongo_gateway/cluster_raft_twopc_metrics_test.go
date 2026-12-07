package mongogateway

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/internal/raftcluster"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestTwoPCMetricsSnapshot_NilReceiver(t *testing.T) {
	var sub *RaftMultiShardClusterSubmitter
	snap := sub.TwoPCMetricsSnapshot()
	if snap.ReaperEnabled || len(snap.Participants) != 0 || snap.Coordinator.DecisionsRecorded != 0 || snap.Reaper.SweepsTotal != 0 {
		t.Fatalf("expected zero metrics for nil submitter, got %+v", snap)
	}
}

func TestRaftMultiShard2PC_MetricsAndServerStatusLiveCommitAbortAndReaper(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), raftMultiShardChaosTimeout())
	defer cancel()

	groupA := openChaosRaftGroupCluster(t, "shard-a")
	groupB := openChaosRaftGroupCluster(t, "shard-b")
	groupA.waitForLeader(t, ctx, "")
	groupB.waitForLeader(t, ctx, "")

	store, err := raftcluster.OpenTwoPCCoordinatorStore(filepath.Join(t.TempDir(), "twopc-metrics.jsonl"))
	if err != nil {
		t.Fatalf("OpenTwoPCCoordinatorStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	// Pass groups in unsorted order (shard-b before shard-a) to verify deterministic sorting.
	// Use a generous OrphanAbortAge (10s) so slow CI scheduling can never orphan-abort
	// the live in-flight commit before its coordinator decision is recorded.
	sub, err := NewRaftMultiShardClusterSubmitter(RaftMultiShardClusterSubmitterOptions{
		Groups: []*RaftShardGroup{groupB.shardGroup, groupA.shardGroup},
		Routes: map[string]string{
			"bank.accounts": "shard-a",
			"bank.ledger":   "shard-b",
		},
		CoordinatorStore: store,
		ReaperInterval:   20 * time.Millisecond,
		OrphanAbortAge:   10 * time.Second,
		StartReaper:      true,
	})
	if err != nil {
		t.Fatalf("NewRaftMultiShardClusterSubmitter: %v", err)
	}
	defer func() { _ = sub.Close() }()

	server := &Server{
		ClusterSubmitter:        sub,
		ClusterIdempotencyNonce: "raft-2pc-metrics",
		DefaultCollectionOptions: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		},
	}

	// 1. Live cross-shard 2PC commit.
	lsid1 := testSessionDoc(0xB1)
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "acct-m1"}, {Key: "bal", Value: int32(100)}}}},
		{Key: "$db", Value: "bank"},
		{Key: "lsid", Value: lsid1},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "ledger"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "ledg-m1"}, {Key: "delta", Value: int32(-25)}}}},
		{Key: "$db", Value: "bank"},
		{Key: "lsid", Value: lsid1},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))
	assertOK(t, serveCommand(t, server, 3, bson.D{
		{Key: "commitTransaction", Value: 1},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid1},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))

	// 2. Pending abort decision resolved asynchronously by the background reaper
	// without depending on a short OrphanAbortAge.
	if _, err := groupA.shardGroup.Participant.Prepare(ctx, "reaped-abort-metrics-txn", 0, []raftcluster.Shard2PCWrite{
		{
			Collection: "bank.accounts",
			DocumentID: encodeTestStringID(t, "acct-reaped-abort"),
			Document:   mustDocument(t, bson.D{{Key: "_id", Value: "acct-reaped-abort"}, {Key: "bal", Value: int32(1)}}),
			Op:         raftcluster.Shard2PCWriteInsert,
		},
	}); err != nil {
		t.Fatalf("Prepare reaped-abort-metrics-txn: %v", err)
	}
	if err := store.RecordDecision(ctx, "reaped-abort-metrics-txn", raftcluster.DecisionAbort, []raftcluster.TwoPCParticipant{
		{GroupID: "shard-a"},
	}); err != nil {
		t.Fatalf("RecordDecision reaped-abort-metrics-txn: %v", err)
	}

	// Wait for the background reaper to resolve the pending abort decision.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		snap := sub.TwoPCMetricsSnapshot()
		if snap.Reaper.ResolvedTotal >= 1 && snap.Coordinator.AbortDecisions >= 1 && snap.Coordinator.PendingRecoveries == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Verify concurrent serverStatus calls under -race while inspecting metrics.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		reqID := int32(100 + i)
		wg.Add(1)
		go func(id int32) {
			defer wg.Done()
			resp := serveCommand(t, server, id, bson.D{{Key: "serverStatus", Value: int32(1)}, {Key: "$db", Value: "admin"}})
			assertOK(t, resp)
		}(reqID)
	}
	wg.Wait()

	// Check Go-level TwoPCMetricsSnapshot().
	snap := sub.TwoPCMetricsSnapshot()
	if !snap.ReaperEnabled {
		t.Fatalf("expected ReaperEnabled=true, got %+v", snap)
	}
	if !snap.Reaper.Running || snap.Reaper.SweepsTotal == 0 || snap.Reaper.ResolvedTotal < 1 {
		t.Fatalf("unexpected reaper metrics: %+v", snap.Reaper)
	}
	if snap.Coordinator.DecisionsRecorded < 2 || snap.Coordinator.CommitDecisions != 1 || snap.Coordinator.AbortDecisions != 1 || snap.Coordinator.ResolvedDecisions != 2 || snap.Coordinator.PendingRecoveries != 0 {
		t.Fatalf("unexpected coordinator metrics: %+v", snap.Coordinator)
	}
	if len(snap.Participants) != 2 || snap.Participants[0].GroupID != "shard-a" || snap.Participants[1].GroupID != "shard-b" {
		t.Fatalf("expected sorted participants [shard-a, shard-b], got %+v", snap.Participants)
	}
	if snap.Participants[0].CommittedCount != 1 || snap.Participants[0].AbortedCount != 1 || snap.Participants[0].PreparedCount != 0 || snap.Participants[0].LockedKeyCount != 0 {
		t.Fatalf("unexpected shard-a participant metrics: %+v", snap.Participants[0])
	}
	if snap.Participants[1].CommittedCount != 1 || snap.Participants[1].PreparedCount != 0 || snap.Participants[1].LockedKeyCount != 0 {
		t.Fatalf("unexpected shard-b participant metrics: %+v", snap.Participants[1])
	}

	// Check Mongo serverStatus wire response exposes metrics.treedb.twoPC accurately.
	status := serveCommand(t, server, 200, bson.D{{Key: "serverStatus", Value: int32(1)}, {Key: "$db", Value: "admin"}})
	assertOK(t, status)

	twoPC, ok := status.Lookup("metrics", "treedb", "twoPC").DocumentOK()
	if !ok {
		t.Fatalf("serverStatus missing metrics.treedb.twoPC: %s", status)
	}
	if enabled, ok := twoPC.Lookup("reaperEnabled").BooleanOK(); !ok || !enabled {
		t.Fatalf("metrics.treedb.twoPC.reaperEnabled=%v (ok=%v), want true: %s", enabled, ok, twoPC)
	}

	coordDoc, ok := twoPC.Lookup("coordinator").DocumentOK()
	if !ok {
		t.Fatalf("metrics.treedb.twoPC.coordinator missing: %s", twoPC)
	}
	if v, ok := coordDoc.Lookup("decisionsRecorded").Int64OK(); !ok || v != 2 {
		t.Fatalf("coordinator.decisionsRecorded=%d (ok=%v), want 2: %s", v, ok, coordDoc)
	}
	if v, ok := coordDoc.Lookup("commitDecisions").Int64OK(); !ok || v != 1 {
		t.Fatalf("coordinator.commitDecisions=%d (ok=%v), want 1: %s", v, ok, coordDoc)
	}
	if v, ok := coordDoc.Lookup("abortDecisions").Int64OK(); !ok || v != 1 {
		t.Fatalf("coordinator.abortDecisions=%d (ok=%v), want 1: %s", v, ok, coordDoc)
	}
	if v, ok := coordDoc.Lookup("resolvedDecisions").Int64OK(); !ok || v != 2 {
		t.Fatalf("coordinator.resolvedDecisions=%d (ok=%v), want 2: %s", v, ok, coordDoc)
	}
	if v, ok := coordDoc.Lookup("pendingRecoveries").Int64OK(); !ok || v != 0 {
		t.Fatalf("coordinator.pendingRecoveries=%d (ok=%v), want 0: %s", v, ok, coordDoc)
	}

	reaperDoc, ok := twoPC.Lookup("reaper").DocumentOK()
	if !ok {
		t.Fatalf("metrics.treedb.twoPC.reaper missing: %s", twoPC)
	}
	if running, ok := reaperDoc.Lookup("running").BooleanOK(); !ok || !running {
		t.Fatalf("reaper.running=%v (ok=%v), want true: %s", running, ok, reaperDoc)
	}
	if v, ok := reaperDoc.Lookup("sweepsTotal").Int64OK(); !ok || v < 1 {
		t.Fatalf("reaper.sweepsTotal=%d (ok=%v), want >=1: %s", v, ok, reaperDoc)
	}
	if v, ok := reaperDoc.Lookup("resolvedTotal").Int64OK(); !ok || v < 1 {
		t.Fatalf("reaper.resolvedTotal=%d (ok=%v), want >=1: %s", v, ok, reaperDoc)
	}

	partsArr, ok := twoPC.Lookup("participants").ArrayOK()
	if !ok {
		t.Fatalf("metrics.treedb.twoPC.participants missing: %s", twoPC)
	}
	partVals, err := partsArr.Values()
	if err != nil {
		t.Fatalf("participants array values: %v", err)
	}
	if len(partVals) != 2 {
		t.Fatalf("expected 2 participants, got %d: %s", len(partVals), twoPC)
	}
	p0, ok := partVals[0].DocumentOK()
	if !ok {
		t.Fatalf("participants[0] not a document: %v", partVals[0])
	}
	p1, ok := partVals[1].DocumentOK()
	if !ok {
		t.Fatalf("participants[1] not a document: %v", partVals[1])
	}
	if gid, _ := p0.Lookup("groupId").StringValueOK(); gid != "shard-a" {
		t.Fatalf("participants[0].groupId=%q, want shard-a", gid)
	}
	if gid, _ := p1.Lookup("groupId").StringValueOK(); gid != "shard-b" {
		t.Fatalf("participants[1].groupId=%q, want shard-b", gid)
	}
	if v, ok := p0.Lookup("committedCount").Int64OK(); !ok || v != 1 {
		t.Fatalf("shard-a committedCount=%d (ok=%v), want 1", v, ok)
	}
	if v, ok := p0.Lookup("abortedCount").Int64OK(); !ok || v != 1 {
		t.Fatalf("shard-a abortedCount=%d (ok=%v), want 1", v, ok)
	}
	if v, ok := p1.Lookup("committedCount").Int64OK(); !ok || v != 1 {
		t.Fatalf("shard-b committedCount=%d (ok=%v), want 1", v, ok)
	}
}
