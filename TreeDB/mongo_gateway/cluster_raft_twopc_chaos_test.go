package mongogateway

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	"github.com/snissn/gomap/TreeDB/internal/raftapply"
	"github.com/snissn/gomap/TreeDB/internal/raftcluster"
	"github.com/snissn/gomap/TreeDB/internal/raftfsm"
	treenativewire "github.com/snissn/gomap/TreeDB/nativewire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func raftMultiShardChaosTimeout() time.Duration {
	if runtime.GOOS == "windows" {
		return 2 * time.Minute
	}
	return 45 * time.Second
}

// chaosMultiShardRaftConfig returns a HashiCorp Raft configuration with enough
// coordination headroom for synchronous raftboltdb fsyncs and 6 concurrent
// multi-shard nodes on contended CI runners (matching chaosRaftConfig in
// TreeDB/nativewire/raft_failover_snapshot_pitr_chaos_test.go).
func chaosMultiShardRaftConfig(id raftcluster.NodeID) *hraft.Config {
	cfg := hraft.DefaultConfig()
	cfg.LocalID = hraft.ServerID(id)
	if runtime.GOOS == "windows" {
		cfg.HeartbeatTimeout = 2 * time.Second
		cfg.ElectionTimeout = 2 * time.Second
		cfg.LeaderLeaseTimeout = 1 * time.Second
	} else {
		cfg.HeartbeatTimeout = 1 * time.Second
		cfg.ElectionTimeout = 1 * time.Second
		cfg.LeaderLeaseTimeout = 500 * time.Millisecond
	}
	cfg.CommitTimeout = 10 * time.Millisecond
	cfg.TrailingLogs = 32
	cfg.LogOutput = io.Discard
	return cfg
}

type chaosRaftReplicaNode struct {
	id        raftcluster.NodeID
	dir       string
	db        *backenddb.DB
	manager   *collections.CollectionManager
	fsm       *raftfsm.FSM
	provider  *raftcluster.HashicorpRaftProvider
	submitter *raftcluster.SingleGroupSubmitter
	adapter   *RaftShardReplica
}

type chaosRaftGroupCluster struct {
	groupID    raftcluster.GroupID
	nodes      []*chaosRaftReplicaNode
	byID       map[raftcluster.NodeID]*chaosRaftReplicaNode
	transports map[raftcluster.NodeID]*hraft.InmemTransport
	addrs      map[raftcluster.NodeID]hraft.ServerAddress
	shardGroup *RaftShardGroup
}

func openChaosRaftGroupCluster(t *testing.T, groupID string) *chaosRaftGroupCluster {
	t.Helper()
	gid := raftcluster.GroupID(groupID)
	nodeIDs := []raftcluster.NodeID{
		raftcluster.NodeID(groupID + "-n1"),
		raftcluster.NodeID(groupID + "-n2"),
		raftcluster.NodeID(groupID + "-n3"),
	}
	c := &chaosRaftGroupCluster{
		groupID:    gid,
		byID:       make(map[raftcluster.NodeID]*chaosRaftReplicaNode, len(nodeIDs)),
		transports: make(map[raftcluster.NodeID]*hraft.InmemTransport, len(nodeIDs)),
		addrs:      make(map[raftcluster.NodeID]hraft.ServerAddress, len(nodeIDs)),
	}
	peers := make([]raftcluster.Peer, 0, len(nodeIDs))
	for _, id := range nodeIDs {
		addr, tr := hraft.NewInmemTransport(hraft.ServerAddress(id))
		c.transports[id] = tr
		c.addrs[id] = addr
		peers = append(peers, raftcluster.Peer{ID: id, Address: string(addr)})
	}
	c.connectAll()

	root := t.TempDir()
	replicas := make([]*RaftShardReplica, 0, len(nodeIDs))
	for i, id := range nodeIDs {
		nodeDir := filepath.Join(root, string(id))
		dbOpts := backenddb.Options{
			Dir:                          nodeDir,
			CommandWAL:                   true,
			CommandWALStatsScan:          true,
			CommandWALSegmentTargetBytes: 1 << 20,
			DisableBackgroundPrune:       true,
		}
		database, err := backenddb.Open(dbOpts)
		if err != nil {
			t.Fatalf("Open db %s: %v", id, err)
		}
		mgr := collections.NewCollectionManager(database)
		if err := mgr.EnableChangeStreamHistory(256); err != nil {
			_ = database.Close()
			t.Fatalf("EnableChangeStreamHistory %s: %v", id, err)
		}
		cfg := raftcluster.Config{
			Dir:     nodeDir,
			NodeID:  id,
			GroupID: gid,
			Peers:   peers,
		}
		fsm, err := raftfsm.Open(raftfsm.Options{
			DB:                       database,
			Cluster:                  cfg,
			SnapshotRestoreDBOptions: dbOpts,
			StoreOptions: raftapply.DurableApplyStoreOptions{
				DisableSync:          true,
				AllowInitialIndexGap: true,
			},
		})
		if err != nil {
			_ = database.Close()
			t.Fatalf("raftfsm.Open %s: %v", id, err)
		}
		raftCfg := chaosMultiShardRaftConfig(id)
		provider, err := raftcluster.OpenHashicorpRaftProvider(raftcluster.HashicorpRaftProviderOptions{
			Cluster:      cfg,
			Applier:      fsm,
			Transport:    c.transports[id],
			RaftConfig:   raftCfg,
			Bootstrap:    i == 0,
			ApplyTimeout: 5 * time.Second,
		})
		if err != nil {
			_ = fsm.Close()
			_ = database.Close()
			t.Fatalf("OpenHashicorpRaftProvider %s: %v", id, err)
		}
		sub, err := raftcluster.NewSingleGroupSubmitter(raftcluster.SingleGroupSubmitterOptions{
			Cluster:                cfg,
			AdmissionProvider:      provider,
			CommitSource:           provider,
			Preflight:              fsm,
			Applier:                fsm,
			CatalogVersionProvider: fsm,
		})
		if err != nil {
			_ = provider.Close()
			_ = fsm.Close()
			_ = database.Close()
			t.Fatalf("NewSingleGroupSubmitter %s: %v", id, err)
		}
		fsmRef := fsm
		adapterReplica := &RaftShardReplica{
			NodeID:                  id,
			Manager:                 mgr,
			Provider:                provider,
			Submitter:               sub,
			CatalogVersion:          fsmRef.CurrentCatalogVersion,
			AppliedIdempotencyGuard: fsmRef.AppliedIdempotencyGuardV1,
		}
		node := &chaosRaftReplicaNode{
			id:        id,
			dir:       nodeDir,
			db:        database,
			manager:   mgr,
			fsm:       fsm,
			provider:  provider,
			submitter: sub,
			adapter:   adapterReplica,
		}
		c.nodes = append(c.nodes, node)
		c.byID[id] = node
		replicas = append(replicas, adapterReplica)
	}

	c.shardGroup = &RaftShardGroup{
		GroupID:  groupID,
		Replicas: replicas,
	}

	t.Cleanup(func() {
		for _, n := range c.nodes {
			if n.provider != nil {
				_ = n.provider.Close()
			}
		}
		for _, n := range c.nodes {
			if n.fsm != nil {
				_ = n.fsm.Close()
			}
		}
		for _, n := range c.nodes {
			if n.db != nil {
				_ = n.db.Close()
			}
		}
		for _, tr := range c.transports {
			_ = tr.Close()
		}
	})

	return c
}

func (c *chaosRaftGroupCluster) connectAll() {
	for idA, trA := range c.transports {
		for idB, trB := range c.transports {
			if idA == idB {
				continue
			}
			trA.Connect(c.addrs[idB], trB)
		}
	}
}

func (c *chaosRaftGroupCluster) disconnectAll() {
	for _, tr := range c.transports {
		tr.DisconnectAll()
	}
}

func (c *chaosRaftGroupCluster) disconnectNode(target raftcluster.NodeID) {
	c.transports[target].DisconnectAll()
	for id, tr := range c.transports {
		if id != target {
			tr.Disconnect(c.addrs[target])
		}
	}
}

func (c *chaosRaftGroupCluster) waitForLeader(t *testing.T, ctx context.Context, exclude raftcluster.NodeID) *chaosRaftReplicaNode {
	t.Helper()
	deadline := time.Now().Add(raftMultiShardChaosTimeout())
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	for time.Now().Before(deadline) {
		for _, n := range c.nodes {
			if n.id == exclude || n.provider == nil || n.fsm == nil {
				continue
			}
			status, err := n.provider.ClusterAdmissionStatus(ctx)
			if err != nil || !status.Leader || status.Unavailable {
				continue
			}
			if _, ok, verErr := n.fsm.CurrentCatalogVersion(ctx); verErr != nil || !ok {
				continue
			}
			// Require at least one non-excluded peer to observe this leader so
			// initial election heartbeats have established quorum before test
			// commands are submitted.
			peerAck := false
			for _, peer := range c.nodes {
				if peer.id == n.id || peer.id == exclude || peer.provider == nil {
					continue
				}
				pst, perr := peer.provider.ClusterAdmissionStatus(ctx)
				if perr == nil && !pst.Leader && pst.LeaderHint == n.id {
					peerAck = true
					break
				}
			}
			if peerAck {
				return n
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for leader in group %s (exclude=%s)", c.groupID, exclude)
	return nil
}

func (c *chaosRaftGroupCluster) waitForNoLeader(t *testing.T, ctx context.Context) {
	t.Helper()
	deadline := time.Now().Add(raftMultiShardChaosTimeout())
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	for time.Now().Before(deadline) {
		anyLeader := false
		for _, n := range c.nodes {
			if n.provider == nil {
				continue
			}
			status, err := n.provider.ClusterAdmissionStatus(ctx)
			if err == nil && status.Leader {
				anyLeader = true
				break
			}
		}
		if !anyLeader {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for group %s to lose leadership", c.groupID)
}

func waitForDocumentOnNode(t *testing.T, ctx context.Context, node *chaosRaftReplicaNode, colName string, docID []byte) bson.Raw {
	t.Helper()
	deadline := time.Now().Add(raftMultiShardChaosTimeout())
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	for time.Now().Before(deadline) {
		col, err := node.manager.OpenCollection(colName)
		if err == nil && col != nil {
			doc, getErr := col.Get(docID)
			if getErr == nil && len(doc) > 0 {
				return bson.Raw(doc)
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s/%x on node %s", colName, docID, node.id)
	return nil
}

func encodeTestStringID(t *testing.T, id string) []byte {
	t.Helper()
	raw, err := bson.Marshal(bson.D{{Key: "_id", Value: id}})
	if err != nil {
		t.Fatalf("marshal id doc: %v", err)
	}
	key, _, err := prepareInsertDocument(raw, collections.DocumentFormatBSON)
	if err != nil {
		t.Fatalf("prepareInsertDocument: %v", err)
	}
	return key
}

// (a) End-to-end cross-shard 2PC commit through mongo_gateway Server across 2
// real HashiCorp Raft groups, verifying replication to followers.
func TestRaftMultiShard2PC_EndToEndCommitAndFollowerReplication(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), raftMultiShardChaosTimeout())
	defer cancel()

	groupA := openChaosRaftGroupCluster(t, "shard-a")
	groupB := openChaosRaftGroupCluster(t, "shard-b")
	groupA.waitForLeader(t, ctx, "")
	groupB.waitForLeader(t, ctx, "")

	store, err := raftcluster.OpenTwoPCCoordinatorStore(filepath.Join(t.TempDir(), "twopc.jsonl"))
	if err != nil {
		t.Fatalf("OpenTwoPCCoordinatorStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	sub, err := NewRaftMultiShardClusterSubmitter(RaftMultiShardClusterSubmitterOptions{
		Groups: []*RaftShardGroup{groupA.shardGroup, groupB.shardGroup},
		Routes: map[string]string{
			"bank.accounts": "shard-a",
			"bank.ledger":   "shard-b",
		},
		CoordinatorStore: store,
		ReaperInterval:   25 * time.Millisecond,
		StartReaper:      true,
	})
	if err != nil {
		t.Fatalf("NewRaftMultiShardClusterSubmitter: %v", err)
	}
	defer func() { _ = sub.Close() }()

	server := &Server{
		ClusterSubmitter:        sub,
		ClusterIdempotencyNonce: "raft-2pc-e2e",
		DefaultCollectionOptions: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		},
	}

	lsid := testSessionDoc(0xA1)
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "acct-1"}, {Key: "bal", Value: int32(500)}}}},
		{Key: "$db", Value: "bank"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "ledger"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "ledg-1"}, {Key: "delta", Value: int32(-100)}}}},
		{Key: "$db", Value: "bank"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))
	assertOK(t, serveCommand(t, server, 3, bson.D{
		{Key: "commitTransaction", Value: 1},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))

	// Verify durable coordinator store resolved the transaction.
	if pending := store.PendingRecoveries(); len(pending) != 0 {
		t.Fatalf("expected 0 pending recoveries after clean commit, got %+v", pending)
	}

	// Verify replication to ALL 3 replicas (leader + both followers) on both Raft groups!
	acctKey := encodeTestStringID(t, "acct-1")
	ledgKey := encodeTestStringID(t, "ledg-1")
	for _, n := range groupA.nodes {
		doc := waitForDocumentOnNode(t, ctx, n, "bank.accounts", acctKey)
		if bal, ok := doc.Lookup("bal").Int32OK(); !ok || bal != 500 {
			t.Fatalf("shard-a node %s acct-1 bal=%d (ok=%v), want 500", n.id, bal, ok)
		}
	}
	for _, n := range groupB.nodes {
		doc := waitForDocumentOnNode(t, ctx, n, "bank.ledger", ledgKey)
		if delta, ok := doc.Lookup("delta").Int32OK(); !ok || delta != -100 {
			t.Fatalf("shard-b node %s ledg-1 delta=%d (ok=%v), want -100", n.id, delta, ok)
		}
	}
}

// (b) Leader step-down / prepare failure mid-Phase-1 aborts cleanly with zero
// partial visibility on either Raft group.
func TestRaftMultiShard2PC_LeaderStepDownMidPhase1AbortsCleanly(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), raftMultiShardChaosTimeout())
	defer cancel()

	groupA := openChaosRaftGroupCluster(t, "shard-a")
	groupB := openChaosRaftGroupCluster(t, "shard-b")
	groupA.waitForLeader(t, ctx, "")
	leaderB := groupB.waitForLeader(t, ctx, "")

	store, err := raftcluster.OpenTwoPCCoordinatorStore(filepath.Join(t.TempDir(), "twopc-abort.jsonl"))
	if err != nil {
		t.Fatalf("OpenTwoPCCoordinatorStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	sub, err := NewRaftMultiShardClusterSubmitter(RaftMultiShardClusterSubmitterOptions{
		Groups: []*RaftShardGroup{groupA.shardGroup, groupB.shardGroup},
		Routes: map[string]string{
			"bank.accounts": "shard-a",
			"bank.ledger":   "shard-b",
		},
		CoordinatorStore: store,
		ReaperInterval:   25 * time.Millisecond,
		StartReaper:      true,
	})
	if err != nil {
		t.Fatalf("NewRaftMultiShardClusterSubmitter: %v", err)
	}
	defer func() { _ = sub.Close() }()

	server := &Server{
		ClusterSubmitter:        sub,
		ClusterIdempotencyNonce: "raft-2pc-stepdown",
		DefaultCollectionOptions: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		},
	}

	lsid := testSessionDoc(0xB2)
	// Stage writes on both shards while both leaders are healthy (captures initial terms).
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "acct-abort"}, {Key: "bal", Value: int32(999)}}}},
		{Key: "$db", Value: "bank"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "startTransaction", Value: true},
		{Key: "autocommit", Value: false},
	}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "ledger"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "ledg-abort"}, {Key: "delta", Value: int32(-999)}}}},
		{Key: "$db", Value: "bank"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	}))

	// Force leader step-down on shard-b before commitTransaction runs Phase-1 Prepare!
	groupB.disconnectNode(leaderB.id)
	groupB.waitForLeader(t, ctx, leaderB.id)

	commitResp := serveCommand(t, server, 3, bson.D{
		{Key: "commitTransaction", Value: 1},
		{Key: "$db", Value: "admin"},
		{Key: "lsid", Value: lsid},
		{Key: "txnNumber", Value: int64(1)},
		{Key: "autocommit", Value: false},
	})
	okVal, _ := bson.Raw(commitResp).Lookup("ok").DoubleOK()
	if okVal == 1.0 {
		t.Fatalf("expected commitTransaction to fail after shard-b leader step-down, got ok=1")
	}

	// Reconnect old leaderB cleanly.
	groupB.connectAll()

	// Verify zero locks remain on shard-a (aborted cleanly) and zero partial visibility on both shards.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if groupA.shardGroup.Participant.LockedKeyCount() == 0 && groupB.shardGroup.Participant.LockedKeyCount() == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if locksA, locksB := groupA.shardGroup.Participant.LockedKeyCount(), groupB.shardGroup.Participant.LockedKeyCount(); locksA != 0 || locksB != 0 {
		t.Fatalf("expected 0 prepare locks after abort, got shard-a=%d shard-b=%d", locksA, locksB)
	}

	acctKey := encodeTestStringID(t, "acct-abort")
	ledgKey := encodeTestStringID(t, "ledg-abort")
	for _, n := range groupA.nodes {
		if col, err := n.manager.OpenCollection("bank.accounts"); err == nil && col != nil {
			if _, found, err := col.GetInto(acctKey, nil); err != nil || found {
				t.Fatalf("shard-a node %s unexpectedly saw aborted doc: found=%v err=%v", n.id, found, err)
			}
		}
	}
	for _, n := range groupB.nodes {
		if col, err := n.manager.OpenCollection("bank.ledger"); err == nil && col != nil {
			if _, found, err := col.GetInto(ledgKey, nil); err != nil || found {
				t.Fatalf("shard-b node %s unexpectedly saw aborted doc: found=%v err=%v", n.id, found, err)
			}
		}
	}
}

// (c) Coordinator restart after durable DecisionCommit: reload
// TwoPCCoordinatorStore, start TwoPCRecoveryReaper, verify all prepared shards
// converge to committed automatically without client retry.
func TestRaftMultiShard2PC_CoordinatorRestartConvergesViaReaper(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), raftMultiShardChaosTimeout())
	defer cancel()

	groupA := openChaosRaftGroupCluster(t, "shard-a")
	groupB := openChaosRaftGroupCluster(t, "shard-b")
	groupA.waitForLeader(t, ctx, "")
	groupB.waitForLeader(t, ctx, "")

	stateDir := t.TempDir()
	logPath := filepath.Join(stateDir, "coordinator-crash.jsonl")
	prepLogA := filepath.Join(stateDir, "participant-shard-a.jsonl")
	prepLogB := filepath.Join(stateDir, "participant-shard-b.jsonl")
	groupA.shardGroup.PrepareLogPath = prepLogA
	groupB.shardGroup.PrepareLogPath = prepLogB

	store1, err := raftcluster.OpenTwoPCCoordinatorStore(logPath)
	if err != nil {
		t.Fatalf("OpenTwoPCCoordinatorStore: %v", err)
	}

	sub1, err := NewRaftMultiShardClusterSubmitter(RaftMultiShardClusterSubmitterOptions{
		Groups: []*RaftShardGroup{groupA.shardGroup, groupB.shardGroup},
		Routes: map[string]string{
			"app.orders":   "shard-a",
			"app.payments": "shard-b",
		},
		CoordinatorStore: store1,
		StartReaper:      false, // simulate crash before Phase-2 runs
	})
	if err != nil {
		_ = store1.Close()
		t.Fatalf("NewRaftMultiShardClusterSubmitter sub1: %v", err)
	}

	txnID := "txn-coord-crash-1"
	orderRaw, _ := bson.Marshal(bson.D{{Key: "_id", Value: "ord-1"}, {Key: "total", Value: int32(250)}})
	orderID, orderPayload, err := prepareInsertDocument(orderRaw, collections.DocumentFormatBSON)
	if err != nil {
		t.Fatalf("prepareInsertDocument order: %v", err)
	}
	payRaw, _ := bson.Marshal(bson.D{{Key: "_id", Value: "pay-1"}, {Key: "paid", Value: true}})
	payID, payPayload, err := prepareInsertDocument(payRaw, collections.DocumentFormatBSON)
	if err != nil {
		t.Fatalf("prepareInsertDocument payment: %v", err)
	}

	_, termA, err := sub1.ResolveRouteGroup(ctx, "app", "orders")
	if err != nil {
		t.Fatalf("ResolveRouteGroup orders: %v", err)
	}
	_, termB, err := sub1.ResolveRouteGroup(ctx, "app", "payments")
	if err != nil {
		t.Fatalf("ResolveRouteGroup payments: %v", err)
	}

	rcptA, err := sub1.PrepareShardTransaction(ctx, txnID, "shard-a", termA, []ClusterTxnWrite{{
		Collection: "app.orders",
		DocumentID: orderID,
		Document:   orderPayload,
		Op:         ClusterTxnWriteInsert,
	}})
	if err != nil {
		t.Fatalf("PrepareShardTransaction shard-a: %v", err)
	}
	rcptB, err := sub1.PrepareShardTransaction(ctx, txnID, "shard-b", termB, []ClusterTxnWrite{{
		Collection: "app.payments",
		DocumentID: payID,
		Document:   payPayload,
		Op:         ClusterTxnWriteInsert,
	}})
	if err != nil {
		t.Fatalf("PrepareShardTransaction shard-b: %v", err)
	}

	// Durably record DecisionCommit, then crash coordinator BEFORE calling CommitShardTransaction!
	if err := sub1.RecordCoordinatorDecision(ctx, txnID, DecisionCommit, []ShardParticipant{
		{GroupID: "shard-a", Term: rcptA.Term, PrepareLSN: rcptA.PrepareLSN, CommitToken: rcptA.CommitToken},
		{GroupID: "shard-b", Term: rcptB.Term, PrepareLSN: rcptB.PrepareLSN, CommitToken: rcptB.CommitToken},
	}); err != nil {
		t.Fatalf("RecordCoordinatorDecision: %v", err)
	}
	_ = sub1.Close()
	if err := store1.Close(); err != nil {
		t.Fatalf("Close store1: %v", err)
	}

	// Restart coordinator: reopen store2 from disk and start background reaper!
	store2, err := raftcluster.OpenTwoPCCoordinatorStore(logPath)
	if err != nil {
		t.Fatalf("reopen store2: %v", err)
	}
	defer func() { _ = store2.Close() }()

	if pending := store2.PendingRecoveries(); len(pending) != 1 || pending[0].TxnID != txnID {
		t.Fatalf("expected 1 reloaded pending commit decision, got %+v", pending)
	}

	// Reconstruct FRESH RaftShardGroup and Shard2PCParticipant instances from
	// disk prepare logs (proving zero reliance on pre-crash in-memory pointers).
	freshGroupA := &RaftShardGroup{
		GroupID:        "shard-a",
		Replicas:       groupA.shardGroup.Replicas,
		PrepareLogPath: prepLogA,
	}
	freshGroupB := &RaftShardGroup{
		GroupID:        "shard-b",
		Replicas:       groupB.shardGroup.Replicas,
		PrepareLogPath: prepLogB,
	}
	sub2, err := NewRaftMultiShardClusterSubmitter(RaftMultiShardClusterSubmitterOptions{
		Groups: []*RaftShardGroup{freshGroupA, freshGroupB},
		Routes: map[string]string{
			"app.orders":   "shard-a",
			"app.payments": "shard-b",
		},
		CoordinatorStore: store2,
		ReaperInterval:   20 * time.Millisecond,
		StartReaper:      true,
	})
	if err != nil {
		t.Fatalf("NewRaftMultiShardClusterSubmitter sub2: %v", err)
	}
	defer func() { _ = sub2.Close() }()

	// Wait for background reaper to converge both shards without any client retry.
	deadline := time.Now().Add(raftMultiShardChaosTimeout())
	for time.Now().Before(deadline) {
		if len(store2.PendingRecoveries()) == 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if pending := store2.PendingRecoveries(); len(pending) != 0 {
		t.Fatalf("expected reaper to resolve all pending decisions, still pending: %+v", pending)
	}

	for _, n := range groupA.nodes {
		doc := waitForDocumentOnNode(t, ctx, n, "app.orders", orderID)
		if total, ok := doc.Lookup("total").Int32OK(); !ok || total != 250 {
			t.Fatalf("shard-a node %s ord-1 total=%d (ok=%v), want 250", n.id, total, ok)
		}
	}
	for _, n := range groupB.nodes {
		doc := waitForDocumentOnNode(t, ctx, n, "app.payments", payID)
		if paid, ok := doc.Lookup("paid").BooleanOK(); !ok || !paid {
			t.Fatalf("shard-b node %s pay-1 paid=%v (ok=%v), want true", n.id, paid, ok)
		}
	}
}

// (d) Participant outage during Phase-2 followed by recovery + reaper convergence.
func TestRaftMultiShard2PC_ParticipantOutageDuringPhase2ThenReaperConverges(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), raftMultiShardChaosTimeout())
	defer cancel()

	groupA := openChaosRaftGroupCluster(t, "shard-a")
	groupB := openChaosRaftGroupCluster(t, "shard-b")
	groupA.waitForLeader(t, ctx, "")
	groupB.waitForLeader(t, ctx, "")

	store, err := raftcluster.OpenTwoPCCoordinatorStore(filepath.Join(t.TempDir(), "twopc-outage.jsonl"))
	if err != nil {
		t.Fatalf("OpenTwoPCCoordinatorStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	sub, err := NewRaftMultiShardClusterSubmitter(RaftMultiShardClusterSubmitterOptions{
		Groups: []*RaftShardGroup{groupA.shardGroup, groupB.shardGroup},
		Routes: map[string]string{
			"app.inv": "shard-a",
			"app.bil": "shard-b",
		},
		CoordinatorStore: store,
		ReaperInterval:   25 * time.Millisecond,
		StartReaper:      true,
	})
	if err != nil {
		t.Fatalf("NewRaftMultiShardClusterSubmitter: %v", err)
	}
	defer func() { _ = sub.Close() }()

	txnID := "txn-phase2-outage"
	invRaw, _ := bson.Marshal(bson.D{{Key: "_id", Value: "inv-1"}, {Key: "qty", Value: int32(7)}})
	invID, invPayload, err := prepareInsertDocument(invRaw, collections.DocumentFormatBSON)
	if err != nil {
		t.Fatalf("prepareInsertDocument inv: %v", err)
	}
	bilRaw, _ := bson.Marshal(bson.D{{Key: "_id", Value: "bil-1"}, {Key: "amt", Value: int32(70)}})
	bilID, bilPayload, err := prepareInsertDocument(bilRaw, collections.DocumentFormatBSON)
	if err != nil {
		t.Fatalf("prepareInsertDocument bil: %v", err)
	}

	_, termA, err := sub.ResolveRouteGroup(ctx, "app", "inv")
	if err != nil {
		t.Fatalf("ResolveRouteGroup inv: %v", err)
	}
	_, termB, err := sub.ResolveRouteGroup(ctx, "app", "bil")
	if err != nil {
		t.Fatalf("ResolveRouteGroup bil: %v", err)
	}

	rcptA, err := sub.PrepareShardTransaction(ctx, txnID, "shard-a", termA, []ClusterTxnWrite{{
		Collection: "app.inv",
		DocumentID: invID,
		Document:   invPayload,
		Op:         ClusterTxnWriteInsert,
	}})
	if err != nil {
		t.Fatalf("Prepare shard-a: %v", err)
	}
	rcptB, err := sub.PrepareShardTransaction(ctx, txnID, "shard-b", termB, []ClusterTxnWrite{{
		Collection: "app.bil",
		DocumentID: bilID,
		Document:   bilPayload,
		Op:         ClusterTxnWriteInsert,
	}})
	if err != nil {
		t.Fatalf("Prepare shard-b: %v", err)
	}

	// Partition ALL nodes of shard-b (complete quorum loss) BEFORE Phase-2 commit!
	groupB.disconnectAll()
	groupB.waitForNoLeader(t, ctx)

	if err := sub.RecordCoordinatorDecision(ctx, txnID, DecisionCommit, []ShardParticipant{
		{GroupID: "shard-a", Term: rcptA.Term, PrepareLSN: rcptA.PrepareLSN, CommitToken: rcptA.CommitToken},
		{GroupID: "shard-b", Term: rcptB.Term, PrepareLSN: rcptB.PrepareLSN, CommitToken: rcptB.CommitToken},
	}); err != nil {
		t.Fatalf("RecordCoordinatorDecision: %v", err)
	}

	// Shard-a commits immediately; shard-b fails because it has no quorum/leader.
	if err := sub.CommitShardTransaction(ctx, txnID, "shard-a", rcptA.CommitToken); err != nil {
		t.Fatalf("Commit shard-a: %v", err)
	}
	if err := sub.CommitShardTransaction(ctx, txnID, "shard-b", rcptB.CommitToken); err == nil {
		t.Fatalf("expected Commit shard-b to fail during total partition")
	}
	if pending := store.PendingRecoveries(); len(pending) != 1 {
		t.Fatalf("expected txn to remain pending while shard-b is down, got %+v", pending)
	}

	// Heal shard-b partition -> leader re-elected -> reaper drives shard-b to convergence!
	groupB.connectAll()
	groupB.waitForLeader(t, ctx, "")

	deadline := time.Now().Add(raftMultiShardChaosTimeout())
	for time.Now().Before(deadline) {
		if len(store.PendingRecoveries()) == 0 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if pending := store.PendingRecoveries(); len(pending) != 0 {
		t.Fatalf("expected reaper to converge shard-b after partition heal, still pending: %+v", pending)
	}

	for _, n := range groupB.nodes {
		doc := waitForDocumentOnNode(t, ctx, n, "app.bil", bilID)
		if amt, ok := doc.Lookup("amt").Int32OK(); !ok || amt != 70 {
			t.Fatalf("shard-b node %s bil-1 amt=%d (ok=%v), want 70", n.id, amt, ok)
		}
	}
}

// (e) Multi-group $changeStream across 2 real Raft groups with v2 composite
// resume tokens surviving shard leader failover.
func TestRaftMultiShardChangeStream_V2CompositeTokenSurvivesLeaderFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), raftMultiShardChaosTimeout())
	defer cancel()

	groupA := openChaosRaftGroupCluster(t, "shard-a")
	groupB := openChaosRaftGroupCluster(t, "shard-b")
	groupA.waitForLeader(t, ctx, "")
	leaderB := groupB.waitForLeader(t, ctx, "")

	// Wire participants to apply writes through CollectionManager transactions
	// on live replicas so real *collections.ChangeStream events are emitted on
	// both leader and followers (CommandWAL-intent replay suppresses change
	// stream emission in TreeDB/collections), while HashicorpRaftProvider still
	// enforces real 3-node Raft leadership, terms, and failover.
	attachChangeStreamParticipant := func(g *chaosRaftGroupCluster) {
		grp := g.shardGroup
		grp.Participant = raftcluster.NewShard2PCParticipant(raftcluster.Shard2PCParticipantOptions{
			GroupID: grp.GroupID,
			ManagerFn: func() *collections.CollectionManager {
				l, _, err := grp.ResolveLeader(context.Background())
				if err != nil || l == nil {
					return nil
				}
				return l.Manager
			},
			TermFn: func() uint64 {
				_, term, err := grp.ResolveLeader(context.Background())
				if err != nil {
					return 0
				}
				return term
			},
			IsLeaderFn: func() bool {
				l, _, err := grp.ResolveLeader(context.Background())
				return err == nil && l != nil
			},
			CommitFn: func(commitCtx context.Context, writes []raftcluster.Shard2PCWrite) error {
				if _, _, err := grp.ResolveLeader(commitCtx); err != nil {
					return err
				}
				for _, node := range g.nodes {
					for _, w := range writes {
						if _, err := node.manager.OpenCollection(w.Collection); err != nil {
							_, _ = node.manager.CreateCollection(&collections.CollectionMeta{
								Name:    w.Collection,
								Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
							})
						}
					}
					tx, err := node.manager.BeginTransaction()
					if err != nil {
						return err
					}
					for _, w := range writes {
						if _, err := tx.Insert(w.Collection, w.DocumentID, w.Document); err != nil {
							_ = tx.Abort()
							return err
						}
					}
					if err := tx.Commit(commitCtx); err != nil {
						return err
					}
				}
				return nil
			},
		})
	}
	attachChangeStreamParticipant(groupA)
	attachChangeStreamParticipant(groupB)

	store, err := raftcluster.OpenTwoPCCoordinatorStore(filepath.Join(t.TempDir(), "twopc-cs.jsonl"))
	if err != nil {
		t.Fatalf("OpenTwoPCCoordinatorStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	sub, err := NewRaftMultiShardClusterSubmitter(RaftMultiShardClusterSubmitterOptions{
		Groups: []*RaftShardGroup{groupA.shardGroup, groupB.shardGroup},
		Routes: map[string]string{
			"streamdb.alpha": "shard-a",
			"streamdb.beta":  "shard-b",
		},
		DatabaseGroups: map[string][]string{
			"streamdb": {"shard-a", "shard-b"},
		},
		CoordinatorStore: store,
		ReaperInterval:   25 * time.Millisecond,
		StartReaper:      true,
	})
	if err != nil {
		t.Fatalf("NewRaftMultiShardClusterSubmitter: %v", err)
	}
	defer func() { _ = sub.Close() }()

	server := &Server{
		ClusterSubmitter:        sub,
		ClusterIdempotencyNonce: "raft-cs-failover",
		DefaultCollectionOptions: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		},
	}

	// Open database-wide multi-group $changeStream across shard-a and shard-b.
	openResp := serveCommand(t, server, 1, bson.D{
		{Key: "aggregate", Value: int32(1)},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "streamdb"},
	})
	assertOK(t, openResp)
	cursorID, _, _, initialPostToken := extractCursorFromResp(t, bson.Raw(openResp), "firstBatch")
	if cursorID == 0 {
		t.Fatalf("expected non-zero multi-group changeStream cursorID")
	}
	if len(initialPostToken) == 0 {
		t.Fatalf("expected initial v2 postBatchResumeToken")
	}
	tokHex, ok := initialPostToken.Lookup("_data").StringValueOK()
	if !ok {
		t.Fatalf("expected string _data in initial postBatchResumeToken")
	}
	parsedInit, err := ParseCompositeResumeTokenHex(tokHex)
	if err != nil {
		t.Fatalf("ParseCompositeResumeTokenHex(initial): %v", err)
	}
	if len(parsedInit.Groups) != 2 {
		t.Fatalf("expected 2 groups in v2 composite token, got %+v", parsedInit.Groups)
	}

	// Execute cross-shard 2PC txn #1 (writes to shard-a and shard-b).
	runCrossShardInsert := func(reqBase int32, txnNum int64, alphaID, betaID string) {
		t.Helper()
		lsid := testSessionDoc(byte(0xC0 + txnNum))
		assertOK(t, serveCommand(t, server, reqBase, bson.D{
			{Key: "insert", Value: "alpha"},
			{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: alphaID}, {Key: "seq", Value: int32(txnNum)}}}},
			{Key: "$db", Value: "streamdb"},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNum},
			{Key: "startTransaction", Value: true},
			{Key: "autocommit", Value: false},
		}))
		assertOK(t, serveCommand(t, server, reqBase+1, bson.D{
			{Key: "insert", Value: "beta"},
			{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: betaID}, {Key: "seq", Value: int32(txnNum)}}}},
			{Key: "$db", Value: "streamdb"},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNum},
			{Key: "autocommit", Value: false},
		}))
		assertOK(t, serveCommand(t, server, reqBase+2, bson.D{
			{Key: "commitTransaction", Value: 1},
			{Key: "$db", Value: "admin"},
			{Key: "lsid", Value: lsid},
			{Key: "txnNumber", Value: txnNum},
			{Key: "autocommit", Value: false},
		}))
	}

	runCrossShardInsert(10, 1, "a1", "b1")

	// Drain the first 2 events (a1, b1) and capture the v2 composite resume token.
	seen := make(map[string]bool)
	var resumeTokenAfterTxn1 bson.Raw
	reqID := int32(100)
	deadline := time.Now().Add(raftMultiShardChaosTimeout())
	for len(seen) < 2 && time.Now().Before(deadline) {
		reqID++
		gmResp := serveCommand(t, server, reqID, bson.D{
			{Key: "getMore", Value: cursorID},
			{Key: "collection", Value: "$cmd.aggregate"},
			{Key: "maxTimeMS", Value: int32(100)},
			{Key: "$db", Value: "streamdb"},
		})
		assertOK(t, gmResp)
		_, _, batch, postTok := extractCursorFromResp(t, bson.Raw(gmResp), "nextBatch")
		if len(postTok) > 0 {
			resumeTokenAfterTxn1 = postTok
		}
		for _, ev := range batch {
			fullDoc, ok := ev.Lookup("fullDocument").DocumentOK()
			if !ok {
				t.Fatalf("expected materialized fullDocument in change event: %s", ev.String())
			}
			idStr, _ := fullDoc.Lookup("_id").StringValueOK()
			seen[idStr] = true
		}
	}
	if !seen["a1"] || !seen["b1"] {
		t.Fatalf("expected events a1 and b1 before failover, got %v", seen)
	}
	if len(resumeTokenAfterTxn1) == 0 {
		t.Fatalf("expected non-empty v2 resumeTokenAfterTxn1")
	}

	// Ensure b1 is replicated to all followers on shard-b BEFORE stepping down leaderB,
	// so the new leader has identical change-stream history up through b1.
	b1Key := encodeTestStringID(t, "b1")
	for _, n := range groupB.nodes {
		waitForDocumentOnNode(t, ctx, n, "streamdb.beta", b1Key)
	}

	// Trigger real Raft leader failover on shard-b!
	groupB.disconnectNode(leaderB.id)
	newLeaderB := groupB.waitForLeader(t, ctx, leaderB.id)
	if newLeaderB.id == leaderB.id {
		t.Fatalf("expected a new leader on shard-b, still %s", leaderB.id)
	}

	// Execute cross-shard 2PC txn #2 AFTER shard-b failover!
	runCrossShardInsert(200, 2, "a2", "b2")

	// Open a NEW $changeStream cursor using resumeAfter = resumeTokenAfterTxn1 (v2 composite token)
	// and verify we receive a2 and b2 (without replaying a1/b1) from the new shard-b leader!
	resumeHex, ok := resumeTokenAfterTxn1.Lookup("_data").StringValueOK()
	if !ok {
		t.Fatalf("expected _data string in resumeTokenAfterTxn1")
	}
	resumeOpenResp := serveCommand(t, server, 300, bson.D{
		{Key: "aggregate", Value: int32(1)},
		{Key: "pipeline", Value: bson.A{bson.D{
			{Key: "$changeStream", Value: bson.D{
				{Key: "resumeAfter", Value: bson.D{{Key: "_data", Value: resumeHex}}},
			}},
		}}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "streamdb"},
	})
	assertOK(t, resumeOpenResp)
	resumedCursorID, _, firstBatch, _ := extractCursorFromResp(t, bson.Raw(resumeOpenResp), "firstBatch")

	resumedSeen := make(map[string]bool)
	recordBatch := func(batch []bson.Raw) {
		for _, ev := range batch {
			fullDoc, ok := ev.Lookup("fullDocument").DocumentOK()
			if !ok {
				t.Fatalf("expected materialized fullDocument after resume: %s", ev.String())
			}
			idStr, _ := fullDoc.Lookup("_id").StringValueOK()
			resumedSeen[idStr] = true
		}
	}
	recordBatch(firstBatch)

	deadline = time.Now().Add(raftMultiShardChaosTimeout())
	for len(resumedSeen) < 2 && time.Now().Before(deadline) {
		reqID++
		gmResp := serveCommand(t, server, reqID, bson.D{
			{Key: "getMore", Value: resumedCursorID},
			{Key: "collection", Value: "$cmd.aggregate"},
			{Key: "maxTimeMS", Value: int32(100)},
			{Key: "$db", Value: "streamdb"},
		})
		assertOK(t, gmResp)
		_, _, batch, _ := extractCursorFromResp(t, bson.Raw(gmResp), "nextBatch")
		recordBatch(batch)
	}

	// Reconnect old leaderB before cleanup.
	groupB.connectAll()

	if !resumedSeen["a2"] || !resumedSeen["b2"] {
		t.Fatalf("expected resumed v2 changeStream to receive a2 and b2 after failover, got %v", resumedSeen)
	}
	if resumedSeen["a1"] || resumedSeen["b1"] {
		t.Fatalf("expected resumed v2 changeStream NOT to replay a1/b1, got %v", resumedSeen)
	}
	_ = fmt.Sprintf("verified v2 composite resume across failover onto %s", newLeaderB.id)
}

// (f) Phase-2 partial failure after op 0 (Put of a brand-new doc) commits to
// Raft and op 1 fails transiently: retrying Commit MUST reuse the exact
// deterministic command kind (CommandInsertBatch) resolved during Prepare so
// Raft idempotency replay observes identical command digests and converges.
func TestRaftMultiShard2PC_Phase2PartialFailureRetryPreservesDeterministicCommandBytes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), raftMultiShardChaosTimeout())
	defer cancel()

	groupA := openChaosRaftGroupCluster(t, "shard-a")
	groupA.waitForLeader(t, ctx, "")

	stateDir := t.TempDir()
	groupA.shardGroup.PrepareLogPath = filepath.Join(stateDir, "participant-a.jsonl")

	store, err := raftcluster.OpenTwoPCCoordinatorStore(filepath.Join(stateDir, "twopc-partial.jsonl"))
	if err != nil {
		t.Fatalf("OpenTwoPCCoordinatorStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	sub, err := NewRaftMultiShardClusterSubmitter(RaftMultiShardClusterSubmitterOptions{
		Groups: []*RaftShardGroup{groupA.shardGroup},
		Routes: map[string]string{
			"app.items": "shard-a",
		},
		CoordinatorStore: store,
		StartReaper:      false,
	})
	if err != nil {
		t.Fatalf("NewRaftMultiShardClusterSubmitter: %v", err)
	}
	defer func() { _ = sub.Close() }()

	var failOp1Once atomic.Bool
	failOp1Once.Store(true)
	sub.beforeShardWriteHook = func(groupID, txnID string, writeIdx int) error {
		if groupID == "shard-a" && writeIdx == 1 && failOp1Once.CompareAndSwap(true, false) {
			return errors.New("injected transient failure before op 1")
		}
		return nil
	}

	raw1, _ := bson.Marshal(bson.D{{Key: "_id", Value: "put-new-1"}, {Key: "v", Value: int32(11)}})
	id1, doc1, err := prepareInsertDocument(raw1, collections.DocumentFormatBSON)
	if err != nil {
		t.Fatalf("prepareInsertDocument 1: %v", err)
	}
	raw2, _ := bson.Marshal(bson.D{{Key: "_id", Value: "put-new-2"}, {Key: "v", Value: int32(22)}})
	id2, doc2, err := prepareInsertDocument(raw2, collections.DocumentFormatBSON)
	if err != nil {
		t.Fatalf("prepareInsertDocument 2: %v", err)
	}

	_, termA, err := sub.ResolveRouteGroup(ctx, "app", "items")
	if err != nil {
		t.Fatalf("ResolveRouteGroup: %v", err)
	}
	txnID := "txn-partial-put-retry"
	rcpt, err := sub.PrepareShardTransaction(ctx, txnID, "shard-a", termA, []ClusterTxnWrite{
		{
			Collection: "app.items",
			DocumentID: id1,
			Document:   doc1,
			Op:         ClusterTxnWritePut,
		},
		{
			Collection: "app.items",
			DocumentID: id2,
			Document:   doc2,
			Op:         ClusterTxnWritePut,
		},
	})
	if err != nil {
		t.Fatalf("PrepareShardTransaction: %v", err)
	}
	if err := sub.RecordCoordinatorDecision(ctx, txnID, DecisionCommit, []ShardParticipant{{
		GroupID:     "shard-a",
		Term:        rcpt.Term,
		PrepareLSN:  rcpt.PrepareLSN,
		CommitToken: rcpt.CommitToken,
	}}); err != nil {
		t.Fatalf("RecordCoordinatorDecision: %v", err)
	}

	// First Commit attempt: op 0 commits to Raft (putting "put-new-1" into live DB),
	// then op 1 fails with injected transient error.
	if err := sub.CommitShardTransaction(ctx, txnID, "shard-a", rcpt.CommitToken); err == nil {
		t.Fatalf("expected first CommitShardTransaction to fail on injected op 1 fault")
	}

	// Confirm op 0 is already live in shard-a before retry!
	leaderA := groupA.waitForLeader(t, ctx, "")
	waitForDocumentOnNode(t, ctx, leaderA, "app.items", id1)

	// Retry Commit: must replay op 0 with identical CommandInsertBatch bytes/digest
	// (NOT switch to CommandReplaceBatch!) and then commit op 1 cleanly.
	if err := sub.CommitShardTransaction(ctx, txnID, "shard-a", rcpt.CommitToken); err != nil {
		t.Fatalf("retry CommitShardTransaction failed (deterministic command digest regression): %v", err)
	}
	if pending := store.PendingRecoveries(); len(pending) != 0 {
		t.Fatalf("expected 0 pending recoveries after retry convergence, got %+v", pending)
	}
	for _, n := range groupA.nodes {
		d1 := waitForDocumentOnNode(t, ctx, n, "app.items", id1)
		if v, ok := d1.Lookup("v").Int32OK(); !ok || v != 11 {
			t.Fatalf("node %s put-new-1 v=%d (ok=%v), want 11", n.id, v, ok)
		}
		d2 := waitForDocumentOnNode(t, ctx, n, "app.items", id2)
		if v, ok := d2.Lookup("v").Int32OK(); !ok || v != 22 {
			t.Fatalf("node %s put-new-2 v=%d (ok=%v), want 22", n.id, v, ok)
		}
	}
}

// (g) Ordinary non-transactional Mongo insert/update/delete commands through
// mongo_gateway.Server route strictly to the owning shard (shard-b, while
// shard-a is alphabetically first) and receive accurate counts from
// ResponseSections.
func TestRaftMultiShard_OrdinaryCommandsRouteToOwningShardAndReturnCounts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), raftMultiShardChaosTimeout())
	defer cancel()

	groupA := openChaosRaftGroupCluster(t, "shard-a")
	groupB := openChaosRaftGroupCluster(t, "shard-b")
	groupA.waitForLeader(t, ctx, "")
	groupB.waitForLeader(t, ctx, "")

	sub, err := NewRaftMultiShardClusterSubmitter(RaftMultiShardClusterSubmitterOptions{
		Groups: []*RaftShardGroup{groupA.shardGroup, groupB.shardGroup},
		Routes: map[string]string{
			"app.users":  "shard-a",
			"app.orders": "shard-b",
		},
	})
	if err != nil {
		t.Fatalf("NewRaftMultiShardClusterSubmitter: %v", err)
	}
	defer func() { _ = sub.Close() }()

	server := &Server{
		ClusterSubmitter:        sub,
		ClusterIdempotencyNonce: "raft-ordinary-routing",
		ClusterCatalogVersion: func(c context.Context) (uint64, error) {
			leaderB, _, err := groupB.shardGroup.ResolveLeader(c)
			if err != nil {
				return 0, err
			}
			v, _, err := leaderB.CatalogVersion(c)
			return v, err
		},
		DefaultCollectionOptions: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		},
	}

	// 1. Ordinary insert into app.orders (owned by shard-b, NOT shard-a).
	insResp := serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "ord-100"}, {Key: "status", Value: "new"}},
		}},
		{Key: "$db", Value: "app"},
	})
	if okv, _ := bson.Raw(insResp).Lookup("ok").DoubleOK(); okv != 1.0 {
		t.Fatalf("ordinary insert failed: %s", bson.Raw(insResp).String())
	}
	if n, ok := bson.Raw(insResp).Lookup("n").Int32OK(); !ok || n != 1 {
		t.Fatalf("ordinary insert n=%d (ok=%v), want 1 (resp=%s)", n, ok, bson.Raw(insResp).String())
	}

	// Verify document landed on ALL replicas of shard-b and NEVER on shard-a.
	ordKey := encodeTestStringID(t, "ord-100")
	for _, n := range groupB.nodes {
		doc := waitForDocumentOnNode(t, ctx, n, "app.orders", ordKey)
		if st, ok := doc.Lookup("status").StringValueOK(); !ok || st != "new" {
			t.Fatalf("shard-b node %s ord-100 status=%q (ok=%v), want new", n.id, st, ok)
		}
	}
	for _, n := range groupA.nodes {
		if col, err := n.manager.OpenCollection("app.orders"); err == nil && col != nil {
			t.Fatalf("shard-a node %s unexpectedly created app.orders owned by shard-b", n.id)
		}
	}

	// 2. Ordinary update ($set) on app.orders -> routed to shard-b, returns n=1, nModified=1.
	updResp := serveCommand(t, server, 2, bson.D{
		{Key: "update", Value: "orders"},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "ord-100"}}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: "shipped"}}}}},
			},
		}},
		{Key: "$db", Value: "app"},
	})
	if okv, _ := bson.Raw(updResp).Lookup("ok").DoubleOK(); okv != 1.0 {
		t.Fatalf("ordinary update failed: %s", bson.Raw(updResp).String())
	}
	if n, ok := bson.Raw(updResp).Lookup("n").Int32OK(); !ok || n != 1 {
		t.Fatalf("ordinary update n=%d (ok=%v), want 1 (resp=%s)", n, ok, bson.Raw(updResp).String())
	}
	if nMod, ok := bson.Raw(updResp).Lookup("nModified").Int32OK(); !ok || nMod != 1 {
		t.Fatalf("ordinary update nModified=%d (ok=%v), want 1 (resp=%s)", nMod, ok, bson.Raw(updResp).String())
	}

	// 3. Ordinary delete on app.orders -> routed to shard-b, returns n=1.
	delResp := serveCommand(t, server, 3, bson.D{
		{Key: "delete", Value: "orders"},
		{Key: "deletes", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "ord-100"}}},
				{Key: "limit", Value: int32(1)},
			},
		}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, delResp)
	if n, ok := bson.Raw(delResp).Lookup("n").Int32OK(); !ok || n != 1 {
		t.Fatalf("ordinary delete n=%d (ok=%v), want 1 (resp=%s)", n, ok, bson.Raw(delResp).String())
	}

	// 4. Unrouted collection fails closed instead of silently writing to shard-a.
	unroutedResp := serveCommand(t, server, 4, bson.D{
		{Key: "insert", Value: "unknown_col"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "u1"}}}},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := bson.Raw(unroutedResp).Lookup("ok").DoubleOK(); okVal == 1.0 {
		t.Fatalf("expected unrouted collection insert to fail closed, got ok=1")
	}
}

// (h) Ordinary non-transactional insert/update targeting a key held by a
// prepared 2PC transaction MUST be rejected while prepared, and succeed once
// the 2PC transaction aborts.
func TestRaftMultiShard_OrdinaryMutationBlockedByPrepareLockUntilAbort(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), raftMultiShardChaosTimeout())
	defer cancel()

	groupA := openChaosRaftGroupCluster(t, "shard-a")
	groupA.waitForLeader(t, ctx, "")

	sub, err := NewRaftMultiShardClusterSubmitter(RaftMultiShardClusterSubmitterOptions{
		Groups: []*RaftShardGroup{groupA.shardGroup},
		Routes: map[string]string{
			"app.orders": "shard-a",
		},
	})
	if err != nil {
		t.Fatalf("NewRaftMultiShardClusterSubmitter: %v", err)
	}
	defer func() { _ = sub.Close() }()

	server := &Server{
		ClusterSubmitter:        sub,
		ClusterIdempotencyNonce: "raft-ordinary-lock-guard",
		ClusterCatalogVersion: func(c context.Context) (uint64, error) {
			leaderA, _, err := groupA.shardGroup.ResolveLeader(c)
			if err != nil {
				return 0, err
			}
			v, _, err := leaderA.CatalogVersion(c)
			return v, err
		},
		DefaultCollectionOptions: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		},
	}

	// Seed collection with an unrelated document so collection exists on shard-a.
	seedResp := serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "ord-seed"}, {Key: "v", Value: int32(1)}}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, seedResp)

	// Prepare a 2PC transaction locking app.orders / "ord-lock-1".
	rawLocked, _ := bson.Marshal(bson.D{{Key: "_id", Value: "ord-lock-1"}, {Key: "v", Value: int32(10)}})
	lockedID, lockedDoc, err := prepareInsertDocument(rawLocked, collections.DocumentFormatBSON)
	if err != nil {
		t.Fatalf("prepareInsertDocument: %v", err)
	}
	_, termA, err := sub.ResolveRouteGroup(ctx, "app", "orders")
	if err != nil {
		t.Fatalf("ResolveRouteGroup: %v", err)
	}
	if _, err := sub.PrepareShardTransaction(ctx, "txn-hold-lock", "shard-a", termA, []ClusterTxnWrite{{
		Collection: "app.orders",
		DocumentID: lockedID,
		Document:   lockedDoc,
		Op:         ClusterTxnWriteInsert,
	}}); err != nil {
		t.Fatalf("PrepareShardTransaction: %v", err)
	}

	// Ordinary non-transactional insert on the prepared key MUST fail!
	blockedIns := serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "ord-lock-1"}, {Key: "v", Value: int32(99)}}}},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := bson.Raw(blockedIns).Lookup("ok").DoubleOK(); okVal == 1.0 {
		t.Fatalf("expected ordinary insert on prepared key to be rejected, got ok=1")
	}

	// Ordinary non-transactional update on the prepared key MUST also fail!
	blockedUpd := serveCommand(t, server, 3, bson.D{
		{Key: "update", Value: "orders"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "ord-lock-1"}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: int32(88)}}}}},
		}}},
		{Key: "$db", Value: "app"},
	})
	if okVal, _ := bson.Raw(blockedUpd).Lookup("ok").DoubleOK(); okVal == 1.0 {
		t.Fatalf("expected ordinary update on prepared key to be rejected, got ok=1")
	}

	// Abort the prepared 2PC transaction -> ordinary insert & update now succeed!
	if err := sub.AbortShardTransaction(ctx, "txn-hold-lock", "shard-a"); err != nil {
		t.Fatalf("AbortShardTransaction: %v", err)
	}
	okIns := serveCommand(t, server, 4, bson.D{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "ord-lock-1"}, {Key: "v", Value: int32(50)}}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, okIns)

	okUpd := serveCommand(t, server, 5, bson.D{
		{Key: "update", Value: "orders"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "ord-lock-1"}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: int32(51)}}}}},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, okUpd)
}

// (i) PrepareShardTransaction and GetShardDocument execute the leader ReadIndex
// applied-prefix barrier before reading/validating state, and fail closed with
// ErrClusterTxnSteppedDown when the barrier reports a stale/changed term.
func TestRaftMultiShard2PC_PrepareWaitsForReadIndexBarrierAndRejectsStaleTerm(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), raftMultiShardChaosTimeout())
	defer cancel()

	groupA := openChaosRaftGroupCluster(t, "shard-a")
	leaderA := groupA.waitForLeader(t, ctx, "")

	var readIndexCalls atomic.Int32
	for _, r := range groupA.shardGroup.Replicas {
		rep := r
		rep.ReadIndex = func(rc context.Context, barrier raftcluster.ReadIndexBarrier) (raftcluster.ReadIndexProof, error) {
			readIndexCalls.Add(1)
			return rep.Provider.ReadIndex(rc, barrier)
		}
	}

	sub, err := NewRaftMultiShardClusterSubmitter(RaftMultiShardClusterSubmitterOptions{
		Groups: []*RaftShardGroup{groupA.shardGroup},
		Routes: map[string]string{
			"app.barrier": "shard-a",
		},
	})
	if err != nil {
		t.Fatalf("NewRaftMultiShardClusterSubmitter: %v", err)
	}
	defer func() { _ = sub.Close() }()

	_, termA, err := sub.ResolveRouteGroup(ctx, "app", "barrier")
	if err != nil {
		t.Fatalf("ResolveRouteGroup: %v", err)
	}

	// GetShardDocument invokes ReadIndex barrier.
	_, _, err = sub.GetShardDocument(ctx, "shard-a", "app.barrier", encodeTestStringID(t, "b1"))
	if err != nil {
		t.Fatalf("GetShardDocument: %v", err)
	}
	if calls := readIndexCalls.Load(); calls < 1 {
		t.Fatalf("expected GetShardDocument to invoke ReadIndex barrier, calls=%d", calls)
	}

	// PrepareShardTransaction with stale term MUST fail closed with ErrClusterTxnSteppedDown.
	rawDoc, _ := bson.Marshal(bson.D{{Key: "_id", Value: "b1"}, {Key: "v", Value: int32(1)}})
	docID, docBytes, err := prepareInsertDocument(rawDoc, collections.DocumentFormatBSON)
	if err != nil {
		t.Fatalf("prepareInsertDocument: %v", err)
	}
	if _, err := sub.PrepareShardTransaction(ctx, "txn-stale-barrier", "shard-a", termA+99, []ClusterTxnWrite{{
		Collection: "app.barrier",
		DocumentID: docID,
		Document:   docBytes,
		Op:         ClusterTxnWriteInsert,
	}}); !errors.Is(err, ErrClusterTxnSteppedDown) {
		t.Fatalf("stale term PrepareShardTransaction: got %v, want ErrClusterTxnSteppedDown", err)
	}

	// PrepareShardTransaction with current term invokes ReadIndex barrier and succeeds.
	beforePrep := readIndexCalls.Load()
	_, err = sub.PrepareShardTransaction(ctx, "txn-ok-barrier", "shard-a", termA, []ClusterTxnWrite{{
		Collection: "app.barrier",
		DocumentID: docID,
		Document:   docBytes,
		Op:         ClusterTxnWriteInsert,
	}})
	if err != nil {
		t.Fatalf("PrepareShardTransaction with live term %d (leader=%s): %v", termA, leaderA.id, err)
	}
	if readIndexCalls.Load() <= beforePrep {
		t.Fatalf("expected PrepareShardTransaction to invoke ReadIndex barrier")
	}
	if err := sub.AbortShardTransaction(ctx, "txn-ok-barrier", "shard-a"); err != nil {
		t.Fatalf("cleanup AbortShardTransaction: %v", err)
	}
}

// (j) OpenGroupChangeStream materializes TemplateV1 FullDocument bytes directly
// into JSON (DocumentFormatJSON) reflecting the event's exact version even if
// the document is subsequently updated before the event is consumed.
func TestRaftMultiShardChangeStream_MaterializesTemplateV1EventVersion(t *testing.T) {

	database, err := backenddb.Open(backenddb.Options{
		Dir:                    t.TempDir(),
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	defer func() { _ = database.Close() }()

	mgr := collections.NewCollectionManager(database)
	if err := mgr.EnableChangeStreamHistory(64); err != nil {
		t.Fatalf("EnableChangeStreamHistory: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "tpldb.items",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatTemplateV1,
		},
	}); err != nil {
		t.Fatalf("CreateCollection TemplateV1: %v", err)
	}
	col, err := mgr.OpenCollection("tpldb.items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Insert v1, read its stored raw TemplateV1 bytes, then immediately overwrite with v2!
	var enc collections.TemplateV1Encoder
	tplV1, err := enc.EncodeDocumentJSON([]byte(`{"_id":"k1","version":1,"tag":"first"}`))
	if err != nil {
		t.Fatalf("EncodeDocumentJSON v1: %v", err)
	}
	if _, err := col.Insert([]byte("k1"), tplV1); err != nil {
		t.Fatalf("Insert v1: %v", err)
	}
	rawV1, found, err := col.GetInto([]byte("k1"), nil)
	if err != nil || !found {
		t.Fatalf("GetInto v1: found=%v err=%v", found, err)
	}
	enc.Reset()
	tplV2, err := enc.EncodeDocumentJSON([]byte(`{"_id":"k1","version":2,"tag":"second"}`))
	if err != nil {
		t.Fatalf("EncodeDocumentJSON v2: %v", err)
	}
	if _, err := col.Replace([]byte("k1"), tplV2); err != nil {
		t.Fatalf("Replace v2: %v", err)
	}

	// Verify raftLeaderChangeStreamSource.materializeEvent decodes rawV1 directly
	// into DocumentFormatJSON with version=1 (NOT v2 from live col.Get!).
	src := &raftLeaderChangeStreamSource{
		groupID: "shard-tpl",
		leader: &RaftShardReplica{
			Manager: mgr,
		},
	}
	ev, ok, err := src.materializeEvent(collections.ChangeEvent{
		OperationType:  collections.ChangeOpInsert,
		Collection:     "tpldb.items",
		DocumentID:     []byte("k1"),
		FullDocument:   rawV1,
		DocumentFormat: collections.DocumentFormatTemplateV1,
	})
	if err != nil || !ok {
		t.Fatalf("materializeEvent: ok=%v err=%v", ok, err)
	}
	if ev.DocumentFormat != collections.DocumentFormatJSON {
		t.Fatalf("expected materialized DocumentFormatJSON, got %v", ev.DocumentFormat)
	}
	gotJSON := string(ev.FullDocument)
	if !containsAll(gotJSON, `"version":1`, `"tag":"first"`) {
		t.Fatalf("expected materialized v1 JSON, got %q", gotJSON)
	}
	if containsAll(gotJSON, `"version":2`) {
		t.Fatalf("materializeEvent leaked newer v2 document instead of event v1 payload: %q", gotJSON)
	}
}

func containsAll(s string, subs ...string) bool {
	for _, sub := range subs {
		found := false
		for i := 0; i+len(sub) <= len(s); i++ {
			if s[i:i+len(sub)] == sub {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func TestRaftMultiShard_OrdinaryMutationGuardHeldAfterCallerCancelUntilRaftSettles(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), raftMultiShardChaosTimeout())
	defer cancel()

	groupA := openChaosRaftGroupCluster(t, "shard-a")
	groupA.waitForLeader(t, ctx, "")

	sub, err := NewRaftMultiShardClusterSubmitter(RaftMultiShardClusterSubmitterOptions{
		Groups: []*RaftShardGroup{groupA.shardGroup},
		Routes: map[string]string{
			"app.guard_cancel": "shard-a",
		},
	})
	if err != nil {
		t.Fatalf("NewRaftMultiShardClusterSubmitter: %v", err)
	}
	defer func() { _ = sub.Close() }()

	startedCh := make(chan struct{})
	settleCh := make(chan struct{})
	sub.submitEntryFn = func(submitCtx context.Context, submitter *raftcluster.SingleGroupSubmitter, entry []byte, metadata treenativewire.ClusterRequestMetadata) (raftcluster.SubmitResultV1, error) {
		close(startedCh)
		<-settleCh
		return submitter.SubmitCommandEntryV1(submitCtx, entry, metadata)
	}

	rawDoc, err := bson.Marshal(bson.D{{Key: "_id", Value: "g-cancel-1"}, {Key: "v", Value: int32(1)}})
	if err != nil {
		t.Fatalf("marshal doc: %v", err)
	}
	docID, encodedDoc, err := prepareInsertDocument(rawDoc, collections.DocumentFormatBSON)
	if err != nil {
		t.Fatalf("prepareInsertDocument: %v", err)
	}
	leaderA, _, err := groupA.shardGroup.ResolveLeader(ctx)
	if err != nil {
		t.Fatalf("ResolveLeader: %v", err)
	}
	if err := submitRaftCreateCollection(ctx, leaderA, "app.guard_cancel", []byte("idem-create-guard-cancel")); err != nil {
		t.Fatalf("submitRaftCreateCollection: %v", err)
	}
	catVer, err := leaderCatalogVersion(ctx, leaderA)
	if err != nil {
		t.Fatalf("leaderCatalogVersion: %v", err)
	}
	sections := []iwire.Section{
		{ID: iwire.SectionCommandHeader, Bytes: iwire.AppendCommandHeader(nil, iwire.CommandHeader{ID: iwire.CommandInsertBatch, Version: 1})},
		{ID: iwire.SectionIdempotencyKey, Bytes: []byte("idem-guard-cancel-1")},
		{ID: iwire.SectionExpectedCatalogVersion, Bytes: binary.AppendUvarint(nil, catVer)},
		clusterCollectionNameRefSection("app.guard_cancel"),
		clusterDocumentFormatSection(collections.DocumentFormatBSON),
		{ID: iwire.SectionDocumentIDs, Bytes: iwire.AppendByteVector(nil, docID)},
		{ID: iwire.SectionDocuments, Bytes: iwire.AppendByteVector(nil, encodedDoc)},
	}
	validated, err := iwire.MustV1Registry().ValidateRequestSections(sections)
	if err != nil {
		t.Fatalf("ValidateRequestSections: %v", err)
	}
	entry, err := iwire.AppendDeterministicEntry(nil, validated)
	if err != nil {
		t.Fatalf("AppendDeterministicEntry: %v", err)
	}

	callerCtx, callerCancel := context.WithCancel(ctx)
	resErrCh := make(chan error, 1)
	go func() {
		_, sErr := sub.SubmitCommandEntryV1(callerCtx, entry, treenativewire.ClusterRequestMetadata{
			ClusterRouteDatabase:   "app",
			ClusterRouteCollection: "guard_cancel",
			ClusterRouteGroupID:    "shard-a",
		})
		resErrCh <- sErr
	}()

	<-startedCh
	// Cancel caller context while Raft proposal is still in flight.
	callerCancel()

	if gotErr := <-resErrCh; !errors.Is(gotErr, context.Canceled) {
		close(settleCh)
		t.Fatalf("SubmitCommandEntryV1 after caller cancel: got %v, want context.Canceled", gotErr)
	}

	// While the Raft proposal has NOT yet settled, the ordinary mutation guard
	// MUST remain held and reject a concurrent Prepare on the same key!
	_, term, err := groupA.shardGroup.ResolveLeader(ctx)
	if err != nil {
		close(settleCh)
		t.Fatalf("ResolveLeader: %v", err)
	}
	if _, err := groupA.shardGroup.Participant.Prepare(ctx, "txn-while-inflight", term, []raftcluster.Shard2PCWrite{{
		Collection: "app.guard_cancel",
		DocumentID: docID,
		Document:   encodedDoc,
		Op:         raftcluster.Shard2PCWriteUpdate,
	}}); !errors.Is(err, collections.ErrTxnConflict) {
		close(settleCh)
		t.Fatalf("Prepare while canceled ordinary Raft proposal still in flight: got %v, want ErrTxnConflict", err)
	}

	// Allow the Raft proposal to settle and wait for background goroutine completion.
	close(settleCh)
	sub.inFlightWG.Wait()

	// Once settled, Prepare on the same key MUST succeed cleanly!
	rcpt, err := groupA.shardGroup.Participant.Prepare(ctx, "txn-after-settle", term, []raftcluster.Shard2PCWrite{{
		Collection: "app.guard_cancel",
		DocumentID: docID,
		Document:   encodedDoc,
		Op:         raftcluster.Shard2PCWriteUpdate,
	}})
	if err != nil {
		t.Fatalf("Prepare after Raft proposal settled: %v", err)
	}
	if err := groupA.shardGroup.Participant.Abort(ctx, "txn-after-settle"); err != nil {
		t.Fatalf("Abort txn-after-settle (token=%d): %v", rcpt.CommitToken, err)
	}
}

func TestRaftMultiShard2PC_RestartAfterPartialPhase2AndCatalogAdvanceConverges(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), raftMultiShardChaosTimeout())
	defer cancel()

	dir := t.TempDir()
	coordLog := filepath.Join(dir, "coord-restart-catver.jsonl")
	prepLog := filepath.Join(dir, "part-a-catver.jsonl")

	groupA := openChaosRaftGroupCluster(t, "shard-a")
	groupA.waitForLeader(t, ctx, "")

	// Part A: Verify constructor rejects a replica with Submitter != nil and AppliedIdempotencyGuard == nil.
	badReplica := *groupA.shardGroup.Replicas[0]
	badReplica.AppliedIdempotencyGuard = nil
	if _, err := NewRaftMultiShardClusterSubmitter(RaftMultiShardClusterSubmitterOptions{
		Groups: []*RaftShardGroup{{
			GroupID:  "shard-bad",
			Replicas: []*RaftShardReplica{&badReplica},
		}},
	}); err == nil {
		t.Fatal("expected NewRaftMultiShardClusterSubmitter to reject replica missing AppliedIdempotencyGuard")
	}

	// Part B: Partial Phase-2 commit (op 0 succeeds, op 1 fails), intervening DDL
	// advances catalog version, restart adapter & participant from disk, and verify
	// reaper converges Phase-2 commit cleanly with identical command digest!
	groupA.shardGroup.PrepareLogPath = prepLog
	store1, err := raftcluster.OpenTwoPCCoordinatorStore(coordLog)
	if err != nil {
		t.Fatalf("OpenTwoPCCoordinatorStore store1: %v", err)
	}
	sub1, err := NewRaftMultiShardClusterSubmitter(RaftMultiShardClusterSubmitterOptions{
		Groups:           []*RaftShardGroup{groupA.shardGroup},
		Routes:           map[string]string{"app.catver": "shard-a"},
		CoordinatorStore: store1,
	})
	if err != nil {
		_ = store1.Close()
		t.Fatalf("NewRaftMultiShardClusterSubmitter sub1: %v", err)
	}

	leaderA, termA, err := groupA.shardGroup.ResolveLeader(ctx)
	if err != nil {
		t.Fatalf("ResolveLeader: %v", err)
	}
	if err := submitRaftCreateCollection(ctx, leaderA, "app.catver", []byte("idem-create-catver")); err != nil {
		t.Fatalf("submitRaftCreateCollection: %v", err)
	}

	raw1, _ := bson.Marshal(bson.D{{Key: "_id", Value: "cv-1"}, {Key: "v", Value: int32(1)}})
	id1, doc1, err := prepareInsertDocument(raw1, collections.DocumentFormatBSON)
	if err != nil {
		t.Fatalf("prepareInsertDocument 1: %v", err)
	}
	raw2, _ := bson.Marshal(bson.D{{Key: "_id", Value: "cv-2"}, {Key: "v", Value: int32(2)}})
	id2, doc2, err := prepareInsertDocument(raw2, collections.DocumentFormatBSON)
	if err != nil {
		t.Fatalf("prepareInsertDocument 2: %v", err)
	}

	rcpt, err := sub1.PrepareShardTransaction(ctx, "txn-catver-restart", "shard-a", termA, []ClusterTxnWrite{
		{Collection: "app.catver", DocumentID: id1, Document: doc1, Op: ClusterTxnWriteInsert},
		{Collection: "app.catver", DocumentID: id2, Document: doc2, Op: ClusterTxnWriteInsert},
	})
	if err != nil {
		t.Fatalf("PrepareShardTransaction: %v", err)
	}
	if err := sub1.RecordCoordinatorDecision(ctx, "txn-catver-restart", DecisionCommit, []ShardParticipant{{
		GroupID:     "shard-a",
		Term:        rcpt.Term,
		PrepareLSN:  rcpt.PrepareLSN,
		CommitToken: rcpt.CommitToken,
	}}); err != nil {
		t.Fatalf("RecordCoordinatorDecision: %v", err)
	}

	// Inject failure on write index 1 so op 0 commits at V0 while op 1 fails.
	sub1.beforeShardWriteHook = func(groupID, txnID string, writeIdx int) error {
		if writeIdx == 1 {
			return errors.New("injected partial phase-2 failure before op 1")
		}
		return nil
	}
	if err := sub1.CommitShardTransaction(ctx, "txn-catver-restart", "shard-a", rcpt.CommitToken); err == nil {
		t.Fatal("expected partial Phase-2 commit to fail on op 1")
	}

	// Advance the shard's catalog version via an intervening DDL before restart!
	if err := submitRaftCreateCollection(ctx, leaderA, "app.intervening_ddl", []byte("idem-intervening-ddl")); err != nil {
		t.Fatalf("intervening DDL: %v", err)
	}

	// Simulate coordinator + adapter + participant restart from disk (fresh empty idemCatVerCache).
	if err := sub1.Close(); err != nil {
		t.Fatalf("Close sub1: %v", err)
	}
	if err := store1.Close(); err != nil {
		t.Fatalf("Close store1: %v", err)
	}
	groupA.shardGroup.Participant = nil

	store2, err := raftcluster.OpenTwoPCCoordinatorStore(coordLog)
	if err != nil {
		t.Fatalf("OpenTwoPCCoordinatorStore store2: %v", err)
	}
	defer func() { _ = store2.Close() }()

	sub2, err := NewRaftMultiShardClusterSubmitter(RaftMultiShardClusterSubmitterOptions{
		Groups:           []*RaftShardGroup{groupA.shardGroup},
		Routes:           map[string]string{"app.catver": "shard-a"},
		CoordinatorStore: store2,
	})
	if err != nil {
		t.Fatalf("NewRaftMultiShardClusterSubmitter sub2: %v", err)
	}
	defer func() { _ = sub2.Close() }()

	reaper, err := raftcluster.NewTwoPCRecoveryReaper(raftcluster.TwoPCRecoveryReaperOptions{
		Store:  store2,
		Driver: sub2,
	})
	if err != nil {
		t.Fatalf("NewTwoPCRecoveryReaper: %v", err)
	}
	if resolved := reaper.RunOnce(ctx); resolved != 1 {
		t.Fatalf("reaper RunOnce resolved=%d, want 1", resolved)
	}

	// Both documents MUST now be durably committed and readable!
	if _, found, err := sub2.GetShardDocument(ctx, "shard-a", "app.catver", id1); err != nil || !found {
		t.Fatalf("expected cv-1 committed after restart convergence, found=%v err=%v", found, err)
	}
	if _, found, err := sub2.GetShardDocument(ctx, "shard-a", "app.catver", id2); err != nil || !found {
		t.Fatalf("expected cv-2 committed after restart convergence, found=%v err=%v", found, err)
	}
}

func TestRaftMultiShard2PC_PrepareRejectsNonBSONCollectionFormat(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), raftMultiShardChaosTimeout())
	defer cancel()

	groupA := openChaosRaftGroupCluster(t, "shard-a")
	groupA.waitForLeader(t, ctx, "")

	sub, err := NewRaftMultiShardClusterSubmitter(RaftMultiShardClusterSubmitterOptions{
		Groups: []*RaftShardGroup{groupA.shardGroup},
		Routes: map[string]string{"app.json_only": "shard-a"},
	})
	if err != nil {
		t.Fatalf("NewRaftMultiShardClusterSubmitter: %v", err)
	}
	defer func() { _ = sub.Close() }()

	leaderA, termA, err := groupA.shardGroup.ResolveLeader(ctx)
	if err != nil {
		t.Fatalf("ResolveLeader: %v", err)
	}
	if _, err := leaderA.Manager.CreateCollection(&collections.CollectionMeta{
		Name:    "app.json_only",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection(JSON): %v", err)
	}

	rawDoc, _ := bson.Marshal(bson.D{{Key: "_id", Value: "j1"}, {Key: "v", Value: int32(1)}})
	docID, encodedDoc, err := prepareInsertDocument(rawDoc, collections.DocumentFormatBSON)
	if err != nil {
		t.Fatalf("prepareInsertDocument: %v", err)
	}

	if _, err := sub.PrepareShardTransaction(ctx, "txn-json-reject", "shard-a", termA, []ClusterTxnWrite{{
		Collection: "app.json_only",
		DocumentID: docID,
		Document:   encodedDoc,
		Op:         ClusterTxnWriteInsert,
	}}); err == nil {
		t.Fatal("expected PrepareShardTransaction to reject BSON write against DocumentFormatJSON collection")
	}
	if groupA.shardGroup.Participant.PreparedCount() != 0 || groupA.shardGroup.Participant.LockedKeyCount() != 0 {
		t.Fatalf("rejected prepare must leave 0 prepared/locks, got %d/%d",
			groupA.shardGroup.Participant.PreparedCount(), groupA.shardGroup.Participant.LockedKeyCount())
	}
}

func TestRaftMultiShardChangeStream_OpenGroupChangeStreamWaitsForReadIndexBarrier(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), raftMultiShardChaosTimeout())
	defer cancel()

	groupA := openChaosRaftGroupCluster(t, "shard-a")
	groupA.waitForLeader(t, ctx, "")

	leaderA, _, err := groupA.shardGroup.ResolveLeader(ctx)
	if err != nil {
		t.Fatalf("ResolveLeader: %v", err)
	}

	var readIndexCalls atomic.Int32
	origReadIndex := leaderA.ReadIndex
	if origReadIndex == nil && leaderA.Provider != nil {
		origReadIndex = leaderA.Provider.ReadIndex
	}
	leaderA.ReadIndex = func(c context.Context, barrier raftcluster.ReadIndexBarrier) (raftcluster.ReadIndexProof, error) {
		readIndexCalls.Add(1)
		return origReadIndex(c, barrier)
	}

	sub, err := NewRaftMultiShardClusterSubmitter(RaftMultiShardClusterSubmitterOptions{
		Groups:         []*RaftShardGroup{groupA.shardGroup},
		DatabaseGroups: map[string][]string{"app": {"shard-a"}},
	})
	if err != nil {
		t.Fatalf("NewRaftMultiShardClusterSubmitter: %v", err)
	}
	defer func() { _ = sub.Close() }()

	src, err := sub.OpenGroupChangeStream(ctx, "shard-a", "app", "", nil, "")
	if err != nil {
		t.Fatalf("OpenGroupChangeStream: %v", err)
	}
	_ = src.Close()

	if readIndexCalls.Load() < 1 {
		t.Fatalf("expected OpenGroupChangeStream to invoke leader ReadIndex barrier, got %d calls", readIndexCalls.Load())
	}
}

func TestChaosMultiShardRaftConfigHeadroom(t *testing.T) {
	cfg := chaosMultiShardRaftConfig("shard-a-n1")
	if err := hraft.ValidateConfig(cfg); err != nil {
		t.Fatalf("ValidateConfig: %v", err)
	}
	minHeartbeat := time.Second
	minLease := 500 * time.Millisecond
	if runtime.GOOS == "windows" {
		minHeartbeat = 2 * time.Second
		minLease = time.Second
	}
	if cfg.HeartbeatTimeout < minHeartbeat || cfg.ElectionTimeout < minHeartbeat || cfg.LeaderLeaseTimeout < minLease {
		t.Fatalf("chaosMultiShardRaftConfig timeouts too tight for CI fsyncs: heartbeat=%v election=%v lease=%v (want >= %v / %v / %v)",
			cfg.HeartbeatTimeout, cfg.ElectionTimeout, cfg.LeaderLeaseTimeout, minHeartbeat, minHeartbeat, minLease)
	}
}
