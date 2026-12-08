package mongogateway

import (
	"context"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/internal/raftcluster"
	"github.com/snissn/gomap/TreeDB/internal/raftplacement"
	treenativewire "github.com/snissn/gomap/TreeDB/nativewire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func newMockLeaderShardGroup(groupID string, term uint64) *RaftShardGroup {
	rep := &RaftShardReplica{NodeID: raftcluster.NodeID(groupID + "-leader")}
	return &RaftShardGroup{
		GroupID:  groupID,
		Replicas: []*RaftShardReplica{rep},
		LeaderResolver: func(context.Context) (*RaftShardReplica, uint64, error) {
			return rep, term, nil
		},
	}
}

func TestRaftMultiShard_DynamicReloadRoutesAtomicAndFailClosed(t *testing.T) {
	ctx := context.Background()

	// Nil receiver safety checks.
	var nilSub *RaftMultiShardClusterSubmitter
	if err := nilSub.ReloadRoutes(map[string]string{"app.orders": "shard-1"}, nil); err == nil {
		t.Fatalf("expected error from nil ReloadRoutes")
	}
	nilSub.SetRoute("app", "orders", "shard-1")
	nilSub.RemoveRoute("app", "orders")
	nilSub.SetRouteProvider(nil)
	if got := nilSub.SnapshotRoutes(); got != nil {
		t.Fatalf("expected nil SnapshotRoutes on nil receiver, got %v", got)
	}
	if got := nilSub.RouteEpoch(); got != 0 {
		t.Fatalf("expected RouteEpoch=0 on nil receiver, got %d", got)
	}

	sub, err := NewRaftMultiShardClusterSubmitter(RaftMultiShardClusterSubmitterOptions{
		Groups: []*RaftShardGroup{
			newMockLeaderShardGroup("shard-1", 1),
			newMockLeaderShardGroup("shard-2", 2),
		},
		Routes: map[string]string{
			"app.orders": "shard-1",
		},
		DatabaseGroups: map[string][]string{
			"app": {"shard-1"},
		},
	})
	if err != nil {
		t.Fatalf("NewRaftMultiShardClusterSubmitter: %v", err)
	}
	defer func() { _ = sub.Close() }()

	if got := sub.RouteEpoch(); got != 0 {
		t.Fatalf("initial RouteEpoch=%d, want 0", got)
	}

	// SnapshotRoutes must return an isolated defensive copy.
	snap := sub.SnapshotRoutes()
	if snap["app.orders"] != "shard-1" || len(snap) != 1 {
		t.Fatalf("unexpected initial snapshot: %v", snap)
	}
	snap["app.orders"] = "mutated"
	snap["app.injected"] = "shard-2"
	if got := sub.SnapshotRoutes(); got["app.orders"] != "shard-1" || len(got) != 1 {
		t.Fatalf("SnapshotRoutes leaked internal map: %v", got)
	}

	// SetRoute & RemoveRoute advance RouteEpoch.
	sub.SetRoute("app", "audit", "shard-2")
	if got := sub.RouteEpoch(); got != 1 {
		t.Fatalf("RouteEpoch after SetRoute=%d, want 1", got)
	}
	// ListDatabaseGroups stays consistent with newly added routes for "app".
	dbGroups, err := sub.ListDatabaseGroups(ctx, "app")
	if err != nil {
		t.Fatalf("ListDatabaseGroups: %v", err)
	}
	if !reflect.DeepEqual(dbGroups, []string{"shard-1", "shard-2"}) {
		t.Fatalf("ListDatabaseGroups(app)=%v, want [shard-1 shard-2]", dbGroups)
	}

	sub.RemoveRoute("app", "nonexistent")
	if got := sub.RouteEpoch(); got != 1 {
		t.Fatalf("RouteEpoch changed on nonexistent RemoveRoute: %d, want 1", got)
	}
	sub.RemoveRoute("app", "audit")
	if got := sub.RouteEpoch(); got != 2 {
		t.Fatalf("RouteEpoch after RemoveRoute=%d, want 2", got)
	}

	// Atomic ReloadRoutes swaps routes + databaseGroups and advances RouteEpoch.
	if err := sub.ReloadRoutes(
		map[string]string{
			"app.orders":   "shard-2",
			"app.payments": "shard-1",
		},
		map[string][]string{
			"app": {"shard-2", "shard-1", "shard-2"},
		},
	); err != nil {
		t.Fatalf("ReloadRoutes valid: %v", err)
	}
	if got := sub.RouteEpoch(); got != 3 {
		t.Fatalf("RouteEpoch after valid ReloadRoutes=%d, want 3", got)
	}
	gid, term, err := sub.ResolveRouteGroup(ctx, "app", "orders")
	if err != nil || gid != "shard-2" || term != 2 {
		t.Fatalf("ResolveRouteGroup(app.orders)=(%q,%d,%v), want (shard-2,2,nil)", gid, term, err)
	}
	gid, term, err = sub.ResolveRouteGroup(ctx, "app", "payments")
	if err != nil || gid != "shard-1" || term != 1 {
		t.Fatalf("ResolveRouteGroup(app.payments)=(%q,%d,%v), want (shard-1,1,nil)", gid, term, err)
	}
	dbGroups, err = sub.ListDatabaseGroups(ctx, "app")
	if err != nil || !reflect.DeepEqual(dbGroups, []string{"shard-1", "shard-2"}) {
		t.Fatalf("ListDatabaseGroups after ReloadRoutes=(%v,%v), want [shard-1 shard-2]", dbGroups, err)
	}

	// Fail-closed validation: unknown groupID in routes must NOT mutate live routes or epoch.
	beforeSnap := sub.SnapshotRoutes()
	beforeEpoch := sub.RouteEpoch()
	if err := sub.ReloadRoutes(
		map[string]string{
			"app.orders": "shard-1",
			"app.bad":    "shard-unknown",
		},
		map[string][]string{
			"app": {"shard-1"},
		},
	); err == nil || !strings.Contains(err.Error(), "unknown Raft shard group") {
		t.Fatalf("expected unknown group error from ReloadRoutes, got %v", err)
	}
	if !reflect.DeepEqual(sub.SnapshotRoutes(), beforeSnap) {
		t.Fatalf("ReloadRoutes mutated routes on unknown group failure: got %v, want %v", sub.SnapshotRoutes(), beforeSnap)
	}
	if sub.RouteEpoch() != beforeEpoch {
		t.Fatalf("ReloadRoutes mutated RouteEpoch on unknown group failure: got %d, want %d", sub.RouteEpoch(), beforeEpoch)
	}

	// Fail-closed validation: empty route key or empty groupID must NOT mutate state.
	if err := sub.ReloadRoutes(map[string]string{"  ": "shard-1"}, nil); err == nil {
		t.Fatalf("expected error for empty route key")
	}
	if err := sub.ReloadRoutes(map[string]string{"app.orders": "  "}, nil); err == nil {
		t.Fatalf("expected error for empty groupID")
	}
	// Fail-closed validation: unknown groupID in databaseGroups must NOT mutate routes or epoch.
	if err := sub.ReloadRoutes(
		map[string]string{"app.orders": "shard-1"},
		map[string][]string{"app": {"shard-1", "shard-missing"}},
	); err == nil {
		t.Fatalf("expected error for unknown groupID in databaseGroups")
	}
	if !reflect.DeepEqual(sub.SnapshotRoutes(), beforeSnap) || sub.RouteEpoch() != beforeEpoch {
		t.Fatalf("failed ReloadRoutes mutated state: routes=%v epoch=%d", sub.SnapshotRoutes(), sub.RouteEpoch())
	}

	// Concurrent readers + ReloadRoutes writers under -race.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				g, _, rErr := sub.ResolveRouteGroup(ctx, "app", "orders")
				if rErr != nil || (g != "shard-1" && g != "shard-2") {
					t.Errorf("concurrent ResolveRouteGroup=(%q,%v)", g, rErr)
					return
				}
				_ = sub.SnapshotRoutes()
				_ = sub.RouteEpoch()
				_, _ = sub.ListDatabaseGroups(ctx, "app")
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for j := 0; j < 100; j++ {
			target := "shard-1"
			if j%2 == 1 {
				target = "shard-2"
			}
			if rErr := sub.ReloadRoutes(map[string]string{"app.orders": target}, nil); rErr != nil {
				t.Errorf("concurrent ReloadRoutes: %v", rErr)
				return
			}
		}
	}()
	wg.Wait()
}

func TestRaftMultiShard_DynamicRouteMigrationWithInFlight2PC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), raftMultiShardChaosTimeout())
	defer cancel()

	shard1 := openChaosRaftGroupCluster(t, "shard-1")
	shard2 := openChaosRaftGroupCluster(t, "shard-2")
	shard1.waitForLeader(t, ctx, "")
	shard2.waitForLeader(t, ctx, "")

	store, err := raftcluster.OpenTwoPCCoordinatorStore(filepath.Join(t.TempDir(), "twopc-migrate.jsonl"))
	if err != nil {
		t.Fatalf("OpenTwoPCCoordinatorStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	sub, err := NewRaftMultiShardClusterSubmitter(RaftMultiShardClusterSubmitterOptions{
		Groups: []*RaftShardGroup{shard1.shardGroup, shard2.shardGroup},
		Routes: map[string]string{
			"app.orders": "shard-1",
		},
		CoordinatorStore: store,
		OrphanAbortAge:   10 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewRaftMultiShardClusterSubmitter: %v", err)
	}
	defer func() { _ = sub.Close() }()

	// 1. Begin a 2PC transaction targeting app.orders on shard-1 and run Phase-1 Prepare.
	gid1, term1, err := sub.ResolveRouteGroup(ctx, "app", "orders")
	if err != nil || gid1 != "shard-1" {
		t.Fatalf("initial ResolveRouteGroup(app.orders)=(%q,%d,%v), want shard-1", gid1, term1, err)
	}
	docID1 := encodeTestStringID(t, "order-inflight-1")
	doc1 := mustDocument(t, bson.D{{Key: "_id", Value: "order-inflight-1"}, {Key: "stage", Value: "shard-1-inflight"}})
	rcpt1, err := sub.PrepareShardTransaction(ctx, "txn-inflight-1", gid1, term1, []ClusterTxnWrite{
		{
			Collection: "app.orders",
			DocumentID: docID1,
			Document:   doc1,
			Op:         ClusterTxnWriteInsert,
		},
	})
	if err != nil {
		t.Fatalf("PrepareShardTransaction(txn-inflight-1): %v", err)
	}

	// 2. While txn-inflight-1 is prepared on shard-1, dynamically reload routes moving app.orders -> shard-2.
	if err := sub.ReloadRoutes(map[string]string{"app.orders": "shard-2"}, nil); err != nil {
		t.Fatalf("ReloadRoutes(app.orders -> shard-2): %v", err)
	}
	if sub.RouteEpoch() != 1 {
		t.Fatalf("RouteEpoch=%d, want 1", sub.RouteEpoch())
	}

	// New route resolution must immediately point to shard-2.
	gidAfter, term2, err := sub.ResolveRouteGroup(ctx, "app", "orders")
	if err != nil || gidAfter != "shard-2" {
		t.Fatalf("post-reload ResolveRouteGroup(app.orders)=(%q,%d,%v), want shard-2", gidAfter, term2, err)
	}

	// 3. The in-flight 2PC txn must still commit cleanly on its prepared shard (shard-1).
	if err := sub.RecordCoordinatorDecision(ctx, "txn-inflight-1", DecisionCommit, []ShardParticipant{
		{
			GroupID:     rcpt1.GroupID,
			Term:        rcpt1.Term,
			PrepareLSN:  rcpt1.PrepareLSN,
			CommitToken: rcpt1.CommitToken,
		},
	}); err != nil {
		t.Fatalf("RecordCoordinatorDecision(txn-inflight-1): %v", err)
	}
	if err := sub.CommitShardTransaction(ctx, "txn-inflight-1", rcpt1.GroupID, rcpt1.CommitToken); err != nil {
		t.Fatalf("CommitShardTransaction(txn-inflight-1) on prepared shard-1 failed after ReloadRoutes: %v", err)
	}

	// Verify order-inflight-1 landed on shard-1 and NOT on shard-2.
	raw1, found1, err := sub.GetShardDocument(ctx, "shard-1", "app.orders", docID1)
	if err != nil || !found1 || len(raw1) == 0 {
		t.Fatalf("expected order-inflight-1 on shard-1, found=%v err=%v", found1, err)
	}
	if _, foundOn2, err := sub.GetShardDocument(ctx, "shard-2", "app.orders", docID1); err != nil || foundOn2 {
		t.Fatalf("unexpected order-inflight-1 on shard-2: found=%v err=%v", foundOn2, err)
	}

	// 4. A subsequent 2PC txn on app.orders must route to and commit cleanly on shard-2.
	docID2 := encodeTestStringID(t, "order-migrated-2")
	doc2 := mustDocument(t, bson.D{{Key: "_id", Value: "order-migrated-2"}, {Key: "stage", Value: "shard-2-post-reload"}})
	rcpt2, err := sub.PrepareShardTransaction(ctx, "txn-post-reload-2", gidAfter, term2, []ClusterTxnWrite{
		{
			Collection: "app.orders",
			DocumentID: docID2,
			Document:   doc2,
			Op:         ClusterTxnWriteInsert,
		},
	})
	if err != nil {
		t.Fatalf("PrepareShardTransaction(txn-post-reload-2): %v", err)
	}
	if err := sub.RecordCoordinatorDecision(ctx, "txn-post-reload-2", DecisionCommit, []ShardParticipant{
		{
			GroupID:     rcpt2.GroupID,
			Term:        rcpt2.Term,
			PrepareLSN:  rcpt2.PrepareLSN,
			CommitToken: rcpt2.CommitToken,
		},
	}); err != nil {
		t.Fatalf("RecordCoordinatorDecision(txn-post-reload-2): %v", err)
	}
	if err := sub.CommitShardTransaction(ctx, "txn-post-reload-2", rcpt2.GroupID, rcpt2.CommitToken); err != nil {
		t.Fatalf("CommitShardTransaction(txn-post-reload-2) on shard-2: %v", err)
	}

	raw2, found2, err := sub.GetShardDocument(ctx, "shard-2", "app.orders", docID2)
	if err != nil || !found2 || len(raw2) == 0 {
		t.Fatalf("expected order-migrated-2 on shard-2, found=%v err=%v", found2, err)
	}
	if _, foundOn1, err := sub.GetShardDocument(ctx, "shard-1", "app.orders", docID2); err != nil || foundOn1 {
		t.Fatalf("unexpected order-migrated-2 on shard-1: found=%v err=%v", foundOn1, err)
	}

	// 5. Ordinary gateway writes (SubmitCommandEntryV1) must also route to shard-2.
	server := &Server{
		ClusterSubmitter:        sub,
		ClusterIdempotencyNonce: "dynamic-route-migration",
		ClusterCatalogVersion: func(c context.Context) (uint64, error) {
			leader2, _, lErr := shard2.shardGroup.ResolveLeader(c)
			if lErr != nil {
				return 0, lErr
			}
			v, _, vErr := leader2.CatalogVersion(c)
			return v, vErr
		},
		DefaultCollectionOptions: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		},
	}
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "order-ordinary-3"}, {Key: "stage", Value: "shard-2-ordinary"}}}},
		{Key: "$db", Value: "app"},
	}))
	docID3 := encodeTestStringID(t, "order-ordinary-3")
	if _, foundOn2, err := sub.GetShardDocument(ctx, "shard-2", "app.orders", docID3); err != nil || !foundOn2 {
		t.Fatalf("expected ordinary insert order-ordinary-3 on shard-2, found=%v err=%v", foundOn2, err)
	}
	if _, foundOn1, err := sub.GetShardDocument(ctx, "shard-1", "app.orders", docID3); err != nil || foundOn1 {
		t.Fatalf("unexpected ordinary insert order-ordinary-3 on shard-1, found=%v err=%v", foundOn1, err)
	}
}

type dynamicTestClusterRouteProvider struct {
	mu     sync.RWMutex
	epoch  uint64
	routes map[string]string
}

func (p *dynamicTestClusterRouteProvider) setRoute(db, col, groupID string) {
	p.mu.Lock()
	p.epoch++
	if p.routes == nil {
		p.routes = make(map[string]string)
	}
	p.routes[db+"."+col] = groupID
	p.mu.Unlock()
}

func (p *dynamicTestClusterRouteProvider) ClusterRoute(_ context.Context, req treenativewire.ClusterRouteRequest) (treenativewire.ClusterRouteTarget, error) {
	p.mu.RLock()
	gid, ok := p.routes[req.Database+"."+req.Collection]
	ep := p.epoch
	p.mu.RUnlock()
	if !ok {
		return treenativewire.ClusterRouteTarget{}, raftplacement.ErrUnplacedCollection
	}
	return treenativewire.ClusterRouteTarget{
		GroupID:          gid,
		PlacementMode:    "collection",
		Shape:            treenativewire.ClusterRouteShapeCollection,
		CatalogMetaEpoch: ep,
	}, nil
}

func openDynamicTestCatalogMetaAuthority(t *testing.T) (*raftplacement.CatalogMetaAuthorityV1, *raftcluster.CatalogMetaRaftProviderV1) {
	t.Helper()
	authority := raftplacement.NewCatalogMetaAuthorityV1()
	_, transport := hraft.NewInmemTransport("meta-dyn-a")
	t.Cleanup(func() { _ = transport.Close() })
	features := raftcluster.FeatureSet{
		ConfigVersion: raftcluster.SupportedConfigVersion,
		Required: []raftcluster.RequiredFeature{
			{Name: raftcluster.FeatureSingleGroupProvider, Version: raftcluster.SupportedFeatureFloors[raftcluster.FeatureSingleGroupProvider]},
			{Name: raftcluster.FeatureCatalogMetaAuthority, Version: raftcluster.SupportedFeatureFloors[raftcluster.FeatureCatalogMetaAuthority]},
		},
	}
	provider, err := raftcluster.OpenCatalogMetaRaftProviderV1(raftcluster.CatalogMetaRaftProviderOptionsV1{
		Cluster: raftcluster.Config{
			Dir: t.TempDir(), NodeID: "meta-dyn-a", GroupID: "meta-dyn",
			Features: features,
			Peers:    []raftcluster.Peer{{ID: "meta-dyn-a", Address: "meta-dyn-a", Capabilities: features}},
		},
		State: authority, Transport: transport, Bootstrap: true,
	})
	if err != nil {
		t.Fatalf("OpenCatalogMetaRaftProviderV1: %v", err)
	}
	t.Cleanup(func() { _ = provider.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		status, err := provider.ClusterAdmissionStatus(ctx)
		if err != nil {
			t.Fatalf("ClusterAdmissionStatus: %v", err)
		}
		if status.Leader {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("wait catalog meta leader: %v", ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	return authority, provider
}

func encodeDynamicCatalogMetaCmd(t *testing.T, expectedEpoch, nextEpoch uint64, placements []raftplacement.CollectionPlacementV1) []byte {
	t.Helper()
	record, err := raftplacement.NewCatalogMetaRecordV1(nextEpoch, raftplacement.CatalogV1{
		Groups: []raftplacement.GroupV1{
			{ID: "shard-1", Members: []raftcluster.NodeID{"shard-1-n1", "shard-1-n2", "shard-1-n3"}, LeaderHint: "shard-1-n1"},
			{ID: "shard-2", Members: []raftcluster.NodeID{"shard-2-n1", "shard-2-n2", "shard-2-n3"}, LeaderHint: "shard-2-n1"},
		},
		Placements: placements,
	})
	if err != nil {
		t.Fatalf("NewCatalogMetaRecordV1(epoch=%d): %v", nextEpoch, err)
	}
	cmd, err := raftplacement.EncodeCatalogMetaCommandV1(raftplacement.CatalogMetaCommandV1{
		ExpectedEpoch: expectedEpoch,
		Record:        record,
	})
	if err != nil {
		t.Fatalf("EncodeCatalogMetaCommandV1(epoch=%d): %v", nextEpoch, err)
	}
	return cmd
}

func TestRaftMultiShard_LiveCatalogMetaRouteProviderRebalance(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), raftMultiShardChaosTimeout())
	defer cancel()

	shard1 := openChaosRaftGroupCluster(t, "shard-1")
	shard2 := openChaosRaftGroupCluster(t, "shard-2")
	shard1.waitForLeader(t, ctx, "")
	shard2.waitForLeader(t, ctx, "")

	// Wire real CatalogMetaAuthorityV1 + CatalogMetaRaftProviderV1 + NewCatalogMetaClusterRouteProvider.
	authority, metaRaft := openDynamicTestCatalogMetaAuthority(t)

	// Epoch 1: app.orders -> shard-1; app.invoices is not yet placed in CatalogMeta.
	epoch1Cmd := encodeDynamicCatalogMetaCmd(t, 0, 1, []raftplacement.CollectionPlacementV1{
		{
			Collection: raftplacement.CollectionRefV1{Database: "app", Catalog: "default", Collection: "orders"},
			Mode:       raftplacement.PlacementModeCollectionV1,
			GroupID:    "shard-1",
		},
	})
	if _, _, err := metaRaft.SubmitCatalogMetaCommandV1(ctx, epoch1Cmd); err != nil {
		t.Fatalf("submit catalog epoch 1: %v", err)
	}

	catalogProvider, err := treenativewire.NewCatalogMetaClusterRouteProvider(authority, authority.CurrentCatalogProof, metaRaft)
	if err != nil {
		t.Fatalf("NewCatalogMetaClusterRouteProvider: %v", err)
	}

	sub, err := NewRaftMultiShardClusterSubmitter(RaftMultiShardClusterSubmitterOptions{
		Groups: []*RaftShardGroup{shard1.shardGroup, shard2.shardGroup},
		Routes: map[string]string{
			"app.invoices": "shard-1", // static fallback until CatalogMeta places app.invoices
		},
		RouteProvider: catalogProvider,
	})
	if err != nil {
		t.Fatalf("NewRaftMultiShardClusterSubmitter: %v", err)
	}
	defer func() { _ = sub.Close() }()

	activeCatalogGroup := shard1.shardGroup
	server := &Server{
		ClusterSubmitter:        sub,
		ClusterIdempotencyNonce: "live-catalog-meta-rebalance",
		ClusterCatalogVersion: func(c context.Context) (uint64, error) {
			leader, _, lErr := activeCatalogGroup.ResolveLeader(c)
			if lErr != nil {
				return 0, lErr
			}
			v, _, vErr := leader.CatalogVersion(c)
			return v, vErr
		},
		DefaultCollectionOptions: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		},
	}

	// Under Epoch 1: app.orders routes via CatalogMeta to shard-1; app.invoices falls back to static shard-1.
	if gid, _, err := sub.ResolveRouteGroup(ctx, "app", "orders"); err != nil || gid != "shard-1" {
		t.Fatalf("epoch 1 ResolveRouteGroup(app.orders)=(%q,%v), want shard-1", gid, err)
	}
	if gid, _, err := sub.ResolveRouteGroup(ctx, "app", "invoices"); err != nil || gid != "shard-1" {
		t.Fatalf("epoch 1 ResolveRouteGroup(app.invoices)=(%q,%v), want shard-1 (static fallback)", gid, err)
	}
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "invoices"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "inv-e1"}, {Key: "epoch", Value: int32(1)}}}},
		{Key: "$db", Value: "app"},
	}))
	invE1ID := encodeTestStringID(t, "inv-e1")
	if _, found, err := sub.GetShardDocument(ctx, "shard-1", "app.invoices", invE1ID); err != nil || !found {
		t.Fatalf("expected inv-e1 on shard-1 under epoch 1, found=%v err=%v", found, err)
	}

	// Publish Epoch 2 on live CatalogMetaRaftProviderV1 with ZERO restart:
	// places app.invoices -> shard-2 (overriding static shard-1 fallback!).
	epoch2Cmd := encodeDynamicCatalogMetaCmd(t, 1, 2, []raftplacement.CollectionPlacementV1{
		{
			Collection: raftplacement.CollectionRefV1{Database: "app", Catalog: "default", Collection: "orders"},
			Mode:       raftplacement.PlacementModeCollectionV1,
			GroupID:    "shard-1",
		},
		{
			Collection: raftplacement.CollectionRefV1{Database: "app", Catalog: "default", Collection: "invoices"},
			Mode:       raftplacement.PlacementModeCollectionV1,
			GroupID:    "shard-2",
		},
	})
	if _, _, err := metaRaft.SubmitCatalogMetaCommandV1(ctx, epoch2Cmd); err != nil {
		t.Fatalf("submit catalog epoch 2: %v", err)
	}

	// Immediately routes app.invoices to shard-2 with zero restart!
	if gid, _, err := sub.ResolveRouteGroup(ctx, "app", "invoices"); err != nil || gid != "shard-2" {
		t.Fatalf("epoch 2 ResolveRouteGroup(app.invoices)=(%q,%v), want shard-2", gid, err)
	}
	if gid, _, err := sub.ResolveRouteGroup(ctx, "app", "orders"); err != nil || gid != "shard-1" {
		t.Fatalf("epoch 2 ResolveRouteGroup(app.orders)=(%q,%v), want shard-1", gid, err)
	}
	activeCatalogGroup = shard2.shardGroup
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "invoices"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "inv-e2"}, {Key: "epoch", Value: int32(2)}}}},
		{Key: "$db", Value: "app"},
	}))
	invE2ID := encodeTestStringID(t, "inv-e2")
	if _, found, err := sub.GetShardDocument(ctx, "shard-2", "app.invoices", invE2ID); err != nil || !found {
		t.Fatalf("expected inv-e2 on shard-2 under epoch 2, found=%v err=%v", found, err)
	}
	if _, foundOn1, err := sub.GetShardDocument(ctx, "shard-1", "app.invoices", invE2ID); err != nil || foundOn1 {
		t.Fatalf("unexpected inv-e2 on shard-1 under epoch 2, found=%v err=%v", foundOn1, err)
	}

	// Verify live rebalance via SetRouteProvider switching app.orders from shard-1 -> shard-2 with zero restart,
	// and fail-closed rejection when RouteProvider returns an unknown shard group.
	dynProvider := &dynamicTestClusterRouteProvider{}
	dynProvider.setRoute("app", "orders", "shard-1")
	prevEpoch := sub.RouteEpoch()
	sub.SetRouteProvider(dynProvider)
	if sub.RouteEpoch() != prevEpoch+1 {
		t.Fatalf("RouteEpoch after SetRouteProvider=%d, want %d", sub.RouteEpoch(), prevEpoch+1)
	}
	if gid, _, err := sub.ResolveRouteGroup(ctx, "app", "orders"); err != nil || gid != "shard-1" {
		t.Fatalf("dynProvider epoch 1 ResolveRouteGroup(app.orders)=(%q,%v), want shard-1", gid, err)
	}

	// Rebalance app.orders -> shard-2 live.
	dynProvider.setRoute("app", "orders", "shard-2")
	if gid, _, err := sub.ResolveRouteGroup(ctx, "app", "orders"); err != nil || gid != "shard-2" {
		t.Fatalf("dynProvider epoch 2 ResolveRouteGroup(app.orders)=(%q,%v), want shard-2", gid, err)
	}
	assertOK(t, serveCommand(t, server, 3, bson.D{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "ord-rebal-2"}, {Key: "shard", Value: "shard-2"}}}},
		{Key: "$db", Value: "app"},
	}))
	ordRebalID := encodeTestStringID(t, "ord-rebal-2")
	if _, found, err := sub.GetShardDocument(ctx, "shard-2", "app.orders", ordRebalID); err != nil || !found {
		t.Fatalf("expected ord-rebal-2 on shard-2 after live rebalance, found=%v err=%v", found, err)
	}
	if _, foundOn1, err := sub.GetShardDocument(ctx, "shard-1", "app.orders", ordRebalID); err != nil || foundOn1 {
		t.Fatalf("unexpected ord-rebal-2 on shard-1 after live rebalance, found=%v err=%v", foundOn1, err)
	}

	// ListDatabaseGroups must include all configured shard groups when a live
	// RouteProvider is active, even if static DatabaseGroups only listed a subset.
	if err := sub.ReloadRoutes(
		map[string]string{"app.invoices": "shard-1"},
		map[string][]string{"app": {"shard-1"}},
	); err != nil {
		t.Fatalf("ReloadRoutes subset dbGroups: %v", err)
	}
	dbGroups, err := sub.ListDatabaseGroups(ctx, "app")
	if err != nil || !reflect.DeepEqual(dbGroups, []string{"shard-1", "shard-2"}) {
		t.Fatalf("ListDatabaseGroups with RouteProvider=(%v,%v), want [shard-1 shard-2]", dbGroups, err)
	}

	// Fail closed if RouteProvider returns an unknown group (must NOT fall back to static routes).
	dynProvider.setRoute("app", "invoices", "shard-does-not-exist")
	if _, _, err := sub.ResolveRouteGroup(ctx, "app", "invoices"); err == nil || !strings.Contains(err.Error(), "unknown Raft shard group") {
		t.Fatalf("expected fail-closed unknown group error from RouteProvider, got %v", err)
	}

	// Clearing RouteProvider restores static DatabaseGroups filtering.
	sub.SetRouteProvider(nil)
	dbGroups, err = sub.ListDatabaseGroups(ctx, "app")
	if err != nil || !reflect.DeepEqual(dbGroups, []string{"shard-1"}) {
		t.Fatalf("ListDatabaseGroups after clearing RouteProvider=(%v,%v), want [shard-1]", dbGroups, err)
	}
}
