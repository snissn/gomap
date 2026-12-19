package nativewire

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	"github.com/snissn/gomap/TreeDB/internal/raftapply"
	"github.com/snissn/gomap/TreeDB/internal/raftcluster"
	"github.com/snissn/gomap/TreeDB/internal/raftentry"
	"github.com/snissn/gomap/TreeDB/internal/raftfsm"
	"github.com/snissn/gomap/TreeDB/internal/raftplacement"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

func raftChaosSubtestTimeout() time.Duration {
	if runtime.GOOS == "windows" {
		return 2 * time.Minute
	}
	return 45 * time.Second
}

// chaosRaftConfig returns a HashiCorp Raft configuration with enough
// coordination headroom for synchronous raftboltdb fsyncs on CI runners
// (especially Windows NTFS, where FlushFileBuffers can exceed 40-60ms and
// trigger infinite election/lease-stepdown livelocks under overly tight
// timeouts).
func chaosRaftConfig(id raftcluster.NodeID, trailingLogs uint64) *hraft.Config {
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
	if trailingLogs > 0 {
		cfg.TrailingLogs = trailingLogs
	}
	cfg.LogOutput = io.Discard
	return cfg
}

func chaosInsertEntryV1(collection string, catalogVersion uint64, docID, payload string) ([]byte, error) {
	sections := []iwire.Section{
		{ID: iwire.SectionCommandHeader, Bytes: iwire.AppendCommandHeader(nil, iwire.CommandHeader{ID: iwire.CommandInsertBatch, Version: 1})},
		collectionNameRef(collection),
		{ID: iwire.SectionIdempotencyKey, Bytes: []byte("chaos-insert-" + docID)},
		{ID: iwire.SectionExpectedCatalogVersion, Bytes: binary.AppendUvarint(nil, catalogVersion)},
		{ID: iwire.SectionDocumentFormat, Bytes: binary.AppendUvarint(nil, uint64(iwire.DocumentFormatJSON))},
		{ID: iwire.SectionDocumentIDs, Bytes: iwire.AppendByteVector(nil, []byte(docID))},
		{ID: iwire.SectionDocuments, Bytes: iwire.AppendByteVector(nil, []byte(payload))},
	}
	validated, err := iwire.MustV1Registry().ValidateRequestSections(sections)
	if err != nil {
		return nil, fmt.Errorf("ValidateRequestSections(insert %s): %w", docID, err)
	}
	entry, err := iwire.AppendDeterministicEntry(nil, validated)
	if err != nil {
		return nil, fmt.Errorf("AppendDeterministicEntry(insert %s): %w", docID, err)
	}
	return entry, nil
}

type chaosThreeNodeDataCluster struct {
	nodes      []*chaosDataNode
	byID       map[raftcluster.NodeID]*chaosDataNode
	transports map[raftcluster.NodeID]*hraft.InmemTransport
	addrs      map[raftcluster.NodeID]hraft.ServerAddress
}

type chaosDataNode struct {
	id        raftcluster.NodeID
	dir       string
	db        *backenddb.DB
	manager   *collections.CollectionManager
	fsm       *raftfsm.FSM
	provider  *raftcluster.HashicorpRaftProvider
	submitter *raftcluster.SingleGroupSubmitter
}

func openChaosThreeNodeDataCluster(t *testing.T, groupID raftcluster.GroupID) *chaosThreeNodeDataCluster {
	t.Helper()
	return openChaosDataClusterWithConfig(t, groupID, chaosRaftConfig)
}

// With a follower disconnected, one slow durable write on the remaining
// follower can consume the entire lease before the next acknowledgement.
func snapshotChaosRaftConfig(id raftcluster.NodeID, trailingLogs uint64) *hraft.Config {
	cfg := chaosRaftConfig(id, trailingLogs)
	cfg.HeartbeatTimeout = 2 * time.Second
	cfg.ElectionTimeout = 2 * time.Second
	cfg.LeaderLeaseTimeout = 1500 * time.Millisecond
	return cfg
}

func openChaosDataClusterWithConfig(t *testing.T, groupID raftcluster.GroupID, config func(raftcluster.NodeID, uint64) *hraft.Config) *chaosThreeNodeDataCluster {
	t.Helper()
	nodeIDs := []raftcluster.NodeID{"node-a", "node-b", "node-c"}
	c := &chaosThreeNodeDataCluster{
		byID:       make(map[raftcluster.NodeID]*chaosDataNode, len(nodeIDs)),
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
		cfg := raftcluster.Config{
			Dir:     nodeDir,
			NodeID:  id,
			GroupID: groupID,
			Peers:   peers,
		}
		mgr := collections.NewCollectionManager(database)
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
		raftCfg := config(id, 2)
		provider, err := raftcluster.OpenHashicorpRaftProvider(raftcluster.HashicorpRaftProviderOptions{
			Cluster:      cfg,
			Applier:      fsm,
			Transport:    c.transports[id],
			RaftConfig:   raftCfg,
			Bootstrap:    i == 0,
			ApplyTimeout: 5 * time.Second,
		})
		if err != nil {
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
			_ = database.Close()
			t.Fatalf("NewSingleGroupSubmitter %s: %v", id, err)
		}
		node := &chaosDataNode{
			id:        id,
			dir:       nodeDir,
			db:        database,
			manager:   mgr,
			fsm:       fsm,
			provider:  provider,
			submitter: sub,
		}
		c.nodes = append(c.nodes, node)
		c.byID[id] = node
	}

	t.Cleanup(func() {
		for _, n := range c.nodes {
			if n.provider != nil {
				_ = n.provider.Close()
			}
			if n.fsm != nil {
				_ = n.fsm.Close()
			}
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

func (c *chaosThreeNodeDataCluster) connectAll() {
	for idA, trA := range c.transports {
		for idB, trB := range c.transports {
			if idA == idB {
				continue
			}
			trA.Connect(c.addrs[idB], trB)
		}
	}
}

func (c *chaosThreeNodeDataCluster) disconnectNode(target raftcluster.NodeID) {
	c.transports[target].DisconnectAll()
	for id, tr := range c.transports {
		if id != target {
			tr.Disconnect(c.addrs[target])
		}
	}
}

func (c *chaosThreeNodeDataCluster) waitForLeader(t *testing.T, ctx context.Context, exclude raftcluster.NodeID) *chaosDataNode {
	t.Helper()
	var leader *chaosDataNode
	fixedPeerWaitV1(t, ctx, func() bool {
		for _, n := range c.nodes {
			if n.id == exclude || n.provider == nil {
				continue
			}
			status, err := n.provider.ClusterAdmissionStatus(ctx)
			if err == nil && status.Leader {
				leader = n
				return true
			}
		}
		return false
	})
	return leader
}

func isTransientRaftLeaderErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, raftcluster.ErrNotLeader) ||
		errors.Is(err, raftcluster.ErrAdmissionUnavailable) ||
		errors.Is(err, raftcluster.ErrCommitAmbiguous) ||
		errors.Is(err, hraft.ErrNotLeader) ||
		errors.Is(err, hraft.ErrLeadershipLost) ||
		errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "not leader") ||
		strings.Contains(msg, "commit ambiguous") ||
		strings.Contains(msg, "leadership lost") ||
		strings.Contains(msg, "leader unavailable")
}

func (c *chaosThreeNodeDataCluster) waitForRoutedLeaderReady(t *testing.T, ctx context.Context, exclude raftcluster.NodeID) *chaosDataNode {
	t.Helper()
	var leader *chaosDataNode
	fixedPeerWaitV1(t, ctx, func() bool {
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
			// Require at least one peer to observe this leader so initial election
			// heartbeats have established quorum before pre-test DDL submission.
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
				leader = n
				return true
			}
		}
		return false
	})
	return leader
}

func (c *chaosThreeNodeDataCluster) ensureCollectionCreated(t *testing.T, ctx context.Context, collection string) (*chaosDataNode, uint64, uint64) {
	t.Helper()
	const maxAttempts = 12
	var lastErr error
	for attempt := 0; attempt < maxAttempts && ctx.Err() == nil; attempt++ {
		leader := c.waitForRoutedLeaderReady(t, ctx, "")
		if _, openErr := leader.manager.OpenCollection(collection); openErr == nil {
			curVer, ok, verErr := leader.fsm.CurrentCatalogVersion(ctx)
			if verErr == nil && ok {
				var appliedIdx uint64
				if got, hasApplied := leader.fsm.LastApplied(); hasApplied {
					appliedIdx = got.Index
				}
				return leader, curVer, appliedIdx
			}
		}
		curVer, ok, err := leader.fsm.CurrentCatalogVersion(ctx)
		if err != nil || !ok {
			lastErr = fmt.Errorf("CurrentCatalogVersion: ver=%d ok=%v err=%v", curVer, ok, err)
			time.Sleep(25 * time.Millisecond)
			continue
		}
		createEntry := fixedPeerCreateEntryV1(t, collection, curVer)
		attemptCtx, attemptCancel := context.WithTimeout(ctx, 3*time.Second)
		createRes, err := leader.submitter.SubmitCommandEntryV1(attemptCtx, createEntry, raftentry.RequestMetadataV1{
			RequestID: uint64(attempt + 1),
			AckPolicy: iwire.AckRaftCommitted,
		})
		attemptCancel()
		if err == nil {
			return leader, createRes.CatalogVersion, createRes.CommittedEntry.Index
		}
		lastErr = err
		if _, openErr := leader.manager.OpenCollection(collection); openErr == nil {
			curVer, ok, verErr := leader.fsm.CurrentCatalogVersion(ctx)
			if verErr == nil && ok {
				var appliedIdx uint64
				if got, hasApplied := leader.fsm.LastApplied(); hasApplied {
					appliedIdx = got.Index
				}
				return leader, curVer, appliedIdx
			}
		}
		if !isTransientRaftLeaderErr(err) && !errors.Is(err, raftcluster.ErrCatalogVersionMismatch) {
			t.Fatalf("create_collection(%s): %v", collection, err)
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("create_collection(%s) exhausted retries: %v", collection, lastErr)
	return nil, 0, 0
}

func waitForCatalogLeaderReady(t *testing.T, ctx context.Context, providers []*raftcluster.CatalogMetaRaftProviderV1) int {
	t.Helper()
	leaderIdx := -1
	fixedPeerWaitV1(t, ctx, func() bool {
		for i, p := range providers {
			st, err := p.ClusterAdmissionStatus(ctx)
			if err != nil || !st.Leader || st.Unavailable {
				continue
			}
			probeCtx, probeCancel := context.WithTimeout(ctx, 250*time.Millisecond)
			_, proofErr := p.LinearizableCatalogMetaReadProofV1(probeCtx)
			probeCancel()
			if proofErr == nil {
				leaderIdx = i
				return true
			}
		}
		return false
	})
	return leaderIdx
}

func submitCatalogMetaWithRetry(t *testing.T, ctx context.Context, auth []*raftplacement.CatalogMetaAuthorityV1, providers []*raftcluster.CatalogMetaRaftProviderV1, cmd []byte, wantEpoch uint64) int {
	t.Helper()
	const maxAttempts = 12
	var lastErr error
	for attempt := 0; attempt < maxAttempts && ctx.Err() == nil; attempt++ {
		leaderIdx := waitForCatalogLeaderReady(t, ctx, providers)
		if p, err := auth[leaderIdx].CurrentCatalogProof(ctx); err == nil && p.Epoch >= wantEpoch {
			return leaderIdx
		}
		attemptCtx, attemptCancel := context.WithTimeout(ctx, 3*time.Second)
		_, _, err := providers[leaderIdx].SubmitCatalogMetaCommandV1(attemptCtx, cmd)
		attemptCancel()
		if err == nil {
			return leaderIdx
		}
		lastErr = err
		if p, proofErr := auth[leaderIdx].CurrentCatalogProof(ctx); proofErr == nil && p.Epoch >= wantEpoch {
			return leaderIdx
		}
		if !isTransientRaftLeaderErr(err) {
			t.Fatalf("SubmitCatalogMetaCommandV1: %v", err)
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("SubmitCatalogMetaCommandV1 exhausted retries: %v", lastErr)
	return -1
}

func exportCatalogMetaBackupWithRetry(t *testing.T, ctx context.Context, providers []*raftcluster.CatalogMetaRaftProviderV1) ([]byte, int) {
	t.Helper()
	const maxAttempts = 12
	var lastErr error
	for attempt := 0; attempt < maxAttempts && ctx.Err() == nil; attempt++ {
		leaderIdx := waitForCatalogLeaderReady(t, ctx, providers)
		attemptCtx, attemptCancel := context.WithTimeout(ctx, 3*time.Second)
		archive, err := providers[leaderIdx].ExportCatalogMetaBackupV1(attemptCtx)
		attemptCancel()
		if err == nil {
			return archive, leaderIdx
		}
		lastErr = err
		if !isTransientRaftLeaderErr(err) {
			t.Fatalf("ExportCatalogMetaBackupV1: %v", err)
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("ExportCatalogMetaBackupV1 exhausted retries: %v", lastErr)
	return nil, -1
}

func restoreCatalogMetaBackupWithRetry(t *testing.T, ctx context.Context, auth []*raftplacement.CatalogMetaAuthorityV1, providers []*raftcluster.CatalogMetaRaftProviderV1, archive []byte, wantProof raftplacement.CatalogProofV1) {
	t.Helper()
	const maxAttempts = 12
	var lastErr error
	for attempt := 0; attempt < maxAttempts && ctx.Err() == nil; attempt++ {
		leaderIdx := waitForCatalogLeaderReady(t, ctx, providers)
		if p, err := auth[leaderIdx].CurrentCatalogProof(ctx); err == nil && p.Epoch == wantProof.Epoch && p.Digest == wantProof.Digest {
			return
		}
		attemptCtx, attemptCancel := context.WithTimeout(ctx, 3*time.Second)
		err := providers[leaderIdx].RestoreCatalogMetaBackupV1(attemptCtx, archive)
		attemptCancel()
		if err == nil {
			return
		}
		lastErr = err
		if p, proofErr := auth[leaderIdx].CurrentCatalogProof(ctx); proofErr == nil && p.Epoch == wantProof.Epoch && p.Digest == wantProof.Digest {
			return
		}
		if !isTransientRaftLeaderErr(err) {
			t.Fatalf("RestoreCatalogMetaBackupV1: %v", err)
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("RestoreCatalogMetaBackupV1 exhausted retries: %v", lastErr)
}

func (c *chaosThreeNodeDataCluster) waitAppliedOn(t *testing.T, ctx context.Context, wantIndex uint64, ids ...raftcluster.NodeID) {
	t.Helper()
	fixedPeerWaitV1(t, ctx, func() bool {
		for _, id := range ids {
			n := c.byID[id]
			if n == nil || n.fsm == nil {
				return false
			}
			got, ok := n.fsm.LastApplied()
			if !ok || got.Index < wantIndex {
				return false
			}
		}
		return true
	})
}

func openChaosThreeNodeMetaCluster(t *testing.T) ([]*raftplacement.CatalogMetaAuthorityV1, []*raftcluster.CatalogMetaRaftProviderV1) {
	t.Helper()
	nodeIDs := []raftcluster.NodeID{"meta-a", "meta-b", "meta-c"}
	features := raftcluster.FeatureSet{
		ConfigVersion: raftcluster.SupportedConfigVersion,
		Required: []raftcluster.RequiredFeature{
			{Name: raftcluster.FeatureSingleGroupProvider, Version: raftcluster.SupportedFeatureFloors[raftcluster.FeatureSingleGroupProvider]},
			{Name: raftcluster.FeatureCatalogMetaAuthority, Version: raftcluster.SupportedFeatureFloors[raftcluster.FeatureCatalogMetaAuthority]},
		},
	}
	transports := make([]*hraft.InmemTransport, len(nodeIDs))
	addrs := make([]hraft.ServerAddress, len(nodeIDs))
	peers := make([]raftcluster.Peer, len(nodeIDs))
	for i, id := range nodeIDs {
		addrs[i], transports[i] = hraft.NewInmemTransport(hraft.ServerAddress(id))
		peers[i] = raftcluster.Peer{ID: id, Address: string(addrs[i]), Capabilities: features}
	}
	for i := range transports {
		for j := range transports {
			if i != j {
				transports[i].Connect(addrs[j], transports[j])
			}
		}
	}
	authorities := make([]*raftplacement.CatalogMetaAuthorityV1, len(nodeIDs))
	providers := make([]*raftcluster.CatalogMetaRaftProviderV1, len(nodeIDs))
	root := t.TempDir()
	for i, id := range nodeIDs {
		authorities[i] = raftplacement.NewCatalogMetaAuthorityV1()
		metaRaftCfg := chaosRaftConfig(id, 0)
		p, err := raftcluster.OpenCatalogMetaRaftProviderV1(raftcluster.CatalogMetaRaftProviderOptionsV1{
			Cluster: raftcluster.Config{
				Dir:      filepath.Join(root, string(id)),
				NodeID:   id,
				GroupID:  "meta",
				Features: features,
				Peers:    peers,
			},
			State:        authorities[i],
			Transport:    transports[i],
			RaftConfig:   metaRaftCfg,
			Bootstrap:    i == 0,
			ApplyTimeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("OpenCatalogMetaRaftProviderV1 %s: %v", id, err)
		}
		providers[i] = p
	}
	t.Cleanup(func() {
		for _, p := range providers {
			_ = p.Close()
		}
		for _, tr := range transports {
			_ = tr.Close()
		}
	})
	return authorities, providers
}

func TestRaftFailoverSnapshotPITRChaos(t *testing.T) {
	t.Run("LeaderFailoverUnderContinuousWrites", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), raftChaosSubtestTimeout())
		defer cancel()

		cluster := openChaosThreeNodeDataCluster(t, "group-a")
		initialLeader, _, createIdx := cluster.ensureCollectionCreated(t, ctx, "items")
		cluster.waitAppliedOn(t, ctx, createIdx, "node-a", "node-b", "node-c")

		// Continuous client writer goroutine targeting whichever node is leader.
		var (
			ackedMu     sync.Mutex
			ackedDocs   = make(map[string]string)
			ackedCount  atomic.Int64
			stopWriting atomic.Bool
			writerWG    sync.WaitGroup
			writerErrMu sync.Mutex
			writerErr   error
		)

		writerWG.Add(1)
		go func() {
			defer writerWG.Done()
			var seq uint64 = 1
			for !stopWriting.Load() && ctx.Err() == nil {
				docID := fmt.Sprintf("doc-%04d", seq)
				payload := fmt.Sprintf(`{"_id":"%s","seq":%d}`, docID, seq)
				var submitted bool
				for _, n := range cluster.nodes {
					if n.provider == nil {
						continue
					}
					status, err := n.provider.ClusterAdmissionStatus(ctx)
					if err != nil || !status.Leader {
						continue
					}
					ver, ok, verErr := n.fsm.CurrentCatalogVersion(ctx)
					if verErr != nil || !ok {
						continue
					}
					entry, entryErr := chaosInsertEntryV1("items", ver, docID, payload)
					if entryErr != nil {
						writerErrMu.Lock()
						if writerErr == nil {
							writerErr = entryErr
						}
						writerErrMu.Unlock()
						return
					}
					attemptCtx, attemptCancel := context.WithTimeout(ctx, 3*time.Second)
					_, err = n.submitter.SubmitCommandEntryV1(attemptCtx, entry, raftentry.RequestMetadataV1{
						RequestID: 100 + seq,
						AckPolicy: iwire.AckRaftCommitted,
					})
					attemptCancel()
					if err == nil {
						ackedMu.Lock()
						ackedDocs[docID] = payload
						ackedMu.Unlock()
						ackedCount.Add(1)
						submitted = true
						seq++
						break
					}
					// An ambiguous submit error during leader failover may still have
					// committed the entry on the new leader; advance seq so the next
					// attempt uses a fresh docID instead of looping on duplicate insert.
					seq++
					break
				}
				if !submitted {
					time.Sleep(15 * time.Millisecond)
				}
			}
		}()
		defer func() {
			stopWriting.Store(true)
			cancel()
			writerWG.Wait()
		}()

		// Wait for at least 6 acknowledged writes on the initial leader.
		fixedPeerWaitV1(t, ctx, func() bool {
			return ackedCount.Load() >= 6
		})

		// Isolate/kill the current leader to trigger automatic Raft failover.
		killedID := initialLeader.id
		cluster.disconnectNode(killedID)

		// Wait for a new leader among the remaining 2 nodes.
		newLeader := cluster.waitForLeader(t, ctx, killedID)
		if newLeader.id == killedID {
			t.Fatalf("expected failover away from %s", killedID)
		}

		// Wait for at least 6 additional acknowledged writes after failover.
		beforeFailoverCount := ackedCount.Load()
		fixedPeerWaitV1(t, ctx, func() bool {
			return ackedCount.Load() >= beforeFailoverCount+6
		})

		stopWriting.Store(true)
		writerWG.Wait()
		writerErrMu.Lock()
		bgErr := writerErr
		writerErrMu.Unlock()
		if bgErr != nil {
			t.Fatalf("background writer: %v", bgErr)
		}

		// Reconnect the previously isolated leader and wait for all 3 nodes to converge.
		cluster.connectAll()
		proof, err := newLeader.provider.ReadIndex(ctx, raftcluster.ReadIndexBarrier{
			NodeID:  newLeader.id,
			GroupID: "group-a",
		})
		if err != nil {
			t.Fatalf("ReadIndex on new leader %s: %v", newLeader.id, err)
		}
		cluster.waitAppliedOn(t, ctx, proof.Index, "node-a", "node-b", "node-c")

		// Assert zero acknowledged write loss on the new leader and identical state across all 3 nodes.
		col, err := newLeader.manager.OpenCollection("items")
		if err != nil {
			t.Fatalf("OpenCollection(items): %v", err)
		}
		ackedMu.Lock()
		totalAcked := len(ackedDocs)
		for docID, wantPayload := range ackedDocs {
			got, err := col.Get([]byte(docID))
			if err != nil {
				ackedMu.Unlock()
				t.Fatalf("Get(%s) after failover: %v", docID, err)
			}
			if !bytes.Equal(got, []byte(wantPayload)) {
				ackedMu.Unlock()
				t.Fatalf("Get(%s)=%q want %q", docID, got, wantPayload)
			}
		}
		ackedMu.Unlock()
		if totalAcked < 12 {
			t.Fatalf("expected at least 12 acknowledged writes across failover, got %d", totalAcked)
		}

		wantDigest, err := newLeader.fsm.LogicalDigestV1(raftapply.LogicalDigestOptionsV1{})
		if err != nil {
			t.Fatalf("leader LogicalDigestV1: %v", err)
		}
		for _, n := range cluster.nodes {
			gotDigest, err := n.fsm.LogicalDigestV1(raftapply.LogicalDigestOptionsV1{})
			if err != nil {
				t.Fatalf("node %s LogicalDigestV1: %v", n.id, err)
			}
			if gotDigest != wantDigest {
				t.Fatalf("node %s digest=%s want %s", n.id, gotDigest.Hex(), wantDigest.Hex())
			}
		}
	})

	t.Run("FollowerIsolationCompactionAndSnapshotStreamingCatchup", func(t *testing.T) {
		if !rootpublication.StableRelativeNamespaceSupported() {
			t.Skip("Raft snapshot rejoin requires durable rename and removal namespaces")
		}
		ctx, cancel := context.WithTimeout(context.Background(), raftChaosSubtestTimeout())
		defer cancel()

		cluster := openChaosDataClusterWithConfig(t, "group-a", snapshotChaosRaftConfig)
		_, catalogVer, createIdx := cluster.ensureCollectionCreated(t, ctx, "items")
		cluster.waitAppliedOn(t, ctx, createIdx, "node-a", "node-b", "node-c")

		// The DDL leader may have changed while the three replicas caught up.
		leader := cluster.waitForLeader(t, ctx, "")
		var lagging, healthy *chaosDataNode
		for _, n := range cluster.nodes {
			if n.id == leader.id {
				continue
			}
			if lagging == nil {
				lagging = n
			} else {
				healthy = n
			}
		}
		cluster.disconnectNode(lagging.id)

		// Require a current quorum among the two survivors before the first
		// single-attempt write. Never replay a possibly committed command.
		fixedPeerWaitV1(t, ctx, func() bool {
			for _, n := range []*chaosDataNode{leader, healthy} {
				proof, err := n.provider.ReadIndex(ctx, raftcluster.ReadIndexBarrier{NodeID: n.id, GroupID: "group-a"})
				if err == nil && proof.HasQuorum && proof.Index >= createIdx {
					if n == healthy {
						leader, healthy = healthy, leader
					}
					return true
				}
			}
			return false
		})

		var lastIndex uint64
		for i := 1; i <= 8; i++ {
			docID := fmt.Sprintf("snap-doc-%02d", i)
			payload := fmt.Sprintf(`{"_id":"%s","v":%d}`, docID, i)
			entry, err := chaosInsertEntryV1("items", catalogVer, docID, payload)
			if err != nil {
				t.Fatalf("chaosInsertEntryV1(%s): %v", docID, err)
			}
			res, err := leader.submitter.SubmitCommandEntryV1(ctx, entry, raftentry.RequestMetadataV1{
				RequestID: uint64(10 + i),
				AckPolicy: iwire.AckRaftCommitted,
			})
			if err != nil {
				t.Fatalf("submit %s: %v", docID, err)
			}
			if res.HasCatalogVersion {
				catalogVer = res.CatalogVersion
			}
			lastIndex = res.CommittedEntry.Index
		}
		cluster.waitAppliedOn(t, ctx, lastIndex, leader.id, healthy.id)
		if got, ok := lagging.fsm.LastApplied(); ok && got.Index >= lastIndex {
			t.Fatalf("isolated follower %s applied %d >= %d", lagging.id, got.Index, lastIndex)
		}

		// Trigger Raft snapshot + log compaction on leader so rejoin requires snapshot streaming.
		snap, err := leader.provider.Snapshot(ctx)
		if err != nil {
			t.Fatalf("leader.provider.Snapshot: %v", err)
		}
		if !snap.LogCompacted || snap.LastIncludedIndex < lastIndex {
			t.Fatalf("expected compacted snapshot >= %d, got %+v", lastIndex, snap)
		}

		// Reconnect lagging follower and verify full snapshot streaming catch-up.
		cluster.connectAll()
		cluster.waitAppliedOn(t, ctx, lastIndex, leader.id, healthy.id, lagging.id)

		leaderDigest, err := leader.fsm.LogicalDigestV1(raftapply.LogicalDigestOptionsV1{})
		if err != nil {
			t.Fatalf("leader LogicalDigestV1: %v", err)
		}
		laggingDigest, err := lagging.fsm.LogicalDigestV1(raftapply.LogicalDigestOptionsV1{})
		if err != nil {
			t.Fatalf("lagging LogicalDigestV1: %v", err)
		}
		if laggingDigest != leaderDigest {
			t.Fatalf("lagging digest=%s want %s after snapshot streaming catch-up", laggingDigest.Hex(), leaderDigest.Hex())
		}

		proof, err := leader.provider.ReadIndex(ctx, raftcluster.ReadIndexBarrier{NodeID: leader.id, GroupID: "group-a"})
		if err != nil || !proof.HasQuorum || proof.Index < lastIndex {
			t.Fatalf("post-snapshot ReadIndex proof=%+v err=%v", proof, err)
		}
	})

	t.Run("CatalogMetaBackupAndDataGroupPITRRestore", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), raftChaosSubtestTimeout())
		defer cancel()

		// 1. Source 3-node catalog-meta Raft cluster -> publish catalog -> export backup.
		srcAuth, srcProviders := openChaosThreeNodeMetaCluster(t)
		_ = waitForCatalogLeaderReady(t, ctx, srcProviders)
		catalog := raftplacement.CatalogV1{
			Groups: []raftplacement.GroupV1{
				{ID: "group-a", Members: []raftcluster.NodeID{"node-a", "node-b", "node-c"}, LeaderHint: "node-a"},
			},
			Placements: []raftplacement.CollectionPlacementV1{
				{
					Collection: raftplacement.CollectionRefV1{Database: "default", Catalog: "default", Collection: "items"},
					Mode:       raftplacement.PlacementModeCollectionV1,
					GroupID:    "group-a",
				},
			},
		}
		record, err := raftplacement.NewCatalogMetaRecordV1(1, catalog)
		if err != nil {
			t.Fatalf("NewCatalogMetaRecordV1: %v", err)
		}
		cmd, err := raftplacement.EncodeCatalogMetaCommandV1(raftplacement.CatalogMetaCommandV1{
			Format:        raftplacement.CatalogMetaFormatV1,
			ExpectedEpoch: 0,
			Record:        record,
		})
		if err != nil {
			t.Fatalf("EncodeCatalogMetaCommandV1: %v", err)
		}
		srcLeaderIdx := submitCatalogMetaWithRetry(t, ctx, srcAuth, srcProviders, cmd, 1)
		srcProof, err := srcAuth[srcLeaderIdx].CurrentCatalogProof(ctx)
		if err != nil {
			t.Fatalf("src CurrentCatalogProof: %v", err)
		}
		metaArchive, _ := exportCatalogMetaBackupWithRetry(t, ctx, srcProviders)

		// 2. Restore catalog-meta backup into a fresh 3-node target cluster.
		dstAuth, dstProviders := openChaosThreeNodeMetaCluster(t)
		restoreCatalogMetaBackupWithRetry(t, ctx, dstAuth, dstProviders, metaArchive, srcProof)
		fixedPeerWaitV1(t, ctx, func() bool {
			for _, a := range dstAuth {
				p, err := a.CurrentCatalogProof(ctx)
				if err != nil || p.Epoch != srcProof.Epoch || p.Digest != srcProof.Digest {
					return false
				}
			}
			return true
		})

		// 3. Data-group Command WAL DB -> write LSN 1..5 -> PITR export -> restore to LSN 2 and latest.
		dataDir := t.TempDir()
		cfg, _, err := backenddb.LoadFormatConfig(dataDir)
		if err != nil {
			t.Fatalf("LoadFormatConfig: %v", err)
		}
		cfg.RequiredFeatures = append(cfg.RequiredFeatures, backenddb.RequiredFeatureCommandWALV1)
		if err := backenddb.SaveFormatConfig(dataDir, cfg); err != nil {
			t.Fatalf("SaveFormatConfig: %v", err)
		}
		srcDB, err := backenddb.Open(backenddb.Options{Dir: dataDir, DisableBackgroundPrune: true})
		if err != nil {
			t.Fatalf("Open source data DB: %v", err)
		}
		defer func() { _ = srcDB.Close() }()

		for lsn := 1; lsn <= 5; lsn++ {
			b := srcDB.NewBatch()
			if err := b.Set([]byte(fmt.Sprintf("item-%d", lsn)), []byte(fmt.Sprintf("val-%d", lsn))); err != nil {
				t.Fatalf("Set item-%d: %v", lsn, err)
			}
			if err := b.WriteSync(); err != nil {
				t.Fatalf("WriteSync lsn %d: %v", lsn, err)
			}
			_ = b.Close()
		}

		pitrArchive := filepath.Join(t.TempDir(), "pitr-archive")
		manifest, err := backenddb.ExportPITRBackup(srcDB, pitrArchive)
		if err != nil {
			t.Fatalf("ExportPITRBackup: %v", err)
		}
		if manifest.MaxLSN != 5 {
			t.Fatalf("manifest.MaxLSN=%d want 5", manifest.MaxLSN)
		}

		// Restore to exact historical LSN 2.
		restoreLSN2 := filepath.Join(t.TempDir(), "restore-lsn-2")
		res2, err := backenddb.RestorePITRBackup(pitrArchive, restoreLSN2, backenddb.PITRRestoreOptions{TargetLSN: 2})
		if err != nil {
			t.Fatalf("RestorePITRBackup(LSN=2): %v", err)
		}
		if res2.RestoredLSN != 2 {
			t.Fatalf("RestoredLSN=%d want 2", res2.RestoredLSN)
		}
		for _, pass := range []string{"open", "reopen"} {
			db2, err := backenddb.Open(backenddb.Options{Dir: restoreLSN2, DisableBackgroundPrune: true})
			if err != nil {
				t.Fatalf("%s restoreLSN2: %v", pass, err)
			}
			if got := db2.State().AppliedCommandLSN; got != 2 {
				_ = db2.Close()
				t.Fatalf("%s AppliedCommandLSN=%d want 2", pass, got)
			}
			for lsn := 1; lsn <= 5; lsn++ {
				got, err := db2.Get([]byte(fmt.Sprintf("item-%d", lsn)))
				if err != nil {
					_ = db2.Close()
					t.Fatalf("%s Get(item-%d): %v", pass, lsn, err)
				}
				if lsn <= 2 && string(got) != fmt.Sprintf("val-%d", lsn) {
					_ = db2.Close()
					t.Fatalf("%s Get(item-%d)=%q want val-%d", pass, lsn, got, lsn)
				}
				if lsn > 2 && got != nil {
					_ = db2.Close()
					t.Fatalf("%s Get(item-%d)=%q want absent", pass, lsn, got)
				}
			}
			if err := db2.Close(); err != nil {
				t.Fatalf("%s Close restoreLSN2: %v", pass, err)
			}
		}

		// Restore to latest LSN (5) and verify clean close/reopen.
		restoreLatest := filepath.Join(t.TempDir(), "restore-latest")
		resLatest, err := backenddb.RestorePITRBackup(pitrArchive, restoreLatest, backenddb.PITRRestoreOptions{TargetLSN: 0})
		if !rootpublication.StableNamespaceCreationSupported() {
			if !errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) {
				t.Fatalf("RestorePITRBackup(latest) on unsupported namespace: err=%v want ErrNamespacePersistenceUnsupported", err)
			}
			if _, statErr := os.Stat(restoreLatest); !os.IsNotExist(statErr) {
				t.Fatalf("partial target state left behind on unsupported namespace: %v", statErr)
			}
			return
		}
		if err != nil {
			t.Fatalf("RestorePITRBackup(latest): %v", err)
		}
		if resLatest.RestoredLSN != 5 {
			t.Fatalf("RestoredLSN=%d want 5", resLatest.RestoredLSN)
		}
		dbLatest, err := backenddb.Open(backenddb.Options{Dir: restoreLatest, DisableBackgroundPrune: true})
		if err != nil {
			t.Fatalf("Open restoreLatest: %v", err)
		}
		if got := dbLatest.State().AppliedCommandLSN; got != 5 {
			_ = dbLatest.Close()
			t.Fatalf("restoreLatest AppliedCommandLSN=%d want 5", got)
		}
		for lsn := 1; lsn <= 5; lsn++ {
			got, err := dbLatest.Get([]byte(fmt.Sprintf("item-%d", lsn)))
			if err != nil || string(got) != fmt.Sprintf("val-%d", lsn) {
				_ = dbLatest.Close()
				t.Fatalf("restoreLatest Get(item-%d)=%q err=%v", lsn, got, err)
			}
		}
		if err := dbLatest.Close(); err != nil {
			t.Fatalf("Close restoreLatest: %v", err)
		}
	})
}

func TestChaosRaftConfigProvidesSchedulingHeadroom(t *testing.T) {
	cfg := chaosRaftConfig("node-a", 2)
	if cfg.HeartbeatTimeout < time.Second || cfg.ElectionTimeout < time.Second || cfg.LeaderLeaseTimeout < 500*time.Millisecond {
		t.Fatalf("chaosRaftConfig timeouts too tight for durable boltdb fsyncs: heartbeat=%s election=%s lease=%s",
			cfg.HeartbeatTimeout, cfg.ElectionTimeout, cfg.LeaderLeaseTimeout)
	}
	if cfg.TrailingLogs != 2 {
		t.Fatalf("TrailingLogs=%d want 2", cfg.TrailingLogs)
	}
}

func TestSnapshotChaosRaftConfig(t *testing.T) {
	cfg := snapshotChaosRaftConfig("node-a", 2)
	if err := hraft.ValidateConfig(cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.LeaderLeaseTimeout < 1500*time.Millisecond || cfg.HeartbeatTimeout < 2*time.Second || cfg.ElectionTimeout < 2*time.Second || cfg.TrailingLogs != 2 || cfg.CommitTimeout != 10*time.Millisecond {
		t.Fatalf("unexpected snapshot coordination or compaction settings: %+v", cfg)
	}
}
