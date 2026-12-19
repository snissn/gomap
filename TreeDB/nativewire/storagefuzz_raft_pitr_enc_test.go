package nativewire

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/crc"
	"github.com/snissn/gomap/TreeDB/internal/crypto"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	"github.com/snissn/gomap/TreeDB/internal/raftapply"
	"github.com/snissn/gomap/TreeDB/internal/raftcluster"
	"github.com/snissn/gomap/TreeDB/internal/raftentry"
	"github.com/snissn/gomap/TreeDB/internal/raftfsm"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

const sfRaftEncCollection = "items"

func sfRaftEncStressEnabled() bool {
	return os.Getenv("TREEDB_STORAGEFUZZ_STRESS") == "1"
}

func sfRaftEncKeyRing(t testing.TB, keyID uint32, fill byte) *crypto.StaticKeyRing {
	t.Helper()
	var key [crypto.AES256KeySize]byte
	for i := range key {
		key[i] = fill ^ byte(i*7+3)
	}
	ring, err := crypto.NewStaticKeyRing(keyID, map[uint32][]byte{keyID: key[:]})
	if err != nil {
		t.Fatalf("NewStaticKeyRing(%d): %v", keyID, err)
	}
	return ring
}

func sfRaftEncCloneModel(src map[string]string) map[string]string {
	dst := make(map[string]string, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func sfRaftEncSecretPayload(docID string, rev uint64, needle string) string {
	// Repeat the needle so the document exceeds PointerThreshold=1 and is large
	// enough to be unmistakable in value_vlog and Command WAL if encryption were
	// ever bypassed (ValueLogCompressionOff is enabled on test nodes).
	var b strings.Builder
	b.Grow(320)
	b.WriteString(`{"_id":"`)
	b.WriteString(docID)
	b.WriteString(`","rev":`)
	b.WriteString(fmt.Sprintf("%d", rev))
	b.WriteString(`,"secret":"`)
	for i := 0; i < 8; i++ {
		if i > 0 {
			b.WriteByte('|')
		}
		b.WriteString(needle)
	}
	b.WriteString(`"}`)
	return b.String()
}

func sfRaftEncBuildMutationEntry(cmdID iwire.CommandID, collection string, catalogVersion uint64, idemKey, docID, payload string) ([]byte, error) {
	sections := []iwire.Section{
		{ID: iwire.SectionCommandHeader, Bytes: iwire.AppendCommandHeader(nil, iwire.CommandHeader{ID: cmdID, Version: 1})},
		collectionNameRef(collection),
		{ID: iwire.SectionIdempotencyKey, Bytes: []byte(idemKey)},
		{ID: iwire.SectionExpectedCatalogVersion, Bytes: binary.AppendUvarint(nil, catalogVersion)},
		{ID: iwire.SectionDocumentIDs, Bytes: iwire.AppendByteVector(nil, []byte(docID))},
	}
	switch cmdID {
	case iwire.CommandInsertBatch:
		sections = append(sections,
			iwire.Section{ID: iwire.SectionDocumentFormat, Bytes: binary.AppendUvarint(nil, uint64(iwire.DocumentFormatJSON))},
			iwire.Section{ID: iwire.SectionDocuments, Bytes: iwire.AppendByteVector(nil, []byte(payload))},
		)
	case iwire.CommandReplaceBatch:
		sections = append(sections,
			iwire.Section{ID: iwire.SectionDocumentFormat, Bytes: binary.AppendUvarint(nil, uint64(iwire.DocumentFormatJSON))},
			iwire.Section{ID: iwire.SectionDocuments, Bytes: iwire.AppendByteVector(nil, []byte(payload))},
			iwire.Section{ID: iwire.SectionReplacementMode, Bytes: []byte{1}},
		)
	case iwire.CommandDeleteBatch:
		// No document payload or format needed for delete.
	default:
		return nil, fmt.Errorf("unsupported command ID %v", cmdID)
	}
	validated, err := iwire.MustV1Registry().ValidateRequestSections(sections)
	if err != nil {
		return nil, fmt.Errorf("ValidateRequestSections(%v %s): %w", cmdID, docID, err)
	}
	entry, err := iwire.AppendDeterministicEntry(nil, validated)
	if err != nil {
		return nil, fmt.Errorf("AppendDeterministicEntry(%v %s): %w", cmdID, docID, err)
	}
	return entry, nil
}

type sfRaftEncNode struct {
	id        raftcluster.NodeID
	dir       string
	db        *backenddb.DB
	fsm       *raftfsm.FSM
	provider  *raftcluster.HashicorpRaftProvider
	submitter *raftcluster.SingleGroupSubmitter
}

type sfRaftEncCluster struct {
	groupID    raftcluster.GroupID
	ring       crypto.KeyRing
	nodes      []*sfRaftEncNode
	byID       map[raftcluster.NodeID]*sfRaftEncNode
	transports map[raftcluster.NodeID]*hraft.InmemTransport
	addrs      map[raftcluster.NodeID]hraft.ServerAddress
	netMu      sync.Mutex
	reqSeq     atomic.Uint64
}

func openSFRaftEncCluster(t *testing.T, groupID raftcluster.GroupID, ring crypto.KeyRing, trailingLogs uint64) *sfRaftEncCluster {
	t.Helper()
	nodeIDs := []raftcluster.NodeID{"node-a", "node-b", "node-c"}
	c := &sfRaftEncCluster{
		groupID:    groupID,
		ring:       ring,
		byID:       make(map[raftcluster.NodeID]*sfRaftEncNode, len(nodeIDs)),
		transports: make(map[raftcluster.NodeID]*hraft.InmemTransport, len(nodeIDs)),
		addrs:      make(map[raftcluster.NodeID]hraft.ServerAddress, len(nodeIDs)),
	}
	peers := make([]raftcluster.Peer, 0, len(nodeIDs))
	for _, id := range nodeIDs {
		addr, tr := hraft.NewInmemTransport(hraft.ServerAddress(id))
		trClose := tr
		t.Cleanup(func() { _ = trClose.Close() })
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
			EncryptionKeyRing:            ring,
			ValueLog: backenddb.ValueLogOptions{
				PointerThreshold: 1,
				Compression:      backenddb.ValueLogCompressionOff,
			},
		}
		database, err := backenddb.Open(dbOpts)
		if err != nil {
			t.Fatalf("Open encrypted db %s: %v", id, err)
		}
		dbClose := database
		t.Cleanup(func() { _ = dbClose.Close() })

		cfg := raftcluster.Config{
			Dir:     nodeDir,
			NodeID:  id,
			GroupID: groupID,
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
			t.Fatalf("raftfsm.Open %s: %v", id, err)
		}
		fsmClose := fsm
		t.Cleanup(func() { _ = fsmClose.Close() })

		raftCfg := chaosRaftConfig(id, trailingLogs)
		provider, err := raftcluster.OpenHashicorpRaftProvider(raftcluster.HashicorpRaftProviderOptions{
			Cluster:      cfg,
			Applier:      fsm,
			Transport:    c.transports[id],
			RaftConfig:   raftCfg,
			Bootstrap:    i == 0,
			ApplyTimeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("OpenHashicorpRaftProvider %s: %v", id, err)
		}
		providerClose := provider
		t.Cleanup(func() { _ = providerClose.Close() })

		sub, err := raftcluster.NewSingleGroupSubmitter(raftcluster.SingleGroupSubmitterOptions{
			Cluster:                cfg,
			AdmissionProvider:      provider,
			CommitSource:           provider,
			Preflight:              fsm,
			Applier:                fsm,
			CatalogVersionProvider: fsm,
		})
		if err != nil {
			t.Fatalf("NewSingleGroupSubmitter %s: %v", id, err)
		}
		node := &sfRaftEncNode{
			id:        id,
			dir:       nodeDir,
			db:        database,
			fsm:       fsm,
			provider:  provider,
			submitter: sub,
		}
		c.nodes = append(c.nodes, node)
		c.byID[id] = node
	}
	return c
}

func (c *sfRaftEncCluster) connectAll() {
	c.netMu.Lock()
	defer c.netMu.Unlock()
	for idA, trA := range c.transports {
		for idB, trB := range c.transports {
			if idA == idB {
				continue
			}
			trA.Connect(c.addrs[idB], trB)
		}
	}
}

func (c *sfRaftEncCluster) disconnectNode(target raftcluster.NodeID) {
	c.netMu.Lock()
	defer c.netMu.Unlock()
	c.transports[target].DisconnectAll()
	for id, tr := range c.transports {
		if id != target {
			tr.Disconnect(c.addrs[target])
		}
	}
}

func (c *sfRaftEncCluster) waitForLeader(t testing.TB, ctx context.Context, exclude raftcluster.NodeID) *sfRaftEncNode {
	t.Helper()
	var leader *sfRaftEncNode
	fixedPeerWaitV1(t, ctx, func() bool {
		for _, n := range c.nodes {
			if n.id == exclude || n.provider == nil {
				continue
			}
			status, err := n.provider.ClusterAdmissionStatus(ctx)
			if err == nil && status.Leader && !status.Unavailable {
				leader = n
				return true
			}
		}
		return false
	})
	return leader
}

func (c *sfRaftEncCluster) waitForRoutedLeaderReady(t testing.TB, ctx context.Context, exclude raftcluster.NodeID) *sfRaftEncNode {
	t.Helper()
	var leader *sfRaftEncNode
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
			for _, peer := range c.nodes {
				if peer.id == n.id || peer.id == exclude || peer.provider == nil {
					continue
				}
				pst, perr := peer.provider.ClusterAdmissionStatus(ctx)
				if perr == nil && !pst.Leader && pst.LeaderHint == n.id {
					leader = n
					return true
				}
			}
		}
		return false
	})
	return leader
}

func (c *sfRaftEncCluster) waitAppliedOn(t testing.TB, ctx context.Context, wantIndex uint64, ids ...raftcluster.NodeID) {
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

func (c *sfRaftEncCluster) currentCollectionAndDB(ctx context.Context, n *sfRaftEncNode, collection string, minIdx uint64) (*collections.Collection, *backenddb.DB, error) {
	return n.fsm.OpenCollectionForRaftSourceFromCurrentDBV1(ctx, raftcluster.AppliedIndexReadBarrier{
		NodeID:          n.id,
		GroupID:         c.groupID,
		MinAppliedIndex: minIdx,
	}, collection)
}

func (c *sfRaftEncCluster) ensureCollectionCreated(t *testing.T, ctx context.Context, collection string) (*sfRaftEncNode, uint64) {
	t.Helper()
	const maxAttempts = 16
	var lastErr error
	for attempt := 0; attempt < maxAttempts && ctx.Err() == nil; attempt++ {
		leader := c.waitForRoutedLeaderReady(t, ctx, "")
		if _, _, openErr := c.currentCollectionAndDB(ctx, leader, collection, 0); openErr == nil {
			var appliedIdx uint64
			if got, ok := leader.fsm.LastApplied(); ok {
				appliedIdx = got.Index
			}
			return leader, appliedIdx
		}
		curVer, ok, err := leader.fsm.CurrentCatalogVersion(ctx)
		if err != nil || !ok {
			lastErr = fmt.Errorf("CurrentCatalogVersion: ver=%d ok=%v err=%v", curVer, ok, err)
			time.Sleep(25 * time.Millisecond)
			continue
		}
		createEntry := fixedPeerCreateEntryV1(t, collection, curVer)
		reqID := c.reqSeq.Add(1)
		attemptCtx, attemptCancel := context.WithTimeout(ctx, 3*time.Second)
		res, err := leader.submitter.SubmitCommandEntryV1(attemptCtx, createEntry, raftentry.RequestMetadataV1{
			RequestID: reqID,
			AckPolicy: iwire.AckRaftCommitted,
		})
		attemptCancel()
		if err == nil {
			return leader, res.CommittedEntry.Index
		}
		lastErr = err
		if _, _, openErr := c.currentCollectionAndDB(ctx, leader, collection, 0); openErr == nil {
			var appliedIdx uint64
			if got, ok := leader.fsm.LastApplied(); ok {
				appliedIdx = got.Index
			}
			return leader, appliedIdx
		}
		if !isTransientRaftLeaderErr(err) && !errors.Is(err, raftcluster.ErrCatalogVersionMismatch) {
			t.Fatalf("create_collection(%s): %v", collection, err)
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("create_collection(%s) exhausted retries: %v", collection, lastErr)
	return nil, 0
}

func (c *sfRaftEncCluster) submitOp(t *testing.T, ctx context.Context, exclude raftcluster.NodeID, cmdID iwire.CommandID, collection, idemKey, docID, payload string) (*sfRaftEncNode, uint64) {
	t.Helper()
	const maxAttempts = 16
	var lastErr error
	for attempt := 0; attempt < maxAttempts && ctx.Err() == nil; attempt++ {
		leader := c.waitForRoutedLeaderReady(t, ctx, exclude)
		curVer, ok, err := leader.fsm.CurrentCatalogVersion(ctx)
		if err != nil || !ok {
			lastErr = fmt.Errorf("CurrentCatalogVersion: ver=%d ok=%v err=%v", curVer, ok, err)
			time.Sleep(20 * time.Millisecond)
			continue
		}
		entry, err := sfRaftEncBuildMutationEntry(cmdID, collection, curVer, idemKey, docID, payload)
		if err != nil {
			t.Fatalf("build mutation entry: %v", err)
		}
		reqID := c.reqSeq.Add(1)
		attemptCtx, attemptCancel := context.WithTimeout(ctx, 3*time.Second)
		res, err := leader.submitter.SubmitCommandEntryV1(attemptCtx, entry, raftentry.RequestMetadataV1{
			RequestID: reqID,
			AckPolicy: iwire.AckRaftCommitted,
		})
		attemptCancel()
		if err == nil {
			return leader, res.CommittedEntry.Index
		}
		lastErr = err
		if !isTransientRaftLeaderErr(err) && !errors.Is(err, raftcluster.ErrCatalogVersionMismatch) {
			t.Fatalf("submitOp(%v %s): %v", cmdID, docID, err)
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("submitOp(%v %s) exhausted retries: %v", cmdID, docID, lastErr)
	return nil, 0
}

func (c *sfRaftEncCluster) currentLeaderLSN(t *testing.T, ctx context.Context, leader *sfRaftEncNode, collection string, minIdx uint64) (uint64, *backenddb.DB) {
	t.Helper()
	c.waitAppliedOn(t, ctx, minIdx, leader.id)
	_, curDB, err := c.currentCollectionAndDB(ctx, leader, collection, minIdx)
	if err != nil {
		t.Fatalf("currentCollectionAndDB(%s): %v", leader.id, err)
	}
	st := curDB.State()
	if st == nil || st.AppliedCommandLSN == 0 {
		t.Fatalf("leader %s AppliedCommandLSN=%v want > 0", leader.id, st)
	}
	return st.AppliedCommandLSN, curDB
}

func sfRaftEncVerifyCollectionParity(t testing.TB, label string, col *collections.Collection, want map[string]string) {
	t.Helper()
	maxDocs := len(want) + 1024
	docs, truncated, err := col.ScanDocuments(maxDocs)
	if err != nil {
		t.Fatalf("%s: ScanDocuments: %v", label, err)
	}
	if truncated {
		t.Fatalf("%s: ScanDocuments unexpectedly truncated", label)
	}
	if len(docs) != len(want) {
		t.Fatalf("%s: doc count=%d want %d", label, len(docs), len(want))
	}
	seen := make(map[string]struct{}, len(docs))
	for _, rec := range docs {
		id := string(rec.ID)
		wantVal, ok := want[id]
		if !ok {
			t.Fatalf("%s: unexpected ghost doc %q present", label, id)
		}
		if string(rec.Document) != wantVal {
			t.Fatalf("%s: ScanDocuments doc %q mismatch: got %q want %q", label, id, string(rec.Document), wantVal)
		}
		seen[id] = struct{}{}
	}
	for id, wantVal := range want {
		if _, ok := seen[id]; !ok {
			t.Fatalf("%s: expected doc %q missing from ScanDocuments", label, id)
		}
		got, err := col.Get([]byte(id))
		if err != nil {
			t.Fatalf("%s: Get(%q): %v", label, id, err)
		}
		if string(got) != wantVal {
			t.Fatalf("%s: Get(%q)=%q want %q", label, id, string(got), wantVal)
		}
	}
}

func (c *sfRaftEncCluster) verifyAllNodesParity(t *testing.T, ctx context.Context, collection string, minIdx uint64, want map[string]string) {
	t.Helper()
	c.waitAppliedOn(t, ctx, minIdx, "node-a", "node-b", "node-c")
	var wantDigest raftapply.LogicalDigestV1
	for i, n := range c.nodes {
		gotDigest, err := n.fsm.LogicalDigestV1(raftapply.LogicalDigestOptionsV1{})
		if err != nil {
			t.Fatalf("node %s LogicalDigestV1: %v", n.id, err)
		}
		if i == 0 {
			wantDigest = gotDigest
		} else if gotDigest != wantDigest {
			t.Fatalf("node %s digest=%s want %s", n.id, gotDigest.Hex(), wantDigest.Hex())
		}
		col, _, err := c.currentCollectionAndDB(ctx, n, collection, minIdx)
		if err != nil {
			t.Fatalf("node %s currentCollectionAndDB: %v", n.id, err)
		}
		sfRaftEncVerifyCollectionParity(t, fmt.Sprintf("node-%s", n.id), col, want)
	}
}

// sfRaftEncCheckNoPlaintext verifies that TreeDB's encrypted storage frame
// directories (wal/, value_vlog/, leaf_vlog/) contain zero plaintext occurrences
// of any secret needle. Note: Options.EncryptionKeyRing encrypts TreeDB storage
// frames (Command WAL, value_vlog, leaf_vlog); HashiCorp Raft's separate
// raft-log.bolt is outside TreeDB's Options.EncryptionKeyRing boundary.
func sfRaftEncCheckNoPlaintext(label, rootDir string, needles [][]byte, requireWAL, requireVLog bool) error {
	dirs := []struct {
		name     string
		path     string
		required bool
	}{
		{name: "wal", path: backenddb.WALDirPath(rootDir), required: requireWAL},
		{name: "value_vlog", path: backenddb.ValueLogDirPath(rootDir), required: requireVLog},
		{name: "leaf_vlog", path: filepath.Join(rootDir, "leaf_vlog"), required: false},
	}
	for _, d := range dirs {
		entries, err := os.ReadDir(d.path)
		if err != nil {
			if os.IsNotExist(err) && !d.required {
				continue
			}
			return fmt.Errorf("%s: ReadDir(%s): %w", label, d.path, err)
		}
		nonEmpty := 0
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			// The live ownership lock contains no frames and Windows
			// prevents a second handle from reading its locked bytes.
			if d.name == "wal" && entry.Name() == "command-wal-journal-owner.lock" {
				continue
			}
			p := filepath.Join(d.path, entry.Name())
			raw, err := os.ReadFile(p)
			if err != nil {
				return fmt.Errorf("%s: ReadFile(%s): %w", label, p, err)
			}
			if len(raw) == 0 {
				continue
			}
			nonEmpty++
			for _, needle := range needles {
				if len(needle) > 0 && bytes.Contains(raw, needle) {
					return fmt.Errorf("%s: plaintext needle %q leaked in %s/%s", label, string(needle), d.name, entry.Name())
				}
			}
		}
		if d.required && nonEmpty == 0 {
			return fmt.Errorf("%s: expected at least one non-empty encrypted file in %s", label, d.path)
		}
	}
	return nil
}

func sfRaftEncVerifyNoPlaintext(t testing.TB, label, rootDir string, needles [][]byte, requireWAL, requireVLog bool) {
	t.Helper()
	if err := sfRaftEncCheckNoPlaintext(label, rootDir, needles, requireWAL, requireVLog); err != nil {
		t.Fatal(err)
	}
}

func sfRaftEncCopyDir(t testing.TB, src, dst string) {
	t.Helper()
	err := filepath.Walk(src, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o600)
	})
	if err != nil {
		t.Fatalf("copyDir(%s -> %s): %v", src, dst, err)
	}
}

func sfRaftEncVerifyRestoredDB(t testing.TB, label, restoreDir, collection string, ring crypto.KeyRing, wantLSN uint64, wantModel map[string]string, needles [][]byte) {
	t.Helper()
	for _, pass := range []string{"open", "reopen"} {
		func() {
			db, err := backenddb.Open(backenddb.Options{
				Dir:                    restoreDir,
				DisableBackgroundPrune: true,
				EncryptionKeyRing:      ring,
			})
			if err != nil {
				t.Fatalf("%s (%s): Open restored encrypted DB: %v", label, pass, err)
			}
			closed := false
			defer func() {
				if !closed {
					_ = db.Close()
				}
			}()
			if got := db.State().AppliedCommandLSN; got != wantLSN {
				t.Fatalf("%s (%s): AppliedCommandLSN=%d want %d", label, pass, got, wantLSN)
			}
			mgr := collections.NewCollectionManager(db)
			col, err := mgr.OpenCollection(collection)
			if err != nil {
				t.Fatalf("%s (%s): OpenCollection(%s): %v", label, pass, collection, err)
			}
			sfRaftEncVerifyCollectionParity(t, fmt.Sprintf("%s-%s", label, pass), col, wantModel)
			closed = true
			if err := db.Close(); err != nil {
				t.Fatalf("%s (%s): Close restored DB: %v", label, pass, err)
			}
		}()
	}

	// Verify restored DB storage frames on disk contain zero plaintext.
	sfRaftEncVerifyNoPlaintext(t, label+"-restored-storage", restoreDir, needles, false, len(wantModel) > 0)

	// Fail-closed check: opening the restored encrypted DB without EncryptionKeyRing
	// must fail either on Open or on reading encrypted values from value_vlog.
	if len(wantModel) > 0 {
		noKeyDB, err := backenddb.Open(backenddb.Options{
			Dir:                    restoreDir,
			ReadOnly:               true,
			DisableBackgroundPrune: true,
		})
		if err != nil {
			if !errors.Is(err, crypto.ErrMissingKeyRing) {
				t.Fatalf("%s: Open(no-key) err=%v want ErrMissingKeyRing", label, err)
			}
			return
		}
		defer func() { _ = noKeyDB.Close() }()
		mgr := collections.NewCollectionManager(noKeyDB)
		col, openColErr := mgr.OpenCollection(collection)
		if openColErr != nil {
			if !errors.Is(openColErr, crypto.ErrMissingKeyRing) {
				t.Fatalf("%s: OpenCollection(no-key) err=%v want ErrMissingKeyRing", label, openColErr)
			}
			return
		}
		var sampleID string
		for id := range wantModel {
			sampleID = id
			break
		}
		_, getErr := col.Get([]byte(sampleID))
		if !errors.Is(getErr, crypto.ErrMissingKeyRing) {
			t.Fatalf("%s: Get(%q) without keyring err=%v want ErrMissingKeyRing", label, sampleID, getErr)
		}
	}
}

func sfRaftEncTamperFirstEncryptedWALFrame(t *testing.T, archiveDir string, recomputeCRC bool) string {
	t.Helper()
	corruptArchive := filepath.Join(t.TempDir(), fmt.Sprintf("corrupt-wal-crc-%v", recomputeCRC))
	sfRaftEncCopyDir(t, archiveDir, corruptArchive)
	manifestPath := filepath.Join(corruptArchive, "pitr_manifest.json")
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("ReadFile(pitr_manifest.json): %v", err)
	}
	var m backenddb.PITRManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("Unmarshal(pitr_manifest.json): %v", err)
	}
	const (
		segFlagCompressed uint32 = 1 << 31
		segFlagEncrypted  uint32 = 1 << 30
		segLenMask        uint32 = ^(segFlagCompressed | segFlagEncrypted)
	)
	tampered := false
	for i := range m.Files {
		if m.Files[i].Kind != "wal" || !strings.HasPrefix(m.Files[i].RelPath, "wal/") {
			continue
		}
		walPath := filepath.Join(corruptArchive, filepath.FromSlash(m.Files[i].RelPath))
		walBytes, err := os.ReadFile(walPath)
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", walPath, err)
		}
		if len(walBytes) < 8+crypto.FrameOverhead+1 {
			continue
		}
		lengthField := binary.LittleEndian.Uint32(walBytes[0:4])
		if lengthField&segFlagEncrypted == 0 {
			continue
		}
		payloadLen := int(lengthField & segLenMask)
		if payloadLen <= crypto.FrameOverhead || 8+payloadLen > len(walBytes) {
			continue
		}
		payload := walBytes[8 : 8+payloadLen]
		// Flip a byte in the AEAD ciphertext/tag.
		payload[len(payload)-1] ^= 0xa5
		if recomputeCRC {
			// Recompute the outer commitlog CRC32 so the reader reaches AEAD
			// authentication and must fail specifically with crypto.ErrAuthFailed.
			binary.LittleEndian.PutUint32(walBytes[4:8], crc.Checksum(payload))
		}
		if err := os.WriteFile(walPath, walBytes, 0o600); err != nil {
			t.Fatalf("WriteFile(%s): %v", walPath, err)
		}
		sum := sha256.Sum256(walBytes)
		m.Files[i].SHA256 = hex.EncodeToString(sum[:])
		m.Files[i].SizeBytes = int64(len(walBytes))
		tampered = true
		break
	}
	if !tampered {
		t.Fatalf("no encrypted wal frame found in PITR archive %s", archiveDir)
	}
	updated, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		t.Fatalf("MarshalIndent(pitr_manifest.json): %v", err)
	}
	if err := os.WriteFile(manifestPath, updated, 0o600); err != nil {
		t.Fatalf("WriteFile(pitr_manifest.json): %v", err)
	}
	return corruptArchive
}

func sfRaftEncVerifyPITRFailClosed(t *testing.T, label, archiveDir string, targetLSN uint64, validRing, wrongIDRing, wrongBytesRing crypto.KeyRing) {
	t.Helper()

	t.Run(label+"/missing_keyring", func(t *testing.T) {
		target := filepath.Join(t.TempDir(), "restore-nil-ring")
		_, err := backenddb.RestorePITRBackup(archiveDir, target, backenddb.PITRRestoreOptions{
			TargetLSN: targetLSN,
		})
		if !errors.Is(err, backenddb.ErrPITRCorruptWAL) || !errors.Is(err, crypto.ErrMissingKeyRing) {
			t.Fatalf("nil-keyring restore err=%v want ErrPITRCorruptWAL + crypto.ErrMissingKeyRing", err)
		}
		if _, statErr := os.Stat(target); !os.IsNotExist(statErr) {
			t.Fatalf("partial target state left behind on nil-keyring failure: %v", statErr)
		}
	})

	t.Run(label+"/wrong_key_id", func(t *testing.T) {
		target := filepath.Join(t.TempDir(), "restore-wrong-id")
		_, err := backenddb.RestorePITRBackup(archiveDir, target, backenddb.PITRRestoreOptions{
			TargetLSN:         targetLSN,
			EncryptionKeyRing: wrongIDRing,
		})
		if !errors.Is(err, backenddb.ErrPITRCorruptWAL) || !errors.Is(err, crypto.ErrKeyNotFound) {
			t.Fatalf("wrong-key-id restore err=%v want ErrPITRCorruptWAL + crypto.ErrKeyNotFound", err)
		}
		if _, statErr := os.Stat(target); !os.IsNotExist(statErr) {
			t.Fatalf("partial target state left behind on wrong-key-id failure: %v", statErr)
		}
	})

	t.Run(label+"/wrong_key_bytes_same_id", func(t *testing.T) {
		target := filepath.Join(t.TempDir(), "restore-wrong-bytes")
		_, err := backenddb.RestorePITRBackup(archiveDir, target, backenddb.PITRRestoreOptions{
			TargetLSN:         targetLSN,
			EncryptionKeyRing: wrongBytesRing,
		})
		if !errors.Is(err, backenddb.ErrPITRCorruptWAL) || !errors.Is(err, crypto.ErrAuthFailed) {
			t.Fatalf("wrong-key-bytes restore err=%v want ErrPITRCorruptWAL + crypto.ErrAuthFailed", err)
		}
		if _, statErr := os.Stat(target); !os.IsNotExist(statErr) {
			t.Fatalf("partial target state left behind on wrong-key-bytes failure: %v", statErr)
		}
	})

	t.Run(label+"/tampered_index_checksum", func(t *testing.T) {
		corruptArchive := filepath.Join(t.TempDir(), "corrupt-index")
		sfRaftEncCopyDir(t, archiveDir, corruptArchive)
		indexPath := filepath.Join(corruptArchive, "index.db")
		data, err := os.ReadFile(indexPath)
		if err != nil {
			t.Fatalf("ReadFile(index.db): %v", err)
		}
		if len(data) == 0 {
			t.Fatalf("index.db is empty")
		}
		data[0] ^= 0xff
		if err := os.WriteFile(indexPath, data, 0o600); err != nil {
			t.Fatalf("WriteFile(index.db): %v", err)
		}
		target := filepath.Join(t.TempDir(), "restore-corrupt-index")
		_, err = backenddb.RestorePITRBackup(corruptArchive, target, backenddb.PITRRestoreOptions{
			TargetLSN:         targetLSN,
			EncryptionKeyRing: validRing,
		})
		if !errors.Is(err, backenddb.ErrPITRChecksumMismatch) {
			t.Fatalf("tampered index restore err=%v want ErrPITRChecksumMismatch", err)
		}
		if _, statErr := os.Stat(target); !os.IsNotExist(statErr) {
			t.Fatalf("partial target state left behind on checksum failure: %v", statErr)
		}
	})

	t.Run(label+"/tampered_encrypted_wal_crc", func(t *testing.T) {
		corruptArchive := sfRaftEncTamperFirstEncryptedWALFrame(t, archiveDir, false)
		target := filepath.Join(t.TempDir(), "restore-tampered-wal-crc")
		_, err := backenddb.RestorePITRBackup(corruptArchive, target, backenddb.PITRRestoreOptions{
			TargetLSN:         targetLSN,
			EncryptionKeyRing: validRing,
		})
		if !errors.Is(err, backenddb.ErrPITRCorruptWAL) {
			t.Fatalf("tampered encrypted WAL (bad CRC) restore err=%v want ErrPITRCorruptWAL", err)
		}
		if _, statErr := os.Stat(target); !os.IsNotExist(statErr) {
			t.Fatalf("partial target state left behind on tampered WAL failure: %v", statErr)
		}
	})

	t.Run(label+"/tampered_encrypted_wal_aead_auth", func(t *testing.T) {
		corruptArchive := sfRaftEncTamperFirstEncryptedWALFrame(t, archiveDir, true)
		target := filepath.Join(t.TempDir(), "restore-tampered-wal-aead")
		_, err := backenddb.RestorePITRBackup(corruptArchive, target, backenddb.PITRRestoreOptions{
			TargetLSN:         targetLSN,
			EncryptionKeyRing: validRing,
		})
		if !errors.Is(err, backenddb.ErrPITRCorruptWAL) || !errors.Is(err, crypto.ErrAuthFailed) {
			t.Fatalf("tampered encrypted WAL (valid CRC, bad AEAD) restore err=%v want ErrPITRCorruptWAL + crypto.ErrAuthFailed", err)
		}
		if _, statErr := os.Stat(target); !os.IsNotExist(statErr) {
			t.Fatalf("partial target state left behind on tampered WAL AEAD failure: %v", statErr)
		}
	})
}

type sfRaftEncMilestone struct {
	label string
	lsn   uint64
	index uint64
	model map[string]string
}

func runSFRaftEncryptedPITRScenario(t *testing.T, seed int64, phaseOps int, failovers int) {
	t.Helper()
	t.Logf("seed=%d phaseOps=%d failovers=%d", seed, phaseOps, failovers)

	ctx, cancel := context.WithTimeout(context.Background(), raftChaosSubtestTimeout()*2)
	defer cancel()

	rng := rand.New(rand.NewSource(seed))
	ring := sfRaftEncKeyRing(t, 1, byte(0x41^seed))
	wrongIDRing := sfRaftEncKeyRing(t, 2, byte(0x82^seed))
	wrongBytesRing := sfRaftEncKeyRing(t, 1, byte(0x93^seed))

	cluster := openSFRaftEncCluster(t, "group-enc-pitr", ring, 2)
	leader, createIdx := cluster.ensureCollectionCreated(t, ctx, sfRaftEncCollection)
	cluster.waitAppliedOn(t, ctx, createIdx, "node-a", "node-b", "node-c")

	model := make(map[string]string)
	var liveKeys []string
	var nextDocSeq uint64
	var opSeq uint64
	var needles [][]byte
	const needlePrefix = "ENC-RAFT-SECRET-NEEDLE-"
	needles = append(needles, []byte(needlePrefix))

	applyBatchOps := func(count int, exclude raftcluster.NodeID) (*sfRaftEncNode, uint64) {
		var lastLeader *sfRaftEncNode
		var lastIdx uint64
		for i := 0; i < count; i++ {
			opSeq++
			choice := rng.Intn(100)
			switch {
			case len(liveKeys) == 0 || choice < 55:
				// Insert a new document with a unique secret needle.
				nextDocSeq++
				docID := fmt.Sprintf("s%d-doc-%04d", seed%1000, nextDocSeq)
				needle := fmt.Sprintf("%s%d-%s-r1", needlePrefix, seed%1000, docID)
				payload := sfRaftEncSecretPayload(docID, opSeq, needle)
				idemKey := fmt.Sprintf("sf-ins-%d-%d", seed, opSeq)
				lastLeader, lastIdx = cluster.submitOp(t, ctx, exclude, iwire.CommandInsertBatch, sfRaftEncCollection, idemKey, docID, payload)
				model[docID] = payload
				liveKeys = append(liveKeys, docID)
				sort.Strings(liveKeys)
				if len(needles) < 16 {
					needles = append(needles, []byte(needle))
				}
			case choice < 80:
				// Replace an existing document with a new secret payload.
				idx := rng.Intn(len(liveKeys))
				docID := liveKeys[idx]
				needle := fmt.Sprintf("%s%d-%s-r%d", needlePrefix, seed%1000, docID, opSeq)
				payload := sfRaftEncSecretPayload(docID, opSeq, needle)
				idemKey := fmt.Sprintf("sf-rep-%d-%d", seed, opSeq)
				lastLeader, lastIdx = cluster.submitOp(t, ctx, exclude, iwire.CommandReplaceBatch, sfRaftEncCollection, idemKey, docID, payload)
				model[docID] = payload
			default:
				// Delete an existing document.
				idx := rng.Intn(len(liveKeys))
				docID := liveKeys[idx]
				idemKey := fmt.Sprintf("sf-del-%d-%d", seed, opSeq)
				lastLeader, lastIdx = cluster.submitOp(t, ctx, exclude, iwire.CommandDeleteBatch, sfRaftEncCollection, idemKey, docID, "")
				delete(model, docID)
				liveKeys = append(liveKeys[:idx], liveKeys[idx+1:]...)
			}
		}
		return lastLeader, lastIdx
	}

	var milestones []sfRaftEncMilestone
	recordMilestone := func(label string, l *sfRaftEncNode, idx uint64) sfRaftEncMilestone {
		lsn, _ := cluster.currentLeaderLSN(t, ctx, l, sfRaftEncCollection, idx)
		m := sfRaftEncMilestone{
			label: label,
			lsn:   lsn,
			index: idx,
			model: sfRaftEncCloneModel(model),
		}
		milestones = append(milestones, m)
		return m
	}

	// Phase 1: Initial replicated writes/replaces/deletes before failover.
	leader, lastIdx := applyBatchOps(phaseOps, "")
	cluster.verifyAllNodesParity(t, ctx, sfRaftEncCollection, lastIdx, model)
	m1 := recordMilestone("pre-failover", leader, lastIdx)

	// Export an early encrypted PITR backup at Milestone 1.
	_, m1DB := cluster.currentLeaderLSN(t, ctx, leader, sfRaftEncCollection, m1.index)
	earlyArchive := filepath.Join(t.TempDir(), "pitr-early")
	earlyManifest, err := backenddb.ExportPITRBackup(m1DB, earlyArchive)
	if err != nil {
		t.Fatalf("ExportPITRBackup(early): %v", err)
	}
	if earlyManifest.MaxLSN != m1.lsn {
		t.Fatalf("earlyManifest.MaxLSN=%d want %d", earlyManifest.MaxLSN, m1.lsn)
	}
	sfRaftEncVerifyNoPlaintext(t, "early-pitr-archive", earlyArchive, needles, true, true)

	// Phase 2: Leader failover(s) + continued replicated mutations + convergence.
	for f := 0; f < failovers; f++ {
		isolatedID := leader.id
		cluster.disconnectNode(isolatedID)
		newLeader := cluster.waitForLeader(t, ctx, isolatedID)
		if newLeader.id == isolatedID {
			t.Fatalf("failover %d: expected leader away from %s", f, isolatedID)
		}
		leader, lastIdx = applyBatchOps(phaseOps, isolatedID)

		cluster.connectAll()
		proof, err := leader.provider.ReadIndex(ctx, raftcluster.ReadIndexBarrier{
			NodeID:  leader.id,
			GroupID: cluster.groupID,
		})
		if err != nil {
			t.Fatalf("failover %d: ReadIndex on %s: %v", f, leader.id, err)
		}
		if proof.Index > lastIdx {
			lastIdx = proof.Index
		}
		cluster.verifyAllNodesParity(t, ctx, sfRaftEncCollection, lastIdx, model)
		recordMilestone(fmt.Sprintf("post-failover-%d", f+1), leader, lastIdx)
	}

	// Export an encrypted PITR backup after all leader failovers and BEFORE Raft
	// log-compaction snapshot (which runs db.Checkpoint() and may prune closed
	// covered WAL segments). This archive is guaranteed to retain full WAL
	// history from LSN 1 for rewinding to any earlier milestone.
	preSnapLSN, preSnapDB := cluster.currentLeaderLSN(t, ctx, leader, sfRaftEncCollection, lastIdx)
	preSnapModel := sfRaftEncCloneModel(model)
	preSnapArchive := filepath.Join(t.TempDir(), "pitr-pre-snapshot")
	preSnapManifest, err := backenddb.ExportPITRBackup(preSnapDB, preSnapArchive)
	if err != nil {
		t.Fatalf("ExportPITRBackup(pre-snapshot): %v", err)
	}
	if preSnapManifest.MaxLSN != preSnapLSN {
		t.Fatalf("preSnapManifest.MaxLSN=%d want %d", preSnapManifest.MaxLSN, preSnapLSN)
	}
	if preSnapManifest.MinWALLSN != 1 {
		t.Fatalf("preSnapManifest.MinWALLSN=%d want 1 for full historical PITR rewind", preSnapManifest.MinWALLSN)
	}
	sfRaftEncVerifyNoPlaintext(t, "pre-snapshot-pitr-archive", preSnapArchive, needles, true, true)

	// Restore to every historical intermediate milestone from preSnapArchive.
	for _, m := range milestones {
		if m.lsn == preSnapLSN {
			continue
		}
		restoreDir := filepath.Join(t.TempDir(), "restore-presnap-"+m.label)
		res, err := backenddb.RestorePITRBackup(preSnapArchive, restoreDir, backenddb.PITRRestoreOptions{
			TargetLSN:         m.lsn,
			EncryptionKeyRing: ring,
		})
		if err != nil {
			t.Fatalf("RestorePITRBackup(pre-snapshot %s, lsn=%d): %v", m.label, m.lsn, err)
		}
		if res.RestoredLSN != m.lsn {
			t.Fatalf("RestorePITRBackup(pre-snapshot %s): RestoredLSN=%d want %d", m.label, res.RestoredLSN, m.lsn)
		}
		sfRaftEncVerifyRestoredDB(t, "restore-presnap-"+m.label, restoreDir, sfRaftEncCollection, ring, m.lsn, m.model, needles)
	}
	if rootpublication.StableNamespaceCreationSupported() {
		restorePreSnapLatest := filepath.Join(t.TempDir(), "restore-presnap-latest")
		resPreSnapLatest, err := backenddb.RestorePITRBackup(preSnapArchive, restorePreSnapLatest, backenddb.PITRRestoreOptions{
			TargetLSN:         0,
			EncryptionKeyRing: ring,
		})
		if err != nil {
			t.Fatalf("RestorePITRBackup(pre-snapshot latest): %v", err)
		}
		if resPreSnapLatest.RestoredLSN != preSnapLSN {
			t.Fatalf("RestorePITRBackup(pre-snapshot latest): RestoredLSN=%d want %d", resPreSnapLatest.RestoredLSN, preSnapLSN)
		}
		sfRaftEncVerifyRestoredDB(t, "restore-presnap-latest", restorePreSnapLatest, sfRaftEncCollection, ring, preSnapLSN, preSnapModel, needles)
	}

	// Phase 3: Follower isolation + Raft snapshot compaction + streaming catch-up.
	if rootpublication.StableRelativeNamespaceSupported() {
		var lagging, healthy *sfRaftEncNode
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
		// Record the lagging follower's current DB handle before isolation so we
		// can prove it actually installed a Raft snapshot on reconnect.
		_, preSnapLaggingDB, err := cluster.currentCollectionAndDB(ctx, lagging, sfRaftEncCollection, lastIdx)
		if err != nil {
			t.Fatalf("pre-snapshot currentCollectionAndDB(%s): %v", lagging.id, err)
		}
		cluster.disconnectNode(lagging.id)

		// Apply enough ops to exceed TrailingLogs=2 so Snapshot compacts the log
		// past lagging's last applied index.
		snapOps := phaseOps
		if snapOps < 6 {
			snapOps = 6
		}
		leader, lastIdx = applyBatchOps(snapOps, lagging.id)
		cluster.waitAppliedOn(t, ctx, lastIdx, leader.id, healthy.id)
		if got, ok := lagging.fsm.LastApplied(); ok && got.Index >= lastIdx {
			t.Fatalf("isolated follower %s applied %d >= %d", lagging.id, got.Index, lastIdx)
		}

		snap, err := leader.provider.Snapshot(ctx)
		if err != nil {
			t.Fatalf("leader.provider.Snapshot: %v", err)
		}
		if !snap.LogCompacted || snap.LastIncludedIndex < lastIdx {
			t.Fatalf("expected compacted snapshot >= %d, got %+v", lastIdx, snap)
		}

		cluster.connectAll()
		cluster.verifyAllNodesParity(t, ctx, sfRaftEncCollection, lastIdx, model)
		if lagging.fsm.HasCurrentDBV1(preSnapLaggingDB) {
			t.Fatalf("expected lagging follower %s to replace its DB via Raft snapshot install, but original DB handle is still active", lagging.id)
		}

		proof, err := leader.provider.ReadIndex(ctx, raftcluster.ReadIndexBarrier{
			NodeID:  leader.id,
			GroupID: cluster.groupID,
		})
		if err != nil || !proof.HasQuorum || proof.Index < lastIdx {
			t.Fatalf("post-snapshot ReadIndex proof=%+v err=%v", proof, err)
		}
		recordMilestone("post-snapshot-catchup", leader, lastIdx)
	}

	// Phase 4: Non-plaintext verification on all 3 replicated nodes' TreeDB storage.
	for _, n := range cluster.nodes {
		sfRaftEncVerifyNoPlaintext(t, fmt.Sprintf("replicated-node-%s", n.id), n.dir, needles, true, true)
	}

	// Phase 5: Export final encrypted PITR backup and restore to intermediate + latest LSNs.
	finalLSN, finalDB := cluster.currentLeaderLSN(t, ctx, leader, sfRaftEncCollection, lastIdx)
	finalArchive := filepath.Join(t.TempDir(), "pitr-final")
	finalManifest, err := backenddb.ExportPITRBackup(finalDB, finalArchive)
	if err != nil {
		t.Fatalf("ExportPITRBackup(final): %v", err)
	}
	if finalManifest.MaxLSN != finalLSN {
		t.Fatalf("finalManifest.MaxLSN=%d want %d", finalManifest.MaxLSN, finalLSN)
	}
	sfRaftEncVerifyNoPlaintext(t, "final-pitr-archive", finalArchive, needles, true, true)

	// Restore to each historical intermediate milestone from finalArchive when
	// full WAL from LSN 1 is retained, or verify fail-closed ErrPITRTargetLSNOutOfRange
	// if Raft snapshot's Checkpoint() pruned closed historical WAL segments.
	for _, m := range milestones {
		if m.lsn == finalLSN {
			continue
		}
		restoreDir := filepath.Join(t.TempDir(), "restore-final-"+m.label)
		res, err := backenddb.RestorePITRBackup(finalArchive, restoreDir, backenddb.PITRRestoreOptions{
			TargetLSN:         m.lsn,
			EncryptionKeyRing: ring,
		})
		if finalManifest.MinWALLSN != 1 && m.lsn < finalManifest.BaseLSN {
			if !errors.Is(err, backenddb.ErrPITRTargetLSNOutOfRange) {
				t.Fatalf("RestorePITRBackup(final %s, lsn=%d, minWALLSN=%d, base=%d): err=%v want ErrPITRTargetLSNOutOfRange",
					m.label, m.lsn, finalManifest.MinWALLSN, finalManifest.BaseLSN, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("RestorePITRBackup(final %s, lsn=%d): %v", m.label, m.lsn, err)
		}
		if res.RestoredLSN != m.lsn {
			t.Fatalf("RestorePITRBackup(final %s): RestoredLSN=%d want %d", m.label, res.RestoredLSN, m.lsn)
		}
		sfRaftEncVerifyRestoredDB(t, "restore-final-"+m.label, restoreDir, sfRaftEncCollection, ring, m.lsn, m.model, needles)
	}

	// Restore to latest LSN (TargetLSN=0) from the final archive.
	restoreLatestDir := filepath.Join(t.TempDir(), "restore-latest")
	resLatest, err := backenddb.RestorePITRBackup(finalArchive, restoreLatestDir, backenddb.PITRRestoreOptions{
		TargetLSN:         0,
		EncryptionKeyRing: ring,
	})
	if !rootpublication.StableNamespaceCreationSupported() {
		if !errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) {
			t.Fatalf("RestorePITRBackup(latest) on unsupported namespace: err=%v want ErrNamespacePersistenceUnsupported", err)
		}
		if _, statErr := os.Stat(restoreLatestDir); !os.IsNotExist(statErr) {
			t.Fatalf("partial target state left behind on unsupported namespace: %v", statErr)
		}
	} else {
		if err != nil {
			t.Fatalf("RestorePITRBackup(latest): %v", err)
		}
		if resLatest.RestoredLSN != finalLSN {
			t.Fatalf("RestorePITRBackup(latest): RestoredLSN=%d want %d", resLatest.RestoredLSN, finalLSN)
		}
		sfRaftEncVerifyRestoredDB(t, "restore-latest", restoreLatestDir, sfRaftEncCollection, ring, finalLSN, model, needles)
	}

	// Also verify restoring from the early archive at m1.lsn.
	restoreEarlyDir := filepath.Join(t.TempDir(), "restore-early")
	if rootpublication.StableNamespaceCreationSupported() {
		resEarly, err := backenddb.RestorePITRBackup(earlyArchive, restoreEarlyDir, backenddb.PITRRestoreOptions{
			TargetLSN:         m1.lsn,
			EncryptionKeyRing: ring,
		})
		if err != nil {
			t.Fatalf("RestorePITRBackup(early, lsn=%d): %v", m1.lsn, err)
		}
		if resEarly.RestoredLSN != m1.lsn {
			t.Fatalf("RestorePITRBackup(early): RestoredLSN=%d want %d", resEarly.RestoredLSN, m1.lsn)
		}
		sfRaftEncVerifyRestoredDB(t, "restore-early", restoreEarlyDir, sfRaftEncCollection, ring, m1.lsn, m1.model, needles)
	}

	// Phase 6: Fail-closed verification on BOTH historical (TargetLSN=m1.lsn)
	// and latest (TargetLSN=0) restore paths.
	sfRaftEncVerifyPITRFailClosed(t, "historical", preSnapArchive, m1.lsn, ring, wrongIDRing, wrongBytesRing)
	sfRaftEncVerifyPITRFailClosed(t, "latest", preSnapArchive, 0, ring, wrongIDRing, wrongBytesRing)
}

func TestStorageRaftEncryptedPITRSmoke(t *testing.T) {
	runSFRaftEncryptedPITRScenario(t, 6672001, 8, 1)
}

func TestStorageRaftEncryptedPITRStress(t *testing.T) {
	if !sfRaftEncStressEnabled() {
		t.Skip("set TREEDB_STORAGEFUZZ_STRESS=1 to run encrypted Raft+PITR stress suite")
	}
	for _, seed := range []int64{6672101, 6672102, 6672103} {
		seed := seed
		t.Run(fmt.Sprintf("seed_%d", seed), func(t *testing.T) {
			runSFRaftEncryptedPITRScenario(t, seed, 24, 2)
		})
	}
}

type sfRaftEncRaceDocState struct {
	hasConfirmed     bool
	confirmedDeleted bool
	confirmedPayload string
	// pendingAmbiguous records any post-ack ambiguous operations on this docID
	// (cleared whenever a subsequent operation on this docID is acknowledged).
	pendingAmbiguous []sfRaftEncRaceCandidate
}

type sfRaftEncRaceCandidate struct {
	deleted bool
	payload string
}

func TestStorageRaftEncryptedPITRRaceStress(t *testing.T) {
	if !sfRaftEncStressEnabled() {
		t.Skip("set TREEDB_STORAGEFUZZ_STRESS=1 to run encrypted Raft+PITR concurrent -race chaos")
	}
	const seed int64 = 6672901
	t.Logf("seed=%d", seed)

	ctx, cancel := context.WithTimeout(context.Background(), raftChaosSubtestTimeout()*2)
	defer cancel()

	ring := sfRaftEncKeyRing(t, 1, 0x5d)
	wrongIDRing := sfRaftEncKeyRing(t, 2, 0x7e)
	wrongBytesRing := sfRaftEncKeyRing(t, 1, 0xa1)

	cluster := openSFRaftEncCluster(t, "group-enc-race", ring, 2)
	initLeader, createIdx := cluster.ensureCollectionCreated(t, ctx, sfRaftEncCollection)
	cluster.waitAppliedOn(t, ctx, createIdx, "node-a", "node-b", "node-c")
	createLSN, _ := cluster.currentLeaderLSN(t, ctx, initLeader, sfRaftEncCollection, createIdx)

	const needlePrefix = "ENC-RAFT-RACE-SECRET-"
	var (
		stopCh        = make(chan struct{})
		stopOnce      sync.Once
		mu            sync.Mutex
		docStates     = make(map[string]*sfRaftEncRaceDocState)
		validPayloads = make(map[string]map[string]struct{})
		ackedOps      atomic.Int64
		pitrExports   atomic.Int64
		failoverCount atomic.Int64
		snapCount     atomic.Int64
		errMu         sync.Mutex
		firstErr      error
		wg            sync.WaitGroup
	)
	stopWorkers := func() {
		stopOnce.Do(func() { close(stopCh) })
		wg.Wait()
	}
	// Register worker stop/join cleanup BEFORE starting goroutines (and after
	// cluster open so LIFO cleanup stops workers before cluster DBs close).
	t.Cleanup(stopWorkers)

	recordErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
	}

	// Two concurrent writer goroutines with disjoint key namespaces (w0-*, w1-*).
	for w := 0; w < 2; w++ {
		workerID := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			wrng := rand.New(rand.NewSource(seed + int64(workerID+1)*97))
			var localSeq uint64
			var live []string
			for {
				select {
				case <-stopCh:
					return
				case <-ctx.Done():
					return
				default:
				}
				localSeq++
				var cmdID iwire.CommandID
				var docID, payload string
				choice := wrng.Intn(100)
				switch {
				case len(live) == 0 || choice < 60:
					cmdID = iwire.CommandInsertBatch
					docID = fmt.Sprintf("w%d-doc-%05d", workerID, localSeq)
					needle := fmt.Sprintf("%s%s-r%d", needlePrefix, docID, localSeq)
					payload = sfRaftEncSecretPayload(docID, localSeq, needle)
				case choice < 85:
					cmdID = iwire.CommandReplaceBatch
					docID = live[wrng.Intn(len(live))]
					needle := fmt.Sprintf("%s%s-r%d", needlePrefix, docID, localSeq)
					payload = sfRaftEncSecretPayload(docID, localSeq, needle)
				default:
					cmdID = iwire.CommandDeleteBatch
					docID = live[wrng.Intn(len(live))]
				}

				if payload != "" {
					mu.Lock()
					if validPayloads[docID] == nil {
						validPayloads[docID] = make(map[string]struct{})
					}
					validPayloads[docID][payload] = struct{}{}
					mu.Unlock()
				}

				submitted := false
				for _, n := range cluster.nodes {
					if n.provider == nil || n.fsm == nil {
						continue
					}
					st, err := n.provider.ClusterAdmissionStatus(ctx)
					if err != nil || !st.Leader || st.Unavailable {
						continue
					}
					ver, ok, verErr := n.fsm.CurrentCatalogVersion(ctx)
					if verErr != nil || !ok {
						continue
					}
					idemKey := fmt.Sprintf("race-w%d-%d", workerID, localSeq)
					entry, entryErr := sfRaftEncBuildMutationEntry(cmdID, sfRaftEncCollection, ver, idemKey, docID, payload)
					if entryErr != nil {
						recordErr(entryErr)
						return
					}
					reqID := cluster.reqSeq.Add(1)
					attemptCtx, attemptCancel := context.WithTimeout(ctx, 2*time.Second)
					_, err = n.submitter.SubmitCommandEntryV1(attemptCtx, entry, raftentry.RequestMetadataV1{
						RequestID: reqID,
						AckPolicy: iwire.AckRaftCommitted,
					})
					attemptCancel()
					if err == nil {
						mu.Lock()
						ds := docStates[docID]
						if ds == nil {
							ds = &sfRaftEncRaceDocState{}
							docStates[docID] = ds
						}
						ds.hasConfirmed = true
						ds.confirmedDeleted = cmdID == iwire.CommandDeleteBatch
						ds.confirmedPayload = payload
						// Since this worker owns docID exclusively and submits sequentially,
						// an acknowledged op supersedes any prior ambiguous ops on docID.
						ds.pendingAmbiguous = nil
						mu.Unlock()
						switch cmdID {
						case iwire.CommandInsertBatch:
							live = append(live, docID)
						case iwire.CommandDeleteBatch:
							for idx, id := range live {
								if id == docID {
									live = append(live[:idx], live[idx+1:]...)
									break
								}
							}
						}
						ackedOps.Add(1)
						submitted = true
					} else if isTransientRaftLeaderErr(err) || errors.Is(err, raftcluster.ErrCatalogVersionMismatch) || errors.Is(err, context.Canceled) {
						// Record ambiguous commit candidate only when the error could have
						// committed on the Raft leader (e.g. ErrCommitAmbiguous / deadline / leadership lost).
						if !errors.Is(err, raftcluster.ErrNotLeader) &&
							!errors.Is(err, raftcluster.ErrAdmissionUnavailable) &&
							!errors.Is(err, hraft.ErrNotLeader) &&
							!errors.Is(err, raftcluster.ErrCatalogVersionMismatch) {
							mu.Lock()
							ds := docStates[docID]
							if ds == nil {
								ds = &sfRaftEncRaceDocState{}
								docStates[docID] = ds
							}
							ds.pendingAmbiguous = append(ds.pendingAmbiguous, sfRaftEncRaceCandidate{
								deleted: cmdID == iwire.CommandDeleteBatch,
								payload: payload,
							})
							mu.Unlock()
							// Avoid reusing a docID whose insert/delete outcome is ambiguous.
							if cmdID == iwire.CommandDeleteBatch {
								for idx, id := range live {
									if id == docID {
										live = append(live[:idx], live[idx+1:]...)
										break
									}
								}
							}
						}
					} else {
						// Non-transient error (e.g. permanent rejection of replace/delete): fail immediately!
						recordErr(fmt.Errorf("writer %d unexpected submit error (%v %s): %w", workerID, cmdID, docID, err))
						return
					}
					break
				}
				if !submitted {
					time.Sleep(15 * time.Millisecond)
				}
			}
		}()
	}

	// Concurrent chaos goroutine: leader step-downs / failovers + snapshot transfers.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopCh:
				return
			case <-ctx.Done():
				return
			case <-time.After(350 * time.Millisecond):
			}
			var curLeader *sfRaftEncNode
			for _, n := range cluster.nodes {
				st, err := n.provider.ClusterAdmissionStatus(ctx)
				if err == nil && st.Leader && !st.Unavailable {
					curLeader = n
					break
				}
			}
			if curLeader == nil {
				continue
			}
			cluster.disconnectNode(curLeader.id)
			deadline := time.Now().Add(8 * time.Second)
			var newLeader *sfRaftEncNode
			for time.Now().Before(deadline) && ctx.Err() == nil {
				select {
				case <-stopCh:
					cluster.connectAll()
					return
				default:
				}
				for _, n := range cluster.nodes {
					if n.id == curLeader.id {
						continue
					}
					st, err := n.provider.ClusterAdmissionStatus(ctx)
					if err == nil && st.Leader && !st.Unavailable {
						newLeader = n
						break
					}
				}
				if newLeader != nil {
					break
				}
				time.Sleep(25 * time.Millisecond)
			}
			if newLeader != nil {
				failoverCount.Add(1)
				if rootpublication.StableRelativeNamespaceSupported() {
					time.Sleep(200 * time.Millisecond)
					snap, err := newLeader.provider.Snapshot(ctx)
					if err == nil && snap.LastIncludedIndex > 0 {
						snapCount.Add(1)
					} else if err != nil && !isTransientRaftLeaderErr(err) && !errors.Is(err, context.Canceled) && !strings.Contains(strings.ToLower(err.Error()), "nothing new to snapshot") {
						cluster.connectAll()
						recordErr(fmt.Errorf("concurrent Snapshot on %s: %w", newLeader.id, err))
						return
					}
				}
			}
			cluster.connectAll()
		}
	}()

	// Concurrent encrypted PITR export + restore + verify goroutine.
	pitrRoot := t.TempDir()
	wg.Add(1)
	go func() {
		defer wg.Done()
		exportSeq := 0
		for {
			select {
			case <-stopCh:
				return
			case <-ctx.Done():
				return
			case <-time.After(250 * time.Millisecond):
			}
			var leader *sfRaftEncNode
			for _, n := range cluster.nodes {
				st, err := n.provider.ClusterAdmissionStatus(ctx)
				if err == nil && st.Leader && !st.Unavailable {
					leader = n
					break
				}
			}
			if leader == nil {
				continue
			}
			_, curDB, err := cluster.currentCollectionAndDB(ctx, leader, sfRaftEncCollection, 0)
			if err != nil || curDB == nil {
				continue
			}
			exportSeq++
			archDir := filepath.Join(pitrRoot, fmt.Sprintf("race-arch-%d", exportSeq))
			manifest, err := backenddb.ExportPITRBackup(curDB, archDir)
			if err != nil {
				// Ignore transient closure if a snapshot install replaced this node's DB mid-export.
				if !leader.fsm.HasCurrentDBV1(curDB) || errors.Is(err, backenddb.ErrClosed) {
					continue
				}
				recordErr(fmt.Errorf("concurrent ExportPITRBackup(%d): %w", exportSeq, err))
				return
			}
			if manifest.MaxLSN < createLSN {
				continue
			}
			if err := sfRaftEncCheckNoPlaintext(fmt.Sprintf("race-arch-%d", exportSeq), archDir, [][]byte{[]byte(needlePrefix)}, true, false); err != nil {
				recordErr(err)
				return
			}

			// Restore to an intermediate LSN >= createLSN when full WAL history is available.
			targetLSN := manifest.MaxLSN
			if manifest.MinWALLSN == 1 && manifest.MaxLSN > createLSN+2 {
				targetLSN = createLSN + (manifest.MaxLSN-createLSN)/2
			}
			if targetLSN == manifest.MaxLSN && !rootpublication.StableNamespaceCreationSupported() {
				continue
			}
			restDir := filepath.Join(pitrRoot, fmt.Sprintf("race-rest-%d", exportSeq))
			res, err := backenddb.RestorePITRBackup(archDir, restDir, backenddb.PITRRestoreOptions{
				TargetLSN:         targetLSN,
				EncryptionKeyRing: ring,
			})
			if err != nil {
				recordErr(fmt.Errorf("concurrent RestorePITRBackup(%d, lsn=%d): %w", exportSeq, targetLSN, err))
				return
			}
			if res.RestoredLSN != targetLSN {
				recordErr(fmt.Errorf("concurrent RestorePITRBackup(%d): RestoredLSN=%d want %d", exportSeq, res.RestoredLSN, targetLSN))
				return
			}
			restDB, err := backenddb.Open(backenddb.Options{
				Dir:                    restDir,
				DisableBackgroundPrune: true,
				EncryptionKeyRing:      ring,
			})
			if err != nil {
				recordErr(fmt.Errorf("concurrent Open restored DB(%d): %w", exportSeq, err))
				return
			}
			if gotLSN := restDB.State().AppliedCommandLSN; gotLSN != targetLSN {
				_ = restDB.Close()
				recordErr(fmt.Errorf("concurrent restored DB(%d) AppliedCommandLSN=%d want %d", exportSeq, gotLSN, targetLSN))
				return
			}
			mgr := collections.NewCollectionManager(restDB)
			col, colErr := mgr.OpenCollection(sfRaftEncCollection)
			if colErr != nil {
				_ = restDB.Close()
				recordErr(fmt.Errorf("concurrent restored DB(%d) OpenCollection(%s) at LSN %d >= createLSN %d: %w",
					exportSeq, sfRaftEncCollection, targetLSN, createLSN, colErr))
				return
			}
			docs, truncated, scanErr := col.ScanDocuments(100000)
			if scanErr != nil {
				_ = restDB.Close()
				recordErr(fmt.Errorf("concurrent ScanDocuments(%d): %w", exportSeq, scanErr))
				return
			}
			if truncated {
				_ = restDB.Close()
				recordErr(fmt.Errorf("concurrent ScanDocuments(%d): unexpectedly truncated", exportSeq))
				return
			}
			mu.Lock()
			for _, rec := range docs {
				allowed := validPayloads[string(rec.ID)]
				if _, ok := allowed[string(rec.Document)]; !ok {
					mu.Unlock()
					_ = restDB.Close()
					recordErr(fmt.Errorf("concurrent restored DB(%d): doc %q has unexpected payload %q", exportSeq, string(rec.ID), string(rec.Document)))
					return
				}
			}
			mu.Unlock()
			if err := restDB.Close(); err != nil {
				recordErr(fmt.Errorf("concurrent Close restored DB(%d): %w", exportSeq, err))
				return
			}
			if err := sfRaftEncCheckNoPlaintext(fmt.Sprintf("race-rest-%d", exportSeq), restDir, [][]byte{[]byte(needlePrefix)}, false, len(docs) > 0); err != nil {
				recordErr(err)
				return
			}
			pitrExports.Add(1)
		}
	}()

	// Wait until we have exercised failovers, snapshots (on supported platforms),
	// concurrent writes, and concurrent PITR exports.
	wantSnaps := int64(0)
	if rootpublication.StableRelativeNamespaceSupported() {
		wantSnaps = 1
	}
	fixedPeerWaitV1(t, ctx, func() bool {
		errMu.Lock()
		hasErr := firstErr != nil
		errMu.Unlock()
		if hasErr {
			return true
		}
		return ackedOps.Load() >= 20 && failoverCount.Load() >= 2 && snapCount.Load() >= wantSnaps && pitrExports.Load() >= 2
	})
	stopWorkers()

	errMu.Lock()
	bgErr := firstErr
	errMu.Unlock()
	if bgErr != nil {
		t.Fatalf("concurrent race chaos failed: %v", bgErr)
	}

	// Reconnect all nodes and verify 3-node convergence and zero acknowledged data loss.
	cluster.connectAll()
	leader := cluster.waitForRoutedLeaderReady(t, ctx, "")
	proof, err := leader.provider.ReadIndex(ctx, raftcluster.ReadIndexBarrier{
		NodeID:  leader.id,
		GroupID: cluster.groupID,
	})
	if err != nil {
		t.Fatalf("final ReadIndex on %s: %v", leader.id, err)
	}
	cluster.waitAppliedOn(t, ctx, proof.Index, "node-a", "node-b", "node-c")

	// Verify identical LogicalDigestV1 across all 3 nodes and zero plaintext on disk.
	wantDigest, err := leader.fsm.LogicalDigestV1(raftapply.LogicalDigestOptionsV1{})
	if err != nil {
		t.Fatalf("leader LogicalDigestV1: %v", err)
	}
	for _, n := range cluster.nodes {
		gotDigest, err := n.fsm.LogicalDigestV1(raftapply.LogicalDigestOptionsV1{})
		if err != nil {
			t.Fatalf("node %s LogicalDigestV1: %v", n.id, err)
		}
		if gotDigest != wantDigest {
			t.Fatalf("node %s digest=%s want %s after race chaos", n.id, gotDigest.Hex(), wantDigest.Hex())
		}
		sfRaftEncVerifyNoPlaintext(t, fmt.Sprintf("race-node-%s", n.id), n.dir, [][]byte{[]byte(needlePrefix)}, true, true)
	}

	// Reconcile every tracked docID against its latest confirmed state plus any
	// strictly post-ack ambiguous operations on that docID (never allowing a
	// revert to an older superseded payload).
	col, curDB, err := cluster.currentCollectionAndDB(ctx, leader, sfRaftEncCollection, proof.Index)
	if err != nil {
		t.Fatalf("final currentCollectionAndDB: %v", err)
	}
	mu.Lock()
	for docID, ds := range docStates {
		got, err := col.Get([]byte(docID))
		if err != nil {
			mu.Unlock()
			t.Fatalf("final Get(%q) returned error: %v", docID, err)
		}
		matched := false
		if ds.hasConfirmed {
			if ds.confirmedDeleted && got == nil {
				matched = true
			} else if !ds.confirmedDeleted && got != nil && string(got) == ds.confirmedPayload {
				matched = true
			}
		} else if got == nil {
			matched = true
		}
		if !matched {
			for _, cand := range ds.pendingAmbiguous {
				if cand.deleted && got == nil {
					matched = true
					break
				}
				if !cand.deleted && got != nil && string(got) == cand.payload {
					matched = true
					break
				}
			}
		}
		if !matched {
			mu.Unlock()
			t.Fatalf("final doc %q state mismatch: got=%q confirmed=(has=%v del=%v payload=%q) pendingAmbiguous=%d",
				docID, string(got), ds.hasConfirmed, ds.confirmedDeleted, ds.confirmedPayload, len(ds.pendingAmbiguous))
		}
	}
	mu.Unlock()

	// Final clean PITR export + fail-closed checks on both historical and latest restore.
	finalArchive := filepath.Join(t.TempDir(), "race-final-pitr")
	finalManifest, err := backenddb.ExportPITRBackup(curDB, finalArchive)
	if err != nil {
		t.Fatalf("final ExportPITRBackup: %v", err)
	}
	sfRaftEncVerifyNoPlaintext(t, "race-final-pitr", finalArchive, [][]byte{[]byte(needlePrefix)}, true, true)
	targetCheckLSN := finalManifest.MaxLSN
	if finalManifest.MinWALLSN == 1 && finalManifest.MaxLSN > 1 {
		targetCheckLSN = finalManifest.MaxLSN - 1
	}
	sfRaftEncVerifyPITRFailClosed(t, "historical", finalArchive, targetCheckLSN, ring, wrongIDRing, wrongBytesRing)
	sfRaftEncVerifyPITRFailClosed(t, "latest", finalArchive, 0, ring, wrongIDRing, wrongBytesRing)
	t.Logf("race chaos summary: ackedOps=%d failovers=%d snapshots=%d pitrExports=%d finalLSN=%d",
		ackedOps.Load(), failoverCount.Load(), snapCount.Load(), pitrExports.Load(), finalManifest.MaxLSN)
}
