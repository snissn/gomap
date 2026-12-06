package nativewire

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	"github.com/snissn/gomap/TreeDB/internal/raftcluster"
)

type stubBasicClusterSubmitter struct{}

func (s *stubBasicClusterSubmitter) SubmitCommandEntryV1(_ context.Context, _ []byte, _ ClusterRequestMetadata) (ClusterSubmitResult, error) {
	return ClusterSubmitResult{}, protocolError(iwire.ErrUnsupportedFeature, "stub submitter")
}

type simClusterNode struct {
	id      string
	db      *backenddb.DB
	mgr     *collections.CollectionManager
	server  *Server
	ln      net.Listener
	addr    string
	cancel  context.CancelFunc
	serveCh chan error

	submitter *simClusterTxnWatchSubmitter
}

type simClusterTxnWatchSubmitter struct {
	mu           sync.Mutex
	status       ClusterSingleOwnerStatus
	statusErr    error
	submitErr    error
	submitCalls  int
	lastGroupID  string
	lastTerm     uint64
	lastWrites   []ClusterTxnWrite
	onSubmit     func(ctx context.Context, groupID string, expectedTerm uint64, tx *collections.Transaction, writes []ClusterTxnWrite) error
	onStatus     func(ctx context.Context) (ClusterSingleOwnerStatus, error)
	routeFn      func(ctx context.Context, req ClusterRouteRequest) (ClusterRouteTarget, error)
	peers        []*collections.CollectionManager
	localMgr     *collections.CollectionManager
	enableRouter bool
}

func (s *simClusterTxnWatchSubmitter) SubmitCommandEntryV1(_ context.Context, _ []byte, _ ClusterRequestMetadata) (ClusterSubmitResult, error) {
	return ClusterSubmitResult{}, protocolError(iwire.ErrUnsupportedFeature, "single-command submit unused in txn/watch test")
}

func (s *simClusterTxnWatchSubmitter) ClusterSingleOwnerStatus(ctx context.Context) (ClusterSingleOwnerStatus, error) {
	s.mu.Lock()
	fn := s.onStatus
	st := s.status
	err := s.statusErr
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return st, err
}

func (s *simClusterTxnWatchSubmitter) SubmitReplicatedTransaction(ctx context.Context, groupID string, expectedTerm uint64, tx *collections.Transaction, writes []ClusterTxnWrite) error {
	s.mu.Lock()
	s.submitCalls++
	s.lastGroupID = groupID
	s.lastTerm = expectedTerm
	s.lastWrites = append([]ClusterTxnWrite(nil), writes...)
	fn := s.onSubmit
	submitErr := s.submitErr
	st := s.status
	peers := append([]*collections.CollectionManager(nil), s.peers...)
	s.mu.Unlock()

	if fn != nil {
		return fn(ctx, groupID, expectedTerm, tx, writes)
	}
	if submitErr != nil {
		return submitErr
	}
	if !st.SingleOwner || !st.Leader || st.GroupID != groupID || st.Term != expectedTerm {
		return ErrClusterTxnSteppedDown
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	// Replicate staged writes identically onto follower CollectionManagers.
	for _, peer := range peers {
		peerTx, err := peer.BeginTransaction(collections.TransactionOptions{})
		if err != nil {
			return fmt.Errorf("peer BeginTransaction: %w", err)
		}
		for _, w := range writes {
			switch w.Op {
			case ClusterTxnWritePut:
				if _, err := peerTx.Insert(w.Collection, w.DocumentID, w.Document); err != nil {
					if errors.Is(err, collections.ErrDuplicateDocumentID) || errors.Is(err, collections.ErrDocumentExists) {
						if _, rerr := peerTx.Replace(w.Collection, w.DocumentID, w.Document); rerr != nil {
							_ = peerTx.Abort()
							return fmt.Errorf("peer Replace: %w", rerr)
						}
					} else {
						_ = peerTx.Abort()
						return fmt.Errorf("peer Insert: %w", err)
					}
				}
			case ClusterTxnWriteUpdate:
				_, _, err := peerTx.Update(w.Collection, w.DocumentID, func(current []byte) ([]byte, bool, error) {
					if bytes.Equal(current, w.Document) {
						return current, false, nil
					}
					return w.Document, true, nil
				})
				if err != nil {
					_ = peerTx.Abort()
					return fmt.Errorf("peer Update: %w", err)
				}
			case ClusterTxnWriteDelete:
				if _, err := peerTx.Delete(w.Collection, w.DocumentID); err != nil {
					_ = peerTx.Abort()
					return fmt.Errorf("peer Delete: %w", err)
				}
			default:
				_ = peerTx.Abort()
				return fmt.Errorf("unknown write op %d", w.Op)
			}
		}
		if err := peerTx.Commit(ctx); err != nil {
			_ = peerTx.Abort()
			return fmt.Errorf("peer Commit: %w", err)
		}
	}
	return nil
}

type simRoutedClusterTxnWatchSubmitter struct {
	*simClusterTxnWatchSubmitter
}

func (s *simRoutedClusterTxnWatchSubmitter) ClusterRoute(ctx context.Context, req ClusterRouteRequest) (ClusterRouteTarget, error) {
	s.mu.Lock()
	fn := s.routeFn
	st := s.status
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return ClusterRouteTarget{
		GroupID:       st.GroupID,
		PlacementMode: "collection",
		LeaderHint:    st.LeaderHint,
	}, nil
}

func newSimClusterNode(tb testing.TB, id string, submitter ClusterSubmitter, simSub *simClusterTxnWatchSubmitter) *simClusterNode {
	tb.Helper()
	dir := tb.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		tb.Fatalf("backenddb.Open(%s): %v", id, err)
	}
	mgr := collections.NewCollectionManager(db)
	if err := mgr.EnableChangeStreamHistory(512); err != nil {
		_ = mgr.Close()
		_ = db.Close()
		tb.Fatalf("EnableChangeStreamHistory(%s): %v", id, err)
	}
	if simSub != nil {
		simSub.localMgr = mgr
	}
	srv := NewServer(ServerOptions{
		Collections:      mgr,
		Backend:          db,
		ClusterSubmitter: submitter,
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		_ = mgr.Close()
		_ = db.Close()
		tb.Fatalf("net.Listen(%s): %v", id, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	serveCh := make(chan error, 1)
	go func() {
		serveCh <- srv.Serve(ctx, ln)
	}()
	n := &simClusterNode{
		id:        id,
		db:        db,
		mgr:       mgr,
		server:    srv,
		ln:        ln,
		addr:      ln.Addr().String(),
		cancel:    cancel,
		serveCh:   serveCh,
		submitter: simSub,
	}
	tb.Cleanup(func() {
		n.cancel()
		_ = n.server.Close()
		_ = n.ln.Close()
		<-n.serveCh
		_ = n.mgr.Close()
		_ = n.db.Close()
	})
	return n
}

func (n *simClusterNode) dialClient(tb testing.TB) *Client {
	tb.Helper()
	conn, err := net.Dial("tcp", n.addr)
	if err != nil {
		tb.Fatalf("net.Dial(%s): %v", n.id, err)
	}
	c := NewClient(conn)
	if err := c.Hello(context.Background()); err != nil {
		_ = c.Close()
		tb.Fatalf("Client.Hello(%s): %v", n.id, err)
	}
	tb.Cleanup(func() { _ = c.Close() })
	return c
}

func (n *simClusterNode) createJSONCollection(tb testing.TB, name string) {
	tb.Helper()
	if _, err := n.mgr.CreateCollection(&collections.CollectionMeta{
		Name: name,
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		tb.Fatalf("CreateCollection(%s, %s): %v", n.id, name, err)
	}
}

func commitTxnWithAck(ctx context.Context, c *Client, txnID uint64, ack AckPolicy) error {
	reqBytes := iwire.AppendTxnCommitRequest(nil, iwire.TxnCommitRequest{TxnID: txnID})
	_, err := c.commandSections(ctx, iwire.CommandTxnCommit,
		iwire.Section{ID: iwire.SectionTxnPayload, Bytes: reqBytes},
		ackSection(ack),
	)
	return err
}

func TestNativeWire_ClusterTxnMultiDocAckRaftCommittedAndFailover(t *testing.T) {
	ctx := context.Background()

	subA := &simClusterTxnWatchSubmitter{
		status: ClusterSingleOwnerStatus{
			SingleOwner: true,
			Leader:      true,
			GroupID:     "group-1",
			Term:        1,
		},
	}
	subB := &simClusterTxnWatchSubmitter{
		status: ClusterSingleOwnerStatus{
			SingleOwner: true,
			Leader:      false,
			GroupID:     "group-1",
			Term:        1,
			LeaderHint:  "nodeA",
		},
	}
	nodeA := newSimClusterNode(t, "nodeA", &simRoutedClusterTxnWatchSubmitter{subA}, subA)
	nodeB := newSimClusterNode(t, "nodeB", &simRoutedClusterTxnWatchSubmitter{subB}, subB)
	subA.peers = []*collections.CollectionManager{nodeB.mgr}
	subB.peers = []*collections.CollectionManager{nodeA.mgr}

	for _, colName := range []string{"accounts", "ledger"} {
		nodeA.createJSONCollection(t, colName)
		nodeB.createJSONCollection(t, colName)
	}

	cA := nodeA.dialClient(t)
	cB := nodeB.dialClient(t)

	// Follower must reject BeginTxn with ErrReadOnly + leader_hint.
	_, err := cB.BeginTxn(ctx)
	var wireErr *WireError
	if !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrReadOnly || !strings.Contains(wireErr.Message, "leader_hint=nodeA") {
		t.Fatalf("follower BeginTxn expected ErrReadOnly with leader_hint=nodeA, got %v", err)
	}

	// Leader commits multi-doc transaction with explicit AckRaftCommitted.
	txnID, err := cA.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("leader BeginTxn: %v", err)
	}
	if err := cA.TxnInsert(ctx, txnID, "accounts", []byte("a1"), []byte(`{"_id":"a1","bal":100}`)); err != nil {
		t.Fatalf("TxnInsert accounts: %v", err)
	}
	if err := cA.TxnInsert(ctx, txnID, "ledger", []byte("l1"), []byte(`{"_id":"l1","delta":100}`)); err != nil {
		t.Fatalf("TxnInsert ledger: %v", err)
	}
	if err := commitTxnWithAck(ctx, cA, txnID, iwire.AckRaftCommitted); err != nil {
		t.Fatalf("commitTxnWithAck(AckRaftCommitted): %v", err)
	}

	subA.mu.Lock()
	if subA.submitCalls != 1 || subA.lastGroupID != "group-1" || subA.lastTerm != 1 || len(subA.lastWrites) != 2 {
		t.Fatalf("unexpected submitter state: calls=%d group=%q term=%d writes=%d", subA.submitCalls, subA.lastGroupID, subA.lastTerm, len(subA.lastWrites))
	}
	subA.mu.Unlock()

	// Both nodeA and replicated follower nodeB observe the committed documents.
	for _, n := range []*simClusterNode{nodeA, nodeB} {
		colA, err := n.mgr.OpenCollection("accounts")
		if err != nil {
			t.Fatalf("%s OpenCollection(accounts): %v", n.id, err)
		}
		got, err := colA.Get([]byte("a1"))
		if err != nil || string(got) != `{"_id":"a1","bal":100}` {
			t.Fatalf("%s accounts/a1 = %q, err=%v", n.id, string(got), err)
		}
		colL, err := n.mgr.OpenCollection("ledger")
		if err != nil {
			t.Fatalf("%s OpenCollection(ledger): %v", n.id, err)
		}
		gotL, err := colL.Get([]byte("l1"))
		if err != nil || string(gotL) != `{"_id":"l1","delta":100}` {
			t.Fatalf("%s ledger/l1 = %q, err=%v", n.id, string(gotL), err)
		}
	}

	// Simulate Raft leader failover to nodeB (term 2).
	subA.mu.Lock()
	subA.status = ClusterSingleOwnerStatus{
		SingleOwner: true,
		Leader:      false,
		GroupID:     "group-1",
		Term:        2,
		LeaderHint:  "nodeB",
	}
	subA.mu.Unlock()
	subB.mu.Lock()
	subB.status = ClusterSingleOwnerStatus{
		SingleOwner: true,
		Leader:      true,
		GroupID:     "group-1",
		Term:        2,
	}
	subB.mu.Unlock()

	// Old leader nodeA fails closed with ErrReadOnly + leader_hint=nodeB.
	if _, err := cA.BeginTxn(ctx); !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrReadOnly || !strings.Contains(wireErr.Message, "leader_hint=nodeB") {
		t.Fatalf("old leader BeginTxn expected ErrReadOnly with leader_hint=nodeB, got %v", err)
	}

	// New leader nodeB commits update + delete using default CommitTxn (upgraded to AckRaftCommitted).
	txn2, err := cB.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("nodeB BeginTxn: %v", err)
	}
	found, mod, err := cB.TxnUpdate(ctx, txn2, "accounts", []byte("a1"), []byte(`{"_id":"a1","bal":75}`))
	if err != nil || !found || !mod {
		t.Fatalf("nodeB TxnUpdate: found=%v mod=%v err=%v", found, mod, err)
	}
	deleted, err := cB.TxnDelete(ctx, txn2, "ledger", []byte("l1"))
	if err != nil || !deleted {
		t.Fatalf("nodeB TxnDelete: deleted=%v err=%v", deleted, err)
	}
	if err := cB.CommitTxn(ctx, txn2); err != nil {
		t.Fatalf("nodeB CommitTxn: %v", err)
	}

	subB.mu.Lock()
	if subB.submitCalls != 1 || subB.lastTerm != 2 || len(subB.lastWrites) != 2 {
		t.Fatalf("unexpected nodeB submit state: calls=%d term=%d writes=%+v", subB.submitCalls, subB.lastTerm, subB.lastWrites)
	}
	if subB.lastWrites[0].Op != ClusterTxnWriteUpdate || subB.lastWrites[1].Op != ClusterTxnWriteDelete {
		t.Fatalf("unexpected staged write ops: %+v", subB.lastWrites)
	}
	subB.mu.Unlock()

	// Verify nodeA received replicated update + delete.
	colA, _ := nodeA.mgr.OpenCollection("accounts")
	if got, err := colA.Get([]byte("a1")); err != nil || string(got) != `{"_id":"a1","bal":75}` {
		t.Fatalf("nodeA accounts/a1 after failover = %q, err=%v", string(got), err)
	}
	colL, _ := nodeA.mgr.OpenCollection("ledger")
	if got, err := colL.Get([]byte("l1")); err != nil || got != nil {
		t.Fatalf("nodeA ledger/l1 after failover expected nil, got %q err=%v", string(got), err)
	}
}

func TestNativeWire_ClusterTxnSteppedDownAndAmbiguousCommit(t *testing.T) {
	ctx := context.Background()

	t.Run("stepped_down_during_commit_never_commits_locally", func(t *testing.T) {
		sub := &simClusterTxnWatchSubmitter{
			status: ClusterSingleOwnerStatus{
				SingleOwner: true,
				Leader:      true,
				GroupID:     "group-1",
				Term:        3,
			},
		}
		node := newSimClusterNode(t, "node1", sub, sub)
		node.createJSONCollection(t, "items")
		c := node.dialClient(t)

		txnID, err := c.BeginTxn(ctx)
		if err != nil {
			t.Fatalf("BeginTxn: %v", err)
		}
		if err := c.TxnInsert(ctx, txnID, "items", []byte("k1"), []byte(`{"_id":"k1"}`)); err != nil {
			t.Fatalf("TxnInsert: %v", err)
		}

		// Step down right as SubmitReplicatedTransaction executes.
		sub.mu.Lock()
		sub.onSubmit = func(_ context.Context, _ string, _ uint64, _ *collections.Transaction, _ []ClusterTxnWrite) error {
			sub.mu.Lock()
			sub.status.Leader = false
			sub.status.Term = 4
			sub.status.LeaderHint = "node2"
			sub.mu.Unlock()
			return ErrClusterTxnSteppedDown
		}
		sub.mu.Unlock()

		err = c.CommitTxn(ctx, txnID)
		var wireErr *WireError
		if !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrReadOnly || !strings.Contains(wireErr.Message, "leader_hint=node2") {
			t.Fatalf("expected ErrReadOnly with leader_hint=node2, got %v", err)
		}

		// Verify document was NOT committed locally.
		col, err := node.mgr.OpenCollection("items")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if doc, err := col.Get([]byte("k1")); err != nil || doc != nil {
			t.Fatalf("expected k1 uncommitted after step-down, got %q err=%v", string(doc), err)
		}
	})

	t.Run("ambiguous_commit_returns_ErrCommitAmbiguous", func(t *testing.T) {
		sub := &simClusterTxnWatchSubmitter{
			status: ClusterSingleOwnerStatus{
				SingleOwner: true,
				Leader:      true,
				GroupID:     "group-1",
				Term:        5,
			},
			submitErr: raftcluster.ErrCommitAmbiguous,
		}
		node := newSimClusterNode(t, "node1", sub, sub)
		node.createJSONCollection(t, "items")
		c := node.dialClient(t)

		txnID, err := c.BeginTxn(ctx)
		if err != nil {
			t.Fatalf("BeginTxn: %v", err)
		}
		if err := c.TxnInsert(ctx, txnID, "items", []byte("k2"), []byte(`{"_id":"k2"}`)); err != nil {
			t.Fatalf("TxnInsert: %v", err)
		}
		err = c.CommitTxn(ctx, txnID)
		var wireErr *WireError
		if !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrCommitAmbiguous {
			t.Fatalf("expected ErrCommitAmbiguous, got %v", err)
		}
	})

	t.Run("term_change_mid_txn_rejected", func(t *testing.T) {
		sub := &simClusterTxnWatchSubmitter{
			status: ClusterSingleOwnerStatus{
				SingleOwner: true,
				Leader:      true,
				GroupID:     "group-1",
				Term:        7,
			},
		}
		node := newSimClusterNode(t, "node1", sub, sub)
		node.createJSONCollection(t, "items")
		c := node.dialClient(t)

		txnID, err := c.BeginTxn(ctx)
		if err != nil {
			t.Fatalf("BeginTxn: %v", err)
		}
		sub.mu.Lock()
		sub.status.Term = 8
		sub.mu.Unlock()

		err = c.TxnInsert(ctx, txnID, "items", []byte("k3"), []byte(`{"_id":"k3"}`))
		var wireErr *WireError
		if !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrReadOnly {
			t.Fatalf("expected ErrReadOnly on term change during TxnInsert, got %v", err)
		}
	})
}

func TestNativeWire_ClusterTxnWatchFailClosedUnsupportedAndForeignGroup(t *testing.T) {
	ctx := context.Background()

	t.Run("submitter_without_provider_fails_closed", func(t *testing.T) {
		node := newSimClusterNode(t, "no-provider", &stubBasicClusterSubmitter{}, nil)
		node.createJSONCollection(t, "items")
		c := node.dialClient(t)

		var wireErr *WireError
		if _, err := c.BeginTxn(ctx); !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrUnsupportedFeature {
			t.Fatalf("BeginTxn expected ErrUnsupportedFeature, got %v", err)
		}
		if _, err := c.WatchOpen(ctx, WatchOpenOptions{Collection: "items"}); !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrUnsupportedFeature {
			t.Fatalf("WatchOpen expected ErrUnsupportedFeature, got %v", err)
		}
	})

	t.Run("foreign_group_route_rejected", func(t *testing.T) {
		sub := &simClusterTxnWatchSubmitter{
			status: ClusterSingleOwnerStatus{
				SingleOwner: true,
				Leader:      true,
				GroupID:     "group-local",
				Term:        1,
			},
			routeFn: func(_ context.Context, req ClusterRouteRequest) (ClusterRouteTarget, error) {
				if req.Collection == "foreign_col" {
					return ClusterRouteTarget{
						GroupID:       "group-remote",
						PlacementMode: "collection",
						LeaderHint:    "node-remote",
					}, nil
				}
				return ClusterRouteTarget{
					GroupID:       "group-local",
					PlacementMode: "collection",
				}, nil
			},
		}
		node := newSimClusterNode(t, "routed", &simRoutedClusterTxnWatchSubmitter{sub}, sub)
		node.createJSONCollection(t, "local_col")
		node.createJSONCollection(t, "foreign_col")
		c := node.dialClient(t)

		txnID, err := c.BeginTxn(ctx)
		if err != nil {
			t.Fatalf("BeginTxn: %v", err)
		}
		var wireErr *WireError
		if err := c.TxnInsert(ctx, txnID, "foreign_col", []byte("f1"), []byte(`{"_id":"f1"}`)); !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrReadOnly {
			t.Fatalf("TxnInsert foreign_col expected ErrReadOnly, got %v", err)
		}
		if _, err := c.TxnDelete(ctx, txnID, "foreign_col", []byte("f1")); !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrReadOnly {
			t.Fatalf("TxnDelete foreign_col expected ErrReadOnly, got %v", err)
		}
		if _, err := c.WatchOpen(ctx, WatchOpenOptions{Collection: "foreign_col"}); !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrReadOnly {
			t.Fatalf("WatchOpen foreign_col expected ErrReadOnly, got %v", err)
		}
		// Local collection succeeds.
		if err := c.TxnInsert(ctx, txnID, "local_col", []byte("l1"), []byte(`{"_id":"l1"}`)); err != nil {
			t.Fatalf("TxnInsert local_col: %v", err)
		}
		if err := c.CommitTxn(ctx, txnID); err != nil {
			t.Fatalf("CommitTxn local_col: %v", err)
		}
	})

	t.Run("prefix_and_dbwide_watch_locality", func(t *testing.T) {
		sub := &simClusterTxnWatchSubmitter{
			status: ClusterSingleOwnerStatus{
				SingleOwner:       true,
				Leader:            true,
				GroupID:           "group-local",
				Term:              1,
				DatabaseWideOwned: false,
				OwnsPrefix: func(prefix string) bool {
					return prefix == "app_"
				},
			},
		}
		node := newSimClusterNode(t, "prefix-node", sub, sub)
		node.createJSONCollection(t, "app_events")
		c := node.dialClient(t)

		var wireErr *WireError
		// Unowned prefix rejected.
		if _, err := c.WatchOpen(ctx, WatchOpenOptions{CollectionPrefix: "other_"}); !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrUnsupportedFeature {
			t.Fatalf("WatchOpen unowned prefix expected ErrUnsupportedFeature, got %v", err)
		}
		// DB-wide rejected when OwnsPrefix("") is false.
		if _, err := c.WatchOpen(ctx, WatchOpenOptions{}); !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrUnsupportedFeature {
			t.Fatalf("WatchOpen db-wide expected ErrUnsupportedFeature, got %v", err)
		}
		// Owned prefix succeeds.
		res, err := c.WatchOpen(ctx, WatchOpenOptions{CollectionPrefix: "app_"})
		if err != nil || res.WatchID == 0 {
			t.Fatalf("WatchOpen owned prefix: res=%+v err=%v", res, err)
		}
		if _, err := c.WatchClose(ctx, res.WatchID); err != nil {
			t.Fatalf("WatchClose: %v", err)
		}
	})
}

func TestNativeWire_ClusterWatchFailoverResumeContinuity(t *testing.T) {
	ctx := context.Background()

	subA := &simClusterTxnWatchSubmitter{
		status: ClusterSingleOwnerStatus{
			SingleOwner: true,
			Leader:      true,
			GroupID:     "group-1",
			Term:        1,
		},
	}
	subB := &simClusterTxnWatchSubmitter{
		status: ClusterSingleOwnerStatus{
			SingleOwner: true,
			Leader:      false,
			GroupID:     "group-1",
			Term:        1,
			LeaderHint:  "nodeA",
		},
	}
	nodeA := newSimClusterNode(t, "nodeA", &simRoutedClusterTxnWatchSubmitter{subA}, subA)
	nodeB := newSimClusterNode(t, "nodeB", &simRoutedClusterTxnWatchSubmitter{subB}, subB)
	subA.peers = []*collections.CollectionManager{nodeB.mgr}
	subB.peers = []*collections.CollectionManager{nodeA.mgr}

	nodeA.createJSONCollection(t, "events")
	nodeB.createJSONCollection(t, "events")

	writerA := nodeA.dialClient(t)
	watcherA := nodeA.dialClient(t)
	writerB := nodeB.dialClient(t)
	watcherB := nodeB.dialClient(t)

	// Open watch on leader nodeA.
	openA, err := watcherA.WatchOpen(ctx, WatchOpenOptions{Collection: "events"})
	if err != nil {
		t.Fatalf("watcherA WatchOpen: %v", err)
	}

	// Commit 2 events on leader nodeA.
	tx1, err := writerA.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("writerA BeginTxn: %v", err)
	}
	if err := writerA.TxnInsert(ctx, tx1, "events", []byte("e1"), []byte(`{"_id":"e1","n":1}`)); err != nil {
		t.Fatalf("TxnInsert e1: %v", err)
	}
	if err := writerA.TxnInsert(ctx, tx1, "events", []byte("e2"), []byte(`{"_id":"e2","n":2}`)); err != nil {
		t.Fatalf("TxnInsert e2: %v", err)
	}
	if err := writerA.CommitTxn(ctx, tx1); err != nil {
		t.Fatalf("writerA CommitTxn: %v", err)
	}

	var seenIDs []string
	var lastToken []byte
	for len(seenIDs) < 2 {
		batch, err := watcherA.WatchNext(ctx, openA.WatchID, 16, 1000)
		if err != nil {
			t.Fatalf("watcherA WatchNext: %v", err)
		}
		for _, ev := range batch.Events {
			seenIDs = append(seenIDs, string(ev.DocumentID))
			lastToken = ev.Token
		}
	}
	if len(lastToken) == 0 {
		t.Fatal("expected non-empty resume token after e1, e2")
	}

	// Failover: nodeA steps down, nodeB becomes leader (term 2).
	subA.mu.Lock()
	subA.status = ClusterSingleOwnerStatus{
		SingleOwner: true,
		Leader:      false,
		GroupID:     "group-1",
		Term:        2,
		LeaderHint:  "nodeB",
	}
	subA.mu.Unlock()
	subB.mu.Lock()
	subB.status = ClusterSingleOwnerStatus{
		SingleOwner: true,
		Leader:      true,
		GroupID:     "group-1",
		Term:        2,
	}
	subB.mu.Unlock()

	// Commit 2 more events on new leader nodeB BEFORE watcherA polls again.
	tx2, err := writerB.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("writerB BeginTxn: %v", err)
	}
	if err := writerB.TxnInsert(ctx, tx2, "events", []byte("e3"), []byte(`{"_id":"e3","n":3}`)); err != nil {
		t.Fatalf("TxnInsert e3: %v", err)
	}
	if err := writerB.TxnInsert(ctx, tx2, "events", []byte("e4"), []byte(`{"_id":"e4","n":4}`)); err != nil {
		t.Fatalf("TxnInsert e4: %v", err)
	}
	if err := writerB.CommitTxn(ctx, tx2); err != nil {
		t.Fatalf("writerB CommitTxn: %v", err)
	}

	// Old watch on stepped-down nodeA MUST fail with ErrReadOnly + leader_hint=nodeB.
	_, err = watcherA.WatchNext(ctx, openA.WatchID, 16, 200)
	var wireErr *WireError
	if !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrReadOnly || !strings.Contains(wireErr.Message, "leader_hint=nodeB") {
		t.Fatalf("stepped-down WatchNext expected ErrReadOnly with leader_hint=nodeB, got %v", err)
	}

	// Client reconnects to new leader nodeB using lastToken (ResumeAfter).
	openB, err := watcherB.WatchOpen(ctx, WatchOpenOptions{
		Collection:  "events",
		ResumeAfter: lastToken,
	})
	if err != nil {
		t.Fatalf("watcherB WatchOpen(ResumeAfter): %v", err)
	}

	// Commit a live event e5 on nodeB while watcherB is open.
	tx3, err := writerB.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("writerB BeginTxn 3: %v", err)
	}
	if err := writerB.TxnInsert(ctx, tx3, "events", []byte("e5"), []byte(`{"_id":"e5","n":5}`)); err != nil {
		t.Fatalf("TxnInsert e5: %v", err)
	}
	if err := writerB.CommitTxn(ctx, tx3); err != nil {
		t.Fatalf("writerB CommitTxn 3: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for len(seenIDs) < 5 && time.Now().Before(deadline) {
		batch, err := watcherB.WatchNext(ctx, openB.WatchID, 16, 200)
		if err != nil {
			t.Fatalf("watcherB WatchNext: %v", err)
		}
		for _, ev := range batch.Events {
			seenIDs = append(seenIDs, string(ev.DocumentID))
		}
	}

	want := []string{"e1", "e2", "e3", "e4", "e5"}
	if strings.Join(seenIDs, ",") != strings.Join(want, ",") {
		t.Fatalf("watch failover sequence mismatch: got %v want %v", seenIDs, want)
	}
}

func TestNativeWire_ClusterLockOrderingNoDeadlockOnSlowProvider(t *testing.T) {
	ctx := context.Background()

	entered := make(chan struct{})
	release := make(chan struct{})
	var blockStatus atomic.Bool

	sub := &simClusterTxnWatchSubmitter{
		status: ClusterSingleOwnerStatus{
			SingleOwner: true,
			Leader:      true,
			GroupID:     "group-1",
			Term:        1,
		},
	}
	sub.onStatus = func(callCtx context.Context) (ClusterSingleOwnerStatus, error) {
		if blockStatus.CompareAndSwap(true, false) {
			close(entered)
			select {
			case <-release:
			case <-callCtx.Done():
				return ClusterSingleOwnerStatus{}, callCtx.Err()
			}
		}
		sub.mu.Lock()
		st := sub.status
		sub.mu.Unlock()
		return st, nil
	}

	node := newSimClusterNode(t, "slow-provider", sub, sub)
	node.createJSONCollection(t, "items")

	inProc, cleanup, err := NewInProcessClient(ctx, node.server)
	if err != nil {
		t.Fatalf("NewInProcessClient: %v", err)
	}
	openRes, err := inProc.WatchOpen(ctx, WatchOpenOptions{Collection: "items"})
	if err != nil {
		_ = cleanup()
		t.Fatalf("WatchOpen: %v", err)
	}

	blockStatus.Store(true)
	watchDone := make(chan error, 1)
	go func() {
		_, werr := inProc.WatchNext(ctx, openRes.WatchID, 8, 100)
		watchDone <- werr
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		close(release)
		_ = cleanup()
		t.Fatal("timed out waiting for WatchNext to enter ClusterSingleOwnerStatus")
	}

	// While WatchNext is blocked in ClusterSingleOwnerStatus, calling
	// closeTxnAndWatchState() (which acquires state.mu and tw.mu) MUST NOT deadlock.
	closeDone := make(chan struct{})
	go func() {
		inProc.local.state.closeTxnAndWatchState()
		close(closeDone)
	}()

	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		close(release)
		<-watchDone
		_ = cleanup()
		t.Fatal("closeTxnAndWatchState deadlocked while ClusterSingleOwnerStatus was in flight")
	}

	close(release)
	<-watchDone
	if err := cleanup(); err != nil {
		t.Fatalf("cleanup returned error: %v", err)
	}
}

func TestNativeWire_ClusterTxnCommitAckPolicyEnforcement(t *testing.T) {
	ctx := context.Background()

	newLeaderSubmitter := func() *simClusterTxnWatchSubmitter {
		return &simClusterTxnWatchSubmitter{
			status: ClusterSingleOwnerStatus{
				SingleOwner: true,
				Leader:      true,
				GroupID:     "group-ack",
				Term:        1,
			},
		}
	}

	t.Run("explicit_ack_synced_without_backend_fails_closed", func(t *testing.T) {
		dir := t.TempDir()
		db, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("backenddb.Open: %v", err)
		}
		defer func() { _ = db.Close() }()
		mgr := collections.NewCollectionManager(db)
		defer func() { _ = mgr.Close() }()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "items",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}

		sub := newLeaderSubmitter()
		srv := NewServer(ServerOptions{
			Collections:      mgr,
			Backend:          nil,
			ClusterSubmitter: sub,
		})
		defer func() { _ = srv.Close() }()

		client, cleanup, err := NewInProcessClient(ctx, srv)
		if err != nil {
			t.Fatalf("NewInProcessClient: %v", err)
		}
		defer func() { _ = cleanup() }()

		txID, err := client.BeginTxn(ctx)
		if err != nil {
			t.Fatalf("BeginTxn: %v", err)
		}
		if err := client.TxnInsert(ctx, txID, "items", []byte("doc-no-backend"), []byte(`{"_id":"doc-no-backend","v":1}`)); err != nil {
			t.Fatalf("TxnInsert: %v", err)
		}

		err = commitTxnWithAck(ctx, client, txID, iwire.AckSynced)
		var wireErr *WireError
		if !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrDurabilityUnavailable {
			t.Fatalf("commitTxnWithAck(AckSynced) without backend expected ErrDurabilityUnavailable, got %v", err)
		}
		sub.mu.Lock()
		calls := sub.submitCalls
		sub.mu.Unlock()
		if calls != 0 {
			t.Fatalf("expected 0 submit calls on pre-publication rejection, got %d", calls)
		}

		col, err := mgr.OpenCollection("items")
		if err != nil {
			t.Fatalf("GetCollection: %v", err)
		}
		if doc, err := col.Get([]byte("doc-no-backend")); err != nil || doc != nil {
			t.Fatalf("expected uncommitted doc to be absent, got %q err=%v", string(doc), err)
		}
		// Transaction handle should remain intact after pre-publication ack rejection.
		if err := client.AbortTxn(ctx, txID); err != nil {
			t.Fatalf("AbortTxn after rejected commit: %v", err)
		}
	})

	t.Run("default_ack_synced_without_backend_fails_closed", func(t *testing.T) {
		dir := t.TempDir()
		db, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("backenddb.Open: %v", err)
		}
		defer func() { _ = db.Close() }()
		mgr := collections.NewCollectionManager(db)
		defer func() { _ = mgr.Close() }()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "items",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}

		sub := newLeaderSubmitter()
		srv := NewServer(ServerOptions{
			Collections:      mgr,
			Backend:          nil,
			ClusterSubmitter: sub,
			DefaultAckPolicy: iwire.AckSynced,
		})
		defer func() { _ = srv.Close() }()

		client, cleanup, err := NewInProcessClient(ctx, srv)
		if err != nil {
			t.Fatalf("NewInProcessClient: %v", err)
		}
		defer func() { _ = cleanup() }()

		txID, err := client.BeginTxn(ctx)
		if err != nil {
			t.Fatalf("BeginTxn: %v", err)
		}
		if err := client.TxnInsert(ctx, txID, "items", []byte("doc-default-synced"), []byte(`{"_id":"doc-default-synced","v":2}`)); err != nil {
			t.Fatalf("TxnInsert: %v", err)
		}

		err = client.CommitTxn(ctx, txID)
		var wireErr *WireError
		if !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrDurabilityUnavailable {
			t.Fatalf("CommitTxn with DefaultAckPolicy=AckSynced without backend expected ErrDurabilityUnavailable, got %v", err)
		}
		sub.mu.Lock()
		calls := sub.submitCalls
		sub.mu.Unlock()
		if calls != 0 {
			t.Fatalf("expected 0 submit calls on pre-publication default AckSynced rejection, got %d", calls)
		}
		if err := client.AbortTxn(ctx, txID); err != nil {
			t.Fatalf("AbortTxn after rejected default AckSynced commit: %v", err)
		}
	})

	t.Run("explicit_ack_synced_with_backend_succeeds_and_checkpoints", func(t *testing.T) {
		dir := t.TempDir()
		db, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("backenddb.Open: %v", err)
		}
		mgr := collections.NewCollectionManager(db)
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "items",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			_ = mgr.Close()
			_ = db.Close()
			t.Fatalf("CreateCollection: %v", err)
		}

		sub := newLeaderSubmitter()
		srv := NewServer(ServerOptions{
			Collections:      mgr,
			Backend:          db,
			ClusterSubmitter: sub,
		})
		client, cleanup, err := NewInProcessClient(ctx, srv)
		if err != nil {
			_ = srv.Close()
			_ = mgr.Close()
			_ = db.Close()
			t.Fatalf("NewInProcessClient: %v", err)
		}

		txID, err := client.BeginTxn(ctx)
		if err != nil {
			t.Fatalf("BeginTxn: %v", err)
		}
		wantDoc := []byte(`{"_id":"doc-synced","v":3}`)
		if err := client.TxnInsert(ctx, txID, "items", []byte("doc-synced"), wantDoc); err != nil {
			t.Fatalf("TxnInsert: %v", err)
		}
		if err := commitTxnWithAck(ctx, client, txID, iwire.AckSynced); err != nil {
			t.Fatalf("commitTxnWithAck(AckSynced) with backend: %v", err)
		}

		sub.mu.Lock()
		calls := sub.submitCalls
		sub.mu.Unlock()
		if calls != 1 {
			t.Fatalf("expected 1 submit call, got %d", calls)
		}

		if err := cleanup(); err != nil {
			t.Fatalf("cleanup: %v", err)
		}
		if err := srv.Close(); err != nil {
			t.Fatalf("srv.Close: %v", err)
		}
		if err := mgr.Close(); err != nil {
			t.Fatalf("mgr.Close: %v", err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("db.Close: %v", err)
		}

		db2, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("reopen backenddb.Open: %v", err)
		}
		defer func() { _ = db2.Close() }()
		mgr2 := collections.NewCollectionManager(db2)
		defer func() { _ = mgr2.Close() }()
		col2, err := mgr2.OpenCollection("items")
		if err != nil {
			t.Fatalf("reopen GetCollection: %v", err)
		}
		got, err := col2.Get([]byte("doc-synced"))
		if err != nil {
			t.Fatalf("reopen Get(doc-synced): %v", err)
		}
		if !bytes.Equal(got, wantDoc) {
			t.Fatalf("reopen doc mismatch: got %q want %q", got, wantDoc)
		}
	})

	t.Run("explicit_and_default_ack_flushed_succeeds", func(t *testing.T) {
		sub := newLeaderSubmitter()
		node := newSimClusterNode(t, "ack-flushed", sub, sub)
		node.createJSONCollection(t, "items")

		client, cleanup, err := NewInProcessClient(ctx, node.server)
		if err != nil {
			t.Fatalf("NewInProcessClient: %v", err)
		}
		defer func() { _ = cleanup() }()

		tx1, err := client.BeginTxn(ctx)
		if err != nil {
			t.Fatalf("BeginTxn 1: %v", err)
		}
		want1 := []byte(`{"_id":"doc-flushed-1","v":4}`)
		if err := client.TxnInsert(ctx, tx1, "items", []byte("doc-flushed-1"), want1); err != nil {
			t.Fatalf("TxnInsert 1: %v", err)
		}
		if err := commitTxnWithAck(ctx, client, tx1, iwire.AckFlushed); err != nil {
			t.Fatalf("commitTxnWithAck(AckFlushed): %v", err)
		}

		col, err := node.mgr.OpenCollection("items")
		if err != nil {
			t.Fatalf("GetCollection: %v", err)
		}
		got1, err := col.Get([]byte("doc-flushed-1"))
		if err != nil {
			t.Fatalf("Get(doc-flushed-1): %v", err)
		}
		if !bytes.Equal(got1, want1) {
			t.Fatalf("doc-flushed-1 mismatch: got %q want %q", got1, want1)
		}

		// Also verify DefaultAckPolicy: AckFlushed with omitted SectionAckPolicy.
		srvFlushed := NewServer(ServerOptions{
			Collections:      node.mgr,
			Backend:          node.db,
			ClusterSubmitter: sub,
			DefaultAckPolicy: iwire.AckFlushed,
		})
		defer func() { _ = srvFlushed.Close() }()
		client2, cleanup2, err := NewInProcessClient(ctx, srvFlushed)
		if err != nil {
			t.Fatalf("NewInProcessClient 2: %v", err)
		}
		defer func() { _ = cleanup2() }()

		tx2, err := client2.BeginTxn(ctx)
		if err != nil {
			t.Fatalf("BeginTxn 2: %v", err)
		}
		want2 := []byte(`{"_id":"doc-flushed-2","v":5}`)
		if err := client2.TxnInsert(ctx, tx2, "items", []byte("doc-flushed-2"), want2); err != nil {
			t.Fatalf("TxnInsert 2: %v", err)
		}
		if err := client2.CommitTxn(ctx, tx2); err != nil {
			t.Fatalf("CommitTxn(default AckFlushed): %v", err)
		}
		got2, err := col.Get([]byte("doc-flushed-2"))
		if err != nil {
			t.Fatalf("Get(doc-flushed-2): %v", err)
		}
		if !bytes.Equal(got2, want2) {
			t.Fatalf("doc-flushed-2 mismatch: got %q want %q", got2, want2)
		}
	})
}

func TestNativeWire_ClusterTxnGetFailClosedOnStepDownOrTermChange(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name       string
		withRouter bool
	}{
		{name: "with_route_provider", withRouter: true},
		{name: "without_route_provider", withRouter: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sub := &simClusterTxnWatchSubmitter{
				status: ClusterSingleOwnerStatus{
					SingleOwner: true,
					Leader:      true,
					GroupID:     "group-1",
					Term:        3,
				},
			}
			var submitter ClusterSubmitter = sub
			if tc.withRouter {
				submitter = &simRoutedClusterTxnWatchSubmitter{simClusterTxnWatchSubmitter: sub}
			}
			node := newSimClusterNode(t, "node1", submitter, sub)
			node.createJSONCollection(t, "items")
			c := node.dialClient(t)

			// Seed a document so TxnGet succeeds before failover.
			seedTxn, err := c.BeginTxn(ctx)
			if err != nil {
				t.Fatalf("seed BeginTxn: %v", err)
			}
			wantDoc := []byte(`{"_id":"k1","v":1}`)
			if err := c.TxnInsert(ctx, seedTxn, "items", []byte("k1"), wantDoc); err != nil {
				t.Fatalf("seed TxnInsert: %v", err)
			}
			if err := c.CommitTxn(ctx, seedTxn); err != nil {
				t.Fatalf("seed CommitTxn: %v", err)
			}

			roTxn, err := c.BeginTxn(ctx, collections.TransactionOptions{ReadOnly: true})
			if err != nil {
				t.Fatalf("BeginTxn(ReadOnly): %v", err)
			}
			defer func() { _ = c.AbortTxn(ctx, roTxn) }()

			rwTxn, err := c.BeginTxn(ctx)
			if err != nil {
				t.Fatalf("BeginTxn(ReadWrite): %v", err)
			}
			defer func() { _ = c.AbortTxn(ctx, rwTxn) }()

			for _, entry := range []struct {
				label string
				txnID uint64
			}{
				{label: "read_only", txnID: roTxn},
				{label: "read_write", txnID: rwTxn},
			} {
				got, found, err := c.TxnGet(ctx, entry.txnID, "items", []byte("k1"))
				if err != nil || !found || !bytes.Equal(got, wantDoc) {
					t.Fatalf("%s initial TxnGet: got=%q found=%v err=%v", entry.label, got, found, err)
				}
			}

			// Step down leader while keeping the collection routed to the same group.
			sub.mu.Lock()
			sub.status.Leader = false
			sub.status.Term = 4
			sub.status.LeaderHint = "node2"
			sub.mu.Unlock()

			for _, entry := range []struct {
				label string
				txnID uint64
			}{
				{label: "read_only", txnID: roTxn},
				{label: "read_write", txnID: rwTxn},
			} {
				_, _, err := c.TxnGet(ctx, entry.txnID, "items", []byte("k1"))
				var wireErr *WireError
				if !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrReadOnly || !strings.Contains(wireErr.Message, "leader_hint=node2") {
					t.Fatalf("%s TxnGet after step-down: expected ErrReadOnly with leader_hint=node2, got %v", entry.label, err)
				}
			}

			// Re-elect this node at a newer term; transactions opened in term 3 must still fail closed.
			sub.mu.Lock()
			sub.status.Leader = true
			sub.status.Term = 5
			sub.status.LeaderHint = "node1"
			sub.mu.Unlock()

			for _, entry := range []struct {
				label string
				txnID uint64
			}{
				{label: "read_only", txnID: roTxn},
				{label: "read_write", txnID: rwTxn},
			} {
				_, _, err := c.TxnGet(ctx, entry.txnID, "items", []byte("k1"))
				var wireErr *WireError
				if !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrReadOnly || !strings.Contains(wireErr.Message, "leader_hint=node1") {
					t.Fatalf("%s TxnGet after term change: expected ErrReadOnly with leader_hint=node1, got %v", entry.label, err)
				}
			}
		})
	}
}
