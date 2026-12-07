package nativewire

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	"github.com/snissn/gomap/TreeDB/internal/raftcluster"
)

type simShardState struct {
	mu       sync.Mutex
	term     uint64
	lsn      uint64
	docs     map[string][]byte            // "col\x00docID" -> doc
	prepared map[string][]ClusterTxnWrite // txnID -> writes
	aborted  map[string]int
	commitN  map[string]int
}

func newSimShardState(term uint64) *simShardState {
	return &simShardState{
		term:     term,
		docs:     make(map[string][]byte),
		prepared: make(map[string][]ClusterTxnWrite),
		aborted:  make(map[string]int),
		commitN:  make(map[string]int),
	}
}

func simShardDocKey(col string, docID []byte) string {
	return col + "\x00" + string(docID)
}

type simWatchEventSource struct {
	mu            sync.Mutex
	events        []collections.ChangeEvent
	pos           int
	lastToken     collections.ChangeResumeToken
	closed        bool
	notifyCh      chan struct{}
	nextErrOnce   error
	tryErrOnce    error
	failOnIndex   int // -1 disabled
	failWithErr   error
	failRemaining int
}

func newSimWatchEventSource(events []collections.ChangeEvent, resumeAfter []byte) *simWatchEventSource {
	var startTok collections.ChangeResumeToken
	startPos := 0
	if len(resumeAfter) == singleShardResumeTokenBytes {
		if parsed, err := collections.ParseChangeResumeTokenBytes(resumeAfter); err == nil {
			startTok = parsed
			for startPos < len(events) && events[startPos].Token.Compare(startTok) <= 0 {
				startPos++
			}
		}
	}
	return &simWatchEventSource{
		events:      append([]collections.ChangeEvent(nil), events...),
		pos:         startPos,
		lastToken:   startTok,
		notifyCh:    make(chan struct{}, 1),
		failOnIndex: -1,
	}
}

func (s *simWatchEventSource) pushEvent(ev collections.ChangeEvent) {
	s.mu.Lock()
	s.events = append(s.events, ev)
	s.mu.Unlock()
	select {
	case s.notifyCh <- struct{}{}:
	default:
	}
}

func (s *simWatchEventSource) TryNext() (collections.ChangeEvent, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return collections.ChangeEvent{}, false, collections.ErrChangeStreamClosed
	}
	if s.tryErrOnce != nil {
		err := s.tryErrOnce
		s.tryErrOnce = nil
		return collections.ChangeEvent{}, false, err
	}
	if s.failOnIndex >= 0 && s.pos == s.failOnIndex && s.failRemaining > 0 {
		s.failRemaining--
		return collections.ChangeEvent{}, false, s.failWithErr
	}
	if s.pos >= len(s.events) {
		return collections.ChangeEvent{}, false, nil
	}
	ev := s.events[s.pos]
	s.pos++
	s.lastToken = ev.Token
	return ev, true, nil
}

func (s *simWatchEventSource) Next(ctx context.Context) (collections.ChangeEvent, error) {
	for {
		ev, ok, err := s.TryNext()
		if err != nil {
			return collections.ChangeEvent{}, err
		}
		if ok {
			return ev, nil
		}
		s.mu.Lock()
		if s.nextErrOnce != nil {
			err := s.nextErrOnce
			s.nextErrOnce = nil
			s.mu.Unlock()
			return collections.ChangeEvent{}, err
		}
		ch := s.notifyCh
		s.mu.Unlock()

		select {
		case <-ctx.Done():
			return collections.ChangeEvent{}, ctx.Err()
		case <-ch:
		}
	}
}

func (s *simWatchEventSource) ResumeToken() collections.ChangeResumeToken {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastToken
}

func (s *simWatchEventSource) LatestScannedToken() collections.ChangeResumeToken {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastToken
}

func (s *simWatchEventSource) Close() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	select {
	case s.notifyCh <- struct{}{}:
	default:
	}
	return nil
}

type simMultiShardClusterProvider struct {
	mu        sync.Mutex
	routes    map[string]string // collection -> groupID
	shards    map[string]*simShardState
	decisions map[string]CoordinatorTxnDecision

	prepareHook func(ctx context.Context, txnID, groupID string, expectedTerm uint64, writes []ClusterTxnWrite) error
	decisionErr func(ctx context.Context, txnID string, decision CoordinatorTxnDecision, participants []ShardParticipant) error
	commitHook  func(ctx context.Context, txnID, groupID string, commitToken uint64) error
	abortHook   func(ctx context.Context, txnID, groupID string) error

	watchGroups    []string
	watchEvents    map[string][]collections.ChangeEvent
	openWatchHook  func(groupID string, opts collections.WatchOptions, resumeAfter []byte, openCount int) (GroupWatchSource, error)
	openWatchCount map[string]int
}

func newSimMultiShardClusterProvider(routes map[string]string, groups []string) *simMultiShardClusterProvider {
	shards := make(map[string]*simShardState, len(groups))
	watchEvents := make(map[string][]collections.ChangeEvent, len(groups))
	for _, g := range groups {
		shards[g] = newSimShardState(1)
		watchEvents[g] = nil
	}
	return &simMultiShardClusterProvider{
		routes:         routes,
		shards:         shards,
		decisions:      make(map[string]CoordinatorTxnDecision),
		watchGroups:    append([]string(nil), groups...),
		watchEvents:    watchEvents,
		openWatchCount: make(map[string]int),
	}
}

func (p *simMultiShardClusterProvider) SubmitCommandEntryV1(_ context.Context, _ []byte, _ ClusterRequestMetadata) (ClusterSubmitResult, error) {
	return ClusterSubmitResult{}, protocolError(iwire.ErrUnsupportedFeature, "single-command submit unused in multi-shard test")
}

func (p *simMultiShardClusterProvider) setDoc(groupID, col string, docID, doc []byte) {
	sh := p.shards[groupID]
	sh.mu.Lock()
	sh.docs[simShardDocKey(col, docID)] = bytes.Clone(doc)
	sh.mu.Unlock()
}

func (p *simMultiShardClusterProvider) getDoc(groupID, col string, docID []byte) ([]byte, bool) {
	sh := p.shards[groupID]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	v, ok := sh.docs[simShardDocKey(col, docID)]
	if !ok {
		return nil, false
	}
	return bytes.Clone(v), true
}

func (p *simMultiShardClusterProvider) ResolveRouteGroup(_ context.Context, _, collection string) (string, uint64, error) {
	p.mu.Lock()
	gid, ok := p.routes[collection]
	sh := p.shards[gid]
	p.mu.Unlock()
	if !ok || sh == nil {
		return "", 0, protocolError(iwire.ErrCollectionNotFound, "unknown collection %q", collection)
	}
	sh.mu.Lock()
	term := sh.term
	sh.mu.Unlock()
	return gid, term, nil
}

func (p *simMultiShardClusterProvider) GetShardDocument(_ context.Context, groupID, collection string, docID []byte) ([]byte, bool, error) {
	p.mu.Lock()
	sh := p.shards[groupID]
	p.mu.Unlock()
	if sh == nil {
		return nil, false, fmt.Errorf("unknown shard %q", groupID)
	}
	sh.mu.Lock()
	defer sh.mu.Unlock()
	doc, ok := sh.docs[simShardDocKey(collection, docID)]
	if !ok {
		return nil, false, nil
	}
	return bytes.Clone(doc), true, nil
}

func (p *simMultiShardClusterProvider) PrepareShardTransaction(ctx context.Context, txnID, groupID string, expectedTerm uint64, writes []ClusterTxnWrite) (ShardPrepareReceipt, error) {
	p.mu.Lock()
	sh := p.shards[groupID]
	hook := p.prepareHook
	p.mu.Unlock()
	if sh == nil {
		return ShardPrepareReceipt{}, fmt.Errorf("unknown shard %q", groupID)
	}
	if hook != nil {
		if err := hook(ctx, txnID, groupID, expectedTerm, writes); err != nil {
			return ShardPrepareReceipt{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return ShardPrepareReceipt{}, err
	}
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if expectedTerm != 0 && sh.term != expectedTerm {
		return ShardPrepareReceipt{}, ErrClusterTxnSteppedDown
	}
	// Validate OCC read preconditions against current committed shard state.
	for _, w := range writes {
		if !w.HasExpectedPrev {
			continue
		}
		cur, found := sh.docs[simShardDocKey(w.Collection, w.DocumentID)]
		if found != w.ExpectedPrevFound {
			return ShardPrepareReceipt{}, collections.ErrTxnConflict
		}
		if found && !bytes.Equal(cur, w.ExpectedPrevDocument) {
			return ShardPrepareReceipt{}, collections.ErrTxnConflict
		}
	}
	sh.lsn++
	sh.prepared[txnID] = append([]ClusterTxnWrite(nil), writes...)
	return ShardPrepareReceipt{
		GroupID:     groupID,
		Term:        sh.term,
		PrepareLSN:  sh.lsn,
		CommitToken: sh.lsn,
	}, nil
}

func (p *simMultiShardClusterProvider) RecordCoordinatorDecision(ctx context.Context, txnID string, decision CoordinatorTxnDecision, participants []ShardParticipant) error {
	p.mu.Lock()
	hook := p.decisionErr
	p.mu.Unlock()
	if hook != nil {
		if err := hook(ctx, txnID, decision, participants); err != nil {
			return err
		}
	}
	p.mu.Lock()
	p.decisions[txnID] = decision
	p.mu.Unlock()
	return nil
}

func (p *simMultiShardClusterProvider) CommitShardTransaction(ctx context.Context, txnID, groupID string, commitToken uint64) error {
	p.mu.Lock()
	sh := p.shards[groupID]
	hook := p.commitHook
	p.mu.Unlock()
	if sh == nil {
		return fmt.Errorf("unknown shard %q", groupID)
	}
	if hook != nil {
		if err := hook(ctx, txnID, groupID, commitToken); err != nil {
			return err
		}
	}
	sh.mu.Lock()
	defer sh.mu.Unlock()
	writes, ok := sh.prepared[txnID]
	if !ok {
		return nil // idempotent commit
	}
	for _, w := range writes {
		k := simShardDocKey(w.Collection, w.DocumentID)
		switch w.Op {
		case ClusterTxnWriteVerifyRead:
			// Read-set verification only; no mutation on commit.
		case ClusterTxnWriteDelete:
			delete(sh.docs, k)
		default:
			sh.docs[k] = bytes.Clone(w.Document)
		}
	}
	delete(sh.prepared, txnID)
	sh.commitN[txnID]++
	return nil
}

func (p *simMultiShardClusterProvider) AbortShardTransaction(ctx context.Context, txnID, groupID string) error {
	p.mu.Lock()
	sh := p.shards[groupID]
	hook := p.abortHook
	p.mu.Unlock()
	if sh == nil {
		return fmt.Errorf("unknown shard %q", groupID)
	}
	if hook != nil {
		if err := hook(ctx, txnID, groupID); err != nil {
			return err
		}
	}
	sh.mu.Lock()
	defer sh.mu.Unlock()
	delete(sh.prepared, txnID)
	sh.aborted[txnID]++
	return nil
}

func (p *simMultiShardClusterProvider) ListWatchGroups(_ context.Context, _, _ string) ([]string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.watchGroups...), nil
}

func (p *simMultiShardClusterProvider) OpenGroupWatch(_ context.Context, groupID string, opts collections.WatchOptions, resumeAfter []byte) (GroupWatchSource, error) {
	p.mu.Lock()
	p.openWatchCount[groupID]++
	openN := p.openWatchCount[groupID]
	hook := p.openWatchHook
	events := append([]collections.ChangeEvent(nil), p.watchEvents[groupID]...)
	p.mu.Unlock()
	if hook != nil {
		return hook(groupID, opts, resumeAfter, openN)
	}
	return newSimWatchEventSource(events, resumeAfter), nil
}

func startMultiShardTestServer(t testing.TB, provider ClusterSubmitter) (*Client, func()) {
	t.Helper()
	srv := NewServer(ServerOptions{
		ClusterSubmitter: provider,
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(ctx, ln)
	}()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		cancel()
		_ = ln.Close()
		t.Fatalf("net.Dial: %v", err)
	}
	cli := NewClient(conn)
	if err := cli.Hello(ctx); err != nil {
		_ = cli.Close()
		cancel()
		_ = ln.Close()
		t.Fatalf("Hello: %v", err)
	}
	cleanup := func() {
		_ = cli.Close()
		cancel()
		_ = srv.Close()
		_ = ln.Close()
		<-done
	}
	return cli, cleanup
}

func TestNativeWireMultiShard2PCAtomicCommitAndRYW(t *testing.T) {
	provider := newSimMultiShardClusterProvider(
		map[string]string{
			"accounts": "group-a",
			"ledger":   "group-b",
			"audit":    "group-c",
		},
		[]string{"group-a", "group-b", "group-c"},
	)
	provider.setDoc("group-a", "accounts", []byte("acct-1"), []byte(`{"balance":100}`))

	cli, cleanup := startMultiShardTestServer(t, provider)
	defer cleanup()

	ctx := context.Background()
	txnID, err := cli.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("BeginTxn: %v", err)
	}

	// Initial read on group-a.
	doc, found, err := cli.TxnGet(ctx, txnID, "accounts", []byte("acct-1"))
	if err != nil || !found || string(doc) != `{"balance":100}` {
		t.Fatalf("initial TxnGet = (%q, %v, %v), want balance 100", doc, found, err)
	}

	// Update group-a, insert on group-b and group-c.
	found, modified, err := cli.TxnUpdate(ctx, txnID, "accounts", []byte("acct-1"), []byte(`{"balance":80}`))
	if err != nil || !found || !modified {
		t.Fatalf("TxnUpdate = (%v, %v, %v), want true, true, nil", found, modified, err)
	}
	if err := cli.TxnInsert(ctx, txnID, "ledger", []byte("entry-1"), []byte(`{"delta":-20}`)); err != nil {
		t.Fatalf("TxnInsert ledger: %v", err)
	}
	// Duplicate insert within same txn must fail.
	if err := cli.TxnInsert(ctx, txnID, "ledger", []byte("entry-1"), []byte(`{"delta":-20}`)); err == nil {
		t.Fatalf("expected duplicate TxnInsert error")
	}
	if err := cli.TxnInsert(ctx, txnID, "audit", []byte("aud-1"), []byte(`{"op":"transfer"}`)); err != nil {
		t.Fatalf("TxnInsert audit: %v", err)
	}

	// Verify RYW on all shards before commit.
	doc, found, err = cli.TxnGet(ctx, txnID, "accounts", []byte("acct-1"))
	if err != nil || !found || string(doc) != `{"balance":80}` {
		t.Fatalf("RYW TxnGet accounts = (%q, %v, %v)", doc, found, err)
	}
	doc, found, err = cli.TxnGet(ctx, txnID, "ledger", []byte("entry-1"))
	if err != nil || !found || string(doc) != `{"delta":-20}` {
		t.Fatalf("RYW TxnGet ledger = (%q, %v, %v)", doc, found, err)
	}

	// Committed state must still be untouched before CommitTxn.
	if cur, ok := provider.getDoc("group-a", "accounts", []byte("acct-1")); !ok || string(cur) != `{"balance":100}` {
		t.Fatalf("pre-commit shard doc mutated: %q (%v)", cur, ok)
	}
	if _, ok := provider.getDoc("group-b", "ledger", []byte("entry-1")); ok {
		t.Fatalf("pre-commit ledger doc should not exist yet")
	}

	// Commit 2PC across all 3 shards.
	if err := cli.CommitTxn(ctx, txnID); err != nil {
		t.Fatalf("CommitTxn: %v", err)
	}

	// All 3 shards must now reflect the committed state atomically.
	if cur, ok := provider.getDoc("group-a", "accounts", []byte("acct-1")); !ok || string(cur) != `{"balance":80}` {
		t.Fatalf("post-commit accounts = (%q, %v)", cur, ok)
	}
	if cur, ok := provider.getDoc("group-b", "ledger", []byte("entry-1")); !ok || string(cur) != `{"delta":-20}` {
		t.Fatalf("post-commit ledger = (%q, %v)", cur, ok)
	}
	if cur, ok := provider.getDoc("group-c", "audit", []byte("aud-1")); !ok || string(cur) != `{"op":"transfer"}` {
		t.Fatalf("post-commit audit = (%q, %v)", cur, ok)
	}

	// Verify read-only transaction rejects mutations.
	roTxnID, err := cli.BeginTxn(ctx, collections.TransactionOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTxn read-only: %v", err)
	}
	if err := cli.TxnInsert(ctx, roTxnID, "audit", []byte("aud-2"), []byte(`{}`)); err == nil {
		t.Fatalf("expected read-only transaction insert to fail")
	}
	if err := cli.AbortTxn(ctx, roTxnID); err != nil {
		t.Fatalf("AbortTxn read-only: %v", err)
	}
}

func TestNativeWireMultiShard2PCPhase1FailureAbortsAllAttempted(t *testing.T) {
	provider := newSimMultiShardClusterProvider(
		map[string]string{
			"accounts": "group-a",
			"ledger":   "group-b",
		},
		[]string{"group-a", "group-b"},
	)
	provider.prepareHook = func(_ context.Context, _, groupID string, _ uint64, _ []ClusterTxnWrite) error {
		if groupID == "group-b" {
			return ErrClusterTxnSteppedDown
		}
		return nil
	}

	cli, cleanup := startMultiShardTestServer(t, provider)
	defer cleanup()

	ctx := context.Background()
	txnID, err := cli.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("BeginTxn: %v", err)
	}
	if err := cli.TxnInsert(ctx, txnID, "accounts", []byte("a1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("TxnInsert accounts: %v", err)
	}
	if err := cli.TxnInsert(ctx, txnID, "ledger", []byte("l1"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("TxnInsert ledger: %v", err)
	}

	err = cli.CommitTxn(ctx, txnID)
	if err == nil {
		t.Fatalf("expected CommitTxn to fail on Phase-1 prepare failure")
	}
	var wireErr *WireError
	if !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrReadOnly {
		t.Fatalf("expected ErrReadOnly on stepdown, got %v", err)
	}

	// Both group-a and group-b must have received AbortShardTransaction.
	for _, g := range []string{"group-a", "group-b"} {
		sh := provider.shards[g]
		sh.mu.Lock()
		totalAborts := 0
		for _, n := range sh.aborted {
			totalAborts += n
		}
		preparedLen := len(sh.prepared)
		docsLen := len(sh.docs)
		sh.mu.Unlock()
		if totalAborts == 0 {
			t.Fatalf("expected AbortShardTransaction on %s", g)
		}
		if preparedLen != 0 || docsLen != 0 {
			t.Fatalf("shard %s left dirty: prepared=%d docs=%d", g, preparedLen, docsLen)
		}
	}
}

func TestNativeWireMultiShard2PCOCCConflict(t *testing.T) {
	provider := newSimMultiShardClusterProvider(
		map[string]string{
			"accounts": "group-a",
			"ledger":   "group-b",
		},
		[]string{"group-a", "group-b"},
	)
	provider.setDoc("group-a", "accounts", []byte("acct-1"), []byte(`{"balance":100}`))

	cli, cleanup := startMultiShardTestServer(t, provider)
	defer cleanup()

	ctx := context.Background()
	txnID, err := cli.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("BeginTxn: %v", err)
	}

	// First read records OCC baseline {"balance":100}.
	if _, found, err := cli.TxnGet(ctx, txnID, "accounts", []byte("acct-1")); err != nil || !found {
		t.Fatalf("TxnGet: found=%v err=%v", found, err)
	}

	// Concurrent external writer mutates acct-1 before commit!
	provider.setDoc("group-a", "accounts", []byte("acct-1"), []byte(`{"balance":50}`))

	if _, _, err := cli.TxnUpdate(ctx, txnID, "accounts", []byte("acct-1"), []byte(`{"balance":80}`)); err != nil {
		t.Fatalf("TxnUpdate: %v", err)
	}
	if err := cli.TxnInsert(ctx, txnID, "ledger", []byte("l1"), []byte(`{"delta":-20}`)); err != nil {
		t.Fatalf("TxnInsert: %v", err)
	}

	err = cli.CommitTxn(ctx, txnID)
	if err == nil {
		t.Fatalf("expected OCC conflict error on CommitTxn")
	}
	var wireErr *WireError
	if !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrCatalogChanged {
		t.Fatalf("expected ErrCatalogChanged for OCC conflict, got %v", err)
	}

	// External write must remain intact and ledger must not be committed.
	if cur, ok := provider.getDoc("group-a", "accounts", []byte("acct-1")); !ok || string(cur) != `{"balance":50}` {
		t.Fatalf("accounts doc corrupted: %q (%v)", cur, ok)
	}
	if _, ok := provider.getDoc("group-b", "ledger", []byte("l1")); ok {
		t.Fatalf("ledger doc should have been aborted on OCC conflict")
	}
}

func TestNativeWireMultiShard2PCAmbiguousPhase2RetryConvergence(t *testing.T) {
	provider := newSimMultiShardClusterProvider(
		map[string]string{
			"accounts": "group-a",
			"ledger":   "group-b",
		},
		[]string{"group-a", "group-b"},
	)

	var failGroupBCommit atomic.Bool
	failGroupBCommit.Store(true)
	provider.commitHook = func(_ context.Context, _, groupID string, _ uint64) error {
		if groupID == "group-b" && failGroupBCommit.Load() {
			return raftcluster.ErrCommitAmbiguous
		}
		return nil
	}

	cli, cleanup := startMultiShardTestServer(t, provider)
	defer cleanup()

	ctx := context.Background()
	txnID, err := cli.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("BeginTxn: %v", err)
	}
	if err := cli.TxnInsert(ctx, txnID, "accounts", []byte("a1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("TxnInsert accounts: %v", err)
	}
	if err := cli.TxnInsert(ctx, txnID, "ledger", []byte("l1"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("TxnInsert ledger: %v", err)
	}

	// First CommitTxn fails ambiguously in Phase 2 on group-b.
	err = cli.CommitTxn(ctx, txnID)
	var wireErr *WireError
	if !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrCommitAmbiguous {
		t.Fatalf("expected ErrCommitAmbiguous, got %v", err)
	}

	// AbortTxn on a commit-decided transaction must fail closed.
	if abortErr := cli.AbortTxn(ctx, txnID); abortErr == nil {
		t.Fatalf("expected AbortTxn to fail closed on commit-decided txn")
	}

	// Heal group-b and retry CommitTxn idempotently.
	failGroupBCommit.Store(false)
	if err := cli.CommitTxn(ctx, txnID); err != nil {
		t.Fatalf("idempotent CommitTxn retry failed: %v", err)
	}

	if cur, ok := provider.getDoc("group-a", "accounts", []byte("a1")); !ok || string(cur) != `{"v":1}` {
		t.Fatalf("group-a not converged: %q (%v)", cur, ok)
	}
	if cur, ok := provider.getDoc("group-b", "ledger", []byte("l1")); !ok || string(cur) != `{"v":2}` {
		t.Fatalf("group-b not converged: %q (%v)", cur, ok)
	}
}

func TestNativeWireMultiShard2PCAbortCleanupRecoveryConvergence(t *testing.T) {
	provider := newSimMultiShardClusterProvider(
		map[string]string{
			"accounts": "group-a",
			"ledger":   "group-b",
		},
		[]string{"group-a", "group-b"},
	)

	var failAbort atomic.Bool
	failAbort.Store(true)
	provider.prepareHook = func(_ context.Context, _, groupID string, _ uint64, _ []ClusterTxnWrite) error {
		if groupID == "group-b" {
			return collections.ErrTxnConflict
		}
		return nil
	}
	provider.decisionErr = func(_ context.Context, _ string, decision CoordinatorTxnDecision, _ []ShardParticipant) error {
		if decision == DecisionAbort && failAbort.Load() {
			return errors.New("coordinator store unavailable")
		}
		return nil
	}
	provider.abortHook = func(_ context.Context, _, groupID string) error {
		if groupID == "group-a" && failAbort.Load() {
			return errors.New("group-a unreachable")
		}
		return nil
	}

	cli, cleanup := startMultiShardTestServer(t, provider)
	defer cleanup()

	ctx := context.Background()
	txnID, err := cli.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("BeginTxn: %v", err)
	}
	if err := cli.TxnInsert(ctx, txnID, "accounts", []byte("a1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("TxnInsert accounts: %v", err)
	}
	if err := cli.TxnInsert(ctx, txnID, "ledger", []byte("l1"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("TxnInsert ledger: %v", err)
	}

	// CommitTxn fails in Phase 1, and abort cleanup fails -> retained in recovery map.
	if err := cli.CommitTxn(ctx, txnID); err == nil {
		t.Fatalf("expected CommitTxn to fail")
	}

	// Retrying CommitTxn on an abort-pending txn must fail closed.
	if err := cli.CommitTxn(ctx, txnID); err == nil {
		t.Fatalf("expected CommitTxn retry on abort-pending txn to fail")
	}

	// Heal abort path and re-drive AbortTxn to convergence.
	failAbort.Store(false)
	if err := cli.AbortTxn(ctx, txnID); err != nil {
		t.Fatalf("AbortTxn recovery retry failed: %v", err)
	}

	// Group-a prepared state must now be cleaned up.
	shA := provider.shards["group-a"]
	shA.mu.Lock()
	prepCount := len(shA.prepared)
	shA.mu.Unlock()
	if prepCount != 0 {
		t.Fatalf("expected group-a prepared entries to be cleaned up, got %d", prepCount)
	}
}

func makeTestChangeEvent(lsn uint64, opIdx uint32, col, docID string) collections.ChangeEvent {
	return collections.ChangeEvent{
		Token: collections.ChangeResumeToken{
			LSN:     lsn,
			OpIndex: opIdx,
		},
		OperationType: collections.ChangeOpInsert,
		Collection:    col,
		DocumentID:    []byte(docID),
		FullDocument:  []byte(fmt.Sprintf(`{"id":%q,"lsn":%d}`, docID, lsn)),
		CommittedLSN:  lsn,
		ClusterTime:   time.Unix(0, int64(lsn)*1000),
	}
}

func TestNativeWireMultiGroupWatchLSNMergeAndV2ResumeToken(t *testing.T) {
	provider := newSimMultiShardClusterProvider(
		nil,
		[]string{"group-c", "group-a", "group-b"}, // intentionally unsorted
	)
	provider.watchEvents["group-a"] = []collections.ChangeEvent{
		makeTestChangeEvent(10, 0, "orders", "a-10"),
		makeTestChangeEvent(20, 0, "orders", "a-20"),
	}
	provider.watchEvents["group-b"] = []collections.ChangeEvent{
		makeTestChangeEvent(5, 0, "users", "b-5"),
		makeTestChangeEvent(10, 0, "users", "b-10"), // tie on LSN 10 -> group-a < group-b
		makeTestChangeEvent(15, 0, "users", "b-15"),
	}
	// group-c intentionally empty to verify explicit 13-byte zero token encoding.

	cli, cleanup := startMultiShardTestServer(t, provider)
	defer cleanup()

	ctx := context.Background()
	openRes, err := cli.WatchOpen(ctx, WatchOpenOptions{CollectionPrefix: ""})
	if err != nil {
		t.Fatalf("WatchOpen: %v", err)
	}

	// Verify v2 composite resume token header, sorted groups, and explicit zero token for group-c.
	if len(openRes.ResumeToken) < 3 || openRes.ResumeToken[0] != compositeResumeTokenVersion {
		t.Fatalf("expected v2 composite resume token header 0x02, got %x", openRes.ResumeToken)
	}
	if count := binary.BigEndian.Uint16(openRes.ResumeToken[1:3]); count != 3 {
		t.Fatalf("expected 3 groups in v2 token, got %d", count)
	}
	parsedOpen, err := ParseCompositeResumeTokenBytes(openRes.ResumeToken)
	if err != nil {
		t.Fatalf("ParseCompositeResumeTokenBytes: %v", err)
	}
	if _, ok := parsedOpen.Groups["group-c"]; !ok {
		t.Fatalf("expected explicit zero entry for empty group-c in v2 token")
	}

	// Read first 3 events in canonical (LSN, groupID) order: b-5, a-10, b-10.
	batch1, err := cli.WatchNext(ctx, openRes.WatchID, 3, 100)
	if err != nil {
		t.Fatalf("WatchNext batch1: %v", err)
	}
	want1 := []string{"b-5", "a-10", "b-10"}
	if len(batch1.Events) != len(want1) {
		t.Fatalf("batch1 got %d events, want %d", len(batch1.Events), len(want1))
	}
	for i, wantID := range want1 {
		if string(batch1.Events[i].DocumentID) != wantID {
			t.Fatalf("batch1[%d] = %q, want %q", i, batch1.Events[i].DocumentID, wantID)
		}
		if _, err := ParseCompositeResumeTokenBytes(batch1.Events[i].Token); err != nil {
			t.Fatalf("batch1[%d] invalid v2 token: %v", i, err)
		}
	}

	resumeTok := batch1.PostBatchResumeToken
	if closed, err := cli.WatchClose(ctx, openRes.WatchID); err != nil || !closed {
		t.Fatalf("WatchClose = (%v, %v)", closed, err)
	}

	// Re-open with ResumeAfter set to batch1's composite token; must receive remaining b-15, a-20.
	resumed, err := cli.WatchOpen(ctx, WatchOpenOptions{ResumeAfter: resumeTok})
	if err != nil {
		t.Fatalf("WatchOpen resume: %v", err)
	}
	batch2, err := cli.WatchNext(ctx, resumed.WatchID, 10, 100)
	if err != nil {
		t.Fatalf("WatchNext batch2: %v", err)
	}
	want2 := []string{"b-15", "a-20"}
	if len(batch2.Events) != len(want2) {
		t.Fatalf("batch2 got %d events, want %d", len(batch2.Events), len(want2))
	}
	for i, wantID := range want2 {
		if string(batch2.Events[i].DocumentID) != wantID {
			t.Fatalf("batch2[%d] = %q, want %q", i, batch2.Events[i].DocumentID, wantID)
		}
	}
	if _, err := cli.WatchClose(ctx, resumed.WatchID); err != nil {
		t.Fatalf("WatchClose resumed: %v", err)
	}
}

func TestNativeWireMultiGroupWatchFailoverReconnectAndTryNextPreservation(t *testing.T) {
	provider := newSimMultiShardClusterProvider(nil, []string{"group-a", "group-b"})
	eventsA := []collections.ChangeEvent{
		makeTestChangeEvent(10, 0, "orders", "a-10"),
		makeTestChangeEvent(30, 0, "orders", "a-30"),
	}
	eventsB := []collections.ChangeEvent{
		makeTestChangeEvent(20, 0, "users", "b-20"),
	}

	var hardErrInjected atomic.Bool
	provider.openWatchHook = func(groupID string, _ collections.WatchOptions, resumeAfter []byte, openCount int) (GroupWatchSource, error) {
		if groupID == "group-a" {
			src := newSimWatchEventSource(eventsA, resumeAfter)
			if openCount == 1 {
				// Fail over after delivering a-10 (at index 1).
				src.failOnIndex = 1
				src.failWithErr = ErrClusterTxnSteppedDown
				src.failRemaining = 1
			}
			return src, nil
		}
		src := newSimWatchEventSource(eventsB, resumeAfter)
		if openCount == 1 {
			// After b-20 is consumed (index 1), return a non-failover error twice:
			// first during batch1 (where a-10 & b-20 must be preserved), then on
			// the subsequent WatchNext call so the caller observes ErrCatalogChanged.
			src.failOnIndex = 1
			src.failWithErr = collections.ErrChangeStreamHistoryLost
			src.failRemaining = 2
			hardErrInjected.Store(true)
		}
		return src, nil
	}

	cli, cleanup := startMultiShardTestServer(t, provider)
	defer cleanup()

	ctx := context.Background()
	openRes, err := cli.WatchOpen(ctx, WatchOpenOptions{})
	if err != nil {
		t.Fatalf("WatchOpen: %v", err)
	}

	// Batch should deliver a-10 and b-20, then hit group-b's non-failover error on the
	// third TryNext and PRESERVE the 2 accumulated events instead of discarding them!
	batch, err := cli.WatchNext(ctx, openRes.WatchID, 10, 100)
	if err != nil {
		t.Fatalf("WatchNext expected preserved batch, got err: %v", err)
	}
	if len(batch.Events) != 2 || string(batch.Events[0].DocumentID) != "a-10" || string(batch.Events[1].DocumentID) != "b-20" {
		t.Fatalf("unexpected preserved events: %+v", batch.Events)
	}

	// Next WatchNext surfaces the deferred non-failover error from group-b.
	_, err = cli.WatchNext(ctx, openRes.WatchID, 10, 50)
	var wireErr *WireError
	if !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrCatalogChanged {
		t.Fatalf("expected ErrCatalogChanged on subsequent WatchNext, got %v", err)
	}

	// Following WatchNext succeeds, reconnects group-a transparently on stepdown, and yields a-30!
	batch2, err := cli.WatchNext(ctx, openRes.WatchID, 10, 100)
	if err != nil {
		t.Fatalf("WatchNext after failover reconnect: %v", err)
	}
	if len(batch2.Events) != 1 || string(batch2.Events[0].DocumentID) != "a-30" {
		t.Fatalf("expected [a-30] after failover reconnect, got %+v", batch2.Events)
	}
	provider.mu.Lock()
	reopensA := provider.openWatchCount["group-a"]
	provider.mu.Unlock()
	if reopensA < 2 {
		t.Fatalf("expected group-a to reconnect on failover, openCount=%d", reopensA)
	}
}

func TestNativeWireMultiGroupWatchConcurrentNextAndCloseRace(t *testing.T) {
	provider := newSimMultiShardClusterProvider(nil, []string{"group-a", "group-b"})
	srcA := newSimWatchEventSource(nil, nil)
	srcB := newSimWatchEventSource(nil, nil)
	provider.openWatchHook = func(groupID string, _ collections.WatchOptions, _ []byte, _ int) (GroupWatchSource, error) {
		if groupID == "group-a" {
			return srcA, nil
		}
		return srcB, nil
	}

	mg, err := openMultiGroupWatchStream(context.Background(), provider, collections.WatchOptions{}, nil)
	if err != nil {
		t.Fatalf("openMultiGroupWatchStream: %v", err)
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, _, _ = mg.Next(ctx)
	}()
	go func() {
		defer wg.Done()
		time.Sleep(15 * time.Millisecond)
		_ = mg.Close()
	}()
	wg.Wait()

	// Closing again must be idempotent and subsequent TryNext must return ErrChangeStreamClosed.
	if err := mg.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, _, _, err := mg.TryNext(context.Background()); !errors.Is(err, collections.ErrChangeStreamClosed) {
		t.Fatalf("expected ErrChangeStreamClosed after Close, got %v", err)
	}
}

func TestNativeWireMultiShard2PCUniqueCoordinatorTxnIDAcrossServers(t *testing.T) {
	provider := newSimMultiShardClusterProvider(
		map[string]string{
			"accounts": "group-a",
			"ledger":   "group-b",
		},
		[]string{"group-a", "group-b"},
	)

	var (
		mu             sync.Mutex
		preparedTxnIDs []string
		commitTxnIDs   []string
	)
	var failFirstGroupBCommit atomic.Bool

	provider.prepareHook = func(_ context.Context, txnID, groupID string, _ uint64, _ []ClusterTxnWrite) error {
		if groupID == "group-a" {
			mu.Lock()
			preparedTxnIDs = append(preparedTxnIDs, txnID)
			mu.Unlock()
		}
		return nil
	}
	provider.commitHook = func(_ context.Context, txnID, groupID string, _ uint64) error {
		if groupID == "group-b" {
			mu.Lock()
			commitTxnIDs = append(commitTxnIDs, txnID)
			mu.Unlock()
			if failFirstGroupBCommit.Swap(false) {
				return raftcluster.ErrCommitAmbiguous
			}
		}
		return nil
	}

	cli1, cleanup1 := startMultiShardTestServer(t, provider)
	defer cleanup1()
	cli2, cleanup2 := startMultiShardTestServer(t, provider)
	defer cleanup2()

	ctx := context.Background()

	// Server 1 first txn (with ambiguous Phase-2 retry to verify same coordinator ID is reused).
	failFirstGroupBCommit.Store(true)
	txn1, err := cli1.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("cli1 BeginTxn: %v", err)
	}
	if err := cli1.TxnInsert(ctx, txn1, "accounts", []byte("a1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("cli1 TxnInsert accounts: %v", err)
	}
	if err := cli1.TxnInsert(ctx, txn1, "ledger", []byte("l1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("cli1 TxnInsert ledger: %v", err)
	}
	if err := cli1.CommitTxn(ctx, txn1); err == nil {
		t.Fatalf("expected ambiguous commit error on first attempt")
	}
	if err := cli1.CommitTxn(ctx, txn1); err != nil {
		t.Fatalf("expected idempotent retry to succeed: %v", err)
	}

	// Server 2 first txn (same local conn/txn sequence numbers, must get distinct coordinator ID).
	txn2, err := cli2.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("cli2 BeginTxn: %v", err)
	}
	if err := cli2.TxnInsert(ctx, txn2, "accounts", []byte("a2"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("cli2 TxnInsert accounts: %v", err)
	}
	if err := cli2.TxnInsert(ctx, txn2, "ledger", []byte("l2"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("cli2 TxnInsert ledger: %v", err)
	}
	if err := cli2.CommitTxn(ctx, txn2); err != nil {
		t.Fatalf("cli2 CommitTxn: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(preparedTxnIDs) != 2 {
		t.Fatalf("expected 2 prepared txn IDs, got %v", preparedTxnIDs)
	}
	if preparedTxnIDs[0] == preparedTxnIDs[1] {
		t.Fatalf("two separate servers generated identical coordinator txn ID %q", preparedTxnIDs[0])
	}
	if len(commitTxnIDs) != 3 {
		t.Fatalf("expected 3 group-b commit attempts (initial + retry + server2), got %v", commitTxnIDs)
	}
	if commitTxnIDs[0] != commitTxnIDs[1] || commitTxnIDs[0] != preparedTxnIDs[0] {
		t.Fatalf("retry did not reuse exact coordinator txn ID: initial=%q retry=%q prepared=%q", commitTxnIDs[0], commitTxnIDs[1], preparedTxnIDs[0])
	}
	if commitTxnIDs[2] != preparedTxnIDs[1] || commitTxnIDs[2] == commitTxnIDs[0] {
		t.Fatalf("server 2 commit txn ID mismatch or collision: s1=%q s2=%q", commitTxnIDs[0], commitTxnIDs[2])
	}
}

func TestNativeWireMultiShard2PCTrackReadSetConflict(t *testing.T) {
	provider := newSimMultiShardClusterProvider(
		map[string]string{
			"accounts": "group-a",
			"ledger":   "group-b",
		},
		[]string{"group-a", "group-b"},
	)
	provider.setDoc("group-a", "accounts", []byte("acct-1"), []byte(`{"balance":100}`))

	cli, cleanup := startMultiShardTestServer(t, provider)
	defer cleanup()
	ctx := context.Background()

	t.Run("read_on_shard_a_modified_externally_aborts_write_on_shard_b", func(t *testing.T) {
		txnID, err := cli.BeginTxn(ctx, collections.TransactionOptions{TrackReadSet: true})
		if err != nil {
			t.Fatalf("BeginTxn: %v", err)
		}
		doc, found, err := cli.TxnGet(ctx, txnID, "accounts", []byte("acct-1"))
		if err != nil || !found || string(doc) != `{"balance":100}` {
			t.Fatalf("TxnGet = (%q, %v, %v)", doc, found, err)
		}
		// External writer mutates acct-1 on group-a while txn only writes to group-b.
		provider.setDoc("group-a", "accounts", []byte("acct-1"), []byte(`{"balance":25}`))

		if err := cli.TxnInsert(ctx, txnID, "ledger", []byte("l-conflict"), []byte(`{"delta":-50}`)); err != nil {
			t.Fatalf("TxnInsert ledger: %v", err)
		}
		err = cli.CommitTxn(ctx, txnID)
		var wireErr *WireError
		if !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrCatalogChanged {
			t.Fatalf("expected ErrCatalogChanged on tracked read-set conflict, got %v", err)
		}
		if _, exists := provider.getDoc("group-b", "ledger", []byte("l-conflict")); exists {
			t.Fatalf("group-b write should have been aborted on tracked read-set conflict")
		}
	})

	t.Run("read_only_tracked_read_set_conflict", func(t *testing.T) {
		provider.setDoc("group-a", "accounts", []byte("acct-ro"), []byte(`{"balance":10}`))
		txnID, err := cli.BeginTxn(ctx, collections.TransactionOptions{ReadOnly: true, TrackReadSet: true})
		if err != nil {
			t.Fatalf("BeginTxn read-only: %v", err)
		}
		if _, found, err := cli.TxnGet(ctx, txnID, "accounts", []byte("acct-ro")); err != nil || !found {
			t.Fatalf("TxnGet: found=%v err=%v", found, err)
		}
		provider.setDoc("group-a", "accounts", []byte("acct-ro"), []byte(`{"balance":99}`))

		err = cli.CommitTxn(ctx, txnID)
		var wireErr *WireError
		if !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrCatalogChanged {
			t.Fatalf("expected ErrCatalogChanged on read-only tracked read-set conflict, got %v", err)
		}
	})

	t.Run("unchanged_tracked_read_commits_without_mutating_read_doc", func(t *testing.T) {
		provider.setDoc("group-a", "accounts", []byte("acct-ok"), []byte(`{"balance":500}`))
		txnID, err := cli.BeginTxn(ctx, collections.TransactionOptions{TrackReadSet: true})
		if err != nil {
			t.Fatalf("BeginTxn: %v", err)
		}
		if _, found, err := cli.TxnGet(ctx, txnID, "accounts", []byte("acct-ok")); err != nil || !found {
			t.Fatalf("TxnGet: found=%v err=%v", found, err)
		}
		if err := cli.TxnInsert(ctx, txnID, "ledger", []byte("l-ok"), []byte(`{"ok":true}`)); err != nil {
			t.Fatalf("TxnInsert: %v", err)
		}
		if err := cli.CommitTxn(ctx, txnID); err != nil {
			t.Fatalf("CommitTxn: %v", err)
		}
		if cur, ok := provider.getDoc("group-a", "accounts", []byte("acct-ok")); !ok || string(cur) != `{"balance":500}` {
			t.Fatalf("read-only tracked doc mutated: %q (%v)", cur, ok)
		}
		if cur, ok := provider.getDoc("group-b", "ledger", []byte("l-ok")); !ok || string(cur) != `{"ok":true}` {
			t.Fatalf("ledger doc not committed: %q (%v)", cur, ok)
		}
	})
}

type simMultiShardAckBarrierProvider struct {
	*simMultiShardClusterProvider
	mu       sync.Mutex
	ackCalls map[string][]iwire.AckPolicy
	ackHook  func(ctx context.Context, groupID string, ack iwire.AckPolicy) error
}

func (p *simMultiShardAckBarrierProvider) SatisfyShardAckPolicy(ctx context.Context, groupID string, ack iwire.AckPolicy) error {
	p.mu.Lock()
	if p.ackCalls == nil {
		p.ackCalls = make(map[string][]iwire.AckPolicy)
	}
	p.ackCalls[groupID] = append(p.ackCalls[groupID], ack)
	hook := p.ackHook
	p.mu.Unlock()
	if hook != nil {
		return hook(ctx, groupID, ack)
	}
	return nil
}

func startMultiShardTestServerWithOpts(t testing.TB, opts ServerOptions) (*Server, *Client, func()) {
	t.Helper()
	srv := NewServer(opts)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(ctx, ln)
	}()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		cancel()
		_ = ln.Close()
		t.Fatalf("net.Dial: %v", err)
	}
	cli := NewClient(conn)
	if err := cli.Hello(ctx); err != nil {
		_ = cli.Close()
		cancel()
		_ = ln.Close()
		t.Fatalf("Hello: %v", err)
	}
	cleanup := func() {
		_ = cli.Close()
		cancel()
		_ = srv.Close()
		_ = ln.Close()
		<-done
	}
	return srv, cli, cleanup
}

func TestNativeWireMultiShard2PCAckPolicyEnforcement(t *testing.T) {
	ctx := context.Background()

	t.Run("fail_closed_without_ack_barrier_provider", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			ack  iwire.AckPolicy
		}{
			{name: "ack_flushed", ack: iwire.AckFlushed},
			{name: "ack_synced", ack: iwire.AckSynced},
		} {
			t.Run(tc.name, func(t *testing.T) {
				provider := newSimMultiShardClusterProvider(
					map[string]string{"accounts": "group-a", "ledger": "group-b"},
					[]string{"group-a", "group-b"},
				)
				var prepareCalls atomic.Int32
				provider.prepareHook = func(_ context.Context, _, _ string, _ uint64, _ []ClusterTxnWrite) error {
					prepareCalls.Add(1)
					return nil
				}
				_, cli, cleanup := startMultiShardTestServerWithOpts(t, ServerOptions{
					ClusterSubmitter: provider,
					DefaultAckPolicy: tc.ack,
				})
				defer cleanup()

				txnID, err := cli.BeginTxn(ctx)
				if err != nil {
					t.Fatalf("BeginTxn: %v", err)
				}
				if err := cli.TxnInsert(ctx, txnID, "accounts", []byte("a1"), []byte(`{"v":1}`)); err != nil {
					t.Fatalf("TxnInsert accounts: %v", err)
				}
				if err := cli.TxnInsert(ctx, txnID, "ledger", []byte("l1"), []byte(`{"v":2}`)); err != nil {
					t.Fatalf("TxnInsert ledger: %v", err)
				}
				err = cli.CommitTxn(ctx, txnID)
				var wireErr *WireError
				if !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrUnsupportedFeature {
					t.Fatalf("expected ErrUnsupportedFeature without ack barrier provider, got %v", err)
				}
				if got := prepareCalls.Load(); got != 0 {
					t.Fatalf("expected 0 Phase-1 prepare calls on fail-closed ack policy, got %d", got)
				}
			})
		}
	})

	t.Run("enforced_on_every_participating_shard", func(t *testing.T) {
		base := newSimMultiShardClusterProvider(
			map[string]string{"accounts": "group-a", "ledger": "group-b"},
			[]string{"group-a", "group-b"},
		)
		provider := &simMultiShardAckBarrierProvider{simMultiShardClusterProvider: base}

		_, cli, cleanup := startMultiShardTestServerWithOpts(t, ServerOptions{
			ClusterSubmitter: provider,
			DefaultAckPolicy: iwire.AckSynced,
		})
		defer cleanup()

		txnID, err := cli.BeginTxn(ctx)
		if err != nil {
			t.Fatalf("BeginTxn: %v", err)
		}
		if err := cli.TxnInsert(ctx, txnID, "accounts", []byte("a1"), []byte(`{"v":1}`)); err != nil {
			t.Fatalf("TxnInsert accounts: %v", err)
		}
		if err := cli.TxnInsert(ctx, txnID, "ledger", []byte("l1"), []byte(`{"v":2}`)); err != nil {
			t.Fatalf("TxnInsert ledger: %v", err)
		}
		if err := cli.CommitTxn(ctx, txnID); err != nil {
			t.Fatalf("CommitTxn with ack barrier provider: %v", err)
		}

		provider.mu.Lock()
		callsA := append([]iwire.AckPolicy(nil), provider.ackCalls["group-a"]...)
		callsB := append([]iwire.AckPolicy(nil), provider.ackCalls["group-b"]...)
		provider.mu.Unlock()
		if len(callsA) != 1 || callsA[0] != iwire.AckSynced {
			t.Fatalf("expected group-a AckSynced barrier call, got %v", callsA)
		}
		if len(callsB) != 1 || callsB[0] != iwire.AckSynced {
			t.Fatalf("expected group-b AckSynced barrier call, got %v", callsB)
		}

		// Verify a shard barrier error is surfaced cleanly.
		provider.mu.Lock()
		provider.ackHook = func(_ context.Context, groupID string, _ iwire.AckPolicy) error {
			if groupID == "group-b" {
				return protocolError(iwire.ErrDurabilityUnavailable, "shard group-b sync failed")
			}
			return nil
		}
		provider.mu.Unlock()

		txn2, err := cli.BeginTxn(ctx)
		if err != nil {
			t.Fatalf("BeginTxn 2: %v", err)
		}
		if err := cli.TxnInsert(ctx, txn2, "accounts", []byte("a2"), []byte(`{"v":2}`)); err != nil {
			t.Fatalf("TxnInsert 2 accounts: %v", err)
		}
		if err := cli.TxnInsert(ctx, txn2, "ledger", []byte("l2"), []byte(`{"v":2}`)); err != nil {
			t.Fatalf("TxnInsert 2 ledger: %v", err)
		}
		err = cli.CommitTxn(ctx, txn2)
		var wireErr *WireError
		if !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrDurabilityUnavailable {
			t.Fatalf("expected ErrDurabilityUnavailable on shard barrier failure, got %v", err)
		}
	})
}

func TestNativeWireMultiShard2PCServerOwnedRecoverySurvivesClientDisconnect(t *testing.T) {
	ctx := context.Background()

	t.Run("phase2_commit_converges_after_client_disconnect", func(t *testing.T) {
		provider := newSimMultiShardClusterProvider(
			map[string]string{"accounts": "group-a", "ledger": "group-b"},
			[]string{"group-a", "group-b"},
		)
		var failGroupBCommit atomic.Bool
		failGroupBCommit.Store(true)
		provider.commitHook = func(_ context.Context, _, groupID string, _ uint64) error {
			if groupID == "group-b" && failGroupBCommit.Load() {
				return raftcluster.ErrCommitAmbiguous
			}
			return nil
		}

		srv, cli, cleanup := startMultiShardTestServerWithOpts(t, ServerOptions{
			ClusterSubmitter: provider,
		})
		defer cleanup()

		txnID, err := cli.BeginTxn(ctx)
		if err != nil {
			t.Fatalf("BeginTxn: %v", err)
		}
		if err := cli.TxnInsert(ctx, txnID, "accounts", []byte("a1"), []byte(`{"v":1}`)); err != nil {
			t.Fatalf("TxnInsert accounts: %v", err)
		}
		if err := cli.TxnInsert(ctx, txnID, "ledger", []byte("l1"), []byte(`{"v":2}`)); err != nil {
			t.Fatalf("TxnInsert ledger: %v", err)
		}
		if err := cli.CommitTxn(ctx, txnID); err == nil {
			t.Fatalf("expected ambiguous Phase-2 commit error")
		}

		// Disconnect the client immediately!
		_ = cli.Close()
		time.Sleep(30 * time.Millisecond)

		if got := srv.multiShardRecoveryCount(); got != 1 {
			t.Fatalf("expected server-owned recovery to retain 1 entry after client disconnect, got %d", got)
		}

		// Heal group-b and wait for server-owned background recovery to converge it.
		failGroupBCommit.Store(false)
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if srv.multiShardRecoveryCount() == 0 {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if got := srv.multiShardRecoveryCount(); got != 0 {
			t.Fatalf("expected server-owned recovery to drain to 0, got %d", got)
		}
		if cur, ok := provider.getDoc("group-a", "accounts", []byte("a1")); !ok || string(cur) != `{"v":1}` {
			t.Fatalf("group-a not converged: %q (%v)", cur, ok)
		}
		if cur, ok := provider.getDoc("group-b", "ledger", []byte("l1")); !ok || string(cur) != `{"v":2}` {
			t.Fatalf("group-b not converged after disconnect: %q (%v)", cur, ok)
		}
	})

	t.Run("abort_cleanup_converges_after_client_disconnect", func(t *testing.T) {
		provider := newSimMultiShardClusterProvider(
			map[string]string{"accounts": "group-a", "ledger": "group-b"},
			[]string{"group-a", "group-b"},
		)
		var failAbort atomic.Bool
		failAbort.Store(true)
		provider.prepareHook = func(_ context.Context, _, groupID string, _ uint64, _ []ClusterTxnWrite) error {
			if groupID == "group-b" {
				return collections.ErrTxnConflict
			}
			return nil
		}
		provider.decisionErr = func(_ context.Context, _ string, decision CoordinatorTxnDecision, _ []ShardParticipant) error {
			if decision == DecisionAbort && failAbort.Load() {
				return errors.New("coordinator unavailable")
			}
			return nil
		}
		provider.abortHook = func(_ context.Context, _, groupID string) error {
			if groupID == "group-a" && failAbort.Load() {
				return errors.New("group-a unreachable")
			}
			return nil
		}

		srv, cli, cleanup := startMultiShardTestServerWithOpts(t, ServerOptions{
			ClusterSubmitter: provider,
		})
		defer cleanup()

		txnID, err := cli.BeginTxn(ctx)
		if err != nil {
			t.Fatalf("BeginTxn: %v", err)
		}
		if err := cli.TxnInsert(ctx, txnID, "accounts", []byte("a1"), []byte(`{"v":1}`)); err != nil {
			t.Fatalf("TxnInsert accounts: %v", err)
		}
		if err := cli.TxnInsert(ctx, txnID, "ledger", []byte("l1"), []byte(`{"v":2}`)); err != nil {
			t.Fatalf("TxnInsert ledger: %v", err)
		}
		if err := cli.CommitTxn(ctx, txnID); err == nil {
			t.Fatalf("expected Phase-1 conflict error")
		}

		// Disconnect the client immediately!
		_ = cli.Close()
		time.Sleep(30 * time.Millisecond)

		if got := srv.multiShardRecoveryCount(); got != 1 {
			t.Fatalf("expected server-owned recovery to retain 1 abort entry after disconnect, got %d", got)
		}

		// Heal abort path and wait for server-owned background recovery to converge it.
		failAbort.Store(false)
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if srv.multiShardRecoveryCount() == 0 {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if got := srv.multiShardRecoveryCount(); got != 0 {
			t.Fatalf("expected server-owned abort recovery to drain to 0, got %d", got)
		}
		shA := provider.shards["group-a"]
		shA.mu.Lock()
		prepCount := len(shA.prepared)
		shA.mu.Unlock()
		if prepCount != 0 {
			t.Fatalf("expected group-a prepared entries to be aborted, got %d", prepCount)
		}
	})
}

func TestNativeWireMultiShard2PCBackgroundRetiredAbortNeverReportsCommitSuccess(t *testing.T) {
	provider := newSimMultiShardClusterProvider(
		map[string]string{"accounts": "group-a", "ledger": "group-b"},
		[]string{"group-a", "group-b"},
	)
	var failAbort atomic.Bool
	failAbort.Store(true)
	provider.prepareHook = func(_ context.Context, _, groupID string, _ uint64, _ []ClusterTxnWrite) error {
		if groupID == "group-b" {
			return collections.ErrTxnConflict
		}
		return nil
	}
	provider.decisionErr = func(_ context.Context, _ string, decision CoordinatorTxnDecision, _ []ShardParticipant) error {
		if decision == DecisionAbort && failAbort.Load() {
			return errors.New("coordinator unavailable")
		}
		return nil
	}
	provider.abortHook = func(_ context.Context, _, groupID string) error {
		if groupID == "group-a" && failAbort.Load() {
			return errors.New("group-a unreachable")
		}
		return nil
	}

	srv, cli, cleanup := startMultiShardTestServerWithOpts(t, ServerOptions{
		ClusterSubmitter: provider,
	})
	defer cleanup()

	ctx := context.Background()
	txnID, err := cli.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("BeginTxn: %v", err)
	}
	if err := cli.TxnInsert(ctx, txnID, "accounts", []byte("a1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("TxnInsert accounts: %v", err)
	}
	if err := cli.TxnInsert(ctx, txnID, "ledger", []byte("l1"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("TxnInsert ledger: %v", err)
	}
	if err := cli.CommitTxn(ctx, txnID); err == nil {
		t.Fatalf("expected Phase-1 conflict error")
	}

	// Heal abort cleanup and wait for server background recovery to retire the entry.
	failAbort.Store(false)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srv.multiShardRecoveryCount() == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if got := srv.multiShardRecoveryCount(); got != 0 {
		t.Fatalf("expected background abort recovery to drain to 0, got %d", got)
	}

	// Retrying CommitTxn after background abort recovery MUST fail (never return ok!).
	err = cli.CommitTxn(ctx, txnID)
	var wireErr *WireError
	if !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrCatalogChanged {
		t.Fatalf("expected ErrCatalogChanged on CommitTxn after background abort retirement, got %v", err)
	}
}

func TestNativeWireMultiShard2PCBackgroundRetiredCommitEnforcesAckBarrier(t *testing.T) {
	base := newSimMultiShardClusterProvider(
		map[string]string{"accounts": "group-a", "ledger": "group-b"},
		[]string{"group-a", "group-b"},
	)
	var failGroupBCommit atomic.Bool
	failGroupBCommit.Store(true)
	base.commitHook = func(_ context.Context, _, groupID string, _ uint64) error {
		if groupID == "group-b" && failGroupBCommit.Load() {
			return raftcluster.ErrCommitAmbiguous
		}
		return nil
	}
	provider := &simMultiShardAckBarrierProvider{simMultiShardClusterProvider: base}

	srv, cli, cleanup := startMultiShardTestServerWithOpts(t, ServerOptions{
		ClusterSubmitter: provider,
		DefaultAckPolicy: iwire.AckSynced,
	})
	defer cleanup()

	ctx := context.Background()
	txnID, err := cli.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("BeginTxn: %v", err)
	}
	if err := cli.TxnInsert(ctx, txnID, "accounts", []byte("a1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("TxnInsert accounts: %v", err)
	}
	if err := cli.TxnInsert(ctx, txnID, "ledger", []byte("l1"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("TxnInsert ledger: %v", err)
	}
	if err := cli.CommitTxn(ctx, txnID); err == nil {
		t.Fatalf("expected ambiguous Phase-2 commit error")
	}

	// Heal group-b and wait for background recovery to finish Phase-2 commit.
	failGroupBCommit.Store(false)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srv.multiShardRecoveryCount() == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if got := srv.multiShardRecoveryCount(); got != 0 {
		t.Fatalf("expected background commit recovery to drain to 0, got %d", got)
	}

	// Retry CommitTxn on the same connection: MUST enforce AckSynced barrier on every shard!
	if err := cli.CommitTxn(ctx, txnID); err != nil {
		t.Fatalf("CommitTxn retry after background commit recovery failed: %v", err)
	}
	provider.mu.Lock()
	callsA := append([]iwire.AckPolicy(nil), provider.ackCalls["group-a"]...)
	callsB := append([]iwire.AckPolicy(nil), provider.ackCalls["group-b"]...)
	provider.mu.Unlock()
	if len(callsA) != 1 || callsA[0] != iwire.AckSynced {
		t.Fatalf("expected group-a AckSynced barrier after background recovery, got %v", callsA)
	}
	if len(callsB) != 1 || callsB[0] != iwire.AckSynced {
		t.Fatalf("expected group-b AckSynced barrier after background recovery, got %v", callsB)
	}
}

func TestNativeWireMultiShard2PCCommitRetryAgainstLiveCompletedAbortState(t *testing.T) {
	provider := newSimMultiShardClusterProvider(
		map[string]string{"accounts": "group-a", "ledger": "group-b"},
		[]string{"group-a", "group-b"},
	)
	var failAbort atomic.Bool
	failAbort.Store(true)
	provider.prepareHook = func(_ context.Context, _, groupID string, _ uint64, _ []ClusterTxnWrite) error {
		if groupID == "group-b" {
			return collections.ErrTxnConflict
		}
		return nil
	}
	provider.decisionErr = func(_ context.Context, _ string, decision CoordinatorTxnDecision, _ []ShardParticipant) error {
		if decision == DecisionAbort && failAbort.Load() {
			return errors.New("coordinator unavailable")
		}
		return nil
	}
	provider.abortHook = func(_ context.Context, _, groupID string) error {
		if groupID == "group-a" && failAbort.Load() {
			return errors.New("group-a unreachable")
		}
		return nil
	}

	srv, cli, cleanup := startMultiShardTestServerWithOpts(t, ServerOptions{
		ClusterSubmitter: provider,
	})
	defer cleanup()

	ctx := context.Background()
	txnID, err := cli.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("BeginTxn: %v", err)
	}
	if err := cli.TxnInsert(ctx, txnID, "accounts", []byte("a1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("TxnInsert accounts: %v", err)
	}
	if err := cli.TxnInsert(ctx, txnID, "ledger", []byte("l1"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("TxnInsert ledger: %v", err)
	}
	if err := cli.CommitTxn(ctx, txnID); err == nil {
		t.Fatalf("expected Phase-1 conflict error")
	}

	// Simulate the exact race window where abortPending has just cleared to false
	// on the live recovery state before the entry is deleted from reg.entries.
	reg := srv.multiShardRecoveryRegistry(false)
	if reg == nil {
		t.Fatalf("expected recovery registry to exist")
	}
	reg.mu.Lock()
	var liveState *multiShard2PCState
	for _, st := range reg.entries {
		liveState = st
		break
	}
	reg.mu.Unlock()
	if liveState == nil {
		t.Fatalf("expected live abort recovery state in registry")
	}
	liveState.mu.Lock()
	liveState.abortPending = false
	liveState.mu.Unlock()

	// Calling redriveMultiShardPhase2Commit directly MUST reject without panicking.
	if err := redriveMultiShardPhase2Commit(ctx, provider, liveState); !errors.Is(err, collections.ErrTxnConflict) {
		t.Fatalf("expected ErrTxnConflict from redriveMultiShardPhase2Commit on decidedAbort state, got %v", err)
	}

	// Retrying CommitTxn on the client MUST return ErrCatalogChanged without panicking.
	err = cli.CommitTxn(ctx, txnID)
	var wireErr *WireError
	if !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrCatalogChanged {
		t.Fatalf("expected ErrCatalogChanged on CommitTxn against live completed abort state, got %v", err)
	}
}

func TestNativeWireMultiShard2PCAckBarrierFailureRetryConverges(t *testing.T) {
	base := newSimMultiShardClusterProvider(
		map[string]string{"accounts": "group-a", "ledger": "group-b"},
		[]string{"group-a", "group-b"},
	)
	var failFirstBarrier atomic.Bool
	failFirstBarrier.Store(true)
	provider := &simMultiShardAckBarrierProvider{
		simMultiShardClusterProvider: base,
		ackHook: func(_ context.Context, groupID string, _ iwire.AckPolicy) error {
			if groupID == "group-b" && failFirstBarrier.Load() {
				return protocolError(iwire.ErrDurabilityUnavailable, "group-b sync transiently unavailable")
			}
			return nil
		},
	}

	_, cli, cleanup := startMultiShardTestServerWithOpts(t, ServerOptions{
		ClusterSubmitter: provider,
		DefaultAckPolicy: iwire.AckSynced,
	})
	defer cleanup()

	ctx := context.Background()
	txnID, err := cli.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("BeginTxn: %v", err)
	}
	if err := cli.TxnInsert(ctx, txnID, "accounts", []byte("a1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("TxnInsert accounts: %v", err)
	}
	if err := cli.TxnInsert(ctx, txnID, "ledger", []byte("l1"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("TxnInsert ledger: %v", err)
	}

	// Initial commit commits Phase-2 but fails the AckSynced barrier on group-b.
	err = cli.CommitTxn(ctx, txnID)
	var wireErr *WireError
	if !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrDurabilityUnavailable {
		t.Fatalf("expected ErrDurabilityUnavailable on initial ack barrier failure, got %v", err)
	}

	// Heal the barrier and retry CommitTxn: MUST succeed instead of returning ErrCursorNotFound!
	failFirstBarrier.Store(false)
	if err := cli.CommitTxn(ctx, txnID); err != nil {
		t.Fatalf("CommitTxn retry after ack barrier failure failed: %v", err)
	}

	provider.mu.Lock()
	callsA := len(provider.ackCalls["group-a"])
	callsB := len(provider.ackCalls["group-b"])
	provider.mu.Unlock()
	if callsA < 2 || callsB < 2 {
		t.Fatalf("expected barrier to be invoked on initial attempt and retry for both shards, got group-a=%d group-b=%d", callsA, callsB)
	}
}

func TestNativeWireMultiShard2PCAbortRecoveryRetainedAfterDecisionAbortSuccess(t *testing.T) {
	provider := newSimMultiShardClusterProvider(
		map[string]string{"accounts": "group-a", "ledger": "group-b"},
		[]string{"group-a", "group-b"},
	)
	var failAbortA atomic.Bool
	failAbortA.Store(true)
	provider.prepareHook = func(_ context.Context, _, groupID string, _ uint64, _ []ClusterTxnWrite) error {
		if groupID == "group-b" {
			// Ensure group-a has durably prepared before group-b triggers Phase-1 abort.
			shA := provider.shards["group-a"]
			deadline := time.Now().Add(time.Second)
			for time.Now().Before(deadline) {
				shA.mu.Lock()
				n := len(shA.prepared)
				shA.mu.Unlock()
				if n > 0 {
					break
				}
				time.Sleep(time.Millisecond)
			}
			return collections.ErrTxnConflict
		}
		return nil
	}
	// Note: RecordCoordinatorDecision(DecisionAbort) succeeds immediately, while
	// AbortShardTransaction on group-a fails transiently.
	provider.abortHook = func(_ context.Context, _, groupID string) error {
		if groupID == "group-a" && failAbortA.Load() {
			return errors.New("group-a transiently unreachable")
		}
		return nil
	}

	srv, cli, cleanup := startMultiShardTestServerWithOpts(t, ServerOptions{
		ClusterSubmitter: provider,
	})
	defer cleanup()

	ctx := context.Background()
	txnID, err := cli.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("BeginTxn: %v", err)
	}
	if err := cli.TxnInsert(ctx, txnID, "accounts", []byte("a1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("TxnInsert accounts: %v", err)
	}
	if err := cli.TxnInsert(ctx, txnID, "ledger", []byte("l1"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("TxnInsert ledger: %v", err)
	}
	if err := cli.CommitTxn(ctx, txnID); err == nil {
		t.Fatalf("expected Phase-1 conflict error")
	}

	// Even though DecisionAbort succeeded, abort recovery MUST remain retained until
	// group-a confirms AbortShardTransaction.
	if got := srv.multiShardRecoveryCount(); got != 1 {
		t.Fatalf("expected 1 retained abort recovery entry while group-a abort fails, got %d", got)
	}
	shA := provider.shards["group-a"]
	shA.mu.Lock()
	prepBefore := len(shA.prepared)
	shA.mu.Unlock()
	if prepBefore == 0 {
		t.Fatalf("expected group-a prepared entry to still be held before abort succeeds")
	}

	// Heal group-a and wait for background recovery to clean up group-a and drain.
	failAbortA.Store(false)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srv.multiShardRecoveryCount() == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if got := srv.multiShardRecoveryCount(); got != 0 {
		t.Fatalf("expected abort recovery to drain to 0 after group-a healed, got %d", got)
	}
	shA.mu.Lock()
	prepAfter := len(shA.prepared)
	shA.mu.Unlock()
	if prepAfter != 0 {
		t.Fatalf("expected group-a prepared entries to be cleared after abort recovery, got %d", prepAfter)
	}
}

func TestNativeWireMultiShard2PCInitialAbortTimeoutHandsOffToRecovery(t *testing.T) {
	origTimeout := multiShardInitialAbortTimeout
	multiShardInitialAbortTimeout = 50 * time.Millisecond
	defer func() { multiShardInitialAbortTimeout = origTimeout }()

	provider := newSimMultiShardClusterProvider(
		map[string]string{"accounts": "group-a", "ledger": "group-b"},
		[]string{"group-a", "group-b"},
	)
	unblockAbortA := make(chan struct{})
	provider.prepareHook = func(_ context.Context, _, groupID string, _ uint64, _ []ClusterTxnWrite) error {
		if groupID == "group-b" {
			return collections.ErrTxnConflict
		}
		return nil
	}
	provider.abortHook = func(ctx context.Context, _, groupID string) error {
		if groupID == "group-a" {
			select {
			case <-unblockAbortA:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}

	srv, cli, cleanup := startMultiShardTestServerWithOpts(t, ServerOptions{
		ClusterSubmitter: provider,
	})
	defer cleanup()

	ctx := context.Background()
	txnID, err := cli.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("BeginTxn: %v", err)
	}
	if err := cli.TxnInsert(ctx, txnID, "accounts", []byte("a1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("TxnInsert accounts: %v", err)
	}
	if err := cli.TxnInsert(ctx, txnID, "ledger", []byte("l1"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("TxnInsert ledger: %v", err)
	}

	start := time.Now()
	if err := cli.CommitTxn(ctx, txnID); err == nil {
		t.Fatalf("expected Phase-1 conflict error")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("CommitTxn blocked for %v on initial abort cleanup, want prompt bounded timeout", elapsed)
	}

	// Unfinished abort must be handed off to server-owned background recovery.
	if got := srv.multiShardRecoveryCount(); got != 1 {
		t.Fatalf("expected 1 retained abort recovery entry after bounded timeout, got %d", got)
	}

	// Unblock group-a abort and verify background recovery drains cleanly.
	close(unblockAbortA)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srv.multiShardRecoveryCount() == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if got := srv.multiShardRecoveryCount(); got != 0 {
		t.Fatalf("expected background abort recovery to drain to 0 after unblock, got %d", got)
	}
}

func TestNativeWireMultiGroupWatchLargeCompositeTokenBudget(t *testing.T) {
	const numGroups = 300
	groups := make([]string, numGroups)
	for i := 0; i < numGroups; i++ {
		groups[i] = fmt.Sprintf("group-%04d", i)
	}
	provider := newSimMultiShardClusterProvider(nil, groups)
	// Emit 4 events on group-0000; each event carries the full 300-group v2 composite
	// token (~7,503 bytes > 4096 bytes!) plus the post-batch resume token (~7,503 bytes).
	provider.watchEvents["group-0000"] = []collections.ChangeEvent{
		makeTestChangeEvent(1, 0, "orders", "d-1"),
		makeTestChangeEvent(2, 0, "orders", "d-2"),
		makeTestChangeEvent(3, 0, "orders", "d-3"),
		makeTestChangeEvent(4, 0, "orders", "d-4"),
	}

	// Choose a tight MaxSectionLen (24 KiB) where 2 events + post-batch token fit (~22.6 KiB)
	// but 3 events + post-batch token (~30.2 KiB) would overflow if only a fixed 4 KiB
	// reserve were used.
	limits := iwire.DefaultLimits()
	limits.MaxSectionLen = 24 * 1024
	limits.MaxFrameSize = 64 * 1024

	_, cli, cleanup := startMultiShardTestServerWithOpts(t, ServerOptions{
		ClusterSubmitter: provider,
		Limits:           limits,
	})
	defer cleanup()

	ctx := context.Background()
	openRes, err := cli.WatchOpen(ctx, WatchOpenOptions{})
	if err != nil {
		t.Fatalf("WatchOpen: %v", err)
	}
	if len(openRes.ResumeToken) <= 4096 {
		t.Fatalf("expected large >4096B composite token for 300 groups, got %d bytes", len(openRes.ResumeToken))
	}

	var received []string
	for len(received) < 4 {
		res, err := cli.WatchNext(ctx, openRes.WatchID, 10, 100)
		if err != nil {
			t.Fatalf("WatchNext failed with tight MaxSectionLen: %v", err)
		}
		if len(res.Events) == 0 {
			t.Fatalf("expected events, got empty batch after %d received", len(received))
		}
		if _, err := ParseCompositeResumeTokenBytes(res.PostBatchResumeToken); err != nil {
			t.Fatalf("invalid PostBatchResumeToken: %v", err)
		}
		for _, ev := range res.Events {
			if _, err := ParseCompositeResumeTokenBytes(ev.Token); err != nil {
				t.Fatalf("invalid event v2 token: %v", err)
			}
			received = append(received, string(ev.DocumentID))
		}
	}
	if len(received) != 4 || received[0] != "d-1" || received[3] != "d-4" {
		t.Fatalf("unexpected received sequence: %v", received)
	}
}

func TestNativeWireMultiShardRecoveryRegistryCleanedOnServerClose(t *testing.T) {
	ctx := context.Background()

	t.Run("terminal_only_registry_deleted_on_server_close", func(t *testing.T) {
		base := newSimMultiShardClusterProvider(
			map[string]string{"accounts": "group-a", "ledger": "group-b"},
			[]string{"group-a", "group-b"},
		)
		provider := &simMultiShardAckBarrierProvider{
			simMultiShardClusterProvider: base,
			ackHook: func(_ context.Context, groupID string, _ iwire.AckPolicy) error {
				if groupID == "group-b" {
					return protocolError(iwire.ErrDurabilityUnavailable, "barrier unavailable")
				}
				return nil
			},
		}
		srv, cli, cleanup := startMultiShardTestServerWithOpts(t, ServerOptions{
			ClusterSubmitter: provider,
			DefaultAckPolicy: iwire.AckSynced,
		})

		txnID, err := cli.BeginTxn(ctx)
		if err != nil {
			cleanup()
			t.Fatalf("BeginTxn: %v", err)
		}
		if err := cli.TxnInsert(ctx, txnID, "accounts", []byte("a1"), []byte(`{"v":1}`)); err != nil {
			cleanup()
			t.Fatalf("TxnInsert accounts: %v", err)
		}
		if err := cli.TxnInsert(ctx, txnID, "ledger", []byte("l1"), []byte(`{"v":2}`)); err != nil {
			cleanup()
			t.Fatalf("TxnInsert ledger: %v", err)
		}
		// Barrier failure creates a terminal-only registry (no active recovery loop).
		if err := cli.CommitTxn(ctx, txnID); err == nil {
			cleanup()
			t.Fatalf("expected ack barrier error")
		}
		if _, exists := serverMultiShardRecoveryMap.Load(srv); !exists {
			cleanup()
			t.Fatalf("expected recovery registry to exist before Server.Close()")
		}

		cleanup()
		if _, exists := serverMultiShardRecoveryMap.Load(srv); exists {
			t.Fatalf("expected terminal-only recovery registry to be deleted on Server.Close()")
		}
	})

	t.Run("drained_idle_registry_deleted_on_server_close", func(t *testing.T) {
		provider := newSimMultiShardClusterProvider(
			map[string]string{"accounts": "group-a", "ledger": "group-b"},
			[]string{"group-a", "group-b"},
		)
		var failGroupBCommit atomic.Bool
		failGroupBCommit.Store(true)
		provider.commitHook = func(_ context.Context, _, groupID string, _ uint64) error {
			if groupID == "group-b" && failGroupBCommit.Load() {
				return raftcluster.ErrCommitAmbiguous
			}
			return nil
		}
		srv, cli, cleanup := startMultiShardTestServerWithOpts(t, ServerOptions{
			ClusterSubmitter: provider,
		})

		txnID, err := cli.BeginTxn(ctx)
		if err != nil {
			cleanup()
			t.Fatalf("BeginTxn: %v", err)
		}
		if err := cli.TxnInsert(ctx, txnID, "accounts", []byte("a1"), []byte(`{"v":1}`)); err != nil {
			cleanup()
			t.Fatalf("TxnInsert accounts: %v", err)
		}
		if err := cli.TxnInsert(ctx, txnID, "ledger", []byte("l1"), []byte(`{"v":2}`)); err != nil {
			cleanup()
			t.Fatalf("TxnInsert ledger: %v", err)
		}
		if err := cli.CommitTxn(ctx, txnID); err == nil {
			cleanup()
			t.Fatalf("expected ambiguous Phase-2 commit error")
		}
		failGroupBCommit.Store(false)
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if srv.multiShardRecoveryCount() == 0 {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if got := srv.multiShardRecoveryCount(); got != 0 {
			cleanup()
			t.Fatalf("expected recovery to drain before Server.Close(), got %d", got)
		}
		// Give the drained recovery loop a moment to exit while registry remains idle.
		time.Sleep(40 * time.Millisecond)

		cleanup()
		if _, exists := serverMultiShardRecoveryMap.Load(srv); exists {
			t.Fatalf("expected drained idle recovery registry to be deleted on Server.Close()")
		}
	})
}

func TestNativeWireMultiShard2PCCommitDuringServerCloseNoPanic(t *testing.T) {
	provider := newSimMultiShardClusterProvider(
		map[string]string{"accounts": "group-a", "ledger": "group-b"},
		[]string{"group-a", "group-b"},
	)
	inDecision := make(chan struct{})
	provider.decisionErr = func(ctx context.Context, _ string, decision CoordinatorTxnDecision, _ []ShardParticipant) error {
		if decision == DecisionCommit {
			close(inDecision)
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}

	srv, cli, cleanup := startMultiShardTestServerWithOpts(t, ServerOptions{
		ClusterSubmitter: provider,
	})
	defer cleanup()

	ctx := context.Background()
	txnID, err := cli.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("BeginTxn: %v", err)
	}
	if err := cli.TxnInsert(ctx, txnID, "accounts", []byte("a1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("TxnInsert accounts: %v", err)
	}
	if err := cli.TxnInsert(ctx, txnID, "ledger", []byte("l1"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("TxnInsert ledger: %v", err)
	}

	commitErrCh := make(chan error, 1)
	go func() {
		commitErrCh <- cli.CommitTxn(ctx, txnID)
	}()

	<-inDecision
	// Close the server while RecordCoordinatorDecision is in-flight and no recovery
	// registry has been created yet; retainMultiShardRecovery MUST NOT panic!
	if err := srv.Close(); err != nil {
		t.Fatalf("srv.Close: %v", err)
	}
	if err := <-commitErrCh; err == nil {
		t.Fatalf("expected commit error on server shutdown, got nil")
	}
	if _, exists := serverMultiShardRecoveryMap.Load(srv); exists {
		t.Fatalf("expected no leaked recovery registry after Server.Close()")
	}
}

func BenchmarkNativeWireMultiShard2PCCommit(b *testing.B) {
	provider := newSimMultiShardClusterProvider(
		map[string]string{
			"col_a": "group-a",
			"col_b": "group-b",
			"col_c": "group-c",
		},
		[]string{"group-a", "group-b", "group-c"},
	)
	ctx := context.Background()
	docPayload := []byte(`{"balance":100,"status":"active"}`)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := []byte(fmt.Sprintf("doc-%d", i))
		staged := []stagedMultiShardWrite{
			{
				groupID: "group-a",
				term:    1,
				write: ClusterTxnWrite{
					Collection: "col_a",
					DocumentID: id,
					Document:   docPayload,
					Op:         ClusterTxnWriteInsert,
				},
			},
			{
				groupID: "group-b",
				term:    1,
				write: ClusterTxnWrite{
					Collection: "col_b",
					DocumentID: id,
					Document:   docPayload,
					Op:         ClusterTxnWriteInsert,
				},
			},
			{
				groupID: "group-c",
				term:    1,
				write: ClusterTxnWrite{
					Collection: "col_c",
					DocumentID: id,
					Document:   docPayload,
					Op:         ClusterTxnWriteInsert,
				},
			},
		}
		res := executeMultiShard2PC(ctx, provider, fmt.Sprintf("bench-txn-%d", i), staged)
		if res.err != nil {
			b.Fatalf("executeMultiShard2PC: %v", res.err)
		}
	}
}

func BenchmarkNativeWireMultiGroupWatchMerge(b *testing.B) {
	const numGroups = 4
	const eventsPerGroup = 256
	groups := make([]string, numGroups)
	eventsByGroup := make(map[string][]collections.ChangeEvent, numGroups)
	for g := 0; g < numGroups; g++ {
		gid := fmt.Sprintf("group-%02d", g)
		groups[g] = gid
		evs := make([]collections.ChangeEvent, eventsPerGroup)
		for j := 0; j < eventsPerGroup; j++ {
			lsn := uint64(j*numGroups + g + 1)
			evs[j] = makeTestChangeEvent(lsn, 0, "orders", fmt.Sprintf("d-%d-%d", g, j))
		}
		eventsByGroup[gid] = evs
	}
	sort.Strings(groups)

	provider := newSimMultiShardClusterProvider(nil, groups)
	provider.watchEvents = eventsByGroup
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		mg, err := openMultiGroupWatchStream(ctx, provider, collections.WatchOptions{}, nil)
		if err != nil {
			b.Fatalf("openMultiGroupWatchStream: %v", err)
		}
		count := 0
		for {
			_, tok, ok, err := mg.TryNext(ctx)
			if err != nil {
				b.Fatalf("TryNext: %v", err)
			}
			if !ok {
				break
			}
			_ = tok.EncodeBytes()
			count++
		}
		if count != numGroups*eventsPerGroup {
			b.Fatalf("merged %d events, want %d", count, numGroups*eventsPerGroup)
		}
		_ = mg.Close()
	}
}
