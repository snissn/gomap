package raftcluster

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func openTestCollectionManagerForTwoPC(t *testing.T) *collections.CollectionManager {
	t.Helper()
	database, err := backenddb.Open(backenddb.Options{
		Dir:                    t.TempDir(),
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	t.Cleanup(func() { _ = database.Close() })
	return collections.NewCollectionManager(database)
}

func TestTwoPCCoordinatorStore_DurableReloadAndConflictRejection(t *testing.T) {
	ctx := context.Background()
	logPath := filepath.Join(t.TempDir(), "coordinator", "twopc.jsonl")

	store, err := OpenTwoPCCoordinatorStore(logPath)
	if err != nil {
		t.Fatalf("OpenTwoPCCoordinatorStore: %v", err)
	}

	parts := []TwoPCParticipant{
		{GroupID: "group-a", Term: 3, PrepareLSN: 10, CommitToken: 101},
		{GroupID: "group-b", Term: 5, PrepareLSN: 20, CommitToken: 202},
	}

	// Record commit decision and verify idempotent replay.
	if err := store.RecordDecision(ctx, "txn-commit-1", DecisionCommit, parts); err != nil {
		t.Fatalf("RecordDecision commit: %v", err)
	}
	if err := store.RecordDecision(ctx, "txn-commit-1", DecisionCommit, parts); err != nil {
		t.Fatalf("idempotent RecordDecision commit: %v", err)
	}

	// Conflicting decision for the same txnID must be rejected.
	if err := store.RecordDecision(ctx, "txn-commit-1", DecisionAbort, parts); !errors.Is(err, ErrTwoPCConflictingDecision) {
		t.Fatalf("conflicting abort after commit: got %v, want ErrTwoPCConflictingDecision", err)
	}

	// Record an abort decision and reject conflicting commit.
	if err := store.RecordDecision(ctx, "txn-abort-1", DecisionAbort, parts[:1]); err != nil {
		t.Fatalf("RecordDecision abort: %v", err)
	}
	if err := store.RecordDecision(ctx, "txn-abort-1", DecisionCommit, parts[:1]); !errors.Is(err, ErrTwoPCConflictingDecision) {
		t.Fatalf("conflicting commit after abort: got %v, want ErrTwoPCConflictingDecision", err)
	}

	// Record a third txn and mark it resolved before restart.
	if err := store.RecordDecision(ctx, "txn-resolved-1", DecisionCommit, parts); err != nil {
		t.Fatalf("RecordDecision resolved: %v", err)
	}
	if err := store.MarkResolved(ctx, "txn-resolved-1"); err != nil {
		t.Fatalf("MarkResolved: %v", err)
	}
	// MarkResolved is idempotent.
	if err := store.MarkResolved(ctx, "txn-resolved-1"); err != nil {
		t.Fatalf("MarkResolved idempotent: %v", err)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Simulate a torn trailing write at EOF (crash mid-append) before reopening.
	f, err := os.OpenFile(logPath, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("OpenFile append torn tail: %v", err)
	}
	if _, err := f.WriteString(`{"op":"decision","payload":{"txn_id":"torn"`); err != nil {
		_ = f.Close()
		t.Fatalf("write torn tail: %v", err)
	}
	_ = f.Close()

	// Reopen and verify durable state survived restart and torn tail was truncated.
	reopened, err := OpenTwoPCCoordinatorStore(logPath)
	if err != nil {
		t.Fatalf("reopen OpenTwoPCCoordinatorStore: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	pending := reopened.PendingRecoveries()
	if len(pending) != 2 {
		t.Fatalf("PendingRecoveries len=%d, want 2: %+v", len(pending), pending)
	}

	gotCommit, ok := reopened.Get("txn-commit-1")
	if !ok || gotCommit.Decision != DecisionCommit || gotCommit.Resolved || len(gotCommit.Participants) != 2 {
		t.Fatalf("unexpected reloaded commit record: ok=%v rec=%+v", ok, gotCommit)
	}
	gotAbort, ok := reopened.Get("txn-abort-1")
	if !ok || gotAbort.Decision != DecisionAbort || gotAbort.Resolved || len(gotAbort.Participants) != 1 {
		t.Fatalf("unexpected reloaded abort record: ok=%v rec=%+v", ok, gotAbort)
	}
	gotResolved, ok := reopened.Get("txn-resolved-1")
	if !ok || !gotResolved.Resolved {
		t.Fatalf("expected txn-resolved-1 to remain resolved after reopen: ok=%v rec=%+v", ok, gotResolved)
	}

	// Conflict check persists after restart.
	if err := reopened.RecordDecision(ctx, "txn-commit-1", DecisionAbort, parts); !errors.Is(err, ErrTwoPCConflictingDecision) {
		t.Fatalf("post-reopen conflicting decision: got %v, want ErrTwoPCConflictingDecision", err)
	}
}

func TestTwoPCShardParticipant_LocksOCCIdempotencyAndTTL(t *testing.T) {
	ctx := context.Background()
	mgr := openTestCollectionManagerForTwoPC(t)

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.accounts",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("app.accounts")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	initialDoc := []byte(`{"_id":"a1","bal":100}`)
	if _, err := col.Insert([]byte("a1"), initialDoc); err != nil {
		t.Fatalf("seed Insert: %v", err)
	}

	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	var clockMu sync.Mutex
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advanceClock := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	p := NewShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID: "group-a",
		Manager: mgr,
		TermFn:  func() uint64 { return 7 },
		Now:     nowFn,
	})

	// 1. OCC ExpectedPrev mismatch fails with ErrTxnConflict.
	_, err = p.Prepare(ctx, "txn-occ-bad", 7, []Shard2PCWrite{{
		Collection:           "app.accounts",
		DocumentID:           []byte("a1"),
		Document:             []byte(`{"_id":"a1","bal":90}`),
		Op:                   Shard2PCWriteUpdate,
		HasExpectedPrev:      true,
		ExpectedPrevFound:    true,
		ExpectedPrevDocument: []byte(`{"_id":"a1","bal":999}`),
	}})
	if !errors.Is(err, collections.ErrTxnConflict) {
		t.Fatalf("OCC mismatch: got %v, want ErrTxnConflict", err)
	}

	// 2. Insert duplicate key fails with ErrDocumentExists.
	_, err = p.Prepare(ctx, "txn-dup", 7, []Shard2PCWrite{{
		Collection: "app.accounts",
		DocumentID: []byte("a1"),
		Document:   []byte(`{"_id":"a1","bal":50}`),
		Op:         Shard2PCWriteInsert,
	}})
	if !errors.Is(err, collections.ErrDocumentExists) {
		t.Fatalf("Insert duplicate: got %v, want ErrDocumentExists", err)
	}

	// 3. Stale term rejected.
	_, err = p.Prepare(ctx, "txn-stale-term", 6, []Shard2PCWrite{{
		Collection: "app.accounts",
		DocumentID: []byte("a2"),
		Document:   []byte(`{"_id":"a2","bal":10}`),
		Op:         Shard2PCWriteInsert,
	}})
	if !errors.Is(err, ErrTwoPCStaleTerm) {
		t.Fatalf("stale term: got %v, want ErrTwoPCStaleTerm", err)
	}

	// 4. Valid prepare acquires per-key lock; idempotent Prepare returns same receipt.
	writes1 := []Shard2PCWrite{{
		Collection:           "app.accounts",
		DocumentID:           []byte("a1"),
		Document:             []byte(`{"_id":"a1","bal":80}`),
		Op:                   Shard2PCWriteUpdate,
		HasExpectedPrev:      true,
		ExpectedPrevFound:    true,
		ExpectedPrevDocument: initialDoc,
	}}
	rcpt1, err := p.Prepare(ctx, "txn-1", 7, writes1)
	if err != nil {
		t.Fatalf("Prepare txn-1: %v", err)
	}
	rcpt1Dup, err := p.Prepare(ctx, "txn-1", 7, writes1)
	if err != nil {
		t.Fatalf("idempotent Prepare txn-1: %v", err)
	}
	if rcpt1 != rcpt1Dup {
		t.Fatalf("idempotent Prepare receipt mismatch: %+v != %+v", rcpt1, rcpt1Dup)
	}

	// 5. Conflicting concurrent prepare on same key fails with ErrTxnConflict.
	_, err = p.Prepare(ctx, "txn-2", 7, []Shard2PCWrite{{
		Collection: "app.accounts",
		DocumentID: []byte("a1"),
		Document:   []byte(`{"_id":"a1","bal":70}`),
		Op:         Shard2PCWritePut,
	}})
	if !errors.Is(err, collections.ErrTxnConflict) {
		t.Fatalf("lock conflict: got %v, want ErrTxnConflict", err)
	}

	// 6. Wrong CommitToken rejected.
	if err := p.Commit(ctx, "txn-1", rcpt1.CommitToken+999); !errors.Is(err, ErrTwoPCCommitTokenMismatch) {
		t.Fatalf("wrong commit token: got %v, want ErrTwoPCCommitTokenMismatch", err)
	}

	// 7. Concurrent idempotent Commit succeeds and applies write once.
	var wg sync.WaitGroup
	errs := make([]error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			errs[idx] = p.Commit(ctx, "txn-1", rcpt1.CommitToken)
		}(i)
	}
	wg.Wait()
	for i, cerr := range errs {
		if cerr != nil {
			t.Fatalf("concurrent Commit[%d]: %v", i, cerr)
		}
	}
	if p.LockedKeyCount() != 0 || p.PreparedCount() != 0 {
		t.Fatalf("expected 0 locks/prepared after commit, got locks=%d prepared=%d", p.LockedKeyCount(), p.PreparedCount())
	}

	gotDoc, err := col.Get([]byte("a1"))
	if err != nil {
		t.Fatalf("col.Get(a1): %v", err)
	}
	if !bytes.Equal(gotDoc, []byte(`{"_id":"a1","bal":80}`)) {
		t.Fatalf("committed doc = %s, want bal=80", gotDoc)
	}

	// 8. Abort releases locks and is idempotent.
	if _, err := p.Prepare(ctx, "txn-abort", 7, []Shard2PCWrite{{
		Collection: "app.accounts",
		DocumentID: []byte("a1"),
		Document:   []byte(`{"_id":"a1","bal":0}`),
		Op:         Shard2PCWritePut,
	}}); err != nil {
		t.Fatalf("Prepare txn-abort: %v", err)
	}
	if err := p.Abort(ctx, "txn-abort"); err != nil {
		t.Fatalf("Abort txn-abort: %v", err)
	}
	if err := p.Abort(ctx, "txn-abort"); err != nil {
		t.Fatalf("idempotent Abort txn-abort: %v", err)
	}
	if p.LockedKeyCount() != 0 {
		t.Fatalf("expected 0 locks after abort, got %d", p.LockedKeyCount())
	}

	// 9. AbortStalePrepared expires old locks while keeping fresh ones.
	if _, err := p.Prepare(ctx, "txn-stale", 7, []Shard2PCWrite{{
		Collection: "app.accounts",
		DocumentID: []byte("a1"),
		Document:   []byte(`{"_id":"a1","bal":1}`),
		Op:         Shard2PCWritePut,
	}}); err != nil {
		t.Fatalf("Prepare txn-stale: %v", err)
	}
	advanceClock(30 * time.Second)
	if _, err := p.Prepare(ctx, "txn-fresh", 7, []Shard2PCWrite{{
		Collection: "app.accounts",
		DocumentID: []byte("a2"),
		Document:   []byte(`{"_id":"a2","bal":2}`),
		Op:         Shard2PCWriteInsert,
	}}); err != nil {
		t.Fatalf("Prepare txn-fresh: %v", err)
	}
	expired := p.AbortStalePrepared(20 * time.Second)
	if len(expired) != 1 || expired[0] != "txn-stale" {
		t.Fatalf("AbortStalePrepared = %v, want [txn-stale]", expired)
	}
	if p.PreparedCount() != 1 || p.LockedKeyCount() != 1 {
		t.Fatalf("expected only txn-fresh remaining, got prepared=%d locks=%d", p.PreparedCount(), p.LockedKeyCount())
	}
	if err := p.Abort(ctx, "txn-fresh"); err != nil {
		t.Fatalf("cleanup Abort txn-fresh: %v", err)
	}
}

type flakyTestReaperDriver struct {
	participants map[string]*Shard2PCParticipant
	failOnceKey  sync.Map // "commit:<txn>:<group>" or "abort:<txn>:<group>" -> *atomic.Int32
}

func (d *flakyTestReaperDriver) CommitShard(ctx context.Context, txnID, groupID string, commitToken uint64) error {
	if v, ok := d.failOnceKey.Load("commit:" + txnID + ":" + groupID); ok {
		ctr := v.(*atomic.Int32)
		if ctr.Add(-1) >= 0 {
			return errors.New("transient shard outage")
		}
	}
	p, ok := d.participants[groupID]
	if !ok {
		return errors.New("unknown group " + groupID)
	}
	return p.Commit(ctx, txnID, commitToken)
}

func (d *flakyTestReaperDriver) AbortShard(ctx context.Context, txnID, groupID string) error {
	if v, ok := d.failOnceKey.Load("abort:" + txnID + ":" + groupID); ok {
		ctr := v.(*atomic.Int32)
		if ctr.Add(-1) >= 0 {
			return errors.New("transient shard outage")
		}
	}
	p, ok := d.participants[groupID]
	if !ok {
		return errors.New("unknown group " + groupID)
	}
	return p.Abort(ctx, txnID)
}

func TestTwoPCRecoveryReaper_CrashReloadConvergenceAndCleanShutdown(t *testing.T) {
	ctx := context.Background()
	logPath := filepath.Join(t.TempDir(), "twopc-reaper.jsonl")

	mgrA := openTestCollectionManagerForTwoPC(t)
	mgrB := openTestCollectionManagerForTwoPC(t)
	if _, err := mgrA.CreateCollection(&collections.CollectionMeta{Name: "app.a", Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON}}); err != nil {
		t.Fatalf("CreateCollection a: %v", err)
	}
	if _, err := mgrB.CreateCollection(&collections.CollectionMeta{Name: "app.b", Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON}}); err != nil {
		t.Fatalf("CreateCollection b: %v", err)
	}

	partA := NewShard2PCParticipant(Shard2PCParticipantOptions{GroupID: "group-a", Manager: mgrA})
	partB := NewShard2PCParticipant(Shard2PCParticipantOptions{GroupID: "group-b", Manager: mgrB})

	// Prepare two transactions: one will be decided Commit, one Abort.
	rA1, err := partA.Prepare(ctx, "txn-recover-commit", 1, []Shard2PCWrite{{
		Collection: "app.a",
		DocumentID: []byte("k1"),
		Document:   []byte(`{"_id":"k1","v":42}`),
		Op:         Shard2PCWriteInsert,
	}})
	if err != nil {
		t.Fatalf("Prepare A commit: %v", err)
	}
	rB1, err := partB.Prepare(ctx, "txn-recover-commit", 1, []Shard2PCWrite{{
		Collection: "app.b",
		DocumentID: []byte("k2"),
		Document:   []byte(`{"_id":"k2","v":99}`),
		Op:         Shard2PCWriteInsert,
	}})
	if err != nil {
		t.Fatalf("Prepare B commit: %v", err)
	}

	rA2, err := partA.Prepare(ctx, "txn-recover-abort", 1, []Shard2PCWrite{{
		Collection: "app.a",
		DocumentID: []byte("k-abort"),
		Document:   []byte(`{"_id":"k-abort","v":0}`),
		Op:         Shard2PCWriteInsert,
	}})
	if err != nil {
		t.Fatalf("Prepare A abort: %v", err)
	}

	// Coordinator records decisions durably, then "crashes" before Phase-2 runs.
	store1, err := OpenTwoPCCoordinatorStore(logPath)
	if err != nil {
		t.Fatalf("OpenTwoPCCoordinatorStore: %v", err)
	}
	if err := store1.RecordDecision(ctx, "txn-recover-commit", DecisionCommit, []TwoPCParticipant{
		{GroupID: "group-a", Term: rA1.Term, PrepareLSN: rA1.PrepareLSN, CommitToken: rA1.CommitToken},
		{GroupID: "group-b", Term: rB1.Term, PrepareLSN: rB1.PrepareLSN, CommitToken: rB1.CommitToken},
	}); err != nil {
		t.Fatalf("RecordDecision commit: %v", err)
	}
	if err := store1.RecordDecision(ctx, "txn-recover-abort", DecisionAbort, []TwoPCParticipant{
		{GroupID: "group-a", Term: rA2.Term, PrepareLSN: rA2.PrepareLSN, CommitToken: rA2.CommitToken},
		{GroupID: "group-b", Term: 1},
	}); err != nil {
		t.Fatalf("RecordDecision abort: %v", err)
	}
	if err := store1.Close(); err != nil {
		t.Fatalf("Close store1: %v", err)
	}

	// Restart coordinator from durable log and start background reaper with transient failures.
	store2, err := OpenTwoPCCoordinatorStore(logPath)
	if err != nil {
		t.Fatalf("reopen store2: %v", err)
	}
	defer func() { _ = store2.Close() }()

	driver := &flakyTestReaperDriver{
		participants: map[string]*Shard2PCParticipant{
			"group-a": partA,
			"group-b": partB,
		},
	}
	var failCommitB atomic.Int32
	failCommitB.Store(2) // fail first 2 attempts on group-b
	driver.failOnceKey.Store("commit:txn-recover-commit:group-b", &failCommitB)

	var errCount atomic.Int64
	reaper, err := NewTwoPCRecoveryReaper(TwoPCRecoveryReaperOptions{
		Store:    store2,
		Driver:   driver,
		Interval: 15 * time.Millisecond,
		OnError: func(_, _ string, _ error) {
			errCount.Add(1)
		},
	})
	if err != nil {
		t.Fatalf("NewTwoPCRecoveryReaper: %v", err)
	}
	reaper.Start(ctx)
	defer func() { _ = reaper.Close() }()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(store2.PendingRecoveries()) == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if pending := store2.PendingRecoveries(); len(pending) != 0 {
		t.Fatalf("expected all pending recoveries to converge, still pending: %+v", pending)
	}
	if errCount.Load() < 2 {
		t.Fatalf("expected >= 2 transient errors observed before convergence, got %d", errCount.Load())
	}

	// Verify committed writes are visible on both shards and aborted write is not.
	colA, err := mgrA.OpenCollection("app.a")
	if err != nil {
		t.Fatalf("OpenCollection a: %v", err)
	}
	if doc, err := colA.Get([]byte("k1")); err != nil || string(doc) != `{"_id":"k1","v":42}` {
		t.Fatalf("group-a k1: doc=%q err=%v", doc, err)
	}
	if _, found, err := colA.GetInto([]byte("k-abort"), nil); err != nil || found {
		t.Fatalf("group-a k-abort should not exist, got found=%v err=%v", found, err)
	}
	colB, err := mgrB.OpenCollection("app.b")
	if err != nil {
		t.Fatalf("OpenCollection b: %v", err)
	}
	if doc, err := colB.Get([]byte("k2")); err != nil || string(doc) != `{"_id":"k2","v":99}` {
		t.Fatalf("group-b k2: doc=%q err=%v", doc, err)
	}

	if partA.LockedKeyCount() != 0 || partB.LockedKeyCount() != 0 {
		t.Fatalf("expected 0 locked keys after convergence, got A=%d B=%d", partA.LockedKeyCount(), partB.LockedKeyCount())
	}

	// Close reaper explicitly and verify idempotent Close (goleak checks zero leaked goroutines).
	if err := reaper.Close(); err != nil {
		t.Fatalf("reaper.Close: %v", err)
	}
	if err := reaper.Close(); err != nil {
		t.Fatalf("reaper.Close idempotent: %v", err)
	}
}

func TestTwoPCShardParticipant_DurablePrepareLogReloadAndResolvedOp(t *testing.T) {
	ctx := context.Background()
	mgr := openTestCollectionManagerForTwoPC(t)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.items",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("app.items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("existing"), []byte(`{"_id":"existing","v":1}`)); err != nil {
		t.Fatalf("seed Insert: %v", err)
	}

	prepLog := filepath.Join(t.TempDir(), "participant-a.jsonl")
	p1, err := OpenShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID:        "group-a",
		PrepareLogPath: prepLog,
		Manager:        mgr,
		TermFn:         func() uint64 { return 3 },
	})
	if err != nil {
		t.Fatalf("OpenShard2PCParticipant p1: %v", err)
	}

	// Prepare a Put on a brand-new key ("fresh") and a Put on an existing key ("existing").
	rcpt, err := p1.Prepare(ctx, "txn-durable-1", 3, []Shard2PCWrite{
		{
			Collection: "app.items",
			DocumentID: []byte("fresh"),
			Document:   []byte(`{"_id":"fresh","v":10}`),
			Op:         Shard2PCWritePut,
		},
		{
			Collection: "app.items",
			DocumentID: []byte("existing"),
			Document:   []byte(`{"_id":"existing","v":2}`),
			Op:         Shard2PCWritePut,
		},
	})
	if err != nil {
		t.Fatalf("Prepare p1: %v", err)
	}
	if err := p1.Close(); err != nil {
		t.Fatalf("Close p1: %v", err)
	}

	// Append a torn trailing line to verify WAL tail truncation on reopen.
	f, err := os.OpenFile(prepLog, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("OpenFile torn tail: %v", err)
	}
	_, _ = f.WriteString(`{"op":"prepare","payload":{"txn_id":"torn"`)
	_ = f.Close()

	// Reopen a brand-new Shard2PCParticipant from disk and verify locks + ResolvedOp survived!
	var observedOps []Shard2PCWriteOp
	p2, err := OpenShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID:        "group-a",
		PrepareLogPath: prepLog,
		Manager:        mgr,
		TermFn:         func() uint64 { return 3 },
		CommitFn: func(commitCtx context.Context, writes []Shard2PCWrite) error {
			for _, w := range writes {
				observedOps = append(observedOps, w.ResolvedOp)
			}
			return applyShard2PCWritesToManager(commitCtx, mgr, writes)
		},
	})
	if err != nil {
		t.Fatalf("OpenShard2PCParticipant p2: %v", err)
	}
	defer func() { _ = p2.Close() }()

	if p2.PreparedCount() != 1 || p2.LockedKeyCount() != 2 {
		t.Fatalf("reopened participant state: prepared=%d locks=%d, want 1 and 2", p2.PreparedCount(), p2.LockedKeyCount())
	}
	// Conflicting prepare on locked key must still fail after restart.
	if _, err := p2.Prepare(ctx, "txn-conflict", 3, []Shard2PCWrite{{
		Collection: "app.items",
		DocumentID: []byte("fresh"),
		Document:   []byte(`{"_id":"fresh","v":99}`),
		Op:         Shard2PCWritePut,
	}}); !errors.Is(err, collections.ErrTxnConflict) {
		t.Fatalf("expected ErrTxnConflict on reloaded lock, got %v", err)
	}

	// Commit using original CommitToken succeeds and replays exact ResolvedOp values.
	if err := p2.Commit(ctx, "txn-durable-1", rcpt.CommitToken); err != nil {
		t.Fatalf("Commit p2: %v", err)
	}
	if len(observedOps) != 2 || observedOps[0] != Shard2PCWriteInsert || observedOps[1] != Shard2PCWriteUpdate {
		t.Fatalf("unexpected persisted ResolvedOps: %v, want [Insert Update]", observedOps)
	}
	if p2.PreparedCount() != 0 || p2.LockedKeyCount() != 0 {
		t.Fatalf("expected 0 prepared/locks after commit, got %d/%d", p2.PreparedCount(), p2.LockedKeyCount())
	}

	// Reopen a third time and verify Commit remains idempotent after durable commit log entry.
	if err := p2.Close(); err != nil {
		t.Fatalf("Close p2: %v", err)
	}
	p3, err := OpenShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID:        "group-a",
		PrepareLogPath: prepLog,
		Manager:        mgr,
	})
	if err != nil {
		t.Fatalf("OpenShard2PCParticipant p3: %v", err)
	}
	defer func() { _ = p3.Close() }()
	if err := p3.Commit(ctx, "txn-durable-1", rcpt.CommitToken); err != nil {
		t.Fatalf("post-restart idempotent Commit p3: %v", err)
	}
	if err := p3.Abort(ctx, "txn-durable-1"); !errors.Is(err, ErrTwoPCAlreadyCommitted) {
		t.Fatalf("post-restart Abort of committed txn: got %v, want ErrTwoPCAlreadyCommitted", err)
	}
}
