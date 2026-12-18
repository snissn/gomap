package raftcluster

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"go.mongodb.org/mongo-driver/v2/bson"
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
			return applyShard2PCWritesToManager(commitCtx, mgr, TwoPCTxnIDFromContext(commitCtx), writes, true)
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

func TestTwoPCShardParticipant_BinaryLockKeysSurvivePrepareLogReopen(t *testing.T) {
	ctx := context.Background()
	mgr := openTestCollectionManagerForTwoPC(t)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.bin",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	prepLog := filepath.Join(t.TempDir(), "participant-bin.jsonl")
	p1, err := OpenShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID:        "group-a",
		PrepareLogPath: prepLog,
		Manager:        mgr,
	})
	if err != nil {
		t.Fatalf("OpenShard2PCParticipant p1: %v", err)
	}

	binKey1 := []byte{0xff, 0xfe, 0x00, 0x80}
	binKey2 := []byte{0xff, 0xfe, 0x00, 0x81}

	rcpt, err := p1.Prepare(ctx, "txn-bin-1", 1, []Shard2PCWrite{{
		Collection: "app.bin",
		DocumentID: binKey1,
		Document:   []byte(`{"v":1}`),
		Op:         Shard2PCWriteInsert,
	}})
	if err != nil {
		t.Fatalf("Prepare binKey1: %v", err)
	}
	if err := p1.Close(); err != nil {
		t.Fatalf("Close p1: %v", err)
	}

	// Reopen from disk: binary lock key must be reconstructed losslessly from rec.Writes.
	p2, err := OpenShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID:        "group-a",
		PrepareLogPath: prepLog,
		Manager:        mgr,
	})
	if err != nil {
		t.Fatalf("OpenShard2PCParticipant p2: %v", err)
	}
	defer func() { _ = p2.Close() }()

	// Conflicting prepare on exact same non-UTF-8 binary key MUST fail with ErrTxnConflict.
	if _, err := p2.Prepare(ctx, "txn-bin-conflict", 1, []Shard2PCWrite{{
		Collection: "app.bin",
		DocumentID: binKey1,
		Document:   []byte(`{"v":2}`),
		Op:         Shard2PCWriteInsert,
	}}); !errors.Is(err, collections.ErrTxnConflict) {
		t.Fatalf("expected ErrTxnConflict for binary key after reopen, got %v", err)
	}

	// Distinct non-UTF-8 binary key with different trailing byte MUST NOT collide (no U+FFFD aliasing).
	if _, err := p2.Prepare(ctx, "txn-bin-other", 1, []Shard2PCWrite{{
		Collection: "app.bin",
		DocumentID: binKey2,
		Document:   []byte(`{"v":3}`),
		Op:         Shard2PCWriteInsert,
	}}); err != nil {
		t.Fatalf("expected distinct binary key binKey2 to prepare cleanly, got %v", err)
	}

	// Committing txn-bin-1 releases binKey1 cleanly.
	if err := p2.Commit(ctx, "txn-bin-1", rcpt.CommitToken); err != nil {
		t.Fatalf("Commit txn-bin-1: %v", err)
	}
	if _, err := p2.Prepare(ctx, "txn-bin-after-commit", 1, []Shard2PCWrite{{
		Collection: "app.bin",
		DocumentID: binKey1,
		Document:   []byte(`{"v":4}`),
		Op:         Shard2PCWritePut,
	}}); err != nil {
		t.Fatalf("expected binKey1 to be unlocked after commit, got %v", err)
	}
	if err := p2.Abort(ctx, "txn-bin-other"); err != nil {
		t.Fatalf("cleanup abort other: %v", err)
	}
	if err := p2.Abort(ctx, "txn-bin-after-commit"); err != nil {
		t.Fatalf("cleanup abort after-commit: %v", err)
	}
}

type orphanTestDriver struct {
	participants map[string]*Shard2PCParticipant
}

func (d *orphanTestDriver) CommitShard(ctx context.Context, txnID, groupID string, commitToken uint64) error {
	return d.participants[groupID].Commit(ctx, txnID, commitToken)
}

func (d *orphanTestDriver) AbortShard(ctx context.Context, txnID, groupID string) error {
	return d.participants[groupID].Abort(ctx, txnID)
}

func (d *orphanTestDriver) ListPreparedShards() []TwoPCPreparedMeta {
	var out []TwoPCPreparedMeta
	for _, p := range d.participants {
		out = append(out, p.ListPrepared()...)
	}
	return out
}

func TestTwoPCRecoveryReaper_OrphanPreparedFencedWithDecisionAbortAndCommitNeverAborted(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	coordLog := filepath.Join(dir, "coord.jsonl")
	prepLog := filepath.Join(dir, "part-a.jsonl")

	mgr := openTestCollectionManagerForTwoPC(t)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.orphan",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	var clockMu sync.Mutex
	now := time.Date(2026, 12, 6, 15, 0, 0, 0, time.UTC)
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

	// 1. Participant prepares txn-orphan (coordinator crashes BEFORE RecordDecision)
	//    and prepares txn-decided-commit (coordinator DOES record DecisionCommit).
	p1, err := OpenShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID:        "group-a",
		PrepareLogPath: prepLog,
		Manager:        mgr,
		Now:            nowFn,
	})
	if err != nil {
		t.Fatalf("OpenShard2PCParticipant p1: %v", err)
	}
	if _, err := p1.Prepare(ctx, "txn-orphan", 1, []Shard2PCWrite{{
		Collection: "app.orphan",
		DocumentID: []byte("k-orphan"),
		Document:   []byte(`{"_id":"k-orphan","v":1}`),
		Op:         Shard2PCWriteInsert,
	}}); err != nil {
		t.Fatalf("Prepare txn-orphan: %v", err)
	}
	rcptCommit, err := p1.Prepare(ctx, "txn-decided-commit", 1, []Shard2PCWrite{{
		Collection: "app.orphan",
		DocumentID: []byte("k-commit"),
		Document:   []byte(`{"_id":"k-commit","v":2}`),
		Op:         Shard2PCWriteInsert,
	}})
	if err != nil {
		t.Fatalf("Prepare txn-decided-commit: %v", err)
	}
	if err := p1.Close(); err != nil {
		t.Fatalf("Close p1: %v", err)
	}

	store1, err := OpenTwoPCCoordinatorStore(coordLog)
	if err != nil {
		t.Fatalf("OpenTwoPCCoordinatorStore store1: %v", err)
	}
	// Only record DecisionCommit for txn-decided-commit; txn-orphan has NO decision!
	if err := store1.RecordDecision(ctx, "txn-decided-commit", DecisionCommit, []TwoPCParticipant{{
		GroupID:     "group-a",
		Term:        rcptCommit.Term,
		PrepareLSN:  rcptCommit.PrepareLSN,
		CommitToken: rcptCommit.CommitToken,
	}}); err != nil {
		t.Fatalf("RecordDecision commit: %v", err)
	}
	if err := store1.Close(); err != nil {
		t.Fatalf("Close store1: %v", err)
	}

	// Advance clock well past OrphanAbortAge (60s > 10s).
	advanceClock(60 * time.Second)

	// Reopen both coordinator store and participant from disk.
	store2, err := OpenTwoPCCoordinatorStore(coordLog)
	if err != nil {
		t.Fatalf("reopen store2: %v", err)
	}
	defer func() { _ = store2.Close() }()

	p2, err := OpenShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID:        "group-a",
		PrepareLogPath: prepLog,
		Manager:        mgr,
		Now:            nowFn,
	})
	if err != nil {
		t.Fatalf("reopen p2: %v", err)
	}
	defer func() { _ = p2.Close() }()

	driver := &orphanTestDriver{participants: map[string]*Shard2PCParticipant{"group-a": p2}}
	reaper, err := NewTwoPCRecoveryReaper(TwoPCRecoveryReaperOptions{
		Store:          store2,
		Driver:         driver,
		OrphanAbortAge: 10 * time.Second,
		Now:            nowFn,
	})
	if err != nil {
		t.Fatalf("NewTwoPCRecoveryReaper: %v", err)
	}

	resolved := reaper.RunOnce(ctx)
	if resolved != 2 {
		t.Fatalf("RunOnce resolved=%d, want 2 (1 commit + 1 fenced orphan abort)", resolved)
	}

	// Verify txn-orphan was durably fenced with DecisionAbort so any late DecisionCommit fails closed!
	recOrphan, ok := store2.LookupDecision("txn-orphan")
	if !ok || recOrphan.Decision != DecisionAbort || !recOrphan.Resolved {
		t.Fatalf("expected txn-orphan durably fenced as resolved DecisionAbort, got ok=%v rec=%+v", ok, recOrphan)
	}
	if err := store2.RecordDecision(ctx, "txn-orphan", DecisionCommit, []TwoPCParticipant{{GroupID: "group-a"}}); !errors.Is(err, ErrTwoPCConflictingDecision) {
		t.Fatalf("late DecisionCommit after orphan fence: got %v, want ErrTwoPCConflictingDecision", err)
	}

	// Verify txn-decided-commit was NEVER aborted and actually committed!
	col, err := mgr.OpenCollection("app.orphan")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if doc, found, err := col.GetInto([]byte("k-commit"), nil); err != nil || !found || string(doc) != `{"_id":"k-commit","v":2}` {
		t.Fatalf("k-commit should be committed: found=%v doc=%q err=%v", found, doc, err)
	}
	if _, found, err := col.GetInto([]byte("k-orphan"), nil); err != nil || found {
		t.Fatalf("k-orphan should NOT exist after orphan abort: found=%v err=%v", found, err)
	}
	if p2.PreparedCount() != 0 || p2.LockedKeyCount() != 0 {
		t.Fatalf("expected 0 prepared/locks after orphan recovery, got %d/%d", p2.PreparedCount(), p2.LockedKeyCount())
	}
}

func TestTwoPCShardParticipant_UniqueIndexConflictAtPrepare(t *testing.T) {
	ctx := context.Background()
	mgr := openTestCollectionManagerForTwoPC(t)

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.users",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		Indexes: []collections.IndexDefinition{{
			Name:      "idx_email_unique",
			Field:     "email",
			ValueType: collections.IndexValueString,
			Unique:    true,
		}},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("app.users")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("u1"), []byte(`{"_id":"u1","email":"alice@example.com"}`)); err != nil {
		t.Fatalf("seed u1: %v", err)
	}

	p := NewShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID: "group-a",
		Manager: mgr,
	})

	// 1. Conflict against already-committed document fails at Phase-1 Prepare.
	if _, err := p.Prepare(ctx, "txn-u-committed", 1, []Shard2PCWrite{{
		Collection: "app.users",
		DocumentID: []byte("u2"),
		Document:   []byte(`{"_id":"u2","email":"alice@example.com"}`),
		Op:         Shard2PCWriteInsert,
	}}); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("committed unique conflict: got %v, want ErrUniqueIndexConflict", err)
	}

	// 2. Updating the SAME document with its own existing unique email is allowed.
	if _, err := p.Prepare(ctx, "txn-u-self", 1, []Shard2PCWrite{{
		Collection: "app.users",
		DocumentID: []byte("u1"),
		Document:   []byte(`{"_id":"u1","email":"alice@example.com","role":"admin"}`),
		Op:         Shard2PCWriteUpdate,
	}}); err != nil {
		t.Fatalf("self-update keeping own unique email should succeed, got %v", err)
	}
	if err := p.Abort(ctx, "txn-u-self"); err != nil {
		t.Fatalf("abort txn-u-self: %v", err)
	}

	// 3. Within-batch duplicate unique value across distinct docIDs fails at Phase-1 Prepare.
	if _, err := p.Prepare(ctx, "txn-u-batch", 1, []Shard2PCWrite{
		{
			Collection: "app.users",
			DocumentID: []byte("u3"),
			Document:   []byte(`{"_id":"u3","email":"bob@example.com"}`),
			Op:         Shard2PCWriteInsert,
		},
		{
			Collection: "app.users",
			DocumentID: []byte("u4"),
			Document:   []byte(`{"_id":"u4","email":"bob@example.com"}`),
			Op:         Shard2PCWriteInsert,
		},
	}); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("within-batch unique conflict: got %v, want ErrUniqueIndexConflict", err)
	}

	// 4. Concurrent prepared transaction unique-key conflict fails at Phase-1 Prepare,
	//    and succeeds once the first transaction aborts.
	if _, err := p.Prepare(ctx, "txn-u-conc-1", 1, []Shard2PCWrite{{
		Collection: "app.users",
		DocumentID: []byte("u5"),
		Document:   []byte(`{"_id":"u5","email":"carol@example.com"}`),
		Op:         Shard2PCWriteInsert,
	}}); err != nil {
		t.Fatalf("Prepare txn-u-conc-1: %v", err)
	}
	if _, err := p.Prepare(ctx, "txn-u-conc-2", 1, []Shard2PCWrite{{
		Collection: "app.users",
		DocumentID: []byte("u6"),
		Document:   []byte(`{"_id":"u6","email":"carol@example.com"}`),
		Op:         Shard2PCWriteInsert,
	}}); !errors.Is(err, collections.ErrTxnConflict) && !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("concurrent prepared unique conflict: got %v, want ErrTxnConflict or ErrUniqueIndexConflict", err)
	}
	if err := p.Abort(ctx, "txn-u-conc-1"); err != nil {
		t.Fatalf("Abort txn-u-conc-1: %v", err)
	}
	rcpt2, err := p.Prepare(ctx, "txn-u-conc-2", 1, []Shard2PCWrite{{
		Collection: "app.users",
		DocumentID: []byte("u6"),
		Document:   []byte(`{"_id":"u6","email":"carol@example.com"}`),
		Op:         Shard2PCWriteInsert,
	}})
	if err != nil {
		t.Fatalf("Prepare txn-u-conc-2 after abort should succeed, got %v", err)
	}
	if err := p.Commit(ctx, "txn-u-conc-2", rcpt2.CommitToken); err != nil {
		t.Fatalf("Commit txn-u-conc-2: %v", err)
	}
}

func TestTwoPCShardParticipant_OrdinaryMutationBlockedByPreparedUniqueReservation(t *testing.T) {
	ctx := context.Background()
	mgr := openTestCollectionManagerForTwoPC(t)

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.accounts_u",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		Indexes: []collections.IndexDefinition{{
			Name:      "idx_email_u",
			Field:     "email",
			ValueType: collections.IndexValueString,
			Unique:    true,
		}},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	p := NewShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID: "group-a",
		Manager: mgr,
	})

	// Prepare a 2PC insert of doc A with unique email "u@x.com".
	if _, err := p.Prepare(ctx, "txn-u-res", 1, []Shard2PCWrite{{
		Collection: "app.accounts_u",
		DocumentID: []byte("docA"),
		Document:   []byte(`{"_id":"docA","email":"u@x.com"}`),
		Op:         Shard2PCWriteInsert,
	}}); err != nil {
		t.Fatalf("Prepare docA: %v", err)
	}

	// An ordinary mutation targeting a DIFFERENT _id ("docB") on the same
	// unique-indexed collection MUST be rejected while docA's unique reservation is held.
	if _, err := p.AcquireOrdinaryMutationGuard("app.accounts_u", [][]byte{[]byte("docB")}); !errors.Is(err, collections.ErrTxnConflict) {
		t.Fatalf("ordinary mutation with different _id while unique reservation held: got %v, want ErrTxnConflict", err)
	}

	// Abort txn-u-res -> unique reservation is released and ordinary guard succeeds.
	if err := p.Abort(ctx, "txn-u-res"); err != nil {
		t.Fatalf("Abort txn-u-res: %v", err)
	}
	release, err := p.AcquireOrdinaryMutationGuard("app.accounts_u", [][]byte{[]byte("docB")})
	if err != nil {
		t.Fatalf("ordinary mutation guard after abort should succeed, got %v", err)
	}

	// While an ordinary mutation is in-flight on a unique-indexed collection,
	// Prepare on that collection MUST fail with ErrTxnConflict so unique checks cannot race.
	if _, err := p.Prepare(ctx, "txn-u-race", 1, []Shard2PCWrite{{
		Collection: "app.accounts_u",
		DocumentID: []byte("docC"),
		Document:   []byte(`{"_id":"docC","email":"c@x.com"}`),
		Op:         Shard2PCWriteInsert,
	}}); !errors.Is(err, collections.ErrTxnConflict) {
		release()
		t.Fatalf("Prepare while ordinary mutation in-flight on unique-indexed col: got %v, want ErrTxnConflict", err)
	}

	// Releasing the ordinary guard allows Prepare to succeed cleanly.
	release()
	if _, err := p.Prepare(ctx, "txn-u-race", 1, []Shard2PCWrite{{
		Collection: "app.accounts_u",
		DocumentID: []byte("docC"),
		Document:   []byte(`{"_id":"docC","email":"c@x.com"}`),
		Op:         Shard2PCWriteInsert,
	}}); err != nil {
		t.Fatalf("Prepare after ordinary guard release should succeed, got %v", err)
	}
	if err := p.Abort(ctx, "txn-u-race"); err != nil {
		t.Fatalf("cleanup Abort txn-u-race: %v", err)
	}
}

func TestTwoPCShardParticipant_UniqueIndexInPlaceSwapFailsClosedAtPrepare(t *testing.T) {
	ctx := context.Background()
	mgr := openTestCollectionManagerForTwoPC(t)

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.swap",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		Indexes: []collections.IndexDefinition{{
			Name:      "idx_email_swap",
			Field:     "email",
			ValueType: collections.IndexValueString,
			Unique:    true,
		}},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("app.swap")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("A"), []byte(`{"_id":"A","email":"a@x.com"}`)); err != nil {
		t.Fatalf("seed A: %v", err)
	}
	if _, err := col.Insert([]byte("B"), []byte(`{"_id":"B","email":"b@x.com"}`)); err != nil {
		t.Fatalf("seed B: %v", err)
	}

	p := NewShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID: "group-a",
		Manager: mgr,
	})

	// 1. Direct in-place unique swap [A->b, B->a] MUST fail closed at Phase-1 Prepare
	//    because step 0 (A->b) collides with still-live B(b) under sequential Phase-2 apply.
	if _, err := p.Prepare(ctx, "txn-swap-direct", 1, []Shard2PCWrite{
		{
			Collection: "app.swap",
			DocumentID: []byte("A"),
			Document:   []byte(`{"_id":"A","email":"b@x.com"}`),
			Op:         Shard2PCWriteUpdate,
		},
		{
			Collection: "app.swap",
			DocumentID: []byte("B"),
			Document:   []byte(`{"_id":"B","email":"a@x.com"}`),
			Op:         Shard2PCWriteUpdate,
		},
	}); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("direct in-place unique swap: got %v, want ErrUniqueIndexConflict", err)
	}
	if p.PreparedCount() != 0 || p.LockedKeyCount() != 0 {
		t.Fatalf("expected 0 prepared/locks after rejected swap, got %d/%d", p.PreparedCount(), p.LockedKeyCount())
	}

	// 2. Valid sequential 3-step swap [A->tmp, B->a, A->b] succeeds in Phase-1 and commits cleanly!
	rcpt, err := p.Prepare(ctx, "txn-swap-3step", 1, []Shard2PCWrite{
		{
			Collection: "app.swap",
			DocumentID: []byte("A"),
			Document:   []byte(`{"_id":"A","email":"tmp@x.com"}`),
			Op:         Shard2PCWriteUpdate,
		},
		{
			Collection: "app.swap",
			DocumentID: []byte("B"),
			Document:   []byte(`{"_id":"B","email":"a@x.com"}`),
			Op:         Shard2PCWriteUpdate,
		},
		{
			Collection: "app.swap",
			DocumentID: []byte("A"),
			Document:   []byte(`{"_id":"A","email":"b@x.com"}`),
			Op:         Shard2PCWriteUpdate,
		},
	})
	if err != nil {
		t.Fatalf("valid 3-step sequential swap Prepare failed: %v", err)
	}
	if err := p.Commit(ctx, "txn-swap-3step", rcpt.CommitToken); err != nil {
		t.Fatalf("valid 3-step sequential swap Commit failed: %v", err)
	}
}

func TestTwoPCShardParticipant_CompoundUniqueIndexConflictAtPrepare(t *testing.T) {
	ctx := context.Background()
	mgr := openTestCollectionManagerForTwoPC(t)

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.tenants",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		Indexes: []collections.IndexDefinition{{
			Name:      "idx_tenant_email_unique",
			Field:     "tenant",
			ValueType: collections.IndexValueBSONOrderedV2,
			Unique:    true,
			Components: []collections.IndexComponent{
				{Field: "tenant", Direction: 1},
				{Field: "email", Direction: 1},
			},
		}},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("app.tenants")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("u1"), []byte(`{"_id":"u1","tenant":"t1","email":"alice@example.com"}`)); err != nil {
		t.Fatalf("seed u1: %v", err)
	}

	p := NewShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID: "group-a",
		Manager: mgr,
	})

	// 1. Different _id with same committed compound tuple (t1, alice@example.com)
	//    MUST fail with ErrUniqueIndexConflict at Phase-1 Prepare.
	if _, err := p.Prepare(ctx, "txn-cu-conflict", 1, []Shard2PCWrite{{
		Collection: "app.tenants",
		DocumentID: []byte("u2"),
		Document:   []byte(`{"_id":"u2","tenant":"t1","email":"alice@example.com"}`),
		Op:         Shard2PCWriteInsert,
	}}); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("compound unique conflict against committed doc: got %v, want ErrUniqueIndexConflict", err)
	}

	// 2. Same email under a DIFFERENT tenant (t2, alice@example.com) succeeds.
	rcpt, err := p.Prepare(ctx, "txn-cu-ok", 1, []Shard2PCWrite{{
		Collection: "app.tenants",
		DocumentID: []byte("u2"),
		Document:   []byte(`{"_id":"u2","tenant":"t2","email":"alice@example.com"}`),
		Op:         Shard2PCWriteInsert,
	}})
	if err != nil {
		t.Fatalf("distinct compound tuple should succeed, got %v", err)
	}
	if err := p.Commit(ctx, "txn-cu-ok", rcpt.CommitToken); err != nil {
		t.Fatalf("Commit distinct compound tuple: %v", err)
	}

	// 3. Updating u1 keeping its own compound tuple (t1, alice@example.com) succeeds.
	if _, err := p.Prepare(ctx, "txn-cu-self", 1, []Shard2PCWrite{{
		Collection: "app.tenants",
		DocumentID: []byte("u1"),
		Document:   []byte(`{"_id":"u1","tenant":"t1","email":"alice@example.com","role":"owner"}`),
		Op:         Shard2PCWriteUpdate,
	}}); err != nil {
		t.Fatalf("self-update keeping compound tuple should succeed, got %v", err)
	}
	if err := p.Abort(ctx, "txn-cu-self"); err != nil {
		t.Fatalf("cleanup Abort txn-cu-self: %v", err)
	}
}

func TestTwoPCShardParticipant_UniqueIndexNumericCanonicalEncoding(t *testing.T) {
	ctx := context.Background()
	mgr := openTestCollectionManagerForTwoPC(t)

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.scores",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		Indexes: []collections.IndexDefinition{{
			Name:      "idx_score_double_unique",
			Field:     "score",
			ValueType: collections.IndexValueDouble,
			Unique:    true,
		}},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	p := NewShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID: "group-a",
		Manager: mgr,
	})

	// Build two BSON docs with distinct _id: one with int64(1), one with float64(1.0).
	// Under IndexValueDouble, both encode to canonical float64(1.0) and MUST conflict!
	docInt64, err := bson.Marshal(bson.D{{Key: "_id", Value: "s1"}, {Key: "score", Value: int64(1)}})
	if err != nil {
		t.Fatalf("marshal docInt64: %v", err)
	}
	docFloat64, err := bson.Marshal(bson.D{{Key: "_id", Value: "s2"}, {Key: "score", Value: float64(1.0)}})
	if err != nil {
		t.Fatalf("marshal docFloat64: %v", err)
	}

	// 1. Within-batch conflict between int64(1) and float64(1.0).
	if _, err := p.Prepare(ctx, "txn-num-batch", 1, []Shard2PCWrite{
		{
			Collection: "app.scores",
			DocumentID: []byte("s1"),
			Document:   docInt64,
			Op:         Shard2PCWriteInsert,
		},
		{
			Collection: "app.scores",
			DocumentID: []byte("s2"),
			Document:   docFloat64,
			Op:         Shard2PCWriteInsert,
		},
	}); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("int64(1) vs float64(1.0) within batch: got %v, want ErrUniqueIndexConflict", err)
	}

	// 2. Concurrent prepared conflict between int64(1) and float64(1.0).
	rcpt, err := p.Prepare(ctx, "txn-num-1", 1, []Shard2PCWrite{{
		Collection: "app.scores",
		DocumentID: []byte("s1"),
		Document:   docInt64,
		Op:         Shard2PCWriteInsert,
	}})
	if err != nil {
		t.Fatalf("Prepare int64(1): %v", err)
	}
	if _, err := p.Prepare(ctx, "txn-num-2", 1, []Shard2PCWrite{{
		Collection: "app.scores",
		DocumentID: []byte("s2"),
		Document:   docFloat64,
		Op:         Shard2PCWriteInsert,
	}}); !errors.Is(err, collections.ErrTxnConflict) && !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("concurrent prepared int64(1) vs float64(1.0): got %v, want ErrTxnConflict or ErrUniqueIndexConflict", err)
	}

	// 3. Committed int64(1) vs new float64(1.0).
	if err := p.Commit(ctx, "txn-num-1", rcpt.CommitToken); err != nil {
		t.Fatalf("Commit txn-num-1: %v", err)
	}
	if _, err := p.Prepare(ctx, "txn-num-3", 1, []Shard2PCWrite{{
		Collection: "app.scores",
		DocumentID: []byte("s2"),
		Document:   docFloat64,
		Op:         Shard2PCWriteInsert,
	}}); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("committed int64(1) vs new float64(1.0): got %v, want ErrUniqueIndexConflict", err)
	}
}

func TestTwoPCCoordinatorStore_SyncFailureAmbiguousAndFencesConflict(t *testing.T) {
	ctx := context.Background()
	logPath := filepath.Join(t.TempDir(), "coord-sync-fail.jsonl")

	store, err := OpenTwoPCCoordinatorStore(logPath)
	if err != nil {
		t.Fatalf("OpenTwoPCCoordinatorStore: %v", err)
	}

	// Inject a Sync() failure after the decision bytes have been written to the file.
	var syncShouldFail atomic.Bool
	syncShouldFail.Store(true)
	store.syncFn = func(f *os.File) error {
		if syncShouldFail.Load() {
			return errors.New("injected fsync EIO")
		}
		return f.Sync()
	}

	parts := []TwoPCParticipant{{GroupID: "group-a", Term: 1, PrepareLSN: 1, CommitToken: 1}}
	if err := store.RecordDecision(ctx, "txn-sync-fail", DecisionCommit, parts); !errors.Is(err, collections.ErrCommitAmbiguous) {
		t.Fatalf("RecordDecision on Sync failure: got %v, want ErrCommitAmbiguous", err)
	}
	if rec, ok := store.LookupDecision("txn-sync-fail"); !ok || !rec.SyncPending {
		t.Fatalf("expected SyncPending=true after sync failure, got ok=%v rec=%+v", ok, rec)
	}

	// (a) Same-decision retry while Sync() still fails MUST keep returning ErrCommitAmbiguous!
	if err := store.RecordDecision(ctx, "txn-sync-fail", DecisionCommit, parts); !errors.Is(err, collections.ErrCommitAmbiguous) {
		t.Fatalf("same-decision retry while Sync still failing: got %v, want ErrCommitAmbiguous", err)
	}

	// Conflicting DecisionAbort is fenced even while SyncPending=true.
	if err := store.RecordDecision(ctx, "txn-sync-fail", DecisionAbort, parts); !errors.Is(err, ErrTwoPCConflictingDecision) {
		t.Fatalf("conflicting DecisionAbort while SyncPending: got %v, want ErrTwoPCConflictingDecision", err)
	}

	// (b) Reaper MUST NOT drive Phase-2 CommitShard while Sync() is still failing!
	mgr := openTestCollectionManagerForTwoPC(t)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.syncguard",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	pA := NewShard2PCParticipant(Shard2PCParticipantOptions{GroupID: "group-a", Manager: mgr})
	rcpt, err := pA.Prepare(ctx, "txn-sync-fail", 1, []Shard2PCWrite{{
		Collection: "app.syncguard",
		DocumentID: []byte("d1"),
		Document:   []byte(`{"_id":"d1","v":1}`),
		Op:         Shard2PCWriteInsert,
	}})
	if err != nil {
		t.Fatalf("Prepare on group-a: %v", err)
	}
	if rcpt.CommitToken != 1 {
		t.Fatalf("unexpected commit token %d", rcpt.CommitToken)
	}

	driver := &orphanTestDriver{participants: map[string]*Shard2PCParticipant{"group-a": pA}}
	reaper, err := NewTwoPCRecoveryReaper(TwoPCRecoveryReaperOptions{
		Store:  store,
		Driver: driver,
	})
	if err != nil {
		t.Fatalf("NewTwoPCRecoveryReaper: %v", err)
	}

	if resolved := reaper.RunOnce(ctx); resolved != 0 {
		t.Fatalf("RunOnce while Sync failing resolved=%d, want 0", resolved)
	}
	if pA.PreparedCount() != 1 {
		t.Fatalf("participant should remain prepared (Phase 2 NOT driven) while Sync failing, got PreparedCount=%d", pA.PreparedCount())
	}

	// (c) Once Sync() heals, reaper calls EnsureSynced, clears SyncPending, and drives Phase-2 commit cleanly!
	syncShouldFail.Store(false)
	if resolved := reaper.RunOnce(ctx); resolved != 1 {
		t.Fatalf("RunOnce after Sync healed resolved=%d, want 1", resolved)
	}
	if pA.PreparedCount() != 0 {
		t.Fatalf("participant should be committed and unlocked after Sync healed, got PreparedCount=%d", pA.PreparedCount())
	}
	if rec, ok := store.LookupDecision("txn-sync-fail"); !ok || rec.SyncPending || !rec.Resolved {
		t.Fatalf("expected SyncPending=false and Resolved=true after recovery, got ok=%v rec=%+v", ok, rec)
	}
	// Same-decision retry after sync healed returns nil.
	if err := store.RecordDecision(ctx, "txn-sync-fail", DecisionCommit, parts); err != nil {
		t.Fatalf("same-decision retry after Sync healed: %v", err)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("Close store: %v", err)
	}

	// Reopening the store recovers the resolved DecisionCommit cleanly.
	reopened, err := OpenTwoPCCoordinatorStore(logPath)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	rec, ok := reopened.LookupDecision("txn-sync-fail")
	if !ok || rec.Decision != DecisionCommit || !rec.Resolved || rec.SyncPending {
		t.Fatalf("expected reopened resolved DecisionCommit with SyncPending=false, got ok=%v rec=%+v", ok, rec)
	}
}

func TestTwoPCRecoveryReaper_ReconcilesLatePrepareAfterResolvedAbort(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	coordLog := filepath.Join(dir, "coord-late-abort.jsonl")

	mgr := openTestCollectionManagerForTwoPC(t)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.lateabort",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	now := time.Date(2026, 12, 7, 1, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	pA := NewShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID: "group-a",
		Manager: mgr,
		Now:     nowFn,
	})
	pB := NewShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID: "group-b",
		Manager: mgr,
		Now:     nowFn,
	})

	store, err := OpenTwoPCCoordinatorStore(coordLog)
	if err != nil {
		t.Fatalf("OpenTwoPCCoordinatorStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	// Coordinator records & resolves a DecisionAbort covering only group-a (before group-b's
	// delayed Prepare RPC arrives over the network).
	if err := store.RecordDecision(ctx, "txn-late-prep", DecisionAbort, []TwoPCParticipant{
		{GroupID: "group-a", Term: 1, PrepareLSN: 1, CommitToken: 1},
	}); err != nil {
		t.Fatalf("RecordDecision: %v", err)
	}
	if err := store.MarkResolved(ctx, "txn-late-prep"); err != nil {
		t.Fatalf("MarkResolved: %v", err)
	}

	// Delayed Prepare arrives on group-b after the abort decision was already marked resolved.
	if _, err := pB.Prepare(ctx, "txn-late-prep", 1, []Shard2PCWrite{{
		Collection: "app.lateabort",
		DocumentID: []byte("doc-b"),
		Document:   []byte(`{"_id":"doc-b","v":1}`),
		Op:         Shard2PCWriteInsert,
	}}); err != nil {
		t.Fatalf("delayed Prepare on group-b: %v", err)
	}
	if pB.PreparedCount() != 1 || pB.LockedKeyCount() != 1 {
		t.Fatalf("expected 1 prepared/lock on group-b before reaper, got %d/%d", pB.PreparedCount(), pB.LockedKeyCount())
	}

	// Use a very large OrphanAbortAge so recovery MUST come from the existing DecisionAbort
	// rather than orphan timeout!
	driver := &orphanTestDriver{participants: map[string]*Shard2PCParticipant{
		"group-a": pA,
		"group-b": pB,
	}}
	reaper, err := NewTwoPCRecoveryReaper(TwoPCRecoveryReaperOptions{
		Store:          store,
		Driver:         driver,
		OrphanAbortAge: 24 * time.Hour,
		Now:            nowFn,
	})
	if err != nil {
		t.Fatalf("NewTwoPCRecoveryReaper: %v", err)
	}

	resolved := reaper.RunOnce(ctx)
	if resolved != 1 {
		t.Fatalf("RunOnce resolved=%d, want 1 (late prepare aborted)", resolved)
	}
	if pB.PreparedCount() != 0 || pB.LockedKeyCount() != 0 {
		t.Fatalf("expected group-b late prepare aborted and unlocked, got %d/%d", pB.PreparedCount(), pB.LockedKeyCount())
	}
}

func TestTwoPCShardParticipant_UniqueIndexMultikeyArrayExpansion(t *testing.T) {
	ctx := context.Background()
	mgr := openTestCollectionManagerForTwoPC(t)

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.tags",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		Indexes: []collections.IndexDefinition{{
			Name:      "idx_tags_unique",
			Field:     "tags",
			ValueType: collections.IndexValueBSONOrderedV2,
			Unique:    true,
			MultiKey:  true,
		}},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	p := NewShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID: "group-a",
		Manager: mgr,
	})

	doc1, err := bson.Marshal(bson.D{{Key: "_id", Value: "t1"}, {Key: "tags", Value: bson.A{"shared", "a"}}})
	if err != nil {
		t.Fatalf("marshal doc1: %v", err)
	}
	doc2, err := bson.Marshal(bson.D{{Key: "_id", Value: "t2"}, {Key: "tags", Value: bson.A{"shared", "b"}}})
	if err != nil {
		t.Fatalf("marshal doc2: %v", err)
	}

	// 1. Within-batch multikey collision on "shared".
	if _, err := p.Prepare(ctx, "txn-mk-batch", 1, []Shard2PCWrite{
		{Collection: "app.tags", DocumentID: []byte("t1"), Document: doc1, Op: Shard2PCWriteInsert},
		{Collection: "app.tags", DocumentID: []byte("t2"), Document: doc2, Op: Shard2PCWriteInsert},
	}); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("within-batch multikey collision: got %v, want ErrUniqueIndexConflict", err)
	}

	// 2. Concurrent prepared multikey collision on "shared".
	rcpt, err := p.Prepare(ctx, "txn-mk-1", 1, []Shard2PCWrite{
		{Collection: "app.tags", DocumentID: []byte("t1"), Document: doc1, Op: Shard2PCWriteInsert},
	})
	if err != nil {
		t.Fatalf("Prepare txn-mk-1: %v", err)
	}
	if _, err := p.Prepare(ctx, "txn-mk-2", 1, []Shard2PCWrite{
		{Collection: "app.tags", DocumentID: []byte("t2"), Document: doc2, Op: Shard2PCWriteInsert},
	}); !errors.Is(err, collections.ErrTxnConflict) && !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("concurrent prepared multikey collision: got %v, want ErrTxnConflict or ErrUniqueIndexConflict", err)
	}

	// 3. Committed multikey collision on "shared".
	if err := p.Commit(ctx, "txn-mk-1", rcpt.CommitToken); err != nil {
		t.Fatalf("Commit txn-mk-1: %v", err)
	}
	if _, err := p.Prepare(ctx, "txn-mk-3", 1, []Shard2PCWrite{
		{Collection: "app.tags", DocumentID: []byte("t2"), Document: doc2, Op: Shard2PCWriteInsert},
	}); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("committed multikey collision: got %v, want ErrUniqueIndexConflict", err)
	}
}

func TestTwoPCShardParticipant_TypedUniqueIndexSkipsNullEvenWhenNonSparse(t *testing.T) {
	ctx := context.Background()
	mgr := openTestCollectionManagerForTwoPC(t)

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.typednull",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		Indexes: []collections.IndexDefinition{{
			Name:      "idx_email_string_unique",
			Field:     "email",
			ValueType: collections.IndexValueString,
			Unique:    true,
			Sparse:    false,
		}},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	p := NewShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID: "group-a",
		Manager: mgr,
	})

	doc1, err := bson.Marshal(bson.D{{Key: "_id", Value: "u1"}, {Key: "email", Value: nil}})
	if err != nil {
		t.Fatalf("marshal doc1: %v", err)
	}
	doc2, err := bson.Marshal(bson.D{{Key: "_id", Value: "u2"}, {Key: "email", Value: nil}})
	if err != nil {
		t.Fatalf("marshal doc2: %v", err)
	}

	// Both docs have email: null on a non-sparse typed IndexValueString unique index.
	// Typed indexes skip null/missing even when Sparse==false, so both Prepare & Commit must succeed!
	// Both within-batch and across sequential commits must allow multiple null emails.
	rcpt1, err := p.Prepare(ctx, "txn-null-1", 1, []Shard2PCWrite{
		{Collection: "app.typednull", DocumentID: []byte("u1"), Document: doc1, Op: Shard2PCWriteInsert},
	})
	if err != nil {
		t.Fatalf("Prepare doc1 (null email): %v", err)
	}
	if err := p.Commit(ctx, "txn-null-1", rcpt1.CommitToken); err != nil {
		t.Fatalf("Commit txn-null-1: %v", err)
	}
	doc3, err := bson.Marshal(bson.D{{Key: "_id", Value: "u3"}, {Key: "email", Value: nil}})
	if err != nil {
		t.Fatalf("marshal doc3: %v", err)
	}
	rcpt2, err := p.Prepare(ctx, "txn-null-2", 1, []Shard2PCWrite{
		{Collection: "app.typednull", DocumentID: []byte("u2"), Document: doc2, Op: Shard2PCWriteInsert},
		{Collection: "app.typednull", DocumentID: []byte("u3"), Document: doc3, Op: Shard2PCWriteInsert},
	})
	if err != nil {
		t.Fatalf("Prepare doc2+doc3 (null email batch + against committed null): %v", err)
	}
	if err := p.Commit(ctx, "txn-null-2", rcpt2.CommitToken); err != nil {
		t.Fatalf("Commit txn-null-2: %v", err)
	}
}

func TestTwoPCShardParticipant_UniqueIndexObjectIDValues(t *testing.T) {
	ctx := context.Background()
	mgr := openTestCollectionManagerForTwoPC(t)

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.oids",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		Indexes: []collections.IndexDefinition{{
			Name:      "idx_ref_id_unique",
			Field:     "ref_id",
			ValueType: collections.IndexValueBSONOrderedV2,
			Unique:    true,
		}},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	p := NewShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID: "group-a",
		Manager: mgr,
	})

	oidShared := bson.NewObjectID()
	oidOther := bson.NewObjectID()
	doc1, err := bson.Marshal(bson.D{{Key: "_id", Value: "o1"}, {Key: "ref_id", Value: oidShared}})
	if err != nil {
		t.Fatalf("marshal doc1: %v", err)
	}
	doc2, err := bson.Marshal(bson.D{{Key: "_id", Value: "o2"}, {Key: "ref_id", Value: oidShared}})
	if err != nil {
		t.Fatalf("marshal doc2: %v", err)
	}
	doc3, err := bson.Marshal(bson.D{{Key: "_id", Value: "o3"}, {Key: "ref_id", Value: oidOther}})
	if err != nil {
		t.Fatalf("marshal doc3: %v", err)
	}

	// 1. Within-batch duplicate ObjectID must fail at Prepare with ErrUniqueIndexConflict.
	if _, err := p.Prepare(ctx, "txn-oid-batch", 1, []Shard2PCWrite{
		{Collection: "app.oids", DocumentID: []byte("o1"), Document: doc1, Op: Shard2PCWriteInsert},
		{Collection: "app.oids", DocumentID: []byte("o2"), Document: doc2, Op: Shard2PCWriteInsert},
	}); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("within-batch duplicate ObjectID: got %v, want ErrUniqueIndexConflict", err)
	}

	// 2. Commit doc1, then verify duplicate ObjectID against committed doc fails at Prepare.
	rcpt, err := p.Prepare(ctx, "txn-oid-1", 1, []Shard2PCWrite{
		{Collection: "app.oids", DocumentID: []byte("o1"), Document: doc1, Op: Shard2PCWriteInsert},
	})
	if err != nil {
		t.Fatalf("Prepare txn-oid-1: %v", err)
	}
	if err := p.Commit(ctx, "txn-oid-1", rcpt.CommitToken); err != nil {
		t.Fatalf("Commit txn-oid-1: %v", err)
	}
	if _, err := p.Prepare(ctx, "txn-oid-2", 1, []Shard2PCWrite{
		{Collection: "app.oids", DocumentID: []byte("o2"), Document: doc2, Op: Shard2PCWriteInsert},
	}); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("committed duplicate ObjectID: got %v, want ErrUniqueIndexConflict", err)
	}

	// 3. Distinct ObjectID succeeds at Prepare & Commit.
	rcpt3, err := p.Prepare(ctx, "txn-oid-3", 1, []Shard2PCWrite{
		{Collection: "app.oids", DocumentID: []byte("o3"), Document: doc3, Op: Shard2PCWriteInsert},
	})
	if err != nil {
		t.Fatalf("Prepare distinct ObjectID: %v", err)
	}
	if err := p.Commit(ctx, "txn-oid-3", rcpt3.CommitToken); err != nil {
		t.Fatalf("Commit distinct ObjectID: %v", err)
	}
}

func TestTwoPCShardParticipant_UniqueIndexIntermediateArrayDottedPath(t *testing.T) {
	ctx := context.Background()
	mgr := openTestCollectionManagerForTwoPC(t)

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.items",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		Indexes: []collections.IndexDefinition{{
			Name:      "idx_items_v_unique",
			Field:     "items.v",
			ValueType: collections.IndexValueBSONOrderedV2,
			Unique:    true,
			Sparse:    true,
			MultiKey:  true,
		}},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	p := NewShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID: "group-a",
		Manager: mgr,
	})

	doc1, err := bson.Marshal(bson.D{
		{Key: "_id", Value: "i1"},
		{Key: "items", Value: bson.A{bson.D{{Key: "v", Value: "shared"}}, bson.D{{Key: "v", Value: "a"}}}},
	})
	if err != nil {
		t.Fatalf("marshal doc1: %v", err)
	}
	doc2, err := bson.Marshal(bson.D{
		{Key: "_id", Value: "i2"},
		{Key: "items", Value: bson.A{bson.D{{Key: "v", Value: "shared"}}, bson.D{{Key: "v", Value: "b"}}}},
	})
	if err != nil {
		t.Fatalf("marshal doc2: %v", err)
	}

	// 1. Within-batch intermediate-array dotted path collision fails at Prepare.
	if _, err := p.Prepare(ctx, "txn-arr-batch", 1, []Shard2PCWrite{
		{Collection: "app.items", DocumentID: []byte("i1"), Document: doc1, Op: Shard2PCWriteInsert},
		{Collection: "app.items", DocumentID: []byte("i2"), Document: doc2, Op: Shard2PCWriteInsert},
	}); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("within-batch items.v collision: got %v, want ErrUniqueIndexConflict", err)
	}

	// 2. Committed intermediate-array dotted path collision fails at Prepare.
	rcpt, err := p.Prepare(ctx, "txn-arr-1", 1, []Shard2PCWrite{
		{Collection: "app.items", DocumentID: []byte("i1"), Document: doc1, Op: Shard2PCWriteInsert},
	})
	if err != nil {
		t.Fatalf("Prepare txn-arr-1: %v", err)
	}
	if err := p.Commit(ctx, "txn-arr-1", rcpt.CommitToken); err != nil {
		t.Fatalf("Commit txn-arr-1: %v", err)
	}
	if _, err := p.Prepare(ctx, "txn-arr-2", 1, []Shard2PCWrite{
		{Collection: "app.items", DocumentID: []byte("i2"), Document: doc2, Op: Shard2PCWriteInsert},
	}); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("committed items.v collision: got %v, want ErrUniqueIndexConflict", err)
	}
}

func TestTwoPCShardParticipant_PartialUniqueIndexAllowsNonMatchingDuplicates(t *testing.T) {
	ctx := context.Background()
	mgr := openTestCollectionManagerForTwoPC(t)

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.partial",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		Indexes: []collections.IndexDefinition{{
			Name:      "idx_email_active_unique",
			Field:     "email",
			ValueType: collections.IndexValueBSONOrderedV2,
			Unique:    true,
			PartialFilter: &collections.IndexPartialFilter{
				Conditions: []collections.IndexPartialCondition{
					{Field: "active", Op: collections.IndexPartialOpEq, Value: true},
				},
			},
		}},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	p := NewShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID: "group-a",
		Manager: mgr,
	})

	inactive1, err := bson.Marshal(bson.D{{Key: "_id", Value: "p1"}, {Key: "email", Value: "dup@example.com"}, {Key: "active", Value: false}})
	if err != nil {
		t.Fatalf("marshal inactive1: %v", err)
	}
	inactive2, err := bson.Marshal(bson.D{{Key: "_id", Value: "p2"}, {Key: "email", Value: "dup@example.com"}, {Key: "active", Value: false}})
	if err != nil {
		t.Fatalf("marshal inactive2: %v", err)
	}
	active1, err := bson.Marshal(bson.D{{Key: "_id", Value: "p3"}, {Key: "email", Value: "dup@example.com"}, {Key: "active", Value: true}})
	if err != nil {
		t.Fatalf("marshal active1: %v", err)
	}
	active2, err := bson.Marshal(bson.D{{Key: "_id", Value: "p4"}, {Key: "email", Value: "dup@example.com"}, {Key: "active", Value: true}})
	if err != nil {
		t.Fatalf("marshal active2: %v", err)
	}

	// 1. Two inactive docs with the same email MUST succeed at Prepare AND Commit!
	rcptInactive, err := p.Prepare(ctx, "txn-part-inactive", 1, []Shard2PCWrite{
		{Collection: "app.partial", DocumentID: []byte("p1"), Document: inactive1, Op: Shard2PCWriteInsert},
		{Collection: "app.partial", DocumentID: []byte("p2"), Document: inactive2, Op: Shard2PCWriteInsert},
	})
	if err != nil {
		t.Fatalf("Prepare two inactive docs with same email: %v", err)
	}
	if err := p.Commit(ctx, "txn-part-inactive", rcptInactive.CommitToken); err != nil {
		t.Fatalf("Commit two inactive docs: %v", err)
	}

	// 2. First active doc with the same email succeeds; second active doc with same email fails at Prepare!
	rcptActive1, err := p.Prepare(ctx, "txn-part-active-1", 1, []Shard2PCWrite{
		{Collection: "app.partial", DocumentID: []byte("p3"), Document: active1, Op: Shard2PCWriteInsert},
	})
	if err != nil {
		t.Fatalf("Prepare first active doc: %v", err)
	}
	if err := p.Commit(ctx, "txn-part-active-1", rcptActive1.CommitToken); err != nil {
		t.Fatalf("Commit first active doc: %v", err)
	}
	if _, err := p.Prepare(ctx, "txn-part-active-2", 1, []Shard2PCWrite{
		{Collection: "app.partial", DocumentID: []byte("p4"), Document: active2, Op: Shard2PCWriteInsert},
	}); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("second active doc with same email: got %v, want ErrUniqueIndexConflict", err)
	}
}

func TestTwoPCShardParticipant_NativeCOWUniqueIndexValidateAtPrepare(t *testing.T) {
	ctx := context.Background()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.MaxWALBytes = -1
	opts.ValueLog.Generational.Policy = treedb.ValueLogGenerationOff

	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open(cow_btree): %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	t.Cleanup(func() {
		_ = mgr.Close()
		_ = owner.Close()
	})

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.native_uniq",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		Indexes: []collections.IndexDefinition{{
			Name:      "idx_email_unique",
			Field:     "email",
			ValueType: collections.IndexValueBSONOrderedV2,
			Unique:    true,
		}},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	doc1, err := bson.Marshal(bson.D{{Key: "_id", Value: "n1"}, {Key: "email", Value: "alice@example.com"}})
	if err != nil {
		t.Fatalf("marshal doc1: %v", err)
	}
	doc2Dup, err := bson.Marshal(bson.D{{Key: "_id", Value: "n2"}, {Key: "email", Value: "alice@example.com"}})
	if err != nil {
		t.Fatalf("marshal doc2Dup: %v", err)
	}
	doc3OK, err := bson.Marshal(bson.D{{Key: "_id", Value: "n3"}, {Key: "email", Value: "bob@example.com"}})
	if err != nil {
		t.Fatalf("marshal doc3OK: %v", err)
	}

	p := NewShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID: "group-native",
		Manager: mgr,
	})

	// 1. Within-batch duplicate in native/COW mode must fail at Prepare.
	if _, err := p.Prepare(ctx, "txn-native-batch", 1, []Shard2PCWrite{
		{Collection: "app.native_uniq", DocumentID: []byte("n1"), Document: doc1, Op: Shard2PCWriteInsert},
		{Collection: "app.native_uniq", DocumentID: []byte("n2"), Document: doc2Dup, Op: Shard2PCWriteInsert},
	}); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("native/COW within-batch unique conflict: got %v, want ErrUniqueIndexConflict", err)
	}

	// 2. Commit doc1, then verify both direct tx.Validate(ctx) and Shard2PCParticipant.Prepare
	//    reject doc2Dup with ErrUniqueIndexConflict and zero side effects.
	rcpt1, err := p.Prepare(ctx, "txn-native-1", 1, []Shard2PCWrite{
		{Collection: "app.native_uniq", DocumentID: []byte("n1"), Document: doc1, Op: Shard2PCWriteInsert},
	})
	if err != nil {
		t.Fatalf("Prepare doc1: %v", err)
	}
	if err := p.Commit(ctx, "txn-native-1", rcpt1.CommitToken); err != nil {
		t.Fatalf("Commit doc1: %v", err)
	}

	tx, err := mgr.BeginTransaction(collections.TransactionOptions{})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if _, err := tx.Insert("app.native_uniq", []byte("n2"), doc2Dup); err != nil {
		_ = tx.Abort()
		t.Fatalf("tx.Insert doc2Dup: %v", err)
	}
	if err := tx.Validate(ctx); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		_ = tx.Abort()
		t.Fatalf("native/COW tx.Validate(ctx) duplicate unique value: got %v, want ErrUniqueIndexConflict", err)
	}
	if err := tx.Abort(); err != nil {
		t.Fatalf("tx.Abort: %v", err)
	}

	if _, err := p.Prepare(ctx, "txn-native-dup", 1, []Shard2PCWrite{
		{Collection: "app.native_uniq", DocumentID: []byte("n2"), Document: doc2Dup, Op: Shard2PCWriteInsert},
	}); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("native/COW committed unique conflict at Prepare: got %v, want ErrUniqueIndexConflict", err)
	}

	// 3. Distinct email succeeds at Prepare & Commit, and doc2Dup was never persisted.
	rcpt3, err := p.Prepare(ctx, "txn-native-3", 1, []Shard2PCWrite{
		{Collection: "app.native_uniq", DocumentID: []byte("n3"), Document: doc3OK, Op: Shard2PCWriteInsert},
	})
	if err != nil {
		t.Fatalf("Prepare doc3OK: %v", err)
	}
	if err := p.Commit(ctx, "txn-native-3", rcpt3.CommitToken); err != nil {
		t.Fatalf("Commit doc3OK: %v", err)
	}
	col, err := mgr.OpenCollection("app.native_uniq")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, found, err := col.GetInto([]byte("n2"), nil); err != nil || found {
		t.Fatalf("doc2Dup must not exist after rejected Validate/Prepare: found=%v err=%v", found, err)
	}
}

func TestTwoPCLogs_DirectoryOpenFailureIsFatal(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing")
	if err := syncDirDefault(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing directory: got %v, want ErrNotExist", err)
	}
}

func TestTwoPCLogs_SyncParentDirectoryOnCreation(t *testing.T) {
	var (
		mu         sync.Mutex
		syncedDirs []string
	)
	origSyncDir := twoPCSyncDirFn
	twoPCSyncDirFn = func(dir string) error {
		mu.Lock()
		syncedDirs = append(syncedDirs, filepath.Clean(dir))
		mu.Unlock()
		return origSyncDir(dir)
	}
	t.Cleanup(func() { twoPCSyncDirFn = origSyncDir })

	base := t.TempDir()
	coordDir := filepath.Join(base, "nested", "coord")
	coordPath := filepath.Join(coordDir, "decisions.jsonl")
	store, err := OpenTwoPCCoordinatorStore(coordPath)
	if err != nil {
		t.Fatalf("OpenTwoPCCoordinatorStore: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close store: %v", err)
	}

	partDir := filepath.Join(base, "nested", "part")
	partPath := filepath.Join(partDir, "prepare.jsonl")
	part, err := OpenShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID:        "group-a",
		PrepareLogPath: partPath,
	})
	if err != nil {
		t.Fatalf("OpenShard2PCParticipant: %v", err)
	}
	if err := part.Close(); err != nil {
		t.Fatalf("Close participant: %v", err)
	}

	mu.Lock()
	got := append([]string(nil), syncedDirs...)
	mu.Unlock()

	contains := func(target string) bool {
		target = filepath.Clean(target)
		for _, d := range got {
			if d == target {
				return true
			}
		}
		return false
	}
	if !contains(coordDir) {
		t.Fatalf("expected coordinator parent dir %q to be synced, got %v", coordDir, got)
	}
	if !contains(filepath.Join(base, "nested")) {
		t.Fatalf("expected newly created ancestor dir %q to be synced, got %v", filepath.Join(base, "nested"), got)
	}
	if !contains(partDir) {
		t.Fatalf("expected participant parent dir %q to be synced, got %v", partDir, got)
	}
}

func TestTwoPCCoordinatorStore_PartialWriteRollsBackWithoutSyncPendingAndReopensCleanly(t *testing.T) {
	ctx := context.Background()
	logPath := filepath.Join(t.TempDir(), "coord-partial-write.jsonl")

	store, err := OpenTwoPCCoordinatorStore(logPath)
	if err != nil {
		t.Fatalf("OpenTwoPCCoordinatorStore: %v", err)
	}

	// 1. Inject a partial write (half a line + ENOSPC) on the first write.
	var injectPartial atomic.Bool
	injectPartial.Store(true)
	store.writeFn = func(f *os.File, b []byte) (int, error) {
		if injectPartial.CompareAndSwap(true, false) {
			half := len(b) / 2
			if half == 0 {
				half = 1
			}
			n, _ := f.Write(b[:half])
			return n, syscall.ENOSPC
		}
		return f.Write(b)
	}

	parts := []TwoPCParticipant{{GroupID: "group-a", Term: 1, PrepareLSN: 1, CommitToken: 1}}
	if err := store.RecordDecision(ctx, "txn-partial", DecisionCommit, parts); err == nil {
		t.Fatal("expected partial write RecordDecision to fail")
	} else if errors.Is(err, collections.ErrCommitAmbiguous) {
		t.Fatalf("rolled-back partial write should not be ErrCommitAmbiguous: %v", err)
	}

	// Partial write must NOT be retained in memory or marked SyncPending.
	if rec, ok := store.LookupDecision("txn-partial"); ok {
		t.Fatalf("rolled-back partial write must not appear in LookupDecision, got %+v", rec)
	}

	// 2. Subsequent clean append MUST succeed without mid-file corruption.
	if err := store.RecordDecision(ctx, "txn-clean", DecisionCommit, parts); err != nil {
		t.Fatalf("clean RecordDecision after rolled-back partial write: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close store: %v", err)
	}

	// 3. Reopening the log MUST succeed cleanly with txn-clean present and txn-partial absent.
	reopened, err := OpenTwoPCCoordinatorStore(logPath)
	if err != nil {
		t.Fatalf("reopen store after rolled-back partial write: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	if _, ok := reopened.LookupDecision("txn-partial"); ok {
		t.Fatal("txn-partial must not exist after reopen")
	}
	if rec, ok := reopened.LookupDecision("txn-clean"); !ok || rec.Decision != DecisionCommit {
		t.Fatalf("expected txn-clean DecisionCommit after reopen, got ok=%v rec=%+v", ok, rec)
	}

	// 4. If rollback itself fails (partial write + failing syncFn), store MUST fence itself.
	reopened.writeFn = func(f *os.File, b []byte) (int, error) {
		n, _ := f.Write(b[:len(b)/2])
		return n, syscall.ENOSPC
	}
	reopened.syncFn = func(*os.File) error {
		return syscall.EIO
	}
	if err := reopened.RecordDecision(ctx, "txn-fence", DecisionCommit, parts); !errors.Is(err, collections.ErrCommitAmbiguous) {
		t.Fatalf("partial write with failed rollback: got %v, want ErrCommitAmbiguous", err)
	}
	reopened.writeFn = nil
	reopened.syncFn = nil
	if err := reopened.RecordDecision(ctx, "txn-after-fence", DecisionCommit, parts); err == nil {
		t.Fatal("expected fenced store to reject subsequent RecordDecision")
	}
}

func TestTwoPCShardParticipant_DefaultManagerCommitReplaySafeAfterLogFailureAndReopen(t *testing.T) {
	ctx := context.Background()
	prepLog := filepath.Join(t.TempDir(), "part-replay-safe.jsonl")
	mgr := openTestCollectionManagerForTwoPC(t)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.replay",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	p1, err := OpenShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID:        "group-a",
		PrepareLogPath: prepLog,
		Manager:        mgr,
	})
	if err != nil {
		t.Fatalf("OpenShard2PCParticipant p1: %v", err)
	}

	rcpt, err := p1.Prepare(ctx, "txn-replay-1", 1, []Shard2PCWrite{{
		Collection: "app.replay",
		DocumentID: []byte("k1"),
		Document:   []byte(`{"_id":"k1","v":42}`),
		Op:         Shard2PCWriteInsert,
	}})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}

	// Inject a prepare-log write failure on Commit AFTER applyShard2PCWritesToManager
	// has already committed the Insert + applied marker atomically to mgr!
	p1.writeFn = func(f *os.File, b []byte) (int, error) {
		return 0, syscall.ENOSPC
	}
	if err := p1.Commit(ctx, "txn-replay-1", rcpt.CommitToken); err == nil {
		t.Fatal("expected Commit to fail when prepare-log append fails")
	}
	if err := p1.Close(); err != nil {
		t.Fatalf("Close p1: %v", err)
	}

	// Reopen a fresh participant from disk: txn-replay-1 is still in-doubt in the
	// prepare log, while the Insert was already applied to mgr.
	p2, err := OpenShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID:        "group-a",
		PrepareLogPath: prepLog,
		Manager:        mgr,
	})
	if err != nil {
		t.Fatalf("OpenShard2PCParticipant p2: %v", err)
	}
	defer func() { _ = p2.Close() }()

	if p2.PreparedCount() != 1 || p2.LockedKeyCount() != 1 {
		t.Fatalf("expected 1 prepared/lock on reopen, got %d/%d", p2.PreparedCount(), p2.LockedKeyCount())
	}

	// Retrying Commit MUST succeed idempotently (NO ErrDocumentExists!) and release all locks!
	if err := p2.Commit(ctx, "txn-replay-1", rcpt.CommitToken); err != nil {
		t.Fatalf("Commit retry after reopen: %v", err)
	}
	if p2.PreparedCount() != 0 || p2.LockedKeyCount() != 0 {
		t.Fatalf("expected 0 prepared/locks after replay-safe commit, got %d/%d", p2.PreparedCount(), p2.LockedKeyCount())
	}

	col, err := mgr.OpenCollection("app.replay")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	doc, found, err := col.GetInto([]byte("k1"), nil)
	if err != nil || !found || string(doc) != `{"_id":"k1","v":42}` {
		t.Fatalf("unexpected doc after replay-safe commit: found=%v doc=%q err=%v", found, doc, err)
	}
}

func TestTwoPCShardParticipant_FencesAfterPartialWriteRollbackFailure(t *testing.T) {
	ctx := context.Background()
	prepLog := filepath.Join(t.TempDir(), "part-fence.jsonl")
	mgr := openTestCollectionManagerForTwoPC(t)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.fence",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	p, err := OpenShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID:        "group-a",
		PrepareLogPath: prepLog,
		Manager:        mgr,
	})
	if err != nil {
		t.Fatalf("OpenShard2PCParticipant: %v", err)
	}
	defer func() { _ = p.Close() }()

	// Inject both a partial write AND a failing sync so rollback fails and fences p.
	p.writeFn = func(f *os.File, b []byte) (int, error) {
		n, _ := f.Write(b[:len(b)/2])
		return n, syscall.ENOSPC
	}
	p.syncFn = func(*os.File) error {
		return syscall.EIO
	}
	if _, err := p.Prepare(ctx, "txn-fence-1", 1, []Shard2PCWrite{{
		Collection: "app.fence",
		DocumentID: []byte("k1"),
		Document:   []byte(`{"_id":"k1","v":1}`),
		Op:         Shard2PCWriteInsert,
	}}); !errors.Is(err, collections.ErrCommitAmbiguous) {
		t.Fatalf("Prepare with partial write + failed rollback: got %v, want ErrCommitAmbiguous", err)
	}

	// Restore healthy write/sync hooks and verify participant stays fenced on subsequent Prepare/Commit/Abort!
	p.writeFn = nil
	p.syncFn = nil
	if _, err := p.Prepare(ctx, "txn-after-fence", 1, []Shard2PCWrite{{
		Collection: "app.fence",
		DocumentID: []byte("k2"),
		Document:   []byte(`{"_id":"k2","v":2}`),
		Op:         Shard2PCWriteInsert,
	}}); err == nil {
		t.Fatal("expected fenced participant to reject subsequent Prepare")
	}
	if err := p.Commit(ctx, "txn-after-fence", 1); err == nil {
		t.Fatal("expected fenced participant to reject subsequent Commit")
	}
	if err := p.Abort(ctx, "txn-after-fence"); err == nil {
		t.Fatal("expected fenced participant to reject subsequent Abort")
	}
}

func TestTwoPCShardParticipant_SyncFailureRetainsPrepareAndReopenCleansLocks(t *testing.T) {
	ctx := context.Background()
	prepLog := filepath.Join(t.TempDir(), "part-sync-ambig.jsonl")
	mgr := openTestCollectionManagerForTwoPC(t)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.syncprep",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	p1, err := OpenShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID:        "group-a",
		PrepareLogPath: prepLog,
		Manager:        mgr,
	})
	if err != nil {
		t.Fatalf("OpenShard2PCParticipant p1: %v", err)
	}

	var syncFail atomic.Bool
	syncFail.Store(true)
	p1.syncFn = func(f *os.File) error {
		if syncFail.Load() {
			return syscall.EIO
		}
		return f.Sync()
	}

	write := []Shard2PCWrite{{
		Collection: "app.syncprep",
		DocumentID: []byte("k1"),
		Document:   []byte(`{"_id":"k1","v":1}`),
		Op:         Shard2PCWriteInsert,
	}}
	// 1. Initial Prepare writes full line, then Sync fails -> ErrCommitAmbiguous,
	//    state & locks retained with syncPending=true.
	if _, err := p1.Prepare(ctx, "txn-sync-prep", 1, write); !errors.Is(err, collections.ErrCommitAmbiguous) {
		t.Fatalf("Prepare with failing sync: got %v, want ErrCommitAmbiguous", err)
	}
	if p1.PreparedCount() != 1 || p1.LockedKeyCount() != 1 {
		t.Fatalf("expected 1 prepared/lock retained after sync failure, got %d/%d", p1.PreparedCount(), p1.LockedKeyCount())
	}

	// 2. Retry while Sync still fails -> re-syncs without appending a duplicate line and still fails!
	if _, err := p1.Prepare(ctx, "txn-sync-prep", 1, write); !errors.Is(err, collections.ErrCommitAmbiguous) {
		t.Fatalf("Prepare retry while sync still failing: got %v, want ErrCommitAmbiguous", err)
	}

	// 3. Heal sync -> retry succeeds and returns the receipt cleanly.
	syncFail.Store(false)
	rcpt, err := p1.Prepare(ctx, "txn-sync-prep", 1, write)
	if err != nil {
		t.Fatalf("Prepare retry after sync healed: %v", err)
	}
	if err := p1.Close(); err != nil {
		t.Fatalf("Close p1: %v", err)
	}

	// 4. Reopen from disk, commit, and verify zero locks & ordinary mutations unblocked.
	p2, err := OpenShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID:        "group-a",
		PrepareLogPath: prepLog,
		Manager:        mgr,
	})
	if err != nil {
		t.Fatalf("OpenShard2PCParticipant p2: %v", err)
	}
	defer func() { _ = p2.Close() }()

	if err := p2.Commit(ctx, "txn-sync-prep", rcpt.CommitToken); err != nil {
		t.Fatalf("Commit on reopened participant: %v", err)
	}
	if p2.PreparedCount() != 0 || p2.LockedKeyCount() != 0 {
		t.Fatalf("expected 0 prepared/locks after commit, got %d/%d", p2.PreparedCount(), p2.LockedKeyCount())
	}
	release, err := p2.AcquireOrdinaryMutationGuard("app.syncprep", nil)
	if err != nil {
		t.Fatalf("AcquireOrdinaryMutationGuard should not be blocked after commit: %v", err)
	}
	release()
}

func TestTwoPCShardParticipant_NonUniqueTypedIndexTypeMismatchFailsAtPrepare(t *testing.T) {
	ctx := context.Background()
	mgr := openTestCollectionManagerForTwoPC(t)

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.typed_nonuniq",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		Indexes: []collections.IndexDefinition{{
			Name:      "idx_age_int64",
			Field:     "age",
			ValueType: collections.IndexValueInt64,
			Unique:    false,
		}},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	p := NewShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID: "group-a",
		Manager: mgr,
	})

	badDoc, err := bson.Marshal(bson.D{{Key: "_id", Value: "u1"}, {Key: "age", Value: "not-an-int64"}})
	if err != nil {
		t.Fatalf("marshal badDoc: %v", err)
	}
	goodDoc, err := bson.Marshal(bson.D{{Key: "_id", Value: "u2"}, {Key: "age", Value: int64(42)}})
	if err != nil {
		t.Fatalf("marshal goodDoc: %v", err)
	}

	// String value on a non-unique IndexValueInt64 index MUST fail closed at Phase-1 Prepare!
	if _, err := p.Prepare(ctx, "txn-type-bad", 1, []Shard2PCWrite{{
		Collection: "app.typed_nonuniq",
		DocumentID: []byte("u1"),
		Document:   badDoc,
		Op:         Shard2PCWriteInsert,
	}}); err == nil {
		t.Fatal("expected Prepare to fail on string value for non-unique IndexValueInt64 index")
	}
	if p.PreparedCount() != 0 || p.LockedKeyCount() != 0 {
		t.Fatalf("failed Prepare must leave 0 prepared/locks, got %d/%d", p.PreparedCount(), p.LockedKeyCount())
	}

	// Valid int64 value MUST succeed at Prepare & Commit, and non-unique collection
	// must NOT block concurrent Prepare on another key!
	rcpt1, err := p.Prepare(ctx, "txn-type-good-1", 1, []Shard2PCWrite{{
		Collection: "app.typed_nonuniq",
		DocumentID: []byte("u2"),
		Document:   goodDoc,
		Op:         Shard2PCWriteInsert,
	}})
	if err != nil {
		t.Fatalf("Prepare goodDoc: %v", err)
	}
	goodDoc2, _ := bson.Marshal(bson.D{{Key: "_id", Value: "u3"}, {Key: "age", Value: int64(42)}})
	rcpt2, err := p.Prepare(ctx, "txn-type-good-2", 1, []Shard2PCWrite{{
		Collection: "app.typed_nonuniq",
		DocumentID: []byte("u3"),
		Document:   goodDoc2,
		Op:         Shard2PCWriteInsert,
	}})
	if err != nil {
		t.Fatalf("concurrent Prepare on non-unique collection should not be blocked by uniqueColLocks: %v", err)
	}
	if err := p.Commit(ctx, "txn-type-good-1", rcpt1.CommitToken); err != nil {
		t.Fatalf("Commit txn-type-good-1: %v", err)
	}
	if err := p.Commit(ctx, "txn-type-good-2", rcpt2.CommitToken); err != nil {
		t.Fatalf("Commit txn-type-good-2: %v", err)
	}
}

func TestTwoPCShardParticipant_DefaultManagerDurableSyncBeforePrepareLogCommit(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbDir := filepath.Join(dir, "db")
	prepLog := filepath.Join(dir, "part-durable-mgr.jsonl")

	openRelaxedManager := func() (*backenddb.DB, *collections.CollectionManager) {
		database, err := backenddb.Open(backenddb.Options{
			Dir:                    dbDir,
			Durability:             backenddb.DurabilityWALOffRelaxed,
			DisableBackgroundPrune: true,
		})
		if err != nil {
			t.Fatalf("backenddb.Open(DurabilityWALOffRelaxed): %v", err)
		}
		return database, collections.NewCollectionManager(database)
	}

	owner1, mgr1 := openRelaxedManager()
	if _, err := mgr1.CreateCollection(&collections.CollectionMeta{
		Name:    "app.durable_mgr",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		_ = mgr1.Close()
		_ = owner1.Close()
		t.Fatalf("CreateCollection: %v", err)
	}

	p1, err := OpenShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID:        "group-a",
		PrepareLogPath: prepLog,
		Manager:        mgr1,
	})
	if err != nil {
		_ = mgr1.Close()
		_ = owner1.Close()
		t.Fatalf("OpenShard2PCParticipant p1: %v", err)
	}

	rcpt, err := p1.Prepare(ctx, "txn-durable-mgr-1", 1, []Shard2PCWrite{{
		Collection: "app.durable_mgr",
		DocumentID: []byte("d1"),
		Document:   []byte(`{"_id":"d1","v":99}`),
		Op:         Shard2PCWriteInsert,
	}})
	if err != nil {
		_ = p1.Close()
		_ = mgr1.Close()
		_ = owner1.Close()
		t.Fatalf("Prepare: %v", err)
	}
	if err := p1.Commit(ctx, "txn-durable-mgr-1", rcpt.CommitToken); err != nil {
		_ = p1.Close()
		_ = mgr1.Close()
		_ = owner1.Close()
		t.Fatalf("Commit: %v", err)
	}

	// Close participant, manager, and relaxed-durability DB, then reopen all of them.
	if err := p1.Close(); err != nil {
		t.Fatalf("Close p1: %v", err)
	}
	if err := mgr1.Close(); err != nil {
		t.Fatalf("Close mgr1: %v", err)
	}
	if err := owner1.Close(); err != nil {
		t.Fatalf("Close owner1: %v", err)
	}

	owner2, mgr2 := openRelaxedManager()
	defer func() {
		_ = mgr2.Close()
		_ = owner2.Close()
	}()

	p2, err := OpenShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID:        "group-a",
		PrepareLogPath: prepLog,
		Manager:        mgr2,
	})
	if err != nil {
		t.Fatalf("OpenShard2PCParticipant p2: %v", err)
	}
	defer func() { _ = p2.Close() }()

	if p2.PreparedCount() != 0 || p2.LockedKeyCount() != 0 {
		t.Fatalf("expected 0 prepared/locks after reopen, got %d/%d", p2.PreparedCount(), p2.LockedKeyCount())
	}
	if err := p2.Commit(ctx, "txn-durable-mgr-1", rcpt.CommitToken); err != nil {
		t.Fatalf("idempotent Commit after reopen: %v", err)
	}

	col, err := mgr2.OpenCollection("app.durable_mgr")
	if err != nil {
		t.Fatalf("OpenCollection app.durable_mgr after reopen: %v", err)
	}
	doc, found, err := col.GetInto([]byte("d1"), nil)
	if err != nil || !found || string(doc) != `{"_id":"d1","v":99}` {
		t.Fatalf("committed doc did not survive reopen: found=%v doc=%q err=%v", found, doc, err)
	}

	markerCol, err := mgr2.OpenCollection(twoPCAppliedMarkerCollection)
	if err != nil {
		t.Fatalf("OpenCollection %s after reopen: %v", twoPCAppliedMarkerCollection, err)
	}
	if _, found, err := markerCol.GetInto([]byte("txn-durable-mgr-1"), nil); err != nil || !found {
		t.Fatalf("applied marker did not survive reopen: found=%v err=%v", found, err)
	}
}

func TestTwoPCLogs_SyncReplayedLogOnReopenAndFailClosed(t *testing.T) {
	ctx := context.Background()
	logPath := filepath.Join(t.TempDir(), "coord-reopen-sync.jsonl")

	store, err := OpenTwoPCCoordinatorStore(logPath)
	if err != nil {
		t.Fatalf("OpenTwoPCCoordinatorStore: %v", err)
	}
	// Simulate a decision written to OS page cache whose Sync() failed.
	store.syncFn = func(*os.File) error { return syscall.EIO }
	parts := []TwoPCParticipant{{GroupID: "group-a", Term: 1, PrepareLSN: 1, CommitToken: 1}}
	if err := store.RecordDecision(ctx, "txn-reopen-sync", DecisionCommit, parts); !errors.Is(err, collections.ErrCommitAmbiguous) {
		t.Fatalf("RecordDecision with failing sync: got %v, want ErrCommitAmbiguous", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close store: %v", err)
	}

	// Reopening MUST invoke file Sync() and fail closed if Sync() fails!
	origSyncFile := twoPCSyncFileFn
	t.Cleanup(func() { twoPCSyncFileFn = origSyncFile })

	var syncCalls atomic.Int32
	var failReopenSync atomic.Bool
	failReopenSync.Store(true)
	twoPCSyncFileFn = func(f *os.File) error {
		syncCalls.Add(1)
		if failReopenSync.Load() {
			return syscall.EIO
		}
		return origSyncFile(f)
	}

	if _, err := OpenTwoPCCoordinatorStore(logPath); err == nil {
		t.Fatal("expected OpenTwoPCCoordinatorStore to fail closed when reopen Sync() fails")
	}
	if syncCalls.Load() < 1 {
		t.Fatalf("expected reopen to invoke file Sync(), got %d calls", syncCalls.Load())
	}

	// Once Sync() succeeds, reopening succeeds and exposes the now-durable decision.
	failReopenSync.Store(false)
	reopened, err := OpenTwoPCCoordinatorStore(logPath)
	if err != nil {
		t.Fatalf("OpenTwoPCCoordinatorStore after sync healed: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	if rec, ok := reopened.LookupDecision("txn-reopen-sync"); !ok || rec.Decision != DecisionCommit || rec.SyncPending {
		t.Fatalf("expected durable DecisionCommit after reopen sync, got ok=%v rec=%+v", ok, rec)
	}
}

func TestTwoPCLogs_RetryDirSyncAfterFailedInitialOpen(t *testing.T) {
	origSyncDir := twoPCSyncDirFn
	t.Cleanup(func() { twoPCSyncDirFn = origSyncDir })

	var (
		mu         sync.Mutex
		syncedDirs []string
		failSync   atomic.Bool
	)
	failSync.Store(true)
	twoPCSyncDirFn = func(dir string) error {
		if failSync.Load() {
			return syscall.EIO
		}
		mu.Lock()
		syncedDirs = append(syncedDirs, filepath.Clean(dir))
		mu.Unlock()
		return origSyncDir(dir)
	}

	base := t.TempDir()
	nestedParent := filepath.Join(base, "nested")
	leafDir := filepath.Join(nestedParent, "retry")
	logPath := filepath.Join(leafDir, "decisions.jsonl")

	// 1. Initial open creates nested dirs + file, then fails directory sync with EIO.
	if _, err := OpenTwoPCCoordinatorStore(logPath); err == nil {
		t.Fatal("expected initial OpenTwoPCCoordinatorStore to fail when dir sync returns EIO")
	}

	// 2. Retry while EIO persists MUST still fail (even though file & dirs now exist!).
	if _, err := OpenTwoPCCoordinatorStore(logPath); err == nil {
		t.Fatal("expected retry OpenTwoPCCoordinatorStore to fail while dir sync still returns EIO")
	}

	// 3. Heal dir sync and retry: MUST sync leafDir, nestedParent, and base, then succeed!
	failSync.Store(false)
	store, err := OpenTwoPCCoordinatorStore(logPath)
	if err != nil {
		t.Fatalf("OpenTwoPCCoordinatorStore after dir sync healed: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close store: %v", err)
	}

	mu.Lock()
	got := append([]string(nil), syncedDirs...)
	mu.Unlock()

	contains := func(target string) bool {
		target = filepath.Clean(target)
		for _, d := range got {
			if d == target {
				return true
			}
		}
		return false
	}
	for _, want := range []string{leafDir, nestedParent, base} {
		if !contains(want) {
			t.Fatalf("expected dir %q to be synced on retry after failed initial open, got %v", want, got)
		}
	}
}

func TestTwoPCLogs_RetryRelativePathCurrentDirSyncAfterFailedInitialOpen(t *testing.T) {
	t.Chdir(t.TempDir())

	origSyncDir := twoPCSyncDirFn
	t.Cleanup(func() { twoPCSyncDirFn = origSyncDir })

	var (
		mu         sync.Mutex
		syncedDirs []string
		failSync   atomic.Bool
	)
	failSync.Store(true)
	twoPCSyncDirFn = func(dir string) error {
		if failSync.Load() {
			return syscall.EIO
		}
		mu.Lock()
		syncedDirs = append(syncedDirs, filepath.Clean(dir))
		mu.Unlock()
		return origSyncDir(dir)
	}

	relPath := filepath.Join("newdir", "sub", "decisions.jsonl")
	if _, err := OpenTwoPCCoordinatorStore(relPath); err == nil {
		t.Fatal("expected initial relative-path OpenTwoPCCoordinatorStore to fail on dir sync EIO")
	}

	failSync.Store(false)
	store, err := OpenTwoPCCoordinatorStore(relPath)
	if err != nil {
		t.Fatalf("OpenTwoPCCoordinatorStore retry after dir sync healed: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close store: %v", err)
	}

	mu.Lock()
	got := append([]string(nil), syncedDirs...)
	mu.Unlock()

	contains := func(target string) bool {
		target = filepath.Clean(target)
		for _, d := range got {
			if d == target {
				return true
			}
		}
		return false
	}
	for _, want := range []string{filepath.Join("newdir", "sub"), "newdir", "."} {
		if !contains(want) {
			t.Fatalf("expected relative dir %q to be synced on retry, got %v", want, got)
		}
	}

}

func TestTwoPCCoordinatorAndParticipantAndReaperStats(t *testing.T) {
	// 1. Nil receiver safety.
	var nilStore *TwoPCCoordinatorStore
	if got := nilStore.Stats(); got != (TwoPCCoordinatorStats{}) {
		t.Fatalf("nil store Stats()=%+v, want zero", got)
	}
	var nilPart *Shard2PCParticipant
	if got := nilPart.Stats(); got != (Shard2PCParticipantStats{}) {
		t.Fatalf("nil participant Stats()=%+v, want zero", got)
	}
	var nilReaper *TwoPCRecoveryReaper
	if got := nilReaper.Stats(); got != (TwoPCRecoveryReaperStats{}) {
		t.Fatalf("nil reaper Stats()=%+v, want zero", got)
	}

	ctx := context.Background()

	// 2. TwoPCCoordinatorStore.Stats() across commit, abort, resolved, syncPending, and fenced.
	storePath := filepath.Join(t.TempDir(), "stats-coord.jsonl")
	store, err := OpenTwoPCCoordinatorStore(storePath)
	if err != nil {
		t.Fatalf("OpenTwoPCCoordinatorStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	if err := store.RecordDecision(ctx, "txn-commit-1", DecisionCommit, []TwoPCParticipant{{GroupID: "g1", CommitToken: 1}}); err != nil {
		t.Fatalf("RecordDecision commit-1: %v", err)
	}
	if err := store.RecordDecision(ctx, "txn-abort-1", DecisionAbort, []TwoPCParticipant{{GroupID: "g1"}}); err != nil {
		t.Fatalf("RecordDecision abort-1: %v", err)
	}
	if err := store.MarkResolved(ctx, "txn-commit-1"); err != nil {
		t.Fatalf("MarkResolved commit-1: %v", err)
	}

	// Inject a sync failure to exercise SyncPendingCount.
	store.mu.Lock()
	store.syncFn = func(*os.File) error { return errors.New("injected sync failure") }
	store.mu.Unlock()
	if err := store.RecordDecision(ctx, "txn-commit-sync-pending", DecisionCommit, []TwoPCParticipant{{GroupID: "g1", CommitToken: 2}}); err == nil {
		t.Fatal("expected sync failure on txn-commit-sync-pending")
	}

	st := store.Stats()
	if st.DecisionsRecorded != 3 || st.CommitDecisions != 2 || st.AbortDecisions != 1 ||
		st.ResolvedDecisions != 1 || st.PendingRecoveries != 2 ||
		st.PendingCommits != 1 || st.PendingAborts != 1 ||
		st.SyncPendingCount != 1 || st.Fenced || st.FencedError != "" {
		t.Fatalf("unexpected coordinator stats before fencing: %+v", st)
	}

	// Clear sync failure and ensure EnsureSynced clears SyncPendingCount.
	store.mu.Lock()
	store.syncFn = nil
	store.mu.Unlock()
	if err := store.EnsureSynced(ctx, "txn-commit-sync-pending"); err != nil {
		t.Fatalf("EnsureSynced: %v", err)
	}
	if st := store.Stats(); st.SyncPendingCount != 0 {
		t.Fatalf("expected SyncPendingCount=0 after EnsureSynced, got %+v", st)
	}

	// Exercise fenced state.
	store.mu.Lock()
	store.fencedErr = errors.New("coordinator fenced test")
	store.mu.Unlock()
	if st := store.Stats(); !st.Fenced || st.FencedError != "coordinator fenced test" {
		t.Fatalf("expected fenced coordinator stats, got %+v", st)
	}

	// 3. Shard2PCParticipant.Stats() across prepare, commit, abort, stale abort, and fenced.
	nowVal := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	var nowMu sync.Mutex
	nowFn := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return nowVal
	}
	advanceNow := func(d time.Duration) {
		nowMu.Lock()
		nowVal = nowVal.Add(d)
		nowMu.Unlock()
	}

	part := NewShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID: "shard-stats",
		CommitFn: func(context.Context, []Shard2PCWrite) error {
			return nil
		},
		Now: nowFn,
	})

	rec1, err := part.Prepare(ctx, "p-commit", 0, []Shard2PCWrite{
		{Collection: "db.c", DocumentID: []byte("k1"), Op: Shard2PCWritePut, Document: []byte(`{"_id":"k1"}`)},
		{Collection: "db.c", DocumentID: []byte("k2"), Op: Shard2PCWritePut, Document: []byte(`{"_id":"k2"}`)},
	})
	if err != nil {
		t.Fatalf("Prepare p-commit: %v", err)
	}
	pst := part.Stats()
	if pst.GroupID != "shard-stats" || pst.PreparedCount != 1 || pst.LockedKeyCount != 2 ||
		pst.CommittedCount != 0 || pst.AbortedCount != 0 || pst.StaleAbortedTotal != 0 || pst.Fenced {
		t.Fatalf("unexpected participant stats after prepare: %+v", pst)
	}

	if err := part.Commit(ctx, "p-commit", rec1.CommitToken); err != nil {
		t.Fatalf("Commit p-commit: %v", err)
	}
	if _, err := part.Prepare(ctx, "p-abort", 0, []Shard2PCWrite{
		{Collection: "db.c", DocumentID: []byte("k3"), Op: Shard2PCWritePut, Document: []byte(`{"_id":"k3"}`)},
	}); err != nil {
		t.Fatalf("Prepare p-abort: %v", err)
	}
	if err := part.Abort(ctx, "p-abort"); err != nil {
		t.Fatalf("Abort p-abort: %v", err)
	}
	if _, err := part.Prepare(ctx, "p-stale", 0, []Shard2PCWrite{
		{Collection: "db.c", DocumentID: []byte("k4"), Op: Shard2PCWritePut, Document: []byte(`{"_id":"k4"}`)},
	}); err != nil {
		t.Fatalf("Prepare p-stale: %v", err)
	}
	advanceNow(2 * time.Minute)
	if aborted := part.AbortStalePrepared(time.Minute); len(aborted) != 1 || aborted[0] != "p-stale" {
		t.Fatalf("AbortStalePrepared=%v, want [p-stale]", aborted)
	}

	pst = part.Stats()
	if pst.PreparedCount != 0 || pst.LockedKeyCount != 0 ||
		pst.CommittedCount != 1 || pst.AbortedCount != 2 ||
		pst.StaleAbortedTotal != 1 || pst.Fenced {
		t.Fatalf("unexpected participant stats after commit/abort/stale: %+v", pst)
	}

	part.mu.Lock()
	part.fencedErr = errors.New("participant fenced test")
	part.mu.Unlock()
	if pst := part.Stats(); !pst.Fenced || pst.FencedError != "participant fenced test" {
		t.Fatalf("expected fenced participant stats, got %+v", pst)
	}

	// 4. TwoPCRecoveryReaper.Stats() across error, pending resolve, orphan abort, Start/Close, and -race polling.
	reaperStore, err := OpenTwoPCCoordinatorStore(filepath.Join(t.TempDir(), "reaper-stats.jsonl"))
	if err != nil {
		t.Fatalf("OpenTwoPCCoordinatorStore reaper: %v", err)
	}
	defer func() { _ = reaperStore.Close() }()

	reaperPart := NewShard2PCParticipant(Shard2PCParticipantOptions{
		GroupID:  "g1",
		CommitFn: func(context.Context, []Shard2PCWrite) error { return nil },
		Now:      nowFn,
	})

	// Prepare one txn with a durable commit decision and one orphan txn without any decision.
	cRec, err := reaperPart.Prepare(ctx, "reap-commit", 0, []Shard2PCWrite{
		{Collection: "db.c", DocumentID: []byte("rk1"), Op: Shard2PCWritePut, Document: []byte(`{"_id":"rk1"}`)},
	})
	if err != nil {
		t.Fatalf("Prepare reap-commit: %v", err)
	}
	if err := reaperStore.RecordDecision(ctx, "reap-commit", DecisionCommit, []TwoPCParticipant{
		{GroupID: "g1", CommitToken: cRec.CommitToken},
	}); err != nil {
		t.Fatalf("RecordDecision reap-commit: %v", err)
	}
	if _, err := reaperPart.Prepare(ctx, "reap-orphan", 0, []Shard2PCWrite{
		{Collection: "db.c", DocumentID: []byte("rk2"), Op: Shard2PCWritePut, Document: []byte(`{"_id":"rk2"}`)},
	}); err != nil {
		t.Fatalf("Prepare reap-orphan: %v", err)
	}

	var failCommit atomic.Bool
	failCommit.Store(true)
	driver := &testTwoPCStatsDriver{
		part:       reaperPart,
		failCommit: &failCommit,
	}

	reaper, err := NewTwoPCRecoveryReaper(TwoPCRecoveryReaperOptions{
		Store:          reaperStore,
		Driver:         driver,
		PreparedLister: driver,
		Interval:       10 * time.Millisecond,
		OrphanAbortAge: 30 * time.Second,
		Now:            nowFn,
	})
	if err != nil {
		t.Fatalf("NewTwoPCRecoveryReaper: %v", err)
	}

	// Sweep 1: commit fails transiently, orphan not old enough yet.
	if n := reaper.RunOnce(ctx); n != 0 {
		t.Fatalf("RunOnce sweep 1 resolved=%d, want 0", n)
	}
	rst := reaper.Stats()
	if rst.Running || rst.SweepsTotal != 1 || rst.ResolvedTotal != 0 ||
		rst.OrphanAbortedTotal != 0 || rst.ErrorsTotal != 1 ||
		rst.LastSweepUnixNano == 0 || rst.LastError == "" {
		t.Fatalf("unexpected reaper stats after failing sweep: %+v", rst)
	}

	// Sweep 2: heal commit failure and advance clock past OrphanAbortAge,
	// while transiently failing AbortShard so orphan resolution must retry.
	var failAbort atomic.Bool
	failAbort.Store(true)
	driver.failAbort = &failAbort
	failCommit.Store(false)
	advanceNow(time.Minute)
	if n := reaper.RunOnce(ctx); n != 1 {
		t.Fatalf("RunOnce sweep 2 resolved=%d, want 1", n)
	}
	rst = reaper.Stats()
	if rst.SweepsTotal != 2 || rst.ResolvedTotal != 1 ||
		rst.OrphanAbortedTotal != 0 || rst.ErrorsTotal != 2 {
		t.Fatalf("unexpected reaper stats after orphan retry failure: %+v", rst)
	}

	// Sweep 3: heal AbortShard; the previously classified orphan resolves via step 1
	// and must still increment OrphanAbortedTotal.
	failAbort.Store(false)
	if n := reaper.RunOnce(ctx); n != 1 {
		t.Fatalf("RunOnce sweep 3 resolved=%d, want 1", n)
	}
	rst = reaper.Stats()
	if rst.SweepsTotal != 3 || rst.ResolvedTotal != 2 ||
		rst.OrphanAbortedTotal != 1 || rst.ErrorsTotal != 2 ||
		rst.LastSweepDurationNanos < 0 {
		t.Fatalf("unexpected reaper stats after orphan retry recovery: %+v", rst)
	}

	// Start background reaper and poll Stats() concurrently under -race, then Close().
	reaper.Start(ctx)
	var wg sync.WaitGroup
	stopPoll := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopPoll:
				return
			default:
				_ = reaper.Stats()
				_ = reaperStore.Stats()
				_ = reaperPart.Stats()
			}
		}
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if st := reaper.Stats(); st.Running && st.SweepsTotal >= 4 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if st := reaper.Stats(); !st.Running || st.SweepsTotal < 4 {
		close(stopPoll)
		wg.Wait()
		_ = reaper.Close()
		t.Fatalf("expected running reaper with SweepsTotal>=4, got %+v", st)
	}

	if err := reaper.Close(); err != nil {
		close(stopPoll)
		wg.Wait()
		t.Fatalf("reaper.Close: %v", err)
	}
	close(stopPoll)
	wg.Wait()

	if st := reaper.Stats(); st.Running {
		t.Fatalf("expected Running=false after Close, got %+v", st)
	}
}

type testTwoPCStatsDriver struct {
	part       *Shard2PCParticipant
	failCommit *atomic.Bool
	failAbort  *atomic.Bool
}

func (d *testTwoPCStatsDriver) CommitShard(ctx context.Context, txnID, _ string, commitToken uint64) error {
	if d.failCommit != nil && d.failCommit.Load() {
		return errors.New("injected commit error")
	}
	return d.part.Commit(ctx, txnID, commitToken)
}

func (d *testTwoPCStatsDriver) AbortShard(ctx context.Context, txnID, _ string) error {
	if d.failAbort != nil && d.failAbort.Load() {
		return errors.New("injected abort error")
	}
	return d.part.Abort(ctx, txnID)
}

func (d *testTwoPCStatsDriver) ListPreparedShards() []TwoPCPreparedMeta {
	return d.part.ListPrepared()
}
