package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func mustCreateAndOpenCollection(t testing.TB, mgr *CollectionManager, name string) *Collection {
	t.Helper()
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: name}); err != nil {
		t.Fatalf("CreateCollection %q: %v", name, err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		t.Fatalf("OpenCollection %q: %v", name, err)
	}
	return col
}

func openChangeStreamTestManager(t *testing.T, dir string) (*backenddb.DB, *CollectionManager) {
	t.Helper()
	database, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityWALOnRelaxed,
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(database)
	return database, mgr
}

func nextChangeEventWithTimeout(t *testing.T, cs *ChangeStream, timeout time.Duration) ChangeEvent {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	ev, err := cs.Next(ctx)
	if err != nil {
		t.Fatalf("ChangeStream.Next failed: %v", err)
	}
	return ev
}

func TestChangeStream_TokenEncodingRoundTrip(t *testing.T) {
	tok := ChangeResumeToken{LSN: 0x0102030405060708, OpIndex: 42}
	hexStr := tok.EncodeHex()
	parsed, err := ParseChangeResumeTokenHex(hexStr)
	if err != nil {
		t.Fatalf("ParseChangeResumeTokenHex: %v", err)
	}
	if parsed != tok {
		t.Fatalf("round-trip mismatch: got %+v, want %+v", parsed, tok)
	}

	raw := tok.EncodeBytes()
	parsedBytes, err := ParseChangeResumeTokenBytes(raw)
	if err != nil {
		t.Fatalf("ParseChangeResumeTokenBytes: %v", err)
	}
	if parsedBytes != tok {
		t.Fatalf("bytes round-trip mismatch: got %+v, want %+v", parsedBytes, tok)
	}

	// Lexicographical ordering of hex matches Compare ordering.
	t1 := ChangeResumeToken{LSN: 10, OpIndex: 0}
	t2 := ChangeResumeToken{LSN: 10, OpIndex: 1}
	t3 := ChangeResumeToken{LSN: 11, OpIndex: 0}
	if !(t1.EncodeHex() < t2.EncodeHex() && t2.EncodeHex() < t3.EncodeHex()) {
		t.Fatalf("expected lexicographical hex order: %q < %q < %q", t1.EncodeHex(), t2.EncodeHex(), t3.EncodeHex())
	}

	if _, err := ParseChangeResumeTokenHex("not-valid-hex"); !errors.Is(err, ErrChangeStreamInvalidToken) {
		t.Fatalf("expected ErrChangeStreamInvalidToken, got %v", err)
	}
	if _, err := ParseChangeResumeTokenHex(""); !errors.Is(err, ErrChangeStreamInvalidToken) {
		t.Fatalf("expected ErrChangeStreamInvalidToken for empty, got %v", err)
	}
}

func TestChangeStream_InsertUpdateReplaceDeleteDrop(t *testing.T) {
	dir := t.TempDir()
	database, mgr := openChangeStreamTestManager(t, dir)
	defer func() {
		_ = mgr.Close()
		_ = database.Close()
	}()

	col := mustCreateAndOpenCollection(t, mgr, "app.users")

	cs, err := mgr.Watch(context.Background(), WatchOptions{Collection: "app.users"})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = cs.Close() }()

	// 1. Insert
	doc1 := []byte(`{"_id":"u1","name":"alice"}`)
	if _, err := col.Insert([]byte("u1"), doc1); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	ev1 := nextChangeEventWithTimeout(t, cs, 2*time.Second)
	if ev1.OperationType != ChangeOpInsert || ev1.Collection != "app.users" || !bytes.Equal(ev1.DocumentID, []byte("u1")) {
		t.Fatalf("unexpected insert event: %+v", ev1)
	}
	if !bytes.Equal(ev1.FullDocument, doc1) {
		t.Fatalf("insert FullDocument=%q, want %q", ev1.FullDocument, doc1)
	}
	if ev1.CommittedLSN == 0 || ev1.Token.LSN == 0 || ev1.ClusterTime.IsZero() {
		t.Fatalf("expected non-zero LSN and ClusterTime: %+v", ev1)
	}

	// 2. InsertBatch
	doc2 := []byte(`{"_id":"u2","name":"bob"}`)
	doc3 := []byte(`{"_id":"u3","name":"carol"}`)
	if _, err := col.InsertBatch([][]byte{[]byte("u2"), []byte("u3")}, [][]byte{doc2, doc3}); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	ev2 := nextChangeEventWithTimeout(t, cs, 2*time.Second)
	ev3 := nextChangeEventWithTimeout(t, cs, 2*time.Second)
	if ev2.OperationType != ChangeOpInsert || !bytes.Equal(ev2.DocumentID, []byte("u2")) {
		t.Fatalf("unexpected batch event 1: %+v", ev2)
	}
	if ev3.OperationType != ChangeOpInsert || !bytes.Equal(ev3.DocumentID, []byte("u3")) {
		t.Fatalf("unexpected batch event 2: %+v", ev3)
	}
	if ev2.Token.Compare(ev1.Token) <= 0 || ev3.Token.Compare(ev2.Token) <= 0 {
		t.Fatalf("tokens not strictly increasing: %+v, %+v, %+v", ev1.Token, ev2.Token, ev3.Token)
	}

	// 3. Update
	doc1Updated := []byte(`{"_id":"u1","name":"alice-v2"}`)
	matched, modified, err := col.Update([]byte("u1"), func(current []byte) ([]byte, bool, error) {
		return doc1Updated, true, nil
	})
	if err != nil || !matched || !modified {
		t.Fatalf("Update: matched=%v modified=%v err=%v", matched, modified, err)
	}
	ev4 := nextChangeEventWithTimeout(t, cs, 2*time.Second)
	if ev4.OperationType != ChangeOpUpdate || !bytes.Equal(ev4.DocumentID, []byte("u1")) {
		t.Fatalf("unexpected update event: %+v", ev4)
	}
	if len(ev4.FullDocument) != 0 {
		t.Fatalf("expected default update event to omit FullDocument, got %q", ev4.FullDocument)
	}

	// 4. Replace
	doc1Replaced := []byte(`{"_id":"u1","name":"alice-v3"}`)
	if ok, err := col.Replace([]byte("u1"), doc1Replaced); err != nil || !ok {
		t.Fatalf("Replace: ok=%v err=%v", ok, err)
	}
	ev5 := nextChangeEventWithTimeout(t, cs, 2*time.Second)
	if ev5.OperationType != ChangeOpReplace || !bytes.Equal(ev5.DocumentID, []byte("u1")) {
		t.Fatalf("unexpected replace event: %+v", ev5)
	}
	if !bytes.Equal(ev5.FullDocument, doc1Replaced) {
		t.Fatalf("replace FullDocument=%q, want %q", ev5.FullDocument, doc1Replaced)
	}

	// 5. Delete
	if err := col.Delete([]byte("u2")); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	ev6 := nextChangeEventWithTimeout(t, cs, 2*time.Second)
	if ev6.OperationType != ChangeOpDelete || !bytes.Equal(ev6.DocumentID, []byte("u2")) {
		t.Fatalf("unexpected delete event: %+v", ev6)
	}

	// 6. DropCollection
	if dropped, err := mgr.DropCollection("app.users"); err != nil || !dropped {
		t.Fatalf("DropCollection: dropped=%v err=%v", dropped, err)
	}
	ev7 := nextChangeEventWithTimeout(t, cs, 2*time.Second)
	if ev7.OperationType != ChangeOpDrop || ev7.Collection != "app.users" {
		t.Fatalf("unexpected drop event: %+v", ev7)
	}
}

func TestChangeStream_ResumeAfterAndStartAfter(t *testing.T) {
	dir := t.TempDir()
	database, mgr := openChangeStreamTestManager(t, dir)
	defer func() {
		_ = mgr.Close()
		_ = database.Close()
	}()

	if err := mgr.EnableChangeStreamHistory(128); err != nil {
		t.Fatalf("EnableChangeStreamHistory: %v", err)
	}
	col := mustCreateAndOpenCollection(t, mgr, "app.items")

	w0, err := mgr.Watch(context.Background(), WatchOptions{Collection: "app.items"})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	var tokens []ChangeResumeToken
	for i := 1; i <= 4; i++ {
		id := []byte(fmt.Sprintf("k%d", i))
		doc := []byte(fmt.Sprintf(`{"_id":"k%d","v":%d}`, i, i))
		if _, err := col.Insert(id, doc); err != nil {
			t.Fatalf("Insert %d: %v", i, err)
		}
		ev := nextChangeEventWithTimeout(t, w0, 2*time.Second)
		tokens = append(tokens, ev.Token)
	}
	_ = w0.Close()

	// ResumeAfter token[0] -> must replay k2, k3, k4 then stream live k5.
	w1, err := mgr.Watch(context.Background(), WatchOptions{
		Collection:  "app.items",
		ResumeAfter: &tokens[0],
	})
	if err != nil {
		t.Fatalf("Watch ResumeAfter: %v", err)
	}
	defer func() { _ = w1.Close() }()

	for _, want := range []string{"k2", "k3", "k4"} {
		ev := nextChangeEventWithTimeout(t, w1, 2*time.Second)
		if string(ev.DocumentID) != want {
			t.Fatalf("ResumeAfter got %q, want %q", ev.DocumentID, want)
		}
	}

	// Write live k5.
	if _, err := col.Insert([]byte("k5"), []byte(`{"_id":"k5","v":5}`)); err != nil {
		t.Fatalf("Insert k5: %v", err)
	}
	ev5 := nextChangeEventWithTimeout(t, w1, 2*time.Second)
	if string(ev5.DocumentID) != "k5" {
		t.Fatalf("live event got %q, want k5", ev5.DocumentID)
	}

	// StartAfter token[2] (k3) -> must replay k4, k5.
	w2, err := mgr.Watch(context.Background(), WatchOptions{
		Collection: "app.items",
		StartAfter: &tokens[2],
	})
	if err != nil {
		t.Fatalf("Watch StartAfter: %v", err)
	}
	defer func() { _ = w2.Close() }()
	for _, want := range []string{"k4", "k5"} {
		ev := nextChangeEventWithTimeout(t, w2, 2*time.Second)
		if string(ev.DocumentID) != want {
			t.Fatalf("StartAfter got %q, want %q", ev.DocumentID, want)
		}
	}
}

func TestChangeStream_HistoryLost(t *testing.T) {
	dir := t.TempDir()
	database, mgr := openChangeStreamTestManager(t, dir)
	defer func() {
		_ = mgr.Close()
		_ = database.Close()
	}()

	if err := mgr.EnableChangeStreamHistory(2); err != nil {
		t.Fatalf("EnableChangeStreamHistory: %v", err)
	}
	col := mustCreateAndOpenCollection(t, mgr, "app.ring")

	w0, err := mgr.Watch(context.Background(), WatchOptions{Collection: "app.ring"})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	var tokens []ChangeResumeToken
	for i := 1; i <= 5; i++ {
		if _, err := col.Insert([]byte(fmt.Sprintf("r%d", i)), []byte(fmt.Sprintf(`{"_id":"r%d"}`, i))); err != nil {
			t.Fatalf("Insert %d: %v", i, err)
		}
		tokens = append(tokens, nextChangeEventWithTimeout(t, w0, 2*time.Second).Token)
	}
	_ = w0.Close()

	// Retained window has 2 events: r4 (tokens[3]) and r5 (tokens[4]).
	// Tokens r1..r3 were trimmed and MUST fail closed with ErrChangeStreamHistoryLost.
	for i := 0; i < 3; i++ {
		tok := tokens[i]
		if _, err := mgr.Watch(context.Background(), WatchOptions{
			Collection:  "app.ring",
			ResumeAfter: &tok,
		}); !errors.Is(err, ErrChangeStreamHistoryLost) {
			t.Fatalf("ResumeAfter tokens[%d]: got err=%v, want ErrChangeStreamHistoryLost", i, err)
		}
	}

	// Resuming after r4 (still in retained window) succeeds and delivers r5.
	tok4 := tokens[3]
	w1, err := mgr.Watch(context.Background(), WatchOptions{
		Collection:  "app.ring",
		ResumeAfter: &tok4,
	})
	if err != nil {
		t.Fatalf("ResumeAfter r4 failed: %v", err)
	}
	defer func() { _ = w1.Close() }()
	ev := nextChangeEventWithTimeout(t, w1, 2*time.Second)
	if string(ev.DocumentID) != "r5" {
		t.Fatalf("got %q, want r5", ev.DocumentID)
	}
}

func TestChangeStream_ReopenDurableResume(t *testing.T) {
	dir := t.TempDir()
	database, mgr := openChangeStreamTestManager(t, dir)

	if err := mgr.EnableChangeStreamHistory(64); err != nil {
		t.Fatalf("EnableChangeStreamHistory: %v", err)
	}
	col := mustCreateAndOpenCollection(t, mgr, "app.durable")

	w0, err := mgr.Watch(context.Background(), WatchOptions{Collection: "app.durable"})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	var tok1 ChangeResumeToken
	var tok3 ChangeResumeToken
	for i := 1; i <= 3; i++ {
		if _, err := col.Insert([]byte(fmt.Sprintf("d%d", i)), []byte(fmt.Sprintf(`{"_id":"d%d","n":%d}`, i, i))); err != nil {
			t.Fatalf("Insert %d: %v", i, err)
		}
		ev := nextChangeEventWithTimeout(t, w0, 2*time.Second)
		if i == 1 {
			tok1 = ev.Token
		}
		if i == 3 {
			tok3 = ev.Token
		}
	}
	if err := w0.Close(); err != nil {
		t.Fatalf("Close watcher: %v", err)
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("Close manager: %v", err)
	}
	if err := database.Close(); err != nil {
		t.Fatalf("Close db: %v", err)
	}

	// Reopen DB and CollectionManager.
	database2, mgr2 := openChangeStreamTestManager(t, dir)
	defer func() {
		_ = mgr2.Close()
		_ = database2.Close()
	}()

	w1, err := mgr2.Watch(context.Background(), WatchOptions{
		Collection:  "app.durable",
		ResumeAfter: &tok1,
	})
	if err != nil {
		t.Fatalf("Watch after reopen: %v", err)
	}
	defer func() { _ = w1.Close() }()

	for _, want := range []string{"d2", "d3"} {
		ev := nextChangeEventWithTimeout(t, w1, 2*time.Second)
		if string(ev.DocumentID) != want {
			t.Fatalf("reopen replay got %q, want %q", ev.DocumentID, want)
		}
	}

	col2, err := mgr2.OpenCollection("app.durable")
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}
	if _, err := col2.Insert([]byte("d4"), []byte(`{"_id":"d4","n":4}`)); err != nil {
		t.Fatalf("Insert d4: %v", err)
	}
	ev4 := nextChangeEventWithTimeout(t, w1, 2*time.Second)
	if string(ev4.DocumentID) != "d4" {
		t.Fatalf("post-reopen live event got %q, want d4", ev4.DocumentID)
	}
	if ev4.Token.Compare(tok3) <= 0 {
		t.Fatalf("post-reopen token %+v did not advance past pre-reopen token %+v", ev4.Token, tok3)
	}
}

func TestChangeStream_FullDocumentUpdateLookup(t *testing.T) {
	dir := t.TempDir()
	database, mgr := openChangeStreamTestManager(t, dir)
	defer func() {
		_ = mgr.Close()
		_ = database.Close()
	}()

	col := mustCreateAndOpenCollection(t, mgr, "app.lookup")
	if _, err := col.Insert([]byte("u1"), []byte(`{"_id":"u1","v":1}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	cs, err := mgr.Watch(context.Background(), WatchOptions{
		Collection:   "app.lookup",
		FullDocument: "updateLookup",
	})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = cs.Close() }()

	updated := []byte(`{"_id":"u1","v":2}`)
	if _, _, err := col.Update([]byte("u1"), func([]byte) ([]byte, bool, error) {
		return updated, true, nil
	}); err != nil {
		t.Fatalf("Update: %v", err)
	}

	ev := nextChangeEventWithTimeout(t, cs, 2*time.Second)
	if ev.OperationType != ChangeOpUpdate {
		t.Fatalf("got op %q, want update", ev.OperationType)
	}
	if !bytes.Equal(ev.FullDocument, updated) {
		t.Fatalf("updateLookup FullDocument=%q, want %q", ev.FullDocument, updated)
	}
}

func TestChangeStream_ScopeFilters(t *testing.T) {
	dir := t.TempDir()
	database, mgr := openChangeStreamTestManager(t, dir)
	defer func() {
		_ = mgr.Close()
		_ = database.Close()
	}()

	c1 := mustCreateAndOpenCollection(t, mgr, "db1.a")
	c2 := mustCreateAndOpenCollection(t, mgr, "db1.b")
	c3 := mustCreateAndOpenCollection(t, mgr, "db2.a")

	wColl, err := mgr.Watch(context.Background(), WatchOptions{Collection: "db1.a"})
	if err != nil {
		t.Fatalf("Watch coll: %v", err)
	}
	defer func() { _ = wColl.Close() }()

	wDB, err := mgr.Watch(context.Background(), WatchOptions{CollectionPrefix: "db1."})
	if err != nil {
		t.Fatalf("Watch db: %v", err)
	}
	defer func() { _ = wDB.Close() }()

	wAll, err := mgr.Watch(context.Background(), WatchOptions{})
	if err != nil {
		t.Fatalf("Watch all: %v", err)
	}
	defer func() { _ = wAll.Close() }()

	_, _ = c1.Insert([]byte("1"), []byte(`{"_id":"1"}`))
	_, _ = c2.Insert([]byte("2"), []byte(`{"_id":"2"}`))
	_, _ = c3.Insert([]byte("3"), []byte(`{"_id":"3"}`))

	if ev := nextChangeEventWithTimeout(t, wColl, 2*time.Second); ev.Collection != "db1.a" {
		t.Fatalf("wColl got %q", ev.Collection)
	}
	if _, ok, err := wColl.TryNext(); err != nil || ok {
		t.Fatalf("wColl should have no more events: ok=%v err=%v", ok, err)
	}

	if ev := nextChangeEventWithTimeout(t, wDB, 2*time.Second); ev.Collection != "db1.a" {
		t.Fatalf("wDB[0] got %q", ev.Collection)
	}
	if ev := nextChangeEventWithTimeout(t, wDB, 2*time.Second); ev.Collection != "db1.b" {
		t.Fatalf("wDB[1] got %q", ev.Collection)
	}
	if _, ok, err := wDB.TryNext(); err != nil || ok {
		t.Fatalf("wDB should have no more events: ok=%v err=%v", ok, err)
	}

	for _, want := range []string{"db1.a", "db1.b", "db2.a"} {
		if ev := nextChangeEventWithTimeout(t, wAll, 2*time.Second); ev.Collection != want {
			t.Fatalf("wAll got %q, want %q", ev.Collection, want)
		}
	}
}

func TestChangeStream_TransactionCommitAndAbort(t *testing.T) {
	dir := t.TempDir()
	database, mgr := openChangeStreamTestManager(t, dir)
	defer func() {
		_ = mgr.Close()
		_ = database.Close()
	}()

	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "app.accounts"}); err != nil {
		t.Fatalf("CreateCollection accounts: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "app.ledger"}); err != nil {
		t.Fatalf("CreateCollection ledger: %v", err)
	}

	cs, err := mgr.Watch(context.Background(), WatchOptions{CollectionPrefix: "app."})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = cs.Close() }()

	// Aborted transaction emits nothing.
	txAbort, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction abort: %v", err)
	}
	if _, err := txAbort.Insert("app.accounts", []byte("a1"), []byte(`{"_id":"a1","bal":100}`)); err != nil {
		t.Fatalf("txAbort.Put: %v", err)
	}
	if err := txAbort.Abort(); err != nil {
		t.Fatalf("txAbort.Abort: %v", err)
	}
	if _, ok, err := cs.TryNext(); err != nil || ok {
		t.Fatalf("aborted txn emitted event: ok=%v err=%v", ok, err)
	}

	// Conflicting transaction emits nothing.
	tx1, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction tx1: %v", err)
	}
	tx2, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction tx2: %v", err)
	}
	if _, err := tx1.Insert("app.accounts", []byte("a1"), []byte(`{"_id":"a1","bal":100}`)); err != nil {
		t.Fatalf("tx1.Put: %v", err)
	}
	if _, err := tx1.Insert("app.ledger", []byte("l1"), []byte(`{"_id":"l1","amt":100}`)); err != nil {
		t.Fatalf("tx1.Put ledger: %v", err)
	}
	// Before commit, nothing should be visible on the change stream.
	if _, ok, err := cs.TryNext(); err != nil || ok {
		t.Fatalf("uncommitted txn emitted event: ok=%v err=%v", ok, err)
	}
	if _, err := tx2.Insert("app.accounts", []byte("a1"), []byte(`{"_id":"a1","bal":999}`)); err != nil {
		t.Fatalf("tx2.Put: %v", err)
	}

	if err := tx1.Commit(context.Background()); err != nil {
		t.Fatalf("tx1.Commit: %v", err)
	}
	if err := tx2.Commit(context.Background()); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("expected ErrTxnConflict for tx2, got %v", err)
	}

	// Exactly the 2 events from tx1 should arrive, sharing one LSN with sequential OpIndex.
	ev1 := nextChangeEventWithTimeout(t, cs, 2*time.Second)
	ev2 := nextChangeEventWithTimeout(t, cs, 2*time.Second)
	if ev1.Token.LSN != ev2.Token.LSN {
		t.Fatalf("expected committed txn events to share LSN: %+v vs %+v", ev1.Token, ev2.Token)
	}
	if ev1.Token.OpIndex != 0 || ev2.Token.OpIndex != 1 {
		t.Fatalf("expected OpIndex 0,1, got %d,%d", ev1.Token.OpIndex, ev2.Token.OpIndex)
	}
	if ev1.Collection != "app.accounts" || ev2.Collection != "app.ledger" {
		t.Fatalf("unexpected txn events: %+v, %+v", ev1, ev2)
	}
	if _, ok, err := cs.TryNext(); err != nil || ok {
		t.Fatalf("conflicted tx2 should not emit events: ok=%v err=%v", ok, err)
	}
}

func TestChangeStream_CloseWakesBlockedNext(t *testing.T) {
	dir := t.TempDir()
	database, mgr := openChangeStreamTestManager(t, dir)
	defer func() {
		_ = mgr.Close()
		_ = database.Close()
	}()

	cs, err := mgr.Watch(context.Background(), WatchOptions{})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}

	errCh := make(chan error, 1)
	go func() {
		_, err := cs.Next(context.Background())
		errCh <- err
	}()

	time.Sleep(20 * time.Millisecond)
	if err := cs.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	select {
	case err := <-errCh:
		if !errors.Is(err, ErrChangeStreamClosed) {
			t.Fatalf("expected ErrChangeStreamClosed, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Next did not unblock after Close")
	}

	if mgr.changeStreamEnabled() {
		t.Fatal("expected inactive fast path to re-engage after last watcher closed")
	}
}

func BenchmarkChangeStreamInactiveWriteOverhead(b *testing.B) {
	dir := b.TempDir()
	database, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		b.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(database)
	defer func() {
		_ = mgr.Close()
		_ = database.Close()
	}()

	// Prove the inactive check itself does 0 B/op, 0 allocs/op.
	b.Run("InactiveCheckOnly", func(b *testing.B) {
		b.ReportAllocs()
		var active bool
		for i := 0; i < b.N; i++ {
			active = mgr.changeStreamEnabled()
		}
		if active {
			b.Fatal("expected inactive")
		}
	})

	col := mustCreateAndOpenCollection(b, mgr, "bench.inactive")
	doc := []byte(`{"_id":"k","v":1}`)
	ids := make([][]byte, 1024)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("id-%06d", i))
	}

	b.Run("InsertInactive", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			id := ids[i%len(ids)]
			_, _ = col.Insert(id, doc)
		}
	})
}

func BenchmarkChangeStreamActiveDispatch(b *testing.B) {
	dir := b.TempDir()
	database, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		b.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(database)
	defer func() {
		_ = mgr.Close()
		_ = database.Close()
	}()

	cs, err := mgr.Watch(context.Background(), WatchOptions{
		Collection: "bench.active",
		BufferSize: 1024,
	})
	if err != nil {
		b.Fatalf("Watch: %v", err)
	}
	defer func() { _ = cs.Close() }()

	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			if _, err := cs.Next(context.Background()); err != nil {
				return
			}
		}
	}()

	id := []byte("doc-1")
	doc := []byte(`{"_id":"doc-1","v":1}`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		mgr.emitChangeEvent(ChangeOpInsert, "bench.active", id, doc, DocumentFormatJSON)
	}
	b.StopTimer()
	_ = cs.Close()
	<-done
}

func TestChangeStreamReplayBufferHeadroom(t *testing.T) {
	database, mgr := openChangeStreamTestManager(t, t.TempDir())
	defer func() {
		_ = mgr.Close()
		_ = database.Close()
	}()

	if err := mgr.EnableChangeStreamHistory(1000); err != nil {
		t.Fatalf("EnableChangeStreamHistory: %v", err)
	}
	col := mustCreateAndOpenCollection(t, mgr, "app.replay_headroom")

	w0, err := mgr.Watch(context.Background(), WatchOptions{Collection: "app.replay_headroom"})
	if err != nil {
		t.Fatalf("Watch w0: %v", err)
	}
	if _, err := col.Insert([]byte("doc-seed"), []byte(`{"_id":"doc-seed"}`)); err != nil {
		t.Fatalf("Insert seed: %v", err)
	}
	seedEv, err := w0.Next(context.Background())
	if err != nil {
		t.Fatalf("Next seed: %v", err)
	}
	_ = w0.Close()

	const replayCount = defaultChangeStreamBuffer + 44 // 300 > 256
	for i := 0; i < replayCount; i++ {
		id := []byte(fmt.Sprintf("doc-%04d", i))
		doc := []byte(fmt.Sprintf(`{"_id":"doc-%04d"}`, i))
		if _, err := col.Insert(id, doc); err != nil {
			t.Fatalf("Insert %d: %v", i, err)
		}
	}

	resumeTok := seedEv.Token
	w1, err := mgr.Watch(context.Background(), WatchOptions{
		Collection:  "app.replay_headroom",
		ResumeAfter: &resumeTok,
	})
	if err != nil {
		t.Fatalf("Watch w1: %v", err)
	}
	defer func() { _ = w1.Close() }()

	// Concurrent live write arrives before the consumer drains the replay backlog.
	if _, err := col.Insert([]byte("doc-live"), []byte(`{"_id":"doc-live"}`)); err != nil {
		t.Fatalf("Insert live: %v", err)
	}

	totalExpected := replayCount + 1
	for i := 0; i < totalExpected; i++ {
		ev, err := w1.Next(context.Background())
		if err != nil {
			t.Fatalf("Next(%d): %v", i, err)
		}
		if i == totalExpected-1 && string(ev.DocumentID) != "doc-live" {
			t.Fatalf("last event docID=%q, want doc-live", string(ev.DocumentID))
		}
	}
}

func TestChangeStreamDeleteBatchNoPhantomDeletes(t *testing.T) {
	database, mgr := openChangeStreamTestManager(t, t.TempDir())
	defer func() {
		_ = mgr.Close()
		_ = database.Close()
	}()

	col := mustCreateAndOpenCollection(t, mgr, "app.delete_batch_phantom")
	if _, err := col.Insert([]byte("doc-1"), []byte(`{"_id":"doc-1"}`)); err != nil {
		t.Fatalf("Insert doc-1: %v", err)
	}
	if _, err := col.Insert([]byte("doc-3"), []byte(`{"_id":"doc-3"}`)); err != nil {
		t.Fatalf("Insert doc-3: %v", err)
	}

	cs, err := mgr.Watch(context.Background(), WatchOptions{Collection: "app.delete_batch_phantom"})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = cs.Close() }()

	deleted, err := col.DeleteBatch([][]byte{
		[]byte("doc-1"),
		[]byte("doc-missing-2"),
		[]byte("doc-3"),
		[]byte("doc-missing-4"),
	})
	if err != nil {
		t.Fatalf("DeleteBatch: %v", err)
	}
	if deleted != 2 {
		t.Fatalf("DeleteBatch deleted=%d, want 2", deleted)
	}

	var got []string
	for {
		ev, ok, err := cs.TryNext()
		if err != nil {
			t.Fatalf("TryNext: %v", err)
		}
		if !ok {
			break
		}
		if ev.OperationType != ChangeOpDelete {
			t.Fatalf("op=%q, want delete", ev.OperationType)
		}
		got = append(got, string(ev.DocumentID))
	}
	if len(got) != 2 || got[0] != "doc-1" || got[1] != "doc-3" {
		t.Fatalf("delete events=%v, want [doc-1 doc-3]", got)
	}
}
