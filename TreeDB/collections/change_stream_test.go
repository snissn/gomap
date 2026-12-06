package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"go.mongodb.org/mongo-driver/v2/bson"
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

func TestChangeStream_RejectResumeAcrossCaptureDisabledPeriod(t *testing.T) {
	database, mgr := openChangeStreamTestManager(t, t.TempDir())
	defer func() {
		_ = mgr.Close()
		_ = database.Close()
	}()

	// Do NOT call EnableChangeStreamHistory: capture is only active while a watcher is attached.
	col := mustCreateAndOpenCollection(t, mgr, "app.capture_gap")
	w0, err := mgr.Watch(context.Background(), WatchOptions{Collection: "app.capture_gap"})
	if err != nil {
		t.Fatalf("Watch w0: %v", err)
	}
	if _, err := col.Insert([]byte("a"), []byte(`{"_id":"a"}`)); err != nil {
		t.Fatalf("Insert a: %v", err)
	}
	evA := nextChangeEventWithTimeout(t, w0, 2*time.Second)
	tokA := evA.Token

	// Close the last watcher -> event capture becomes disabled.
	if err := w0.Close(); err != nil {
		t.Fatalf("Close w0: %v", err)
	}

	// Write B while capture is disabled; this mutation cannot be replayed.
	if _, err := col.Insert([]byte("b"), []byte(`{"_id":"b"}`)); err != nil {
		t.Fatalf("Insert b: %v", err)
	}

	// Resuming after A across the capture-disabled period MUST fail closed.
	w1, err := mgr.Watch(context.Background(), WatchOptions{
		Collection:  "app.capture_gap",
		ResumeAfter: &tokA,
	})
	if w1 != nil {
		_ = w1.Close()
	}
	if !errors.Is(err, ErrChangeStreamHistoryLost) {
		t.Fatalf("Watch(ResumeAfter: A) across capture-disabled period err=%v, want ErrChangeStreamHistoryLost", err)
	}
}

func TestChangeStream_OverflowStopsEnqueuingSubsequentEvents(t *testing.T) {
	database, mgr := openChangeStreamTestManager(t, t.TempDir())
	defer func() {
		_ = mgr.Close()
		_ = database.Close()
	}()

	col := mustCreateAndOpenCollection(t, mgr, "app.overflow_stop")
	w, err := mgr.Watch(context.Background(), WatchOptions{
		Collection: "app.overflow_stop",
		BufferSize: 1,
	})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = w.Close() }()

	// A fills BufferSize=1; B overflows and is dropped.
	if _, err := col.Insert([]byte("a"), []byte(`{"_id":"a"}`)); err != nil {
		t.Fatalf("Insert a: %v", err)
	}
	if _, err := col.Insert([]byte("b"), []byte(`{"_id":"b"}`)); err != nil {
		t.Fatalf("Insert b: %v", err)
	}

	// Consume pre-overflow event A, freeing buffer space.
	evA, ok, err := w.TryNext()
	if err != nil || !ok || string(evA.DocumentID) != "a" {
		t.Fatalf("TryNext(A) = (%q, %v, %v), want (a, true, nil)", evA.DocumentID, ok, err)
	}

	// Insert C after overflow: watcher MUST NOT accept C past dropped event B.
	if _, err := col.Insert([]byte("c"), []byte(`{"_id":"c"}`)); err != nil {
		t.Fatalf("Insert c: %v", err)
	}

	evNext, ok, err := w.TryNext()
	if ok {
		t.Fatalf("TryNext after overflow delivered event %q past dropped event B", evNext.DocumentID)
	}
	if !errors.Is(err, ErrChangeStreamHistoryLost) {
		t.Fatalf("TryNext after overflow err=%v, want ErrChangeStreamHistoryLost", err)
	}
}

func TestChangeStream_ConcurrentReplaceMatchesFinalStateOrder(t *testing.T) {
	runMode := func(t *testing.T, native bool) {
		t.Helper()
		dir := t.TempDir()
		var (
			mgr     *CollectionManager
			cleanup func()
		)
		if native {
			opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
			opts.MemtableMode = "cow_btree"
			db, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("treedb.Open: %v", err)
			}
			handle, err := db.NativeSemanticBackend()
			if err != nil {
				_ = db.Close()
				t.Fatalf("NativeSemanticBackend: %v", err)
			}
			mgr = NewCollectionManager(handle)
			cleanup = func() {
				_ = mgr.Close()
				_ = db.Close()
			}
		} else {
			database, m := openChangeStreamTestManager(t, dir)
			mgr = m
			cleanup = func() {
				_ = mgr.Close()
				_ = database.Close()
			}
		}
		defer cleanup()

		col := mustCreateAndOpenCollection(t, mgr, "app.concurrent_order")
		docID := []byte("hot")
		if _, err := col.Insert(docID, []byte(`{"_id":"hot","v":0}`)); err != nil {
			t.Fatalf("Insert seed: %v", err)
		}

		const (
			rounds     = 6
			goroutines = 8
			perG       = 20
		)
		for round := 0; round < rounds; round++ {
			w, err := mgr.Watch(context.Background(), WatchOptions{
				Collection: "app.concurrent_order",
				BufferSize: goroutines*perG + 64,
			})
			if err != nil {
				t.Fatalf("Watch round %d: %v", round, err)
			}

			var wg sync.WaitGroup
			errCh := make(chan error, goroutines*perG)
			start := make(chan struct{})
			for g := 0; g < goroutines; g++ {
				wg.Add(1)
				go func(gid int) {
					defer wg.Done()
					<-start
					for i := 0; i < perG; i++ {
						seq := round*10000 + gid*100 + i + 1
						doc := []byte(fmt.Sprintf(`{"_id":"hot","v":%d}`, seq))
						matched, err := col.Replace(docID, doc)
						if err != nil {
							errCh <- fmt.Errorf("Replace(v=%d): %w", seq, err)
							return
						}
						if !matched {
							errCh <- fmt.Errorf("Replace(v=%d): matched=false", seq)
							return
						}
					}
				}(g)
			}
			close(start)
			wg.Wait()
			close(errCh)
			for err := range errCh {
				_ = w.Close()
				t.Fatal(err)
			}

			finalDoc, err := col.Get(docID)
			if err != nil {
				_ = w.Close()
				t.Fatalf("Get final doc round %d: %v", round, err)
			}

			var (
				prevTok ChangeResumeToken
				lastEv  ChangeEvent
				count   int
			)
			for {
				ev, ok, err := w.TryNext()
				if err != nil {
					_ = w.Close()
					t.Fatalf("TryNext round %d: %v", round, err)
				}
				if !ok {
					break
				}
				if count > 0 && ev.Token.Compare(prevTok) <= 0 {
					_ = w.Close()
					t.Fatalf("round %d non-monotonic token: %+v <= %+v", round, ev.Token, prevTok)
				}
				prevTok = ev.Token
				lastEv = ev
				count++
			}
			_ = w.Close()

			if count != goroutines*perG {
				t.Fatalf("round %d got %d events, want %d", round, count, goroutines*perG)
			}
			if !bytes.Equal(lastEv.FullDocument, finalDoc) {
				t.Fatalf("round %d last change event fullDocument=%s does not match final stored document=%s", round, lastEv.FullDocument, finalDoc)
			}
		}
	}

	t.Run("legacy", func(t *testing.T) { runMode(t, false) })
	t.Run("native", func(t *testing.T) { runMode(t, true) })
}

func TestChangeStream_BatchExceedingMaxHistoryDoesNotLeakEvictedPersistedEvents(t *testing.T) {
	dir := t.TempDir()
	database, mgr := openChangeStreamTestManager(t, dir)

	if err := mgr.EnableChangeStreamHistory(3); err != nil {
		t.Fatalf("EnableChangeStreamHistory(3): %v", err)
	}
	col := mustCreateAndOpenCollection(t, mgr, "app.batch_evict")

	const batchSize = 10
	ids := make([][]byte, batchSize)
	docs := make([][]byte, batchSize)
	for i := 0; i < batchSize; i++ {
		ids[i] = []byte(fmt.Sprintf("d%02d", i))
		docs[i] = []byte(fmt.Sprintf(`{"_id":"d%02d","n":%d}`, i, i))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := database.Close(); err != nil {
		t.Fatalf("database.Close: %v", err)
	}

	database2, mgr2 := openChangeStreamTestManager(t, dir)
	defer func() {
		_ = mgr2.Close()
		_ = database2.Close()
	}()

	// Scan persistent system KV directly for change-stream event keys.
	snap := database2.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	state, ok := snap.StateToken()
	if !ok || state.SystemRootPageID == 0 {
		_ = snap.Close()
		t.Fatal("missing system root")
	}
	prefix := []byte(systemChangeStreamEventPrefix)
	it, err := snap.IteratorAtRootWithOptions(state.SystemRootPageID, prefix, prefixEnd(prefix), backenddb.IteratorOptions{})
	if err != nil {
		_ = snap.Close()
		t.Fatalf("IteratorAtRootWithOptions: %v", err)
	}
	var persistedCount int
	for it.Valid() {
		if !bytes.HasPrefix(it.UnsafeKey(), prefix) {
			break
		}
		if !it.IsDeleted() {
			persistedCount++
		}
		it.Next()
	}
	iterErr := it.Error()
	_ = it.Close()
	_ = snap.Close()
	if iterErr != nil {
		t.Fatalf("system iterator error: %v", iterErr)
	}
	if persistedCount != 3 {
		t.Fatalf("persisted change-stream event count=%d, want 3 (evicted batch events leaked into storage)", persistedCount)
	}

	// Trigger loadPersistedLocked via Watch and verify in-memory history has only d07, d08, d09.
	w, err := mgr2.Watch(context.Background(), WatchOptions{Collection: "app.batch_evict"})
	if err != nil {
		t.Fatalf("Watch after reopen: %v", err)
	}
	defer func() { _ = w.Close() }()

	hub := mgr2.getChangeStreamHub()
	hub.mu.Lock()
	histLen := hub.historyLen()
	gotIDs := make([]string, histLen)
	for i := 0; i < histLen; i++ {
		gotIDs[i] = string(hub.historyAt(i).DocumentID)
	}
	hub.mu.Unlock()
	if histLen != 3 || gotIDs[0] != "d07" || gotIDs[1] != "d08" || gotIDs[2] != "d09" {
		t.Fatalf("reopened history=%v, want [d07 d08 d09]", gotIDs)
	}
}

func TestChangeStream_NativeTemplateV1EncoderInserts(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = owner.Close() }()
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	if err := mgr.EnableChangeStreamHistory(64); err != nil {
		t.Fatalf("EnableChangeStreamHistory: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "app.tpl_native",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("app.tpl_native")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if col.nativeJSON == nil {
		t.Fatal("expected native-backed collection for template-v1 test")
	}

	w, err := mgr.Watch(context.Background(), WatchOptions{Collection: "app.tpl_native"})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = w.Close() }()

	var enc TemplateV1Encoder
	d1, err := enc.EncodeDocument([]string{"kind", "n"}, []any{"event", int64(1)})
	if err != nil {
		t.Fatalf("EncodeDocument 1: %v", err)
	}
	d2, err := enc.EncodeDocument([]string{"kind", "n"}, []any{"event", int64(2)})
	if err != nil {
		t.Fatalf("EncodeDocument 2: %v", err)
	}
	if _, err := col.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("t1"), []byte("t2")}, [][]byte{d1, d2}, &enc); err != nil {
		t.Fatalf("InsertBatchWithTemplateV1Encoder batch 1: %v", err)
	}

	// Second batch exercises learned TD1D stored documents on the same encoder.
	d3, err := enc.EncodeDocument([]string{"kind", "n"}, []any{"event", int64(3)})
	if err != nil {
		t.Fatalf("EncodeDocument 3: %v", err)
	}
	if _, err := col.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("t3")}, [][]byte{d3}, &enc); err != nil {
		t.Fatalf("InsertBatchWithTemplateV1Encoder batch 2: %v", err)
	}

	ev1 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	ev2 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	ev3 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	for i, ev := range []ChangeEvent{ev1, ev2, ev3} {
		wantID := fmt.Sprintf("t%d", i+1)
		if ev.OperationType != ChangeOpInsert {
			t.Fatalf("ev%d op=%q, want insert", i+1, ev.OperationType)
		}
		if string(ev.DocumentID) != wantID {
			t.Fatalf("ev%d id=%q, want %q", i+1, string(ev.DocumentID), wantID)
		}
		if ev.DocumentFormat != DocumentFormatJSON {
			t.Fatalf("ev%d format=%q, want %q", i+1, ev.DocumentFormat, DocumentFormatJSON)
		}
		wantJSON := fmt.Sprintf(`{"kind":"event","n":%d}`, i+1)
		if string(ev.FullDocument) != wantJSON {
			t.Fatalf("ev%d FullDocument=%q, want %q", i+1, string(ev.FullDocument), wantJSON)
		}
	}

	// Verify replay from retained history after ev1.
	tok1 := ev1.Token
	resumed, err := mgr.Watch(context.Background(), WatchOptions{
		Collection:  "app.tpl_native",
		ResumeAfter: &tok1,
	})
	if err != nil {
		t.Fatalf("Watch ResumeAfter: %v", err)
	}
	defer func() { _ = resumed.Close() }()

	r2 := nextChangeEventWithTimeout(t, resumed, 2*time.Second)
	r3 := nextChangeEventWithTimeout(t, resumed, 2*time.Second)
	if string(r2.DocumentID) != "t2" || string(r3.DocumentID) != "t3" {
		t.Fatalf("replayed IDs = [%q %q], want [t2 t3]", string(r2.DocumentID), string(r3.DocumentID))
	}
}

func TestChangeStream_ReopenCapturesMutationsBeforeFirstWatch(t *testing.T) {
	dir := t.TempDir()
	database, mgr := openChangeStreamTestManager(t, dir)

	if err := mgr.EnableChangeStreamHistory(64); err != nil {
		t.Fatalf("EnableChangeStreamHistory: %v", err)
	}
	col := mustCreateAndOpenCollection(t, mgr, "app.reopen_capture")

	w0, err := mgr.Watch(context.Background(), WatchOptions{Collection: "app.reopen_capture"})
	if err != nil {
		t.Fatalf("Watch w0: %v", err)
	}
	if _, err := col.Insert([]byte("a"), []byte(`{"_id":"a","v":1}`)); err != nil {
		t.Fatalf("Insert a: %v", err)
	}
	evA := nextChangeEventWithTimeout(t, w0, 2*time.Second)
	tokA := evA.Token
	if err := w0.Close(); err != nil {
		t.Fatalf("Close w0: %v", err)
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("Close mgr: %v", err)
	}
	if err := database.Close(); err != nil {
		t.Fatalf("Close db: %v", err)
	}

	// Reopen DB and CollectionManager, and write B BEFORE calling Watch or
	// EnableChangeStreamHistory. Durable history capture must already be active.
	database2, mgr2 := openChangeStreamTestManager(t, dir)
	defer func() {
		_ = mgr2.Close()
		_ = database2.Close()
	}()

	col2, err := mgr2.OpenCollection("app.reopen_capture")
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}
	if _, err := col2.Insert([]byte("b"), []byte(`{"_id":"b","v":2}`)); err != nil {
		t.Fatalf("Insert b before Watch: %v", err)
	}

	w1, err := mgr2.Watch(context.Background(), WatchOptions{
		Collection:  "app.reopen_capture",
		ResumeAfter: &tokA,
	})
	if err != nil {
		t.Fatalf("Watch(ResumeAfter: A) after reopen: %v", err)
	}
	defer func() { _ = w1.Close() }()

	evB := nextChangeEventWithTimeout(t, w1, 2*time.Second)
	if string(evB.DocumentID) != "b" {
		t.Fatalf("replayed event after reopen got id=%q, want b", string(evB.DocumentID))
	}
	if evB.Token.Compare(tokA) <= 0 {
		t.Fatalf("event B token %+v did not advance past token A %+v", evB.Token, tokA)
	}

	// Confirm that a DB without durable history does NOT activate change streams on open.
	freshDB, freshMgr := openChangeStreamTestManager(t, t.TempDir())
	defer func() {
		_ = freshMgr.Close()
		_ = freshDB.Close()
	}()
	if freshMgr.changeStreamEnabled() {
		t.Fatal("fresh CollectionManager without persisted durable history should keep changeStreamActive=false")
	}
}

func TestChangeStream_TemplateV1PatchAndBatch(t *testing.T) {
	run := func(t *testing.T, native bool) {
		var (
			mgr     *CollectionManager
			cleanup func()
		)
		if native {
			opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, t.TempDir())
			opts.MemtableMode = "cow_btree"
			opts.FlushThreshold = 1 << 30
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1
			owner, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("treedb.Open: %v", err)
			}
			backend, err := owner.NativeSemanticBackend()
			if err != nil {
				_ = owner.Close()
				t.Fatalf("NativeSemanticBackend: %v", err)
			}
			mgr = NewCollectionManager(backend)
			cleanup = func() {
				_ = mgr.Close()
				_ = owner.Close()
			}
		} else {
			db, m := openChangeStreamTestManager(t, t.TempDir())
			mgr = m
			cleanup = func() {
				_ = mgr.Close()
				_ = db.Close()
			}
		}
		defer cleanup()

		if err := mgr.EnableChangeStreamHistory(64); err != nil {
			t.Fatalf("EnableChangeStreamHistory: %v", err)
		}
		collName := "app.tpl_patch"
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: collName,
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatTemplateV1,
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection(collName)
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if native && col.nativeJSON == nil {
			t.Fatal("expected native-backed collection")
		}
		if !native && col.nativeJSON != nil {
			t.Fatal("expected legacy-backed collection")
		}

		var enc TemplateV1Encoder
		d1, err := enc.EncodeDocument([]string{"_id", "n"}, []any{"p1", int64(1)})
		if err != nil {
			t.Fatalf("EncodeDocument p1: %v", err)
		}
		d2, err := enc.EncodeDocument([]string{"_id", "n"}, []any{"p2", int64(2)})
		if err != nil {
			t.Fatalf("EncodeDocument p2: %v", err)
		}
		d3, err := enc.EncodeDocument([]string{"_id", "n"}, []any{"p3", int64(3)})
		if err != nil {
			t.Fatalf("EncodeDocument p3: %v", err)
		}
		if _, err := col.InsertBatchWithTemplateV1Encoder(
			[][]byte{[]byte("p1"), []byte("p2"), []byte("p3")},
			[][]byte{d1, d2, d3},
			&enc,
		); err != nil {
			t.Fatalf("InsertBatchWithTemplateV1Encoder: %v", err)
		}

		w, err := mgr.Watch(context.Background(), WatchOptions{
			Collection:   collName,
			FullDocument: "updateLookup",
		})
		if err != nil {
			t.Fatalf("Watch: %v", err)
		}
		defer func() { _ = w.Close() }()

		// 1. Single UpdateTemplateV1Patch (modified=true).
		matched, modified, _, err := col.UpdateTemplateV1Patch([]byte("p1"), []TemplateV1FieldPatch{
			PatchSetInt64("n", 10),
		})
		if err != nil || !matched || !modified {
			t.Fatalf("UpdateTemplateV1Patch p1: matched=%v modified=%v err=%v", matched, modified, err)
		}
		ev1 := nextChangeEventWithTimeout(t, w, 2*time.Second)
		if ev1.OperationType != ChangeOpUpdate || string(ev1.DocumentID) != "p1" {
			t.Fatalf("ev1 got op=%q id=%q, want update/p1", ev1.OperationType, string(ev1.DocumentID))
		}
		if ev1.DocumentFormat != DocumentFormatTemplateV1 {
			t.Fatalf("ev1 format=%q, want %q", ev1.DocumentFormat, DocumentFormatTemplateV1)
		}
		ev1JSON, err := col.StoredDocumentJSON(ev1.FullDocument)
		if err != nil {
			t.Fatalf("StoredDocumentJSON ev1: %v", err)
		}
		if !bytes.Contains(ev1JSON, []byte(`"n":10`)) {
			t.Fatalf("ev1 FullDocument JSON=%s, want updated n:10", string(ev1JSON))
		}

		// 2. Single UpdateTemplateV1Patch no-op (modified=false) must NOT emit an event.
		matched, modified, _, err = col.UpdateTemplateV1Patch([]byte("p1"), []TemplateV1FieldPatch{
			PatchSetInt64("n", 10),
		})
		if err != nil || !matched || modified {
			t.Fatalf("UpdateTemplateV1Patch p1 no-op: matched=%v modified=%v err=%v", matched, modified, err)
		}

		// 3. Batch UpdateTemplateV1PatchBatch: p2 modified, p3 no-op, missing unmatched.
		results, _, err := col.UpdateTemplateV1PatchBatch([]TemplateV1PatchBatchItem{
			{DocumentID: []byte("p2"), Patches: []TemplateV1FieldPatch{PatchSetInt64("n", 20)}},
			{DocumentID: []byte("p3"), Patches: []TemplateV1FieldPatch{PatchSetInt64("n", 3)}},
			{DocumentID: []byte("missing"), Patches: []TemplateV1FieldPatch{PatchSetInt64("n", 99)}},
		})
		if err != nil {
			t.Fatalf("UpdateTemplateV1PatchBatch: %v", err)
		}
		if len(results) != 3 || !results[0].Modified || results[1].Modified || results[2].Matched {
			t.Fatalf("unexpected batch results: %+v", results)
		}

		ev2 := nextChangeEventWithTimeout(t, w, 2*time.Second)
		if ev2.OperationType != ChangeOpUpdate || string(ev2.DocumentID) != "p2" {
			t.Fatalf("ev2 got op=%q id=%q, want update/p2", ev2.OperationType, string(ev2.DocumentID))
		}
		ev2JSON, err := col.StoredDocumentJSON(ev2.FullDocument)
		if err != nil {
			t.Fatalf("StoredDocumentJSON ev2: %v", err)
		}
		if !bytes.Contains(ev2JSON, []byte(`"n":20`)) {
			t.Fatalf("ev2 FullDocument JSON=%s, want updated n:20", string(ev2JSON))
		}
		if extra, ok, err := w.TryNext(); err != nil || ok {
			t.Fatalf("unexpected extra event after no-op/missing patch items: ok=%v ev=%+v err=%v", ok, extra, err)
		}

		// 4. Verify replay history retains patch events for ResumeAfter.
		tok1 := ev1.Token
		resumed, err := mgr.Watch(context.Background(), WatchOptions{
			Collection:   collName,
			ResumeAfter:  &tok1,
			FullDocument: "updateLookup",
		})
		if err != nil {
			t.Fatalf("Watch ResumeAfter: %v", err)
		}
		defer func() { _ = resumed.Close() }()

		replayed := nextChangeEventWithTimeout(t, resumed, 2*time.Second)
		if replayed.OperationType != ChangeOpUpdate || string(replayed.DocumentID) != "p2" {
			t.Fatalf("replayed got op=%q id=%q, want update/p2", replayed.OperationType, string(replayed.DocumentID))
		}
		replayedJSON, err := col.StoredDocumentJSON(replayed.FullDocument)
		if err != nil {
			t.Fatalf("StoredDocumentJSON replayed: %v", err)
		}
		if !bytes.Contains(replayedJSON, []byte(`"n":20`)) {
			t.Fatalf("replayed FullDocument JSON=%s, want updated n:20", string(replayedJSON))
		}
	}

	t.Run("legacy", func(t *testing.T) { run(t, false) })
	t.Run("native", func(t *testing.T) { run(t, true) })
}

func TestChangeStream_EnableHistoryPersistsAlreadyRetainedEvents(t *testing.T) {
	dir := t.TempDir()
	db, mgr := openChangeStreamTestManager(t, dir)
	col := mustCreateAndOpenCollection(t, mgr, "persist_retained")

	// Start a watcher without EnableChangeStreamHistory so events stay unpersisted in memory.
	cs, err := mgr.Watch(context.Background(), WatchOptions{Collection: "persist_retained"})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	if _, err := col.Insert([]byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("Insert k1: %v", err)
	}
	if _, err := col.Insert([]byte("k2"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("Insert k2: %v", err)
	}
	ev1 := nextChangeEventWithTimeout(t, cs, 2*time.Second)
	ev2 := nextChangeEventWithTimeout(t, cs, 2*time.Second)

	// Enable durable history AFTER k1 and k2 were emitted.
	if err := mgr.EnableChangeStreamHistory(64); err != nil {
		t.Fatalf("EnableChangeStreamHistory: %v", err)
	}

	// Verify k1 and k2 are immediately persisted in system KV (before Close).
	for _, ev := range []ChangeEvent{ev1, ev2} {
		raw, err := db.GetSystem(changeStreamEventKey(ev.Token))
		if err != nil || len(raw) == 0 {
			t.Fatalf("expected retained event %s to be persisted in system KV immediately, got len=%d err=%v", ev.Token.EncodeHex(), len(raw), err)
		}
	}

	_ = cs.Close()
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	// Reopen and resume after ev1 -> must replay ev2.
	db2, mgr2 := openChangeStreamTestManager(t, dir)
	defer func() {
		_ = mgr2.Close()
		_ = db2.Close()
	}()
	tok1 := ev1.Token
	resumed, err := mgr2.Watch(context.Background(), WatchOptions{
		Collection:  "persist_retained",
		ResumeAfter: &tok1,
	})
	if err != nil {
		t.Fatalf("Watch ResumeAfter: %v", err)
	}
	defer func() { _ = resumed.Close() }()
	replayed := nextChangeEventWithTimeout(t, resumed, 2*time.Second)
	if string(replayed.DocumentID) != "k2" {
		t.Fatalf("replayed id=%q, want k2", string(replayed.DocumentID))
	}
}

func TestChangeStream_LoadPersistedRejectsCorruptEventAndPropagatesOnOpen(t *testing.T) {
	dir := t.TempDir()
	db, mgr := openChangeStreamTestManager(t, dir)
	if err := mgr.EnableChangeStreamHistory(64); err != nil {
		t.Fatalf("EnableChangeStreamHistory: %v", err)
	}
	col := mustCreateAndOpenCollection(t, mgr, "corrupt_ev")
	if _, err := col.Insert([]byte("c1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	// Inject a malformed event JSON record into system KV.
	badTok := ChangeResumeToken{LSN: 999999, OpIndex: 0}
	if err := db.ApplySystemOps([]backenddb.SystemKVOp{{
		Key:   changeStreamEventKey(badTok),
		Value: []byte("{not-valid-json"),
	}}, true); err != nil {
		t.Fatalf("ApplySystemOps: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	// Reopen: restoreChangeStreamHistoryOnOpen must surface the corruption via initializationError.
	db2, mgr2 := openChangeStreamTestManager(t, dir)
	defer func() {
		_ = mgr2.Close()
		_ = db2.Close()
	}()
	if _, err := mgr2.Watch(context.Background(), WatchOptions{Collection: "corrupt_ev"}); err == nil {
		t.Fatal("expected Watch on reopened manager with corrupt durable change stream history to fail, got nil")
	}
}

func TestChangeStream_CloseWithoutDurableHistoryRecordsLossBoundary(t *testing.T) {
	dir := t.TempDir()
	db, mgr := openChangeStreamTestManager(t, dir)
	col := mustCreateAndOpenCollection(t, mgr, "ephemeral_close")

	// Do NOT call EnableChangeStreamHistory.
	cs, err := mgr.Watch(context.Background(), WatchOptions{Collection: "ephemeral_close"})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	if _, err := col.Insert([]byte("e1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("Insert e1: %v", err)
	}
	ev1 := nextChangeEventWithTimeout(t, cs, 2*time.Second)
	// Close manager while watcher is still open and HistoryPersist == false.
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	// Reopen, write e2 before Watch, then attempt to resume after ev1.
	// Must fail closed with ErrChangeStreamHistoryLost rather than silently skipping e2.
	db2, mgr2 := openChangeStreamTestManager(t, dir)
	defer func() {
		_ = mgr2.Close()
		_ = db2.Close()
	}()
	col2, err := mgr2.OpenCollection("ephemeral_close")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col2.Insert([]byte("e2"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("Insert e2: %v", err)
	}
	tok1 := ev1.Token
	if _, err := mgr2.Watch(context.Background(), WatchOptions{
		Collection:  "ephemeral_close",
		ResumeAfter: &tok1,
	}); !errors.Is(err, ErrChangeStreamHistoryLost) {
		t.Fatalf("Watch ResumeAfter after ephemeral close err=%v, want ErrChangeStreamHistoryLost", err)
	}
}

func TestChangeStream_InsertOneBufferedDelegatedEmitsOnce(t *testing.T) {
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "bson_once",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatBSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("bson_once")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	cs, err := mgr.Watch(context.Background(), WatchOptions{Collection: "bson_once"})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = cs.Close() }()

	emptyBSON := []byte{5, 0, 0, 0, 0}
	if _, err := col.Insert([]byte("t1"), emptyBSON); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	ev1 := nextChangeEventWithTimeout(t, cs, 2*time.Second)
	if ev1.OperationType != ChangeOpInsert || string(ev1.DocumentID) != "t1" {
		t.Fatalf("ev1 got op=%q id=%q, want insert/t1", ev1.OperationType, string(ev1.DocumentID))
	}
	if ev2, ok, err := cs.TryNext(); err != nil || ok {
		t.Fatalf("expected exactly 1 insert event, got duplicate ok=%v ev=%+v err=%v", ok, ev2, err)
	}
}

func TestChangeStream_DeleteBatchPopulatesDeletedIDsOnBufferedIndexedPath(t *testing.T) {
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "buf_idx_del",
		Options: CollectionOptions{
			BufferedIndexedWrites: true,
		},
		Indexes: []IndexDefinition{{
			Name:      "idx_v",
			Field:     "v",
			ValueType: IndexValueInt64,
		}},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("buf_idx_del")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("d1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("Insert d1: %v", err)
	}
	if _, err := col.Insert([]byte("d2"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("Insert d2: %v", err)
	}

	cs, err := mgr.Watch(context.Background(), WatchOptions{Collection: "buf_idx_del"})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = cs.Close() }()

	deleted, err := col.DeleteBatch([][]byte{[]byte("d1"), []byte("missing"), []byte("d2")})
	if err != nil {
		t.Fatalf("DeleteBatch: %v", err)
	}
	if deleted != 2 {
		t.Fatalf("deleted=%d, want 2", deleted)
	}

	ev1 := nextChangeEventWithTimeout(t, cs, 2*time.Second)
	ev2 := nextChangeEventWithTimeout(t, cs, 2*time.Second)
	got := []string{string(ev1.DocumentID), string(ev2.DocumentID)}
	if ev1.OperationType != ChangeOpDelete || ev2.OperationType != ChangeOpDelete {
		t.Fatalf("unexpected ops: %q, %q", ev1.OperationType, ev2.OperationType)
	}
	if !(got[0] == "d1" && got[1] == "d2") && !(got[0] == "d2" && got[1] == "d1") {
		t.Fatalf("deleted IDs=%v, want [d1 d2]", got)
	}
}

func TestChangeStream_UpdateCallbackWritesOtherCollectionNoDeadlock(t *testing.T) {
	dir := t.TempDir()
	db, mgr := openChangeStreamTestManager(t, dir)
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()
	colA := mustCreateAndOpenCollection(t, mgr, "cb_a")
	colB := mustCreateAndOpenCollection(t, mgr, "cb_b")
	if _, err := colA.Insert([]byte("a1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("Insert a1: %v", err)
	}
	if _, err := colA.Insert([]byte("a2"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("Insert a2: %v", err)
	}

	cs, err := mgr.Watch(context.Background(), WatchOptions{})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = cs.Close() }()

	done := make(chan error, 1)
	go func() {
		_, _, err := colA.Update([]byte("a1"), func(cur []byte) ([]byte, bool, error) {
			if _, insErr := colB.Insert([]byte("b1"), []byte(`{"from":"update"}`)); insErr != nil {
				return nil, false, insErr
			}
			return []byte(`{"v":10}`), true, nil
		})
		if err != nil {
			done <- err
			return
		}
		_, err = colA.DeleteDocumentIf([]byte("a2"), func(cur []byte) (bool, error) {
			if _, insErr := colB.Insert([]byte("b2"), []byte(`{"from":"delete_if"}`)); insErr != nil {
				return false, insErr
			}
			return true, nil
		})
		done <- err
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("callback mutations failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("deadlock detected while executing Update / DeleteDocumentIf callback writing to another collection")
	}

	ev1 := nextChangeEventWithTimeout(t, cs, 2*time.Second)
	ev2 := nextChangeEventWithTimeout(t, cs, 2*time.Second)
	ev3 := nextChangeEventWithTimeout(t, cs, 2*time.Second)
	ev4 := nextChangeEventWithTimeout(t, cs, 2*time.Second)
	if ev1.Collection != "cb_b" || string(ev1.DocumentID) != "b1" {
		t.Fatalf("ev1=%s/%s, want cb_b/b1", ev1.Collection, string(ev1.DocumentID))
	}
	if ev2.Collection != "cb_a" || string(ev2.DocumentID) != "a1" || ev2.OperationType != ChangeOpUpdate {
		t.Fatalf("ev2=%s/%s/%s, want cb_a/a1/update", ev2.Collection, string(ev2.DocumentID), ev2.OperationType)
	}
	if ev3.Collection != "cb_b" || string(ev3.DocumentID) != "b2" {
		t.Fatalf("ev3=%s/%s, want cb_b/b2", ev3.Collection, string(ev3.DocumentID))
	}
	if ev4.Collection != "cb_a" || string(ev4.DocumentID) != "a2" || ev4.OperationType != ChangeOpDelete {
		t.Fatalf("ev4=%s/%s/%s, want cb_a/a2/delete", ev4.Collection, string(ev4.DocumentID), ev4.OperationType)
	}
}

func TestChangeStream_EvictsPersistedRecordsEvenWhenHistoryPersistDisabled(t *testing.T) {
	dir := t.TempDir()
	db, mgr := openChangeStreamTestManager(t, dir)
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()
	if err := mgr.EnableChangeStreamHistory(2); err != nil {
		t.Fatalf("EnableChangeStreamHistory: %v", err)
	}
	col := mustCreateAndOpenCollection(t, mgr, "evict_kv")
	cs, err := mgr.Watch(context.Background(), WatchOptions{Collection: "evict_kv"})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = cs.Close() }()

	if _, err := col.Insert([]byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("Insert k1: %v", err)
	}
	ev1 := nextChangeEventWithTimeout(t, cs, 2*time.Second)
	if _, err := col.Insert([]byte("k2"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("Insert k2: %v", err)
	}
	_ = nextChangeEventWithTimeout(t, cs, 2*time.Second)

	// Confirm k1 is persisted in system KV.
	if raw, err := db.GetSystem(changeStreamEventKey(ev1.Token)); err != nil || len(raw) == 0 {
		t.Fatalf("expected k1 persisted in KV, got len=%d err=%v", len(raw), err)
	}

	// Simulate close-time-only retention mode (historyPersist=false) while persisted records exist.
	hub := mgr.getChangeStreamHub()
	hub.mu.Lock()
	hub.historyPersist = false
	hub.mu.Unlock()

	// Insert k3: evicts k1 from bounded history (maxHistory=2). k1 must be deleted from system KV.
	if _, err := col.Insert([]byte("k3"), []byte(`{"v":3}`)); err != nil {
		t.Fatalf("Insert k3: %v", err)
	}
	_ = nextChangeEventWithTimeout(t, cs, 2*time.Second)

	if raw, err := db.GetSystem(changeStreamEventKey(ev1.Token)); err == nil && len(raw) > 0 {
		t.Fatalf("expected evicted persisted event k1 to be deleted from system KV even when historyPersist=false")
	}
}

func TestChangeStream_ConcurrentUpdateBatchAndDropNoDeadlock(t *testing.T) {
	db, mgr := openChangeStreamTestManager(t, t.TempDir())
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()
	const colName = "cs_drop_race"
	cs, err := mgr.Watch(context.Background(), WatchOptions{Collection: colName, BufferSize: 4096})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = cs.Close() }()

	col := mustCreateAndOpenCollection(t, mgr, colName)
	if _, err := col.Insert([]byte("k1"), []byte(`{"v":0}`)); err != nil {
		t.Fatalf("Insert seed: %v", err)
	}

	stop := make(chan struct{})
	var colMu sync.RWMutex
	curCol := col
	var wg sync.WaitGroup

	// Drainer so the change-stream buffer never overflows during stress.
	drainDone := make(chan struct{})
	go func() {
		defer close(drainDone)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() {
			<-stop
			cancel()
		}()
		for {
			if _, err := cs.Next(ctx); err != nil {
				return
			}
		}
	}()

	// Concurrent UpdateBatch workers holding schemaMu.RLock across callbacks and commit.
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				colMu.RLock()
				c := curCol
				colMu.RUnlock()
				payload := []byte(fmt.Sprintf(`{"w":%d,"i":%d}`, worker, i))
				_, _ = c.UpdateBatch([]UpdateBatchItem{{
					DocumentID: []byte("k1"),
					Update: func(cur []byte) ([]byte, bool, error) {
						return payload, true, nil
					},
				}})
			}
		}(w)
	}

	// Concurrent DropCollection + recreate loop acquiring schemaMu.Lock.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			_, _ = mgr.DropCollection(colName)
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: colName}); err == nil {
				if reopened, err := mgr.OpenCollection(colName); err == nil {
					_, _ = reopened.Insert([]byte("k1"), []byte(`{"v":0}`))
					colMu.Lock()
					curCol = reopened
					colMu.Unlock()
				}
			}
		}
		close(stop)
	}()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("deadlock detected between concurrent UpdateBatch and DropCollection")
	}
	<-drainDone
}

func TestChangeStream_PausedUpdateCallbackEmitsAfterWatchOpens(t *testing.T) {
	run := func(t *testing.T, native bool) {
		var (
			mgr     *CollectionManager
			cleanup func()
		)
		if native {
			opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, t.TempDir())
			opts.MemtableMode = "cow_btree"
			opts.FlushThreshold = 1 << 30
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1
			owner, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("treedb.Open: %v", err)
			}
			backend, err := owner.NativeSemanticBackend()
			if err != nil {
				_ = owner.Close()
				t.Fatalf("NativeSemanticBackend: %v", err)
			}
			mgr = NewCollectionManager(backend)
			cleanup = func() {
				_ = mgr.Close()
				_ = owner.Close()
			}
		} else {
			db, m := openChangeStreamTestManager(t, t.TempDir())
			mgr = m
			cleanup = func() {
				_ = mgr.Close()
				_ = db.Close()
			}
		}
		defer cleanup()

		const colName = "paused_cb_watch"
		col := mustCreateAndOpenCollection(t, mgr, colName)
		if _, err := col.Insert([]byte("k1"), []byte(`{"v":1}`)); err != nil {
			t.Fatalf("Insert seed: %v", err)
		}
		if mgr.changeStreamEnabled() {
			t.Fatal("expected changeStreamActive=false before Watch")
		}

		inCallback := make(chan struct{})
		releaseCallback := make(chan struct{})
		var cbOnce sync.Once
		type updateResult struct {
			matched  bool
			modified bool
			err      error
		}
		updateDone := make(chan updateResult, 1)
		go func() {
			m, mod, err := col.Update([]byte("k1"), func(cur []byte) ([]byte, bool, error) {
				cbOnce.Do(func() { close(inCallback) })
				<-releaseCallback
				return []byte(`{"v":2}`), true, nil
			})
			updateDone <- updateResult{matched: m, modified: mod, err: err}
		}()

		select {
		case <-inCallback:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for Update callback to start")
		}

		watchDone := make(chan struct{})
		var (
			cs       *ChangeStream
			watchErr error
		)
		go func() {
			cs, watchErr = mgr.Watch(context.Background(), WatchOptions{Collection: colName})
			close(watchDone)
		}()
		select {
		case <-watchDone:
		case <-time.After(5 * time.Second):
			close(releaseCallback)
			t.Fatal("Watch deadlocked while Update callback was paused")
		}
		if watchErr != nil {
			close(releaseCallback)
			t.Fatalf("Watch: %v", watchErr)
		}
		defer func() { _ = cs.Close() }()

		close(releaseCallback)

		select {
		case res := <-updateDone:
			if res.err != nil || !res.matched || !res.modified {
				t.Fatalf("Update failed: matched=%v modified=%v err=%v", res.matched, res.modified, res.err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for Update to finish")
		}

		ev := nextChangeEventWithTimeout(t, cs, 2*time.Second)
		if ev.OperationType != ChangeOpUpdate || ev.Collection != colName || string(ev.DocumentID) != "k1" {
			t.Fatalf("unexpected event: %+v", ev)
		}

		// Verify the event is also retained in replay history.
		hub := mgr.getChangeStreamHub()
		hub.mu.Lock()
		foundInHistory := false
		for i := 0; i < hub.historyLen(); i++ {
			h := hub.historyAt(i)
			if h.Token == ev.Token && h.OperationType == ChangeOpUpdate && h.Collection == colName && string(h.DocumentID) == "k1" {
				foundInHistory = true
				break
			}
		}
		hub.mu.Unlock()
		if !foundInHistory {
			t.Fatalf("expected committed update event %+v to be retained in replay history", ev.Token)
		}
	}

	t.Run("legacy", func(t *testing.T) { run(t, false) })
	t.Run("native", func(t *testing.T) { run(t, true) })
}

func TestChangeStream_NativeVectorIndexConcurrentInsertAndUpdateNoDeadlock(t *testing.T) {
	opts := nativeTypedGroupOptions(t.TempDir())
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = owner.Close() }()
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	const colName = "vec_cs_concurrent"
	meta := &CollectionMeta{}
	if err := json.Unmarshal([]byte(fmt.Sprintf(`{
		"name": "vec_cs_concurrent",
		"options": {
			"primary_layout": "row",
			"column_sidecars": {
				"columns": [{
					"name": "embedding",
					"path": "embedding",
					"value_type": "float32_vector",
					"vector_dims": 2,
					"owner": %q
				}]
			}
		},
		"vector_indexes": [{
			"name": "vec",
			"field": "embedding",
			"dimensions": 2,
			"metric": "cosine",
			"strategy": "column_graph"
		}]
	}`, TypedStorageOwnerColumnPart)), meta); err != nil {
		t.Fatalf("unmarshal CollectionMeta: %v", err)
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const seedCount = 4
	for i := 0; i < seedCount; i++ {
		id := []byte(fmt.Sprintf("seed-%d", i))
		doc := []byte(`{"embedding":[1,0],"v":0}`)
		if _, err := col.Insert(id, doc); err != nil {
			t.Fatalf("seed Insert(%s): %v", id, err)
		}
	}

	cs, err := mgr.Watch(context.Background(), WatchOptions{
		Collection: colName,
		BufferSize: 512,
	})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = cs.Close() }()

	// Phase 1: deterministic AB-BA lock-order check between Update (holds
	// vectorDDLMutationMu before acquiring changeStreamCommitMu) and Insert.
	inUpdate := make(chan struct{})
	var inUpdateOnce sync.Once
	updateErrCh := make(chan error, 1)
	insertErrCh := make(chan error, 1)

	go func() {
		matched, modified, err := col.Update([]byte("seed-0"), func(cur []byte) ([]byte, bool, error) {
			inUpdateOnce.Do(func() { close(inUpdate) })
			time.Sleep(25 * time.Millisecond)
			return []byte(`{"embedding":[1,0],"v":1}`), true, nil
		})
		if err != nil {
			updateErrCh <- err
			return
		}
		if !matched || !modified {
			updateErrCh <- fmt.Errorf("expected matched+modified, got matched=%v modified=%v", matched, modified)
			return
		}
		updateErrCh <- nil
	}()

	select {
	case <-inUpdate:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Update callback to start")
	}

	go func() {
		_, err := col.Insert([]byte("det-ins"), []byte(`{"embedding":[0,1],"v":1}`))
		insertErrCh <- err
	}()

	deadline := time.After(5 * time.Second)
	select {
	case err := <-updateErrCh:
		if err != nil {
			t.Fatalf("Phase 1 Update: %v", err)
		}
	case <-deadline:
		t.Fatal("deadlock detected: Phase 1 Update timed out while concurrent Insert ran")
	}
	select {
	case err := <-insertErrCh:
		if err != nil {
			t.Fatalf("Phase 1 Insert: %v", err)
		}
	case <-deadline:
		t.Fatal("deadlock detected: Phase 1 Insert timed out while concurrent Update ran")
	}

	// Phase 2: concurrent Insert, InsertBatch, Update, and UpdateBatch under -race.
	const (
		singleInserts = 12
		batchRounds   = 6
		batchSize     = 3
		singleUpdates = 12
		batchUpdates  = 6
	)
	expectedInserts := 1 + singleInserts + batchRounds*batchSize
	expectedUpdates := 1 + singleUpdates + batchUpdates*2

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	wg.Add(4)

	go func() {
		defer wg.Done()
		for i := 0; i < singleInserts; i++ {
			id := []byte(fmt.Sprintf("ins-%d", i))
			doc := []byte(fmt.Sprintf(`{"embedding":[1,0],"v":%d}`, i))
			if _, err := col.Insert(id, doc); err != nil {
				errCh <- fmt.Errorf("Insert %s: %w", id, err)
				return
			}
		}
	}()

	go func() {
		defer wg.Done()
		for r := 0; r < batchRounds; r++ {
			ids := make([][]byte, batchSize)
			docs := make([][]byte, batchSize)
			for j := 0; j < batchSize; j++ {
				ids[j] = []byte(fmt.Sprintf("bins-%d-%d", r, j))
				docs[j] = []byte(fmt.Sprintf(`{"embedding":[0,1],"v":%d}`, r*batchSize+j))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				errCh <- fmt.Errorf("InsertBatch round %d: %w", r, err)
				return
			}
		}
	}()

	go func() {
		defer wg.Done()
		for i := 0; i < singleUpdates; i++ {
			id := []byte(fmt.Sprintf("seed-%d", i%2))
			v := i + 10
			matched, modified, err := col.Update(id, func(cur []byte) ([]byte, bool, error) {
				return []byte(fmt.Sprintf(`{"embedding":[1,0],"v":%d}`, v)), true, nil
			})
			if err != nil {
				errCh <- fmt.Errorf("Update %s: %w", id, err)
				return
			}
			if !matched || !modified {
				errCh <- fmt.Errorf("Update %s: matched=%v modified=%v", id, matched, modified)
				return
			}
		}
	}()

	go func() {
		defer wg.Done()
		for i := 0; i < batchUpdates; i++ {
			v := i + 100
			items := []UpdateBatchItem{
				{
					DocumentID: []byte("seed-2"),
					Update: func(cur []byte) ([]byte, bool, error) {
						return []byte(fmt.Sprintf(`{"embedding":[0,1],"v":%d}`, v)), true, nil
					},
				},
				{
					DocumentID: []byte("seed-3"),
					Update: func(cur []byte) ([]byte, bool, error) {
						return []byte(fmt.Sprintf(`{"embedding":[0,1],"v":%d}`, v)), true, nil
					},
				},
			}
			res, err := col.UpdateBatch(items)
			if err != nil {
				errCh <- fmt.Errorf("UpdateBatch round %d: %w", i, err)
				return
			}
			if len(res) != 2 || !res[0].Modified || !res[1].Modified {
				errCh <- fmt.Errorf("UpdateBatch round %d unexpected results: %+v", i, res)
				return
			}
		}
	}()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("deadlock detected: concurrent Insert/InsertBatch/Update/UpdateBatch timed out")
	}
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	gotInserts := 0
	gotUpdates := 0
	totalExpected := expectedInserts + expectedUpdates
	for i := 0; i < totalExpected; i++ {
		ev := nextChangeEventWithTimeout(t, cs, 2*time.Second)
		if ev.Collection != colName {
			t.Fatalf("event %d: unexpected collection %q", i, ev.Collection)
		}
		switch ev.OperationType {
		case ChangeOpInsert:
			gotInserts++
		case ChangeOpUpdate:
			gotUpdates++
		default:
			t.Fatalf("event %d: unexpected op %q", i, ev.OperationType)
		}
	}
	if gotInserts != expectedInserts || gotUpdates != expectedUpdates {
		t.Fatalf("event count mismatch: inserts=%d (want %d), updates=%d (want %d)",
			gotInserts, expectedInserts, gotUpdates, expectedUpdates)
	}
}

func copyDirExcludingLocks(t *testing.T, srcDir, dstDir string) {
	t.Helper()
	err := filepath.Walk(srcDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(srcDir, path)
		if err != nil {
			return err
		}
		name := info.Name()
		if name == "LOCK" || name == "INIT.LOCK" || strings.HasSuffix(name, ".lock") {
			return nil
		}
		dst := filepath.Join(dstDir, rel)
		if info.IsDir() {
			return os.MkdirAll(dst, 0o755)
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		defer func() { _ = in.Close() }()
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return err
		}
		out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, info.Mode())
		if err != nil {
			return err
		}
		if _, err := io.Copy(out, in); err != nil {
			_ = out.Close()
			return err
		}
		return out.Close()
	})
	if err != nil {
		t.Fatalf("copyDirExcludingLocks(%q -> %q): %v", srcDir, dstDir, err)
	}
}

func TestChangeStream_CommandWALCrashRecoveryInvalidatesResumeHistory(t *testing.T) {
	openNative := func(t *testing.T, dir string) (*treedb.DB, *CollectionManager) {
		t.Helper()
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
		opts.MemtableMode = "cow_btree"
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open(%q): %v", dir, err)
		}
		handle, err := owner.NativeSemanticBackend()
		if err != nil {
			_ = owner.Close()
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		return owner, NewCollectionManager(handle)
	}

	t.Run("NormalCloseAndReopenWithNonEventWALFrame", func(t *testing.T) {
		dir := t.TempDir()
		owner, mgr := openNative(t, dir)
		closed1 := false
		defer func() {
			if !closed1 {
				_ = mgr.Close()
				_ = owner.Close()
			}
		}()
		if err := mgr.EnableChangeStreamHistory(64); err != nil {
			t.Fatalf("EnableChangeStreamHistory: %v", err)
		}
		col := mustCreateAndOpenCollection(t, mgr, "items")
		w0, err := mgr.Watch(context.Background(), WatchOptions{Collection: "items"})
		if err != nil {
			t.Fatalf("Watch: %v", err)
		}
		if _, err := col.Insert([]byte("a"), []byte(`{"_id":"a","v":1}`)); err != nil {
			t.Fatalf("Insert a: %v", err)
		}
		evA := nextChangeEventWithTimeout(t, w0, 2*time.Second)
		tokA := evA.Token
		if err := owner.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		if _, err := col.Insert([]byte("b"), []byte(`{"_id":"b","v":2}`)); err != nil {
			t.Fatalf("Insert b: %v", err)
		}
		evB := nextChangeEventWithTimeout(t, w0, 2*time.Second)
		if string(evB.DocumentID) != "b" {
			t.Fatalf("expected b, got %q", evB.DocumentID)
		}
		// Non-event catalog WAL frame before clean Close must not trigger false-positive invalidation.
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "other"}); err != nil {
			t.Fatalf("CreateCollection other: %v", err)
		}
		if err := w0.Close(); err != nil {
			t.Fatalf("Close watcher: %v", err)
		}
		closed1 = true
		if err := mgr.Close(); err != nil {
			t.Fatalf("Close manager: %v", err)
		}
		if err := owner.Close(); err != nil {
			t.Fatalf("Close owner: %v", err)
		}

		owner2, mgr2 := openNative(t, dir)
		defer func() {
			_ = mgr2.Close()
			_ = owner2.Close()
		}()
		w1, err := mgr2.Watch(context.Background(), WatchOptions{
			Collection:  "items",
			ResumeAfter: &tokA,
		})
		if err != nil {
			t.Fatalf("Watch after normal reopen failed: %v", err)
		}
		defer func() { _ = w1.Close() }()
		evReplay := nextChangeEventWithTimeout(t, w1, 2*time.Second)
		if string(evReplay.DocumentID) != "b" || evReplay.OperationType != ChangeOpInsert {
			t.Fatalf("reopen replay got (%s, %q), want (insert, b)", evReplay.OperationType, evReplay.DocumentID)
		}
	})

	t.Run("CrashAfterWALWithoutPersistedChangeStreamMetaFailsClosed", func(t *testing.T) {
		dir := t.TempDir()

		owner, mgr := openNative(t, dir)
		closed1 := false
		defer func() {
			if !closed1 {
				_ = mgr.Close()
				_ = owner.Close()
			}
		}()
		if err := mgr.EnableChangeStreamHistory(64); err != nil {
			t.Fatalf("EnableChangeStreamHistory: %v", err)
		}
		col := mustCreateAndOpenCollection(t, mgr, "items")
		w0, err := mgr.Watch(context.Background(), WatchOptions{Collection: "items"})
		if err != nil {
			t.Fatalf("Watch: %v", err)
		}
		if _, err := col.Insert([]byte("a"), []byte(`{"_id":"a","v":1}`)); err != nil {
			t.Fatalf("Insert a: %v", err)
		}
		evA := nextChangeEventWithTimeout(t, w0, 2*time.Second)
		tokA := evA.Token
		if err := w0.Close(); err != nil {
			t.Fatalf("Close watcher: %v", err)
		}
		if err := owner.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}

		// Capture index.db at Checkpoint(A) (collections/changestream/meta stops at A).
		indexPath := filepath.Join(dir, "index.db")
		savedIndex, err := os.ReadFile(indexPath)
		if err != nil {
			t.Fatalf("ReadFile index.db at A: %v", err)
		}

		// Commit B (appends and syncs B into Command WAL on disk).
		if _, err := col.Insert([]byte("b"), []byte(`{"_id":"b","v":2}`)); err != nil {
			t.Fatalf("Insert b: %v", err)
		}

		// Snapshot WAL segments containing B before Close checkpoints/truncates them.
		walBackup := t.TempDir()
		copyDirExcludingLocks(t, backenddb.WALDirPath(dir), walBackup)

		closed1 = true
		_ = mgr.Close()
		_ = owner.Close()

		// Restore index.db in-place (preserving leaf_vlog physical identities) and restore
		// the Command WAL segments containing B to reproduce an abrupt crash after B's
		// WAL frame was synced and before change-stream meta persisted B.
		if err := os.WriteFile(indexPath, savedIndex, 0o600); err != nil {
			t.Fatalf("WriteFile index.db: %v", err)
		}
		walDir := backenddb.WALDirPath(dir)
		if err := os.RemoveAll(walDir); err != nil {
			t.Fatalf("RemoveAll walDir: %v", err)
		}
		copyDirExcludingLocks(t, walBackup, walDir)

		// Reopen crashed state: Command WAL recovery must replay B into items,
		// and change-stream reopen must detect the WAL/meta LSN divergence and fail closed.
		owner2, mgr2 := openNative(t, dir)
		col2, err := mgr2.OpenCollection("items")
		if err != nil {
			_ = mgr2.Close()
			_ = owner2.Close()
			t.Fatalf("OpenCollection items after crash recovery: %v", err)
		}
		if gotB, err := col2.Get([]byte("b")); err != nil || len(gotB) == 0 {
			_ = mgr2.Close()
			_ = owner2.Close()
			t.Fatalf("expected b to be recovered from Command WAL: len=%d err=%v", len(gotB), err)
		}

		if wLost, err := mgr2.Watch(context.Background(), WatchOptions{
			Collection:  "items",
			ResumeAfter: &tokA,
		}); !errors.Is(err, ErrChangeStreamHistoryLost) {
			if wLost != nil {
				_ = wLost.Close()
			}
			_ = mgr2.Close()
			_ = owner2.Close()
			t.Fatalf("Watch(ResumeAfter: tokA) after crash recovery err=%v, want ErrChangeStreamHistoryLost", err)
		}

		// Post-recovery mutations must still be captured and resumable from new tokens.
		wLive, err := mgr2.Watch(context.Background(), WatchOptions{Collection: "items"})
		if err != nil {
			_ = mgr2.Close()
			_ = owner2.Close()
			t.Fatalf("Watch live after crash recovery: %v", err)
		}
		if _, err := col2.Insert([]byte("c"), []byte(`{"_id":"c","v":3}`)); err != nil {
			_ = wLive.Close()
			_ = mgr2.Close()
			_ = owner2.Close()
			t.Fatalf("Insert c after crash recovery: %v", err)
		}
		evC := nextChangeEventWithTimeout(t, wLive, 2*time.Second)
		if string(evC.DocumentID) != "c" || evC.Token.Compare(tokA) <= 0 {
			_ = wLive.Close()
			_ = mgr2.Close()
			_ = owner2.Close()
			t.Fatalf("post-recovery event got (%q, %+v), want c with token > %+v", evC.DocumentID, evC.Token, tokA)
		}
		_ = wLive.Close()
		_ = mgr2.Close()
		_ = owner2.Close()

		// Reopening again must still reject tokA (loss boundary was durably persisted).
		owner3, mgr3 := openNative(t, dir)
		defer func() {
			_ = mgr3.Close()
			_ = owner3.Close()
		}()
		if wLost2, err := mgr3.Watch(context.Background(), WatchOptions{
			Collection:  "items",
			ResumeAfter: &tokA,
		}); !errors.Is(err, ErrChangeStreamHistoryLost) {
			if wLost2 != nil {
				_ = wLost2.Close()
			}
			t.Fatalf("Watch(ResumeAfter: tokA) on second reopen err=%v, want ErrChangeStreamHistoryLost", err)
		}
	})
}

func TestChangeStream_NativeTypedBatchInsertAndReplace(t *testing.T) {
	opts := nativeTypedGroupOptions(t.TempDir())
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = owner.Close() }()
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	if err := mgr.EnableChangeStreamHistory(64); err != nil {
		t.Fatalf("EnableChangeStreamHistory: %v", err)
	}

	const colName = "typed_cs_batch"
	meta := &CollectionMeta{}
	if err := json.Unmarshal([]byte(fmt.Sprintf(`{
		"name": %q,
		"options": {
			"primary_layout": "column_shredded",
			"column_store": {
				"enabled": true,
				"retained_payload": %q,
				"retained_payload_encoding": %q,
				"columns": [{
					"name": "tag",
					"path": "tag",
					"value_type": "string",
					"owner": %q
				}]
			}
		}
	}`, colName, ColumnRetainedPayloadNonColumn, ColumnRetainedPayloadEncodingJSON, TypedStorageOwnerRowAsset)), meta); err != nil {
		t.Fatalf("unmarshal CollectionMeta: %v", err)
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	w, err := mgr.Watch(context.Background(), WatchOptions{Collection: colName})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = w.Close() }()

	// 1. InsertTypedBatchWithStats
	_, _, err = col.InsertTypedBatchWithStats(
		[][]byte{[]byte("d1"), []byte("d2")},
		[][]byte{[]byte(`{"id":"d1","n":1}`), []byte(`{"id":"d2","n":2}`)},
		[]TypedColumnBatch{{Name: "tag", Strings: []string{"alpha", "beta"}}},
	)
	if err != nil {
		t.Fatalf("InsertTypedBatchWithStats: %v", err)
	}
	ev1 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	ev2 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	if ev1.OperationType != ChangeOpInsert || string(ev1.DocumentID) != "d1" {
		t.Fatalf("ev1 got (%s, %q), want (insert, d1)", ev1.OperationType, ev1.DocumentID)
	}
	if ev2.OperationType != ChangeOpInsert || string(ev2.DocumentID) != "d2" {
		t.Fatalf("ev2 got (%s, %q), want (insert, d2)", ev2.OperationType, ev2.DocumentID)
	}
	assertTypedChangeEventMatchesGet(t, col, ev1, "alpha", 1)
	assertTypedChangeEventMatchesGet(t, col, ev2, "beta", 2)
	tok1 := ev1.Token

	// 2. ReplaceTypedBatch (modify d1, leave d2 unchanged -> only d1 should emit)
	results, err := col.ReplaceTypedBatch(
		[][]byte{[]byte("d1"), []byte("d2")},
		[][]byte{[]byte(`{"id":"d1","n":10}`), []byte(`{"id":"d2","n":2}`)},
		[]TypedColumnBatch{{Name: "tag", Strings: []string{"alpha2", "beta"}}},
	)
	if err != nil {
		t.Fatalf("ReplaceTypedBatch: %v", err)
	}
	if len(results) != 2 || !results[0].Modified || results[1].Modified {
		t.Fatalf("unexpected ReplaceTypedBatch results: %+v", results)
	}
	ev3 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	if ev3.OperationType != ChangeOpReplace || string(ev3.DocumentID) != "d1" {
		t.Fatalf("ev3 got (%s, %q), want (replace, d1)", ev3.OperationType, ev3.DocumentID)
	}
	assertTypedChangeEventMatchesGet(t, col, ev3, "alpha2", 10)

	// 3. ReplaceTypedSourceByID (delete d2, replace d1, insert d3)
	matched, err := col.ReplaceTypedSourceByID(
		[][]byte{[]byte("d1"), []byte("d2")},
		[][]byte{[]byte("d1"), []byte("d3")},
		[][]byte{[]byte(`{"id":"d1","n":11}`), []byte(`{"id":"d3","n":3}`)},
		[]TypedColumnBatch{{Name: "tag", Strings: []string{"alpha3", "gamma"}}},
	)
	if err != nil {
		t.Fatalf("ReplaceTypedSourceByID: %v", err)
	}
	if matched != 2 {
		t.Fatalf("ReplaceTypedSourceByID matched=%d, want 2", matched)
	}
	ev4 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	ev5 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	ev6 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	if ev4.OperationType != ChangeOpDelete || string(ev4.DocumentID) != "d2" {
		t.Fatalf("ev4 got (%s, %q), want (delete, d2)", ev4.OperationType, ev4.DocumentID)
	}
	if ev5.OperationType != ChangeOpReplace || string(ev5.DocumentID) != "d1" {
		t.Fatalf("ev5 got (%s, %q), want (replace, d1)", ev5.OperationType, ev5.DocumentID)
	}
	if ev6.OperationType != ChangeOpInsert || string(ev6.DocumentID) != "d3" {
		t.Fatalf("ev6 got (%s, %q), want (insert, d3)", ev6.OperationType, ev6.DocumentID)
	}
	assertTypedChangeEventMatchesGet(t, col, ev5, "alpha3", 11)
	assertTypedChangeEventMatchesGet(t, col, ev6, "gamma", 3)

	// 4. UpsertTypedBatch (leave d1 equal, replace d3, insert d4)
	if _, err := col.UpsertTypedBatch(
		[][]byte{[]byte("d1"), []byte("d3"), []byte("d4")},
		[][]byte{[]byte(`{"id":"d1","n":11}`), []byte(`{"id":"d3","n":30}`), []byte(`{"id":"d4","n":4}`)},
		[]TypedColumnBatch{{Name: "tag", Strings: []string{"alpha3", "gamma2", "delta"}}},
	); err != nil {
		t.Fatalf("UpsertTypedBatch: %v", err)
	}
	ev7 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	ev8 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	if ev7.OperationType != ChangeOpReplace || string(ev7.DocumentID) != "d3" {
		t.Fatalf("ev7 got (%s, %q), want (replace, d3)", ev7.OperationType, ev7.DocumentID)
	}
	if ev8.OperationType != ChangeOpInsert || string(ev8.DocumentID) != "d4" {
		t.Fatalf("ev8 got (%s, %q), want (insert, d4)", ev8.OperationType, ev8.DocumentID)
	}
	assertTypedChangeEventMatchesGet(t, col, ev7, "gamma2", 30)
	assertTypedChangeEventMatchesGet(t, col, ev8, "delta", 4)

	// Verify ResumeAfter replay history matches the exact live sequence after d1.
	wReplay, err := mgr.Watch(context.Background(), WatchOptions{
		Collection:  colName,
		ResumeAfter: &tok1,
	})
	if err != nil {
		t.Fatalf("Watch(ResumeAfter: tok1): %v", err)
	}
	defer func() { _ = wReplay.Close() }()

	wantReplay := []struct {
		op ChangeOperationType
		id string
	}{
		{ChangeOpInsert, "d2"},
		{ChangeOpReplace, "d1"},
		{ChangeOpDelete, "d2"},
		{ChangeOpReplace, "d1"},
		{ChangeOpInsert, "d3"},
		{ChangeOpReplace, "d3"},
		{ChangeOpInsert, "d4"},
	}
	for i, want := range wantReplay {
		ev := nextChangeEventWithTimeout(t, wReplay, 2*time.Second)
		if ev.OperationType != want.op || string(ev.DocumentID) != want.id {
			t.Fatalf("replay[%d] got (%s, %q), want (%s, %q)", i, ev.OperationType, ev.DocumentID, want.op, want.id)
		}
	}
}

func assertTypedChangeEventMatchesGet(t *testing.T, col *Collection, ev ChangeEvent, wantTag string, wantN float64) {
	t.Helper()
	if len(ev.FullDocument) == 0 {
		t.Fatalf("event (%s, %q) has empty FullDocument", ev.OperationType, ev.DocumentID)
	}
	var got map[string]any
	if err := json.Unmarshal(ev.FullDocument, &got); err != nil {
		t.Fatalf("unmarshal FullDocument %q: %v", ev.FullDocument, err)
	}
	if got["id"] != string(ev.DocumentID) {
		t.Fatalf("event (%s, %q) FullDocument id=%v, want %q (doc=%s)", ev.OperationType, ev.DocumentID, got["id"], ev.DocumentID, ev.FullDocument)
	}
	if got["n"] != wantN {
		t.Fatalf("event (%s, %q) FullDocument n=%v, want %v (doc=%s)", ev.OperationType, ev.DocumentID, got["n"], wantN, ev.FullDocument)
	}
	if got["tag"] != wantTag {
		t.Fatalf("event (%s, %q) FullDocument tag=%v, want %q (doc=%s)", ev.OperationType, ev.DocumentID, got["tag"], wantTag, ev.FullDocument)
	}
	stored, err := col.Get(ev.DocumentID)
	if err != nil {
		t.Fatalf("col.Get(%q): %v", ev.DocumentID, err)
	}
	var want map[string]any
	if err := json.Unmarshal(stored, &want); err != nil {
		t.Fatalf("unmarshal col.Get(%q) %q: %v", ev.DocumentID, stored, err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("event (%s, %q) FullDocument=%s does not match col.Get=%s", ev.OperationType, ev.DocumentID, ev.FullDocument, stored)
	}
}

func TestChangeStream_PurgeExpiredTTLEmitsDeleteEvents(t *testing.T) {
	run := func(t *testing.T, native bool) {
		var (
			mgr     *CollectionManager
			cleanup func()
		)
		if native {
			opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, t.TempDir())
			opts.MemtableMode = "cow_btree"
			opts.FlushThreshold = 1 << 30
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1
			owner, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("treedb.Open: %v", err)
			}
			backend, err := owner.NativeSemanticBackend()
			if err != nil {
				_ = owner.Close()
				t.Fatalf("NativeSemanticBackend: %v", err)
			}
			mgr = NewCollectionManager(backend)
			cleanup = func() {
				_ = mgr.Close()
				_ = owner.Close()
			}
		} else {
			db, m := openChangeStreamTestManager(t, t.TempDir())
			mgr = m
			cleanup = func() {
				_ = mgr.Close()
				_ = db.Close()
			}
		}
		defer cleanup()

		if err := mgr.EnableChangeStreamHistory(64); err != nil {
			t.Fatalf("EnableChangeStreamHistory: %v", err)
		}

		expireSec := int64(60)
		collName := "app.ttl_events"
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: collName,
			Indexes: []IndexDefinition{{
				Name:               "ttl_created_at",
				Field:              "created_at",
				ValueType:          IndexValueInt64,
				ExpireAfterSeconds: &expireSec,
			}},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection(collName)
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if native && col.nativeJSON == nil {
			t.Fatal("expected native-backed collection")
		}
		if !native && col.nativeJSON != nil {
			t.Fatal("expected legacy-backed collection")
		}

		w, err := mgr.Watch(context.Background(), WatchOptions{Collection: collName})
		if err != nil {
			t.Fatalf("Watch: %v", err)
		}
		defer func() { _ = w.Close() }()

		now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
		expiredTS := now.Add(-120 * time.Second).Unix()
		freshTS := now.Add(-10 * time.Second).Unix()

		if _, err := col.Insert([]byte("exp1"), []byte(fmt.Sprintf(`{"_id":"exp1","created_at":%d}`, expiredTS))); err != nil {
			t.Fatalf("Insert exp1: %v", err)
		}
		if _, err := col.Insert([]byte("exp2"), []byte(fmt.Sprintf(`{"_id":"exp2","created_at":%d}`, expiredTS))); err != nil {
			t.Fatalf("Insert exp2: %v", err)
		}
		if _, err := col.Insert([]byte("keep1"), []byte(fmt.Sprintf(`{"_id":"keep1","created_at":%d}`, freshTS))); err != nil {
			t.Fatalf("Insert keep1: %v", err)
		}

		var afterInsertsTok ChangeResumeToken
		for i := 0; i < 3; i++ {
			ev := nextChangeEventWithTimeout(t, w, 2*time.Second)
			if ev.OperationType != ChangeOpInsert {
				t.Fatalf("insert[%d] got op=%s, want insert", i, ev.OperationType)
			}
			afterInsertsTok = ev.Token
		}

		stats, err := col.PurgeExpiredTTL(context.Background(), now, 0)
		if err != nil {
			t.Fatalf("PurgeExpiredTTL: %v", err)
		}
		if stats.DocsDeleted != 2 {
			t.Fatalf("PurgeExpiredTTL DocsDeleted=%d, want 2", stats.DocsDeleted)
		}

		liveDeletes := make([]ChangeEvent, 0, 2)
		gotIDs := make(map[string]bool, 2)
		for i := 0; i < 2; i++ {
			ev := nextChangeEventWithTimeout(t, w, 2*time.Second)
			if ev.OperationType != ChangeOpDelete {
				t.Fatalf("delete[%d] got op=%s, want delete (id=%q)", i, ev.OperationType, ev.DocumentID)
			}
			if ev.Collection != collName {
				t.Fatalf("delete[%d] got collection=%q, want %q", i, ev.Collection, collName)
			}
			liveDeletes = append(liveDeletes, ev)
			gotIDs[string(ev.DocumentID)] = true
		}
		if !gotIDs["exp1"] || !gotIDs["exp2"] || len(gotIDs) != 2 {
			t.Fatalf("unexpected TTL delete event IDs: %v", gotIDs)
		}

		// Verify replay history retains the exact same delete events after inserts.
		wReplay, err := mgr.Watch(context.Background(), WatchOptions{
			Collection:  collName,
			ResumeAfter: &afterInsertsTok,
		})
		if err != nil {
			t.Fatalf("Watch(ResumeAfter): %v", err)
		}
		defer func() { _ = wReplay.Close() }()

		for i, want := range liveDeletes {
			got := nextChangeEventWithTimeout(t, wReplay, 2*time.Second)
			if got.OperationType != ChangeOpDelete || string(got.DocumentID) != string(want.DocumentID) || got.Token != want.Token {
				t.Fatalf("replay[%d] got (%s, %q, %+v), want (%s, %q, %+v)",
					i, got.OperationType, got.DocumentID, got.Token,
					want.OperationType, want.DocumentID, want.Token)
			}
		}
	}

	t.Run("legacy", func(t *testing.T) { run(t, false) })
	t.Run("native", func(t *testing.T) { run(t, true) })
}

func TestChangeStream_LegacySourceReplacementWrites(t *testing.T) {
	db := openTypedMinimaDB(t, t.TempDir())
	mgr := NewCollectionManager(db)
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()

	if err := mgr.EnableChangeStreamHistory(64); err != nil {
		t.Fatalf("EnableChangeStreamHistory: %v", err)
	}

	const colName = "legacy_typed_source_cs"
	meta := &CollectionMeta{}
	if err := json.Unmarshal([]byte(fmt.Sprintf(`{
		"name": %q,
		"options": {
			"primary_layout": "column_shredded",
			"column_store": {
				"enabled": true,
				"retained_payload": "non-column",
				"retained_payload_encoding": "json",
				"columns": [{
					"name": "tag",
					"path": "tag",
					"value_type": "string",
					"owner": %q
				}]
			}
		}
	}`, colName, TypedStorageOwnerRowAsset)), meta); err != nil {
		t.Fatalf("unmarshal CollectionMeta: %v", err)
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	w, err := mgr.Watch(context.Background(), WatchOptions{Collection: colName})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = w.Close() }()

	// 1. UpsertTypedBatch (inserts d1 and d2 via publishSourceReplacementPlan).
	if _, err := col.UpsertTypedBatch(
		[][]byte{[]byte("d1"), []byte("d2")},
		[][]byte{[]byte(`{"id":"d1","n":1}`), []byte(`{"id":"d2","n":2}`)},
		[]TypedColumnBatch{{Name: "tag", Strings: []string{"alpha", "beta"}}},
	); err != nil {
		t.Fatalf("UpsertTypedBatch(initial): %v", err)
	}
	ev1 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	ev2 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	if ev1.OperationType != ChangeOpInsert || string(ev1.DocumentID) != "d1" {
		t.Fatalf("ev1 got (%s, %q), want (insert, d1)", ev1.OperationType, ev1.DocumentID)
	}
	if ev2.OperationType != ChangeOpInsert || string(ev2.DocumentID) != "d2" {
		t.Fatalf("ev2 got (%s, %q), want (insert, d2)", ev2.OperationType, ev2.DocumentID)
	}
	assertTypedChangeEventMatchesGet(t, col, ev1, "alpha", 1)
	assertTypedChangeEventMatchesGet(t, col, ev2, "beta", 2)
	tok1 := ev1.Token

	// 2. ReplaceTypedSourceByID (deletes d2, replaces d1, inserts d3).
	matched, err := col.ReplaceTypedSourceByID(
		[][]byte{[]byte("d1"), []byte("d2")},
		[][]byte{[]byte("d1"), []byte("d3")},
		[][]byte{[]byte(`{"id":"d1","n":11}`), []byte(`{"id":"d3","n":3}`)},
		[]TypedColumnBatch{{Name: "tag", Strings: []string{"alpha2", "gamma"}}},
	)
	if err != nil {
		t.Fatalf("ReplaceTypedSourceByID: %v", err)
	}
	if matched != 2 {
		t.Fatalf("ReplaceTypedSourceByID matched=%d, want 2", matched)
	}
	ev3 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	ev4 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	ev5 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	if ev3.OperationType != ChangeOpDelete || string(ev3.DocumentID) != "d2" {
		t.Fatalf("ev3 got (%s, %q), want (delete, d2)", ev3.OperationType, ev3.DocumentID)
	}
	if ev4.OperationType != ChangeOpReplace || string(ev4.DocumentID) != "d1" {
		t.Fatalf("ev4 got (%s, %q), want (replace, d1)", ev4.OperationType, ev4.DocumentID)
	}
	if ev5.OperationType != ChangeOpInsert || string(ev5.DocumentID) != "d3" {
		t.Fatalf("ev5 got (%s, %q), want (insert, d3)", ev5.OperationType, ev5.DocumentID)
	}
	assertTypedChangeEventMatchesGet(t, col, ev4, "alpha2", 11)
	assertTypedChangeEventMatchesGet(t, col, ev5, "gamma", 3)

	// 3. UpsertTypedBatch (leaves d1 unchanged, replaces d3, inserts d4).
	if _, err := col.UpsertTypedBatch(
		[][]byte{[]byte("d1"), []byte("d3"), []byte("d4")},
		[][]byte{[]byte(`{"id":"d1","n":11}`), []byte(`{"id":"d3","n":30}`), []byte(`{"id":"d4","n":4}`)},
		[]TypedColumnBatch{{Name: "tag", Strings: []string{"alpha2", "gamma2", "delta"}}},
	); err != nil {
		t.Fatalf("UpsertTypedBatch(update): %v", err)
	}
	ev6 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	ev7 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	if ev6.OperationType != ChangeOpReplace || string(ev6.DocumentID) != "d3" {
		t.Fatalf("ev6 got (%s, %q), want (replace, d3)", ev6.OperationType, ev6.DocumentID)
	}
	if ev7.OperationType != ChangeOpInsert || string(ev7.DocumentID) != "d4" {
		t.Fatalf("ev7 got (%s, %q), want (insert, d4)", ev7.OperationType, ev7.DocumentID)
	}
	assertTypedChangeEventMatchesGet(t, col, ev6, "gamma2", 30)
	assertTypedChangeEventMatchesGet(t, col, ev7, "delta", 4)

	// 4. Verify ResumeAfter replay receives the exact same sequence after d1.
	wReplay, err := mgr.Watch(context.Background(), WatchOptions{
		Collection:  colName,
		ResumeAfter: &tok1,
	})
	if err != nil {
		t.Fatalf("Watch(ResumeAfter: tok1): %v", err)
	}
	defer func() { _ = wReplay.Close() }()

	wantReplay := []struct {
		op ChangeOperationType
		id string
	}{
		{ChangeOpInsert, "d2"},
		{ChangeOpDelete, "d2"},
		{ChangeOpReplace, "d1"},
		{ChangeOpInsert, "d3"},
		{ChangeOpReplace, "d3"},
		{ChangeOpInsert, "d4"},
	}
	for i, want := range wantReplay {
		ev := nextChangeEventWithTimeout(t, wReplay, 2*time.Second)
		if ev.OperationType != want.op || string(ev.DocumentID) != want.id {
			t.Fatalf("replay[%d] got (%s, %q), want (%s, %q)", i, ev.OperationType, ev.DocumentID, want.op, want.id)
		}
	}
}

func TestChangeStream_UpdateLookupDeletedDocumentClearsFullDocument(t *testing.T) {
	database, mgr := openChangeStreamTestManager(t, t.TempDir())
	defer func() { _ = database.Close() }()
	col := mustCreateAndOpenCollection(t, mgr, "orders")

	cs, err := mgr.Watch(context.Background(), WatchOptions{
		Collection:   "orders",
		FullDocument: "updateLookup",
	})
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	defer func() { _ = cs.Close() }()

	id := []byte("doc-deleted-lookup")
	if _, err := col.Insert(id, []byte(`{"_id":"doc-deleted-lookup","status":"pending"}`)); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if _, _, err := col.Update(id, func([]byte) ([]byte, bool, error) {
		return []byte(`{"_id":"doc-deleted-lookup","status":"shipped"}`), true, nil
	}); err != nil {
		t.Fatalf("update: %v", err)
	}
	if err := col.Delete(id); err != nil {
		t.Fatalf("delete: %v", err)
	}

	// Drain insert event first.
	ev1, ok, err := cs.TryNext()
	if err != nil || !ok || ev1.OperationType != ChangeOpInsert {
		t.Fatalf("expected insert event, got ok=%v op=%q err=%v", ok, ev1.OperationType, err)
	}
	// Read update event after document deletion: updateLookup must not return stale post-image.
	ev2, ok, err := cs.TryNext()
	if err != nil || !ok || ev2.OperationType != ChangeOpUpdate {
		t.Fatalf("expected update event, got ok=%v op=%q err=%v", ok, ev2.OperationType, err)
	}
	if len(ev2.FullDocument) != 0 {
		t.Fatalf("expected cleared FullDocument on deleted updateLookup, got %q", string(ev2.FullDocument))
	}
	if !ev2.FullDocumentNull {
		t.Fatalf("expected FullDocumentNull=true on deleted updateLookup")
	}
	if len(ev2.UpdatedDocument) == 0 || len(ev2.PriorDocument) == 0 {
		t.Fatalf("expected PriorDocument and UpdatedDocument preserved for updateDescription")
	}
}

func TestChangeStream_NativeTypedUpdateCapturesPreAndPostImages(t *testing.T) {
	database, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), ResolvedProfile: backenddb.ProfileCommandWALDurable, CommandWAL: true})
	if err != nil {
		t.Fatalf("open durable db: %v", err)
	}
	defer func() { _ = database.Close() }()
	mgr := NewCollectionManager(database)

	const colName = "typed_update_events"
	var meta CollectionMeta
	if err := json.Unmarshal([]byte(`{
		"name": "typed_update_events",
		"options": {
			"column_sidecars": {
				"enabled": true,
				"owner": "column_part",
				"retained_payload_encoding": "json",
				"columns": [
					{"name": "status", "path": "status", "value_type": "string"},
					{"name": "qty", "path": "qty", "value_type": "int64"}
				]
			}
		}
	}`), &meta); err != nil {
		t.Fatalf("unmarshal meta: %v", err)
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("t1"), []byte(`{"id":"t1","status":"pending","qty":1,"note":"dropme"}`)); err != nil {
		t.Fatalf("Insert t1: %v", err)
	}
	if _, err := col.Insert([]byte("t2"), []byte(`{"id":"t2","status":"open","qty":2}`)); err != nil {
		t.Fatalf("Insert t2: %v", err)
	}

	w, err := mgr.Watch(context.Background(), WatchOptions{Collection: colName})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = w.Close() }()

	// Single-doc native typed Update
	matched, modified, err := col.Update([]byte("t1"), func([]byte) ([]byte, bool, error) {
		return []byte(`{"id":"t1","status":"shipped","qty":5}`), true, nil
	})
	if err != nil || !matched || !modified {
		t.Fatalf("Update t1: matched=%v modified=%v err=%v", matched, modified, err)
	}
	ev1 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	if ev1.OperationType != ChangeOpUpdate || string(ev1.DocumentID) != "t1" {
		t.Fatalf("ev1 got (%s, %q), want (update, t1)", ev1.OperationType, ev1.DocumentID)
	}
	if len(ev1.PriorDocument) == 0 || len(ev1.UpdatedDocument) == 0 {
		t.Fatalf("ev1 missing pre/post images: prior=%q updated=%q", string(ev1.PriorDocument), string(ev1.UpdatedDocument))
	}
	if !bytes.Contains(ev1.PriorDocument, []byte(`"pending"`)) || !bytes.Contains(ev1.UpdatedDocument, []byte(`"shipped"`)) {
		t.Fatalf("ev1 unexpected images: prior=%q updated=%q", string(ev1.PriorDocument), string(ev1.UpdatedDocument))
	}

	// Batch native typed UpdateBatch
	batchRes, err := col.UpdateBatch([]UpdateBatchItem{
		{
			DocumentID: []byte("t2"),
			Update: func([]byte) ([]byte, bool, error) {
				return []byte(`{"id":"t2","status":"closed","qty":9}`), true, nil
			},
		},
	})
	if err != nil || len(batchRes) != 1 || !batchRes[0].Modified {
		t.Fatalf("UpdateBatch t2: res=%+v err=%v", batchRes, err)
	}
	ev2 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	if ev2.OperationType != ChangeOpUpdate || string(ev2.DocumentID) != "t2" {
		t.Fatalf("ev2 got (%s, %q), want (update, t2)", ev2.OperationType, ev2.DocumentID)
	}
	if !bytes.Contains(ev2.PriorDocument, []byte(`"open"`)) || !bytes.Contains(ev2.UpdatedDocument, []byte(`"closed"`)) {
		t.Fatalf("ev2 unexpected images: prior=%q updated=%q", string(ev2.PriorDocument), string(ev2.UpdatedDocument))
	}

	// Verify retained ResumeAfter replay preserves both preimage and postimage for ev2.
	tok1 := ev1.Token
	wReplay, err := mgr.Watch(context.Background(), WatchOptions{
		Collection:  colName,
		ResumeAfter: &tok1,
	})
	if err != nil {
		t.Fatalf("Watch(ResumeAfter): %v", err)
	}
	defer func() { _ = wReplay.Close() }()
	rep := nextChangeEventWithTimeout(t, wReplay, 2*time.Second)
	if rep.OperationType != ChangeOpUpdate || string(rep.DocumentID) != "t2" {
		t.Fatalf("replay got (%s, %q), want (update, t2)", rep.OperationType, rep.DocumentID)
	}
	if !bytes.Contains(rep.PriorDocument, []byte(`"open"`)) || !bytes.Contains(rep.UpdatedDocument, []byte(`"closed"`)) {
		t.Fatalf("replay missing pre/post images: prior=%q updated=%q", string(rep.PriorDocument), string(rep.UpdatedDocument))
	}
}

func TestChangeStream_LegacyTypedInsertBatchReconstructsDeclaredColumns(t *testing.T) {
	db := openTypedMinimaDB(t, t.TempDir())
	mgr := NewCollectionManager(db)
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()

	if err := mgr.EnableChangeStreamHistory(64); err != nil {
		t.Fatalf("EnableChangeStreamHistory: %v", err)
	}

	const colName = "legacy_typed_insert_events"
	var meta CollectionMeta
	if err := json.Unmarshal([]byte(`{
		"name": "legacy_typed_insert_events",
		"options": {
			"primary_layout": "column_shredded",
			"column_store": {
				"enabled": true,
				"retained_payload": "non-column",
				"retained_payload_encoding": "json",
				"columns": [
					{"name": "tag", "path": "tag", "value_type": "string", "owner": "`+string(TypedStorageOwnerRowAsset)+`"}
				]
			}
		}
	}`), &meta); err != nil {
		t.Fatalf("unmarshal meta: %v", err)
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	// Force the legacy non-native InsertTypedBatchWithStats path.
	col.nativeJSON = nil

	w, err := mgr.Watch(context.Background(), WatchOptions{Collection: colName})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = w.Close() }()

	_, _, err = col.InsertTypedBatchWithStats(
		[][]byte{[]byte("d1"), []byte("d2")},
		[][]byte{[]byte(`{"id":"d1","n":1}`), []byte(`{"id":"d2","n":2}`)},
		[]TypedColumnBatch{{Name: "tag", Strings: []string{"alpha", "beta"}}},
	)
	if err != nil {
		t.Fatalf("InsertTypedBatchWithStats: %v", err)
	}

	ev1 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	ev2 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	assertTypedChangeEventMatchesGet(t, col, ev1, "alpha", 1)
	assertTypedChangeEventMatchesGet(t, col, ev2, "beta", 2)

	// Verify retained replay also includes the reconstructed declared column.
	tok1 := ev1.Token
	wReplay, err := mgr.Watch(context.Background(), WatchOptions{
		Collection:  colName,
		ResumeAfter: &tok1,
	})
	if err != nil {
		t.Fatalf("Watch(ResumeAfter): %v", err)
	}
	defer func() { _ = wReplay.Close() }()
	rep := nextChangeEventWithTimeout(t, wReplay, 2*time.Second)
	assertTypedChangeEventMatchesGet(t, col, rep, "beta", 2)
}

func TestChangeStream_LegacyUpdateInPlaceCallbackPreservesPreimage(t *testing.T) {
	database, mgr := openChangeStreamTestManager(t, t.TempDir())
	defer func() { _ = database.Close() }()
	col := mustCreateAndOpenCollection(t, mgr, "legacy_inplace_cb")
	col.nativeJSON = nil

	if _, err := col.Insert([]byte("d1"), []byte(`{"id":"d1","n":1}`)); err != nil {
		t.Fatalf("Insert d1: %v", err)
	}
	if _, err := col.Insert([]byte("d2"), []byte(`{"id":"d2","n":1}`)); err != nil {
		t.Fatalf("Insert d2: %v", err)
	}

	w, err := mgr.Watch(context.Background(), WatchOptions{Collection: "legacy_inplace_cb"})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = w.Close() }()

	mutateInPlace := func(cur []byte) ([]byte, bool, error) {
		idx := bytes.IndexByte(cur, '1')
		if idx < 0 {
			return nil, false, fmt.Errorf("missing 1 in %q", string(cur))
		}
		// Find the numeric value '1' after ""n":"
		nIdx := bytes.Index(cur, []byte(`"n":1`))
		if nIdx < 0 {
			return nil, false, fmt.Errorf("missing n:1 in %q", string(cur))
		}
		cur[nIdx+4] = '2'
		return cur, true, nil
	}

	// Single-doc legacy Update mutating current in place.
	if matched, modified, err := col.Update([]byte("d1"), mutateInPlace); err != nil || !matched || !modified {
		t.Fatalf("Update d1: matched=%v modified=%v err=%v", matched, modified, err)
	}
	ev1 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	if !bytes.Contains(ev1.PriorDocument, []byte(`"n":1`)) || !bytes.Contains(ev1.UpdatedDocument, []byte(`"n":2`)) {
		t.Fatalf("single-doc in-place callback corrupted images: prior=%q updated=%q", string(ev1.PriorDocument), string(ev1.UpdatedDocument))
	}

	// Batch legacy UpdateBatch mutating current in place.
	batchRes, err := col.UpdateBatch([]UpdateBatchItem{{DocumentID: []byte("d2"), Update: mutateInPlace}})
	if err != nil || len(batchRes) != 1 || !batchRes[0].Modified {
		t.Fatalf("UpdateBatch d2: res=%+v err=%v", batchRes, err)
	}
	ev2 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	if !bytes.Contains(ev2.PriorDocument, []byte(`"n":1`)) || !bytes.Contains(ev2.UpdatedDocument, []byte(`"n":2`)) {
		t.Fatalf("batch in-place callback corrupted images: prior=%q updated=%q", string(ev2.PriorDocument), string(ev2.UpdatedDocument))
	}
}

func TestChangeStream_LegacyUpdateBatchMidBatchWatcherActivationPreservesImages(t *testing.T) {
	database, mgr := openChangeStreamTestManager(t, t.TempDir())
	defer func() { _ = database.Close() }()
	col := mustCreateAndOpenCollection(t, mgr, "legacy_midbatch_watch")
	col.nativeJSON = nil

	if _, err := col.Insert([]byte("b1"), []byte(`{"id":"b1","v":1}`)); err != nil {
		t.Fatalf("Insert b1: %v", err)
	}
	if _, err := col.Insert([]byte("b2"), []byte(`{"id":"b2","v":1}`)); err != nil {
		t.Fatalf("Insert b2: %v", err)
	}

	var w *ChangeStream
	defer func() {
		if w != nil {
			_ = w.Close()
		}
	}()

	// No watcher is open when item 1 is planned; item 2 opens Watch mid-batch.
	res, err := col.UpdateBatch([]UpdateBatchItem{
		{
			DocumentID: []byte("b1"),
			Update: func([]byte) ([]byte, bool, error) {
				return []byte(`{"id":"b1","v":10}`), true, nil
			},
		},
		{
			DocumentID: []byte("b2"),
			Update: func([]byte) ([]byte, bool, error) {
				var wErr error
				w, wErr = mgr.Watch(context.Background(), WatchOptions{Collection: "legacy_midbatch_watch"})
				if wErr != nil {
					return nil, false, wErr
				}
				return []byte(`{"id":"b2","v":20}`), true, nil
			},
		},
	})
	if err != nil || len(res) != 2 || !res[0].Modified || !res[1].Modified {
		t.Fatalf("UpdateBatch: res=%+v err=%v", res, err)
	}
	ev1 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	ev2 := nextChangeEventWithTimeout(t, w, 2*time.Second)
	if !bytes.Contains(ev1.PriorDocument, []byte(`"v":1`)) || !bytes.Contains(ev1.UpdatedDocument, []byte(`"v":10`)) {
		t.Fatalf("ev1 missing images across mid-batch activation: prior=%q updated=%q", string(ev1.PriorDocument), string(ev1.UpdatedDocument))
	}
	if !bytes.Contains(ev2.PriorDocument, []byte(`"v":1`)) || !bytes.Contains(ev2.UpdatedDocument, []byte(`"v":20`)) {
		t.Fatalf("ev2 missing images across mid-batch activation: prior=%q updated=%q", string(ev2.PriorDocument), string(ev2.UpdatedDocument))
	}
}

func TestChangeStream_NativeBSONSameShapeUpdatePreservesPreimage(t *testing.T) {
	runCase := func(t *testing.T, native bool) {
		var (
			database *backenddb.DB
			cleanup  func() error
			err      error
		)
		if native {
			opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, t.TempDir())
			opts.MemtableMode = "cow_btree"
			opts.FlushThreshold = 1 << 30
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1
			owner, openErr := treedb.Open(opts)
			if openErr != nil {
				t.Fatalf("treedb.Open: %v", openErr)
			}
			defer func() { _ = owner.Close() }()
			database, err = owner.NativeSemanticBackend()
			if err != nil {
				t.Fatalf("NativeSemanticBackend: %v", err)
			}
			_ = cleanup
		} else {
			database, err = backenddb.Open(backenddb.Options{
				Dir:             t.TempDir(),
				ResolvedProfile: backenddb.ProfileCommandWALDurable,
				CommandWAL:      true,
			})
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			defer func() { _ = database.Close() }()
		}
		mgr := NewCollectionManager(database)

		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: "bson_sameshape",
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatBSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("bson_sameshape")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if native && col.nativeJSON == nil {
			t.Fatalf("expected nativeJSON to be active")
		}
		initial, err := bson.Marshal(bson.D{
			{Key: "_id", Value: "b1"},
			{Key: "n", Value: int32(1)},
		})
		if err != nil {
			t.Fatalf("marshal initial: %v", err)
		}
		if _, err := col.Insert([]byte("b1"), initial); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		if err := database.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}

		w, err := mgr.Watch(context.Background(), WatchOptions{Collection: "bson_sameshape"})
		if err != nil {
			t.Fatalf("Watch: %v", err)
		}
		defer func() { _ = w.Close() }()

		setDoc, err := bson.Marshal(bson.D{{Key: "n", Value: int32(2)}})
		if err != nil {
			t.Fatalf("marshal setDoc: %v", err)
		}
		matched, modified, err := col.UpdateBSONSet([]byte("b1"), []BSONSetField{{Key: "n", Value: bson.Raw(setDoc).Lookup("n")}})
		if err != nil || !matched || !modified {
			t.Fatalf("UpdateBSONSet: matched=%v modified=%v err=%v", matched, modified, err)
		}
		ev := nextChangeEventWithTimeout(t, w, 2*time.Second)
		if ev.OperationType != ChangeOpUpdate {
			t.Fatalf("expected update event, got %s", ev.OperationType)
		}
		priorN := bson.Raw(ev.PriorDocument).Lookup("n")
		updN := bson.Raw(ev.UpdatedDocument).Lookup("n")
		if priorN.Type != bson.TypeInt32 || priorN.Int32() != 1 {
			t.Fatalf("expected prior n=1, got %v (bytes=%x)", priorN, ev.PriorDocument)
		}
		if updN.Type != bson.TypeInt32 || updN.Int32() != 2 {
			t.Fatalf("expected updated n=2, got %v (bytes=%x)", updN, ev.UpdatedDocument)
		}
	}
	t.Run("native", func(t *testing.T) { runCase(t, true) })
	t.Run("legacy", func(t *testing.T) { runCase(t, false) })
}

func TestChangeStream_RingBufferWraparoundAndResize(t *testing.T) {
	database, err := backenddb.Open(backenddb.Options{
		Dir:        t.TempDir(),
		Durability: backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = database.Close() }()

	mgr := NewCollectionManager(database)
	defer func() { _ = mgr.Close() }()

	if err := mgr.EnableChangeStreamHistory(4); err != nil {
		t.Fatalf("EnableChangeStreamHistory(4): %v", err)
	}
	col := mustCreateAndOpenCollection(t, mgr, "app.ring_wrap")

	w, err := mgr.Watch(context.Background(), WatchOptions{Collection: "app.ring_wrap"})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = w.Close() }()

	tokens := make([]ChangeResumeToken, 12)
	for i := 0; i < 12; i++ {
		id := fmt.Sprintf("doc-%02d", i)
		doc := fmt.Sprintf(`{"_id":%q,"i":%d}`, id, i)
		if _, err := col.Insert([]byte(id), []byte(doc)); err != nil {
			t.Fatalf("Insert %d: %v", i, err)
		}
		ev := nextChangeEventWithTimeout(t, w, 2*time.Second)
		tokens[i] = ev.Token
	}

	// Verify ring wrapped in-place and contains exactly doc-08..doc-11.
	hub := mgr.getChangeStreamHub()
	hub.mu.Lock()
	if hub.historyLen() != 4 {
		hub.mu.Unlock()
		t.Fatalf("historyLen=%d, want 4", hub.historyLen())
	}
	if len(hub.history) != 4 {
		hub.mu.Unlock()
		t.Fatalf("ring capacity=%d, want 4", len(hub.history))
	}
	for i := 0; i < 4; i++ {
		wantID := fmt.Sprintf("doc-%02d", 8+i)
		if gotID := string(hub.historyAt(i).DocumentID); gotID != wantID {
			hub.mu.Unlock()
			t.Fatalf("historyAt(%d)=%q, want %q", i, gotID, wantID)
		}
	}
	hub.mu.Unlock()

	// Evicted tokens (0..7) must fail with ErrChangeStreamHistoryLost.
	for _, evictedIdx := range []int{0, 6, 7} {
		tok := tokens[evictedIdx]
		if _, err := mgr.Watch(context.Background(), WatchOptions{
			Collection:  "app.ring_wrap",
			ResumeAfter: &tok,
		}); !errors.Is(err, ErrChangeStreamHistoryLost) {
			t.Fatalf("ResumeAfter evicted idx=%d err=%v, want ErrChangeStreamHistoryLost", evictedIdx, err)
		}
	}

	// Oldest surviving token (idx=8) must replay doc-09, doc-10, doc-11.
	oldestSurviving := tokens[8]
	resumed, err := mgr.Watch(context.Background(), WatchOptions{
		Collection:  "app.ring_wrap",
		ResumeAfter: &oldestSurviving,
	})
	if err != nil {
		t.Fatalf("Watch ResumeAfter oldest surviving: %v", err)
	}
	for _, wantIdx := range []int{9, 10, 11} {
		ev := nextChangeEventWithTimeout(t, resumed, 2*time.Second)
		wantID := fmt.Sprintf("doc-%02d", wantIdx)
		if string(ev.DocumentID) != wantID {
			_ = resumed.Close()
			t.Fatalf("replayed docID=%q, want %q", string(ev.DocumentID), wantID)
		}
	}
	_ = resumed.Close()

	// Resize smaller (4 -> 2): doc-08 and doc-09 are evicted; doc-10 and doc-11 survive.
	if err := mgr.EnableChangeStreamHistory(2); err != nil {
		t.Fatalf("EnableChangeStreamHistory(2): %v", err)
	}
	if _, err := mgr.Watch(context.Background(), WatchOptions{
		Collection:  "app.ring_wrap",
		ResumeAfter: &tokens[9],
	}); !errors.Is(err, ErrChangeStreamHistoryLost) {
		t.Fatalf("ResumeAfter shrunk-evicted idx=9 err=%v, want ErrChangeStreamHistoryLost", err)
	}
	resumedSmall, err := mgr.Watch(context.Background(), WatchOptions{
		Collection:  "app.ring_wrap",
		ResumeAfter: &tokens[10],
	})
	if err != nil {
		t.Fatalf("Watch ResumeAfter idx=10 after shrink: %v", err)
	}
	ev11 := nextChangeEventWithTimeout(t, resumedSmall, 2*time.Second)
	if string(ev11.DocumentID) != "doc-11" {
		_ = resumedSmall.Close()
		t.Fatalf("replayed after shrink=%q, want doc-11", string(ev11.DocumentID))
	}
	_ = resumedSmall.Close()

	// Resize larger (2 -> 8) and emit 6 more events; all 8 (doc-10..doc-17) must survive.
	if err := mgr.EnableChangeStreamHistory(8); err != nil {
		t.Fatalf("EnableChangeStreamHistory(8): %v", err)
	}
	for i := 12; i < 18; i++ {
		id := fmt.Sprintf("doc-%02d", i)
		doc := fmt.Sprintf(`{"_id":%q,"i":%d}`, id, i)
		if _, err := col.Insert([]byte(id), []byte(doc)); err != nil {
			t.Fatalf("Insert %d: %v", i, err)
		}
		_ = nextChangeEventWithTimeout(t, w, 2*time.Second)
	}
	resumedLarge, err := mgr.Watch(context.Background(), WatchOptions{
		Collection:  "app.ring_wrap",
		ResumeAfter: &tokens[10],
	})
	if err != nil {
		t.Fatalf("Watch ResumeAfter idx=10 after grow: %v", err)
	}
	defer func() { _ = resumedLarge.Close() }()
	for wantIdx := 11; wantIdx < 18; wantIdx++ {
		ev := nextChangeEventWithTimeout(t, resumedLarge, 2*time.Second)
		wantID := fmt.Sprintf("doc-%02d", wantIdx)
		if string(ev.DocumentID) != wantID {
			t.Fatalf("replayed after grow=%q, want %q", string(ev.DocumentID), wantID)
		}
	}

	// Verify historyPopFront zeroes evicted slots so old byte slices can be GC'd.
	hub.mu.Lock()
	poppedIdx := hub.historyHead
	evPopped, ok := hub.historyPopFront()
	if !ok || string(evPopped.DocumentID) != "doc-10" {
		hub.mu.Unlock()
		t.Fatalf("historyPopFront=(%q, %v), want (doc-10, true)", string(evPopped.DocumentID), ok)
	}
	if hub.history[poppedIdx].DocumentID != nil || hub.history[poppedIdx].FullDocument != nil {
		hub.mu.Unlock()
		t.Fatalf("evicted ring slot %d was not zeroed", poppedIdx)
	}
	hub.mu.Unlock()
}

func TestChangeStream_MultiManagerSharedHubCrossVisibility(t *testing.T) {
	database, err := backenddb.Open(backenddb.Options{
		Dir:        t.TempDir(),
		Durability: backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = database.Close() }()

	mgrA := NewCollectionManager(database)
	mgrB := NewCollectionManager(database)

	if mgrA.changeStreamEnabled() || mgrB.changeStreamEnabled() {
		t.Fatal("expected changeStreamEnabled=false before Watch")
	}
	if mgrA.getChangeStreamHub() != mgrB.getChangeStreamHub() {
		t.Fatal("expected managers sharing *backenddb.DB to share one changeStreamHub")
	}

	colA := mustCreateAndOpenCollection(t, mgrA, "app.shared.a")
	_ = mustCreateAndOpenCollection(t, mgrA, "app.shared.b")
	colBB, err := mgrB.OpenCollection("app.shared.b")
	if err != nil {
		t.Fatalf("mgrB.OpenCollection(b): %v", err)
	}

	// Manager A watches; Manager B must immediately observe active=true.
	wA, err := mgrA.Watch(context.Background(), WatchOptions{CollectionPrefix: "app.shared."})
	if err != nil {
		t.Fatalf("mgrA.Watch: %v", err)
	}
	defer func() { _ = wA.Close() }()

	if !mgrA.changeStreamEnabled() || !mgrB.changeStreamEnabled() {
		t.Fatalf("expected both managers active after mgrA.Watch: A=%v B=%v", mgrA.changeStreamEnabled(), mgrB.changeStreamEnabled())
	}

	// Manager B also opens a watcher so we can verify closing mgrB closes wB but keeps wA alive.
	wB, err := mgrB.Watch(context.Background(), WatchOptions{CollectionPrefix: "app.shared."})
	if err != nil {
		t.Fatalf("mgrB.Watch: %v", err)
	}

	// Manager B performs insert, update, delete on app.shared.b -> Manager A receives all three.
	if _, err := colBB.Insert([]byte("k1"), []byte(`{"_id":"k1","v":1}`)); err != nil {
		t.Fatalf("colBB.Insert: %v", err)
	}
	if _, _, err := colBB.Update([]byte("k1"), func(_ []byte) ([]byte, bool, error) {
		return []byte(`{"_id":"k1","v":2}`), true, nil
	}); err != nil {
		t.Fatalf("colBB.Update: %v", err)
	}
	if err := colBB.Delete([]byte("k1")); err != nil {
		t.Fatalf("colBB.Delete: %v", err)
	}

	wantOps := []ChangeOperationType{ChangeOpInsert, ChangeOpUpdate, ChangeOpDelete}
	var prevTok ChangeResumeToken
	for _, wantOp := range wantOps {
		ev := nextChangeEventWithTimeout(t, wA, 2*time.Second)
		if ev.OperationType != wantOp || string(ev.DocumentID) != "k1" {
			t.Fatalf("wA got (%s, %q), want (%s, k1)", ev.OperationType, string(ev.DocumentID), wantOp)
		}
		if !prevTok.IsZero() && ev.Token.Compare(prevTok) <= 0 {
			t.Fatalf("non-monotonic token: prev=%+v cur=%+v", prevTok, ev.Token)
		}
		prevTok = ev.Token
	}

	// Concurrent writes from mgrA (app.shared.a) and mgrB (app.shared.b) under -race.
	var (
		wg   sync.WaitGroup
		errA error
		errB error
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 16; i++ {
			id := fmt.Sprintf("a-%02d", i)
			if _, err := colA.Insert([]byte(id), []byte(fmt.Sprintf(`{"_id":%q,"src":"A"}`, id))); err != nil {
				errA = err
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 16; i++ {
			id := fmt.Sprintf("b-%02d", i)
			if _, err := colBB.Insert([]byte(id), []byte(fmt.Sprintf(`{"_id":%q,"src":"B"}`, id))); err != nil {
				errB = err
				return
			}
		}
	}()
	wg.Wait()
	if errA != nil {
		t.Fatalf("concurrent colA.Insert: %v", errA)
	}
	if errB != nil {
		t.Fatalf("concurrent colBB.Insert: %v", errB)
	}
	for i := 0; i < 32; i++ {
		_ = nextChangeEventWithTimeout(t, wA, 2*time.Second)
	}

	// Closing Manager B closes wB, but keeps Manager A's stream alive!
	if err := mgrB.Close(); err != nil {
		t.Fatalf("mgrB.Close: %v", err)
	}
	if _, err := wB.Next(context.Background()); !errors.Is(err, ErrChangeStreamClosed) {
		t.Fatalf("wB.Next after mgrB.Close err=%v, want ErrChangeStreamClosed", err)
	}
	if !mgrA.changeStreamEnabled() {
		t.Fatal("expected mgrA to remain active after mgrB.Close")
	}

	// Open Manager C on the same DB after mgrB closed; C writes and A receives.
	mgrC := NewCollectionManager(database)
	colC, err := mgrC.OpenCollection("app.shared.b")
	if err != nil {
		t.Fatalf("mgrC.OpenCollection: %v", err)
	}
	if !mgrC.changeStreamEnabled() {
		t.Fatal("expected newly opened mgrC to inherit active=true from shared hub")
	}
	if _, err := colC.Insert([]byte("from-c"), []byte(`{"_id":"from-c","v":3}`)); err != nil {
		t.Fatalf("colC.Insert: %v", err)
	}
	evC := nextChangeEventWithTimeout(t, wA, 2*time.Second)
	if evC.OperationType != ChangeOpInsert || string(evC.DocumentID) != "from-c" {
		t.Fatalf("wA got (%s, %q), want (insert, from-c)", evC.OperationType, string(evC.DocumentID))
	}

	// Enable durable history on mgrA, emit via mgrC, close mgrA (non-last),
	// emit another via mgrC, then close mgrC (last manager -> persists cleanly).
	if err := mgrA.EnableChangeStreamHistory(32); err != nil {
		t.Fatalf("mgrA.EnableChangeStreamHistory: %v", err)
	}
	if _, err := colC.Insert([]byte("persist-1"), []byte(`{"_id":"persist-1","v":10}`)); err != nil {
		t.Fatalf("colC.Insert persist-1: %v", err)
	}
	evP1 := nextChangeEventWithTimeout(t, wA, 2*time.Second)

	if err := mgrA.Close(); err != nil {
		t.Fatalf("mgrA.Close: %v", err)
	}
	if _, err := colC.Insert([]byte("persist-2"), []byte(`{"_id":"persist-2","v":20}`)); err != nil {
		t.Fatalf("colC.Insert persist-2: %v", err)
	}
	if err := mgrC.Close(); err != nil {
		t.Fatalf("mgrC.Close: %v", err)
	}

	// Verify DB-scoped registry entry stays live while database remains open
	// (so surviving hookless writers and future observers share the same hub).
	sharedChangeStreamRegistryMu.Lock()
	sharedAfterClose := sharedChangeStreamRegistry[database]
	sharedChangeStreamRegistryMu.Unlock()
	if sharedAfterClose == nil {
		t.Fatal("expected sharedChangeStreamRegistry entry to remain live while DB is open")
	}
	if !sharedAfterClose.active.Load() {
		t.Fatal("expected sharedChangeStreamState to remain active with durable history enabled")
	}

	// Reopen a fresh manager on the same DB and resume from evP1.Token -> receives persist-2.
	mgrD := NewCollectionManager(database)
	defer func() { _ = mgrD.Close() }()
	wD, err := mgrD.Watch(context.Background(), WatchOptions{
		Collection:  "app.shared.b",
		ResumeAfter: &evP1.Token,
	})
	if err != nil {
		t.Fatalf("mgrD.Watch ResumeAfter evP1: %v", err)
	}
	defer func() { _ = wD.Close() }()

	evP2 := nextChangeEventWithTimeout(t, wD, 2*time.Second)
	if evP2.OperationType != ChangeOpInsert || string(evP2.DocumentID) != "persist-2" {
		t.Fatalf("wD resumed got (%s, %q), want (insert, persist-2)", evP2.OperationType, string(evP2.DocumentID))
	}
}

func TestChangeStream_HooklessManagerReleasedOnDBClose(t *testing.T) {
	t.Run("OpenCollectionForRaftSourceV1_And_HooklessManager", func(t *testing.T) {
		dir := t.TempDir()
		database, err := backenddb.Open(backenddb.Options{
			Dir:        dir,
			Durability: backenddb.DurabilityWALOffRelaxed,
		})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}

		// Seed a collection via a normal manager and close that manager first.
		seedMgr := NewCollectionManager(database)
		_ = mustCreateAndOpenCollection(t, seedMgr, "raft.source")
		if err := seedMgr.Close(); err != nil {
			t.Fatalf("seedMgr.Close: %v", err)
		}

		// Open via OpenCollectionForRaftSourceV1 (creates hookless sourceManager
		// that never calls Close) plus a direct hookless replay manager.
		if _, err := OpenCollectionForRaftSourceV1(database, "raft.source"); err != nil {
			t.Fatalf("OpenCollectionForRaftSourceV1: %v", err)
		}
		hookless := newCollectionManager(database, collectionManagerOptions{})
		shared := hookless.ensureSharedChangeStreamState()
		if shared == nil {
			t.Fatal("expected non-nil sharedChangeStreamState while DB is open")
		}

		sharedChangeStreamRegistryMu.Lock()
		_, presentBeforeClose := sharedChangeStreamRegistry[database]
		sharedChangeStreamRegistryMu.Unlock()
		if !presentBeforeClose {
			t.Fatal("expected database in sharedChangeStreamRegistry before db.Close")
		}

		// Close DB directly without calling Close() on any hookless manager.
		if err := database.Close(); err != nil {
			t.Fatalf("database.Close: %v", err)
		}

		sharedChangeStreamRegistryMu.Lock()
		_, presentAfterClose := sharedChangeStreamRegistry[database]
		sharedChangeStreamRegistryMu.Unlock()
		if presentAfterClose {
			t.Fatal("expected database to be evicted from sharedChangeStreamRegistry on db.Close")
		}
		shared.hub.mu.Lock()
		hubClosed := shared.hub.closed
		historyNil := shared.hub.history == nil
		shared.hub.mu.Unlock()
		if !hubClosed {
			t.Fatal("expected shared changeStreamHub to be closed on db.Close")
		}
		if !historyNil {
			t.Fatal("expected shared changeStreamHub history slice released on db.Close")
		}
	})

	t.Run("MixedNormalAndHooklessWithDurableHistory", func(t *testing.T) {
		dir := t.TempDir()
		database, err := backenddb.Open(backenddb.Options{
			Dir:        dir,
			Durability: backenddb.DurabilityWALOffRelaxed,
		})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}

		mgr := NewCollectionManager(database)
		col := mustCreateAndOpenCollection(t, mgr, "raft.mixed")
		if err := mgr.EnableChangeStreamHistory(32); err != nil {
			t.Fatalf("EnableChangeStreamHistory: %v", err)
		}
		w, err := mgr.Watch(context.Background(), WatchOptions{Collection: "raft.mixed"})
		if err != nil {
			t.Fatalf("Watch: %v", err)
		}
		if _, err := OpenCollectionForRaftSourceV1(database, "raft.mixed"); err != nil {
			t.Fatalf("OpenCollectionForRaftSourceV1: %v", err)
		}

		if _, err := col.Insert([]byte("k1"), []byte(`{"_id":"k1","v":1}`)); err != nil {
			t.Fatalf("Insert k1: %v", err)
		}
		ev1 := nextChangeEventWithTimeout(t, w, 2*time.Second)

		// Close normal manager (hookless sourceManager still attached), then close DB.
		if err := mgr.Close(); err != nil {
			t.Fatalf("mgr.Close: %v", err)
		}
		if err := database.Close(); err != nil {
			t.Fatalf("database.Close: %v", err)
		}

		sharedChangeStreamRegistryMu.Lock()
		_, presentAfterClose := sharedChangeStreamRegistry[database]
		sharedChangeStreamRegistryMu.Unlock()
		if presentAfterClose {
			t.Fatal("expected database evicted from sharedChangeStreamRegistry after db.Close")
		}
		if _, err := w.Next(context.Background()); !errors.Is(err, ErrChangeStreamClosed) {
			t.Fatalf("w.Next after close err=%v, want ErrChangeStreamClosed", err)
		}

		// Reopen DB and verify durable history persisted cleanly.
		reopened, err := backenddb.Open(backenddb.Options{
			Dir:        dir,
			Durability: backenddb.DurabilityWALOffRelaxed,
		})
		if err != nil {
			t.Fatalf("reopen db: %v", err)
		}
		defer func() { _ = reopened.Close() }()
		mgr2 := NewCollectionManager(reopened)
		defer func() { _ = mgr2.Close() }()
		col2, err := mgr2.OpenCollection("raft.mixed")
		if err != nil {
			t.Fatalf("OpenCollection after reopen: %v", err)
		}
		if _, err := col2.Insert([]byte("k2"), []byte(`{"_id":"k2","v":2}`)); err != nil {
			t.Fatalf("Insert k2: %v", err)
		}
		w2, err := mgr2.Watch(context.Background(), WatchOptions{
			Collection:  "raft.mixed",
			ResumeAfter: &ev1.Token,
		})
		if err != nil {
			t.Fatalf("Watch ResumeAfter ev1: %v", err)
		}
		defer func() { _ = w2.Close() }()
		ev2 := nextChangeEventWithTimeout(t, w2, 2*time.Second)
		if string(ev2.DocumentID) != "k2" {
			t.Fatalf("resumed docID=%q, want k2", string(ev2.DocumentID))
		}
	})

	t.Run("TransientHooklessManagersNotRetained", func(t *testing.T) {
		// Structural guarantee: sharedChangeStreamState must hold zero map fields
		// and zero strong *CollectionManager references.
		stateType := reflect.TypeOf(sharedChangeStreamState{})
		mgrPtrType := reflect.TypeOf((*CollectionManager)(nil))
		for i := 0; i < stateType.NumField(); i++ {
			f := stateType.Field(i)
			if f.Type.Kind() == reflect.Map {
				t.Fatalf("sharedChangeStreamState must not contain map field %q (%s)", f.Name, f.Type)
			}
			if f.Type == mgrPtrType {
				t.Fatalf("sharedChangeStreamState must not retain *CollectionManager field %q", f.Name)
			}
		}

		dir := t.TempDir()
		database, err := backenddb.Open(backenddb.Options{
			Dir:        dir,
			Durability: backenddb.DurabilityWALOffRelaxed,
		})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}

		mgr := NewCollectionManager(database)
		_ = mustCreateAndOpenCollection(t, mgr, "raft.transient")
		w, err := mgr.Watch(context.Background(), WatchOptions{Collection: "raft.transient"})
		if err != nil {
			t.Fatalf("Watch: %v", err)
		}
		defer func() { _ = w.Close() }()

		shared := mgr.ensureSharedChangeStreamState()
		if shared == nil {
			t.Fatal("expected non-nil sharedChangeStreamState")
		}
		// Create 100 transient hookless replay managers on the open DB without calling Close().
		var lastHookless *CollectionManager
		for i := 0; i < 100; i++ {
			transient := newCollectionManager(database, collectionManagerOptions{})
			if transient.changeStreamShared.Load() != shared {
				t.Fatalf("transient manager %d did not attach to shared state", i)
			}
			if !transient.changeStreamEnabled() {
				t.Fatalf("transient manager %d did not inherit active change-stream state", i)
			}
			lastHookless = transient
		}

		// Verify cross-visibility from a hookless manager to the hooked manager watcher.
		colHookless, err := lastHookless.OpenCollection("raft.transient")
		if err != nil {
			t.Fatalf("lastHookless.OpenCollection: %v", err)
		}
		if _, err := colHookless.Insert([]byte("from-hookless"), []byte(`{"_id":"from-hookless","v":1}`)); err != nil {
			t.Fatalf("colHookless.Insert: %v", err)
		}
		ev := nextChangeEventWithTimeout(t, w, 2*time.Second)
		if string(ev.DocumentID) != "from-hookless" {
			t.Fatalf("watcher got docID=%q, want from-hookless", string(ev.DocumentID))
		}

		if err := mgr.Close(); err != nil {
			t.Fatalf("mgr.Close: %v", err)
		}
		if err := database.Close(); err != nil {
			t.Fatalf("database.Close: %v", err)
		}

		sharedChangeStreamRegistryMu.Lock()
		_, presentAfterClose := sharedChangeStreamRegistry[database]
		sharedChangeStreamRegistryMu.Unlock()
		if presentAfterClose {
			t.Fatal("expected database evicted from sharedChangeStreamRegistry after close")
		}
	})
}

func TestChangeStream_SurvivingHooklessWriterAfterManagerClose(t *testing.T) {
	t.Run("DurableHistoryAndLiveObserver", func(t *testing.T) {
		dir := t.TempDir()
		database, err := backenddb.Open(backenddb.Options{
			Dir:        dir,
			Durability: backenddb.DurabilityWALOffRelaxed,
		})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}

		// Public manager M1 enables durable history and seeds the collection.
		m1 := NewCollectionManager(database)
		col1 := mustCreateAndOpenCollection(t, m1, "raft.surviving")
		if err := m1.EnableChangeStreamHistory(32); err != nil {
			t.Fatalf("m1.EnableChangeStreamHistory: %v", err)
		}
		w1, err := m1.Watch(context.Background(), WatchOptions{Collection: "raft.surviving"})
		if err != nil {
			t.Fatalf("m1.Watch: %v", err)
		}
		if _, err := col1.Insert([]byte("k1"), []byte(`{"_id":"k1","v":1}`)); err != nil {
			t.Fatalf("col1.Insert k1: %v", err)
		}
		ev1 := nextChangeEventWithTimeout(t, w1, 2*time.Second)
		if string(ev1.DocumentID) != "k1" {
			t.Fatalf("ev1 docID=%q, want k1", string(ev1.DocumentID))
		}

		// Hookless replay manager M2 attaches to the same DB.
		m2 := NewCommandWALReplayCollectionManager(database)
		col2, err := m2.OpenCollection("raft.surviving")
		if err != nil {
			t.Fatalf("m2.OpenCollection: %v", err)
		}

		// Closing M1 must close M1's watcher but keep the DB-scoped shared hub
		// alive and active for surviving hookless writer M2 and future observers.
		if err := m1.Close(); err != nil {
			t.Fatalf("m1.Close: %v", err)
		}
		if _, err := w1.Next(context.Background()); !errors.Is(err, ErrChangeStreamClosed) {
			t.Fatalf("w1.Next after m1.Close err=%v, want ErrChangeStreamClosed", err)
		}

		sharedChangeStreamRegistryMu.Lock()
		shared := sharedChangeStreamRegistry[database]
		sharedChangeStreamRegistryMu.Unlock()
		if shared == nil {
			t.Fatal("expected sharedChangeStreamState to remain registered after m1.Close while DB is open")
		}
		if !shared.active.Load() {
			t.Fatal("expected sharedChangeStreamState to remain active after m1.Close with durable history")
		}
		shared.hub.mu.Lock()
		hubClosed := shared.hub.closed
		shared.hub.mu.Unlock()
		if hubClosed {
			t.Fatal("expected shared changeStreamHub to remain open after m1.Close while DB is open")
		}

		// Open observer manager M3 on the same open DB and watch live events.
		m3 := NewCollectionManager(database)
		w3, err := m3.Watch(context.Background(), WatchOptions{Collection: "raft.surviving"})
		if err != nil {
			t.Fatalf("m3.Watch: %v", err)
		}
		defer func() { _ = w3.Close() }()

		// Surviving hookless manager M2 inserts k2 -> M3 must receive it live.
		if _, err := col2.Insert([]byte("k2"), []byte(`{"_id":"k2","v":2}`)); err != nil {
			t.Fatalf("col2.Insert k2: %v", err)
		}
		ev2 := nextChangeEventWithTimeout(t, w3, 2*time.Second)
		if ev2.OperationType != ChangeOpInsert || string(ev2.DocumentID) != "k2" {
			t.Fatalf("w3 live event = (%s, %q), want (insert, k2)", ev2.OperationType, string(ev2.DocumentID))
		}

		if err := m3.Close(); err != nil {
			t.Fatalf("m3.Close: %v", err)
		}
		if err := database.Close(); err != nil {
			t.Fatalf("database.Close: %v", err)
		}

		// db.Close() must evict shared state cleanly.
		sharedChangeStreamRegistryMu.Lock()
		_, presentAfterClose := sharedChangeStreamRegistry[database]
		sharedChangeStreamRegistryMu.Unlock()
		if presentAfterClose {
			t.Fatal("expected database evicted from sharedChangeStreamRegistry after db.Close")
		}

		// Reopen DB and verify durable history persisted M2's insert cleanly.
		reopened, err := backenddb.Open(backenddb.Options{
			Dir:        dir,
			Durability: backenddb.DurabilityWALOffRelaxed,
		})
		if err != nil {
			t.Fatalf("reopen db: %v", err)
		}
		defer func() { _ = reopened.Close() }()

		m4 := NewCollectionManager(reopened)
		defer func() { _ = m4.Close() }()
		w4, err := m4.Watch(context.Background(), WatchOptions{
			Collection:  "raft.surviving",
			ResumeAfter: &ev1.Token,
		})
		if err != nil {
			t.Fatalf("m4.Watch ResumeAfter ev1: %v", err)
		}
		defer func() { _ = w4.Close() }()

		resumed := nextChangeEventWithTimeout(t, w4, 2*time.Second)
		if resumed.OperationType != ChangeOpInsert || string(resumed.DocumentID) != "k2" {
			t.Fatalf("resumed event after reopen = (%s, %q), want (insert, k2)", resumed.OperationType, string(resumed.DocumentID))
		}
	})

	t.Run("LiveObserverWithoutDurableHistory", func(t *testing.T) {
		dir := t.TempDir()
		database, err := backenddb.Open(backenddb.Options{
			Dir:        dir,
			Durability: backenddb.DurabilityWALOffRelaxed,
		})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}

		m1 := NewCollectionManager(database)
		_ = mustCreateAndOpenCollection(t, m1, "raft.surviving.live")
		w1, err := m1.Watch(context.Background(), WatchOptions{Collection: "raft.surviving.live"})
		if err != nil {
			t.Fatalf("m1.Watch: %v", err)
		}

		m2 := NewCommandWALReplayCollectionManager(database)
		col2, err := m2.OpenCollection("raft.surviving.live")
		if err != nil {
			t.Fatalf("m2.OpenCollection: %v", err)
		}

		if err := m1.Close(); err != nil {
			t.Fatalf("m1.Close: %v", err)
		}
		if _, err := w1.Next(context.Background()); !errors.Is(err, ErrChangeStreamClosed) {
			t.Fatalf("w1.Next after m1.Close err=%v, want ErrChangeStreamClosed", err)
		}

		m3 := NewCollectionManager(database)
		w3, err := m3.Watch(context.Background(), WatchOptions{Collection: "raft.surviving.live"})
		if err != nil {
			t.Fatalf("m3.Watch: %v", err)
		}
		defer func() { _ = w3.Close() }()

		if _, err := col2.Insert([]byte("k1"), []byte(`{"_id":"k1","v":1}`)); err != nil {
			t.Fatalf("col2.Insert k1: %v", err)
		}
		ev := nextChangeEventWithTimeout(t, w3, 2*time.Second)
		if ev.OperationType != ChangeOpInsert || string(ev.DocumentID) != "k1" {
			t.Fatalf("w3 live event = (%s, %q), want (insert, k1)", ev.OperationType, string(ev.DocumentID))
		}

		if err := m3.Close(); err != nil {
			t.Fatalf("m3.Close: %v", err)
		}
		if err := database.Close(); err != nil {
			t.Fatalf("database.Close: %v", err)
		}

		sharedChangeStreamRegistryMu.Lock()
		_, presentAfterClose := sharedChangeStreamRegistry[database]
		sharedChangeStreamRegistryMu.Unlock()
		if presentAfterClose {
			t.Fatal("expected database evicted from sharedChangeStreamRegistry after db.Close")
		}
	})
}

func TestChangeStream_ActiveCommitSyncPanicAndGoexitUnlocksCommitMu(t *testing.T) {
	for _, outcome := range []string{"panic", "goexit"} {
		t.Run(outcome, func(t *testing.T) {
			pubDB, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, t.TempDir()))
			if err != nil {
				t.Fatalf("open semantic db: %v", err)
			}
			closeDB := collectionMaintenanceCloseOnce(pubDB.Close)
			t.Cleanup(func() {
				if err := closeDB(); err != nil && !errors.Is(err, backenddb.ErrRecoveryRequired) {
					t.Errorf("close db: %v", err)
				}
			})
			d, err := pubDB.NativeSemanticBackend()
			if err != nil {
				t.Fatalf("native semantic backend: %v", err)
			}

			mgr := NewCollectionManager(d)
			col := mustCreateAndOpenCollection(t, mgr, "active_panic_rows")
			w, err := mgr.Watch(context.Background(), WatchOptions{Collection: "active_panic_rows"})
			if err != nil {
				t.Fatalf("mgr.Watch: %v", err)
			}
			defer func() { _ = w.Close() }()

			failure := errors.New("injected active change-stream commit sync panic")
			var entered atomic.Bool
			undo := durabilitycut.Install(func(e durabilitycut.Event) error {
				if e.Resource == durabilitycut.ResourceCommandWAL && e.Point == durabilitycut.BeforeDependencyFileSync {
					entered.Store(true)
					if outcome == "goexit" {
						runtime.Goexit()
					}
					panic(failure)
				}
				return nil
			})
			var restoreOnce sync.Once
			restore := func() { restoreOnce.Do(undo) }
			t.Cleanup(restore)

			type unwindResult struct {
				recovered any
				returned  bool
			}
			done := make(chan unwindResult, 1)
			go func() {
				var res unwindResult
				defer func() {
					res.recovered = recover()
					done <- res
				}()
				_, _ = col.Insert([]byte("k1"), []byte(`{"_id":"k1","v":1}`))
				res.returned = true
			}()

			select {
			case res := <-done:
				wantRecovery := any(failure)
				if outcome == "goexit" {
					wantRecovery = nil
				}
				if !entered.Load() || res.returned || res.recovered != wantRecovery {
					t.Fatalf("sync %s did not unwind Insert: %+v entered=%t", outcome, res, entered.Load())
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("Insert %s did not unwind within 5s", outcome)
			}
			restore()

			commitMu := mgr.changeStreamCommitLock()
			if commitMu == nil {
				t.Fatal("expected non-nil changeStreamCommitLock")
			}
			if !commitMu.TryLock() {
				t.Fatalf("active change-stream commit %s leaked commitMu", outcome)
			}
			commitMu.Unlock()

			closeDone := make(chan error, 1)
			go func() {
				closeDone <- mgr.Close()
			}()
			select {
			case err := <-closeDone:
				if err != nil {
					t.Fatalf("mgr.Close after %s: %v", outcome, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("mgr.Close deadlocked after active commit %s", outcome)
			}
		})
	}
}
