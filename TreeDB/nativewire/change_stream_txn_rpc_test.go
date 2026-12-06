package nativewire

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
)

type txnWatchTestHarness struct {
	db      *backenddb.DB
	mgr     *collections.CollectionManager
	server  *Server
	ln      net.Listener
	addr    string
	cancel  context.CancelFunc
	serveCh chan error
}

func newTxnWatchTestHarness(tb testing.TB) *txnWatchTestHarness {
	tb.Helper()
	dir := tb.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		tb.Fatalf("backenddb.Open: %v", err)
	}
	mgr := collections.NewCollectionManager(db)
	if err := mgr.EnableChangeStreamHistory(512); err != nil {
		_ = mgr.Close()
		_ = db.Close()
		tb.Fatalf("EnableChangeStreamHistory: %v", err)
	}
	server := NewServer(ServerOptions{Collections: mgr, Backend: db})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = server.Close()
		_ = mgr.Close()
		_ = db.Close()
		tb.Fatalf("net.Listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	serveCh := make(chan error, 1)
	go func() {
		serveCh <- server.Serve(ctx, ln)
	}()
	h := &txnWatchTestHarness{
		db:      db,
		mgr:     mgr,
		server:  server,
		ln:      ln,
		addr:    ln.Addr().String(),
		cancel:  cancel,
		serveCh: serveCh,
	}
	tb.Cleanup(func() {
		h.cancel()
		_ = h.server.Close()
		_ = h.ln.Close()
		<-h.serveCh
		_ = h.mgr.Close()
		_ = h.db.Close()
	})
	return h
}

func (h *txnWatchTestHarness) dialClient(tb testing.TB) *Client {
	tb.Helper()
	conn, err := net.Dial("tcp", h.addr)
	if err != nil {
		tb.Fatalf("net.Dial: %v", err)
	}
	c := NewClient(conn)
	if err := c.Hello(context.Background()); err != nil {
		_ = c.Close()
		tb.Fatalf("Client.Hello: %v", err)
	}
	tb.Cleanup(func() { _ = c.Close() })
	return c
}

func (h *txnWatchTestHarness) createJSONCollection(tb testing.TB, name string) {
	tb.Helper()
	if _, err := h.mgr.CreateCollection(&collections.CollectionMeta{
		Name: name,
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		tb.Fatalf("CreateCollection(%s): %v", name, err)
	}
}

func TestNativeWire_TxnMultiDocCommit(t *testing.T) {
	h := newTxnWatchTestHarness(t)
	h.createJSONCollection(t, "accounts")
	h.createJSONCollection(t, "ledger")

	ctx := context.Background()
	c1 := h.dialClient(t)
	c2 := h.dialClient(t)

	// Seed an initial account outside the transaction.
	if _, err := c1.InsertBatch(ctx, "accounts", collections.DocumentFormatJSON,
		[][]byte{[]byte("a1")}, [][]byte{[]byte(`{"_id":"a1","bal":100}`)}, AckVisible); err != nil {
		t.Fatalf("seed InsertBatch: %v", err)
	}

	txnID, err := c1.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("BeginTxn: %v", err)
	}
	if txnID == 0 {
		t.Fatal("expected non-zero txnID")
	}

	// Read existing doc in txn.
	doc, found, err := c1.TxnGet(ctx, txnID, "accounts", []byte("a1"))
	if err != nil || !found || string(doc) != `{"_id":"a1","bal":100}` {
		t.Fatalf("TxnGet a1: found=%v doc=%q err=%v", found, doc, err)
	}
	// Missing doc returns found=false.
	if _, found, err := c1.TxnGet(ctx, txnID, "accounts", []byte("missing")); err != nil || found {
		t.Fatalf("TxnGet missing: found=%v err=%v", found, err)
	}

	// Stage update on a1, insert on a2, insert on ledger, insert+delete on ledger temp.
	updFound, updMod, err := c1.TxnUpdate(ctx, txnID, "accounts", []byte("a1"), []byte(`{"_id":"a1","bal":75}`))
	if err != nil || !updFound || !updMod {
		t.Fatalf("TxnUpdate a1: found=%v mod=%v err=%v", updFound, updMod, err)
	}
	// Unchanged update reports modified=false.
	updFound, updMod, err = c1.TxnUpdate(ctx, txnID, "accounts", []byte("a1"), []byte(`{"_id":"a1","bal":75}`))
	if err != nil || !updFound || updMod {
		t.Fatalf("TxnUpdate unchanged a1: found=%v mod=%v err=%v", updFound, updMod, err)
	}
	if err := c1.TxnInsert(ctx, txnID, "accounts", []byte("a2"), []byte(`{"_id":"a2","bal":20}`)); err != nil {
		t.Fatalf("TxnInsert a2: %v", err)
	}
	replaced, err := c1.TxnReplace(ctx, txnID, "accounts", []byte("a2"), []byte(`{"_id":"a2","bal":25}`))
	if err != nil || !replaced {
		t.Fatalf("TxnReplace a2: replaced=%v err=%v", replaced, err)
	}
	if err := c1.TxnInsert(ctx, txnID, "ledger", []byte("l1"), []byte(`{"_id":"l1","delta":25}`)); err != nil {
		t.Fatalf("TxnInsert l1: %v", err)
	}
	if err := c1.TxnInsert(ctx, txnID, "ledger", []byte("tmp"), []byte(`{"_id":"tmp"}`)); err != nil {
		t.Fatalf("TxnInsert tmp: %v", err)
	}
	deleted, err := c1.TxnDelete(ctx, txnID, "ledger", []byte("tmp"))
	if err != nil || !deleted {
		t.Fatalf("TxnDelete tmp: deleted=%v err=%v", deleted, err)
	}

	// Read-your-own-writes inside txn.
	doc, found, err = c1.TxnGet(ctx, txnID, "accounts", []byte("a2"))
	if err != nil || !found || string(doc) != `{"_id":"a2","bal":25}` {
		t.Fatalf("TxnGet staged a2: found=%v doc=%q err=%v", found, doc, err)
	}

	// Uncommitted writes must be invisible to c2.
	tx2, err := c2.BeginTxn(ctx, collections.TransactionOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("c2 BeginTxn: %v", err)
	}
	if _, found, err := c2.TxnGet(ctx, tx2, "accounts", []byte("a2")); err != nil || found {
		t.Fatalf("c2 saw uncommitted a2: found=%v err=%v", found, err)
	}
	if err := c2.AbortTxn(ctx, tx2); err != nil {
		t.Fatalf("c2 AbortTxn: %v", err)
	}

	// Commit c1 transaction.
	if err := c1.CommitTxn(ctx, txnID); err != nil {
		t.Fatalf("CommitTxn: %v", err)
	}

	// Handle must be cleaned up after commit.
	if _, _, err := c1.TxnGet(ctx, txnID, "accounts", []byte("a1")); err == nil {
		t.Fatal("expected error using committed txnID")
	}

	// Verify committed state across both collections via c2.
	accCol, err := h.mgr.OpenCollection("accounts")
	if err != nil {
		t.Fatalf("OpenCollection accounts: %v", err)
	}
	ledCol, err := h.mgr.OpenCollection("ledger")
	if err != nil {
		t.Fatalf("OpenCollection ledger: %v", err)
	}
	gotA1, err := accCol.Get([]byte("a1"))
	if err != nil || string(gotA1) != `{"_id":"a1","bal":75}` {
		t.Fatalf("committed a1=%q err=%v", gotA1, err)
	}
	gotA2, err := accCol.Get([]byte("a2"))
	if err != nil || string(gotA2) != `{"_id":"a2","bal":25}` {
		t.Fatalf("committed a2=%q err=%v", gotA2, err)
	}
	gotL1, err := ledCol.Get([]byte("l1"))
	if err != nil || string(gotL1) != `{"_id":"l1","delta":25}` {
		t.Fatalf("committed l1=%q err=%v", gotL1, err)
	}
	if gotTmp, err := ledCol.Get([]byte("tmp")); err == nil && len(gotTmp) > 0 {
		t.Fatalf("expected tmp deleted, got %q", gotTmp)
	}
}

func TestNativeWire_TxnAbortAndReadOnly(t *testing.T) {
	h := newTxnWatchTestHarness(t)
	h.createJSONCollection(t, "items")

	ctx := context.Background()
	c := h.dialClient(t)

	// Abort drops all staged writes.
	txnID, err := c.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("BeginTxn: %v", err)
	}
	if err := c.TxnInsert(ctx, txnID, "items", []byte("k1"), []byte(`{"_id":"k1"}`)); err != nil {
		t.Fatalf("TxnInsert: %v", err)
	}
	if err := c.AbortTxn(ctx, txnID); err != nil {
		t.Fatalf("AbortTxn: %v", err)
	}
	// Double abort returns cursor/handle not found.
	if err := c.AbortTxn(ctx, txnID); err == nil {
		t.Fatal("expected error on double AbortTxn")
	}
	col, err := h.mgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if doc, err := col.Get([]byte("k1")); err == nil && len(doc) > 0 {
		t.Fatalf("aborted doc persisted: %q", doc)
	}

	// ReadOnly transaction rejects mutations.
	roTxn, err := c.BeginTxn(ctx, collections.TransactionOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTxn ReadOnly: %v", err)
	}
	err = c.TxnInsert(ctx, roTxn, "items", []byte("k2"), []byte(`{"_id":"k2"}`))
	var wireErr *WireError
	if !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrReadOnly {
		t.Fatalf("expected ErrReadOnly for ReadOnly txn write, got %v", err)
	}
	if err := c.CommitTxn(ctx, roTxn); err != nil {
		t.Fatalf("CommitTxn ReadOnly: %v", err)
	}
}

func TestNativeWire_TxnWriteWriteConflict(t *testing.T) {
	h := newTxnWatchTestHarness(t)
	h.createJSONCollection(t, "accounts")
	h.createJSONCollection(t, "audit")

	ctx := context.Background()
	c1 := h.dialClient(t)
	c2 := h.dialClient(t)

	if _, err := c1.InsertBatch(ctx, "accounts", collections.DocumentFormatJSON,
		[][]byte{[]byte("a1")}, [][]byte{[]byte(`{"_id":"a1","v":1}`)}, AckVisible); err != nil {
		t.Fatalf("seed: %v", err)
	}

	tx1, err := c1.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("c1 BeginTxn: %v", err)
	}
	tx2, err := c2.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("c2 BeginTxn: %v", err)
	}

	if ok, err := c1.TxnReplace(ctx, tx1, "accounts", []byte("a1"), []byte(`{"_id":"a1","v":2}`)); err != nil || !ok {
		t.Fatalf("c1 TxnReplace: ok=%v err=%v", ok, err)
	}
	if ok, err := c2.TxnReplace(ctx, tx2, "accounts", []byte("a1"), []byte(`{"_id":"a1","v":3}`)); err != nil || !ok {
		t.Fatalf("c2 TxnReplace: ok=%v err=%v", ok, err)
	}
	if err := c2.TxnInsert(ctx, tx2, "audit", []byte("aud1"), []byte(`{"_id":"aud1"}`)); err != nil {
		t.Fatalf("c2 TxnInsert audit: %v", err)
	}

	if err := c1.CommitTxn(ctx, tx1); err != nil {
		t.Fatalf("c1 CommitTxn: %v", err)
	}
	err = c2.CommitTxn(ctx, tx2)
	var wireErr *WireError
	if !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrCatalogChanged || !strings.Contains(wireErr.Message, "conflict") {
		t.Fatalf("expected conflict WireError (ErrCatalogChanged), got %v", err)
	}

	// Verify zero partial mutations from tx2.
	accCol, _ := h.mgr.OpenCollection("accounts")
	gotA1, _ := accCol.Get([]byte("a1"))
	if string(gotA1) != `{"_id":"a1","v":2}` {
		t.Fatalf("expected v:2, got %q", gotA1)
	}
	audCol, _ := h.mgr.OpenCollection("audit")
	if gotAud, err := audCol.Get([]byte("aud1")); err == nil && len(gotAud) > 0 {
		t.Fatalf("expected audit empty after conflict, got %q", gotAud)
	}
}

func TestNativeWire_TxnDisconnectAutoAbort(t *testing.T) {
	h := newTxnWatchTestHarness(t)
	h.createJSONCollection(t, "items")

	ctx := context.Background()
	conn, err := net.Dial("tcp", h.addr)
	if err != nil {
		t.Fatalf("net.Dial: %v", err)
	}
	c1 := NewClient(conn)
	if err := c1.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}

	tx1, err := c1.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("BeginTxn: %v", err)
	}
	if err := c1.TxnInsert(ctx, tx1, "items", []byte("d1"), []byte(`{"_id":"d1","from":"disconnected"}`)); err != nil {
		t.Fatalf("TxnInsert: %v", err)
	}
	// Abruptly disconnect without commit or abort.
	_ = c1.Close()

	// Wait briefly for server conn teardown, then verify a new client sees no doc
	// and can insert & commit cleanly.
	time.Sleep(30 * time.Millisecond)

	c2 := h.dialClient(t)
	tx2, err := c2.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("c2 BeginTxn: %v", err)
	}
	if _, found, err := c2.TxnGet(ctx, tx2, "items", []byte("d1")); err != nil || found {
		t.Fatalf("expected d1 absent after disconnect auto-abort, found=%v err=%v", found, err)
	}
	if err := c2.TxnInsert(ctx, tx2, "items", []byte("d1"), []byte(`{"_id":"d1","from":"c2"}`)); err != nil {
		t.Fatalf("c2 TxnInsert: %v", err)
	}
	if err := c2.CommitTxn(ctx, tx2); err != nil {
		t.Fatalf("c2 CommitTxn: %v", err)
	}
}

func TestNativeWire_WatchLiveAndResumeAfter(t *testing.T) {
	h := newTxnWatchTestHarness(t)
	h.createJSONCollection(t, "app.orders")
	h.createJSONCollection(t, "app.users")
	h.createJSONCollection(t, "other.logs")

	ctx := context.Background()
	watcher := h.dialClient(t)
	writer := h.dialClient(t)

	// Open collection-scoped watch with updateLookup.
	openRes, err := watcher.WatchOpen(ctx, WatchOpenOptions{
		Collection:   "app.orders",
		FullDocument: "updateLookup",
		BufferSize:   64,
	})
	if err != nil {
		t.Fatalf("WatchOpen: %v", err)
	}
	if openRes.WatchID == 0 || len(openRes.ResumeToken) != 13 {
		t.Fatalf("unexpected WatchOpenResult: id=%d tokLen=%d", openRes.WatchID, len(openRes.ResumeToken))
	}

	// Non-blocking WatchNext with no events returns empty slice + 13-byte postBatchResumeToken.
	emptyRes, err := watcher.WatchNext(ctx, openRes.WatchID, 16, 20)
	if err != nil {
		t.Fatalf("WatchNext empty: %v", err)
	}
	if len(emptyRes.Events) != 0 || len(emptyRes.PostBatchResumeToken) != 13 {
		t.Fatalf("expected empty batch with 13-byte token, got events=%d tokLen=%d", len(emptyRes.Events), len(emptyRes.PostBatchResumeToken))
	}

	// Write events via multi-doc transaction (insert + update + delete).
	tx1, err := writer.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("BeginTxn: %v", err)
	}
	if err := writer.TxnInsert(ctx, tx1, "app.orders", []byte("o1"), []byte(`{"_id":"o1","amt":10}`)); err != nil {
		t.Fatalf("TxnInsert o1: %v", err)
	}
	if err := writer.TxnInsert(ctx, tx1, "other.logs", []byte("l1"), []byte(`{"_id":"l1"}`)); err != nil {
		t.Fatalf("TxnInsert l1: %v", err)
	}
	if err := writer.CommitTxn(ctx, tx1); err != nil {
		t.Fatalf("CommitTxn 1: %v", err)
	}

	tx2, err := writer.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("BeginTxn 2: %v", err)
	}
	if found, mod, err := writer.TxnUpdate(ctx, tx2, "app.orders", []byte("o1"), []byte(`{"_id":"o1","amt":20}`)); err != nil || !found || !mod {
		t.Fatalf("TxnUpdate o1: found=%v mod=%v err=%v", found, mod, err)
	}
	if err := writer.CommitTxn(ctx, tx2); err != nil {
		t.Fatalf("CommitTxn 2: %v", err)
	}

	tx3, err := writer.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("BeginTxn 3: %v", err)
	}
	if deleted, err := writer.TxnDelete(ctx, tx3, "app.orders", []byte("o1")); err != nil || !deleted {
		t.Fatalf("TxnDelete o1: deleted=%v err=%v", deleted, err)
	}
	if err := writer.CommitTxn(ctx, tx3); err != nil {
		t.Fatalf("CommitTxn 3: %v", err)
	}

	// Drain all 3 events for app.orders (other.logs must be filtered out).
	batch, err := watcher.WatchNext(ctx, openRes.WatchID, 16, 200)
	if err != nil {
		t.Fatalf("WatchNext: %v", err)
	}
	if len(batch.Events) != 3 {
		t.Fatalf("expected 3 events, got %d: %+v", len(batch.Events), batch.Events)
	}
	if batch.Events[0].OperationType != collections.ChangeOpInsert || !bytes.Equal(batch.Events[0].DocumentID, []byte("o1")) || len(batch.Events[0].Token) != 13 {
		t.Fatalf("unexpected event[0]: %+v", batch.Events[0])
	}
	if batch.Events[1].OperationType != collections.ChangeOpUpdate || string(batch.Events[1].PriorDocument) != `{"_id":"o1","amt":10}` {
		t.Fatalf("unexpected event[1]: %+v", batch.Events[1])
	}
	if batch.Events[2].OperationType != collections.ChangeOpDelete || !bytes.Equal(batch.Events[2].DocumentID, []byte("o1")) {
		t.Fatalf("unexpected event[2]: %+v", batch.Events[2])
	}
	if !bytes.Equal(batch.PostBatchResumeToken, batch.Events[2].Token) {
		t.Fatalf("postBatchResumeToken mismatch: got %x want %x", batch.PostBatchResumeToken, batch.Events[2].Token)
	}

	// Close watch 1 and verify idempotency + post-close WatchNext error.
	closed, err := watcher.WatchClose(ctx, openRes.WatchID)
	if err != nil || !closed {
		t.Fatalf("WatchClose: closed=%v err=%v", closed, err)
	}
	closedAgain, err := watcher.WatchClose(ctx, openRes.WatchID)
	if err != nil || closedAgain {
		t.Fatalf("second WatchClose: closed=%v err=%v", closedAgain, err)
	}
	if _, err := watcher.WatchNext(ctx, openRes.WatchID, 4, 10); err == nil {
		t.Fatal("expected error calling WatchNext on closed watchID")
	}

	// ResumeAfter event[0] using CollectionPrefix "app." and verify replay of events[1..2].
	resumed, err := watcher.WatchOpen(ctx, WatchOpenOptions{
		CollectionPrefix: "app.",
		ResumeAfter:      batch.Events[0].Token,
	})
	if err != nil {
		t.Fatalf("WatchOpen ResumeAfter: %v", err)
	}
	replay, err := watcher.WatchNext(ctx, resumed.WatchID, 16, 100)
	if err != nil {
		t.Fatalf("WatchNext replay: %v", err)
	}
	if len(replay.Events) != 2 {
		t.Fatalf("expected 2 replayed events, got %d", len(replay.Events))
	}
	if replay.Events[0].OperationType != collections.ChangeOpUpdate || replay.Events[1].OperationType != collections.ChangeOpDelete {
		t.Fatalf("unexpected replayed op types: %s, %s", replay.Events[0].OperationType, replay.Events[1].OperationType)
	}
	if _, err := watcher.WatchClose(ctx, resumed.WatchID); err != nil {
		t.Fatalf("WatchClose resumed: %v", err)
	}
}

func TestNativeWire_WatchDropCollectionInvalidation(t *testing.T) {
	h := newTxnWatchTestHarness(t)
	h.createJSONCollection(t, "ephemeral")

	ctx := context.Background()
	watcher := h.dialClient(t)
	writer := h.dialClient(t)

	openRes, err := watcher.WatchOpen(ctx, WatchOpenOptions{
		Collection: "ephemeral",
	})
	if err != nil {
		t.Fatalf("WatchOpen: %v", err)
	}

	if _, err := writer.InsertBatch(ctx, "ephemeral", collections.DocumentFormatJSON,
		[][]byte{[]byte("e1")}, [][]byte{[]byte(`{"_id":"e1"}`)}, AckVisible); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	dropped, err := writer.DropCollection(ctx, "ephemeral")
	if err != nil || !dropped {
		t.Fatalf("DropCollection: dropped=%v err=%v", dropped, err)
	}

	var got []WatchEvent
	deadline := time.Now().Add(2 * time.Second)
	for len(got) < 3 && time.Now().Before(deadline) {
		res, err := watcher.WatchNext(ctx, openRes.WatchID, 16, 100)
		if err != nil {
			t.Fatalf("WatchNext: %v", err)
		}
		got = append(got, res.Events...)
	}
	if len(got) != 3 {
		t.Fatalf("expected 3 events (insert, drop, invalidate), got %d: %+v", len(got), got)
	}
	if got[0].OperationType != collections.ChangeOpInsert ||
		got[1].OperationType != collections.ChangeOpDrop ||
		got[2].OperationType != collections.ChangeOpInvalidate {
		t.Fatalf("unexpected event sequence: %s -> %s -> %s",
			got[0].OperationType, got[1].OperationType, got[2].OperationType)
	}
	for i, ev := range got {
		if len(ev.Token) != 13 {
			t.Fatalf("event[%d] token len=%d want 13", i, len(ev.Token))
		}
	}
}

func TestNativeWire_WatchDisconnectAutoClose(t *testing.T) {
	h := newTxnWatchTestHarness(t)
	h.createJSONCollection(t, "stream_col")

	ctx := context.Background()
	conn, err := net.Dial("tcp", h.addr)
	if err != nil {
		t.Fatalf("net.Dial: %v", err)
	}
	c := NewClient(conn)
	if err := c.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if _, err := c.WatchOpen(ctx, WatchOpenOptions{Collection: "stream_col"}); err != nil {
		t.Fatalf("WatchOpen: %v", err)
	}
	// Disconnect abruptly without calling WatchClose.
	_ = c.Close()
	time.Sleep(30 * time.Millisecond)

	// Subsequent writes and clean shutdown must complete without blocking or leaking.
	writer := h.dialClient(t)
	if _, err := writer.InsertBatch(ctx, "stream_col", collections.DocumentFormatJSON,
		[][]byte{[]byte("s1")}, [][]byte{[]byte(`{"_id":"s1"}`)}, AckVisible); err != nil {
		t.Fatalf("InsertBatch after watcher disconnect: %v", err)
	}
}

func TestNativeWire_WatchNextCanceledOnServerClose(t *testing.T) {
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	defer db.Close()
	mgr := collections.NewCollectionManager(db)
	defer mgr.Close()
	if err := mgr.EnableChangeStreamHistory(64); err != nil {
		t.Fatalf("EnableChangeStreamHistory: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "events",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	server := NewServer(ServerOptions{Collections: mgr, Backend: db})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	serveCh := make(chan error, 1)
	go func() {
		serveCh <- server.Serve(context.Background(), ln)
	}()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		_ = server.Close()
		t.Fatalf("net.Dial: %v", err)
	}
	client := NewClient(conn)
	defer client.Close()
	if err := client.Hello(context.Background()); err != nil {
		_ = server.Close()
		t.Fatalf("Hello: %v", err)
	}
	openRes, err := client.WatchOpen(context.Background(), WatchOpenOptions{Collection: "events"})
	if err != nil {
		_ = server.Close()
		t.Fatalf("WatchOpen: %v", err)
	}

	watchErrCh := make(chan error, 1)
	go func() {
		_, err := client.WatchNext(context.Background(), openRes.WatchID, 16, 60000)
		watchErrCh <- err
	}()

	// Allow WatchNext to enter stream.Next(waitCtx) on the server.
	time.Sleep(50 * time.Millisecond)

	start := time.Now()
	if err := server.Close(); err != nil {
		t.Fatalf("server.Close: %v", err)
	}
	elapsed := time.Since(start)
	if elapsed >= time.Second {
		t.Fatalf("server.Close took %v while WatchNext(MaxTimeMS=60000) was pending; want < 1s", elapsed)
	}

	select {
	case err := <-watchErrCh:
		if err == nil {
			t.Fatalf("expected WatchNext error on server close, got nil")
		}
	case <-time.After(time.Second):
		t.Fatalf("WatchNext did not return promptly after server.Close")
	}

	select {
	case <-serveCh:
	case <-time.After(time.Second):
		t.Fatalf("server.Serve did not exit after server.Close")
	}
}

func TestNativeWire_WatchNextBatchBoundedBySectionLimit(t *testing.T) {
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	defer db.Close()
	mgr := collections.NewCollectionManager(db)
	defer mgr.Close()
	if err := mgr.EnableChangeStreamHistory(256); err != nil {
		t.Fatalf("EnableChangeStreamHistory: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "big_events",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	limits := iwire.DefaultLimits()
	limits.MaxSectionLen = 8192
	server := NewServer(ServerOptions{
		Collections: mgr,
		Backend:     db,
		Limits:      limits,
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	serveCh := make(chan error, 1)
	go func() {
		serveCh <- server.Serve(ctx, ln)
	}()
	t.Cleanup(func() {
		cancel()
		_ = server.Close()
		_ = ln.Close()
		<-serveCh
	})

	dialLimited := func() *Client {
		conn, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatalf("net.Dial: %v", err)
		}
		c := NewClient(conn)
		c.limits.MaxSectionLen = limits.MaxSectionLen
		if err := c.Hello(ctx); err != nil {
			_ = c.Close()
			t.Fatalf("Hello: %v", err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}

	watcher := dialLimited()

	openRes, err := watcher.WatchOpen(ctx, WatchOpenOptions{
		Collection: "big_events",
		BufferSize: 64,
	})
	if err != nil {
		t.Fatalf("WatchOpen: %v", err)
	}

	col, err := mgr.OpenCollection("big_events")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Write 10 documents (~1600 bytes each) so all 10 buffered together exceed
	// MaxSectionLen (8192) and must be split across multiple WatchNext calls.
	const totalDocs = 10
	pad := strings.Repeat("x", 1500)
	for i := 0; i < totalDocs; i++ {
		id := []byte(fmt.Sprintf("d%02d", i))
		doc := []byte(fmt.Sprintf(`{"_id":"d%02d","pad":"%s"}`, i, pad))
		if _, err := col.Insert(id, doc); err != nil {
			t.Fatalf("col.Insert(%d): %v", i, err)
		}
	}

	var gotIDs []string
	var firstSplitPostToken []byte
	var firstSplitCount int
	batches := 0
	for len(gotIDs) < totalDocs {
		res, err := watcher.WatchNext(ctx, openRes.WatchID, 100, 1000)
		if err != nil {
			t.Fatalf("WatchNext batch %d: %v", batches, err)
		}
		if len(res.Events) == 0 {
			t.Fatalf("WatchNext batch %d returned 0 events after receiving %d/%d", batches, len(gotIDs), totalDocs)
		}
		batches++
		if batches == 1 {
			firstSplitPostToken = append([]byte(nil), res.PostBatchResumeToken...)
			firstSplitCount = len(res.Events)
			lastEvTok := res.Events[len(res.Events)-1].Token
			if !bytes.Equal(firstSplitPostToken, lastEvTok) {
				t.Fatalf("first split PostBatchResumeToken did not match last delivered event token")
			}
		}
		for _, ev := range res.Events {
			gotIDs = append(gotIDs, string(ev.DocumentID))
		}
	}
	if batches < 2 {
		t.Fatalf("expected events to split across multiple WatchNext calls, got %d batch(es)", batches)
	}
	for i := 0; i < totalDocs; i++ {
		want := fmt.Sprintf("d%02d", i)
		if gotIDs[i] != want {
			t.Fatalf("event %d docID=%q want %q", i, gotIDs[i], want)
		}
	}

	// Verify resuming from the first split batch PostBatchResumeToken delivers
	// the exact remaining events without skipping the deferred event.
	resumedOpen, err := watcher.WatchOpen(ctx, WatchOpenOptions{
		Collection:  "big_events",
		ResumeAfter: firstSplitPostToken,
		BufferSize:  64,
	})
	if err != nil {
		t.Fatalf("resumed WatchOpen: %v", err)
	}
	var resumedIDs []string
	for len(resumedIDs) < totalDocs-firstSplitCount {
		res, err := watcher.WatchNext(ctx, resumedOpen.WatchID, 100, 1000)
		if err != nil {
			t.Fatalf("resumed WatchNext: %v", err)
		}
		if len(res.Events) == 0 {
			t.Fatalf("resumed WatchNext returned 0 events after %d/%d", len(resumedIDs), totalDocs-firstSplitCount)
		}
		for _, ev := range res.Events {
			resumedIDs = append(resumedIDs, string(ev.DocumentID))
		}
	}
	for i, got := range resumedIDs {
		want := fmt.Sprintf("d%02d", firstSplitCount+i)
		if got != want {
			t.Fatalf("resumed event %d docID=%q want %q", i, got, want)
		}
	}

	// Verify a single event exceeding the section budget returns ErrResourceExhausted
	// without silently dropping the event.
	oversizeDoc := []byte(fmt.Sprintf(`{"_id":"huge","pad":"%s"}`, strings.Repeat("z", 6000)))
	if _, err := col.Insert([]byte("huge"), oversizeDoc); err != nil {
		t.Fatalf("Insert oversize: %v", err)
	}
	_, err = watcher.WatchNext(ctx, openRes.WatchID, 10, 1000)
	if !isRemoteError(err, iwire.ErrResourceExhausted) {
		t.Fatalf("oversize WatchNext err=%v, want ErrResourceExhausted", err)
	}
	// Repeating WatchNext still sees the retained oversize event (not dropped).
	_, err = watcher.WatchNext(ctx, openRes.WatchID, 10, 1000)
	if !isRemoteError(err, iwire.ErrResourceExhausted) {
		t.Fatalf("second oversize WatchNext err=%v, want ErrResourceExhausted (event must not be dropped)", err)
	}
}

func TestNativeWire_InProcessClientCloseCleansTxnAndWatch(t *testing.T) {
	h := newTxnWatchTestHarness(t)
	h.createJSONCollection(t, "items")

	ctx := context.Background()
	inProc, cleanup, err := NewInProcessClient(ctx, h.server)
	if err != nil {
		t.Fatalf("NewInProcessClient: %v", err)
	}

	txnID, err := inProc.BeginTxn(ctx)
	if err != nil {
		t.Fatalf("BeginTxn: %v", err)
	}
	if err := inProc.TxnInsert(ctx, txnID, "items", []byte("i1"), []byte(`{"_id":"i1","v":1}`)); err != nil {
		t.Fatalf("TxnInsert: %v", err)
	}
	openRes, err := inProc.WatchOpen(ctx, WatchOpenOptions{Collection: "items"})
	if err != nil {
		t.Fatalf("WatchOpen: %v", err)
	}

	// Capture references to the internal txnWatch state and ChangeStream before closing.
	tw := inProc.local.state.ensureTxnWatchState()
	tw.mu.Lock()
	if len(tw.txns) != 1 || len(tw.watches) != 1 {
		tw.mu.Unlock()
		t.Fatalf("expected 1 open txn and 1 open watch, got txns=%d watches=%d", len(tw.txns), len(tw.watches))
	}
	w := tw.watches[openRes.WatchID]
	tw.mu.Unlock()
	if w == nil || w.stream == nil {
		t.Fatalf("expected non-nil serverWatch stream for watch %d", openRes.WatchID)
	}

	// Close the in-process client without committing the transaction or closing the watch.
	if err := cleanup(); err != nil {
		t.Fatalf("in-process cleanup: %v", err)
	}

	tw.mu.Lock()
	closed := tw.closed
	remTxns := len(tw.txns)
	remWatches := len(tw.watches)
	tw.mu.Unlock()
	if !closed || remTxns != 0 || remWatches != 0 {
		t.Fatalf("in-process close did not clean txn/watch state: closed=%v txns=%d watches=%d", closed, remTxns, remWatches)
	}

	// Underlying ChangeStream must be closed.
	nextCtx, nextCancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer nextCancel()
	if _, err := w.stream.Next(nextCtx); err == nil {
		t.Fatalf("expected closed ChangeStream error after in-process client close, got nil")
	}

	// Uncommitted transaction must have been aborted: a second client can insert the same doc ID.
	other := h.dialClient(t)
	if _, err := other.InsertBatch(ctx, "items", collections.DocumentFormatJSON,
		[][]byte{[]byte("i1")}, [][]byte{[]byte(`{"_id":"i1","v":2}`)}, AckVisible); err != nil {
		t.Fatalf("InsertBatch after in-process txn auto-abort: %v", err)
	}
	col, err := h.mgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("OpenCollection(items): %v", err)
	}
	got, err := col.Get([]byte("i1"))
	if err != nil {
		t.Fatalf("col.Get(i1): %v", err)
	}
	if !strings.Contains(string(got), `"v":2`) {
		t.Fatalf("unexpected doc after auto-abort: %s", string(got))
	}
}

func BenchmarkNativeWire_TxnCommit(b *testing.B) {
	h := newTxnWatchTestHarness(b)
	h.createJSONCollection(b, "accounts")
	h.createJSONCollection(b, "ledger")

	ctx := context.Background()
	c := h.dialClient(b)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		txnID, err := c.BeginTxn(ctx)
		if err != nil {
			b.Fatalf("BeginTxn: %v", err)
		}
		id := []byte(fmt.Sprintf("k%d", i))
		doc := []byte(fmt.Sprintf(`{"_id":"k%d","v":%d}`, i, i))
		if err := c.TxnInsert(ctx, txnID, "accounts", id, doc); err != nil {
			b.Fatalf("TxnInsert accounts: %v", err)
		}
		if err := c.TxnInsert(ctx, txnID, "ledger", id, doc); err != nil {
			b.Fatalf("TxnInsert ledger: %v", err)
		}
		if err := c.CommitTxn(ctx, txnID); err != nil {
			b.Fatalf("CommitTxn: %v", err)
		}
	}
}

func BenchmarkNativeWire_WatchDelivery(b *testing.B) {
	h := newTxnWatchTestHarness(b)
	h.createJSONCollection(b, "events")

	ctx := context.Background()
	watcher := h.dialClient(b)
	writer := h.dialClient(b)

	openRes, err := watcher.WatchOpen(ctx, WatchOpenOptions{
		Collection: "events",
		BufferSize: 1024,
	})
	if err != nil {
		b.Fatalf("WatchOpen: %v", err)
	}
	defer func() { _, _ = watcher.WatchClose(ctx, openRes.WatchID) }()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := []byte(fmt.Sprintf("e%d", i))
		doc := []byte(fmt.Sprintf(`{"_id":"e%d","n":%d}`, i, i))
		if _, err := writer.InsertBatch(ctx, "events", collections.DocumentFormatJSON,
			[][]byte{id}, [][]byte{doc}, AckVisible); err != nil {
			b.Fatalf("InsertBatch: %v", err)
		}
		res, err := watcher.WatchNext(ctx, openRes.WatchID, 16, 1000)
		if err != nil {
			b.Fatalf("WatchNext: %v", err)
		}
		if len(res.Events) != 1 {
			b.Fatalf("expected 1 event, got %d", len(res.Events))
		}
	}
}

func TestNativeWire_TxnCommitAckPolicyEnforcement(t *testing.T) {
	ctx := context.Background()

	t.Run("raft_committed_default_rejected_before_publication", func(t *testing.T) {
		dir := t.TempDir()
		db, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("backenddb.Open: %v", err)
		}
		t.Cleanup(func() { _ = db.Close() })

		mgr := collections.NewCollectionManager(db)
		t.Cleanup(func() { _ = mgr.Close() })
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "items",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}

		srv := NewServer(ServerOptions{
			Backend:          db,
			Collections:      mgr,
			DefaultAckPolicy: iwire.AckRaftCommitted,
		})
		t.Cleanup(func() { _ = srv.Close() })

		client, cleanup, err := NewInProcessClient(ctx, srv)
		if err != nil {
			t.Fatalf("NewInProcessClient: %v", err)
		}
		t.Cleanup(func() { _ = cleanup() })

		txnID, err := client.BeginTxn(ctx)
		if err != nil {
			t.Fatalf("BeginTxn: %v", err)
		}
		if err := client.TxnInsert(ctx, txnID, "items", []byte("k1"), []byte(`{"_id":"k1","v":1}`)); err != nil {
			t.Fatalf("TxnInsert: %v", err)
		}
		err = client.CommitTxn(ctx, txnID)
		var wireErr *WireError
		if !errors.As(err, &wireErr) || wireErr.Code != iwire.ErrDurabilityUnavailable {
			t.Fatalf("expected ErrDurabilityUnavailable, got %v", err)
		}
		// Transaction must remain open (not popped/committed) after pre-publication admission failure.
		if err := client.AbortTxn(ctx, txnID); err != nil {
			t.Fatalf("AbortTxn after rejected commit: %v", err)
		}
		col, err := mgr.OpenCollection("items")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if doc, err := col.Get([]byte("k1")); err != nil {
			t.Fatalf("Get: %v", err)
		} else if doc != nil {
			t.Fatalf("expected k1 absent after rejected ack policy, got doc=%q", string(doc))
		}
	})

	t.Run("synced_default_checkpoints_commit", func(t *testing.T) {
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
		srv := NewServer(ServerOptions{
			Backend:          db,
			Collections:      mgr,
			DefaultAckPolicy: iwire.AckSynced,
		})
		client, cleanup, err := NewInProcessClient(ctx, srv)
		if err != nil {
			_ = srv.Close()
			_ = mgr.Close()
			_ = db.Close()
			t.Fatalf("NewInProcessClient: %v", err)
		}

		txnID, err := client.BeginTxn(ctx)
		if err != nil {
			t.Fatalf("BeginTxn: %v", err)
		}
		if err := client.TxnInsert(ctx, txnID, "items", []byte("k2"), []byte(`{"_id":"k2","v":2}`)); err != nil {
			t.Fatalf("TxnInsert: %v", err)
		}
		if err := client.CommitTxn(ctx, txnID); err != nil {
			t.Fatalf("CommitTxn with AckSynced default: %v", err)
		}
		_ = cleanup()
		_ = srv.Close()
		_ = mgr.Close()
		if err := db.Close(); err != nil {
			t.Fatalf("db.Close: %v", err)
		}

		// Reopen and verify durable persistence.
		db2, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("backenddb.Open reopen: %v", err)
		}
		defer func() { _ = db2.Close() }()
		mgr2 := collections.NewCollectionManager(db2)
		defer func() { _ = mgr2.Close() }()
		col2, err := mgr2.OpenCollection("items")
		if err != nil {
			t.Fatalf("OpenCollection reopen: %v", err)
		}
		doc, err := col2.Get([]byte("k2"))
		if err != nil {
			t.Fatalf("Get reopen: %v", err)
		}
		if string(doc) != `{"_id":"k2","v":2}` {
			t.Fatalf("unexpected reopened doc: %q", string(doc))
		}
	})
}
