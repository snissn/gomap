package nativewire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func encodeWireTestDoc(t testing.TB, format collections.DocumentFormat, jsonText string) []byte {
	t.Helper()
	switch format {
	case collections.DocumentFormatTemplateV1:
		out, err := collections.EncodeTemplateV1DocumentJSON([]byte(jsonText))
		if err != nil {
			t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
		}
		return out
	case collections.DocumentFormatBSON:
		var doc bson.D
		if err := bson.UnmarshalExtJSON([]byte(jsonText), false, &doc); err != nil {
			t.Fatalf("UnmarshalExtJSON: %v", err)
		}
		raw, err := bson.Marshal(doc)
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		return raw
	default:
		return []byte(jsonText)
	}
}

func decodeWireTestDocMap(t testing.TB, format collections.DocumentFormat, raw []byte) map[string]any {
	t.Helper()
	var jsonBytes []byte
	switch format {
	case collections.DocumentFormatBSON:
		var err error
		jsonBytes, err = bson.MarshalExtJSON(bson.Raw(raw), false, false)
		if err != nil {
			t.Fatalf("MarshalExtJSON: %v", err)
		}
	default:
		jsonBytes = raw
	}
	var m map[string]any
	if err := json.Unmarshal(jsonBytes, &m); err != nil {
		t.Fatalf("json.Unmarshal(%q): %v", string(jsonBytes), err)
	}
	return m
}

func TestNativeWireTier1MultiFormatLifecycle(t *testing.T) {
	formats := []collections.DocumentFormat{
		collections.DocumentFormatTemplateV1,
		collections.DocumentFormatBSON,
		collections.DocumentFormatJSON,
	}
	for _, inProc := range []bool{false, true} {
		transport := "tcp"
		if inProc {
			transport = "inproc"
		}
		for _, format := range formats {
			t.Run(transport+"_"+string(format), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				var (
					client  *Client
					cleanup func()
				)
				if inProc {
					_, server, _, _ := serveCollectionPipeWithServer(t)
					c, cClose, err := NewInProcessClient(ctx, server)
					if err != nil {
						t.Fatalf("NewInProcessClient: %v", err)
					}
					client = c
					cleanup = func() {
						_ = cClose()
					}
				} else {
					c, _, _ := serveCollectionPipe(t)
					if err := c.Hello(ctx); err != nil {
						t.Fatalf("Hello: %v", err)
					}
					client = c
					cleanup = func() {}
				}
				defer cleanup()

				meta := collections.CollectionMeta{
					Name:    "app.users",
					Options: collections.CollectionOptions{DocumentFormat: format},
					Indexes: []collections.IndexDefinition{
						{Name: "dept_1", Field: "dept", ValueType: collections.IndexValueBSONOrderedV2},
						{Name: "age_1", Field: "age", ValueType: collections.IndexValueBSONOrderedV2},
					},
				}
				if _, err := client.CreateCollection(ctx, meta); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				ref := CollectionNameRef("app.users")

				ids := [][]byte{[]byte("u1"), []byte("u2"), []byte("u3")}
				docs := [][]byte{
					encodeWireTestDoc(t, format, `{"_id":"u1","dept":"eng","age":25,"score":10}`),
					encodeWireTestDoc(t, format, `{"_id":"u2","dept":"eng","age":35,"score":30}`),
					encodeWireTestDoc(t, format, `{"_id":"u3","dept":"ops","age":45,"score":20}`),
				}
				if _, err := client.InsertBatch(ctx, "app.users", format, ids, docs, AckVisible); err != nil {
					t.Fatalf("InsertBatch: %v", err)
				}

				// EstimatedDocumentCount
				est, err := client.EstimatedDocumentCount(ctx, ref)
				if err != nil || est != 3 {
					t.Fatalf("EstimatedDocumentCount=(%d, %v), want (3, nil)", est, err)
				}

				// CountDocuments (covering)
				cnt, err := client.CountDocuments(ctx, ref, collections.DocumentFilter{
					Predicates: []collections.FieldPredicate{{Field: "dept", Op: collections.FilterOpEq, Value: collections.FieldString("eng")}},
				}, collections.CountOptions{})
				if err != nil || cnt.Count != 2 || !cnt.Covering || cnt.PrimaryDocsRead != 0 {
					t.Fatalf("CountDocuments=%+v err=%v", cnt, err)
				}

				// Distinct (covering)
				dist, err := client.Distinct(ctx, ref, "dept", collections.DocumentFilter{}, collections.DistinctOptions{})
				if err != nil || len(dist.Values) != 2 || !dist.Covering || dist.PrimaryDocsRead != 0 {
					t.Fatalf("Distinct=%+v err=%v", dist, err)
				}

				// RunCoveringIndexQuery directly
				cov, err := client.RunCoveringIndexQuery(ctx, ref, collections.CoveringIndexQueryRequest{
					IndexName: "dept_1",
					Kind:      collections.CoveringIndexQueryCount,
					Lower:     collections.IndexRangeBound{Value: "eng", Inclusive: true},
					Upper:     collections.IndexRangeBound{Value: "eng", Inclusive: true},
				})
				if err != nil || cov.Count != 2 || cov.Diagnostics.PrimaryDocsRead != 0 {
					t.Fatalf("RunCoveringIndexQuery=%+v err=%v", cov, err)
				}

				// MutateDocument ($inc + $mul + $set)
				mutRes, err := client.MutateDocument(ctx, ref, []byte("u1"), collections.DocumentMutation{
					Ops: []collections.FieldMutation{
						{Op: collections.FieldOpInc, Path: "age", Value: collections.FieldInt64(5)},
						{Op: collections.FieldOpMul, Path: "score", Value: collections.FieldInt64(2)},
					},
				}, collections.MutateOptions{})
				if err != nil || mutRes.MatchedCount != 1 || mutRes.ModifiedCount != 1 {
					t.Fatalf("MutateDocument=%+v err=%v", mutRes, err)
				}

				// MutateByFilter (multi)
				mutMany, err := client.MutateByFilter(ctx, ref, collections.DocumentFilter{
					Predicates: []collections.FieldPredicate{{Field: "dept", Op: collections.FilterOpEq, Value: collections.FieldString("eng")}},
				}, collections.DocumentMutation{
					Ops: []collections.FieldMutation{{Op: collections.FieldOpInc, Path: "age", Value: collections.FieldInt64(1)}},
				}, collections.MutateByFilterOptions{Multi: true})
				if err != nil || mutMany.MatchedCount != 2 || mutMany.ModifiedCount != 2 {
					t.Fatalf("MutateByFilter=%+v err=%v", mutMany, err)
				}

				// FindAndModify (remove + sort desc)
				remRes, err := client.FindAndModify(ctx, ref, collections.FindAndModifyRequest{
					Sort:   &collections.FindAndModifySort{Field: "score", Descending: true},
					Remove: true,
				})
				if err != nil || !remRes.Found {
					t.Fatalf("FindAndModify remove=%+v err=%v", remRes, err)
				}
				if m := decodeWireTestDocMap(t, format, remRes.Document); m["_id"] != "u2" {
					t.Fatalf("expected u2 removed, got %v", m)
				}

				// DeleteByFilter
				delN, err := client.DeleteByFilter(ctx, ref, collections.DocumentFilter{
					Predicates: []collections.FieldPredicate{{Field: "dept", Op: collections.FilterOpEq, Value: collections.FieldString("ops")}},
				}, collections.DeleteByFilterOptions{Multi: true})
				if err != nil || delN != 1 {
					t.Fatalf("DeleteByFilter=(%d, %v), want (1, nil)", delN, err)
				}

				// DropCollectionsByPrefix
				dropped, err := client.DropCollectionsByPrefix(ctx, "app.")
				if err != nil || len(dropped) != 1 || dropped[0] != "app.users" {
					t.Fatalf("DropCollectionsByPrefix=(%v, %v), want ([app.users], nil)", dropped, err)
				}
			})
		}
	}
}

func TestNativeWireRetryableWritesAndReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, _, _ := serveCollectionPipe(t)
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if _, err := client.CreateCollection(ctx, collections.CollectionMeta{
		Name:    "counters",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if _, err := client.InsertBatch(ctx, "counters", collections.DocumentFormatJSON,
		[][]byte{[]byte("c1")},
		[][]byte{[]byte(`{"_id":"c1","n":10}`)},
		AckVisible,
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	var sid [16]byte
	copy(sid[:], "session-uuid-001")
	ref := CollectionNameRef("counters")
	mut := collections.DocumentMutation{
		Ops: []collections.FieldMutation{{Op: collections.FieldOpInc, Path: "n", Value: collections.FieldInt64(5)}},
	}

	// Execute txn 1 once, then replay txn 1 twice: counter must only increment ONCE (10 -> 15).
	retryCtx1 := WithRetryWriteKey(ctx, sid, 1, 0)
	res1, err := client.MutateDocument(retryCtx1, ref, []byte("c1"), mut, collections.MutateOptions{})
	if err != nil || res1.ModifiedCount != 1 {
		t.Fatalf("initial retryable MutateDocument=%+v err=%v", res1, err)
	}
	resReplay, err := client.MutateDocument(retryCtx1, ref, []byte("c1"), mut, collections.MutateOptions{})
	if err != nil || resReplay.ModifiedCount != 1 {
		t.Fatalf("replayed retryable MutateDocument=%+v err=%v", resReplay, err)
	}
	docs, present, err := client.GetMany(ctx, "counters", [][]byte{[]byte("c1")})
	if err != nil || !present[0] {
		t.Fatalf("GetMany c1 err=%v present=%v", err, present)
	}
	if m := decodeWireTestDocMap(t, collections.DocumentFormatJSON, docs[0]); m["n"] != float64(15) {
		t.Fatalf("counter after replay = %v, want 15 (must not double-apply)", m["n"])
	}

	// Advance to txn 2, then stale txn 1 must be rejected with ErrIdempotencyConflict.
	retryCtx2 := WithRetryWriteKey(ctx, sid, 2, 0)
	if _, err := client.MutateDocument(retryCtx2, ref, []byte("c1"), mut, collections.MutateOptions{}); err != nil {
		t.Fatalf("txn 2 MutateDocument: %v", err)
	}
	if _, err := client.MutateDocument(retryCtx1, ref, []byte("c1"), mut, collections.MutateOptions{}); !isRemoteError(err, iwire.ErrIdempotencyConflict) {
		t.Fatalf("stale txn 1 err=%v, want ErrIdempotencyConflict", err)
	}

	// EndRetrySessions evicts session state.
	removed, err := client.EndRetrySessions(ctx, [][16]byte{sid})
	if err != nil || removed != 1 {
		t.Fatalf("EndRetrySessions=(%d, %v), want (1, nil)", removed, err)
	}
}

func TestNativeRetryWriteCacheOversizedReplyPreventsReexecution(t *testing.T) {
	// Unit-level: sequential retry and concurrent waiter on a >256 KiB reply
	// must NOT re-execute the committed mutation.
	var cache nativeRetryWriteCache
	var sid [16]byte
	copy(sid[:], "oversized-sess-1")
	key := RetryWriteKey{SessionUUID: sid, TxnNumber: 1, StmtID: 0}
	oversized := make([]byte, retryCacheMaxSingleReply+1024)

	outcome, _, _, res, err := cache.Reserve(key, iwire.CommandFindAndModify, 0, nil)
	if err != nil || outcome != retryOutcomeExecute || res == nil {
		t.Fatalf("initial Reserve=(%v, %v, %v), want execute", outcome, res, err)
	}

	waiterDone := make(chan error, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		wOutcome, _, _, wRes, wErr := cache.Reserve(key, iwire.CommandFindAndModify, 0, nil)
		if wOutcome == retryOutcomeExecute || wRes != nil {
			waiterDone <- protocolError(iwire.ErrInternal, "concurrent waiter unexpectedly allowed to re-execute")
			return
		}
		waiterDone <- wErr
	}()
	// Give the concurrent waiter a moment to attach to the in-flight entry.
	time.Sleep(10 * time.Millisecond)

	cache.Complete(res, oversized, iwire.AckSynced, nil)
	wg.Wait()
	if wErr := <-waiterDone; codeOf(wErr) != iwire.ErrIdempotencyConflict {
		t.Fatalf("concurrent waiter err=%v (code=%d), want ErrIdempotencyConflict", wErr, codeOf(wErr))
	}

	// Sequential retry must also return ErrIdempotencyConflict without re-executing.
	outcome2, _, _, res2, err2 := cache.Reserve(key, iwire.CommandFindAndModify, 0, nil)
	if outcome2 == retryOutcomeExecute || res2 != nil || codeOf(err2) != iwire.ErrIdempotencyConflict {
		t.Fatalf("sequential retry Reserve=(%v, %v, %v), want ErrIdempotencyConflict", outcome2, res2, err2)
	}

	// End-to-end client/server test: FindAndModify returning a >256 KiB document
	// with WithRetryWriteKey commits once and rejects retry instead of double-incrementing.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fix := openCOWBSONFixture(t, treedb.ProfileFast, t.TempDir())
	client := fix.client
	if _, err := client.CreateCollection(ctx, collections.CollectionMeta{
		Name: "bigdocs",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	bigBlob := strings.Repeat("x", retryCacheMaxSingleReply+4096)
	rawDoc := []byte(`{"_id":"b1","n":1,"blob":"` + bigBlob + `"}`)
	if _, err := client.InsertBatch(ctx, "bigdocs", collections.DocumentFormatJSON,
		[][]byte{[]byte("b1")}, [][]byte{rawDoc}, AckVisible); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	ref := CollectionNameRef("bigdocs")
	mut := collections.DocumentMutation{
		Ops: []collections.FieldMutation{{Op: collections.FieldOpInc, Path: "n", Value: collections.FieldInt64(1)}},
	}
	var e2eSID [16]byte
	copy(e2eSID[:], "oversized-e2e-01")
	retryCtx := WithRetryWriteKey(ctx, e2eSID, 1, 0)
	famReq := collections.FindAndModifyRequest{
		Filter:    collections.DocumentFilter{Predicates: []collections.FieldPredicate{{Field: "_id", Op: collections.FilterOpEq, Value: collections.FieldString("b1")}}},
		Mutation:  &mut,
		ReturnNew: true,
	}
	got1, err := client.FindAndModify(retryCtx, ref, famReq)
	if err != nil || !got1.Found {
		t.Fatalf("initial oversized FindAndModify=(%+v, %v)", got1, err)
	}
	if _, err := client.FindAndModify(retryCtx, ref, famReq); !isRemoteError(err, iwire.ErrIdempotencyConflict) {
		t.Fatalf("retry oversized FindAndModify err=%v, want ErrIdempotencyConflict", err)
	}
	docs, present, err := client.GetMany(ctx, "bigdocs", [][]byte{[]byte("b1")})
	if err != nil || !present[0] {
		t.Fatalf("GetMany b1 err=%v present=%v", err, present)
	}
	if m := decodeWireTestDocMap(t, collections.DocumentFormatJSON, docs[0]); m["n"] != float64(2) {
		t.Fatalf("oversized retry mutated doc twice: n=%v want 2", m["n"])
	}
}

func TestNativeWireTier1RejectsUnsupportedAckBeforeMutation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, _, _ := serveCollectionPipeWithOptions(t, ServerOptions{DefaultAckPolicy: iwire.AckRaftCommitted})
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if _, err := client.CreateCollection(ctx, collections.CollectionMeta{
		Name:    "ack_check",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	// Seed directly with AckVisible so the initial document exists.
	if _, err := client.InsertBatch(ctx, "ack_check", collections.DocumentFormatJSON,
		[][]byte{[]byte("d1")}, [][]byte{[]byte(`{"_id":"d1","a":15}`)}, AckVisible); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	ref := CollectionNameRef("ack_check")
	mut := collections.DocumentMutation{
		Ops: []collections.FieldMutation{{Op: collections.FieldOpInc, Path: "a", Value: collections.FieldInt64(1)}},
	}
	// DefaultAckPolicy is AckRaftCommitted on a single-node server: mutation must
	// be rejected BEFORE mutating {"a":15}.
	if _, err := client.MutateDocument(ctx, ref, []byte("d1"), mut, collections.MutateOptions{}); !isRemoteError(err, iwire.ErrDurabilityUnavailable) {
		t.Fatalf("MutateDocument with AckRaftCommitted err=%v, want ErrDurabilityUnavailable", err)
	}
	docs, present, err := client.GetMany(ctx, "ack_check", [][]byte{[]byte("d1")})
	if err != nil || !present[0] {
		t.Fatalf("GetMany d1 err=%v present=%v", err, present)
	}
	if m := decodeWireTestDocMap(t, collections.DocumentFormatJSON, docs[0]); m["a"] != float64(15) {
		t.Fatalf("document was mutated despite rejected ack policy: a=%v want 15", m["a"])
	}
}

func TestNativeRetryWriteCacheEnforcesPerSessionBudget(t *testing.T) {
	var cache nativeRetryWriteCache
	var sid [16]byte
	copy(sid[:], "budget-session-1")

	// Fill session byte budget with two 256 KiB replies (512 KiB total).
	chunk := make([]byte, retryCacheMaxSingleReply)
	for stmt := int32(0); stmt < 2; stmt++ {
		key := RetryWriteKey{SessionUUID: sid, TxnNumber: 1, StmtID: stmt}
		outcome, _, _, res, err := cache.Reserve(key, iwire.CommandInsertBatch, 0, nil)
		if err != nil || outcome != retryOutcomeExecute || res == nil {
			t.Fatalf("stmt %d Reserve=(%v, %v, %v), want execute", stmt, outcome, res, err)
		}
		cache.Complete(res, chunk, iwire.AckSynced, nil)
	}
	// Third distinct stmt in same session/txn must be rejected before execution.
	key3 := RetryWriteKey{SessionUUID: sid, TxnNumber: 1, StmtID: 2}
	if _, _, _, _, err := cache.Reserve(key3, iwire.CommandInsertBatch, 0, nil); codeOf(err) != iwire.ErrResourceExhausted {
		t.Fatalf("stmt 2 over session byte budget err=%v, want ErrResourceExhausted", err)
	}

	// Separate session hitting statement count limit.
	var sid2 [16]byte
	copy(sid2[:], "budget-session-2")
	for stmt := int32(0); stmt < retryCacheMaxStmtsPerSession; stmt++ {
		key := RetryWriteKey{SessionUUID: sid2, TxnNumber: 1, StmtID: stmt}
		_, _, _, res, err := cache.Reserve(key, iwire.CommandMutateDocuments, 0, nil)
		if err != nil {
			t.Fatalf("sid2 stmt %d Reserve: %v", stmt, err)
		}
		cache.Complete(res, []byte("ok"), iwire.AckSynced, nil)
	}
	if _, _, _, _, err := cache.Reserve(RetryWriteKey{SessionUUID: sid2, TxnNumber: 1, StmtID: retryCacheMaxStmtsPerSession}, iwire.CommandMutateDocuments, 0, nil); codeOf(err) != iwire.ErrResourceExhausted {
		t.Fatalf("sid2 over stmt limit err=%v, want ErrResourceExhausted", err)
	}
}

func TestNativeRetryWriteCachePartialFailureAndStaleInFlightIsolation(t *testing.T) {
	// 1. Completing an older txn's reservation must NOT remove a newer txn's in-flight reservation.
	var cache nativeRetryWriteCache
	var sid [16]byte
	copy(sid[:], "inflight-iso-001")
	k1 := RetryWriteKey{SessionUUID: sid, TxnNumber: 1, StmtID: 0}
	k2 := RetryWriteKey{SessionUUID: sid, TxnNumber: 2, StmtID: 0}

	o1, _, _, res1, err1 := cache.Reserve(k1, iwire.CommandMutateDocuments, 0, nil)
	if err1 != nil || o1 != retryOutcomeExecute || res1 == nil {
		t.Fatalf("k1 Reserve=(%v, %v, %v)", o1, res1, err1)
	}
	o2, _, _, res2, err2 := cache.Reserve(k2, iwire.CommandMutateDocuments, 0, nil)
	if err2 != nil || o2 != retryOutcomeExecute || res2 == nil {
		t.Fatalf("k2 Reserve=(%v, %v, %v)", o2, res2, err2)
	}
	// Complete k1 while k2 is still in flight.
	cache.Complete(res1, []byte("r1"), iwire.AckSynced, nil)

	// A duplicate k2 request must wait on res2 (NOT get retryOutcomeExecute).
	dupDone := make(chan []byte, 1)
	go func() {
		oDup, out, _, rDup, eDup := cache.Reserve(k2, iwire.CommandMutateDocuments, 0, nil)
		if eDup != nil || oDup != retryOutcomeReplay || rDup != nil {
			dupDone <- nil
			return
		}
		dupDone <- out
	}()
	time.Sleep(10 * time.Millisecond)
	cache.Complete(res2, []byte("r2"), iwire.AckSynced, nil)
	if got := <-dupDone; string(got) != "r2" {
		t.Fatalf("duplicate k2 got %q, want %q (stale k1 completion erased k2 in-flight)", string(got), "r2")
	}

	// 2. End-to-end: partial failure in a retry-keyed multi-batch update must NOT
	// re-apply already-applied batches when retried with the same RetryWriteKey.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, _, _ := serveCollectionPipe(t)
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if _, err := client.CreateCollection(ctx, collections.CollectionMeta{
		Name:    "partial_fail",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if _, err := client.InsertBatch(ctx, "partial_fail", collections.DocumentFormatJSON,
		[][]byte{[]byte("a"), []byte("b")},
		[][]byte{[]byte(`{"_id":"a","n":0}`), []byte(`{"_id":"b","n":"not-a-number"}`)},
		AckVisible,
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	ref := CollectionNameRef("partial_fail")
	mut := collections.DocumentMutation{
		Ops: []collections.FieldMutation{{Op: collections.FieldOpInc, Path: "n", Value: collections.FieldInt64(1)}},
	}
	var pfSID [16]byte
	copy(pfSID[:], "partial-fail-001")
	retryCtx := WithRetryWriteKey(ctx, pfSID, 1, 0)
	if _, err := client.MutateByFilter(retryCtx, ref, collections.DocumentFilter{}, mut, collections.MutateByFilterOptions{Multi: true, BatchSize: 1}); err == nil {
		t.Fatalf("expected error on second doc type mismatch")
	}
	if _, err := client.MutateByFilter(retryCtx, ref, collections.DocumentFilter{}, mut, collections.MutateByFilterOptions{Multi: true, BatchSize: 1}); err == nil {
		t.Fatalf("expected replayed error on retry")
	}
	docs, present, err := client.GetMany(ctx, "partial_fail", [][]byte{[]byte("a")})
	if err != nil || !present[0] {
		t.Fatalf("GetMany a err=%v present=%v", err, present)
	}
	if m := decodeWireTestDocMap(t, collections.DocumentFormatJSON, docs[0]); m["n"] != float64(1) {
		t.Fatalf("doc a incremented twice across partial-failure retry: n=%v want 1", m["n"])
	}
}

func TestNativeRetryWriteCachePinsInFlightSessionsDuringEviction(t *testing.T) {
	// Helper: generate distinct session UUIDs that all map to shard 0
	// (shardFor hashes uuid[0] ^ (uuid[1]<<8) ^ (uuid[15]<<1) & 63).
	sameShardUUID := func(idx int) [16]byte {
		var u [16]byte
		u[2] = byte(idx)
		u[3] = byte(idx >> 8)
		return u
	}

	var cache nativeRetryWriteCache
	pinnedKey := RetryWriteKey{SessionUUID: sameShardUUID(0), TxnNumber: 1, StmtID: 0}
	o0, _, _, res0, err0 := cache.Reserve(pinnedKey, iwire.CommandMutateDocuments, 0, nil)
	if err0 != nil || o0 != retryOutcomeExecute || res0 == nil {
		t.Fatalf("pinned Reserve=(%v, %v, %v)", o0, res0, err0)
	}

	// Admit retryCacheMaxSessionsShard additional completed sessions in the same shard.
	for i := 1; i <= retryCacheMaxSessionsShard; i++ {
		k := RetryWriteKey{SessionUUID: sameShardUUID(i), TxnNumber: 1, StmtID: 0}
		o, _, _, r, err := cache.Reserve(k, iwire.CommandMutateDocuments, 0, nil)
		if err != nil || o != retryOutcomeExecute || r == nil {
			t.Fatalf("completed session %d Reserve=(%v, %v, %v)", i, o, r, err)
		}
		cache.Complete(r, []byte("ok"), iwire.AckSynced, nil)
	}

	// Pinned in-flight session 0 must still be present so a duplicate waits on res0.
	dupDone := make(chan []byte, 1)
	go func() {
		o, out, _, r, err := cache.Reserve(pinnedKey, iwire.CommandMutateDocuments, 0, nil)
		if err != nil || o != retryOutcomeReplay || r != nil {
			dupDone <- nil
			return
		}
		dupDone <- out
	}()
	time.Sleep(10 * time.Millisecond)
	cache.Complete(res0, []byte("pinned-reply"), iwire.AckSynced, nil)
	if got := <-dupDone; string(got) != "pinned-reply" {
		t.Fatalf("pinned in-flight duplicate got %q, want %q", string(got), "pinned-reply")
	}

	// When ALL retryCacheMaxSessionsShard sessions in a shard are in-flight,
	// a new session must be rejected with ErrResourceExhausted instead of evicting one.
	var fullCache nativeRetryWriteCache
	reservations := make([]*retryReservation, 0, retryCacheMaxSessionsShard)
	for i := 0; i < retryCacheMaxSessionsShard; i++ {
		k := RetryWriteKey{SessionUUID: sameShardUUID(i), TxnNumber: 1, StmtID: 0}
		_, _, _, r, err := fullCache.Reserve(k, iwire.CommandMutateDocuments, 0, nil)
		if err != nil {
			t.Fatalf("fullCache session %d Reserve: %v", i, err)
		}
		reservations = append(reservations, r)
	}
	overKey := RetryWriteKey{SessionUUID: sameShardUUID(retryCacheMaxSessionsShard), TxnNumber: 1, StmtID: 0}
	if _, _, _, _, err := fullCache.Reserve(overKey, iwire.CommandMutateDocuments, 0, nil); codeOf(err) != iwire.ErrResourceExhausted {
		t.Fatalf("over-capacity all-in-flight Reserve err=%v, want ErrResourceExhausted", err)
	}
	for _, r := range reservations {
		fullCache.Complete(r, []byte("ok"), iwire.AckSynced, nil)
	}

	// EndSessions must remove ended session entries from sh.order so repeated
	// write/end cycles do not grow sh.order without bound.
	var leakCache nativeRetryWriteCache
	for i := 0; i < 512; i++ {
		u := sameShardUUID(i)
		k := RetryWriteKey{SessionUUID: u, TxnNumber: 1, StmtID: 0}
		_, _, _, r, err := leakCache.Reserve(k, iwire.CommandMutateDocuments, 0, nil)
		if err != nil {
			t.Fatalf("leakCache cycle %d Reserve: %v", i, err)
		}
		leakCache.Complete(r, []byte("ok"), iwire.AckVisible, nil)
		leakCache.EndSessions([][16]byte{u})
	}
	sh := leakCache.shardFor(sameShardUUID(0))
	if len(sh.order) != 0 || len(sh.sessions) != 0 {
		t.Fatalf("EndSessions leaked order/sessions: order=%d sessions=%d", len(sh.order), len(sh.sessions))
	}
}

func TestDropCollectionPreservesUnrelatedCursors(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, _, _ := serveCollectionPipe(t)
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	for _, name := range []string{"keep", "drop"} {
		if _, err := client.CreateCollection(ctx, collections.CollectionMeta{
			Name:    name,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection %s: %v", name, err)
		}
	}
	if _, err := client.InsertBatch(ctx, "keep", collections.DocumentFormatJSON,
		[][]byte{[]byte("k1"), []byte("k2")},
		[][]byte{[]byte(`{"_id":"k1","v":1}`), []byte(`{"_id":"k2","v":2}`)},
		AckVisible,
	); err != nil {
		t.Fatalf("InsertBatch keep: %v", err)
	}

	// Open a cursor on "keep" with batch size 1.
	page1, err := client.OpenScan(ctx, "keep", CursorLimits{MaxItems: 1})
	if err != nil || !page1.Cursor.HasMore || page1.Cursor.CursorID == 0 {
		t.Fatalf("OpenScan keep=(%+v, %v), want HasMore cursor", page1, err)
	}

	// Dropping unrelated collection "drop" must NOT invalidate "keep"'s cursor.
	if _, err := client.DropCollection(ctx, "drop"); err != nil {
		t.Fatalf("DropCollection drop: %v", err)
	}
	page2, err := client.CursorNext(ctx, page1.Cursor.CursorID, CursorLimits{MaxItems: 1})
	if err != nil || len(page2.Docs) != 1 {
		t.Fatalf("CursorNext keep after dropping unrelated collection=(%+v, %v), want 1 document", page2, err)
	}
}

func TestNativeRetryWriteCacheBoundsErrorPayloads(t *testing.T) {
	var cache nativeRetryWriteCache
	var sid [16]byte
	copy(sid[:], "err-budget-00001")

	hugeReason := strings.Repeat("x", 64<<10)
	hugeErr := protocolError(iwire.ErrInvalidCommand, "invalid path: %s", hugeReason)

	for stmt := int32(0); stmt < retryCacheMaxStmtsPerSession; stmt++ {
		key := RetryWriteKey{SessionUUID: sid, TxnNumber: 1, StmtID: stmt}
		outcome, _, _, res, err := cache.Reserve(key, iwire.CommandMutateDocuments, 0, nil)
		if err != nil || outcome != retryOutcomeExecute || res == nil {
			t.Fatalf("stmt %d Reserve=(%v, %v, %v)", stmt, outcome, res, err)
		}
		cache.Complete(res, nil, 0, hugeErr)
	}

	sh := cache.shardFor(sid)
	sh.mu.Lock()
	sess := sh.sessions[sid]
	sessBytes := sess.bytes
	shBytes := sh.bytes
	sh.mu.Unlock()

	wantPerStmt := retryUncachedEntryOverhead + retryCacheMaxErrorBytes
	wantTotal := retryCacheMaxStmtsPerSession * wantPerStmt
	if sessBytes != wantTotal || shBytes != wantTotal {
		t.Fatalf("accounted bytes=(sess=%d, shard=%d), want %d", sessBytes, shBytes, wantTotal)
	}
	if sessBytes > retryCacheMaxBytesPerSession {
		t.Fatalf("sessBytes %d exceeded retryCacheMaxBytesPerSession %d", sessBytes, retryCacheMaxBytesPerSession)
	}

	// Replaying a cached failure returns bounded message with original wire code & retryability.
	outcome, _, _, _, replayErr := cache.Reserve(RetryWriteKey{SessionUUID: sid, TxnNumber: 1, StmtID: 0}, iwire.CommandMutateDocuments, 0, nil)
	if outcome != retryOutcomeReplay || replayErr == nil {
		t.Fatalf("replay Reserve=(%v, %v), want replay error", outcome, replayErr)
	}
	if code := errorCodeFor(replayErr); code != iwire.ErrInvalidCommand {
		t.Fatalf("replayed error code=%d want %d", code, iwire.ErrInvalidCommand)
	}
	if retryableError(replayErr, errorCodeFor(replayErr)) {
		t.Fatalf("replayed ErrInvalidCommand unexpectedly retryable")
	}
	if len(replayErr.Error()) > retryCacheMaxErrorBytes {
		t.Fatalf("replayed error message length=%d exceeds %d", len(replayErr.Error()), retryCacheMaxErrorBytes)
	}

	// Non-retryable ErrRecoveryRequired must remain non-retryable on replay.
	var sid2 [16]byte
	copy(sid2[:], "err-budget-00002")
	kRec := RetryWriteKey{SessionUUID: sid2, TxnNumber: 1, StmtID: 0}
	_, _, _, resRec, err := cache.Reserve(kRec, iwire.CommandMutateDocuments, 0, nil)
	if err != nil {
		t.Fatalf("Reserve recovery: %v", err)
	}
	cache.Complete(resRec, nil, 0, collections.ErrRecoveryRequired)
	_, _, _, _, replayRec := cache.Reserve(kRec, iwire.CommandMutateDocuments, 0, nil)
	if code := errorCodeFor(replayRec); code != iwire.ErrDurabilityUnavailable {
		t.Fatalf("replayed recovery code=%d want %d", code, iwire.ErrDurabilityUnavailable)
	}
	if retryableError(replayRec, errorCodeFor(replayRec)) {
		t.Fatalf("replayed ErrRecoveryRequired must remain non-retryable")
	}
}

func TestNativeRetryWriteCacheAdvanceTxnRetainsInFlightPin(t *testing.T) {
	var cache nativeRetryWriteCache
	var sid [16]byte
	sid[0] = 7 // target shard

	// Retain txn N in-flight.
	keyN := RetryWriteKey{SessionUUID: sid, TxnNumber: 1, StmtID: 0}
	outcome, _, _, resN, err := cache.Reserve(keyN, iwire.CommandMutateDocuments, 0, nil)
	if err != nil || outcome != retryOutcomeExecute || resN == nil {
		t.Fatalf("Reserve(N)=(%v, %v, %v), want execute", outcome, resN, err)
	}

	// Advance session to txn N+1 and complete N+1 while N is still executing.
	keyNext := RetryWriteKey{SessionUUID: sid, TxnNumber: 2, StmtID: 0}
	outcome, _, _, resNext, err := cache.Reserve(keyNext, iwire.CommandMutateDocuments, 0, nil)
	if err != nil || outcome != retryOutcomeExecute || resNext == nil {
		t.Fatalf("Reserve(N+1)=(%v, %v, %v), want execute", outcome, resNext, err)
	}
	cache.Complete(resNext, []byte("ok-2"), iwire.AckVisible, nil)

	// Admit retryCacheMaxSessionsShard additional completed sessions into the same shard.
	for i := 0; i < retryCacheMaxSessionsShard; i++ {
		var other [16]byte
		other[0] = sid[0] // same shard (other[1]=0, other[15]=0)
		other[2] = byte(i >> 8)
		other[3] = byte(i)
		other[4] = 1
		if cache.shardFor(other) != cache.shardFor(sid) {
			t.Fatalf("other session %d mapped to different shard", i)
		}
		k := RetryWriteKey{SessionUUID: other, TxnNumber: 1, StmtID: 0}
		o, _, _, r, err := cache.Reserve(k, iwire.CommandMutateDocuments, 0, nil)
		if err != nil || o != retryOutcomeExecute || r == nil {
			t.Fatalf("Reserve(other %d)=(%v, %v, %v), want execute", i, o, r, err)
		}
		cache.Complete(r, []byte("ok"), iwire.AckVisible, nil)
	}

	// Session must remain pinned while txn N is still in-flight; retrying N must reject as stale.
	retryOutcome, _, _, retryRes, retryErr := cache.Reserve(keyN, iwire.CommandMutateDocuments, 0, nil)
	if retryOutcome != retryOutcomeStaleTxn || retryRes != nil || errorCodeFor(retryErr) != iwire.ErrIdempotencyConflict {
		t.Fatalf("retry N while pinned=(%v, %v, %v), want stale ErrIdempotencyConflict", retryOutcome, retryRes, retryErr)
	}

	// Completing N releases the pin so EndSessions / eviction can reclaim the session.
	cache.Complete(resN, []byte("ok-1"), iwire.AckVisible, nil)
	if removed := cache.EndSessions([][16]byte{sid}); removed != 1 {
		t.Fatalf("EndSessions=%d want 1", removed)
	}
	sh := cache.shardFor(sid)
	sh.mu.Lock()
	_, stillPresent := sh.sessions[sid]
	sh.mu.Unlock()
	if stillPresent {
		t.Fatalf("session still present after N completed and EndSessions called")
	}
}

func TestServerReclaimsDroppedCollectionEpochs(t *testing.T) {
	srv := NewServer(ServerOptions{})
	// 1. Bounded compaction under long-lived connections (> maxDroppedEpochEntries drops).
	for i := 0; i < maxDroppedEpochEntries+64; i++ {
		srv.invalidateDroppedCollections(nil, fmt.Sprintf("ephemeral_%d", i))
	}
	srv.dropMu.RLock()
	gotLen := len(srv.droppedEpochs)
	gotFloor := srv.droppedEpochFloor
	srv.dropMu.RUnlock()
	if gotLen > maxDroppedEpochEntries {
		t.Fatalf("droppedEpochs len=%d exceeded cap %d", gotLen, maxDroppedEpochEntries)
	}
	if gotFloor == 0 {
		t.Fatalf("expected droppedEpochFloor > 0 after compaction")
	}

	// Pre-floor handle must be invalidated conservatively on syncDropEpoch.
	st := &connState{
		handles:      map[CollectionHandle]string{1: "ephemeral_0"},
		handleEpochs: map[CollectionHandle]uint64{1: gotFloor - 1},
	}
	st.syncDropEpoch(srv)
	if _, ok := st.handles[1]; ok {
		t.Fatalf("pre-floor handle was not invalidated")
	}

	// 2. Full reclamation when last connection closes.
	ep := &localEndpoint{}
	if !srv.registerLocalEndpoint(ep) {
		t.Fatalf("registerLocalEndpoint failed")
	}
	srv.invalidateDroppedCollections(nil, "temp_drop_after_compact")
	srv.unregisterLocalEndpoint(ep)
	srv.dropMu.RLock()
	afterCloseLen := len(srv.droppedEpochs)
	srv.dropMu.RUnlock()
	if afterCloseLen != 0 {
		t.Fatalf("droppedEpochs len=%d after all connections closed, want 0", afterCloseLen)
	}
}

func TestNativeWireOpenScanFilterAllFormats(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for _, format := range []collections.DocumentFormat{
		collections.DocumentFormatTemplateV1,
		collections.DocumentFormatBSON,
		collections.DocumentFormatJSON,
	} {
		t.Run(string(format), func(t *testing.T) {
			client, _, _ := serveCollectionPipe(t)
			if err := client.Hello(ctx); err != nil {
				t.Fatalf("Hello: %v", err)
			}
			if _, err := client.CreateCollection(ctx, collections.CollectionMeta{
				Name:    "users",
				Options: collections.CollectionOptions{DocumentFormat: format},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			ids := [][]byte{[]byte("u1"), []byte("u2"), []byte("u3"), []byte("u4"), []byte("u5")}
			docs := [][]byte{
				encodeWireTestDoc(t, format, `{"_id":"u1","age":19}`),
				encodeWireTestDoc(t, format, `{"_id":"u2","age":25}`),
				encodeWireTestDoc(t, format, `{"_id":"u3","age":30}`),
				encodeWireTestDoc(t, format, `{"_id":"u4","age":35}`),
				encodeWireTestDoc(t, format, `{"_id":"u5","age":40}`),
			}
			if _, err := client.InsertBatch(ctx, "users", format, ids, docs, AckVisible); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			filter := collections.DocumentFilter{
				Predicates: []collections.FieldPredicate{
					{Field: "age", Op: collections.FilterOpGte, Value: collections.FieldInt64(25)},
				},
			}

			// resultLimit=3 with batch size 2 exercises both server-side limit and cursor pagination.
			page1, err := client.OpenScanFilter(ctx, "users", filter, 3, CursorLimits{MaxItems: 2})
			if err != nil {
				t.Fatalf("OpenScanFilter: %v", err)
			}
			if len(page1.Docs) != 2 || !page1.Cursor.HasMore || page1.Cursor.CursorID == 0 {
				t.Fatalf("page1=(len=%d, hasMore=%t, cursor=%d), want len=2 hasMore=true", len(page1.Docs), page1.Cursor.HasMore, page1.Cursor.CursorID)
			}
			page2, err := client.CursorNext(ctx, page1.Cursor.CursorID, CursorLimits{MaxItems: 2})
			if err != nil {
				t.Fatalf("CursorNext: %v", err)
			}
			if len(page2.Docs) != 1 || page2.Cursor.HasMore {
				t.Fatalf("page2=(len=%d, hasMore=%t), want len=1 hasMore=false", len(page2.Docs), page2.Cursor.HasMore)
			}
		})
	}
}

func TestNativeWireFindAndModifyRejectsOversizedReplyBeforeMutation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, mgr, _ := serveCollectionPipeWithOptions(t, ServerOptions{
		Limits: iwire.Limits{MaxFrameSize: 1024},
	})
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "oversized_fam",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("oversized_fam")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	bigDoc := []byte(`{"_id":"big1","n":1,"blob":"` + strings.Repeat("z", 2048) + `"}`)
	if _, err := col.Insert([]byte("big1"), bigDoc); err != nil {
		t.Fatalf("Insert big1: %v", err)
	}

	ref := CollectionNameRef("oversized_fam")
	// 1. Remove with MaxResponseBytes unset must fail before deleting the document.
	if _, err := client.FindAndModify(ctx, ref, collections.FindAndModifyRequest{
		Remove: true,
	}); !isRemoteError(err, iwire.ErrResourceExhausted) {
		t.Fatalf("oversized FindAndModify remove err=%v, want ErrResourceExhausted", err)
	}
	stillThere, err := col.Get([]byte("big1"))
	if err != nil || stillThere == nil {
		t.Fatalf("oversized FindAndModify remove deleted document despite error: (%v, %v)", stillThere != nil, err)
	}

	// 2. Mutation with MaxResponseBytes unset must fail before mutating the document.
	if _, err := client.FindAndModify(ctx, ref, collections.FindAndModifyRequest{
		Mutation: &collections.DocumentMutation{
			Ops: []collections.FieldMutation{{Op: collections.FieldOpInc, Path: "n", Value: collections.FieldInt64(1)}},
		},
		ReturnNew: true,
	}); !isRemoteError(err, iwire.ErrResourceExhausted) {
		t.Fatalf("oversized FindAndModify mutate err=%v, want ErrResourceExhausted", err)
	}
	afterMut, err := col.Get([]byte("big1"))
	if err != nil || afterMut == nil {
		t.Fatalf("Get big1 after failed mutate: %v", err)
	}
	if m := decodeWireTestDocMap(t, collections.DocumentFormatJSON, afterMut); m["n"] != float64(1) {
		t.Fatalf("oversized FindAndModify mutated document despite error: n=%v want 1", m["n"])
	}
}

func TestDecompressFrameBodyZlibRejectsCorruptChecksumAndTrailingBytes(t *testing.T) {
	raw := []byte(strings.Repeat(`{"_id":"z","msg":"zlib-checksum-test"}`, 32))
	compressed, ok, err := compressFrameBody(CompressionZlib, raw, nil)
	if err != nil || !ok {
		t.Fatalf("compressFrameBody(zlib)=(ok=%t, err=%v), want ok=true", ok, err)
	}
	limits := iwire.DefaultLimits()
	decoded, err := decompressFrameBody(compressed, limits, nil)
	if err != nil || string(decoded) != string(raw) {
		t.Fatalf("valid zlib decompress=(len=%d, err=%v), want len=%d", len(decoded), err, len(raw))
	}

	// Corrupt final Adler-32 checksum byte (deflate payload still expands to len(raw)).
	corrupt := append([]byte(nil), compressed...)
	corrupt[len(corrupt)-1] ^= 0xff
	if _, err := decompressFrameBody(corrupt, limits, nil); codeOf(err) != iwire.ErrMalformedFrame {
		t.Fatalf("corrupt zlib checksum err=%v code=%d, want ErrMalformedFrame", err, codeOf(err))
	}

	// Truncate Adler-32 checksum trailer.
	truncated := append([]byte(nil), compressed[:len(compressed)-2]...)
	if _, err := decompressFrameBody(truncated, limits, nil); codeOf(err) != iwire.ErrMalformedFrame {
		t.Fatalf("truncated zlib trailer err=%v code=%d, want ErrMalformedFrame", err, codeOf(err))
	}

	// Trailing garbage byte after valid zlib trailer.
	trailing := append(append([]byte(nil), compressed...), 0x42)
	if _, err := decompressFrameBody(trailing, limits, nil); codeOf(err) != iwire.ErrMalformedFrame {
		t.Fatalf("trailing zlib byte err=%v code=%d, want ErrMalformedFrame", err, codeOf(err))
	}
}

func TestNativeWireIndexDocumentsParity(t *testing.T) {
	if iwire.UnsupportedDeterministicCommandFlags(iwire.CommandFlagIncludeDocuments) == 0 {
		t.Fatalf("CommandFlagIncludeDocuments must not be accepted as a deterministic command flag")
	}
	formats := []collections.DocumentFormat{
		collections.DocumentFormatTemplateV1,
		collections.DocumentFormatBSON,
		collections.DocumentFormatJSON,
	}
	modes := []string{"legacy", "standalone_cow"}
	for _, mode := range modes {
		for _, format := range formats {
			t.Run(mode+"_"+string(format), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				var client *Client
				if mode == "standalone_cow" {
					f := openCOWBSONFixture(t, treedb.ProfileNoWALFast, t.TempDir())
					client = f.client
				} else {
					c, _, _ := serveCollectionPipe(t)
					if err := c.Hello(ctx); err != nil {
						t.Fatalf("Hello: %v", err)
					}
					client = c
				}

				meta := collections.CollectionMeta{
					Name:    "app.index_docs",
					Options: collections.CollectionOptions{DocumentFormat: format},
					Indexes: []collections.IndexDefinition{
						{Name: "dept_1", Field: "dept", ValueType: collections.IndexValueString},
						{Name: "age_1", Field: "age", ValueType: collections.IndexValueInt64},
					},
				}
				if _, err := client.CreateCollection(ctx, meta); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				handle, err := client.OpenCollection(ctx, "app.index_docs")
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}

				ids := [][]byte{[]byte("u1"), []byte("u2"), []byte("u3"), []byte("u4")}
				docs := [][]byte{
					encodeWireTestDoc(t, format, `{"_id":"u1","dept":"eng","age":20,"pad":"aaaaaaaaaa"}`),
					encodeWireTestDoc(t, format, `{"_id":"u2","dept":"eng","age":30,"pad":"bbbbbbbbbb"}`),
					encodeWireTestDoc(t, format, `{"_id":"u3","dept":"eng","age":40,"pad":"cccccccccc"}`),
					encodeWireTestDoc(t, format, `{"_id":"u4","dept":"ops","age":50,"pad":"dddddddddd"}`),
				}
				if _, err := client.InsertBatch(ctx, "app.index_docs", format, ids, docs, AckVisible); err != nil {
					t.Fatalf("InsertBatch: %v", err)
				}

				refs := []struct {
					name string
					ref  CollectionRef
				}{
					{name: "name_ref", ref: CollectionNameRef("app.index_docs")},
					{name: "handle_ref", ref: CollectionHandleRef(handle)},
				}
				for _, r := range refs {
					// 1. IndexLookupDocuments parity with IndexLookup + GetMany
					wantIDs, wantTrunc, err := client.IndexLookup(ctx, "app.index_docs", "dept_1", "eng", CursorLimits{MaxItems: 10})
					if err != nil {
						t.Fatalf("%s IndexLookup: %v", r.name, err)
					}
					wantIDsCopy := make([][]byte, len(wantIDs))
					for i, id := range wantIDs {
						wantIDsCopy[i] = append([]byte(nil), id...)
					}
					wantDocs, wantPresent, err := client.GetManyHandle(ctx, handle, wantIDsCopy)
					if err != nil {
						t.Fatalf("%s GetManyHandle: %v", r.name, err)
					}
					wantDocsCopy := make([][]byte, len(wantDocs))
					for i, d := range wantDocs {
						if !wantPresent[i] {
							t.Fatalf("%s missing doc %q", r.name, wantIDsCopy[i])
						}
						wantDocsCopy[i] = append([]byte(nil), d...)
					}

					got, err := client.IndexLookupDocuments(ctx, r.ref, "dept_1", "eng", CursorLimits{MaxItems: 10})
					if err != nil {
						t.Fatalf("%s IndexLookupDocuments: %v", r.name, err)
					}
					if got.Truncated != wantTrunc || len(got.IDs) != len(wantIDsCopy) || len(got.Docs) != len(wantDocsCopy) {
						t.Fatalf("%s lookup mismatch: got=(ids=%d docs=%d trunc=%t) want=(ids=%d docs=%d trunc=%t)",
							r.name, len(got.IDs), len(got.Docs), got.Truncated, len(wantIDsCopy), len(wantDocsCopy), wantTrunc)
					}
					for i := range wantIDsCopy {
						if !bytes.Equal(got.IDs[i], wantIDsCopy[i]) || !bytes.Equal(got.Docs[i], wantDocsCopy[i]) {
							t.Fatalf("%s lookup item %d mismatch: got=(%q,%x) want=(%q,%x)",
								r.name, i, got.IDs[i], got.Docs[i], wantIDsCopy[i], wantDocsCopy[i])
						}
					}

					// 2. IndexLookupDocuments empty result
					empty, err := client.IndexLookupDocuments(ctx, r.ref, "dept_1", "missing", CursorLimits{MaxItems: 10})
					if err != nil {
						t.Fatalf("%s empty IndexLookupDocuments: %v", r.name, err)
					}
					if len(empty.IDs) != 0 || len(empty.Docs) != 0 || empty.Truncated {
						t.Fatalf("%s empty lookup=(ids=%d docs=%d trunc=%t), want empty", r.name, len(empty.IDs), len(empty.Docs), empty.Truncated)
					}

					// 3. IndexLookupDocuments limit & truncation
					lim, err := client.IndexLookupDocuments(ctx, r.ref, "dept_1", "eng", CursorLimits{MaxItems: 1})
					if err != nil {
						t.Fatalf("%s limited IndexLookupDocuments: %v", r.name, err)
					}
					if len(lim.IDs) != 1 || len(lim.Docs) != 1 || !lim.Truncated {
						t.Fatalf("%s limited lookup=(ids=%d docs=%d trunc=%t), want (1,1,true)", r.name, len(lim.IDs), len(lim.Docs), lim.Truncated)
					}

					// 4. IndexLookupDocuments CursorLimits.MaxBytes truncation
					oneItemBytes := len(wantIDsCopy[0]) + len(wantDocsCopy[0])
					byteLim, err := client.IndexLookupDocuments(ctx, r.ref, "dept_1", "eng", CursorLimits{MaxItems: 10, MaxBytes: oneItemBytes})
					if err != nil {
						t.Fatalf("%s MaxBytes IndexLookupDocuments: %v", r.name, err)
					}
					if len(byteLim.IDs) != 1 || len(byteLim.Docs) != 1 || !byteLim.Truncated {
						t.Fatalf("%s MaxBytes lookup=(ids=%d docs=%d trunc=%t), want (1,1,true)", r.name, len(byteLim.IDs), len(byteLim.Docs), byteLim.Truncated)
					}

					// 5. IndexRangeDocuments parity with IndexRange + GetMany
					rngOpts := IndexRange{
						Lower:          Scalar{Type: collections.IndexValueInt64, Value: int64(25)},
						LowerInclusive: true,
						Upper:          Scalar{Type: collections.IndexValueInt64, Value: int64(50)},
						UpperInclusive: true,
						Limit:          10,
					}
					wantRangeIDs, wantRangeTrunc, err := client.IndexRange(ctx, "app.index_docs", "age_1", rngOpts)
					if err != nil {
						t.Fatalf("%s IndexRange: %v", r.name, err)
					}
					wantRangeIDsCopy := make([][]byte, len(wantRangeIDs))
					for i, id := range wantRangeIDs {
						wantRangeIDsCopy[i] = append([]byte(nil), id...)
					}
					wantRangeDocs, wantRangePresent, err := client.GetManyHandle(ctx, handle, wantRangeIDsCopy)
					if err != nil {
						t.Fatalf("%s GetManyHandle range: %v", r.name, err)
					}
					wantRangeDocsCopy := make([][]byte, len(wantRangeDocs))
					for i, d := range wantRangeDocs {
						if !wantRangePresent[i] {
							t.Fatalf("%s missing range doc %q", r.name, wantRangeIDsCopy[i])
						}
						wantRangeDocsCopy[i] = append([]byte(nil), d...)
					}

					gotRange, err := client.IndexRangeDocuments(ctx, r.ref, "age_1", rngOpts)
					if err != nil {
						t.Fatalf("%s IndexRangeDocuments: %v", r.name, err)
					}
					if gotRange.Truncated != wantRangeTrunc || len(gotRange.IDs) != len(wantRangeIDsCopy) || len(gotRange.Docs) != len(wantRangeDocsCopy) {
						t.Fatalf("%s range mismatch: got=(ids=%d docs=%d trunc=%t) want=(ids=%d docs=%d trunc=%t)",
							r.name, len(gotRange.IDs), len(gotRange.Docs), gotRange.Truncated, len(wantRangeIDsCopy), len(wantRangeDocsCopy), wantRangeTrunc)
					}
					for i := range wantRangeIDsCopy {
						if !bytes.Equal(gotRange.IDs[i], wantRangeIDsCopy[i]) || !bytes.Equal(gotRange.Docs[i], wantRangeDocsCopy[i]) {
							t.Fatalf("%s range item %d mismatch", r.name, i)
						}
					}

					// 6. IndexRangeDocuments empty result
					emptyRange, err := client.IndexRangeDocuments(ctx, r.ref, "age_1", IndexRange{
						Lower:          Scalar{Type: collections.IndexValueInt64, Value: int64(100)},
						LowerInclusive: true,
						UpperUnbounded: true,
						Limit:          10,
					})
					if err != nil {
						t.Fatalf("%s empty IndexRangeDocuments: %v", r.name, err)
					}
					if len(emptyRange.IDs) != 0 || len(emptyRange.Docs) != 0 || emptyRange.Truncated {
						t.Fatalf("%s empty range=(ids=%d docs=%d trunc=%t), want empty", r.name, len(emptyRange.IDs), len(emptyRange.Docs), emptyRange.Truncated)
					}

					// 7. IndexRangeDocuments Limit & MaxBytes truncation
					limRange, err := client.IndexRangeDocuments(ctx, r.ref, "age_1", IndexRange{
						Lower:          Scalar{Type: collections.IndexValueInt64, Value: int64(20)},
						LowerInclusive: true,
						UpperUnbounded: true,
						Limit:          2,
					})
					if err != nil {
						t.Fatalf("%s limited IndexRangeDocuments: %v", r.name, err)
					}
					if len(limRange.IDs) != 2 || len(limRange.Docs) != 2 || !limRange.Truncated {
						t.Fatalf("%s limited range=(ids=%d docs=%d trunc=%t), want (2,2,true)", r.name, len(limRange.IDs), len(limRange.Docs), limRange.Truncated)
					}

					rangeByteBudget := len(wantRangeIDsCopy[0]) + len(wantRangeDocsCopy[0])
					byteLimRange, err := client.IndexRangeDocuments(ctx, r.ref, "age_1", IndexRange{
						Lower:          Scalar{Type: collections.IndexValueInt64, Value: int64(25)},
						LowerInclusive: true,
						UpperUnbounded: true,
						Limit:          10,
						MaxBytes:       rangeByteBudget,
					})
					if err != nil {
						t.Fatalf("%s MaxBytes IndexRangeDocuments: %v", r.name, err)
					}
					if len(byteLimRange.IDs) != 1 || len(byteLimRange.Docs) != 1 || !byteLimRange.Truncated {
						t.Fatalf("%s MaxBytes range=(ids=%d docs=%d trunc=%t), want (1,1,true)", r.name, len(byteLimRange.IDs), len(byteLimRange.Docs), byteLimRange.Truncated)
					}
				}
			})
		}
	}
}

func TestNativeWireIndexDocumentsLimits(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	for _, tc := range []struct {
		name   string
		limits iwire.Limits
	}{
		{name: "max_frame_size", limits: iwire.Limits{MaxFrameSize: 256}},
		{name: "max_byte_vector_bytes", limits: iwire.Limits{MaxByteVectorBytes: 64}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, mgr, _ := serveCollectionPipeWithOptions(t, ServerOptions{Limits: tc.limits})
			if err := client.Hello(ctx); err != nil {
				t.Fatalf("Hello: %v", err)
			}
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    "oversized_idx",
				Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
				Indexes: []collections.IndexDefinition{
					{Name: "email_1", Field: "email", ValueType: collections.IndexValueString},
					{Name: "age_1", Field: "age", ValueType: collections.IndexValueInt64},
				},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("oversized_idx")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			bigDoc := []byte(`{"_id":"b1","email":"big@example.com","age":42,"blob":"` + strings.Repeat("x", 512) + `"}`)
			if _, err := col.Insert([]byte("b1"), bigDoc); err != nil {
				t.Fatalf("Insert: %v", err)
			}
			ref := CollectionNameRef("oversized_idx")
			if _, err := client.IndexLookupDocuments(ctx, ref, "email_1", "big@example.com", CursorLimits{MaxItems: 1}); !isRemoteError(err, iwire.ErrResourceExhausted) {
				t.Fatalf("IndexLookupDocuments err=%v, want ErrResourceExhausted", err)
			}
			if _, err := client.IndexRangeDocuments(ctx, ref, "age_1", IndexRange{
				Lower:          Scalar{Type: collections.IndexValueInt64, Value: int64(40)},
				LowerInclusive: true,
				UpperUnbounded: true,
				Limit:          1,
			}); !isRemoteError(err, iwire.ErrResourceExhausted) {
				t.Fatalf("IndexRangeDocuments err=%v, want ErrResourceExhausted", err)
			}
		})
	}
}

func BenchmarkNativeWireIndexLookupDocuments(b *testing.B) {
	ctx := context.Background()
	mgr, _, db, cleanup := benchmarkCollection(b)
	defer cleanup()
	server := NewServer(ServerOptions{Collections: mgr, Backend: db})
	defer server.Close()
	client, clientCleanup, err := NewInProcessClient(ctx, server)
	if err != nil {
		b.Fatalf("NewInProcessClient: %v", err)
	}
	defer func() { _ = clientCleanup() }()
	meta := collections.CollectionMeta{
		Name:    "bench.users",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		Indexes: []collections.IndexDefinition{
			{Name: "email_1", Field: "email", ValueType: collections.IndexValueString, Unique: true},
			{Name: "age_1", Field: "age", ValueType: collections.IndexValueInt64},
		},
	}
	if _, err := client.CreateCollection(ctx, meta); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	handle, err := client.OpenCollection(ctx, "bench.users")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	ref := CollectionHandleRef(handle)

	const numDocs = 256
	ids := make([][]byte, numDocs)
	docs := make([][]byte, numDocs)
	emails := make([]string, numDocs)
	for i := 0; i < numDocs; i++ {
		id := fmt.Sprintf("u%04d", i)
		email := fmt.Sprintf("user%04d@example.com", i)
		ids[i] = []byte(id)
		emails[i] = email
		docs[i] = encodeWireTestDoc(b, collections.DocumentFormatBSON, fmt.Sprintf(`{"_id":%q,"email":%q,"age":%d,"city":"sf","score":42.5}`, id, email, 18+(i%60)))
	}
	if _, err := client.InsertBatch(ctx, "bench.users", collections.DocumentFormatBSON, ids, docs, AckVisible); err != nil {
		b.Fatalf("InsertBatch: %v", err)
	}

	b.Run("lookup_two_rtt", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			gotIDs, _, err := client.IndexLookup(ctx, "bench.users", "email_1", emails[i%numDocs], CursorLimits{MaxItems: 1})
			if err != nil || len(gotIDs) != 1 {
				b.Fatalf("IndexLookup: ids=%d err=%v", len(gotIDs), err)
			}
			gotDocs, present, err := client.GetManyHandle(ctx, handle, gotIDs[:1])
			if err != nil || len(gotDocs) != 1 || !present[0] {
				b.Fatalf("GetManyHandle: docs=%d err=%v", len(gotDocs), err)
			}
		}
	})

	b.Run("lookup_single_rtt", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := client.IndexLookupDocuments(ctx, ref, "email_1", emails[i%numDocs], CursorLimits{MaxItems: 1})
			if err != nil || len(res.Docs) != 1 || len(res.Docs[0]) == 0 {
				b.Fatalf("IndexLookupDocuments: docs=%d err=%v", len(res.Docs), err)
			}
		}
	})

	b.Run("range_two_rtt", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			minAge := int64(18 + (i % 40))
			gotIDs, _, err := client.IndexRange(ctx, "bench.users", "age_1", IndexRange{
				Lower:          Scalar{Type: collections.IndexValueInt64, Value: minAge},
				LowerInclusive: true,
				UpperUnbounded: true,
				Limit:          10,
			})
			if err != nil || len(gotIDs) == 0 {
				b.Fatalf("IndexRange: ids=%d err=%v", len(gotIDs), err)
			}
			gotDocs, _, err := client.GetManyHandle(ctx, handle, gotIDs)
			if err != nil || len(gotDocs) == 0 {
				b.Fatalf("GetManyHandle: docs=%d err=%v", len(gotDocs), err)
			}
		}
	})

	b.Run("range_single_rtt", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			minAge := int64(18 + (i % 40))
			res, err := client.IndexRangeDocuments(ctx, ref, "age_1", IndexRange{
				Lower:          Scalar{Type: collections.IndexValueInt64, Value: minAge},
				LowerInclusive: true,
				UpperUnbounded: true,
				Limit:          10,
			})
			if err != nil || len(res.Docs) == 0 {
				b.Fatalf("IndexRangeDocuments: docs=%d err=%v", len(res.Docs), err)
			}
		}
	})
}

func TestMutateCombinerConcurrentAckPoliciesAndFormats(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	formats := []collections.DocumentFormat{
		collections.DocumentFormatBSON,
		collections.DocumentFormatJSON,
		collections.DocumentFormatTemplateV1,
	}
	ackPolicies := []struct {
		name string
		ack  AckPolicy
	}{
		{name: "visible", ack: AckVisible},
		{name: "flushed", ack: AckFlushed},
		{name: "synced", ack: AckSynced},
	}

	for _, format := range formats {
		for _, ap := range ackPolicies {
			t.Run(string(format)+"_"+ap.name, func(t *testing.T) {
				_, srv, mgr, _ := serveCollectionPipeWithServerAndOptions(t, ServerOptions{
					DefaultAckPolicy: ap.ack,
				})

				const workers = 4
				const perWorker = 16
				clients := make([]*Client, workers)
				cleanups := make([]func() error, workers)
				for w := 0; w < workers; w++ {
					c, cl, err := NewInProcessClient(ctx, srv)
					if err != nil {
						t.Fatalf("NewInProcessClient[%d]: %v", w, err)
					}
					clients[w] = c
					cleanups[w] = cl
				}
				defer func() {
					for _, cl := range cleanups {
						_ = cl()
					}
				}()

				collName := "app.combiner_" + string(format) + "_" + ap.name
				if _, err := clients[0].CreateCollection(ctx, collections.CollectionMeta{
					Name:    collName,
					Options: collections.CollectionOptions{DocumentFormat: format},
					Indexes: []collections.IndexDefinition{
						{Name: "email_1", Field: "email", ValueType: collections.IndexValueString, Unique: true},
					},
				}); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}

				const totalDocs = workers * perWorker
				ids := make([][]byte, totalDocs)
				docs := make([][]byte, totalDocs)
				for i := 0; i < totalDocs; i++ {
					id := fmt.Sprintf("d%03d", i)
					ids[i] = []byte(id)
					docs[i] = encodeWireTestDoc(t, format, fmt.Sprintf(`{"_id":%q,"email":"%s@example.com","score":0.0}`, id, id))
				}
				if _, err := clients[0].InsertBatch(ctx, collName, format, ids, docs, AckVisible); err != nil {
					t.Fatalf("InsertBatch: %v", err)
				}

				var wg sync.WaitGroup
				errCh := make(chan error, workers)
				ref := CollectionNameRef(collName)
				for w := 0; w < workers; w++ {
					wg.Add(1)
					go func(worker int, c *Client) {
						defer wg.Done()
						for j := 0; j < perWorker; j++ {
							idx := worker*perWorker + j
							mut := collections.DocumentMutation{
								Ops: []collections.FieldMutation{
									{Op: collections.FieldOpSet, Path: "score", Value: collections.FieldFloat64(float64(idx + 1))},
								},
							}
							res, err := c.MutateDocument(ctx, ref, ids[idx], mut, collections.MutateOptions{})
							if err != nil {
								errCh <- fmt.Errorf("worker %d op %d: %w", worker, j, err)
								return
							}
							if res.MatchedCount != 1 || res.ModifiedCount != 1 {
								errCh <- fmt.Errorf("worker %d op %d: matched=%d modified=%d want 1,1", worker, j, res.MatchedCount, res.ModifiedCount)
								return
							}
						}
					}(w, clients[w])
				}
				wg.Wait()
				close(errCh)
				for err := range errCh {
					t.Fatal(err)
				}

				// Verify every document reflects its final score.
				col, err := mgr.OpenCollection(collName)
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}
				gotDocs, present, err := clients[0].GetMany(ctx, collName, ids)
				if err != nil {
					t.Fatalf("GetMany: %v", err)
				}
				for i := 0; i < totalDocs; i++ {
					if !present[i] {
						t.Fatalf("missing doc %d", i)
					}
					m := decodeStoredTestDocMap(t, col, format, gotDocs[i])
					if m["score"] != float64(i+1) {
						t.Fatalf("doc %d score=%v want %v", i, m["score"], float64(i+1))
					}
				}
			})
		}
	}
}

func TestMutateCombinerDuplicateIDPartitioning(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Direct wave partitioning test: verify FIFO ordering when a single batch
	// contains duplicate _ids mixed with distinct _ids.
	_, srv, mgr, _ := serveCollectionPipeWithServer(t)

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.dup_ids",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("app.dup_ids")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	docA := encodeWireTestDoc(t, collections.DocumentFormatTemplateV1, `{"_id":"a","seq":0,"cnt":0}`)
	docB := encodeWireTestDoc(t, collections.DocumentFormatTemplateV1, `{"_id":"b","seq":0,"cnt":0}`)
	if _, err := col.InsertBatch([][]byte{[]byte("a"), []byte("b")}, [][]byte{docA, docB}); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	// Build a single batch containing [a(seq=1,cnt+=1), b(seq=10), a(seq=2,cnt+=1), a(seq=3,cnt+=1)].
	mkItem := func(id string, seq int64, inc int64) *mutateCombineItem {
		ops := []collections.FieldMutation{
			{Op: collections.FieldOpSet, Path: "seq", Value: collections.FieldInt64(seq)},
		}
		if inc != 0 {
			ops = append(ops, collections.FieldMutation{Op: collections.FieldOpInc, Path: "cnt", Value: collections.FieldInt64(inc)})
		}
		return acquireMutateCombineItem(mutateCombineRequest{
			collectionName: "app.dup_ids",
			collection:     col,
			docID:          []byte(id),
			mutation:       collections.DocumentMutation{Ops: ops},
			ack:            AckVisible,
		})
	}
	batch := []*mutateCombineItem{
		mkItem("a", 1, 1),
		mkItem("b", 10, 0),
		mkItem("a", 2, 1),
		mkItem("a", 3, 1),
	}
	applyMutateCombineBatch(srv, batch)
	for i, item := range batch {
		res := <-item.done
		releaseMutateCombineItem(item)
		if res.err != nil {
			t.Fatalf("batch[%d] err=%v", i, res.err)
		}
		if res.res.MatchedCount != 1 {
			t.Fatalf("batch[%d] matched=%d want 1", i, res.res.MatchedCount)
		}
	}
	rawA, err := col.Get([]byte("a"))
	if err != nil {
		t.Fatalf("Get(a): %v", err)
	}
	mapA := decodeStoredTestDocMap(t, col, collections.DocumentFormatTemplateV1, rawA)
	if mapA["seq"] != float64(3) || mapA["cnt"] != float64(3) {
		t.Fatalf("doc a after FIFO duplicate waves: seq=%v cnt=%v want seq=3 cnt=3", mapA["seq"], mapA["cnt"])
	}
	rawB, err := col.Get([]byte("b"))
	if err != nil {
		t.Fatalf("Get(b): %v", err)
	}
	mapB := decodeStoredTestDocMap(t, col, collections.DocumentFormatTemplateV1, rawB)
	if mapB["seq"] != float64(10) {
		t.Fatalf("doc b after wave: seq=%v want 10", mapB["seq"])
	}

	// 2. Concurrent client test hitting the exact same _id across 4 writers.
	const workers = 4
	const opsPerWorker = 20
	clients := make([]*Client, workers)
	cleanups := make([]func() error, workers)
	for w := 0; w < workers; w++ {
		c, cl, err := NewInProcessClient(ctx, srv)
		if err != nil {
			t.Fatalf("NewInProcessClient[%d]: %v", w, err)
		}
		clients[w] = c
		cleanups[w] = cl
	}
	defer func() {
		for _, cl := range cleanups {
			_ = cl()
		}
	}()

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	ref := CollectionNameRef("app.dup_ids")
	incMut := collections.DocumentMutation{
		Ops: []collections.FieldMutation{
			{Op: collections.FieldOpInc, Path: "cnt", Value: collections.FieldInt64(1)},
		},
	}
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(c *Client) {
			defer wg.Done()
			for j := 0; j < opsPerWorker; j++ {
				if _, err := c.MutateDocument(ctx, ref, []byte("a"), incMut, collections.MutateOptions{}); err != nil {
					errCh <- err
					return
				}
			}
		}(clients[w])
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent same-id mutate: %v", err)
	}
	rawA, err = col.Get([]byte("a"))
	if err != nil {
		t.Fatalf("Get(a) after concurrent: %v", err)
	}
	mapA = decodeStoredTestDocMap(t, col, collections.DocumentFormatTemplateV1, rawA)
	wantCnt := float64(3 + workers*opsPerWorker)
	if mapA["cnt"] != wantCnt {
		t.Fatalf("concurrent same-id cnt=%v want %v", mapA["cnt"], wantCnt)
	}
}

func TestMutateCombinerRetryKeyIdempotency(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	_, srv, mgr, _ := serveCollectionPipeWithServer(t)

	const workers = 4
	clients := make([]*Client, workers)
	cleanups := make([]func() error, workers)
	for w := 0; w < workers; w++ {
		c, cl, err := NewInProcessClient(ctx, srv)
		if err != nil {
			t.Fatalf("NewInProcessClient[%d]: %v", w, err)
		}
		clients[w] = c
		cleanups[w] = cl
	}
	defer func() {
		for _, cl := range cleanups {
			_ = cl()
		}
	}()

	if _, err := clients[0].CreateCollection(ctx, collections.CollectionMeta{
		Name:    "app.retry_comb",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	ids := make([][]byte, workers)
	docs := make([][]byte, workers)
	for w := 0; w < workers; w++ {
		id := fmt.Sprintf("r%d", w)
		ids[w] = []byte(id)
		docs[w] = encodeWireTestDoc(t, collections.DocumentFormatTemplateV1, fmt.Sprintf(`{"_id":%q,"n":0}`, id))
	}
	if _, err := clients[0].InsertBatch(ctx, "app.retry_comb", collections.DocumentFormatTemplateV1, ids, docs, AckVisible); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	ref := CollectionNameRef("app.retry_comb")
	mut := collections.DocumentMutation{
		Ops: []collections.FieldMutation{
			{Op: collections.FieldOpInc, Path: "n", Value: collections.FieldInt64(1)},
		},
	}

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int, c *Client) {
			defer wg.Done()
			var sid [16]byte
			sid[0] = byte(worker + 1)
			for txn := int64(1); txn <= 10; txn++ {
				rctx := WithRetryWriteKey(ctx, sid, txn, 0)
				// Issue twice with identical retry key: must apply exactly once.
				for attempt := 0; attempt < 2; attempt++ {
					res, err := c.MutateDocument(rctx, ref, ids[worker], mut, collections.MutateOptions{})
					if err != nil {
						errCh <- fmt.Errorf("worker %d txn %d attempt %d: %w", worker, txn, attempt, err)
						return
					}
					if res.MatchedCount != 1 || res.ModifiedCount != 1 {
						errCh <- fmt.Errorf("worker %d txn %d attempt %d: got (%d,%d) want (1,1)", worker, txn, attempt, res.MatchedCount, res.ModifiedCount)
						return
					}
				}
			}
		}(w, clients[w])
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	col, err := mgr.OpenCollection("app.retry_comb")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	gotDocs, present, err := clients[0].GetMany(ctx, "app.retry_comb", ids)
	if err != nil {
		t.Fatalf("GetMany: %v", err)
	}
	for w := 0; w < workers; w++ {
		if !present[w] {
			t.Fatalf("missing doc %d", w)
		}
		m := decodeStoredTestDocMap(t, col, collections.DocumentFormatTemplateV1, gotDocs[w])
		if m["n"] != float64(10) {
			t.Fatalf("doc %d n=%v want 10 (retry idempotency broken)", w, m["n"])
		}
	}
}

func TestMutateCombinerErrorIsolationAndNonReplayability(t *testing.T) {
	// 1. Verify isSafeToSplitMutateBatchError never permits replay on ambiguous,
	// recovery-required, or generic errors.
	if isSafeToSplitMutateBatchError(nil) {
		t.Fatal("nil error should not be splittable")
	}
	if isSafeToSplitMutateBatchError(errors.New("generic io error")) {
		t.Fatal("generic error must never be replayed/split")
	}
	if isSafeToSplitMutateBatchError(collections.ErrCommitAmbiguous) {
		t.Fatal("ErrCommitAmbiguous must never be replayed/split")
	}
	if isSafeToSplitMutateBatchError(collections.ErrRecoveryRequired) {
		t.Fatal("collections.ErrRecoveryRequired must never be replayed/split")
	}
	if isSafeToSplitMutateBatchError(backenddb.ErrRecoveryRequired) {
		t.Fatal("backenddb.ErrRecoveryRequired must never be replayed/split")
	}
	if !isSafeToSplitMutateBatchError(collections.ErrMutationNotAccepted) {
		t.Fatal("ErrMutationNotAccepted should allow isolated per-item fallback")
	}
	if !isSafeToSplitMutateBatchError(&collections.UpdateBatchItemError{Index: 1, Err: errors.New("bad item")}) {
		t.Fatal("UpdateBatchItemError should allow isolated per-item fallback")
	}

	// 2. Partial error isolation: a wave with one invalid mutation (e.g., $inc on
	// a string field) and one valid mutation must isolate the error to the bad
	// item while applying the valid item.
	_, srv, mgr, _ := serveCollectionPipeWithServer(t)

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.err_iso",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("app.err_iso")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	docOK := encodeWireTestDoc(t, collections.DocumentFormatTemplateV1, `{"_id":"ok","val":10}`)
	docBad := encodeWireTestDoc(t, collections.DocumentFormatTemplateV1, `{"_id":"bad","val":"not-a-number"}`)
	if _, err := col.InsertBatch([][]byte{[]byte("ok"), []byte("bad")}, [][]byte{docOK, docBad}); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	itemOK := acquireMutateCombineItem(mutateCombineRequest{
		collectionName: "app.err_iso",
		collection:     col,
		docID:          []byte("ok"),
		mutation: collections.DocumentMutation{
			Ops: []collections.FieldMutation{
				{Op: collections.FieldOpInc, Path: "val", Value: collections.FieldInt64(5)},
			},
		},
		ack: AckVisible,
	})
	itemBad := acquireMutateCombineItem(mutateCombineRequest{
		collectionName: "app.err_iso",
		collection:     col,
		docID:          []byte("bad"),
		mutation: collections.DocumentMutation{
			Ops: []collections.FieldMutation{
				{Op: collections.FieldOpInc, Path: "val", Value: collections.FieldInt64(5)},
			},
		},
		ack: AckVisible,
	})
	applyMutateCombineWave(srv, []*mutateCombineItem{itemOK, itemBad})
	resOK := <-itemOK.done
	resBad := <-itemBad.done
	releaseMutateCombineItem(itemOK)
	releaseMutateCombineItem(itemBad)

	if resOK.err != nil {
		t.Fatalf("valid item in mixed wave failed: %v", resOK.err)
	}
	if resOK.res.MatchedCount != 1 || resOK.res.ModifiedCount != 1 {
		t.Fatalf("valid item result=(%d,%d) want (1,1)", resOK.res.MatchedCount, resOK.res.ModifiedCount)
	}
	if resBad.err == nil {
		t.Fatal("invalid item ($inc on string) unexpectedly succeeded")
	}
	rawOK, err := col.Get([]byte("ok"))
	if err != nil {
		t.Fatalf("Get(ok): %v", err)
	}
	mapOK := decodeStoredTestDocMap(t, col, collections.DocumentFormatTemplateV1, rawOK)
	if mapOK["val"] != float64(15) {
		t.Fatalf("valid item val=%v want 15", mapOK["val"])
	}
}

func decodeStoredTestDocMap(t testing.TB, col *collections.Collection, format collections.DocumentFormat, raw []byte) map[string]any {
	t.Helper()
	if format == collections.DocumentFormatTemplateV1 {
		jsonBytes, err := col.StoredDocumentJSON(raw)
		if err != nil {
			t.Fatalf("StoredDocumentJSON: %v", err)
		}
		return decodeWireTestDocMap(t, collections.DocumentFormatJSON, jsonBytes)
	}
	return decodeWireTestDocMap(t, format, raw)
}

func TestMutateCombinerTemplateV1BackslashPathParity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Eligibility predicate must reject backslash paths so they fall back to
	// standalone MutateDocument instead of being misinterpreted by escaped-path
	// splitting in UpdateTemplateV1PatchBatch.
	if isValidTemplateV1PatchPath(`a\b`) {
		t.Fatal(`isValidTemplateV1PatchPath("a\\b") = true, want false`)
	}

	_, srv, mgr, _ := serveCollectionPipeWithServer(t)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.tv1_backslash",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("app.tv1_backslash")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	ids := [][]byte{[]byte("solo"), []byte("comb1"), []byte("comb2")}
	docs := [][]byte{
		encodeWireTestDoc(t, collections.DocumentFormatTemplateV1, `{"_id":"solo","a\\b":1}`),
		encodeWireTestDoc(t, collections.DocumentFormatTemplateV1, `{"_id":"comb1","a\\b":1}`),
		encodeWireTestDoc(t, collections.DocumentFormatTemplateV1, `{"_id":"comb2","a\\b":1}`),
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	mut := collections.DocumentMutation{
		Ops: []collections.FieldMutation{
			{Op: collections.FieldOpSet, Path: `a\b`, Value: collections.FieldInt64(42)},
		},
	}

	// Standalone reference mutation.
	soloRes, err := col.MutateDocument([]byte("solo"), mut, collections.MutateOptions{})
	if err != nil {
		t.Fatalf("standalone MutateDocument: %v", err)
	}
	if soloRes.MatchedCount != 1 || soloRes.ModifiedCount != 1 {
		t.Fatalf("standalone result=(%d,%d), want (1,1)", soloRes.MatchedCount, soloRes.ModifiedCount)
	}

	// Combined wave mutation through applyMutateCombineWave.
	item1 := acquireMutateCombineItem(mutateCombineRequest{
		collectionName: "app.tv1_backslash",
		collection:     col,
		docID:          []byte("comb1"),
		mutation:       mut,
		ack:            AckVisible,
	})
	item2 := acquireMutateCombineItem(mutateCombineRequest{
		collectionName: "app.tv1_backslash",
		collection:     col,
		docID:          []byte("comb2"),
		mutation:       mut,
		ack:            AckVisible,
	})
	applyMutateCombineWave(srv, []*mutateCombineItem{item1, item2})
	res1 := <-item1.done
	res2 := <-item2.done
	releaseMutateCombineItem(item1)
	releaseMutateCombineItem(item2)
	if res1.err != nil || res2.err != nil {
		t.Fatalf("combined wave errs=(%v, %v)", res1.err, res2.err)
	}
	if res1.res.MatchedCount != soloRes.MatchedCount || res1.res.ModifiedCount != soloRes.ModifiedCount ||
		res2.res.MatchedCount != soloRes.MatchedCount || res2.res.ModifiedCount != soloRes.ModifiedCount {
		t.Fatalf("combined results=(%+v, %+v) != standalone %+v", res1.res, res2.res, soloRes)
	}

	// Verify exact field parity: only "_id" and literal `a\b` exist, never a second field.
	for _, id := range ids {
		raw, err := col.Get(id)
		if err != nil {
			t.Fatalf("Get(%q): %v", id, err)
		}
		m := decodeStoredTestDocMap(t, col, collections.DocumentFormatTemplateV1, raw)
		if len(m) != 2 || m[`a\b`] != float64(42) {
			t.Fatalf("doc %q = %#v, want exact 2 keys with a\\b=42", id, m)
		}
	}

	// Also exercise concurrent wire clients with backslash path under -race.
	c1, cl1, err := NewInProcessClient(ctx, srv)
	if err != nil {
		t.Fatalf("NewInProcessClient 1: %v", err)
	}
	defer func() { _ = cl1() }()
	c2, cl2, err := NewInProcessClient(ctx, srv)
	if err != nil {
		t.Fatalf("NewInProcessClient 2: %v", err)
	}
	defer func() { _ = cl2() }()

	mut2 := collections.DocumentMutation{
		Ops: []collections.FieldMutation{
			{Op: collections.FieldOpSet, Path: `a\b`, Value: collections.FieldInt64(99)},
		},
	}
	ref := CollectionNameRef("app.tv1_backslash")
	var wg sync.WaitGroup
	errCh := make(chan error, 2)
	for i, c := range []*Client{c1, c2} {
		wg.Add(1)
		go func(id []byte, client *Client) {
			defer wg.Done()
			res, err := client.MutateDocument(ctx, ref, id, mut2, collections.MutateOptions{})
			if err != nil {
				errCh <- err
				return
			}
			if res.MatchedCount != 1 || res.ModifiedCount != 1 {
				errCh <- fmt.Errorf("wire result=(%d,%d) want (1,1)", res.MatchedCount, res.ModifiedCount)
			}
		}(ids[i+1], c)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	for _, id := range ids[1:] {
		raw, err := col.Get(id)
		if err != nil {
			t.Fatalf("Get(%q): %v", id, err)
		}
		m := decodeStoredTestDocMap(t, col, collections.DocumentFormatTemplateV1, raw)
		if len(m) != 2 || m[`a\b`] != float64(99) {
			t.Fatalf("after wire mutate doc %q = %#v, want exact 2 keys with a\\b=99", id, m)
		}
	}
}

func TestMutateCombinerJSONEscapedStringNoOpParity(t *testing.T) {
	_, srv, mgr, _ := serveCollectionPipeWithServer(t)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.json_esc_noop",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("app.json_esc_noop")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	rawDoc := []byte(`{"_id":"solo","v":"\u0061"}`)
	if _, err := col.InsertBatch(
		[][]byte{[]byte("solo"), []byte("comb1"), []byte("comb2")},
		[][]byte{
			rawDoc,
			[]byte(`{"_id":"comb1","v":"\u0061"}`),
			[]byte(`{"_id":"comb2","v":"\u0061"}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	mutStr := collections.DocumentMutation{
		Ops: []collections.FieldMutation{
			{Op: collections.FieldOpSet, Path: "v", Value: collections.FieldString("a")},
		},
	}
	mutRaw := collections.DocumentMutation{
		Ops: []collections.FieldMutation{
			{Op: collections.FieldOpSet, Path: "v", Value: collections.FieldRawJSON([]byte(`"a"`))},
		},
	}

	// Standalone reference must report MatchedCount=1, ModifiedCount=0.
	soloRes, err := col.MutateDocument([]byte("solo"), mutStr, collections.MutateOptions{})
	if err != nil {
		t.Fatalf("standalone MutateDocument: %v", err)
	}
	if soloRes.MatchedCount != 1 || soloRes.ModifiedCount != 0 {
		t.Fatalf("standalone result=(%d,%d), want (1,0)", soloRes.MatchedCount, soloRes.ModifiedCount)
	}

	// Combined wave must also report MatchedCount=1, ModifiedCount=0 for both FieldString and FieldRawJSON.
	item1 := acquireMutateCombineItem(mutateCombineRequest{
		collectionName: "app.json_esc_noop",
		collection:     col,
		docID:          []byte("comb1"),
		mutation:       mutStr,
		ack:            AckVisible,
	})
	item2 := acquireMutateCombineItem(mutateCombineRequest{
		collectionName: "app.json_esc_noop",
		collection:     col,
		docID:          []byte("comb2"),
		mutation:       mutRaw,
		ack:            AckVisible,
	})
	applyMutateCombineWave(srv, []*mutateCombineItem{item1, item2})
	res1 := <-item1.done
	res2 := <-item2.done
	releaseMutateCombineItem(item1)
	releaseMutateCombineItem(item2)
	if res1.err != nil || res2.err != nil {
		t.Fatalf("combined wave errs=(%v, %v)", res1.err, res2.err)
	}
	if res1.res.MatchedCount != 1 || res1.res.ModifiedCount != 0 {
		t.Fatalf("combined FieldString result=(%d,%d), want (1,0)", res1.res.MatchedCount, res1.res.ModifiedCount)
	}
	if res2.res.MatchedCount != 1 || res2.res.ModifiedCount != 0 {
		t.Fatalf("combined FieldRawJSON result=(%d,%d), want (1,0)", res2.res.MatchedCount, res2.res.ModifiedCount)
	}
}

func TestMutateCombinerTemplateV1UniqueSwapConflict(t *testing.T) {
	_, srv, mgr, _ := serveCollectionPipeWithServer(t)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.tv1_unique_swap",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatTemplateV1},
		Indexes: []collections.IndexDefinition{
			{Name: "email_1", Field: "email", ValueType: collections.IndexValueString, Unique: true},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("app.tv1_unique_swap")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	if _, err := col.InsertBatch(
		[][]byte{[]byte("u1"), []byte("u2")},
		[][]byte{
			encodeWireTestDoc(t, collections.DocumentFormatTemplateV1, `{"_id":"u1","email":"a@x","score":1}`),
			encodeWireTestDoc(t, collections.DocumentFormatTemplateV1, `{"_id":"u2","email":"b@x","score":2}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	// 1. Swapping unique email values across u1 and u2 in one combined wave must
	// fall back to sequential MutateDocument execution so BOTH fail with a
	// unique-index conflict (matching standalone MutateDocument).
	item1 := acquireMutateCombineItem(mutateCombineRequest{
		collectionName: "app.tv1_unique_swap",
		collection:     col,
		docID:          []byte("u1"),
		mutation: collections.DocumentMutation{
			Ops: []collections.FieldMutation{
				{Op: collections.FieldOpSet, Path: "email", Value: collections.FieldString("b@x")},
			},
		},
		ack: AckVisible,
	})
	item2 := acquireMutateCombineItem(mutateCombineRequest{
		collectionName: "app.tv1_unique_swap",
		collection:     col,
		docID:          []byte("u2"),
		mutation: collections.DocumentMutation{
			Ops: []collections.FieldMutation{
				{Op: collections.FieldOpSet, Path: "email", Value: collections.FieldString("a@x")},
			},
		},
		ack: AckVisible,
	})
	applyMutateCombineWave(srv, []*mutateCombineItem{item1, item2})
	res1 := <-item1.done
	res2 := <-item2.done
	releaseMutateCombineItem(item1)
	releaseMutateCombineItem(item2)

	if !errors.Is(res1.err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("u1 swap err=%v, want ErrUniqueIndexConflict", res1.err)
	}
	if !errors.Is(res2.err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("u2 swap err=%v, want ErrUniqueIndexConflict", res2.err)
	}

	// Verify both documents retained their original emails.
	for id, wantEmail := range map[string]string{"u1": "a@x", "u2": "b@x"} {
		raw, err := col.Get([]byte(id))
		if err != nil {
			t.Fatalf("Get(%q): %v", id, err)
		}
		m := decodeStoredTestDocMap(t, col, collections.DocumentFormatTemplateV1, raw)
		if m["email"] != wantEmail {
			t.Fatalf("doc %q email=%v, want %q", id, m["email"], wantEmail)
		}
	}

	// 2. Mutating a non-unique field ("score") on the same collection with a
	// unique "email" index must still combine into a single batch wave.
	beforeBatches := srv.counters.snapshot()["mutate_combiner.batches_total"]
	score1 := acquireMutateCombineItem(mutateCombineRequest{
		collectionName: "app.tv1_unique_swap",
		collection:     col,
		docID:          []byte("u1"),
		mutation: collections.DocumentMutation{
			Ops: []collections.FieldMutation{
				{Op: collections.FieldOpSet, Path: "score", Value: collections.FieldInt64(10)},
			},
		},
		ack: AckVisible,
	})
	score2 := acquireMutateCombineItem(mutateCombineRequest{
		collectionName: "app.tv1_unique_swap",
		collection:     col,
		docID:          []byte("u2"),
		mutation: collections.DocumentMutation{
			Ops: []collections.FieldMutation{
				{Op: collections.FieldOpSet, Path: "score", Value: collections.FieldInt64(20)},
			},
		},
		ack: AckVisible,
	})
	applyMutateCombineWave(srv, []*mutateCombineItem{score1, score2})
	sRes1 := <-score1.done
	sRes2 := <-score2.done
	releaseMutateCombineItem(score1)
	releaseMutateCombineItem(score2)

	if sRes1.err != nil || sRes2.err != nil {
		t.Fatalf("non-unique score wave errs=(%v, %v)", sRes1.err, sRes2.err)
	}
	if sRes1.res.ModifiedCount != 1 || sRes2.res.ModifiedCount != 1 {
		t.Fatalf("non-unique score wave results=(%+v, %+v), want ModifiedCount=1", sRes1.res, sRes2.res)
	}
	afterBatches := srv.counters.snapshot()["mutate_combiner.batches_total"]
	if afterBatches != beforeBatches+1 {
		t.Fatalf("expected non-unique score wave to combine (batches_total=%d, want %d)", afterBatches, beforeBatches+1)
	}
}

func TestMutateCombinerJSONRawJSONWhitespaceNoOpParity(t *testing.T) {
	_, srv, mgr, _ := serveCollectionPipeWithServer(t)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.json_raw_ws",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("app.json_raw_ws")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	if _, err := col.InsertBatch(
		[][]byte{[]byte("solo_num"), []byte("num_noop"), []byte("str_noop"), []byte("num_upd")},
		[][]byte{
			[]byte(`{"_id":"solo_num","v":1}`),
			[]byte(`{"_id":"num_noop","v":1}`),
			[]byte(`{"_id":"str_noop","v":"a"}`),
			[]byte(`{"_id":"num_upd","v":1}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	mutNumNoOp := collections.DocumentMutation{
		Ops: []collections.FieldMutation{
			{Op: collections.FieldOpSet, Path: "v", Value: collections.FieldRawJSON([]byte(" 1 "))},
		},
	}
	mutStrNoOp := collections.DocumentMutation{
		Ops: []collections.FieldMutation{
			{Op: collections.FieldOpSet, Path: "v", Value: collections.FieldRawJSON([]byte(` "a" `))},
		},
	}
	mutNumUpd := collections.DocumentMutation{
		Ops: []collections.FieldMutation{
			{Op: collections.FieldOpSet, Path: "v", Value: collections.FieldRawJSON([]byte(" 2 "))},
		},
	}

	// Standalone reference must report MatchedCount=1, ModifiedCount=0.
	soloRes, err := col.MutateDocument([]byte("solo_num"), mutNumNoOp, collections.MutateOptions{})
	if err != nil {
		t.Fatalf("standalone MutateDocument: %v", err)
	}
	if soloRes.MatchedCount != 1 || soloRes.ModifiedCount != 0 {
		t.Fatalf("standalone result=(%d,%d), want (1,0)", soloRes.MatchedCount, soloRes.ModifiedCount)
	}

	// Combined wave must match standalone no-op behavior and trim whitespace on writes.
	item1 := acquireMutateCombineItem(mutateCombineRequest{
		collectionName: "app.json_raw_ws",
		collection:     col,
		docID:          []byte("num_noop"),
		mutation:       mutNumNoOp,
		ack:            AckVisible,
	})
	item2 := acquireMutateCombineItem(mutateCombineRequest{
		collectionName: "app.json_raw_ws",
		collection:     col,
		docID:          []byte("str_noop"),
		mutation:       mutStrNoOp,
		ack:            AckVisible,
	})
	item3 := acquireMutateCombineItem(mutateCombineRequest{
		collectionName: "app.json_raw_ws",
		collection:     col,
		docID:          []byte("num_upd"),
		mutation:       mutNumUpd,
		ack:            AckVisible,
	})
	applyMutateCombineWave(srv, []*mutateCombineItem{item1, item2, item3})
	res1 := <-item1.done
	res2 := <-item2.done
	res3 := <-item3.done
	releaseMutateCombineItem(item1)
	releaseMutateCombineItem(item2)
	releaseMutateCombineItem(item3)

	if res1.err != nil || res2.err != nil || res3.err != nil {
		t.Fatalf("combined wave errs=(%v, %v, %v)", res1.err, res2.err, res3.err)
	}
	if res1.res.MatchedCount != 1 || res1.res.ModifiedCount != 0 {
		t.Fatalf("num_noop result=(%d,%d), want (1,0)", res1.res.MatchedCount, res1.res.ModifiedCount)
	}
	if res2.res.MatchedCount != 1 || res2.res.ModifiedCount != 0 {
		t.Fatalf("str_noop result=(%d,%d), want (1,0)", res2.res.MatchedCount, res2.res.ModifiedCount)
	}
	if res3.res.MatchedCount != 1 || res3.res.ModifiedCount != 1 {
		t.Fatalf("num_upd result=(%d,%d), want (1,1)", res3.res.MatchedCount, res3.res.ModifiedCount)
	}
	rawUpd, err := col.Get([]byte("num_upd"))
	if err != nil {
		t.Fatalf("Get(num_upd): %v", err)
	}
	if string(rawUpd) != `{"_id":"num_upd","v":2}` {
		t.Fatalf("num_upd stored=%q, want %q", string(rawUpd), `{"_id":"num_upd","v":2}`)
	}
}

func TestMutateCombinerDropRecreateStaleHandleIsolation(t *testing.T) {
	_, srv, mgr, _ := serveCollectionPipeWithServer(t)
	const collName = "app.stale_incarnation"
	meta := &collections.CollectionMeta{
		Name:    collName,
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection(1): %v", err)
	}
	staleCol, err := mgr.OpenCollection(collName)
	if err != nil {
		t.Fatalf("OpenCollection(stale): %v", err)
	}
	if _, err := staleCol.Insert([]byte("d1"), []byte(`{"_id":"d1","v":"old"}`)); err != nil {
		t.Fatalf("Insert(stale): %v", err)
	}

	// Drop and recreate the collection with the same name.
	if dropped, err := mgr.DropCollection(collName); err != nil || !dropped {
		t.Fatalf("DropCollection=(%v, %v), want (true, nil)", dropped, err)
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection(2): %v", err)
	}
	freshCol, err := mgr.OpenCollection(collName)
	if err != nil {
		t.Fatalf("OpenCollection(fresh): %v", err)
	}
	if _, err := freshCol.InsertBatch(
		[][]byte{[]byte("d1"), []byte("d2")},
		[][]byte{
			[]byte(`{"_id":"d1","v":"init1"}`),
			[]byte(`{"_id":"d2","v":"init2"}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch(fresh): %v", err)
	}

	mkItem := func(col *collections.Collection, id, val string) *mutateCombineItem {
		return acquireMutateCombineItem(mutateCombineRequest{
			collectionName: collName,
			collection:     col,
			docID:          []byte(id),
			mutation: collections.DocumentMutation{
				Ops: []collections.FieldMutation{
					{Op: collections.FieldOpSet, Path: "v", Value: collections.FieldString(val)},
				},
			},
			ack: AckVisible,
		})
	}

	// 1. Batch [freshReq, staleReq]: staleReq must fail and NOT touch freshCol,
	// while freshReq succeeds on freshCol.
	fresh1 := mkItem(freshCol, "d1", "fresh_ok_1")
	stale1 := mkItem(staleCol, "d2", "stale_should_fail_1")
	applyMutateCombineBatch(srv, []*mutateCombineItem{fresh1, stale1})
	fRes1 := <-fresh1.done
	sRes1 := <-stale1.done
	releaseMutateCombineItem(fresh1)
	releaseMutateCombineItem(stale1)

	if fRes1.err != nil || fRes1.res.ModifiedCount != 1 {
		t.Fatalf("fresh1=(%+v, %v), want ModifiedCount=1 err=nil", fRes1.res, fRes1.err)
	}
	if sRes1.err == nil {
		t.Fatal("stale1 unexpectedly succeeded against recreated collection")
	}
	if raw, err := freshCol.Get([]byte("d2")); err != nil || string(raw) != `{"_id":"d2","v":"init2"}` {
		t.Fatalf("stale1 modified freshCol d2: raw=%q err=%v", string(raw), err)
	}

	// 2. Reverse order [staleReq, freshReq] (and direct applyMutateCombineWave defense-in-depth).
	stale2 := mkItem(staleCol, "d2", "stale_should_fail_2")
	fresh2 := mkItem(freshCol, "d1", "fresh_ok_2")
	applyMutateCombineWave(srv, []*mutateCombineItem{stale2, fresh2})
	sRes2 := <-stale2.done
	fRes2 := <-fresh2.done
	releaseMutateCombineItem(stale2)
	releaseMutateCombineItem(fresh2)

	if sRes2.err == nil {
		t.Fatal("stale2 unexpectedly succeeded against recreated collection")
	}
	if fRes2.err != nil || fRes2.res.ModifiedCount != 1 {
		t.Fatalf("fresh2=(%+v, %v), want ModifiedCount=1 err=nil", fRes2.res, fRes2.err)
	}
	if raw, err := freshCol.Get([]byte("d2")); err != nil || string(raw) != `{"_id":"d2","v":"init2"}` {
		t.Fatalf("stale2 modified freshCol d2: raw=%q err=%v", string(raw), err)
	}

	// 3. Two distinct live handles to the same collection incarnation must still combine.
	freshCol2, err := mgr.OpenCollection(collName)
	if err != nil {
		t.Fatalf("OpenCollection(fresh2): %v", err)
	}
	beforeBatches := srv.counters.snapshot()["mutate_combiner.batches_total"]
	live1 := mkItem(freshCol, "d1", "live_combined_1")
	live2 := mkItem(freshCol2, "d2", "live_combined_2")
	applyMutateCombineBatch(srv, []*mutateCombineItem{live1, live2})
	lRes1 := <-live1.done
	lRes2 := <-live2.done
	releaseMutateCombineItem(live1)
	releaseMutateCombineItem(live2)

	if lRes1.err != nil || lRes2.err != nil {
		t.Fatalf("live distinct handles errs=(%v, %v)", lRes1.err, lRes2.err)
	}
	afterBatches := srv.counters.snapshot()["mutate_combiner.batches_total"]
	if afterBatches <= beforeBatches {
		t.Fatalf("expected two live handles to combine (batches_total=%d, before=%d)", afterBatches, beforeBatches)
	}
}

func BenchmarkNativeWireConcurrentMutate(b *testing.B) {
	ctx := context.Background()
	formats := []collections.DocumentFormat{
		collections.DocumentFormatBSON,
		collections.DocumentFormatJSON,
		collections.DocumentFormatTemplateV1,
	}
	for _, format := range formats {
		b.Run(string(format), func(b *testing.B) {
			mgr, _, db, cleanup := benchmarkCollection(b)
			defer cleanup()
			srv := NewServer(ServerOptions{Collections: mgr, Backend: db})
			defer func() { _ = srv.Close() }()

			const workers = 4
			const numDocs = 256
			clients := make([]*Client, workers)
			cleanups := make([]func() error, workers)
			for w := 0; w < workers; w++ {
				c, cl, err := NewInProcessClient(ctx, srv)
				if err != nil {
					b.Fatalf("NewInProcessClient[%d]: %v", w, err)
				}
				clients[w] = c
				cleanups[w] = cl
			}
			defer func() {
				for _, cl := range cleanups {
					_ = cl()
				}
			}()

			collName := "bench.mut_" + string(format)
			if _, err := clients[0].CreateCollection(ctx, collections.CollectionMeta{
				Name:    collName,
				Options: collections.CollectionOptions{DocumentFormat: format},
				Indexes: []collections.IndexDefinition{
					{Name: "email_1", Field: "email", ValueType: collections.IndexValueString, Unique: true},
				},
			}); err != nil {
				b.Fatalf("CreateCollection: %v", err)
			}
			ids := make([][]byte, numDocs)
			docs := make([][]byte, numDocs)
			for i := 0; i < numDocs; i++ {
				id := fmt.Sprintf("u%04d", i)
				ids[i] = []byte(id)
				docs[i] = encodeWireTestDoc(b, format, fmt.Sprintf(`{"_id":%q,"email":"%s@example.com","score":1.0}`, id, id))
			}
			if _, err := clients[0].InsertBatch(ctx, collName, format, ids, docs, AckVisible); err != nil {
				b.Fatalf("InsertBatch: %v", err)
			}

			ref := CollectionNameRef(collName)
			var workerIdx atomic.Int64
			b.ReportAllocs()
			b.ResetTimer()
			b.SetParallelism(1)
			b.RunParallel(func(pb *testing.PB) {
				idx := int(workerIdx.Add(1)-1) % workers
				c := clients[idx]
				op := idx
				for pb.Next() {
					docIdx := op % numDocs
					op += workers
					mut := collections.DocumentMutation{
						Ops: []collections.FieldMutation{
							{Op: collections.FieldOpSet, Path: "score", Value: collections.FieldFloat64(float64(op%1000) / 10.0)},
						},
					}
					res, err := c.MutateDocument(ctx, ref, ids[docIdx], mut, collections.MutateOptions{})
					if err != nil || res.MatchedCount != 1 {
						b.Fatalf("MutateDocument: matched=%d err=%v", res.MatchedCount, err)
					}
				}
			})
		})
	}
}

func TestNativeWireDropRecreateAndDeleteAcrossProfilesAndFormats(t *testing.T) {
	type profileCase struct {
		name       string
		commandWAL bool
		durability backenddb.DurabilityMode
		checkpoint bool
	}
	profiles := []profileCase{
		{
			name:       "command_wal_durable",
			commandWAL: true,
			durability: backenddb.DurabilityDurable,
		},
		{
			name:       "command_wal_relaxed",
			commandWAL: true,
			durability: backenddb.DurabilityWALOnRelaxed,
		},
		{
			name:       "no_wal_fast",
			commandWAL: false,
			durability: backenddb.DurabilityWALOffRelaxed,
			checkpoint: true,
		},
	}
	formats := []collections.DocumentFormat{
		collections.DocumentFormatBSON,
		collections.DocumentFormatJSON,
		collections.DocumentFormatTemplateV1,
	}

	openNativeWire := func(t *testing.T, dir string, pc profileCase) (*Client, func()) {
		t.Helper()
		db, err := backenddb.Open(backenddb.Options{
			Dir:        dir,
			CommandWAL: pc.commandWAL,
			Durability: pc.durability,
		})
		if err != nil {
			t.Fatalf("backenddb.Open(%s): %v", pc.name, err)
		}
		mgr := collections.NewCollectionManager(db)
		srv := NewServer(ServerOptions{
			Collections: mgr,
			Backend:     db,
		})
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		client, closeClient, err := NewInProcessClient(ctx, srv)
		cancel()
		if err != nil {
			_ = srv.Close()
			_ = mgr.Close()
			_ = db.Close()
			t.Fatalf("NewInProcessClient: %v", err)
		}
		cleanup := func() {
			_ = closeClient()
			_ = srv.Close()
			_ = mgr.Close()
			_ = db.Close()
		}
		return client, cleanup
	}

	for _, pc := range profiles {
		for _, format := range formats {
			t.Run(pc.name+"/"+string(format), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				dir := t.TempDir()

				client, close1 := openNativeWire(t, dir, pc)
				scratchName := "app.drop_recreate_" + string(format)
				liveName := "app.delete_live_" + string(format)

				scratchMeta := collections.CollectionMeta{
					Name: scratchName,
					Options: collections.CollectionOptions{
						DocumentFormat: format,
					},
				}
				seedIDs := make([][]byte, 8)
				seedDocs := make([][]byte, 8)
				for i := range seedIDs {
					id := fmt.Sprintf("s%d", i)
					seedIDs[i] = []byte(id)
					seedDocs[i] = encodeWireTestDoc(t, format, fmt.Sprintf(`{"_id":%q,"v":"seed-%d"}`, id, i))
				}

				// 3 drop+recreate cycles without explicit flush between insert and drop.
				for cycle := 0; cycle < 3; cycle++ {
					if _, err := client.CreateCollection(ctx, scratchMeta); err != nil {
						close1()
						t.Fatalf("cycle %d CreateCollection: %v", cycle, err)
					}
					if err := client.InsertBatchNoResult(ctx, scratchName, format, seedIDs, seedDocs, AckVisible); err != nil {
						close1()
						t.Fatalf("cycle %d InsertBatchNoResult: %v", cycle, err)
					}
					dropped, err := client.DropCollection(ctx, scratchName)
					if err != nil || !dropped {
						close1()
						t.Fatalf("cycle %d DropCollection=(%v,%v), want (true,nil)", cycle, dropped, err)
					}
				}
				// Dropping a non-existent collection returns (false, nil).
				if dropped, err := client.DropCollection(ctx, scratchName); err != nil || dropped {
					close1()
					t.Fatalf("second DropCollection=(%v,%v), want (false,nil)", dropped, err)
				}

				// Recreate scratchName and verify no prior-incarnation docs leaked.
				if _, err := client.CreateCollection(ctx, scratchMeta); err != nil {
					close1()
					t.Fatalf("recreate CreateCollection: %v", err)
				}
				_, present, err := client.GetMany(ctx, scratchName, seedIDs[:2])
				if err != nil {
					close1()
					t.Fatalf("GetMany after recreate: %v", err)
				}
				for i, p := range present {
					if p {
						close1()
						t.Fatalf("doc %d leaked across drop+recreate", i)
					}
				}

				// Exercise single-id and multi-id DeleteBatch on an indexed collection.
				liveMeta := collections.CollectionMeta{
					Name: liveName,
					Options: collections.CollectionOptions{
						DocumentFormat: format,
					},
					Indexes: []collections.IndexDefinition{
						{Name: "tag_1", Field: "tag", ValueType: collections.IndexValueString},
					},
				}
				if _, err := client.CreateCollection(ctx, liveMeta); err != nil {
					close1()
					t.Fatalf("CreateCollection live: %v", err)
				}
				liveIDs := [][]byte{[]byte("d0"), []byte("d1"), []byte("d2"), []byte("d3")}
				liveDocs := [][]byte{
					encodeWireTestDoc(t, format, `{"_id":"d0","tag":"t0"}`),
					encodeWireTestDoc(t, format, `{"_id":"d1","tag":"t1"}`),
					encodeWireTestDoc(t, format, `{"_id":"d2","tag":"t2"}`),
					encodeWireTestDoc(t, format, `{"_id":"d3","tag":"t3"}`),
				}
				if _, err := client.InsertBatch(ctx, liveName, format, liveIDs, liveDocs, AckVisible); err != nil {
					close1()
					t.Fatalf("InsertBatch live: %v", err)
				}
				if err := client.FlushCollection(ctx, liveName); err != nil {
					close1()
					t.Fatalf("FlushCollection live: %v", err)
				}
				if deleted, err := client.DeleteBatch(ctx, liveName, [][]byte{[]byte("d0")}, AckVisible); err != nil || deleted != 1 {
					close1()
					t.Fatalf("DeleteBatch(single)=(%d,%v), want (1,nil)", deleted, err)
				}
				if deleted, err := client.DeleteBatch(ctx, liveName, [][]byte{[]byte("d1"), []byte("d2")}, AckVisible); err != nil || deleted != 2 {
					close1()
					t.Fatalf("DeleteBatch(multi)=(%d,%v), want (2,nil)", deleted, err)
				}
				if deleted, err := client.DeleteBatch(ctx, liveName, [][]byte{[]byte("d0")}, AckVisible); err != nil || deleted != 0 {
					close1()
					t.Fatalf("DeleteBatch(missing)=(%d,%v), want (0,nil)", deleted, err)
				}
				if pc.checkpoint {
					if err := client.Checkpoint(ctx); err != nil {
						close1()
						t.Fatalf("Checkpoint: %v", err)
					}
				}
				close1()

				// Reopen and verify durable/relaxed/fast post-reopen state.
				client2, close2 := openNativeWire(t, dir, pc)
				defer close2()

				_, present2, err := client2.GetMany(ctx, scratchName, seedIDs[:2])
				if err != nil {
					t.Fatalf("reopen GetMany scratch: %v", err)
				}
				for i, p := range present2 {
					if p {
						t.Fatalf("reopen: doc %d leaked in recreated scratch collection", i)
					}
				}
				_, livePresent, err := client2.GetMany(ctx, liveName, liveIDs)
				if err != nil {
					t.Fatalf("reopen GetMany live: %v", err)
				}
				wantPresent := []bool{false, false, false, true}
				for i, want := range wantPresent {
					if livePresent[i] != want {
						t.Fatalf("reopen live doc d%d present=%v, want %v", i, livePresent[i], want)
					}
				}
			})
		}
	}
}

func TestNativeWireDropRecreateAndDeleteConcurrentRace(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		CommandWAL: false,
		Durability: backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	defer func() { _ = db.Close() }()
	mgr := collections.NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()
	srv := NewServer(ServerOptions{Collections: mgr, Backend: db})
	defer func() { _ = srv.Close() }()

	c1, cl1, err := NewInProcessClient(ctx, srv)
	if err != nil {
		t.Fatalf("NewInProcessClient 1: %v", err)
	}
	defer func() { _ = cl1() }()
	c2, cl2, err := NewInProcessClient(ctx, srv)
	if err != nil {
		t.Fatalf("NewInProcessClient 2: %v", err)
	}
	defer func() { _ = cl2() }()

	const liveName = "app.race_delete"
	if _, err := c1.CreateCollection(ctx, collections.CollectionMeta{
		Name:    liveName,
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection live: %v", err)
	}
	ids := make([][]byte, 32)
	docs := make([][]byte, 32)
	for i := range ids {
		id := fmt.Sprintf("r%02d", i)
		ids[i] = []byte(id)
		docs[i] = []byte(fmt.Sprintf(`{"_id":%q,"n":%d}`, id, i))
	}
	if _, err := c1.InsertBatch(ctx, liveName, collections.DocumentFormatJSON, ids, docs, AckVisible); err != nil {
		t.Fatalf("InsertBatch live: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 2)

	// Worker 1: repeatedly create + insert + drop a scratch collection.
	wg.Add(1)
	go func() {
		defer wg.Done()
		scratchMeta := collections.CollectionMeta{
			Name:    "app.race_scratch",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}
		for i := 0; i < 20; i++ {
			if _, err := c1.CreateCollection(ctx, scratchMeta); err != nil {
				errCh <- fmt.Errorf("create %d: %w", i, err)
				return
			}
			if err := c1.InsertBatchNoResult(ctx, scratchMeta.Name, collections.DocumentFormatJSON, ids[:4], docs[:4], AckVisible); err != nil {
				errCh <- fmt.Errorf("insert %d: %w", i, err)
				return
			}
			if _, err := c1.DropCollection(ctx, scratchMeta.Name); err != nil {
				errCh <- fmt.Errorf("drop %d: %w", i, err)
				return
			}
		}
	}()

	// Worker 2: delete documents concurrently on liveName.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < len(ids); i++ {
			for attempt := 0; attempt < 16; attempt++ {
				_, err := c2.DeleteBatch(ctx, liveName, ids[i:i+1], AckVisible)
				if err == nil {
					break
				}
				if !isRemoteError(err, iwire.ErrCatalogVersionMismatch) {
					errCh <- fmt.Errorf("delete %d: %w", i, err)
					return
				}
			}
		}
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestNativeWireTier2DocumentFilterRoundTrip(t *testing.T) {
	formats := []collections.DocumentFormat{
		collections.DocumentFormatBSON,
		collections.DocumentFormatJSON,
		collections.DocumentFormatTemplateV1,
	}
	for _, format := range formats {
		t.Run(string(format), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			client, _, _ := serveCollectionPipe(t)
			if err := client.Hello(ctx); err != nil {
				t.Fatalf("Hello: %v", err)
			}

			meta := collections.CollectionMeta{
				Name:    "app.tier2_wire",
				Options: collections.CollectionOptions{DocumentFormat: format},
				Indexes: []collections.IndexDefinition{
					{Name: "name_1", Field: "name", ValueType: collections.IndexValueBSONOrderedV2},
					{Name: "score_1", Field: "score", ValueType: collections.IndexValueBSONOrderedV2},
				},
			}
			if _, err := client.CreateCollection(ctx, meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			ref := CollectionNameRef("app.tier2_wire")

			ids := [][]byte{[]byte("w1"), []byte("w2"), []byte("w3"), []byte("w4")}
			docs := [][]byte{
				encodeWireTestDoc(t, format, `{"_id":"w1","name":"Alpha-01","dept":"eng","score":10,"tags":["go","db","fast"],"items":[{"k":"a","v":15},{"k":"b","v":5}]}`),
				encodeWireTestDoc(t, format, `{"_id":"w2","name":"alpha-02","dept":"eng","score":15,"tags":["go","net"],"items":[{"k":"a","v":30}]}`),
				encodeWireTestDoc(t, format, `{"_id":"w3","name":"Beta-01","dept":"ops","score":21,"tags":["ops"],"items":[{"k":"b","v":10}],"extra":null}`),
				encodeWireTestDoc(t, format, `{"_id":"w4","name":"Gamma-01","dept":"sales","score":"text","tags":[],"items":[]}`),
			}
			if _, err := client.InsertBatch(ctx, meta.Name, format, ids, docs, AckVisible); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			cases := []struct {
				name   string
				filter collections.DocumentFilter
				want   int64
			}{
				{
					name: "regex_case_insensitive",
					filter: collections.DocumentFilter{
						Predicates: []collections.FieldPredicate{
							{Field: "name", Op: collections.FilterOpRegex, Value: collections.FieldString("^alpha-"), RegexOptions: "i"},
						},
					},
					want: 2,
				},
				{
					name: "elemMatch",
					filter: collections.DocumentFilter{
						Predicates: []collections.FieldPredicate{
							{
								Field: "items",
								Op:    collections.FilterOpElemMatch,
								ElemMatch: &collections.DocumentFilter{
									Predicates: []collections.FieldPredicate{
										{Field: "k", Op: collections.FilterOpEq, Value: collections.FieldString("a")},
										{Field: "v", Op: collections.FilterOpGte, Value: collections.FieldInt64(20)},
									},
								},
							},
						},
					},
					want: 1,
				},
				{
					name: "size_and_all",
					filter: collections.DocumentFilter{
						Predicates: []collections.FieldPredicate{
							{Field: "tags", Op: collections.FilterOpSize, Value: collections.FieldInt64(3)},
							{Field: "tags", Op: collections.FilterOpAll, Values: []collections.FieldValue{collections.FieldString("db"), collections.FieldString("go")}},
						},
					},
					want: 1,
				},
				{
					name: "type_and_mod",
					filter: collections.DocumentFilter{
						Predicates: []collections.FieldPredicate{
							{Field: "score", Op: collections.FilterOpType, Value: collections.FieldString("number")},
							{Field: "score", Op: collections.FilterOpMod, ModDivisor: 5, ModRemainder: 0},
						},
					},
					want: 2,
				},
				{
					name: "ne_nin_exists",
					filter: collections.DocumentFilter{
						Predicates: []collections.FieldPredicate{
							{Field: "dept", Op: collections.FilterOpNe, Value: collections.FieldString("sales")},
							{Field: "dept", Op: collections.FilterOpNin, Values: []collections.FieldValue{collections.FieldString("ops")}},
							{Field: "extra", Op: collections.FilterOpExists, Value: collections.FieldBool(false)},
						},
					},
					want: 2,
				},
				{
					name: "or_nor_not",
					filter: collections.DocumentFilter{
						Or: []collections.DocumentFilter{
							{Predicates: []collections.FieldPredicate{{Field: "dept", Op: collections.FilterOpEq, Value: collections.FieldString("eng")}}},
							{Predicates: []collections.FieldPredicate{{Field: "dept", Op: collections.FilterOpEq, Value: collections.FieldString("ops")}}},
						},
						Not: &collections.DocumentFilter{
							Predicates: []collections.FieldPredicate{{Field: "score", Op: collections.FilterOpEq, Value: collections.FieldInt64(10)}},
						},
					},
					want: 2,
				},
			}

			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					cnt, err := client.CountDocuments(ctx, ref, tc.filter, collections.CountOptions{})
					if err != nil {
						t.Fatalf("CountDocuments: %v", err)
					}
					if cnt.Count != tc.want {
						t.Fatalf("CountDocuments = %d, want %d", cnt.Count, tc.want)
					}
					scanRes, err := client.OpenScanFilter(ctx, meta.Name, tc.filter, 100, CursorLimits{})
					if err != nil {
						t.Fatalf("OpenScanFilter: %v", err)
					}
					if int64(len(scanRes.IDs)) != tc.want {
						t.Fatalf("OpenScanFilter len = %d, want %d", len(scanRes.IDs), tc.want)
					}
				})
			}

			// MutateByFilter over TCP with $or + $regex.
			mutRes, err := client.MutateByFilter(ctx, ref, collections.DocumentFilter{
				Or: []collections.DocumentFilter{
					{Predicates: []collections.FieldPredicate{{Field: "name", Op: collections.FilterOpRegex, Value: collections.FieldString("^Beta-")}}},
					{Predicates: []collections.FieldPredicate{{Field: "score", Op: collections.FilterOpMod, ModDivisor: 3, ModRemainder: 0}}},
				},
			}, collections.DocumentMutation{
				Ops: []collections.FieldMutation{{Op: collections.FieldOpSet, Path: "tagged", Value: collections.FieldBool(true)}},
			}, collections.MutateByFilterOptions{Multi: true})
			if err != nil {
				t.Fatalf("MutateByFilter: %v", err)
			}
			if mutRes.MatchedCount != 2 || mutRes.ModifiedCount != 2 {
				t.Fatalf("MutateByFilter = %+v, want matched=2 modified=2", mutRes)
			}

			// FindAndModify over TCP with $not.
			famRes, err := client.FindAndModify(ctx, ref, collections.FindAndModifyRequest{
				Filter: collections.DocumentFilter{
					Not: &collections.DocumentFilter{
						Predicates: []collections.FieldPredicate{{Field: "dept", Op: collections.FilterOpEq, Value: collections.FieldString("sales")}},
					},
					Predicates: []collections.FieldPredicate{{Field: "score", Op: collections.FilterOpMod, ModDivisor: 5, ModRemainder: 0}},
				},
				Sort: &collections.FindAndModifySort{Field: "score", Descending: true},
				Mutation: &collections.DocumentMutation{
					Ops: []collections.FieldMutation{{Op: collections.FieldOpSet, Path: "winner", Value: collections.FieldBool(true)}},
				},
				ReturnNew: true,
			})
			if err != nil {
				t.Fatalf("FindAndModify: %v", err)
			}
			if !famRes.Found {
				t.Fatalf("FindAndModify Found=false, want true")
			}

			// DeleteByFilter over TCP with $nor.
			deleted, err := client.DeleteByFilter(ctx, ref, collections.DocumentFilter{
				Nor: []collections.DocumentFilter{
					{Predicates: []collections.FieldPredicate{{Field: "dept", Op: collections.FilterOpEq, Value: collections.FieldString("eng")}}},
					{Predicates: []collections.FieldPredicate{{Field: "dept", Op: collections.FilterOpEq, Value: collections.FieldString("ops")}}},
				},
			}, collections.DeleteByFilterOptions{Multi: true})
			if err != nil {
				t.Fatalf("DeleteByFilter: %v", err)
			}
			if deleted != 1 {
				t.Fatalf("DeleteByFilter = %d, want 1", deleted)
			}
		})
	}
}

func TestNativeWireTier2DocumentFilterV1BackwardCompat(t *testing.T) {
	v1Filter := collections.DocumentFilter{
		MaxScanDocuments: 500,
		Predicates: []collections.FieldPredicate{
			{Field: "dept", Op: collections.FilterOpEq, Value: collections.FieldString("eng")},
			{Field: "age", Op: collections.FilterOpIn, Values: []collections.FieldValue{collections.FieldInt64(25), collections.FieldInt64(30)}},
		},
	}

	// Build exact legacy v1 wire bytes independently.
	var want []byte
	want = appendVarintU64(want, 500)
	want = appendVarintU64(want, 2)
	want = appendLenString(want, "dept")
	want = append(want, byte(collections.FilterOpEq))
	want = appendFieldValue(want, collections.FieldString("eng"))
	want = appendVarintU64(want, 0)
	want = appendLenString(want, "age")
	want = append(want, byte(collections.FilterOpIn))
	want = appendFieldValue(want, collections.FieldValue{})
	want = appendVarintU64(want, 2)
	want = appendFieldValue(want, collections.FieldInt64(25))
	want = appendFieldValue(want, collections.FieldInt64(30))

	got := appendDocumentFilter(nil, v1Filter)
	if !bytes.Equal(got, want) {
		t.Fatalf("v1 DocumentFilter wire bytes changed:\ngot  %x\nwant %x", got, want)
	}
	r := tier1Reader{b: want}
	decoded, err := r.readDocumentFilter()
	if err != nil {
		t.Fatalf("readDocumentFilter(v1): %v", err)
	}
	if r.off != len(want) {
		t.Fatalf("readDocumentFilter did not consume all bytes: off=%d len=%d", r.off, len(want))
	}
	if decoded.MaxScanDocuments != 500 || len(decoded.Predicates) != 2 || decoded.Predicates[0].Field != "dept" || len(decoded.Predicates[1].Values) != 2 {
		t.Fatalf("decoded v1 filter mismatch: %+v", decoded)
	}
}

func TestNativeWireTier2DocumentFilterMalformedWireFailClosed(t *testing.T) {
	// 1. Unknown logical flag bit.
	var badFlags []byte
	badFlags = appendVarintU64(badFlags, 0)
	badFlags = appendVarintU64(badFlags, documentFilterWireLogicalFlag)
	badFlags = append(badFlags, 0x80)
	if _, err := (&tier1Reader{b: badFlags}).readDocumentFilter(); err == nil {
		t.Fatalf("expected error for unknown logical flags")
	}

	// 2. Excessive predicate count.
	var tooManyPreds []byte
	tooManyPreds = appendVarintU64(tooManyPreds, 0)
	tooManyPreds = appendVarintU64(tooManyPreds, documentFilterWireMaxPredicates+1)
	if _, err := (&tier1Reader{b: tooManyPreds}).readDocumentFilter(); err == nil {
		t.Fatalf("expected error for excessive predicate count")
	}

	// 3. Excessive $or branch count.
	var tooManyOr []byte
	tooManyOr = appendVarintU64(tooManyOr, 0)
	tooManyOr = appendVarintU64(tooManyOr, documentFilterWireLogicalFlag)
	tooManyOr = append(tooManyOr, documentFilterLogicalFlagOr)
	tooManyOr = appendVarintU64(tooManyOr, documentFilterWireMaxBranches+1)
	if _, err := (&tier1Reader{b: tooManyOr}).readDocumentFilter(); err == nil {
		t.Fatalf("expected error for excessive $or branches")
	}

	// 4. Excessive nesting depth (> 16).
	deep := collections.DocumentFilter{Predicates: []collections.FieldPredicate{{Field: "a", Op: collections.FilterOpEq, Value: collections.FieldInt64(1)}}}
	for i := 0; i <= documentFilterWireMaxDepth; i++ {
		next := deep
		deep = collections.DocumentFilter{Not: &next}
	}
	deepBytes := appendDocumentFilter(nil, deep)
	if _, err := (&tier1Reader{b: deepBytes}).readDocumentFilter(); err == nil {
		t.Fatalf("expected error for excessive nesting depth")
	}

	// 5. Excessive regex pattern length (> 4096).
	longRegex := collections.DocumentFilter{
		Predicates: []collections.FieldPredicate{
			{Field: "name", Op: collections.FilterOpRegex, Value: collections.FieldString(strings.Repeat("a", documentFilterWireMaxRegexLen+1))},
		},
	}
	longRegexBytes := appendDocumentFilter(nil, longRegex)
	if _, err := (&tier1Reader{b: longRegexBytes}).readDocumentFilter(); err == nil {
		t.Fatalf("expected error for excessive regex pattern length")
	}

	// 6. Truncated $mod payload.
	modBytes := appendDocumentFilter(nil, collections.DocumentFilter{
		Predicates: []collections.FieldPredicate{
			{Field: "x", Op: collections.FilterOpMod, ModDivisor: 5, ModRemainder: 2},
		},
	})
	if _, err := (&tier1Reader{b: modBytes[:len(modBytes)-1]}).readDocumentFilter(); err == nil {
		t.Fatalf("expected error for truncated $mod payload")
	}
}

func TestNativeWireOpenScanFilterIndexedAnchoredRegexAndOrUnion(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	for _, format := range []collections.DocumentFormat{
		collections.DocumentFormatBSON,
		collections.DocumentFormatJSON,
		collections.DocumentFormatTemplateV1,
	} {
		t.Run(string(format), func(t *testing.T) {
			// Tight MaxScanDocuments=15 over a 500-doc collection proves index
			// pushdown activates end-to-end over wire for both anchored $regex
			// and $or union-index filters.
			client, _, _ := serveCollectionPipeWithOptions(t, ServerOptions{
				MaxScanDocuments: 15,
			})
			if err := client.Hello(ctx); err != nil {
				t.Fatalf("Hello: %v", err)
			}
			if _, err := client.CreateCollection(ctx, collections.CollectionMeta{
				Name:    "users",
				Options: collections.CollectionOptions{DocumentFormat: format},
				Indexes: []collections.IndexDefinition{
					{Name: "idx_label", Field: "label", ValueType: collections.IndexValueString},
					{Name: "idx_age", Field: "age", ValueType: collections.IndexValueBSONOrderedV2},
				},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}

			const total = 500
			ids := make([][]byte, 0, total)
			docs := make([][]byte, 0, total)
			for i := 0; i < total; i++ {
				id := fmt.Sprintf("u%04d", i)
				label := fmt.Sprintf("Item-%04d", i)
				if i == 17 || i == 250 || i == 495 {
					label = fmt.Sprintf("Alpha-%04d", i)
				}
				age := 20 + (i % 100)
				status := "active"
				if i%2 == 1 {
					status = "archived"
				}
				raw := fmt.Sprintf(`{"_id":%q,"label":%q,"age":%d,"status":%q}`, id, label, age, status)
				ids = append(ids, []byte(id))
				docs = append(docs, encodeWireTestDoc(t, format, raw))
			}
			if _, err := client.InsertBatch(ctx, "users", format, ids, docs, AckVisible); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			collectIDs := func(filter collections.DocumentFilter) []string {
				t.Helper()
				page, err := client.OpenScanFilter(ctx, "users", filter, 0, CursorLimits{MaxItems: 32})
				if err != nil {
					t.Fatalf("OpenScanFilter: %v", err)
				}
				if page.Cursor.HasMore || page.Truncated {
					t.Fatalf("expected single untruncated page, got HasMore=%t Truncated=%t", page.Cursor.HasMore, page.Truncated)
				}
				out := make([]string, len(page.IDs))
				for i, id := range page.IDs {
					out[i] = string(id)
				}
				sort.Strings(out)
				return out
			}

			// 1. Anchored $regex prefix pushdown over wire.
			regexIDs := collectIDs(collections.DocumentFilter{
				Predicates: []collections.FieldPredicate{
					{Field: "label", Op: collections.FilterOpRegex, Value: collections.FieldString("^Alpha-.*")},
				},
			})
			wantRegex := []string{"u0017", "u0250", "u0495"}
			if strings.Join(regexIDs, ",") != strings.Join(wantRegex, ",") {
				t.Fatalf("anchored regex got %v, want %v", regexIDs, wantRegex)
			}

			// 2. $or union-index pushdown with $nor + overlapping cross-index dedup over wire.
			orIDs := collectIDs(collections.DocumentFilter{
				Or: []collections.DocumentFilter{
					{Predicates: []collections.FieldPredicate{{Field: "age", Op: collections.FilterOpEq, Value: collections.FieldInt64(70)}}},
					{Predicates: []collections.FieldPredicate{{Field: "label", Op: collections.FilterOpRegex, Value: collections.FieldString("^Alpha-.*")}}},
				},
				Nor: []collections.DocumentFilter{
					{Predicates: []collections.FieldPredicate{{Field: "status", Op: collections.FilterOpEq, Value: collections.FieldString("archived")}}},
				},
			})
			// age==70 (all even -> active): u0050, u0150, u0250, u0350, u0450
			// Alpha-*: u0017 (odd/archived), u0250 (even/active, overlap), u0495 (odd/archived)
			wantOr := []string{"u0050", "u0150", "u0250", "u0350", "u0450"}
			if strings.Join(orIDs, ",") != strings.Join(wantOr, ",") {
				t.Fatalf("$or union got %v, want %v", orIDs, wantOr)
			}
		})
	}
}

func TestNativeWireRenameCollection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	client, server, _, _ := serveCollectionPipeWithServer(t)
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}

	// Create source, target, and unrelated collections.
	for _, meta := range []collections.CollectionMeta{
		{
			Name:    "app.src",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			Indexes: []collections.IndexDefinition{{Name: "dept_1", Field: "dept", ValueType: collections.IndexValueString}},
		},
		{
			Name:    "app.dst",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		},
		{
			Name:    "app.other",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		},
	} {
		if _, err := client.CreateCollection(ctx, meta); err != nil {
			t.Fatalf("CreateCollection(%s): %v", meta.Name, err)
		}
	}

	if _, err := client.InsertBatch(ctx, "app.src", collections.DocumentFormatJSON,
		[][]byte{[]byte("s1"), []byte("s2"), []byte("s3")},
		[][]byte{[]byte(`{"dept":"eng","n":1}`), []byte(`{"dept":"sales","n":2}`), []byte(`{"dept":"eng","n":3}`)},
		AckVisible,
	); err != nil {
		t.Fatalf("InsertBatch src: %v", err)
	}
	if _, err := client.InsertBatch(ctx, "app.dst", collections.DocumentFormatJSON,
		[][]byte{[]byte("d1"), []byte("d2")},
		[][]byte{[]byte(`{"old":1}`), []byte(`{"old":2}`)},
		AckVisible,
	); err != nil {
		t.Fatalf("InsertBatch dst: %v", err)
	}
	if _, err := client.InsertBatch(ctx, "app.other", collections.DocumentFormatJSON,
		[][]byte{[]byte("o1"), []byte("o2"), []byte("o3")},
		[][]byte{[]byte(`{"k":1}`), []byte(`{"k":2}`), []byte(`{"k":3}`)},
		AckVisible,
	); err != nil {
		t.Fatalf("InsertBatch other: %v", err)
	}

	// Error cases: missing source, same name, and dropTarget=false conflict.
	if err := client.RenameCollection(ctx, "app.missing", "app.new", false); err == nil {
		t.Fatalf("expected error for missing source")
	} else if !isRemoteError(err, iwire.ErrCollectionNotFound) {
		t.Fatalf("missing source err=%v, want remote ErrCollectionNotFound", err)
	}
	if err := client.RenameCollection(ctx, "app.src", "app.src", false); err == nil {
		t.Fatalf("expected error for from == to")
	}
	if err := client.RenameCollection(ctx, "app.src", "app.dst", false); err == nil {
		t.Fatalf("expected error for dropTarget=false when target exists")
	}

	// Open handles on src and dst, plus cursors on src, dst, and unrelated app.other.
	srcHandle, err := client.OpenCollection(ctx, "app.src")
	if err != nil {
		t.Fatalf("OpenCollection src: %v", err)
	}
	dstHandle, err := client.OpenCollection(ctx, "app.dst")
	if err != nil {
		t.Fatalf("OpenCollection dst: %v", err)
	}
	srcScan, err := client.OpenScan(ctx, "app.src", CursorLimits{MaxItems: 1})
	if err != nil || !srcScan.Cursor.HasMore {
		t.Fatalf("OpenScan src: page=%+v err=%v", srcScan, err)
	}
	dstScan, err := client.OpenScan(ctx, "app.dst", CursorLimits{MaxItems: 1})
	if err != nil || !dstScan.Cursor.HasMore {
		t.Fatalf("OpenScan dst: page=%+v err=%v", dstScan, err)
	}
	otherScan, err := client.OpenScan(ctx, "app.other", CursorLimits{MaxItems: 1})
	if err != nil || !otherScan.Cursor.HasMore {
		t.Fatalf("OpenScan other: page=%+v err=%v", otherScan, err)
	}

	beforeVer := server.catalogVersion.Load()
	if err := client.RenameCollection(ctx, "app.src", "app.dst", true); err != nil {
		t.Fatalf("RenameCollection(dropTarget=true): %v", err)
	}
	if afterVer := server.catalogVersion.Load(); afterVer <= beforeVer {
		t.Fatalf("catalogVersion did not advance: before=%d after=%d", beforeVer, afterVer)
	}

	// Stale cursors on src and dst must be invalidated.
	if _, err := client.CursorNext(ctx, srcScan.Cursor.CursorID, CursorLimits{MaxItems: 2}); err == nil {
		t.Fatalf("expected src cursor to be invalidated after rename")
	}
	if _, err := client.CursorNext(ctx, dstScan.Cursor.CursorID, CursorLimits{MaxItems: 2}); err == nil {
		t.Fatalf("expected dst cursor to be invalidated after rename")
	}

	// Unrelated cursor on app.other must remain valid.
	otherNext, err := client.CursorNext(ctx, otherScan.Cursor.CursorID, CursorLimits{MaxItems: 10})
	if err != nil {
		t.Fatalf("unrelated cursor should survive rename, got err=%v", err)
	}
	if len(otherNext.IDs) != 2 {
		t.Fatalf("unrelated cursor remaining items=%d, want 2", len(otherNext.IDs))
	}

	// Stale handles on src and dst must fail closed.
	if _, _, err := client.GetManyHandle(ctx, srcHandle, [][]byte{[]byte("s1")}); err == nil {
		t.Fatalf("expected stale src handle to fail after rename")
	}
	if _, _, err := client.GetManyHandle(ctx, dstHandle, [][]byte{[]byte("s1")}); err == nil {
		t.Fatalf("expected stale dst handle to fail after rename")
	}

	// Renamed collection app.dst must serve src's documents and secondary index,
	// and must not contain dst's old documents.
	_, present, err := client.GetMany(ctx, "app.dst", [][]byte{[]byte("s1"), []byte("d1")})
	if err != nil {
		t.Fatalf("GetMany app.dst: %v", err)
	}
	if len(present) != 2 || !present[0] || present[1] {
		t.Fatalf("GetMany app.dst present=%v, want [true false]", present)
	}
	idxIDs, _, err := client.IndexLookup(ctx, "app.dst", "dept_1", "eng", CursorLimits{MaxItems: 10})
	if err != nil {
		t.Fatalf("IndexLookup app.dst dept_1=eng: %v", err)
	}
	if len(idxIDs) != 2 {
		t.Fatalf("IndexLookup app.dst got %d ids, want 2", len(idxIDs))
	}
}

func TestNativeWireFindAndModifyDirectDocumentID(t *testing.T) {
	formats := []collections.DocumentFormat{
		collections.DocumentFormatBSON,
		collections.DocumentFormatJSON,
		collections.DocumentFormatTemplateV1,
	}
	for _, format := range formats {
		t.Run(string(format), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			client, _, _ := serveCollectionPipe(t)
			if err := client.Hello(ctx); err != nil {
				t.Fatalf("Hello: %v", err)
			}
			meta := collections.CollectionMeta{
				Name:    "app.fam_id",
				Options: collections.CollectionOptions{DocumentFormat: format},
			}
			if _, err := client.CreateCollection(ctx, meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			handle, err := client.OpenCollection(ctx, "app.fam_id")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			ref := CollectionHandleRef(handle)

			ids := make([][]byte, 16)
			docs := make([][]byte, 16)
			for i := 0; i < 16; i++ {
				id := fmt.Sprintf("u%02d", i)
				ids[i] = []byte(id)
				docs[i] = encodeWireTestDoc(t, format, fmt.Sprintf(`{"_id":%q,"tier1_seq":%d}`, id, i))
			}
			if _, err := client.InsertBatch(ctx, "app.fam_id", format, ids, docs, AckVisible); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			mut := collections.DocumentMutation{
				Ops: []collections.FieldMutation{{Op: collections.FieldOpInc, Path: "tier1_seq", Value: collections.FieldInt64(1)}},
			}
			res, err := client.FindAndModify(ctx, ref, collections.FindAndModifyRequest{
				DocumentID:       []byte("u11"),
				Mutation:         &mut,
				ReturnNew:        true,
				MaxScanDocuments: 1,
			})
			if err != nil || !res.Found {
				t.Fatalf("FindAndModify(DocumentID=u11) = (%+v, %v), want Found=true", res, err)
			}
			m := decodeWireTestDocMap(t, format, res.Document)
			if m["_id"] != "u11" {
				t.Fatalf("got _id=%v want u11", m["_id"])
			}
			if got, ok := m["tier1_seq"].(float64); !ok || int64(got) != 12 {
				t.Fatalf("got tier1_seq=%v (%T) want 12", m["tier1_seq"], m["tier1_seq"])
			}
		})
	}
}
