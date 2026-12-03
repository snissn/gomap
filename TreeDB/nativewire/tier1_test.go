package nativewire

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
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
