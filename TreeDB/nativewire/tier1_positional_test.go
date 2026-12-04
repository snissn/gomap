package nativewire

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func startPositionalTCPServerAndClient(t *testing.T) (*Client, *collections.CollectionManager) {
	t.Helper()
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := collections.NewCollectionManager(db)
	server := NewServer(ServerOptions{
		Collections: mgr,
		Backend:     db,
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = db.Close()
		t.Fatalf("net.Listen: %v", err)
	}
	serveCtx, serveCancel := context.WithCancel(context.Background())
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = server.Serve(serveCtx, ln)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := DialContext(ctx, "tcp", ln.Addr().String())
	if err != nil {
		serveCancel()
		_ = ln.Close()
		<-serveDone
		_ = server.Close()
		_ = db.Close()
		t.Fatalf("DialContext: %v", err)
	}
	if err := client.Hello(ctx); err != nil {
		_ = client.Close()
		serveCancel()
		_ = ln.Close()
		<-serveDone
		_ = server.Close()
		_ = db.Close()
		t.Fatalf("Hello: %v", err)
	}

	t.Cleanup(func() {
		_ = client.Close()
		serveCancel()
		_ = ln.Close()
		<-serveDone
		_ = server.Close()
		_ = db.Close()
	})
	return client, mgr
}

func asInt64WireTest(t *testing.T, v any) int64 {
	t.Helper()
	switch x := v.(type) {
	case float64:
		return int64(x)
	case int64:
		return x
	case int32:
		return int64(x)
	case int:
		return int64(x)
	default:
		t.Fatalf("expected numeric value, got %T (%v)", v, v)
		return 0
	}
}

func TestNativeWireTier1PositionalTCPAllFormats(t *testing.T) {
	formats := []collections.DocumentFormat{
		collections.DocumentFormatBSON,
		collections.DocumentFormatJSON,
		collections.DocumentFormatTemplateV1,
	}

	for _, format := range formats {
		t.Run(string(format), func(t *testing.T) {
			client, mgr := startPositionalTCPServerAndClient(t)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			colName := "app.pos_" + string(format)
			meta := collections.CollectionMeta{
				Name:    colName,
				Options: collections.CollectionOptions{DocumentFormat: format},
				Indexes: []collections.IndexDefinition{
					{Name: "tags_1", Field: "tags", ValueType: collections.IndexValueString, MultiKey: true},
					{Name: "items_sku_1", Field: "items.sku", ValueType: collections.IndexValueString, MultiKey: true},
				},
			}
			if _, err := client.CreateCollection(ctx, meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			ref := CollectionNameRef(colName)

			doc := encodeWireTestDoc(t, format, `{"_id":"c1","tags":["old","keep"],"scores":[10,20,30],"items":[{"sku":"sku-a","qty":1,"note":"first"},{"sku":"sku-a","qty":4,"note":"second"},{"sku":"sku-b","qty":2,"note":"third"}]}`)
			if _, err := client.InsertBatch(ctx, colName, format, [][]byte{[]byte("c1")}, [][]byte{doc}, AckVisible); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			col, err := mgr.OpenCollection(colName)
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			assertIndexHits := func(indexName, val string, want int) {
				t.Helper()
				ids, _, err := col.FindByIndexRange(indexName, collections.IndexRangeOptions{
					Lower: collections.IndexRangeBound{Value: val, Inclusive: true},
					Upper: collections.IndexRangeBound{Value: val, Inclusive: true},
				})
				if err != nil {
					t.Fatalf("FindByIndexRange(%s=%q): %v", indexName, val, err)
				}
				if len(ids) != want {
					t.Fatalf("index %s=%q: got %d hits, want %d", indexName, val, len(ids), want)
				}
			}

			assertIndexHits("tags_1", "old", 1)
			if format == collections.DocumentFormatBSON {
				assertIndexHits("items_sku_1", "sku-a", 1)
			}

			// 1. UpdateDocuments (MutateByFilter) over TCP: scalar array positional '$' $set + index maintenance.
			res, err := client.MutateByFilter(ctx, ref,
				collections.DocumentFilter{Predicates: []collections.FieldPredicate{
					{Field: "_id", Op: collections.FilterOpEq, Value: collections.FieldString("c1")},
					{Field: "tags", Op: collections.FilterOpEq, Value: collections.FieldString("old")},
				}},
				collections.DocumentMutation{Ops: []collections.FieldMutation{
					{Op: collections.FieldOpSet, Path: "tags.$", Value: collections.FieldString("new")},
				}},
				collections.MutateByFilterOptions{},
			)
			if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
				t.Fatalf("MutateByFilter tags.$: res=%+v err=%v", res, err)
			}
			assertIndexHits("tags_1", "old", 0)
			assertIndexHits("tags_1", "new", 1)

			// 2. UpdateDocuments (MutateByFilter) over TCP: $elemMatch + positional '$' ($set, $inc, $unset) + index update.
			res, err = client.MutateByFilter(ctx, ref,
				collections.DocumentFilter{Predicates: []collections.FieldPredicate{
					{
						Field: "items",
						Op:    collections.FilterOpElemMatch,
						ElemMatch: &collections.DocumentFilter{Predicates: []collections.FieldPredicate{
							{Field: "sku", Op: collections.FilterOpEq, Value: collections.FieldString("sku-a")},
							{Field: "qty", Op: collections.FilterOpGte, Value: collections.FieldInt64(3)},
						}},
					},
				}},
				collections.DocumentMutation{Ops: []collections.FieldMutation{
					{Op: collections.FieldOpSet, Path: "items.$.sku", Value: collections.FieldString("sku-updated")},
					{Op: collections.FieldOpInc, Path: "items.$.qty", Value: collections.FieldInt64(6)},
					{Op: collections.FieldOpUnset, Path: "items.$.note"},
				}},
				collections.MutateByFilterOptions{},
			)
			if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
				t.Fatalf("MutateByFilter items.$: res=%+v err=%v", res, err)
			}
			// sku-a still exists on items[0], sku-updated added on items[1].
			if format == collections.DocumentFormatBSON {
				assertIndexHits("items_sku_1", "sku-a", 1)
				assertIndexHits("items_sku_1", "sku-updated", 1)
			}

			// 3. UpdateDocuments (MutateDocument by ID) over TCP: positional '$[]' across scalar + object arrays.
			res, err = client.MutateDocument(ctx, ref, []byte("c1"),
				collections.DocumentMutation{Ops: []collections.FieldMutation{
					{Op: collections.FieldOpInc, Path: "scores.$[]", Value: collections.FieldInt64(5)},
					{Op: collections.FieldOpInc, Path: "items.$[].qty", Value: collections.FieldInt64(1)},
				}},
				collections.MutateOptions{},
			)
			if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
				t.Fatalf("MutateDocument $[]: res=%+v err=%v", res, err)
			}

			// 4. FindOneAndUpdate (FindAndModify) over TCP: $elemMatch + positional '$' with ReturnNew=true.
			famRes, err := client.FindAndModify(ctx, ref, collections.FindAndModifyRequest{
				Filter: collections.DocumentFilter{Predicates: []collections.FieldPredicate{
					{
						Field: "items",
						Op:    collections.FilterOpElemMatch,
						ElemMatch: &collections.DocumentFilter{Predicates: []collections.FieldPredicate{
							{Field: "sku", Op: collections.FilterOpEq, Value: collections.FieldString("sku-b")},
						}},
					},
				}},
				Mutation: &collections.DocumentMutation{Ops: []collections.FieldMutation{
					{Op: collections.FieldOpSet, Path: "items.$.sku", Value: collections.FieldString("sku-b-new")},
					{Op: collections.FieldOpInc, Path: "items.$.qty", Value: collections.FieldInt64(10)},
				}},
				ReturnNew: true,
			})
			if err != nil || !famRes.Found {
				t.Fatalf("FindAndModify items.$: res=%+v err=%v", famRes, err)
			}
			if format == collections.DocumentFormatBSON {
				assertIndexHits("items_sku_1", "sku-b", 0)
				assertIndexHits("items_sku_1", "sku-b-new", 1)
			}

			got := decodeWireTestDocMap(t, format, famRes.Document)
			scores := got["scores"].([]any)
			if len(scores) != 3 || asInt64WireTest(t, scores[0]) != 15 || asInt64WireTest(t, scores[1]) != 25 || asInt64WireTest(t, scores[2]) != 35 {
				t.Fatalf("unexpected scores after TCP positional updates: %#v", scores)
			}
			items := got["items"].([]any)
			it0 := items[0].(map[string]any)
			it1 := items[1].(map[string]any)
			it2 := items[2].(map[string]any)
			if it0["sku"] != "sku-a" || asInt64WireTest(t, it0["qty"]) != 2 || it0["note"] != "first" {
				t.Fatalf("unexpected items[0]: %#v", it0)
			}
			if it1["sku"] != "sku-updated" || asInt64WireTest(t, it1["qty"]) != 11 {
				t.Fatalf("unexpected items[1]: %#v", it1)
			}
			if _, hasNote := it1["note"]; hasNote {
				t.Fatalf("expected items[1].note unset, got %#v", it1)
			}
			if it2["sku"] != "sku-b-new" || asInt64WireTest(t, it2["qty"]) != 13 {
				t.Fatalf("unexpected items[2]: %#v", it2)
			}

			// 5. FindOneAndUpdate (FindAndModify) over TCP: positional '$[]' with ReturnNew=true.
			famAll, err := client.FindAndModify(ctx, ref, collections.FindAndModifyRequest{
				Filter: collections.DocumentFilter{Predicates: []collections.FieldPredicate{
					{Field: "_id", Op: collections.FilterOpEq, Value: collections.FieldString("c1")},
				}},
				Mutation: &collections.DocumentMutation{Ops: []collections.FieldMutation{
					{Op: collections.FieldOpSet, Path: "tags.$[]", Value: collections.FieldString("final")},
				}},
				ReturnNew: true,
			})
			if err != nil || !famAll.Found {
				t.Fatalf("FindAndModify tags.$[]: res=%+v err=%v", famAll, err)
			}
			assertIndexHits("tags_1", "new", 0)
			assertIndexHits("tags_1", "keep", 0)
			assertIndexHits("tags_1", "final", 1)

			// 6. Error propagation over TCP: positional '$' without matching array predicate.
			_, err = client.MutateByFilter(ctx, ref,
				collections.DocumentFilter{Predicates: []collections.FieldPredicate{
					{Field: "_id", Op: collections.FilterOpEq, Value: collections.FieldString("c1")},
				}},
				collections.DocumentMutation{Ops: []collections.FieldMutation{
					{Op: collections.FieldOpSet, Path: "tags.$", Value: collections.FieldString("bad")},
				}},
				collections.MutateByFilterOptions{},
			)
			if err == nil {
				t.Fatalf("expected error over TCP for positional '$' without matching array predicate, got nil")
			}
		})
	}
}
