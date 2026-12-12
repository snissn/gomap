package nativewire

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestInProcessClientInsertBatchDoesNotAliasRequestBuffer(t *testing.T) {
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend db: %v", err)
	}
	defer func() { _ = db.Close() }()

	mgr := collections.NewCollectionManager(db)
	srv := NewServer(ServerOptions{Collections: mgr, Backend: db})
	defer func() { _ = srv.Close() }()

	ctx := context.Background()
	client, cleanup, err := NewInProcessClient(ctx, srv)
	if err != nil {
		t.Fatalf("new in-process client: %v", err)
	}
	defer func() { _ = cleanup() }()

	if _, err := client.CreateCollection(ctx, collections.CollectionMeta{
		Name: "items",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		},
	}); err != nil {
		t.Fatalf("create collection: %v", err)
	}
	handle, err := client.OpenCollection(ctx, "items")
	if err != nil {
		t.Fatalf("open collection: %v", err)
	}

	const (
		batches   = 5
		batchSize = 256
	)
	expected := make(map[string][]byte, batches*batchSize)
	for b := 0; b < batches; b++ {
		ids := make([][]byte, batchSize)
		docs := make([][]byte, batchSize)
		for i := 0; i < batchSize; i++ {
			id := fmt.Sprintf("b%02d-k%04d", b, i)
			raw, err := bson.Marshal(bson.D{
				{Key: "_id", Value: id},
				{Key: "batch", Value: int32(b)},
				{Key: "seq", Value: int32(i)},
				{Key: "pad", Value: fmt.Sprintf("payload-batch-%02d-item-%04d-padding", b, i)},
			})
			if err != nil {
				t.Fatalf("marshal bson: %v", err)
			}
			ids[i] = []byte(id)
			docs[i] = raw
			expected[id] = append([]byte(nil), raw...)
		}
		if err := client.InsertBatchHandleNoResult(ctx, handle, collections.DocumentFormatBSON, ids, docs, AckVisible); err != nil {
			t.Fatalf("insert batch %d: %v", b, err)
		}
	}

	col, err := mgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("open collection: %v", err)
	}
	for id, want := range expected {
		got, err := col.Get([]byte(id))
		if err != nil {
			t.Fatalf("get %q: %v", id, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("key %q corrupted by reused in-process request buffer", id)
		}
	}
}
