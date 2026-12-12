package nativewire

import (
	"context"
	"fmt"
	"net"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestValidateBSONDocumentsFastPathAndErrors(t *testing.T) {
	valid1, err := bson.Marshal(bson.D{
		{Key: "_id", Value: "doc-1"},
		{Key: "age", Value: int64(42)},
		{Key: "active", Value: true},
		{Key: "tags", Value: bson.A{"a", "b"}},
		{Key: "profile", Value: bson.D{{Key: "rank", Value: int32(7)}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	validLegacy, err := bson.Marshal(bson.D{
		{Key: "_id", Value: "doc-2"},
		{Key: "re", Value: bson.Regex{Pattern: "^abc", Options: "i"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := validateBSONDocuments([][]byte{valid1, validLegacy}); err != nil {
		t.Fatalf("validateBSONDocuments(valid): %v", err)
	}

	malformed := append([]byte(nil), valid1...)
	malformed[len(malformed)-1] = 0x7f // corrupt trailing NUL terminator
	err = validateBSONDocuments([][]byte{valid1, malformed})
	if err == nil || !strings.Contains(err.Error(), "index 1") {
		t.Fatalf("validateBSONDocuments(malformed) err=%v want index 1 invalid BSON error", err)
	}

	// Parallel validation (>=512 docs) must report the lowest invalid index deterministically.
	big := make([][]byte, 600)
	for i := range big {
		big[i] = valid1
	}
	if err := validateBSONDocuments(big); err != nil {
		t.Fatalf("validateBSONDocuments(600 valid): %v", err)
	}
	big[550] = malformed
	if err := validateBSONDocuments(big); err == nil || !strings.Contains(err.Error(), "index 550") {
		t.Fatalf("validateBSONDocuments(right bad) err=%v want index 550", err)
	}
	big[12] = malformed
	if err := validateBSONDocuments(big); err == nil || !strings.Contains(err.Error(), "index 12") {
		t.Fatalf("validateBSONDocuments(both bad) err=%v want lowest index 12", err)
	}
}

func TestClientVectoredInsertBatchTCPRoundTrip(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mgr := collections.NewCollectionManager(db)
	srv := NewServer(ServerOptions{Collections: mgr, Backend: db})
	defer srv.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = srv.Serve(ctx, ln) }()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	cli := NewClient(conn)
	defer cli.Close()

	if err := cli.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	const col = "vec_users"
	if _, err := cli.CreateCollection(ctx, collections.CollectionMeta{
		Name:    col,
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	const n = 128 // >= 64 triggers vectored writev client path
	ids := make([][]byte, n)
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("vec-%04d", i)
		raw, err := bson.Marshal(bson.D{
			{Key: "_id", Value: id},
			{Key: "n", Value: int64(i)},
			{Key: "pad", Value: strings.Repeat("v", 256)},
		})
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = []byte(id)
		docs[i] = raw
	}
	gotIDs, err := cli.InsertBatch(ctx, col, collections.DocumentFormatBSON, ids, docs, AckVisible)
	if err != nil {
		t.Fatalf("vectored InsertBatch: %v", err)
	}
	if len(gotIDs) != n {
		t.Fatalf("gotIDs len=%d want %d", len(gotIDs), n)
	}

	// Also verify InsertBatchNoResult vectored path.
	ids2 := make([][]byte, n)
	docs2 := make([][]byte, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("vec2-%04d", i)
		raw, err := bson.Marshal(bson.D{
			{Key: "_id", Value: id},
			{Key: "n", Value: int64(i + n)},
			{Key: "pad", Value: strings.Repeat("w", 256)},
		})
		if err != nil {
			t.Fatal(err)
		}
		ids2[i] = []byte(id)
		docs2[i] = raw
	}
	if err := cli.InsertBatchNoResult(ctx, col, collections.DocumentFormatBSON, ids2, docs2, AckVisible); err != nil {
		t.Fatalf("vectored InsertBatchNoResult: %v", err)
	}
}
