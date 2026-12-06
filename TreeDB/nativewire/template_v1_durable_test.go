package nativewire_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/nativewire"
)

func buildNativeWireTemplateV1Doc(i, extraFields int) ([]byte, error) {
	var sb strings.Builder
	sb.Grow(1024)
	fmt.Fprintf(&sb, `{"_id":"doc-%08d","name":"user-%08d","email":"user-%08d@example.com","age":%d,"city":"city-%d","pad":"%s"`, i, i, i, 20+(i%60), i%100, strings.Repeat("x", 200))
	for f := 0; f < extraFields; f++ {
		fmt.Fprintf(&sb, `,"f%02d":"val-%02d-%08d"`, f, f, i)
	}
	sb.WriteByte('}')
	return collections.EncodeTemplateV1DocumentJSON([]byte(sb.String()))
}

func TestNativeWireTCPTemplateV1StandaloneCommandWALDurableConcurrentProducers(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir)
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.IndexOuterLeavesInValueLog = true
	opts.IndexInternalBaseDelta = false
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			if closeErr := db.Close(); closeErr != nil {
				t.Errorf("Close: %v", closeErr)
			}
		}
	}()

	backend, err := db.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "bench.docs",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatTemplateV1,
		},
		Indexes: []collections.IndexDefinition{
			{Name: "email_1", Field: "email", Unique: true},
			{Name: "age_1", Field: "age"},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	server := nativewire.NewServer(nativewire.ServerOptions{
		Collections: mgr,
		Backend:     backend,
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- server.Serve(ctx, ln)
	}()
	defer func() {
		_ = server.Close()
		_ = ln.Close()
		<-serveErrCh
	}()

	const (
		totalDocs   = 16000
		batchSize   = 1000
		producers   = 8
		extraFields = 32
	)
	prebuilt := make([][]byte, totalDocs)
	prebuiltIDs := make([][]byte, totalDocs)
	for i := 0; i < totalDocs; i++ {
		doc, err := buildNativeWireTemplateV1Doc(i, extraFields)
		if err != nil {
			t.Fatalf("buildNativeWireTemplateV1Doc(%d): %v", i, err)
		}
		prebuilt[i] = doc
		prebuiltIDs[i] = []byte(fmt.Sprintf("doc-%08d", i))
	}

	clients := make([]*nativewire.Client, producers)
	for p := 0; p < producers; p++ {
		c, err := nativewire.DialContext(ctx, "tcp", ln.Addr().String())
		if err != nil {
			t.Fatalf("DialContext(%d): %v", p, err)
		}
		clients[p] = c
	}
	defer func() {
		for _, c := range clients {
			if c != nil {
				_ = c.Close()
			}
		}
	}()

	var nextBatch atomic.Int64
	numBatches := totalDocs / batchSize
	errCh := make(chan error, producers)
	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(producer int) {
			defer wg.Done()
			for {
				b := int(nextBatch.Add(1) - 1)
				if b >= numBatches {
					return
				}
				start := b * batchSize
				end := start + batchSize
				if _, err := clients[producer].InsertBatch(ctx, "bench.docs", collections.DocumentFormatTemplateV1, prebuiltIDs[start:end], prebuilt[start:end], nativewire.AckVisible); err != nil {
					errCh <- fmt.Errorf("producer %d batch %d: %w", producer, b, err)
					return
				}
			}
		}(p)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("nativewire TCP template-v1 durable insert failed: %v", err)
	}

	// Verify sample read-back over nativewire TCP before checkpoint.
	// GetMany returns stored template-v1 bytes (TD1D prefix); verify non-empty
	// stored payload over TCP and full JSON materialization via the collection.
	col, err := mgr.OpenCollection("bench.docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	for _, i := range []int{0, totalDocs / 2, totalDocs - 1} {
		id := []byte(fmt.Sprintf("doc-%08d", i))
		docs, found, err := clients[0].GetMany(ctx, "bench.docs", [][]byte{id})
		if err != nil {
			t.Fatalf("GetMany(%q): %v", id, err)
		}
		if len(found) != 1 || !found[0] || len(docs) != 1 {
			t.Fatalf("GetMany(%q): not found (found=%v len=%d)", id, found, len(docs))
		}
		if !bytes.HasPrefix(docs[0], []byte("TD1D")) {
			t.Fatalf("GetMany(%q): expected TD1D stored payload, got %q", id, docs[0][:min(len(docs[0]), 8)])
		}
		materialized, err := col.StoredDocumentJSON(docs[0])
		if err != nil {
			t.Fatalf("StoredDocumentJSON(%q): %v", id, err)
		}
		var decoded map[string]any
		if err := json.Unmarshal(materialized, &decoded); err != nil {
			t.Fatalf("Unmarshal(%q): %v", id, err)
		}
		wantEmail := fmt.Sprintf("user-%08d@example.com", i)
		if decoded["email"] != wantEmail {
			t.Fatalf("doc %d email=%v want %q", i, decoded["email"], wantEmail)
		}
	}

	// Close clients/server, checkpoint, checked close, reopen, and verify read-back.
	for i, c := range clients {
		_ = c.Close()
		clients[i] = nil
	}
	if err := server.Close(); err != nil {
		t.Fatalf("server.Close: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	closed = true
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() {
		if closeErr := reopened.Close(); closeErr != nil {
			t.Errorf("reopened Close: %v", closeErr)
		}
	}()
	reopenedBackend, err := reopened.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("reopened NativeSemanticBackend: %v", err)
	}
	reopenedCol, err := collections.NewCollectionManager(reopenedBackend).OpenCollection("bench.docs")
	if err != nil {
		t.Fatalf("reopened OpenCollection: %v", err)
	}
	for _, i := range []int{0, totalDocs / 2, totalDocs - 1} {
		id := []byte(fmt.Sprintf("doc-%08d", i))
		raw, err := reopenedCol.Get(id)
		if err != nil {
			t.Fatalf("reopened Get(%q): %v", id, err)
		}
		doc, err := reopenedCol.StoredDocumentJSON(raw)
		if err != nil {
			t.Fatalf("reopened StoredDocumentJSON(%q): %v", id, err)
		}
		var decoded map[string]any
		if err := json.Unmarshal(doc, &decoded); err != nil {
			t.Fatalf("reopened Unmarshal(%q): %v", id, err)
		}
		wantEmail := fmt.Sprintf("user-%08d@example.com", i)
		if decoded["email"] != wantEmail {
			t.Fatalf("reopened doc %d email=%v want %q", i, decoded["email"], wantEmail)
		}
	}
}
