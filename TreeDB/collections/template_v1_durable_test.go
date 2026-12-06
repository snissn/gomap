package collections_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
)

func buildTemplateV1BenchmarkDoc(i, extraFields int) ([]byte, error) {
	var sb strings.Builder
	sb.Grow(1024)
	fmt.Fprintf(&sb, `{"_id":"doc-%08d","name":"user-%08d","email":"user-%08d@example.com","age":%d,"city":"city-%d","pad":"%s"`, i, i, i, 20+(i%60), i%100, strings.Repeat("x", 200))
	for f := 0; f < extraFields; f++ {
		fmt.Fprintf(&sb, `,"f%02d":"val-%02d-%08d"`, f, f, i)
	}
	sb.WriteByte('}')
	return collections.EncodeTemplateV1DocumentJSON([]byte(sb.String()))
}

func openStandaloneTemplateV1DurableDB(t *testing.T, dir string) *treedb.DB {
	t.Helper()
	opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir)
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.IndexOuterLeavesInValueLog = true
	opts.IndexInternalBaseDelta = false
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Open(%s): %v", dir, err)
	}
	return db
}

func verifyTemplateV1SampleDocs(t *testing.T, col *collections.Collection, totalDocs int) {
	t.Helper()
	for _, i := range []int{0, 1, totalDocs / 3, totalDocs / 2, totalDocs - 1} {
		id := []byte(fmt.Sprintf("doc-%08d", i))
		raw, err := col.Get(id)
		if err != nil {
			t.Fatalf("Get(%q): %v", id, err)
		}
		got, err := col.StoredDocumentJSON(raw)
		if err != nil {
			t.Fatalf("StoredDocumentJSON(%q): %v", id, err)
		}
		var decoded map[string]any
		if err := json.Unmarshal(got, &decoded); err != nil {
			t.Fatalf("Unmarshal(%q): %v (raw=%q)", id, err, got)
		}
		wantEmail := fmt.Sprintf("user-%08d@example.com", i)
		if decoded["email"] != wantEmail {
			t.Fatalf("doc %d email=%v want %q", i, decoded["email"], wantEmail)
		}
		ids, err := col.FindByIndex("email_1", wantEmail)
		if err != nil {
			t.Fatalf("FindByIndex(email_1, %q): %v", wantEmail, err)
		}
		if len(ids) != 1 || !bytes.Equal(ids[0], id) {
			t.Fatalf("FindByIndex(email_1, %q) = %q, want [%q]", wantEmail, ids, id)
		}
	}
}

func TestTemplateV1StandaloneCommandWALDurableConcurrentProducers(t *testing.T) {
	dir := t.TempDir()
	db := openStandaloneTemplateV1DurableDB(t, dir)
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
		Name: "docs",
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
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const (
		totalDocs   = 40000
		batchSize   = 2500
		producers   = 8
		extraFields = 32
	)
	prebuilt := make([][]byte, totalDocs)
	prebuiltIDs := make([][]byte, totalDocs)
	for i := 0; i < totalDocs; i++ {
		doc, err := buildTemplateV1BenchmarkDoc(i, extraFields)
		if err != nil {
			t.Fatalf("buildTemplateV1BenchmarkDoc(%d): %v", i, err)
		}
		prebuilt[i] = doc
		prebuiltIDs[i] = []byte(fmt.Sprintf("doc-%08d", i))
	}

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
				var err error
				for attempt := 0; attempt < 100; attempt++ {
					_, err = col.InsertBatch(prebuiltIDs[start:end], prebuilt[start:end])
					if err == nil || !errors.Is(err, collections.ErrMutationNotAccepted) {
						break
					}
					time.Sleep(10 * time.Millisecond)
				}
				if err != nil {
					errCh <- fmt.Errorf("producer %d batch %d: %w", producer, b, err)
					return
				}
			}
		}(p)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent template-v1 durable insert failed: %v", err)
	}

	// Verify command_wal_durable durability stats: durable_wal_lsn >= max_lsn.
	stats := db.Stats()
	durableLSN, err := strconv.ParseUint(stats["treedb.command_wal.durable_wal_lsn"], 10, 64)
	if err != nil {
		t.Fatalf("parse treedb.command_wal.durable_wal_lsn=%q: %v", stats["treedb.command_wal.durable_wal_lsn"], err)
	}
	maxLSN, err := strconv.ParseUint(stats["treedb.command_wal.max_lsn"], 10, 64)
	if err != nil {
		t.Fatalf("parse treedb.command_wal.max_lsn=%q: %v", stats["treedb.command_wal.max_lsn"], err)
	}
	if durableLSN == 0 || durableLSN < maxLSN {
		t.Fatalf("durability invariant violated: durable_wal_lsn=%d max_lsn=%d", durableLSN, maxLSN)
	}

	// Verify acknowledged read-back before checkpoint.
	verifyTemplateV1SampleDocs(t, col, totalDocs)

	// Checkpoint, checked close, fresh reopen, and post-reopen read-back.
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	closed = true
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened := openStandaloneTemplateV1DurableDB(t, dir)
	defer func() {
		if closeErr := reopened.Close(); closeErr != nil {
			t.Errorf("reopened Close: %v", closeErr)
		}
	}()
	reopenedBackend, err := reopened.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("reopened NativeSemanticBackend: %v", err)
	}
	reopenedMgr := collections.NewCollectionManager(reopenedBackend)
	reopenedCol, err := reopenedMgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("reopened OpenCollection: %v", err)
	}
	verifyTemplateV1SampleDocs(t, reopenedCol, totalDocs)
}
