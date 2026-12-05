package collections

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func mustEncodeTemplateV1JSON(t testing.TB, raw string) []byte {
	t.Helper()
	encoded, err := EncodeTemplateV1DocumentJSON([]byte(raw))
	if err != nil {
		t.Fatalf("EncodeTemplateV1DocumentJSON(%s): %v", raw, err)
	}
	return encoded
}

func TestTemplateV1DropCollectionZeroRootFastPathAndLifecycle(t *testing.T) {
	profiles := []struct {
		name           string
		commandWAL     bool
		durability     backenddb.DurabilityMode
		expectZeroRoot bool
	}{
		{
			name:           "no_wal_fast",
			commandWAL:     false,
			durability:     backenddb.DurabilityWALOffRelaxed,
			expectZeroRoot: true,
		},
		{
			name:           "command_wal_relaxed",
			commandWAL:     true,
			durability:     backenddb.DurabilityWALOnRelaxed,
			expectZeroRoot: false,
		},
		{
			name:           "command_wal_durable",
			commandWAL:     true,
			durability:     backenddb.DurabilityDurable,
			expectZeroRoot: false,
		},
	}

	for _, tc := range profiles {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			openOpts := backenddb.Options{
				Dir:        dir,
				CommandWAL: tc.commandWAL,
				Durability: tc.durability,
			}
			db, err := backenddb.Open(openOpts)
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			mgr := NewCollectionManager(db)

			meta := &CollectionMeta{
				Name: "app.template_drop_lifecycle",
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatTemplateV1,
				},
			}
			if _, err := mgr.CreateCollection(meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection(meta.Name)
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			// Batch 1: schema A.
			ids1 := [][]byte{[]byte("a1"), []byte("a2")}
			docs1 := [][]byte{
				mustEncodeTemplateV1JSON(t, `{"_id":"a1","v":"drop-1"}`),
				mustEncodeTemplateV1JSON(t, `{"_id":"a2","v":"drop-2"}`),
			}
			if err := col.NativewireInsertBatchNoResultIDs(ids1, docs1, false); err != nil {
				t.Fatalf("NativewireInsertBatchNoResultIDs batch1: %v", err)
			}

			// Batch 2: same schema A (must reuse buffered template ID 1).
			ids2 := [][]byte{[]byte("a3")}
			docs2 := [][]byte{
				mustEncodeTemplateV1JSON(t, `{"_id":"a3","v":"drop-3"}`),
			}
			if err := col.NativewireInsertBatchNoResultIDs(ids2, docs2, false); err != nil {
				t.Fatalf("NativewireInsertBatchNoResultIDs batch2: %v", err)
			}

			// Batch 3: new schema B (must allocate buffered template ID 2 without colliding).
			ids3 := [][]byte{[]byte("b1")}
			docs3 := [][]byte{
				mustEncodeTemplateV1JSON(t, `{"_id":"b1","v":"drop-4","extra":42}`),
			}
			if err := col.NativewireInsertBatchNoResultIDs(ids3, docs3, false); err != nil {
				t.Fatalf("NativewireInsertBatchNoResultIDs batch3: %v", err)
			}

			if tc.expectZeroRoot {
				snap := db.AcquireSnapshot()
				if snap == nil {
					t.Fatal("AcquireSnapshot returned nil")
				}
				catalog, err := loadCollectionCatalog(snap, meta.Name)
				_ = snap.Close()
				if err != nil {
					t.Fatalf("loadCollectionCatalog: %v", err)
				}
				if catalog == nil {
					t.Fatal("expected catalog for live collection")
				}
				if len(catalog.roots) != 0 {
					t.Fatalf("expected 0 persisted roots for no_wal_fast template-v1 before flush, got %v", catalog.roots)
				}
			}

			// Verify Get + StoredDocumentJSON resolves both schema A and schema B before flush.
			for _, check := range []struct {
				id       string
				wantV    string
				hasExtra bool
			}{
				{id: "a1", wantV: "drop-1"},
				{id: "a3", wantV: "drop-3"},
				{id: "b1", wantV: "drop-4", hasExtra: true},
			} {
				raw, err := col.Get([]byte(check.id))
				if err != nil {
					t.Fatalf("Get(%s) before drop: %v", check.id, err)
				}
				decoded, err := col.StoredDocumentJSON(raw)
				if err != nil {
					t.Fatalf("StoredDocumentJSON(%s) before drop: %v", check.id, err)
				}
				var obj map[string]any
				if err := json.Unmarshal(decoded, &obj); err != nil {
					t.Fatalf("json.Unmarshal(%s): %v", check.id, err)
				}
				if obj["v"] != check.wantV {
					t.Fatalf("doc %s v=%v want %q", check.id, obj["v"], check.wantV)
				}
				if check.hasExtra && obj["extra"] != float64(42) {
					t.Fatalf("doc %s extra=%v want 42", check.id, obj["extra"])
				}
			}

			// DropCollection (uses zero-root fast path under no_wal_fast).
			dropped, err := mgr.DropCollection(meta.Name)
			if err != nil || !dropped {
				t.Fatalf("DropCollection dropped=%v err=%v", dropped, err)
			}

			// Recreate the same collection name and insert fresh documents with a new schema C.
			if _, err := mgr.CreateCollection(meta); err != nil {
				t.Fatalf("recreate CreateCollection: %v", err)
			}
			recreated, err := mgr.OpenCollection(meta.Name)
			if err != nil {
				t.Fatalf("recreate OpenCollection: %v", err)
			}
			// Dropped docs must not be visible.
			if raw, err := recreated.Get([]byte("a1")); err != nil || len(raw) != 0 {
				t.Fatalf("recreated Get(a1) len=%d err=%v, want empty", len(raw), err)
			}

			recreatedIDs := [][]byte{[]byte("c1"), []byte("c2")}
			recreatedDocs := [][]byte{
				mustEncodeTemplateV1JSON(t, `{"_id":"c1","recreated":true,"n":100}`),
				mustEncodeTemplateV1JSON(t, `{"_id":"c2","recreated":true,"n":200}`),
			}
			if err := recreated.NativewireInsertBatchNoResultIDs(recreatedIDs, recreatedDocs, false); err != nil {
				t.Fatalf("recreated NativewireInsertBatchNoResultIDs: %v", err)
			}
			if err := recreated.Flush(); err != nil {
				t.Fatalf("recreated Flush: %v", err)
			}
			if err := mgr.Close(); err != nil {
				t.Fatalf("mgr.Close: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("db.Close: %v", err)
			}

			// Reopen DB and verify recreated documents and templates persisted cleanly.
			db2, err := backenddb.Open(openOpts)
			if err != nil {
				t.Fatalf("reopen db: %v", err)
			}
			defer func() { _ = db2.Close() }()
			mgr2 := NewCollectionManager(db2)
			defer func() { _ = mgr2.Close() }()

			reopened, err := mgr2.OpenCollection(meta.Name)
			if err != nil {
				t.Fatalf("reopened OpenCollection: %v", err)
			}
			if raw, err := reopened.Get([]byte("a1")); err != nil || len(raw) != 0 {
				t.Fatalf("reopened Get(a1) len=%d err=%v, want empty", len(raw), err)
			}
			for _, check := range []struct {
				id    string
				wantN float64
			}{
				{id: "c1", wantN: 100},
				{id: "c2", wantN: 200},
			} {
				raw, err := reopened.Get([]byte(check.id))
				if err != nil {
					t.Fatalf("reopened Get(%s): %v", check.id, err)
				}
				decoded, err := reopened.StoredDocumentJSON(raw)
				if err != nil {
					t.Fatalf("reopened StoredDocumentJSON(%s): %v", check.id, err)
				}
				var obj map[string]any
				if err := json.Unmarshal(decoded, &obj); err != nil {
					t.Fatalf("reopened json.Unmarshal(%s): %v", check.id, err)
				}
				if obj["recreated"] != true || obj["n"] != check.wantN {
					t.Fatalf("reopened doc %s = %v, want recreated=true n=%v", check.id, obj, check.wantN)
				}
			}
		})
	}
}

func TestTemplateV1NoWALFastDropCollectionConcurrentFlushAllRace(t *testing.T) {
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		CommandWAL: false,
		Durability: backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()

	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	meta := &CollectionMeta{
		Name: "app.template_v1_flushall_race",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if err := col.NativewireInsertBatchNoResultIDs(
		[][]byte{[]byte("k1")},
		[][]byte{mustEncodeTemplateV1JSON(t, `{"_id":"k1","v":"buffered-template"}`)},
		false,
	); err != nil {
		t.Fatalf("NativewireInsertBatchNoResultIDs: %v", err)
	}

	var triggered atomic.Bool
	flushDone := make(chan error, 1)
	restore := setTestCollectionCatalogLoadHookForTest(func(ctx collectionCatalogLoadFaultContext) error {
		if ctx.Collection == meta.Name && ctx.Stage == collectionCatalogLoadFaultMeta && triggered.CompareAndSwap(false, true) {
			started := make(chan struct{})
			go func() {
				close(started)
				flushDone <- mgr.FlushAll()
			}()
			<-started
			select {
			case err := <-flushDone:
				return fmt.Errorf("FlushAll completed before DropCollection released domain mutation lock (err=%v)", err)
			case <-time.After(25 * time.Millisecond):
			}
		}
		return nil
	})
	defer restore()

	dropped, err := mgr.DropCollection(meta.Name)
	if err != nil || !dropped {
		t.Fatalf("DropCollection dropped=%v err=%v", dropped, err)
	}
	if !triggered.Load() {
		t.Fatal("catalog load hook did not trigger during DropCollection")
	}
	select {
	case flushErr := <-flushDone:
		if flushErr != nil {
			t.Fatalf("concurrent FlushAll failed: %v", flushErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("concurrent FlushAll did not finish after DropCollection")
	}

	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("recreate CreateCollection: %v", err)
	}
	recreated, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("recreated OpenCollection: %v", err)
	}
	if doc, err := recreated.Get([]byte("k1")); err != nil || len(doc) != 0 {
		t.Fatalf("concurrent FlushAll resurrected dropped template-v1 document: doc=%q err=%v", doc, err)
	}
}

func TestTemplateV1NoWALFastReopenInsertNewSchemaFlushReopen(t *testing.T) {
	dir := t.TempDir()
	openOpts := backenddb.Options{
		Dir:        dir,
		CommandWAL: false,
		Durability: backenddb.DurabilityWALOffRelaxed,
	}
	meta := &CollectionMeta{
		Name: "app.template_v1_reopen_new_schema",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
		},
	}

	// Session 1: insert schema A, flush, close.
	db1, err := backenddb.Open(openOpts)
	if err != nil {
		t.Fatalf("open db1: %v", err)
	}
	mgr1 := NewCollectionManager(db1)
	if _, err := mgr1.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col1, err := mgr1.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection db1: %v", err)
	}
	if err := col1.NativewireInsertBatchNoResultIDs(
		[][]byte{[]byte("a1")},
		[][]byte{mustEncodeTemplateV1JSON(t, `{"_id":"a1","schema":"A","v":1}`)},
		false,
	); err != nil {
		t.Fatalf("insert schema A: %v", err)
	}
	if err := col1.Flush(); err != nil {
		t.Fatalf("flush schema A: %v", err)
	}
	if err := mgr1.Close(); err != nil {
		t.Fatalf("close mgr1: %v", err)
	}
	if err := db1.Close(); err != nil {
		t.Fatalf("close db1: %v", err)
	}

	// Session 2: reopen, open collection (installs cached catalog via noteWriteDomainCatalog),
	// insert new schema B, flush, close.
	db2, err := backenddb.Open(openOpts)
	if err != nil {
		t.Fatalf("open db2: %v", err)
	}
	mgr2 := NewCollectionManager(db2)
	col2, err := mgr2.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection db2: %v", err)
	}
	if err := col2.NativewireInsertBatchNoResultIDs(
		[][]byte{[]byte("b1")},
		[][]byte{mustEncodeTemplateV1JSON(t, `{"_id":"b1","schema":"B","extra":"ok","n":2}`)},
		false,
	); err != nil {
		t.Fatalf("insert schema B after reopen: %v", err)
	}
	if err := col2.Flush(); err != nil {
		t.Fatalf("flush schema B after reopen: %v", err)
	}
	if err := mgr2.Close(); err != nil {
		t.Fatalf("close mgr2: %v", err)
	}
	if err := db2.Close(); err != nil {
		t.Fatalf("close db2: %v", err)
	}

	// Session 3: reopen and verify both schema A and schema B documents decode cleanly.
	db3, err := backenddb.Open(openOpts)
	if err != nil {
		t.Fatalf("open db3: %v", err)
	}
	defer func() { _ = db3.Close() }()
	mgr3 := NewCollectionManager(db3)
	defer func() { _ = mgr3.Close() }()
	col3, err := mgr3.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection db3: %v", err)
	}
	for _, check := range []struct {
		id         string
		wantSchema string
	}{
		{id: "a1", wantSchema: "A"},
		{id: "b1", wantSchema: "B"},
	} {
		raw, err := col3.Get([]byte(check.id))
		if err != nil {
			t.Fatalf("Get(%s): %v", check.id, err)
		}
		decoded, err := col3.StoredDocumentJSON(raw)
		if err != nil {
			t.Fatalf("StoredDocumentJSON(%s): %v", check.id, err)
		}
		var obj map[string]any
		if err := json.Unmarshal(decoded, &obj); err != nil {
			t.Fatalf("json.Unmarshal(%s): %v", check.id, err)
		}
		if obj["schema"] != check.wantSchema {
			t.Fatalf("doc %s schema=%v want %q", check.id, obj["schema"], check.wantSchema)
		}
	}
}

func TestJSONNoWALFastDirectBufferedUpdatePlanAlignment(t *testing.T) {
	dir := t.TempDir()
	openOpts := backenddb.Options{
		Dir:        dir,
		CommandWAL: false,
		Durability: backenddb.DurabilityWALOffRelaxed,
	}
	db, err := backenddb.Open(openOpts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(db)

	meta := &CollectionMeta{
		Name: "app.json_direct_buffered_update",
		Options: CollectionOptions{
			DocumentFormat:        DocumentFormatJSON,
			BufferedIndexedWrites: true,
		},
		Indexes: []IndexDefinition{
			{Name: "age_1", Field: "age", ValueType: IndexValueInt64},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Unit-level guard verification for shouldUseDirectBufferedUpdatePlan.
	opts := collectionOptions{documentFormat: DocumentFormatJSON}
	changed := []preparedBatchUpdate{{documentID: []byte("d1"), document: []byte(`{"_id":"d1","age":30,"tag":1}`)}}
	if !col.shouldUseDirectBufferedUpdatePlan(*meta, opts, true, updateBatchModeNoSecondaryUniqueIndexChanges, updateBatchSecondaryIndexChangeSummary{any: false}, changed, false) {
		t.Fatal("expected shouldUseDirectBufferedUpdatePlan=true for !commandWALActive JSON when !secondaryIndexChanges.any")
	}
	if col.shouldUseDirectBufferedUpdatePlan(*meta, opts, true, updateBatchModeNoSecondaryUniqueIndexChanges, updateBatchSecondaryIndexChangeSummary{any: true}, changed, false) {
		t.Fatal("expected shouldUseDirectBufferedUpdatePlan=false for !commandWALActive JSON when secondaryIndexChanges.any")
	}

	// End-to-end verification: non-indexed update uses direct buffered primary overlay,
	// followed by an indexed-field update that keeps indexState & secondary index coherent across reopen.
	ids := [][]byte{[]byte("d1"), []byte("d2"), []byte("d3")}
	docs := [][]byte{
		[]byte(`{"_id":"d1","age":30,"tag":0}`),
		[]byte(`{"_id":"d2","age":30,"tag":0}`),
		[]byte(`{"_id":"d3","age":40,"tag":0}`),
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	ctx := context.Background()
	res, err := col.MutateByFilter(ctx, DocumentFilter{
		Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(30)}},
	}, DocumentMutation{
		Ops: []FieldMutation{{Op: FieldOpSet, Path: "tag", Value: FieldInt64(7)}},
	}, MutateByFilterOptions{Multi: true})
	if err != nil {
		t.Fatalf("MutateByFilter non-indexed: %v", err)
	}
	if res.MatchedCount != 2 || res.ModifiedCount != 2 {
		t.Fatalf("MutateByFilter non-indexed matched=%d modified=%d want 2/2", res.MatchedCount, res.ModifiedCount)
	}
	// Verify the primary-only direct buffered path staged into primaryOverlay in memory.
	col.writeDomain.mu.RLock()
	stagedOverlay := hasBufferedPrimaryOverlay(col.writeDomain)
	col.writeDomain.mu.RUnlock()
	if !stagedOverlay {
		t.Fatal("expected non-indexed JSON MutateByFilter in no_wal_fast to stage into primaryOverlay")
	}

	// Now update the indexed field `age` from 30 -> 31; indexState must stay coherent.
	res2, err := col.MutateByFilter(ctx, DocumentFilter{
		Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(30)}},
	}, DocumentMutation{
		Ops: []FieldMutation{{Op: FieldOpSet, Path: "age", Value: FieldInt64(31)}},
	}, MutateByFilterOptions{Multi: true})
	if err != nil {
		t.Fatalf("MutateByFilter indexed: %v", err)
	}
	if res2.MatchedCount != 2 || res2.ModifiedCount != 2 {
		t.Fatalf("MutateByFilter indexed matched=%d modified=%d want 2/2", res2.MatchedCount, res2.ModifiedCount)
	}

	if err := col.Flush(); err != nil {
		t.Fatalf("Flush after updates: %v", err)
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	// Reopen and verify indexed queries & document contents.
	db2, err := backenddb.Open(openOpts)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer func() { _ = db2.Close() }()
	mgr2 := NewCollectionManager(db2)
	defer func() { _ = mgr2.Close() }()

	reopened, err := mgr2.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("reopened OpenCollection: %v", err)
	}
	oldAgeCount, err := reopened.CountDocuments(ctx, DocumentFilter{
		Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(30)}},
	}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(age=30): %v", err)
	}
	if oldAgeCount.Count != 0 {
		t.Fatalf("CountDocuments(age=30)=%d want 0", oldAgeCount.Count)
	}
	newAgeCount, err := reopened.CountDocuments(ctx, DocumentFilter{
		Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(31)}},
	}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(age=31): %v", err)
	}
	if newAgeCount.Count != 2 {
		t.Fatalf("CountDocuments(age=31)=%d want 2", newAgeCount.Count)
	}
	for _, id := range []string{"d1", "d2"} {
		raw, err := reopened.Get([]byte(id))
		if err != nil {
			t.Fatalf("reopened Get(%s): %v", id, err)
		}
		var obj map[string]any
		if err := json.Unmarshal(raw, &obj); err != nil {
			t.Fatalf("reopened json.Unmarshal(%s): %v", id, err)
		}
		if obj["age"] != float64(31) || obj["tag"] != float64(7) {
			t.Fatalf("reopened doc %s = %v, want age=31 tag=7", id, obj)
		}
	}
}

func BenchmarkTemplateV1NoWALFastDropRecreate(b *testing.B) {
	dir := b.TempDir()
	db, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		CommandWAL: false,
		Durability: backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		b.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()

	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	meta := &CollectionMeta{
		Name: "app.tier1_drop_template_v1",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
		},
	}
	ids := make([][]byte, 16)
	docs := make([][]byte, 16)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("doc-%02d", i))
		docs[i] = mustEncodeTemplateV1JSON(b, fmt.Sprintf(`{"_id":"doc-%02d","v":"drop-test"}`, i))
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := mgr.CreateCollection(meta); err != nil {
			b.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection(meta.Name)
		if err != nil {
			b.Fatalf("OpenCollection: %v", err)
		}
		if err := col.NativewireInsertBatchNoResultIDs(ids, docs, false); err != nil {
			b.Fatalf("NativewireInsertBatchNoResultIDs: %v", err)
		}
		dropped, err := mgr.DropCollection(meta.Name)
		if err != nil || !dropped {
			b.Fatalf("DropCollection dropped=%v err=%v", dropped, err)
		}
	}
}

func BenchmarkJSONNoWALFastUpdateManyIndexedNonIndexedField(b *testing.B) {
	dir := b.TempDir()
	db, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		CommandWAL: false,
		Durability: backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		b.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()

	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	meta := &CollectionMeta{
		Name: "app.tier1_update_many_json",
		Options: CollectionOptions{
			DocumentFormat:        DocumentFormatJSON,
			BufferedIndexedWrites: true,
		},
		Indexes: []IndexDefinition{
			{Name: "age_1", Field: "age", ValueType: IndexValueInt64},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}

	const numDocs = 600
	ids := make([][]byte, numDocs)
	docs := make([][]byte, numDocs)
	for i := 0; i < numDocs; i++ {
		age := 18 + (i % 60)
		ids[i] = []byte(fmt.Sprintf("doc-%04d", i))
		docs[i] = []byte(fmt.Sprintf(`{"_id":"doc-%04d","age":%d,"tier1_batch_tag":0}`, i, age))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		b.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		b.Fatalf("Flush: %v", err)
	}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		age := int64(18 + (i % 60))
		res, err := col.MutateByFilter(ctx, DocumentFilter{
			Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(age)}},
		}, DocumentMutation{
			Ops: []FieldMutation{{Op: FieldOpSet, Path: "tier1_batch_tag", Value: FieldInt64(int64(i + 1))}},
		}, MutateByFilterOptions{Multi: true})
		if err != nil {
			b.Fatalf("MutateByFilter: %v", err)
		}
		if res.MatchedCount != 10 || res.ModifiedCount != 10 {
			b.Fatalf("MutateByFilter matched=%d modified=%d want 10/10", res.MatchedCount, res.ModifiedCount)
		}
	}
}
