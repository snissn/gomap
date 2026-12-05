package collections

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
)

func TestTextIndexAnalysisJSONFastPathAndNestedFallbackM2589(t *testing.T) {
	rootDef := TextIndexDefinition{
		Name:           "lexical",
		Fields:         []TextIndexField{{Field: "title"}, {Field: "body"}, {Field: "tags"}},
		StorePositions: true,
		StoreOffsets:   true,
	}
	analysis, err := analyzeTextIndexDocument(rootDef, []byte(`{"title":"Refund\nPolicy","body":["HTTP_500","refund",17,null],"tags":["alpha",""],"nested":{"body":"ignored"}}`))
	if err != nil {
		t.Fatalf("analyze root fast path: %v", err)
	}
	if len(analysis.Fields) != 3 {
		t.Fatalf("root analysis fields=%+v want title/body/tags", analysis.Fields)
	}
	body := requireAnalyzedFieldM2589(t, analysis, "body")
	if body.Length != 2 {
		t.Fatalf("body length=%d want 2", body.Length)
	}
	http := requireAnalyzedTermM2589(t, body, "http_500")
	if http.Frequency != 1 || !slices.Equal(http.Positions, []uint32{0}) || len(http.Offsets) != 1 {
		t.Fatalf("http_500 term=%+v want one positioned term", http)
	}
	if got := requireAnalyzedTermM2589(t, requireAnalyzedFieldM2589(t, analysis, "title"), "policy").Frequency; got != 1 {
		t.Fatalf("title policy frequency=%d want 1", got)
	}
	if got := requireAnalyzedFieldM2589(t, analysis, "tags").Length; got != 1 {
		t.Fatalf("tags length=%d want 1", got)
	}

	escapedRoot, err := analyzeTextIndexDocument(rootDef, []byte(`{"bo\u0064y":"Escaped Refund"}`))
	if err != nil {
		t.Fatalf("analyze escaped root key: %v", err)
	}
	if got := requireAnalyzedTermM2589(t, requireAnalyzedFieldM2589(t, escapedRoot, "body"), "escaped").Frequency; got != 1 {
		t.Fatalf("escaped-key body frequency=%d want 1", got)
	}
	if _, err := analyzeTextIndexDocument(rootDef, []byte(`{"a\\q":"ignored","body":"Backslash Safe"}`)); err != nil {
		t.Fatalf("analyze root with unrelated literal-backslash key: %v", err)
	}
	backslashDef := TextIndexDefinition{Name: "lexical", Fields: []TextIndexField{{Field: "a\\q"}}}
	backslashRoot, err := analyzeTextIndexDocument(backslashDef, []byte(`{"a\\q":"Backslash Field"}`))
	if err != nil {
		t.Fatalf("analyze literal-backslash root key: %v", err)
	}
	if got := requireAnalyzedTermM2589(t, requireAnalyzedFieldM2589(t, backslashRoot, "a\\q"), "backslash").Frequency; got != 1 {
		t.Fatalf("literal-backslash key frequency=%d want 1", got)
	}

	nestedDef := TextIndexDefinition{Name: "lexical", Fields: []TextIndexField{{Field: "nested.body"}}, StorePositions: true}
	nested, err := analyzeTextIndexDocument(nestedDef, []byte(`{"nested":{"body":["Deep","Refund"]},"nested.body":"literal should not win"}`))
	if err != nil {
		t.Fatalf("analyze nested fallback: %v", err)
	}
	nestedField := requireAnalyzedFieldM2589(t, nested, "nested.body")
	if nestedField.Length != 2 {
		t.Fatalf("nested field length=%d want 2", nestedField.Length)
	}
	requireAnalyzedTermM2589(t, nestedField, "deep")
	requireAnalyzedTermM2589(t, nestedField, "refund")
	if _, ok := nestedField.Terms["literal"]; ok {
		t.Fatalf("nested fallback indexed literal dotted root field: %+v", nestedField.Terms)
	}

	if _, err := analyzeTextIndexDocument(rootDef, []byte(`{"body":"ok"}{}`)); err == nil {
		t.Fatal("root fast path accepted trailing JSON value")
	}
	if _, err := analyzeTextIndexDocument(rootDef, []byte(`[{"body":"ok"}]`)); err == nil {
		t.Fatal("root fast path accepted non-object JSON document")
	}
}

func requireAnalyzedFieldM2589(t *testing.T, analysis textAnalyzedDocument, field string) textAnalyzedField {
	t.Helper()
	for _, got := range analysis.Fields {
		if got.Field == field {
			return got
		}
	}
	t.Fatalf("missing analyzed field %q in %+v", field, analysis.Fields)
	return textAnalyzedField{}
}

func requireAnalyzedTermM2589(t *testing.T, field textAnalyzedField, term string) *textAnalyzedTerm {
	t.Helper()
	got := field.Terms[term]
	if got == nil {
		t.Fatalf("missing analyzed term %q in field %+v", term, field)
	}
	return got
}

func TestCollectionDropTextIndexClearsMetadataRootsAndWriteGuard(t *testing.T) {
	d := openTextTestDB(t)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("d1")}, [][]byte{[]byte(`{"body":"refund policy"}`)}); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, _, err := col.CreateTextIndex(TextIndexDefinition{Name: "lexical", Version: TextIndexVersionV2, Fields: []TextIndexField{{Field: "body"}}}); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}
	staleMgr := NewCollectionManager(d)
	stale, err := staleMgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection stale: %v", err)
	}
	if _, err := col.Insert([]byte("d2"), []byte(`{"body":"maintained before drop"}`)); err != nil {
		t.Fatalf("Insert with text index before drop: %v", err)
	}

	meta, err := col.DropTextIndex("lexical")
	if err != nil {
		t.Fatalf("DropTextIndex: %v", err)
	}
	if len(meta.TextIndexes) != 0 {
		t.Fatalf("text indexes after drop=%+v", meta.TextIndexes)
	}
	if _, err := col.TextIndexStorageStats("lexical"); !errors.Is(err, ErrIndexNotFound) {
		t.Fatalf("TextIndexStorageStats after drop err=%v want ErrIndexNotFound", err)
	}
	for _, rootName := range collectionTextV2RootNames("docs", "lexical") {
		assertTextRootCleared(t, d, rootName)
	}
	if _, err := col.Insert([]byte("d3"), []byte(`{"body":"allowed after drop"}`)); err != nil {
		t.Fatalf("Insert after DropTextIndex: %v", err)
	}
	if _, err := stale.Insert([]byte("d4"), []byte(`{"body":"stale handle allowed after drop"}`)); err != nil {
		t.Fatalf("stale Insert after DropTextIndex: %v", err)
	}
}

func TestCreateTextIndexFlushesBufferedWritesFromOtherManagers(t *testing.T) {
	d := openTextTestDB(t)
	defer func() { _ = d.Close() }()
	writerMgr := NewCollectionManager(d)
	if _, err := writerMgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	writer, err := writerMgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection writer: %v", err)
	}
	creatorMgr := NewCollectionManager(d)
	creator, err := creatorMgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection creator: %v", err)
	}

	if _, err := writer.Insert([]byte("d-buffered"), []byte(`{"body":"buffered refund policy"}`)); err != nil {
		t.Fatalf("writer buffered Insert: %v", err)
	}
	if got, err := creator.Get([]byte("d-buffered")); err != nil {
		t.Fatalf("creator Get before CreateTextIndex: %v", err)
	} else if got != nil {
		t.Fatalf("setup write was already published; expected buffered write from separate manager, got %q", got)
	}

	_, backfill, err := creator.CreateTextIndex(TextIndexDefinition{Name: "lexical", Version: TextIndexVersionV2, Fields: []TextIndexField{{Field: "body"}}})
	if err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}
	if backfill.DocumentsScanned != 1 || backfill.V2DocIDEntries != 1 {
		t.Fatalf("backfill stats=%+v want one flushed buffered document", backfill)
	}
	stats, err := creator.TextIndexStorageStats("lexical")
	if err != nil {
		t.Fatalf("TextIndexStorageStats: %v", err)
	}
	if stats.Documents != 1 || stats.V2DocIDEntries != 1 || stats.V2PostingBlocks == 0 {
		t.Fatalf("storage stats=%+v want one flushed buffered document", stats)
	}
	if got, err := creator.Get([]byte("d-buffered")); err != nil {
		t.Fatalf("creator Get after CreateTextIndex: %v", err)
	} else if !bytes.Contains(got, []byte("buffered refund")) {
		t.Fatalf("flushed document after CreateTextIndex=%q", got)
	}
	if err := writer.Flush(); err != nil {
		t.Fatalf("writer Flush after CreateTextIndex: %v", err)
	}
	if _, err := writer.Insert([]byte("d-after"), []byte(`{"body":"maintained after create"}`)); err != nil {
		t.Fatalf("writer Insert after CreateTextIndex: %v", err)
	}
	stats, err = creator.TextIndexStorageStats("lexical")
	if err != nil {
		t.Fatalf("TextIndexStorageStats after writer insert: %v", err)
	}
	if stats.Documents != 2 || stats.V2DocIDEntries != 2 {
		t.Fatalf("storage stats after writer insert=%+v want docs=2 v2_doc_ids=2", stats)
	}
}

func TestCreateTextIndexMaintainsWritesFromStaleHandles(t *testing.T) {
	d := openTextTestDB(t)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	stale, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection stale: %v", err)
	}
	fresh, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection fresh: %v", err)
	}
	if _, err := stale.Insert([]byte("d1"), []byte(`{"body":"before text"}`)); err != nil {
		t.Fatalf("stale setup Insert: %v", err)
	}
	if _, _, err := fresh.CreateTextIndex(TextIndexDefinition{Name: "lexical", Version: TextIndexVersionV2, Fields: []TextIndexField{{Field: "body"}}}); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}
	if _, err := stale.Insert([]byte("d2"), []byte(`{"body":"maintained stale handle"}`)); err != nil {
		t.Fatalf("stale Insert after CreateTextIndex: %v", err)
	}
	stats, err := fresh.TextIndexStorageStats("lexical")
	if err != nil {
		t.Fatalf("TextIndexStorageStats: %v", err)
	}
	if stats.Documents != 2 || stats.V2DocIDEntries != 2 {
		t.Fatalf("stats after stale maintained insert=%+v want two maintained documents", stats)
	}
}

func TestTextIndexStorageStatsFailsClosedOnMalformedRoot(t *testing.T) {
	d := openTextTestDB(t)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("d1")}, [][]byte{[]byte(`{"body":"refund policy"}`)}); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, _, err := col.CreateTextIndex(TextIndexDefinition{Name: "lexical", Version: TextIndexVersionV2, Fields: []TextIndexField{{Field: "body"}}}); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}
	corruptTextRootValue(t, d, "docs", collectionTextV2GenerationsRootName("docs", "lexical"), encodeTextV2StatusKey(), []byte{99})
	if _, err := col.TextIndexStorageStats("lexical"); !errors.Is(err, ErrTextIndexStorageCorrupt) {
		t.Fatalf("TextIndexStorageStats corrupted err=%v want ErrTextIndexStorageCorrupt", err)
	}
}

func BenchmarkCreateTextIndexBackfill(b *testing.B) {
	const docsPerBackfill = 256
	var lastStats TextIndexBackfillStats
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		d := openTextBenchDB(b)
		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
			b.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("docs")
		if err != nil {
			b.Fatalf("OpenCollection: %v", err)
		}
		ids := make([][]byte, docsPerBackfill)
		docs := make([][]byte, docsPerBackfill)
		for j := 0; j < docsPerBackfill; j++ {
			ids[j] = []byte(fmt.Sprintf("doc-%06d", j))
			docs[j] = []byte(fmt.Sprintf(`{"title":"Ticket %d refund policy","body":"HTTP_500 retry refund policy customer %d"}`, j, j%17))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch setup: %v", err)
		}
		b.StartTimer()
		_, stats, err := col.CreateTextIndex(TextIndexDefinition{Name: "lexical", Version: TextIndexVersionV2, Fields: []TextIndexField{{Field: "title"}, {Field: "body"}}, StorePositions: true})
		b.StopTimer()
		if err != nil {
			b.Fatalf("CreateTextIndex: %v", err)
		}
		lastStats = stats
		_ = d.Close()
	}
	b.ReportMetric(float64(docsPerBackfill), "docs/backfill")
	b.ReportMetric(float64(lastStats.PostingEntries), "postings/backfill")
	b.ReportMetric(float64(lastStats.EncodedBytes), "encoded_bytes/backfill")
}

func openTextTestDB(t *testing.T) *backenddb.DB {
	t.Helper()
	d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	return d
}

func openTextBenchDB(b *testing.B) *backenddb.DB {
	b.Helper()
	d, err := backenddb.Open(backenddb.Options{Dir: b.TempDir()})
	if err != nil {
		b.Fatalf("open db: %v", err)
	}
	return d
}

func withTextCatalog(t *testing.T, d *backenddb.DB, collection string, fn func(*backenddb.Snapshot, *collectionCatalog)) {
	t.Helper()
	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("snapshot nil")
	}
	defer func() { _ = snap.Close() }()
	catalog, err := loadCollectionCatalog(snap, collection)
	if err != nil {
		t.Fatalf("load catalog: %v", err)
	}
	if catalog == nil {
		t.Fatal("catalog nil")
	}
	fn(snap, catalog)
}

func textRootValue(t *testing.T, snap *backenddb.Snapshot, catalog *collectionCatalog, rootName string, key []byte) []byte {
	t.Helper()
	value, ok, err := collectionGetAppendAtCatalogRoot(snap, catalog, rootName, key, nil)
	if err != nil {
		t.Fatalf("get text root %q key %v: %v", rootName, key, err)
	}
	if !ok {
		t.Fatalf("text root %q missing key %v", rootName, key)
	}
	return value
}

func assertTextRootCleared(t *testing.T, d *backenddb.DB, rootName string) {
	t.Helper()
	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("snapshot nil")
	}
	defer func() { _ = snap.Close() }()
	raw, ok, err := getSystemValue(snap, systemCollectionRootKey(rootName))
	if err != nil {
		t.Fatalf("get root descriptor %q: %v", rootName, err)
	}
	if !ok {
		return
	}
	rootID, err := decodeRootID(raw)
	if err != nil {
		t.Fatalf("decode root descriptor %q: %v", rootName, err)
	}
	if rootID != 0 {
		t.Fatalf("root descriptor %q=%d want cleared", rootName, rootID)
	}
}

func corruptTextRootValue(t *testing.T, d *backenddb.DB, collection, rootName string, key, value []byte) {
	t.Helper()
	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("snapshot nil")
	}
	catalog, err := loadCollectionCatalog(snap, collection)
	if err != nil {
		_ = snap.Close()
		t.Fatalf("load catalog: %v", err)
	}
	baseRoot := catalog.rootID(rootName)
	policy, err := collectionRootStoragePolicyForDB(d, catalog.meta, rootName)
	if err != nil {
		_ = snap.Close()
		t.Fatalf("root policy: %v", err)
	}
	_ = snap.Close()
	table := newCollectionRunTable(1)
	table.SetSteal(bytes.Clone(key), bytes.Clone(value))
	table.Freeze()
	defer resetCollectionTables([]memtable.Table{table})
	iter := table.NewIterator(nil, nil)
	defer func() { _ = iter.Close() }()
	ordered := []backenddb.OrderedRootDeltaPublishInput{{BaseRoot: baseRoot, Iter: iter, StoragePolicy: policy}}
	_, rootIDs, err := d.PublishOrderedRootDeltaGroupWithSystemBuilder(ordered, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		if len(rootIDs) != 1 {
			return nil, fmt.Errorf("unexpected root ids %d", len(rootIDs))
		}
		current := d.AcquireSnapshot()
		if current == nil {
			return nil, backenddb.ErrClosed
		}
		defer func() { _ = current.Close() }()
		return buildSystemTargetIterator(current, map[string][]byte{systemCollectionRootKey(rootName): encodeRootID(rootIDs[0])})
	})
	if err != nil {
		t.Fatalf("publish corrupt root: %v", err)
	}
	if len(rootIDs) != 1 {
		t.Fatalf("rootIDs=%d want 1", len(rootIDs))
	}
}
