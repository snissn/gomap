package collections

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func semanticStreamV2TestConfig() *ColumnStoreConfig {
	return &ColumnStoreConfig{
		Enabled: true,
		Columns: []ColumnStoreColumn{
			{Name: "ts", Path: "ts", ValueType: ColumnStoreValueInt64},
			{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Dictionary: true},
			{Name: "op", Path: "meta.op", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true},
			{Name: "actor", Path: "actor", ValueType: ColumnStoreValueString, Dictionary: true},
		},
		RetainedPayload:         ColumnRetainedPayloadNonColumn,
		RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
	}
}

func makeHeterogeneousSemanticStreamDocs(n int, seedOffset int) ([][]byte, [][]byte) {
	ids := make([][]byte, n)
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		idx := seedOffset + i
		ids[i] = []byte(fmt.Sprintf("doc-%08d", idx))
		actor := fmt.Sprintf("user-%07d", idx)
		switch i % 4 {
		case 0:
			docs[i] = []byte(fmt.Sprintf(
				`{"ts":%d,"kind":"event_a","actor":%q,"meta":{"op":"create","region":"us-east"},"post":{"text":"hello world item %d with repeated prose for compression","langs":["en"],"reply":{"root":"r-%d","parent":"p-%d"}}}`,
				1700000000+idx, actor, idx, idx%500, idx%200,
			))
		case 1:
			docs[i] = []byte(fmt.Sprintf(
				`{"ts":%d,"kind":"event_b","actor":%q,"meta":{"op":"like","region":"eu-west"},"subject":{"uri":"at://target/%d","cid":"bafyrei%012d"}}`,
				1700000000+idx, actor, idx%1000, idx,
			))
		case 2:
			docs[i] = []byte(fmt.Sprintf(
				`{"ts":%d,"kind":"event_c","actor":%q,"meta":{"op":"embed","region":"ap-south"},"media":{"alt":"caption %d","mime":"image/jpeg","aspect":{"width":1920,"height":1080},"tags":["photo","feed"]}}`,
				1700000000+idx, actor, idx%300,
			))
		case 3:
			docs[i] = []byte(fmt.Sprintf(
				`{"ts":%d,"kind":"event_d","actor":%q,"meta":{"op":"delete"},"tombstone":{"reason":"user_requested","code":%d,"escaped":"line1\\n\"quoted\""}}`,
				1700000000+idx, actor, idx%7,
			))
		}
	}
	return ids, docs
}

func assertJSONEqualSemanticStream(t *testing.T, id []byte, got, want []byte) {
	t.Helper()
	var gotVal, wantVal any
	if err := json.Unmarshal(got, &gotVal); err != nil {
		t.Fatalf("unmarshal got doc %q: %v (raw=%s)", id, err, got)
	}
	if err := json.Unmarshal(want, &wantVal); err != nil {
		t.Fatalf("unmarshal want doc %q: %v (raw=%s)", id, err, want)
	}
	if !reflect.DeepEqual(gotVal, wantVal) {
		t.Fatalf("doc %q JSON mismatch:\ngot:  %s\nwant: %s", id, got, want)
	}
}

func TestColumnRetainedSemanticStreamV2CompactLocatorRoundTrip(t *testing.T) {
	var blockKey [columnRetainedSemanticStreamV2BlockKeySize]byte
	binary.BigEndian.PutUint64(blockKey[:], 42)

	rows := 4096
	arena := make([]byte, 0, columnRetainedSemanticStreamV2LocatorBlockArenaCapacity(rows))
	for row := 0; row < rows; row++ {
		start := len(arena)
		arena = appendColumnRetainedSemanticStreamV1Locator(arena, blockKey[:], uint64(row))
		loc := arena[start:len(arena):len(arena)]
		if !bytes.HasPrefix(loc, columnRetainedSemanticStreamV2LocatorMagic) {
			t.Fatalf("row %d missing crss2loc magic: %x", row, loc)
		}
		if row < 128 && len(loc) != 18 {
			t.Fatalf("row %d compact locator len=%d want 18", row, len(loc))
		}
		if row >= 128 && len(loc) != 19 {
			t.Fatalf("row %d compact locator len=%d want 19", row, len(loc))
		}
		gotKey, gotRow, ok, err := parseColumnRetainedSemanticStreamV1Locator(loc)
		if err != nil || !ok {
			t.Fatalf("row %d parse v2 locator ok=%v err=%v", row, ok, err)
		}
		if !bytes.Equal(gotKey, blockKey[:]) || gotRow != uint64(row) {
			t.Fatalf("row %d got=(%x,%d) want=(%x,%d)", row, gotKey, gotRow, blockKey, row)
		}
	}
	if len(arena) != cap(arena) {
		t.Fatalf("v2 locator arena len=%d cap=%d; capacity helper must be exact", len(arena), cap(arena))
	}

	// Verify legacy crss1loc (32-byte SHA-256) locators still parse cleanly.
	legacyKey := sha256.Sum256([]byte("legacy-block"))
	legacyLoc := encodeColumnRetainedSemanticStreamV1Locator(legacyKey[:], 17)
	if !bytes.HasPrefix(legacyLoc, columnRetainedSemanticStreamV1LocatorMagic) {
		t.Fatalf("legacy locator missing crss1loc magic: %x", legacyLoc)
	}
	gotKey, gotRow, ok, err := parseColumnRetainedSemanticStreamV1Locator(legacyLoc)
	if err != nil || !ok || !bytes.Equal(gotKey, legacyKey[:]) || gotRow != 17 {
		t.Fatalf("parse legacy v1 locator got=(%x,%d,%v,%v)", gotKey, gotRow, ok, err)
	}

	// Verify malformed v2 locator returns an error.
	malformed := append([]byte(nil), columnRetainedSemanticStreamV2LocatorMagic...)
	malformed = append(malformed, 1, 2, 3)
	if _, _, ok, err := parseColumnRetainedSemanticStreamV1Locator(malformed); !ok || err == nil {
		t.Fatalf("malformed v2 locator ok=%v err=%v want error", ok, err)
	}
}

func TestColumnRetainedSemanticStreamV2PrepareWorkersScalesToGOMAXPROCS(t *testing.T) {
	prev := runtime.GOMAXPROCS(16)
	defer runtime.GOMAXPROCS(prev)

	if got := columnRetainedSemanticStreamV1PrepareWorkers(1); got != 1 {
		t.Fatalf("blocks=1 workers=%d want 1", got)
	}
	if got := columnRetainedSemanticStreamV1PrepareWorkers(12); got != 12 {
		t.Fatalf("blocks=12 GOMAXPROCS=16 workers=%d want 12", got)
	}
	if got := columnRetainedSemanticStreamV1PrepareWorkers(32); got != 16 {
		t.Fatalf("blocks=32 GOMAXPROCS=16 workers=%d want 16", got)
	}
}

func TestColumnRetainedSemanticStreamV2ReopenMonotonicBlockIDsAndCompactStorage(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	openDB := func() (*backenddb.DB, func() error, *Collection) {
		opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
		opts.DisableBackgroundPrune = true
		opts.IndexOuterLeavesInValueLog = true
		opts.ValueLog.PointerThreshold = 1
		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
		}
		mgr := NewCollectionManager(d)
		col, err := mgr.OpenCollection("events")
		if err != nil {
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "events",
				Options: CollectionOptions{
					DocumentFormat:          DocumentFormatJSON,
					ColumnStore:             semanticStreamV2TestConfig(),
					DataRootStoragePolicy:   RootStorageCompressed,
					IndexStateStoragePolicy: RootStorageCompressed,
				},
			}); err != nil {
				_ = cleanup()
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err = mgr.OpenCollection("events")
			if err != nil {
				_ = cleanup()
				t.Fatalf("OpenCollection: %v", err)
			}
		}
		return d, cleanup, col
	}

	readSideRootBlockIDs := func(col *Collection) []uint64 {
		snap := col.db.AcquireSnapshot()
		if snap == nil {
			t.Fatal("AcquireSnapshot returned nil")
		}
		defer func() { _ = snap.Close() }()
		catalog, err := col.catalogForSnapshot(snap)
		if err != nil {
			t.Fatalf("catalogForSnapshot: %v", err)
		}
		rootName := collectionRetainedSemanticStreamRootName(catalog.meta.Name)
		it, err := collectionIteratorAtCatalogRoot(snap, catalog, rootName, nil, nil, false)
		if err != nil {
			t.Fatalf("collectionIteratorAtCatalogRoot: %v", err)
		}
		if it == nil {
			return nil
		}
		defer func() { _ = it.Close() }()
		var ids []uint64
		for ; it.Valid(); it.Next() {
			k := it.UnsafeKey()
			if len(k) != columnRetainedSemanticStreamV2BlockKeySize {
				t.Fatalf("side-root key len=%d want %d (key=%x)", len(k), columnRetainedSemanticStreamV2BlockKeySize, k)
			}
			ids = append(ids, binary.BigEndian.Uint64(k))
		}
		if err := it.Error(); err != nil {
			t.Fatalf("side-root iter error: %v", err)
		}
		return ids
	}

	blocksPer5k := (5000 + columnRetainedSemanticStreamV1BlockRows - 1) / columnRetainedSemanticStreamV1BlockRows
	makeSeqIDs := func(n int) []uint64 {
		out := make([]uint64, n)
		for i := range out {
			out[i] = uint64(i + 1)
		}
		return out
	}

	// Session 1: ingest 5,000 docs.
	ids1, docs1 := makeHeterogeneousSemanticStreamDocs(5000, 0)
	d, cleanup, col := openDB()
	if _, err := col.InsertBatch(ids1, docs1); err != nil {
		_ = cleanup()
		t.Fatalf("InsertBatch 1: %v", err)
	}
	blockIDs1 := readSideRootBlockIDs(col)
	want1 := makeSeqIDs(blocksPer5k)
	if !reflect.DeepEqual(blockIDs1, want1) {
		_ = cleanup()
		t.Fatalf("session 1 block IDs=%v want %v", blockIDs1, want1)
	}
	if err := cleanup(); err != nil {
		t.Fatalf("Close 1: %v", err)
	}

	// Session 2 (after reopen): ingest 5,000 more docs,
	// plus PrepareInsertBatchOwned (+1 block), plus Update (+1 block), then CompactStorage + ValueLogGC.
	ids2, docs2 := makeHeterogeneousSemanticStreamDocs(5000, 5000)
	ids3, docs3 := makeHeterogeneousSemanticStreamDocs(200, 10000)
	d, cleanup, col = openDB()
	if _, err := col.InsertBatch(ids2, docs2); err != nil {
		_ = cleanup()
		t.Fatalf("InsertBatch 2 after reopen: %v", err)
	}
	blockIDs2 := readSideRootBlockIDs(col)
	want2 := makeSeqIDs(blocksPer5k * 2)
	if !reflect.DeepEqual(blockIDs2, want2) {
		_ = cleanup()
		t.Fatalf("session 2 block IDs=%v want %v", blockIDs2, want2)
	}

	prepared, err := col.PrepareInsertBatchOwned(ids3, docs3, 2<<30)
	if err != nil {
		_ = cleanup()
		t.Fatalf("PrepareInsertBatchOwned: %v", err)
	}
	if _, err := col.CommitPreparedInsertBatch(prepared); err != nil {
		_ = cleanup()
		t.Fatalf("CommitPreparedInsertBatch: %v", err)
	}
	updatedDoc := []byte(`{"ts":1999999999,"kind":"event_a","actor":"user-updated","meta":{"op":"update"},"post":{"text":"updated after reopen"}}`)
	if _, _, err := col.Update(ids1[0], func(_ []byte) ([]byte, bool, error) {
		return updatedDoc, true, nil
	}); err != nil {
		_ = cleanup()
		t.Fatalf("Update after reopen: %v", err)
	}
	blockIDs3 := readSideRootBlockIDs(col)
	wantLastID := uint64(blocksPer5k*2 + 2)
	if len(blockIDs3) < int(wantLastID) || blockIDs3[len(blockIDs3)-1] != wantLastID {
		_ = cleanup()
		t.Fatalf("session 2 post-prepared/update block IDs=%v want monotonic ending at %d", blockIDs3, wantLastID)
	}

	if _, err := col.CompactStorage(ctx, CompactStorageOptions{SyncEachPhase: true}); err != nil {
		_ = cleanup()
		t.Fatalf("CompactStorage: %v", err)
	}
	if _, err := d.ValueLogGC(ctx, backenddb.ValueLogGCOptions{}); err != nil {
		_ = cleanup()
		t.Fatalf("ValueLogGC: %v", err)
	}
	if err := cleanup(); err != nil {
		t.Fatalf("Close 2: %v", err)
	}

	// Session 3 (reopen after CompactStorage + ValueLogGC): verify pointer durability & lossless reads.
	_, cleanup, col = openDB()
	defer func() { _ = cleanup() }()

	gotUpdated, err := col.Get(ids1[0])
	if err != nil {
		t.Fatalf("Get updated doc: %v", err)
	}
	assertJSONEqualSemanticStream(t, ids1[0], gotUpdated, updatedDoc)

	checkIndices := []int{1, 127, 128, 2048, 4095, 4096, 4999}
	for _, i := range checkIndices {
		got1, err := col.Get(ids1[i])
		if err != nil {
			t.Fatalf("Get batch1[%d]: %v", i, err)
		}
		assertJSONEqualSemanticStream(t, ids1[i], got1, docs1[i])

		got2, err := col.Get(ids2[i])
		if err != nil {
			t.Fatalf("Get batch2[%d]: %v", i, err)
		}
		assertJSONEqualSemanticStream(t, ids2[i], got2, docs2[i])
	}
	for _, i := range []int{0, 99, 199} {
		got3, err := col.Get(ids3[i])
		if err != nil {
			t.Fatalf("Get batch3[%d]: %v", i, err)
		}
		assertJSONEqualSemanticStream(t, ids3[i], got3, docs3[i])
	}
}

func TestColumnRetainedSemanticStreamV2MultiBlockClusteredLosslessRoundTrip(t *testing.T) {
	const totalDocs = 12288 // 3 * 4096 blocks (>10k docs)
	cfg := semanticStreamV2TestConfig()
	ids, docs := makeHeterogeneousSemanticStreamDocs(totalDocs, 0)

	// Verify schema-agnostic low-cardinality dictionary filter excludes high-cardinality "actor"
	// while keeping low-cardinality "kind" and "meta.op".
	dictTrie := columnRetainedSemanticStreamV1BuildClusterDictTrie(*cfg, docs)
	if dictTrie == nil {
		t.Fatal("expected non-nil cluster dict trie")
	}
	if dictTrie.lookupBytes([]byte("kind")) == nil {
		t.Fatal("expected low-cardinality 'kind' in cluster dict trie")
	}
	if metaNode := dictTrie.lookupBytes([]byte("meta")); metaNode == nil || metaNode.lookupBytes([]byte("op")) == nil {
		t.Fatal("expected low-cardinality 'meta.op' in cluster dict trie")
	}
	if dictTrie.lookupBytes([]byte("actor")) != nil {
		t.Fatal("expected high-cardinality 'actor' to be excluded from cluster dict trie")
	}

	// Compare clustered vs unclustered retained block bytes on the same 12,288 docs.
	clusteredAcct, err := ColumnRetainedSemanticStreamV1StorageAccountingFromJSONDocuments(*cfg, docs)
	if err != nil {
		t.Fatalf("clustered accounting: %v", err)
	}
	var unclusteredBlockBytes int64
	for b := 0; b < totalDocs; b += columnRetainedSemanticStreamV1BlockRows {
		end := min(b+columnRetainedSemanticStreamV1BlockRows, totalDocs)
		acct, err := ColumnRetainedSemanticStreamV1StorageAccountingFromJSONDocuments(*cfg, docs[b:end])
		if err != nil {
			t.Fatalf("unclustered block %d accounting: %v", b, err)
		}
		unclusteredBlockBytes += acct.BlockBytes
	}
	if clusteredAcct.BlockBytes >= unclusteredBlockBytes {
		t.Fatalf("expected clustered block bytes (%d) < unclustered block bytes (%d)", clusteredAcct.BlockBytes, unclusteredBlockBytes)
	}

	// Full DB insert and 100% lossless round-trip verification of all 12,288 docs.
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "clustered",
		Options: CollectionOptions{
			DocumentFormat:          DocumentFormatJSON,
			ColumnStore:             cfg,
			DataRootStoragePolicy:   RootStorageCompressed,
			IndexStateStoragePolicy: RootStorageCompressed,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("clustered")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch %d docs: %v", totalDocs, err)
	}
	// Verify 100% of all 12,288 docs via ScanDocuments plus point-read Get across block boundaries.
	scanned, _, err := col.ScanDocuments(totalDocs + 10)
	if err != nil {
		t.Fatalf("ScanDocuments: %v", err)
	}
	if len(scanned) != totalDocs {
		t.Fatalf("ScanDocuments count=%d want %d", len(scanned), totalDocs)
	}
	for i := 0; i < totalDocs; i++ {
		if !bytes.Equal(scanned[i].ID, ids[i]) {
			t.Fatalf("ScanDocuments[%d] id=%q want %q", i, scanned[i].ID, ids[i])
		}
		assertJSONEqualSemanticStream(t, ids[i], scanned[i].Document, docs[i])
	}
	for _, i := range []int{0, 1, 127, 128, 1024, 4095, 4096, 8191, 8192, totalDocs - 1} {
		got, err := col.Get(ids[i])
		if err != nil {
			t.Fatalf("Get doc %d (%q): %v", i, ids[i], err)
		}
		assertJSONEqualSemanticStream(t, ids[i], got, docs[i])
	}
}

func TestColumnRetainedSemanticStreamV2SharedBlockIDAllocatorAcrossHandles(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
	opts.DisableBackgroundPrune = true
	opts.IndexOuterLeavesInValueLog = true
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr1 := NewCollectionManager(d)
	if _, err := mgr1.CreateCollection(&CollectionMeta{
		Name: "shared_handles",
		Options: CollectionOptions{
			DocumentFormat:          DocumentFormatJSON,
			ColumnStore:             semanticStreamV2TestConfig(),
			DataRootStoragePolicy:   RootStorageCompressed,
			IndexStateStoragePolicy: RootStorageCompressed,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	// Open handle h1, insert batch 1.
	h1, err := mgr1.OpenCollection("shared_handles")
	if err != nil {
		t.Fatalf("OpenCollection h1: %v", err)
	}
	ids1, docs1 := makeHeterogeneousSemanticStreamDocs(64, 0)
	if _, err := h1.InsertBatch(ids1, docs1); err != nil {
		t.Fatalf("h1 InsertBatch 1: %v", err)
	}

	// Open handle h2 on same manager, insert batch 2.
	h2, err := mgr1.OpenCollection("shared_handles")
	if err != nil {
		t.Fatalf("OpenCollection h2: %v", err)
	}
	ids2, docs2 := makeHeterogeneousSemanticStreamDocs(64, 1000)
	if _, err := h2.InsertBatch(ids2, docs2); err != nil {
		t.Fatalf("h2 InsertBatch 2: %v", err)
	}

	// Insert batch 3 via h1 again (must NOT collide with h2's block ID!).
	ids3, docs3 := makeHeterogeneousSemanticStreamDocs(64, 2000)
	if _, err := h1.InsertBatch(ids3, docs3); err != nil {
		t.Fatalf("h1 InsertBatch 3: %v", err)
	}

	// Open handle h3 via a separate CollectionManager on the same DB and insert batch 4.
	mgr2 := NewCollectionManager(d)
	h3, err := mgr2.OpenCollection("shared_handles")
	if err != nil {
		t.Fatalf("OpenCollection h3: %v", err)
	}
	ids4, docs4 := makeHeterogeneousSemanticStreamDocs(64, 3000)
	if _, err := h3.InsertBatch(ids4, docs4); err != nil {
		t.Fatalf("h3 InsertBatch 4: %v", err)
	}

	// Prepare via h2 and commit, plus Update via h3.
	ids5, docs5 := makeHeterogeneousSemanticStreamDocs(32, 4000)
	prepared, err := h2.PrepareInsertBatchOwned(ids5, docs5, 2<<30)
	if err != nil {
		t.Fatalf("h2 PrepareInsertBatchOwned: %v", err)
	}
	if _, err := h2.CommitPreparedInsertBatch(prepared); err != nil {
		t.Fatalf("h2 CommitPreparedInsertBatch: %v", err)
	}
	updatedDoc := []byte(`{"ts":1999999998,"kind":"event_b","actor":"user-h3","meta":{"op":"like"},"subject":{"uri":"at://target/h3","cid":"bafyreih3"}}`)
	if _, _, err := h3.Update(ids2[0], func(_ []byte) ([]byte, bool, error) {
		return updatedDoc, true, nil
	}); err != nil {
		t.Fatalf("h3 Update: %v", err)
	}

	// Verify side-root has 6 distinct strictly monotonic uint64 block IDs [1..6].
	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()
	catalog, err := h1.catalogForSnapshot(snap)
	if err != nil {
		t.Fatalf("catalogForSnapshot: %v", err)
	}
	it, err := collectionIteratorAtCatalogRoot(snap, catalog, collectionRetainedSemanticStreamRootName(catalog.meta.Name), nil, nil, false)
	if err != nil {
		t.Fatalf("collectionIteratorAtCatalogRoot: %v", err)
	}
	defer func() { _ = it.Close() }()
	var gotBlockIDs []uint64
	for ; it.Valid(); it.Next() {
		k := it.UnsafeKey()
		if len(k) != columnRetainedSemanticStreamV2BlockKeySize {
			t.Fatalf("side-root key len=%d want %d", len(k), columnRetainedSemanticStreamV2BlockKeySize)
		}
		gotBlockIDs = append(gotBlockIDs, binary.BigEndian.Uint64(k))
	}
	if err := it.Error(); err != nil {
		t.Fatalf("side-root iter error: %v", err)
	}
	if !reflect.DeepEqual(gotBlockIDs, []uint64{1, 2, 3, 4, 5, 6}) {
		t.Fatalf("multi-handle side-root block IDs=%v want [1 2 3 4 5 6]", gotBlockIDs)
	}

	// Verify every single document across all 5 batches + updated doc reads back losslessly.
	gotUpdated, err := h1.Get(ids2[0])
	if err != nil {
		t.Fatalf("Get updated doc: %v", err)
	}
	assertJSONEqualSemanticStream(t, ids2[0], gotUpdated, updatedDoc)

	batches := []struct {
		name string
		ids  [][]byte
		docs [][]byte
		skip int
	}{
		{"h1-b1", ids1, docs1, -1},
		{"h2-b2", ids2, docs2, 0},
		{"h1-b3", ids3, docs3, -1},
		{"h3-b4", ids4, docs4, -1},
		{"h2-prep", ids5, docs5, -1},
	}
	for _, b := range batches {
		for i := range b.ids {
			if i == b.skip {
				continue
			}
			got, err := h1.Get(b.ids[i])
			if err != nil {
				t.Fatalf("Get %s[%d]: %v", b.name, i, err)
			}
			assertJSONEqualSemanticStream(t, b.ids[i], got, b.docs[i])
		}
	}
}

func dirVLogSizes(t testing.TB, dir string) (leafVLogBytes, valueVLogBytes int64) {
	t.Helper()
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		info, statErr := d.Info()
		if statErr != nil {
			return statErr
		}
		rel, _ := filepath.Rel(dir, path)
		switch {
		case strings.Contains(rel, "leaf_vlog"):
			leafVLogBytes += info.Size()
		case strings.Contains(rel, "value_vlog"):
			valueVLogBytes += info.Size()
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir %s: %v", dir, err)
	}
	return leafVLogBytes, valueVLogBytes
}

func BenchmarkColumnRetainedSemanticStreamV2ClusteredStorageBytes(b *testing.B) {
	const totalDocs = 16384 // 4 * 4096 blocks
	cfg := semanticStreamV2TestConfig()
	ids, docs := makeHeterogeneousSemanticStreamDocs(totalDocs, 0)

	b.Run("LegacyV1_Unclustered_SHA256", func(b *testing.B) {
		var lastLeaf, lastValue, lastLoc, lastBlk int64
		for i := 0; i < b.N; i++ {
			dir := b.TempDir()
			opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
			opts.DisableBackgroundPrune = true
			opts.IndexOuterLeavesInValueLog = true
			d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
			if err != nil {
				b.Fatalf("Open: %v", err)
			}
			mgr := NewCollectionManager(d)
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "bench",
				Options: CollectionOptions{
					DocumentFormat:          DocumentFormatJSON,
					ColumnStore:             cfg,
					DataRootStoragePolicy:   RootStorageCompressed,
					IndexStateStoragePolicy: RootStorageCompressed,
				},
			}); err != nil {
				_ = cleanup()
				b.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("bench")
			if err != nil {
				_ = cleanup()
				b.Fatalf("OpenCollection: %v", err)
			}
			// Simulate legacy unclustered 4096-row blocks with 32-byte SHA-256 locators
			// by inserting one 4096-row block at a time (no cross-block clustering).
			lastLoc, lastBlk = 0, 0
			for start := 0; start < totalDocs; start += columnRetainedSemanticStreamV1BlockRows {
				end := min(start+columnRetainedSemanticStreamV1BlockRows, totalDocs)
				acct, err := ColumnRetainedSemanticStreamV1StorageAccountingFromJSONDocuments(*cfg, docs[start:end])
				if err != nil {
					_ = cleanup()
					b.Fatalf("accounting: %v", err)
				}
				// Add the +24 B/row SHA-256 locator delta over 8-byte u64 locators.
				lastLoc += acct.PrimaryLocatorBytes + int64(end-start)*24
				lastBlk += acct.BlockBytes
				if _, err := col.InsertBatch(ids[start:end], docs[start:end]); err != nil {
					_ = cleanup()
					b.Fatalf("InsertBatch: %v", err)
				}
			}
			if _, err := col.CompactStorage(context.Background(), CompactStorageOptions{SyncEachPhase: true}); err != nil {
				_ = cleanup()
				b.Fatalf("CompactStorage: %v", err)
			}
			if err := cleanup(); err != nil {
				b.Fatalf("Close: %v", err)
			}
			lastLeaf, lastValue = dirVLogSizes(b, dir)
		}
		b.ReportMetric(float64(lastLoc)/float64(totalDocs), "locator_B/row")
		b.ReportMetric(float64(lastBlk)/float64(totalDocs), "block_B/row")
		b.ReportMetric(float64(lastLeaf)/float64(totalDocs), "leaf_vlog_B/row")
		b.ReportMetric(float64(lastValue)/float64(totalDocs), "value_vlog_B/row")
		b.ReportMetric(float64(lastLeaf+lastValue)/float64(totalDocs), "total_vlog_B/row")
	})

	b.Run("V2_CompactU64_Clustered", func(b *testing.B) {
		var lastLeaf, lastValue, lastLoc, lastBlk int64
		for i := 0; i < b.N; i++ {
			dir := b.TempDir()
			opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
			opts.DisableBackgroundPrune = true
			opts.IndexOuterLeavesInValueLog = true
			d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
			if err != nil {
				b.Fatalf("Open: %v", err)
			}
			mgr := NewCollectionManager(d)
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "bench",
				Options: CollectionOptions{
					DocumentFormat:          DocumentFormatJSON,
					ColumnStore:             cfg,
					DataRootStoragePolicy:   RootStorageCompressed,
					IndexStateStoragePolicy: RootStorageCompressed,
				},
			}); err != nil {
				_ = cleanup()
				b.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("bench")
			if err != nil {
				_ = cleanup()
				b.Fatalf("OpenCollection: %v", err)
			}
			acct, err := ColumnRetainedSemanticStreamV1StorageAccountingFromJSONDocuments(*cfg, docs)
			if err != nil {
				_ = cleanup()
				b.Fatalf("accounting: %v", err)
			}
			lastLoc = acct.PrimaryLocatorBytes
			lastBlk = acct.BlockBytes
			if _, err := col.InsertBatch(ids, docs); err != nil {
				_ = cleanup()
				b.Fatalf("InsertBatch: %v", err)
			}
			if _, err := col.CompactStorage(context.Background(), CompactStorageOptions{SyncEachPhase: true}); err != nil {
				_ = cleanup()
				b.Fatalf("CompactStorage: %v", err)
			}
			if err := cleanup(); err != nil {
				b.Fatalf("Close: %v", err)
			}
			lastLeaf, lastValue = dirVLogSizes(b, dir)
		}
		b.ReportMetric(float64(lastLoc)/float64(totalDocs), "locator_B/row")
		b.ReportMetric(float64(lastBlk)/float64(totalDocs), "block_B/row")
		b.ReportMetric(float64(lastLeaf)/float64(totalDocs), "leaf_vlog_B/row")
		b.ReportMetric(float64(lastValue)/float64(totalDocs), "value_vlog_B/row")
		b.ReportMetric(float64(lastLeaf+lastValue)/float64(totalDocs), "total_vlog_B/row")
	})
}

func TestColumnRetainedSemanticStreamV1StoredBlockCodecsRoundTripAndReopen(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name        string
		compression ColumnStoreTypedColumnCompression
		wantMagic   []byte
	}{
		{name: "zstd", compression: ColumnStoreTypedColumnCompressionDefault, wantMagic: columnRetainedSemanticStreamV1BlockZSTDMagic},
		{name: "lz4", compression: ColumnStoreTypedColumnCompressionLZ4, wantMagic: columnRetainedSemanticStreamV1BlockLZ4Magic},
		{name: "snappy", compression: ColumnStoreTypedColumnCompressionSnappy, wantMagic: columnRetainedSemanticStreamV1BlockSnappyMagic},
		{name: "minlz", compression: TypedColumnCompressionMinLZ, wantMagic: columnRetainedSemanticStreamV1BlockMinLZMagic},
		{name: "none", compression: ColumnStoreTypedColumnCompressionNone, wantMagic: columnRetainedSemanticStreamV1BlockMagic},
	}

	ids, docs := makeHeterogeneousSemanticStreamDocs(512, 0)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			openDB := func() (*backenddb.DB, func() error, *Collection) {
				opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
				opts.DisableBackgroundPrune = true
				opts.IndexOuterLeavesInValueLog = true
				opts.ValueLog.PointerThreshold = 1
				d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
				if err != nil {
					t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
				}
				mgr := NewCollectionManager(d)
				col, err := mgr.OpenCollection("events")
				if err != nil {
					csCfg := semanticStreamV2TestConfig()
					csCfg.ProfileSupport = ColumnStoreProfileBenchmarkRelaxed
					csCfg.TypedColumnCompression = tc.compression
					if _, err := mgr.CreateCollection(&CollectionMeta{
						Name: "events",
						Options: CollectionOptions{
							DocumentFormat:          DocumentFormatJSON,
							ColumnStore:             csCfg,
							DataRootStoragePolicy:   RootStorageCompressed,
							IndexStateStoragePolicy: RootStorageCompressed,
						},
					}); err != nil {
						_ = cleanup()
						t.Fatalf("CreateCollection: %v", err)
					}
					col, err = mgr.OpenCollection("events")
					if err != nil {
						_ = cleanup()
						t.Fatalf("OpenCollection: %v", err)
					}
				}
				return d, cleanup, col
			}

			d, cleanup, col := openDB()
			if _, err := col.InsertBatch(ids, docs); err != nil {
				_ = cleanup()
				t.Fatalf("InsertBatch: %v", err)
			}

			// Verify the stored side-root block uses the requested codec magic.
			snap := d.AcquireSnapshot()
			catalog, err := col.catalogForSnapshot(snap)
			if err != nil {
				_ = snap.Close()
				_ = cleanup()
				t.Fatalf("catalogForSnapshot: %v", err)
			}
			it, err := collectionIteratorAtCatalogRoot(snap, catalog, collectionRetainedSemanticStreamRootName(catalog.meta.Name), nil, nil, false)
			if err != nil {
				_ = snap.Close()
				_ = cleanup()
				t.Fatalf("iterator: %v", err)
			}
			seenBlocks := 0
			for ; it.Valid(); it.Next() {
				val := it.ValueCopy(nil)
				if !bytes.HasPrefix(val, tc.wantMagic) {
					_ = it.Close()
					_ = snap.Close()
					_ = cleanup()
					t.Fatalf("codec %s stored block prefix=%q want %q", tc.name, val[:min(len(val), len(tc.wantMagic))], tc.wantMagic)
				}
				seenBlocks++
			}
			_ = it.Close()
			_ = snap.Close()
			if seenBlocks == 0 {
				_ = cleanup()
				t.Fatalf("expected at least 1 stored semantic-stream block")
			}

			if _, err := col.CompactStorage(ctx, CompactStorageOptions{SyncEachPhase: true}); err != nil {
				_ = cleanup()
				t.Fatalf("CompactStorage: %v", err)
			}
			if err := cleanup(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			// Reopen and verify lossless document reconstruction.
			_, cleanup, col = openDB()
			defer func() { _ = cleanup() }()
			for _, idx := range []int{0, 1, 63, 255, 511} {
				got, err := col.Get(ids[idx])
				if err != nil {
					t.Fatalf("Get(%d): %v", idx, err)
				}
				assertJSONEqualSemanticStream(t, ids[idx], got, docs[idx])
			}
		})
	}
}

func makeSemanticStreamV1ZSTDBenchBlock(tb testing.TB, rowCount int) (raw, stored []byte) {
	tb.Helper()
	_, docs := makeHeterogeneousSemanticStreamDocs(rowCount, 0)
	var err error
	raw, err = encodeColumnRetainedSemanticStreamV1RawBlock(docs)
	if err != nil {
		tb.Fatalf("encodeColumnRetainedSemanticStreamV1RawBlock: %v", err)
	}
	stored, err = encodeColumnRetainedSemanticStreamV1StoredBlock(raw)
	if err != nil {
		tb.Fatalf("encodeColumnRetainedSemanticStreamV1StoredBlock: %v", err)
	}
	if !bytes.HasPrefix(stored, columnRetainedSemanticStreamV1BlockZSTDMagic) {
		tb.Fatalf("expected ZSTD stored block magic, got %q", stored[:min(len(stored), len(columnRetainedSemanticStreamV1BlockZSTDMagic))])
	}
	return raw, stored
}

func TestDecodeColumnRetainedSemanticStreamV1StoredBlockZSTDPoolConcurrent(t *testing.T) {
	raw, stored := makeSemanticStreamV1ZSTDBenchBlock(t, 256)
	corrupt := append([]byte(nil), stored...)
	corrupt[len(corrupt)-1] ^= 0xFF
	corrupt[len(corrupt)-2] ^= 0xAA

	const workers = 12
	const iters = 24
	errCh := make(chan error, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				if (workerID+i)%7 == 0 {
					if _, err := decodeColumnRetainedSemanticStreamV1StoredBlock(corrupt); err == nil {
						errCh <- fmt.Errorf("worker %d iter %d: expected error on corrupt block", workerID, i)
						return
					}
				}
				got, err := decodeColumnRetainedSemanticStreamV1StoredBlock(stored)
				if err != nil {
					errCh <- fmt.Errorf("worker %d iter %d: decode valid block: %w", workerID, i, err)
					return
				}
				if !bytes.Equal(got, raw) {
					errCh <- fmt.Errorf("worker %d iter %d: decoded mismatch len=%d want=%d", workerID, i, len(got), len(raw))
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func BenchmarkDecodeColumnRetainedSemanticStreamV1StoredBlockZSTD(b *testing.B) {
	for _, rows := range []int{64, 512, 2048} {
		raw, stored := makeSemanticStreamV1ZSTDBenchBlock(b, rows)
		b.Run(fmt.Sprintf("rows=%d_raw=%dB", rows, len(raw)), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(raw)))
			for i := 0; i < b.N; i++ {
				got, err := decodeColumnRetainedSemanticStreamV1StoredBlock(stored)
				if err != nil {
					b.Fatalf("decode: %v", err)
				}
				if len(got) != len(raw) {
					b.Fatalf("len=%d want=%d", len(got), len(raw))
				}
			}
		})
	}
}
