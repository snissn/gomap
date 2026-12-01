package collections

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestColumnPrimaryRowLocatorRangeCodecRoundTrip(t *testing.T) {
	// 1. Uint64BE without prefix (Bluesky JSONBench shape).
	docsU64 := make([]columnWriteDocument, 32)
	for i := range docsU64 {
		id := make([]byte, 8)
		binary.BigEndian.PutUint64(id, uint64(1000+i))
		docsU64[i] = columnWriteDocument{ID: id}
	}
	plan := ColumnPublishPlan{
		Operation:             ColumnPublishOperationInsert,
		Rows:                  len(docsU64),
		AppliedCommandLSN:     77,
		UpdatedActiveManifest: ColumnManifestIdentity{Generation: 5},
	}
	r, first, last, ok := detectColumnPrimaryRowLocatorRange(plan, docsU64)
	if !ok {
		t.Fatalf("expected uint64BE range detection to succeed")
	}
	if r.CodecKind != columnPrimaryRowLocatorRangeCodecU64 || r.BaseNum != 1000 || r.RowCount != 32 {
		t.Fatalf("unexpected range: %+v", r)
	}
	if !bytes.Equal(first, docsU64[0].ID) || !bytes.Equal(last, docsU64[31].ID) {
		t.Fatalf("unexpected first/last keys")
	}
	enc := encodeColumnPrimaryRowLocatorRangeValue(r)
	dec, err := decodeColumnPrimaryRowLocatorRangeValue(enc)
	if err != nil {
		t.Fatalf("decode range: %v", err)
	}
	for i, doc := range docsU64 {
		ref, hit := dec.lookup(doc.ID)
		if !hit || ref.Generation != 5 || ref.RowIndex != i || ref.AppliedCommandLSN != 77 {
			t.Fatalf("row %d: hit=%v ref=%+v", i, hit, ref)
		}
	}
	var outside [8]byte
	binary.BigEndian.PutUint64(outside[:], 999)
	if _, hit := dec.lookup(outside[:]); hit {
		t.Fatalf("expected id 999 to miss")
	}
	binary.BigEndian.PutUint64(outside[:], 1032)
	if _, hit := dec.lookup(outside[:]); hit {
		t.Fatalf("expected id 1032 to miss")
	}

	// 2. Fixed-width zero-padded decimal with prefix.
	docsDec := make([]columnWriteDocument, 24)
	for i := range docsDec {
		docsDec[i] = columnWriteDocument{ID: []byte(fmt.Sprintf("evt-%06d", 50+i))}
	}
	planDec := ColumnPublishPlan{
		Operation:             ColumnPublishOperationInsert,
		Rows:                  len(docsDec),
		AppliedCommandLSN:     99,
		UpdatedActiveManifest: ColumnManifestIdentity{Generation: 9},
	}
	rDec, _, _, ok := detectColumnPrimaryRowLocatorRange(planDec, docsDec)
	if !ok {
		t.Fatalf("expected decimal range detection to succeed")
	}
	if rDec.CodecKind != columnPrimaryRowLocatorRangeCodecDec || string(rDec.Prefix) != "evt-" || rDec.Width != 6 || rDec.BaseNum != 50 {
		t.Fatalf("unexpected decimal range: %+v", rDec)
	}
	decDec, err := decodeColumnPrimaryRowLocatorRangeValue(encodeColumnPrimaryRowLocatorRangeValue(rDec))
	if err != nil {
		t.Fatalf("decode decimal range: %v", err)
	}
	for i, doc := range docsDec {
		ref, hit := decDec.lookup(doc.ID)
		if !hit || ref.Generation != 9 || ref.RowIndex != i {
			t.Fatalf("decimal row %d: hit=%v ref=%+v", i, hit, ref)
		}
	}
	if _, hit := decDec.lookup([]byte("evt-000049")); hit {
		t.Fatalf("expected evt-000049 to miss")
	}
	if _, hit := decDec.lookup([]byte("evt-000074")); hit {
		t.Fatalf("expected evt-000074 to miss")
	}

	// 3. Non-contiguous gap falls back to CRL1 (ok == false).
	docsGap := append([]columnWriteDocument(nil), docsU64...)
	gapID := make([]byte, 8)
	binary.BigEndian.PutUint64(gapID, 2000)
	docsGap[15].ID = gapID
	if _, _, _, ok := detectColumnPrimaryRowLocatorRange(plan, docsGap); ok {
		t.Fatalf("expected gap batch to reject range encoding")
	}
}

func countLocatorRootEntries(t *testing.T, col *Collection) (total int, ranges int, tombstones int) {
	t.Helper()
	view, err := col.OpenCollectionReadView()
	if err != nil {
		t.Fatalf("OpenCollectionReadView: %v", err)
	}
	defer func() { _ = view.Close() }()
	rootID := view.catalog.rootID(collectionColumnRowLocatorRootName(view.catalog.meta.Name))
	if rootID == 0 {
		return 0, 0, 0
	}
	it, err := view.snapshot.IteratorAtRoot(rootID, nil, nil)
	if err != nil {
		t.Fatalf("IteratorAtRoot: %v", err)
	}
	defer func() { _ = it.Close() }()
	for ; it.Valid(); it.Next() {
		if it.IsDeleted() {
			continue
		}
		total++
		if isColumnPrimaryRowLocatorRangeKey(it.UnsafeKey()) {
			ranges++
		} else if isColumnPrimaryRowLocatorTombstoneValue(it.UnsafeValue()) {
			tombstones++
		}
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	return total, ranges, tombstones
}

func TestColumnPrimaryRowLocatorRangeEndToEndAndCompaction(t *testing.T) {
	ctx := context.Background()
	// Create 4 contiguous batches of 20 rows each (80 rows total -> exercises grouped lookup >= 64!).
	batches := make([][]columnPhysicalJSONBenchParityEventP0, 4)
	allIDs := make([][]byte, 0, 80)
	for b := 0; b < 4; b++ {
		batch := make([]columnPhysicalJSONBenchParityEventP0, 20)
		for r := 0; r < 20; r++ {
			idx := b*20 + r + 1
			id := fmt.Sprintf("evt-%04d", idx)
			allIDs = append(allIDs, []byte(id))
			batch[r] = columnPhysicalJSONBenchParityEventP0{
				ID:         id,
				Kind:       "commit",
				Operation:  "create",
				Collection: "app.bsky.feed.post",
				Did:        fmt.Sprintf("did:plc:user%02d", idx%4),
				TimeUS:     int64(1732200000000000 + idx*1000),
			}
		}
		batches[b] = batch
	}
	_, _, col, closeFn := openTypedColumnLatestVisibleFixture1953(t, typedColumnQ2ClickHouseSortKey1950(), batches)
	defer closeFn()

	// Verify locator root has ONLY 4 CRLR entries (not 80 CRL1 entries!).
	total, ranges, tombstones := countLocatorRootEntries(t, col)
	if total != 4 || ranges != 4 || tombstones != 0 {
		t.Fatalf("expected 4 CRLR entries only, got total=%d ranges=%d tombstones=%d", total, ranges, tombstones)
	}

	// Verify grouped lookup (>= 64 IDs) resolves every row accurately.
	view, err := col.OpenCollectionReadView()
	if err != nil {
		t.Fatalf("OpenCollectionReadView: %v", err)
	}
	resp, err := view.LookupDocumentRowRefsByID(allIDs, DocumentFetchOptions{})
	if err != nil {
		t.Fatalf("LookupDocumentRowRefsByID: %v", err)
	}
	for i, res := range resp.Results {
		if !res.Found {
			t.Fatalf("row %d not found in grouped lookup", i)
		}
		if res.RowRef.RowIndex != i%20 {
			t.Fatalf("row %d: got RowIndex=%d want %d", i, res.RowRef.RowIndex, i%20)
		}
	}
	if err := view.Close(); err != nil {
		t.Fatalf("close view: %v", err)
	}

	// Run #6006 insert-only merge compaction into 1 merged part (80 rows).
	stats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts:   true,
		TargetMergedPartRows:   100,
		TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact: %v", err)
	}
	if !stats.Compacted || stats.RowsCompacted != 80 {
		t.Fatalf("unexpected compaction stats: %+v", stats)
	}

	// Verify 4 superseded CRLR entries were deleted and replaced by 1 merged CRLR entry!
	total, ranges, tombstones = countLocatorRootEntries(t, col)
	if total != 1 || ranges != 1 || tombstones != 0 {
		t.Fatalf("after merge: expected 1 CRLR entry only, got total=%d ranges=%d tombstones=%d", total, ranges, tombstones)
	}

	// Verify point lookup after merge.
	for i, id := range allIDs {
		got, err := col.Get(id)
		if err != nil {
			t.Fatalf("Get(%s) after merge: %v", string(id), err)
		}
		want := fmt.Sprintf(`"did:plc:user%02d"`, (i+1)%4)
		if !bytes.Contains(got, []byte(want)) {
			t.Fatalf("Get(%s): body=%q missing %q", string(id), string(got), want)
		}
	}

	// Update row 10 (exact CRL1 shadows CRLR) and Delete row 20 (CRLD shadows CRLR).
	id10 := allIDs[10]
	id20 := allIDs[20]
	if _, _, err := col.Update(id10, func([]byte) ([]byte, bool, error) {
		return []byte(`{"kind":"commit","operation":"update","collection":"app.bsky.feed.post","did":"did:plc:updated","time_us":1732200999999999}`), true, nil
	}); err != nil {
		t.Fatalf("Update row 10: %v", err)
	}
	if err := col.Delete(id20); err != nil {
		t.Fatalf("Delete row 20: %v", err)
	}
	total, ranges, tombstones = countLocatorRootEntries(t, col)
	if ranges != 1 || tombstones != 1 {
		t.Fatalf("expected 1 range + 1 tombstone, got total=%d ranges=%d tombstones=%d", total, ranges, tombstones)
	}

	got10, err := col.Get(id10)
	if err != nil || !bytes.Contains(got10, []byte(`"did:plc:updated"`)) {
		t.Fatalf("Get(10): body=%q err=%v", string(got10), err)
	}
	if got20, err := col.Get(id20); err != nil || got20 != nil {
		t.Fatalf("Get(20) after delete: expected (nil, nil), got body=%q err=%v", string(got20), err)
	}

	// Grouped lookup must see updated row 10 and missing row 20.
	view2, err := col.OpenCollectionReadView()
	if err != nil {
		t.Fatalf("OpenCollectionReadView 2: %v", err)
	}
	resp2, err := view2.LookupDocumentRowRefsByID(allIDs, DocumentFetchOptions{})
	if err != nil {
		t.Fatalf("LookupDocumentRowRefsByID 2: %v", err)
	}
	if resp2.Results[20].Found {
		t.Fatalf("expected deleted row 20 to be missing in grouped lookup")
	}
	if !resp2.Results[10].Found || resp2.Results[10].RowRef.RowIndex != 0 {
		t.Fatalf("expected updated row 10 to point to new generation row 0, got %+v", resp2.Results[10])
	}
	if err := view2.Close(); err != nil {
		t.Fatalf("close view 2: %v", err)
	}

	// Re-insert row 20 (overwrites CRLD tombstone with exact CRL1).
	if _, err := col.Insert(id20, []byte(`{"kind":"commit","operation":"create","collection":"app.bsky.feed.post","did":"did:plc:reinserted","time_us":1732200888888888}`)); err != nil {
		t.Fatalf("re-insert row 20: %v", err)
	}
	got20, err := col.Get(id20)
	if err != nil || !bytes.Contains(got20, []byte(`"did:plc:reinserted"`)) {
		t.Fatalf("Get(20) after reinsert: body=%q err=%v", string(got20), err)
	}
}

func TestColumnPrimaryRowLocatorRangePreparedInsert(t *testing.T) {
	dir := t.TempDir()
	enableColumnRetainedPlacementCommandWAL(t, dir)
	d := openColumnRetainedPlacementDB(t, dir, backenddb.Options{})
	defer func() { _ = d.Close() }()
	col := createColumnRetainedSemanticStreamCollection(t, d, "events")

	for batchIdx := 0; batchIdx < 2; batchIdx++ {
		ids := make([][]byte, 32)
		docs := make([][]byte, 32)
		for i := 0; i < 32; i++ {
			n := uint64(batchIdx*32 + i)
			id := make([]byte, 8)
			binary.BigEndian.PutUint64(id, n)
			ids[i] = id
			docs[i] = []byte(fmt.Sprintf(`{"row_id":%d,"kind":"k%d"}`, n, n%4))
		}
		prepared, err := col.PrepareInsertBatchOwned(ids, docs, preparedInsertTestRequestLimit)
		if err != nil {
			t.Fatalf("PrepareInsertBatchOwned batch %d: %v", batchIdx, err)
		}
		if _, err := prepared.Commit(); err != nil {
			t.Fatalf("Commit batch %d: %v", batchIdx, err)
		}
	}

	total, ranges, tombstones := countLocatorRootEntries(t, col)
	if total != 2 || ranges != 2 || tombstones != 0 {
		t.Fatalf("prepared insert: expected 2 CRLR entries only, got total=%d ranges=%d tombstones=%d", total, ranges, tombstones)
	}

	// Verify point lookup on row 0 and row 63.
	for _, n := range []uint64{0, 31, 32, 63} {
		var id [8]byte
		binary.BigEndian.PutUint64(id[:], n)
		got, err := col.Get(id[:])
		if err != nil {
			t.Fatalf("Get(%d): %v", n, err)
		}
		want := fmt.Sprintf(`"row_id":%d`, n)
		if !bytes.Contains(got, []byte(want)) {
			t.Fatalf("Get(%d): body=%q missing %q", n, string(got), want)
		}
	}
}

func TestColumnPrimaryRowLocatorRangeBinaryIDCollision(t *testing.T) {
	dir := t.TempDir()
	enableColumnRetainedPlacementCommandWAL(t, dir)
	d := openColumnRetainedPlacementDB(t, dir, backenddb.Options{})
	defer func() { _ = d.Close() }()
	col := createColumnRetainedSemanticStreamCollection(t, d, "events")

	// 1. Insert contiguous batch of uint64BE IDs 0..31 -> emits 1 CRLR entry at prefix || uint64BE(31).
	ids := make([][]byte, 32)
	docs := make([][]byte, 32)
	for i := 0; i < 32; i++ {
		id := make([]byte, 8)
		binary.BigEndian.PutUint64(id, uint64(i))
		ids[i] = id
		docs[i] = []byte(fmt.Sprintf(`{"row_id":%d,"kind":"orig"}`, i))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch 0..31: %v", err)
	}
	total, ranges, _ := countLocatorRootEntries(t, col)
	if total != 1 || ranges != 1 {
		t.Fatalf("expected 1 CRLR entry before collision, got total=%d ranges=%d", total, ranges)
	}

	// 2. Insert a document whose binary ID literally equals the CRLR key for batch 0..31!
	collidingID := encodeColumnPrimaryRowLocatorRangeKey(ids[31])
	// Before insertion, Get(collidingID) must return nil, nil (not decode error).
	if got, err := col.Get(collidingID); err != nil || got != nil {
		t.Fatalf("Get(collidingID) before insert: got=%q err=%v", string(got), err)
	}
	if _, err := col.Insert(collidingID, []byte(`{"row_id":999,"kind":"colliding"}`)); err != nil {
		t.Fatalf("Insert(collidingID): %v", err)
	}

	// 3. Both the colliding doc AND every original doc 0..31 must fetch cleanly!
	gotColliding, err := col.Get(collidingID)
	if err != nil || !bytes.Contains(gotColliding, []byte(`"colliding"`)) {
		t.Fatalf("Get(collidingID) after insert: got=%q err=%v", string(gotColliding), err)
	}
	for i := 0; i < 32; i++ {
		got, err := col.Get(ids[i])
		if err != nil || !bytes.Contains(got, []byte(fmt.Sprintf(`"row_id":%d`, i))) {
			t.Fatalf("Get(%d) after collision: got=%q err=%v", i, string(got), err)
		}
	}

	// 4. Reverse order: insert a doc at prefix || uint64BE(63) BEFORE inserting contiguous 32..63.
	ids2 := make([][]byte, 32)
	docs2 := make([][]byte, 32)
	for i := 0; i < 32; i++ {
		id := make([]byte, 8)
		binary.BigEndian.PutUint64(id, uint64(32+i))
		ids2[i] = id
		docs2[i] = []byte(fmt.Sprintf(`{"row_id":%d,"kind":"batch2"}`, 32+i))
	}
	preExisting := encodeColumnPrimaryRowLocatorRangeKey(ids2[31])
	if _, err := col.Insert(preExisting, []byte(`{"row_id":888,"kind":"preexisting"}`)); err != nil {
		t.Fatalf("Insert(preExisting): %v", err)
	}
	if _, err := col.InsertBatch(ids2, docs2); err != nil {
		t.Fatalf("InsertBatch 32..63: %v", err)
	}
	gotPre, err := col.Get(preExisting)
	if err != nil || !bytes.Contains(gotPre, []byte(`"preexisting"`)) {
		t.Fatalf("Get(preExisting) after batch2: got=%q err=%v", string(gotPre), err)
	}
	for i := 0; i < 32; i++ {
		got, err := col.Get(ids2[i])
		if err != nil || !bytes.Contains(got, []byte(fmt.Sprintf(`"row_id":%d`, 32+i))) {
			t.Fatalf("Get(%d) after batch2: got=%q err=%v", 32+i, string(got), err)
		}
	}
}
