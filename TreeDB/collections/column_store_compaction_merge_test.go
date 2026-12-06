package collections

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"sync/atomic"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

func TestColumnStoreCompactMergesInsertOnlyPartsBoundedMemory(t *testing.T) {
	// Create 6 small insert-only batches (2 rows each = 12 rows total) and merge
	// them in bounded windows of 4 rows -> 3 merged generations.
	batches := make([][]columnPhysicalJSONBenchParityEventP0, 6)
	expectedIDs := make([]string, 0, 12)
	for b := 0; b < 6; b++ {
		batch := make([]columnPhysicalJSONBenchParityEventP0, 2)
		for r := 0; r < 2; r++ {
			idx := b*2 + r + 1
			id := fmt.Sprintf("evt-%04d", idx)
			expectedIDs = append(expectedIDs, id)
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
	_, d, col, closeFn := openTypedColumnLatestVisibleFixture1953(t, typedColumnQ2ClickHouseSortKey1950(), batches)
	defer closeFn()

	// Without MergeInsertOnlyParts, insert-only compaction is a no-op.
	noopStats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{})
	if err != nil {
		t.Fatalf("noop ColumnStoreCompact: %v", err)
	}
	if noopStats.Compacted {
		t.Fatalf("expected noop compaction without MergeInsertOnlyParts, got %+v", noopStats)
	}

	// With MergeInsertOnlyParts and TargetMergedPartRows=4, 6 batches (2 rows each)
	// merge into 3 generations (4 rows each) with ZSTD declared-column compression.
	stats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
		MergeInsertOnlyParts:   true,
		TargetMergedPartRows:   4,
		TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
	})
	if err != nil {
		t.Fatalf("MergeInsertOnlyParts ColumnStoreCompact: %v", err)
	}
	if !stats.Compacted {
		t.Fatalf("expected Compacted=true, got %+v", stats)
	}
	if stats.RowsCompacted != 12 {
		t.Fatalf("RowsCompacted=%d want 12", stats.RowsCompacted)
	}
	if stats.ManifestRecordsAfter >= stats.ManifestRecordsBefore {
		t.Fatalf("expected fewer manifest records after merge: before=%d after=%d", stats.ManifestRecordsBefore, stats.ManifestRecordsAfter)
	}

	// Verify point lookup reconstruction for every merged row.
	for _, id := range expectedIDs {
		doc, err := col.Get([]byte(id))
		if err != nil {
			t.Fatalf("Get(%s) after insert-only merge: %v", id, err)
		}
		if len(doc) == 0 {
			t.Fatalf("Get(%s) returned empty document", id)
		}
	}

	// Verify ColumnAssetRewrite + ColumnAssetGC reclaim superseded small parts cleanly.
	rwStats, err := col.ColumnAssetRewrite(context.Background(), ColumnAssetRewriteOptions{CandidateRefs: stats.SupersededRefs})
	if err != nil {
		t.Fatalf("ColumnAssetRewrite: %v", err)
	}
	advanceColumnAssetDurableFallbackM15C(t, d)
	allSuperseded := append(append([]ColumnAssetRef(nil), stats.SupersededRefs...), rwStats.SupersededRefs...)
	if rootpublication.StableRelativeNamespaceSupported() {
		gcStats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{CandidateRefs: allSuperseded})
		if err != nil {
			t.Fatalf("ColumnAssetGC: %v", err)
		}
		if gcStats.SegmentsDeleted < 1 || gcStats.BytesDeleted == 0 {
			t.Fatalf("expected GC to delete superseded segment, got %+v", gcStats)
		}
	} else {
		dryStats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{DryRun: true, CandidateRefs: allSuperseded})
		if err != nil {
			t.Fatalf("ColumnAssetGC dry-run: %v", err)
		}
		if dryStats.SegmentsEligible < 1 || dryStats.BytesEligible == 0 {
			t.Fatalf("expected dry-run GC to identify eligible superseded segments, got %+v", dryStats)
		}
		if gcStats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{CandidateRefs: allSuperseded}); !errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) || gcStats.SegmentsDeleted != 0 {
			t.Fatalf("destructive ColumnAssetGC without stable relative namespace stats=%+v err=%v want ErrNamespacePersistenceUnsupported", gcStats, err)
		}
	}

	// Re-verify point lookups after rewrite + GC.
	for _, id := range expectedIDs {
		doc, err := col.Get([]byte(id))
		if err != nil || len(doc) == 0 {
			t.Fatalf("Get(%s) after rewrite+GC: len=%d err=%v", id, len(doc), err)
		}
	}

	// Verify query-ready preparation succeeds over the merged ZSTD generations.
	if typedcolumn.QueryReadyGenerationFileOpenSupported() {
		prep, err := col.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{})
		if err != nil {
			t.Fatalf("PrepareQueryReadyColumnGeneration after merge: %v", err)
		}
		defer func() { _ = prep.Close() }()
		if prep.Stats().SourceParts != 3 {
			t.Fatalf("expected 3 merged source parts in query-ready prep, got %d", prep.Stats().SourceParts)
		}
	}

	// Verify post-merge DeleteBatch works cleanly over merged generations.
	deleted, err := col.DeleteBatch([][]byte{[]byte("evt-0009")})
	if err != nil || deleted != 1 {
		t.Fatalf("DeleteBatch(evt-0009) after merge: deleted=%d err=%v", deleted, err)
	}
	doc, err := col.Get([]byte("evt-0009"))
	if err != nil || len(doc) != 0 {
		t.Fatalf("Get(evt-0009) after delete: len=%d err=%v", len(doc), err)
	}
}

func TestPlanInsertOnlyMergeWindowsSkipsOversizedForceRecompress(t *testing.T) {
	val, err := encodeColumnManifestPartRecord(ColumnPreparedAsset{
		PartRole: ColumnManifestPartRoleBase,
		Rows:     500000,
		Bytes:    64,
		Reason:   string(ColumnPublishOperationInsert),
		Ref:      ColumnAssetRef{Namespace: "test", Kind: ColumnAssetKindTCS1PartImage, Generation: 1, PartID: 1, FileID: 1, Length: 64, Checksum: 1},
	})
	if err != nil {
		t.Fatalf("encodeColumnManifestPartRecord: %v", err)
	}
	rec := columnManifestRecord{
		key:   append([]byte(nil), columnManifestPartRecordPrefixBytes...),
		value: val,
	}
	windows, hasMut, err := planInsertOnlyCompactionMergeWindows([]columnManifestRecord{rec}, 128000, true)
	if err != nil {
		t.Fatalf("planInsertOnlyCompactionMergeWindows: %v", err)
	}
	if hasMut {
		t.Fatalf("unexpected hasMutation=true")
	}
	if len(windows) != 0 {
		t.Fatalf("expected oversized 500k generation to be skipped under targetRows=128k, got windows=%v", windows)
	}
}

func TestColumnStoreCompactInsertOnlyMergeRetriesOnConcurrentVacuum(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum not supported on windows")
	}
	batches := make([][]columnPhysicalJSONBenchParityEventP0, 6)
	expectedIDs := make([]string, 0, 24)
	for b := 0; b < 6; b++ {
		batch := make([]columnPhysicalJSONBenchParityEventP0, 4)
		for r := 0; r < 4; r++ {
			idx := b*4 + r + 1
			id := fmt.Sprintf("vac-evt-%04d", idx)
			expectedIDs = append(expectedIDs, id)
			batch[r] = columnPhysicalJSONBenchParityEventP0{
				ID:         id,
				Kind:       "commit",
				Operation:  "create",
				Collection: "app.bsky.feed.post",
				Did:        fmt.Sprintf("did:plc:vac%02d", idx%5),
				TimeUS:     int64(1732200000000000 + idx*1000),
			}
		}
		batches[b] = batch
	}
	_, d, col, closeFn := openTypedColumnLatestVisibleFixture1953(t, typedColumnQ2ClickHouseSortKey1950(), batches)
	defer closeFn()
	live := flattenColumnPhysicalEvents1950(batches)

	if err := d.Checkpoint(); err != nil {
		t.Fatalf("pre-compaction checkpoint: %v", err)
	}
	registry := d.StableResourceIdentityPinRegistry()
	baselinePins := registry.ActivePins()

	// Trigger VacuumIndexOnline on the first prepare call (forcing a root
	// relocation during window 1's publish) and on the third prepare call
	// (during window 2's publish, after window 1 has allocated new pages) and
	// verify insert-only merge retries cleanly and converges with 100% row parity.
	var prepareCalls atomic.Int32
	var vacuumTriggers atomic.Int32
	restoreHook := setColumnStoreCompactionAfterPrepareTestHook(func(_ ColumnPublishPreparedAssets) error {
		call := prepareCalls.Add(1)
		if call == 1 || call == 3 {
			vacuumTriggers.Add(1)
			return d.VacuumIndexOnline(context.Background())
		}
		return nil
	})
	defer restoreHook()

	stats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
		MergeInsertOnlyParts:   true,
		TargetMergedPartRows:   8,
		MaxWindowsPerCommit:    1,
		TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact(MergeInsertOnlyParts) after concurrent vacuum: %v", err)
	}
	if got := vacuumTriggers.Load(); got != 2 {
		t.Fatalf("vacuumTriggers=%d want 2", got)
	}
	// 3 windows + 2 retried attempts = 5 prepare calls.
	if got := prepareCalls.Load(); got != 5 {
		t.Fatalf("prepareCalls=%d want 5 (3 windows + 2 retries)", got)
	}
	if !stats.Compacted || stats.RowsCompacted != len(live) || stats.RowsScanned != len(live) {
		t.Fatalf("unexpected compaction stats=%+v want Compacted=true RowsCompacted=%d", stats, len(live))
	}

	// Verify 100% row parity via point lookup, document scan, and physical query.
	for _, id := range expectedIDs {
		doc, err := col.Get([]byte(id))
		if err != nil || len(doc) == 0 {
			t.Fatalf("Get(%s) after retried insert-only merge: len=%d err=%v", id, len(doc), err)
		}
	}
	assertColumnStoreCompactionDocumentsReconstruct1953(t, col, live)
	q2, err := col.RunColumnPhysicalQuery(typedColumnQ2Request1950())
	if err != nil {
		t.Fatalf("RunColumnPhysicalQuery after retried merge: %v", err)
	}
	if got, want := columnPhysicalJSONBenchQ2CountsP0(q2.Groups), columnPhysicalJSONBenchQ2ReferenceCountsP0(live); !columnPhysicalJSONBenchQ2CountsEqualP0(got, want) {
		t.Fatalf("q2 counts=%v want %v", got, want)
	}

	// Verify zero leaked pins from the failed/retried publish attempts.
	// Each published asset is held by the visible closure and (after checkpoint)
	// the durable closure; failed attempts must have released all of their pins.
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("post-compaction checkpoint: %v", err)
	}
	maxExpectedPins := baselinePins + 2*uint64(stats.AssetsPublished)
	if got := registry.ActivePins(); got > maxExpectedPins {
		t.Fatalf("possible leaked stable pins after retried merge: active=%d maxExpected=%d (baseline=%d published=%d)", got, maxExpectedPins, baselinePins, stats.AssetsPublished)
	}
}

func TestColumnStoreCompactInsertOnlyMergeExhaustsVacuumRetries(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum not supported on windows")
	}
	batches := make([][]columnPhysicalJSONBenchParityEventP0, 4)
	for b := 0; b < 4; b++ {
		batches[b] = []columnPhysicalJSONBenchParityEventP0{
			{
				ID:         fmt.Sprintf("exhaust-%02d-a", b),
				Kind:       "commit",
				Operation:  "create",
				Collection: "app.bsky.feed.post",
				Did:        "did:plc:exhaust",
				TimeUS:     int64(1732200000000000 + b*2000),
			},
			{
				ID:         fmt.Sprintf("exhaust-%02d-b", b),
				Kind:       "commit",
				Operation:  "create",
				Collection: "app.bsky.feed.post",
				Did:        "did:plc:exhaust",
				TimeUS:     int64(1732200000000000 + b*2000 + 1000),
			},
		}
	}
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "events", Options: CollectionOptions{ColumnStore: typedColumnSortKeyConfig1948(typedColumnQ2ClickHouseSortKey1950())}}); err != nil {
		t.Fatalf("CreateCollection(events): %v", err)
	}
	col, err := mgr.OpenCollection("events")
	if err != nil {
		t.Fatalf("OpenCollection(events): %v", err)
	}
	for _, batch := range batches {
		ids := make([][]byte, len(batch))
		docs := make([][]byte, len(batch))
		for i, ev := range batch {
			ids[i] = []byte(ev.ID)
			docs[i] = typedColumnEventDocument1953(ev)
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
	}

	if err := d.Checkpoint(); err != nil {
		t.Fatalf("pre-compaction checkpoint: %v", err)
	}
	registry := d.StableResourceIdentityPinRegistry()
	baselineIdentities := registry.ActiveIdentities()
	baselinePins := registry.ActivePins()

	var prepareCalls atomic.Int32
	restoreHook := setColumnStoreCompactionAfterPrepareTestHook(func(_ ColumnPublishPreparedAssets) error {
		call := prepareCalls.Add(1)
		// Create a new collection sorting before "events" and insert a doc so
		// VacuumIndexOnline relocates "events" root page IDs on every attempt.
		name := fmt.Sprintf("a_churn_%02d", call)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: name}); err != nil {
			return err
		}
		cCol, err := mgr.OpenCollection(name)
		if err != nil {
			return err
		}
		if _, err := cCol.Insert([]byte("k"), []byte(`{"v":1}`)); err != nil {
			return err
		}
		if err := d.Checkpoint(); err != nil {
			return err
		}
		return d.VacuumIndexOnline(context.Background())
	})
	defer restoreHook()

	_, err = col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
		TargetMergedPartRows: 8,
	})
	if !errors.Is(err, ErrConcurrentMutation) {
		t.Fatalf("ColumnStoreCompact error=%v want ErrConcurrentMutation", err)
	}
	wantCalls := int32(maxInsertOnlyMergePublishRetries + 1)
	if got := prepareCalls.Load(); got != wantCalls {
		t.Fatalf("prepareCalls=%d want %d", got, wantCalls)
	}
	if got := registry.ActiveIdentities(); got != baselineIdentities {
		t.Fatalf("stable identities leaked after exhausted retries: active=%d want baseline=%d (pins=%d baselinePins=%d)", got, baselineIdentities, registry.ActivePins(), baselinePins)
	}
}

func TestMaterializeInsertOnlyWindowRowsParallelMatchesSerial(t *testing.T) {
	const numBatches = 12
	const rowsPerBatch = 16
	batches := make([][]columnPhysicalJSONBenchParityEventP0, numBatches)
	for b := 0; b < numBatches; b++ {
		batch := make([]columnPhysicalJSONBenchParityEventP0, rowsPerBatch)
		for r := 0; r < rowsPerBatch; r++ {
			idx := b*rowsPerBatch + r + 1
			batch[r] = columnPhysicalJSONBenchParityEventP0{
				ID:         fmt.Sprintf("par-evt-%05d", idx),
				Kind:       "commit",
				Operation:  "create",
				Collection: fmt.Sprintf("app.bsky.feed.col%d", idx%3),
				Did:        fmt.Sprintf("did:plc:user%03d", idx%17),
				TimeUS:     int64(1732200000000000 + idx*1000),
			}
		}
		batches[b] = batch
	}
	_, _, col, closeFn := openTypedColumnLatestVisibleFixture1953(t, typedColumnQ2ClickHouseSortKey1950(), batches)
	defer closeFn()

	ctx := context.Background()
	state, closeState, err := col.loadColumnStoreCompactionState(ctx)
	if err != nil {
		t.Fatalf("loadColumnStoreCompactionState: %v", err)
	}
	defer closeState()

	genSet := make(map[uint64]struct{}, numBatches)
	for _, rec := range state.records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			t.Fatalf("decodeColumnManifestPartRecord: %v", err)
		}
		if part.AssetRef.Kind == ColumnAssetKindTCS1PartImage && part.Rows > 0 {
			genSet[part.AssetRef.Generation] = struct{}{}
		}
	}
	if len(genSet) != numBatches {
		t.Fatalf("genSet=%d want %d", len(genSet), numBatches)
	}

	prevProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prevProcs)
	serialRows, serialBytes, err := col.materializeInsertOnlyWindowRows(ctx, state, genSet, ColumnAssetReadIntegrityVerify)
	if err != nil {
		t.Fatalf("serial materializeInsertOnlyWindowRows: %v", err)
	}

	parallelProcs := prevProcs
	if parallelProcs < 4 {
		parallelProcs = 4
	}
	runtime.GOMAXPROCS(parallelProcs)
	parallelRows, parallelBytes, err := col.materializeInsertOnlyWindowRows(ctx, state, genSet, ColumnAssetReadIntegrityVerify)
	if err != nil {
		t.Fatalf("parallel materializeInsertOnlyWindowRows: %v", err)
	}

	if parallelBytes != serialBytes {
		t.Fatalf("parallelBytes=%d want serialBytes=%d", parallelBytes, serialBytes)
	}
	if len(parallelRows) != len(serialRows) || len(parallelRows) != numBatches*rowsPerBatch {
		t.Fatalf("parallelRows=%d serialRows=%d want %d", len(parallelRows), len(serialRows), numBatches*rowsPerBatch)
	}
	for i := range serialRows {
		if !bytes.Equal(parallelRows[i].ID, serialRows[i].ID) {
			t.Fatalf("row %d ID mismatch: parallel=%q serial=%q", i, parallelRows[i].ID, serialRows[i].ID)
		}
		if !reflect.DeepEqual(parallelRows[i].Values, serialRows[i].Values) {
			t.Fatalf("row %d Values mismatch:\nparallel=%+v\nserial=%+v", i, parallelRows[i].Values, serialRows[i].Values)
		}
	}

	// Verify context cancellation in parallel mode.
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := col.materializeInsertOnlyWindowRows(cancelCtx, state, genSet, ColumnAssetReadIntegrityVerify); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled parallel materializeInsertOnlyWindowRows err=%v want context.Canceled", err)
	}
}

func TestColumnStoreCompactInsertOnlyMergeSkipsAlreadyZSTDGenerations(t *testing.T) {
	makeBatch := func(batchStart, count int) []columnPhysicalJSONBenchParityEventP0 {
		batch := make([]columnPhysicalJSONBenchParityEventP0, count)
		for i := 0; i < count; i++ {
			idx := batchStart + i + 1
			batch[i] = columnPhysicalJSONBenchParityEventP0{
				ID:         fmt.Sprintf("zstd-skip-%04d", idx),
				Kind:       "commit",
				Operation:  "create",
				Collection: "app.bsky.feed.post",
				Did:        fmt.Sprintf("did:plc:zstd%02d", idx%4),
				TimeUS:     int64(1732200000000000 + idx*1000),
			}
		}
		return batch
	}

	batches := [][]columnPhysicalJSONBenchParityEventP0{
		makeBatch(0, 4),
		makeBatch(4, 4),
		makeBatch(8, 4),
		makeBatch(12, 4),
	}
	_, _, col, closeFn := openTypedColumnLatestVisibleFixture1953(t, typedColumnQ2ClickHouseSortKey1950(), batches)
	defer closeFn()

	opts := ColumnStoreCompactOptions{
		MergeInsertOnlyParts:   true,
		TargetMergedPartRows:   8,
		TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
	}

	// Pass 1: merges 4x4=16 rows into two 8-row ZSTD generations.
	s1, err := col.ColumnStoreCompact(context.Background(), opts)
	if err != nil {
		t.Fatalf("pass 1 ColumnStoreCompact: %v", err)
	}
	if !s1.Compacted || s1.RowsCompacted != 16 {
		t.Fatalf("pass 1 stats=%+v want Compacted=true RowsCompacted=16", s1)
	}

	// Pass 2: immediate repeat must be a complete no-op (no O(N^2) re-compaction).
	s2, err := col.ColumnStoreCompact(context.Background(), opts)
	if err != nil {
		t.Fatalf("pass 2 ColumnStoreCompact: %v", err)
	}
	if s2.Compacted || s2.RowsCompacted != 0 || s2.RowsScanned != 0 {
		t.Fatalf("pass 2 re-compacted already-ZSTD generations: stats=%+v", s2)
	}

	// Append 2 more small batches (4 rows each = 8 new rows).
	extraBatches := [][]columnPhysicalJSONBenchParityEventP0{
		makeBatch(16, 4),
		makeBatch(20, 4),
	}
	for _, b := range extraBatches {
		ids := make([][]byte, len(b))
		docs := make([][]byte, len(b))
		for i, ev := range b {
			ids[i] = []byte(ev.ID)
			docs[i] = typedColumnEventDocument1953(ev)
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(extra): %v", err)
		}
	}

	// Pass 3: must compact ONLY the 8 newly appended rows, leaving the two
	// already-merged 8-row ZSTD generations untouched.
	s3, err := col.ColumnStoreCompact(context.Background(), opts)
	if err != nil {
		t.Fatalf("pass 3 ColumnStoreCompact: %v", err)
	}
	if !s3.Compacted || s3.RowsCompacted != 8 || s3.RowsScanned != 8 {
		t.Fatalf("pass 3 stats=%+v want Compacted=true RowsCompacted=8 RowsScanned=8", s3)
	}

	// Pass 4: immediate repeat is again a no-op.
	s4, err := col.ColumnStoreCompact(context.Background(), opts)
	if err != nil {
		t.Fatalf("pass 4 ColumnStoreCompact: %v", err)
	}
	if s4.Compacted || s4.RowsCompacted != 0 || s4.RowsScanned != 0 {
		t.Fatalf("pass 4 re-compacted already-ZSTD generations: stats=%+v", s4)
	}

	allEvents := flattenColumnPhysicalEvents1950(append(batches, extraBatches...))
	assertColumnStoreCompactionDocumentsReconstruct1953(t, col, allEvents)
}

func BenchmarkMaterializeInsertOnlyWindowRows(b *testing.B) {
	const numBatches = 16
	const rowsPerBatch = 1000
	batches := make([][]columnPhysicalJSONBenchParityEventP0, numBatches)
	for batchIdx := 0; batchIdx < numBatches; batchIdx++ {
		batch := make([]columnPhysicalJSONBenchParityEventP0, rowsPerBatch)
		for r := 0; r < rowsPerBatch; r++ {
			idx := batchIdx*rowsPerBatch + r + 1
			batch[r] = columnPhysicalJSONBenchParityEventP0{
				ID:         fmt.Sprintf("bench-evt-%06d", idx),
				Kind:       "commit",
				Operation:  "create",
				Collection: fmt.Sprintf("app.bsky.feed.col%d", idx%4),
				Did:        fmt.Sprintf("did:plc:benchuser%04d", idx%128),
				TimeUS:     int64(1732200000000000 + idx*1000),
			}
		}
		batches[batchIdx] = batch
	}
	_, _, col, closeFn := openTypedColumnLatestVisibleFixture1953(b, typedColumnQ2ClickHouseSortKey1950(), batches)
	defer closeFn()

	ctx := context.Background()
	state, closeState, err := col.loadColumnStoreCompactionState(ctx)
	if err != nil {
		b.Fatalf("loadColumnStoreCompactionState: %v", err)
	}
	defer closeState()

	genSet := make(map[uint64]struct{}, numBatches)
	for _, rec := range state.records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			b.Fatalf("decodeColumnManifestPartRecord: %v", err)
		}
		if part.AssetRef.Kind == ColumnAssetKindTCS1PartImage && part.Rows > 0 {
			genSet[part.AssetRef.Generation] = struct{}{}
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, _, err := col.materializeInsertOnlyWindowRows(ctx, state, genSet, ColumnAssetReadIntegrityVerify)
		if err != nil {
			b.Fatalf("materializeInsertOnlyWindowRows: %v", err)
		}
		if len(rows) != numBatches*rowsPerBatch {
			b.Fatalf("rows=%d want %d", len(rows), numBatches*rowsPerBatch)
		}
	}
}

func BenchmarkColumnStoreCompactInsertOnlyMerge(b *testing.B) {
	const numBatches = 16
	const rowsPerBatch = 1000
	batches := make([][]columnPhysicalJSONBenchParityEventP0, numBatches)
	for batchIdx := 0; batchIdx < numBatches; batchIdx++ {
		batch := make([]columnPhysicalJSONBenchParityEventP0, rowsPerBatch)
		for r := 0; r < rowsPerBatch; r++ {
			idx := batchIdx*rowsPerBatch + r + 1
			batch[r] = columnPhysicalJSONBenchParityEventP0{
				ID:         fmt.Sprintf("merge-evt-%06d", idx),
				Kind:       "commit",
				Operation:  "create",
				Collection: fmt.Sprintf("app.bsky.feed.col%d", idx%4),
				Did:        fmt.Sprintf("did:plc:mergeuser%04d", idx%128),
				TimeUS:     int64(1732200000000000 + idx*1000),
			}
		}
		batches[batchIdx] = batch
	}

	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		_, _, col, closeFn := openTypedColumnLatestVisibleFixture1953(b, typedColumnQ2ClickHouseSortKey1950(), batches)
		b.StartTimer()
		stats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
			MergeInsertOnlyParts:   true,
			TargetMergedPartRows:   numBatches * rowsPerBatch,
			TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
		})
		b.StopTimer()
		closeFn()
		if err != nil {
			b.Fatalf("ColumnStoreCompact: %v", err)
		}
		if !stats.Compacted || stats.RowsCompacted != numBatches*rowsPerBatch {
			b.Fatalf("unexpected stats=%+v", stats)
		}
	}
}

func TestColumnStoreCompactInsertOnlyMergeMultiWindowBatchedWave(t *testing.T) {
	makeFixture := func(t *testing.T) (*backenddb.DB, *Collection, []columnPhysicalJSONBenchParityEventP0, []string, func()) {
		t.Helper()
		const numBatches = 24
		const rowsPerBatch = 4
		batches := make([][]columnPhysicalJSONBenchParityEventP0, numBatches)
		expectedIDs := make([]string, 0, numBatches*rowsPerBatch)
		for b := 0; b < numBatches; b++ {
			batch := make([]columnPhysicalJSONBenchParityEventP0, rowsPerBatch)
			for r := 0; r < rowsPerBatch; r++ {
				idx := b*rowsPerBatch + r + 1
				id := fmt.Sprintf("wave-evt-%05d", idx)
				expectedIDs = append(expectedIDs, id)
				batch[r] = columnPhysicalJSONBenchParityEventP0{
					ID:         id,
					Kind:       "commit",
					Operation:  "create",
					Collection: fmt.Sprintf("app.bsky.feed.col%d", idx%3),
					Did:        fmt.Sprintf("did:plc:waveuser%03d", idx%11),
					TimeUS:     int64(1732200000000000 + idx*1000),
				}
			}
			batches[b] = batch
		}
		_, d, col, closeFn := openTypedColumnLatestVisibleFixture1953(t, typedColumnQ2ClickHouseSortKey1950(), batches)
		return d, col, flattenColumnPhysicalEvents1950(batches), expectedIDs, closeFn
	}

	t.Run("SingleWave6Windows", func(t *testing.T) {
		d, col, live, expectedIDs, closeFn := makeFixture(t)
		defer closeFn()

		// 24 batches x 4 rows = 96 rows -> 6 windows of 16 rows committed in 1 single wave.
		stats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
			MergeInsertOnlyParts:   true,
			TargetMergedPartRows:   16,
			TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
		})
		if err != nil {
			t.Fatalf("ColumnStoreCompact: %v", err)
		}
		if !stats.Compacted || stats.RowsCompacted != len(live) || stats.Commits != 1 {
			t.Fatalf("stats=%+v want Compacted=true RowsCompacted=%d Commits=1", stats, len(live))
		}
		if stats.ManifestRecordsAfter >= stats.ManifestRecordsBefore {
			t.Fatalf("expected fewer manifest records: before=%d after=%d", stats.ManifestRecordsBefore, stats.ManifestRecordsAfter)
		}
		for _, id := range expectedIDs {
			doc, err := col.Get([]byte(id))
			if err != nil || len(doc) == 0 {
				t.Fatalf("Get(%s) after batched wave merge: len=%d err=%v", id, len(doc), err)
			}
		}
		assertColumnStoreCompactionDocumentsReconstruct1953(t, col, live)
		q2, err := col.RunColumnPhysicalQuery(typedColumnQ2Request1950())
		if err != nil {
			t.Fatalf("RunColumnPhysicalQuery: %v", err)
		}
		if got, want := columnPhysicalJSONBenchQ2CountsP0(q2.Groups), columnPhysicalJSONBenchQ2ReferenceCountsP0(live); !columnPhysicalJSONBenchQ2CountsEqualP0(got, want) {
			t.Fatalf("q2 counts=%v want %v", got, want)
		}

		// Verify GC reclaims superseded segments and data remains readable.
		rwStats, err := col.ColumnAssetRewrite(context.Background(), ColumnAssetRewriteOptions{CandidateRefs: stats.SupersededRefs})
		if err != nil {
			t.Fatalf("ColumnAssetRewrite: %v", err)
		}
		advanceColumnAssetDurableFallbackM15C(t, d)
		allSuperseded := append(append([]ColumnAssetRef(nil), stats.SupersededRefs...), rwStats.SupersededRefs...)
		if rootpublication.StableRelativeNamespaceSupported() {
			gcStats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{CandidateRefs: allSuperseded})
			if err != nil {
				t.Fatalf("ColumnAssetGC: %v", err)
			}
			if gcStats.SegmentsDeleted < 1 || gcStats.BytesDeleted == 0 {
				t.Fatalf("expected GC to delete superseded segments, got %+v", gcStats)
			}
		}
		for _, id := range expectedIDs {
			doc, err := col.Get([]byte(id))
			if err != nil || len(doc) == 0 {
				t.Fatalf("Get(%s) after GC: len=%d err=%v", id, len(doc), err)
			}
		}
	})

	t.Run("MultiWaveSplit", func(t *testing.T) {
		_, col, live, expectedIDs, closeFn := makeFixture(t)
		defer closeFn()

		// 6 windows with MaxWindowsPerCommit=2 -> 3 commit waves.
		stats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
			MergeInsertOnlyParts:   true,
			TargetMergedPartRows:   16,
			MaxWindowsPerCommit:    2,
			TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
		})
		if err != nil {
			t.Fatalf("ColumnStoreCompact: %v", err)
		}
		if !stats.Compacted || stats.RowsCompacted != len(live) || stats.Commits != 3 {
			t.Fatalf("stats=%+v want Compacted=true RowsCompacted=%d Commits=3", stats, len(live))
		}
		for _, id := range expectedIDs {
			doc, err := col.Get([]byte(id))
			if err != nil || len(doc) == 0 {
				t.Fatalf("Get(%s) after multi-wave merge: len=%d err=%v", id, len(doc), err)
			}
		}
		assertColumnStoreCompactionDocumentsReconstruct1953(t, col, live)
	})
}

func TestColumnStoreCompactInsertOnlyMergeBatchedWaveRetriesAfterConcurrentVacuum(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum not supported on windows")
	}
	const numBatches = 12
	const rowsPerBatch = 4
	batches := make([][]columnPhysicalJSONBenchParityEventP0, numBatches)
	expectedIDs := make([]string, 0, numBatches*rowsPerBatch)
	for b := 0; b < numBatches; b++ {
		batch := make([]columnPhysicalJSONBenchParityEventP0, rowsPerBatch)
		for r := 0; r < rowsPerBatch; r++ {
			idx := b*rowsPerBatch + r + 1
			id := fmt.Sprintf("wvac-evt-%05d", idx)
			expectedIDs = append(expectedIDs, id)
			batch[r] = columnPhysicalJSONBenchParityEventP0{
				ID:         id,
				Kind:       "commit",
				Operation:  "create",
				Collection: fmt.Sprintf("app.bsky.feed.col%d", idx%3),
				Did:        fmt.Sprintf("did:plc:wvacuser%02d", idx%7),
				TimeUS:     int64(1732200000000000 + idx*1000),
			}
		}
		batches[b] = batch
	}
	live := flattenColumnPhysicalEvents1950(batches)
	_, d, col, closeFn := openTypedColumnLatestVisibleFixture1953(t, typedColumnQ2ClickHouseSortKey1950(), batches)
	defer closeFn()

	if err := d.Checkpoint(); err != nil {
		t.Fatalf("pre-compaction checkpoint: %v", err)
	}
	registry := d.StableResourceIdentityPinRegistry()
	baselinePins := registry.ActivePins()

	var prepareCalls atomic.Int32
	var vacuumTriggers atomic.Int32
	restoreHook := setColumnStoreCompactionAfterPrepareTestHook(func(_ ColumnPublishPreparedAssets) error {
		if prepareCalls.Add(1) == 1 {
			vacuumTriggers.Add(1)
			return d.VacuumIndexOnline(context.Background())
		}
		return nil
	})
	defer restoreHook()

	// 12 batches x 4 rows = 48 rows -> 3 windows of 16 rows in 1 batched wave.
	stats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
		MergeInsertOnlyParts:   true,
		TargetMergedPartRows:   16,
		TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact batched wave retry: %v", err)
	}
	if got := vacuumTriggers.Load(); got != 1 {
		t.Fatalf("vacuumTriggers=%d want 1", got)
	}
	if got := prepareCalls.Load(); got != 2 {
		t.Fatalf("prepareCalls=%d want 2 (1 initial + 1 retry)", got)
	}
	if !stats.Compacted || stats.Commits != 1 || stats.RowsCompacted != len(live) {
		t.Fatalf("stats=%+v want Compacted=true Commits=1 RowsCompacted=%d", stats, len(live))
	}
	for _, id := range expectedIDs {
		doc, err := col.Get([]byte(id))
		if err != nil || len(doc) == 0 {
			t.Fatalf("Get(%s) after retried wave merge: len=%d err=%v", id, len(doc), err)
		}
	}
	assertColumnStoreCompactionDocumentsReconstruct1953(t, col, live)
	q2, err := col.RunColumnPhysicalQuery(typedColumnQ2Request1950())
	if err != nil {
		t.Fatalf("RunColumnPhysicalQuery: %v", err)
	}
	if got, want := columnPhysicalJSONBenchQ2CountsP0(q2.Groups), columnPhysicalJSONBenchQ2ReferenceCountsP0(live); !columnPhysicalJSONBenchQ2CountsEqualP0(got, want) {
		t.Fatalf("q2 counts=%v want %v", got, want)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("post-compaction checkpoint: %v", err)
	}
	maxExpectedPins := baselinePins + 2*uint64(stats.AssetsPublished)
	if got := registry.ActivePins(); got > maxExpectedPins {
		t.Fatalf("possible leaked stable pins after retried wave merge: active=%d maxExpected=%d", got, maxExpectedPins)
	}
}

func TestInsertBatchColumnStoreOverlappedPrepParity(t *testing.T) {
	const batchRows = 1280
	ids := make([][]byte, batchRows)
	docs := make([][]byte, batchRows)
	events := make([]columnPhysicalJSONBenchParityEventP0, batchRows)
	for i := 0; i < batchRows; i++ {
		ev := columnPhysicalJSONBenchParityEventP0{
			ID:         fmt.Sprintf("ovl-evt-%06d", i+1),
			Kind:       "commit",
			Operation:  "create",
			Collection: fmt.Sprintf("app.bsky.feed.col%d", i%4),
			Did:        fmt.Sprintf("did:plc:ovluser%03d", i%64),
			TimeUS:     int64(1732200000000000 + i*1000),
		}
		events[i] = ev
		ids[i] = []byte(ev.ID)
		docs[i] = typedColumnEventDocument1953(ev)
	}

	runWithProcs := func(t *testing.T, procs int) (map[string]columnPhysicalJSONBenchQ2CountP0, CollectionInsertStats) {
		t.Helper()
		prev := runtime.GOMAXPROCS(procs)
		defer runtime.GOMAXPROCS(prev)

		dir := t.TempDir()
		if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
			t.Fatalf("SaveFormatConfig: %v", err)
		}
		d, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		cfg := typedColumnSortKeyConfig1948(typedColumnQ2ClickHouseSortKey1950())
		cfg.RetainedPayload = ColumnRetainedPayloadNonColumn
		cfg.RetainedPayloadEncoding = ColumnRetainedPayloadEncodingSemanticStreamV1
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "events", Options: CollectionOptions{ColumnStore: cfg}}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("events")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(procs=%d): %v", procs, err)
		}
		stats := col.LastInsertStats()
		if stats.RetainedPayloadPrepare <= 0 {
			t.Fatalf("procs=%d: expected RetainedPayloadPrepare > 0, got %+v", procs, stats)
		}
		if stats.ColumnPublishAssetPreparation <= 0 {
			t.Fatalf("procs=%d: expected ColumnPublishAssetPreparation > 0, got %+v", procs, stats)
		}
		for _, idx := range []int{0, batchRows / 2, batchRows - 1} {
			gotDoc, err := col.Get(ids[idx])
			if err != nil || len(gotDoc) == 0 {
				t.Fatalf("procs=%d Get(%s): len=%d err=%v", procs, ids[idx], len(gotDoc), err)
			}
		}
		q2, err := col.RunColumnPhysicalQuery(typedColumnQ2Request1950())
		if err != nil {
			t.Fatalf("procs=%d RunColumnPhysicalQuery: %v", procs, err)
		}
		return columnPhysicalJSONBenchQ2CountsP0(q2.Groups), stats
	}

	serialCounts, _ := runWithProcs(t, 1)
	parallelProcs := runtime.NumCPU()
	if parallelProcs < 2 {
		parallelProcs = 2
	}
	parallelCounts, _ := runWithProcs(t, parallelProcs)
	want := columnPhysicalJSONBenchQ2ReferenceCountsP0(events)
	if !columnPhysicalJSONBenchQ2CountsEqualP0(serialCounts, want) {
		t.Fatalf("serial q2 counts=%v want %v", serialCounts, want)
	}
	if !columnPhysicalJSONBenchQ2CountsEqualP0(parallelCounts, want) {
		t.Fatalf("parallel q2 counts=%v want %v", parallelCounts, want)
	}
}

func BenchmarkColumnStoreCompactInsertOnlyMergeBatchedVsSingleWindow(b *testing.B) {
	const numBatches = 32
	const rowsPerBatch = 512
	batches := make([][]columnPhysicalJSONBenchParityEventP0, numBatches)
	for batchIdx := 0; batchIdx < numBatches; batchIdx++ {
		batch := make([]columnPhysicalJSONBenchParityEventP0, rowsPerBatch)
		for r := 0; r < rowsPerBatch; r++ {
			idx := batchIdx*rowsPerBatch + r + 1
			batch[r] = columnPhysicalJSONBenchParityEventP0{
				ID:         fmt.Sprintf("bwave-evt-%06d", idx),
				Kind:       "commit",
				Operation:  "create",
				Collection: fmt.Sprintf("app.bsky.feed.col%d", idx%4),
				Did:        fmt.Sprintf("did:plc:bwaveuser%04d", idx%128),
				TimeUS:     int64(1732200000000000 + idx*1000),
			}
		}
		batches[batchIdx] = batch
	}
	for _, tc := range []struct {
		name                string
		maxWindowsPerCommit int
	}{
		{name: "SingleWindowPerCommit", maxWindowsPerCommit: 1},
		{name: "BatchedWave32", maxWindowsPerCommit: DefaultMaxInsertOnlyMergeWindowsPerCommit},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var totalCommits int64
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				_, _, col, closeFn := openTypedColumnLatestVisibleFixture1953(b, typedColumnQ2ClickHouseSortKey1950(), batches)
				b.StartTimer()
				stats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
					MergeInsertOnlyParts:   true,
					TargetMergedPartRows:   2048,
					MaxWindowsPerCommit:    tc.maxWindowsPerCommit,
					TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
				})
				b.StopTimer()
				closeFn()
				if err != nil {
					b.Fatalf("ColumnStoreCompact: %v", err)
				}
				if !stats.Compacted || stats.RowsCompacted != numBatches*rowsPerBatch {
					b.Fatalf("unexpected stats=%+v", stats)
				}
				totalCommits += int64(stats.Commits)
			}
			b.ReportMetric(float64(totalCommits)/float64(b.N), "commits/op")
		})
	}
}

func openTypedSemanticStreamEventsCollection(tb testing.TB) (*backenddb.DB, *Collection) {
	tb.Helper()
	dir := tb.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		tb.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		tb.Fatalf("Open: %v", err)
	}
	mgr := NewCollectionManager(d)
	cfg := typedColumnSortKeyConfig1948(typedColumnQ2ClickHouseSortKey1950())
	cfg.RetainedPayload = ColumnRetainedPayloadNonColumn
	cfg.RetainedPayloadEncoding = ColumnRetainedPayloadEncodingSemanticStreamV1
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "events", Options: CollectionOptions{ColumnStore: cfg}}); err != nil {
		_ = d.Close()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("events")
	if err != nil {
		_ = d.Close()
		tb.Fatalf("OpenCollection: %v", err)
	}
	return d, col
}

func BenchmarkInsertBatchColumnStoreSemanticStreamOverlapped(b *testing.B) {
	const batchRows = 8192
	ids := make([][]byte, batchRows)
	docs := make([][]byte, batchRows)
	for i := 0; i < batchRows; i++ {
		ev := columnPhysicalJSONBenchParityEventP0{
			ID:         fmt.Sprintf("ibench-evt-%06d", i+1),
			Kind:       "commit",
			Operation:  "create",
			Collection: fmt.Sprintf("app.bsky.feed.col%d", i%4),
			Did:        fmt.Sprintf("did:plc:ibenchuser%04d", i%256),
			TimeUS:     int64(1732200000000000 + i*1000),
		}
		ids[i] = []byte(ev.ID)
		docs[i] = typedColumnEventDocument1953(ev)
	}
	defaultProcs := runtime.GOMAXPROCS(0)
	for _, procs := range []int{1, defaultProcs} {
		if procs < 1 {
			continue
		}
		b.Run(fmt.Sprintf("GOMAXPROCS_%d", procs), func(b *testing.B) {
			prev := runtime.GOMAXPROCS(procs)
			defer runtime.GOMAXPROCS(prev)
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				d, col := openTypedSemanticStreamEventsCollection(b)
				b.StartTimer()
				_, err := col.InsertBatch(ids, docs)
				b.StopTimer()
				_ = d.Close()
				if err != nil {
					b.Fatalf("InsertBatch: %v", err)
				}
			}
			b.ReportMetric(float64(batchRows*b.N)/b.Elapsed().Seconds(), "docs/s")
		})
	}
}

func TestInsertBatchTypedStorageSemanticStreamSinglePassDeclaredRows(t *testing.T) {
	prev := runtime.GOMAXPROCS(2)
	defer runtime.GOMAXPROCS(prev)

	d, col := openTypedSemanticStreamEventsCollection(t)
	defer func() { _ = d.Close() }()

	const batchRows = 256
	ids := make([][]byte, batchRows)
	docs := make([][]byte, batchRows)
	for i := 0; i < batchRows; i++ {
		ev := columnPhysicalJSONBenchParityEventP0{
			ID:         fmt.Sprintf("sp-evt-%06d", i+1),
			Kind:       "commit",
			Operation:  "create",
			Collection: fmt.Sprintf("app.bsky.feed.col%d", i%4),
			Did:        fmt.Sprintf("did:plc:spuser%04d", i%32),
			TimeUS:     int64(1732200000000000 + i*1000),
		}
		ids[i] = []byte(ev.ID)
		docs[i] = typedColumnEventDocument1953(ev)
	}

	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	stats := col.LastInsertStats()
	if stats.RetainedPayloadDeclaredRows != batchRows {
		t.Fatalf("RetainedPayloadDeclaredRows=%d want %d", stats.RetainedPayloadDeclaredRows, batchRows)
	}
	if stats.ColumnPublishRows != batchRows {
		t.Fatalf("ColumnPublishRows=%d want %d", stats.ColumnPublishRows, batchRows)
	}

	for i := 0; i < batchRows; i++ {
		got, err := col.Get(ids[i])
		if err != nil {
			t.Fatalf("Get(%q): %v", ids[i], err)
		}
		var wantObj, gotObj any
		if err := json.Unmarshal(docs[i], &wantObj); err != nil {
			t.Fatalf("Unmarshal want[%d]: %v", i, err)
		}
		if err := json.Unmarshal(got, &gotObj); err != nil {
			t.Fatalf("Unmarshal got[%d]: %v", i, err)
		}
		if !reflect.DeepEqual(wantObj, gotObj) {
			t.Fatalf("row %d round-trip mismatch:\n got=%s\nwant=%s", i, got, docs[i])
		}
	}

	// Verify invalid JSON in a subsequent batch fails cleanly without mutating collection state.
	if _, err := col.InsertBatch([][]byte{[]byte("sp-evt-bad")}, [][]byte{[]byte("{invalid")}); err == nil {
		t.Fatalf("expected invalid JSON InsertBatch to fail")
	}
	if got, err := col.Get([]byte("sp-evt-bad")); err != nil || got != nil {
		t.Fatalf("Get(sp-evt-bad) got=%q err=%v want nil, nil", got, err)
	}
}

func TestMaterializeInsertOnlyWindowRowsDenseIDRangeParity(t *testing.T) {
	const numBatches = 4
	const rowsPerBatch = 512
	const totalRows = numBatches * rowsPerBatch

	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	cfg := typedColumnSortKeyConfig1948(typedColumnQ2ClickHouseSortKey1950())
	cfg.Columns = append(cfg.Columns, ColumnStoreColumn{
		Name:      "is_reply",
		Path:      "is_reply",
		ValueType: ColumnStoreValueBool,
		Nullable:  true,
		Owner:     TypedStorageOwnerColumnPart,
	})
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "events_dense_parity", Options: CollectionOptions{ColumnStore: cfg}}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("events_dense_parity")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	for batchIdx := 0; batchIdx < numBatches; batchIdx++ {
		ids := make([][]byte, rowsPerBatch)
		docs := make([][]byte, rowsPerBatch)
		base := uint64(batchIdx * rowsPerBatch)
		for r := 0; r < rowsPerBatch; r++ {
			id := make([]byte, 8)
			binary.BigEndian.PutUint64(id, base+uint64(r))
			ids[r] = id
			idx := int(base) + r
			switch idx % 3 {
			case 0:
				docs[r] = []byte(fmt.Sprintf(
					`{"time_us":%d,"kind":"commit","operation":"create","collection":"app.bsky.feed.col%d","did":"did:plc:user%04d","is_reply":%t}`,
					1732200000000000+idx*1000, idx%4, idx%37, idx%2 == 0,
				))
			case 1:
				docs[r] = []byte(fmt.Sprintf(
					`{"time_us":%d,"kind":"commit","operation":"create","collection":"app.bsky.feed.col%d","did":"did:plc:user%04d","is_reply":null}`,
					1732200000000000+idx*1000, idx%4, idx%37,
				))
			case 2:
				docs[r] = []byte(fmt.Sprintf(
					`{"time_us":%d,"kind":"commit","operation":"create","collection":"app.bsky.feed.col%d","did":"did:plc:user%04d"}`,
					1732200000000000+idx*1000, idx%4, idx%37,
				))
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(%d): %v", batchIdx, err)
		}
	}

	ctx := context.Background()
	state, closeState, err := col.loadColumnStoreCompactionState(ctx)
	if err != nil {
		t.Fatalf("loadColumnStoreCompactionState: %v", err)
	}
	defer closeState()

	genSet := make(map[uint64]struct{}, numBatches)
	for _, rec := range state.records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			t.Fatalf("decodeColumnManifestPartRecord: %v", err)
		}
		if part.AssetRef.Kind == ColumnAssetKindTCS1PartImage && part.Rows > 0 {
			genSet[part.AssetRef.Generation] = struct{}{}
		}
	}
	if len(genSet) != numBatches {
		t.Fatalf("genSet=%d want %d", len(genSet), numBatches)
	}

	prevProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prevProcs)
	serialRows, serialBytes, err := col.materializeInsertOnlyWindowRows(ctx, state, genSet, ColumnAssetReadIntegrityVerify)
	if err != nil {
		t.Fatalf("serial materializeInsertOnlyWindowRows: %v", err)
	}

	parallelProcs := prevProcs
	if parallelProcs < 4 {
		parallelProcs = 4
	}
	runtime.GOMAXPROCS(parallelProcs)
	parallelRows, parallelBytes, err := col.materializeInsertOnlyWindowRows(ctx, state, genSet, ColumnAssetReadIntegrityVerify)
	if err != nil {
		t.Fatalf("parallel materializeInsertOnlyWindowRows: %v", err)
	}

	if parallelBytes != serialBytes {
		t.Fatalf("parallelBytes=%d want serialBytes=%d", parallelBytes, serialBytes)
	}
	if len(serialRows) != totalRows || len(parallelRows) != totalRows {
		t.Fatalf("serialRows=%d parallelRows=%d want %d", len(serialRows), len(parallelRows), totalRows)
	}
	for i := 0; i < totalRows; i++ {
		wantID := make([]byte, 8)
		binary.BigEndian.PutUint64(wantID, uint64(i))
		if !bytes.Equal(serialRows[i].ID, wantID) || !bytes.Equal(parallelRows[i].ID, wantID) {
			t.Fatalf("row %d ID mismatch: serial=%x parallel=%x want=%x", i, serialRows[i].ID, parallelRows[i].ID, wantID)
		}
		if !reflect.DeepEqual(parallelRows[i].Values, serialRows[i].Values) {
			t.Fatalf("row %d Values mismatch:\nparallel=%+v\nserial=%+v", i, parallelRows[i].Values, serialRows[i].Values)
		}
		// Verify nullable bool column (last column) matches present/null/omitted semantics.
		isReply := serialRows[i].Values[len(serialRows[i].Values)-1]
		switch i % 3 {
		case 0:
			if !isReply.Present || isReply.Null || isReply.Bool != (i%2 == 0) {
				t.Fatalf("row %d is_reply=%+v want present=%v", i, isReply, i%2 == 0)
			}
		case 1:
			if !isReply.Present || !isReply.Null {
				t.Fatalf("row %d is_reply=%+v want explicit null", i, isReply)
			}
		case 2:
			if isReply.Present || !isReply.Null {
				t.Fatalf("row %d is_reply=%+v want omitted default", i, isReply)
			}
		}
	}

	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := col.materializeInsertOnlyWindowRows(cancelCtx, state, genSet, ColumnAssetReadIntegrityVerify); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled materializeInsertOnlyWindowRows err=%v want context.Canceled", err)
	}
}

func BenchmarkInsertOnlyWindowMaterializeDenseIDRange(b *testing.B) {
	const numBatches = 8
	const rowsPerBatch = 16384
	const totalRows = numBatches * rowsPerBatch

	dir := b.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		b.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	cfg := typedColumnSortKeyConfig1948(typedColumnQ2ClickHouseSortKey1950())
	cfg.Columns = append(cfg.Columns, ColumnStoreColumn{
		Name:      "is_reply",
		Path:      "is_reply",
		ValueType: ColumnStoreValueBool,
		Nullable:  true,
		Owner:     TypedStorageOwnerColumnPart,
	})
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "events_dense", Options: CollectionOptions{ColumnStore: cfg}}); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("events_dense")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}

	ids := make([][]byte, rowsPerBatch)
	docs := make([][]byte, rowsPerBatch)
	for batchIdx := 0; batchIdx < numBatches; batchIdx++ {
		base := uint64(batchIdx * rowsPerBatch)
		for r := 0; r < rowsPerBatch; r++ {
			id := make([]byte, 8)
			binary.BigEndian.PutUint64(id, base+uint64(r))
			ids[r] = id
			idx := int(base) + r
			docs[r] = []byte(fmt.Sprintf(
				`{"time_us":%d,"kind":"commit","operation":"create","collection":"app.bsky.feed.col%d","did":"did:plc:user%04d","is_reply":%t}`,
				1732200000000000+idx*1000,
				idx%4,
				idx%512,
				idx%2 == 0,
			))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch(%d): %v", batchIdx, err)
		}
	}

	ctx := context.Background()
	state, closeState, err := col.loadColumnStoreCompactionState(ctx)
	if err != nil {
		b.Fatalf("loadColumnStoreCompactionState: %v", err)
	}
	defer closeState()

	genSet := make(map[uint64]struct{}, numBatches)
	for _, rec := range state.records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			b.Fatalf("decodeColumnManifestPartRecord: %v", err)
		}
		if part.AssetRef.Kind == ColumnAssetKindTCS1PartImage && part.Rows > 0 {
			genSet[part.AssetRef.Generation] = struct{}{}
		}
	}
	if len(genSet) != numBatches {
		b.Fatalf("genSet=%d want %d", len(genSet), numBatches)
	}

	defaultProcs := runtime.GOMAXPROCS(0)
	for _, procs := range []int{1, defaultProcs} {
		if procs < 1 {
			continue
		}
		b.Run(fmt.Sprintf("GOMAXPROCS_%d", procs), func(b *testing.B) {
			prev := runtime.GOMAXPROCS(procs)
			defer runtime.GOMAXPROCS(prev)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rows, slabs, _, err := col.materializeInsertOnlyWindowRowsWithSlabs(ctx, state, genSet, ColumnAssetReadIntegrityVerify)
				if err != nil {
					b.Fatalf("materializeInsertOnlyWindowRowsWithSlabs: %v", err)
				}
				if len(rows) != totalRows {
					b.Fatalf("rows=%d want %d", len(rows), totalRows)
				}
				releaseColumnDeclaredValueSlabs(slabs)
			}
			b.ReportMetric(float64(totalRows*b.N)/b.Elapsed().Seconds(), "rows/s")
		})
	}
}
