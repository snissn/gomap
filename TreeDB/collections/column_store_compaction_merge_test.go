package collections

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"runtime"
	"sort"
	"strings"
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

func loadTypedCompactionStateForTest(tb testing.TB, col *Collection, ctx context.Context) (columnStoreCompactionState, func()) {
	tb.Helper()
	state, closeState, err := col.loadColumnStoreCompactionState(ctx)
	if err != nil {
		tb.Fatalf("loadColumnStoreCompactionState: %v", err)
	}
	return state, closeState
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
	state, closeState := loadTypedCompactionStateForTest(b, col, ctx)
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
	return openTypedEventsCollection(tb, "events", true, false)
}

func openTypedEventsCollection(tb testing.TB, name string, semanticStream bool, withExtraBool bool) (*backenddb.DB, *Collection) {
	tb.Helper()
	return openTypedEventsCollectionAtDir(tb, tb.TempDir(), name, semanticStream, withExtraBool)
}

func openTypedEventsCollectionAtDir(tb testing.TB, dir, name string, semanticStream bool, withExtraBool bool) (*backenddb.DB, *Collection) {
	tb.Helper()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		tb.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		tb.Fatalf("Open: %v", err)
	}
	mgr := NewCollectionManager(d)
	cfg := typedColumnSortKeyConfig1948(typedColumnQ2ClickHouseSortKey1950())
	if semanticStream {
		cfg.RetainedPayload = ColumnRetainedPayloadNonColumn
		cfg.RetainedPayloadEncoding = ColumnRetainedPayloadEncodingSemanticStreamV1
	}
	if withExtraBool {
		extra := cfg.Columns[0]
		extra.Name = "is_reply"
		extra.Path = "is_reply"
		extra.ValueType = "bool"
		extra.Nullable = true
		extra.Owner = TypedStorageOwnerColumnPart
		cfg.Columns = append(cfg.Columns, extra)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: name, Options: CollectionOptions{ColumnStore: cfg}}); err != nil {
		_ = d.Close()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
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

	d, col := openTypedEventsCollection(t, "events_dense_parity", false, true)
	defer func() { _ = d.Close() }()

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
	state, closeState := loadTypedCompactionStateForTest(t, col, ctx)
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

	d, col := openTypedEventsCollection(b, "events_dense", false, true)
	defer func() { _ = d.Close() }()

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
	state, closeState := loadTypedCompactionStateForTest(b, col, ctx)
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

func TestDetectHostMemoryBytes(t *testing.T) {
	// Unit-test /proc/meminfo parsing directly without requiring /proc to be mounted.
	cases := []struct {
		name  string
		input string
		want  int64
	}{
		{
			name:  "ValidMemTotal",
			input: "MemFree: 1024 kB\nMemTotal:       32768000 kB\nBuffers: 512 kB\n",
			want:  32768000 * 1024,
		},
		{
			name:  "MissingMemTotal",
			input: "MemFree: 1024 kB\nBuffers: 512 kB\n",
			want:  0,
		},
		{
			name:  "InvalidValue",
			input: "MemTotal: invalid kB\n",
			want:  0,
		},
		{
			name:  "NonPositiveValue",
			input: "MemTotal: 0 kB\n",
			want:  0,
		},
		{
			name:  "OverflowClampsToMaxInt64",
			input: fmt.Sprintf("MemTotal: %d kB\n", int64(math.MaxInt64)),
			want:  math.MaxInt64,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := parseProcMeminfoTotalBytes(strings.NewReader(tc.input)); got != tc.want {
				t.Fatalf("parseProcMeminfoTotalBytes=%d want %d", got, tc.want)
			}
		})
	}

	got := detectHostMemoryBytes()
	if got < 0 {
		t.Fatalf("detectHostMemoryBytes()=%d want >= 0 on %s", got, runtime.GOOS)
	}
	if _, err := os.Stat("/proc/meminfo"); err == nil && got <= 0 {
		t.Fatalf("detectHostMemoryBytes()=%d want > 0 when /proc/meminfo is present", got)
	}
}

func TestResolveInsertOnlyMergeWindowBudgetAndWorkers(t *testing.T) {
	// Explicit budget bypasses the auto 256 MiB floor.
	if got := resolveInsertOnlyMergeWindowMemoryBudgetBytesWithInputs(1<<20, 128<<30, 64<<30); got != 1<<20 {
		t.Fatalf("explicit budget=%d want %d", got, 1<<20)
	}
	// Auto budget: min(host/4, gomemlimit/3).
	if got := resolveInsertOnlyMergeWindowMemoryBudgetBytesWithInputs(0, 128<<30, 100<<30); got != 32<<30 {
		t.Fatalf("128GiB host + 100GiB GOMEMLIMIT budget=%d want %d", got, int64(32<<30))
	}
	if got := resolveInsertOnlyMergeWindowMemoryBudgetBytesWithInputs(0, 128<<30, 30<<30); got != 10<<30 {
		t.Fatalf("128GiB host + 30GiB GOMEMLIMIT budget=%d want %d", got, int64(10<<30))
	}
	// Unset GOMEMLIMIT (math.MaxInt64) falls back to host/4.
	if got := resolveInsertOnlyMergeWindowMemoryBudgetBytesWithInputs(0, 32<<30, math.MaxInt64); got != 8<<30 {
		t.Fatalf("32GiB host + unset GOMEMLIMIT budget=%d want %d", got, int64(8<<30))
	}
	// Unknown host + unset GOMEMLIMIT falls back to default 4 GiB.
	if got := resolveInsertOnlyMergeWindowMemoryBudgetBytesWithInputs(0, 0, math.MaxInt64); got != defaultInsertOnlyMergeWindowMemoryBudgetBytes {
		t.Fatalf("unknown host + unset GOMEMLIMIT budget=%d want %d", got, int64(defaultInsertOnlyMergeWindowMemoryBudgetBytes))
	}
	// Tiny auto budget is floored at 256 MiB.
	if got := resolveInsertOnlyMergeWindowMemoryBudgetBytesWithInputs(0, 128<<20, 128<<20); got != minAutoInsertOnlyMergeWindowMemoryBudgetBytes {
		t.Fatalf("tiny auto budget=%d want %d", got, int64(minAutoInsertOnlyMergeWindowMemoryBudgetBytes))
	}

	// 2M-row window (~3.8 GiB est): throttled on 32 GiB host (budget=8 GiB -> 2 workers),
	// scales to 8 workers on 128 GiB host (budget=32 GiB -> 8 workers).
	est2M := estimateInsertOnlyWindowBuildMemoryBytes(2_000_000, 6, 200<<20)
	if est2M < 2<<30 || est2M > 6<<30 {
		t.Fatalf("2M-row estimate=%d outside expected [2GiB, 6GiB]", est2M)
	}
	if w := resolveInsertOnlyMergeWindowWorkers(32, 32, est2M, 8<<30); w < 1 || w > 3 {
		t.Fatalf("32GiB host 2M-row workers=%d want [1,3]", w)
	}
	if w := resolveInsertOnlyMergeWindowWorkers(32, 32, est2M, 32<<30); w < 6 || w > 12 {
		t.Fatalf("128GiB host 2M-row workers=%d want [6,12]", w)
	}
	// Explicit MaxWindowWorkers > GOMAXPROCS is honored when memory permits.
	prevProcs := runtime.GOMAXPROCS(1)
	wOverride := resolveInsertOnlyMergeWindowWorkers(4, 8, minInsertOnlyMergeWindowEstimateBytes, 256<<20)
	runtime.GOMAXPROCS(prevProcs)
	if wOverride != 4 {
		t.Fatalf("explicit MaxWindowWorkers=4 under GOMAXPROCS=1 got %d want 4", wOverride)
	}
	// Tiny explicit budget forces 1 worker.
	if w := resolveInsertOnlyMergeWindowWorkers(8, 8, minInsertOnlyMergeWindowEstimateBytes, 1); w != 1 {
		t.Fatalf("tiny budget workers=%d want 1", w)
	}
	// Single window always uses 1 worker.
	if w := resolveInsertOnlyMergeWindowWorkers(8, 1, minInsertOnlyMergeWindowEstimateBytes, 32<<30); w != 1 {
		t.Fatalf("single window workers=%d want 1", w)
	}
	// Wave disk budget scaling.
	if b := resolveInsertOnlyMergeWaveDiskBudgetBytes(1); b != maxInsertOnlyMergeWavePreparedBytes {
		t.Fatalf("wave disk budget(1)=%d want %d", b, int64(maxInsertOnlyMergeWavePreparedBytes))
	}
	if b := resolveInsertOnlyMergeWaveDiskBudgetBytes(4); b != 4*maxInsertOnlyMergeWavePreparedBytes {
		t.Fatalf("wave disk budget(4)=%d want %d", b, int64(4*maxInsertOnlyMergeWavePreparedBytes))
	}
	if b := resolveInsertOnlyMergeWaveDiskBudgetBytes(32); b != maxInsertOnlyMergeParallelWavePreparedBytes {
		t.Fatalf("wave disk budget(32)=%d want cap %d", b, int64(maxInsertOnlyMergeParallelWavePreparedBytes))
	}
}

func TestColumnPrimaryRowLocatorRangeFromDeclaredRowsAndExpand(t *testing.T) {
	plan := ColumnPublishPlan{
		Operation:             ColumnPublishOperationInsert,
		AppliedCommandLSN:     42,
		UpdatedActiveManifest: ColumnManifestIdentity{Generation: 7},
		Rows:                  32,
	}

	makeCase := func(name string, ids [][]byte, preservedAt int) {
		t.Run(name, func(t *testing.T) {
			docs := make([]columnWriteDocument, len(ids))
			rows := make([]columnDeclaredRow, len(ids))
			for i, id := range ids {
				docs[i].ID = id
				rows[i].ID = id
				if i == preservedAt {
					p := &columnRowCoordinates{Generation: 1, RowIndex: i}
					docs[i].preserved = p
					rows[i].Preserved = p
				}
			}
			wantR, wantFirst, wantLast, wantOK := detectColumnPrimaryRowLocatorRange(plan, docs)
			gotR, gotFirst, gotLast, gotOK := detectColumnPrimaryRowLocatorRangeFromDeclaredRows(plan, rows)
			if gotOK != wantOK || !reflect.DeepEqual(gotR, wantR) || !bytes.Equal(gotFirst, wantFirst) || !bytes.Equal(gotLast, wantLast) {
				t.Fatalf("mismatch got=(%+v,%x,%x,%t) want=(%+v,%x,%x,%t)", gotR, gotFirst, gotLast, gotOK, wantR, wantFirst, wantLast, wantOK)
			}
			if gotOK {
				expanded := expandColumnPrimaryRowLocatorRangeDocuments(gotR)
				if len(expanded) != len(ids) {
					t.Fatalf("expanded len=%d want %d", len(expanded), len(ids))
				}
				for i, id := range ids {
					if !bytes.Equal(expanded[i].ID, id) {
						t.Fatalf("expanded[%d]=%x want %x", i, expanded[i].ID, id)
					}
				}
			}
		})
	}

	u64IDs := make([][]byte, 32)
	for i := range u64IDs {
		buf := make([]byte, 12)
		copy(buf[:4], "row-")
		binary.BigEndian.PutUint64(buf[4:], 1000+uint64(i))
		u64IDs[i] = buf
	}
	makeCase("CodecU64WithPrefix", u64IDs, -1)
	makeCase("CodecU64PreservedRejected", u64IDs, 5)

	decIDs := make([][]byte, 32)
	for i := range decIDs {
		decIDs[i] = []byte(fmt.Sprintf("evt-%06d", 500+i))
	}
	makeCase("CodecDecWithPrefix", decIDs, -1)

	nonSeq := append([][]byte(nil), decIDs...)
	nonSeq[10] = []byte("evt-999999")
	makeCase("NonSequentialRejected", nonSeq, -1)
}

func TestColumnStoreCompactInsertOnlyMerge_ParallelWindowsParity(t *testing.T) {
	type assetKey struct {
		generation uint64
		partID     uint64
		kind       ColumnAssetKind
		reason     string
	}
	type assetSnapshot struct {
		payload  []byte
		length   int64
		checksum uint32
	}

	type fixtureMode struct {
		name           string
		omitPK         bool
		interleavedIDs bool
	}
	modes := []fixtureMode{
		{name: "RangeLocators", omitPK: false, interleavedIDs: false},
		{name: "OverlappingNonRangeLocators", omitPK: false, interleavedIDs: true},
		{name: "OmitPrimaryKeyIndex", omitPK: true, interleavedIDs: false},
	}

	const numBatches = 16
	const rowsPerBatch = 32 // 512 rows -> 8 windows of 64 rows (>= CRLR min 16)

	buildBatches := func(interleaved bool) ([][]columnPhysicalJSONBenchParityEventP0, []string) {
		batches := make([][]columnPhysicalJSONBenchParityEventP0, numBatches)
		ids := make([]string, 0, numBatches*rowsPerBatch)
		for b := 0; b < numBatches; b++ {
			batch := make([]columnPhysicalJSONBenchParityEventP0, rowsPerBatch)
			for r := 0; r < rowsPerBatch; r++ {
				idx := b*rowsPerBatch + r + 1
				id := fmt.Sprintf("par-evt-%06d", idx)
				if interleaved {
					// Interleaved/reversed IDs across batches force overlapping / non-range locators.
					keyNum := (r*numBatches + b) ^ 0x55
					id = fmt.Sprintf("mix-%02d-%06d", b%3, keyNum)
				}
				ids = append(ids, id)
				batch[r] = columnPhysicalJSONBenchParityEventP0{
					ID:         id,
					Kind:       "commit",
					Operation:  "create",
					Collection: fmt.Sprintf("app.bsky.feed.col%d", idx%4),
					Did:        fmt.Sprintf("did:plc:paruser%03d", idx%37),
					TimeUS:     int64(1732200000000000 + idx*1000),
				}
			}
			batches[b] = batch
		}
		return batches, ids
	}

	runFixture := func(t *testing.T, mode fixtureMode, workers int) (ColumnStoreCompactStats, map[assetKey]assetSnapshot, map[string]columnPhysicalJSONBenchQ2CountP0) {
		t.Helper()
		batches, expectedIDs := buildBatches(mode.interleavedIDs)
		live := flattenColumnPhysicalEvents1950(batches)
		dir := t.TempDir()
		if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
			t.Fatalf("SaveFormatConfig: %v", err)
		}
		d, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() {
			if d != nil {
				_ = d.Close()
			}
		}()
		mgr := NewCollectionManager(d)
		cfg := typedColumnSortKeyConfig1948(typedColumnQ2ClickHouseSortKey1950())
		colOpts := CollectionOptions{
			ColumnStore: cfg,
		}
		if mode.omitPK {
			colOpts.PrimaryLayout = PrimaryLayoutColumnShredded
			cfg.RetainedPayload = ColumnRetainedPayloadNone
			cfg.OmitPrimaryKeyIndex = true
		}
		cfg.AggregateMetadata = []ColumnAggregateMetadata{
			{
				Name:        "event_count",
				Kind:        ColumnAggregateCount,
				GroupColumn: "collection",
			},
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    "events",
			Options: colOpts,
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("events")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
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
			t.Fatalf("pre-compact Checkpoint: %v", err)
		}
		registry := d.StableResourceIdentityPinRegistry()
		baselinePins := registry.ActivePins()

		stats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
			MergeInsertOnlyParts:   true,
			TargetMergedPartRows:   rowsPerBatch * 2, // 8 windows
			MaxWindowWorkers:       workers,
			TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
		})
		if err != nil {
			t.Fatalf("ColumnStoreCompact(workers=%d): %v", workers, err)
		}
		if !stats.Compacted || stats.RowsCompacted != len(live) || stats.Commits != 1 {
			t.Fatalf("workers=%d stats=%+v want Compacted=true RowsCompacted=%d Commits=1", workers, stats, len(live))
		}

		// Capture logical asset payloads keyed by (Generation, PartID, Kind, Reason).
		state, closeState := loadTypedCompactionStateForTest(t, col, context.Background())
		readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(d.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, ColumnAssetReadIntegrityVerify)
		if err != nil {
			closeState()
			t.Fatalf("readCache: %v", err)
		}
		assets := make(map[assetKey]assetSnapshot)
		for _, rec := range state.records {
			if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) &&
				!bytes.HasPrefix(rec.key, columnManifestAggregateMetadataRecordPrefixBytes) &&
				!bytes.HasPrefix(rec.key, columnManifestDictionaryCodesRecordPrefixBytes) &&
				!bytes.HasPrefix(rec.key, columnManifestInt64ValuesRecordPrefixBytes) {
				continue
			}
			part, err := decodeColumnManifestPartRecord(rec.value)
			if err != nil {
				_ = readCache.close()
				closeState()
				t.Fatalf("decodeColumnManifestPartRecord: %v", err)
			}
			raw, err := readCache.read(part.AssetRef, nil)
			if err != nil {
				_ = readCache.close()
				closeState()
				t.Fatalf("read asset %+v: %v", part.AssetRef, err)
			}
			k := assetKey{
				generation: part.AssetRef.Generation,
				partID:     part.AssetRef.PartID,
				kind:       part.AssetRef.Kind,
				reason:     part.Reason,
			}
			assets[k] = assetSnapshot{
				payload:  bytes.Clone(raw),
				length:   part.AssetRef.Length,
				checksum: part.AssetRef.Checksum,
			}
		}
		_ = readCache.close()
		closeState()

		if !mode.omitPK {
			for _, id := range expectedIDs {
				doc, err := col.Get([]byte(id))
				if err != nil || len(doc) == 0 {
					t.Fatalf("workers=%d Get(%s): len=%d err=%v", workers, id, len(doc), err)
				}
			}
			assertColumnStoreCompactionDocumentsReconstruct1953(t, col, live)
		}
		q2, err := col.RunColumnPhysicalQuery(typedColumnQ2Request1950())
		if err != nil {
			t.Fatalf("workers=%d RunColumnPhysicalQuery: %v", workers, err)
		}
		q2Counts := columnPhysicalJSONBenchQ2CountsP0(q2.Groups)
		wantQ2 := columnPhysicalJSONBenchQ2ReferenceCountsP0(live)
		if !columnPhysicalJSONBenchQ2CountsEqualP0(q2Counts, wantQ2) {
			t.Fatalf("workers=%d q2 counts=%v want %v", workers, q2Counts, wantQ2)
		}

		// Verify reopen preserves data & queries cleanly.
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("post-compact Checkpoint: %v", err)
		}
		maxExpectedPins := baselinePins + 2*uint64(stats.AssetsPublished)
		if got := registry.ActivePins(); got > maxExpectedPins {
			t.Fatalf("workers=%d possible leaked stable pins: active=%d maxExpected=%d", workers, got, maxExpectedPins)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		d = nil

		reopened, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
		if err != nil {
			t.Fatalf("Reopen: %v", err)
		}
		defer func() { _ = reopened.Close() }()
		rMgr := NewCollectionManager(reopened)
		rCol, err := rMgr.OpenCollection("events")
		if err != nil {
			t.Fatalf("Reopen OpenCollection: %v", err)
		}
		rQ2, err := rCol.RunColumnPhysicalQuery(typedColumnQ2Request1950())
		if err != nil {
			t.Fatalf("Reopen RunColumnPhysicalQuery: %v", err)
		}
		if !columnPhysicalJSONBenchQ2CountsEqualP0(columnPhysicalJSONBenchQ2CountsP0(rQ2.Groups), wantQ2) {
			t.Fatalf("reopen q2 mismatch")
		}
		if !mode.omitPK {
			for _, idx := range []int{0, len(expectedIDs) / 2, len(expectedIDs) - 1} {
				doc, err := rCol.Get([]byte(expectedIDs[idx]))
				if err != nil || len(doc) == 0 {
					t.Fatalf("reopen Get(%s): len=%d err=%v", expectedIDs[idx], len(doc), err)
				}
			}
		}
		return stats, assets, q2Counts
	}

	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			serialStats, serialAssets, serialQ2 := runFixture(t, mode, 1)
			parStats, parAssets, parQ2 := runFixture(t, mode, 4)

			if parStats.NewGeneration != serialStats.NewGeneration ||
				parStats.RowsCompacted != serialStats.RowsCompacted ||
				parStats.AssetsPublished != serialStats.AssetsPublished ||
				parStats.AggregateMetadataPublished != serialStats.AggregateMetadataPublished ||
				parStats.Commits != serialStats.Commits {
				t.Fatalf("stats mismatch serial=%+v parallel=%+v", serialStats, parStats)
			}
			if !columnPhysicalJSONBenchQ2CountsEqualP0(parQ2, serialQ2) {
				t.Fatalf("q2 mismatch serial=%v parallel=%v", serialQ2, parQ2)
			}
			if len(parAssets) != len(serialAssets) {
				t.Fatalf("asset count mismatch serial=%d parallel=%d", len(serialAssets), len(parAssets))
			}
			for k, want := range serialAssets {
				got, ok := parAssets[k]
				if !ok {
					t.Fatalf("missing parallel asset key=%+v", k)
				}
				if got.length != want.length || got.checksum != want.checksum || !bytes.Equal(got.payload, want.payload) {
					t.Fatalf("payload mismatch for key=%+v serial(len=%d,crc=%d) parallel(len=%d,crc=%d)",
						k, want.length, want.checksum, got.length, got.checksum)
				}
			}
		})
	}
}

func TestColumnStoreCompactInsertOnlyMerge_ParallelCancelErrorAndBudget(t *testing.T) {
	makeFixture := func(t *testing.T) (*backenddb.DB, *Collection, []columnPhysicalJSONBenchParityEventP0, []string, func()) {
		t.Helper()
		const numBatches = 16
		const rowsPerBatch = 16
		batches := make([][]columnPhysicalJSONBenchParityEventP0, numBatches)
		ids := make([]string, 0, numBatches*rowsPerBatch)
		for b := 0; b < numBatches; b++ {
			batch := make([]columnPhysicalJSONBenchParityEventP0, rowsPerBatch)
			for r := 0; r < rowsPerBatch; r++ {
				idx := b*rowsPerBatch + r + 1
				id := fmt.Sprintf("err-evt-%05d", idx)
				ids = append(ids, id)
				batch[r] = columnPhysicalJSONBenchParityEventP0{
					ID:         id,
					Kind:       "commit",
					Operation:  "create",
					Collection: fmt.Sprintf("app.bsky.feed.col%d", idx%3),
					Did:        fmt.Sprintf("did:plc:erruser%02d", idx%13),
					TimeUS:     int64(1732200000000000 + idx*1000),
				}
			}
			batches[b] = batch
		}
		_, d, col, closeFn := openTypedColumnLatestVisibleFixture1953(t, typedColumnQ2ClickHouseSortKey1950(), batches)
		return d, col, flattenColumnPhysicalEvents1950(batches), ids, closeFn
	}

	t.Run("ContextCanceledMidWave", func(t *testing.T) {
		d, col, live, ids, closeFn := makeFixture(t)
		defer closeFn()
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		registry := d.StableResourceIdentityPinRegistry()
		baseIdentities := registry.ActiveIdentities()
		basePins := registry.ActivePins()

		ctx, cancel := context.WithCancel(context.Background())
		var preparedCount atomic.Int32
		restore := setColumnPhysicalAssetPreparationAfterPrepareTestHook(func(_ ColumnPublishPreparedAssets) error {
			if preparedCount.Add(1) == 2 {
				cancel()
			}
			return nil
		})
		defer restore()

		_, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts:   true,
			TargetMergedPartRows:   32, // 8 windows
			MaxWindowWorkers:       4,
			TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled compact err=%v want context.Canceled", err)
		}
		if got := registry.ActiveIdentities(); got != baseIdentities {
			t.Fatalf("stable identities leaked after cancel: active=%d want %d (pins=%d base=%d)", got, baseIdentities, registry.ActivePins(), basePins)
		}
		for _, id := range ids {
			if doc, err := col.Get([]byte(id)); err != nil || len(doc) == 0 {
				t.Fatalf("Get(%s) after cancel: len=%d err=%v", id, len(doc), err)
			}
		}
		assertColumnStoreCompactionDocumentsReconstruct1953(t, col, live)
	})

	t.Run("InjectedWorkerPrepareErrorCleansUp", func(t *testing.T) {
		d, col, live, ids, closeFn := makeFixture(t)
		defer closeFn()
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		registry := d.StableResourceIdentityPinRegistry()
		baseIdentities := registry.ActiveIdentities()
		basePins := registry.ActivePins()

		injected := errors.New("injected parallel window prepare error")
		var calls atomic.Int32
		restore := setColumnPhysicalAssetPreparationAfterPrepareTestHook(func(_ ColumnPublishPreparedAssets) error {
			if calls.Add(1) == 2 {
				return injected
			}
			return nil
		})
		defer restore()

		_, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
			MergeInsertOnlyParts:   true,
			TargetMergedPartRows:   32, // 8 windows
			MaxWindowWorkers:       4,
			TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
		})
		if !errors.Is(err, injected) {
			t.Fatalf("injected error compact err=%v want %v", err, injected)
		}
		if got := registry.ActiveIdentities(); got != baseIdentities {
			t.Fatalf("stable identities leaked after error: active=%d want %d (pins=%d base=%d)", got, baseIdentities, registry.ActivePins(), basePins)
		}
		for _, id := range ids {
			if doc, err := col.Get([]byte(id)); err != nil || len(doc) == 0 {
				t.Fatalf("Get(%s) after error: len=%d err=%v", id, len(doc), err)
			}
		}
		assertColumnStoreCompactionDocumentsReconstruct1953(t, col, live)
	})

	t.Run("TightMemoryBudgetSucceedsWithParity", func(t *testing.T) {
		_, col, live, ids, closeFn := makeFixture(t)
		defer closeFn()
		stats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
			MergeInsertOnlyParts:    true,
			TargetMergedPartRows:    32, // 8 windows
			MaxWindowWorkers:        8,
			WindowMemoryBudgetBytes: 1, // forces throttle to 1 worker
			TypedColumnCompression:  ColumnStoreTypedColumnCompressionZSTD,
		})
		if err != nil {
			t.Fatalf("tight budget compact: %v", err)
		}
		if !stats.Compacted || stats.RowsCompacted != len(live) {
			t.Fatalf("unexpected stats=%+v", stats)
		}
		for _, id := range ids {
			if doc, err := col.Get([]byte(id)); err != nil || len(doc) == 0 {
				t.Fatalf("Get(%s): len=%d err=%v", id, len(doc), err)
			}
		}
		assertColumnStoreCompactionDocumentsReconstruct1953(t, col, live)
	})

	t.Run("SkipsMissingGenerationsWithoutLoop", func(t *testing.T) {
		_, col, live, _, closeFn := makeFixture(t)
		defer closeFn()
		state, closeState := loadTypedCompactionStateForTest(t, col, context.Background())
		var present []uint64
		for _, rec := range state.records {
			if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
				continue
			}
			part, err := decodeColumnManifestPartRecord(rec.value)
			if err != nil {
				closeState()
				t.Fatalf("decode: %v", err)
			}
			if part.AssetRef.Kind == ColumnAssetKindTCS1PartImage && part.Rows > 0 {
				present = append(present, part.AssetRef.Generation)
			}
		}
		closeState()
		sort.Slice(present, func(i, j int) bool { return present[i] < present[j] })
		if len(present) < 4 {
			t.Fatalf("need at least 4 present gens, got %d", len(present))
		}
		windows := [][]uint64{
			{999991, 999992},             // missing
			{present[0], present[1]},     // valid
			{999993},                     // missing
			{present[2], present[3]},     // valid
			{999994, 999995, present[0]}, // partially missing
		}
		stats, err := col.columnStoreCompactInsertOnlyMerge(context.Background(), windows, ColumnStoreCompactOptions{
			MergeInsertOnlyParts:   true,
			MaxWindowWorkers:       4,
			TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
		}, ColumnStoreCompactStats{})
		if err != nil {
			t.Fatalf("columnStoreCompactInsertOnlyMerge with missing gens: %v", err)
		}
		if !stats.Compacted || stats.RowsCompacted != 4*16 {
			t.Fatalf("stats=%+v want Compacted=true RowsCompacted=%d", stats, 4*16)
		}
		assertColumnStoreCompactionDocumentsReconstruct1953(t, col, live)
	})

	t.Run("RangeFallbackBudgetsLocatorBytes", func(t *testing.T) {
		// Create 12 small batches (12 rows each -> below CRLR min 16, so existing
		// primary row locators are exact point locators!). When merged into 6
		// windows of 24 rows (>= 16) with contiguous IDs, detectColumnPrimaryRowLocatorRangeFromDeclaredRows
		// detects a range candidate, then columnPrimaryRowLocatorRangeCanEmit rejects it
		// because exact point locators exist in [firstKey, lastKey].
		// With a tight locator budget (24 * sizeof(columnWriteDocument), i.e. 1 window),
		// pre-dispatch locator reservation must split 6 windows deterministically across
		// 6 commits for BOTH serial (workers=1) and parallel (workers=4) execution.
		const numBatches = 12
		const rowsPerBatch = 12
		batches := make([][]columnPhysicalJSONBenchParityEventP0, numBatches)
		ids := make([]string, 0, numBatches*rowsPerBatch)
		for b := 0; b < numBatches; b++ {
			batch := make([]columnPhysicalJSONBenchParityEventP0, rowsPerBatch)
			for r := 0; r < rowsPerBatch; r++ {
				idx := b*rowsPerBatch + r + 1
				id := fmt.Sprintf("rfb-evt-%06d", idx)
				ids = append(ids, id)
				batch[r] = columnPhysicalJSONBenchParityEventP0{
					ID:         id,
					Kind:       "commit",
					Operation:  "create",
					Collection: fmt.Sprintf("app.bsky.feed.col%d", idx%3),
					Did:        fmt.Sprintf("did:plc:rfbuser%02d", idx%9),
					TimeUS:     int64(1732200000000000 + idx*1000),
				}
			}
			batches[b] = batch
		}
		live := flattenColumnPhysicalEvents1950(batches)

		prev := insertOnlyMergeWaveLocatorBytesOverride.Swap(24 * columnPrimaryRowLocatorDocSize)
		defer insertOnlyMergeWaveLocatorBytesOverride.Store(prev)

		for _, workers := range []int{1, 4} {
			t.Run(fmt.Sprintf("Workers%d", workers), func(t *testing.T) {
				_, _, col, closeFn := openTypedColumnLatestVisibleFixture1953(t, typedColumnQ2ClickHouseSortKey1950(), batches)
				defer closeFn()

				stats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
					MergeInsertOnlyParts:   true,
					TargetMergedPartRows:   24, // 6 windows of 24 contiguous rows
					MaxWindowWorkers:       workers,
					TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
				})
				if err != nil {
					t.Fatalf("ColumnStoreCompact(workers=%d): %v", workers, err)
				}
				if !stats.Compacted || stats.RowsCompacted != len(live) {
					t.Fatalf("workers=%d stats=%+v want Compacted=true RowsCompacted=%d", workers, stats, len(live))
				}
				if stats.Commits != 6 {
					t.Fatalf("workers=%d Commits=%d want 6 (pre-dispatch locator reservation must split wave deterministically)", workers, stats.Commits)
				}
				for _, id := range ids {
					if doc, err := col.Get([]byte(id)); err != nil || len(doc) == 0 {
						t.Fatalf("workers=%d Get(%s): len=%d err=%v", workers, id, len(doc), err)
					}
				}
				assertColumnStoreCompactionDocumentsReconstruct1953(t, col, live)
			})
		}
	})

	t.Run("PreparedDiskBudgetSplitsWave", func(t *testing.T) {
		_, col, live, ids, closeFn := makeFixture(t)
		defer closeFn()

		prev := insertOnlyMergeWaveDiskBytesOverride.Swap(1)
		defer insertOnlyMergeWaveDiskBytesOverride.Store(prev)

		stats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
			MergeInsertOnlyParts:   true,
			TargetMergedPartRows:   32, // 8 windows of 32 rows
			MaxWindowWorkers:       4,
			TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
		})
		if err != nil {
			t.Fatalf("ColumnStoreCompact(disk budget): %v", err)
		}
		if !stats.Compacted || stats.RowsCompacted != len(live) {
			t.Fatalf("stats=%+v want Compacted=true RowsCompacted=%d", stats, len(live))
		}
		if stats.Commits != 8 {
			t.Fatalf("Commits=%d want 8 (tight prepared disk budget must split wave deterministically)", stats.Commits)
		}
		for _, id := range ids {
			if doc, err := col.Get([]byte(id)); err != nil || len(doc) == 0 {
				t.Fatalf("Get(%s): len=%d err=%v", id, len(doc), err)
			}
		}
		assertColumnStoreCompactionDocumentsReconstruct1953(t, col, live)
	})
}

func BenchmarkColumnStoreCompactInsertOnlyMerge_SerialVsParallel(b *testing.B) {
	const (
		numBatches   = 32
		rowsPerBatch = 8192 // 262,144 total rows -> 16 windows of 16,384 rows
		targetRows   = 16384
		totalRows    = numBatches * rowsPerBatch
	)

	baseTmp := b.TempDir()
	makeCollection := func(b *testing.B) (*backenddb.DB, *Collection, func()) {
		b.Helper()
		dir, err := os.MkdirTemp(baseTmp, "bench-par-*")
		if err != nil {
			b.Fatalf("MkdirTemp: %v", err)
		}
		d, col := openTypedEventsCollectionAtDir(b, dir, "events_bench_par", false, true)
		cleanup := func() {
			_ = d.Close()
			_ = os.RemoveAll(dir)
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
					`{"time_us":%d,"kind":"commit","operation":"create","collection":"app.bsky.feed.col%d","did":"did:plc:user%05d","is_reply":%t}`,
					1732200000000000+idx*1000,
					idx%8,
					idx%4096,
					idx%2 == 0,
				))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				cleanup()
				b.Fatalf("InsertBatch(%d): %v", batchIdx, err)
			}
		}
		return d, col, cleanup
	}

	cases := []struct {
		name       string
		targetRows int
		workers    int
	}{
		{name: "SingleWindow_Auto", targetRows: totalRows, workers: 0},
		{name: "MultiWindow16_Serial_Workers1", targetRows: targetRows, workers: 1},
		{name: "MultiWindow16_Parallel_Auto", targetRows: targetRows, workers: 0},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var maxPostCompactHeap uint64
			var totalCommits int64
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				_, col, cleanup := makeCollection(b)
				runtime.GC()
				b.StartTimer()
				stats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
					MergeInsertOnlyParts:   true,
					TargetMergedPartRows:   tc.targetRows,
					MaxWindowWorkers:       tc.workers,
					TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
				})
				b.StopTimer()
				// Captures retained live heap after compaction (B/op reports cumulative allocations).
				var ms runtime.MemStats
				runtime.ReadMemStats(&ms)
				if ms.HeapAlloc > maxPostCompactHeap {
					maxPostCompactHeap = ms.HeapAlloc
				}
				cleanup()
				if err != nil {
					b.Fatalf("ColumnStoreCompact: %v", err)
				}
				if !stats.Compacted || stats.RowsCompacted != totalRows {
					b.Fatalf("unexpected stats=%+v want RowsCompacted=%d", stats, totalRows)
				}
				totalCommits += int64(stats.Commits)
			}
			b.ReportMetric(float64(totalRows*b.N)/b.Elapsed().Seconds(), "rows/s")
			b.ReportMetric(float64(totalCommits)/float64(b.N), "commits/op")
			b.ReportMetric(float64(maxPostCompactHeap)/(1024*1024), "post_compact_heap_mb")
		})
	}
}
