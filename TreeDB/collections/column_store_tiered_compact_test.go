package collections

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

func tieredCompactOpenDB(t *testing.T, dir string, fresh bool) (*backenddb.DB, *CollectionManager) {
	t.Helper()
	if fresh {
		if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
			RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
		}); err != nil {
			t.Fatalf("SaveFormatConfig(%s): %v", dir, err)
		}
	}
	d := openCollectionCommandWALDB(t, dir)
	mgr := NewCollectionManager(d)
	return d, mgr
}

func tieredCompactCreateCollection(t *testing.T, mgr *CollectionManager, name string, cfg *ColumnStoreConfig) *Collection {
	t.Helper()
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: name,
		Options: CollectionOptions{
			ColumnStore: cfg,
		},
	}); err != nil {
		t.Fatalf("CreateCollection(%s): %v", name, err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		t.Fatalf("OpenCollection(%s): %v", name, err)
	}
	return col
}

func tieredCompactTypedStorageConfig(l0Buf *TypedColumnL0BufferConfig) *ColumnStoreConfig {
	return &ColumnStoreConfig{
		Enabled:               true,
		CompressionPolicy:     TieredMinLZToZSTD,
		L0Buffer:              l0Buf,
		AutoAggregateMetadata: true,
		RetainedPayload:       ColumnRetainedPayloadNonColumn,
		Columns: []ColumnStoreColumn{
			{
				Name:       "kind",
				Path:       "kind",
				ValueType:  ColumnStoreValueString,
				Owner:      TypedStorageOwnerColumnPart,
				Dictionary: true,
			},
			{
				Name:       "service",
				Path:       "service",
				ValueType:  ColumnStoreValueString,
				Owner:      TypedStorageOwnerColumnPart,
				Dictionary: true,
			},
			{
				Name:      "message",
				Path:      "message",
				ValueType: ColumnStoreValueString,
				Owner:     TypedStorageOwnerColumnPart,
			},
			{
				Name:      "time_us",
				Path:      "time_us",
				ValueType: ColumnStoreValueInt64,
				Owner:     TypedStorageOwnerColumnPart,
			},
			{
				Name:      "score",
				Path:      "score",
				ValueType: ColumnStoreValueInt64,
				Owner:     TypedStorageOwnerColumnPart,
			},
		},
		SortKey: []ColumnSortKey{
			{Column: "kind"},
			{Column: "time_us"},
		},
	}
}

func tieredCompactMakeBatch(startIdx, count int) ([][]byte, [][]byte) {
	ids := make([][]byte, count)
	docs := make([][]byte, count)
	kinds := []string{"commit", "identity", "account", "event"}
	services := []string{"api-gateway", "ingest-worker", "query-engine", "storage-compactor"}
	for i := 0; i < count; i++ {
		idx := startIdx + i
		id := fmt.Sprintf("row-%06d", idx)
		kind := kinds[idx%len(kinds)]
		svc := services[(idx/3)%len(services)]
		timeUS := int64(1735000000000000 + idx*1000)
		score := int64((idx%100)+1) * 10
		msg := fmt.Sprintf("service=%s kind=%s status=ok region=us-east-1 payload_marker=tiered_compact_compressible_segment_%02d seq=%d", svc, kind, idx%8, idx)
		ids[i] = []byte(id)
		docs[i] = []byte(fmt.Sprintf(
			`{"_id":%q,"kind":%q,"service":%q,"message":%q,"time_us":%d,"score":%d}`,
			id, kind, svc, msg, timeUS, score,
		))
	}
	return ids, docs
}

func TestTieredCompactConfigNormalizationAndValidation(t *testing.T) {
	cfg := tieredCompactTypedStorageConfig(&TypedColumnL0BufferConfig{Enabled: true})
	norm, err := normalizeColumnStoreConfig("events", cfg)
	if err != nil {
		t.Fatalf("normalizeColumnStoreConfig: %v", err)
	}
	if norm.CompressionPolicy != TypedColumnTieredCompression {
		t.Fatalf("CompressionPolicy=%q want %q", norm.CompressionPolicy, TypedColumnTieredCompression)
	}
	if norm.TypedColumnCompression != TypedColumnCompressionMinLZ {
		t.Fatalf("TypedColumnCompression=%q want %q", norm.TypedColumnCompression, TypedColumnCompressionMinLZ)
	}
	if norm.L0Buffer == nil || !norm.L0Buffer.Enabled {
		t.Fatalf("expected enabled L0Buffer, got %+v", norm.L0Buffer)
	}
	if norm.L0Buffer.WriteBufferRows != DefaultTypedColumnWriteBufferRows || norm.L0Buffer.WriteBufferBytes != DefaultTypedColumnWriteBufferBytes {
		t.Fatalf("unexpected L0Buffer defaults: %+v", norm.L0Buffer)
	}
	wantAggs := []string{"auto_count_by_kind", "auto_count_by_service"}
	gotAggs := make([]string, 0, len(norm.AggregateMetadata))
	for _, agg := range norm.AggregateMetadata {
		gotAggs = append(gotAggs, agg.Name)
	}
	for _, want := range wantAggs {
		if !slices.Contains(gotAggs, want) {
			t.Fatalf("missing auto_aggregate_metadata %q in %v", want, gotAggs)
		}
	}
	// Re-normalizing must be idempotent.
	renorm, err := normalizeColumnStoreConfig("events", norm)
	if err != nil {
		t.Fatalf("re-normalizeColumnStoreConfig: %v", err)
	}
	if !columnStoreConfigEqual(norm, renorm) {
		t.Fatalf("re-normalization was not idempotent")
	}

	// Invalid CompressionPolicy must fail closed.
	badPolicy := tieredCompactTypedStorageConfig(nil)
	badPolicy.CompressionPolicy = "invalid_policy"
	if _, err := normalizeColumnStoreConfig("events", badPolicy); err == nil {
		t.Fatal("expected invalid CompressionPolicy to fail normalization")
	}

	// Negative L0Buffer thresholds must fail closed.
	badRows := tieredCompactTypedStorageConfig(&TypedColumnL0BufferConfig{WriteBufferRows: -1})
	if _, err := normalizeColumnStoreConfig("events", badRows); err == nil {
		t.Fatal("expected negative WriteBufferRows to fail normalization")
	}
	badBytes := tieredCompactTypedStorageConfig(&TypedColumnL0BufferConfig{WriteBufferBytes: -1})
	if _, err := normalizeColumnStoreConfig("events", badBytes); err == nil {
		t.Fatal("expected negative WriteBufferBytes to fail normalization")
	}
}

func TestTieredCompactMinLZL0ToZSTDL1CodecAndSizeReduction(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	closed := false
	defer func() {
		if !closed {
			_ = mgr.Close()
			_ = d.Close()
		}
	}()

	col := tieredCompactCreateCollection(t, mgr, "tiered_events", tieredCompactTypedStorageConfig(nil))

	// Insert 6 L0 batches (200 rows each = 1200 rows total).
	const batchCount = 6
	const batchRows = 200
	const totalRows = batchCount * batchRows
	var expectedSumScore int64
	var expectedMinScore int64 = 1<<62 - 1
	var expectedMaxScore int64 = -(1 << 62)
	for b := 0; b < batchCount; b++ {
		ids, docs := tieredCompactMakeBatch(b*batchRows+1, batchRows)
		for i := 0; i < batchRows; i++ {
			idx := b*batchRows + 1 + i
			score := int64((idx%100)+1) * 10
			expectedSumScore += score
			if score < expectedMinScore {
				expectedMinScore = score
			}
			if score > expectedMaxScore {
				expectedMaxScore = score
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(%d): %v", b, err)
		}
	}

	// Verify hot L0 parts are sealed on disk with MinLZ.
	l0Parts, err := col.InspectTypedColumnPartMetadata(context.Background())
	if err != nil {
		t.Fatalf("InspectColumnStorePartMetadata(L0): %v", err)
	}
	if len(l0Parts) != batchCount {
		t.Fatalf("L0 part count=%d want %d", len(l0Parts), batchCount)
	}
	var l0TotalBytes int64
	for _, p := range l0Parts {
		l0TotalBytes += p.TypedPartBytes
		if len(p.ColumnCodecs) == 0 {
			t.Fatalf("L0 gen=%d has no column codecs", p.Generation)
		}
		for colName, codec := range p.ColumnCodecs {
			if codec != typedcolumn.CompressionMinLZ {
				t.Fatalf("L0 gen=%d column %q codec=%v want MinLZ", p.Generation, colName, codec)
			}
		}
	}

	// Compact L0 -> L1 WITHOUT passing TypedColumnCompression explicitly:
	// TieredMinLZToZSTD must automatically recompress merged L1 parts to ZSTD.
	compactStats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
		TargetMergedPartRows: totalRows,
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact: %v", err)
	}
	if !compactStats.Compacted || compactStats.RowsCompacted != totalRows {
		t.Fatalf("unexpected compactStats: %+v", compactStats)
	}
	if compactStats.AggregateMetadataPublished == 0 {
		t.Fatalf("expected AggregateMetadataPublished > 0 on compacted L1 part, got %+v", compactStats)
	}

	// Verify compacted L1 part on disk: ZSTD codec, measurable size reduction,
	// full HasMinMax zone maps, and persisted auto_aggregate_metadata summaries.
	l1Parts, err := col.InspectTypedColumnPartMetadata(context.Background())
	if err != nil {
		t.Fatalf("InspectColumnStorePartMetadata(L1): %v", err)
	}
	if len(l1Parts) != 1 {
		t.Fatalf("L1 part count=%d want 1", len(l1Parts))
	}
	l1 := l1Parts[0]
	if l1.Rows != totalRows {
		t.Fatalf("L1 rows=%d want %d", l1.Rows, totalRows)
	}
	for colName, codec := range l1.ColumnCodecs {
		if codec != typedcolumn.CompressionZSTD {
			t.Fatalf("L1 gen=%d column %q codec=%v want ZSTD", l1.Generation, colName, codec)
		}
	}
	if l1.TypedPartBytes >= l0TotalBytes {
		t.Fatalf("expected ZSTD L1 part bytes (%d) < MinLZ L0 total bytes (%d)", l1.TypedPartBytes, l0TotalBytes)
	}
	if !l1.HasColumnStats || !l1.HasFullMinMax {
		t.Fatalf("expected HasColumnStats=true and HasFullMinMax=true on compacted L1 part, got %+v", l1)
	}
	for _, wantAgg := range []string{"auto_count_by_kind", "auto_count_by_service"} {
		if !slices.Contains(l1.AggregateMetadataNames, wantAgg) {
			t.Fatalf("compacted L1 part missing persisted aggregate metadata %q (got %v)", wantAgg, l1.AggregateMetadataNames)
		}
	}

	// Close and reopen DB to verify QueryReady metadata (HasMinMax + auto_aggregate_metadata)
	// answers queries directly from persisted L1 parts without a rebuild pass.
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close: %v", err)
	}
	closed = true

	reopenedDB, reopenedMgr := tieredCompactOpenDB(t, dir, false)
	defer func() {
		_ = reopenedMgr.Close()
		_ = reopenedDB.Close()
	}()
	reopenedCol, err := reopenedMgr.OpenCollection("tiered_events")
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}

	reopenedParts, err := reopenedCol.InspectTypedColumnPartMetadata(context.Background())
	if err != nil {
		t.Fatalf("InspectColumnStorePartMetadata after reopen: %v", err)
	}
	if len(reopenedParts) != 1 || !reopenedParts[0].HasFullMinMax {
		t.Fatalf("unexpected reopened L1 parts: %+v", reopenedParts)
	}
	for colName, codec := range reopenedParts[0].ColumnCodecs {
		if codec != typedcolumn.CompressionZSTD {
			t.Fatalf("reopened L1 column %q codec=%v want ZSTD", colName, codec)
		}
	}

	// Metadata-direct aggregates from persisted ColumnStats / HasMinMax.
	aggRes, err := reopenedCol.QueryColumnMetadataAggregates(context.Background(), []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "score"},
		{Op: ColumnMetadataAggMin, Column: "score"},
		{Op: ColumnMetadataAggMax, Column: "score"},
	})
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates after reopen: %v", err)
	}
	if aggRes.PartsScanned != 1 || aggRes.RowsExamined != totalRows {
		t.Fatalf("unexpected metadata agg counters: %+v", aggRes)
	}
	if !aggRes.Values[0].HasValue || aggRes.Values[0].Int64 != totalRows {
		t.Fatalf("COUNT(*) got=%+v want %d", aggRes.Values[0], totalRows)
	}
	if !aggRes.Values[1].HasValue || aggRes.Values[1].Int64 != expectedSumScore {
		t.Fatalf("SUM(score) got=%+v want %d", aggRes.Values[1], expectedSumScore)
	}
	if !aggRes.Values[2].HasValue || aggRes.Values[2].Int64 != expectedMinScore {
		t.Fatalf("MIN(score) got=%+v want %d", aggRes.Values[2], expectedMinScore)
	}
	if !aggRes.Values[3].HasValue || aggRes.Values[3].Int64 != expectedMaxScore {
		t.Fatalf("MAX(score) got=%+v want %d", aggRes.Values[3], expectedMaxScore)
	}

	// Physical query using persisted auto_aggregate_metadata directly after reopen.
	groupRes, err := reopenedCol.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
		Kind:                  ColumnPhysicalQueryGroupCount,
		GroupColumn:           "kind",
		AggregateMetadataName: "auto_count_by_kind",
	})
	if err != nil {
		t.Fatalf("RunColumnPhysicalQuery(auto_count_by_kind) after reopen: %v", err)
	}
	var totalGroupCount int
	for _, g := range groupRes.Groups {
		totalGroupCount += g.Count
	}
	if totalGroupCount != totalRows {
		t.Fatalf("auto_count_by_kind sum=%d want %d (groups=%+v)", totalGroupCount, totalRows, groupRes.Groups)
	}
	if groupRes.Diagnostics.StorageSource != ColumnPhysicalQueryStorageSourceAggregateMetadata {
		t.Fatalf("expected StorageSource=%q, got %q", ColumnPhysicalQueryStorageSourceAggregateMetadata, groupRes.Diagnostics.StorageSource)
	}
}

func TestL0BufferMultiBatchFlushCheckpointCloseAndReopenDurability(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	closed := false
	defer func() {
		if !closed {
			_ = mgr.Close()
			_ = d.Close()
		}
	}()

	col := tieredCompactCreateCollection(t, mgr, "buffered_events", tieredCompactTypedStorageConfig(&TypedColumnL0BufferConfig{
		Enabled:          true,
		WriteBufferRows:  20,
		WriteBufferBytes: 1 << 20,
	}))

	// 4 small batches of 4 rows each (16 rows < 20): stays in L0 write buffer.
	nextIdx := 1
	for i := 0; i < 4; i++ {
		ids, docs := tieredCompactMakeBatch(nextIdx, 4)
		nextIdx += 4
		res, err := col.InsertBatchColumnarBuffered(ids, docs)
		if err != nil {
			t.Fatalf("InsertBatchColumnarBuffered(%d): %v", i, err)
		}
		if res.Flushed {
			t.Fatalf("batch %d flushed prematurely: %+v", i, res)
		}
	}
	bufStats := col.ColumnarBufferStats()
	if bufStats.BufferedRows != 16 || bufStats.TotalFlushes != 0 {
		t.Fatalf("unexpected buffer stats before threshold: %+v", bufStats)
	}

	// 5th batch of 4 rows reaches WriteBufferRows=20 -> automatic single-part flush!
	ids5, docs5 := tieredCompactMakeBatch(nextIdx, 4)
	nextIdx += 4
	res5, err := col.InsertBatchColumnarBuffered(ids5, docs5)
	if err != nil {
		t.Fatalf("InsertBatchColumnarBuffered(5): %v", err)
	}
	if !res5.Flushed || res5.FlushedRows != 20 {
		t.Fatalf("expected threshold flush of 20 rows, got %+v", res5)
	}

	// Verify 5 small batches coalesced into 1 single L0 part on disk!
	parts, err := col.InspectTypedColumnPartMetadata(context.Background())
	if err != nil {
		t.Fatalf("InspectColumnStorePartMetadata after threshold flush: %v", err)
	}
	if len(parts) != 1 || parts[0].Rows != 20 {
		t.Fatalf("expected 1 coalesced L0 part with 20 rows, got %+v", parts)
	}

	// Buffer 6 more rows and verify read-snapshot boundary flushes them automatically.
	ids6, docs6 := tieredCompactMakeBatch(nextIdx, 6)
	nextIdx += 6
	if res, err := col.InsertBatchColumnarBuffered(ids6, docs6); err != nil || res.Flushed {
		t.Fatalf("InsertBatchColumnarBuffered(6): res=%+v err=%v", res, err)
	}
	err = col.WithColumnarReadSnapshot(context.Background(), func() error {
		doc, getErr := col.Get(ids6[len(ids6)-1])
		if getErr != nil || len(doc) == 0 {
			return fmt.Errorf("expected row %s visible in read snapshot: len=%d err=%v", ids6[len(ids6)-1], len(doc), getErr)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WithColumnarReadSnapshot: %v", err)
	}
	if got := col.ColumnarBufferStats().BufferedRows; got != 0 {
		t.Fatalf("expected BufferedRows=0 after read snapshot flush, got %d", got)
	}

	// Buffer 6 more rows and verify DB.Checkpoint() flushes automatically via PendingDrain.
	ids7, docs7 := tieredCompactMakeBatch(nextIdx, 6)
	nextIdx += 6
	if res, err := col.InsertBatchColumnarBuffered(ids7, docs7); err != nil || res.Flushed {
		t.Fatalf("InsertBatchColumnarBuffered(7): res=%+v err=%v", res, err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("d.Checkpoint(): %v", err)
	}
	if got := col.ColumnarBufferStats().BufferedRows; got != 0 {
		t.Fatalf("expected BufferedRows=0 after Checkpoint, got %d", got)
	}

	// Buffer 4 final rows and close manager + DB without manual flush -> Close
	// hook must flush them durably before backend close completes.
	ids8, docs8 := tieredCompactMakeBatch(nextIdx, 4)
	nextIdx += 4
	if res, err := col.InsertBatchColumnarBuffered(ids8, docs8); err != nil || res.Flushed {
		t.Fatalf("InsertBatchColumnarBuffered(8): res=%+v err=%v", res, err)
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close() with buffered L0 rows: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close() with buffered L0 rows: %v", err)
	}
	closed = true

	// Reopen DB and verify all 36 rows survived durably!
	totalRows := nextIdx - 1
	reopenedDB, reopenedMgr := tieredCompactOpenDB(t, dir, false)
	defer func() {
		_ = reopenedMgr.Close()
		_ = reopenedDB.Close()
	}()
	reopenedCol, err := reopenedMgr.OpenCollection("buffered_events")
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}
	for i := 1; i <= totalRows; i++ {
		id := []byte(fmt.Sprintf("row-%06d", i))
		doc, err := reopenedCol.Get(id)
		if err != nil || len(doc) == 0 {
			t.Fatalf("Get(%s) after reopen: len=%d err=%v", id, len(doc), err)
		}
	}
}

func TestTieredCompactBackgroundL0ToL1AndEagerGCConcurrentReads(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	closed := false
	defer func() {
		if !closed {
			_ = mgr.Close()
			_ = d.Close()
		}
	}()

	col := tieredCompactCreateCollection(t, mgr, "bg_tiered_events", tieredCompactTypedStorageConfig(&TypedColumnL0BufferConfig{
		Enabled:          true,
		WriteBufferRows:  10,
		WriteBufferBytes: 1 << 20,
	}))

	// Seed 1 initial batch so readers always have valid rows to verify.
	seedIDs, seedDocs := tieredCompactMakeBatch(1, 10)
	if _, err := col.InsertBatchColumnarBuffered(seedIDs, seedDocs); err != nil {
		t.Fatalf("seed InsertBatchColumnarBuffered: %v", err)
	}

	ctrl, err := col.StartBackgroundColumnCompaction(context.Background(), BackgroundColumnCompactionConfig{
		L0CompactThresholdParts: 3,
		TargetMergedPartRows:    40,
		PollInterval:            15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("StartBackgroundColumnCompaction: %v", err)
	}
	defer ctrl.Stop()

	// Concurrent readers continuously perform point reads, metadata aggregates,
	// and periodic snapshot pins while writers ingest and background compaction
	// + eager ColumnAssetGC run concurrently.
	readCtx, cancelReaders := context.WithCancel(context.Background())
	var readerErrCount atomic.Int64
	var firstReaderErrMu sync.Mutex
	var firstReaderErr error
	recordReaderErr := func(err error) {
		if err == nil {
			return
		}
		readerErrCount.Add(1)
		firstReaderErrMu.Lock()
		if firstReaderErr == nil {
			firstReaderErr = err
		}
		firstReaderErrMu.Unlock()
	}

	var committedRows atomic.Int64
	committedRows.Store(10)

	var readerWG sync.WaitGroup
	for r := 0; r < 3; r++ {
		readerWG.Add(1)
		go func(worker int) {
			defer readerWG.Done()
			iter := 0
			for readCtx.Err() == nil {
				iter++
				maxID := int(committedRows.Load())
				if maxID <= 0 {
					continue
				}
				target := ((iter*7 + worker*3) % maxID) + 1
				id := []byte(fmt.Sprintf("row-%06d", target))
				doc, err := col.Get(id)
				if err != nil {
					recordReaderErr(fmt.Errorf("worker=%d Get(%s): %w", worker, id, err))
					return
				}
				if len(doc) == 0 {
					recordReaderErr(fmt.Errorf("worker=%d Get(%s): empty doc", worker, id))
					return
				}
				if iter%5 == 0 {
					// Hold a short snapshot pin to exercise deferred GC safety.
					snap := d.AcquireSnapshot()
					if snap != nil {
						time.Sleep(5 * time.Millisecond)
						_ = snap.Close()
					}
				}
				if iter%7 == 0 {
					if _, err := col.QueryColumnMetadataAggregates(context.Background(), []ColumnMetadataAggSpec{
						{Op: ColumnMetadataAggCountStar},
						{Op: ColumnMetadataAggMin, Column: "score"},
						{Op: ColumnMetadataAggMax, Column: "score"},
					}); err != nil {
						recordReaderErr(fmt.Errorf("worker=%d QueryColumnMetadataAggregates: %w", worker, err))
						return
					}
				}
			}
		}(r)
	}

	// Ingest 9 more batches of 10 rows (total 100 rows = 10 L0 parts).
	const totalRows = 100
	for b := 1; b < 10; b++ {
		ids, docs := tieredCompactMakeBatch(b*10+1, 10)
		res, err := col.InsertBatchColumnarBuffered(ids, docs)
		if err != nil {
			cancelReaders()
			readerWG.Wait()
			t.Fatalf("InsertBatchColumnarBuffered(%d): %v", b, err)
		}
		if !res.Flushed {
			if _, err := col.FlushColumnarBuffer(); err != nil {
				cancelReaders()
				readerWG.Wait()
				t.Fatalf("FlushColumnarBuffer(%d): %v", b, err)
			}
		}
		committedRows.Store(int64((b + 1) * 10))
		ctrl.Trigger()
		time.Sleep(10 * time.Millisecond)
	}

	// Stop readers so any snapshot pins release, then wait for background
	// compaction + eager ColumnAssetGC to converge.
	cancelReaders()
	readerWG.Wait()
	if readerErrCount.Load() > 0 {
		t.Fatalf("concurrent readers observed %d errors; first=%v", readerErrCount.Load(), firstReaderErr)
	}

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		ctrl.Trigger()
		st := ctrl.Stats()
		if st.CompactionsPerformed >= 1 && (!rootpublication.StableRelativeNamespaceSupported() || st.SegmentsDeleted >= 1) {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	bgStats := ctrl.Stats()
	ctrl.Stop()
	if bgStats.CompactionsPerformed == 0 || bgStats.RowsCompacted == 0 {
		t.Fatalf("expected background compaction to run, got stats=%+v", bgStats)
	}
	if rootpublication.StableRelativeNamespaceSupported() {
		if bgStats.SegmentsDeleted == 0 || bgStats.BytesReclaimed == 0 {
			t.Fatalf("expected eager ColumnAssetGC to reclaim superseded segments, got stats=%+v", bgStats)
		}
	}

	// Verify compacted L1 parts use ZSTD and have full HasMinMax metadata.
	parts, err := col.InspectTypedColumnPartMetadata(context.Background())
	if err != nil {
		t.Fatalf("InspectColumnStorePartMetadata: %v", err)
	}
	foundZSTD := false
	totalPartRows := 0
	for _, p := range parts {
		totalPartRows += p.Rows
		if !p.HasFullMinMax {
			t.Fatalf("part gen=%d missing HasFullMinMax: %+v", p.Generation, p)
		}
		for _, codec := range p.ColumnCodecs {
			if codec == typedcolumn.CompressionZSTD {
				foundZSTD = true
			}
		}
	}
	if totalPartRows != totalRows {
		t.Fatalf("total rows across parts=%d want %d", totalPartRows, totalRows)
	}
	if !foundZSTD {
		t.Fatalf("expected at least one ZSTD compacted L1 part, got parts=%+v", parts)
	}

	// Close and reopen: verify zero data loss across all 100 rows.
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close: %v", err)
	}
	closed = true

	reopenedDB, reopenedMgr := tieredCompactOpenDB(t, dir, false)
	defer func() {
		_ = reopenedMgr.Close()
		_ = reopenedDB.Close()
	}()
	reopenedCol, err := reopenedMgr.OpenCollection("bg_tiered_events")
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}
	for i := 1; i <= totalRows; i++ {
		id := []byte(fmt.Sprintf("row-%06d", i))
		doc, err := reopenedCol.Get(id)
		if err != nil || len(doc) == 0 {
			t.Fatalf("Get(%s) after reopen: len=%d err=%v", id, len(doc), err)
		}
	}
}

func TestL0BufferRejectsWritesAfterClose(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	defer func() { _ = d.Close() }()

	col := tieredCompactCreateCollection(t, mgr, "closed_buf_events", tieredCompactTypedStorageConfig(&TypedColumnL0BufferConfig{
		Enabled:          true,
		WriteBufferRows:  100,
		WriteBufferBytes: 1 << 20,
	}))

	ids1, docs1 := tieredCompactMakeBatch(1, 3)
	if res, err := col.InsertBatchColumnarBuffered(ids1, docs1); err != nil || res.Flushed {
		t.Fatalf("initial InsertBatchColumnarBuffered: res=%+v err=%v", res, err)
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}

	// Writes after Close must fail closed with ErrClosed and never strand rows.
	ids2, docs2 := tieredCompactMakeBatch(10, 2)
	if _, err := col.InsertBatchColumnarBuffered(ids2, docs2); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("InsertBatchColumnarBuffered after Close err=%v want ErrClosed", err)
	}
	if got := col.ColumnarBufferStats().BufferedRows; got != 0 {
		t.Fatalf("BufferedRows after rejected post-Close write=%d want 0", got)
	}
}

func TestL0BufferRejectedBatchDoesNotPoisonValidBufferedRows(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	col := tieredCompactCreateCollection(t, mgr, "poison_buf_events", tieredCompactTypedStorageConfig(&TypedColumnL0BufferConfig{
		Enabled:          true,
		WriteBufferRows:  6,
		WriteBufferBytes: 1 << 20,
	}))

	// Buffer valid batch A (4 rows < threshold 6).
	idsA, docsA := tieredCompactMakeBatch(1, 4)
	if res, err := col.InsertBatchColumnarBuffered(idsA, docsA); err != nil || res.Flushed {
		t.Fatalf("InsertBatchColumnarBuffered(A): res=%+v err=%v", res, err)
	}

	// Buffer invalid batch B (malformed JSON, 2 rows -> triggers threshold 6).
	badIDs := [][]byte{[]byte("bad-1"), []byte("bad-2")}
	badDocs := [][]byte{[]byte("{not-json"), []byte("{also-bad")}
	flushRes, err := col.InsertBatchColumnarBuffered(badIDs, badDocs)
	if err == nil {
		t.Fatal("expected invalid batch B to return error on flush")
	}
	if !flushRes.Flushed || flushRes.FlushedRows != 4 {
		t.Fatalf("expected valid batch A (4 rows) to commit despite invalid batch B, got %+v", flushRes)
	}
	// Buffer must be empty (invalid batch B must not poison subsequent operations).
	if got := col.ColumnarBufferStats().BufferedRows; got != 0 {
		t.Fatalf("BufferedRows=%d want 0 after rejected batch", got)
	}
	for _, id := range idsA {
		doc, getErr := col.Get(id)
		if getErr != nil || len(doc) == 0 {
			t.Fatalf("valid row %s missing after partial flush: len=%d err=%v", id, len(doc), getErr)
		}
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after rejected batch failed: %v", err)
	}
}

func TestTieredCompactBackgroundRecompressesPartLargerThanTargetRows(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	col := tieredCompactCreateCollection(t, mgr, "oversized_l0_events", tieredCompactTypedStorageConfig(nil))

	// Seal 1 MinLZ L0 part with 60 rows, exceeding TargetMergedPartRows=20.
	ids, docs := tieredCompactMakeBatch(1, 60)
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	l0Parts, err := col.InspectTypedColumnPartMetadata(context.Background())
	if err != nil || len(l0Parts) != 1 {
		t.Fatalf("InspectTypedColumnPartMetadata(L0): parts=%+v err=%v", l0Parts, err)
	}
	for colName, codec := range l0Parts[0].ColumnCodecs {
		if codec != typedcolumn.CompressionMinLZ {
			t.Fatalf("L0 column %q codec=%v want MinLZ", colName, codec)
		}
	}

	ctrl, err := col.StartBackgroundColumnCompaction(context.Background(), BackgroundColumnCompactionConfig{
		L0CompactThresholdParts: 1,
		TargetMergedPartRows:    20, // smaller than the 60-row L0 part
		PollInterval:            15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("StartBackgroundColumnCompaction: %v", err)
	}
	defer ctrl.Stop()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		ctrl.Trigger()
		if ctrl.Stats().CompactionsPerformed >= 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	ctrl.Stop()

	if st := ctrl.Stats(); st.CompactionsPerformed == 0 {
		t.Fatalf("expected background compaction to recompress oversized MinLZ L0 part, got %+v", st)
	}
	l1Parts, err := col.InspectTypedColumnPartMetadata(context.Background())
	if err != nil || len(l1Parts) != 1 {
		t.Fatalf("InspectTypedColumnPartMetadata(L1): parts=%+v err=%v", l1Parts, err)
	}
	for colName, codec := range l1Parts[0].ColumnCodecs {
		if codec != typedcolumn.CompressionZSTD {
			t.Fatalf("L1 column %q codec=%v want ZSTD after background recompression", colName, codec)
		}
	}
}

func TestL0BufferSharedAcrossMultipleCollectionHandles(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	col1 := tieredCompactCreateCollection(t, mgr, "shared_handle_events", tieredCompactTypedStorageConfig(&TypedColumnL0BufferConfig{
		Enabled:          true,
		WriteBufferRows:  100,
		WriteBufferBytes: 1 << 20,
	}))
	col2, err := mgr.OpenCollection("shared_handle_events")
	if err != nil {
		t.Fatalf("OpenCollection second handle: %v", err)
	}

	ids, docs := tieredCompactMakeBatch(1, 5)
	if res, err := col1.InsertBatchColumnarBuffered(ids, docs); err != nil || res.Flushed {
		t.Fatalf("col1 InsertBatchColumnarBuffered: res=%+v err=%v", res, err)
	}
	if got := col2.ColumnarBufferStats().BufferedRows; got != 5 {
		t.Fatalf("col2 BufferedRows=%d want 5", got)
	}
	err = col2.WithColumnarReadSnapshot(context.Background(), func() error {
		for _, id := range ids {
			doc, getErr := col2.Get(id)
			if getErr != nil || len(doc) == 0 {
				return fmt.Errorf("col2 Get(%s) missing: len=%d err=%v", id, len(doc), getErr)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("col2 WithColumnarReadSnapshot: %v", err)
	}
	if got := col1.ColumnarBufferStats().BufferedRows; got != 0 {
		t.Fatalf("col1 BufferedRows after col2 snapshot flush=%d want 0", got)
	}
}

func TestL0BufferRetainsBatchOnTransientFlushError(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	col := tieredCompactCreateCollection(t, mgr, "transient_err_events", tieredCompactTypedStorageConfig(&TypedColumnL0BufferConfig{
		Enabled:          true,
		WriteBufferRows:  100,
		WriteBufferBytes: 1 << 20,
	}))

	ids, docs := tieredCompactMakeBatch(1, 4)
	if res, err := col.InsertBatchColumnarBuffered(ids, docs); err != nil || res.Flushed {
		t.Fatalf("InsertBatchColumnarBuffered: res=%+v err=%v", res, err)
	}

	var failOnce atomic.Bool
	failOnce.Store(true)
	restore := setTypedColumnL0BufferBeforeFlushTestHook(func() error {
		if failOnce.CompareAndSwap(true, false) {
			return errors.New("injected transient storage flush failure")
		}
		return nil
	})
	defer restore()

	if _, err := col.FlushColumnarBuffer(); err == nil {
		t.Fatal("expected injected transient error on first FlushColumnarBuffer")
	}
	if got := col.ColumnarBufferStats().BufferedRows; got != 4 {
		t.Fatalf("BufferedRows after transient failure=%d want 4 (retained for retry)", got)
	}

	res, err := col.FlushColumnarBuffer()
	if err != nil {
		t.Fatalf("retry FlushColumnarBuffer: %v", err)
	}
	if !res.Flushed || res.FlushedRows != 4 {
		t.Fatalf("unexpected retry flush stats: %+v", res)
	}
	for _, id := range ids {
		doc, getErr := col.Get(id)
		if getErr != nil || len(doc) == 0 {
			t.Fatalf("Get(%s) after retry flush: len=%d err=%v", id, len(doc), getErr)
		}
	}
}

func TestL0BufferDropCheckpointRecreateLifecycle(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	cfg := tieredCompactTypedStorageConfig(&TypedColumnL0BufferConfig{
		Enabled:          true,
		WriteBufferRows:  100,
		WriteBufferBytes: 1 << 20,
	})
	col := tieredCompactCreateCollection(t, mgr, "drop_recreate_events", cfg)

	// Buffer rows below threshold so they sit in memory with registered hooks.
	ids1, docs1 := tieredCompactMakeBatch(1, 5)
	if res, err := col.InsertBatchColumnarBuffered(ids1, docs1); err != nil || res.Flushed {
		t.Fatalf("InsertBatchColumnarBuffered before drop: res=%+v err=%v", res, err)
	}
	if got := col.ColumnarBufferStats().BufferedRows; got != 5 {
		t.Fatalf("BufferedRows before drop=%d want 5", got)
	}

	// Drop the collection: must retire buffer and unregister checkpoint/close hooks.
	dropped, err := mgr.DropCollection("drop_recreate_events")
	if err != nil || !dropped {
		t.Fatalf("DropCollection: dropped=%v err=%v", dropped, err)
	}

	// Checkpoint must succeed without attempting to flush the dropped collection's stale buffer.
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after DropCollection: %v", err)
	}

	// Recreate the same collection name and verify fresh buffering + flush + read work cleanly.
	col2 := tieredCompactCreateCollection(t, mgr, "drop_recreate_events", cfg)
	if got := col2.ColumnarBufferStats().BufferedRows; got != 0 {
		t.Fatalf("BufferedRows on recreated collection=%d want 0", got)
	}
	ids2, docs2 := tieredCompactMakeBatch(100, 4)
	if res, err := col2.InsertBatchColumnarBuffered(ids2, docs2); err != nil || res.Flushed {
		t.Fatalf("InsertBatchColumnarBuffered after recreate: res=%+v err=%v", res, err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after recreate: %v", err)
	}
	for _, id := range ids2 {
		doc, getErr := col2.Get(id)
		if getErr != nil || len(doc) == 0 {
			t.Fatalf("Get(%s) on recreated collection: len=%d err=%v", id, len(doc), getErr)
		}
	}
	// Old pre-drop rows must not be resurrected.
	if doc, getErr := col2.Get(ids1[0]); getErr == nil && len(doc) > 0 {
		t.Fatalf("pre-drop row %s was resurrected on recreated collection", ids1[0])
	}
}

func TestL0BufferNativeHandleSafePassthrough(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	cfg := tieredCompactTypedStorageConfig(&TypedColumnL0BufferConfig{
		Enabled:          true,
		WriteBufferRows:  100,
		WriteBufferBytes: 1 << 20,
	})
	col := tieredCompactCreateCollection(t, mgr, "native_guard_events", cfg)

	// Simulate a native collection handle where c.db == nil: must never panic
	// or dereference a nil buffer state on InsertBatchColumnarBuffered,
	// FlushColumnarBuffer, ColumnarBufferStats, or WithColumnarReadSnapshot.
	nativeHandle := &Collection{
		name:    col.name,
		manager: col.manager,
		db:      nil,
	}
	nativeHandle.setMeta(col.currentMeta())

	if stats, err := nativeHandle.FlushColumnarBuffer(); err != nil || stats.Flushed {
		t.Fatalf("nativeHandle FlushColumnarBuffer: stats=%+v err=%v", stats, err)
	}
	if stats := nativeHandle.ColumnarBufferStats(); stats.BufferedRows != 0 {
		t.Fatalf("nativeHandle ColumnarBufferStats=%+v want 0 buffered", stats)
	}
	called := false
	if err := nativeHandle.WithColumnarReadSnapshot(context.Background(), func() error {
		called = true
		return nil
	}); err != nil || !called {
		t.Fatalf("nativeHandle WithColumnarReadSnapshot: called=%v err=%v", called, err)
	}
	ids, docs := tieredCompactMakeBatch(1, 2)
	// Without a backing nativeJSON or db, InsertBatch returns errCollectionDBNil
	// cleanly instead of panicking on a nil buffer state.
	if _, err := nativeHandle.InsertBatchColumnarBuffered(ids, docs); err == nil {
		t.Fatal("expected error from unbacked nativeHandle InsertBatchColumnarBuffered, got nil")
	}
}

func TestL0BufferRLSEnabledHandleBypassesSharedBuffer(t *testing.T) {
	dir := t.TempDir()
	d, unrestrictedMgr := tieredCompactOpenDB(t, dir, true)
	rlsMgr := NewCollectionManager(d)
	defer func() {
		_ = rlsMgr.Close()
		_ = unrestrictedMgr.Close()
		_ = d.Close()
	}()

	cfg := tieredCompactTypedStorageConfig(&TypedColumnL0BufferConfig{
		Enabled:          true,
		WriteBufferRows:  100,
		WriteBufferBytes: 1 << 20,
	})
	colUnrestricted := tieredCompactCreateCollection(t, unrestrictedMgr, "rls_shared_events", cfg)

	// Buffer a row via the unrestricted manager first so the shared L0 buffer
	// is created and attached to colUnrestricted.
	ids1, docs1 := tieredCompactMakeBatch(1, 2)
	if res, err := colUnrestricted.InsertBatchColumnarBuffered(ids1, docs1); err != nil || res.Flushed {
		t.Fatalf("unrestricted InsertBatchColumnarBuffered: res=%+v err=%v", res, err)
	}

	// Open the same collection on a second manager with RLS enabled.
	colRLS, err := rlsMgr.OpenCollection("rls_shared_events")
	if err != nil {
		t.Fatalf("rlsMgr.OpenCollection: %v", err)
	}
	colRLS.SetRLSPolicy(RLSPolicy{Enabled: true})

	// Writes via the RLS-enabled handle must bypass the shared buffer and fail
	// closed with ErrRLSMissingPrincipal instead of deferring through colUnrestricted.
	ids2, docs2 := tieredCompactMakeBatch(10, 2)
	if _, err := colRLS.InsertBatchColumnarBuffered(ids2, docs2); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("colRLS InsertBatchColumnarBuffered err=%v want ErrRLSMissingPrincipal", err)
	}

	// Verify only the unrestricted manager's 2 rows flush and persist.
	flushRes, err := colUnrestricted.FlushColumnarBuffer()
	if err != nil {
		t.Fatalf("colUnrestricted FlushColumnarBuffer: %v", err)
	}
	if !flushRes.Flushed || flushRes.FlushedRows != 2 {
		t.Fatalf("unexpected flush stats: %+v", flushRes)
	}
	for _, id := range ids2 {
		if doc, getErr := colUnrestricted.Get(id); getErr == nil && len(doc) > 0 {
			t.Fatalf("rejected RLS row %s unexpectedly persisted", id)
		}
	}
}

func TestL0BufferRLSCallerFlushPreservesUnrestrictedBufferedRows(t *testing.T) {
	dir := t.TempDir()
	d, unrestrictedMgr := tieredCompactOpenDB(t, dir, true)
	rlsMgr := NewCollectionManager(d)
	defer func() {
		_ = rlsMgr.Close()
		_ = unrestrictedMgr.Close()
		_ = d.Close()
	}()

	cfg := tieredCompactTypedStorageConfig(&TypedColumnL0BufferConfig{
		Enabled:          true,
		WriteBufferRows:  100,
		WriteBufferBytes: 1 << 20,
	})
	colUnrestricted := tieredCompactCreateCollection(t, unrestrictedMgr, "rls_flush_preserve_events", cfg)
	colRLS, err := rlsMgr.OpenCollection("rls_flush_preserve_events")
	if err != nil {
		t.Fatalf("rlsMgr.OpenCollection: %v", err)
	}
	colRLS.SetRLSPolicy(RLSPolicy{Enabled: true})

	// Unrestricted handle buffers batch 1; RLS handle triggers FlushColumnarBuffer().
	ids1, docs1 := tieredCompactMakeBatch(1, 3)
	if res, err := colUnrestricted.InsertBatchColumnarBuffered(ids1, docs1); err != nil || res.Flushed {
		t.Fatalf("unrestricted InsertBatchColumnarBuffered(1): res=%+v err=%v", res, err)
	}
	flushRes, err := colRLS.FlushColumnarBuffer()
	if err != nil {
		t.Fatalf("colRLS FlushColumnarBuffer: %v", err)
	}
	if !flushRes.Flushed || flushRes.FlushedRows != 3 {
		t.Fatalf("unexpected flush stats from colRLS: %+v", flushRes)
	}
	for _, id := range ids1 {
		doc, getErr := colUnrestricted.Get(id)
		if getErr != nil || len(doc) == 0 {
			t.Fatalf("batch 1 row %s lost after RLS handle FlushColumnarBuffer: len=%d err=%v", id, len(doc), getErr)
		}
	}

	// Unrestricted handle buffers batch 2; RLS handle triggers WithColumnarReadSnapshot().
	ids2, docs2 := tieredCompactMakeBatch(10, 2)
	if res, err := colUnrestricted.InsertBatchColumnarBuffered(ids2, docs2); err != nil || res.Flushed {
		t.Fatalf("unrestricted InsertBatchColumnarBuffered(2): res=%+v err=%v", res, err)
	}
	if err := colRLS.WithColumnarReadSnapshot(context.Background(), func() error {
		return nil
	}); err != nil {
		t.Fatalf("colRLS WithColumnarReadSnapshot: %v", err)
	}
	for _, id := range ids2 {
		doc, getErr := colUnrestricted.Get(id)
		if getErr != nil || len(doc) == 0 {
			t.Fatalf("batch 2 row %s lost after RLS handle WithColumnarReadSnapshot: len=%d err=%v", id, len(doc), getErr)
		}
	}
}

func TestL0BufferTransientCloseFlushFailureRemainsDrainable(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	defer func() { _ = d.Close() }()

	col := tieredCompactCreateCollection(t, mgr, "transient_close_events", tieredCompactTypedStorageConfig(&TypedColumnL0BufferConfig{
		Enabled:          true,
		WriteBufferRows:  100,
		WriteBufferBytes: 1 << 20,
	}))

	ids, docs := tieredCompactMakeBatch(1, 4)
	if res, err := col.InsertBatchColumnarBuffered(ids, docs); err != nil || res.Flushed {
		t.Fatalf("InsertBatchColumnarBuffered: res=%+v err=%v", res, err)
	}

	// Inject a one-shot transient flush error during mgr.Close().
	var failOnce atomic.Bool
	failOnce.Store(true)
	restore := setTypedColumnL0BufferBeforeFlushTestHook(func() error {
		if failOnce.CompareAndSwap(true, false) {
			return errors.New("injected transient close flush failure")
		}
		return nil
	})
	defer restore()

	if err := mgr.Close(); err == nil {
		t.Fatal("expected mgr.Close() to return injected transient flush error")
	}
	// Buffer must remain reachable with all 4 rows retained for drain.
	if got := col.ColumnarBufferStats().BufferedRows; got != 4 {
		t.Fatalf("BufferedRows after transient Close failure=%d want 4", got)
	}

	// A live handle opened on the still-open DB must be able to drain the
	// retained rows via FlushColumnarBuffer() and Checkpoint().
	mgr2 := NewCollectionManager(d)
	col2, err := mgr2.OpenCollection("transient_close_events")
	if err != nil {
		t.Fatalf("mgr2.OpenCollection after transient Close failure: %v", err)
	}
	flushRes, err := col2.FlushColumnarBuffer()
	if err != nil {
		t.Fatalf("col2.FlushColumnarBuffer() after transient Close failure: %v", err)
	}
	if !flushRes.Flushed || flushRes.FlushedRows != 4 {
		t.Fatalf("unexpected flush stats after transient Close failure: %+v", flushRes)
	}
	if got := col2.ColumnarBufferStats().BufferedRows; got != 0 {
		t.Fatalf("BufferedRows after drain=%d want 0", got)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("d.Checkpoint() after drain: %v", err)
	}
	if err := mgr2.Close(); err != nil {
		t.Fatalf("mgr2.Close(): %v", err)
	}
	// Note: d.Close() re-reports mgr's memoized managerCloseError from the
	// earlier injected close failure; reopen below proves all 4 rows survived.
	_ = d.Close()

	// Reopen DB and verify all 4 rows survived durably!
	reopenedDB, reopenedMgr := tieredCompactOpenDB(t, dir, false)
	defer func() {
		_ = reopenedMgr.Close()
		_ = reopenedDB.Close()
	}()
	reopenedCol, err := reopenedMgr.OpenCollection("transient_close_events")
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}
	for _, id := range ids {
		doc, getErr := reopenedCol.Get(id)
		if getErr != nil || len(doc) == 0 {
			t.Fatalf("Get(%s) after reopen: len=%d err=%v", id, len(doc), getErr)
		}
	}
}

func TestL0BufferTransientCloseFlushDrainsDirectlyOnCheckpoint(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	defer func() { _ = d.Close() }()

	col := tieredCompactCreateCollection(t, mgr, "transient_close_ckpt_events", tieredCompactTypedStorageConfig(&TypedColumnL0BufferConfig{
		Enabled:          true,
		WriteBufferRows:  100,
		WriteBufferBytes: 1 << 20,
	}))

	ids, docs := tieredCompactMakeBatch(1, 4)
	if res, err := col.InsertBatchColumnarBuffered(ids, docs); err != nil || res.Flushed {
		t.Fatalf("InsertBatchColumnarBuffered: res=%+v err=%v", res, err)
	}

	// Inject a one-shot transient flush error during mgr.Close().
	var failOnce atomic.Bool
	failOnce.Store(true)
	restore := setTypedColumnL0BufferBeforeFlushTestHook(func() error {
		if failOnce.CompareAndSwap(true, false) {
			return errors.New("injected transient close flush failure")
		}
		return nil
	})
	defer restore()

	if err := mgr.Close(); err == nil {
		t.Fatal("expected mgr.Close() to return injected transient flush error")
	}
	if got := col.ColumnarBufferStats().BufferedRows; got != 4 {
		t.Fatalf("BufferedRows after transient Close failure=%d want 4", got)
	}

	// Call DB.Checkpoint() directly WITHOUT opening any sibling handle or calling
	// FlushColumnarBuffer explicitly: PendingDrain must open a live unrestricted
	// handle on state.db and drain all 4 retained rows durably!
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("d.Checkpoint() direct drain after transient Close failure: %v", err)
	}
	if got := col.ColumnarBufferStats().BufferedRows; got != 0 {
		t.Fatalf("BufferedRows after direct Checkpoint drain=%d want 0", got)
	}
	_ = d.Close()

	reopenedDB, reopenedMgr := tieredCompactOpenDB(t, dir, false)
	defer func() {
		_ = reopenedMgr.Close()
		_ = reopenedDB.Close()
	}()
	reopenedCol, err := reopenedMgr.OpenCollection("transient_close_ckpt_events")
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}
	for _, id := range ids {
		doc, getErr := reopenedCol.Get(id)
		if getErr != nil || len(doc) == 0 {
			t.Fatalf("Get(%s) after direct Checkpoint drain + reopen: len=%d err=%v", id, len(doc), getErr)
		}
	}
}

func TestL0BufferTransientCloseAndCheckpointFailureDoesNotRecurse(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	defer func() { _ = d.Close() }()

	col := tieredCompactCreateCollection(t, mgr, "no_recurse_events", tieredCompactTypedStorageConfig(&TypedColumnL0BufferConfig{
		Enabled:          true,
		WriteBufferRows:  100,
		WriteBufferBytes: 1 << 20,
	}))

	ids, docs := tieredCompactMakeBatch(1, 3)
	if res, err := col.InsertBatchColumnarBuffered(ids, docs); err != nil || res.Flushed {
		t.Fatalf("InsertBatchColumnarBuffered: res=%+v err=%v", res, err)
	}

	// Fail BOTH mgr.Close() (attempt 1) AND the first d.Checkpoint() retry
	// (attempt 2), then succeed on the second d.Checkpoint() (attempt 3).
	// Verify that failing inside tempMgr does NOT recurse into closeAndFlush().
	var attempts atomic.Int32
	restore := setTypedColumnL0BufferBeforeFlushTestHook(func() error {
		n := attempts.Add(1)
		if n <= 2 {
			return fmt.Errorf("injected transient flush failure #%d", n)
		}
		return nil
	})
	defer restore()

	if err := mgr.Close(); err == nil {
		t.Fatal("expected mgr.Close() to fail on attempt 1")
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("attempts after mgr.Close()=%d want 1", got)
	}

	// First d.Checkpoint() fails on attempt 2 and MUST return promptly with
	// exactly 1 attempt (no recursive tempMgr teardown loop).
	if err := d.Checkpoint(); err == nil {
		t.Fatal("expected first d.Checkpoint() to fail on attempt 2")
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("attempts after failing d.Checkpoint()=%d want 2 (no recursion)", got)
	}
	if got := col.ColumnarBufferStats().BufferedRows; got != 3 {
		t.Fatalf("BufferedRows after failing d.Checkpoint()=%d want 3", got)
	}

	// Second d.Checkpoint() succeeds on attempt 3 and drains all 3 rows.
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("second d.Checkpoint() failed: %v", err)
	}
	if got := attempts.Load(); got != 3 {
		t.Fatalf("attempts after succeeding d.Checkpoint()=%d want 3", got)
	}
	if got := col.ColumnarBufferStats().BufferedRows; got != 0 {
		t.Fatalf("BufferedRows after succeeding d.Checkpoint()=%d want 0", got)
	}
	_ = d.Close()

	reopenedDB, reopenedMgr := tieredCompactOpenDB(t, dir, false)
	defer func() {
		_ = reopenedMgr.Close()
		_ = reopenedDB.Close()
	}()
	reopenedCol, err := reopenedMgr.OpenCollection("no_recurse_events")
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}
	for _, id := range ids {
		doc, getErr := reopenedCol.Get(id)
		if getErr != nil || len(doc) == 0 {
			t.Fatalf("Get(%s) after reopen: len=%d err=%v", id, len(doc), getErr)
		}
	}
}

func TestL0BufferRenameDropTargetRetiresBufferedDestination(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	cfg := tieredCompactTypedStorageConfig(&TypedColumnL0BufferConfig{
		Enabled:          true,
		WriteBufferRows:  100,
		WriteBufferBytes: 1 << 20,
	})
	// Source is an ordinary collection (typed-column sources reject RenameCollection),
	// while destination is a buffered typed-column collection overwritten via dropTarget=true.
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "rename_src_events"}); err != nil {
		t.Fatalf("CreateCollection(rename_src_events): %v", err)
	}
	srcCol, err := mgr.OpenCollection("rename_src_events")
	if err != nil {
		t.Fatalf("OpenCollection(rename_src_events): %v", err)
	}
	dstCol := tieredCompactCreateCollection(t, mgr, "rename_dst_events", cfg)

	// Commit rows in srcCol and buffer unsealed rows in dstCol.
	srcIDs, srcDocs := tieredCompactMakeBatch(1, 3)
	if _, err := srcCol.InsertBatch(srcIDs, srcDocs); err != nil {
		t.Fatalf("srcCol InsertBatch: %v", err)
	}
	dstIDs, dstDocs := tieredCompactMakeBatch(100, 4)
	if res, err := dstCol.InsertBatchColumnarBuffered(dstIDs, dstDocs); err != nil || res.Flushed {
		t.Fatalf("dstCol InsertBatchColumnarBuffered: res=%+v err=%v", res, err)
	}
	if got := dstCol.ColumnarBufferStats().BufferedRows; got != 4 {
		t.Fatalf("dstCol BufferedRows before rename=%d want 4", got)
	}

	// Rename src -> dst with dropTarget=true: must detach & retire dst's stale
	// L0 buffer so Checkpoint() succeeds and old dst rows are not resurrected.
	if err := mgr.RenameCollection("rename_src_events", "rename_dst_events", true); err != nil {
		t.Fatalf("RenameCollection(dropTarget=true): %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("d.Checkpoint() after RenameCollection(dropTarget=true): %v", err)
	}

	renamedCol, err := mgr.OpenCollection("rename_dst_events")
	if err != nil {
		t.Fatalf("OpenCollection(rename_dst_events): %v", err)
	}
	if got := renamedCol.ColumnarBufferStats().BufferedRows; got != 0 {
		t.Fatalf("renamedCol BufferedRows=%d want 0", got)
	}
	for _, id := range srcIDs {
		doc, getErr := renamedCol.Get(id)
		if getErr != nil || len(doc) == 0 {
			t.Fatalf("renamedCol Get(%s) missing: len=%d err=%v", id, len(doc), getErr)
		}
	}
	if doc, getErr := renamedCol.Get(dstIDs[0]); getErr == nil && len(doc) > 0 {
		t.Fatalf("overwritten destination buffered row %s was resurrected", dstIDs[0])
	}
}

func TestL0BufferRejectsReadOnlyDB(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	cfg := tieredCompactTypedStorageConfig(&TypedColumnL0BufferConfig{
		Enabled:          true,
		WriteBufferRows:  100,
		WriteBufferBytes: 1 << 20,
	})
	col := tieredCompactCreateCollection(t, mgr, "readonly_buf_events", cfg)
	seedIDs, seedDocs := tieredCompactMakeBatch(1, 2)
	if _, err := col.InsertBatch(seedIDs, seedDocs); err != nil {
		t.Fatalf("seed InsertBatch: %v", err)
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close: %v", err)
	}

	roDB, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		ReadOnly:               true,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("backenddb.Open(ReadOnly): %v", err)
	}
	defer func() { _ = roDB.Close() }()
	roMgr := NewCollectionManager(roDB)
	defer func() { _ = roMgr.Close() }()
	roCol, err := roMgr.OpenCollection("readonly_buf_events")
	if err != nil {
		t.Fatalf("OpenCollection on ReadOnly DB: %v", err)
	}

	ids, docs := tieredCompactMakeBatch(10, 3)
	if _, err := roCol.InsertBatchColumnarBuffered(ids, docs); !errors.Is(err, backenddb.ErrReadOnly) {
		t.Fatalf("InsertBatchColumnarBuffered on ReadOnly DB err=%v want ErrReadOnly", err)
	}
	if got := roCol.ColumnarBufferStats().BufferedRows; got != 0 {
		t.Fatalf("BufferedRows on ReadOnly DB=%d want 0", got)
	}
}

func TestL0BufferRejectsUnsupportedDurabilityMode(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	cfg := tieredCompactTypedStorageConfig(&TypedColumnL0BufferConfig{
		Enabled:          true,
		WriteBufferRows:  100,
		WriteBufferBytes: 1 << 20,
	})
	cfg.ProfileSupport = ColumnStoreProfileBenchmarkRelaxed
	col := tieredCompactCreateCollection(t, mgr, "relaxed_durability_buf_events", cfg)
	seedIDs, seedDocs := tieredCompactMakeBatch(1, 2)
	if _, err := col.InsertBatch(seedIDs, seedDocs); err != nil {
		t.Fatalf("seed InsertBatch: %v", err)
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close: %v", err)
	}

	relaxedDB, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		Durability:             backenddb.DurabilityWALOnRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("backenddb.Open(DurabilityWALOnRelaxed): %v", err)
	}
	defer func() { _ = relaxedDB.Close() }()
	relaxedMgr := NewCollectionManager(relaxedDB)
	defer func() { _ = relaxedMgr.Close() }()
	relaxedCol, err := relaxedMgr.OpenCollection("relaxed_durability_buf_events")
	if err != nil {
		t.Fatalf("OpenCollection on relaxed DB: %v", err)
	}

	ids, docs := tieredCompactMakeBatch(10, 3)
	if _, err := relaxedCol.InsertBatchColumnarBuffered(ids, docs); !errors.Is(err, backenddb.ErrCommandWALRejected) {
		t.Fatalf("InsertBatchColumnarBuffered on relaxed DB err=%v want ErrCommandWALRejected", err)
	}
	if got := relaxedCol.ColumnarBufferStats().BufferedRows; got != 0 {
		t.Fatalf("BufferedRows on relaxed DB=%d want 0", got)
	}
}

func TestL0BufferConcurrentDropAndRecreateDetachesAtomically(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	cfg := tieredCompactTypedStorageConfig(&TypedColumnL0BufferConfig{
		Enabled:          true,
		WriteBufferRows:  100,
		WriteBufferBytes: 1 << 20,
	})

	for round := 0; round < 5; round++ {
		col := tieredCompactCreateCollection(t, mgr, "race_drop_recreate_events", cfg)
		idsOld, docsOld := tieredCompactMakeBatch(round*100+1, 4)
		if res, err := col.InsertBatchColumnarBuffered(idsOld, docsOld); err != nil || res.Flushed {
			t.Fatalf("round %d InsertBatchColumnarBuffered: res=%+v err=%v", round, res, err)
		}

		// Launch concurrent recreate attempt while DropCollection runs so any
		// race between DropCollection's detach and CreateCollection is exercised under -race.
		dropDone := make(chan error, 1)
		go func() {
			_, err := mgr.DropCollection("race_drop_recreate_events")
			dropDone <- err
		}()
		if err := <-dropDone; err != nil {
			t.Fatalf("round %d DropCollection: %v", round, err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("round %d Checkpoint after drop: %v", round, err)
		}

		colNew := tieredCompactCreateCollection(t, mgr, "race_drop_recreate_events", cfg)
		idsNew, docsNew := tieredCompactMakeBatch(round*100+50, 3)
		if res, err := colNew.InsertBatchColumnarBuffered(idsNew, docsNew); err != nil || res.Flushed {
			t.Fatalf("round %d recreated InsertBatchColumnarBuffered: res=%+v err=%v", round, res, err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("round %d Checkpoint after recreate: %v", round, err)
		}
		for _, id := range idsNew {
			doc, err := colNew.Get(id)
			if err != nil || len(doc) == 0 {
				t.Fatalf("round %d recreated row %s missing: len=%d err=%v", round, id, len(doc), err)
			}
		}
		if doc, err := colNew.Get(idsOld[0]); err == nil && len(doc) > 0 {
			t.Fatalf("round %d pre-drop row %s was resurrected", round, idsOld[0])
		}
		if _, err := mgr.DropCollection("race_drop_recreate_events"); err != nil {
			t.Fatalf("round %d cleanup DropCollection: %v", round, err)
		}
	}
}

func TestTieredCompactDisableEagerGCDoesNotAccumulatePendingRefs(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	col := tieredCompactCreateCollection(t, mgr, "bg_no_eager_gc_events", tieredCompactTypedStorageConfig(nil))

	ctrl, err := col.StartBackgroundColumnCompaction(context.Background(), BackgroundColumnCompactionConfig{
		L0CompactThresholdParts: 2,
		TargetMergedPartRows:    40,
		PollInterval:            10 * time.Millisecond,
		DisableEagerGC:          true,
	})
	if err != nil {
		t.Fatalf("StartBackgroundColumnCompaction: %v", err)
	}
	defer ctrl.Stop()

	// Trigger multiple background compaction cycles with DisableEagerGC enabled.
	nextID := 1
	for cycleTarget := uint64(1); cycleTarget <= 2; cycleTarget++ {
		for batch := 0; batch < 2; batch++ {
			ids, docs := tieredCompactMakeBatch(nextID, 6)
			nextID += len(ids)
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("cycle %d batch %d InsertBatch: %v", cycleTarget, batch, err)
			}
		}
		ctrl.Trigger()

		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			st := ctrl.Stats()
			if st.CompactionsPerformed >= cycleTarget {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		st := ctrl.Stats()
		if st.CompactionsPerformed < cycleTarget {
			t.Fatalf("cycle %d: CompactionsPerformed=%d want >= %d (lastErr=%v)", cycleTarget, st.CompactionsPerformed, cycleTarget, st.LastError)
		}
		if st.PendingSupersededRefs != 0 {
			t.Fatalf("cycle %d: PendingSupersededRefs=%d want 0 when DisableEagerGC is true", cycleTarget, st.PendingSupersededRefs)
		}
		if st.GCRuns != 0 {
			t.Fatalf("cycle %d: GCRuns=%d want 0 when DisableEagerGC is true", cycleTarget, st.GCRuns)
		}
	}
}

func TestTieredCompactSinglePassReclaimsSupersededL0Segments(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	closed := false
	defer func() {
		if !closed {
			_ = mgr.Close()
			_ = d.Close()
		}
	}()

	col := tieredCompactCreateCollection(t, mgr, "single_pass_gc_events", tieredCompactTypedStorageConfig(nil))

	const batchCount = 4
	const batchRows = 200
	const totalRows = batchCount * batchRows
	for b := 0; b < batchCount; b++ {
		ids, docs := tieredCompactMakeBatch(b*batchRows+1, batchRows)
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(%d): %v", b, err)
		}
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	ns, err := columnAssetManagerNamespaceForRoot(d.ColumnAssetRootDir(), col.Meta().Options.ColumnStore.AssetManager.Namespace)
	if err != nil {
		t.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
	}
	totalSegmentBytes := func() int64 {
		entries, readErr := os.ReadDir(ns.SegmentDir)
		if readErr != nil {
			t.Fatalf("ReadDir(%s): %v", ns.SegmentDir, readErr)
		}
		var sum int64
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			info, infoErr := entry.Info()
			if infoErr != nil {
				t.Fatalf("Info(%s): %v", entry.Name(), infoErr)
			}
			sum += info.Size()
		}
		return sum
	}

	ctx := context.Background()
	compactStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
		TargetMergedPartRows: totalRows,
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact: %v", err)
	}
	if !compactStats.Compacted || len(compactStats.SupersededRefs) == 0 {
		t.Fatalf("expected compacted L0->L1 with superseded refs, got %+v", compactStats)
	}
	bytesBeforeGC := totalSegmentBytes()

	// Single-pass eager reclamation must advance the durable fallback root slot
	// and delete superseded L0 segments without requiring a second write/GC cycle.
	gcStats, remaining, err := col.reclaimSupersededColumnAssetsEager(ctx, compactStats.SupersededRefs)
	if err != nil {
		t.Fatalf("reclaimSupersededColumnAssetsEager: %v", err)
	}
	if len(remaining) != 0 {
		t.Fatalf("expected 0 remaining superseded candidates after single-pass reclaim, got %d (%+v)", len(remaining), remaining)
	}
	if rootpublication.StableRelativeNamespaceSupported() {
		if gcStats.SegmentsDeleted < 1 || gcStats.BytesDeleted <= 0 {
			t.Fatalf("expected single-pass reclaim to delete superseded L0 segments, got %+v", gcStats)
		}
		if !gcStats.Plan.Complete || gcStats.Plan.Segments.Unknown != 0 || gcStats.Plan.Segments.Missing != 0 {
			t.Fatalf("post-reclaim GC plan not clean: %+v", gcStats.Plan.Segments)
		}
		bytesAfterGC := totalSegmentBytes()
		if bytesAfterGC >= bytesBeforeGC {
			t.Fatalf("expected on-disk column asset bytes to drop after single-pass reclaim: before=%d after=%d", bytesBeforeGC, bytesAfterGC)
		}
		for _, ref := range compactStats.SupersededRefs {
			segPath, pathErr := columnAssetSegmentPath(d.ColumnAssetRootDir(), ref)
			if pathErr != nil {
				t.Fatalf("columnAssetSegmentPath(%+v): %v", ref, pathErr)
			}
			if _, statErr := os.Stat(segPath); !os.IsNotExist(statErr) {
				t.Fatalf("superseded L0 segment %s still exists after single-pass reclaim (statErr=%v)", segPath, statErr)
			}
		}
	}

	// Reopen and verify all rows remain intact.
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close: %v", err)
	}
	closed = true

	reopenedDB, reopenedMgr := tieredCompactOpenDB(t, dir, false)
	defer func() {
		_ = reopenedMgr.Close()
		_ = reopenedDB.Close()
	}()
	reopenedCol, err := reopenedMgr.OpenCollection("single_pass_gc_events")
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}
	for i := 1; i <= totalRows; i += 37 {
		id := []byte(fmt.Sprintf("row-%06d", i))
		doc, getErr := reopenedCol.Get(id)
		if getErr != nil || len(doc) == 0 {
			t.Fatalf("Get(%s) after reopen: len=%d err=%v", id, len(doc), getErr)
		}
	}
}
