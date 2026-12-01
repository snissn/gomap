package collections

import (
	"context"
	"fmt"
	"testing"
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
	gcStats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{CandidateRefs: allSuperseded})
	if err != nil {
		t.Fatalf("ColumnAssetGC: %v", err)
	}
	if gcStats.SegmentsDeleted < 1 || gcStats.BytesDeleted == 0 {
		t.Fatalf("expected GC to delete superseded segment, got %+v", gcStats)
	}

	// Re-verify point lookups after rewrite + GC.
	for _, id := range expectedIDs {
		doc, err := col.Get([]byte(id))
		if err != nil || len(doc) == 0 {
			t.Fatalf("Get(%s) after rewrite+GC: len=%d err=%v", id, len(doc), err)
		}
	}

	// Verify query-ready preparation succeeds over the merged ZSTD generations.
	prep, err := col.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{})
	if err != nil {
		t.Fatalf("PrepareQueryReadyColumnGeneration after merge: %v", err)
	}
	defer func() { _ = prep.Close() }()
	if prep.Stats().SourceParts != 3 {
		t.Fatalf("expected 3 merged source parts in query-ready prep, got %d", prep.Stats().SourceParts)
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
