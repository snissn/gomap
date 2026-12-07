package collections

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func openOmitPKTestDB6720(t *testing.T, dir string) *backenddb.DB {
	t.Helper()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	return d
}

func countRootKeys6720(t *testing.T, d *backenddb.DB, col *Collection, rootName string) int {
	t.Helper()
	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()
	catalog, err := col.catalogForSnapshot(snap)
	if err != nil {
		t.Fatalf("catalogForSnapshot: %v", err)
	}
	if catalog == nil {
		t.Fatal("catalogForSnapshot returned nil")
	}
	rootID := catalog.rootID(rootName)
	if rootID == 0 {
		return 0
	}
	it, err := snap.IteratorAtRoot(rootID, nil, nil)
	if err != nil {
		t.Fatalf("IteratorAtRoot(%s): %v", rootName, err)
	}
	defer func() { _ = it.Close() }()
	count := 0
	for it.Valid() {
		count++
		it.Next()
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator(%s) error: %v", rootName, err)
	}
	return count
}

func TestOmitPrimaryKeyIndexValidation(t *testing.T) {
	dir := t.TempDir()
	d := openOmitPKTestDB6720(t, dir)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)

	baseCols := []ColumnStoreColumn{
		{Name: "service", Path: "service", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
		{Name: "ts", Path: "ts", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
	}

	cases := []struct {
		name    string
		meta    *CollectionMeta
		wantErr string
	}{
		{
			name: "row_primary_rejected",
			meta: &CollectionMeta{
				Name: "bad_row",
				Options: CollectionOptions{
					PrimaryLayout: PrimaryLayoutRow,
					ColumnStore: &ColumnStoreConfig{
						Enabled:             true,
						OmitPrimaryKeyIndex: true,
						Columns:             baseCols,
						RetainedPayload:     ColumnRetainedPayloadNonColumn,
					},
				},
			},
			wantErr: "conflicts",
		},
		{
			name: "default_primary_layout_rejected",
			meta: &CollectionMeta{
				Name: "bad_default",
				Options: CollectionOptions{
					ColumnStore: &ColumnStoreConfig{
						Enabled:             true,
						OmitPrimaryKeyIndex: true,
						Columns:             baseCols,
						RetainedPayload:     ColumnRetainedPayloadNonColumn,
					},
				},
			},
			wantErr: "omit_primary_key_index requires primary_layout",
		},
		{
			name: "column_store_disabled_rejected",
			meta: &CollectionMeta{
				Name: "bad_disabled",
				Options: CollectionOptions{
					PrimaryLayout: PrimaryLayoutColumnShredded,
					ColumnStore: &ColumnStoreConfig{
						Enabled:             false,
						OmitPrimaryKeyIndex: true,
						Columns:             baseCols,
					},
				},
			},
			wantErr: "requires enabled",
		},
		{
			name: "full_retained_payload_rejected",
			meta: &CollectionMeta{
				Name: "bad_full",
				Options: CollectionOptions{
					PrimaryLayout: PrimaryLayoutColumnShredded,
					ColumnStore: &ColumnStoreConfig{
						Enabled:             true,
						OmitPrimaryKeyIndex: true,
						Columns:             baseCols,
						RetainedPayload:     ColumnRetainedPayloadFull,
					},
				},
			},
			wantErr: "non-full retained_payload",
		},
		{
			name: "non_column_json_encoding_rejected",
			meta: &CollectionMeta{
				Name: "bad_noncol_json",
				Options: CollectionOptions{
					PrimaryLayout: PrimaryLayoutColumnShredded,
					ColumnStore: &ColumnStoreConfig{
						Enabled:                 true,
						OmitPrimaryKeyIndex:     true,
						Columns:                 baseCols,
						RetainedPayload:         ColumnRetainedPayloadNonColumn,
						RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
					},
				},
			},
			wantErr: "requires encoding",
		},
		{
			name: "non_column_template_v1_encoding_rejected",
			meta: &CollectionMeta{
				Name: "bad_noncol_tpl",
				Options: CollectionOptions{
					PrimaryLayout: PrimaryLayoutColumnShredded,
					ColumnStore: &ColumnStoreConfig{
						Enabled:                 true,
						OmitPrimaryKeyIndex:     true,
						Columns:                 baseCols,
						RetainedPayload:         ColumnRetainedPayloadNonColumn,
						RetainedPayloadEncoding: ColumnRetainedPayloadEncodingTemplateV1,
					},
				},
			},
			wantErr: "requires encoding",
		},
		{
			name: "secondary_index_rejected",
			meta: &CollectionMeta{
				Name: "bad_idx",
				Indexes: []IndexDefinition{
					{Name: "idx_ts", Field: "ts", ValueType: IndexValueInt64},
				},
				Options: CollectionOptions{
					PrimaryLayout: PrimaryLayoutColumnShredded,
					ColumnStore: &ColumnStoreConfig{
						Enabled:             true,
						OmitPrimaryKeyIndex: true,
						Columns:             baseCols,
						RetainedPayload:     ColumnRetainedPayloadNonColumn,
					},
				},
			},
			wantErr: "secondary, text, or vector indexes",
		},
		{
			name: "vector_index_rejected",
			meta: &CollectionMeta{
				Name: "bad_vec",
				VectorIndexes: []VectorIndexDefinition{
					{Name: "vec_idx", Field: "vec", Dimensions: 4, Metric: VectorMetricCosine},
				},
				Options: CollectionOptions{
					PrimaryLayout: PrimaryLayoutColumnShredded,
					ColumnStore: &ColumnStoreConfig{
						Enabled:             true,
						OmitPrimaryKeyIndex: true,
						Columns:             baseCols,
						RetainedPayload:     ColumnRetainedPayloadNonColumn,
					},
				},
			},
			wantErr: "secondary, text, or vector indexes",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := mgr.CreateCollection(tc.meta); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("CreateCollection(%s) err=%v want substring %q", tc.name, err, tc.wantErr)
			}
		})
	}

	// Valid creation: PrimaryLayoutColumnShredded + ColumnStore.Enabled + OmitPrimaryKeyIndex.
	created, err := mgr.CreateCollection(&CollectionMeta{
		Name: "valid_logs",
		Options: CollectionOptions{
			PrimaryLayout: PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				OmitPrimaryKeyIndex:     true,
				Columns:                 baseCols,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection(valid_logs): %v", err)
	}
	if created.Options.ColumnStore == nil || !created.Options.ColumnStore.OmitPrimaryKeyIndex {
		t.Fatalf("created meta lost OmitPrimaryKeyIndex: %+v", created.Options.ColumnStore)
	}
	col, err := mgr.OpenCollection("valid_logs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Reject post-create secondary, text, and vector indexes fail-closed.
	if _, err := col.CreateIndex(IndexDefinition{Name: "idx_ts", Field: "ts", ValueType: IndexValueInt64}); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
		t.Fatalf("CreateIndex err=%v want ErrPrimaryKeyIndexOmitted", err)
	}
	if _, _, err := col.CreateTextIndex(TextIndexDefinition{Name: "txt_msg", Fields: []TextIndexField{{Field: "msg"}}}); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
		t.Fatalf("CreateTextIndex err=%v want ErrPrimaryKeyIndexOmitted", err)
	}
	if _, err := col.CreateVectorIndex(VectorIndexDefinition{Name: "vec_idx", Field: "vec", Dimensions: 4, Metric: VectorMetricCosine}); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
		t.Fatalf("CreateVectorIndex err=%v want ErrPrimaryKeyIndexOmitted", err)
	}
}

func TestOmitPrimaryKeyIndexAppendOnlyLifecycleAndZeroPrimaryKeys(t *testing.T) {
	dir := t.TempDir()
	d := openOmitPKTestDB6720(t, dir)

	mgr := NewCollectionManager(d)
	_, err := mgr.CreateCollection(&CollectionMeta{
		Name: "logs",
		Options: CollectionOptions{
			PrimaryLayout: PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				OmitPrimaryKeyIndex:     true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				Columns: []ColumnStoreColumn{
					{Name: "ServiceName", Path: "ServiceName", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "Timestamp", Path: "Timestamp", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "Severity", Path: "Severity", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
				},
				SortKey: []ColumnSortKey{
					{Column: "ServiceName", Desc: false},
					{Column: "Timestamp", Desc: true},
				},
			},
		},
	})
	if err != nil {
		_ = d.Close()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("logs")
	if err != nil {
		_ = d.Close()
		t.Fatalf("OpenCollection: %v", err)
	}

	// Empty collection count should be 0.
	ctx := context.Background()
	emptyCount, err := col.CountDocuments(ctx, DocumentFilter{}, CountOptions{})
	if err != nil {
		_ = d.Close()
		t.Fatalf("CountDocuments(empty): %v", err)
	}
	if emptyCount.Count != 0 {
		_ = d.Close()
		t.Fatalf("empty count=%d want 0", emptyCount.Count)
	}

	// Insert batch 1.
	batch1IDs := [][]byte{[]byte("row-01"), []byte("row-02"), []byte("row-03")}
	batch1Docs := [][]byte{
		[]byte(`{"ServiceName":"auth","Timestamp":100,"Severity":"INFO","Body":"login ok"}`),
		[]byte(`{"ServiceName":"billing","Timestamp":500,"Severity":"ERROR","Body":"charge failed"}`),
		[]byte(`{"ServiceName":"api","Timestamp":300,"Severity":"INFO","Body":"request ok"}`),
	}
	if _, err := col.InsertBatch(batch1IDs, batch1Docs); err != nil {
		_ = d.Close()
		t.Fatalf("InsertBatch(1): %v", err)
	}

	// Insert batch 2.
	batch2IDs := [][]byte{[]byte("row-04"), []byte("row-05"), []byte("row-06")}
	batch2Docs := [][]byte{
		[]byte(`{"ServiceName":"auth","Timestamp":900,"Severity":"ERROR","Body":"token expired"}`),
		[]byte(`{"ServiceName":"billing","Timestamp":200,"Severity":"INFO","Body":"invoice paid"}`),
		[]byte(`{"ServiceName":"api","Timestamp":700,"Severity":"WARN","Body":"slow upstream"}`),
	}
	if _, err := col.InsertBatch(batch2IDs, batch2Docs); err != nil {
		_ = d.Close()
		t.Fatalf("InsertBatch(2): %v", err)
	}

	// Verify ZERO primary B+Tree keys and ZERO locator keys.
	if got := countRootKeys6720(t, d, col, collectionPrimaryRootName("logs")); got != 0 {
		_ = d.Close()
		t.Fatalf("primary data root keys=%d want 0", got)
	}
	if got := countRootKeys6720(t, d, col, collectionColumnRowLocatorRootName("logs")); got != 0 {
		_ = d.Close()
		t.Fatalf("column row locator root keys=%d want 0", got)
	}

	// Verify point-lookup and mutation by _id fail closed with ErrPrimaryKeyIndexOmitted.
	assertFailClosed := func(c *Collection) {
		t.Helper()
		if _, err := c.Get([]byte("row-01")); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
			t.Fatalf("Get err=%v want ErrPrimaryKeyIndexOmitted", err)
		}
		if _, _, err := c.GetInto([]byte("row-01"), nil); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
			t.Fatalf("GetInto err=%v want ErrPrimaryKeyIndexOmitted", err)
		}
		if _, _, err := c.Update([]byte("row-01"), func(cur []byte) ([]byte, bool, error) { return cur, true, nil }); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
			t.Fatalf("Update err=%v want ErrPrimaryKeyIndexOmitted", err)
		}
		if _, err := c.UpdateBatch([]UpdateBatchItem{{DocumentID: []byte("row-01"), Update: func(cur []byte) ([]byte, bool, error) { return cur, true, nil }}}); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
			t.Fatalf("UpdateBatch err=%v want ErrPrimaryKeyIndexOmitted", err)
		}
		if _, err := c.Replace([]byte("row-01"), []byte(`{"ServiceName":"auth","Timestamp":1,"Severity":"INFO"}`)); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
			t.Fatalf("Replace err=%v want ErrPrimaryKeyIndexOmitted", err)
		}
		if err := c.Delete([]byte("row-01")); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
			t.Fatalf("Delete err=%v want ErrPrimaryKeyIndexOmitted", err)
		}
		if _, err := c.DeleteBatch([][]byte{[]byte("row-01")}); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
			t.Fatalf("DeleteBatch err=%v want ErrPrimaryKeyIndexOmitted", err)
		}
	}
	assertFailClosed(col)

	// Verify CountDocuments and columnar aggregations before compaction.
	cntRes, err := col.CountDocuments(ctx, DocumentFilter{}, CountOptions{})
	if err != nil {
		_ = d.Close()
		t.Fatalf("CountDocuments: %v", err)
	}
	if cntRes.Count != 6 {
		_ = d.Close()
		t.Fatalf("CountDocuments=%d want 6", cntRes.Count)
	}

	// Compact column parts into a single merged generation.
	compactStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
	})
	if err != nil {
		_ = d.Close()
		t.Fatalf("ColumnStoreCompact: %v", err)
	}
	if !compactStats.Compacted {
		_ = d.Close()
		t.Fatalf("expected ColumnStoreCompact to compact 2 batches, stats=%+v", compactStats)
	}

	// Still ZERO primary keys and ZERO locator keys after compaction.
	if got := countRootKeys6720(t, d, col, collectionPrimaryRootName("logs")); got != 0 {
		_ = d.Close()
		t.Fatalf("primary data root keys after compact=%d want 0", got)
	}
	if got := countRootKeys6720(t, d, col, collectionColumnRowLocatorRootName("logs")); got != 0 {
		_ = d.Close()
		t.Fatalf("column row locator root keys after compact=%d want 0", got)
	}

	// Checkpoint, close, and reopen.
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopenedDB, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("reopen backenddb.Open: %v", err)
	}
	defer func() { _ = reopenedDB.Close() }()

	reopenedCol, err := NewCollectionManager(reopenedDB).OpenCollection("logs")
	if err != nil {
		t.Fatalf("reopen OpenCollection: %v", err)
	}
	if !columnStoreOmitPrimaryKeyIndex(reopenedCol.currentMeta()) {
		t.Fatalf("reopened meta lost OmitPrimaryKeyIndex: %+v", reopenedCol.currentMeta().Options.ColumnStore)
	}

	// Verify ZERO primary and locator keys after reopen.
	if got := countRootKeys6720(t, reopenedDB, reopenedCol, collectionPrimaryRootName("logs")); got != 0 {
		t.Fatalf("primary data root keys after reopen=%d want 0", got)
	}
	if got := countRootKeys6720(t, reopenedDB, reopenedCol, collectionColumnRowLocatorRootName("logs")); got != 0 {
		t.Fatalf("column row locator root keys after reopen=%d want 0", got)
	}

	// Verify fail-closed point ops after reopen.
	assertFailClosed(reopenedCol)

	// Verify exact row count and grouped aggregations after reopen.
	reopenCount, err := reopenedCol.CountDocuments(ctx, DocumentFilter{}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments after reopen: %v", err)
	}
	if reopenCount.Count != 6 {
		t.Fatalf("CountDocuments after reopen=%d want 6", reopenCount.Count)
	}

	grpRes, err := reopenedCol.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
		Kind:        ColumnPhysicalQueryGroupMinInt64,
		GroupColumn: "ServiceName",
		ValueColumn: "Timestamp",
	})
	if err != nil {
		t.Fatalf("RunColumnPhysicalQuery(GroupMinInt64): %v", err)
	}
	gotMin := make(map[string]int64, len(grpRes.Groups))
	for _, g := range grpRes.Groups {
		gotMin[g.Key] = g.Int64
	}
	if len(gotMin) != 3 || gotMin["api"] != 300 || gotMin["auth"] != 100 || gotMin["billing"] != 200 {
		t.Fatalf("GroupMinInt64=%v want api=300 auth=100 billing=200", gotMin)
	}

	// Verify compacted part rows are ordered by ServiceName ASC, Timestamp DESC.
	activeGen := reopenedCol.currentMeta().Options.ColumnStore.ActiveManifest.Generation
	partRows := typedColumnPartRowsForGeneration1778(t, reopenedDB, reopenedCol, activeGen)
	if len(partRows) != 6 {
		t.Fatalf("compacted part rows=%d want 6", len(partRows))
	}
	type wantRow struct {
		service string
		ts      int64
	}
	want := []wantRow{
		{service: "api", ts: 700},
		{service: "api", ts: 300},
		{service: "auth", ts: 900},
		{service: "auth", ts: 100},
		{service: "billing", ts: 500},
		{service: "billing", ts: 200},
	}
	for i, w := range want {
		gotSvc := partRows[i].Values["ServiceName"].String
		gotTS := partRows[i].Values["Timestamp"].Int64
		if gotSvc != w.service || gotTS != w.ts {
			t.Fatalf("row[%d]=(%q, %d) want (%q, %d); all=%v", i, gotSvc, gotTS, w.service, w.ts, partRows)
		}
	}
}

func TestOmitPrimaryKeyIndexRetainedPayloadNone(t *testing.T) {
	dir := t.TempDir()
	d := openOmitPKTestDB6720(t, dir)

	mgr := NewCollectionManager(d)
	_, err := mgr.CreateCollection(&CollectionMeta{
		Name: "metrics",
		Options: CollectionOptions{
			PrimaryLayout: PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled:             true,
				OmitPrimaryKeyIndex: true,
				RetainedPayload:     ColumnRetainedPayloadNone,
				Columns: []ColumnStoreColumn{
					{Name: "host", Path: "host", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "ts", Path: "ts", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	})
	if err != nil {
		_ = d.Close()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("metrics")
	if err != nil {
		_ = d.Close()
		t.Fatalf("OpenCollection: %v", err)
	}

	ids := [][]byte{[]byte("m1"), []byte("m2"), []byte("m3")}
	docs := [][]byte{
		[]byte(`{"host":"h2","ts":20}`),
		[]byte(`{"host":"h1","ts":10}`),
		[]byte(`{"host":"h1","ts":30}`),
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		_ = d.Close()
		t.Fatalf("InsertBatch: %v", err)
	}
	if got := countRootKeys6720(t, d, col, collectionPrimaryRootName("metrics")); got != 0 {
		_ = d.Close()
		t.Fatalf("primary data root keys=%d want 0", got)
	}
	if _, err := col.CompactStorage(context.Background(), CompactStorageOptions{}); err != nil {
		_ = d.Close()
		t.Fatalf("CompactStorage: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopenedDB, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopenedDB.Close() }()

	reopenedCol, err := NewCollectionManager(reopenedDB).OpenCollection("metrics")
	if err != nil {
		t.Fatalf("reopen OpenCollection: %v", err)
	}
	res, err := reopenedCol.CountDocuments(context.Background(), DocumentFilter{}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments: %v", err)
	}
	if res.Count != 3 {
		t.Fatalf("CountDocuments=%d want 3", res.Count)
	}
}

func TestColumnSortKeyMultiColumnAscDesc(t *testing.T) {
	// Verify Desc conflict fails closed.
	_, err := normalizeColumnStoreConfig("events", &ColumnStoreConfig{
		Enabled: true,
		Columns: []ColumnStoreColumn{
			{Name: "ts", Path: "ts", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		},
		SortKey: []ColumnSortKey{
			{Column: "ts", Direction: "asc", Desc: true},
		},
	})
	if err == nil || !strings.Contains(err.Error(), "conflicts") {
		t.Fatalf("conflicting Direction+Desc err=%v want conflict error", err)
	}

	dir := t.TempDir()
	d := openOmitPKTestDB6720(t, dir)
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	created, err := mgr.CreateCollection(&CollectionMeta{
		Name: "traces",
		Options: CollectionOptions{
			PrimaryLayout: PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: ColumnRetainedPayloadNonColumn,
				Columns: []ColumnStoreColumn{
					{Name: "ServiceName", Path: "ServiceName", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "Timestamp", Path: "Timestamp", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "DurationMs", Path: "DurationMs", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
				SortKey: []ColumnSortKey{
					{Column: "ServiceName", Desc: false},
					{Column: "Timestamp", Desc: true},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	gotSK := created.Options.ColumnStore.SortKey
	if len(gotSK) != 2 ||
		gotSK[0].Column != "ServiceName" || gotSK[0].Direction != ColumnSortAscending || gotSK[0].Desc ||
		gotSK[1].Column != "Timestamp" || gotSK[1].Direction != ColumnSortDescending || !gotSK[1].Desc {
		t.Fatalf("normalized SortKey=%+v want ServiceName ASC, Timestamp DESC", gotSK)
	}

	col, err := mgr.OpenCollection("traces")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Insert two unsorted batches.
	b1IDs := [][]byte{[]byte("t1"), []byte("t2"), []byte("t3"), []byte("t4")}
	b1Docs := [][]byte{
		[]byte(`{"ServiceName":"checkout","Timestamp":200,"DurationMs":12}`),
		[]byte(`{"ServiceName":"auth","Timestamp":100,"DurationMs":5}`),
		[]byte(`{"ServiceName":"checkout","Timestamp":800,"DurationMs":25}`),
		[]byte(`{"ServiceName":"auth","Timestamp":600,"DurationMs":9}`),
	}
	if _, err := col.InsertBatch(b1IDs, b1Docs); err != nil {
		t.Fatalf("InsertBatch(1): %v", err)
	}

	b2IDs := [][]byte{[]byte("t5"), []byte("t6"), []byte("t7"), []byte("t8")}
	b2Docs := [][]byte{
		[]byte(`{"ServiceName":"api","Timestamp":300,"DurationMs":3}`),
		[]byte(`{"ServiceName":"auth","Timestamp":950,"DurationMs":11}`),
		[]byte(`{"ServiceName":"api","Timestamp":900,"DurationMs":7}`),
		[]byte(`{"ServiceName":"checkout","Timestamp":400,"DurationMs":18}`),
	}
	if _, err := col.InsertBatch(b2IDs, b2Docs); err != nil {
		t.Fatalf("InsertBatch(2): %v", err)
	}

	// Compact both batches into a single sorted part.
	cStats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact: %v", err)
	}
	if !cStats.Compacted {
		t.Fatalf("expected compaction of 2 parts, stats=%+v", cStats)
	}

	activeGen := col.currentMeta().Options.ColumnStore.ActiveManifest.Generation
	rows := typedColumnPartRowsForGeneration1778(t, d, col, activeGen)
	if len(rows) != 8 {
		t.Fatalf("compacted rows=%d want 8", len(rows))
	}
	expected := []string{
		"api:900:7",
		"api:300:3",
		"auth:950:11",
		"auth:600:9",
		"auth:100:5",
		"checkout:800:25",
		"checkout:400:18",
		"checkout:200:12",
	}
	for i, want := range expected {
		got := fmt.Sprintf("%s:%d:%d",
			rows[i].Values["ServiceName"].String,
			rows[i].Values["Timestamp"].Int64,
			rows[i].Values["DurationMs"].Int64,
		)
		if got != want {
			t.Fatalf("compacted row[%d]=%s want %s", i, got, want)
		}
	}

	// Verify filtered query still works accurately on mixed ASC/DESC sorted part.
	qRes, err := col.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
		Kind:        ColumnPhysicalQueryGroupCount,
		GroupColumn: "ServiceName",
		Predicates:  []ColumnPhysicalQueryPredicate{{Column: "ServiceName", Value: "auth"}},
	})
	if err != nil {
		t.Fatalf("RunColumnPhysicalQuery: %v", err)
	}
	if len(qRes.Groups) != 1 || qRes.Groups[0].Key != "auth" || qRes.Groups[0].Count != 3 {
		t.Fatalf("auth group count=%+v want auth=3", qRes.Groups)
	}
}

func TestOmitPrimaryKeyIndexForcedCompactionPreservesRepeatedIDs(t *testing.T) {
	dir := t.TempDir()
	d := openOmitPKTestDB6720(t, dir)
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	_, err := mgr.CreateCollection(&CollectionMeta{
		Name: "dup_logs",
		Options: CollectionOptions{
			PrimaryLayout: PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				OmitPrimaryKeyIndex:     true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				Columns: []ColumnStoreColumn{
					{Name: "ServiceName", Path: "ServiceName", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "Timestamp", Path: "Timestamp", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
				SortKey: []ColumnSortKey{
					{Column: "ServiceName", Desc: false},
					{Column: "Timestamp", Desc: true},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("dup_logs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Append two batches that reuse the exact same document ID.
	if _, err := col.InsertBatch([][]byte{[]byte("same-id")}, [][]byte{[]byte(`{"ServiceName":"auth","Timestamp":100}`)}); err != nil {
		t.Fatalf("InsertBatch(1): %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("same-id")}, [][]byte{[]byte(`{"ServiceName":"auth","Timestamp":200}`)}); err != nil {
		t.Fatalf("InsertBatch(2): %v", err)
	}

	ctx := context.Background()
	before, err := col.CountDocuments(ctx, DocumentFilter{}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments before force compact: %v", err)
	}
	if before.Count != 2 {
		t.Fatalf("count before force compact=%d want 2", before.Count)
	}

	stats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{Force: true})
	if err != nil {
		t.Fatalf("ColumnStoreCompact(Force: true): %v", err)
	}
	if !stats.Compacted || stats.RowsCompacted != 2 {
		t.Fatalf("force compact stats=%+v want Compacted=true RowsCompacted=2", stats)
	}

	after, err := col.CountDocuments(ctx, DocumentFilter{}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments after force compact: %v", err)
	}
	if after.Count != 2 {
		t.Fatalf("count after force compact=%d want 2", after.Count)
	}

	activeGen := col.currentMeta().Options.ColumnStore.ActiveManifest.Generation
	partRows := typedColumnPartRowsForGeneration1778(t, d, col, activeGen)
	if len(partRows) != 2 {
		t.Fatalf("compacted part rows=%d want 2", len(partRows))
	}
	if partRows[0].Values["Timestamp"].Int64 != 200 || partRows[1].Values["Timestamp"].Int64 != 100 {
		t.Fatalf("compacted timestamps=[%d, %d] want [200, 100]", partRows[0].Values["Timestamp"].Int64, partRows[1].Values["Timestamp"].Int64)
	}
}

func TestOmitPrimaryKeyIndexPrimaryScansFailClosed(t *testing.T) {
	dir := t.TempDir()
	d := openOmitPKTestDB6720(t, dir)
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	_, err := mgr.CreateCollection(&CollectionMeta{
		Name: "scan_fail_closed",
		Options: CollectionOptions{
			PrimaryLayout: PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled:             true,
				OmitPrimaryKeyIndex: true,
				RetainedPayload:     ColumnRetainedPayloadNone,
				Columns: []ColumnStoreColumn{
					{Name: "ServiceName", Path: "ServiceName", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "Timestamp", Path: "Timestamp", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("scan_fail_closed")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("r1")}, [][]byte{[]byte(`{"ServiceName":"auth","Timestamp":42}`)}); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	ctx := context.Background()
	if _, err := col.ScanBorrowedDocumentsFunc(10, func(BorrowedDocumentRecord) (bool, error) { return true, nil }); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
		t.Fatalf("ScanBorrowedDocumentsFunc err=%v want ErrPrimaryKeyIndexOmitted", err)
	}
	if _, err := col.ScanBorrowedDocumentsAfterFunc([]byte("a"), 10, func(BorrowedDocumentRecord) (bool, error) { return true, nil }); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
		t.Fatalf("ScanBorrowedDocumentsAfterFunc err=%v want ErrPrimaryKeyIndexOmitted", err)
	}
	if err := col.ScanBorrowedDocumentsParallel(ctx, ParallelRowScanOptions{}, func(int, func() (BorrowedDocumentRecord, bool, error)) error { return nil }); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
		t.Fatalf("ScanBorrowedDocumentsParallel err=%v want ErrPrimaryKeyIndexOmitted", err)
	}
	if _, err := col.ScanBorrowedDocumentsRangeFunc(PrimaryKeyRangeScanOptions{}, 10, func(BorrowedDocumentRecord) (bool, error) { return true, nil }); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
		t.Fatalf("ScanBorrowedDocumentsRangeFunc err=%v want ErrPrimaryKeyIndexOmitted", err)
	}
	if _, _, err := col.ScanDocuments(10); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
		t.Fatalf("ScanDocuments err=%v want ErrPrimaryKeyIndexOmitted", err)
	}
	if _, err := col.ScanDocumentIDsFunc(10, func([]byte) (bool, error) { return true, nil }); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
		t.Fatalf("ScanDocumentIDsFunc err=%v want ErrPrimaryKeyIndexOmitted", err)
	}
	if _, _, err := col.ScanDocumentIDsPhysicalFunc(10, func([]byte) (bool, error) { return true, nil }); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
		t.Fatalf("ScanDocumentIDsPhysicalFunc err=%v want ErrPrimaryKeyIndexOmitted", err)
	}
	filter := DocumentFilter{
		Predicates: []FieldPredicate{{Field: "ServiceName", Op: FilterOpEq, Value: FieldValue{Kind: FieldValueString, Str: "auth"}}},
	}
	if _, err := col.CountDocuments(ctx, filter, CountOptions{}); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
		t.Fatalf("filtered CountDocuments err=%v want ErrPrimaryKeyIndexOmitted", err)
	}
	if _, _, err := col.ScanDocumentsByFilter(ctx, filter, 10, 10); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
		t.Fatalf("ScanDocumentsByFilter err=%v want ErrPrimaryKeyIndexOmitted", err)
	}
	view, err := col.OpenCollectionReadView()
	if err != nil {
		t.Fatalf("OpenCollectionReadView: %v", err)
	}
	defer func() { _ = view.Close() }()
	if _, _, _, err := view.GetIntoWithFormat([]byte("r1"), nil); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
		t.Fatalf("CollectionReadView.GetIntoWithFormat err=%v want ErrPrimaryKeyIndexOmitted", err)
	}
}

func TestOmitPrimaryKeyIndexNativeCOWCountBeforeCheckpoint(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	database, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = database.Close() }()

	backend, err := database.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	if mgr.nativeJSON == nil {
		t.Fatal("expected native CommandWAL/COW manager")
	}
	_, err = mgr.CreateCollection(&CollectionMeta{
		Name: "native_logs",
		Options: CollectionOptions{
			PrimaryLayout: PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				OmitPrimaryKeyIndex:     true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				Columns: []ColumnStoreColumn{
					{Name: "ServiceName", Path: "ServiceName", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "Timestamp", Path: "Timestamp", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("native_logs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	ctx := context.Background()
	res0, err := col.CountDocuments(ctx, DocumentFilter{}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(0, pre-checkpoint): %v", err)
	}
	if res0.Count != 0 {
		t.Fatalf("count(0)=%d want 0", res0.Count)
	}

	if _, err := col.InsertBatch(
		[][]byte{[]byte("n1"), []byte("n2")},
		[][]byte{
			[]byte(`{"ServiceName":"auth","Timestamp":100,"Body":"a"}`),
			[]byte(`{"ServiceName":"api","Timestamp":200,"Body":"b"}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch(1): %v", err)
	}

	res1, err := col.CountDocuments(ctx, DocumentFilter{}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(1, pre-checkpoint): %v", err)
	}
	if res1.Count != 2 {
		t.Fatalf("count(1, pre-checkpoint)=%d want 2", res1.Count)
	}

	if _, err := col.InsertBatch(
		[][]byte{[]byte("n3"), []byte("n4"), []byte("n5")},
		[][]byte{
			[]byte(`{"ServiceName":"auth","Timestamp":300,"Body":"c"}`),
			[]byte(`{"ServiceName":"billing","Timestamp":400,"Body":"d"}`),
			[]byte(`{"ServiceName":"api","Timestamp":500,"Body":"e"}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch(2): %v", err)
	}

	res2, err := col.CountDocuments(ctx, DocumentFilter{}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(2, pre-checkpoint): %v", err)
	}
	if res2.Count != 5 {
		t.Fatalf("count(2, pre-checkpoint)=%d want 5", res2.Count)
	}

	if err := database.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	res3, err := col.CountDocuments(ctx, DocumentFilter{}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(post-checkpoint): %v", err)
	}
	if res3.Count != 5 {
		t.Fatalf("count(post-checkpoint)=%d want 5", res3.Count)
	}

	view, err := col.OpenCollectionReadView()
	if err != nil {
		t.Fatalf("OpenCollectionReadView (native): %v", err)
	}
	defer func() { _ = view.Close() }()
	if _, _, _, err := view.GetIntoWithFormat([]byte("n1"), nil); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
		t.Fatalf("native CollectionReadView.GetIntoWithFormat err=%v want ErrPrimaryKeyIndexOmitted", err)
	}

	tx, err := mgr.nativeJSON.Begin("native_logs")
	if err != nil {
		t.Fatalf("nativeJSON.Begin: %v", err)
	}
	defer func() { _ = tx.Close() }()
	if _, err := tx.DeleteBatch([][]byte{[]byte("n1")}); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
		t.Fatalf("NativeJSONTxn.DeleteBatch err=%v want ErrPrimaryKeyIndexOmitted", err)
	}
}
