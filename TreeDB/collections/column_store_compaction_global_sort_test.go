package collections

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func openGlobalSortCompactTestDB(t *testing.T, dir string) *backenddb.DB {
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

func TestColumnStoreCompactGlobalSortMerge_DisjointZoneMapsAndParity(t *testing.T) {
	ctx := context.Background()
	for _, omitPK := range []bool{false, true} {
		name := "with_pk_index"
		if omitPK {
			name = "omit_pk_index"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			d := openGlobalSortCompactTestDB(t, dir)
			mgr := NewCollectionManager(d)

			cols := []ColumnStoreColumn{
				{Name: "CounterID", Path: "CounterID", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				{Name: "EventDate", Path: "EventDate", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
				{Name: "UserID", Path: "UserID", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				{Name: "URL", Path: "URL", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
				{Name: "Note", Path: "Note", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
			}
			meta := &CollectionMeta{
				Name: "hits",
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatJSON,
					PrimaryLayout:  PrimaryLayoutColumnShredded,
					ColumnStore: &ColumnStoreConfig{
						Enabled:                 true,
						OmitPrimaryKeyIndex:     omitPK,
						Columns:                 cols,
						SortKey:                 []ColumnSortKey{{Column: "CounterID"}, {Column: "EventDate"}, {Column: "UserID"}},
						RetainedPayload:         ColumnRetainedPayloadNonColumn,
						RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
					},
				},
			}
			if _, err := mgr.CreateCollection(meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("hits")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			// Insert 12 overlapping batches where EVERY batch spans CounterID 1..240
			// and dates 2013-07-01..2013-07-31 so uncompacted parts cannot be pruned.
			type rowKey struct {
				counterID int64
				eventDate string
				userID    int64
				url       string
				noteNull  bool
				note      string
			}
			const numBatches = 12
			const rowsPerBatch = 40
			var expected []rowKey
			rowID := 0
			for b := 0; b < numBatches; b++ {
				ids := make([][]byte, rowsPerBatch)
				docs := make([][]byte, rowsPerBatch)
				for i := 0; i < rowsPerBatch; i++ {
					// Spread every batch across the full CounterID range [1..240].
					cid := int64((i*6)%240 + 1)
					if i == 10 {
						cid = 62
					}
					day := (b*3+i)%31 + 1
					dt := fmt.Sprintf("2013-07-%02d", day)
					uid := int64(math.MaxInt64/2) + int64(rowID*1013)
					u := fmt.Sprintf("https://example.com/%d/%d", cid, i%5)
					noteNull := rowID%4 == 0
					note := ""
					if !noteNull {
						note = fmt.Sprintf("note-%d", rowID%7)
					}
					expected = append(expected, rowKey{
						counterID: cid, eventDate: dt, userID: uid, url: u, noteNull: noteNull, note: note,
					})
					ids[i] = []byte(fmt.Sprintf("hit-%06d", rowID))
					var docObj map[string]any
					if noteNull {
						docObj = map[string]any{
							"CounterID": cid, "EventDate": dt, "UserID": uid, "URL": u, "Note": nil,
						}
					} else {
						docObj = map[string]any{
							"CounterID": cid, "EventDate": dt, "UserID": uid, "URL": u, "Note": note,
						}
					}
					raw, err := json.Marshal(docObj)
					if err != nil {
						t.Fatalf("marshal: %v", err)
					}
					docs[i] = raw
					rowID++
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					t.Fatalf("InsertBatch batch %d: %v", b, err)
				}
			}

			// Pre-compaction: selective query on CounterID=62 scans all 12 overlapping parts.
			preds := []ColumnZonePredicate{
				{Column: "CounterID", Op: ColumnZoneOpEq, IntVal: 62},
				{Column: "EventDate", Op: ColumnZoneOpGte, IsString: true, StrVal: "2013-07-01"},
				{Column: "EventDate", Op: ColumnZoneOpLte, IsString: true, StrVal: "2013-07-31"},
			}
			preStats, err := col.ScanProjectedColumnsParallel(ctx, []string{"CounterID", "EventDate"}, ColumnarBatchScanOptions{
				Workers:        2,
				ZonePredicates: preds,
			}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
			if err != nil {
				t.Fatalf("pre-compact scan: %v", err)
			}
			if preStats.PartsScanned != numBatches || preStats.PartsPruned != 0 {
				t.Fatalf("expected 0 pruned parts before compaction, got scanned=%d pruned=%d", preStats.PartsScanned, preStats.PartsPruned)
			}

			// Run global sort-merged compaction targeting ~80 rows/part (~6 disjoint L1 parts).
			cStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
				MergeInsertOnlyParts: true,
				GlobalSortMerge:      true,
				TargetMergedPartRows: 80,
			})
			if err != nil {
				t.Fatalf("ColumnStoreCompact(GlobalSortMerge): %v", err)
			}
			if !cStats.Compacted {
				t.Fatalf("expected Compacted=true")
			}
			if cStats.PartsBefore != numBatches {
				t.Fatalf("PartsBefore=%d want %d", cStats.PartsBefore, numBatches)
			}
			if cStats.PartsAfter < 3 || cStats.PartsAfter > 8 {
				t.Fatalf("PartsAfter=%d want in [3,8]", cStats.PartsAfter)
			}
			if cStats.RowsCompacted != len(expected) {
				t.Fatalf("RowsCompacted=%d want %d", cStats.RowsCompacted, len(expected))
			}

			// Advance fallback + GC superseded L0 segments.
			if err := col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
				t.Fatalf("AdvanceColumnAssetDurableFallback: %v", err)
			}
			if _, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{}); err != nil {
				t.Fatalf("ColumnAssetGC: %v", err)
			}

			// Close & reopen to verify full crash-safe durability.
			if err := mgr.Close(); err != nil {
				t.Fatalf("mgr.Close: %v", err)
			}
			if err := d.Close(); err != nil {
				t.Fatalf("d.Close: %v", err)
			}
			d2, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
			if err != nil {
				t.Fatalf("reopen db: %v", err)
			}
			defer func() { _ = d2.Close() }()
			mgr2 := NewCollectionManager(d2)
			defer func() { _ = mgr2.Close() }()
			col2, err := mgr2.OpenCollection("hits")
			if err != nil {
				t.Fatalf("reopen hits: %v", err)
			}

			// Post-compaction selective scan MUST prune most L1 parts!
			postStats, err := col2.ScanProjectedColumnsParallel(ctx, []string{"CounterID", "EventDate"}, ColumnarBatchScanOptions{
				Workers:        2,
				ZonePredicates: preds,
			}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
			if err != nil {
				t.Fatalf("post-compact selective scan: %v", err)
			}
			if postStats.PartsPruned == 0 {
				t.Fatalf("expected PartsPruned > 0 after global sort-merge compaction, got scanned=%d pruned=%d", postStats.PartsScanned, postStats.PartsPruned)
			}
			if int(postStats.PartsScanned+postStats.PartsPruned) != cStats.PartsAfter {
				t.Fatalf("post total parts=%d want %d", postStats.PartsScanned+postStats.PartsPruned, cStats.PartsAfter)
			}

			// Full scan parity: every single row & column value matches 100%.
			var got []rowKey
			_, err = col2.ScanProjectedColumnsParallel(ctx, []string{"CounterID", "EventDate", "UserID", "URL", "Note"}, ColumnarBatchScanOptions{
				Workers: 1,
			}, func(_ int, batch *ProjectedColumnBatch) error {
				for r := 0; r < batch.Rows; r++ {
					dt := batch.Columns[1].Dict[batch.Columns[1].DictCodes[r]]
					u := batch.Columns[3].Dict[batch.Columns[3].DictCodes[r]]
					noteNull := batch.Columns[4].Valid != nil && !batch.Columns[4].Valid[r]
					note := ""
					if !noteNull {
						note = batch.Columns[4].Dict[batch.Columns[4].DictCodes[r]]
					}
					got = append(got, rowKey{
						counterID: batch.Columns[0].Int64s[r],
						eventDate: dt,
						userID:    batch.Columns[2].Int64s[r],
						url:       u,
						noteNull:  noteNull,
						note:      note,
					})
				}
				return nil
			})
			if err != nil {
				t.Fatalf("post-compact full scan: %v", err)
			}
			if len(got) != len(expected) {
				t.Fatalf("row count=%d want %d", len(got), len(expected))
			}
			sortRows := func(s []rowKey) {
				sort.Slice(s, func(i, j int) bool {
					if s[i].counterID != s[j].counterID {
						return s[i].counterID < s[j].counterID
					}
					if s[i].eventDate != s[j].eventDate {
						return s[i].eventDate < s[j].eventDate
					}
					return s[i].userID < s[j].userID
				})
			}
			sortRows(expected)
			sortRows(got)
			for i := range expected {
				if expected[i] != got[i] {
					t.Fatalf("row[%d] mismatch:\ngot:  %+v\nwant: %+v", i, got[i], expected[i])
				}
			}

			// Metadata aggregates (Q3 overflowing AVG(UserID) + Q6 MIN/MAX(EventDate)) still work cleanly!
			aggRes, err := col2.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
				{Op: ColumnMetadataAggCountStar},
				{Op: ColumnMetadataAggAvg, Column: "UserID"},
				{Op: ColumnMetadataAggMin, Column: "EventDate"},
				{Op: ColumnMetadataAggMax, Column: "EventDate"},
			})
			if err != nil {
				t.Fatalf("QueryColumnMetadataAggregates after global sort-merge: %v", err)
			}
			if aggRes.Values[0].Int64 != int64(len(expected)) {
				t.Fatalf("meta count=%d want %d", aggRes.Values[0].Int64, len(expected))
			}
			if !aggRes.Values[1].HasValue || !aggRes.Values[1].IsFloat {
				t.Fatalf("meta avg UserID=%+v", aggRes.Values[1])
			}
			if aggRes.Values[2].String != "2013-07-01" || aggRes.Values[3].String != "2013-07-31" {
				t.Fatalf("meta min/max EventDate=(%q, %q) want (2013-07-01, 2013-07-31)", aggRes.Values[2].String, aggRes.Values[3].String)
			}
		})
	}
}

func TestColumnStoreCompactGlobalSortMerge_SkewedKeysBoundedMemoryBudget(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d := openGlobalSortCompactTestDB(t, dir)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	cols := []ColumnStoreColumn{
		{Name: "CounterID", Path: "CounterID", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "EventDate", Path: "EventDate", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "UserID", Path: "UserID", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "Payload", Path: "Payload", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	meta := &CollectionMeta{
		Name: "skewed_hits",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				OmitPrimaryKeyIndex:     true,
				Columns:                 cols,
				SortKey:                 []ColumnSortKey{{Column: "CounterID"}, {Column: "EventDate"}, {Column: "UserID"}},
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("skewed_hits")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Insert 10 batches where EVERY row shares identical CounterID=62 and
	// EventDate="2013-07-14", forcing splitter collapse into 1 skewed bucket,
	// while UserID spans [1..600] unsorted across batches.
	const numBatches = 10
	const rowsPerBatch = 60
	wantUsers := make([]int64, 0, numBatches*rowsPerBatch)
	seq := 0
	for b := 0; b < numBatches; b++ {
		ids := make([][]byte, rowsPerBatch)
		docs := make([][]byte, rowsPerBatch)
		for i := 0; i < rowsPerBatch; i++ {
			uid := int64((i*numBatches + b) + 1)
			wantUsers = append(wantUsers, uid)
			ids[i] = []byte(fmt.Sprintf("sk-%06d", seq))
			docs[i] = []byte(fmt.Sprintf(`{"CounterID":62,"EventDate":"2013-07-14","UserID":%d,"Payload":"payload-value-%04d-xxxxxxxxxxxxxxxx"}`, uid, seq))
			seq++
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch %d: %v", b, err)
		}
	}

	// Enforce a tight 4 KiB memory budget and capped 2-way merge fan-in so
	// Phase 3 MUST spill >= 3 bounded external sorted runs per bucket and
	// execute multi-pass intermediate merges before streaming into disjoint L1 parts.
	prevFanIn := globalSortMergeMaxFanInOverride
	globalSortMergeMaxFanInOverride = 2
	defer func() { globalSortMergeMaxFanInOverride = prevFanIn }()

	passesBefore := globalSortMergeIntermediatePasses.Load()
	cStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts:             true,
		GlobalSortMerge:                  true,
		TargetMergedPartRows:             150,
		GlobalSortMergeMemoryBudgetBytes: 4 << 10,
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact(skewed + tight budget): %v", err)
	}
	if globalSortMergeIntermediatePasses.Load() <= passesBefore {
		t.Fatalf("expected multi-pass intermediate merge to execute (passes before=%d after=%d)", passesBefore, globalSortMergeIntermediatePasses.Load())
	}
	if !cStats.Compacted || cStats.RowsCompacted != len(wantUsers) {
		t.Fatalf("unexpected compact stats: %+v", cStats)
	}
	if cStats.PartsAfter < 4 {
		t.Fatalf("expected >= 4 bounded L1 parts, got %d", cStats.PartsAfter)
	}

	// Verify exact row parity AND that selective UserID predicate prunes parts!
	var gotUsers []int64
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"UserID"}, ColumnarBatchScanOptions{Workers: 1}, func(_ int, batch *ProjectedColumnBatch) error {
		gotUsers = append(gotUsers, batch.Columns[0].Int64s...)
		return nil
	})
	if err != nil {
		t.Fatalf("full scan: %v", err)
	}
	sort.Slice(wantUsers, func(i, j int) bool { return wantUsers[i] < wantUsers[j] })
	sort.Slice(gotUsers, func(i, j int) bool { return gotUsers[i] < gotUsers[j] })
	if len(gotUsers) != len(wantUsers) {
		t.Fatalf("len=%d want %d", len(gotUsers), len(wantUsers))
	}
	for i := range wantUsers {
		if gotUsers[i] != wantUsers[i] {
			t.Fatalf("user[%d]=%d want %d", i, gotUsers[i], wantUsers[i])
		}
	}

	pruneStats, err := col.ScanProjectedColumnsParallel(ctx, []string{"UserID"}, ColumnarBatchScanOptions{
		Workers: 2,
		ZonePredicates: []ColumnZonePredicate{
			{Column: "UserID", Op: ColumnZoneOpEq, IntVal: 42},
		},
	}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
	if err != nil {
		t.Fatalf("selective scan: %v", err)
	}
	if pruneStats.PartsPruned == 0 {
		t.Fatalf("expected PartsPruned > 0 on UserID=42 across externally merged L1 parts, got scanned=%d pruned=%d", pruneStats.PartsScanned, pruneStats.PartsPruned)
	}
}

func TestCompactSortBucketIncrementalEstimatedBytes(t *testing.T) {
	specs := []ColumnStoreColumn{
		{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64},
		{Name: "tag", Path: "tag", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true},
		{Name: "ok", Path: "ok", ValueType: ColumnStoreValueBool},
	}
	src := newCompactSortBucket(specs, 4)
	for i := 0; i < 4; i++ {
		id := []byte(fmt.Sprintf("r-%d", i))
		src.idArena = append(src.idArena, id...)
		src.idOffsets = append(src.idOffsets, len(src.idArena))
		src.cols[0].i64 = append(src.cols[0].i64, int64(i))
		if i == 2 {
			src.cols[1].ensureFlags(i)
			src.cols[1].flags = append(src.cols[1].flags, compactFlagNull)
			src.cols[1].codes = append(src.cols[1].codes, 0)
		} else {
			if src.cols[1].flags != nil {
				src.cols[1].flags = append(src.cols[1].flags, compactFlagPresent)
			}
			s := fmt.Sprintf("val-%d", i%2)
			code, ok := src.cols[1].dictMap[s]
			if !ok {
				code = uint32(len(src.cols[1].dict))
				src.cols[1].dict = append(src.cols[1].dict, s)
				src.cols[1].dictBytes += int64(len(s)) + 16
				src.cols[1].dictMap[s] = code
			}
			src.cols[1].codes = append(src.cols[1].codes, code)
		}
		src.cols[2].bools = append(src.cols[2].bools, i%2 == 0)
		src.rows++
	}
	src.recomputeEstimatedBytes()

	dst := newCompactSortBucket(specs, 0)
	for i := 0; i < src.rows; i++ {
		dst.appendRowFrom(src, i)
		inc := dst.estimatedBytes()
		recomp := dst.recomputeEstimatedBytes()
		if inc != recomp {
			t.Fatalf("row %d: incremental estimatedBytes()=%d != recomputeEstimatedBytes()=%d", i, inc, recomp)
		}
	}
}
