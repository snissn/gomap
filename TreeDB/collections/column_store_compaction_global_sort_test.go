package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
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

func TestResolveGlobalSortMergeBucketWorkersAndBudget(t *testing.T) {
	const MiB = int64(1 << 20)
	const GiB = int64(1 << 30)

	cases := []struct {
		name              string
		explicitMemBudget int64
		nonEmptyBuckets   int
		maxProcs          int
		workersOverride   int
		autoTotalBudget   int64
		wantWorkers       int
		wantPerWorker     int64
	}{
		{
			name:            "auto_29GiB_16c_96buckets",
			nonEmptyBuckets: 96,
			maxProcs:        16,
			autoTotalBudget: 7 * GiB,
			wantWorkers:     globalSortMergeMaxBucketWorkers,
			wantPerWorker:   defaultGlobalSortMergeMemoryBudgetBytes,
		},
		{
			name:            "auto_8GiB_8c_96buckets",
			nonEmptyBuckets: 96,
			maxProcs:        8,
			autoTotalBudget: 2 * GiB,
			wantWorkers:     4,
			wantPerWorker:   defaultGlobalSortMergeMemoryBudgetBytes,
		},
		{
			name:            "auto_tight_gomemlimit_clamps_to_1",
			nonEmptyBuckets: 96,
			maxProcs:        16,
			autoTotalBudget: 341 * MiB,
			wantWorkers:     1,
			wantPerWorker:   341 * MiB,
		},
		{
			name:              "explicit_4KiB_tight_budget_clamps_to_1",
			explicitMemBudget: 4 << 10,
			nonEmptyBuckets:   8,
			maxProcs:          16,
			wantWorkers:       1,
			wantPerWorker:     4 << 10,
		},
		{
			name:              "explicit_128MiB_clamps_by_64MiB_floor",
			explicitMemBudget: 128 * MiB,
			nonEmptyBuckets:   10,
			maxProcs:          16,
			wantWorkers:       2,
			wantPerWorker:     64 * MiB,
		},
		{
			name:              "explicit_512MiB_splits_across_6_workers",
			explicitMemBudget: 512 * MiB,
			nonEmptyBuckets:   10,
			maxProcs:          16,
			wantWorkers:       6,
			wantPerWorker:     (512 * MiB) / 6,
		},
		{
			name:            "override_clamped_by_nonEmptyBuckets",
			nonEmptyBuckets: 2,
			maxProcs:        16,
			workersOverride: 4,
			autoTotalBudget: 4 * GiB,
			wantWorkers:     2,
			wantPerWorker:   defaultGlobalSortMergeMemoryBudgetBytes,
		},
		{
			name:              "override_with_tight_explicit_budget_splits_evenly",
			explicitMemBudget: 16 << 10,
			nonEmptyBuckets:   8,
			maxProcs:          16,
			workersOverride:   4,
			wantWorkers:       4,
			wantPerWorker:     4 << 10,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotWorkers, gotPerWorker := resolveGlobalSortMergeBucketWorkersAndBudgetWithInputs(
				tc.explicitMemBudget,
				tc.nonEmptyBuckets,
				tc.maxProcs,
				tc.workersOverride,
				tc.autoTotalBudget,
			)
			if gotWorkers != tc.wantWorkers || gotPerWorker != tc.wantPerWorker {
				t.Fatalf("got (workers=%d, perWorker=%d), want (workers=%d, perWorker=%d)",
					gotWorkers, gotPerWorker, tc.wantWorkers, tc.wantPerWorker)
			}
			if tc.explicitMemBudget > 0 && int64(gotWorkers)*gotPerWorker > tc.explicitMemBudget {
				t.Fatalf("workers(%d)*perWorker(%d)=%d exceeds explicitMemBudget=%d",
					gotWorkers, gotPerWorker, int64(gotWorkers)*gotPerWorker, tc.explicitMemBudget)
			}
		})
	}
}

func TestColumnStoreCompactGlobalSortMerge_ParallelParityAndSortOrder(t *testing.T) {
	ctx := context.Background()
	type rowKey struct {
		counterID int64
		eventDate string
		userID    int64
		url       string
		noteNull  bool
		note      string
	}
	compareRowKey := func(a, b rowKey) int {
		if a.counterID != b.counterID {
			if a.counterID < b.counterID {
				return -1
			}
			return 1
		}
		if a.eventDate != b.eventDate {
			if a.eventDate < b.eventDate {
				return -1
			}
			return 1
		}
		if a.userID != b.userID {
			if a.userID < b.userID {
				return -1
			}
			return 1
		}
		return 0
	}

	type compactRunResult struct {
		stats        ColumnStoreCompactStats
		parts        [][]rowKey
		orderedRows  []rowKey
		partsScanned int64
		partsPruned  int64
		aggCount     int64
		aggAvg       float64
		aggMinDate   string
		aggMaxDate   string
	}

	runWithWorkers := func(t *testing.T, omitPK bool, workers int) compactRunResult {
		t.Helper()
		prevWorkers := globalSortMergeBucketWorkersOverride
		globalSortMergeBucketWorkersOverride = workers
		defer func() { globalSortMergeBucketWorkersOverride = prevWorkers }()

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

		const numBatches = 16
		const rowsPerBatch = 60
		var sampleIDs [][]byte
		rowID := 0
		for b := 0; b < numBatches; b++ {
			ids := make([][]byte, rowsPerBatch)
			docs := make([][]byte, rowsPerBatch)
			for i := 0; i < rowsPerBatch; i++ {
				cid := int64((i*5+b)%300 + 1)
				if i == 7 {
					cid = 62
				}
				day := (b*5+i)%31 + 1
				dt := fmt.Sprintf("2013-07-%02d", day)
				uid := int64(math.MaxInt64/4) + int64(rowID*1013)
				u := fmt.Sprintf("https://example.com/%d/%d", cid, i%7)
				noteNull := rowID%5 == 0
				note := ""
				if !noteNull {
					note = fmt.Sprintf("note-%d", rowID%9)
				}
				id := []byte(fmt.Sprintf("hit-%06d", rowID))
				ids[i] = id
				if i == 0 || i == rowsPerBatch-1 {
					sampleIDs = append(sampleIDs, id)
				}
				var docObj map[string]any
				if noteNull {
					docObj = map[string]any{"CounterID": cid, "EventDate": dt, "UserID": uid, "URL": u, "Note": nil}
				} else {
					docObj = map[string]any{"CounterID": cid, "EventDate": dt, "UserID": uid, "URL": u, "Note": note}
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

		cStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			GlobalSortMerge:      true,
			TargetMergedPartRows: 80,
		})
		if err != nil {
			t.Fatalf("ColumnStoreCompact(workers=%d): %v", workers, err)
		}
		if !cStats.Compacted || cStats.RowsCompacted != numBatches*rowsPerBatch {
			t.Fatalf("workers=%d unexpected compact stats: %+v", workers, cStats)
		}
		if cStats.PartsAfter < 6 {
			t.Fatalf("workers=%d expected >= 6 L1 parts for parallel bucket coverage, got %d", workers, cStats.PartsAfter)
		}

		if err := col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
			t.Fatalf("AdvanceColumnAssetDurableFallback: %v", err)
		}
		if _, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{}); err != nil {
			t.Fatalf("ColumnAssetGC: %v", err)
		}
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

		if !omitPK {
			for _, id := range sampleIDs {
				doc, err := col2.Get(id)
				if err != nil || len(doc) == 0 {
					t.Fatalf("workers=%d Get(%q) after parallel GlobalSortMerge failed: docLen=%d err=%v", workers, string(id), len(doc), err)
				}
			}
		}

		preds := []ColumnZonePredicate{
			{Column: "CounterID", Op: ColumnZoneOpEq, IntVal: 62},
		}
		selStats, err := col2.ScanProjectedColumnsParallel(ctx, []string{"CounterID", "EventDate"}, ColumnarBatchScanOptions{
			Workers:        2,
			ZonePredicates: preds,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err != nil {
			t.Fatalf("selective scan: %v", err)
		}
		if selStats.PartsPruned == 0 {
			t.Fatalf("workers=%d expected PartsPruned > 0, got scanned=%d pruned=%d", workers, selStats.PartsScanned, selStats.PartsPruned)
		}

		var parts [][]rowKey
		_, err = col2.ScanProjectedColumnsParallel(ctx, []string{"CounterID", "EventDate", "UserID", "URL", "Note"}, ColumnarBatchScanOptions{
			Workers: 1,
		}, func(_ int, batch *ProjectedColumnBatch) error {
			partRows := make([]rowKey, 0, batch.Rows)
			for r := 0; r < batch.Rows; r++ {
				dt := batch.Columns[1].Dict[batch.Columns[1].DictCodes[r]]
				u := batch.Columns[3].Dict[batch.Columns[3].DictCodes[r]]
				noteNull := batch.Columns[4].Valid != nil && !batch.Columns[4].Valid[r]
				note := ""
				if !noteNull {
					note = batch.Columns[4].Dict[batch.Columns[4].DictCodes[r]]
				}
				row := rowKey{
					counterID: batch.Columns[0].Int64s[r],
					eventDate: dt,
					userID:    batch.Columns[2].Int64s[r],
					url:       u,
					noteNull:  noteNull,
					note:      note,
				}
				if len(partRows) > 0 && compareRowKey(partRows[len(partRows)-1], row) > 0 {
					return fmt.Errorf("part row out of sort order: prev=%+v cur=%+v", partRows[len(partRows)-1], row)
				}
				partRows = append(partRows, row)
			}
			if len(partRows) > 0 {
				parts = append(parts, partRows)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("workers=%d full scan: %v", workers, err)
		}

		// Order parts by their min SortKey and verify disjoint non-decreasing boundaries.
		sort.Slice(parts, func(i, j int) bool {
			return compareRowKey(parts[i][0], parts[j][0]) < 0
		})
		var ordered []rowKey
		for i := range parts {
			if i > 0 {
				prevMax := parts[i-1][len(parts[i-1])-1]
				curMin := parts[i][0]
				if compareRowKey(prevMax, curMin) > 0 {
					t.Fatalf("workers=%d overlapping part sort boundaries: part[%d].max=%+v > part[%d].min=%+v",
						workers, i-1, prevMax, i, curMin)
				}
			}
			ordered = append(ordered, parts[i]...)
		}

		aggRes, err := col2.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
			{Op: ColumnMetadataAggCountStar},
			{Op: ColumnMetadataAggAvg, Column: "UserID"},
			{Op: ColumnMetadataAggMin, Column: "EventDate"},
			{Op: ColumnMetadataAggMax, Column: "EventDate"},
		})
		if err != nil {
			t.Fatalf("workers=%d QueryColumnMetadataAggregates: %v", workers, err)
		}

		return compactRunResult{
			stats:        cStats,
			parts:        parts,
			orderedRows:  ordered,
			partsScanned: selStats.PartsScanned,
			partsPruned:  selStats.PartsPruned,
			aggCount:     aggRes.Values[0].Int64,
			aggAvg:       aggRes.Values[1].Float64,
			aggMinDate:   aggRes.Values[2].String,
			aggMaxDate:   aggRes.Values[3].String,
		}
	}

	for _, omitPK := range []bool{false, true} {
		name := "with_pk_index"
		if omitPK {
			name = "omit_pk_index"
		}
		t.Run(name, func(t *testing.T) {
			serial := runWithWorkers(t, omitPK, 1)
			parallel := runWithWorkers(t, omitPK, 4)

			if serial.stats.PartsAfter != parallel.stats.PartsAfter {
				t.Fatalf("PartsAfter mismatch: serial=%d parallel=%d", serial.stats.PartsAfter, parallel.stats.PartsAfter)
			}
			if serial.stats.RowsCompacted != parallel.stats.RowsCompacted {
				t.Fatalf("RowsCompacted mismatch: serial=%d parallel=%d", serial.stats.RowsCompacted, parallel.stats.RowsCompacted)
			}
			if serial.stats.NewGeneration != parallel.stats.NewGeneration {
				t.Fatalf("NewGeneration mismatch: serial=%d parallel=%d", serial.stats.NewGeneration, parallel.stats.NewGeneration)
			}
			if serial.partsPruned != parallel.partsPruned || serial.partsScanned != parallel.partsScanned {
				t.Fatalf("zone-map pruning mismatch: serial=(scanned=%d pruned=%d) parallel=(scanned=%d pruned=%d)",
					serial.partsScanned, serial.partsPruned, parallel.partsScanned, parallel.partsPruned)
			}
			if len(serial.parts) != len(parallel.parts) {
				t.Fatalf("part count mismatch: serial=%d parallel=%d", len(serial.parts), len(parallel.parts))
			}
			for pi := range serial.parts {
				if len(serial.parts[pi]) != len(parallel.parts[pi]) {
					t.Fatalf("part[%d] row count mismatch: serial=%d parallel=%d", pi, len(serial.parts[pi]), len(parallel.parts[pi]))
				}
			}
			if len(serial.orderedRows) != len(parallel.orderedRows) {
				t.Fatalf("ordered row count mismatch: serial=%d parallel=%d", len(serial.orderedRows), len(parallel.orderedRows))
			}
			for i := range serial.orderedRows {
				if serial.orderedRows[i] != parallel.orderedRows[i] {
					t.Fatalf("orderedRows[%d] mismatch:\nserial:   %+v\nparallel: %+v", i, serial.orderedRows[i], parallel.orderedRows[i])
				}
			}
			if serial.aggCount != parallel.aggCount || serial.aggMinDate != parallel.aggMinDate || serial.aggMaxDate != parallel.aggMaxDate {
				t.Fatalf("metadata aggregate mismatch: serial=(%d,%q,%q) parallel=(%d,%q,%q)",
					serial.aggCount, serial.aggMinDate, serial.aggMaxDate,
					parallel.aggCount, parallel.aggMinDate, parallel.aggMaxDate)
			}
			if math.Abs(serial.aggAvg-parallel.aggAvg) > 1e-6 {
				t.Fatalf("avg mismatch: serial=%f parallel=%f", serial.aggAvg, parallel.aggAvg)
			}
		})
	}
}

func TestColumnStoreCompactGlobalSortMerge_ParallelBoundedMemoryBudget(t *testing.T) {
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
		Name: "parallel_bounded",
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
	col, err := mgr.OpenCollection("parallel_bounded")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const numBatches = 12
	const rowsPerBatch = 60
	wantKeys := make([]int64, 0, numBatches*rowsPerBatch)
	seq := 0
	for b := 0; b < numBatches; b++ {
		ids := make([][]byte, rowsPerBatch)
		docs := make([][]byte, rowsPerBatch)
		for i := 0; i < rowsPerBatch; i++ {
			cid := int64((i*7+b)%240 + 1)
			uid := int64(seq*13 + 1)
			wantKeys = append(wantKeys, cid*1_000_000+uid)
			ids[i] = []byte(fmt.Sprintf("pb-%06d", seq))
			docs[i] = []byte(fmt.Sprintf(`{"CounterID":%d,"EventDate":"2013-07-%02d","UserID":%d,"Payload":"payload-%04d-xxxxxxxxxxxxxxxxxxxx"}`, cid, (i%28)+1, uid, seq))
			seq++
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch %d: %v", b, err)
		}
	}

	prevWorkers := globalSortMergeBucketWorkersOverride
	prevFanIn := globalSortMergeMaxFanInOverride
	globalSortMergeBucketWorkersOverride = 4
	globalSortMergeMaxFanInOverride = 2
	defer func() {
		globalSortMergeBucketWorkersOverride = prevWorkers
		globalSortMergeMaxFanInOverride = prevFanIn
	}()

	passesBefore := globalSortMergeIntermediatePasses.Load()
	cStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts:             true,
		GlobalSortMerge:                  true,
		TargetMergedPartRows:             90,
		GlobalSortMergeMemoryBudgetBytes: 16 << 10, // 4 KiB per worker across 4 workers
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact(parallel bounded memory): %v", err)
	}
	if !cStats.Compacted || cStats.RowsCompacted != len(wantKeys) {
		t.Fatalf("unexpected compact stats: %+v", cStats)
	}
	if globalSortMergeIntermediatePasses.Load() <= passesBefore {
		t.Fatalf("expected multi-pass external merges under parallel tight budget (before=%d after=%d)",
			passesBefore, globalSortMergeIntermediatePasses.Load())
	}

	var gotKeys []int64
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"CounterID", "UserID"}, ColumnarBatchScanOptions{Workers: 1}, func(_ int, batch *ProjectedColumnBatch) error {
		for r := 0; r < batch.Rows; r++ {
			gotKeys = append(gotKeys, batch.Columns[0].Int64s[r]*1_000_000+batch.Columns[1].Int64s[r])
		}
		return nil
	})
	if err != nil {
		t.Fatalf("full scan: %v", err)
	}
	sort.Slice(wantKeys, func(i, j int) bool { return wantKeys[i] < wantKeys[j] })
	sort.Slice(gotKeys, func(i, j int) bool { return gotKeys[i] < gotKeys[j] })
	if len(gotKeys) != len(wantKeys) {
		t.Fatalf("row count=%d want %d", len(gotKeys), len(wantKeys))
	}
	for i := range wantKeys {
		if gotKeys[i] != wantKeys[i] {
			t.Fatalf("key[%d]=%d want %d", i, gotKeys[i], wantKeys[i])
		}
	}
}

func TestColumnStoreCompactGlobalSortMerge_ParallelMidFlightCancelAndErrorCleanup(t *testing.T) {
	errInjected := errors.New("injected parallel bucket emit failure")

	cases := []struct {
		name      string
		cancelCtx bool
	}{
		{name: "mid_flight_ctx_cancel", cancelCtx: true},
		{name: "mid_flight_worker_error", cancelCtx: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			d := openGlobalSortCompactTestDB(t, dir)
			defer func() { _ = d.Close() }()
			mgr := NewCollectionManager(d)
			defer func() { _ = mgr.Close() }()

			cols := []ColumnStoreColumn{
				{Name: "CounterID", Path: "CounterID", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				{Name: "EventDate", Path: "EventDate", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
				{Name: "UserID", Path: "UserID", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				{Name: "URL", Path: "URL", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
			}
			meta := &CollectionMeta{
				Name: "hits",
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatJSON,
					PrimaryLayout:  PrimaryLayoutColumnShredded,
					ColumnStore: &ColumnStoreConfig{
						Enabled:                 true,
						OmitPrimaryKeyIndex:     false,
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

			const numBatches = 12
			const rowsPerBatch = 60
			rowID := 0
			for b := 0; b < numBatches; b++ {
				ids := make([][]byte, rowsPerBatch)
				docs := make([][]byte, rowsPerBatch)
				for i := 0; i < rowsPerBatch; i++ {
					cid := int64((i*7+b)%240 + 1)
					dt := fmt.Sprintf("2013-07-%02d", (b*3+i)%28+1)
					uid := int64(rowID*997 + 1)
					ids[i] = []byte(fmt.Sprintf("hit-%06d", rowID))
					docs[i] = []byte(fmt.Sprintf(`{"CounterID":%d,"EventDate":%q,"UserID":%d,"URL":"https://example.com/%d"}`, cid, dt, uid, cid))
					rowID++
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					t.Fatalf("InsertBatch %d: %v", b, err)
				}
			}
			if err := d.Checkpoint(); err != nil {
				t.Fatalf("pre-compact Checkpoint: %v", err)
			}

			registry := d.StableResourceIdentityPinRegistry()
			baselinePins := registry.ActivePins()
			baselineIdentities := registry.ActiveIdentities()
			beforeFiles := listColumnAssetSegmentFiles(t, d.ColumnAssetRootDir())

			prevWorkers := globalSortMergeBucketWorkersOverride
			globalSortMergeBucketWorkersOverride = 4
			defer func() { globalSortMergeBucketWorkersOverride = prevWorkers }()

			runCtx, cancel := context.WithCancel(context.Background())
			defer cancel()

			var emitted atomic.Int32
			restoreHook := setGlobalSortMergeBucketEmitTestHook(func(_ int) error {
				n := emitted.Add(1)
				if n == 2 {
					if tc.cancelCtx {
						cancel()
						return runCtx.Err()
					}
					return errInjected
				}
				return nil
			})
			defer restoreHook()

			_, err = col.ColumnStoreCompact(runCtx, ColumnStoreCompactOptions{
				MergeInsertOnlyParts: true,
				GlobalSortMerge:      true,
				TargetMergedPartRows: 60, // ~12 buckets across 4 workers
			})
			if tc.cancelCtx {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("expected context.Canceled, got %v", err)
				}
			} else {
				if !errors.Is(err, errInjected) {
					t.Fatalf("expected errInjected, got %v", err)
				}
			}
			if emitted.Load() < 2 {
				t.Fatalf("expected at least 2 bucket emits before abort, got %d", emitted.Load())
			}

			// Verify 0 leaked .tca segments on disk.
			afterFiles := listColumnAssetSegmentFiles(t, d.ColumnAssetRootDir())
			var leaked []string
			for path := range afterFiles {
				if _, existed := beforeFiles[path]; !existed {
					leaked = append(leaked, path)
				}
			}
			sort.Strings(leaked)
			if len(leaked) != 0 {
				t.Fatalf("leaked %d unpublished .tca segment(s) after parallel abort: %v", len(leaked), leaked)
			}

			// Verify 0 leaked StableResourceSet pins or identities.
			if got := registry.ActivePins(); got != baselinePins {
				t.Fatalf("active stable pins after abort=%d want baseline %d", got, baselinePins)
			}
			if got := registry.ActiveIdentities(); got != baselineIdentities {
				t.Fatalf("active stable identities after abort=%d want baseline %d", got, baselineIdentities)
			}

			// Verify 0 leaked spill temp directories under column-asset parent.
			spillParent := filepath.Dir(d.ColumnAssetRootDir())
			entries, readErr := os.ReadDir(spillParent)
			if readErr == nil {
				for _, entry := range entries {
					if strings.HasPrefix(entry.Name(), ".treedb-compact-spill-") {
						t.Fatalf("leaked spill directory after abort: %s", entry.Name())
					}
				}
			}

			// Verify pre-compaction data remains intact and readable.
			var count int
			_, scanErr := col.ScanProjectedColumnsParallel(context.Background(), []string{"CounterID"}, ColumnarBatchScanOptions{Workers: 1}, func(_ int, batch *ProjectedColumnBatch) error {
				count += batch.Rows
				return nil
			})
			if scanErr != nil {
				t.Fatalf("post-abort scan failed: %v", scanErr)
			}
			if count != numBatches*rowsPerBatch {
				t.Fatalf("post-abort row count=%d want %d", count, numBatches*rowsPerBatch)
			}
		})
	}
}
