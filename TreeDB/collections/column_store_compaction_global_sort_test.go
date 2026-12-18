package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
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

func createGlobalSortHitsSchemaCollection(t *testing.T, mgr *CollectionManager, name string, omitPK bool) *Collection {
	t.Helper()
	cols := []ColumnStoreColumn{
		{Name: "CounterID", Path: "CounterID", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "EventDate", Path: "EventDate", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "UserID", Path: "UserID", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "URL", Path: "URL", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "Note", Path: "Note", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	meta := &CollectionMeta{
		Name: name,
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
	col, err := mgr.OpenCollection(name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	return col
}

type i6FastCompactColSpec struct {
	name   string
	vt     string
	dict   bool
	isNull bool
}

func i6FastCompactBuildCollection(t testing.TB, mgr *CollectionManager, name string, omitPK bool, specs []i6FastCompactColSpec, sortKey []ColumnSortKey) *Collection {
	t.Helper()
	cols := make([]ColumnStoreColumn, len(specs))
	for i, sp := range specs {
		cols[i] = ColumnStoreColumn{
			Name:       sp.name,
			Path:       sp.name,
			ValueType:  ColumnStoreValueType(sp.vt),
			Dictionary: sp.dict,
			Nullable:   sp.isNull,
			Owner:      TypedStorageOwnerColumnPart,
		}
	}
	meta := &CollectionMeta{
		Name: name,
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				OmitPrimaryKeyIndex:     omitPK,
				Columns:                 cols,
				SortKey:                 sortKey,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	return col
}

func createGlobalSortPayloadSchemaCollection(t *testing.T, mgr *CollectionManager, name string, omitPK bool) *Collection {
	t.Helper()
	return i6FastCompactBuildCollection(t, mgr, name, omitPK, []i6FastCompactColSpec{
		{name: "CounterID", vt: string(ColumnStoreValueInt64)},
		{name: "EventDate", vt: string(ColumnStoreValueString), dict: true},
		{name: "UserID", vt: "int64"},
		{name: "Payload", vt: "string", dict: true},
	}, []ColumnSortKey{{Column: "CounterID"}, {Column: "EventDate"}, {Column: "UserID"}})
}

func runGlobalSortMergeCompactWithAutoCodec(ctx context.Context, col *Collection, targetRows int, memBudget int64, autoCodec bool) (compacted bool, partsBefore, partsAfter, rowsCompacted int, newGen uint64, err error) {
	if autoCodec {
		cStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts:             true,
			GlobalSortMerge:                  true,
			TargetMergedPartRows:             targetRows,
			GlobalSortMergeMemoryBudgetBytes: memBudget,
			TypedColumnCompression:           "auto",
		})
		return cStats.Compacted, cStats.PartsBefore, cStats.PartsAfter, cStats.RowsCompacted, cStats.NewGeneration, err
	}
	cStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts:             true,
		GlobalSortMerge:                  true,
		TargetMergedPartRows:             targetRows,
		GlobalSortMergeMemoryBudgetBytes: memBudget,
	})
	return cStats.Compacted, cStats.PartsBefore, cStats.PartsAfter, cStats.RowsCompacted, cStats.NewGeneration, err
}

func runGlobalSortMergeCompact(ctx context.Context, col *Collection, targetRows int, memBudget int64) (compacted bool, partsBefore, partsAfter, rowsCompacted int, newGen uint64, err error) {
	return runGlobalSortMergeCompactWithAutoCodec(ctx, col, targetRows, memBudget, false)
}

func globalSortFixtureCloser(t *testing.T, mgr *CollectionManager, d *backenddb.DB) func() {
	t.Helper()
	closeFixture := sync.OnceFunc(func() {
		if err := errors.Join(mgr.Close(), d.Close()); err != nil {
			t.Fatalf("close global sort fixture: %v", err)
		}
	})
	t.Cleanup(closeFixture)
	return closeFixture
}

func checkGlobalSortGC(t *testing.T, ctx context.Context, col *Collection, root string) {
	t.Helper()
	before := listColumnAssetSegmentFiles(t, root)
	stats, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{})
	if rootpublication.StableRelativeNamespaceSupported() {
		if err != nil {
			t.Fatalf("ColumnAssetGC: %v", err)
		}
		return
	}
	if !errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) || stats.SegmentsDeleted != 0 {
		t.Fatalf("expected destructive GC refusal, stats=%+v err=%v", stats, err)
	}
	if after := listColumnAssetSegmentFiles(t, root); !maps.Equal(after, before) {
		t.Fatalf("segments changed after refused GC: got %v want %v", after, before)
	}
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
			closeFixture := globalSortFixtureCloser(t, mgr, d)
			col := createGlobalSortHitsSchemaCollection(t, mgr, "hits", omitPK)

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
			compacted, partsBefore, partsAfter, rowsCompacted, _, err := runGlobalSortMergeCompact(ctx, col, 80, 0)
			if err != nil {
				t.Fatalf("ColumnStoreCompact(GlobalSortMerge): %v", err)
			}
			if !compacted {
				t.Fatalf("expected Compacted=true")
			}
			if partsBefore != numBatches {
				t.Fatalf("PartsBefore=%d want %d", partsBefore, numBatches)
			}
			if partsAfter < 3 || partsAfter > 8 {
				t.Fatalf("PartsAfter=%d want in [3,8]", partsAfter)
			}
			if rowsCompacted != len(expected) {
				t.Fatalf("RowsCompacted=%d want %d", rowsCompacted, len(expected))
			}

			// Advance fallback + GC superseded L0 segments.
			if err := col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
				t.Fatalf("AdvanceColumnAssetDurableFallback: %v", err)
			}
			checkGlobalSortGC(t, ctx, col, d.ColumnAssetRootDir())

			// Close & reopen to verify full crash-safe durability.
			closeFixture()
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
			if int(postStats.PartsScanned+postStats.PartsPruned) != partsAfter {
				t.Fatalf("post total parts=%d want %d", postStats.PartsScanned+postStats.PartsPruned, partsAfter)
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

	col := createGlobalSortPayloadSchemaCollection(t, mgr, "skewed_hits", true)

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
	compacted, _, partsAfter, rowsCompacted, _, err := runGlobalSortMergeCompact(ctx, col, 150, 4<<10)
	if err != nil {
		t.Fatalf("ColumnStoreCompact(skewed + tight budget): %v", err)
	}
	if globalSortMergeIntermediatePasses.Load() <= passesBefore {
		t.Fatalf("expected multi-pass intermediate merge to execute (passes before=%d after=%d)", passesBefore, globalSortMergeIntermediatePasses.Load())
	}
	if !compacted || rowsCompacted != len(wantUsers) {
		t.Fatalf("unexpected compact stats: compacted=%v rows=%d", compacted, rowsCompacted)
	}
	if partsAfter < 4 {
		t.Fatalf("expected >= 4 bounded L1 parts, got %d", partsAfter)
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
			wantWorkers:     8,
			wantPerWorker:   256 * MiB,
		},
		{
			name:            "auto_16GiB_16c_96buckets",
			nonEmptyBuckets: 96,
			maxProcs:        16,
			autoTotalBudget: 4 * GiB,
			wantWorkers:     globalSortMergeMaxBucketWorkers,
			wantPerWorker:   (4 * GiB) / int64(globalSortMergeMaxBucketWorkers),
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
			name:              "explicit_512MiB_splits_across_8_workers",
			explicitMemBudget: 512 * MiB,
			nonEmptyBuckets:   10,
			maxProcs:          16,
			wantWorkers:       8,
			wantPerWorker:     64 * MiB,
		},
		{
			name:              "explicit_1GiB_scales_to_max_bucket_workers",
			explicitMemBudget: 1 * GiB,
			nonEmptyBuckets:   24,
			maxProcs:          16,
			wantWorkers:       globalSortMergeMaxBucketWorkers,
			wantPerWorker:     (1 * GiB) / int64(globalSortMergeMaxBucketWorkers),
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

func TestGlobalSortMerge_ParallelParityAndSortOrder(t *testing.T) {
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
		partsBefore   int
		partsAfter    int
		rowsCompacted int
		newGeneration uint64
		parts         [][]rowKey
		orderedRows   []rowKey
		partsScanned  int64
		partsPruned   int64
		aggCount      int64
		aggAvg        float64
		aggMinDate    string
		aggMaxDate    string
	}

	runWithWorkers := func(t *testing.T, omitPK bool, workers int) compactRunResult {
		t.Helper()
		prevWorkers := globalSortMergeBucketWorkersOverride
		globalSortMergeBucketWorkersOverride = workers
		defer func() { globalSortMergeBucketWorkersOverride = prevWorkers }()

		dir := t.TempDir()
		d := openGlobalSortCompactTestDB(t, dir)
		mgr := NewCollectionManager(d)
		closeFixture := globalSortFixtureCloser(t, mgr, d)
		col := createGlobalSortHitsSchemaCollection(t, mgr, "hits", omitPK)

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

		compacted, partsBefore, partsAfter, rowsCompacted, newGen, err := runGlobalSortMergeCompact(ctx, col, 80, 0)
		if err != nil {
			t.Fatalf("global sort compact (workers=%d): %v", workers, err)
		}
		if !compacted || rowsCompacted != numBatches*rowsPerBatch {
			t.Fatalf("workers=%d unexpected compact stats: compacted=%v rows=%d", workers, compacted, rowsCompacted)
		}
		if partsAfter < 6 {
			t.Fatalf("workers=%d expected >= 6 L1 parts for parallel bucket coverage, got %d", workers, partsAfter)
		}

		if err := col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
			t.Fatalf("AdvanceColumnAssetDurableFallback: %v", err)
		}
		checkGlobalSortGC(t, ctx, col, d.ColumnAssetRootDir())
		closeFixture()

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
			partsBefore:   partsBefore,
			partsAfter:    partsAfter,
			rowsCompacted: rowsCompacted,
			newGeneration: newGen,
			parts:         parts,
			orderedRows:   ordered,
			partsScanned:  selStats.PartsScanned,
			partsPruned:   selStats.PartsPruned,
			aggCount:      aggRes.Values[0].Int64,
			aggAvg:        aggRes.Values[1].Float64,
			aggMinDate:    aggRes.Values[2].String,
			aggMaxDate:    aggRes.Values[3].String,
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

			if serial.partsBefore != parallel.partsBefore {
				t.Fatalf("PartsBefore mismatch: serial=%d parallel=%d", serial.partsBefore, parallel.partsBefore)
			}
			if serial.partsAfter != parallel.partsAfter {
				t.Fatalf("PartsAfter mismatch: serial=%d parallel=%d", serial.partsAfter, parallel.partsAfter)
			}
			if serial.rowsCompacted != parallel.rowsCompacted {
				t.Fatalf("RowsCompacted mismatch: serial=%d parallel=%d", serial.rowsCompacted, parallel.rowsCompacted)
			}
			if serial.newGeneration != parallel.newGeneration {
				t.Fatalf("NewGeneration mismatch: serial=%d parallel=%d", serial.newGeneration, parallel.newGeneration)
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

func TestGlobalSortMerge_ParallelBoundedMemoryBudget(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d := openGlobalSortCompactTestDB(t, dir)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()
	col := createGlobalSortPayloadSchemaCollection(t, mgr, "parallel_bounded", true)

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
	compacted, _, _, rowsCompacted, _, err := runGlobalSortMergeCompact(ctx, col, 90, 16<<10) // 4 KiB per worker across 4 workers
	if err != nil {
		t.Fatalf("parallel bounded memory compact: %v", err)
	}
	if !compacted || rowsCompacted != len(wantKeys) {
		t.Fatalf("unexpected compact stats: compacted=%v rows=%d want=%d", compacted, rowsCompacted, len(wantKeys))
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

func TestGlobalSortMerge_ParallelMidFlightCancelAndErrorCleanup(t *testing.T) {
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
			col := createGlobalSortHitsSchemaCollection(t, mgr, "hits", false)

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
					docs[i] = []byte(fmt.Sprintf(`{"CounterID":%d,"EventDate":%q,"UserID":%d,"URL":"https://example.com/%d","Note":null}`, cid, dt, uid, cid))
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

			_, _, _, _, _, err := runGlobalSortMergeCompact(runCtx, col, 60, 0) // ~12 buckets across 4 workers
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

			// Workers can finish additional parts while the abort propagates.
			afterFiles := listColumnAssetSegmentFiles(t, d.ColumnAssetRootDir())
			for path, size := range beforeFiles {
				if got, ok := afterFiles[path]; !ok || got != size {
					t.Fatalf("preexisting segment %q changed after parallel abort: present=%t size=%d want %d", path, ok, got, size)
				}
			}
			extra := len(afterFiles) - len(beforeFiles)
			if rootpublication.StableRelativeNamespaceSupported() {
				if extra != 0 {
					t.Fatalf("leaked %d unpublished segments after parallel abort: %v", extra, afterFiles)
				}
			} else if extra < int(emitted.Load()) {
				t.Fatalf("retained %d segments after parallel abort, want at least %d emitted parts", extra, emitted.Load())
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

func TestI6FastCompactResolveScatterWorkers(t *testing.T) {
	const MiB = int64(1 << 20)
	const GiB = int64(1 << 30)

	cases := []struct {
		name              string
		explicitMemBudget int64
		numParts          int
		maxProcs          int
		workersOverride   int
		autoTotalBudget   int64
		wantWorkers       int
	}{
		{
			name:            "auto_29GiB_16c_64parts",
			numParts:        64,
			maxProcs:        16,
			autoTotalBudget: 7 * GiB,
			wantWorkers:     globalSortMaxWorkers,
		},
		{
			name:            "auto_8GiB_8c_64parts",
			numParts:        64,
			maxProcs:        8,
			autoTotalBudget: 2 * GiB,
			wantWorkers:     8,
		},
		{
			name:            "auto_tight_gomemlimit_clamps_to_1",
			numParts:        64,
			maxProcs:        16,
			autoTotalBudget: 200 * MiB,
			wantWorkers:     1,
		},
		{
			name:              "explicit_4KiB_clamps_to_1",
			explicitMemBudget: 4 << 10,
			numParts:          32,
			maxProcs:          16,
			wantWorkers:       1,
		},
		{
			name:              "explicit_128MiB_clamps_to_2",
			explicitMemBudget: 128 * MiB,
			numParts:          32,
			maxProcs:          16,
			wantWorkers:       2,
		},
		{
			name:              "explicit_1GiB_scales_to_max",
			explicitMemBudget: 1 * GiB,
			numParts:          32,
			maxProcs:          16,
			wantWorkers:       globalSortMaxWorkers,
		},
		{
			name:            "capped_by_numParts",
			numParts:        3,
			maxProcs:        16,
			autoTotalBudget: 7 * GiB,
			wantWorkers:     3,
		},
		{
			name:            "override_capped_by_numParts",
			numParts:        5,
			maxProcs:        16,
			workersOverride: 8,
			autoTotalBudget: 7 * GiB,
			wantWorkers:     5,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveGlobalSortScatterWorkersWithInputs(
				tc.explicitMemBudget,
				tc.numParts,
				tc.maxProcs,
				tc.workersOverride,
				tc.autoTotalBudget,
			)
			if got != tc.wantWorkers {
				t.Fatalf("resolveGlobalSortScatterWorkersWithInputs()=%d want %d", got, tc.wantWorkers)
			}
		})
	}
}

func i6FastCompactCreateMultiTypeCollection(t testing.TB, mgr *CollectionManager, name string, omitPK bool) *Collection {
	t.Helper()
	return i6FastCompactBuildCollection(t, mgr, name, omitPK, []i6FastCompactColSpec{
		{name: "KeyID", vt: "int64"},
		{name: "Region", vt: "string", dict: true},
		{name: "Seq", vt: "int64"},
		{name: "I32", vt: "int32"},
		{name: "U32", vt: "uint32"},
		{name: "Score", vt: "double"},
		{name: "Ratio", vt: "float32"},
		{name: "Active", vt: "bool"},
		{name: "OptInt", vt: "int64", isNull: true},
		{name: "OptFlag", vt: "bool", isNull: true},
		{name: "Tag", vt: "string", dict: true},
		{name: "Note", vt: "string", dict: true, isNull: true},
	}, []ColumnSortKey{{Column: "KeyID"}, {Column: "Region"}, {Column: "Seq"}})
}

func i6FastCompactSeedMultiTypeBatches(t testing.TB, col *Collection, numBatches, rowsPerBatch int) {
	t.Helper()
	regions := []string{"us-east", "us-west", "eu-central", "ap-south", "sa-east", "ca-central"}
	seq := 0
	for b := 0; b < numBatches; b++ {
		ids := make([][]byte, rowsPerBatch)
		docs := make([][]byte, rowsPerBatch)
		for i := 0; i < rowsPerBatch; i++ {
			kid := int64((i*11+b*3)%200 + 1)
			reg := regions[(b+i)%len(regions)]
			uSeq := int64(seq*17 + 1)
			i32 := int32((seq % 5000) - 2500)
			u32 := uint32(seq * 7)
			score := float64(seq%1000) * 0.25
			ratio := float32(seq%100) * 0.125
			active := seq%2 == 0
			tag := fmt.Sprintf("tag-%03d", seq%37)
			docObj := map[string]any{
				"KeyID":  kid,
				"Region": reg,
				"Seq":    uSeq,
				"I32":    i32,
				"U32":    u32,
				"Score":  score,
				"Ratio":  ratio,
				"Active": active,
				"Tag":    tag,
			}
			switch seq % 3 {
			case 0:
				docObj["OptInt"] = int64(seq * 3)
				docObj["OptFlag"] = seq%6 == 0
				docObj["Note"] = fmt.Sprintf("note-%02d", seq%13)
			case 1:
				docObj["OptInt"] = nil
				docObj["OptFlag"] = nil
				docObj["Note"] = nil
			case 2:
				// Leave nullable fields omitted (missing) to exercise default bitmaps.
			}
			raw, err := json.Marshal(docObj)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			ids[i] = []byte(fmt.Sprintf("mt-%06d", seq))
			docs[i] = raw
			seq++
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch %d: %v", b, err)
		}
	}
}

func TestI6FastCompactMultiTypeParityAndParallelScatter(t *testing.T) {
	ctx := context.Background()

	type rowSnap struct {
		keyID      int64
		region     string
		seq        int64
		i32        int32
		u32        uint32
		score      float64
		ratio      float32
		active     bool
		optIntNull bool
		optInt     int64
		optFlgNull bool
		optFlg     bool
		tag        string
		noteNull   bool
		note       string
	}

	run := func(t *testing.T, scatterWorkers, bucketWorkers int, autoCodec bool) ([]rowSnap, int, int64) {
		t.Helper()
		prevScatter := globalSortScatterWorkersOverride
		prevBucket := globalSortMergeBucketWorkersOverride
		globalSortScatterWorkersOverride = scatterWorkers
		globalSortMergeBucketWorkersOverride = bucketWorkers
		defer func() {
			globalSortScatterWorkersOverride = prevScatter
			globalSortMergeBucketWorkersOverride = prevBucket
		}()

		dir := t.TempDir()
		d := openGlobalSortCompactTestDB(t, dir)
		mgr := NewCollectionManager(d)
		col := i6FastCompactCreateMultiTypeCollection(t, mgr, "mt", true)
		i6FastCompactSeedMultiTypeBatches(t, col, 16, 80)

		compacted, _, partsAfter, rowsCompacted, _, err := runGlobalSortMergeCompactWithAutoCodec(ctx, col, 120, 0, autoCodec)
		if err != nil {
			t.Fatalf("global sort compact (scatter=%d, bucket=%d, auto=%v): %v", scatterWorkers, bucketWorkers, autoCodec, err)
		}
		if !compacted || rowsCompacted != 16*80 {
			t.Fatalf("unexpected stats: compacted=%v rows=%d", compacted, rowsCompacted)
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
		col2, err := mgr2.OpenCollection("mt")
		if err != nil {
			t.Fatalf("reopen col: %v", err)
		}

		pruneStats, err := col2.ScanProjectedColumnsParallel(ctx, []string{"KeyID"}, ColumnarBatchScanOptions{
			Workers: 2,
			ZonePredicates: []ColumnZonePredicate{
				{Column: "KeyID", Op: ColumnZoneOpEq, IntVal: 42},
			},
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err != nil {
			t.Fatalf("selective scan: %v", err)
		}
		if pruneStats.PartsPruned == 0 {
			t.Fatalf("expected PartsPruned > 0, got scanned=%d pruned=%d", pruneStats.PartsScanned, pruneStats.PartsPruned)
		}

		var rows []rowSnap
		colNames := []string{"KeyID", "Region", "Seq", "I32", "U32", "Score", "Ratio", "Active", "OptInt", "OptFlag", "Tag", "Note"}
		_, err = col2.ScanProjectedColumnsParallel(ctx, colNames, ColumnarBatchScanOptions{Workers: 1}, func(_ int, batch *ProjectedColumnBatch) error {
			for r := 0; r < batch.Rows; r++ {
				optIntNull := batch.Columns[8].Valid != nil && !batch.Columns[8].Valid[r]
				optInt := int64(0)
				if !optIntNull {
					optInt = batch.Columns[8].Int64s[r]
				}
				optFlgNull := batch.Columns[9].Valid != nil && !batch.Columns[9].Valid[r]
				optFlg := false
				if !optFlgNull {
					optFlg = batch.Columns[9].Bools[r]
				}
				noteNull := batch.Columns[11].Valid != nil && !batch.Columns[11].Valid[r]
				note := ""
				if !noteNull {
					note = batch.Columns[11].Dict[batch.Columns[11].DictCodes[r]]
				}
				rows = append(rows, rowSnap{
					keyID:      batch.Columns[0].Int64s[r],
					region:     batch.Columns[1].Dict[batch.Columns[1].DictCodes[r]],
					seq:        batch.Columns[2].Int64s[r],
					i32:        int32(batch.Columns[3].Int64s[r]),
					u32:        uint32(batch.Columns[4].Int64s[r]),
					score:      batch.Columns[5].Float64s[r],
					ratio:      float32(batch.Columns[6].Float64s[r]),
					active:     batch.Columns[7].Bools[r],
					optIntNull: optIntNull,
					optInt:     optInt,
					optFlgNull: optFlgNull,
					optFlg:     optFlg,
					tag:        batch.Columns[10].Dict[batch.Columns[10].DictCodes[r]],
					noteNull:   noteNull,
					note:       note,
				})
			}
			return nil
		})
		if err != nil {
			t.Fatalf("full scan: %v", err)
		}
		sort.Slice(rows, func(i, j int) bool {
			if rows[i].keyID != rows[j].keyID {
				return rows[i].keyID < rows[j].keyID
			}
			if rows[i].region != rows[j].region {
				return rows[i].region < rows[j].region
			}
			return rows[i].seq < rows[j].seq
		})
		return rows, partsAfter, pruneStats.PartsPruned
	}

	serialRows, serialParts, serialPruned := run(t, 1, 1, false)
	parallelRows, parallelParts, parallelPruned := run(t, 8, 8, false)
	autoRows, autoParts, _ := run(t, 8, 8, true)

	if serialParts != parallelParts || serialPruned != parallelPruned {
		t.Fatalf("parts/pruned mismatch: serial=(%d,%d) parallel=(%d,%d)", serialParts, serialPruned, parallelParts, parallelPruned)
	}
	if autoParts != serialParts {
		t.Fatalf("auto codec parts mismatch: auto=%d serial=%d", autoParts, serialParts)
	}
	if len(serialRows) != len(parallelRows) || len(serialRows) != len(autoRows) {
		t.Fatalf("row count mismatch: serial=%d parallel=%d auto=%d", len(serialRows), len(parallelRows), len(autoRows))
	}
	for i := range serialRows {
		if serialRows[i] != parallelRows[i] {
			t.Fatalf("parallel row[%d] mismatch:\ngot:  %+v\nwant: %+v", i, parallelRows[i], serialRows[i])
		}
		if serialRows[i] != autoRows[i] {
			t.Fatalf("auto codec row[%d] mismatch:\ngot:  %+v\nwant: %+v", i, autoRows[i], serialRows[i])
		}
	}
}

func BenchmarkI6FastCompactGlobalSortMergeMultiColumn(b *testing.B) {
	ctx := context.Background()
	const numBatches = 24
	const rowsPerBatch = 1000
	const totalRows = numBatches * rowsPerBatch

	modes := []struct {
		name           string
		scatterWorkers int
		bucketWorkers  int
	}{
		{name: "serial_1x1", scatterWorkers: 1, bucketWorkers: 1},
		{name: "legacy_4x6", scatterWorkers: 4, bucketWorkers: 6},
		{name: "scaled_auto", scatterWorkers: 0, bucketWorkers: 0},
	}

	for _, mode := range modes {
		b.Run(mode.name, func(b *testing.B) {
			prevScatter := globalSortScatterWorkersOverride
			prevBucket := globalSortMergeBucketWorkersOverride
			globalSortScatterWorkersOverride = mode.scatterWorkers
			globalSortMergeBucketWorkersOverride = mode.bucketWorkers
			defer func() {
				globalSortScatterWorkersOverride = prevScatter
				globalSortMergeBucketWorkersOverride = prevBucket
			}()

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				iterDir := b.TempDir()
				if err := backenddb.SaveFormatConfig(iterDir, backenddb.FormatConfig{
					RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
				}); err != nil {
					b.Fatalf("SaveFormatConfig: %v", err)
				}
				d, err := backenddb.Open(backenddb.Options{
					Dir:                    iterDir,
					DisableBackgroundPrune: true,
				})
				if err != nil {
					b.Fatalf("open iter db: %v", err)
				}
				mgr := NewCollectionManager(d)
				col := i6FastCompactCreateMultiTypeCollection(b, mgr, "bench_mt", true)
				i6FastCompactSeedMultiTypeBatches(b, col, numBatches, rowsPerBatch)
				b.StartTimer()
				compacted, _, _, rowsCompacted, _, err := runGlobalSortMergeCompact(ctx, col, 2000, 0)
				b.StopTimer()
				if err != nil {
					b.Fatalf("global sort compact: %v", err)
				}
				if !compacted || rowsCompacted != totalRows {
					b.Fatalf("unexpected stats: compacted=%v rows=%d", compacted, rowsCompacted)
				}
				_ = mgr.Close()
				_ = d.Close()
			}
			b.ReportMetric(float64(totalRows), "rows/op")
		})
	}
}
