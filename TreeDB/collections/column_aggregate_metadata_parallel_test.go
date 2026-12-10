package collections

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/mappedresource"
)

func TestColumnAggregateMetadataPartitioning7076(t *testing.T) {
	if got := columnAggregateMetadataWorkerCount(1, 8, false); got != 1 {
		t.Fatalf("single ref workerCount=%d want 1", got)
	}
	if got := columnAggregateMetadataWorkerCount(64, 8, true); got != 1 {
		t.Fatalf("serialOnly workerCount=%d want 1", got)
	}
	if got := columnAggregateMetadataWorkerCount(64, 4, false); got != 4 {
		t.Fatalf("explicit maxWorkers=4 workerCount=%d want 4", got)
	}
	if got := columnAggregateMetadataWorkerCount(1024, 1024, false); got != columnPhysicalQueryMaxParallelWorkers {
		t.Fatalf("capped workerCount=%d want %d", got, columnPhysicalQueryMaxParallelWorkers)
	}

	// Case 1: distinct FileIDs >= workers -> refs sharing a FileID remain together.
	multiFileRefs := make([]columnManifestAggregateMetadataSnapshot, 0, 24)
	for fileID := uint32(1); fileID <= 8; fileID++ {
		for part := 0; part < 3; part++ {
			multiFileRefs = append(multiFileRefs, columnManifestAggregateMetadataSnapshot{
				Name: "event_count",
				AssetRef: ColumnAssetRef{
					FileID: fileID,
					PartID: uint64(len(multiFileRefs) + 1),
				},
			})
		}
	}
	parts := partitionColumnAggregateMetadataRefs(multiFileRefs, 4)
	if len(parts) != 4 {
		t.Fatalf("multi-file partitions=%d want 4", len(parts))
	}
	seenFiles := make(map[uint32]int)
	totalRefs := 0
	for w, p := range parts {
		if len(p) == 0 {
			t.Fatalf("partition %d is empty", w)
		}
		totalRefs += len(p)
		for _, r := range p {
			if prevW, ok := seenFiles[r.AssetRef.FileID]; ok && prevW != w {
				t.Fatalf("fileID %d split across workers %d and %d", r.AssetRef.FileID, prevW, w)
			}
			seenFiles[r.AssetRef.FileID] = w
		}
	}
	if totalRefs != len(multiFileRefs) {
		t.Fatalf("partitioned total=%d want %d", totalRefs, len(multiFileRefs))
	}

	// Case 2: all parts share 1 FileID -> still splits evenly across workers.
	singleFileRefs := make([]columnManifestAggregateMetadataSnapshot, 32)
	for i := range singleFileRefs {
		singleFileRefs[i] = columnManifestAggregateMetadataSnapshot{
			Name: "event_count",
			AssetRef: ColumnAssetRef{
				FileID: 1,
				PartID: uint64(i + 1),
			},
		}
	}
	singleParts := partitionColumnAggregateMetadataRefs(singleFileRefs, 4)
	if len(singleParts) != 4 {
		t.Fatalf("single-file partitions=%d want 4", len(singleParts))
	}
	totalSingle := 0
	for w, p := range singleParts {
		if len(p) != 8 {
			t.Fatalf("single-file partition %d len=%d want 8", w, len(p))
		}
		totalSingle += len(p)
	}
	if totalSingle != len(singleFileRefs) {
		t.Fatalf("single-file total=%d want %d", totalSingle, len(singleFileRefs))
	}

	// Auto worker sizing: tiny single-file metadata stays serial (1 worker) to
	// avoid redundant mmap/munmap overhead, while large metadata or many segment
	// files fan out across workers.
	tinySingleFile := make([]columnManifestAggregateMetadataSnapshot, 12)
	for i := range tinySingleFile {
		tinySingleFile[i] = columnManifestAggregateMetadataSnapshot{
			Name:     "event_count",
			AssetRef: ColumnAssetRef{FileID: 1, PartID: uint64(i + 1), Length: 1024},
		}
	}
	if got := columnAggregateMetadataWorkerCountForRefs(tinySingleFile, 0, false); got != 1 {
		t.Fatalf("tiny single-file auto workers=%d want 1", got)
	}
	if got := columnAggregateMetadataWorkerCountForRefs(tinySingleFile, 4, false); got != 4 {
		t.Fatalf("tiny single-file explicit maxWorkers=4 got=%d want 4", got)
	}
	largeSingleFile := make([]columnManifestAggregateMetadataSnapshot, 12)
	for i := range largeSingleFile {
		largeSingleFile[i] = columnManifestAggregateMetadataSnapshot{
			Name:     "event_count",
			AssetRef: ColumnAssetRef{FileID: 1, PartID: uint64(i + 1), Length: 256 << 10},
		}
	}
	if runtime.GOMAXPROCS(0) >= 2 {
		if got := columnAggregateMetadataWorkerCountForRefs(largeSingleFile, 0, false); got < 2 {
			t.Fatalf("large single-file auto workers=%d want >= 2", got)
		}
	}
	manyFiles := make([]columnManifestAggregateMetadataSnapshot, 16)
	for i := range manyFiles {
		manyFiles[i] = columnManifestAggregateMetadataSnapshot{
			Name:     "event_count",
			AssetRef: ColumnAssetRef{FileID: uint32(i + 1), PartID: uint64(i + 1), Length: 512},
		}
	}
	if runtime.GOMAXPROCS(0) >= 2 {
		if got := columnAggregateMetadataWorkerCountForRefs(manyFiles, 0, false); got < 2 {
			t.Fatalf("many-files auto workers=%d want >= 2", got)
		}
	}
}

func buildMultiPartAggregateMetadataFixture7076(tb testing.TB, parts int, rowsPerPart int) (*Collection, func()) {
	return buildMultiPartAggregateMetadataFixtureWithCardinality7076(tb, parts, rowsPerPart, 16)
}

func buildMultiPartAggregateMetadataFixtureWithCardinality7076(tb testing.TB, parts int, rowsPerPart int, didCardinality int) (*Collection, func()) {
	tb.Helper()
	d := openTypedColumnInt64ScanDB(tb)
	cfg := testColumnStoreConfig(nil)
	cfg.Columns = []ColumnStoreColumn{
		{Name: "did", Path: "did", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
		{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
		{Name: "collection", Path: "collection", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
		{Name: "operation", Path: "operation", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
	}
	cfg.SortKey = nil
	cfg.AggregateMetadata = []ColumnAggregateMetadata{
		{
			Name:        "event_count",
			Kind:        ColumnAggregateCount,
			GroupColumn: "collection",
		},
		{
			Name:        "feed_hour_count",
			Kind:        ColumnAggregateGroupHourCount,
			GroupColumn: "collection",
			Column:      "time_us",
			Predicates: []ColumnPhysicalQueryPredicate{
				{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
				{Column: "operation", Kind: ColumnPhysicalQueryPredicateEqual, Value: "create"},
			},
		},
		{
			Name:        "empty_pred_count",
			Kind:        ColumnAggregateCount,
			GroupColumn: "collection",
			Predicates: []ColumnPhysicalQueryPredicate{
				{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "no_such_kind"},
			},
		},
		{
			Name:        "min_time_us",
			Kind:        ColumnAggregateMin,
			GroupColumn: "did",
			Column:      "time_us",
		},
		{
			Name:        "max_time_us",
			Kind:        ColumnAggregateMax,
			GroupColumn: "did",
			Column:      "time_us",
		},
	}
	col := createAggregateMetadataCollection1786(tb, d, cfg)

	collectionsList := []string{
		"app.bsky.feed.post",
		"app.bsky.feed.like",
		"app.bsky.feed.repost",
		"app.bsky.graph.follow",
		"app.bsky.actor.profile",
	}
	const baseTimeUS = int64(1_730_000_000_000_000)
	rowSeq := 0
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			id := fmt.Sprintf("evt_%07d", rowSeq)
			ids[i] = []byte(id)
			kind := "commit"
			if rowSeq%5 == 0 {
				kind = "identity"
			}
			op := "create"
			if rowSeq%7 == 0 {
				op = "delete"
			}
			coll := collectionsList[rowSeq%len(collectionsList)]
			did := fmt.Sprintf("did:plc:user%05d", rowSeq%didCardinality)
			if rowSeq%19 == 0 {
				did = "" // exercise SkipEmptyGroupKey across parallel partitions
			}
			ts := baseTimeUS + int64(rowSeq%24)*columnPhysicalQueryHourUS + int64((rowSeq*997)%1_000_000)
			docs[i] = []byte(fmt.Sprintf(`{"did":"%s","time_us":%d,"kind":"%s","collection":"%s","operation":"%s"}`, did, ts, kind, coll, op))
			rowSeq++
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = d.Close()
			tb.Fatalf("InsertBatch(part=%d): %v", p, err)
		}
	}
	cleanup := func() {
		_ = d.Close()
	}
	return col, cleanup
}

func TestColumnAggregateMetadataParallelParityAllKinds7076(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		prev := runtime.GOMAXPROCS(4)
		defer runtime.GOMAXPROCS(prev)
	}
	col, cleanup := buildMultiPartAggregateMetadataFixture7076(t, 24, 32)
	defer cleanup()

	reqs := []struct {
		name      string
		req       ColumnPhysicalQueryRequest
		allowZero bool
	}{
		{
			name: "group_count",
			req: ColumnPhysicalQueryRequest{
				Kind:                  ColumnPhysicalQueryGroupCount,
				GroupColumn:           "collection",
				AggregateMetadataName: "event_count",
			},
		},
		{
			name: "group_hour_count_predicates",
			req: ColumnPhysicalQueryRequest{
				Kind:                  ColumnPhysicalQueryGroupHourCount,
				GroupColumn:           "collection",
				ValueColumn:           "time_us",
				AggregateMetadataName: "feed_hour_count",
				Predicates: []ColumnPhysicalQueryPredicate{
					{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
					{Column: "operation", Kind: ColumnPhysicalQueryPredicateEqual, Value: "create"},
				},
			},
		},
		{
			name:      "empty_predicate_zero_entries",
			allowZero: true,
			req: ColumnPhysicalQueryRequest{
				Kind:                  ColumnPhysicalQueryGroupCount,
				GroupColumn:           "collection",
				AggregateMetadataName: "empty_pred_count",
				Predicates: []ColumnPhysicalQueryPredicate{
					{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "no_such_kind"},
				},
			},
		},
		{
			name: "group_min_int64_topk",
			req: ColumnPhysicalQueryRequest{
				Kind:                  ColumnPhysicalQueryGroupMinInt64,
				GroupColumn:           "did",
				ValueColumn:           "time_us",
				AggregateMetadataName: "min_time_us",
				TopK:                  3,
				TopKOrder:             ColumnPhysicalQueryTopKInt64Asc,
				SkipEmptyGroupKey:     true,
			},
		},
		{
			name: "group_max_int64_topk",
			req: ColumnPhysicalQueryRequest{
				Kind:                  ColumnPhysicalQueryGroupMaxInt64,
				GroupColumn:           "did",
				ValueColumn:           "time_us",
				AggregateMetadataName: "max_time_us",
				TopK:                  3,
				TopKOrder:             ColumnPhysicalQueryTopKInt64Desc,
				SkipEmptyGroupKey:     true,
			},
		},
		{
			name: "group_int64_span_topk",
			req: ColumnPhysicalQueryRequest{
				Kind:                  ColumnPhysicalQueryGroupInt64Span,
				GroupColumn:           "did",
				ValueColumn:           "time_us",
				AggregateMetadataName: "min_time_us",
				TopK:                  3,
				TopKOrder:             ColumnPhysicalQueryTopKInt64Desc,
				SkipEmptyGroupKey:     true,
			},
		},
	}

	for _, tc := range reqs {
		t.Run(tc.name, func(t *testing.T) {
			view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithSidecars(columnManifestScanSidecarsForPhysicalQuery(tc.req))
			if err != nil {
				t.Fatalf("prepareColumnPhysicalScanSnapshotViewWithSidecars: %v", err)
			}
			serialRes, err := col.runColumnPhysicalQueryAggregateMetadataInSnapshotViewWithMaxWorkers(view, tc.req, 1)
			closeView()
			if err != nil {
				t.Fatalf("serial aggregate metadata query: %v", err)
			}
			if !tc.allowZero && len(serialRes.Groups) == 0 {
				t.Fatalf("serial query produced 0 groups unexpectedly")
			}
			if tc.allowZero && len(serialRes.Groups) != 0 {
				t.Fatalf("empty-predicate query produced %d groups want 0", len(serialRes.Groups))
			}
			if serialRes.Diagnostics.WorkerCount != 1 {
				t.Fatalf("serial WorkerCount=%d want 1", serialRes.Diagnostics.WorkerCount)
			}

			oneShotRes, err := col.RunColumnPhysicalQuery(tc.req)
			if err != nil {
				t.Fatalf("RunColumnPhysicalQuery: %v", err)
			}
			wantAutoWorkers := columnAggregateMetadataWorkerCountForRefs(
				columnPhysicalQueryAggregateMetadataRefs(view.AggregateMetadata, tc.req.AggregateMetadataName),
				0,
				false,
			)
			if oneShotRes.Diagnostics.WorkerCount != wantAutoWorkers {
				t.Fatalf("one-shot WorkerCount=%d want %d (parts=%d)", oneShotRes.Diagnostics.WorkerCount, wantAutoWorkers, oneShotRes.Diagnostics.ScheduledGranules)
			}
			if !reflect.DeepEqual(oneShotRes.Groups, serialRes.Groups) {
				t.Fatalf("one-shot groups mismatch:\ngot:  %+v\nwant: %+v", oneShotRes.Groups, serialRes.Groups)
			}
			assertAggregateMetadataDiagParity7076(t, "one-shot", oneShotRes.Diagnostics, serialRes.Diagnostics)

			parallelRes, err := col.RunColumnPhysicalQueryParallel(tc.req, 4)
			if err != nil {
				t.Fatalf("RunColumnPhysicalQueryParallel: %v", err)
			}
			if parallelRes.Diagnostics.WorkerCount != 4 {
				t.Fatalf("RunColumnPhysicalQueryParallel WorkerCount=%d want 4", parallelRes.Diagnostics.WorkerCount)
			}
			if !reflect.DeepEqual(parallelRes.Groups, serialRes.Groups) {
				t.Fatalf("parallel API groups mismatch:\ngot:  %+v\nwant: %+v", parallelRes.Groups, serialRes.Groups)
			}
			assertAggregateMetadataDiagParity7076(t, "parallel-api", parallelRes.Diagnostics, serialRes.Diagnostics)

			runner, err := col.PrepareColumnPhysicalQuery(tc.req)
			if err != nil {
				t.Fatalf("PrepareColumnPhysicalQuery: %v", err)
			}
			defer func() { _ = runner.Close() }()
			prepRes, err := runner.Run()
			if err != nil {
				t.Fatalf("runner.Run: %v", err)
			}
			if prepRes.Diagnostics.WorkerCount != wantAutoWorkers {
				t.Fatalf("prepared WorkerCount=%d want %d", prepRes.Diagnostics.WorkerCount, wantAutoWorkers)
			}
			if prepRes.Diagnostics.SegmentFileCacheMisses != 0 {
				t.Fatalf("prepared SegmentFileCacheMisses=%d want 0", prepRes.Diagnostics.SegmentFileCacheMisses)
			}
			if prepRes.Diagnostics.MappedBytes+prepRes.Diagnostics.HeapCopyBytes == 0 {
				t.Fatalf("prepared MappedBytes+HeapCopyBytes=0 want > 0: %+v", prepRes.Diagnostics)
			}
			if !reflect.DeepEqual(prepRes.Groups, serialRes.Groups) {
				t.Fatalf("prepared groups mismatch:\ngot:  %+v\nwant: %+v", prepRes.Groups, serialRes.Groups)
			}
			assertAggregateMetadataDiagParity7076(t, "prepared", prepRes.Diagnostics, serialRes.Diagnostics)
		})
	}
}

func assertAggregateMetadataDiagParity7076(t *testing.T, label string, got, want ColumnPhysicalQueryDiagnostics) {
	t.Helper()
	if got.MetadataHits != want.MetadataHits ||
		got.MetadataEntries != want.MetadataEntries ||
		got.ReduceRows != want.ReduceRows ||
		got.DecodedMetadataBytes != want.DecodedMetadataBytes ||
		got.PhysicalBytesScanned != want.PhysicalBytesScanned ||
		got.ScheduledGranules != want.ScheduledGranules {
		t.Fatalf("%s diagnostic mismatch:\ngot:  hits=%d entries=%d rows=%d decoded=%d scanned=%d granules=%d\nwant: hits=%d entries=%d rows=%d decoded=%d scanned=%d granules=%d",
			label,
			got.MetadataHits, got.MetadataEntries, got.ReduceRows, got.DecodedMetadataBytes, got.PhysicalBytesScanned, got.ScheduledGranules,
			want.MetadataHits, want.MetadataEntries, want.ReduceRows, want.DecodedMetadataBytes, want.PhysicalBytesScanned, want.ScheduledGranules,
		)
	}
}

func TestColumnAggregateMetadataParallelFailClosed7076(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		prev := runtime.GOMAXPROCS(4)
		defer runtime.GOMAXPROCS(prev)
	}
	col, cleanup := buildMultiPartAggregateMetadataFixture7076(t, 12, 16)
	defer cleanup()

	req := ColumnPhysicalQueryRequest{
		Kind:                  ColumnPhysicalQueryGroupCount,
		GroupColumn:           "collection",
		AggregateMetadataName: "event_count",
	}

	// Fail-closed: maxWorkers <= 1 rejected by RunColumnPhysicalQueryParallel.
	if _, err := col.RunColumnPhysicalQueryParallel(req, 1); !errors.Is(err, ErrColumnQueryPlanUnsupported) || !strings.Contains(err.Error(), "at least two workers") {
		t.Fatalf("RunColumnPhysicalQueryParallel(maxWorkers=1) err=%v want fail-closed", err)
	}

	// Native scope guard: view.nativePhysical != nil must stay WorkerCount == 1.
	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithSidecars(columnManifestScanSidecarsForPhysicalQuery(req))
	if err != nil {
		t.Fatalf("prepareColumnPhysicalScanSnapshotViewWithSidecars: %v", err)
	}
	nativeView := view
	nativeView.nativePhysical = &nativeColumnPhysicalQuery{read: &NativeJSONRead{}}
	nativeRes, err := col.runColumnPhysicalQueryAggregateMetadataInSnapshotViewWithMaxWorkers(nativeView, req, 4)
	if err != nil {
		closeView()
		t.Fatalf("native-guarded aggregate metadata query: %v", err)
	}
	if nativeRes.Diagnostics.WorkerCount != 1 {
		closeView()
		t.Fatalf("native-guarded WorkerCount=%d want 1", nativeRes.Diagnostics.WorkerCount)
	}

	// Pre-attached resourceManager on caller readCache keeps prepare serial.
	cache, err := newColumnPhysicalAssetReadCacheForView(view, req.ColumnAssetReadIntegrity)
	if err != nil {
		closeView()
		t.Fatalf("newColumnPhysicalAssetReadCacheForView: %v", err)
	}
	mgr := mappedresource.NewManager()
	if err := cache.useMappedResourceManager(mgr, mappedresource.Scope{Kind: mappedresource.ScopeColumnPartReader, ID: "caller-owned", Namespace: view.AssetNamespace}, "test"); err != nil {
		_ = cache.close()
		closeView()
		t.Fatalf("useMappedResourceManager: %v", err)
	}
	serialRunner, err := prepareColumnAggregateMetadataRunner(view, req, &cache)
	_ = cache.close()
	closeView()
	if err != nil {
		t.Fatalf("prepareColumnAggregateMetadataRunner(caller resourceManager): %v", err)
	}
	if serialRunner.workerCount != 1 {
		t.Fatalf("caller resourceManager prepare workerCount=%d want 1", serialRunner.workerCount)
	}

	// Corrupt two distinct refs (in different worker partitions) and verify
	// deterministic non-cancellation error propagation across all 3 paths.
	view2, closeView2, err := col.prepareColumnPhysicalScanSnapshotViewWithSidecars(columnManifestScanSidecarsForPhysicalQuery(req))
	if err != nil {
		t.Fatalf("prepareColumnPhysicalScanSnapshotViewWithSidecars(2): %v", err)
	}
	refs := columnPhysicalQueryAggregateMetadataRefs(view2.AggregateMetadata, "event_count")
	mgrNS, err := columnAssetManagerNamespaceForRoot(view2.ColumnAssetRootDir, view2.AssetNamespace)
	closeView2()
	if err != nil {
		t.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
	}
	for _, idx := range []int{len(refs) / 3, (2 * len(refs)) / 3} {
		targetRef := refs[idx].AssetRef
		segPath := filepath.Join(mgrNS.SegmentDir, columnAssetSegmentFileName(targetRef.FileID))
		rawSeg, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", segPath, err)
		}
		if int(targetRef.Offset)+4 >= len(rawSeg) {
			t.Fatalf("unexpected ref offset %d in segment len %d", targetRef.Offset, len(rawSeg))
		}
		rawSeg[targetRef.Offset] ^= 0xff
		if err := os.WriteFile(segPath, rawSeg, 0o600); err != nil {
			t.Fatalf("WriteFile(%s): %v", segPath, err)
		}
	}

	if _, err := col.RunColumnPhysicalQuery(req); err == nil || errors.Is(err, errColumnPhysicalScanCancelled) {
		t.Fatalf("corrupted one-shot err=%v want concrete non-cancellation error", err)
	}
	if _, err := col.RunColumnPhysicalQueryParallel(req, 4); err == nil || errors.Is(err, errColumnPhysicalScanCancelled) {
		t.Fatalf("corrupted parallel API err=%v want concrete non-cancellation error", err)
	}
	if _, err := col.PrepareColumnPhysicalQuery(req); err == nil || errors.Is(err, errColumnPhysicalScanCancelled) {
		t.Fatalf("corrupted prepare err=%v want concrete non-cancellation error", err)
	}
}

func BenchmarkColumnAggregateMetadataRollupReader7076(b *testing.B) {
	// Build a multi-part granule-heavy fixture (48 parts x 16,384 rows = 786,432 rows,
	// 2 granules/part -> 96 granules across 48 parts, 2,000 unique dids -> ~192k
	// min_time_us metadata entries (~10+ MiB TCAM) alongside tiny ~20 KiB event_count).
	const parts = 48
	const rowsPerPart = 16384
	const didCardinality = 2000
	col, cleanup := buildMultiPartAggregateMetadataFixtureWithCardinality7076(b, parts, rowsPerPart, didCardinality)
	defer cleanup()

	cases := []struct {
		name string
		req  ColumnPhysicalQueryRequest
	}{
		{
			name: "SmallMetadata_GroupCount",
			req: ColumnPhysicalQueryRequest{
				Kind:                     ColumnPhysicalQueryGroupCount,
				GroupColumn:              "collection",
				AggregateMetadataName:    "event_count",
				ColumnAssetReadIntegrity: ColumnAssetReadIntegritySkipChecksums,
			},
		},
		{
			name: "LargeMetadata_GroupMinTopK",
			req: ColumnPhysicalQueryRequest{
				Kind:                     ColumnPhysicalQueryGroupMinInt64,
				GroupColumn:              "did",
				ValueColumn:              "time_us",
				AggregateMetadataName:    "min_time_us",
				TopK:                     3,
				TopKOrder:                ColumnPhysicalQueryTopKInt64Asc,
				SkipEmptyGroupKey:        true,
				ColumnAssetReadIntegrity: ColumnAssetReadIntegritySkipChecksums,
			},
		},
	}

	for _, bc := range cases {
		b.Run(bc.name, func(b *testing.B) {
			req := bc.req
			view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithSidecars(columnManifestScanSidecarsForPhysicalQuery(req))
			if err != nil {
				b.Fatalf("prepare view: %v", err)
			}
			defer closeView()

			refs := columnPhysicalQueryAggregateMetadataRefs(view.AggregateMetadata, req.AggregateMetadataName)
			fileRuns := columnAggregateMetadataDistinctFileRuns(refs)

			b.Run("OneShot/Serial_1w", func(b *testing.B) {
				b.ReportAllocs()
				var metaBytes uint64
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					res, err := col.runColumnPhysicalQueryAggregateMetadataInSnapshotViewWithMaxWorkers(view, req, 1)
					if err != nil || len(res.Groups) == 0 {
						b.Fatalf("serial query err=%v groups=%d", err, len(res.Groups))
					}
					metaBytes = res.Diagnostics.DecodedMetadataBytes
				}
				b.ReportMetric(float64(metaBytes)/1024.0, "meta_KiB/op")
				b.ReportMetric(float64(fileRuns), "file_runs")
			})

			b.Run("OneShot/Parallel_Auto", func(b *testing.B) {
				b.ReportAllocs()
				var workers int
				var metaBytes uint64
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					res, err := col.runColumnPhysicalQueryAggregateMetadataInSnapshotViewWithMaxWorkers(view, req, 0)
					if err != nil || len(res.Groups) == 0 {
						b.Fatalf("parallel query err=%v groups=%d", err, len(res.Groups))
					}
					workers = res.Diagnostics.WorkerCount
					metaBytes = res.Diagnostics.DecodedMetadataBytes
				}
				b.ReportMetric(float64(workers), "workers")
				b.ReportMetric(float64(metaBytes)/1024.0, "meta_KiB/op")
			})

			b.Run("Prepare/Serial_1w", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					cache, err := newColumnPhysicalAssetReadCacheForView(view, req.ColumnAssetReadIntegrity)
					if err != nil {
						b.Fatalf("new cache: %v", err)
					}
					cache.returnViews = true
					cache.serialPartDecode = true
					runner, err := prepareColumnAggregateMetadataRunner(view, req, &cache)
					_ = cache.close()
					if err != nil || runner == nil {
						b.Fatalf("serial prepare err=%v", err)
					}
				}
			})

			b.Run("Prepare/Parallel_Auto", func(b *testing.B) {
				b.ReportAllocs()
				var workers int
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					cache, err := newColumnPhysicalAssetReadCacheForView(view, req.ColumnAssetReadIntegrity)
					if err != nil {
						b.Fatalf("new cache: %v", err)
					}
					cache.returnViews = true
					runner, err := prepareColumnAggregateMetadataRunner(view, req, &cache)
					_ = cache.close()
					if err != nil || runner == nil {
						b.Fatalf("parallel prepare err=%v", err)
					}
					workers = runner.workerCount
				}
				b.ReportMetric(float64(workers), "workers")
			})

			runner, err := col.PrepareColumnPhysicalQuery(req)
			if err != nil {
				b.Fatalf("PrepareColumnPhysicalQuery: %v", err)
			}
			defer func() { _ = runner.Close() }()
			b.Run("PreparedRun/Warm", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					res, err := runner.Run()
					if err != nil || len(res.Groups) == 0 {
						b.Fatalf("prepared run err=%v groups=%d", err, len(res.Groups))
					}
				}
			})
		})
	}
}
