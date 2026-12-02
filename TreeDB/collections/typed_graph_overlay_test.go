package collections

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestTypedGraphOverlayRejectsClosedBorrowedPins(t *testing.T) {
	col, base, ids, retained, columns, _ := openTypedGraphQualityFixture(t, 8)
	columns[1].Strings[0] = "changed"
	row := []TypedColumnBatch{{Name: "embedding", Float32Vectors: columns[0].Float32Vectors[:1]}, {Name: "content", Strings: columns[1].Strings[:1]}, {Name: "user", Strings: columns[2].Strings[:1]}, {Name: "path", Strings: columns[3].Strings[:1]}}
	if _, err := col.ReplaceTypedBatch(ids[:1], retained[:1], row); err != nil {
		t.Fatal(err)
	}
	current, err := col.OpenCollectionReadView()
	if err != nil {
		t.Fatal(err)
	}
	defer current.Close()
	borrowed := newCollectionReadViewAtSnapshot(col, current.snapshot, current.catalog, false, "")
	defer borrowed.closeAssetReadCaches()
	limits := typedGraphOverlayLimits{Rows: 8, Tombstones: 8, Bytes: 1 << 20}
	suffix, err := prepareTypedGraphOverlaySuffix(base, borrowed, limits)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := suffix.prepareRows(borrowed, limits.Bytes); err != nil {
		t.Fatal(err)
	}
	manager := borrowed.assetManager
	if manager == nil {
		t.Fatal("fixture did not create asset manager")
	}
	if err := borrowed.Close(); err != nil {
		t.Fatal(err)
	}
	if borrowed.snapshot == nil || borrowed.ownsSnap || !borrowed.closed || manager.Stats().ActiveHandles != 0 {
		t.Fatal("invalid closed borrowed fixture")
	}
	for _, call := range []struct {
		name string
		run  func() error
	}{
		{"suffix", func() error { _, err := prepareTypedGraphOverlaySuffix(base, borrowed, limits); return err }},
		{"search", func() error { _, err := prepareTypedGraphOverlaySearch(base, borrowed, limits); return err }},
		{"rows", func() error { _, err := suffix.prepareRows(borrowed, limits.Bytes); return err }},
	} {
		t.Run(call.name, func(t *testing.T) {
			if err := call.run(); !errors.Is(err, ErrVectorIndexSnapshotMismatch) {
				t.Errorf("closed borrowed view accepted: %v", err)
			}
			if borrowed.assetManager != manager || borrowed.rowAssetReadCache != nil || borrowed.typedColumnAssetReadCache != nil || manager.Stats().ActiveHandles != 0 {
				t.Error("closed view recreated caches/handles")
			}
		})
	}
	// Keep the owning current pin alive; closing only the accelerator must also
	// fail at admission, before current-view caches can be opened.
	if err := base.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := prepareTypedGraphOverlaySuffix(base, current, limits); !errors.Is(err, ErrVectorIndexSnapshotMismatch) {
		t.Errorf("closed base suffix: %v", err)
	}
	if _, err := prepareTypedGraphOverlaySearch(base, current, limits); !errors.Is(err, ErrVectorIndexSnapshotMismatch) {
		t.Errorf("closed base search: %v", err)
	}
	if current.assetManager != nil || current.rowAssetReadCache != nil || current.typedColumnAssetReadCache != nil {
		t.Fatal("closed base opened current caches")
	}
}

func TestTypedGraphOverlayRejectsRowOwnedExtraVector(t *testing.T) {
	meta := typedMinimaCollectionMeta()
	meta.Indexes, meta.TextIndexes = nil, nil
	meta.Options.ColumnStore.Columns = append(meta.Options.ColumnStore.Columns, ColumnStoreColumn{Name: "extra", Path: "extra", ValueType: ColumnStoreValueFloat32Vector, Owner: TypedStorageOwnerRowAsset, VectorDims: 8})
	_, db, col := openTypedMinimaCollectionMeta(t, meta)
	defer db.Close()
	doc := func(id string) []byte {
		return []byte(fmt.Sprintf(`{"id":%q,"embedding":[1,0,0,0,0,0,0,0],"extra":[0,1,0,0,0,0,0,0],"content":"content","meta":{"user_id":"user","fpath":"path"}}`, id))
	}
	if _, err := col.InsertBatch([][]byte{[]byte("base")}, [][]byte{doc("base")}); err != nil {
		t.Fatal(err)
	}
	if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
		t.Fatal(err)
	}
	base, err := col.OpenVectorIndexSearcher(VectorIndexSearcherOptions{IndexName: "embedding_graph"})
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	if _, err := col.InsertBatch([][]byte{[]byte("new")}, [][]byte{doc("new")}); err != nil {
		t.Fatal(err)
	}
	current, err := col.OpenCollectionReadView()
	if err != nil {
		t.Fatal(err)
	}
	defer current.Close()
	if _, err := prepareTypedGraphOverlaySuffix(base, current, typedGraphOverlayLimits{Rows: 8, Tombstones: 8, Bytes: 1 << 20}); !errors.Is(err, ErrHybridSearchUnsupported) {
		t.Errorf("row-owned extra vector admitted: %v", err)
	}
	// Direct decoder admission must reject the same normalized schema before
	// constructing a row reader or opening any current-view asset caches.
	suffix := typedGraphOverlaySuffix{view: columnPhysicalScanSnapshotView{Catalog: current.catalog, FullConfig: *current.catalog.meta.Options.ColumnStore}}
	if _, err := suffix.prepareRows(current, 1<<20); !errors.Is(err, ErrHybridSearchUnsupported) {
		t.Errorf("row decoder schema admitted: %v", err)
	}
	if current.assetManager != nil || current.rowAssetReadCache != nil || current.typedColumnAssetReadCache != nil {
		t.Fatal("unsupported schema opened caches")
	}
}

func TestTypedGraphOverlaySuffixLineageAndBounds(t *testing.T) {
	part := func(generation uint64, kind ColumnAssetKind, reason ColumnPublishOperation, role ColumnManifestPartRole) columnManifestAssetRefForScan {
		return columnManifestAssetRefForScan{Ref: ColumnAssetRef{Kind: kind, Namespace: "test", Generation: generation, PartID: generation, Length: 10, Checksum: uint32(generation)}, Rows: 1, Reason: reason, Role: role}
	}
	base := columnPhysicalScanSnapshotView{CollectionName: "test", AssetNamespace: "test", CommitSeq: 1, FullConfig: ColumnStoreConfig{SchemaHash: 7, ActiveManifest: &ColumnManifestIdentity{Generation: 1}}}
	base.AssetRefs = []columnManifestAssetRefForScan{part(1, ColumnAssetKindTCS1PartImage, ColumnPublishOperationInsert, ColumnManifestPartRoleBase)}
	base.TypedColumnPartRefs = []columnManifestAssetRefForScan{part(1, ColumnAssetKindTCS1TypedColumnPart, ColumnPublishOperationInsert, ColumnManifestPartRoleBase)}
	current := base
	current.CommitSeq = 3
	current.FullConfig.ActiveManifest = &ColumnManifestIdentity{Generation: 3}
	current.AssetRefs = append(slices.Clone(base.AssetRefs), part(2, ColumnAssetKindTCS1PartImage, ColumnPublishOperationInsert, ColumnManifestPartRoleBase), part(3, ColumnAssetKindTCS1PartImage, ColumnPublishOperationDelete, ColumnManifestPartRoleTombstone))
	current.TypedColumnPartRefs = append(slices.Clone(base.TypedColumnPartRefs), part(2, ColumnAssetKindTCS1TypedColumnPart, ColumnPublishOperationInsert, ColumnManifestPartRoleBase))
	limits := typedGraphOverlayLimits{Rows: 2, Tombstones: 1, Bytes: 30}
	suffix, err := checkedTypedGraphOverlaySuffix(base, current, limits)
	if err != nil || suffix.rows != 2 || suffix.tombstones != 1 || suffix.bytes != 30 || len(suffix.view.TypedColumnPartRefs) != 1 {
		t.Fatalf("append-only plus tombstone suffix: %+v, %v", suffix, err)
	}
	for _, test := range []struct {
		name   string
		mutate func(*columnPhysicalScanSnapshotView, *typedGraphOverlayLimits)
		want   error
	}{
		{"rows", func(_ *columnPhysicalScanSnapshotView, l *typedGraphOverlayLimits) { l.Rows-- }, errTypedGraphOverlayFoldNeeded},
		{"tombstones", func(_ *columnPhysicalScanSnapshotView, l *typedGraphOverlayLimits) { l.Tombstones-- }, errTypedGraphOverlayFoldNeeded},
		{"bytes", func(_ *columnPhysicalScanSnapshotView, l *typedGraphOverlayLimits) { l.Bytes-- }, errTypedGraphOverlayFoldNeeded},
		{"missing_base", func(v *columnPhysicalScanSnapshotView, _ *typedGraphOverlayLimits) { v.AssetRefs = v.AssetRefs[1:] }, ErrVectorIndexSnapshotMismatch},
		{"missing_vector_base", func(v *columnPhysicalScanSnapshotView, _ *typedGraphOverlayLimits) {
			v.TypedColumnPartRefs = v.TypedColumnPartRefs[1:]
		}, ErrVectorIndexSnapshotMismatch},
		{"changed_base", func(v *columnPhysicalScanSnapshotView, _ *typedGraphOverlayLimits) { v.AssetRefs[0].Ref.Checksum++ }, ErrVectorIndexSnapshotMismatch},
		{"namespace", func(v *columnPhysicalScanSnapshotView, _ *typedGraphOverlayLimits) { v.AssetNamespace = "recreated" }, ErrVectorIndexSnapshotMismatch},
		{"schema", func(v *columnPhysicalScanSnapshotView, _ *typedGraphOverlayLimits) { v.FullConfig.SchemaHash++ }, ErrVectorIndexSnapshotMismatch},
		{"future_part", func(v *columnPhysicalScanSnapshotView, _ *typedGraphOverlayLimits) { v.AssetRefs[2].Ref.Generation++ }, ErrVectorIndexSnapshotMismatch},
	} {
		t.Run(test.name, func(t *testing.T) {
			view, bound := current, limits
			view.AssetRefs = slices.Clone(current.AssetRefs)
			view.TypedColumnPartRefs = slices.Clone(current.TypedColumnPartRefs)
			test.mutate(&view, &bound)
			if _, err := checkedTypedGraphOverlaySuffix(base, view, bound); !errors.Is(err, test.want) {
				t.Fatalf("got %v, want %v", err, test.want)
			}
		})
	}
}

func TestTypedGraphOverlaySearchShadowsAndBudget(t *testing.T) {
	_, db, col := openTypedMinimaCollection(t)
	defer db.Close()
	var ids, retained [][]byte
	columns := []TypedColumnBatch{{Name: "embedding"}, {Name: "content"}, {Name: "user"}, {Name: "path"}}
	for i := 0; i < 8; i++ {
		id := fmt.Sprintf("base-%d", i)
		ids = append(ids, []byte(id))
		retained = append(retained, []byte(fmt.Sprintf(`{"id":%q}`, id)))
		vector := []float32{1, float32(i) / 8, 0, 0, 0, 0, 0, 0}
		columns[0].Float32Vectors = append(columns[0].Float32Vectors, vector)
		for j := 1; j < len(columns); j++ {
			columns[j].Strings = append(columns[j].Strings, id)
		}
	}
	if _, _, err := col.InsertTypedBatchWithStats(ids, retained, columns); err != nil {
		t.Fatal(err)
	}
	if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
		t.Fatal(err)
	}
	base, err := col.OpenVectorIndexSearcher(VectorIndexSearcherOptions{IndexName: "embedding_graph"})
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	if err := col.Delete(ids[0]); err != nil {
		t.Fatal(err)
	}
	replacement := []TypedColumnBatch{{Name: "embedding", Float32Vectors: [][]float32{{-1, 0, 0, 0, 0, 0, 0, 0}}}, {Name: "content", Strings: []string{"replacement"}}, {Name: "user", Strings: []string{"tenant"}}, {Name: "path", Strings: []string{"source"}}}
	if _, err := col.ReplaceTypedBatch(ids[1:2], retained[1:2], replacement); err != nil {
		t.Fatal(err)
	}
	current, err := col.OpenCollectionReadView()
	if err != nil {
		t.Fatal(err)
	}
	defer current.Close()
	limits := typedGraphOverlayLimits{Rows: 8, Tombstones: 8, Bytes: 1 << 20}
	overlay, err := prepareTypedGraphOverlaySearch(base, current, limits)
	if err != nil {
		t.Fatal(err)
	}
	var buffer VectorIndexSearchBuffer
	query := []float32{1, 0, 0, 0, 0, 0, 0, 0}
	plan, err := prepareTypedGraphFilter(overlay, HybridScalarFilter{IndexName: "user", Value: "tenant"}, typedGraphFilterLimits{SourceIDs: 100, SourceBytes: 10000, RetainedBytes: 10000, MappingWork: 1000, InspectedEntries: 1000})
	if err != nil || plan.count != 1 || len(plan.delta) != 1 || plan.base.Count() != 0 {
		t.Fatalf("prepared current filter=%+v err=%v", plan, err)
	}
	searchValue := func(value string) ([]VectorIndexSearchResult, error) {
		p, err := prepareTypedGraphFilter(overlay, HybridScalarFilter{IndexName: "user", Value: value}, typedGraphFilterLimits{SourceIDs: 100, SourceBytes: 10000, RetainedBytes: 10000, MappingWork: 1000, InspectedEntries: 1000})
		if err != nil {
			return nil, err
		}
		results, _, err := overlay.searchPreparedFilter(p, query, 2, 8, 32, &buffer)
		return results, err
	}
	filtered, _, err := overlay.searchPreparedFilter(plan, query, 2, 8, 32, &buffer)
	if err != nil || len(filtered) != 1 || string(filtered[0].ID) != "base-1" || filtered[0].Score != -1 {
		t.Fatalf("current scalar replacement authority: %+v %v", filtered, err)
	}
	fetched, err := current.FetchDocumentsForVectorIndexSearchResults(filtered, DocumentFetchOptions{})
	if err != nil || len(fetched.Results) != 1 || !fetched.Results[0].Found || !bytes.Contains(fetched.Results[0].Document, []byte(`"content":"replacement"`)) {
		t.Fatalf("same-pin final materialization: %+v %v", fetched, err)
	}
	for _, old := range []string{"base-0", "base-1"} {
		filtered, err = searchValue(old)
		if err != nil || len(filtered) != 0 {
			t.Fatalf("old scalar posting %q leaked: %+v %v", old, filtered, err)
		}
	}
	filtered, err = searchValue("base-2")
	if err != nil || len(filtered) != 1 || string(filtered[0].ID) != "base-2" {
		t.Fatalf("direct base vector lookup: %+v %v", filtered, err)
	}
	allPlan, err := prepareTypedGraphFilter(overlay, HybridScalarFilter{IndexName: "user", Range: &IndexRangeOptions{Lower: IndexRangeBound{Value: "base-0", Inclusive: true}, Upper: IndexRangeBound{Value: "tenant", Inclusive: true}}}, typedGraphFilterLimits{SourceIDs: 100, SourceBytes: 10000, RetainedBytes: 10000, MappingWork: 1000, InspectedEntries: 1000})
	if err != nil {
		t.Fatal(err)
	}
	tied, tieStats, err := overlay.searchPreparedFilter(allPlan, []float32{0, 0, 1, 0, 0, 0, 0, 0}, 2, 8, 32, &buffer)
	if err != nil || len(tied) != 2 || string(tied[0].ID) != "base-1" || string(tied[1].ID) != "base-2" || tieStats.DeltaScored != 1 {
		t.Fatalf("exact base/delta cutoff tie: %+v stats=%+v err=%v", tied, tieStats, err)
	}
	if _, _, err := overlay.searchPreparedFilter(plan, query, 2, 8, 0, &buffer); !errors.Is(err, errTypedGraphSearchBudget) || len(buffer.results) != 0 {
		t.Fatalf("query budget left stale results: %v", err)
	}
	if err := col.Delete(ids[1]); err != nil {
		t.Fatal(err)
	}
	replacement[1].Strings[0] = "future reinsert"
	replacement[2].Strings[0] = "future"
	if _, _, err := col.InsertTypedBatchWithStats(ids[1:2], retained[1:2], replacement); err != nil {
		t.Fatal(err)
	}
	if err := col.Flush(); err != nil {
		t.Fatal(err)
	}
	filtered, _, err = overlay.searchPreparedFilter(plan, query, 2, 8, 32, &buffer)
	if err != nil || len(filtered) != 1 {
		t.Fatalf("later delete/reinsert changed pinned postings: %+v %v", filtered, err)
	}
	fetched, err = current.FetchDocumentsForVectorIndexSearchResults(filtered, DocumentFetchOptions{})
	if err != nil || len(fetched.Results) != 1 || !bytes.Contains(fetched.Results[0].Document, []byte(`"content":"replacement"`)) {
		t.Fatalf("later write changed pinned final document: %+v %v", fetched, err)
	}
	results, stats, err := overlay.search(query, 2, 8, 32, &buffer)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 || string(results[0].ID) != "base-2" || string(results[1].ID) != "base-3" || stats.BaseShadowed != 2 {
		t.Fatalf("shadowed original top two underfilled/leaked: %+v stats=%+v", results, stats)
	}
	if results, stats, err := overlay.search(query, 2, 4, 6, &buffer); !errors.Is(err, errTypedGraphSearchBudget) || results != nil || stats.Base.PreparedScoreCalls != 4 || stats.Base.Candidates > stats.Base.PreparedScoreCalls || stats.DeltaScored != 0 {
		t.Fatalf("candidate cap returned success/partial results: %+v scores=%d layer0=%d delta=%d err=%v", results, stats.Base.PreparedScoreCalls, stats.Base.Candidates, stats.DeltaScored, err)
	}
	if len(buffer.results) != 0 {
		t.Fatal("cap error retained previous response view")
	}
	results, _, err = overlay.search(query, 2, 8, 32, &buffer)
	if err != nil || len(results) != 2 || string(results[0].ID) != "base-2" {
		t.Fatalf("reuse after cap error: %+v %v", results, err)
	}
	if _, _, err := overlay.search(query[:1], 2, 8, 32, &buffer); err == nil || len(buffer.results) != 0 {
		t.Fatalf("invalid query retained results: %v", err)
	}
	if _, _, err := overlay.search(query, 2, 8, 1, &buffer); !errors.Is(err, errTypedGraphSearchBudget) || len(buffer.results) != 0 {
		t.Fatalf("invalid budget retained results: %v", err)
	}
	searchAllocs := testing.AllocsPerRun(100, func() {
		if _, _, err := overlay.search(query, 2, 8, 32, &buffer); err != nil {
			t.Fatal(err)
		}
	})
	prepareAllocs := testing.AllocsPerRun(3, func() {
		if _, err := prepareTypedGraphOverlaySearch(base, current, limits); err != nil {
			t.Fatal(err)
		}
	})
	t.Logf("diagnostic only: prepared base=8x8D suffix=2 rows; warmed buffered search %.0f allocs/op; preparation with existing pins/caches %.0f allocs/op", searchAllocs, prepareAllocs)
	missing := *base
	missingReader := *base.reader
	missingReader.hnswSearchPack = nil
	missing.reader = &missingReader
	if _, err := prepareTypedGraphOverlaySearch(&missing, current, limits); !errors.Is(err, errColumnHNSWSearchPackSearchUnavailable) {
		t.Fatalf("missing pack silently selected uncapped generic traversal: %v", err)
	}
	if err := current.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := overlay.search(query, 2, 8, 32, &buffer); !errors.Is(err, ErrVectorIndexSnapshotMismatch) {
		t.Fatalf("closed current view accepted: %v", err)
	}
}

func TestTypedGraphOverlayExistingBaseMutation(t *testing.T) {
	for _, operation := range []string{"insert", "replace", "delete"} {
		t.Run(operation, func(t *testing.T) {
			_, db, col := openTypedMinimaCollection(t)
			defer db.Close()
			ids, retained := [][]byte{[]byte("base")}, [][]byte{[]byte(`{"id":"base"}`)}
			columns := []TypedColumnBatch{{Name: "embedding", Float32Vectors: [][]float32{{1, 0, 0, 0, 0, 0, 0, 0}}}, {Name: "content", Strings: []string{"alpha"}}, {Name: "user", Strings: []string{"tenant"}}, {Name: "path", Strings: []string{"source"}}}
			if _, _, err := col.InsertTypedBatchWithStats(ids, retained, columns); err != nil {
				t.Fatal(err)
			}
			if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
				t.Fatal(err)
			}
			base, err := col.OpenVectorIndexSearcher(VectorIndexSearcherOptions{IndexName: "embedding_graph"})
			if err != nil {
				t.Fatal(err)
			}
			defer base.Close()
			wantID := "base"
			switch operation {
			case "insert":
				ids[0], retained[0], wantID = []byte("new"), []byte(`{"id":"new"}`), "new"
				columns[0].Float32Vectors[0] = []float32{0, 1, 0, 0, 0, 0, 0, 0}
				_, _, err = col.InsertTypedBatchWithStats(ids, retained, columns)
			case "replace":
				columns[0].Float32Vectors[0] = []float32{0, 1, 0, 0, 0, 0, 0, 0}
				_, err = col.ReplaceTypedBatch(ids, retained, columns)
			case "delete":
				wantID = ""
				err = col.Delete(ids[0])
			}
			if err != nil {
				t.Fatalf("existing-base %s admission: %v", operation, err)
			}
			gotOnline, err := col.SearchVectorIndex(VectorIndexSearchOptions{IndexName: "embedding_graph", Query: []float32{0, 1, 0, 0, 0, 0, 0, 0}, TopK: 1, EfSearch: 8})
			if err != nil {
				t.Fatalf("online mutable graph search err=%v want immediate visibility", err)
			}
			if wantID != "" && (len(gotOnline.Results) == 0 || string(gotOnline.Results[0].ID) != wantID) {
				t.Fatalf("online mutable graph search results=%+v want top ID %q", gotOnline.Results, wantID)
			}
			current, err := col.OpenCollectionReadView()
			if err != nil {
				t.Fatal(err)
			}
			defer current.Close()
			suffix, err := prepareTypedGraphOverlaySuffix(base, current, typedGraphOverlayLimits{Rows: 8, Tombstones: 8, Bytes: 1 << 20})
			if err != nil {
				t.Fatal(err)
			}
			// The actual current manifest rejects a different immutable graph
			// identity even when collection/schema/index definitions are equal.
			staleBase := *base
			staleReader := *base.reader
			staleReader.graph.BaseManifestChecksum++
			staleBase.reader = &staleReader
			if _, err := prepareTypedGraphOverlaySuffix(&staleBase, current, typedGraphOverlayLimits{Rows: 8, Tombstones: 8, Bytes: 1 << 20}); !errors.Is(err, ErrVectorIndexSnapshotMismatch) {
				t.Fatalf("different graph identity accepted: %v", err)
			}
			rows, err := suffix.prepareRows(current, 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 1 || string(rows[0].ID) != string(ids[0]) || rows[0].Deleted != (wantID == "") {
				t.Fatalf("wrong authoritative suffix: %+v", rows)
			}
			if wantID != "" && (len(rows[0].Values) != 4 || len(rows[0].Values[0].Float32Vector) != 8 || rows[0].Values[0].Float32Vector[1] != 1 || rows[0].Values[1].String != "alpha") {
				t.Fatalf("typed suffix lost vector/string authority: %+v", rows[0].Values)
			}
			overlay, err := prepareTypedGraphOverlaySearch(base, current, typedGraphOverlayLimits{Rows: 8, Tombstones: 8, Bytes: 1 << 20})
			if err != nil {
				t.Fatal(err)
			}
			var buffer VectorIndexSearchBuffer
			results, stats, err := overlay.search([]float32{0, 1, 0, 0, 0, 0, 0, 0}, 1, 8, 32, &buffer)
			if err != nil {
				t.Fatal(err)
			}
			if wantID == "" {
				if len(results) != 0 || stats.BaseShadowed != 1 {
					t.Fatalf("deleted base row leaked: %+v stats=%+v", results, stats)
				}
			} else if len(results) != 1 || string(results[0].ID) != wantID || results[0].Score < 0.999 || stats.DeltaScored != 1 {
				t.Fatalf("internal merged search lost typed mutation: %+v stats=%+v", results, stats)
			}
			if _, err := prepareTypedGraphOverlaySuffix(base, current, typedGraphOverlayLimits{Rows: 8, Tombstones: 8, Bytes: 1}); !errors.Is(err, errTypedGraphOverlayFoldNeeded) {
				t.Fatalf("byte bound: %v", err)
			}
		})
	}
}

func TestTypedGraphOverlayRepeatedMutationAndSnapshot(t *testing.T) {
	_, db, col := openTypedMinimaCollection(t)
	defer db.Close()
	ids, retained := [][]byte{[]byte("base")}, [][]byte{[]byte(`{"id":"base"}`)}
	columns := []TypedColumnBatch{{Name: "embedding", Float32Vectors: [][]float32{{1, 0, 0, 0, 0, 0, 0, 0}}}, {Name: "content", Strings: []string{"original"}}, {Name: "user", Strings: []string{"tenant"}}, {Name: "path", Strings: []string{"source"}}}
	if _, _, err := col.InsertTypedBatchWithStats(ids, retained, columns); err != nil {
		t.Fatal(err)
	}
	if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
		t.Fatal(err)
	}
	base, err := col.OpenVectorIndexSearcher(VectorIndexSearcherOptions{IndexName: "embedding_graph"})
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	limits := typedGraphOverlayLimits{Rows: 3, Tombstones: 1, Bytes: 1 << 20}
	var pinned *CollectionReadView
	for version := 1; version <= 2; version++ {
		columns[0].Float32Vectors[0] = make([]float32, 8)
		columns[0].Float32Vectors[0][version] = 1
		columns[1].Strings[0] = []string{"", "first", "second"}[version]
		if _, err := col.ReplaceTypedBatch(ids, retained, columns); err != nil {
			t.Fatal(err)
		}
		current, err := col.OpenCollectionReadView()
		if err != nil {
			t.Fatal(err)
		}
		defer current.Close()
		if version == 1 {
			pinned = current
		}
		suffix, err := prepareTypedGraphOverlaySuffix(base, current, limits)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := suffix.prepareRows(current, limits.Bytes)
		if err != nil {
			t.Fatal(err)
		}
		if suffix.rows != version || len(rows) != 1 || rows[0].Values[0].Float32Vector[version] != 1 || rows[0].Values[1].String != columns[1].Strings[0] {
			t.Fatalf("version %d suffix=%d rows=%+v", version, suffix.rows, rows)
		}
	}
	// A later deletion must not alter the logical query view already pinned.
	if err := col.Delete(ids[0]); err != nil {
		t.Fatal(err)
	}
	oldSuffix, err := prepareTypedGraphOverlaySuffix(base, pinned, limits)
	if err != nil {
		t.Fatal(err)
	}
	oldRows, err := oldSuffix.prepareRows(pinned, limits.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	if len(oldRows) != 1 || oldRows[0].Values[0].Float32Vector[1] != 1 || oldRows[0].Values[1].String != "first" {
		t.Fatalf("pinned authority changed: %+v", oldRows)
	}
	current, err := col.OpenCollectionReadView()
	if err != nil {
		t.Fatal(err)
	}
	defer current.Close()
	suffix, err := prepareTypedGraphOverlaySuffix(base, current, limits)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := suffix.prepareRows(current, limits.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	if suffix.rows != 3 || suffix.tombstones != 1 || len(rows) != 1 || !rows[0].Deleted {
		t.Fatalf("cumulative deletion lost: suffix=%+v rows=%+v", suffix, rows)
	}
	limits.Rows = 2
	if _, err := prepareTypedGraphOverlaySuffix(base, current, limits); !errors.Is(err, errTypedGraphOverlayFoldNeeded) {
		t.Fatalf("surviving row hid cumulative work: %v", err)
	}
	// This profile does not support index drop/recreate: preserve its existing
	// root-publication barrier rather than claiming a new lifecycle guarantee.
	def := base.reader.def
	if _, err := col.DropVectorIndex(def.Name); !errors.Is(err, backenddb.ErrCommandWALUnsupported) {
		t.Fatalf("index drop crossed existing command-WAL lifecycle barrier: %v", err)
	}
	unchanged, err := col.OpenCollectionReadView()
	if err != nil {
		t.Fatal(err)
	}
	defer unchanged.Close()
	limits.Rows = 3
	if _, err := prepareTypedGraphOverlaySuffix(base, unchanged, limits); err != nil {
		t.Fatalf("rejected drop changed the pinned graph lineage: %v", err)
	}
}
