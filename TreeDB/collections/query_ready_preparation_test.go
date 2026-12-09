package collections

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

func TestPrepareQueryReadyColumnGenerationRoutesJSONBenchAfterReopen(t *testing.T) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		t.Skip("query-ready generation file open requires read-only mmap support")
	}
	events := columnPhysicalJSONBenchParityEventsP0()
	_, collection, closeFn, _ := openColumnPhysicalJSONBenchTypedColumnPartFixture1947(t, events)
	defer closeFn()

	prepared, err := collection.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{
		MaxWorkers: 1, MaxInFlightBytes: 64 << 20,
	})
	if err != nil {
		t.Fatalf("prepare query-ready generation: %v", err)
	}
	defer func() { _ = prepared.Close() }()
	files := prepared.Files()
	if files.Base.Path == "" || files.Base.Offset < 0 || files.Base.Length <= 0 || files.Base.Generation == 0 || files.Base.Kind != QueryReadyColumnGenerationBase {
		t.Fatalf("invalid exact base descriptor: %+v", files.Base)
	}
	info, err := os.Stat(files.Base.Path)
	if err != nil {
		t.Fatal(err)
	}
	if end := files.Base.Offset + files.Base.Length; end > info.Size() {
		t.Fatalf("base descriptor end=%d exceeds file=%d", end, info.Size())
	}
	stats := prepared.Stats()
	if stats.SourceParts != 1 || stats.SourceRows != int64(len(events)) || stats.SourceBytes <= 0 || stats.OutputBytes != files.Base.Length || stats.ExecutionBytes <= 0 || stats.ExecutionColumns <= 0 || stats.AssetsProduced != 1 {
		t.Fatalf("preparation stats=%+v", stats)
	}
	wantIdentity, ok := collection.ColumnStoreCacheIdentity()
	if !ok {
		t.Fatal("reopened collection has no cache identity")
	}
	if got := prepared.SnapshotIdentity(); got != wantIdentity {
		t.Fatalf("snapshot identity=%+v want %+v", got, wantIdentity)
	}
	openedDuringPreparation := collection.collectionQueryReadyGenerationCacheSnapshot()
	if !openedDuringPreparation.Present || openedDuringPreparation.Open.OpenAttempts != 1 || openedDuringPreparation.Open.ColdOpens != 1 || openedDuringPreparation.ActiveLeases != 0 {
		t.Fatalf("query-independent generation was not opened during preparation: %+v", openedDuringPreparation)
	}

	scanned := scanColumnPhysicalJSONBenchParityEventsP0(t, collection, len(events))
	commitCreate := []ColumnPhysicalQueryPredicate{{Column: "kind", Value: "commit"}, {Column: "operation", Value: "create"}}
	postCreate := append(append([]ColumnPhysicalQueryPredicate(nil), commitCreate...), ColumnPhysicalQueryPredicate{Column: "collection", Value: "app.bsky.feed.post"})
	feedCreate := append(append([]ColumnPhysicalQueryPredicate(nil), commitCreate...), ColumnPhysicalQueryPredicate{Column: "collection", Kind: ColumnPhysicalQueryPredicateInList, Values: []string{"app.bsky.feed.post", "app.bsky.feed.repost", "app.bsky.feed.like"}})
	cases := []struct {
		name string
		req  ColumnPhysicalQueryRequest
	}{
		{"q1", ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupCount, GroupColumn: "collection"}},
		{"q2", ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupCountAndDistinct, GroupColumn: "collection", DistinctColumn: "did", Predicates: commitCreate}},
		{"q3", ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupHourCount, GroupColumn: "collection", ValueColumn: "time_us", Predicates: feedCreate}},
		{"q4a", ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupMinInt64, GroupColumn: "did", ValueColumn: "time_us", Predicates: postCreate}},
		{"q5", ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupInt64Span, GroupColumn: "did", ValueColumn: "time_us", Predicates: postCreate}},
		{"sum_time_second_of_day_square", ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQuerySumSecondOfDaySquare, ValueColumn: "time_us"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runner, err := collection.PrepareQueryReadyColumnPhysicalQuery(files, tc.req)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = runner.Close() }()
			for run := 0; run < 2; run++ {
				result, err := runner.Run()
				if err != nil {
					t.Fatal(err)
				}
				wantHash := columnPhysicalJSONBenchHashLinesP0(columnPhysicalJSONBenchReferenceLinesP0(tc.name, scanned))
				gotHash := columnPhysicalJSONBenchHashLinesP0(columnPhysicalJSONBenchPhysicalLinesP0(tc.name, result.Groups))
				if gotHash != wantHash {
					t.Fatalf("hash=%016x want=%016x groups=%+v", gotHash, wantHash, result.Groups)
				}
				diag := result.Diagnostics
				if diag.StorageSource != ColumnPhysicalQueryStorageSourceQueryReadyBaseDelta || diag.QueryReadyEncodedExecutions != 1 || diag.DocumentMaterializations != 0 || diag.QueryReadyLegacyFallbacks != 0 || diag.QueryReadyPrecomputedAnswers != 0 {
					t.Fatalf("routing diagnostics=%+v", diag)
				}
				if tc.req.TopK == 0 && diag.TopKCandidates != 0 {
					t.Fatalf("non-TopK query reported %d TopK candidates", diag.TopKCandidates)
				}
			}
		})
	}
	open := collection.collectionQueryReadyGenerationCacheSnapshot().Open
	if open.OpenAttempts != 1 || open.CacheHits < len(cases) || open.LogicalImageBytes != files.Base.Length {
		t.Fatalf("M3 exact-range open stats=%+v descriptor=%+v", open, files.Base)
	}
}

func TestPrepareQueryReadyColumnGenerationPreservesPartLocalPrimaryIDDomains(t *testing.T) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		t.Skip("query-ready generation file open requires read-only mmap support")
	}
	events := columnPhysicalJSONBenchParityEventsP0()
	_, collection, closeFn, refs := openColumnPhysicalJSONBenchTypedColumnPartBatches1947(t, [][]columnPhysicalJSONBenchParityEventP0{
		events[:len(events)/2],
		events[len(events)/2:],
	})
	defer closeFn()
	if len(refs) != 2 {
		t.Fatalf("typed-column source parts=%d want 2", len(refs))
	}

	prepared, err := collection.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{
		MaxWorkers: 1, MaxInFlightBytes: 64 << 20,
	})
	if err != nil {
		t.Fatalf("prepare query-ready generation: %v", err)
	}
	defer func() { _ = prepared.Close() }()
	if stats := prepared.Stats(); stats.SourceParts != 2 || stats.SourceRows != int64(len(events)) {
		t.Fatalf("preparation stats=%+v", stats)
	}

	request := ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupCount, GroupColumn: "collection"}
	runner, err := collection.PrepareQueryReadyColumnPhysicalQuery(prepared.Files(), request)
	if err != nil {
		t.Fatalf("prepare query-ready query: %v", err)
	}
	defer func() { _ = runner.Close() }()
	result, err := runner.Run()
	if err != nil {
		t.Fatalf("run query-ready query: %v", err)
	}
	want := columnPhysicalJSONBenchHashLinesP0(columnPhysicalJSONBenchReferenceLinesP0("q1", scanColumnPhysicalJSONBenchParityEventsP0(t, collection, len(events))))
	got := columnPhysicalJSONBenchHashLinesP0(columnPhysicalJSONBenchPhysicalLinesP0("q1", result.Groups))
	if got != want || result.Diagnostics.RowsScanned != len(events) {
		t.Fatalf("hash=%016x want=%016x rows_scanned=%d want=%d groups=%+v diagnostics=%+v", got, want, result.Diagnostics.RowsScanned, len(events), result.Groups, result.Diagnostics)
	}
}

func TestPrepareQueryReadyColumnGenerationCancellationAndLifetime(t *testing.T) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		t.Skip("query-ready generation file open requires read-only mmap support")
	}
	_, collection, closeFn, _ := openColumnPhysicalJSONBenchTypedColumnPartFixture1947(t, columnPhysicalJSONBenchParityEventsP0())
	defer closeFn()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := collection.PrepareQueryReadyColumnGeneration(ctx, QueryReadyColumnPreparationOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled preparation err=%v", err)
	}

	prepared, err := collection.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{})
	if err != nil {
		t.Fatal(err)
	}
	files := prepared.Files()
	runner, err := collection.PrepareQueryReadyColumnPhysicalQuery(files, ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupCount, GroupColumn: "collection"})
	if err != nil {
		t.Fatal(err)
	}
	if err := prepared.Close(); !errors.Is(err, ErrQueryReadyColumnGenerationBusy) {
		t.Fatalf("close owner with active runner err=%v want busy", err)
	}
	secondRunner, err := collection.PrepareQueryReadyColumnPhysicalQuery(files, ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupCount, GroupColumn: "collection"})
	if err != nil {
		t.Fatalf("busy owner close changed file-set ownership: %v", err)
	}
	if _, err := secondRunner.Run(); err != nil {
		t.Fatalf("runner acquired after busy owner close: %v", err)
	}
	if err := secondRunner.Close(); err != nil {
		t.Fatalf("close runner acquired after busy owner close: %v", err)
	}
	if _, err := runner.Run(); err != nil {
		t.Fatalf("active runner lost lifetime after rejected owner close: %v", err)
	}
	if err := runner.Close(); err != nil {
		t.Fatalf("close final runner: %v", err)
	}
	if err := prepared.Close(); err != nil {
		t.Fatalf("close owner after final runner: %v", err)
	}
	if _, err := collection.PrepareQueryReadyColumnPhysicalQuery(files, ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupCount, GroupColumn: "collection"}); err == nil {
		t.Fatal("prepared file set remained acquirable after owner close")
	}
	if info, err := os.Stat(files.Base.Path); err == nil {
		if info.Size() != files.Base.Offset {
			t.Fatalf("prepared tail retained after final lease: size=%d want %d", info.Size(), files.Base.Offset)
		}
	} else if !os.IsNotExist(err) {
		t.Fatal(err)
	}
}

func TestPreparedGenerationOwnerCloseRetiresOnlyItsFileSelection(t *testing.T) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		t.Skip("query-ready generation file open requires read-only mmap support")
	}
	_, collection, closeFn, _ := openColumnPhysicalJSONBenchTypedColumnPartFixture1947(t, columnPhysicalJSONBenchParityEventsP0())
	defer closeFn()
	oldPrepared, err := collection.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = oldPrepared.Close() }()
	newPrepared, err := collection.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = newPrepared.Close() }()
	oldFiles, newFiles := oldPrepared.Files(), newPrepared.Files()
	if oldFiles.Base == newFiles.Base {
		t.Fatalf("preparations unexpectedly selected the same base descriptor: %+v", oldFiles.Base)
	}
	request := ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupCount, GroupColumn: "collection"}
	oldRunner, err := collection.PrepareQueryReadyColumnPhysicalQuery(oldFiles, request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := oldRunner.Run(); err != nil {
		t.Fatal(err)
	}
	if err := oldRunner.Close(); err != nil {
		t.Fatal(err)
	}
	newRunner, err := collection.PrepareQueryReadyColumnPhysicalQuery(newFiles, request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = newRunner.Close() }()
	if err := oldPrepared.Close(); err != nil {
		t.Fatalf("close old owner while replacement runner is active: %v", err)
	}
	if _, err := newRunner.Run(); err != nil {
		t.Fatalf("replacement runner after old owner close: %v", err)
	}
	if err := newRunner.Close(); err != nil {
		t.Fatal(err)
	}
	if err := newPrepared.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestPrepareQueryReadyColumnGenerationExecutesCanonicalColumnStoreKinds(t *testing.T) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		t.Skip("query-ready generation file open requires read-only mmap support")
	}
	_, collection, closeFn, _ := openColumnPhysicalJSONBenchTypedColumnPartFixture1947(t, columnPhysicalJSONBenchParityEventsP0())
	defer closeFn()
	prepared, err := collection.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = prepared.Close() }()

	for _, tc := range []struct {
		name string
		req  ColumnPhysicalQueryRequest
	}{
		{name: "q2_group_count_distinct", req: ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupCountDistinct, GroupColumn: "kind", DistinctColumn: "did"}},
		{name: "q3_hour_count", req: ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryHourCount, ValueColumn: "time_us"}},
		{name: "q4b_group_max", req: ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupMaxInt64, GroupColumn: "did", ValueColumn: "time_us"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want, err := collection.RunColumnPhysicalQuery(tc.req)
			if err != nil {
				t.Fatalf("reference query: %v", err)
			}
			runner, err := collection.PrepareQueryReadyColumnPhysicalQuery(prepared.Files(), tc.req)
			if err != nil {
				t.Fatalf("prepare query-ready query: %v", err)
			}
			defer func() { _ = runner.Close() }()
			got, err := runner.Run()
			if err != nil {
				t.Fatalf("run query-ready query: %v", err)
			}
			if !slices.Equal(got.Groups, want.Groups) {
				t.Fatalf("groups=%+v want=%+v", got.Groups, want.Groups)
			}
			if tc.req.Kind == ColumnPhysicalQueryHourCount {
				for _, group := range got.Groups {
					if group.Hour != 0 {
						t.Fatalf("plain hour-count group=%+v leaked internal hour; want the public key/count shape", group)
					}
				}
			}
			if got.Diagnostics.StorageSource != ColumnPhysicalQueryStorageSourceQueryReadyBaseDelta || got.Diagnostics.QueryReadyEncodedExecutions != 1 || got.Diagnostics.DocumentMaterializations != 0 || got.Diagnostics.QueryReadyLegacyFallbacks != 0 {
				t.Fatalf("routing diagnostics=%+v", got.Diagnostics)
			}
		})
	}
}

func TestPrepareQueryReadyColumnGenerationRejectsCombinedSourceBuildBound(t *testing.T) {
	_, collection, closeFn, refs := openColumnPhysicalJSONBenchTypedColumnPartFixture1947(t, columnPhysicalJSONBenchParityEventsP0())
	defer closeFn()
	if len(refs) != 1 || refs[0].Length <= 1 {
		t.Fatalf("source refs=%+v", refs)
	}
	before := len(collection.columnAssetLifecycleRegistrySnapshot())
	_, err := collection.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{MaxWorkers: 1, MaxInFlightBytes: refs[0].Length - 1})
	var bound *QueryReadyColumnPreparationBoundError
	if !errors.As(err, &bound) || bound.RequiredBytes != refs[0].Length || bound.MaxBytes != refs[0].Length-1 {
		t.Fatalf("bound err=%v detail=%+v", err, bound)
	}
	bound = nil
	_, err = collection.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{MaxWorkers: 1, MaxInFlightBytes: refs[0].Length})
	if !errors.As(err, &bound) || bound.RequiredBytes <= refs[0].Length || bound.MaxBytes != refs[0].Length {
		t.Fatalf("combined bound err=%v detail=%+v", err, bound)
	}
	if after := len(collection.columnAssetLifecycleRegistrySnapshot()); after != before {
		t.Fatalf("bound rejection registered prepared assets: before=%d after=%d", before, after)
	}
}

func TestPrepareQueryReadyColumnGenerationAdmitsBoundedMultiPartPeak(t *testing.T) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		t.Skip("query-ready generation file open requires read-only mmap support")
	}
	events := columnPhysicalJSONBenchParityEventsP0()
	batches := make([][]columnPhysicalJSONBenchParityEventP0, 4)
	for batchIndex := range batches {
		batches[batchIndex] = make([]columnPhysicalJSONBenchParityEventP0, len(events))
		for eventIndex, event := range events {
			event.ID = fmt.Sprintf("p%d-%s", batchIndex, event.ID)
			batches[batchIndex][eventIndex] = event
		}
	}
	_, collection, closeFn, refs := openColumnPhysicalJSONBenchTypedColumnPartBatches1947(t, batches)
	defer closeFn()
	if len(refs) != len(batches) {
		t.Fatalf("typed source refs=%d want %d", len(refs), len(batches))
	}
	legacyParts := make([]typedcolumn.QueryReadyBasePartInput, 0, len(refs))
	var sourceBytes, primaryBase int64
	for index, ref := range refs {
		raw, err := readColumnPhysicalAssetFromManager(collection.db.ColumnAssetRootDir(), ref)
		if err != nil {
			t.Fatalf("read source[%d]: %v", index, err)
		}
		image, err := typedcolumn.ParseColumnPartImage(raw)
		if err != nil {
			t.Fatalf("parse source[%d]: %v", index, err)
		}
		legacyParts = append(legacyParts, typedcolumn.QueryReadyBasePartInput{SourceGeneration: ref.Generation, Image: image, PrimaryIDMode: typedcolumn.QueryReadyPrimaryIDDensePartLocal, PrimaryIDBase: primaryBase})
		primaryBase += int64(image.Rows)
		sourceBytes += int64(len(raw))
	}
	legacyBuild, err := estimateQueryReadyBuildWorkingBytes(queryReadyBuildRequest{Kind: queryReadyBuildBase, Identity: typedcolumn.QueryReadyBaseIdentity{Generation: refs[len(refs)-1].Generation}, Parts: legacyParts})
	if err != nil {
		t.Fatalf("estimate legacy build: %v", err)
	}
	legacyPeak := sourceBytes + legacyBuild

	baseline, err := collection.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{MaxWorkers: 1, MaxInFlightBytes: 64 << 20})
	if err != nil {
		t.Fatalf("baseline preparation: %v", err)
	}
	baselineStats := baseline.Stats()
	if err := baseline.Close(); err != nil {
		t.Fatalf("close baseline preparation: %v", err)
	}
	if sourceBytes <= 1 || legacyPeak <= sourceBytes/2 {
		t.Fatalf("legacy source=%d peak=%d cannot form multi-part lifetime bound", sourceBytes, legacyPeak)
	}
	bound := legacyPeak - sourceBytes/2
	prepared, err := collection.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{MaxWorkers: 1, MaxInFlightBytes: bound})
	if err != nil {
		t.Fatalf("bounded multi-part preparation should admit below legacy combined peak=%d at bound=%d (candidate estimate=%d): %v", legacyPeak, bound, baselineStats.EstimatedPeakInFlightBytes, err)
	}
	defer func() { _ = prepared.Close() }()
	if stats := prepared.Stats(); stats.EstimatedPeakInFlightBytes > bound {
		t.Fatalf("prepared stats=%+v exceed admission bound=%d", stats, bound)
	}
}

// TestPrepareQueryReadyColumnGenerationOneMillionRowsSmoke keeps the
// production-shaped 1M fixture opt-in: it is a release gate, not a unit-test
// tax. Run with TREEDB_QUERY_READY_1M_SMOKE=true.
func TestPrepareQueryReadyColumnGenerationOneMillionRowsSmoke(t *testing.T) {
	if os.Getenv("TREEDB_QUERY_READY_1M_SMOKE") != "true" {
		t.Skip("set TREEDB_QUERY_READY_1M_SMOKE=true to run the 1M query-ready preparation smoke")
	}
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		t.Skip("query-ready generation file open requires read-only mmap support")
	}
	_, collection, closeFn, _ := openColumnPhysicalJSONBenchTypedColumnPartBatches1947(t, queryReadyOneMillionTypedColumnBatches(t))
	defer closeFn()
	prepared, err := collection.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{
		MaxWorkers: 1, MaxInFlightBytes: 1 << 30,
	})
	if err != nil {
		t.Fatalf("prepare 1M query-ready generation: %v", err)
	}
	defer func() { _ = prepared.Close() }()
	if stats := prepared.Stats(); stats.SourceRows != queryReadyOneMillionRows || stats.SourceParts != queryReadyOneMillionRows/queryReadyOneMillionBatchRows || stats.OutputBytes <= 0 || stats.EstimatedPeakInFlightBytes <= 0 {
		t.Fatalf("1M preparation stats=%+v", stats)
	}
	runner, err := collection.PrepareQueryReadyColumnPhysicalQuery(prepared.Files(), ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupCount, GroupColumn: "kind"})
	if err != nil {
		t.Fatalf("prepare 1M query-ready q1: %v", err)
	}
	defer func() { _ = runner.Close() }()
	result, err := runner.Run()
	if err != nil {
		t.Fatalf("run 1M query-ready q1: %v", err)
	}
	if len(result.Groups) != 4 || result.Diagnostics.RowsScanned != queryReadyOneMillionRows || result.Diagnostics.StorageSource != ColumnPhysicalQueryStorageSourceQueryReadyBaseDelta {
		t.Fatalf("1M query-ready q1 result=%+v", result)
	}
}

func BenchmarkPrepareQueryReadyColumnGeneration1M(b *testing.B) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		b.Skip("query-ready generation file open requires read-only mmap support")
	}
	_, collection, closeFn, _ := openColumnPhysicalJSONBenchTypedColumnPartBatches1947(b, queryReadyOneMillionTypedColumnBatches(b))
	b.Cleanup(closeFn)
	options := QueryReadyColumnPreparationOptions{MaxWorkers: 1, MaxInFlightBytes: 1 << 30}
	preview, err := collection.PrepareQueryReadyColumnGeneration(context.Background(), options)
	if err != nil {
		b.Fatalf("preview 1M query-ready preparation: %v", err)
	}
	stats := preview.Stats()
	if err := preview.Close(); err != nil {
		b.Fatalf("close preview 1M query-ready preparation: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		prepared, err := collection.PrepareQueryReadyColumnGeneration(context.Background(), options)
		if err != nil {
			b.Fatalf("prepare 1M query-ready generation: %v", err)
		}
		if err := prepared.Close(); err != nil {
			b.Fatalf("close 1M query-ready generation: %v", err)
		}
	}
	b.ReportMetric(float64(stats.SourceRows), "source_rows/op")
	b.ReportMetric(float64(stats.SourceBytes), "source_bytes/op")
	b.ReportMetric(float64(stats.OutputBytes), "output_bytes/op")
	b.ReportMetric(float64(stats.EstimatedPeakInFlightBytes), "estimated_peak_bytes/op")
}

const (
	queryReadyOneMillionRows      = 1_000_000
	queryReadyOneMillionBatchRows = 100_000
)

func queryReadyOneMillionTypedColumnBatches(tb testing.TB) [][]columnPhysicalJSONBenchParityEventP0 {
	tb.Helper()
	batches := make([][]columnPhysicalJSONBenchParityEventP0, 0, queryReadyOneMillionRows/queryReadyOneMillionBatchRows)
	for start := 0; start < queryReadyOneMillionRows; start += queryReadyOneMillionBatchRows {
		batch := make([]columnPhysicalJSONBenchParityEventP0, queryReadyOneMillionBatchRows)
		for offset := range batch {
			i := start + offset
			batch[offset] = columnPhysicalJSONBenchParityEventP0{
				ID:         fmt.Sprintf("qr%07d", i),
				TimeUS:     1_700_000_000_000_000 + int64(i),
				Kind:       fmt.Sprintf("kind_%02d", i%4),
				Operation:  "create",
				Collection: fmt.Sprintf("collection_%02d", i%4),
				Did:        fmt.Sprintf("did_%02d", i%12),
			}
		}
		batches = append(batches, batch)
	}
	return batches
}

func TestPrepareQueryReadyColumnGenerationRejectsMutationAndTombstoneState(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(testing.TB, *Collection, columnPhysicalJSONBenchParityEventP0)
	}{
		{"update", func(tb testing.TB, col *Collection, event columnPhysicalJSONBenchParityEventP0) {
			event.TimeUS++
			updateTypedColumnEvent1953(tb, col, event)
		}},
		{"tombstone", func(tb testing.TB, col *Collection, event columnPhysicalJSONBenchParityEventP0) {
			deleteTypedColumnEvent1953(tb, col, event.ID)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			events := columnPhysicalJSONBenchParityEventsP0()
			_, collection, closeFn, _ := openColumnPhysicalJSONBenchTypedColumnPartFixture1947(t, events)
			defer closeFn()
			tc.mutate(t, collection, events[0])
			if _, err := collection.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
				t.Fatalf("mutation preparation err=%v", err)
			}
		})
	}
}

func TestQueryReadyPassOneWorkerCountRespectsMaxWorkers(t *testing.T) {
	if got := queryReadyPassOneWorkerCount(1, 16); got != 1 {
		t.Fatalf("MaxWorkers=1 with 16 parts: got %d, want 1", got)
	}
	if got := queryReadyPassOneWorkerCount(2, 16); got > 2 || got < 1 {
		t.Fatalf("MaxWorkers=2 with 16 parts: got %d, want in [1,2]", got)
	}
	if got := queryReadyPassOneWorkerCount(8, 3); got != 1 {
		t.Fatalf("MaxWorkers=8 with 3 parts: got %d, want 1", got)
	}
	if got := queryReadyPassOneWorkerCount(16, 32); got > 8 {
		t.Fatalf("MaxWorkers=16 with 32 parts: got %d, want <= 8", got)
	}
}

func TestPrepareQueryReadyColumnGenerationBoundedMultiWorkerInspection(t *testing.T) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		t.Skip("query-ready generation file open requires read-only mmap support")
	}
	batches := make([][]columnPhysicalJSONBenchParityEventP0, 6)
	for b := range batches {
		batch := make([]columnPhysicalJSONBenchParityEventP0, 128)
		for i := range batch {
			idx := b*128 + i
			batch[i] = columnPhysicalJSONBenchParityEventP0{
				ID:         fmt.Sprintf("mw%05d", idx),
				TimeUS:     1_700_000_000_000_000 + int64(idx),
				Kind:       fmt.Sprintf("kind_%02d", idx%4),
				Operation:  "create",
				Collection: fmt.Sprintf("collection_%02d", idx%4),
				Did:        fmt.Sprintf("did_%02d", idx%12),
			}
		}
		batches[b] = batch
	}
	_, collection, closeFn, refs := openColumnPhysicalJSONBenchTypedColumnPartBatches1947(t, batches)
	defer closeFn()
	if len(refs) != len(batches) {
		t.Fatalf("typed source refs=%d want %d", len(refs), len(batches))
	}
	for _, workers := range []int{1, 2, 4} {
		prepared, err := collection.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{
			MaxWorkers:       workers,
			MaxInFlightBytes: 64 << 20,
		})
		if err != nil {
			t.Fatalf("PrepareQueryReadyColumnGeneration(MaxWorkers=%d) err=%v", workers, err)
		}
		stats := prepared.Stats()
		if err := prepared.Close(); err != nil {
			t.Fatalf("Close(MaxWorkers=%d) err=%v", workers, err)
		}
		if stats.SourceParts != len(batches) {
			t.Fatalf("MaxWorkers=%d SourceParts=%d, want %d", workers, stats.SourceParts, len(batches))
		}
	}
}

func TestPrepareQueryReadyColumnGenerationReclaimsDiskAcrossRepeatedRuns(t *testing.T) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		t.Skip("query-ready generation file open requires read-only mmap support")
	}

	segmentDirTotalBytes := func(t *testing.T, segmentDir string) int64 {
		t.Helper()
		entries, err := os.ReadDir(segmentDir)
		if err != nil {
			t.Fatalf("ReadDir(%s): %v", segmentDir, err)
		}
		var sum int64
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			info, err := entry.Info()
			if err != nil {
				t.Fatalf("Info(%s): %v", entry.Name(), err)
			}
			sum += info.Size()
		}
		return sum
	}

	t.Run("repeated_prepare_and_close_does_not_grow_disk", func(t *testing.T) {
		d, collection, closeFn, _ := openColumnPhysicalJSONBenchTypedColumnPartFixture1947(t, columnPhysicalJSONBenchParityEventsP0())
		defer closeFn()
		ns, err := columnAssetManagerNamespaceForRoot(d.ColumnAssetRootDir(), collection.Meta().Options.ColumnStore.AssetManager.Namespace)
		if err != nil {
			t.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
		}
		baselineBytes := segmentDirTotalBytes(t, ns.SegmentDir)

		for run := 0; run < 3; run++ {
			prepared, err := collection.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{
				MaxWorkers: 1, MaxInFlightBytes: 64 << 20,
			})
			if err != nil {
				t.Fatalf("run %d PrepareQueryReadyColumnGeneration: %v", run, err)
			}
			basePath := prepared.Files().Base.Path
			if _, err := os.Stat(basePath); err != nil {
				t.Fatalf("run %d QRBG file %s missing before close: %v", run, basePath, err)
			}
			if err := prepared.Close(); err != nil {
				t.Fatalf("run %d prepared.Close: %v", run, err)
			}
			if _, err := os.Stat(basePath); !os.IsNotExist(err) {
				t.Fatalf("run %d QRBG file %s still exists after Close (err=%v)", run, basePath, err)
			}
			afterBytes := segmentDirTotalBytes(t, ns.SegmentDir)
			if afterBytes != baselineBytes {
				t.Fatalf("run %d segment bytes=%d want baseline=%d (disk leak)", run, afterBytes, baselineBytes)
			}
		}
	})

	t.Run("overlapping_out_of_order_close_reclaims_both", func(t *testing.T) {
		d, collection, closeFn, _ := openColumnPhysicalJSONBenchTypedColumnPartFixture1947(t, columnPhysicalJSONBenchParityEventsP0())
		defer closeFn()
		ns, err := columnAssetManagerNamespaceForRoot(d.ColumnAssetRootDir(), collection.Meta().Options.ColumnStore.AssetManager.Namespace)
		if err != nil {
			t.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
		}
		baselineBytes := segmentDirTotalBytes(t, ns.SegmentDir)

		p1, err := collection.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{})
		if err != nil {
			t.Fatalf("Prepare(p1): %v", err)
		}
		p2, err := collection.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{})
		if err != nil {
			_ = p1.Close()
			t.Fatalf("Prepare(p2): %v", err)
		}
		path1, path2 := p1.Files().Base.Path, p2.Files().Base.Path
		if path1 == path2 {
			t.Fatalf("expected overlapping preparations to use distinct dedicated segments, both used %s", path1)
		}
		// Close p1 before p2: both dedicated segments must unlink cleanly.
		if err := p1.Close(); err != nil {
			t.Fatalf("p1.Close: %v", err)
		}
		if _, err := os.Stat(path1); !os.IsNotExist(err) {
			t.Fatalf("p1 QRBG file %s still exists after Close (err=%v)", path1, err)
		}
		if err := p2.Close(); err != nil {
			t.Fatalf("p2.Close: %v", err)
		}
		if _, err := os.Stat(path2); !os.IsNotExist(err) {
			t.Fatalf("p2 QRBG file %s still exists after Close (err=%v)", path2, err)
		}
		if afterBytes := segmentDirTotalBytes(t, ns.SegmentDir); afterBytes != baselineBytes {
			t.Fatalf("segment bytes=%d want baseline=%d after out-of-order close", afterBytes, baselineBytes)
		}
	})

	t.Run("collection_manager_close_reclaims_unclosed_prepared_generation", func(t *testing.T) {
		d, collection, closeFn, _ := openColumnPhysicalJSONBenchTypedColumnPartFixture1947(t, columnPhysicalJSONBenchParityEventsP0())
		ns, err := columnAssetManagerNamespaceForRoot(d.ColumnAssetRootDir(), collection.Meta().Options.ColumnStore.AssetManager.Namespace)
		if err != nil {
			closeFn()
			t.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
		}
		baselineBytes := segmentDirTotalBytes(t, ns.SegmentDir)

		prepared, err := collection.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{})
		if err != nil {
			closeFn()
			t.Fatalf("PrepareQueryReadyColumnGeneration: %v", err)
		}
		basePath := prepared.Files().Base.Path
		if _, err := os.Stat(basePath); err != nil {
			closeFn()
			t.Fatalf("QRBG file %s missing before manager close: %v", basePath, err)
		}

		// Close CollectionManager + DB WITHOUT explicitly calling prepared.Close().
		closeFn()

		if _, err := os.Stat(basePath); !os.IsNotExist(err) {
			t.Fatalf("unclosed QRBG file %s still exists after CollectionManager.Close (err=%v)", basePath, err)
		}
		if afterBytes := segmentDirTotalBytes(t, ns.SegmentDir); afterBytes != baselineBytes {
			t.Fatalf("segment bytes=%d want baseline=%d after manager close", afterBytes, baselineBytes)
		}
		// Late prepared.Close() after manager close must remain idempotent.
		if err := prepared.Close(); err != nil {
			t.Fatalf("late prepared.Close after manager close: %v", err)
		}
	})

	t.Run("column_asset_gc_reclaims_orphaned_qrbg_segment_after_crash", func(t *testing.T) {
		if !rootpublication.StableRelativeNamespaceSupported() {
			t.Skip("exact relative namespace deletion unsupported on this platform")
		}
		d, collection, closeFn, _ := openColumnPhysicalJSONBenchTypedColumnPartFixture1947(t, columnPhysicalJSONBenchParityEventsP0())
		defer closeFn()
		ns, err := columnAssetManagerNamespaceForRoot(d.ColumnAssetRootDir(), collection.Meta().Options.ColumnStore.AssetManager.Namespace)
		if err != nil {
			t.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
		}
		baselineBytes := segmentDirTotalBytes(t, ns.SegmentDir)

		// Simulate a crashed previous run leaving an unreferenced QRBG segment on disk.
		orphanRef, _, err := writeColumnAssetToFreshSegment(
			d.ColumnAssetRootDir(),
			*collection.Meta().Options.ColumnStore,
			nil,
			[]byte("orphaned-qrbg-payload-from-crashed-run"),
			ColumnAssetKindQueryReadyBase,
			999,
			queryReadyBaseAssetPartID,
		)
		if err != nil {
			t.Fatalf("writeColumnAssetToFreshSegment: %v", err)
		}
		orphanPath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), orphanRef)
		if err != nil {
			t.Fatalf("columnAssetSegmentPath: %v", err)
		}
		if _, err := os.Stat(orphanPath); err != nil {
			t.Fatalf("orphan QRBG segment missing: %v", err)
		}

		gcStats, err := collection.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{})
		if err != nil {
			t.Fatalf("ColumnAssetGC: %v", err)
		}
		if !gcStats.Plan.Complete || gcStats.Plan.Segments.Unknown != 0 || gcStats.SegmentsDeleted < 1 {
			t.Fatalf("expected ColumnAssetGC to reclaim orphaned QRBG segment cleanly, got %+v", gcStats)
		}
		if _, err := os.Stat(orphanPath); !os.IsNotExist(err) {
			t.Fatalf("orphaned QRBG segment %s still exists after ColumnAssetGC (err=%v)", orphanPath, err)
		}
		if afterBytes := segmentDirTotalBytes(t, ns.SegmentDir); afterBytes != baselineBytes {
			t.Fatalf("segment bytes=%d want baseline=%d after ColumnAssetGC", afterBytes, baselineBytes)
		}
	})
}
