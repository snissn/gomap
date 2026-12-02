package collections

import (
	"context"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"sync"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func queryReadyAutoAllSixCases() []struct {
	name string
	req  ColumnPhysicalQueryRequest
} {
	commitCreate := []ColumnPhysicalQueryPredicate{{Column: "kind", Value: "commit"}, {Column: "operation", Value: "create"}}
	postCreate := append(append([]ColumnPhysicalQueryPredicate(nil), commitCreate...), ColumnPhysicalQueryPredicate{Column: "collection", Value: "app.bsky.feed.post"})
	feedCreate := append(append([]ColumnPhysicalQueryPredicate(nil), commitCreate...), ColumnPhysicalQueryPredicate{Column: "collection", Kind: ColumnPhysicalQueryPredicateInList, Values: []string{"app.bsky.feed.post", "app.bsky.feed.repost", "app.bsky.feed.like"}})
	return []struct {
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
}

func assertQueryReadyAutoParityAllSix(t *testing.T, col *Collection, expectedCount int) []ColumnPhysicalQueryDiagnostics {
	t.Helper()
	scanned := scanColumnPhysicalJSONBenchParityEventsP0(t, col, expectedCount)
	cases := queryReadyAutoAllSixCases()
	diags := make([]ColumnPhysicalQueryDiagnostics, 0, len(cases))
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, err := col.RunColumnAnalyticalQuery(context.Background(), tc.req)
			if err != nil {
				t.Fatalf("RunColumnAnalyticalQuery(%s): %v", tc.name, err)
			}
			if tc.req.Kind == ColumnPhysicalQueryGroupHourCount {
				type groupHourKey struct {
					key  string
					hour int
				}
				seen := make(map[groupHourKey]struct{}, len(res.Groups))
				for _, g := range res.Groups {
					k := groupHourKey{key: g.Key, hour: g.Hour}
					if _, dup := seen[k]; dup {
						t.Fatalf("duplicate group-hour entry %+v in %s", k, tc.name)
					}
					seen[k] = struct{}{}
				}
			} else {
				seen := make(map[string]struct{}, len(res.Groups))
				for _, g := range res.Groups {
					if _, dup := seen[g.Key]; dup {
						t.Fatalf("duplicate group key %q in %s", g.Key, tc.name)
					}
					seen[g.Key] = struct{}{}
				}
			}
			wantHash := columnPhysicalJSONBenchHashLinesP0(columnPhysicalJSONBenchReferenceLinesP0(tc.name, scanned))
			gotHash := columnPhysicalJSONBenchHashLinesP0(columnPhysicalJSONBenchPhysicalLinesP0(tc.name, res.Groups))
			if gotHash != wantHash {
				t.Fatalf("hash=%016x want=%016x groups=%+v", gotHash, wantHash, res.Groups)
			}
			diags = append(diags, res.Diagnostics)
		})
	}
	return diags
}

func TestPrepareQueryReadyColumnGenerationDefaultWorkersByBudget(t *testing.T) {
	wantParallel := min(runtime.GOMAXPROCS(0), 4)
	if wantParallel < 1 {
		wantParallel = 1
	}
	if got := defaultQueryReadyColumnPreparationWorkerCount(256 << 20); got != wantParallel {
		t.Fatalf("default workers at 256MiB=%d want %d", got, wantParallel)
	}
	if got := defaultQueryReadyColumnPreparationWorkerCount(1 << 30); got != wantParallel {
		t.Fatalf("default workers at 1GiB=%d want %d", got, wantParallel)
	}
	if got := defaultQueryReadyColumnPreparationWorkerCount((256 << 20) - 1); got != 1 {
		t.Fatalf("default workers below 256MiB=%d want 1", got)
	}
	if got := defaultQueryReadyColumnPreparationWorkerCount(64 << 20); got != 1 {
		t.Fatalf("default workers at 64MiB=%d want 1", got)
	}

	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		t.Skip("query-ready generation file open requires read-only mmap support")
	}
	batches := make([][]columnPhysicalJSONBenchParityEventP0, 4)
	for b := range batches {
		batch := make([]columnPhysicalJSONBenchParityEventP0, 64)
		for i := range batch {
			idx := b*64 + i
			batch[i] = columnPhysicalJSONBenchParityEventP0{
				ID:         fmt.Sprintf("dw%05d", idx),
				TimeUS:     1_700_000_000_000_000 + int64(idx*1000),
				Kind:       "commit",
				Operation:  "create",
				Collection: fmt.Sprintf("app.bsky.feed.%d", idx%3),
				Did:        fmt.Sprintf("did:plc:%02d", idx%8),
			}
		}
		batches[b] = batch
	}
	_, col, closeFn, _ := openColumnPhysicalJSONBenchTypedColumnPartBatches1947(t, batches)
	defer closeFn()

	preparedDefault, err := col.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{})
	if err != nil {
		t.Fatalf("PrepareQueryReadyColumnGeneration(default): %v", err)
	}
	if got := preparedDefault.Stats().WorkerLimit; got != wantParallel {
		_ = preparedDefault.Close()
		t.Fatalf("default options WorkerLimit=%d want %d", got, wantParallel)
	}
	if err := preparedDefault.Close(); err != nil {
		t.Fatalf("close default prepared: %v", err)
	}

	preparedTight, err := col.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{
		MaxInFlightBytes: 64 << 20,
	})
	if err != nil {
		t.Fatalf("PrepareQueryReadyColumnGeneration(tight): %v", err)
	}
	if got := preparedTight.Stats().WorkerLimit; got != 1 {
		_ = preparedTight.Close()
		t.Fatalf("tight budget WorkerLimit=%d want 1", got)
	}
	if err := preparedTight.Close(); err != nil {
		t.Fatalf("close tight prepared: %v", err)
	}
}

func TestRunColumnAnalyticalQueryInsertOnlyAllSixShapes(t *testing.T) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		t.Skip("query-ready generation file open requires read-only mmap support")
	}
	events := columnPhysicalJSONBenchParityEventsP0()
	_, col, closeFn, _ := openColumnPhysicalJSONBenchTypedColumnPartFixture1947(t, events)
	defer closeFn()

	diags := assertQueryReadyAutoParityAllSix(t, col, len(events))
	for i, d := range diags {
		if d.StorageSource != ColumnPhysicalQueryStorageSourceQueryReadyBaseDelta || d.QueryReadyEncodedExecutions != 1 || d.DocumentMaterializations != 0 {
			t.Fatalf("case[%d] diag=%+v want encoded query-ready execution", i, d)
		}
	}
	files, _, err := col.EnsureQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{})
	if err != nil {
		t.Fatalf("EnsureQueryReadyColumnGeneration(cached): %v", err)
	}
	if len(files.Deltas) != 0 {
		t.Fatalf("insert-only cached deltas=%d want 0", len(files.Deltas))
	}
}

func TestRunColumnAnalyticalQueryPostBaseIncrementalInsert(t *testing.T) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		t.Skip("query-ready generation file open requires read-only mmap support")
	}
	events := columnPhysicalJSONBenchParityEventsP0()
	mid := len(events) / 2
	_, col, closeFn, _ := openColumnPhysicalJSONBenchTypedColumnPartBatches1947(t, [][]columnPhysicalJSONBenchParityEventP0{events[:mid]})
	defer closeFn()

	// Warm initial base.
	baseFiles, _, err := col.EnsureQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{})
	if err != nil {
		t.Fatalf("EnsureQueryReadyColumnGeneration(base): %v", err)
	}
	if len(baseFiles.Deltas) != 0 {
		t.Fatalf("initial base deltas=%d want 0", len(baseFiles.Deltas))
	}

	// Append post-base batch via InsertBatch.
	tail := events[mid:]
	ids := make([][]byte, len(tail))
	docs := make([][]byte, len(tail))
	for i, ev := range tail {
		ids[i] = []byte(ev.ID)
		docs[i] = typedColumnEventDocument1953(ev)
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("post-base InsertBatch: %v", err)
	}

	deltaFiles, _, err := col.EnsureQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{})
	if err != nil {
		t.Fatalf("EnsureQueryReadyColumnGeneration(post-base): %v", err)
	}
	if deltaFiles.Base.Generation != baseFiles.Base.Generation || len(deltaFiles.Deltas) != 1 {
		t.Fatalf("expected incremental delta over cached base: baseGen=%d want %d deltas=%d want 1", deltaFiles.Base.Generation, baseFiles.Base.Generation, len(deltaFiles.Deltas))
	}

	diags := assertQueryReadyAutoParityAllSix(t, col, len(events))
	for i, d := range diags {
		if d.StorageSource != ColumnPhysicalQueryStorageSourceQueryReadyBaseDelta || d.QueryReadyDeltaParts == 0 {
			t.Fatalf("case[%d] diag=%+v want query-ready base+delta execution", i, d)
		}
	}

	// Exceed MaxVisibleGenerations (default 4 => max 3 deltas) to verify automatic full QRBG rebuild.
	total := len(events)
	for extra := 0; extra < 4; extra++ {
		ev := columnPhysicalJSONBenchParityEventP0{
			ID:         fmt.Sprintf("extra-%02d", extra),
			TimeUS:     1_700_000_000_000_000 + int64(extra+1)*3_600_000_000,
			Kind:       "commit",
			Operation:  "create",
			Collection: "app.bsky.feed.post",
			Did:        fmt.Sprintf("did:extra:%02d", extra),
		}
		if _, err := col.InsertBatch([][]byte{[]byte(ev.ID)}, [][]byte{typedColumnEventDocument1953(ev)}); err != nil {
			t.Fatalf("extra InsertBatch[%d]: %v", extra, err)
		}
		total++
		if _, _, err := col.EnsureQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{}); err != nil {
			t.Fatalf("EnsureQueryReadyColumnGeneration(extra=%d): %v", extra, err)
		}
	}
	assertQueryReadyAutoParityAllSix(t, col, total)
}

func TestRunColumnAnalyticalQueryUpdateAndDeleteWithReopen(t *testing.T) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		t.Skip("query-ready generation file open requires read-only mmap support")
	}
	events := columnPhysicalJSONBenchParityEventsP0()
	mid := len(events) / 2
	dir, _, col, closeFn := openTypedColumnLatestVisibleFixture1953(t, nil, [][]columnPhysicalJSONBenchParityEventP0{
		events[:mid],
		events[mid:],
	})
	closed := false
	defer func() {
		if !closed {
			closeFn()
		}
	}()

	// Warm insert-only base first.
	if _, _, err := col.EnsureQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{}); err != nil {
		t.Fatalf("EnsureQueryReadyColumnGeneration(initial): %v", err)
	}

	// Perform Update + Delete mutations.
	updated := events[0]
	updated.TimeUS += 7_200_000_000
	updated.Collection = "app.bsky.feed.repost"
	updated.Did = "did:updated:0"
	updateTypedColumnEvent1953(t, col, updated)
	deleteTypedColumnEvent1953(t, col, events[1].ID)
	deleteTypedColumnEvent1953(t, col, events[mid].ID)

	expectedLive := len(events) - 2
	diags := assertQueryReadyAutoParityAllSix(t, col, expectedLive)
	for i, d := range diags {
		if d.StorageSource != ColumnPhysicalQueryStorageSourceQueryReadyBaseDelta || d.QueryReadyEncodedExecutions != 1 {
			t.Fatalf("post-mutation case[%d] diag=%+v want encoded query-ready base+delta execution", i, d)
		}
	}

	// Verify AggregateMetadataName does not fail or return stale insert-only results after mutation.
	reqWithMeta := ColumnPhysicalQueryRequest{
		Kind:                  ColumnPhysicalQueryGroupCount,
		GroupColumn:           "collection",
		AggregateMetadataName: "stale_rollup",
	}
	resWithMeta, err := col.RunColumnAnalyticalQuery(context.Background(), reqWithMeta)
	if err != nil {
		t.Fatalf("RunColumnAnalyticalQuery(with AggregateMetadataName after mutation): %v", err)
	}
	scanned := scanColumnPhysicalJSONBenchParityEventsP0(t, col, expectedLive)
	wantHash := columnPhysicalJSONBenchHashLinesP0(columnPhysicalJSONBenchReferenceLinesP0("q1", scanned))
	gotHash := columnPhysicalJSONBenchHashLinesP0(columnPhysicalJSONBenchPhysicalLinesP0("q1", resWithMeta.Groups))
	if gotHash != wantHash {
		t.Fatalf("with AggregateMetadataName hash=%016x want=%016x", gotHash, wantHash)
	}

	// Close and reopen DB to verify post-reopen mutable query readiness durability!
	closeFn()
	closed = true
	if queryReadyAutoHasEntryForTest(col) {
		t.Fatal("auto query-ready cache entry leaked after CollectionManager.Close()")
	}

	reopenedDB, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("reopen DB: %v", err)
	}
	defer func() { _ = reopenedDB.Close() }()
	reopenedMgr := NewCollectionManager(reopenedDB)
	defer func() { _ = reopenedMgr.Close() }()
	reopenedCol, err := reopenedMgr.OpenCollection("events")
	if err != nil {
		t.Fatalf("reopen collection: %v", err)
	}

	reopenDiags := assertQueryReadyAutoParityAllSix(t, reopenedCol, expectedLive)
	for i, d := range reopenDiags {
		if d.StorageSource != ColumnPhysicalQueryStorageSourceQueryReadyBaseDelta || d.QueryReadyEncodedExecutions != 1 {
			t.Fatalf("reopened post-mutation case[%d] diag=%+v want encoded query-ready base+delta execution", i, d)
		}
	}
}

func TestRunColumnAnalyticalQueryFullPayloadFallback(t *testing.T) {
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open DB: %v", err)
	}
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()
	// Plain row-backed collection with no typed-column parts exercises parallel row fallback.
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "rows_only"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rows_only")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	events := columnPhysicalJSONBenchParityEventsP0()
	ids := make([][]byte, len(events))
	docs := make([][]byte, len(events))
	for i, ev := range events {
		ids[i] = []byte(ev.ID)
		docs[i] = typedColumnEventDocument1953(ev)
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	updated := events[0]
	updated.TimeUS += 3_600_000_000
	updated.Collection = "app.bsky.feed.like"
	updateTypedColumnEvent1953(t, col, updated)
	if err := col.Delete([]byte(events[1].ID)); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	assertQueryReadyAutoParityAllSix(t, col, len(events)-1)
}

func BenchmarkPrepareQueryReadyColumnGenerationParallel(b *testing.B) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		b.Skip("query-ready generation file open requires read-only mmap support")
	}
	batches := make([][]columnPhysicalJSONBenchParityEventP0, 8)
	for batchIdx := range batches {
		batch := make([]columnPhysicalJSONBenchParityEventP0, 512)
		for i := range batch {
			idx := batchIdx*512 + i
			batch[i] = columnPhysicalJSONBenchParityEventP0{
				ID:         fmt.Sprintf("bench%06d", idx),
				TimeUS:     1_700_000_000_000_000 + int64(idx*1000),
				Kind:       "commit",
				Operation:  "create",
				Collection: fmt.Sprintf("app.bsky.feed.%d", idx%5),
				Did:        fmt.Sprintf("did:plc:%04d", idx%64),
			}
		}
		batches[batchIdx] = batch
	}
	_, col, closeFn, _ := openColumnPhysicalJSONBenchTypedColumnPartBatches1947(b, batches)
	defer closeFn()

	for _, workers := range []int{1, 4} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				prepared, err := col.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{
					MaxWorkers:       workers,
					MaxInFlightBytes: 1 << 30,
				})
				if err != nil {
					b.Fatal(err)
				}
				if err := prepared.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestRunColumnAnalyticalQueryRowFallbackGroupCountDistinctContract(t *testing.T) {
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open DB: %v", err)
	}
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "rows_gcd"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rows_gcd")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	docs := [][]byte{
		[]byte(`{"collection":"post","did":"d1"}`),
		[]byte(`{"collection":"post","did":"d1"}`),
		[]byte(`{"collection":"post","did":"d2"}`),
		[]byte(`{"collection":"like","did":"d3"}`),
	}
	ids := [][]byte{[]byte("1"), []byte("2"), []byte("3"), []byte("4")}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	res, err := col.RunColumnAnalyticalQuery(context.Background(), ColumnPhysicalQueryRequest{
		Kind:           ColumnPhysicalQueryGroupCountDistinct,
		GroupColumn:    "collection",
		DistinctColumn: "did",
	})
	if err != nil {
		t.Fatalf("RunColumnAnalyticalQuery(GroupCountDistinct): %v", err)
	}
	if len(res.Groups) != 2 {
		t.Fatalf("groups=%+v want 2", res.Groups)
	}
	if res.Groups[0].Key != "like" || res.Groups[0].Count != 1 || res.Groups[0].DistinctCount != 0 {
		t.Fatalf("group[0]=%+v want Key=like Count=1 DistinctCount=0", res.Groups[0])
	}
	if res.Groups[1].Key != "post" || res.Groups[1].Count != 2 || res.Groups[1].DistinctCount != 0 {
		t.Fatalf("group[1]=%+v want Key=post Count=2 DistinctCount=0", res.Groups[1])
	}
	if _, err := col.RunColumnAnalyticalQuery(context.Background(), ColumnPhysicalQueryRequest{
		Kind:        ColumnPhysicalQueryGroupCount,
		GroupColumn: "collection",
		Predicates:  []ColumnPhysicalQueryPredicate{{Column: "", Value: "x"}},
	}); err == nil {
		t.Fatal("expected error for empty predicate Column")
	}
}

func TestRunColumnAnalyticalQueryConcurrentWithGenerationReplacement(t *testing.T) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		t.Skip("query-ready generation file open requires read-only mmap support")
	}
	events := columnPhysicalJSONBenchParityEventsP0()
	_, col, closeFn, _ := openColumnPhysicalJSONBenchTypedColumnPartBatches1947(t, [][]columnPhysicalJSONBenchParityEventP0{events})
	defer closeFn()

	req := ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupCount, GroupColumn: "collection"}
	if _, err := col.RunColumnAnalyticalQuery(context.Background(), req); err != nil {
		t.Fatalf("initial query: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	stop := make(chan struct{})
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					if _, err := col.RunColumnAnalyticalQuery(context.Background(), req); err != nil {
						select {
						case errCh <- err:
						default:
						}
						return
					}
				}
			}
		}()
	}

	for i := 0; i < 6; i++ {
		ev := columnPhysicalJSONBenchParityEventP0{
			ID:         fmt.Sprintf("conc-%02d", i),
			TimeUS:     1_700_000_000_000_000 + int64(i+1)*1_000_000,
			Kind:       "commit",
			Operation:  "create",
			Collection: "app.bsky.feed.post",
			Did:        fmt.Sprintf("did:conc:%02d", i),
		}
		if _, err := col.InsertBatch([][]byte{[]byte(ev.ID)}, [][]byte{typedColumnEventDocument1953(ev)}); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("InsertBatch[%d]: %v", i, err)
		}
	}
	close(stop)
	wg.Wait()
	select {
	case err := <-errCh:
		t.Fatalf("concurrent RunColumnAnalyticalQuery failed during generation replacement: %v", err)
	default:
	}
}

func encodeQueryReadyAutoEventForFormat(t *testing.T, format DocumentFormat, ev columnPhysicalJSONBenchParityEventP0) []byte {
	t.Helper()
	switch format {
	case DocumentFormatTemplateV1:
		enc, err := EncodeTemplateV1DocumentJSON(typedColumnEventDocument1953(ev))
		if err != nil {
			t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
		}
		return enc
	case DocumentFormatBSON:
	default:
		return typedColumnEventDocument1953(ev)
	}
	raw, err := bson.Marshal(bson.D{
		{Key: "time_us", Value: ev.TimeUS},
		{Key: "kind", Value: ev.Kind},
		{Key: "operation", Value: ev.Operation},
		{Key: "collection", Value: ev.Collection},
		{Key: "did", Value: ev.Did},
	})
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	return raw
}

func assertQueryReadyAutoParityVsRowScan(t *testing.T, col *Collection) {
	t.Helper()
	for _, tc := range queryReadyAutoAllSixCases() {
		t.Run(tc.name, func(t *testing.T) {
			got, err := col.RunColumnAnalyticalQuery(context.Background(), tc.req)
			if err != nil {
				t.Fatalf("RunColumnAnalyticalQuery(%s): %v", tc.name, err)
			}
			want, err := col.runColumnAnalyticalQueryRowFallback(context.Background(), tc.req)
			if err != nil {
				t.Fatalf("runColumnAnalyticalQueryRowFallback(%s): %v", tc.name, err)
			}
			if !reflect.DeepEqual(got.Groups, want.Groups) {
				t.Fatalf("%s groups mismatch:\n got=%+v\nwant=%+v", tc.name, got.Groups, want.Groups)
			}
		})
	}
}

func TestRunColumnAnalyticalQueryPrimaryLayoutRowFormatsMatrix(t *testing.T) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		t.Skip("query-ready generation file open requires read-only mmap support")
	}
	events := columnPhysicalJSONBenchParityEventsP0()
	mid := len(events) / 2
	cols := []ColumnStoreColumn{
		{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
		{Name: "operation", Path: "operation", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
		{Name: "collection", Path: "collection", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
		{Name: "did", Path: "did", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
	}

	for _, tc := range []struct {
		name   string
		format DocumentFormat
	}{
		{name: "json", format: DocumentFormatJSON},
		{name: "template-v1", format: DocumentFormatTemplateV1},
		{name: "bson", format: DocumentFormatBSON},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
				t.Fatalf("SaveFormatConfig: %v", err)
			}
			d, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
			if err != nil {
				t.Fatalf("Open DB: %v", err)
			}
			mgr := NewCollectionManager(d)
			initialClosed := false
			t.Cleanup(func() {
				if !initialClosed {
					_ = mgr.Close()
					_ = d.Close()
				}
			})
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "events",
				Options: CollectionOptions{
					DocumentFormat: tc.format,
					PrimaryLayout:  PrimaryLayoutRow,
					ColumnSidecars: &ProjectedColumnSidecarsConfig{
						Columns:        cols,
						ProfileSupport: ColumnStoreProfileDurableOnly,
					},
				},
			}); err != nil {
				_ = mgr.Close()
				_ = d.Close()
				t.Fatalf("CreateCollection(%s): %v", tc.name, err)
			}
			col, err := mgr.OpenCollection("events")
			if err != nil {
				_ = mgr.Close()
				_ = d.Close()
				t.Fatalf("OpenCollection(%s): %v", tc.name, err)
			}

			insertSlice := func(batch []columnPhysicalJSONBenchParityEventP0) {
				ids := make([][]byte, len(batch))
				docs := make([][]byte, len(batch))
				for i, ev := range batch {
					ids[i] = []byte(ev.ID)
					docs[i] = encodeQueryReadyAutoEventForFormat(t, tc.format, ev)
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					t.Fatalf("InsertBatch(%s): %v", tc.name, err)
				}
			}

			// 1. InsertBatch -> RunColumnAnalyticalQuery
			insertSlice(events[:mid])
			insertSlice(events[mid:])
			t.Run("insert_only", func(t *testing.T) {
				assertQueryReadyAutoParityVsRowScan(t, col)
			})

			// 2. Update + Delete -> post-mutation InsertBatch -> RunColumnAnalyticalQuery
			updated := events[0]
			updated.TimeUS += 7_200_000_000
			updated.Collection = "app.bsky.feed.repost"
			updated.Did = "did:updated:matrix"
			updatedDoc := encodeQueryReadyAutoEventForFormat(t, tc.format, updated)
			matched, modified, err := col.Update([]byte(updated.ID), func([]byte) ([]byte, bool, error) {
				return updatedDoc, true, nil
			})
			if err != nil || !matched || !modified {
				t.Fatalf("Update(%s) matched=%t modified=%t err=%v", tc.name, matched, modified, err)
			}
			if err := col.Delete([]byte(events[1].ID)); err != nil {
				t.Fatalf("Delete(%s) err=%v", tc.name, err)
			}
			postMut := []columnPhysicalJSONBenchParityEventP0{{
				ID:         "post-mut-01",
				TimeUS:     1_700_003_600_000_000,
				Kind:       "commit",
				Operation:  "create",
				Collection: "app.bsky.feed.post",
				Did:        "did:postmut:01",
			}}
			insertSlice(postMut)
			t.Run("post_mutation_insert", func(t *testing.T) {
				assertQueryReadyAutoParityVsRowScan(t, col)
			})

			// 3. Close & reopen DB -> RunColumnAnalyticalQuery
			initialClosed = true
			if err := mgr.Close(); err != nil {
				t.Fatalf("mgr.Close(%s): %v", tc.name, err)
			}
			if err := d.Close(); err != nil {
				t.Fatalf("d.Close(%s): %v", tc.name, err)
			}
			reopenedDB, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
			if err != nil {
				t.Fatalf("reopen DB(%s): %v", tc.name, err)
			}
			defer func() { _ = reopenedDB.Close() }()
			reopenedMgr := NewCollectionManager(reopenedDB)
			defer func() { _ = reopenedMgr.Close() }()
			reopenedCol, err := reopenedMgr.OpenCollection("events")
			if err != nil {
				t.Fatalf("reopen collection(%s): %v", tc.name, err)
			}
			t.Run("reopened", func(t *testing.T) {
				assertQueryReadyAutoParityVsRowScan(t, reopenedCol)
			})
		})
	}
}

func TestRunColumnAnalyticalQueryRowFallbackInt64SpanOverflow(t *testing.T) {
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open DB: %v", err)
	}
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "rows_span_ovf"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rows_span_ovf")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	docs := [][]byte{
		[]byte(fmt.Sprintf(`{"g":"a","v":%d}`, -1)),
		[]byte(fmt.Sprintf(`{"g":"a","v":%d}`, math.MaxInt64)),
	}
	if _, err := col.InsertBatch([][]byte{[]byte("1"), []byte("2")}, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, err := col.RunColumnAnalyticalQuery(context.Background(), ColumnPhysicalQueryRequest{
		Kind:        ColumnPhysicalQueryGroupInt64Span,
		GroupColumn: "g",
		ValueColumn: "v",
	}); err == nil {
		t.Fatal("expected int64 span overflow error for [-1, math.MaxInt64]")
	}
}

func TestRunColumnAnalyticalQueryRowFallbackEdgeCases(t *testing.T) {
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open DB: %v", err)
	}
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "rows_edges"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rows_edges")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	docs := [][]byte{
		[]byte(`{"g":"a","v":10}`),
		[]byte(`{"g":null,"v":20}`),
		[]byte(`{"v":30}`),
		[]byte(`{"g":"huge","v":1e30}`),
	}
	ids := [][]byte{[]byte("1"), []byte("2"), []byte("3"), []byte("4")}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	// 1. Nullable/missing string group maps to "" when SkipEmptyGroupKey=false and is skipped when true.
	resWithEmpty, err := col.RunColumnAnalyticalQuery(context.Background(), ColumnPhysicalQueryRequest{
		Kind:        ColumnPhysicalQueryGroupCount,
		GroupColumn: "g",
	})
	if err != nil {
		t.Fatalf("GroupCount(include empty): %v", err)
	}
	wantWithEmpty := []ColumnPhysicalQueryGroup{
		{Key: "", Count: 2},
		{Key: "a", Count: 1},
		{Key: "huge", Count: 1},
	}
	if !reflect.DeepEqual(resWithEmpty.Groups, wantWithEmpty) {
		t.Fatalf("GroupCount(include empty)=%+v want %+v", resWithEmpty.Groups, wantWithEmpty)
	}
	// 2. SkipEmptyGroupKey skips null/missing string groups and out-of-range float 1e30 is skipped cleanly.
	resMin, err := col.RunColumnAnalyticalQuery(context.Background(), ColumnPhysicalQueryRequest{
		Kind:              ColumnPhysicalQueryGroupMinInt64,
		GroupColumn:       "g",
		ValueColumn:       "v",
		TopK:              10,
		TopKOrder:         ColumnPhysicalQueryTopKInt64Asc,
		SkipEmptyGroupKey: true,
	})
	if err != nil {
		t.Fatalf("GroupMinInt64: %v", err)
	}
	wantMin := []ColumnPhysicalQueryGroup{{Key: "a", Int64: 10}}
	if !reflect.DeepEqual(resMin.Groups, wantMin) {
		t.Fatalf("GroupMinInt64=%+v want %+v (1e30 should be skipped)", resMin.Groups, wantMin)
	}

	// 3. Unknown predicate kind is rejected cleanly.
	if _, err := col.RunColumnAnalyticalQuery(context.Background(), ColumnPhysicalQueryRequest{
		Kind:        ColumnPhysicalQueryGroupCount,
		GroupColumn: "g",
		Predicates:  []ColumnPhysicalQueryPredicate{{Column: "g", Kind: ColumnPhysicalQueryPredicateKind("prefix"), Value: "a"}},
	}); err == nil {
		t.Fatal("expected error for unsupported predicate kind")
	}
}

func TestRunColumnAnalyticalQueryFlushesBufferedIndexedWrites(t *testing.T) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		t.Skip("query-ready generation file open requires read-only mmap support")
	}
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("Open DB: %v", err)
	}
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "buffered_events",
		Options: CollectionOptions{
			BufferedIndexedWrites: true,
			PrimaryLayout:         PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: []ColumnStoreColumn{
					{Name: "collection", Path: "collection", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
				},
				ProfileSupport: ColumnStoreProfileDurableOnly,
			},
		},
		Indexes: []IndexDefinition{{Name: "col_idx", Field: "collection", ValueType: IndexValueString}},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("buffered_events")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	req := ColumnPhysicalQueryRequest{Kind: ColumnPhysicalQueryGroupCount, GroupColumn: "collection"}
	if _, err := col.InsertBatch([][]byte{[]byte("id-a")}, [][]byte{[]byte(`{"collection":"a"}`)}); err != nil {
		t.Fatalf("InsertBatch(a): %v", err)
	}
	resA, err := col.RunColumnAnalyticalQuery(context.Background(), req)
	if err != nil {
		t.Fatalf("RunColumnAnalyticalQuery(a): %v", err)
	}
	wantA := []ColumnPhysicalQueryGroup{{Key: "a", Count: 1}}
	if !reflect.DeepEqual(resA.Groups, wantA) {
		t.Fatalf("after insert a: groups=%+v want %+v", resA.Groups, wantA)
	}

	if _, err := col.InsertBatch([][]byte{[]byte("id-b")}, [][]byte{[]byte(`{"collection":"b"}`)}); err != nil {
		t.Fatalf("InsertBatch(b): %v", err)
	}
	resAB, err := col.RunColumnAnalyticalQuery(context.Background(), req)
	if err != nil {
		t.Fatalf("RunColumnAnalyticalQuery(a+b): %v", err)
	}
	wantAB := []ColumnPhysicalQueryGroup{{Key: "a", Count: 1}, {Key: "b", Count: 1}}
	if !reflect.DeepEqual(resAB.Groups, wantAB) {
		t.Fatalf("after insert b: groups=%+v want %+v", resAB.Groups, wantAB)
	}
}
