package collections

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

func openIndexBloatTestDB(tb testing.TB, profile treedb.Profile, dir string) (*backenddb.DB, func() error) {
	tb.Helper()
	opts := treedb.OptionsFor(profile, dir)
	// Explicitly allocate 4 MiB index chunks so this chunk-slack bloat fixture
	// creates >2x index.db bloat over the compacted fresh baseline.
	opts.ChunkSize = 4 << 20
	opts.IndexOuterLeavesInValueLog = true
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog(%s): %v", profile, err)
	}
	return d, cleanup
}

func indexDBFileSize(tb testing.TB, dir string) int64 {
	tb.Helper()
	info, err := os.Stat(filepath.Join(dir, "index.db"))
	if err != nil {
		tb.Fatalf("stat index.db in %s: %v", dir, err)
	}
	return info.Size()
}

func populateMultiCollectionChunkSlackFixture(tb testing.TB, d *backenddb.DB, numCollections, docsPerCollection int) *CollectionManager {
	tb.Helper()
	mgr := NewCollectionManager(d)
	for c := 0; c < numCollections; c++ {
		name := fmt.Sprintf("col_%02d", c)
		meta := &CollectionMeta{
			Name: name,
			Indexes: []IndexDefinition{{
				Name:      "by_bucket",
				Field:     "bucket",
				ValueType: IndexValueString,
			}},
		}
		if _, err := mgr.CreateCollection(meta); err != nil {
			tb.Fatalf("CreateCollection(%s): %v", name, err)
		}
		col, err := mgr.OpenCollection(name)
		if err != nil {
			tb.Fatalf("OpenCollection(%s): %v", name, err)
		}
		ids := make([][]byte, docsPerCollection)
		docs := make([][]byte, docsPerCollection)
		for i := 0; i < docsPerCollection; i++ {
			ids[i] = []byte(fmt.Sprintf("doc-%06d", i))
			docs[i] = []byte(fmt.Sprintf(`{"bucket":"b0-%03d","seq":0,"body":"steady state document %d payload"}`, i%64, i))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("InsertBatch(%s): %v", name, err)
		}
	}
	if err := d.Checkpoint(); err != nil {
		tb.Fatalf("Checkpoint: %v", err)
	}
	return mgr
}

func runMultiCollectionChurnRounds(tb testing.TB, d *backenddb.DB, mgr *CollectionManager, numCollections, docsPerCollection, churnRounds int) {
	tb.Helper()
	for round := 1; round <= churnRounds; round++ {
		for c := 0; c < numCollections; c++ {
			col, err := mgr.OpenCollection(fmt.Sprintf("col_%02d", c))
			if err != nil {
				tb.Fatalf("OpenCollection: %v", err)
			}
			tmpIDs := make([][]byte, docsPerCollection)
			tmpDocs := make([][]byte, docsPerCollection)
			for i := 0; i < docsPerCollection; i++ {
				tmpIDs[i] = []byte(fmt.Sprintf("tmp-%02d-%06d", round, i))
				tmpDocs[i] = []byte(fmt.Sprintf(`{"bucket":"tmp-%02d-%03d","seq":%d,"body":"ephemeral churn round %d item %d"}`, round, i%64, round, round, i))
			}
			if _, err := col.InsertBatch(tmpIDs, tmpDocs); err != nil {
				tb.Fatalf("InsertBatch tmp round %d col %d: %v", round, c, err)
			}
			if err := d.Checkpoint(); err != nil {
				tb.Fatalf("Checkpoint mid round %d: %v", round, err)
			}
			if _, err := col.DeleteBatch(tmpIDs); err != nil {
				tb.Fatalf("DeleteBatch tmp round %d col %d: %v", round, c, err)
			}
		}
		if err := d.Checkpoint(); err != nil {
			tb.Fatalf("Checkpoint end round %d: %v", round, err)
		}
	}
	for c := 0; c < numCollections; c++ {
		col, err := mgr.OpenCollection(fmt.Sprintf("col_%02d", c))
		if err != nil {
			tb.Fatalf("OpenCollection final: %v", err)
		}
		updateItems := make([]UpdateBatchItem, docsPerCollection)
		for i := 0; i < docsPerCollection; i++ {
			idx := i
			updateItems[i] = UpdateBatchItem{
				DocumentID: []byte(fmt.Sprintf("doc-%06d", i)),
				Update: func([]byte) ([]byte, bool, error) {
					return []byte(fmt.Sprintf(`{"bucket":"bf-%03d","seq":%d,"body":"steady state updated final round %d item %d"}`, idx%64, churnRounds, churnRounds, idx)), true, nil
				},
			}
		}
		if _, err := col.UpdateBatch(updateItems); err != nil {
			tb.Fatalf("UpdateBatch final col %d: %v", c, err)
		}
	}
	if err := d.Checkpoint(); err != nil {
		tb.Fatalf("Checkpoint final: %v", err)
	}
}

func verifyMultiCollectionSteadyState(tb testing.TB, mgr *CollectionManager, numCollections, docsPerCollection, wantSeq int) {
	tb.Helper()
	for c := 0; c < numCollections; c++ {
		name := fmt.Sprintf("col_%02d", c)
		col, err := mgr.OpenCollection(name)
		if err != nil {
			tb.Fatalf("OpenCollection(%s): %v", name, err)
		}
		for i := 0; i < docsPerCollection; i++ {
			id := []byte(fmt.Sprintf("doc-%06d", i))
			raw, err := col.Get(id)
			if err != nil {
				tb.Fatalf("Get(%s, %s): %v", name, id, err)
			}
			var doc struct {
				Bucket string `json:"bucket"`
				Seq    int    `json:"seq"`
			}
			if err := json.Unmarshal(raw, &doc); err != nil {
				tb.Fatalf("Unmarshal(%s, %s): %v", name, id, err)
			}
			if doc.Seq != wantSeq {
				tb.Fatalf("%s/%s seq=%d want %d", name, id, doc.Seq, wantSeq)
			}
		}
	}
}

func TestCompactStorageFullReclaimsIndexDBBloatDualProfile(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}

	profiles := []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "no_wal_fast", profile: treedb.ProfileNoWALFast},
		{name: "command_wal_durable", profile: treedb.ProfileCommandWALDurable},
	}

	const (
		numCollections    = 3
		docsPerCollection = 300
		churnRounds       = 6
	)

	for _, tc := range profiles {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			// Measure compacted fresh-load baseline index.db size.
			freshDir := t.TempDir()
			freshDB, closeFresh := openIndexBloatTestDB(t, tc.profile, freshDir)
			populateMultiCollectionChunkSlackFixture(t, freshDB, numCollections, docsPerCollection)
			if _, err := freshDB.VacuumIndexOnlineWithStats(context.Background()); err != nil {
				_ = closeFresh()
				t.Fatalf("fresh VacuumIndexOnlineWithStats: %v", err)
			}
			freshBaselineBytes := indexDBFileSize(t, freshDir)
			if err := closeFresh(); err != nil {
				t.Fatalf("close fresh: %v", err)
			}

			// Create churned DB under IndexOuterLeavesInValueLog=true + BackgroundIndexVacuumInterval=-1.
			dir := t.TempDir()
			d, closeDB := openIndexBloatTestDB(t, tc.profile, dir)
			mgr := populateMultiCollectionChunkSlackFixture(t, d, numCollections, docsPerCollection)
			runMultiCollectionChurnRounds(t, d, mgr, numCollections, docsPerCollection, churnRounds)

			bloatedBytes := indexDBFileSize(t, dir)
			if bloatedBytes <= freshBaselineBytes*2 {
				_ = closeDB()
				t.Fatalf("fixture did not bloat index.db past 2x fresh baseline: bloated=%d freshBaseline=%d",
					bloatedBytes, freshBaselineBytes)
			}

			planBefore, err := mgr.CompactStoragePlan(context.Background(), CompactStorageOptions{})
			if err != nil {
				_ = closeDB()
				t.Fatalf("CompactStoragePlan before: %v", err)
			}
			if !planBefore.HasDebt() || !planBefore.Storage.RemainingDebt.IndexVacuumRequired {
				_ = closeDB()
				t.Fatalf("CompactStoragePlan before did not detect index debt: hasDebt=%v debt=%+v",
					planBefore.HasDebt(), planBefore.Storage.RemainingDebt)
			}

			stats, err := mgr.CompactStorage(context.Background(), CompactStorageOptions{})
			if err != nil {
				_ = closeDB()
				t.Fatalf("CompactStorage: %v", err)
			}
			afterBytes := indexDBFileSize(t, dir)
			planAfter, err := mgr.CompactStoragePlan(context.Background(), CompactStorageOptions{})
			if err != nil {
				_ = closeDB()
				t.Fatalf("CompactStoragePlan after: %v", err)
			}

			t.Logf("[%s] index.db: freshBaseline=%d bloated=%d after=%d planBeforeReason=%q planAfterDebt=%+v",
				tc.name, freshBaselineBytes, bloatedBytes, afterBytes,
				planBefore.Storage.RemainingDebt.IndexVacuumReason, planAfter.Storage.RemainingDebt)

			maxAllowed := (freshBaselineBytes * 14) / 10
			if afterBytes > maxAllowed {
				_ = closeDB()
				t.Fatalf("CompactStorage(Full) failed to shrink index.db within 1.4x fresh: bloated=%d after=%d maxAllowed=%d freshBaseline=%d",
					bloatedBytes, afterBytes, maxAllowed, freshBaselineBytes)
			}
			if stats.Storage.RemainingDebt.IndexVacuumRequired {
				_ = closeDB()
				t.Fatalf("CompactStorage(Full) did not clear IndexVacuumRequired: %+v", stats.Storage.RemainingDebt)
			}
			if planAfter.Storage.RemainingDebt.IndexVacuumRequired || planAfter.Storage.RemainingDebt.IndexVacuumReason != "none" {
				_ = closeDB()
				t.Fatalf("second CompactStoragePlan still requires index vacuum: %+v", planAfter.Storage.RemainingDebt)
			}
			rem := planAfter.Storage.RemainingDebt
			if rem.ValueLogRewriteSegments != 0 || rem.ValueLogGCSegments != 0 || rem.LeafGCGenerations != 0 || rem.ZeroByteValueLogFiles != 0 {
				_ = closeDB()
				t.Fatalf("second CompactStoragePlan retained unexpected non-pack debt: %+v", rem)
			}
			leafPackSupported := rootpublication.StableRelativeNamespaceSupported() && rootpublication.StableCrossParentMoveNoReplaceSupported()
			if leafPackSupported {
				// Online index vacuum runs after pre-vacuum leaf-pack and can
				// supersede a few outer-leaf metadata pages (~1-2 KiB) inside the
				// freshly-packed generation. With zero-valued options
				// (LeafPackMinExpectedReclaimBytes=0), that tiny residue remains
				// strictly bounded, and under production leaf-pack thresholds
				// CompactStoragePlan reports zero debt.
				const maxPostVacuumOuterLeafResidueBytes = int64(8 << 10)
				if rem.LeafPackBytes > maxPostVacuumOuterLeafResidueBytes {
					_ = closeDB()
					t.Fatalf("second CompactStoragePlan retained excessive leaf-pack residue: %d bytes > %d (debt=%+v leafPlan=%+v)",
						rem.LeafPackBytes, maxPostVacuumOuterLeafResidueBytes, rem, planAfter.Storage.LeafGenerationPlan)
				}
				prodPlanAfter, err := mgr.CompactStoragePlan(context.Background(), CompactStorageOptions{
					LeafPackMinExpectedReclaimBytes:    64 << 10,
					LeafPackMinExpectedReclaimRatioPPM: 250_000,
				})
				if err != nil {
					_ = closeDB()
					t.Fatalf("CompactStoragePlan(production leaf-pack thresholds) after: %v", err)
				}
				if prodPlanAfter.HasDebt() {
					_ = closeDB()
					t.Fatalf("production-threshold CompactStoragePlan still has debt: debt=%+v leafPlan=%+v",
						prodPlanAfter.Storage.RemainingDebt, prodPlanAfter.Storage.LeafGenerationPlan)
				}
			}

			verifyMultiCollectionSteadyState(t, mgr, numCollections, docsPerCollection, churnRounds)
			if err := closeDB(); err != nil {
				t.Fatalf("closeDB: %v", err)
			}

			// Verify full durability across reopen.
			reopened, closeReopened := openIndexBloatTestDB(t, tc.profile, dir)
			defer func() { _ = closeReopened() }()
			verifyMultiCollectionSteadyState(t, NewCollectionManager(reopened), numCollections, docsPerCollection, churnRounds)
		})
	}
}

func TestCompactStorageFullClearsAllDebtDualProfile(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}

	profiles := []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "no_wal_fast", profile: treedb.ProfileNoWALFast},
		{name: "command_wal_durable", profile: treedb.ProfileCommandWALDurable},
	}

	for _, tc := range profiles {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			freshDir := t.TempDir()
			freshDB, closeFresh := openIndexBloatTestDB(t, tc.profile, freshDir)
			populateMultiCollectionChunkSlackFixture(t, freshDB, 3, 200)
			if _, err := freshDB.VacuumIndexOnlineWithStats(context.Background()); err != nil {
				_ = closeFresh()
				t.Fatalf("fresh VacuumIndexOnlineWithStats: %v", err)
			}
			freshBaselineBytes := indexDBFileSize(t, freshDir)
			if err := closeFresh(); err != nil {
				t.Fatalf("close fresh: %v", err)
			}

			dir := t.TempDir()
			d, closeDB := openIndexBloatTestDB(t, tc.profile, dir)
			defer func() { _ = closeDB() }()

			mgr := populateMultiCollectionChunkSlackFixture(t, d, 3, 200)
			bloatedBytes := indexDBFileSize(t, dir)
			if bloatedBytes <= freshBaselineBytes*2 {
				t.Fatalf("expected index.db > 2x fresh baseline: bloated=%d freshBaseline=%d", bloatedBytes, freshBaselineBytes)
			}

			planBefore, err := mgr.CompactStoragePlan(context.Background(), CompactStorageOptions{})
			if err != nil {
				t.Fatalf("CompactStoragePlan before: %v", err)
			}
			if !planBefore.HasDebt() || !planBefore.Storage.RemainingDebt.IndexVacuumRequired {
				t.Fatalf("CompactStoragePlan before missed debt: hasDebt=%v debt=%+v", planBefore.HasDebt(), planBefore.Storage.RemainingDebt)
			}

			if _, err := mgr.CompactStorage(context.Background(), CompactStorageOptions{}); err != nil {
				t.Fatalf("CompactStorage: %v", err)
			}
			afterBytes := indexDBFileSize(t, dir)
			maxAllowed := (freshBaselineBytes * 14) / 10
			if afterBytes > maxAllowed {
				t.Fatalf("CompactStorage(Full) failed to shrink index.db within 1.4x fresh: bloated=%d after=%d maxAllowed=%d freshBaseline=%d",
					bloatedBytes, afterBytes, maxAllowed, freshBaselineBytes)
			}

			planAfter, err := mgr.CompactStoragePlan(context.Background(), CompactStorageOptions{})
			if err != nil {
				t.Fatalf("CompactStoragePlan after: %v", err)
			}
			if planAfter.Storage.RemainingDebt.IndexVacuumRequired || planAfter.HasDebt() {
				t.Fatalf("second CompactStoragePlan still has debt: hasDebt=%v debt=%+v", planAfter.HasDebt(), planAfter.Storage.RemainingDebt)
			}
			verifyMultiCollectionSteadyState(t, mgr, 3, 200, 0)
		})
	}
}

func TestCompactStorageConcurrentReadersIndexVacuum(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}

	const (
		numCollections    = 3
		docsPerCollection = 250
		churnRounds       = 4
	)

	dir := t.TempDir()
	d, closeDB := openIndexBloatTestDB(t, treedb.ProfileNoWALFast, dir)
	defer func() { _ = closeDB() }()

	mgr := populateMultiCollectionChunkSlackFixture(t, d, numCollections, docsPerCollection)
	runMultiCollectionChurnRounds(t, d, mgr, numCollections, docsPerCollection, churnRounds)

	cols := make([]*Collection, numCollections)
	for c := 0; c < numCollections; c++ {
		col, err := mgr.OpenCollection(fmt.Sprintf("col_%02d", c))
		if err != nil {
			t.Fatalf("OpenCollection(%d): %v", c, err)
		}
		cols[c] = col
	}

	var stop atomic.Bool
	var readsCompleted atomic.Int64
	errCh := make(chan error, 8)
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; !stop.Load() || i < 40; i++ {
				c := (worker + i) % numCollections
				docIdx := (worker*53 + i) % docsPerCollection
				id := []byte(fmt.Sprintf("doc-%06d", docIdx))
				raw, err := cols[c].Get(id)
				if err != nil {
					errCh <- fmt.Errorf("worker %d col %d get %s: %w", worker, c, id, err)
					return
				}
				if len(raw) == 0 {
					errCh <- fmt.Errorf("worker %d col %d empty doc %s", worker, c, id)
					return
				}
				readsCompleted.Add(1)
			}
		}(g)
	}

	stats, err := mgr.CompactStorage(context.Background(), CompactStorageOptions{})
	stop.Store(true)
	wg.Wait()
	close(errCh)

	if err != nil {
		t.Fatalf("CompactStorage: %v", err)
	}
	for rerr := range errCh {
		if rerr != nil {
			t.Fatalf("concurrent reader error: %v", rerr)
		}
	}
	if readsCompleted.Load() == 0 {
		t.Fatal("expected concurrent readers to execute during CompactStorage")
	}
	if stats.Storage.RemainingDebt.IndexVacuumRequired {
		t.Fatalf("expected index vacuum debt cleared after concurrent CompactStorage: %+v", stats.Storage.RemainingDebt)
	}
	verifyMultiCollectionSteadyState(t, mgr, numCollections, docsPerCollection, churnRounds)
}

func BenchmarkCompactStoragePlan_Idle(b *testing.B) {
	if runtime.GOOS == "windows" {
		b.Skip("online vacuum unsupported on windows")
	}
	dir := b.TempDir()
	d, closeDB := openIndexBloatTestDB(b, treedb.ProfileNoWALFast, dir)
	defer func() { _ = closeDB() }()

	mgr := populateMultiCollectionChunkSlackFixture(b, d, 3, 250)
	if _, err := mgr.CompactStorage(context.Background(), CompactStorageOptions{}); err != nil {
		b.Fatalf("initial CompactStorage: %v", err)
	}
	plan, err := mgr.CompactStoragePlan(context.Background(), CompactStorageOptions{})
	if err != nil {
		b.Fatalf("warmup CompactStoragePlan: %v", err)
	}
	if plan.HasDebt() {
		b.Fatalf("expected idle DB to have zero debt before benchmark, got %+v", plan.Storage.RemainingDebt)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got, err := mgr.CompactStoragePlan(context.Background(), CompactStorageOptions{})
		if err != nil {
			b.Fatalf("CompactStoragePlan: %v", err)
		}
		if got.HasDebt() {
			b.Fatalf("unexpected debt during idle benchmark: %+v", got.Storage.RemainingDebt)
		}
	}
}

func BenchmarkCompactStorage_IndexVacuumReclaim(b *testing.B) {
	if runtime.GOOS == "windows" {
		b.Skip("online vacuum unsupported on windows")
	}
	b.ReportAllocs()
	var totalBeforeBytes, totalAfterBytes int64
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		dir := b.TempDir()
		d, closeDB := openIndexBloatTestDB(b, treedb.ProfileNoWALFast, dir)
		mgr := populateMultiCollectionChunkSlackFixture(b, d, 3, 250)
		runMultiCollectionChurnRounds(b, d, mgr, 3, 250, 4)
		beforeBytes := indexDBFileSize(b, dir)
		b.StartTimer()

		stats, err := mgr.CompactStorage(context.Background(), CompactStorageOptions{})

		b.StopTimer()
		if err != nil {
			_ = closeDB()
			b.Fatalf("CompactStorage: %v", err)
		}
		afterBytes := indexDBFileSize(b, dir)
		if stats.Storage.RemainingDebt.IndexVacuumRequired {
			_ = closeDB()
			b.Fatalf("IndexVacuumRequired remained true after CompactStorage: %+v", stats.Storage.RemainingDebt)
		}
		totalBeforeBytes += beforeBytes
		totalAfterBytes += afterBytes
		if err := closeDB(); err != nil {
			b.Fatalf("closeDB: %v", err)
		}
	}
	if b.N > 0 {
		b.ReportMetric(float64(totalBeforeBytes)/float64(b.N), "index_before_bytes/op")
		b.ReportMetric(float64(totalAfterBytes)/float64(b.N), "index_after_bytes/op")
		b.ReportMetric(float64(totalBeforeBytes-totalAfterBytes)/float64(b.N), "index_reclaimed_bytes/op")
	}
}
