package collections

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func openNativeBulkInsertTestDB(t *testing.T, limits treedb.COWMemtableLimits) (*treedb.DB, *backenddb.DB, *CollectionManager, *Collection) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = limits
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open treedb: %v", err)
	}
	t.Cleanup(func() {
		if err := owner.Close(); err != nil {
			t.Errorf("close treedb: %v", err)
		}
	})
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("native semantic backend: %v", err)
	}
	manager := NewCollectionManager(backend)
	t.Cleanup(func() {
		if err := manager.Close(); err != nil {
			t.Errorf("close collection manager: %v", err)
		}
	})
	meta := &CollectionMeta{
		Name: "bulk_docs",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatBSON,
		},
		Indexes: []IndexDefinition{
			{Name: "age_1", Field: "age", ValueType: IndexValueInt64},
			{Name: "email_1", Field: "email", ValueType: IndexValueString, Unique: true},
			{Name: "city_1", Field: "city", ValueType: IndexValueString},
		},
	}
	if _, err := manager.CreateCollection(meta); err != nil {
		t.Fatalf("create collection: %v", err)
	}
	col, err := manager.OpenCollection("bulk_docs")
	if err != nil {
		t.Fatalf("open collection: %v", err)
	}
	return owner, backend, manager, col
}

func buildNativeBulkBSONBatch(t *testing.T, producer, count, padBytes int) ([][]byte, [][]byte) {
	t.Helper()
	ids := make([][]byte, count)
	docs := make([][]byte, count)
	cities := []string{"austin", "boston", "chicago", "denver", "seattle", "miami", "portland", "atlanta"}
	pad := string(bytes.Repeat([]byte("x"), padBytes))
	for i := 0; i < count; i++ {
		idStr := fmt.Sprintf("p%02d-doc-%07d", producer, i)
		ids[i] = []byte(idStr)
		doc, err := bson.Marshal(bson.D{
			{Key: "_id", Value: idStr},
			{Key: "age", Value: int64(18 + ((producer*count + i) % 70))},
			{Key: "email", Value: fmt.Sprintf("user-%02d-%07d@example.com", producer, i)},
			{Key: "city", Value: cities[(producer+i)%len(cities)]},
			{Key: "note", Value: pad},
		})
		if err != nil {
			t.Fatalf("marshal bson doc %d: %v", i, err)
		}
		docs[i] = doc
	}
	return ids, docs
}

func parseStatUint64(tb testing.TB, stats map[string]string, key string) uint64 {
	tb.Helper()
	raw := stats[key]
	if raw == "" {
		tb.Fatalf("missing stat %q", key)
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		tb.Fatalf("parse stat %q=%q: %v", key, raw, err)
	}
	return v
}

func TestNativeBulkInsertConcurrentBatch10000NoCapacityFallback(t *testing.T) {
	const (
		producers = 8
		batchSize = 10000
	)
	owner, backend, _, col := openNativeBulkInsertTestDB(t, treedb.StandaloneCOWMemtableLimits())

	batchIDs := make([][][]byte, producers)
	batchDocs := make([][][]byte, producers)
	for p := 0; p < producers; p++ {
		batchIDs[p], batchDocs[p] = buildNativeBulkBSONBatch(t, p, batchSize, 64)
	}

	if err := backend.JoinNativeSemanticCleanupForTest(); err != nil {
		t.Fatalf("join cleanup before: %v", err)
	}
	pubBefore := parseStatUint64(t, owner.Stats(), "treedb.cache.cow.publications_total")

	start := make(chan struct{})
	errs := make([]error, producers)
	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(pid int) {
			defer wg.Done()
			<-start
			_, errs[pid] = col.InsertBatchValidatedBSON(batchIDs[pid], batchDocs[pid])
		}(p)
	}
	close(start)
	wg.Wait()

	for p, err := range errs {
		if err != nil {
			t.Errorf("producer %d failed: %v", p, err)
		}
	}
	if t.Failed() {
		stats := owner.Stats()
		t.Fatalf("concurrent p=%d batch=%d failed; pub=%s roll=%s peak=%s ext=%s",
			producers, batchSize,
			stats["treedb.cache.cow.publications_total"],
			stats["treedb.cache.cow.rollovers_total"],
			stats["treedb.cache.cow.peak_bytes"],
			stats["treedb.cache.cow.external_bytes"],
		)
	}

	pubAfter := parseStatUint64(t, owner.Stats(), "treedb.cache.cow.publications_total")
	if delta := pubAfter - pubBefore; delta > 25 {
		t.Fatalf("unexpectedly high COW publications=%d (want <= 25)", delta)
	}

	// Spot-check documents from every producer.
	for p := 0; p < producers; p++ {
		for _, idx := range []int{0, batchSize / 2, batchSize - 1} {
			got, err := col.Get(batchIDs[p][idx])
			if err != nil || !bytes.Equal(got, batchDocs[p][idx]) {
				t.Fatalf("producer %d doc %d mismatch: gotLen=%d wantLen=%d err=%v", p, idx, len(got), len(batchDocs[p][idx]), err)
			}
		}
	}

	// Verify no leaked external leases after checkpoint and cleanup drain.
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	if err := backend.JoinNativeSemanticCleanupForTest(); err != nil {
		t.Fatalf("join cleanup after: %v", err)
	}
	afterObs, err := backend.ObserveNativeProducer()
	if err != nil {
		t.Fatalf("observe after: %v", err)
	}
	if afterObs.UnderPressure {
		t.Fatalf("unexpected residual pressure after checkpoint+cleanup: %+v", afterObs)
	}
}

func TestNativeBulkInsertDirectManagerConcurrentBatch10000(t *testing.T) {
	const (
		producers = 8
		batchSize = 10000
	)
	owner, backend, _, col := openNativeBulkInsertTestDB(t, treedb.StandaloneCOWMemtableLimits())

	batchIDs := make([][][]byte, producers)
	batchDocs := make([][][]byte, producers)
	for p := 0; p < producers; p++ {
		batchIDs[p], batchDocs[p] = buildNativeBulkBSONBatch(t, p, batchSize, 64)
	}

	if err := backend.JoinNativeSemanticCleanupForTest(); err != nil {
		t.Fatalf("join cleanup before: %v", err)
	}
	pubBefore := parseStatUint64(t, owner.Stats(), "treedb.cache.cow.publications_total")
	start := make(chan struct{})
	errs := make([]error, producers)
	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(pid int) {
			defer wg.Done()
			<-start
			errs[pid] = col.nativeJSON.InsertBatch(col.name, batchIDs[pid], batchDocs[pid])
		}(p)
	}
	close(start)
	wg.Wait()

	for p, err := range errs {
		if err != nil {
			t.Errorf("direct manager producer %d failed: %v", p, err)
		}
	}
	if t.Failed() {
		t.FailNow()
	}
	pubAfter := parseStatUint64(t, owner.Stats(), "treedb.cache.cow.publications_total")
	if delta := pubAfter - pubBefore; delta > 25 {
		t.Fatalf("direct manager publications=%d want <= 25", delta)
	}
}

func TestNativeBulkInsertTightLimitsFailsClosedNoLeaseLeak(t *testing.T) {
	tight := treedb.DefaultCOWMemtableLimits()
	tight.MaxInFlightBytes = 8 << 20
	tight.MaxTotalBytes = 16 << 20
	tight.MaxRetiredBytes = 16 << 20
	tight.MaxGenerationBytes = 2 << 20
	_, backend, _, col := openNativeBulkInsertTestDB(t, tight)

	if err := backend.JoinNativeSemanticCleanupForTest(); err != nil {
		t.Fatalf("join cleanup before: %v", err)
	}
	beforeObs, err := backend.ObserveNativeProducer()
	if err != nil {
		t.Fatalf("observe before: %v", err)
	}
	beforeLSN := backend.CommandWALNextLSN()

	// 2500 × ~2KB BSON docs (~5 MiB raw + 3 indexes) exceeds the 8 MiB in-flight limit.
	ids, docs := buildNativeBulkBSONBatch(t, 0, 2500, 2048)
	_, err = col.InsertBatchValidatedBSON(ids, docs)
	if !errors.Is(err, memtable.ErrCOWCapacity) {
		t.Fatalf("expected ErrCOWCapacity under tight limits, got %v", err)
	}
	if backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous) {
		t.Fatalf("expected clean pre-publication refusal, got %v", err)
	}

	if err := backend.JoinNativeSemanticCleanupForTest(); err != nil {
		t.Fatalf("join cleanup after: %v", err)
	}
	afterObs, err := backend.ObserveNativeProducer()
	if err != nil {
		t.Fatalf("observe after: %v", err)
	}
	if backend.CommandWALNextLSN() != beforeLSN {
		t.Fatalf("LSN advanced on refused batch: before=%d after=%d", beforeLSN, backend.CommandWALNextLSN())
	}
	if afterObs.ReservedBytes != beforeObs.ReservedBytes {
		t.Fatalf("leaked COW reservation on capacity refusal: before=%d after=%d", beforeObs.ReservedBytes, afterObs.ReservedBytes)
	}
}

func TestNativeBulkInsertZeroValueCoordinatorSlotDoesNotDeadlock(t *testing.T) {
	var coord collectionSchemaCoordinator
	releases := make([]func(), 0, nativeBulkPreimageMaxConcurrent)
	for i := 0; i < nativeBulkPreimageMaxConcurrent; i++ {
		releases = append(releases, coord.acquireBulkPreimageSlot())
	}
	acquiredExtra := make(chan func(), 1)
	go func() {
		acquiredExtra <- coord.acquireBulkPreimageSlot()
	}()
	select {
	case rel := <-acquiredExtra:
		rel()
		t.Fatalf("acquired more than nativeBulkPreimageMaxConcurrent=%d slots", nativeBulkPreimageMaxConcurrent)
	default:
	}
	// Idempotent double-release must not over-fill the token channel.
	releases[0]()
	releases[0]()
	extraRelease := <-acquiredExtra
	extraRelease()
	for _, rel := range releases[1:] {
		rel()
	}
	// Nil coordinator must return a no-op release func.
	var nilCoord *collectionSchemaCoordinator
	nilCoord.acquireBulkPreimageSlot()()
}

func TestNativeBulkInsertCapacityDrainRunsOutsideVectorGate(t *testing.T) {
	tight := treedb.DefaultCOWMemtableLimits()
	tight.MaxInFlightBytes = 16 << 20
	tight.MaxTotalBytes = 32 << 20
	tight.MaxRetiredBytes = 32 << 20
	tight.MaxGenerationBytes = 8 << 20
	_, backend, _, col := openNativeBulkInsertTestDB(t, tight)
	coord := col.collectionSchemaCoordinator()
	if coord == nil {
		t.Fatal("expected non-nil collectionSchemaCoordinator")
	}

	if err := backend.JoinNativeSemanticCleanupForTest(); err != nil {
		t.Fatalf("join cleanup: %v", err)
	}
	// Capture the COWBudget and hold an external filler lease so the first
	// preimage attempt fails with memtable.ErrCOWCapacity while leaving enough
	// room for the retry after the drain hook releases the filler.
	read, err := col.nativeJSON.Capture(col.name)
	if err != nil {
		t.Fatalf("capture: %v", err)
	}
	budget := read.capture.NativeAllocator().(*memtable.COWBudget)
	if err := read.Close(); err != nil {
		t.Fatalf("close capture: %v", err)
	}

	stats := budget.Stats()
	limits := budget.Limits()
	// Leave only 128 KiB free so a 200-doc BSON batch preimage trips ErrCOWCapacity.
	holdBytes := limits.MaxInFlightBytes - stats.ReservedBytes - (128 << 10)
	filler, err := budget.AcquireExternal(holdBytes)
	if err != nil {
		t.Fatalf("acquire filler (%d bytes): %v", holdBytes, err)
	}
	var fillerOnce sync.Once
	releaseFiller := func() {
		fillerOnce.Do(func() { filler.Close() })
	}
	defer releaseFiller()

	var hookCalls int
	var vectorUnlockedInHook bool
	var slotCountInHook int
	restore := setNativeBulkCapacityDrainHookForTest(func() {
		hookCalls++
		if coord.vectorDDLMutationMu.TryLock() {
			vectorUnlockedInHook = true
			coord.vectorDDLMutationMu.Unlock()
		}
		slotCountInHook = len(coord.nativeBulkPreimageTokens)
		// Release transient pressure so the serialized pre==nil retry succeeds.
		releaseFiller()
	})
	defer restore()

	ids, docs := buildNativeBulkBSONBatch(t, 0, 200, 512)
	gotIDs, err := col.InsertBatchValidatedBSON(ids, docs)
	if err != nil {
		t.Fatalf("expected capacity drain retry to succeed, got: %v", err)
	}
	if len(gotIDs) != len(ids) {
		t.Fatalf("inserted len=%d want %d", len(gotIDs), len(ids))
	}
	if hookCalls != 1 {
		t.Fatalf("capacity drain hook calls=%d want 1", hookCalls)
	}
	if !vectorUnlockedInHook {
		t.Fatal("PrepareNativeProducer capacity drain ran while vectorDDLMutationMu (unlockVector) was still held")
	}
	wantSlots := cap(coord.nativeBulkPreimageTokens)
	if slotCountInHook != wantSlots {
		t.Fatalf("bulk preimage slot was still held during PrepareNativeProducer drain: available=%d want %d", slotCountInHook, wantSlots)
	}
	for _, idx := range []int{0, 100, 199} {
		got, err := col.Get(ids[idx])
		if err != nil || !bytes.Equal(got, docs[idx]) {
			t.Fatalf("doc %d mismatch after retry: gotLen=%d wantLen=%d err=%v", idx, len(got), len(docs[idx]), err)
		}
	}
}

func buildNativeBulkBSONIdx2Batch(tb testing.TB, producer, count, padBytes int) ([][]byte, [][]byte) {
	tb.Helper()
	ids := make([][]byte, count)
	docs := make([][]byte, count)
	cities := []string{"austin", "boston", "chicago", "denver", "seattle", "miami", "portland", "atlanta"}
	pad := string(bytes.Repeat([]byte("z"), padBytes))
	for i := 0; i < count; i++ {
		idStr := fmt.Sprintf("p%02d-doc-%07d", producer, i)
		ids[i] = []byte(idStr)
		doc, err := bson.Marshal(bson.D{
			{Key: "_id", Value: idStr},
			{Key: "age", Value: int64(20 + ((producer*count + i) % 60))},
			{Key: "city", Value: cities[(producer+i)%len(cities)]},
			{Key: "payload", Value: pad},
		})
		if err != nil {
			tb.Fatalf("marshal bson doc %d: %v", i, err)
		}
		docs[i] = doc
	}
	return ids, docs
}

func TestNativeBulkInsertParallelStandaloneCOWIdx2DurabilityAndTightLimits(t *testing.T) {
	if nativeBulkPreimageMaxConcurrent < 4 {
		t.Fatalf("nativeBulkPreimageMaxConcurrent=%d want >= 4", nativeBulkPreimageMaxConcurrent)
	}
	cases := []struct {
		name      string
		limits    treedb.COWMemtableLimits
		producers int
		batchSize int
		padBytes  int
	}{
		{
			name:      "standalone_default_p8_idx2",
			limits:    treedb.StandaloneCOWMemtableLimits(),
			producers: 8,
			batchSize: 2000,
			padBytes:  64,
		},
		{
			name: "tight_limits_p8_idx2",
			limits: func() treedb.COWMemtableLimits {
				l := treedb.DefaultCOWMemtableLimits()
				l.MaxInFlightBytes = 32 << 20
				l.MaxTotalBytes = 64 << 20
				l.MaxRetiredBytes = 64 << 20
				l.MaxGenerationBytes = 8 << 20
				return l
			}(),
			producers: 8,
			batchSize: 500,
			padBytes:  64,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
			opts.MemtableMode = "cow_btree"
			opts.COWMemtableLimits = tc.limits

			owner, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("open treedb: %v", err)
			}
			backend, err := owner.NativeSemanticBackend()
			if err != nil {
				_ = owner.Close()
				t.Fatalf("native semantic backend: %v", err)
			}
			manager := NewCollectionManager(backend)
			meta := &CollectionMeta{
				Name: "bulk_idx2",
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatBSON,
				},
				Indexes: []IndexDefinition{
					{Name: "age_1", Field: "age", ValueType: IndexValueInt64},
					{Name: "city_1", Field: "city", ValueType: IndexValueString},
				},
			}
			if _, err := manager.CreateCollection(meta); err != nil {
				_ = manager.Close()
				_ = owner.Close()
				t.Fatalf("create collection: %v", err)
			}
			col, err := manager.OpenCollection("bulk_idx2")
			if err != nil {
				_ = manager.Close()
				_ = owner.Close()
				t.Fatalf("open collection: %v", err)
			}

			if err := owner.Checkpoint(); err != nil {
				t.Fatalf("checkpoint before: %v", err)
			}
			if err := backend.JoinNativeSemanticCleanupForTest(); err != nil {
				t.Fatalf("join cleanup before: %v", err)
			}
			beforeExt := parseStatUint64(t, owner.Stats(), "treedb.cache.cow.external_bytes")

			batchIDs := make([][][]byte, tc.producers)
			batchDocs := make([][][]byte, tc.producers)
			for p := 0; p < tc.producers; p++ {
				batchIDs[p], batchDocs[p] = buildNativeBulkBSONIdx2Batch(t, p, tc.batchSize, tc.padBytes)
			}

			start := make(chan struct{})
			errs := make([]error, tc.producers)
			var wg sync.WaitGroup
			for p := 0; p < tc.producers; p++ {
				wg.Add(1)
				go func(pid int) {
					defer wg.Done()
					<-start
					_, errs[pid] = col.InsertBatchValidatedBSON(batchIDs[pid], batchDocs[pid])
				}(p)
			}
			close(start)
			wg.Wait()

			for p, err := range errs {
				if err != nil {
					t.Errorf("producer %d failed: %v", p, err)
				}
			}
			if t.Failed() {
				t.FailNow()
			}

			if err := owner.Checkpoint(); err != nil {
				t.Fatalf("checkpoint: %v", err)
			}
			if err := backend.JoinNativeSemanticCleanupForTest(); err != nil {
				t.Fatalf("join cleanup after: %v", err)
			}
			afterObs, err := backend.ObserveNativeProducer()
			if err != nil {
				t.Fatalf("observe after: %v", err)
			}
			if afterObs.UnderPressure {
				t.Fatalf("unexpected residual pressure after checkpoint+cleanup: %+v", afterObs)
			}
			afterExt := parseStatUint64(t, owner.Stats(), "treedb.cache.cow.external_bytes")
			// Bounded txnhistory retention for newly committed keys accounts for
			// ~1 MiB under standalone limits; any leaked bulk preimage lease
			// would retain multiple MiB per batch.
			if afterExt > beforeExt+(2<<20) {
				t.Fatalf("leaked COW external lease bytes: before=%d after=%d (delta=%d)", beforeExt, afterExt, afterExt-beforeExt)
			}

			if err := manager.Close(); err != nil {
				t.Fatalf("close manager: %v", err)
			}
			if err := owner.Close(); err != nil {
				t.Fatalf("close owner: %v", err)
			}

			// Reopen and verify 100% document and secondary-index durability.
			reopened, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("reopen treedb: %v", err)
			}
			defer func() {
				if err := reopened.Close(); err != nil {
					t.Errorf("close reopened: %v", err)
				}
			}()
			reBackend, err := reopened.NativeSemanticBackend()
			if err != nil {
				t.Fatalf("reopened backend: %v", err)
			}
			reManager := NewCollectionManager(reBackend)
			defer func() {
				if err := reManager.Close(); err != nil {
					t.Errorf("close reManager: %v", err)
				}
			}()
			reCol, err := reManager.OpenCollection("bulk_idx2")
			if err != nil {
				t.Fatalf("reopen collection: %v", err)
			}

			totalDocs := tc.producers * tc.batchSize
			for p := 0; p < tc.producers; p++ {
				for i := 0; i < tc.batchSize; i++ {
					got, err := reCol.Get(batchIDs[p][i])
					if err != nil || !bytes.Equal(got, batchDocs[p][i]) {
						t.Fatalf("reopened p=%d doc=%d mismatch: gotLen=%d wantLen=%d err=%v", p, i, len(got), len(batchDocs[p][i]), err)
					}
				}
			}

			// Verify every secondary index entry across both indexes.
			cities := []string{"austin", "boston", "chicago", "denver", "seattle", "miami", "portland", "atlanta"}
			cityTotal := 0
			for _, city := range cities {
				gotIDs, err := reCol.FindByIndex("city_1", city)
				if err != nil {
					t.Fatalf("FindByIndex(city_1, %q): %v", city, err)
				}
				cityTotal += len(gotIDs)
			}
			if cityTotal != totalDocs {
				t.Fatalf("city_1 total indexed docs=%d want %d", cityTotal, totalDocs)
			}
			ageTotal := 0
			for age := int64(20); age < 80; age++ {
				gotIDs, err := reCol.FindByIndexValue("age_1", age)
				if err != nil {
					t.Fatalf("FindByIndexValue(age_1, %d): %v", age, err)
				}
				ageTotal += len(gotIDs)
			}
			if ageTotal != totalDocs {
				t.Fatalf("age_1 total indexed docs=%d want %d", ageTotal, totalDocs)
			}
		})
	}
}

func BenchmarkBulkInsertParallelStandaloneCOW(b *testing.B) {
	const (
		producers = 8
		batchSize = 2500
	)
	batchIDs := make([][][]byte, producers)
	batchDocs := make([][][]byte, producers)
	for p := 0; p < producers; p++ {
		batchIDs[p], batchDocs[p] = buildNativeBulkBSONIdx2Batch(b, p, batchSize, 64)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		b.StopTimer()
		opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, b.TempDir())
		opts.MemtableMode = "cow_btree"
		opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
		owner, err := treedb.Open(opts)
		if err != nil {
			b.Fatalf("open treedb: %v", err)
		}
		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			_ = owner.Close()
			b.Fatalf("native semantic backend: %v", err)
		}
		manager := NewCollectionManager(backend)
		meta := &CollectionMeta{
			Name: "bench_bulk_idx2",
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatBSON,
			},
			Indexes: []IndexDefinition{
				{Name: "age_1", Field: "age", ValueType: IndexValueInt64},
				{Name: "city_1", Field: "city", ValueType: IndexValueString},
			},
		}
		if _, err := manager.CreateCollection(meta); err != nil {
			_ = manager.Close()
			_ = owner.Close()
			b.Fatalf("create collection: %v", err)
		}
		col, err := manager.OpenCollection("bench_bulk_idx2")
		if err != nil {
			_ = manager.Close()
			_ = owner.Close()
			b.Fatalf("open collection: %v", err)
		}
		b.StartTimer()

		start := make(chan struct{})
		errs := make([]error, producers)
		var wg sync.WaitGroup
		for p := 0; p < producers; p++ {
			wg.Add(1)
			go func(pid int) {
				defer wg.Done()
				<-start
				_, errs[pid] = col.InsertBatchValidatedBSON(batchIDs[pid], batchDocs[pid])
			}(p)
		}
		close(start)
		wg.Wait()
		if err := owner.Checkpoint(); err != nil {
			b.Fatalf("checkpoint: %v", err)
		}

		b.StopTimer()
		for p, err := range errs {
			if err != nil {
				b.Fatalf("producer %d failed: %v", p, err)
			}
		}
		if err := manager.Close(); err != nil {
			b.Fatalf("close manager: %v", err)
		}
		if err := owner.Close(); err != nil {
			b.Fatalf("close owner: %v", err)
		}
	}
}

func copyDirTreeForCrashTest(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		base := d.Name()
		if base == "LOCK" || base == "INIT.LOCK" || strings.HasSuffix(base, ".lock") {
			return nil
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			return err
		}
		if _, err := io.Copy(out, in); err != nil {
			_ = out.Close()
			return err
		}
		return out.Close()
	})
	if err != nil {
		t.Fatalf("copy crash snapshot dir: %v", err)
	}
}

func TestNativeBulkInsertDurableGroupCommitOverlapAndCrashRecovery(t *testing.T) {
	const (
		producers = 8
		waves     = 4
		batchSize = 200
	)
	dir := t.TempDir()
	opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir)
	opts.BackgroundCheckpointInterval = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open durable treedb: %v", err)
	}
	ownerClosed := false
	t.Cleanup(func() {
		if !ownerClosed {
			_ = owner.Close()
		}
	})
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("native semantic backend: %v", err)
	}
	manager := NewCollectionManager(backend)
	managerClosed := false
	t.Cleanup(func() {
		if !managerClosed {
			_ = manager.Close()
		}
	})
	meta := &CollectionMeta{
		Name: "durable_bulk",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatBSON,
		},
		Indexes: []IndexDefinition{
			{Name: "age_1", Field: "age", ValueType: IndexValueInt64},
			{Name: "email_1", Field: "email", ValueType: IndexValueString, Unique: true},
		},
	}
	if _, err := manager.CreateCollection(meta); err != nil {
		_ = manager.Close()
		_ = owner.Close()
		t.Fatalf("create collection: %v", err)
	}
	col, err := manager.OpenCollection("durable_bulk")
	if err != nil {
		_ = manager.Close()
		_ = owner.Close()
		t.Fatalf("open collection: %v", err)
	}

	// Prebuild disjoint batches for each producer and wave.
	batchIDs := make([][][][]byte, producers)
	batchDocs := make([][][][]byte, producers)
	for p := 0; p < producers; p++ {
		batchIDs[p] = make([][][]byte, waves)
		batchDocs[p] = make([][][]byte, waves)
		for w := 0; w < waves; w++ {
			batchIDs[p][w], batchDocs[p][w] = buildNativeBulkBSONBatch(t, p*waves+w, batchSize, 64)
		}
	}

	statsBefore := owner.Stats()
	syncsBefore := parseStatUint64(t, statsBefore, "treedb.command_wal.group_commit.syncs_total")

	// Deterministically overlap concurrent InsertMany batches at the CommandWAL
	// sync boundary: hold the first physical WAL sync until at least 3 other
	// concurrent batches have appended while it is in flight (bounded by 200ms
	// so a lock-hold regression cannot deadlock). This proves workers release
	// nativeBulkInsertMu before awaiting durable sync and coalesce into a shared
	// group-commit wave even under GOMAXPROCS=1 or slow runners.
	var (
		firstSyncHeld atomic.Bool
		appendsInSync atomic.Int32
		releaseOnce   sync.Once
		releaseSync   = make(chan struct{})
	)
	restoreCut := sync.OnceFunc(durabilitycut.Install(func(e durabilitycut.Event) error {
		if e.Resource != durabilitycut.ResourceCommandWAL {
			return nil
		}
		switch e.Point {
		case durabilitycut.BeforeDependencyFileSync:
			if firstSyncHeld.CompareAndSwap(false, true) {
				timer := time.NewTimer(200 * time.Millisecond)
				defer timer.Stop()
				select {
				case <-releaseSync:
				case <-timer.C:
				}
			}
		case durabilitycut.AfterDependencyAppend:
			if firstSyncHeld.Load() && appendsInSync.Add(1) >= 3 {
				releaseOnce.Do(func() { close(releaseSync) })
			}
		}
		return nil
	}))
	defer restoreCut()

	start := make(chan struct{})
	errs := make([]error, producers)
	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(pid int) {
			defer wg.Done()
			<-start
			for w := 0; w < waves; w++ {
				if (pid+w)%2 == 0 {
					if err := col.InsertBatchValidatedBSONNoResultIDs(batchIDs[pid][w], batchDocs[pid][w]); err != nil {
						errs[pid] = err
						return
					}
				} else {
					if _, err := col.InsertBatchValidatedBSON(batchIDs[pid][w], batchDocs[pid][w]); err != nil {
						errs[pid] = err
						return
					}
				}
			}
		}(p)
	}
	close(start)
	wg.Wait()
	restoreCut()

	for p, err := range errs {
		if err != nil {
			t.Fatalf("producer %d failed: %v", p, err)
		}
	}

	statsAfter := owner.Stats()
	syncsAfter := parseStatUint64(t, statsAfter, "treedb.command_wal.group_commit.syncs_total")
	maxGroup := parseStatUint64(t, statsAfter, "treedb.command_wal.group_commit.group_size_max")
	durableLSN := parseStatUint64(t, statsAfter, "treedb.command_wal.durable_wal_lsn")
	maxLSN := parseStatUint64(t, statsAfter, "treedb.command_wal.max_lsn")
	totalBatches := uint64(producers * waves)
	syncDelta := syncsAfter - syncsBefore
	if durableLSN < maxLSN {
		t.Fatalf("post-ACK durable_wal_lsn=%d < max_lsn=%d", durableLSN, maxLSN)
	}
	if syncDelta >= totalBatches || maxGroup < 2 {
		t.Fatalf("expected concurrent durable InsertMany batches to group-commit: batches=%d syncs=%d max_group=%d", totalBatches, syncDelta, maxGroup)
	}

	// Simulate an abrupt crash immediately after ACK (before any Checkpoint or
	// graceful Close) by snapshotting the live directory and reopening the copy.
	crashDir := t.TempDir()
	copyDirTreeForCrashTest(t, dir, crashDir)

	managerClosed = true
	if err := manager.Close(); err != nil {
		t.Fatalf("close manager: %v", err)
	}
	ownerClosed = true
	if err := owner.Close(); err != nil {
		t.Fatalf("close owner: %v", err)
	}

	crashOpts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, crashDir)
	crashOpts.BackgroundCheckpointInterval = -1
	recovered, err := treedb.Open(crashOpts)
	if err != nil {
		t.Fatalf("reopen crash snapshot: %v", err)
	}
	defer func() {
		if err := recovered.Close(); err != nil {
			t.Errorf("close recovered: %v", err)
		}
	}()
	recBackend, err := recovered.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("recovered backend: %v", err)
	}
	recMgr := NewCollectionManager(recBackend)
	defer func() {
		if err := recMgr.Close(); err != nil {
			t.Errorf("close recovered manager: %v", err)
		}
	}()
	recCol, err := recMgr.OpenCollection("durable_bulk")
	if err != nil {
		t.Fatalf("open recovered collection: %v", err)
	}
	for p := 0; p < producers; p++ {
		for w := 0; w < waves; w++ {
			for _, idx := range []int{0, batchSize / 2, batchSize - 1} {
				got, err := recCol.Get(batchIDs[p][w][idx])
				if err != nil || !bytes.Equal(got, batchDocs[p][w][idx]) {
					t.Fatalf("crash-recovered p=%d w=%d idx=%d mismatch: gotLen=%d wantLen=%d err=%v", p, w, idx, len(got), len(batchDocs[p][w][idx]), err)
				}
			}
		}
	}
	// Verify unique index survived crash replay.
	sampleEmail := fmt.Sprintf("user-%02d-%07d@example.com", 0, 0)
	gotIDs, err := recCol.FindByIndex("email_1", sampleEmail)
	if err != nil || len(gotIDs) != 1 || !bytes.Equal(gotIDs[0], batchIDs[0][0][0]) {
		t.Fatalf("crash-recovered email_1 lookup=%q ids=%v err=%v", sampleEmail, gotIDs, err)
	}
}

func TestNativeBulkInsertPostCheckpointGapJumpExistenceAndUniqueChecks(t *testing.T) {
	owner, _, _, col := openNativeBulkInsertTestDB(t, treedb.StandaloneCOWMemtableLimits())

	// Seed producer 0 and producer 2, then checkpoint so baseRoot is populated.
	ids0, docs0 := buildNativeBulkBSONBatch(t, 0, 32, 32)
	ids2, docs2 := buildNativeBulkBSONBatch(t, 2, 32, 32)
	if _, err := col.InsertBatchValidatedBSON(ids0, docs0); err != nil {
		t.Fatalf("seed p0: %v", err)
	}
	if _, err := col.InsertBatchValidatedBSON(ids2, docs2); err != nil {
		t.Fatalf("seed p2: %v", err)
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}

	// Delete one seeded document so pending holds a tombstone shadowing baseRoot.
	deletedID := ids0[10]
	deletedDoc := docs0[10]
	if err := col.Delete(deletedID); err != nil {
		t.Fatalf("delete seeded doc: %v", err)
	}

	// 1. Disjoint batch strictly between p0 and p2 must succeed cleanly.
	ids1, docs1 := buildNativeBulkBSONBatch(t, 1, 32, 32)
	if _, err := col.InsertBatchValidatedBSON(ids1, docs1); err != nil {
		t.Fatalf("disjoint post-checkpoint bulk insert: %v", err)
	}

	// 2. Re-inserting the tombstoned primary ID alongside a fresh doc must succeed.
	freshID := []byte("p03-doc-0000000")
	freshDoc, err := bson.Marshal(bson.D{
		{Key: "_id", Value: string(freshID)},
		{Key: "age", Value: int64(30)},
		{Key: "email", Value: "fresh-p03-0@example.com"},
		{Key: "city", Value: "austin"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := col.InsertBatchValidatedBSON([][]byte{deletedID, freshID}, [][]byte{deletedDoc, freshDoc}); err != nil {
		t.Fatalf("re-insert tombstoned base doc: %v", err)
	}

	// 3. Colliding with a live base primary ID must fail with ErrDocumentExists.
	dupPrimaryDoc, err := bson.Marshal(bson.D{
		{Key: "_id", Value: string(ids2[5])},
		{Key: "age", Value: int64(31)},
		{Key: "email", Value: "brand-new-email@example.com"},
		{Key: "city", Value: "boston"},
	})
	if err != nil {
		t.Fatal(err)
	}
	otherID := []byte("p04-doc-0000000")
	otherDoc, err := bson.Marshal(bson.D{
		{Key: "_id", Value: string(otherID)},
		{Key: "age", Value: int64(32)},
		{Key: "email", Value: "other-p04-0@example.com"},
		{Key: "city", Value: "chicago"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := col.InsertBatchValidatedBSON([][]byte{ids2[5], otherID}, [][]byte{dupPrimaryDoc, otherDoc}); !errors.Is(err, ErrDocumentExists) {
		t.Fatalf("duplicate base primary ID err=%v want ErrDocumentExists", err)
	}

	// 4. Colliding with a live base unique email must fail with ErrUniqueIndexConflict.
	dupEmailID := []byte("p05-doc-0000000")
	dupEmailDoc, err := bson.Marshal(bson.D{
		{Key: "_id", Value: string(dupEmailID)},
		{Key: "age", Value: int64(33)},
		{Key: "email", Value: fmt.Sprintf("user-%02d-%07d@example.com", 2, 7)},
		{Key: "city", Value: "denver"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := col.InsertBatchValidatedBSON([][]byte{otherID, dupEmailID}, [][]byte{otherDoc, dupEmailDoc}); !errors.Is(err, ErrUniqueIndexConflict) {
		t.Fatalf("duplicate base unique email err=%v want ErrUniqueIndexConflict", err)
	}
}

func TestNativeBulkInsertLargeBatchSlotBoundUnderDurableCap(t *testing.T) {
	coord := &collectionSchemaCoordinator{
		nativeBulkPreimageCap: nativeBulkPreimageMaxConcurrentDurable,
	}
	// Large batches (>= 4000 docs) are bounded to nativeBulkPreimageMaxConcurrent.
	releases := make([]func(), 0, nativeBulkPreimageMaxConcurrent)
	for i := 0; i < nativeBulkPreimageMaxConcurrent; i++ {
		releases = append(releases, coord.acquireBulkPreimageSlotForCount(nativeLargeBulkPreimageMinDocs))
	}
	extraLarge := make(chan func(), 1)
	go func() {
		extraLarge <- coord.acquireBulkPreimageSlotForCount(nativeLargeBulkPreimageMinDocs)
	}()
	select {
	case rel := <-extraLarge:
		rel()
		t.Fatalf("large batch exceeded nativeBulkPreimageMaxConcurrent=%d", nativeBulkPreimageMaxConcurrent)
	case <-time.After(15 * time.Millisecond):
	}
	// Small batches (< 4000 docs) can still use remaining durable slots.
	smallRel := coord.acquireBulkPreimageSlotForCount(1000)
	smallRel()

	// Double-release must remain idempotent and unblock exactly one waiter.
	releases[0]()
	releases[0]()
	rel := <-extraLarge
	rel()
	for _, r := range releases[1:] {
		r()
	}
}

func TestNativeBulkInsertHighIndexWorkCountSlotBound(t *testing.T) {
	var nilCoord *collectionSchemaCoordinator
	if got := nilCoord.bulkPreimageWorkCount(1000); got != 1000 {
		t.Fatalf("nil coord bulkPreimageWorkCount(1000)=%d want 1000", got)
	}
	coord := &collectionSchemaCoordinator{
		nativeBulkPreimageCap: nativeBulkPreimageMaxConcurrentDurable,
	}
	if got := coord.bulkPreimageWorkCount(0); got != 0 {
		t.Fatalf("bulkPreimageWorkCount(0)=%d want 0", got)
	}
	if got := coord.bulkPreimageWorkCount(-5); got != -5 {
		t.Fatalf("bulkPreimageWorkCount(-5)=%d want -5", got)
	}
	coord.secondaryIndexCount.Store(math.MaxInt32)
	if got := coord.bulkPreimageWorkCount(math.MaxInt / 2); got != math.MaxInt {
		t.Fatalf("bulkPreimageWorkCount(overflow)=%d want math.MaxInt", got)
	}
	// With 2 secondary indexes, a 1000-doc batch has 3000 entries (< 4000),
	// so it keeps the full 16-slot durable cap.
	coord.secondaryIndexCount.Store(2)
	if got := coord.bulkPreimageWorkCount(1000); got != 3000 {
		t.Fatalf("bulkPreimageWorkCount(1000, idx=2)=%d want 3000", got)
	}
	lowIdxReleases := make([]func(), 0, nativeBulkPreimageMaxConcurrent+1)
	for i := 0; i < nativeBulkPreimageMaxConcurrent+1; i++ {
		lowIdxReleases = append(lowIdxReleases, coord.acquireBulkPreimageSlotForCount(coord.bulkPreimageWorkCount(1000)))
	}
	for _, r := range lowIdxReleases {
		r()
	}

	// With 8 secondary indexes, a 1000-doc batch has 9000 entries (>= 4000),
	// so it is bounded to nativeBulkPreimageMaxConcurrent (8).
	coord.secondaryIndexCount.Store(8)
	if got := coord.bulkPreimageWorkCount(1000); got != 9000 {
		t.Fatalf("bulkPreimageWorkCount(1000, idx=8)=%d want 9000", got)
	}
	releases := make([]func(), 0, nativeBulkPreimageMaxConcurrent)
	for i := 0; i < nativeBulkPreimageMaxConcurrent; i++ {
		releases = append(releases, coord.acquireBulkPreimageSlotForCount(coord.bulkPreimageWorkCount(1000)))
	}
	extra := make(chan func(), 1)
	go func() {
		extra <- coord.acquireBulkPreimageSlotForCount(coord.bulkPreimageWorkCount(1000))
	}()
	select {
	case rel := <-extra:
		rel()
		t.Fatalf("high-index batch exceeded nativeBulkPreimageMaxConcurrent=%d", nativeBulkPreimageMaxConcurrent)
	case <-time.After(15 * time.Millisecond):
	}
	releases[0]()
	rel := <-extra
	rel()
	for _, r := range releases[1:] {
		r()
	}
}

func TestNativeBulkInsertPreimagePayloadSkipAndPrecomputedCRC(t *testing.T) {
	makeBatch := func(n int) ([][]byte, [][]byte) {
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		padding := bytes.Repeat([]byte("x"), 256)
		for i := range n {
			ids[i] = []byte(fmt.Sprintf("doc-%04d", i))
			raw, err := bson.Marshal(bson.D{
				{Key: "_id", Value: string(ids[i])},
				{Key: "email", Value: fmt.Sprintf("u%04d@example.com", i)},
				{Key: "age", Value: int64(20 + i%50)},
				{Key: "pad", Value: string(padding)},
			})
			if err != nil {
				t.Fatalf("marshal bson[%d]: %v", i, err)
			}
			docs[i] = raw
		}
		return ids, docs
	}
	ids, docs := makeBatch(32)

	t.Run("no_wal_fast_skips_payload", func(t *testing.T) {
		dir := t.TempDir()
		opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
		opts.MemtableMode = "cow_btree"
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			owner.Close()
			t.Fatalf("backend: %v", err)
		}
		mgr := NewCollectionManager(backend)
		meta := &CollectionMeta{
			Name:    "bulk_fast",
			Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
			Indexes: []IndexDefinition{{Name: "email_1", Field: "email", ValueType: IndexValueString, Unique: true}},
		}
		if _, err := mgr.CreateCollection(meta); err != nil {
			mgr.Close()
			owner.Close()
			t.Fatalf("create collection: %v", err)
		}
		col, err := mgr.OpenCollection("bulk_fast")
		if err != nil {
			mgr.Close()
			owner.Close()
			t.Fatalf("open collection: %v", err)
		}
		pre, err := prepareNativeBulkInsertPreimage(col.nativeJSON, col.name, ids, docs, false, true)
		if err != nil {
			mgr.Close()
			owner.Close()
			t.Fatalf("prepareNativeBulkInsertPreimage: %v", err)
		}
		if pre.payload != nil || pre.hasPayloadCRC {
			pre.Close()
			mgr.Close()
			owner.Close()
			t.Fatalf("no_wal_fast encoded payload len=%d hasCRC=%t, want nil/false", len(pre.payload), pre.hasPayloadCRC)
		}
		pre.Close()

		if err := col.InsertBatchValidatedBSONNoResultIDs(ids, docs); err != nil {
			mgr.Close()
			owner.Close()
			t.Fatalf("insert batch: %v", err)
		}
		if err := owner.Checkpoint(); err != nil {
			mgr.Close()
			owner.Close()
			t.Fatalf("checkpoint: %v", err)
		}
		if err := mgr.Close(); err != nil {
			owner.Close()
			t.Fatalf("close mgr: %v", err)
		}
		if err := owner.Close(); err != nil {
			t.Fatalf("close owner: %v", err)
		}

		reopened, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer reopened.Close()
		reopenedBackend, err := reopened.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("reopen backend: %v", err)
		}
		reopenedMgr := NewCollectionManager(reopenedBackend)
		defer reopenedMgr.Close()
		reopenedCol, err := reopenedMgr.OpenCollection("bulk_fast")
		if err != nil {
			t.Fatalf("reopen collection: %v", err)
		}
		for i := range ids {
			got, err := reopenedCol.Get(ids[i])
			if err != nil || !bytes.Equal(got, docs[i]) {
				t.Fatalf("reopen doc[%d] err=%v equal=%t", i, err, bytes.Equal(got, docs[i]))
			}
		}
	})

	t.Run("command_wal_durable_precomputes_crc_and_replays", func(t *testing.T) {
		dir := t.TempDir()
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
		opts.MemtableMode = "cow_btree"
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			owner.Close()
			t.Fatalf("backend: %v", err)
		}
		mgr := NewCollectionManager(backend)
		meta := &CollectionMeta{
			Name:    "bulk_durable",
			Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
			Indexes: []IndexDefinition{{Name: "email_1", Field: "email", ValueType: IndexValueString, Unique: true}},
		}
		if _, err := mgr.CreateCollection(meta); err != nil {
			mgr.Close()
			owner.Close()
			t.Fatalf("create collection: %v", err)
		}
		col, err := mgr.OpenCollection("bulk_durable")
		if err != nil {
			mgr.Close()
			owner.Close()
			t.Fatalf("open collection: %v", err)
		}
		pre, err := prepareNativeBulkInsertPreimage(col.nativeJSON, col.name, ids, docs, false, true)
		if err != nil {
			mgr.Close()
			owner.Close()
			t.Fatalf("prepareNativeBulkInsertPreimage: %v", err)
		}
		if len(pre.payload) < 4096 || !pre.hasPayloadCRC {
			pre.Close()
			mgr.Close()
			owner.Close()
			t.Fatalf("durable preimage payloadLen=%d hasPayloadCRC=%t, want >=4096 and true", len(pre.payload), pre.hasPayloadCRC)
		}
		if want := commitlog.ChecksumCommandPayload(pre.payload); pre.payloadCRC != want {
			pre.Close()
			mgr.Close()
			owner.Close()
			t.Fatalf("preimage payloadCRC=%#x want %#x", pre.payloadCRC, want)
		}
		pre.Close()

		if err := col.InsertBatchValidatedBSONNoResultIDs(ids, docs); err != nil {
			mgr.Close()
			owner.Close()
			t.Fatalf("insert batch: %v", err)
		}
		if err := mgr.Close(); err != nil {
			owner.Close()
			t.Fatalf("close mgr: %v", err)
		}
		if err := owner.Close(); err != nil {
			t.Fatalf("close owner: %v", err)
		}

		reopened, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer reopened.Close()
		reopenedBackend, err := reopened.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("reopen backend: %v", err)
		}
		reopenedMgr := NewCollectionManager(reopenedBackend)
		defer reopenedMgr.Close()
		reopenedCol, err := reopenedMgr.OpenCollection("bulk_durable")
		if err != nil {
			t.Fatalf("reopen collection: %v", err)
		}
		for i := range ids {
			got, err := reopenedCol.Get(ids[i])
			if err != nil || !bytes.Equal(got, docs[i]) {
				t.Fatalf("reopen doc[%d] err=%v equal=%t", i, err, bytes.Equal(got, docs[i]))
			}
		}
	})
}

func TestNativeBulkInsertPreimageJSONIndexedActivationAndFallback(t *testing.T) {
	openCol := func(t *testing.T, dir string, profile treedb.Profile, meta *CollectionMeta) (*treedb.DB, *CollectionManager, *Collection) {
		t.Helper()
		opts := treedb.OptionsFor(profile, dir)
		opts.MemtableMode = "cow_btree"
		opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			owner.Close()
			t.Fatalf("backend: %v", err)
		}
		mgr := NewCollectionManager(backend)
		if _, err := mgr.CreateCollection(meta); err != nil {
			mgr.Close()
			owner.Close()
			t.Fatalf("create: %v", err)
		}
		col, err := mgr.OpenCollection(meta.Name)
		if err != nil {
			mgr.Close()
			owner.Close()
			t.Fatalf("open collection: %v", err)
		}
		return owner, mgr, col
	}

	t.Run("flat_scalar_activates_and_recovers", func(t *testing.T) {
		dir := t.TempDir()
		meta := &CollectionMeta{
			Name:    "json_flat",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			Indexes: []IndexDefinition{
				{Name: "email_1", Field: "email", ValueType: IndexValueString, Unique: true},
				{Name: "age_1", Field: "age", ValueType: IndexValueInt64},
			},
		}
		owner, mgr, col := openCol(t, dir, treedb.ProfileCommandWALRelaxed, meta)

		ids := [][]byte{[]byte("j1"), []byte("j2"), []byte("j3")}
		docs := [][]byte{
			[]byte(`{"_id":"j1","email":"a@example.com","age":25}`),
			[]byte(`{"_id":"j2","email":"b@example.com","age":30}`),
			[]byte(`{"_id":"j3","email":"c@example.com","age":35}`),
		}
		pre, err := prepareNativeBulkInsertPreimage(col.nativeJSON, col.name, ids, docs, false, false)
		if err != nil {
			t.Fatalf("prepareNativeBulkInsertPreimage: %v", err)
		}
		if pre == nil {
			t.Fatal("expected flat scalar indexed JSON to activate parallel bulk preimage")
		}
		pre.Close()

		// Concurrent producers with unique + non-unique indexes.
		const (
			producers = 8
			batchSize = 200
		)
		start := make(chan struct{})
		errs := make([]error, producers)
		var wg sync.WaitGroup
		for p := 0; p < producers; p++ {
			wg.Add(1)
			go func(pid int) {
				defer wg.Done()
				pIDs := make([][]byte, batchSize)
				pDocs := make([][]byte, batchSize)
				for i := 0; i < batchSize; i++ {
					id := fmt.Sprintf("p%02d-r%04d", pid, i)
					pIDs[i] = []byte(id)
					pDocs[i] = []byte(fmt.Sprintf(`{"_id":%q,"email":"u-%02d-%04d@example.com","age":%d}`, id, pid, i, 20+(i%50)))
				}
				<-start
				_, errs[pid] = col.InsertBatch(pIDs, pDocs)
			}(p)
		}
		close(start)
		wg.Wait()
		for p, err := range errs {
			if err != nil {
				t.Fatalf("producer %d: %v", p, err)
			}
		}

		// Intra-batch unique conflict must fail cleanly with zero partial publication.
		_, conflictErr := col.InsertBatch(
			[][]byte{[]byte("dup-u1"), []byte("dup-u2")},
			[][]byte{
				[]byte(`{"_id":"dup-u1","email":"same@example.com","age":40}`),
				[]byte(`{"_id":"dup-u2","email":"same@example.com","age":41}`),
			},
		)
		if !errors.Is(conflictErr, ErrUniqueIndexConflict) {
			t.Fatalf("intra-batch unique conflict err=%v want ErrUniqueIndexConflict", conflictErr)
		}
		if got, err := col.Get([]byte("dup-u1")); err != nil || got != nil {
			t.Fatalf("partial publication after unique conflict: got=%q err=%v", got, err)
		}

		// Cross-batch unique conflict must fail cleanly.
		_, crossErr := col.InsertBatch(
			[][]byte{[]byte("cross-u1"), []byte("cross-u2")},
			[][]byte{
				[]byte(`{"_id":"cross-u1","email":"fresh@example.com","age":42}`),
				[]byte(`{"_id":"cross-u2","email":"u-00-0000@example.com","age":43}`),
			},
		)
		if !errors.Is(crossErr, ErrUniqueIndexConflict) {
			t.Fatalf("cross-batch unique conflict err=%v want ErrUniqueIndexConflict", crossErr)
		}
		if got, err := col.Get([]byte("cross-u1")); err != nil || got != nil {
			t.Fatalf("partial publication after cross-batch unique conflict: got=%q err=%v", got, err)
		}

		if err := mgr.Close(); err != nil {
			t.Fatalf("close mgr: %v", err)
		}
		if err := owner.Close(); err != nil {
			t.Fatalf("close owner: %v", err)
		}

		// Reopen and verify Command WAL recovery + secondary index queries.
		opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
		opts.MemtableMode = "cow_btree"
		opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
		reopened, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer reopened.Close()
		reopenedBackend, err := reopened.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("reopen backend: %v", err)
		}
		reopenedMgr := NewCollectionManager(reopenedBackend)
		defer reopenedMgr.Close()
		reopenedCol, err := reopenedMgr.OpenCollection("json_flat")
		if err != nil {
			t.Fatalf("reopen col: %v", err)
		}
		foundIDs, _, err := reopenedCol.FindByIndexValueLimit("email_1", "u-07-0199@example.com", 2)
		if err != nil || len(foundIDs) != 1 || string(foundIDs[0]) != "p07-r0199" {
			t.Fatalf("reopen email lookup got=%q err=%v", foundIDs, err)
		}
	})

	t.Run("dotted_json_falls_back_cleanly", func(t *testing.T) {
		meta := &CollectionMeta{
			Name:    "json_dotted",
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			Indexes: []IndexDefinition{
				{Name: "rank_1", Field: "profile.rank", ValueType: IndexValueInt64},
			},
		}
		owner, mgr, col := openCol(t, t.TempDir(), treedb.ProfileNoWALFast, meta)
		defer owner.Close()
		defer mgr.Close()

		ids := [][]byte{[]byte("d1"), []byte("d2")}
		docs := [][]byte{
			[]byte(`{"_id":"d1","profile":{"rank":10}}`),
			[]byte(`{"_id":"d2","profile":{"rank":20}}`),
		}
		pre, err := prepareNativeBulkInsertPreimage(col.nativeJSON, col.name, ids, docs, false, false)
		if err != nil {
			t.Fatalf("prepareNativeBulkInsertPreimage: %v", err)
		}
		if pre != nil {
			pre.Close()
			t.Fatal("expected dotted-path indexed JSON to fall back cleanly (pre == nil)")
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch dotted JSON: %v", err)
		}
		foundIDs, _, err := col.FindByIndexValueLimit("rank_1", int64(20), 2)
		if err != nil || len(foundIDs) != 1 || string(foundIDs[0]) != "d2" {
			t.Fatalf("dotted lookup got=%q err=%v", foundIDs, err)
		}
	})
}

func TestNativeBulkInsertPreimageTemplateV1ActivationFallbackAndReopen(t *testing.T) {
	for _, profile := range []treedb.Profile{treedb.ProfileCommandWALRelaxed, treedb.ProfileNoWALFast} {
		t.Run(string(profile), func(t *testing.T) {
			dir := t.TempDir()
			opts := treedb.OptionsFor(profile, dir)
			opts.MemtableMode = "cow_btree"
			opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1
			owner, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			backend, err := owner.NativeSemanticBackend()
			if err != nil {
				owner.Close()
				t.Fatalf("backend: %v", err)
			}
			mgr := NewCollectionManager(backend)
			meta := &CollectionMeta{
				Name:    "tv1_bulk",
				Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
				Indexes: []IndexDefinition{
					{Name: "email_1", Field: "email", ValueType: IndexValueString, Unique: true},
					{Name: "age_1", Field: "age", ValueType: IndexValueInt64},
				},
			}
			if _, err := mgr.CreateCollection(meta); err != nil {
				mgr.Close()
				owner.Close()
				t.Fatalf("create: %v", err)
			}
			col, err := mgr.OpenCollection("tv1_bulk")
			if err != nil {
				mgr.Close()
				owner.Close()
				t.Fatalf("open col: %v", err)
			}

			encodeDoc := func(raw string) []byte {
				enc, err := EncodeTemplateV1DocumentJSON([]byte(raw))
				if err != nil {
					t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
				}
				return enc
			}

			// First batch has unseen template -> must fall back cleanly (pre == nil, err == nil).
			seedIDs := [][]byte{[]byte("seed-1"), []byte("seed-2")}
			seedDocs := [][]byte{
				encodeDoc(`{"_id":"seed-1","email":"seed1@example.com","age":21,"profile":{"rank":1,"bio":"hello"}}`),
				encodeDoc(`{"_id":"seed-2","email":"seed2@example.com","age":22,"profile":{"rank":2,"bio":"world"}}`),
			}
			pre, err := prepareNativeBulkInsertPreimage(col.nativeJSON, col.name, seedIDs, seedDocs, false, false)
			if err != nil {
				t.Fatalf("unseen template prepare: %v", err)
			}
			if pre != nil {
				pre.Close()
				t.Fatal("expected unseen template-v1 batch to fall back cleanly (pre == nil)")
			}
			if _, err := col.InsertBatch(seedIDs, seedDocs); err != nil {
				t.Fatalf("seed InsertBatch: %v", err)
			}

			// Subsequent batch with already-committed template -> must activate preimage (pre != nil).
			knownIDs := [][]byte{[]byte("known-1"), []byte("known-2")}
			knownDocs := [][]byte{
				encodeDoc(`{"_id":"known-1","email":"known1@example.com","age":23,"profile":{"rank":3,"bio":"alpha"}}`),
				encodeDoc(`{"_id":"known-2","email":"known2@example.com","age":24,"profile":{"rank":4,"bio":"beta"}}`),
			}
			pre, err = prepareNativeBulkInsertPreimage(col.nativeJSON, col.name, knownIDs, knownDocs, false, false)
			if err != nil {
				t.Fatalf("known template prepare: %v", err)
			}
			if pre == nil {
				t.Fatal("expected known template-v1 batch to activate parallel bulk preimage")
			}
			pre.Close()

			// Concurrent producers inserting known-template batches + one producer introducing a new template.
			const (
				producers = 8
				batchSize = 150
			)
			start := make(chan struct{})
			errs := make([]error, producers)
			var wg sync.WaitGroup
			for p := 0; p < producers; p++ {
				wg.Add(1)
				go func(pid int) {
					defer wg.Done()
					pIDs := make([][]byte, batchSize)
					pDocs := make([][]byte, batchSize)
					for i := 0; i < batchSize; i++ {
						id := fmt.Sprintf("tv1-p%02d-r%04d", pid, i)
						pIDs[i] = []byte(id)
						if pid == producers-1 && i == 0 {
							// Introduce a new template shape concurrently.
							pDocs[i] = encodeDoc(fmt.Sprintf(`{"_id":%q,"email":"t-%02d-%04d@example.com","age":%d,"extra":"new-shape","profile":{"rank":%d,"bio":"new"}}`, id, pid, i, 30+(i%40), i))
						} else {
							pDocs[i] = encodeDoc(fmt.Sprintf(`{"_id":%q,"email":"t-%02d-%04d@example.com","age":%d,"profile":{"rank":%d,"bio":"std"}}`, id, pid, i, 30+(i%40), i))
						}
					}
					<-start
					_, errs[pid] = col.InsertBatch(pIDs, pDocs)
				}(p)
			}
			close(start)
			wg.Wait()
			for p, err := range errs {
				if err != nil {
					t.Fatalf("producer %d: %v", p, err)
				}
			}

			// Verify JSON materialization on steady-state repeated calls (nested object included).
			mat, err := col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
			}
			rawStored, err := col.Get([]byte("tv1-p00-r0005"))
			if err != nil || len(rawStored) == 0 {
				mat.Close()
				t.Fatalf("Get stored: len=%d err=%v", len(rawStored), err)
			}
			var scratch []byte
			firstJSON, err := mat.MaterializeJSONInto(scratch[:0], rawStored)
			if err != nil {
				mat.Close()
				t.Fatalf("MaterializeJSONInto #1: %v", err)
			}
			firstCopy := bytes.Clone(firstJSON)
			secondJSON, err := mat.MaterializeJSONInto(firstJSON[:0], rawStored)
			if err != nil {
				mat.Close()
				t.Fatalf("MaterializeJSONInto #2: %v", err)
			}
			if !bytes.Equal(firstCopy, secondJSON) {
				mat.Close()
				t.Fatalf("materialized JSON mismatch:\nfirst:  %s\nsecond: %s", firstCopy, secondJSON)
			}
			if err := mat.Close(); err != nil {
				t.Fatalf("mat.Close: %v", err)
			}

			if profile == treedb.ProfileNoWALFast {
				if err := owner.Checkpoint(); err != nil {
					t.Fatalf("checkpoint: %v", err)
				}
			}
			if err := mgr.Close(); err != nil {
				t.Fatalf("close mgr: %v", err)
			}
			if err := owner.Close(); err != nil {
				t.Fatalf("close owner: %v", err)
			}

			// Reopen and verify primary, secondary, and template materialization survive recovery.
			reopened, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			defer reopened.Close()
			reopenedBackend, err := reopened.NativeSemanticBackend()
			if err != nil {
				t.Fatalf("reopen backend: %v", err)
			}
			reopenedMgr := NewCollectionManager(reopenedBackend)
			defer reopenedMgr.Close()
			reopenedCol, err := reopenedMgr.OpenCollection("tv1_bulk")
			if err != nil {
				t.Fatalf("reopen col: %v", err)
			}
			foundIDs, _, err := reopenedCol.FindByIndexValueLimit("email_1", "t-07-0000@example.com", 2)
			if err != nil || len(foundIDs) != 1 || string(foundIDs[0]) != "tv1-p07-r0000" {
				t.Fatalf("reopen new-shape email lookup got=%q err=%v", foundIDs, err)
			}
			gotJSON, err := reopenedCol.StoredDocumentJSON(rawStored)
			if err != nil || !bytes.Equal(gotJSON, firstCopy) {
				t.Fatalf("reopen StoredDocumentJSON err=%v got=%s want=%s", err, gotJSON, firstCopy)
			}
		})
	}
}

func BenchmarkTemplateV1MaterializeJSONInto(b *testing.B) {
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, b.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	owner, err := treedb.Open(opts)
	if err != nil {
		b.Fatalf("open: %v", err)
	}
	defer owner.Close()
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		b.Fatalf("backend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer mgr.Close()
	meta := &CollectionMeta{
		Name:    "bench_tv1",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		b.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("bench_tv1")
	if err != nil {
		b.Fatalf("open col: %v", err)
	}
	docJSON := []byte(`{"_id":"doc-000001","email":"user-000001@example.com","city":"seattle","age":42,"active":true,"score":87.5,"tags":["seattle","bucket-01"],"profile":{"rank":123,"bio":"` + strings.Repeat("x", 96) + `"}}`)
	enc, err := EncodeTemplateV1DocumentJSON(docJSON)
	if err != nil {
		b.Fatalf("encode: %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("doc-000001")}, [][]byte{enc}); err != nil {
		b.Fatalf("insert: %v", err)
	}
	stored, err := col.Get([]byte("doc-000001"))
	if err != nil {
		b.Fatalf("get: %v", err)
	}
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		b.Fatalf("materializer: %v", err)
	}
	defer mat.Close()
	scratch := make([]byte, 0, 512)
	// Warm template cache.
	scratch, err = mat.MaterializeJSONInto(scratch[:0], stored)
	if err != nil {
		b.Fatalf("warmup: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		scratch, err = mat.MaterializeJSONInto(scratch[:0], stored)
		if err != nil {
			b.Fatalf("MaterializeJSONInto: %v", err)
		}
	}
}

func TestNativeBulkInsertPreimageTemplateV1RejectsOversizedParseBeforePrepare(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
	opts.MemtableMode = "cow_btree"
	limits := treedb.DefaultCOWMemtableLimits()
	limits.MaxTotalBytes = 8 << 20
	limits.MaxInFlightBytes = 4 << 20
	limits.MaxRetiredBytes = 8 << 20
	limits.MaxGenerationBytes = 2 << 20
	opts.COWMemtableLimits = limits
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer owner.Close()
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("backend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer mgr.Close()
	meta := &CollectionMeta{
		Name:    "tv1_parse_admit",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("tv1_parse_admit")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	// Build a batch of TD1E envelopes with a genuinely large inline TD1T
	// template definition (128 long field names => ~16.6 KiB TD1T record) so
	// the combined inline-template parse charge (~17 MiB) exceeds the 4 MiB
	// MaxInFlightBytes COW budget and admission rejects before parsing.
	var sb strings.Builder
	sb.WriteString(`{"_id":"big"`)
	fieldPad := strings.Repeat("k", 120)
	for f := 0; f < 128; f++ {
		fmt.Fprintf(&sb, `,"%s_%03d":1`, fieldPad, f)
	}
	sb.WriteByte('}')
	doc, err := EncodeTemplateV1DocumentJSON([]byte(sb.String()))
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	const batchCount = 32
	ids := make([][]byte, batchCount)
	docs := make([][]byte, batchCount)
	for i := 0; i < batchCount; i++ {
		ids[i] = []byte(fmt.Sprintf("big-%02d", i))
		docs[i] = doc
	}

	pre, err := prepareNativeBulkInsertPreimage(col.nativeJSON, col.name, ids, docs, false, false)
	if pre != nil {
		pre.Close()
		t.Fatal("expected nil preimage when template-v1 parse charge exceeds COW capacity")
	}
	if !errors.Is(err, memtable.ErrCOWCapacity) {
		t.Fatalf("prepareNativeBulkInsertPreimage err=%v want ErrCOWCapacity", err)
	}
}

func TestNativeBulkInsertPreimageTemplateV1LargeValuePayloadNotMischarged(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
	opts.MemtableMode = "cow_btree"
	limits := treedb.DefaultCOWMemtableLimits()
	limits.MaxTotalBytes = 32 << 20
	limits.MaxInFlightBytes = 16 << 20
	limits.MaxRetiredBytes = 32 << 20
	limits.MaxGenerationBytes = 8 << 20
	opts.COWMemtableLimits = limits
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer owner.Close()
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("backend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer mgr.Close()
	meta := &CollectionMeta{
		Name:    "tv1_val_payload",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("tv1_val_payload")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	// Seed the 2-field template first so preimage runs on the known-template fast path.
	bigPad := strings.Repeat("a", 8192)
	seedDoc, err := EncodeTemplateV1DocumentJSON([]byte(`{"_id":"seed","payload":"` + bigPad + `"}`))
	if err != nil {
		t.Fatalf("encode seed: %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("seed")}, [][]byte{seedDoc}); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	// Both TD1E envelopes with an 8 KiB value body (tiny 2-field TD1T header)
	// and TD1H hash-ref docs (zero inline templates) must fit comfortably inside
	// the 16 MiB MaxInFlightBytes budget (still ~2x smaller than the old ~31 MiB
	// charge, while covering the maintenance reservation + 16x retained-generation
	// slotted conversion bound).
	parsedSeed, err := parseTemplateV1InsertDocument(seedDoc, false)
	if err != nil {
		t.Fatalf("parse seed: %v", err)
	}
	hashOnlyDoc := seedDoc[parsedSeed.hashDocumentOffset:]

	for _, tc := range []struct {
		name string
		doc  []byte
	}{
		{name: "td1e_large_value_body", doc: seedDoc},
		{name: "td1h_hash_ref", doc: hashOnlyDoc},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const batchCount = 32
			ids := make([][]byte, batchCount)
			docs := make([][]byte, batchCount)
			for i := 0; i < batchCount; i++ {
				ids[i] = []byte(fmt.Sprintf("%s-%02d", tc.name, i))
				docs[i] = tc.doc
			}
			pre, err := prepareNativeBulkInsertPreimage(col.nativeJSON, col.name, ids, docs, false, false)
			if err != nil {
				t.Fatalf("prepareNativeBulkInsertPreimage(%s) err=%v want nil", tc.name, err)
			}
			if pre == nil {
				t.Fatalf("prepareNativeBulkInsertPreimage(%s) returned nil preimage", tc.name)
			}
			pre.Close()
		})
	}
}

func TestNativeBulkInsertTemplateV1ConcurrentExtra32Standalone(t *testing.T) {
	for _, tc := range []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "command_wal_relaxed", profile: treedb.ProfileCommandWALRelaxed},
		{name: "command_wal_durable", profile: treedb.ProfileCommandWALDurable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := treedb.OptionsFor(tc.profile, t.TempDir())
			opts.MemtableMode = "cow_btree"
			opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
			owner, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer owner.Close()
			backend, err := owner.NativeSemanticBackend()
			if err != nil {
				t.Fatalf("backend: %v", err)
			}
			mgr := NewCollectionManager(backend)
			defer mgr.Close()
			meta := &CollectionMeta{
				Name:    "tv1_extra32",
				Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
			}
			if _, err := mgr.CreateCollection(meta); err != nil {
				t.Fatalf("create: %v", err)
			}
			col, err := mgr.OpenCollection("tv1_extra32")
			if err != nil {
				t.Fatalf("open col: %v", err)
			}

			// Build an extra=32 (~1.2 KB) template-v1 document matching the 1MM benchmark shape.
			var sb strings.Builder
			sb.WriteString(`{"_id":"seed","seq":0,"bucket":0,"tag":"t0"`)
			valPad := strings.Repeat("v", 24)
			for f := 0; f < 32; f++ {
				fmt.Fprintf(&sb, `,"extra_%02d":"%s"`, f, valPad)
			}
			sb.WriteByte('}')
			tplDoc, err := EncodeTemplateV1DocumentJSON([]byte(sb.String()))
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			if _, err := col.InsertBatch([][]byte{[]byte("seed")}, [][]byte{tplDoc}); err != nil {
				t.Fatalf("seed insert: %v", err)
			}
			parsed, err := parseTemplateV1InsertDocument(tplDoc, false)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			hashDoc := tplDoc[parsed.hashDocumentOffset:]

			const (
				producers = 8
				batchSize = 2500
			)
			var wg sync.WaitGroup
			errs := make([]error, producers)
			for p := 0; p < producers; p++ {
				wg.Add(1)
				go func(pid int) {
					defer wg.Done()
					ids := make([][]byte, batchSize)
					docs := make([][]byte, batchSize)
					for i := 0; i < batchSize; i++ {
						ids[i] = []byte(fmt.Sprintf("p%02d-d%05d", pid, i))
						docs[i] = hashDoc
					}
					_, errs[pid] = col.InsertBatch(ids, docs)
				}(p)
			}
			wg.Wait()
			for p, err := range errs {
				if err != nil {
					t.Fatalf("producer %d InsertBatch failed: %v", p, err)
				}
			}
			for p := 0; p < producers; p++ {
				for _, idx := range []int{0, batchSize - 1} {
					id := []byte(fmt.Sprintf("p%02d-d%05d", p, idx))
					got, err := col.Get(id)
					if err != nil || len(got) == 0 {
						t.Fatalf("Get(%q) len=%d err=%v", id, len(got), err)
					}
				}
			}
		})
	}
}

func TestNativeTemplateConversionChargeCoversSlottedExpansion(t *testing.T) {
	var sb strings.Builder
	sb.WriteString(`{"_id":"bools"`)
	for f := 0; f < 128; f++ {
		fmt.Fprintf(&sb, `,"b%03d":true`, f)
	}
	sb.WriteByte('}')
	env, err := EncodeTemplateV1DocumentJSON([]byte(sb.String()))
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	parsed, err := parseTemplateV1InsertDocument(env, false)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	hashDoc := env[parsed.hashDocumentOffset:]
	charge, err := nativeTemplateConversionCharge([][]byte{hashDoc})
	if err != nil {
		t.Fatalf("nativeTemplateConversionCharge: %v", err)
	}
	// A 128-bool TD1H doc (~164 B) expands to ~392 B slotted plus ~1 KiB
	// temporary offsets; conversion charge must strictly cover all retained
	// arena generations (16x) + temporary offsets.
	minExpected := uint64(len(hashDoc))*16 + uint64(len(hashDoc))*uint64(unsafe.Sizeof(int(0)))
	if charge < minExpected {
		t.Fatalf("conversion charge=%d < minExpected=%d (hashDoc=%d B)", charge, minExpected, len(hashDoc))
	}

	// Wide-offset TD1H docs (> 0xFFFF/3 bytes, e.g. 70,000 1-byte fields) can
	// expand ~5x with 4-byte offsets and must receive the 32x retained bound.
	wideDoc := make([]byte, 70000)
	copy(wideDoc, "TD1H")
	wideCharge, err := nativeTemplateConversionCharge([][]byte{wideDoc})
	if err != nil {
		t.Fatalf("nativeTemplateConversionCharge(wide): %v", err)
	}
	wideMin := uint64(len(wideDoc))*32 + uint64(len(wideDoc))*uint64(unsafe.Sizeof(int(0)))
	if wideCharge < wideMin {
		t.Fatalf("wide conversion charge=%d < wideMin=%d", wideCharge, wideMin)
	}
}
