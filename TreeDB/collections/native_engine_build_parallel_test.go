package collections

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/batch"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/page"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestNativeEngineBuildParallelMaterializeDomainsColdAndWarmReopen7054(t *testing.T) {
	prevProcs := runtime.GOMAXPROCS(4)
	defer runtime.GOMAXPROCS(prevProcs)

	for _, outerLeaves := range []bool{false, true} {
		name := "pager_leaves"
		if outerLeaves {
			name = "outer_leaves"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
			opts.MemtableMode = "cow_btree"
			opts.IndexOuterLeavesInValueLog = outerLeaves
			opts.ValueLog.PointerThreshold = 256
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1

			const numIndexes = 12
			indexes := make([]IndexDefinition, numIndexes)
			for i := 0; i < numIndexes; i++ {
				indexes[i] = IndexDefinition{
					Name:      fmt.Sprintf("idx_%02d", i),
					Field:     fmt.Sprintf("f_%02d", i),
					ValueType: IndexValueString,
				}
			}

			openCollection := func(create bool) (*treedb.DB, *CollectionManager, *Collection) {
				t.Helper()
				owner, err := treedb.Open(opts)
				if err != nil {
					t.Fatalf("open treedb: %v", err)
				}
				backend, err := owner.NativeSemanticBackend()
				if err != nil {
					_ = owner.Close()
					t.Fatalf("native semantic backend: %v", err)
				}
				mgr := NewCollectionManager(backend)
				if create {
					if _, err := mgr.CreateCollection(&CollectionMeta{
						Name:    "docs_parallel_7054",
						Indexes: indexes,
						Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
					}); err != nil {
						_ = mgr.Close()
						_ = owner.Close()
						t.Fatalf("create collection: %v", err)
					}
				}
				col, err := mgr.OpenCollection("docs_parallel_7054")
				if err != nil {
					_ = mgr.Close()
					_ = owner.Close()
					t.Fatalf("open collection: %v", err)
				}
				return owner, mgr, col
			}

			makeDoc := func(i int, tag string, large bool) []byte {
				t.Helper()
				doc := make(bson.D, 0, numIndexes+2)
				doc = append(doc, bson.E{Key: "tag", Value: tag})
				if large {
					doc = append(doc, bson.E{Key: "payload", Value: string(bytes.Repeat([]byte(fmt.Sprintf("%s-%04d-", tag, i)), 64))})
				} else {
					doc = append(doc, bson.E{Key: "payload", Value: fmt.Sprintf("%s-%04d", tag, i)})
				}
				for idx := 0; idx < numIndexes; idx++ {
					doc = append(doc, bson.E{
						Key:   fmt.Sprintf("f_%02d", idx),
						Value: fmt.Sprintf("%s-k%02d-v%03d", tag, idx, i%7),
					})
				}
				raw, err := bson.Marshal(doc)
				if err != nil {
					t.Fatalf("marshal doc %d: %v", i, err)
				}
				return raw
			}

			owner, mgr, col := openCollection(true)
			closeAll := func() {
				if mgr != nil {
					if err := mgr.Close(); err != nil {
						t.Fatalf("close manager: %v", err)
					}
					mgr = nil
				}
				if owner != nil {
					if err := owner.Close(); err != nil {
						t.Fatalf("close owner: %v", err)
					}
					owner = nil
				}
			}
			defer func() {
				if mgr != nil {
					_ = mgr.Close()
				}
				if owner != nil {
					_ = owner.Close()
				}
			}()

			// Phase 1: cold-scan parallel materialization across primary + index_state + 12 secondary indexes.
			const coldCount = 320
			coldIDs := make([][]byte, coldCount)
			coldDocs := make([][]byte, coldCount)
			for i := 0; i < coldCount; i++ {
				coldIDs[i] = []byte(fmt.Sprintf("doc-%04d", i))
				coldDocs[i] = makeDoc(i, "cold", i%5 == 0)
			}
			if _, err := col.InsertBatch(coldIDs, coldDocs); err != nil {
				t.Fatalf("cold InsertBatch: %v", err)
			}
			if err := owner.Checkpoint(); err != nil {
				t.Fatalf("cold Checkpoint: %v", err)
			}

			// Phase 2: warm incremental-delta parallel materialization (updates + deletes + inserts).
			// Keep single-doc mutation count well below default 64 COW generations.
			for i := 0; i < 16; i++ {
				replacement := makeDoc(i, "warm", i%2 == 0)
				matched, modified, err := col.Update([]byte(fmt.Sprintf("doc-%04d", i)), func([]byte) ([]byte, bool, error) {
					return replacement, true, nil
				})
				if err != nil || !matched || !modified {
					t.Fatalf("warm Update %d: matched=%v modified=%v err=%v", i, matched, modified, err)
				}
			}
			for i := 16; i < 26; i++ {
				if err := col.Delete([]byte(fmt.Sprintf("doc-%04d", i))); err != nil {
					t.Fatalf("warm Delete %d: %v", i, err)
				}
			}
			const addCount = 120
			addIDs := make([][]byte, addCount)
			addDocs := make([][]byte, addCount)
			for i := 0; i < addCount; i++ {
				idNum := coldCount + i
				addIDs[i] = []byte(fmt.Sprintf("doc-%04d", idNum))
				addDocs[i] = makeDoc(idNum, "added", i%4 == 0)
			}
			if _, err := col.InsertBatch(addIDs, addDocs); err != nil {
				t.Fatalf("warm InsertBatch: %v", err)
			}
			if err := owner.Checkpoint(); err != nil {
				t.Fatalf("warm Checkpoint: %v", err)
			}
			closeAll()

			// Reopen and verify primary documents and ALL 12 secondary indexes.
			owner, mgr, col = openCollection(false)
			for i := 0; i < 16; i++ {
				got, err := col.Get([]byte(fmt.Sprintf("doc-%04d", i)))
				if err != nil {
					t.Fatalf("reopened Get updated doc-%04d: %v", i, err)
				}
				if !bytes.Equal(got, makeDoc(i, "warm", i%2 == 0)) {
					t.Fatalf("reopened updated doc-%04d payload mismatch", i)
				}
			}
			for i := 16; i < 26; i++ {
				got, err := col.Get([]byte(fmt.Sprintf("doc-%04d", i)))
				if err == nil && got != nil {
					t.Fatalf("reopened deleted doc-%04d still present", i)
				}
			}
			for i := 26; i < coldCount; i++ {
				got, err := col.Get([]byte(fmt.Sprintf("doc-%04d", i)))
				if err != nil {
					t.Fatalf("reopened Get cold doc-%04d: %v", i, err)
				}
				if !bytes.Equal(got, makeDoc(i, "cold", i%5 == 0)) {
					t.Fatalf("reopened cold doc-%04d payload mismatch", i)
				}
			}
			for i := coldCount; i < coldCount+addCount; i++ {
				got, err := col.Get([]byte(fmt.Sprintf("doc-%04d", i)))
				if err != nil {
					t.Fatalf("reopened Get added doc-%04d: %v", i, err)
				}
				if !bytes.Equal(got, makeDoc(i, "added", (i-coldCount)%4 == 0)) {
					t.Fatalf("reopened added doc-%04d payload mismatch", i)
				}
			}

			for idx := 0; idx < numIndexes; idx++ {
				idxName := fmt.Sprintf("idx_%02d", idx)
				// Warm-updated bucket 0: i in [0,16) with i%7 == 0 -> 0, 7, 14 (3 docs).
				gotWarm, err := col.FindByIndex(idxName, fmt.Sprintf("warm-k%02d-v%03d", idx, 0))
				if err != nil {
					t.Fatalf("reopened FindByIndex %s warm: %v", idxName, err)
				}
				if len(gotWarm) != 3 {
					t.Fatalf("reopened FindByIndex %s warm len=%d want 3", idxName, len(gotWarm))
				}
				// Deleted doc-0021 (21%7 == 0) must be absent from cold bucket 0.
				gotCold, err := col.FindByIndex(idxName, fmt.Sprintf("cold-k%02d-v%03d", idx, 0))
				if err != nil {
					t.Fatalf("reopened FindByIndex %s cold: %v", idxName, err)
				}
				for _, id := range gotCold {
					if string(id) == "doc-0021" {
						t.Fatalf("reopened FindByIndex %s returned deleted doc-0021", idxName)
					}
				}
				// Newly added bucket 0: i in [320,440) with i%7 == 0 -> 322..434 (17 docs).
				gotAdded, err := col.FindByIndex(idxName, fmt.Sprintf("added-k%02d-v%03d", idx, 0))
				if err != nil {
					t.Fatalf("reopened FindByIndex %s added: %v", idxName, err)
				}
				if len(gotAdded) != 17 {
					t.Fatalf("reopened FindByIndex %s added len=%d want 17", idxName, len(gotAdded))
				}
			}
			closeAll()
		})
	}
}

type parallel7054CoordinatedBuilder struct {
	*backenddb.RootPublicationBuildGroup
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
	barrier     chan struct{}
	release     chan struct{}
	highFailed  chan struct{}
	highOnce    sync.Once
	releaseOnce sync.Once
	lowTag      int
	highTag     int
	errLow      error
	errHigh     error
}

func (b *parallel7054CoordinatedBuilder) observeEnter() {
	cur := b.inFlight.Add(1)
	for {
		prev := b.maxInFlight.Load()
		if cur <= prev || b.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
}

func (b *parallel7054CoordinatedBuilder) BuildNativeOrderedRootColdScan(input backenddb.OrderedRootColdScanPublishInput) (uint64, error) {
	b.observeEnter()
	defer b.inFlight.Add(-1)

	// Peek first key to identify which domain index is executing.
	domainTag := -1
	wrapped := input
	wrapped.Scan = func(emit func(key, val []byte, ptr page.ValuePtr, flags byte, rev page.EntryRevision) error) error {
		return input.Scan(func(key, val []byte, ptr page.ValuePtr, flags byte, rev page.EntryRevision) error {
			if domainTag < 0 {
				domainTag = parseParallel7054DomainKey(string(key))
				select {
				case b.barrier <- struct{}{}:
				default:
				}
				<-b.release
				if domainTag == b.highTag {
					b.highOnce.Do(func() { close(b.highFailed) })
					return b.errHigh
				}
				if domainTag == b.lowTag {
					// Fail strictly AFTER the higher-index domain has already failed,
					// proving materializeDomains waits for all in-flight workers and
					// still picks the lowest-index error deterministically.
					<-b.highFailed
					return b.errLow
				}
			}
			return emit(key, val, ptr, flags, rev)
		})
	}
	return b.RootPublicationBuildGroup.BuildNativeOrderedRootColdScan(wrapped)
}

func (b *parallel7054CoordinatedBuilder) BuildNativeOrderedRoot(input backenddb.OrderedRootDeltaBatchPublishInput) (uint64, error) {
	b.observeEnter()
	defer b.inFlight.Add(-1)
	return b.RootPublicationBuildGroup.BuildNativeOrderedRoot(input)
}

func (b *parallel7054CoordinatedBuilder) BuildNativeSystemDelta(delta *batch.Batch) error {
	return b.RootPublicationBuildGroup.BuildNativeSystemDelta(delta)
}

func parseParallel7054DomainKey(key string) int {
	// Secondary index keys embed the field value "v-dXX-...": extract XX.
	idx := strings.Index(key, "p7054-idx")
	if idx >= 0 && idx+11 <= len(key) {
		var n int
		if _, err := fmt.Sscanf(key[idx+9:idx+11], "%d", &n); err == nil {
			return n
		}
	}
	return 99
}

func TestNativeEngineBuildParallelMaterializeDomainsErrorUnwindingAndDeterminism7054(t *testing.T) {
	prevProcs := runtime.GOMAXPROCS(4)
	defer runtime.GOMAXPROCS(prevProcs)

	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
	opts.MemtableMode = "cow_btree"
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1

	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open treedb: %v", err)
	}
	defer owner.Close()
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("native semantic backend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer mgr.Close()

	const numIndexes = 6
	indexes := make([]IndexDefinition, numIndexes)
	for i := 0; i < numIndexes; i++ {
		indexes[i] = IndexDefinition{
			Name:      fmt.Sprintf("idx_%02d", i),
			Field:     fmt.Sprintf("f_%02d", i),
			ValueType: IndexValueString,
		}
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "err_parallel_7054",
		Indexes: indexes,
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("err_parallel_7054")
	if err != nil {
		t.Fatalf("open collection: %v", err)
	}
	doc := make(bson.D, 0, numIndexes)
	for i := 0; i < numIndexes; i++ {
		doc = append(doc, bson.E{
			Key:   fmt.Sprintf("f_%02d", i),
			Value: fmt.Sprintf("p7054-idx%02d-row", i),
		})
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if _, err := col.Insert([]byte("doc-0"), raw); err != nil {
		t.Fatalf("insert: %v", err)
	}

	read, err := col.nativeJSON.Capture(col.name)
	if err != nil {
		t.Fatalf("capture: %v", err)
	}
	defer read.Close()

	// Prepare a real nativeEngineBuild from the captured engine version.
	captured := read.engine
	if captured == nil || captured.build != nil {
		t.Fatalf("unexpected captured engine build state: engine=%v", captured)
	}
	build, err := prepareNativeEngineBuild(captured)
	if err != nil {
		t.Fatalf("prepareNativeEngineBuild: %v", err)
	}
	defer func() {
		captured.build = nil
		if build.failure == nil {
			if done, ferr := build.finish(); ferr == nil {
				done.Complete()
			}
		}
	}()
	if len(build.domains) < 4 {
		t.Fatalf("expected >=4 domains, got %d", len(build.domains))
	}

	group, err := read.database.BeginRootPublicationBuildGroupFromSnapshot(read.capture.Snapshot())
	if err != nil {
		t.Fatalf("begin group: %v", err)
	}

	errLow := errors.New("parallel7054 lower-index failure")
	errHigh := errors.New("parallel7054 higher-index failure")

	// Find two distinct index domains in build.domains to fail concurrently.
	lowDomainIdx, highDomainIdx := -1, -1
	lowTag, highTag := -1, -1
	for i, d := range build.built {
		var tag int
		if _, scanErr := fmt.Sscanf(d.name, "index/idx_%d", &tag); scanErr == nil {
			if lowDomainIdx < 0 {
				lowDomainIdx = i
				lowTag = tag
			} else if highDomainIdx < 0 {
				highDomainIdx = i
				highTag = tag
				break
			}
		}
	}
	if lowDomainIdx < 0 || highDomainIdx < 0 || highDomainIdx >= 4 {
		_ = group.Close()
		t.Fatalf("failed to locate two index domains within initial worker batch: low=%d high=%d built=%+v", lowDomainIdx, highDomainIdx, build.built)
	}

	coord := &parallel7054CoordinatedBuilder{
		RootPublicationBuildGroup: group,
		barrier:                   make(chan struct{}, len(build.domains)),
		release:                   make(chan struct{}),
		highFailed:                make(chan struct{}),
		lowTag:                    lowTag,
		highTag:                   highTag,
		errLow:                    errLow,
		errHigh:                   errHigh,
	}

	doneCh := make(chan error, 1)
	go func() {
		doneCh <- build.materializeDomains(coord, captured.names)
	}()

	// Wait until all 4 initial workers (covering lowDomainIdx and highDomainIdx)
	// are concurrently inside BuildNativeOrderedRootColdScan.
	for i := 0; i < 4; i++ {
		<-coord.barrier
	}
	coord.releaseOnce.Do(func() { close(coord.release) })

	matErr := <-doneCh
	if matErr == nil {
		_ = group.Close()
		t.Fatal("expected materializeDomains to fail")
	}
	if inFlight := coord.inFlight.Load(); inFlight != 0 {
		_ = group.Close()
		t.Fatalf("materializeDomains returned with %d sibling workers still in flight", inFlight)
	}
	if maxInFlight := coord.maxInFlight.Load(); maxInFlight < 2 {
		_ = group.Close()
		t.Fatalf("expected >=2 concurrent workers, observed maxInFlight=%d", maxInFlight)
	}
	wantPrefix := fmt.Sprintf("native materialize domain index=%d", lowDomainIdx)
	if !strings.Contains(matErr.Error(), wantPrefix) || !errors.Is(matErr, errLow) {
		_ = group.Close()
		t.Fatalf("expected deterministic lowest-index error (%s / %v), got: %v", wantPrefix, errLow, matErr)
	}
	if build.failure != matErr {
		_ = group.Close()
		t.Fatalf("build.failure=%v want %v", build.failure, matErr)
	}
	if err := group.Close(); err != nil {
		t.Fatalf("group.Close after parallel error unwind: %v", err)
	}
}

func parallel7067SetupCollection(t *testing.T, colName string, numIndexes, coldDocs, warmDocs int, customizeOpts func(*treedb.Options)) (*treedb.DB, *CollectionManager, *Collection) {
	t.Helper()
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
	opts.MemtableMode = "cow_btree"
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	if customizeOpts != nil {
		customizeOpts(&opts)
	}

	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open treedb: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		t.Fatalf("native semantic backend: %v", err)
	}
	mgr := NewCollectionManager(backend)

	indexes := make([]IndexDefinition, numIndexes)
	for i := 0; i < numIndexes; i++ {
		indexes[i] = IndexDefinition{
			Name:      fmt.Sprintf("idx_%02d", i),
			Field:     fmt.Sprintf("f_%02d", i),
			ValueType: IndexValueString,
		}
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    colName,
		Indexes: indexes,
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
	}); err != nil {
		_ = mgr.Close()
		_ = owner.Close()
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		_ = mgr.Close()
		_ = owner.Close()
		t.Fatalf("open collection: %v", err)
	}

	insertBatch := func(prefix string, count int) {
		t.Helper()
		if count <= 0 {
			return
		}
		ids := make([][]byte, count)
		docs := make([][]byte, count)
		for i := 0; i < count; i++ {
			doc := make(bson.D, 0, numIndexes+1)
			doc = append(doc, bson.E{Key: "tag", Value: prefix})
			for idx := 0; idx < numIndexes; idx++ {
				doc = append(doc, bson.E{
					Key:   fmt.Sprintf("f_%02d", idx),
					Value: fmt.Sprintf("%s-k%02d-v%05d", prefix, idx, i),
				})
			}
			raw, err := bson.Marshal(doc)
			if err != nil {
				_ = mgr.Close()
				_ = owner.Close()
				t.Fatalf("marshal %s doc %d: %v", prefix, i, err)
			}
			ids[i] = []byte(fmt.Sprintf("%s-%05d", prefix, i))
			docs[i] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = mgr.Close()
			_ = owner.Close()
			t.Fatalf("%s InsertBatch: %v", prefix, err)
		}
	}

	if coldDocs > 0 {
		insertBatch("cold", coldDocs)
		if err := owner.Checkpoint(); err != nil {
			_ = mgr.Close()
			_ = owner.Close()
			t.Fatalf("cold Checkpoint: %v", err)
		}
		if err := backend.JoinNativeSemanticCleanupForTest(); err != nil {
			_ = mgr.Close()
			_ = owner.Close()
			t.Fatalf("join cold semantic cleanup: %v", err)
		}
		runtime.GC()
	}
	if warmDocs > 0 {
		insertBatch("warm", warmDocs)
		if err := backend.JoinNativeSemanticCleanupForTest(); err != nil {
			_ = mgr.Close()
			_ = owner.Close()
			t.Fatalf("join warm semantic cleanup: %v", err)
		}
	}
	return owner, mgr, col
}

type parallel7067DeltaObserverBuilder struct {
	*backenddb.RootPublicationBuildGroup
	mu                   sync.Mutex
	activeDeltas         map[*batch.Batch]int
	concurrentDeltaReuse bool
	deltaLens            []int
	inFlight             atomic.Int32
	maxInFlight          atomic.Int32
	barrierTarget        int32
	barrierCount         atomic.Int32
	barrierRelease       chan struct{}
	barrierOnce          sync.Once
	callCount            atomic.Int32
	failOnCall           int32
	failErr              error
}

func newParallel7067DeltaObserverBuilder(group *backenddb.RootPublicationBuildGroup, barrierTarget int32) *parallel7067DeltaObserverBuilder {
	return &parallel7067DeltaObserverBuilder{
		RootPublicationBuildGroup: group,
		activeDeltas:              make(map[*batch.Batch]int),
		barrierTarget:             barrierTarget,
		barrierRelease:            make(chan struct{}),
	}
}

func (b *parallel7067DeltaObserverBuilder) BuildNativeOrderedRoot(input backenddb.OrderedRootDeltaBatchPublishInput) (uint64, error) {
	cur := b.inFlight.Add(1)
	defer b.inFlight.Add(-1)
	for {
		prev := b.maxInFlight.Load()
		if cur <= prev || b.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}

	if b.barrierTarget > 0 {
		if entered := b.barrierCount.Add(1); entered <= b.barrierTarget {
			if entered == b.barrierTarget {
				b.barrierOnce.Do(func() { close(b.barrierRelease) })
			}
			<-b.barrierRelease
		}
	}

	b.mu.Lock()
	if input.Delta != nil {
		if b.activeDeltas[input.Delta] > 0 {
			b.concurrentDeltaReuse = true
		}
		b.activeDeltas[input.Delta]++
		b.deltaLens = append(b.deltaLens, input.Delta.Len())
	}
	b.mu.Unlock()
	if input.Delta != nil {
		defer func() {
			b.mu.Lock()
			b.activeDeltas[input.Delta]--
			b.mu.Unlock()
		}()
	}

	if b.failErr != nil && b.callCount.Add(1) == b.failOnCall {
		return 0, b.failErr
	}
	return b.RootPublicationBuildGroup.BuildNativeOrderedRoot(input)
}

func parallel7067ComputeBaseBuildBytes(t *testing.T, captured *nativeEngineVersion) uint64 {
	t.Helper()
	promise, _, domains, err := nativeHandoffCapacityForCompaction(captured, 0)
	if err != nil {
		t.Fatalf("nativeHandoffCapacityForCompaction: %v", err)
	}
	bytes, _, err := nativeEngineBuildCapacity(domains, captured.allocator.Limits().MaxSources, promise)
	if err != nil {
		t.Fatalf("nativeEngineBuildCapacity: %v", err)
	}
	keys, err := nativeEngineRootDescriptorKeyChargeForCompaction(captured, 0)
	if err != nil {
		t.Fatalf("nativeEngineRootDescriptorKeyChargeForCompaction: %v", err)
	}
	bytes += keys
	typedBytes, _, _, _, err := nativeTypedBuildCapacityForCompaction(captured, nil, 0)
	if err != nil {
		t.Fatalf("nativeTypedBuildCapacityForCompaction: %v", err)
	}
	bytes += typedBytes
	catalogBytes, err := nativeCatalogProjectionCapacity(captured)
	if err != nil {
		t.Fatalf("nativeCatalogProjectionCapacity: %v", err)
	}
	return bytes + catalogBytes
}

func parallel7067LeasePayloadBytes(t *testing.T, lease *memtable.COWExternalLease) uint64 {
	t.Helper()
	// ShrinkNativeBytes(0, probe) is a pure read-only check that succeeds iff
	// lease.charge >= probe + COWAllocationCharge(Sizeof(COWExternalLease{})).
	var lo uint64
	hi := uint64(1)
	for lease.ShrinkNativeBytes(0, hi) == nil {
		lo = hi
		if hi > ^uint64(0)/2 {
			t.Fatal("lease charge unexpectedly huge")
		}
		hi *= 2
	}
	for lo+1 < hi {
		mid := lo + (hi-lo)/2
		if lease.ShrinkNativeBytes(0, mid) == nil {
			lo = mid
		} else {
			hi = mid
		}
	}
	return lo
}

func parallel7067MaintenanceBudget(t *testing.T, alloc backenddb.NativeSemanticAllocator) *memtable.COWBudget {
	t.Helper()
	b, ok := alloc.(*memtable.COWBudget)
	if !ok || b == nil {
		t.Fatalf("expected *memtable.COWBudget maintenance allocator, got %T", alloc)
	}
	return b
}

func parallel7067MaintenanceFreeBytes(budget *memtable.COWBudget) uint64 {
	stats := budget.Stats()
	lim := budget.Limits()
	free := uint64(0)
	if stats.TotalBytes < lim.MaxTotalBytes {
		free = lim.MaxTotalBytes - stats.TotalBytes
	}
	if stats.ReservedBytes < lim.MaxInFlightBytes {
		if rem := lim.MaxInFlightBytes - stats.ReservedBytes; rem < free {
			free = rem
		}
	} else {
		free = 0
	}
	used := stats.HistoryBytes + stats.ReservedBytes + stats.DeferredBytes
	if used < lim.MaxRetiredBytes {
		if rem := lim.MaxRetiredBytes - used; rem < free {
			free = rem
		}
	} else {
		free = 0
	}
	return free
}

func TestNativeEngineBuildParallelWorkerDeltasBudgetAndFloor7067(t *testing.T) {
	t.Run("cold_single_source_skips_worker_deltas", func(t *testing.T) {
		prevProcs := runtime.GOMAXPROCS(4)
		defer runtime.GOMAXPROCS(prevProcs)

		// No checkpoint after cold insert -> baseRoot == 0 with 1 source per domain.
		owner, mgr, col := parallel7067SetupCollection(t, "cold_7067", 6, 0, 400, nil)
		defer owner.Close()
		defer mgr.Close()

		read, err := col.nativeJSON.Capture(col.name)
		if err != nil {
			t.Fatalf("capture: %v", err)
		}
		defer read.Close()
		captured := read.engine

		maxSource, deltaDomains := nativeEngineBuildMaxSourceEntries(captured, 0)
		if maxSource != 0 || deltaDomains != 0 {
			t.Fatalf("cold single-source maxSource=%d deltaDomains=%d want (0, 0)", maxSource, deltaDomains)
		}

		group, err := read.database.BeginRootPublicationBuildGroupFromSnapshot(read.capture.Snapshot())
		if err != nil {
			t.Fatalf("begin group: %v", err)
		}
		defer group.Close()

		build, err := prepareNativeEngineBuildAt(captured, nil, nil, group)
		if err != nil {
			t.Fatalf("prepareNativeEngineBuildAt: %v", err)
		}
		defer func() {
			captured.build = nil
			if build.failure == nil {
				if done, ferr := build.finish(); ferr == nil {
					done.Complete()
				}
			}
		}()

		if build.workerDeltas != nil || build.workerDeltaEntries != 0 || build.workerDeltasCharge != 0 {
			t.Fatalf("expected no workerDeltas on cold single-source build, got len=%d entries=%d charge=%d",
				len(build.workerDeltas), build.workerDeltaEntries, build.workerDeltasCharge)
		}
	})

	t.Run("warm_exact_count_charge_and_floor_restore", func(t *testing.T) {
		prevProcs := runtime.GOMAXPROCS(4)
		defer runtime.GOMAXPROCS(prevProcs)

		const warmDocs = 400
		owner, mgr, col := parallel7067SetupCollection(t, "warm_floor_7067", 6, 10, warmDocs, nil)
		defer owner.Close()
		defer mgr.Close()

		read, err := col.nativeJSON.Capture(col.name)
		if err != nil {
			t.Fatalf("capture: %v", err)
		}
		defer read.Close()
		captured := read.engine

		maxSource, deltaDomains := nativeEngineBuildMaxSourceEntries(captured, 0)
		if maxSource != warmDocs {
			t.Fatalf("maxSource=%d want %d", maxSource, warmDocs)
		}
		if deltaDomains < 7 {
			t.Fatalf("deltaDomains=%d want >= 7", deltaDomains)
		}

		group, err := read.database.BeginRootPublicationBuildGroupFromSnapshot(read.capture.Snapshot())
		if err != nil {
			t.Fatalf("begin group: %v", err)
		}
		defer group.Close()
		if !group.SupportsConcurrentNativeOrderedRootBuilds() {
			t.Fatal("expected group to support concurrent native ordered root builds")
		}

		build, err := prepareNativeEngineBuildAt(captured, nil, nil, group)
		if err != nil {
			t.Fatalf("prepareNativeEngineBuildAt: %v", err)
		}
		defer func() {
			captured.build = nil
			if build.failure == nil {
				if done, ferr := build.finish(); ferr == nil {
					done.Complete()
				}
			}
		}()

		wantWorkers := min(deltaDomains, 4)
		if len(build.workerDeltas) != wantWorkers {
			t.Fatalf("len(workerDeltas)=%d want %d", len(build.workerDeltas), wantWorkers)
		}
		for i, d := range build.workerDeltas {
			if d == nil {
				t.Fatalf("workerDeltas[%d] is nil", i)
			}
		}
		if build.workerDeltaEntries != warmDocs {
			t.Fatalf("workerDeltaEntries=%d want %d", build.workerDeltaEntries, warmDocs)
		}
		wantCharge, ok := nativeWorkerDeltasCharge(wantWorkers, warmDocs)
		if !ok || wantCharge == 0 {
			t.Fatalf("nativeWorkerDeltasCharge(%d, %d) failed", wantWorkers, warmDocs)
		}
		if build.workerDeltasCharge != wantCharge {
			t.Fatalf("workerDeltasCharge=%d want %d", build.workerDeltasCharge, wantCharge)
		}

		maintBudget := parallel7067MaintenanceBudget(t, captured.maintenance)
		floorBefore := build.allocation.floor
		parentPayloadBefore := parallel7067LeasePayloadBytes(t, build.allocation.parent)
		_, refundsBefore := maintBudget.MaintenanceUsage()

		if err := build.materializeDomains(group, captured.names); err != nil {
			t.Fatalf("materializeDomains: %v", err)
		}

		if build.workerDeltas != nil || build.workerDeltaEntries != 0 || build.workerDeltasCharge != 0 {
			t.Fatalf("post-materialize workerDeltas not cleared: len=%d entries=%d charge=%d",
				len(build.workerDeltas), build.workerDeltaEntries, build.workerDeltasCharge)
		}
		if got := build.allocation.floor; got != floorBefore-wantCharge {
			t.Fatalf("allocation.floor=%d want %d (before=%d charge=%d)", got, floorBefore-wantCharge, floorBefore, wantCharge)
		}
		if got := parallel7067LeasePayloadBytes(t, build.allocation.parent); got != parentPayloadBefore-wantCharge {
			t.Fatalf("allocation.parent payload=%d want %d (before=%d charge=%d)", got, parentPayloadBefore-wantCharge, parentPayloadBefore, wantCharge)
		}
		if _, refundsAfter := maintBudget.MaintenanceUsage(); refundsAfter <= refundsBefore {
			t.Fatalf("expected maintenance refund counter to advance: before=%d after=%d", refundsBefore, refundsAfter)
		}
	})

	t.Run("warm_parallel_failure_preserves_failed_ledger", func(t *testing.T) {
		prevProcs := runtime.GOMAXPROCS(4)
		defer runtime.GOMAXPROCS(prevProcs)

		const warmDocs = 400
		owner, mgr, col := parallel7067SetupCollection(t, "warm_fail_7067", 6, 10, warmDocs, nil)
		defer owner.Close()
		defer mgr.Close()

		read, err := col.nativeJSON.Capture(col.name)
		if err != nil {
			t.Fatalf("capture: %v", err)
		}
		defer read.Close()
		captured := read.engine

		group, err := read.database.BeginRootPublicationBuildGroupFromSnapshot(read.capture.Snapshot())
		if err != nil {
			t.Fatalf("begin group: %v", err)
		}
		defer group.Close()

		build, err := prepareNativeEngineBuildAt(captured, nil, nil, group)
		if err != nil {
			t.Fatalf("prepareNativeEngineBuildAt: %v", err)
		}
		defer func() {
			captured.build = nil
		}()

		wantWorkers := len(build.workerDeltas)
		wantEntries := build.workerDeltaEntries
		wantCharge := build.workerDeltasCharge
		floorBefore := build.allocation.floor
		parentPayloadBefore := parallel7067LeasePayloadBytes(t, build.allocation.parent)
		if wantWorkers != 4 || wantEntries != warmDocs || wantCharge == 0 {
			t.Fatalf("unexpected prepared workerDeltas: workers=%d entries=%d charge=%d", wantWorkers, wantEntries, wantCharge)
		}

		observer := newParallel7067DeltaObserverBuilder(group, 4)
		observer.failOnCall = 2
		observer.failErr = errors.New("parallel7067 injected warm domain failure")

		matErr := build.materializeDomains(observer, captured.names)
		if !errors.Is(matErr, observer.failErr) {
			t.Fatalf("materializeDomains err=%v want %v", matErr, observer.failErr)
		}
		if build.failure != matErr {
			t.Fatalf("build.failure=%v want %v", build.failure, matErr)
		}
		// Critical failed-ledger invariant: never close workerDeltas or shrink parent on failure.
		if len(build.workerDeltas) != wantWorkers || build.workerDeltaEntries != wantEntries || build.workerDeltasCharge != wantCharge {
			t.Fatalf("failed ledger mutated workerDeltas: len=%d entries=%d charge=%d want (%d, %d, %d)",
				len(build.workerDeltas), build.workerDeltaEntries, build.workerDeltasCharge, wantWorkers, wantEntries, wantCharge)
		}
		if build.allocation.floor != floorBefore {
			t.Fatalf("failed ledger shrank allocation.floor=%d want %d", build.allocation.floor, floorBefore)
		}
		if got := parallel7067LeasePayloadBytes(t, build.allocation.parent); got != parentPayloadBefore {
			t.Fatalf("failed ledger shrank allocation.parent payload=%d want %d", got, parentPayloadBefore)
		}
	})

	t.Run("overflow_charge_guards", func(t *testing.T) {
		if _, ok := nativeWorkerDeltasCharge(0, 512); ok {
			t.Fatal("expected workers=0 to fail charge guard")
		}
		if _, ok := nativeWorkerDeltasCharge(4, 0); ok {
			t.Fatal("expected entries=0 to fail charge guard")
		}
		if _, ok := nativeWorkerDeltasCharge(1, math.MaxInt); ok {
			t.Fatal("expected entries=MaxInt to fail overflow guard")
		}
		if _, ok := nativeWorkerDeltasCharge(math.MaxInt, 512); ok {
			t.Fatal("expected workers=MaxInt to fail overflow guard")
		}
	})
}

func TestNativeEngineBuildParallelOrderedRootReceivesLargeDelta7067(t *testing.T) {
	prevProcs := runtime.GOMAXPROCS(4)
	defer runtime.GOMAXPROCS(prevProcs)

	const warmDocs = 600
	owner, mgr, col := parallel7067SetupCollection(t, "warm_large_delta_7067", 6, 10, warmDocs, nil)
	defer owner.Close()
	defer mgr.Close()

	read, err := col.nativeJSON.Capture(col.name)
	if err != nil {
		t.Fatalf("capture: %v", err)
	}
	defer read.Close()
	captured := read.engine

	_, deltaDomains := nativeEngineBuildMaxSourceEntries(captured, 0)
	group, err := read.database.BeginRootPublicationBuildGroupFromSnapshot(read.capture.Snapshot())
	if err != nil {
		t.Fatalf("begin group: %v", err)
	}
	defer group.Close()

	build, err := prepareNativeEngineBuildAt(captured, nil, nil, group)
	if err != nil {
		t.Fatalf("prepareNativeEngineBuildAt: %v", err)
	}
	defer func() {
		captured.build = nil
		if build.failure == nil {
			if done, ferr := build.finish(); ferr == nil {
				done.Complete()
			}
		}
	}()

	observer := newParallel7067DeltaObserverBuilder(group, 4)
	if err := build.materializeDomains(observer, captured.names); err != nil {
		t.Fatalf("materializeDomains: %v", err)
	}

	if maxInFlight := observer.maxInFlight.Load(); maxInFlight < 4 {
		t.Fatalf("expected >= 4 concurrent workers, observed maxInFlight=%d", maxInFlight)
	}
	if observer.concurrentDeltaReuse {
		t.Fatal("observed concurrent reuse of the same *batch.Batch across parallel workers")
	}
	if len(observer.deltaLens) != deltaDomains {
		t.Fatalf("observed %d BuildNativeOrderedRoot calls, want exactly %d (one large batch per warm domain): lens=%v",
			len(observer.deltaLens), deltaDomains, observer.deltaLens)
	}
	for i, n := range observer.deltaLens {
		if n <= nativeBuildBatchEntries {
			t.Fatalf("call %d received %d entries (<= %d fallback); lens=%v", i, n, nativeBuildBatchEntries, observer.deltaLens)
		}
		if n != warmDocs {
			t.Fatalf("call %d received %d entries, want %d", i, n, warmDocs)
		}
	}
}

func TestNativeEngineBuildParallelGOMAXPROCSIncreaseFallback7067(t *testing.T) {
	prevProcs := runtime.GOMAXPROCS(2)
	defer runtime.GOMAXPROCS(prevProcs)

	const warmDocs = 400
	owner, mgr, col := parallel7067SetupCollection(t, "warm_procs_drift_7067", 8, 10, warmDocs, nil)
	defer owner.Close()
	defer mgr.Close()

	read, err := col.nativeJSON.Capture(col.name)
	if err != nil {
		t.Fatalf("capture: %v", err)
	}
	defer read.Close()
	captured := read.engine

	group, err := read.database.BeginRootPublicationBuildGroupFromSnapshot(read.capture.Snapshot())
	if err != nil {
		t.Fatalf("begin group: %v", err)
	}
	defer group.Close()

	// Prepare while GOMAXPROCS == 2 -> only 2 workerDeltas are allocated.
	build, err := prepareNativeEngineBuildAt(captured, nil, nil, group)
	if err != nil {
		t.Fatalf("prepareNativeEngineBuildAt: %v", err)
	}
	defer func() {
		captured.build = nil
		if build.failure == nil {
			if done, ferr := build.finish(); ferr == nil {
				done.Complete()
			}
		}
	}()

	if len(build.workerDeltas) != 2 || build.workerDeltaEntries != warmDocs {
		t.Fatalf("prepared workerDeltas len=%d entries=%d want (2, %d)", len(build.workerDeltas), build.workerDeltaEntries, warmDocs)
	}
	wantCharge := build.workerDeltasCharge
	floorBefore := build.allocation.floor

	// Increase GOMAXPROCS before materializeDomains so workers > len(build.workerDeltas).
	runtime.GOMAXPROCS(6)

	observer := newParallel7067DeltaObserverBuilder(group, 6)
	if err := build.materializeDomains(observer, captured.names); err != nil {
		t.Fatalf("materializeDomains after GOMAXPROCS increase: %v", err)
	}

	if observer.concurrentDeltaReuse {
		t.Fatal("observed concurrent reuse of the same *batch.Batch across parallel workers")
	}
	if maxInFlight := observer.maxInFlight.Load(); maxInFlight < 6 {
		t.Fatalf("expected 6 concurrent workers after GOMAXPROCS increase, got maxInFlight=%d", maxInFlight)
	}
	largeCalls := 0
	fallbackCalls := 0
	for _, n := range observer.deltaLens {
		if n > nativeBuildBatchEntries {
			largeCalls++
		} else {
			fallbackCalls++
		}
	}
	if largeCalls == 0 || fallbackCalls == 0 {
		t.Fatalf("expected both large (>%d) and fallback (<=%d) calls after GOMAXPROCS drift, got large=%d fallback=%d lens=%v",
			nativeBuildBatchEntries, nativeBuildBatchEntries, largeCalls, fallbackCalls, observer.deltaLens)
	}
	if build.workerDeltas != nil || build.workerDeltasCharge != 0 || build.allocation.floor != floorBefore-wantCharge {
		t.Fatalf("post-materialize cleanup mismatch: len=%d charge=%d floor=%d want floor=%d",
			len(build.workerDeltas), build.workerDeltasCharge, build.allocation.floor, floorBefore-wantCharge)
	}
}

func TestNativeEngineBuildParallelTightBudgetHalvingBackoff7067(t *testing.T) {
	leaseHeader := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(memtable.COWExternalLease{})))

	t.Run("halved_multi_worker", func(t *testing.T) {
		prevProcs := runtime.GOMAXPROCS(4)
		defer runtime.GOMAXPROCS(prevProcs)

		const warmDocs = 1600
		owner, mgr, col := parallel7067SetupCollection(t, "tight_half_7067", 6, 10, warmDocs, nil)
		defer owner.Close()
		defer mgr.Close()

		read, err := col.nativeJSON.Capture(col.name)
		if err != nil {
			t.Fatalf("capture: %v", err)
		}
		defer read.Close()
		captured := read.engine

		group, err := read.database.BeginRootPublicationBuildGroupFromSnapshot(read.capture.Snapshot())
		if err != nil {
			t.Fatalf("begin group: %v", err)
		}
		defer group.Close()

		entrySize := uint64(unsafe.Sizeof(batch.Entry{}))
		totalBudgetEntries := (captured.maintenance.Limits().MaxInFlightBytes / 8) / entrySize
		initialEntries := int(min(uint64(warmDocs), uint64(nativeBuildMaxBatchEntries), totalBudgetEntries/4))
		halvedEntries := initialEntries / 2
		if halvedEntries <= nativeBuildBatchEntries {
			t.Fatalf("initialEntries=%d too small to test halving backoff", initialEntries)
		}

		baseBytes := parallel7067ComputeBaseBuildBytes(t, captured)
		chargeFull, okFull := nativeWorkerDeltasCharge(4, initialEntries)
		chargeHalf, okHalf := nativeWorkerDeltasCharge(4, halvedEntries)
		if !okFull || !okHalf {
			t.Fatal("failed to compute worker delta charges")
		}
		needHalf := memtable.COWAllocationCharge(baseBytes+chargeHalf) + leaseHeader
		needFull := memtable.COWAllocationCharge(baseBytes+chargeFull) + leaseHeader
		if needHalf+16<<10 >= needFull {
			t.Fatalf("unexpectedly tight gap between halved (%d) and full (%d) charges", needHalf, needFull)
		}
		maintBudget := parallel7067MaintenanceBudget(t, captured.maintenance)
		if err := read.database.JoinNativeSemanticCleanupForTest(); err != nil {
			t.Fatalf("join semantic cleanup before filler: %v", err)
		}
		desiredHeadroom := needHalf + (16 << 10)
		free := parallel7067MaintenanceFreeBytes(maintBudget)
		if free <= desiredHeadroom+leaseHeader {
			t.Fatalf("insufficient maintenance free bytes (%d) for test setup (need > %d)", free, desiredHeadroom+leaseHeader)
		}
		filler, err := maintBudget.AcquireExternal(free - desiredHeadroom - leaseHeader)
		if err != nil {
			t.Fatalf("acquire filler lease: %v", err)
		}
		defer filler.Close()

		build, err := prepareNativeEngineBuildAt(captured, nil, nil, group)
		filler.Close()
		if err != nil {
			t.Fatalf("prepareNativeEngineBuildAt with halving backoff: %v", err)
		}
		defer func() {
			captured.build = nil
			if build.failure == nil {
				if done, ferr := build.finish(); ferr == nil {
					done.Complete()
				}
			}
		}()

		if len(build.workerDeltas) != 4 {
			t.Fatalf("len(workerDeltas)=%d want 4", len(build.workerDeltas))
		}
		if build.workerDeltaEntries != halvedEntries {
			t.Fatalf("workerDeltaEntries=%d want %d (halved from %d)", build.workerDeltaEntries, halvedEntries, initialEntries)
		}
		if build.workerDeltasCharge != chargeHalf {
			t.Fatalf("workerDeltasCharge=%d want %d", build.workerDeltasCharge, chargeHalf)
		}

		observer := newParallel7067DeltaObserverBuilder(group, 4)
		if err := build.materializeDomains(observer, captured.names); err != nil {
			t.Fatalf("materializeDomains after halving backoff: %v", err)
		}
		maxSeen := 0
		for _, n := range observer.deltaLens {
			if n > maxSeen {
				maxSeen = n
			}
		}
		if maxSeen != halvedEntries {
			t.Fatalf("max observed Delta.Len()=%d want %d", maxSeen, halvedEntries)
		}
	})

	t.Run("full_backoff_to_nil_worker_deltas", func(t *testing.T) {
		prevProcs := runtime.GOMAXPROCS(4)
		defer runtime.GOMAXPROCS(prevProcs)

		const warmDocs = 1600
		owner, mgr, col := parallel7067SetupCollection(t, "tight_zero_7067", 6, 10, warmDocs, nil)
		defer owner.Close()
		defer mgr.Close()

		read, err := col.nativeJSON.Capture(col.name)
		if err != nil {
			t.Fatalf("capture: %v", err)
		}
		defer read.Close()
		captured := read.engine

		group, err := read.database.BeginRootPublicationBuildGroupFromSnapshot(read.capture.Snapshot())
		if err != nil {
			t.Fatalf("begin group: %v", err)
		}
		defer group.Close()

		baseBytes := parallel7067ComputeBaseBuildBytes(t, captured)
		chargeMin, ok := nativeWorkerDeltasCharge(4, nativeBuildBatchEntries+1)
		if !ok {
			t.Fatal("failed to compute minimum worker delta charge")
		}
		needBase := memtable.COWAllocationCharge(baseBytes) + leaseHeader
		needMin := memtable.COWAllocationCharge(baseBytes+chargeMin) + leaseHeader
		if needBase+16<<10 >= needMin {
			t.Fatalf("unexpectedly tight gap between base (%d) and min worker deltas (%d)", needBase, needMin)
		}
		maintBudget := parallel7067MaintenanceBudget(t, captured.maintenance)
		if err := read.database.JoinNativeSemanticCleanupForTest(); err != nil {
			t.Fatalf("join semantic cleanup before filler: %v", err)
		}
		desiredHeadroom := needBase + (16 << 10)
		free := parallel7067MaintenanceFreeBytes(maintBudget)
		if free <= desiredHeadroom+leaseHeader {
			t.Fatalf("insufficient maintenance free bytes (%d) for test setup (need > %d)", free, desiredHeadroom+leaseHeader)
		}
		filler, err := maintBudget.AcquireExternal(free - desiredHeadroom - leaseHeader)
		if err != nil {
			t.Fatalf("acquire filler lease: %v", err)
		}
		defer filler.Close()

		build, err := prepareNativeEngineBuildAt(captured, nil, nil, group)
		filler.Close()
		if err != nil {
			t.Fatalf("prepareNativeEngineBuildAt with full backoff: %v", err)
		}
		defer func() {
			captured.build = nil
			if build.failure == nil {
				if done, ferr := build.finish(); ferr == nil {
					done.Complete()
				}
			}
		}()

		if build.workerDeltas != nil || build.workerDeltaEntries != 0 || build.workerDeltasCharge != 0 {
			t.Fatalf("expected full backoff to nil workerDeltas, got len=%d entries=%d charge=%d",
				len(build.workerDeltas), build.workerDeltaEntries, build.workerDeltasCharge)
		}

		observer := newParallel7067DeltaObserverBuilder(group, 4)
		if err := build.materializeDomains(observer, captured.names); err != nil {
			t.Fatalf("materializeDomains after full backoff: %v", err)
		}
		if len(observer.deltaLens) == 0 {
			t.Fatal("expected BuildNativeOrderedRoot calls during fallback materialization")
		}
		for i, n := range observer.deltaLens {
			if n > nativeBuildBatchEntries {
				t.Fatalf("call %d observed %d entries (> %d) despite full backoff to nil", i, n, nativeBuildBatchEntries)
			}
		}
	})
}
