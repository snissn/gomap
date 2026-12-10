package collections

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/batch"
	backenddb "github.com/snissn/gomap/TreeDB/db"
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
