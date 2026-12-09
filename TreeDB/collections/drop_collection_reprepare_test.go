package collections

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
)

func TestNativeDropCollection_ConcurrentBackgroundFlushAndWrites_NoBasisMismatch(t *testing.T) {
	for _, tc := range []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "command_wal_durable", profile: treedb.ProfileCommandWALDurable},
		{name: "no_wal_fast", profile: treedb.ProfileNoWALFast},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := treedb.OptionsFor(tc.profile, t.TempDir())
			opts.MemtableMode = "cow_btree"
			opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1

			owner, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("open treedb: %v", err)
			}
			defer func() {
				if err := owner.Close(); err != nil {
					t.Errorf("close treedb: %v", err)
				}
			}()

			backend, err := owner.NativeSemanticBackend()
			if err != nil {
				t.Fatalf("NativeSemanticBackend: %v", err)
			}
			mgr := NewCollectionManager(backend)
			defer func() {
				if err := mgr.Close(); err != nil {
					t.Errorf("close mgr: %v", err)
				}
			}()

			peerMeta := &CollectionMeta{
				Name:    "app.peer",
				Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
			}
			if _, err := mgr.CreateCollection(peerMeta); err != nil {
				t.Fatalf("CreateCollection(peer): %v", err)
			}
			peerCol, err := mgr.OpenCollection("app.peer")
			if err != nil {
				t.Fatalf("OpenCollection(peer): %v", err)
			}

			var stop atomic.Bool
			var wg sync.WaitGroup
			errCh := make(chan error, 4)

			// Concurrent writer advancing semanticRootSet on a peer collection.
			wg.Add(1)
			go func() {
				defer wg.Done()
				var enc TemplateV1Encoder
				for i := 0; !stop.Load(); i++ {
					doc, encErr := enc.EncodeDocument([]string{"v"}, []any{int64(i)})
					if encErr != nil {
						errCh <- encErr
						return
					}
					id := []byte(fmt.Sprintf("peer-%08d", i))
					if _, insErr := peerCol.InsertBatchFromWire([][]byte{id}, [][]byte{doc}); insErr != nil {
						if errors.Is(insErr, memtable.ErrCOWCapacity) {
							time.Sleep(2 * time.Millisecond)
							continue
						}
						errCh <- insErr
						return
					}
					time.Sleep(time.Millisecond)
				}
			}()

			// Concurrent checkpoint advancing physical root basis.
			wg.Add(1)
			go func() {
				defer wg.Done()
				for !stop.Load() {
					if cpErr := owner.Checkpoint(); cpErr != nil {
						errCh <- cpErr
						return
					}
					time.Sleep(2 * time.Millisecond)
				}
			}()

			scratchMeta := &CollectionMeta{
				Name:    "app.drop_scratch",
				Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
			}
			seedIDs := make([][]byte, 16)
			seedDocs := make([][]byte, 16)
			for j := range seedIDs {
				id := fmt.Sprintf("%d", j)
				seedIDs[j] = []byte(id)
				var enc TemplateV1Encoder
				doc, encErr := enc.EncodeDocument([]string{"_id", "v"}, []any{id, "drop-test"})
				if encErr != nil {
					t.Fatalf("EncodeDocument: %v", encErr)
				}
				seedDocs[j] = doc
			}

			const iterations = 64
			for i := 0; i < iterations; i++ {
				if _, err := mgr.CreateCollection(scratchMeta); err != nil {
					stop.Store(true)
					wg.Wait()
					t.Fatalf("iter %d CreateCollection: %v", i, err)
				}
				col, err := mgr.OpenCollection(scratchMeta.Name)
				if err != nil {
					stop.Store(true)
					wg.Wait()
					t.Fatalf("iter %d OpenCollection: %v", i, err)
				}
				if err := col.NativewireInsertBatchNoResultIDs(seedIDs, seedDocs, false); err != nil {
					stop.Store(true)
					wg.Wait()
					t.Fatalf("iter %d NativewireInsertBatchNoResultIDs: %v", i, err)
				}
				dropped, err := mgr.DropCollection(scratchMeta.Name)
				if err != nil {
					stop.Store(true)
					wg.Wait()
					t.Fatalf("iter %d DropCollection failed (want nil, no ErrRootPublicationBasisMismatch): %v", i, err)
				}
				if !dropped {
					stop.Store(true)
					wg.Wait()
					t.Fatalf("iter %d DropCollection returned dropped=false", i)
				}
			}

			stop.Store(true)
			wg.Wait()
			close(errCh)
			for bgErr := range errCh {
				if bgErr != nil {
					t.Fatalf("background worker error: %v", bgErr)
				}
			}
		})
	}
}

func TestNativeJSONTxn_PrePublicationCommitNativeCOWCapacityWrappedAsMutationNotAccepted(t *testing.T) {
	const indexCount = 4
	indexes := make([]IndexDefinition, 0, indexCount)
	fieldNames := make([]string, 0, indexCount)
	for k := 0; k < indexCount; k++ {
		field := fmt.Sprintf("f%02d", k)
		fieldNames = append(fieldNames, field)
		indexes = append(indexes, IndexDefinition{
			Name:      field + "_1",
			Field:     field,
			ValueType: IndexValueString,
		})
	}

	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, t.TempDir())
	opts.MemtableMode = "cow_btree"
	limits := treedb.StandaloneCOWMemtableLimits()
	limits.MaxInFlightBytes = 8 << 20
	limits.MaxGenerationBytes = 16 << 20
	limits.MaxTotalBytes = 64 << 20
	limits.MaxRetiredBytes = 64 << 20
	opts.COWMemtableLimits = limits
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1

	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open treedb: %v", err)
	}
	defer func() {
		if err := owner.Close(); err != nil {
			t.Errorf("close treedb: %v", err)
		}
	}()

	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer func() {
		if err := mgr.Close(); err != nil {
			t.Errorf("close mgr: %v", err)
		}
	}()

	meta := &CollectionMeta{
		Name:    "docs",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
		Indexes: indexes,
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	var enc TemplateV1Encoder
	makeDoc := func(i int) []byte {
		vals := make([]any, len(fieldNames))
		for k := range fieldNames {
			vals[k] = fmt.Sprintf("val-%02d-%06d-padding-payload", k, i)
		}
		raw, encErr := enc.EncodeDocument(fieldNames, vals)
		if encErr != nil {
			t.Fatalf("EncodeDocument: %v", encErr)
		}
		return raw
	}

	// Seed 1 document so template-v1 learns its template.
	if _, err := col.InsertBatchFromWire([][]byte{[]byte("seed-0")}, [][]byte{makeDoc(0)}); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	// Push oversized batches against the tight 2 MiB MaxInFlightBytes /
	// 8 MiB MaxTotalBytes COW budget until COW capacity is exceeded
	// pre-publication (during preimage, staging, or CommitNative
	// PrepareNativePublication). Every resulting ErrCOWCapacity must carry
	// ErrMutationNotAccepted so nativewire chunks it instead of returning
	// code 17 (ErrInternal).
	const batchDocs = 8000
	var gotErr error
	for round := 0; round < 32 && gotErr == nil; round++ {
		ids := make([][]byte, batchDocs)
		docs := make([][]byte, batchDocs)
		base := round * batchDocs
		for i := 0; i < batchDocs; i++ {
			ids[i] = []byte(fmt.Sprintf("doc-%08d", base+i))
			docs[i] = makeDoc(base + i + 1)
		}
		gotErr = col.NativewireInsertBatchNoResultIDs(ids, docs, false)
	}
	err = gotErr
	if err == nil {
		t.Fatalf("expected memtable.ErrCOWCapacity under tight COW budget, got nil")
	}
	if !errors.Is(err, memtable.ErrCOWCapacity) {
		t.Fatalf("expected errors.Is(err, memtable.ErrCOWCapacity), got %v", err)
	}
	if !errors.Is(err, ErrMutationNotAccepted) {
		t.Fatalf("pre-publication ErrCOWCapacity must wrap ErrMutationNotAccepted (prevents nativewire code 17), got %v", err)
	}
	if errors.Is(err, ErrCommitAmbiguous) || backenddb.CommitPublicationAccepted(err) {
		t.Fatalf("pre-publication ErrCOWCapacity must not be marked ambiguous/accepted, got %v", err)
	}
}

func TestNativeDropCollection_TransientCOWCapacityRetriesAndSucceeds(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1

	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open treedb: %v", err)
	}
	defer func() {
		if err := owner.Close(); err != nil {
			t.Errorf("close treedb: %v", err)
		}
	}()

	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer func() {
		if err := mgr.Close(); err != nil {
			t.Errorf("close mgr: %v", err)
		}
	}()

	meta := &CollectionMeta{
		Name:    "app.transient_cow_drop",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	capture, err := backend.CaptureNativeSemanticState()
	if err != nil {
		t.Fatalf("CaptureNativeSemanticState: %v", err)
	}
	budget, ok := capture.NativeAllocator().(*memtable.COWBudget)
	if !ok {
		_ = capture.Close()
		t.Fatalf("unexpected native allocator type %T", capture.NativeAllocator())
	}
	if err := capture.Close(); err != nil {
		t.Fatalf("capture.Close: %v", err)
	}

	blocker, err := budget.AcquireExternal(0)
	if err != nil {
		t.Fatalf("AcquireExternal: %v", err)
	}
	if err := blocker.Resize(budget.Limits().MaxInFlightBytes - budget.Stats().ReservedBytes); err != nil {
		blocker.Close()
		t.Fatalf("Resize blocker: %v", err)
	}

	var releaseWG sync.WaitGroup
	releaseWG.Add(1)
	go func() {
		defer releaseWG.Done()
		time.Sleep(10 * time.Millisecond)
		blocker.Close()
	}()

	dropped, err := mgr.DropCollection(meta.Name)
	releaseWG.Wait()
	if err != nil {
		t.Fatalf("DropCollection under transient COW pressure failed: %v", err)
	}
	if !dropped {
		t.Fatalf("DropCollection returned dropped=false, want true")
	}

	droppedAgain, err := mgr.DropCollection(meta.Name)
	if err != nil || droppedAgain {
		t.Fatalf("second DropCollection=(%v, %v), want (false, nil)", droppedAgain, err)
	}
}

func TestNativeDropCollection_ExhaustedCOWCapacityWrappedAsMutationNotAccepted(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1

	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open treedb: %v", err)
	}
	defer func() {
		if err := owner.Close(); err != nil {
			t.Errorf("close treedb: %v", err)
		}
	}()

	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer func() {
		if err := mgr.Close(); err != nil {
			t.Errorf("close mgr: %v", err)
		}
	}()

	meta := &CollectionMeta{
		Name:    "app.exhausted_cow_drop",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	capture, err := backend.CaptureNativeSemanticState()
	if err != nil {
		t.Fatalf("CaptureNativeSemanticState: %v", err)
	}
	budget, ok := capture.NativeAllocator().(*memtable.COWBudget)
	if !ok {
		_ = capture.Close()
		t.Fatalf("unexpected native allocator type %T", capture.NativeAllocator())
	}
	if err := capture.Close(); err != nil {
		t.Fatalf("capture.Close: %v", err)
	}

	blocker, err := budget.AcquireExternal(0)
	if err != nil {
		t.Fatalf("AcquireExternal: %v", err)
	}
	if err := blocker.Resize(budget.Limits().MaxInFlightBytes - budget.Stats().ReservedBytes); err != nil {
		blocker.Close()
		t.Fatalf("Resize blocker: %v", err)
	}

	dropped, err := mgr.DropCollection(meta.Name)
	blocker.Close()
	if dropped {
		t.Fatalf("DropCollection under exhausted COW budget returned dropped=true")
	}
	if err == nil {
		t.Fatalf("expected ErrCOWCapacity under exhausted COW budget, got nil")
	}
	if !errors.Is(err, memtable.ErrCOWCapacity) {
		t.Fatalf("expected errors.Is(err, memtable.ErrCOWCapacity), got %v", err)
	}
	if !errors.Is(err, ErrMutationNotAccepted) {
		t.Fatalf("exhausted pre-publication DropCollection ErrCOWCapacity must wrap ErrMutationNotAccepted, got %v", err)
	}
	if errors.Is(err, ErrCommitAmbiguous) || backenddb.CommitPublicationAccepted(err) {
		t.Fatalf("exhausted pre-publication DropCollection must not be marked ambiguous/accepted, got %v", err)
	}

	// Once capacity is restored, the collection must still exist and drop cleanly.
	dropped, err = mgr.DropCollection(meta.Name)
	if err != nil || !dropped {
		t.Fatalf("DropCollection after capacity release=(%v, %v), want (true, nil)", dropped, err)
	}
}
