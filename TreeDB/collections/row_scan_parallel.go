package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/tree"
)

// ErrStopParallelPartitionScan may be returned from a partitionFn passed to
// Collection.ScanBorrowedDocumentsParallelPartitions to cancel remaining work
// across all partitions without treating the early stop as an error.
var ErrStopParallelPartitionScan = errors.New("collections: stop parallel partition scan")

// ParallelRowScanOptions configures Collection.ScanBorrowedDocumentsParallel
// and Collection.ScanBorrowedDocumentsParallelPartitions.
type ParallelRowScanOptions struct {
	// Workers controls the maximum number of concurrent scan workers.
	// Values <= 0 default to runtime.GOMAXPROCS(0).
	Workers int
	// MinPartitions is the minimum number of key-range partitions required
	// before spawning parallel workers. Values <= 1 default to 2.
	MinPartitions int
	// ProbeFirstPartition applies to ScanBorrowedDocumentsParallelPartitions
	// when multiple partitions are scheduled. It runs partition 0 inline on
	// the caller goroutine before spawning parallel workers for partitions
	// 1..N-1. When partition 0 returns ErrStopParallelPartitionScan, no worker
	// goroutines are spawned and no speculative reads are issued on later
	// partitions.
	ProbeFirstPartition bool
	// StartID is the inclusive lower bound on document IDs (empty means unbounded).
	StartID []byte
	// EndID is the exclusive upper bound on document IDs (empty means unbounded).
	EndID []byte
}

// ScanBorrowedDocumentsParallel scans live primary collection documents in
// [opts.StartID, opts.EndID) across up to opts.Workers concurrent goroutines.
//
// Each worker goroutine invokes workerFn(workerID, next) once. Repeated calls
// to next() yield live BorrowedDocumentRecord values whose ID and Document
// slices remain valid only until the subsequent next() call or until workerFn
// returns. Callers must not mutate or retain borrowed slices and must not
// reenter Collection from within workerFn.
//
// When the collection uses native JSON mode with clean persisted cuts (no
// in-memory delta layers, no column reconstruction, and multiple partitions),
// it scans partitions concurrently across up to opts.Workers workers. When
// in-memory layers exist, column-reconstructed documents, primary overlay roots,
// a single partition, or Workers == 1 apply, the scan cleanly falls back to a
// single worker (workerID == 0).
func (c *Collection) ScanBorrowedDocumentsParallel(
	ctx context.Context,
	opts ParallelRowScanOptions,
	workerFn func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error,
) error {
	if c == nil {
		return errCollectionNil
	}
	if columnStoreOmitPrimaryKeyIndex(c.currentMeta()) {
		return ErrPrimaryKeyIndexOmitted
	}
	if workerFn == nil {
		return errors.New("collections: parallel scan worker callback is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.RLSEnabled() {
		p, policy, bypass, rlsErr := c.ResolveRLSPrincipal(ctx)
		if rlsErr != nil {
			return rlsErr
		}
		if !bypass {
			format := c.rlsDocFormat()
			origWorkerFn := workerFn
			workerFn = func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error {
				var mat *StoredDocumentJSONMaterializer
				if format == DocumentFormatTemplateV1 {
					var matErr error
					mat, matErr = c.NewStoredDocumentJSONMaterializer()
					if matErr != nil {
						return matErr
					}
					defer func() { _ = mat.Close() }()
				}
				var jsonScratch []byte
				filteredNext := func() (BorrowedDocumentRecord, bool, error) {
					for {
						rec, ok, err := next()
						if err != nil || !ok {
							return rec, ok, err
						}
						allowed, rlsCheckErr := c.checkRLSReadWithMaterializer(ctx, p, policy, format, rec.Document, mat, &jsonScratch)
						if rlsCheckErr != nil {
							return BorrowedDocumentRecord{}, false, rlsCheckErr
						}
						if allowed {
							return rec, true, nil
						}
					}
				}
				return origWorkerFn(workerID, filteredNext)
			}
		}
	}
	workers := opts.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
		if workers < 1 {
			workers = 1
		}
	}

	if c.nativeJSON != nil {
		if len(opts.StartID) > 0 && len(opts.EndID) > 0 && bytes.Compare(opts.StartID, opts.EndID) >= 0 {
			return nil
		}
		return c.nativeScanBorrowedDocumentsParallel(ctx, workers, opts.StartID, opts.EndID, workerFn)
	}
	if c.db == nil {
		return errCollectionDBNil
	}
	if len(opts.StartID) > 0 && len(opts.EndID) > 0 && bytes.Compare(opts.StartID, opts.EndID) >= 0 {
		return nil
	}

	if err := c.flushBufferedWrites(); err != nil {
		return err
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()

	catalog, err := c.catalogForSnapshot(snap)
	if err != nil {
		return err
	}
	if catalog == nil {
		return errCollectionNotFound
	}

	return c.scanBorrowedDocumentsParallelWithSnapshot(ctx, snap, catalog, workers, opts.StartID, opts.EndID, workerFn)
}

// ScanBorrowedDocumentsParallelPartitions scans live primary collection
// documents in [opts.StartID, opts.EndID) across ordered, disjoint primary-key
// partitions [0, numPartitions) using up to opts.Workers concurrent goroutines.
//
// Each partition is processed by a single call to partitionFn(partitionID,
// numPartitions, next). Partitions are ordered by primary key (partition 0
// contains the lowest keys, partition numPartitions-1 the highest). Repeated
// calls to next() yield live BorrowedDocumentRecord values in ascending key
// order within that partition; ID and Document slices remain valid only until
// the subsequent next() call or until partitionFn returns. Callers must not
// mutate or retain borrowed slices and must not reenter Collection from within
// partitionFn.
//
// When the collection cannot be partitioned across enough ranges (fewer than
// max(opts.MinPartitions, 2) partitions, Workers <= 1, in-memory delta layers,
// primary overlay roots, or column reconstruction), partitionFn is invoked once
// synchronously on the calling goroutine with partitionID=0, numPartitions=1.
//
// Returning ErrStopParallelPartitionScan from partitionFn cancels remaining
// work across all partitions without treating it as an error (the scan returns
// nil once all active workers exit).
func (c *Collection) ScanBorrowedDocumentsParallelPartitions(
	ctx context.Context,
	opts ParallelRowScanOptions,
	partitionFn func(partitionID, numPartitions int, next func() (BorrowedDocumentRecord, bool, error)) error,
) error {
	if c == nil {
		return errCollectionNil
	}
	if columnStoreOmitPrimaryKeyIndex(c.currentMeta()) {
		return ErrPrimaryKeyIndexOmitted
	}
	if partitionFn == nil {
		return errors.New("collections: parallel scan partition callback is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.RLSEnabled() {
		p, policy, bypass, rlsErr := c.ResolveRLSPrincipal(ctx)
		if rlsErr != nil {
			return rlsErr
		}
		if !bypass {
			format := c.rlsDocFormat()
			origPartitionFn := partitionFn
			partitionFn = func(partitionID, numPartitions int, next func() (BorrowedDocumentRecord, bool, error)) error {
				var mat *StoredDocumentJSONMaterializer
				if format == DocumentFormatTemplateV1 {
					var matErr error
					mat, matErr = c.NewStoredDocumentJSONMaterializer()
					if matErr != nil {
						return matErr
					}
					defer func() { _ = mat.Close() }()
				}
				var jsonScratch []byte
				filteredNext := func() (BorrowedDocumentRecord, bool, error) {
					for {
						rec, ok, err := next()
						if err != nil || !ok {
							return rec, ok, err
						}
						allowed, rlsCheckErr := c.checkRLSReadWithMaterializer(ctx, p, policy, format, rec.Document, mat, &jsonScratch)
						if rlsCheckErr != nil {
							return BorrowedDocumentRecord{}, false, rlsCheckErr
						}
						if allowed {
							return rec, true, nil
						}
					}
				}
				return origPartitionFn(partitionID, numPartitions, filteredNext)
			}
		}
	}
	workers := opts.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
		if workers < 1 {
			workers = 1
		}
	}
	minPartitions := opts.MinPartitions
	if minPartitions < 2 {
		minPartitions = 2
	}

	if c.nativeJSON != nil {
		if len(opts.StartID) > 0 && len(opts.EndID) > 0 && bytes.Compare(opts.StartID, opts.EndID) >= 0 {
			return nil
		}
		return c.nativeScanBorrowedDocumentsParallelPartitions(ctx, workers, minPartitions, opts.ProbeFirstPartition, opts.StartID, opts.EndID, partitionFn)
	}
	if c.db == nil {
		return errCollectionDBNil
	}
	if len(opts.StartID) > 0 && len(opts.EndID) > 0 && bytes.Compare(opts.StartID, opts.EndID) >= 0 {
		return nil
	}

	if err := c.flushBufferedWrites(); err != nil {
		return err
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()

	catalog, err := c.catalogForSnapshot(snap)
	if err != nil {
		return err
	}
	if catalog == nil {
		return errCollectionNotFound
	}

	return c.scanBorrowedDocumentsParallelPartitionsWithSnapshot(ctx, snap, catalog, workers, minPartitions, opts.ProbeFirstPartition, opts.StartID, opts.EndID, partitionFn)
}

func (c *Collection) scanBorrowedDocumentsParallelPartitionsWithSnapshot(
	ctx context.Context,
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	workers int,
	minPartitions int,
	probeFirstPartition bool,
	startID []byte,
	endID []byte,
	partitionFn func(partitionID, numPartitions int, next func() (BorrowedDocumentRecord, bool, error)) error,
) error {
	primaryRootName := collectionPrimaryRootName(catalog.meta.Name)
	primaryRootID := catalog.rootID(primaryRootName)
	canColumnReconstruct := columnStoreCanReconstructDocument(catalog.meta)
	hasOverlays := len(catalog.overlayRootIDs(primaryRootName)) > 0

	if !canColumnReconstruct && !hasOverlays && primaryRootID != 0 && workers > 1 {
		maxParts := workers * 4
		if maxParts < minPartitions {
			maxParts = minPartitions
		}
		ranges, err := snap.PartitionRootKeyRanges(primaryRootID, startID, endID, maxParts)
		if err != nil {
			return err
		}
		if len(ranges) == 0 {
			return nil
		}
		if len(ranges) >= minPartitions {
			return runParallelPrimaryPartitions(ctx, snap, catalog, primaryRootName, ranges, workers, probeFirstPartition, partitionFn)
		}
	}

	// Single-worker fallback (overlay roots, column reconstruction, small partition count, or workers == 1).
	it, err := collectionIteratorAtCatalogRoot(snap, catalog, primaryRootName, startID, endID, false)
	if err != nil {
		return err
	}
	if it == nil {
		return nil
	}
	defer func() { _ = it.Close() }()

	singleWorkerFn := func(_ int, next func() (BorrowedDocumentRecord, bool, error)) error {
		err := partitionFn(0, 1, next)
		if errors.Is(err, ErrStopParallelPartitionScan) {
			return nil
		}
		return err
	}
	if canColumnReconstruct {
		return runSingleWorkerColumnReconstructFallback(ctx, c, snap, catalog, it, singleWorkerFn)
	}
	return runSingleWorkerIteratorFallback(ctx, it, singleWorkerFn)
}

func runParallelPrimaryPartitions(
	ctx context.Context,
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	primaryRootName string,
	ranges []tree.KeyRange,
	workers int,
	probeFirstPartition bool,
	partitionFn func(partitionID, numPartitions int, next func() (BorrowedDocumentRecord, bool, error)) error,
) error {
	numPartitions := len(ranges)
	scanCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var nextRangeIdx atomic.Uint64
	var stopped atomic.Bool
	var cancelled atomic.Bool
	var errMu sync.Mutex
	var firstErr error
	recordErr := func(err error) {
		if err == nil {
			return
		}
		if errors.Is(err, ErrStopParallelPartitionScan) {
			stopped.Store(true)
			cancel()
			return
		}
		if stopped.Load() && ctx.Err() == nil && errors.Is(err, context.Canceled) {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
		cancelled.Store(true)
		cancel()
	}

	runPartition := func(idx int, idBufPtr *[]byte) bool {
		kr := ranges[idx]
		curIt, err := collectionIteratorAtCatalogRoot(snap, catalog, primaryRootName, kr.Start, kr.End, false)
		if err != nil {
			recordErr(err)
			return false
		}
		defer func() {
			if curIt != nil {
				_ = curIt.Close()
			}
		}()

		needAdvance := false
		rowsSinceCtxCheck := 0
		done := curIt == nil

		next := func() (BorrowedDocumentRecord, bool, error) {
			if done {
				return BorrowedDocumentRecord{}, false, nil
			}
			if stopped.Load() {
				done = true
				return BorrowedDocumentRecord{}, false, nil
			}
			if cancelled.Load() {
				done = true
				return BorrowedDocumentRecord{}, false, scanCtx.Err()
			}
			rowsSinceCtxCheck++
			if rowsSinceCtxCheck >= 256 {
				rowsSinceCtxCheck = 0
				if stopped.Load() {
					done = true
					return BorrowedDocumentRecord{}, false, nil
				}
				if err := scanCtx.Err(); err != nil {
					done = true
					if stopped.Load() && ctx.Err() == nil {
						return BorrowedDocumentRecord{}, false, nil
					}
					cancelled.Store(true)
					return BorrowedDocumentRecord{}, false, err
				}
			}
			if needAdvance {
				curIt.Next()
				needAdvance = false
			}
			for curIt.Valid() {
				if curIt.IsDeleted() {
					curIt.Next()
					continue
				}
				idBuf := append((*idBufPtr)[:0], curIt.UnsafeKey()...)
				*idBufPtr = idBuf
				doc := curIt.UnsafeValue()
				if doc == nil {
					if err := curIt.Error(); err != nil {
						done = true
						return BorrowedDocumentRecord{}, false, err
					}
				}
				needAdvance = true
				return BorrowedDocumentRecord{ID: idBuf, Document: doc}, true, nil
			}
			done = true
			if err := curIt.Error(); err != nil {
				return BorrowedDocumentRecord{}, false, err
			}
			return BorrowedDocumentRecord{}, false, nil
		}

		partErr := partitionFn(idx, numPartitions, next)
		var closeErr error
		if curIt != nil {
			it := curIt
			curIt = nil
			closeErr = it.Close()
		}
		if partErr != nil {
			recordErr(partErr)
			if closeErr != nil && !errors.Is(partErr, ErrStopParallelPartitionScan) {
				recordErr(closeErr)
			}
			return false
		}
		if closeErr != nil {
			recordErr(closeErr)
			return false
		}
		return true
	}

	remaining := numPartitions
	if probeFirstPartition && numPartitions > 1 {
		idBufPtr := acquireParallelScanIDBuf()
		ok := runPartition(0, idBufPtr)
		releaseParallelScanIDBuf(idBufPtr)
		if !ok || stopped.Load() || cancelled.Load() {
			if firstErr != nil {
				return firstErr
			}
			if stopped.Load() {
				return nil
			}
			return ctx.Err()
		}
		nextRangeIdx.Store(1)
		remaining = numPartitions - 1
	}

	n := workers
	if remaining < n {
		n = remaining
	}

	var wg sync.WaitGroup
	wg.Add(n)
	for workerID := 0; workerID < n; workerID++ {
		go func() {
			defer wg.Done()
			idBufPtr := acquireParallelScanIDBuf()
			defer releaseParallelScanIDBuf(idBufPtr)

			for {
				if cancelled.Load() || stopped.Load() {
					return
				}
				if err := scanCtx.Err(); err != nil {
					if !stopped.Load() {
						recordErr(err)
					}
					return
				}
				idx := int(nextRangeIdx.Add(1) - 1)
				if idx >= numPartitions {
					return
				}
				if !runPartition(idx, idBufPtr) {
					return
				}
			}
		}()
	}

	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

func (c *Collection) scanBorrowedDocumentsParallelWithSnapshot(
	ctx context.Context,
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	workers int,
	startID []byte,
	endID []byte,
	workerFn func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error,
) error {
	primaryRootName := collectionPrimaryRootName(catalog.meta.Name)
	primaryRootID := catalog.rootID(primaryRootName)
	canColumnReconstruct := columnStoreCanReconstructDocument(catalog.meta)
	hasOverlays := len(catalog.overlayRootIDs(primaryRootName)) > 0

	if !canColumnReconstruct && !hasOverlays && primaryRootID != 0 && workers > 1 {
		ranges, err := snap.PartitionRootKeyRanges(primaryRootID, startID, endID, workers*4)
		if err != nil {
			return err
		}
		if len(ranges) == 0 {
			return nil
		}
		if len(ranges) > 1 {
			return runParallelPrimaryRanges(ctx, snap, catalog, primaryRootName, ranges, workers, workerFn)
		}
	}

	// Single-worker fallback (overlay roots, column reconstruction, single-range, or workers == 1).
	it, err := collectionIteratorAtCatalogRoot(snap, catalog, primaryRootName, startID, endID, false)
	if err != nil {
		return err
	}
	if it == nil {
		return nil
	}
	defer func() { _ = it.Close() }()

	if canColumnReconstruct {
		return runSingleWorkerColumnReconstructFallback(ctx, c, snap, catalog, it, workerFn)
	}
	return runSingleWorkerIteratorFallback(ctx, it, workerFn)
}

const parallelScanIDBufMaxCap = 64 << 10

var parallelScanIDBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, 64)
		return &buf
	},
}

func acquireParallelScanIDBuf() *[]byte {
	bp := parallelScanIDBufPool.Get().(*[]byte)
	*bp = (*bp)[:0]
	return bp
}

func releaseParallelScanIDBuf(bp *[]byte) {
	if bp == nil {
		return
	}
	if cap(*bp) > parallelScanIDBufMaxCap {
		*bp = nil
		return
	}
	*bp = (*bp)[:0]
	parallelScanIDBufPool.Put(bp)
}

func runParallelPrimaryRanges(
	ctx context.Context,
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	primaryRootName string,
	ranges []tree.KeyRange,
	workers int,
	workerFn func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error,
) error {
	n := workers
	if len(ranges) < n {
		n = len(ranges)
	}
	scanCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var nextRangeIdx atomic.Uint64
	var cancelled atomic.Bool
	var errMu sync.Mutex
	var firstErr error
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
		cancel()
		cancelled.Store(true)
	}

	var wg sync.WaitGroup
	wg.Add(n)
	for workerID := 0; workerID < n; workerID++ {
		go func(id int) {
			defer wg.Done()
			var curIt iterator.UnsafeIterator
			var needAdvance bool
			var rowsSinceCtxCheck int
			idBufPtr := acquireParallelScanIDBuf()
			defer releaseParallelScanIDBuf(idBufPtr)

			closeCur := func() error {
				if curIt == nil {
					return nil
				}
				err := curIt.Close()
				curIt = nil
				needAdvance = false
				return err
			}
			defer func() {
				if err := closeCur(); err != nil {
					recordErr(err)
				}
			}()

			next := func() (BorrowedDocumentRecord, bool, error) {
				if cancelled.Load() {
					_ = closeCur()
					return BorrowedDocumentRecord{}, false, scanCtx.Err()
				}
				rowsSinceCtxCheck++
				if rowsSinceCtxCheck >= 256 {
					rowsSinceCtxCheck = 0
					if err := scanCtx.Err(); err != nil {
						cancelled.Store(true)
						_ = closeCur()
						return BorrowedDocumentRecord{}, false, err
					}
				}
				for {
					if curIt == nil {
						if err := scanCtx.Err(); err != nil {
							cancelled.Store(true)
							return BorrowedDocumentRecord{}, false, err
						}
						idx := int(nextRangeIdx.Add(1) - 1)
						if idx >= len(ranges) {
							return BorrowedDocumentRecord{}, false, nil
						}
						kr := ranges[idx]
						it, err := collectionIteratorAtCatalogRoot(snap, catalog, primaryRootName, kr.Start, kr.End, false)
						if err != nil {
							return BorrowedDocumentRecord{}, false, err
						}
						if it == nil {
							continue
						}
						curIt = it
						needAdvance = false
					} else if needAdvance {
						curIt.Next()
						needAdvance = false
					}
					for curIt.Valid() {
						if curIt.IsDeleted() {
							curIt.Next()
							continue
						}
						// Copy UnsafeKey into worker-local reusable scratch before
						// calling UnsafeValue so key and value slices never alias
						// across any iterator implementation.
						idBuf := append((*idBufPtr)[:0], curIt.UnsafeKey()...)
						*idBufPtr = idBuf
						doc := curIt.UnsafeValue()
						if doc == nil {
							if err := curIt.Error(); err != nil {
								_ = closeCur()
								return BorrowedDocumentRecord{}, false, err
							}
						}
						needAdvance = true
						return BorrowedDocumentRecord{ID: idBuf, Document: doc}, true, nil
					}
					itErr := curIt.Error()
					closeErr := closeCur()
					if itErr != nil {
						return BorrowedDocumentRecord{}, false, itErr
					}
					if closeErr != nil {
						return BorrowedDocumentRecord{}, false, closeErr
					}
				}
			}

			if err := workerFn(id, next); err != nil {
				recordErr(err)
			}
		}(workerID)
	}

	// Always wait for all worker goroutines (and their iterators) to exit
	// before returning so the caller's defer snap.Close() is strictly safe.
	wg.Wait()
	return firstErr
}

func runSingleWorkerIteratorFallback(
	ctx context.Context,
	it iterator.UnsafeIterator,
	workerFn func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error,
) error {
	var needAdvance bool
	var done bool
	var rowsSinceCtxCheck int
	idBufPtr := acquireParallelScanIDBuf()
	defer releaseParallelScanIDBuf(idBufPtr)

	next := func() (BorrowedDocumentRecord, bool, error) {
		if done {
			return BorrowedDocumentRecord{}, false, nil
		}
		rowsSinceCtxCheck++
		if rowsSinceCtxCheck >= 256 {
			rowsSinceCtxCheck = 0
			if err := ctx.Err(); err != nil {
				done = true
				return BorrowedDocumentRecord{}, false, err
			}
		}
		if needAdvance {
			it.Next()
			needAdvance = false
		}
		for it.Valid() {
			if it.IsDeleted() {
				it.Next()
				continue
			}
			idBuf := append((*idBufPtr)[:0], it.UnsafeKey()...)
			*idBufPtr = idBuf
			doc := it.UnsafeValue()
			if doc == nil {
				if err := it.Error(); err != nil {
					done = true
					return BorrowedDocumentRecord{}, false, err
				}
			}
			needAdvance = true
			return BorrowedDocumentRecord{ID: idBuf, Document: doc}, true, nil
		}
		done = true
		if err := it.Error(); err != nil {
			return BorrowedDocumentRecord{}, false, err
		}
		return BorrowedDocumentRecord{}, false, nil
	}

	return workerFn(0, next)
}

func runSingleWorkerColumnReconstructFallback(
	ctx context.Context,
	c *Collection,
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	it iterator.UnsafeIterator,
	workerFn func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error,
) error {
	const batchCap = 256
	var batch []DocumentRecord
	var batchIdx int
	var done bool

	next := func() (BorrowedDocumentRecord, bool, error) {
		for {
			if batchIdx < len(batch) {
				rec := batch[batchIdx]
				batchIdx++
				return BorrowedDocumentRecord{ID: rec.ID, Document: rec.Document}, true, nil
			}
			if done {
				return BorrowedDocumentRecord{}, false, nil
			}
			if err := ctx.Err(); err != nil {
				done = true
				return BorrowedDocumentRecord{}, false, err
			}
			ids := make([][]byte, 0, batchCap)
			for it.Valid() && len(ids) < batchCap {
				if !it.IsDeleted() {
					ids = append(ids, bytes.Clone(it.UnsafeKey()))
				}
				it.Next()
			}
			if err := it.Error(); err != nil {
				done = true
				return BorrowedDocumentRecord{}, false, err
			}
			if len(ids) == 0 {
				done = true
				return BorrowedDocumentRecord{}, false, nil
			}
			view := newCollectionReadViewAtSnapshot(c, snap, catalog, false, "")
			refs, err := view.LookupDocumentRowRefsByID(ids, DocumentFetchOptions{})
			if err != nil {
				_ = view.Close()
				done = true
				return BorrowedDocumentRecord{}, false, err
			}
			rowRefs := make([]DocumentRowRef, len(refs.Results))
			for i, result := range refs.Results {
				if !result.Found {
					_ = view.Close()
					done = true
					return BorrowedDocumentRecord{}, false, fmt.Errorf("collections: column reconstruction missing primary row locator for id %q", string(ids[i]))
				}
				rowRefs[i] = result.RowRef
			}
			fetched, err := view.fetchDocumentsByResolvedRowRef(rowRefs, DocumentFetchOptions{})
			if err != nil {
				_ = view.Close()
				done = true
				return BorrowedDocumentRecord{}, false, err
			}
			if err := view.Close(); err != nil {
				done = true
				return BorrowedDocumentRecord{}, false, err
			}
			batch = batch[:0]
			for i, result := range fetched.Results {
				if !result.Found {
					continue
				}
				batch = append(batch, DocumentRecord{
					ID:       ids[i],
					Document: result.Document,
				})
			}
			batchIdx = 0
		}
	}

	return workerFn(0, next)
}

func (c *Collection) nativeScanBorrowedDocumentsParallel(
	ctx context.Context,
	workers int,
	startID, endID []byte,
	workerFn func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error,
) (resultErr error) {
	if c.manager.isClosing() {
		return backenddb.ErrClosed
	}
	read, err := c.nativeJSON.Capture(c.name)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, read.Close()) }()
	return read.scanBorrowedDocumentsRange(ctx, workers, startID, endID, workerFn)
}

func nativeParReadLeafFunc(capture backenddb.NativeSemanticCapture, snap *backenddb.Snapshot) func(page.LeafLogPtr, []byte) ([]byte, error) {
	if physical, ok := capture.(backenddb.NativePhysicalLeafReader); ok {
		return physical.NativeLeafPage
	}
	allocator := capture.NativeAllocator()
	return func(ptr page.LeafLogPtr, dst []byte) ([]byte, error) {
		return readNativeSnapshotLeaf(snap, allocator, ptr, dst)
	}
}

func nativeParRunRanges(
	ctx context.Context,
	capture backenddb.NativeSemanticCapture,
	snap *backenddb.Snapshot,
	baseRoot uint64,
	ranges []tree.KeyRange,
	workers int,
	workerFn func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error,
) error {
	n := workers
	if len(ranges) < n {
		n = len(ranges)
	}
	allocator := capture.NativeAllocator()
	const initialValueScratchCap = 512
	initialValueScratchCharge := memtable.COWAllocationCharge(initialValueScratchCap)
	projWorkspaceCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(tree.OwnedPointerProjectionWorkspace{})))
	projStorageCharge := memtable.COWAllocationCharge(tree.OwnedPointerProjectionAllocationSize())
	initialCharge := projWorkspaceCharge + projStorageCharge + initialValueScratchCharge

	leases := make([]*memtable.COWExternalLease, 0, n)
	for i := 0; i < n; i++ {
		lease, err := allocator.AdmitNativeBytes(initialCharge)
		if err != nil {
			if len(leases) == 0 {
				return err
			}
			break
		}
		leases = append(leases, lease)
	}
	n = len(leases)

	readLeaf := nativeParReadLeafFunc(capture, snap)
	physicalValInto, hasValInto := capture.(nativePhysicalValueIntoReader)
	physicalVal, _ := capture.(backenddb.NativePhysicalValueReader)

	scanCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var nextRangeIdx atomic.Uint64
	var cancelled atomic.Bool
	var errMu sync.Mutex
	var firstErr error
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
		cancel()
		cancelled.Store(true)
	}

	var wg sync.WaitGroup
	wg.Add(n)
	for workerID := 0; workerID < n; workerID++ {
		go func(id int, lease *memtable.COWExternalLease) {
			defer wg.Done()
			var curIt iterator.UnsafeIterator
			var needAdvance bool
			var rowsSinceCtxCheck int
			var projection tree.OwnedPointerProjectionWorkspace
			var projAdmitted bool
			charge := initialCharge
			valueScratchCharge := initialValueScratchCharge
			valueScratch := make([]byte, 0, initialValueScratchCap)

			closeCur := func() error {
				if curIt == nil {
					return nil
				}
				err := curIt.Close()
				curIt = nil
				needAdvance = false
				projection.Reset()
				return err
			}
			defer func() {
				if err := closeCur(); err != nil {
					recordErr(err)
				}
				projection = tree.OwnedPointerProjectionWorkspace{}
				valueScratch = nil
				lease.Close()
			}()

			base, err := snap.NativeReaderAtRoot(baseRoot)
			if err != nil {
				recordErr(err)
				return
			}

			admit := func(delta uint64) error {
				if delta > ^uint64(0)-charge {
					return memtable.ErrCOWCapacity
				}
				if err := lease.Resize(charge + delta); err != nil {
					return err
				}
				charge += delta
				return nil
			}
			admitProj := func(rawBytes uint64) error {
				chargeBytes := memtable.COWAllocationCharge(rawBytes)
				if !projAdmitted && chargeBytes <= projStorageCharge {
					projAdmitted = true
					return nil
				}
				return admit(chargeBytes)
			}

			next := func() (BorrowedDocumentRecord, bool, error) {
				if cancelled.Load() {
					_ = closeCur()
					return BorrowedDocumentRecord{}, false, scanCtx.Err()
				}
				rowsSinceCtxCheck++
				if rowsSinceCtxCheck >= 256 {
					rowsSinceCtxCheck = 0
					if err := scanCtx.Err(); err != nil {
						cancelled.Store(true)
						_ = closeCur()
						return BorrowedDocumentRecord{}, false, err
					}
				}
				for {
					if curIt == nil {
						if err := scanCtx.Err(); err != nil {
							cancelled.Store(true)
							return BorrowedDocumentRecord{}, false, err
						}
						idx := int(nextRangeIdx.Add(1) - 1)
						if idx >= len(ranges) {
							return BorrowedDocumentRecord{}, false, nil
						}
						kr := ranges[idx]
						it, err := base.OwnedPointerProjectionIteratorWithWorkspace(kr.Start, kr.End, readLeaf, &projection, admitProj)
						if err != nil {
							return BorrowedDocumentRecord{}, false, err
						}
						curIt = it
						needAdvance = false
					} else if needAdvance {
						curIt.Next()
						needAdvance = false
					}
					for curIt.Valid() {
						value, ptr, flags, _ := iterator.UnsafeEntryWithRevision(curIt)
						if err := curIt.Error(); err != nil {
							_ = closeCur()
							return BorrowedDocumentRecord{}, false, err
						}
						if flags&node.FlagTombstone != 0 {
							rowsSinceCtxCheck++
							if rowsSinceCtxCheck >= 256 {
								rowsSinceCtxCheck = 0
								if cancelled.Load() {
									_ = closeCur()
									return BorrowedDocumentRecord{}, false, scanCtx.Err()
								}
								if err := scanCtx.Err(); err != nil {
									cancelled.Store(true)
									_ = closeCur()
									return BorrowedDocumentRecord{}, false, err
								}
							}
							curIt.Next()
							continue
						}
						recID := curIt.UnsafeKey()
						var doc []byte
						if flags&node.FlagPointer != 0 {
							if hasValInto {
								val, err := physicalValInto.NativeValueAtPointerInto(ptr, valueScratch[:0], nil)
								if err != nil {
									_ = closeCur()
									return BorrowedDocumentRecord{}, false, err
								}
								if newCharge := memtable.COWAllocationCharge(uint64(cap(val))); newCharge > valueScratchCharge {
									if err := admit(newCharge - valueScratchCharge); err != nil {
										_ = closeCur()
										return BorrowedDocumentRecord{}, false, err
									}
									valueScratchCharge = newCharge
								}
								valueScratch = val
								doc = val
							} else {
								val, err := physicalVal.NativeValueAtPointer(ptr, nil)
								if err != nil {
									_ = closeCur()
									return BorrowedDocumentRecord{}, false, err
								}
								doc = val
							}
						} else {
							doc = value
						}
						needAdvance = true
						return BorrowedDocumentRecord{ID: recID, Document: doc}, true, nil
					}
					itErr := curIt.Error()
					closeErr := closeCur()
					if itErr != nil {
						return BorrowedDocumentRecord{}, false, itErr
					}
					if closeErr != nil {
						return BorrowedDocumentRecord{}, false, closeErr
					}
				}
			}

			if err := workerFn(id, next); err != nil {
				recordErr(err)
			}
		}(workerID, leases[workerID])
	}

	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

func (r *NativeJSONRead) scanBorrowedDocumentsRange(
	ctx context.Context,
	workers int,
	startID, endID []byte,
	workerFn func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error,
) (resultErr error) {
	r.mu.Lock()
	if r.capture == nil || r.failure != nil || r.closing || r.visits == ^uint32(0) {
		r.mu.Unlock()
		return backenddb.ErrClosed
	}
	if r.domain.domain == nil {
		r.mu.Unlock()
		return nil
	}
	if len(startID) > page.PageSize || len(endID) > page.PageSize {
		r.mu.Unlock()
		return memtable.ErrCOWCapacity
	}
	typed := nativeTypedMeta(r.meta)
	reconstruct := nativeScanNeedsReconstruct(r.meta, typed)
	if workers > 1 && !reconstruct && r.domain.hasBase && r.domain.domain.baseRoot != 0 && !r.domain.domain.nativeParHasMemoryLayers() {
		_, hasValInto := r.capture.(nativePhysicalValueIntoReader)
		_, hasVal := r.capture.(backenddb.NativePhysicalValueReader)
		snap := r.capture.Snapshot()
		if snap != nil && (hasValInto || hasVal) {
			ranges, err := snap.PartitionRootKeyRanges(r.domain.domain.baseRoot, startID, endID, workers*4)
			if err != nil {
				r.mu.Unlock()
				return err
			}
			if len(ranges) == 0 {
				r.mu.Unlock()
				return nil
			}
			if len(ranges) > 1 {
				r.visits++
				capture := r.capture
				baseRoot := r.domain.domain.baseRoot
				r.mu.Unlock()
				runErr := nativeParRunRanges(ctx, capture, snap, baseRoot, ranges, workers, workerFn)
				r.mu.Lock()
				r.visits--
				closeRequested := r.closing && r.visits == 0
				r.mu.Unlock()
				if closeRequested {
					runErr = errors.Join(runErr, r.Close())
				}
				return runErr
			}
		}
	}
	defer r.mu.Unlock()
	const initialValueScratchCap = 512
	valueScratchCharge := memtable.COWAllocationCharge(initialValueScratchCap)
	charge := memtable.COWAllocationCharge(page.PageSize+1) +
		memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeDomainCursor{}))) +
		memtable.COWAllocationCharge(2*uint64(unsafe.Sizeof(uintptr(0)))) +
		valueScratchCharge
	lease, err := r.capture.NativeAllocator().AdmitNativeBytes(charge)
	if err != nil {
		return err
	}

	operation := func() (operationErr error) {
		cursor := make([]byte, page.PageSize+1)
		valueScratch := make([]byte, 0, initialValueScratchCap)
		var start []byte
		if len(startID) != 0 {
			n := copy(cursor, startID)
			start = cursor[:n]
		}
		physical := nativeDomainCursor{read: r.domain}
		defer func() {
			operationErr = errors.Join(operationErr, physical.close())
			cursor, start, valueScratch = nil, nil, nil
		}()
		admit := func(n uint64) error {
			if n > ^uint64(0)-charge {
				return memtable.ErrCOWCapacity
			}
			if err := lease.Resize(charge + n); err != nil {
				return err
			}
			charge += n
			return nil
		}
		readLeaf := r.cursorReadLeaf()
		physicalValInto, hasValInto := r.capture.(nativePhysicalValueIntoReader)
		forward := false
		done := false
		rowsSinceCtxCheck := 0

		next := func() (BorrowedDocumentRecord, bool, error) {
			if done {
				return BorrowedDocumentRecord{}, false, nil
			}
			rowsSinceCtxCheck++
			if rowsSinceCtxCheck >= 256 {
				rowsSinceCtxCheck = 0
				if err := ctx.Err(); err != nil {
					done = true
					return BorrowedDocumentRecord{}, false, err
				}
			}
			for {
				if r.closing || r.capture == nil || r.failure != nil {
					done = true
					return BorrowedDocumentRecord{}, false, backenddb.ErrClosed
				}
				entry, found, err := physical.read.seekWithCursor(start, endID, nil, readLeaf, false, nil, &physical, forward, admit)
				if err != nil || !found {
					done = true
					return BorrowedDocumentRecord{}, false, err
				}
				if len(entry.Key) >= len(cursor) {
					done = true
					return BorrowedDocumentRecord{}, false, memtable.ErrCOWCapacity
				}
				n := copy(cursor, entry.Key)
				cursor[n] = 0
				start = cursor[:n+1]
				forward = true
				if entry.Flags&node.FlagTombstone != 0 {
					continue
				}
				id := cursor[:n]
				var doc []byte
				var handled bool
				doc, handled, err = r.pendingTypedValueLocked(id, typed, nil)
				if err != nil {
					done = true
					return BorrowedDocumentRecord{}, false, err
				}
				if !handled {
					if !reconstruct {
						if entry.Flags&node.FlagPointer != 0 {
							if hasValInto {
								var val []byte
								val, err = physicalValInto.NativeValueAtPointerInto(entry.ValuePtr, valueScratch[:0], nil)
								if err != nil {
									done = true
									return BorrowedDocumentRecord{}, false, err
								}
								if newCharge := memtable.COWAllocationCharge(uint64(cap(val))); newCharge > valueScratchCharge {
									if err := admit(newCharge - valueScratchCharge); err != nil {
										done = true
										return BorrowedDocumentRecord{}, false, err
									}
									valueScratchCharge = newCharge
								}
								valueScratch = val
								doc = val
							} else {
								doc, err = r.readValue(entry.ValuePtr, nil)
								if err != nil {
									done = true
									return BorrowedDocumentRecord{}, false, err
								}
							}
						} else {
							doc = entry.Value
						}
					} else {
						doc, err = r.materializeEntryLocked(id, entry, false, nil, true)
						if err != nil {
							done = true
							return BorrowedDocumentRecord{}, false, err
						}
					}
				}
				return BorrowedDocumentRecord{ID: id, Document: doc}, true, nil
			}
		}

		return workerFn(0, next)
	}

	resultErr = operation()
	operation = nil
	lease.Close()
	return resultErr
}

func (c *Collection) nativeScanBorrowedDocumentsParallelPartitions(
	ctx context.Context,
	workers int,
	minPartitions int,
	probeFirstPartition bool,
	startID, endID []byte,
	partitionFn func(partitionID, numPartitions int, next func() (BorrowedDocumentRecord, bool, error)) error,
) (resultErr error) {
	if c.manager.isClosing() {
		return backenddb.ErrClosed
	}
	read, err := c.nativeJSON.Capture(c.name)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, read.Close()) }()
	return read.scanBorrowedDocumentsPartitionsRange(ctx, workers, minPartitions, probeFirstPartition, startID, endID, partitionFn)
}

func nativeParRunPartitions(
	ctx context.Context,
	capture backenddb.NativeSemanticCapture,
	snap *backenddb.Snapshot,
	baseRoot uint64,
	ranges []tree.KeyRange,
	workers int,
	probeFirstPartition bool,
	partitionFn func(partitionID, numPartitions int, next func() (BorrowedDocumentRecord, bool, error)) error,
) error {
	numPartitions := len(ranges)
	allocator := capture.NativeAllocator()
	const initialValueScratchCap = 512
	initialValueScratchCharge := memtable.COWAllocationCharge(initialValueScratchCap)
	projWorkspaceCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(tree.OwnedPointerProjectionWorkspace{})))
	projStorageCharge := memtable.COWAllocationCharge(tree.OwnedPointerProjectionAllocationSize())
	initialCharge := projWorkspaceCharge + projStorageCharge + initialValueScratchCharge

	readLeaf := nativeParReadLeafFunc(capture, snap)
	physicalValInto, hasValInto := capture.(nativePhysicalValueIntoReader)
	physicalVal, _ := capture.(backenddb.NativePhysicalValueReader)

	scanCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var nextRangeIdx atomic.Uint64
	var stopped atomic.Bool
	var cancelled atomic.Bool
	var errMu sync.Mutex
	var firstErr error
	recordErr := func(err error) {
		if err == nil {
			return
		}
		if errors.Is(err, ErrStopParallelPartitionScan) {
			stopped.Store(true)
			cancel()
			return
		}
		if stopped.Load() && ctx.Err() == nil && errors.Is(err, context.Canceled) {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
		cancelled.Store(true)
		cancel()
	}

	runWorker := func(lease *memtable.COWExternalLease, singlePartitionIdx int, keepLease bool) (leaseKept bool) {
		var projection tree.OwnedPointerProjectionWorkspace
		var projAdmitted bool
		charge := initialCharge
		valueScratchCharge := initialValueScratchCharge
		valueScratch := make([]byte, 0, initialValueScratchCap)
		completedNormally := false

		defer func() {
			projection = tree.OwnedPointerProjectionWorkspace{}
			valueScratch = nil
			if keepLease && completedNormally {
				if charge != initialCharge {
					_ = lease.Resize(initialCharge)
				}
				leaseKept = true
				return
			}
			lease.Close()
		}()

		base, err := snap.NativeReaderAtRoot(baseRoot)
		if err != nil {
			recordErr(err)
			return
		}

		admit := func(delta uint64) error {
			if delta > ^uint64(0)-charge {
				return memtable.ErrCOWCapacity
			}
			if err := lease.Resize(charge + delta); err != nil {
				return err
			}
			charge += delta
			return nil
		}
		admitProj := func(rawBytes uint64) error {
			chargeBytes := memtable.COWAllocationCharge(rawBytes)
			if !projAdmitted && chargeBytes <= projStorageCharge {
				projAdmitted = true
				return nil
			}
			return admit(chargeBytes)
		}

		for {
			if cancelled.Load() || stopped.Load() {
				return
			}
			if err := scanCtx.Err(); err != nil {
				if !stopped.Load() {
					recordErr(err)
				}
				return
			}
			var idx int
			if singlePartitionIdx >= 0 {
				idx = singlePartitionIdx
			} else {
				idx = int(nextRangeIdx.Add(1) - 1)
				if idx >= numPartitions {
					return
				}
			}
			kr := ranges[idx]
			curIt, err := base.OwnedPointerProjectionIteratorWithWorkspace(kr.Start, kr.End, readLeaf, &projection, admitProj)
			if err != nil {
				recordErr(err)
				return
			}

			needAdvance := false
			rowsSinceCtxCheck := 0
			done := false

			next := func() (BorrowedDocumentRecord, bool, error) {
				if done {
					return BorrowedDocumentRecord{}, false, nil
				}
				if stopped.Load() {
					done = true
					return BorrowedDocumentRecord{}, false, nil
				}
				if cancelled.Load() {
					done = true
					return BorrowedDocumentRecord{}, false, scanCtx.Err()
				}
				rowsSinceCtxCheck++
				if rowsSinceCtxCheck >= 256 {
					rowsSinceCtxCheck = 0
					if stopped.Load() {
						done = true
						return BorrowedDocumentRecord{}, false, nil
					}
					if err := scanCtx.Err(); err != nil {
						done = true
						if stopped.Load() && ctx.Err() == nil {
							return BorrowedDocumentRecord{}, false, nil
						}
						cancelled.Store(true)
						return BorrowedDocumentRecord{}, false, err
					}
				}
				if needAdvance {
					curIt.Next()
					needAdvance = false
				}
				for curIt.Valid() {
					value, ptr, flags, _ := iterator.UnsafeEntryWithRevision(curIt)
					if err := curIt.Error(); err != nil {
						done = true
						return BorrowedDocumentRecord{}, false, err
					}
					if flags&node.FlagTombstone != 0 {
						rowsSinceCtxCheck++
						if rowsSinceCtxCheck >= 256 {
							rowsSinceCtxCheck = 0
							if stopped.Load() {
								done = true
								return BorrowedDocumentRecord{}, false, nil
							}
							if cancelled.Load() {
								done = true
								return BorrowedDocumentRecord{}, false, scanCtx.Err()
							}
							if err := scanCtx.Err(); err != nil {
								done = true
								if stopped.Load() && ctx.Err() == nil {
									return BorrowedDocumentRecord{}, false, nil
								}
								cancelled.Store(true)
								return BorrowedDocumentRecord{}, false, err
							}
						}
						curIt.Next()
						continue
					}
					recID := curIt.UnsafeKey()
					var doc []byte
					if flags&node.FlagPointer != 0 {
						if hasValInto {
							val, err := physicalValInto.NativeValueAtPointerInto(ptr, valueScratch[:0], nil)
							if err != nil {
								done = true
								return BorrowedDocumentRecord{}, false, err
							}
							if newCharge := memtable.COWAllocationCharge(uint64(cap(val))); newCharge > valueScratchCharge {
								if err := admit(newCharge - valueScratchCharge); err != nil {
									done = true
									return BorrowedDocumentRecord{}, false, err
								}
								valueScratchCharge = newCharge
							}
							valueScratch = val
							doc = val
						} else {
							val, err := physicalVal.NativeValueAtPointer(ptr, nil)
							if err != nil {
								done = true
								return BorrowedDocumentRecord{}, false, err
							}
							doc = val
						}
					} else {
						doc = value
					}
					needAdvance = true
					return BorrowedDocumentRecord{ID: recID, Document: doc}, true, nil
				}
				done = true
				if err := curIt.Error(); err != nil {
					return BorrowedDocumentRecord{}, false, err
				}
				return BorrowedDocumentRecord{}, false, nil
			}

			partErr := partitionFn(idx, numPartitions, next)
			closeErr := curIt.Close()
			projection.Reset()
			if partErr != nil {
				recordErr(partErr)
				if closeErr != nil && !errors.Is(partErr, ErrStopParallelPartitionScan) {
					recordErr(closeErr)
				}
				return
			}
			if closeErr != nil {
				recordErr(closeErr)
				return
			}
			if singlePartitionIdx >= 0 {
				completedNormally = true
				return
			}
		}
	}

	remaining := numPartitions
	var retainedLease *memtable.COWExternalLease
	if probeFirstPartition && numPartitions > 1 {
		lease0, err := allocator.AdmitNativeBytes(initialCharge)
		if err != nil {
			return err
		}
		kept := runWorker(lease0, 0, true)
		if firstErr != nil {
			if kept {
				lease0.Close()
			}
			return firstErr
		}
		if stopped.Load() {
			if kept {
				lease0.Close()
			}
			return nil
		}
		if err := ctx.Err(); err != nil {
			if kept {
				lease0.Close()
			}
			return err
		}
		if kept {
			retainedLease = lease0
		}
		nextRangeIdx.Store(1)
		remaining = numPartitions - 1
	}

	n := workers
	if remaining < n {
		n = remaining
	}
	leases := make([]*memtable.COWExternalLease, 0, n)
	if retainedLease != nil {
		leases = append(leases, retainedLease)
	}
	for len(leases) < n {
		lease, err := allocator.AdmitNativeBytes(initialCharge)
		if err != nil {
			if len(leases) == 0 {
				return err
			}
			break
		}
		leases = append(leases, lease)
	}
	n = len(leases)

	var wg sync.WaitGroup
	wg.Add(n)
	for workerID := 0; workerID < n; workerID++ {
		go func(lease *memtable.COWExternalLease) {
			defer wg.Done()
			runWorker(lease, -1, false)
		}(leases[workerID])
	}

	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

func (r *NativeJSONRead) scanBorrowedDocumentsPartitionsRange(
	ctx context.Context,
	workers int,
	minPartitions int,
	probeFirstPartition bool,
	startID, endID []byte,
	partitionFn func(partitionID, numPartitions int, next func() (BorrowedDocumentRecord, bool, error)) error,
) (resultErr error) {
	r.mu.Lock()
	if r.capture == nil || r.failure != nil || r.closing || r.visits == ^uint32(0) {
		r.mu.Unlock()
		return backenddb.ErrClosed
	}
	if r.domain.domain == nil {
		r.mu.Unlock()
		return nil
	}
	if len(startID) > page.PageSize || len(endID) > page.PageSize {
		r.mu.Unlock()
		return memtable.ErrCOWCapacity
	}
	typed := nativeTypedMeta(r.meta)
	reconstruct := nativeScanNeedsReconstruct(r.meta, typed)
	if workers > 1 && !reconstruct && r.domain.hasBase && r.domain.domain.baseRoot != 0 && !r.domain.domain.nativeParHasMemoryLayers() {
		_, hasValInto := r.capture.(nativePhysicalValueIntoReader)
		_, hasVal := r.capture.(backenddb.NativePhysicalValueReader)
		snap := r.capture.Snapshot()
		if snap != nil && (hasValInto || hasVal) {
			maxParts := workers * 4
			if maxParts < minPartitions {
				maxParts = minPartitions
			}
			ranges, err := snap.PartitionRootKeyRanges(r.domain.domain.baseRoot, startID, endID, maxParts)
			if err != nil {
				r.mu.Unlock()
				return err
			}
			if len(ranges) == 0 {
				r.mu.Unlock()
				return nil
			}
			if len(ranges) >= minPartitions {
				r.visits++
				capture := r.capture
				baseRoot := r.domain.domain.baseRoot
				r.mu.Unlock()
				defer func() {
					r.mu.Lock()
					r.visits--
					closeRequested := r.closing && r.visits == 0
					r.mu.Unlock()
					if closeRequested {
						resultErr = errors.Join(resultErr, r.Close())
					}
				}()
				return nativeParRunPartitions(ctx, capture, snap, baseRoot, ranges, workers, probeFirstPartition, partitionFn)
			}
		}
	}
	r.mu.Unlock()
	// Fallback to single-worker scanBorrowedDocumentsRange.
	return r.scanBorrowedDocumentsRange(ctx, 1, startID, endID, func(_ int, next func() (BorrowedDocumentRecord, bool, error)) error {
		err := partitionFn(0, 1, next)
		if errors.Is(err, ErrStopParallelPartitionScan) {
			return nil
		}
		return err
	})
}
