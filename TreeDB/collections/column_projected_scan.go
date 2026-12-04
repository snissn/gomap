package collections

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
)

// ProjectedColumnSlice holds one decoded column for a columnar part batch.
// Exactly one value slice (or Dict+DictBytes+DictCodes) is populated according
// to Kind. Valid is nil when every row in the batch is present and non-null.
type ProjectedColumnSlice struct {
	Name      string
	Kind      ColumnStoreValueType
	Int64s    []int64
	Float64s  []float64
	Bools     []bool
	Strings   []string
	Bytes     [][]byte
	Dict      []string
	DictBytes [][]byte
	DictCodes []int64
	Valid     []bool
	Missing   []bool // nil when no row in the batch is missing
}

// ProjectedColumnBatch is a batch of projected columnar slices for one physical
// typedcolumn part. Buffers are owned by the worker and reused across batches;
// callers must copy any bytes/strings retained past the callback return.
type ProjectedColumnBatch struct {
	Rows       int
	Columns    []ProjectedColumnSlice
	Visible    []bool // nil when all rows in the batch are visible (insert-only)
	PartIdx    int
	Granules   int
	Generation uint64
	PartID     uint64
}

// ColumnarBatchScanOptions controls parallel projected columnar scanning.
type ColumnarBatchScanOptions struct {
	Workers       int
	ReadIntegrity ColumnAssetReadIntegrity
}

// ColumnarBatchScanStats summarizes a completed parallel projected columnar scan.
type ColumnarBatchScanStats struct {
	RowsScanned     int64
	VisibleRows     int64
	GranulesScanned int64
	PartsScanned    int64
}

// ColumnarProjectedScanSupportsType reports whether a declared column store
// value type can be projected directly by ScanProjectedColumnsParallel.
func ColumnarProjectedScanSupportsType(vt ColumnStoreValueType) bool {
	switch vt {
	case ColumnStoreValueInt64,
		ColumnStoreValueInt32,
		ColumnStoreValueInt16,
		ColumnStoreValueInt8,
		ColumnStoreValueUint64,
		ColumnStoreValueUint32,
		ColumnStoreValueUint16,
		ColumnStoreValueUint8,
		ColumnStoreValueDouble,
		ColumnStoreValueFloat32,
		ColumnStoreValueBool,
		ColumnStoreValueString,
		ColumnStoreValueBytes:
		return true
	default:
		return false
	}
}

// ScanProjectedColumnsParallel scans only the requested declared typed columns
// directly from typedcolumn parts in parallel without reading primary row
// documents. It returns ErrColumnQueryPlanUnsupported fail-closed whenever the
// collection has no active typedcolumn parts, any requested column is not
// covered, or sorted-part mutation visibility is unsupported.
func (c *Collection) ScanProjectedColumnsParallel(
	ctx context.Context,
	columnNames []string,
	opts ColumnarBatchScanOptions,
	fn func(workerID int, batch *ProjectedColumnBatch) error,
) (ColumnarBatchScanStats, error) {
	if c == nil {
		return ColumnarBatchScanStats{}, errCollectionNil
	}
	if fn == nil {
		return ColumnarBatchScanStats{}, errors.New("collections: nil columnar batch visitor")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ColumnarBatchScanStats{}, err
	}

	view, closeView, err := c.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if closeView != nil {
		defer closeView()
	}
	if err != nil {
		return ColumnarBatchScanStats{}, err
	}
	if !view.ColumnStoreEnabled {
		return ColumnarBatchScanStats{}, fmt.Errorf("%w: column store not enabled", ErrColumnQueryPlanUnsupported)
	}
	if len(view.AssetRefs) == 0 {
		return ColumnarBatchScanStats{}, nil
	}
	if len(view.TypedColumnPartRefs) == 0 {
		return ColumnarBatchScanStats{}, fmt.Errorf("%w: no typed_column_part assets in manifest", ErrColumnQueryPlanUnsupported)
	}

	// Resolve requested column names against view.FullConfig.
	fields := columnStoreTypedColumnPartFields(view.FullConfig)
	fieldByName := make(map[string]TypedStorageField, len(fields)*2)
	for _, f := range fields {
		if f.Name != "" {
			fieldByName[f.Name] = f
		}
		if f.Path != "" {
			fieldByName[f.Path] = f
		}
	}
	resolvedNames := make([]string, len(columnNames))
	resolvedFields := make([]TypedStorageField, len(columnNames))
	for i, name := range columnNames {
		f, ok := fieldByName[name]
		if !ok {
			return ColumnarBatchScanStats{}, fmt.Errorf("%w: column %q not declared in typed storage", ErrColumnQueryPlanUnsupported, name)
		}
		if !ColumnarProjectedScanSupportsType(f.ValueType) {
			return ColumnarBatchScanStats{}, fmt.Errorf("%w: column %q value_type %q unsupported for columnar projection", ErrColumnQueryPlanUnsupported, name, f.ValueType)
		}
		colName := f.Name
		if colName == "" {
			colName = f.Path
		}
		resolvedNames[i] = colName
		resolvedFields[i] = f
	}

	refsByGeneration, err := typedColumnPhysicalQueryRefsByGeneration(view)
	if err != nil {
		return ColumnarBatchScanStats{}, fmt.Errorf("%w: %v", ErrColumnQueryPlanUnsupported, err)
	}
	if err := validateTypedColumnMultipartAssetPairing(refsByGeneration, view.AssetRefs); err != nil {
		return ColumnarBatchScanStats{}, fmt.Errorf("%w: %v", ErrColumnQueryPlanUnsupported, err)
	}

	var visState *typedColumnLatestVisibilityState
	if view.MutationParts != 0 {
		if typedColumnRefsHaveSortKey(refsByGeneration) {
			return ColumnarBatchScanStats{}, typedColumnSortedMutationVisibilityUnsupported("projected columnar scan")
		}
		visCache, err := newColumnPhysicalAssetReadCacheForView(view, opts.ReadIntegrity)
		if err != nil {
			return ColumnarBatchScanStats{}, err
		}
		var visDiag TypedColumnInt64PredicateScanDiagnostics
		visState, err = buildTypedColumnLatestVisibilityState(view, &visCache, &visDiag)
		_ = visCache.close()
		if err != nil {
			return ColumnarBatchScanStats{}, fmt.Errorf("%w: visibility state: %v", ErrColumnQueryPlanUnsupported, err)
		}
	}

	type partTask struct {
		partIdx  int
		physical columnManifestAssetRefForScan
		typedRef columnManifestAssetRefForScan
	}
	tasks := make([]partTask, 0, len(view.AssetRefs))
	for i, physical := range view.AssetRefs {
		if physical.Reason == ColumnPublishOperationDelete {
			continue
		}
		typedRef, ok := refsByGeneration[physical.Ref.Generation]
		if !ok {
			return ColumnarBatchScanStats{}, fmt.Errorf("%w: missing typed_column_part for generation %d", ErrColumnQueryPlanUnsupported, physical.Ref.Generation)
		}
		tasks = append(tasks, partTask{partIdx: i, physical: physical, typedRef: typedRef})
	}
	if len(tasks) == 0 {
		return ColumnarBatchScanStats{}, nil
	}

	workers := opts.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	if workers < 1 {
		workers = 1
	}
	if workers > len(tasks) {
		workers = len(tasks)
	}

	readIntegrity := opts.ReadIntegrity
	if readIntegrity == "" {
		readIntegrity = ColumnAssetReadIntegrityCachedVerify
	}

	var (
		nextTask        atomic.Int64
		rowsScanned     atomic.Int64
		visibleRows     atomic.Int64
		granulesScanned atomic.Int64
		partsScanned    atomic.Int64
		firstErr        error
		errOnce         sync.Once
		cancelFlag      atomic.Bool
		wg              sync.WaitGroup
	)
	setErr := func(e error) {
		if e != nil {
			errOnce.Do(func() {
				firstErr = e
				cancelFlag.Store(true)
			})
		}
	}

	adapterOpts := typedColumnAdapterOptions{
		Fields:        fields,
		SchemaVersion: uint32(view.FullConfig.SchemaHash),
	}

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			rc, err := newColumnPhysicalAssetReadCacheForView(view, readIntegrity)
			if err != nil {
				setErr(err)
				return
			}
			rc.returnViews = true
			defer func() { _ = rc.close() }()

			var rawScratch []byte
			scanDst := make(map[string][]int64, len(resolvedNames))
			var scanColNames []string
			batch := ProjectedColumnBatch{
				Columns: make([]ProjectedColumnSlice, len(resolvedNames)),
			}

			for {
				if cancelFlag.Load() || ctx.Err() != nil {
					if ctx.Err() != nil {
						setErr(ctx.Err())
					}
					return
				}
				idx := int(nextTask.Add(1) - 1)
				if idx >= len(tasks) {
					return
				}
				task := tasks[idx]
				raw, err := rc.read(task.typedRef.Ref, rawScratch)
				if err != nil {
					setErr(fmt.Errorf("collections: columnar scan read generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
					return
				}
				rawScratch = raw

				part, rowCount, granuleCount, err := typedColumnAdapterParseProjectedPart(adapterOpts, raw)
				if err != nil {
					setErr(fmt.Errorf("collections: columnar scan parse generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
					return
				}

				batch.Rows = rowCount
				batch.PartIdx = task.partIdx
				batch.Granules = granuleCount
				batch.Generation = task.typedRef.Ref.Generation
				batch.PartID = task.typedRef.Ref.PartID
				batch.Visible = nil

				visCount := int64(rowCount)
				if visState != nil && visState.resolver != nil {
					partVisIdx, ok := visState.resolver.byGeneration[task.physical.Ref.Generation]
					if !ok {
						// Entire part was overwritten/deleted.
						rowsScanned.Add(int64(rowCount))
						partsScanned.Add(1)
						continue
					}
					partVis := &visState.resolver.parts[partVisIdx]
					if cap(batch.Visible) < rowCount {
						batch.Visible = make([]bool, rowCount)
					} else {
						batch.Visible = batch.Visible[:rowCount]
					}
					visCount = 0
					for r := 0; r < rowCount; r++ {
						v := partVis.rowVisible(r)
						batch.Visible[r] = v
						if v {
							visCount++
						}
					}
					if visCount == 0 {
						rowsScanned.Add(int64(rowCount))
						partsScanned.Add(1)
						continue
					}
				}

				if err := typedColumnAdapterDecodeProjectedBatch(part, resolvedNames, resolvedFields, scanDst, &scanColNames, &batch); err != nil {
					setErr(err)
					return
				}

				rowsScanned.Add(int64(rowCount))
				visibleRows.Add(visCount)
				granulesScanned.Add(int64(batch.Granules))
				partsScanned.Add(1)

				if err := fn(workerID, &batch); err != nil {
					setErr(err)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	stats := ColumnarBatchScanStats{
		RowsScanned:     rowsScanned.Load(),
		VisibleRows:     visibleRows.Load(),
		GranulesScanned: granulesScanned.Load(),
		PartsScanned:    partsScanned.Load(),
	}
	if firstErr != nil {
		return stats, firstErr
	}
	return stats, nil
}
