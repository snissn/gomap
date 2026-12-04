package collections

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

// ProjectedColumnSlice holds one decoded column for a columnar part batch.
// Exactly one value slice (or Dict+DictCodes) is populated according to Kind.
// Valid is nil when every row in the batch is present and non-null.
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

				image, err := typedcolumn.ParseColumnPartImage(raw)
				if err != nil {
					setErr(fmt.Errorf("collections: columnar scan parse generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
					return
				}
				part, err := typedColumnAdapterPartFromImageWithoutRowLocators(adapterOpts, image)
				if err != nil {
					setErr(fmt.Errorf("collections: columnar scan adapter generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
					return
				}

				rowCount := part.Part.Descriptor.RowCount
				batch.Rows = rowCount
				batch.PartIdx = task.partIdx
				batch.Granules = len(part.Part.Descriptor.Granules)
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

				if err := decodeProjectedColumnBatch(part, resolvedNames, resolvedFields, scanDst, &scanColNames, &batch); err != nil {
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

func decodeProjectedColumnBatch(
	part *typedColumnAdapterPart,
	names []string,
	fields []TypedStorageField,
	scanDst map[string][]int64,
	scanColNames *[]string,
	batch *ProjectedColumnBatch,
) error {
	scanner := part.Part.NewScanner()
	rowCount := batch.Rows

	// Collect all non-nullable int64, bool, and dictionary-encoded string columns
	// into one ScanProjectedInto call reusing worker-local slice buffers.
	batchNames := (*scanColNames)[:0]
	for i, name := range names {
		field := fields[i]
		if field.Nullable {
			continue
		}
		col, ok := part.columnByName(name)
		if !ok {
			return fmt.Errorf("collections: columnar scan missing column %q", name)
		}
		switch field.ValueType {
		case ColumnStoreValueInt64, ColumnStoreValueBool:
			batchNames = append(batchNames, col.Definition.Name)
		case ColumnStoreValueString:
			if field.Dictionary && col.Definition.Encoding == typedcolumn.EncodingLowCardinalityUint32 {
				batchNames = append(batchNames, col.Definition.Name)
			}
		}
	}
	*scanColNames = batchNames

	var scanned typedcolumn.ProjectedScanResult
	if len(batchNames) > 0 {
		var err error
		scanned, err = scanner.ScanProjectedInto(scanDst, batchNames)
		if err != nil {
			return err
		}
	}

	for i, name := range names {
		field := fields[i]
		col, ok := part.columnByName(name)
		if !ok {
			return fmt.Errorf("collections: columnar scan missing column %q", name)
		}
		prev := batch.Columns[i]
		dst := ProjectedColumnSlice{
			Name: name,
			Kind: field.ValueType,
		}

		if !field.Nullable {
			switch field.ValueType {
			case ColumnStoreValueInt64:
				dst.Int64s = scanned.Columns[col.Definition.Name]
				batch.Columns[i] = dst
				continue

			case ColumnStoreValueBool:
				raw := scanned.Columns[col.Definition.Name]
				bools := prev.Bools
				if cap(bools) < len(raw) {
					bools = make([]bool, len(raw))
				} else {
					bools = bools[:len(raw)]
				}
				for r, v := range raw {
					bools[r] = v != 0
				}
				dst.Bools = bools
				batch.Columns[i] = dst
				continue

			case ColumnStoreValueString:
				if field.Dictionary && col.Definition.Encoding == typedcolumn.EncodingLowCardinalityUint32 {
					maxCode := int64(-1)
					for _, code := range col.Dictionary {
						if code > maxCode {
							maxCode = code
						}
					}
					if maxCode >= 0 && maxCode < int64(len(col.Dictionary))*2+1024 {
						dict := prev.Dict
						dictBytes := prev.DictBytes
						need := int(maxCode + 1)
						if cap(dict) < need {
							dict = make([]string, need)
							dictBytes = make([][]byte, need)
						} else {
							dict = dict[:need]
							dictBytes = dictBytes[:need]
							clear(dict)
							clear(dictBytes)
						}
						for s, code := range col.Dictionary {
							if code >= 0 && code <= maxCode {
								dict[code] = s
								dictBytes[code] = []byte(s)
							}
						}
						dst.Dict = dict
						dst.DictBytes = dictBytes
						dst.DictCodes = scanned.Columns[col.Definition.Name]
						batch.Columns[i] = dst
						continue
					}
				}
				if col.Definition.Encoding == typedcolumn.EncodingRawBytesOffsets {
					bc, err := part.Part.BytesColumn(col.Definition.Name, nil, nil)
					if err != nil {
						return err
					}
					strs := prev.Strings
					if cap(strs) < bc.Rows {
						strs = make([]string, bc.Rows)
					} else {
						strs = strs[:bc.Rows]
					}
					for r := 0; r < bc.Rows; r++ {
						rowBytes, err := bc.Row(r)
						if err != nil {
							return err
						}
						strs[r] = string(rowBytes)
					}
					dst.Strings = strs
					batch.Columns[i] = dst
					continue
				}

			case ColumnStoreValueBytes:
				bc, err := part.Part.BytesColumn(col.Definition.Name, nil, nil)
				if err != nil {
					return err
				}
				out := prev.Bytes
				if cap(out) < bc.Rows {
					out = make([][]byte, bc.Rows)
				} else {
					out = out[:bc.Rows]
				}
				for r := 0; r < bc.Rows; r++ {
					rowBytes, err := bc.Row(r)
					if err != nil {
						return err
					}
					out[r] = rowBytes
				}
				dst.Bytes = out
				batch.Columns[i] = dst
				continue
			}
		}

		// Generic fallback for nullable columns, floats, narrow ints, or alternative encodings.
		vals, err := part.scanColumnValues(col.Definition.Name)
		if err != nil {
			return err
		}
		if len(vals) != rowCount {
			return fmt.Errorf("collections: columnar scan column %q rows=%d want %d", name, len(vals), rowCount)
		}
		valid := make([]bool, rowCount)
		allValid := true
		switch field.ValueType {
		case ColumnStoreValueInt64, ColumnStoreValueInt32, ColumnStoreValueInt16, ColumnStoreValueInt8,
			ColumnStoreValueUint64, ColumnStoreValueUint32, ColumnStoreValueUint16, ColumnStoreValueUint8:
			ints := make([]int64, rowCount)
			for r, v := range vals {
				if !v.Present || v.Null {
					allValid = false
					continue
				}
				valid[r] = true
				switch field.ValueType {
				case ColumnStoreValueInt64:
					ints[r] = v.Int64
				case ColumnStoreValueInt32:
					ints[r] = int64(v.Int32)
				case ColumnStoreValueInt16:
					ints[r] = int64(v.Int16)
				case ColumnStoreValueInt8:
					ints[r] = int64(v.Int8)
				case ColumnStoreValueUint64:
					ints[r] = int64(v.Uint64)
				case ColumnStoreValueUint32:
					ints[r] = int64(v.Uint32)
				case ColumnStoreValueUint16:
					ints[r] = int64(v.Uint16)
				case ColumnStoreValueUint8:
					ints[r] = int64(v.Uint8)
				}
			}
			dst.Kind = ColumnStoreValueInt64
			dst.Int64s = ints
		case ColumnStoreValueDouble, ColumnStoreValueFloat32:
			flts := make([]float64, rowCount)
			for r, v := range vals {
				if !v.Present || v.Null {
					allValid = false
					continue
				}
				valid[r] = true
				if field.ValueType == ColumnStoreValueFloat32 {
					flts[r] = float64(v.Float32)
				} else {
					flts[r] = v.Double
				}
			}
			dst.Kind = ColumnStoreValueDouble
			dst.Float64s = flts
		case ColumnStoreValueBool:
			bools := make([]bool, rowCount)
			for r, v := range vals {
				if !v.Present || v.Null {
					allValid = false
					continue
				}
				valid[r] = true
				bools[r] = v.Bool
			}
			dst.Bools = bools
		case ColumnStoreValueString:
			strs := make([]string, rowCount)
			for r, v := range vals {
				if !v.Present || v.Null {
					allValid = false
					continue
				}
				valid[r] = true
				strs[r] = v.String
			}
			dst.Strings = strs
		case ColumnStoreValueBytes:
			out := make([][]byte, rowCount)
			for r, v := range vals {
				if !v.Present || v.Null {
					allValid = false
					continue
				}
				valid[r] = true
				out[r] = v.Bytes
			}
			dst.Bytes = out
		}
		if !allValid {
			dst.Valid = valid
		}
		batch.Columns[i] = dst
	}
	return nil
}
