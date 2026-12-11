package objstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/parquet-go/parquet-go/encoding"
	"github.com/parquet-go/parquet-go/format"
	"github.com/snissn/gomap/TreeDB/collections"
)

const (
	// ColumnSplitAssetName is the default relative asset name for the primary
	// ColumnSplit (T3CS) asset within a split.
	ColumnSplitAssetName = "cols.tcs"
	// ColdColumnSplitAssetName is the relative asset name for optional cold
	// columns emitted separately via ParquetSplitBuildOptions.ColdColumns.
	ColdColumnSplitAssetName = "extra.tcs"
	// TextV3AssetName is the default relative asset name for the optional
	// TextV3 (T3IX) inverted-index sidecar built alongside ColumnSplit assets.
	TextV3AssetName = "text_v3.tca"

	parquetSplitReadBatchRows = 512
)

// ParquetSplitSortKey specifies one column in a multi-key sort order used to
// partition and order rows within splits built by BuildSplitSetFromParquet.
type ParquetSplitSortKey struct {
	Column string
	Desc   bool
	// BucketDiv, when > 0 on a ColumnSplitInt64 column, compares floor-divided
	// buckets floorDiv(v, BucketDiv) instead of raw int64 values (for example
	// 60e9 for minute-bucket clustering).
	BucketDiv int64
}

// ParquetSplitBuildOptions configures BuildSplitSetFromParquet.
type ParquetSplitBuildOptions struct {
	// SetID optionally overrides SplitSetManifest.SetID.
	SetID string

	// Schema optionally specifies the ColumnSplit column schema. When empty,
	// the schema is inferred automatically from the first Parquet file's schema.
	Schema []collections.ColumnSplitColumnSpec

	// NumSplits targets a fixed number of splits when > 0.
	NumSplits int
	// TargetRowsPerSplit targets approximately this many rows per split when
	// NumSplits <= 0. When both NumSplits and TargetRowsPerSplit are <= 0, a
	// single split is emitted.
	TargetRowsPerSplit int

	// BlockRows configures the ColumnSplit block size in rows for cols.tcs
	// (default 4096).
	BlockRows int
	// ColdBlockRows optionally overrides the ColumnSplit block size in rows for
	// extra.tcs when ColdColumns is non-empty (defaults to BlockRows).
	ColdBlockRows int

	// SortKeys specifies the global multi-key ordering applied across all input
	// rows before slicing into splits. When empty, input Parquet file/row-group
	// order is preserved and splits are built in bounded-RAM streaming mode.
	SortKeys []ParquetSplitSortKey
	// WithinSplitSortKeys specifies a per-split multi-key ordering applied
	// independently inside each split after partitioning (compatible with both
	// global SortKeys and bounded-RAM streaming mode when SortKeys is empty).
	WithinSplitSortKeys []ParquetSplitSortKey

	// TimestampColumn names an int64/timestamp column whose per-split
	// [MinTimestamp, MaxTimestamp] populates SplitDescriptor for split pruning.
	TimestampColumn string
	// TimestampBucketDiv, when > 0 and Schema is auto-inferred, configures
	// bucketized RLE on TimestampColumn (for example 60e9 for minute buckets).
	TimestampBucketDiv int64

	// PartitionColumn names a string/dict column whose distinct non-empty values
	// per split populate SplitDescriptor.Services for split pruning.
	PartitionColumn string

	// TextIndexColumn, when non-empty, builds a native TextV3 inverted-index
	// asset ("text_v3.tca") in the exact same sorted docID order as cols.tcs.
	TextIndexColumn  string
	TextIndexOptions collections.TextV3WriterOptions

	// ColdColumns optionally names columns to place in a separate "extra.tcs"
	// ColumnSplit asset instead of the primary "cols.tcs" asset.
	ColdColumns []string

	// AutoCodecProfile sets the default AutoCodecProfile for ColumnSplit assets
	// (default collections.AutoCodecBalanced).
	AutoCodecProfile collections.AutoCodecProfile

	// CustomMeta optionally supplies extra key/value metadata merged into every
	// emitted SplitDescriptor.CustomMeta (caller map is never mutated).
	CustomMeta map[string]string

	// Concurrency bounds parallel Parquet ingest, split build, and upload work
	// (and in streaming mode bounds the number of splits resident in RAM).
	// Defaults to runtime.GOMAXPROCS(0) when <= 0.
	Concurrency int
}

// ParquetSplitBuildStats reports aggregate build and compression telemetry from
// BuildSplitSetFromParquetWithStats.
type ParquetSplitBuildStats struct {
	InputFiles           int
	InputParquetBytes    int64
	TotalRows            uint64
	NumSplits            int
	TotalAssetBytes      int64
	ColumnSplitBytes     int64
	ColdColumnSplitBytes int64
	TextV3Bytes          int64
	RawBlockBytes        int64
	CodecCounts          [3]int
	HexPackedBlocks      int
}

// OpenSplitColumnSplit opens a ColumnSplitReader for assetName (defaulting to
// ColumnSplitAssetName = "cols.tcs") from an opened SplitEntry.
func OpenSplitColumnSplit(entry *SplitEntry, assetName string) (*collections.ColumnSplitReader, error) {
	if entry == nil {
		return nil, errors.New("objstore: SplitEntry is nil")
	}
	if strings.TrimSpace(assetName) == "" {
		assetName = ColumnSplitAssetName
	}
	rd, ok := entry.AssetReader(assetName)
	if !ok {
		return nil, fmt.Errorf("objstore: split %q missing asset %q", entry.Descriptor.SplitID, assetName)
	}
	return collections.OpenColumnSplitReader(rd, rd.Size())
}

// OpenSplitTextV3 opens a TextV3Reader for assetName (defaulting to
// TextV3AssetName = "text_v3.tca") from an opened SplitEntry.
func OpenSplitTextV3(entry *SplitEntry, assetName string) (*collections.TextV3Reader, error) {
	if entry == nil {
		return nil, errors.New("objstore: SplitEntry is nil")
	}
	if strings.TrimSpace(assetName) == "" {
		assetName = TextV3AssetName
	}
	rd, ok := entry.AssetReader(assetName)
	if !ok {
		return nil, fmt.Errorf("objstore: split %q missing asset %q", entry.Descriptor.SplitID, assetName)
	}
	return collections.OpenTextV3Reader(rd, rd.Size())
}

// BuildSplitSetFromParquet streams Parquet files matching patterns in parallel,
// partitions and sorts rows into immutable splits, builds native ColumnSplit
// asset(s) (backed by AutoCodec) plus an optional TextV3 full-text sidecar,
// uploads all assets with SHA-256 verification to backend under prefix, and
// atomically publishes <prefix>/splitset.json.
func BuildSplitSetFromParquet(
	ctx context.Context,
	backend Backend,
	prefix string,
	patterns []string,
	opts ParquetSplitBuildOptions,
) (*SplitSetManifest, error) {
	manifest, _, err := BuildSplitSetFromParquetWithStats(ctx, backend, prefix, patterns, opts)
	return manifest, err
}

// BuildSplitSetFromParquetWithStats is identical to BuildSplitSetFromParquet
// and additionally returns build and AutoCodec telemetry.
func BuildSplitSetFromParquetWithStats(
	ctx context.Context,
	backend Backend,
	prefix string,
	patterns []string,
	opts ParquetSplitBuildOptions,
) (*SplitSetManifest, *ParquetSplitBuildStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if backend == nil {
		return nil, nil, errors.New("objstore: backend is nil")
	}
	if len(patterns) == 0 {
		return nil, nil, errors.New("objstore: at least one parquet pattern is required")
	}

	paths, totalParquetBytes, err := expandParquetPatterns(patterns)
	if err != nil {
		return nil, nil, err
	}

	concurrency := opts.Concurrency
	if concurrency <= 0 {
		concurrency = runtime.GOMAXPROCS(0)
	}
	if concurrency < 1 {
		concurrency = 1
	}

	// Resolve schema (explicit or auto-inferred from the first Parquet file).
	schema, err := resolveParquetSplitSchema(paths[0], opts)
	if err != nil {
		return nil, nil, err
	}

	colByName := make(map[string]int, len(schema))
	for i, spec := range schema {
		if spec.Name == "" {
			return nil, nil, fmt.Errorf("objstore: schema column %d has empty name", i)
		}
		if _, dup := colByName[spec.Name]; dup {
			return nil, nil, fmt.Errorf("objstore: duplicate schema column %q", spec.Name)
		}
		colByName[spec.Name] = i
	}

	// Validate options against resolved schema.
	sortSpecs, err := resolveParquetSortKeys("SortKey", opts.SortKeys, schema, colByName)
	if err != nil {
		return nil, nil, err
	}
	withinSortSpecs, err := resolveParquetSortKeys("WithinSplitSortKey", opts.WithinSplitSortKeys, schema, colByName)
	if err != nil {
		return nil, nil, err
	}

	tsColIdx := -1
	if opts.TimestampColumn != "" {
		idx, ok := colByName[opts.TimestampColumn]
		if !ok {
			return nil, nil, fmt.Errorf("objstore: TimestampColumn %q not found in schema", opts.TimestampColumn)
		}
		if schema[idx].Type != collections.ColumnSplitInt64 {
			return nil, nil, fmt.Errorf("objstore: TimestampColumn %q must be int64, got %s", opts.TimestampColumn, schema[idx].Type)
		}
		tsColIdx = idx
	}

	partColIdx := -1
	if opts.PartitionColumn != "" {
		idx, ok := colByName[opts.PartitionColumn]
		if !ok {
			return nil, nil, fmt.Errorf("objstore: PartitionColumn %q not found in schema", opts.PartitionColumn)
		}
		if schema[idx].Type != collections.ColumnSplitDictString && schema[idx].Type != collections.ColumnSplitString {
			return nil, nil, fmt.Errorf("objstore: PartitionColumn %q must be string or dict_string, got %s", opts.PartitionColumn, schema[idx].Type)
		}
		partColIdx = idx
	}

	textColIdx := -1
	if opts.TextIndexColumn != "" {
		idx, ok := colByName[opts.TextIndexColumn]
		if !ok {
			return nil, nil, fmt.Errorf("objstore: TextIndexColumn %q not found in schema", opts.TextIndexColumn)
		}
		if schema[idx].Type != collections.ColumnSplitString && schema[idx].Type != collections.ColumnSplitDictString {
			return nil, nil, fmt.Errorf("objstore: TextIndexColumn %q must be string or dict_string, got %s", opts.TextIndexColumn, schema[idx].Type)
		}
		textColIdx = idx
	}

	// Partition schema into primary ("cols.tcs") and optional cold ("extra.tcs").
	coldSet := make(map[string]struct{}, len(opts.ColdColumns))
	for _, name := range opts.ColdColumns {
		if _, ok := colByName[name]; !ok {
			return nil, nil, fmt.Errorf("objstore: ColdColumn %q not found in schema", name)
		}
		coldSet[name] = struct{}{}
	}
	var hotSchema, coldSchema []collections.ColumnSplitColumnSpec
	var hotOrigIdx, coldOrigIdx []int
	for i, spec := range schema {
		if _, isCold := coldSet[spec.Name]; isCold {
			coldSchema = append(coldSchema, spec)
			coldOrigIdx = append(coldOrigIdx, i)
		} else {
			hotSchema = append(hotSchema, spec)
			hotOrigIdx = append(hotOrigIdx, i)
		}
	}
	if len(hotSchema) == 0 && len(coldSchema) > 0 {
		return nil, nil, errors.New("objstore: ColdColumns cannot exclude every column from primary cols.tcs asset")
	}

	// Validate cross-column references don't cross hot/cold asset boundary.
	for _, spec := range schema {
		_, srcCold := coldSet[spec.Name]
		if spec.PartitionKeyColumn != "" {
			if _, ok := colByName[spec.PartitionKeyColumn]; !ok {
				return nil, nil, fmt.Errorf("objstore: column %q references unknown PartitionKeyColumn %q", spec.Name, spec.PartitionKeyColumn)
			}
			_, refCold := coldSet[spec.PartitionKeyColumn]
			if srcCold != refCold {
				return nil, nil, fmt.Errorf("objstore: column %q and PartitionKeyColumn %q must reside in the same asset (hot vs cold)", spec.Name, spec.PartitionKeyColumn)
			}
		}
		if spec.BoundsUint8Column != "" {
			if _, ok := colByName[spec.BoundsUint8Column]; !ok {
				return nil, nil, fmt.Errorf("objstore: column %q references unknown BoundsUint8Column %q", spec.Name, spec.BoundsUint8Column)
			}
			_, refCold := coldSet[spec.BoundsUint8Column]
			if srcCold != refCold {
				return nil, nil, fmt.Errorf("objstore: column %q and BoundsUint8Column %q must reside in the same asset (hot vs cold)", spec.Name, spec.BoundsUint8Column)
			}
		}
	}

	stats := &ParquetSplitBuildStats{
		InputFiles:        len(paths),
		InputParquetBytes: totalParquetBytes,
	}

	var (
		descriptors []SplitDescriptor
		splitStats  []ParquetSplitBuildStats
		totalRows   int64
	)

	if len(sortSpecs) == 0 {
		// Bounded-RAM O(R) parallel streaming mode: scan lightweight row-group
		// metadata to determine exact split sizes and partition splits into
		// disjoint row-group-aligned execution units. Splits aligned on row-group
		// boundaries execute independently in parallel inside the unified
		// Concurrency-bounded worker pool; any consecutive splits straddling a
		// row group form one sequential forward-streaming unit in the same pool.
		// Guarantees O(R) total work (zero prefix rescanning), <= Concurrency
		// open FDs, and <= Concurrency splits resident in RAM.
		rgMetas, scannedRows, err := scanParquetRowGroupMeta(ctx, paths, schema)
		if err != nil {
			return nil, nil, err
		}
		totalRows = scannedRows
		stats.TotalRows = uint64(totalRows)
		if totalRows == 0 {
			published, err := PublishSplitSetManifest(ctx, backend, prefix, &SplitSetManifest{
				SetID:  opts.SetID,
				Splits: []SplitDescriptor{},
			})
			if err != nil {
				return nil, nil, err
			}
			return published, stats, nil
		}

		numSplits := computeNumSplits(totalRows, opts.NumSplits, opts.TargetRowsPerSplit)
		stats.NumSplits = numSplits

		splitSizes := make([]int, numSplits)
		baseRows := totalRows / int64(numSplits)
		remRows := totalRows % int64(numSplits)
		for s := 0; s < numSplits; s++ {
			sz := baseRows
			if int64(s) < remRows {
				sz++
			}
			if uint64(sz) > uint64(math.MaxUint32) {
				return nil, nil, fmt.Errorf("objstore: split %d row count %d exceeds uint32 ColumnSplit limit", s, sz)
			}
			splitSizes[s] = int(sz)
		}

		units := buildStreamPlanUnits(rgMetas, splitSizes)
		descriptors = make([]SplitDescriptor, numSplits)
		splitStats = make([]ParquetSplitBuildStats, numSplits)

		runCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		var (
			nextUnit atomic.Int64
			errOnce  sync.Once
			firstErr error
			wg       sync.WaitGroup
		)
		recordErr := func(e error) {
			if e == nil {
				return
			}
			errOnce.Do(func() {
				firstErr = e
				cancel()
			})
		}

		finishSplit := func(splitIdx int, tbl *parquetColumnarTable) error {
			if err := runCtx.Err(); err != nil {
				return err
			}
			var rowOrder []int
			if len(withinSortSpecs) > 0 {
				rowOrder = make([]int, tbl.rowCount)
				for i := range rowOrder {
					rowOrder[i] = i
				}
				sortRowOrder(rowOrder, tbl, withinSortSpecs)
			}
			desc, ss, err := buildAndUploadOneSplit(
				runCtx,
				backend,
				prefix,
				splitIdx,
				rowOrder,
				tbl,
				schema,
				hotSchema,
				hotOrigIdx,
				coldSchema,
				coldOrigIdx,
				tsColIdx,
				partColIdx,
				textColIdx,
				opts,
			)
			if err != nil {
				return err
			}
			descriptors[splitIdx] = desc
			splitStats[splitIdx] = ss
			return nil
		}

		type pqStreamFinishJob struct {
			splitIdx int
			tbl      *parquetColumnarTable
		}

		hasMultiSplitUnit := false
		for _, u := range units {
			if u.lastSplit-u.firstSplit > 1 {
				hasMultiSplitUnit = true
				break
			}
		}

		workers := min(concurrency, len(units))
		var (
			finishCh    chan pqStreamFinishJob
			residentSem chan struct{}
			finishWg    sync.WaitGroup
		)
		if hasMultiSplitUnit && concurrency > 1 {
			finishCh = make(chan pqStreamFinishJob)
			// Bound total live split tables across readers and finishers to <= concurrency+1
			// while keeping full concurrency-way sort/index/compress parallelism even when
			// all splits fall into a single straddling streaming unit (len(units) == 1).
			residentSem = make(chan struct{}, concurrency+1)
			finishWorkers := min(concurrency, numSplits)
			finishWg.Add(finishWorkers)
			for w := 0; w < finishWorkers; w++ {
				go func() {
					defer finishWg.Done()
					for job := range finishCh {
						func() {
							defer func() { <-residentSem }()
							if runCtx.Err() != nil {
								return
							}
							if err := finishSplit(job.splitIdx, job.tbl); err != nil {
								recordErr(err)
							}
						}()
					}
				}()
			}
		}

		acquireResident := func() error {
			if residentSem == nil {
				return nil
			}
			select {
			case residentSem <- struct{}{}:
				return nil
			case <-runCtx.Done():
				return runCtx.Err()
			}
		}
		releaseResident := func() {
			if residentSem != nil {
				<-residentSem
			}
		}

		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func() {
				defer wg.Done()
				for {
					if runCtx.Err() != nil {
						return
					}
					uIdx := int(nextUnit.Add(1) - 1)
					if uIdx >= len(units) {
						return
					}
					u := units[uIdx]
					unitRGs := rgMetas[u.rgStart:u.rgEnd]
					if u.lastSplit-u.firstSplit == 1 {
						if err := acquireResident(); err != nil {
							return
						}
						err := func() error {
							defer releaseResident()
							tbl := newParquetColumnarTable(schema, splitSizes[u.firstSplit])
							if err := readParquetRGsIntoTable(runCtx, unitRGs, schema, tbl); err != nil {
								return err
							}
							if tbl.rowCount != splitSizes[u.firstSplit] {
								return fmt.Errorf("objstore: split %d read %d rows, expected %d", u.firstSplit, tbl.rowCount, splitSizes[u.firstSplit])
							}
							return finishSplit(u.firstSplit, tbl)
						}()
						if err != nil {
							recordErr(err)
							return
						}
					} else if finishCh == nil {
						if err := streamParquetUnitToSplits(
							runCtx,
							unitRGs,
							u.firstSplit,
							splitSizes[u.firstSplit:u.lastSplit],
							schema,
							finishSplit,
						); err != nil {
							recordErr(err)
							return
						}
					} else {
						if err := acquireResident(); err != nil {
							return
						}
						hasSlot := true
						err := func() error {
							defer func() {
								if hasSlot {
									releaseResident()
								}
							}()
							dispatchSplit := func(splitIdx int, tbl *parquetColumnarTable) error {
								select {
								case finishCh <- pqStreamFinishJob{splitIdx: splitIdx, tbl: tbl}:
									hasSlot = false
								case <-runCtx.Done():
									return runCtx.Err()
								}
								if splitIdx+1 < u.lastSplit {
									if err := acquireResident(); err != nil {
										return err
									}
									hasSlot = true
								}
								return nil
							}
							return streamParquetUnitToSplits(
								runCtx,
								unitRGs,
								u.firstSplit,
								splitSizes[u.firstSplit:u.lastSplit],
								schema,
								dispatchSplit,
							)
						}()
						if err != nil {
							recordErr(err)
							return
						}
					}
				}
			}()
		}
		wg.Wait()
		if finishCh != nil {
			close(finishCh)
			finishWg.Wait()
		}

		if firstErr != nil {
			return nil, nil, firstErr
		}
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
	} else {
		// Global sort mode: stream all Parquet files/row groups into memory,
		// sort globally by SortKeys, partition into splits, and optionally apply
		// WithinSplitSortKeys independently inside each split.
		table, err := readParquetFilesToColumnarTable(ctx, paths, schema, concurrency)
		if err != nil {
			return nil, nil, err
		}
		totalRows = int64(table.rowCount)
		stats.TotalRows = uint64(totalRows)

		if table.rowCount == 0 {
			published, err := PublishSplitSetManifest(ctx, backend, prefix, &SplitSetManifest{
				SetID:  opts.SetID,
				Splits: []SplitDescriptor{},
			})
			if err != nil {
				return nil, nil, err
			}
			return published, stats, nil
		}

		order := make([]int, table.rowCount)
		for i := range order {
			order[i] = i
		}
		sortRowOrder(order, table, sortSpecs)

		numSplits := computeNumSplits(totalRows, opts.NumSplits, opts.TargetRowsPerSplit)
		stats.NumSplits = numSplits

		type splitTask struct {
			splitIdx int
			start    int
			end      int
		}
		tasks := make([]splitTask, numSplits)
		baseRows := table.rowCount / numSplits
		remRows := table.rowCount % numSplits
		cursor := 0
		for s := 0; s < numSplits; s++ {
			sz := baseRows
			if s < remRows {
				sz++
			}
			tasks[s] = splitTask{splitIdx: s, start: cursor, end: cursor + sz}
			cursor += sz
		}

		descriptors = make([]SplitDescriptor, numSplits)
		splitStats = make([]ParquetSplitBuildStats, numSplits)

		runCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		var (
			nextTask atomic.Int64
			errOnce  sync.Once
			firstErr error
			wg       sync.WaitGroup
		)

		workers := min(concurrency, numSplits)
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func() {
				defer wg.Done()
				for {
					if runCtx.Err() != nil {
						return
					}
					idx := int(nextTask.Add(1) - 1)
					if idx >= len(tasks) {
						return
					}
					tk := tasks[idx]
					rowOrder := order[tk.start:tk.end]
					if len(withinSortSpecs) > 0 {
						rowOrder = slices.Clone(rowOrder)
						sortRowOrder(rowOrder, table, withinSortSpecs)
					}
					desc, ss, err := buildAndUploadOneSplit(
						runCtx,
						backend,
						prefix,
						tk.splitIdx,
						rowOrder,
						table,
						schema,
						hotSchema,
						hotOrigIdx,
						coldSchema,
						coldOrigIdx,
						tsColIdx,
						partColIdx,
						textColIdx,
						opts,
					)
					if err != nil {
						errOnce.Do(func() {
							firstErr = err
							cancel()
						})
						return
					}
					descriptors[tk.splitIdx] = desc
					splitStats[tk.splitIdx] = ss
				}
			}()
		}
		wg.Wait()

		if firstErr != nil {
			return nil, nil, firstErr
		}
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
	}

	for _, ss := range splitStats {
		stats.TotalAssetBytes += ss.TotalAssetBytes
		stats.ColumnSplitBytes += ss.ColumnSplitBytes
		stats.ColdColumnSplitBytes += ss.ColdColumnSplitBytes
		stats.TextV3Bytes += ss.TextV3Bytes
		stats.RawBlockBytes += ss.RawBlockBytes
		stats.HexPackedBlocks += ss.HexPackedBlocks
		for c := 0; c < 3; c++ {
			stats.CodecCounts[c] += ss.CodecCounts[c]
		}
	}

	manifest := &SplitSetManifest{
		SetID:      opts.SetID,
		TotalRows:  uint64(totalRows),
		TotalBytes: stats.TotalAssetBytes,
		Splits:     descriptors,
	}
	published, err := PublishSplitSetManifest(ctx, backend, prefix, manifest)
	if err != nil {
		return nil, nil, err
	}
	return published, stats, nil
}

func resolveParquetSortKeys(
	label string,
	keys []ParquetSplitSortKey,
	schema []collections.ColumnSplitColumnSpec,
	colByName map[string]int,
) ([]resolvedSortKey, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	out := make([]resolvedSortKey, len(keys))
	for i, sk := range keys {
		idx, ok := colByName[sk.Column]
		if !ok {
			return nil, fmt.Errorf("objstore: %s column %q not found in schema", label, sk.Column)
		}
		if schema[idx].Type == collections.ColumnSplitStringMap {
			return nil, fmt.Errorf("objstore: %s column %q cannot have type string_map", label, sk.Column)
		}
		if sk.BucketDiv < 0 {
			return nil, fmt.Errorf("objstore: %s column %q has negative BucketDiv %d", label, sk.Column, sk.BucketDiv)
		}
		if sk.BucketDiv > 0 && schema[idx].Type != collections.ColumnSplitInt64 {
			return nil, fmt.Errorf("objstore: %s column %q BucketDiv requires int64, got %s", label, sk.Column, schema[idx].Type)
		}
		out[i] = resolvedSortKey{
			colIdx:    idx,
			colType:   schema[idx].Type,
			desc:      sk.Desc,
			bucketDiv: sk.BucketDiv,
		}
	}
	return out, nil
}

func sortRowOrder(order []int, table *parquetColumnarTable, specs []resolvedSortKey) {
	slices.SortFunc(order, func(ri, rj int) int {
		for _, sk := range specs {
			cmp := compareTableValues(table, sk.colIdx, sk.colType, sk.bucketDiv, ri, rj)
			if cmp != 0 {
				if sk.desc {
					return -cmp
				}
				return cmp
			}
		}
		if ri < rj {
			return -1
		}
		if ri > rj {
			return 1
		}
		return 0
	})
}

func computeNumSplits(totalRows int64, numSplits, targetRowsPerSplit int) int {
	if totalRows <= 0 {
		return 0
	}
	n := int64(1)
	if numSplits > 0 {
		n = int64(numSplits)
	} else if targetRowsPerSplit > 0 {
		t := int64(targetRowsPerSplit)
		n = (totalRows + t - 1) / t
	}
	if n < 1 {
		n = 1
	}
	if n > totalRows {
		n = totalRows
	}
	return int(n)
}

func buildAndUploadOneSplit(
	ctx context.Context,
	backend Backend,
	rootPrefix string,
	splitIdx int,
	rowOrder []int,
	table *parquetColumnarTable,
	fullSchema []collections.ColumnSplitColumnSpec,
	hotSchema []collections.ColumnSplitColumnSpec,
	hotOrigIdx []int,
	coldSchema []collections.ColumnSplitColumnSpec,
	coldOrigIdx []int,
	tsColIdx int,
	partColIdx int,
	textColIdx int,
	opts ParquetSplitBuildOptions,
) (SplitDescriptor, ParquetSplitBuildStats, error) {
	var (
		desc SplitDescriptor
		ss   ParquetSplitBuildStats
	)
	if err := ctx.Err(); err != nil {
		return desc, ss, err
	}

	splitID := fmt.Sprintf("split-%04d", splitIdx)
	splitRelPrefix := fmt.Sprintf("splits/%s", splitID)
	splitRows := len(rowOrder)
	if rowOrder == nil {
		splitRows = table.rowCount
	}

	// 1. Build primary ColumnSplit asset ("cols.tcs").
	hotBuf, hotStats, err := buildColumnSplitAssetBytes(hotSchema, hotOrigIdx, rowOrder, table, opts.BlockRows, opts.AutoCodecProfile)
	if err != nil {
		return desc, ss, fmt.Errorf("objstore: build %s %s: %w", splitID, ColumnSplitAssetName, err)
	}
	hotRef, err := uploadSplitAsset(ctx, backend, rootPrefix, splitRelPrefix, ColumnSplitAssetName, hotBuf)
	if err != nil {
		return desc, ss, fmt.Errorf("objstore: upload %s %s: %w", splitID, ColumnSplitAssetName, err)
	}
	assets := make([]RemoteObjectRef, 0, 3)
	assets = append(assets, hotRef)
	ss.ColumnSplitBytes += int64(len(hotBuf))
	ss.TotalAssetBytes += int64(len(hotBuf))
	ss.RawBlockBytes += hotStats.RawBlockBytes
	ss.HexPackedBlocks += hotStats.HexPackedBlocks
	for c := 0; c < 3; c++ {
		ss.CodecCounts[c] += hotStats.CodecCounts[c]
	}

	// 2. Build optional cold ColumnSplit asset ("extra.tcs").
	if len(coldSchema) > 0 {
		coldBlockRows := opts.ColdBlockRows
		if coldBlockRows <= 0 {
			coldBlockRows = opts.BlockRows
		}
		coldBuf, coldStats, err := buildColumnSplitAssetBytes(coldSchema, coldOrigIdx, rowOrder, table, coldBlockRows, opts.AutoCodecProfile)
		if err != nil {
			return desc, ss, fmt.Errorf("objstore: build %s %s: %w", splitID, ColdColumnSplitAssetName, err)
		}
		coldRef, err := uploadSplitAsset(ctx, backend, rootPrefix, splitRelPrefix, ColdColumnSplitAssetName, coldBuf)
		if err != nil {
			return desc, ss, fmt.Errorf("objstore: upload %s %s: %w", splitID, ColdColumnSplitAssetName, err)
		}
		assets = append(assets, coldRef)
		ss.ColdColumnSplitBytes += int64(len(coldBuf))
		ss.TotalAssetBytes += int64(len(coldBuf))
		ss.RawBlockBytes += coldStats.RawBlockBytes
		ss.HexPackedBlocks += coldStats.HexPackedBlocks
		for c := 0; c < 3; c++ {
			ss.CodecCounts[c] += coldStats.CodecCounts[c]
		}
	}

	// 3. Build optional TextV3 inverted-index asset ("text_v3.tca") in exact docID order.
	if textColIdx >= 0 {
		tw := collections.NewTextV3Writer(opts.TextIndexOptions)
		textCol := &table.cols[textColIdx]
		if rowOrder == nil {
			for docID, s := range textCol.strVals {
				if err := tw.AddDocument(uint32(docID), s); err != nil {
					return desc, ss, fmt.Errorf("objstore: index %s doc %d: %w", splitID, docID, err)
				}
			}
		} else {
			for docID, r := range rowOrder {
				if err := tw.AddDocument(uint32(docID), textCol.strVals[r]); err != nil {
					return desc, ss, fmt.Errorf("objstore: index %s doc %d: %w", splitID, docID, err)
				}
			}
		}
		var textBuf bytes.Buffer
		if _, err := tw.WriteTo(&textBuf); err != nil {
			return desc, ss, fmt.Errorf("objstore: write %s %s: %w", splitID, TextV3AssetName, err)
		}
		textBytes := textBuf.Bytes()
		textRef, err := uploadSplitAsset(ctx, backend, rootPrefix, splitRelPrefix, TextV3AssetName, textBytes)
		if err != nil {
			return desc, ss, fmt.Errorf("objstore: upload %s %s: %w", splitID, TextV3AssetName, err)
		}
		assets = append(assets, textRef)
		ss.TextV3Bytes += int64(len(textBytes))
		ss.TotalAssetBytes += int64(len(textBytes))
	}

	// 4. Populate SplitDescriptor pruning metadata (MinTimestamp/MaxTimestamp, Services).
	var minTS, maxTS int64
	if splitRows > 0 {
		if tsColIdx >= 0 {
			tsVals := table.cols[tsColIdx].i64Vals
			if rowOrder == nil {
				minTS = tsVals[0]
				maxTS = minTS
				for _, v := range tsVals[1:] {
					if v < minTS {
						minTS = v
					}
					if v > maxTS {
						maxTS = v
					}
				}
			} else {
				minTS = tsVals[rowOrder[0]]
				maxTS = minTS
				for _, r := range rowOrder[1:] {
					v := tsVals[r]
					if v < minTS {
						minTS = v
					}
					if v > maxTS {
						maxTS = v
					}
				}
			}
		} else {
			// TimestampColumn is unset: record full int64 range so PruneSplits
			// never erroneously drops this split for positive MinTimestamp or
			// negative MaxTimestamp filters.
			minTS = math.MinInt64
			maxTS = math.MaxInt64
		}
	}

	var services []string
	if partColIdx >= 0 && splitRows > 0 {
		partVals := table.cols[partColIdx].strVals
		seen := make(map[string]struct{}, 16)
		if rowOrder == nil {
			for _, s := range partVals {
				if _, ok := seen[s]; !ok {
					seen[s] = struct{}{}
					// Clone partition strings so SplitDescriptor.Services never
					// pins a split's chunked string arena in memory after upload.
					services = append(services, strings.Clone(s))
				}
			}
		} else {
			for _, r := range rowOrder {
				s := partVals[r]
				if _, ok := seen[s]; !ok {
					seen[s] = struct{}{}
					// Clone partition strings so SplitDescriptor.Services never
					// pins a split's chunked string arena in memory after upload.
					services = append(services, strings.Clone(s))
				}
			}
		}
		slices.Sort(services)
	}

	_ = fullSchema
	customMeta := make(map[string]string, 2+len(opts.CustomMeta))
	customMeta["format"] = "columnsplit-v1"
	customMeta["autocodec_profile"] = opts.AutoCodecProfile.String()
	for k, v := range opts.CustomMeta {
		customMeta[k] = v
	}
	desc = SplitDescriptor{
		SplitID:      splitID,
		Prefix:       splitRelPrefix,
		RowCount:     uint64(splitRows),
		MinTimestamp: minTS,
		MaxTimestamp: maxTS,
		Services:     services,
		TotalBytes:   ss.TotalAssetBytes,
		Assets:       assets,
		CustomMeta:   customMeta,
	}
	return desc, ss, nil
}

func buildColumnSplitAssetBytes(
	schema []collections.ColumnSplitColumnSpec,
	origIdx []int,
	rowOrder []int,
	table *parquetColumnarTable,
	blockRows int,
	profile collections.AutoCodecProfile,
) ([]byte, collections.ColumnSplitWriteStats, error) {
	w, err := collections.NewColumnSplitWriter(collections.ColumnSplitWriterOptions{
		Schema:       schema,
		BlockRows:    blockRows,
		CodecProfile: profile,
	})
	if err != nil {
		return nil, collections.ColumnSplitWriteStats{}, err
	}

	n := len(rowOrder)
	for ci, spec := range schema {
		src := &table.cols[origIdx[ci]]
		if rowOrder == nil {
			switch spec.Type {
			case collections.ColumnSplitInt64:
				if err := w.AppendInt64(ci, src.i64Vals); err != nil {
					return nil, collections.ColumnSplitWriteStats{}, err
				}
			case collections.ColumnSplitUint8:
				if err := w.AppendUint8(ci, src.u8Vals); err != nil {
					return nil, collections.ColumnSplitWriteStats{}, err
				}
			case collections.ColumnSplitDictString:
				if err := w.AppendDictString(ci, src.strVals); err != nil {
					return nil, collections.ColumnSplitWriteStats{}, err
				}
			case collections.ColumnSplitString:
				if err := w.AppendString(ci, src.strVals); err != nil {
					return nil, collections.ColumnSplitWriteStats{}, err
				}
			case collections.ColumnSplitBytes:
				if err := w.AppendBytes(ci, src.bytesVals); err != nil {
					return nil, collections.ColumnSplitWriteStats{}, err
				}
			case collections.ColumnSplitStringMap:
				if err := w.AppendStringMapPairs(ci, src.mapKeys, src.mapVals, src.mapRowEnds); err != nil {
					return nil, collections.ColumnSplitWriteStats{}, err
				}
			}
			continue
		}
		switch spec.Type {
		case collections.ColumnSplitInt64:
			vals := make([]int64, n)
			for i, r := range rowOrder {
				vals[i] = src.i64Vals[r]
			}
			if err := w.AppendInt64(ci, vals); err != nil {
				return nil, collections.ColumnSplitWriteStats{}, err
			}
		case collections.ColumnSplitUint8:
			vals := make([]uint8, n)
			for i, r := range rowOrder {
				vals[i] = src.u8Vals[r]
			}
			if err := w.AppendUint8(ci, vals); err != nil {
				return nil, collections.ColumnSplitWriteStats{}, err
			}
		case collections.ColumnSplitDictString:
			vals := make([]string, n)
			for i, r := range rowOrder {
				vals[i] = src.strVals[r]
			}
			if err := w.AppendDictString(ci, vals); err != nil {
				return nil, collections.ColumnSplitWriteStats{}, err
			}
		case collections.ColumnSplitString:
			vals := make([]string, n)
			for i, r := range rowOrder {
				vals[i] = src.strVals[r]
			}
			if err := w.AppendString(ci, vals); err != nil {
				return nil, collections.ColumnSplitWriteStats{}, err
			}
		case collections.ColumnSplitBytes:
			vals := make([][]byte, n)
			for i, r := range rowOrder {
				vals[i] = src.bytesVals[r]
			}
			if err := w.AppendBytes(ci, vals); err != nil {
				return nil, collections.ColumnSplitWriteStats{}, err
			}
		case collections.ColumnSplitStringMap:
			var totalPairs uint64
			for _, r := range rowOrder {
				var start uint32
				if r > 0 {
					start = src.mapRowEnds[r-1]
				}
				totalPairs += uint64(src.mapRowEnds[r] - start)
			}
			if totalPairs > uint64(math.MaxUint32) {
				return nil, collections.ColumnSplitWriteStats{}, fmt.Errorf("objstore: string_map column %q exceeds max uint32 entries", spec.Name)
			}
			var keys, vals []string
			if totalPairs > 0 {
				keys = make([]string, 0, int(totalPairs))
				vals = make([]string, 0, int(totalPairs))
			}
			ends := make([]uint32, n)
			for i, r := range rowOrder {
				var start uint32
				if r > 0 {
					start = src.mapRowEnds[r-1]
				}
				end := src.mapRowEnds[r]
				if end > start {
					keys = append(keys, src.mapKeys[start:end]...)
					vals = append(vals, src.mapVals[start:end]...)
				}
				ends[i] = uint32(len(keys))
			}
			if err := w.AppendStringMapPairs(ci, keys, vals, ends); err != nil {
				return nil, collections.ColumnSplitWriteStats{}, err
			}
		}
	}

	var buf bytes.Buffer
	st, err := w.Finish(&buf)
	if err != nil {
		return nil, st, err
	}
	return buf.Bytes(), st, nil
}

func uploadSplitAsset(
	ctx context.Context,
	backend Backend,
	rootPrefix string,
	splitRelPrefix string,
	assetPath string,
	data []byte,
) (RemoteObjectRef, error) {
	sha := sha256HexBytes(data)
	objKey := fmt.Sprintf("objects/%s/%s", sha[:16], assetPath)
	fullKey := joinPrefixKey(rootPrefix, splitRelPrefix, objKey)
	if err := backend.Put(ctx, fullKey, data, "application/octet-stream"); err != nil {
		return RemoteObjectRef{}, err
	}
	return RemoteObjectRef{
		Path:      assetPath,
		ObjectKey: objKey,
		Bytes:     int64(len(data)),
		SHA256:    sha,
	}, nil
}

// --- Pattern Expansion & Schema Inference ---

func expandParquetPatterns(patterns []string) ([]string, int64, error) {
	seen := make(map[string]struct{}, len(patterns))
	var paths []string
	for _, pat := range patterns {
		pat = strings.TrimSpace(pat)
		if pat == "" {
			continue
		}
		if strings.ContainsAny(pat, "*?[") {
			matches, err := filepath.Glob(pat)
			if err != nil {
				return nil, 0, fmt.Errorf("objstore: invalid parquet glob %q: %w", pat, err)
			}
			for _, m := range matches {
				clean := filepath.Clean(m)
				if _, ok := seen[clean]; !ok {
					seen[clean] = struct{}{}
					paths = append(paths, clean)
				}
			}
		} else {
			clean := filepath.Clean(pat)
			if _, ok := seen[clean]; !ok {
				seen[clean] = struct{}{}
				paths = append(paths, clean)
			}
		}
	}
	if len(paths) == 0 {
		return nil, 0, fmt.Errorf("objstore: no parquet files matched patterns %v", patterns)
	}
	slices.Sort(paths)

	var totalBytes int64
	for _, p := range paths {
		fi, err := os.Stat(p)
		if err != nil {
			return nil, 0, fmt.Errorf("objstore: stat parquet %q: %w", p, err)
		}
		if fi.IsDir() {
			return nil, 0, fmt.Errorf("objstore: parquet path %q is a directory", p)
		}
		totalBytes += fi.Size()
	}
	return paths, totalBytes, nil
}

func resolveParquetSplitSchema(firstPath string, opts ParquetSplitBuildOptions) ([]collections.ColumnSplitColumnSpec, error) {
	if len(opts.Schema) > 0 {
		out := make([]collections.ColumnSplitColumnSpec, len(opts.Schema))
		copy(out, opts.Schema)
		return out, nil
	}

	f, err := os.Open(firstPath)
	if err != nil {
		return nil, fmt.Errorf("objstore: open parquet %q for schema inference: %w", firstPath, err)
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("objstore: stat parquet %q: %w", firstPath, err)
	}
	pf, err := parquet.OpenFile(
		f,
		fi.Size(),
		parquet.FileReadMode(parquet.ReadModeSync),
		parquet.SkipPageIndex(true),
		parquet.SkipBloomFilters(true),
	)
	if err != nil {
		return nil, fmt.Errorf("objstore: open parquet %q: %w", firstPath, err)
	}
	root := pf.Root()
	if root == nil {
		return nil, fmt.Errorf("objstore: parquet %q has nil root schema", firstPath)
	}
	topCols := root.Columns()
	if len(topCols) == 0 {
		return nil, fmt.Errorf("objstore: parquet %q has no columns", firstPath)
	}

	coldSet := make(map[string]struct{}, len(opts.ColdColumns))
	for _, c := range opts.ColdColumns {
		coldSet[c] = struct{}{}
	}
	schema := make([]collections.ColumnSplitColumnSpec, 0, len(topCols))
	for _, tc := range topCols {
		spec, err := inferColumnSpecFromParquetCol(tc, opts, coldSet)
		if err != nil {
			return nil, err
		}
		schema = append(schema, spec)
	}
	return schema, nil
}

func inferColumnSpecFromParquetCol(tc *parquet.Column, opts ParquetSplitBuildOptions, coldSet map[string]struct{}) (collections.ColumnSplitColumnSpec, error) {
	name := tc.Name()
	if tc.Repeated() {
		return collections.ColumnSplitColumnSpec{}, fmt.Errorf("objstore: parquet column %q is a bare repeated field without LIST wrapper; unsupported for ColumnSplit", name)
	}
	spec := collections.ColumnSplitColumnSpec{Name: name}
	_, nameCold := coldSet[name]
	_, tsCold := coldSet[opts.TimestampColumn]
	samePartKeyAsset := opts.TimestampColumn != "" && nameCold == tsCold

	var lt format.LogicalTypeValue
	if t := tc.Type(); t != nil {
		if l := t.LogicalType(); l != nil {
			lt = l.Value
		}
	}

	if !tc.Leaf() {
		if _, isMap := lt.(*format.MapType); isMap {
			if err := validateParquetScalarMapColumn(tc); err != nil {
				return collections.ColumnSplitColumnSpec{}, err
			}
			spec.Type = collections.ColumnSplitStringMap
			return spec, nil
		}
		spec.Type = collections.ColumnSplitString
		return spec, nil
	}

	switch v := lt.(type) {
	case *format.TimestampType:
		spec.Type = collections.ColumnSplitInt64
		if name == opts.TimestampColumn && opts.TimestampBucketDiv > 0 {
			spec.BucketDiv = opts.TimestampBucketDiv
		}
		return spec, nil
	case *format.DateType, *format.TimeType:
		spec.Type = collections.ColumnSplitInt64
		return spec, nil
	case *format.IntType:
		if !v.IsSigned && v.BitWidth == 8 {
			spec.Type = collections.ColumnSplitUint8
			return spec, nil
		}
		spec.Type = collections.ColumnSplitInt64
		if name == opts.TimestampColumn && opts.TimestampBucketDiv > 0 {
			spec.BucketDiv = opts.TimestampBucketDiv
		}
		return spec, nil
	case *format.StringType, *format.EnumType:
		if name == opts.PartitionColumn {
			spec.Type = collections.ColumnSplitDictString
			spec.BuildRLE = true
			spec.BuildPartitionRanges = true
			if samePartKeyAsset {
				spec.PartitionKeyColumn = opts.TimestampColumn
			}
			return spec, nil
		}
		spec.Type = collections.ColumnSplitString
		return spec, nil
	}

	switch tc.Type().Kind() {
	case parquet.Boolean:
		spec.Type = collections.ColumnSplitUint8
	case parquet.Int32, parquet.Int64, parquet.Int96:
		spec.Type = collections.ColumnSplitInt64
		if name == opts.TimestampColumn && opts.TimestampBucketDiv > 0 {
			spec.BucketDiv = opts.TimestampBucketDiv
		}
	case parquet.ByteArray, parquet.FixedLenByteArray:
		if name == opts.PartitionColumn {
			spec.Type = collections.ColumnSplitDictString
			spec.BuildRLE = true
			spec.BuildPartitionRanges = true
			if samePartKeyAsset {
				spec.PartitionKeyColumn = opts.TimestampColumn
			}
		} else {
			spec.Type = collections.ColumnSplitBytes
		}
	default:
		spec.Type = collections.ColumnSplitString
	}
	return spec, nil
}

func validateParquetScalarMapColumn(col *parquet.Column) error {
	children := col.Columns()
	if len(children) != 1 || !children[0].Repeated() {
		return fmt.Errorf("objstore: parquet MAP column %q has malformed entry group", col.Name())
	}
	kvChildren := children[0].Columns()
	if len(kvChildren) < 1 || len(kvChildren) > 2 {
		return fmt.Errorf("objstore: parquet MAP column %q has unsupported entry child count %d", col.Name(), len(kvChildren))
	}
	if !kvChildren[0].Leaf() || kvChildren[0].Repeated() {
		return fmt.Errorf("objstore: parquet MAP column %q has unsupported non-scalar key type", col.Name())
	}
	if len(kvChildren) == 2 && (!kvChildren[1].Leaf() || kvChildren[1].Repeated()) {
		return fmt.Errorf("objstore: parquet MAP column %q has unsupported non-scalar value type", col.Name())
	}
	return nil
}

// --- Parallel Parquet Columnar Ingest ---

type resolvedSortKey struct {
	colIdx    int
	colType   collections.ColumnSplitType
	desc      bool
	bucketDiv int64
}

const pqStringArenaChunkBytes = 256 * 1024 // 256 KiB never-reallocating string chunks

// pqStringArena packs copied string/byte payloads into fixed-capacity chunks
// that are never reallocated once written, so unsafe.String headers remain
// permanently valid until the table is discarded. Per-table key interning
// deduplicates repeated map keys and dictionary strings with zero heap allocs.
type pqStringArena struct {
	cur       []byte
	keyIntern map[string]string
}

func (a *pqStringArena) copyBytes(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	if len(b) > pqStringArenaChunkBytes/2 {
		cp := make([]byte, len(b))
		copy(cp, b)
		return unsafe.String(unsafe.SliceData(cp), len(cp))
	}
	if len(a.cur)+len(b) > cap(a.cur) {
		a.cur = make([]byte, 0, pqStringArenaChunkBytes)
	}
	start := len(a.cur)
	a.cur = append(a.cur, b...)
	return unsafe.String(unsafe.SliceData(a.cur[start:]), len(b))
}

func (a *pqStringArena) copyBytesSlice(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	if len(b) > pqStringArenaChunkBytes/2 {
		cp := make([]byte, len(b))
		copy(cp, b)
		return cp
	}
	if len(a.cur)+len(b) > cap(a.cur) {
		a.cur = make([]byte, 0, pqStringArenaChunkBytes)
	}
	start := len(a.cur)
	a.cur = append(a.cur, b...)
	end := len(a.cur)
	return a.cur[start:end:end]
}

func (a *pqStringArena) internBytes(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	if a.keyIntern == nil {
		a.keyIntern = make(map[string]string, 32)
	}
	if s, ok := a.keyIntern[string(b)]; ok {
		return s
	}
	s := a.copyBytes(b)
	a.keyIntern[s] = s
	return s
}

func (a *pqStringArena) internString(s string) string {
	if len(s) == 0 {
		return ""
	}
	if a.keyIntern == nil {
		a.keyIntern = make(map[string]string, 32)
	}
	if existing, ok := a.keyIntern[s]; ok {
		return existing
	}
	a.keyIntern[s] = s
	return s
}

type parquetColumnBuf struct {
	i64Vals    []int64
	u8Vals     []uint8
	strVals    []string
	bytesVals  [][]byte
	mapKeys    []string
	mapVals    []string
	mapRowEnds []uint32
}

type parquetColumnarTable struct {
	rowCount int
	cols     []parquetColumnBuf
	arena    pqStringArena
}

func newParquetColumnarTable(schema []collections.ColumnSplitColumnSpec, capRows int) *parquetColumnarTable {
	cols := make([]parquetColumnBuf, len(schema))
	for i, spec := range schema {
		switch spec.Type {
		case collections.ColumnSplitInt64:
			cols[i].i64Vals = make([]int64, 0, capRows)
		case collections.ColumnSplitUint8:
			cols[i].u8Vals = make([]uint8, 0, capRows)
		case collections.ColumnSplitDictString, collections.ColumnSplitString:
			cols[i].strVals = make([]string, 0, capRows)
		case collections.ColumnSplitBytes:
			cols[i].bytesVals = make([][]byte, 0, capRows)
		case collections.ColumnSplitStringMap:
			cols[i].mapRowEnds = make([]uint32, 0, capRows)
		}
	}
	return &parquetColumnarTable{cols: cols}
}

func parquetFloorDiv64(v, d int64) int64 {
	q := v / d
	r := v % d
	if r < 0 {
		q--
	}
	return q
}

func compareTableValues(t *parquetColumnarTable, colIdx int, colType collections.ColumnSplitType, bucketDiv int64, ri, rj int) int {
	c := &t.cols[colIdx]
	switch colType {
	case collections.ColumnSplitInt64:
		a, b := c.i64Vals[ri], c.i64Vals[rj]
		if bucketDiv > 0 {
			a = parquetFloorDiv64(a, bucketDiv)
			b = parquetFloorDiv64(b, bucketDiv)
		}
		if a < b {
			return -1
		}
		if a > b {
			return 1
		}
		return 0
	case collections.ColumnSplitUint8:
		a, b := c.u8Vals[ri], c.u8Vals[rj]
		if a < b {
			return -1
		}
		if a > b {
			return 1
		}
		return 0
	case collections.ColumnSplitDictString, collections.ColumnSplitString:
		a, b := c.strVals[ri], c.strVals[rj]
		if a < b {
			return -1
		}
		if a > b {
			return 1
		}
		return 0
	case collections.ColumnSplitBytes:
		return bytes.Compare(c.bytesVals[ri], c.bytesVals[rj])
	default:
		return 0
	}
}

type pqSplitNodeKind uint8

const (
	pqSplitLeaf pqSplitNodeKind = iota
	pqSplitMap
	pqSplitOtherNested
)

type pqSplitTSUnit uint8

const (
	pqSplitTSNone pqSplitTSUnit = iota
	pqSplitTSMillis
	pqSplitTSMicros
	pqSplitTSNanos
)

type pqSplitNode struct {
	name             string
	kind             pqSplitNodeKind
	leafIdx          int
	maxRepLevel      int
	defLevel         int
	firstSlot        int
	lastSlot         int
	slotIdx          int
	physKind         parquet.Kind
	tsUnit           pqSplitTSUnit
	isUnsignedInt    bool
	entryRepLevel    int
	entryRepDefLevel int
	mapKey           *pqSplitNode
	mapVal           *pqSplitNode
}

type pqSplitFilePlan struct {
	nodes                []*pqSplitNode // parallel to target schema
	projectedLeafIndices []int
	leafIndexToSlot      []int
	isProjectedSubset    bool
	directCols           []int // flat non-repeated scalar leaves decoded via ColumnChunk.Pages()
	mapCols              []int // scalar MAP columns decoded via ColumnChunk.Pages() streams
	rowCols              []int // fallback nested/repeated columns decoded via NewRowGroupRowReader
	rowLeafIndices       []int // sorted Parquet leaf indices required by rowCols
}

type pqSplitProjectedRG struct {
	base    parquet.RowGroup
	columns []parquet.ColumnChunk
}

func (g *pqSplitProjectedRG) NumRows() int64                          { return g.base.NumRows() }
func (g *pqSplitProjectedRG) ColumnChunks() []parquet.ColumnChunk     { return g.columns }
func (g *pqSplitProjectedRG) Schema() *parquet.Schema                 { return g.base.Schema() }
func (g *pqSplitProjectedRG) SortingColumns() []parquet.SortingColumn { return g.base.SortingColumns() }
func (g *pqSplitProjectedRG) Rows() parquet.Rows                      { return parquet.NewRowGroupRowReader(g) }

func readParquetFilesToColumnarTable(
	ctx context.Context,
	paths []string,
	schema []collections.ColumnSplitColumnSpec,
	concurrency int,
) (*parquetColumnarTable, error) {
	// Scan metadata and validate schemas sequentially, closing each file
	// immediately so open file descriptors are strictly bounded by concurrency.
	rgMetas, totalRows64, err := scanParquetRowGroupMeta(ctx, paths, schema)
	if err != nil {
		return nil, err
	}
	if len(rgMetas) == 0 || totalRows64 == 0 {
		return newParquetColumnarTable(schema, 0), nil
	}
	if totalRows64 > int64(math.MaxInt) {
		return nil, fmt.Errorf("objstore: total parquet row count %d exceeds int max", totalRows64)
	}

	// When there are at least as many files as workers, schedule per-file so each
	// file is opened only once. When there are fewer files than workers, schedule
	// per-row-group so multi-row-group files still parallelize across workers;
	// in both cases peak open file descriptors stay <= concurrency.
	type readUnit struct {
		filePath string
		rgIdxs   []int
		rows     int
	}
	var units []readUnit
	if len(paths) >= concurrency {
		byFile := make(map[string]int, len(paths))
		for _, m := range rgMetas {
			uIdx, ok := byFile[m.filePath]
			if !ok {
				uIdx = len(units)
				byFile[m.filePath] = uIdx
				units = append(units, readUnit{filePath: m.filePath})
			}
			units[uIdx].rgIdxs = append(units[uIdx].rgIdxs, m.rgIdx)
			units[uIdx].rows += m.numRows
		}
	} else {
		units = make([]readUnit, len(rgMetas))
		for i, m := range rgMetas {
			units[i] = readUnit{
				filePath: m.filePath,
				rgIdxs:   []int{m.rgIdx},
				rows:     m.numRows,
			}
		}
	}

	chunks := make([]*parquetColumnarTable, len(units))
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		nextIdx  atomic.Int64
		errOnce  sync.Once
		firstErr error
		wg       sync.WaitGroup
	)
	workers := min(concurrency, len(units))
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for {
				if runCtx.Err() != nil {
					return
				}
				idx := int(nextIdx.Add(1) - 1)
				if idx >= len(units) {
					return
				}
				u := units[idx]
				tbl, err := readParquetFileRowGroups(runCtx, u.filePath, u.rgIdxs, u.rows, schema)
				if err != nil {
					errOnce.Do(func() {
						firstErr = err
						cancel()
					})
					return
				}
				chunks[idx] = tbl
			}
		}()
	}
	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if len(chunks) == 1 {
		return chunks[0], nil
	}

	totalRows := int(totalRows64)
	merged := newParquetColumnarTable(schema, totalRows)
	merged.rowCount = totalRows
	for ci, spec := range schema {
		if spec.Type != collections.ColumnSplitStringMap {
			continue
		}
		var totalPairs uint64
		for _, ch := range chunks {
			if ch != nil {
				totalPairs += uint64(len(ch.cols[ci].mapKeys))
			}
		}
		if totalPairs > uint64(math.MaxUint32) {
			return nil, fmt.Errorf("objstore: string_map column %q exceeds max uint32 entries", spec.Name)
		}
		if totalPairs > 0 {
			merged.cols[ci].mapKeys = make([]string, 0, int(totalPairs))
			merged.cols[ci].mapVals = make([]string, 0, int(totalPairs))
		}
	}
	for _, ch := range chunks {
		if ch == nil || ch.rowCount == 0 {
			continue
		}
		for ci, spec := range schema {
			switch spec.Type {
			case collections.ColumnSplitInt64:
				merged.cols[ci].i64Vals = append(merged.cols[ci].i64Vals, ch.cols[ci].i64Vals...)
			case collections.ColumnSplitUint8:
				merged.cols[ci].u8Vals = append(merged.cols[ci].u8Vals, ch.cols[ci].u8Vals...)
			case collections.ColumnSplitDictString, collections.ColumnSplitString:
				merged.cols[ci].strVals = append(merged.cols[ci].strVals, ch.cols[ci].strVals...)
			case collections.ColumnSplitBytes:
				merged.cols[ci].bytesVals = append(merged.cols[ci].bytesVals, ch.cols[ci].bytesVals...)
			case collections.ColumnSplitStringMap:
				base := uint32(len(merged.cols[ci].mapKeys))
				if len(ch.cols[ci].mapKeys) > 0 {
					merged.cols[ci].mapKeys = append(merged.cols[ci].mapKeys, ch.cols[ci].mapKeys...)
					merged.cols[ci].mapVals = append(merged.cols[ci].mapVals, ch.cols[ci].mapVals...)
				}
				if base == 0 {
					merged.cols[ci].mapRowEnds = append(merged.cols[ci].mapRowEnds, ch.cols[ci].mapRowEnds...)
				} else {
					for _, end := range ch.cols[ci].mapRowEnds {
						merged.cols[ci].mapRowEnds = append(merged.cols[ci].mapRowEnds, base+end)
					}
				}
			}
		}
	}
	return merged, nil
}

func readParquetFileRowGroups(
	ctx context.Context,
	path string,
	rgIdxs []int,
	expectedRows int,
	schema []collections.ColumnSplitColumnSpec,
) (*parquetColumnarTable, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("objstore: open parquet %q: %w", path, err)
	}
	defer func() { _ = f.Close() }()
	st, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("objstore: stat parquet %q: %w", path, err)
	}
	pf, err := parquet.OpenFile(
		f,
		st.Size(),
		parquet.FileReadMode(parquet.ReadModeSync),
		parquet.SkipPageIndex(true),
		parquet.SkipBloomFilters(true),
	)
	if err != nil {
		return nil, fmt.Errorf("objstore: open parquet %q: %w", path, err)
	}
	plan, err := buildPQSplitFilePlan(path, pf, schema)
	if err != nil {
		return nil, err
	}
	rgs := pf.RowGroups()
	tbl := newParquetColumnarTable(schema, expectedRows)
	for _, rgIdx := range rgIdxs {
		if rgIdx < 0 || rgIdx >= len(rgs) {
			return nil, fmt.Errorf("objstore: parquet %q row group %d out of range (%d)", path, rgIdx, len(rgs))
		}
		rg := rgs[rgIdx]
		rawN := rg.NumRows()
		if rawN < 0 || rawN > int64(math.MaxInt) {
			return nil, fmt.Errorf("objstore: parquet %q row group %d has invalid row count %d", path, rgIdx, rawN)
		}
		if err := readParquetRowGroupInto(ctx, path, rg, plan, schema, tbl); err != nil {
			return nil, err
		}
	}
	return tbl, nil
}

func buildPQSplitFilePlan(path string, pf *parquet.File, schema []collections.ColumnSplitColumnSpec) (*pqSplitFilePlan, error) {
	root := pf.Root()
	if root == nil {
		return nil, fmt.Errorf("objstore: parquet %q has nil root schema", path)
	}
	topCols := root.Columns()
	topByName := make(map[string]*parquet.Column, len(topCols))
	for _, tc := range topCols {
		topByName[tc.Name()] = tc
	}
	totalLeaves := countPQSplitLeaves(root)

	// Collect requested top-level columns sorted by first leaf index so
	// projectedLeafIndices stay in ascending ColumnChunk order.
	type schemaColRef struct {
		schemaIdx int
		pqCol     *parquet.Column
		firstLeaf int
	}
	refs := make([]schemaColRef, len(schema))
	for i, spec := range schema {
		tc, ok := topByName[spec.Name]
		if !ok {
			return nil, fmt.Errorf("objstore: parquet %q missing required column %q", path, spec.Name)
		}
		refs[i] = schemaColRef{
			schemaIdx: i,
			pqCol:     tc,
			firstLeaf: firstPQSplitLeafIdx(tc),
		}
	}
	slices.SortFunc(refs, func(a, b schemaColRef) int {
		if a.firstLeaf < b.firstLeaf {
			return -1
		}
		if a.firstLeaf > b.firstLeaf {
			return 1
		}
		if a.schemaIdx < b.schemaIdx {
			return -1
		}
		if a.schemaIdx > b.schemaIdx {
			return 1
		}
		return 0
	})

	plan := &pqSplitFilePlan{
		nodes:           make([]*pqSplitNode, len(schema)),
		leafIndexToSlot: make([]int, totalLeaves),
	}
	for i := range plan.leafIndexToSlot {
		plan.leafIndexToSlot[i] = -1
	}

	for _, ref := range refs {
		node, err := compilePQSplitNode(ref.pqCol, plan, false)
		if err != nil {
			return nil, fmt.Errorf("objstore: parquet %q: %w", path, err)
		}
		plan.nodes[ref.schemaIdx] = node
	}
	plan.isProjectedSubset = len(plan.projectedLeafIndices) < totalLeaves

	// Classify schema columns into direct columnar scalar leaves, scalar MAP
	// columns, and fallback row-reader columns.
	for ci, spec := range schema {
		node := plan.nodes[ci]
		switch {
		case node.kind == pqSplitLeaf && node.maxRepLevel == 0 && spec.Type != collections.ColumnSplitStringMap:
			plan.directCols = append(plan.directCols, ci)
		case node.kind == pqSplitMap && spec.Type == collections.ColumnSplitStringMap &&
			node.mapKey != nil && node.mapKey.kind == pqSplitLeaf &&
			(node.mapVal == nil || node.mapVal.kind == pqSplitLeaf):
			plan.mapCols = append(plan.mapCols, ci)
		default:
			plan.rowCols = append(plan.rowCols, ci)
			if node.firstSlot >= 0 {
				for sl := node.firstSlot; sl <= node.lastSlot; sl++ {
					plan.rowLeafIndices = append(plan.rowLeafIndices, plan.projectedLeafIndices[sl])
				}
			}
		}
	}
	if len(plan.rowLeafIndices) > 1 {
		slices.Sort(plan.rowLeafIndices)
		plan.rowLeafIndices = slices.Compact(plan.rowLeafIndices)
	}
	return plan, nil
}

func countPQSplitLeaves(col *parquet.Column) int {
	if col.Leaf() {
		return 1
	}
	n := 0
	for _, ch := range col.Columns() {
		n += countPQSplitLeaves(ch)
	}
	return n
}

func firstPQSplitLeafIdx(col *parquet.Column) int {
	if col.Leaf() {
		return col.Index()
	}
	for _, ch := range col.Columns() {
		if idx := firstPQSplitLeafIdx(ch); idx >= 0 {
			return idx
		}
	}
	return math.MaxInt
}

func compilePQSplitNode(col *parquet.Column, plan *pqSplitFilePlan, allowRepeated bool) (*pqSplitNode, error) {
	if !allowRepeated && col.Repeated() {
		return nil, fmt.Errorf("column %q is a bare repeated field without LIST wrapper; unsupported for ColumnSplit", col.Name())
	}
	if col.Leaf() {
		slot := len(plan.projectedLeafIndices)
		leafIdx := col.Index()
		plan.projectedLeafIndices = append(plan.projectedLeafIndices, leafIdx)
		if leafIdx >= 0 && leafIdx < len(plan.leafIndexToSlot) {
			plan.leafIndexToSlot[leafIdx] = slot
		}
		n := &pqSplitNode{
			name:        col.Name(),
			kind:        pqSplitLeaf,
			leafIdx:     leafIdx,
			maxRepLevel: col.MaxRepetitionLevel(),
			defLevel:    col.MaxDefinitionLevel(),
			firstSlot:   slot,
			lastSlot:    slot,
			slotIdx:     slot,
			physKind:    col.Type().Kind(),
		}
		if lt := col.Type().LogicalType(); lt != nil && lt.Value != nil {
			switch v := lt.Value.(type) {
			case *format.TimestampType:
				switch v.Unit.Value.(type) {
				case *format.MilliSeconds:
					n.tsUnit = pqSplitTSMillis
				case *format.MicroSeconds:
					n.tsUnit = pqSplitTSMicros
				case *format.NanoSeconds:
					n.tsUnit = pqSplitTSNanos
				default:
					n.tsUnit = pqSplitTSMicros
				}
			case *format.IntType:
				n.isUnsignedInt = !v.IsSigned
			}
		}
		return n, nil
	}

	var lt format.LogicalTypeValue
	if t := col.Type(); t != nil {
		if l := t.LogicalType(); l != nil {
			lt = l.Value
		}
	}
	if _, isMap := lt.(*format.MapType); isMap {
		if err := validateParquetScalarMapColumn(col); err != nil {
			return nil, err
		}
		kv := col.Columns()[0]
		kvChildren := kv.Columns()
		keyNode, err := compilePQSplitNode(kvChildren[0], plan, false)
		if err != nil {
			return nil, err
		}
		var valNode *pqSplitNode
		if len(kvChildren) >= 2 {
			valNode, err = compilePQSplitNode(kvChildren[1], plan, false)
			if err != nil {
				return nil, err
			}
		}
		firstSlot, lastSlot := keyNode.firstSlot, keyNode.lastSlot
		if valNode != nil && valNode.firstSlot >= 0 {
			if firstSlot < 0 || valNode.firstSlot < firstSlot {
				firstSlot = valNode.firstSlot
			}
			if valNode.lastSlot > lastSlot {
				lastSlot = valNode.lastSlot
			}
		}
		return &pqSplitNode{
			name:             col.Name(),
			kind:             pqSplitMap,
			defLevel:         col.MaxDefinitionLevel(),
			firstSlot:        firstSlot,
			lastSlot:         lastSlot,
			entryRepLevel:    kv.MaxRepetitionLevel(),
			entryRepDefLevel: kv.MaxDefinitionLevel(),
			mapKey:           keyNode,
			mapVal:           valNode,
		}, nil
	}

	// Generic nested group/list: register all descendant leaves so slot boundaries are tracked.
	firstSlot, lastSlot := -1, -1
	for _, ch := range col.Columns() {
		cn, err := compilePQSplitNode(ch, plan, true)
		if err != nil {
			return nil, err
		}
		if cn.firstSlot >= 0 {
			if firstSlot < 0 || cn.firstSlot < firstSlot {
				firstSlot = cn.firstSlot
			}
			if cn.lastSlot > lastSlot {
				lastSlot = cn.lastSlot
			}
		}
	}
	return &pqSplitNode{
		name:      col.Name(),
		kind:      pqSplitOtherNested,
		defLevel:  col.MaxDefinitionLevel(),
		firstSlot: firstSlot,
		lastSlot:  lastSlot,
	}, nil
}

type pqStreamRGMeta struct {
	filePath string
	rgIdx    int
	globalLo int64
	globalHi int64
	numRows  int
}

func scanParquetRowGroupMeta(
	ctx context.Context,
	paths []string,
	schema []collections.ColumnSplitColumnSpec,
) ([]pqStreamRGMeta, int64, error) {
	var (
		metas     []pqStreamRGMeta
		totalRows int64
	)
	for _, p := range paths {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		f, err := os.Open(p)
		if err != nil {
			return nil, 0, fmt.Errorf("objstore: open parquet %q: %w", p, err)
		}
		st, err := f.Stat()
		if err != nil {
			_ = f.Close()
			return nil, 0, fmt.Errorf("objstore: stat parquet %q: %w", p, err)
		}
		pf, err := parquet.OpenFile(
			f,
			st.Size(),
			parquet.FileReadMode(parquet.ReadModeSync),
			parquet.SkipPageIndex(true),
			parquet.SkipBloomFilters(true),
		)
		if err != nil {
			_ = f.Close()
			return nil, 0, fmt.Errorf("objstore: open parquet %q: %w", p, err)
		}
		// Validate every file conforms to the target schema up front.
		if _, err := buildPQSplitFilePlan(p, pf, schema); err != nil {
			_ = f.Close()
			return nil, 0, err
		}
		rgs := pf.RowGroups()
		for rgi, rg := range rgs {
			n := rg.NumRows()
			if n < 0 || n > int64(math.MaxInt) {
				_ = f.Close()
				return nil, 0, fmt.Errorf("objstore: parquet %q row group %d has invalid row count %d", p, rgi, n)
			}
			if n == 0 {
				continue
			}
			metas = append(metas, pqStreamRGMeta{
				filePath: p,
				rgIdx:    rgi,
				globalLo: totalRows,
				globalHi: totalRows + n,
				numRows:  int(n),
			})
			totalRows += n
		}
		_ = f.Close()
	}
	return metas, totalRows, nil
}

type pqStreamPlanUnit struct {
	firstSplit int
	lastSplit  int // exclusive
	rgStart    int
	rgEnd      int // exclusive
}

// buildStreamPlanUnits partitions splits 0..len(splitSizes)-1 into disjoint
// row-group-aligned units. Splits whose boundaries fall cleanly on row-group
// boundaries become single-split units (fully parallel); consecutive splits
// sharing a straddling row group merge into one forward-streaming unit so
// every row group is read exactly once (O(R) total work, zero prefix rescan).
func buildStreamPlanUnits(rgMetas []pqStreamRGMeta, splitSizes []int) []pqStreamPlanUnit {
	if len(splitSizes) == 0 || len(rgMetas) == 0 {
		return nil
	}
	units := make([]pqStreamPlanUnit, 0, len(splitSizes))
	unitFirstSplit := 0
	unitRGStart := 0
	rgIdx := 0
	var splitEnd int64
	for s, sz := range splitSizes {
		splitEnd += int64(sz)
		for rgIdx < len(rgMetas) && rgMetas[rgIdx].globalHi <= splitEnd {
			rgIdx++
		}
		if rgIdx == len(rgMetas) || rgMetas[rgIdx].globalLo == splitEnd {
			units = append(units, pqStreamPlanUnit{
				firstSplit: unitFirstSplit,
				lastSplit:  s + 1,
				rgStart:    unitRGStart,
				rgEnd:      rgIdx,
			})
			unitFirstSplit = s + 1
			unitRGStart = rgIdx
		}
	}
	return units
}

// readParquetRGsIntoTable decodes a contiguous slice of row groups (potentially
// spanning multiple files) into tbl, opening each distinct file once and
// closing it immediately before opening the next (at most 1 open FD).
func readParquetRGsIntoTable(
	ctx context.Context,
	rgs []pqStreamRGMeta,
	schema []collections.ColumnSplitColumnSpec,
	tbl *parquetColumnarTable,
) error {
	for i := 0; i < len(rgs); {
		if err := ctx.Err(); err != nil {
			return err
		}
		path := rgs[i].filePath
		j := i + 1
		for j < len(rgs) && rgs[j].filePath == path {
			j++
		}
		if err := readParquetFileRGsSliceInto(ctx, path, rgs[i:j], schema, tbl); err != nil {
			return err
		}
		i = j
	}
	return nil
}

func readParquetFileRGsSliceInto(
	ctx context.Context,
	path string,
	rgs []pqStreamRGMeta,
	schema []collections.ColumnSplitColumnSpec,
	tbl *parquetColumnarTable,
) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("objstore: open parquet %q: %w", path, err)
	}
	defer func() { _ = f.Close() }()
	st, err := f.Stat()
	if err != nil {
		return fmt.Errorf("objstore: stat parquet %q: %w", path, err)
	}
	pf, err := parquet.OpenFile(
		f,
		st.Size(),
		parquet.FileReadMode(parquet.ReadModeSync),
		parquet.SkipPageIndex(true),
		parquet.SkipBloomFilters(true),
	)
	if err != nil {
		return fmt.Errorf("objstore: open parquet %q: %w", path, err)
	}
	plan, err := buildPQSplitFilePlan(path, pf, schema)
	if err != nil {
		return err
	}
	fileRGs := pf.RowGroups()
	for _, meta := range rgs {
		if meta.rgIdx < 0 || meta.rgIdx >= len(fileRGs) {
			return fmt.Errorf("objstore: parquet %q row group %d out of range (%d)", path, meta.rgIdx, len(fileRGs))
		}
		if err := readParquetRowGroupInto(ctx, path, fileRGs[meta.rgIdx], plan, schema, tbl); err != nil {
			return err
		}
	}
	return nil
}

// streamParquetUnitToSplits streams a straddling unit's row groups once in
// forward order without rescanning prefixes (O(R) total work), holding at most
// one open FD and one active split table in RAM at a time, and invokes
// emitSplit synchronously as each split reaches its exact target row count.
func streamParquetUnitToSplits(
	ctx context.Context,
	rgs []pqStreamRGMeta,
	firstSplit int,
	unitSplitSizes []int,
	schema []collections.ColumnSplitColumnSpec,
	emitSplit func(splitIdx int, tbl *parquetColumnarTable) error,
) error {
	if len(unitSplitSizes) == 0 {
		return nil
	}
	curLocalSplit := 0
	curTarget := unitSplitSizes[0]
	curTable := newParquetColumnarTable(schema, curTarget)

	for i := 0; i < len(rgs); {
		if err := ctx.Err(); err != nil {
			return err
		}
		path := rgs[i].filePath
		j := i + 1
		for j < len(rgs) && rgs[j].filePath == path {
			j++
		}
		if err := streamOneFileRGsToSplits(
			ctx,
			path,
			rgs[i:j],
			schema,
			firstSplit,
			&curLocalSplit,
			&curTarget,
			&curTable,
			unitSplitSizes,
			emitSplit,
		); err != nil {
			return err
		}
		i = j
	}
	if curLocalSplit != len(unitSplitSizes) {
		return fmt.Errorf("objstore: streaming unit emitted %d splits, expected %d", curLocalSplit, len(unitSplitSizes))
	}
	return nil
}

func streamOneFileRGsToSplits(
	ctx context.Context,
	path string,
	rgs []pqStreamRGMeta,
	schema []collections.ColumnSplitColumnSpec,
	firstSplit int,
	curLocalSplit *int,
	curTarget *int,
	curTable **parquetColumnarTable,
	unitSplitSizes []int,
	emitSplit func(splitIdx int, tbl *parquetColumnarTable) error,
) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("objstore: open parquet %q: %w", path, err)
	}
	defer func() { _ = f.Close() }()
	st, err := f.Stat()
	if err != nil {
		return fmt.Errorf("objstore: stat parquet %q: %w", path, err)
	}
	pf, err := parquet.OpenFile(
		f,
		st.Size(),
		parquet.FileReadMode(parquet.ReadModeSync),
		parquet.SkipPageIndex(true),
		parquet.SkipBloomFilters(true),
	)
	if err != nil {
		return fmt.Errorf("objstore: open parquet %q: %w", path, err)
	}
	plan, err := buildPQSplitFilePlan(path, pf, schema)
	if err != nil {
		return err
	}
	numLeaves := len(plan.projectedLeafIndices)
	if numLeaves == 0 {
		return nil
	}

	fileRGs := pf.RowGroups()
	var (
		rowBuf []parquet.Row
		slots  [][]parquet.Value
		pos    []int
	)
	for _, meta := range rgs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if meta.rgIdx < 0 || meta.rgIdx >= len(fileRGs) {
			return fmt.Errorf("objstore: parquet %q row group %d out of range (%d)", path, meta.rgIdx, len(fileRGs))
		}
		rg := fileRGs[meta.rgIdx]
		rawNumRows := rg.NumRows()
		if rawNumRows < 0 || rawNumRows > int64(math.MaxInt) {
			return fmt.Errorf("objstore: parquet %q row group has invalid row count %d", path, rawNumRows)
		}
		numRows := int(rawNumRows)
		if numRows == 0 {
			continue
		}
		if *curTable == nil {
			return fmt.Errorf("objstore: parquet %q row group exceeded planned total row count", path)
		}

		// Fast path: if this entire row group fits within the remaining rows of
		// the active split, decode it via the direct columnar ColumnChunk.Pages()
		// decoder instead of row-wise ReadRows.
		remaining := *curTarget - (*curTable).rowCount
		if numRows <= remaining {
			tbl := *curTable
			if err := readParquetRowGroupInto(ctx, path, rg, plan, schema, tbl); err != nil {
				return err
			}
			if tbl.rowCount == *curTarget {
				if err := emitSplit(firstSplit+*curLocalSplit, tbl); err != nil {
					return err
				}
				*curLocalSplit++
				if *curLocalSplit < len(unitSplitSizes) {
					*curTarget = unitSplitSizes[*curLocalSplit]
					*curTable = newParquetColumnarTable(schema, *curTarget)
				} else {
					*curTarget = 0
					*curTable = nil
				}
			}
			continue
		}

		// Straddling row group: stream row-by-row in bounded 1-split RAM.
		if rowBuf == nil {
			rowBuf = make([]parquet.Row, parquetSplitReadBatchRows)
			slots = make([][]parquet.Value, numLeaves)
			pos = make([]int, numLeaves)
		}
		if err := streamStraddlingRGToSplits(
			ctx,
			path,
			rg,
			numRows,
			plan,
			schema,
			rowBuf,
			slots,
			pos,
			firstSplit,
			curLocalSplit,
			curTarget,
			curTable,
			unitSplitSizes,
			emitSplit,
		); err != nil {
			return err
		}
	}
	return nil
}

func streamStraddlingRGToSplits(
	ctx context.Context,
	path string,
	rg parquet.RowGroup,
	numRows int,
	plan *pqSplitFilePlan,
	schema []collections.ColumnSplitColumnSpec,
	rowBuf []parquet.Row,
	slots [][]parquet.Value,
	pos []int,
	firstSplit int,
	curLocalSplit *int,
	curTarget *int,
	curTable **parquetColumnarTable,
	unitSplitSizes []int,
	emitSplit func(splitIdx int, tbl *parquetColumnarTable) error,
) error {
	rows, err := openProjectedParquetRows(path, rg, plan)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()

	leafToSlot := plan.leafIndexToSlot
	seenRows := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, readErr := rows.ReadRows(rowBuf)
		for rIdx := 0; rIdx < n; rIdx++ {
			if *curTable == nil {
				return fmt.Errorf("objstore: parquet %q row group exceeded planned total row count", path)
			}
			seenRows++
			row := rowBuf[rIdx]
			for i := range slots {
				slots[i] = nil
				pos[i] = 0
			}
			for i := 0; i < len(row); {
				origCol := row[i].Column()
				j := i + 1
				for j < len(row) && row[j].Column() == origCol {
					j++
				}
				if origCol >= 0 && origCol < len(leafToSlot) {
					if slot := leafToSlot[origCol]; slot >= 0 {
						slots[slot] = row[i:j]
					}
				}
				i = j
			}

			tbl := *curTable
			for ci, spec := range schema {
				node := plan.nodes[ci]
				if err := appendPQNodeToColumn(node, spec, slots, pos, &tbl.cols[ci], &tbl.arena); err != nil {
					return fmt.Errorf("objstore: parquet %q column %q: %w", path, spec.Name, err)
				}
			}
			tbl.rowCount++
			if tbl.rowCount == *curTarget {
				if err := emitSplit(firstSplit+*curLocalSplit, tbl); err != nil {
					return err
				}
				*curLocalSplit++
				if *curLocalSplit < len(unitSplitSizes) {
					*curTarget = unitSplitSizes[*curLocalSplit]
					*curTable = newParquetColumnarTable(schema, *curTarget)
				} else {
					*curTarget = 0
					*curTable = nil
				}
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				if seenRows != numRows {
					return fmt.Errorf("objstore: parquet %q row group truncated: read %d rows, expected %d", path, seenRows, numRows)
				}
				return nil
			}
			return fmt.Errorf("objstore: read parquet %q: %w", path, readErr)
		}
	}
}

func openProjectedParquetRows(path string, rg parquet.RowGroup, plan *pqSplitFilePlan) (parquet.Rows, error) {
	if !plan.isProjectedSubset {
		return rg.Rows(), nil
	}
	return openProjectedParquetRowsForLeaves(path, rg, plan.projectedLeafIndices)
}

func openProjectedParquetRowsForLeaves(path string, rg parquet.RowGroup, leafIndices []int) (parquet.Rows, error) {
	allChunks := rg.ColumnChunks()
	projChunks := make([]parquet.ColumnChunk, len(leafIndices))
	for i, origIdx := range leafIndices {
		if origIdx < 0 || origIdx >= len(allChunks) {
			return nil, fmt.Errorf("objstore: parquet %q column index %d out of range (%d)", path, origIdx, len(allChunks))
		}
		projChunks[i] = allChunks[origIdx]
	}
	return parquet.NewRowGroupRowReader(&pqSplitProjectedRG{
		base:    rg,
		columns: projChunks,
	}), nil
}

func readParquetRowGroupInto(
	ctx context.Context,
	path string,
	rg parquet.RowGroup,
	plan *pqSplitFilePlan,
	schema []collections.ColumnSplitColumnSpec,
	tbl *parquetColumnarTable,
) error {
	rawNumRows := rg.NumRows()
	if rawNumRows < 0 || rawNumRows > int64(math.MaxInt) {
		return fmt.Errorf("objstore: parquet %q row group has invalid row count %d", path, rawNumRows)
	}
	numRows := int(rawNumRows)
	numLeaves := len(plan.projectedLeafIndices)
	if numRows == 0 || numLeaves == 0 {
		return nil
	}

	allChunks := rg.ColumnChunks()

	// 1. Direct columnar ColumnChunk.Pages() decode for flat non-repeated scalar leaves.
	for _, ci := range plan.directCols {
		if err := ctx.Err(); err != nil {
			return err
		}
		node := plan.nodes[ci]
		if node.leafIdx < 0 || node.leafIdx >= len(allChunks) {
			return fmt.Errorf("objstore: parquet %q column %q leaf index %d out of range (%d)", path, schema[ci].Name, node.leafIdx, len(allChunks))
		}
		if err := readParquetScalarColumnChunk(ctx, path, allChunks[node.leafIdx], node, schema[ci], numRows, &tbl.cols[ci], &tbl.arena); err != nil {
			return err
		}
	}

	// 2. Direct page-stream decode for scalar MAP columns into flat mapKeys/mapVals/mapRowEnds.
	for _, ci := range plan.mapCols {
		if err := ctx.Err(); err != nil {
			return err
		}
		node := plan.nodes[ci]
		if err := readParquetStringMapColumn(ctx, path, allChunks, node, schema[ci], numRows, &tbl.cols[ci], &tbl.arena); err != nil {
			return err
		}
	}

	// 3. Fallback projected ReadRows for any remaining nested/repeated columns.
	if len(plan.rowCols) > 0 {
		if err := readParquetRowColsInto(ctx, path, rg, numRows, plan, schema, tbl); err != nil {
			return err
		}
	}

	tbl.rowCount += numRows
	return nil
}

func readParquetRowColsInto(
	ctx context.Context,
	path string,
	rg parquet.RowGroup,
	numRows int,
	plan *pqSplitFilePlan,
	schema []collections.ColumnSplitColumnSpec,
	tbl *parquetColumnarTable,
) error {
	rows, err := openProjectedParquetRowsForLeaves(path, rg, plan.rowLeafIndices)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()

	rowBuf := make([]parquet.Row, parquetSplitReadBatchRows)
	slots := make([][]parquet.Value, len(plan.projectedLeafIndices))
	pos := make([]int, len(plan.projectedLeafIndices))
	leafToSlot := plan.leafIndexToSlot

	seenRows := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, readErr := rows.ReadRows(rowBuf)
		for rIdx := 0; rIdx < n; rIdx++ {
			seenRows++
			row := rowBuf[rIdx]
			for i := range slots {
				slots[i] = nil
				pos[i] = 0
			}
			for i := 0; i < len(row); {
				origCol := row[i].Column()
				j := i + 1
				for j < len(row) && row[j].Column() == origCol {
					j++
				}
				if origCol >= 0 && origCol < len(leafToSlot) {
					if slot := leafToSlot[origCol]; slot >= 0 {
						slots[slot] = row[i:j]
					}
				}
				i = j
			}

			for _, ci := range plan.rowCols {
				spec := schema[ci]
				node := plan.nodes[ci]
				if err := appendPQNodeToColumn(node, spec, slots, pos, &tbl.cols[ci], &tbl.arena); err != nil {
					return fmt.Errorf("objstore: parquet %q column %q: %w", path, spec.Name, err)
				}
			}
		}

		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				if seenRows != numRows {
					return fmt.Errorf("objstore: parquet %q row group truncated: read %d rows, expected %d", path, seenRows, numRows)
				}
				return nil
			}
			return fmt.Errorf("objstore: read parquet %q: %w", path, readErr)
		}
	}
}

// --- Direct Columnar Scalar Page Decoder ---

type pqScalarDictCache struct {
	dict     parquet.Dictionary
	strVals  []string
	byteVals [][]byte
}

func readParquetScalarColumnChunk(
	ctx context.Context,
	path string,
	chunk parquet.ColumnChunk,
	node *pqSplitNode,
	spec collections.ColumnSplitColumnSpec,
	expectedRows int,
	dst *parquetColumnBuf,
	arena *pqStringArena,
) error {
	pages := chunk.Pages()
	defer func() { _ = pages.Close() }()

	var dc pqScalarDictCache
	seenRows := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		page, err := pages.ReadPage()
		if err != nil {
			if errors.Is(err, io.EOF) {
				if seenRows != expectedRows {
					return fmt.Errorf("objstore: parquet %q column %q truncated: read %d rows, expected %d", path, spec.Name, seenRows, expectedRows)
				}
				return nil
			}
			return fmt.Errorf("objstore: read parquet %q column %q: %w", path, spec.Name, err)
		}
		n, decErr := decodeParquetScalarPage(page, node, spec, dst, arena, &dc)
		parquet.Release(page)
		if decErr != nil {
			return fmt.Errorf("objstore: parquet %q column %q: %w", path, spec.Name, decErr)
		}
		seenRows += n
		if seenRows > expectedRows {
			return fmt.Errorf("objstore: parquet %q column %q exceeded row count: read %d rows, expected %d", path, spec.Name, seenRows, expectedRows)
		}
	}
}

func decodeParquetScalarPage(
	page parquet.Page,
	node *pqSplitNode,
	spec collections.ColumnSplitColumnSpec,
	dst *parquetColumnBuf,
	arena *pqStringArena,
	dc *pqScalarDictCache,
) (int, error) {
	rawNumVals := page.NumValues()
	if rawNumVals < 0 || rawNumVals > int64(math.MaxInt) {
		return 0, fmt.Errorf("invalid page value count %d", rawNumVals)
	}
	numVals := int(rawNumVals)
	if numVals == 0 {
		return 0, nil
	}

	numNulls := page.NumNulls()
	if numNulls < 0 || numNulls > rawNumVals {
		return 0, fmt.Errorf("invalid page null count %d for %d values", numNulls, rawNumVals)
	}

	// Fast path: all-null page (covers both nullPage and all-null optionalPage).
	if numNulls == rawNumVals {
		switch spec.Type {
		case collections.ColumnSplitInt64:
			n0 := len(dst.i64Vals)
			dst.i64Vals = slices.Grow(dst.i64Vals, numVals)[:n0+numVals]
			clear(dst.i64Vals[n0:])
		case collections.ColumnSplitUint8:
			n0 := len(dst.u8Vals)
			dst.u8Vals = slices.Grow(dst.u8Vals, numVals)[:n0+numVals]
			clear(dst.u8Vals[n0:])
		case collections.ColumnSplitDictString, collections.ColumnSplitString:
			n0 := len(dst.strVals)
			dst.strVals = slices.Grow(dst.strVals, numVals)[:n0+numVals]
			clear(dst.strVals[n0:])
		case collections.ColumnSplitBytes:
			n0 := len(dst.bytesVals)
			dst.bytesVals = slices.Grow(dst.bytesVals, numVals)[:n0+numVals]
			clear(dst.bytesVals[n0:])
		default:
			return 0, fmt.Errorf("unsupported column type %s", spec.Type)
		}
		return numVals, nil
	}

	data := page.Data()
	if data.Kind() == encoding.Undefined {
		// Handles errorPage (NumNulls==0, Kind==Undefined) and any custom page
		// without direct Data() backing by reading through page.Values().
		return decodeParquetScalarPageViaValues(page, node, spec, dst, arena)
	}

	hasNulls := numNulls > 0
	defLevels := page.DefinitionLevels()
	maxDef := byte(node.defLevel)
	if hasNulls && len(defLevels) != numVals {
		return decodeParquetScalarPageViaValues(page, node, spec, dst, arena)
	}
	nonNullCount := int(rawNumVals - numNulls)
	dict := page.Dictionary()
	var idxs []int32
	if dict != nil {
		if data.Kind() != encoding.Int32 {
			return decodeParquetScalarPageViaValues(page, node, spec, dst, arena)
		}
		idxs = data.Int32()
		if len(idxs) < nonNullCount {
			return 0, fmt.Errorf("dictionary index page truncated: got %d indices, need %d", len(idxs), nonNullCount)
		}
	}

	switch spec.Type {
	case collections.ColumnSplitInt64:
		return decodeParquetInt64Page(page, node, data, dict, idxs, numVals, nonNullCount, hasNulls, defLevels, maxDef, dst, arena)
	case collections.ColumnSplitUint8:
		return decodeParquetUint8Page(page, node, data, dict, idxs, numVals, nonNullCount, hasNulls, defLevels, maxDef, dst, arena)
	case collections.ColumnSplitDictString, collections.ColumnSplitString:
		return decodeParquetStringPage(page, node, spec.Type == collections.ColumnSplitDictString, data, dict, idxs, numVals, nonNullCount, hasNulls, defLevels, maxDef, dst, arena, dc)
	case collections.ColumnSplitBytes:
		return decodeParquetBytesPage(page, node, data, dict, idxs, numVals, nonNullCount, hasNulls, defLevels, maxDef, dst, arena, dc)
	default:
		return 0, fmt.Errorf("unsupported column type %s", spec.Type)
	}
}

func scaleParquetInt64(iv int64, unit pqSplitTSUnit) (int64, error) {
	switch unit {
	case pqSplitTSMillis:
		const (
			minMillis = math.MinInt64 / 1_000_000
			maxMillis = math.MaxInt64 / 1_000_000
		)
		if iv < minMillis || iv > maxMillis {
			return 0, fmt.Errorf("millisecond timestamp %d overflows int64 nanoseconds", iv)
		}
		return iv * 1_000_000, nil
	case pqSplitTSMicros:
		const (
			minMicros = math.MinInt64 / 1_000
			maxMicros = math.MaxInt64 / 1_000
		)
		if iv < minMicros || iv > maxMicros {
			return 0, fmt.Errorf("microsecond timestamp %d overflows int64 nanoseconds", iv)
		}
		return iv * 1_000, nil
	default:
		return iv, nil
	}
}

func decodeParquetInt64Page(
	page parquet.Page,
	node *pqSplitNode,
	data encoding.Values,
	dict parquet.Dictionary,
	idxs []int32,
	numVals, nonNullCount int,
	hasNulls bool,
	defLevels []byte,
	maxDef byte,
	dst *parquetColumnBuf,
	arena *pqStringArena,
) (int, error) {
	dst.i64Vals = slices.Grow(dst.i64Vals, numVals)
	switch node.physKind {
	case parquet.Int64:
		if dict != nil {
			dictData := dict.Page().Data()
			if dictData.Kind() != encoding.Int64 {
				return decodeParquetScalarPageViaValues(page, node, collections.ColumnSplitColumnSpec{Type: collections.ColumnSplitInt64}, dst, arena)
			}
			if node.isUnsignedInt {
				dVals := dictData.Uint64()
				dLen := uint32(len(dVals))
				if !hasNulls {
					for _, idx := range idxs[:numVals] {
						if uint32(idx) >= dLen {
							return 0, fmt.Errorf("dictionary index %d out of range [0, %d)", idx, dLen)
						}
						u := dVals[idx]
						if u > math.MaxInt64 {
							return 0, fmt.Errorf("uint64 value %d overflows int64", u)
						}
						dst.i64Vals = append(dst.i64Vals, int64(u))
					}
				} else {
					vi := 0
					for _, dl := range defLevels {
						if dl != maxDef {
							dst.i64Vals = append(dst.i64Vals, 0)
							continue
						}
						idx := idxs[vi]
						vi++
						if uint32(idx) >= dLen {
							return 0, fmt.Errorf("dictionary index %d out of range [0, %d)", idx, dLen)
						}
						u := dVals[idx]
						if u > math.MaxInt64 {
							return 0, fmt.Errorf("uint64 value %d overflows int64", u)
						}
						dst.i64Vals = append(dst.i64Vals, int64(u))
					}
				}
				return numVals, nil
			}
			dVals := dictData.Int64()
			dLen := uint32(len(dVals))
			if !hasNulls {
				if node.tsUnit == pqSplitTSNone || node.tsUnit == pqSplitTSNanos {
					for _, idx := range idxs[:numVals] {
						if uint32(idx) >= dLen {
							return 0, fmt.Errorf("dictionary index %d out of range [0, %d)", idx, dLen)
						}
						dst.i64Vals = append(dst.i64Vals, dVals[idx])
					}
				} else {
					for _, idx := range idxs[:numVals] {
						if uint32(idx) >= dLen {
							return 0, fmt.Errorf("dictionary index %d out of range [0, %d)", idx, dLen)
						}
						v, err := scaleParquetInt64(dVals[idx], node.tsUnit)
						if err != nil {
							return 0, err
						}
						dst.i64Vals = append(dst.i64Vals, v)
					}
				}
			} else {
				vi := 0
				for _, dl := range defLevels {
					if dl != maxDef {
						dst.i64Vals = append(dst.i64Vals, 0)
						continue
					}
					idx := idxs[vi]
					vi++
					if uint32(idx) >= dLen {
						return 0, fmt.Errorf("dictionary index %d out of range [0, %d)", idx, dLen)
					}
					v, err := scaleParquetInt64(dVals[idx], node.tsUnit)
					if err != nil {
						return 0, err
					}
					dst.i64Vals = append(dst.i64Vals, v)
				}
			}
			return numVals, nil
		}

		if data.Kind() != encoding.Int64 {
			return decodeParquetScalarPageViaValues(page, node, collections.ColumnSplitColumnSpec{Type: collections.ColumnSplitInt64}, dst, arena)
		}
		if node.isUnsignedInt {
			raw := data.Uint64()
			if len(raw) < nonNullCount {
				return 0, fmt.Errorf("int64 page truncated: got %d values, need %d", len(raw), nonNullCount)
			}
			if !hasNulls {
				for _, u := range raw[:numVals] {
					if u > math.MaxInt64 {
						return 0, fmt.Errorf("uint64 value %d overflows int64", u)
					}
					dst.i64Vals = append(dst.i64Vals, int64(u))
				}
			} else {
				vi := 0
				for _, dl := range defLevels {
					if dl != maxDef {
						dst.i64Vals = append(dst.i64Vals, 0)
						continue
					}
					u := raw[vi]
					vi++
					if u > math.MaxInt64 {
						return 0, fmt.Errorf("uint64 value %d overflows int64", u)
					}
					dst.i64Vals = append(dst.i64Vals, int64(u))
				}
			}
			return numVals, nil
		}
		raw := data.Int64()
		if len(raw) < nonNullCount {
			return 0, fmt.Errorf("int64 page truncated: got %d values, need %d", len(raw), nonNullCount)
		}
		if !hasNulls {
			if node.tsUnit == pqSplitTSNone || node.tsUnit == pqSplitTSNanos {
				dst.i64Vals = append(dst.i64Vals, raw[:numVals]...)
				return numVals, nil
			}
			for _, iv := range raw[:numVals] {
				v, err := scaleParquetInt64(iv, node.tsUnit)
				if err != nil {
					return 0, err
				}
				dst.i64Vals = append(dst.i64Vals, v)
			}
			return numVals, nil
		}
		vi := 0
		for _, dl := range defLevels {
			if dl != maxDef {
				dst.i64Vals = append(dst.i64Vals, 0)
				continue
			}
			v, err := scaleParquetInt64(raw[vi], node.tsUnit)
			vi++
			if err != nil {
				return 0, err
			}
			dst.i64Vals = append(dst.i64Vals, v)
		}
		return numVals, nil

	case parquet.Int96:
		if dict != nil {
			dictData := dict.Page().Data()
			if dictData.Kind() != encoding.Int96 {
				return decodeParquetScalarPageViaValues(page, node, collections.ColumnSplitColumnSpec{Type: collections.ColumnSplitInt64}, dst, arena)
			}
			dVals := dictData.Int96()
			dLen := uint32(len(dVals))
			if !hasNulls {
				for _, idx := range idxs[:numVals] {
					if uint32(idx) >= dLen {
						return 0, fmt.Errorf("dictionary index %d out of range [0, %d)", idx, dLen)
					}
					v, err := parquetInt96ToUnixNanoChecked(dVals[idx])
					if err != nil {
						return 0, err
					}
					dst.i64Vals = append(dst.i64Vals, v)
				}
			} else {
				vi := 0
				for _, dl := range defLevels {
					if dl != maxDef {
						dst.i64Vals = append(dst.i64Vals, 0)
						continue
					}
					idx := idxs[vi]
					vi++
					if uint32(idx) >= dLen {
						return 0, fmt.Errorf("dictionary index %d out of range [0, %d)", idx, dLen)
					}
					v, err := parquetInt96ToUnixNanoChecked(dVals[idx])
					if err != nil {
						return 0, err
					}
					dst.i64Vals = append(dst.i64Vals, v)
				}
			}
			return numVals, nil
		}
		if data.Kind() != encoding.Int96 {
			return decodeParquetScalarPageViaValues(page, node, collections.ColumnSplitColumnSpec{Type: collections.ColumnSplitInt64}, dst, arena)
		}
		raw := data.Int96()
		if len(raw) < nonNullCount {
			return 0, fmt.Errorf("int96 page truncated: got %d values, need %d", len(raw), nonNullCount)
		}
		if !hasNulls {
			for _, i96 := range raw[:numVals] {
				v, err := parquetInt96ToUnixNanoChecked(i96)
				if err != nil {
					return 0, err
				}
				dst.i64Vals = append(dst.i64Vals, v)
			}
		} else {
			vi := 0
			for _, dl := range defLevels {
				if dl != maxDef {
					dst.i64Vals = append(dst.i64Vals, 0)
					continue
				}
				v, err := parquetInt96ToUnixNanoChecked(raw[vi])
				vi++
				if err != nil {
					return 0, err
				}
				dst.i64Vals = append(dst.i64Vals, v)
			}
		}
		return numVals, nil

	case parquet.Int32:
		if dict != nil {
			dictData := dict.Page().Data()
			if dictData.Kind() != encoding.Int32 {
				return decodeParquetScalarPageViaValues(page, node, collections.ColumnSplitColumnSpec{Type: collections.ColumnSplitInt64}, dst, arena)
			}
			if node.isUnsignedInt {
				dVals := dictData.Uint32()
				dLen := uint32(len(dVals))
				if !hasNulls {
					for _, idx := range idxs[:numVals] {
						if uint32(idx) >= dLen {
							return 0, fmt.Errorf("dictionary index %d out of range [0, %d)", idx, dLen)
						}
						dst.i64Vals = append(dst.i64Vals, int64(dVals[idx]))
					}
				} else {
					vi := 0
					for _, dl := range defLevels {
						if dl != maxDef {
							dst.i64Vals = append(dst.i64Vals, 0)
							continue
						}
						idx := idxs[vi]
						vi++
						if uint32(idx) >= dLen {
							return 0, fmt.Errorf("dictionary index %d out of range [0, %d)", idx, dLen)
						}
						dst.i64Vals = append(dst.i64Vals, int64(dVals[idx]))
					}
				}
				return numVals, nil
			}
			dVals := dictData.Int32()
			dLen := uint32(len(dVals))
			if !hasNulls {
				for _, idx := range idxs[:numVals] {
					if uint32(idx) >= dLen {
						return 0, fmt.Errorf("dictionary index %d out of range [0, %d)", idx, dLen)
					}
					dst.i64Vals = append(dst.i64Vals, int64(dVals[idx]))
				}
			} else {
				vi := 0
				for _, dl := range defLevels {
					if dl != maxDef {
						dst.i64Vals = append(dst.i64Vals, 0)
						continue
					}
					idx := idxs[vi]
					vi++
					if uint32(idx) >= dLen {
						return 0, fmt.Errorf("dictionary index %d out of range [0, %d)", idx, dLen)
					}
					dst.i64Vals = append(dst.i64Vals, int64(dVals[idx]))
				}
			}
			return numVals, nil
		}
		if data.Kind() != encoding.Int32 {
			return decodeParquetScalarPageViaValues(page, node, collections.ColumnSplitColumnSpec{Type: collections.ColumnSplitInt64}, dst, arena)
		}
		if node.isUnsignedInt {
			raw := data.Uint32()
			if len(raw) < nonNullCount {
				return 0, fmt.Errorf("int32 page truncated: got %d values, need %d", len(raw), nonNullCount)
			}
			if !hasNulls {
				for _, u := range raw[:numVals] {
					dst.i64Vals = append(dst.i64Vals, int64(u))
				}
			} else {
				vi := 0
				for _, dl := range defLevels {
					if dl != maxDef {
						dst.i64Vals = append(dst.i64Vals, 0)
						continue
					}
					dst.i64Vals = append(dst.i64Vals, int64(raw[vi]))
					vi++
				}
			}
			return numVals, nil
		}
		raw := data.Int32()
		if len(raw) < nonNullCount {
			return 0, fmt.Errorf("int32 page truncated: got %d values, need %d", len(raw), nonNullCount)
		}
		if !hasNulls {
			for _, v := range raw[:numVals] {
				dst.i64Vals = append(dst.i64Vals, int64(v))
			}
		} else {
			vi := 0
			for _, dl := range defLevels {
				if dl != maxDef {
					dst.i64Vals = append(dst.i64Vals, 0)
					continue
				}
				dst.i64Vals = append(dst.i64Vals, int64(raw[vi]))
				vi++
			}
		}
		return numVals, nil

	case parquet.Boolean:
		if dict != nil || data.Kind() != encoding.Boolean {
			return decodeParquetScalarPageViaValues(page, node, collections.ColumnSplitColumnSpec{Type: collections.ColumnSplitInt64}, dst, arena)
		}
		bits := data.Boolean()
		if len(bits)*8 < nonNullCount {
			return 0, fmt.Errorf("boolean page truncated: got %d bits, need %d", len(bits)*8, nonNullCount)
		}
		if !hasNulls {
			for i := 0; i < numVals; i++ {
				dst.i64Vals = append(dst.i64Vals, int64((bits[i>>3]>>(uint(i)&7))&1))
			}
		} else {
			vi := 0
			for _, dl := range defLevels {
				if dl != maxDef {
					dst.i64Vals = append(dst.i64Vals, 0)
					continue
				}
				dst.i64Vals = append(dst.i64Vals, int64((bits[vi>>3]>>(uint(vi)&7))&1))
				vi++
			}
		}
		return numVals, nil

	default:
		return 0, fmt.Errorf("cannot convert parquet %v to int64", node.physKind)
	}
}

func decodeParquetUint8Page(
	page parquet.Page,
	node *pqSplitNode,
	data encoding.Values,
	dict parquet.Dictionary,
	idxs []int32,
	numVals, nonNullCount int,
	hasNulls bool,
	defLevels []byte,
	maxDef byte,
	dst *parquetColumnBuf,
	arena *pqStringArena,
) (int, error) {
	dst.u8Vals = slices.Grow(dst.u8Vals, numVals)
	switch node.physKind {
	case parquet.Boolean:
		if dict != nil || data.Kind() != encoding.Boolean {
			return decodeParquetScalarPageViaValues(page, node, collections.ColumnSplitColumnSpec{Type: collections.ColumnSplitUint8}, dst, arena)
		}
		bits := data.Boolean()
		if len(bits)*8 < nonNullCount {
			return 0, fmt.Errorf("boolean page truncated: got %d bits, need %d", len(bits)*8, nonNullCount)
		}
		if !hasNulls {
			for i := 0; i < numVals; i++ {
				dst.u8Vals = append(dst.u8Vals, (bits[i>>3]>>(uint(i)&7))&1)
			}
		} else {
			vi := 0
			for _, dl := range defLevels {
				if dl != maxDef {
					dst.u8Vals = append(dst.u8Vals, 0)
					continue
				}
				dst.u8Vals = append(dst.u8Vals, (bits[vi>>3]>>(uint(vi)&7))&1)
				vi++
			}
		}
		return numVals, nil

	case parquet.Int32:
		if dict != nil {
			dictData := dict.Page().Data()
			if dictData.Kind() != encoding.Int32 {
				return decodeParquetScalarPageViaValues(page, node, collections.ColumnSplitColumnSpec{Type: collections.ColumnSplitUint8}, dst, arena)
			}
			if node.isUnsignedInt {
				dVals := dictData.Uint32()
				dLen := uint32(len(dVals))
				if !hasNulls {
					for _, idx := range idxs[:numVals] {
						if uint32(idx) >= dLen {
							return 0, fmt.Errorf("dictionary index %d out of range [0, %d)", idx, dLen)
						}
						u := dVals[idx]
						if u > 255 {
							return 0, fmt.Errorf("value %d out of uint8 range [0, 255]", u)
						}
						dst.u8Vals = append(dst.u8Vals, uint8(u))
					}
				} else {
					vi := 0
					for _, dl := range defLevels {
						if dl != maxDef {
							dst.u8Vals = append(dst.u8Vals, 0)
							continue
						}
						idx := idxs[vi]
						vi++
						if uint32(idx) >= dLen {
							return 0, fmt.Errorf("dictionary index %d out of range [0, %d)", idx, dLen)
						}
						u := dVals[idx]
						if u > 255 {
							return 0, fmt.Errorf("value %d out of uint8 range [0, 255]", u)
						}
						dst.u8Vals = append(dst.u8Vals, uint8(u))
					}
				}
				return numVals, nil
			}
			dVals := dictData.Int32()
			dLen := uint32(len(dVals))
			if !hasNulls {
				for _, idx := range idxs[:numVals] {
					if uint32(idx) >= dLen {
						return 0, fmt.Errorf("dictionary index %d out of range [0, %d)", idx, dLen)
					}
					iv := dVals[idx]
					if iv < 0 || iv > 255 {
						return 0, fmt.Errorf("value %d out of uint8 range [0, 255]", iv)
					}
					dst.u8Vals = append(dst.u8Vals, uint8(iv))
				}
			} else {
				vi := 0
				for _, dl := range defLevels {
					if dl != maxDef {
						dst.u8Vals = append(dst.u8Vals, 0)
						continue
					}
					idx := idxs[vi]
					vi++
					if uint32(idx) >= dLen {
						return 0, fmt.Errorf("dictionary index %d out of range [0, %d)", idx, dLen)
					}
					iv := dVals[idx]
					if iv < 0 || iv > 255 {
						return 0, fmt.Errorf("value %d out of uint8 range [0, 255]", iv)
					}
					dst.u8Vals = append(dst.u8Vals, uint8(iv))
				}
			}
			return numVals, nil
		}
		if data.Kind() != encoding.Int32 {
			return decodeParquetScalarPageViaValues(page, node, collections.ColumnSplitColumnSpec{Type: collections.ColumnSplitUint8}, dst, arena)
		}
		if node.isUnsignedInt {
			raw := data.Uint32()
			if len(raw) < nonNullCount {
				return 0, fmt.Errorf("int32 page truncated: got %d values, need %d", len(raw), nonNullCount)
			}
			if !hasNulls {
				for _, u := range raw[:numVals] {
					if u > 255 {
						return 0, fmt.Errorf("value %d out of uint8 range [0, 255]", u)
					}
					dst.u8Vals = append(dst.u8Vals, uint8(u))
				}
			} else {
				vi := 0
				for _, dl := range defLevels {
					if dl != maxDef {
						dst.u8Vals = append(dst.u8Vals, 0)
						continue
					}
					u := raw[vi]
					vi++
					if u > 255 {
						return 0, fmt.Errorf("value %d out of uint8 range [0, 255]", u)
					}
					dst.u8Vals = append(dst.u8Vals, uint8(u))
				}
			}
			return numVals, nil
		}
		raw := data.Int32()
		if len(raw) < nonNullCount {
			return 0, fmt.Errorf("int32 page truncated: got %d values, need %d", len(raw), nonNullCount)
		}
		if !hasNulls {
			for _, iv := range raw[:numVals] {
				if iv < 0 || iv > 255 {
					return 0, fmt.Errorf("value %d out of uint8 range [0, 255]", iv)
				}
				dst.u8Vals = append(dst.u8Vals, uint8(iv))
			}
		} else {
			vi := 0
			for _, dl := range defLevels {
				if dl != maxDef {
					dst.u8Vals = append(dst.u8Vals, 0)
					continue
				}
				iv := raw[vi]
				vi++
				if iv < 0 || iv > 255 {
					return 0, fmt.Errorf("value %d out of uint8 range [0, 255]", iv)
				}
				dst.u8Vals = append(dst.u8Vals, uint8(iv))
			}
		}
		return numVals, nil

	case parquet.Int64:
		if dict != nil {
			dictData := dict.Page().Data()
			if dictData.Kind() != encoding.Int64 {
				return decodeParquetScalarPageViaValues(page, node, collections.ColumnSplitColumnSpec{Type: collections.ColumnSplitUint8}, dst, arena)
			}
			if node.isUnsignedInt {
				dVals := dictData.Uint64()
				dLen := uint32(len(dVals))
				if !hasNulls {
					for _, idx := range idxs[:numVals] {
						if uint32(idx) >= dLen {
							return 0, fmt.Errorf("dictionary index %d out of range [0, %d)", idx, dLen)
						}
						u := dVals[idx]
						if u > 255 {
							return 0, fmt.Errorf("value %d out of uint8 range [0, 255]", u)
						}
						dst.u8Vals = append(dst.u8Vals, uint8(u))
					}
				} else {
					vi := 0
					for _, dl := range defLevels {
						if dl != maxDef {
							dst.u8Vals = append(dst.u8Vals, 0)
							continue
						}
						idx := idxs[vi]
						vi++
						if uint32(idx) >= dLen {
							return 0, fmt.Errorf("dictionary index %d out of range [0, %d)", idx, dLen)
						}
						u := dVals[idx]
						if u > 255 {
							return 0, fmt.Errorf("value %d out of uint8 range [0, 255]", u)
						}
						dst.u8Vals = append(dst.u8Vals, uint8(u))
					}
				}
				return numVals, nil
			}
			dVals := dictData.Int64()
			dLen := uint32(len(dVals))
			if !hasNulls {
				for _, idx := range idxs[:numVals] {
					if uint32(idx) >= dLen {
						return 0, fmt.Errorf("dictionary index %d out of range [0, %d)", idx, dLen)
					}
					iv := dVals[idx]
					if iv < 0 || iv > 255 {
						return 0, fmt.Errorf("value %d out of uint8 range [0, 255]", iv)
					}
					dst.u8Vals = append(dst.u8Vals, uint8(iv))
				}
			} else {
				vi := 0
				for _, dl := range defLevels {
					if dl != maxDef {
						dst.u8Vals = append(dst.u8Vals, 0)
						continue
					}
					idx := idxs[vi]
					vi++
					if uint32(idx) >= dLen {
						return 0, fmt.Errorf("dictionary index %d out of range [0, %d)", idx, dLen)
					}
					iv := dVals[idx]
					if iv < 0 || iv > 255 {
						return 0, fmt.Errorf("value %d out of uint8 range [0, 255]", iv)
					}
					dst.u8Vals = append(dst.u8Vals, uint8(iv))
				}
			}
			return numVals, nil
		}
		if data.Kind() != encoding.Int64 {
			return decodeParquetScalarPageViaValues(page, node, collections.ColumnSplitColumnSpec{Type: collections.ColumnSplitUint8}, dst, arena)
		}
		if node.isUnsignedInt {
			raw := data.Uint64()
			if len(raw) < nonNullCount {
				return 0, fmt.Errorf("int64 page truncated: got %d values, need %d", len(raw), nonNullCount)
			}
			if !hasNulls {
				for _, u := range raw[:numVals] {
					if u > 255 {
						return 0, fmt.Errorf("value %d out of uint8 range [0, 255]", u)
					}
					dst.u8Vals = append(dst.u8Vals, uint8(u))
				}
			} else {
				vi := 0
				for _, dl := range defLevels {
					if dl != maxDef {
						dst.u8Vals = append(dst.u8Vals, 0)
						continue
					}
					u := raw[vi]
					vi++
					if u > 255 {
						return 0, fmt.Errorf("value %d out of uint8 range [0, 255]", u)
					}
					dst.u8Vals = append(dst.u8Vals, uint8(u))
				}
			}
			return numVals, nil
		}
		raw := data.Int64()
		if len(raw) < nonNullCount {
			return 0, fmt.Errorf("int64 page truncated: got %d values, need %d", len(raw), nonNullCount)
		}
		if !hasNulls {
			for _, iv := range raw[:numVals] {
				if iv < 0 || iv > 255 {
					return 0, fmt.Errorf("value %d out of uint8 range [0, 255]", iv)
				}
				dst.u8Vals = append(dst.u8Vals, uint8(iv))
			}
		} else {
			vi := 0
			for _, dl := range defLevels {
				if dl != maxDef {
					dst.u8Vals = append(dst.u8Vals, 0)
					continue
				}
				iv := raw[vi]
				vi++
				if iv < 0 || iv > 255 {
					return 0, fmt.Errorf("value %d out of uint8 range [0, 255]", iv)
				}
				dst.u8Vals = append(dst.u8Vals, uint8(iv))
			}
		}
		return numVals, nil

	default:
		return 0, fmt.Errorf("cannot convert parquet %v to uint8", node.physKind)
	}
}

func decodeParquetStringPage(
	page parquet.Page,
	node *pqSplitNode,
	intern bool,
	data encoding.Values,
	dict parquet.Dictionary,
	idxs []int32,
	numVals, nonNullCount int,
	hasNulls bool,
	defLevels []byte,
	maxDef byte,
	dst *parquetColumnBuf,
	arena *pqStringArena,
	dc *pqScalarDictCache,
) (int, error) {
	dst.strVals = slices.Grow(dst.strVals, numVals)
	if dict != nil {
		if dc.dict != dict {
			dictData := dict.Page().Data()
			var vals []string
			switch {
			case node.physKind == parquet.ByteArray && dictData.Kind() == encoding.ByteArray:
				dBytes, dOffs := dictData.ByteArray()
				if len(dOffs) == 0 {
					vals = nil
				} else {
					dLen := len(dOffs) - 1
					vals = make([]string, dLen)
					for i := 0; i < dLen; i++ {
						lo, hi := dOffs[i], dOffs[i+1]
						if lo > hi || int(hi) > len(dBytes) {
							return 0, fmt.Errorf("byte_array dictionary offset out of range [%d:%d] (len=%d)", lo, hi, len(dBytes))
						}
						if intern {
							vals[i] = arena.internBytes(dBytes[lo:hi])
						} else {
							vals[i] = arena.copyBytes(dBytes[lo:hi])
						}
					}
				}
			case node.physKind == parquet.FixedLenByteArray && dictData.Kind() == encoding.FixedLenByteArray:
				dBytes, sz := dictData.FixedLenByteArray()
				if sz <= 0 {
					colType := collections.ColumnSplitString
					if intern {
						colType = collections.ColumnSplitDictString
					}
					return decodeParquetScalarPageViaValues(page, node, collections.ColumnSplitColumnSpec{Type: colType}, dst, arena)
				}
				dLen := len(dBytes) / sz
				vals = make([]string, dLen)
				for i := 0; i < dLen; i++ {
					b := dBytes[i*sz : (i+1)*sz]
					if intern {
						vals[i] = arena.internBytes(b)
					} else {
						vals[i] = arena.copyBytes(b)
					}
				}
			default:
				dLen := dict.Len()
				vals = make([]string, dLen)
				for i := 0; i < dLen; i++ {
					vals[i] = parquetLeafValueToArenaString(node, dict.Index(int32(i)), arena, intern)
				}
			}
			dc.dict = dict
			dc.strVals = vals
		}
		dictStrs := dc.strVals
		dLen := uint32(len(dictStrs))
		if !hasNulls {
			for _, idx := range idxs[:numVals] {
				if uint32(idx) >= dLen {
					return 0, fmt.Errorf("dictionary index %d out of range [0, %d)", idx, dLen)
				}
				dst.strVals = append(dst.strVals, dictStrs[idx])
			}
		} else {
			vi := 0
			for _, dl := range defLevels {
				if dl != maxDef {
					dst.strVals = append(dst.strVals, "")
					continue
				}
				idx := idxs[vi]
				vi++
				if uint32(idx) >= dLen {
					return 0, fmt.Errorf("dictionary index %d out of range [0, %d)", idx, dLen)
				}
				dst.strVals = append(dst.strVals, dictStrs[idx])
			}
		}
		return numVals, nil
	}

	switch {
	case node.physKind == parquet.ByteArray && data.Kind() == encoding.ByteArray:
		rawBytes, offs := data.ByteArray()
		if len(offs) < nonNullCount+1 {
			return 0, fmt.Errorf("byte_array page truncated: got %d offsets, need %d", len(offs), nonNullCount+1)
		}
		if !hasNulls {
			if intern {
				for i := 0; i < numVals; i++ {
					lo, hi := offs[i], offs[i+1]
					if lo > hi || int(hi) > len(rawBytes) {
						return 0, fmt.Errorf("byte_array page offset out of range [%d:%d] (len=%d)", lo, hi, len(rawBytes))
					}
					dst.strVals = append(dst.strVals, arena.internBytes(rawBytes[lo:hi]))
				}
			} else {
				for i := 0; i < numVals; i++ {
					lo, hi := offs[i], offs[i+1]
					if lo > hi || int(hi) > len(rawBytes) {
						return 0, fmt.Errorf("byte_array page offset out of range [%d:%d] (len=%d)", lo, hi, len(rawBytes))
					}
					dst.strVals = append(dst.strVals, arena.copyBytes(rawBytes[lo:hi]))
				}
			}
		} else {
			vi := 0
			for _, dl := range defLevels {
				if dl != maxDef {
					dst.strVals = append(dst.strVals, "")
					continue
				}
				lo, hi := offs[vi], offs[vi+1]
				vi++
				if lo > hi || int(hi) > len(rawBytes) {
					return 0, fmt.Errorf("byte_array page offset out of range [%d:%d] (len=%d)", lo, hi, len(rawBytes))
				}
				if intern {
					dst.strVals = append(dst.strVals, arena.internBytes(rawBytes[lo:hi]))
				} else {
					dst.strVals = append(dst.strVals, arena.copyBytes(rawBytes[lo:hi]))
				}
			}
		}
		return numVals, nil

	case node.physKind == parquet.FixedLenByteArray && data.Kind() == encoding.FixedLenByteArray:
		rawBytes, sz := data.FixedLenByteArray()
		if sz <= 0 || len(rawBytes) < nonNullCount*sz {
			return 0, fmt.Errorf("fixed_len_byte_array page truncated: got %d bytes, need %d", len(rawBytes), nonNullCount*sz)
		}
		if !hasNulls {
			for i := 0; i < numVals; i++ {
				b := rawBytes[i*sz : (i+1)*sz]
				if intern {
					dst.strVals = append(dst.strVals, arena.internBytes(b))
				} else {
					dst.strVals = append(dst.strVals, arena.copyBytes(b))
				}
			}
		} else {
			vi := 0
			for _, dl := range defLevels {
				if dl != maxDef {
					dst.strVals = append(dst.strVals, "")
					continue
				}
				b := rawBytes[vi*sz : (vi+1)*sz]
				vi++
				if intern {
					dst.strVals = append(dst.strVals, arena.internBytes(b))
				} else {
					dst.strVals = append(dst.strVals, arena.copyBytes(b))
				}
			}
		}
		return numVals, nil

	default:
		colType := collections.ColumnSplitString
		if intern {
			colType = collections.ColumnSplitDictString
		}
		return decodeParquetScalarPageViaValues(page, node, collections.ColumnSplitColumnSpec{Type: colType}, dst, arena)
	}
}

func decodeParquetBytesPage(
	page parquet.Page,
	node *pqSplitNode,
	data encoding.Values,
	dict parquet.Dictionary,
	idxs []int32,
	numVals, nonNullCount int,
	hasNulls bool,
	defLevels []byte,
	maxDef byte,
	dst *parquetColumnBuf,
	arena *pqStringArena,
	dc *pqScalarDictCache,
) (int, error) {
	dst.bytesVals = slices.Grow(dst.bytesVals, numVals)
	if dict != nil {
		if dc.dict != dict {
			dictData := dict.Page().Data()
			var vals [][]byte
			switch {
			case node.physKind == parquet.ByteArray && dictData.Kind() == encoding.ByteArray:
				dBytes, dOffs := dictData.ByteArray()
				if len(dOffs) > 0 {
					dLen := len(dOffs) - 1
					vals = make([][]byte, dLen)
					for i := 0; i < dLen; i++ {
						lo, hi := dOffs[i], dOffs[i+1]
						if lo > hi || int(hi) > len(dBytes) {
							return 0, fmt.Errorf("byte_array dictionary offset out of range [%d:%d] (len=%d)", lo, hi, len(dBytes))
						}
						vals[i] = arena.copyBytesSlice(dBytes[lo:hi])
					}
				}
			case node.physKind == parquet.FixedLenByteArray && dictData.Kind() == encoding.FixedLenByteArray:
				dBytes, sz := dictData.FixedLenByteArray()
				if sz <= 0 {
					return decodeParquetScalarPageViaValues(page, node, collections.ColumnSplitColumnSpec{Type: collections.ColumnSplitBytes}, dst, arena)
				}
				dLen := len(dBytes) / sz
				vals = make([][]byte, dLen)
				for i := 0; i < dLen; i++ {
					vals[i] = arena.copyBytesSlice(dBytes[i*sz : (i+1)*sz])
				}
			default:
				dLen := dict.Len()
				vals = make([][]byte, dLen)
				for i := 0; i < dLen; i++ {
					vals[i] = []byte(parquetLeafValueToArenaString(node, dict.Index(int32(i)), arena, false))
				}
			}
			dc.dict = dict
			dc.byteVals = vals
		}
		dictBytes := dc.byteVals
		dLen := uint32(len(dictBytes))
		if !hasNulls {
			for _, idx := range idxs[:numVals] {
				if uint32(idx) >= dLen {
					return 0, fmt.Errorf("dictionary index %d out of range [0, %d)", idx, dLen)
				}
				dst.bytesVals = append(dst.bytesVals, dictBytes[idx])
			}
		} else {
			vi := 0
			for _, dl := range defLevels {
				if dl != maxDef {
					dst.bytesVals = append(dst.bytesVals, nil)
					continue
				}
				idx := idxs[vi]
				vi++
				if uint32(idx) >= dLen {
					return 0, fmt.Errorf("dictionary index %d out of range [0, %d)", idx, dLen)
				}
				dst.bytesVals = append(dst.bytesVals, dictBytes[idx])
			}
		}
		return numVals, nil
	}

	switch {
	case node.physKind == parquet.ByteArray && data.Kind() == encoding.ByteArray:
		rawBytes, offs := data.ByteArray()
		if len(offs) < nonNullCount+1 {
			return 0, fmt.Errorf("byte_array page truncated: got %d offsets, need %d", len(offs), nonNullCount+1)
		}
		if !hasNulls {
			for i := 0; i < numVals; i++ {
				lo, hi := offs[i], offs[i+1]
				if lo > hi || int(hi) > len(rawBytes) {
					return 0, fmt.Errorf("byte_array page offset out of range [%d:%d] (len=%d)", lo, hi, len(rawBytes))
				}
				dst.bytesVals = append(dst.bytesVals, arena.copyBytesSlice(rawBytes[lo:hi]))
			}
		} else {
			vi := 0
			for _, dl := range defLevels {
				if dl != maxDef {
					dst.bytesVals = append(dst.bytesVals, nil)
					continue
				}
				lo, hi := offs[vi], offs[vi+1]
				vi++
				if lo > hi || int(hi) > len(rawBytes) {
					return 0, fmt.Errorf("byte_array page offset out of range [%d:%d] (len=%d)", lo, hi, len(rawBytes))
				}
				dst.bytesVals = append(dst.bytesVals, arena.copyBytesSlice(rawBytes[lo:hi]))
			}
		}
		return numVals, nil

	case node.physKind == parquet.FixedLenByteArray && data.Kind() == encoding.FixedLenByteArray:
		rawBytes, sz := data.FixedLenByteArray()
		if sz <= 0 || len(rawBytes) < nonNullCount*sz {
			return 0, fmt.Errorf("fixed_len_byte_array page truncated: got %d bytes, need %d", len(rawBytes), nonNullCount*sz)
		}
		if !hasNulls {
			for i := 0; i < numVals; i++ {
				dst.bytesVals = append(dst.bytesVals, arena.copyBytesSlice(rawBytes[i*sz:(i+1)*sz]))
			}
		} else {
			vi := 0
			for _, dl := range defLevels {
				if dl != maxDef {
					dst.bytesVals = append(dst.bytesVals, nil)
					continue
				}
				dst.bytesVals = append(dst.bytesVals, arena.copyBytesSlice(rawBytes[vi*sz:(vi+1)*sz]))
				vi++
			}
		}
		return numVals, nil

	default:
		return decodeParquetScalarPageViaValues(page, node, collections.ColumnSplitColumnSpec{Type: collections.ColumnSplitBytes}, dst, arena)
	}
}

func decodeParquetScalarPageViaValues(
	page parquet.Page,
	node *pqSplitNode,
	spec collections.ColumnSplitColumnSpec,
	dst *parquetColumnBuf,
	arena *pqStringArena,
) (int, error) {
	vr := page.Values()
	var vbuf [256]parquet.Value
	seen := 0
	for {
		n, err := vr.ReadValues(vbuf[:])
		for i := 0; i < n; i++ {
			v := vbuf[i]
			isNull := v.IsNull() || v.DefinitionLevel() < node.defLevel
			switch spec.Type {
			case collections.ColumnSplitInt64:
				if isNull {
					dst.i64Vals = append(dst.i64Vals, 0)
				} else {
					iv, convErr := decodePQInt64Value(node, v)
					if convErr != nil {
						return seen, convErr
					}
					dst.i64Vals = append(dst.i64Vals, iv)
				}
			case collections.ColumnSplitUint8:
				if isNull {
					dst.u8Vals = append(dst.u8Vals, 0)
				} else {
					uv, convErr := decodePQUint8Value(node, v)
					if convErr != nil {
						return seen, convErr
					}
					dst.u8Vals = append(dst.u8Vals, uv)
				}
			case collections.ColumnSplitDictString:
				if isNull {
					dst.strVals = append(dst.strVals, "")
				} else {
					dst.strVals = append(dst.strVals, parquetLeafValueToArenaString(node, v, arena, true))
				}
			case collections.ColumnSplitString:
				if isNull {
					dst.strVals = append(dst.strVals, "")
				} else {
					dst.strVals = append(dst.strVals, parquetLeafValueToArenaString(node, v, arena, false))
				}
			case collections.ColumnSplitBytes:
				if isNull {
					dst.bytesVals = append(dst.bytesVals, nil)
				} else if node.physKind == parquet.ByteArray || node.physKind == parquet.FixedLenByteArray {
					dst.bytesVals = append(dst.bytesVals, arena.copyBytesSlice(v.ByteArray()))
				} else {
					dst.bytesVals = append(dst.bytesVals, []byte(parquetLeafValueToArenaString(node, v, arena, false)))
				}
			default:
				return seen, fmt.Errorf("unsupported column type %s", spec.Type)
			}
			seen++
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return seen, nil
			}
			return seen, err
		}
		if n == 0 {
			return seen, io.ErrNoProgress
		}
	}
}

// --- Direct Page-Stream Decoder for Scalar MAP Columns ---

type pqLeafValueStream struct {
	pages     parquet.Pages
	curPage   parquet.Page
	curReader parquet.ValueReader
	buf       [512]parquet.Value
	pos       int
	n         int
	pageEOF   bool
	eof       bool
}

func newPQLeafValueStream(chunk parquet.ColumnChunk) pqLeafValueStream {
	return pqLeafValueStream{pages: chunk.Pages()}
}

func (s *pqLeafValueStream) close() {
	if s.curPage != nil {
		parquet.Release(s.curPage)
		s.curPage = nil
		s.curReader = nil
	}
	if s.pages != nil {
		_ = s.pages.Close()
		s.pages = nil
	}
}

func (s *pqLeafValueStream) fill(ctx context.Context) (bool, error) {
	for s.pos >= s.n {
		if s.eof {
			return false, nil
		}
		if s.curReader != nil && s.pageEOF {
			parquet.Release(s.curPage)
			s.curPage = nil
			s.curReader = nil
			s.pageEOF = false
		}
		if s.curReader == nil {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			p, err := s.pages.ReadPage()
			if err != nil {
				if errors.Is(err, io.EOF) {
					s.eof = true
					return false, nil
				}
				return false, err
			}
			s.curPage = p
			s.curReader = p.Values()
			s.pageEOF = false
		}
		n, err := s.curReader.ReadValues(s.buf[:])
		if n > 0 {
			s.pos = 0
			s.n = n
			if err != nil {
				if errors.Is(err, io.EOF) {
					s.pageEOF = true
					return true, nil
				}
				return false, err
			}
			return true, nil
		}
		if errors.Is(err, io.EOF) {
			parquet.Release(s.curPage)
			s.curPage = nil
			s.curReader = nil
			s.pageEOF = false
			continue
		}
		if err != nil {
			return false, err
		}
		return false, io.ErrNoProgress
	}
	return true, nil
}

func (s *pqLeafValueStream) next(ctx context.Context) (parquet.Value, bool, error) {
	ok, err := s.fill(ctx)
	if !ok || err != nil {
		return parquet.Value{}, false, err
	}
	v := s.buf[s.pos]
	s.pos++
	return v, true, nil
}

func (s *pqLeafValueStream) peek(ctx context.Context) (parquet.Value, bool, error) {
	ok, err := s.fill(ctx)
	if !ok || err != nil {
		return parquet.Value{}, false, err
	}
	return s.buf[s.pos], true, nil
}

func readParquetStringMapColumn(
	ctx context.Context,
	path string,
	allChunks []parquet.ColumnChunk,
	n *pqSplitNode,
	spec collections.ColumnSplitColumnSpec,
	numRows int,
	dst *parquetColumnBuf,
	arena *pqStringArena,
) error {
	if n.mapKey.leafIdx < 0 || n.mapKey.leafIdx >= len(allChunks) {
		return fmt.Errorf("objstore: parquet %q column %q map key leaf %d out of range (%d)", path, spec.Name, n.mapKey.leafIdx, len(allChunks))
	}
	keyStream := newPQLeafValueStream(allChunks[n.mapKey.leafIdx])
	defer keyStream.close()

	hasVal := n.mapVal != nil
	var valStream pqLeafValueStream
	if hasVal {
		if n.mapVal.leafIdx < 0 || n.mapVal.leafIdx >= len(allChunks) {
			return fmt.Errorf("objstore: parquet %q column %q map val leaf %d out of range (%d)", path, spec.Name, n.mapVal.leafIdx, len(allChunks))
		}
		valStream = newPQLeafValueStream(allChunks[n.mapVal.leafIdx])
		defer valStream.close()
	}

	dst.mapRowEnds = slices.Grow(dst.mapRowEnds, numRows)
	for row := 0; row < numRows; row++ {
		kv, ok, err := keyStream.next(ctx)
		if err != nil {
			return fmt.Errorf("objstore: parquet %q column %q: %w", path, spec.Name, err)
		}
		if !ok {
			return fmt.Errorf("objstore: parquet %q column %q truncated: read %d rows, expected %d", path, spec.Name, row, numRows)
		}
		if kv.RepetitionLevel() != 0 {
			return fmt.Errorf("objstore: parquet %q column %q unexpected repetition level %d at row %d start", path, spec.Name, kv.RepetitionLevel(), row)
		}
		if kv.DefinitionLevel() < n.entryRepDefLevel {
			// Map is NULL or empty: consume matching placeholder from value leaf.
			if hasVal {
				if _, vok, verr := valStream.next(ctx); verr != nil {
					return fmt.Errorf("objstore: parquet %q column %q: %w", path, spec.Name, verr)
				} else if !vok {
					return fmt.Errorf("objstore: parquet %q column %q value leaf truncated at row %d", path, spec.Name, row)
				}
			}
			dst.mapRowEnds = append(dst.mapRowEnds, uint32(len(dst.mapKeys)))
			continue
		}

		for {
			keyStr := ""
			if !kv.IsNull() && kv.DefinitionLevel() >= n.mapKey.defLevel {
				keyStr = parquetLeafValueToArenaString(n.mapKey, kv, arena, true)
			}
			valStr := ""
			if hasVal {
				vv, vok, verr := valStream.next(ctx)
				if verr != nil {
					return fmt.Errorf("objstore: parquet %q column %q: %w", path, spec.Name, verr)
				}
				if !vok {
					return fmt.Errorf("objstore: parquet %q column %q value leaf truncated at row %d", path, spec.Name, row)
				}
				if !vv.IsNull() && vv.DefinitionLevel() >= n.mapVal.defLevel {
					valStr = parquetLeafValueToArenaString(n.mapVal, vv, arena, false)
				}
			}
			if uint64(len(dst.mapKeys)) >= uint64(math.MaxUint32) {
				return fmt.Errorf("objstore: parquet %q column %q exceeds max uint32 entries", path, spec.Name)
			}
			dst.mapKeys = append(dst.mapKeys, keyStr)
			dst.mapVals = append(dst.mapVals, valStr)

			nextKV, nextOK, nextErr := keyStream.peek(ctx)
			if nextErr != nil {
				return fmt.Errorf("objstore: parquet %q column %q: %w", path, spec.Name, nextErr)
			}
			if !nextOK || nextKV.RepetitionLevel() < n.entryRepLevel {
				break
			}
			keyStream.pos++
			kv = nextKV
		}
		dst.mapRowEnds = append(dst.mapRowEnds, uint32(len(dst.mapKeys)))
	}

	if _, extra, err := keyStream.peek(ctx); err != nil {
		return fmt.Errorf("objstore: parquet %q column %q: %w", path, spec.Name, err)
	} else if extra {
		return fmt.Errorf("objstore: parquet %q column %q has trailing values beyond %d rows", path, spec.Name, numRows)
	}
	if hasVal {
		if _, extra, err := valStream.peek(ctx); err != nil {
			return fmt.Errorf("objstore: parquet %q column %q: %w", path, spec.Name, err)
		} else if extra {
			return fmt.Errorf("objstore: parquet %q column %q value leaf has trailing values beyond %d rows", path, spec.Name, numRows)
		}
	}
	return nil
}

// --- Row-wise Fallback Decoders (Straddling RGs & Nested Columns) ---

func appendPQNodeToColumn(
	n *pqSplitNode,
	spec collections.ColumnSplitColumnSpec,
	slots [][]parquet.Value,
	pos []int,
	dst *parquetColumnBuf,
	arena *pqStringArena,
) error {
	switch spec.Type {
	case collections.ColumnSplitInt64:
		v, err := decodePQInt64(n, slots, pos)
		if err != nil {
			return err
		}
		dst.i64Vals = append(dst.i64Vals, v)
	case collections.ColumnSplitUint8:
		v, err := decodePQUint8(n, slots, pos)
		if err != nil {
			return err
		}
		dst.u8Vals = append(dst.u8Vals, v)
	case collections.ColumnSplitDictString:
		v, err := decodePQString(n, slots, pos, arena, true)
		if err != nil {
			return err
		}
		dst.strVals = append(dst.strVals, v)
	case collections.ColumnSplitString:
		v, err := decodePQString(n, slots, pos, arena, false)
		if err != nil {
			return err
		}
		dst.strVals = append(dst.strVals, v)
	case collections.ColumnSplitBytes:
		v, err := decodePQBytes(n, slots, pos, arena)
		if err != nil {
			return err
		}
		dst.bytesVals = append(dst.bytesVals, v)
	case collections.ColumnSplitStringMap:
		if err := appendPQStringMapFlat(n, slots, pos, dst, arena); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unsupported column type %s", spec.Type)
	}
	return nil
}

func consumePQLeaf(n *pqSplitNode, slots [][]parquet.Value, pos []int) (parquet.Value, bool) {
	s := slots[n.slotIdx]
	p := pos[n.slotIdx]
	if p >= len(s) {
		return parquet.Value{}, false
	}
	v := s[p]
	pos[n.slotIdx] = p + 1
	if v.IsNull() || v.DefinitionLevel() < n.defLevel {
		return parquet.Value{}, false
	}
	return v, true
}

func decodePQInt64Value(n *pqSplitNode, v parquet.Value) (int64, error) {
	switch n.physKind {
	case parquet.Int64:
		if n.isUnsignedInt {
			u := v.Uint64()
			if u > math.MaxInt64 {
				return 0, fmt.Errorf("uint64 value %d overflows int64", u)
			}
			return int64(u), nil
		}
		return scaleParquetInt64(v.Int64(), n.tsUnit)
	case parquet.Int96:
		return parquetInt96ToUnixNanoChecked(v.Int96())
	case parquet.Int32:
		if n.isUnsignedInt {
			return int64(uint32(v.Int32())), nil
		}
		return int64(v.Int32()), nil
	case parquet.Boolean:
		if v.Boolean() {
			return 1, nil
		}
		return 0, nil
	default:
		return 0, fmt.Errorf("cannot convert parquet %v to int64", n.physKind)
	}
}

func decodePQInt64(n *pqSplitNode, slots [][]parquet.Value, pos []int) (int64, error) {
	if n.kind != pqSplitLeaf {
		return 0, fmt.Errorf("cannot decode non-leaf parquet node into int64")
	}
	v, ok := consumePQLeaf(n, slots, pos)
	if !ok {
		return 0, nil
	}
	return decodePQInt64Value(n, v)
}

func parquetInt96ToUnixNanoChecked(i96 deprecated.Int96) (int64, error) {
	const (
		julianUnixEpoch = 2440588
		nanosPerSec     = 1_000_000_000
		maxSec          = math.MaxInt64 / nanosPerSec
		maxRem          = math.MaxInt64 % nanosPerSec
		minSec          = math.MinInt64 / nanosPerSec
		minRem          = math.MinInt64 % nanosPerSec // negative (-854775808)
	)
	nanosOfDay := uint64(i96[0]) | (uint64(i96[1]) << 32)
	julianDay := int64(i96[2])
	totalSec := (julianDay-julianUnixEpoch)*86400 + int64(nanosOfDay/nanosPerSec)
	remNanos := int64(nanosOfDay % nanosPerSec)

	if totalSec > maxSec || (totalSec == maxSec && remNanos > maxRem) {
		return 0, fmt.Errorf("int96 timestamp (sec=%d nsec=%d) overflows int64 nanoseconds", totalSec, remNanos)
	}
	if totalSec < minSec-1 || (totalSec == minSec-1 && remNanos < nanosPerSec+minRem) {
		return 0, fmt.Errorf("int96 timestamp (sec=%d nsec=%d) underflows int64 nanoseconds", totalSec, remNanos)
	}
	if totalSec == minSec-1 {
		return minSec*nanosPerSec - (nanosPerSec - remNanos), nil
	}
	return totalSec*nanosPerSec + remNanos, nil
}

func decodePQUint8Value(n *pqSplitNode, v parquet.Value) (uint8, error) {
	switch n.physKind {
	case parquet.Boolean:
		if v.Boolean() {
			return 1, nil
		}
		return 0, nil
	case parquet.Int32:
		iv := int64(v.Int32())
		if n.isUnsignedInt {
			iv = int64(uint32(v.Int32()))
		}
		if iv < 0 || iv > 255 {
			return 0, fmt.Errorf("value %d out of uint8 range [0, 255]", iv)
		}
		return uint8(iv), nil
	case parquet.Int64:
		if n.isUnsignedInt {
			u := v.Uint64()
			if u > 255 {
				return 0, fmt.Errorf("value %d out of uint8 range [0, 255]", u)
			}
			return uint8(u), nil
		}
		iv := v.Int64()
		if iv < 0 || iv > 255 {
			return 0, fmt.Errorf("value %d out of uint8 range [0, 255]", iv)
		}
		return uint8(iv), nil
	default:
		return 0, fmt.Errorf("cannot convert parquet %v to uint8", n.physKind)
	}
}

func decodePQUint8(n *pqSplitNode, slots [][]parquet.Value, pos []int) (uint8, error) {
	if n.kind != pqSplitLeaf {
		return 0, fmt.Errorf("cannot decode non-leaf parquet node into uint8")
	}
	v, ok := consumePQLeaf(n, slots, pos)
	if !ok {
		return 0, nil
	}
	return decodePQUint8Value(n, v)
}

func parquetLeafValueToArenaString(n *pqSplitNode, v parquet.Value, arena *pqStringArena, intern bool) string {
	switch n.physKind {
	case parquet.ByteArray, parquet.FixedLenByteArray:
		b := v.ByteArray()
		if intern {
			return arena.internBytes(b)
		}
		return arena.copyBytes(b)
	case parquet.Int64:
		var buf [32]byte
		var b []byte
		if n.isUnsignedInt {
			b = strconv.AppendUint(buf[:0], v.Uint64(), 10)
		} else {
			b = strconv.AppendInt(buf[:0], v.Int64(), 10)
		}
		if intern {
			return arena.internBytes(b)
		}
		return arena.copyBytes(b)
	case parquet.Int32:
		var buf [32]byte
		var b []byte
		if n.isUnsignedInt {
			b = strconv.AppendUint(buf[:0], uint64(uint32(v.Int32())), 10)
		} else {
			b = strconv.AppendInt(buf[:0], int64(v.Int32()), 10)
		}
		if intern {
			return arena.internBytes(b)
		}
		return arena.copyBytes(b)
	case parquet.Float:
		var buf [32]byte
		b := strconv.AppendFloat(buf[:0], float64(v.Float()), 'g', -1, 32)
		if intern {
			return arena.internBytes(b)
		}
		return arena.copyBytes(b)
	case parquet.Double:
		var buf [64]byte
		b := strconv.AppendFloat(buf[:0], v.Double(), 'g', -1, 64)
		if intern {
			return arena.internBytes(b)
		}
		return arena.copyBytes(b)
	case parquet.Boolean:
		if v.Boolean() {
			return "true"
		}
		return "false"
	default:
		s := v.String()
		if intern {
			return arena.internString(s)
		}
		return s
	}
}

func decodePQString(n *pqSplitNode, slots [][]parquet.Value, pos []int, arena *pqStringArena, intern bool) (string, error) {
	if n.kind == pqSplitLeaf {
		v, ok := consumePQLeaf(n, slots, pos)
		if !ok {
			return "", nil
		}
		return parquetLeafValueToArenaString(n, v, arena, intern), nil
	}
	if n.kind == pqSplitMap {
		m, err := decodePQStringMapTemp(n, slots, pos, arena)
		if err != nil {
			return "", err
		}
		if len(m) == 0 {
			return "", nil
		}
		raw, err := json.Marshal(m)
		if err != nil {
			return "", err
		}
		if intern {
			return arena.internBytes(raw), nil
		}
		return arena.copyBytes(raw), nil
	}
	// Nested non-map fallback: consume all values in slot range and return compact representation.
	if n.firstSlot >= 0 {
		var vals []string
		for sl := n.firstSlot; sl <= n.lastSlot; sl++ {
			for pos[sl] < len(slots[sl]) {
				v := slots[sl][pos[sl]]
				pos[sl]++
				if !v.IsNull() {
					vals = append(vals, v.String())
				}
			}
		}
		if len(vals) > 0 {
			raw, _ := json.Marshal(vals)
			if intern {
				return arena.internBytes(raw), nil
			}
			return arena.copyBytes(raw), nil
		}
	}
	return "", nil
}

func decodePQBytes(n *pqSplitNode, slots [][]parquet.Value, pos []int, arena *pqStringArena) ([]byte, error) {
	if n.kind != pqSplitLeaf {
		s, err := decodePQString(n, slots, pos, arena, false)
		if err != nil || s == "" {
			return nil, err
		}
		return []byte(s), nil
	}
	v, ok := consumePQLeaf(n, slots, pos)
	if !ok {
		return nil, nil
	}
	switch n.physKind {
	case parquet.ByteArray, parquet.FixedLenByteArray:
		return arena.copyBytesSlice(v.ByteArray()), nil
	default:
		return []byte(parquetLeafValueToArenaString(n, v, arena, false)), nil
	}
}

func appendPQStringMapFlat(n *pqSplitNode, slots [][]parquet.Value, pos []int, dst *parquetColumnBuf, arena *pqStringArena) error {
	if n.kind != pqSplitMap || n.mapKey == nil || n.mapKey.kind != pqSplitLeaf || (n.mapVal != nil && n.mapVal.kind != pqSplitLeaf) {
		return fmt.Errorf("cannot decode non-scalar map parquet column into string_map")
	}
	keySlotIdx := n.mapKey.slotIdx
	kSlice := slots[keySlotIdx]
	if pos[keySlotIdx] >= len(kSlice) {
		dst.mapRowEnds = append(dst.mapRowEnds, uint32(len(dst.mapKeys)))
		return nil
	}
	firstV := kSlice[pos[keySlotIdx]]
	if firstV.DefinitionLevel() < n.entryRepDefLevel {
		// Map is NULL or empty: advance placeholder slots in subtree.
		for sl := n.firstSlot; sl <= n.lastSlot; sl++ {
			if pos[sl] < len(slots[sl]) {
				pos[sl]++
			}
		}
		dst.mapRowEnds = append(dst.mapRowEnds, uint32(len(dst.mapKeys)))
		return nil
	}

	for {
		kp := pos[keySlotIdx]
		if kp >= len(kSlice) {
			break
		}
		kv := kSlice[kp]
		pos[keySlotIdx] = kp + 1
		keyStr := ""
		if !kv.IsNull() && kv.DefinitionLevel() >= n.mapKey.defLevel {
			keyStr = parquetLeafValueToArenaString(n.mapKey, kv, arena, true)
		}
		valStr := ""
		if n.mapVal != nil {
			vSlotIdx := n.mapVal.slotIdx
			vp := pos[vSlotIdx]
			if vp < len(slots[vSlotIdx]) {
				vv := slots[vSlotIdx][vp]
				pos[vSlotIdx] = vp + 1
				if !vv.IsNull() && vv.DefinitionLevel() >= n.mapVal.defLevel {
					valStr = parquetLeafValueToArenaString(n.mapVal, vv, arena, false)
				}
			}
		}
		if uint64(len(dst.mapKeys)) >= uint64(math.MaxUint32) {
			return fmt.Errorf("string_map column exceeds max uint32 entries")
		}
		dst.mapKeys = append(dst.mapKeys, keyStr)
		dst.mapVals = append(dst.mapVals, valStr)
		if pos[keySlotIdx] >= len(kSlice) || kSlice[pos[keySlotIdx]].RepetitionLevel() < n.entryRepLevel {
			break
		}
	}
	dst.mapRowEnds = append(dst.mapRowEnds, uint32(len(dst.mapKeys)))
	return nil
}

func decodePQStringMapTemp(n *pqSplitNode, slots [][]parquet.Value, pos []int, arena *pqStringArena) (map[string]string, error) {
	if n.kind != pqSplitMap || n.mapKey == nil || n.mapKey.kind != pqSplitLeaf || (n.mapVal != nil && n.mapVal.kind != pqSplitLeaf) {
		return nil, fmt.Errorf("cannot decode non-scalar map parquet column into string_map")
	}
	keySlotIdx := n.mapKey.slotIdx
	kSlice := slots[keySlotIdx]
	if pos[keySlotIdx] >= len(kSlice) {
		return nil, nil
	}
	firstV := kSlice[pos[keySlotIdx]]
	if firstV.DefinitionLevel() < n.entryRepDefLevel {
		for sl := n.firstSlot; sl <= n.lastSlot; sl++ {
			if pos[sl] < len(slots[sl]) {
				pos[sl]++
			}
		}
		return nil, nil
	}

	m := make(map[string]string)
	for {
		kp := pos[keySlotIdx]
		if kp >= len(kSlice) {
			break
		}
		kv := kSlice[kp]
		pos[keySlotIdx] = kp + 1
		keyStr := ""
		if !kv.IsNull() && kv.DefinitionLevel() >= n.mapKey.defLevel {
			keyStr = parquetLeafValueToArenaString(n.mapKey, kv, arena, true)
		}
		valStr := ""
		if n.mapVal != nil {
			vSlotIdx := n.mapVal.slotIdx
			vp := pos[vSlotIdx]
			if vp < len(slots[vSlotIdx]) {
				vv := slots[vSlotIdx][vp]
				pos[vSlotIdx] = vp + 1
				if !vv.IsNull() && vv.DefinitionLevel() >= n.mapVal.defLevel {
					valStr = parquetLeafValueToArenaString(n.mapVal, vv, arena, false)
				}
			}
		}
		m[keyStr] = valStr
		if pos[keySlotIdx] >= len(kSlice) || kSlice[pos[keySlotIdx]].RepetitionLevel() < n.entryRepLevel {
			break
		}
	}
	if len(m) == 0 {
		return nil, nil
	}
	return m, nil
}
