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
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/deprecated"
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

	// BlockRows configures the ColumnSplit block size in rows (default 4096).
	BlockRows int

	// SortKeys specifies the multi-key ordering applied across rows before
	// slicing into splits (so each split is sorted by SortKeys and achieves
	// tight timestamp/partition pruning bounds).
	SortKeys []ParquetSplitSortKey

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

	// Concurrency bounds parallel Parquet ingest, split build, and upload work.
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
	sortSpecs := make([]resolvedSortKey, len(opts.SortKeys))
	for i, sk := range opts.SortKeys {
		idx, ok := colByName[sk.Column]
		if !ok {
			return nil, nil, fmt.Errorf("objstore: SortKey column %q not found in schema", sk.Column)
		}
		if schema[idx].Type == collections.ColumnSplitStringMap {
			return nil, nil, fmt.Errorf("objstore: SortKey column %q cannot have type string_map", sk.Column)
		}
		sortSpecs[i] = resolvedSortKey{colIdx: idx, colType: schema[idx].Type, desc: sk.Desc}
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

	// Stream all Parquet files and row groups in parallel into typed columnar chunks.
	table, err := readParquetFilesToColumnarTable(ctx, paths, schema, concurrency)
	if err != nil {
		return nil, nil, err
	}

	stats := &ParquetSplitBuildStats{
		InputFiles:        len(paths),
		InputParquetBytes: totalParquetBytes,
		TotalRows:         uint64(table.rowCount),
	}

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

	// Build global permutation order using SortKeys.
	order := make([]int, table.rowCount)
	for i := range order {
		order[i] = i
	}
	if len(sortSpecs) > 0 {
		sort.Slice(order, func(i, j int) bool {
			ri, rj := order[i], order[j]
			for _, sk := range sortSpecs {
				cmp := compareTableValues(table, sk.colIdx, sk.colType, ri, rj)
				if cmp != 0 {
					if sk.desc {
						return cmp > 0
					}
					return cmp < 0
				}
			}
			return ri < rj
		})
	}

	numSplits := computeNumSplits(table.rowCount, opts.NumSplits, opts.TargetRowsPerSplit)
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

	descriptors := make([]SplitDescriptor, numSplits)
	splitStats := make([]ParquetSplitBuildStats, numSplits)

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
				desc, ss, err := buildAndUploadOneSplit(
					runCtx,
					backend,
					prefix,
					tk.splitIdx,
					order[tk.start:tk.end],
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
		TotalRows:  uint64(table.rowCount),
		TotalBytes: stats.TotalAssetBytes,
		Splits:     descriptors,
	}
	published, err := PublishSplitSetManifest(ctx, backend, prefix, manifest)
	if err != nil {
		return nil, nil, err
	}
	return published, stats, nil
}

func computeNumSplits(totalRows, numSplits, targetRowsPerSplit int) int {
	if totalRows <= 0 {
		return 0
	}
	n := 1
	if numSplits > 0 {
		n = numSplits
	} else if targetRowsPerSplit > 0 {
		n = (totalRows + targetRowsPerSplit - 1) / targetRowsPerSplit
	}
	if n < 1 {
		n = 1
	}
	if n > totalRows {
		n = totalRows
	}
	return n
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
		coldBuf, coldStats, err := buildColumnSplitAssetBytes(coldSchema, coldOrigIdx, rowOrder, table, opts.BlockRows, opts.AutoCodecProfile)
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
		for docID, r := range rowOrder {
			if err := tw.AddDocument(uint32(docID), textCol.strVals[r]); err != nil {
				return desc, ss, fmt.Errorf("objstore: index %s doc %d: %w", splitID, docID, err)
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
	if tsColIdx >= 0 && splitRows > 0 {
		tsVals := table.cols[tsColIdx].i64Vals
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

	var services []string
	if partColIdx >= 0 && splitRows > 0 {
		partVals := table.cols[partColIdx].strVals
		seen := make(map[string]struct{}, 16)
		for _, r := range rowOrder {
			s := partVals[r]
			if s == "" {
				continue
			}
			if _, ok := seen[s]; !ok {
				seen[s] = struct{}{}
				services = append(services, s)
			}
		}
		sort.Strings(services)
	}

	_ = fullSchema
	desc = SplitDescriptor{
		SplitID:      splitID,
		Prefix:       splitRelPrefix,
		RowCount:     uint64(splitRows),
		MinTimestamp: minTS,
		MaxTimestamp: maxTS,
		Services:     services,
		TotalBytes:   ss.TotalAssetBytes,
		Assets:       assets,
		CustomMeta: map[string]string{
			"format":            "columnsplit-v1",
			"autocodec_profile": opts.AutoCodecProfile.String(),
		},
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
			vals := make([]map[string]string, n)
			for i, r := range rowOrder {
				vals[i] = src.mapVals[r]
			}
			if err := w.AppendStringMap(ci, vals); err != nil {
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
	sort.Strings(paths)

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
		spec := inferColumnSpecFromParquetCol(tc, opts, coldSet)
		schema = append(schema, spec)
	}
	return schema, nil
}

func inferColumnSpecFromParquetCol(tc *parquet.Column, opts ParquetSplitBuildOptions, coldSet map[string]struct{}) collections.ColumnSplitColumnSpec {
	name := tc.Name()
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
			spec.Type = collections.ColumnSplitStringMap
			return spec
		}
		spec.Type = collections.ColumnSplitString
		return spec
	}

	switch v := lt.(type) {
	case *format.TimestampType:
		spec.Type = collections.ColumnSplitInt64
		if name == opts.TimestampColumn && opts.TimestampBucketDiv > 0 {
			spec.BucketDiv = opts.TimestampBucketDiv
		}
		return spec
	case *format.DateType, *format.TimeType:
		spec.Type = collections.ColumnSplitInt64
		return spec
	case *format.IntType:
		if !v.IsSigned && v.BitWidth == 8 {
			spec.Type = collections.ColumnSplitUint8
			return spec
		}
		spec.Type = collections.ColumnSplitInt64
		if name == opts.TimestampColumn && opts.TimestampBucketDiv > 0 {
			spec.BucketDiv = opts.TimestampBucketDiv
		}
		return spec
	case *format.StringType, *format.EnumType:
		if name == opts.PartitionColumn {
			spec.Type = collections.ColumnSplitDictString
			spec.BuildRLE = true
			spec.BuildPartitionRanges = true
			if samePartKeyAsset {
				spec.PartitionKeyColumn = opts.TimestampColumn
			}
			return spec
		}
		spec.Type = collections.ColumnSplitString
		return spec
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
	return spec
}

// --- Parallel Parquet Columnar Ingest ---

type resolvedSortKey struct {
	colIdx  int
	colType collections.ColumnSplitType
	desc    bool
}

type parquetColumnBuf struct {
	i64Vals   []int64
	u8Vals    []uint8
	strVals   []string
	bytesVals [][]byte
	mapVals   []map[string]string
}

type parquetColumnarTable struct {
	rowCount int
	cols     []parquetColumnBuf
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
			cols[i].mapVals = make([]map[string]string, 0, capRows)
		}
	}
	return &parquetColumnarTable{cols: cols}
}

func compareTableValues(t *parquetColumnarTable, colIdx int, colType collections.ColumnSplitType, ri, rj int) int {
	c := &t.cols[colIdx]
	switch colType {
	case collections.ColumnSplitInt64:
		a, b := c.i64Vals[ri], c.i64Vals[rj]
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

type pqSplitRGTask struct {
	fileIdx int
	rgIdx   int
}

type pqSplitOpenFile struct {
	path      string
	f         *os.File
	pf        *parquet.File
	rowGroups []parquet.RowGroup
	plan      *pqSplitFilePlan
}

func readParquetFilesToColumnarTable(
	ctx context.Context,
	paths []string,
	schema []collections.ColumnSplitColumnSpec,
	concurrency int,
) (*parquetColumnarTable, error) {
	openFiles := make([]*pqSplitOpenFile, 0, len(paths))
	closeAll := func() {
		for _, of := range openFiles {
			if of != nil && of.f != nil {
				_ = of.f.Close()
			}
		}
	}
	defer closeAll()

	var tasks []pqSplitRGTask
	for fi, p := range paths {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		f, err := os.Open(p)
		if err != nil {
			return nil, fmt.Errorf("objstore: open parquet %q: %w", p, err)
		}
		st, err := f.Stat()
		if err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("objstore: stat parquet %q: %w", p, err)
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
			return nil, fmt.Errorf("objstore: open parquet %q: %w", p, err)
		}
		plan, err := buildPQSplitFilePlan(p, pf, schema)
		if err != nil {
			_ = f.Close()
			return nil, err
		}
		rgs := pf.RowGroups()
		of := &pqSplitOpenFile{
			path:      p,
			f:         f,
			pf:        pf,
			rowGroups: rgs,
			plan:      plan,
		}
		openFiles = append(openFiles, of)
		for rgi := range rgs {
			if rgs[rgi].NumRows() > 0 {
				tasks = append(tasks, pqSplitRGTask{fileIdx: fi, rgIdx: rgi})
			}
		}
	}

	if len(tasks) == 0 {
		return newParquetColumnarTable(schema, 0), nil
	}

	chunks := make([]*parquetColumnarTable, len(tasks))
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		nextIdx  atomic.Int64
		errOnce  sync.Once
		firstErr error
		wg       sync.WaitGroup
	)
	workers := min(concurrency, len(tasks))
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for {
				if runCtx.Err() != nil {
					return
				}
				idx := int(nextIdx.Add(1) - 1)
				if idx >= len(tasks) {
					return
				}
				tk := tasks[idx]
				of := openFiles[tk.fileIdx]
				tbl, err := readParquetRowGroupChunk(runCtx, of.path, of.rowGroups[tk.rgIdx], of.plan, schema)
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

	totalRows := 0
	for _, ch := range chunks {
		if ch != nil {
			totalRows += ch.rowCount
		}
	}
	merged := newParquetColumnarTable(schema, totalRows)
	merged.rowCount = totalRows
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
				merged.cols[ci].mapVals = append(merged.cols[ci].mapVals, ch.cols[ci].mapVals...)
			}
		}
	}
	return merged, nil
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
	sort.Slice(refs, func(i, j int) bool {
		return refs[i].firstLeaf < refs[j].firstLeaf
	})

	plan := &pqSplitFilePlan{
		nodes:           make([]*pqSplitNode, len(schema)),
		leafIndexToSlot: make([]int, totalLeaves),
	}
	for i := range plan.leafIndexToSlot {
		plan.leafIndexToSlot[i] = -1
	}

	for _, ref := range refs {
		node := compilePQSplitNode(ref.pqCol, plan)
		plan.nodes[ref.schemaIdx] = node
	}
	plan.isProjectedSubset = len(plan.projectedLeafIndices) < totalLeaves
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

func compilePQSplitNode(col *parquet.Column, plan *pqSplitFilePlan) *pqSplitNode {
	if col.Leaf() {
		slot := len(plan.projectedLeafIndices)
		leafIdx := col.Index()
		plan.projectedLeafIndices = append(plan.projectedLeafIndices, leafIdx)
		if leafIdx >= 0 && leafIdx < len(plan.leafIndexToSlot) {
			plan.leafIndexToSlot[leafIdx] = slot
		}
		n := &pqSplitNode{
			name:      col.Name(),
			kind:      pqSplitLeaf,
			defLevel:  col.MaxDefinitionLevel(),
			firstSlot: slot,
			lastSlot:  slot,
			slotIdx:   slot,
			physKind:  col.Type().Kind(),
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
		return n
	}

	var lt format.LogicalTypeValue
	if t := col.Type(); t != nil {
		if l := t.LogicalType(); l != nil {
			lt = l.Value
		}
	}
	if _, isMap := lt.(*format.MapType); isMap {
		if children := col.Columns(); len(children) == 1 && children[0].Repeated() {
			kv := children[0]
			kvChildren := kv.Columns()
			if len(kvChildren) >= 1 {
				keyNode := compilePQSplitNode(kvChildren[0], plan)
				var valNode *pqSplitNode
				if len(kvChildren) >= 2 {
					valNode = compilePQSplitNode(kvChildren[1], plan)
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
				}
			}
		}
	}

	// Generic nested group/list: register all descendant leaves so slot boundaries are tracked.
	firstSlot, lastSlot := -1, -1
	for _, ch := range col.Columns() {
		cn := compilePQSplitNode(ch, plan)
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
	}
}

func readParquetRowGroupChunk(
	ctx context.Context,
	path string,
	rg parquet.RowGroup,
	plan *pqSplitFilePlan,
	schema []collections.ColumnSplitColumnSpec,
) (*parquetColumnarTable, error) {
	rawNumRows := rg.NumRows()
	if rawNumRows < 0 || rawNumRows > int64(math.MaxInt) {
		return nil, fmt.Errorf("objstore: parquet %q row group has invalid row count %d", path, rawNumRows)
	}
	numRows := int(rawNumRows)
	numLeaves := len(plan.projectedLeafIndices)
	tbl := newParquetColumnarTable(schema, numRows)
	if numRows == 0 || numLeaves == 0 {
		return tbl, nil
	}

	var rows parquet.Rows
	if plan.isProjectedSubset {
		allChunks := rg.ColumnChunks()
		projChunks := make([]parquet.ColumnChunk, numLeaves)
		for i, origIdx := range plan.projectedLeafIndices {
			if origIdx < 0 || origIdx >= len(allChunks) {
				return nil, fmt.Errorf("objstore: parquet %q column index %d out of range (%d)", path, origIdx, len(allChunks))
			}
			projChunks[i] = allChunks[origIdx]
		}
		rows = parquet.NewRowGroupRowReader(&pqSplitProjectedRG{
			base:    rg,
			columns: projChunks,
		})
	} else {
		rows = rg.Rows()
	}
	defer func() { _ = rows.Close() }()

	rowBuf := make([]parquet.Row, parquetSplitReadBatchRows)
	slots := make([][]parquet.Value, numLeaves)
	pos := make([]int, numLeaves)
	leafToSlot := plan.leafIndexToSlot

	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n, readErr := rows.ReadRows(rowBuf)
		for rIdx := 0; rIdx < n; rIdx++ {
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

			for ci, spec := range schema {
				node := plan.nodes[ci]
				if err := appendPQNodeToColumn(node, spec, slots, pos, &tbl.cols[ci]); err != nil {
					return nil, fmt.Errorf("objstore: parquet %q column %q: %w", path, spec.Name, err)
				}
			}
			tbl.rowCount++
		}

		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				if tbl.rowCount != numRows {
					return nil, fmt.Errorf("objstore: parquet %q row group truncated: read %d rows, expected %d", path, tbl.rowCount, numRows)
				}
				return tbl, nil
			}
			return nil, fmt.Errorf("objstore: read parquet %q: %w", path, readErr)
		}
	}
}

func appendPQNodeToColumn(
	n *pqSplitNode,
	spec collections.ColumnSplitColumnSpec,
	slots [][]parquet.Value,
	pos []int,
	dst *parquetColumnBuf,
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
	case collections.ColumnSplitDictString, collections.ColumnSplitString:
		v, err := decodePQString(n, slots, pos)
		if err != nil {
			return err
		}
		dst.strVals = append(dst.strVals, v)
	case collections.ColumnSplitBytes:
		v, err := decodePQBytes(n, slots, pos)
		if err != nil {
			return err
		}
		dst.bytesVals = append(dst.bytesVals, v)
	case collections.ColumnSplitStringMap:
		v, err := decodePQStringMap(n, slots, pos)
		if err != nil {
			return err
		}
		dst.mapVals = append(dst.mapVals, v)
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

func decodePQInt64(n *pqSplitNode, slots [][]parquet.Value, pos []int) (int64, error) {
	if n.kind != pqSplitLeaf {
		return 0, fmt.Errorf("cannot decode non-leaf parquet node into int64")
	}
	v, ok := consumePQLeaf(n, slots, pos)
	if !ok {
		return 0, nil
	}
	switch n.physKind {
	case parquet.Int64:
		iv := v.Int64()
		switch n.tsUnit {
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

func decodePQUint8(n *pqSplitNode, slots [][]parquet.Value, pos []int) (uint8, error) {
	if n.kind != pqSplitLeaf {
		return 0, fmt.Errorf("cannot decode non-leaf parquet node into uint8")
	}
	v, ok := consumePQLeaf(n, slots, pos)
	if !ok {
		return 0, nil
	}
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
		iv := v.Int64()
		if iv < 0 || iv > 255 {
			return 0, fmt.Errorf("value %d out of uint8 range [0, 255]", iv)
		}
		return uint8(iv), nil
	default:
		return 0, fmt.Errorf("cannot convert parquet %v to uint8", n.physKind)
	}
}

func parquetLeafValueToString(n *pqSplitNode, v parquet.Value) string {
	switch n.physKind {
	case parquet.ByteArray, parquet.FixedLenByteArray:
		return string(v.ByteArray())
	case parquet.Int64:
		if n.isUnsignedInt {
			return strconv.FormatUint(v.Uint64(), 10)
		}
		return strconv.FormatInt(v.Int64(), 10)
	case parquet.Int32:
		if n.isUnsignedInt {
			return strconv.FormatUint(uint64(uint32(v.Int32())), 10)
		}
		return strconv.FormatInt(int64(v.Int32()), 10)
	case parquet.Float:
		return strconv.FormatFloat(float64(v.Float()), 'g', -1, 32)
	case parquet.Double:
		return strconv.FormatFloat(v.Double(), 'g', -1, 64)
	case parquet.Boolean:
		if v.Boolean() {
			return "true"
		}
		return "false"
	default:
		return v.String()
	}
}

func decodePQString(n *pqSplitNode, slots [][]parquet.Value, pos []int) (string, error) {
	if n.kind == pqSplitLeaf {
		v, ok := consumePQLeaf(n, slots, pos)
		if !ok {
			return "", nil
		}
		return parquetLeafValueToString(n, v), nil
	}
	if n.kind == pqSplitMap {
		m, err := decodePQStringMap(n, slots, pos)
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
		return string(raw), nil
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
			return string(raw), nil
		}
	}
	return "", nil
}

func decodePQBytes(n *pqSplitNode, slots [][]parquet.Value, pos []int) ([]byte, error) {
	if n.kind != pqSplitLeaf {
		s, err := decodePQString(n, slots, pos)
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
		return slices.Clone(v.ByteArray()), nil
	default:
		return []byte(parquetLeafValueToString(n, v)), nil
	}
}

func decodePQStringMap(n *pqSplitNode, slots [][]parquet.Value, pos []int) (map[string]string, error) {
	if n.kind != pqSplitMap || n.mapKey == nil {
		return nil, fmt.Errorf("cannot decode non-map parquet column into string_map")
	}
	keySlotIdx := n.mapKey.slotIdx
	kSlice := slots[keySlotIdx]
	if pos[keySlotIdx] >= len(kSlice) {
		return nil, nil
	}
	firstV := kSlice[pos[keySlotIdx]]
	if firstV.DefinitionLevel() < n.entryRepDefLevel {
		// Map is NULL or empty: advance placeholder slots in subtree.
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
			keyStr = parquetLeafValueToString(n.mapKey, kv)
		}
		valStr := ""
		if n.mapVal != nil {
			vSlotIdx := n.mapVal.slotIdx
			vp := pos[vSlotIdx]
			if vp < len(slots[vSlotIdx]) {
				vv := slots[vSlotIdx][vp]
				pos[vSlotIdx] = vp + 1
				if !vv.IsNull() && vv.DefinitionLevel() >= n.mapVal.defLevel {
					valStr = parquetLeafValueToString(n.mapVal, vv)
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
