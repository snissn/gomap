package collections

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/buger/jsonparser"
	"github.com/snissn/compress/gzip"
)

// IngestFilesFormat identifies the input record format for Collection.IngestFiles.
type IngestFilesFormat string

const (
	IngestFilesFormatAuto    IngestFilesFormat = ""
	IngestFilesFormatJSON    IngestFilesFormat = "json"
	IngestFilesFormatNDJSON  IngestFilesFormat = "ndjson"
	IngestFilesFormatJSONL   IngestFilesFormat = "jsonl"
	IngestFilesFormatTSV     IngestFilesFormat = "tsv"
	IngestFilesFormatParquet IngestFilesFormat = "parquet"
)

// IngestFilesOnError controls behavior when malformed records are encountered.
type IngestFilesOnError string

const (
	IngestFilesOnErrorStop   IngestFilesOnError = "stop"
	IngestFilesOnErrorIgnore IngestFilesOnError = "ignore"
)

const (
	defaultIngestFilesBatchSize        = 256_000
	defaultIngestFilesTargetBatchBytes = 96 << 20 // 96 MiB
	defaultIngestFilesMaxLineBytes     = 16 << 20 // 16 MiB
	defaultIngestFilesReadBufBytes     = 256 << 10
	defaultIngestFilesPreparedMaxOwned = 512 << 20 // 512 MiB
)

var (
	ingestFilesIDNeedle            = []byte(`"_id"`)
	ingestFilesUnicodeEscapeNeedle = []byte(`\u`)
)

// IngestFilesOptions configures Collection.IngestFiles.
type IngestFilesOptions struct {
	// Format overrides per-file extension detection ("", "json", "ndjson", "jsonl", "tsv", "parquet").
	Format IngestFilesFormat
	// OnError controls malformed record handling ("stop" [default] or "ignore").
	OnError IngestFilesOnError
	// Workers sets parallel file reader/decompressor/parser/preparer concurrency.
	// Defaults to runtime.GOMAXPROCS(0) (at least 1).
	Workers int
	// BatchSize sets target row count per commit batch (default 256_000).
	BatchSize int
	// TargetBatchBytes sets soft byte threshold per commit batch (default 96 MiB).
	TargetBatchBytes int64
	// MaxLineBytes bounds the maximum line length in bytes (default 16 MiB).
	MaxLineBytes int
	// TSVColumns optionally supplies explicit column names for TSV files.
	// If empty for a RowSchema collection, the RowSchema column order is used.
	// If empty for a document collection, the first non-empty line of each TSV
	// file is treated as a header row of column names.
	TSVColumns []string
	// TSVHasHeader treats the first non-empty line of each TSV file as a header
	// row (skipped when TSVColumns is provided, or used as column names when empty).
	TSVHasHeader bool
	// ParquetColumns optionally supplies a projection list of top-level column
	// names for Parquet files. When empty, all columns are read; when set, only
	// the named top-level columns are projected from Parquet row groups.
	ParquetColumns []string
	// DisablePreparedInsert forces fallback to InsertBatch instead of PrepareInsertBatchOwned.
	DisablePreparedInsert bool
	// PreparedMaxOwnedBytes overrides the per-batch memory budget passed to
	// PrepareInsertBatchOwned (default max(512 MiB, 4*TargetBatchBytes)).
	PreparedMaxOwnedBytes int64
	// LiteralPaths treats every entry in patterns as a literal file path without
	// filepath.Glob expansion (use when callers have already expanded globs and
	// filenames may contain glob metacharacters such as '[' or ']').
	LiteralPaths bool
}

// IngestFilesResult summarizes a completed Collection.IngestFiles call.
type IngestFilesResult struct {
	FilesProcessed int
	RowsInserted   int64
	RowsSkipped    int64
	BytesRead      int64
	WallDuration   time.Duration
}

// ExpandIngestFilePatterns expands literal paths and filepath.Glob patterns
// into a deduplicated, deterministically sorted slice of regular file paths.
func ExpandIngestFilePatterns(patterns []string) ([]string, error) {
	if len(patterns) == 0 {
		return nil, errors.New("collections: ingest files requires at least one path or glob pattern")
	}
	seen := make(map[string]struct{}, len(patterns))
	files := make([]string, 0, len(patterns))
	for _, raw := range patterns {
		pat := strings.TrimSpace(raw)
		if pat == "" {
			return nil, errors.New("collections: ingest files pattern cannot be empty")
		}
		if hasIngestGlobMeta(pat) {
			matches, err := filepath.Glob(pat)
			if err != nil {
				return nil, fmt.Errorf("collections: invalid glob pattern %q: %w", pat, err)
			}
			matchedRegular := 0
			for _, m := range matches {
				fi, statErr := os.Stat(m)
				if statErr != nil {
					return nil, fmt.Errorf("collections: stat %q: %w", m, statErr)
				}
				if fi.IsDir() {
					continue
				}
				if !fi.Mode().IsRegular() {
					return nil, fmt.Errorf("collections: ingest path %q is not a regular file", m)
				}
				matchedRegular++
				cleaned := filepath.Clean(m)
				if _, dup := seen[cleaned]; !dup {
					seen[cleaned] = struct{}{}
					files = append(files, cleaned)
				}
			}
			if matchedRegular == 0 {
				return nil, fmt.Errorf("collections: ingest files pattern %q matched no files", pat)
			}
			continue
		}
		fi, err := os.Stat(pat)
		if err != nil {
			return nil, fmt.Errorf("collections: stat %q: %w", pat, err)
		}
		if fi.IsDir() {
			return nil, fmt.Errorf("collections: ingest path %q is a directory", pat)
		}
		if !fi.Mode().IsRegular() {
			return nil, fmt.Errorf("collections: ingest path %q is not a regular file", pat)
		}
		cleaned := filepath.Clean(pat)
		if _, dup := seen[cleaned]; !dup {
			seen[cleaned] = struct{}{}
			files = append(files, cleaned)
		}
	}
	sort.Strings(files)
	return files, nil
}

func expandLiteralIngestFilePaths(paths []string) ([]string, error) {
	if len(paths) == 0 {
		return nil, errors.New("collections: ingest files requires at least one path")
	}
	seen := make(map[string]struct{}, len(paths))
	files := make([]string, 0, len(paths))
	for _, p := range paths {
		if p == "" {
			return nil, errors.New("collections: ingest files path cannot be empty")
		}
		fi, err := os.Stat(p)
		if err != nil {
			return nil, fmt.Errorf("collections: stat %q: %w", p, err)
		}
		if fi.IsDir() {
			return nil, fmt.Errorf("collections: ingest path %q is a directory", p)
		}
		if !fi.Mode().IsRegular() {
			return nil, fmt.Errorf("collections: ingest path %q is not a regular file", p)
		}
		cleaned := filepath.Clean(p)
		if _, dup := seen[cleaned]; !dup {
			seen[cleaned] = struct{}{}
			files = append(files, cleaned)
		}
	}
	sort.Strings(files)
	return files, nil
}

func hasIngestGlobMeta(path string) bool {
	return strings.ContainsAny(path, "*?[")
}

func normalizeIngestFilesOptions(opts IngestFilesOptions) (IngestFilesOptions, error) {
	opts.Format = IngestFilesFormat(strings.ToLower(strings.TrimSpace(string(opts.Format))))
	switch opts.Format {
	case IngestFilesFormatAuto, IngestFilesFormatJSON, IngestFilesFormatNDJSON, IngestFilesFormatJSONL, IngestFilesFormatTSV, IngestFilesFormatParquet:
	default:
		return opts, fmt.Errorf("collections: unsupported ingest format %q", opts.Format)
	}
	opts.OnError = IngestFilesOnError(strings.ToLower(strings.TrimSpace(string(opts.OnError))))
	switch opts.OnError {
	case "":
		opts.OnError = IngestFilesOnErrorStop
	case IngestFilesOnErrorStop, IngestFilesOnErrorIgnore:
	default:
		return opts, fmt.Errorf("collections: unsupported ingest on_error mode %q", opts.OnError)
	}
	if opts.Workers <= 0 {
		opts.Workers = runtime.GOMAXPROCS(0)
	}
	if opts.Workers < 1 {
		opts.Workers = 1
	}
	if opts.BatchSize <= 0 {
		opts.BatchSize = defaultIngestFilesBatchSize
	}
	if opts.TargetBatchBytes <= 0 {
		opts.TargetBatchBytes = defaultIngestFilesTargetBatchBytes
	}
	if opts.MaxLineBytes <= 0 {
		opts.MaxLineBytes = defaultIngestFilesMaxLineBytes
	}
	if opts.PreparedMaxOwnedBytes <= 0 {
		budget := int64(defaultIngestFilesPreparedMaxOwned)
		if opts.TargetBatchBytes > 0 && opts.TargetBatchBytes <= math.MaxInt64/4 {
			if scaled := opts.TargetBatchBytes * 4; scaled > budget {
				budget = scaled
			}
		}
		opts.PreparedMaxOwnedBytes = budget
	}
	return opts, nil
}

func detectIngestFileFormat(path string, override IngestFilesFormat) (format IngestFilesFormat, isGzip bool) {
	if override == IngestFilesFormatParquet {
		return IngestFilesFormatParquet, false
	}
	lower := strings.ToLower(path)
	if override == IngestFilesFormatAuto && strings.HasSuffix(lower, ".parquet") {
		return IngestFilesFormatParquet, false
	}
	if strings.HasSuffix(lower, ".gz") {
		isGzip = true
		lower = strings.TrimSuffix(lower, ".gz")
	}
	if override != IngestFilesFormatAuto {
		return override, isGzip
	}
	switch {
	case strings.HasSuffix(lower, ".tsv"):
		return IngestFilesFormatTSV, isGzip
	case strings.HasSuffix(lower, ".json"), strings.HasSuffix(lower, ".ndjson"), strings.HasSuffix(lower, ".jsonl"):
		return IngestFilesFormatNDJSON, isGzip
	default:
		return IngestFilesFormatNDJSON, isGzip
	}
}

type ingestBatchKind uint8

const (
	ingestBatchRawDoc ingestBatchKind = iota
	ingestBatchPrepared
	ingestBatchPrebuiltColumn
	ingestBatchTemplateV1
	ingestBatchRowSchema
	ingestBatchPrebuiltRowSchema
)

const ingestRowSchemaBootstrapRows = 64

// Test-only observability counters and hooks for RowSchema worker TD1D
// pre-encoding activation, cold bootstrap, and concurrent metadata fallback.
var (
	ingestRowSchemaTestPrebuiltBatches  atomic.Int64
	ingestRowSchemaTestPrebuiltRows     atomic.Int64
	ingestRowSchemaTestFallbackCommits  atomic.Int64
	ingestRowSchemaTestBeforeCommitHook atomic.Pointer[func()]
)

type ingestCommitBatch struct {
	kind                 ingestBatchKind
	ids                  [][]byte
	docs                 [][]byte
	rows                 [][]RowValue
	prepared             *PreparedInsertBatch
	prebuilt             *ingestPrebuiltColumnBatch
	prebuiltRow          *ingestPrebuiltRowSchemaBatch
	bootstrapRowTemplate bool
	templateEnc          *TemplateV1Encoder
	bytes                int64
}

type ingestCountingReader struct {
	r io.Reader
	n int64
}

func (cr *ingestCountingReader) Read(p []byte) (int, error) {
	n, err := cr.r.Read(p)
	cr.n += int64(n)
	return n, err
}

// beginBackgroundIndexVacuumDeferral defers automatic background index.db
// auto-vacuum on the collection's underlying backend DB (legacy or native) and
// returns an idempotent release function. Explicit/forced VacuumIndexOnline is
// unaffected.
func (c *Collection) beginBackgroundIndexVacuumDeferral() func() {
	if c == nil {
		return func() {}
	}
	if c.db != nil {
		return c.db.BeginBulkIngest()
	}
	if c.nativeJSON != nil && c.nativeJSON.db != nil {
		return c.nativeJSON.db.BeginBulkIngest()
	}
	return func() {}
}

// IngestFiles reads, decompresses, parses, and ingests one or more files or
// glob patterns in parallel into the collection.
//
// Files are expanded via filepath.Glob and sorted deterministically. Workers
// accumulate full-sized batches across small file boundaries without premature
// per-file flushes, prepare batches concurrently via PrepareInsertBatchOwned
// when eligible (falling back cleanly to InsertBatchContext), and commit rows
// while honoring ctx cancellation and OnError ("stop" or "ignore").
func (c *Collection) IngestFiles(ctx context.Context, patterns []string, opts IngestFilesOptions) (IngestFilesResult, error) {
	start := time.Now()
	if c == nil {
		return IngestFilesResult{}, errCollectionNil
	}
	defer c.beginBackgroundIndexVacuumDeferral()()
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return IngestFilesResult{}, err
	}
	normOpts, err := normalizeIngestFilesOptions(opts)
	if err != nil {
		return IngestFilesResult{}, err
	}
	var files []string
	if normOpts.LiteralPaths {
		files, err = expandLiteralIngestFilePaths(patterns)
	} else {
		files, err = ExpandIngestFilePatterns(patterns)
	}
	if err != nil {
		return IngestFilesResult{}, err
	}

	meta := c.Meta()
	schema := meta.Options.RowSchema
	docFormat := c.StorageLayoutSummary().DocumentFormat
	if schema == nil && docFormat == DocumentFormatBSON {
		return IngestFilesResult{}, errors.New("collections: IngestFiles is not supported for BSON collections")
	}

	var rowMapping *ingestRowSchemaMapping
	if schema != nil {
		rowMapping, err = buildIngestRowSchemaMapping(schema, normOpts.TSVColumns)
		if err != nil {
			return IngestFilesResult{}, err
		}
	}

	var colTypes map[string]ColumnStoreValueType
	if schema == nil && meta.Options.ColumnStore != nil && len(meta.Options.ColumnStore.Columns) > 0 {
		colTypes = make(map[string]ColumnStoreValueType, len(meta.Options.ColumnStore.Columns))
		for _, col := range meta.Options.ColumnStore.Columns {
			srcPath := col.Path
			if srcPath == "" {
				srcPath = col.Name
			}
			if srcPath != "" {
				colTypes[srcPath] = col.ValueType
			}
		}
	}

	var runPrefix [8]byte
	if _, err := rand.Read(runPrefix[:]); err != nil {
		return IngestFilesResult{}, fmt.Errorf("collections: generate ingest id prefix: %w", err)
	}

	hasParquet := false
	for _, f := range files {
		if fmtKind, _ := detectIngestFileFormat(f, normOpts.Format); fmtKind == IngestFilesFormatParquet {
			hasParquet = true
			break
		}
	}
	if hasParquet && schema != nil && len(normOpts.ParquetColumns) > 0 {
		if err := validateParquetRowSchemaColumns(schema, normOpts.ParquetColumns); err != nil {
			return IngestFilesResult{}, err
		}
	}

	workerCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		firstErrOnce sync.Once
		firstErr     error
	)
	recordErr := func(err error) {
		if err == nil {
			return
		}
		firstErrOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	var (
		filesProcessed     atomic.Int64
		rowsSkipped        atomic.Int64
		bytesRead          atomic.Int64
		rowsInserted       atomic.Int64
		preparedIneligible atomic.Bool
	)

	var (
		taskCh            chan ingestTask
		workerCount       int
		feederWG          sync.WaitGroup
		parquetRegistry   *ingestParquetOpenRegistry
		activeBeforeClose = -1
	)
	if hasParquet {
		parquetRegistry = newIngestParquetOpenRegistry()
	}
	closeAllOpenedParquet := func() {
		if parquetRegistry != nil {
			parquetRegistry.closeAll()
		}
	}
	defer func() {
		if parquetRegistry != nil && activeBeforeClose < 0 {
			activeBeforeClose, _ = parquetRegistry.stats()
		}
		closeAllOpenedParquet()
		if parquetRegistry != nil && ingestParquetTestRegistryHook != nil {
			activeAfter, peak := parquetRegistry.stats()
			ingestParquetTestRegistryHook(activeBeforeClose, activeAfter, peak)
		}
	}()

	if !hasParquet {
		workerCount = normOpts.Workers
		if workerCount > len(files) {
			workerCount = len(files)
		}
		if workerCount < 1 {
			workerCount = 1
		}
		taskCh = make(chan ingestTask, len(files))
		for _, f := range files {
			taskCh <- ingestTask{path: f}
		}
		close(taskCh)
	} else if len(files) <= ingestParquetMaxOpenFiles {
		tasks := make([]ingestTask, 0, len(files))
		for _, f := range files {
			if err := workerCtx.Err(); err != nil {
				return IngestFilesResult{
					FilesProcessed: int(filesProcessed.Load()),
					RowsInserted:   rowsInserted.Load(),
					RowsSkipped:    rowsSkipped.Load(),
					BytesRead:      bytesRead.Load(),
					WallDuration:   time.Since(start),
				}, err
			}
			if fmtKind, _ := detectIngestFileFormat(f, normOpts.Format); fmtKind != IngestFilesFormatParquet {
				tasks = append(tasks, ingestTask{path: f})
				continue
			}
			fs, openErr := openIngestParquetFile(f, meta, schema, rowMapping, normOpts, nil)
			if openErr != nil {
				if normOpts.OnError == IngestFilesOnErrorIgnore {
					rowsSkipped.Add(1)
					continue
				}
				return IngestFilesResult{
					FilesProcessed: int(filesProcessed.Load()),
					RowsInserted:   rowsInserted.Load(),
					RowsSkipped:    rowsSkipped.Load(),
					BytesRead:      bytesRead.Load(),
					WallDuration:   time.Since(start),
				}, openErr
			}
			if fs == nil {
				// File skipped under OnError=ignore due to missing required columns.
				continue
			}
			if fs.skipFile {
				if fs.skippedRows > 0 {
					rowsSkipped.Add(fs.skippedRows)
				}
				fs.closeFile()
				continue
			}
			numRG := len(fs.rowGroups)
			if numRG == 0 {
				fs.closeFile()
				filesProcessed.Add(1)
				bytesRead.Add(fs.fileSize)
				continue
			}
			fs.registry = parquetRegistry
			parquetRegistry.add(fs)
			for rgIdx := 0; rgIdx < numRG; rgIdx++ {
				tasks = append(tasks, ingestTask{
					parquetFile: fs,
					rowGroupIdx: rgIdx,
				})
			}
		}
		workerCount = normOpts.Workers
		if workerCount > len(tasks) {
			workerCount = len(tasks)
		}
		if workerCount < 1 {
			workerCount = 1
		}
		taskCh = make(chan ingestTask, len(tasks))
		for _, t := range tasks {
			taskCh <- t
		}
		close(taskCh)
	} else {
		workerCount = normOpts.Workers
		if workerCount < 1 {
			workerCount = 1
		}
		taskCh = make(chan ingestTask, workerCount*2)
		openSem := make(chan struct{}, ingestParquetMaxOpenFiles)
		feederWG.Add(1)
		go func() {
			defer feederWG.Done()
			defer close(taskCh)
			for _, f := range files {
				if workerCtx.Err() != nil {
					return
				}
				if fmtKind, _ := detectIngestFileFormat(f, normOpts.Format); fmtKind != IngestFilesFormatParquet {
					select {
					case taskCh <- ingestTask{path: f}:
					case <-workerCtx.Done():
						return
					}
					continue
				}
				select {
				case openSem <- struct{}{}:
				case <-workerCtx.Done():
					return
				}
				fs, openErr := openIngestParquetFile(f, meta, schema, rowMapping, normOpts, openSem)
				if openErr != nil {
					<-openSem
					if normOpts.OnError == IngestFilesOnErrorIgnore {
						rowsSkipped.Add(1)
						continue
					}
					recordErr(openErr)
					return
				}
				if fs == nil {
					<-openSem
					continue
				}
				if fs.skipFile {
					if fs.skippedRows > 0 {
						rowsSkipped.Add(fs.skippedRows)
					}
					fs.closeFile()
					continue
				}
				numRG := len(fs.rowGroups)
				if numRG == 0 {
					fs.closeFile()
					filesProcessed.Add(1)
					bytesRead.Add(fs.fileSize)
					continue
				}
				fs.registry = parquetRegistry
				parquetRegistry.add(fs)
				for rgIdx := 0; rgIdx < numRG; rgIdx++ {
					select {
					case taskCh <- ingestTask{parquetFile: fs, rowGroupIdx: rgIdx}:
					case <-workerCtx.Done():
						return
					}
				}
			}
		}()
	}

	canPrebuildColumn := schema == nil &&
		docFormat == DocumentFormatJSON &&
		!normOpts.DisablePreparedInsert &&
		!c.RLSEnabled() &&
		c.canPrebuildIngestColumnBatch(meta)

	var (
		rowCompiled           *compiledRowSchema
		canPrebuildRowSchema  bool
		rowPrebuildIneligible atomic.Bool
		rowBootstrapClaimed   atomic.Bool
		rowTemplateReady      chan struct{}
		rowBootstrapDoneOnce  sync.Once
	)
	signalRowBootstrapDone := func() {}
	if schema != nil {
		if compiled, compErr := c.compiledRowSchema(); compErr == nil {
			rowCompiled = compiled
			canPrebuildRowSchema = !normOpts.DisablePreparedInsert && c.canPrebuildRowSchemaBatch(meta, compiled)
			if canPrebuildRowSchema {
				// Warm cached rowTemplateID from existing persisted/buffered
				// templates on reopened collections before launching workers.
				c.warmRowTemplateIDFromStore(compiled)
				rowTemplateReady = make(chan struct{})
				signalRowBootstrapDone = func() {
					rowBootstrapDoneOnce.Do(func() {
						close(rowTemplateReady)
					})
				}
			}
		}
	}

	commitChCap := workerCount * 2
	if canPrebuildColumn {
		// Prebuilt column batches carry retained + typed buffers; keep enough
		// depth to keep the committer saturated without unbounded memory growth.
		if commitChCap > 4 {
			commitChCap = 4
		}
		if commitChCap < 2 {
			commitChCap = 2
		}
	}
	commitCh := make(chan ingestCommitBatch, commitChCap)
	sealCh := make(chan PreparedInsertSealReceipt, workerCount*2)

	canTryPrepared := !canPrebuildColumn &&
		schema == nil &&
		docFormat == DocumentFormatJSON &&
		!normOpts.DisablePreparedInsert &&
		!c.RLSEnabled() &&
		normOpts.BatchSize <= preparedInsertMaxRows

	prebuildInnerWorkers := runtime.GOMAXPROCS(0) / workerCount
	if prebuildInnerWorkers < 1 {
		prebuildInnerWorkers = 1
	}

	// Start async seal-waiter goroutine so CommitWithSealReceipt() can overlap
	// subsequent prepared commits with physical sealing while still guaranteeing
	// every accepted commit finishes physical sealing before IngestFiles returns,
	// even if a later worker error cancels workerCtx.
	sealCtx := context.WithoutCancel(ctx)
	var sealWG sync.WaitGroup
	sealWG.Add(1)
	go func() {
		defer sealWG.Done()
		for receipt := range sealCh {
			if err := receipt.Wait(sealCtx); err != nil {
				recordErr(err)
			}
		}
	}()

	var (
		releaseCh chan *ingestPrebuiltColumnBatch
		releaseWG sync.WaitGroup
		releaseFn func(*ingestPrebuiltColumnBatch)
	)
	if canPrebuildColumn {
		releaseCh = make(chan *ingestPrebuiltColumnBatch, 8)
		releaseWG.Add(1)
		go func() {
			defer releaseWG.Done()
			for pb := range releaseCh {
				pb.release()
			}
		}()
		releaseFn = func(pb *ingestPrebuiltColumnBatch) {
			releaseCh <- pb
		}
	}

	// Start single committer goroutine.
	var commitWG sync.WaitGroup
	commitWG.Add(1)
	go func() {
		defer commitWG.Done()
		defer signalRowBootstrapDone()
		var (
			pendingRawIDs        [][]byte
			pendingRawDocs       [][]byte
			pendingRawBytes      int64
			pendingRowIDs        [][]byte
			pendingRows          [][]RowValue
			pendingRowBytes      int64
			pendingPrebuilt      []*ingestPrebuiltRowSchemaBatch
			pendingPrebuiltRows  int
			pendingPrebuiltBytes int64
		)

		flushPendingRaw := func() error {
			if len(pendingRawDocs) == 0 {
				return nil
			}
			if err := workerCtx.Err(); err != nil {
				return err
			}
			if _, err := c.InsertBatchContext(workerCtx, pendingRawIDs, pendingRawDocs); err != nil {
				return err
			}
			rowsInserted.Add(int64(len(pendingRawDocs)))
			pendingRawIDs = nil
			pendingRawDocs = nil
			pendingRawBytes = 0
			return nil
		}

		flushPendingRows := func() error {
			if len(pendingRows) == 0 {
				return nil
			}
			if err := workerCtx.Err(); err != nil {
				return err
			}
			if _, err := c.InsertRowBatchContext(workerCtx, pendingRowIDs, pendingRows); err != nil {
				return err
			}
			rowsInserted.Add(int64(len(pendingRows)))
			pendingRowIDs = nil
			pendingRows = nil
			pendingRowBytes = 0
			return nil
		}

		flushPendingPrebuilt := func() error {
			if len(pendingPrebuilt) == 0 {
				return nil
			}
			if err := workerCtx.Err(); err != nil {
				return err
			}
			merged, err := mergePrebuiltRowSchemaBatches(pendingPrebuilt)
			pendingPrebuilt = nil
			pendingPrebuiltRows = 0
			pendingPrebuiltBytes = 0
			if err != nil {
				return err
			}
			if merged == nil || len(merged.ids) == 0 {
				return nil
			}
			_, fellBack, err := c.commitPrebuiltRowSchemaBatch(workerCtx, merged)
			if fellBack {
				rowPrebuildIneligible.Store(true)
			}
			if err != nil {
				return err
			}
			rowsInserted.Add(int64(len(merged.ids)))
			return nil
		}

		for batch := range commitCh {
			if workerCtx.Err() != nil {
				if batch.prepared != nil {
					batch.prepared.Abandon()
				}
				if batch.prebuilt != nil {
					batch.prebuilt.release()
				}
				continue
			}

			switch batch.kind {
			case ingestBatchPrebuiltColumn:
				if err := flushPendingRaw(); err != nil {
					batch.prebuilt.release()
					recordErr(err)
					continue
				}
				nInserted, receipt, err := c.commitIngestPrebuiltColumnBatch(workerCtx, batch.prebuilt, releaseFn)
				if err != nil {
					recordErr(err)
					continue
				}
				rowsInserted.Add(nInserted)
				if !receipt.sealed {
					sealCh <- receipt
				}

			case ingestBatchPrepared:
				if err := flushPendingRaw(); err != nil {
					batch.prepared.Abandon()
					recordErr(err)
					continue
				}
				resIDs, receipt, err := batch.prepared.CommitWithSealReceipt()
				if err != nil {
					batch.prepared.Abandon()
					recordErr(err)
					continue
				}
				rowsInserted.Add(int64(len(resIDs)))
				sealCh <- receipt

			case ingestBatchTemplateV1:
				if err := flushPendingRaw(); err != nil {
					recordErr(err)
					continue
				}
				if c.RLSEnabled() {
					if _, err := c.InsertBatchContext(workerCtx, batch.ids, batch.docs); err != nil {
						recordErr(err)
						continue
					}
				} else {
					if _, err := c.InsertBatchWithTemplateV1Encoder(batch.ids, batch.docs, batch.templateEnc); err != nil {
						recordErr(err)
						continue
					}
				}
				rowsInserted.Add(int64(len(batch.docs)))

			case ingestBatchRawDoc:
				// Coalesce small raw batches across workers to avoid tiny commits.
				if len(pendingRawDocs) == 0 && (len(batch.docs) >= normOpts.BatchSize || batch.bytes >= normOpts.TargetBatchBytes) {
					if _, err := c.InsertBatchContext(workerCtx, batch.ids, batch.docs); err != nil {
						recordErr(err)
						continue
					}
					rowsInserted.Add(int64(len(batch.docs)))
					continue
				}
				if len(pendingRawDocs) > 0 && (len(pendingRawDocs)+len(batch.docs) > normOpts.BatchSize || pendingRawBytes+batch.bytes > normOpts.TargetBatchBytes) {
					if err := flushPendingRaw(); err != nil {
						recordErr(err)
						continue
					}
				}
				pendingRawIDs = append(pendingRawIDs, batch.ids...)
				pendingRawDocs = append(pendingRawDocs, batch.docs...)
				pendingRawBytes += batch.bytes
				if len(pendingRawDocs) >= normOpts.BatchSize || pendingRawBytes >= normOpts.TargetBatchBytes {
					if err := flushPendingRaw(); err != nil {
						recordErr(err)
						continue
					}
				}

			case ingestBatchPrebuiltRowSchema:
				if err := flushPendingRows(); err != nil {
					recordErr(err)
					continue
				}
				pb := batch.prebuiltRow
				if pb == nil || len(pb.ids) == 0 {
					continue
				}
				if len(pendingPrebuilt) == 0 && (len(pb.ids) >= normOpts.BatchSize || batch.bytes >= normOpts.TargetBatchBytes) {
					_, fellBack, err := c.commitPrebuiltRowSchemaBatch(workerCtx, pb)
					if fellBack {
						rowPrebuildIneligible.Store(true)
					}
					if err != nil {
						recordErr(err)
						continue
					}
					rowsInserted.Add(int64(len(pb.ids)))
					continue
				}
				if len(pendingPrebuilt) > 0 &&
					(pendingPrebuilt[0].templateID != pb.templateID ||
						!sameCollectionMeta(pendingPrebuilt[0].meta, pb.meta) ||
						pendingPrebuiltRows+len(pb.ids) > normOpts.BatchSize ||
						pendingPrebuiltBytes+batch.bytes > normOpts.TargetBatchBytes) {
					if err := flushPendingPrebuilt(); err != nil {
						recordErr(err)
						continue
					}
				}
				pendingPrebuilt = append(pendingPrebuilt, pb)
				pendingPrebuiltRows += len(pb.ids)
				pendingPrebuiltBytes += batch.bytes
				if pendingPrebuiltRows >= normOpts.BatchSize || pendingPrebuiltBytes >= normOpts.TargetBatchBytes {
					if err := flushPendingPrebuilt(); err != nil {
						recordErr(err)
						continue
					}
				}

			case ingestBatchRowSchema:
				if err := flushPendingPrebuilt(); err != nil {
					if batch.bootstrapRowTemplate {
						signalRowBootstrapDone()
					}
					recordErr(err)
					continue
				}
				if batch.bootstrapRowTemplate {
					if err := flushPendingRows(); err != nil {
						signalRowBootstrapDone()
						recordErr(err)
						continue
					}
					_, err := c.InsertRowBatchContext(workerCtx, batch.ids, batch.rows)
					signalRowBootstrapDone()
					if err != nil {
						recordErr(err)
						continue
					}
					rowsInserted.Add(int64(len(batch.rows)))
					continue
				}
				if len(pendingRows) == 0 && (len(batch.rows) >= normOpts.BatchSize || batch.bytes >= normOpts.TargetBatchBytes) {
					if _, err := c.InsertRowBatchContext(workerCtx, batch.ids, batch.rows); err != nil {
						recordErr(err)
						continue
					}
					rowsInserted.Add(int64(len(batch.rows)))
					continue
				}
				if len(pendingRows) > 0 && (len(pendingRows)+len(batch.rows) > normOpts.BatchSize || pendingRowBytes+batch.bytes > normOpts.TargetBatchBytes) {
					if err := flushPendingRows(); err != nil {
						recordErr(err)
						continue
					}
				}
				pendingRowIDs = append(pendingRowIDs, batch.ids...)
				pendingRows = append(pendingRows, batch.rows...)
				pendingRowBytes += batch.bytes
				if len(pendingRows) >= normOpts.BatchSize || pendingRowBytes >= normOpts.TargetBatchBytes {
					if err := flushPendingRows(); err != nil {
						recordErr(err)
						continue
					}
				}
			}
		}

		if workerCtx.Err() == nil {
			if err := flushPendingRaw(); err != nil {
				recordErr(err)
			}
			if err := flushPendingPrebuilt(); err != nil {
				recordErr(err)
			}
			if err := flushPendingRows(); err != nil {
				recordErr(err)
			}
		}
	}()

	// Launch parallel worker pool.
	var workerWG sync.WaitGroup
	for w := 0; w < workerCount; w++ {
		workerWG.Add(1)
		go func(workerID uint32) {
			defer workerWG.Done()
			st := &ingestWorkerState{
				col:                    c,
				schema:                 schema,
				rowMapping:             rowMapping,
				rowCompiled:            rowCompiled,
				rowMetaSnapshot:        meta,
				canPrebuildRowSchema:   canPrebuildRowSchema,
				rowPrebuildIneligible:  &rowPrebuildIneligible,
				rowBootstrapClaimed:    &rowBootstrapClaimed,
				rowTemplateReady:       rowTemplateReady,
				signalRowBootstrapDone: signalRowBootstrapDone,
				tsvColTypes:            colTypes,
				docFormat:              docFormat,
				opts:                   normOpts,
				canPrebuildColumn:      canPrebuildColumn,
				prebuildInnerWorkers:   prebuildInnerWorkers,
				canTryPrepared:         canTryPrepared,
				preparedIneligible:     &preparedIneligible,
				runPrefix:              runPrefix,
				workerID:               workerID,
				commitCh:               commitCh,
				rowsSkipped:            &rowsSkipped,
			}
			defer st.cleanup()
			for task := range taskCh {
				if workerCtx.Err() != nil {
					return
				}
				if task.parquetFile != nil {
					rgErr := st.processParquetRowGroup(workerCtx, task.parquetFile, task.rowGroupIdx)
					if rgErr != nil {
						recordErr(rgErr)
						return
					}
					if task.parquetFile.remainingRowGroups.Add(-1) == 0 {
						task.parquetFile.closeFile()
						if !task.parquetFile.partialRead.Load() {
							filesProcessed.Add(1)
							bytesRead.Add(task.parquetFile.fileSize)
						}
					}
					continue
				}
				nRead, fileErr := st.processFile(workerCtx, task.path)
				bytesRead.Add(nRead)
				if fileErr != nil {
					recordErr(fileErr)
					return
				}
				filesProcessed.Add(1)
			}
			if workerCtx.Err() != nil {
				return
			}
			if err := st.flush(workerCtx); err != nil {
				recordErr(err)
			}
		}(uint32(w))
	}

	workerWG.Wait()
	feederWG.Wait()
	if parquetRegistry != nil {
		activeBeforeClose, _ = parquetRegistry.stats()
	}
	closeAllOpenedParquet()
	close(commitCh)
	commitWG.Wait()
	close(sealCh)
	sealWG.Wait()
	if releaseCh != nil {
		close(releaseCh)
		releaseWG.Wait()
	}

	res := IngestFilesResult{
		FilesProcessed: int(filesProcessed.Load()),
		RowsInserted:   rowsInserted.Load(),
		RowsSkipped:    rowsSkipped.Load(),
		BytesRead:      bytesRead.Load(),
		WallDuration:   time.Since(start),
	}
	if firstErr != nil {
		return res, firstErr
	}
	if err := ctx.Err(); err != nil {
		return res, err
	}
	return res, nil
}

type ingestWorkerState struct {
	col                    *Collection
	schema                 *RowSchema
	rowMapping             *ingestRowSchemaMapping
	rowCompiled            *compiledRowSchema
	rowMetaSnapshot        CollectionMeta
	canPrebuildRowSchema   bool
	rowPrebuildIneligible  *atomic.Bool
	rowBootstrapClaimed    *atomic.Bool
	rowTemplateReady       <-chan struct{}
	signalRowBootstrapDone func()
	tsvColTypes            map[string]ColumnStoreValueType
	docFormat              DocumentFormat
	opts                   IngestFilesOptions
	canPrebuildColumn      bool
	prebuildInnerWorkers   int
	canTryPrepared         bool
	preparedIneligible     *atomic.Bool
	runPrefix              [8]byte
	workerID               uint32
	seq                    uint64
	commitCh               chan<- ingestCommitBatch
	rowsSkipped            *atomic.Int64

	// Accumulated batch across file boundaries.
	ids                  [][]byte
	docs                 [][]byte
	rows                 [][]RowValue
	rowDirectEnc         rowSchemaDirectEncoder
	rowDirectBytes       int64
	batchBytes           int64
	batchTrustedJSON     bool
	batchHasDeclared     bool
	batchAllDeclared     bool
	batchOmittedDocs     bool
	batchDeclaredSchema  uint64
	batchDeclaredCfg     ColumnStoreConfig
	batchDeclaredRows    []columnDeclaredRow
	batchDeclaredSlabs   [][]columnDeclaredValue
	batchDeclaredSlabCur []columnDeclaredValue
	batchDeclaredSlabOff int
	declaredInterner     *columnDeclaredStringInterner
}

func (w *ingestWorkerState) cleanup() {
	if len(w.batchDeclaredSlabs) > 0 {
		releaseColumnDeclaredValueSlabs(w.batchDeclaredSlabs)
		w.batchDeclaredSlabs = nil
		w.batchDeclaredSlabCur = nil
		w.batchDeclaredSlabOff = 0
	}
	w.batchDeclaredRows = nil
	if w.declaredInterner != nil {
		w.declaredInterner.release()
		w.declaredInterner = nil
	}
}

func (w *ingestWorkerState) getDeclaredStringInterner() *columnDeclaredStringInterner {
	if w.declaredInterner == nil {
		w.declaredInterner = acquireColumnDeclaredStringInterner(nil)
	}
	return w.declaredInterner
}

func (w *ingestWorkerState) allocDeclaredValues(numCols int) []columnDeclaredValue {
	if numCols <= 0 {
		return nil
	}
	if len(w.batchDeclaredSlabCur)-w.batchDeclaredSlabOff < numCols {
		targetRows := w.opts.BatchSize
		if targetRows <= 0 || targetRows > 4096 {
			targetRows = 4096
		}
		slabElems := targetRows * numCols
		if slabElems > columnDeclaredValueSlabPoolMaxElements {
			maxRows := columnDeclaredValueSlabPoolMaxElements / numCols
			if maxRows < 1 {
				slabElems = numCols
			} else {
				slabElems = maxRows * numCols
			}
		}
		if slabElems < numCols {
			slabElems = numCols
		}
		slab := acquireColumnDeclaredValueSlab(slabElems)
		w.batchDeclaredSlabs = append(w.batchDeclaredSlabs, slab)
		w.batchDeclaredSlabCur = slab
		w.batchDeclaredSlabOff = 0
	}
	start := w.batchDeclaredSlabOff
	end := start + numCols
	w.batchDeclaredSlabOff = end
	return w.batchDeclaredSlabCur[start:end:end]
}

func (w *ingestWorkerState) discardLastDeclaredValues(numCols int) {
	if numCols <= 0 || w.batchDeclaredSlabOff < numCols {
		return
	}
	start := w.batchDeclaredSlabOff - numCols
	clear(w.batchDeclaredSlabCur[start:w.batchDeclaredSlabOff])
	w.batchDeclaredSlabOff = start
}

func (w *ingestWorkerState) ensureDocBatchMode(
	ctx context.Context,
	trustedJSON bool,
	hasDeclared bool,
	allDeclared bool,
	omittedDocs bool,
	declaredSchema uint64,
	declaredCfg ColumnStoreConfig,
) error {
	if len(w.ids) > 0 {
		if w.batchTrustedJSON != trustedJSON ||
			w.batchHasDeclared != hasDeclared ||
			w.batchAllDeclared != allDeclared ||
			w.batchOmittedDocs != omittedDocs ||
			(hasDeclared && w.batchDeclaredSchema != declaredSchema) {
			if err := w.flush(ctx); err != nil {
				return err
			}
		}
	}
	if len(w.ids) == 0 {
		w.batchTrustedJSON = trustedJSON
		w.batchHasDeclared = hasDeclared
		w.batchAllDeclared = allDeclared
		w.batchOmittedDocs = omittedDocs
		w.batchDeclaredSchema = declaredSchema
		w.batchDeclaredCfg = declaredCfg
	}
	return nil
}

func (w *ingestWorkerState) appendParquetDoc(
	ctx context.Context,
	id []byte,
	doc []byte,
	declaredRow columnDeclaredRow,
	hasDeclared bool,
	approxBytes int64,
) error {
	w.ids = append(w.ids, id)
	if !w.batchOmittedDocs {
		w.docs = append(w.docs, doc)
	}
	if hasDeclared {
		w.batchDeclaredRows = append(w.batchDeclaredRows, declaredRow)
	}
	w.batchBytes += approxBytes
	if len(w.ids) >= w.opts.BatchSize || w.batchBytes >= w.opts.TargetBatchBytes {
		return w.flush(ctx)
	}
	return nil
}

func (w *ingestWorkerState) nextGeneratedID() []byte {
	w.seq++
	var raw [20]byte
	copy(raw[0:8], w.runPrefix[:])
	binary.BigEndian.PutUint32(raw[8:12], w.workerID)
	binary.BigEndian.PutUint64(raw[12:20], w.seq)
	out := make([]byte, 40)
	hex.Encode(out, raw[:])
	return out
}

func (w *ingestWorkerState) appendDoc(ctx context.Context, id, doc []byte) error {
	if len(w.ids) > 0 && (w.batchTrustedJSON || w.batchHasDeclared || w.batchOmittedDocs) {
		if err := w.flush(ctx); err != nil {
			return err
		}
	}
	w.ids = append(w.ids, id)
	w.docs = append(w.docs, doc)
	w.batchBytes += int64(len(id) + len(doc))
	if len(w.docs) >= w.opts.BatchSize || w.batchBytes >= w.opts.TargetBatchBytes {
		return w.flush(ctx)
	}
	return nil
}

func (w *ingestWorkerState) canStreamPrebuiltRowSchema() bool {
	return w.canPrebuildRowSchema &&
		w.rowCompiled != nil &&
		w.rowPrebuildIneligible != nil && !w.rowPrebuildIneligible.Load() &&
		w.col.rowTemplateID.Load() != 0
}

func (w *ingestWorkerState) pendingRowCount() int {
	return len(w.rows) + w.rowDirectEnc.len()
}

func (w *ingestWorkerState) promoteBufferedRowsToDirectTD1D() error {
	if len(w.rows) == 0 {
		return nil
	}
	tid := w.col.rowTemplateID.Load()
	if tid == 0 {
		return nil
	}
	w.rowDirectEnc.init(w.rowMetaSnapshot, w.rowCompiled, tid, w.opts.BatchSize, w.opts.TargetBatchBytes)
	for i, row := range w.rows {
		if _, err := w.rowDirectEnc.appendRow(w.ids[i], row); err != nil {
			return err
		}
	}
	w.rowDirectBytes += w.batchBytes
	w.batchBytes = 0
	w.ids = nil
	w.rows = nil
	return nil
}

func (w *ingestWorkerState) flushDirectTD1D(ctx context.Context) error {
	if w.rowDirectEnc.len() == 0 {
		return nil
	}
	directBytes := w.rowDirectBytes
	w.rowDirectBytes = 0
	prebuilt, err := w.rowDirectEnc.finish()
	if err != nil {
		return err
	}
	if prebuilt == nil || len(prebuilt.ids) == 0 {
		return nil
	}
	ingestRowSchemaTestPrebuiltBatches.Add(1)
	ingestRowSchemaTestPrebuiltRows.Add(int64(len(prebuilt.ids)))
	return w.sendBatch(ctx, ingestCommitBatch{
		kind:        ingestBatchPrebuiltRowSchema,
		prebuiltRow: prebuilt,
		bytes:       directBytes,
	})
}

func (w *ingestWorkerState) appendRowDirectTD1D(ctx context.Context, id []byte, row []RowValue, approxBytes int64) error {
	tid := w.col.rowTemplateID.Load()
	if tid == 0 {
		return w.appendRow(ctx, id, row, approxBytes)
	}
	w.rowDirectEnc.init(w.rowMetaSnapshot, w.rowCompiled, tid, w.opts.BatchSize, w.opts.TargetBatchBytes)
	if _, err := w.rowDirectEnc.appendRow(id, row); err != nil {
		return err
	}
	w.rowDirectBytes += int64(len(id)) + approxBytes
	if w.rowDirectEnc.len() >= w.opts.BatchSize || w.rowDirectBytes >= w.opts.TargetBatchBytes {
		return w.flushDirectTD1D(ctx)
	}
	return nil
}

func (w *ingestWorkerState) appendRow(ctx context.Context, id []byte, row []RowValue, approxBytes int64) error {
	if w.canStreamPrebuiltRowSchema() {
		if len(w.rows) > 0 {
			if err := w.promoteBufferedRowsToDirectTD1D(); err != nil {
				return err
			}
		}
		return w.appendRowDirectTD1D(ctx, id, row, approxBytes)
	}
	if w.rowDirectEnc.len() > 0 {
		if err := w.flushDirectTD1D(ctx); err != nil {
			return err
		}
	}
	w.ids = append(w.ids, id)
	w.rows = append(w.rows, row)
	w.batchBytes += int64(len(id)) + approxBytes
	if len(w.rows) >= w.opts.BatchSize || w.batchBytes >= w.opts.TargetBatchBytes {
		return w.flush(ctx)
	}
	if w.canPrebuildRowSchema &&
		w.rowPrebuildIneligible != nil && !w.rowPrebuildIneligible.Load() &&
		len(w.rows) == ingestRowSchemaBootstrapRows &&
		w.col.rowTemplateID.Load() == 0 &&
		w.rowBootstrapClaimed.CompareAndSwap(false, true) {
		return w.flushRowSchemaBootstrap(ctx)
	}
	return nil
}

func (w *ingestWorkerState) flushRowSchemaBootstrap(ctx context.Context) error {
	if len(w.rows) == 0 {
		if w.signalRowBootstrapDone != nil {
			w.signalRowBootstrapDone()
		}
		return nil
	}
	b := ingestCommitBatch{
		kind:                 ingestBatchRowSchema,
		ids:                  w.ids,
		rows:                 w.rows,
		bootstrapRowTemplate: true,
		bytes:                w.batchBytes,
	}
	w.ids = nil
	w.rows = nil
	w.batchBytes = 0
	if err := w.sendBatch(ctx, b); err != nil {
		if w.signalRowBootstrapDone != nil {
			w.signalRowBootstrapDone()
		}
		return err
	}
	return nil
}

func (w *ingestWorkerState) sendBatch(ctx context.Context, b ingestCommitBatch) error {
	select {
	case w.commitCh <- b:
		return nil
	case <-ctx.Done():
		if b.prepared != nil {
			b.prepared.Abandon()
		}
		if b.prebuilt != nil {
			b.prebuilt.release()
		}
		return ctx.Err()
	}
}

func (w *ingestWorkerState) flush(ctx context.Context) error {
	if w.schema != nil {
		if w.rowDirectEnc.len() > 0 {
			if err := w.flushDirectTD1D(ctx); err != nil {
				return err
			}
		}
		if len(w.rows) == 0 {
			return nil
		}
		ids := w.ids
		rows := w.rows
		batchBytes := w.batchBytes
		w.ids = nil
		w.rows = nil
		w.batchBytes = 0

		if w.canPrebuildRowSchema &&
			w.rowCompiled != nil &&
			w.rowPrebuildIneligible != nil && !w.rowPrebuildIneligible.Load() {
			tid := w.col.rowTemplateID.Load()
			if tid == 0 {
				if w.rowBootstrapClaimed != nil && w.rowBootstrapClaimed.CompareAndSwap(false, true) {
					b := ingestCommitBatch{
						kind:                 ingestBatchRowSchema,
						ids:                  ids,
						rows:                 rows,
						bootstrapRowTemplate: true,
						bytes:                batchBytes,
					}
					if err := w.sendBatch(ctx, b); err != nil {
						if w.signalRowBootstrapDone != nil {
							w.signalRowBootstrapDone()
						}
						return err
					}
					return nil
				}
				if w.rowTemplateReady != nil {
					select {
					case <-w.rowTemplateReady:
					case <-ctx.Done():
						return ctx.Err()
					}
					tid = w.col.rowTemplateID.Load()
				}
			}
			if tid != 0 && !w.rowPrebuildIneligible.Load() {
				prebuilt, err := w.col.preparePrebuiltRowSchemaBatch(w.rowMetaSnapshot, w.rowCompiled, tid, ids, rows)
				if err != nil {
					if errors.Is(err, ErrPreparedInsertIneligible) {
						w.rowPrebuildIneligible.Store(true)
					} else {
						return err
					}
				} else if prebuilt != nil {
					ingestRowSchemaTestPrebuiltBatches.Add(1)
					ingestRowSchemaTestPrebuiltRows.Add(int64(len(prebuilt.ids)))
					return w.sendBatch(ctx, ingestCommitBatch{
						kind:        ingestBatchPrebuiltRowSchema,
						prebuiltRow: prebuilt,
						bytes:       batchBytes,
					})
				}
			}
		}

		return w.sendBatch(ctx, ingestCommitBatch{
			kind:  ingestBatchRowSchema,
			ids:   ids,
			rows:  rows,
			bytes: batchBytes,
		})
	}

	if len(w.ids) == 0 {
		return nil
	}
	ids := w.ids
	docs := w.docs
	batchBytes := w.batchBytes
	trustedJSON := w.batchTrustedJSON
	hasDeclared := w.batchHasDeclared
	allDeclared := w.batchAllDeclared
	omittedDocs := w.batchOmittedDocs
	declaredSchema := w.batchDeclaredSchema
	declaredCfg := w.batchDeclaredCfg
	declaredRows := w.batchDeclaredRows
	declaredSlabs := w.batchDeclaredSlabs
	w.ids = nil
	w.docs = nil
	w.batchBytes = 0
	w.batchTrustedJSON = false
	w.batchHasDeclared = false
	w.batchAllDeclared = false
	w.batchOmittedDocs = false
	w.batchDeclaredSchema = 0
	w.batchDeclaredCfg = ColumnStoreConfig{}
	w.batchDeclaredRows = nil
	w.batchDeclaredSlabs = nil
	w.batchDeclaredSlabCur = nil
	w.batchDeclaredSlabOff = 0
	if w.declaredInterner != nil {
		w.declaredInterner.release()
		w.declaredInterner = nil
	}

	slabsOwnedByPrebuilt := false
	defer func() {
		if !slabsOwnedByPrebuilt && len(declaredSlabs) > 0 {
			releaseColumnDeclaredValueSlabs(declaredSlabs)
		}
	}()

	ensureDocsMaterialized := func() error {
		if !omittedDocs {
			return nil
		}
		if len(declaredRows) != len(ids) {
			return errors.New("collections: ingest worker missing declared rows for omitted documents")
		}
		docs = make([][]byte, len(ids))
		var arena []byte
		var totalBytes int64
		for i := range ids {
			var doc []byte
			var err error
			arena, doc, err = reconstructColumnJSONDocumentProjectedInto(arena, declaredCfg, nil, declaredRows[i].Values, nil, nil)
			if err != nil {
				return err
			}
			docs[i] = doc
			totalBytes += int64(len(ids[i]) + len(doc))
		}
		batchBytes = totalBytes
		omittedDocs = false
		return nil
	}

	if w.docFormat == DocumentFormatTemplateV1 {
		if err := ensureDocsMaterialized(); err != nil {
			return err
		}
		rlsEnabled := w.col.RLSEnabled()
		var enc *TemplateV1Encoder
		if !rlsEnabled {
			enc = &TemplateV1Encoder{}
		}
		encodedDocs := make([][]byte, 0, len(docs))
		validIDs := make([][]byte, 0, len(ids))
		for i, rawJSON := range docs {
			var (
				encoded []byte
				err     error
			)
			if rlsEnabled {
				// Use self-contained TD1I encoding when RLS is enabled so
				// materializeRLSDoc can inspect each record independently
				// without bare TD1H template references.
				encoded, err = EncodeTemplateV1DocumentJSON(rawJSON)
			} else {
				encoded, err = enc.EncodeDocumentJSON(rawJSON)
			}
			if err != nil {
				if w.opts.OnError == IngestFilesOnErrorIgnore {
					w.rowsSkipped.Add(1)
					continue
				}
				return fmt.Errorf("collections: encode template-v1 document: %w", err)
			}
			encodedDocs = append(encodedDocs, encoded)
			validIDs = append(validIDs, ids[i])
		}
		if len(encodedDocs) == 0 {
			return nil
		}
		return w.sendBatch(ctx, ingestCommitBatch{
			kind:        ingestBatchTemplateV1,
			ids:         validIDs,
			docs:        encodedDocs,
			templateEnc: enc,
			bytes:       batchBytes,
		})
	}

	if w.canPrebuildColumn && !w.preparedIneligible.Load() {
		var prebuildOpts ingestColumnPrebuildOptions
		prebuildOpts.trustedValidJSON = trustedJSON
		if hasDeclared {
			prebuildOpts.allProjectedDeclared = allDeclared
			prebuildOpts.omittedDocuments = omittedDocs
			prebuildOpts.declaredSchemaHash = declaredSchema
			prebuildOpts.declaredRows = declaredRows
			prebuildOpts.declaredValueSlabs = declaredSlabs
		}
		prebuilt, err := w.col.prepareIngestColumnBatchWithOptions(ids, docs, w.prebuildInnerWorkers, prebuildOpts)
		if err == nil {
			if hasDeclared {
				slabsOwnedByPrebuilt = true
			}
			return w.sendBatch(ctx, ingestCommitBatch{
				kind:     ingestBatchPrebuiltColumn,
				prebuilt: prebuilt,
				bytes:    batchBytes,
			})
		}
		if !errors.Is(err, ErrPreparedInsertIneligible) && w.opts.OnError == IngestFilesOnErrorIgnore && !trustedJSON {
			// Deferred JSON validation fallback: filter out malformed JSON rows
			// in this batch and retry prebuilding the valid subset.
			validIDs := make([][]byte, 0, len(ids))
			validDocs := make([][]byte, 0, len(docs))
			var validBytes int64
			skipped := int64(0)
			for i, doc := range docs {
				if len(doc) == 0 || doc[0] != '{' || !json.Valid(doc) {
					skipped++
					continue
				}
				validIDs = append(validIDs, ids[i])
				validDocs = append(validDocs, doc)
				validBytes += int64(len(ids[i]) + len(doc))
			}
			if skipped > 0 {
				w.rowsSkipped.Add(skipped)
				if len(validDocs) == 0 {
					return nil
				}
				prebuilt, err = w.col.prepareIngestColumnBatch(validIDs, validDocs, w.prebuildInnerWorkers)
				if err == nil {
					return w.sendBatch(ctx, ingestCommitBatch{
						kind:     ingestBatchPrebuiltColumn,
						prebuilt: prebuilt,
						bytes:    validBytes,
					})
				}
				ids, docs, batchBytes = validIDs, validDocs, validBytes
			}
		}
		if errors.Is(err, ErrPreparedInsertIneligible) {
			w.preparedIneligible.Store(true)
			if matErr := ensureDocsMaterialized(); matErr != nil {
				return matErr
			}
			if trustedJSON {
				return w.sendBatch(ctx, ingestCommitBatch{
					kind:  ingestBatchRawDoc,
					ids:   ids,
					docs:  docs,
					bytes: batchBytes,
				})
			}
			// Validate any rows that bypassed upfront json.Valid before falling back.
			validIDs := make([][]byte, 0, len(ids))
			validDocs := make([][]byte, 0, len(docs))
			var validBytes int64
			for i, doc := range docs {
				if len(doc) == 0 || doc[0] != '{' || !json.Valid(doc) {
					if w.opts.OnError == IngestFilesOnErrorIgnore {
						w.rowsSkipped.Add(1)
						continue
					}
					return fmt.Errorf("collections: invalid JSON object in fallback batch")
				}
				validIDs = append(validIDs, ids[i])
				validDocs = append(validDocs, doc)
				validBytes += int64(len(ids[i]) + len(doc))
			}
			if len(validDocs) == 0 {
				return nil
			}
			return w.sendBatch(ctx, ingestCommitBatch{
				kind:  ingestBatchRawDoc,
				ids:   validIDs,
				docs:  validDocs,
				bytes: validBytes,
			})
		}
		return err
	}

	if err := ensureDocsMaterialized(); err != nil {
		return err
	}

	if w.canTryPrepared && !w.preparedIneligible.Load() && len(ids) <= preparedInsertMaxRows {
		// Trim unused outer slice slots to satisfy PrepareInsertBatchOwned ownership contract.
		exactIDs := make([][]byte, len(ids))
		copy(exactIDs, ids)
		exactDocs := make([][]byte, len(docs))
		copy(exactDocs, docs)

		prepared, err := w.col.PrepareInsertBatchOwned(exactIDs, exactDocs, w.opts.PreparedMaxOwnedBytes)
		if err == nil {
			return w.sendBatch(ctx, ingestCommitBatch{
				kind:     ingestBatchPrepared,
				prepared: prepared,
				bytes:    batchBytes,
			})
		}
		if errors.Is(err, ErrPreparedInsertIneligible) {
			w.preparedIneligible.Store(true)
			return w.sendBatch(ctx, ingestCommitBatch{
				kind:  ingestBatchRawDoc,
				ids:   exactIDs,
				docs:  exactDocs,
				bytes: batchBytes,
			})
		}
		if errors.Is(err, ErrPreparedInsertResourceLimit) {
			return w.sendBatch(ctx, ingestCommitBatch{
				kind:  ingestBatchRawDoc,
				ids:   exactIDs,
				docs:  exactDocs,
				bytes: batchBytes,
			})
		}
		return err
	}

	return w.sendBatch(ctx, ingestCommitBatch{
		kind:  ingestBatchRawDoc,
		ids:   ids,
		docs:  docs,
		bytes: batchBytes,
	})
}

func (w *ingestWorkerState) processFile(ctx context.Context, path string) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, fmt.Errorf("collections: open %q: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	cr := &ingestCountingReader{r: f}
	var reader io.Reader = cr

	format, isGzip := detectIngestFileFormat(path, w.opts.Format)
	if isGzip {
		gz, gzErr := gzip.NewReader(cr)
		if gzErr != nil {
			return cr.n, fmt.Errorf("collections: open gzip %q: %w", path, gzErr)
		}
		defer func() { _ = gz.Close() }()
		reader = gz
	}

	br := bufio.NewReaderSize(reader, defaultIngestFilesReadBufBytes)
	switch format {
	case IngestFilesFormatTSV:
		err = w.processTSVStream(ctx, path, br)
	default:
		err = w.processJSONStream(ctx, path, br)
	}
	return cr.n, err
}

func (w *ingestWorkerState) processJSONStream(ctx context.Context, path string, br *bufio.Reader) error {
	var lineNum int64
	var lineBuf []byte
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		rawLine, eof, err := readIngestLine(br, lineBuf[:0], w.opts.MaxLineBytes)
		if err != nil {
			return fmt.Errorf("collections: read %q line %d: %w", path, lineNum+1, err)
		}
		lineBuf = rawLine
		if len(rawLine) == 0 && eof {
			return nil
		}
		lineNum++
		line := bytes.TrimSpace(rawLine)
		if len(line) == 0 {
			if eof {
				return nil
			}
			continue
		}
		deferJSONValid := w.schema == nil && w.canPrebuildColumn && !w.preparedIneligible.Load()
		var invalidObj bool
		if deferJSONValid {
			invalidObj = line[0] != '{' || line[len(line)-1] != '}'
		} else {
			invalidObj = line[0] != '{' || !json.Valid(line)
		}
		if invalidObj {
			if w.opts.OnError == IngestFilesOnErrorIgnore {
				w.rowsSkipped.Add(1)
				if eof {
					return nil
				}
				continue
			}
			return fmt.Errorf("collections: %s:%d: invalid JSON object", path, lineNum)
		}

		if w.schema != nil {
			id, row, parseErr := w.parseJSONRowSchema(line)
			if parseErr != nil {
				if w.opts.OnError == IngestFilesOnErrorIgnore {
					w.rowsSkipped.Add(1)
					if eof {
						return nil
					}
					continue
				}
				return fmt.Errorf("collections: %s:%d: %w", path, lineNum, parseErr)
			}
			if err := w.appendRow(ctx, id, row, int64(len(line))); err != nil {
				return err
			}
		} else {
			var id []byte
			if bytes.Contains(line, ingestFilesIDNeedle) || bytes.Contains(line, ingestFilesUnicodeEscapeNeedle) {
				explicitID, dupID := extractIngestJSONExplicitID(line)
				if dupID {
					if w.opts.OnError == IngestFilesOnErrorIgnore {
						w.rowsSkipped.Add(1)
						if eof {
							return nil
						}
						continue
					}
					return fmt.Errorf("collections: %s:%d: duplicate top-level _id", path, lineNum)
				}
				if len(explicitID) > 0 {
					id = make([]byte, len(explicitID))
					copy(id, explicitID)
				}
			}
			if len(id) == 0 {
				id = w.nextGeneratedID()
			}
			docCopy := make([]byte, len(line))
			copy(docCopy, line)
			if err := w.appendDoc(ctx, id, docCopy); err != nil {
				return err
			}
		}
		if eof {
			return nil
		}
	}
}

func (w *ingestWorkerState) processTSVStream(ctx context.Context, path string, br *bufio.Reader) error {
	var (
		lineNum    int64
		lineBuf    []byte
		docCols    []string
		headerDone bool
		fields     []ingestTSVField
	)
	if w.schema == nil && len(w.opts.TSVColumns) > 0 {
		docCols = w.opts.TSVColumns
		headerDone = !w.opts.TSVHasHeader
	} else if w.schema != nil {
		headerDone = !w.opts.TSVHasHeader
	}

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		rawLine, eof, err := readIngestLine(br, lineBuf[:0], w.opts.MaxLineBytes)
		if err != nil {
			return fmt.Errorf("collections: read %q line %d: %w", path, lineNum+1, err)
		}
		lineBuf = rawLine
		if len(rawLine) == 0 && eof {
			return nil
		}
		lineNum++
		line := trimIngestLineEnding(rawLine)
		if len(line) == 0 && !headerDone {
			if eof {
				return nil
			}
			continue
		}

		maxFields := 0
		if headerDone {
			if w.schema != nil {
				maxFields = len(w.rowMapping.tsvToSchemaIdx) + 1
			} else if len(docCols) > 0 {
				maxFields = len(docCols) + 1
			}
		}
		fields = splitIngestTSVLineBounded(fields[:0], line, maxFields)
		if !headerDone {
			headerDone = true
			if w.schema == nil && len(docCols) == 0 {
				docCols = make([]string, len(fields))
				for i, f := range fields {
					name := strings.TrimSpace(string(f.data))
					if name == "" {
						return fmt.Errorf("collections: %s:%d: empty TSV header column at index %d", path, lineNum, i)
					}
					docCols[i] = name
				}
			}
			if eof {
				return nil
			}
			continue
		}

		if w.schema != nil {
			id, row, parseErr := w.parseTSVRowSchema(fields)
			if parseErr != nil {
				if w.opts.OnError == IngestFilesOnErrorIgnore {
					w.rowsSkipped.Add(1)
					if eof {
						return nil
					}
					continue
				}
				return fmt.Errorf("collections: %s:%d: %w", path, lineNum, parseErr)
			}
			if err := w.appendRow(ctx, id, row, int64(len(line))); err != nil {
				return err
			}
		} else {
			if len(fields) != len(docCols) {
				if w.opts.OnError == IngestFilesOnErrorIgnore {
					w.rowsSkipped.Add(1)
					if eof {
						return nil
					}
					continue
				}
				return fmt.Errorf("collections: %s:%d: TSV expected %d columns, got %d", path, lineNum, len(docCols), len(fields))
			}
			id, docBytes, encErr := w.encodeTSVDocument(docCols, fields)
			if encErr != nil {
				if w.opts.OnError == IngestFilesOnErrorIgnore {
					w.rowsSkipped.Add(1)
					if eof {
						return nil
					}
					continue
				}
				return fmt.Errorf("collections: %s:%d: %w", path, lineNum, encErr)
			}
			if err := w.appendDoc(ctx, id, docBytes); err != nil {
				return err
			}
		}
		if eof {
			return nil
		}
	}
}

func (w *ingestWorkerState) encodeTSVDocument(cols []string, fields []ingestTSVField) ([]byte, []byte, error) {
	var id []byte
	buf := make([]byte, 0, 128)
	buf = append(buf, '{')
	wroteAny := false
	for i, colName := range cols {
		f := fields[i]
		if colName == "_id" {
			if f.isNull || len(f.data) == 0 {
				return nil, nil, errors.New("TSV _id column cannot be NULL or empty")
			}
			id = make([]byte, len(f.data))
			copy(id, f.data)
		}
		if wroteAny {
			buf = append(buf, ',')
		}
		wroteAny = true
		buf = appendIngestJSONString(buf, colName)
		buf = append(buf, ':')
		if f.isNull {
			buf = append(buf, "null"...)
		} else {
			var vt ColumnStoreValueType
			if len(w.tsvColTypes) > 0 {
				vt = w.tsvColTypes[colName]
			}
			switch vt {
			case ColumnStoreValueInt8, ColumnStoreValueInt16, ColumnStoreValueInt32, ColumnStoreValueInt64:
				bitSize := 64
				switch vt {
				case ColumnStoreValueInt8:
					bitSize = 8
				case ColumnStoreValueInt16:
					bitSize = 16
				case ColumnStoreValueInt32:
					bitSize = 32
				}
				v, err := strconv.ParseInt(strings.TrimSpace(string(f.data)), 10, bitSize)
				if err != nil {
					return nil, nil, fmt.Errorf("TSV column %q invalid %s %q: %w", colName, vt, string(f.data), err)
				}
				buf = strconv.AppendInt(buf, v, 10)
			case ColumnStoreValueUint8, ColumnStoreValueUint16, ColumnStoreValueUint32, ColumnStoreValueUint64:
				bitSize := 64
				switch vt {
				case ColumnStoreValueUint8:
					bitSize = 8
				case ColumnStoreValueUint16:
					bitSize = 16
				case ColumnStoreValueUint32:
					bitSize = 32
				}
				v, err := strconv.ParseUint(strings.TrimSpace(string(f.data)), 10, bitSize)
				if err != nil {
					return nil, nil, fmt.Errorf("TSV column %q invalid %s %q: %w", colName, vt, string(f.data), err)
				}
				buf = strconv.AppendUint(buf, v, 10)
			case ColumnStoreValueFloat32, ColumnStoreValueDouble:
				bitSize := 64
				if vt == ColumnStoreValueFloat32 {
					bitSize = 32
				}
				v, err := strconv.ParseFloat(strings.TrimSpace(string(f.data)), bitSize)
				if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
					return nil, nil, fmt.Errorf("TSV column %q invalid %s %q", colName, vt, string(f.data))
				}
				buf = strconv.AppendFloat(buf, v, 'g', -1, bitSize)
			case ColumnStoreValueBool:
				switch strings.ToLower(strings.TrimSpace(string(f.data))) {
				case "true", "t", "1", "yes", "y":
					buf = append(buf, "true"...)
				case "false", "f", "0", "no", "n":
					buf = append(buf, "false"...)
				default:
					return nil, nil, fmt.Errorf("TSV column %q invalid bool %q", colName, string(f.data))
				}
			default:
				buf = appendIngestJSONStringBytes(buf, f.data)
			}
		}
	}
	buf = append(buf, '}')
	if len(id) == 0 {
		id = w.nextGeneratedID()
	}
	out := make([]byte, len(buf))
	copy(out, buf)
	return id, out, nil
}

func appendIngestJSONString(dst []byte, s string) []byte {
	return appendIngestJSONStringBytes(dst, []byte(s))
}

func appendIngestJSONStringBytes(dst, b []byte) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(b); {
		c := b[i]
		if c < 0x20 || c == '"' || c == '\\' {
			dst = append(dst, b[start:i]...)
			switch c {
			case '"':
				dst = append(dst, '\\', '"')
			case '\\':
				dst = append(dst, '\\', '\\')
			case '\b':
				dst = append(dst, '\\', 'b')
			case '\f':
				dst = append(dst, '\\', 'f')
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			default:
				const hexChars = "0123456789abcdef"
				dst = append(dst, '\\', 'u', '0', '0', hexChars[c>>4], hexChars[c&0x0f])
			}
			i++
			start = i
			continue
		}
		if c >= utf8.RuneSelf {
			r, size := utf8.DecodeRune(b[i:])
			if r == utf8.RuneError && size == 1 {
				dst = append(dst, b[start:i]...)
				dst = append(dst, `\ufffd`...)
				i++
				start = i
				continue
			}
			i += size
			continue
		}
		i++
	}
	dst = append(dst, b[start:]...)
	dst = append(dst, '"')
	return dst
}

// readIngestLine reads a single '\n'-terminated line from br into dst,
// bounding line length at maxBytes.
func readIngestLine(br *bufio.Reader, dst []byte, maxBytes int) ([]byte, bool, error) {
	for {
		frag, err := br.ReadSlice('\n')
		if len(frag) > 0 {
			if len(dst)+len(frag) > maxBytes {
				return nil, false, fmt.Errorf("line exceeds max length (%d bytes)", maxBytes)
			}
			dst = append(dst, frag...)
		}
		if err == nil {
			return dst, false, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(err, io.EOF) {
			return dst, true, nil
		}
		return nil, false, err
	}
}

func trimIngestLineEnding(line []byte) []byte {
	n := len(line)
	if n > 0 && line[n-1] == '\n' {
		n--
	}
	if n > 0 && line[n-1] == '\r' {
		n--
	}
	return line[:n]
}

// extractIngestJSONExplicitID extracts a top-level "_id" string/scalar value
// from a valid JSON object line, reporting duplicate top-level "_id" keys.
func extractIngestJSONExplicitID(line []byte) (id []byte, duplicate bool) {
	seen := false
	_ = jsonparser.ObjectEach(line, func(key, value []byte, dataType jsonparser.ValueType, _ int) error {
		if string(key) != "_id" {
			return nil
		}
		if seen {
			duplicate = true
			return errors.New("duplicate _id")
		}
		seen = true
		switch dataType {
		case jsonparser.String:
			if bytes.IndexByte(value, '\\') >= 0 {
				if unescaped, err := jsonparser.Unescape(value, nil); err == nil {
					id = unescaped
					return nil
				}
			}
			id = value
		case jsonparser.Number, jsonparser.Boolean:
			id = value
		}
		return nil
	})
	if duplicate {
		return nil, true
	}
	return id, false
}

type ingestTSVField struct {
	data   []byte
	isNull bool
}

func splitIngestTSVLineBounded(dst []ingestTSVField, line []byte, maxFields int) []ingestTSVField {
	start := 0
	for i := 0; i <= len(line); i++ {
		if i == len(line) || line[i] == '\t' {
			raw := line[start:i]
			if len(raw) == 2 && raw[0] == '\\' && raw[1] == 'N' {
				dst = append(dst, ingestTSVField{isNull: true})
			} else {
				dst = append(dst, ingestTSVField{data: unescapeIngestTSV(raw)})
			}
			if maxFields > 0 && len(dst) >= maxFields {
				return dst
			}
			start = i + 1
		}
	}
	return dst
}

func unescapeIngestTSV(raw []byte) []byte {
	if bytes.IndexByte(raw, '\\') < 0 {
		return raw
	}
	out := make([]byte, 0, len(raw))
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' || i+1 >= len(raw) {
			out = append(out, raw[i])
			continue
		}
		i++
		switch raw[i] {
		case 'b':
			out = append(out, '\b')
		case 'f':
			out = append(out, '\f')
		case 'n':
			out = append(out, '\n')
		case 'r':
			out = append(out, '\r')
		case 't':
			out = append(out, '\t')
		case 'v':
			out = append(out, '\v')
		case '\\':
			out = append(out, '\\')
		case '0', '1', '2', '3', '4', '5', '6', '7':
			val := int(raw[i] - '0')
			for digits := 1; digits < 3 && i+1 < len(raw); digits++ {
				next := raw[i+1]
				if next < '0' || next > '7' {
					break
				}
				i++
				val = (val << 3) | int(next-'0')
			}
			out = append(out, byte(val))
		case 'x':
			if i+1 < len(raw) {
				if hi, ok := ingestHexDigitValue(raw[i+1]); ok {
					i++
					val := hi
					if i+1 < len(raw) {
						if lo, ok := ingestHexDigitValue(raw[i+1]); ok {
							i++
							val = (val << 4) | lo
						}
					}
					out = append(out, val)
					continue
				}
			}
			out = append(out, 'x')
		default:
			out = append(out, raw[i])
		}
	}
	return out
}

func ingestHexDigitValue(b byte) (byte, bool) {
	switch {
	case b >= '0' && b <= '9':
		return b - '0', true
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10, true
	case b >= 'A' && b <= 'F':
		return b - 'A' + 10, true
	default:
		return 0, false
	}
}

// decodeIngestPGByteaText decodes PostgreSQL bytea text input (hex `\x...` or
// escape/plain format) after COPY-text TSV unescaping.
func decodeIngestPGByteaText(data []byte) ([]byte, error) {
	if len(data) >= 2 && data[0] == '\\' && (data[1] == 'x' || data[1] == 'X') {
		hexPart := data[2:]
		if len(hexPart)%2 != 0 {
			return nil, fmt.Errorf("invalid hexadecimal data: odd number of digits")
		}
		out := make([]byte, hex.DecodedLen(len(hexPart)))
		if _, err := hex.Decode(out, hexPart); err != nil {
			return nil, fmt.Errorf("invalid hexadecimal data: %w", err)
		}
		return out, nil
	}
	out := make([]byte, 0, len(data))
	for i := 0; i < len(data); i++ {
		if data[i] != '\\' {
			out = append(out, data[i])
			continue
		}
		if i+1 >= len(data) {
			return nil, fmt.Errorf("invalid bytea escape sequence at end of input")
		}
		if data[i+1] == '\\' {
			out = append(out, '\\')
			i++
			continue
		}
		if i+3 < len(data) && isIngestOctal(data[i+1]) && isIngestOctal(data[i+2]) && isIngestOctal(data[i+3]) {
			v := (data[i+1]-'0')*64 + (data[i+2]-'0')*8 + (data[i+3] - '0')
			out = append(out, v)
			i += 3
			continue
		}
		out = append(out, data[i])
	}
	return out, nil
}

func isIngestOctal(b byte) bool {
	return b >= '0' && b <= '7'
}

// --- RowSchema support ---

type ingestRowSchemaMapping struct {
	schema         *RowSchema
	colByName      map[string]int
	tsvToSchemaIdx []int
	tsvIDIdx       int
	pkSchemaIdx    int
	idSchemaIdx    int
}

func buildIngestRowSchemaMapping(schema *RowSchema, explicitCols []string) (*ingestRowSchemaMapping, error) {
	m := &ingestRowSchemaMapping{
		schema:      schema,
		colByName:   make(map[string]int, len(schema.Columns)),
		tsvIDIdx:    -1,
		pkSchemaIdx: -1,
		idSchemaIdx: -1,
	}
	for i, sc := range schema.Columns {
		m.colByName[sc.Name] = i
		if sc.PrimaryKey {
			m.pkSchemaIdx = i
		}
		if sc.Name == "_id" {
			m.idSchemaIdx = i
		}
	}
	if len(explicitCols) == 0 {
		m.tsvToSchemaIdx = make([]int, len(schema.Columns))
		for i := range schema.Columns {
			m.tsvToSchemaIdx[i] = i
		}
		return m, nil
	}
	seen := make(map[string]struct{}, len(explicitCols))
	provided := make([]bool, len(schema.Columns))
	m.tsvToSchemaIdx = make([]int, len(explicitCols))
	for ci, name := range explicitCols {
		if _, dup := seen[name]; dup {
			return nil, fmt.Errorf("collections: duplicate column %q in ingest column list", name)
		}
		seen[name] = struct{}{}
		if si, ok := m.colByName[name]; ok {
			m.tsvToSchemaIdx[ci] = si
			provided[si] = true
		} else if name == "_id" && m.idSchemaIdx < 0 {
			m.tsvToSchemaIdx[ci] = -1
			m.tsvIDIdx = ci
		} else {
			return nil, fmt.Errorf("collections: unknown column %q in row schema", name)
		}
	}
	for si, sc := range schema.Columns {
		if !provided[si] && !sc.Nullable {
			return nil, fmt.Errorf("collections: missing required NOT NULL column %q", sc.Name)
		}
	}
	return m, nil
}

func (w *ingestWorkerState) deriveRowSchemaID(explicitID []byte, row []RowValue) ([]byte, error) {
	m := w.rowMapping
	if m.pkSchemaIdx >= 0 {
		pkCol := m.schema.Columns[m.pkSchemaIdx]
		v := row[m.pkSchemaIdx]
		if v.IsNull {
			return nil, fmt.Errorf("primary key column %q cannot be NULL", pkCol.Name)
		}
		if m.schema.OrderedPrimaryKeyIDs || pkCol.Name != "_id" {
			return EncodeRowPrimaryKeyID(pkCol, v)
		}
		if v.String != "" {
			return []byte(v.String), nil
		}
	}
	if len(explicitID) > 0 {
		out := make([]byte, len(explicitID))
		copy(out, explicitID)
		return out, nil
	}
	if m.idSchemaIdx >= 0 && !row[m.idSchemaIdx].IsNull {
		v := row[m.idSchemaIdx]
		if v.String != "" {
			return []byte(v.String), nil
		}
	}
	return w.nextGeneratedID(), nil
}

func (w *ingestWorkerState) parseTSVRowSchema(fields []ingestTSVField) ([]byte, []RowValue, error) {
	m := w.rowMapping
	if len(fields) != len(m.tsvToSchemaIdx) {
		return nil, nil, fmt.Errorf("TSV expected %d columns, got %d", len(m.tsvToSchemaIdx), len(fields))
	}
	row := make([]RowValue, len(m.schema.Columns))
	for i := range row {
		row[i] = RowNull()
	}
	var explicitID []byte
	for ci, f := range fields {
		si := m.tsvToSchemaIdx[ci]
		if si < 0 {
			if ci == m.tsvIDIdx {
				if f.isNull || len(f.data) == 0 {
					return nil, nil, errors.New("_id cannot be NULL or empty")
				}
				explicitID = f.data
			}
			continue
		}
		sc := m.schema.Columns[si]
		if f.isNull {
			if !sc.Nullable {
				return nil, nil, fmt.Errorf("column %q is NOT NULL", sc.Name)
			}
			row[si] = RowNull()
			continue
		}
		rv, err := decodeIngestTextCell(f.data, sc)
		if err != nil {
			return nil, nil, err
		}
		row[si] = rv
	}
	id, err := w.deriveRowSchemaID(explicitID, row)
	if err != nil {
		return nil, nil, err
	}
	return id, row, nil
}

func (w *ingestWorkerState) parseJSONRowSchema(line []byte) ([]byte, []RowValue, error) {
	m := w.rowMapping
	row := make([]RowValue, len(m.schema.Columns))
	for i := range row {
		row[i] = RowNull()
	}
	var (
		explicitID []byte
		seenID     bool
		parseErr   error
	)
	_ = jsonparser.ObjectEach(line, func(key, value []byte, dataType jsonparser.ValueType, _ int) error {
		keyStr := string(key)
		if keyStr == "_id" {
			if seenID {
				parseErr = errors.New("duplicate top-level _id")
				return parseErr
			}
			seenID = true
			if dataType == jsonparser.String {
				if bytes.IndexByte(value, '\\') >= 0 {
					if u, err := jsonparser.Unescape(value, nil); err == nil {
						explicitID = u
					} else {
						explicitID = value
					}
				} else {
					explicitID = value
				}
			} else if dataType == jsonparser.Number || dataType == jsonparser.Boolean {
				explicitID = value
			}
		}
		si, ok := m.colByName[keyStr]
		if !ok {
			if keyStr == "_id" {
				return nil
			}
			parseErr = fmt.Errorf("unknown column %q in row schema", keyStr)
			return parseErr
		}
		sc := m.schema.Columns[si]
		if dataType == jsonparser.Null {
			if !sc.Nullable {
				parseErr = fmt.Errorf("column %q is NOT NULL", sc.Name)
				return parseErr
			}
			row[si] = RowNull()
			return nil
		}
		rv, err := decodeIngestJSONCell(value, dataType, sc)
		if err != nil {
			parseErr = err
			return err
		}
		row[si] = rv
		return nil
	})
	if parseErr != nil {
		return nil, nil, parseErr
	}
	for si, sc := range m.schema.Columns {
		if row[si].IsNull && !sc.Nullable {
			return nil, nil, fmt.Errorf("missing required NOT NULL column %q", sc.Name)
		}
	}
	id, err := w.deriveRowSchemaID(explicitID, row)
	if err != nil {
		return nil, nil, err
	}
	return id, row, nil
}

func decodeIngestTextCell(raw []byte, sc RowColumnDef) (RowValue, error) {
	switch sc.Type {
	case RowColInt64:
		v, err := strconv.ParseInt(string(raw), 10, 64)
		if err != nil {
			return RowValue{}, fmt.Errorf("column %q invalid int64 %q", sc.Name, string(raw))
		}
		return RowInt64(v), nil
	case RowColUint64:
		v, err := strconv.ParseUint(string(raw), 10, 64)
		if err != nil {
			return RowValue{}, fmt.Errorf("column %q invalid uint64 %q", sc.Name, string(raw))
		}
		return RowUint64(v), nil
	case RowColFloat64:
		v, err := strconv.ParseFloat(string(raw), 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			return RowValue{}, fmt.Errorf("column %q invalid float64 %q", sc.Name, string(raw))
		}
		return RowFloat64(v), nil
	case RowColBool:
		b, ok := parseIngestBool(string(raw))
		if !ok {
			return RowValue{}, fmt.Errorf("column %q invalid bool %q", sc.Name, string(raw))
		}
		return RowBool(b), nil
	case RowColString:
		return RowString(string(raw)), nil
	case RowColBytes:
		decoded, err := decodeIngestPGByteaText(raw)
		if err != nil {
			return RowValue{}, fmt.Errorf("column %q invalid bytea: %w", sc.Name, err)
		}
		return RowBytes(decoded), nil
	case RowColJSON:
		if !json.Valid(raw) {
			return RowValue{}, fmt.Errorf("column %q invalid JSON %q", sc.Name, string(raw))
		}
		cp := make([]byte, len(raw))
		copy(cp, raw)
		return RowJSON(cp), nil
	case RowColFloat32Vector:
		return decodeIngestFloat32Vector(raw, sc.Name)
	default:
		return RowValue{}, fmt.Errorf("column %q unsupported TSV column type %s", sc.Name, sc.Type)
	}
}

func decodeIngestJSONCell(raw []byte, dt jsonparser.ValueType, sc RowColumnDef) (RowValue, error) {
	switch sc.Type {
	case RowColInt64:
		if dt != jsonparser.Number && dt != jsonparser.String {
			return RowValue{}, fmt.Errorf("column %q expects int64", sc.Name)
		}
		v, err := strconv.ParseInt(string(raw), 10, 64)
		if err != nil {
			return RowValue{}, fmt.Errorf("column %q invalid int64 %q", sc.Name, string(raw))
		}
		return RowInt64(v), nil
	case RowColUint64:
		if dt != jsonparser.Number && dt != jsonparser.String {
			return RowValue{}, fmt.Errorf("column %q expects uint64", sc.Name)
		}
		v, err := strconv.ParseUint(string(raw), 10, 64)
		if err != nil {
			return RowValue{}, fmt.Errorf("column %q invalid uint64 %q", sc.Name, string(raw))
		}
		return RowUint64(v), nil
	case RowColFloat64:
		if dt != jsonparser.Number && dt != jsonparser.String {
			return RowValue{}, fmt.Errorf("column %q expects float64", sc.Name)
		}
		v, err := strconv.ParseFloat(string(raw), 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			return RowValue{}, fmt.Errorf("column %q invalid float64 %q", sc.Name, string(raw))
		}
		return RowFloat64(v), nil
	case RowColBool:
		if dt == jsonparser.Boolean {
			return RowBool(bytes.Equal(raw, []byte("true"))), nil
		}
		if dt == jsonparser.String {
			if b, ok := parseIngestBool(string(raw)); ok {
				return RowBool(b), nil
			}
		}
		return RowValue{}, fmt.Errorf("column %q invalid bool %q", sc.Name, string(raw))
	case RowColString:
		if dt == jsonparser.String {
			if bytes.IndexByte(raw, '\\') >= 0 {
				u, err := jsonparser.Unescape(raw, nil)
				if err != nil {
					return RowValue{}, fmt.Errorf("column %q invalid JSON string: %w", sc.Name, err)
				}
				return RowString(string(u)), nil
			}
			return RowString(string(raw)), nil
		}
		return RowString(string(raw)), nil
	case RowColBytes:
		if dt != jsonparser.String {
			return RowValue{}, fmt.Errorf("column %q expects base64 JSON string for bytes", sc.Name)
		}
		unescaped := raw
		if bytes.IndexByte(raw, '\\') >= 0 {
			var err error
			unescaped, err = jsonparser.Unescape(raw, nil)
			if err != nil {
				return RowValue{}, fmt.Errorf("column %q invalid JSON string: %w", sc.Name, err)
			}
		}
		decoded, err := base64.StdEncoding.DecodeString(string(unescaped))
		if err != nil {
			return RowValue{}, fmt.Errorf("column %q invalid base64 bytes: %w", sc.Name, err)
		}
		return RowBytes(decoded), nil
	case RowColJSON:
		if dt == jsonparser.String {
			// jsonparser.ObjectEach supplies raw JSON string contents with escapes
			// intact (without surrounding quotes). Wrap directly in quotes to
			// avoid double-escaping sequences like \n or \".
			quoted := make([]byte, len(raw)+2)
			quoted[0] = '"'
			copy(quoted[1:], raw)
			quoted[len(raw)+1] = '"'
			if !json.Valid(quoted) {
				return RowValue{}, fmt.Errorf("column %q invalid JSON string", sc.Name)
			}
			return RowJSON(quoted), nil
		}
		cp := make([]byte, len(raw))
		copy(cp, raw)
		return RowJSON(cp), nil
	case RowColFloat32Vector:
		if dt != jsonparser.Array {
			return RowValue{}, fmt.Errorf("column %q expects JSON array for float32_vector", sc.Name)
		}
		return decodeIngestFloat32Vector(raw, sc.Name)
	default:
		return RowValue{}, fmt.Errorf("column %q unsupported JSON column type %s", sc.Name, sc.Type)
	}
}

func decodeIngestFloat32Vector(raw []byte, colName string) (RowValue, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) < 2 || trimmed[0] != '[' || trimmed[len(trimmed)-1] != ']' || !json.Valid(trimmed) {
		return RowValue{}, fmt.Errorf("column %q invalid float32_vector %q (expected JSON array)", colName, string(raw))
	}
	var (
		vec     []float32
		elemErr error
		elemIdx int
	)
	_, arrErr := jsonparser.ArrayEach(trimmed, func(value []byte, dataType jsonparser.ValueType, _ int, err error) {
		if elemErr != nil {
			return
		}
		if err != nil {
			elemErr = fmt.Errorf("column %q invalid float32_vector element %d: %w", colName, elemIdx, err)
			return
		}
		if dataType != jsonparser.Number {
			elemErr = fmt.Errorf("column %q float32_vector element %d must be a number, got %s", colName, elemIdx, dataType.String())
			return
		}
		f, parseErr := strconv.ParseFloat(string(value), 64)
		if parseErr != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			elemErr = fmt.Errorf("column %q float32_vector element %d must be finite", colName, elemIdx)
			return
		}
		f32 := float32(f)
		if math.IsNaN(float64(f32)) || math.IsInf(float64(f32), 0) {
			elemErr = fmt.Errorf("column %q float32_vector element %d overflows float32", colName, elemIdx)
			return
		}
		vec = append(vec, f32)
		elemIdx++
	})
	if elemErr != nil {
		return RowValue{}, elemErr
	}
	if arrErr != nil {
		return RowValue{}, fmt.Errorf("column %q invalid float32_vector: %w", colName, arrErr)
	}
	if len(vec) == 0 {
		return RowValue{}, fmt.Errorf("column %q float32_vector cannot be empty", colName)
	}
	return RowFloat32Vector(vec), nil
}

func parseIngestBool(s string) (bool, bool) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "t", "true", "y", "yes", "on", "1":
		return true, true
	case "f", "false", "n", "no", "off", "0":
		return false, true
	default:
		return false, false
	}
}
