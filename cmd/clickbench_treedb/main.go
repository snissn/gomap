package main

import (
	"context"
	stdsql "database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

type runConfig struct {
	DataPatterns  string
	DBDir         string
	Engine        string
	HybridColumns string
	Profile       string
	Compression   string
	Workers       int
	BatchSize     int
	TargetBatchMB int
	MaxMemoryGB   int
	SkipLoad      bool
	Queries       string
	Tries         int
	Explain       bool
	Progress      bool
	QueryTimeout  time.Duration
	OutPath       string
}

type queryResult struct {
	Index      int       `json:"index"`
	Name       string    `json:"name"`
	SQL        string    `json:"sql"`
	Status     string    `json:"status"`
	Error      string    `json:"error,omitempty"`
	ResultRows int       `json:"result_rows"`
	TimesSec   []float64 `json:"times_sec,omitempty"`
	FirstSec   float64   `json:"first_sec,omitempty"`
	BestSec    float64   `json:"best_sec,omitempty"`
	MedianSec  float64   `json:"median_sec,omitempty"`
	Explain    []string  `json:"explain,omitempty"`
}

type benchReport struct {
	GeneratedAt            string        `json:"generated_at"`
	DBDir                  string        `json:"db_dir"`
	Engine                 string        `json:"engine,omitempty"`
	HybridColumns          []string      `json:"hybrid_columns,omitempty"`
	Profile                string        `json:"profile"`
	Compression            string        `json:"compression"`
	EffectiveWorkers       int           `json:"effective_workers,omitempty"`
	EffectiveBatchSize     int           `json:"effective_batch_size,omitempty"`
	EffectiveTargetBatchMB int           `json:"effective_target_batch_mb,omitempty"`
	RowsInserted           int64         `json:"rows_inserted,omitempty"`
	RowsSkipped            int64         `json:"rows_skipped,omitempty"`
	FilesProcessed         int           `json:"files_processed,omitempty"`
	LoadSeconds            float64       `json:"load_seconds,omitempty"`
	CheckpointSeconds      float64       `json:"checkpoint_seconds,omitempty"`
	DiskTotalBytes         int64         `json:"disk_total_bytes"`
	DiskWALExclBytes       int64         `json:"disk_wal_excl_bytes"`
	QueriesPassed          int           `json:"queries_passed"`
	QueriesFailed          int           `json:"queries_failed"`
	Queries                []queryResult `json:"queries"`
}

func main() {
	var cfg runConfig
	flag.StringVar(&cfg.DataPatterns, "data", "", "Comma-separated paths or globs to ClickBench hits TSV/JSON files (e.g. hits.tsv.gz or hits_*.tsv.gz)")
	flag.StringVar(&cfg.DBDir, "db-dir", "/tmp/clickbench_treedb", "TreeDB database directory")
	flag.StringVar(&cfg.Engine, "engine", "row", "Table engine: row, column, column_shredded, or hybrid")
	flag.StringVar(&cfg.HybridColumns, "hybrid-columns", "auto", "Projected sidecar columns for -engine hybrid: 'auto' (all ClickBench query-referenced columns), 'all', or comma-separated column names")
	flag.StringVar(&cfg.Profile, "profile", "fast", "TreeDB profile: fast or durable")
	flag.StringVar(&cfg.Compression, "compression", "minlz", "Value-log compression: minlz, zstd, or auto")
	flag.IntVar(&cfg.Workers, "workers", runtime.GOMAXPROCS(0), "Parallel IngestFiles workers")
	flag.IntVar(&cfg.BatchSize, "batch-size", 256000, "Target rows per ingest batch")
	flag.IntVar(&cfg.TargetBatchMB, "target-batch-mb", 64, "Soft byte limit per ingest batch in MiB")
	flag.IntVar(&cfg.MaxMemoryGB, "max-memory-gb", 16, "SQL query memory limit in GiB")
	flag.BoolVar(&cfg.SkipLoad, "skip-load", false, "Skip DDL/load and run queries against existing -db-dir")
	flag.StringVar(&cfg.Queries, "queries", "all", "Comma-separated query indices (0-42) or 'all'")
	flag.IntVar(&cfg.Tries, "tries", 3, "Number of timed executions per query")
	flag.BoolVar(&cfg.Explain, "explain", false, "Capture EXPLAIN output for each query")
	flag.BoolVar(&cfg.Progress, "progress", false, "Print live open and per-query progress to stdout")
	flag.DurationVar(&cfg.QueryTimeout, "query-timeout", 0, "Optional per-query execution timeout (e.g. 30s)")
	flag.StringVar(&cfg.OutPath, "out", "", "Optional path to write JSON benchmark report")
	flag.Parse()

	report, err := runClickBench(context.Background(), cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "clickbench_treedb: %v\n", err)
		os.Exit(1)
	}
	if cfg.OutPath != "" {
		b, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			fmt.Fprintf(os.Stderr, "clickbench_treedb: marshal report: %v\n", err)
			os.Exit(1)
		}
		if err := os.WriteFile(cfg.OutPath, b, 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "clickbench_treedb: write report: %v\n", err)
			os.Exit(1)
		}
	}
	fmt.Printf("CLICKBENCH_SUMMARY: passed=%d/%d failed=%d load=%.2fs disk_wal_excl=%.2f GiB\n",
		report.QueriesPassed, len(report.Queries), report.QueriesFailed,
		report.LoadSeconds, float64(report.DiskWALExclBytes)/(1024*1024*1024))
}

func openClickBenchBackend(cfg runConfig) (*treedb.DB, *collections.CollectionManager, *stdsql.DB, func() error, error) {
	prof := treedb.ProfileFast
	if strings.EqualFold(strings.TrimSpace(cfg.Profile), "durable") {
		prof = treedb.ProfileDurable
	}
	opts := treedb.OptionsFor(prof, cfg.DBDir)
	opts.ValueLog.PointerThreshold = 128
	switch strings.ToLower(strings.TrimSpace(cfg.Compression)) {
	case "minlz":
		opts.ValueLog.Compression = treedb.ValueLogCompressionBlock
		opts.ValueLog.BlockCodec = treedb.ValueLogBlockMinLZ
	case "zstd":
		opts.ValueLog.Compression = treedb.ValueLogCompressionBlock
		opts.ValueLog.BlockCodec = treedb.ValueLogBlockZSTD
	default:
		opts.ValueLog.Compression = treedb.ValueLogCompressionAuto
	}
	backend, closeBackend, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("open backend: %w", err)
	}
	mgr := collections.NewCollectionManager(backend)
	memBytes := int64(cfg.MaxMemoryGB) << 30
	if memBytes <= 0 {
		memBytes = 16 << 30
	}
	sqlDB := tdbsql.OpenDB(mgr,
		tdbsql.WithMaxScanDocs(1<<40),
		tdbsql.WithMaxMemoryBytes(memBytes),
	)
	cleanup := func() error {
		var firstErr error
		if err := sqlDB.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		if err := mgr.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		if err := closeBackend(); err != nil && firstErr == nil {
			firstErr = err
		}
		return firstErr
	}
	return nil, mgr, sqlDB, cleanup, nil
}

// effectiveIngestConfig bounds Workers, BatchSize, and TargetBatchMB for wide
// column and hybrid tables proportionally to the projected column count so peak
// RSS stays bounded (<= 8-12 GiB on 29-32 GiB hosts) instead of multiplying
// 16 workers x 256k rows x 105 columns into >24 GiB of in-flight buffers.
func effectiveIngestConfig(cfg runConfig, columnCount int) (workers, batchSize, targetBatchMB int) {
	workers = cfg.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	batchSize = cfg.BatchSize
	if batchSize <= 0 {
		batchSize = 256000
	}
	targetBatchMB = cfg.TargetBatchMB
	if targetBatchMB <= 0 {
		targetBatchMB = 64
	}

	eng := strings.ToLower(strings.TrimSpace(cfg.Engine))
	switch eng {
	case "column", "column_shredded", "hybrid":
	default:
		return workers, batchSize, targetBatchMB
	}

	cols := columnCount
	if cols <= 0 {
		cols = len(clickbenchColumnNames)
	}
	effectiveCols := cols
	if eng == "hybrid" {
		// Hybrid tables maintain both the 105-column RowSchema ingest buffers
		// and `cols` typed column sidecars.
		effectiveCols = cols + 16
	}

	maxBatchSize := 680_000 / effectiveCols
	if maxBatchSize < 4096 {
		maxBatchSize = 4096
	}
	if maxBatchSize > 32768 {
		maxBatchSize = 32768
	}

	maxTargetBatchMB := (32 * 16) / effectiveCols
	if maxTargetBatchMB < 8 {
		maxTargetBatchMB = 8
	}
	if maxTargetBatchMB > 16 {
		maxTargetBatchMB = 16
	}

	maxWorkers := 6
	if effectiveCols >= 32 {
		maxWorkers = 4
	}

	if workers > maxWorkers {
		workers = maxWorkers
	}
	if batchSize > maxBatchSize {
		batchSize = maxBatchSize
	}
	if targetBatchMB > maxTargetBatchMB {
		targetBatchMB = maxTargetBatchMB
	}
	return workers, batchSize, targetBatchMB
}

func runClickBench(ctx context.Context, cfg runConfig) (benchReport, error) {
	eng := strings.ToLower(strings.TrimSpace(cfg.Engine))
	if eng == "" {
		eng = "row"
	}
	if (eng == "column" || eng == "column_shredded" || eng == "hybrid") && strings.EqualFold(strings.TrimSpace(cfg.Profile), "fast") {
		cfg.Profile = "durable"
	}
	rep := benchReport{
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		DBDir:       cfg.DBDir,
		Engine:      eng,
		Profile:     cfg.Profile,
		Compression: cfg.Compression,
	}
	if err := os.MkdirAll(cfg.DBDir, 0o755); err != nil {
		return rep, fmt.Errorf("mkdir db-dir: %w", err)
	}
	tOpen := time.Now()
	_, mgr, sqlDB, cleanup, err := openClickBenchBackend(cfg)
	if err != nil {
		return rep, err
	}
	if cfg.Progress {
		fmt.Printf("OPEN_ELAPSED: %.3fs\n", time.Since(tOpen).Seconds())
	}
	defer func() { _ = cleanup() }()

	if !cfg.SkipLoad {
		if strings.TrimSpace(cfg.DataPatterns) == "" {
			return rep, fmt.Errorf("-data is required unless -skip-load is set")
		}
		ddl, ddlErr := clickbenchCreateTableDDL(cfg.Engine, cfg.HybridColumns)
		if ddlErr != nil {
			return rep, ddlErr
		}
		projectedColCount := len(clickbenchColumnNames)
		if eng == "hybrid" {
			hybridCols, colErr := resolveHybridColumns(cfg.HybridColumns)
			if colErr != nil {
				return rep, colErr
			}
			if len(hybridCols) > 0 {
				rep.HybridColumns = hybridCols
				projectedColCount = len(hybridCols)
			} else {
				rep.HybridColumns = append([]string(nil), clickbenchColumnNames...)
				projectedColCount = len(clickbenchColumnNames)
			}
		}
		if _, err := sqlDB.ExecContext(ctx, ddl); err != nil {
			return rep, fmt.Errorf("create hits table: %w", err)
		}
		col, err := mgr.OpenCollection("hits")
		if err != nil {
			return rep, fmt.Errorf("open hits collection: %w", err)
		}
		rawPatterns := strings.Split(cfg.DataPatterns, ",")
		patterns := make([]string, 0, len(rawPatterns))
		for _, p := range rawPatterns {
			if s := strings.TrimSpace(p); s != "" {
				patterns = append(patterns, s)
			}
		}
		workers, batchSize, targetBatchMB := effectiveIngestConfig(cfg, projectedColCount)
		rep.EffectiveWorkers = workers
		rep.EffectiveBatchSize = batchSize
		rep.EffectiveTargetBatchMB = targetBatchMB
		t0 := time.Now()
		res, err := col.IngestFiles(ctx, patterns, collections.IngestFilesOptions{
			Format:           collections.IngestFilesFormatAuto,
			OnError:          collections.IngestFilesOnErrorStop,
			Workers:          workers,
			BatchSize:        batchSize,
			TargetBatchBytes: int64(targetBatchMB) << 20,
			TSVColumns:       clickbenchColumnNames,
			TSVHasHeader:     false,
		})
		if err != nil {
			return rep, fmt.Errorf("ingest hits files: %w", err)
		}
		rep.RowsInserted = res.RowsInserted
		rep.RowsSkipped = res.RowsSkipped
		rep.FilesProcessed = res.FilesProcessed
		rep.LoadSeconds = time.Since(t0).Seconds()

	} else {
		col, err := mgr.OpenCollection("hits")
		if err != nil {
			return rep, fmt.Errorf("open hits collection: %w", err)
		}
		summary := col.StorageLayoutSummary()
		if summary.Engine != "" {
			rep.Engine = string(summary.Engine)
		}
		if summary.Engine == collections.EngineHybrid {
			meta := col.Meta()
			var cols []collections.ColumnStoreColumn
			if meta.Options.ColumnSidecars != nil && len(meta.Options.ColumnSidecars.Columns) > 0 {
				cols = meta.Options.ColumnSidecars.Columns
			} else if meta.Options.ColumnStore != nil && len(meta.Options.ColumnStore.Columns) > 0 {
				cols = meta.Options.ColumnStore.Columns
			}
			if len(cols) > 0 {
				names := make([]string, 0, len(cols))
				for _, c := range cols {
					if c.Name != "" {
						names = append(names, c.Name)
					}
				}
				rep.HybridColumns = names
			}
		}
	}

	totalBytes, walExclBytes, err := dirSizeBytes(cfg.DBDir)
	if err != nil {
		return rep, fmt.Errorf("measure db size: %w", err)
	}
	rep.DiskTotalBytes = totalBytes
	rep.DiskWALExclBytes = walExclBytes

	indices, err := parseQueryIndices(cfg.Queries)
	if err != nil {
		return rep, err
	}
	tries := cfg.Tries
	if tries < 1 {
		tries = 1
	}

	for _, idx := range indices {
		qSQL := clickbenchQueries[idx]
		qr := queryResult{
			Index: idx,
			Name:  fmt.Sprintf("Q%d", idx),
			SQL:   qSQL,
		}
		if cfg.Explain {
			expLines, expErr := runExplain(ctx, sqlDB, qSQL)
			if expErr != nil {
				qr.Status = "error"
				qr.Error = fmt.Sprintf("explain: %v", expErr)
				rep.QueriesFailed++
				rep.Queries = append(rep.Queries, qr)
				continue
			}
			qr.Explain = expLines
		}
		times := make([]float64, 0, tries)
		var qErr error
		var rowCount int
		for attempt := 0; attempt < tries; attempt++ {
			t0 := time.Now()
			qctx := ctx
			var cancel context.CancelFunc
			if cfg.QueryTimeout > 0 {
				qctx, cancel = context.WithTimeout(ctx, cfg.QueryTimeout)
			}
			n, err := execCountRows(qctx, sqlDB, qSQL)
			if cancel != nil {
				cancel()
			}
			elapsed := time.Since(t0).Seconds()
			if err != nil {
				qErr = err
				break
			}
			rowCount = n
			times = append(times, elapsed)
		}
		if qErr != nil {
			qr.Status = "error"
			qr.Error = qErr.Error()
			rep.QueriesFailed++
		} else {
			qr.Status = "ok"
			qr.ResultRows = rowCount
			qr.TimesSec = times
			qr.FirstSec = times[0]
			sorted := append([]float64(nil), times...)
			sort.Float64s(sorted)
			qr.BestSec = sorted[0]
			qr.MedianSec = sorted[len(sorted)/2]
			rep.QueriesPassed++
		}
		rep.Queries = append(rep.Queries, qr)
		if cfg.Progress {
			expSummary := ""
			if len(qr.Explain) > 0 {
				expSummary = strings.Join(qr.Explain, " ; ")
				if len(expSummary) > 160 {
					expSummary = expSummary[:160] + "..."
				}
			}
			fmt.Printf("[%s] status=%s best=%.3fs rows=%d err=%q explain=%s\n", qr.Name, qr.Status, qr.BestSec, qr.ResultRows, qr.Error, expSummary)
		}
	}

	return rep, nil
}

func runExplain(ctx context.Context, db *stdsql.DB, q string) ([]string, error) {
	rows, err := db.QueryContext(ctx, "EXPLAIN "+q)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	var lines []string
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		parts := make([]string, len(cols))
		for i, col := range cols {
			parts[i] = fmt.Sprintf("%s=%v", col, vals[i])
		}
		lines = append(lines, strings.Join(parts, " | "))
	}
	return lines, rows.Err()
}

func execCountRows(ctx context.Context, db *stdsql.DB, q string) (int, error) {
	rows, err := db.QueryContext(ctx, q)
	if err != nil {
		return 0, err
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		return 0, err
	}
	dest := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range dest {
		ptrs[i] = &dest[i]
	}
	count := 0
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return 0, err
		}
		count++
	}
	return count, rows.Err()
}

func parseQueryIndices(spec string) ([]int, error) {
	s := strings.TrimSpace(spec)
	if s == "" || strings.EqualFold(s, "all") {
		out := make([]int, len(clickbenchQueries))
		for i := range out {
			out[i] = i
		}
		return out, nil
	}
	parts := strings.Split(s, ",")
	out := make([]int, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(strings.TrimPrefix(strings.ToUpper(p), "Q"))
		if p == "" {
			continue
		}
		idx, err := strconv.Atoi(p)
		if err != nil || idx < 0 || idx >= len(clickbenchQueries) {
			return nil, fmt.Errorf("invalid query index %q (must be 0..%d)", p, len(clickbenchQueries)-1)
		}
		out = append(out, idx)
	}
	return out, nil
}

func dirSizeBytes(root string) (total int64, walExcl int64, err error) {
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		info, statErr := d.Info()
		if statErr != nil {
			return statErr
		}
		sz := info.Size()
		total += sz
		rel, _ := filepath.Rel(root, path)
		if rel != "wal" && !strings.HasPrefix(rel, "wal"+string(os.PathSeparator)) {
			walExcl += sz
		}
		return nil
	})
	return total, walExcl, err
}
