package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
)

type optionalBoolFlag struct {
	set bool
	val bool
}

func (f *optionalBoolFlag) String() string {
	if !f.set {
		return "auto"
	}
	return strconv.FormatBool(f.val)
}

func (f *optionalBoolFlag) Set(s string) error {
	v, err := strconv.ParseBool(s)
	if err != nil {
		return err
	}
	f.val = v
	f.set = true
	return nil
}

func (f *optionalBoolFlag) IsBoolFlag() bool { return true }

func (f *optionalBoolFlag) ptr() *bool {
	if !f.set {
		return nil
	}
	v := f.val
	return &v
}

type formatOverrideFlag struct {
	overrides map[string]collections.DocumentFormat
}

func (f *formatOverrideFlag) String() string {
	if len(f.overrides) == 0 {
		return ""
	}
	keys := make([]string, 0, len(f.overrides))
	for k := range f.overrides {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%s", k, f.overrides[k]))
	}
	return strings.Join(parts, ",")
}

func (f *formatOverrideFlag) Set(raw string) error {
	if f.overrides == nil {
		f.overrides = make(map[string]collections.DocumentFormat)
	}
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		col, fmtStr, ok := strings.Cut(item, "=")
		col = strings.TrimSpace(col)
		fmtStr = strings.TrimSpace(fmtStr)
		if !ok || col == "" || fmtStr == "" {
			return fmt.Errorf("expected col=format, got %q", item)
		}
		f.overrides[col] = collections.DocumentFormat(fmtStr)
	}
	return nil
}

func runCollectionsExportJSONL(dir string, args []string) {
	if err := execCollectionsExportJSONL(dir, args, os.Stdout, os.Stderr); err != nil {
		fatalf("collections-export-jsonl error: %v", err)
	}
}

func execCollectionsExportJSONL(dir string, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("collections-export-jsonl", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var outPath string
	fs.StringVar(&outPath, "out", "-", "Output JSONL path ('-' for stdout)")
	fs.StringVar(&outPath, "output", "-", "Alias for -out")
	compression := fs.String("compression", "none", "Stream compression: none|zstd|gzip")
	collectionsCSV := fs.String("collections", "", "Comma-separated collection names to export (empty = all)")
	bufferSize := fs.Int("buffer-size", 256*1024, "Buffered output size in bytes")
	rw := fs.Bool("rw", false, "Open read-write (needed only if WAL replay/recovery is required before export)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	var selectedCols []string
	if strings.TrimSpace(*collectionsCSV) != "" {
		for _, part := range strings.Split(*collectionsCSV, ",") {
			name := strings.TrimSpace(part)
			if name != "" {
				selectedCols = append(selectedCols, name)
			}
		}
	}

	backend, cleanup, err := treedb.OpenBackend(treedb.Options{
		Dir:      resolveTreeDBRootDir(dir),
		ReadOnly: !*rw,
	})
	if err != nil {
		return fmt.Errorf("open backend: %w", err)
	}
	defer func() { _ = cleanup() }()

	mgr := collections.NewCollectionManager(backend)

	var writer io.Writer = stdout
	var outFile *os.File
	if outPath != "-" {
		f, err := os.Create(outPath)
		if err != nil {
			return fmt.Errorf("create output %q: %w", outPath, err)
		}
		outFile = f
		writer = f
	}

	stats, exportErr := collections.ExportManagerJSONL(mgr, writer, collections.ExportJSONLOptions{
		Collections: selectedCols,
		Compression: collections.JSONLCompression(*compression),
		BufferSize:  *bufferSize,
	})
	if outFile != nil {
		if closeErr := outFile.Close(); closeErr != nil && exportErr == nil {
			exportErr = closeErr
		}
	}
	if exportErr != nil {
		return exportErr
	}

	fmt.Fprintf(
		stderr,
		"exported collections=%d documents=%d bytes=%d sha256=%s duration=%s\n",
		stats.Collections,
		stats.Documents,
		stats.BytesWritten,
		stats.SHA256,
		stats.Duration,
	)
	return nil
}

func runCollectionsImportJSONL(dir string, args []string) {
	if err := execCollectionsImportJSONL(dir, args, os.Stdin, os.Stdout, os.Stderr); err != nil {
		fatalf("collections-import-jsonl error: %v", err)
	}
}

func execCollectionsImportJSONL(dir string, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("collections-import-jsonl", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var inPath string
	fs.StringVar(&inPath, "in", "-", "Input JSONL path ('-' for stdin)")
	fs.StringVar(&inPath, "input", "-", "Alias for -in")
	compression := fs.String("compression", "", "Input compression override: auto(empty)|none|zstd|gzip")
	targetFormat := fs.String("target-format", "", "Target document format: json|template-v1|bson (empty = preserve source)")
	var formatOverrides formatOverrideFlag
	fs.Var(&formatOverrides, "format-override", "Per-collection format override col=fmt (repeatable or comma-separated)")
	var preserveBSON optionalBoolFlag
	fs.Var(&preserveBSON, "preserve-bson", "Keep BSON collections in BSON format when --target-format is set (default true)")
	var preserveTypedStorage optionalBoolFlag
	fs.Var(&preserveTypedStorage, "preserve-typed-storage", "Keep typed-storage collections on source format when --target-format=template-v1 (default true)")
	batchSize := fs.Int("batch-size", 2048, "Insert batch size per collection")
	allowOverwrite := fs.Bool("allow-overwrite", false, "Allow importing into existing non-empty target collections")
	var rebuildVectorIndexes optionalBoolFlag
	fs.Var(&rebuildVectorIndexes, "rebuild-vector-indexes", "Rebuild declared vector indexes after import (default true)")
	var flushAndCheckpoint optionalBoolFlag
	fs.Var(&flushAndCheckpoint, "flush-and-checkpoint", "Flush all collections and checkpoint storage before returning (default true)")
	commandWAL := fs.Bool("command-wal", false, "Enable CommandWAL when creating/opening target DB (required for typed-storage collections)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	var reader io.Reader = stdin
	if inPath != "-" {
		f, err := os.Open(inPath)
		if err != nil {
			return fmt.Errorf("open input %q: %w", inPath, err)
		}
		defer func() { _ = f.Close() }()
		reader = f
	}

	opts := treedb.Options{
		Dir:        resolveTreeDBRootDir(dir),
		ReadOnly:   false,
		CommandWAL: *commandWAL,
	}
	backend, cleanup, err := treedb.OpenBackend(opts)
	if err != nil {
		return fmt.Errorf("open backend: %w", err)
	}
	defer func() { _ = cleanup() }()

	mgr := collections.NewCollectionManager(backend)
	stats, err := collections.ImportManagerJSONL(mgr, reader, collections.ImportJSONLOptions{
		TargetDocumentFormat:      collections.DocumentFormat(*targetFormat),
		CollectionFormatOverrides: formatOverrides.overrides,
		PreserveBSON:              preserveBSON.ptr(),
		PreserveTypedStorage:      preserveTypedStorage.ptr(),
		Compression:               collections.JSONLCompression(*compression),
		BatchSize:                 *batchSize,
		AllowOverwrite:            *allowOverwrite,
		RebuildVectorIndexes:      rebuildVectorIndexes.ptr(),
		FlushAndCheckpoint:        flushAndCheckpoint.ptr(),
	})
	if err != nil {
		return err
	}

	fmt.Fprintf(
		stdout,
		"imported collections=%d documents=%d bytes=%d sha256=%s duration=%s\n",
		stats.Collections,
		stats.Documents,
		stats.BytesRead,
		stats.SHA256,
		stats.Duration,
	)
	return nil
}
