package collections

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

// TestBulkIngestPureColumnarIndexDBBloatBounded is a regression test for
// snissn/gomap#7257: during repeated pure-columnar (-omit-pk-index) IngestFiles
// commits while BeginBulkIngest() defers background index vacuum, index.db must
// recycle multi-chunk (>256-page) contiguous dependency-manifest extents so
// peak index.db size stays linearly bounded rather than growing quadratically.
func TestBulkIngestPureColumnarIndexDBBloatBounded(t *testing.T) {
	dir := t.TempDir()
	dbOpts := backenddb.Options{
		Dir:                        dir,
		CommandWAL:                 true,
		Durability:                 backenddb.DurabilityDurable,
		ResolvedProfile:            backenddb.ProfileCommandWALDurable,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
	}
	d, err := backenddb.Open(dbOpts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(d)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	const numCols = 32
	cols := make([]ColumnStoreColumn, 0, numCols)
	colNames := make([]string, 0, numCols)
	for i := 0; i < numCols; i++ {
		colName := fmt.Sprintf("c%02d", i)
		vt := ColumnStoreValueInt64
		if i%3 == 0 {
			vt = ColumnStoreValueString
		}
		cols = append(cols, ColumnStoreColumn{Name: colName, Path: colName, ValueType: vt})
		colNames = append(colNames, colName)
	}

	_, err = mgr.CreateCollection(&CollectionMeta{
		Name: "hits",
		Options: CollectionOptions{
			DocumentFormat:               DocumentFormatJSON,
			PrimaryLayout:                PrimaryLayoutColumnShredded,
			DisableIndexedWriteMemtables: true,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				OmitPrimaryKeyIndex:     true,
				Columns:                 cols,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				TypedColumnCompression:  TypedColumnCompressionMinLZ,
				ProfileSupport:          ColumnStoreProfileDurableOnly,
			},
		},
	})
	if err != nil {
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("hits")
	if err != nil {
		t.Fatalf("open collection: %v", err)
	}

	// 420 commits on 32 columns pushes V1 DependencyManifestV1 past the
	// 256-page freelistChunkSize cliff (~380 pages). Before #7257, index.db
	// grew quadratically (>150 MiB here, ~124 GiB at 15,440 ClickBench commits).
	const totalCommits = 420
	const batchRows = 8
	totalRows := totalCommits * batchRows
	tsvPath := filepath.Join(t.TempDir(), "hits.tsv")
	var sb strings.Builder
	for r := 0; r < totalRows; r++ {
		for c := 0; c < len(cols); c++ {
			if c > 0 {
				sb.WriteByte('\t')
			}
			if cols[c].ValueType == ColumnStoreValueString {
				fmt.Fprintf(&sb, "val_%d_%d", c, r%97)
			} else {
				fmt.Fprintf(&sb, "%d", r*17+c)
			}
		}
		sb.WriteByte('\n')
	}
	if err := os.WriteFile(tsvPath, []byte(sb.String()), 0o644); err != nil {
		t.Fatalf("write tsv: %v", err)
	}

	res, err := col.IngestFiles(context.Background(), []string{tsvPath}, IngestFilesOptions{
		Format:       IngestFilesFormatTSV,
		OnError:      IngestFilesOnErrorStop,
		Workers:      2,
		BatchSize:    batchRows,
		TSVColumns:   colNames,
		TSVHasHeader: false,
	})
	if err != nil {
		t.Fatalf("IngestFiles: %v", err)
	}
	if res.RowsInserted != int64(totalRows) {
		t.Fatalf("rows=%d want=%d", res.RowsInserted, totalRows)
	}

	indexInfo, err := os.Stat(filepath.Join(dir, "index.db"))
	if err != nil {
		t.Fatalf("stat index.db: %v", err)
	}
	stats := d.Stats()
	manifestPages, _ := strconv.ParseUint(stats["treedb.durable_root.manifest.pages"], 10, 64)
	totalPages, _ := strconv.ParseUint(stats["treedb.durable_root.total_pages"], 10, 64)
	t.Logf("v1_%d: index.db=%d bytes (%.2f MiB), total_pages=%d, manifest.pages=%d, free=%s, retired=%s",
		totalCommits, indexInfo.Size(), float64(indexInfo.Size())/(1024*1024), totalPages, manifestPages,
		stats["treedb.durable_root.freelist.free_count"], stats["treedb.durable_root.freelist.retired_count"])

	if manifestPages <= 256 {
		t.Fatalf("expected V1 manifest.pages > 256 to exercise multi-chunk reuse, got %d", manifestPages)
	}
	const maxIndexBytes = 24 << 20 // 24 MiB (vs >150 MiB pre-fix)
	if indexInfo.Size() > maxIndexBytes {
		t.Fatalf("index.db bloated to %d bytes (%.2f MiB, total_pages=%d), want <= %d bytes",
			indexInfo.Size(), float64(indexInfo.Size())/(1024*1024), totalPages, maxIndexBytes)
	}
}
