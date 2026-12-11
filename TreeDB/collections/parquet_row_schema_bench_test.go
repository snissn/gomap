package collections

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"
	"weak"

	"github.com/parquet-go/parquet-go"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

type parquetRowSchemaBenchRecord struct {
	ID        string  `parquet:"id"`
	TS        int64   `parquet:"ts"`
	Severity  int32   `parquet:"severity"`
	Service   string  `parquet:"service"`
	Host      string  `parquet:"host"`
	LatencyMS float64 `parquet:"latency_ms"`
	OK        bool    `parquet:"ok"`
	Body      string  `parquet:"body"`
}

func parquetRowSchemaBenchSchema(orderedPK bool) *RowSchema {
	return &RowSchema{
		OrderedPrimaryKeyIDs: orderedPK,
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColString, PrimaryKey: true},
			{Name: "ts", Type: RowColInt64},
			{Name: "severity", Type: RowColInt64},
			{Name: "service", Type: RowColString},
			{Name: "host", Type: RowColString},
			{Name: "latency_ms", Type: RowColFloat64},
			{Name: "ok", Type: RowColBool},
			{Name: "body", Type: RowColString},
		},
	}
}

func writeParquetRowSchemaDataset(
	tb testing.TB,
	dir string,
	numFiles int,
	rowGroupsPerFile int,
	rowsPerGroup int,
) ([]string, int64) {
	tb.Helper()
	services := []string{"api-gateway", "auth-service", "billing", "search-engine", "checkout", "inventory", "metrics", "edge-proxy"}
	hosts := []string{"node-01", "node-02", "node-03", "node-04", "node-05", "node-06", "node-07", "node-08"}
	baseNS := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC).UnixNano()

	paths := make([]string, 0, numFiles)
	var totalBytes int64
	rowSeq := 0
	batch := make([]parquetRowSchemaBenchRecord, rowsPerGroup)
	for fIdx := 0; fIdx < numFiles; fIdx++ {
		p := filepath.Join(dir, fmt.Sprintf("events_%02d.parquet", fIdx))
		f, err := os.Create(p)
		if err != nil {
			tb.Fatal(err)
		}
		w := parquet.NewGenericWriter[parquetRowSchemaBenchRecord](f)
		for rg := 0; rg < rowGroupsPerFile; rg++ {
			for i := 0; i < rowsPerGroup; i++ {
				id := fmt.Sprintf("evt-%07d", rowSeq)
				svc := services[rowSeq%len(services)]
				host := hosts[(rowSeq/3)%len(hosts)]
				batch[i] = parquetRowSchemaBenchRecord{
					ID:        id,
					TS:        baseNS + int64(rowSeq)*1_000_000,
					Severity:  int32(9 + (rowSeq % 4)),
					Service:   svc,
					Host:      host,
					LatencyMS: float64(rowSeq%500) * 0.25,
					OK:        rowSeq%5 != 0,
					Body:      fmt.Sprintf("request=%s service=%s host=%s status=ok", id, svc, host),
				}
				rowSeq++
			}
			if _, err := w.Write(batch); err != nil {
				tb.Fatal(err)
			}
			if err := w.Flush(); err != nil {
				tb.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			tb.Fatal(err)
		}
		if err := f.Close(); err != nil {
			tb.Fatal(err)
		}
		fi, err := os.Stat(p)
		if err != nil {
			tb.Fatal(err)
		}
		totalBytes += fi.Size()
		paths = append(paths, p)
	}
	return paths, totalBytes
}

func openParquetRowSchemaTestDB(tb testing.TB, dir string, enableCommandWAL bool) (*backenddb.DB, *CollectionManager) {
	tb.Helper()
	if enableCommandWAL {
		if _, err := os.Stat(filepath.Join(dir, "format.json")); errors.Is(err, os.ErrNotExist) {
			if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
				RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
			}); err != nil {
				tb.Fatal(err)
			}
		}
	}
	durability := backenddb.DurabilityWALOffRelaxed
	if enableCommandWAL {
		durability = backenddb.DurabilityDurable
	}
	d, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: durability,
	})
	if err != nil {
		tb.Fatal(err)
	}
	return d, NewCollectionManager(d)
}

func TestParquetRowSchema_StringArenaReclaimableAndRewind(t *testing.T) {
	arena := newParquetStringArena()

	// 1. Allocate strings across multiple chunks and verify earlier chunks are
	// never reallocated or mutated.
	s1 := arena.copyBytes([]byte("first-string-value"))
	p1 := unsafe.StringData(s1)
	wp1 := weak.Make(p1)

	big := bytes.Repeat([]byte("A"), ingestParquetStringArenaMinChunk)
	sBig := arena.copyBytes(big)
	if len(arena.chunks) < 2 {
		t.Fatalf("expected chunk spill across >=2 chunks, got %d", len(arena.chunks))
	}
	if unsafe.StringData(s1) != p1 || s1 != "first-string-value" {
		t.Fatalf("earlier string corrupted or moved after chunk spill: %q", s1)
	}
	if len(sBig) != len(big) || sBig[0] != 'A' || sBig[len(sBig)-1] != 'A' {
		t.Fatalf("spilled string content mismatch")
	}

	// 2. Simulate a failing row under OnError=ignore that spills into a new chunk;
	// rewind must drop the spilled chunk so GC reclaims it immediately while
	// leaving earlier accepted strings untouched.
	mark := arena.mark()
	badPayload := bytes.Repeat([]byte("Z"), ingestParquetStringArenaMaxChunk+1024)
	sBad := arena.copyBytes(badPayload)
	wpBad := weak.Make(unsafe.StringData(sBad))
	sBad = ""
	arena.rewind(mark)
	if len(arena.chunks) != mark.chunkIdx+1 || len(arena.chunks[mark.chunkIdx]) != mark.offset {
		t.Fatalf("rewind failed: chunks=%d want=%d, off=%d want=%d", len(arena.chunks), mark.chunkIdx+1, len(arena.chunks[mark.chunkIdx]), mark.offset)
	}
	runtime.GC()
	runtime.GC()
	if wpBad.Value() != nil {
		t.Fatal("rewind failed to release spilled chunk from dropped row")
	}
	if s1 != "first-string-value" {
		t.Fatalf("accepted string corrupted after rewind: %q", s1)
	}

	// 3. Rotate after flush must detach all backing chunks so flushed strings are
	// immediately GC-reclaimable once batch references are dropped.
	s1 = ""
	sBig = ""
	p1 = nil
	arena.rotateAfterFlush()
	if arena.chunks != nil || arena.batchBytes != 0 {
		t.Fatalf("rotateAfterFlush did not detach chunks: chunks=%d batchBytes=%d", len(arena.chunks), arena.batchBytes)
	}
	sNext := arena.copyBytes([]byte("next-batch-string"))
	runtime.GC()
	runtime.GC()
	runtime.KeepAlive(&arena)
	runtime.KeepAlive(sNext)
	if wp1.Value() != nil {
		t.Fatal("rotateAfterFlush failed to release flushed batch string chunk")
	}
	if sNext != "next-batch-string" {
		t.Fatalf("next batch string mismatch: %q", sNext)
	}
}

func TestParquetRowSchema_FreshCollectionBootstrapAndActivation(t *testing.T) {
	t.Run("MultiRG_FreshCollection", func(t *testing.T) {
		dataDir := t.TempDir()
		paths, _ := writeParquetRowSchemaDataset(t, dataDir, 4, 2, 1000)

		dbDir := t.TempDir()
		d, mgr := openParquetRowSchemaTestDB(t, dbDir, true)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()

		opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{
			RowSchema: parquetRowSchemaBenchSchema(true),
		})
		if err != nil {
			t.Fatal(err)
		}
		col := ingestFilesCreateCollection(t, mgr, "events_fresh", opts)
		if col.rowTemplateID.Load() != 0 {
			t.Fatalf("expected fresh collection rowTemplateID==0, got %d", col.rowTemplateID.Load())
		}

		beforeBatches := ingestRowSchemaTestPrebuiltBatches.Load()
		beforeRows := ingestRowSchemaTestPrebuiltRows.Load()

		res, err := col.IngestFiles(context.Background(), paths, IngestFilesOptions{
			Format:  IngestFilesFormatParquet,
			Workers: 4,
		})
		if err != nil {
			t.Fatalf("IngestFiles: %v", err)
		}
		if res.RowsInserted != 8000 {
			t.Fatalf("RowsInserted=%d, want 8000", res.RowsInserted)
		}
		if col.rowTemplateID.Load() == 0 {
			t.Fatal("expected rowTemplateID to be learned after ingest")
		}
		gotBatches := ingestRowSchemaTestPrebuiltBatches.Load() - beforeBatches
		gotRows := ingestRowSchemaTestPrebuiltRows.Load() - beforeRows
		if gotBatches == 0 || gotRows < 7000 {
			t.Fatalf("expected worker TD1D pre-encoding to activate after fresh bootstrap, got batches=%d rows=%d", gotBatches, gotRows)
		}

		// Verify GetRow parity across start, middle, and end rows.
		for _, idx := range []int{0, 1, 255, 256, 3999, 7999} {
			id := fmt.Sprintf("evt-%07d", idx)
			row, found, err := col.GetRow([]byte(id), nil)
			if err != nil || !found {
				t.Fatalf("GetRow(%s): found=%v err=%v", id, found, err)
			}
			if row[0].String != id || row[2].Int64 != int64(9+(idx%4)) || row[6].Bool != (idx%5 != 0) {
				t.Fatalf("GetRow(%s) mismatch: %+v", id, row)
			}
		}
	})

	t.Run("SmallBatches_SingleWorkerBootstrap", func(t *testing.T) {
		dataDir := t.TempDir()
		paths, _ := writeParquetRowSchemaDataset(t, dataDir, 1, 1, 60)

		dbDir := t.TempDir()
		d, mgr := openParquetRowSchemaTestDB(t, dbDir, true)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()

		opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{
			RowSchema: parquetRowSchemaBenchSchema(false),
		})
		if err != nil {
			t.Fatal(err)
		}
		col := ingestFilesCreateCollection(t, mgr, "events_small", opts)

		beforeBatches := ingestRowSchemaTestPrebuiltBatches.Load()
		beforeRows := ingestRowSchemaTestPrebuiltRows.Load()

		res, err := col.IngestFiles(context.Background(), paths, IngestFilesOptions{
			Format:    IngestFilesFormatParquet,
			Workers:   1,
			BatchSize: 15,
		})
		if err != nil {
			t.Fatalf("IngestFiles: %v", err)
		}
		if res.RowsInserted != 60 {
			t.Fatalf("RowsInserted=%d, want 60", res.RowsInserted)
		}
		gotBatches := ingestRowSchemaTestPrebuiltBatches.Load() - beforeBatches
		gotRows := ingestRowSchemaTestPrebuiltRows.Load() - beforeRows
		if gotBatches != 3 || gotRows != 45 {
			t.Fatalf("expected 3 prebuilt batches / 45 prebuilt rows after 15-row bootstrap, got batches=%d rows=%d", gotBatches, gotRows)
		}
	})

	t.Run("ReopenedColdCacheWarmsTemplateImmediately", func(t *testing.T) {
		dataDir := t.TempDir()
		seedPaths, _ := writeParquetRowSchemaDataset(t, dataDir, 1, 1, 10)

		dbDir := t.TempDir()
		d, mgr := openParquetRowSchemaTestDB(t, dbDir, true)
		opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{
			RowSchema: parquetRowSchemaBenchSchema(true),
		})
		if err != nil {
			t.Fatal(err)
		}
		col := ingestFilesCreateCollection(t, mgr, "events_reopen_warm", opts)
		if _, err := col.IngestFiles(context.Background(), seedPaths, IngestFilesOptions{
			Format:  IngestFilesFormatParquet,
			Workers: 1,
		}); err != nil {
			t.Fatalf("seed IngestFiles: %v", err)
		}
		if err := mgr.Close(); err != nil {
			t.Fatal(err)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}

		// Reopen fresh handle (in-memory rowTemplateID == 0, template on disk).
		d2, mgr2 := openParquetRowSchemaTestDB(t, dbDir, true)
		defer func() {
			_ = mgr2.Close()
			_ = d2.Close()
		}()
		col2, err := mgr2.OpenCollection("events_reopen_warm")
		if err != nil {
			t.Fatal(err)
		}
		if col2.rowTemplateID.Load() != 0 {
			t.Fatalf("expected cold reopened handle rowTemplateID==0 before ingest, got %d", col2.rowTemplateID.Load())
		}

		// Write second parquet file with disjoint IDs.
		p2 := filepath.Join(t.TempDir(), "more.parquet")
		f, err := os.Create(p2)
		if err != nil {
			t.Fatal(err)
		}
		w := parquet.NewGenericWriter[parquetRowSchemaBenchRecord](f)
		recs := make([]parquetRowSchemaBenchRecord, 50)
		for i := range recs {
			recs[i] = parquetRowSchemaBenchRecord{
				ID:        fmt.Sprintf("reopen-%04d", i),
				TS:        int64(i),
				Severity:  10,
				Service:   "svc",
				Host:      "host",
				LatencyMS: 1.5,
				OK:        true,
				Body:      "hello",
			}
		}
		if _, err := w.Write(recs); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		_ = f.Close()

		beforeRows := ingestRowSchemaTestPrebuiltRows.Load()
		res, err := col2.IngestFiles(context.Background(), []string{p2}, IngestFilesOptions{
			Format:  IngestFilesFormatParquet,
			Workers: 2,
		})
		if err != nil {
			t.Fatalf("reopened IngestFiles: %v", err)
		}
		if res.RowsInserted != 50 {
			t.Fatalf("RowsInserted=%d, want 50", res.RowsInserted)
		}
		if got := ingestRowSchemaTestPrebuiltRows.Load() - beforeRows; got != 50 {
			t.Fatalf("expected 100%% (50/50) prebuilt rows on reopened collection, got %d", got)
		}
	})
}

func TestParquetRowSchema_DuplicateIDAndOrderedPK(t *testing.T) {
	t.Run("DuplicateID_ColdAndPrebuiltAndCrossBatch", func(t *testing.T) {
		dbDir := t.TempDir()
		d, mgr := openParquetRowSchemaTestDB(t, dbDir, true)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()
		opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{
			RowSchema: parquetRowSchemaBenchSchema(true),
		})
		if err != nil {
			t.Fatal(err)
		}
		col := ingestFilesCreateCollection(t, mgr, "events_dup", opts)

		writeDup := func(name string, ids []string) string {
			p := filepath.Join(t.TempDir(), name)
			f, err := os.Create(p)
			if err != nil {
				t.Fatal(err)
			}
			w := parquet.NewGenericWriter[parquetRowSchemaBenchRecord](f)
			recs := make([]parquetRowSchemaBenchRecord, len(ids))
			for i, id := range ids {
				recs[i] = parquetRowSchemaBenchRecord{
					ID:        id,
					TS:        int64(i),
					Severity:  9,
					Service:   "svc",
					Host:      "host",
					LatencyMS: 0.5,
					OK:        true,
					Body:      "msg-" + id,
				}
			}
			if _, err := w.Write(recs); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			_ = f.Close()
			return p
		}

		// 1. Fresh-collection 2-row intra-batch duplicate must fail with ErrDuplicateDocumentID.
		pColdDup := writeDup("cold_dup.parquet", []string{"dup-a", "dup-a"})
		if _, err := col.IngestFiles(context.Background(), []string{pColdDup}, IngestFilesOptions{
			Format:  IngestFilesFormatParquet,
			Workers: 1,
		}); !errors.Is(err, ErrDuplicateDocumentID) {
			t.Fatalf("cold intra-batch duplicate got %v, want ErrDuplicateDocumentID", err)
		}

		// Seed 1 valid row so rowTemplateID is warm for prebuilt duplicate check.
		pSeed := writeDup("seed.parquet", []string{"seed-1"})
		if _, err := col.IngestFiles(context.Background(), []string{pSeed}, IngestFilesOptions{
			Format:  IngestFilesFormatParquet,
			Workers: 1,
		}); err != nil {
			t.Fatalf("seed ingest: %v", err)
		}

		// 2. Warm prebuilt intra-batch duplicate must fail with ErrDuplicateDocumentID.
		pWarmDup := writeDup("warm_dup.parquet", []string{"k2", "k1", "k3", "k1"})
		if _, err := col.IngestFiles(context.Background(), []string{pWarmDup}, IngestFilesOptions{
			Format:  IngestFilesFormatParquet,
			Workers: 1,
		}); !errors.Is(err, ErrDuplicateDocumentID) {
			t.Fatalf("warm prebuilt intra-batch duplicate got %v, want ErrDuplicateDocumentID", err)
		}

		// 3. Cross-batch duplicate against existing persisted key must fail with ErrDocumentExists.
		pExists := writeDup("exists.parquet", []string{"seed-1", "brand-new"})
		if _, err := col.IngestFiles(context.Background(), []string{pExists}, IngestFilesOptions{
			Format:  IngestFilesFormatParquet,
			Workers: 1,
		}); !errors.Is(err, ErrDocumentExists) {
			t.Fatalf("cross-batch duplicate got %v, want ErrDocumentExists", err)
		}
	})

	t.Run("OrderedPrimaryKeyIDs_Int64Ordering", func(t *testing.T) {
		type intPKRow struct {
			Key  int64  `parquet:"k"`
			Name string `parquet:"name"`
		}
		p := filepath.Join(t.TempDir(), "int_pk.parquet")
		f, err := os.Create(p)
		if err != nil {
			t.Fatal(err)
		}
		w := parquet.NewGenericWriter[intPKRow](f)
		keys := []int64{100, -50, 0, -1, 42, 999999, -999999}
		// Add enough rows across 2 row groups so bootstrap + prebuilt both run.
		recs1 := make([]intPKRow, 300)
		for i := range recs1 {
			k := int64(100_000 + i)
			recs1[i] = intPKRow{Key: k, Name: "row-" + strconv.FormatInt(k, 10)}
		}
		if _, err := w.Write(recs1); err != nil {
			t.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		recs2 := make([]intPKRow, len(keys))
		for i, k := range keys {
			recs2[i] = intPKRow{Key: k, Name: "special-" + strconv.FormatInt(k, 10)}
		}
		if _, err := w.Write(recs2); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		_ = f.Close()

		dbDir := t.TempDir()
		d, mgr := openParquetRowSchemaTestDB(t, dbDir, true)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()
		schema := &RowSchema{
			OrderedPrimaryKeyIDs: true,
			Columns: []RowColumnDef{
				{Name: "k", Type: RowColInt64, PrimaryKey: true},
				{Name: "name", Type: RowColString},
			},
		}
		opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: schema})
		if err != nil {
			t.Fatal(err)
		}
		col := ingestFilesCreateCollection(t, mgr, "ordered_pk", opts)
		res, err := col.IngestFiles(context.Background(), []string{p}, IngestFilesOptions{
			Format:  IngestFilesFormatParquet,
			Workers: 2,
		})
		if err != nil {
			t.Fatalf("IngestFiles: %v", err)
		}
		if res.RowsInserted != int64(len(recs1)+len(recs2)) {
			t.Fatalf("RowsInserted=%d, want %d", res.RowsInserted, len(recs1)+len(recs2))
		}

		// Verify canonical encoded PK lookup for negative, zero, and positive keys.
		for _, k := range keys {
			encID, err := EncodeRowPrimaryKeyID(schema.Columns[0], RowInt64(k))
			if err != nil {
				t.Fatal(err)
			}
			row, found, err := col.GetRow(encID, nil)
			if err != nil || !found {
				t.Fatalf("GetRow(k=%d): found=%v err=%v", k, found, err)
			}
			wantName := "special-" + strconv.FormatInt(k, 10)
			if row[0].Int64 != k || row[1].String != wantName {
				t.Fatalf("GetRow(k=%d) got (%d, %q), want (%d, %q)", k, row[0].Int64, row[1].String, k, wantName)
			}
		}

		// Verify primary B+Tree scan yields strictly ascending numeric order.
		var prev int64
		count := 0
		if _, err := col.ScanDocumentsFunc(len(recs1)+len(recs2)+10, func(rec DocumentRecord) (bool, error) {
			row, found, err := col.GetRow(rec.ID, nil)
			if err != nil || !found {
				return false, fmt.Errorf("GetRow during scan: found=%v err=%v", found, err)
			}
			if count > 0 && row[0].Int64 <= prev {
				return false, fmt.Errorf("out-of-order primary key: prev=%d cur=%d", prev, row[0].Int64)
			}
			prev = row[0].Int64
			count++
			return true, nil
		}); err != nil {
			t.Fatalf("ScanDocumentsFunc: %v", err)
		}
		if count != len(recs1)+len(recs2) {
			t.Fatalf("scan count=%d, want %d", count, len(recs1)+len(recs2))
		}
	})
}

func TestParquetRowSchema_OnErrorIgnoreAndArenaRewind(t *testing.T) {
	type nullableRow struct {
		ID   string  `parquet:"id"`
		Body string  `parquet:"body"`
		Req  *string `parquet:"req,optional"`
	}
	p := filepath.Join(t.TempDir(), "ignore_errors.parquet")
	f, err := os.Create(p)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[nullableRow](f)
	const total = 1000
	recs := make([]nullableRow, total)
	validCount := 0
	for i := 0; i < total; i++ {
		id := fmt.Sprintf("row-%04d", i)
		// Every 5th row has NULL in NOT NULL column "req" and a large string payload
		// to exercise multi-chunk parquetStringArena rewind under OnError=ignore.
		if i%5 == 0 {
			recs[i] = nullableRow{
				ID:   id,
				Body: strings.Repeat("X", 2048) + id,
				Req:  nil,
			}
		} else {
			reqVal := "ok-" + id
			recs[i] = nullableRow{
				ID:   id,
				Body: fmt.Sprintf("valid-body-%04d-%s", i, strings.Repeat("v", 256)),
				Req:  &reqVal,
			}
			validCount++
		}
	}
	if _, err := w.Write(recs); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	dbDir := t.TempDir()
	d, mgr := openParquetRowSchemaTestDB(t, dbDir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()
	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColString, PrimaryKey: true},
			{Name: "body", Type: RowColString},
			{Name: "req", Type: RowColString}, // NOT NULL
		},
	}
	opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: schema})
	if err != nil {
		t.Fatal(err)
	}
	col := ingestFilesCreateCollection(t, mgr, "events_ignore", opts)
	res, err := col.IngestFiles(context.Background(), []string{p}, IngestFilesOptions{
		Format:    IngestFilesFormatParquet,
		OnError:   IngestFilesOnErrorIgnore,
		Workers:   2,
		BatchSize: 200,
	})
	if err != nil {
		t.Fatalf("IngestFiles(ignore): %v", err)
	}
	if res.RowsInserted != int64(validCount) || res.RowsSkipped != int64(total-validCount) {
		t.Fatalf("got inserted=%d skipped=%d, want %d/%d", res.RowsInserted, res.RowsSkipped, validCount, total-validCount)
	}

	// Verify every valid row's string values are intact and every skipped row is absent.
	for i := 0; i < total; i++ {
		id := fmt.Sprintf("row-%04d", i)
		row, found, err := col.GetRow([]byte(id), nil)
		if err != nil {
			t.Fatalf("GetRow(%s): %v", id, err)
		}
		if i%5 == 0 {
			if found {
				t.Fatalf("skipped row %s should not exist", id)
			}
			continue
		}
		if !found {
			t.Fatalf("valid row %s missing", id)
		}
		wantBody := fmt.Sprintf("valid-body-%04d-%s", i, strings.Repeat("v", 256))
		wantReq := "ok-" + id
		if row[0].String != id || row[1].String != wantBody || row[2].String != wantReq {
			t.Fatalf("row %s corrupted: got (%q, len=%d, %q)", id, row[0].String, len(row[1].String), row[2].String)
		}
	}
}

func TestParquetRowSchema_CommandWALReopenAndParity(t *testing.T) {
	type fullRow struct {
		ID        string   `parquet:"id"`
		TS        int64    `parquet:"ts"`
		Score     float64  `parquet:"score"`
		OK        bool     `parquet:"ok"`
		Raw       []byte   `parquet:"raw"`
		OptLabel  *string  `parquet:"opt_label,optional"`
		OptMetric *float64 `parquet:"opt_metric,optional"`
	}
	dataDir := t.TempDir()
	const numFiles = 2
	const rowsPerFile = 1500
	const totalRows = numFiles * rowsPerFile
	paths := make([]string, numFiles)
	for fIdx := 0; fIdx < numFiles; fIdx++ {
		p := filepath.Join(dataDir, fmt.Sprintf("wal_%02d.parquet", fIdx))
		f, err := os.Create(p)
		if err != nil {
			t.Fatal(err)
		}
		w := parquet.NewGenericWriter[fullRow](f)
		recs := make([]fullRow, rowsPerFile)
		for i := 0; i < rowsPerFile; i++ {
			seq := fIdx*rowsPerFile + i
			var lbl *string
			var met *float64
			if seq%3 != 0 {
				s := fmt.Sprintf("lbl-%d", seq%17)
				lbl = &s
				m := float64(seq) * 0.125
				met = &m
			}
			recs[i] = fullRow{
				ID:        fmt.Sprintf("wal-%06d", seq),
				TS:        1_700_000_000 + int64(seq),
				Score:     float64(seq%100) * 0.5,
				OK:        seq%2 == 0,
				Raw:       []byte{byte(seq), byte(seq >> 8), 0xde, 0xad},
				OptLabel:  lbl,
				OptMetric: met,
			}
		}
		if _, err := w.Write(recs); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		_ = f.Close()
		paths[fIdx] = p
	}

	dbDir := t.TempDir()
	d, mgr := openParquetRowSchemaTestDB(t, dbDir, true)
	schema := &RowSchema{
		OrderedPrimaryKeyIDs: true,
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColString, PrimaryKey: true},
			{Name: "ts", Type: RowColInt64},
			{Name: "score", Type: RowColFloat64},
			{Name: "ok", Type: RowColBool},
			{Name: "raw", Type: RowColBytes},
			{Name: "opt_label", Type: RowColString, Nullable: true},
			{Name: "opt_metric", Type: RowColFloat64, Nullable: true},
		},
	}
	opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: schema})
	if err != nil {
		t.Fatal(err)
	}
	col := ingestFilesCreateCollection(t, mgr, "events_wal", opts)

	beforeRows := ingestRowSchemaTestPrebuiltRows.Load()
	res, err := col.IngestFiles(context.Background(), paths, IngestFilesOptions{
		Format:  IngestFilesFormatParquet,
		Workers: 4,
	})
	if err != nil {
		t.Fatalf("IngestFiles: %v", err)
	}
	if res.RowsInserted != totalRows {
		t.Fatalf("RowsInserted=%d, want %d", res.RowsInserted, totalRows)
	}
	if got := ingestRowSchemaTestPrebuiltRows.Load() - beforeRows; got < totalRows-ingestRowSchemaBootstrapRows {
		t.Fatalf("expected worker pre-encoding to cover post-bootstrap rows, got %d of %d", got, totalRows)
	}

	// Close WITHOUT explicit checkpoint to verify CommandWAL durability + reopen parity.
	if err := mgr.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	verifyReopened := func(phase string, doCheckpoint bool) {
		d2, mgr2 := openParquetRowSchemaTestDB(t, dbDir, true)
		defer func() {
			_ = mgr2.Close()
			_ = d2.Close()
		}()
		col2, err := mgr2.OpenCollection("events_wal")
		if err != nil {
			t.Fatalf("%s OpenCollection: %v", phase, err)
		}
		scanned := 0
		if _, err := col2.ScanDocumentsFunc(totalRows+10, func(_ DocumentRecord) (bool, error) {
			scanned++
			return true, nil
		}); err != nil {
			t.Fatalf("%s ScanDocumentsFunc: %v", phase, err)
		}
		if scanned != totalRows {
			t.Fatalf("%s scan count=%d, want %d", phase, scanned, totalRows)
		}
		var rowBuf []RowValue
		for seq := 0; seq < totalRows; seq++ {
			id := fmt.Sprintf("wal-%06d", seq)
			row, found, err := col2.GetRow([]byte(id), rowBuf[:0])
			if err != nil || !found {
				t.Fatalf("%s GetRow(%s): found=%v err=%v", phase, id, found, err)
			}
			rowBuf = row
			wantScore := float64(seq%100) * 0.5
			if row[0].String != id || row[1].Int64 != 1_700_000_000+int64(seq) || row[2].Float64 != wantScore || row[3].Bool != (seq%2 == 0) {
				t.Fatalf("%s GetRow(%s) scalar mismatch: %+v", phase, id, row)
			}
			wantRaw := []byte{byte(seq), byte(seq >> 8), 0xde, 0xad}
			if !bytes.Equal(row[4].Bytes, wantRaw) {
				t.Fatalf("%s GetRow(%s) raw bytes mismatch: got %x want %x", phase, id, row[4].Bytes, wantRaw)
			}
			if seq%3 == 0 {
				if !row[5].IsNull || !row[6].IsNull {
					t.Fatalf("%s GetRow(%s) expected NULL opt cols, got %+v %+v", phase, id, row[5], row[6])
				}
			} else {
				wantLbl := fmt.Sprintf("lbl-%d", seq%17)
				if row[5].IsNull || row[5].String != wantLbl || row[6].IsNull || row[6].Float64 != float64(seq)*0.125 {
					t.Fatalf("%s GetRow(%s) opt cols mismatch: %+v %+v", phase, id, row[5], row[6])
				}
			}
		}
		if doCheckpoint {
			if err := d2.Checkpoint(); err != nil {
				t.Fatalf("%s Checkpoint: %v", phase, err)
			}
		}
	}

	verifyReopened("after-wal-reopen", true)
	verifyReopened("after-checkpoint-reopen", false)
}

func TestParquetRowSchema_ConcurrentSchemaChangeFallback(t *testing.T) {
	dataDir := t.TempDir()
	paths, _ := writeParquetRowSchemaDataset(t, dataDir, 2, 2, 500)

	dbDir := t.TempDir()
	d, mgr := openParquetRowSchemaTestDB(t, dbDir, false)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()
	opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{
		RowSchema: parquetRowSchemaBenchSchema(true),
	})
	if err != nil {
		t.Fatal(err)
	}
	col := ingestFilesCreateCollection(t, mgr, "events_schema_change", opts)

	var (
		createOnce sync.Once
		createErr  error
	)
	hook := func() {
		createOnce.Do(func() {
			_, createErr = col.CreateIndex(IndexDefinition{
				Name:      "idx_service",
				Field:     "service",
				ValueType: IndexValueString,
			})
		})
	}
	ingestRowSchemaTestBeforeCommitHook.Store(&hook)
	defer ingestRowSchemaTestBeforeCommitHook.Store(nil)

	beforeFallback := ingestRowSchemaTestFallbackCommits.Load()
	res, err := col.IngestFiles(context.Background(), paths, IngestFilesOptions{
		Format:  IngestFilesFormatParquet,
		Workers: 2,
	})
	if err != nil {
		t.Fatalf("IngestFiles with concurrent CreateIndex: %v", err)
	}
	if createErr != nil {
		t.Fatalf("concurrent CreateIndex: %v", createErr)
	}
	if res.RowsInserted != 2000 {
		t.Fatalf("RowsInserted=%d, want 2000", res.RowsInserted)
	}
	if got := ingestRowSchemaTestFallbackCommits.Load() - beforeFallback; got == 0 {
		t.Fatal("expected concurrent schema change to trigger prebuilt row fallback")
	}

	// Verify all 2000 rows exist and are queryable through the newly-created index.
	var indexedCount int
	if _, err := col.ScanIndexRange("idx_service", IndexRangeOptions{
		Lower: IndexRangeBound{Value: "api-gateway", Inclusive: true},
		Upper: IndexRangeBound{Value: "api-gateway", Inclusive: true},
	}, func(_ []byte) (bool, error) {
		indexedCount++
		return true, nil
	}); err != nil {
		t.Fatalf("ScanIndexRange(idx_service): %v", err)
	}
	if indexedCount != 2000/8 {
		t.Fatalf("indexed api-gateway count=%d, want %d", indexedCount, 2000/8)
	}
}

func TestParquetRowSchema_UnannotatedBinaryBase64ToString(t *testing.T) {
	wantABC := base64.StdEncoding.EncodeToString([]byte("abc")) // "YWJj"
	rawNonUTF8 := []byte{0xff, 0x00, 0xfe}
	wantNonUTF8 := base64.StdEncoding.EncodeToString(rawNonUTF8)

	t.Run("FlatColumnar", func(t *testing.T) {
		type flatBinRow struct {
			ID       []byte  `parquet:"_id"`
			BinCol   []byte  `parquet:"bin_col"`
			FixedCol [3]byte `parquet:"fixed_col"`
		}
		p := filepath.Join(t.TempDir(), "flat_unannotated_bin.parquet")
		f, err := os.Create(p)
		if err != nil {
			t.Fatal(err)
		}
		w := parquet.NewGenericWriter[flatBinRow](f)
		recs := []flatBinRow{
			{ID: []byte("abc"), BinCol: []byte("abc"), FixedCol: [3]byte{'a', 'b', 'c'}},
			{ID: rawNonUTF8, BinCol: rawNonUTF8, FixedCol: [3]byte{0xff, 0x00, 0xfe}},
		}
		if _, err := w.Write(recs); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		_ = f.Close()

		dbDir := t.TempDir()
		d, mgr := openParquetRowSchemaTestDB(t, dbDir, true)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()
		schema := &RowSchema{
			Columns: []RowColumnDef{
				{Name: "_id", Type: RowColString, PrimaryKey: true},
				{Name: "bin_col", Type: RowColString},
				{Name: "fixed_col", Type: RowColString},
			},
		}
		opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: schema})
		if err != nil {
			t.Fatal(err)
		}
		col := ingestFilesCreateCollection(t, mgr, "flat_bin_str", opts)
		res, err := col.IngestFiles(context.Background(), []string{p}, IngestFilesOptions{
			Format:  IngestFilesFormatParquet,
			Workers: 1,
		})
		if err != nil {
			t.Fatalf("IngestFiles(flat): %v", err)
		}
		if res.RowsInserted != 2 {
			t.Fatalf("RowsInserted=%d, want 2", res.RowsInserted)
		}

		// Raw "abc" must NOT exist as an ID; base64 "YWJj" MUST exist.
		if _, found, err := col.GetRow([]byte("abc"), nil); err != nil || found {
			t.Fatalf("GetRow(raw \"abc\"): found=%v err=%v, want not found", found, err)
		}
		for _, tc := range []struct {
			label string
			want  string
		}{
			{"abc", wantABC},
			{"non_utf8", wantNonUTF8},
		} {
			row, found, err := col.GetRow([]byte(tc.want), nil)
			if err != nil || !found {
				t.Fatalf("GetRow(%s=%q): found=%v err=%v", tc.label, tc.want, found, err)
			}
			if row[0].String != tc.want || row[1].String != tc.want || row[2].String != tc.want {
				t.Fatalf("flat %s mismatch: got (%q, %q, %q), want all %q", tc.label, row[0].String, row[1].String, row[2].String, tc.want)
			}
		}
	})

	t.Run("RowReaderFallback", func(t *testing.T) {
		// Include a repeated field so plan.isFlatNonRepeated is false and
		// processParquetRowGroupRows -> decodeParquetLeafToRowValue executes.
		type nestedBinRow struct {
			ID       []byte   `parquet:"_id"`
			BinCol   []byte   `parquet:"bin_col"`
			FixedCol [3]byte  `parquet:"fixed_col"`
			Tags     []string `parquet:"tags"`
		}
		p := filepath.Join(t.TempDir(), "nested_unannotated_bin.parquet")
		f, err := os.Create(p)
		if err != nil {
			t.Fatal(err)
		}
		w := parquet.NewGenericWriter[nestedBinRow](f)
		recs := []nestedBinRow{
			{ID: []byte("abc"), BinCol: []byte("abc"), FixedCol: [3]byte{'a', 'b', 'c'}, Tags: []string{"t1", "t2"}},
			{ID: rawNonUTF8, BinCol: rawNonUTF8, FixedCol: [3]byte{0xff, 0x00, 0xfe}, Tags: []string{"t3"}},
		}
		if _, err := w.Write(recs); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		_ = f.Close()

		dbDir := t.TempDir()
		d, mgr := openParquetRowSchemaTestDB(t, dbDir, true)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()
		schema := &RowSchema{
			Columns: []RowColumnDef{
				{Name: "_id", Type: RowColString, PrimaryKey: true},
				{Name: "bin_col", Type: RowColString},
				{Name: "fixed_col", Type: RowColString},
				{Name: "tags", Type: RowColString},
			},
		}
		opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: schema})
		if err != nil {
			t.Fatal(err)
		}
		col := ingestFilesCreateCollection(t, mgr, "nested_bin_str", opts)
		res, err := col.IngestFiles(context.Background(), []string{p}, IngestFilesOptions{
			Format:  IngestFilesFormatParquet,
			Workers: 1,
		})
		if err != nil {
			t.Fatalf("IngestFiles(row-reader): %v", err)
		}
		if res.RowsInserted != 2 {
			t.Fatalf("RowsInserted=%d, want 2", res.RowsInserted)
		}

		if _, found, err := col.GetRow([]byte("abc"), nil); err != nil || found {
			t.Fatalf("GetRow(raw \"abc\"): found=%v err=%v, want not found", found, err)
		}
		for _, tc := range []struct {
			label string
			want  string
		}{
			{"abc", wantABC},
			{"non_utf8", wantNonUTF8},
		} {
			row, found, err := col.GetRow([]byte(tc.want), nil)
			if err != nil || !found {
				t.Fatalf("GetRow(%s=%q): found=%v err=%v", tc.label, tc.want, found, err)
			}
			if row[0].String != tc.want || row[1].String != tc.want || row[2].String != tc.want {
				t.Fatalf("row-reader %s mismatch: got (%q, %q, %q), want all %q", tc.label, row[0].String, row[1].String, row[2].String, tc.want)
			}
		}
	})
}

func BenchmarkIngestFiles_ParquetRowSchema(b *testing.B) {
	const (
		numFiles         = 4
		rowGroupsPerFile = 4
		rowsPerGroup     = 6250
		totalRows        = numFiles * rowGroupsPerFile * rowsPerGroup // 100,000 rows
	)

	dataDir := b.TempDir()
	paths, totalParquetBytes := writeParquetRowSchemaDataset(b, dataDir, numFiles, rowGroupsPerFile, rowsPerGroup)
	colOpts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{
		RowSchema: parquetRowSchemaBenchSchema(true),
	})
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.SetBytes(totalParquetBytes)

	var (
		lastDiskBytes int64
		totalDur      time.Duration
	)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		dbDir := b.TempDir()
		d, mgr := openParquetRowSchemaTestDB(b, dbDir, true)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "events_row", Options: colOpts}); err != nil {
			b.Fatal(err)
		}
		col, err := mgr.OpenCollection("events_row")
		if err != nil {
			b.Fatal(err)
		}

		b.StartTimer()
		t0 := time.Now()
		res, err := col.IngestFiles(context.Background(), paths, IngestFilesOptions{
			Format:  IngestFilesFormatParquet,
			Workers: runtime.GOMAXPROCS(0),
		})
		elapsed := time.Since(t0)
		b.StopTimer()

		if err != nil {
			b.Fatalf("IngestFiles: %v", err)
		}
		if res.RowsInserted != totalRows {
			b.Fatalf("RowsInserted=%d, want %d", res.RowsInserted, totalRows)
		}
		totalDur += elapsed
		if err := mgr.Close(); err != nil {
			b.Fatal(err)
		}
		if err := d.Close(); err != nil {
			b.Fatal(err)
		}
		lastDiskBytes = walExcludedDirBytes(dbDir)
		_ = os.RemoveAll(dbDir)
	}
	if totalDur > 0 {
		rowsPerSec := float64(int64(b.N)*totalRows) / totalDur.Seconds()
		b.ReportMetric(rowsPerSec, "rows/s")
	}
	b.ReportMetric(float64(lastDiskBytes), "disk_bytes_no_wal")
	b.ReportMetric(float64(totalParquetBytes), "parquet_bytes")
}
