package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"testing"

	"github.com/snissn/compress/gzip"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func ingestFilesOpenTestManager(t *testing.T) *CollectionManager {
	t.Helper()
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend db: %v", err)
	}
	mgr := NewCollectionManager(db)
	t.Cleanup(func() {
		_ = mgr.Close()
		_ = db.Close()
	})
	return mgr
}

func ingestFilesWritePlain(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func ingestFilesWriteGzip(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write([]byte(content)); err != nil {
		t.Fatalf("gzip write %s: %v", path, err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip close %s: %v", path, err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatalf("write gzip %s: %v", path, err)
	}
}

func ingestFilesCreateCollection(t *testing.T, mgr *CollectionManager, name string, opts CollectionOptions) *Collection {
	t.Helper()
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: name, Options: opts}); err != nil {
		t.Fatalf("CreateCollection(%q): %v", name, err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		t.Fatalf("OpenCollection(%q): %v", name, err)
	}
	return col
}

func ingestFilesReadAllDocs(t *testing.T, col *Collection) map[string]string {
	t.Helper()
	out := make(map[string]string)
	records, _, err := col.ScanDocuments(10000)
	if err != nil {
		t.Fatalf("ScanDocuments: %v", err)
	}
	for _, rec := range records {
		out[string(rec.ID)] = string(rec.Document)
	}
	return out
}

func TestIngestFiles_MultiFormatGlobAndParallelParity(t *testing.T) {
	dataDir := t.TempDir()

	// Create 6 small files across .json.gz, .ndjson, .jsonl, and .tsv.
	var gz1, gz2, nd1, jl1 strings.Builder
	for i := 0; i < 25; i++ {
		fmt.Fprintf(&gz1, `{"_id":"gz1_%03d","src":"gz1","n":%d}`+"\n", i, i)
		fmt.Fprintf(&gz2, `{"_id":"gz2_%03d","src":"gz2","n":%d}`+"\n", i, i+100)
		fmt.Fprintf(&nd1, `{"_id":"nd1_%03d","src":"nd1","n":%d}`+"\n", i, i+200)
		fmt.Fprintf(&jl1, `{"_id":"jl1_%03d","src":"jl1","n":%d}`+"\n", i, i+300)
	}
	ingestFilesWriteGzip(t, filepath.Join(dataDir, "part_01.json.gz"), gz1.String())
	ingestFilesWriteGzip(t, filepath.Join(dataDir, "part_02.json.gz"), gz2.String())
	ingestFilesWritePlain(t, filepath.Join(dataDir, "part_03.ndjson"), nd1.String())
	ingestFilesWritePlain(t, filepath.Join(dataDir, "part_04.jsonl"), jl1.String())

	var tsv1, tsv2 strings.Builder
	tsv1.WriteString("_id\tsrc\tlabel\n")
	tsv2.WriteString("_id\tsrc\tlabel\n")
	for i := 0; i < 15; i++ {
		fmt.Fprintf(&tsv1, "tsv1_%03d\ttsv1\tval_%d\n", i, i)
		if i%3 == 0 {
			fmt.Fprintf(&tsv2, "tsv2_%03d\ttsv2\t\\N\n", i)
		} else {
			fmt.Fprintf(&tsv2, "tsv2_%03d\ttsv2\tline\\t%d\n", i, i)
		}
	}
	ingestFilesWritePlain(t, filepath.Join(dataDir, "part_05.tsv"), tsv1.String())
	ingestFilesWriteGzip(t, filepath.Join(dataDir, "part_06.tsv.gz"), tsv2.String())

	patterns := []string{
		filepath.Join(dataDir, "*.json.gz"),
		filepath.Join(dataDir, "*.ndjson"),
		filepath.Join(dataDir, "*.jsonl"),
		filepath.Join(dataDir, "*.tsv"),
		filepath.Join(dataDir, "*.tsv.gz"),
	}

	// Run with Workers=1 and Workers=4 into separate collections and compare exact parity.
	mgr1 := ingestFilesOpenTestManager(t)
	col1 := ingestFilesCreateCollection(t, mgr1, "events_w1", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	res1, err := col1.IngestFiles(context.Background(), patterns, IngestFilesOptions{
		Workers:   1,
		BatchSize: 256_000,
	})
	if err != nil {
		t.Fatalf("IngestFiles(Workers=1): %v", err)
	}

	mgr4 := ingestFilesOpenTestManager(t)
	col4 := ingestFilesCreateCollection(t, mgr4, "events_w4", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	res4, err := col4.IngestFiles(context.Background(), patterns, IngestFilesOptions{
		Workers:   4,
		BatchSize: 256_000,
	})
	if err != nil {
		t.Fatalf("IngestFiles(Workers=4): %v", err)
	}

	const wantRows = 25*4 + 15*2 // 130
	if res1.FilesProcessed != 6 || res4.FilesProcessed != 6 {
		t.Fatalf("FilesProcessed w1=%d w4=%d, want 6", res1.FilesProcessed, res4.FilesProcessed)
	}
	if res1.RowsInserted != wantRows || res4.RowsInserted != wantRows {
		t.Fatalf("RowsInserted w1=%d w4=%d, want %d", res1.RowsInserted, res4.RowsInserted, wantRows)
	}
	if res1.RowsSkipped != 0 || res4.RowsSkipped != 0 {
		t.Fatalf("RowsSkipped w1=%d w4=%d, want 0", res1.RowsSkipped, res4.RowsSkipped)
	}
	if res1.BytesRead <= 0 || res1.BytesRead != res4.BytesRead {
		t.Fatalf("BytesRead mismatch w1=%d w4=%d", res1.BytesRead, res4.BytesRead)
	}
	if res1.WallDuration <= 0 || res4.WallDuration <= 0 {
		t.Fatalf("expected positive WallDuration, got w1=%v w4=%v", res1.WallDuration, res4.WallDuration)
	}

	docs1 := ingestFilesReadAllDocs(t, col1)
	docs4 := ingestFilesReadAllDocs(t, col4)
	if !reflect.DeepEqual(docs1, docs4) {
		t.Fatalf("Workers=1 vs Workers=4 document parity mismatch (len w1=%d w4=%d)", len(docs1), len(docs4))
	}
}

func TestIngestFiles_OnErrorStopVsIgnore(t *testing.T) {
	dataDir := t.TempDir()
	content := strings.Join([]string{
		`{"_id":"ok1","v":1}`,
		`not valid json`,
		`[1,2,3]`,
		`{"_id":"dup","_id":"dup2","v":2}`,
		`{"_id":"ok2","v":3}`,
		``,
	}, "\n")
	filePath := filepath.Join(dataDir, "mixed.ndjson")
	ingestFilesWritePlain(t, filePath, content)

	// ON_ERROR stop (default) must fail.
	mgrStop := ingestFilesOpenTestManager(t)
	colStop := ingestFilesCreateCollection(t, mgrStop, "stop_col", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	if _, err := colStop.IngestFiles(context.Background(), []string{filePath}, IngestFilesOptions{
		OnError: IngestFilesOnErrorStop,
		Workers: 2,
	}); err == nil {
		t.Fatal("expected error under ON_ERROR=stop, got nil")
	}

	// ON_ERROR ignore must skip malformed rows and ingest valid rows.
	mgrIgnore := ingestFilesOpenTestManager(t)
	colIgnore := ingestFilesCreateCollection(t, mgrIgnore, "ignore_col", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	res, err := colIgnore.IngestFiles(context.Background(), []string{filePath}, IngestFilesOptions{
		OnError: IngestFilesOnErrorIgnore,
		Workers: 2,
	})
	if err != nil {
		t.Fatalf("IngestFiles(ON_ERROR=ignore): %v", err)
	}
	if res.RowsInserted != 2 || res.RowsSkipped != 3 {
		t.Fatalf("got inserted=%d skipped=%d, want inserted=2 skipped=3", res.RowsInserted, res.RowsSkipped)
	}
	docs := ingestFilesReadAllDocs(t, colIgnore)
	if len(docs) != 2 || docs["ok1"] == "" || docs["ok2"] == "" {
		t.Fatalf("unexpected docs after ON_ERROR=ignore: %v", docs)
	}
}

func TestIngestFiles_PreparedBatchAndRowSchemaAndCancel(t *testing.T) {
	dataDir := t.TempDir()
	for f := 0; f < 4; f++ {
		var sb strings.Builder
		for r := 0; r < 30; r++ {
			id := f*100 + r
			fmt.Fprintf(&sb, "%d\tuser_%d\t%.1f\n", id, id, float64(id)*0.5)
		}
		ingestFilesWritePlain(t, filepath.Join(dataDir, fmt.Sprintf("rows_%02d.tsv", f)), sb.String())
	}

	// 1. RowSchema TSV ingest with Workers=4 and small BatchSize (exercises multi-batch RowSchema path).
	mgr := ingestFilesOpenTestManager(t)
	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "name", Type: RowColString},
			{Name: "score", Type: RowColFloat64, Nullable: true},
		},
		OrderedPrimaryKeyIDs: true,
	}
	opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: schema})
	if err != nil {
		t.Fatalf("CollectionOptionsForEngine: %v", err)
	}
	col := ingestFilesCreateCollection(t, mgr, "users_row", opts)
	res, err := col.IngestFiles(context.Background(), []string{filepath.Join(dataDir, "rows_*.tsv")}, IngestFilesOptions{
		Format:    IngestFilesFormatTSV,
		Workers:   4,
		BatchSize: 25,
	})
	if err != nil {
		t.Fatalf("IngestFiles(RowSchema TSV): %v", err)
	}
	if res.FilesProcessed != 4 || res.RowsInserted != 120 {
		t.Fatalf("RowSchema TSV got files=%d rows=%d, want 4/120", res.FilesProcessed, res.RowsInserted)
	}

	// 2. Small BatchSize <= preparedInsertMaxRows on JSON collection (exercises PrepareInsertBatchOwned / fallback).
	var jsonBuf strings.Builder
	for i := 0; i < 60; i++ {
		fmt.Fprintf(&jsonBuf, `{"_id":"p_%03d","v":%d}`+"\n", i, i)
	}
	jsonPath := filepath.Join(dataDir, "prep.ndjson")
	ingestFilesWritePlain(t, jsonPath, jsonBuf.String())

	colPrep := ingestFilesCreateCollection(t, mgr, "prep_json", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	prepRes, err := colPrep.IngestFiles(context.Background(), []string{jsonPath}, IngestFilesOptions{
		Workers:   2,
		BatchSize: 20,
	})
	if err != nil {
		t.Fatalf("IngestFiles(prepared path): %v", err)
	}
	if prepRes.RowsInserted != 60 {
		t.Fatalf("prepared path rows=%d, want 60", prepRes.RowsInserted)
	}

	// 3. Context cancellation must fail promptly.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := colPrep.IngestFiles(ctx, []string{jsonPath}, IngestFilesOptions{Workers: 2}); err == nil {
		t.Fatal("expected context canceled error, got nil")
	}

	// 4. Deterministic sorted glob expansion check.
	expanded, err := ExpandIngestFilePatterns([]string{filepath.Join(dataDir, "rows_*.tsv")})
	if err != nil {
		t.Fatalf("ExpandIngestFilePatterns: %v", err)
	}
	if !sort.StringsAreSorted(expanded) || len(expanded) != 4 {
		t.Fatalf("expected 4 deterministically sorted files, got %v", expanded)
	}
}

func TestIngestFiles_NoStdlibGzipInProduction(t *testing.T) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "ingest_files.go", nil, parser.ImportsOnly)
	if err != nil {
		t.Fatalf("parse ingest_files.go: %v", err)
	}
	hasSnissnGzip := false
	for _, imp := range f.Imports {
		path := strings.Trim(imp.Path.Value, `"`)
		if path == "compress/gzip" {
			t.Fatal("ingest_files.go MUST NOT import stdlib compress/gzip; use github.com/snissn/compress/gzip")
		}
		if path == "github.com/snissn/compress/gzip" {
			hasSnissnGzip = true
		}
	}
	if !hasSnissnGzip {
		t.Fatal("expected ingest_files.go to import github.com/snissn/compress/gzip")
	}
}

func TestIngestFiles_RowColJSONPreservesEscapedStrings(t *testing.T) {
	dataDir := t.TempDir()
	jsonPath := filepath.Join(dataDir, "escaped.ndjson")
	content := strings.Join([]string{
		`{"id":1,"payload":"a\nb"}`,
		`{"id":2,"payload":"quote\"slash\\tab\t"}`,
		`{"id":3,"payload":{"nested":"x\ny"}}`,
	}, "\n") + "\n"
	ingestFilesWritePlain(t, jsonPath, content)

	mgr := ingestFilesOpenTestManager(t)
	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "payload", Type: RowColJSON},
		},
		OrderedPrimaryKeyIDs: true,
	}
	opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: schema})
	if err != nil {
		t.Fatalf("CollectionOptionsForEngine: %v", err)
	}
	col := ingestFilesCreateCollection(t, mgr, "json_escaped_rows", opts)

	res, err := col.IngestFiles(context.Background(), []string{jsonPath}, IngestFilesOptions{
		Format:  IngestFilesFormatNDJSON,
		Workers: 2,
	})
	if err != nil {
		t.Fatalf("IngestFiles: %v", err)
	}
	if res.RowsInserted != 3 {
		t.Fatalf("RowsInserted=%d, want 3", res.RowsInserted)
	}

	// Verify decoded string values preserve escapes without double-escaping.
	checkStringPayload := func(id int64, want string) {
		t.Helper()
		pkBytes, err := EncodeRowPrimaryKeyID(schema.Columns[0], RowInt64(id))
		if err != nil {
			t.Fatalf("EncodeRowPrimaryKeyID(%d): %v", id, err)
		}
		row, found, err := col.GetRow(pkBytes, nil)
		if err != nil || !found {
			t.Fatalf("GetRow(%d): found=%v err=%v", id, found, err)
		}
		var got string
		if err := json.Unmarshal(row[1].Bytes, &got); err != nil {
			t.Fatalf("unmarshal payload %d (%q): %v", id, string(row[1].Bytes), err)
		}
		if got != want {
			t.Fatalf("doc %d payload = %q (raw=%q), want %q", id, got, string(row[1].Bytes), want)
		}
	}
	checkStringPayload(1, "a\nb")
	checkStringPayload(2, "quote\"slash\\tab\t")
}

func TestIngestFiles_RowColBytesDecodesBase64JSON(t *testing.T) {
	dataDir := t.TempDir()
	jsonPath := filepath.Join(dataDir, "bytes.ndjson")
	content := strings.Join([]string{
		`{"id":1,"payload":"aGk="}`,
		`{"id":2,"payload":"\/\/8="}`,
	}, "\n") + "\n"
	ingestFilesWritePlain(t, jsonPath, content)

	mgr := ingestFilesOpenTestManager(t)
	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "payload", Type: RowColBytes},
		},
		OrderedPrimaryKeyIDs: true,
	}
	opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: schema})
	if err != nil {
		t.Fatalf("CollectionOptionsForEngine: %v", err)
	}
	col := ingestFilesCreateCollection(t, mgr, "bytes_b64_rows", opts)

	res, err := col.IngestFiles(context.Background(), []string{jsonPath}, IngestFilesOptions{
		Format:  IngestFilesFormatNDJSON,
		Workers: 2,
	})
	if err != nil {
		t.Fatalf("IngestFiles: %v", err)
	}
	if res.RowsInserted != 2 {
		t.Fatalf("RowsInserted=%d, want 2", res.RowsInserted)
	}

	checkBytes := func(id int64, want []byte) {
		t.Helper()
		pkBytes, err := EncodeRowPrimaryKeyID(schema.Columns[0], RowInt64(id))
		if err != nil {
			t.Fatalf("EncodeRowPrimaryKeyID(%d): %v", id, err)
		}
		row, found, err := col.GetRow(pkBytes, nil)
		if err != nil || !found {
			t.Fatalf("GetRow(%d): found=%v err=%v", id, found, err)
		}
		if !bytes.Equal(row[1].Bytes, want) {
			t.Fatalf("doc %d payload = %x (%q), want %x (%q)", id, row[1].Bytes, string(row[1].Bytes), want, string(want))
		}
	}
	checkBytes(1, []byte("hi"))
	checkBytes(2, []byte{0xff, 0xff})
}

func TestIngestFiles_TemplateV1WithRLS(t *testing.T) {
	dataDir := t.TempDir()
	jsonPath := filepath.Join(dataDir, "rls_docs.ndjson")
	content := strings.Join([]string{
		`{"_id":"d1","tenant_id":"acme","msg":"first"}`,
		`{"_id":"d2","tenant_id":"acme","msg":"second"}`,
	}, "\n") + "\n"
	ingestFilesWritePlain(t, jsonPath, content)

	mgr := ingestFilesOpenTestManager(t)
	col := ingestFilesCreateCollection(t, mgr, "rls_template_v1", CollectionOptions{
		DocumentFormat: DocumentFormatTemplateV1,
	})
	mgr.SetCollectionRLSPolicy("rls_template_v1", RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
	})

	ctx := WithPrincipal(context.Background(), Principal{TenantID: "acme"})
	res, err := col.IngestFiles(ctx, []string{jsonPath}, IngestFilesOptions{
		Format:  IngestFilesFormatNDJSON,
		Workers: 1,
	})
	if err != nil {
		t.Fatalf("IngestFiles(TemplateV1 + RLS): %v", err)
	}
	if res.RowsInserted != 2 {
		t.Fatalf("RowsInserted=%d, want 2", res.RowsInserted)
	}

	// Verify both records are readable under the matching tenant principal.
	for _, id := range []string{"d1", "d2"} {
		if _, err := col.GetContext(ctx, []byte(id)); err != nil {
			t.Fatalf("GetContext(%q): %v", id, err)
		}
	}
}

func TestIngestFiles_RowColFloat32VectorJSONAndTSV(t *testing.T) {
	dataDir := t.TempDir()
	jsonPath := filepath.Join(dataDir, "vecs.ndjson")
	tsvPath := filepath.Join(dataDir, "vecs.tsv")
	ingestFilesWritePlain(t, jsonPath, `{"id":1,"emb":[0.1,0.2,0.3]}`+"\n")
	ingestFilesWritePlain(t, tsvPath, "2\t[0.4,0.5,0.6]\n")

	mgr := ingestFilesOpenTestManager(t)
	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "emb", Type: RowColFloat32Vector},
		},
		OrderedPrimaryKeyIDs: true,
	}
	opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: schema})
	if err != nil {
		t.Fatalf("CollectionOptionsForEngine: %v", err)
	}
	col := ingestFilesCreateCollection(t, mgr, "vec_rows", opts)

	res, err := col.IngestFiles(context.Background(), []string{jsonPath, tsvPath}, IngestFilesOptions{
		Workers: 2,
	})
	if err != nil {
		t.Fatalf("IngestFiles(RowColFloat32Vector): %v", err)
	}
	if res.RowsInserted != 2 {
		t.Fatalf("RowsInserted=%d, want 2", res.RowsInserted)
	}

	checkVec := func(id int64, want []float32) {
		t.Helper()
		pkBytes, err := EncodeRowPrimaryKeyID(schema.Columns[0], RowInt64(id))
		if err != nil {
			t.Fatalf("EncodeRowPrimaryKeyID(%d): %v", id, err)
		}
		row, found, err := col.GetRow(pkBytes, nil)
		if err != nil || !found {
			t.Fatalf("GetRow(%d): found=%v err=%v", id, found, err)
		}
		if !reflect.DeepEqual(row[1].Float32Vector, want) {
			t.Fatalf("doc %d emb = %v, want %v", id, row[1].Float32Vector, want)
		}
	}
	checkVec(1, []float32{0.1, 0.2, 0.3})
	checkVec(2, []float32{0.4, 0.5, 0.6})

	// Null vector elements must be rejected under ON_ERROR=stop and skipped under ON_ERROR=ignore (both JSON & TSV).
	nullJSON := filepath.Join(dataDir, "null_vec.ndjson")
	nullTSV := filepath.Join(dataDir, "null_vec.tsv")
	ingestFilesWritePlain(t, nullJSON, "{\"id\":10,\"emb\":[0.1,0.2]}\n{\"id\":11,\"emb\":[0.1,null]}\n")
	ingestFilesWritePlain(t, nullTSV, "12\t[0.3,null]\n13\t[0.3,0.4]\n")

	if _, err := col.IngestFiles(context.Background(), []string{nullJSON}, IngestFilesOptions{
		OnError: IngestFilesOnErrorStop,
		Workers: 1,
	}); err == nil {
		t.Fatal("expected error for JSON vector with null element under ON_ERROR=stop, got nil")
	}
	if _, err := col.IngestFiles(context.Background(), []string{nullTSV}, IngestFilesOptions{
		OnError: IngestFilesOnErrorStop,
		Workers: 1,
	}); err == nil {
		t.Fatal("expected error for TSV vector with null element under ON_ERROR=stop, got nil")
	}

	mgrIgn := ingestFilesOpenTestManager(t)
	colIgn := ingestFilesCreateCollection(t, mgrIgn, "vec_null_ignore", opts)
	ignRes, err := colIgn.IngestFiles(context.Background(), []string{nullJSON, nullTSV}, IngestFilesOptions{
		OnError: IngestFilesOnErrorIgnore,
		Workers: 2,
	})
	if err != nil {
		t.Fatalf("IngestFiles(null vec ON_ERROR=ignore): %v", err)
	}
	if ignRes.RowsInserted != 2 || ignRes.RowsSkipped != 2 {
		t.Fatalf("got inserted=%d skipped=%d, want inserted=2 skipped=2", ignRes.RowsInserted, ignRes.RowsSkipped)
	}
}

func TestIngestFiles_RowSchemaJSONRejectsUnknownFields(t *testing.T) {
	dataDir := t.TempDir()
	jsonPath := filepath.Join(dataDir, "unknown_field.ndjson")
	content := strings.Join([]string{
		`{"id":1,"name":"ok"}`,
		`{"id":2,"name":"typo","extra_col":123}`,
		`{"_id":"ignored_synth","id":3,"name":"synth_ok"}`,
	}, "\n") + "\n"
	ingestFilesWritePlain(t, jsonPath, content)

	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "name", Type: RowColString},
		},
		OrderedPrimaryKeyIDs: true,
	}
	opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: schema})
	if err != nil {
		t.Fatalf("CollectionOptionsForEngine: %v", err)
	}

	// ON_ERROR stop must reject unknown fields.
	mgrStop := ingestFilesOpenTestManager(t)
	colStop := ingestFilesCreateCollection(t, mgrStop, "unknown_stop", opts)
	if _, err := colStop.IngestFiles(context.Background(), []string{jsonPath}, IngestFilesOptions{
		Format:  IngestFilesFormatNDJSON,
		OnError: IngestFilesOnErrorStop,
		Workers: 1,
	}); err == nil {
		t.Fatal("expected error for unknown RowSchema JSON field under ON_ERROR=stop, got nil")
	}

	// ON_ERROR ignore must skip the unknown-field row and insert the 2 valid rows.
	mgrIgnore := ingestFilesOpenTestManager(t)
	colIgnore := ingestFilesCreateCollection(t, mgrIgnore, "unknown_ignore", opts)
	res, err := colIgnore.IngestFiles(context.Background(), []string{jsonPath}, IngestFilesOptions{
		Format:  IngestFilesFormatNDJSON,
		OnError: IngestFilesOnErrorIgnore,
		Workers: 2,
	})
	if err != nil {
		t.Fatalf("IngestFiles(ON_ERROR=ignore): %v", err)
	}
	if res.RowsInserted != 2 || res.RowsSkipped != 1 {
		t.Fatalf("got inserted=%d skipped=%d, want inserted=2 skipped=1", res.RowsInserted, res.RowsSkipped)
	}
}

func TestIngestFiles_TSVOctalHexAndByteaDecoding(t *testing.T) {
	dataDir := t.TempDir()
	tsvPath := filepath.Join(dataDir, "escapes.tsv")
	// Row 1: TEXT `\101\x42` -> "AB", BYTEA `\\x6869` -> "hi"
	// Row 2: TEXT `hello` -> "hello", BYTEA `\\000\\377` -> {0x00, 0xff}
	content := "1\t\\101\\x42\t\\\\x6869\n2\thello\t\\\\000\\\\377\n"
	ingestFilesWritePlain(t, tsvPath, content)

	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "txt", Type: RowColString},
			{Name: "bin", Type: RowColBytes},
		},
		OrderedPrimaryKeyIDs: true,
	}
	opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: schema})
	if err != nil {
		t.Fatalf("CollectionOptionsForEngine: %v", err)
	}
	mgr := ingestFilesOpenTestManager(t)
	col := ingestFilesCreateCollection(t, mgr, "tsv_escapes", opts)

	res, err := col.IngestFiles(context.Background(), []string{tsvPath}, IngestFilesOptions{
		Format:  IngestFilesFormatTSV,
		Workers: 1,
	})
	if err != nil {
		t.Fatalf("IngestFiles(TSV escapes): %v", err)
	}
	if res.RowsInserted != 2 {
		t.Fatalf("RowsInserted=%d, want 2", res.RowsInserted)
	}

	checkRow := func(id int64, wantTxt string, wantBin []byte) {
		t.Helper()
		pk, err := EncodeRowPrimaryKeyID(schema.Columns[0], RowInt64(id))
		if err != nil {
			t.Fatalf("EncodeRowPrimaryKeyID(%d): %v", id, err)
		}
		row, found, err := col.GetRow(pk, nil)
		if err != nil || !found {
			t.Fatalf("GetRow(%d): found=%v err=%v", id, found, err)
		}
		if row[1].String != wantTxt {
			t.Fatalf("row %d txt = %q, want %q", id, row[1].String, wantTxt)
		}
		if !bytes.Equal(row[2].Bytes, wantBin) {
			t.Fatalf("row %d bin = %x (%q), want %x (%q)", id, row[2].Bytes, string(row[2].Bytes), wantBin, string(wantBin))
		}
	}
	checkRow(1, "AB", []byte("hi"))
	checkRow(2, "hello", []byte{0x00, 0xff})

	// Invalid bytea (`\\xzz`) must fail under ON_ERROR=stop and be skipped under ON_ERROR=ignore.
	badPath := filepath.Join(dataDir, "bad_bytea.tsv")
	ingestFilesWritePlain(t, badPath, "3\tok\t\\\\xzz\n4\tgood\t\\\\x6f6b\n")
	if _, err := col.IngestFiles(context.Background(), []string{badPath}, IngestFilesOptions{
		Format:  IngestFilesFormatTSV,
		OnError: IngestFilesOnErrorStop,
		Workers: 1,
	}); err == nil {
		t.Fatal("expected error for invalid TSV bytea under ON_ERROR=stop, got nil")
	}

	mgrIgn := ingestFilesOpenTestManager(t)
	colIgn := ingestFilesCreateCollection(t, mgrIgn, "tsv_bad_bytea_ign", opts)
	ignRes, err := colIgn.IngestFiles(context.Background(), []string{badPath}, IngestFilesOptions{
		Format:  IngestFilesFormatTSV,
		OnError: IngestFilesOnErrorIgnore,
		Workers: 1,
	})
	if err != nil {
		t.Fatalf("IngestFiles(bad bytea ON_ERROR=ignore): %v", err)
	}
	if ignRes.RowsInserted != 1 || ignRes.RowsSkipped != 1 {
		t.Fatalf("got inserted=%d skipped=%d, want inserted=1 skipped=1", ignRes.RowsInserted, ignRes.RowsSkipped)
	}

	// Single-column TSV must preserve empty-string data lines (`first\n\nthird\n` -> 3 rows).
	singleSchema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "v", Type: RowColString},
		},
	}
	singleOpts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: singleSchema})
	if err != nil {
		t.Fatalf("CollectionOptionsForEngine(single): %v", err)
	}
	mgrSingle := ingestFilesOpenTestManager(t)
	colSingle := ingestFilesCreateCollection(t, mgrSingle, "single_col_tsv", singleOpts)
	singlePath := filepath.Join(dataDir, "single.tsv")
	ingestFilesWritePlain(t, singlePath, "first\n\nthird\n")
	singleRes, err := colSingle.IngestFiles(context.Background(), []string{singlePath}, IngestFilesOptions{
		Format:  IngestFilesFormatTSV,
		Workers: 1,
	})
	if err != nil {
		t.Fatalf("IngestFiles(single-column TSV): %v", err)
	}
	if singleRes.RowsInserted != 3 {
		t.Fatalf("single-column TSV RowsInserted=%d, want 3", singleRes.RowsInserted)
	}
	recs, _, err := colSingle.ScanDocuments(100)
	if err != nil {
		t.Fatalf("ScanDocuments(single_col_tsv): %v", err)
	}
	var gotVals []string
	for _, rec := range recs {
		row, found, err := colSingle.GetRow(rec.ID, nil)
		if err != nil || !found {
			t.Fatalf("GetRow(%q): found=%v err=%v", string(rec.ID), found, err)
		}
		gotVals = append(gotVals, row[0].String)
	}
	sort.Strings(gotVals)
	wantVals := []string{"", "first", "third"}
	if !reflect.DeepEqual(gotVals, wantVals) {
		t.Fatalf("single-column TSV values = %q, want %q", gotVals, wantVals)
	}
}

func TestIngestFiles_RejectsNonRegularFIFO(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("FIFO test requires unix mkfifo")
	}
	dir := t.TempDir()
	fifoPath := filepath.Join(dir, "pipe.ndjson")
	if out, err := exec.Command("mkfifo", fifoPath).CombinedOutput(); err != nil {
		t.Skipf("mkfifo unavailable: %v (%s)", err, strings.TrimSpace(string(out)))
	}

	mgr := ingestFilesOpenTestManager(t)
	col := ingestFilesCreateCollection(t, mgr, "fifo_guard", CollectionOptions{DocumentFormat: DocumentFormatJSON})

	cases := []struct {
		name     string
		patterns []string
		opts     IngestFilesOptions
	}{
		{
			name:     "literal",
			patterns: []string{fifoPath},
			opts:     IngestFilesOptions{Workers: 1},
		},
		{
			name:     "glob",
			patterns: []string{filepath.Join(dir, "*.ndjson")},
			opts:     IngestFilesOptions{Workers: 1},
		},
		{
			name:     "literal_paths_flag",
			patterns: []string{fifoPath},
			opts:     IngestFilesOptions{Workers: 1, LiteralPaths: true},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := col.IngestFiles(context.Background(), tc.patterns, tc.opts)
			if err == nil {
				t.Fatalf("expected error for FIFO path (%s), got nil", tc.name)
			}
			if !strings.Contains(err.Error(), "not a regular file") {
				t.Fatalf("expected 'not a regular file' error for FIFO (%s), got: %v", tc.name, err)
			}
		})
	}
}

func TestIngestFiles_LargeBatchPreparedAndPipelinedSeal(t *testing.T) {
	dir := t.TempDir()
	dbDir := filepath.Join(dir, "db")
	d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "large_prep",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("large_prep")
	if err != nil {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("open collection: %v", err)
	}

	const (
		numFiles    = 4
		rowsPerFile = 5000 // 20,000 rows total (> old 16,384 preparedInsertMaxRows)
		totalRows   = numFiles * rowsPerFile
	)
	for f := 0; f < numFiles; f++ {
		var sb strings.Builder
		for r := 0; r < rowsPerFile; r++ {
			fmt.Fprintf(&sb, "{\"f\":%d,\"r\":%d,\"msg\":\"hello-%d-%d\"}\n", f, r, f, r)
		}
		p := filepath.Join(dir, fmt.Sprintf("part_%02d.ndjson", f))
		if err := os.WriteFile(p, []byte(sb.String()), 0644); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
	}

	res, err := col.IngestFiles(context.Background(), []string{filepath.Join(dir, "part_*.ndjson")}, IngestFilesOptions{
		Format:    IngestFilesFormatNDJSON,
		Workers:   4,
		BatchSize: 20_000,
	})
	if err != nil {
		t.Fatalf("IngestFiles: %v", err)
	}
	if res.RowsInserted != totalRows || res.FilesProcessed != numFiles {
		t.Fatalf("got %+v, want rows=%d files=%d", res, totalRows, numFiles)
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("close mgr: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}

	d2, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer func() { _ = d2.Close() }()
	mgr2 := NewCollectionManager(d2)
	defer func() { _ = mgr2.Close() }()
	col2, err := mgr2.OpenCollection("large_prep")
	if err != nil {
		t.Fatalf("reopen collection: %v", err)
	}
	cnt, err := col2.EstimatedDocumentCount()
	if err != nil {
		t.Fatalf("count after reopen: %v", err)
	}
	if cnt != totalRows {
		t.Fatalf("post-reopen count=%d, want %d", cnt, totalRows)
	}
}

func TestIngestFiles_PrebuiltColumnStoreParallelAndReopen(t *testing.T) {
	dir := t.TempDir()
	dbDir := filepath.Join(dir, "db")
	if err := os.MkdirAll(dbDir, 0o755); err != nil {
		t.Fatalf("mkdir dbDir: %v", err)
	}
	enableColumnRetainedPlacementCommandWAL(t, dbDir)
	d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(d)
	meta := &CollectionMeta{
		Name: "events_col",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				AssetManager: &ColumnAssetManagerConfig{
					Namespace: "events_col",
				},
				Columns: []ColumnStoreColumn{
					{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString},
					{Name: "seq", Path: "seq", ValueType: ColumnStoreValueInt64},
				},
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("events_col")
	if err != nil {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("open collection: %v", err)
	}
	if !col.canPrebuildIngestColumnBatch(col.Meta()) {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("expected canPrebuildIngestColumnBatch=true for semantic-stream-v1 column store")
	}

	const (
		numFiles    = 4
		rowsPerFile = 400
		totalRows   = numFiles * rowsPerFile
	)
	for f := 0; f < numFiles; f++ {
		var sb strings.Builder
		for r := 0; r < rowsPerFile; r++ {
			fmt.Fprintf(&sb, "{\"kind\":\"k%d\",\"seq\":%d,\"payload\":\"row-%d-%d\"}\n", r%5, f*rowsPerFile+r, f, r)
		}
		sb.WriteString("{not valid json\n")
		sb.WriteString("{\"kind\":\"bad\", }\n")
		p := filepath.Join(dir, fmt.Sprintf("col_%02d.ndjson", f))
		if err := os.WriteFile(p, []byte(sb.String()), 0644); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
	}

	res, err := col.IngestFiles(context.Background(), []string{filepath.Join(dir, "col_*.ndjson")}, IngestFilesOptions{
		Format:    IngestFilesFormatNDJSON,
		OnError:   IngestFilesOnErrorIgnore,
		Workers:   4,
		BatchSize: 250,
	})
	if err != nil {
		t.Fatalf("IngestFiles: %v", err)
	}
	if res.RowsInserted != totalRows || res.RowsSkipped != 2*numFiles || res.FilesProcessed != numFiles {
		t.Fatalf("got %+v, want rows=%d skipped=%d files=%d", res, totalRows, 2*numFiles, numFiles)
	}

	// Escaped unicode _id (\u005fid) must still be extracted cleanly.
	escPath := filepath.Join(dir, "esc.ndjson")
	if err := os.WriteFile(escPath, []byte("{\"\\u005fid\":\"esc1\",\"kind\":\"k0\",\"seq\":9999}\n"), 0644); err != nil {
		t.Fatalf("write esc file: %v", err)
	}
	escRes, err := col.IngestFiles(context.Background(), []string{escPath}, IngestFilesOptions{
		Format:    IngestFilesFormatNDJSON,
		Workers:   1,
		BatchSize: 10,
	})
	if err != nil || escRes.RowsInserted != 1 {
		t.Fatalf("escaped _id ingest: res=%+v err=%v", escRes, err)
	}
	if doc, err := col.Get([]byte("esc1")); err != nil || len(doc) == 0 {
		t.Fatalf("Get(esc1) len=%d err=%v", len(doc), err)
	}

	// Duplicate explicit _id inside a single prebuilt batch must be rejected.
	dupPath := filepath.Join(dir, "dup.ndjson")
	if err := os.WriteFile(dupPath, []byte("{\"_id\":\"dup1\",\"kind\":\"a\",\"seq\":1}\n{\"_id\":\"dup1\",\"kind\":\"b\",\"seq\":2}\n"), 0644); err != nil {
		t.Fatalf("write dup file: %v", err)
	}
	if _, err := col.IngestFiles(context.Background(), []string{dupPath}, IngestFilesOptions{
		Format:    IngestFilesFormatNDJSON,
		Workers:   1,
		BatchSize: 10,
	}); !errors.Is(err, ErrDuplicateDocumentID) {
		t.Fatalf("expected ErrDuplicateDocumentID for duplicate _id in prebuilt batch, got: %v", err)
	}

	if err := mgr.Close(); err != nil {
		t.Fatalf("close mgr: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}

	d2, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer func() { _ = d2.Close() }()
	mgr2 := NewCollectionManager(d2)
	defer func() { _ = mgr2.Close() }()
	col2, err := mgr2.OpenCollection("events_col")
	if err != nil {
		t.Fatalf("reopen collection: %v", err)
	}
	cnt, err := col2.EstimatedDocumentCount()
	if err != nil {
		t.Fatalf("count after reopen: %v", err)
	}
	if cnt != totalRows+1 {
		t.Fatalf("post-reopen count=%d, want %d", cnt, totalRows+1)
	}
}

func TestIngestFiles_TSVTypedColumnStore(t *testing.T) {
	dir := t.TempDir()
	dbDir := filepath.Join(dir, "db")
	if err := os.MkdirAll(dbDir, 0o755); err != nil {
		t.Fatalf("mkdir dbDir: %v", err)
	}
	enableColumnRetainedPlacementCommandWAL(t, dbDir)
	d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	meta := &CollectionMeta{
		Name: "tsv_typed_col",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				AssetManager:            &ColumnAssetManagerConfig{Namespace: "tsv_typed_col"},
				Columns: []ColumnStoreColumn{
					{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString},
					{Name: "seq", Path: "seq", ValueType: ColumnStoreValueInt64},
					{Name: "small", Path: "small", ValueType: ColumnStoreValueInt8},
					{Name: "score", Path: "score", ValueType: ColumnStoreValueDouble},
					{Name: "active", Path: "active", ValueType: ColumnStoreValueBool},
				},
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("tsv_typed_col")
	if err != nil {
		t.Fatalf("open collection: %v", err)
	}

	tsvPath := filepath.Join(dir, "rows.tsv")
	tsvData := "a\t42\t127\t3.5\ttrue\nb\t-7\t-128\t0.25\t0\nc\tnotanint\t1\t1.0\ttrue\nd\t99\t128\t1.0\ttrue\n"
	if err := os.WriteFile(tsvPath, []byte(tsvData), 0o644); err != nil {
		t.Fatalf("write tsv: %v", err)
	}
	res, err := col.IngestFiles(context.Background(), []string{tsvPath}, IngestFilesOptions{
		Format:     IngestFilesFormatTSV,
		OnError:    IngestFilesOnErrorIgnore,
		TSVColumns: []string{"kind", "seq", "small", "score", "active"},
		Workers:    1,
		BatchSize:  16,
	})
	if err != nil {
		t.Fatalf("IngestFiles TSV typed column store: %v", err)
	}
	if res.RowsInserted != 2 || res.RowsSkipped != 2 {
		t.Fatalf("got %+v, want rows=2 skipped=2", res)
	}
}
