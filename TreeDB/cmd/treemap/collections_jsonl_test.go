package main

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestTreemapCollectionsJSONL_CLIRoundTrip(t *testing.T) {
	srcDir := t.TempDir()
	backend, cleanup, err := treedb.OpenBackend(treedb.Options{
		Dir:        srcDir,
		CommandWAL: true,
	})
	if err != nil {
		t.Fatalf("OpenBackend src: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)

	// 1. JSON collection -> should upgrade to template-v1 via --target-format template-v1.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "docs",
		Indexes: []collections.IndexDefinition{
			{Name: "tag_idx", Field: "tag", ValueType: collections.IndexValueString},
		},
	}); err != nil {
		_ = cleanup()
		t.Fatalf("create docs: %v", err)
	}
	docsCol, err := mgr.OpenCollection("docs")
	if err != nil {
		_ = cleanup()
		t.Fatalf("open docs: %v", err)
	}
	if _, err := docsCol.InsertBatch(
		[][]byte{[]byte("d1"), []byte("d2")},
		[][]byte{[]byte(`{"tag":"a","v":1}`), []byte(`{"tag":"b","v":2}`)},
	); err != nil {
		_ = cleanup()
		t.Fatalf("insert docs: %v", err)
	}

	// 2. Second JSON collection -> overridden back to json via --format-override keep_json=json.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "keep_json"}); err != nil {
		_ = cleanup()
		t.Fatalf("create keep_json: %v", err)
	}
	keepCol, err := mgr.OpenCollection("keep_json")
	if err != nil {
		_ = cleanup()
		t.Fatalf("open keep_json: %v", err)
	}
	if _, err := keepCol.InsertBatch([][]byte{[]byte("k1")}, [][]byte{[]byte(`{"stay":"json"}`)}); err != nil {
		_ = cleanup()
		t.Fatalf("insert keep_json: %v", err)
	}

	// 3. BSON collection -> preserved via default --preserve-bson.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "bson_col",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
	}); err != nil {
		_ = cleanup()
		t.Fatalf("create bson_col: %v", err)
	}
	bsonCol, err := mgr.OpenCollection("bson_col")
	if err != nil {
		_ = cleanup()
		t.Fatalf("open bson_col: %v", err)
	}
	bsonDoc, err := bson.Marshal(bson.D{{Key: "_id", Value: "b1"}, {Key: "n", Value: int64(42)}})
	if err != nil {
		_ = cleanup()
		t.Fatalf("bson.Marshal: %v", err)
	}
	if _, err := bsonCol.InsertBatch([][]byte{[]byte("b1")}, [][]byte{bsonDoc}); err != nil {
		_ = cleanup()
		t.Fatalf("insert bson_col: %v", err)
	}

	// 4. Typed-storage vector collection -> preserved via default --preserve-typed-storage.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "vecs",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
			ColumnStore: &collections.ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: collections.ColumnRetainedPayloadNonColumn,
				Reconstruction:  collections.ColumnReconstructionRetainedPayloadAndColumns,
				Columns: []collections.ColumnStoreColumn{
					{
						Name:       "embedding",
						Path:       "embedding",
						ValueType:  collections.ColumnStoreValueFloat32Vector,
						Owner:      collections.TypedStorageOwnerColumnPart,
						VectorDims: 4,
					},
				},
			},
		},
		VectorIndexes: []collections.VectorIndexDefinition{
			{
				Name:       "emb_idx",
				Field:      "embedding",
				Metric:     collections.VectorMetricCosine,
				Dimensions: 4,
				Strategy:   collections.VectorIndexStrategyColumnGraph,
			},
		},
	}); err != nil {
		_ = cleanup()
		t.Fatalf("create vecs: %v", err)
	}
	vecCol, err := mgr.OpenCollection("vecs")
	if err != nil {
		_ = cleanup()
		t.Fatalf("open vecs: %v", err)
	}
	if _, err := vecCol.InsertBatch(
		[][]byte{[]byte("v1"), []byte("v2")},
		[][]byte{[]byte(`{"label":"one","embedding":[1,0,0,0]}`), []byte(`{"label":"two","embedding":[0,1,0,0]}`)},
	); err != nil {
		_ = cleanup()
		t.Fatalf("insert vecs: %v", err)
	}
	if _, err := vecCol.RebuildVectorIndex("emb_idx"); err != nil {
		_ = cleanup()
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	if err := mgr.FlushAll(); err != nil {
		_ = cleanup()
		t.Fatalf("FlushAll: %v", err)
	}
	if err := mgr.CheckpointStorage(); err != nil {
		_ = cleanup()
		t.Fatalf("CheckpointStorage: %v", err)
	}
	if err := cleanup(); err != nil {
		t.Fatalf("cleanup src: %v", err)
	}

	// Export via CLI to a .jsonl.zst file (default read-only open!).
	exportPath := filepath.Join(t.TempDir(), "migration.jsonl.zst")
	var expStdout, expStderr bytes.Buffer
	if err := execCollectionsExportJSONL(
		srcDir,
		[]string{"--compression", "zstd", "--out", exportPath},
		&expStdout,
		&expStderr,
	); err != nil {
		t.Fatalf("execCollectionsExportJSONL: %v (stderr=%s)", err, expStderr.String())
	}
	if !strings.Contains(expStderr.String(), "collections=4 documents=6") {
		t.Fatalf("unexpected export summary: %q", expStderr.String())
	}

	// Import into a brand-new DB via CLI with --target-format, --format-override, --command-wal.
	dstDir := t.TempDir()
	var impStdout, impStderr bytes.Buffer
	if err := execCollectionsImportJSONL(
		dstDir,
		[]string{
			"--in", exportPath,
			"--target-format", "template-v1",
			"--format-override", "keep_json=json",
			"--preserve-bson=true",
			"--preserve-typed-storage=true",
			"--batch-size", "2",
			"--command-wal",
		},
		nil,
		&impStdout,
		&impStderr,
	); err != nil {
		t.Fatalf("execCollectionsImportJSONL: %v (stderr=%s)", err, impStderr.String())
	}
	if !strings.Contains(impStdout.String(), "imported collections=4 documents=6") {
		t.Fatalf("unexpected import summary: %q", impStdout.String())
	}

	// Re-importing without --allow-overwrite must fail closed.
	var failOut, failErr bytes.Buffer
	if err := execCollectionsImportJSONL(
		dstDir,
		[]string{"--in", exportPath, "--target-format", "template-v1", "--format-override", "keep_json=json", "--command-wal"},
		nil,
		&failOut,
		&failErr,
	); err == nil {
		t.Fatalf("expected non-empty target rejection without --allow-overwrite")
	}

	// Re-importing with --allow-overwrite succeeds.
	if err := execCollectionsImportJSONL(
		dstDir,
		[]string{"--in", exportPath, "--target-format", "template-v1", "--format-override", "keep_json=json", "--allow-overwrite", "--command-wal"},
		nil,
		&failOut,
		&failErr,
	); err != nil {
		t.Fatalf("expected --allow-overwrite import to succeed, got %v", err)
	}

	// Reopen destination DB and verify formats + vector search + BSON parity.
	dstBackend, dstCleanup, err := treedb.OpenBackend(treedb.Options{Dir: dstDir, ReadOnly: true})
	if err != nil {
		t.Fatalf("reopen dst: %v", err)
	}
	defer func() { _ = dstCleanup() }()
	dstMgr := collections.NewCollectionManager(dstBackend)

	reDocs, err := dstMgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("open dst docs: %v", err)
	}
	if reDocs.Meta().Options.DocumentFormat != collections.DocumentFormatTemplateV1 {
		t.Fatalf("dst docs format = %q, want template-v1", reDocs.Meta().Options.DocumentFormat)
	}

	reKeep, err := dstMgr.OpenCollection("keep_json")
	if err != nil {
		t.Fatalf("open dst keep_json: %v", err)
	}
	if reKeep.Meta().Options.DocumentFormat != collections.DocumentFormatDefault {
		t.Fatalf("dst keep_json format = %q, want default(json)", reKeep.Meta().Options.DocumentFormat)
	}

	reBSON, err := dstMgr.OpenCollection("bson_col")
	if err != nil {
		t.Fatalf("open dst bson_col: %v", err)
	}
	if reBSON.Meta().Options.DocumentFormat != collections.DocumentFormatBSON {
		t.Fatalf("dst bson_col format = %q, want bson", reBSON.Meta().Options.DocumentFormat)
	}
	gotBSON, err := reBSON.Get([]byte("b1"))
	if err != nil || !bytes.Equal(gotBSON, bsonDoc) {
		t.Fatalf("dst bson_col Get mismatch: err=%v got=%x want=%x", err, gotBSON, bsonDoc)
	}

	reVecs, err := dstMgr.OpenCollection("vecs")
	if err != nil {
		t.Fatalf("open dst vecs: %v", err)
	}
	gotV1, err := reVecs.Get([]byte("v1"))
	if err != nil {
		t.Fatalf("dst vecs Get(v1): %v", err)
	}
	var parsed struct {
		Embedding []float32 `json:"embedding"`
	}
	if err := json.Unmarshal(gotV1, &parsed); err != nil || len(parsed.Embedding) != 4 || parsed.Embedding[0] != 1 {
		t.Fatalf("dst vecs reconstructed v1 unexpected: %s (err=%v)", string(gotV1), err)
	}
	vecResp, err := reVecs.SearchVectorIndex(collections.VectorIndexSearchOptions{
		IndexName: "emb_idx",
		Query:     []float32{1, 0, 0, 0},
		TopK:      1,
	})
	if err != nil || len(vecResp.Results) != 1 || string(vecResp.Results[0].ID) != "v1" {
		t.Fatalf("dst vecs SearchVectorIndex unexpected: resp=%+v err=%v", vecResp, err)
	}

	// Also verify stdout/stdin piping with --collections filter.
	var pipeBuf, pipeErr bytes.Buffer
	if err := execCollectionsExportJSONL(
		srcDir,
		[]string{"--collections", "docs", "--compression", "gzip", "--out", "-"},
		&pipeBuf,
		&pipeErr,
	); err != nil {
		t.Fatalf("pipe export: %v", err)
	}
	pipeDst := t.TempDir()
	var pipeImpOut, pipeImpErr bytes.Buffer
	if err := execCollectionsImportJSONL(
		pipeDst,
		[]string{"--in", "-"},
		bytes.NewReader(pipeBuf.Bytes()),
		&pipeImpOut,
		&pipeImpErr,
	); err != nil {
		t.Fatalf("pipe import: %v", err)
	}
	if !strings.Contains(pipeImpOut.String(), "imported collections=1 documents=2") {
		t.Fatalf("unexpected pipe import summary: %q", pipeImpOut.String())
	}
}
