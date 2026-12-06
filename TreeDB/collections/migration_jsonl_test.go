package collections

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func openMigrationTestDBAt(t *testing.T, dir string) *backenddb.DB {
	t.Helper()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open db %s: %v", dir, err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func openMigrationCommandWALTestDBAt(t *testing.T, dir string) *backenddb.DB {
	t.Helper()
	db, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		CommandWAL: true,
	})
	if err != nil {
		t.Fatalf("open command-wal db %s: %v", dir, err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func boolPtr(v bool) *bool { return &v }

func TestAppendTemplateV1StoredDocumentJSON_ParityWithStdlib(t *testing.T) {
	db := openMigrationTestDBAt(t, t.TempDir())
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "parity",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("parity")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Build both unslotted (< td1sSlottedMinFields) and slotted (>= td1sSlottedMinFields)
	// documents covering every JSON value type, special HTML/control/Unicode escapes,
	// dotted keys, arbitrary UTF-8 keys, float64 edge values, and exact json.Number
	// integers/uint64s.
	docs := []struct {
		name   string
		fields []string
		values []any
	}{
		{
			name:   "unslotted_empty",
			fields: nil,
			values: nil,
		},
		{
			name:   "unslotted_scalars",
			fields: []string{"b", "n", "s"},
			values: []any{true, nil, "hello \"world\" \\ \n\r\t\x00\x08\x0c\x1f <tag>&\u2028\u2029 🚀 日本語"},
		},
		{
			name:   "unslotted_invalid_utf8",
			fields: []string{"bad"},
			values: []any{string([]byte{'a', 0xff, 0xfe, 'b'})},
		},
		{
			name:   "slotted_all_types_nested_and_dotted",
			fields: []string{"a.b.c", "arr", "bool_f", "bool_t", "f_exp_neg", "f_exp_pos", "f_neg", "f_zero", "i64", "nested_slotted", "nested_unslotted", "null_v", "u64", "ключ", "键.子"},
			values: []any{
				"dotted-val",
				[]any{nil, true, false, int64(-9007199254740993), uint64(18446744073709551615), 3.141592653589793, "arr-str", []any{1, 2, 3}, map[string]any{"k": "v"}},
				false,
				true,
				1.25e-9,
				2.5e22,
				-42.5,
				0.0,
				int64(-9223372036854775808),
				map[string]any{"f1": 1, "f2": "two", "f3": true, "f4": nil, "f5": []any{"x", "y"}},
				map[string]any{"k1": "v1", "k2": json.Number("123456789012345678901234567890")},
				nil,
				uint64(18446744073709551615),
				"cyrillic",
				"cjk-dotted",
			},
		},
	}

	var enc TemplateV1Encoder
	ids := make([][]byte, 0, len(docs))
	encodedDocs := make([][]byte, 0, len(docs))
	for i, tc := range docs {
		raw, err := enc.EncodeDocument(tc.fields, tc.values)
		if err != nil {
			t.Fatalf("%s EncodeDocument: %v", tc.name, err)
		}
		ids = append(ids, []byte(fmt.Sprintf("%02d-%s", i, tc.name)))
		encodedDocs = append(encodedDocs, raw)
	}
	if _, err := col.InsertBatchWithTemplateV1Encoder(ids, encodedDocs, &enc); err != nil {
		t.Fatalf("InsertBatchWithTemplateV1Encoder: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()

	snap := db.AcquireSnapshot()
	defer func() { _ = snap.Close() }()
	catalog, err := col.catalogForSnapshot(snap)
	if err != nil {
		t.Fatalf("catalogForSnapshot: %v", err)
	}
	resolver := &templateV1SnapshotResolver{
		snap:   snap,
		rootID: catalog.rootID(collectionTemplateRootName(catalog.meta.Name)),
		byID:   make(map[uint64]*templateV1Template),
		byHash: make(map[[32]byte]*templateV1Template),
	}

	var scratch []byte
	for i, tc := range docs {
		t.Run(tc.name, func(t *testing.T) {
			stored, err := col.Get(ids[i])
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			// Reference output via old map[string]any + encoding/json.Marshal path.
			obj, err := templateV1StoredDocumentObject(stored, resolver)
			if err != nil {
				t.Fatalf("templateV1StoredDocumentObject: %v", err)
			}
			wantJSON, err := json.Marshal(obj)
			if err != nil {
				t.Fatalf("stdlib json.Marshal: %v", err)
			}

			gotDirect, err := mat.StoredDocumentJSON(stored)
			if err != nil {
				t.Fatalf("StoredDocumentJSON: %v", err)
			}
			if !bytes.Equal(gotDirect, wantJSON) {
				t.Fatalf("StoredDocumentJSON mismatch:\n got: %s\nwant: %s", string(gotDirect), string(wantJSON))
			}

			scratch, err = mat.MaterializeJSONInto(scratch, stored)
			if err != nil {
				t.Fatalf("MaterializeJSONInto: %v", err)
			}
			if !bytes.Equal(scratch, wantJSON) {
				t.Fatalf("MaterializeJSONInto mismatch:\n got: %s\nwant: %s", string(scratch), string(wantJSON))
			}
		})
	}

	// Also verify wide (>64 KiB uint32 offset table) slotted TD1D directly.
	t.Run("slotted_wide_over_64k", func(t *testing.T) {
		bigStr := strings.Repeat("wide-slotted-payload-<>&\"'\n\t", 2800) // > 64 KiB
		rawInsert, err := EncodeTemplateV1Document(
			[]string{"a", "big", "c", "d", "e"},
			[]any{int64(1), bigStr, true, nil, map[string]any{"tail": "ok"}},
		)
		if err != nil {
			t.Fatalf("EncodeTemplateV1Document: %v", err)
		}
		prepared, _, _, memResolver, err := prepareTemplateV1InsertDocuments([][]byte{rawInsert}, nil, false, false)
		if err != nil {
			t.Fatalf("prepareTemplateV1InsertDocuments: %v", err)
		}
		obj, err := templateV1StoredDocumentObject(prepared[0], memResolver)
		if err != nil {
			t.Fatalf("templateV1StoredDocumentObject: %v", err)
		}
		wantJSON, err := json.Marshal(obj)
		if err != nil {
			t.Fatalf("stdlib json.Marshal: %v", err)
		}
		gotJSON, err := appendTemplateV1StoredDocumentJSON(nil, prepared[0], memResolver)
		if err != nil {
			t.Fatalf("appendTemplateV1StoredDocumentJSON: %v", err)
		}
		if !bytes.Equal(gotJSON, wantJSON) {
			t.Fatalf("wide slotted JSON mismatch (got len=%d want len=%d)", len(gotJSON), len(wantJSON))
		}
	})

	// Verify NaN/Inf float64 fails closed just like encoding/json.Marshal.
	for _, bad := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if _, err := appendTemplateV1Float64JSON(nil, bad); err == nil {
			t.Fatalf("expected error for non-finite float64 %v", bad)
		}
	}
}

func assertJSONEqual(t *testing.T, label string, got, want []byte) {
	t.Helper()
	var g, w, extra any
	decG := json.NewDecoder(bytes.NewReader(got))
	decG.UseNumber()
	if err := decG.Decode(&g); err != nil {
		t.Fatalf("%s decode got JSON (%s): %v", label, string(got), err)
	}
	if err := decG.Decode(&extra); !errors.Is(err, io.EOF) {
		t.Fatalf("%s got JSON has trailing data (%s): %v", label, string(got), err)
	}
	decW := json.NewDecoder(bytes.NewReader(want))
	decW.UseNumber()
	if err := decW.Decode(&w); err != nil {
		t.Fatalf("%s decode want JSON (%s): %v", label, string(want), err)
	}
	if err := decW.Decode(&extra); !errors.Is(err, io.EOF) {
		t.Fatalf("%s want JSON has trailing data (%s): %v", label, string(want), err)
	}
	if !reflect.DeepEqual(g, w) {
		t.Fatalf("%s JSON mismatch:\n got: %s\nwant: %s", label, string(got), string(want))
	}
}

func TestMigrationJSONL_FormatRoundTripsAndReopen(t *testing.T) {
	cases := []struct {
		name         string
		sourceFormat DocumentFormat
		targetFormat DocumentFormat
		compression  JSONLCompression
	}{
		{name: "json_to_json_none", sourceFormat: DocumentFormatJSON, targetFormat: DocumentFormatJSON, compression: JSONLCompressionNone},
		{name: "json_to_template_v1_zstd", sourceFormat: DocumentFormatJSON, targetFormat: DocumentFormatTemplateV1, compression: JSONLCompressionZstd},
		{name: "template_v1_to_json_gzip", sourceFormat: DocumentFormatTemplateV1, targetFormat: DocumentFormatJSON, compression: JSONLCompressionGzip},
		{name: "template_v1_to_template_v1_zstd", sourceFormat: DocumentFormatTemplateV1, targetFormat: DocumentFormatTemplateV1, compression: JSONLCompressionZstd},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srcDir := t.TempDir()
			srcDB := openMigrationTestDBAt(t, srcDir)
			srcMgr := NewCollectionManager(srcDB)

			meta := &CollectionMeta{
				Name: "articles",
				Options: CollectionOptions{
					DocumentFormat: tc.sourceFormat,
				},
				Indexes: []IndexDefinition{
					{Name: "category_idx", Field: "category", ValueType: IndexValueString},
					{Name: "score_idx", Field: "score", ValueType: IndexValueInt64},
				},
				TextIndexes: []TextIndexDefinition{
					{
						Name:    "body_text",
						Fields:  []TextIndexField{{Field: "title", Weight: 2.0}, {Field: "body", Weight: 1.0}},
						Version: TextIndexVersionV2,
					},
				},
			}
			if _, err := srcMgr.CreateCollection(meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			srcCol, err := srcMgr.OpenCollection("articles")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			// Include arbitrary binary IDs, dotted UTF-8 keys, and pretty-printed JSON.
			testRecords := []struct {
				id  []byte
				doc []byte
			}{
				{
					id:  []byte{0x00, 0xff, 0x01, 'b', 'i', 'n'},
					doc: []byte("{\n  \"title\": \"TreeDB Migration Guide\",\n  \"body\": \"portable streaming jsonl zstd checksum\",\n  \"category\": \"storage\",\n  \"score\": 95,\n  \"meta.v1\": \"dotted-key\",\n  \"ключ\": \"значение\"\n}"),
				},
				{
					id:  []byte("doc-utf8-🚀"),
					doc: []byte(`{"title":"Zero Map TemplateV1","body":"fast streaming materialization without maps","category":"perf","score":88,"nested":{"a":1,"b":[true,null,"<ok>&"]}}`),
				},
				{
					id:  []byte{0x00},
					doc: []byte(`{"title":"Binary Zero Key","body":"storage engine compaction and checksums","category":"storage","score":72}`),
				},
			}

			var enc TemplateV1Encoder
			ids := make([][]byte, len(testRecords))
			docs := make([][]byte, len(testRecords))
			for i, rec := range testRecords {
				ids[i] = rec.id
				if tc.sourceFormat == DocumentFormatTemplateV1 {
					encoded, err := enc.EncodeDocumentJSON(rec.doc)
					if err != nil {
						t.Fatalf("EncodeDocumentJSON[%d]: %v", i, err)
					}
					docs[i] = encoded
				} else {
					docs[i] = rec.doc
				}
			}
			if tc.sourceFormat == DocumentFormatTemplateV1 {
				if _, err := srcCol.InsertBatchWithTemplateV1Encoder(ids, docs, &enc); err != nil {
					t.Fatalf("InsertBatchWithTemplateV1Encoder: %v", err)
				}
			} else {
				if _, err := srcCol.InsertBatch(ids, docs); err != nil {
					t.Fatalf("InsertBatch: %v", err)
				}
			}
			if err := srcMgr.FlushAll(); err != nil {
				t.Fatalf("src FlushAll: %v", err)
			}
			if err := srcDB.Checkpoint(); err != nil {
				t.Fatalf("src Checkpoint: %v", err)
			}

			var buf bytes.Buffer
			expStats, err := ExportManagerJSONL(srcMgr, &buf, ExportJSONLOptions{
				Compression: tc.compression,
			})
			if err != nil {
				t.Fatalf("ExportManagerJSONL: %v", err)
			}
			if err := srcDB.Close(); err != nil {
				t.Fatalf("close src db: %v", err)
			}
			if expStats.Collections != 1 || expStats.Documents != int64(len(testRecords)) {
				t.Fatalf("unexpected export stats: %+v", expStats)
			}
			if expStats.BytesWritten != int64(buf.Len()) || expStats.SHA256 == "" {
				t.Fatalf("unexpected export bytes/sha: %+v", expStats)
			}

			// Import into a brand-new DB with auto-detected compression!
			dstDir := t.TempDir()
			dstDB := openMigrationTestDBAt(t, dstDir)
			dstMgr := NewCollectionManager(dstDB)
			impStats, err := ImportManagerJSONL(dstMgr, bytes.NewReader(buf.Bytes()), ImportJSONLOptions{
				TargetDocumentFormat: tc.targetFormat,
				BatchSize:            2, // force multi-batch import
			})
			if err != nil {
				t.Fatalf("ImportManagerJSONL: %v", err)
			}
			if impStats.Collections != 1 || impStats.Documents != expStats.Documents || impStats.SHA256 != expStats.SHA256 {
				t.Fatalf("import stats mismatch: got %+v, export %+v", impStats, expStats)
			}
			if impStats.CollectionFormats["articles"] != tc.targetFormat {
				t.Fatalf("expected effective format %q, got %q", tc.targetFormat, impStats.CollectionFormats["articles"])
			}
			if err := dstDB.Close(); err != nil {
				t.Fatalf("close dst db: %v", err)
			}

			// Reopen destination DB from scratch and verify documents, format,
			// secondary index range lookup, and text-v2 search!
			reopenedDB := openMigrationTestDBAt(t, dstDir)
			defer func() { _ = reopenedDB.Close() }()
			reopenedMgr := NewCollectionManager(reopenedDB)
			reopenedCol, err := reopenedMgr.OpenCollection("articles")
			if err != nil {
				t.Fatalf("reopen OpenCollection: %v", err)
			}
			if gotFmt := normalizedDocumentFormat(reopenedCol.Meta().Options.DocumentFormat); gotFmt != tc.targetFormat {
				t.Fatalf("reopened format = %q, want %q", gotFmt, tc.targetFormat)
			}

			mat, err := reopenedCol.NewStoredDocumentJSONMaterializer()
			if err != nil {
				t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
			}
			defer func() { _ = mat.Close() }()

			for i, rec := range testRecords {
				stored, err := reopenedCol.Get(rec.id)
				if err != nil {
					t.Fatalf("reopened Get[%d]: %v", i, err)
				}
				gotJSON, err := mat.StoredDocumentJSON(stored)
				if err != nil {
					t.Fatalf("reopened StoredDocumentJSON[%d]: %v", i, err)
				}
				assertJSONEqual(t, fmt.Sprintf("doc[%d]", i), gotJSON, rec.doc)
			}

			// Verify secondary scalar index works after reopen.
			storageIDs, truncated, err := reopenedCol.FindByIndexRange("category_idx", IndexRangeOptions{
				Lower: IndexRangeBound{Value: "storage", Inclusive: true},
				Upper: IndexRangeBound{Value: "storage", Inclusive: true},
			})
			if err != nil || truncated {
				t.Fatalf("FindByIndexRange: err=%v truncated=%v", err, truncated)
			}
			if len(storageIDs) != 2 {
				t.Fatalf("category_idx storage count = %d, want 2", len(storageIDs))
			}

			// Verify text-v2 search works after reopen.
			textResp, err := reopenedCol.SearchText(TextSearchOptions{
				IndexName: "body_text",
				Query:     "streaming checksum",
				TopK:      5,
			})
			if err != nil {
				t.Fatalf("SearchText: %v", err)
			}
			if len(textResp.Results) == 0 {
				t.Fatalf("SearchText returned no results after migration + reopen")
			}
			if !bytes.Equal(textResp.Results[0].DocumentID, testRecords[0].id) {
				t.Fatalf("SearchText top hit = %x, want %x", textResp.Results[0].DocumentID, testRecords[0].id)
			}
		})
	}
}

func TestMigrationJSONL_PreserveBSONAndTypedStorageVectorReopen(t *testing.T) {
	srcDir := t.TempDir()
	srcDB := openMigrationCommandWALTestDBAt(t, srcDir)
	srcMgr := NewCollectionManager(srcDB)

	// 1. Plain JSON collection (should upgrade to template-v1)
	if _, err := srcMgr.CreateCollection(&CollectionMeta{
		Name: "plain_json",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("create plain_json: %v", err)
	}
	plainCol, err := srcMgr.OpenCollection("plain_json")
	if err != nil {
		t.Fatalf("open plain_json: %v", err)
	}
	if _, err := plainCol.InsertBatch([][]byte{[]byte("p1")}, [][]byte{[]byte(`{"k":"v","n":42}`)}); err != nil {
		t.Fatalf("insert plain_json: %v", err)
	}

	// 2. BSON collection (should stay BSON when TargetDocumentFormat=template-v1 with default PreserveBSON=true)
	if _, err := srcMgr.CreateCollection(&CollectionMeta{
		Name: "bson_docs",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatBSON,
		},
		Indexes: []IndexDefinition{
			{Name: "tag_idx", Field: "tag", ValueType: IndexValueString},
		},
	}); err != nil {
		t.Fatalf("create bson_docs: %v", err)
	}
	bsonCol, err := srcMgr.OpenCollection("bson_docs")
	if err != nil {
		t.Fatalf("open bson_docs: %v", err)
	}
	oid := bson.NewObjectID()
	ts := bson.NewDateTimeFromTime(time.Date(2026, 6, 15, 12, 30, 0, 0, time.UTC))
	bsonPayload, err := bson.Marshal(bson.D{
		{Key: "_id", Value: oid},
		{Key: "tag", Value: "alpha"},
		{Key: "count32", Value: int32(7)},
		{Key: "count64", Value: int64(9007199254740999)},
		{Key: "created_at", Value: ts},
		{Key: "raw", Value: bson.Binary{Subtype: 0x00, Data: []byte{0xDE, 0xAD, 0xBE, 0xEF}}},
	})
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	if _, err := bsonCol.InsertBatch([][]byte{[]byte("b1")}, [][]byte{bsonPayload}); err != nil {
		t.Fatalf("insert bson_docs: %v", err)
	}

	// 3. Typed-storage collection with NonColumn retained payload, float32 vector column, and column_graph VectorIndex.
	// Should stay JSON (source format) when TargetDocumentFormat=template-v1 with default PreserveTypedStorage=true!
	vecMeta := &CollectionMeta{
		Name: "embeddings",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: ColumnRetainedPayloadNonColumn,
				Reconstruction:  ColumnReconstructionRetainedPayloadAndColumns,
				Columns: []ColumnStoreColumn{
					{
						Name:       "embedding",
						Path:       "embedding",
						ValueType:  ColumnStoreValueFloat32Vector,
						Owner:      TypedStorageOwnerColumnPart,
						VectorDims: 4,
					},
				},
			},
		},
		VectorIndexes: []VectorIndexDefinition{
			{
				Name:       "emb_idx",
				Field:      "embedding",
				Metric:     VectorMetricCosine,
				Dimensions: 4,
				Strategy:   VectorIndexStrategyColumnGraph,
			},
		},
	}
	if _, err := srcMgr.CreateCollection(vecMeta); err != nil {
		t.Fatalf("create embeddings: %v", err)
	}
	vecCol, err := srcMgr.OpenCollection("embeddings")
	if err != nil {
		t.Fatalf("open embeddings: %v", err)
	}
	vecDocs := []struct {
		id  string
		vec []float32
		doc string
	}{
		{id: "v1", vec: []float32{1, 0, 0, 0}, doc: `{"label":"x-axis","embedding":[1,0,0,0]}`},
		{id: "v2", vec: []float32{0, 1, 0, 0}, doc: `{"label":"y-axis","embedding":[0,1,0,0]}`},
		{id: "v3", vec: []float32{0.9, 0.1, 0, 0}, doc: `{"label":"near-x","embedding":[0.9,0.1,0,0]}`},
		{id: "v4", vec: []float32{0, 0, 1, 0}, doc: `{"label":"z-axis","embedding":[0,0,1,0]}`},
	}
	vIDs := make([][]byte, len(vecDocs))
	vPayloads := make([][]byte, len(vecDocs))
	for i, vd := range vecDocs {
		vIDs[i] = []byte(vd.id)
		vPayloads[i] = []byte(vd.doc)
	}
	if _, err := vecCol.InsertBatch(vIDs, vPayloads); err != nil {
		t.Fatalf("insert embeddings: %v", err)
	}
	if _, err := vecCol.RebuildVectorIndex("emb_idx"); err != nil {
		t.Fatalf("src RebuildVectorIndex: %v", err)
	}
	if err := srcMgr.FlushAll(); err != nil {
		t.Fatalf("src FlushAll: %v", err)
	}
	if err := srcDB.Checkpoint(); err != nil {
		t.Fatalf("src Checkpoint: %v", err)
	}

	// Verify source meta actually has runtime typed-storage manifest populated
	// (the exact fields that must be stripped during migration!).
	if gotCS := vecCol.Meta().Options.ColumnStore; gotCS == nil || gotCS.ActiveManifest == nil {
		t.Fatalf("expected source typed-storage ActiveManifest to be populated before export")
	}

	var stream bytes.Buffer
	expStats, err := ExportManagerJSONL(srcMgr, &stream, ExportJSONLOptions{
		Compression: JSONLCompressionZstd,
	})
	if err != nil {
		t.Fatalf("ExportManagerJSONL: %v", err)
	}
	if err := srcDB.Close(); err != nil {
		t.Fatalf("close src db: %v", err)
	}
	if expStats.Collections != 3 || expStats.Documents != 6 {
		t.Fatalf("unexpected export stats: %+v", expStats)
	}

	// Import with TargetDocumentFormat=template-v1 and defaults (PreserveBSON=true, PreserveTypedStorage=true).
	dstDir := t.TempDir()
	dstDB := openMigrationCommandWALTestDBAt(t, dstDir)
	dstMgr := NewCollectionManager(dstDB)
	impStats, err := ImportManagerJSONL(dstMgr, bytes.NewReader(stream.Bytes()), ImportJSONLOptions{
		TargetDocumentFormat: DocumentFormatTemplateV1,
	})
	if err != nil {
		t.Fatalf("ImportManagerJSONL: %v", err)
	}
	if impStats.CollectionFormats["plain_json"] != DocumentFormatTemplateV1 {
		t.Fatalf("plain_json format = %q, want template-v1", impStats.CollectionFormats["plain_json"])
	}
	if impStats.CollectionFormats["bson_docs"] != DocumentFormatBSON {
		t.Fatalf("bson_docs format = %q, want bson", impStats.CollectionFormats["bson_docs"])
	}
	if impStats.CollectionFormats["embeddings"] != DocumentFormatJSON {
		t.Fatalf("embeddings format = %q, want json", impStats.CollectionFormats["embeddings"])
	}
	if err := dstDB.Close(); err != nil {
		t.Fatalf("close dst db: %v", err)
	}

	// Reopen destination DB and verify ALL 3 collections!
	reopenedDB := openMigrationCommandWALTestDBAt(t, dstDir)
	defer func() { _ = reopenedDB.Close() }()
	reopenedMgr := NewCollectionManager(reopenedDB)

	// 1. Verify BSON round-trip preserved exact BSON types (ObjectID, Int32, Int64, DateTime, Binary).
	reopenedBSON, err := reopenedMgr.OpenCollection("bson_docs")
	if err != nil {
		t.Fatalf("reopen bson_docs: %v", err)
	}
	gotBSON, err := reopenedBSON.Get([]byte("b1"))
	if err != nil {
		t.Fatalf("reopened bson Get: %v", err)
	}
	if !bytes.Equal(gotBSON, bsonPayload) {
		t.Fatalf("BSON bytes differed after canonical ExtJSON round-trip:\n got: %x\nwant: %x", gotBSON, bsonPayload)
	}

	// 2. Verify typed-storage float32 vectors reconstructed cleanly via Get AND vector index is queryable!
	reopenedVec, err := reopenedMgr.OpenCollection("embeddings")
	if err != nil {
		t.Fatalf("reopen embeddings: %v", err)
	}
	for _, vd := range vecDocs {
		gotDoc, err := reopenedVec.Get([]byte(vd.id))
		if err != nil {
			t.Fatalf("reopened embeddings Get(%q): %v", vd.id, err)
		}
		var parsed struct {
			Label     string    `json:"label"`
			Embedding []float32 `json:"embedding"`
		}
		if err := json.Unmarshal(gotDoc, &parsed); err != nil {
			t.Fatalf("unmarshal reconstructed doc %q (%s): %v", vd.id, string(gotDoc), err)
		}
		if len(parsed.Embedding) != len(vd.vec) {
			t.Fatalf("doc %q vector len = %d, want %d (doc=%s)", vd.id, len(parsed.Embedding), len(vd.vec), string(gotDoc))
		}
		for i := range vd.vec {
			if math.Abs(float64(parsed.Embedding[i]-vd.vec[i])) > 1e-5 {
				t.Fatalf("doc %q vector[%d] = %v, want %v", vd.id, i, parsed.Embedding[i], vd.vec[i])
			}
		}
	}

	vecResp, err := reopenedVec.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName: "emb_idx",
		Query:     []float32{1, 0, 0, 0},
		TopK:      2,
	})
	if err != nil {
		t.Fatalf("reopened SearchVectorIndex: %v", err)
	}
	if len(vecResp.Results) != 2 {
		t.Fatalf("SearchVectorIndex returned %d results, want 2", len(vecResp.Results))
	}
	if string(vecResp.Results[0].ID) != "v1" || string(vecResp.Results[1].ID) != "v3" {
		t.Fatalf("SearchVectorIndex top-2 = [%q, %q], want [\"v1\", \"v3\"]", vecResp.Results[0].ID, vecResp.Results[1].ID)
	}
}

func TestMigrationJSONL_SingleCollectionAndOverrides(t *testing.T) {
	srcDB := openMigrationTestDBAt(t, t.TempDir())
	defer func() { _ = srcDB.Close() }()
	srcMgr := NewCollectionManager(srcDB)

	for _, name := range []string{"col_a", "col_b"} {
		if _, err := srcMgr.CreateCollection(&CollectionMeta{Name: name}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
		col, err := srcMgr.OpenCollection(name)
		if err != nil {
			t.Fatalf("OpenCollection(%s): %v", name, err)
		}
		if _, err := col.InsertBatch([][]byte{[]byte("id1")}, [][]byte{[]byte(`{"col":"` + name + `"}`)}); err != nil {
			t.Fatalf("InsertBatch(%s): %v", name, err)
		}
	}

	// Single-collection export -> single-collection import.
	colA, err := srcMgr.OpenCollection("col_a")
	if err != nil {
		t.Fatalf("OpenCollection(col_a): %v", err)
	}
	var singleBuf bytes.Buffer
	if _, err := ExportCollectionJSONL(colA, &singleBuf, ExportJSONLOptions{Compression: JSONLCompressionGzip}); err != nil {
		t.Fatalf("ExportCollectionJSONL: %v", err)
	}
	dstSingleDB := openMigrationTestDBAt(t, t.TempDir())
	defer func() { _ = dstSingleDB.Close() }()
	dstSingleMgr := NewCollectionManager(dstSingleDB)
	impStats, err := ImportCollectionJSONL(dstSingleMgr, bytes.NewReader(singleBuf.Bytes()), ImportJSONLOptions{
		CollectionFormatOverrides: map[string]DocumentFormat{"col_a": DocumentFormatTemplateV1},
	})
	if err != nil {
		t.Fatalf("ImportCollectionJSONL: %v", err)
	}
	if impStats.Collections != 1 || impStats.CollectionFormats["col_a"] != DocumentFormatTemplateV1 {
		t.Fatalf("unexpected single-collection import stats: %+v", impStats)
	}

	// Multi-collection stream must fail closed in ImportCollectionJSONL.
	var multiBuf bytes.Buffer
	if _, err := ExportManagerJSONL(srcMgr, &multiBuf, ExportJSONLOptions{}); err != nil {
		t.Fatalf("ExportManagerJSONL: %v", err)
	}
	dstMultiDB := openMigrationTestDBAt(t, t.TempDir())
	defer func() { _ = dstMultiDB.Close() }()
	if _, err := ImportCollectionJSONL(NewCollectionManager(dstMultiDB), bytes.NewReader(multiBuf.Bytes()), ImportJSONLOptions{}); err == nil {
		t.Fatalf("expected ImportCollectionJSONL to reject multi-collection stream")
	}

	// Per-collection override takes precedence over TargetDocumentFormat.
	dstOverrideDB := openMigrationTestDBAt(t, t.TempDir())
	defer func() { _ = dstOverrideDB.Close() }()
	overStats, err := ImportManagerJSONL(NewCollectionManager(dstOverrideDB), bytes.NewReader(multiBuf.Bytes()), ImportJSONLOptions{
		TargetDocumentFormat:      DocumentFormatTemplateV1,
		CollectionFormatOverrides: map[string]DocumentFormat{"col_b": DocumentFormatJSON},
	})
	if err != nil {
		t.Fatalf("ImportManagerJSONL with override: %v", err)
	}
	if overStats.CollectionFormats["col_a"] != DocumentFormatTemplateV1 || overStats.CollectionFormats["col_b"] != DocumentFormatJSON {
		t.Fatalf("unexpected override formats: %+v", overStats.CollectionFormats)
	}
}

func TestMigrationJSONL_FailClosedNegativeCases(t *testing.T) {
	// Export a valid baseline stream first.
	srcDB := openMigrationTestDBAt(t, t.TempDir())
	defer func() { _ = srcDB.Close() }()
	srcMgr := NewCollectionManager(srcDB)
	if _, err := srcMgr.CreateCollection(&CollectionMeta{Name: "items"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := srcMgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("k1"), []byte("k2")},
		[][]byte{[]byte(`{"a":1}`), []byte(`{"a":2}`)},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	var validBuf bytes.Buffer
	if _, err := ExportManagerJSONL(srcMgr, &validBuf, ExportJSONLOptions{Compression: JSONLCompressionNone}); err != nil {
		t.Fatalf("ExportManagerJSONL: %v", err)
	}
	validLines := strings.Split(strings.TrimSuffix(validBuf.String(), "\n"), "\n")
	if len(validLines) != 5 {
		t.Fatalf("expected 5 lines (header, collection, 2 docs, trailer), got %d", len(validLines))
	}

	t.Run("truncated_missing_trailer", func(t *testing.T) {
		truncated := strings.Join(validLines[:4], "\n") + "\n"
		dstDB := openMigrationTestDBAt(t, t.TempDir())
		defer func() { _ = dstDB.Close() }()
		_, err := ImportManagerJSONL(NewCollectionManager(dstDB), strings.NewReader(truncated), ImportJSONLOptions{})
		if err == nil || !strings.Contains(err.Error(), "trailer") {
			t.Fatalf("expected missing trailer error, got %v", err)
		}
	})

	t.Run("corrupted_sha256", func(t *testing.T) {
		lines := append([]string(nil), validLines...)
		lines[4] = strings.Replace(lines[4], `"sha256":"`, `"sha256":"0000`, 1)
		// Keep valid JSON length by trimming 4 chars from hex end.
		idx := strings.LastIndex(lines[4], `"}`)
		lines[4] = lines[4][:idx-4] + `"}`
		dstDB := openMigrationTestDBAt(t, t.TempDir())
		defer func() { _ = dstDB.Close() }()
		_, err := ImportManagerJSONL(NewCollectionManager(dstDB), strings.NewReader(strings.Join(lines, "\n")+"\n"), ImportJSONLOptions{})
		if err == nil || !strings.Contains(err.Error(), "sha256") {
			t.Fatalf("expected sha256 mismatch error, got %v", err)
		}
	})

	t.Run("wrong_doc_count", func(t *testing.T) {
		lines := append([]string(nil), validLines...)
		lines[4] = strings.Replace(lines[4], `"documents":2`, `"documents":99`, 1)
		dstDB := openMigrationTestDBAt(t, t.TempDir())
		defer func() { _ = dstDB.Close() }()
		_, err := ImportManagerJSONL(NewCollectionManager(dstDB), strings.NewReader(strings.Join(lines, "\n")+"\n"), ImportJSONLOptions{})
		if err == nil || !strings.Contains(err.Error(), "document count mismatch") {
			t.Fatalf("expected doc count mismatch error, got %v", err)
		}
	})

	t.Run("malformed_json_line_includes_line_number", func(t *testing.T) {
		lines := append([]string(nil), validLines...)
		lines[2] = `{"type":"doc", broken json`
		dstDB := openMigrationTestDBAt(t, t.TempDir())
		defer func() { _ = dstDB.Close() }()
		_, err := ImportManagerJSONL(NewCollectionManager(dstDB), strings.NewReader(strings.Join(lines, "\n")+"\n"), ImportJSONLOptions{})
		if err == nil || !strings.Contains(err.Error(), "line 3") {
			t.Fatalf("expected line 3 error, got %v", err)
		}
	})

	t.Run("nul_key_in_template_v1_reports_line_and_collection", func(t *testing.T) {
		lines := append([]string(nil), validLines...)
		lines[3] = `{"type":"doc","collection":"items","id_b64":"azI=","doc":{"bad\u0000key":1}}`
		dstDB := openMigrationTestDBAt(t, t.TempDir())
		defer func() { _ = dstDB.Close() }()
		_, err := ImportManagerJSONL(NewCollectionManager(dstDB), strings.NewReader(strings.Join(lines, "\n")+"\n"), ImportJSONLOptions{
			TargetDocumentFormat: DocumentFormatTemplateV1,
		})
		if err == nil {
			t.Fatalf("expected error for NUL key in template-v1")
		}
		if !strings.Contains(err.Error(), "line 4") || !strings.Contains(err.Error(), "items") || !strings.Contains(err.Error(), "k2") {
			t.Fatalf("expected error to include line 4, collection items, and id k2; got: %v", err)
		}
	})

	t.Run("non_empty_target_rejected_unless_allow_overwrite", func(t *testing.T) {
		dstDB := openMigrationTestDBAt(t, t.TempDir())
		defer func() { _ = dstDB.Close() }()
		dstMgr := NewCollectionManager(dstDB)
		// First import succeeds.
		if _, err := ImportManagerJSONL(dstMgr, bytes.NewReader(validBuf.Bytes()), ImportJSONLOptions{}); err != nil {
			t.Fatalf("initial ImportManagerJSONL: %v", err)
		}
		// Second import with AllowOverwrite=false must fail closed.
		_, err := ImportManagerJSONL(dstMgr, bytes.NewReader(validBuf.Bytes()), ImportJSONLOptions{
			AllowOverwrite: false,
		})
		if err == nil || !strings.Contains(err.Error(), "non-empty") {
			t.Fatalf("expected non-empty target error, got %v", err)
		}
		// With AllowOverwrite=true it succeeds.
		if _, err := ImportManagerJSONL(dstMgr, bytes.NewReader(validBuf.Bytes()), ImportJSONLOptions{
			AllowOverwrite: true,
		}); err != nil {
			t.Fatalf("ImportManagerJSONL with AllowOverwrite=true: %v", err)
		}
	})

	t.Run("invalid_batch_size_rejected_up_front", func(t *testing.T) {
		for _, badBatch := range []int{-1, math.MaxInt} {
			dstDB := openMigrationTestDBAt(t, t.TempDir())
			_, err := ImportManagerJSONL(NewCollectionManager(dstDB), bytes.NewReader(validBuf.Bytes()), ImportJSONLOptions{
				BatchSize: badBatch,
			})
			if err == nil || !strings.Contains(err.Error(), "batch size") {
				t.Fatalf("BatchSize=%d: expected invalid batch size error, got %v", badBatch, err)
			}
		}
	})

	t.Run("trailing_comma_rejected_fail_closed", func(t *testing.T) {
		lines := append([]string(nil), validLines...)
		lines[2] = `{"type":"doc","collection":"items","id_b64":"azE=","doc":{"a":1},}`
		dstDB := openMigrationTestDBAt(t, t.TempDir())
		_, err := ImportManagerJSONL(NewCollectionManager(dstDB), strings.NewReader(strings.Join(lines, "\n")+"\n"), ImportJSONLOptions{})
		if err == nil || !strings.Contains(err.Error(), "line 3") {
			t.Fatalf("expected trailing comma error on line 3, got %v", err)
		}
	})

	t.Run("escaped_envelope_type_and_id_b64_accepted", func(t *testing.T) {
		colLine := validLines[1]
		docLine := `{"type":"do\u0063","collection":"items","id_b64":"azI\u003d","doc":{"a":2}}`
		h := sha256.New()
		h.Write([]byte(colLine + "\n"))
		h.Write([]byte(docLine + "\n"))
		trailer := fmt.Sprintf(`{"type":"trailer","collections":1,"documents":1,"sha256":"%s"}`, hex.EncodeToString(h.Sum(nil)))
		stream := strings.Join([]string{validLines[0], colLine, docLine, trailer}, "\n") + "\n"

		dstDB := openMigrationTestDBAt(t, t.TempDir())
		dstMgr := NewCollectionManager(dstDB)
		impStats, err := ImportManagerJSONL(dstMgr, strings.NewReader(stream), ImportJSONLOptions{})
		if err != nil {
			t.Fatalf("escaped envelope import failed: %v", err)
		}
		if impStats.Documents != 1 {
			t.Fatalf("expected 1 doc, got %d", impStats.Documents)
		}
		dstCol, err := dstMgr.OpenCollection("items")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		got, err := dstCol.Get([]byte("k2"))
		if err != nil {
			t.Fatalf("Get(k2): %v", err)
		}
		assertJSONEqual(t, "escaped_doc", got, []byte(`{"a":2}`))
	})

	t.Run("header_schema_consistency_enforced", func(t *testing.T) {
		// 1. Undeclared collection rejected.
		badHeader := `{"type":"header","version":1,"exported_at":"2026-12-02T00:00:00Z","collections":["other"]}`
		undeclared := strings.Join([]string{badHeader, validLines[1], validLines[4]}, "\n") + "\n"
		dstDB1 := openMigrationTestDBAt(t, t.TempDir())
		if _, err := ImportManagerJSONL(NewCollectionManager(dstDB1), strings.NewReader(undeclared), ImportJSONLOptions{}); err == nil || !strings.Contains(err.Error(), "not declared in header") {
			t.Fatalf("expected undeclared collection error, got %v", err)
		}

		// 2. Missing declared collection before trailer rejected.
		missingHeader := `{"type":"header","version":1,"exported_at":"2026-12-02T00:00:00Z","collections":["items","missing_col"]}`
		missingStream := strings.Join([]string{missingHeader, validLines[1], validLines[2], validLines[3], validLines[4]}, "\n") + "\n"
		dstDB2 := openMigrationTestDBAt(t, t.TempDir())
		if _, err := ImportManagerJSONL(NewCollectionManager(dstDB2), strings.NewReader(missingStream), ImportJSONLOptions{}); err == nil || !strings.Contains(err.Error(), "missing_col") {
			t.Fatalf("expected missing header collection error, got %v", err)
		}
	})

	t.Run("json_to_bson_rejects_int64_overflow", func(t *testing.T) {
		colLine := validLines[1]
		docLine := `{"type":"doc","collection":"items","id_b64":"azE=","doc":{"big":18446744073709551615}}`
		h := sha256.New()
		h.Write([]byte(colLine + "\n"))
		h.Write([]byte(docLine + "\n"))
		trailer := fmt.Sprintf(`{"type":"trailer","collections":1,"documents":1,"sha256":"%s"}`, hex.EncodeToString(h.Sum(nil)))
		stream := strings.Join([]string{validLines[0], colLine, docLine, trailer}, "\n") + "\n"

		dstDB := openMigrationTestDBAt(t, t.TempDir())
		_, err := ImportManagerJSONL(NewCollectionManager(dstDB), strings.NewReader(stream), ImportJSONLOptions{
			TargetDocumentFormat: DocumentFormatBSON,
		})
		if err == nil || !strings.Contains(err.Error(), "overflows BSON int64") || !strings.Contains(err.Error(), "line 3") {
			t.Fatalf("expected BSON int64 overflow error with line 3, got %v", err)
		}
	})
}

func TestMaterializeJSONInto_AliasedDestinationSafe(t *testing.T) {
	db := openMigrationTestDBAt(t, t.TempDir())
	mgr := NewCollectionManager(db)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "t1_alias",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("t1_alias")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	var enc TemplateV1Encoder
	want := []byte(`{"alpha":"hello","beta":123,"gamma":true,"delta":[1,2,3]}`)
	encoded, err := enc.EncodeDocumentJSON(want)
	if err != nil {
		t.Fatalf("EncodeDocumentJSON: %v", err)
	}
	if _, err := col.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("a1")}, [][]byte{encoded}, &enc); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	stored, err := col.Get([]byte("a1"))
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	storedOrig := bytes.Clone(stored)

	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()

	// Pass dst aliasing the same backing array as stored.
	got, err := mat.MaterializeJSONInto(stored[:0], stored)
	if err != nil {
		t.Fatalf("MaterializeJSONInto aliased: %v", err)
	}
	assertJSONEqual(t, "aliased_t1", got, want)
	if !bytes.Equal(stored, storedOrig) {
		t.Fatalf("MaterializeJSONInto mutated aliased source document bytes")
	}

	// Also verify sub-slice overlap on JSON format.
	jsonMat := &StoredDocumentJSONMaterializer{documentFormat: DocumentFormatJSON}
	buf := append([]byte("PREFIX"), want...)
	docSlice := buf[6:]
	gotJSON, err := jsonMat.MaterializeJSONInto(buf[:0], docSlice)
	if err != nil {
		t.Fatalf("MaterializeJSONInto JSON overlap: %v", err)
	}
	assertJSONEqual(t, "aliased_json", gotJSON, want)
	if !bytes.Equal(docSlice, want) {
		t.Fatalf("MaterializeJSONInto mutated overlapping JSON source slice")
	}
}

func TestMigrationJSONL_NonObjectJSONValues(t *testing.T) {
	srcDB := openMigrationTestDBAt(t, t.TempDir())
	srcMgr := NewCollectionManager(srcDB)
	if _, err := srcMgr.CreateCollection(&CollectionMeta{
		Name:    "scalars",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	srcCol, err := srcMgr.OpenCollection("scalars")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	records := []struct {
		id  []byte
		doc []byte
	}{
		{id: []byte("01-arr"), doc: []byte(`[1,2,3]`)},
		{id: []byte("02-str"), doc: []byte(`"hello\nworld \"quoted\""`)},
		{id: []byte("03-num"), doc: []byte(`42`)},
		{id: []byte("04-bool"), doc: []byte(`true`)},
		{id: []byte("05-null"), doc: []byte(`null`)},
	}
	ids := make([][]byte, len(records))
	docs := make([][]byte, len(records))
	for i, r := range records {
		ids[i] = r.id
		docs[i] = r.doc
	}
	if _, err := srcCol.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := srcMgr.FlushAll(); err != nil {
		t.Fatalf("FlushAll: %v", err)
	}

	var buf bytes.Buffer
	expStats, err := ExportManagerJSONL(srcMgr, &buf, ExportJSONLOptions{})
	if err != nil {
		t.Fatalf("ExportManagerJSONL: %v", err)
	}
	if expStats.Documents != int64(len(records)) {
		t.Fatalf("exported docs = %d, want %d", expStats.Documents, len(records))
	}

	// Preserving JSON format must import all non-object documents losslessly.
	dstDB := openMigrationTestDBAt(t, t.TempDir())
	dstMgr := NewCollectionManager(dstDB)
	impStats, err := ImportManagerJSONL(dstMgr, bytes.NewReader(buf.Bytes()), ImportJSONLOptions{})
	if err != nil {
		t.Fatalf("ImportManagerJSONL (preserve JSON): %v", err)
	}
	if impStats.Documents != expStats.Documents || impStats.SHA256 != expStats.SHA256 {
		t.Fatalf("import stats mismatch: got %+v export %+v", impStats, expStats)
	}
	dstCol, err := dstMgr.OpenCollection("scalars")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	for _, r := range records {
		got, err := dstCol.Get(r.id)
		if err != nil {
			t.Fatalf("Get(%q): %v", string(r.id), err)
		}
		if !bytes.Equal(got, r.doc) {
			t.Fatalf("Get(%q) = %s, want %s", string(r.id), string(got), string(r.doc))
		}
	}

	// Converting to TemplateV1 or BSON must still reject non-object docs with
	// line number, collection name, and doc ID.
	for _, targetFmt := range []DocumentFormat{DocumentFormatTemplateV1, DocumentFormatBSON} {
		rejectDB := openMigrationTestDBAt(t, t.TempDir())
		_, err := ImportManagerJSONL(NewCollectionManager(rejectDB), bytes.NewReader(buf.Bytes()), ImportJSONLOptions{
			TargetDocumentFormat: targetFmt,
		})
		if err == nil || !strings.Contains(err.Error(), "line 3") || !strings.Contains(err.Error(), "scalars") || !strings.Contains(err.Error(), "01-arr") {
			t.Fatalf("target=%s: expected line 3 / scalars / 01-arr object error, got %v", targetFmt, err)
		}
	}
}

func TestImportJSONLPreservesLegacyScalarU8WhenOmitted(t *testing.T) {
	// Export a legacy scalar_u8 collection and strip scalar_u8_calibration from
	// the serialized JSONL to simulate an export produced before per_granule_alpha
	// became the default for newly declared scalar_u8 indexes.
	srcDB := openMigrationCommandWALTestDBAt(t, t.TempDir())
	srcMgr := NewCollectionManager(srcDB)
	legacyMeta := CollectionMeta{
		Name: "docs",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore:    columnGraphRebuildColumnStoreConfigV2A(3),
		},
		VectorIndexes: []VectorIndexDefinition{{
			Name:       "embedding_graph",
			Field:      "embedding",
			Metric:     VectorMetricCosine,
			Dimensions: 3,
			M:          3,
			Strategy:   VectorIndexStrategyColumnGraph,
			QuantizedIndexes: []QuantizedVectorIndexDefinition{{
				Name:                "embedding.scalar_u8.fast",
				Codec:               QuantizedVectorCodecScalarU8,
				ScalarU8Calibration: &ScalarU8CalibrationConfig{Mode: ScalarU8CalibrationModeLegacy},
			}},
		}},
	}
	if _, err := srcMgr.CreateCollection(&legacyMeta); err != nil {
		t.Fatalf("CreateCollection legacy: %v", err)
	}
	var legacyBuf bytes.Buffer
	if _, err := ExportManagerJSONL(srcMgr, &legacyBuf, ExportJSONLOptions{}); err != nil {
		t.Fatalf("ExportManagerJSONL legacy: %v", err)
	}
	historicalJSONL := strings.Replace(legacyBuf.String(), `,"scalar_u8_calibration":{"mode":"legacy"}`, "", 1)
	if historicalJSONL == legacyBuf.String() {
		t.Fatalf("expected legacy calibration field in exported JSONL: %s", legacyBuf.String())
	}

	// Importing a pre-default JSONL export into a fresh DB must preserve legacy v1.
	dstDB := openMigrationCommandWALTestDBAt(t, t.TempDir())
	dstMgr := NewCollectionManager(dstDB)
	if _, err := ImportManagerJSONL(dstMgr, strings.NewReader(historicalJSONL), ImportJSONLOptions{}); err != nil {
		t.Fatalf("ImportManagerJSONL fresh: %v", err)
	}
	dstCol, err := dstMgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection fresh: %v", err)
	}
	gotCal := dstCol.Meta().VectorIndexes[0].QuantizedIndexes[0].ScalarU8Calibration
	if gotCal == nil || gotCal.Mode != ScalarU8CalibrationModeLegacy {
		t.Fatalf("imported historical scalar_u8_calibration=%+v want legacy", gotCal)
	}

	// Re-importing the same historical export into the existing legacy collection
	// must pass schema compatibility checks.
	if _, err := ImportManagerJSONL(dstMgr, strings.NewReader(historicalJSONL), ImportJSONLOptions{}); err != nil {
		t.Fatalf("ImportManagerJSONL existing legacy: %v", err)
	}

	// Exporting and importing a newly declared default scalar_u8 collection must
	// retain per_granule_alpha.
	newSrcDB := openMigrationCommandWALTestDBAt(t, t.TempDir())
	newSrcMgr := NewCollectionManager(newSrcDB)
	defaultMeta := legacyMeta
	defaultMeta.VectorIndexes = copyVectorIndexDefinitions(legacyMeta.VectorIndexes)
	defaultMeta.VectorIndexes[0].QuantizedIndexes[0].ScalarU8Calibration = nil
	if _, err := newSrcMgr.CreateCollection(&defaultMeta); err != nil {
		t.Fatalf("CreateCollection default: %v", err)
	}
	var defaultBuf bytes.Buffer
	if _, err := ExportManagerJSONL(newSrcMgr, &defaultBuf, ExportJSONLOptions{}); err != nil {
		t.Fatalf("ExportManagerJSONL default: %v", err)
	}
	newDstDB := openMigrationCommandWALTestDBAt(t, t.TempDir())
	newDstMgr := NewCollectionManager(newDstDB)
	if _, err := ImportManagerJSONL(newDstMgr, bytes.NewReader(defaultBuf.Bytes()), ImportJSONLOptions{}); err != nil {
		t.Fatalf("ImportManagerJSONL default: %v", err)
	}
	newDstCol, err := newDstMgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection default: %v", err)
	}
	gotDefaultCal := newDstCol.Meta().VectorIndexes[0].QuantizedIndexes[0].ScalarU8Calibration
	if gotDefaultCal == nil || gotDefaultCal.Mode != ScalarU8CalibrationModePerGranuleAlpha {
		t.Fatalf("imported default scalar_u8_calibration=%+v want per_granule_alpha", gotDefaultCal)
	}
}
