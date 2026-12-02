package collections

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func openMigrationBenchDB(tb testing.TB) *backenddb.DB {
	tb.Helper()
	db, err := backenddb.Open(backenddb.Options{
		Dir:        tb.TempDir(),
		Durability: backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		tb.Fatalf("open bench db: %v", err)
	}
	tb.Cleanup(func() {
		if err := db.Close(); err != nil {
			tb.Fatalf("close bench db: %v", err)
		}
	})
	return db
}

func makeMigrationBenchJSONDoc(i int, nested bool) []byte {
	if !nested {
		return []byte(fmt.Sprintf(`{"id":%d,"name":"item-%06d","active":%t}`, i, i, i%2 == 0))
	}
	return []byte(fmt.Sprintf(
		`{"id":%d,"tenant":"tenant-%02d","name":"doc-%06d","score":%.3f,"active":%t,"tags":["alpha","beta-%02d","gamma"],"meta":{"region":"us-east-%d","path":"src/pkg/file_%04d.go","escaped":"line1\nline2 \"quoted\" <tag>&val","count":%d}}`,
		i, i%16, i, float64(i%1000)/7.0, i%2 == 0, i%32, i%4, i%512, i*17,
	))
}

func seedMigrationBenchManager(tb testing.TB, format DocumentFormat, docCount int) (*backenddb.DB, *CollectionManager) {
	tb.Helper()
	db := openMigrationBenchDB(tb)
	mgr := NewCollectionManager(db)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "docs",
		Options: CollectionOptions{
			DocumentFormat: format,
		},
	}); err != nil {
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		tb.Fatalf("OpenCollection: %v", err)
	}

	const batchSize = 2048
	var enc TemplateV1Encoder
	for base := 0; base < docCount; base += batchSize {
		n := min(batchSize, docCount-base)
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		for i := 0; i < n; i++ {
			idIdx := base + i
			ids[i] = []byte(fmt.Sprintf("doc-%08d", idIdx))
			rawJSON := makeMigrationBenchJSONDoc(idIdx, true)
			if format == DocumentFormatTemplateV1 {
				encoded, err := enc.EncodeDocumentJSON(rawJSON)
				if err != nil {
					tb.Fatalf("EncodeDocumentJSON: %v", err)
				}
				docs[i] = encoded
			} else {
				docs[i] = rawJSON
			}
		}
		if format == DocumentFormatTemplateV1 {
			if _, err := col.InsertBatchWithTemplateV1Encoder(ids, docs, &enc); err != nil {
				tb.Fatalf("InsertBatchWithTemplateV1Encoder: %v", err)
			}
		} else {
			if _, err := col.InsertBatch(ids, docs); err != nil {
				tb.Fatalf("InsertBatch: %v", err)
			}
		}
	}
	if err := mgr.FlushAll(); err != nil {
		tb.Fatalf("FlushAll: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		tb.Fatalf("Checkpoint: %v", err)
	}
	return db, mgr
}

func BenchmarkStoredDocumentJSONMaterializer(b *testing.B) {
	cases := []struct {
		name   string
		nested bool
	}{
		{name: "Unslotted_3Fields", nested: false},
		{name: "Slotted_Nested_8Fields", nested: true},
	}

	for _, tc := range cases {
		b.Run(tc.name+"/StoredDocumentJSON", func(b *testing.B) {
			db := openMigrationBenchDB(b)
			mgr := NewCollectionManager(db)
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "docs",
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatTemplateV1,
				},
			}); err != nil {
				b.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("docs")
			if err != nil {
				b.Fatalf("OpenCollection: %v", err)
			}

			const sampleCount = 64
			ids := make([][]byte, sampleCount)
			docs := make([][]byte, sampleCount)
			var enc TemplateV1Encoder
			for i := 0; i < sampleCount; i++ {
				ids[i] = []byte(fmt.Sprintf("doc-%06d", i))
				rawJSON := makeMigrationBenchJSONDoc(i, tc.nested)
				encoded, err := enc.EncodeDocumentJSON(rawJSON)
				if err != nil {
					b.Fatalf("EncodeDocumentJSON: %v", err)
				}
				docs[i] = encoded
			}
			if _, err := col.InsertBatchWithTemplateV1Encoder(ids, docs, &enc); err != nil {
				b.Fatalf("InsertBatch: %v", err)
			}
			if err := col.Flush(); err != nil {
				b.Fatalf("Flush: %v", err)
			}

			stored := make([][]byte, 0, sampleCount)
			if _, err := col.ScanDocumentsFunc(sampleCount+1, func(rec DocumentRecord) (bool, error) {
				stored = append(stored, rec.Document)
				return true, nil
			}); err != nil {
				b.Fatalf("ScanDocumentsFunc: %v", err)
			}
			mat, err := col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				b.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
			}
			defer func() { _ = mat.Close() }()

			sampleOut, err := mat.StoredDocumentJSON(stored[0])
			if err != nil {
				b.Fatalf("StoredDocumentJSON warmup: %v", err)
			}
			b.SetBytes(int64(len(sampleOut)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out, err := mat.StoredDocumentJSON(stored[i%len(stored)])
				if err != nil {
					b.Fatalf("StoredDocumentJSON: %v", err)
				}
				if len(out) == 0 {
					b.Fatal("empty materialized json")
				}
			}
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "docs/s")
		})

		b.Run(tc.name+"/MaterializeJSONInto", func(b *testing.B) {
			db := openMigrationBenchDB(b)
			mgr := NewCollectionManager(db)
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "docs",
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatTemplateV1,
				},
			}); err != nil {
				b.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("docs")
			if err != nil {
				b.Fatalf("OpenCollection: %v", err)
			}

			const sampleCount = 64
			ids := make([][]byte, sampleCount)
			docs := make([][]byte, sampleCount)
			var enc TemplateV1Encoder
			for i := 0; i < sampleCount; i++ {
				ids[i] = []byte(fmt.Sprintf("doc-%06d", i))
				rawJSON := makeMigrationBenchJSONDoc(i, tc.nested)
				encoded, err := enc.EncodeDocumentJSON(rawJSON)
				if err != nil {
					b.Fatalf("EncodeDocumentJSON: %v", err)
				}
				docs[i] = encoded
			}
			if _, err := col.InsertBatchWithTemplateV1Encoder(ids, docs, &enc); err != nil {
				b.Fatalf("InsertBatch: %v", err)
			}
			if err := col.Flush(); err != nil {
				b.Fatalf("Flush: %v", err)
			}

			stored := make([][]byte, 0, sampleCount)
			if _, err := col.ScanDocumentsFunc(sampleCount+1, func(rec DocumentRecord) (bool, error) {
				stored = append(stored, rec.Document)
				return true, nil
			}); err != nil {
				b.Fatalf("ScanDocumentsFunc: %v", err)
			}
			mat, err := col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				b.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
			}
			defer func() { _ = mat.Close() }()

			var scratch []byte
			scratch, err = mat.MaterializeJSONInto(scratch, stored[0])
			if err != nil {
				b.Fatalf("MaterializeJSONInto warmup: %v", err)
			}
			b.SetBytes(int64(len(scratch)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				scratch, err = mat.MaterializeJSONInto(scratch, stored[i%len(stored)])
				if err != nil {
					b.Fatalf("MaterializeJSONInto: %v", err)
				}
				if len(scratch) == 0 {
					b.Fatal("empty materialized json")
				}
			}
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "docs/s")
		})
	}
}

func BenchmarkExportManagerJSONL(b *testing.B) {
	const docCount = 10000
	cases := []struct {
		name        string
		format      DocumentFormat
		compression JSONLCompression
	}{
		{name: "JSON_None", format: DocumentFormatJSON, compression: JSONLCompressionNone},
		{name: "TemplateV1_None", format: DocumentFormatTemplateV1, compression: JSONLCompressionNone},
		{name: "TemplateV1_Zstd", format: DocumentFormatTemplateV1, compression: JSONLCompressionZstd},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			_, mgr := seedMigrationBenchManager(b, tc.format, docCount)
			warmup, err := ExportManagerJSONL(mgr, io.Discard, ExportJSONLOptions{
				Compression: tc.compression,
			})
			if err != nil {
				b.Fatalf("ExportManagerJSONL warmup: %v", err)
			}
			if warmup.Documents != docCount {
				b.Fatalf("warmup docs = %d, want %d", warmup.Documents, docCount)
			}

			b.SetBytes(warmup.BytesWritten)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				stats, err := ExportManagerJSONL(mgr, io.Discard, ExportJSONLOptions{
					Compression: tc.compression,
				})
				if err != nil {
					b.Fatalf("ExportManagerJSONL: %v", err)
				}
				if stats.Documents != docCount {
					b.Fatalf("docs = %d, want %d", stats.Documents, docCount)
				}
			}
			b.ReportMetric(float64(b.N*docCount)/b.Elapsed().Seconds(), "docs/s")
		})
	}
}

func BenchmarkImportManagerJSONL(b *testing.B) {
	const docCount = 10000
	cases := []struct {
		name         string
		targetFormat DocumentFormat
		compression  JSONLCompression
	}{
		{name: "ToJSON_None", targetFormat: DocumentFormatJSON, compression: JSONLCompressionNone},
		{name: "ToTemplateV1_None", targetFormat: DocumentFormatTemplateV1, compression: JSONLCompressionNone},
		{name: "ToTemplateV1_Zstd", targetFormat: DocumentFormatTemplateV1, compression: JSONLCompressionZstd},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			_, srcMgr := seedMigrationBenchManager(b, DocumentFormatJSON, docCount)
			var streamBuf bytes.Buffer
			expStats, err := ExportManagerJSONL(srcMgr, &streamBuf, ExportJSONLOptions{
				Compression: tc.compression,
			})
			if err != nil {
				b.Fatalf("ExportManagerJSONL seed: %v", err)
			}
			payload := streamBuf.Bytes()
			flushFlag := false // measure pure streaming import + batch insert without per-iter checkpoint jitter

			b.SetBytes(int64(len(payload)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				iterDir, err := os.MkdirTemp("", "treedb-jsonl-import-bench-*")
				if err != nil {
					b.Fatalf("mkdirtemp dst db: %v", err)
				}
				dstDB, err := backenddb.Open(backenddb.Options{
					Dir:        iterDir,
					Durability: backenddb.DurabilityWALOffRelaxed,
				})
				if err != nil {
					_ = os.RemoveAll(iterDir)
					b.Fatalf("open dst db: %v", err)
				}
				dstMgr := NewCollectionManager(dstDB)
				b.StartTimer()

				impStats, err := ImportManagerJSONL(dstMgr, bytes.NewReader(payload), ImportJSONLOptions{
					TargetDocumentFormat: tc.targetFormat,
					FlushAndCheckpoint:   &flushFlag,
				})

				b.StopTimer()
				closeErr := dstDB.Close()
				_ = os.RemoveAll(iterDir)
				if err != nil {
					b.Fatalf("ImportManagerJSONL: %v", err)
				}
				if closeErr != nil {
					b.Fatalf("close dst db: %v", closeErr)
				}
				if impStats.Documents != expStats.Documents {
					b.Fatalf("docs = %d, want %d", impStats.Documents, expStats.Documents)
				}
				b.StartTimer()
			}
			b.ReportMetric(float64(b.N*docCount)/b.Elapsed().Seconds(), "docs/s")
		})
	}
}
