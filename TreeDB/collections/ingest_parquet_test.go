package collections

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/parquet-go/parquet-go/format"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

type parquetTestNestedMeta struct {
	Host   string `parquet:"host"`
	Region string `parquet:"region,optional"`
}

type parquetTestRichRow struct {
	ID         string                 `parquet:"_id"`
	RowNum     int64                  `parquet:"row_num"`
	SmallInt   int32                  `parquet:"small_int"`
	UnsignedID uint64                 `parquet:"unsigned_id"`
	Score      *float64               `parquet:"score,optional"`
	Ratio      float32                `parquet:"ratio"`
	Active     bool                   `parquet:"active"`
	Service    string                 `parquet:"service"`
	Note       *string                `parquet:"note,optional"`
	RawBytes   []byte                 `parquet:"raw_bytes"`
	UTF8Bytes  []byte                 `parquet:"utf8_bytes"`
	TSMillis   int64                  `parquet:"ts_millis,timestamp(millisecond)"`
	TSMicros   int64                  `parquet:"ts_micros,timestamp(microsecond)"`
	TSNanos    int64                  `parquet:"ts_nanos,timestamp(nanosecond)"`
	EventDate  int32                  `parquet:"event_date,date"`
	ReqUUID    [16]byte               `parquet:"req_uuid,uuid"`
	Amount     int64                  `parquet:"amount,decimal(2:10)"`
	Tags       []string               `parquet:"tags,list"`
	Labels     []string               `parquet:"labels"`
	Attrs      map[string]string      `parquet:"attrs"`
	Meta       *parquetTestNestedMeta `parquet:"meta,optional"`
}

func writeParquetRichFile(t *testing.T, path string, groups [][]parquetTestRichRow) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create %s: %v", path, err)
	}
	defer func() { _ = f.Close() }()
	w := parquet.NewGenericWriter[parquetTestRichRow](f)
	for gi, rows := range groups {
		if _, err := w.Write(rows); err != nil {
			t.Fatalf("write row group %d: %v", gi, err)
		}
		if err := w.Flush(); err != nil {
			t.Fatalf("flush row group %d: %v", gi, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close parquet writer: %v", err)
	}
}

func strPtr(s string) *string   { return &s }
func f64Ptr(v float64) *float64 { return &v }
func makeTestUUID(b byte) [16]byte {
	var u [16]byte
	for i := range u {
		u[i] = byte(i + int(b))
	}
	return u
}

func TestIngestFiles_ParquetDetectFormatNeverGzip(t *testing.T) {
	cases := []struct {
		path     string
		override IngestFilesFormat
		wantFmt  IngestFilesFormat
		wantGz   bool
	}{
		{"data/events.parquet", IngestFilesFormatAuto, IngestFilesFormatParquet, false},
		{"data/EVENTS.PARQUET", IngestFilesFormatAuto, IngestFilesFormatParquet, false},
		{"data/events.dat", IngestFilesFormatParquet, IngestFilesFormatParquet, false},
		{"data/events.parquet.gz", IngestFilesFormatParquet, IngestFilesFormatParquet, false},
		// Auto mode must NOT strip .gz to treat .parquet.gz as Parquet.
		{"data/events.parquet.gz", IngestFilesFormatAuto, IngestFilesFormatNDJSON, true},
		{"data/events.tsv.gz", IngestFilesFormatAuto, IngestFilesFormatTSV, true},
	}
	for _, tc := range cases {
		gotFmt, gotGz := detectIngestFileFormat(tc.path, tc.override)
		if gotFmt != tc.wantFmt || gotGz != tc.wantGz {
			t.Errorf("detectIngestFileFormat(%q, %q) = (%q, %v), want (%q, %v)",
				tc.path, tc.override, gotFmt, gotGz, tc.wantFmt, tc.wantGz)
		}
	}
}

func TestIngestFiles_ParquetTypesAndNestingParity(t *testing.T) {
	dataDir := t.TempDir()
	pqPath := filepath.Join(dataDir, "rich_multi_rg.parquet")

	baseTime := time.Date(2026, 6, 15, 12, 34, 56, 123456789, time.UTC)
	dayEpoch := int32(time.Date(2026, 6, 15, 0, 0, 0, 0, time.UTC).Unix() / 86400)
	u0 := makeTestUUID(0x10)
	u1 := makeTestUUID(0x20)
	u2 := makeTestUUID(0x30)
	u3 := makeTestUUID(0x40)

	rawNonUTF8 := []byte{0x00, 0xFF, 0x01, 0xFE, 0x80}
	rawUTF8Looking := []byte("plain_ascii_bytes")

	groups := [][]parquetTestRichRow{
		{
			{
				ID:         "doc-0",
				RowNum:     100,
				SmallInt:   -7,
				UnsignedID: 9001,
				Score:      f64Ptr(98.5),
				Ratio:      0.25,
				Active:     true,
				Service:    "auth\"svc\nline",
				Note:       strPtr("first note"),
				RawBytes:   rawNonUTF8,
				UTF8Bytes:  rawUTF8Looking,
				TSMillis:   baseTime.UnixMilli(),
				TSMicros:   baseTime.UnixMicro(),
				TSNanos:    baseTime.UnixNano(),
				EventDate:  dayEpoch,
				ReqUUID:    u0,
				Amount:     12345, // 123.45
				Tags:       []string{"prod", "us-east"},
				Labels:     []string{"v1", "canary"},
				Attrs:      map[string]string{"env": "prod", "method": "POST"},
				Meta:       &parquetTestNestedMeta{Host: "node-1", Region: "us-east-1"},
			},
			{
				ID:         "doc-1",
				RowNum:     200,
				SmallInt:   42,
				UnsignedID: 9002,
				Score:      f64Ptr(math.NaN()),
				Ratio:      float32(math.Inf(1)),
				Active:     false,
				Service:    "billing",
				Note:       nil,
				RawBytes:   []byte{0xDE, 0xAD},
				UTF8Bytes:  []byte("ok"),
				TSMillis:   baseTime.Add(time.Second).UnixMilli(),
				TSMicros:   baseTime.Add(time.Second).UnixMicro(),
				TSNanos:    baseTime.Add(time.Second).UnixNano(),
				EventDate:  dayEpoch + 1,
				ReqUUID:    u1,
				Amount:     -50, // -0.50
				Tags:       []string{},
				Labels:     nil,
				Attrs:      map[string]string{},
				Meta:       nil,
			},
		},
		{
			{
				ID:         "doc-2",
				RowNum:     300,
				SmallInt:   0,
				UnsignedID: 9003,
				Score:      f64Ptr(math.Inf(-1)),
				Ratio:      -1.5,
				Active:     true,
				Service:    "search",
				Note:       strPtr("third"),
				RawBytes:   []byte{0x01, 0x02, 0x03},
				UTF8Bytes:  []byte("hello"),
				TSMillis:   baseTime.Add(2 * time.Second).UnixMilli(),
				TSMicros:   baseTime.Add(2 * time.Second).UnixMicro(),
				TSNanos:    baseTime.Add(2 * time.Second).UnixNano(),
				EventDate:  dayEpoch + 2,
				ReqUUID:    u2,
				Amount:     0, // 0.00
				Tags:       []string{"alpha"},
				Labels:     []string{"blue"},
				Attrs:      map[string]string{"k1": "v1"},
				Meta:       &parquetTestNestedMeta{Host: "node-2"},
			},
			{
				ID:         "doc-3",
				RowNum:     400,
				SmallInt:   12,
				UnsignedID: 9004,
				Score:      nil,
				Ratio:      3.5,
				Active:     false,
				Service:    "ingest",
				Note:       nil,
				RawBytes:   []byte{},
				UTF8Bytes:  []byte{},
				TSMillis:   baseTime.Add(3 * time.Second).UnixMilli(),
				TSMicros:   baseTime.Add(3 * time.Second).UnixMicro(),
				TSNanos:    baseTime.Add(3 * time.Second).UnixNano(),
				EventDate:  dayEpoch + 3,
				ReqUUID:    u3,
				Amount:     5, // 0.05
				Tags:       nil,
				Labels:     []string{"green"},
				Attrs:      nil,
				Meta:       &parquetTestNestedMeta{Host: "node-3", Region: "eu-west-1"},
			},
		},
	}
	writeParquetRichFile(t, pqPath, groups)

	// 1. Typed-column storage (ENGINE = column) + reopen durability check.
	t.Run("TypedColumn_AndReopen", func(t *testing.T) {
		dbDir := t.TempDir()
		enableColumnRetainedPlacementCommandWAL(t, dbDir)
		openMgr := func() (*backenddb.DB, *CollectionManager) {
			d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			return d, NewCollectionManager(d)
		}
		d1, mgr1 := openMgr()
		colOpts := CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
				Columns: []ColumnStoreColumn{
					{Name: "row_num", Path: "row_num", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "service", Path: "service", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "ts_nanos", Path: "ts_nanos", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		}
		col1 := ingestFilesCreateCollection(t, mgr1, "rich_col", colOpts)
		res, err := col1.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
			Workers:   2,
			BatchSize: 2,
		})
		if err != nil {
			t.Fatalf("IngestFiles(typed-column): %v", err)
		}
		if res.FilesProcessed != 1 || res.RowsInserted != 4 || res.RowsSkipped != 0 {
			t.Fatalf("unexpected result: %+v", res)
		}
		if err := mgr1.Close(); err != nil {
			t.Fatalf("mgr1.Close: %v", err)
		}
		if err := d1.Close(); err != nil {
			t.Fatalf("d1.Close: %v", err)
		}

		// Reopen and verify every field of doc-0 and doc-1!
		d2, mgr2 := openMgr()
		defer func() {
			_ = mgr2.Close()
			_ = d2.Close()
		}()
		col2, err := mgr2.OpenCollection("rich_col")
		if err != nil {
			t.Fatalf("OpenCollection after reopen: %v", err)
		}
		rawDoc0, err := col2.Get([]byte("doc-0"))
		if err != nil {
			t.Fatalf("Get(doc-0): %v", err)
		}
		var doc0 map[string]any
		dec := json.NewDecoder(bytes.NewReader(rawDoc0))
		dec.UseNumber()
		if err := dec.Decode(&doc0); err != nil {
			t.Fatalf("decode doc-0 JSON %s: %v", string(rawDoc0), err)
		}
		if doc0["service"] != "auth\"svc\nline" {
			t.Fatalf("doc-0 service = %q", doc0["service"])
		}
		if doc0["event_date"] != "2026-06-15" {
			t.Fatalf("doc-0 event_date = %v, want 2026-06-15", doc0["event_date"])
		}
		if doc0["ts_nanos"].(json.Number).String() != fmt.Sprintf("%d", baseTime.UnixNano()) {
			t.Fatalf("doc-0 ts_nanos = %v, want %d", doc0["ts_nanos"], baseTime.UnixNano())
		}
		if doc0["ts_millis"] != baseTime.Truncate(time.Millisecond).Format(time.RFC3339Nano) {
			t.Fatalf("doc-0 ts_millis = %v, want %s", doc0["ts_millis"], baseTime.Truncate(time.Millisecond).Format(time.RFC3339Nano))
		}
		// Raw binary columns (non-UTF8 and UTF8-looking) without STRING logical type MUST be base64 encoded in JSON.
		if got, want := doc0["raw_bytes"], base64.StdEncoding.EncodeToString(rawNonUTF8); got != want {
			t.Fatalf("doc-0 raw_bytes = %v, want base64 %q", got, want)
		}
		if got, want := doc0["utf8_bytes"], base64.StdEncoding.EncodeToString(rawUTF8Looking); got != want {
			t.Fatalf("doc-0 utf8_bytes = %v, want base64 %q", got, want)
		}
		if doc0["req_uuid"] != "10111213-1415-1617-1819-1a1b1c1d1e1f" {
			t.Fatalf("doc-0 req_uuid = %v", doc0["req_uuid"])
		}
		if doc0["amount"].(json.Number).String() != "123.45" {
			t.Fatalf("doc-0 amount = %v, want 123.45", doc0["amount"])
		}
		attrs0, ok := doc0["attrs"].(map[string]any)
		if !ok || attrs0["env"] != "prod" || attrs0["method"] != "POST" {
			t.Fatalf("doc-0 attrs = %#v", doc0["attrs"])
		}
		if !reflect.DeepEqual(doc0["tags"], []any{"prod", "us-east"}) {
			t.Fatalf("doc-0 tags = %#v", doc0["tags"])
		}
		if !reflect.DeepEqual(doc0["labels"], []any{"v1", "canary"}) {
			t.Fatalf("doc-0 labels = %#v", doc0["labels"])
		}
		meta0, ok := doc0["meta"].(map[string]any)
		if !ok || meta0["host"] != "node-1" || meta0["region"] != "us-east-1" {
			t.Fatalf("doc-0 meta = %#v", doc0["meta"])
		}

		// doc-1 has NaN score and +Inf ratio -> both MUST map safely to null in JSON.
		rawDoc1, err := col2.Get([]byte("doc-1"))
		if err != nil {
			t.Fatalf("Get(doc-1): %v", err)
		}
		var doc1 map[string]any
		if err := json.Unmarshal(rawDoc1, &doc1); err != nil {
			t.Fatalf("unmarshal doc-1: %v", err)
		}
		if doc1["score"] != nil || doc1["ratio"] != nil || doc1["note"] != nil || doc1["meta"] != nil {
			t.Fatalf("doc-1 expected nulls for NaN/Inf/nil fields: score=%v ratio=%v note=%v meta=%v",
				doc1["score"], doc1["ratio"], doc1["note"], doc1["meta"])
		}
		if doc1["amount"] != -0.5 {
			t.Fatalf("doc-1 amount = %v, want -0.5", doc1["amount"])
		}
	})

	// 1b. Typed-column storage with an explicit typed bytes column.
	t.Run("TypedColumn_TypedBytesColumn", func(t *testing.T) {
		dbDir := t.TempDir()
		enableColumnRetainedPlacementCommandWAL(t, dbDir)
		d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		mgr := NewCollectionManager(d)
		t.Cleanup(func() {
			_ = mgr.Close()
			_ = d.Close()
		})
		colOpts := CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
				Columns: []ColumnStoreColumn{
					{Name: "row_num", Path: "row_num", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "raw_bytes", Path: "raw_bytes", ValueType: ColumnStoreValueBytes, Owner: TypedStorageOwnerColumnPart},
				},
			},
		}
		col := ingestFilesCreateCollection(t, mgr, "typed_bytes_col", colOpts)
		res, err := col.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{Workers: 2})
		if err != nil {
			t.Fatalf("IngestFiles(typed bytes): %v", err)
		}
		if res.RowsInserted != 4 {
			t.Fatalf("RowsInserted=%d, want 4", res.RowsInserted)
		}
		gotDoc, err := col.Get([]byte("doc-0"))
		if err != nil {
			t.Fatalf("Get(doc-0): %v", err)
		}
		var m map[string]any
		if err := json.Unmarshal(gotDoc, &m); err != nil {
			t.Fatalf("unmarshal %s: %v", string(gotDoc), err)
		}
		wantByteArr := []any{float64(0), float64(255), float64(1), float64(254), float64(128)}
		if !reflect.DeepEqual(m["raw_bytes"], wantByteArr) {
			t.Fatalf("doc-0 raw_bytes = %#v, want %#v", m["raw_bytes"], wantByteArr)
		}
	})

	// 2. EngineRow & EngineHybrid direct []RowValue fast path (zero JSON roundtrip, raw RowColBytes).
	for _, eng := range []CollectionEngine{EngineRow, EngineHybrid} {
		t.Run(string(eng), func(t *testing.T) {
			dbDir := t.TempDir()
			if eng == EngineHybrid {
				enableColumnRetainedPlacementCommandWAL(t, dbDir)
			}
			d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			mgr := NewCollectionManager(d)
			t.Cleanup(func() {
				_ = mgr.Close()
				_ = d.Close()
			})
			schema := &RowSchema{
				Columns: []RowColumnDef{
					{Name: "_id", Type: RowColString, PrimaryKey: true},
					{Name: "row_num", Type: RowColInt64},
					{Name: "small_int", Type: RowColInt64},
					{Name: "unsigned_id", Type: RowColUint64},
					{Name: "score", Type: RowColFloat64, Nullable: true},
					{Name: "ratio", Type: RowColFloat64, Nullable: true},
					{Name: "active", Type: RowColBool},
					{Name: "service", Type: RowColString},
					{Name: "note", Type: RowColString, Nullable: true},
					{Name: "raw_bytes", Type: RowColBytes},
					{Name: "utf8_bytes", Type: RowColBytes},
					{Name: "ts_millis", Type: RowColString},
					{Name: "ts_micros", Type: RowColInt64},
					{Name: "ts_nanos", Type: RowColInt64},
					{Name: "event_date", Type: RowColString},
					{Name: "req_uuid", Type: RowColString},
					{Name: "amount", Type: RowColFloat64},
					{Name: "tags", Type: RowColJSON, Nullable: true},
					{Name: "labels", Type: RowColJSON, Nullable: true},
					{Name: "attrs", Type: RowColJSON, Nullable: true},
					{Name: "meta", Type: RowColJSON, Nullable: true},
				},
			}
			preset := EnginePresetConfig{RowSchema: schema}
			if eng == EngineHybrid {
				preset.Columns = []ColumnStoreColumn{
					{Name: "row_num", Path: "row_num", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "service", Path: "service", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
				}
			}
			colOpts, err := CollectionOptionsForEngine(eng, preset)
			if err != nil {
				t.Fatalf("CollectionOptionsForEngine(%s): %v", eng, err)
			}
			col := ingestFilesCreateCollection(t, mgr, "rich_"+string(eng), colOpts)
			res, err := col.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
				Format:  IngestFilesFormatParquet,
				Workers: 2,
			})
			if err != nil {
				t.Fatalf("IngestFiles(%s): %v", eng, err)
			}
			if res.FilesProcessed != 1 || res.RowsInserted != 4 {
				t.Fatalf("%s unexpected result: %+v", eng, res)
			}
			row0, found0, err := col.GetRow([]byte("doc-0"), nil)
			if err != nil || !found0 {
				t.Fatalf("GetRow(doc-0): found=%v err=%v", found0, err)
			}
			if !bytes.Equal(row0[9].Bytes, rawNonUTF8) {
				t.Fatalf("%s raw_bytes = %x, want %x", eng, row0[9].Bytes, rawNonUTF8)
			}
			if !bytes.Equal(row0[10].Bytes, rawUTF8Looking) {
				t.Fatalf("%s utf8_bytes = %q, want %q", eng, row0[10].Bytes, rawUTF8Looking)
			}
			if row0[11].String != baseTime.Truncate(time.Millisecond).Format(time.RFC3339Nano) {
				t.Fatalf("%s ts_millis = %q", eng, row0[11].String)
			}
			if row0[12].Int64 != baseTime.UnixMicro() || row0[13].Int64 != baseTime.UnixNano() {
				t.Fatalf("%s ts_micros=%d ts_nanos=%d", eng, row0[12].Int64, row0[13].Int64)
			}
			if row0[14].String != "2026-06-15" {
				t.Fatalf("%s event_date = %q", eng, row0[14].String)
			}
			if row0[15].String != "10111213-1415-1617-1819-1a1b1c1d1e1f" {
				t.Fatalf("%s req_uuid = %q", eng, row0[15].String)
			}
			if row0[16].Float64 != 123.45 {
				t.Fatalf("%s amount = %v, want 123.45", eng, row0[16].Float64)
			}
			if !strings.Contains(string(row0[19].Bytes), `"env":"prod"`) {
				t.Fatalf("%s attrs JSON = %s", eng, string(row0[19].Bytes))
			}

			// Verify NaN/Inf mapped cleanly to NULL in nullable float64 columns on doc-1.
			row1, found1, err := col.GetRow([]byte("doc-1"), nil)
			if err != nil || !found1 {
				t.Fatalf("GetRow(doc-1): found=%v err=%v", found1, err)
			}
			if !row1[4].IsNull || !row1[5].IsNull {
				t.Fatalf("%s doc-1 expected NULL for NaN/Inf, got score=%+v ratio=%+v", eng, row1[4], row1[5])
			}
		})
	}
}

func TestIngestFiles_ParquetInt96AndFixedDecimal(t *testing.T) {
	dataDir := t.TempDir()
	pqPath := filepath.Join(dataDir, "legacy.parquet")

	schema := parquet.NewSchema("legacy", parquet.Group{
		"_id":   parquet.String(),
		"ts96":  parquet.Leaf(parquet.Int96Type),
		"price": parquet.Decimal(4, 18, parquet.FixedLenByteArrayType(9)),
	})
	f, err := os.Create(pqPath)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewWriter(f, schema)
	// 2026-01-02T03:04:05.000000123Z -> Julian day 2461043 (2026-01-02 - 1970-01-01 = 20455 days + 2440588)
	wantTime := time.Date(2026, 1, 2, 3, 4, 5, 123, time.UTC)
	days := wantTime.Unix() / 86400
	nanosOfDay := uint64((wantTime.Unix()%86400)*1_000_000_000 + int64(wantTime.Nanosecond()))
	i96 := deprecated.Int96{
		uint32(nanosOfDay),
		uint32(nanosOfDay >> 32),
		uint32(2440588 + days),
	}
	// FixedLenByteArray(9) big-endian two's complement for -123456789 (scale 4 => -12345.6789).
	// -123456789 in 72-bit two's complement:
	negVal := int64(-123456789)
	decBytes := []byte{0xff, byte(negVal >> 56), byte(negVal >> 48), byte(negVal >> 40), byte(negVal >> 32), byte(negVal >> 24), byte(negVal >> 16), byte(negVal >> 8), byte(negVal)}

	// parquet.Group orders fields alphabetically: "_id" (0), "price" (1), "ts96" (2).
	row := parquet.Row{
		parquet.ValueOf("legacy-1").Level(0, 0, 0),
		parquet.FixedLenByteArrayValue(decBytes).Level(0, 0, 1),
		parquet.Int96Value(i96).Level(0, 0, 2),
	}
	if _, err := w.WriteRows([]parquet.Row{row}); err != nil {
		t.Fatalf("WriteRows: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}
	_ = f.Close()

	mgr := ingestFilesOpenTestManager(t)
	col := ingestFilesCreateCollection(t, mgr, "legacy_col", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	res, err := col.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{Workers: 1})
	if err != nil {
		t.Fatalf("IngestFiles: %v", err)
	}
	if res.RowsInserted != 1 {
		t.Fatalf("RowsInserted=%d, want 1", res.RowsInserted)
	}
	gotRaw, err := col.Get([]byte("legacy-1"))
	if err != nil {
		t.Fatalf("Get(legacy-1): %v", err)
	}
	var got map[string]any
	dec := json.NewDecoder(bytes.NewReader(gotRaw))
	dec.UseNumber()
	if err := dec.Decode(&got); err != nil {
		t.Fatalf("decode %s: %v", string(gotRaw), err)
	}
	if got["ts96"] != wantTime.Format(time.RFC3339Nano) {
		t.Fatalf("ts96 = %v, want %s", got["ts96"], wantTime.Format(time.RFC3339Nano))
	}
	if got["price"].(json.Number).String() != "-12345.6789" {
		t.Fatalf("price = %v, want -12345.6789", got["price"])
	}
}

type parquetWideRow struct {
	ID      string            `parquet:"_id"`
	TS      int64             `parquet:"ts"`
	Service string            `parquet:"service"`
	Status  int32             `parquet:"status"`
	Body    string            `parquet:"body"`
	Extra1  string            `parquet:"extra1"`
	Extra2  int64             `parquet:"extra2"`
	Attrs   map[string]string `parquet:"attrs"`
}

func TestIngestFiles_ParquetColumnProjection(t *testing.T) {
	dataDir := t.TempDir()
	pqPath := filepath.Join(dataDir, "wide.parquet")

	f, err := os.Create(pqPath)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[parquetWideRow](f)
	rows := make([]parquetWideRow, 200)
	for i := range rows {
		rows[i] = parquetWideRow{
			ID:      fmt.Sprintf("w-%03d", i),
			TS:      int64(1700000000 + i),
			Service: fmt.Sprintf("svc-%d", i%5),
			Status:  200,
			Body:    strings.Repeat("x", 512),
			Extra1:  "should-not-be-read",
			Extra2:  999999,
			Attrs:   map[string]string{"skip": "me"},
		}
	}
	if _, err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	mgr := ingestFilesOpenTestManager(t)
	col := ingestFilesCreateCollection(t, mgr, "proj_col", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	res, err := col.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
		ParquetColumns: []string{"_id", "ts", "service"},
		Workers:        2,
	})
	if err != nil {
		t.Fatalf("IngestFiles(projection): %v", err)
	}
	if res.RowsInserted != 200 {
		t.Fatalf("RowsInserted=%d, want 200", res.RowsInserted)
	}
	raw, err := col.Get([]byte("w-007"))
	if err != nil {
		t.Fatalf("Get(w-007): %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("expected exactly 3 projected keys, got %v", got)
	}
	if got["service"] != "svc-2" || int64(got["ts"].(float64)) != 1700000007 {
		t.Fatalf("unexpected projected values: %v", got)
	}
	if _, hasBody := got["body"]; hasBody {
		t.Fatalf("unprojected column 'body' leaked into document: %v", got)
	}

	// Missing requested column fails under OnError=stop.
	colStop := ingestFilesCreateCollection(t, mgr, "proj_stop", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	if _, err := colStop.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
		ParquetColumns: []string{"ts", "does_not_exist"},
		OnError:        IngestFilesOnErrorStop,
	}); err == nil {
		t.Fatal("expected error for missing projected column under OnError=stop")
	}
}

func TestIngestFiles_ParquetMultiRowGroupParallelAndCorrupt(t *testing.T) {
	dataDir := t.TempDir()
	pqPath := filepath.Join(dataDir, "multi8.parquet")

	type simpleRow struct {
		ID      string `parquet:"_id"`
		GroupID int32  `parquet:"group_id"`
		Val     int64  `parquet:"val"`
		Service string `parquet:"service"`
	}

	f, err := os.Create(pqPath)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[simpleRow](f)
	const numGroups = 8
	const rowsPerGroup = 250
	for g := 0; g < numGroups; g++ {
		batch := make([]simpleRow, rowsPerGroup)
		for i := 0; i < rowsPerGroup; i++ {
			idNum := g*rowsPerGroup + i
			batch[i] = simpleRow{
				ID:      fmt.Sprintf("r-%05d", idNum),
				GroupID: int32(g),
				Val:     int64(idNum * 10),
				Service: fmt.Sprintf("svc-%d", g%4),
			}
		}
		if _, err := w.Write(batch); err != nil {
			t.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	fi, err := os.Stat(pqPath)
	if err != nil {
		t.Fatal(err)
	}

	// Verify 1 file with 8 row groups scales across Workers=4 under -race and matches Workers=1.
	mgr1 := ingestFilesOpenTestManager(t)
	col1 := ingestFilesCreateCollection(t, mgr1, "par1", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	res1, err := col1.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{Workers: 1, BatchSize: 128})
	if err != nil {
		t.Fatalf("IngestFiles(Workers=1): %v", err)
	}

	mgr4 := ingestFilesOpenTestManager(t)
	col4 := ingestFilesCreateCollection(t, mgr4, "par4", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	res4, err := col4.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{Workers: 4, BatchSize: 128})
	if err != nil {
		t.Fatalf("IngestFiles(Workers=4): %v", err)
	}

	wantRows := int64(numGroups * rowsPerGroup)
	for _, r := range []IngestFilesResult{res1, res4} {
		if r.FilesProcessed != 1 || r.RowsInserted != wantRows || r.BytesRead != fi.Size() {
			t.Fatalf("unexpected result: %+v (want files=1 rows=%d bytes=%d)", r, wantRows, fi.Size())
		}
	}
	docs1 := ingestFilesReadAllDocs(t, col1)
	docs4 := ingestFilesReadAllDocs(t, col4)
	if !reflect.DeepEqual(docs1, docs4) {
		t.Fatalf("Workers=1 (%d docs) vs Workers=4 (%d docs) mismatch", len(docs1), len(docs4))
	}

	// Corrupt Parquet file alongside valid file: stop vs ignore.
	corruptPath := filepath.Join(dataDir, "z_corrupt.parquet")
	if err := os.WriteFile(corruptPath, []byte("not-a-valid-parquet-file"), 0o644); err != nil {
		t.Fatal(err)
	}

	mgrStop := ingestFilesOpenTestManager(t)
	colStop := ingestFilesCreateCollection(t, mgrStop, "corrupt_stop", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	if _, err := colStop.IngestFiles(context.Background(), []string{filepath.Join(dataDir, "*.parquet")}, IngestFilesOptions{
		OnError: IngestFilesOnErrorStop,
		Workers: 4,
	}); err == nil {
		t.Fatal("expected error on corrupt parquet file under OnError=stop")
	}

	mgrIgn := ingestFilesOpenTestManager(t)
	colIgn := ingestFilesCreateCollection(t, mgrIgn, "corrupt_ign", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	resIgn, err := colIgn.IngestFiles(context.Background(), []string{filepath.Join(dataDir, "*.parquet")}, IngestFilesOptions{
		OnError: IngestFilesOnErrorIgnore,
		Workers: 4,
	})
	if err != nil {
		t.Fatalf("IngestFiles(corrupt OnError=ignore): %v", err)
	}
	if resIgn.RowsInserted != wantRows || resIgn.FilesProcessed != 1 || resIgn.RowsSkipped < 1 {
		t.Fatalf("unexpected OnError=ignore result: %+v", resIgn)
	}
}

func TestIngestFiles_ParquetRowSchemaUnknownColumnOnError(t *testing.T) {
	dataDir := t.TempDir()
	pqPath := filepath.Join(dataDir, "extra.parquet")

	type extraRow struct {
		ID    int64  `parquet:"id"`
		Name  string `parquet:"name"`
		Extra string `parquet:"extra"`
	}
	f, err := os.Create(pqPath)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[extraRow](f)
	if _, err := w.Write([]extraRow{{ID: 1, Name: "a", Extra: "x"}, {ID: 2, Name: "b", Extra: "y"}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "name", Type: RowColString},
		},
		OrderedPrimaryKeyIDs: true,
	}
	opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: schema})
	if err != nil {
		t.Fatal(err)
	}

	mgrStop := ingestFilesOpenTestManager(t)
	colStop := ingestFilesCreateCollection(t, mgrStop, "row_stop", opts)
	if _, err := colStop.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{OnError: IngestFilesOnErrorStop}); err == nil {
		t.Fatal("expected error for unknown Parquet column on RowSchema under OnError=stop")
	}

	mgrIgn := ingestFilesOpenTestManager(t)
	colIgn := ingestFilesCreateCollection(t, mgrIgn, "row_ign", opts)
	res, err := colIgn.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{OnError: IngestFilesOnErrorIgnore})
	if err != nil {
		t.Fatalf("IngestFiles(OnError=ignore): %v", err)
	}
	if res.RowsInserted != 2 {
		t.Fatalf("RowsInserted=%d, want 2", res.RowsInserted)
	}
}

func TestIngestFiles_ParquetDecimalToIntegerRowSchema(t *testing.T) {
	dataDir := t.TempDir()
	pqPath := filepath.Join(dataDir, "decimals.parquet")

	type decRow struct {
		ID    string `parquet:"_id"`
		Dec32 int32  `parquet:"dec32,decimal(2:9)"`
		Dec64 int64  `parquet:"dec64,decimal(2:12)"`
	}
	f, err := os.Create(pqPath)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[decRow](f)
	if _, err := w.Write([]decRow{
		{ID: "exact-pos", Dec32: 12300, Dec64: 45600}, // 123.00, 456.00 -> valid int64 & uint64
		{ID: "exact-zero", Dec32: 0, Dec64: 0},        // 0.00, 0.00 -> valid int64 & uint64
		{ID: "exact-neg", Dec32: -4500, Dec64: -7800}, // -45.00, -78.00 -> valid int64, invalid uint64
		{ID: "frac-32", Dec32: 12345, Dec64: 100},     // 123.45 -> invalid int64 & uint64
		{ID: "frac-64", Dec32: 100, Dec64: 12345},     // 123.45 -> invalid int64 & uint64
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	// 1. RowColInt64 target: exact values scale cleanly; fractional values fail on stop & skip on ignore.
	intSchema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "_id", Type: RowColString, PrimaryKey: true},
			{Name: "dec32", Type: RowColInt64},
			{Name: "dec64", Type: RowColInt64},
		},
	}
	intOpts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: intSchema})
	if err != nil {
		t.Fatal(err)
	}

	mgrStop := ingestFilesOpenTestManager(t)
	colStop := ingestFilesCreateCollection(t, mgrStop, "dec_int_stop", intOpts)
	if _, err := colStop.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
		Format:  IngestFilesFormatParquet,
		OnError: IngestFilesOnErrorStop,
	}); err == nil {
		t.Fatal("expected error for fractional DECIMAL into RowColInt64 under OnError=stop")
	}

	mgrIgn := ingestFilesOpenTestManager(t)
	colIgn := ingestFilesCreateCollection(t, mgrIgn, "dec_int_ign", intOpts)
	resInt, err := colIgn.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
		Format:  IngestFilesFormatParquet,
		OnError: IngestFilesOnErrorIgnore,
	})
	if err != nil {
		t.Fatalf("IngestFiles(decimal int64 ignore): %v", err)
	}
	if resInt.RowsInserted != 3 || resInt.RowsSkipped != 2 {
		t.Fatalf("int64 decimal got inserted=%d skipped=%d, want 3/2", resInt.RowsInserted, resInt.RowsSkipped)
	}
	rowPos, found, err := colIgn.GetRow([]byte("exact-pos"), nil)
	if err != nil || !found {
		t.Fatalf("GetRow(exact-pos): found=%v err=%v", found, err)
	}
	if rowPos[1].Int64 != 123 || rowPos[2].Int64 != 456 {
		t.Fatalf("exact-pos got (%d, %d), want (123, 456)", rowPos[1].Int64, rowPos[2].Int64)
	}
	rowNeg, found, err := colIgn.GetRow([]byte("exact-neg"), nil)
	if err != nil || !found {
		t.Fatalf("GetRow(exact-neg): found=%v err=%v", found, err)
	}
	if rowNeg[1].Int64 != -45 || rowNeg[2].Int64 != -78 {
		t.Fatalf("exact-neg got (%d, %d), want (-45, -78)", rowNeg[1].Int64, rowNeg[2].Int64)
	}

	// 2. RowColUint64 target: exact non-negative values scale cleanly; negative & fractional rejected/skipped.
	uintSchema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "_id", Type: RowColString, PrimaryKey: true},
			{Name: "dec32", Type: RowColUint64},
			{Name: "dec64", Type: RowColUint64},
		},
	}
	uintOpts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: uintSchema})
	if err != nil {
		t.Fatal(err)
	}
	mgrU := ingestFilesOpenTestManager(t)
	colU := ingestFilesCreateCollection(t, mgrU, "dec_uint_ign", uintOpts)
	resU, err := colU.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
		Format:  IngestFilesFormatParquet,
		OnError: IngestFilesOnErrorIgnore,
	})
	if err != nil {
		t.Fatalf("IngestFiles(decimal uint64 ignore): %v", err)
	}
	if resU.RowsInserted != 2 || resU.RowsSkipped != 3 {
		t.Fatalf("uint64 decimal got inserted=%d skipped=%d, want 2/3", resU.RowsInserted, resU.RowsSkipped)
	}
	rowU, found, err := colU.GetRow([]byte("exact-pos"), nil)
	if err != nil || !found {
		t.Fatalf("GetRow(uint exact-pos): found=%v err=%v", found, err)
	}
	if rowU[1].Uint64 != 123 || rowU[2].Uint64 != 456 {
		t.Fatalf("uint exact-pos got (%d, %d), want (123, 456)", rowU[1].Uint64, rowU[2].Uint64)
	}
}

func TestIngestFiles_ParquetNestedColumnTypesPropagation(t *testing.T) {
	dataDir := t.TempDir()
	pqPath := filepath.Join(dataDir, "nested_declared.parquet")

	type nestedMeta struct {
		TS  int64  `parquet:"ts,timestamp(nanosecond)"`
		Raw []byte `parquet:"raw"`
	}
	type nestedRow struct {
		ID   string     `parquet:"_id"`
		Meta nestedMeta `parquet:"meta"`
	}
	baseNS := time.Date(2026, 8, 1, 9, 30, 0, 123456789, time.UTC).UnixNano()
	rawPayload := []byte{0x00, 0xFF, 0x2A}

	f, err := os.Create(pqPath)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[nestedRow](f)
	if _, err := w.Write([]nestedRow{
		{ID: "n-1", Meta: nestedMeta{TS: baseNS, Raw: rawPayload}},
		{ID: "n-2", Meta: nestedMeta{TS: baseNS + 1000, Raw: []byte{0x01, 0x02}}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	dbDir := t.TempDir()
	enableColumnRetainedPlacementCommandWAL(t, dbDir)
	d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(d)
	t.Cleanup(func() {
		_ = mgr.Close()
		_ = d.Close()
	})

	colOpts := CollectionOptions{
		DocumentFormat: DocumentFormatJSON,
		ColumnStore: &ColumnStoreConfig{
			Enabled:                 true,
			RetainedPayload:         ColumnRetainedPayloadNonColumn,
			RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
			Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
			Columns: []ColumnStoreColumn{
				{Name: "meta_ts", Path: "meta.ts", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				{Name: "meta_raw", Path: "meta.raw", ValueType: ColumnStoreValueBytes, Owner: TypedStorageOwnerColumnPart},
			},
		},
	}
	col := ingestFilesCreateCollection(t, mgr, "nested_typed_col", colOpts)
	res, err := col.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{Workers: 2})
	if err != nil {
		t.Fatalf("IngestFiles(nested declared paths): %v", err)
	}
	if res.RowsInserted != 2 {
		t.Fatalf("RowsInserted=%d, want 2", res.RowsInserted)
	}

	gotRaw, err := col.Get([]byte("n-1"))
	if err != nil {
		t.Fatalf("Get(n-1): %v", err)
	}
	var got map[string]any
	dec := json.NewDecoder(bytes.NewReader(gotRaw))
	dec.UseNumber()
	if err := dec.Decode(&got); err != nil {
		t.Fatalf("decode %s: %v", string(gotRaw), err)
	}
	metaObj, ok := got["meta"].(map[string]any)
	if !ok {
		t.Fatalf("meta = %#v, want object", got["meta"])
	}
	if metaObj["ts"].(json.Number).String() != fmt.Sprintf("%d", baseNS) {
		t.Fatalf("meta.ts = %v, want %d", metaObj["ts"], baseNS)
	}
	wantBytes := []any{json.Number("0"), json.Number("255"), json.Number("42")}
	if !reflect.DeepEqual(metaObj["raw"], wantBytes) {
		t.Fatalf("meta.raw = %#v, want %#v", metaObj["raw"], wantBytes)
	}
}

func TestIngestFiles_ParquetOpenRegistryReleasesCompletedFiles(t *testing.T) {
	dataDir := t.TempDir()
	const numFiles = ingestParquetMaxOpenFiles + 16 // 80 files (> 64 feeder path)
	const rowsPerFile = 10

	type tinyRow struct {
		ID  string `parquet:"_id"`
		Seq int64  `parquet:"seq"`
	}
	for fi := 0; fi < numFiles; fi++ {
		p := filepath.Join(dataDir, fmt.Sprintf("part_%03d.parquet", fi))
		f, err := os.Create(p)
		if err != nil {
			t.Fatal(err)
		}
		w := parquet.NewGenericWriter[tinyRow](f)
		// 2 row groups per file to verify refcounting releases state on last row group.
		for g := 0; g < 2; g++ {
			batch := make([]tinyRow, rowsPerFile/2)
			for i := range batch {
				seq := int64(fi*rowsPerFile + g*(rowsPerFile/2) + i)
				batch[i] = tinyRow{ID: fmt.Sprintf("k-%05d", seq), Seq: seq}
			}
			if _, err := w.Write(batch); err != nil {
				t.Fatal(err)
			}
			if err := w.Flush(); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		_ = f.Close()
	}

	var gotBefore, gotAfter, gotPeak int
	prevHook := ingestParquetTestRegistryHook
	ingestParquetTestRegistryHook = func(activeBeforeClose, activeAfterClose, peak int) {
		gotBefore = activeBeforeClose
		gotAfter = activeAfterClose
		gotPeak = peak
	}
	t.Cleanup(func() {
		ingestParquetTestRegistryHook = prevHook
	})

	mgr := ingestFilesOpenTestManager(t)
	col := ingestFilesCreateCollection(t, mgr, "many_pq", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	res, err := col.IngestFiles(context.Background(), []string{filepath.Join(dataDir, "part_*.parquet")}, IngestFilesOptions{
		Format:  IngestFilesFormatParquet,
		Workers: 4,
	})
	if err != nil {
		t.Fatalf("IngestFiles(80 parquet files): %v", err)
	}
	if res.FilesProcessed != numFiles || res.RowsInserted != numFiles*rowsPerFile {
		t.Fatalf("unexpected result: %+v (want files=%d rows=%d)", res, numFiles, numFiles*rowsPerFile)
	}
	if gotBefore != 0 || gotAfter != 0 {
		t.Fatalf("expected completed Parquet states released before final cleanup: activeBefore=%d activeAfter=%d", gotBefore, gotAfter)
	}
	if gotPeak <= 0 || gotPeak > ingestParquetMaxOpenFiles {
		t.Fatalf("expected peak active Parquet states in [1, %d], got %d", ingestParquetMaxOpenFiles, gotPeak)
	}

	// Verify early cancellation cleans up all remaining in-flight states in defer.
	gotBefore, gotAfter, gotPeak = -1, -1, -1
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	colCancel := ingestFilesCreateCollection(t, mgr, "many_pq_cancel", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	if _, err := colCancel.IngestFiles(cancelCtx, []string{filepath.Join(dataDir, "part_*.parquet")}, IngestFilesOptions{
		Format:  IngestFilesFormatParquet,
		Workers: 4,
	}); err == nil {
		t.Fatal("expected context.Canceled error")
	}

	// Mid-ingest cancellation on a live run with a corrupt file under OnError=stop
	// must also drain/close every remaining open state so activeAfter == 0.
	corruptPath := filepath.Join(dataDir, "part_010_corrupt.parquet")
	if err := os.WriteFile(corruptPath, []byte("bad-parquet"), 0o644); err != nil {
		t.Fatal(err)
	}
	gotBefore, gotAfter, gotPeak = -1, -1, -1
	colErr := ingestFilesCreateCollection(t, mgr, "many_pq_err", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	if _, err := colErr.IngestFiles(context.Background(), []string{filepath.Join(dataDir, "part_*.parquet")}, IngestFilesOptions{
		Format:  IngestFilesFormatParquet,
		OnError: IngestFilesOnErrorStop,
		Workers: 4,
	}); err == nil {
		t.Fatal("expected error on corrupt parquet file")
	}
	if gotAfter != 0 {
		t.Fatalf("expected activeAfter == 0 after mid-ingest error cleanup, got %d", gotAfter)
	}
}

func TestIngestFiles_ParquetFloat32VectorLogicalConversions(t *testing.T) {
	dataDir := t.TempDir()

	// 1. LIST<DECIMAL(10,2)> and LIST<UINT64> (with value > MaxInt64) into RowColFloat32Vector.
	pqPath := filepath.Join(dataDir, "vec_logical.parquet")
	vecSchema := parquet.NewSchema("vec_logical", parquet.Group{
		"_id":    parquet.String(),
		"decvec": parquet.List(parquet.Decimal(2, 10, parquet.Int64Type)),
		"u64vec": parquet.List(parquet.Uint(64)),
	})
	f, err := os.Create(pqPath)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewWriter(f, vecSchema)
	highU64 := uint64(1) << 63
	// parquet.Group alphabetical order: "_id" (0), "decvec" (1), "u64vec" (2).
	// For 3-level List(required leaf): list is Required (D=0), repeated group (R=1, D=1), leaf is Required (R=1, D=1).
	row := parquet.Row{
		parquet.ValueOf("v-1").Level(0, 0, 0),
		parquet.Int64Value(12345).Level(0, 1, 1), // 123.45
		parquet.Int64Value(-250).Level(1, 1, 1),  // -2.50
		parquet.Int64Value(int64(highU64)).Level(0, 1, 2),
		parquet.Int64Value(42).Level(1, 1, 2),
	}
	if _, err := w.WriteRows([]parquet.Row{row}); err != nil {
		t.Fatalf("WriteRows(vec_logical): %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close(vec_logical): %v", err)
	}
	_ = f.Close()

	rowSchema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "_id", Type: RowColString, PrimaryKey: true},
			{Name: "decvec", Type: RowColFloat32Vector},
			{Name: "u64vec", Type: RowColFloat32Vector},
		},
	}
	colOpts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: rowSchema})
	if err != nil {
		t.Fatal(err)
	}
	mgr := ingestFilesOpenTestManager(t)
	col := ingestFilesCreateCollection(t, mgr, "vec_logical_col", colOpts)
	res, err := col.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{Format: IngestFilesFormatParquet})
	if err != nil {
		t.Fatalf("IngestFiles(vec_logical): %v", err)
	}
	if res.RowsInserted != 1 {
		t.Fatalf("RowsInserted=%d, want 1", res.RowsInserted)
	}
	gotRow, found, err := col.GetRow([]byte("v-1"), nil)
	if err != nil || !found {
		t.Fatalf("GetRow(v-1): found=%v err=%v", found, err)
	}
	wantDec := []float32{float32(123.45), float32(-2.50)}
	if !reflect.DeepEqual(gotRow[1].Float32Vector, wantDec) {
		t.Fatalf("decvec = %v, want %v", gotRow[1].Float32Vector, wantDec)
	}
	wantU64 := []float32{float32(highU64), float32(42)}
	if !reflect.DeepEqual(gotRow[2].Float32Vector, wantU64) || gotRow[2].Float32Vector[0] <= 0 {
		t.Fatalf("u64vec = %v, want %v (positive)", gotRow[2].Float32Vector, wantU64)
	}

	// 2. Unsupported logical types (TIMESTAMP, DATE, STRING) in LIST targeting RowColFloat32Vector must fail under stop & skip under ignore.
	badPath := filepath.Join(dataDir, "vec_bad_logical.parquet")
	badSchema := parquet.NewSchema("vec_bad", parquet.Group{
		"_id":   parquet.String(),
		"tsvec": parquet.List(parquet.Timestamp(parquet.Nanosecond)),
	})
	bf, err := os.Create(badPath)
	if err != nil {
		t.Fatal(err)
	}
	bw := parquet.NewWriter(bf, badSchema)
	badRow := parquet.Row{
		parquet.ValueOf("bad-1").Level(0, 0, 0),
		parquet.Int64Value(1700000000000000000).Level(0, 1, 1),
	}
	if _, err := bw.WriteRows([]parquet.Row{badRow}); err != nil {
		t.Fatalf("WriteRows(vec_bad): %v", err)
	}
	if err := bw.Close(); err != nil {
		t.Fatalf("Close(vec_bad): %v", err)
	}
	_ = bf.Close()

	badRowSchema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "_id", Type: RowColString, PrimaryKey: true},
			{Name: "tsvec", Type: RowColFloat32Vector},
		},
	}
	badOpts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: badRowSchema})
	if err != nil {
		t.Fatal(err)
	}
	colStop := ingestFilesCreateCollection(t, mgr, "vec_bad_stop", badOpts)
	if _, err := colStop.IngestFiles(context.Background(), []string{badPath}, IngestFilesOptions{
		Format:  IngestFilesFormatParquet,
		OnError: IngestFilesOnErrorStop,
	}); err == nil {
		t.Fatal("expected error for LIST<TIMESTAMP> targeting RowColFloat32Vector under OnError=stop")
	}
	colIgn := ingestFilesCreateCollection(t, mgr, "vec_bad_ign", badOpts)
	resIgn, err := colIgn.IngestFiles(context.Background(), []string{badPath}, IngestFilesOptions{
		Format:  IngestFilesFormatParquet,
		OnError: IngestFilesOnErrorIgnore,
	})
	if err != nil {
		t.Fatalf("IngestFiles(vec_bad ignore): %v", err)
	}
	if resIgn.RowsInserted != 0 || resIgn.RowsSkipped != 1 {
		t.Fatalf("vec_bad ignore got inserted=%d skipped=%d, want 0/1", resIgn.RowsInserted, resIgn.RowsSkipped)
	}
}

func TestIngestFiles_ParquetRawBinaryIDInjectiveBase64(t *testing.T) {
	dataDir := t.TempDir()
	pqPath := filepath.Join(dataDir, "raw_bin_ids.parquet")

	type binIDRow struct {
		ID  []byte `parquet:"_id"`
		Tag string `parquet:"tag"`
	}
	f, err := os.Create(pqPath)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[binIDRow](f)
	if _, err := w.Write([]binIDRow{
		{ID: []byte{0xff}, Tag: "raw-byte"},
		{ID: []byte("/w=="), Tag: "ascii-b64"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	wantKeyRaw := base64.StdEncoding.EncodeToString([]byte{0xff})     // "/w=="
	wantKeyASCII := base64.StdEncoding.EncodeToString([]byte("/w==")) // "L3c9PQ=="
	if wantKeyRaw != "/w==" || wantKeyASCII != "L3c9PQ==" {
		t.Fatalf("unexpected base64 expectations: %q %q", wantKeyRaw, wantKeyASCII)
	}

	// Verify both schemaless JSON and typed-column collections ingest without duplicate-ID collision.
	t.Run("DocumentJSON", func(t *testing.T) {
		mgr := ingestFilesOpenTestManager(t)
		col := ingestFilesCreateCollection(t, mgr, "bin_id_doc", CollectionOptions{DocumentFormat: DocumentFormatJSON})
		res, err := col.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{Format: IngestFilesFormatParquet})
		if err != nil {
			t.Fatalf("IngestFiles(DocumentJSON): %v", err)
		}
		if res.RowsInserted != 2 || res.RowsSkipped != 0 {
			t.Fatalf("unexpected result: %+v", res)
		}
		for _, tc := range []struct {
			key string
			tag string
		}{
			{wantKeyRaw, "raw-byte"},
			{wantKeyASCII, "ascii-b64"},
		} {
			rawDoc, err := col.Get([]byte(tc.key))
			if err != nil {
				t.Fatalf("Get(%q): %v", tc.key, err)
			}
			var got map[string]any
			if err := json.Unmarshal(rawDoc, &got); err != nil {
				t.Fatalf("unmarshal %s: %v", string(rawDoc), err)
			}
			if got["_id"] != tc.key || got["tag"] != tc.tag {
				t.Fatalf("doc[%q] = %#v, want _id=%q tag=%q", tc.key, got, tc.key, tc.tag)
			}
		}
	})

	t.Run("TypedColumn", func(t *testing.T) {
		dbDir := t.TempDir()
		enableColumnRetainedPlacementCommandWAL(t, dbDir)
		d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		mgr := NewCollectionManager(d)
		t.Cleanup(func() {
			_ = mgr.Close()
			_ = d.Close()
		})
		colOpts := CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
				Columns: []ColumnStoreColumn{
					{Name: "tag", Path: "tag", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
				},
			},
		}
		col := ingestFilesCreateCollection(t, mgr, "bin_id_col", colOpts)
		res, err := col.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{Format: IngestFilesFormatParquet})
		if err != nil {
			t.Fatalf("IngestFiles(TypedColumn): %v", err)
		}
		if res.RowsInserted != 2 || res.RowsSkipped != 0 {
			t.Fatalf("unexpected result: %+v", res)
		}
		for _, tc := range []struct {
			key string
			tag string
		}{
			{wantKeyRaw, "raw-byte"},
			{wantKeyASCII, "ascii-b64"},
		} {
			rawDoc, err := col.Get([]byte(tc.key))
			if err != nil {
				t.Fatalf("Get(%q): %v", tc.key, err)
			}
			var got map[string]any
			if err := json.Unmarshal(rawDoc, &got); err != nil {
				t.Fatalf("unmarshal %s: %v", string(rawDoc), err)
			}
			if got["_id"] != tc.key || got["tag"] != tc.tag {
				t.Fatalf("doc[%q] = %#v, want _id=%q tag=%q", tc.key, got, tc.key, tc.tag)
			}
		}
	})
}

func TestIngestFiles_ParquetDeclaredDecimalIntAndMismatchOnError(t *testing.T) {
	dataDir := t.TempDir()
	pqPath := filepath.Join(dataDir, "declared_dec_and_mismatch.parquet")

	schema := parquet.NewSchema("declared", parquet.Group{
		"_id":    parquet.String(),
		"amount": parquet.Decimal(2, 10, parquet.Int64Type),
		"count":  parquet.String(),
	})
	f, err := os.Create(pqPath)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewWriter(f, schema)
	// Fields are ordered alphabetically: "_id" (0), "amount" (1), "count" (2).
	rows := []parquet.Row{
		{
			parquet.ValueOf("ok-1").Level(0, 0, 0),
			parquet.Int64Value(12300).Level(0, 0, 1), // 123.00 -> exact int 123
			parquet.ValueOf("42").Level(0, 0, 2),
		},
		{
			parquet.ValueOf("bad-frac").Level(0, 0, 0),
			parquet.Int64Value(12345).Level(0, 0, 1), // 123.45 -> fractional error for int64
			parquet.ValueOf("7").Level(0, 0, 2),
		},
		{
			parquet.ValueOf("bad-str").Level(0, 0, 0),
			parquet.Int64Value(500).Level(0, 0, 1), // 5.00 -> exact int 5
			parquet.ValueOf("not an integer").Level(0, 0, 2),
		},
	}
	if _, err := w.WriteRows(rows); err != nil {
		t.Fatalf("WriteRows: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}
	_ = f.Close()

	openTypedCol := func(t *testing.T, name string) *Collection {
		t.Helper()
		dbDir := t.TempDir()
		enableColumnRetainedPlacementCommandWAL(t, dbDir)
		d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		mgr := NewCollectionManager(d)
		t.Cleanup(func() {
			_ = mgr.Close()
			_ = d.Close()
		})
		colOpts := CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
				Columns: []ColumnStoreColumn{
					{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "count", Path: "count", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		}
		return ingestFilesCreateCollection(t, mgr, name, colOpts)
	}

	colStop := openTypedCol(t, "decl_stop")
	if _, err := colStop.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
		Format:  IngestFilesFormatParquet,
		OnError: IngestFilesOnErrorStop,
	}); err == nil {
		t.Fatal("expected error for fractional decimal / non-integer string under OnError=stop")
	}

	colIgn := openTypedCol(t, "decl_ign")
	res, err := colIgn.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
		Format:  IngestFilesFormatParquet,
		OnError: IngestFilesOnErrorIgnore,
	})
	if err != nil {
		t.Fatalf("IngestFiles(OnError=ignore): %v", err)
	}
	if res.RowsInserted != 1 || res.RowsSkipped != 2 {
		t.Fatalf("got inserted=%d skipped=%d, want 1/2", res.RowsInserted, res.RowsSkipped)
	}
	rawDoc, err := colIgn.Get([]byte("ok-1"))
	if err != nil {
		t.Fatalf("Get(ok-1): %v", err)
	}
	var got map[string]any
	dec := json.NewDecoder(bytes.NewReader(rawDoc))
	dec.UseNumber()
	if err := dec.Decode(&got); err != nil {
		t.Fatalf("decode %s: %v", string(rawDoc), err)
	}
	if got["amount"].(json.Number).String() != "123" {
		t.Fatalf("amount = %v, want exact integer 123", got["amount"])
	}
	if got["count"].(json.Number).String() != "42" {
		t.Fatalf("count = %v, want exact integer 42", got["count"])
	}
}

func makeParquetInt96FromTime(t time.Time) deprecated.Int96 {
	u := t.UTC()
	sec := u.Unix()
	days := sec / 86400
	remSec := sec % 86400
	if remSec < 0 {
		remSec += 86400
		days--
	}
	nanosOfDay := uint64(remSec*1_000_000_000 + int64(u.Nanosecond()))
	return deprecated.Int96{
		uint32(nanosOfDay),
		uint32(nanosOfDay >> 32),
		uint32(int64(2440588) + days),
	}
}

func TestIngestFiles_ParquetInt96OverflowRange(t *testing.T) {
	dataDir := t.TempDir()
	pqPath := filepath.Join(dataDir, "int96_range.parquet")

	tLow := time.Date(1600, 1, 1, 0, 0, 0, 0, time.UTC)
	tOK := time.Date(2026, 1, 2, 3, 4, 5, 123, time.UTC)
	tHigh := time.Date(2500, 1, 1, 0, 0, 0, 0, time.UTC)

	schema := parquet.NewSchema("int96_range", parquet.Group{
		"_id":  parquet.String(),
		"ts96": parquet.Leaf(parquet.Int96Type),
	})
	f, err := os.Create(pqPath)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewWriter(f, schema)
	rows := []parquet.Row{
		{parquet.ValueOf("low").Level(0, 0, 0), parquet.Int96Value(makeParquetInt96FromTime(tLow)).Level(0, 0, 1)},
		{parquet.ValueOf("ok").Level(0, 0, 0), parquet.Int96Value(makeParquetInt96FromTime(tOK)).Level(0, 0, 1)},
		{parquet.ValueOf("high").Level(0, 0, 0), parquet.Int96Value(makeParquetInt96FromTime(tHigh)).Level(0, 0, 1)},
	}
	if _, err := w.WriteRows(rows); err != nil {
		t.Fatalf("WriteRows: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}
	_ = f.Close()

	// 1. RowSchema targeting RowColInt64 rejects out-of-range INT96 timestamps.
	rowOpts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{
		RowSchema: &RowSchema{
			Columns: []RowColumnDef{
				{Name: "_id", Type: RowColString, PrimaryKey: true},
				{Name: "ts96", Type: RowColInt64},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	mgrRow := ingestFilesOpenTestManager(t)
	colRowStop := ingestFilesCreateCollection(t, mgrRow, "i96_row_stop", rowOpts)
	if _, err := colRowStop.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
		Format:  IngestFilesFormatParquet,
		OnError: IngestFilesOnErrorStop,
	}); err == nil {
		t.Fatal("expected INT96 range error for RowColInt64 under OnError=stop")
	}
	colRowIgn := ingestFilesCreateCollection(t, mgrRow, "i96_row_ign", rowOpts)
	resRow, err := colRowIgn.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
		Format:  IngestFilesFormatParquet,
		OnError: IngestFilesOnErrorIgnore,
	})
	if err != nil {
		t.Fatalf("RowColInt64 OnError=ignore: %v", err)
	}
	if resRow.RowsInserted != 1 || resRow.RowsSkipped != 2 {
		t.Fatalf("RowColInt64 ignore got inserted=%d skipped=%d, want 1/2", resRow.RowsInserted, resRow.RowsSkipped)
	}
	gotVals, found, err := colRowIgn.GetRow([]byte("ok"), nil)
	if err != nil || !found {
		t.Fatalf("GetRow(ok): found=%v err=%v", found, err)
	}
	if gotVals[1].Int64 != tOK.UnixNano() {
		t.Fatalf("RowColInt64 ok ts96 = %d, want %d", gotVals[1].Int64, tOK.UnixNano())
	}

	// 2. Typed column targeting int64 rejects out-of-range INT96 timestamps.
	openTyped := func(t *testing.T, name string) *Collection {
		t.Helper()
		dbDir := t.TempDir()
		enableColumnRetainedPlacementCommandWAL(t, dbDir)
		d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		mgr := NewCollectionManager(d)
		t.Cleanup(func() {
			_ = mgr.Close()
			_ = d.Close()
		})
		return ingestFilesCreateCollection(t, mgr, name, CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
				Columns: []ColumnStoreColumn{
					{Name: "ts96", Path: "ts96", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		})
	}
	colTypedStop := openTyped(t, "i96_typed_stop")
	if _, err := colTypedStop.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
		Format:  IngestFilesFormatParquet,
		OnError: IngestFilesOnErrorStop,
	}); err == nil {
		t.Fatal("expected INT96 range error for typed int64 column under OnError=stop")
	}
	colTypedIgn := openTyped(t, "i96_typed_ign")
	resTyped, err := colTypedIgn.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
		Format:  IngestFilesFormatParquet,
		OnError: IngestFilesOnErrorIgnore,
	})
	if err != nil {
		t.Fatalf("typed int64 OnError=ignore: %v", err)
	}
	if resTyped.RowsInserted != 1 || resTyped.RowsSkipped != 2 {
		t.Fatalf("typed int64 ignore got inserted=%d skipped=%d, want 1/2", resTyped.RowsInserted, resTyped.RowsSkipped)
	}

	// 3. String/document representation continues to format out-of-range INT96 years as RFC3339Nano.
	mgrDoc := ingestFilesOpenTestManager(t)
	colDoc := ingestFilesCreateCollection(t, mgrDoc, "i96_doc", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	resDoc, err := colDoc.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{Format: IngestFilesFormatParquet})
	if err != nil {
		t.Fatalf("DocumentJSON INT96: %v", err)
	}
	if resDoc.RowsInserted != 3 {
		t.Fatalf("DocumentJSON INT96 RowsInserted=%d, want 3", resDoc.RowsInserted)
	}
	for id, want := range map[string]time.Time{"low": tLow, "ok": tOK, "high": tHigh} {
		raw, err := colDoc.Get([]byte(id))
		if err != nil {
			t.Fatalf("Get(%q): %v", id, err)
		}
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatalf("unmarshal %s: %v", string(raw), err)
		}
		if m["ts96"] != want.Format(time.RFC3339Nano) {
			t.Fatalf("doc[%q].ts96 = %v, want %s", id, m["ts96"], want.Format(time.RFC3339Nano))
		}
	}
}

type truncatedTestRows struct {
	base      parquet.Rows
	remaining int
}

func (r *truncatedTestRows) ReadRows(rows []parquet.Row) (int, error) {
	if r.remaining <= 0 {
		return 0, io.EOF
	}
	if len(rows) > r.remaining {
		rows = rows[:r.remaining]
	}
	n, err := r.base.ReadRows(rows)
	r.remaining -= n
	if err != nil {
		return n, err
	}
	if r.remaining <= 0 {
		return n, io.EOF
	}
	return n, nil
}

func (r *truncatedTestRows) Schema() *parquet.Schema        { return r.base.Schema() }
func (r *truncatedTestRows) SeekToRow(rowIndex int64) error { return r.base.SeekToRow(rowIndex) }
func (r *truncatedTestRows) Close() error                   { return r.base.Close() }

type truncatedTestRowGroup struct {
	parquet.RowGroup
	limit int
}

func (g *truncatedTestRowGroup) Rows() parquet.Rows {
	return &truncatedTestRows{base: g.RowGroup.Rows(), remaining: g.limit}
}

func (g *truncatedTestRowGroup) ColumnChunks() []parquet.ColumnChunk {
	baseChunks := g.RowGroup.ColumnChunks()
	out := make([]parquet.ColumnChunk, len(baseChunks))
	for i, ch := range baseChunks {
		out[i] = &pqopt2TruncatedColumnChunk{ColumnChunk: ch, limit: int64(g.limit)}
	}
	return out
}

func TestIngestFiles_ParquetTruncatedRowGroup(t *testing.T) {
	dataDir := t.TempDir()
	pqPath := filepath.Join(dataDir, "ten_rows.parquet")

	type simpleRow struct {
		ID  string `parquet:"_id"`
		Val int64  `parquet:"val"`
	}
	f, err := os.Create(pqPath)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[simpleRow](f)
	batch := make([]simpleRow, 10)
	for i := range batch {
		batch[i] = simpleRow{ID: fmt.Sprintf("r-%d", i), Val: int64(i)}
	}
	if _, err := w.Write(batch); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	mgr := ingestFilesOpenTestManager(t)
	colStop := ingestFilesCreateCollection(t, mgr, "trunc_stop", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	fsStop, err := openIngestParquetFile(pqPath, colStop.Meta(), nil, nil, IngestFilesOptions{
		Format:  IngestFilesFormatParquet,
		OnError: IngestFilesOnErrorStop,
	}, nil)
	if err != nil {
		t.Fatalf("openIngestParquetFile: %v", err)
	}
	defer fsStop.closeFile()
	fsStop.rowGroups[0] = &truncatedTestRowGroup{RowGroup: fsStop.rowGroups[0], limit: 3}

	var stopSkipped atomic.Int64
	stopCommitCh := make(chan ingestCommitBatch, 4)
	wStop := &ingestWorkerState{
		col:         colStop,
		opts:        IngestFilesOptions{Format: IngestFilesFormatParquet, OnError: IngestFilesOnErrorStop, BatchSize: 16, TargetBatchBytes: defaultIngestFilesTargetBatchBytes},
		commitCh:    stopCommitCh,
		rowsSkipped: &stopSkipped,
	}
	err = wStop.processParquetRowGroup(context.Background(), fsStop, 0)
	if err == nil || !strings.Contains(err.Error(), "truncated") {
		t.Fatalf("expected truncated row group error under OnError=stop, got %v", err)
	}

	colIgn := ingestFilesCreateCollection(t, mgr, "trunc_ign", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	fsIgn, err := openIngestParquetFile(pqPath, colIgn.Meta(), nil, nil, IngestFilesOptions{
		Format:  IngestFilesFormatParquet,
		OnError: IngestFilesOnErrorIgnore,
	}, nil)
	if err != nil {
		t.Fatalf("openIngestParquetFile(ignore): %v", err)
	}
	defer fsIgn.closeFile()
	fsIgn.rowGroups[0] = &truncatedTestRowGroup{RowGroup: fsIgn.rowGroups[0], limit: 3}

	var ignSkipped atomic.Int64
	ignCommitCh := make(chan ingestCommitBatch, 4)
	wIgn := &ingestWorkerState{
		col:         colIgn,
		opts:        IngestFilesOptions{Format: IngestFilesFormatParquet, OnError: IngestFilesOnErrorIgnore, BatchSize: 16, TargetBatchBytes: defaultIngestFilesTargetBatchBytes},
		commitCh:    ignCommitCh,
		rowsSkipped: &ignSkipped,
	}
	if err := wIgn.processParquetRowGroup(context.Background(), fsIgn, 0); err != nil {
		t.Fatalf("processParquetRowGroup(ignore): %v", err)
	}
	if err := wIgn.flush(context.Background()); err != nil {
		t.Fatalf("flush(ignore): %v", err)
	}
	close(ignCommitCh)
	var emitted int
	for b := range ignCommitCh {
		emitted += len(b.docs)
	}
	if emitted != 3 || ignSkipped.Load() != 7 {
		t.Fatalf("truncated ignore got emitted=%d skipped=%d, want 3/7", emitted, ignSkipped.Load())
	}
}

func TestIngestFiles_ParquetEmptyFileMissingRequiredColumnOnErrorIgnore(t *testing.T) {
	dataDir := t.TempDir()
	pqPath := filepath.Join(dataDir, "empty_missing_req.parquet")

	type onlyOther struct {
		Other string `parquet:"other"`
	}
	f, err := os.Create(pqPath)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[onlyOther](f)
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	mgr := ingestFilesOpenTestManager(t)
	emptyRowOpts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{
		RowSchema: &RowSchema{
			Columns: []RowColumnDef{
				{Name: "_id", Type: RowColString, PrimaryKey: true},
				{Name: "req", Type: RowColString},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	col := ingestFilesCreateCollection(t, mgr, "empty_req_ign", emptyRowOpts)
	res, err := col.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
		Format:  IngestFilesFormatParquet,
		OnError: IngestFilesOnErrorIgnore,
	})
	if err != nil {
		t.Fatalf("IngestFiles(empty missing req, ignore): %v", err)
	}
	if res.RowsInserted != 0 || res.RowsSkipped != 0 {
		t.Fatalf("empty file missing required column got inserted=%d skipped=%d, want 0/0", res.RowsInserted, res.RowsSkipped)
	}
}

func TestIngestFiles_ParquetRowArenaRotationAndBoundedMemory(t *testing.T) {
	// 1. Direct arena checks: rotation detaches backing storage, adapts slab cap
	// to actual batch element count, and discardLast clears retained references.
	arena := newParquetRowArena(2, 1000)
	r1 := arena.alloc(2)
	r1[0] = RowString("k1")
	p1 := make([]byte, 64*1024)
	wp1 := weak.Make(&p1[0])
	r1[1] = RowBytes(p1)
	p1 = nil

	r2 := arena.alloc(2)
	r2[0] = RowString("k2")
	r2[1] = RowBytes(make([]byte, 1024))

	// Simulate a failing row that is discarded before appendRow.
	rBad := arena.alloc(2)
	rBad[0] = RowString("bad")
	pBad := make([]byte, 64*1024)
	wpBad := weak.Make(&pBad[0])
	rBad[1] = RowBytes(pBad)
	pBad = nil
	arena.discardLast(2)
	if rBad[0].String != "" || rBad[1].Bytes != nil {
		t.Fatalf("discardLast did not clear references in dropped row slice: %+v", rBad)
	}
	rBad = nil
	if len(arena.buf) != 4 || arena.batchElems != 4 {
		t.Fatalf("after discardLast len=%d batchElems=%d, want 4/4", len(arena.buf), arena.batchElems)
	}
	runtime.GC()
	runtime.GC()
	if wpBad.Value() != nil {
		t.Fatal("discardLast failed to release reference to skipped row payload")
	}

	b1Ptr := reflect.ValueOf(r1).Pointer()
	r1 = nil
	r2 = nil
	arena.rotateAfterFlush()
	if arena.buf != nil {
		t.Fatal("rotateAfterFlush must detach arena backing slice")
	}
	if arena.nextInitialCap != 4 {
		t.Fatalf("nextInitialCap = %d, want 4 (adapted to previous batch)", arena.nextInitialCap)
	}

	r3 := arena.alloc(2)
	if cap(arena.buf) != 4 {
		t.Fatalf("second batch slab cap = %d, want 4", cap(arena.buf))
	}
	if reflect.ValueOf(r3).Pointer() == b1Ptr {
		t.Fatal("second batch reused first batch backing array")
	}
	runtime.GC()
	runtime.GC()
	runtime.KeepAlive(&arena)
	runtime.KeepAlive(r3)
	if wp1.Value() != nil {
		t.Fatal("rotateAfterFlush failed to release flushed batch payload from arena")
	}

	// 2. End-to-end processParquetRowGroup with large BYTEA payloads and small
	// TargetBatchBytes: verify every flushed batch owns a disjoint []RowValue
	// backing array and no payload is corrupted or aliased across batches.
	dataDir := t.TempDir()
	pqPath := filepath.Join(dataDir, "large_blobs.parquet")

	type blobRow struct {
		ID      string `parquet:"_id"`
		Payload []byte `parquet:"payload"`
	}
	const (
		numRows   = 12
		blobBytes = 256 * 1024
	)
	expectedPayloads := make(map[string][]byte, numRows)
	f, err := os.Create(pqPath)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[blobRow](f)
	batch := make([]blobRow, numRows)
	for i := 0; i < numRows; i++ {
		id := fmt.Sprintf("blob-%02d", i)
		payload := bytes.Repeat([]byte{byte(0x20 + i), byte(0x80 + i)}, blobBytes/2)
		expectedPayloads[id] = payload
		batch[i] = blobRow{ID: id, Payload: payload}
	}
	if _, err := w.Write(batch); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	rowSchema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "_id", Type: RowColString, PrimaryKey: true},
			{Name: "payload", Type: RowColBytes},
		},
	}
	colOpts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: rowSchema})
	if err != nil {
		t.Fatal(err)
	}
	mgr := ingestFilesOpenTestManager(t)
	col := ingestFilesCreateCollection(t, mgr, "blob_arena_direct", colOpts)
	rowMapping, err := buildIngestRowSchemaMapping(col.Meta().Options.RowSchema, nil)
	if err != nil {
		t.Fatal(err)
	}

	opts := IngestFilesOptions{
		Format:           IngestFilesFormatParquet,
		OnError:          IngestFilesOnErrorStop,
		BatchSize:        1000,
		TargetBatchBytes: 512 * 1024, // 2 rows * 256 KiB -> flushes every 2 rows
	}
	fs, err := openIngestParquetFile(pqPath, col.Meta(), col.Meta().Options.RowSchema, rowMapping, opts, nil)
	if err != nil {
		t.Fatalf("openIngestParquetFile: %v", err)
	}
	defer fs.closeFile()

	var skipped atomic.Int64
	commitCh := make(chan ingestCommitBatch, numRows)
	ws := &ingestWorkerState{
		col:         col,
		schema:      col.Meta().Options.RowSchema,
		rowMapping:  rowMapping,
		opts:        opts,
		commitCh:    commitCh,
		rowsSkipped: &skipped,
	}
	if err := ws.processParquetRowGroup(context.Background(), fs, 0); err != nil {
		t.Fatalf("processParquetRowGroup: %v", err)
	}
	if err := ws.flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
	close(commitCh)

	var batches []ingestCommitBatch
	for b := range commitCh {
		batches = append(batches, b)
	}
	if len(batches) != 6 {
		t.Fatalf("flushed %d batches, want 6 (TargetBatchBytes=512KiB with 12x256KiB rows)", len(batches))
	}

	// Ensure no row slice in batch i shares backing storage with any row slice in batch j != i.
	seenPtrs := make(map[uintptr]int, numRows)
	var totalRows int
	for bi, b := range batches {
		if len(b.rows) != 2 {
			t.Fatalf("batch %d has %d rows, want 2", bi, len(b.rows))
		}
		for ri, row := range b.rows {
			totalRows++
			for ci := range row {
				ptr := reflect.ValueOf(row[ci:]).Pointer()
				if prevBatch, dup := seenPtrs[ptr]; dup && prevBatch != bi {
					t.Fatalf("batch %d row %d col %d shares RowValue backing pointer with batch %d", bi, ri, ci, prevBatch)
				}
				seenPtrs[ptr] = bi
			}
			id := row[0].String
			want := expectedPayloads[id]
			if want == nil || !bytes.Equal(row[1].Bytes, want) {
				t.Fatalf("batch %d row %d (%q) payload corrupted or mismatched", bi, ri, id)
			}
		}
	}
	if totalRows != numRows {
		t.Fatalf("total emitted rows = %d, want %d", totalRows, numRows)
	}

	// 3. Full IngestFiles round-trip check under TargetBatchBytes bound (using
	// page-sized payloads for raw backenddb.Open without external value log).
	pqSmallPath := filepath.Join(dataDir, "small_blobs.parquet")
	const smallBlobBytes = 1024
	expectedSmall := make(map[string][]byte, numRows)
	sf, err := os.Create(pqSmallPath)
	if err != nil {
		t.Fatal(err)
	}
	sw := parquet.NewGenericWriter[blobRow](sf)
	smallBatch := make([]blobRow, numRows)
	for i := 0; i < numRows; i++ {
		id := fmt.Sprintf("sblob-%02d", i)
		payload := bytes.Repeat([]byte{byte(0x40 + i), byte(0x90 + i)}, smallBlobBytes/2)
		expectedSmall[id] = payload
		smallBatch[i] = blobRow{ID: id, Payload: payload}
	}
	if _, err := sw.Write(smallBatch); err != nil {
		t.Fatal(err)
	}
	if err := sw.Close(); err != nil {
		t.Fatal(err)
	}
	_ = sf.Close()

	colFull := ingestFilesCreateCollection(t, mgr, "blob_arena_full", colOpts)
	res, err := colFull.IngestFiles(context.Background(), []string{pqSmallPath}, IngestFilesOptions{
		Format:           IngestFilesFormatParquet,
		Workers:          2,
		BatchSize:        1000,
		TargetBatchBytes: 2 * smallBlobBytes,
	})
	if err != nil {
		t.Fatalf("IngestFiles(blobs): %v", err)
	}
	if res.RowsInserted != numRows {
		t.Fatalf("RowsInserted=%d, want %d", res.RowsInserted, numRows)
	}
	for id, want := range expectedSmall {
		got, found, err := colFull.GetRow([]byte(id), nil)
		if err != nil || !found {
			t.Fatalf("GetRow(%q): found=%v err=%v", id, found, err)
		}
		if !bytes.Equal(got[1].Bytes, want) {
			t.Fatalf("GetRow(%q) payload mismatch", id)
		}
	}
}

type badDecimalTestType struct {
	parquet.Type
	lt *format.LogicalType
}

func (b badDecimalTestType) LogicalType() *format.LogicalType { return b.lt }

type shortLeafTestRows struct {
	base     parquet.Rows
	rowCount int
	dropCol  int
}

func (r *shortLeafTestRows) ReadRows(rows []parquet.Row) (int, error) {
	n, err := r.base.ReadRows(rows)
	for i := 0; i < n; i++ {
		r.rowCount++
		if r.rowCount == 2 {
			filtered := make(parquet.Row, 0, len(rows[i]))
			for _, v := range rows[i] {
				if v.Column() == r.dropCol {
					continue
				}
				filtered = append(filtered, v)
			}
			rows[i] = filtered
		}
	}
	return n, err
}

func (r *shortLeafTestRows) Schema() *parquet.Schema        { return r.base.Schema() }
func (r *shortLeafTestRows) SeekToRow(rowIndex int64) error { return r.base.SeekToRow(rowIndex) }
func (r *shortLeafTestRows) Close() error                   { return r.base.Close() }

type pqopt2TruncatedPages struct {
	base    parquet.Pages
	limit   int64
	emitted int64
}

func (p *pqopt2TruncatedPages) ReadPage() (parquet.Page, error) {
	if p.emitted >= p.limit {
		return nil, io.EOF
	}
	page, err := p.base.ReadPage()
	if err != nil {
		return nil, err
	}
	rem := p.limit - p.emitted
	if page.NumValues() > rem {
		sliced := page.Slice(0, rem)
		p.emitted += rem
		return sliced, nil
	}
	p.emitted += page.NumValues()
	return page, nil
}

func (p *pqopt2TruncatedPages) SeekToRow(rowIndex int64) error { return p.base.SeekToRow(rowIndex) }
func (p *pqopt2TruncatedPages) Close() error                   { return p.base.Close() }

type pqopt2TruncatedColumnChunk struct {
	parquet.ColumnChunk
	limit int64
}

func (c *pqopt2TruncatedColumnChunk) Pages() parquet.Pages {
	return &pqopt2TruncatedPages{base: c.ColumnChunk.Pages(), limit: c.limit}
}

func (c *pqopt2TruncatedColumnChunk) NumValues() int64 {
	if n := c.ColumnChunk.NumValues(); n < c.limit {
		return n
	}
	return c.limit
}

type shortLeafTestRowGroup struct {
	parquet.RowGroup
	dropCol int
}

func (g *shortLeafTestRowGroup) Rows() parquet.Rows {
	return &shortLeafTestRows{base: g.RowGroup.Rows(), dropCol: g.dropCol}
}

func (g *shortLeafTestRowGroup) ColumnChunks() []parquet.ColumnChunk {
	baseChunks := g.RowGroup.ColumnChunks()
	out := make([]parquet.ColumnChunk, len(baseChunks))
	copy(out, baseChunks)
	if g.dropCol >= 0 && g.dropCol < len(out) {
		out[g.dropCol] = &pqopt2TruncatedColumnChunk{ColumnChunk: out[g.dropCol], limit: 1}
	}
	return out
}

func TestIngestFiles_ParquetEdgeCasesHardening(t *testing.T) {
	t.Run("DottedRowSchemaProjection", func(t *testing.T) {
		dataDir := t.TempDir()
		pqPath := filepath.Join(dataDir, "row_dotted.parquet")
		type nestedMeta struct {
			TS     int64  `parquet:"ts"`
			Secret string `parquet:"secret"`
		}
		type rowRec struct {
			ID   string     `parquet:"_id"`
			Meta nestedMeta `parquet:"meta"`
		}
		f, err := os.Create(pqPath)
		if err != nil {
			t.Fatal(err)
		}
		w := parquet.NewGenericWriter[rowRec](f)
		if _, err := w.Write([]rowRec{{ID: "r1", Meta: nestedMeta{TS: 123, Secret: "hidden"}}}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		_ = f.Close()

		colOpts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{
			RowSchema: &RowSchema{
				Columns: []RowColumnDef{
					{Name: "_id", Type: RowColString, PrimaryKey: true},
					{Name: "meta", Type: RowColJSON},
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		mgr := ingestFilesOpenTestManager(t)
		col := ingestFilesCreateCollection(t, mgr, "dotted_row_proj", colOpts)
		res, err := col.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
			Format:         IngestFilesFormatParquet,
			ParquetColumns: []string{"_id", "meta.ts"},
		})
		if err != nil {
			t.Fatalf("IngestFiles(dotted RowSchema projection): %v", err)
		}
		if res.RowsInserted != 1 {
			t.Fatalf("RowsInserted=%d, want 1", res.RowsInserted)
		}
		vals, found, err := col.GetRow([]byte("r1"), nil)
		if err != nil || !found {
			t.Fatalf("GetRow(r1): found=%v err=%v", found, err)
		}
		var m map[string]any
		if err := json.Unmarshal(vals[1].Bytes, &m); err != nil {
			t.Fatalf("unmarshal meta JSON %s: %v", string(vals[1].Bytes), err)
		}
		if m["ts"] != float64(123) {
			t.Fatalf("meta.ts = %v, want 123 (meta=%s)", m["ts"], string(vals[1].Bytes))
		}
		if _, hasSecret := m["secret"]; hasSecret {
			t.Fatalf("unprojected meta.secret leaked into row JSON: %s", string(vals[1].Bytes))
		}
	})

	t.Run("ExactTopLevelDottedColumnName", func(t *testing.T) {
		dataDir := t.TempDir()
		pqPath := filepath.Join(dataDir, "top_dot.parquet")
		schema := parquet.NewSchema("top_dot", parquet.Group{
			"_id":          parquet.String(),
			"service.name": parquet.String(),
			"other":        parquet.String(),
		})
		f, err := os.Create(pqPath)
		if err != nil {
			t.Fatal(err)
		}
		w := parquet.NewWriter(f, schema)
		// Alphabetical order: "_id" (0), "other" (1), "service.name" (2).
		row := parquet.Row{
			parquet.ValueOf("d1").Level(0, 0, 0),
			parquet.ValueOf("skip").Level(0, 0, 1),
			parquet.ValueOf("auth-api").Level(0, 0, 2),
		}
		if _, err := w.WriteRows([]parquet.Row{row}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		_ = f.Close()

		mgr := ingestFilesOpenTestManager(t)
		col := ingestFilesCreateCollection(t, mgr, "top_dot_col", CollectionOptions{DocumentFormat: DocumentFormatJSON})
		res, err := col.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
			Format:         IngestFilesFormatParquet,
			ParquetColumns: []string{"_id", "service.name"},
		})
		if err != nil {
			t.Fatalf("IngestFiles(top-level dotted name): %v", err)
		}
		if res.RowsInserted != 1 {
			t.Fatalf("RowsInserted=%d, want 1", res.RowsInserted)
		}
		raw, err := col.Get([]byte("d1"))
		if err != nil {
			t.Fatal(err)
		}
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		if doc["service.name"] != "auth-api" {
			t.Fatalf("doc[service.name] = %v, want auth-api (doc=%s)", doc["service.name"], string(raw))
		}
		if _, hasOther := doc["other"]; hasOther {
			t.Fatalf("unprojected field 'other' present: %s", string(raw))
		}
	})

	t.Run("DefaultProjectionMissingRequiredDeclaredColumn", func(t *testing.T) {
		dataDir := t.TempDir()
		pqPath := filepath.Join(dataDir, "missing_decl.parquet")
		type partialRow struct {
			ID    string `parquet:"_id"`
			Extra string `parquet:"extra"`
		}
		f, err := os.Create(pqPath)
		if err != nil {
			t.Fatal(err)
		}
		w := parquet.NewGenericWriter[partialRow](f)
		if _, err := w.Write([]partialRow{{ID: "p1", Extra: "x"}, {ID: "p2", Extra: "y"}}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		_ = f.Close()

		openCol := func(t *testing.T, name string) *Collection {
			t.Helper()
			dbDir := t.TempDir()
			enableColumnRetainedPlacementCommandWAL(t, dbDir)
			d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
			if err != nil {
				t.Fatal(err)
			}
			mgr := NewCollectionManager(d)
			t.Cleanup(func() {
				_ = mgr.Close()
				_ = d.Close()
			})
			return ingestFilesCreateCollection(t, mgr, name, CollectionOptions{
				DocumentFormat: DocumentFormatJSON,
				ColumnStore: &ColumnStoreConfig{
					Enabled:                 true,
					RetainedPayload:         ColumnRetainedPayloadNonColumn,
					RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
					Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
					Columns: []ColumnStoreColumn{
						{Name: "count", Path: "count", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					},
				},
			})
		}

		colStop := openCol(t, "def_miss_stop")
		if _, err := colStop.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
			Format:  IngestFilesFormatParquet,
			OnError: IngestFilesOnErrorStop,
		}); err == nil {
			t.Fatal("expected error for missing required declared column under default projection + OnError=stop")
		}

		colIgn := openCol(t, "def_miss_ign")
		res, err := colIgn.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
			Format:  IngestFilesFormatParquet,
			OnError: IngestFilesOnErrorIgnore,
		})
		if err != nil {
			t.Fatalf("IngestFiles(default projection missing declared, ignore): %v", err)
		}
		if res.RowsInserted != 0 || res.RowsSkipped != 2 || res.FilesProcessed != 0 || res.BytesRead != 0 {
			t.Fatalf("got %+v, want inserted=0 skipped=2 files=0 bytes=0", res)
		}
	})

	t.Run("ListOfStructLeafProjection", func(t *testing.T) {
		dataDir := t.TempDir()
		pqPath := filepath.Join(dataDir, "list_struct.parquet")
		type evItem struct {
			TS   int64  `parquet:"ts"`
			Body string `parquet:"body"`
		}
		type listRec struct {
			ID     string   `parquet:"_id"`
			Events []evItem `parquet:"events,list"`
		}
		f, err := os.Create(pqPath)
		if err != nil {
			t.Fatal(err)
		}
		w := parquet.NewGenericWriter[listRec](f)
		if _, err := w.Write([]listRec{{
			ID:     "l1",
			Events: []evItem{{TS: 10, Body: "secret-a"}, {TS: 20, Body: "secret-b"}},
		}}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		_ = f.Close()

		mgr := ingestFilesOpenTestManager(t)
		col := ingestFilesCreateCollection(t, mgr, "list_proj", CollectionOptions{DocumentFormat: DocumentFormatJSON})
		res, err := col.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
			Format:         IngestFilesFormatParquet,
			ParquetColumns: []string{"_id", "events.list.element.ts"},
		})
		if err != nil {
			t.Fatalf("IngestFiles(list struct leaf projection): %v", err)
		}
		if res.RowsInserted != 1 {
			t.Fatalf("RowsInserted=%d, want 1", res.RowsInserted)
		}
		raw, err := col.Get([]byte("l1"))
		if err != nil {
			t.Fatal(err)
		}
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		evs, ok := doc["events"].([]any)
		if !ok || len(evs) != 2 {
			t.Fatalf("events = %#v, want 2 items (doc=%s)", doc["events"], string(raw))
		}
		for i, item := range evs {
			m := item.(map[string]any)
			if _, hasBody := m["body"]; hasBody {
				t.Fatalf("events[%d] leaked unprojected 'body': %s", i, string(raw))
			}
			wantTS := float64((i + 1) * 10)
			if m["ts"] != wantTS {
				t.Fatalf("events[%d].ts = %v, want %v", i, m["ts"], wantTS)
			}
		}
	})

	t.Run("ShortLeafMissingMarkerAndPartialReadFlag", func(t *testing.T) {
		dataDir := t.TempDir()
		pqPath := filepath.Join(dataDir, "short_leaf.parquet")
		type optRow struct {
			ID   string  `parquet:"_id"`
			Note *string `parquet:"note,optional"`
		}
		f, err := os.Create(pqPath)
		if err != nil {
			t.Fatal(err)
		}
		w := parquet.NewGenericWriter[optRow](f)
		n1 := "first"
		if _, err := w.Write([]optRow{{ID: "s1", Note: &n1}, {ID: "s2", Note: nil}}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		_ = f.Close()

		mgr := ingestFilesOpenTestManager(t)
		col := ingestFilesCreateCollection(t, mgr, "short_leaf_col", CollectionOptions{DocumentFormat: DocumentFormatJSON})

		// Under OnError=stop, missing leaf marker on row 2 must error.
		fsStop, err := openIngestParquetFile(pqPath, col.Meta(), nil, nil, IngestFilesOptions{Format: IngestFilesFormatParquet, OnError: IngestFilesOnErrorStop}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer fsStop.closeFile()
		fsStop.rowGroups[0] = &shortLeafTestRowGroup{RowGroup: fsStop.rowGroups[0], dropCol: 1}
		var stopSkipped atomic.Int64
		wsStop := &ingestWorkerState{
			col:         col,
			opts:        IngestFilesOptions{Format: IngestFilesFormatParquet, OnError: IngestFilesOnErrorStop, BatchSize: 16, TargetBatchBytes: defaultIngestFilesTargetBatchBytes},
			commitCh:    make(chan ingestCommitBatch, 4),
			rowsSkipped: &stopSkipped,
		}
		if err := wsStop.processParquetRowGroup(context.Background(), fsStop, 0); err == nil || !strings.Contains(err.Error(), "missing value") {
			t.Fatalf("expected missing leaf value error under OnError=stop, got %v", err)
		}

		// Under OnError=ignore, row 2 is skipped and fs.partialRead is set (preventing FilesProcessed/BytesRead increment).
		fsIgn, err := openIngestParquetFile(pqPath, col.Meta(), nil, nil, IngestFilesOptions{Format: IngestFilesFormatParquet, OnError: IngestFilesOnErrorIgnore}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer fsIgn.closeFile()
		fsIgn.rowGroups[0] = &shortLeafTestRowGroup{RowGroup: fsIgn.rowGroups[0], dropCol: 1}
		var ignSkipped atomic.Int64
		ignCh := make(chan ingestCommitBatch, 4)
		wsIgn := &ingestWorkerState{
			col:         col,
			opts:        IngestFilesOptions{Format: IngestFilesFormatParquet, OnError: IngestFilesOnErrorIgnore, BatchSize: 16, TargetBatchBytes: defaultIngestFilesTargetBatchBytes},
			commitCh:    ignCh,
			rowsSkipped: &ignSkipped,
		}
		if err := wsIgn.processParquetRowGroup(context.Background(), fsIgn, 0); err != nil {
			t.Fatalf("processParquetRowGroup(short leaf, ignore): %v", err)
		}
		if err := wsIgn.flush(context.Background()); err != nil {
			t.Fatal(err)
		}
		close(ignCh)
		var emitted int
		for b := range ignCh {
			emitted += len(b.docs)
		}
		if emitted != 1 || ignSkipped.Load() != 1 || !fsIgn.partialRead.Load() {
			t.Fatalf("short leaf ignore got emitted=%d skipped=%d partialRead=%v, want 1/1/true", emitted, ignSkipped.Load(), fsIgn.partialRead.Load())
		}
	})

	t.Run("InvalidDecimalAnnotationRejected", func(t *testing.T) {
		badCases := []struct {
			name      string
			precision int32
			scale     int32
		}{
			{"precision_zero", 0, 0},
			{"negative_scale", 10, -1},
			{"scale_gt_precision", 10, 11},
			{"huge_scale_dos", 10, 1 << 30},
			{"precision_exceeds_max", maxParquetDecimalPrecision + 1, maxParquetDecimalPrecision + 1},
		}
		for _, tc := range badCases {
			n := &parquetNode{fullPath: "amount", physKind: parquet.FixedLenByteArray}
			typ := badDecimalTestType{
				Type: parquet.FixedLenByteArrayType(16),
				lt:   &format.LogicalType{Value: &format.DecimalType{Precision: tc.precision, Scale: tc.scale}},
			}
			if err := classifyParquetLeafType(typ, n); err == nil {
				t.Fatalf("%s: expected error for DECIMAL(precision=%d, scale=%d)", tc.name, tc.precision, tc.scale)
			}
		}
		// Valid DECIMAL(10, 2) and DECIMAL(76, 38) remain accepted.
		for _, tc := range []struct{ p, s int32 }{{10, 2}, {76, 38}} {
			n := &parquetNode{fullPath: "amount", physKind: parquet.FixedLenByteArray}
			typ := badDecimalTestType{
				Type: parquet.FixedLenByteArrayType(32),
				lt:   &format.LogicalType{Value: &format.DecimalType{Precision: tc.p, Scale: tc.s}},
			}
			if err := classifyParquetLeafType(typ, n); err != nil {
				t.Fatalf("DECIMAL(%d,%d) unexpectedly rejected: %v", tc.p, tc.s, err)
			}
		}
	})
}

type parquetOTelBenchRow struct {
	Timestamp          int64             `parquet:"timestamp,timestamp(nanosecond)"`
	TraceID            string            `parquet:"trace_id"`
	SpanID             string            `parquet:"span_id"`
	ServiceName        string            `parquet:"service_name"`
	SeverityText       string            `parquet:"severity_text"`
	SeverityNumber     int32             `parquet:"severity_number"`
	Body               string            `parquet:"body"`
	DurationMS         float64           `parquet:"duration_ms"`
	StatusCode         int32             `parquet:"status_code"`
	LogAttributes      map[string]string `parquet:"log_attributes"`
	ResourceAttributes map[string]string `parquet:"resource_attributes"`
}

func walExcludedDirBytes(dir string) int64 {
	walDir := filepath.Clean(backenddb.WALDirPath(dir))
	var total int64
	_ = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		clean := filepath.Clean(path)
		if d.IsDir() {
			if clean == walDir {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(strings.ToLower(d.Name()), ".wal") {
			return nil
		}
		if fi, statErr := d.Info(); statErr == nil {
			total += fi.Size()
		}
		return nil
	})
	return total
}

func BenchmarkIngestFiles_Parquet(b *testing.B) {
	const totalRows = 100_000
	const numRowGroups = 8
	const rowsPerGroup = totalRows / numRowGroups

	dataDir := b.TempDir()
	pqPath := filepath.Join(dataDir, "otel_100k.parquet")

	f, err := os.Create(pqPath)
	if err != nil {
		b.Fatal(err)
	}
	w := parquet.NewGenericWriter[parquetOTelBenchRow](f)
	services := []string{"api-gateway", "auth-service", "billing", "search-engine", "checkout", "inventory", "metrics", "edge-proxy"}
	severities := []string{"INFO", "INFO", "INFO", "WARN", "ERROR"}
	baseNS := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC).UnixNano()

	batch := make([]parquetOTelBenchRow, rowsPerGroup)
	for g := 0; g < numRowGroups; g++ {
		for i := 0; i < rowsPerGroup; i++ {
			idx := g*rowsPerGroup + i
			svc := services[idx%len(services)]
			sev := severities[idx%len(severities)]
			batch[i] = parquetOTelBenchRow{
				Timestamp:      baseNS + int64(idx)*1_000_000,
				TraceID:        fmt.Sprintf("%032x", idx+1),
				SpanID:         fmt.Sprintf("%016x", (idx%65536)+1),
				ServiceName:    svc,
				SeverityText:   sev,
				SeverityNumber: int32(9 + (idx % 4)),
				Body:           fmt.Sprintf("handled HTTP request path=/v1/items/%d status=200", idx%1000),
				DurationMS:     float64(idx%500) * 0.35,
				StatusCode:     int32(200 + (idx%5)*100),
				LogAttributes: map[string]string{
					"http.method": "GET",
					"http.route":  "/v1/items/:id",
					"user.tier":   "pro",
				},
				ResourceAttributes: map[string]string{
					"cloud.region": "us-east-1",
					"k8s.pod.name": fmt.Sprintf("%s-pod-%d", svc, idx%16),
				},
			}
		}
		if _, err := w.Write(batch); err != nil {
			b.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			b.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	_ = f.Close()

	fi, err := os.Stat(pqPath)
	if err != nil {
		b.Fatal(err)
	}
	fileSize := fi.Size()

	colOpts := CollectionOptions{
		DocumentFormat: DocumentFormatJSON,
		ColumnStore: &ColumnStoreConfig{
			Enabled:                 true,
			RetainedPayload:         ColumnRetainedPayloadNonColumn,
			RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
			Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
			Columns: []ColumnStoreColumn{
				{Name: "timestamp", Path: "timestamp", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				{Name: "service_name", Path: "service_name", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
				{Name: "severity_text", Path: "severity_text", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
				{Name: "status_code", Path: "status_code", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
			},
		},
	}

	b.ReportAllocs()
	b.SetBytes(fileSize)

	var lastDiskBytes int64
	var totalDur time.Duration
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		dbDir := b.TempDir()
		if err := backenddb.SaveFormatConfig(dbDir, backenddb.FormatConfig{
			RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
		}); err != nil {
			b.Fatal(err)
		}
		d, err := backenddb.Open(backenddb.Options{
			Dir:        dbDir,
			Durability: backenddb.DurabilityDurable,
		})
		if err != nil {
			b.Fatal(err)
		}
		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "otel_logs", Options: colOpts}); err != nil {
			b.Fatal(err)
		}
		col, err := mgr.OpenCollection("otel_logs")
		if err != nil {
			b.Fatal(err)
		}
		if !col.canPrebuildIngestColumnBatch(col.Meta()) {
			b.Fatalf("expected canPrebuildIngestColumnBatch=true for BenchmarkIngestFiles_Parquet")
		}

		b.StartTimer()
		t0 := time.Now()
		res, err := col.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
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
	b.ReportMetric(float64(fileSize), "parquet_bytes")
}

// --- PQOPT-2 (#7232) Direct Parquet -> ENGINE = column Tests & Benchmarks ---

type pqopt2AllDeclaredRow struct {
	ID      string   `parquet:"_id"`
	TS      int64    `parquet:"ts"`
	I32     int32    `parquet:"i32"`
	U64     uint64   `parquet:"u64"`
	Score   *float64 `parquet:"score,optional"`
	Ratio   float32  `parquet:"ratio"`
	Active  bool     `parquet:"active"`
	Service string   `parquet:"service"`
	Note    *string  `parquet:"note,optional"`
	Payload []byte   `parquet:"payload"`
}

type pqopt2FlatParityRow struct {
	ID        string                 `parquet:"_id"`
	I64       int64                  `parquet:"i64"`
	OptI64    *int64                 `parquet:"opt_i64,optional"`
	I32       int32                  `parquet:"i32"`
	U32       uint32                 `parquet:"u32"`
	U64       uint64                 `parquet:"u64"`
	F32       float32                `parquet:"f32"`
	F64       *float64               `parquet:"f64,optional"`
	Flag      bool                   `parquet:"flag"`
	Service   string                 `parquet:"service"`
	OptStr    *string                `parquet:"opt_str,optional"`
	Raw       []byte                 `parquet:"raw"`
	TSMillis  int64                  `parquet:"ts_ms,timestamp(millisecond)"`
	TSMicros  int64                  `parquet:"ts_us,timestamp(microsecond)"`
	TSNanos   int64                  `parquet:"ts_ns,timestamp(nanosecond)"`
	EventDate int32                  `parquet:"event_date,date"`
	ReqUUID   [16]byte               `parquet:"req_uuid,uuid"`
	Amount    int64                  `parquet:"amount,decimal(2:10)"`
	Meta      *parquetTestNestedMeta `parquet:"meta,optional"`
}

type pqopt2InflatedNumRowsGroup struct {
	parquet.RowGroup
	numRows int64
}

func (g *pqopt2InflatedNumRowsGroup) NumRows() int64 { return g.numRows }

func pqopt2Int64Ptr(v int64) *int64 { return &v }

func pqopt2AllDeclaredColumnOpts() CollectionOptions {
	return CollectionOptions{
		DocumentFormat: DocumentFormatJSON,
		ColumnStore: &ColumnStoreConfig{
			Enabled:                 true,
			RetainedPayload:         ColumnRetainedPayloadNonColumn,
			RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
			Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
			Columns: []ColumnStoreColumn{
				{Name: "_id", Path: "_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
				{Name: "ts", Path: "ts", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				{Name: "i32", Path: "i32", ValueType: ColumnStoreValueInt32, Owner: TypedStorageOwnerColumnPart},
				{Name: "u64", Path: "u64", ValueType: ColumnStoreValueUint64, Owner: TypedStorageOwnerColumnPart},
				{Name: "score", Path: "score", ValueType: ColumnStoreValueDouble, Owner: TypedStorageOwnerColumnPart, Nullable: true},
				{Name: "ratio", Path: "ratio", ValueType: ColumnStoreValueFloat32, Owner: TypedStorageOwnerColumnPart},
				{Name: "active", Path: "active", ValueType: ColumnStoreValueBool, Owner: TypedStorageOwnerColumnPart},
				{Name: "service", Path: "service", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
				{Name: "note", Path: "note", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Nullable: true},
				{Name: "payload", Path: "payload", ValueType: ColumnStoreValueBytes, Owner: TypedStorageOwnerColumnPart},
				{Name: "missing_opt", Path: "missing_opt", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Nullable: true},
			},
		},
	}
}

func pqopt2WriteAllDeclaredFile(t *testing.T, path string, groups [][]pqopt2AllDeclaredRow) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create %s: %v", path, err)
	}
	defer func() { _ = f.Close() }()
	w := parquet.NewGenericWriter[pqopt2AllDeclaredRow](f, parquet.PageBufferSize(256))
	for gi, rows := range groups {
		if _, err := w.Write(rows); err != nil {
			t.Fatalf("write rg %d: %v", gi, err)
		}
		if err := w.Flush(); err != nil {
			t.Fatalf("flush rg %d: %v", gi, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close writer: %v", err)
	}
}

func pqopt2SampleAllDeclaredRows() [][]pqopt2AllDeclaredRow {
	return [][]pqopt2AllDeclaredRow{
		{
			{ID: "a-0", TS: 1700000001000, I32: -42, U64: math.MaxUint64, Score: f64Ptr(99.25), Ratio: 1.5, Active: true, Service: "gateway", Note: strPtr("hello \"world\"\nline2"), Payload: []byte{0x01, 0x02, 0xfe}},
			{ID: "a-1", TS: 1700000002000, I32: 0, U64: 0, Score: nil, Ratio: -0.5, Active: false, Service: "billing", Note: nil, Payload: []byte{}},
			{ID: "a-2", TS: 1700000003000, I32: 123456, U64: 9876543210, Score: f64Ptr(math.NaN()), Ratio: 0.25, Active: true, Service: "gateway", Note: strPtr(""), Payload: []byte{0xff}},
		},
		{
			{ID: "a-3", TS: 1700000004000, I32: math.MinInt32, U64: 42, Score: f64Ptr(0.0), Ratio: 3.25, Active: false, Service: "auth", Note: strPtr("unicode-\u2603"), Payload: []byte{0xde, 0xad, 0xbe, 0xef}},
			{ID: "a-4", TS: 1700000005000, I32: math.MaxInt32, U64: math.MaxInt64 + 7, Score: f64Ptr(math.Inf(1)), Ratio: -2.0, Active: true, Service: "billing", Note: strPtr("ok"), Payload: []byte{0x10}},
		},
	}
}

func TestIngestFiles_ParquetDirectColumnPrebuildPQOPT2(t *testing.T) {
	t.Run("AllDeclared_CommandWALOn_AndReopen", func(t *testing.T) {
		dataDir := t.TempDir()
		pqPath := filepath.Join(dataDir, "all_decl.parquet")
		groups := pqopt2SampleAllDeclaredRows()
		pqopt2WriteAllDeclaredFile(t, pqPath, groups)

		dbDir := t.TempDir()
		enableColumnRetainedPlacementCommandWAL(t, dbDir)
		openMgr := func() (*backenddb.DB, *CollectionManager) {
			d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			return d, NewCollectionManager(d)
		}

		d1, mgr1 := openMgr()
		col1 := ingestFilesCreateCollection(t, mgr1, "all_decl_col", pqopt2AllDeclaredColumnOpts())

		// Verify plan activates flat columnar + direct declared + all-projected-declared.
		fsCheck, err := openIngestParquetFile(pqPath, col1.Meta(), nil, nil, IngestFilesOptions{Format: IngestFilesFormatParquet}, nil)
		if err != nil {
			t.Fatalf("openIngestParquetFile: %v", err)
		}
		if !fsCheck.plan.isFlatNonRepeated || !fsCheck.plan.canDirectDecodeDeclared || !fsCheck.plan.allProjectedDeclared {
			t.Fatalf("expected flat+direct+allDeclared plan, got flat=%v direct=%v allDecl=%v",
				fsCheck.plan.isFlatNonRepeated, fsCheck.plan.canDirectDecodeDeclared, fsCheck.plan.allProjectedDeclared)
		}
		fsCheck.closeFile()

		res, err := col1.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
			Format:    IngestFilesFormatParquet,
			Workers:   2,
			BatchSize: 2,
		})
		if err != nil {
			t.Fatalf("IngestFiles: %v", err)
		}
		if res.FilesProcessed != 1 || res.RowsInserted != 5 || res.RowsSkipped != 0 {
			t.Fatalf("unexpected result: %+v", res)
		}
		if err := mgr1.Close(); err != nil {
			t.Fatalf("mgr1.Close: %v", err)
		}
		if err := d1.Close(); err != nil {
			t.Fatalf("d1.Close: %v", err)
		}

		// Reopen and verify Get + Scan reconstruction.
		d2, mgr2 := openMgr()
		defer func() {
			_ = mgr2.Close()
			_ = d2.Close()
		}()
		col2, err := mgr2.OpenCollection("all_decl_col")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}

		checkDoc := func(id string, raw []byte) {
			t.Helper()
			var m map[string]any
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.UseNumber()
			if err := dec.Decode(&m); err != nil {
				t.Fatalf("decode %s JSON %s: %v", id, string(raw), err)
			}
			if _, hasMissing := m["missing_opt"]; hasMissing {
				t.Fatalf("doc %s unexpectedly contains omitted nullable column missing_opt: %s", id, string(raw))
			}
			switch id {
			case "a-0":
				if m["service"] != "gateway" || m["note"] != "hello \"world\"\nline2" {
					t.Fatalf("a-0 string mismatch: %s", string(raw))
				}
				if m["u64"].(json.Number).String() != fmt.Sprintf("%d", uint64(math.MaxUint64)) {
					t.Fatalf("a-0 u64 = %v, want %d", m["u64"], uint64(math.MaxUint64))
				}
				if m["active"] != true {
					t.Fatalf("a-0 active = %v", m["active"])
				}
			case "a-1":
				if v, ok := m["score"]; !ok || v != nil {
					t.Fatalf("a-1 score should be explicit null, got ok=%v v=%v (%s)", ok, v, string(raw))
				}
				if v, ok := m["note"]; !ok || v != nil {
					t.Fatalf("a-1 note should be explicit null, got ok=%v v=%v (%s)", ok, v, string(raw))
				}
			case "a-2":
				if v, ok := m["score"]; !ok || v != nil {
					t.Fatalf("a-2 NaN score should be null in nullable double col, got ok=%v v=%v", ok, v)
				}
			case "a-3":
				if m["note"] != "unicode-\u2603" {
					t.Fatalf("a-3 note = %q", m["note"])
				}
				if m["i32"].(json.Number).String() != fmt.Sprintf("%d", int64(math.MinInt32)) {
					t.Fatalf("a-3 i32 = %v", m["i32"])
				}
			case "a-4":
				if m["u64"].(json.Number).String() != fmt.Sprintf("%d", uint64(math.MaxInt64)+7) {
					t.Fatalf("a-4 u64 = %v", m["u64"])
				}
				if v, ok := m["score"]; !ok || v != nil {
					t.Fatalf("a-4 +Inf score should be null in nullable double col, got ok=%v v=%v", ok, v)
				}
			default:
				t.Fatalf("unexpected doc id %q", id)
			}
		}

		for _, id := range []string{"a-0", "a-1", "a-2", "a-3", "a-4"} {
			raw, err := col2.Get([]byte(id))
			if err != nil {
				t.Fatalf("Get(%s): %v", id, err)
			}
			checkDoc(id, raw)
		}

		recs, _, err := col2.ScanDocuments(100)
		if err != nil {
			t.Fatalf("ScanDocuments: %v", err)
		}
		if len(recs) != 5 {
			t.Fatalf("ScanDocuments len=%d, want 5", len(recs))
		}
		for _, rec := range recs {
			checkDoc(string(rec.ID), rec.Document)
		}
	})

	t.Run("AllDeclared_CommandWALOff_OmittedDocsAndFallback", func(t *testing.T) {
		dataDir := t.TempDir()
		pqPath := filepath.Join(dataDir, "wal_off_decl.parquet")
		pqopt2WriteAllDeclaredFile(t, pqPath, pqopt2SampleAllDeclaredRows())

		// Open DB without CommandWAL enabled.
		dbDir := t.TempDir()
		d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()
		col := ingestFilesCreateCollection(t, mgr, "wal_off_col", pqopt2AllDeclaredColumnOpts())
		if d.CommandWALEnabled() {
			t.Fatalf("expected CommandWALEnabled=false")
		}

		// Verify Case 1 worker skips JSON encoding completely and prebuilds empty semantic stream blocks.
		fs, err := openIngestParquetFile(pqPath, col.Meta(), nil, nil, IngestFilesOptions{Format: IngestFilesFormatParquet}, nil)
		if err != nil {
			t.Fatalf("openIngestParquetFile: %v", err)
		}
		defer fs.closeFile()

		commitCh := make(chan ingestCommitBatch, 8)
		var skipped atomic.Int64
		var ineligible atomic.Bool
		ws := &ingestWorkerState{
			col:                  col,
			docFormat:            DocumentFormatJSON,
			opts:                 IngestFilesOptions{Format: IngestFilesFormatParquet, OnError: IngestFilesOnErrorStop, BatchSize: 64, TargetBatchBytes: defaultIngestFilesTargetBatchBytes},
			canPrebuildColumn:    true,
			prebuildInnerWorkers: 1,
			preparedIneligible:   &ineligible,
			commitCh:             commitCh,
			rowsSkipped:          &skipped,
		}
		defer ws.cleanup()
		trusted, direct, allDecl, omitJSON := ws.parquetColumnPrebuildFlags(fs.plan)
		if !trusted || !direct || !allDecl || !omitJSON {
			t.Fatalf("expected Case 1 flags all true, got trusted=%v direct=%v allDecl=%v omitJSON=%v", trusted, direct, allDecl, omitJSON)
		}
		for rgIdx := range fs.rowGroups {
			if err := ws.processParquetRowGroup(context.Background(), fs, rgIdx); err != nil {
				t.Fatalf("processParquetRowGroup(%d): %v", rgIdx, err)
			}
		}
		if len(ws.docs) != 0 {
			t.Fatalf("Case 1 must omit JSON encoding, got len(ws.docs)=%d", len(ws.docs))
		}
		if err := ws.flush(context.Background()); err != nil {
			t.Fatalf("ws.flush: %v", err)
		}
		close(commitCh)
		var batches []*ingestPrebuiltColumnBatch
		for b := range commitCh {
			if b.kind != ingestBatchPrebuiltColumn || b.prebuilt == nil {
				t.Fatalf("expected prebuilt column batch, got kind=%v", b.kind)
			}
			batches = append(batches, b.prebuilt)
		}
		if len(batches) != 1 {
			t.Fatalf("got %d prebuilt batches, want 1", len(batches))
		}
		pb := batches[0]
		defer pb.release()
		if !pb.omittedDocuments {
			t.Fatalf("expected pb.omittedDocuments=true")
		}
		if pb.walPayload != nil {
			t.Fatalf("expected nil walPayload when CommandWAL is off")
		}
		if pb.retained.semanticStreamBlocks == nil || pb.retained.semanticStreamBlocks.Len() != 1 {
			t.Fatalf("expected 1 empty semantic stream block, got %v", pb.retained.semanticStreamBlocks)
		}
		if pb.preparedTypedImage == nil {
			t.Fatalf("expected preparedTypedImage to be built from pre-decoded declaredRows")
		}
		// Verify canonical JSON reconstruction from omittedDocuments.
		recIDs, recDocs, err := reconstructIngestPrebuiltDocuments(*pb.meta.Options.ColumnStore, pb.entries, pb.retained.declaredRows)
		if err != nil {
			t.Fatalf("reconstructIngestPrebuiltDocuments: %v", err)
		}
		if len(recIDs) != 5 || len(recDocs) != 5 {
			t.Fatalf("reconstructed %d/%d rows, want 5", len(recIDs), len(recDocs))
		}
		for i, doc := range recDocs {
			if !json.Valid(doc) {
				t.Fatalf("reconstructed doc[%d] invalid JSON: %s", i, string(doc))
			}
		}

		// End-to-end IngestFiles with CommandWAL OFF must cleanly return ErrCommandWALRejected (no panic).
		if _, err := col.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
			Format:  IngestFilesFormatParquet,
			Workers: 1,
		}); err == nil {
			t.Fatalf("expected ErrCommandWALRejected for column-store write with CommandWAL OFF")
		}
	})

	t.Run("ErrIngestPrebuiltSchemaChanged_OmittedDocsFallback", func(t *testing.T) {
		dataDir := t.TempDir()
		pqPath := filepath.Join(dataDir, "schema_change.parquet")
		pqopt2WriteAllDeclaredFile(t, pqPath, pqopt2SampleAllDeclaredRows())

		dbDir := t.TempDir()
		enableColumnRetainedPlacementCommandWAL(t, dbDir)
		d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()
		col := ingestFilesCreateCollection(t, mgr, "schema_chg_col", pqopt2AllDeclaredColumnOpts())

		// Build a prebuilt batch with omittedDocuments=true manually, then mutate schema
		// so commitIngestPrebuiltColumnBatch hits errIngestPrebuiltSchemaChanged and reconstructs JSON!
		fs, err := openIngestParquetFile(pqPath, col.Meta(), nil, nil, IngestFilesOptions{Format: IngestFilesFormatParquet}, nil)
		if err != nil {
			t.Fatalf("openIngestParquetFile: %v", err)
		}
		defer fs.closeFile()
		var ids [][]byte
		var declaredRows []columnDeclaredRow
		slab := acquireColumnDeclaredValueSlab(5 * len(fs.plan.declaredCfg.Columns))
		var interner = acquireColumnDeclaredStringInterner(nil)
		defer interner.release()
		var idScratch, convScratch, idArena []byte
		rowIdx := 0
		for rgIdx := range fs.rowGroups {
			rg := fs.rowGroups[rgIdx]
			allChunks := rg.ColumnChunks()
			cursors := make([]parquetFlatColumnCursor, len(fs.plan.projectedLeafIndices))
			for s, origIdx := range fs.plan.projectedLeafIndices {
				cursors[s] = parquetFlatColumnCursor{node: fs.plan.leafNodes[s], pages: allChunks[origIdx].Pages()}
			}
			for r := int64(1); r <= rg.NumRows(); r++ {
				for s := range cursors {
					if _, err := cursors[s].ensurePage(); err != nil {
						t.Fatal(err)
					}
				}
				numCols := len(fs.plan.declaredCfg.Columns)
				vals := slab[rowIdx*numCols : (rowIdx+1)*numCols : (rowIdx+1)*numCols]
				ws := &ingestWorkerState{}
				id, _, err := ws.decodeParquetFlatAllDeclaredOnly(fs.plan, cursors, r, vals, interner, &idScratch, &convScratch, &idArena)
				if err != nil {
					t.Fatal(err)
				}
				ids = append(ids, id)
				declaredRows = append(declaredRows, columnDeclaredRow{ID: id, Values: vals})
				rowIdx++
			}
			for s := range cursors {
				cursors[s].close()
			}
		}

		prebuilt, err := col.prepareIngestColumnBatchWithOptions(ids, nil, 1, ingestColumnPrebuildOptions{
			trustedValidJSON:     true,
			allProjectedDeclared: true,
			omittedDocuments:     true,
			declaredSchemaHash:   fs.plan.declaredSchemaHash,
			declaredRows:         declaredRows,
			declaredValueSlabs:   [][]columnDeclaredValue{slab},
		})
		if err != nil {
			releaseColumnDeclaredValueSlabs([][]columnDeclaredValue{slab})
			t.Fatalf("prepareIngestColumnBatchWithOptions: %v", err)
		}
		// Force omittedDocuments=true and stale schema hash to exercise errIngestPrebuiltSchemaChanged fallback.
		prebuilt.omittedDocuments = true
		prebuilt.documents = make([][]byte, len(prebuilt.ids))
		prebuilt.walPayload = nil
		prebuilt.meta.Options.ColumnStore.SchemaHash ^= 0x12345678

		nInserted, receipt, err := col.commitIngestPrebuiltColumnBatch(context.Background(), prebuilt, nil)
		if err != nil {
			t.Fatalf("commitIngestPrebuiltColumnBatch(schema changed fallback): %v", err)
		}
		if err := receipt.Wait(context.Background()); err != nil {
			t.Fatalf("receipt.Wait: %v", err)
		}
		if nInserted != 5 {
			t.Fatalf("nInserted=%d, want 5", nInserted)
		}
		raw, err := col.Get([]byte("a-0"))
		if err != nil {
			t.Fatalf("Get(a-0) after schema-changed fallback: %v", err)
		}
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("unmarshal a-0: %v", err)
		}
		if doc["service"] != "gateway" || doc["note"] != "hello \"world\"\nline2" {
			t.Fatalf("unexpected reconstructed doc after fallback: %s", string(raw))
		}
	})

	t.Run("MixedOTel_CommandWALOn_AndOnErrorIgnore", func(t *testing.T) {
		dataDir := t.TempDir()
		pqPath := filepath.Join(dataDir, "mixed_otel.parquet")

		type mixedRow struct {
			ID                 string            `parquet:"_id"`
			Timestamp          int64             `parquet:"timestamp,timestamp(nanosecond)"`
			ServiceName        string            `parquet:"service_name"`
			SeverityText       *string           `parquet:"severity_text,optional"`
			StatusCode         int32             `parquet:"status_code"`
			Body               string            `parquet:"body"`
			LogAttributes      map[string]string `parquet:"log_attributes"`
			ResourceAttributes map[string]string `parquet:"resource_attributes"`
		}

		f, err := os.Create(pqPath)
		if err != nil {
			t.Fatal(err)
		}
		w := parquet.NewGenericWriter[mixedRow](f)
		baseNS := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC).UnixNano()
		rows := []mixedRow{
			{ID: "m-0", Timestamp: baseNS, ServiceName: "api", SeverityText: strPtr("INFO"), StatusCode: 200, Body: "ok-0", LogAttributes: map[string]string{"http.method": "GET"}, ResourceAttributes: map[string]string{"env": "prod"}},
			// Row 1 has NULL severity_text (violates NOT NULL declared column -> skipped under OnError=ignore).
			{ID: "m-bad", Timestamp: baseNS + 1, ServiceName: "api", SeverityText: nil, StatusCode: 500, Body: "bad-1", LogAttributes: map[string]string{"http.method": "POST"}, ResourceAttributes: map[string]string{"env": "prod"}},
			{ID: "m-2", Timestamp: baseNS + 2, ServiceName: "billing", SeverityText: strPtr("WARN"), StatusCode: 429, Body: "rate-limit", LogAttributes: map[string]string{"retry": "true"}, ResourceAttributes: map[string]string{"env": "staging"}},
		}
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		_ = f.Close()

		colOpts := CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
				Columns: []ColumnStoreColumn{
					{Name: "timestamp", Path: "timestamp", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "service_name", Path: "service_name", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "severity_text", Path: "severity_text", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "status_code", Path: "status_code", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		}

		// OnError=stop must reject m-bad.
		dbStopDir := t.TempDir()
		enableColumnRetainedPlacementCommandWAL(t, dbStopDir)
		dStop, err := backenddb.Open(backenddb.Options{Dir: dbStopDir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatal(err)
		}
		mgrStop := NewCollectionManager(dStop)
		colStop := ingestFilesCreateCollection(t, mgrStop, "mixed_stop", colOpts)
		if _, err := colStop.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
			Format:  IngestFilesFormatParquet,
			OnError: IngestFilesOnErrorStop,
		}); err == nil {
			t.Fatalf("expected NOT NULL error under OnError=stop")
		}
		_ = mgrStop.Close()
		_ = dStop.Close()

		// OnError=ignore must skip m-bad, insert m-0 & m-2, and survive reopen.
		dbDir := t.TempDir()
		enableColumnRetainedPlacementCommandWAL(t, dbDir)
		d1, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatal(err)
		}
		mgr1 := NewCollectionManager(d1)
		col1 := ingestFilesCreateCollection(t, mgr1, "mixed_ign", colOpts)
		res, err := col1.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
			Format:    IngestFilesFormatParquet,
			OnError:   IngestFilesOnErrorIgnore,
			BatchSize: 1,
		})
		if err != nil {
			t.Fatalf("IngestFiles(mixed, ignore): %v", err)
		}
		if res.RowsInserted != 2 || res.RowsSkipped != 1 {
			t.Fatalf("got inserted=%d skipped=%d, want 2/1", res.RowsInserted, res.RowsSkipped)
		}
		if err := mgr1.Close(); err != nil {
			t.Fatal(err)
		}
		if err := d1.Close(); err != nil {
			t.Fatal(err)
		}

		d2, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = d2.Close() }()
		mgr2 := NewCollectionManager(d2)
		defer func() { _ = mgr2.Close() }()
		col2, err := mgr2.OpenCollection("mixed_ign")
		if err != nil {
			t.Fatal(err)
		}
		raw2, err := col2.Get([]byte("m-2"))
		if err != nil {
			t.Fatalf("Get(m-2): %v", err)
		}
		var doc2 map[string]any
		dec := json.NewDecoder(bytes.NewReader(raw2))
		dec.UseNumber()
		if err := dec.Decode(&doc2); err != nil {
			t.Fatalf("decode m-2: %v", err)
		}
		if doc2["service_name"] != "billing" || doc2["severity_text"] != "WARN" || doc2["body"] != "rate-limit" {
			t.Fatalf("m-2 mismatch: %s", string(raw2))
		}
		if doc2["status_code"].(json.Number).String() != "429" {
			t.Fatalf("m-2 status_code = %v", doc2["status_code"])
		}
		attrs := doc2["log_attributes"].(map[string]any)
		if attrs["retry"] != "true" {
			t.Fatalf("m-2 log_attributes = %v", attrs)
		}
	})

	t.Run("FlatColumnarPages_ParityVsReadRows", func(t *testing.T) {
		dataDir := t.TempDir()
		pqPath := filepath.Join(dataDir, "flat_parity.parquet")

		baseTime := time.Date(2026, 7, 1, 8, 9, 10, 123456789, time.UTC)
		dayEpoch := int32(time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC).Unix() / 86400)
		services := []string{"alpha", "beta", "gamma", "alpha"}

		// Write 64 rows with small page size (128B) so columns split across
		// different page boundaries, exercising dictionary + plain + optional pages.
		rows := make([]pqopt2FlatParityRow, 64)
		for i := range rows {
			var optI64 *int64
			var optF64 *float64
			var optStr *string
			var meta *parquetTestNestedMeta
			if i%3 != 0 {
				optI64 = pqopt2Int64Ptr(int64(i * -17))
			}
			switch i % 4 {
			case 0:
				optF64 = nil
			case 1:
				optF64 = f64Ptr(float64(i) * 1.25)
			case 2:
				optF64 = f64Ptr(math.NaN())
			case 3:
				optF64 = f64Ptr(math.Inf(-1))
			}
			if i%2 == 0 {
				s := fmt.Sprintf("note-%d-\"q\"", i)
				optStr = &s
			}
			if i%5 != 0 {
				region := ""
				if i%2 == 0 {
					region = "us-west-2"
				}
				meta = &parquetTestNestedMeta{Host: fmt.Sprintf("host-%d", i), Region: region}
			}
			rows[i] = pqopt2FlatParityRow{
				ID:        fmt.Sprintf("p-%03d", i),
				I64:       int64(i) * 1000,
				OptI64:    optI64,
				I32:       int32(i - 32),
				U32:       uint32(i * 100),
				U64:       uint64(math.MaxInt64) + uint64(i),
				F32:       float32(i) * 0.5,
				F64:       optF64,
				Flag:      i%2 == 0,
				Service:   services[i%len(services)],
				OptStr:    optStr,
				Raw:       []byte{byte(i), byte(i ^ 0xff), 0x80},
				TSMillis:  baseTime.Add(time.Duration(i) * time.Millisecond).UnixMilli(),
				TSMicros:  baseTime.Add(time.Duration(i) * time.Microsecond).UnixMicro(),
				TSNanos:   baseTime.Add(time.Duration(i) * time.Nanosecond).UnixNano(),
				EventDate: dayEpoch + int32(i),
				ReqUUID:   makeTestUUID(byte(i)),
				Amount:    int64((i - 10) * 100), // exact integer decimal with scale 2
				Meta:      meta,
			}
		}
		f, err := os.Create(pqPath)
		if err != nil {
			t.Fatal(err)
		}
		w := parquet.NewGenericWriter[pqopt2FlatParityRow](f, parquet.PageBufferSize(128))
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		_ = f.Close()

		colOpts := CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
				Columns: []ColumnStoreColumn{
					{Name: "i64", Path: "i64", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "opt_i64", Path: "opt_i64", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart, Nullable: true},
					{Name: "u64", Path: "u64", ValueType: ColumnStoreValueUint64, Owner: TypedStorageOwnerColumnPart},
					{Name: "f64", Path: "f64", ValueType: ColumnStoreValueDouble, Owner: TypedStorageOwnerColumnPart, Nullable: true},
					{Name: "service", Path: "service", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "meta_host", Path: "meta.host", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Nullable: true},
				},
			},
		}

		dbDir := t.TempDir()
		enableColumnRetainedPlacementCommandWAL(t, dbDir)
		d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()
		col := ingestFilesCreateCollection(t, mgr, "parity_col", colOpts)

		runReader := func(useFlat bool) ([][]byte, [][]byte, []columnDeclaredRow) {
			fs, err := openIngestParquetFile(pqPath, col.Meta(), nil, nil, IngestFilesOptions{Format: IngestFilesFormatParquet}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer fs.closeFile()
			if !fs.plan.isFlatNonRepeated {
				t.Fatalf("expected flat non-repeated plan")
			}
			var skipped atomic.Int64
			var ineligible atomic.Bool
			ws := &ingestWorkerState{
				col:                  col,
				docFormat:            DocumentFormatJSON,
				opts:                 IngestFilesOptions{Format: IngestFilesFormatParquet, OnError: IngestFilesOnErrorStop, BatchSize: 1024, TargetBatchBytes: defaultIngestFilesTargetBatchBytes},
				canPrebuildColumn:    true,
				prebuildInnerWorkers: 1,
				preparedIneligible:   &ineligible,
				commitCh:             make(chan ingestCommitBatch, 4),
				rowsSkipped:          &skipped,
			}
			defer ws.cleanup()
			if useFlat {
				if err := ws.processParquetRowGroupFlatColumnar(context.Background(), fs, 0); err != nil {
					t.Fatalf("processParquetRowGroupFlatColumnar: %v", err)
				}
			} else {
				if err := ws.processParquetRowGroupRows(context.Background(), fs, 0); err != nil {
					t.Fatalf("processParquetRowGroupRows: %v", err)
				}
			}
			// Clone before cleanup releases slabs.
			outIDs := make([][]byte, len(ws.ids))
			outDocs := make([][]byte, len(ws.docs))
			outDecl := make([]columnDeclaredRow, len(ws.batchDeclaredRows))
			for i := range ws.ids {
				outIDs[i] = bytes.Clone(ws.ids[i])
				outDocs[i] = bytes.Clone(ws.docs[i])
				vals := make([]columnDeclaredValue, len(ws.batchDeclaredRows[i].Values))
				copy(vals, ws.batchDeclaredRows[i].Values)
				outDecl[i] = columnDeclaredRow{ID: bytes.Clone(ws.batchDeclaredRows[i].ID), Values: vals}
			}
			return outIDs, outDocs, outDecl
		}

		flatIDs, flatDocs, flatDecl := runReader(true)
		rowIDs, rowDocs, rowDecl := runReader(false)

		if len(flatIDs) != len(rows) || len(rowIDs) != len(rows) {
			t.Fatalf("row counts flat=%d rows=%d want=%d", len(flatIDs), len(rowIDs), len(rows))
		}
		for i := range rows {
			if !bytes.Equal(flatIDs[i], rowIDs[i]) {
				t.Fatalf("row %d id mismatch: flat=%q rows=%q", i, flatIDs[i], rowIDs[i])
			}
			if !bytes.Equal(flatDocs[i], rowDocs[i]) {
				t.Fatalf("row %d JSON mismatch:\nflat: %s\nrows: %s", i, flatDocs[i], rowDocs[i])
			}
			if !reflect.DeepEqual(flatDecl[i], rowDecl[i]) {
				t.Fatalf("row %d declared row mismatch:\nflat: %+v\nrows: %+v", i, flatDecl[i], rowDecl[i])
			}
		}
	})

	t.Run("FlatColumnarPages_INT96BoundsAndTruncatedRowGroup", func(t *testing.T) {
		// 1. INT96 valid + out-of-range bounds parity on flat columnar pages.
		dataDir := t.TempDir()
		pqPath := filepath.Join(dataDir, "int96_flat.parquet")
		type int96Rec struct {
			ID string           `parquet:"_id"`
			TS deprecated.Int96 `parquet:"ts"`
		}
		f, err := os.Create(pqPath)
		if err != nil {
			t.Fatal(err)
		}
		w := parquet.NewGenericWriter[int96Rec](f)
		// Row 0: 1970-01-01T00:00:01Z (Julian day 2440588, 1e9 ns).
		// Row 1: Julian day 3000000 (far out of int64 unix nano range).
		if _, err := w.Write([]int96Rec{
			{ID: "ok-1", TS: deprecated.Int96{1_000_000_000, 0, 2440588}},
			{ID: "bad-1", TS: deprecated.Int96{0, 0, 3_000_000}},
		}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		_ = f.Close()

		dbDir := t.TempDir()
		enableColumnRetainedPlacementCommandWAL(t, dbDir)
		d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()
		col := ingestFilesCreateCollection(t, mgr, "int96_col", CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
				Columns: []ColumnStoreColumn{
					{Name: "_id", Path: "_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
					{Name: "ts", Path: "ts", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		})
		if _, err := col.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
			Format:  IngestFilesFormatParquet,
			OnError: IngestFilesOnErrorStop,
		}); err == nil || !strings.Contains(err.Error(), "overflows int64 unix nanoseconds") {
			t.Fatalf("expected INT96 overflow error under OnError=stop, got %v", err)
		}
		res, err := col.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
			Format:  IngestFilesFormatParquet,
			OnError: IngestFilesOnErrorIgnore,
		})
		if err != nil {
			t.Fatalf("IngestFiles(int96, ignore): %v", err)
		}
		if res.RowsInserted != 1 || res.RowsSkipped != 1 {
			t.Fatalf("got inserted=%d skipped=%d, want 1/1", res.RowsInserted, res.RowsSkipped)
		}
		raw, err := col.Get([]byte("ok-1"))
		if err != nil {
			t.Fatalf("Get(ok-1): %v", err)
		}
		var doc map[string]any
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		if err := dec.Decode(&doc); err != nil {
			t.Fatal(err)
		}
		if doc["ts"].(json.Number).String() != "1000000000" {
			t.Fatalf("ok-1 ts = %v, want 1000000000", doc["ts"])
		}

		// 2. Truncated row group (rg.NumRows() > actual rows yielded by column pages).
		truncPath := filepath.Join(dataDir, "trunc_rg.parquet")
		pqopt2WriteAllDeclaredFile(t, truncPath, pqopt2SampleAllDeclaredRows()[:1]) // 3 rows in rg 0
		colTrunc := ingestFilesCreateCollection(t, mgr, "trunc_col", pqopt2AllDeclaredColumnOpts())
		fsStop, err := openIngestParquetFile(truncPath, colTrunc.Meta(), nil, nil, IngestFilesOptions{Format: IngestFilesFormatParquet, OnError: IngestFilesOnErrorStop}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer fsStop.closeFile()
		fsStop.rowGroups[0] = &pqopt2InflatedNumRowsGroup{RowGroup: fsStop.rowGroups[0], numRows: 10}
		var stopSkip atomic.Int64
		var stopInel atomic.Bool
		wsStop := &ingestWorkerState{
			col:                  colTrunc,
			docFormat:            DocumentFormatJSON,
			opts:                 IngestFilesOptions{Format: IngestFilesFormatParquet, OnError: IngestFilesOnErrorStop, BatchSize: 64, TargetBatchBytes: defaultIngestFilesTargetBatchBytes},
			canPrebuildColumn:    true,
			prebuildInnerWorkers: 1,
			preparedIneligible:   &stopInel,
			commitCh:             make(chan ingestCommitBatch, 4),
			rowsSkipped:          &stopSkip,
		}
		defer wsStop.cleanup()
		if err := wsStop.processParquetRowGroup(context.Background(), fsStop, 0); err == nil || !strings.Contains(err.Error(), "truncated parquet") {
			t.Fatalf("expected truncated parquet error under OnError=stop, got %v", err)
		}

		fsIgn, err := openIngestParquetFile(truncPath, colTrunc.Meta(), nil, nil, IngestFilesOptions{Format: IngestFilesFormatParquet, OnError: IngestFilesOnErrorIgnore}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer fsIgn.closeFile()
		fsIgn.rowGroups[0] = &pqopt2InflatedNumRowsGroup{RowGroup: fsIgn.rowGroups[0], numRows: 10}
		var ignSkip atomic.Int64
		var ignInel atomic.Bool
		wsIgn := &ingestWorkerState{
			col:                  colTrunc,
			docFormat:            DocumentFormatJSON,
			opts:                 IngestFilesOptions{Format: IngestFilesFormatParquet, OnError: IngestFilesOnErrorIgnore, BatchSize: 64, TargetBatchBytes: defaultIngestFilesTargetBatchBytes},
			canPrebuildColumn:    true,
			prebuildInnerWorkers: 1,
			preparedIneligible:   &ignInel,
			commitCh:             make(chan ingestCommitBatch, 4),
			rowsSkipped:          &ignSkip,
		}
		defer wsIgn.cleanup()
		if err := wsIgn.processParquetRowGroup(context.Background(), fsIgn, 0); err != nil {
			t.Fatalf("processParquetRowGroup(truncated, ignore): %v", err)
		}
		if len(wsIgn.ids) != 3 || ignSkip.Load() != 7 || !fsIgn.partialRead.Load() {
			t.Fatalf("truncated ignore got ids=%d skipped=%d partialRead=%v, want 3/7/true", len(wsIgn.ids), ignSkip.Load(), fsIgn.partialRead.Load())
		}
	})

	t.Run("SourceIDPreservedBeforeDeclaredCoercion", func(t *testing.T) {
		dataDir := t.TempDir()

		// 1. Flat all-declared Parquet file (ColumnChunk.Pages() fast path) with
		// string _id values "001" and "1" declared as int64.
		type flatCoercedIDRow struct {
			ID    string `parquet:"_id"`
			Label string `parquet:"label"`
		}
		flatPath := filepath.Join(dataDir, "flat_coerced_id.parquet")
		f1, err := os.Create(flatPath)
		if err != nil {
			t.Fatal(err)
		}
		w1 := parquet.NewGenericWriter[flatCoercedIDRow](f1)
		if _, err := w1.Write([]flatCoercedIDRow{
			{ID: "001", Label: "padded"},
			{ID: "1", Label: "plain"},
		}); err != nil {
			t.Fatal(err)
		}
		if err := w1.Close(); err != nil {
			t.Fatal(err)
		}
		_ = f1.Close()

		// 2. Repeated/MAP Parquet file (rows.ReadRows path) with string _id
		// values "001" and "1" declared as int64.
		type mapCoercedIDRow struct {
			ID    string            `parquet:"_id"`
			Label string            `parquet:"label"`
			Attrs map[string]string `parquet:"attrs"`
		}
		mapPath := filepath.Join(dataDir, "map_coerced_id.parquet")
		f2, err := os.Create(mapPath)
		if err != nil {
			t.Fatal(err)
		}
		w2 := parquet.NewGenericWriter[mapCoercedIDRow](f2)
		if _, err := w2.Write([]mapCoercedIDRow{
			{ID: "001", Label: "padded", Attrs: map[string]string{"src": "padded"}},
			{ID: "1", Label: "plain", Attrs: map[string]string{"src": "plain"}},
		}); err != nil {
			t.Fatal(err)
		}
		if err := w2.Close(); err != nil {
			t.Fatal(err)
		}
		_ = f2.Close()

		colOpts := CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
				Columns: []ColumnStoreColumn{
					{Name: "_id", Path: "_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "label", Path: "label", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
				},
			},
		}

		verifyGet := func(t *testing.T, col *Collection, id, wantLabel string) {
			t.Helper()
			raw, err := col.Get([]byte(id))
			if err != nil {
				t.Fatalf("Get(%q): %v", id, err)
			}
			var doc map[string]any
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.UseNumber()
			if err := dec.Decode(&doc); err != nil {
				t.Fatalf("decode %q JSON %s: %v", id, string(raw), err)
			}
			if doc["label"] != wantLabel {
				t.Fatalf("Get(%q) label = %v, want %q (doc=%s)", id, doc["label"], wantLabel, string(raw))
			}
			if doc["_id"].(json.Number).String() != "1" {
				t.Fatalf("Get(%q) _id = %v, want 1 (doc=%s)", id, doc["_id"], string(raw))
			}
		}

		// Test flat ColumnChunk.Pages() path (CommandWAL ON + reopen).
		dbFlatDir := t.TempDir()
		enableColumnRetainedPlacementCommandWAL(t, dbFlatDir)
		dFlat, err := backenddb.Open(backenddb.Options{Dir: dbFlatDir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatal(err)
		}
		mgrFlat := NewCollectionManager(dFlat)
		colFlat := ingestFilesCreateCollection(t, mgrFlat, "flat_coerced", colOpts)
		resFlat, err := colFlat.IngestFiles(context.Background(), []string{flatPath}, IngestFilesOptions{
			Format:  IngestFilesFormatParquet,
			Workers: 1,
		})
		if err != nil {
			t.Fatalf("IngestFiles(flat coerced _id): %v", err)
		}
		if resFlat.RowsInserted != 2 || resFlat.RowsSkipped != 0 {
			t.Fatalf("flat coerced _id got inserted=%d skipped=%d, want 2/0", resFlat.RowsInserted, resFlat.RowsSkipped)
		}
		verifyGet(t, colFlat, "001", "padded")
		verifyGet(t, colFlat, "1", "plain")

		// Also verify Case 1 decodeParquetFlatAllDeclaredOnly preserves "001" and "1".
		fsFlat, err := openIngestParquetFile(flatPath, colFlat.Meta(), nil, nil, IngestFilesOptions{Format: IngestFilesFormatParquet}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer fsFlat.closeFile()
		if !fsFlat.plan.isFlatNonRepeated || !fsFlat.plan.allProjectedDeclared {
			t.Fatalf("expected flat+allDeclared plan, got flat=%v allDecl=%v", fsFlat.plan.isFlatNonRepeated, fsFlat.plan.allProjectedDeclared)
		}
		allChunks := fsFlat.rowGroups[0].ColumnChunks()
		cursors := make([]parquetFlatColumnCursor, len(fsFlat.plan.projectedLeafIndices))
		for s, origIdx := range fsFlat.plan.projectedLeafIndices {
			cursors[s] = parquetFlatColumnCursor{node: fsFlat.plan.leafNodes[s], pages: allChunks[origIdx].Pages()}
		}
		var idScratch, convScratch, idArena []byte
		wsDummy := &ingestWorkerState{}
		gotCase1IDs := make([]string, 0, 2)
		for r := int64(1); r <= 2; r++ {
			for s := range cursors {
				if _, err := cursors[s].ensurePage(); err != nil {
					t.Fatal(err)
				}
			}
			vals := make([]columnDeclaredValue, len(fsFlat.plan.declaredCfg.Columns))
			id, _, err := wsDummy.decodeParquetFlatAllDeclaredOnly(fsFlat.plan, cursors, r, vals, nil, &idScratch, &convScratch, &idArena)
			if err != nil {
				t.Fatalf("decodeParquetFlatAllDeclaredOnly row %d: %v", r, err)
			}
			gotCase1IDs = append(gotCase1IDs, string(id))
			if vals[0].Int64 != 1 {
				t.Fatalf("Case 1 row %d declared _id = %d, want 1", r, vals[0].Int64)
			}
		}
		for s := range cursors {
			cursors[s].close()
		}
		if gotCase1IDs[0] != "001" || gotCase1IDs[1] != "1" {
			t.Fatalf("Case 1 derived IDs = %v, want [001 1]", gotCase1IDs)
		}

		if err := mgrFlat.Close(); err != nil {
			t.Fatal(err)
		}
		if err := dFlat.Close(); err != nil {
			t.Fatal(err)
		}
		dFlat2, err := backenddb.Open(backenddb.Options{Dir: dbFlatDir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = dFlat2.Close() }()
		mgrFlat2 := NewCollectionManager(dFlat2)
		defer func() { _ = mgrFlat2.Close() }()
		colFlat2, err := mgrFlat2.OpenCollection("flat_coerced")
		if err != nil {
			t.Fatal(err)
		}
		verifyGet(t, colFlat2, "001", "padded")
		verifyGet(t, colFlat2, "1", "plain")

		// Test rows.ReadRows path (MAP column present, CommandWAL ON).
		dbMapDir := t.TempDir()
		enableColumnRetainedPlacementCommandWAL(t, dbMapDir)
		dMap, err := backenddb.Open(backenddb.Options{Dir: dbMapDir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = dMap.Close() }()
		mgrMap := NewCollectionManager(dMap)
		defer func() { _ = mgrMap.Close() }()
		colMap := ingestFilesCreateCollection(t, mgrMap, "map_coerced", colOpts)
		resMap, err := colMap.IngestFiles(context.Background(), []string{mapPath}, IngestFilesOptions{
			Format:  IngestFilesFormatParquet,
			Workers: 1,
		})
		if err != nil {
			t.Fatalf("IngestFiles(map coerced _id): %v", err)
		}
		if resMap.RowsInserted != 2 || resMap.RowsSkipped != 0 {
			t.Fatalf("map coerced _id got inserted=%d skipped=%d, want 2/0", resMap.RowsInserted, resMap.RowsSkipped)
		}
		verifyGet(t, colMap, "001", "padded")
		verifyGet(t, colMap, "1", "plain")
	})
}

type pqopt2FlatBenchRow struct {
	Timestamp      int64   `parquet:"timestamp,timestamp(nanosecond)"`
	ServiceName    string  `parquet:"service_name"`
	SeverityText   string  `parquet:"severity_text"`
	SeverityNumber int32   `parquet:"severity_number"`
	StatusCode     int32   `parquet:"status_code"`
	DurationMS     float64 `parquet:"duration_ms"`
}

func BenchmarkIngestFiles_Parquet_FlatAllDeclared(b *testing.B) {
	const totalRows = 100_000
	const numRowGroups = 8
	const rowsPerGroup = totalRows / numRowGroups

	dataDir := b.TempDir()
	pqPath := filepath.Join(dataDir, "flat_all_declared_100k.parquet")

	f, err := os.Create(pqPath)
	if err != nil {
		b.Fatal(err)
	}
	w := parquet.NewGenericWriter[pqopt2FlatBenchRow](f)
	services := []string{"api-gateway", "auth-service", "billing", "search-engine", "checkout", "inventory", "metrics", "edge-proxy"}
	severities := []string{"INFO", "INFO", "INFO", "WARN", "ERROR"}
	baseNS := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC).UnixNano()

	batch := make([]pqopt2FlatBenchRow, rowsPerGroup)
	for g := 0; g < numRowGroups; g++ {
		for i := 0; i < rowsPerGroup; i++ {
			idx := g*rowsPerGroup + i
			batch[i] = pqopt2FlatBenchRow{
				Timestamp:      baseNS + int64(idx)*1_000_000,
				ServiceName:    services[idx%len(services)],
				SeverityText:   severities[idx%len(severities)],
				SeverityNumber: int32(9 + (idx % 4)),
				StatusCode:     int32(200 + (idx%5)*100),
				DurationMS:     float64(idx%500) * 0.35,
			}
		}
		if _, err := w.Write(batch); err != nil {
			b.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			b.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	_ = f.Close()

	fi, err := os.Stat(pqPath)
	if err != nil {
		b.Fatal(err)
	}
	fileSize := fi.Size()

	colOpts := CollectionOptions{
		DocumentFormat: DocumentFormatJSON,
		ColumnStore: &ColumnStoreConfig{
			Enabled:                 true,
			RetainedPayload:         ColumnRetainedPayloadNonColumn,
			RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
			Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
			Columns: []ColumnStoreColumn{
				{Name: "timestamp", Path: "timestamp", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				{Name: "service_name", Path: "service_name", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
				{Name: "severity_text", Path: "severity_text", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
				{Name: "severity_number", Path: "severity_number", ValueType: ColumnStoreValueInt32, Owner: TypedStorageOwnerColumnPart},
				{Name: "status_code", Path: "status_code", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				{Name: "duration_ms", Path: "duration_ms", ValueType: ColumnStoreValueDouble, Owner: TypedStorageOwnerColumnPart},
			},
		},
	}

	b.ReportAllocs()
	b.SetBytes(fileSize)

	var lastDiskBytes int64
	var totalDur time.Duration
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		dbDir := b.TempDir()
		if err := backenddb.SaveFormatConfig(dbDir, backenddb.FormatConfig{
			RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
		}); err != nil {
			b.Fatal(err)
		}
		d, err := backenddb.Open(backenddb.Options{
			Dir:        dbDir,
			Durability: backenddb.DurabilityDurable,
		})
		if err != nil {
			b.Fatal(err)
		}
		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "flat_logs", Options: colOpts}); err != nil {
			b.Fatal(err)
		}
		col, err := mgr.OpenCollection("flat_logs")
		if err != nil {
			b.Fatal(err)
		}

		b.StartTimer()
		t0 := time.Now()
		res, err := col.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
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
	b.ReportMetric(float64(fileSize), "parquet_bytes")
}
