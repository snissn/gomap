package collections

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func mustCreateAndOpenRowCol(t testing.TB, mgr *CollectionManager, meta *CollectionMeta) *Collection {
	t.Helper()
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection(%s): %v", meta.Name, err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection(%s): %v", meta.Name, err)
	}
	return col
}

func openRowSchemaTestDBAt(t testing.TB, dir string, pointerThreshold int) (*backenddb.DB, *CollectionManager, func() error) {
	t.Helper()
	opts := treedb.Options{
		Dir:                              dir,
		Durability:                       treedb.DurabilityWALOffRelaxed,
		DisableBackgroundPrune:           true,
		BackgroundCheckpointInterval:     -1,
		BackgroundCheckpointIdleDuration: -1,
		ValueLog: treedb.ValueLogOptions{
			PointerThreshold: pointerThreshold,
		},
	}
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr := NewCollectionManager(d)
	closeFn := func() error {
		_ = mgr.Close()
		return cleanup()
	}
	return d, mgr, closeFn
}

func openRowSchemaTestDB(t testing.TB) (*backenddb.DB, *CollectionManager) {
	t.Helper()
	d, mgr, closeFn := openRowSchemaTestDBAt(t, t.TempDir(), 256)
	t.Cleanup(func() {
		_ = closeFn()
	})
	return d, mgr
}

func openRowSchemaBenchDB(b *testing.B) (*backenddb.DB, *CollectionManager) {
	b.Helper()
	opts := treedb.OptionsForBenchmark(treedb.ProfileFast, b.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.ValueLog.PointerThreshold = 256
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		b.Fatalf("OpenBackendWithCachedLeafLog(ProfileFast): %v", err)
	}
	mgr := NewCollectionManager(d)
	b.Cleanup(func() {
		_ = mgr.Close()
		_ = cleanup()
	})
	return d, mgr
}

func makeRandomBytes(t testing.TB, n int) []byte {
	t.Helper()
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	// Guarantee non-UTF8 and NUL bytes appear for binary-safety coverage.
	if n >= 4 {
		buf[0] = 0x00
		buf[1] = 0xff
		buf[2] = 0xfe
		buf[3] = 0x80
	}
	return buf
}

func copyDirForCrashSim(t testing.TB, src, dst string) {
	t.Helper()
	err := filepath.Walk(src, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return os.MkdirAll(dst, 0o755)
		}
		// Skip lock files if present (Windows mandatory locking rejects reads).
		base := filepath.Base(rel)
		if base == "LOCK" || base == "INIT.LOCK" || strings.HasSuffix(base, ".lock") {
			return nil
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, info.Mode().Perm())
		if err != nil {
			return err
		}
		if _, err := io.Copy(out, in); err != nil {
			_ = out.Close()
			return err
		}
		return out.Close()
	})
	if err != nil {
		t.Fatalf("copyDirForCrashSim: %v", err)
	}
}

func TestRowSchemaValidationAndConflicts(t *testing.T) {
	_, mgr := openRowSchemaTestDB(t)

	validSchema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "bucket", Type: RowColInt64},
			{Name: "payload", Type: RowColBytes, Nullable: true},
		},
	}

	invalidSchemas := []struct {
		name   string
		schema *RowSchema
	}{
		{name: "empty_columns", schema: &RowSchema{}},
		{name: "empty_col_name", schema: &RowSchema{Columns: []RowColumnDef{{Name: "", Type: RowColInt64}}}},
		{name: "duplicate_col_name", schema: &RowSchema{Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64},
			{Name: "id", Type: RowColString},
		}}},
		{name: "dot_in_col_name", schema: &RowSchema{Columns: []RowColumnDef{{Name: "a.b", Type: RowColInt64}}}},
		{name: "nul_in_col_name", schema: &RowSchema{Columns: []RowColumnDef{{Name: "a\x00b", Type: RowColInt64}}}},
		{name: "invalid_type", schema: &RowSchema{Columns: []RowColumnDef{{Name: "x", Type: RowColumnType("decimal128")}}}},
		{name: "multiple_primary_keys", schema: &RowSchema{Columns: []RowColumnDef{
			{Name: "a", Type: RowColInt64, PrimaryKey: true},
			{Name: "b", Type: RowColInt64, PrimaryKey: true},
		}}},
		{name: "nullable_primary_key", schema: &RowSchema{Columns: []RowColumnDef{
			{Name: "a", Type: RowColInt64, PrimaryKey: true, Nullable: true},
		}}},
	}
	for _, tc := range invalidSchemas {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			_, err := mgr.CreateCollection(&CollectionMeta{
				Name: "bad_" + tc.name,
				Options: CollectionOptions{
					Engine:    EngineRow,
					RowSchema: tc.schema,
				},
			})
			if err == nil {
				t.Fatalf("CreateCollection(%s) succeeded, want error", tc.name)
			}
		})
	}

	// EngineDocument, EngineColumn, EngineDefault, EngineVector must reject RowSchema fail-closed.
	rejectedEngines := []struct {
		name string
		opts CollectionOptions
	}{
		{
			name: "document",
			opts: CollectionOptions{Engine: EngineDocument, RowSchema: validSchema},
		},
		{
			name: "default",
			opts: CollectionOptions{Engine: EngineDefault, DocumentFormat: DocumentFormatTemplateV1, RowSchema: validSchema},
		},
		{
			name: "column",
			opts: CollectionOptions{
				Engine:        EngineColumn,
				PrimaryLayout: PrimaryLayoutColumnShredded,
				ColumnStore: &ColumnStoreConfig{
					Enabled:         true,
					Columns:         []ColumnStoreColumn{{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64}},
					RetainedPayload: ColumnRetainedPayloadNone,
				},
				RowSchema: validSchema,
			},
		},
		{
			name: "vector",
			opts: CollectionOptions{Engine: EngineVector, RowSchema: validSchema},
		},
		{
			name: "row_json_format",
			opts: CollectionOptions{Engine: EngineRow, DocumentFormat: DocumentFormatJSON, RowSchema: validSchema},
		},
	}
	for _, tc := range rejectedEngines {
		t.Run("reject_engine/"+tc.name, func(t *testing.T) {
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "rej_" + tc.name, Options: tc.opts}); err == nil {
				t.Fatalf("CreateCollection(%s) succeeded, want error", tc.name)
			}
		})
	}

	// CollectionOptionsForEngine with RowSchema.
	opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: validSchema})
	if err != nil {
		t.Fatalf("CollectionOptionsForEngine(EngineRow, RowSchema): %v", err)
	}
	if opts.RowSchema == nil || len(opts.RowSchema.Columns) != 3 {
		t.Fatalf("expected cloned RowSchema on opts, got %+v", opts.RowSchema)
	}
	if _, err := CollectionOptionsForEngine(EngineDocument, EnginePresetConfig{RowSchema: validSchema}); err == nil {
		t.Fatal("CollectionOptionsForEngine(EngineDocument, RowSchema) succeeded, want error")
	}

	// Create EngineRow collection with RowSchema, verify idempotency and mismatch rejection.
	meta := &CollectionMeta{
		Name:    "orders",
		Options: opts,
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection(orders): %v", err)
	}
	// Idempotent re-create with identical RowSchema succeeds.
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("idempotent CreateCollection(orders): %v", err)
	}
	// Mismatched RowSchema must fail closed.
	mismatch := &CollectionMeta{
		Name: "orders",
		Options: CollectionOptions{
			Engine: EngineRow,
			RowSchema: &RowSchema{
				Columns: []RowColumnDef{
					{Name: "id", Type: RowColInt64, PrimaryKey: true},
					{Name: "bucket", Type: RowColUint64}, // type mismatch
					{Name: "payload", Type: RowColBytes, Nullable: true},
				},
			},
		},
	}
	if _, err := mgr.CreateCollection(mismatch); err == nil {
		t.Fatal("CreateCollection with mismatched RowSchema succeeded, want error")
	}
}

func TestEngineRowRoundTripExactTypesAndNoBase64Bloat(t *testing.T) {
	dir := t.TempDir()
	_, mgr, closeDB1 := openRowSchemaTestDBAt(t, dir, 256)

	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "u64", Type: RowColUint64},
			{Name: "f64", Type: RowColFloat64},
			{Name: "flag", Type: RowColBool},
			{Name: "label", Type: RowColString},
			{Name: "payload", Type: RowColBytes},
			{Name: "meta", Type: RowColJSON, Nullable: true},
			{Name: "vec", Type: RowColFloat32Vector, Nullable: true},
			{Name: "opt_int", Type: RowColInt64, Nullable: true},
		},
	}
	opts, err := NewRowCollectionOptionsWithSchema(DocumentFormatTemplateV1, schema)
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	col := mustCreateAndOpenRowCol(t, mgr, &CollectionMeta{
		Name:    "typed_rows",
		Options: opts,
	})

	payload1 := makeRandomBytes(t, 4096)
	payload2 := makeRandomBytes(t, 4096)
	metaJSON := []byte(`{"nested":{"k":42},"arr":[1,"two",true]}`)
	vec1 := []float32{0.25, -1.5, 3.75, 0.0}

	rows := [][]RowValue{
		{
			{Int64: math.MinInt64},
			{Uint64: math.MaxUint64},
			{Float64: 3.141592653589793},
			{Bool: true},
			{String: "min-max-row"},
			{Bytes: payload1},
			{Bytes: metaJSON},
			{Float32Vector: vec1},
			{IsNull: true},
		},
		{
			{Int64: math.MaxInt64},
			{Uint64: (1 << 63) + 12345},
			{Float64: -0.000125},
			{Bool: false},
			{String: "second-row"},
			{Bytes: payload2},
			{IsNull: true},
			{IsNull: true},
			{Int64: (1 << 53) + 1},
		},
	}
	ids := [][]byte{[]byte("r1"), []byte("r2")}

	stats, err := col.InsertRowBatch(ids, rows)
	if err != nil {
		t.Fatalf("InsertRowBatch: %v", err)
	}
	if stats.Rows != 2 {
		t.Fatalf("stats.Rows=%d, want 2", stats.Rows)
	}

	// Verify stored TD1D size has NO base64 +33% bloat (4096 raw vs ~5464 base64).
	rawStored, err := col.Get([]byte("r1"))
	if err != nil {
		t.Fatalf("col.Get(r1): %v", err)
	}
	if len(rawStored) >= 4096+512 {
		t.Fatalf("stored row len=%d, expected raw binary without base64 bloat (<%d)", len(rawStored), 4096+512)
	}

	// Verify exact GetRow round-trip and caller ownership.
	var dst []RowValue
	got1, found, err := col.GetRow([]byte("r1"), dst)
	if err != nil || !found {
		t.Fatalf("GetRow(r1): found=%v err=%v", found, err)
	}
	if got1[0].Int64 != math.MinInt64 {
		t.Fatalf("r1.id=%d, want %d", got1[0].Int64, math.MinInt64)
	}
	if got1[1].Uint64 != math.MaxUint64 {
		t.Fatalf("r1.u64=%d, want %d", got1[1].Uint64, uint64(math.MaxUint64))
	}
	if got1[2].Float64 != 3.141592653589793 {
		t.Fatalf("r1.f64=%v", got1[2].Float64)
	}
	if !got1[3].Bool || got1[4].String != "min-max-row" {
		t.Fatalf("r1 bool/string mismatch: %+v %+v", got1[3], got1[4])
	}
	if !bytes.Equal(got1[5].Bytes, payload1) {
		t.Fatalf("r1.payload bytes mismatch")
	}
	if !bytes.Equal(got1[6].Bytes, []byte(`{"arr":[1,"two",true],"nested":{"k":42}}`)) && !jsonEqual(got1[6].Bytes, metaJSON) {
		t.Fatalf("r1.meta=%s, want %s", got1[6].Bytes, metaJSON)
	}
	if len(got1[7].Float32Vector) != len(vec1) {
		t.Fatalf("r1.vec len=%d, want %d", len(got1[7].Float32Vector), len(vec1))
	}
	for i := range vec1 {
		if got1[7].Float32Vector[i] != vec1[i] {
			t.Fatalf("r1.vec[%d]=%v, want %v", i, got1[7].Float32Vector[i], vec1[i])
		}
	}
	if !got1[8].IsNull {
		t.Fatalf("r1.opt_int should be null, got %+v", got1[8])
	}

	// Mutate returned byte slice and verify stored copy is untouched.
	got1[5].Bytes[0] ^= 0xff
	got1Again, found, err := col.GetRow([]byte("r1"), nil)
	if err != nil || !found || !bytes.Equal(got1Again[5].Bytes, payload1) {
		t.Fatalf("GetRow returned aliased Bytes slice! found=%v err=%v", found, err)
	}

	// Verify JSON materialization outputs exact 64-bit integer literals and base64 for bytes.
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	jsonBytes, err := mat.StoredDocumentJSON(rawStored)
	_ = mat.Close()
	if err != nil {
		t.Fatalf("StoredDocumentJSON: %v", err)
	}
	if !bytes.Contains(jsonBytes, []byte("-9223372036854775808")) {
		t.Fatalf("JSON missing exact MinInt64: %s", jsonBytes)
	}
	if !bytes.Contains(jsonBytes, []byte("18446744073709551615")) {
		t.Fatalf("JSON missing exact MaxUint64: %s", jsonBytes)
	}
	wantB64 := base64.StdEncoding.EncodeToString(payload1)
	if !bytes.Contains(jsonBytes, []byte(wantB64)) {
		t.Fatalf("JSON missing standard base64 payload")
	}

	// Missing row returns (dst[:0], false, nil).
	missingRow, found, err := col.GetRow([]byte("does-not-exist"), got1)
	if err != nil || found || len(missingRow) != 0 {
		t.Fatalf("GetRow(missing) = (%d, %v, %v), want (0, false, nil)", len(missingRow), found, err)
	}

	// Close & reopen verifies RowSchema persistence and GetRow after reopen.
	if err := closeDB1(); err != nil {
		t.Fatalf("closeDB1: %v", err)
	}

	_, mgr2, closeDB2 := openRowSchemaTestDBAt(t, dir, 256)
	defer closeDB2()
	col2, err := mgr2.OpenCollection("typed_rows")
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}
	if col2.Meta().Options.RowSchema == nil || len(col2.Meta().Options.RowSchema.Columns) != len(schema.Columns) {
		t.Fatalf("RowSchema did not persist across reopen: %+v", col2.Meta().Options.RowSchema)
	}
	got2, found, err := col2.GetRow([]byte("r2"), nil)
	if err != nil || !found {
		t.Fatalf("GetRow(r2) after reopen: found=%v err=%v", found, err)
	}
	if got2[0].Int64 != math.MaxInt64 || got2[1].Uint64 != (1<<63)+12345 || got2[8].Int64 != (1<<53)+1 || !bytes.Equal(got2[5].Bytes, payload2) {
		t.Fatalf("r2 mismatch after reopen: %+v", got2)
	}
}

func jsonEqual(a, b []byte) bool {
	var va, vb any
	if err := json.Unmarshal(a, &va); err != nil {
		return false
	}
	if err := json.Unmarshal(b, &vb); err != nil {
		return false
	}
	ca, _ := json.Marshal(va)
	cb, _ := json.Marshal(vb)
	return bytes.Equal(ca, cb)
}

func TestEngineRowInsertAndJSONValidationFailClosed(t *testing.T) {
	_, mgr := openRowSchemaTestDB(t)
	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "bucket", Type: RowColInt64},
			{Name: "payload", Type: RowColBytes},
			{Name: "vec", Type: RowColFloat32Vector, Nullable: true},
		},
	}
	opts, err := NewRowCollectionOptionsWithSchema(DocumentFormatTemplateV1, schema)
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	col := mustCreateAndOpenRowCol(t, mgr, &CollectionMeta{Name: "strict", Options: opts})

	// Wrong column count -> fails closed before publishing ANY row in batch.
	if _, err := col.InsertRowBatch(
		[][]byte{[]byte("ok"), []byte("bad")},
		[][]RowValue{
			{{Int64: 1}, {Int64: 10}, {Bytes: []byte("a")}, {IsNull: true}},
			{{Int64: 2}, {Int64: 20}},
		},
	); err == nil {
		t.Fatal("InsertRowBatch wrong column count succeeded, want error")
	}
	if _, found, err := col.GetRow([]byte("ok"), nil); err != nil || found {
		t.Fatalf("failed batch partially published row ok: found=%v err=%v", found, err)
	}

	// Null on non-nullable column.
	if _, err := col.InsertRowBatch(
		[][]byte{[]byte("n1")},
		[][]RowValue{{{Int64: 1}, {IsNull: true}, {Bytes: []byte("a")}, {IsNull: true}}},
	); err == nil {
		t.Fatal("InsertRowBatch null in non-nullable column succeeded, want error")
	}

	// Type mismatch (String set on int64 column).
	if _, err := col.InsertRowBatch(
		[][]byte{[]byte("t1")},
		[][]RowValue{{{Int64: 1}, {String: "not-int"}, {Bytes: []byte("a")}, {IsNull: true}}},
	); err == nil {
		t.Fatal("InsertRowBatch type mismatch succeeded, want error")
	}

	// Invalid float32_vector (NaN).
	if _, err := col.InsertRowBatch(
		[][]byte{[]byte("v1")},
		[][]RowValue{{{Int64: 1}, {Int64: 2}, {Bytes: []byte("a")}, {Float32Vector: []float32{float32(math.NaN())}}}},
	); err == nil {
		t.Fatal("InsertRowBatch NaN float32_vector succeeded, want error")
	}

	// Generic JSON/TD1I InsertBatch must also enforce RowSchema fail-closed.
	badUnknown, err := EncodeTemplateV1DocumentJSON([]byte(`{"id":1,"bucket":2,"payload":"YWE=","extra":99}`))
	if err != nil {
		t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("j1")}, [][]byte{badUnknown}); err == nil {
		t.Fatal("generic InsertBatch with unknown field succeeded, want error")
	}

	badMissing, err := EncodeTemplateV1DocumentJSON([]byte(`{"id":1,"bucket":2}`))
	if err != nil {
		t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("j2")}, [][]byte{badMissing}); err == nil {
		t.Fatal("generic InsertBatch missing non-nullable field succeeded, want error")
	}

	badType, err := EncodeTemplateV1DocumentJSON([]byte(`{"id":1,"bucket":"wrong","payload":"YWE="}`))
	if err != nil {
		t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("j3")}, [][]byte{badType}); err == nil {
		t.Fatal("generic InsertBatch wrong field type succeeded, want error")
	}

	// Valid JSON-encoded InsertBatch succeeds and reads via GetRow.
	goodJSON, err := EncodeTemplateV1DocumentJSON([]byte(`{"id":7,"bucket":42,"payload":"aGVsbG8="}`))
	if err != nil {
		t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("j_ok")}, [][]byte{goodJSON}); err != nil {
		t.Fatalf("generic InsertBatch valid doc failed: %v", err)
	}
	got, found, err := col.GetRow([]byte("j_ok"), nil)
	if err != nil || !found {
		t.Fatalf("GetRow(j_ok): found=%v err=%v", found, err)
	}
	if got[0].Int64 != 7 || got[1].Int64 != 42 || !bytes.Equal(got[2].Bytes, []byte("hello")) || !got[3].IsNull {
		t.Fatalf("GetRow(j_ok) mismatch: %+v", got)
	}
}

func TestEngineRowPatchRowStatsUniqueIndexAndRace(t *testing.T) {
	_, mgr := openRowSchemaTestDB(t)
	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "bucket", Type: RowColInt64},
			{Name: "payload", Type: RowColBytes},
		},
	}
	opts, err := NewRowCollectionOptionsWithSchema(DocumentFormatTemplateV1, schema)
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	col := mustCreateAndOpenRowCol(t, mgr, &CollectionMeta{
		Name:    "patched",
		Options: opts,
		Indexes: []IndexDefinition{
			{Name: "idx_bucket_uniq", Field: "bucket", ValueType: IndexValueInt64, Unique: true},
		},
	})

	p1 := makeRandomBytes(t, 4096)
	p2 := makeRandomBytes(t, 4096)
	p3 := makeRandomBytes(t, 2048)

	if _, err := col.InsertRowBatch(
		[][]byte{[]byte("k1"), []byte("k2")},
		[][]RowValue{
			{{Int64: 1}, {Int64: 100}, {Bytes: p1}},
			{{Int64: 2}, {Int64: 200}, {Bytes: p2}},
		},
	); err != nil {
		t.Fatalf("InsertRowBatch: %v", err)
	}

	// PatchRow updating bucket on 3-column slotted row must hit FastPathSpliced > 0.
	mod, stats, err := col.PatchRow([]byte("k1"), []RowFieldPatch{
		{Column: "bucket", Value: RowValue{Int64: 101}},
	})
	if err != nil || !mod {
		t.Fatalf("PatchRow(bucket): mod=%v err=%v", mod, err)
	}
	if stats.FastPathSpliced == 0 {
		t.Fatalf("expected FastPathSpliced > 0, got %+v", stats)
	}

	// Verify secondary index updated: 100 gone, 101 present.
	idsOld, err := col.FindByIndexValue("idx_bucket_uniq", int64(100))
	if err != nil || len(idsOld) != 0 {
		t.Fatalf("QueryByIndex(100) = %v, %v; want empty", idsOld, err)
	}
	idsNew, err := col.FindByIndexValue("idx_bucket_uniq", int64(101))
	if err != nil || len(idsNew) != 1 || string(idsNew[0]) != "k1" {
		t.Fatalf("QueryByIndex(101) = %v, %v; want [k1]", idsNew, err)
	}

	// PatchRow with identical value -> UnchangedNoOp.
	mod, stats, err = col.PatchRow([]byte("k1"), []RowFieldPatch{
		{Column: "bucket", Value: RowValue{Int64: 101}},
	})
	if err != nil || mod || stats.UnchangedNoOp == 0 {
		t.Fatalf("PatchRow noop: mod=%v stats=%+v err=%v", mod, stats, err)
	}

	// PatchRow replacing bytes payload with different size -> FastPathSpliced.
	mod, stats, err = col.PatchRow([]byte("k1"), []RowFieldPatch{
		{Column: "payload", Value: RowValue{Bytes: p3}},
	})
	if err != nil || !mod || stats.FastPathSpliced == 0 {
		t.Fatalf("PatchRow(payload): mod=%v stats=%+v err=%v", mod, stats, err)
	}
	got1, found, err := col.GetRow([]byte("k1"), nil)
	if err != nil || !found || got1[1].Int64 != 101 || !bytes.Equal(got1[2].Bytes, p3) {
		t.Fatalf("GetRow(k1) after patch mismatch: found=%v err=%v got=%+v", found, err, got1)
	}

	// Unique index conflict must fail closed and leave row unchanged.
	if _, _, err := col.PatchRow([]byte("k1"), []RowFieldPatch{
		{Column: "bucket", Value: RowValue{Int64: 200}},
	}); err == nil {
		t.Fatal("PatchRow violating unique index succeeded, want error")
	}
	got1, _, _ = col.GetRow([]byte("k1"), nil)
	if got1[1].Int64 != 101 {
		t.Fatalf("k1.bucket changed to %d after unique conflict", got1[1].Int64)
	}

	// PatchRow fail-closed validation (unknown col, null in NOT NULL, wrong type).
	if _, _, err := col.PatchRow([]byte("k1"), []RowFieldPatch{{Column: "nope", Value: RowValue{Int64: 1}}}); err == nil {
		t.Fatal("PatchRow unknown column succeeded, want error")
	}
	if _, _, err := col.PatchRow([]byte("k1"), []RowFieldPatch{{Column: "bucket", Value: RowValue{IsNull: true}}}); err == nil {
		t.Fatal("PatchRow null on NOT NULL column succeeded, want error")
	}
	if _, _, err := col.PatchRow([]byte("k1"), []RowFieldPatch{{Column: "bucket", Value: RowValue{String: "bad"}}}); err == nil {
		t.Fatal("PatchRow wrong type succeeded, want error")
	}

	// Verify TemplateReusedWithoutJSON on unslotted TD1D patch path (via direct PatchTemplateV1StoredDocumentInto).
	// Create a collection with nullable column, insert via JSON omitting nullable col, then PatchRow to set it.
	col2Schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "bucket", Type: RowColInt64},
			{Name: "note", Type: RowColString, Nullable: true},
		},
	}
	opts2, err := NewRowCollectionOptionsWithSchema(DocumentFormatTemplateV1, col2Schema)
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema(col2): %v", err)
	}
	col2 := mustCreateAndOpenRowCol(t, mgr, &CollectionMeta{Name: "reuse_tpl", Options: opts2})
	// Seed canonical 3-field template so it is already registered in template store.
	if _, err := col2.InsertRowBatch(
		[][]byte{[]byte("seed")},
		[][]RowValue{{{Int64: 0}, {Int64: 0}, {String: "seed"}}},
	); err != nil {
		t.Fatalf("seed InsertRowBatch: %v", err)
	}
	// Insert a 2-field row via JSON (omitting nullable "note"), then PatchRow setting "note" -> schema change reuses canonical 3-field template!
	partialDoc, err := EncodeTemplateV1DocumentJSON([]byte(`{"id":10,"bucket":20}`))
	if err != nil {
		t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
	}
	if _, err := col2.InsertBatch([][]byte{[]byte("p1")}, [][]byte{partialDoc}); err != nil {
		t.Fatalf("InsertBatch(partialDoc): %v", err)
	}
	mod, reuseStats, err := col2.PatchRow([]byte("p1"), []RowFieldPatch{
		{Column: "note", Value: RowValue{String: "filled"}},
	})
	if err != nil || !mod {
		t.Fatalf("PatchRow(p1): mod=%v err=%v", mod, err)
	}
	if reuseStats.TemplateReusedWithoutJSON == 0 {
		t.Fatalf("expected TemplateReusedWithoutJSON > 0, got %+v", reuseStats)
	}

	// Concurrent InsertRowBatch / GetRow / PatchRow under -race.
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			base := int64((worker + 1) * 1000)
			for i := 0; i < 10; i++ {
				id := []byte(fmt.Sprintf("w%d_%d", worker, i))
				if _, err := col2.InsertRowBatch([][]byte{id}, [][]RowValue{
					{{Int64: base + int64(i)}, {Int64: base + int64(i)}, {String: "init"}},
				}); err != nil {
					t.Errorf("worker %d InsertRowBatch: %v", worker, err)
					return
				}
				if _, _, err := col2.PatchRow(id, []RowFieldPatch{
					{Column: "bucket", Value: RowValue{Int64: base + int64(i) + 1}},
				}); err != nil {
					t.Errorf("worker %d PatchRow: %v", worker, err)
					return
				}
				got, found, err := col2.GetRow(id, nil)
				if err != nil || !found || got[1].Int64 != base+int64(i)+1 {
					t.Errorf("worker %d GetRow mismatch: found=%v err=%v got=%+v", worker, found, err, got)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestEngineRowCrashRecoveryWithoutCheckpoint(t *testing.T) {
	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "bucket", Type: RowColInt64},
			{Name: "payload", Type: RowColBytes},
		},
	}
	opts, err := NewRowCollectionOptionsWithSchema(DocumentFormatTemplateV1, schema)
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}

	dir := prepareCollectionCommandWALDir(t, CollectionMeta{
		Name:    "wal_rows",
		Options: opts,
		Indexes: []IndexDefinition{
			{Name: "idx_bucket", Field: "bucket", ValueType: IndexValueInt64},
		},
	})
	d := openCollectionCommandWALDB(t, dir)
	mgr := NewCollectionManager(d)
	closed1 := false
	defer func() {
		if !closed1 {
			_ = mgr.Close()
			_ = d.Close()
		}
	}()
	col, err := mgr.OpenCollection("wal_rows")
	if err != nil {
		_ = d.Close()
		t.Fatalf("OpenCollection: %v", err)
	}

	p1 := makeRandomBytes(t, 4096)
	p2 := makeRandomBytes(t, 4096)
	if _, err := col.InsertRowBatch(
		[][]byte{[]byte("r1"), []byte("r2")},
		[][]RowValue{
			{{Int64: 1}, {Int64: 10}, {Bytes: p1}},
			{{Int64: 2}, {Int64: 20}, {Bytes: p2}},
		},
	); err != nil {
		_ = d.Close()
		t.Fatalf("InsertRowBatch: %v", err)
	}
	if mod, _, err := col.PatchRow([]byte("r1"), []RowFieldPatch{
		{Column: "bucket", Value: RowValue{Int64: 99}},
	}); err != nil || !mod {
		_ = d.Close()
		t.Fatalf("PatchRow: mod=%v err=%v", mod, err)
	}

	// Simulate crash WITHOUT calling Checkpoint() or Flush() by copying live DB dir
	// (including Command-WAL tail) before Close!
	crashDir := t.TempDir()
	copyDirForCrashSim(t, dir, crashDir)

	closed1 = true
	_ = mgr.Close()
	_ = d.Close()

	reopenedDB := openCollectionCommandWALDB(t, crashDir)
	defer reopenedDB.Close()
	reopenedMgr := NewCollectionManager(reopenedDB)
	defer reopenedMgr.Close()
	reopenedCol, err := reopenedMgr.OpenCollection("wal_rows")
	if err != nil {
		t.Fatalf("OpenCollection after crash recovery: %v", err)
	}

	got1, found, err := reopenedCol.GetRow([]byte("r1"), nil)
	if err != nil || !found {
		t.Fatalf("GetRow(r1) after crash: found=%v err=%v", found, err)
	}
	if got1[0].Int64 != 1 || got1[1].Int64 != 99 || !bytes.Equal(got1[2].Bytes, p1) {
		t.Fatalf("r1 mismatch after crash recovery: id=%d bucket=%d bytesMatch=%v", got1[0].Int64, got1[1].Int64, bytes.Equal(got1[2].Bytes, p1))
	}
	got2, found, err := reopenedCol.GetRow([]byte("r2"), nil)
	if err != nil || !found || got2[1].Int64 != 20 || !bytes.Equal(got2[2].Bytes, p2) {
		t.Fatalf("r2 mismatch after crash recovery: found=%v err=%v", found, err)
	}
	ids99, err := reopenedCol.FindByIndexValue("idx_bucket", int64(99))
	if err != nil || len(ids99) != 1 || string(ids99[0]) != "r1" {
		t.Fatalf("QueryByIndex(99) after crash recovery = %v, %v; want [r1]", ids99, err)
	}
	ids10, err := reopenedCol.FindByIndexValue("idx_bucket", int64(10))
	if err != nil || len(ids10) != 0 {
		t.Fatalf("QueryByIndex(10) after crash recovery = %v, %v; want empty", ids10, err)
	}
}

func TestEngineRowCheckpointReopenAndValueLogGC(t *testing.T) {
	dir := t.TempDir()
	d, mgr, close1 := openRowSchemaTestDBAt(t, dir, 256)
	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "bucket", Type: RowColInt64},
			{Name: "payload", Type: RowColBytes},
		},
	}
	opts, err := NewRowCollectionOptionsWithSchema(DocumentFormatTemplateV1, schema)
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	col := mustCreateAndOpenRowCol(t, mgr, &CollectionMeta{
		Name:    "vlog_rows",
		Options: opts,
		Indexes: []IndexDefinition{
			{Name: "idx_bucket", Field: "bucket", ValueType: IndexValueInt64},
		},
	})

	const numRows = 32
	payloads := make([][]byte, numRows)
	ids := make([][]byte, numRows)
	rows := make([][]RowValue, numRows)
	for i := 0; i < numRows; i++ {
		payloads[i] = makeRandomBytes(t, 4096)
		ids[i] = []byte(fmt.Sprintf("row_%03d", i))
		rows[i] = []RowValue{
			{Int64: int64(i)},
			{Int64: int64(i % 4)},
			{Bytes: payloads[i]},
		}
	}
	if _, err := col.InsertRowBatch(ids, rows); err != nil {
		t.Fatalf("InsertRowBatch: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 1: %v", err)
	}
	// Delete half the rows and checkpoint again, then run ValueLogGC.
	for i := 0; i < numRows/2; i++ {
		if _, err := col.DeleteDocument(ids[i]); err != nil {
			t.Fatalf("DeleteDocument(%d): %v", i, err)
		}
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 2: %v", err)
	}
	if _, err := d.ValueLogGC(context.Background(), backenddb.ValueLogGCOptions{}); err != nil {
		t.Fatalf("ValueLogGC: %v", err)
	}
	if err := close1(); err != nil {
		t.Fatalf("close1: %v", err)
	}

	// Reopen and verify all surviving 4 KiB pointerized rows resolve identically.
	_, mgr2, close2 := openRowSchemaTestDBAt(t, dir, 256)
	defer close2()
	col2, err := mgr2.OpenCollection("vlog_rows")
	if err != nil {
		t.Fatalf("OpenCollection after ValueLogGC: %v", err)
	}
	for i := 0; i < numRows; i++ {
		got, found, err := col2.GetRow(ids[i], nil)
		if err != nil {
			t.Fatalf("GetRow(%d): %v", i, err)
		}
		if i < numRows/2 {
			if found {
				t.Fatalf("deleted row %d still found", i)
			}
			continue
		}
		if !found || got[0].Int64 != int64(i) || got[1].Int64 != int64(i%4) || !bytes.Equal(got[2].Bytes, payloads[i]) {
			t.Fatalf("surviving row %d mismatch after ValueLogGC + reopen", i)
		}
	}
}

func TestEngineRowHybridColumnSidecarsAndCoveringScan(t *testing.T) {
	_, mgr := openRowSchemaTestDB(t)
	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "bucket", Type: RowColInt64},
			{Name: "u64", Type: RowColUint64},
			{Name: "payload", Type: RowColBytes},
		},
	}
	opts, err := NewHybridCollectionOptions(EnginePresetConfig{
		DocumentFormat: DocumentFormatTemplateV1,
		RowSchema:      schema,
		Columns: []ColumnStoreColumn{
			{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64},
			{Name: "bucket", Path: "bucket", ValueType: ColumnStoreValueInt64},
			{Name: "u64", Path: "u64", ValueType: ColumnStoreValueUint64},
			{Name: "payload", Path: "payload", ValueType: ColumnStoreValueBytes, Owner: TypedStorageOwnerColumnPart},
		},
	})
	if err != nil {
		t.Fatalf("NewHybridCollectionOptions: %v", err)
	}
	col := mustCreateAndOpenRowCol(t, mgr, &CollectionMeta{
		Name:    "hybrid_rows",
		Options: opts,
		Indexes: []IndexDefinition{
			{Name: "idx_bucket", Field: "bucket", ValueType: IndexValueInt64},
		},
	})
	p1 := makeRandomBytes(t, 128)
	p2 := makeRandomBytes(t, 128)
	if _, err := col.InsertRowBatch(
		[][]byte{[]byte("h1"), []byte("h2")},
		[][]RowValue{
			{{Int64: 1}, {Int64: 10}, {Uint64: math.MaxUint64 - 1}, {Bytes: p1}},
			{{Int64: 2}, {Int64: 20}, {Uint64: 999}, {Bytes: p2}},
		},
	); err != nil {
		t.Fatalf("InsertRowBatch(hybrid): %v", err)
	}

	// Verify covering index scan on bucket.
	covRes, err := col.RunCoveringIndexQuery(context.Background(), CoveringIndexQueryRequest{
		IndexName: "idx_bucket",
		Kind:      CoveringIndexQueryDistinct,
	})
	if err != nil {
		t.Fatalf("RunCoveringIndexQuery: %v", err)
	}
	if len(covRes.DistinctValues) != 2 || covRes.DistinctValues[0].Int64 != 10 || covRes.DistinctValues[1].Int64 != 20 || covRes.Diagnostics.PrimaryDocsRead != 0 {
		t.Fatalf("covering scan mismatch: distinct=%+v diag=%+v", covRes.DistinctValues, covRes.Diagnostics)
	}

	got1, found, err := col.GetRow([]byte("h1"), nil)
	if err != nil || !found || got1[2].Uint64 != math.MaxUint64-1 || !bytes.Equal(got1[3].Bytes, p1) {
		t.Fatalf("GetRow(h1) mismatch: found=%v err=%v got=%+v", found, err, got1)
	}
}

func TestEngineRowGenericPatchAndMutationValidationFailClosed(t *testing.T) {
	_, mgr := openRowSchemaTestDB(t)
	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "i", Type: RowColInt64},
			{Name: "i_unidx", Type: RowColInt64},
			{Name: "u", Type: RowColUint64},
			{Name: "f", Type: RowColFloat64},
			{Name: "s", Type: RowColString},
			{Name: "b", Type: RowColBytes},
			{Name: "j", Type: RowColJSON},
			{Name: "j_null", Type: RowColJSON, Nullable: true},
			{Name: "v", Type: RowColFloat32Vector},
			{Name: "flag", Type: RowColBool},
		},
	}
	opts, err := NewRowCollectionOptionsWithSchema(DocumentFormatTemplateV1, schema)
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	col := mustCreateAndOpenRowCol(t, mgr, &CollectionMeta{
		Name:    "generic_patch_validation",
		Options: opts,
		Indexes: []IndexDefinition{
			{Name: "idx_i", Field: "i", ValueType: IndexValueInt64},
		},
	})

	seedRow := []RowValue{
		{Int64: 1},
		{Int64: 10},
		{Int64: 11},
		{Uint64: 20},
		{Float64: 1.5},
		{String: "hello"},
		{Bytes: []byte{1, 2, 3}},
		{Bytes: []byte(`{"ok":true}`)},
		{Bytes: []byte(`{"opt":1}`)},
		{Float32Vector: []float32{0.5, -0.5}},
		{Bool: true},
	}
	if _, err := col.InsertRowBatch([][]byte{[]byte("r1")}, [][]RowValue{seedRow}); err != nil {
		t.Fatalf("InsertRowBatch: %v", err)
	}

	assertRejectedPatch := func(name string, patch TemplateV1FieldPatch) {
		t.Helper()
		if _, _, _, err := col.UpdateTemplateV1Patch([]byte("r1"), []TemplateV1FieldPatch{patch}); err == nil {
			t.Errorf("%s: UpdateTemplateV1Patch expected error, got nil", name)
		}
		if _, _, err := col.UpdateTemplateV1PatchBatch([]TemplateV1PatchBatchItem{{DocumentID: []byte("r1"), Patches: []TemplateV1FieldPatch{patch}}}); err == nil {
			t.Errorf("%s: UpdateTemplateV1PatchBatch expected error, got nil", name)
		}
	}
	assertRejectedMut := func(name string, op FieldMutation) {
		t.Helper()
		mut := DocumentMutation{Ops: []FieldMutation{op}}
		if _, err := col.MutateDocument([]byte("r1"), mut, MutateOptions{}); err == nil {
			t.Errorf("%s: MutateDocument expected error, got nil", name)
		}
		filter := DocumentFilter{Predicates: []FieldPredicate{{Field: "id", Op: FilterOpEq, Value: FieldInt64(1)}}}
		if _, err := col.MutateByFilter(context.Background(), filter, mut, MutateByFilterOptions{}); err == nil {
			t.Errorf("%s: MutateByFilter expected error, got nil", name)
		}
	}

	// 1. $inc / $mul with float64 on RowColInt64 and RowColUint64 must fail closed.
	assertRejectedPatch("inc_float_on_int64", PatchIncFloat64("i", 0.5))
	assertRejectedPatch("inc_float_on_unindexed_int64", PatchIncFloat64("i_unidx", 0.5))
	assertRejectedPatch("mul_float_on_int64", TemplateV1FieldPatch{Path: "i", Op: TemplateV1PatchMul, Value: TemplateV1PatchValue{Kind: TemplateV1PatchValueFloat64, Float64: 1.5}})
	assertRejectedPatch("inc_float_on_uint64", PatchIncFloat64("u", 1.0))
	assertRejectedPatch("mul_float_on_uint64", TemplateV1FieldPatch{Path: "u", Op: TemplateV1PatchMul, Value: TemplateV1PatchValue{Kind: TemplateV1PatchValueFloat64, Float64: 2.0}})
	assertRejectedMut("mut_inc_float_on_int64", FieldMutation{Op: FieldOpInc, Path: "i", Value: FieldFloat64(0.5)})
	assertRejectedMut("mut_mul_float_on_int64", FieldMutation{Op: FieldOpMul, Path: "i", Value: FieldFloat64(1.5)})
	assertRejectedMut("mut_inc_float_on_uint64", FieldMutation{Op: FieldOpInc, Path: "u", Value: FieldFloat64(1.0)})
	assertRejectedMut("mut_mul_float_on_uint64", FieldMutation{Op: FieldOpMul, Path: "u", Value: FieldFloat64(2.0)})

	// 2. RowColJSON NOT NULL must reject RawJSON null.
	assertRejectedPatch("json_not_null_raw_null", PatchSetRawJSON("j", []byte(" null ")))
	assertRejectedMut("mut_json_not_null_raw_null", FieldMutation{Op: FieldOpSet, Path: "j", Value: FieldRawJSON([]byte("null"))})

	// 3. RowColFloat32Vector RawJSON must be a non-empty JSON array of finite float32 elements.
	for _, badVec := range [][]byte{
		[]byte(`{"bad":1}`),
		[]byte(`[]`),
		[]byte(`null`),
		[]byte(`[1e300]`),
		[]byte(`["nope"]`),
	} {
		assertRejectedPatch("vec_raw_"+string(badVec), PatchSetRawJSON("v", badVec))
		assertRejectedMut("mut_vec_raw_"+string(badVec), FieldMutation{Op: FieldOpSet, Path: "v", Value: FieldRawJSON(badVec)})
	}

	// 4. RowColBytes String must be valid base64.
	assertRejectedPatch("bytes_bad_base64", PatchSetString("b", "not-valid-base64!!!"))
	assertRejectedMut("mut_bytes_bad_base64", FieldMutation{Op: FieldOpSet, Path: "b", Value: FieldString("not-valid-base64!!!")})

	// 5. RowColFloat64 JSONNumber must be finite float64.
	assertRejectedPatch("float64_json_overflow", PatchSetJSONNumber("f", "1e999"))

	// 6. FieldOpCurrentDate only allowed on RowColString / RowColJSON.
	for _, badCol := range []string{"b", "i", "u", "f", "flag", "v"} {
		assertRejectedMut("current_date_on_"+badCol, FieldMutation{Op: FieldOpCurrentDate, Path: badCol})
	}
	assertRejectedMut("current_date_timestamp_on_string", FieldMutation{Op: FieldOpCurrentDate, Path: "s", CurrentDateTimestamp: true})

	// Verify row remained completely intact after all rejected patches/mutations.
	got, found, err := col.GetRow([]byte("r1"), nil)
	if err != nil || !found {
		t.Fatalf("GetRow(r1): found=%v err=%v", found, err)
	}
	if got[1].Int64 != 10 || got[2].Int64 != 11 || got[3].Uint64 != 20 || got[4].Float64 != 1.5 || got[5].String != "hello" || !bytes.Equal(got[6].Bytes, []byte{1, 2, 3}) {
		t.Fatalf("row corrupted after rejected mutations: %+v", got)
	}

	// Verify valid generic patches/mutations still succeed.
	if _, mod, _, err := col.UpdateTemplateV1Patch([]byte("r1"), []TemplateV1FieldPatch{
		PatchIncInt64("i", 5),
		PatchSetRawJSON("j_null", []byte("null")),
		PatchSetRawJSON("v", []byte(`[1.25,-2.5]`)),
		PatchSetString("b", base64.StdEncoding.EncodeToString([]byte{9, 8, 7})),
		PatchSetJSONNumber("f", "3.25"),
	}); err != nil || !mod {
		t.Fatalf("valid UpdateTemplateV1Patch failed: mod=%v err=%v", mod, err)
	}
	if res, err := col.MutateDocument([]byte("r1"), DocumentMutation{
		Ops: []FieldMutation{
			{Op: FieldOpCurrentDate, Path: "s"},
			{Op: FieldOpCurrentDate, Path: "j"},
		},
	}, MutateOptions{}); err != nil || res.ModifiedCount != 1 {
		t.Fatalf("valid FieldOpCurrentDate failed: res=%+v err=%v", res, err)
	}
	got, found, err = col.GetRow([]byte("r1"), nil)
	if err != nil || !found {
		t.Fatalf("GetRow(r1) after valid mutations: found=%v err=%v", found, err)
	}
	if got[1].Int64 != 15 || !got[8].IsNull || len(got[9].Float32Vector) != 2 || got[9].Float32Vector[0] != 1.25 || !bytes.Equal(got[6].Bytes, []byte{9, 8, 7}) || got[4].Float64 != 3.25 || got[5].String == "hello" {
		t.Fatalf("unexpected row after valid mutations: %+v", got)
	}
}

func TestEngineRowBufferedFastPathCommandWALCrashReplay(t *testing.T) {
	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "bucket", Type: RowColInt64},
			{Name: "payload", Type: RowColBytes},
		},
	}
	opts, err := NewRowCollectionOptionsWithSchema(DocumentFormatTemplateV1, schema)
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}

	dir := prepareCollectionCommandWALDir(t, CollectionMeta{
		Name:    "buffered_wal_rows",
		Options: opts,
		Indexes: []IndexDefinition{
			{Name: "idx_bucket", Field: "bucket", ValueType: IndexValueInt64},
		},
	})
	d := openCollectionCommandWALDB(t, dir)
	mgr := NewCollectionManager(d)
	col, err := mgr.OpenCollection("buffered_wal_rows")
	if err != nil {
		_ = d.Close()
		t.Fatalf("OpenCollection: %v", err)
	}

	// Capture a clean pre-insert checkpoint snapshot so we can ALSO verify pure
	// Command-WAL replay of BOTH batch 1 (TD1I) and batch 2 (buffered TD1D).
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	var baseLSN uint64
	for _, frame := range collectionCommandWALFrames(t, dir) {
		if frame.LSN > baseLSN {
			baseLSN = frame.LSN
		}
	}
	pureReplayDir := t.TempDir()
	copyDirForCrashSim(t, dir, pureReplayDir)

	p1 := makeRandomBytes(t, 2048)
	p2 := makeRandomBytes(t, 2048)
	p3 := makeRandomBytes(t, 2048)
	p4 := makeRandomBytes(t, 2048)

	// Batch 1 teaches the template (TemplateReused == false, TD1I envelope).
	st1, err := col.InsertRowBatch(
		[][]byte{[]byte("b1-1"), []byte("b1-2")},
		[][]RowValue{
			{{Int64: 1}, {Int64: 100}, {Bytes: p1}},
			{{Int64: 2}, {Int64: 200}, {Bytes: p2}},
		},
	)
	if err != nil {
		_ = d.Close()
		t.Fatalf("InsertRowBatch(batch1): %v", err)
	}
	if st1.TemplateReused {
		_ = d.Close()
		t.Fatalf("batch1 expected TemplateReused=false, got true")
	}

	// Batch 2 reuses the template (TemplateReused == true, buffered TD1D fast path).
	st2, err := col.InsertRowBatch(
		[][]byte{[]byte("b2-1"), []byte("b2-2")},
		[][]RowValue{
			{{Int64: 3}, {Int64: 100}, {Bytes: p3}},
			{{Int64: 4}, {Int64: 300}, {Bytes: p4}},
		},
	)
	if err != nil {
		_ = d.Close()
		t.Fatalf("InsertRowBatch(batch2): %v", err)
	}
	if !st2.TemplateReused {
		_ = d.Close()
		t.Fatalf("batch2 expected TemplateReused=true, got false")
	}

	// Live crash snapshot WITHOUT Flush(), Checkpoint(), or Close().
	liveCrashDir := t.TempDir()
	copyDirForCrashSim(t, dir, liveCrashDir)

	// Copy WAL frames generated by batch 1 + batch 2 into pureReplayDir.
	for _, frame := range collectionCommandWALFrames(t, dir) {
		if frame.LSN > baseLSN {
			writeCollectionCommandWALFrame(t, pureReplayDir, frame.LSN, frame.Kind, frame.PayloadFormat, frame.Payload)
		}
	}

	_ = mgr.Close()
	_ = d.Close()

	verifyDir := func(label, targetDir string) {
		t.Helper()
		reopenedDB := openCollectionCommandWALDB(t, targetDir)
		defer reopenedDB.Close()
		reopenedMgr := NewCollectionManager(reopenedDB)
		defer reopenedMgr.Close()
		reopenedCol, err := reopenedMgr.OpenCollection("buffered_wal_rows")
		if err != nil {
			t.Fatalf("%s: OpenCollection: %v", label, err)
		}

		wantRows := []struct {
			id      string
			numID   int64
			bucket  int64
			payload []byte
		}{
			{"b1-1", 1, 100, p1},
			{"b1-2", 2, 200, p2},
			{"b2-1", 3, 100, p3},
			{"b2-2", 4, 300, p4},
		}
		for _, want := range wantRows {
			got, found, err := reopenedCol.GetRow([]byte(want.id), nil)
			if err != nil || !found {
				t.Fatalf("%s: GetRow(%s): found=%v err=%v", label, want.id, found, err)
			}
			if got[0].Int64 != want.numID || got[1].Int64 != want.bucket || !bytes.Equal(got[2].Bytes, want.payload) {
				t.Fatalf("%s: row %s mismatch: got=(%d,%d,len=%d)", label, want.id, got[0].Int64, got[1].Int64, len(got[2].Bytes))
			}
		}

		ids100, err := reopenedCol.FindByIndexValue("idx_bucket", int64(100))
		if err != nil || len(ids100) != 2 || string(ids100[0]) != "b1-1" || string(ids100[1]) != "b2-1" {
			t.Fatalf("%s: FindByIndexValue(100) = %v, %v; want [b1-1 b2-1]", label, ids100, err)
		}
		ids200, err := reopenedCol.FindByIndexValue("idx_bucket", int64(200))
		if err != nil || len(ids200) != 1 || string(ids200[0]) != "b1-2" {
			t.Fatalf("%s: FindByIndexValue(200) = %v, %v; want [b1-2]", label, ids200, err)
		}
		ids300, err := reopenedCol.FindByIndexValue("idx_bucket", int64(300))
		if err != nil || len(ids300) != 1 || string(ids300[0]) != "b2-2" {
			t.Fatalf("%s: FindByIndexValue(300) = %v, %v; want [b2-2]", label, ids300, err)
		}
	}

	verifyDir("live_crash_unflushed", liveCrashDir)
	verifyDir("pure_wal_replay", pureReplayDir)
}

func TestRowSchemaDirectTD1DColumnExtractionParityAndBounds(t *testing.T) {
	// Helper to build raw TD1D value bytes for unit testing convertColumnDeclaredTemplateV1Value.
	encodeTD1DFloat64 := func(f float64) []byte {
		var buf [9]byte
		buf[0] = templateV1KindFloat64
		binary.BigEndian.PutUint64(buf[1:], math.Float64bits(f))
		return buf[:]
	}
	encodeTD1DString := func(s string) []byte {
		out := []byte{templateV1KindString}
		out = appendTemplateV1Uvarint(out, uint64(len(s)))
		return append(out, s...)
	}
	encodeTD1DBytes := func(b []byte) []byte {
		out := []byte{templateV1KindBytes}
		out = appendTemplateV1Uvarint(out, uint64(len(b)))
		return append(out, b...)
	}
	encodeTD1DInt64 := func(v int64) []byte {
		var buf [9]byte
		buf[0] = templateV1KindInt64
		binary.LittleEndian.PutUint64(buf[1:], uint64(v))
		return buf[:]
	}
	encodeTD1DUint64 := func(v uint64) []byte {
		var buf [9]byte
		buf[0] = templateV1KindUint64
		binary.LittleEndian.PutUint64(buf[1:], v)
		return buf[:]
	}
	encodeTD1DJSONNum := func(s string) []byte {
		out := []byte{templateV1KindJSONNumber}
		out = appendTemplateV1Uvarint(out, uint64(len(s)))
		return append(out, s...)
	}
	encodeTD1DArray := func(elems ...[]byte) []byte {
		out := []byte{templateV1KindArray}
		out = appendTemplateV1Uvarint(out, uint64(len(elems)))
		for _, e := range elems {
			out = append(out, e...)
		}
		return out
	}

	// 1. Bytes column: native bytes, base64 string, and JSON byte array.
	bytesCol := ColumnStoreColumn{Name: "b", Path: "b", ValueType: ColumnStoreValueBytes}
	if v, err := convertColumnDeclaredTemplateV1Value(bytesCol, encodeTD1DBytes([]byte{1, 2, 255}), true); err != nil || !bytes.Equal(v.Bytes, []byte{1, 2, 255}) {
		t.Fatalf("bytes native: v=%+v err=%v", v, err)
	}
	b64 := base64.StdEncoding.EncodeToString([]byte{10, 20, 30})
	if v, err := convertColumnDeclaredTemplateV1Value(bytesCol, encodeTD1DString(b64), true); err != nil || !bytes.Equal(v.Bytes, []byte{10, 20, 30}) {
		t.Fatalf("bytes base64 string: v=%+v err=%v", v, err)
	}
	if _, err := convertColumnDeclaredTemplateV1Value(bytesCol, encodeTD1DString("not-base64!!!"), true); err == nil {
		t.Fatalf("bytes invalid base64 expected error")
	}
	arrBytes := encodeTD1DArray(encodeTD1DInt64(0), encodeTD1DUint64(1), encodeTD1DFloat64(2.0), encodeTD1DJSONNum("255"))
	if v, err := convertColumnDeclaredTemplateV1Value(bytesCol, arrBytes, true); err != nil || !bytes.Equal(v.Bytes, []byte{0, 1, 2, 255}) {
		t.Fatalf("bytes array: v=%+v err=%v", v, err)
	}
	for name, badArr := range map[string][]byte{
		"out_of_range_high": encodeTD1DArray(encodeTD1DInt64(256)),
		"out_of_range_neg":  encodeTD1DArray(encodeTD1DInt64(-1)),
		"fractional_float":  encodeTD1DArray(encodeTD1DFloat64(1.5)),
		"string_elem":       encodeTD1DArray(encodeTD1DString("1")),
		"trailing_garbage":  append(append([]byte(nil), arrBytes...), 0x00),
	} {
		if _, err := convertColumnDeclaredTemplateV1Value(bytesCol, badArr, true); err == nil {
			t.Errorf("bytes bad array %s: expected error", name)
		}
	}

	// 2. Uint64 and Int8..Uint32: exact integer float64 accepted, fractional/out-of-range rejected.
	u64Col := ColumnStoreColumn{Name: "u", Path: "u", ValueType: ColumnStoreValueUint64}
	if v, err := convertColumnDeclaredTemplateV1Value(u64Col, encodeTD1DFloat64(42.0), true); err != nil || v.Uint64 != 42 {
		t.Fatalf("uint64 exact float64(42.0): v=%+v err=%v", v, err)
	}
	if v, err := convertColumnDeclaredTemplateV1Value(u64Col, encodeTD1DFloat64(18446744073709549568.0), true); err != nil || v.Uint64 != 18446744073709549568 {
		t.Fatalf("uint64 exact large float64: v=%+v err=%v", v, err)
	}
	for _, badF := range []float64{-1.0, 1.5, 18446744073709551616.0, math.NaN(), math.Inf(1)} {
		if _, err := convertColumnDeclaredTemplateV1Value(u64Col, encodeTD1DFloat64(badF), true); err == nil {
			t.Errorf("uint64 bad float64(%v): expected error", badF)
		}
	}

	u8Col := ColumnStoreColumn{Name: "u8", Path: "u8", ValueType: ColumnStoreValueUint8}
	if v, err := convertColumnDeclaredTemplateV1Value(u8Col, encodeTD1DFloat64(255.0), true); err != nil || v.Uint8 != 255 {
		t.Fatalf("uint8 exact float64(255.0): v=%+v err=%v", v, err)
	}
	if _, err := convertColumnDeclaredTemplateV1Value(u8Col, encodeTD1DFloat64(256.0), true); err == nil {
		t.Errorf("uint8 float64(256.0) expected error")
	}
	if _, err := convertColumnDeclaredTemplateV1Value(u8Col, encodeTD1DFloat64(12.5), true); err == nil {
		t.Errorf("uint8 float64(12.5) expected error")
	}

	// 3. Float32Vector: count != uint64(dims) (huge count) and trailing bytes rejected.
	vecCol := ColumnStoreColumn{Name: "v", Path: "v", ValueType: ColumnStoreValueFloat32Vector, VectorDims: 2}
	goodVec := encodeTD1DArray(encodeTD1DFloat64(1.0), encodeTD1DFloat64(2.0))
	if v, err := convertColumnDeclaredTemplateV1Value(vecCol, goodVec, true); err != nil || len(v.Float32Vector) != 2 || v.Float32Vector[0] != 1 || v.Float32Vector[1] != 2 {
		t.Fatalf("good float32_vector: v=%+v err=%v", v, err)
	}
	trailingVec := append(append([]byte(nil), goodVec...), 0x7f)
	if _, err := convertColumnDeclaredTemplateV1Value(vecCol, trailingVec, true); err == nil {
		t.Errorf("float32_vector with trailing bytes expected error")
	}
	hugeCountVec := []byte{templateV1KindArray}
	hugeCountVec = appendTemplateV1Uvarint(hugeCountVec, (uint64(1)<<32)+2)
	hugeCountVec = append(hugeCountVec, encodeTD1DFloat64(1.0)...)
	hugeCountVec = append(hugeCountVec, encodeTD1DFloat64(2.0)...)
	if _, err := convertColumnDeclaredTemplateV1Value(vecCol, hugeCountVec, true); err == nil {
		t.Errorf("float32_vector with huge count expected error")
	}

	// 4. End-to-end extractColumnDeclaredRows over JSON-encoded TD1D documents.
	enc := &TemplateV1Encoder{}
	jsonDoc := []byte(`{"b":"AQID","b_arr":[4,5,255],"u":42,"u8":255,"v":[1.5,-2.5]}`)
	docEnv, err := enc.EncodeDocumentJSON(jsonDoc)
	if err != nil {
		t.Fatalf("EncodeDocumentJSON: %v", err)
	}
	arrCol := bytesCol
	arrCol.Name = "b_arr"
	arrCol.Path = "b_arr"
	cfg := ColumnStoreConfig{
		Columns: []ColumnStoreColumn{bytesCol, arrCol, u64Col, u8Col, vecCol},
	}
	rows, err := extractColumnDeclaredRowsFromTemplateV1Documents(cfg, []columnWriteDocument{{ID: []byte("d1"), Document: docEnv}}, nil)
	if err != nil {
		t.Fatalf("extractColumnDeclaredRows: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("extractColumnDeclaredRows len=%d want 1", len(rows))
	}
	if !bytes.Equal(rows[0].Values[0].Bytes, []byte{1, 2, 3}) ||
		!bytes.Equal(rows[0].Values[1].Bytes, []byte{4, 5, 255}) ||
		rows[0].Values[2].Uint64 != 42 ||
		rows[0].Values[3].Uint8 != 255 ||
		len(rows[0].Values[4].Float32Vector) != 2 || rows[0].Values[4].Float32Vector[0] != 1.5 || rows[0].Values[4].Float32Vector[1] != -2.5 {
		t.Fatalf("extractColumnDeclaredRows mismatch: %+v", rows[0].Values)
	}
}

func BenchmarkEngineRow_vs_Document(b *testing.B) {
	const (
		seedRows   = 256
		batchSize  = 32
		payloadLen = 4096
	)
	payloads := make([][]byte, seedRows)
	payloadB64 := make([]string, seedRows)
	for i := 0; i < seedRows; i++ {
		payloads[i] = makeRandomBytes(b, payloadLen)
		payloadB64[i] = base64.StdEncoding.EncodeToString(payloads[i])
	}

	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "bucket", Type: RowColInt64},
			{Name: "payload", Type: RowColBytes},
		},
	}

	makeID := func(n int64) []byte {
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], uint64(n))
		return append([]byte("r"), buf[:]...)
	}

	type benchJSONRow struct {
		ID      int64  `json:"id"`
		Bucket  int64  `json:"bucket"`
		Payload string `json:"payload"`
	}

	// --- Insert ---
	b.Run("Insert/EngineRow", func(b *testing.B) {
		_, mgr := openRowSchemaBenchDB(b)
		opts, err := NewRowCollectionOptionsWithSchema(DocumentFormatTemplateV1, schema)
		if err != nil {
			b.Fatal(err)
		}
		col := mustCreateAndOpenRowCol(b, mgr, &CollectionMeta{
			Name:    "row_ins",
			Options: opts,
			Indexes: []IndexDefinition{{Name: "idx_bucket", Field: "bucket", ValueType: IndexValueInt64}},
		})
		// Warm up template registration.
		if _, err := col.InsertRowBatch(
			[][]byte{makeID(0)},
			[][]RowValue{{{Int64: 0}, {Int64: 0}, {Bytes: payloads[0]}}},
		); err != nil {
			b.Fatal(err)
		}
		rawWarm, err := col.Get(makeID(0))
		if err != nil {
			b.Fatal(err)
		}
		storedPerRow := float64(len(rawWarm))

		ids := make([][]byte, batchSize)
		rows := make([][]RowValue, batchSize)
		for j := 0; j < batchSize; j++ {
			rows[j] = make([]RowValue, 3)
		}
		b.ReportAllocs()
		b.ResetTimer()
		var seq int64 = 1
		for i := 0; i < b.N; i++ {
			for j := 0; j < batchSize; j++ {
				idNum := seq
				seq++
				ids[j] = makeID(idNum)
				rows[j][0] = RowValue{Int64: idNum}
				rows[j][1] = RowValue{Int64: idNum % 64}
				rows[j][2] = RowValue{Bytes: payloads[int(idNum)%seedRows]}
			}
			if _, err := col.InsertRowBatch(ids, rows); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		elapsed := b.Elapsed().Seconds()
		if elapsed > 0 {
			b.ReportMetric(float64(b.N*batchSize)/elapsed, "rows/s")
		}
		b.ReportMetric(storedPerRow, "stored_bytes/row")
	})

	b.Run("Insert/EngineDocument_TemplateV1", func(b *testing.B) {
		_, mgr := openRowSchemaBenchDB(b)
		opts, err := NewDocumentCollectionOptions(DocumentFormatTemplateV1)
		if err != nil {
			b.Fatal(err)
		}
		col := mustCreateAndOpenRowCol(b, mgr, &CollectionMeta{
			Name:    "doc_t1_ins",
			Options: opts,
			Indexes: []IndexDefinition{{Name: "idx_bucket", Field: "bucket", ValueType: IndexValueInt64}},
		})
		var enc TemplateV1Encoder
		warmJSON, _ := json.Marshal(benchJSONRow{ID: 0, Bucket: 0, Payload: payloadB64[0]})
		warmEnc, err := enc.EncodeDocumentJSON(warmJSON)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := col.InsertBatchWithTemplateV1Encoder([][]byte{makeID(0)}, [][]byte{warmEnc}, &enc); err != nil {
			b.Fatal(err)
		}
		rawWarm, err := col.Get(makeID(0))
		if err != nil {
			b.Fatal(err)
		}
		storedPerRow := float64(len(rawWarm))

		ids := make([][]byte, batchSize)
		docs := make([][]byte, batchSize)
		b.ReportAllocs()
		b.ResetTimer()
		var seq int64 = 1
		for i := 0; i < b.N; i++ {
			for j := 0; j < batchSize; j++ {
				idNum := seq
				seq++
				ids[j] = makeID(idNum)
				jb, err := json.Marshal(benchJSONRow{
					ID:      idNum,
					Bucket:  idNum % 64,
					Payload: base64.StdEncoding.EncodeToString(payloads[int(idNum)%seedRows]),
				})
				if err != nil {
					b.Fatal(err)
				}
				ed, err := enc.EncodeDocumentJSON(jb)
				if err != nil {
					b.Fatal(err)
				}
				docs[j] = ed
			}
			if _, err := col.InsertBatchWithTemplateV1Encoder(ids, docs, &enc); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		elapsed := b.Elapsed().Seconds()
		if elapsed > 0 {
			b.ReportMetric(float64(b.N*batchSize)/elapsed, "rows/s")
		}
		b.ReportMetric(storedPerRow, "stored_bytes/row")
	})

	b.Run("Insert/EngineDocument_JSON", func(b *testing.B) {
		_, mgr := openRowSchemaBenchDB(b)
		opts, err := NewDocumentCollectionOptions(DocumentFormatJSON)
		if err != nil {
			b.Fatal(err)
		}
		col := mustCreateAndOpenRowCol(b, mgr, &CollectionMeta{
			Name:    "doc_json_ins",
			Options: opts,
			Indexes: []IndexDefinition{{Name: "idx_bucket", Field: "bucket", ValueType: IndexValueInt64}},
		})
		warmJSON, _ := json.Marshal(benchJSONRow{ID: 0, Bucket: 0, Payload: payloadB64[0]})
		if _, err := col.InsertBatch([][]byte{makeID(0)}, [][]byte{warmJSON}); err != nil {
			b.Fatal(err)
		}
		rawWarm, err := col.Get(makeID(0))
		if err != nil {
			b.Fatal(err)
		}
		storedPerRow := float64(len(rawWarm))

		ids := make([][]byte, batchSize)
		docs := make([][]byte, batchSize)
		b.ReportAllocs()
		b.ResetTimer()
		var seq int64 = 1
		for i := 0; i < b.N; i++ {
			for j := 0; j < batchSize; j++ {
				idNum := seq
				seq++
				ids[j] = makeID(idNum)
				jb, err := json.Marshal(benchJSONRow{
					ID:      idNum,
					Bucket:  idNum % 64,
					Payload: base64.StdEncoding.EncodeToString(payloads[int(idNum)%seedRows]),
				})
				if err != nil {
					b.Fatal(err)
				}
				docs[j] = jb
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		elapsed := b.Elapsed().Seconds()
		if elapsed > 0 {
			b.ReportMetric(float64(b.N*batchSize)/elapsed, "rows/s")
		}
		b.ReportMetric(storedPerRow, "stored_bytes/row")
	})

	// --- Get ---
	b.Run("Get/EngineRow", func(b *testing.B) {
		_, mgr := openRowSchemaBenchDB(b)
		opts, _ := NewRowCollectionOptionsWithSchema(DocumentFormatTemplateV1, schema)
		col := mustCreateAndOpenRowCol(b, mgr, &CollectionMeta{
			Name:    "row_get",
			Options: opts,
			Indexes: []IndexDefinition{{Name: "idx_bucket", Field: "bucket", ValueType: IndexValueInt64}},
		})
		ids := make([][]byte, seedRows)
		rows := make([][]RowValue, seedRows)
		for i := 0; i < seedRows; i++ {
			ids[i] = makeID(int64(i))
			rows[i] = []RowValue{{Int64: int64(i)}, {Int64: int64(i % 64)}, {Bytes: payloads[i]}}
		}
		if _, err := col.InsertRowBatch(ids, rows); err != nil {
			b.Fatal(err)
		}
		rawWarm, _ := col.Get(ids[0])
		storedPerRow := float64(len(rawWarm))
		dst := make([]RowValue, 3)
		// Warm canonical template ID cache.
		if _, _, err := col.GetRow(ids[0], dst); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var found bool
			var gerr error
			dst, found, gerr = col.GetRow(ids[i%seedRows], dst)
			if gerr != nil || !found || len(dst[2].Bytes) != payloadLen {
				b.Fatalf("GetRow: found=%v err=%v", found, gerr)
			}
		}
		b.StopTimer()
		if elapsed := b.Elapsed().Seconds(); elapsed > 0 {
			b.ReportMetric(float64(b.N)/elapsed, "ops/s")
		}
		b.ReportMetric(storedPerRow, "stored_bytes/row")
	})

	b.Run("Get/EngineDocument_TemplateV1", func(b *testing.B) {
		_, mgr := openRowSchemaBenchDB(b)
		opts, _ := NewDocumentCollectionOptions(DocumentFormatTemplateV1)
		col := mustCreateAndOpenRowCol(b, mgr, &CollectionMeta{
			Name:    "doc_t1_get",
			Options: opts,
			Indexes: []IndexDefinition{{Name: "idx_bucket", Field: "bucket", ValueType: IndexValueInt64}},
		})
		var enc TemplateV1Encoder
		ids := make([][]byte, seedRows)
		docs := make([][]byte, seedRows)
		for i := 0; i < seedRows; i++ {
			ids[i] = makeID(int64(i))
			jb, _ := json.Marshal(benchJSONRow{ID: int64(i), Bucket: int64(i % 64), Payload: payloadB64[i]})
			ed, err := enc.EncodeDocumentJSON(jb)
			if err != nil {
				b.Fatal(err)
			}
			docs[i] = ed
		}
		if _, err := col.InsertBatchWithTemplateV1Encoder(ids, docs, &enc); err != nil {
			b.Fatal(err)
		}
		rawWarm, _ := col.Get(ids[0])
		storedPerRow := float64(len(rawWarm))
		mat, err := col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			b.Fatal(err)
		}
		defer mat.Close()
		var rawBuf []byte
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var found bool
			var gerr error
			rawBuf, found, gerr = col.GetInto(ids[i%seedRows], rawBuf[:0])
			if gerr != nil || !found {
				b.Fatalf("GetInto: found=%v err=%v", found, gerr)
			}
			jb, err := mat.StoredDocumentJSON(rawBuf)
			if err != nil {
				b.Fatal(err)
			}
			var decoded benchJSONRow
			if err := json.Unmarshal(jb, &decoded); err != nil {
				b.Fatal(err)
			}
			rawPayload, err := base64.StdEncoding.DecodeString(decoded.Payload)
			if err != nil || len(rawPayload) != payloadLen {
				b.Fatalf("base64 decode: len=%d err=%v", len(rawPayload), err)
			}
		}
		b.StopTimer()
		if elapsed := b.Elapsed().Seconds(); elapsed > 0 {
			b.ReportMetric(float64(b.N)/elapsed, "ops/s")
		}
		b.ReportMetric(storedPerRow, "stored_bytes/row")
	})

	b.Run("Get/EngineDocument_JSON", func(b *testing.B) {
		_, mgr := openRowSchemaBenchDB(b)
		opts, _ := NewDocumentCollectionOptions(DocumentFormatJSON)
		col := mustCreateAndOpenRowCol(b, mgr, &CollectionMeta{
			Name:    "doc_json_get",
			Options: opts,
			Indexes: []IndexDefinition{{Name: "idx_bucket", Field: "bucket", ValueType: IndexValueInt64}},
		})
		ids := make([][]byte, seedRows)
		docs := make([][]byte, seedRows)
		for i := 0; i < seedRows; i++ {
			ids[i] = makeID(int64(i))
			docs[i], _ = json.Marshal(benchJSONRow{ID: int64(i), Bucket: int64(i % 64), Payload: payloadB64[i]})
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatal(err)
		}
		rawWarm, _ := col.Get(ids[0])
		storedPerRow := float64(len(rawWarm))
		var rawBuf []byte
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var found bool
			var gerr error
			rawBuf, found, gerr = col.GetInto(ids[i%seedRows], rawBuf[:0])
			if gerr != nil || !found {
				b.Fatalf("GetInto: found=%v err=%v", found, gerr)
			}
			var decoded benchJSONRow
			if err := json.Unmarshal(rawBuf, &decoded); err != nil {
				b.Fatal(err)
			}
			rawPayload, err := base64.StdEncoding.DecodeString(decoded.Payload)
			if err != nil || len(rawPayload) != payloadLen {
				b.Fatalf("base64 decode: len=%d err=%v", len(rawPayload), err)
			}
		}
		b.StopTimer()
		if elapsed := b.Elapsed().Seconds(); elapsed > 0 {
			b.ReportMetric(float64(b.N)/elapsed, "ops/s")
		}
		b.ReportMetric(storedPerRow, "stored_bytes/row")
	})

	// --- Patch (update bucket) ---
	b.Run("Patch/EngineRow", func(b *testing.B) {
		_, mgr := openRowSchemaBenchDB(b)
		opts, _ := NewRowCollectionOptionsWithSchema(DocumentFormatTemplateV1, schema)
		col := mustCreateAndOpenRowCol(b, mgr, &CollectionMeta{
			Name:    "row_patch",
			Options: opts,
			Indexes: []IndexDefinition{{Name: "idx_bucket", Field: "bucket", ValueType: IndexValueInt64}},
		})
		ids := make([][]byte, seedRows)
		rows := make([][]RowValue, seedRows)
		for i := 0; i < seedRows; i++ {
			ids[i] = makeID(int64(i))
			rows[i] = []RowValue{{Int64: int64(i)}, {Int64: int64(i % 64)}, {Bytes: payloads[i]}}
		}
		if _, err := col.InsertRowBatch(ids, rows); err != nil {
			b.Fatal(err)
		}
		rawWarm, _ := col.Get(ids[0])
		storedPerRow := float64(len(rawWarm))
		patch := [1]RowFieldPatch{{Column: "bucket"}}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			patch[0].Value = RowValue{Int64: int64(i + 1000)}
			mod, st, err := col.PatchRow(ids[i%seedRows], patch[:])
			if err != nil || !mod || st.FastPathSpliced == 0 {
				b.Fatalf("PatchRow: mod=%v st=%+v err=%v", mod, st, err)
			}
		}
		b.StopTimer()
		if elapsed := b.Elapsed().Seconds(); elapsed > 0 {
			b.ReportMetric(float64(b.N)/elapsed, "ops/s")
		}
		b.ReportMetric(storedPerRow, "stored_bytes/row")
	})

	b.Run("Patch/EngineDocument_TemplateV1", func(b *testing.B) {
		_, mgr := openRowSchemaBenchDB(b)
		opts, _ := NewDocumentCollectionOptions(DocumentFormatTemplateV1)
		col := mustCreateAndOpenRowCol(b, mgr, &CollectionMeta{
			Name:    "doc_t1_patch",
			Options: opts,
			Indexes: []IndexDefinition{{Name: "idx_bucket", Field: "bucket", ValueType: IndexValueInt64}},
		})
		var enc TemplateV1Encoder
		ids := make([][]byte, seedRows)
		docs := make([][]byte, seedRows)
		for i := 0; i < seedRows; i++ {
			ids[i] = makeID(int64(i))
			jb, _ := json.Marshal(benchJSONRow{ID: int64(i), Bucket: int64(i % 64), Payload: payloadB64[i]})
			ed, err := enc.EncodeDocumentJSON(jb)
			if err != nil {
				b.Fatal(err)
			}
			docs[i] = ed
		}
		if _, err := col.InsertBatchWithTemplateV1Encoder(ids, docs, &enc); err != nil {
			b.Fatal(err)
		}
		rawWarm, _ := col.Get(ids[0])
		storedPerRow := float64(len(rawWarm))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			mut := DocumentMutation{
				Ops: []FieldMutation{{Op: FieldOpSet, Path: "bucket", Value: FieldInt64(int64(i + 1000))}},
			}
			res, err := col.MutateDocument(ids[i%seedRows], mut, MutateOptions{})
			if err != nil || res.ModifiedCount != 1 {
				b.Fatalf("MutateDocument(t1): res=%+v err=%v", res, err)
			}
		}
		b.StopTimer()
		if elapsed := b.Elapsed().Seconds(); elapsed > 0 {
			b.ReportMetric(float64(b.N)/elapsed, "ops/s")
		}
		b.ReportMetric(storedPerRow, "stored_bytes/row")
	})

	b.Run("Patch/EngineDocument_JSON", func(b *testing.B) {
		_, mgr := openRowSchemaBenchDB(b)
		opts, _ := NewDocumentCollectionOptions(DocumentFormatJSON)
		col := mustCreateAndOpenRowCol(b, mgr, &CollectionMeta{
			Name:    "doc_json_patch",
			Options: opts,
			Indexes: []IndexDefinition{{Name: "idx_bucket", Field: "bucket", ValueType: IndexValueInt64}},
		})
		ids := make([][]byte, seedRows)
		docs := make([][]byte, seedRows)
		for i := 0; i < seedRows; i++ {
			ids[i] = makeID(int64(i))
			docs[i], _ = json.Marshal(benchJSONRow{ID: int64(i), Bucket: int64(i % 64), Payload: payloadB64[i]})
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatal(err)
		}
		rawWarm, _ := col.Get(ids[0])
		storedPerRow := float64(len(rawWarm))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			mut := DocumentMutation{
				Ops: []FieldMutation{{Op: FieldOpSet, Path: "bucket", Value: FieldInt64(int64(i + 1000))}},
			}
			res, err := col.MutateDocument(ids[i%seedRows], mut, MutateOptions{})
			if err != nil || res.ModifiedCount != 1 {
				b.Fatalf("MutateDocument(json): res=%+v err=%v", res, err)
			}
		}
		b.StopTimer()
		if elapsed := b.Elapsed().Seconds(); elapsed > 0 {
			b.ReportMetric(float64(b.N)/elapsed, "ops/s")
		}
		b.ReportMetric(storedPerRow, "stored_bytes/row")
	})
}

func TestEngineHybridNullableSidecarDirectTD1DNullAndMissingFlags(t *testing.T) {
	// Unit-level parity with convertColumnDeclaredValue:
	nullableCol := ColumnStoreColumn{Name: "score", Path: "score", ValueType: ColumnStoreValueInt64, Nullable: true}
	nonNullCol := ColumnStoreColumn{Name: "req", Path: "req", ValueType: ColumnStoreValueInt64, Nullable: false}

	missingVal, err := convertColumnDeclaredTemplateV1Value(nullableCol, nil, false)
	if err != nil {
		t.Fatalf("missing nullable value: %v", err)
	}
	if missingVal.Present || !missingVal.Null {
		t.Fatalf("missing nullable value = %+v, want Present=false Null=true", missingVal)
	}

	explicitNullVal, err := convertColumnDeclaredTemplateV1Value(nullableCol, []byte{templateV1KindNull}, true)
	if err != nil {
		t.Fatalf("explicit null nullable value: %v", err)
	}
	if !explicitNullVal.Present || !explicitNullVal.Null {
		t.Fatalf("explicit null nullable value = %+v, want Present=true Null=true", explicitNullVal)
	}

	if _, err := convertColumnDeclaredTemplateV1Value(nonNullCol, nil, false); err == nil {
		t.Fatalf("expected error for missing non-null declared column")
	}
	if _, err := convertColumnDeclaredTemplateV1Value(nonNullCol, []byte{templateV1KindNull}, true); err == nil {
		t.Fatalf("expected error for explicit null on non-null declared column")
	}

	// End-to-end EngineHybrid + RowSchema + nullable int64 sidecar insert with RowNull()
	// and PatchRow(RowNull()) must publish cleanly without physical asset invariant failure.
	_, mgr := openRowSchemaTestDB(t)
	opts, err := NewHybridCollectionOptions(EnginePresetConfig{
		DocumentFormat: DocumentFormatTemplateV1,
		RowSchema: &RowSchema{
			Columns: []RowColumnDef{
				{Name: "id", Type: RowColInt64, Nullable: false},
				{Name: "score", Type: RowColInt64, Nullable: true},
			},
		},
		Columns: []ColumnStoreColumn{
			{Name: "score", Path: "score", ValueType: ColumnStoreValueInt64, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		},
	})
	if err != nil {
		t.Fatalf("NewHybridCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "hybrid_nullable", Options: opts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("hybrid_nullable")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertRowBatch(
		[][]byte{[]byte("r1"), []byte("r2")},
		[][]RowValue{
			{RowInt64(1), RowNull()},
			{RowInt64(2), RowInt64(99)},
		},
	); err != nil {
		t.Fatalf("InsertRowBatch with RowNull on nullable hybrid sidecar: %v", err)
	}
	got1, found1, err := col.GetRow([]byte("r1"), nil)
	if err != nil || !found1 {
		t.Fatalf("GetRow r1: found=%v err=%v", found1, err)
	}
	if got1[0].Int64 != 1 || !got1[1].IsNull {
		t.Fatalf("r1 = %+v, want (1, NULL)", got1)
	}
	if _, _, err := col.PatchRow([]byte("r2"), []RowFieldPatch{{Column: "score", Value: RowNull()}}); err != nil {
		t.Fatalf("PatchRow r2 to RowNull on nullable hybrid sidecar: %v", err)
	}
	got2, found2, err := col.GetRow([]byte("r2"), nil)
	if err != nil || !found2 {
		t.Fatalf("GetRow r2: found=%v err=%v", found2, err)
	}
	if got2[0].Int64 != 2 || !got2[1].IsNull {
		t.Fatalf("r2 = %+v, want (2, NULL)", got2)
	}
}

func TestTemplateV1KindTagValuesMatchSpec(t *testing.T) {
	want := []struct {
		name string
		got  byte
		want byte
	}{
		{"null", templateV1KindNull, 4},
		{"false", templateV1KindFalse, 5},
		{"true", templateV1KindTrue, 6},
		{"float64", templateV1KindFloat64, 7},
		{"string", templateV1KindString, 8},
		{"object", templateV1KindObject, 9},
		{"array", templateV1KindArray, 10},
		{"json_number", templateV1KindJSONNumber, 11},
		{"slotted_object", templateV1KindSlottedObject, 12},
		{"int64", templateV1KindInt64, 13},
		{"uint64", templateV1KindUint64, 14},
		{"bytes", templateV1KindBytes, 15},
	}
	for _, tc := range want {
		if tc.got != tc.want {
			t.Fatalf("templateV1Kind %s = %d, want %d", tc.name, tc.got, tc.want)
		}
	}
}

func TestEngineRowAndHybridPreparedInsertBatchOwnedEnforcesRowSchema(t *testing.T) {
	_, mgr := openRowSchemaTestDB(t)

	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "v", Type: RowColInt64, Nullable: false},
		},
	}
	rowOpts, err := NewRowCollectionOptionsWithSchema(DocumentFormatTemplateV1, schema)
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	hybridOpts, err := NewHybridCollectionOptions(EnginePresetConfig{
		DocumentFormat: DocumentFormatTemplateV1,
		RowSchema:      schema,
		Columns: []ColumnStoreColumn{
			{Name: "v", Path: "v", ValueType: ColumnStoreValueInt64, Nullable: false, Owner: TypedStorageOwnerColumnPart},
		},
	})
	if err != nil {
		t.Fatalf("NewHybridCollectionOptions: %v", err)
	}

	for _, tc := range []struct {
		name string
		opts CollectionOptions
	}{
		{name: "prep_row", opts: rowOpts},
		{name: "prep_hybrid", opts: hybridOpts},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: tc.name, Options: tc.opts}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection(tc.name)
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			// Invalid document (wrong type only) must fail closed on Prepare/Commit without publishing.
			badDocs := [][]byte{[]byte(`{"v":"oops"}`)}
			prepBad, err := col.PrepareInsertBatchOwned([][]byte{[]byte("bad-1")}, badDocs, preparedInsertTestRequestLimit)
			isTypeValidationErr := func(e error) bool {
				if e == nil || errors.Is(e, ErrPreparedInsertResourceLimit) {
					return false
				}
				msg := e.Error()
				return strings.Contains(msg, "row_schema") || strings.Contains(msg, "expected int64")
			}
			if err != nil {
				if !isTypeValidationErr(err) {
					t.Fatalf("unexpected error on bad-1: %v", err)
				}
			} else {
				_, commitErr := prepBad.Commit()
				if !isTypeValidationErr(commitErr) {
					t.Fatalf("expected PrepareInsertBatchOwned.Commit type validation error on bad-1, got %v", commitErr)
				}
			}
			if _, found, err := col.GetRow([]byte("bad-1"), nil); err != nil || found {
				t.Fatalf("rejected bad-1 must be absent, got found=%v err=%v", found, err)
			}

			// Extra undeclared field on valid type must also fail closed without publishing.
			extraDocs := [][]byte{[]byte(`{"v":7,"extra":true}`)}
			prepExtra, err := col.PrepareInsertBatchOwned([][]byte{[]byte("bad-2")}, extraDocs, preparedInsertTestRequestLimit)
			if err != nil {
				if errors.Is(err, ErrPreparedInsertResourceLimit) || !strings.Contains(err.Error(), "row_schema") {
					t.Fatalf("unexpected error on bad-2: %v", err)
				}
			} else {
				_, commitErr := prepExtra.Commit()
				if commitErr == nil || !strings.Contains(commitErr.Error(), "row_schema") {
					t.Fatalf("expected PrepareInsertBatchOwned.Commit row_schema error on bad-2, got %v", commitErr)
				}
			}
			if _, found, err := col.GetRow([]byte("bad-2"), nil); err != nil || found {
				t.Fatalf("rejected bad-2 must be absent, got found=%v err=%v", found, err)
			}

			// Valid document must succeed and decode cleanly via GetRow.
			goodDocs := [][]byte{[]byte(`{"v":42}`)}
			prepGood, err := col.PrepareInsertBatchOwned([][]byte{[]byte("ok-1")}, goodDocs, preparedInsertTestRequestLimit)
			if err != nil {
				t.Fatalf("PrepareInsertBatchOwned valid: %v", err)
			}
			if _, err := prepGood.Commit(); err != nil {
				t.Fatalf("PrepareInsertBatchOwned.Commit valid: %v", err)
			}
			got, found, err := col.GetRow([]byte("ok-1"), nil)
			if err != nil || !found {
				t.Fatalf("GetRow ok-1: found=%v err=%v", found, err)
			}
			if len(got) != 1 || got[0].IsNull || got[0].Int64 != 42 {
				t.Fatalf("GetRow ok-1 = %+v, want [42]", got)
			}
		})
	}
}

func TestEngineRowBytesUniqueIndexCanonicalizesAcrossAPIs(t *testing.T) {
	_, mgr := openRowSchemaTestDB(t)
	opts, err := NewRowCollectionOptionsWithSchema(DocumentFormatTemplateV1, &RowSchema{
		Columns: []RowColumnDef{
			{Name: "v", Type: RowColBytes, Nullable: false},
		},
	})
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "bytes_uniq",
		Options: opts,
		Indexes: []IndexDefinition{
			{Name: "idx_v", Field: "v", ValueType: IndexValueString, Unique: true},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("bytes_uniq")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// 1. Insert raw bytes "abc" via InsertRowBatch.
	if _, err := col.InsertRowBatch([][]byte{[]byte("r1")}, [][]RowValue{{RowBytes([]byte("abc"))}}); err != nil {
		t.Fatalf("InsertRowBatch r1: %v", err)
	}

	// 2. Inserting equivalent base64 JSON {"v":"YWJj"} via InsertBatch must fail unique constraint.
	var enc TemplateV1Encoder
	dupRaw, err := enc.EncodeDocument([]string{"v"}, []any{"YWJj"})
	if err != nil {
		t.Fatalf("EncodeJSON dup: %v", err)
	}
	if _, err := col.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("r2")}, [][]byte{dupRaw}, &enc); !errors.Is(err, ErrUniqueIndexConflict) {
		t.Fatalf("expected ErrUniqueIndexConflict when inserting base64-encoded duplicate bytes via JSON/TD1I, got %v", err)
	}

	// 3. Inserting distinct base64 JSON {"v":"ZGVm"} ("def") must succeed and index raw "def".
	defRaw, err := enc.EncodeDocument([]string{"v"}, []any{"ZGVm"})
	if err != nil {
		t.Fatalf("EncodeJSON def: %v", err)
	}
	if _, err := col.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("r3")}, [][]byte{defRaw}, &enc); err != nil {
		t.Fatalf("InsertBatchWithTemplateV1Encoder r3: %v", err)
	}
	ids, err := col.FindByIndexValue("idx_v", "def")
	if err != nil {
		t.Fatalf("FindByIndexValue def: %v", err)
	}
	if len(ids) != 1 || string(ids[0]) != "r3" {
		t.Fatalf("FindByIndexValue(def) = %q, want [r3]", ids)
	}
	got3, found3, err := col.GetRow([]byte("r3"), nil)
	if err != nil || !found3 || string(got3[0].Bytes) != "def" {
		t.Fatalf("GetRow r3 = (%+v, %v, %v), want def", got3, found3, err)
	}

	// 4. Patching r3 to base64 "YWJj" ("abc") via UpdateTemplateV1Patch or MutateDocument must fail unique constraint.
	if _, _, _, err := col.UpdateTemplateV1Patch([]byte("r3"), []TemplateV1FieldPatch{PatchSetString("v", "YWJj")}); !errors.Is(err, ErrUniqueIndexConflict) {
		t.Fatalf("expected ErrUniqueIndexConflict on UpdateTemplateV1Patch(PatchSetString base64 dup), got %v", err)
	}
	if _, err := col.MutateDocument([]byte("r3"), DocumentMutation{
		Ops: []FieldMutation{{Op: FieldOpSet, Path: "v", Value: FieldString("YWJj")}},
	}, MutateOptions{}); !errors.Is(err, ErrUniqueIndexConflict) {
		t.Fatalf("expected ErrUniqueIndexConflict on MutateDocument(Set base64 dup), got %v", err)
	}
	// Rejected duplicate patches must leave r3 and its "def" index entry intact.
	got3, found3, err = col.GetRow([]byte("r3"), nil)
	if err != nil || !found3 || string(got3[0].Bytes) != "def" {
		t.Fatalf("GetRow r3 after rejected patches = (%+v, %v, %v), want def", got3, found3, err)
	}
	ids, err = col.FindByIndexValue("idx_v", "def")
	if err != nil || len(ids) != 1 || string(ids[0]) != "r3" {
		t.Fatalf("FindByIndexValue(def) after rejected patches = (%q, %v), want [r3]", ids, err)
	}

	// 5. Patching r3 to distinct base64 "Z2hp" ("ghi") must succeed and index raw "ghi".
	if matched, modified, _, err := col.UpdateTemplateV1Patch([]byte("r3"), []TemplateV1FieldPatch{PatchSetString("v", "Z2hp")}); err != nil || !matched || !modified {
		t.Fatalf("UpdateTemplateV1Patch ghi: matched=%v modified=%v err=%v", matched, modified, err)
	}
	ids, err = col.FindByIndexValue("idx_v", "ghi")
	if err != nil || len(ids) != 1 || string(ids[0]) != "r3" {
		t.Fatalf("FindByIndexValue(ghi) = (%q, %v), want [r3]", ids, err)
	}
	oldIDs, err := col.FindByIndexValue("idx_v", "def")
	if err != nil || len(oldIDs) != 0 {
		t.Fatalf("FindByIndexValue(def) after patch = (%q, %v), want []", oldIDs, err)
	}
	got3, found3, err = col.GetRow([]byte("r3"), nil)
	if err != nil || !found3 || string(got3[0].Bytes) != "ghi" {
		t.Fatalf("GetRow r3 after patch = (%+v, %v, %v), want ghi", got3, found3, err)
	}
}

func TestEngineRowJSONLoadedUint64SupportsPatchIncAboveMaxInt64(t *testing.T) {
	_, mgr := openRowSchemaTestDB(t)
	opts, err := NewRowCollectionOptionsWithSchema(DocumentFormatTemplateV1, &RowSchema{
		Columns: []RowColumnDef{
			{Name: "v", Type: RowColUint64, Nullable: false},
		},
	})
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "u64_inc", Options: opts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("u64_inc")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	var enc TemplateV1Encoder
	raw, err := enc.EncodeDocument([]string{"v"}, []any{json.Number("9223372036854775808")})
	if err != nil {
		t.Fatalf("EncodeDocument: %v", err)
	}
	if _, err := col.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("r1")}, [][]byte{raw}, &enc); err != nil {
		t.Fatalf("InsertBatchWithTemplateV1Encoder: %v", err)
	}
	matched, modified, _, err := col.UpdateTemplateV1Patch([]byte("r1"), []TemplateV1FieldPatch{PatchIncInt64("v", 1)})
	if err != nil || !matched || !modified {
		t.Fatalf("PatchIncInt64 on JSON-loaded uint64 > MaxInt64: matched=%v modified=%v err=%v", matched, modified, err)
	}
	got, found, err := col.GetRow([]byte("r1"), nil)
	if err != nil || !found {
		t.Fatalf("GetRow: found=%v err=%v", found, err)
	}
	want := uint64(math.MaxInt64) + 2
	if len(got) != 1 || got[0].IsNull || got[0].Uint64 != want {
		t.Fatalf("GetRow = %+v, want uint64(%d)", got, want)
	}
}

func TestEngineRowBytesBSONOrderedV2AndFloat32DirectPrecision(t *testing.T) {
	// 1. Native bytes on RowSchema with IndexValueBSONOrderedV2 (single & compound) must insert and query cleanly.
	_, mgr := openRowSchemaTestDB(t)
	opts, err := NewRowCollectionOptionsWithSchema(DocumentFormatTemplateV1, &RowSchema{
		Columns: []RowColumnDef{
			{Name: "grp", Type: RowColInt64, Nullable: false},
			{Name: "bin", Type: RowColBytes, Nullable: false},
		},
	})
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "bytes_bson_v2",
		Options: opts,
		Indexes: []IndexDefinition{
			{Name: "idx_bin", Field: "bin", ValueType: IndexValueBSONOrderedV2, Unique: true},
			{
				Name:      "idx_grp_bin",
				ValueType: IndexValueBSONOrderedV2,
				Components: []IndexComponent{
					{Field: "grp", Direction: IndexDirectionAscending},
					{Field: "bin", Direction: IndexDirectionAscending},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("bytes_bson_v2")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	rawBin := []byte{0x00, 0xff, 0xfe, 'a', 'b'}
	if _, err := col.InsertRowBatch([][]byte{[]byte("r1")}, [][]RowValue{{RowInt64(7), RowBytes(rawBin)}}); err != nil {
		t.Fatalf("InsertRowBatch BSONOrderedV2 bytes: %v", err)
	}
	// Duplicate binary value must fail unique constraint.
	if _, err := col.InsertRowBatch([][]byte{[]byte("r2")}, [][]RowValue{{RowInt64(8), RowBytes(rawBin)}}); !errors.Is(err, ErrUniqueIndexConflict) {
		t.Fatalf("expected ErrUniqueIndexConflict on duplicate RowBytes in BSONOrderedV2 index, got %v", err)
	}

	// 2. Direct TD1D Float32 and Float32Vector JSONNumber parsing must match 32-bit precision (no double rounding).
	makeJSONNum := func(num string) []byte {
		b := []byte{templateV1KindJSONNumber}
		b = appendTemplateV1Uvarint(b, uint64(len(num)))
		return append(b, num...)
	}
	f32Col := ColumnStoreColumn{Name: "f", Path: "f", ValueType: ColumnStoreValueFloat32}
	maxVal, err := convertColumnDeclaredTemplateV1Value(f32Col, makeJSONNum("3.4028235e38"), true)
	if err != nil || maxVal.Float32 != math.MaxFloat32 {
		t.Fatalf("Float32(3.4028235e38) = (%v, %v), want math.MaxFloat32", maxVal.Float32, err)
	}
	makeBinF64 := func(v float64) []byte {
		var b [9]byte
		b[0] = templateV1KindFloat64
		binary.BigEndian.PutUint64(b[1:], math.Float64bits(v))
		return b[:]
	}
	binMaxVal, err := convertColumnDeclaredTemplateV1Value(f32Col, makeBinF64(3.4028235e38), true)
	if err != nil || binMaxVal.Float32 != math.MaxFloat32 {
		t.Fatalf("binary Float64(3.4028235e38) -> Float32 = (%v, %v), want math.MaxFloat32", binMaxVal.Float32, err)
	}
	if _, err := convertColumnDeclaredTemplateV1Value(f32Col, makeBinF64(3.5e38), true); err == nil {
		t.Fatalf("expected binary Float64(3.5e38) -> Float32 to fail closed as Inf")
	}
	exactVal, err := convertColumnDeclaredTemplateV1Value(f32Col, makeJSONNum("1.0000000596046448"), true)
	if err != nil || math.Float32bits(exactVal.Float32) != 0x3f800001 {
		t.Fatalf("Float32(1.0000000596046448) bits = 0x%08x (err=%v), want 0x3f800001", math.Float32bits(exactVal.Float32), err)
	}

	vecCol := ColumnStoreColumn{Name: "vec", Path: "vec", ValueType: ColumnStoreValueFloat32Vector, VectorDims: 2}
	binVecOK := append([]byte{templateV1KindArray, 2}, makeBinF64(3.4028235e38)...)
	binVecOK = append(binVecOK, makeBinF64(1.5)...)
	gotBinVec, err := convertColumnDeclaredTemplateV1Value(vecCol, binVecOK, true)
	if err != nil || len(gotBinVec.Float32Vector) != 2 || gotBinVec.Float32Vector[0] != math.MaxFloat32 || gotBinVec.Float32Vector[1] != 1.5 {
		t.Fatalf("binary Float64(3.4028235e38) -> Float32Vector = (%+v, %v)", gotBinVec.Float32Vector, err)
	}
	binVecInf := append([]byte{templateV1KindArray, 2}, makeBinF64(3.5e38)...)
	binVecInf = append(binVecInf, makeBinF64(1.0)...)
	if _, err := convertColumnDeclaredTemplateV1Value(vecCol, binVecInf, true); err == nil {
		t.Fatalf("expected binary Float64(3.5e38) -> Float32Vector to fail closed as Inf")
	}
	vecRaw := []byte{templateV1KindArray}
	vecRaw = appendTemplateV1Uvarint(vecRaw, 2)
	vecRaw = append(vecRaw, makeJSONNum("3.4028235e38")...)
	vecRaw = append(vecRaw, makeJSONNum("1.0000000596046448")...)
	vecVal, err := convertColumnDeclaredTemplateV1Value(vecCol, vecRaw, true)
	if err != nil || len(vecVal.Float32Vector) != 2 || vecVal.Float32Vector[0] != math.MaxFloat32 || math.Float32bits(vecVal.Float32Vector[1]) != 0x3f800001 {
		t.Fatalf("Float32Vector = (%+v, %v), want [MaxFloat32, 0x3f800001]", vecVal.Float32Vector, err)
	}
}

func TestEngineRowPatchRowEscapesBackslashColumnNames(t *testing.T) {
	_, mgr := openRowSchemaTestDB(t)
	colTwo := `a\\b`
	colOne := `a\b`
	colX := `a\x`
	opts, err := NewRowCollectionOptionsWithSchema(DocumentFormatTemplateV1, &RowSchema{
		Columns: []RowColumnDef{
			{Name: colTwo, Type: RowColInt64, Nullable: false},
			{Name: colOne, Type: RowColInt64, Nullable: false},
			{Name: colX, Type: RowColInt64, Nullable: false},
		},
	})
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "esc_cols", Options: opts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("esc_cols")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertRowBatch(
		[][]byte{[]byte("r1")},
		[][]RowValue{{RowInt64(10), RowInt64(20), RowInt64(30)}},
	); err != nil {
		t.Fatalf("InsertRowBatch: %v", err)
	}

	// PatchRow targeting a\\b must update a\\b (not a\b).
	mod, _, err := col.PatchRow([]byte("r1"), []RowFieldPatch{{Column: colTwo, Value: RowInt64(100)}})
	if err != nil || !mod {
		t.Fatalf("PatchRow(%q): mod=%v err=%v", colTwo, mod, err)
	}
	// PatchRow targeting a\x (which would be an invalid escape sequence if unescaped) must succeed.
	mod, _, err = col.PatchRow([]byte("r1"), []RowFieldPatch{{Column: colX, Value: RowInt64(300)}})
	if err != nil || !mod {
		t.Fatalf("PatchRow(%q): mod=%v err=%v", colX, mod, err)
	}
	got, found, err := col.GetRow([]byte("r1"), nil)
	if err != nil || !found {
		t.Fatalf("GetRow: found=%v err=%v", found, err)
	}
	if got[0].Int64 != 100 || got[1].Int64 != 20 || got[2].Int64 != 300 {
		t.Fatalf("got = (%d, %d, %d), want (100, 20, 300)", got[0].Int64, got[1].Int64, got[2].Int64)
	}
}

func TestTemplateV1UniqueIndexDistinguishesBytesFromBase64String(t *testing.T) {
	_, mgr := openRowSchemaTestDB(t)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "hetero_bin_str",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
		},
		Indexes: []IndexDefinition{
			{Name: "u_val", Field: "val", ValueType: IndexValueBSONOrderedV2, Unique: true},
			{
				Name:      "idx_val_desc",
				ValueType: IndexValueBSONOrderedV2,
				Components: []IndexComponent{
					{Field: "val", Direction: IndexDirectionDescending},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("hetero_bin_str")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Schemaless template-v1: []byte("abc") and string "YWJj" MUST have distinct
	// BSONOrderedV2 index keys so unique index allows both under different doc IDs.
	if _, err := col.InsertBatch(
		[][]byte{[]byte("d_bytes")},
		[][]byte{mustEncodeTemplateV1Val(t, []byte("abc"))},
	); err != nil {
		t.Fatalf("InsertBatch bytes: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("d_str")},
		[][]byte{mustEncodeTemplateV1Val(t, "YWJj")},
	); err != nil {
		t.Fatalf("InsertBatch string YWJj must NOT conflict with []byte(abc): %v", err)
	}
	// Binary values containing NUL and non-UTF-8 bytes must also round-trip cleanly
	// in ascending and descending BSONOrderedV2 indexes.
	rawBin := []byte{0x00, 0xff, 0xfe, 0x00, 0x01}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("d_raw")},
		[][]byte{mustEncodeTemplateV1Val(t, rawBin)},
	); err != nil {
		t.Fatalf("InsertBatch raw binary: %v", err)
	}
	// Duplicate []byte("abc") must still fail unique index enforcement.
	if _, err := col.InsertBatch(
		[][]byte{[]byte("d_dup")},
		[][]byte{mustEncodeTemplateV1Val(t, []byte("abc"))},
	); err == nil {
		t.Fatalf("expected unique conflict on duplicate []byte(abc), got nil")
	}

	// Verify RunCoveringIndexQuery DISTINCT on both ascending and descending indexes
	// decodes distinct string "YWJj" and binary []byte("abc") / rawBin losslessly.
	for _, idxName := range []string{"u_val", "idx_val_desc"} {
		res, err := col.RunCoveringIndexQuery(context.Background(), CoveringIndexQueryRequest{
			IndexName:       idxName,
			Kind:            CoveringIndexQueryDistinct,
			Lower:           IndexRangeBound{Unbounded: true},
			Upper:           IndexRangeBound{Unbounded: true},
			TargetComponent: 0,
		})
		if err != nil {
			t.Fatalf("RunCoveringIndexQuery(%s): %v", idxName, err)
		}
		if len(res.DistinctValues) != 3 {
			t.Fatalf("%s DistinctValues len=%d (%+v), want 3", idxName, len(res.DistinctValues), res.DistinctValues)
		}
		var sawStr, sawABC, sawRaw bool
		for _, dv := range res.DistinctValues {
			if dv.Kind == ProjectedScalarString && dv.String == "YWJj" {
				sawStr = true
			}
			if dv.Kind == ProjectedScalarBytes && dv.String == "abc" {
				sawABC = true
			}
			if dv.Kind == ProjectedScalarBytes && dv.String == string(rawBin) {
				sawRaw = true
			}
		}
		if !sawStr || !sawABC || !sawRaw {
			t.Fatalf("%s missing distinct values: sawStr=%v sawABC=%v sawRaw=%v vals=%+v", idxName, sawStr, sawABC, sawRaw, res.DistinctValues)
		}
	}
}

func mustEncodeTemplateV1Val(t *testing.T, val any) []byte {
	t.Helper()
	encoded, err := EncodeTemplateV1Document([]string{"val"}, []any{val})
	if err != nil {
		t.Fatalf("EncodeTemplateV1Document: %v", err)
	}
	return encoded
}

func TestRowSchemaBytesCountAndCompoundDistinctParity(t *testing.T) {
	_, mgr := openRowSchemaTestDB(t)
	opts, err := NewRowCollectionOptionsWithSchema(DocumentFormatTemplateV1, &RowSchema{
		Columns: []RowColumnDef{
			{Name: "bin", Type: RowColBytes, Nullable: false},
			{Name: "cat", Type: RowColString, Nullable: false},
		},
	})
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "bytes_filter_unindexed",
		Options: opts,
	}); err != nil {
		t.Fatalf("CreateCollection unindexed: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "bytes_filter_indexed",
		Options: opts,
		Indexes: []IndexDefinition{
			{Name: "idx_bin", Field: "bin", ValueType: IndexValueBSONOrderedV2},
			{
				Name:      "idx_bin_cat",
				ValueType: IndexValueBSONOrderedV2,
				Components: []IndexComponent{
					{Field: "bin", Direction: IndexDirectionAscending},
					{Field: "cat", Direction: IndexDirectionAscending},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection indexed: %v", err)
	}
	uCol, err := mgr.OpenCollection("bytes_filter_unindexed")
	if err != nil {
		t.Fatalf("OpenCollection unindexed: %v", err)
	}
	iCol, err := mgr.OpenCollection("bytes_filter_indexed")
	if err != nil {
		t.Fatalf("OpenCollection indexed: %v", err)
	}

	ids := [][]byte{[]byte("r1"), []byte("r2")}
	rows := [][]RowValue{
		{RowBytes([]byte("abc")), RowString("x")},
		{RowBytes([]byte("def")), RowString("y")},
	}
	if _, err := uCol.InsertRowBatch(ids, rows); err != nil {
		t.Fatalf("InsertRowBatch unindexed: %v", err)
	}
	if _, err := iCol.InsertRowBatch(ids, rows); err != nil {
		t.Fatalf("InsertRowBatch indexed: %v", err)
	}

	// Raw binary filter matches RowColBytes via covering index and unindexed scan.
	binFilter := DocumentFilter{
		Predicates: []FieldPredicate{{Field: "bin", Op: FilterOpEq, Value: FieldBinary([]byte("abc"))}},
	}
	cntU, err := uCol.CountDocuments(context.Background(), binFilter, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(bin) unindexed: %v", err)
	}
	cntI, err := iCol.CountDocuments(context.Background(), binFilter, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(bin) indexed: %v", err)
	}
	if cntU.Count != 1 || cntI.Count != cntU.Count || !cntI.Covering {
		t.Fatalf("CountDocuments(bin) mismatch: unindexed=%+v indexed=%+v want count=1 covering=true", cntU, cntI)
	}

	// Base64 string filter must NOT match native TD1D bytes on either path.
	strFilter := DocumentFilter{
		Predicates: []FieldPredicate{{Field: "bin", Op: FilterOpEq, Value: FieldString("YWJj")}},
	}
	strU, err := uCol.CountDocuments(context.Background(), strFilter, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(str) unindexed: %v", err)
	}
	strI, err := iCol.CountDocuments(context.Background(), strFilter, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(str) indexed: %v", err)
	}
	if strU.Count != 0 || strI.Count != 0 {
		t.Fatalf("CountDocuments(str) mismatch: unindexed=%d indexed=%d want=0", strU.Count, strI.Count)
	}

	distU, err := uCol.Distinct(context.Background(), "cat", binFilter, DistinctOptions{})
	if err != nil {
		t.Fatalf("Distinct unindexed: %v", err)
	}
	distI, err := iCol.Distinct(context.Background(), "cat", binFilter, DistinctOptions{})
	if err != nil {
		t.Fatalf("Distinct indexed: %v", err)
	}
	if len(distU.Values) != 1 || distU.Values[0].Str != "x" || len(distI.Values) != 1 || distI.Values[0].Str != "x" {
		t.Fatalf("Distinct mismatch: unindexed=%+v indexed=%+v want=[x]", distU.Values, distI.Values)
	}
}

func TestRowSchemaPatchJSONNumberValidation(t *testing.T) {
	// 1. Invalid RFC 8259 JSON number spellings (leading zero) must be rejected on PatchSetJSONNumber.
	_, mgr := openRowSchemaTestDB(t)
	opts, err := NewRowCollectionOptionsWithSchema(DocumentFormatTemplateV1, &RowSchema{
		Columns: []RowColumnDef{
			{Name: "i", Type: RowColInt64, Nullable: false},
			{Name: "u", Type: RowColUint64, Nullable: false},
		},
	})
	if err != nil {
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "json_num_patch", Options: opts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("json_num_patch")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertRowBatch([][]byte{[]byte("r1")}, [][]RowValue{{RowInt64(7), RowUint64(9)}}); err != nil {
		t.Fatalf("InsertRowBatch: %v", err)
	}
	if _, _, _, err := col.UpdateTemplateV1Patch([]byte("r1"), []TemplateV1FieldPatch{PatchSetJSONNumber("i", "01")}); err == nil {
		t.Fatalf("expected invalid JSON number error for PatchSetJSONNumber(i, 01)")
	}
	if _, _, _, err := col.UpdateTemplateV1Patch([]byte("r1"), []TemplateV1FieldPatch{PatchSetJSONNumber("u", "01")}); err == nil {
		t.Fatalf("expected invalid JSON number error for PatchSetJSONNumber(u, 01)")
	}
	// Valid canonical JSON numbers remain accepted.
	if matched, modified, _, err := col.UpdateTemplateV1Patch([]byte("r1"), []TemplateV1FieldPatch{
		PatchSetJSONNumber("i", "1"),
		PatchSetJSONNumber("u", "2"),
	}); err != nil || !matched || !modified {
		t.Fatalf("valid PatchSetJSONNumber failed: matched=%v modified=%v err=%v", matched, modified, err)
	}
}
