package collections

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
)

func openTestTemplateV1Collection(t *testing.T, dir string, profile treedb.Profile, indexes []IndexDefinition) (*CollectionManager, *Collection, func() error) {
	t.Helper()
	opts := treedb.OptionsFor(profile, dir)
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	d, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		t.Fatalf("native backend: %v", err)
	}
	mgr := NewCollectionManager(d)
	meta := &CollectionMeta{
		Name: "docs",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
		},
		Indexes: indexes,
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		_ = mgr.Close()
		_ = owner.Close()
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		_ = mgr.Close()
		_ = owner.Close()
		t.Fatalf("open collection: %v", err)
	}
	return mgr, col, func() error {
		return errors.Join(mgr.Close(), owner.Close())
	}
}

func decodeDocMap(t *testing.T, col *Collection, id []byte) map[string]any {
	t.Helper()
	raw, err := col.Get(id)
	if err != nil {
		t.Fatalf("Get(%q): %v", id, err)
	}
	var jsonBytes []byte
	if col.nativeJSON != nil {
		r, err := col.nativeJSON.Capture(col.name)
		if err != nil {
			t.Fatalf("Capture: %v", err)
		}
		defer func() { _ = r.Close() }()
		jsonBytes, err = templateV1StoredDocumentJSON(raw, r.templateResolver(func(uint64) error { return nil }))
		if err != nil {
			t.Fatalf("templateV1StoredDocumentJSON(%q): %v", id, err)
		}
	} else {
		snap := col.db.AcquireSnapshot()
		defer func() { _ = snap.Close() }()
		catalog, err := col.catalogForSnapshot(snap)
		if err != nil {
			t.Fatalf("catalogForSnapshot: %v", err)
		}
		opts := collectionOptionsWithTemplateV1Resolver(collectionOptions{documentFormat: DocumentFormatTemplateV1}, snap, catalog)
		if col.writeDomain != nil {
			runs, err := cloneBufferedTemplateV1Runs(col.writeDomain, col.name)
			if err != nil {
				t.Fatalf("cloneBufferedTemplateV1Runs: %v", err)
			}
			defer func() { resetCollectionTables(runs) }()
			if len(runs) > 0 {
				opts = collectionOptionsWithBufferedTemplateV1RunsResolver(opts, runs)
			}
		}
		jsonBytes, err = templateV1StoredDocumentJSON(raw, opts.templateResolver)
		if err != nil {
			t.Fatalf("templateV1StoredDocumentJSON(%q): %v", id, err)
		}
	}
	dec := json.NewDecoder(bytes.NewReader(jsonBytes))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		t.Fatalf("decode JSON %q: %v", jsonBytes, err)
	}
	return m
}

func TestTemplateV1PatchZeroAllocsIntoScratch(t *testing.T) {
	// Prepare a slotted TD1D document with 6 top-level fields and a 5-field nested slotted object.
	rawJSON := []byte(`{"_id":"u1","age":30,"active":true,"name":"alice","score":12.5,"meta":{"city":"nyc","clicks":10,"rank":3,"tier":"gold","verified":true}}`)
	enc := &TemplateV1Encoder{}
	encoded, err := enc.EncodeDocumentJSON(rawJSON)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	mem := &templateV1MemoryResolver{}
	storedDocs, _, _, resolver, err := prepareTemplateV1InsertDocuments([][]byte{encoded}, mem, false, false)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	current := storedDocs[0]
	origCopy := bytes.Clone(current)

	// Pre-sized destination buffer and reusable scratch.
	dst := make([]byte, 0, len(current)+256)
	var scratch TemplateV1PatchScratch

	// Warm up once to pre-size scratch slices.
	patches := []TemplateV1FieldPatch{
		PatchSetString("name", "alice-updated"),
		PatchIncInt64("age", 1),
		PatchIncFloat64("score", 2.5),
		PatchSetBool("active", false),
		PatchIncInt64("meta.clicks", 5),
		PatchSetString("meta.tier", "platinum"),
	}
	out, changed, stats, err := PatchTemplateV1StoredDocumentInto(dst[:0], current, patches, resolver, &scratch)
	if err != nil || !changed || stats.FastPathSpliced != 1 {
		t.Fatalf("warmup failed: changed=%v stats=%+v err=%v", changed, stats, err)
	}
	if !bytes.Equal(current, origCopy) {
		t.Fatal("PatchTemplateV1StoredDocumentInto mutated borrowed current slice")
	}
	dst = out

	// Assert 0 allocs/op on FastPathSpliced into pre-sized scratch.
	allocs := testing.AllocsPerRun(100, func() {
		var err error
		var ch bool
		var st TemplateV1PatchStats
		dst, ch, st, err = PatchTemplateV1StoredDocumentInto(dst[:0], current, patches, resolver, &scratch)
		if err != nil || !ch || st.FastPathSpliced != 1 {
			t.Fatalf("unexpected splice result: ch=%v st=%+v err=%v", ch, st, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("FastPathSpliced allocs/op = %.1f, want 0", allocs)
	}

	// Assert 0 allocs/op on UnchangedNoOp (identical $set + 0 $inc + missing $unset).
	noopPatches := []TemplateV1FieldPatch{
		PatchSetString("name", "alice"),
		PatchSetInt64("age", 30),
		PatchSetFloat64("score", 12.5),
		PatchIncInt64("age_missing_unset_check_skip", 0), // replaced below
	}
	noopPatches = []TemplateV1FieldPatch{
		PatchSetString("name", "alice"),
		PatchSetInt64("age", 30),
		PatchSetFloat64("score", 12.5),
		PatchSetBool("active", true),
		PatchUnset("nonexistent"),
		PatchUnset("meta.nonexistent"),
	}
	outNoop, chNoop, stNoop, err := PatchTemplateV1StoredDocumentInto(dst[:0], current, noopPatches, resolver, &scratch)
	if err != nil || chNoop || stNoop.UnchangedNoOp != 1 || !bytes.Equal(outNoop, current) {
		t.Fatalf("noop warmup failed: ch=%v st=%+v err=%v", chNoop, stNoop, err)
	}
	noopAllocs := testing.AllocsPerRun(100, func() {
		var err error
		var ch bool
		var st TemplateV1PatchStats
		_, ch, st, err = PatchTemplateV1StoredDocumentInto(dst[:0], current, noopPatches, resolver, &scratch)
		if err != nil || ch || st.UnchangedNoOp != 1 {
			t.Fatalf("unexpected noop result: ch=%v st=%+v err=%v", ch, st, err)
		}
	})
	if noopAllocs != 0 {
		t.Fatalf("UnchangedNoOp allocs/op = %.1f, want 0", noopAllocs)
	}
}

func TestTemplateV1PatchValidationFailClosed(t *testing.T) {
	rawJSON := []byte(`{"_id":"u1","age":30,"name":"alice","score":12.5,"maxint":9223372036854775807}`)
	enc := &TemplateV1Encoder{}
	encoded, err := enc.EncodeDocumentJSON(rawJSON)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	storedDocs, _, _, resolver, err := prepareTemplateV1InsertDocuments([][]byte{encoded}, &templateV1MemoryResolver{}, false, false)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	current := storedDocs[0]
	var scratch TemplateV1PatchScratch

	cases := []struct {
		name    string
		patches []TemplateV1FieldPatch
		wantErr error
	}{
		{name: "empty_path", patches: []TemplateV1FieldPatch{PatchSetInt64("", 1)}},
		{name: "empty_segment", patches: []TemplateV1FieldPatch{PatchSetInt64("a..b", 1)}},
		{name: "duplicate_path", patches: []TemplateV1FieldPatch{PatchSetInt64("age", 1), PatchSetInt64("age", 2)}},
		{name: "conflicting_prefix", patches: []TemplateV1FieldPatch{PatchSetInt64("a", 1), PatchSetInt64("a.b", 2)}},
		{name: "mutate_id", patches: []TemplateV1FieldPatch{PatchSetString("_id", "u2")}},
		{name: "mutate_nested_id", patches: []TemplateV1FieldPatch{PatchSetString("_id.sub", "u2")}},
		{name: "nan_set", patches: []TemplateV1FieldPatch{PatchSetFloat64("score", math.NaN())}},
		{name: "inf_set", patches: []TemplateV1FieldPatch{PatchSetFloat64("score", math.Inf(1))}},
		{name: "nan_inc", patches: []TemplateV1FieldPatch{PatchIncFloat64("score", math.NaN())}},
		{name: "inc_non_numeric", patches: []TemplateV1FieldPatch{PatchIncInt64("name", 1)}, wantErr: ErrTemplateV1PatchNonNumeric},
		{name: "inc_int64_overflow", patches: []TemplateV1FieldPatch{PatchIncInt64("maxint", 1)}},
		{name: "invalid_parent_set", patches: []TemplateV1FieldPatch{PatchSetString("name.sub", "x")}, wantErr: ErrTemplateV1PatchInvalidParent},
		{name: "invalid_parent_inc", patches: []TemplateV1FieldPatch{PatchIncInt64("age.sub", 1)}, wantErr: ErrTemplateV1PatchInvalidParent},
		{name: "invalid_raw_json", patches: []TemplateV1FieldPatch{PatchSetRawJSON("name", []byte("{bad"))}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, err := PatchTemplateV1StoredDocumentInto(nil, current, tc.patches, resolver, &scratch)
			if err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want errors.Is(_, %v)", err, tc.wantErr)
			}
		})
	}

	// Non-template-v1 collection must fail closed with ErrTemplateV1PatchRequiresTemplateV1.
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, t.TempDir())
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = cleanup() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "json_docs",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("create json collection: %v", err)
	}
	col, err := mgr.OpenCollection("json_docs")
	if err != nil {
		t.Fatalf("open json collection: %v", err)
	}
	_, _, _, err = col.UpdateTemplateV1Patch([]byte("1"), []TemplateV1FieldPatch{PatchSetInt64("age", 1)})
	if !errors.Is(err, ErrTemplateV1PatchRequiresTemplateV1) {
		t.Fatalf("non-template-v1 err = %v, want %v", err, ErrTemplateV1PatchRequiresTemplateV1)
	}
}

func TestTemplateV1PatchFastPathAndSchemaChanges(t *testing.T) {
	_, col, cleanup := openTestTemplateV1Collection(t, t.TempDir(), treedb.ProfileCommandWALRelaxed, nil)
	defer func() { _ = cleanup() }()

	enc := &TemplateV1Encoder{}
	// Doc 1 & Doc 2: slotted (>4 fields).
	doc1, err := enc.EncodeDocumentJSON([]byte(`{"_id":"d1","a":1,"b":"hello","c":2.5,"d":true,"e":"keep"}`))
	if err != nil {
		t.Fatalf("encode d1: %v", err)
	}
	doc2, err := enc.EncodeDocumentJSON([]byte(`{"_id":"d2","a":10,"b":"world","c":3.5,"d":false,"e":"stay"}`))
	if err != nil {
		t.Fatalf("encode d2: %v", err)
	}
	// Doc 3: legacy unslotted (<4 fields).
	doc3, err := enc.EncodeDocumentJSON([]byte(`{"_id":"d3","a":5,"b":"small"}`))
	if err != nil {
		t.Fatalf("encode d3: %v", err)
	}
	if _, err := col.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("d1"), []byte("d2"), []byte("d3")}, [][]byte{doc1, doc2, doc3}, enc); err != nil {
		t.Fatalf("insert: %v", err)
	}

	// 1. FastPathSpliced on d1 (including wide offset transition >65535 bytes!).
	bigStr := strings.Repeat("Z", 70000)
	matched, modified, stats, err := col.UpdateTemplateV1Patch([]byte("d1"), []TemplateV1FieldPatch{
		PatchSetString("b", bigStr),
		PatchIncInt64("a", 41),
		PatchSetNull("d"),
	})
	if err != nil || !matched || !modified || stats.FastPathSpliced != 1 {
		t.Fatalf("fast path wide splice: matched=%v modified=%v stats=%+v err=%v", matched, modified, stats, err)
	}
	m1 := decodeDocMap(t, col, []byte("d1"))
	if m1["a"] != json.Number("42") || m1["b"] != bigStr || m1["d"] != nil || m1["e"] != "keep" {
		t.Fatalf("unexpected d1 after wide splice: a=%v d=%v e=%v len(b)=%d", m1["a"], m1["d"], m1["e"], len(fmt.Sprint(m1["b"])))
	}

	// 2. Schema-change on d1: add new field, $inc missing field, nested $set creating intermediate objects, $unset existing field.
	matched, modified, stats, err = col.UpdateTemplateV1Patch([]byte("d1"), []TemplateV1FieldPatch{
		PatchSetString("added", "yes"),
		PatchIncInt64("counter", 7),
		PatchSetString("nested.deep.leaf", "ok"),
		PatchUnset("c"),
	})
	if err != nil || !matched || !modified || stats.NewTemplatePrepared != 1 {
		t.Fatalf("schema change d1: matched=%v modified=%v stats=%+v err=%v", matched, modified, stats, err)
	}
	m1 = decodeDocMap(t, col, []byte("d1"))
	if _, hasC := m1["c"]; hasC {
		t.Fatal("expected field c to be unset")
	}
	if m1["added"] != "yes" || m1["counter"] != json.Number("7") {
		t.Fatalf("unexpected d1 schema-change fields: %v", m1)
	}
	nested, ok := m1["nested"].(map[string]any)
	if !ok {
		t.Fatalf("expected nested object, got %T", m1["nested"])
	}
	deep, ok := nested["deep"].(map[string]any)
	if !ok || deep["leaf"] != "ok" {
		t.Fatalf("expected nested.deep.leaf=ok, got %v", nested)
	}

	// 3. Apply the EXACT same schema change to d2 -> should hit TemplateReusedWithoutJSON!
	matched, modified, stats, err = col.UpdateTemplateV1Patch([]byte("d2"), []TemplateV1FieldPatch{
		PatchSetString("added", "also"),
		PatchIncInt64("counter", 3),
		PatchSetString("nested.deep.leaf", "reused"),
		PatchUnset("c"),
	})
	if err != nil || !matched || !modified || stats.TemplateReusedWithoutJSON != 1 {
		t.Fatalf("expected TemplateReusedWithoutJSON on d2: matched=%v modified=%v stats=%+v err=%v", matched, modified, stats, err)
	}
	m2 := decodeDocMap(t, col, []byte("d2"))
	if m2["added"] != "also" || m2["counter"] != json.Number("3") {
		t.Fatalf("unexpected d2 after reuse: %v", m2)
	}

	// 4. Legacy unslotted TD1D (<4 fields) fallback + RawJSON object/array.
	matched, modified, stats, err = col.UpdateTemplateV1Patch([]byte("d3"), []TemplateV1FieldPatch{
		PatchIncInt64("a", 5),
		PatchSetRawJSON("tags", []byte(`["go","treedb"]`)),
	})
	if err != nil || !matched || !modified || stats.NewTemplatePrepared != 1 {
		t.Fatalf("unslotted d3 patch: matched=%v modified=%v stats=%+v err=%v", matched, modified, stats, err)
	}
	m3 := decodeDocMap(t, col, []byte("d3"))
	if m3["a"] != json.Number("10") || m3["b"] != "small" {
		t.Fatalf("unexpected d3: %v", m3)
	}
	tags, ok := m3["tags"].([]any)
	if !ok || len(tags) != 2 || tags[0] != "go" || tags[1] != "treedb" {
		t.Fatalf("unexpected d3 tags: %v", m3["tags"])
	}
}

func TestTemplateV1PatchCollectionBatchAndUniqueRollback(t *testing.T) {
	indexes := []IndexDefinition{
		{Name: "idx_email_unique", Field: "email", ValueType: IndexValueString, Unique: true},
		{Name: "idx_score", Field: "score", ValueType: IndexValueInt64},
	}
	_, col, cleanup := openTestTemplateV1Collection(t, t.TempDir(), treedb.ProfileCommandWALRelaxed, indexes)
	defer func() { _ = cleanup() }()

	enc := &TemplateV1Encoder{}
	d1, _ := enc.EncodeDocumentJSON([]byte(`{"_id":"1","email":"a@x.com","name":"A","score":10,"status":"ok"}`))
	d2, _ := enc.EncodeDocumentJSON([]byte(`{"_id":"2","email":"b@x.com","name":"B","score":20,"status":"ok"}`))
	if _, err := col.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("1"), []byte("2")}, [][]byte{d1, d2}, enc); err != nil {
		t.Fatalf("insert: %v", err)
	}

	// Missing doc ID returns matched=false, modified=false, err=nil.
	matched, modified, _, err := col.UpdateTemplateV1Patch([]byte("missing"), []TemplateV1FieldPatch{PatchSetInt64("score", 99)})
	if err != nil || matched || modified {
		t.Fatalf("missing doc: matched=%v modified=%v err=%v", matched, modified, err)
	}

	// Mixed batch: FastPathSpliced on "1", NewTemplatePrepared on "2", missing "3", duplicate "1".
	results, stats, err := col.UpdateTemplateV1PatchBatch([]TemplateV1PatchBatchItem{
		{DocumentID: []byte("1"), Patches: []TemplateV1FieldPatch{PatchIncInt64("score", 5)}},
		{DocumentID: []byte("2"), Patches: []TemplateV1FieldPatch{PatchSetString("extra", "v2")}},
		{DocumentID: []byte("3"), Patches: []TemplateV1FieldPatch{PatchSetInt64("score", 1)}},
		{DocumentID: []byte("1"), Patches: []TemplateV1FieldPatch{PatchIncInt64("score", 5)}},
	})
	if err != nil {
		t.Fatalf("mixed batch: %v", err)
	}
	if len(results) != 4 || !results[0].Modified || !results[1].Modified || results[2].Matched || !results[3].Modified {
		t.Fatalf("unexpected batch results: %+v", results)
	}
	if stats.FastPathSpliced != 2 || stats.NewTemplatePrepared != 1 {
		t.Fatalf("unexpected batch stats: %+v", stats)
	}
	if m1 := decodeDocMap(t, col, []byte("1")); m1["score"] != json.Number("20") {
		t.Fatalf("doc 1 score=%v want 20", m1["score"])
	}

	// Atomic unique-index rollback: batch updates doc "1" (valid) and doc "2" (duplicate email "a@x.com").
	_, _, err = col.UpdateTemplateV1PatchBatch([]TemplateV1PatchBatchItem{
		{DocumentID: []byte("1"), Patches: []TemplateV1FieldPatch{PatchSetInt64("score", 999)}},
		{DocumentID: []byte("2"), Patches: []TemplateV1FieldPatch{PatchSetString("email", "a@x.com")}},
	})
	if err == nil {
		t.Fatal("expected unique index violation error, got nil")
	}
	// Doc "1" must remain untouched (score == 20)!
	if m1 := decodeDocMap(t, col, []byte("1")); m1["score"] != json.Number("20") {
		t.Fatalf("unique rollback failed: doc 1 score=%v want 20", m1["score"])
	}
}

func TestTemplateV1PatchCommandWALRecovery(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if !d.CommandWALEnabled() {
		_ = cleanup()
		t.Fatal("expected CommandWALEnabled")
	}

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "docs",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
		Indexes: []IndexDefinition{{Name: "idx_score", Field: "score", ValueType: IndexValueInt64}},
	}); err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("open collection: %v", err)
	}

	enc := &TemplateV1Encoder{}
	d1, _ := enc.EncodeDocumentJSON([]byte(`{"_id":"k1","name":"alpha","score":10,"status":"init","tag":"t1"}`))
	d2, _ := enc.EncodeDocumentJSON([]byte(`{"_id":"k2","name":"beta","score":20,"status":"init","tag":"t2"}`))
	if _, err := col.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("k1"), []byte("k2")}, [][]byte{d1, d2}, enc); err != nil {
		t.Fatalf("insert: %v", err)
	}

	// Checkpoint initial insert so base state is persisted, then apply BOTH
	// FastPathSpliced (k1) AND NewTemplatePrepared (k2) WITHOUT checkpointing!
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}

	// 1. FastPathSpliced on k1 (uncheckpointed).
	_, mod1, st1, err := col.UpdateTemplateV1Patch([]byte("k1"), []TemplateV1FieldPatch{
		PatchSetString("status", "spliced"),
		PatchIncInt64("score", 5),
	})
	if err != nil || !mod1 || st1.FastPathSpliced != 1 {
		t.Fatalf("k1 fast path: mod=%v st=%+v err=%v", mod1, st1, err)
	}

	// 2. NewTemplatePrepared on k2 (uncheckpointed).
	_, mod2, st2, err := col.UpdateTemplateV1Patch([]byte("k2"), []TemplateV1FieldPatch{
		PatchSetString("brand_new_field", "wal_recovered"),
		PatchIncInt64("score", 15),
		PatchUnset("tag"),
	})
	if err != nil || !mod2 || st2.NewTemplatePrepared != 1 {
		t.Fatalf("k2 new template: mod=%v st=%+v err=%v", mod2, st2, err)
	}

	// Close without Checkpoint() and reopen to force uncheckpointed Command-WAL replay.
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := cleanup(); err != nil {
		t.Fatalf("cleanup: %v", err)
	}

	d2db, cleanup2, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer func() { _ = cleanup2() }()
	mgr2 := NewCollectionManager(d2db)
	defer func() { _ = mgr2.Close() }()
	col2, err := mgr2.OpenCollection("docs")
	if err != nil {
		t.Fatalf("reopen collection: %v", err)
	}

	m1 := decodeDocMap(t, col2, []byte("k1"))
	if m1["status"] != "spliced" || m1["score"] != json.Number("15") || m1["name"] != "alpha" {
		t.Fatalf("k1 after WAL recovery: %v", m1)
	}
	m2 := decodeDocMap(t, col2, []byte("k2"))
	if m2["brand_new_field"] != "wal_recovered" || m2["score"] != json.Number("35") {
		t.Fatalf("k2 after WAL recovery: %v", m2)
	}
	if _, hasTag := m2["tag"]; hasTag {
		t.Fatalf("k2 tag should remain unset after WAL recovery: %v", m2)
	}
}

func BenchmarkTemplateV1PatchVsFullReencode(b *testing.B) {
	// Wide document (24 fields + 4KB payload) to highlight byte-splice vs full JSON decode+re-encode.
	var sb strings.Builder
	sb.WriteString(`{"_id":"bench1","counter":100,"status":"open","payload":"`)
	sb.WriteString(strings.Repeat("x", 4096))
	sb.WriteString(`"`)
	for i := 0; i < 20; i++ {
		fmt.Fprintf(&sb, `,"field_%02d":"value_%02d_%s"`, i, i, strings.Repeat("a", 32))
	}
	sb.WriteString(`}`)
	rawJSON := []byte(sb.String())

	enc := &TemplateV1Encoder{}
	encoded, err := enc.EncodeDocumentJSON(rawJSON)
	if err != nil {
		b.Fatalf("encode: %v", err)
	}
	storedDocs, _, _, resolver, err := prepareTemplateV1InsertDocuments([][]byte{encoded}, &templateV1MemoryResolver{}, false, false)
	if err != nil {
		b.Fatalf("prepare: %v", err)
	}
	stored := storedDocs[0]

	patches := []TemplateV1FieldPatch{
		PatchIncInt64("counter", 1),
		PatchSetString("status", "closed"),
	}

	b.Run("SlottedByteSplice", func(b *testing.B) {
		dst := make([]byte, 0, len(stored)+128)
		var scratch TemplateV1PatchScratch
		var spliced int64
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var st TemplateV1PatchStats
			var err error
			dst, _, st, err = PatchTemplateV1StoredDocumentInto(dst[:0], stored, patches, resolver, &scratch)
			if err != nil {
				b.Fatal(err)
			}
			spliced += st.FastPathSpliced
		}
		b.ReportMetric(float64(spliced)/float64(b.N), "fast_spliced/op")
	})

	b.Run("FullDecodeModifyReencode", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			jsonBytes, err := templateV1StoredDocumentJSON(stored, resolver)
			if err != nil {
				b.Fatal(err)
			}
			var m map[string]any
			if err := json.Unmarshal(jsonBytes, &m); err != nil {
				b.Fatal(err)
			}
			m["counter"] = int64(m["counter"].(float64)) + 1
			m["status"] = "closed"
			nextJSON, err := json.Marshal(m)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := enc.EncodeDocumentJSON(nextJSON); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestTemplateV1PatchNativeCommandWALRecoveryMixedAndDuplicateID(t *testing.T) {
	if dir := os.Getenv("GOMAP_TEMPLATE_V1_PATCH_CRASH_DIR"); dir != "" {
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
		opts.MemtableMode = "cow_btree"
		opts.FlushThreshold = 1 << 30
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("child open db: %v", err)
		}
		d, err := owner.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("child native backend: %v", err)
		}
		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    "docs",
			Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
			Indexes: []IndexDefinition{{Name: "idx_score", Field: "score", ValueType: IndexValueInt64}},
		}); err != nil {
			t.Fatalf("child create collection: %v", err)
		}
		col, err := mgr.OpenCollection("docs")
		if err != nil {
			t.Fatalf("child open collection: %v", err)
		}
		enc := &TemplateV1Encoder{}
		makeDoc := func(id string, score int) []byte {
			raw, err := enc.EncodeDocumentJSON([]byte(fmt.Sprintf(`{"_id":%q,"name":"n_%s","score":%d,"status":"init","tag":"t0"}`, id, id, score)))
			if err != nil {
				t.Fatalf("encode %s: %v", id, err)
			}
			return raw
		}
		ids := [][]byte{[]byte("docA"), []byte("docB"), []byte("docC"), []byte("doc1"), []byte("doc2")}
		docs := [][]byte{makeDoc("docA", 10), makeDoc("docB", 20), makeDoc("docC", 30), makeDoc("doc1", 40), makeDoc("doc2", 50)}
		if _, err := col.InsertBatchWithTemplateV1Encoder(ids, docs, enc); err != nil {
			t.Fatalf("child insert: %v", err)
		}
		if err := owner.Checkpoint(); err != nil {
			t.Fatalf("child checkpoint: %v", err)
		}

		// Uncheckpointed native batch covering:
		// (a) FastPathSpliced on docA
		// (b) NewTemplatePrepared on docB
		// (c) duplicate docC: NewTemplatePrepared then FastPathSpliced
		// (d) doc1 introduces T1 -> doc2 reuses T1 -> doc1 changes schema to T2
		_, _, err = col.UpdateTemplateV1PatchBatch([]TemplateV1PatchBatchItem{
			{DocumentID: []byte("docA"), Patches: []TemplateV1FieldPatch{PatchSetString("status", "spliced"), PatchIncInt64("score", 5)}},
			{DocumentID: []byte("docB"), Patches: []TemplateV1FieldPatch{PatchSetString("b_extra", "vB"), PatchIncInt64("score", 7)}},
			{DocumentID: []byte("docC"), Patches: []TemplateV1FieldPatch{PatchSetString("c_extra", "vC"), PatchIncInt64("score", 1)}},
			{DocumentID: []byte("docC"), Patches: []TemplateV1FieldPatch{PatchSetString("status", "c_spliced"), PatchIncInt64("score", 9)}},
			{DocumentID: []byte("doc1"), Patches: []TemplateV1FieldPatch{PatchSetString("shared_t1", "from_doc1")}},
			{DocumentID: []byte("doc2"), Patches: []TemplateV1FieldPatch{PatchSetString("shared_t1", "from_doc2"), PatchIncInt64("score", 2)}},
			{DocumentID: []byte("doc1"), Patches: []TemplateV1FieldPatch{PatchSetString("only_t2", "vT2"), PatchUnset("tag")}},
		})
		if err != nil {
			t.Fatalf("child patch batch: %v", err)
		}
		// Simulate hard crash without Checkpoint() or Close().
		os.Exit(0)
	}

	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestTemplateV1PatchNativeCommandWALRecoveryMixedAndDuplicateID$")
	cmd.Env = append(os.Environ(), "GOMAP_TEMPLATE_V1_PATCH_CRASH_DIR="+dir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("crash child failed: %v\n%s", err, out)
	}

	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer func() { _ = owner.Close() }()
	d, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("reopen native backend: %v", err)
	}
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("reopen collection: %v", err)
	}

	mA := decodeDocMap(t, col, []byte("docA"))
	if mA["status"] != "spliced" || mA["score"] != json.Number("15") {
		t.Fatalf("docA after native WAL recovery: %v", mA)
	}
	mB := decodeDocMap(t, col, []byte("docB"))
	if mB["b_extra"] != "vB" || mB["score"] != json.Number("27") {
		t.Fatalf("docB after native WAL recovery: %v", mB)
	}
	mC := decodeDocMap(t, col, []byte("docC"))
	if mC["c_extra"] != "vC" || mC["status"] != "c_spliced" || mC["score"] != json.Number("40") {
		t.Fatalf("docC after native WAL recovery: %v", mC)
	}
	m1 := decodeDocMap(t, col, []byte("doc1"))
	if m1["shared_t1"] != "from_doc1" || m1["only_t2"] != "vT2" {
		t.Fatalf("doc1 after native WAL recovery: %v", m1)
	}
	if _, hasTag := m1["tag"]; hasTag {
		t.Fatalf("doc1 tag should be unset after recovery: %v", m1)
	}
	m2 := decodeDocMap(t, col, []byte("doc2"))
	if m2["shared_t1"] != "from_doc2" || m2["score"] != json.Number("52") {
		t.Fatalf("doc2 after native WAL recovery: %v", m2)
	}
}

func TestTemplateV1PatchLegacyDuplicateIDSchemaChangeThenSplice(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "docs",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}); err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("open collection: %v", err)
	}
	if col.nativeJSON != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatal("expected legacy collection (nativeJSON == nil)")
	}

	enc := &TemplateV1Encoder{}
	doc1, _ := enc.EncodeDocumentJSON([]byte(`{"_id":"k1","name":"alpha","score":10,"status":"init","tag":"t1"}`))
	if _, err := col.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("k1")}, [][]byte{doc1}, enc); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}

	// Same docID patched with schema change (TD1I+TD1H) followed by splice (TD1D) in one batch.
	results, stats, err := col.UpdateTemplateV1PatchBatch([]TemplateV1PatchBatchItem{
		{DocumentID: []byte("k1"), Patches: []TemplateV1FieldPatch{PatchSetString("extra", "added"), PatchIncInt64("score", 5)}},
		{DocumentID: []byte("k1"), Patches: []TemplateV1FieldPatch{PatchSetString("status", "spliced"), PatchIncInt64("score", 3)}},
	})
	if err != nil {
		t.Fatalf("legacy duplicate ID patch batch: %v", err)
	}
	if len(results) != 2 || !results[0].Modified || !results[1].Modified {
		t.Fatalf("unexpected results: %+v", results)
	}
	if stats.NewTemplatePrepared != 1 || stats.FastPathSpliced != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	m := decodeDocMap(t, col, []byte("k1"))
	if m["extra"] != "added" || m["status"] != "spliced" || m["score"] != json.Number("18") {
		t.Fatalf("k1 live after legacy duplicate ID batch: %v", m)
	}

	// Reopen without checkpoint to verify WAL recovery too.
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := cleanup(); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	d2, cleanup2, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer func() { _ = cleanup2() }()
	mgr2 := NewCollectionManager(d2)
	defer func() { _ = mgr2.Close() }()
	col2, err := mgr2.OpenCollection("docs")
	if err != nil {
		t.Fatalf("reopen collection: %v", err)
	}
	m2 := decodeDocMap(t, col2, []byte("k1"))
	if m2["extra"] != "added" || m2["status"] != "spliced" || m2["score"] != json.Number("18") {
		t.Fatalf("k1 after legacy WAL recovery: %v", m2)
	}
}

func TestTemplateV1PatchExactNumericEqualityAndZeroDeltaInc(t *testing.T) {
	enc := &TemplateV1Encoder{}
	raw, err := enc.EncodeDocumentJSON([]byte(`{"_id":"n1","big":9007199254740993,"frac":1.25,"a":1,"b":2,"c":3}`))
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	storedDocs, _, _, resolver, err := prepareTemplateV1InsertDocuments([][]byte{raw}, nil, false, false)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	stored := storedDocs[0]
	var scratch TemplateV1PatchScratch

	// 1. 9007199254740993 (2^53+1) vs float64(9007199254740992) must NOT be treated as equal.
	out, changed, _, err := PatchTemplateV1StoredDocumentInto(nil, stored, []TemplateV1FieldPatch{
		PatchSetFloat64("big", 9007199254740992.0),
	}, resolver, &scratch)
	if err != nil || !changed {
		t.Fatalf("set float64(2^53) over int64(2^53+1): changed=%v err=%v", changed, err)
	}

	// 2. float64(2^63) vs MaxInt64 (9223372036854775807) must NOT be treated as equal (no ARM64 saturation).
	out2, changed, _, err := PatchTemplateV1StoredDocumentInto(nil, out, []TemplateV1FieldPatch{
		PatchSetFloat64("big", 9223372036854775808.0),
	}, resolver, &scratch)
	if err != nil || !changed {
		t.Fatalf("set 2^63: changed=%v err=%v", changed, err)
	}
	_, changed, _, err = PatchTemplateV1StoredDocumentInto(nil, out2, []TemplateV1FieldPatch{
		PatchSetInt64("big", math.MaxInt64),
	}, resolver, &scratch)
	if err != nil || !changed {
		t.Fatalf("set MaxInt64 over float64(2^63): changed=%v err=%v", changed, err)
	}
	_, changed, _, err = PatchTemplateV1StoredDocumentInto(nil, out2, []TemplateV1FieldPatch{
		PatchSetJSONNumber("big", "9223372036854775807"),
	}, resolver, &scratch)
	if err != nil || !changed {
		t.Fatalf("set JSONNumber(MaxInt64) over float64(2^63): changed=%v err=%v", changed, err)
	}

	// 3. Zero-delta $inc(0.0) on 9007199254740993 must be a 0-alloc no-op and preserve exact value.
	dst := make([]byte, 0, len(stored)+64)
	patchesZeroFloat := []TemplateV1FieldPatch{PatchIncFloat64("big", 0.0)}
	allocs := testing.AllocsPerRun(50, func() {
		var ch bool
		var st TemplateV1PatchStats
		var perr error
		dst, ch, st, perr = PatchTemplateV1StoredDocumentInto(dst[:0], stored, patchesZeroFloat, resolver, &scratch)
		if perr != nil || ch || st.UnchangedNoOp != 1 {
			t.Fatalf("zero-delta float inc: changed=%v st=%+v err=%v", ch, st, perr)
		}
	})
	if allocs != 0 {
		t.Fatalf("zero-delta float inc allocs = %.1f, want 0", allocs)
	}

	// 4. Zero-delta $inc(0) on fractional JSON number must be a no-op.
	_, changed, st, err := PatchTemplateV1StoredDocumentInto(dst[:0], stored, []TemplateV1FieldPatch{
		PatchIncInt64("frac", 0),
	}, resolver, &scratch)
	if err != nil || changed || st.UnchangedNoOp != 1 {
		t.Fatalf("zero-delta int inc on fractional: changed=%v st=%+v err=%v", changed, st, err)
	}
}

func TestLegacyTemplateV1PatchConcurrentNewTemplates(t *testing.T) {
	col, cleanup := openLateMatCollection(t, DocumentFormatTemplateV1, false, nil)
	defer func() { _ = cleanup() }()

	var enc TemplateV1Encoder
	doc, err := enc.EncodeDocumentJSON([]byte(`{"_id":"shared","base":1}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := col.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("shared")}, [][]byte{doc}, &enc); err != nil {
		t.Fatal(err)
	}

	const perWorker = 20
	var wg sync.WaitGroup
	errs := make(chan error, 2*perWorker)
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				field := fmt.Sprintf("w%d_f%d", worker, i)
				_, _, patchErr := col.UpdateTemplateV1PatchBatch([]TemplateV1PatchBatchItem{
					{
						DocumentID: []byte("shared"),
						Patches:    []TemplateV1FieldPatch{PatchSetInt64(field, int64(i+1))},
					},
				})
				if patchErr != nil {
					errs <- fmt.Errorf("worker %d iter %d: %w", worker, i, patchErr)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}

	decoded := decodeDocMap(t, col, []byte("shared"))
	for w := 0; w < 2; w++ {
		for i := 0; i < perWorker; i++ {
			field := fmt.Sprintf("w%d_f%d", w, i)
			if _, ok := decoded[field]; !ok {
				t.Fatalf("missing field %q in final doc", field)
			}
		}
	}
}

func TestTemplateV1PatchMinMaxUint64ExactComparison(t *testing.T) {
	_, col, cleanup := openTestTemplateV1Collection(t, t.TempDir(), treedb.ProfileFast, nil)
	defer func() { _ = cleanup() }()

	enc := &TemplateV1Encoder{}
	d1, err := enc.EncodeDocumentJSON([]byte(`{"v":0}`))
	if err != nil {
		t.Fatalf("EncodeDocumentJSON: %v", err)
	}
	if _, err := col.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("u1")}, [][]byte{d1}, enc); err != nil {
		t.Fatalf("InsertBatchWithTemplateV1Encoder: %v", err)
	}
	// Seed native templateV1KindUint64 = MaxUint64.
	if _, mod, _, err := col.UpdateTemplateV1Patch([]byte("u1"), []TemplateV1FieldPatch{
		PatchSetUint64("v", math.MaxUint64),
	}); err != nil || !mod {
		t.Fatalf("PatchSetUint64(MaxUint64): mod=%v err=%v", mod, err)
	}

	// $min(MaxUint64, MaxUint64-1) must update to MaxUint64-1 (lossy float64 would treat them equal!).
	if _, mod, _, err := col.UpdateTemplateV1Patch([]byte("u1"), []TemplateV1FieldPatch{
		{Path: "v", Op: TemplateV1PatchMin, Value: TemplateV1PatchValue{Kind: TemplateV1PatchValueUint64, Uint64: math.MaxUint64 - 1}},
	}); err != nil || !mod {
		t.Fatalf("$min(MaxUint64, MaxUint64-1): mod=%v err=%v; want mod=true", mod, err)
	}
	getJSON := func(id []byte) string {
		t.Helper()
		raw, err := col.Get(id)
		if err != nil {
			t.Fatalf("Get(%q): %v", id, err)
		}
		if col.nativeJSON != nil {
			r, err := col.nativeJSON.Capture(col.name)
			if err != nil {
				t.Fatalf("Capture: %v", err)
			}
			defer func() { _ = r.Close() }()
			jb, err := templateV1StoredDocumentJSON(raw, r.templateResolver(func(uint64) error { return nil }))
			if err != nil {
				t.Fatalf("templateV1StoredDocumentJSON: %v", err)
			}
			return string(jb)
		}
		snap := col.db.AcquireSnapshot()
		defer func() { _ = snap.Close() }()
		catalog, err := col.catalogForSnapshot(snap)
		if err != nil {
			t.Fatalf("catalogForSnapshot: %v", err)
		}
		opts := collectionOptionsWithTemplateV1Resolver(collectionOptions{documentFormat: DocumentFormatTemplateV1}, snap, catalog)
		jb, err := templateV1StoredDocumentJSON(raw, opts.templateResolver)
		if err != nil {
			t.Fatalf("templateV1StoredDocumentJSON: %v", err)
		}
		return string(jb)
	}
	if gotJSON := getJSON([]byte("u1")); !strings.Contains(gotJSON, "18446744073709551614") {
		t.Fatalf("after $min want MaxUint64-1, got %s", gotJSON)
	}

	// $min(MaxUint64-1, MaxUint64) must be a no-op.
	if _, mod, _, err := col.UpdateTemplateV1Patch([]byte("u1"), []TemplateV1FieldPatch{
		{Path: "v", Op: TemplateV1PatchMin, Value: TemplateV1PatchValue{Kind: TemplateV1PatchValueUint64, Uint64: math.MaxUint64}},
	}); err != nil || mod {
		t.Fatalf("$min(MaxUint64-1, MaxUint64): mod=%v err=%v; want mod=false", mod, err)
	}

	// $max(MaxUint64-1, MaxUint64) must update back to MaxUint64.
	if _, mod, _, err := col.UpdateTemplateV1Patch([]byte("u1"), []TemplateV1FieldPatch{
		{Path: "v", Op: TemplateV1PatchMax, Value: TemplateV1PatchValue{Kind: TemplateV1PatchValueUint64, Uint64: math.MaxUint64}},
	}); err != nil || !mod {
		t.Fatalf("$max(MaxUint64-1, MaxUint64): mod=%v err=%v; want mod=true", mod, err)
	}
	if gotJSON := getJSON([]byte("u1")); !strings.Contains(gotJSON, "18446744073709551615") {
		t.Fatalf("after $max want MaxUint64, got %s", gotJSON)
	}

	// Set to MaxInt64+1 and compare against MaxInt64 (exact int64 vs uint64 boundary).
	const maxInt64Plus1 = uint64(math.MaxInt64) + 1
	if _, mod, _, err := col.UpdateTemplateV1Patch([]byte("u1"), []TemplateV1FieldPatch{
		PatchSetUint64("v", maxInt64Plus1),
	}); err != nil || !mod {
		t.Fatalf("PatchSetUint64(MaxInt64+1): mod=%v err=%v", mod, err)
	}
	// $max(MaxInt64+1, MaxInt64) must be no-op.
	if _, mod, _, err := col.UpdateTemplateV1Patch([]byte("u1"), []TemplateV1FieldPatch{
		{Path: "v", Op: TemplateV1PatchMax, Value: TemplateV1PatchValue{Kind: TemplateV1PatchValueInt64, Int64: math.MaxInt64}},
	}); err != nil || mod {
		t.Fatalf("$max(MaxInt64+1, MaxInt64): mod=%v err=%v; want mod=false", mod, err)
	}
	// $min(MaxInt64+1, MaxInt64) must update to MaxInt64.
	if _, mod, _, err := col.UpdateTemplateV1Patch([]byte("u1"), []TemplateV1FieldPatch{
		{Path: "v", Op: TemplateV1PatchMin, Value: TemplateV1PatchValue{Kind: TemplateV1PatchValueInt64, Int64: math.MaxInt64}},
	}); err != nil || !mod {
		t.Fatalf("$min(MaxInt64+1, MaxInt64): mod=%v err=%v; want mod=true", mod, err)
	}
	if gotJSON := getJSON([]byte("u1")); !strings.Contains(gotJSON, "9223372036854775807") {
		t.Fatalf("after $min(MaxInt64+1, MaxInt64) want MaxInt64, got %s", gotJSON)
	}
	// Now existing is int64(MaxInt64); $max(MaxInt64, MaxInt64+1) must update to MaxInt64+1.
	if _, mod, _, err := col.UpdateTemplateV1Patch([]byte("u1"), []TemplateV1FieldPatch{
		{Path: "v", Op: TemplateV1PatchMax, Value: TemplateV1PatchValue{Kind: TemplateV1PatchValueUint64, Uint64: maxInt64Plus1}},
	}); err != nil || !mod {
		t.Fatalf("$max(MaxInt64, MaxInt64+1): mod=%v err=%v; want mod=true", mod, err)
	}
	// Also test uint64 vs negative int64: $max(MaxInt64+1, -1) is no-op.
	if _, mod, _, err := col.UpdateTemplateV1Patch([]byte("u1"), []TemplateV1FieldPatch{
		{Path: "v", Op: TemplateV1PatchMax, Value: TemplateV1PatchValue{Kind: TemplateV1PatchValueInt64, Int64: -1}},
	}); err != nil || mod {
		t.Fatalf("$max(MaxInt64+1, -1): mod=%v err=%v; want mod=false", mod, err)
	}
	// Test $mul uint64 no-op when multiplying by 1.0 (exactUint64EqualsFloat64).
	if _, mod, _, err := col.UpdateTemplateV1Patch([]byte("u1"), []TemplateV1FieldPatch{
		PatchSetUint64("v", 42),
	}); err != nil || !mod {
		t.Fatalf("PatchSetUint64(42): mod=%v err=%v", mod, err)
	}
	if _, mod, _, err := col.UpdateTemplateV1Patch([]byte("u1"), []TemplateV1FieldPatch{
		{Path: "v", Op: TemplateV1PatchMul, Value: TemplateV1PatchValue{Kind: TemplateV1PatchValueFloat64, Float64: 1.0}},
	}); err != nil || mod {
		t.Fatalf("$mul(uint64(42), 1.0): mod=%v err=%v; want mod=false", mod, err)
	}

	// Exact compareFieldUint64Float64 edge cases.
	for _, tc := range []struct {
		u    uint64
		f    float64
		want int
	}{
		{0, -0.0, 0},
		{0, -1.0, 1},
		{0, 0.5, -1},
		{1, 0.5, 1},
		{math.MaxUint64, float64(math.MaxUint64), -1}, // float64(MaxUint64) rounds to 2^64
		{math.MaxUint64, 18446744073709549568.0, 1},   // 2^64 - 2048 < MaxUint64
		{18446744073709549568, 18446744073709549568.0, 0},
		{math.MaxUint64, math.Inf(1), -1},
		{0, math.NaN(), 1},
	} {
		if got := compareFieldUint64Float64(tc.u, tc.f); got != tc.want {
			t.Errorf("compareFieldUint64Float64(%d, %g) = %d, want %d", tc.u, tc.f, got, tc.want)
		}
	}
}

func TestTemplateV1PatchInt64Uint64JSONNumberAndMulIdentity(t *testing.T) {
	// 1. slotNumericEqual must treat 1 == 1.0 as no-op, and 1 != 1.0000000000000001 as distinct.
	var iSlot [9]byte
	iSlot[0] = templateV1KindInt64
	binary.LittleEndian.PutUint64(iSlot[1:], uint64(int64(1)))
	if !slotNumericEqual(iSlot[:], TemplateV1PatchValue{Kind: TemplateV1PatchValueJSONNumber, Str: "1.0"}) {
		t.Fatalf("expected int64(1) == JSONNumber(1.0)")
	}
	if slotNumericEqual(iSlot[:], TemplateV1PatchValue{Kind: TemplateV1PatchValueJSONNumber, Str: "1.0000000000000001"}) {
		t.Fatalf("expected int64(1) != JSONNumber(1.0000000000000001)")
	}

	var uSlot [9]byte
	uSlot[0] = templateV1KindUint64
	binary.LittleEndian.PutUint64(uSlot[1:], uint64(1))
	if !slotNumericEqual(uSlot[:], TemplateV1PatchValue{Kind: TemplateV1PatchValueJSONNumber, Str: "1.0"}) {
		t.Fatalf("expected uint64(1) == JSONNumber(1.0)")
	}
	if slotNumericEqual(uSlot[:], TemplateV1PatchValue{Kind: TemplateV1PatchValueJSONNumber, Str: "1.0000000000000001"}) {
		t.Fatalf("expected uint64(1) != JSONNumber(1.0000000000000001)")
	}

	// 2. Multiplying native int64/uint64 > 2^53 by 1.0 must be an exact no-op without float64 rounding.
	const bigInt int64 = 9007199254740993
	binary.LittleEndian.PutUint64(iSlot[1:], uint64(bigInt))
	out, modified, err := appendMulSlotValue(nil, iSlot[:], TemplateV1PatchValue{Kind: TemplateV1PatchValueFloat64, Float64: 1.0}, new([32]byte))
	if err != nil || modified || len(out) != 0 {
		t.Fatalf("int64(9007199254740993) * 1.0: out=%x modified=%v err=%v, want exact no-op", out, modified, err)
	}

	const bigUint uint64 = math.MaxUint64 - 1
	binary.LittleEndian.PutUint64(uSlot[1:], bigUint)
	out, modified, err = appendMulSlotValue(nil, uSlot[:], TemplateV1PatchValue{Kind: TemplateV1PatchValueFloat64, Float64: 1.0}, new([32]byte))
	if err != nil || modified || len(out) != 0 {
		t.Fatalf("uint64(MaxUint64-1) * 1.0: out=%x modified=%v err=%v, want exact no-op", out, modified, err)
	}

	// 3. Adversarial exponent, long-zero, boundary, and non-JSON syntax checks (zero-alloc O(N)).
	longOne := "1." + strings.Repeat("0", 300)
	intCases := []struct {
		raw    string
		want   int64
		wantOK bool
	}{
		{"0.0", 0, true},
		{"-0.0", 0, true},
		{"0e99999999", 0, true},
		{"-0.000e-99999999", 0, true},
		{"1e18", 1000000000000000000, true},
		{"-9223372036854775808.0", math.MinInt64, true},
		{"9223372036854775807.0", math.MaxInt64, true},
		{longOne, 1, true},
		{"1e1000000", 0, false},
		{"3e-1000000", 0, false},
		{"1e99999999", 0, false},
		{"18446744073709551615.0", 0, false},
		{"-9223372036854775809.0", 0, false},
		{"1.0000000000000001", 0, false},
		{"1/1", 0, false},
		{"010", 0, false},
		{"0x1", 0, false},
		{"+1", 0, false},
		{"1p10", 0, false},
	}
	for _, tc := range intCases {
		got, ok := exactJSONNumberInt64([]byte(tc.raw))
		if ok != tc.wantOK || (ok && got != tc.want) {
			t.Fatalf("exactJSONNumberInt64(%q) = (%d, %v), want (%d, %v)", tc.raw, got, ok, tc.want, tc.wantOK)
		}
	}
	uintCases := []struct {
		raw    string
		want   uint64
		wantOK bool
	}{
		{"0.0", 0, true},
		{"-0.0", 0, true},
		{"0e99999999", 0, true},
		{"18446744073709551615.0", math.MaxUint64, true},
		{longOne, 1, true},
		{"18446744073709551616.0", 0, false},
		{"-1.0", 0, false},
		{"1e1000000", 0, false},
		{"3e-1000000", 0, false},
		{"1/1", 0, false},
		{"010", 0, false},
	}
	for _, tc := range uintCases {
		got, ok := exactJSONNumberUint64([]byte(tc.raw))
		if ok != tc.wantOK || (ok && got != tc.want) {
			t.Fatalf("exactJSONNumberUint64(%q) = (%d, %v), want (%d, %v)", tc.raw, got, ok, tc.want, tc.wantOK)
		}
	}

	// 4. Reverse direction: existing JSON-number slot with fractional part vs int64/uint64 patch must NOT round to equal.
	makeJSONNumSlot := func(num string) []byte {
		b := []byte{templateV1KindJSONNumber}
		b = appendTemplateV1Uvarint(b, uint64(len(num)))
		return append(b, num...)
	}
	if slotNumericEqual(makeJSONNumSlot("9007199254740992.1"), TemplateV1PatchValue{Kind: TemplateV1PatchValueInt64, Int64: 9007199254740992}) {
		t.Fatalf("expected JSONNumber(9007199254740992.1) != int64(9007199254740992)")
	}
	if !slotNumericEqual(makeJSONNumSlot("9007199254740992.0"), TemplateV1PatchValue{Kind: TemplateV1PatchValueInt64, Int64: 9007199254740992}) {
		t.Fatalf("expected JSONNumber(9007199254740992.0) == int64(9007199254740992)")
	}
	if slotNumericEqual(makeJSONNumSlot("18446744073709551615.1"), TemplateV1PatchValue{Kind: TemplateV1PatchValueUint64, Uint64: math.MaxUint64}) {
		t.Fatalf("expected JSONNumber(18446744073709551615.1) != uint64(MaxUint64)")
	}
	if !slotNumericEqual(makeJSONNumSlot("18446744073709551615.0"), TemplateV1PatchValue{Kind: TemplateV1PatchValueUint64, Uint64: math.MaxUint64}) {
		t.Fatalf("expected JSONNumber(18446744073709551615.0) == uint64(MaxUint64)")
	}
}
