package collections

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"strings"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestTemplateV1ArbitraryUTF8KeysAndDotRoundTrip(t *testing.T) {
	// Matches 10M Bluesky file_0002.json.gz row 1,011,782 timestamp key with literal dots,
	// plus backslashes and non-ASCII UTF-8 keys.
	rawJSON := []byte(`{
		"did": "did:plc:dotkeytest",
		"time_us": 1732206708241000,
		"kind": "commit",
		"meta": {
			"2024-11-21T16:31:48.241Z": "ts-value",
			"a.b.c": 42,
			"back\\slash": "bs-value",
			"emoji.🎉": true
		}
	}`)

	legacyEnc, err := encodeTemplateV1DocumentJSONLegacy(rawJSON)
	if err != nil {
		t.Fatalf("legacy encode failed: %v", err)
	}
	streamEnc, err := EncodeTemplateV1DocumentJSON(rawJSON)
	if err != nil {
		t.Fatalf("stream encode failed: %v", err)
	}
	if !bytes.Equal(legacyEnc, streamEnc) {
		t.Fatalf("legacy vs stream mismatch for literal-dot keys")
	}

	// NUL and empty keys must still be rejected.
	for _, bad := range [][]byte{
		[]byte(`{"":1}`),
		[]byte(`{"a\u0000b":1}`),
		[]byte(`{"ok":{"bad\u0000nested":1}}`),
	} {
		if _, err := EncodeTemplateV1DocumentJSON(bad); err == nil {
			t.Fatalf("expected error for invalid key in %s", string(bad))
		}
		if _, err := encodeTemplateV1DocumentJSONLegacy(bad); err == nil {
			t.Fatalf("expected legacy error for invalid key in %s", string(bad))
		}
	}

	// Round-trip through Collection + RowFieldProjector with escaped paths.
	d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "dotkeys",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
		},
	}); err != nil {
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("dotkeys")
	if err != nil {
		t.Fatalf("open collection: %v", err)
	}
	if _, err := col.Insert([]byte("k1"), streamEnc); err != nil {
		t.Fatalf("insert: %v", err)
	}

	stored, err := col.Get([]byte("k1"))
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("materializer: %v", err)
	}
	defer func() { _ = mat.Close() }()
	roundTripJSON, err := mat.StoredDocumentJSON(stored)
	if err != nil {
		t.Fatalf("materialize JSON: %v", err)
	}
	var gotObj map[string]any
	if err := json.Unmarshal(roundTripJSON, &gotObj); err != nil {
		t.Fatalf("unmarshal round-trip JSON: %v", err)
	}
	metaObj, ok := gotObj["meta"].(map[string]any)
	if !ok {
		t.Fatalf("expected meta object, got %T", gotObj["meta"])
	}
	if metaObj["2024-11-21T16:31:48.241Z"] != "ts-value" {
		t.Fatalf("meta timestamp=%v want ts-value", metaObj["2024-11-21T16:31:48.241Z"])
	}
	if metaObj[`back\slash`] != "bs-value" {
		t.Fatalf("meta backslash=%v want bs-value", metaObj[`back\slash`])
	}

	// Project via RowFieldProjector using backslash-escaped paths.
	paths := []string{
		`meta.2024-11-21T16:31:48\.241Z`,
		`meta.a\.b\.c`,
		`meta.back\\slash`,
		`meta.emoji\.🎉`,
		`did`,
	}
	proj, err := col.NewRowFieldProjector(paths, RowFieldProjectorOptions{})
	if err != nil {
		t.Fatalf("NewRowFieldProjector: %v", err)
	}
	defer func() { _ = proj.Close() }()
	out := make([]ProjectedScalar, len(paths))
	matched, err := proj.Extract(stored, out)
	if err != nil || !matched {
		t.Fatalf("Extract: matched=%v err=%v", matched, err)
	}
	if out[0].Kind != ProjectedScalarString || string(out[0].Bytes) != "ts-value" {
		t.Fatalf("slot 0=%+v want ts-value", out[0])
	}
	if out[1].Kind != ProjectedScalarInt64 || out[1].Int64 != 42 {
		t.Fatalf("slot 1=%+v want 42", out[1])
	}
	if out[2].Kind != ProjectedScalarString || string(out[2].Bytes) != "bs-value" {
		t.Fatalf("slot 2=%+v want bs-value", out[2])
	}
	if out[3].Kind != ProjectedScalarBool || !out[3].Bool {
		t.Fatalf("slot 3=%+v want true", out[3])
	}
	if out[4].Kind != ProjectedScalarString || string(out[4].Bytes) != "did:plc:dotkeytest" {
		t.Fatalf("slot 4=%+v want did:plc:dotkeytest", out[4])
	}
}

func TestProjSplitEscapedFieldPath(t *testing.T) {
	valid := []struct {
		in   string
		want []string
	}{
		{"a", []string{"a"}},
		{"a.b.c", []string{"a", "b", "c"}},
		{`meta.2024-11-21T16:31:48\.241Z`, []string{"meta", "2024-11-21T16:31:48.241Z"}},
		{`a\.b`, []string{"a.b"}},
		{`a\\b.c`, []string{`a\b`, "c"}},
		{`a\\.b`, []string{`a\`, "b"}},
		{`\.`, []string{"."}},
		{`\\`, []string{`\`}},
	}
	for _, tc := range valid {
		got, err := projSplitEscapedFieldPath(tc.in)
		if err != nil {
			t.Fatalf("projSplitEscapedFieldPath(%q) unexpected err: %v", tc.in, err)
		}
		if !equalStringSlices(got, tc.want) {
			t.Fatalf("projSplitEscapedFieldPath(%q)=%q want %q", tc.in, got, tc.want)
		}
	}

	invalid := []string{
		"",
		".a",
		"a.",
		"a..b",
		`a\`,
		`a\nb`,
		`a\.b.`,
		`.a\.b`,
	}
	for _, in := range invalid {
		if got, err := projSplitEscapedFieldPath(in); err == nil {
			t.Fatalf("projSplitEscapedFieldPath(%q) succeeded with %q, want error", in, got)
		}
	}
}

func TestRowFieldProjectorEscapedPathsJSONAndBSON(t *testing.T) {
	paths := []string{`meta.2024-11-21T16:31:48\.241Z`, `meta.back\\slash`}
	rawJSON := []byte(`{"meta":{"2024-11-21T16:31:48.241Z":"v1","back\\slash":"v2"}}`)

	d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)

	// JSON
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "jcol", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}); err != nil {
		t.Fatal(err)
	}
	jcol, err := mgr.OpenCollection("jcol")
	if err != nil {
		t.Fatal(err)
	}
	jp, err := jcol.NewRowFieldProjector(paths, RowFieldProjectorOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = jp.Close() }()
	out := make([]ProjectedScalar, len(paths))
	ok, err := jp.Extract(rawJSON, out)
	if err != nil || !ok || string(out[0].Bytes) != "v1" || string(out[1].Bytes) != "v2" {
		t.Fatalf("JSON escaped extract: ok=%v err=%v out=%+v", ok, err, out)
	}

	// BSON
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "bcol", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}}); err != nil {
		t.Fatal(err)
	}
	bcol, err := mgr.OpenCollection("bcol")
	if err != nil {
		t.Fatal(err)
	}
	bp, err := bcol.NewRowFieldProjector(paths, RowFieldProjectorOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bp.Close() }()
	bsonDoc, err := bson.Marshal(bson.D{
		{Key: "meta", Value: bson.D{
			{Key: "2024-11-21T16:31:48.241Z", Value: "v1"},
			{Key: `back\slash`, Value: "v2"},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	ok, err = bp.Extract(bsonDoc, out)
	if err != nil || !ok || string(out[0].Bytes) != "v1" || string(out[1].Bytes) != "v2" {
		t.Fatalf("BSON escaped extract: ok=%v err=%v out=%+v", ok, err, out)
	}
}

func TestTemplateV1SlottedEncodingAndWideOffsets(t *testing.T) {
	// 4+ fields at root and nested -> both slotted.
	// Nested small object (<4 fields) -> remains unslotted templateV1KindObject.
	bigVal := strings.Repeat("x", 70000) // forces uint32 wide offsets (>65535)
	rawJSON := []byte(`{
		"a": "alpha",
		"b": {"f1": 1, "f2": 2, "f3": 3, "f4": "` + bigVal + `"},
		"c": {"small1": "s1", "small2": "s2"},
		"d": "omega"
	}`)

	legacyEnc, err := encodeTemplateV1DocumentJSONLegacy(rawJSON)
	if err != nil {
		t.Fatalf("legacy encode: %v", err)
	}
	streamEnc, err := EncodeTemplateV1DocumentJSON(rawJSON)
	if err != nil {
		t.Fatalf("stream encode: %v", err)
	}
	if !bytes.Equal(legacyEnc, streamEnc) {
		t.Fatalf("TD1I/TD1H legacy vs stream mismatch on wide slotted doc")
	}

	prepared, _, _, resolver, err := prepareTemplateV1InsertDocuments([][]byte{streamEnc}, nil, false, true)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	stored := prepared[0]
	if !bytes.HasPrefix(stored, []byte(templateV1StoredMagic)) {
		t.Fatalf("stored magic mismatch")
	}
	if stored[4] != td1sSlottedRootSentinel {
		t.Fatalf("expected slotted root sentinel 0x00 at byte 4, got 0x%02x", stored[4])
	}

	root, err := parseTemplateV1StoredDocument(stored)
	if err != nil {
		t.Fatalf("parseTemplateV1StoredDocument: %v", err)
	}
	if !root.slotted || !root.wide {
		t.Fatalf("expected slotted=true wide=true, got slotted=%v wide=%v", root.slotted, root.wide)
	}

	// Verify nested "b" is templateV1KindSlottedObject and "c" is templateV1KindObject.
	bVal, found, err := templateV1ObjectFieldValue(root, "b", resolver)
	if err != nil || !found || len(bVal) == 0 || bVal[0] != templateV1KindSlottedObject {
		t.Fatalf("field b: found=%v err=%v tag=%v want %d", found, err, bVal[:min(1, len(bVal))], templateV1KindSlottedObject)
	}
	cVal, found, err := templateV1ObjectFieldValue(root, "c", resolver)
	if err != nil || !found || len(cVal) == 0 || cVal[0] != templateV1KindObject {
		t.Fatalf("field c: found=%v err=%v tag=%v want %d", found, err, cVal[:min(1, len(cVal))], templateV1KindObject)
	}

	// Verify td1sExtractEscapedPathValue on nested slotted wide object.
	f4Val, found, err := td1sExtractEscapedPathValue(root, "b.f4", resolver)
	if err != nil || !found {
		t.Fatalf("td1sExtractEscapedPathValue(b.f4): found=%v err=%v", found, err)
	}
	gotStr, ok, err := templateV1StringValue(f4Val)
	if err != nil || !ok || gotStr != bigVal {
		t.Fatalf("b.f4 mismatch: ok=%v err=%v len=%d want %d", ok, err, len(gotStr), len(bigVal))
	}

	// Verify validation passes.
	if err := validateTemplateV1PreparedDocuments([][]byte{stored}, resolver); err != nil {
		t.Fatalf("validateTemplateV1PreparedDocuments: %v", err)
	}
	if err := validateTemplateV1StoredDocumentTemplates(stored, resolver); err != nil {
		t.Fatalf("validateTemplateV1StoredDocumentTemplates: %v", err)
	}

	// Verify round-trip JSON decode.
	obj, err := templateV1StoredDocumentObject(stored, resolver)
	if err != nil {
		t.Fatalf("templateV1StoredDocumentObject: %v", err)
	}
	if obj["d"] != "omega" {
		t.Fatalf("obj[d]=%v want omega", obj["d"])
	}
}

func TestTemplateV1UnslottedBackwardCompatibility(t *testing.T) {
	// Construct a legacy unslotted TD1D with 4 fields (no 0x00 sentinel) and verify
	// reader, validator, decoder, and RowFieldProjector all handle it cleanly.
	d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "compat",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}); err != nil {
		t.Fatal(err)
	}
	col, err := mgr.OpenCollection("compat")
	if err != nil {
		t.Fatal(err)
	}

	// Insert a slotted doc first so the 4-field template ID=1 is registered.
	docJSON := []byte(`{"a":"v1","b":"v2","c":"v3","d":"v4"}`)
	enc, err := EncodeTemplateV1DocumentJSON(docJSON)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := col.Insert([]byte("k1"), enc); err != nil {
		t.Fatal(err)
	}
	stored, err := col.Get([]byte("k1"))
	if err != nil {
		t.Fatal(err)
	}
	root, err := parseTemplateV1StoredDocument(stored)
	if err != nil {
		t.Fatal(err)
	}
	if !root.slotted {
		t.Fatalf("expected stored doc to be slotted")
	}

	// Hand-craft legacy unslotted TD1D for the exact same root.templateID:
	unslotted := make([]byte, 0, 32)
	unslotted = append(unslotted, templateV1StoredMagic...)
	unslotted = appendTemplateV1Uvarint(unslotted, root.templateID)
	for _, s := range []string{"v1", "v2", "v3", "v4"} {
		unslotted = append(unslotted, templateV1KindString, byte(len(s)))
		unslotted = append(unslotted, s...)
	}

	parsedUnslotted, err := parseTemplateV1StoredDocument(unslotted)
	if err != nil {
		t.Fatalf("parse unslotted: %v", err)
	}
	if parsedUnslotted.slotted {
		t.Fatalf("expected slotted=false for legacy unslotted TD1D")
	}

	proj, err := col.NewRowFieldProjector([]string{"d", "a"}, RowFieldProjectorOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = proj.Close() }()
	out := make([]ProjectedScalar, 2)
	ok, err := proj.Extract(unslotted, out)
	if err != nil || !ok || string(out[0].Bytes) != "v4" || string(out[1].Bytes) != "v1" {
		t.Fatalf("project unslotted: ok=%v err=%v out=%+v", ok, err, out)
	}
}

func TestTemplateV1SlottedCorruptRejection(t *testing.T) {
	// Corrupt offset table (non-monotonic) and truncated bodyLen must fail cleanly.
	corrupt := make([]byte, 0, 32)
	corrupt = append(corrupt, templateV1StoredMagic...)
	corrupt = append(corrupt, td1sSlottedRootSentinel)
	corrupt = appendTemplateV1Uvarint(corrupt, 1) // rootID = 1
	// bodyLen = 10, wide = 0 -> meta = 20
	corrupt = appendTemplateV1Uvarint(corrupt, 20)
	// only 4 bytes instead of 10 -> truncated
	corrupt = append(corrupt, 1, 2, 3, 4)
	if _, err := parseTemplateV1StoredDocument(corrupt); err == nil {
		t.Fatalf("expected error for truncated slotted TD1D")
	}

	// Non-monotonic offsets inside td1sValidateOffsets
	var table [6]byte
	binary.LittleEndian.PutUint16(table[0:2], 5)
	binary.LittleEndian.PutUint16(table[2:4], 3) // backwards!
	binary.LittleEndian.PutUint16(table[4:6], 8)
	if err := td1sValidateOffsets(table[:], make([]byte, 10), false, 4); err == nil {
		t.Fatalf("expected error for non-monotonic offsets")
	}
}

func TestRowFieldProjectorUnicodeAwareAndAnySubstrings(t *testing.T) {
	d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "posts",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatal(err)
	}
	col, err := mgr.OpenCollection("posts")
	if err != nil {
		t.Fatal(err)
	}

	// 1. Safe ASCII needle rejects doc with \n/\t/\" when needle is absent (no \u in doc).
	pSafe, err := col.NewRowFieldProjector([]string{"kind"}, RowFieldProjectorOptions{
		RequiredRawJSONSubstrings: [][]byte{[]byte("app.bsky.feed.post")},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pSafe.Close() }()
	out := make([]ProjectedScalar, 1)

	docWithNewline := []byte(`{"kind":"commit","text":"hello\nworld\t\"quoted\"","collection":"app.bsky.feed.like"}`)
	matched, err := pSafe.Extract(docWithNewline, out)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if matched {
		t.Fatalf("expected fast-rejection for safe needle when doc only has \\n/\\t/\\\" and no \\u")
	}

	// 2. Same safe needle does NOT fast-reject when doc has \u escape.
	docWithUnicode := []byte(`{"kind":"commit","collection":"app.bsky.feed.\u0070ost"}`)
	matched, err = pSafe.Extract(docWithUnicode, out)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if !matched || string(out[0].Bytes) != "commit" {
		t.Fatalf("expected fallback parse when \\u is present: matched=%v out=%+v", matched, out)
	}

	// 3. Unsafe needle (contains /) keeps ' guard so \/ isnt falsely rejected.
	pUnsafe, err := col.NewRowFieldProjector([]string{"url"}, RowFieldProjectorOptions{
		RequiredRawJSONSubstrings: [][]byte{[]byte("a/b")},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pUnsafe.Close() }()
	docWithSlashEsc := []byte(`{"url":"a\/b"}`)
	matched, err = pUnsafe.Extract(docWithSlashEsc, out)
	if err != nil || !matched || string(out[0].Bytes) != "a/b" {
		t.Fatalf("expected unsafe needle to fall back on backslash: matched=%v err=%v out=%+v", matched, err, out)
	}

	// 4. Disjunctive RequiredAnyRawJSONSubstrings + Clone() preservation.
	pAny, err := col.NewRowFieldProjector([]string{"kind"}, RowFieldProjectorOptions{
		RequiredRawJSONSubstrings:    [][]byte{[]byte("commit")},
		RequiredAnyRawJSONSubstrings: [][]byte{nil, []byte(""), []byte("app.bsky.feed.post"), []byte("app.bsky.feed.repost")},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pAny.Close() }()
	pAnyClone, err := pAny.Clone()
	if err != nil {
		t.Fatalf("Clone: %v", err)
	}
	defer func() { _ = pAnyClone.Close() }()

	for _, p := range []*RowFieldProjector{pAny, pAnyClone} {
		// Matches second OR needle
		m, err := p.Extract([]byte(`{"kind":"commit","collection":"app.bsky.feed.repost"}`), out)
		if err != nil || !m {
			t.Fatalf("expected OR match: m=%v err=%v", m, err)
		}
		// Rejects when neither OR needle matches even with \n in text
		m, err = p.Extract([]byte(`{"kind":"commit","text":"line1\nline2","collection":"app.bsky.feed.like"}`), out)
		if err != nil || m {
			t.Fatalf("expected OR fast-reject with \\n: m=%v err=%v", m, err)
		}
		// Falls back when \u is present
		m, err = p.Extract([]byte(`{"kind":"commit","collection":"app.bsky.feed.\u0070ost"}`), out)
		if err != nil || !m {
			t.Fatalf("expected OR fallback with \\u: m=%v err=%v", m, err)
		}
	}
}

func TestTemplateV1SlottedCheckpointAndReopen(t *testing.T) {
	dir := t.TempDir()
	rawJSON := []byte(`{
		"did": "did:plc:reopen123",
		"time_us": 1732206708241000,
		"kind": "commit",
		"meta": {
			"2024-11-21T16:31:48.241Z": "ts-reopen",
			"a": 1,
			"b": 2,
			"c": 3
		}
	}`)
	enc, err := EncodeTemplateV1DocumentJSON(rawJSON)
	if err != nil {
		t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
	}

	// Write, checkpoint, and close.
	d1, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open db1: %v", err)
	}
	mgr1 := NewCollectionManager(d1)
	if _, err := mgr1.CreateCollection(&CollectionMeta{
		Name: "reopen_slotted",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
		},
	}); err != nil {
		_ = d1.Close()
		t.Fatalf("create collection: %v", err)
	}
	col1, err := mgr1.OpenCollection("reopen_slotted")
	if err != nil {
		_ = d1.Close()
		t.Fatalf("open collection1: %v", err)
	}
	if _, err := col1.Insert([]byte("doc-1"), enc); err != nil {
		_ = d1.Close()
		t.Fatalf("insert: %v", err)
	}
	if err := d1.Checkpoint(); err != nil {
		_ = d1.Close()
		t.Fatalf("checkpoint: %v", err)
	}
	if err := d1.Close(); err != nil {
		t.Fatalf("close db1: %v", err)
	}

	// Reopen fresh DB + Collection (fresh template resolver).
	d2, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("reopen db2: %v", err)
	}
	defer func() { _ = d2.Close() }()
	mgr2 := NewCollectionManager(d2)
	col2, err := mgr2.OpenCollection("reopen_slotted")
	if err != nil {
		t.Fatalf("reopen collection2: %v", err)
	}
	stored, err := col2.Get([]byte("doc-1"))
	if err != nil {
		t.Fatalf("Get after reopen: %v", err)
	}
	if len(stored) < 5 || !bytes.HasPrefix(stored, []byte(templateV1StoredMagic)) || stored[4] != td1sSlottedRootSentinel {
		t.Fatalf("expected slotted TD1D after reopen, got %x", stored[:min(8, len(stored))])
	}
	roundTripJSON, err := col2.StoredDocumentJSON(stored)
	if err != nil {
		t.Fatalf("StoredDocumentJSON after reopen: %v", err)
	}
	var obj map[string]any
	if err := json.Unmarshal(roundTripJSON, &obj); err != nil {
		t.Fatalf("unmarshal reopened JSON: %v", err)
	}
	meta, ok := obj["meta"].(map[string]any)
	if !ok || meta["2024-11-21T16:31:48.241Z"] != "ts-reopen" {
		t.Fatalf("unexpected reopened meta: %+v", obj["meta"])
	}

	// Verify RowFieldProjector with both escaped dot-key path and O(1) nested skip.
	paths := []string{"did", "time_us", `meta.2024-11-21T16:31:48\.241Z`, "meta.c"}
	proj, err := col2.NewRowFieldProjector(paths, RowFieldProjectorOptions{})
	if err != nil {
		t.Fatalf("NewRowFieldProjector after reopen: %v", err)
	}
	defer func() { _ = proj.Close() }()
	out := make([]ProjectedScalar, len(paths))
	matched, err := proj.Extract(stored, out)
	if err != nil || !matched {
		t.Fatalf("Extract after reopen: matched=%v err=%v", matched, err)
	}
	if string(out[0].Bytes) != "did:plc:reopen123" || out[1].Int64 != 1732206708241000 || string(out[2].Bytes) != "ts-reopen" || out[3].Int64 != 3 {
		t.Fatalf("unexpected reopened projected values: %+v", out)
	}
}
