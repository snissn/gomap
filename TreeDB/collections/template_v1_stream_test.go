package collections

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

// encodeTemplateV1DocumentJSONLegacy preserves the pre-streaming map[string]any
// reference implementation for differential parity tests and benchmarks.
func encodeTemplateV1DocumentJSONLegacy(raw []byte) ([]byte, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var decoded any
	if err := decoder.Decode(&decoded); err != nil {
		return nil, fmt.Errorf("collections: template-v1 JSON input: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			err = errors.New("trailing JSON value")
		}
		return nil, fmt.Errorf("collections: template-v1 JSON input: %w", err)
	}
	obj, ok := decoded.(map[string]any)
	if !ok {
		return nil, errors.New("collections: template-v1 JSON input must be an object")
	}
	return encodeTemplateV1ObjectMap(obj)
}

func encodeTemplateV1DocumentJSONLegacyWithEncoder(e *TemplateV1Encoder, raw []byte) ([]byte, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var decoded any
	if err := decoder.Decode(&decoded); err != nil {
		return nil, fmt.Errorf("collections: template-v1 JSON input: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			err = errors.New("trailing JSON value")
		}
		return nil, fmt.Errorf("collections: template-v1 JSON input: %w", err)
	}
	obj, ok := decoded.(map[string]any)
	if !ok {
		return nil, errors.New("collections: template-v1 JSON input must be an object")
	}
	var state templateV1BuildState
	root, err := state.encodeObject(obj)
	if err != nil {
		return nil, err
	}
	if e != nil {
		if stored, ok, err := e.encodeStoredDocumentWithLearnedTemplates(root, &state); ok || err != nil {
			return stored, err
		}
		return encodeTemplateV1RootWithRecords(root, &state, e.includeTemplateV1Record)
	}
	return encodeTemplateV1RootWithRecords(root, &state, nil)
}

func testBlueskyJetstreamJSON(i int) []byte {
	return []byte(fmt.Sprintf(
		`{"did":"did:plc:ewvi7nxzyoun6zhxrhs64oiz","time_us":%d,"kind":"commit","commit":{"rev":"3lb2k7x%06d","operation":"create","collection":"app.bsky.feed.post","rkey":"3lb2k7x%06d","record":{"$type":"app.bsky.feed.post","createdAt":"2024-11-16T18:22:10.123Z","langs":["en","ja"],"text":"Hello Bluesky! \uD83D\uDE00 line1\nline2 \"quoted\" \\path/to/file #%d","facets":[{"index":{"byteStart":6,"byteEnd":13},"features":[{"$type":"app.bsky.richtext.facet#tag","tag":"bluesky"}]}],"reply":{"parent":{"cid":"bafyreid%08d","uri":"at://did:plc:parent/app.bsky.feed.post/1"},"root":{"cid":"bafyreir%08d","uri":"at://did:plc:root/app.bsky.feed.post/0"}}},"cid":"bafyreic%08d"}}`,
		1731781330123456+i, i, i, i, i, i, i,
	))
}

func TestEncodeTemplateV1DocumentJSONStreamParity(t *testing.T) {
	// Build a wide object (>40 fields) to exercise non-insertion-sort path as well.
	var wideBuf bytes.Buffer
	wideBuf.WriteByte('{')
	for i := 45; i >= 0; i-- {
		if i < 45 {
			wideBuf.WriteByte(',')
		}
		fmt.Fprintf(&wideBuf, `"field_%03d":%d`, i, i*17-5)
	}
	wideBuf.WriteByte('}')

	// Build a large array (>128 elements) to exercise multi-byte uvarint count backpatching.
	var bigArrBuf bytes.Buffer
	bigArrBuf.WriteString(`{"items":[`)
	for i := 0; i < 200; i++ {
		if i > 0 {
			bigArrBuf.WriteByte(',')
		}
		fmt.Fprintf(&bigArrBuf, `{"idx":%d,"val":"v%d"}`, i, i)
	}
	bigArrBuf.WriteString(`]}`)

	cases := []struct {
		name string
		raw  []byte
	}{
		{name: "empty_object", raw: []byte(`{}`)},
		{name: "whitespace_empty", raw: []byte(" \t\r\n { \n\t } \r\n ")},
		{name: "already_sorted", raw: []byte(`{"a":1,"b":"two","c":true,"d":false,"e":null}`)},
		{name: "unsorted_scalars", raw: []byte(`{"z":null,"m":false,"a":true,"k":"hello","b":42}`)},
		{
			name: "numbers_exact_preservation",
			raw:  []byte(`{"zero":0,"neg_zero":-0,"int":-9223372036854775808,"big":999999999999999999999999999999,"float":3.1400,"exp_pos":1e+5,"exp_neg":2.5E-10,"exp_plain":1e5}`),
		},
		{
			name: "strings_and_escapes",
			raw:  []byte(`{"quote":"\"","slash":"\\\/","ctrl":"\b\f\n\r\t\u0000\u001f","ascii_u":"\u0041\u0061","utf8":"日本語 café 🚀"}`),
		},
		{
			name: "unicode_surrogates_values_and_keys",
			raw:  []byte(`{"\uD83D\uDE00":"pair:\uD83D\uDE00","lone_hi":"\uD83D","lone_lo":"\uDE00","hi_non_lo":"\uD83D\u0041","hi_hi_lo":"\uD83D\uD83D\uDE00","hi_end":"\uD83D"}`),
		},
		{
			name: "invalid_utf8_in_string",
			raw:  []byte("{\"bad\":\"a\xffb\xfe\x80c\"}"),
		},
		{
			name: "duplicate_keys_plain",
			raw:  []byte(`{"a":1,"b":2,"a":3}`),
		},
		{
			name: "duplicate_keys_escaped_last_wins",
			raw:  []byte(`{"a":1,"\u0061":2}`),
		},
		{
			name: "duplicate_keys_escaped_first_last_wins",
			raw:  []byte(`{"\u0061":1,"a":2}`),
		},
		{
			name: "duplicate_keys_multiple_and_unsorted",
			raw:  []byte(`{"c":10,"a":1,"b":2,"\u0061":3,"a":4,"\u0062":5}`),
		},
		{
			name: "duplicate_key_overwrites_nested_object",
			raw:  []byte(`{"a":{"only_in_overwritten":1},"\u0061":2,"b":3}`),
		},
		{
			name: "duplicate_key_replaces_scalar_with_nested_object",
			raw:  []byte(`{"a":1,"\u0061":{"nested_winner":true}}`),
		},
		{
			name: "duplicate_key_inside_nested_object",
			raw:  []byte(`{"outer":{"k":1,"\u006b":2,"m":3}}`),
		},
		{
			name: "duplicate_key_overwrites_nested_object_with_invalid_field_name",
			raw:  []byte(`{"a":{"bad\u0000key":1},"a":1}`),
		},
		{
			name: "duplicate_key_overwrites_nested_array_object_with_invalid_field_name",
			raw:  []byte(`{"a":[{"bad\u0000key":1}],"a":1}`),
		},
		{
			name: "duplicate_key_overwrites_deep_nested_object_with_invalid_field_name",
			raw:  []byte(`{"a":{"x":{"bad\u0000key":1}},"\u0061":1}`),
		},
		{
			name: "dot_and_timestamp_keys",
			raw:  []byte(`{"a.b":1,"a\u002eb2":2,"2024-11-21T16:31:48.241Z":"ts","nested":{"k.1":true,"k.2":false,"k.3":null,"k.4":"v"}}`),
		},
		{
			name: "nested_arrays_and_objects",
			raw:  []byte(`{"arr":[null,true,false,0,"s",[],{},[1,[2,{"x":3,"a":4}]]]}`),
		},
		{
			name: "bluesky_jetstream",
			raw:  testBlueskyJetstreamJSON(42),
		},
		{
			name: "wide_object_46_fields",
			raw:  wideBuf.Bytes(),
		},
		{
			name: "large_array_200_elements",
			raw:  bigArrBuf.Bytes(),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want, wantErr := encodeTemplateV1DocumentJSONLegacy(tc.raw)
			if wantErr != nil {
				t.Fatalf("legacy encoder failed unexpectedly: %v", wantErr)
			}
			got, gotErr := EncodeTemplateV1DocumentJSON(tc.raw)
			if gotErr != nil {
				t.Fatalf("stream encoder failed unexpectedly: %v", gotErr)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("encoded bytes mismatch:\ngot  (%d bytes): %x\nwant (%d bytes): %x", len(got), got, len(want), want)
			}
		})
	}
}

func TestEncodeTemplateV1DocumentJSONStreamMalformed(t *testing.T) {
	deepNesting := strings.Repeat(`{"a":`, 10005) + `1` + strings.Repeat(`}`, 10005)

	cases := []struct {
		name string
		raw  []byte
	}{
		{name: "empty", raw: []byte(``)},
		{name: "whitespace_only", raw: []byte(" \t\r\n ")},
		{name: "top_null", raw: []byte(`null`)},
		{name: "top_true", raw: []byte(`true`)},
		{name: "top_false", raw: []byte(`false`)},
		{name: "top_number", raw: []byte(`123`)},
		{name: "top_string", raw: []byte(`"hello"`)},
		{name: "top_array", raw: []byte(`[1,2,3]`)},
		{name: "trailing_object", raw: []byte(`{} {}`)},
		{name: "trailing_number", raw: []byte(`{"a":1} 2`)},
		{name: "trailing_null", raw: []byte(`{"a":1} null`)},
		{name: "trailing_comma_outside", raw: []byte(`{"a":1},`)},
		{name: "trailing_garbage", raw: []byte(`{"a":1}x`)},
		{name: "trailing_comma_object", raw: []byte(`{"a":1,}`)},
		{name: "trailing_comma_array", raw: []byte(`{"a":[1,]}`)},
		{name: "missing_colon", raw: []byte(`{"a"}`)},
		{name: "missing_value", raw: []byte(`{"a":}`)},
		{name: "missing_comma", raw: []byte(`{"a":1 "b":2}`)},
		{name: "non_string_key", raw: []byte(`{1:2}`)},
		{name: "unterminated_string", raw: []byte(`{"a":"abc`)},
		{name: "unterminated_object", raw: []byte(`{"a":1`)},
		{name: "unterminated_array", raw: []byte(`{"a":[1,2`)},
		{name: "invalid_escape_x", raw: []byte(`{"a":"\x41"}`)},
		{name: "invalid_escape_a", raw: []byte(`{"a":"\a"}`)},
		{name: "short_unicode_escape", raw: []byte(`{"a":"\u123"}`)},
		{name: "bad_hex_unicode_escape", raw: []byte(`{"a":"\u123G"}`)},
		{name: "trailing_backslash", raw: []byte(`{"a":"\"}`)},
		{name: "unescaped_newline_in_string", raw: []byte("{\"a\":\"line1\nline2\"}")},
		{name: "unescaped_nul_in_string", raw: []byte("{\"a\":\"x\x00y\"}")},
		{name: "leading_zero_number", raw: []byte(`{"a":01}`)},
		{name: "neg_leading_zero_number", raw: []byte(`{"a":-01}`)},
		{name: "leading_plus_number", raw: []byte(`{"a":+1}`)},
		{name: "leading_dot_number", raw: []byte(`{"a":.5}`)},
		{name: "trailing_dot_number", raw: []byte(`{"a":1.}`)},
		{name: "empty_exponent", raw: []byte(`{"a":1e}`)},
		{name: "empty_signed_exponent", raw: []byte(`{"a":1e+}`)},
		{name: "bare_minus", raw: []byte(`{"a":-}`)},
		{name: "nan_literal", raw: []byte(`{"a":NaN}`)},
		{name: "infinity_literal", raw: []byte(`{"a":Infinity}`)},
		{name: "number_trailing_alpha", raw: []byte(`{"a":123abc}`)},
		{name: "bad_true", raw: []byte(`{"a":tru}`)},
		{name: "bad_false", raw: []byte(`{"a":fals}`)},
		{name: "bad_null", raw: []byte(`{"a":nul}`)},
		{name: "upper_true", raw: []byte(`{"a":True}`)},
		{name: "empty_field_name", raw: []byte(`{"":1}`)},
		{name: "nul_in_field_name", raw: []byte(`{"a\u0000b":1}`)},
		{name: "non_ascii_key_followed_by_invalid_value_escape", raw: []byte(`{"é":"\q"}`)},
		{name: "non_ascii_key_followed_by_invalid_key_escape", raw: []byte(`{"é":1,"\q":2}`)},
		{name: "duplicate_key_winner_has_invalid_nested_field_name", raw: []byte(`{"a":1,"a":{"bad\u0000key":1}}`)},
		{name: "duplicate_key_winner_has_invalid_nested_array_field_name", raw: []byte(`{"a":1,"a":[{"bad\u0000key":1}]}`)},
		{name: "deep_nesting", raw: []byte(deepNesting)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, legacyErr := encodeTemplateV1DocumentJSONLegacy(tc.raw); legacyErr == nil {
				t.Fatalf("expected legacy encoder to reject %s, but it succeeded", tc.name)
			}
			if _, streamErr := EncodeTemplateV1DocumentJSON(tc.raw); streamErr == nil {
				t.Fatalf("expected stream encoder to reject %s, but it succeeded", tc.name)
			}
		})
	}
}

func TestTemplateV1EncoderEncodeDocumentJSON(t *testing.T) {
	d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "posts",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}); err != nil {
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("posts")
	if err != nil {
		t.Fatalf("open collection: %v", err)
	}

	var streamEnc TemplateV1Encoder
	var legacyEnc TemplateV1Encoder

	doc1Raw := testBlueskyJetstreamJSON(1)
	doc2Raw := testBlueskyJetstreamJSON(2)

	// 1. First doc on fresh encoder: emits TD1I + TD1H.
	got1, err := streamEnc.EncodeDocumentJSON(doc1Raw)
	if err != nil {
		t.Fatalf("stream EncodeDocumentJSON doc1: %v", err)
	}
	want1, err := encodeTemplateV1DocumentJSONLegacyWithEncoder(&legacyEnc, doc1Raw)
	if err != nil {
		t.Fatalf("legacy EncodeDocumentJSON doc1: %v", err)
	}
	if !hasTemplateV1Magic(got1, templateV1InputMagic) {
		t.Fatalf("expected doc1 to start with %q, got %q", templateV1InputMagic, got1[:min(4, len(got1))])
	}
	if !bytes.Equal(got1, want1) {
		t.Fatalf("doc1 mismatch vs legacy encoder")
	}

	// 2. Second doc with same shape before learning IDs: emits bare TD1H (no TD1I).
	got2, err := streamEnc.EncodeDocumentJSON(doc2Raw)
	if err != nil {
		t.Fatalf("stream EncodeDocumentJSON doc2: %v", err)
	}
	want2, err := encodeTemplateV1DocumentJSONLegacyWithEncoder(&legacyEnc, doc2Raw)
	if err != nil {
		t.Fatalf("legacy EncodeDocumentJSON doc2: %v", err)
	}
	if !hasTemplateV1Magic(got2, templateV1InsertDocumentMagic) {
		t.Fatalf("expected doc2 to start with %q, got %q", templateV1InsertDocumentMagic, got2[:min(4, len(got2))])
	}
	if !bytes.Equal(got2, want2) {
		t.Fatalf("doc2 mismatch vs legacy encoder")
	}

	// 3. Insert batch to learn template IDs.
	if _, err := col.InsertBatchWithTemplateV1Encoder(
		[][]byte{[]byte("d1"), []byte("d2")},
		[][]byte{got1, got2},
		&streamEnc,
	); err != nil {
		t.Fatalf("InsertBatchWithTemplateV1Encoder: %v", err)
	}
	// Mirror learned IDs into legacyEnc so we can compare TD1D output byte-for-byte.
	legacyEnc.ids = make(map[[32]byte]uint64, len(streamEnc.ids))
	for h, id := range streamEnc.ids {
		legacyEnc.ids[h] = id
	}

	// 4. Subsequent doc with learned shapes: emits TD1D directly in one pass.
	doc3Raw := testBlueskyJetstreamJSON(3)
	got3, err := streamEnc.EncodeDocumentJSON(doc3Raw)
	if err != nil {
		t.Fatalf("stream EncodeDocumentJSON doc3 (learned): %v", err)
	}
	want3, err := encodeTemplateV1DocumentJSONLegacyWithEncoder(&legacyEnc, doc3Raw)
	if err != nil {
		t.Fatalf("legacy EncodeDocumentJSON doc3 (learned): %v", err)
	}
	if !hasTemplateV1Magic(got3, templateV1StoredMagic) {
		t.Fatalf("expected learned doc3 to start with %q, got %q", templateV1StoredMagic, got3[:min(4, len(got3))])
	}
	if !bytes.Equal(got3, want3) {
		t.Fatalf("learned doc3 TD1D mismatch vs legacy encoder")
	}

	// Insert TD1D document and verify round-trip read.
	if _, err := col.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("d3")}, [][]byte{got3}, &streamEnc); err != nil {
		t.Fatalf("InsertBatchWithTemplateV1Encoder TD1D: %v", err)
	}
	readBack, err := col.Get([]byte("d3"))
	if err != nil {
		t.Fatalf("Get d3: %v", err)
	}
	if !bytes.Contains(readBack, []byte("did:plc:ewvi7nxzyoun6zhxrhs64oiz")) {
		t.Fatalf("unexpected readBack JSON: %s", string(readBack))
	}

	// 5. Partial learned: root shape known, nested shape unseen -> falls back to TD1I + TD1H.
	unseenNestedRaw := []byte(`{"did":"did:plc:x","time_us":1,"kind":"commit","commit":{"unseen_nested_field":true}}`)
	got4, err := streamEnc.EncodeDocumentJSON(unseenNestedRaw)
	if err != nil {
		t.Fatalf("stream EncodeDocumentJSON unseen nested: %v", err)
	}
	want4, err := encodeTemplateV1DocumentJSONLegacyWithEncoder(&legacyEnc, unseenNestedRaw)
	if err != nil {
		t.Fatalf("legacy EncodeDocumentJSON unseen nested: %v", err)
	}
	if !hasTemplateV1Magic(got4, templateV1InputMagic) {
		t.Fatalf("expected unseen nested doc to fall back to %q, got %q", templateV1InputMagic, got4[:min(4, len(got4))])
	}
	if !bytes.Equal(got4, want4) {
		t.Fatalf("unseen nested doc mismatch vs legacy encoder")
	}

	// 6. Duplicate key overwrites unseen nested object when root is learned -> still emits TD1D!
	dupOverwriteRaw := []byte(`{"did":"did:plc:x","time_us":1,"kind":"commit","commit":{"brand_new_unseen":1},"\u0063ommit":"scalar_wins"}`)
	got5, err := streamEnc.EncodeDocumentJSON(dupOverwriteRaw)
	if err != nil {
		t.Fatalf("stream EncodeDocumentJSON dup overwrite: %v", err)
	}
	want5, err := encodeTemplateV1DocumentJSONLegacyWithEncoder(&legacyEnc, dupOverwriteRaw)
	if err != nil {
		t.Fatalf("legacy EncodeDocumentJSON dup overwrite: %v", err)
	}
	if !hasTemplateV1Magic(got5, templateV1StoredMagic) {
		t.Fatalf("expected dup-overwritten unseen nested doc to emit %q, got %q", templateV1StoredMagic, got5[:min(4, len(got5))])
	}
	if !bytes.Equal(got5, want5) {
		t.Fatalf("dup-overwritten unseen nested doc mismatch vs legacy encoder")
	}

	// 6b. Duplicate key overwriting invalid nested field name on learned root still emits TD1D.
	dupInvalidNestedRaw := []byte(`{"did":"did:plc:x","time_us":1,"kind":"commit","commit":{"bad\u0000key":1},"commit":"scalar_wins"}`)
	got5b, err := streamEnc.EncodeDocumentJSON(dupInvalidNestedRaw)
	if err != nil {
		t.Fatalf("stream EncodeDocumentJSON dup invalid nested: %v", err)
	}
	want5b, err := encodeTemplateV1DocumentJSONLegacyWithEncoder(&legacyEnc, dupInvalidNestedRaw)
	if err != nil {
		t.Fatalf("legacy EncodeDocumentJSON dup invalid nested: %v", err)
	}
	if !hasTemplateV1Magic(got5b, templateV1StoredMagic) {
		t.Fatalf("expected dup-overwritten invalid nested doc to emit %q, got %q", templateV1StoredMagic, got5b[:min(4, len(got5b))])
	}
	if !bytes.Equal(got5b, want5b) {
		t.Fatalf("dup-overwritten invalid nested doc mismatch vs legacy encoder")
	}

	// 7. Malformed JSON (including invalid escapes after non-ASCII keys) must return clean error without panicking or polluting emitted set.
	for _, badRaw := range [][]byte{
		[]byte(`{"fresh_key_before_err":1, bad}`),
		[]byte(`{"é":"\q"}`),
		[]byte(`{"é":1,"\q":2}`),
	} {
		if _, err := streamEnc.EncodeDocumentJSON(badRaw); err == nil {
			t.Fatalf("expected malformed JSON error for %s", string(badRaw))
		}
	}

	// 8. Reset clears learned IDs, emitted set, and shape cache -> emits TD1I again.
	streamEnc.Reset()
	legacyEnc.Reset()
	got6, err := streamEnc.EncodeDocumentJSON(doc1Raw)
	if err != nil {
		t.Fatalf("stream EncodeDocumentJSON after Reset: %v", err)
	}
	want6, err := encodeTemplateV1DocumentJSONLegacyWithEncoder(&legacyEnc, doc1Raw)
	if err != nil {
		t.Fatalf("legacy EncodeDocumentJSON after Reset: %v", err)
	}
	if !hasTemplateV1Magic(got6, templateV1InputMagic) {
		t.Fatalf("expected post-Reset doc to start with %q, got %q", templateV1InputMagic, got6[:min(4, len(got6))])
	}
	if !bytes.Equal(got6, want6) {
		t.Fatalf("post-Reset doc mismatch vs legacy encoder")
	}

	// 9. Nil *TemplateV1Encoder matches EncodeTemplateV1DocumentJSON.
	var nilEnc *TemplateV1Encoder
	gotNil, err := nilEnc.EncodeDocumentJSON(doc1Raw)
	if err != nil {
		t.Fatalf("nil encoder EncodeDocumentJSON: %v", err)
	}
	wantNil, err := EncodeTemplateV1DocumentJSON(doc1Raw)
	if err != nil {
		t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
	}
	if !bytes.Equal(gotNil, wantNil) {
		t.Fatal("nil encoder output mismatch")
	}
}

func TestEncodeTemplateV1DocumentJSONCallerOwnedOutputAndPoolSafety(t *testing.T) {
	raw1 := testBlueskyJetstreamJSON(100)
	raw2 := testBlueskyJetstreamJSON(200)

	out1, err := EncodeTemplateV1DocumentJSON(raw1)
	if err != nil {
		t.Fatalf("encode raw1: %v", err)
	}
	orig1 := bytes.Clone(out1)

	out2, err := EncodeTemplateV1DocumentJSON(raw2)
	if err != nil {
		t.Fatalf("encode raw2: %v", err)
	}
	orig2 := bytes.Clone(out2)

	// Mutate out1 completely; must not affect out2 or subsequent encodings.
	for i := range out1 {
		out1[i] ^= 0xff
	}
	if !bytes.Equal(out2, orig2) {
		t.Fatal("mutating out1 corrupted out2 (aliased pooled buffer)")
	}
	out1Again, err := EncodeTemplateV1DocumentJSON(raw1)
	if err != nil {
		t.Fatalf("re-encode raw1: %v", err)
	}
	if !bytes.Equal(out1Again, orig1) {
		t.Fatal("mutating out1 corrupted subsequent encode of raw1")
	}

	// Concurrent stress test with mixed small and >256 KiB documents.
	largeVal := strings.Repeat("x", 300<<10)
	largeRaw := []byte(fmt.Sprintf(`{"big":%q,"n":1}`, largeVal))
	largeWant, err := encodeTemplateV1DocumentJSONLegacy(largeRaw)
	if err != nil {
		t.Fatalf("legacy large encode: %v", err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 64; i++ {
				if i == 0 && gid%2 == 0 {
					got, err := EncodeTemplateV1DocumentJSON(largeRaw)
					if err != nil {
						errs <- fmt.Errorf("goroutine %d large: %w", gid, err)
						return
					}
					if !bytes.Equal(got, largeWant) {
						errs <- fmt.Errorf("goroutine %d large mismatch", gid)
						return
					}
					continue
				}
				raw := testBlueskyJetstreamJSON(gid*1000 + i)
				got, err := EncodeTemplateV1DocumentJSON(raw)
				if err != nil {
					errs <- fmt.Errorf("goroutine %d iter %d: %w", gid, i, err)
					return
				}
				if len(got) == 0 || !hasTemplateV1Magic(got, templateV1InputMagic) {
					errs <- fmt.Errorf("goroutine %d iter %d bad magic", gid, i)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestTemplateV1EncoderCopyDoesNotLeakLearnedIDs(t *testing.T) {
	raw := []byte(`{"a":{"b":1}}`)

	rootRec, err := buildTemplateV1Record([]string{"a"})
	if err != nil {
		t.Fatalf("build root record: %v", err)
	}
	nestedRec, err := buildTemplateV1Record([]string{"b"})
	if err != nil {
		t.Fatalf("build nested record: %v", err)
	}

	var enc1 TemplateV1Encoder
	enc1.learnTemplateV1Templates(nil, []templateV1LearnedTemplate{
		{hash: rootRec.hash, id: 1},
		{hash: nestedRec.hash, id: 2},
	})
	doc1, err := enc1.EncodeDocumentJSON(raw)
	if err != nil {
		t.Fatalf("enc1 EncodeDocumentJSON: %v", err)
	}
	want1, err := encodeTemplateV1DocumentJSONLegacyWithEncoder(&enc1, raw)
	if err != nil {
		t.Fatalf("legacy enc1: %v", err)
	}
	if !bytes.Equal(doc1, want1) {
		t.Fatalf("enc1 TD1D mismatch")
	}

	// Copy enc1 (sharing the original shapeCache pointer) and rebind to different
	// learned IDs (including a multi-byte varint ID >= 128 on the nested object).
	enc2 := enc1
	enc2.ids = map[[32]byte]uint64{
		rootRec.hash:   10,
		nestedRec.hash: 300,
	}
	doc2, err := enc2.EncodeDocumentJSON(raw)
	if err != nil {
		t.Fatalf("enc2 EncodeDocumentJSON: %v", err)
	}
	want2, err := encodeTemplateV1DocumentJSONLegacyWithEncoder(&enc2, raw)
	if err != nil {
		t.Fatalf("legacy enc2: %v", err)
	}
	if !bytes.Equal(doc2, want2) {
		t.Fatalf("enc2 TD1D mismatch: copied encoder leaked enc1 learned IDs")
	}
	if bytes.Equal(doc1, doc2) {
		t.Fatalf("expected enc1 and enc2 to emit distinct TD1D IDs")
	}

	// Re-encoding on enc1 must still emit enc1's IDs.
	doc1Again, err := enc1.EncodeDocumentJSON(raw)
	if err != nil {
		t.Fatalf("enc1 re-encode: %v", err)
	}
	if !bytes.Equal(doc1Again, want1) {
		t.Fatalf("enc1 re-encode corrupted by enc2")
	}
}

func TestEncodeTemplateV1DocumentJSONDepthBoundary(t *testing.T) {
	// Exactly 10,000 nested objects (root + 9,999 nested) must succeed and match legacy.
	okObj := []byte(strings.Repeat(`{"a":`, 10000) + `1` + strings.Repeat(`}`, 10000))
	wantObj, err := encodeTemplateV1DocumentJSONLegacy(okObj)
	if err != nil {
		t.Fatalf("legacy 10000-depth object failed unexpectedly: %v", err)
	}
	gotObj, err := EncodeTemplateV1DocumentJSON(okObj)
	if err != nil {
		t.Fatalf("stream 10000-depth object failed unexpectedly: %v", err)
	}
	if !bytes.Equal(gotObj, wantObj) {
		t.Fatalf("10000-depth object mismatch vs legacy")
	}

	// 10,001 nested objects must be rejected by both legacy and stream.
	badObj := []byte(strings.Repeat(`{"a":`, 10001) + `1` + strings.Repeat(`}`, 10001))
	if _, err := encodeTemplateV1DocumentJSONLegacy(badObj); err == nil {
		t.Fatal("expected legacy to reject 10001-depth object")
	}
	if _, err := EncodeTemplateV1DocumentJSON(badObj); err == nil {
		t.Fatal("expected stream to reject 10001-depth object")
	}

	// Exactly 10,000 total containers (1 root object + 9,999 nested arrays) must succeed.
	okArr := []byte(`{"a":` + strings.Repeat(`[`, 9999) + `1` + strings.Repeat(`]`, 9999) + `}`)
	wantArr, err := encodeTemplateV1DocumentJSONLegacy(okArr)
	if err != nil {
		t.Fatalf("legacy 10000-depth array failed unexpectedly: %v", err)
	}
	gotArr, err := EncodeTemplateV1DocumentJSON(okArr)
	if err != nil {
		t.Fatalf("stream 10000-depth array failed unexpectedly: %v", err)
	}
	if !bytes.Equal(gotArr, wantArr) {
		t.Fatalf("10000-depth array mismatch vs legacy")
	}

	// 10,001 total containers (1 root object + 10,000 nested arrays) must be rejected.
	badArr := []byte(`{"a":` + strings.Repeat(`[`, 10000) + `1` + strings.Repeat(`]`, 10000) + `}`)
	if _, err := encodeTemplateV1DocumentJSONLegacy(badArr); err == nil {
		t.Fatal("expected legacy to reject 10001-depth array")
	}
	if _, err := EncodeTemplateV1DocumentJSON(badArr); err == nil {
		t.Fatal("expected stream to reject 10001-depth array")
	}
}

func TestEncodeTemplateV1DocumentJSONDeepNestedLargeString(t *testing.T) {
	const depth = 1500
	payload := strings.Repeat("z", 16<<10)
	raw := []byte(strings.Repeat(`{"a":`, depth) + `"` + payload + `"` + strings.Repeat(`}`, depth))

	want, err := encodeTemplateV1DocumentJSONLegacy(raw)
	if err != nil {
		t.Fatalf("legacy deep nested large string: %v", err)
	}
	got, err := EncodeTemplateV1DocumentJSON(raw)
	if err != nil {
		t.Fatalf("stream deep nested large string: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("deep nested large string mismatch vs legacy")
	}
}

var templateV1StreamBenchSink []byte

func BenchmarkEncodeTemplateV1DocumentJSON(b *testing.B) {
	const corpusSize = 64
	docs := make([][]byte, corpusSize)
	for i := 0; i < corpusSize; i++ {
		docs[i] = testBlueskyJetstreamJSON(i)
	}

	b.Run("Legacy", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(docs[0])))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, err := encodeTemplateV1DocumentJSONLegacy(docs[i&(corpusSize-1)])
			if err != nil {
				b.Fatalf("legacy encode: %v", err)
			}
			templateV1StreamBenchSink = out
		}
	})

	b.Run("Stream", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(docs[0])))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, err := EncodeTemplateV1DocumentJSON(docs[i&(corpusSize-1)])
			if err != nil {
				b.Fatalf("stream encode: %v", err)
			}
			templateV1StreamBenchSink = out
		}
	})

	b.Run("EncoderLearnedTD1D", func(b *testing.B) {
		var enc TemplateV1Encoder
		seed, err := enc.EncodeDocumentJSON(docs[0])
		if err != nil {
			b.Fatalf("seed encode: %v", err)
		}
		_, _, learned, _, err := prepareTemplateV1InsertDocuments([][]byte{seed}, nil, true, true)
		if err != nil {
			b.Fatalf("prepare seed: %v", err)
		}
		enc.learnTemplateV1Templates(nil, learned)

		// Verify TD1D fast path is active before timing.
		check, err := enc.EncodeDocumentJSON(docs[0])
		if err != nil {
			b.Fatalf("check learned encode: %v", err)
		}
		if !hasTemplateV1Magic(check, templateV1StoredMagic) {
			b.Fatalf("expected learned TD1D magic, got %q", check[:min(4, len(check))])
		}

		b.ReportAllocs()
		b.SetBytes(int64(len(docs[0])))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, err := enc.EncodeDocumentJSON(docs[i&(corpusSize-1)])
			if err != nil {
				b.Fatalf("encoder learned encode: %v", err)
			}
			templateV1StreamBenchSink = out
		}
	})
}
