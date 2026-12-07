package collections

import (
	"errors"
	"fmt"
	"math"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/tidwall/gjson"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestRowFieldProjector_Contracts(t *testing.T) {
	var nilCol *Collection
	if _, err := nilCol.NewRowFieldProjector([]string{"a"}, RowFieldProjectorOptions{}); !errors.Is(err, errCollectionNil) {
		t.Fatalf("nil collection err=%v, want errCollectionNil", err)
	}
	nilDBCol := &Collection{name: "docs"}
	if _, err := nilDBCol.NewRowFieldProjector([]string{"a"}, RowFieldProjectorOptions{}); !errors.Is(err, errCollectionDBNil) {
		t.Fatalf("nil db err=%v, want errCollectionDBNil", err)
	}

	for _, native := range []bool{false, true} {
		name := "backend"
		if native {
			name = "native"
		}
		t.Run(name, func(t *testing.T) {
			owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), native, 64, DocumentFormatJSON, true)
			defer func() {
				_ = mgr.Close()
				_ = owner.Close()
			}()

			for _, badPath := range []string{"", ".a", "a.", "a..b"} {
				if _, err := col.NewRowFieldProjector([]string{badPath}, RowFieldProjectorOptions{}); err == nil {
					t.Fatalf("expected error for invalid path %q", badPath)
				}
			}

			proj, err := col.NewRowFieldProjector([]string{"a", "b"}, RowFieldProjectorOptions{})
			if err != nil {
				t.Fatalf("NewRowFieldProjector: %v", err)
			}
			// len(out) < len(paths) -> error.
			outShort := make([]ProjectedScalar, 1)
			if _, err := proj.Extract([]byte(`{"a":1,"b":2}`), outShort); err == nil {
				t.Fatalf("expected error when len(out) < len(paths)")
			}

			// Valid extract.
			out := make([]ProjectedScalar, 2)
			matched, err := proj.Extract([]byte(`{"a":1,"b":"hi"}`), out)
			if err != nil || !matched {
				t.Fatalf("Extract: matched=%v err=%v", matched, err)
			}
			if out[0].Kind != ProjectedScalarInt64 || out[0].Int64 != 1 {
				t.Fatalf("out[0]=%+v, want int64(1)", out[0])
			}
			if out[1].Kind != ProjectedScalarString || string(out[1].Bytes) != "hi" {
				t.Fatalf("out[1]=%+v, want string(hi)", out[1])
			}

			// Close is idempotent, Extract after Close returns ErrClosed.
			if err := proj.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if err := proj.Close(); err != nil {
				t.Fatalf("second Close: %v", err)
			}
			if _, err := proj.Extract([]byte(`{"a":1,"b":"hi"}`), out); !errors.Is(err, backenddb.ErrClosed) {
				t.Fatalf("Extract after Close: err=%v, want ErrClosed", err)
			}
		})
	}
}

func TestRowFieldProjector_FormatsParityAndEdgeCases(t *testing.T) {
	paths := []string{
		"kind",
		"time_us",
		"score",
		"flag_t",
		"flag_f",
		"nullable",
		"missing",
		"commit.collection",
		"commit.record.text",
		"commit.record.escaped",
		"commit",
		"tags",
		"kind", // duplicate path
		"nullable.nested",
		"flag_t.nested",
	}

	rawJSON := []byte(`{
		"did": "did:plc:abc123",
		"kind": "commit",
		"time_us": 1730000000123456,
		"score": -42.5,
		"flag_t": true,
		"flag_f": false,
		"nullable": null,
		"tags": ["a", "b"],
		"commit": {
			"collection": "app.bsky.feed.post",
			"operation": "create",
			"record": {
				"text": "line1\nline2\"quoted\"\\slash",
				"escaped": "emoji:\uD83D\uDE00\t\u0041"
			}
		}
	}`)

	encodeForFormat := func(t *testing.T, format DocumentFormat, jsonDoc []byte) []byte {
		t.Helper()
		switch format {
		case DocumentFormatJSON:
			return jsonDoc
		case DocumentFormatTemplateV1:
			enc, err := EncodeTemplateV1DocumentJSON(jsonDoc)
			if err != nil {
				t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
			}
			return enc
		case DocumentFormatBSON:
			var m bson.M
			if err := bson.UnmarshalExtJSON(jsonDoc, false, &m); err != nil {
				t.Fatalf("UnmarshalExtJSON: %v", err)
			}
			enc, err := bson.Marshal(m)
			if err != nil {
				t.Fatalf("bson.Marshal: %v", err)
			}
			return enc
		default:
			t.Fatalf("unexpected format %q", format)
			return nil
		}
	}

	checkResult := func(t *testing.T, label string, out []ProjectedScalar) {
		t.Helper()
		if out[0].Kind != ProjectedScalarString || string(out[0].Bytes) != "commit" {
			t.Fatalf("%s kind=%+v", label, out[0])
		}
		if out[1].Kind != ProjectedScalarInt64 || out[1].Int64 != 1730000000123456 {
			t.Fatalf("%s time_us=%+v", label, out[1])
		}
		if out[2].Kind != ProjectedScalarFloat64 || math.Abs(out[2].Float64-(-42.5)) > 1e-12 {
			t.Fatalf("%s score=%+v", label, out[2])
		}
		if out[3].Kind != ProjectedScalarBool || !out[3].Bool {
			t.Fatalf("%s flag_t=%+v", label, out[3])
		}
		if out[4].Kind != ProjectedScalarBool || out[4].Bool {
			t.Fatalf("%s flag_f=%+v", label, out[4])
		}
		if out[5].Kind != ProjectedScalarNull {
			t.Fatalf("%s nullable=%+v", label, out[5])
		}
		if out[6].Kind != ProjectedScalarMissing {
			t.Fatalf("%s missing=%+v", label, out[6])
		}
		if out[7].Kind != ProjectedScalarString || string(out[7].Bytes) != "app.bsky.feed.post" {
			t.Fatalf("%s commit.collection=%+v", label, out[7])
		}
		wantText := "line1\nline2\"quoted\"\\slash"
		if out[8].Kind != ProjectedScalarString || string(out[8].Bytes) != wantText {
			t.Fatalf("%s commit.record.text=%q (kind=%v), want %q", label, string(out[8].Bytes), out[8].Kind, wantText)
		}
		wantEscaped := "emoji:\U0001F600\tA"
		if out[9].Kind != ProjectedScalarString || string(out[9].Bytes) != wantEscaped {
			t.Fatalf("%s commit.record.escaped=%q (kind=%v), want %q", label, string(out[9].Bytes), out[9].Kind, wantEscaped)
		}
		if out[10].Kind != ProjectedScalarOther {
			t.Fatalf("%s commit=%+v, want Other", label, out[10])
		}
		if out[11].Kind != ProjectedScalarOther {
			t.Fatalf("%s tags=%+v, want Other", label, out[11])
		}
		if out[12].Kind != ProjectedScalarString || string(out[12].Bytes) != "commit" {
			t.Fatalf("%s duplicate kind=%+v", label, out[12])
		}
		if out[13].Kind != ProjectedScalarMissing {
			t.Fatalf("%s nullable.nested=%+v, want Missing", label, out[13])
		}
		if out[14].Kind != ProjectedScalarMissing {
			t.Fatalf("%s flag_t.nested=%+v, want Missing", label, out[14])
		}
	}

	for _, native := range []bool{false, true} {
		for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1, DocumentFormatBSON} {
			name := fmt.Sprintf("native=%v/format=%s", native, format)
			t.Run(name, func(t *testing.T) {
				dir := t.TempDir()
				owner, mgr, col := openBorrowedScanFixture(t, dir, native, 64, format, true)

				if _, err := col.Insert([]byte("doc-1"), encodeForFormat(t, format, rawJSON)); err != nil {
					t.Fatalf("insert: %v", err)
				}
				if err := owner.Checkpoint(); err != nil {
					t.Fatalf("checkpoint: %v", err)
				}

				runCheck := func(c *Collection, phase string) {
					t.Helper()
					proj, err := c.NewRowFieldProjector(paths, RowFieldProjectorOptions{
						// Non-matching needle must be a no-op on template-v1 and bson;
						// empty needles are ignored everywhere.
						RequiredRawJSONSubstrings: [][]byte{nil, {}, []byte("commit")},
					})
					if err != nil {
						t.Fatalf("%s NewRowFieldProjector: %v", phase, err)
					}
					defer func() { _ = proj.Close() }()

					out := make([]ProjectedScalar, len(paths))
					count := 0
					_, err = c.ScanBorrowedDocumentsFunc(10, func(rec BorrowedDocumentRecord) (bool, error) {
						matched, err := proj.Extract(rec.Document, out)
						if err != nil {
							return false, err
						}
						if !matched {
							return false, errors.New("expected matched=true")
						}
						checkResult(t, name+"/"+phase, out)
						count++
						return true, nil
					})
					if err != nil || count != 1 {
						t.Fatalf("%s scan count=%d err=%v", phase, count, err)
					}

					// On non-JSON formats, even a needle absent from the raw bytes must NOT reject.
					if format != DocumentFormatJSON {
						projNoOp, err := c.NewRowFieldProjector([]string{"kind"}, RowFieldProjectorOptions{
							RequiredRawJSONSubstrings: [][]byte{[]byte("DEFINITELY_NOT_IN_RAW_BYTES")},
						})
						if err != nil {
							t.Fatalf("%s projNoOp: %v", phase, err)
						}
						defer func() { _ = projNoOp.Close() }()
						one := make([]ProjectedScalar, 1)
						_, err = c.ScanBorrowedDocumentsFunc(10, func(rec BorrowedDocumentRecord) (bool, error) {
							matched, err := projNoOp.Extract(rec.Document, one)
							if err != nil || !matched || string(one[0].Bytes) != "commit" {
								return false, fmt.Errorf("non-json needle should be no-op: matched=%v val=%+v err=%v", matched, one[0], err)
							}
							return true, nil
						})
						if err != nil {
							t.Fatalf("%s non-json no-op check: %v", phase, err)
						}
					}
				}

				runCheck(col, "open")
				if err := mgr.Close(); err != nil {
					t.Fatalf("mgr close: %v", err)
				}
				if err := owner.Close(); err != nil {
					t.Fatalf("owner close: %v", err)
				}

				owner2, mgr2, col2 := openBorrowedScanFixture(t, dir, native, 64, format, false)
				defer func() {
					_ = mgr2.Close()
					_ = owner2.Close()
				}()
				runCheck(col2, "reopened")
			})
		}
	}
}

func TestRowFieldProjector_JSONRequiredSubstringsEscapeSafety(t *testing.T) {
	owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), false, 64, DocumentFormatJSON, true)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	proj, err := col.NewRowFieldProjector([]string{"kind", "commit.collection"}, RowFieldProjectorOptions{
		RequiredRawJSONSubstrings: [][]byte{{}, []byte("app.bsky.feed.post")},
	})
	if err != nil {
		t.Fatalf("NewRowFieldProjector: %v", err)
	}
	defer func() { _ = proj.Close() }()

	out := make([]ProjectedScalar, 2)

	// Plain doc without needle and without backslash -> fast-rejected (matched=false).
	matched, err := proj.Extract([]byte(`{"kind":"commit","commit":{"collection":"app.bsky.feed.like"}}`), out)
	if err != nil || matched {
		t.Fatalf("expected fast-reject: matched=%v err=%v", matched, err)
	}

	// Escaped doc where "app.bsky.feed.post" is written with \u0070 for p -> MUST NOT fast-reject!
	escapedDoc := []byte(`{"kind":"commit","commit":{"collection":"a\u0070p.bsky.feed.post"}}`)
	matched, err = proj.Extract(escapedDoc, out)
	if err != nil || !matched {
		t.Fatalf("escaped doc must not fast-reject: matched=%v err=%v", matched, err)
	}
	if out[1].Kind != ProjectedScalarString || string(out[1].Bytes) != "app.bsky.feed.post" {
		t.Fatalf("escaped doc extracted %+v, want app.bsky.feed.post", out[1])
	}
}

func TestRowFieldProjector_JSONNestedNonObjectMissingPaths(t *testing.T) {
	owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), false, 64, DocumentFormatJSON, true)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	cases := []struct {
		name  string
		paths []string
		doc   string
		check func(t *testing.T, out []ProjectedScalar)
	}{
		{
			name:  "single_nested_scalar_leaf",
			paths: []string{"a.b.c"},
			doc:   `{"a":{"b":1}}`,
			check: func(t *testing.T, out []ProjectedScalar) {
				if out[0].Kind != ProjectedScalarMissing {
					t.Fatalf("out[0]=%+v, want Missing", out[0])
				}
			},
		},
		{
			name:  "nested_scalar_with_sibling_and_parent_target",
			paths: []string{"a.b.c", "d"},
			doc:   `{"a":{"b":1,"x":2},"d":"ok"}`,
			check: func(t *testing.T, out []ProjectedScalar) {
				if out[0].Kind != ProjectedScalarMissing {
					t.Fatalf("out[0]=%+v, want Missing", out[0])
				}
				if out[1].Kind != ProjectedScalarString || string(out[1].Bytes) != "ok" {
					t.Fatalf("out[1]=%+v, want string(ok)", out[1])
				}
			},
		},
		{
			name:  "null_intermediate_with_parent_target",
			paths: []string{"a.b.c", "d"},
			doc:   `{"a":null,"d":"ok"}`,
			check: func(t *testing.T, out []ProjectedScalar) {
				if out[0].Kind != ProjectedScalarMissing {
					t.Fatalf("out[0]=%+v, want Missing", out[0])
				}
				if out[1].Kind != ProjectedScalarString || string(out[1].Bytes) != "ok" {
					t.Fatalf("out[1]=%+v, want string(ok)", out[1])
				}
			},
		},
		{
			name:  "prefix_and_missing_descendant_with_parent_target",
			paths: []string{"a.b", "a.b.c", "d"},
			doc:   `{"a":{"b":1,"x":2},"d":"ok"}`,
			check: func(t *testing.T, out []ProjectedScalar) {
				if out[0].Kind != ProjectedScalarInt64 || out[0].Int64 != 1 {
					t.Fatalf("out[0]=%+v, want int64(1)", out[0])
				}
				if out[1].Kind != ProjectedScalarMissing {
					t.Fatalf("out[1]=%+v, want Missing", out[1])
				}
				if out[2].Kind != ProjectedScalarString || string(out[2].Bytes) != "ok" {
					t.Fatalf("out[2]=%+v, want string(ok)", out[2])
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			proj, err := col.NewRowFieldProjector(tc.paths, RowFieldProjectorOptions{})
			if err != nil {
				t.Fatalf("NewRowFieldProjector: %v", err)
			}
			defer func() { _ = proj.Close() }()

			out := make([]ProjectedScalar, len(tc.paths))
			matched, err := proj.Extract([]byte(tc.doc), out)
			if err != nil || !matched {
				t.Fatalf("Extract(%s): matched=%v err=%v", tc.doc, matched, err)
			}
			tc.check(t, out)
		})
	}
}

func TestNativeTemplateCacheReuse(t *testing.T) {
	owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), true, 64, DocumentFormatTemplateV1, true)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	for i := 0; i < 20; i++ {
		raw := []byte(fmt.Sprintf(`{"did":"did:plc:%d","kind":"commit","time_us":%d,"commit":{"collection":"app.bsky.feed.post"}}`, i, 1730000000000000+i))
		enc, err := EncodeTemplateV1DocumentJSON(raw)
		if err != nil {
			t.Fatalf("encode %d: %v", i, err)
		}
		if _, err := col.Insert([]byte(fmt.Sprintf("doc-%03d", i)), enc); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}

	read, err := col.nativeJSON.Capture(col.name)
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	defer func() {
		if err := read.Close(); err != nil {
			t.Fatalf("read.Close: %v", err)
		}
	}()

	stored0, err := read.Get([]byte("doc-000"))
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	rootRef, err := parseTemplateV1StoredDocument(stored0)
	if err != nil {
		t.Fatalf("parseTemplateV1StoredDocument: %v", err)
	}
	tpl1, err := read.lookupTemplateV1(rootRef.templateID)
	if err != nil {
		t.Fatalf("lookupTemplateV1 first: %v", err)
	}
	tpl2, err := read.lookupTemplateV1(rootRef.templateID)
	if err != nil {
		t.Fatalf("lookupTemplateV1 second: %v", err)
	}
	if tpl1 != tpl2 {
		t.Fatalf("expected cached *templateV1Template pointer reuse across calls")
	}

	// Verify templateJSON also succeeds repeatedly via the cached resolver.
	for i := 0; i < 20; i++ {
		stored, err := read.Get([]byte(fmt.Sprintf("doc-%03d", i)))
		if err != nil {
			t.Fatalf("Get %d: %v", i, err)
		}
		js, err := read.templateJSON(stored)
		if err != nil {
			t.Fatalf("templateJSON %d: %v", i, err)
		}
		if gjson.GetBytes(js, "commit.collection").String() != "app.bsky.feed.post" {
			t.Fatalf("unexpected templateJSON output: %s", js)
		}
	}
}

func BenchmarkRowFieldProjector_JSON(b *testing.B) {
	owner, mgr, col := openBorrowedScanFixture(b, b.TempDir(), false, 64, DocumentFormatJSON, true)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()
	doc := []byte(`{"did":"did:plc:user000123","time_us":1730000000123456,"kind":"commit","commit":{"rev":"3l7xabc","operation":"create","collection":"app.bsky.feed.post","rkey":"3l7xdef","record":{"$type":"app.bsky.feed.post","createdAt":"2024-11-01T12:00:00Z","langs":["en"],"text":"hello bluesky world benchmarking row field projector"},"cid":"bafyreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku"}}`)
	paths := []string{"kind", "time_us", "commit.collection", "commit.operation"}

	b.Run("StoredDocumentJSON+gjson", func(b *testing.B) {
		mat, err := col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = mat.Close() }()
		b.ReportAllocs()
		b.ResetTimer()
		var sink int64
		for i := 0; i < b.N; i++ {
			js, err := mat.StoredDocumentJSON(doc)
			if err != nil {
				b.Fatal(err)
			}
			sink += int64(len(gjson.GetBytes(js, "kind").String()))
			sink += gjson.GetBytes(js, "time_us").Int()
			sink += int64(len(gjson.GetBytes(js, "commit.collection").String()))
			sink += int64(len(gjson.GetBytes(js, "commit.operation").String()))
		}
		if sink == 0 {
			b.Fatal("zero sink")
		}
	})

	b.Run("RowFieldProjector", func(b *testing.B) {
		proj, err := col.NewRowFieldProjector(paths, RowFieldProjectorOptions{})
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = proj.Close() }()
		out := make([]ProjectedScalar, len(paths))
		b.ReportAllocs()
		b.ResetTimer()
		var sink int64
		for i := 0; i < b.N; i++ {
			matched, err := proj.Extract(doc, out)
			if err != nil || !matched {
				b.Fatal(err)
			}
			sink += int64(len(out[0].Bytes)) + out[1].Int64 + int64(len(out[2].Bytes)) + int64(len(out[3].Bytes))
		}
		if sink == 0 {
			b.Fatal("zero sink")
		}
	})
}

func BenchmarkRowFieldProjector_TemplateV1(b *testing.B) {
	for _, native := range []bool{false, true} {
		mode := "backend"
		if native {
			mode = "native"
		}
		b.Run(mode, func(b *testing.B) {
			owner, mgr, col := openBorrowedScanFixture(b, b.TempDir(), native, 64, DocumentFormatTemplateV1, true)
			defer func() {
				_ = mgr.Close()
				_ = owner.Close()
			}()
			rawJSON := []byte(`{"did":"did:plc:user000123","time_us":1730000000123456,"kind":"commit","commit":{"rev":"3l7xabc","operation":"create","collection":"app.bsky.feed.post","rkey":"3l7xdef","record":{"$type":"app.bsky.feed.post","createdAt":"2024-11-01T12:00:00Z","langs":["en"],"text":"hello bluesky world benchmarking row field projector"},"cid":"bafyreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku"}}`)
			enc, err := EncodeTemplateV1DocumentJSON(rawJSON)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := col.Insert([]byte("doc-1"), enc); err != nil {
				b.Fatal(err)
			}
			if err := owner.Checkpoint(); err != nil {
				b.Fatal(err)
			}
			stored, err := col.Get([]byte("doc-1"))
			if err != nil || len(stored) == 0 {
				b.Fatalf("Get: len=%d err=%v", len(stored), err)
			}
			paths := []string{"kind", "time_us", "commit.collection", "commit.operation"}

			b.Run("StoredDocumentJSON+gjson", func(b *testing.B) {
				mat, err := col.NewStoredDocumentJSONMaterializer()
				if err != nil {
					b.Fatal(err)
				}
				defer func() { _ = mat.Close() }()
				b.ReportAllocs()
				b.ResetTimer()
				var sink int64
				for i := 0; i < b.N; i++ {
					js, err := mat.StoredDocumentJSON(stored)
					if err != nil {
						b.Fatal(err)
					}
					sink += int64(len(gjson.GetBytes(js, "kind").String()))
					sink += gjson.GetBytes(js, "time_us").Int()
					sink += int64(len(gjson.GetBytes(js, "commit.collection").String()))
					sink += int64(len(gjson.GetBytes(js, "commit.operation").String()))
				}
				if sink == 0 {
					b.Fatal("zero sink")
				}
			})

			b.Run("RowFieldProjector", func(b *testing.B) {
				proj, err := col.NewRowFieldProjector(paths, RowFieldProjectorOptions{})
				if err != nil {
					b.Fatal(err)
				}
				defer func() { _ = proj.Close() }()
				out := make([]ProjectedScalar, len(paths))
				// Warm template cache & compiled plan once.
				if _, err := proj.Extract(stored, out); err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				b.ResetTimer()
				var sink int64
				for i := 0; i < b.N; i++ {
					matched, err := proj.Extract(stored, out)
					if err != nil || !matched {
						b.Fatal(err)
					}
					sink += int64(len(out[0].Bytes)) + out[1].Int64 + int64(len(out[2].Bytes)) + int64(len(out[3].Bytes))
				}
				if sink == 0 {
					b.Fatal("zero sink")
				}
			})

			b.Run("RowFieldProjector_SkipNestedCommit", func(b *testing.B) {
				skipPaths := []string{"did", "kind", "time_us"}
				proj, err := col.NewRowFieldProjector(skipPaths, RowFieldProjectorOptions{})
				if err != nil {
					b.Fatal(err)
				}
				defer func() { _ = proj.Close() }()
				out := make([]ProjectedScalar, len(skipPaths))
				if _, err := proj.Extract(stored, out); err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				b.ResetTimer()
				var sink int64
				for i := 0; i < b.N; i++ {
					matched, err := proj.Extract(stored, out)
					if err != nil || !matched {
						b.Fatal(err)
					}
					sink += int64(len(out[0].Bytes)) + int64(len(out[1].Bytes)) + out[2].Int64
				}
				if sink == 0 {
					b.Fatal("zero sink")
				}
			})
		})
	}
}

func TestRowFieldProjectorSlottedSkipAvoidsNestedTemplateLookup(t *testing.T) {
	owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), false, 64, DocumentFormatTemplateV1, true)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()
	rawJSON := []byte(`{"did":"did:plc:user000123","time_us":1730000000123456,"kind":"commit","commit":{"rev":"3l7xabc","operation":"create","collection":"app.bsky.feed.post","rkey":"3l7xdef","record":{"$type":"app.bsky.feed.post","createdAt":"2024-11-01T12:00:00Z","langs":["en"],"text":"hello bluesky"},"cid":"bafyreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku"}}`)
	enc, err := EncodeTemplateV1DocumentJSON(rawJSON)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := col.Insert([]byte("doc-1"), enc); err != nil {
		t.Fatal(err)
	}
	stored, err := col.Get([]byte("doc-1"))
	if err != nil {
		t.Fatal(err)
	}

	proj, err := col.NewRowFieldProjector([]string{"did", "kind", "time_us"}, RowFieldProjectorOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = proj.Close() }()
	out := make([]ProjectedScalar, 3)
	matched, err := proj.Extract(stored, out)
	if err != nil || !matched {
		t.Fatalf("Extract: matched=%v err=%v", matched, err)
	}
	if string(out[0].Bytes) != "did:plc:user000123" || string(out[1].Bytes) != "commit" || out[2].Int64 != 1730000000123456 {
		t.Fatalf("unexpected projected values: %+v", out)
	}
	// Only the root template should have been looked up; nested commit/record templates were skipped in O(1).
	if got := len(proj.templateByID); got != 1 {
		t.Fatalf("templateByID len=%d want 1 (only root template looked up)", got)
	}
}

func TestRowFieldProjector_RowSchemaFastPath(t *testing.T) {
	for _, native := range []bool{false, true} {
		name := "backend"
		if native {
			name = "native"
		}
		t.Run(name, func(t *testing.T) {
			owner, mgr, _ := openBorrowedScanFixture(t, t.TempDir(), native, 64, DocumentFormatTemplateV1, true)
			defer func() {
				_ = mgr.Close()
				_ = owner.Close()
			}()

			schema := &RowSchema{
				OrderedPrimaryKeyIDs: true,
				Columns: []RowColumnDef{
					{Name: "id", Type: RowColInt64, PrimaryKey: true},
					{Name: "bucket", Type: RowColInt64},
					{Name: "payload", Type: RowColBytes},
					{Name: "note", Type: RowColString, Nullable: true},
				},
			}
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "row_fast",
				Options: CollectionOptions{
					Engine:         EngineRow,
					DocumentFormat: DocumentFormatTemplateV1,
					RowSchema:      schema,
				},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("row_fast")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			idBytes, err := EncodeRowPrimaryKeyID(schema.Columns[0], RowInt64(42))
			if err != nil {
				t.Fatalf("EncodeRowPrimaryKeyID: %v", err)
			}
			rows := [][]RowValue{{RowInt64(42), RowInt64(7), RowBytes([]byte("hello-bytes")), RowString("hi")}}
			if _, err := col.InsertRowBatch([][]byte{idBytes}, rows); err != nil {
				t.Fatalf("InsertRowBatch: %v", err)
			}
			stored, err := col.Get(idBytes)
			if err != nil {
				t.Fatalf("Get: %v", err)
			}

			// Warm RowSchema collection must take the zero-snapshot fast path.
			paths := []string{"id", "payload", "missing_col", "note", "id"}
			proj, err := col.NewRowFieldProjector(paths, RowFieldProjectorOptions{})
			if err != nil {
				t.Fatalf("NewRowFieldProjector: %v", err)
			}
			defer func() { _ = proj.Close() }()
			if proj.shared != nil {
				t.Fatalf("expected lazy nil shared template state on warm RowSchema fast path")
			}
			if proj.rowSchemaFastID == 0 || proj.rowSchemaFastPlan == nil {
				t.Fatalf("expected non-zero rowSchemaFastID and rowSchemaFastPlan")
			}

			out := make([]ProjectedScalar, len(paths))
			matched, err := proj.Extract(stored, out)
			if err != nil || !matched {
				t.Fatalf("Extract: matched=%v err=%v", matched, err)
			}
			if proj.shared != nil {
				t.Fatalf("expected shared template state to remain nil after fast-path Extract")
			}
			if out[0].Kind != ProjectedScalarInt64 || out[0].Int64 != 42 {
				t.Fatalf("out[0]=%+v, want int64(42)", out[0])
			}
			if out[1].Kind != ProjectedScalarBytes || string(out[1].Bytes) != "hello-bytes" {
				t.Fatalf("out[1]=%+v, want bytes(hello-bytes)", out[1])
			}
			if out[2].Kind != ProjectedScalarMissing {
				t.Fatalf("out[2]=%+v, want missing", out[2])
			}
			if out[3].Kind != ProjectedScalarString || string(out[3].Bytes) != "hi" {
				t.Fatalf("out[3]=%+v, want string(hi)", out[3])
			}
			if out[4].Kind != ProjectedScalarInt64 || out[4].Int64 != 42 {
				t.Fatalf("out[4]=%+v, want duplicate int64(42)", out[4])
			}

			// Clone on a lazy fast-path projector must also avoid snapshot capture.
			clone, err := proj.Clone()
			if err != nil {
				t.Fatalf("Clone: %v", err)
			}
			defer func() { _ = clone.Close() }()
			if clone.shared != nil {
				t.Fatalf("expected clone.shared == nil on lazy fast-path projector")
			}
			outClone := make([]ProjectedScalar, len(paths))
			if matched, err := clone.Extract(stored, outClone); err != nil || !matched {
				t.Fatalf("clone.Extract: matched=%v err=%v", matched, err)
			}
			if outClone[0].Int64 != 42 || string(outClone[1].Bytes) != "hello-bytes" || outClone[2].Kind != ProjectedScalarMissing {
				t.Fatalf("unexpected clone output: %+v", outClone)
			}

			// Simulate cold reopen (rowTemplateID == 0): first projector learns rowTemplateID,
			// second projector immediately hits the zero-snapshot fast path.
			col.rowTemplateID.Store(0)
			coldProj, err := col.NewRowFieldProjector(paths, RowFieldProjectorOptions{})
			if err != nil {
				t.Fatalf("cold NewRowFieldProjector: %v", err)
			}
			if _, err := coldProj.Extract(stored, out); err != nil {
				t.Fatalf("cold Extract: %v", err)
			}
			_ = coldProj.Close()
			if col.rowTemplateID.Load() == 0 {
				t.Fatalf("expected cold Extract to learn col.rowTemplateID")
			}
			warmAgain, err := col.NewRowFieldProjector(paths, RowFieldProjectorOptions{})
			if err != nil {
				t.Fatalf("warmAgain NewRowFieldProjector: %v", err)
			}
			defer func() { _ = warmAgain.Close() }()
			if warmAgain.shared != nil || warmAgain.rowSchemaFastID == 0 {
				t.Fatalf("expected warmAgain to hit zero-snapshot fast path after cold learn")
			}
		})
	}
}
