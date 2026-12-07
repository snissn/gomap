package collections

import (
	"fmt"
	"strings"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
)

func TestNativeBulkInsertHighIndexJSONAndTemplateV1BoundedAdmission(t *testing.T) {
	const (
		indexCount = 32
		batchDocs  = 512
	)

	indexes := make([]IndexDefinition, 0, indexCount)
	indexes = append(indexes,
		IndexDefinition{Name: "email_1", Field: "email", ValueType: IndexValueString, Unique: true},
		IndexDefinition{Name: "city_1", Field: "city", ValueType: IndexValueString},
		IndexDefinition{Name: "active_1", Field: "active", ValueType: IndexValueBool},
		IndexDefinition{Name: "age_1", Field: "age", ValueType: IndexValueInt64},
	)
	fieldNames := []string{"email", "city", "active", "age"}
	for k := 4; k < indexCount; k++ {
		field := fmt.Sprintf("idx_f%02d", k)
		fieldNames = append(fieldNames, field)
		indexes = append(indexes, IndexDefinition{
			Name:      field + "_1",
			Field:     field,
			ValueType: IndexValueString,
		})
	}

	makeJSONDoc := func(i int) []byte {
		var b strings.Builder
		b.Grow(1024)
		fmt.Fprintf(&b, `{"email":"user-%06d@example.com","city":"city-%02d","active":%t,"age":%d`, i, i%16, i%2 == 0, 20+(i%60))
		for k := 4; k < indexCount; k++ {
			fmt.Fprintf(&b, `,"idx_f%02d":"val-%02d-%04d"`, k, k, i%1000)
		}
		b.WriteByte('}')
		return []byte(b.String())
	}

	makeTemplateV1Doc := func(t *testing.T, enc *TemplateV1Encoder, i int) []byte {
		t.Helper()
		vals := make([]any, 0, len(fieldNames))
		vals = append(vals,
			fmt.Sprintf("user-%06d@example.com", i),
			fmt.Sprintf("city-%02d", i%16),
			i%2 == 0,
			int64(20+(i%60)),
		)
		for k := 4; k < indexCount; k++ {
			vals = append(vals, fmt.Sprintf("val-%02d-%04d", k, i%1000))
		}
		raw, err := enc.EncodeDocument(fieldNames, vals)
		if err != nil {
			t.Fatalf("EncodeDocument: %v", err)
		}
		return raw
	}

	for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1} {
		t.Run(string(format), func(t *testing.T) {
			opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, t.TempDir())
			opts.MemtableMode = "cow_btree"
			opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1

			owner, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("open treedb: %v", err)
			}
			defer func() {
				if err := owner.Close(); err != nil {
					t.Errorf("close treedb: %v", err)
				}
			}()

			backend, err := owner.NativeSemanticBackend()
			if err != nil {
				t.Fatalf("NativeSemanticBackend: %v", err)
			}
			mgr := NewCollectionManager(backend)
			defer func() {
				if err := mgr.Close(); err != nil {
					t.Errorf("close mgr: %v", err)
				}
			}()

			meta := &CollectionMeta{
				Name:    "docs",
				Options: CollectionOptions{DocumentFormat: format},
				Indexes: indexes,
			}
			if _, err := mgr.CreateCollection(meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("docs")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			var enc TemplateV1Encoder
			// Seed 1 document first so template-v1 learns its schema template.
			seedID := []byte("seed-0")
			var seedDoc []byte
			if format == DocumentFormatTemplateV1 {
				seedDoc = makeTemplateV1Doc(t, &enc, 0)
			} else {
				seedDoc = makeJSONDoc(0)
			}
			if _, err := col.InsertBatchFromWire([][]byte{seedID}, [][]byte{seedDoc}); err != nil {
				t.Fatalf("seed InsertBatchFromWire(%s): %v", format, err)
			}

			ids := make([][]byte, batchDocs)
			docs := make([][]byte, batchDocs)
			var oldUpfrontEncodedCap uint64
			for i := 0; i < batchDocs; i++ {
				docNum := i + 1
				ids[i] = []byte(fmt.Sprintf("doc-%06d", docNum))
				if format == DocumentFormatTemplateV1 {
					docs[i] = makeTemplateV1Doc(t, &enc, docNum)
				} else {
					docs[i] = makeJSONDoc(docNum)
				}
				capDoc, err := nativeJSONDocumentEncodedCapacity(docs[i], *meta)
				if err != nil {
					t.Fatalf("nativeJSONDocumentEncodedCapacity: %v", err)
				}
				oldUpfrontEncodedCap += uint64(capDoc)
			}

			// Verify preimage preparation succeeds via the dynamic encoder.admitBuf
			// path with retained charge far below the old upfront encoded capacity sum.
			pre, err := prepareNativeBulkInsertPreimage(col.nativeJSON, col.name, ids, docs, false, false)
			if err != nil {
				t.Fatalf("prepareNativeBulkInsertPreimage(%s): %v", format, err)
			}
			if pre == nil {
				t.Fatalf("prepareNativeBulkInsertPreimage(%s) returned nil preimage", format)
			}
			retainedCharge := pre.charge
			pre.Close()
			if retainedCharge >= oldUpfrontEncodedCap {
				t.Fatalf("preimage charge=%d >= old upfront encoded capacity=%d (expected bounded dynamic admitBuf)", retainedCharge, oldUpfrontEncodedCap)
			}

			if _, err := col.InsertBatchFromWire(ids, docs); err != nil {
				t.Fatalf("InsertBatchFromWire(%s): %v", format, err)
			}

			// Verify primary and secondary index lookups across sample documents.
			for _, i := range []int{1, batchDocs / 2, batchDocs} {
				gotIDs, err := col.FindByIndex("email_1", fmt.Sprintf("user-%06d@example.com", i))
				if err != nil || len(gotIDs) != 1 || string(gotIDs[0]) != fmt.Sprintf("doc-%06d", i) {
					t.Fatalf("FindByIndex email_1(%d) = %q, err=%v", i, gotIDs, err)
				}
				gotExtra, err := col.FindByIndex("idx_f31_1", fmt.Sprintf("val-31-%04d", i%1000))
				if err != nil || len(gotExtra) == 0 {
					t.Fatalf("FindByIndex idx_f31_1(%d) = %q, err=%v", i, gotExtra, err)
				}
			}
		})
	}
}
