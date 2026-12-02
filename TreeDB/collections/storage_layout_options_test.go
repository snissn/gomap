package collections

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func testStorageLayoutSampleColumns() []ColumnStoreColumn {
	return []ColumnStoreColumn{
		{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "time_us", Path: "meta.time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
	}
}

func testStorageLayoutSampleAggregates() []ColumnAggregateMetadata {
	return []ColumnAggregateMetadata{
		{
			Name: "count_commit",
			Kind: ColumnAggregateCount,
			Predicates: []ColumnPhysicalQueryPredicate{
				{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
			},
		},
	}
}

func TestStorageLayoutOptionsNormalizationAndValidation(t *testing.T) {
	cols := testStorageLayoutSampleColumns()
	sortKey := []ColumnSortKey{{Column: "row_id", Direction: ColumnSortAscending}}
	aggs := testStorageLayoutSampleAggregates()

	for _, tc := range []struct {
		name         string
		format       DocumentFormat
		wantEncoding ColumnRetainedPayloadEncoding
		wantFormat   DocumentFormat
	}{
		{name: "json_default", format: DocumentFormatDefault, wantEncoding: ColumnRetainedPayloadEncodingJSON, wantFormat: DocumentFormatJSON},
		{name: "json_explicit", format: DocumentFormatJSON, wantEncoding: ColumnRetainedPayloadEncodingJSON, wantFormat: DocumentFormatJSON},
		{name: "template_v1", format: DocumentFormatTemplateV1, wantEncoding: ColumnRetainedPayloadEncodingTemplateV1, wantFormat: DocumentFormatTemplateV1},
		{name: "bson", format: DocumentFormatBSON, wantEncoding: ColumnRetainedPayloadEncodingBSON, wantFormat: DocumentFormatBSON},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta := CollectionMeta{
				Name: "events",
				Options: CollectionOptions{
					DocumentFormat: tc.format,
					PrimaryLayout:  PrimaryLayoutRow,
					ColumnSidecars: &ProjectedColumnSidecarsConfig{
						Columns:           cols,
						SortKey:           sortKey,
						AggregateMetadata: aggs,
						ProfileSupport:    ColumnStoreProfileDurableOnly,
					},
				},
			}
			norm, err := normalizeCollectionMetaSyntax(meta)
			if err != nil {
				t.Fatalf("normalizeCollectionMetaSyntax: %v", err)
			}
			if norm.Options.ColumnSidecars != nil {
				t.Fatalf("expected ColumnSidecars cleared after normalization into ColumnStore, got %+v", norm.Options.ColumnSidecars)
			}
			cfg := norm.Options.ColumnStore
			if cfg == nil || !cfg.Enabled {
				t.Fatalf("expected enabled ColumnStore after normalization, got %+v", cfg)
			}
			if cfg.RetainedPayload != ColumnRetainedPayloadFull {
				t.Fatalf("RetainedPayload=%q, want %q", cfg.RetainedPayload, ColumnRetainedPayloadFull)
			}
			if cfg.RetainedPayloadEncoding != tc.wantEncoding {
				t.Fatalf("RetainedPayloadEncoding=%q, want %q", cfg.RetainedPayloadEncoding, tc.wantEncoding)
			}
			summary := storageLayoutSummaryForMeta(norm)
			if summary.PrimaryLayout != PrimaryLayoutRow ||
				summary.DocumentFormat != tc.wantFormat ||
				!summary.HasColumnSidecars ||
				summary.ColumnCount != len(cols) ||
				summary.AggregateMetadataCount != len(aggs) ||
				summary.RetainedPayloadPolicy != ColumnRetainedPayloadFull ||
				summary.RetainedPayloadEncoding != tc.wantEncoding {
				t.Fatalf("unexpected StorageLayoutSummary=%+v", summary)
			}

			// Re-normalizing persisted metadata must be idempotent.
			renorm, err := normalizeCollectionMetaSyntax(norm)
			if err != nil {
				t.Fatalf("re-normalizeCollectionMetaSyntax: %v", err)
			}
			if !collectionMetaValuesEqual(norm, renorm) {
				t.Fatalf("re-normalized meta drifted")
			}
		})
	}

	// Plain row-primary and shredded column-primary summaries.
	plainSummary := storageLayoutSummaryForMeta(CollectionMeta{Name: "plain"})
	if plainSummary.PrimaryLayout != PrimaryLayoutRow || plainSummary.HasColumnSidecars || plainSummary.DocumentFormat != DocumentFormatJSON {
		t.Fatalf("unexpected plain summary: %+v", plainSummary)
	}
	shreddedMeta, err := normalizeCollectionMetaSyntax(CollectionMeta{
		Name: "shredded",
		Options: CollectionOptions{
			PrimaryLayout: PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				Columns:         cols,
				RetainedPayload: ColumnRetainedPayloadNonColumn,
			},
		},
	})
	if err != nil {
		t.Fatalf("normalize shredded: %v", err)
	}
	shreddedSummary := storageLayoutSummaryForMeta(shreddedMeta)
	if shreddedSummary.PrimaryLayout != PrimaryLayoutColumnShredded || shreddedSummary.HasColumnSidecars || shreddedSummary.ColumnCount != len(cols) {
		t.Fatalf("unexpected shredded summary: %+v", shreddedSummary)
	}

	// Auto-defaulting empty RetainedPayloadEncoding on explicit ColumnStore with Full policy.
	for _, tc := range []struct {
		format       DocumentFormat
		wantEncoding ColumnRetainedPayloadEncoding
	}{
		{DocumentFormatJSON, ColumnRetainedPayloadEncodingJSON},
		{DocumentFormatTemplateV1, ColumnRetainedPayloadEncodingTemplateV1},
		{DocumentFormatBSON, ColumnRetainedPayloadEncodingBSON},
	} {
		norm, err := normalizeCollectionMetaSyntax(CollectionMeta{
			Name: "auto_enc",
			Options: CollectionOptions{
				DocumentFormat: tc.format,
				ColumnStore: &ColumnStoreConfig{
					Enabled:         true,
					Columns:         cols,
					RetainedPayload: ColumnRetainedPayloadFull,
				},
			},
		})
		if err != nil {
			t.Fatalf("auto-default encoding (%s): %v", tc.format, err)
		}
		if norm.Options.ColumnStore.RetainedPayloadEncoding != tc.wantEncoding {
			t.Fatalf("auto-default encoding (%s)=%q, want %q", tc.format, norm.Options.ColumnStore.RetainedPayloadEncoding, tc.wantEncoding)
		}
	}

	// Invalid / conflicting configurations must fail closed.
	invalidCases := []struct {
		name string
		meta CollectionMeta
		want string
	}{
		{
			name: "unsupported_primary_layout",
			meta: CollectionMeta{
				Name:    "bad",
				Options: CollectionOptions{PrimaryLayout: PrimaryStorageLayout("bogus")},
			},
			want: "unsupported primary_layout",
		},
		{
			name: "sidecars_with_column_shredded",
			meta: CollectionMeta{
				Name: "bad",
				Options: CollectionOptions{
					PrimaryLayout:  PrimaryLayoutColumnShredded,
					ColumnSidecars: &ProjectedColumnSidecarsConfig{Columns: cols},
				},
			},
			want: "column_sidecars cannot be combined",
		},
		{
			name: "sidecars_with_non_full_column_store",
			meta: CollectionMeta{
				Name: "bad",
				Options: CollectionOptions{
					ColumnSidecars: &ProjectedColumnSidecarsConfig{Columns: cols},
					ColumnStore: &ColumnStoreConfig{
						Enabled:         true,
						Columns:         cols,
						RetainedPayload: ColumnRetainedPayloadNonColumn,
					},
				},
			},
			want: "column_sidecars conflicts",
		},
		{
			name: "column_shredded_without_column_store",
			meta: CollectionMeta{
				Name:    "bad",
				Options: CollectionOptions{PrimaryLayout: PrimaryLayoutColumnShredded},
			},
			want: "column_shredded",
		},
		{
			name: "column_shredded_with_full_retained",
			meta: CollectionMeta{
				Name: "bad",
				Options: CollectionOptions{
					PrimaryLayout: PrimaryLayoutColumnShredded,
					ColumnStore: &ColumnStoreConfig{
						Enabled:         true,
						Columns:         cols,
						RetainedPayload: ColumnRetainedPayloadFull,
					},
				},
			},
			want: "column_shredded",
		},
		{
			name: "row_layout_with_non_column_store",
			meta: CollectionMeta{
				Name: "bad",
				Options: CollectionOptions{
					PrimaryLayout: PrimaryLayoutRow,
					ColumnStore: &ColumnStoreConfig{
						Enabled:         true,
						Columns:         cols,
						RetainedPayload: ColumnRetainedPayloadNonColumn,
					},
				},
			},
			want: "conflicts",
		},
		{
			name: "template_v1_mismatched_json_encoding",
			meta: CollectionMeta{
				Name: "bad",
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatTemplateV1,
					ColumnStore: &ColumnStoreConfig{
						Enabled:                 true,
						Columns:                 cols,
						RetainedPayload:         ColumnRetainedPayloadFull,
						RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
					},
				},
			},
			want: "requires encoding",
		},
		{
			name: "bson_mismatched_json_encoding",
			meta: CollectionMeta{
				Name: "bad",
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatBSON,
					ColumnStore: &ColumnStoreConfig{
						Enabled:                 true,
						Columns:                 cols,
						RetainedPayload:         ColumnRetainedPayloadFull,
						RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
					},
				},
			},
			want: "requires encoding",
		},
		{
			name: "json_mismatched_bson_encoding",
			meta: CollectionMeta{
				Name: "bad",
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatJSON,
					ColumnStore: &ColumnStoreConfig{
						Enabled:                 true,
						Columns:                 cols,
						RetainedPayload:         ColumnRetainedPayloadFull,
						RetainedPayloadEncoding: ColumnRetainedPayloadEncodingBSON,
					},
				},
			},
			want: "requires encoding",
		},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := normalizeCollectionMetaSyntax(tc.meta); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("normalizeCollectionMetaSyntax err=%v, want substring %q", err, tc.want)
			}
		})
	}
}

func makeStorageLayoutDoc(t *testing.T, format DocumentFormat, rowID int64, kind string, timeUS int64, extra string) []byte {
	t.Helper()
	switch format {
	case DocumentFormatJSON:
		return []byte(fmt.Sprintf(`{"row_id":%d,"kind":%q,"meta":{"time_us":%d},"extra":%q}`, rowID, kind, timeUS, extra))
	case DocumentFormatTemplateV1:
		raw := []byte(fmt.Sprintf(`{"row_id":%d,"kind":%q,"meta":{"time_us":%d},"extra":%q}`, rowID, kind, timeUS, extra))
		enc, err := EncodeTemplateV1DocumentJSON(raw)
		if err != nil {
			t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
		}
		return enc
	case DocumentFormatBSON:
		raw, err := bson.Marshal(bson.D{
			{Key: "row_id", Value: rowID},
			{Key: "kind", Value: kind},
			{Key: "meta", Value: bson.D{{Key: "time_us", Value: timeUS}}},
			{Key: "extra", Value: extra},
		})
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		return raw
	default:
		t.Fatalf("unsupported format %q", format)
		return nil
	}
}

func TestStorageLayoutColumnSidecarsInsertSecondaryIndexAndColumnQuery(t *testing.T) {
	cols := testStorageLayoutSampleColumns()
	sortKey := []ColumnSortKey{{Column: "row_id", Direction: ColumnSortAscending}}
	aggs := testStorageLayoutSampleAggregates()

	for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1, DocumentFormatBSON} {
		t.Run(string(format), func(t *testing.T) {
			dir := t.TempDir()
			enableColumnRetainedPlacementCommandWAL(t, dir)
			openOpts := backenddb.Options{
				Dir:        dir,
				Durability: backenddb.DurabilityDurable,
			}
			d, err := backenddb.Open(openOpts)
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			currentDB := d
			t.Cleanup(func() {
				if currentDB != nil {
					_ = currentDB.Close()
				}
			})
			mgr := NewCollectionManager(d)
			idxDef := IndexDefinition{Name: "by_kind", Field: "kind", ValueType: IndexValueString}
			if format == DocumentFormatBSON {
				idxDef = IndexDefinition{Name: "by_kind", Field: "kind", ValueType: IndexValueBSONOrderedV2}
			}
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "events",
				Options: CollectionOptions{
					DocumentFormat: format,
					PrimaryLayout:  PrimaryLayoutRow,
					ColumnSidecars: &ProjectedColumnSidecarsConfig{
						Columns:           cols,
						SortKey:           sortKey,
						AggregateMetadata: aggs,
					},
				},
				Indexes: []IndexDefinition{idxDef},
			}); err != nil {
				_ = d.Close()
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("events")
			if err != nil {
				_ = d.Close()
				t.Fatalf("OpenCollection: %v", err)
			}

			summary := col.StorageLayoutSummary()
			if summary.PrimaryLayout != PrimaryLayoutRow || !summary.HasColumnSidecars || summary.DocumentFormat != format || summary.ColumnCount != 3 || summary.AggregateMetadataCount != 1 {
				_ = d.Close()
				t.Fatalf("unexpected summary: %+v", summary)
			}

			const n = 20
			ids := make([][]byte, n)
			docs := make([][]byte, n)
			for i := 0; i < n; i++ {
				kind := "commit"
				if i%2 == 1 {
					kind = "identity"
				}
				ids[i] = []byte(fmt.Sprintf("ev-%04d", i))
				docs[i] = makeStorageLayoutDoc(t, format, int64(i), kind, int64(1000+i*10), fmt.Sprintf("extra-%04d", i))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				_ = d.Close()
				t.Fatalf("InsertBatch: %v", err)
			}
			extraID := []byte("ev-0099")
			extraDoc := makeStorageLayoutDoc(t, format, 99, "commit", 500, "extra-single")
			if _, err := col.Insert(extraID, extraDoc); err != nil {
				_ = d.Close()
				t.Fatalf("Insert: %v", err)
			}
			if err := col.Flush(); err != nil {
				_ = d.Close()
				t.Fatalf("Flush: %v", err)
			}

			const wantCommitCount = 11
			const wantMinCommitTime int64 = 500

			verify := func(target *Collection, label string) {
				// 1. Primary Get returns full primary row directly (JSON / TD1D / BSON).
				got, err := target.Get(extraID)
				if err != nil || got == nil {
					t.Fatalf("%s Get(ev-0099)=(%v,%v)", label, got, err)
				}
				switch format {
				case DocumentFormatJSON:
					if !bytes.Equal(got, extraDoc) {
						t.Fatalf("%s Get(ev-0099)=%q, want %q", label, got, extraDoc)
					}
				case DocumentFormatTemplateV1:
					if len(got) < 4 || string(got[:4]) != "TD1D" {
						t.Fatalf("%s Get(ev-0099) prefix=%q, want TD1D", label, got[:min(len(got), 4)])
					}
					mat, err := target.NewStoredDocumentJSONMaterializer()
					if err != nil {
						t.Fatalf("%s NewStoredDocumentJSONMaterializer: %v", label, err)
					}
					defer func() { _ = mat.Close() }()
					jsonDoc, err := mat.StoredDocumentJSON(got)
					if err != nil {
						t.Fatalf("%s StoredDocumentJSON: %v", label, err)
					}
					if !strings.Contains(string(jsonDoc), `"extra":"extra-single"`) {
						t.Fatalf("%s StoredDocumentJSON=%q, missing extra-single", label, jsonDoc)
					}
				case DocumentFormatBSON:
					if !bytes.Equal(got, extraDoc) {
						t.Fatalf("%s Get(ev-0099) BSON mismatch", label)
					}
				}

				// 2. Secondary index lookup works alongside ColumnSidecars.
				var indexedIDs [][]byte
				if format == DocumentFormatBSON {
					valType, valBytes, err := bson.MarshalValue("commit")
					if err != nil {
						t.Fatalf("%s bson.MarshalValue: %v", label, err)
					}
					indexedIDs, err = target.FindByIndexValue("by_kind", bson.RawValue{Type: valType, Value: valBytes})
				} else {
					indexedIDs, err = target.FindByIndex("by_kind", "commit")
				}
				if err != nil {
					t.Fatalf("%s FindByIndex(by_kind=commit): %v", label, err)
				}
				if len(indexedIDs) != wantCommitCount {
					t.Fatalf("%s FindByIndex(by_kind=commit) len=%d, want %d", label, len(indexedIDs), wantCommitCount)
				}

				// 3. Column analytical & query-ready physical queries return exact aggregates.
				countReq := ColumnPhysicalQueryRequest{
					Kind:        ColumnPhysicalQueryGroupCount,
					GroupColumn: "kind",
					Predicates: []ColumnPhysicalQueryPredicate{
						{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
					},
				}
				minReq := ColumnPhysicalQueryRequest{
					Kind:        ColumnPhysicalQueryGroupMinInt64,
					GroupColumn: "kind",
					ValueColumn: "time_us",
					Predicates: []ColumnPhysicalQueryPredicate{
						{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
					},
				}

				anaCountRes, err := target.RunColumnAnalyticalQuery(context.Background(), countReq)
				if err != nil {
					t.Fatalf("%s RunColumnAnalyticalQuery(count): %v", label, err)
				}
				if len(anaCountRes.Groups) != 1 || anaCountRes.Groups[0].Key != "commit" || anaCountRes.Groups[0].Count != wantCommitCount {
					t.Fatalf("%s analytical count groups=%+v, want [{Key:commit Count:%d}]", label, anaCountRes.Groups, wantCommitCount)
				}

				anaMinRes, err := target.RunColumnAnalyticalQuery(context.Background(), minReq)
				if err != nil {
					t.Fatalf("%s RunColumnAnalyticalQuery(min): %v", label, err)
				}
				if len(anaMinRes.Groups) != 1 || anaMinRes.Groups[0].Key != "commit" || anaMinRes.Groups[0].Int64 != wantMinCommitTime {
					t.Fatalf("%s analytical min groups=%+v, want [{Key:commit Int64:%d}]", label, anaMinRes.Groups, wantMinCommitTime)
				}

				if typedcolumn.QueryReadyGenerationFileOpenSupported() {
					prepGen, err := target.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{})
					if err != nil {
						t.Fatalf("%s PrepareQueryReadyColumnGeneration: %v", label, err)
					}
					defer func() { _ = prepGen.Close() }()

					countRes, err := target.RunQueryReadyColumnPhysicalQuery(prepGen.Files(), countReq)
					if err != nil {
						t.Fatalf("%s RunQueryReadyColumnPhysicalQuery(count): %v", label, err)
					}
					if len(countRes.Groups) != 1 || countRes.Groups[0].Key != "commit" || countRes.Groups[0].Count != wantCommitCount {
						t.Fatalf("%s count groups=%+v, want [{Key:commit Count:%d}]", label, countRes.Groups, wantCommitCount)
					}

					minRes, err := target.RunQueryReadyColumnPhysicalQuery(prepGen.Files(), minReq)
					if err != nil {
						t.Fatalf("%s RunQueryReadyColumnPhysicalQuery(min): %v", label, err)
					}
					if len(minRes.Groups) != 1 || minRes.Groups[0].Key != "commit" || minRes.Groups[0].Int64 != wantMinCommitTime {
						t.Fatalf("%s min groups=%+v, want [{Key:commit Int64:%d}]", label, minRes.Groups, wantMinCommitTime)
					}
				} else {
					if _, err := target.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{}); err == nil || !strings.Contains(err.Error(), "mmap") {
						t.Fatalf("%s PrepareQueryReadyColumnGeneration err=%v, want mmap-unsupported error", label, err)
					}
				}
			}

			verify(col, "before_reopen")

			if err := d.Checkpoint(); err != nil {
				_ = d.Close()
				t.Fatalf("Checkpoint: %v", err)
			}
			currentDB = nil
			if err := d.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			reopened, err := backenddb.Open(openOpts)
			if err != nil {
				t.Fatalf("reopen db: %v", err)
			}
			currentDB = reopened
			reopenedCol, err := NewCollectionManager(reopened).OpenCollection("events")
			if err != nil {
				t.Fatalf("OpenCollection after reopen: %v", err)
			}
			verify(reopenedCol, "after_reopen")
		})
	}
}

func TestStorageLayoutColumnSidecarsCRUDAndCommandWALReplay(t *testing.T) {
	cols := testStorageLayoutSampleColumns()
	aggs := testStorageLayoutSampleAggregates()

	for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1, DocumentFormatBSON} {
		t.Run(string(format), func(t *testing.T) {
			dir := t.TempDir()
			enableColumnRetainedPlacementCommandWAL(t, dir)
			openOpts := backenddb.Options{
				Dir:        dir,
				Durability: backenddb.DurabilityDurable,
			}
			d, err := backenddb.Open(openOpts)
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			currentDB := d
			t.Cleanup(func() {
				if currentDB != nil {
					_ = currentDB.Close()
				}
			})
			mgr := NewCollectionManager(d)
			idxDef := IndexDefinition{Name: "by_kind", Field: "kind", ValueType: IndexValueString}
			if format == DocumentFormatBSON {
				idxDef = IndexDefinition{Name: "by_kind", Field: "kind", ValueType: IndexValueBSONOrderedV2}
			}
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "events",
				Options: CollectionOptions{
					DocumentFormat: format,
					PrimaryLayout:  PrimaryLayoutRow,
					ColumnSidecars: &ProjectedColumnSidecarsConfig{
						Columns:           cols,
						AggregateMetadata: aggs,
					},
				},
				Indexes: []IndexDefinition{idxDef},
			}); err != nil {
				_ = d.Close()
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("events")
			if err != nil {
				_ = d.Close()
				t.Fatalf("OpenCollection: %v", err)
			}

			const n = 12
			ids := make([][]byte, n)
			docs := make([][]byte, n)
			for i := 0; i < n; i++ {
				kind := "commit"
				if i%2 == 1 {
					kind = "identity"
				}
				ids[i] = []byte(fmt.Sprintf("ev-%04d", i))
				docs[i] = makeStorageLayoutDoc(t, format, int64(i), kind, int64(1000+i*10), fmt.Sprintf("extra-%04d", i))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				_ = d.Close()
				t.Fatalf("InsertBatch: %v", err)
			}
			updatedDoc := makeStorageLayoutDoc(t, format, 1, "commit", 777, "extra-updated")
			if found, changed, err := col.Update([]byte("ev-0001"), func(_ []byte) ([]byte, bool, error) {
				return updatedDoc, true, nil
			}); err != nil || !found || !changed {
				_ = d.Close()
				t.Fatalf("Update: found=%v changed=%v err=%v", found, changed, err)
			}
			if err := col.Delete([]byte("ev-0000")); err != nil {
				_ = d.Close()
				t.Fatalf("Delete: %v", err)
			}

			// Close without Checkpoint so reopen exercises Command-WAL replay/recovery.
			currentDB = nil
			if err := d.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			reopened, err := backenddb.Open(openOpts)
			if err != nil {
				t.Fatalf("reopen db: %v", err)
			}
			currentDB = reopened
			reopenedCol, err := NewCollectionManager(reopened).OpenCollection("events")
			if err != nil {
				t.Fatalf("OpenCollection after reopen: %v", err)
			}

			got, err := reopenedCol.Get([]byte("ev-0001"))
			if err != nil || got == nil {
				t.Fatalf("after reopen Get(ev-0001)=(%v,%v)", got, err)
			}
			if format == DocumentFormatTemplateV1 {
				if len(got) < 4 || string(got[:4]) != "TD1D" {
					t.Fatalf("after reopen Get(ev-0001) prefix=%q, want TD1D", got[:min(len(got), 4)])
				}
			} else if !bytes.Equal(got, updatedDoc) {
				t.Fatalf("after reopen Get(ev-0001) mismatch")
			}
			if deleted, err := reopenedCol.Get([]byte("ev-0000")); err != nil || deleted != nil {
				t.Fatalf("after reopen Get(ev-0000)=(%v,%v), want (nil,nil)", deleted, err)
			}

			// 6 original commits - 1 deleted (ev-0000) + 1 updated (ev-0001) = 6 commits.
			var indexedIDs [][]byte
			if format == DocumentFormatBSON {
				valType, valBytes, err := bson.MarshalValue("commit")
				if err != nil {
					t.Fatalf("bson.MarshalValue: %v", err)
				}
				indexedIDs, err = reopenedCol.FindByIndexValue("by_kind", bson.RawValue{Type: valType, Value: valBytes})
			} else {
				indexedIDs, err = reopenedCol.FindByIndex("by_kind", "commit")
			}
			if err != nil {
				t.Fatalf("after reopen FindByIndex: %v", err)
			}
			if len(indexedIDs) != 6 {
				t.Fatalf("after reopen FindByIndex len=%d, want 6", len(indexedIDs))
			}
		})
	}
}

func TestStorageLayoutTemplateV1SharedEncoderBatchTD1IAndTD1H(t *testing.T) {
	cols := testStorageLayoutSampleColumns()
	sortKey := []ColumnSortKey{{Column: "row_id", Direction: ColumnSortAscending}}
	aggs := testStorageLayoutSampleAggregates()

	for _, withIndex := range []bool{false, true} {
		name := "no_index"
		if withIndex {
			name = "with_secondary_index"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			enableColumnRetainedPlacementCommandWAL(t, dir)
			openOpts := backenddb.Options{
				Dir:        dir,
				Durability: backenddb.DurabilityDurable,
			}
			d, err := backenddb.Open(openOpts)
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			currentDB := d
			t.Cleanup(func() {
				if currentDB != nil {
					_ = currentDB.Close()
				}
			})
			meta := &CollectionMeta{
				Name: "shared_enc_events",
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatTemplateV1,
					PrimaryLayout:  PrimaryLayoutRow,
					ColumnSidecars: &ProjectedColumnSidecarsConfig{
						Columns:           cols,
						SortKey:           sortKey,
						AggregateMetadata: aggs,
					},
				},
			}
			if withIndex {
				meta.Indexes = []IndexDefinition{{Name: "by_kind", Field: "kind", ValueType: IndexValueString}}
			}
			mgr := NewCollectionManager(d)
			if _, err := mgr.CreateCollection(meta); err != nil {
				_ = d.Close()
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("shared_enc_events")
			if err != nil {
				_ = d.Close()
				t.Fatalf("OpenCollection: %v", err)
			}

			// Encode a fresh batch with a shared TemplateV1Encoder so doc 0 carries TD1I
			// and subsequent same-shape docs carry TD1H. Assign descending IDs so TD1H
			// entries sort before TD1I during InsertBatch!
			enc := &TemplateV1Encoder{}
			const n = 10
			ids := make([][]byte, n)
			docs := make([][]byte, n)
			for i := 0; i < n; i++ {
				kind := "commit"
				if i%2 == 1 {
					kind = "identity"
				}
				raw := []byte(fmt.Sprintf(`{"row_id":%d,"kind":%q,"meta":{"time_us":%d},"extra":"shared-%04d"}`, i, kind, 2000+i*10, i))
				encoded, err := enc.EncodeDocumentJSON(raw)
				if err != nil {
					_ = d.Close()
					t.Fatalf("EncodeDocumentJSON(%d): %v", i, err)
				}
				if i == 0 && !bytes.HasPrefix(encoded, []byte("TD1I")) {
					_ = d.Close()
					t.Fatalf("doc 0 prefix=%q, want TD1I", encoded[:min(4, len(encoded))])
				}
				if i > 0 && !bytes.HasPrefix(encoded, []byte("TD1H")) {
					_ = d.Close()
					t.Fatalf("doc %d prefix=%q, want TD1H", i, encoded[:min(4, len(encoded))])
				}
				ids[i] = []byte(fmt.Sprintf("ev-%04d", n-1-i))
				docs[i] = encoded
			}
			if _, err := col.InsertBatchWithTemplateV1Encoder(ids, docs, enc); err != nil {
				_ = d.Close()
				t.Fatalf("InsertBatchWithTemplateV1Encoder batch 1: %v", err)
			}

			// Second batch using the same encoder (now learned -> TD1D stored docs).
			ids2 := make([][]byte, 4)
			docs2 := make([][]byte, 4)
			for i := 0; i < 4; i++ {
				row := n + i
				kind := "commit"
				if row%2 == 1 {
					kind = "identity"
				}
				raw := []byte(fmt.Sprintf(`{"row_id":%d,"kind":%q,"meta":{"time_us":%d},"extra":"shared-%04d"}`, row, kind, 500+i*10, row))
				encoded, err := enc.EncodeDocumentJSON(raw)
				if err != nil {
					_ = d.Close()
					t.Fatalf("EncodeDocumentJSON batch 2 (%d): %v", i, err)
				}
				ids2[i] = []byte(fmt.Sprintf("ev-b2-%04d", i))
				docs2[i] = encoded
			}
			if _, err := col.InsertBatchWithTemplateV1Encoder(ids2, docs2, enc); err != nil {
				_ = d.Close()
				t.Fatalf("InsertBatchWithTemplateV1Encoder batch 2: %v", err)
			}
			if err := col.Flush(); err != nil {
				_ = d.Close()
				t.Fatalf("Flush: %v", err)
			}

			const wantCommitCount = 7
			const wantMinCommitTime int64 = 500

			verify := func(target *Collection, label string) {
				got, err := target.Get(ids[n-1])
				if err != nil || got == nil {
					t.Fatalf("%s Get(%q)=(%v,%v)", label, ids[n-1], got, err)
				}
				if !bytes.HasPrefix(got, []byte("TD1D")) {
					t.Fatalf("%s Get prefix=%q, want TD1D", label, got[:min(4, len(got))])
				}
				mat, err := target.NewStoredDocumentJSONMaterializer()
				if err != nil {
					t.Fatalf("%s NewStoredDocumentJSONMaterializer: %v", label, err)
				}
				jsonDoc, err := mat.StoredDocumentJSON(got)
				_ = mat.Close()
				if err != nil {
					t.Fatalf("%s StoredDocumentJSON: %v", label, err)
				}
				if !strings.Contains(string(jsonDoc), `"extra":"shared-0009"`) {
					t.Fatalf("%s StoredDocumentJSON=%q, missing shared-0009", label, jsonDoc)
				}

				if withIndex {
					indexedIDs, err := target.FindByIndex("by_kind", "commit")
					if err != nil {
						t.Fatalf("%s FindByIndex: %v", label, err)
					}
					if len(indexedIDs) != wantCommitCount {
						t.Fatalf("%s FindByIndex len=%d, want %d", label, len(indexedIDs), wantCommitCount)
					}
				}

				countReq := ColumnPhysicalQueryRequest{
					Kind:        ColumnPhysicalQueryGroupCount,
					GroupColumn: "kind",
					Predicates: []ColumnPhysicalQueryPredicate{
						{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
					},
				}
				minReq := ColumnPhysicalQueryRequest{
					Kind:        ColumnPhysicalQueryGroupMinInt64,
					GroupColumn: "kind",
					ValueColumn: "time_us",
					Predicates: []ColumnPhysicalQueryPredicate{
						{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
					},
				}

				anaCountRes, err := target.RunColumnAnalyticalQuery(context.Background(), countReq)
				if err != nil {
					t.Fatalf("%s RunColumnAnalyticalQuery(count): %v", label, err)
				}
				if len(anaCountRes.Groups) != 1 || anaCountRes.Groups[0].Key != "commit" || anaCountRes.Groups[0].Count != wantCommitCount {
					t.Fatalf("%s analytical count groups=%+v, want [{Key:commit Count:%d}]", label, anaCountRes.Groups, wantCommitCount)
				}

				anaMinRes, err := target.RunColumnAnalyticalQuery(context.Background(), minReq)
				if err != nil {
					t.Fatalf("%s RunColumnAnalyticalQuery(min): %v", label, err)
				}
				if len(anaMinRes.Groups) != 1 || anaMinRes.Groups[0].Key != "commit" || anaMinRes.Groups[0].Int64 != wantMinCommitTime {
					t.Fatalf("%s analytical min groups=%+v, want [{Key:commit Int64:%d}]", label, anaMinRes.Groups, wantMinCommitTime)
				}

				if typedcolumn.QueryReadyGenerationFileOpenSupported() {
					prepGen, err := target.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{})
					if err != nil {
						t.Fatalf("%s PrepareQueryReadyColumnGeneration: %v", label, err)
					}
					defer func() { _ = prepGen.Close() }()

					countRes, err := target.RunQueryReadyColumnPhysicalQuery(prepGen.Files(), countReq)
					if err != nil {
						t.Fatalf("%s RunQueryReadyColumnPhysicalQuery(count): %v", label, err)
					}
					if len(countRes.Groups) != 1 || countRes.Groups[0].Key != "commit" || countRes.Groups[0].Count != wantCommitCount {
						t.Fatalf("%s count groups=%+v, want [{Key:commit Count:%d}]", label, countRes.Groups, wantCommitCount)
					}

					minRes, err := target.RunQueryReadyColumnPhysicalQuery(prepGen.Files(), minReq)
					if err != nil {
						t.Fatalf("%s RunQueryReadyColumnPhysicalQuery(min): %v", label, err)
					}
					if len(minRes.Groups) != 1 || minRes.Groups[0].Key != "commit" || minRes.Groups[0].Int64 != wantMinCommitTime {
						t.Fatalf("%s min groups=%+v, want [{Key:commit Int64:%d}]", label, minRes.Groups, wantMinCommitTime)
					}
				} else {
					if _, err := target.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{}); err == nil || !strings.Contains(err.Error(), "mmap") {
						t.Fatalf("%s PrepareQueryReadyColumnGeneration err=%v, want mmap-unsupported error", label, err)
					}
				}
			}

			verify(col, "before_reopen")

			if err := d.Checkpoint(); err != nil {
				_ = d.Close()
				t.Fatalf("Checkpoint: %v", err)
			}
			currentDB = nil
			if err := d.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			reopened, err := backenddb.Open(openOpts)
			if err != nil {
				t.Fatalf("reopen db: %v", err)
			}
			currentDB = reopened
			reopenedCol, err := NewCollectionManager(reopened).OpenCollection("shared_enc_events")
			if err != nil {
				t.Fatalf("OpenCollection after reopen: %v", err)
			}
			verify(reopenedCol, "after_reopen")
		})
	}
}

func TestStorageLayoutTemplateV1UpdateBatchTD1HWithColumnSidecars(t *testing.T) {
	dir := t.TempDir()
	enableColumnRetainedPlacementCommandWAL(t, dir)
	openOpts := backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	}
	d, err := backenddb.Open(openOpts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	currentDB := d
	t.Cleanup(func() {
		if currentDB != nil {
			_ = currentDB.Close()
		}
	})
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "update_batch_td1h",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: testStorageLayoutSampleColumns(),
			},
		},
	}); err != nil {
		_ = d.Close()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("update_batch_td1h")
	if err != nil {
		_ = d.Close()
		t.Fatalf("OpenCollection: %v", err)
	}

	enc := &TemplateV1Encoder{}
	doc1, err := enc.EncodeDocumentJSON([]byte(`{"row_id":1,"kind":"commit","meta":{"time_us":1000},"extra":"v1"}`))
	if err != nil {
		_ = d.Close()
		t.Fatalf("EncodeDocumentJSON doc1: %v", err)
	}
	if !bytes.HasPrefix(doc1, []byte("TD1I")) {
		_ = d.Close()
		t.Fatalf("doc1 prefix=%q, want TD1I", doc1[:min(4, len(doc1))])
	}
	if _, err := col.InsertBatch([][]byte{[]byte("ev-1")}, [][]byte{doc1}); err != nil {
		_ = d.Close()
		t.Fatalf("InsertBatch doc1: %v", err)
	}

	// Same encoder (not bound via InsertBatchWithTemplateV1Encoder) emits TD1H
	// referencing the already-stored template in the collection template root.
	doc2, err := enc.EncodeDocumentJSON([]byte(`{"row_id":1,"kind":"identity","meta":{"time_us":2500},"extra":"v2"}`))
	if err != nil {
		_ = d.Close()
		t.Fatalf("EncodeDocumentJSON doc2: %v", err)
	}
	if !bytes.HasPrefix(doc2, []byte("TD1H")) {
		_ = d.Close()
		t.Fatalf("doc2 prefix=%q, want TD1H", doc2[:min(4, len(doc2))])
	}
	results, err := col.UpdateBatch([]UpdateBatchItem{
		{
			DocumentID: []byte("ev-1"),
			Update: func(_ []byte) ([]byte, bool, error) {
				return doc2, true, nil
			},
		},
	})
	if err != nil {
		_ = d.Close()
		t.Fatalf("UpdateBatch(TD1H): %v", err)
	}
	if len(results) != 1 || !results[0].Matched || !results[0].Modified {
		_ = d.Close()
		t.Fatalf("UpdateBatch results=%+v, want [{Matched:true Modified:true}]", results)
	}

	verify := func(target *Collection, label string) {
		got, err := target.Get([]byte("ev-1"))
		if err != nil || got == nil {
			t.Fatalf("%s Get(ev-1)=(%v,%v)", label, got, err)
		}
		if !bytes.HasPrefix(got, []byte("TD1D")) {
			t.Fatalf("%s Get prefix=%q, want TD1D", label, got[:min(4, len(got))])
		}
		mat, err := target.NewStoredDocumentJSONMaterializer()
		if err != nil {
			t.Fatalf("%s NewStoredDocumentJSONMaterializer: %v", label, err)
		}
		jsonDoc, err := mat.StoredDocumentJSON(got)
		_ = mat.Close()
		if err != nil {
			t.Fatalf("%s StoredDocumentJSON: %v", label, err)
		}
		if !strings.Contains(string(jsonDoc), `"extra":"v2"`) || !strings.Contains(string(jsonDoc), `"kind":"identity"`) {
			t.Fatalf("%s StoredDocumentJSON=%q, want updated v2/identity", label, jsonDoc)
		}
	}

	verify(col, "before_reopen")
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	currentDB = nil
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := backenddb.Open(openOpts)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	currentDB = reopened
	reopenedCol, err := NewCollectionManager(reopened).OpenCollection("update_batch_td1h")
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}
	verify(reopenedCol, "after_reopen")
}

func TestStorageLayoutTypedColumnInt64DocumentFallbackBinaryRows(t *testing.T) {
	for _, format := range []DocumentFormat{DocumentFormatTemplateV1, DocumentFormatBSON} {
		t.Run(string(format), func(t *testing.T) {
			dir := t.TempDir()
			enableColumnRetainedPlacementCommandWAL(t, dir)
			openOpts := backenddb.Options{
				Dir:        dir,
				Durability: backenddb.DurabilityDurable,
			}
			d, err := backenddb.Open(openOpts)
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			defer func() { _ = d.Close() }()
			mgr := NewCollectionManager(d)
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "fallback_int64",
				Options: CollectionOptions{
					DocumentFormat: format,
					PrimaryLayout:  PrimaryLayoutRow,
					ColumnSidecars: &ProjectedColumnSidecarsConfig{
						Columns: testStorageLayoutSampleColumns(),
					},
				},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("fallback_int64")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			// Insert rows with an undeclared retained int64 field "other".
			ids := make([][]byte, 6)
			docs := make([][]byte, 6)
			for i := 0; i < 6; i++ {
				ids[i] = []byte(fmt.Sprintf("ev-%02d", i))
				otherVal := int64((i + 1) * 10) // 10, 20, 30, 40, 50, 60
				if format == DocumentFormatTemplateV1 {
					raw := []byte(fmt.Sprintf(`{"row_id":%d,"kind":"commit","meta":{"time_us":%d},"other":%d}`, i, 1000+i, otherVal))
					enc, err := EncodeTemplateV1DocumentJSON(raw)
					if err != nil {
						t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
					}
					docs[i] = enc
				} else {
					raw, err := bson.Marshal(bson.D{
						{Key: "row_id", Value: int64(i)},
						{Key: "kind", Value: "commit"},
						{Key: "meta", Value: bson.D{{Key: "time_us", Value: int64(1000 + i)}}},
						{Key: "other", Value: otherVal},
					})
					if err != nil {
						t.Fatalf("bson.Marshal: %v", err)
					}
					docs[i] = raw
				}
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			// Aggregate undeclared retained int64 field "other" in [20, 50] -> {20, 30, 40, 50}: count=4, sum=140, min=20, max=50.
			aggRes, err := col.RunTypedColumnInt64PredicateAggregate(TypedColumnInt64PredicateAggregateRequest{
				Column:     "other",
				Kind:       TypedColumnInt64PredicateRange,
				Low:        20,
				High:       50,
				Expression: TypedColumnInt64AggregateIdentity,
			})
			if err != nil {
				t.Fatalf("RunTypedColumnInt64PredicateAggregate: %v", err)
			}
			if !aggRes.Diagnostics.Fallback {
				t.Fatalf("expected Fallback=true for undeclared column")
			}
			if aggRes.Count != 4 || aggRes.Sum != 140 || aggRes.Avg != 35 {
				t.Fatalf("aggRes=(count=%d sum=%d avg=%v), want (4, 140, 35)", aggRes.Count, aggRes.Sum, aggRes.Avg)
			}

			// Scan undeclared retained int64 field "other" == 40 -> ev-03.
			scanRes, err := col.RunTypedColumnInt64PredicateScan(TypedColumnInt64PredicateScanRequest{
				Column: "other",
				Kind:   TypedColumnInt64PredicateEqual,
				Value:  40,
			})
			if err != nil {
				t.Fatalf("RunTypedColumnInt64PredicateScan: %v", err)
			}
			if !scanRes.Diagnostics.Fallback {
				t.Fatalf("expected Fallback=true for undeclared column scan")
			}
			if len(scanRes.Rows) != 1 || string(scanRes.Rows[0].DocumentID) != "ev-03" || scanRes.Rows[0].Value != 40 {
				t.Fatalf("scanRes.Rows=%+v, want [{DocumentID:ev-03 Value:40}]", scanRes.Rows)
			}
		})
	}
}

func TestColumnRetainedPayloadEncodingStatus(t *testing.T) {
	cols := testStorageLayoutSampleColumns()
	tests := []struct {
		name         string
		cfg          *ColumnStoreConfig
		wantEncoding string
		wantStatus   string
	}{
		{
			name:         "nil_config",
			cfg:          nil,
			wantEncoding: string(ColumnRetainedPayloadEncodingNone),
			wantStatus:   "not_configured",
		},
		{
			name:         "full_json",
			cfg:          NewProjectedColumnSidecarConfigForFormat(DocumentFormatJSON, cols, nil, nil),
			wantEncoding: string(ColumnRetainedPayloadEncodingJSON),
			wantStatus:   "active_json_full_retained_payload",
		},
		{
			name:         "full_template_v1",
			cfg:          NewProjectedColumnSidecarConfigForFormat(DocumentFormatTemplateV1, cols, nil, nil),
			wantEncoding: string(ColumnRetainedPayloadEncodingTemplateV1),
			wantStatus:   "active_template_v1_full_retained_payload",
		},
		{
			name:         "full_bson",
			cfg:          NewProjectedColumnSidecarConfigForFormat(DocumentFormatBSON, cols, nil, nil),
			wantEncoding: string(ColumnRetainedPayloadEncodingBSON),
			wantStatus:   "active_bson_full_retained_payload",
		},
		{
			name: "full_default_empty_encoding",
			cfg: &ColumnStoreConfig{
				Enabled:         true,
				Columns:         cols,
				RetainedPayload: ColumnRetainedPayloadFull,
			},
			wantEncoding: string(ColumnRetainedPayloadEncodingJSON),
			wantStatus:   "active_json_full_retained_payload",
		},
		{
			name: "shredded_semantic_stream_v1",
			cfg: &ColumnStoreConfig{
				Enabled:                 true,
				Columns:                 cols,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
			},
			wantEncoding: string(ColumnRetainedPayloadEncodingSemanticStreamV1),
			wantStatus:   "active_semantic_stream_v1_non_column_retained_payload",
		},
		{
			name: "none_policy",
			cfg: &ColumnStoreConfig{
				Enabled:         true,
				Columns:         cols,
				RetainedPayload: ColumnRetainedPayloadNone,
			},
			wantEncoding: string(ColumnRetainedPayloadEncodingNone),
			wantStatus:   "inactive_no_retained_payload",
		},
		{
			name: "full_unsupported_encoding",
			cfg: &ColumnStoreConfig{
				Enabled:                 true,
				Columns:                 cols,
				RetainedPayload:         ColumnRetainedPayloadFull,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncoding("bogus"),
			},
			wantEncoding: string(ColumnRetainedPayloadEncodingUnavailable),
			wantStatus:   "unavailable_unsupported_retained_payload_encoding_bogus",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotEnc, gotStatus := ColumnRetainedPayloadEncodingStatus(tc.cfg)
			if gotEnc != tc.wantEncoding || gotStatus != tc.wantStatus {
				t.Fatalf("ColumnRetainedPayloadEncodingStatus=(%q, %q), want (%q, %q)", gotEnc, gotStatus, tc.wantEncoding, tc.wantStatus)
			}
		})
	}
}
