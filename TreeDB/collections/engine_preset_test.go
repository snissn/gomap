package collections

import (
	"bytes"
	"strings"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func testEngineSampleColumns() []ColumnStoreColumn {
	return []ColumnStoreColumn{
		{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
}

func testEngineSampleVectorIndex() VectorIndexDefinition {
	return VectorIndexDefinition{
		Name:       "emb_idx",
		Field:      "embedding",
		Dimensions: 4,
		Metric:     VectorMetricCosine,
		Strategy:   VectorIndexStrategyColumnGraph,
	}
}

func TestCollectionEngineParse(t *testing.T) {
	valid := []struct {
		raw  string
		want CollectionEngine
	}{
		{"document", EngineDocument},
		{"DOCUMENT", EngineDocument},
		{"  Document \t", EngineDocument},
		{"row", EngineRow},
		{"ROW", EngineRow},
		{" column ", EngineColumn},
		{"Hybrid", EngineHybrid},
		{"VECTOR", EngineVector},
	}
	for _, tc := range valid {
		got, err := ParseCollectionEngine(tc.raw)
		if err != nil {
			t.Fatalf("ParseCollectionEngine(%q) unexpected error: %v", tc.raw, err)
		}
		if got != tc.want {
			t.Fatalf("ParseCollectionEngine(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}

	invalid := []string{"", "   ", "kv", "KV", " kv ", "graph", "timeseries", "column_shredded", "unknown"}
	for _, raw := range invalid {
		got, err := ParseCollectionEngine(raw)
		if err == nil {
			t.Fatalf("ParseCollectionEngine(%q) = %q, want error", raw, got)
		}
	}
}

func TestCollectionEngineConstructorsAndDispatch(t *testing.T) {
	cols := testEngineSampleColumns()
	sortKey := []ColumnSortKey{{Column: "row_id", Direction: ColumnSortAscending}}
	aggs := testStorageLayoutSampleAggregates()

	// Document & Row constructors.
	for _, tc := range []struct {
		name       string
		engine     CollectionEngine
		ctor       func(DocumentFormat) (CollectionOptions, error)
		inFormat   DocumentFormat
		wantFormat DocumentFormat
	}{
		{"document_default", EngineDocument, NewDocumentCollectionOptions, DocumentFormatDefault, DocumentFormatTemplateV1},
		{"document_json", EngineDocument, NewDocumentCollectionOptions, DocumentFormatJSON, DocumentFormatJSON},
		{"document_template_v1", EngineDocument, NewDocumentCollectionOptions, DocumentFormatTemplateV1, DocumentFormatTemplateV1},
		{"document_bson", EngineDocument, NewDocumentCollectionOptions, DocumentFormatBSON, DocumentFormatBSON},
		{"row_default", EngineRow, NewRowCollectionOptions, DocumentFormatDefault, DocumentFormatTemplateV1},
		{"row_json", EngineRow, NewRowCollectionOptions, DocumentFormatJSON, DocumentFormatJSON},
		{"row_template_v1", EngineRow, NewRowCollectionOptions, DocumentFormatTemplateV1, DocumentFormatTemplateV1},
		{"row_bson", EngineRow, NewRowCollectionOptions, DocumentFormatBSON, DocumentFormatBSON},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts, err := tc.ctor(tc.inFormat)
			if err != nil {
				t.Fatalf("constructor(%q): %v", tc.inFormat, err)
			}
			if opts.Engine != tc.engine || opts.PrimaryLayout != PrimaryLayoutRow || opts.DocumentFormat != tc.wantFormat {
				t.Fatalf("unexpected opts=%+v", opts)
			}
			viaDispatch, err := CollectionOptionsForEngine(tc.engine, EnginePresetConfig{DocumentFormat: tc.inFormat})
			if err != nil {
				t.Fatalf("CollectionOptionsForEngine(%q): %v", tc.engine, err)
			}
			if !collectionOptionsEqual(opts, viaDispatch) {
				t.Fatalf("dispatch mismatch: got=%+v want=%+v", viaDispatch, opts)
			}
		})
	}
	if _, err := NewDocumentCollectionOptions(DocumentFormat("xml")); err == nil {
		t.Fatal("NewDocumentCollectionOptions(xml) succeeded, want error")
	}
	if _, err := NewRowCollectionOptions(DocumentFormat("xml")); err == nil {
		t.Fatal("NewRowCollectionOptions(xml) succeeded, want error")
	}

	// Column constructor.
	if _, err := NewColumnCollectionOptions(EnginePresetConfig{}); err == nil {
		t.Fatal("NewColumnCollectionOptions without columns succeeded, want error")
	}
	if _, err := NewColumnCollectionOptions(EnginePresetConfig{
		Columns:         cols,
		RetainedPayload: ColumnRetainedPayloadFull,
	}); err == nil {
		t.Fatal("NewColumnCollectionOptions with RetainedPayload=Full succeeded, want error")
	}
	colOpts, err := NewColumnCollectionOptions(EnginePresetConfig{
		Columns:           cols,
		SortKey:           sortKey,
		AggregateMetadata: aggs,
		ProfileSupport:    ColumnStoreProfileDurableOnly,
	})
	if err != nil {
		t.Fatalf("NewColumnCollectionOptions default: %v", err)
	}
	if colOpts.Engine != EngineColumn || colOpts.PrimaryLayout != PrimaryLayoutColumnShredded || colOpts.ColumnStore == nil || !colOpts.ColumnStore.Enabled || colOpts.ColumnStore.RetainedPayload != ColumnRetainedPayloadNonColumn {
		t.Fatalf("unexpected column opts=%+v", colOpts)
	}
	colNoneOpts, err := NewColumnCollectionOptions(EnginePresetConfig{
		Columns:         cols,
		RetainedPayload: ColumnRetainedPayloadNone,
	})
	if err != nil {
		t.Fatalf("NewColumnCollectionOptions none: %v", err)
	}
	if colNoneOpts.ColumnStore.RetainedPayload != ColumnRetainedPayloadNone {
		t.Fatalf("RetainedPayload=%q, want none", colNoneOpts.ColumnStore.RetainedPayload)
	}

	// Hybrid constructor.
	if _, err := NewHybridCollectionOptions(EnginePresetConfig{}); err == nil {
		t.Fatal("NewHybridCollectionOptions without columns succeeded, want error")
	}
	if _, err := NewHybridCollectionOptions(EnginePresetConfig{
		Columns:         cols,
		RetainedPayload: ColumnRetainedPayloadNonColumn,
	}); err == nil {
		t.Fatal("NewHybridCollectionOptions with non-full retained_payload succeeded, want error")
	}
	hybridOpts, err := NewHybridCollectionOptions(EnginePresetConfig{
		Columns:           cols,
		SortKey:           sortKey,
		AggregateMetadata: aggs,
		ProfileSupport:    ColumnStoreProfileDurableOnly,
	})
	if err != nil {
		t.Fatalf("NewHybridCollectionOptions: %v", err)
	}
	if hybridOpts.Engine != EngineHybrid || hybridOpts.PrimaryLayout != PrimaryLayoutRow || hybridOpts.DocumentFormat != DocumentFormatTemplateV1 || hybridOpts.ColumnSidecars == nil || len(hybridOpts.ColumnSidecars.Columns) != len(cols) {
		t.Fatalf("unexpected hybrid opts=%+v", hybridOpts)
	}

	// Vector constructor: row default, row+sidecars, column-shredded.
	vecRow, err := NewVectorCollectionOptions(EnginePresetConfig{})
	if err != nil {
		t.Fatalf("NewVectorCollectionOptions default: %v", err)
	}
	if vecRow.Engine != EngineVector || vecRow.PrimaryLayout != PrimaryLayoutRow || vecRow.ColumnStore != nil || vecRow.ColumnSidecars != nil {
		t.Fatalf("unexpected vector row opts=%+v", vecRow)
	}
	vecSidecar, err := NewVectorCollectionOptions(EnginePresetConfig{
		Columns: cols,
	})
	if err != nil {
		t.Fatalf("NewVectorCollectionOptions sidecars: %v", err)
	}
	if vecSidecar.Engine != EngineVector || vecSidecar.PrimaryLayout != PrimaryLayoutRow || vecSidecar.ColumnSidecars == nil || vecSidecar.ColumnStore != nil {
		t.Fatalf("unexpected vector sidecar opts=%+v", vecSidecar)
	}
	vecSidecarFull, err := NewVectorCollectionOptions(EnginePresetConfig{
		Columns:         cols,
		RetainedPayload: ColumnRetainedPayloadFull,
	})
	if err != nil {
		t.Fatalf("NewVectorCollectionOptions sidecars full: %v", err)
	}
	if vecSidecarFull.Engine != EngineVector || vecSidecarFull.PrimaryLayout != PrimaryLayoutRow || vecSidecarFull.ColumnSidecars == nil {
		t.Fatalf("unexpected vector sidecar full opts=%+v", vecSidecarFull)
	}
	vecShredded, err := NewVectorCollectionOptions(EnginePresetConfig{
		Columns:         cols,
		RetainedPayload: ColumnRetainedPayloadNonColumn,
	})
	if err != nil {
		t.Fatalf("NewVectorCollectionOptions shredded: %v", err)
	}
	if vecShredded.Engine != EngineVector || vecShredded.PrimaryLayout != PrimaryLayoutColumnShredded || vecShredded.ColumnStore == nil || !vecShredded.ColumnStore.Enabled || vecShredded.ColumnStore.RetainedPayload != ColumnRetainedPayloadNonColumn {
		t.Fatalf("unexpected vector shredded opts=%+v", vecShredded)
	}

	// CollectionOptionsForEngine rejects EngineDefault, kv, unknown, and column fields on document/row.
	for _, bad := range []CollectionEngine{EngineDefault, CollectionEngine("kv"), CollectionEngine("unknown")} {
		if _, err := CollectionOptionsForEngine(bad, EnginePresetConfig{}); err == nil {
			t.Fatalf("CollectionOptionsForEngine(%q) succeeded, want error", bad)
		}
	}
	if _, err := CollectionOptionsForEngine(EngineDocument, EnginePresetConfig{Columns: cols}); err == nil {
		t.Fatal("CollectionOptionsForEngine(document, columns) succeeded, want error")
	}
	if _, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{Columns: cols}); err == nil {
		t.Fatal("CollectionOptionsForEngine(row, columns) succeeded, want error")
	}
}

func TestCollectionEngineNormalizationConflictsAndNoMutation(t *testing.T) {
	cols := testEngineSampleColumns()
	dir := t.TempDir()
	enableColumnRetainedPlacementCommandWAL(t, dir)
	db, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	// Verify normalization defaults & idempotency across engines and document formats.
	validMetas := []struct {
		name         string
		meta         CollectionMeta
		wantEngine   CollectionEngine
		wantLayout   PrimaryStorageLayout
		wantFormat   DocumentFormat
		wantSidecars bool
	}{
		{
			name:       "legacy_default_keeps_json",
			meta:       CollectionMeta{Name: "legacy"},
			wantEngine: EngineDocument,
			wantLayout: PrimaryLayoutRow,
			wantFormat: DocumentFormatJSON,
		},
		{
			name:       "document_empty_format_defaults_template_v1",
			meta:       CollectionMeta{Name: "doc_def", Options: CollectionOptions{Engine: EngineDocument}},
			wantEngine: EngineDocument,
			wantLayout: PrimaryLayoutRow,
			wantFormat: DocumentFormatTemplateV1,
		},
		{
			name:       "document_explicit_json_preserved",
			meta:       CollectionMeta{Name: "doc_json", Options: CollectionOptions{Engine: EngineDocument, DocumentFormat: DocumentFormatJSON}},
			wantEngine: EngineDocument,
			wantLayout: PrimaryLayoutRow,
			wantFormat: DocumentFormatJSON,
		},
		{
			name:       "row_empty_format_defaults_template_v1",
			meta:       CollectionMeta{Name: "row_def", Options: CollectionOptions{Engine: EngineRow}},
			wantEngine: EngineRow,
			wantLayout: PrimaryLayoutRow,
			wantFormat: DocumentFormatTemplateV1,
		},
		{
			name:       "row_explicit_json_preserved",
			meta:       CollectionMeta{Name: "row_json", Options: CollectionOptions{Engine: EngineRow, DocumentFormat: DocumentFormatJSON}},
			wantEngine: EngineRow,
			wantLayout: PrimaryLayoutRow,
			wantFormat: DocumentFormatJSON,
		},
		{
			name: "hybrid_empty_format_defaults_template_v1",
			meta: CollectionMeta{
				Name: "hyb_def",
				Options: CollectionOptions{
					Engine:         EngineHybrid,
					ColumnSidecars: &ProjectedColumnSidecarsConfig{Columns: cols},
				},
			},
			wantEngine:   EngineHybrid,
			wantLayout:   PrimaryLayoutRow,
			wantFormat:   DocumentFormatTemplateV1,
			wantSidecars: true,
		},
		{
			name: "hybrid_explicit_json_preserved",
			meta: CollectionMeta{
				Name: "hyb_json",
				Options: CollectionOptions{
					Engine:         EngineHybrid,
					DocumentFormat: DocumentFormatJSON,
					ColumnSidecars: &ProjectedColumnSidecarsConfig{Columns: cols},
				},
			},
			wantEngine:   EngineHybrid,
			wantLayout:   PrimaryLayoutRow,
			wantFormat:   DocumentFormatJSON,
			wantSidecars: true,
		},
		{
			name: "column_defaults_primary_layout_shredded",
			meta: CollectionMeta{
				Name: "col_def",
				Options: CollectionOptions{
					Engine: EngineColumn,
					ColumnStore: &ColumnStoreConfig{
						Enabled:         true,
						Columns:         cols,
						RetainedPayload: ColumnRetainedPayloadNonColumn,
					},
				},
			},
			wantEngine: EngineColumn,
			wantLayout: PrimaryLayoutColumnShredded,
			wantFormat: DocumentFormatJSON,
		},
		{
			name:       "vector_plain",
			meta:       CollectionMeta{Name: "vec_plain", Options: CollectionOptions{Engine: EngineVector}},
			wantEngine: EngineVector,
			wantLayout: PrimaryLayoutRow,
			wantFormat: DocumentFormatJSON,
		},
	}

	for _, tc := range validMetas {
		t.Run(tc.name, func(t *testing.T) {
			norm, err := normalizeCollectionMeta(tc.meta)
			if err != nil {
				t.Fatalf("normalizeCollectionMeta: %v", err)
			}
			renorm, err := normalizeCollectionMeta(norm)
			if err != nil {
				t.Fatalf("re-normalizeCollectionMeta: %v", err)
			}
			if !collectionMetaValuesEqual(norm, renorm) {
				t.Fatalf("normalization not idempotent:\nfirst:  %+v\nsecond: %+v", norm, renorm)
			}
			summary := storageLayoutSummaryForMeta(norm)
			if summary.Engine != tc.wantEngine || summary.PrimaryLayout != tc.wantLayout || summary.DocumentFormat != tc.wantFormat || summary.HasColumnSidecars != tc.wantSidecars {
				t.Fatalf("summary=%+v want engine=%q layout=%q format=%q sidecars=%v", summary, tc.wantEngine, tc.wantLayout, tc.wantFormat, tc.wantSidecars)
			}
		})
	}

	// Conflict cases must all fail closed with zero catalog mutation.
	conflictCases := []struct {
		name string
		meta CollectionMeta
		want string
	}{
		{
			name: "unknown_engine",
			meta: CollectionMeta{Name: "bad_unknown", Options: CollectionOptions{Engine: CollectionEngine("bogus")}},
			want: "engine",
		},
		{
			name: "kv_engine_rejected",
			meta: CollectionMeta{Name: "bad_kv", Options: CollectionOptions{Engine: CollectionEngine("kv")}},
			want: "engine",
		},
		{
			name: "document_with_column_shredded",
			meta: CollectionMeta{
				Name: "bad_doc_shred",
				Options: CollectionOptions{
					Engine:        EngineDocument,
					PrimaryLayout: PrimaryLayoutColumnShredded,
					ColumnStore:   &ColumnStoreConfig{Enabled: true, Columns: cols, RetainedPayload: ColumnRetainedPayloadNonColumn},
				},
			},
			want: "conflicts",
		},
		{
			name: "document_with_non_full_column_store",
			meta: CollectionMeta{
				Name: "bad_doc_nonfull",
				Options: CollectionOptions{
					Engine:      EngineDocument,
					ColumnStore: &ColumnStoreConfig{Enabled: true, Columns: cols, RetainedPayload: ColumnRetainedPayloadNonColumn},
				},
			},
			want: "conflicts",
		},
		{
			name: "row_with_column_shredded",
			meta: CollectionMeta{
				Name: "bad_row_shred",
				Options: CollectionOptions{
					Engine:        EngineRow,
					PrimaryLayout: PrimaryLayoutColumnShredded,
					ColumnStore:   &ColumnStoreConfig{Enabled: true, Columns: cols, RetainedPayload: ColumnRetainedPayloadNonColumn},
				},
			},
			want: "conflicts",
		},
		{
			name: "row_with_non_full_column_store",
			meta: CollectionMeta{
				Name: "bad_row_nonfull",
				Options: CollectionOptions{
					Engine:      EngineRow,
					ColumnStore: &ColumnStoreConfig{Enabled: true, Columns: cols, RetainedPayload: ColumnRetainedPayloadNone},
				},
			},
			want: "conflicts",
		},
		{
			name: "column_with_row_layout",
			meta: CollectionMeta{
				Name: "bad_col_row",
				Options: CollectionOptions{
					Engine:        EngineColumn,
					PrimaryLayout: PrimaryLayoutRow,
					ColumnStore:   &ColumnStoreConfig{Enabled: true, Columns: cols, RetainedPayload: ColumnRetainedPayloadNonColumn},
				},
			},
			want: "conflicts",
		},
		{
			name: "column_with_sidecars",
			meta: CollectionMeta{
				Name: "bad_col_sidecar",
				Options: CollectionOptions{
					Engine:         EngineColumn,
					ColumnSidecars: &ProjectedColumnSidecarsConfig{Columns: cols},
				},
			},
			want: "column_sidecars",
		},
		{
			name: "column_without_column_store",
			meta: CollectionMeta{
				Name:    "bad_col_missing",
				Options: CollectionOptions{Engine: EngineColumn},
			},
			want: "column_store",
		},
		{
			name: "column_with_full_retained",
			meta: CollectionMeta{
				Name: "bad_col_full",
				Options: CollectionOptions{
					Engine:      EngineColumn,
					ColumnStore: &ColumnStoreConfig{Enabled: true, Columns: cols, RetainedPayload: ColumnRetainedPayloadFull},
				},
			},
			want: "column_store",
		},
		{
			name: "hybrid_with_column_shredded",
			meta: CollectionMeta{
				Name: "bad_hyb_shred",
				Options: CollectionOptions{
					Engine:        EngineHybrid,
					PrimaryLayout: PrimaryLayoutColumnShredded,
					ColumnStore:   &ColumnStoreConfig{Enabled: true, Columns: cols, RetainedPayload: ColumnRetainedPayloadNonColumn},
				},
			},
			want: "conflicts",
		},
		{
			name: "hybrid_without_sidecars_or_column_store",
			meta: CollectionMeta{
				Name:    "bad_hyb_missing",
				Options: CollectionOptions{Engine: EngineHybrid},
			},
			want: "column_sidecars",
		},
		{
			name: "hybrid_with_non_full_column_store",
			meta: CollectionMeta{
				Name: "bad_hyb_nonfull",
				Options: CollectionOptions{
					Engine:      EngineHybrid,
					ColumnStore: &ColumnStoreConfig{Enabled: true, Columns: cols, RetainedPayload: ColumnRetainedPayloadNonColumn},
				},
			},
			want: "full",
		},
		{
			name: "vector_sidecars_with_column_shredded",
			meta: CollectionMeta{
				Name: "bad_vec_conflict",
				Options: CollectionOptions{
					Engine:         EngineVector,
					PrimaryLayout:  PrimaryLayoutColumnShredded,
					ColumnSidecars: &ProjectedColumnSidecarsConfig{Columns: cols},
				},
			},
			want: "column_sidecars",
		},
		{
			name: "vector_row_with_non_full_column_store",
			meta: CollectionMeta{
				Name: "bad_vec_row_nonfull",
				Options: CollectionOptions{
					Engine:        EngineVector,
					PrimaryLayout: PrimaryLayoutRow,
					ColumnStore:   &ColumnStoreConfig{Enabled: true, Columns: cols, RetainedPayload: ColumnRetainedPayloadNonColumn},
				},
			},
			want: "conflicts",
		},
	}

	for _, tc := range conflictCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := mgr.CreateCollection(&tc.meta); err == nil {
				t.Fatalf("CreateCollection(%s) succeeded, want error containing %q", tc.name, tc.want)
			} else if !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(tc.want)) {
				t.Fatalf("CreateCollection(%s) err=%q, want substring %q", tc.name, err.Error(), tc.want)
			}
			listed, err := mgr.ListCollections()
			if err != nil {
				t.Fatalf("ListCollections: %v", err)
			}
			if len(listed) != 0 {
				t.Fatalf("catalog mutated after failed CreateCollection(%s): got %d collections", tc.name, len(listed))
			}
		})
	}
}

func TestCollectionEngineCreateIdempotencyMismatch(t *testing.T) {
	dir := t.TempDir()
	enableColumnRetainedPlacementCommandWAL(t, dir)
	db, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	docOpts, err := NewDocumentCollectionOptions(DocumentFormatTemplateV1)
	if err != nil {
		t.Fatalf("NewDocumentCollectionOptions: %v", err)
	}
	rowOpts, err := NewRowCollectionOptions(DocumentFormatTemplateV1)
	if err != nil {
		t.Fatalf("NewRowCollectionOptions: %v", err)
	}

	// Create as EngineDocument.
	if _, already, err := mgr.CreateCollectionWithStatus(CollectionMeta{Name: "items", Options: docOpts}); err != nil || already {
		t.Fatalf("first create: already=%v err=%v", already, err)
	}
	// Re-create with identical EngineDocument -> idempotent no-op.
	if _, already, err := mgr.CreateCollectionWithStatus(CollectionMeta{Name: "items", Options: docOpts}); err != nil || !already {
		t.Fatalf("idempotent re-create: already=%v err=%v", already, err)
	}
	// Re-create with EngineRow -> must fail closed!
	if _, _, err := mgr.CreateCollectionWithStatus(CollectionMeta{Name: "items", Options: rowOpts}); err == nil {
		t.Fatal("re-creating EngineDocument collection with EngineRow succeeded, want incompatible schema error")
	}
	// Re-create with legacy EngineDefault -> must fail closed!
	if _, _, err := mgr.CreateCollectionWithStatus(CollectionMeta{
		Name:    "items",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1, PrimaryLayout: PrimaryLayoutRow},
	}); err == nil {
		t.Fatal("re-creating EngineDocument collection with EngineDefault succeeded, want incompatible schema error")
	}

	// Legacy Engine == "" idempotency remains 100% compatible.
	if _, already, err := mgr.CreateCollectionWithStatus(CollectionMeta{Name: "legacy_docs"}); err != nil || already {
		t.Fatalf("legacy first create: already=%v err=%v", already, err)
	}
	if _, already, err := mgr.CreateCollectionWithStatus(CollectionMeta{Name: "legacy_docs"}); err != nil || !already {
		t.Fatalf("legacy idempotent re-create: already=%v err=%v", already, err)
	}
	if _, _, err := mgr.CreateCollectionWithStatus(CollectionMeta{
		Name:    "legacy_docs",
		Options: CollectionOptions{Engine: EngineDocument, DocumentFormat: DocumentFormatJSON},
	}); err == nil {
		t.Fatal("re-creating legacy EngineDefault collection with EngineDocument succeeded, want incompatible schema error")
	}
}

func TestCollectionEngineReopenPersistence(t *testing.T) {
	cols := testEngineSampleColumns()
	dir := t.TempDir()

	docOpts, err := NewDocumentCollectionOptions(DocumentFormatDefault)
	if err != nil {
		t.Fatal(err)
	}
	docJSONOpts, err := NewDocumentCollectionOptions(DocumentFormatJSON)
	if err != nil {
		t.Fatal(err)
	}
	rowOpts, err := NewRowCollectionOptions(DocumentFormatBSON)
	if err != nil {
		t.Fatal(err)
	}
	colOpts, err := NewColumnCollectionOptions(EnginePresetConfig{
		Columns:         cols,
		RetainedPayload: ColumnRetainedPayloadNonColumn,
	})
	if err != nil {
		t.Fatal(err)
	}
	hybOpts, err := NewHybridCollectionOptions(EnginePresetConfig{
		Columns: cols,
	})
	if err != nil {
		t.Fatal(err)
	}
	vecOpts, err := NewVectorCollectionOptions(EnginePresetConfig{})
	if err != nil {
		t.Fatal(err)
	}

	specs := []struct {
		meta         CollectionMeta
		wantEngine   CollectionEngine
		wantLayout   PrimaryStorageLayout
		wantFormat   DocumentFormat
		wantSidecars bool
	}{
		{
			meta:       CollectionMeta{Name: "c_doc", Options: docOpts},
			wantEngine: EngineDocument, wantLayout: PrimaryLayoutRow, wantFormat: DocumentFormatTemplateV1,
		},
		{
			meta:       CollectionMeta{Name: "c_doc_json", Options: docJSONOpts},
			wantEngine: EngineDocument, wantLayout: PrimaryLayoutRow, wantFormat: DocumentFormatJSON,
		},
		{
			meta:       CollectionMeta{Name: "c_row", Options: rowOpts},
			wantEngine: EngineRow, wantLayout: PrimaryLayoutRow, wantFormat: DocumentFormatBSON,
		},
		{
			meta:       CollectionMeta{Name: "c_col", Options: colOpts},
			wantEngine: EngineColumn, wantLayout: PrimaryLayoutColumnShredded, wantFormat: DocumentFormatJSON,
		},
		{
			meta:       CollectionMeta{Name: "c_hyb", Options: hybOpts},
			wantEngine: EngineHybrid, wantLayout: PrimaryLayoutRow, wantFormat: DocumentFormatTemplateV1, wantSidecars: true,
		},
		{
			meta:       CollectionMeta{Name: "c_vec", Options: vecOpts, VectorIndexes: []VectorIndexDefinition{testEngineSampleVectorIndex()}},
			wantEngine: EngineVector, wantLayout: PrimaryLayoutRow, wantFormat: DocumentFormatJSON,
		},
	}

	enableColumnRetainedPlacementCommandWAL(t, dir)
	db, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(db)
	for _, s := range specs {
		if _, err := mgr.CreateCollection(&s.meta); err != nil {
			t.Fatalf("CreateCollection(%s): %v", s.meta.Name, err)
		}
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	// Reopen and verify all 5 engines persisted intact.
	db2, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer func() { _ = db2.Close() }()
	mgr2 := NewCollectionManager(db2)
	defer func() { _ = mgr2.Close() }()

	for _, s := range specs {
		col, err := mgr2.OpenCollection(s.meta.Name)
		if err != nil {
			t.Fatalf("OpenCollection(%s) after reopen: %v", s.meta.Name, err)
		}
		meta := col.Meta()
		if meta.Options.Engine != s.wantEngine {
			t.Fatalf("%s: Meta.Options.Engine=%q, want %q", s.meta.Name, meta.Options.Engine, s.wantEngine)
		}
		summary := col.StorageLayoutSummary()
		if summary.Engine != s.wantEngine || summary.PrimaryLayout != s.wantLayout || summary.DocumentFormat != s.wantFormat || summary.HasColumnSidecars != s.wantSidecars {
			t.Fatalf("%s: summary=%+v, want engine=%q layout=%q format=%q sidecars=%v",
				s.meta.Name, summary, s.wantEngine, s.wantLayout, s.wantFormat, s.wantSidecars)
		}
		if got := InferCollectionEngine(meta); got != s.wantEngine {
			t.Fatalf("%s: InferCollectionEngine=%q, want %q", s.meta.Name, got, s.wantEngine)
		}
	}
}

func TestCollectionEngineInferPrecedence(t *testing.T) {
	cols := testEngineSampleColumns()
	vec := []VectorIndexDefinition{testEngineSampleVectorIndex()}

	cases := []struct {
		name string
		meta CollectionMeta
		want CollectionEngine
	}{
		{
			name: "explicit_engine_normalized_lowercase_wins",
			meta: CollectionMeta{
				Name:          "explicit",
				Options:       CollectionOptions{Engine: CollectionEngine("  ROW ")},
				VectorIndexes: vec,
			},
			want: EngineRow,
		},
		{
			name: "legacy_shredded_with_vector_infers_vector",
			meta: CollectionMeta{
				Name: "shred_vec",
				Options: CollectionOptions{
					ColumnStore: &ColumnStoreConfig{
						Enabled:         true,
						Columns:         cols,
						RetainedPayload: ColumnRetainedPayloadNonColumn,
					},
				},
				VectorIndexes: vec,
			},
			want: EngineVector,
		},
		{
			name: "legacy_shredded_without_vector_infers_column",
			meta: CollectionMeta{
				Name: "shred_col",
				Options: CollectionOptions{
					ColumnStore: &ColumnStoreConfig{
						Enabled:         true,
						Columns:         cols,
						RetainedPayload: ColumnRetainedPayloadNonColumn,
					},
				},
			},
			want: EngineColumn,
		},
		{
			name: "legacy_sidecars_normalized_beats_vector",
			meta: CollectionMeta{
				Name: "hyb_norm",
				Options: CollectionOptions{
					ColumnStore: &ColumnStoreConfig{
						Enabled:         true,
						Columns:         cols,
						RetainedPayload: ColumnRetainedPayloadFull,
					},
				},
				VectorIndexes: vec,
			},
			want: EngineHybrid,
		},
		{
			name: "legacy_sidecars_unnormalized_infers_hybrid",
			meta: CollectionMeta{
				Name: "hyb_raw",
				Options: CollectionOptions{
					ColumnSidecars: &ProjectedColumnSidecarsConfig{Columns: cols},
				},
			},
			want: EngineHybrid,
		},
		{
			name: "legacy_row_with_vector_infers_vector",
			meta: CollectionMeta{
				Name:          "row_vec",
				VectorIndexes: vec,
			},
			want: EngineVector,
		},
		{
			name: "legacy_plain_row_infers_document",
			meta: CollectionMeta{
				Name: "plain",
			},
			want: EngineDocument,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := InferCollectionEngine(tc.meta)
			if got != tc.want {
				t.Fatalf("InferCollectionEngine = %q, want %q", got, tc.want)
			}
			summary := storageLayoutSummaryForMeta(tc.meta)
			if summary.Engine != tc.want {
				t.Fatalf("StorageLayoutSummary.Engine = %q, want %q", summary.Engine, tc.want)
			}
		})
	}
}

func TestEnginePresetJSONLImportExportPreservesExplicitJSON(t *testing.T) {
	srcDB, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), CommandWAL: true})
	if err != nil {
		t.Fatalf("open src db: %v", err)
	}
	defer func() { _ = srcDB.Close() }()
	srcMgr := NewCollectionManager(srcDB)

	docJSONOpts, err := NewDocumentCollectionOptions(DocumentFormatJSON)
	if err != nil {
		t.Fatalf("NewDocumentCollectionOptions(json): %v", err)
	}
	rowJSONOpts, err := NewRowCollectionOptions(DocumentFormatJSON)
	if err != nil {
		t.Fatalf("NewRowCollectionOptions(json): %v", err)
	}
	hybridJSONOpts, err := NewHybridCollectionOptions(EnginePresetConfig{
		DocumentFormat: DocumentFormatJSON,
		Columns:        testEngineSampleColumns(),
	})
	if err != nil {
		t.Fatalf("NewHybridCollectionOptions(json): %v", err)
	}
	docT1Opts, err := NewDocumentCollectionOptions(DocumentFormatDefault)
	if err != nil {
		t.Fatalf("NewDocumentCollectionOptions(default): %v", err)
	}

	cases := []struct {
		name       string
		opts       CollectionOptions
		wantEngine CollectionEngine
		wantFmt    DocumentFormat
		wantRetEnc ColumnRetainedPayloadEncoding
	}{
		{name: "docs_json", opts: docJSONOpts, wantEngine: EngineDocument, wantFmt: DocumentFormatJSON},
		{name: "rows_json", opts: rowJSONOpts, wantEngine: EngineRow, wantFmt: DocumentFormatJSON},
		{name: "hybrid_json", opts: hybridJSONOpts, wantEngine: EngineHybrid, wantFmt: DocumentFormatJSON, wantRetEnc: ColumnRetainedPayloadEncodingJSON},
		{name: "docs_t1", opts: docT1Opts, wantEngine: EngineDocument, wantFmt: DocumentFormatTemplateV1},
	}

	sampleDoc := []byte(`{"row_id":42,"kind":"acme","note":"hello"}`)
	insertedIDs := make(map[string][]byte, len(cases))
	for _, tc := range cases {
		if _, err := srcMgr.CreateCollection(&CollectionMeta{Name: tc.name, Options: tc.opts}); err != nil {
			t.Fatalf("create %s: %v", tc.name, err)
		}
		col, err := srcMgr.OpenCollection(tc.name)
		if err != nil {
			t.Fatalf("open %s: %v", tc.name, err)
		}
		id := []byte("id-1")
		if tc.wantFmt == DocumentFormatTemplateV1 {
			var enc TemplateV1Encoder
			raw, encErr := enc.EncodeDocument([]string{"kind", "note", "row_id"}, []any{"acme", "hello", int64(42)})
			if encErr != nil {
				t.Fatalf("encode template-v1 %s: %v", tc.name, encErr)
			}
			if _, err := col.InsertBatchWithTemplateV1Encoder([][]byte{id}, [][]byte{raw}, &enc); err != nil {
				t.Fatalf("insert template-v1 %s: %v", tc.name, err)
			}
		} else {
			if _, err := col.Insert(id, sampleDoc); err != nil {
				t.Fatalf("insert %s: %v", tc.name, err)
			}
		}
		insertedIDs[tc.name] = id
	}

	var buf bytes.Buffer
	if _, err := ExportManagerJSONL(srcMgr, &buf, ExportJSONLOptions{}); err != nil {
		t.Fatalf("ExportManagerJSONL: %v", err)
	}

	// 1. Default round-trip must preserve explicit JSON and template-v1 across all presets.
	dstDB, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), CommandWAL: true})
	if err != nil {
		t.Fatalf("open dst db: %v", err)
	}
	defer func() { _ = dstDB.Close() }()
	dstMgr := NewCollectionManager(dstDB)

	importStats, err := ImportManagerJSONL(dstMgr, bytes.NewReader(buf.Bytes()), ImportJSONLOptions{})
	if err != nil {
		t.Fatalf("ImportManagerJSONL default: %v", err)
	}
	for _, tc := range cases {
		if got := importStats.CollectionFormats[tc.name]; got != tc.wantFmt {
			t.Fatalf("%s: stats CollectionFormats=%q, want %q", tc.name, got, tc.wantFmt)
		}
		col, err := dstMgr.OpenCollection(tc.name)
		if err != nil {
			t.Fatalf("open imported %s: %v", tc.name, err)
		}
		meta := col.Meta()
		if meta.Options.Engine != tc.wantEngine {
			t.Fatalf("%s: imported Engine=%q, want %q", tc.name, meta.Options.Engine, tc.wantEngine)
		}
		if meta.Options.DocumentFormat != tc.wantFmt {
			t.Fatalf("%s: imported DocumentFormat=%q, want %q", tc.name, meta.Options.DocumentFormat, tc.wantFmt)
		}
		if tc.wantRetEnc != "" {
			if meta.Options.ColumnStore == nil || meta.Options.ColumnStore.RetainedPayloadEncoding != tc.wantRetEnc {
				t.Fatalf("%s: imported RetainedPayloadEncoding=%v, want %q", tc.name, meta.Options.ColumnStore, tc.wantRetEnc)
			}
		}
		gotDoc, err := col.Get(insertedIDs[tc.name])
		if err != nil {
			t.Fatalf("get imported %s: %v", tc.name, err)
		}
		if tc.wantFmt == DocumentFormatTemplateV1 {
			if !bytes.HasPrefix(gotDoc, []byte("TD1D")) {
				t.Fatalf("%s: expected TD1D payload, got %q", tc.name, string(gotDoc))
			}
		} else if !bytes.Contains(gotDoc, []byte(`"kind":"acme"`)) || !bytes.Contains(gotDoc, []byte(`"row_id":42`)) {
			t.Fatalf("%s: unexpected imported doc %s", tc.name, string(gotDoc))
		}
	}

	// 2. Explicit TargetDocumentFormat=json override on EngineDocument(template-v1) must persist json.
	overrideDB, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), CommandWAL: true})
	if err != nil {
		t.Fatalf("open override db: %v", err)
	}
	defer func() { _ = overrideDB.Close() }()
	overrideMgr := NewCollectionManager(overrideDB)

	overrideStats, err := ImportManagerJSONL(overrideMgr, bytes.NewReader(buf.Bytes()), ImportJSONLOptions{
		TargetDocumentFormat: DocumentFormatJSON,
	})
	if err != nil {
		t.Fatalf("ImportManagerJSONL TargetDocumentFormat=json: %v", err)
	}
	for _, tc := range cases {
		if got := overrideStats.CollectionFormats[tc.name]; got != DocumentFormatJSON {
			t.Fatalf("%s (override): stats CollectionFormats=%q, want json", tc.name, got)
		}
		col, err := overrideMgr.OpenCollection(tc.name)
		if err != nil {
			t.Fatalf("open override %s: %v", tc.name, err)
		}
		if got := col.Meta().Options.DocumentFormat; got != DocumentFormatJSON {
			t.Fatalf("%s (override): imported DocumentFormat=%q, want json", tc.name, got)
		}
		if tc.wantRetEnc != "" {
			if col.Meta().Options.ColumnStore == nil || col.Meta().Options.ColumnStore.RetainedPayloadEncoding != ColumnRetainedPayloadEncodingJSON {
				t.Fatalf("%s (override): imported RetainedPayloadEncoding=%v, want json", tc.name, col.Meta().Options.ColumnStore)
			}
		}
		gotDoc, err := col.Get(insertedIDs[tc.name])
		if err != nil {
			t.Fatalf("get override %s: %v", tc.name, err)
		}
		if bytes.HasPrefix(gotDoc, []byte("TD1D")) || !bytes.Contains(gotDoc, []byte(`"kind":"acme"`)) || !bytes.Contains(gotDoc, []byte(`"row_id":42`)) {
			t.Fatalf("%s (override): expected JSON payload, got %q", tc.name, string(gotDoc))
		}
	}
}
