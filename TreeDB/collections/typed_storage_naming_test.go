package collections

import (
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
	"unicode/utf8"
)

func typedStorageRepoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("get working directory: %v", err)
	}
	for dir := filepath.Clean(wd); ; dir = filepath.Dir(dir) {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			if _, err := os.Stat(filepath.Join(dir, "TreeDB", "docs", "spec", "typed-storage-naming.md")); err == nil {
				return dir
			}
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("find repo root from %s: go.mod with typed-storage spec not found", wd)
		}
	}
}

func readTypedStorageNamingDoc(t *testing.T) string {
	t.Helper()
	path := filepath.Join(typedStorageRepoRoot(t), "TreeDB", "docs", "spec", "typed-storage-naming.md")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read typed-storage naming doc: %v", err)
	}
	return string(data)
}

func readTypedStorageSpecREADME(t *testing.T) string {
	t.Helper()
	path := filepath.Join(typedStorageRepoRoot(t), "TreeDB", "docs", "spec", "README.md")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read typed-storage spec README: %v", err)
	}
	return string(data)
}

func requireDocContains(t *testing.T, doc string, needles ...string) {
	t.Helper()
	for _, needle := range needles {
		if !strings.Contains(doc, needle) {
			t.Fatalf("typed-storage naming doc missing %q", needle)
		}
	}
}

func TestTypedStorageNamingVocabulary(t *testing.T) {
	doc := readTypedStorageNamingDoc(t)

	requireDocContains(t, doc,
		"`typed storage` is the umbrella name",
		"`typed storage`",
		"`typed-row storage` / `typed_row_asset`",
		"`typed-column storage` / `typed_column_part`",
		"`retained document` / `document_payload`",
		"`derived accelerator`",
		"Do not use \"column "+"store\" as the umbrella name",
	)
}

func TestTypedStorageFieldOwnerVocabulary(t *testing.T) {
	doc := readTypedStorageNamingDoc(t)

	requireDocContains(t, doc,
		"Authoritative field owners are only:",
		"`retained_document` / `document_payload`",
		"`typed_row_asset`",
		"`typed_column_part`",
	)

	if strings.Contains(doc, "`derived_accelerator` is an authoritative") {
		t.Fatalf("typed-storage naming doc must not describe derived_accelerator as authoritative")
	}
}

func TestTypedStorageVocabularyMatchesConstants(t *testing.T) {
	doc := readTypedStorageNamingDoc(t)
	rows := []string{
		fmt.Sprintf("| `%s` | `%s` |", "TypedStorageOwnerRetainedDocument", TypedStorageOwnerRetainedDocument),
		"| `document_payload` alias | `document_payload` |",
		fmt.Sprintf("| `%s` | `%s` |", "TypedStorageOwnerRowAsset", TypedStorageOwnerRowAsset),
		fmt.Sprintf("| `%s` | `%s` |", "TypedStorageOwnerColumnPart", TypedStorageOwnerColumnPart),
		fmt.Sprintf("| `%s` | `%s` |", "TypedStorageAssetClassDerivedAccelerator", TypedStorageAssetClassDerivedAccelerator),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueBool", ColumnStoreValueBool),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueInt64", ColumnStoreValueInt64),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueFloat32", ColumnStoreValueFloat32),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueDouble", ColumnStoreValueDouble),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueString", ColumnStoreValueString),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueInt8", ColumnStoreValueInt8),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueUint8", ColumnStoreValueUint8),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueInt16", ColumnStoreValueInt16),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueUint16", ColumnStoreValueUint16),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueInt32", ColumnStoreValueInt32),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueUint32", ColumnStoreValueUint32),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueUint64", ColumnStoreValueUint64),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueFloat16", ColumnStoreValueFloat16),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueBFloat16", ColumnStoreValueBFloat16),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueUint8Vector", ColumnStoreValueUint8Vector),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueInt8Vector", ColumnStoreValueInt8Vector),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueUint16Vector", ColumnStoreValueUint16Vector),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueInt16Vector", ColumnStoreValueInt16Vector),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueUint32Vector", ColumnStoreValueUint32Vector),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueInt32Vector", ColumnStoreValueInt32Vector),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueUint64Vector", ColumnStoreValueUint64Vector),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueInt64Vector", ColumnStoreValueInt64Vector),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueFloat16Vector", ColumnStoreValueFloat16Vector),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueBFloat16Vector", ColumnStoreValueBFloat16Vector),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueFloat32Vector", ColumnStoreValueFloat32Vector),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueFloat64Vector", ColumnStoreValueFloat64Vector),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueByteVector", ColumnStoreValueByteVector),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValuePackedBitVector", ColumnStoreValuePackedBitVector),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValuePackedUint2Vector", ColumnStoreValuePackedUint2Vector),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValuePackedUint4Vector", ColumnStoreValuePackedUint4Vector),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueUint32List", ColumnStoreValueUint32List),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueBytes", ColumnStoreValueBytes),
		fmt.Sprintf("| `%s` | `%s` |", "Column"+"StoreValueAdjacencyList", ColumnStoreValueAdjacencyList),
	}
	for _, want := range rows {
		if !strings.Contains(doc, want) {
			t.Fatalf("typed-storage naming doc missing code vocabulary row %q", want)
		}
	}
}

func TestTypedStorageDerivedAcceleratorsAreNotAuthoritative(t *testing.T) {
	doc := readTypedStorageNamingDoc(t)

	requireDocContains(t, doc,
		"`derived_accelerator` is a classification only",
		"must not silently become a second source of truth",
		"dictionary-code assets",
		"int64-values assets",
		"aggregate metadata",
		"vector graph assets",
		"read caches and decoded metadata caches",
	)

	for _, row := range []string{
		"| dictionary-code assets | `derived_accelerator` |",
		"| int64-values assets | `derived_accelerator` |",
		"| aggregate metadata | `derived_accelerator` |",
		"| vector graph assets | `derived_accelerator` |",
		"| read caches and decoded metadata caches | `derived_accelerator` |",
	} {
		if !strings.Contains(doc, row) {
			t.Fatalf("typed-storage naming doc missing derived accelerator row %q", row)
		}
	}
}

func TestTypedStorageLegacyNameInventoryTable(t *testing.T) {
	doc := readTypedStorageNamingDoc(t)

	requireDocContains(t, doc,
		"## Legacy Name Inventory",
		"rg -n \""+typedStorageLegacyNamePatternText()+"\" TreeDB docs experiments",
		"| Path | Symbol/text | Current meaning | Classification | Action | Deferral reason |",
		"`TreeDB/collections/api.go`",
		"`Column"+"StoreConfig`",
		"`experiments/colgranule/**`",
		"true typed-column terminology",
		"compatibility-retained",
		"deferred",
		"TestTypedStorageLegacyNameAllowlistIsComplete",
	)
}

func TestTypedStorageLegacyNamesRemainClassified(t *testing.T) {
	doc := readTypedStorageNamingDoc(t)

	requireDocContains(t, doc,
		"## PR 2 Umbrella Rename Cleanup",
		"Issue #1752 is a naming cleanup only",
		"Public/exported `Column"+"Store*` names remain compatibility-retained",
		"Remaining legacy names must fall into one of these classes:",
		"| compatibility-retained |",
		"| true typed-column terminology |",
		"| deferred |",
		"Public API compatibility; do not remove in PR 2",
	)

	for _, class := range []string{"compatibility-retained", "true typed-column terminology", "deferred"} {
		if !strings.Contains(doc, class) {
			t.Fatalf("typed-storage naming doc missing legacy class %q", class)
		}
	}
}

func TestTypedStorageLegacyNameAllowlistIsComplete(t *testing.T) {
	actual := scanTypedStorageLegacyNameUsage(t)
	expected := make(map[string]typedStorageLegacyNameAllowlistEntry, len(typedStorageLegacyNameAllowlist))
	var problems []string
	for _, entry := range typedStorageLegacyNameAllowlist {
		if entry.path == "" || entry.classification == "" {
			problems = append(problems, fmt.Sprintf("invalid empty allowlist entry: %+v", entry))
			continue
		}
		if _, ok := typedStorageLegacyNameClassifications[entry.classification]; !ok {
			problems = append(problems, fmt.Sprintf("%s uses unknown classification %q", entry.path, entry.classification))
		}
		if prior, ok := expected[entry.path]; ok {
			problems = append(problems, fmt.Sprintf("duplicate allowlist entry for %s: %+v and %+v", entry.path, prior, entry))
			continue
		}
		expected[entry.path] = entry
	}

	for path, usage := range actual {
		entry, ok := expected[path]
		if !ok {
			problems = append(problems, fmt.Sprintf("unclassified legacy-name usage in %s: %d matching lines, %d occurrences", path, usage.matchingLines, usage.occurrences))
			continue
		}
		if usage.matchingLines != entry.matchingLines || usage.occurrences != entry.occurrences {
			problems = append(problems, fmt.Sprintf("legacy-name usage drift in %s (%s): got %d matching lines/%d occurrences, want %d/%d", path, entry.classification, usage.matchingLines, usage.occurrences, entry.matchingLines, entry.occurrences))
		}
	}
	for path, entry := range expected {
		if _, ok := actual[path]; !ok {
			problems = append(problems, fmt.Sprintf("allowlist entry %s (%s) has no current matches", path, entry.classification))
		}
	}
	if len(problems) > 0 {
		sort.Strings(problems)
		t.Fatalf("typed-storage legacy-name allowlist is stale:\n%s\nRun `rg -n %q TreeDB docs`, then classify each changed match before updating this allowlist.", strings.Join(problems, "\n"), typedStorageLegacyNamePatternText())
	}
}

func TestTypedStorageSpecLinksResolve(t *testing.T) {
	repoRoot := typedStorageRepoRoot(t)
	specDir := filepath.Join(repoRoot, "TreeDB", "docs", "spec")
	docs := []string{
		filepath.Join(specDir, "typed-storage-naming.md"),
		filepath.Join(specDir, "README.md"),
	}
	var problems []string
	for _, docPath := range docs {
		data, err := os.ReadFile(docPath)
		if err != nil {
			t.Fatalf("read %s: %v", docPath, err)
		}
		refs := typedStorageMarkdownReferences(string(data))
		if len(refs) == 0 {
			problems = append(problems, fmt.Sprintf("%s has no markdown/spec references to validate", filepath.ToSlash(docPath)))
			continue
		}
		for _, ref := range refs {
			if ok := typedStorageMarkdownReferenceResolves(repoRoot, filepath.Dir(docPath), ref); !ok {
				problems = append(problems, fmt.Sprintf("%s references missing markdown path %q", filepath.ToSlash(docPath), ref))
			}
		}
	}
	readme := readTypedStorageSpecREADME(t)
	requireDocContains(t, readme,
		"`TreeDB/docs/spec/typed-storage-naming.md`",
		"Typed physical storage vocabulary",
		"`typed-storage-naming.md`; the #1753 typed-column transplant scope is recorded",
	)
	if len(problems) > 0 {
		sort.Strings(problems)
		t.Fatalf("typed-storage spec link validation failed:\n%s", strings.Join(problems, "\n"))
	}
}

func TestTypedStoragePR0RuntimeBoundary(t *testing.T) {
	doc := readTypedStorageNamingDoc(t)

	requireDocContains(t, doc,
		"## PR 0 Runtime Boundary",
		"no durable typed-column part format",
		"no `Column"+"StoreConfig` removal",
		"no public API break",
		"no query planner change",
		"no production data-path behavior change",
		"no #1736 resource-manager behavior change",
	)
}

func TestTypedStorageNamingRuntimeBoundary(t *testing.T) {
	doc := readTypedStorageNamingDoc(t)

	requireDocContains(t, doc,
		"## Naming Regression Test Boundary",
		"Issue #1773 adds regression coverage for this naming contract only",
		"limited to docs, tests, and process evidence",
		"repo-scan allowlist updates",
		"spec link checks",
		"code-vocabulary alignment checks",
		"must move to a separate implementation tracker",
	)
}

type typedStorageLegacyNameClassification string

const (
	typedStorageLegacyCompatibility typedStorageLegacyNameClassification = "compatibility-retained"
	typedStorageLegacyDerived       typedStorageLegacyNameClassification = "derived accelerator"
	typedStorageLegacyDeferred      typedStorageLegacyNameClassification = "deferred"
	typedStorageLegacyTrueColumn    typedStorageLegacyNameClassification = "true typed-column terminology"
)

var typedStorageLegacyNameClassifications = map[typedStorageLegacyNameClassification]struct{}{
	typedStorageLegacyCompatibility: {},
	typedStorageLegacyDerived:       {},
	typedStorageLegacyDeferred:      {},
	typedStorageLegacyTrueColumn:    {},
}

type typedStorageLegacyNameAllowlistEntry struct {
	path           string
	classification typedStorageLegacyNameClassification
	matchingLines  int
	occurrences    int
}

var typedStorageLegacyNameAllowlist = []typedStorageLegacyNameAllowlistEntry{
	// Bulk-ingest index.db bloat regression consumes retained public schema
	// config and value-type names for pure-columnar (-omit-pk-index) ingest.
	{path: "TreeDB/collections/bulk_ingest_index_bloat_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 7, occurrences: 8},
	// Unique-cursor typed controls consume retained public schema metadata
	// to select explicit row ownership.
	{path: "TreeDB/collections/native_unique_cursor_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	// Source preflight consumes the retained public schema field; its refusal
	// fixtures use the public configuration and value-type names.
	{path: "TreeDB/collections/document_ingestion.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/document_ingestion_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 5, occurrences: 12},
	// Pending-part and producer-admission fixtures configure typed ownership
	// through the retained public schema, without adding storage vocabulary.
	{path: "TreeDB/collections/native_ordinary_columngraph_pending_capacity_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 21, occurrences: 25},
	{path: "TreeDB/collections/native_producer_admission_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 4},
	// History-expiry graph coverage uses the retained public configuration and
	// value-type names to establish the ordinary typed-column insertion route.
	{path: "TreeDB/collections/native_insert_history_expiry_controls_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 4},
	// Trusted-projection expiry coverage consumes the same public configuration,
	// manifest metadata and vector value-type compatibility symbols.
	{path: "TreeDB/collections/native_insert_history_expiry_projection_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 5, occurrences: 6},
	// Syntax-precedence controls exercise retained schema names, including
	// the disabled-schema test label, rather than a new storage umbrella.
	{path: "TreeDB/collections/native_create_syntax_precedence_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 7},
	{path: "TreeDB/collections/whole_request_validation_precedence_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 4},
	// Nativewire syntax and V5/V6/V7 controls use retained public schema and
	// value-type symbols, including hostile physical-authority declarations.
	{path: "TreeDB/nativewire/client_collection_syntax_precedence_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 13},
	// Modern DDL, hybrid admission and pressure tests consume the retained
	// public typed-schema configuration; they do not introduce storage owners.
	{path: "TreeDB/collections/column_graph_ddl.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/native_scalar_pressure_gate_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 4},
	// Retirement controls and the application source collection configure the
	// supported graph path through the retained public typed-schema API.
	{path: "TreeDB/cmd/treedb_rag_benchmark/application_runner.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 4},
	{path: "TreeDB/collections/native_text_sizing_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 4},
	{path: "TreeDB/mongo_gateway/vector_retirement_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 4},
	{path: "TreeDB/nativewire/create_unsupported_profile_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 4},
	{path: "TreeDB/collections/native_ordinary_columngraph_publication_fault_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 5},
	// Leaf-pack fixtures retain public compatibility schema fields and metadata.
	{path: "TreeDB/caching/cow_leaf_native_graph_only_regression_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 4},
	{path: "TreeDB/collections/native_leaf_pack_graph_refresh_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	// Captured graph handoff and preassignment controls consume retained public
	// schema types, declared columns, and durable manifest/profile fields.
	{path: "TreeDB/collections/native_graph_handoff_public_witness_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 6},
	{path: "TreeDB/collections/native_ordinary_columngraph_handoff_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/native_ordinary_columngraph_preassignment_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/internal/raftapply/vector_strategy_retirement_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 4},
	// Native ordinary graph/scan and raw-image fixtures consume retained public
	// configuration/value names; derived assets remain non-authoritative.
	{path: "TreeDB/collections/column_vector_graph_raw_ordinal_image_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 10, occurrences: 11},
	{path: "TreeDB/collections/column_vector_graph_typed_projection_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 10, occurrences: 11},
	{path: "TreeDB/collections/native_collection_scan.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/native_fresh_vector_state_capacity_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 4},
	{path: "TreeDB/collections/native_ordinary_columngraph.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 3},
	{path: "TreeDB/collections/native_ordinary_columngraph_asset_capacity_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/native_ordinary_columngraph_optimize_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 10},
	{path: "TreeDB/collections/native_ordinary_columngraph_phase_capacity.go", classification: typedStorageLegacyCompatibility, matchingLines: 10, occurrences: 11},
	{path: "TreeDB/collections/native_ordinary_columngraph_phase_capacity_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 5, occurrences: 6},
	{path: "TreeDB/collections/native_ordinary_columngraph_projection_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 11, occurrences: 18},
	{path: "TreeDB/collections/native_ordinary_columngraph_read.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/native_ordinary_columngraph_search.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/native_typed_construction_pressure_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 7},
	{path: "TreeDB/collections/native_vector_graph_plan_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 4},
	{path: "TreeDB/documentservice/ordinary_columngraph_native_crash_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	// The public lifecycle cost control observes retained manifest metadata.
	{path: "TreeDB/documentservice/ordinary_columngraph_native_lifecycle_bench_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	// Full retention, ordinary typed UPDATE and captured physical queries reuse
	// the retained public schema/scan APIs; their fixtures preserve those names.
	{path: "TreeDB/collections/native_column_physical_query.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/native_json_read.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/native_typed_update.go", classification: typedStorageLegacyCompatibility, matchingLines: 6, occurrences: 6},
	{path: "TreeDB/native_column_physical_query_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 7, occurrences: 8},
	{path: "TreeDB/native_column_update_batch_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 6, occurrences: 7},
	{path: "TreeDB/native_full_retained_public_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 5},
	{path: "TreeDB/native_full_update_batch_public_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 5},
	{path: "TreeDB/native_full_store_rewrite_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 7, occurrences: 8},
	{path: "TreeDB/native_prepared_insert_three_aggregate_lifecycle_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 7, occurrences: 8},
	// Native typed maintenance uses the retained public compaction/configuration
	// names; its bridge, cancellation and public fixtures retain API compatibility.
	{path: "TreeDB/native_prepared_insert_two_column_lifecycle_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 5},
	{path: "TreeDB/native_column_compaction_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 12, occurrences: 15},
	{path: "TreeDB/native_column_compaction_refusal_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 3},
	{path: "TreeDB/db/native_semantic_state.go", classification: typedStorageLegacyCompatibility, matchingLines: 10, occurrences: 13},
	{path: "TreeDB/collections/native_column_compaction_cancel_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 6, occurrences: 9},
	{path: "TreeDB/collections/native_column_compaction.go", classification: typedStorageLegacyCompatibility, matchingLines: 17, occurrences: 20},
	{path: "TreeDB/caching/cow_flush.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 4},
	{path: "TreeDB/caching/cow_checkpoint.go", classification: typedStorageLegacyCompatibility, matchingLines: 6, occurrences: 7},
	// Native typed construction, reads and replay consume the retained public
	// schema API. Dependency and recovery fixtures use that same configuration.
	// Multi-column accounting and reconstruction iterate that schema and reuse
	// the maintained physical publication API; these names remain compatibility
	// obligations rather than new terminology for native ownership.
	{path: "TreeDB/collections/column_asset_dependency_directory_v2_rewrite_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 4},
	{path: "TreeDB/collections/column_manifest_dependency_directory_v2_repeat_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 4},
	{path: "TreeDB/collections/native_existing_column_build_failure_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 6, occurrences: 8},
	// The handoff fixture constructs typed-row storage through the retained
	// public schema API to pause an unrelated native build.
	{path: "TreeDB/collections/native_named_domain_handoff_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 4},
	// Deterministic document apply and advisory preflight check the retained
	// schema field to refuse typed roles before original canonical assignment.
	{path: "TreeDB/collections/native_command_wal_apply.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 4},
	{path: "TreeDB/collections/native_bson_set.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	// Catalog flush projects the retained typed configuration from its exact
	// captured schema, preserving accepted physical manifest outputs.
	{path: "TreeDB/collections/native_catalog_source.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/native_json_composite_replay.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/native_json_indexes.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/native_json_insert.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 3},
	{path: "TreeDB/collections/native_json_public.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	// Native V2 text eligibility consumes the retained public typed-schema field.
	{path: "TreeDB/collections/native_text_plan.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/native_json_rows.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/native_json_txn.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	// Scalar index DROP consumes the retained schema field, preserving physical
	// manifest progress while changing only eligible typed index declarations.
	// Declared-column CREATE remains refused in foreground and replay.
	{path: "TreeDB/collections/native_index_ddl.go", classification: typedStorageLegacyCompatibility, matchingLines: 10, occurrences: 11},
	// Existing native documents select ordinary semantics using the retained
	// public schema field; this does not introduce a physical storage owner.
	{path: "TreeDB/collections/native_existing.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	// Producer scheduling uses the retained public typed-schema declaration;
	// the frozen log preserves the inventory test's original subtest names.
	{path: "TreeDB/collections/native_producer_gate_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 5},
	{path: "TreeDB/docs/benchmarks/native-service-write-5242/20261026-2354/cold-repair/cold-inventory1.log", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 6},
	// Constructor and write-domain docs describe compatibility with that same
	// public schema field and the existing statistics eligibility boundary.
	{path: "TreeDB/docs/document-service-native-constructor.md", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/docs/spec/collections-write-domain.md", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/docs/spec/contracts.md", classification: typedStorageLegacyCompatibility, matchingLines: 8, occurrences: 8},
	{path: "TreeDB/collections/native_index_ddl_replay.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 4},
	// Native source/graph adapters consume the retained public physical schema.
	{path: "TreeDB/collections/command_wal.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 4},
	{path: "TreeDB/collections/native_vector_graph.go", classification: typedStorageLegacyCompatibility, matchingLines: 20, occurrences: 20},
	{path: "TreeDB/collections/native_vector_graph_replay.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/native_vector_graph_rebuild_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 5, occurrences: 6},
	{path: "TreeDB/collections/native_source_directory_v2.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/native_source_import_v2.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 5},
	{path: "TreeDB/native_vector_source_import_v2_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 5, occurrences: 6},
	{path: "TreeDB/collections/native_typed_materialize.go", classification: typedStorageLegacyCompatibility, matchingLines: 29, occurrences: 31},
	// Public span controls configure and inspect the retained typed schema API.
	{path: "TreeDB/collections/native_typed_final_span_public_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 7, occurrences: 14},
	// Public pressure and default-strategy controls use the retained exported API.
	{path: "TreeDB/collections/native_pressure_drain_public_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 4},
	// Vector DDL schema recapture configures its real public-path fixture with
	// the retained exported configuration and typed-column value API.
	{path: "TreeDB/collections/native_vector_ddl_revalidation_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 4},
	{path: "TreeDB/documentservice/default_strategy_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 3},
	// Native typed scalar indexes consume the retained declared-column API;
	// their values share the maintained typed encoder, not another row owner.
	{path: "TreeDB/collections/native_typed_index.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 3},
	// The captured-build DROP control uses the retained public typed schema.
	{path: "TreeDB/collections/native_typed_index_drop_handoff_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 5},
	{path: "TreeDB/collections/native_typed_read.go", classification: typedStorageLegacyCompatibility, matchingLines: 6, occurrences: 6},
	{path: "TreeDB/collections/native_typed_state.go", classification: typedStorageLegacyCompatibility, matchingLines: 6, occurrences: 8},
	{path: "TreeDB/collections/native_typed_txn.go", classification: typedStorageLegacyCompatibility, matchingLines: 14, occurrences: 15},
	// Grouped native typed updates and their controls use the retained public
	// physical schema; no alternate collection representation is introduced.
	{path: "TreeDB/collections/native_typed_upsert_group.go", classification: typedStorageLegacyCompatibility, matchingLines: 7, occurrences: 7},
	{path: "TreeDB/collections/native_typed_upsert_group_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 5},
	{path: "TreeDB/collections/omit_pk_sortkey_6720_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 56, occurrences: 76},
	{path: "TreeDB/collections/covering_helpers.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/native_typed_upsert_group_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 5},
	{path: "TreeDB/collections/public_dependency_directory_cost_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 2},
	{path: "TreeDB/native_existing_column_pending_replay_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 7, occurrences: 11},
	{path: "TreeDB/native_existing_typed_multicolumn_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 5},
	// Typed DROP replay checks the original public physical configuration.
	{path: "TreeDB/native_typed_index_drop_replay_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	// The R1 user guide names the retained public logical compaction API.
	{path: "TreeDB/docs/guides/typed-row-store.md", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	// R1 logical folding measures the retained public compaction API.
	{path: "TreeDB/collections/r1_lifecycle_5060_maintenance_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 4},
	{path: "TreeDB/docs/spec/r1-row-lifecycle.md", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	// Indexed mutation fixtures use the retained public schema and value types.
	{path: "TreeDB/collections/r1_mutation_5059_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 10},
	// R1 lifecycle construction uses the retained public configuration and
	// scalar type names to append a valid unpublished maintenance candidate.
	{path: "TreeDB/collections/r1_lifecycle_5060_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 5, occurrences: 5},
	// Prepared source capture, metadata codecs and their fixtures consume the
	// retained public typed-column schema and normalization API.
	{path: "TreeDB/collections/column_store_wire_v1.go", classification: typedStorageLegacyCompatibility, matchingLines: 13, occurrences: 15},
	{path: "TreeDB/collections/column_store_wire_v1_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 23, occurrences: 27},
	{path: "TreeDB/collections/vector_partition_prepare_v1.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 3},
	{path: "TreeDB/db/vector_prepare_ownership_external_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 4},
	{path: "TreeDB/internal/nativewire/deterministic.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 2},
	{path: "TreeDB/internal/raftapply/column_store_create_v6_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 9},
	{path: "TreeDB/internal/raftapply/create_collection.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 3},
	// Logical digests and their reconstruction fixture read the retained public
	// typed-storage configuration and value-type API.
	{path: "TreeDB/internal/raftapply/logical_digest.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/internal/raftapply/logical_digest_column_scan_v1_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 5},
	{path: "TreeDB/internal/raftfsm/vector_prepare_storage_order_v1_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 4},
	// Full text metadata composes the retained typed-column schema APIs and
	// documents unchanged V5/V6 compatibility; it adds no storage owner.
	{path: "TreeDB/nativewire/text_metadata_v7_mixed_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 5},
	{path: "TreeDB/docs/spec/native-wire-protocol.md", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/nativewire/column_store_metadata_v6_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 21, occurrences: 28},
	{path: "TreeDB/nativewire/fixed_peer_vector_prepare_v1_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 5, occurrences: 7},
	{path: "TreeDB/nativewire/fixed_peer_vector_initialize_client_v1.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 5},
	{path: "TreeDB/nativewire/fixed_peer_vector_initialize_client_v1_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/nativewire/metadata.go", classification: typedStorageLegacyCompatibility, matchingLines: 6, occurrences: 10},
	// Raw v6 request validation exercises the retained public schema API.
	{path: "TreeDB/nativewire/raw_collection_syntax_precedence_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 4},
	// Colocated outcomes and recovery use the retained public configuration API.
	{path: "TreeDB/collections/vector_partition_colocated_outcome_v1.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/internal/raftfsm/colocated_vector_mutation_recovery_v1_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 4},
	// Split recovery constructs the retained public typed-column schema.
	{path: "TreeDB/internal/raftapply/split_vector_insert_recovery_v1_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 4},
	// Owner preparation and paged build/session consume the retained public schema API.
	// Scoped preparation also reads the existing asset-manager configuration.
	{path: "TreeDB/collections/vector_partition_lifecycle_public_v1.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 4},
	{path: "TreeDB/collections/vector_partition_scoped_stage_v1.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 3},
	{path: "TreeDB/collections/vector_partition_m7_stage_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	// Scoped owner and router admission use the retained configuration to find
	// and verify locally hosted typed-column asset bytes.
	{path: "TreeDB/collections/vector_partition_scoped_owner_pin_v1.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 3},
	{path: "TreeDB/collections/vector_partition_scoped_router_v1.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 3},
	{path: "TreeDB/collections/vector_partition_paged_source_session_v2.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/vector_partition_paged_ann_v2.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/vector_partition_paged_domain_v2.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/vector_partition_paged_graph_build_v2_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/vector_partition_paged_scaling_v2_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/vector_partition_paged_build_v2.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/vector_partition_paged_append_v2.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/nativewire/vector_partition_source_preparation_v2_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 5},
	{path: "TreeDB/collections/vector_partition_paged_source_session_v2_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	// Source directories and import/reader paths use the retained public
	// configuration and value types; these are compatibility names.
	{path: "TreeDB/collections/column_source_directory_gc_v2.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 4},
	{path: "TreeDB/collections/column_source_directory_v2.go", classification: typedStorageLegacyCompatibility, matchingLines: 6, occurrences: 6},
	{path: "TreeDB/collections/vector_partition_source_import_v2.go", classification: typedStorageLegacyCompatibility, matchingLines: 6, occurrences: 6},
	{path: "TreeDB/collections/vector_partition_source_import_v2_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 3},
	{path: "TreeDB/collections/vector_partition_source_reader_v2.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	// Metadata mutation uses existing exported compatibility schema/value types.
	{path: "TreeDB/collections/column_metadata_row.go", classification: typedStorageLegacyCompatibility, matchingLines: 5, occurrences: 5},
	{path: "TreeDB/collections/column_metadata_row_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 4},
	{path: "TreeDB/collections/typed_metadata.go", classification: typedStorageLegacyCompatibility, matchingLines: 7, occurrences: 7},
	{path: "TreeDB/collections/typed_metadata_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 7, occurrences: 7},
	// Raft snapshot M1 fixture names the public compatibility configuration and
	// stable typed-column append API while proving ready-manifest transport.
	{path: "TreeDB/internal/raftfsm/raft_snapshot_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 5},
	{path: "TreeDB/collections/api.go", classification: typedStorageLegacyCompatibility, matchingLines: 79, occurrences: 85},
	// Gateway policy selection and metadata tests preserve the public typed-column configuration.
	{path: "TreeDB/mongo_gateway/cluster_submitter.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/mongo_gateway/standalone.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/mongo_gateway/standalone_pager_metadata_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 4},
	{path: "TreeDB/nativewire/metadata_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 3},
	{path: "TreeDB/nativewire/pager_metadata_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 9, occurrences: 11},
	// Complete-row read fixtures use the retained public schema configuration.
	{path: "TreeDB/collections/r1_reads_5058_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 4},
	// Bounded range history inspects the retained public schema option.
	{path: "TreeDB/collections/r1_range_history_5065_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	// Buffered retained-document reconstruction tests exercise the public
	// compatibility configuration and typed-column value vocabulary.
	{path: "TreeDB/collections/api_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 5, occurrences: 6},
	// Prepared insertion validates and copies the compatibility-retained public
	// configuration; it does not introduce a second typed-storage vocabulary.
	{path: "TreeDB/collections/prepared_catalog.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/prepared_root_profiles.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 3},
	{path: "TreeDB/collections/prepared_system_meta_json.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 5},
	{path: "TreeDB/collections/prepared_system_meta_json_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 6, occurrences: 8},
	// RAG benchmark harness (issue #4267) consumes the public compatibility
	// configuration API for typed-column collection setup; no new legacy
	// terminology introduced.
	{path: "TreeDB/cmd/treedb_rag_benchmark/runner.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 4},
	// Atomic source publication consumes the compatibility-retained
	// ColumnStore configuration while preserving canonical typed-column assets.
	{path: "TreeDB/collections/source_atomic.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 4},
	{path: "TreeDB/collections/source_atomic_column_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 12, occurrences: 13},
	{path: "TreeDB/collections/conditional_delete_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 2},
	{path: "TreeDB/collections/bson_set_update.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/column_aggregate_metadata_asset.go", classification: typedStorageLegacyDerived, matchingLines: 23, occurrences: 25},
	{path: "TreeDB/collections/column_aggregate_metadata_asset_3121_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 25, occurrences: 25},
	{path: "TreeDB/collections/column_aggregate_metadata_parallel_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 7, occurrences: 7},
	{path: "TreeDB/collections/column_aggregate_metadata_predicate.go", classification: typedStorageLegacyDerived, matchingLines: 6, occurrences: 6},
	{path: "TreeDB/collections/column_aggregate_metadata_predicate_1951_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 77, occurrences: 78},
	{path: "TreeDB/collections/column_aggregate_metadata_typed_column_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 19, occurrences: 21},
	{path: "TreeDB/collections/column_aggregate_metadata_v5_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 17, occurrences: 18},
	{path: "TreeDB/collections/column_aggregate_rollup.go", classification: typedStorageLegacyDerived, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/column_aggregate_rollup_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 12, occurrences: 13},
	{path: "TreeDB/collections/column_asset_gc_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 59, occurrences: 67},
	{path: "TreeDB/collections/storagefuzz_asset_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 19, occurrences: 23},
	{path: "TreeDB/collections/storagefuzz_fuzz_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 9, occurrences: 11},
	{path: "TreeDB/collections/column_asset_empty_gc_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 5, occurrences: 5},
	{path: "TreeDB/collections/column_asset_allocator_reuse_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 5},
	{path: "TreeDB/collections/column_asset_allocator_bench_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 2},
	{path: "TreeDB/collections/column_asset_gc.go", classification: typedStorageLegacyCompatibility, matchingLines: 5, occurrences: 5},
	{path: "TreeDB/collections/column_asset_replay_floor_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 11, occurrences: 11},
	{path: "TreeDB/collections/typed_graph_work_epoch_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/column_asset_lifecycle.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/column_asset_lifecycle_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/column_asset_manager.go", classification: typedStorageLegacyCompatibility, matchingLines: 37, occurrences: 58},
	{path: "TreeDB/collections/column_asset_stream_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/column_asset_mappedresource_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 12, occurrences: 12},
	{path: "TreeDB/collections/column_asset_persistent_orphan_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 12, occurrences: 13},
	{path: "TreeDB/collections/column_asset_reachability_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 28, occurrences: 29},
	{path: "TreeDB/collections/column_asset_segment_bound_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 3},
	{path: "TreeDB/collections/column_asset_rewrite.go", classification: typedStorageLegacyCompatibility, matchingLines: 8, occurrences: 10},
	{path: "TreeDB/collections/column_asset_rewrite_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 27, occurrences: 27},
	{path: "TreeDB/collections/column_dict_int64_query.go", classification: typedStorageLegacyDerived, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/column_dictionary_codes_asset.go", classification: typedStorageLegacyDerived, matchingLines: 12, occurrences: 12},
	{path: "TreeDB/collections/column_dictionary_codes_asset_1934_test.go", classification: typedStorageLegacyDerived, matchingLines: 10, occurrences: 11},
	{path: "TreeDB/collections/column_dictionary_query.go", classification: typedStorageLegacyDerived, matchingLines: 6, occurrences: 6},
	{path: "TreeDB/collections/column_hnsw_search_pack_reader.go", classification: typedStorageLegacyDerived, matchingLines: 5, occurrences: 5},
	{path: "TreeDB/collections/column_hnsw_search_pack_test.go", classification: typedStorageLegacyDerived, matchingLines: 6, occurrences: 7},
	{path: "TreeDB/collections/column_hnsw_search_pack_writer.go", classification: typedStorageLegacyDerived, matchingLines: 6, occurrences: 6},
	{path: "TreeDB/collections/collection_vector_index_prepared_search_cache.go", classification: typedStorageLegacyDerived, matchingLines: 5, occurrences: 5},
	// Q2's holder-owned scalar-u8 loader reaches the published typed-column
	// asset authority through the compatibility-retained configuration API.
	{path: "TreeDB/collections/column_vector_graph_shared_prepared.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 3},
	// The persistent vector-partition searcher consumes the compatibility-retained
	// public collection configuration solely to reach derived typed-column assets.
	{path: "TreeDB/collections/vector_partition_persistent_searcher_v1.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	// The live-document proof reads the compatibility-retained configuration
	// both to establish support and to reconstruct a retained payload.
	{path: "TreeDB/collections/vector_partition_live_document_v1.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/vector_partition_live_document_v1_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 5},
	// Current source-vector attestation and its shared-helper controls consume
	// existing compatibility-retained configuration and typed value APIs. The
	// empty-source support check also reads the retained configuration to validate
	// retained-payload/reconstruction policy without requiring unused assets.
	{path: "TreeDB/collections/vector_source_population_proof_v1.go", classification: typedStorageLegacyCompatibility, matchingLines: 5, occurrences: 5},
	{path: "TreeDB/collections/vector_source_population_proof_v1_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/population_shared_guard_bench_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	// #4324 replay uses the compatibility-retained typed-column configuration
	// and value type names to fold the live carrier into document publication.
	{path: "TreeDB/collections/vector_index_partition_live_replay_v1.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 4},
	{path: "TreeDB/collections/vector_index_partition_live_v1_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	// #4324's nativewire integration fixtures use the exported compatibility
	// schema names to configure typed-column vector and sorted-scalar sources.
	{path: "TreeDB/nativewire/vector_partition_live_production_v1_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 8, occurrences: 10},
	// Owner replacement preparation uses the retained metadata configuration.
	{path: "TreeDB/nativewire/replica_replacement_owner_preparation_fixture_v1_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	// The real-process hosted-assets fixture copies the compatibility-retained
	// schema definition while excluding the builder's source documents.
	{path: "TreeDB/nativewire/vector_partition_fixed_peer_multi_owner_v1_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 8, occurrences: 8},
	{path: "TreeDB/nativewire/vector_partition_owner_relocation_diagnostic_v1_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 5, occurrences: 5},
	{path: "TreeDB/nativewire/vector_partition_live_lifecycle_v1_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 6, occurrences: 6},
	// #4728's fixed-peer mutation fixtures use the exported compatibility
	// schema names for typed-column vector and unsupported-payload cases.
	{path: "TreeDB/nativewire/vector_partition_fixed_peer_mutation_v1_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 8},
	{path: "TreeDB/mongo_gateway/filter_writes_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 5, occurrences: 6},
	{path: "TreeDB/collections/column_int64_query.go", classification: typedStorageLegacyDerived, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/column_int64_values_asset.go", classification: typedStorageLegacyDerived, matchingLines: 10, occurrences: 10},
	{path: "TreeDB/collections/column_manifest_format.go", classification: typedStorageLegacyCompatibility, matchingLines: 6, occurrences: 6},
	{path: "TreeDB/collections/column_manifest_mutation_delta_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 7, occurrences: 8},
	{path: "TreeDB/collections/column_manifest_progress_rebase_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 9, occurrences: 11},
	{path: "TreeDB/collections/column_physical_asset.go", classification: typedStorageLegacyDeferred, matchingLines: 112, occurrences: 162},
	{path: "TreeDB/collections/column_physical_asset_stable_append.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/column_physical_asset_stable_append_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 3},
	{path: "TreeDB/collections/column_physical_asset_test.go", classification: typedStorageLegacyDeferred, matchingLines: 318, occurrences: 335},
	{path: "TreeDB/collections/validated_float32_projection_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 23, occurrences: 30},
	// Typed admission reuses existing exported schema names and replay fixtures.
	{path: "TreeDB/collections/typed_batch.go", classification: typedStorageLegacyCompatibility, matchingLines: 25, occurrences: 27},
	{path: "TreeDB/collections/typed_batch_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 23, occurrences: 27},
	{path: "TreeDB/collections/typed_graph_base_alias.go", classification: typedStorageLegacyCompatibility, matchingLines: 10, occurrences: 12},
	{path: "TreeDB/collections/typed_graph_base_alias_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 7, occurrences: 8},
	{path: "TreeDB/collections/typed_graph_base_closure.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	// #4618 capture bounds reuse the existing exported schema/asset descriptors.
	{path: "TreeDB/collections/typed_graph_base_copy.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/typed_graph_base_copy_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 3},
	{path: "TreeDB/collections/typed_graph_base_filter.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 3},
	{path: "TreeDB/collections/typed_graph_filter_cache.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	// The Q1 scalar-u8 traversal fixture reads the retained public configuration
	// only to bind a cached typed-graph schema pin.
	{path: "TreeDB/collections/typed_graph_scalar_u8_traversal_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	// Q2 benchmark and corruption fixtures use the retained configuration only
	// to parameterize or copy the published typed-graph test fixture.
	{path: "TreeDB/collections/cosine_normalized_f32.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/cosine_normalized_f32_admission_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 7, occurrences: 9},
	{path: "TreeDB/collections/typed_graph_quantized_rerank_bench_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/typed_graph_quantized_rerank_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	// Full-width diagnostic fixtures use the existing compatibility configuration.
	{path: "TreeDB/collections/typed_graph_scale_diagnostic_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/typed_write_768_diagnostic_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/typed_graph_lifecycle_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 5, occurrences: 5},
	{path: "TreeDB/collections/typed_graph_overlay.go", classification: typedStorageLegacyCompatibility, matchingLines: 7, occurrences: 8},
	{path: "TreeDB/collections/typed_graph_overlay_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 6},
	{path: "TreeDB/collections/typed_graph_publication.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 3},
	{path: "TreeDB/collections/typed_graph_publication_initializer_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/typed_graph_public_control_policy_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/typed_graph_public_serving_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 4},
	{path: "TreeDB/collections/typed_graph_serving_metadata.go", classification: typedStorageLegacyCompatibility, matchingLines: 11, occurrences: 13},
	{path: "TreeDB/collections/typed_graph_publication_bench_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 4},
	{path: "TreeDB/collections/typed_graph_reconcile.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 4},
	{path: "TreeDB/collections/typed_graph_read_owner.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/column_physical_predicate.go", classification: typedStorageLegacyDeferred, matchingLines: 3, occurrences: 3},
	{path: "TreeDB/collections/column_physical_query.go", classification: typedStorageLegacyDeferred, matchingLines: 40, occurrences: 60},
	{path: "TreeDB/collections/column_physical_query_1890_bench_test.go", classification: typedStorageLegacyDeferred, matchingLines: 1, occurrences: 2},
	{path: "TreeDB/collections/column_physical_jsonbench_parity_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 7, occurrences: 8},
	{path: "TreeDB/collections/column_physical_latest_visible_1953_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/column_physical_q2_1950_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/column_physical_typed_column_1947_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 15, occurrences: 16},
	{path: "TreeDB/collections/column_physical_typed_column_one_shot_cache_3088_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/column_physical_typed_column_query.go", classification: typedStorageLegacyCompatibility, matchingLines: 22, occurrences: 22},
	{path: "TreeDB/collections/column_physical_typed_column_sortkey_1948_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 52, occurrences: 60},
	{path: "TreeDB/collections/column_physical_query_test.go", classification: typedStorageLegacyDeferred, matchingLines: 179, occurrences: 202},
	{path: "TreeDB/collections/column_physical_row_reader.go", classification: typedStorageLegacyDeferred, matchingLines: 40, occurrences: 65},
	{path: "TreeDB/collections/column_physical_row_reader_test.go", classification: typedStorageLegacyDeferred, matchingLines: 30, occurrences: 34},
	{path: "TreeDB/collections/column_physical_scan.go", classification: typedStorageLegacyDeferred, matchingLines: 51, occurrences: 62},
	{path: "TreeDB/collections/column_physical_scan_test.go", classification: typedStorageLegacyDeferred, matchingLines: 37, occurrences: 44},
	{path: "TreeDB/collections/column_physical_visibility.go", classification: typedStorageLegacyDeferred, matchingLines: 11, occurrences: 11},
	{path: "TreeDB/collections/column_physical_visibility_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 6, occurrences: 6},
	{path: "TreeDB/collections/column_publish_plan.go", classification: typedStorageLegacyCompatibility, matchingLines: 47, occurrences: 60},
	{path: "TreeDB/collections/column_publish_plan_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 69, occurrences: 90},
	// The plan-lease tests reuse compatibility configuration and fixture helpers
	// while exercising publication ownership; they introduce no storage format.
	{path: "TreeDB/collections/column_publish_plan_lease_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 15, occurrences: 15},
	{path: "TreeDB/collections/column_publish_write.go", classification: typedStorageLegacyCompatibility, matchingLines: 74, occurrences: 83},
	{path: "TreeDB/collections/column_publish_write_bench_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 36, occurrences: 38},
	{path: "TreeDB/collections/column_publish_write_path_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 222, occurrences: 248},
	{path: "TreeDB/collections/typed_source_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/rls_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 5},
	{path: "TreeDB/collections/column_retained_json_cursor.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/column_retained_json_cursor_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 23, occurrences: 23},
	{path: "TreeDB/pgwire/copy_json_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 8, occurrences: 9},
	{path: "TreeDB/collections/column_row_sidecar_assets.go", classification: typedStorageLegacyDerived, matchingLines: 5, occurrences: 5},
	{path: "TreeDB/collections/column_query_plan.go", classification: typedStorageLegacyCompatibility, matchingLines: 43, occurrences: 43},
	{path: "TreeDB/collections/column_query_plan_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 56, occurrences: 68},
	{path: "TreeDB/collections/column_reconstruction.go", classification: typedStorageLegacyCompatibility, matchingLines: 62, occurrences: 77},
	{path: "TreeDB/collections/column_reconstruction_monotonic.go", classification: typedStorageLegacyCompatibility, matchingLines: 6, occurrences: 8},
	{path: "TreeDB/collections/column_reconstruction_monotonic_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 19, occurrences: 30},
	{path: "TreeDB/collections/column_reconstruction_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 33, occurrences: 37},
	{path: "TreeDB/collections/column_retained_payload_audit.go", classification: typedStorageLegacyCompatibility, matchingLines: 8, occurrences: 8},
	{path: "TreeDB/collections/column_retained_payload_audit_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 29, occurrences: 30},
	{path: "TreeDB/collections/column_retained_semantic_stream.go", classification: typedStorageLegacyCompatibility, matchingLines: 48, occurrences: 52},
	{path: "TreeDB/collections/column_retained_semantic_stream_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 19, occurrences: 19},
	{path: "TreeDB/collections/ingest_files.go", classification: typedStorageLegacyCompatibility, matchingLines: 20, occurrences: 29},
	{path: "TreeDB/collections/ingest_files_prebuilt.go", classification: typedStorageLegacyCompatibility, matchingLines: 7, occurrences: 7},
	{path: "TreeDB/collections/ingest_files_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 15, occurrences: 17},
	// Parallel Parquet ingest and SQL COPY FROM Parquet consume retained public
	// typed-column value-type and schema configuration identifiers only.
	{path: "TreeDB/collections/ingest_parquet.go", classification: typedStorageLegacyCompatibility, matchingLines: 91, occurrences: 102},
	{path: "TreeDB/collections/ingest_parquet_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 82, occurrences: 96},
	{path: "TreeDB/sql/copy_from_file.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/sql/copy_from_parquet_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 8, occurrences: 10},
	// Prepared inserts use the existing public schema configuration and
	// compatibility error vocabulary; they introduce no new storage owner.
	{path: "TreeDB/collections/prepared_insert.go", classification: typedStorageLegacyCompatibility, matchingLines: 13, occurrences: 14},
	{path: "TreeDB/collections/native_prepared_insert.go", classification: typedStorageLegacyCompatibility, matchingLines: 9, occurrences: 9},
	{path: "TreeDB/collections/column_store_sidecar_helper.go", classification: typedStorageLegacyCompatibility, matchingLines: 7, occurrences: 7},
	{path: "TreeDB/collections/prepared_insert_row_hybrid.go", classification: typedStorageLegacyCompatibility, matchingLines: 21, occurrences: 21},
	{path: "TreeDB/collections/prepared_insert_row_hybrid_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 31, occurrences: 31},
	{path: "TreeDB/collections/engine_preset.go", classification: typedStorageLegacyCompatibility, matchingLines: 5, occurrences: 6},
	{path: "TreeDB/collections/engine_preset_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 29, occurrences: 48},
	{path: "TreeDB/query/explain_engine_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 3},
	{path: "TreeDB/query/fast_count_star_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 3},
	{path: "TreeDB/sql/compiler.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/sql/ddl.go", classification: typedStorageLegacyCompatibility, matchingLines: 27, occurrences: 30},
	{path: "TreeDB/sql/dml.go", classification: typedStorageLegacyCompatibility, matchingLines: 5, occurrences: 5},
	{path: "TreeDB/sql/explain_columnar.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/row_schema_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 21, occurrences: 31},
	{path: "TreeDB/collections/storage_layout_options.go", classification: typedStorageLegacyCompatibility, matchingLines: 61, occurrences: 81},
	{path: "TreeDB/collections/storage_layout_options_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 25, occurrences: 33},
	{path: "TreeDB/native_prepared_insert_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 2},
	{path: "TreeDB/collections/prepared_insert_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 47, occurrences: 57},
	{path: "TreeDB/collections/column_retained_semantic_stream_raw_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 16, occurrences: 16},
	{path: "TreeDB/collections/column_retained_vlog_placement_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 56, occurrences: 56},
	{path: "TreeDB/collections/column_semantics.go", classification: typedStorageLegacyCompatibility, matchingLines: 34, occurrences: 34},
	{path: "TreeDB/collections/dense_numeric_vector.go", classification: typedStorageLegacyCompatibility, matchingLines: 32, occurrences: 41},
	{path: "TreeDB/collections/dense_numeric_vector_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 35, occurrences: 38},
	{path: "TreeDB/collections/document_materializer.go", classification: typedStorageLegacyCompatibility, matchingLines: 20, occurrences: 20},
	{path: "TreeDB/collections/document_materializer_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 32, occurrences: 32},
	{path: "TreeDB/collections/document_chunking_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 16, occurrences: 17},
	// #4619 typed service, materializer and work-proof controls reuse existing
	// compatibility schema names; they add no legacy umbrella terminology.
	{path: "TreeDB/collections/document_row_index_cache_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/typed_graph_prepared_key_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 5, occurrences: 5},
	{path: "TreeDB/collections/typed_graph_serving_stats.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 3},
	{path: "TreeDB/collections/typed_graph_work_stats.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/work_stats_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 6},
	{path: "TreeDB/documentservice/typed_get_many_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/documentservice/typed_input.go", classification: typedStorageLegacyCompatibility, matchingLines: 10, occurrences: 10},
	{path: "TreeDB/documentservice/typed_input_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/documentservice/service.go", classification: typedStorageLegacyCompatibility, matchingLines: 14, occurrences: 18},
	{path: "TreeDB/documentservice/service_column_graph_buffer_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 8, occurrences: 8},
	{path: "TreeDB/documentservice/service_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 2},
	{path: "TreeDB/cmd/treedb_rag_benchmark/service_overhead.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 4},
	{path: "TreeDB/collections/document_projection.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 3},
	{path: "TreeDB/collections/hybrid_search_closeout_bench_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/index_insert_search_bench_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/hybrid_search_executor_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/quantized_asset_reopen_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 6, occurrences: 6},
	{path: "TreeDB/collections/hybrid_qrbg_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 14, occurrences: 14},
	{path: "TreeDB/collections/query_ready_auto.go", classification: typedStorageLegacyCompatibility, matchingLines: 41, occurrences: 45},
	{path: "TreeDB/query/agg_sum_columnar_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 4},
	{path: "TreeDB/query/clickbench_zone_meta_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 4},
	{path: "TreeDB/collections/query_ready_auto_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 10, occurrences: 10},
	{path: "TreeDB/collections/query_ready_build.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 6},
	{path: "TreeDB/collections/query_ready_execution.go", classification: typedStorageLegacyCompatibility, matchingLines: 6, occurrences: 6},
	{path: "TreeDB/collections/query_ready_generation_open.go", classification: typedStorageLegacyCompatibility, matchingLines: 10, occurrences: 10},
	{path: "TreeDB/collections/query_ready_generation_open_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 19, occurrences: 19},
	{path: "TreeDB/collections/query_ready_preparation.go", classification: typedStorageLegacyCompatibility, matchingLines: 5, occurrences: 5},
	{path: "TreeDB/collections/query_ready_preparation_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 7, occurrences: 7},
	{path: "TreeDB/collections/column_vector_graph_quantized_asset_test.go", classification: typedStorageLegacyDerived, matchingLines: 12, occurrences: 14},
	{path: "TreeDB/collections/column_vector_graph_brq_quantized_asset_test.go", classification: typedStorageLegacyDerived, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/column_vector_graph_quantized_bench_test.go", classification: typedStorageLegacyDerived, matchingLines: 3, occurrences: 6},
	{path: "TreeDB/collections/column_store.go", classification: typedStorageLegacyCompatibility, matchingLines: 155, occurrences: 265},
	{path: "TreeDB/collections/column_primary_row_locator_range.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 3},
	{path: "TreeDB/collections/column_primary_row_locator_range_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 4},
	{path: "TreeDB/collections/column_store_compaction.go", classification: typedStorageLegacyCompatibility, matchingLines: 48, occurrences: 56},
	{path: "TreeDB/collections/column_store_compaction_bg_maintain_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 35, occurrences: 40},
	{path: "TreeDB/collections/column_store_compaction_global_sort.go", classification: typedStorageLegacyCompatibility, matchingLines: 133, occurrences: 179},
	{path: "TreeDB/collections/column_store_compaction_global_sort_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 23, occurrences: 27},
	{path: "TreeDB/collections/column_store_compaction_merge.go", classification: typedStorageLegacyCompatibility, matchingLines: 13, occurrences: 17},
	{path: "TreeDB/collections/column_store_compaction_merge_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 93, occurrences: 109},
	{path: "TreeDB/collections/column_store_compaction_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 78, occurrences: 90},
	{path: "TreeDB/collections/column_maintenance_bg_vacuum_defer_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 40, occurrences: 47},
	// Typed-storage compaction wiring and soak/benchmark coverage consume the
	// compatibility-retained schema options and compaction method names.
	{path: "TreeDB/collections/compact_storage.go", classification: typedStorageLegacyCompatibility, matchingLines: 8, occurrences: 13},
	{path: "TreeDB/collections/compact_storage_unknown_evacuate_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 15, occurrences: 19},
	{path: "TreeDB/collections/column_compaction_vector_soak_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 33, occurrences: 41},
	{path: "TreeDB/collections/column_store_compatibility_api_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 7, occurrences: 9},
	{path: "TreeDB/collections/column_store_physical_accounting.go", classification: typedStorageLegacyCompatibility, matchingLines: 229, occurrences: 261},
	{path: "TreeDB/collections/column_store_physical_accounting_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 23, occurrences: 29},
	{path: "TreeDB/collections/column_store_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 301, occurrences: 378},
	{path: "TreeDB/collections/scalar_primitive.go", classification: typedStorageLegacyCompatibility, matchingLines: 36, occurrences: 42},
	{path: "TreeDB/collections/scalar_primitive_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 95, occurrences: 131},
	{path: "TreeDB/collections/column_vector_graph_document_id_state.go", classification: typedStorageLegacyDerived, matchingLines: 29, occurrences: 32},
	{path: "TreeDB/collections/column_vector_graph_inv_norm_state.go", classification: typedStorageLegacyDerived, matchingLines: 27, occurrences: 30},
	{path: "TreeDB/collections/column_vector_graph_inv_norm_state_test.go", classification: typedStorageLegacyDerived, matchingLines: 7, occurrences: 8},
	{path: "TreeDB/collections/column_vector_graph_block_view.go", classification: typedStorageLegacyDerived, matchingLines: 5, occurrences: 5},
	{path: "TreeDB/collections/column_vector_graph_adjacency_direct_source_test.go", classification: typedStorageLegacyDerived, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/column_vector_graph_adjacency_state_source.go", classification: typedStorageLegacyDerived, matchingLines: 8, occurrences: 8},
	{path: "TreeDB/collections/column_vector_graph_manifest.go", classification: typedStorageLegacyDerived, matchingLines: 29, occurrences: 34},
	{path: "TreeDB/collections/column_vector_graph_manifest_test.go", classification: typedStorageLegacyDerived, matchingLines: 53, occurrences: 71},
	{path: "TreeDB/collections/column_vector_graph_row_reader.go", classification: typedStorageLegacyDerived, matchingLines: 13, occurrences: 14},
	{path: "TreeDB/collections/column_vector_graph_row_reader_test.go", classification: typedStorageLegacyDerived, matchingLines: 16, occurrences: 17},
	{path: "TreeDB/collections/column_vector_graph_row_ref_state.go", classification: typedStorageLegacyDerived, matchingLines: 37, occurrences: 40},
	{path: "TreeDB/collections/column_vector_graph_search_test.go", classification: typedStorageLegacyDerived, matchingLines: 6, occurrences: 7},
	{path: "TreeDB/collections/column_vector_graph_topology_parity_2091_test.go", classification: typedStorageLegacyDerived, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/column_vector_graph_typed_column.go", classification: typedStorageLegacyDerived, matchingLines: 11, occurrences: 11},
	{path: "TreeDB/collections/column_vector_graph_typed_column_test.go", classification: typedStorageLegacyDerived, matchingLines: 25, occurrences: 28},
	{path: "TreeDB/collections/column_vector_graph_stable_prepare.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/column_vector_index_state_adjacency.go", classification: typedStorageLegacyDerived, matchingLines: 26, occurrences: 29},
	{path: "TreeDB/collections/column_vector_index_state_adjacency_test.go", classification: typedStorageLegacyDerived, matchingLines: 13, occurrences: 15},
	{path: "TreeDB/collections/column_vector_index_state_manifest.go", classification: typedStorageLegacyDerived, matchingLines: 4, occurrences: 4},
	{path: "TreeDB/collections/column_vector_index_state_manifest_test.go", classification: typedStorageLegacyDerived, matchingLines: 16, occurrences: 22},
	{path: "TreeDB/collections/command_wal_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 9, occurrences: 11},
	{path: "TreeDB/collections/column_physical_sortkey_pruning.go", classification: typedStorageLegacyCompatibility, matchingLines: 6, occurrences: 7},
	{path: "TreeDB/collections/column_physical_sortkey_pruning_1949_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 5},
	{path: "TreeDB/collections/column_block_cache_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 40, occurrences: 40},
	{path: "TreeDB/collections/column_projected_scan.go", classification: typedStorageLegacyCompatibility, matchingLines: 14, occurrences: 15},
	{path: "TreeDB/collections/column_zone_meta.go", classification: typedStorageLegacyCompatibility, matchingLines: 13, occurrences: 13},
	{path: "TreeDB/collections/column_per_col_dict_v2_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 12, occurrences: 12},
	{path: "TreeDB/collections/typed_column_adapter.go", classification: typedStorageLegacyCompatibility, matchingLines: 207, occurrences: 246},
	{path: "TreeDB/collections/typed_column_row_fetch.go", classification: typedStorageLegacyCompatibility, matchingLines: 34, occurrences: 45},
	{path: "TreeDB/collections/typed_column_point_read_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 8, occurrences: 9},
	{path: "TreeDB/collections/column_retained_semantic_stream_point_read_bench_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 15, occurrences: 17},
	{path: "TreeDB/collections/typed_column_point_reconstruction_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	// #4618 reuses the existing configuration, producer and compaction APIs.
	{path: "TreeDB/collections/typed_graph_fold_admission_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/typed_graph_control_encoded.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/typed_graph_control_encoded_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 6},
	// Locator grouping uses the retained compatibility configuration API.
	{path: "TreeDB/collections/typed_graph_locator_visit_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 4},
	{path: "TreeDB/collections/typed_graph_locator_encoded_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 6, occurrences: 7},
	{path: "TreeDB/collections/typed_graph_manifest_encoded.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/column_physical_asset_bound.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/column_physical_asset_bound_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 14, occurrences: 21},
	// Public-path cost fixtures use retained configuration, codec and accounting APIs.
	{path: "TreeDB/collections/native_ordinary_graph_public_5345_bench_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 22, occurrences: 22},
	{path: "TreeDB/collections/typed_graph_asset_encoded_bound.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/typed_graph_buffered_encoded_bound.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 2},
	{path: "TreeDB/collections/typed_graph_fold_prepare.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 4},
	{path: "TreeDB/collections/typed_graph_fold_prepare_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 14, occurrences: 14},
	{path: "TreeDB/collections/typed_graph_immediate_encoded_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 4},
	{path: "TreeDB/collections/typed_source.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	// Group ingress and its execution owner enforce the existing compatibility
	// write policy before assigning a command LSN.
	{path: "TreeDB/collections/typed_upsert_group.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	// Prepared append/apply owners reuse the retained write-policy API; these
	// names describe compatibility checks, not a new storage authority.
	{path: "TreeDB/collections/command_wal_prepared_owner.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 4},
	{path: "TreeDB/collections/typed_graph_fold.go", classification: typedStorageLegacyCompatibility, matchingLines: 8, occurrences: 8},
	{path: "TreeDB/collections/typed_graph_projection_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 3},
	{path: "TreeDB/collections/typed_graph_fold_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 4},
	{path: "TreeDB/collections/typed_graph_fold_reopen_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 8, occurrences: 8},
	{path: "TreeDB/collections/typed_column_adapter_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 264, occurrences: 272},
	{path: "TreeDB/collections/typed_column_agg_prep_bench_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 18, occurrences: 19},
	{path: "TreeDB/collections/typed_column_benchmark_policy.go", classification: typedStorageLegacyCompatibility, matchingLines: 28, occurrences: 32},
	{path: "TreeDB/collections/typed_column_auto_convergence_e2e_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 37, occurrences: 38},
	{path: "TreeDB/collections/typed_column_tiered_autocodec_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 66, occurrences: 69},
	{path: "TreeDB/collections/typed_column_capability.go", classification: typedStorageLegacyCompatibility, matchingLines: 60, occurrences: 135},
	{path: "TreeDB/collections/typed_column_capability_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 20, occurrences: 20},
	{path: "TreeDB/collections/typed_column_codec_policy_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 90, occurrences: 107},
	{path: "TreeDB/collections/typed_column_bool_scan.go", classification: typedStorageLegacyCompatibility, matchingLines: 14, occurrences: 19},
	{path: "TreeDB/collections/typed_column_bool_scan_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 4},
	{path: "TreeDB/collections/typed_column_conformance_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 28, occurrences: 37},
	{path: "TreeDB/collections/typed_column_direct_view_conformance_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 129, occurrences: 169},
	{path: "TreeDB/collections/typed_column_direct_view_contract.go", classification: typedStorageLegacyCompatibility, matchingLines: 58, occurrences: 58},
	{path: "TreeDB/collections/typed_column_float_fallback_bench_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 14, occurrences: 14},
	{path: "TreeDB/collections/typed_column_layout.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/typed_column_scalar_primitive.go", classification: typedStorageLegacyCompatibility, matchingLines: 27, occurrences: 27},
	{path: "TreeDB/collections/typed_column_float_fallback_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 48, occurrences: 50},
	{path: "TreeDB/collections/typed_column_int64_scan.go", classification: typedStorageLegacyCompatibility, matchingLines: 22, occurrences: 31},
	{path: "TreeDB/collections/typed_column_offsets_list_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 12, occurrences: 12},
	{path: "TreeDB/collections/typed_column_int64_scan_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 34, occurrences: 42},
	{path: "TreeDB/collections/typed_column_prepared_int64.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/typed_column_prepared_state.go", classification: typedStorageLegacyCompatibility, matchingLines: 28, occurrences: 28},
	{path: "TreeDB/collections/typed_column_prepared_state_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 23, occurrences: 25},
	{path: "TreeDB/collections/typed_column_string_predicate_validation_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 7, occurrences: 8},
	{path: "TreeDB/collections/typed_column_string_scan.go", classification: typedStorageLegacyCompatibility, matchingLines: 13, occurrences: 18},
	{path: "TreeDB/collections/typed_column_string_scan_bench_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 9, occurrences: 9},
	{path: "TreeDB/collections/typed_column_string_scan_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 13, occurrences: 14},
	// Graph codec-policy provenance uses the retained public vector value-type
	// constant; the existing configuration/column names remain compatibility API.
	{path: "TreeDB/collections/typed_column_publication.go", classification: typedStorageLegacyCompatibility, matchingLines: 32, occurrences: 34},
	{path: "TreeDB/collections/collections_projection_dict_alloc_bench_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 29, occurrences: 30},
	{path: "TreeDB/collections/typed_column_publication_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 96, occurrences: 99},
	{path: "TreeDB/collections/typed_column_semantics_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 28, occurrences: 30},
	{path: "TreeDB/collections/typed_storage_layout.go", classification: typedStorageLegacyCompatibility, matchingLines: 26, occurrences: 52},
	{path: "TreeDB/collections/typed_storage_layout_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 41, occurrences: 41},
	{path: "TreeDB/collections/typed_storage_naming_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 34, occurrences: 34},
	{path: "TreeDB/collections/stable_resource_inventory_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 28, occurrences: 28},
	{path: "TreeDB/collections/stable_resource_supported_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/stable_resource_windows_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 6, occurrences: 6},
	{path: "TreeDB/docs/spec/authority-inventory.md", classification: typedStorageLegacyCompatibility, matchingLines: 25, occurrences: 74},
	{path: "TreeDB/internal/authorityinventory/inventory.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 5},
	{path: "TreeDB/internal/authorityinventory/inventory_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 4},
	{path: "TreeDB/power_loss_certification_resources_helpers_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 9, occurrences: 11},
	{path: "TreeDB/production_authority_matrix_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 5, occurrences: 6},
	{path: "TreeDB/collections/text_catalog.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/text_v2_command_wal_rewrite_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/vector_partition_manifest.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/vector_partition_manifest_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 4},
	{path: "TreeDB/collections/vector_partition_router_v1.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/vector_partition_router_v1_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/column_vector_rebuild_stable_authority.go", classification: typedStorageLegacyDerived, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/column_vector_rebuild_stable_authority_test.go", classification: typedStorageLegacyDerived, matchingLines: 8, occurrences: 8},
	{path: "TreeDB/collections/column_vector_graph_quantized_asset.go", classification: typedStorageLegacyDerived, matchingLines: 170, occurrences: 187},
	{path: "TreeDB/collections/column_vector_graph_half_precision_test.go", classification: typedStorageLegacyDerived, matchingLines: 4, occurrences: 5},
	{path: "TreeDB/collections/column_vector_graph_quantized_metric_parity_test.go", classification: typedStorageLegacyDerived, matchingLines: 7, occurrences: 9},
	{path: "TreeDB/collections/column_vector_graph_rabitq_quantized_asset_test.go", classification: typedStorageLegacyDerived, matchingLines: 15, occurrences: 17},
	{path: "TreeDB/collections/column_vector_graph_rabitq_fastscan_test.go", classification: typedStorageLegacyDerived, matchingLines: 4, occurrences: 5},
	{path: "TreeDB/collections/vector_index_metadata_test.go", classification: typedStorageLegacyDerived, matchingLines: 9, occurrences: 11},
	{path: "TreeDB/collections/vector_usearch_bench_test.go", classification: typedStorageLegacyDerived, matchingLines: 1, occurrences: 2},
	{path: "TreeDB/collections/vector_document_fetch_preset_1903_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 5},
	{path: "TreeDB/collections/vector_index_retained_payload_policy_1876_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 5, occurrences: 5},
	{path: "TreeDB/collections/vector_online_delta_quantized_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/collections/vector_quantized_durability_matrix_test.go", classification: typedStorageLegacyDerived, matchingLines: 4, occurrences: 5},
	{path: "TreeDB/collections/hybrid_index_state_filter.go", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 4},
	{path: "TreeDB/collections/template_v1.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/collections/template_v1_hybrid_typed_batch_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 15, occurrences: 18},
	{path: "TreeDB/collections/vector_index_search_test.go", classification: typedStorageLegacyDerived, matchingLines: 7, occurrences: 9},
	{path: "TreeDB/collections/vector_index_rebuild.go", classification: typedStorageLegacyDerived, matchingLines: 31, occurrences: 35},
	{path: "TreeDB/collections/vector_index_rebuild_lock_order_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 4},
	{path: "TreeDB/collections/vector_index_rebuild_test.go", classification: typedStorageLegacyDerived, matchingLines: 43, occurrences: 51},
	{path: "TreeDB/collections/vector_ingest_rebuild_bench_test.go", classification: typedStorageLegacyDerived, matchingLines: 1, occurrences: 2},
	{path: "TreeDB/collections/vector_ingest_rebuild_test.go", classification: typedStorageLegacyDerived, matchingLines: 1, occurrences: 2},
	{path: "TreeDB/docs/guides/collections-quickstart.md", classification: typedStorageLegacyCompatibility, matchingLines: 18, occurrences: 22},
	{path: "TreeDB/docs/guides/hybrid-search.md", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 4},
	{path: "TreeDB/docs/guides/jsonbench-columnstore-clickhouse-experiment.md", classification: typedStorageLegacyCompatibility, matchingLines: 17, occurrences: 17},
	{path: "TreeDB/docs/guides/README.md", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/docs/guides/typed-storage-performance.md", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/docs/guides/vector-search-typed-column.md", classification: typedStorageLegacyCompatibility, matchingLines: 5, occurrences: 6},
	{path: "TreeDB/docs/guides/document-chunking.md", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/docs/guides/document-embedding.md", classification: typedStorageLegacyCompatibility, matchingLines: 5, occurrences: 6},
	{path: "TreeDB/docs/guides/document-ingestion.md", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	// Tiered MinLZ->ZSTD compaction and L0 columnar write buffer reference retained public schema/compaction compatibility types.
	{path: "TreeDB/collections/column_store_tiered_compact.go", classification: typedStorageLegacyCompatibility, matchingLines: 20, occurrences: 26},
	{path: "TreeDB/collections/column_store_tiered_compact_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 28, occurrences: 30},
	// Validated float32 projection scalar/text index tests configure typed-column vector ownership via the retained public schema types.
	{path: "TreeDB/collections/validated_float32_projection_scalar_index_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 6, occurrences: 7},
	// JSONL migration API and CLI tests sanitize/preserve typed-storage metadata via the compatibility-retained CollectionOptions field and schema types.
	{path: "TreeDB/collections/migration_jsonl.go", classification: typedStorageLegacyCompatibility, matchingLines: 9, occurrences: 12},
	{path: "TreeDB/collections/migration_jsonl_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 5},
	{path: "TreeDB/cmd/treemap/collections_jsonl_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 4},
	{path: "TreeDB/docs/spec/COMPRESSION_TECHNOLOGY_SPEC.md", classification: typedStorageLegacyDeferred, matchingLines: 5, occurrences: 5},
	{path: "TreeDB/docs/spec/GOMAP_TREEDB_COLUMN_STORE_RFC.md", classification: typedStorageLegacyDeferred, matchingLines: 108, occurrences: 112},
	{path: "TreeDB/docs/spec/backup-restore.md", classification: typedStorageLegacyDeferred, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/docs/spec/collection-wal-durability-plan.md", classification: typedStorageLegacyDeferred, matchingLines: 42, occurrences: 42},
	{path: "TreeDB/docs/spec/column-graph-native-block-planner.md", classification: typedStorageLegacyDeferred, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/docs/spec/column-graph-native-reconstruction-inventory.md", classification: typedStorageLegacyDeferred, matchingLines: 14, occurrences: 14},
	{path: "TreeDB/docs/spec/column-graph-native-vector-search.md", classification: typedStorageLegacyDeferred, matchingLines: 7, occurrences: 8},
	// R1 names the existing public configuration and its legacy admission wording.
	{path: "TreeDB/docs/spec/r1-indexed-row-contract.md", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/docs/spec/storage-format.md", classification: typedStorageLegacyDeferred, matchingLines: 5, occurrences: 5},
	{path: "TreeDB/docs/spec/typed-column-adapter.md", classification: typedStorageLegacyCompatibility, matchingLines: 9, occurrences: 14},
	{path: "TreeDB/docs/spec/typed-column-direct-view-alignment.md", classification: typedStorageLegacyCompatibility, matchingLines: 17, occurrences: 17},
	{path: "TreeDB/docs/spec/typed-column-direct-view-closeout-1899.md", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 3},
	{path: "TreeDB/docs/spec/typed-column-production-jsonbench-plan.md", classification: typedStorageLegacyCompatibility, matchingLines: 15, occurrences: 16},
	{path: "TreeDB/docs/spec/typed-column-semantics.md", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/docs/spec/typed-column-transplant.md", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 5},
	{path: "TreeDB/docs/spec/typed-column-uint32-list-adjacency-quarantine.md", classification: typedStorageLegacyCompatibility, matchingLines: 2, occurrences: 2},
	{path: "TreeDB/docs/spec/typed-column-uint32-list-semantics.md", classification: typedStorageLegacyCompatibility, matchingLines: 3, occurrences: 3},
	{path: "TreeDB/docs/spec/typed-storage-closeout-1758.md", classification: typedStorageLegacyCompatibility, matchingLines: 11, occurrences: 18},
	{path: "TreeDB/docs/spec/vector-index-row-ref-state-1993.md", classification: typedStorageLegacyDerived, matchingLines: 1, occurrences: 1},
	{path: "TreeDB/docs/spec/typed-storage-naming.md", classification: typedStorageLegacyCompatibility, matchingLines: 52, occurrences: 57},
	{path: "TreeDB/docs/spec/user-command-wal.md", classification: typedStorageLegacyDeferred, matchingLines: 1, occurrences: 1},
	// Verification retains historical future-owner language and named compatibility tests.
	{path: "TreeDB/docs/spec/verification.md", classification: typedStorageLegacyDeferred, matchingLines: 11, occurrences: 11},
	{path: "TreeDB/internal/typedcolumn/query_ready_open.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "docs/architecture/query-ready-encoded-execution.md", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "docs/architecture/query-ready-generation-open.md", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	// Byte-preserved historical CI events retain compatibility API test names.
	{path: "TreeDB/docs/benchmarks/cow-c2-ci-repair-5046/leaf-reclamation-test-repair/original-windows/full-job.log", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 6},
	{path: "TreeDB/docs/benchmarks/cow-c2-ci-repair-5046/leaf-reclamation-test-repair/original-windows/treedb-test.jsonl", classification: typedStorageLegacyCompatibility, matchingLines: 4, occurrences: 6},
	// Retained benchmark configuration/Stats preserve public compatibility field names.
	{path: "docs/benchmarks/treedb_quicksilver_generic_20261004/RESULTS.json", classification: typedStorageLegacyCompatibility, matchingLines: 559, occurrences: 559},
	{path: "TreeDB/query/exec_columnar_groupby_dict_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 10, occurrences: 10},
	{path: "TreeDB/query/exec_columnar_planner_fold.go", classification: typedStorageLegacyCompatibility, matchingLines: 10, occurrences: 10},
	{path: "TreeDB/query/exec_columnar_radix_groupby.go", classification: typedStorageLegacyCompatibility, matchingLines: 15, occurrences: 16},
	{path: "TreeDB/query/exec_columnar_topn.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 2},
	{path: "TreeDB/query/exec_columnar_topn_test.go", classification: typedStorageLegacyCompatibility, matchingLines: 25, occurrences: 25},
	{path: "TreeDB/sql/pg_catalog.go", classification: typedStorageLegacyCompatibility, matchingLines: 13, occurrences: 18},
	{path: "TreeDB/sql/query_ready_dispatch.go", classification: typedStorageLegacyCompatibility, matchingLines: 1, occurrences: 1},
	{path: "docs/benchmarks/treedb_jsonbench_canonical_contract.md", classification: typedStorageLegacyTrueColumn, matchingLines: 1, occurrences: 1},
}

type typedStorageLegacyNameUsage struct {
	matchingLines int
	occurrences   int
}

func typedStorageLegacyNamePatternText() string {
	return "Column" + "Store|column " + "store|column-" + "store"
}

func scanTypedStorageLegacyNameUsage(t *testing.T) map[string]typedStorageLegacyNameUsage {
	t.Helper()
	return scanTypedStorageLegacyNameUsageAtRoot(t, typedStorageRepoRoot(t))
}

func scanTypedStorageLegacyNameUsageAtRoot(t *testing.T, repoRoot string) map[string]typedStorageLegacyNameUsage {
	t.Helper()
	roots := []string{"TreeDB", "docs"}
	usage := make(map[string]typedStorageLegacyNameUsage)
	// The audit pattern is an alternation of three nonoverlapping literals.
	// Count those directly: running the regexp engine over every source line
	// consumes a substantial part of the whole-package race-test budget.
	terms := strings.Split(typedStorageLegacyNamePatternText(), "|")
	for _, rel := range typedStorageLegacyNameScanFiles(t, repoRoot, roots) {
		if typedStorageLegacyNameScanSkipsGeneratedArtifact(rel) {
			continue
		}
		data, err := os.ReadFile(filepath.Join(repoRoot, filepath.FromSlash(rel)))
		if err != nil {
			t.Fatalf("read legacy-name scan file %s: %v", rel, err)
		}
		if !utf8.Valid(data) {
			continue
		}
		var current typedStorageLegacyNameUsage
		for _, line := range strings.Split(string(data), "\n") {
			matches := 0
			for _, term := range terms {
				matches += strings.Count(line, term)
			}
			if matches == 0 {
				continue
			}
			current.matchingLines++
			current.occurrences += matches
		}
		if current.matchingLines > 0 {
			usage[rel] = current
		}
	}
	return usage
}

func typedStorageLegacyNameScanFiles(t *testing.T, repoRoot string, roots []string) []string {
	t.Helper()
	args := append([]string{"-C", repoRoot, "ls-files", "-z", "--"}, roots...)
	out, err := exec.Command("git", args...).Output()
	if err == nil && len(out) > 0 {
		parts := strings.Split(string(out), "\x00")
		files := make([]string, 0, len(parts))
		for _, part := range parts {
			if part == "" {
				continue
			}
			files = append(files, filepath.ToSlash(part))
		}
		sort.Strings(files)
		return files
	}
	return typedStorageLegacyNameWalkFiles(t, repoRoot, roots)
}

func typedStorageLegacyNameWalkFiles(t *testing.T, repoRoot string, roots []string) []string {
	t.Helper()
	var files []string
	for _, root := range roots {
		rootPath := filepath.Join(repoRoot, root)
		if _, err := os.Stat(rootPath); err != nil {
			t.Fatalf("stat legacy-name scan root %s: %v", rootPath, err)
		}
		err := filepath.WalkDir(rootPath, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if d.IsDir() {
				switch d.Name() {
				case ".git", "node_modules", "vendor":
					return filepath.SkipDir
				}
				if strings.HasPrefix(d.Name(), ".") {
					return filepath.SkipDir
				}
				return nil
			}
			if strings.HasPrefix(d.Name(), ".") {
				return nil
			}
			rel, err := filepath.Rel(repoRoot, path)
			if err != nil {
				return err
			}
			files = append(files, filepath.ToSlash(rel))
			return nil
		})
		if err != nil {
			t.Fatalf("walk legacy-name scan root %s: %v", rootPath, err)
		}
	}
	sort.Strings(files)
	return files
}

func typedStorageLegacyNameScanSkipsGeneratedArtifact(rel string) bool {
	// These two frozen evidence namespaces preserve original source and logs;
	// their historical names are evidence, rather than current naming choices.
	// Keep the current report and every neighboring source/doc path audited.
	if strings.HasPrefix(rel, "docs/evidence/r1-row-store-5061/_artifacts/") ||
		strings.HasPrefix(rel, "docs/evidence/r1-row-store-5061/public-replay-M-3325dfe/") {
		return true
	}
	// CI test/race jobs write transient JSONL output before package tests run.
	return strings.HasPrefix(rel, "TreeDB/treedb-") && strings.HasSuffix(rel, ".jsonl")
}

func TestTypedStorageLegacyNameScanFrozenEvidenceBoundary(t *testing.T) {
	files := map[string]bool{
		"docs/evidence/r1-row-store-5061/_artifacts/source-original.txt":              false,
		"docs/evidence/r1-row-store-5061/public-replay-M-3325dfe/source-original.txt": false,
		"TreeDB/treedb-generated.jsonl":                                               false,
		"docs/evidence/r1-row-store-5061/README.md":                                   true,
		"docs/evidence/r1-row-store-5061/_artifacts-neighbor/current.md":              true,
		"docs/evidence/r1-row-store-5061/public-replay-M-3325dfe-neighbor/current.md": true,
		"docs/evidence/r1-row-store-5061/public-replay-M-other/current.md":            true,
		"docs/evidence/other/_artifacts/current.md":                                   true,
		"TreeDB/docs/evidence/r1-row-store-5061/_artifacts/current.md":                true,
		"TreeDB/docs/spec/current.md":                                                 true,
		"TreeDB/collections/current.go":                                               true,
		"TreeDB/collections/enabled_example_test.go":                                  true,
		"docs/current.md": true,
	}
	for _, inventory := range []string{"walk", "tracked"} {
		t.Run(inventory, func(t *testing.T) {
			repoRoot := t.TempDir()
			for rel := range files {
				path := filepath.Join(repoRoot, filepath.FromSlash(rel))
				if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
					t.Fatal(err)
				}
				// Use the same legacy pattern without adding a self-allowlist entry.
				if err := os.WriteFile(path, []byte(strings.Split(typedStorageLegacyNamePatternText(), "|")[0]+"\n"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if inventory == "tracked" {
				for _, args := range [][]string{{"init", "-q", repoRoot}, {"-C", repoRoot, "add", "--", "TreeDB", "docs"}} {
					if out, err := exec.Command("git", args...).CombinedOutput(); err != nil {
						t.Fatalf("git %v: %v: %s", args, err, out)
					}
				}
			}
			usage := scanTypedStorageLegacyNameUsageAtRoot(t, repoRoot)
			for rel, audited := range files {
				got, found := usage[rel]
				if found != audited || (found && got != (typedStorageLegacyNameUsage{matchingLines: 1, occurrences: 1})) {
					t.Errorf("scan %s: found=%t usage=%+v; want audited=%t with one match", rel, found, got, audited)
				}
			}
		})
	}
}

var typedStorageMarkdownReferencePatterns = []*regexp.Regexp{
	regexp.MustCompile(`\[[^\]]+\]\(([^)\s#?]+\.md)(?:#[^)]*)?\)`),
	regexp.MustCompile("`([^`\\s]+\\.md)`"),
}

func typedStorageMarkdownReferences(content string) []string {
	seen := make(map[string]struct{})
	var refs []string
	for _, pattern := range typedStorageMarkdownReferencePatterns {
		for _, match := range pattern.FindAllStringSubmatch(content, -1) {
			if len(match) < 2 {
				continue
			}
			ref := strings.TrimSpace(match[1])
			if ref == "" {
				continue
			}
			if _, ok := seen[ref]; ok {
				continue
			}
			seen[ref] = struct{}{}
			refs = append(refs, ref)
		}
	}
	sort.Strings(refs)
	return refs
}

func typedStorageMarkdownReferenceResolves(repoRoot, baseDir, ref string) bool {
	ref = strings.TrimSpace(ref)
	ref = strings.TrimSuffix(ref, ".")
	ref = strings.TrimSuffix(ref, ",")
	ref = strings.TrimSuffix(ref, ";")
	ref = strings.TrimPrefix(ref, "./")
	if idx := strings.IndexByte(ref, '#'); idx >= 0 {
		ref = ref[:idx]
	}
	var candidate string
	slashRef := filepath.FromSlash(ref)
	if filepath.IsAbs(slashRef) {
		candidate = slashRef
	} else if strings.HasPrefix(ref, "TreeDB/") || strings.HasPrefix(ref, "docs/") || strings.HasPrefix(ref, "experiments/") {
		candidate = filepath.Join(repoRoot, slashRef)
	} else {
		candidate = filepath.Join(baseDir, slashRef)
	}
	if strings.ContainsAny(candidate, "*?[") {
		matches, err := filepath.Glob(candidate)
		return err == nil && len(matches) > 0
	}
	info, err := os.Stat(candidate)
	return err == nil && !info.IsDir()
}
