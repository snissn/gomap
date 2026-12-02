package schemaadvisor

import (
	"encoding/json"
	"strings"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
)

func openTestManager(t *testing.T) (*collections.CollectionManager, func()) {
	t.Helper()
	opts := treedb.OptionsForSemantic(treedb.ProfileNoWALFast, t.TempDir())
	opts.IndexOuterLeavesInValueLog = true
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.ValueLog.Generational.Policy = treedb.ValueLogGenerationOff

	backend, closeFn, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open treedb: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	return mgr, func() {
		_ = mgr.Close()
		_ = closeFn()
	}
}

func TestValidateSchemaRules(t *testing.T) {
	bad := SchemaSpec{
		Name: "bad",
		Collections: []CollectionSpec{
			{
				Name:           "events",
				DocumentFormat: "json",
				Fields:         []FieldSpec{{Name: "repos", Type: "array_string"}},
				Indexes: []IndexSpec{
					{Name: "bad_compound", Components: []ComponentSpec{{Field: "a", Direction: 1}, {Field: "b", Direction: 1}, {Field: "c", Direction: 1}, {Field: "d", Direction: 1}, {Field: "e", Direction: 1}}},
					{Name: "repos", Field: "repos", ValueType: "string", MultiKey: false},
				},
			},
		},
	}
	issues := ValidateSchema(bad)
	if len(issues) < 2 {
		t.Fatalf("expected error + warning, got %+v", issues)
	}
	foundErr, foundWarn := false, false
	for _, iss := range issues {
		if iss.Severity == "error" && strings.Contains(iss.Message, "component count must be in [1,4]") {
			foundErr = true
		}
		if iss.Severity == "warning" && strings.Contains(iss.Message, "multi_key=true") {
			foundWarn = true
		}
	}
	if !foundErr || !foundWarn {
		t.Fatalf("missing expected error/warning in %+v", issues)
	}
}

func TestInspectDiffAndApplyOnlineBackfill(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	v1 := SchemaSpec{
		Name: "app-v1",
		Collections: []CollectionSpec{{
			Name:           "turns",
			DocumentFormat: "json",
			Indexes: []IndexSpec{
				{Name: "created_at", Field: "created_at", ValueType: "int64"},
			},
		}},
	}
	res1, err := Apply(mgr, v1, ApplyOptions{})
	if err != nil || len(res1.CollectionsCreated) != 1 {
		t.Fatalf("Apply v1: %+v err=%v", res1, err)
	}

	col, err := mgr.OpenCollection("turns")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	for i := 0; i < 20; i++ {
		repo := "snissn/gomap"
		if i%2 == 0 {
			repo = "snissn/physics"
		}
		raw, _ := json.Marshal(map[string]any{
			"id":         i,
			"repo":       repo,
			"status":     "done",
			"created_at": int64(1700000000 + i),
		})
		if _, err := col.Insert([]byte(strings.Repeat("a", 1)+string(rune('a'+i))), raw); err != nil {
			t.Fatalf("Insert: %v", err)
		}
	}
	if err := mgr.FlushAll(); err != nil {
		t.Fatalf("FlushAll: %v", err)
	}

	// Inspect live DB.
	insp, err := Inspect(mgr, 100)
	if err != nil || len(insp.Collections) != 1 || insp.Collections[0].DocumentCount != 20 {
		t.Fatalf("Inspect: %+v err=%v", insp, err)
	}

	// Upgrade schema to v2 with a new repo index -> online CreateIndex backfill.
	v2 := CloneSchema(v1)
	v2.Collections[0].Indexes = append(v2.Collections[0].Indexes, IndexSpec{Name: "repo", Field: "repo", ValueType: "string"})

	plan, err := Diff(mgr, v2)
	if err != nil || plan.InSync || len(plan.Actions) != 1 || plan.Actions[0].Kind != "create_index" {
		t.Fatalf("Diff v2: %+v err=%v", plan, err)
	}

	res2, err := Apply(mgr, v2, ApplyOptions{})
	if err != nil || len(res2.IndexesCreated) != 1 || res2.IndexesCreated[0] != "turns.repo" {
		t.Fatalf("Apply v2: %+v err=%v", res2, err)
	}

	// Reopen and verify backfilled index serves exact equality lookup.
	col2, err := mgr.OpenCollection("turns")
	if err != nil {
		t.Fatalf("OpenCollection v2: %v", err)
	}
	ids, err := col2.FindByIndex("repo", "snissn/gomap")
	if err != nil || len(ids) != 10 {
		t.Fatalf("expected 10 docs for snissn/gomap via backfilled index, got %d err=%v", len(ids), err)
	}

	// Idempotent diff should now report InSync=true.
	plan2, err := Diff(mgr, v2)
	if err != nil || !plan2.InSync {
		t.Fatalf("expected InSync after Apply, got %+v err=%v", plan2, err)
	}
}

func TestAdviseAndLoadTestCompareJSONAndBSON(t *testing.T) {
	jsonSchema := SchemaSpec{
		Name: "events-unindexed",
		Collections: []CollectionSpec{{
			Name:           "mcp_events",
			DocumentFormat: "json",
			Fields: []FieldSpec{
				{Name: "repo", Type: "string", Cardinality: 12, Skewed: true},
				{Name: "tool", Type: "string", Cardinality: 20},
				{Name: "is_error", Type: "bool", Skewed: true},
				{Name: "created_at", Type: "int64"},
				{Name: "unused_col", Type: "string", Cardinality: 5},
			},
			Indexes: []IndexSpec{
				{Name: "unused_col", Field: "unused_col", ValueType: "string"},
			},
		}},
	}
	wl := WorkloadSpec{
		Name:      "dashboard-api",
		ScaleDocs: map[string]int{"mcp_events": 1200},
		Queries: []QuerySpec{
			{
				Name:       "events_by_repo_and_error",
				Collection: "mcp_events",
				Weight:     5,
				Filters: []FilterSpec{
					{Field: "repo", Op: "eq"},
					{Field: "is_error", Op: "eq", Value: true},
				},
				SortField: "created_at",
				SortDesc:  true,
				Limit:     25,
			},
			{
				Name:       "recent_events",
				Collection: "mcp_events",
				Weight:     4,
				Filters:    []FilterSpec{{Field: "created_at", Op: "gte", Min: int64(1796030000)}},
				SortField:  "created_at",
				SortDesc:   true,
				Limit:      30,
			},
		},
	}

	advice := Advise(jsonSchema, wl)
	if advice.FullScanQueryCount != 2 {
		t.Fatalf("expected 2 full scans in unindexed baseline, got %d", advice.FullScanQueryCount)
	}
	if advice.UnusedIndexCount != 1 {
		t.Fatalf("expected 1 unused index, got %d", advice.UnusedIndexCount)
	}
	if len(advice.RecommendedSchema.Collections[0].Indexes) < 4 {
		t.Fatalf("expected recommended indexes for repo, is_error, created_at, got %+v", advice.RecommendedSchema.Collections[0].Indexes)
	}

	comp, err := CompareSchemas(jsonSchema, advice.RecommendedSchema, wl, LoadTestOptions{
		DefaultDocsPerCollection: 1200,
		IterationsPerQuery:       20,
		Seed:                     7,
	})
	if err != nil {
		t.Fatalf("CompareSchemas JSON: %v", err)
	}
	if len(comp.QueryComparisons) != 2 {
		t.Fatalf("expected 2 query comparisons, got %d", len(comp.QueryComparisons))
	}
	if comp.AvgSpeedupP50 <= 1.2 {
		t.Fatalf("expected measurable speedup from recommended indexes, got avg %.2fx (%s)", comp.AvgSpeedupP50, FormatComparisonMarkdown(comp))
	}

	// Also test BSON ESR compound index advisor + real FindByCompoundIndexRange load test.
	bsonSchema := SchemaSpec{
		Name: "bson-events",
		Collections: []CollectionSpec{{
			Name:           "events_bson",
			DocumentFormat: "bson",
			Fields: []FieldSpec{
				{Name: "repo", Type: "string", Cardinality: 12},
				{Name: "created_at", Type: "int64"},
			},
		}},
	}
	bsonWL := WorkloadSpec{
		Name:      "bson-dashboard",
		ScaleDocs: map[string]int{"events_bson": 1000},
		Queries: []QuerySpec{{
			Name:       "repo_recent",
			Collection: "events_bson",
			Weight:     5,
			Filters:    []FilterSpec{{Field: "repo", Op: "eq"}},
			SortField:  "created_at",
			SortDesc:   true,
			Limit:      20,
		}},
	}
	bsonAdvice := Advise(bsonSchema, bsonWL)
	foundCompound := false
	for _, r := range bsonAdvice.Recommendations {
		if r.Kind == "create_compound_index" {
			foundCompound = true
		}
	}
	if !foundCompound {
		t.Fatalf("expected create_compound_index recommendation for BSON workload, got %+v", bsonAdvice.Recommendations)
	}
	bsonComp, err := CompareSchemas(bsonSchema, bsonAdvice.RecommendedSchema, bsonWL, LoadTestOptions{
		DefaultDocsPerCollection: 1000,
		IterationsPerQuery:       20,
		Seed:                     9,
	})
	if err != nil {
		t.Fatalf("CompareSchemas BSON: %v", err)
	}
	if bsonComp.QueryComparisons[0].CandidatePath != "compound_index_range" {
		t.Fatalf("expected compound_index_range candidate path, got %+v", bsonComp.QueryComparisons[0])
	}
}

func TestDiffDetectsIndexMismatchAndReconcilesTextIndexes(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	v1 := SchemaSpec{
		Name: "reconcile-v1",
		Collections: []CollectionSpec{{
			Name:           "items",
			DocumentFormat: "json",
			Indexes: []IndexSpec{
				{Name: "by_code", Field: "code", ValueType: "string", Unique: false},
			},
		}},
	}
	if _, err := Apply(mgr, v1, ApplyOptions{}); err != nil {
		t.Fatalf("Apply v1: %v", err)
	}

	// Changing Unique on an existing index must report index_mismatch, not InSync.
	vMismatch := CloneSchema(v1)
	vMismatch.Collections[0].Indexes[0].Unique = true
	plan, err := Diff(mgr, vMismatch)
	if err != nil || plan.InSync || len(plan.Actions) != 1 || plan.Actions[0].Kind != "index_mismatch" {
		t.Fatalf("expected index_mismatch diff, got %+v err=%v", plan, err)
	}
	if _, err := Apply(mgr, vMismatch, ApplyOptions{}); err == nil {
		t.Fatalf("expected Apply to refuse silent index_mismatch")
	}

	// Adding a TextIndex on an existing collection must be diffed and backfilled via CreateTextIndex.
	vText := CloneSchema(v1)
	vText.Collections[0].TextIndexes = []TextIndexSpec{{
		Name:   "text_v2",
		Fields: []TextIndexFieldSpec{{Field: "body", Weight: 2.0}},
	}}
	planT, err := Diff(mgr, vText)
	if err != nil || planT.InSync || len(planT.Actions) != 1 || planT.Actions[0].Kind != "create_text_index" {
		t.Fatalf("expected create_text_index diff, got %+v err=%v", planT, err)
	}
	resT, err := Apply(mgr, vText, ApplyOptions{})
	if err != nil || len(resT.IndexesCreated) != 1 || resT.IndexesCreated[0] != "items.text_v2" {
		t.Fatalf("Apply create_text_index: %+v err=%v", resT, err)
	}
	planT2, err := Diff(mgr, vText)
	if err != nil || !planT2.InSync {
		t.Fatalf("expected InSync after CreateTextIndex, got %+v err=%v", planT2, err)
	}
}

func TestLoadTestNamedIndexAndResidualFiltersMatchBaseline(t *testing.T) {
	schema := SchemaSpec{
		Name: "named-index",
		Collections: []CollectionSpec{{
			Name:           "records",
			DocumentFormat: "json",
			Fields: []FieldSpec{
				{Name: "repo", Type: "string", Cardinality: 5, SampleVals: []string{"r0", "r1", "r2", "r3", "r4"}},
				{Name: "status", Type: "string", Cardinality: 2, SampleVals: []string{"ok", "err"}},
				{Name: "tag", Type: "string", Cardinality: 3, SampleVals: []string{"t0", "t1", "t2"}},
				{Name: "created_at", Type: "int64"},
			},
			Indexes: []IndexSpec{
				{Name: "by_repo", Field: "repo", ValueType: "string"},
				{Name: "by_status", Field: "status", ValueType: "string"},
				{Name: "by_created", Field: "created_at", ValueType: "int64"},
			},
		}},
	}
	wl := WorkloadSpec{
		Name:      "named-index-wl",
		ScaleDocs: map[string]int{"records": 200},
		Queries: []QuerySpec{
			{
				Name:       "named_eq",
				Collection: "records",
				Filters:    []FilterSpec{{Field: "repo", Op: "eq", Value: "r1"}},
				Limit:      50,
			},
			{
				Name:       "intersection_with_residual",
				Collection: "records",
				Filters: []FilterSpec{
					{Field: "repo", Op: "eq", Value: "r1"},
					{Field: "status", Op: "eq", Value: "ok"},
					{Field: "tag", Op: "eq", Value: "t0"},
				},
				Limit: 50,
			},
		},
	}
	base, err := RunLoadTest(schema, wl, LoadTestOptions{DefaultDocsPerCollection: 200, IterationsPerQuery: 5, Seed: 11, ForceFullScan: true})
	if err != nil {
		t.Fatalf("baseline: %v", err)
	}
	idx, err := RunLoadTest(schema, wl, LoadTestOptions{DefaultDocsPerCollection: 200, IterationsPerQuery: 5, Seed: 11, ForceFullScan: false})
	if err != nil {
		t.Fatalf("indexed: %v", err)
	}
	for i := range base.QueryResults {
		if base.QueryResults[i].DocsReturnedAvg != idx.QueryResults[i].DocsReturnedAvg || idx.QueryResults[i].DocsReturnedAvg == 0 {
			t.Fatalf("query %q returned mismatch: full_scan=%.1f indexed=%.1f",
				base.QueryResults[i].QueryName, base.QueryResults[i].DocsReturnedAvg, idx.QueryResults[i].DocsReturnedAvg)
		}
	}
}
