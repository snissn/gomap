package main

import (
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/schemaadvisor"
)

func TestCLIApplyDiffInspectAndAdvise(t *testing.T) {
	tmp := t.TempDir()
	dbDir := filepath.Join(tmp, "db")
	schemaPath := filepath.Join(tmp, "schema.json")
	workloadPath := filepath.Join(tmp, "workload.json")
	recPath := filepath.Join(tmp, "recommended.json")

	schema := schemaadvisor.SchemaSpec{
		Version: 1,
		Name:    "cli-smoke",
		Collections: []schemaadvisor.CollectionSpec{{
			Name:           "events",
			DocumentFormat: "json",
			Fields: []schemaadvisor.FieldSpec{
				{Name: "repo", Type: "string", Cardinality: 8},
				{Name: "created_at", Type: "int64"},
			},
		}},
	}
	if err := schemaadvisor.WriteJSONFile(schemaPath, schema); err != nil {
		t.Fatal(err)
	}
	wl := schemaadvisor.WorkloadSpec{
		Name:      "cli-wl",
		ScaleDocs: map[string]int{"events": 300},
		Queries: []schemaadvisor.QuerySpec{{
			Name:       "by_repo",
			Collection: "events",
			Weight:     5,
			Filters:    []schemaadvisor.FilterSpec{{Field: "repo", Op: "eq"}},
			Limit:      20,
		}},
	}
	if err := schemaadvisor.WriteJSONFile(workloadPath, wl); err != nil {
		t.Fatal(err)
	}

	if err := runValidate([]string{"--schema", schemaPath}); err != nil {
		t.Fatalf("runValidate: %v", err)
	}
	if err := runApply([]string{"--db", dbDir, "--schema", schemaPath}); err != nil {
		t.Fatalf("runApply: %v", err)
	}
	if err := runDiff([]string{"--db", dbDir, "--schema", schemaPath}); err != nil {
		t.Fatalf("runDiff: %v", err)
	}
	if err := runInspect([]string{"--db", dbDir, "--format", "json"}); err != nil {
		t.Fatalf("runInspect: %v", err)
	}
	if err := runAdvise([]string{"--schema", schemaPath, "--workload", workloadPath, "--verify", "--scale", "300", "--iters", "10", "--out-schema", recPath}); err != nil {
		t.Fatalf("runAdvise: %v", err)
	}
	rec, err := schemaadvisor.LoadSchemaFile(recPath)
	if err != nil || len(rec.Collections[0].Indexes) == 0 {
		t.Fatalf("expected recommended index in %s: %+v err=%v", recPath, rec, err)
	}
}
