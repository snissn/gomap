package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/schemaadvisor"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "inspect":
		err = runInspect(os.Args[2:])
	case "validate":
		err = runValidate(os.Args[2:])
	case "diff":
		err = runDiff(os.Args[2:])
	case "apply":
		err = runApply(os.Args[2:])
	case "advise":
		err = runAdvise(os.Args[2:])
	case "loadtest":
		err = runLoadTest(os.Args[2:])
	case "-h", "--help", "help":
		usage()
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, `treedb-schema-advisor — Generic TreeDB schema organizer, load tester & index advisor

Usage:
  treedb-schema-advisor inspect  --db <dir> [--sample 1000] [--out-schema <file>] [--format md|json]
  treedb-schema-advisor validate --schema <schema.json> [--format md|json]
  treedb-schema-advisor diff     --db <dir> --schema <schema.json> [--format md|json]
  treedb-schema-advisor apply    --db <dir> --schema <schema.json> [--drop-extra] [--dry-run] [--format md|json]
  treedb-schema-advisor advise   --schema <schema.json> --workload <workload.json> [--verify] [--scale 5000] [--iters 60] [--out-schema <rec.json>] [--format md|json]
  treedb-schema-advisor loadtest --schema <schema.json> --workload <workload.json> [--compare <cand.json>] [--baseline-full-scan] [--scale 5000] [--iters 80] [--format md|json]
`)
}

func openManager(dbDir string, readOnly bool) (*collections.CollectionManager, func() error, error) {
	opts := treedb.OptionsForSemantic(treedb.ProfileNoWALFast, dbDir)
	opts.ReadOnly = readOnly
	opts.IndexOuterLeavesInValueLog = true
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.ValueLog.Generational.Policy = treedb.ValueLogGenerationOff

	backend, closeFn, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		return nil, nil, err
	}
	mgr := collections.NewCollectionManager(backend)
	cleanup := func() error {
		var firstErr error
		if !readOnly {
			if err := mgr.FlushAll(); err != nil && firstErr == nil {
				firstErr = err
			}
			if err := backend.Checkpoint(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		if err := mgr.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		if err := closeFn(); err != nil && firstErr == nil {
			firstErr = err
		}
		return firstErr
	}
	return mgr, cleanup, nil
}

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func runInspect(args []string) error {
	fs := flag.NewFlagSet("inspect", flag.ExitOnError)
	dbDir := fs.String("db", "", "TreeDB directory path")
	sample := fs.Int("sample", 1000, "Max documents sampled per collection for field profiling")
	outSchema := fs.String("out-schema", "", "Optional path to write starter schema JSON")
	format := fs.String("format", "md", "Output format: md or json")
	_ = fs.Parse(args)
	if strings.TrimSpace(*dbDir) == "" {
		return fmt.Errorf("--db is required")
	}
	mgr, cleanup, err := openManager(*dbDir, true)
	if err != nil {
		return err
	}
	defer func() { _ = cleanup() }()

	rep, err := schemaadvisor.Inspect(mgr, *sample)
	if err != nil {
		return err
	}
	if strings.TrimSpace(*outSchema) != "" {
		if err := schemaadvisor.WriteJSONFile(*outSchema, rep.ToSchemaSpec("inspected")); err != nil {
			return err
		}
	}
	if strings.EqualFold(*format, "json") {
		return printJSON(rep)
	}
	fmt.Print(schemaadvisor.FormatInspectMarkdown(rep))
	return nil
}

func runValidate(args []string) error {
	fs := flag.NewFlagSet("validate", flag.ExitOnError)
	schemaPath := fs.String("schema", "", "Path to schema JSON file")
	format := fs.String("format", "md", "Output format: md or json")
	_ = fs.Parse(args)
	if strings.TrimSpace(*schemaPath) == "" {
		return fmt.Errorf("--schema is required")
	}
	spec, err := schemaadvisor.LoadSchemaFile(*schemaPath)
	if err != nil {
		return err
	}
	issues := schemaadvisor.ValidateSchema(spec)
	if strings.EqualFold(*format, "json") {
		if err := printJSON(map[string]any{"valid": hasNoErrors(issues), "issues": issues}); err != nil {
			return err
		}
	} else {
		if len(issues) == 0 {
			fmt.Printf("Schema %q is valid (%d collections).\n", spec.Name, len(spec.Collections))
		} else {
			for _, iss := range issues {
				fmt.Printf("[%s] %s.%s: %s\n", strings.ToUpper(iss.Severity), iss.Collection, iss.Index, iss.Message)
			}
		}
	}
	if !hasNoErrors(issues) {
		return fmt.Errorf("schema validation failed")
	}
	return nil
}

func hasNoErrors(issues []schemaadvisor.ValidationIssue) bool {
	for _, iss := range issues {
		if iss.Severity == "error" {
			return false
		}
	}
	return true
}

func runDiff(args []string) error {
	fs := flag.NewFlagSet("diff", flag.ExitOnError)
	dbDir := fs.String("db", "", "TreeDB directory path")
	schemaPath := fs.String("schema", "", "Path to schema JSON file")
	format := fs.String("format", "md", "Output format: md or json")
	_ = fs.Parse(args)
	if strings.TrimSpace(*dbDir) == "" || strings.TrimSpace(*schemaPath) == "" {
		return fmt.Errorf("--db and --schema are required")
	}
	spec, err := schemaadvisor.LoadSchemaFile(*schemaPath)
	if err != nil {
		return err
	}
	mgr, cleanup, err := openManager(*dbDir, true)
	if err != nil {
		return err
	}
	defer func() { _ = cleanup() }()

	plan, err := schemaadvisor.Diff(mgr, spec)
	if err != nil {
		return err
	}
	if strings.EqualFold(*format, "json") {
		return printJSON(plan)
	}
	if plan.InSync {
		fmt.Println("Schema is in sync (0 actions needed).")
		return nil
	}
	for i, a := range plan.Actions {
		fmt.Printf("%d. [%s] %s.%s — %s\n", i+1, a.Kind, a.Collection, a.Index, a.Detail)
	}
	return nil
}

func runApply(args []string) error {
	fs := flag.NewFlagSet("apply", flag.ExitOnError)
	dbDir := fs.String("db", "", "TreeDB directory path")
	schemaPath := fs.String("schema", "", "Path to schema JSON file")
	dropExtra := fs.Bool("drop-extra", false, "Drop live indexes not declared in schema")
	dryRun := fs.Bool("dry-run", false, "Print reconciliation actions without mutating DB")
	format := fs.String("format", "md", "Output format: md or json")
	_ = fs.Parse(args)
	if strings.TrimSpace(*dbDir) == "" || strings.TrimSpace(*schemaPath) == "" {
		return fmt.Errorf("--db and --schema are required")
	}
	spec, err := schemaadvisor.LoadSchemaFile(*schemaPath)
	if err != nil {
		return err
	}
	mgr, cleanup, err := openManager(*dbDir, *dryRun)
	if err != nil {
		return err
	}
	defer func() { _ = cleanup() }()

	res, err := schemaadvisor.Apply(mgr, spec, schemaadvisor.ApplyOptions{
		DropExtraIndexes: *dropExtra,
		DryRun:           *dryRun,
	})
	if err != nil {
		return err
	}
	if strings.EqualFold(*format, "json") {
		return printJSON(res)
	}
	fmt.Printf("Apply complete (dry_run=%v): created %d collection(s), backfilled %d index(es), dropped %d index(es).\n",
		res.DryRun, len(res.CollectionsCreated), len(res.IndexesCreated), len(res.IndexesDropped))
	return nil
}

func runAdvise(args []string) error {
	fs := flag.NewFlagSet("advise", flag.ExitOnError)
	schemaPath := fs.String("schema", "", "Path to schema JSON file")
	workloadPath := fs.String("workload", "", "Path to workload JSON file")
	verify := fs.Bool("verify", false, "Run real TreeDB before/after load test comparing current vs recommended schema")
	baselineFullScan := fs.Bool("baseline-full-scan", false, "Force baseline to full scan during --verify (useful when auditing unindexed code paths)")
	scale := fs.Int("scale", 5000, "Default synthetic docs per collection for --verify")
	iters := fs.Int("iters", 60, "Iterations per query for --verify")
	outSchema := fs.String("out-schema", "", "Optional path to write recommended schema JSON")
	format := fs.String("format", "md", "Output format: md or json")
	_ = fs.Parse(args)
	if strings.TrimSpace(*schemaPath) == "" || strings.TrimSpace(*workloadPath) == "" {
		return fmt.Errorf("--schema and --workload are required")
	}
	spec, err := schemaadvisor.LoadSchemaFile(*schemaPath)
	if err != nil {
		return err
	}
	wl, err := schemaadvisor.LoadWorkloadFile(*workloadPath)
	if err != nil {
		return err
	}
	advice := schemaadvisor.Advise(spec, wl)
	if strings.TrimSpace(*outSchema) != "" {
		if err := schemaadvisor.WriteJSONFile(*outSchema, advice.RecommendedSchema); err != nil {
			return err
		}
	}
	var comp *schemaadvisor.ComparisonReport
	if *verify {
		comp, err = schemaadvisor.CompareSchemas(spec, advice.RecommendedSchema, wl, schemaadvisor.LoadTestOptions{
			DefaultDocsPerCollection: *scale,
			IterationsPerQuery:       *iters,
			ForceFullScan:            *baselineFullScan,
		})
		if err != nil {
			return err
		}
	}
	if strings.EqualFold(*format, "json") {
		return printJSON(map[string]any{"advice": advice, "verification": comp})
	}
	fmt.Print(schemaadvisor.FormatAdviceMarkdown(advice))
	if comp != nil {
		fmt.Println()
		fmt.Print(schemaadvisor.FormatComparisonMarkdown(comp))
	}
	return nil
}

func runLoadTest(args []string) error {
	fs := flag.NewFlagSet("loadtest", flag.ExitOnError)
	schemaPath := fs.String("schema", "", "Path to schema JSON file")
	comparePath := fs.String("compare", "", "Optional candidate schema JSON file for A/B comparison")
	workloadPath := fs.String("workload", "", "Path to workload JSON file")
	baselineFullScan := fs.Bool("baseline-full-scan", false, "Force baseline run to full scan")
	scale := fs.Int("scale", 5000, "Default synthetic docs per collection")
	iters := fs.Int("iters", 80, "Iterations per query")
	format := fs.String("format", "md", "Output format: md or json")
	_ = fs.Parse(args)
	if strings.TrimSpace(*schemaPath) == "" || strings.TrimSpace(*workloadPath) == "" {
		return fmt.Errorf("--schema and --workload are required")
	}
	spec, err := schemaadvisor.LoadSchemaFile(*schemaPath)
	if err != nil {
		return err
	}
	wl, err := schemaadvisor.LoadWorkloadFile(*workloadPath)
	if err != nil {
		return err
	}
	opts := schemaadvisor.LoadTestOptions{
		DefaultDocsPerCollection: *scale,
		IterationsPerQuery:       *iters,
		ForceFullScan:            *baselineFullScan,
	}
	if strings.TrimSpace(*comparePath) != "" {
		cand, err := schemaadvisor.LoadSchemaFile(*comparePath)
		if err != nil {
			return err
		}
		comp, err := schemaadvisor.CompareSchemas(spec, cand, wl, opts)
		if err != nil {
			return err
		}
		if strings.EqualFold(*format, "json") {
			return printJSON(comp)
		}
		fmt.Print(schemaadvisor.FormatComparisonMarkdown(comp))
		return nil
	}
	rep, err := schemaadvisor.RunLoadTest(spec, wl, opts)
	if err != nil {
		return err
	}
	if strings.EqualFold(*format, "json") {
		return printJSON(rep)
	}
	fmt.Printf("# TreeDB Load Test (%s / %s)\n\n", rep.SchemaName, rep.WorkloadName)
	fmt.Printf("- Total docs: **%d** | Insert: **%.0f docs/s** | Disk: **%.2f MiB**\n\n",
		rep.TotalDocs, rep.InsertDocsPerSec, float64(rep.DiskBytes)/(1024*1024))
	fmt.Println("| Query | Path | Index | p50 (µs) | p95 (µs) | QPS | Scanned | Returned |")
	fmt.Println("| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |")
	for _, q := range rep.QueryResults {
		idx := q.IndexUsed
		if idx == "" {
			idx = "—"
		}
		fmt.Printf("| `%s` | `%s` | `%s` | %.1f | %.1f | %.0f | %.0f | %.0f |\n",
			q.QueryName, q.AccessPath, idx, q.P50Micros, q.P95Micros, q.QPS, q.DocsScannedAvg, q.DocsReturnedAvg)
	}
	return nil
}
