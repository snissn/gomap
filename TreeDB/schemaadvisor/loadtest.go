package schemaadvisor

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
)

// LoadTestOptions controls synthetic data generation and query execution.
type LoadTestOptions struct {
	DefaultDocsPerCollection int    // default 5000
	IterationsPerQuery       int    // default 80
	Seed                     int64  // default 42
	ForceFullScan            bool   // ignore secondary indexes (useful for baseline comparison)
	WorkDir                  string // optional temp dir root
}

// QueryBenchmarkResult captures measured performance for one query.
type QueryBenchmarkResult struct {
	QueryName          string  `json:"query_name"`
	Collection         string  `json:"collection"`
	AccessPath         string  `json:"access_path"`
	IndexUsed          string  `json:"index_used,omitempty"`
	SecondaryIndexUsed string  `json:"secondary_index_used,omitempty"`
	Iterations         int     `json:"iterations"`
	DocsScannedAvg     float64 `json:"docs_scanned_avg"`
	DocsReturnedAvg    float64 `json:"docs_returned_avg"`
	P50Micros          float64 `json:"p50_micros"`
	P95Micros          float64 `json:"p95_micros"`
	P99Micros          float64 `json:"p99_micros"`
	QPS                float64 `json:"qps"`
}

// LoadTestReport captures write + query + disk metrics for one schema run.
type LoadTestReport struct {
	SchemaName       string                 `json:"schema_name,omitempty"`
	WorkloadName     string                 `json:"workload_name,omitempty"`
	TotalDocs        int                    `json:"total_docs"`
	InsertDurationMs float64                `json:"insert_duration_ms"`
	InsertDocsPerSec float64                `json:"insert_docs_per_sec"`
	DiskBytes        int64                  `json:"disk_bytes"`
	QueryResults     []QueryBenchmarkResult `json:"query_results"`
}

// QueryComparison compares one query between baseline and candidate schemas.
type QueryComparison struct {
	QueryName          string  `json:"query_name"`
	Collection         string  `json:"collection"`
	BaselinePath       string  `json:"baseline_path"`
	CandidatePath      string  `json:"candidate_path"`
	CandidateIndex     string  `json:"candidate_index,omitempty"`
	BaselineP50Micros  float64 `json:"baseline_p50_micros"`
	CandidateP50Micros float64 `json:"candidate_p50_micros"`
	SpeedupP50         float64 `json:"speedup_p50"`
	BaselineP95Micros  float64 `json:"baseline_p95_micros"`
	CandidateP95Micros float64 `json:"candidate_p95_micros"`
	SpeedupP95         float64 `json:"speedup_p95"`
	BaselineScanned    float64 `json:"baseline_scanned_avg"`
	CandidateScanned   float64 `json:"candidate_scanned_avg"`
	ScanReduction      float64 `json:"scan_reduction_x"`
}

// ComparisonReport compares baseline vs recommended schema load test runs.
type ComparisonReport struct {
	Baseline         LoadTestReport    `json:"baseline"`
	Candidate        LoadTestReport    `json:"candidate"`
	QueryComparisons []QueryComparison `json:"query_comparisons"`
	AvgSpeedupP50    float64           `json:"avg_speedup_p50"`
	DiskOverheadPct  float64           `json:"disk_overhead_pct"`
	WriteDeltaPct    float64           `json:"write_delta_pct"`
}

// RunLoadTest seeds a temporary TreeDB database with schema and benchmarks all
// queries in workload.
func RunLoadTest(schema SchemaSpec, workload WorkloadSpec, opts LoadTestOptions) (*LoadTestReport, error) {
	if opts.DefaultDocsPerCollection <= 0 {
		opts.DefaultDocsPerCollection = 5000
	}
	if opts.IterationsPerQuery <= 0 {
		opts.IterationsPerQuery = 80
	}
	if opts.Seed == 0 {
		opts.Seed = 42
	}

	tmpDir, err := os.MkdirTemp(opts.WorkDir, "treedb-schema-advisor-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmpDir)

	dbOpts := treedb.OptionsForSemantic(treedb.ProfileNoWALFast, tmpDir)
	dbOpts.IndexOuterLeavesInValueLog = true
	dbOpts.ValueLog.PointerThreshold = 512
	dbOpts.BackgroundCheckpointInterval = -1
	dbOpts.BackgroundCheckpointIdleDuration = -1
	dbOpts.BackgroundIndexVacuumInterval = -1
	dbOpts.ValueLog.Generational.Policy = treedb.ValueLogGenerationOff

	backend, closeFn, err := treedb.OpenBackendWithCachedLeafLog(dbOpts)
	if err != nil {
		return nil, fmt.Errorf("open treedb: %w", err)
	}
	defer func() {
		_ = closeFn()
	}()

	mgr := collections.NewCollectionManager(backend)
	defer func() {
		_ = mgr.Close()
	}()

	rng := rand.New(rand.NewSource(opts.Seed))
	colSpecs := make(map[string]CollectionSpec, len(schema.Collections))
	cols := make(map[string]*collections.Collection, len(schema.Collections))
	sampleDocs := make(map[string][]map[string]any, len(schema.Collections))

	insertStart := time.Now()
	totalDocs := 0
	for _, cs := range schema.Collections {
		meta, err := cs.ToCollectionMeta()
		if err != nil {
			return nil, err
		}
		if _, err := mgr.CreateCollection(meta); err != nil {
			return nil, fmt.Errorf("create collection %q: %w", cs.Name, err)
		}
		col, err := mgr.OpenCollection(cs.Name)
		if err != nil {
			return nil, fmt.Errorf("open collection %q: %w", cs.Name, err)
		}
		colSpecs[cs.Name] = cs
		cols[cs.Name] = col

		nDocs := opts.DefaultDocsPerCollection
		if workload.ScaleDocs != nil {
			if n, ok := workload.ScaleDocs[cs.Name]; ok && n > 0 {
				nDocs = n
			}
		}

		docFmt := normalizeDocFormat(cs.DocumentFormat)
		const batchSize = 512
		batchIDs := make([][]byte, 0, batchSize)
		batchDocs := make([][]byte, 0, batchSize)
		var samples []map[string]any
		for i := 0; i < nDocs; i++ {
			id := fmt.Sprintf("doc_%09d", i)
			docMap := generateSyntheticDoc(rng, cs, i, nDocs)
			docMap["id"] = id
			if len(samples) < 64 && i%maxInt(1, nDocs/64) == 0 {
				samples = append(samples, docMap)
			}
			var raw []byte
			if docFmt == collections.DocumentFormatBSON {
				raw, err = bson.Marshal(docMap)
			} else {
				raw, err = json.Marshal(docMap)
			}
			if err != nil {
				return nil, err
			}
			batchIDs = append(batchIDs, []byte(id))
			batchDocs = append(batchDocs, raw)
			if len(batchIDs) >= batchSize {
				if _, err := col.InsertBatch(batchIDs, batchDocs); err != nil {
					return nil, fmt.Errorf("insert batch %q: %w", cs.Name, err)
				}
				batchIDs = batchIDs[:0]
				batchDocs = batchDocs[:0]
			}
		}
		if len(batchIDs) > 0 {
			if _, err := col.InsertBatch(batchIDs, batchDocs); err != nil {
				return nil, fmt.Errorf("insert final batch %q: %w", cs.Name, err)
			}
		}
		sampleDocs[cs.Name] = samples
		totalDocs += nDocs
	}
	if err := mgr.FlushAll(); err != nil {
		return nil, fmt.Errorf("flush collections: %w", err)
	}
	if err := backend.Checkpoint(); err != nil {
		return nil, fmt.Errorf("checkpoint: %w", err)
	}
	insertDur := time.Since(insertStart)
	diskBytes := dirDiskBytes(tmpDir)

	rep := &LoadTestReport{
		SchemaName:       schema.Name,
		WorkloadName:     workload.Name,
		TotalDocs:        totalDocs,
		InsertDurationMs: float64(insertDur.Microseconds()) / 1000.0,
		InsertDocsPerSec: float64(totalDocs) / math.Max(insertDur.Seconds(), 1e-6),
		DiskBytes:        diskBytes,
	}

	for _, q := range workload.Queries {
		col, ok := cols[q.Collection]
		if !ok {
			continue
		}
		cs := colSpecs[q.Collection]
		plan := assessQuery(cs, q)
		if opts.ForceFullScan {
			plan.AccessPath = "full_scan"
			plan.IndexUsed = ""
			plan.SecondaryIndexUsed = ""
		}
		samples := sampleDocs[q.Collection]
		latencies := make([]float64, 0, opts.IterationsPerQuery)
		var totalScanned, totalReturned int64

		// Warmup 3 iterations.
		for w := 0; w < 3; w++ {
			_, _, _ = executeBenchQuery(col, cs, q, plan, samples, w)
		}

		qStart := time.Now()
		for iter := 0; iter < opts.IterationsPerQuery; iter++ {
			t0 := time.Now()
			scanned, returned, err := executeBenchQuery(col, cs, q, plan, samples, iter)
			if err != nil {
				return nil, fmt.Errorf("query %q (%s): %w", q.Name, plan.AccessPath, err)
			}
			latencies = append(latencies, float64(time.Since(t0).Nanoseconds())/1000.0)
			totalScanned += int64(scanned)
			totalReturned += int64(returned)
		}
		qTotal := time.Since(qStart)
		sort.Float64s(latencies)
		rep.QueryResults = append(rep.QueryResults, QueryBenchmarkResult{
			QueryName:          q.Name,
			Collection:         q.Collection,
			AccessPath:         plan.AccessPath,
			IndexUsed:          plan.IndexUsed,
			SecondaryIndexUsed: plan.SecondaryIndexUsed,
			Iterations:         opts.IterationsPerQuery,
			DocsScannedAvg:     float64(totalScanned) / float64(opts.IterationsPerQuery),
			DocsReturnedAvg:    float64(totalReturned) / float64(opts.IterationsPerQuery),
			P50Micros:          percentile(latencies, 0.50),
			P95Micros:          percentile(latencies, 0.95),
			P99Micros:          percentile(latencies, 0.99),
			QPS:                float64(opts.IterationsPerQuery) / math.Max(qTotal.Seconds(), 1e-6),
		})
	}
	return rep, nil
}

// CompareSchemas runs RunLoadTest on both baseline and candidate schemas using
// identical synthetic data and computes per-query speedups and scan reductions.
func CompareSchemas(baseline, candidate SchemaSpec, workload WorkloadSpec, opts LoadTestOptions) (*ComparisonReport, error) {
	baseOpts := opts
	baseRep, err := RunLoadTest(baseline, workload, baseOpts)
	if err != nil {
		return nil, fmt.Errorf("baseline loadtest: %w", err)
	}
	candOpts := opts
	candOpts.ForceFullScan = false
	candRep, err := RunLoadTest(candidate, workload, candOpts)
	if err != nil {
		return nil, fmt.Errorf("candidate loadtest: %w", err)
	}

	candByName := make(map[string]QueryBenchmarkResult, len(candRep.QueryResults))
	for _, qr := range candRep.QueryResults {
		candByName[qr.QueryName] = qr
	}

	comp := &ComparisonReport{
		Baseline:  *baseRep,
		Candidate: *candRep,
	}
	var sumSpeedup float64
	for _, b := range baseRep.QueryResults {
		c, ok := candByName[b.QueryName]
		if !ok {
			continue
		}
		sp50 := b.P50Micros / math.Max(c.P50Micros, 0.1)
		sp95 := b.P95Micros / math.Max(c.P95Micros, 0.1)
		scanRed := b.DocsScannedAvg / math.Max(c.DocsScannedAvg, 1.0)
		sumSpeedup += sp50
		comp.QueryComparisons = append(comp.QueryComparisons, QueryComparison{
			QueryName:          b.QueryName,
			Collection:         b.Collection,
			BaselinePath:       b.AccessPath,
			CandidatePath:      c.AccessPath,
			CandidateIndex:     c.IndexUsed,
			BaselineP50Micros:  b.P50Micros,
			CandidateP50Micros: c.P50Micros,
			SpeedupP50:         sp50,
			BaselineP95Micros:  b.P95Micros,
			CandidateP95Micros: c.P95Micros,
			SpeedupP95:         sp95,
			BaselineScanned:    b.DocsScannedAvg,
			CandidateScanned:   c.DocsScannedAvg,
			ScanReduction:      scanRed,
		})
	}
	if len(comp.QueryComparisons) > 0 {
		comp.AvgSpeedupP50 = sumSpeedup / float64(len(comp.QueryComparisons))
	}
	if baseRep.DiskBytes > 0 {
		comp.DiskOverheadPct = (float64(candRep.DiskBytes-baseRep.DiskBytes) / float64(baseRep.DiskBytes)) * 100.0
	}
	if baseRep.InsertDocsPerSec > 0 {
		comp.WriteDeltaPct = ((candRep.InsertDocsPerSec - baseRep.InsertDocsPerSec) / baseRep.InsertDocsPerSec) * 100.0
	}
	return comp, nil
}

func generateSyntheticDoc(rng *rand.Rand, cs CollectionSpec, idx, total int) map[string]any {
	doc := make(map[string]any, len(cs.Fields)+1)
	nowBase := int64(1796000000)
	for _, f := range cs.Fields {
		card := f.Cardinality
		if card <= 0 {
			card = 20
		}
		switch strings.ToLower(strings.TrimSpace(f.Type)) {
		case "bool", "boolean":
			if f.Skewed {
				doc[f.Name] = rng.Float64() < 0.08
			} else {
				doc[f.Name] = rng.Intn(2) == 0
			}
		case "int64", "int", "integer":
			if f.MinInt != 0 || f.MaxInt != 0 {
				span := f.MaxInt - f.MinInt + 1
				if span <= 0 {
					span = 1000
				}
				doc[f.Name] = f.MinInt + int64(idx*int(span)/maxInt(1, total))
			} else if strings.Contains(strings.ToLower(f.Name), "at") || strings.Contains(strings.ToLower(f.Name), "time") {
				// Monotonic realistic timestamps spanning 7 days.
				doc[f.Name] = nowBase + int64(idx)*30
			} else {
				doc[f.Name] = int64(pickBucket(rng, card, f.Skewed))
			}
		case "double", "float", "float64":
			doc[f.Name] = float64(pickBucket(rng, card, f.Skewed)) * 1.25
		case "array_string":
			n := 1 + rng.Intn(2)
			arr := make([]string, 0, n)
			for k := 0; k < n; k++ {
				arr = append(arr, pickStringVal(rng, f, card))
			}
			doc[f.Name] = arr
		case "text":
			topic := pickStringVal(rng, f, card)
			doc[f.Name] = fmt.Sprintf("Event %d for %s handling %s index query path verification", idx, topic, f.Name)
		default:
			doc[f.Name] = pickStringVal(rng, f, card)
		}
	}
	return doc
}

func pickBucket(rng *rand.Rand, card int, skewed bool) int {
	if card <= 1 {
		return 0
	}
	if skewed && rng.Float64() < 0.7 {
		hot := maxInt(1, card/5)
		return rng.Intn(hot)
	}
	return rng.Intn(card)
}

func pickStringVal(rng *rand.Rand, f FieldSpec, card int) string {
	if len(f.SampleVals) > 0 {
		b := pickBucket(rng, len(f.SampleVals), f.Skewed)
		return f.SampleVals[b]
	}
	b := pickBucket(rng, card, f.Skewed)
	return fmt.Sprintf("%s_%04d", f.Name, b)
}

func executeBenchQuery(col *collections.Collection, cs CollectionSpec, q QuerySpec, plan QueryPlanAssessment, samples []map[string]any, iter int) (scanned int, returned int, err error) {
	limit := q.Limit
	if limit <= 0 {
		limit = 50
	}
	docFmt := normalizeDocFormat(cs.DocumentFormat)
	sample := map[string]any{}
	if len(samples) > 0 {
		sample = samples[iter%len(samples)]
	}
	eqFilters, rangeFilters, textFilters := partitionFilters(q.Filters)

	resolveEqVal := func(f FilterSpec) any {
		if f.Value != nil {
			return normalizeFilterVal(f.Value)
		}
		if v, ok := sample[f.Field]; ok {
			if arr, ok := v.([]string); ok && len(arr) > 0 {
				return arr[0]
			}
			return v
		}
		return "val_0000"
	}

	switch plan.AccessPath {
	case "text_search":
		qStr := "verification"
		if len(textFilters) > 0 {
			if s, ok := textFilters[0].Value.(string); ok && s != "" {
				qStr = s
			}
		}
		resp, err := col.SearchText(collections.TextSearchOptions{
			IndexName: plan.IndexUsed,
			Query:     qStr,
			TopK:      limit,
		})
		if err != nil {
			return 0, 0, err
		}
		return len(resp.Results), len(resp.Results), nil

	case "compound_index_range":
		var idxDef IndexSpec
		for _, idx := range cs.Indexes {
			if idx.Name == plan.IndexUsed {
				idxDef = idx
				break
			}
		}
		eqByField := map[string]FilterSpec{}
		for _, ef := range eqFilters {
			eqByField[ef.Field] = ef
		}
		var prefix []bson.RawValue
		for _, comp := range idxDef.Components {
			ef, ok := eqByField[comp.Field]
			if !ok {
				break
			}
			rv, rErr := toBSONRawValue(resolveEqVal(ef))
			if rErr != nil {
				return 0, 0, rErr
			}
			prefix = append(prefix, rv)
		}
		opts := collections.CompoundIndexRangeOptions{
			Prefix: prefix,
			Lower:  collections.IndexRangeBound{Unbounded: true},
			Upper:  collections.IndexRangeBound{Unbounded: true},
			Limit:  limit,
			Desc:   q.SortDesc,
		}
		if len(rangeFilters) > 0 {
			rf := rangeFilters[0]
			if rf.Min != nil {
				opts.Lower = collections.IndexRangeBound{Value: normalizeFilterVal(rf.Min), Inclusive: true}
			}
			if rf.Max != nil {
				opts.Upper = collections.IndexRangeBound{Value: normalizeFilterVal(rf.Max), Inclusive: true}
			}
		}
		ids, _, err := col.FindByCompoundIndexRange(plan.IndexUsed, opts)
		if err != nil {
			return 0, 0, err
		}
		for _, id := range ids {
			_, _ = col.Get(id)
		}
		return len(ids), len(ids), nil

	case "index_intersection":
		f1Name := resolveIndexField(cs, plan.IndexUsed)
		f2Name := resolveIndexField(cs, plan.SecondaryIndexUsed)
		var f1, f2 FilterSpec
		for _, ef := range eqFilters {
			if ef.Field == f1Name {
				f1 = ef
			}
			if ef.Field == f2Name {
				f2 = ef
			}
		}
		ids1, err := col.FindByIndexValue(plan.IndexUsed, resolveEqVal(f1))
		if err != nil {
			return 0, 0, err
		}
		ids2, err := col.FindByIndexValue(plan.SecondaryIndexUsed, resolveEqVal(f2))
		if err != nil {
			return 0, 0, err
		}
		set := make(map[string]struct{}, len(ids2))
		for _, id := range ids2 {
			set[string(id)] = struct{}{}
		}
		for _, id := range ids1 {
			if _, ok := set[string(id)]; !ok {
				continue
			}
			raw, gErr := col.Get(id)
			if gErr != nil || len(raw) == 0 {
				continue
			}
			scanned++
			if matchesRemainingFilters(raw, docFmt, q.Filters, sample, resolveEqVal) {
				returned++
				if returned >= limit && q.SortField == "" {
					break
				}
			}
		}
		if returned > limit {
			returned = limit
		}
		return scanned, returned, nil

	case "index_eq":
		fieldName := resolveIndexField(cs, plan.IndexUsed)
		var target FilterSpec
		for _, ef := range eqFilters {
			if ef.Field == fieldName {
				target = ef
				break
			}
		}
		ids, err := col.FindByIndexValue(plan.IndexUsed, resolveEqVal(target))
		if err != nil {
			return 0, 0, err
		}
		// Fetch matching docs and apply any remaining filters.
		for _, id := range ids {
			raw, gErr := col.Get(id)
			if gErr != nil || len(raw) == 0 {
				continue
			}
			scanned++
			if matchesRemainingFilters(raw, docFmt, q.Filters, sample, resolveEqVal) {
				returned++
				if returned >= limit && q.SortField == "" {
					break
				}
			}
		}
		if returned > limit {
			returned = limit
		}
		return scanned, returned, nil

	case "index_range":
		// TreeDB's single-field JSON FindDocumentsByIndexRange scans in ascending order;
		// descending top-K uses either a lower-bounded window scan (e.g. >= cutoff),
		// an inverted sort-key index, or BSON FindByCompoundIndexRange(Desc: true).
		opts := collections.IndexRangeOptions{
			Lower: collections.IndexRangeBound{Unbounded: true},
			Upper: collections.IndexRangeBound{Unbounded: true},
			Limit: limit,
			Desc:  false,
		}
		if len(rangeFilters) > 0 {
			rf := rangeFilters[0]
			if rf.Min != nil {
				opts.Lower = collections.IndexRangeBound{Value: normalizeFilterVal(rf.Min), Inclusive: true}
			}
			if rf.Max != nil {
				opts.Upper = collections.IndexRangeBound{Value: normalizeFilterVal(rf.Max), Inclusive: true}
			}
		}
		hasResidual := len(eqFilters) > 0 || len(textFilters) > 0 || len(rangeFilters) > 1
		if !hasResidual {
			docs, _, err := col.FindDocumentsByIndexRange(plan.IndexUsed, opts)
			if err != nil {
				return 0, 0, err
			}
			return len(docs), len(docs), nil
		}
		// When residual filters exist, scan range entries until limit matching docs are collected.
		opts.Limit = 1 << 20
		_, err := col.ScanBorrowedDocumentsByIndexRange(plan.IndexUsed, opts, func(rec collections.BorrowedDocumentRecord) (bool, error) {
			scanned++
			if matchesRemainingFilters(rec.Document, docFmt, q.Filters, sample, resolveEqVal) {
				returned++
				if returned >= limit {
					return false, nil
				}
			}
			return true, nil
		})
		if err != nil {
			return scanned, returned, err
		}
		return scanned, returned, nil

	default:
		// Full primary scan.
		var afterID []byte
		for {
			var lastID []byte
			more, err := col.ScanDocumentsAfterFunc(afterID, 2048, func(rec collections.DocumentRecord) (bool, error) {
				lastID = append(lastID[:0], rec.ID...)
				scanned++
				if matchesRemainingFilters(rec.Document, docFmt, q.Filters, sample, resolveEqVal) {
					returned++
				}
				return true, nil
			})
			if err != nil {
				return scanned, returned, err
			}
			if !more || len(lastID) == 0 {
				break
			}
			afterID = append(afterID[:0], lastID...)
		}
		if returned > limit {
			returned = limit
		}
		return scanned, returned, nil
	}
}

func matchesRemainingFilters(raw []byte, docFmt collections.DocumentFormat, filters []FilterSpec, sample map[string]any, resolveEq func(FilterSpec) any) bool {
	if len(filters) == 0 {
		return true
	}
	var doc map[string]any
	if docFmt == collections.DocumentFormatBSON {
		if bson.Unmarshal(raw, &doc) != nil {
			return false
		}
	} else {
		if json.Unmarshal(raw, &doc) != nil {
			return false
		}
	}
	for _, f := range filters {
		v, exists := doc[f.Field]
		if !exists {
			return false
		}
		switch strings.ToLower(strings.TrimSpace(f.Op)) {
		case "eq", "=":
			want := resolveEq(f)
			if arr, ok := v.([]any); ok {
				hit := false
				for _, elem := range arr {
					if fmt.Sprintf("%v", elem) == fmt.Sprintf("%v", want) {
						hit = true
						break
					}
				}
				if !hit {
					return false
				}
			} else if fmt.Sprintf("%v", normalizeFilterVal(v)) != fmt.Sprintf("%v", want) {
				return false
			}
		case "range", "gte", "gt", "lte", "lt":
			vn, ok := toFloat(v)
			if !ok {
				return false
			}
			if f.Min != nil {
				if mn, ok := toFloat(f.Min); ok && vn < mn {
					return false
				}
			}
			if f.Max != nil {
				if mx, ok := toFloat(f.Max); ok && vn > mx {
					return false
				}
			}
		case "contains", "text":
			want := "verification"
			if s, ok := f.Value.(string); ok && s != "" {
				want = strings.ToLower(s)
			}
			if !strings.Contains(strings.ToLower(fmt.Sprintf("%v", v)), want) {
				return false
			}
		}
	}
	return true
}

func normalizeFilterVal(v any) any {
	switch x := v.(type) {
	case float64:
		if float64(int64(x)) == x {
			return int64(x)
		}
		return x
	case int:
		return int64(x)
	case int32:
		return int64(x)
	default:
		return v
	}
}

func toFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case int:
		return float64(x), true
	case int32:
		return float64(x), true
	case int64:
		return float64(x), true
	case float64:
		return x, true
	default:
		return 0, false
	}
}

func toBSONRawValue(v any) (bson.RawValue, error) {
	t, b, err := bson.MarshalValue(v)
	if err != nil {
		return bson.RawValue{}, err
	}
	return bson.RawValue{Type: t, Value: b}, nil
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func dirDiskBytes(root string) int64 {
	var total int64
	_ = filepath.Walk(root, func(_ string, info os.FileInfo, err error) error {
		if err == nil && info != nil && !info.IsDir() {
			total += info.Size()
		}
		return nil
	})
	return total
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func resolveIndexField(cs CollectionSpec, indexName string) string {
	for _, idx := range cs.Indexes {
		if idx.Name == indexName {
			if idx.Field != "" {
				return idx.Field
			}
			if len(idx.Components) > 0 {
				return idx.Components[0].Field
			}
			return idx.Name
		}
	}
	return indexName
}
