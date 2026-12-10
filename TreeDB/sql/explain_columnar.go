package sql

import (
	"context"
	"database/sql/driver"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

// ColumnarExecutionPath identifies the exact physical execution path chosen
// for an analytical or scan query in EXPLAIN / EXPLAIN ANALYZE output.
type ColumnarExecutionPath string

const (
	ColumnarPathQueryReadyGeneration ColumnarExecutionPath = "QueryReadyColumnGeneration"
	ColumnarPathAutoAggregateMeta    ColumnarExecutionPath = "AutoAggregateMetadata"
	ColumnarPathTopKZoneMapPrune     ColumnarExecutionPath = "TopKZoneMapPrune"
	ColumnarPathColumnSidecar        ColumnarExecutionPath = "ColumnSidecar"
	ColumnarPathRowScan              ColumnarExecutionPath = "RowScan"
)

// ColumnarExplainTelemetry captures structured columnar execution telemetry
// surfaced in EXPLAIN and EXPLAIN ANALYZE notes.
type ColumnarExplainTelemetry struct {
	Path                  ColumnarExecutionPath
	AggregateMetadataMode string
	AggregateMetadataName string
	PartsTotal            int
	PartsPruned           int
	RowsScanned           int64
	RowsReturned          int
	WallDuration          time.Duration
	HasAnalyze            bool
}

// FormatColumnarExplainNote renders ColumnarExplainTelemetry as a concise,
// machine-parseable note string included in EXPLAIN / EXPLAIN ANALYZE output.
func FormatColumnarExplainNote(t ColumnarExplainTelemetry, showTiming bool) string {
	var b strings.Builder
	b.WriteString("columnar_path=")
	b.WriteString(string(t.Path))
	if t.AggregateMetadataMode != "" {
		b.WriteString(" aggregate_metadata=")
		b.WriteString(t.AggregateMetadataMode)
	}
	if t.AggregateMetadataName != "" {
		b.WriteString(" aggregate_metadata_name=")
		b.WriteString(url.QueryEscape(t.AggregateMetadataName))
	}
	b.WriteString(" parts_total=")
	b.WriteString(strconv.Itoa(t.PartsTotal))
	b.WriteString(" parts_pruned=")
	b.WriteString(strconv.Itoa(t.PartsPruned))
	b.WriteString(" rows_scanned=")
	b.WriteString(strconv.FormatInt(t.RowsScanned, 10))
	if t.HasAnalyze && showTiming {
		b.WriteString(" wall_time=")
		b.WriteString(t.WallDuration.String())
	}
	return b.String()
}

// ParseColumnarExplainTelemetry parses structured columnar telemetry from an
// EXPLAIN / EXPLAIN ANALYZE notes column string.
func ParseColumnarExplainTelemetry(notes string) (ColumnarExplainTelemetry, bool) {
	var out ColumnarExplainTelemetry
	found := false
	for _, seg := range strings.Split(notes, ";") {
		seg = strings.TrimSpace(seg)
		if !strings.HasPrefix(seg, "columnar_path=") {
			continue
		}
		found = true
		for _, tok := range strings.Fields(seg) {
			k, v, ok := strings.Cut(tok, "=")
			if !ok {
				continue
			}
			switch k {
			case "columnar_path":
				out.Path = ColumnarExecutionPath(v)
			case "aggregate_metadata":
				out.AggregateMetadataMode = v
			case "aggregate_metadata_name":
				if unescaped, err := url.QueryUnescape(v); err == nil {
					out.AggregateMetadataName = unescaped
				} else {
					out.AggregateMetadataName = v
				}
			case "parts_total":
				if n, err := strconv.Atoi(v); err == nil {
					out.PartsTotal = n
				}
			case "parts_pruned":
				if n, err := strconv.Atoi(v); err == nil {
					out.PartsPruned = n
				}
			case "rows_scanned":
				if n, err := strconv.ParseInt(v, 10, 64); err == nil {
					out.RowsScanned = n
				}
			case "wall_time":
				if d, err := time.ParseDuration(v); err == nil {
					out.WallDuration = d
					out.HasAnalyze = true
				}
			}
		}
	}
	if !found {
		return ColumnarExplainTelemetry{}, false
	}
	for _, seg := range strings.Split(notes, ";") {
		seg = strings.TrimSpace(seg)
		if strings.HasPrefix(seg, "analyze:") {
			out.HasAnalyze = true
			for _, tok := range strings.Fields(strings.TrimPrefix(seg, "analyze:")) {
				if k, v, ok := strings.Cut(tok, "="); ok && k == "rows" {
					if n, err := strconv.Atoi(v); err == nil {
						out.RowsReturned = n
					}
				}
			}
		}
	}
	return out, true
}

func explainShowTiming(opts *ExplainOptions) bool {
	return opts == nil || opts.Timing == nil || *opts.Timing
}

func classifyStandardExplainPath(route query.RouteKind) ColumnarExecutionPath {
	switch route {
	case query.RouteColumnSidecar, query.RouteColumnarScan:
		return ColumnarPathColumnSidecar
	default:
		return ColumnarPathRowScan
	}
}

func enrichStandardExplainPlan(
	ctx context.Context,
	col *collections.Collection,
	plan query.ExplainPlan,
	opts *ExplainOptions,
	aggMode aggregateMetadataMode,
	stats *query.ExecutionStats,
	elapsed time.Duration,
	hasAnalyze bool,
) (query.ExplainPlan, error) {
	route := plan.Route
	if stats != nil && stats.Route != "" {
		route = stats.Route
	}
	path := classifyStandardExplainPath(route)
	aggMetaName := ""
	if route == query.RouteColumnSidecar &&
		((hasAnalyze && stats != nil && stats.AggregateMetadataUsed) || (!hasAnalyze && plan.AggregateMetadataName != "")) {
		path = ColumnarPathAutoAggregateMeta
		aggMetaName = plan.AggregateMetadataName
	}
	t := ColumnarExplainTelemetry{
		Path:                  path,
		AggregateMetadataMode: aggMode.String(),
		AggregateMetadataName: aggMetaName,
		HasAnalyze:            hasAnalyze,
		WallDuration:          elapsed,
	}
	if stats != nil {
		t.PartsTotal = int(stats.PartsTotal)
		t.PartsPruned = int(stats.PartsPruned)
		t.RowsScanned = stats.RowsExamined
	} else if col != nil && (route == query.RouteColumnarScan || route == query.RouteColumnSidecar) {
		partCount, err := col.ColumnStoreActivePartCount(ctx)
		if err != nil {
			return query.ExplainPlan{}, err
		}
		t.PartsTotal = partCount
	}
	notes := make([]string, len(plan.Notes), len(plan.Notes)+1)
	copy(notes, plan.Notes)
	notes = append(notes, FormatColumnarExplainNote(t, explainShowTiming(opts)))
	plan.Notes = notes
	return plan, nil
}

// tryExecColumnarExplain handles EXPLAIN / EXPLAIN ANALYZE for queries that
// dispatch onto the parallel QueryReadyColumnGeneration / AutoAggregateMetadata
// fast path, reporting exact execution path, parts total vs. pruned, rows
// scanned, and wall duration.
func tryExecColumnarExplain(
	ctx context.Context,
	conn *sqlConn,
	col *collections.Collection,
	colHandle *cachedCollectionHandle,
	sel *SelectStmt,
	params []ParamValue,
	qopts query.QueryOptions,
) (driver.Rows, bool, error) {
	if sel == nil || !sel.Explain || sel.Join != nil {
		return nil, false, nil
	}
	if sel.ExplainOpts != nil && sel.ExplainOpts.Analyze && qopts.MaxResultBytes > 0 {
		return nil, false, nil
	}
	aggMode := conn.effectiveAggMetaMode(ctx)
	plan, schema, ok := matchQueryReadySQLPlan(col, sel, params, aggMode)
	if !ok {
		return nil, false, nil
	}
	if !qrdAllowsMaxScanDocs(ctx, col, colHandle, schema, qopts.MaxScanDocs) {
		return nil, false, nil
	}
	if qrdShouldSkipColdWideQRBG(plan, schema, col, colHandle) {
		return nil, false, nil
	}
	if err := validateExplainOptions(sel.ExplainOpts); err != nil {
		return nil, true, err
	}

	meta := col.Meta()
	engine := collections.InferCollectionEngine(meta)

	explainPlan := query.ExplainPlan{
		Engine:           engine,
		Route:            query.RouteColumnSidecar,
		PushedPredicates: plan.pushedPreds,
		Notes: []string{
			fmt.Sprintf("lowered onto QueryReadyColumnGeneration (%s)", plan.req.Kind),
		},
	}

	if sel.ExplainOpts != nil && sel.ExplainOpts.Analyze {
		maxMem := effectiveMaxMemBytesFromCtx(ctx, qopts.MaxMemoryBytes)
		execRes, handled, err := executeQueryReadySQLPlan(ctx, col, colHandle, plan, schema, maxMem)
		if err != nil {
			return nil, true, err
		}
		if !handled {
			return nil, false, nil
		}
		if qopts.MaxScanDocs > 0 && int64(execRes.res.Diagnostics.RowsScanned) > qopts.MaxScanDocs {
			return nil, false, nil
		}
		rowCount, emitErr := emitQueryReadyResult(ctx, plan, execRes.res, maxMem, func([]query.Value) error { return nil })
		if emitErr != nil {
			return nil, true, emitErr
		}
		telemetry := ColumnarExplainTelemetry{
			Path:                  execRes.path,
			AggregateMetadataMode: aggMode.String(),
			PartsTotal:            execRes.partsTot,
			PartsPruned:           execRes.partsPrun,
			RowsScanned:           int64(execRes.res.Diagnostics.RowsScanned),
			RowsReturned:          rowCount,
			WallDuration:          execRes.wallDur,
			HasAnalyze:            true,
		}
		if execRes.path == ColumnarPathAutoAggregateMeta {
			telemetry.AggregateMetadataName = plan.matchedAggMeta
		}
		explainPlan.Notes = append(explainPlan.Notes, FormatColumnarExplainNote(telemetry, explainShowTiming(sel.ExplainOpts)))
		explainPlan = appendExplainAnalyzeNotes(explainPlan, sel.ExplainOpts, rowCount, execRes.wallDur)
		return newExplainRows(col, explainPlan), true, nil
	}

	// Non-ANALYZE EXPLAIN: report planned path and known part count.
	plannedPath := ColumnarPathQueryReadyGeneration
	aggName := ""
	partsTot := schema.totalParts
	if st, ok := colHandle.cachedQueryReadyStats(); ok && st.PartsProduced > 0 {
		partsTot = st.PartsProduced
	}
	partsPrun := 0

	switch {
	case aggMode == aggMetaAuto && plan.matchedAggMeta != "" && !schema.hasMutations:
		plannedPath = ColumnarPathAutoAggregateMeta
		aggName = plan.matchedAggMeta
		partsPrun = partsTot
	case plan.req.TopK > 0 && (plan.req.Kind == collections.ColumnPhysicalQueryGroupMinInt64 || plan.req.Kind == collections.ColumnPhysicalQueryGroupMaxInt64):
		plannedPath = ColumnarPathTopKZoneMapPrune
	case !schema.hasColumnShredded && !col.HasPreparedQueryReadyColumnGeneration():
		plannedPath = ColumnarPathColumnSidecar
	}

	telemetry := ColumnarExplainTelemetry{
		Path:                  plannedPath,
		AggregateMetadataMode: aggMode.String(),
		AggregateMetadataName: aggName,
		PartsTotal:            partsTot,
		PartsPruned:           partsPrun,
		RowsScanned:           0,
		HasAnalyze:            false,
	}
	explainPlan.Notes = append(explainPlan.Notes, FormatColumnarExplainNote(telemetry, false))
	return newExplainRows(col, explainPlan), true, nil
}
