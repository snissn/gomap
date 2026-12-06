package main

import (
	"fmt"
	"sort"
	"strings"
)

const (
	colorTreeDBNativeTemplateV1 = "#0f766e" // teal
	colorTreeDBNativeBSON       = "#2563eb" // royal blue
	colorTreeDBNativeJSON       = "#7c3aed" // violet
)

// mongoBaseTreeDBConfig strips per-cell scaling suffixes (_writers_N, _readers_N)
// so all concurrency points for one TreeDB (format, client_mode) share a series.
func mongoBaseTreeDBConfig(cfg string) string {
	s := strings.TrimSpace(cfg)
	for _, marker := range []string{"_writers_", "_readers_"} {
		if idx := strings.LastIndex(s, marker); idx > 0 {
			s = s[:idx]
		}
	}
	return s
}

func distinctMongoTreeDBConfigs(rows []mongoSummaryRow) []string {
	seen := make(map[string]struct{}, 4)
	var out []string
	for _, r := range rows {
		base := mongoBaseTreeDBConfig(r.TreeDBConfig)
		if base == "" {
			base = "treedb"
		}
		if _, ok := seen[base]; ok {
			continue
		}
		seen[base] = struct{}{}
		out = append(out, base)
	}
	sort.Slice(out, func(i, j int) bool {
		return treeDBConfigSortRank(out[i]) < treeDBConfigSortRank(out[j])
	})
	return out
}

func treeDBConfigSortRank(base string) string {
	low := strings.ReplaceAll(strings.ToLower(base), "-", "_")
	switch {
	case strings.Contains(low, "native_wire") && strings.Contains(low, "template_v1"):
		return "01_" + low
	case strings.Contains(low, "native_wire") && strings.Contains(low, "bson"):
		return "02_" + low
	case strings.Contains(low, "native_wire") && strings.Contains(low, "json"):
		return "03_" + low
	case strings.Contains(low, "native_wire"):
		return "04_" + low
	default:
		return "00_" + low
	}
}

func treeDBSeriesLabelAndColor(base string, singleSeries bool) (string, string) {
	if singleSeries {
		return "TreeDB", colorTreeDBPrimary
	}
	low := strings.ReplaceAll(strings.ToLower(base), "-", "_")
	switch {
	case strings.Contains(low, "native_wire") && strings.Contains(low, "template_v1"):
		if strings.Contains(low, "inproc") {
			return "TreeDB Native In-Proc (template-v1)", colorTreeDBNativeTemplateV1
		}
		return "TreeDB Native (template-v1)", colorTreeDBNativeTemplateV1
	case strings.Contains(low, "native_wire") && strings.Contains(low, "bson"):
		if strings.Contains(low, "inproc") {
			return "TreeDB Native In-Proc (BSON)", colorTreeDBNativeBSON
		}
		return "TreeDB Native (BSON)", colorTreeDBNativeBSON
	case strings.Contains(low, "native_wire") && strings.Contains(low, "json"):
		if strings.Contains(low, "inproc") {
			return "TreeDB Native In-Proc (JSON)", colorTreeDBNativeJSON
		}
		return "TreeDB Native (JSON)", colorTreeDBNativeJSON
	case strings.Contains(low, "bson"):
		return "TreeDB Mongo (BSON)", colorTreeDBPrimary
	case strings.Contains(low, "template_v1"):
		return "TreeDB Mongo (template-v1)", colorTreeDBTemplateV1Raw
	case strings.Contains(low, "json"):
		return "TreeDB Mongo (JSON)", colorTreeDBJSON
	default:
		return base, colorTreeDBPrimary
	}
}

func mongoRowsForBaseConfig(rows []mongoSummaryRow, base string) []mongoSummaryRow {
	var out []mongoSummaryRow
	for _, r := range rows {
		b := mongoBaseTreeDBConfig(r.TreeDBConfig)
		if b == "" {
			b = "treedb"
		}
		if b == base {
			out = append(out, r)
		}
	}
	return out
}

func mongoDistinctIndexCounts(rows []mongoSummaryRow) []int {
	seen := make(map[int]struct{}, len(rows))
	var out []int
	for _, r := range rows {
		if _, ok := seen[r.SecondaryIndexes]; ok {
			continue
		}
		seen[r.SecondaryIndexes] = struct{}{}
		out = append(out, r.SecondaryIndexes)
	}
	sort.Ints(out)
	return out
}

func mongoIndexLabelsFromCounts(counts []int) []string {
	out := make([]string, len(counts))
	for i, c := range counts {
		out[i] = strconvIndexLabel(c)
	}
	return out
}

func strconvIndexLabel(idx int) string {
	return fmt.Sprintf("%d idx", idx)
}

func mongoLoadIndexMultiSeries(loadRows []mongoSummaryRow, indexCounts []int, treeVal func(mongoSummaryRow) float64, mongoVal func(mongoSummaryRow) float64, suffix string) []chartSeries {
	configs := distinctMongoTreeDBConfigs(loadRows)
	single := len(configs) <= 1
	series := make([]chartSeries, 0, len(configs)+1)
	for _, cfg := range configs {
		cfgRows := mongoRowsForBaseConfig(loadRows, cfg)
		vals := make([]float64, len(indexCounts))
		for i, idx := range indexCounts {
			for _, r := range cfgRows {
				if r.SecondaryIndexes == idx {
					vals[i] = treeVal(r)
					break
				}
			}
		}
		label, color := treeDBSeriesLabelAndColor(cfg, single)
		if suffix != "" {
			label += " " + suffix
		}
		series = append(series, chartSeries{Name: label, Values: vals, Color: color})
	}
	mongoVals := make([]float64, len(indexCounts))
	for i, idx := range indexCounts {
		for _, r := range loadRows {
			if r.SecondaryIndexes == idx && mongoVal(r) > 0 {
				mongoVals[i] = mongoVal(r)
				break
			}
		}
	}
	mongoLabel := "MongoDB"
	if suffix != "" {
		mongoLabel += " " + suffix
	}
	series = append(series, chartSeries{Name: mongoLabel, Values: mongoVals, Color: colorMongoDB})
	return series
}

func mongoSweepMultiSeries(rows []mongoSummaryRow, idx int, prefix string, counts []int, primaryScope bool) []chartSeries {
	configs := distinctMongoTreeDBConfigs(rows)
	single := len(configs) <= 1
	series := make([]chartSeries, 0, len(configs)+1)
	for _, cfg := range configs {
		cfgRows := mongoRowsForBaseConfig(rows, cfg)
		var vals []float64
		if primaryScope {
			vals = mongoSweep(cfgRows, idx, prefix, "tree", counts)
		} else {
			vals = mongoSweepAny(cfgRows, idx, prefix, "tree", counts)
		}
		label, color := treeDBSeriesLabelAndColor(cfg, single)
		series = append(series, chartSeries{Name: label, Values: vals, Color: color})
	}
	var mongoVals []float64
	if primaryScope {
		mongoVals = mongoSweep(rows, idx, prefix, "mongo", counts)
	} else {
		mongoVals = mongoSweepAny(rows, idx, prefix, "mongo", counts)
	}
	series = append(series, chartSeries{Name: "MongoDB", Values: mongoVals, Color: colorMongoDB})
	return series
}

func mongoLoadProducerMultiSeries(loadRows []mongoSummaryRow, idx int, counts []int) []chartSeries {
	configs := distinctMongoTreeDBConfigs(loadRows)
	single := len(configs) <= 1
	series := make([]chartSeries, 0, len(configs)+1)
	for _, cfg := range configs {
		cfgRows := mongoRowsForBaseConfig(loadRows, cfg)
		label, color := treeDBSeriesLabelAndColor(cfg, single)
		series = append(series, chartSeries{
			Name:   label,
			Values: mongoLoadProducerOps(cfgRows, idx, counts, "tree"),
			Color:  color,
		})
	}
	series = append(series, chartSeries{
		Name:   "MongoDB",
		Values: mongoLoadProducerOps(loadRows, idx, counts, "mongo"),
		Color:  colorMongoDB,
	})
	return series
}

func renderMongoTier1Section(b *strings.Builder, rows []mongoSummaryRow) {
	renderMongoTierSection(
		b,
		rows,
		"tier1_",
		"MongoDB Compatibility Tier 1 Phases",
		"Side-by-side throughput (ops/sec) and speedup vs MongoDB across all Tier 1 compatibility phases ($inc, findAndModify, filtered count, estimatedDocumentCount, indexed distinct, updateMany, drop+recreate, wire compression, extended update operators, sorted remove, and retryable writes).",
	)
}

func renderMongoTier2Section(b *strings.Builder, rows []mongoSummaryRow) {
	renderMongoTierSection(
		b,
		rows,
		"tier2_",
		"MongoDB Compatibility Tier 2 Query Predicate Phases",
		"Side-by-side throughput (ops/sec) and speedup vs MongoDB across Tier 2 query predicate phases (anchored prefix $regex index pushdown, $elemMatch, combined $type/$size/$all/$mod, and logical $or/$nor/$not/$ne/$nin/$exists).",
	)
}

func renderMongoTierSection(b *strings.Builder, rows []mongoSummaryRow, phasePrefix, title, subtitle string) {
	var tierRows []mongoSummaryRow
	phaseSet := make(map[string]struct{})
	for _, r := range rows {
		if strings.HasPrefix(r.Phase, phasePrefix) {
			tierRows = append(tierRows, r)
			phaseSet[r.Phase] = struct{}{}
		}
	}
	if len(tierRows) == 0 {
		return
	}
	phases := make([]string, 0, len(phaseSet))
	for p := range phaseSet {
		phases = append(phases, p)
	}
	sort.Strings(phases)
	configs := distinctMongoTreeDBConfigs(tierRows)
	single := len(configs) <= 1

	b.WriteString("<div class=\"chart-group\"><h3>" + esc(title) + "</h3>")
	b.WriteString("<p class=\"subtle\">" + esc(subtitle) + "</p>")

	headers := []string{"indexes", "phase", "MongoDB ops/s"}
	numCols := []int{0, 2}
	for _, cfg := range configs {
		label, _ := treeDBSeriesLabelAndColor(cfg, single)
		colOps := len(headers)
		headers = append(headers, label+" ops/s", label+" vs Mongo")
		numCols = append(numCols, colOps, colOps+1)
	}

	indexes := mongoDistinctIndexCounts(tierRows)
	var body [][]string
	for _, idx := range indexes {
		for _, phase := range phases {
			var mongoOps float64
			byCfg := make(map[string]mongoSummaryRow, len(configs))
			for _, r := range tierRows {
				if r.SecondaryIndexes != idx || r.Phase != phase {
					continue
				}
				if r.MongoOpsSec > 0 && mongoOps == 0 {
					mongoOps = r.MongoOpsSec
				}
				byCfg[mongoBaseTreeDBConfig(r.TreeDBConfig)] = r
			}
			rowCells := []string{fmt.Sprintf("%d", idx), phase, fmtOps(mongoOps)}
			for _, cfg := range configs {
				r, ok := byCfg[cfg]
				if !ok {
					rowCells = append(rowCells, "-", "-")
					continue
				}
				ratio := r.TreeDBToMongoRatio
				if ratio == 0 && mongoOps > 0 && r.TreeDBOpsSec > 0 {
					ratio = r.TreeDBOpsSec / mongoOps
				}
				rowCells = append(rowCells, fmtOps(r.TreeDBOpsSec), fmtRatio(ratio))
			}
			body = append(body, rowCells)
		}
	}
	writeTable(b, headers, body, numericColumns(numCols...))
	b.WriteString("</div>")
}
