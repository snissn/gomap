package schemaadvisor

import (
	"fmt"
	"strings"
)

// FormatInspectMarkdown renders an InspectReport as concise GitHub-flavored Markdown.
func FormatInspectMarkdown(rep *InspectReport) string {
	var b strings.Builder
	b.WriteString("# TreeDB Schema Inspection\n\n")
	if rep == nil || len(rep.Collections) == 0 {
		b.WriteString("No collections found.\n")
		return b.String()
	}
	b.WriteString("| Collection | Format | Docs | Size | Secondary Indexes | Text Indexes |\n")
	b.WriteString("| --- | --- | ---: | ---: | --- | --- |\n")
	for _, c := range rep.Collections {
		idxNames := make([]string, 0, len(c.Indexes))
		for _, idx := range c.Indexes {
			if len(idx.Components) > 0 {
				var parts []string
				for _, comp := range idx.Components {
					dir := "asc"
					if comp.Direction < 0 {
						dir = "desc"
					}
					parts = append(parts, comp.Field+":"+dir)
				}
				idxNames = append(idxNames, fmt.Sprintf("%s(%s)", idx.Name, strings.Join(parts, ",")))
			} else if idx.MultiKey {
				idxNames = append(idxNames, idx.Name+"(mk)")
			} else {
				idxNames = append(idxNames, idx.Name)
			}
		}
		tNames := make([]string, 0, len(c.TextIndexes))
		for _, ti := range c.TextIndexes {
			tNames = append(tNames, ti.Name)
		}
		fmt.Fprintf(&b, "| `%s` | `%s` | %d | %.1f KiB | %s | %s |\n",
			c.Name, c.DocumentFormat, c.DocumentCount, float64(c.EstimatedBytes)/1024.0,
			noneOrJoin(idxNames), noneOrJoin(tNames))
	}
	return b.String()
}

// FormatAdviceMarkdown renders an AdviceReport as concise Markdown.
func FormatAdviceMarkdown(rep AdviceReport) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# TreeDB Index Advisor Report (%s / %s)\n\n", rep.SchemaName, rep.WorkloadName)
	fmt.Fprintf(&b, "- Queries analyzed: **%d** (**%d** full scans)\n", len(rep.QueryAssessments), rep.FullScanQueryCount)
	fmt.Fprintf(&b, "- Unused indexes: **%d**\n", rep.UnusedIndexCount)
	fmt.Fprintf(&b, "- Recommendations: **%d**\n\n", len(rep.Recommendations))

	b.WriteString("## Query Plan Assessment\n\n")
	b.WriteString("| Query | Collection | Weight | Access Path | Index | Est. Scan |\n")
	b.WriteString("| --- | --- | ---: | --- | --- | ---: |\n")
	for _, q := range rep.QueryAssessments {
		idx := q.IndexUsed
		if q.SecondaryIndexUsed != "" {
			idx += " ∩ " + q.SecondaryIndexUsed
		}
		if idx == "" {
			idx = "—"
		}
		fmt.Fprintf(&b, "| `%s` | `%s` | %d | `%s` | `%s` | %.1f%% |\n",
			q.QueryName, q.Collection, q.Weight, q.AccessPath, idx, q.EstimatedScanRatio*100)
	}

	if len(rep.Recommendations) > 0 {
		b.WriteString("\n## Recommendations\n\n")
		for i, r := range rep.Recommendations {
			fmt.Fprintf(&b, "%d. **[%s] `%s` on `%s.%s`** (impact %.1f): %s\n",
				i+1, strings.ToUpper(r.Priority), r.Kind, r.Collection, r.IndexName, r.ImpactScore, r.Rationale)
		}
	}
	return b.String()
}

// FormatComparisonMarkdown renders a ComparisonReport as concise Markdown.
func FormatComparisonMarkdown(rep *ComparisonReport) string {
	var b strings.Builder
	b.WriteString("# TreeDB Schema Load Test Comparison\n\n")
	fmt.Fprintf(&b, "- Total docs seeded: **%d**\n", rep.Candidate.TotalDocs)
	fmt.Fprintf(&b, "- Insert throughput: **%.0f docs/s** (baseline) → **%.0f docs/s** (candidate, %+.1f%%)\n",
		rep.Baseline.InsertDocsPerSec, rep.Candidate.InsertDocsPerSec, rep.WriteDeltaPct)
	fmt.Fprintf(&b, "- Disk footprint: **%.2f MiB** → **%.2f MiB** (%+.1f%%)\n",
		float64(rep.Baseline.DiskBytes)/(1024*1024), float64(rep.Candidate.DiskBytes)/(1024*1024), rep.DiskOverheadPct)
	fmt.Fprintf(&b, "- Average p50 speedup: **%.2fx**\n\n", rep.AvgSpeedupP50)

	b.WriteString("| Query | Baseline Path | Candidate Path | Base p50 (µs) | Cand p50 (µs) | Speedup | Scanned Base → Cand |\n")
	b.WriteString("| --- | --- | --- | ---: | ---: | ---: | --- |\n")
	for _, qc := range rep.QueryComparisons {
		candLabel := qc.CandidatePath
		if qc.CandidateIndex != "" {
			candLabel += " (" + qc.CandidateIndex + ")"
		}
		fmt.Fprintf(&b, "| `%s` | `%s` | `%s` | %.1f | %.1f | **%.2fx** | %.0f → %.0f |\n",
			qc.QueryName, qc.BaselinePath, candLabel,
			qc.BaselineP50Micros, qc.CandidateP50Micros, qc.SpeedupP50,
			qc.BaselineScanned, qc.CandidateScanned)
	}
	return b.String()
}

func noneOrJoin(items []string) string {
	if len(items) == 0 {
		return "—"
	}
	return "`" + strings.Join(items, "`, `") + "`"
}
