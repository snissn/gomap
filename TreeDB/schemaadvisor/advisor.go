package schemaadvisor

import (
	"fmt"
	"sort"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
)

// QueryPlanAssessment describes how one WorkloadSpec query executes against a schema.
type QueryPlanAssessment struct {
	QueryName          string  `json:"query_name"`
	Collection         string  `json:"collection"`
	Weight             int     `json:"weight"`
	AccessPath         string  `json:"access_path"` // compound_index_range | index_intersection | index_eq | index_range | text_search | full_scan
	IndexUsed          string  `json:"index_used,omitempty"`
	SecondaryIndexUsed string  `json:"secondary_index_used,omitempty"`
	EstimatedScanRatio float64 `json:"estimated_scan_ratio"` // 0..1 fraction of collection scanned
	NeedsIndex         bool    `json:"needs_index"`
	Note               string  `json:"note,omitempty"`
}

// Recommendation describes one actionable schema or index change.
type Recommendation struct {
	Priority        string         `json:"priority"` // high | medium | low
	Kind            string         `json:"kind"`     // create_index | create_compound_index | create_text_index | drop_unused_index | consider_bson_compound
	Collection      string         `json:"collection"`
	IndexName       string         `json:"index_name,omitempty"`
	ImpactScore     float64        `json:"impact_score"`
	AffectedQueries []string       `json:"affected_queries,omitempty"`
	Rationale       string         `json:"rationale"`
	IndexSpec       *IndexSpec     `json:"index_spec,omitempty"`
	TextIndexSpec   *TextIndexSpec `json:"text_index_spec,omitempty"`
}

// AdviceReport is the full output of Advise().
type AdviceReport struct {
	SchemaName         string                `json:"schema_name,omitempty"`
	WorkloadName       string                `json:"workload_name,omitempty"`
	QueryAssessments   []QueryPlanAssessment `json:"query_assessments"`
	Recommendations    []Recommendation      `json:"recommendations"`
	RecommendedSchema  SchemaSpec            `json:"recommended_schema"`
	FullScanQueryCount int                   `json:"full_scan_query_count"`
	UnusedIndexCount   int                   `json:"unused_index_count"`
}

// Advise analyzes schema against workload and recommends optimal TreeDB indexes
// (single-field, multi-key, BSON compound ESR indexes, text-v2 indexes, and
// unused/redundant index cleanup).
func Advise(schema SchemaSpec, workload WorkloadSpec) AdviceReport {
	recSchema := CloneSchema(schema)
	rep := AdviceReport{
		SchemaName:   schema.Name,
		WorkloadName: workload.Name,
	}

	colByName := make(map[string]CollectionSpec, len(schema.Collections))
	recColIdx := make(map[string]int, len(recSchema.Collections))
	for i, c := range schema.Collections {
		colByName[c.Name] = c
		recColIdx[c.Name] = i
	}

	usedIndexes := map[string]map[string]int{} // col -> indexName -> total weight
	for _, c := range schema.Collections {
		usedIndexes[c.Name] = map[string]int{}
	}

	type candidateKey struct {
		col       string
		kind      string
		signature string
	}
	type candidateAgg struct {
		rec     Recommendation
		queries map[string]bool
	}
	candidates := map[candidateKey]*candidateAgg{}
	addCandidate := func(key candidateKey, rec Recommendation, queryName string) {
		agg, ok := candidates[key]
		if !ok {
			agg = &candidateAgg{rec: rec, queries: map[string]bool{}}
			candidates[key] = agg
		}
		agg.rec.ImpactScore += rec.ImpactScore
		if queryName != "" && !agg.queries[queryName] {
			agg.queries[queryName] = true
			agg.rec.AffectedQueries = append(agg.rec.AffectedQueries, queryName)
		}
	}

	for _, q := range workload.Queries {
		w := q.Weight
		if w <= 0 {
			w = 1
		}
		col, ok := colByName[q.Collection]
		if !ok {
			rep.QueryAssessments = append(rep.QueryAssessments, QueryPlanAssessment{
				QueryName:          q.Name,
				Collection:         q.Collection,
				Weight:             w,
				AccessPath:         "full_scan",
				EstimatedScanRatio: 1.0,
				NeedsIndex:         true,
				Note:               "collection not declared in schema",
			})
			rep.FullScanQueryCount++
			continue
		}

		plan := assessQuery(col, q)
		plan.Weight = w
		rep.QueryAssessments = append(rep.QueryAssessments, plan)
		if plan.IndexUsed != "" {
			usedIndexes[col.Name][plan.IndexUsed] += w
		}
		if plan.SecondaryIndexUsed != "" {
			usedIndexes[col.Name][plan.SecondaryIndexUsed] += w
		}
		if plan.AccessPath == "full_scan" {
			rep.FullScanQueryCount++
		}

		// Collect candidate index recommendations for queries that scan too much or lack an index.
		docFmt := normalizeDocFormat(col.DocumentFormat)
		fieldMap := buildFieldMap(col)
		eqFilters, rangeFilters, textFilters := partitionFilters(q.Filters)

		// 1. Text search recommendation.
		if len(textFilters) > 0 && plan.AccessPath != "text_search" {
			tf := textFilters[0]
			tSpec := &TextIndexSpec{
				Name:           "text_default",
				StorePositions: true,
				Fields:         []TextIndexFieldSpec{{Field: tf.Field, Weight: 2.0}},
			}
			addCandidate(
				candidateKey{col: col.Name, kind: "create_text_index", signature: tf.Field},
				Recommendation{
					Priority:      "high",
					Kind:          "create_text_index",
					Collection:    col.Name,
					IndexName:     tSpec.Name,
					ImpactScore:   float64(w) * 12.0,
					Rationale:     fmt.Sprintf("Query %q performs text/contains filtering on %q without a text-v2 index; add a native TreeDB TextIndexVersionV2 index.", q.Name, tf.Field),
					TextIndexSpec: tSpec,
				},
				q.Name,
			)
		}

		// 2. BSON compound ESR index recommendation when combining equality + range/sort or multiple equalities.
		if docFmt == collections.DocumentFormatBSON && (len(eqFilters)+len(rangeFilters) >= 2 || (len(eqFilters) >= 1 && q.SortField != "")) {
			if plan.AccessPath != "compound_index_range" {
				comps, name := buildESRCompoundComponents(eqFilters, rangeFilters, q.SortField, q.SortDesc, fieldMap)
				if len(comps) >= 2 && !hasCompoundIndex(col, comps) {
					idxSpec := &IndexSpec{
						Name:       name,
						ValueType:  string(collections.IndexValueBSONOrderedV2),
						Components: comps,
					}
					addCandidate(
						candidateKey{col: col.Name, kind: "create_compound_index", signature: name},
						Recommendation{
							Priority:    "high",
							Kind:        "create_compound_index",
							Collection:  col.Name,
							IndexName:   name,
							ImpactScore: float64(w) * 15.0 * plan.EstimatedScanRatio,
							Rationale:   fmt.Sprintf("BSON collection %q can answer %q in a single bounded FindByCompoundIndexRange scan using ESR compound index %s.", col.Name, q.Name, name),
							IndexSpec:   idxSpec,
						},
						q.Name,
					)
				}
			}
			continue
		}

		// 3. Single-field / MultiKey index recommendations (JSON or single-predicate BSON).
		for _, ef := range eqFilters {
			if !hasSingleFieldIndex(col, ef.Field) {
				spec := makeSingleIndexSpec(ef.Field, fieldMap)
				sel := estimateFieldSelectivity(ef.Field, ef, fieldMap)
				prio := "high"
				if sel > 0.35 && len(eqFilters) == 1 {
					prio = "medium"
				}
				addCandidate(
					candidateKey{col: col.Name, kind: "create_index", signature: spec.Field},
					Recommendation{
						Priority:    prio,
						Kind:        "create_index",
						Collection:  col.Name,
						IndexName:   spec.Name,
						ImpactScore: float64(w) * (10.0 * (1.0 - minFloat(sel, 0.85))),
						Rationale:   fmt.Sprintf("Equality filter on %s.%s (est. selectivity %.1f%%) lacks a secondary index; adding %q enables O(log N + K) FindByIndexValue lookups and index intersection.", col.Name, ef.Field, sel*100, spec.Name),
						IndexSpec:   &spec,
					},
					q.Name,
				)
			}
		}

		// Range / Sort field index recommendation.
		sortOrRangeField := ""
		if len(rangeFilters) > 0 {
			sortOrRangeField = rangeFilters[0].Field
		} else if q.SortField != "" {
			sortOrRangeField = q.SortField
		}
		if sortOrRangeField != "" && !hasSingleFieldIndex(col, sortOrRangeField) {
			spec := makeSingleIndexSpec(sortOrRangeField, fieldMap)
			addCandidate(
				candidateKey{col: col.Name, kind: "create_index", signature: spec.Field},
				Recommendation{
					Priority:    "high",
					Kind:        "create_index",
					Collection:  col.Name,
					IndexName:   spec.Name,
					ImpactScore: float64(w) * 10.0,
					Rationale:   fmt.Sprintf("Range/sort access on %s.%s lacks an ordered index; adding %q enables bounded ascending FindDocumentsByIndexRange(Lower=cutoff, Limit=%d) (for unbounded newest-first top-K on JSON, pair with an inverted sort key or BSON compound index).", col.Name, sortOrRangeField, spec.Name, q.Limit),
					IndexSpec:   &spec,
				},
				q.Name,
			)
		}

		// Advisory note: high-frequency JSON equality + range/sort queries benefit from either composite sort key or BSON compound index.
		if docFmt == collections.DocumentFormatJSON && len(eqFilters) >= 1 && (len(rangeFilters) > 0 || q.SortField != "") && w >= 3 {
			eqField := eqFilters[0].Field
			tailField := q.SortField
			if len(rangeFilters) > 0 {
				tailField = rangeFilters[0].Field
			}
			if eqField != tailField {
				sig := eqField + "+" + tailField
				addCandidate(
					candidateKey{col: col.Name, kind: "consider_bson_compound", signature: sig},
					Recommendation{
						Priority:    "low",
						Kind:        "consider_bson_compound",
						Collection:  col.Name,
						IndexName:   eqField + "_" + tailField,
						ImpactScore: float64(w) * 3.0,
						Rationale:   fmt.Sprintf("High-weight JSON query %q filters by %q and orders/ranges by %q. Single-field index intersection + FindByIndexRange works in-place on JSON; for ultra-high QPS at >100k docs, consider a composite sort-key field (%s_%s) or migrating %q to document_format=\"bson\" with a native compound index.", q.Name, eqField, tailField, eqField, tailField, col.Name),
					},
					q.Name,
				)
			}
		}
	}

	// 4. Detect unused or shadowed indexes.
	for _, col := range schema.Collections {
		for _, idx := range col.Indexes {
			if usedIndexes[col.Name][idx.Name] == 0 {
				rep.UnusedIndexCount++
				rep.Recommendations = append(rep.Recommendations, Recommendation{
					Priority:    "low",
					Kind:        "drop_unused_index",
					Collection:  col.Name,
					IndexName:   idx.Name,
					ImpactScore: 1.5,
					Rationale:   fmt.Sprintf("Index %s.%s is unused by all %d workload queries; dropping unused secondary indexes reduces write amplification and storage overhead.", col.Name, idx.Name, len(workload.Queries)),
				})
			}
		}
	}

	// Sort candidate recommendations and apply create_index / create_compound_index / create_text_index to RecommendedSchema.
	var createdRecs []Recommendation
	for _, agg := range candidates {
		sort.Strings(agg.rec.AffectedQueries)
		createdRecs = append(createdRecs, agg.rec)
	}
	sort.Slice(createdRecs, func(i, j int) bool {
		if createdRecs[i].ImpactScore != createdRecs[j].ImpactScore {
			return createdRecs[i].ImpactScore > createdRecs[j].ImpactScore
		}
		if createdRecs[i].Collection != createdRecs[j].Collection {
			return createdRecs[i].Collection < createdRecs[j].Collection
		}
		return createdRecs[i].IndexName < createdRecs[j].IndexName
	})

	for _, r := range createdRecs {
		rep.Recommendations = append(rep.Recommendations, r)
		idxPos, ok := recColIdx[r.Collection]
		if !ok {
			continue
		}
		if r.IndexSpec != nil && !hasIndexName(recSchema.Collections[idxPos], r.IndexSpec.Name) {
			recSchema.Collections[idxPos].Indexes = append(recSchema.Collections[idxPos].Indexes, *r.IndexSpec)
		}
		if r.TextIndexSpec != nil && !hasTextIndexName(recSchema.Collections[idxPos], r.TextIndexSpec.Name) {
			recSchema.Collections[idxPos].TextIndexes = append(recSchema.Collections[idxPos].TextIndexes, *r.TextIndexSpec)
		}
	}

	sort.SliceStable(rep.Recommendations, func(i, j int) bool {
		pi, pj := priorityRank(rep.Recommendations[i].Priority), priorityRank(rep.Recommendations[j].Priority)
		if pi != pj {
			return pi < pj
		}
		return rep.Recommendations[i].ImpactScore > rep.Recommendations[j].ImpactScore
	})

	rep.RecommendedSchema = recSchema
	return rep
}

func priorityRank(p string) int {
	switch p {
	case "high":
		return 0
	case "medium":
		return 1
	default:
		return 2
	}
}

func minFloat(a, b float64) float64 {
	if a < b {
		return a
	}
	return b
}

func buildFieldMap(col CollectionSpec) map[string]FieldSpec {
	m := make(map[string]FieldSpec, len(col.Fields))
	for _, f := range col.Fields {
		m[f.Name] = f
	}
	return m
}

func partitionFilters(filters []FilterSpec) (eq, rng, txt []FilterSpec) {
	for _, f := range filters {
		switch strings.ToLower(strings.TrimSpace(f.Op)) {
		case "eq", "=":
			eq = append(eq, f)
		case "range", "gt", "gte", "lt", "lte":
			rng = append(rng, f)
		case "text", "contains":
			txt = append(txt, f)
		}
	}
	return eq, rng, txt
}

func estimateFieldSelectivity(field string, f FilterSpec, fields map[string]FieldSpec) float64 {
	if f.SelectivityHint > 0 && f.SelectivityHint <= 1 {
		return f.SelectivityHint
	}
	if fs, ok := fields[field]; ok {
		if fs.Cardinality > 0 {
			sel := 1.0 / float64(fs.Cardinality)
			if fs.Skewed && sel < 0.25 {
				sel *= 2.5
			}
			return minFloat(sel, 1.0)
		}
		if strings.EqualFold(fs.Type, "bool") {
			return 0.5
		}
	}
	return 0.1
}

func hasSingleFieldIndex(col CollectionSpec, field string) bool {
	for _, idx := range col.Indexes {
		if len(idx.Components) == 0 && (idx.Field == field || (idx.Field == "" && idx.Name == field)) {
			return true
		}
		if len(idx.Components) > 0 && idx.Components[0].Field == field {
			return true
		}
	}
	return false
}

func hasCompoundIndex(col CollectionSpec, comps []ComponentSpec) bool {
	for _, idx := range col.Indexes {
		if len(idx.Components) < len(comps) {
			continue
		}
		match := true
		for i, c := range comps {
			if idx.Components[i].Field != c.Field {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

func hasIndexName(col CollectionSpec, name string) bool {
	for _, idx := range col.Indexes {
		if idx.Name == name {
			return true
		}
	}
	return false
}

func hasTextIndexName(col CollectionSpec, name string) bool {
	for _, ti := range col.TextIndexes {
		if ti.Name == name {
			return true
		}
	}
	return false
}

func makeSingleIndexSpec(field string, fields map[string]FieldSpec) IndexSpec {
	vt := string(collections.IndexValueString)
	mk := false
	if fs, ok := fields[field]; ok {
		switch strings.ToLower(strings.TrimSpace(fs.Type)) {
		case "int64", "int", "integer":
			vt = string(collections.IndexValueInt64)
		case "double", "float", "float64":
			vt = string(collections.IndexValueDouble)
		case "bool", "boolean":
			vt = string(collections.IndexValueBool)
		case "array_string":
			vt = string(collections.IndexValueString)
			mk = true
		}
	}
	return IndexSpec{
		Name:      field,
		Field:     field,
		ValueType: vt,
		MultiKey:  mk,
	}
}

func buildESRCompoundComponents(eq, rng []FilterSpec, sortField string, sortDesc bool, fields map[string]FieldSpec) ([]ComponentSpec, string) {
	// Equality fields ordered by lowest selectivity (highest cardinality) first.
	sortedEq := append([]FilterSpec(nil), eq...)
	sort.SliceStable(sortedEq, func(i, j int) bool {
		return estimateFieldSelectivity(sortedEq[i].Field, sortedEq[i], fields) < estimateFieldSelectivity(sortedEq[j].Field, sortedEq[j], fields)
	})
	var comps []ComponentSpec
	seen := map[string]bool{}
	var nameParts []string
	for _, f := range sortedEq {
		if seen[f.Field] {
			continue
		}
		seen[f.Field] = true
		comps = append(comps, ComponentSpec{Field: f.Field, Direction: 1})
		nameParts = append(nameParts, f.Field)
	}
	// Sort / Range suffix.
	tailField := ""
	tailDir := 1
	if sortField != "" && !seen[sortField] {
		tailField = sortField
		if sortDesc {
			tailDir = -1
		}
	} else if len(rng) > 0 && !seen[rng[0].Field] {
		tailField = rng[0].Field
	}
	if tailField != "" {
		comps = append(comps, ComponentSpec{Field: tailField, Direction: tailDir})
		if tailDir < 0 {
			nameParts = append(nameParts, tailField+"_desc")
		} else {
			nameParts = append(nameParts, tailField)
		}
	}
	return comps, "idx_" + strings.Join(nameParts, "_")
}

func assessQuery(col CollectionSpec, q QuerySpec) QueryPlanAssessment {
	fields := buildFieldMap(col)
	eqFilters, rangeFilters, textFilters := partitionFilters(q.Filters)

	// 1. Text index match.
	if len(textFilters) > 0 {
		for _, ti := range col.TextIndexes {
			for _, f := range ti.Fields {
				if f.Field == textFilters[0].Field {
					return QueryPlanAssessment{
						QueryName:          q.Name,
						Collection:         col.Name,
						AccessPath:         "text_search",
						IndexUsed:          ti.Name,
						EstimatedScanRatio: 0.02,
						NeedsIndex:         false,
						Note:               "Uses TreeDB text-v2 BM25F inverted index",
					}
				}
			}
		}
	}

	// 2. BSON compound index prefix + range/sort match.
	if normalizeDocFormat(col.DocumentFormat) == collections.DocumentFormatBSON {
		eqSet := map[string]FilterSpec{}
		for _, f := range eqFilters {
			eqSet[f.Field] = f
		}
		bestScore := 0
		bestIdx := ""
		bestRatio := 1.0
		for _, idx := range col.Indexes {
			if len(idx.Components) < 2 {
				continue
			}
			prefixMatched := 0
			ratio := 1.0
			for _, comp := range idx.Components {
				if ef, ok := eqSet[comp.Field]; ok {
					prefixMatched++
					ratio *= estimateFieldSelectivity(ef.Field, ef, fields)
				} else {
					if (len(rangeFilters) > 0 && rangeFilters[0].Field == comp.Field) || q.SortField == comp.Field {
						prefixMatched++
						ratio *= 0.1
					}
					break
				}
			}
			if prefixMatched >= 2 && prefixMatched > bestScore {
				bestScore = prefixMatched
				bestIdx = idx.Name
				bestRatio = ratio
			}
		}
		if bestIdx != "" {
			return QueryPlanAssessment{
				QueryName:          q.Name,
				Collection:         col.Name,
				AccessPath:         "compound_index_range",
				IndexUsed:          bestIdx,
				EstimatedScanRatio: bestRatio,
				NeedsIndex:         false,
				Note:               fmt.Sprintf("Matched %d ESR component(s) via FindByCompoundIndexRange", bestScore),
			}
		}
	}

	// 3. Single-field equality indexes (with optional 2-index intersection).
	type eqMatch struct {
		idxName string
		sel     float64
	}
	var eqMatches []eqMatch
	for _, ef := range eqFilters {
		for _, idx := range col.Indexes {
			if len(idx.Components) == 0 && (idx.Field == ef.Field || (idx.Field == "" && idx.Name == ef.Field)) {
				eqMatches = append(eqMatches, eqMatch{
					idxName: idx.Name,
					sel:     estimateFieldSelectivity(ef.Field, ef, fields),
				})
				break
			}
		}
	}
	sort.Slice(eqMatches, func(i, j int) bool { return eqMatches[i].sel < eqMatches[j].sel })
	if len(eqMatches) >= 2 {
		return QueryPlanAssessment{
			QueryName:          q.Name,
			Collection:         col.Name,
			AccessPath:         "index_intersection",
			IndexUsed:          eqMatches[0].idxName,
			SecondaryIndexUsed: eqMatches[1].idxName,
			EstimatedScanRatio: eqMatches[0].sel * eqMatches[1].sel,
			NeedsIndex:         false,
			Note:               fmt.Sprintf("Intersects %s ∩ %s before fetching documents", eqMatches[0].idxName, eqMatches[1].idxName),
		}
	}
	if len(eqMatches) == 1 {
		return QueryPlanAssessment{
			QueryName:          q.Name,
			Collection:         col.Name,
			AccessPath:         "index_eq",
			IndexUsed:          eqMatches[0].idxName,
			EstimatedScanRatio: eqMatches[0].sel,
			NeedsIndex:         len(eqFilters) > 1,
			Note:               fmt.Sprintf("Uses FindByIndexValue(%q)", eqMatches[0].idxName),
		}
	}

	// 4. Ordered range or sort-limit index scan.
	rangeTarget := ""
	if len(rangeFilters) > 0 {
		rangeTarget = rangeFilters[0].Field
	} else if q.SortField != "" {
		rangeTarget = q.SortField
	}
	if rangeTarget != "" {
		for _, idx := range col.Indexes {
			if len(idx.Components) == 0 && (idx.Field == rangeTarget || (idx.Field == "" && idx.Name == rangeTarget)) {
				ratio := 0.15
				if q.Limit > 0 && len(eqFilters) == 0 && len(rangeFilters) == 0 {
					ratio = 0.02
				}
				return QueryPlanAssessment{
					QueryName:          q.Name,
					Collection:         col.Name,
					AccessPath:         "index_range",
					IndexUsed:          idx.Name,
					EstimatedScanRatio: ratio,
					NeedsIndex:         len(eqFilters) > 0,
					Note:               fmt.Sprintf("Uses FindDocumentsByIndexRange(%q, Desc=%v, Limit=%d)", idx.Name, q.SortDesc, q.Limit),
				}
			}
		}
	}

	return QueryPlanAssessment{
		QueryName:          q.Name,
		Collection:         col.Name,
		AccessPath:         "full_scan",
		EstimatedScanRatio: 1.0,
		NeedsIndex:         true,
		Note:               "No matching index; falls back to full primary collection scan",
	}
}
