package schemaadvisor

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/snissn/gomap/TreeDB/collections"
)

// InspectReport summarizes a live TreeDB database schema, document counts,
// indexes, and observed field profiles.
type InspectReport struct {
	GeneratedAt string              `json:"generated_at"`
	Collections []CollectionInspect `json:"collections"`
}

// CollectionInspect summarizes one live TreeDB collection.
type CollectionInspect struct {
	Name           string               `json:"name"`
	DocumentFormat string               `json:"document_format"`
	DocumentCount  int                  `json:"document_count"`
	EstimatedBytes int64                `json:"estimated_bytes"`
	SampledDocs    int                  `json:"sampled_docs"`
	Indexes        []IndexSpec          `json:"indexes"`
	TextIndexes    []TextIndexSpec      `json:"text_indexes,omitempty"`
	VectorIndexes  []string             `json:"vector_indexes,omitempty"`
	ObservedFields []ObservedFieldStats `json:"observed_fields,omitempty"`
}

// ObservedFieldStats summarizes sampled value types & cardinality for a field.
type ObservedFieldStats struct {
	Name           string   `json:"name"`
	InferredType   string   `json:"inferred_type"`
	PresentCount   int      `json:"present_count"`
	DistinctValues int      `json:"distinct_values"`
	Selectivity    float64  `json:"selectivity"` // distinct / present (higher = more selective)
	SampleValues   []string `json:"sample_values,omitempty"`
}

// DiffAction describes one schema reconciliation step.
type DiffAction struct {
	Kind       string `json:"kind"` // create_collection | create_index | extra_index | format_mismatch
	Collection string `json:"collection"`
	Index      string `json:"index,omitempty"`
	Detail     string `json:"detail"`
}

// DiffPlan reports the delta between a live TreeDB database and a desired SchemaSpec.
type DiffPlan struct {
	InSync  bool         `json:"in_sync"`
	Actions []DiffAction `json:"actions"`
}

// ApplyOptions controls schema reconciliation behavior.
type ApplyOptions struct {
	DropExtraIndexes bool // default false for safety
	DryRun           bool
}

// ApplyResult reports what Apply created, backfilled, or dropped.
type ApplyResult struct {
	DryRun             bool         `json:"dry_run,omitempty"`
	CollectionsCreated []string     `json:"collections_created,omitempty"`
	IndexesCreated     []string     `json:"indexes_created,omitempty"`
	IndexesDropped     []string     `json:"indexes_dropped,omitempty"`
	Actions            []DiffAction `json:"actions"`
}

// Inspect reads metadata and samples documents across every collection in mgr.
func Inspect(mgr *collections.CollectionManager, samplePerCollection int) (*InspectReport, error) {
	if mgr == nil {
		return nil, errors.New("schemaadvisor: collection manager is nil")
	}
	if samplePerCollection <= 0 {
		samplePerCollection = 1000
	}
	metas, err := mgr.ListCollections()
	if err != nil {
		return nil, fmt.Errorf("list collections: %w", err)
	}
	sort.Slice(metas, func(i, j int) bool { return metas[i].Name < metas[j].Name })

	rep := &InspectReport{
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		Collections: make([]CollectionInspect, 0, len(metas)),
	}
	for _, meta := range metas {
		col, err := mgr.OpenCollection(meta.Name)
		if err != nil {
			return nil, fmt.Errorf("open collection %q: %w", meta.Name, err)
		}
		ci := CollectionInspect{
			Name:           meta.Name,
			DocumentFormat: string(meta.Options.DocumentFormat),
			Indexes:        make([]IndexSpec, 0, len(meta.Indexes)),
		}
		if ci.DocumentFormat == "" {
			ci.DocumentFormat = string(collections.DocumentFormatJSON)
		}
		for _, idx := range meta.Indexes {
			spec := IndexSpec{
				Name:               idx.Name,
				Field:              idx.Field,
				ValueType:          string(idx.ValueType),
				Unique:             idx.Unique,
				MultiKey:           idx.MultiKey,
				Sparse:             idx.Sparse,
				PartialFilter:      idx.PartialFilter,
				ExpireAfterSeconds: idx.ExpireAfterSeconds,
			}
			for _, comp := range idx.Components {
				spec.Components = append(spec.Components, ComponentSpec{
					Field:     comp.Field,
					Direction: int(comp.Direction),
				})
			}
			ci.Indexes = append(ci.Indexes, spec)
		}
		for _, ti := range meta.TextIndexes {
			ts := TextIndexSpec{Name: ti.Name, StorePositions: ti.StorePositions}
			for _, f := range ti.Fields {
				ts.Fields = append(ts.Fields, TextIndexFieldSpec{Field: f.Field, Weight: f.Weight})
			}
			ci.TextIndexes = append(ci.TextIndexes, ts)
		}
		for _, vi := range meta.VectorIndexes {
			ci.VectorIndexes = append(ci.VectorIndexes, vi.Name)
		}

		// Scan documents to count docs, bytes, and profile sampled fields.
		type fieldAcc struct {
			present  int
			types    map[string]int
			distinct map[string]struct{}
			samples  []string
		}
		fieldStats := map[string]*fieldAcc{}
		const maxDistinctTrack = 4096

		var afterID []byte
		for {
			var lastID []byte
			more, err := col.ScanDocumentsAfterFunc(afterID, 2048, func(rec collections.DocumentRecord) (bool, error) {
				lastID = append(lastID[:0], rec.ID...)
				ci.DocumentCount++
				ci.EstimatedBytes += int64(len(rec.ID) + len(rec.Document))
				if ci.SampledDocs < samplePerCollection {
					ci.SampledDocs++
					var docMap map[string]any
					var parseErr error
					if meta.Options.DocumentFormat == collections.DocumentFormatBSON {
						parseErr = bson.Unmarshal(rec.Document, &docMap)
					} else {
						parseErr = json.Unmarshal(rec.Document, &docMap)
					}
					if parseErr == nil {
						for k, v := range docMap {
							if v == nil {
								continue
							}
							acc, ok := fieldStats[k]
							if !ok {
								acc = &fieldAcc{
									types:    map[string]int{},
									distinct: map[string]struct{}{},
								}
								fieldStats[k] = acc
							}
							acc.present++
							ft, sv := classifyValue(v)
							acc.types[ft]++
							if len(acc.distinct) < maxDistinctTrack {
								if _, seen := acc.distinct[sv]; !seen {
									acc.distinct[sv] = struct{}{}
									if len(acc.samples) < 5 && len(sv) <= 64 {
										acc.samples = append(acc.samples, sv)
									}
								}
							}
						}
					}
				}
				return true, nil
			})
			if err != nil {
				return nil, fmt.Errorf("scan collection %q: %w", meta.Name, err)
			}
			if !more || len(lastID) == 0 {
				break
			}
			afterID = append(afterID[:0], lastID...)
		}

		for fname, acc := range fieldStats {
			bestType := "string"
			bestCount := -1
			for t, c := range acc.types {
				if c > bestCount {
					bestType = t
					bestCount = c
				}
			}
			sel := 0.0
			if acc.present > 0 {
				sel = float64(len(acc.distinct)) / float64(acc.present)
			}
			ci.ObservedFields = append(ci.ObservedFields, ObservedFieldStats{
				Name:           fname,
				InferredType:   bestType,
				PresentCount:   acc.present,
				DistinctValues: len(acc.distinct),
				Selectivity:    sel,
				SampleValues:   acc.samples,
			})
		}
		sort.Slice(ci.ObservedFields, func(i, j int) bool {
			return ci.ObservedFields[i].Name < ci.ObservedFields[j].Name
		})
		rep.Collections = append(rep.Collections, ci)
	}
	return rep, nil
}

// ToSchemaSpec converts an InspectReport into a starter SchemaSpec.
func (r *InspectReport) ToSchemaSpec(name string) SchemaSpec {
	spec := SchemaSpec{
		Version:     1,
		Name:        name,
		Collections: make([]CollectionSpec, 0, len(r.Collections)),
	}
	for _, ci := range r.Collections {
		cs := CollectionSpec{
			Name:           ci.Name,
			DocumentFormat: ci.DocumentFormat,
			Indexes:        append([]IndexSpec(nil), ci.Indexes...),
			TextIndexes:    append([]TextIndexSpec(nil), ci.TextIndexes...),
		}
		for _, f := range ci.ObservedFields {
			cs.Fields = append(cs.Fields, FieldSpec{
				Name:        f.Name,
				Type:        f.InferredType,
				Cardinality: f.DistinctValues,
				SampleVals:  append([]string(nil), f.SampleValues...),
			})
		}
		spec.Collections = append(spec.Collections, cs)
	}
	return spec
}

func classifyValue(v any) (string, string) {
	switch val := v.(type) {
	case bool:
		if val {
			return "bool", "true"
		}
		return "bool", "false"
	case float64:
		if float64(int64(val)) == val {
			return "int64", fmt.Sprintf("%d", int64(val))
		}
		return "double", fmt.Sprintf("%g", val)
	case int64:
		return "int64", fmt.Sprintf("%d", val)
	case int32:
		return "int64", fmt.Sprintf("%d", val)
	case int:
		return "int64", fmt.Sprintf("%d", val)
	case string:
		if len(val) > 120 {
			return "text", val[:120]
		}
		return "string", val
	case []any:
		if len(val) == 0 {
			return "array_string", "[]"
		}
		if s, ok := val[0].(string); ok {
			return "array_string", s
		}
		return "array_string", fmt.Sprintf("%v", val[0])
	case bson.A:
		if len(val) == 0 {
			return "array_string", "[]"
		}
		return "array_string", fmt.Sprintf("%v", val[0])
	default:
		s := fmt.Sprintf("%v", v)
		if len(s) > 120 {
			s = s[:120]
		}
		return "string", s
	}
}

// Diff compares the live collections in mgr against desired spec.
func Diff(mgr *collections.CollectionManager, spec SchemaSpec) (*DiffPlan, error) {
	if mgr == nil {
		return nil, errors.New("schemaadvisor: collection manager is nil")
	}
	existingMetas, err := mgr.ListCollections()
	if err != nil {
		return nil, err
	}
	byName := make(map[string]collections.CollectionMeta, len(existingMetas))
	for _, m := range existingMetas {
		byName[m.Name] = m
	}

	plan := &DiffPlan{InSync: true}
	for _, col := range spec.Collections {
		wantMeta, err := col.ToCollectionMeta()
		if err != nil {
			return nil, err
		}
		cur, exists := byName[wantMeta.Name]
		if !exists {
			plan.InSync = false
			plan.Actions = append(plan.Actions, DiffAction{
				Kind:       "create_collection",
				Collection: wantMeta.Name,
				Detail:     fmt.Sprintf("create collection (%s) with %d index(es) and %d text index(es)", wantMeta.Options.DocumentFormat, len(wantMeta.Indexes), len(wantMeta.TextIndexes)),
			})
			continue
		}
		curFmt := cur.Options.DocumentFormat
		if curFmt == "" {
			curFmt = collections.DocumentFormatJSON
		}
		if curFmt != wantMeta.Options.DocumentFormat {
			plan.InSync = false
			plan.Actions = append(plan.Actions, DiffAction{
				Kind:       "format_mismatch",
				Collection: wantMeta.Name,
				Detail:     fmt.Sprintf("live format is %q, schema wants %q (requires collection rebuild)", curFmt, wantMeta.Options.DocumentFormat),
			})
		}
		curIdx := make(map[string]collections.IndexDefinition, len(cur.Indexes))
		for _, idx := range cur.Indexes {
			curIdx[idx.Name] = idx
		}
		wantIdx := make(map[string]collections.IndexDefinition, len(wantMeta.Indexes))
		for _, idx := range wantMeta.Indexes {
			wantIdx[idx.Name] = idx
			existing, ok := curIdx[idx.Name]
			if !ok {
				plan.InSync = false
				plan.Actions = append(plan.Actions, DiffAction{
					Kind:       "create_index",
					Collection: wantMeta.Name,
					Index:      idx.Name,
					Detail:     fmt.Sprintf("online backfill index %q (%s)", idx.Name, indexKeySignature(idx)),
				})
			} else if indexKeySignature(existing) != indexKeySignature(idx) || existing.Unique != idx.Unique {
				plan.InSync = false
				plan.Actions = append(plan.Actions, DiffAction{
					Kind:       "index_mismatch",
					Collection: wantMeta.Name,
					Index:      idx.Name,
					Detail:     fmt.Sprintf("live index %q (%s, unique=%v) differs from schema (%s, unique=%v); drop and recreate required", idx.Name, indexKeySignature(existing), existing.Unique, indexKeySignature(idx), idx.Unique),
				})
			}
		}
		for _, idx := range cur.Indexes {
			if _, ok := wantIdx[idx.Name]; !ok {
				plan.InSync = false
				plan.Actions = append(plan.Actions, DiffAction{
					Kind:       "extra_index",
					Collection: wantMeta.Name,
					Index:      idx.Name,
					Detail:     fmt.Sprintf("live index %q (%s) is not declared in schema", idx.Name, indexKeySignature(idx)),
				})
			}
		}
		curText := make(map[string]collections.TextIndexDefinition, len(cur.TextIndexes))
		for _, ti := range cur.TextIndexes {
			curText[ti.Name] = ti
		}
		for _, ti := range wantMeta.TextIndexes {
			if _, ok := curText[ti.Name]; !ok {
				plan.InSync = false
				plan.Actions = append(plan.Actions, DiffAction{
					Kind:       "create_text_index",
					Collection: wantMeta.Name,
					Index:      ti.Name,
					Detail:     fmt.Sprintf("online backfill text-v2 index %q (%d field(s))", ti.Name, len(ti.Fields)),
				})
			}
		}
	}
	return plan, nil
}

// Apply idempotently reconciles mgr with spec: creates missing collections and
// live-backfills missing secondary indexes via CreateIndex. Existing extra
// indexes are only dropped when opts.DropExtraIndexes is true.
func Apply(mgr *collections.CollectionManager, spec SchemaSpec, opts ApplyOptions) (*ApplyResult, error) {
	if mgr == nil {
		return nil, errors.New("schemaadvisor: collection manager is nil")
	}
	if issues := ValidateSchema(spec); len(issues) > 0 {
		for _, iss := range issues {
			if iss.Severity == "error" {
				return nil, fmt.Errorf("invalid schema (%s/%s): %s", iss.Collection, iss.Index, iss.Message)
			}
		}
	}
	plan, err := Diff(mgr, spec)
	if err != nil {
		return nil, err
	}
	res := &ApplyResult{
		DryRun:  opts.DryRun,
		Actions: append([]DiffAction(nil), plan.Actions...),
	}
	if opts.DryRun {
		return res, nil
	}

	specByName := make(map[string]CollectionSpec, len(spec.Collections))
	for _, cs := range spec.Collections {
		specByName[strings.TrimSpace(cs.Name)] = cs
	}

	for _, act := range plan.Actions {
		switch act.Kind {
		case "create_collection":
			meta, err := specByName[act.Collection].ToCollectionMeta()
			if err != nil {
				return res, err
			}
			if _, err := mgr.CreateCollection(meta); err != nil {
				return res, fmt.Errorf("create collection %q: %w", act.Collection, err)
			}
			res.CollectionsCreated = append(res.CollectionsCreated, act.Collection)

		case "create_index":
			cs := specByName[act.Collection]
			docFmt := normalizeDocFormat(cs.DocumentFormat)
			var def collections.IndexDefinition
			found := false
			for _, idx := range cs.Indexes {
				if strings.TrimSpace(idx.Name) == act.Index {
					def, err = idx.ToIndexDefinition(docFmt)
					if err != nil {
						return res, err
					}
					found = true
					break
				}
			}
			if !found {
				continue
			}
			col, err := mgr.OpenCollection(act.Collection)
			if err != nil {
				return res, fmt.Errorf("open collection %q: %w", act.Collection, err)
			}
			if _, err := col.CreateIndex(def); err != nil {
				return res, fmt.Errorf("create index %s.%s: %w", act.Collection, act.Index, err)
			}
			res.IndexesCreated = append(res.IndexesCreated, act.Collection+"."+act.Index)

		case "create_text_index":
			meta, err := specByName[act.Collection].ToCollectionMeta()
			if err != nil {
				return res, err
			}
			var tiDef collections.TextIndexDefinition
			found := false
			for _, ti := range meta.TextIndexes {
				if ti.Name == act.Index {
					tiDef = ti
					found = true
					break
				}
			}
			if !found {
				continue
			}
			col, err := mgr.OpenCollection(act.Collection)
			if err != nil {
				return res, fmt.Errorf("open collection %q: %w", act.Collection, err)
			}
			if _, _, err := col.CreateTextIndex(tiDef); err != nil {
				return res, fmt.Errorf("create text index %s.%s: %w", act.Collection, act.Index, err)
			}
			res.IndexesCreated = append(res.IndexesCreated, act.Collection+"."+act.Index)

		case "index_mismatch":
			return res, fmt.Errorf("schema conflict on %s.%s: %s", act.Collection, act.Index, act.Detail)

		case "extra_index":
			if !opts.DropExtraIndexes {
				continue
			}
			col, err := mgr.OpenCollection(act.Collection)
			if err != nil {
				return res, fmt.Errorf("open collection %q: %w", act.Collection, err)
			}
			if _, err := col.DropIndex(act.Index); err != nil {
				return res, fmt.Errorf("drop index %s.%s: %w", act.Collection, act.Index, err)
			}
			res.IndexesDropped = append(res.IndexesDropped, act.Collection+"."+act.Index)
		}
	}
	if len(res.CollectionsCreated) > 0 || len(res.IndexesCreated) > 0 || len(res.IndexesDropped) > 0 {
		if err := mgr.FlushAll(); err != nil {
			return res, fmt.Errorf("flush reconciled schema: %w", err)
		}
	}
	return res, nil
}
