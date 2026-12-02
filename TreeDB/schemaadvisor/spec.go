package schemaadvisor

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
)

// SchemaSpec declaratively describes the collections, fields, secondary indexes,
// and text indexes of a TreeDB database so they can be validated, diffed,
// reconciled, load-tested, and analyzed for index recommendations.
type SchemaSpec struct {
	Version     int              `json:"version,omitempty"`
	Name        string           `json:"name,omitempty"`
	Description string           `json:"description,omitempty"`
	Collections []CollectionSpec `json:"collections"`
}

// CollectionSpec describes one TreeDB collection.
type CollectionSpec struct {
	Name           string          `json:"name"`
	DocumentFormat string          `json:"document_format,omitempty"` // "json" (default) or "bson"
	Description    string          `json:"description,omitempty"`
	Fields         []FieldSpec     `json:"fields,omitempty"`
	Indexes        []IndexSpec     `json:"indexes,omitempty"`
	TextIndexes    []TextIndexSpec `json:"text_indexes,omitempty"`
}

// FieldSpec describes a document field for validation, selectivity estimation,
// and synthetic load generation.
type FieldSpec struct {
	Name        string   `json:"name"`
	Type        string   `json:"type"` // string | int64 | double | bool | array_string | text
	Cardinality int      `json:"cardinality,omitempty"`
	Skewed      bool     `json:"skewed,omitempty"`
	Nullable    bool     `json:"nullable,omitempty"`
	SampleVals  []string `json:"sample_values,omitempty"`
	MinInt      int64    `json:"min_int,omitempty"`
	MaxInt      int64    `json:"max_int,omitempty"`
}

// IndexSpec declares a single-field or compound secondary index.
type IndexSpec struct {
	Name               string                          `json:"name"`
	Field              string                          `json:"field,omitempty"`
	ValueType          string                          `json:"value_type,omitempty"` // string | int64 | double | bool | bson-ordered-v2
	Unique             bool                            `json:"unique,omitempty"`
	MultiKey           bool                            `json:"multi_key,omitempty"`
	Components         []ComponentSpec                 `json:"components,omitempty"`
	Sparse             bool                            `json:"sparse,omitempty"`
	PartialFilter      *collections.IndexPartialFilter `json:"partial_filter,omitempty"`
	ExpireAfterSeconds *int64                          `json:"expire_after_seconds,omitempty"`
}

// ComponentSpec is one ordered field in a BSON v2 compound index.
type ComponentSpec struct {
	Field     string `json:"field"`
	Direction int    `json:"direction,omitempty"` // 1 (asc, default) or -1 (desc)
}

// TextIndexSpec declares a TreeDB text-v2 full-text index.
type TextIndexSpec struct {
	Name           string               `json:"name"`
	StorePositions bool                 `json:"store_positions,omitempty"`
	Fields         []TextIndexFieldSpec `json:"fields"`
}

// TextIndexFieldSpec declares one weighted field in a text index.
type TextIndexFieldSpec struct {
	Field  string  `json:"field"`
	Weight float64 `json:"weight,omitempty"`
}

// WorkloadSpec describes a realistic query & write workload for index analysis
// and TreeDB load testing.
type WorkloadSpec struct {
	Name        string         `json:"name,omitempty"`
	Description string         `json:"description,omitempty"`
	ScaleDocs   map[string]int `json:"scale_docs,omitempty"`
	WriteMixPct float64        `json:"write_mix_pct,omitempty"`
	Queries     []QuerySpec    `json:"queries"`
}

// QuerySpec describes one weighted query pattern against a collection.
type QuerySpec struct {
	Name        string       `json:"name"`
	Collection  string       `json:"collection"`
	Description string       `json:"description,omitempty"`
	Weight      int          `json:"weight,omitempty"` // default 1
	Filters     []FilterSpec `json:"filters,omitempty"`
	SortField   string       `json:"sort_field,omitempty"`
	SortDesc    bool         `json:"sort_desc,omitempty"`
	Limit       int          `json:"limit,omitempty"`
}

// FilterSpec describes one predicate in a QuerySpec.
type FilterSpec struct {
	Field           string  `json:"field"`
	Op              string  `json:"op"` // eq | range | gte | lte | gt | lt | contains | text
	Value           any     `json:"value,omitempty"`
	Min             any     `json:"min,omitempty"`
	Max             any     `json:"max,omitempty"`
	SelectivityHint float64 `json:"selectivity_hint,omitempty"` // optional fraction in (0, 1]
}

// ValidationIssue reports a schema definition issue or warning.
type ValidationIssue struct {
	Severity   string `json:"severity"` // error | warning
	Collection string `json:"collection,omitempty"`
	Index      string `json:"index,omitempty"`
	Message    string `json:"message"`
}

// LoadSchemaFile reads and parses a JSON SchemaSpec file.
func LoadSchemaFile(path string) (SchemaSpec, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return SchemaSpec{}, err
	}
	var spec SchemaSpec
	if err := json.Unmarshal(raw, &spec); err != nil {
		return SchemaSpec{}, fmt.Errorf("parse schema %q: %w", path, err)
	}
	return spec, nil
}

// LoadWorkloadFile reads and parses a JSON WorkloadSpec file.
func LoadWorkloadFile(path string) (WorkloadSpec, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return WorkloadSpec{}, err
	}
	var spec WorkloadSpec
	if err := json.Unmarshal(raw, &spec); err != nil {
		return WorkloadSpec{}, fmt.Errorf("parse workload %q: %w", path, err)
	}
	return spec, nil
}

// WriteJSONFile writes any report or spec as pretty-printed JSON.
func WriteJSONFile(path string, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	return os.WriteFile(path, raw, 0o644)
}

func normalizeDocFormat(raw string) collections.DocumentFormat {
	if strings.EqualFold(strings.TrimSpace(raw), "bson") {
		return collections.DocumentFormatBSON
	}
	return collections.DocumentFormatJSON
}

func parseValueType(raw string) (collections.IndexValueType, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "string":
		return collections.IndexValueString, nil
	case "int64", "int", "integer":
		return collections.IndexValueInt64, nil
	case "double", "float", "float64":
		return collections.IndexValueDouble, nil
	case "bool", "boolean":
		return collections.IndexValueBool, nil
	case "bson-ordered-v2", "bson":
		return collections.IndexValueBSONOrderedV2, nil
	default:
		return "", fmt.Errorf("unsupported index value_type %q", raw)
	}
}

// ToCollectionMeta converts a declarative CollectionSpec into a native TreeDB
// collections.CollectionMeta.
func (c CollectionSpec) ToCollectionMeta() (*collections.CollectionMeta, error) {
	name := strings.TrimSpace(c.Name)
	if name == "" {
		return nil, fmt.Errorf("collection name is required")
	}
	docFmt := normalizeDocFormat(c.DocumentFormat)
	meta := &collections.CollectionMeta{
		Name: name,
		Options: collections.CollectionOptions{
			DocumentFormat:          docFmt,
			DataRootStoragePolicy:   collections.RootStorageDefault,
			IndexStateStoragePolicy: collections.RootStorageDefault,
		},
	}
	for _, idx := range c.Indexes {
		def, err := idx.ToIndexDefinition(docFmt)
		if err != nil {
			return nil, fmt.Errorf("collection %q index %q: %w", name, idx.Name, err)
		}
		meta.Indexes = append(meta.Indexes, def)
	}
	for _, ti := range c.TextIndexes {
		if strings.TrimSpace(ti.Name) == "" {
			return nil, fmt.Errorf("collection %q text index name is required", name)
		}
		var fields []collections.TextIndexField
		for _, f := range ti.Fields {
			w := f.Weight
			if w <= 0 {
				w = 1.0
			}
			fields = append(fields, collections.TextIndexField{
				Field:  strings.TrimSpace(f.Field),
				Weight: w,
			})
		}
		meta.TextIndexes = append(meta.TextIndexes, collections.TextIndexDefinition{
			Name:           strings.TrimSpace(ti.Name),
			Version:        collections.TextIndexVersionV2,
			StorePositions: ti.StorePositions,
			Fields:         fields,
		})
	}
	return meta, nil
}

// ToIndexDefinition converts an IndexSpec into a TreeDB collections.IndexDefinition.
func (idx IndexSpec) ToIndexDefinition(docFmt collections.DocumentFormat) (collections.IndexDefinition, error) {
	name := strings.TrimSpace(idx.Name)
	if name == "" {
		return collections.IndexDefinition{}, fmt.Errorf("index name is required")
	}
	if idx.ExpireAfterSeconds != nil && *idx.ExpireAfterSeconds < 0 {
		return collections.IndexDefinition{}, fmt.Errorf("expire_after_seconds must be non-negative, got %d", *idx.ExpireAfterSeconds)
	}
	if len(idx.Components) > 0 {
		if len(idx.Components) > 4 {
			return collections.IndexDefinition{}, fmt.Errorf("compound index component count must be in [1,4], got %d", len(idx.Components))
		}
		comps := make([]collections.IndexComponent, 0, len(idx.Components))
		for _, comp := range idx.Components {
			f := strings.TrimSpace(comp.Field)
			if f == "" {
				return collections.IndexDefinition{}, fmt.Errorf("compound index component field is required")
			}
			dir := collections.IndexDirectionAscending
			if comp.Direction < 0 {
				dir = collections.IndexDirectionDescending
			}
			comps = append(comps, collections.IndexComponent{Field: f, Direction: dir})
		}
		return collections.IndexDefinition{
			Name:               name,
			Field:              comps[0].Field,
			ValueType:          collections.IndexValueBSONOrderedV2,
			Unique:             idx.Unique,
			MultiKey:           idx.MultiKey,
			Components:         comps,
			Sparse:             idx.Sparse,
			PartialFilter:      idx.PartialFilter,
			ExpireAfterSeconds: idx.ExpireAfterSeconds,
		}, nil
	}
	field := strings.TrimSpace(idx.Field)
	if field == "" {
		field = name
	}
	vt, err := parseValueType(idx.ValueType)
	if err != nil {
		return collections.IndexDefinition{}, err
	}
	return collections.IndexDefinition{
		Name:               name,
		Field:              field,
		ValueType:          vt,
		Unique:             idx.Unique,
		MultiKey:           idx.MultiKey,
		Sparse:             idx.Sparse,
		PartialFilter:      idx.PartialFilter,
		ExpireAfterSeconds: idx.ExpireAfterSeconds,
	}, nil
}

// ValidateSchema validates a SchemaSpec and returns errors and warnings.
func ValidateSchema(spec SchemaSpec) []ValidationIssue {
	var issues []ValidationIssue
	if len(spec.Collections) == 0 {
		issues = append(issues, ValidationIssue{
			Severity: "warning",
			Message:  "schema declares 0 collections",
		})
		return issues
	}
	seenCols := map[string]bool{}
	for _, col := range spec.Collections {
		cname := strings.TrimSpace(col.Name)
		if cname == "" {
			issues = append(issues, ValidationIssue{Severity: "error", Message: "collection name cannot be empty"})
			continue
		}
		if seenCols[cname] {
			issues = append(issues, ValidationIssue{Severity: "error", Collection: cname, Message: "duplicate collection name"})
			continue
		}
		seenCols[cname] = true
		docFmt := normalizeDocFormat(col.DocumentFormat)
		fieldTypes := map[string]string{}
		for _, f := range col.Fields {
			fieldTypes[f.Name] = strings.ToLower(strings.TrimSpace(f.Type))
		}
		seenIdx := map[string]bool{}
		seenKeySig := map[string]string{}
		for _, idx := range col.Indexes {
			iname := strings.TrimSpace(idx.Name)
			if iname == "" {
				issues = append(issues, ValidationIssue{Severity: "error", Collection: cname, Message: "index name cannot be empty"})
				continue
			}
			if seenIdx[iname] {
				issues = append(issues, ValidationIssue{Severity: "error", Collection: cname, Index: iname, Message: "duplicate index name"})
				continue
			}
			seenIdx[iname] = true
			def, err := idx.ToIndexDefinition(docFmt)
			if err != nil {
				issues = append(issues, ValidationIssue{Severity: "error", Collection: cname, Index: iname, Message: err.Error()})
				continue
			}
			sig := indexKeySignature(def)
			if prev, dup := seenKeySig[sig]; dup {
				issues = append(issues, ValidationIssue{
					Severity:   "warning",
					Collection: cname,
					Index:      iname,
					Message:    fmt.Sprintf("duplicate index key definition matching %q (%s)", prev, sig),
				})
			} else {
				seenKeySig[sig] = iname
			}
			if len(def.Components) == 0 {
				if ft, ok := fieldTypes[def.Field]; ok && ft == "array_string" && !def.MultiKey {
					issues = append(issues, ValidationIssue{
						Severity:   "warning",
						Collection: cname,
						Index:      iname,
						Message:    fmt.Sprintf("field %q is array_string but index does not set multi_key=true", def.Field),
					})
				}
			}
		}
		seenText := map[string]bool{}
		for _, ti := range col.TextIndexes {
			tname := strings.TrimSpace(ti.Name)
			if tname == "" {
				issues = append(issues, ValidationIssue{Severity: "error", Collection: cname, Message: "text index name cannot be empty"})
				continue
			}
			if seenText[tname] {
				issues = append(issues, ValidationIssue{Severity: "error", Collection: cname, Index: tname, Message: "duplicate text index name"})
				continue
			}
			seenText[tname] = true
			if len(ti.Fields) == 0 {
				issues = append(issues, ValidationIssue{Severity: "error", Collection: cname, Index: tname, Message: "text index must declare at least one field"})
			}
		}
	}
	sort.SliceStable(issues, func(i, j int) bool {
		if issues[i].Severity != issues[j].Severity {
			return issues[i].Severity == "error"
		}
		if issues[i].Collection != issues[j].Collection {
			return issues[i].Collection < issues[j].Collection
		}
		return issues[i].Index < issues[j].Index
	})
	return issues
}

func indexKeySignature(def collections.IndexDefinition) string {
	var base string
	if len(def.Components) > 0 {
		parts := make([]string, len(def.Components))
		for i, c := range def.Components {
			dir := "asc"
			if c.Direction < 0 {
				dir = "desc"
			}
			parts[i] = fmt.Sprintf("%s:%s", c.Field, dir)
		}
		mk := ""
		if def.MultiKey {
			mk = ",multikey"
		}
		base = "compound(" + strings.Join(parts, ",") + mk + ")"
	} else {
		mk := ""
		if def.MultiKey {
			mk = ",multikey"
		}
		base = fmt.Sprintf("single(%s:%s%s)", def.Field, def.ValueType, mk)
	}
	if def.Sparse {
		base += ",sparse"
	}
	if def.ExpireAfterSeconds != nil {
		base += fmt.Sprintf(",ttl=%d", *def.ExpireAfterSeconds)
	}
	if def.PartialFilter != nil {
		rawPF, _ := json.Marshal(def.PartialFilter)
		base += ",partial=" + string(rawPF)
	}
	return base
}

// CloneSchema returns a deep copy of spec.
func CloneSchema(spec SchemaSpec) SchemaSpec {
	raw, _ := json.Marshal(spec)
	var out SchemaSpec
	_ = json.Unmarshal(raw, &out)
	return out
}
