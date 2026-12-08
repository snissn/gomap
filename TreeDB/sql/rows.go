package sql

import (
	"database/sql/driver"
	"encoding/json"
	"io"
	"math"
	"strconv"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

type explainRows struct {
	plan query.ExplainPlan
	done bool
}

func newExplainRows(col *collections.Collection, plan query.ExplainPlan) *explainRows {
	if col != nil && len(plan.SelectedIndexes) > 0 {
		meta := col.Meta()
		if len(meta.VectorIndexes) > 0 {
			for _, selected := range plan.SelectedIndexes {
				for _, vi := range meta.VectorIndexes {
					if vi.Name != selected {
						continue
					}
					note := "vector_index=" + vi.Name + " metric=" + vi.Metric.String()
					if len(vi.QuantizedIndexes) > 0 {
						codecs := make([]string, 0, len(vi.QuantizedIndexes))
						for _, q := range vi.QuantizedIndexes {
							codec := q.Codec
							if codec == "" {
								codec = collections.QuantizedVectorCodecScalarU8
							}
							codecs = append(codecs, codec)
						}
						note += " quantized=" + strings.Join(codecs, ",")
					}
					plan.Notes = append(plan.Notes, note)
					break
				}
			}
		}
	}
	return &explainRows{plan: plan}
}

func (r *explainRows) Columns() []string {
	return []string{"engine", "route", "selected_indexes", "pushed_predicates", "notes"}
}

func (r *explainRows) Close() error {
	r.done = true
	return nil
}

func (r *explainRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = string(r.plan.Engine)
	dest[1] = string(r.plan.Route)
	dest[2] = strings.Join(r.plan.SelectedIndexes, ",")
	dest[3] = strings.Join(r.plan.PushedPredicates, ",")
	dest[4] = strings.Join(r.plan.Notes, "; ")
	return nil
}

type showTablesRows struct {
	tables []TableInfo
	pos    int
}

func (r *showTablesRows) Columns() []string {
	return []string{"name", "engine", "primary_layout", "document_format", "has_column_sidecars", "index_count"}
}

func (r *showTablesRows) Close() error {
	r.pos = len(r.tables)
	return nil
}

func (r *showTablesRows) Next(dest []driver.Value) error {
	if r.pos >= len(r.tables) {
		return io.EOF
	}
	t := r.tables[r.pos]
	r.pos++
	dest[0] = t.Name
	dest[1] = string(t.Engine)
	dest[2] = string(t.PrimaryLayout)
	dest[3] = string(t.DocumentFormat)
	dest[4] = t.HasColumnSidecars
	dest[5] = t.IndexCount
	return nil
}

type queryRows struct {
	cols          []string
	rows          []query.Row
	pos           int
	joinExtracts  []joinFieldExtract
	asTextCols    []bool
	asPGArrayCols []bool
	postDistinct  bool
	postLimit     int
	postOffset    int
	seenDistinct  map[string]struct{}
	postSkipped   int
	postEmitted   int
	docColIdx     int
	docFormat     collections.DocumentFormat
	col           *collections.Collection
	mat           *collections.StoredDocumentJSONMaterializer
	matBuf        []byte
}

func newQueryRows(cs *CompiledSelect, res *query.QueryResult) *queryRows {
	cols := cs.Columns
	if len(cols) == 0 && res != nil {
		cols = res.Columns
	}
	var rows []query.Row
	if res != nil {
		rows = res.Rows
	}
	var seen map[string]struct{}
	if cs.PostDistinct {
		seen = make(map[string]struct{}, len(rows))
	}
	return &queryRows{
		cols:          cols,
		rows:          rows,
		joinExtracts:  cs.JoinExtracts,
		asTextCols:    cs.AsTextCols,
		asPGArrayCols: cs.AsPGArrayCols,
		postDistinct:  cs.PostDistinct,
		postLimit:     cs.PostLimit,
		postOffset:    cs.PostOffset,
		seenDistinct:  seen,
		docColIdx:     cs.DocColIdx,
		docFormat:     cs.DocFormat,
		col:           cs.Collection,
	}
}

func (r *queryRows) Columns() []string {
	return r.cols
}

func (r *queryRows) Close() error {
	var err error
	if r.mat != nil {
		err = r.mat.Close()
		r.mat = nil
	}
	r.rows = nil
	r.matBuf = nil
	return err
}

func (r *queryRows) Next(dest []driver.Value) error {
	if r.postDistinct {
		for {
			if r.postLimit > 0 && r.postEmitted >= r.postLimit {
				return io.EOF
			}
			if err := r.populateNextRow(dest); err != nil {
				return err
			}
			key := formatDistinctRowKey(dest)
			if _, dup := r.seenDistinct[key]; dup {
				continue
			}
			r.seenDistinct[key] = struct{}{}
			if r.postSkipped < r.postOffset {
				r.postSkipped++
				continue
			}
			r.postEmitted++
			return nil
		}
	}
	return r.populateNextRow(dest)
}

func formatDistinctRowKey(dest []driver.Value) string {
	var b strings.Builder
	for i, v := range dest {
		if i > 0 {
			b.WriteByte(0)
		}
		switch x := v.(type) {
		case nil:
			b.WriteString("N:")
		case bool:
			if x {
				b.WriteString("B:1")
			} else {
				b.WriteString("B:0")
			}
		case int64:
			b.WriteString("I:")
			b.WriteString(strconv.FormatInt(x, 10))
		case float64:
			b.WriteString("F:")
			b.WriteString(strconv.FormatFloat(x, 'g', -1, 64))
		case string:
			b.WriteString("S:")
			b.WriteString(strconv.Itoa(len(x)))
			b.WriteByte(':')
			b.WriteString(x)
		case []byte:
			b.WriteString("Y:")
			b.WriteString(strconv.Itoa(len(x)))
			b.WriteByte(':')
			b.Write(x)
		}
	}
	return b.String()
}

func (r *queryRows) populateNextRow(dest []driver.Value) error {
	if r.pos >= len(r.rows) {
		return io.EOF
	}
	row := r.rows[r.pos]
	r.pos++

	if len(r.joinExtracts) > 0 {
		for _, je := range r.joinExtracts {
			if je.OutColIdx >= len(dest) {
				continue
			}
			var v query.Value
			if je.SourceColIdx >= 0 && je.SourceColIdx < len(row.Values) {
				v = row.Values[je.SourceColIdx]
			}
			if je.Field != "" {
				v = lookupObjectPath(v, je.Field)
			}
			if je.OutColIdx == r.docColIdx {
				dv, err := r.formatDocValue(v)
				if err != nil {
					return err
				}
				dest[je.OutColIdx] = dv
				continue
			}
			var dv driver.Value
			var err error
			if je.OutColIdx < len(r.asTextCols) && r.asTextCols[je.OutColIdx] {
				dv, err = queryValueToTextDriverValue(v)
			} else if je.OutColIdx < len(r.asPGArrayCols) && r.asPGArrayCols[je.OutColIdx] {
				dv, err = queryValueToPGArrayDriverValue(v)
			} else {
				dv, err = queryValueToDriverValue(v)
			}
			if err != nil {
				return err
			}
			dest[je.OutColIdx] = dv
		}
		return nil
	}

	for i := range dest {
		if i >= len(row.Values) {
			dest[i] = nil
			continue
		}
		if i == r.docColIdx {
			dv, err := r.formatDocValue(row.Values[i])
			if err != nil {
				return err
			}
			dest[i] = dv
			continue
		}
		var dv driver.Value
		var err error
		if i < len(r.asTextCols) && r.asTextCols[i] {
			dv, err = queryValueToTextDriverValue(row.Values[i])
		} else if i < len(r.asPGArrayCols) && r.asPGArrayCols[i] {
			dv, err = queryValueToPGArrayDriverValue(row.Values[i])
		} else {
			dv, err = queryValueToDriverValue(row.Values[i])
		}
		if err != nil {
			return err
		}
		dest[i] = dv
	}
	return nil
}

func (r *queryRows) formatDocValue(v query.Value) (driver.Value, error) {
	if v.IsNullOrMissing() {
		return nil, nil
	}
	if v.Kind == query.KindObject || v.Kind == query.KindArray {
		return queryValueToDriverValue(v)
	}
	raw := v.Bytes
	if len(raw) == 0 {
		return "", nil
	}
	if raw[0] == '{' || raw[0] == '[' {
		return string(raw), nil
	}
	switch r.docFormat {
	case collections.DocumentFormatTemplateV1:
		if r.mat == nil && r.col != nil {
			m, err := r.col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				return nil, err
			}
			r.mat = m
		}
		if r.mat != nil {
			var err error
			r.matBuf, err = r.mat.MaterializeJSONInto(r.matBuf[:0], raw)
			if err != nil {
				return nil, err
			}
			return string(r.matBuf), nil
		}
		return string(raw), nil

	case collections.DocumentFormatBSON:
		m, err := unmarshalBSONToMap(raw)
		if err != nil {
			return string(raw), nil
		}
		b, err := json.Marshal(m)
		if err != nil {
			return nil, err
		}
		return string(b), nil

	default:
		return string(raw), nil
	}
}

func lookupObjectPath(v query.Value, path string) query.Value {
	if v.Kind != query.KindObject {
		return query.NullValue()
	}
	if !strings.Contains(path, ".") {
		val, ok := v.LookupObjectField(path)
		if !ok {
			return query.NullValue()
		}
		return val
	}
	cur := v
	for _, seg := range strings.Split(path, ".") {
		if cur.Kind != query.KindObject {
			return query.NullValue()
		}
		next, ok := cur.LookupObjectField(seg)
		if !ok {
			return query.NullValue()
		}
		cur = next
	}
	return cur
}

func queryValueToDriverValue(v query.Value) (driver.Value, error) {
	switch v.Kind {
	case query.KindMissing, query.KindNull:
		return nil, nil
	case query.KindBool:
		return v.Bool, nil
	case query.KindInt64:
		return v.I64, nil
	case query.KindUint64:
		if v.U64 <= math.MaxInt64 {
			return int64(v.U64), nil
		}
		return strconv.FormatUint(v.U64, 10), nil
	case query.KindFloat64:
		return v.F64, nil
	case query.KindString:
		return v.AsString(), nil
	case query.KindBytes:
		return append([]byte(nil), v.Bytes...), nil
	case query.KindArray, query.KindObject:
		b, err := json.Marshal(queryValueToJSONAny(v))
		if err != nil {
			return nil, err
		}
		return string(b), nil
	default:
		return nil, nil
	}
}

func queryValueToJSONAny(v query.Value) any {
	switch v.Kind {
	case query.KindMissing, query.KindNull:
		return nil
	case query.KindBool:
		return v.Bool
	case query.KindInt64:
		return v.I64
	case query.KindUint64:
		return v.U64
	case query.KindFloat64:
		return v.F64
	case query.KindString:
		return v.AsString()
	case query.KindBytes:
		return v.Bytes
	case query.KindArray:
		out := make([]any, len(v.Elems))
		for i, e := range v.Elems {
			out[i] = queryValueToJSONAny(e)
		}
		return out
	case query.KindObject:
		out := make(map[string]any, len(v.Elems)/2)
		for i := 0; i+1 < len(v.Elems); i += 2 {
			out[v.Elems[i].AsString()] = queryValueToJSONAny(v.Elems[i+1])
		}
		return out
	default:
		return nil
	}
}

func queryValueToTextDriverValue(v query.Value) (driver.Value, error) {
	switch v.Kind {
	case query.KindMissing, query.KindNull:
		return nil, nil
	case query.KindBool:
		if v.Bool {
			return "true", nil
		}
		return "false", nil
	case query.KindInt64:
		return strconv.FormatInt(v.I64, 10), nil
	case query.KindUint64:
		return strconv.FormatUint(v.U64, 10), nil
	case query.KindFloat64:
		return strconv.FormatFloat(v.F64, 'g', -1, 64), nil
	case query.KindString:
		return v.AsString(), nil
	case query.KindBytes:
		return string(v.Bytes), nil
	case query.KindArray, query.KindObject:
		b, err := json.Marshal(queryValueToJSONAny(v))
		if err != nil {
			return nil, err
		}
		return string(b), nil
	default:
		return nil, nil
	}
}
