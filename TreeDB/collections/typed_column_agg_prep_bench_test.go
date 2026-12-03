package collections

import (
	"fmt"
	"math"
	"reflect"
	"testing"

	"github.com/buger/jsonparser"
)

func blueskyBenchColumnStoreConfig() ColumnStoreConfig {
	return ColumnStoreConfig{
		Columns: []ColumnStoreColumn{
			{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Nullable: false},
			{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: false},
			{Name: "did", Path: "did", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: false},
			{Name: "commit.operation", Path: "commit.operation", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true},
			{Name: "commit.collection", Path: "commit.collection", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true},
		},
	}
}

func blueskyBenchDeclaredRows(rowCount int) (ColumnStoreConfig, []columnDeclaredRow) {
	cfg := blueskyBenchColumnStoreConfig()
	kinds := []string{"commit", "commit", "commit", "commit", "identity", "account"}
	ops := []string{"create", "create", "create", "delete", "update"}
	cols := []string{
		"app.bsky.feed.like",
		"app.bsky.feed.post",
		"app.bsky.feed.repost",
		"app.bsky.graph.follow",
		"app.bsky.graph.block",
		"app.bsky.actor.profile",
	}
	dids := make([]string, 512)
	for i := range dids {
		dids[i] = fmt.Sprintf("did:plc:benchuser%06dabcdef", i)
	}
	rows := make([]columnDeclaredRow, rowCount)
	baseTime := int64(1730000000000000)
	for i := 0; i < rowCount; i++ {
		kind := kinds[i%len(kinds)]
		did := dids[(i*13+i/7)%len(dids)]
		timeUS := baseTime + int64(i)*100000
		var opVal, colVal columnDeclaredValue
		if kind == "commit" {
			opVal = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: ops[i%len(ops)]}
			colVal = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: cols[i%len(cols)]}
		} else {
			opVal = columnDeclaredValue{Type: ColumnStoreValueString, Present: false, Null: true}
			colVal = columnDeclaredValue{Type: ColumnStoreValueString, Present: false, Null: true}
		}
		rows[i] = columnDeclaredRow{
			ID: []byte(fmt.Sprintf("row-%08d", i)),
			Values: []columnDeclaredValue{
				{Type: ColumnStoreValueInt64, Present: true, Int64: timeUS},
				{Type: ColumnStoreValueString, Present: true, String: kind},
				{Type: ColumnStoreValueString, Present: true, String: did},
				opVal,
				colVal,
			},
		}
	}
	return cfg, rows
}

func BenchmarkPrepareTypedColumnAdapterBatchFromSource6128(b *testing.B) {
	cfg, rows := blueskyBenchDeclaredRows(8192)
	fields := make([]TypedStorageField, len(cfg.Columns))
	for i, col := range cfg.Columns {
		fields[i] = TypedStorageField{
			Name:      col.Name,
			Path:      col.Path,
			ValueType: col.ValueType,
			Nullable:  col.Nullable,
			Owner:     TypedStorageOwnerColumnPart,
		}
	}
	opts := typedColumnAdapterOptions{
		Collection:    "bluesky",
		Namespace:     "default",
		SchemaVersion: 1,
		Fields:        fields,
	}
	rowSource := newTypedColumnDeclaredRowSource(cfg.Columns, rows)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		prepared, err := prepareTypedColumnAdapterBatchFromSource(opts, rowSource)
		if err != nil {
			b.Fatalf("prepareTypedColumnAdapterBatchFromSource: %v", err)
		}
		if prepared.Batch.Rows != len(rows) {
			b.Fatalf("rows=%d want %d", prepared.Batch.Rows, len(rows))
		}
	}
}

func BenchmarkConvertColumnDeclaredJSONParserValue6128(b *testing.B) {
	cfg, rows := blueskyBenchDeclaredRows(8192)
	rawRows := make([][]jsonParserIndexValue, len(rows))
	for i, row := range rows {
		rawVals := make([]jsonParserIndexValue, len(cfg.Columns))
		rawVals[0] = jsonParserIndexValue{raw: []byte(fmt.Sprintf("%d", row.Values[0].Int64)), valueType: jsonparser.Number}
		rawVals[1] = jsonParserIndexValue{raw: []byte(row.Values[1].String), valueType: jsonparser.String}
		rawVals[2] = jsonParserIndexValue{raw: []byte(row.Values[2].String), valueType: jsonparser.String}
		if row.Values[3].Present {
			rawVals[3] = jsonParserIndexValue{raw: []byte(row.Values[3].String), valueType: jsonparser.String}
			rawVals[4] = jsonParserIndexValue{raw: []byte(row.Values[4].String), valueType: jsonparser.String}
		} else {
			rawVals[3] = jsonParserIndexValue{valueType: jsonparser.NotExist}
			rawVals[4] = jsonParserIndexValue{valueType: jsonparser.NotExist}
		}
		rawRows[i] = rawVals
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		interners := make([]columnDeclaredStringInterner, len(cfg.Columns))
		var scratch []byte
		var sum int64
		for r := range rawRows {
			vals := rawRows[r]
			for c, col := range cfg.Columns {
				var interner *columnDeclaredStringInterner
				if col.ValueType == ColumnStoreValueString {
					interner = &interners[c]
				}
				v, err := convertColumnDeclaredJSONParserValueWithStringInterner(col, vals[c], &scratch, interner)
				if err != nil {
					b.Fatalf("convert: %v", err)
				}
				sum += v.Int64 + int64(len(v.String))
			}
		}
		if sum == 0 {
			b.Fatal("unexpected zero sum")
		}
	}
}

func BenchmarkColumnAggregateMetadataBuildEntries6128(b *testing.B) {
	cfg, rows := blueskyBenchDeclaredRows(8192)
	aggregates := []ColumnAggregateMetadata{
		{
			Name:        "count_by_kind",
			GroupColumn: "kind",
			Kind:        ColumnAggregateCount,
		},
		{
			Name:        "commit_collection_hour",
			GroupColumn: "commit.collection",
			Column:      "time_us",
			Kind:        ColumnAggregateGroupHourCount,
			Predicates: []ColumnPhysicalQueryPredicate{
				{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
			},
		},
		{
			Name:        "commit_op_count",
			GroupColumn: "commit.operation",
			Kind:        ColumnAggregateCount,
			Predicates: []ColumnPhysicalQueryPredicate{
				{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
			},
		},
		{
			Name:        "feed_did_min_time",
			GroupColumn: "did",
			Column:      "time_us",
			Kind:        ColumnAggregateMin,
			Predicates: []ColumnPhysicalQueryPredicate{
				{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
				{Column: "commit.collection", Kind: ColumnPhysicalQueryPredicateInList, Values: []string{"app.bsky.feed.like", "app.bsky.feed.post", "app.bsky.feed.repost"}},
			},
		},
		{
			Name:        "feed_did_max_time",
			GroupColumn: "did",
			Column:      "time_us",
			Kind:        ColumnAggregateMax,
			Predicates: []ColumnPhysicalQueryPredicate{
				{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"},
				{Column: "commit.collection", Kind: ColumnPhysicalQueryPredicateInList, Values: []string{"app.bsky.feed.like", "app.bsky.feed.post", "app.bsky.feed.repost"}},
			},
		},
	}
	specs := make([]columnAggregateMetadataBuildSpec, 0, len(aggregates))
	for _, agg := range aggregates {
		spec, ok, err := newColumnAggregateMetadataBuildSpec(cfg, agg)
		if err != nil || !ok {
			b.Fatalf("newColumnAggregateMetadataBuildSpec(%s): ok=%t err=%v", agg.Name, ok, err)
		}
		specs = append(specs, spec)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		entries, err := buildColumnAggregateMetadataEntrySetForSpecs(specs, rows)
		if err != nil {
			b.Fatalf("buildColumnAggregateMetadataEntrySetForSpecs: %v", err)
		}
		if len(entries) != len(specs) {
			b.Fatalf("entries=%d want %d", len(entries), len(specs))
		}
	}
}

func TestParseColumnJSONParserInt64EdgeCases6128(t *testing.T) {
	valid := []struct {
		raw  string
		want int64
	}{
		{"0", 0},
		{"-0", 0},
		{"42", 42},
		{"-42", -42},
		{"1730000000000000", 1730000000000000},
		{"999999999999999999", 999999999999999999},
		{"-999999999999999999", -999999999999999999},
		{fmt.Sprintf("%d", math.MaxInt64), math.MaxInt64},
		{fmt.Sprintf("%d", math.MinInt64), math.MinInt64},
	}
	for _, tc := range valid {
		got, err := parseColumnJSONParserInt64(jsonParserIndexValue{raw: []byte(tc.raw), valueType: jsonparser.Number})
		if err != nil {
			t.Fatalf("parseColumnJSONParserInt64(%q): unexpected error: %v", tc.raw, err)
		}
		if got != tc.want {
			t.Fatalf("parseColumnJSONParserInt64(%q) = %d, want %d", tc.raw, got, tc.want)
		}
	}
	invalid := []string{"", "-", "12.34", "1e5", "9223372036854775808", "-9223372036854775809", "abc"}
	for _, raw := range invalid {
		if _, err := parseColumnJSONParserInt64(jsonParserIndexValue{raw: []byte(raw), valueType: jsonparser.Number}); err == nil {
			t.Fatalf("parseColumnJSONParserInt64(%q): expected error, got nil", raw)
		}
	}
}

func TestPrepareTypedColumnAdapterBatchParity6128(t *testing.T) {
	cfg, rows := blueskyBenchDeclaredRows(128)
	fields := make([]TypedStorageField, len(cfg.Columns))
	for i, col := range cfg.Columns {
		fields[i] = TypedStorageField{
			Name:      col.Name,
			Path:      col.Path,
			ValueType: col.ValueType,
			Nullable:  col.Nullable,
			Owner:     TypedStorageOwnerColumnPart,
		}
	}
	opts := typedColumnAdapterOptions{
		Collection:    "bluesky",
		Namespace:     "default",
		SchemaVersion: 1,
		Fields:        fields,
	}
	declaredPrepared, err := prepareTypedColumnAdapterBatchFromSource(opts, newTypedColumnDeclaredRowSource(cfg.Columns, rows))
	if err != nil {
		t.Fatalf("prepare declared: %v", err)
	}
	genericRows := make(typedColumnAdapterRowsSource, len(rows))
	for i, row := range rows {
		vals := make(map[string]columnDeclaredValue, len(cfg.Columns))
		for c, col := range cfg.Columns {
			vals[col.Path] = row.Values[c]
		}
		genericRows[i] = typedColumnAdapterRow{PrimaryID: int64(i), Values: vals}
	}
	genericPrepared, err := prepareTypedColumnAdapterBatchFromSource(opts, genericRows)
	if err != nil {
		t.Fatalf("prepare generic: %v", err)
	}
	if !reflect.DeepEqual(declaredPrepared.Batch, genericPrepared.Batch) {
		t.Fatalf("prepared batch mismatch between declared and generic sources")
	}
	for i := range declaredPrepared.Columns {
		if !reflect.DeepEqual(declaredPrepared.Columns[i].Dictionary, genericPrepared.Columns[i].Dictionary) {
			t.Fatalf("column %q dictionary mismatch", declaredPrepared.Columns[i].Definition.Name)
		}
		if !reflect.DeepEqual(declaredPrepared.Columns[i].ReverseDictionary, genericPrepared.Columns[i].ReverseDictionary) {
			t.Fatalf("column %q reverse dictionary mismatch", declaredPrepared.Columns[i].Definition.Name)
		}
		if !reflect.DeepEqual(declaredPrepared.Columns[i].DictionaryValuesByCode, genericPrepared.Columns[i].DictionaryValuesByCode) {
			t.Fatalf("column %q values-by-code mismatch", declaredPrepared.Columns[i].Definition.Name)
		}
	}
}

func TestColumnAggregateMetadataAccumulatorParity6128(t *testing.T) {
	cfg, rows := blueskyBenchDeclaredRows(256)
	largeInList := make([]string, 12)
	for i := range largeInList {
		largeInList[i] = fmt.Sprintf("did:plc:benchuser%06dabcdef", i)
	}
	aggregates := []ColumnAggregateMetadata{
		{Name: "count_by_kind", GroupColumn: "kind", Kind: ColumnAggregateCount},
		{
			Name:        "commit_collection_hour",
			GroupColumn: "commit.collection",
			Column:      "time_us",
			Kind:        ColumnAggregateGroupHourCount,
			Predicates:  []ColumnPhysicalQueryPredicate{{Column: "kind", Kind: ColumnPhysicalQueryPredicateEqual, Value: "commit"}},
		},
		{
			Name:        "large_in_list_min",
			GroupColumn: "did",
			Column:      "time_us",
			Kind:        ColumnAggregateMin,
			Predicates:  []ColumnPhysicalQueryPredicate{{Column: "did", Kind: ColumnPhysicalQueryPredicateInList, Values: largeInList}},
		},
		{
			Name:        "large_in_list_max",
			GroupColumn: "did",
			Column:      "time_us",
			Kind:        ColumnAggregateMax,
			Predicates:  []ColumnPhysicalQueryPredicate{{Column: "did", Kind: ColumnPhysicalQueryPredicateInList, Values: largeInList}},
		},
	}
	specs := make([]columnAggregateMetadataBuildSpec, 0, len(aggregates))
	for _, agg := range aggregates {
		spec, ok, err := newColumnAggregateMetadataBuildSpec(cfg, agg)
		if err != nil || !ok {
			t.Fatalf("newColumnAggregateMetadataBuildSpec(%s): ok=%t err=%v", agg.Name, ok, err)
		}
		specs = append(specs, spec)
	}
	gotBySpec, err := buildColumnAggregateMetadataEntrySetForSpecs(specs, rows)
	if err != nil {
		t.Fatalf("buildColumnAggregateMetadataEntrySetForSpecs: %v", err)
	}
	for i, spec := range specs {
		refMap := make(map[columnAggregateMetadataEntryKey]columnAggregateMetadataEntry)
		for _, row := range rows {
			if err := spec.appendRow(refMap, row); err != nil {
				t.Fatalf("ref appendRow(%s): %v", spec.aggregate.Name, err)
			}
		}
		want := sortedColumnAggregateMetadataEntries(refMap)
		if !reflect.DeepEqual(gotBySpec[i], want) {
			t.Fatalf("spec %q entries mismatch:\ngot=%+v\nwant=%+v", spec.aggregate.Name, gotBySpec[i], want)
		}
	}
}
