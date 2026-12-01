package typedcolumn

import "testing"

func TestBuildColumnPartPruningSkipsHighCardinalityValueRowIndex(t *testing.T) {
	const rows = 512
	ids := make([]int64, rows)
	lowCard := make([]int64, rows)
	highCard := make([]int64, rows)
	for i := 0; i < rows; i++ {
		ids[i] = int64(i)
		lowCard[i] = int64(i % 16)
		highCard[i] = int64(1000000 + i) // 512 distinct values > default 256 cap
	}
	opts := Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone, CompressionSet: true},
			{Name: "kind", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint, Compression: CompressionLZ4, CompressionSet: true},
			{Name: "time_us", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint, Compression: CompressionLZ4, CompressionSet: true},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 128},
		Compression:       ColumnCompressionPolicy{Default: CompressionNone},
	}
	batch := Batch{
		Rows: rows,
		Columns: map[string][]int64{
			"id":      ids,
			"kind":    lowCard,
			"time_us": highCard,
		},
	}
	part, err := BuildColumnPart(1, opts, batch)
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	if _, ok := part.PruningMetadata.Int64Column("kind"); !ok {
		t.Fatalf("expected low-cardinality column kind (16 distinct) to retain Int64ValueRowIndex")
	}
	if _, ok := part.PruningMetadata.Int64Column("time_us"); ok {
		t.Fatalf("expected high-cardinality column time_us (512 distinct > 256 cap) to skip Int64ValueRowIndex")
	}
	if _, ok := part.PruningMetadata.Int64Column("id"); ok {
		t.Fatalf("expected high-cardinality column id (512 distinct > 256 cap) to skip Int64ValueRowIndex")
	}
	// Granule min/max stats must still be preserved for high-cardinality columns.
	if st, ok := part.ColumnStats.Int64["time_us"]; !ok || !st.HasMinMax || st.Min != 1000000 || st.Max != 1000511 {
		t.Fatalf("expected time_us granule/column min/max stats preserved, got %+v ok=%v", st, ok)
	}
}
