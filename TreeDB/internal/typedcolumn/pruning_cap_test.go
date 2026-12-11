package typedcolumn

import (
	"fmt"
	"testing"
)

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

func TestEncodedInt64ValueRowIndexSectionBytesExactMatch(t *testing.T) {
	const rows = 256
	ids := make([]int64, rows)
	a := make([]int64, rows)
	b := make([]int64, rows)
	for i := 0; i < rows; i++ {
		ids[i] = int64(i)
		a[i] = int64(i % 4)
		b[i] = int64(i % 7)
	}
	part, err := BuildColumnPart(11, Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, StatsDisabled: true},
			{Name: "col_alpha", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{Name: "col_beta_longer_name", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 64},
	}, Batch{
		Rows: rows,
		Columns: map[string][]int64{
			"id":                   ids,
			"col_alpha":            a,
			"col_beta_longer_name": b,
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	raw, err := encodeColumnPartPruningSection(part.PruningMetadata)
	if err != nil {
		t.Fatalf("encodeColumnPartPruningSection: %v", err)
	}
	want := columnPartPruningSectionHeaderBytes
	for _, name := range []string{"col_alpha", "col_beta_longer_name"} {
		colBytes, ok := encodedInt64ValueRowIndexSectionBytes(name, len(part.Columns[name].Blocks), rows)
		if !ok {
			t.Fatalf("encodedInt64ValueRowIndexSectionBytes(%s) overflow", name)
		}
		want += colBytes
	}
	if len(raw) != want {
		t.Fatalf("encoded pruning section bytes=%d want exact estimate=%d", len(raw), want)
	}
}

func TestBuildColumnPartPruningCapsWideLargePartBloat(t *testing.T) {
	const (
		rows       = 131072
		numLowCard = 50
	)
	defs := make([]ColumnDefinition, 0, numLowCard+1)
	cols := make(map[string][]int64, numLowCard+1)
	layoutTypes := make(map[string]string, numLowCard+1)

	ids := make([]int64, rows)
	for i := 0; i < rows; i++ {
		ids[i] = int64(i)
	}
	defs = append(defs, ColumnDefinition{
		Name:           "id",
		Type:           ColumnTypeInt64,
		Encoding:       EncodingDeltaVarint,
		Compression:    CompressionZSTD,
		CompressionSet: true,
		StatsDisabled:  true,
	})
	cols["id"] = ids
	layoutTypes["id"] = "int64"

	for c := 0; c < numLowCard; c++ {
		name := fmt.Sprintf("flag_%02d", c)
		vals := make([]int64, rows)
		card := int64(2 + (c % 16))
		for i := 0; i < rows; i++ {
			vals[i] = int64(i) % card
		}
		defs = append(defs, ColumnDefinition{
			Name:           name,
			Type:           ColumnTypeInt64,
			Encoding:       EncodingDeltaVarint,
			Compression:    CompressionZSTD,
			CompressionSet: true,
		})
		cols[name] = vals
		layoutTypes[name] = "int64"
	}

	part, err := BuildColumnPart(7211, Options{
		SchemaVersion:     1,
		SchemaMode:        ColumnSchemaFixed,
		Columns:           defs,
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 8192, OmitContiguousLocatorMap: true},
		Compression:       ColumnCompressionPolicy{Default: CompressionZSTD},
	}, Batch{Rows: rows, Columns: cols})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	if !part.PruningMetadata.Empty() {
		t.Fatalf("expected 131072-row wide part to skip O(N) Int64ValueRowIndex under default %d-byte budget, got %d columns", DefaultMaxPruningMetadataRawBytes, len(part.PruningMetadata.Int64))
	}

	image, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		LayoutLogicalTypes: layoutTypes,
		SectionCompression: CompressionZSTD,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	if sec, ok, err := image.PruningMetadataSection(); err != nil {
		t.Fatalf("PruningMetadataSection: %v", err)
	} else if ok {
		t.Fatalf("expected pruning_metadata section omitted on 131072-row wide part, got %+v", sec)
	}
	if got := image.CategoryBytes(ColumnPartImageCategoryPruningMetadata); got != 0 {
		t.Fatalf("pruning_metadata category bytes=%d want 0", got)
	}
	// Verify full granule min/max zone maps in column_stats remain intact for all 50 columns.
	statsSec, ok, err := image.ColumnStatsSection()
	if err != nil || !ok {
		t.Fatalf("ColumnStatsSection ok=%v err=%v", ok, err)
	}
	if statsSec.Length == 0 {
		t.Fatalf("expected non-empty column_stats section")
	}
	parsed, err := ParseColumnPartImage(image.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}
	reopened, err := ColumnPartFromImage(parsed)
	if err != nil {
		t.Fatalf("ColumnPartFromImage: %v", err)
	}
	for c := 0; c < numLowCard; c++ {
		name := fmt.Sprintf("flag_%02d", c)
		st, ok := reopened.ColumnStats.Int64Column(name)
		wantMax := int64(1 + (c % 16))
		if !ok || !st.HasMinMax || st.Min != 0 || st.Max != wantMax || len(st.Blocks) != rows/8192 {
			t.Fatalf("column_stats[%s]=%+v ok=%v want min=0 max=%d blocks=%d", name, st, ok, wantMax, rows/8192)
		}
	}
}

func TestBuildColumnPartPruningCapsWideMediumPartWithinBudgetAndCompresses(t *testing.T) {
	const (
		rows       = 8192
		numLowCard = 50
	)
	defs := make([]ColumnDefinition, 0, numLowCard+1)
	cols := make(map[string][]int64, numLowCard+1)
	layoutTypes := make(map[string]string, numLowCard+1)

	ids := make([]int64, rows)
	for i := 0; i < rows; i++ {
		ids[i] = int64(i)
	}
	defs = append(defs, ColumnDefinition{
		Name:           "id",
		Type:           ColumnTypeInt64,
		Encoding:       EncodingDeltaVarint,
		Compression:    CompressionZSTD,
		CompressionSet: true,
		StatsDisabled:  true,
	})
	cols["id"] = ids
	layoutTypes["id"] = "int64"

	for c := 0; c < numLowCard; c++ {
		name := fmt.Sprintf("dim_%02d", c)
		vals := make([]int64, rows)
		for i := 0; i < rows; i++ {
			vals[i] = int64((i*31 + c*7) % 16)
		}
		defs = append(defs, ColumnDefinition{
			Name:           name,
			Type:           ColumnTypeInt64,
			Encoding:       EncodingDeltaVarint,
			Compression:    CompressionZSTD,
			CompressionSet: true,
		})
		cols[name] = vals
		layoutTypes[name] = "int64"
	}

	part, err := BuildColumnPart(7212, Options{
		SchemaVersion:     1,
		SchemaMode:        ColumnSchemaFixed,
		Columns:           defs,
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 4096, OmitContiguousLocatorMap: true},
		Compression:       ColumnCompressionPolicy{Default: CompressionZSTD},
	}, Batch{Rows: rows, Columns: cols})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	if got := len(part.PruningMetadata.Int64); got == 0 || got >= numLowCard {
		t.Fatalf("expected budgeted subset of pruning columns (0 < n < %d), got %d", numLowCard, got)
	}
	image, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		LayoutLogicalTypes: layoutTypes,
		SectionCompression: CompressionZSTD,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	sec, ok, err := image.PruningMetadataSection()
	if err != nil || !ok {
		t.Fatalf("PruningMetadataSection ok=%v err=%v", ok, err)
	}
	if sec.RawBytes > DefaultMaxPruningMetadataRawBytes {
		t.Fatalf("pruning_metadata raw bytes=%d exceeds default cap=%d", sec.RawBytes, DefaultMaxPruningMetadataRawBytes)
	}
	if sec.Compression != CompressionZSTD || sec.Length >= sec.RawBytes {
		t.Fatalf("pruning_metadata section=%+v want kept ZSTD compression without comp=none fallback", sec)
	}
}

func TestBuildColumnPartPruningCustomRawByteBudgetAndHighCardAccounting(t *testing.T) {
	const rows = 512
	ids := make([]int64, rows)
	highCard := make([]int64, rows)
	lowCardA := make([]int64, rows)
	lowCardB := make([]int64, rows)
	for i := 0; i < rows; i++ {
		ids[i] = int64(i)
		highCard[i] = int64(10000 + i) // > 256 distinct, must not consume pruning byte budget
		lowCardA[i] = int64(i % 8)
		lowCardB[i] = int64(i % 4)
	}
	oneColBytes, ok := encodedInt64ValueRowIndexSectionBytes("low_a", 4, rows)
	if !ok {
		t.Fatalf("encodedInt64ValueRowIndexSectionBytes overflow")
	}
	// Budget fits exactly one column (plus section header), not two.
	budget := columnPartPruningSectionHeaderBytes + oneColBytes
	part, err := BuildColumnPart(7213, Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, StatsDisabled: true},
			{Name: "high", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{Name: "low_a", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{Name: "low_b", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy: ColumnPartPolicy{
			RowsPerGranule:             128,
			MaxPruningMetadataRawBytes: budget,
		},
	}, Batch{
		Rows: rows,
		Columns: map[string][]int64{
			"id":    ids,
			"high":  highCard,
			"low_a": lowCardA,
			"low_b": lowCardB,
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	if _, ok := part.PruningMetadata.Int64Column("high"); ok {
		t.Fatalf("expected high-cardinality column skipped")
	}
	if _, ok := part.PruningMetadata.Int64Column("low_a"); !ok {
		t.Fatalf("expected low_a retained (high-cardinality column must not steal budget)")
	}
	if _, ok := part.PruningMetadata.Int64Column("low_b"); ok {
		t.Fatalf("expected low_b skipped once %d-byte budget exhausted", budget)
	}
	raw, err := encodeColumnPartPruningSection(part.PruningMetadata)
	if err != nil {
		t.Fatalf("encodeColumnPartPruningSection: %v", err)
	}
	if len(raw) != budget {
		t.Fatalf("encoded pruning bytes=%d want exact budget=%d", len(raw), budget)
	}

	// Verify effectiveMaxPruningMetadataRawBytes clamps to maxCompressedPruningMetadataSectionRawBytes.
	if got := effectiveMaxPruningMetadataRawBytes(ColumnPartPolicy{MaxPruningMetadataRawBytes: -1}); got != maxCompressedPruningMetadataSectionRawBytes {
		t.Fatalf("negative budget=%d want %d", got, maxCompressedPruningMetadataSectionRawBytes)
	}
	if got := effectiveMaxPruningMetadataRawBytes(ColumnPartPolicy{MaxPruningMetadataRawBytes: maxCompressedPruningMetadataSectionRawBytes + 1}); got != maxCompressedPruningMetadataSectionRawBytes {
		t.Fatalf("oversized budget=%d want %d", got, maxCompressedPruningMetadataSectionRawBytes)
	}
}
