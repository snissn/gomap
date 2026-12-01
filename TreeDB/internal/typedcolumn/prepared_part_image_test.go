package typedcolumn

import (
	"bytes"
	"testing"
)

func TestPreparedColumnPartImageMatchesDirectBuildByteForByte(t *testing.T) {
	opts := Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone, CompressionSet: true},
			{Name: "kind", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint, Compression: CompressionZSTD, CompressionSet: true},
			{Name: "ts", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint, Compression: CompressionZSTD, CompressionSet: true},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 4},
		Compression:       ColumnCompressionPolicy{Default: CompressionNone},
	}
	batch := Batch{
		Rows: 8,
		Columns: map[string][]int64{
			"id":   {100, 101, 102, 103, 104, 105, 106, 107},
			"kind": {1, 2, 1, 3, 1, 1, 2, 1},
			"ts":   {10, 20, 30, 40, 50, 60, 70, 80},
		},
	}
	imgOpts := ColumnPartImageOptions{
		Dictionaries: map[string]map[string]int64{
			"kind": {"commit": 1, "identity": 2, "account": 3},
		},
		LayoutLogicalTypes: map[string]string{"id": "int64", "kind": "string", "ts": "int64"},
	}
	const finalPartID uint64 = 42
	directPart, err := BuildColumnPart(finalPartID, opts, batch)
	if err != nil {
		t.Fatal(err)
	}
	directImg, err := BuildColumnPartImage(directPart, imgOpts)
	if err != nil {
		t.Fatal(err)
	}
	zeroPart, err := BuildColumnPart(0, opts, batch)
	if err != nil {
		t.Fatal(err)
	}
	preparedImg, err := PrepareColumnPartImage(zeroPart, imgOpts)
	if err != nil {
		t.Fatal(err)
	}
	if preparedImg.EstimatedBytes() <= 0 {
		t.Fatalf("expected positive EstimatedBytes, got %d", preparedImg.EstimatedBytes())
	}
	finalImg, err := preparedImg.Finalize(finalPartID)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(directImg.Bytes, finalImg.Bytes) {
		for i := range directImg.Sections {
			a, b := directImg.Sections[i], finalImg.Sections[i]
			if !bytes.Equal(directImg.Bytes[a.Offset:a.Offset+a.Length], finalImg.Bytes[b.Offset:b.Offset+b.Length]) {
				t.Errorf("section %d (%s) differs: direct=%x final=%x", i, a.Kind, directImg.Bytes[a.Offset:a.Offset+a.Length], finalImg.Bytes[b.Offset:b.Offset+b.Length])
			}
		}
		if !bytes.Equal(directImg.Bytes[:directImg.ManifestBytes], finalImg.Bytes[:finalImg.ManifestBytes]) {
			t.Errorf("manifest differs")
		}
		t.Fatalf("prepared image bytes (len=%d) differ from direct build (len=%d)", len(finalImg.Bytes), len(directImg.Bytes))
	}
}
