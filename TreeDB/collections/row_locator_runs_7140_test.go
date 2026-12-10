package collections

import (
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

func TestTypedColumnAdapterRowLocatorRunsAndCompact7140(t *testing.T) {
	fields := []TypedStorageField{
		{Name: "ts", Path: "ts", ValueType: "int64", Owner: TypedStorageOwnerColumnPart},
		{Name: "val", Path: "val", ValueType: "int64", Owner: TypedStorageOwnerColumnPart},
	}

	t.Run("sortkey_piecewise_runs_uses_row_locator_runs", func(t *testing.T) {
		// Simulate merging 10 parallel-ingest parts whose timestamps are sorted
		// within each part, placed in non-monotonic part order. Sorting by ts
		// reorders the 10 parts into 10 contiguous primary-ID runs.
		const numParts = 10
		const rowsPerPart = 256
		const totalRows = numParts * rowsPerPart
		partOrder := []int{5, 1, 9, 2, 7, 0, 4, 8, 3, 6}
		rows := make([]typedColumnAdapterRow, 0, totalRows)
		for _, p := range partOrder {
			for j := 0; j < rowsPerPart; j++ {
				ts := int64(p*10_000 + j)
				rows = append(rows, typedColumnAdapterRow{
					PrimaryID: int64(len(rows)),
					Values: map[string]columnDeclaredValue{
						"ts":  {Type: "int64", Present: true, Int64: ts},
						"val": {Type: "int64", Present: true, Int64: ts * 2},
					},
				})
			}
		}

		part, err := buildTypedColumnAdapterPart(typedColumnAdapterOptions{
			PartID:                42,
			RowsPerGranule:        256,
			Fields:                fields,
			SortKey:               []ColumnSortKey{{Column: "ts"}},
			SectionCompression:    typedcolumn.CompressionZSTD,
			SectionCompressionSet: true,
		}, rows)
		if err != nil {
			t.Fatalf("buildTypedColumnAdapterPart: %v", err)
		}
		image, err := part.buildImage()
		if err != nil {
			t.Fatalf("buildImage: %v", err)
		}
		sec, ok := typedColumnImageSectionByKind(image, typedcolumn.ColumnPartImageSectionRowLocators)
		if !ok {
			t.Fatalf("missing row_locators section")
		}
		if sec.Encoding != typedcolumn.EncodingRowLocatorRuns {
			t.Fatalf("row_locators encoding=%s want %s", sec.Encoding, typedcolumn.EncodingRowLocatorRuns)
		}
		if sec.Length > 32+numParts*24 {
			t.Fatalf("row_locators stored bytes=%d want <= %d (O(R) runs)", sec.Length, 32+numParts*24)
		}
		reopened, err := typedcolumn.ParseColumnPartImage(image.Bytes)
		if err != nil {
			t.Fatalf("ParseColumnPartImage: %v", err)
		}
		decoded, err := typedcolumn.ColumnPartFromImage(reopened)
		if err != nil {
			t.Fatalf("ColumnPartFromImage: %v", err)
		}
		if len(decoded.Locators) != totalRows {
			t.Fatalf("decoded locators=%d want %d", len(decoded.Locators), totalRows)
		}
	})

	t.Run("sortkey_arbitrary_order_uses_compact_and_compresses", func(t *testing.T) {
		const totalRows = 4096
		rows := make([]typedColumnAdapterRow, totalRows)
		for i := 0; i < totalRows; i++ {
			// Fine-grained out-of-order timestamps produce arbitrary primary-ID order.
			ts := int64((i*137 + 19) % totalRows)
			rows[i] = typedColumnAdapterRow{
				PrimaryID: int64(i),
				Values: map[string]columnDeclaredValue{
					"ts":  {Type: "int64", Present: true, Int64: ts},
					"val": {Type: "int64", Present: true, Int64: int64(i)},
				},
			}
		}

		part, err := buildTypedColumnAdapterPart(typedColumnAdapterOptions{
			PartID:                43,
			RowsPerGranule:        256,
			Fields:                fields,
			SortKey:               []ColumnSortKey{{Column: "ts"}},
			SectionCompression:    typedcolumn.CompressionZSTD,
			SectionCompressionSet: true,
		}, rows)
		if err != nil {
			t.Fatalf("buildTypedColumnAdapterPart: %v", err)
		}
		image, err := part.buildImage()
		if err != nil {
			t.Fatalf("buildImage: %v", err)
		}
		sec, ok := typedColumnImageSectionByKind(image, typedcolumn.ColumnPartImageSectionRowLocators)
		if !ok {
			t.Fatalf("missing row_locators section")
		}
		if sec.Encoding != typedcolumn.EncodingRowLocatorCompact {
			t.Fatalf("row_locators encoding=%s want %s", sec.Encoding, typedcolumn.EncodingRowLocatorCompact)
		}
		legacyRawBytes := 4 + totalRows*32
		if sec.Compression != typedcolumn.CompressionZSTD {
			t.Fatalf("row_locators compression=%s want zstd", sec.Compression)
		}
		if sec.Length >= legacyRawBytes/4 {
			t.Fatalf("row_locators stored bytes=%d want well below legacy raw %d", sec.Length, legacyRawBytes)
		}
		reopened, err := typedcolumn.ParseColumnPartImage(image.Bytes)
		if err != nil {
			t.Fatalf("ParseColumnPartImage: %v", err)
		}
		decoded, err := typedcolumn.ColumnPartFromImage(reopened)
		if err != nil {
			t.Fatalf("ColumnPartFromImage: %v", err)
		}
		if len(decoded.Locators) != totalRows {
			t.Fatalf("decoded locators=%d want %d", len(decoded.Locators), totalRows)
		}
	})
}
