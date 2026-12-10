package typedcolumn

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"strings"
	"testing"
)

func buildRowLocatorTestPart(t *testing.T, partID uint64, ids []int64, sortValues []int64, rowsPerGranule int) *ColumnPart {
	t.Helper()
	if len(sortValues) == 0 {
		sortValues = make([]int64, len(ids))
		for i := range sortValues {
			sortValues[i] = int64(i)
		}
	}
	opts := Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint, Compression: CompressionNone, CompressionSet: true},
			{Name: "sort_key", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint, Compression: CompressionNone, CompressionSet: true},
			{Name: "value", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone, CompressionSet: true},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "sort_key"}, {Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: rowsPerGranule},
		Compression:       ColumnCompressionPolicy{Default: CompressionNone},
	}
	values := make([]int64, len(ids))
	for i, id := range ids {
		values[i] = id*3 + 7
	}
	part, err := BuildColumnPart(partID, opts, Batch{
		Rows: len(ids),
		Columns: map[string][]int64{
			"id":       ids,
			"sort_key": sortValues,
			"value":    values,
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	return part
}

func assertLocatorsMatchExact(t *testing.T, want, got map[int64]RowLocator) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("decoded locators len=%d want %d", len(got), len(want))
	}
	for id, wantLoc := range want {
		gotLoc, ok := got[id]
		if !ok {
			t.Fatalf("missing decoded locator for primary id %d", id)
		}
		if gotLoc != wantLoc {
			t.Fatalf("locator[%d]=%+v want %+v", id, gotLoc, wantLoc)
		}
	}
}

func TestRowLocatorRuns_ParallelIngestMergeAndDeletes(t *testing.T) {
	t.Run("parallel_ingest_10_runs_100k_rows", func(t *testing.T) {
		const numRuns = 10
		const rowsPerRun = 10_000
		const totalRows = numRuns * rowsPerRun
		ids := make([]int64, totalRows)
		sortValues := make([]int64, totalRows)
		// Deliberately interleave run primary-ID bases in non-monotonic order to
		// verify arbitrary run order works seamlessly.
		runBases := []int64{50_000_000, 10_000_000, 90_000_000, 20_000_000, 70_000_000, 0, 40_000_000, 80_000_000, 30_000_000, 60_000_000}
		for run := 0; run < numRuns; run++ {
			base := runBases[run]
			for j := 0; j < rowsPerRun; j++ {
				row := run*rowsPerRun + j
				ids[row] = base + int64(j)
				sortValues[row] = int64(row)
			}
		}
		part := buildRowLocatorTestPart(t, 714001, ids, sortValues, 4096)
		image, err := BuildColumnPartImage(part, ColumnPartImageOptions{})
		if err != nil {
			t.Fatalf("BuildColumnPartImage: %v", err)
		}
		section := mustValidationSection(t, image, ColumnPartImageSectionRowLocators)
		if section.Encoding != EncodingRowLocatorRuns {
			t.Fatalf("encoding=%s want %s", section.Encoding, EncodingRowLocatorRuns)
		}
		wantBytes := rowLocatorRunsHeaderBytes + numRuns*rowLocatorRunEntryBytes
		if section.Length != wantBytes || section.Length >= 512 {
			t.Fatalf("section bytes=%d want %d (< 512 B for 100k rows across 10 runs)", section.Length, wantBytes)
		}
		if section.RawBytes != wantBytes {
			t.Fatalf("section raw_bytes=%d want %d", section.RawBytes, wantBytes)
		}
		reopened, err := ParseColumnPartImage(image.Bytes)
		if err != nil {
			t.Fatalf("ParseColumnPartImage: %v", err)
		}
		decoded, err := ColumnPartFromImage(reopened)
		if err != nil {
			t.Fatalf("ColumnPartFromImage: %v", err)
		}
		assertLocatorsMatchExact(t, part.Locators, decoded.Locators)
	})

	for _, deletes := range []int{1, 5, 16} {
		t.Run(fmt.Sprintf("post_delete_%d_gaps", deletes), func(t *testing.T) {
			const totalRows = 10_000
			ids := make([]int64, 0, totalRows)
			stride := totalRows / (deletes + 1)
			nextID := int64(100)
			for i := 0; i < totalRows; i++ {
				if i > 0 && i%stride == 0 && len(ids)/stride <= deletes {
					nextID++ // delete 1 primary ID, creating a gap
				}
				ids = append(ids, nextID)
				nextID++
			}
			part := buildRowLocatorTestPart(t, 714010+uint64(deletes), ids, nil, 1024)
			image, err := BuildColumnPartImage(part, ColumnPartImageOptions{})
			if err != nil {
				t.Fatalf("BuildColumnPartImage: %v", err)
			}
			section := mustValidationSection(t, image, ColumnPartImageSectionRowLocators)
			if section.Encoding != EncodingRowLocatorRuns {
				t.Fatalf("encoding=%s want %s", section.Encoding, EncodingRowLocatorRuns)
			}
			wantRuns := deletes + 1
			wantBytes := rowLocatorRunsHeaderBytes + wantRuns*rowLocatorRunEntryBytes
			if section.Length != wantBytes {
				t.Fatalf("section bytes=%d want %d for %d runs", section.Length, wantBytes, wantRuns)
			}
			decoded, err := ColumnPartFromImage(image)
			if err != nil {
				t.Fatalf("ColumnPartFromImage: %v", err)
			}
			assertLocatorsMatchExact(t, part.Locators, decoded.Locators)
		})
	}

	for _, compression := range []Compression{CompressionSnappy, CompressionLZ4, CompressionZSTD, CompressionMinLZ} {
		t.Run("compressed_runs_"+compression.String(), func(t *testing.T) {
			const numRuns = 400
			const rowsPerRun = 25
			ids := make([]int64, numRuns*rowsPerRun)
			for r := 0; r < numRuns; r++ {
				base := int64(r * 100)
				for j := 0; j < rowsPerRun; j++ {
					ids[r*rowsPerRun+j] = base + int64(j)
				}
			}
			part := buildRowLocatorTestPart(t, 714050, ids, nil, 512)
			image, err := BuildColumnPartImage(part, ColumnPartImageOptions{SectionCompression: compression})
			if err != nil {
				t.Fatalf("BuildColumnPartImage: %v", err)
			}
			section := mustValidationSection(t, image, ColumnPartImageSectionRowLocators)
			if section.Encoding != EncodingRowLocatorRuns {
				t.Fatalf("encoding=%s want %s", section.Encoding, EncodingRowLocatorRuns)
			}
			wantRaw := rowLocatorRunsHeaderBytes + numRuns*rowLocatorRunEntryBytes
			if section.RawBytes != wantRaw {
				t.Fatalf("raw_bytes=%d want %d", section.RawBytes, wantRaw)
			}
			if section.Compression != compression || section.Length >= wantRaw {
				t.Fatalf("expected %s compression to shrink runs payload: section=%+v", compression, section)
			}
			reopened, err := ParseColumnPartImage(image.Bytes)
			if err != nil {
				t.Fatalf("ParseColumnPartImage: %v", err)
			}
			decoded, err := ColumnPartFromImage(reopened)
			if err != nil {
				t.Fatalf("ColumnPartFromImage: %v", err)
			}
			assertLocatorsMatchExact(t, part.Locators, decoded.Locators)
		})
	}
}

func TestRowLocatorCompact_ArbitrarySortKeyOrderAndCompression(t *testing.T) {
	const totalRows = 4096
	ids := make([]int64, totalRows)
	sortValues := make([]int64, totalRows)
	for i := 0; i < totalRows; i++ {
		// Arbitrary permutation via odd-stride modular multiplication (no long contiguous runs).
		ids[i] = int64((i*137 + 29) % totalRows)
		sortValues[i] = int64(i)
	}
	part := buildRowLocatorTestPart(t, 714100, ids, sortValues, 256)
	legacyRawBytes, err := rowLocatorSectionRawBytes(totalRows)
	if err != nil {
		t.Fatalf("rowLocatorSectionRawBytes: %v", err)
	}
	wantCompactRaw, err := rowLocatorCompactSectionRawBytes(totalRows)
	if err != nil {
		t.Fatalf("rowLocatorCompactSectionRawBytes: %v", err)
	}

	t.Run("uncompressed", func(t *testing.T) {
		image, err := BuildColumnPartImage(part, ColumnPartImageOptions{})
		if err != nil {
			t.Fatalf("BuildColumnPartImage: %v", err)
		}
		section := mustValidationSection(t, image, ColumnPartImageSectionRowLocators)
		if section.Encoding != EncodingRowLocatorCompact {
			t.Fatalf("encoding=%s want %s", section.Encoding, EncodingRowLocatorCompact)
		}
		if section.Compression != CompressionNone {
			t.Fatalf("compression=%s want none", section.Compression)
		}
		if section.Length != wantCompactRaw || section.Length >= legacyRawBytes/3 {
			t.Fatalf("compact section bytes=%d want %d (vs legacy raw %d)", section.Length, wantCompactRaw, legacyRawBytes)
		}
		decoded, err := ColumnPartFromImage(image)
		if err != nil {
			t.Fatalf("ColumnPartFromImage: %v", err)
		}
		assertLocatorsMatchExact(t, part.Locators, decoded.Locators)
	})

	for _, compression := range []Compression{CompressionSnappy, CompressionLZ4, CompressionZSTD, CompressionMinLZ} {
		t.Run("compressed_"+compression.String(), func(t *testing.T) {
			image, err := BuildColumnPartImage(part, ColumnPartImageOptions{SectionCompression: compression})
			if err != nil {
				t.Fatalf("BuildColumnPartImage: %v", err)
			}
			section := mustValidationSection(t, image, ColumnPartImageSectionRowLocators)
			if section.Encoding != EncodingRowLocatorCompact {
				t.Fatalf("encoding=%s want %s", section.Encoding, EncodingRowLocatorCompact)
			}
			if section.Compression != compression {
				t.Fatalf("compression=%s want %s", section.Compression, compression)
			}
			if section.RawBytes != wantCompactRaw || section.Length >= wantCompactRaw {
				t.Fatalf("section raw=%d len=%d want raw=%d len<raw", section.RawBytes, section.Length, wantCompactRaw)
			}
			reopened, err := ParseColumnPartImage(image.Bytes)
			if err != nil {
				t.Fatalf("ParseColumnPartImage: %v", err)
			}
			decoded, err := ColumnPartFromImage(reopened)
			if err != nil {
				t.Fatalf("ColumnPartFromImage: %v", err)
			}
			assertLocatorsMatchExact(t, part.Locators, decoded.Locators)
		})
	}
}

func TestRowLocatorLegacyRawEncodingDecodeBackwardsCompat(t *testing.T) {
	ids := []int64{30, 10, 20, 60, 40, 50}
	part := buildRowLocatorTestPart(t, 714150, ids, nil, 3)

	// Build a valid image first, then replace its row_locators section with a
	// legacy Encoding=0 uncompressed payload to verify reader compatibility.
	builder := columnPartImageBuilder{part: part, sectionAlignment: columnPartImageSectionAlignment}
	if err := builder.encodeSections(); err != nil {
		t.Fatalf("encodeSections: %v", err)
	}
	rawBytes, err := rowLocatorSectionRawBytes(len(ids))
	if err != nil {
		t.Fatalf("rowLocatorSectionRawBytes: %v", err)
	}
	enc := columnPartImageEncoder{buf: make([]byte, 0, rawBytes)}
	enc.u32(uint32(len(ids)))
	for _, id := range []int64{10, 20, 30, 40, 50, 60} {
		loc := part.Locators[id]
		enc.i64(id)
		enc.u64(loc.PartID)
		enc.u32(uint32(loc.PartRow))
		enc.u32(uint32(loc.GranuleOrdinal))
		enc.u32(uint32(loc.RowInGranule))
		enc.u32(0)
	}
	for i := range builder.sections {
		if builder.sections[i].section.Kind == ColumnPartImageSectionRowLocators {
			builder.sections[i] = columnPartImageSectionData{
				section: ColumnPartImageSection{
					Kind:        ColumnPartImageSectionRowLocators,
					Category:    ColumnPartImageCategoryLocators,
					Name:        "primary_id_locators",
					Rows:        len(ids),
					Encoding:    0,
					Compression: CompressionNone,
					Length:      len(enc.bytes()),
					RawBytes:    len(enc.bytes()),
				},
				data: enc.bytes(),
			}
		}
	}
	image, err := builder.assemble()
	if err != nil {
		t.Fatalf("assemble legacy raw image: %v", err)
	}
	reopened, err := ParseColumnPartImage(image.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage legacy raw: %v", err)
	}
	sec := mustValidationSection(t, reopened, ColumnPartImageSectionRowLocators)
	if sec.Encoding != 0 || sec.Length != rawBytes {
		t.Fatalf("legacy section=%+v want encoding=0 len=%d", sec, rawBytes)
	}
	decoded, err := ColumnPartFromImage(reopened)
	if err != nil {
		t.Fatalf("ColumnPartFromImage legacy raw: %v", err)
	}
	assertLocatorsMatchExact(t, part.Locators, decoded.Locators)
}

func TestRowLocatorEncodings_PreparedImageFinalizeMatchesDirectBuild(t *testing.T) {
	cases := []struct {
		name         string
		ids          []int64
		wantEncoding Encoding
	}{
		{
			name: "contiguous",
			ids: func() []int64 {
				out := make([]int64, 64)
				for i := range out {
					out[i] = int64(100 + i)
				}
				return out
			}(),
			wantEncoding: EncodingRowLocatorContiguous,
		},
		{
			name: "runs_small",
			ids: func() []int64 {
				out := make([]int64, 0, 200)
				for run := 0; run < 4; run++ {
					for j := 0; j < 50; j++ {
						out = append(out, int64(run*1000+j))
					}
				}
				return out
			}(),
			wantEncoding: EncodingRowLocatorRuns,
		},
		{
			name: "compact_arbitrary",
			ids: func() []int64 {
				out := make([]int64, 512)
				for i := range out {
					out[i] = int64((i*73 + 11) % 512)
				}
				return out
			}(),
			wantEncoding: EncodingRowLocatorCompact,
		},
	}

	for _, tc := range cases {
		for _, compression := range []Compression{CompressionNone, CompressionLZ4, CompressionZSTD} {
			t.Run(tc.name+"_"+compression.String(), func(t *testing.T) {
				const finalPartID uint64 = 987654321
				imgOpts := ColumnPartImageOptions{SectionCompression: compression}

				directPart := buildRowLocatorTestPart(t, finalPartID, tc.ids, nil, 32)
				directImg, err := BuildColumnPartImage(directPart, imgOpts)
				if err != nil {
					t.Fatalf("BuildColumnPartImage: %v", err)
				}
				sec := mustValidationSection(t, directImg, ColumnPartImageSectionRowLocators)
				if sec.Encoding != tc.wantEncoding {
					t.Fatalf("encoding=%s want %s", sec.Encoding, tc.wantEncoding)
				}

				zeroPart := buildRowLocatorTestPart(t, 0, tc.ids, nil, 32)
				prepared, err := PrepareColumnPartImage(zeroPart, imgOpts)
				if err != nil {
					t.Fatalf("PrepareColumnPartImage: %v", err)
				}
				finalImg, err := prepared.Finalize(finalPartID)
				if err != nil {
					t.Fatalf("Finalize: %v", err)
				}
				if !bytes.Equal(directImg.Bytes, finalImg.Bytes) {
					t.Fatalf("prepared Finalize bytes (len=%d) differ from direct build (len=%d)", len(finalImg.Bytes), len(directImg.Bytes))
				}

				// Verify re-finalizing with another PartID also decodes cleanly.
				const secondPartID uint64 = 123456789
				secondImg, err := prepared.Finalize(secondPartID)
				if err != nil {
					t.Fatalf("second Finalize: %v", err)
				}
				reopened, err := ParseColumnPartImage(secondImg.Bytes)
				if err != nil {
					t.Fatalf("ParseColumnPartImage second Finalize: %v", err)
				}
				decoded, err := ColumnPartFromImage(reopened)
				if err != nil {
					t.Fatalf("ColumnPartFromImage second Finalize: %v", err)
				}
				if decoded.Descriptor.PartID != secondPartID {
					t.Fatalf("decoded partID=%d want %d", decoded.Descriptor.PartID, secondPartID)
				}
				for _, id := range tc.ids {
					loc, ok := decoded.LocatePrimaryID(id)
					if !ok || loc.PartID != secondPartID {
						t.Fatalf("locator[%d]=%+v ok=%v want partID=%d", id, loc, ok, secondPartID)
					}
				}
			})
		}
	}
}

func TestRowLocatorRunsAndCompact_CorruptPayloadsFailClosed(t *testing.T) {
	// Build a valid 2-run image: rows 0..19 -> IDs 100..119, rows 20..39 -> IDs 200..219.
	runIDs := make([]int64, 40)
	for i := 0; i < 20; i++ {
		runIDs[i] = int64(100 + i)
		runIDs[20+i] = int64(200 + i)
	}
	runPart := buildRowLocatorTestPart(t, 714200, runIDs, nil, 10)
	runImg, err := BuildColumnPartImage(runPart, ColumnPartImageOptions{})
	if err != nil {
		t.Fatalf("BuildColumnPartImage runs: %v", err)
	}
	runSec := mustValidationSection(t, runImg, ColumnPartImageSectionRowLocators)
	if runSec.Encoding != EncodingRowLocatorRuns {
		t.Fatalf("encoding=%s want %s", runSec.Encoding, EncodingRowLocatorRuns)
	}

	runsMutCases := []struct {
		name    string
		mutate  func(payload []byte)
		wantErr string
	}{
		{
			name:    "bad_magic",
			mutate:  func(p []byte) { binary.LittleEndian.PutUint32(p[0:4], 0xdeadbeef) },
			wantErr: "magic",
		},
		{
			name:    "bad_version",
			mutate:  func(p []byte) { binary.LittleEndian.PutUint16(p[4:6], 99) },
			wantErr: "version",
		},
		{
			name:    "nonzero_reserved",
			mutate:  func(p []byte) { binary.LittleEndian.PutUint16(p[6:8], 1) },
			wantErr: "reserved",
		},
		{
			name:    "wrong_part_id",
			mutate:  func(p []byte) { binary.LittleEndian.PutUint64(p[8:16], 999999) },
			wantErr: "part id",
		},
		{
			name:    "wrong_row_count",
			mutate:  func(p []byte) { binary.LittleEndian.PutUint64(p[16:24], 41) },
			wantErr: "rows=",
		},
		{
			name:    "wrong_run_count_header",
			mutate:  func(p []byte) { binary.LittleEndian.PutUint64(p[24:32], 3) },
			wantErr: "section bytes",
		},
		{
			name:    "part_row_start_nonzero_first_run",
			mutate:  func(p []byte) { binary.LittleEndian.PutUint64(p[32:40], 1) },
			wantErr: "part row start",
		},
		{
			name:    "part_row_gap_second_run",
			mutate:  func(p []byte) { binary.LittleEndian.PutUint64(p[56:64], 21) },
			wantErr: "part row start",
		},
		{
			name:    "part_row_overlap_second_run",
			mutate:  func(p []byte) { binary.LittleEndian.PutUint64(p[56:64], 19) },
			wantErr: "part row start",
		},
		{
			name:    "zero_length_run",
			mutate:  func(p []byte) { binary.LittleEndian.PutUint64(p[40:48], 0) },
			wantErr: "zero row count",
		},
		{
			name:    "runs_sum_exceeds_total_rows",
			mutate:  func(p []byte) { binary.LittleEndian.PutUint64(p[64:72], 21) },
			wantErr: "exceed part rows",
		},
		{
			name:    "runs_sum_short_of_total_rows",
			mutate:  func(p []byte) { binary.LittleEndian.PutUint64(p[64:72], 19) },
			wantErr: "cover 39 rows",
		},
		{
			name: "int64_overflow_in_run",
			mutate: func(p []byte) {
				binary.LittleEndian.PutUint64(p[72:80], uint64(math.MaxInt64-5))
			},
			wantErr: "exceeds int64 primary id range",
		},
		{
			name: "duplicate_primary_id_sorted_runs",
			mutate: func(p []byte) {
				// Run 0 covers [100..119]; overlap run 1 at [115..134].
				binary.LittleEndian.PutUint64(p[72:80], uint64(115))
			},
			wantErr: "duplicate row locator runs primary id",
		},
		{
			name: "duplicate_primary_id_unsorted_runs",
			mutate: func(p []byte) {
				// Run 0 covers [100..119]; run 1 starts below run 0 at [90..109].
				binary.LittleEndian.PutUint64(p[72:80], uint64(90))
			},
			wantErr: "duplicate row locator runs primary id",
		},
	}

	for _, tc := range runsMutCases {
		t.Run("runs_"+tc.name, func(t *testing.T) {
			corrupt := cloneColumnPartImageBytes(runImg)
			tc.mutate(corrupt.Bytes[runSec.Offset : runSec.Offset+runSec.Length])
			_, err := ColumnPartFromImage(corrupt)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("ColumnPartFromImage err=%v want substring %q", err, tc.wantErr)
			}
		})
	}

	// Verify manifest-level invalid raw_bytes for EncodingRowLocatorRuns fail closed.
	t.Run("runs_manifest_invalid_raw_bytes", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			sec     ColumnPartImageSection
			wantErr string
		}{
			{
				name:    "shorter_than_header",
				sec:     ColumnPartImageSection{Kind: ColumnPartImageSectionRowLocators, Rows: 10, Encoding: EncodingRowLocatorRuns, Compression: CompressionLZ4, RawBytes: 16},
				wantErr: "shorter than header",
			},
			{
				name:    "misaligned_entry",
				sec:     ColumnPartImageSection{Kind: ColumnPartImageSectionRowLocators, Rows: 10, Encoding: EncodingRowLocatorRuns, Compression: CompressionLZ4, RawBytes: 33},
				wantErr: "not aligned",
			},
			{
				name:    "zero_runs_nonempty",
				sec:     ColumnPartImageSection{Kind: ColumnPartImageSectionRowLocators, Rows: 10, Encoding: EncodingRowLocatorRuns, Compression: CompressionLZ4, RawBytes: 32},
				wantErr: "outside [1,10]",
			},
			{
				name:    "runs_exceed_rows",
				sec:     ColumnPartImageSection{Kind: ColumnPartImageSectionRowLocators, Rows: 10, Encoding: EncodingRowLocatorRuns, Compression: CompressionLZ4, RawBytes: 32 + 11*24},
				wantErr: "outside [1,10]",
			},
			{
				name:    "exceeds_max_compressed_raw_bytes",
				sec:     ColumnPartImageSection{Kind: ColumnPartImageSectionRowLocators, Rows: 20_000_000, Encoding: EncodingRowLocatorRuns, Compression: CompressionLZ4, RawBytes: 32 + 12_000_000*24},
				wantErr: "exceeds max",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				err := validateImageSectionCompression(tc.sec)
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("validateImageSectionCompression err=%v want %q", err, tc.wantErr)
				}
			})
		}
	})

	// Build a valid compact image and verify fail-closed corruption checks.
	compactIDs := []int64{30, 10, 20, 60, 40, 50}
	compactPart := buildRowLocatorTestPart(t, 714250, compactIDs, nil, 3)
	compactImg, err := BuildColumnPartImage(compactPart, ColumnPartImageOptions{})
	if err != nil {
		t.Fatalf("BuildColumnPartImage compact: %v", err)
	}
	compactSec := mustValidationSection(t, compactImg, ColumnPartImageSectionRowLocators)
	if compactSec.Encoding != EncodingRowLocatorCompact {
		t.Fatalf("encoding=%s want %s", compactSec.Encoding, EncodingRowLocatorCompact)
	}

	compactMutCases := []struct {
		name    string
		mutate  func(payload []byte)
		wantErr string
	}{
		{name: "bad_magic", mutate: func(p []byte) { binary.LittleEndian.PutUint32(p[0:4], 0x12345678) }, wantErr: "magic"},
		{name: "bad_version", mutate: func(p []byte) { binary.LittleEndian.PutUint16(p[4:6], 2) }, wantErr: "version"},
		{name: "nonzero_reserved", mutate: func(p []byte) { binary.LittleEndian.PutUint16(p[6:8], 7) }, wantErr: "reserved"},
		{name: "wrong_part_id", mutate: func(p []byte) { binary.LittleEndian.PutUint64(p[8:16], 111) }, wantErr: "part id"},
		{name: "wrong_row_count", mutate: func(p []byte) { binary.LittleEndian.PutUint64(p[16:24], 7) }, wantErr: "rows="},
		{
			name: "duplicate_primary_id",
			mutate: func(p []byte) {
				firstID := binary.LittleEndian.Uint64(p[24:32])
				binary.LittleEndian.PutUint64(p[32:40], firstID)
			},
			wantErr: "duplicate compact row locator primary id",
		},
	}
	for _, tc := range compactMutCases {
		t.Run("compact_"+tc.name, func(t *testing.T) {
			corrupt := cloneColumnPartImageBytes(compactImg)
			tc.mutate(corrupt.Bytes[compactSec.Offset : compactSec.Offset+compactSec.Length])
			_, err := ColumnPartFromImage(corrupt)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("ColumnPartFromImage err=%v want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestQueryReadyBase_DensePartLocalFastValidationRunsAndCompact(t *testing.T) {
	t.Run("runs_valid_and_out_of_range", func(t *testing.T) {
		const totalRows = 10_000
		ids := make([]int64, totalRows)
		sortValues := make([]int64, totalRows)
		// 4 runs covering [0, totalRows) in non-monotonic order:
		// rows 0..2499 -> 5000..7499, rows 2500..4999 -> 0..2499,
		// rows 5000..7499 -> 7500..9999, rows 7500..9999 -> 2500..4999.
		bases := []int64{5000, 0, 7500, 2500}
		for run, base := range bases {
			for j := 0; j < 2500; j++ {
				row := run*2500 + j
				ids[row] = base + int64(j)
				sortValues[row] = int64(row)
			}
		}
		part := buildRowLocatorTestPart(t, 714300, ids, sortValues, 1024)
		image, err := BuildColumnPartImage(part, ColumnPartImageOptions{})
		if err != nil {
			t.Fatalf("BuildColumnPartImage: %v", err)
		}
		sec := mustValidationSection(t, image, ColumnPartImageSectionRowLocators)
		if sec.Encoding != EncodingRowLocatorRuns {
			t.Fatalf("encoding=%s want %s", sec.Encoding, EncodingRowLocatorRuns)
		}

		handled, err := validateRowLocatorForDensePartLocal(image, part)
		if !handled || err != nil {
			t.Fatalf("validateRowLocatorForDensePartLocal=(%v,%v) want (true,nil)", handled, err)
		}
		// Verify bounded allocation behavior (no map[int64]RowLocator materialization:
		// only reusable single-granule primary-key scratch + O(R) runs slice).
		allocs := testing.AllocsPerRun(50, func() {
			h, e := validateRowLocatorForDensePartLocal(image, part)
			if !h || e != nil {
				t.Fatalf("unexpected (%v,%v)", h, e)
			}
		})
		if allocs > 16 {
			t.Fatalf("validateRowLocatorForDensePartLocal(runs) allocs=%v want <=16 (must not materialize row locator map)", allocs)
		}

		// Verify end-to-end QueryReadyBaseGeneration build + streaming planner accept it.
		identity := queryReadyBaseTestIdentity(714)
		input := QueryReadyBasePartInput{
			SourceGeneration: 713,
			Image:            image,
			PrimaryIDMode:    QueryReadyPrimaryIDDensePartLocal,
			PrimaryIDBase:    0,
		}
		if _, err := BuildQueryReadyBaseGeneration(identity, []QueryReadyBasePartInput{input}); err != nil {
			t.Fatalf("BuildQueryReadyBaseGeneration(runs): %v", err)
		}
		planner, err := NewQueryReadyBaseStreamingPlanner(identity, 1)
		if err != nil {
			t.Fatalf("NewQueryReadyBaseStreamingPlanner: %v", err)
		}
		if err := planner.Add(input); err != nil {
			t.Fatalf("streaming planner Add(runs): %v", err)
		}

		// Swapping two runs' primary-ID bases keeps a valid [0,N) bijection in the
		// row_locators section, but disagrees with the primary-key column and must fail closed.
		swappedRuns := cloneColumnPartImageBytes(image)
		p := swappedRuns.Bytes[sec.Offset : sec.Offset+sec.Length]
		base0 := binary.LittleEndian.Uint64(p[32+16 : 32+24])
		base1 := binary.LittleEndian.Uint64(p[32+24+16 : 32+24+24])
		binary.LittleEndian.PutUint64(p[32+16:32+24], base1)
		binary.LittleEndian.PutUint64(p[32+24+16:32+24+24], base0)
		swappedInput := QueryReadyBasePartInput{
			SourceGeneration: 713,
			Image:            swappedRuns,
			PrimaryIDMode:    QueryReadyPrimaryIDDensePartLocal,
		}
		if _, err := BuildQueryReadyBaseGeneration(identity, []QueryReadyBasePartInput{swappedInput}); err == nil || !strings.Contains(err.Error(), "points to part row") {
			t.Fatalf("BuildQueryReadyBaseGeneration swapped runs err=%v want primary-key correspondence error", err)
		}
		planner2, err := NewQueryReadyBaseStreamingPlanner(identity, 1)
		if err != nil {
			t.Fatalf("NewQueryReadyBaseStreamingPlanner: %v", err)
		}
		if err := planner2.Add(swappedInput); err == nil || !strings.Contains(err.Error(), "points to part row") {
			t.Fatalf("streaming planner Add swapped runs err=%v want primary-key correspondence error", err)
		}

		// Out-of-range run must fail closed with "dense part-local ID".
		outOfRangeIDs := make([]int64, totalRows)
		for i, id := range ids {
			outOfRangeIDs[i] = id + 1
		}
		badPart := buildRowLocatorTestPart(t, 714301, outOfRangeIDs, sortValues, 1024)
		badImage, err := BuildColumnPartImage(badPart, ColumnPartImageOptions{})
		if err != nil {
			t.Fatalf("BuildColumnPartImage bad: %v", err)
		}
		if _, err := BuildQueryReadyBaseGeneration(identity, []QueryReadyBasePartInput{{
			SourceGeneration: 713,
			Image:            badImage,
			PrimaryIDMode:    QueryReadyPrimaryIDDensePartLocal,
		}}); err == nil || !strings.Contains(err.Error(), "dense part-local ID") {
			t.Fatalf("BuildQueryReadyBaseGeneration out-of-range runs err=%v want dense part-local ID", err)
		}
	})

	t.Run("runs_compressed_valid", func(t *testing.T) {
		const numRuns = 400
		const rowsPerRun = 25
		const totalRows = numRuns * rowsPerRun
		ids := make([]int64, totalRows)
		sortValues := make([]int64, totalRows)
		for r := 0; r < numRuns; r++ {
			// Permute runs bijectively across [0, totalRows).
			permRun := (r*17 + 3) % numRuns
			base := int64(permRun * rowsPerRun)
			for j := 0; j < rowsPerRun; j++ {
				row := r*rowsPerRun + j
				ids[row] = base + int64(j)
				sortValues[row] = int64(row)
			}
		}
		part := buildRowLocatorTestPart(t, 714302, ids, sortValues, 512)
		image, err := BuildColumnPartImage(part, ColumnPartImageOptions{SectionCompression: CompressionZSTD})
		if err != nil {
			t.Fatalf("BuildColumnPartImage: %v", err)
		}
		sec := mustValidationSection(t, image, ColumnPartImageSectionRowLocators)
		if sec.Encoding != EncodingRowLocatorRuns || sec.Compression != CompressionZSTD {
			t.Fatalf("section=%+v want runs+zstd", sec)
		}
		handled, err := validateRowLocatorForDensePartLocal(image, part)
		if !handled || err != nil {
			t.Fatalf("validateRowLocatorForDensePartLocal(compressed runs)=(%v,%v)", handled, err)
		}
	})

	t.Run("compact_valid_and_out_of_range", func(t *testing.T) {
		const totalRows = 1024
		ids := make([]int64, totalRows)
		sortValues := make([]int64, totalRows)
		for i := 0; i < totalRows; i++ {
			ids[i] = int64((i*137 + 19) % totalRows)
			sortValues[i] = int64(i)
		}
		part := buildRowLocatorTestPart(t, 714303, ids, sortValues, 128)
		image, err := BuildColumnPartImage(part, ColumnPartImageOptions{SectionCompression: CompressionLZ4})
		if err != nil {
			t.Fatalf("BuildColumnPartImage: %v", err)
		}
		sec := mustValidationSection(t, image, ColumnPartImageSectionRowLocators)
		if sec.Encoding != EncodingRowLocatorCompact {
			t.Fatalf("encoding=%s want %s", sec.Encoding, EncodingRowLocatorCompact)
		}
		handled, err := validateRowLocatorForDensePartLocal(image, part)
		if !handled || err != nil {
			t.Fatalf("validateRowLocatorForDensePartLocal(compact)=(%v,%v)", handled, err)
		}
		identity := queryReadyBaseTestIdentity(715)
		if _, err := BuildQueryReadyBaseGeneration(identity, []QueryReadyBasePartInput{{
			SourceGeneration: 714,
			Image:            image,
			PrimaryIDMode:    QueryReadyPrimaryIDDensePartLocal,
		}}); err != nil {
			t.Fatalf("BuildQueryReadyBaseGeneration(compact): %v", err)
		}

		// Corrupt compact payload: out-of-range ID, duplicate ID, and swapped
		// valid-permutation IDs (must fail primary-key correspondence check).
		uncompImg, err := BuildColumnPartImage(part, ColumnPartImageOptions{})
		if err != nil {
			t.Fatalf("BuildColumnPartImage uncompressed compact: %v", err)
		}
		uncompSec := mustValidationSection(t, uncompImg, ColumnPartImageSectionRowLocators)
		badRange := cloneColumnPartImageBytes(uncompImg)
		binary.LittleEndian.PutUint64(badRange.Bytes[uncompSec.Offset+24:uncompSec.Offset+32], uint64(totalRows))
		if handled, err := validateRowLocatorForDensePartLocal(badRange, part); !handled || err == nil || !strings.Contains(err.Error(), "dense part-local ID") {
			t.Fatalf("out-of-range compact=(%v,%v) want dense part-local ID error", handled, err)
		}
		dupImg := cloneColumnPartImageBytes(uncompImg)
		firstID := binary.LittleEndian.Uint64(dupImg.Bytes[uncompSec.Offset+24 : uncompSec.Offset+32])
		binary.LittleEndian.PutUint64(dupImg.Bytes[uncompSec.Offset+32:uncompSec.Offset+40], firstID)
		if handled, err := validateRowLocatorForDensePartLocal(dupImg, part); !handled || err == nil || !strings.Contains(err.Error(), "duplicate compact row locator") {
			t.Fatalf("duplicate compact=(%v,%v) want duplicate error", handled, err)
		}
		swappedCompact := cloneColumnPartImageBytes(uncompImg)
		secondID := binary.LittleEndian.Uint64(swappedCompact.Bytes[uncompSec.Offset+32 : uncompSec.Offset+40])
		binary.LittleEndian.PutUint64(swappedCompact.Bytes[uncompSec.Offset+24:uncompSec.Offset+32], secondID)
		binary.LittleEndian.PutUint64(swappedCompact.Bytes[uncompSec.Offset+32:uncompSec.Offset+40], firstID)
		swappedInput := QueryReadyBasePartInput{
			SourceGeneration: 714,
			Image:            swappedCompact,
			PrimaryIDMode:    QueryReadyPrimaryIDDensePartLocal,
		}
		if _, err := BuildQueryReadyBaseGeneration(identity, []QueryReadyBasePartInput{swappedInput}); err == nil || !strings.Contains(err.Error(), "points to part row") {
			t.Fatalf("BuildQueryReadyBaseGeneration swapped compact err=%v want primary-key correspondence error", err)
		}
		planner, err := NewQueryReadyBaseStreamingPlanner(identity, 1)
		if err != nil {
			t.Fatalf("NewQueryReadyBaseStreamingPlanner: %v", err)
		}
		if err := planner.Add(swappedInput); err == nil || !strings.Contains(err.Error(), "points to part row") {
			t.Fatalf("streaming planner Add swapped compact err=%v want primary-key correspondence error", err)
		}
	})
}
