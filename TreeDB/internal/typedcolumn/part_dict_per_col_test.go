package typedcolumn

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func i4PerColDictBuildWidePart(t testing.TB, numWide int, wideCard int, wideStrLen int, smallCard int) (*ColumnPart, map[string]map[string]int64) {
	t.Helper()
	rows := max(wideCard, smallCard)
	if rows < 16 {
		rows = 16
	}
	cols := make([]ColumnDefinition, 0, numWide+2)
	cols = append(cols, ColumnDefinition{
		Name:     "id",
		Type:     ColumnTypeInt64,
		Encoding: EncodingRawInt64,
	})
	cols = append(cols, ColumnDefinition{
		Name:        "col_small",
		Type:        ColumnTypeLowCardinalityCode,
		Cardinality: uint32(smallCard),
	})
	for w := 0; w < numWide; w++ {
		cols = append(cols, ColumnDefinition{
			Name:        fmt.Sprintf("col_wide_%02d", w),
			Type:        ColumnTypeLowCardinalityCode,
			Cardinality: uint32(wideCard),
		})
	}
	opts := Options{
		SchemaVersion:     1,
		SchemaMode:        ColumnSchemaFixed,
		Columns:           cols,
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: rows, DefaultCodecBlockRows: rows},
	}

	batchCols := make(map[string][]int64, len(cols))
	ids := make([]int64, rows)
	smallCodes := make([]int64, rows)
	for r := 0; r < rows; r++ {
		ids[r] = int64(r + 1)
		smallCodes[r] = int64(r % smallCard)
	}
	batchCols["id"] = ids
	batchCols["col_small"] = smallCodes
	for w := 0; w < numWide; w++ {
		name := fmt.Sprintf("col_wide_%02d", w)
		codes := make([]int64, rows)
		for r := 0; r < rows; r++ {
			codes[r] = int64(r % wideCard)
		}
		batchCols[name] = codes
	}

	part, err := BuildColumnPart(7438, opts, Batch{Rows: rows, Columns: batchCols})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}

	dicts := make(map[string]map[string]int64, numWide+1)
	smallDict := make(map[string]int64, smallCard)
	for c := 0; c < smallCard; c++ {
		smallDict[fmt.Sprintf("sm_%04d", c)] = int64(c)
	}
	dicts["col_small"] = smallDict

	pad := strings.Repeat("https://example.org/analytics/path/segment/", (wideStrLen/40)+2)
	for w := 0; w < numWide; w++ {
		name := fmt.Sprintf("col_wide_%02d", w)
		d := make(map[string]int64, wideCard)
		for c := 0; c < wideCard; c++ {
			prefix := fmt.Sprintf("w%02d_item_%06d_", w, c)
			val := prefix + pad[:max(0, wideStrLen-len(prefix))]
			d[val] = int64(c)
		}
		dicts[name] = d
	}
	return part, dicts
}

func i4PerColDictSection(t testing.TB, img ColumnPartImage) ColumnPartImageSection {
	t.Helper()
	sec, err := img.singleSection(ColumnPartImageSectionDictionaries)
	if err != nil {
		t.Fatalf("singleSection(dictionaries): %v", err)
	}
	return sec
}

func i4PerColDictParseTable(t testing.TB, img ColumnPartImage) []indexedDictionaryColumnEntry {
	t.Helper()
	sec := i4PerColDictSection(t, img)
	payload := img.sectionBytes(sec)
	dec := columnPartImageDecoder{data: payload}
	magic, err := dec.u32()
	if err != nil || magic != dictionaryDenseMagic {
		t.Fatalf("magic=0x%x err=%v", magic, err)
	}
	version, err := dec.u16()
	if err != nil || version != dictionaryIndexedVersion {
		t.Fatalf("version=%d err=%v want %d", version, err, dictionaryIndexedVersion)
	}
	if reserved, err := dec.u16(); err != nil || reserved != 0 {
		t.Fatalf("reserved=%d err=%v", reserved, err)
	}
	count, err := dec.u32()
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	table, err := parseIndexedDictionaryTable(payload, &dec, count)
	if err != nil {
		t.Fatalf("parseIndexedDictionaryTable: %v", err)
	}
	return table
}

func TestI4PerColDictRoundTripAllCodecsAndAPIs(t *testing.T) {
	part, dicts := i4PerColDictBuildWidePart(t, 4, 64, 96, 16)
	// Add an extra non-low-cardinality sparse dictionary column and an empty dictionary column.
	dicts["extra_sparse"] = map[string]int64{"alpha": 10, "beta": 42, "gamma": 999}
	dicts["extra_empty"] = map[string]int64{}

	cases := []struct {
		name        string
		compression Compression
		autoCodec   bool
		profile     AutoCodecProfile
	}{
		{name: "none", compression: CompressionNone},
		{name: "snappy", compression: CompressionSnappy},
		{name: "lz4", compression: CompressionLZ4},
		{name: "zstd", compression: CompressionZSTD},
		{name: "minlz", compression: CompressionMinLZ},
		{name: "auto_speed", autoCodec: true, profile: AutoCodecSpeed},
		{name: "auto_balanced", autoCodec: true, profile: AutoCodecBalanced},
		{name: "auto_density", autoCodec: true, profile: AutoCodecDensity},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			imgOpts := ColumnPartImageOptions{
				Dictionaries:              dicts,
				SectionCompression:        tc.compression,
				SectionAutoCodec:          tc.autoCodec,
				SectionAutoCodecOptions:   AutoCodecOptions{Profile: tc.profile},
				PerColumnDictionaryBlocks: true,
			}
			img, err := BuildColumnPartImage(part, imgOpts)
			if err != nil {
				t.Fatalf("BuildColumnPartImage: %v", err)
			}
			sec := i4PerColDictSection(t, img)
			if sec.Encoding != EncodingDictionaryDense {
				t.Fatalf("encoding=%s want %s", sec.Encoding, EncodingDictionaryDense)
			}
			if sec.Compression != CompressionNone {
				t.Fatalf("outer section compression=%s want none", sec.Compression)
			}

			// Verify PrepareColumnPartImage + Finalize parity.
			prepared, err := PrepareColumnPartImage(part, imgOpts)
			if err != nil {
				t.Fatalf("PrepareColumnPartImage: %v", err)
			}
			finalized, err := prepared.Finalize(part.Descriptor.PartID)
			if err != nil {
				t.Fatalf("Finalize: %v", err)
			}
			if !bytes.Equal(finalized.Bytes, img.Bytes) {
				t.Fatalf("Prepare+Finalize bytes differ from BuildColumnPartImage")
			}

			// Parse + TCS1 round-trip.
			parsed, err := ParseColumnPartImage(img.Bytes)
			if err != nil {
				t.Fatalf("ParseColumnPartImage: %v", err)
			}
			tcs1, _, err := EncodeTCS1ColumnPartImage(parsed)
			if err != nil {
				t.Fatalf("EncodeTCS1ColumnPartImage: %v", err)
			}
			decodedImg, _, err := DecodeTCS1ColumnPartImage(tcs1)
			if err != nil {
				t.Fatalf("DecodeTCS1ColumnPartImage: %v", err)
			}

			// 1. Dictionaries()
			gotAll, err := decodedImg.Dictionaries()
			if err != nil {
				t.Fatalf("Dictionaries: %v", err)
			}
			if !reflect.DeepEqual(gotAll, dicts) {
				t.Fatalf("Dictionaries mismatch")
			}

			// 2. DictionariesForModes(nil) -> all Forward
			gotNilModes, err := decodedImg.DictionariesForModes(nil)
			if err != nil {
				t.Fatalf("DictionariesForModes(nil): %v", err)
			}
			if !reflect.DeepEqual(gotNilModes.Forward, dicts) {
				t.Fatalf("DictionariesForModes(nil) mismatch")
			}

			// 3. DictionariesForModes(empty) -> empty results, 0 blocks decoded
			beforeBlocks := indexedDictionaryBlocksDecoded.Load()
			gotEmptyModes, err := decodedImg.DictionariesForModes(map[string]DictionaryDecodeMode{})
			if err != nil {
				t.Fatalf("DictionariesForModes(empty): %v", err)
			}
			if len(gotEmptyModes.Forward) != 0 || len(gotEmptyModes.Reverse) != 0 || len(gotEmptyModes.ValuesByCode) != 0 {
				t.Fatalf("expected empty decoded dicts, got %+v", gotEmptyModes)
			}
			if gotBlocks := indexedDictionaryBlocksDecoded.Load() - beforeBlocks; gotBlocks != 0 {
				t.Fatalf("empty modes decoded %d blocks want 0", gotBlocks)
			}

			// 4. DictionariesForModes selective mixed modes (dense + sparse + empty)
			modes := map[string]DictionaryDecodeMode{
				"col_small":    {Forward: true, Reverse: true, ValuesByCode: true},
				"extra_sparse": {Forward: true, Reverse: true},
				"extra_empty":  {Forward: true, Reverse: true, ValuesByCode: true},
			}
			gotSel, err := decodedImg.DictionariesForModes(modes)
			if err != nil {
				t.Fatalf("DictionariesForModes(selected): %v", err)
			}
			if len(gotSel.Forward) != 3 {
				t.Fatalf("selected forward cols=%d want 3", len(gotSel.Forward))
			}
			if !reflect.DeepEqual(gotSel.Forward["col_small"], dicts["col_small"]) {
				t.Fatalf("col_small forward mismatch")
			}
			if !reflect.DeepEqual(gotSel.Forward["extra_sparse"], dicts["extra_sparse"]) {
				t.Fatalf("extra_sparse forward mismatch")
			}
			if len(gotSel.ValuesByCode["col_small"]) != len(dicts["col_small"]) || gotSel.ValuesByCode["col_small"][5] != "sm_0005" {
				t.Fatalf("col_small valuesByCode mismatch: %+v", gotSel.ValuesByCode["col_small"])
			}
			if gotSel.Reverse["extra_sparse"][42] != "beta" {
				t.Fatalf("extra_sparse reverse[42]=%q want beta", gotSel.Reverse["extra_sparse"][42])
			}

			// 5. DecodeDictionarySectionForModes standalone
			lowCard, err := decodedImg.lowCardinalityColumnCardinalities()
			if err != nil {
				t.Fatalf("lowCardinalityColumnCardinalities: %v", err)
			}
			standaloneSec := i4PerColDictSection(t, decodedImg)
			gotStandalone, err := DecodeDictionarySectionForModes(standaloneSec, decodedImg.sectionBytes(standaloneSec), modes, lowCard)
			if err != nil {
				t.Fatalf("DecodeDictionarySectionForModes: %v", err)
			}
			if !reflect.DeepEqual(gotStandalone, gotSel) {
				t.Fatalf("DecodeDictionarySectionForModes mismatch")
			}

			// 6. DictionaryEntriesForColumnInto
			entries, _, found, err := decodedImg.DictionaryEntriesForColumnInto("col_small", nil)
			if err != nil || !found || len(entries) != len(dicts["col_small"]) {
				t.Fatalf("DictionaryEntriesForColumnInto(col_small): len=%d found=%v err=%v", len(entries), found, err)
			}
			if entries[3].code != 3 || entries[3].value != "sm_0003" {
				t.Fatalf("entries[3]=%+v want {3 sm_0003}", entries[3])
			}
			sparseEntries, _, found, err := decodedImg.DictionaryEntriesForColumnInto("extra_sparse", nil)
			if err != nil || !found || len(sparseEntries) != 3 || sparseEntries[1].code != 42 || sparseEntries[1].value != "beta" {
				t.Fatalf("DictionaryEntriesForColumnInto(extra_sparse): %+v found=%v err=%v", sparseEntries, found, err)
			}
			if _, _, found, err := decodedImg.DictionaryEntriesForColumnInto("nonexistent", nil); err != nil || found {
				t.Fatalf("nonexistent column: found=%v err=%v", found, err)
			}

			// 7. DictionaryValuesAtCodes & LookupDictionarySectionValuesAtCodes
			wantCodes := map[string]int64{"col_small": 7, "extra_sparse": 999}
			gotVals, err := decodedImg.DictionaryValuesAtCodes(wantCodes)
			if err != nil {
				t.Fatalf("DictionaryValuesAtCodes: %v", err)
			}
			if gotVals["col_small"] != "sm_0007" || gotVals["extra_sparse"] != "gamma" {
				t.Fatalf("DictionaryValuesAtCodes=%+v", gotVals)
			}
			gotStandaloneVals, err := LookupDictionarySectionValuesAtCodes(standaloneSec, decodedImg.sectionBytes(standaloneSec), wantCodes, lowCard)
			if err != nil {
				t.Fatalf("LookupDictionarySectionValuesAtCodes: %v", err)
			}
			if !reflect.DeepEqual(gotStandaloneVals, gotVals) {
				t.Fatalf("LookupDictionarySectionValuesAtCodes mismatch: %+v vs %+v", gotStandaloneVals, gotVals)
			}
		})
	}
}

func TestI4PerColDictConcurrentRaceReads(t *testing.T) {
	part, dicts := i4PerColDictBuildWidePart(t, 8, 64, 128, 16)
	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:              dicts,
		SectionCompression:        CompressionZSTD,
		PerColumnDictionaryBlocks: true,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		colName := fmt.Sprintf("col_wide_%02d", g)
		go func(name string) {
			defer wg.Done()
			for iter := 0; iter < 10; iter++ {
				got, err := img.DictionariesForModes(map[string]DictionaryDecodeMode{
					name:        {ValuesByCode: true},
					"col_small": {Forward: true},
				})
				if err != nil {
					errCh <- err
					return
				}
				if len(got.ValuesByCode[name]) != 64 || len(got.Forward["col_small"]) != 16 {
					errCh <- fmt.Errorf("unexpected decoded sizes for %s", name)
					return
				}
				vals, err := img.DictionaryValuesAtCodes(map[string]int64{name: 10, "col_small": 2})
				if err != nil {
					errCh <- err
					return
				}
				if vals["col_small"] != "sm_0002" {
					errCh <- fmt.Errorf("unexpected col_small value %q", vals["col_small"])
					return
				}
			}
		}(colName)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent read failed: %v", err)
	}
}

func TestI4PerColDictBackwardCompatV1Monolithic(t *testing.T) {
	part, dicts := i4PerColDictBuildWidePart(t, 3, 32, 64, 8)
	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:              dicts,
		SectionCompression:        CompressionZSTD,
		PerColumnDictionaryBlocks: false,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage(v1): %v", err)
	}
	sec := i4PerColDictSection(t, img)
	if sec.Encoding != EncodingDictionaryDense {
		t.Fatalf("v1 encoding=%s want %s", sec.Encoding, EncodingDictionaryDense)
	}
	if sec.Compression != CompressionZSTD {
		t.Fatalf("v1 compression=%s want zstd", sec.Compression)
	}
	rawSec, err := img.dictionarySectionBytes(sec)
	if err != nil {
		t.Fatalf("dictionarySectionBytes: %v", err)
	}
	if gotVer := binary.LittleEndian.Uint16(rawSec[4:6]); gotVer != dictionaryDenseVersion {
		t.Fatalf("v1 version=%d want %d", gotVer, dictionaryDenseVersion)
	}

	gotAll, err := img.Dictionaries()
	if err != nil || !reflect.DeepEqual(gotAll, dicts) {
		t.Fatalf("v1 Dictionaries err=%v", err)
	}
	gotSel, err := img.DictionariesForModes(map[string]DictionaryDecodeMode{
		"col_small": {Forward: true, Reverse: true, ValuesByCode: true},
	})
	if err != nil || len(gotSel.Forward) != 1 || gotSel.ValuesByCode["col_small"][4] != "sm_0004" {
		t.Fatalf("v1 DictionariesForModes err=%v got=%+v", err, gotSel)
	}
	vals, err := img.DictionaryValuesAtCodes(map[string]int64{"col_small": 4})
	if err != nil || vals["col_small"] != "sm_0004" {
		t.Fatalf("v1 DictionaryValuesAtCodes err=%v vals=%+v", err, vals)
	}
	entries, found, err := img.DictionaryEntriesForColumn("col_small")
	if err != nil || !found || len(entries) != 8 {
		t.Fatalf("v1 DictionaryEntriesForColumn err=%v found=%v len=%d", err, found, len(entries))
	}
}

func TestI4PerColDictZeroDecompressForUnrequestedColumns(t *testing.T) {
	part, dicts := i4PerColDictBuildWidePart(t, 29, 1024, 200, 32)
	v1Img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:              dicts,
		SectionCompression:        CompressionZSTD,
		PerColumnDictionaryBlocks: false,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage(v1): %v", err)
	}
	v2Img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:              dicts,
		SectionCompression:        CompressionZSTD,
		PerColumnDictionaryBlocks: true,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage(v2): %v", err)
	}

	v1Sec := i4PerColDictSection(t, v1Img)
	table := i4PerColDictParseTable(t, v2Img)
	if len(table) != 30 {
		t.Fatalf("table len=%d want 30", len(table))
	}
	var smallEntry indexedDictionaryColumnEntry
	for _, entry := range table {
		if entry.name == "col_small" {
			smallEntry = entry
		}
	}
	if smallEntry.name != "col_small" {
		t.Fatalf("col_small missing from v2 index table")
	}

	// Measure exact blocks/bytes decompressed when requesting ONLY col_small.
	beforeBlocks := indexedDictionaryBlocksDecoded.Load()
	beforeRawBytes := indexedDictionaryDecompressedRawBytes.Load()
	got, err := v2Img.DictionariesForModes(map[string]DictionaryDecodeMode{
		"col_small": {ValuesByCode: true},
	})
	if err != nil {
		t.Fatalf("DictionariesForModes(col_small): %v", err)
	}
	decodedBlocks := indexedDictionaryBlocksDecoded.Load() - beforeBlocks
	decompressedRawBytes := indexedDictionaryDecompressedRawBytes.Load() - beforeRawBytes
	if decodedBlocks != 1 {
		t.Fatalf("decodedBlocks=%d want 1", decodedBlocks)
	}
	if smallEntry.codec != CompressionNone && decompressedRawBytes != int64(smallEntry.rawLen) {
		t.Fatalf("decompressedRawBytes=%d want %d", decompressedRawBytes, smallEntry.rawLen)
	}
	reduction := 1.0 - float64(smallEntry.rawLen)/float64(v1Sec.RawBytes)
	if reduction <= 0.95 {
		t.Fatalf("decompressed byte reduction=%.4f want >0.95 (v2=%d vs v1=%d)", reduction, smallEntry.rawLen, v1Sec.RawBytes)
	}
	if len(got.ValuesByCode) != 1 || len(got.ValuesByCode["col_small"]) != 32 || got.ValuesByCode["col_small"][15] != "sm_0015" {
		t.Fatalf("unexpected decoded col_small: %+v", got.ValuesByCode)
	}

	// Black-box proof: corrupt ALL 29 wide column payloads in a copy of v2Img.
	// Requesting ONLY col_small must still succeed; requesting any wide column must fail closed!
	corruptImg := v2Img
	corruptImg.Bytes = append([]byte(nil), v2Img.Bytes...)
	v2Sec := i4PerColDictSection(t, corruptImg)
	for _, entry := range table {
		if entry.name == "col_small" {
			continue
		}
		start := v2Sec.Offset + entry.offset
		for p := 0; p < min(entry.compressedLen, 32); p++ {
			corruptImg.Bytes[start+p] ^= 0xa5
		}
	}
	gotCorruptSafe, err := corruptImg.DictionariesForModes(map[string]DictionaryDecodeMode{
		"col_small": {Forward: true, ValuesByCode: true},
	})
	if err != nil {
		t.Fatalf("requesting uncorrupted col_small failed despite 29 other columns being unrequested: %v", err)
	}
	if gotCorruptSafe.ValuesByCode["col_small"][0] != "sm_0000" {
		t.Fatalf("corruptSafe col_small[0]=%q want sm_0000", gotCorruptSafe.ValuesByCode["col_small"][0])
	}
	if vals, err := corruptImg.DictionaryValuesAtCodes(map[string]int64{"col_small": 9}); err != nil || vals["col_small"] != "sm_0009" {
		t.Fatalf("DictionaryValuesAtCodes(col_small) failed on unrequested-corrupt image: vals=%+v err=%v", vals, err)
	}
	if entries, found, err := corruptImg.DictionaryEntriesForColumn("col_small"); err != nil || !found || len(entries) != 32 {
		t.Fatalf("DictionaryEntriesForColumn(col_small) failed on unrequested-corrupt image: len=%d found=%v err=%v", len(entries), found, err)
	}
	if _, err := corruptImg.DictionariesForModes(map[string]DictionaryDecodeMode{
		"col_wide_00": {ValuesByCode: true},
	}); err == nil {
		t.Fatal("expected corrupted col_wide_00 to fail closed when requested")
	}
}

func TestI4PerColDictPersistAndReopenFromDisk(t *testing.T) {
	part, dicts := i4PerColDictBuildWidePart(t, 6, 128, 120, 16)
	dicts["extra_sparse"] = map[string]int64{"alpha": 7, "beta": 42, "gamma": 1001}
	dicts["extra_empty"] = map[string]int64{}

	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:              dicts,
		SectionCompression:        CompressionZSTD,
		PerColumnDictionaryBlocks: true,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	tcs1Bytes, _, err := EncodeTCS1ColumnPartImage(img)
	if err != nil {
		t.Fatalf("EncodeTCS1ColumnPartImage: %v", err)
	}

	dir := t.TempDir()
	rawPath := filepath.Join(dir, "part_v2.tcim")
	tcs1Path := filepath.Join(dir, "part_v2.tcs1")

	writeAndSync := func(path string, data []byte) {
		t.Helper()
		f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatalf("open %s: %v", path, err)
		}
		if _, err := f.Write(data); err != nil {
			_ = f.Close()
			t.Fatalf("write %s: %v", path, err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatalf("sync %s: %v", path, err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("close %s: %v", path, err)
		}
	}
	writeAndSync(rawPath, img.Bytes)
	writeAndSync(tcs1Path, tcs1Bytes)

	// Reopen raw TCIM image from disk.
	reopenedRaw, err := os.ReadFile(rawPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", rawPath, err)
	}
	parsedRaw, err := ParseColumnPartImage(reopenedRaw)
	if err != nil {
		t.Fatalf("ParseColumnPartImage(reopened): %v", err)
	}
	if _, err := ColumnPartFromImage(parsedRaw); err != nil {
		t.Fatalf("ColumnPartFromImage(reopened): %v", err)
	}
	if _, err := CertifyColumnPartLayoutContractFromImage(parsedRaw); err != nil {
		t.Fatalf("CertifyColumnPartLayoutContractFromImage(reopened): %v", err)
	}

	// Reopen persisted TCS1 container from disk and verify selective decoding.
	reopenedTCS1, err := os.ReadFile(tcs1Path)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", tcs1Path, err)
	}
	reopenedImg, _, err := DecodeTCS1ColumnPartImage(reopenedTCS1)
	if err != nil {
		t.Fatalf("DecodeTCS1ColumnPartImage(reopened): %v", err)
	}

	beforeBlocks := indexedDictionaryBlocksDecoded.Load()
	gotSel, err := reopenedImg.DictionariesForModes(map[string]DictionaryDecodeMode{
		"col_small":    {Forward: true, ValuesByCode: true},
		"extra_sparse": {Forward: true, Reverse: true},
	})
	if err != nil {
		t.Fatalf("DictionariesForModes(reopened): %v", err)
	}
	if decodedBlocks := indexedDictionaryBlocksDecoded.Load() - beforeBlocks; decodedBlocks != 2 {
		t.Fatalf("reopened selective decode touched %d blocks, want 2", decodedBlocks)
	}
	if !reflect.DeepEqual(gotSel.Forward["col_small"], dicts["col_small"]) {
		t.Fatalf("reopened col_small forward mismatch")
	}
	if gotSel.ValuesByCode["col_small"][5] != "sm_0005" {
		t.Fatalf("reopened col_small[5]=%q want sm_0005", gotSel.ValuesByCode["col_small"][5])
	}
	if !reflect.DeepEqual(gotSel.Forward["extra_sparse"], dicts["extra_sparse"]) || gotSel.Reverse["extra_sparse"][42] != "beta" {
		t.Fatalf("reopened extra_sparse mismatch: fwd=%+v rev=%+v", gotSel.Forward["extra_sparse"], gotSel.Reverse["extra_sparse"])
	}
	vals, err := reopenedImg.DictionaryValuesAtCodes(map[string]int64{"col_small": 3, "extra_sparse": 1001})
	if err != nil || vals["col_small"] != "sm_0003" || vals["extra_sparse"] != "gamma" {
		t.Fatalf("reopened DictionaryValuesAtCodes=%+v err=%v", vals, err)
	}

	// Simulated crash truncation on disk must fail closed on reopen.
	truncPath := filepath.Join(dir, "part_v2_truncated.tcs1")
	writeAndSync(truncPath, tcs1Bytes[:len(tcs1Bytes)-17])
	truncBytes, err := os.ReadFile(truncPath)
	if err != nil {
		t.Fatalf("ReadFile(truncated): %v", err)
	}
	if _, _, err := DecodeTCS1ColumnPartImage(truncBytes); err == nil {
		t.Fatal("expected truncated persisted TCS1 file to fail closed on reopen")
	}
}

func TestI4PerColDictQueryReadyBaseConstruction(t *testing.T) {
	part, dicts := i4PerColDictBuildWidePart(t, 4, 32, 80, 12)
	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:              dicts,
		SectionCompression:        CompressionZSTD,
		PerColumnDictionaryBlocks: true,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	id := QueryReadyBaseIdentity{Generation: 1, SchemaHash: sha256.Sum256([]byte("i4-percol-dict-qrgd"))}
	input := QueryReadyBasePartInput{SourceGeneration: 1, Image: img}

	built, err := BuildQueryReadyBaseGeneration(id, []QueryReadyBasePartInput{input})
	if err != nil {
		t.Fatalf("BuildQueryReadyBaseGeneration: %v", err)
	}
	if _, err := OpenQueryReadyBaseGeneration(built.Bytes, id); err != nil {
		t.Fatalf("OpenQueryReadyBaseGeneration: %v", err)
	}

	planner, err := NewQueryReadyBaseStreamingPlanner(id, 1)
	if err != nil {
		t.Fatalf("NewQueryReadyBaseStreamingPlanner: %v", err)
	}
	if err := planner.Add(input); err != nil {
		t.Fatalf("planner.Add: %v", err)
	}
	plan, err := planner.Finish()
	if err != nil {
		t.Fatalf("planner.Finish: %v", err)
	}
	streamed, err := plan.Emit(func(int) (QueryReadyBasePartInput, error) { return input, nil })
	if err != nil {
		t.Fatalf("plan.Emit: %v", err)
	}
	if _, err := OpenQueryReadyBaseGeneration(streamed.Bytes, id); err != nil {
		t.Fatalf("OpenQueryReadyBaseGeneration(streamed): %v", err)
	}
}

func TestI4PerColDictCorruptionFailsClosed(t *testing.T) {
	part, dicts := i4PerColDictBuildWidePart(t, 2, 32, 80, 8)
	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:              dicts,
		SectionCompression:        CompressionZSTD,
		PerColumnDictionaryBlocks: true,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	sec := i4PerColDictSection(t, img)
	validPayload := append([]byte(nil), img.sectionBytes(sec)...)
	lowCard, err := img.lowCardinalityColumnCardinalities()
	if err != nil {
		t.Fatalf("lowCardinalityColumnCardinalities: %v", err)
	}
	table := i4PerColDictParseTable(t, img)

	decodeWithPayload := func(payload []byte, modes map[string]DictionaryDecodeMode) error {
		s := sec
		s.Length = len(payload)
		s.RawBytes = len(payload)
		_, err := DecodeDictionarySectionForModes(s, payload, modes, lowCard)
		return err
	}

	t.Run("bad_magic", func(t *testing.T) {
		p := append([]byte(nil), validPayload...)
		p[0] ^= 0xff
		if err := decodeWithPayload(p, nil); err == nil || !strings.Contains(err.Error(), "invalid dense dictionary magic") {
			t.Fatalf("err=%v want invalid dense dictionary magic", err)
		}
	})

	t.Run("unsupported_version", func(t *testing.T) {
		p := append([]byte(nil), validPayload...)
		binary.LittleEndian.PutUint16(p[4:6], 3)
		if err := decodeWithPayload(p, nil); err == nil || !strings.Contains(err.Error(), "unsupported dense dictionary version") {
			t.Fatalf("err=%v want unsupported dense dictionary version", err)
		}
	})

	t.Run("nonzero_reserved", func(t *testing.T) {
		p := append([]byte(nil), validPayload...)
		binary.LittleEndian.PutUint16(p[6:8], 1)
		if err := decodeWithPayload(p, nil); err == nil || !strings.Contains(err.Error(), "reserved") {
			t.Fatalf("err=%v want reserved error", err)
		}
	})

	t.Run("truncated_header", func(t *testing.T) {
		if err := decodeWithPayload(validPayload[:10], nil); err == nil {
			t.Fatal("expected truncated header error")
		}
	})

	t.Run("trailing_section_bytes", func(t *testing.T) {
		p := append(append([]byte(nil), validPayload...), 0x00)
		if err := decodeWithPayload(p, nil); err == nil || !strings.Contains(err.Error(), "trailing section bytes") {
			t.Fatalf("err=%v want trailing section bytes", err)
		}
	})

	// Helper to locate entry 0's fixed fields in validPayload:
	// header=12, nameLen=4, name=len(table[0].name)
	entry0FixedOff := dictionaryIndexedHeaderBytes + 4 + len(table[0].name)

	t.Run("unsupported_flags", func(t *testing.T) {
		p := append([]byte(nil), validPayload...)
		binary.LittleEndian.PutUint16(p[entry0FixedOff+4:entry0FixedOff+6], 0x0002)
		if err := decodeWithPayload(p, nil); err == nil || !strings.Contains(err.Error(), "unsupported flags") {
			t.Fatalf("err=%v want unsupported flags", err)
		}
	})

	t.Run("unsupported_codec", func(t *testing.T) {
		p := append([]byte(nil), validPayload...)
		binary.LittleEndian.PutUint16(p[entry0FixedOff+6:entry0FixedOff+8], 99)
		if err := decodeWithPayload(p, nil); err == nil || !strings.Contains(err.Error(), "unsupported") {
			t.Fatalf("err=%v want unsupported compression", err)
		}
	})

	t.Run("codec_high_bits_nonzero", func(t *testing.T) {
		for _, badCodec := range []uint16{256, 256 | uint16(CompressionZSTD)} {
			p := append([]byte(nil), validPayload...)
			binary.LittleEndian.PutUint16(p[entry0FixedOff+6:entry0FixedOff+8], badCodec)
			if err := decodeWithPayload(p, nil); err == nil || !strings.Contains(err.Error(), "unsupported") {
				t.Fatalf("badCodec=%d err=%v want unsupported compression", badCodec, err)
			}
		}
	})

	t.Run("non_contiguous_offset", func(t *testing.T) {
		p := append([]byte(nil), validPayload...)
		badOff := uint64(table[0].offset + 1)
		binary.LittleEndian.PutUint64(p[entry0FixedOff+8:entry0FixedOff+16], badOff)
		if err := decodeWithPayload(p, nil); err == nil || !strings.Contains(err.Error(), "offset") {
			t.Fatalf("err=%v want offset error", err)
		}
	})

	t.Run("compressed_len_out_of_bounds", func(t *testing.T) {
		p := append([]byte(nil), validPayload...)
		binary.LittleEndian.PutUint64(p[entry0FixedOff+16:entry0FixedOff+24], uint64(len(p)+100))
		if err := decodeWithPayload(p, nil); err == nil || !strings.Contains(err.Error(), "exceeds section bytes") {
			t.Fatalf("err=%v want exceeds section bytes", err)
		}
	})

	t.Run("raw_len_exceeds_max", func(t *testing.T) {
		p := append([]byte(nil), validPayload...)
		binary.LittleEndian.PutUint64(p[entry0FixedOff+24:entry0FixedOff+32], uint64(maxCompressedDictionarySectionRawBytes+1))
		if err := decodeWithPayload(p, nil); err == nil || !strings.Contains(err.Error(), "exceeds max") {
			t.Fatalf("err=%v want exceeds max", err)
		}
	})

	t.Run("cardinality_mismatch_detected_even_when_unrequested", func(t *testing.T) {
		p := append([]byte(nil), validPayload...)
		// Reduce entryCount of entry 0 by 1 (still fits rawLen, mismatches lowCard).
		binary.LittleEndian.PutUint32(p[entry0FixedOff:entry0FixedOff+4], uint32(table[0].entryCount-1))
		if err := decodeWithPayload(p, map[string]DictionaryDecodeMode{}); err == nil || !strings.Contains(err.Error(), "does not match cardinality") {
			t.Fatalf("err=%v want cardinality mismatch", err)
		}
	})

	t.Run("wrong_raw_len_on_compressed_block", func(t *testing.T) {
		p := append([]byte(nil), validPayload...)
		// Find first compressed entry.
		off := dictionaryIndexedHeaderBytes
		foundComp := false
		for _, entry := range table {
			fixed := off + 4 + len(entry.name)
			if entry.codec != CompressionNone {
				binary.LittleEndian.PutUint64(p[fixed+24:fixed+32], uint64(entry.rawLen+1))
				err := decodeWithPayload(p, map[string]DictionaryDecodeMode{entry.name: {ValuesByCode: true}})
				if err == nil {
					t.Fatalf("expected rawLen mismatch error for compressed column %s", entry.name)
				}
				foundComp = true
				break
			}
			off = fixed + 32
		}
		if !foundComp {
			t.Fatalf("expected at least one compressed column block")
		}
	})
}

func TestI4PerColDictSelect1Of30SpeedupAndDecompressReduction(t *testing.T) {
	part, dicts := i4PerColDictBuildWidePart(t, 29, 2048, 220, 32)
	v1Img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:              dicts,
		SectionCompression:        CompressionZSTD,
		PerColumnDictionaryBlocks: false,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage(v1): %v", err)
	}
	v2Img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:              dicts,
		SectionCompression:        CompressionZSTD,
		PerColumnDictionaryBlocks: true,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage(v2): %v", err)
	}

	modes := map[string]DictionaryDecodeMode{
		"col_small": {ValuesByCode: true},
	}
	// Warmup.
	v1Out, err := v1Img.DictionariesForModes(modes)
	if err != nil {
		t.Fatalf("v1 warmup: %v", err)
	}
	v2Out, err := v2Img.DictionariesForModes(modes)
	if err != nil {
		t.Fatalf("v2 warmup: %v", err)
	}
	if !reflect.DeepEqual(v1Out.ValuesByCode["col_small"], v2Out.ValuesByCode["col_small"]) {
		t.Fatalf("v1 vs v2 decoded values mismatch")
	}

	const iters = 15
	startV1 := time.Now()
	for i := 0; i < iters; i++ {
		if _, err := v1Img.DictionariesForModes(modes); err != nil {
			t.Fatalf("v1 iter %d: %v", i, err)
		}
	}
	durV1 := time.Since(startV1)

	startV2 := time.Now()
	for i := 0; i < iters; i++ {
		if _, err := v2Img.DictionariesForModes(modes); err != nil {
			t.Fatalf("v2 iter %d: %v", i, err)
		}
	}
	durV2 := time.Since(startV2)

	speedup := float64(durV1) / float64(max(durV2, 1))
	t.Logf("1-of-30 selective dictionary decode: v1=%v v2=%v speedup=%.2fx", durV1/iters, durV2/iters, speedup)
	if speedup < 10.0 {
		t.Fatalf("speedup=%.2fx want >=10.0x (v1=%v v2=%v)", speedup, durV1/iters, durV2/iters)
	}
}

func BenchmarkI4PerColDictSelect1Of30(b *testing.B) {
	part, dicts := i4PerColDictBuildWidePart(b, 29, 2048, 220, 32)
	v1Img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:              dicts,
		SectionCompression:        CompressionZSTD,
		PerColumnDictionaryBlocks: false,
	})
	if err != nil {
		b.Fatalf("BuildColumnPartImage(v1): %v", err)
	}
	v2Img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:              dicts,
		SectionCompression:        CompressionZSTD,
		PerColumnDictionaryBlocks: true,
	})
	if err != nil {
		b.Fatalf("BuildColumnPartImage(v2): %v", err)
	}
	modes := map[string]DictionaryDecodeMode{
		"col_small": {ValuesByCode: true},
	}

	b.Run("V1Monolithic", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := v1Img.DictionariesForModes(modes); err != nil {
				b.Fatalf("v1: %v", err)
			}
		}
	})

	b.Run("V2PerColumnIndexed", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := v2Img.DictionariesForModes(modes); err != nil {
				b.Fatalf("v2: %v", err)
			}
		}
	})
}

func TestI4PerColDictSectionByteAccounting(t *testing.T) {
	part, dicts := i4PerColDictBuildWidePart(t, 2, 256, 128, 16)

	findDictSection := func(t *testing.T, img ColumnPartImage) ColumnPartImageSectionByteAccounting {
		t.Helper()
		for _, sec := range img.SectionByteAccounting() {
			if sec.Kind == ColumnPartImageSectionDictionaries {
				return sec
			}
		}
		t.Fatalf("missing dictionaries section in SectionByteAccounting()")
		return ColumnPartImageSectionByteAccounting{}
	}

	t.Run("snappy", func(t *testing.T) {
		img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
			Dictionaries:              dicts,
			SectionCompression:        CompressionSnappy,
			PerColumnDictionaryBlocks: true,
		})
		if err != nil {
			t.Fatalf("BuildColumnPartImage(snappy): %v", err)
		}
		sec := findDictSection(t, img)
		if sec.Compression != CompressionSnappy {
			t.Fatalf("v2 snappy dict section compression=%s want snappy", sec.Compression)
		}
		if sec.StoredBytes <= 0 || sec.RawBytes <= sec.StoredBytes {
			t.Fatalf("v2 snappy dict section bytes stored=%d raw=%d want raw > stored > 0", sec.StoredBytes, sec.RawBytes)
		}

		// Header-only image (Bytes=nil) must fall back safely without panicking.
		headerOnly := img
		headerOnly.Bytes = nil
		hSec := findDictSection(t, headerOnly)
		if hSec.Compression != CompressionNone || hSec.RawBytes != hSec.StoredBytes {
			t.Fatalf("header-only fallback=%+v want none with raw==stored", hSec)
		}
	})

	t.Run("none", func(t *testing.T) {
		img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
			Dictionaries:              dicts,
			SectionCompression:        CompressionNone,
			PerColumnDictionaryBlocks: true,
		})
		if err != nil {
			t.Fatalf("BuildColumnPartImage(none): %v", err)
		}
		sec := findDictSection(t, img)
		if sec.Compression != CompressionNone {
			t.Fatalf("v2 none dict section compression=%s want none", sec.Compression)
		}
		if sec.StoredBytes <= 0 || sec.RawBytes != sec.StoredBytes {
			t.Fatalf("v2 none dict section bytes stored=%d raw=%d want raw == stored > 0", sec.StoredBytes, sec.RawBytes)
		}
	})
}
