package collections

import (
	"context"
	"encoding/binary"
	"fmt"
	"strings"
	"sync"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

func i4bDictV2BuildPartImage(
	t *testing.T,
	dicts map[string]map[string]int64,
	comp typedcolumn.Compression,
	perColumn bool,
) typedcolumn.ColumnPartImage {
	t.Helper()
	const rows = 8
	defs := make([]typedcolumn.ColumnDefinition, 0, len(dicts)+1)
	defs = append(defs, typedcolumn.ColumnDefinition{
		Name: "id",
		Type: typedcolumn.ColumnTypeInt64,
	})
	rowCols := make(map[string][]int64, len(dicts)+1)
	ids := make([]int64, rows)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	rowCols["id"] = ids
	for name, d := range dicts {
		defs = append(defs, typedcolumn.ColumnDefinition{
			Name:     name,
			Type:     typedcolumn.ColumnTypeLowCardinalityCode,
			Encoding: typedcolumn.EncodingLowCardinalityUint32,
		})
		vals := make([]int64, rows)
		var firstCode int64
		for _, c := range d {
			firstCode = c
			break
		}
		for i := range vals {
			vals[i] = firstCode
		}
		rowCols[name] = vals
	}
	part, err := typedcolumn.BuildColumnPart(1, typedcolumn.Options{
		Columns:           defs,
		LogicalPrimaryKey: typedcolumn.LogicalPrimaryKey{Columns: []string{"id"}},
	}, typedcolumn.Batch{
		Columns: rowCols,
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	img, err := typedcolumn.BuildColumnPartImage(part, typedcolumn.ColumnPartImageOptions{
		Dictionaries:                    dicts,
		DictionarySectionCompression:    comp,
		DictionarySectionCompressionSet: true,
		PerColumnDictionaryBlocks:       perColumn,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage(%s, perColumn=%v): %v", comp, perColumn, err)
	}
	return img
}

func i4bDictV2FindSection(t *testing.T, img typedcolumn.ColumnPartImage) typedcolumn.ColumnPartImageSection {
	t.Helper()
	for _, s := range img.Sections {
		if s.Kind == typedcolumn.ColumnPartImageSectionDictionaries {
			return s
		}
	}
	t.Fatalf("missing dictionaries section")
	return typedcolumn.ColumnPartImageSection{}
}

func i4bDictV2CorruptColumnBlock(t *testing.T, dictSection []byte, targetName string) []byte {
	t.Helper()
	out := append([]byte(nil), dictSection...)
	if len(out) < 12 {
		t.Fatalf("dictionary section too short: %d", len(out))
	}
	if magic := binary.LittleEndian.Uint32(out[0:4]); magic != columnMetaDictDenseMagic {
		t.Fatalf("magic=0x%x want 0x%x", magic, columnMetaDictDenseMagic)
	}
	if ver := binary.LittleEndian.Uint16(out[4:6]); ver != columnMetaDictIndexedVersion {
		t.Fatalf("version=%d want 2", ver)
	}
	count := binary.LittleEndian.Uint32(out[8:12])
	off := 12
	for i := uint32(0); i < count; i++ {
		nameLen := int(binary.LittleEndian.Uint32(out[off : off+4]))
		off += 4
		name := string(out[off : off+nameLen])
		off += nameLen
		blockOff := int(binary.LittleEndian.Uint64(out[off+8 : off+16]))
		compLen := int(binary.LittleEndian.Uint64(out[off+16 : off+24]))
		off += 32
		if name == targetName {
			if compLen == 0 {
				t.Fatalf("target column %q has empty block", targetName)
			}
			for k := 0; k < compLen; k++ {
				out[blockOff+k] ^= 0xff
			}
			return out
		}
	}
	t.Fatalf("target column %q not found in v2 index table", targetName)
	return nil
}

func TestI4bDictV2ExtractColumnPartStringDictMinMax(t *testing.T) {
	longVal := strings.Repeat("z", 40<<10)
	denseDicts := map[string]map[string]int64{
		"BrowserCountry": {"ru": 0, "us": 1, "de": 2},
		"EventDate": {
			"2013-07-15": 0,
			"2013-07-01": 1,
			"2013-07-31": 2,
			"2013-07-09": 3,
		},
		"EmptyAndUTF8": {
			"β-beta":   0,
			"":         1,
			"α-alpha":  2,
			"🚀-rocket": 3,
			"ASCII":    4,
		},
		"HugeStr": {
			"a-small": 0,
			longVal:   1,
			"m-mid":   2,
		},
		"URL": func() map[string]int64 {
			m := make(map[string]int64, 512)
			for i := 0; i < 512; i++ {
				m[fmt.Sprintf("https://example.com/path/%05d/%s", i, strings.Repeat("x", 80))] = int64(i)
			}
			return m
		}(),
	}
	mixedDicts := map[string]map[string]int64{
		"DenseCol": {
			"delta": 0,
			"alpha": 1,
			"omega": 2,
		},
		"SparseCol": {
			"2013-07-15": 10,
			"2013-07-02": 20,
			"2013-07-29": 30,
		},
		"URL": func() map[string]int64 {
			m := make(map[string]int64, 256)
			for i := 0; i < 256; i++ {
				m[fmt.Sprintf("https://sparse.example/%04d/%s", i, strings.Repeat("s", 64))] = int64(i*2 + 1)
			}
			return m
		}(),
	}

	codecs := []typedcolumn.Compression{
		typedcolumn.CompressionNone,
		typedcolumn.CompressionSnappy,
		typedcolumn.CompressionLZ4,
		typedcolumn.CompressionZSTD,
		typedcolumn.CompressionMinLZ,
	}

	var ws columnMetaWorkerScratch
	defer ws.close()

	for _, comp := range codecs {
		t.Run("dense_"+comp.String(), func(t *testing.T) {
			img := i4bDictV2BuildPartImage(t, denseDicts, comp, true)
			sec := i4bDictV2FindSection(t, img)
			if sec.Encoding != typedcolumn.EncodingDictionaryDense {
				t.Fatalf("encoding=%s want dictionary_dense", sec.Encoding)
			}
			if sec.Compression != typedcolumn.CompressionNone {
				t.Fatalf("outer compression=%s want none", sec.Compression)
			}
			secBytes := img.Bytes[sec.Offset : sec.Offset+sec.Length]
			if ver := binary.LittleEndian.Uint16(secBytes[4:6]); ver != 2 {
				t.Fatalf("version=%d want 2", ver)
			}

			wantIdx := map[string]int{
				"EventDate":    0,
				"EmptyAndUTF8": 1,
				"HugeStr":      2,
			}
			out := make([]columnMetaStringMinMax, 3)
			if err := extractColumnPartStringDictMinMax(img, img.Bytes, wantIdx, out, &ws); err != nil {
				t.Fatalf("extractColumnPartStringDictMinMax: %v", err)
			}
			if !out[0].found || !out[0].hasValue || out[0].minStr != "2013-07-01" || out[0].maxStr != "2013-07-31" {
				t.Fatalf("EventDate=%+v want [2013-07-01, 2013-07-31]", out[0])
			}
			if !out[1].found || !out[1].hasValue || out[1].minStr != "" || out[1].maxStr != "🚀-rocket" {
				t.Fatalf("EmptyAndUTF8=%+v want ['', '🚀-rocket']", out[1])
			}
			if !out[2].found || !out[2].hasValue || out[2].minStr != "a-small" || out[2].maxStr != longVal {
				t.Fatalf("HugeStr min=%q maxLen=%d want a-small/%d", out[2].minStr, len(out[2].maxStr), len(longVal))
			}

			// Verify nil scratch works safely.
			outNilWS := make([]columnMetaStringMinMax, 1)
			if err := extractColumnPartStringDictMinMax(img, img.Bytes, map[string]int{"BrowserCountry": 0}, outNilWS, nil); err != nil {
				t.Fatalf("extractColumnPartStringDictMinMax(nil ws): %v", err)
			}
			if outNilWS[0].minStr != "de" || outNilWS[0].maxStr != "us" {
				t.Fatalf("BrowserCountry=%+v want [de, us]", outNilWS[0])
			}
		})

		t.Run("mixed_sparse_"+comp.String(), func(t *testing.T) {
			img := i4bDictV2BuildPartImage(t, mixedDicts, comp, true)
			wantIdx := map[string]int{"DenseCol": 0, "SparseCol": 1}
			out := make([]columnMetaStringMinMax, 2)
			if err := extractColumnPartStringDictMinMax(img, img.Bytes, wantIdx, out, &ws); err != nil {
				t.Fatalf("extractColumnPartStringDictMinMax: %v", err)
			}
			if out[0].minStr != "alpha" || out[0].maxStr != "omega" {
				t.Fatalf("DenseCol=%+v want [alpha, omega]", out[0])
			}
			if out[1].minStr != "2013-07-02" || out[1].maxStr != "2013-07-29" {
				t.Fatalf("SparseCol=%+v want [2013-07-02, 2013-07-29]", out[1])
			}
		})
	}

	// Prove selective decompression: corrupting URL's compressed block does not
	// affect extracting EventDate, while requesting URL fails closed.
	t.Run("selective_decompress_skips_unrequested_block", func(t *testing.T) {
		img := i4bDictV2BuildPartImage(t, denseDicts, typedcolumn.CompressionZSTD, true)
		sec := i4bDictV2FindSection(t, img)
		rawCopy := append([]byte(nil), img.Bytes...)
		corruptedSec := i4bDictV2CorruptColumnBlock(t, rawCopy[sec.Offset:sec.Offset+sec.Length], "URL")
		copy(rawCopy[sec.Offset:sec.Offset+sec.Length], corruptedSec)

		out := make([]columnMetaStringMinMax, 1)
		if err := extractColumnPartStringDictMinMax(img, rawCopy, map[string]int{"EventDate": 0}, out, &ws); err != nil {
			t.Fatalf("extract EventDate with corrupted unrequested URL failed: %v", err)
		}
		if out[0].minStr != "2013-07-01" || out[0].maxStr != "2013-07-31" {
			t.Fatalf("EventDate=%+v want [2013-07-01, 2013-07-31]", out[0])
		}

		badOut := make([]columnMetaStringMinMax, 1)
		if err := extractColumnPartStringDictMinMax(img, rawCopy, map[string]int{"URL": 0}, badOut, &ws); err == nil {
			t.Fatalf("expected error requesting corrupted URL block")
		}
	})

	// Fail-closed validation checks on v2 header/table mutations.
	t.Run("fail_closed_validation", func(t *testing.T) {
		img := i4bDictV2BuildPartImage(t, denseDicts, typedcolumn.CompressionZSTD, true)
		sec := i4bDictV2FindSection(t, img)
		baseSec := append([]byte(nil), img.Bytes[sec.Offset:sec.Offset+sec.Length]...)

		// Mutate first entry's flags to set an unknown bit (bit 1).
		nameLen := int(binary.LittleEndian.Uint32(baseSec[12:16]))
		firstEntryMetaOff := 12 + 4 + nameLen

		badFlags := append([]byte(nil), baseSec...)
		binary.LittleEndian.PutUint16(badFlags[firstEntryMetaOff+4:firstEntryMetaOff+6], 0x0003)
		if err := scanColumnMetaDictBytes(badFlags, typedcolumn.EncodingDictionaryDense, map[string]int{"EventDate": 0}, make([]columnMetaStringMinMax, 1), &ws); err == nil {
			t.Fatalf("expected error for unknown v2 flags")
		}

		badCodec := append([]byte(nil), baseSec...)
		binary.LittleEndian.PutUint16(badCodec[firstEntryMetaOff+6:firstEntryMetaOff+8], 0x0100)
		if err := scanColumnMetaDictBytes(badCodec, typedcolumn.EncodingDictionaryDense, map[string]int{"EventDate": 0}, make([]columnMetaStringMinMax, 1), &ws); err == nil {
			t.Fatalf("expected error for out-of-range v2 codec u16")
		}

		trailing := append(append([]byte(nil), baseSec...), 0x42)
		if err := scanColumnMetaDictBytes(trailing, typedcolumn.EncodingDictionaryDense, map[string]int{"EventDate": 0}, make([]columnMetaStringMinMax, 1), &ws); err == nil {
			t.Fatalf("expected error for trailing section bytes")
		}
	})
}

func TestI4bDictV2PreparedStateDecode(t *testing.T) {
	dicts := map[string]map[string]int64{
		"DenseA": {
			"apple":  0,
			"banana": 1,
			"cherry": 2,
		},
		"SparseB": {
			"ten":    10,
			"twenty": 20,
		},
		"HeavyC": func() map[string]int64 {
			m := make(map[string]int64, 512)
			for i := 0; i < 512; i++ {
				m[fmt.Sprintf("payload-%04d-%s", i, strings.Repeat("p", 96))] = int64(i)
			}
			return m
		}(),
	}

	codecs := []typedcolumn.Compression{
		typedcolumn.CompressionNone,
		typedcolumn.CompressionSnappy,
		typedcolumn.CompressionLZ4,
		typedcolumn.CompressionZSTD,
		typedcolumn.CompressionMinLZ,
	}

	for _, comp := range codecs {
		t.Run(comp.String(), func(t *testing.T) {
			img := i4bDictV2BuildPartImage(t, dicts, comp, true)
			sec := i4bDictV2FindSection(t, img)
			rawSec := img.Bytes[sec.Offset : sec.Offset+sec.Length]

			modes := map[string]typedColumnPreparedDictionaryRequestMode{
				"DenseA":  {Forward: true, Reverse: true, ValuesByCode: true},
				"SparseB": {Forward: true, Reverse: true},
			}
			decoded, err := decodeTypedColumnPreparedDictionariesForModes(sec.Encoding, rawSec, modes)
			if err != nil {
				t.Fatalf("decodeTypedColumnPreparedDictionariesForModes: %v", err)
			}
			if _, ok := decoded.Forward["HeavyC"]; ok {
				t.Fatalf("unrequested HeavyC should not be decoded")
			}
			if got := decoded.Forward["DenseA"]["banana"]; got != 1 {
				t.Fatalf("DenseA[banana]=%d want 1", got)
			}
			if got := decoded.Reverse["DenseA"][2]; got != "cherry" {
				t.Fatalf("DenseA reverse[2]=%q want cherry", got)
			}
			if len(decoded.ValuesByCode["DenseA"]) != 3 || decoded.ValuesByCode["DenseA"][0] != "apple" {
				t.Fatalf("DenseA valuesByCode=%v want [apple banana cherry]", decoded.ValuesByCode["DenseA"])
			}
			if got := decoded.Forward["SparseB"]["twenty"]; got != 20 {
				t.Fatalf("SparseB[twenty]=%d want 20", got)
			}
			if got := decoded.Reverse["SparseB"][10]; got != "ten" {
				t.Fatalf("SparseB reverse[10]=%q want ten", got)
			}
		})
	}

	t.Run("selective_decode_skips_unrequested_block", func(t *testing.T) {
		img := i4bDictV2BuildPartImage(t, dicts, typedcolumn.CompressionZSTD, true)
		sec := i4bDictV2FindSection(t, img)
		corrupted := i4bDictV2CorruptColumnBlock(t, img.Bytes[sec.Offset:sec.Offset+sec.Length], "HeavyC")

		modes := map[string]typedColumnPreparedDictionaryRequestMode{
			"DenseA": {Forward: true, ValuesByCode: true},
		}
		decoded, err := decodeTypedColumnPreparedDictionariesForModes(sec.Encoding, corrupted, modes)
		if err != nil {
			t.Fatalf("selective decode with corrupted unrequested HeavyC failed: %v", err)
		}
		if got := decoded.Forward["DenseA"]["cherry"]; got != 2 {
			t.Fatalf("DenseA[cherry]=%d want 2", got)
		}

		badModes := map[string]typedColumnPreparedDictionaryRequestMode{
			"HeavyC": {Forward: true},
		}
		if _, err := decodeTypedColumnPreparedDictionariesForModes(sec.Encoding, corrupted, badModes); err == nil {
			t.Fatalf("expected error decoding corrupted HeavyC")
		}
	})
}

func TestI4bDictV2PublishedCollectionMultiColumnDefaultAndSelectiveDecompression(t *testing.T) {
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	db := openCollectionCommandWALDB(t, dir)
	closed := false
	defer func() {
		if !closed {
			_ = db.Close()
		}
	}()

	mgr := NewCollectionManager(db)

	// 1. Multi-column collection with 3 dictionary columns -> defaults to v2.
	multiCfg := testColumnStoreConfig(nil)
	multiCfg.Columns = []ColumnStoreColumn{
		{Name: "ts", Path: "ts", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "region", Path: "region", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "category", Path: "category", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	multiCfg.SortKey = nil
	multiCfg.AggregateMetadata = nil
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "events_v2_multi",
		Options: CollectionOptions{ColumnStore: multiCfg},
	}); err != nil {
		t.Fatalf("CreateCollection(multi): %v", err)
	}
	col, err := mgr.OpenCollection("events_v2_multi")
	if err != nil {
		t.Fatalf("OpenCollection(multi): %v", err)
	}

	const totalRows = 512
	ids := make([][]byte, totalRows)
	docs := make([][]byte, totalRows)
	urlPad := strings.Repeat("segment/", 16)
	regions := []string{"us-west", "eu-central", "ap-south", "us-east"}
	categories := []string{"click", "view", "purchase", "search"}
	for i := 0; i < totalRows; i++ {
		ids[i] = []byte(fmt.Sprintf("doc-%05d", i))
		docs[i] = []byte(fmt.Sprintf(
			`{"ts":%d,"region":%q,"category":%q,"url":"https://example.test/%05d/%s"}`,
			1000+i,
			regions[i%len(regions)],
			categories[i%len(categories)],
			i,
			urlPad,
		))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch(multi): %v", err)
	}

	// Inspect the published typed_column_part image directly on disk.
	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(context.Background(), columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepareColumnPhysicalScanSnapshotView: %v", err)
	}
	if len(view.TypedColumnPartRefs) == 0 {
		closeView()
		t.Fatalf("expected published typed_column_part refs")
	}
	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(db.ColumnAssetRootDir(), view.FullConfig.AssetManager.Namespace, ColumnAssetReadIntegrityVerify)
	if err != nil {
		closeView()
		t.Fatalf("newColumnPhysicalAssetReadCacheWithIntegrity: %v", err)
	}
	rawPartView, err := readCache.read(view.TypedColumnPartRefs[0].Ref, nil)
	rawPart := append([]byte(nil), rawPartView...)
	_ = readCache.close()
	closeView()
	if err != nil {
		t.Fatalf("read typed_column_part: %v", err)
	}

	img, err := typedcolumn.ParseColumnPartImage(rawPart)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}
	sec := i4bDictV2FindSection(t, img)
	if sec.Encoding != typedcolumn.EncodingDictionaryDense {
		t.Fatalf("published multi-col dict encoding=%s want dictionary_dense", sec.Encoding)
	}
	if sec.Compression != typedcolumn.CompressionNone {
		t.Fatalf("published multi-col dict outer compression=%s want none (v2)", sec.Compression)
	}
	secBytes := rawPart[sec.Offset : sec.Offset+sec.Length]
	if ver := binary.LittleEndian.Uint16(secBytes[4:6]); ver != 2 {
		t.Fatalf("published multi-col dict version=%d want 2", ver)
	}

	// Prove real published part decompresses ONLY the requested dictionary column:
	// corrupting `url`'s block still allows decoding `region` via DictionariesForModes.
	corruptedRaw := append([]byte(nil), rawPart...)
	copy(corruptedRaw[sec.Offset:sec.Offset+sec.Length], i4bDictV2CorruptColumnBlock(t, secBytes, "url"))
	corruptedImg, err := typedcolumn.ParseColumnPartImage(corruptedRaw)
	if err != nil {
		t.Fatalf("ParseColumnPartImage(corrupted): %v", err)
	}
	selDicts, err := corruptedImg.DictionariesForModes(map[string]typedcolumn.DictionaryDecodeMode{
		"region": {Forward: true, ValuesByCode: true},
	})
	if err != nil {
		t.Fatalf("DictionariesForModes(region) on published part failed: %v", err)
	}
	if len(selDicts.Forward["region"]) != len(regions) {
		t.Fatalf("region dict entries=%d want %d", len(selDicts.Forward["region"]), len(regions))
	}
	if _, err := corruptedImg.DictionariesForModes(map[string]typedcolumn.DictionaryDecodeMode{
		"url": {Forward: true},
	}); err == nil {
		t.Fatalf("expected error decoding corrupted url column")
	}

	// Verify QueryColumnMetadataAggregates MIN/MAX works concurrently under -race.
	specs := []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggMin, Column: "region"},
		{Op: ColumnMetadataAggMax, Column: "region"},
		{Op: ColumnMetadataAggMin, Column: "category"},
		{Op: ColumnMetadataAggMax, Column: "category"},
		{Op: ColumnMetadataAggCountStar},
	}
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, qErr := col.QueryColumnMetadataAggregates(context.Background(), specs)
			if qErr != nil {
				errCh <- qErr
				return
			}
			if res.Values[0].String != "ap-south" || res.Values[1].String != "us-west" {
				errCh <- fmt.Errorf("region min/max=(%q,%q) want (ap-south,us-west)", res.Values[0].String, res.Values[1].String)
				return
			}
			if res.Values[2].String != "click" || res.Values[3].String != "view" {
				errCh <- fmt.Errorf("category min/max=(%q,%q) want (click,view)", res.Values[2].String, res.Values[3].String)
				return
			}
			if res.Values[4].Int64 != totalRows {
				errCh <- fmt.Errorf("count(*)=%d want %d", res.Values[4].Int64, totalRows)
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for qErr := range errCh {
		t.Fatalf("concurrent QueryColumnMetadataAggregates: %v", qErr)
	}

	// 2. Single dictionary column collection -> stays v1 (not forced to v2).
	singleCfg := testColumnStoreConfig(nil)
	singleCfg.Columns = []ColumnStoreColumn{
		{Name: "ts", Path: "ts", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "region", Path: "region", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	singleCfg.SortKey = nil
	singleCfg.AggregateMetadata = nil
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "events_v1_single",
		Options: CollectionOptions{ColumnStore: singleCfg},
	}); err != nil {
		t.Fatalf("CreateCollection(single): %v", err)
	}
	singleCol, err := mgr.OpenCollection("events_v1_single")
	if err != nil {
		t.Fatalf("OpenCollection(single): %v", err)
	}
	singleDocs := make([][]byte, 64)
	for i := range singleDocs {
		singleDocs[i] = []byte(fmt.Sprintf(`{"ts":%d,"region":%q}`, i, regions[i%len(regions)]))
	}
	if _, err := singleCol.InsertBatch(ids[:64], singleDocs); err != nil {
		t.Fatalf("InsertBatch(single): %v", err)
	}
	sView, sClose, err := singleCol.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(context.Background(), columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("single prepareView: %v", err)
	}
	sRC, err := newColumnPhysicalAssetReadCacheWithIntegrity(db.ColumnAssetRootDir(), sView.FullConfig.AssetManager.Namespace, ColumnAssetReadIntegrityVerify)
	if err != nil {
		sClose()
		t.Fatalf("single readCache: %v", err)
	}
	sRawView, err := sRC.read(sView.TypedColumnPartRefs[0].Ref, nil)
	sRaw := append([]byte(nil), sRawView...)
	_ = sRC.close()
	sClose()
	if err != nil {
		t.Fatalf("single read: %v", err)
	}
	sImg, err := typedcolumn.ParseColumnPartImage(sRaw)
	if err != nil {
		t.Fatalf("single ParseColumnPartImage: %v", err)
	}
	sSec := i4bDictV2FindSection(t, sImg)
	if sSec.Encoding == typedcolumn.EncodingDictionaryDense && sSec.Compression == typedcolumn.CompressionNone {
		sSecBytes := sRaw[sSec.Offset : sSec.Offset+sSec.Length]
		if len(sSecBytes) >= 6 && binary.LittleEndian.Uint16(sSecBytes[4:6]) == 2 {
			t.Fatalf("single-dictionary-column part unexpectedly used v2 indexed format")
		}
	}

	// 3. Verify native read capacity preflight inspects v2 per-column raw_len
	// (strictly > stored compressed section length for compressible strings).
	v2RawBound, v2EntryCount, isV2, err := nativeTypedIndexedDictionarySectionBounds(rawPart, sec)
	if err != nil {
		t.Fatalf("nativeTypedIndexedDictionarySectionBounds: %v", err)
	}
	if !isV2 {
		t.Fatalf("expected isV2=true for published multi-column dictionary section")
	}
	if v2RawBound <= uint64(sec.Length) {
		t.Fatalf("v2RawBound=%d want > stored section length=%d for compressible dictionaries", v2RawBound, sec.Length)
	}
	if v2EntryCount < uint64(totalRows) {
		t.Fatalf("v2EntryCount=%d want >= %d", v2EntryCount, totalRows)
	}

	// 4. Close and reopen the database to verify persisted v2 dictionary layout
	// survives restart and serves dictionary-backed metadata and point queries.
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close before reopen: %v", err)
	}
	closed = true

	reopenedDB := openCollectionCommandWALDB(t, dir)
	defer func() { _ = reopenedDB.Close() }()
	reopenedMgr := NewCollectionManager(reopenedDB)
	reopenedCol, err := reopenedMgr.OpenCollection("events_v2_multi")
	if err != nil {
		t.Fatalf("OpenCollection(multi) after reopen: %v", err)
	}
	resAfterReopen, err := reopenedCol.QueryColumnMetadataAggregates(context.Background(), specs)
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates after reopen: %v", err)
	}
	if resAfterReopen.Values[0].String != "ap-south" || resAfterReopen.Values[1].String != "us-west" {
		t.Fatalf("reopened region min/max=(%q,%q) want (ap-south,us-west)", resAfterReopen.Values[0].String, resAfterReopen.Values[1].String)
	}
	if resAfterReopen.Values[2].String != "click" || resAfterReopen.Values[3].String != "view" {
		t.Fatalf("reopened category min/max=(%q,%q) want (click,view)", resAfterReopen.Values[2].String, resAfterReopen.Values[3].String)
	}
	if resAfterReopen.Values[4].Int64 != totalRows {
		t.Fatalf("reopened count(*)=%d want %d", resAfterReopen.Values[4].Int64, totalRows)
	}
	gotDoc, err := reopenedCol.Get(ids[totalRows-1])
	if err != nil {
		t.Fatalf("Get after reopen: %v", err)
	}
	if string(gotDoc) != string(docs[totalRows-1]) {
		t.Fatalf("Get after reopen=%s want %s", gotDoc, docs[totalRows-1])
	}
}
