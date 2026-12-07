package typedcolumn

import (
	"bytes"
	"fmt"
	"math"
	"testing"
)

func blueskyLoadBenchFixture(rows int) (Options, Batch, map[string]map[string]int64) {
	ids := make([]int64, rows)
	timeUS := make([]int64, rows)
	kindCode := make([]int64, rows)
	collectionCode := make([]int64, rows)
	didCode := make([]int64, rows)
	rkeyCode := make([]int64, rows)

	const didCard = 12000
	didDict := make(map[string]int64, didCard)
	rkeyDict := make(map[string]int64, rows)
	collectionDict := map[string]int64{
		"app.bsky.feed.post":    0,
		"app.bsky.feed.like":    1,
		"app.bsky.feed.repost":  2,
		"app.bsky.graph.follow": 3,
	}
	kindDict := map[string]int64{
		"commit":   0,
		"identity": 1,
		"account":  2,
	}

	for i := 0; i < rows; i++ {
		ids[i] = int64(i)
		timeUS[i] = 1730000000000000 + int64(i)*1000
		kindCode[i] = int64(i % 3)
		collectionCode[i] = int64(i % 4)
		did := i % didCard
		didCode[i] = int64(did)
		if _, ok := didDict[fmt.Sprintf("did:plc:bskyuser%08xabcdef", did)]; !ok {
			didDict[fmt.Sprintf("did:plc:bskyuser%08xabcdef", did)] = int64(did)
		}
		rkeyCode[i] = int64(i)
		rkeyDict[fmt.Sprintf("3lb%010x", i)] = int64(i)
	}

	opts := Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{Name: "time_us", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{Name: "kind", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Cardinality: uint32(len(kindDict))},
			{Name: "collection", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Cardinality: uint32(len(collectionDict))},
			{Name: "did", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Cardinality: uint32(len(didDict))},
			{Name: "rkey", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Cardinality: uint32(len(rkeyDict))},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: DefaultRowsPerGranule},
		Compression:       ColumnCompressionPolicy{Default: CompressionNone},
	}
	batch := Batch{
		Rows: rows,
		Columns: map[string][]int64{
			"id":         ids,
			"time_us":    timeUS,
			"kind":       kindCode,
			"collection": collectionCode,
			"did":        didCode,
			"rkey":       rkeyCode,
		},
	}
	dicts := map[string]map[string]int64{
		"kind":       kindDict,
		"collection": collectionDict,
		"did":        didDict,
		"rkey":       rkeyDict,
	}
	return opts, batch, dicts
}

func TestOmitContiguousLocatorMapParityAndLocate(t *testing.T) {
	opts, batch, dicts := blueskyLoadBenchFixture(4096)
	for i := range batch.Columns["id"] {
		batch.Columns["id"][i] += 100
	}

	partFull, err := BuildColumnPart(42, opts, batch)
	if err != nil {
		t.Fatalf("BuildColumnPart full: %v", err)
	}
	optsOmit := opts
	optsOmit.PartPolicy.OmitContiguousLocatorMap = true
	partOmit, err := BuildColumnPart(42, optsOmit, batch)
	if err != nil {
		t.Fatalf("BuildColumnPart omit: %v", err)
	}
	if partOmit.Locators != nil {
		t.Fatalf("expected nil Locators map when OmitContiguousLocatorMap=true, got len=%d", len(partOmit.Locators))
	}
	for _, id := range []int64{99, 100, 101, 100 + 2048, 100 + 4095, 100 + 4096} {
		wantLoc, wantOK := partFull.LocatePrimaryID(id)
		gotLoc, gotOK := partOmit.LocatePrimaryID(id)
		if gotOK != wantOK || gotLoc != wantLoc {
			t.Fatalf("LocatePrimaryID(%d) = (%+v, %v), want (%+v, %v)", id, gotLoc, gotOK, wantLoc, wantOK)
		}
	}

	imgFull, err := BuildColumnPartImage(partFull, ColumnPartImageOptions{Dictionaries: dicts})
	if err != nil {
		t.Fatalf("BuildColumnPartImage full: %v", err)
	}
	imgOmit, err := BuildColumnPartImage(partOmit, ColumnPartImageOptions{Dictionaries: dicts})
	if err != nil {
		t.Fatalf("BuildColumnPartImage omit: %v", err)
	}
	if !bytes.Equal(imgFull.Bytes, imgOmit.Bytes) {
		t.Fatalf("BuildColumnPartImage bytes mismatch: full=%d omit=%d", len(imgFull.Bytes), len(imgOmit.Bytes))
	}

	prepFull, err := PrepareColumnPartImage(partFull, ColumnPartImageOptions{Dictionaries: dicts})
	if err != nil {
		t.Fatalf("PrepareColumnPartImage full: %v", err)
	}
	prepOmit, err := PrepareColumnPartImage(partOmit, ColumnPartImageOptions{Dictionaries: dicts})
	if err != nil {
		t.Fatalf("PrepareColumnPartImage omit: %v", err)
	}
	finFull, err := prepFull.Finalize(99)
	if err != nil {
		t.Fatalf("Finalize full: %v", err)
	}
	finOmit, err := prepOmit.Finalize(99)
	if err != nil {
		t.Fatalf("Finalize omit: %v", err)
	}
	if !bytes.Equal(finFull.Bytes, finOmit.Bytes) {
		t.Fatalf("PrepareColumnPartImage+Finalize bytes mismatch: full=%d omit=%d", len(finFull.Bytes), len(finOmit.Bytes))
	}

	// Verify MaxInt64 upper-bound rejection still triggers when omitting locator map.
	batchMax := Batch{
		Rows: 2,
		Columns: map[string][]int64{
			"id": {math.MaxInt64 - 1, math.MaxInt64},
		},
	}
	optsMax := Options{
		SchemaVersion:     1,
		SchemaMode:        ColumnSchemaFixed,
		Columns:           []ColumnDefinition{{Name: "id", Type: ColumnTypeInt64}},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: DefaultRowsPerGranule, OmitContiguousLocatorMap: true},
	}
	if _, err := BuildColumnPart(1, optsMax, batchMax); err == nil {
		t.Fatal("expected error for math.MaxInt64 primary id with OmitContiguousLocatorMap")
	}
}

func TestDictionarySectionEncodingDenseAndSparseParity(t *testing.T) {
	cases := []struct {
		name  string
		dicts map[string]map[string]int64
	}{
		{
			name: "dense_with_empty_string",
			dicts: map[string]map[string]int64{
				"a": {"": 0, "alpha": 1, "beta": 2},
				"b": {"x": 0, "y": 1},
			},
		},
		{
			name: "sparse_non_contiguous",
			dicts: map[string]map[string]int64{
				"a": {"alpha": 2, "beta": 5},
			},
		},
		{
			name: "empty_column_dict",
			dicts: map[string]map[string]int64{
				"empty": {},
				"dense": {"k0": 0, "k1": 1},
			},
		},
	}
	opts := Options{
		SchemaVersion:     1,
		SchemaMode:        ColumnSchemaFixed,
		Columns:           []ColumnDefinition{{Name: "id", Type: ColumnTypeInt64}},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: DefaultRowsPerGranule, OmitContiguousLocatorMap: true},
	}
	part, err := BuildColumnPart(7, opts, Batch{Rows: 4, Columns: map[string][]int64{"id": {0, 1, 2, 3}}})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, comp := range []Compression{CompressionNone, CompressionSnappy} {
				img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
					Dictionaries:                    tc.dicts,
					DictionarySectionCompression:    comp,
					DictionarySectionCompressionSet: true,
				})
				if err != nil {
					t.Fatalf("BuildColumnPartImage(%s): %v", comp, err)
				}
				parsed, err := ParseColumnPartImage(img.Bytes)
				if err != nil {
					t.Fatalf("ParseColumnPartImage(%s): %v", comp, err)
				}
				gotDicts, err := parsed.Dictionaries()
				if err != nil {
					t.Fatalf("DecodeDictionaries(%s): %v", comp, err)
				}
				if len(gotDicts) != len(tc.dicts) {
					t.Fatalf("dict cols=%d want %d", len(gotDicts), len(tc.dicts))
				}
				for col, want := range tc.dicts {
					got := gotDicts[col]
					if len(got) != len(want) {
						t.Fatalf("col %s len=%d want %d", col, len(got), len(want))
					}
					for k, v := range want {
						if got[k] != v {
							t.Fatalf("col %s[%q]=%d want %d", col, k, got[k], v)
						}
					}
				}
			}
		})
	}
}

func BenchmarkBlueskyColumnPartBuild16k(b *testing.B) {
	opts, batch, _ := blueskyLoadBenchFixture(16384)
	b.Run("default", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			part, err := BuildColumnPart(uint64(i+1), opts, batch)
			if err != nil {
				b.Fatalf("BuildColumnPart: %v", err)
			}
			if part.Descriptor.RowCount != 16384 {
				b.Fatalf("rows=%d", part.Descriptor.RowCount)
			}
		}
	})
	b.Run("omit_contiguous_locator_map", func(b *testing.B) {
		optsOmit := opts
		optsOmit.PartPolicy.OmitContiguousLocatorMap = true
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			part, err := BuildColumnPart(uint64(i+1), optsOmit, batch)
			if err != nil {
				b.Fatalf("BuildColumnPart: %v", err)
			}
			if part.Descriptor.RowCount != 16384 {
				b.Fatalf("rows=%d", part.Descriptor.RowCount)
			}
		}
	})
}

func BenchmarkBlueskyColumnPartImageDictionaries16k(b *testing.B) {
	opts, batch, dicts := blueskyLoadBenchFixture(16384)
	opts.PartPolicy.OmitContiguousLocatorMap = true
	part, err := BuildColumnPart(1, opts, batch)
	if err != nil {
		b.Fatalf("BuildColumnPart: %v", err)
	}
	imgOpts := ColumnPartImageOptions{
		Dictionaries: dicts,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		img, err := BuildColumnPartImage(part, imgOpts)
		if err != nil {
			b.Fatalf("BuildColumnPartImage: %v", err)
		}
		if len(img.Bytes) == 0 {
			b.Fatal("empty image")
		}
	}
}
