package typedcolumn

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestZstdRingCapacityBounds(t *testing.T) {
	if got := cap(zstdEncoderRing); got < 8 || got > 64 {
		t.Fatalf("cap(zstdEncoderRing)=%d want in [8, 64]", got)
	}
	if got := cap(zstdDecoderRing); got < 8 || got > 64 {
		t.Fatalf("cap(zstdDecoderRing)=%d want in [8, 64]", got)
	}
	if cap(zstdEncoderRing) != zstdRingCapacity() || cap(zstdDecoderRing) != zstdRingCapacity() {
		t.Fatalf("ring caps encoder=%d decoder=%d want %d", cap(zstdEncoderRing), cap(zstdDecoderRing), zstdRingCapacity())
	}
}

func TestDeltaSIMDPrefixSumAndDiffEquivalence(t *testing.T) {
	sizes := []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 15, 16, 17, 127, 128, 129, 255, 256, 257, 1024, 8192}
	rng := rand.New(rand.NewSource(6456))

	for _, n := range sizes {
		t.Run(fmt.Sprintf("n=%d", n), func(t *testing.T) {
			src := make([]int64, n)
			for i := range src {
				switch i % 7 {
				case 0:
					src[i] = math.MaxInt64 - int64(i)
				case 1:
					src[i] = math.MinInt64 + int64(i)
				default:
					src[i] = int64(rng.Uint64())
				}
			}

			// diff order 1
			gotD1 := make([]int64, n)
			wantD1 := make([]int64, n)
			diffInt64Order1(gotD1, src)
			diffInt64Order1Generic(wantD1, src)
			if !slices.Equal(gotD1, wantD1) {
				t.Fatalf("diffInt64Order1 mismatch for n=%d", n)
			}

			// prefix sum order 1 reverses diff order 1
			gotP1 := append([]int64(nil), gotD1...)
			wantP1 := append([]int64(nil), wantD1...)
			prefixSumInt64Order1(gotP1)
			prefixSumInt64Order1Generic(wantP1)
			if !slices.Equal(gotP1, wantP1) {
				t.Fatalf("prefixSumInt64Order1 mismatch vs generic for n=%d", n)
			}
			if !slices.Equal(gotP1, src) {
				t.Fatalf("prefixSumInt64Order1(diffInt64Order1(src)) != src for n=%d", n)
			}

			// diff order 2
			gotD2 := make([]int64, n)
			wantD2 := make([]int64, n)
			diffInt64Order2(gotD2, src)
			diffInt64Order2Generic(wantD2, src)
			if !slices.Equal(gotD2, wantD2) {
				t.Fatalf("diffInt64Order2 mismatch for n=%d", n)
			}

			// prefix sum order 2 reverses diff order 2
			gotP2 := append([]int64(nil), gotD2...)
			wantP2 := append([]int64(nil), wantD2...)
			prefixSumInt64Order2(gotP2)
			prefixSumInt64Order2Generic(wantP2)
			if !slices.Equal(gotP2, wantP2) {
				t.Fatalf("prefixSumInt64Order2 mismatch vs generic for n=%d", n)
			}
			if !slices.Equal(gotP2, src) {
				t.Fatalf("prefixSumInt64Order2(diffInt64Order2(src)) != src for n=%d", n)
			}
		})
	}
}

func TestDeltaBitpackRoundTripAllBitWidths(t *testing.T) {
	for bw := 0; bw <= 64; bw++ {
		t.Run(fmt.Sprintf("bw=%d", bw), func(t *testing.T) {
			const nDeltas = 128
			values := make([]int64, 1+nDeltas)
			values[0] = -123456789
			var maxOffset uint64
			switch bw {
			case 0:
				maxOffset = 0
			case 64:
				maxOffset = math.MaxUint64
			default:
				maxOffset = (uint64(1) << uint(bw)) - 1
			}
			minDelta := int64(-17)
			if bw == 64 {
				minDelta = math.MinInt64
			}
			cur := values[0]
			for i := 0; i < nDeltas; i++ {
				var offset uint64
				switch {
				case bw == 0:
					offset = 0
				case i == 0:
					offset = 0
				case i == 1:
					offset = maxOffset
				default:
					offset = (uint64(i*2654435761) ^ uint64(i<<13)) & maxOffset
				}
				delta := minDelta + int64(offset)
				cur += delta
				values[i+1] = cur
			}

			builder := NewGranuleBuilder(Config{Encoding: EncodingDeltaBitpack, Compression: CompressionNone})
			g, err := builder.BuildInt64(values)
			if err != nil {
				t.Fatalf("BuildInt64: %v", err)
			}
			if len(g.Payload) < deltaBitpackHeaderBytes+deltaBitpackBlockHeaderBytes {
				t.Fatalf("payload too short: %d", len(g.Payload))
			}
			if g.Payload[0] != deltaBitpackVersion {
				t.Fatalf("version=%d want %d", g.Payload[0], deltaBitpackVersion)
			}
			if gotBW := g.Payload[deltaBitpackHeaderBytes]; int(gotBW) != bw {
				t.Fatalf("encoded bitWidth=%d want %d", gotBW, bw)
			}
			wantLen := deltaBitpackHeaderBytes + deltaBitpackBlockHeaderBytes + (nDeltas*bw+7)/8
			if len(g.Payload) != wantLen {
				t.Fatalf("payload len=%d want %d", len(g.Payload), wantLen)
			}

			var reader GranuleReader
			got, err := reader.DecodeInt64(g)
			if err != nil {
				t.Fatalf("DecodeInt64: %v", err)
			}
			if !slices.Equal(got, values) {
				t.Fatalf("DecodeInt64 mismatch for bw=%d", bw)
			}

			cursor, err := reader.Int64Cursor(g)
			if err != nil {
				t.Fatalf("Int64Cursor: %v", err)
			}
			for i, want := range values {
				v, err := cursor.Next()
				if err != nil {
					t.Fatalf("cursor.Next[%d]: %v", i, err)
				}
				if v != want {
					t.Fatalf("cursor.Next[%d]=%d want %d", i, v, want)
				}
			}
			if err := cursor.Finish(); err != nil {
				t.Fatalf("cursor.Finish: %v", err)
			}
		})
	}
}

func TestDeltaBitpackRowCountsAndEdgeValues(t *testing.T) {
	rowCounts := []int{1, 2, 3, 7, 8, 9, 127, 128, 129, 255, 256, 257, 8192}
	for _, rows := range rowCounts {
		t.Run(fmt.Sprintf("rows=%d", rows), func(t *testing.T) {
			cases := []struct {
				name   string
				values []int64
			}{
				{
					name: "constant",
					values: func() []int64 {
						v := make([]int64, rows)
						for i := range v {
							v[i] = 42
						}
						return v
					}(),
				},
				{
					name: "constant_stride",
					values: func() []int64 {
						v := make([]int64, rows)
						for i := range v {
							v[i] = 1000 + int64(i)*-7
						}
						return v
					}(),
				},
				{
					name: "wraparound_extremes",
					values: func() []int64 {
						v := make([]int64, rows)
						for i := range v {
							switch i % 4 {
							case 0:
								v[i] = math.MaxInt64
							case 1:
								v[i] = math.MinInt64
							case 2:
								v[i] = math.MaxInt64 - 1
							default:
								v[i] = math.MinInt64 + 1
							}
						}
						return v
					}(),
				},
				{
					name: "mixed_jitter",
					values: func() []int64 {
						v := make([]int64, rows)
						cur := int64(1_700_000_000_000)
						for i := range v {
							cur += int64((i*37)%251) - 100
							v[i] = cur
						}
						return v
					}(),
				},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					for _, comp := range []Compression{CompressionNone, CompressionLZ4, CompressionZSTD} {
						builder := NewGranuleBuilder(Config{Encoding: EncodingDeltaBitpack, Compression: comp})
						g, err := builder.BuildInt64(tc.values)
						if err != nil {
							t.Fatalf("BuildInt64(%s): %v", comp, err)
						}
						if g.RawBytes > maxGranuleRawPayloadBytes(EncodingDeltaBitpack, rows) {
							t.Fatalf("RawBytes=%d exceeds max=%d", g.RawBytes, maxGranuleRawPayloadBytes(EncodingDeltaBitpack, rows))
						}
						var reader GranuleReader
						got, err := reader.DecodeInt64(g)
						if err != nil {
							t.Fatalf("DecodeInt64(%s): %v", comp, err)
						}
						if !slices.Equal(got, tc.values) {
							t.Fatalf("DecodeInt64(%s) mismatch", comp)
						}
						cursor, err := reader.Int64Cursor(g)
						if err != nil {
							t.Fatalf("Int64Cursor(%s): %v", comp, err)
						}
						for i, want := range tc.values {
							v, err := cursor.Next()
							if err != nil {
								t.Fatalf("cursor.Next[%d]: %v", i, err)
							}
							if v != want {
								t.Fatalf("cursor.Next[%d]=%d want %d", i, v, want)
							}
						}
						if err := cursor.Finish(); err != nil {
							t.Fatalf("cursor.Finish: %v", err)
						}
						if tc.name != "wraparound_extremes" {
							wantSum := int64(0)
							for _, v := range tc.values {
								wantSum += v
							}
							cnt, sum, err := reader.CountSumInt64(g)
							if err != nil {
								t.Fatalf("CountSumInt64: %v", err)
							}
							if cnt != rows || sum != wantSum {
								t.Fatalf("CountSumInt64=%d/%d want %d/%d", cnt, sum, rows, wantSum)
							}
						}
					}
				})
			}
		})
	}
}

func TestDeltaBitpackCorruptAndTruncatedFailClosed(t *testing.T) {
	// 4 rows => 3 deltas; deltas = [0, 5, 1] => minDelta=0, maxDelta=5 => bitWidth=3
	// totalBits = 3*3 = 9 => 2 payload bytes, top 7 bits of last byte are padding.
	baseValues := []int64{100, 100, 105, 106}
	builder := NewGranuleBuilder(Config{Encoding: EncodingDeltaBitpack, Compression: CompressionNone})
	base, err := builder.BuildInt64(baseValues)
	if err != nil {
		t.Fatalf("BuildInt64: %v", err)
	}
	basePayload := append([]byte(nil), base.Payload...)

	makeGranule := func(rows int, payload []byte) EncodedGranule {
		g := base
		g.Rows = rows
		g.RawBytes = len(payload)
		g.StoredBytes = len(payload)
		g.Payload = payload
		g.PayloadRef.Length = len(payload)
		g.CodecReport.RawBytes = len(payload)
		g.CodecReport.StoredBytes = len(payload)
		return g
	}

	cases := []struct {
		name string
		g    EncodedGranule
	}{
		{
			name: "truncated_header",
			g:    makeGranule(1, basePayload[:8]),
		},
		{
			name: "invalid_version_zero",
			g: func() EncodedGranule {
				p := append([]byte(nil), basePayload...)
				p[0] = 0
				return makeGranule(len(baseValues), p)
			}(),
		},
		{
			name: "invalid_version_two",
			g: func() EncodedGranule {
				p := append([]byte(nil), basePayload...)
				p[0] = 2
				return makeGranule(len(baseValues), p)
			}(),
		},
		{
			name: "truncated_block_header",
			g:    makeGranule(len(baseValues), basePayload[:deltaBitpackHeaderBytes+4]),
		},
		{
			name: "invalid_bitwidth_65",
			g: func() EncodedGranule {
				p := append([]byte(nil), basePayload...)
				p[deltaBitpackHeaderBytes] = 65
				return makeGranule(len(baseValues), p)
			}(),
		},
		{
			name: "invalid_bitwidth_255",
			g: func() EncodedGranule {
				p := append([]byte(nil), basePayload...)
				p[deltaBitpackHeaderBytes] = 255
				return makeGranule(len(baseValues), p)
			}(),
		},
		{
			name: "truncated_block_payload",
			g:    makeGranule(len(baseValues), basePayload[:len(basePayload)-1]),
		},
		{
			name: "nonzero_trailing_pad_bits",
			g: func() EncodedGranule {
				p := append([]byte(nil), basePayload...)
				p[len(p)-1] |= 0x80 // high pad bit must be zero
				return makeGranule(len(baseValues), p)
			}(),
		},
		{
			name: "trailing_bytes_multi_row",
			g: func() EncodedGranule {
				p := append(append([]byte(nil), basePayload...), 0x00)
				return makeGranule(len(baseValues), p)
			}(),
		},
		{
			name: "trailing_bytes_single_row",
			g: func() EncodedGranule {
				p := make([]byte, deltaBitpackHeaderBytes+1)
				p[0] = deltaBitpackVersion
				binary.LittleEndian.PutUint64(p[1:9], 7)
				return makeGranule(1, p)
			}(),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var reader GranuleReader
			if _, err := reader.DecodeInt64(tc.g); err == nil {
				t.Fatalf("DecodeInt64(%s) err=nil want failure", tc.name)
			}
			if _, _, err := reader.CountSumInt64(tc.g); err == nil {
				t.Fatalf("CountSumInt64(%s) err=nil want failure", tc.name)
			}
			cursor, err := reader.Int64Cursor(tc.g)
			if err == nil {
				var cursorErr error
				for i := 0; i < tc.g.Rows; i++ {
					if _, err := cursor.Next(); err != nil {
						cursorErr = err
						break
					}
				}
				if cursorErr == nil {
					cursorErr = cursor.Finish()
				}
				if cursorErr == nil {
					t.Fatalf("Int64Cursor(%s) succeeded, want failure", tc.name)
				}
			}
		})
	}
}

func TestDeltaVarintAndDoubleDeltaRefactoredEdgeCases(t *testing.T) {
	values := []int64{
		math.MinInt64, math.MaxInt64, math.MinInt64, 0,
		1, 2, 3, 1000, -50000, 1 << 40, -(1 << 50), 42, 42, 42,
	}
	for _, enc := range []Encoding{EncodingDeltaVarint, EncodingDoubleDeltaVarint} {
		t.Run(enc.String(), func(t *testing.T) {
			builder := NewGranuleBuilder(Config{Encoding: enc, Compression: CompressionNone})
			g, err := builder.BuildInt64(values)
			if err != nil {
				t.Fatalf("BuildInt64: %v", err)
			}
			var reader GranuleReader
			got, err := reader.DecodeInt64(g)
			if err != nil {
				t.Fatalf("DecodeInt64: %v", err)
			}
			if !slices.Equal(got, values) {
				t.Fatalf("DecodeInt64 mismatch:\ngot =%v\nwant=%v", got, values)
			}

			// Corrupt trailing byte must fail closed.
			bad := cloneTypedColumnGranule(g)
			bad.Payload = append(bad.Payload, 0)
			bad.RawBytes = len(bad.Payload)
			bad.StoredBytes = len(bad.Payload)
			bad.PayloadRef.Length = len(bad.Payload)
			if _, err := reader.DecodeInt64(bad); err == nil {
				t.Fatalf("DecodeInt64 with trailing byte err=nil want failure")
			}

			// Truncated multi-byte varint must fail closed.
			trunc := cloneTypedColumnGranule(g)
			trunc.Payload = append([]byte(nil), g.Payload[:len(g.Payload)-1]...)
			trunc.Payload[len(trunc.Payload)-1] = 0x80 // unterminated varint
			trunc.RawBytes = len(trunc.Payload)
			trunc.StoredBytes = len(trunc.Payload)
			trunc.PayloadRef.Length = len(trunc.Payload)
			if _, err := reader.DecodeInt64(trunc); err == nil {
				t.Fatalf("DecodeInt64 with malformed varint err=nil want failure")
			}
		})
	}
}

func BenchmarkDeltaCodecs(b *testing.B) {
	const rows = 8192
	datasets := []struct {
		name   string
		values []int64
	}{
		{
			name: "monotonic_timestamps",
			values: func() []int64 {
				v := make([]int64, rows)
				cur := int64(1_700_000_000_000)
				for i := range v {
					cur += 1000 + int64((i*17)%64)
					v[i] = cur
				}
				return v
			}(),
		},
		{
			name: "constant_stride",
			values: func() []int64 {
				v := make([]int64, rows)
				for i := range v {
					v[i] = 1_000_000 + int64(i)*16
				}
				return v
			}(),
		},
		{
			name: "jitter_deltas",
			values: func() []int64 {
				v := make([]int64, rows)
				cur := int64(500_000)
				for i := range v {
					cur += int64((i*73)%257) - 128
					v[i] = cur
				}
				return v
			}(),
		},
	}

	encodings := []Encoding{EncodingDeltaVarint, EncodingDoubleDeltaVarint, EncodingDeltaBitpack}
	for _, ds := range datasets {
		for _, enc := range encodings {
			b.Run(ds.name+"/"+enc.String()+"/encode", func(b *testing.B) {
				builder := NewGranuleBuilder(Config{Encoding: enc, Compression: CompressionNone})
				g, err := builder.BuildInt64(ds.values)
				if err != nil {
					b.Fatalf("BuildInt64: %v", err)
				}
				b.ReportAllocs()
				b.SetBytes(int64(len(ds.values) * 8))
				b.ResetTimer()
				var sink int
				for i := 0; i < b.N; i++ {
					g, err = builder.BuildInt64(ds.values)
					if err != nil {
						b.Fatalf("BuildInt64: %v", err)
					}
					sink += g.StoredBytes
				}
				b.ReportMetric(float64(g.StoredBytes), "stored_B/op")
				typedColumnCodecBenchmarkSink += uint64(sink)
			})
			b.Run(ds.name+"/"+enc.String()+"/decode", func(b *testing.B) {
				builder := NewGranuleBuilder(Config{Encoding: enc, Compression: CompressionNone})
				g, err := builder.BuildInt64(ds.values)
				if err != nil {
					b.Fatalf("BuildInt64: %v", err)
				}
				g = cloneTypedColumnGranule(g)
				var reader GranuleReader
				got, err := reader.DecodeInt64(g)
				if err != nil {
					b.Fatalf("DecodeInt64: %v", err)
				}
				if !slices.Equal(got, ds.values) {
					b.Fatalf("round-trip mismatch")
				}
				b.ReportAllocs()
				b.SetBytes(int64(len(ds.values) * 8))
				b.ResetTimer()
				var sum int64
				for i := 0; i < b.N; i++ {
					got, err = reader.DecodeInt64(g)
					if err != nil {
						b.Fatalf("DecodeInt64: %v", err)
					}
					sum += got[0] + got[len(got)-1]
				}
				b.ReportMetric(float64(g.StoredBytes), "stored_B/op")
				typedColumnCodecBenchmarkSink += uint64(sum)
			})
		}
	}
}

func TestBuildNullableInt64AllNullAndAllDefaultDeltaEncodings(t *testing.T) {
	const rows = 32
	allNulls := make([]bool, rows)
	allDefaults := make([]bool, rows)
	zeros := make([]int64, rows)
	for i := range rows {
		allNulls[i] = true
		allDefaults[i] = true
	}
	if empty, err := encodeInt64Payload(nil, nil, EncodingDeltaBitpack); err != nil || len(empty) != 0 {
		t.Fatalf("encodeInt64Payload(empty, delta_bitpack) = (%d, %v), want (0, nil)", len(empty), err)
	}
	for _, enc := range []Encoding{EncodingDeltaVarint, EncodingDoubleDeltaVarint} {
		t.Run(enc.String(), func(t *testing.T) {
			builder := NewGranuleBuilder(Config{Encoding: enc, Compression: CompressionNone})
			var reader GranuleReader

			// All-null granule filters out all values -> encodeInt64Payload receives empty slice.
			gNull, err := builder.BuildNullableInt64(zeros, allNulls, nil, 0)
			if err != nil {
				t.Fatalf("BuildNullableInt64(all-null): %v", err)
			}
			vals, nulls, _, err := reader.DecodeNullableInt64(gNull)
			if err != nil {
				t.Fatalf("DecodeNullableInt64(all-null): %v", err)
			}
			if len(vals) != rows || len(nulls) != rows {
				t.Fatalf("all-null lengths vals=%d nulls=%d want %d", len(vals), len(nulls), rows)
			}
			for i := range rows {
				if !nulls[i] {
					t.Fatalf("all-null row %d null=false", i)
				}
			}

			// All-default granule also filters out all values.
			const defVal = int64(77)
			gDef, err := builder.BuildNullableInt64(zeros, nil, allDefaults, defVal)
			if err != nil {
				t.Fatalf("BuildNullableInt64(all-default): %v", err)
			}
			vals, nulls, defaults, err := reader.DecodeNullableInt64(gDef)
			if err != nil {
				t.Fatalf("DecodeNullableInt64(all-default): %v", err)
			}
			for i := range rows {
				if nulls[i] || !defaults[i] || vals[i] != defVal {
					t.Fatalf("all-default row %d got=(%d,null=%v,def=%v) want=(%d,false,true)", i, vals[i], nulls[i], defaults[i], defVal)
				}
			}
		})
	}
}

func TestDeltaBitpackPersistedPartImageReopen(t *testing.T) {
	const rows = 1024
	ids := make([]int64, rows)
	ts := make([]int64, rows)
	for i := range rows {
		ids[i] = int64(i + 1)
		ts[i] = 1_700_000_000 + int64(i)*10 + int64(i%7)
	}
	part, err := BuildColumnPart(6456, Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaBitpack, Compression: CompressionNone, CompressionSet: true},
			{Name: "ts", Type: ColumnTypeInt64, Encoding: EncodingDeltaBitpack, Compression: CompressionZSTD, CompressionSet: true},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 256},
		Compression:       ColumnCompressionPolicy{Default: CompressionNone},
	}, Batch{
		Rows: rows,
		Columns: map[string][]int64{
			"id": ids,
			"ts": ts,
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	image, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		LayoutLogicalTypes: map[string]string{"id": "int64", "ts": "int64"},
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	encoded, _, err := EncodeTCS1ColumnPartImage(image)
	if err != nil {
		t.Fatalf("EncodeTCS1ColumnPartImage: %v", err)
	}
	partPath := filepath.Join(t.TempDir(), "part-delta-bitpack.tcs1")
	if err := os.WriteFile(partPath, encoded, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	// Reopen from persisted TCS1 bytes and verify descriptor, stats, and full payload reconstruction.
	rawBytes, err := os.ReadFile(partPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	reopenedImage, _, err := DecodeTCS1ColumnPartImage(rawBytes)
	if err != nil {
		t.Fatalf("DecodeTCS1ColumnPartImage: %v", err)
	}
	reopenedPart, err := ColumnPartFromImage(reopenedImage)
	if err != nil {
		t.Fatalf("ColumnPartFromImage: %v", err)
	}

	for colName, want := range map[string][]int64{"id": ids, "ts": ts} {
		col := reopenedPart.Columns[colName]
		if col.Definition.Encoding != EncodingDeltaBitpack {
			t.Fatalf("%s reopened encoding=%s want %s", colName, col.Definition.Encoding, EncodingDeltaBitpack)
		}
		if len(col.Blocks) != 4 {
			t.Fatalf("%s blocks=%d want 4", colName, len(col.Blocks))
		}
		var reader GranuleReader
		var gotAll []int64
		for bi, blk := range col.Blocks {
			if blk.Descriptor.Encoding != EncodingDeltaBitpack {
				t.Fatalf("%s block[%d] descriptor encoding=%s want %s", colName, bi, blk.Descriptor.Encoding, EncodingDeltaBitpack)
			}
			if !blk.Granule.HasMinMax {
				t.Fatalf("%s block[%d] missing min/max stats after reopen", colName, bi)
			}
			vals, err := reader.DecodeInt64(blk.Granule)
			if err != nil {
				t.Fatalf("%s block[%d] DecodeInt64: %v", colName, bi, err)
			}
			gotAll = append(gotAll, vals...)
		}
		if !slices.Equal(gotAll, want) {
			t.Fatalf("%s reopened values mismatch", colName)
		}
	}
}
