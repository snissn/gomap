package typedcolumn

import (
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestEncodingPCOGranuleRoundTripAllTypes(t *testing.T) {
	const n = 2048
	rng := rand.New(rand.NewSource(6459))

	i64 := make([]int64, n)
	u64 := make([]uint64, n)
	i32 := make([]int32, n)
	u32 := make([]uint32, n)
	f64 := make([]float64, n)
	f32 := make([]float32, n)

	ts := int64(1700000000000)
	for i := 0; i < n; i++ {
		ts += 1000 + int64(rng.Intn(11)-5)
		i64[i] = ts
		u64[i] = uint64(i)*100 + uint64(rng.Intn(5))
		i32[i] = int32(i*10 - 10000)
		u32[i] = uint32(rng.Intn(500)) * 60
		f64[i] = float64(rng.Intn(20000)-10000) * 0.01
		f32[i] = float32(rng.Intn(10000)-5000) * 0.01
	}
	f64[0] = math.Copysign(0, -1)
	f64[1] = math.Float64frombits(0x7FF8000012345678)
	f32[0] = float32(math.Copysign(0, -1))
	f32[1] = math.Float32frombits(0x7FC01234)

	for _, comp := range []Compression{CompressionNone, CompressionLZ4, CompressionZSTD} {
		t.Run(comp.String(), func(t *testing.T) {
			builder := NewGranuleBuilder(Config{Encoding: EncodingPCO, Compression: comp})
			var reader GranuleReader

			// int64 + cursor + CountSumInt64
			gI64, err := builder.BuildInt64(i64)
			if err != nil {
				t.Fatalf("BuildInt64: %v", err)
			}
			if gI64.Encoding != EncodingPCO {
				t.Fatalf("gI64 encoding=%s want %s", gI64.Encoding, EncodingPCO)
			}
			gotI64, err := reader.DecodeInt64(gI64)
			if err != nil {
				t.Fatalf("DecodeInt64: %v", err)
			}
			var wantSum int64
			for i := range i64 {
				if gotI64[i] != i64[i] {
					t.Fatalf("int64[%d]=%d want=%d", i, gotI64[i], i64[i])
				}
				wantSum += i64[i]
			}
			cur, err := reader.Int64Cursor(gI64)
			if err != nil {
				t.Fatalf("Int64Cursor: %v", err)
			}
			for i := range i64 {
				v, err := cur.Next()
				if err != nil {
					t.Fatalf("cursor.Next[%d]: %v", i, err)
				}
				if v != i64[i] {
					t.Fatalf("cursor[%d]=%d want=%d", i, v, i64[i])
				}
			}
			if err := cur.Finish(); err != nil {
				t.Fatalf("cursor.Finish: %v", err)
			}
			cnt, sum, err := reader.CountSumInt64(gI64)
			if err != nil {
				t.Fatalf("CountSumInt64: %v", err)
			}
			if cnt != n || sum != wantSum {
				t.Fatalf("CountSumInt64=(%d,%d) want=(%d,%d)", cnt, sum, n, wantSum)
			}

			// uint64
			builder.Reset(Config{Encoding: EncodingPCO, Compression: comp})
			gU64, err := builder.BuildUint64(u64)
			if err != nil {
				t.Fatalf("BuildUint64: %v", err)
			}
			gotU64, err := reader.DecodeUint64(gU64)
			if err != nil {
				t.Fatalf("DecodeUint64: %v", err)
			}
			for i := range u64 {
				if gotU64[i] != u64[i] {
					t.Fatalf("uint64[%d]=%d want=%d", i, gotU64[i], u64[i])
				}
			}

			// int32
			builder.Reset(Config{Encoding: EncodingPCO, Compression: comp})
			gI32, err := builder.BuildInt32(i32)
			if err != nil {
				t.Fatalf("BuildInt32: %v", err)
			}
			gotI32, err := reader.DecodeInt32(gI32)
			if err != nil {
				t.Fatalf("DecodeInt32: %v", err)
			}
			for i := range i32 {
				if gotI32[i] != i32[i] {
					t.Fatalf("int32[%d]=%d want=%d", i, gotI32[i], i32[i])
				}
			}

			// uint32
			builder.Reset(Config{Encoding: EncodingPCO, Compression: comp})
			gU32, err := builder.BuildUint32(u32)
			if err != nil {
				t.Fatalf("BuildUint32: %v", err)
			}
			gotU32, err := reader.DecodeUint32(gU32)
			if err != nil {
				t.Fatalf("DecodeUint32: %v", err)
			}
			for i := range u32 {
				if gotU32[i] != u32[i] {
					t.Fatalf("uint32[%d]=%d want=%d", i, gotU32[i], u32[i])
				}
			}

			// float64
			builder.Reset(Config{Encoding: EncodingPCO, Compression: comp})
			gF64, err := builder.BuildFloat64(f64)
			if err != nil {
				t.Fatalf("BuildFloat64: %v", err)
			}
			gotF64, err := reader.DecodeFloat64(gF64)
			if err != nil {
				t.Fatalf("DecodeFloat64: %v", err)
			}
			for i := range f64 {
				if math.Float64bits(gotF64[i]) != math.Float64bits(f64[i]) {
					t.Fatalf("float64[%d]=%016x want=%016x", i, math.Float64bits(gotF64[i]), math.Float64bits(f64[i]))
				}
			}

			// float32
			builder.Reset(Config{Encoding: EncodingPCO, Compression: comp})
			gF32, err := builder.BuildFloat32(f32)
			if err != nil {
				t.Fatalf("BuildFloat32: %v", err)
			}
			gotF32, err := reader.DecodeFloat32(gF32)
			if err != nil {
				t.Fatalf("DecodeFloat32: %v", err)
			}
			for i := range f32 {
				if math.Float32bits(gotF32[i]) != math.Float32bits(f32[i]) {
					t.Fatalf("float32[%d]=%08x want=%08x", i, math.Float32bits(gotF32[i]), math.Float32bits(f32[i]))
				}
			}
		})
	}
}

func TestEncodingPCOPartImageRoundTripAndReopen(t *testing.T) {
	const n = 1024
	rng := rand.New(rand.NewSource(645901))

	ids := make([]int64, n)
	i64 := make([]int64, n)
	u64 := make([]uint64, n)
	i32 := make([]int32, n)
	u32 := make([]uint32, n)
	f64 := make([]float64, n)
	f32 := make([]float32, n)

	for i := 0; i < n; i++ {
		ids[i] = int64(i + 1)
		i64[i] = 1700000000000 + int64(i)*1000
		u64[i] = uint64(i) * 100
		i32[i] = int32(i*5 - 2500)
		u32[i] = uint32(i) * 60
		f64[i] = float64(rng.Intn(10000)) * 0.01
		f32[i] = float32(rng.Intn(10000)) * 0.01
	}
	f64[0] = math.Copysign(0, -1)
	f64[1] = math.Float64frombits(0x7FF8000000000099)
	f32[0] = float32(math.Copysign(0, -1))
	f32[1] = math.Float32frombits(0x7FC00099)

	part, err := BuildColumnPart(6459, Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone, CompressionSet: true},
			{Name: "ts", Type: ColumnTypeInt64, Encoding: EncodingPCO, Compression: CompressionNone, CompressionSet: true},
			{Name: "u64", Type: ColumnTypeUint64, Encoding: EncodingPCO, Compression: CompressionNone, CompressionSet: true},
			{Name: "i32", Type: ColumnTypeInt32, Encoding: EncodingPCO, Compression: CompressionNone, CompressionSet: true},
			{Name: "u32", Type: ColumnTypeUint32, Encoding: EncodingPCO, Compression: CompressionNone, CompressionSet: true},
			{Name: "f64", Type: ColumnTypeFloat64, Encoding: EncodingPCO, Compression: CompressionNone, CompressionSet: true},
			{Name: "f32", Type: ColumnTypeFloat32, Encoding: EncodingPCO, Compression: CompressionNone, CompressionSet: true},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 256},
		Compression:       ColumnCompressionPolicy{Default: CompressionNone},
	}, Batch{
		Rows:           n,
		Columns:        map[string][]int64{"id": ids, "ts": i64},
		Uint64Columns:  map[string][]uint64{"u64": u64},
		Int32Columns:   map[string][]int32{"i32": i32},
		Uint32Columns:  map[string][]uint32{"u32": u32},
		Float64Columns: map[string][]float64{"f64": f64},
		Float32Columns: map[string][]float32{"f32": f32},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}

	image, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		LayoutLogicalTypes: map[string]string{
			"id":  "int64",
			"ts":  "int64",
			"u64": "uint64",
			"i32": "int32",
			"u32": "uint32",
			"f64": "double",
			"f32": "float32",
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}

	reopened, err := ParseColumnPartImage(image.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}
	reconstructed, err := ColumnPartFromImage(reopened)
	if err != nil {
		t.Fatalf("ColumnPartFromImage: %v", err)
	}

	var reader GranuleReader
	checkBlocks := func(col string) []ColumnBlock {
		c, ok := reconstructed.Columns[col]
		if !ok {
			t.Fatalf("missing column %s", col)
		}
		if c.Definition.Encoding != EncodingPCO {
			t.Fatalf("column %s encoding=%s want %s", col, c.Definition.Encoding, EncodingPCO)
		}
		return c.Blocks
	}

	row := 0
	for _, blk := range checkBlocks("ts") {
		got, err := reader.DecodeInt64(blk.Granule)
		if err != nil {
			t.Fatalf("DecodeInt64 ts: %v", err)
		}
		for _, v := range got {
			if v != i64[row] {
				t.Fatalf("ts[%d]=%d want=%d", row, v, i64[row])
			}
			row++
		}
	}
	if row != n {
		t.Fatalf("ts rows=%d want=%d", row, n)
	}

	row = 0
	for _, blk := range checkBlocks("f64") {
		got, err := reader.DecodeFloat64(blk.Granule)
		if err != nil {
			t.Fatalf("DecodeFloat64 f64: %v", err)
		}
		for _, v := range got {
			if math.Float64bits(v) != math.Float64bits(f64[row]) {
				t.Fatalf("f64[%d]=%016x want=%016x", row, math.Float64bits(v), math.Float64bits(f64[row]))
			}
			row++
		}
	}

	row = 0
	for _, blk := range checkBlocks("f32") {
		got, err := reader.DecodeFloat32(blk.Granule)
		if err != nil {
			t.Fatalf("DecodeFloat32 f32: %v", err)
		}
		for _, v := range got {
			if math.Float32bits(v) != math.Float32bits(f32[row]) {
				t.Fatalf("f32[%d]=%08x want=%08x", row, math.Float32bits(v), math.Float32bits(f32[row]))
			}
			row++
		}
	}

	row = 0
	for _, blk := range checkBlocks("i32") {
		got, err := reader.DecodeInt32(blk.Granule)
		if err != nil {
			t.Fatalf("DecodeInt32 i32: %v", err)
		}
		for _, v := range got {
			if v != i32[row] {
				t.Fatalf("i32[%d]=%d want=%d", row, v, i32[row])
			}
			row++
		}
	}

	row = 0
	for _, blk := range checkBlocks("u32") {
		got, err := reader.DecodeUint32(blk.Granule)
		if err != nil {
			t.Fatalf("DecodeUint32 u32: %v", err)
		}
		for _, v := range got {
			if v != u32[row] {
				t.Fatalf("u32[%d]=%d want=%d", row, v, u32[row])
			}
			row++
		}
	}

	row = 0
	for _, blk := range checkBlocks("u64") {
		got, err := reader.DecodeUint64(blk.Granule)
		if err != nil {
			t.Fatalf("DecodeUint64 u64: %v", err)
		}
		for _, v := range got {
			if v != u64[row] {
				t.Fatalf("u64[%d]=%d want=%d", row, v, u64[row])
			}
			row++
		}
	}
}

func TestEncodingPCOCorruptionFailClosed(t *testing.T) {
	builder := NewGranuleBuilder(Config{Encoding: EncodingPCO, Compression: CompressionNone})
	vals := make([]float64, 128)
	for i := range vals {
		vals[i] = float64(i) * 0.01
	}
	g, err := builder.BuildFloat64(vals)
	if err != nil {
		t.Fatalf("BuildFloat64: %v", err)
	}
	payload := append([]byte(nil), g.Payload...)

	var reader GranuleReader

	// Corrupt version byte.
	badVer := g
	badVer.Payload = append([]byte(nil), payload...)
	badVer.Payload[0] ^= 0xFF
	if _, err := reader.DecodeFloat64(badVer); err == nil {
		t.Fatal("expected error on corrupt PCO version")
	}

	// Truncated payload.
	trunc := g
	trunc.Payload = payload[:len(payload)-1]
	trunc.RawBytes = len(trunc.Payload)
	trunc.StoredBytes = len(trunc.Payload)
	trunc.PayloadRef.Length = len(trunc.Payload)
	if _, err := reader.DecodeFloat64(trunc); err == nil {
		t.Fatal("expected error on truncated PCO payload")
	}

	// Trailing byte.
	trail := g
	trail.Payload = append(append([]byte(nil), payload...), 0x42)
	trail.RawBytes = len(trail.Payload)
	trail.StoredBytes = len(trail.Payload)
	trail.PayloadRef.Length = len(trail.Payload)
	if _, err := reader.DecodeFloat64(trail); err == nil {
		t.Fatal("expected error on trailing byte in PCO payload")
	}

	// Decode float64 PCO payload as int64 must fail closed.
	if _, err := reader.DecodeInt64(g); err == nil {
		t.Fatal("expected error decoding float64 PCO payload as int64")
	}
}

func BenchmarkTypedColumnPCOVsRaw(b *testing.B) {
	const n = DefaultRowsPerGranule
	rng := rand.New(rand.NewSource(645999))

	prices := make([]float64, n)
	for i := range prices {
		prices[i] = float64(rng.Intn(50000)) * 0.01
	}
	rawBytes := n * 8

	variants := []struct {
		name string
		cfg  Config
	}{
		{"PCO_None", Config{Encoding: EncodingPCO, Compression: CompressionNone}},
		{"Raw_ZSTD", Config{Encoding: EncodingRawFloat64, Compression: CompressionZSTD}},
		{"Raw_LZ4", Config{Encoding: EncodingRawFloat64, Compression: CompressionLZ4}},
	}

	for _, v := range variants {
		builder := NewGranuleBuilder(v.cfg)
		g, err := builder.BuildFloat64(prices)
		if err != nil {
			b.Fatal(err)
		}
		gCopy := g
		gCopy.Payload = append([]byte(nil), g.Payload...)
		ratio := float64(rawBytes) / float64(gCopy.StoredBytes)

		b.Run(v.name+"/Encode", func(b *testing.B) {
			b.SetBytes(int64(rawBytes))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := builder.BuildFloat64(prices); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(ratio, "ratio")
		})
		b.Run(v.name+"/Decode", func(b *testing.B) {
			b.SetBytes(int64(rawBytes))
			var reader GranuleReader
			out := make([]float64, n)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out, err = reader.DecodeFloat64Into(out[:0], gCopy)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(ratio, "ratio")
		})
	}
}

func TestEncodingPCO_TCS1PersistedReopen(t *testing.T) {
	const totalRows = 512
	ids := make([]int64, totalRows)
	ts := make([]int64, totalRows)
	prices := make([]float64, totalRows)
	scores := make([]float32, totalRows)
	rng := rand.New(rand.NewSource(645901))
	curTS := int64(1700000000000)
	for i := 0; i < totalRows; i++ {
		ids[i] = int64(i + 1)
		curTS += 1000 + int64(rng.Intn(7)-3)
		ts[i] = curTS
		prices[i] = float64(rng.Intn(20000)-10000) * 0.01
		scores[i] = float32(rng.Intn(10000)-5000) * 0.01
	}
	prices[0] = math.Copysign(0, -1)
	prices[1] = math.Float64frombits(0x7FF8000012345678)
	scores[0] = float32(math.Copysign(0, -1))
	scores[1] = math.Float32frombits(0x7FC01234)

	part, err := BuildColumnPart(6459, Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingPCO, Compression: CompressionNone, CompressionSet: true},
			{Name: "ts", Type: ColumnTypeInt64, Encoding: EncodingPCO, Compression: CompressionNone, CompressionSet: true},
			{Name: "price", Type: ColumnTypeFloat64, Encoding: EncodingPCO, Compression: CompressionNone, CompressionSet: true},
			{Name: "score", Type: ColumnTypeFloat32, Encoding: EncodingPCO, Compression: CompressionNone, CompressionSet: true},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 128},
		Compression:       ColumnCompressionPolicy{Default: CompressionNone},
	}, Batch{
		Rows: totalRows,
		Columns: map[string][]int64{
			"id": ids,
			"ts": ts,
		},
		Float64Columns: map[string][]float64{
			"price": prices,
		},
		Float32Columns: map[string][]float32{
			"score": scores,
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	image, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		LayoutLogicalTypes: map[string]string{
			"id":    "int64",
			"ts":    "int64",
			"price": "float64",
			"score": "float32",
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	encoded, _, err := EncodeTCS1ColumnPartImage(image)
	if err != nil {
		t.Fatalf("EncodeTCS1ColumnPartImage: %v", err)
	}
	partPath := filepath.Join(t.TempDir(), "part-pco.tcs1")
	if err := os.WriteFile(partPath, encoded, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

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

	var reader GranuleReader
	for colName, want := range map[string][]int64{"id": ids, "ts": ts} {
		col := reopenedPart.Columns[colName]
		if col.Definition.Encoding != EncodingPCO {
			t.Fatalf("%s reopened encoding=%s want %s", colName, col.Definition.Encoding, EncodingPCO)
		}
		if len(col.Blocks) != 4 {
			t.Fatalf("%s blocks=%d want 4", colName, len(col.Blocks))
		}
		var gotAll []int64
		for bi, blk := range col.Blocks {
			if blk.Descriptor.Encoding != EncodingPCO {
				t.Fatalf("%s block[%d] descriptor encoding=%s want %s", colName, bi, blk.Descriptor.Encoding, EncodingPCO)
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

	priceCol := reopenedPart.Columns["price"]
	if priceCol.Definition.Encoding != EncodingPCO || len(priceCol.Blocks) != 4 {
		t.Fatalf("price reopened encoding=%s blocks=%d", priceCol.Definition.Encoding, len(priceCol.Blocks))
	}
	var gotPrices []float64
	for bi, blk := range priceCol.Blocks {
		vals, err := reader.DecodeFloat64(blk.Granule)
		if err != nil {
			t.Fatalf("price block[%d] DecodeFloat64: %v", bi, err)
		}
		gotPrices = append(gotPrices, vals...)
	}
	for i := range prices {
		if math.Float64bits(gotPrices[i]) != math.Float64bits(prices[i]) {
			t.Fatalf("price[%d] bits=%x want=%x", i, math.Float64bits(gotPrices[i]), math.Float64bits(prices[i]))
		}
	}

	scoreCol := reopenedPart.Columns["score"]
	if scoreCol.Definition.Encoding != EncodingPCO || len(scoreCol.Blocks) != 4 {
		t.Fatalf("score reopened encoding=%s blocks=%d", scoreCol.Definition.Encoding, len(scoreCol.Blocks))
	}
	var gotScores []float32
	for bi, blk := range scoreCol.Blocks {
		vals, err := reader.DecodeFloat32(blk.Granule)
		if err != nil {
			t.Fatalf("score block[%d] DecodeFloat32: %v", bi, err)
		}
		gotScores = append(gotScores, vals...)
	}
	for i := range scores {
		if math.Float32bits(gotScores[i]) != math.Float32bits(scores[i]) {
			t.Fatalf("score[%d] bits=%x want=%x", i, math.Float32bits(gotScores[i]), math.Float32bits(scores[i]))
		}
	}
}
