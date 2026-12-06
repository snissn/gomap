package typedcolumn

import "testing"

func TestGranuleReaderPointDecodeInt64AndFind(t *testing.T) {
	values := make([]int64, 257)
	for i := range values {
		values[i] = int64(1_000_000) + int64((i^0x1f)*17) - int64(i%5)*3
	}
	encodings := []Encoding{
		EncodingRawInt64,
		EncodingDeltaVarint,
		EncodingDoubleDeltaVarint,
		EncodingDeltaBitpack,
		EncodingPCO,
	}
	for _, enc := range encodings {
		for _, comp := range []Compression{CompressionNone, CompressionZSTD} {
			t.Run(enc.String()+"_"+comp.String(), func(t *testing.T) {
				builder := NewGranuleBuilder(Config{Encoding: enc, Compression: comp})
				g, err := builder.BuildInt64(values)
				if err != nil {
					t.Fatalf("BuildInt64: %v", err)
				}
				var reader GranuleReader
				for _, idx := range []int{0, 1, 2, 17, 63, 128, 255, 256} {
					got, err := reader.DecodeInt64At(g, idx)
					if err != nil {
						t.Fatalf("DecodeInt64At(%d): %v", idx, err)
					}
					if got != values[idx] {
						t.Fatalf("DecodeInt64At(%d)=%d want %d", idx, got, values[idx])
					}
				}
				if _, err := reader.DecodeInt64At(g, -1); err == nil {
					t.Fatal("expected error for negative row")
				}
				if _, err := reader.DecodeInt64At(g, len(values)); err == nil {
					t.Fatal("expected error for out-of-range row")
				}
				// FindInt64Row on unique values.
				uniqueVals := make([]int64, 129)
				for i := range uniqueVals {
					uniqueVals[i] = int64((i ^ 0x0f))
				}
				ug, err := builder.BuildInt64(uniqueVals)
				if err != nil {
					t.Fatalf("BuildInt64 unique: %v", err)
				}
				for _, idx := range []int{0, 1, 15, 64, 128} {
					row, dup, err := reader.FindInt64Row(ug, uniqueVals[idx])
					if err != nil || dup || row != idx {
						t.Fatalf("FindInt64Row(%d)=(%d,%v,%v) want (%d,false,nil)", uniqueVals[idx], row, dup, err, idx)
					}
				}
				if row, dup, err := reader.FindInt64Row(ug, 99999); err != nil || dup || row != -1 {
					t.Fatalf("FindInt64Row(missing)=(%d,%v,%v) want (-1,false,nil)", row, dup, err)
				}
				// Duplicate detection.
				dupVals := append([]int64(nil), uniqueVals...)
				dupVals[100] = dupVals[5]
				dg, err := builder.BuildInt64(dupVals)
				if err != nil {
					t.Fatalf("BuildInt64 dup: %v", err)
				}
				if _, dup, err := reader.FindInt64Row(dg, dupVals[5]); err != nil || !dup {
					t.Fatalf("FindInt64Row(dup)=(dup=%v,err=%v) want dup=true", dup, err)
				}
			})
		}
	}
}

func TestGranuleReaderPointDecodeNullableInt64(t *testing.T) {
	const n = 200
	values := make([]int64, n)
	nulls := make([]bool, n)
	defaults := make([]bool, n)
	const defVal int64 = -77
	for i := 0; i < n; i++ {
		switch i % 7 {
		case 0:
			nulls[i] = true
		case 3:
			defaults[i] = true
			values[i] = defVal
		default:
			values[i] = int64(i * 13)
		}
	}
	for _, enc := range []Encoding{EncodingRawInt64, EncodingDeltaVarint, EncodingDoubleDeltaVarint} {
		for _, comp := range []Compression{CompressionNone, CompressionZSTD} {
			t.Run(enc.String()+"_"+comp.String(), func(t *testing.T) {
				builder := NewGranuleBuilder(Config{Encoding: enc, Compression: comp})
				g, err := builder.BuildNullableInt64(values, nulls, defaults, defVal)
				if err != nil {
					t.Fatalf("BuildNullableInt64: %v", err)
				}
				var reader GranuleReader
				for i := 0; i < n; i++ {
					gotVal, gotNull, gotDef, err := reader.DecodeNullableInt64At(g, i)
					if err != nil {
						t.Fatalf("DecodeNullableInt64At(%d): %v", i, err)
					}
					if gotNull != nulls[i] || gotDef != defaults[i] {
						t.Fatalf("row %d flags=(%v,%v) want (%v,%v)", i, gotNull, gotDef, nulls[i], defaults[i])
					}
					if !gotNull && !gotDef && gotVal != values[i] {
						t.Fatalf("row %d val=%d want %d", i, gotVal, values[i])
					}
					if gotDef && gotVal != defVal {
						t.Fatalf("row %d default val=%d want %d", i, gotVal, defVal)
					}
				}
			})
		}
	}
}
