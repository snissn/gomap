package collections

import (
	"errors"
	"math"
	"strconv"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/rabitq"
)

func TestRabitQByteMismatchWeightsLSBAndPadding2477(t *testing.T) {
	query := rabitq.Query{
		SignBits:       []byte{0b1010_0101, 0b0000_0010},
		AbsWeights:     []float32{1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024},
		WeightSum:      2047,
		CodeDimensions: 11,
	}
	var tableWS rabitq.Workspace
	tables, weightSum, ok := rabitq.PrepareQueryByteMismatchWeights(query, &tableWS)
	if !ok {
		t.Fatal("prepare query byte mismatch weights failed")
	}
	if weightSum != 2047 {
		t.Fatalf("weightSum=%v want 2047", weightSum)
	}
	if got := tables[0b0000_0001]; got != 1 {
		t.Fatalf("byte0 bit0 mismatch weight=%v want 1", got)
	}
	if got := tables[0b1000_0000]; got != 128 {
		t.Fatalf("byte0 bit7 mismatch weight=%v want 128", got)
	}
	if got := tables[0b1000_0101]; got != 1+4+128 {
		t.Fatalf("byte0 combined LSB-first mismatch weight=%v want %v", got, 1+4+128)
	}
	base := rabitq.ByteMismatchTableEntries
	if got := tables[base+0b0000_0001]; got != 256 {
		t.Fatalf("partial byte bit0 mismatch weight=%v want 256", got)
	}
	if got := tables[base+0b0000_0010]; got != 512 {
		t.Fatalf("partial byte bit1 mismatch weight=%v want 512", got)
	}
	if got := tables[base+0b0000_0100]; got != 1024 {
		t.Fatalf("partial byte bit2 mismatch weight=%v want 1024", got)
	}
	if got := tables[base+0b1111_1000]; got != 0 {
		t.Fatalf("partial byte high padding mismatch weight=%v want 0", got)
	}
	if got := tables[base+0b1111_1111]; got != 256+512+1024 {
		t.Fatalf("partial byte high padding combined mismatch weight=%v want %v", got, 256+512+1024)
	}

	paddedHighBitsOnly := []byte{query.SignBits[0], query.SignBits[1] | 0b1111_1000}
	got, ok := rabitqQuantizedCosineScoreWithByteTables(query, paddedHighBitsOnly, 1, tables, weightSum)
	if !ok {
		t.Fatal("byte-table score rejected code with only high padding-bit differences")
	}
	want, ok := rabitqQuantizedCosineScore(query, paddedHighBitsOnly, 1)
	if !ok {
		t.Fatal("current score rejected code with only high padding-bit differences")
	}
	if got != want {
		t.Fatalf("high padding score=%v want current=%v", got, want)
	}

	finalLogicalBitMismatch := []byte{query.SignBits[0], query.SignBits[1] ^ 0b0000_0100}
	got, ok = rabitqQuantizedCosineScoreWithByteTables(query, finalLogicalBitMismatch, 1, tables, weightSum)
	if !ok {
		t.Fatal("byte-table score rejected final logical bit mismatch")
	}
	want, ok = rabitqQuantizedCosineScore(query, finalLogicalBitMismatch, 1)
	if !ok {
		t.Fatal("current score rejected final logical bit mismatch")
	}
	if got != want || got != -1.0/11.0 {
		t.Fatalf("final logical mismatch score=%v want current=%v and -1/11", got, want)
	}
}

func TestRabitQByteTableScorerMatchesOracleVariedDimensions2477(t *testing.T) {
	for _, dims := range []int{1, 3, 7, 8, 9, 15, 16, 17, 31, 32, 64, 128, 1536} {
		t.Run("dims_"+strconv.Itoa(dims), func(t *testing.T) {
			plan, err := rabitq.NewPlan(dims, rabitq.DefaultConfig())
			if err != nil {
				t.Fatalf("NewPlan: %v", err)
			}
			var queryWS rabitq.Workspace
			query, err := plan.EncodeQuery(rabitqTestVector2477(dims, 17), &queryWS)
			if err != nil {
				t.Fatalf("EncodeQuery: %v", err)
			}
			tables, weightSum, ok := rabitq.PrepareQueryByteMismatchWeights(query, &queryWS)
			if !ok {
				t.Fatal("prepare query byte mismatch weights failed")
			}
			var encodeWS rabitq.Workspace
			for candidate := 0; candidate < 9; candidate++ {
				encoded, err := plan.Encode(nil, rabitqTestVector2477(dims, uint64(candidate+31)), &encodeWS)
				if err != nil {
					t.Fatalf("Encode candidate %d: %v", candidate, err)
				}
				got, ok := rabitqQuantizedCosineScoreWithByteTables(query, encoded.Code, encoded.QuantizedDotProductInv, tables, weightSum)
				if !ok {
					t.Fatalf("byte-table score rejected dims=%d candidate=%d", dims, candidate)
				}
				want, err := plan.ScoreEncoded(query, encoded)
				if err != nil {
					t.Fatalf("ScoreEncoded candidate %d: %v", candidate, err)
				}
				current, ok := rabitqQuantizedCosineScore(query, encoded.Code, encoded.QuantizedDotProductInv)
				if !ok {
					t.Fatalf("current score rejected dims=%d candidate=%d", dims, candidate)
				}
				if math.Abs(got-want) > 1e-9 || math.Abs(got-current) > 1e-9 {
					t.Fatalf("dims=%d candidate=%d byte-table score=%0.17g oracle=%0.17g current=%0.17g", dims, candidate, got, want, current)
				}
			}
		})
	}
}

func TestRabitQByteTableScorerFailClosed2477(t *testing.T) {
	valid := rabitq.Query{
		SignBits:       []byte{0b0101_1010, 0b0000_0011},
		AbsWeights:     []float32{1, 2, 3, 4, 5, 6, 7, 8, 9},
		WeightSum:      45,
		CodeDimensions: 9,
	}
	var tableWS rabitq.Workspace
	tables, weightSum, ok := rabitq.PrepareQueryByteMismatchWeights(valid, &tableWS)
	if !ok {
		t.Fatal("prepare valid query failed")
	}

	badQueries := []struct {
		name  string
		query rabitq.Query
	}{
		{name: "zero dimensions", query: rabitq.Query{SignBits: []byte{0}, AbsWeights: []float32{1}}},
		{name: "short sign bits", query: rabitq.Query{SignBits: []byte{0}, AbsWeights: []float32{1, 2, 3, 4, 5, 6, 7, 8, 9}, CodeDimensions: 9}},
		{name: "short weights", query: rabitq.Query{SignBits: []byte{0, 0}, AbsWeights: []float32{1}, CodeDimensions: 9}},
		{name: "nan weight", query: rabitq.Query{SignBits: []byte{0, 0}, AbsWeights: []float32{1, 2, float32(math.NaN()), 4, 5, 6, 7, 8, 9}, CodeDimensions: 9}},
		{name: "inf weight", query: rabitq.Query{SignBits: []byte{0, 0}, AbsWeights: []float32{1, 2, float32(math.Inf(1)), 4, 5, 6, 7, 8, 9}, CodeDimensions: 9}},
		{name: "negative weight", query: rabitq.Query{SignBits: []byte{0, 0}, AbsWeights: []float32{1, 2, -3, 4, 5, 6, 7, 8, 9}, CodeDimensions: 9}},
		{name: "zero weight sum", query: rabitq.Query{SignBits: []byte{0, 0}, AbsWeights: make([]float32, 9), CodeDimensions: 9}},
	}
	for _, tc := range badQueries {
		if _, _, ok := rabitq.PrepareQueryByteMismatchWeights(tc.query, &tableWS); ok {
			t.Fatalf("prepare bad query %q succeeded", tc.name)
		}
	}

	badScores := []struct {
		name      string
		query     rabitq.Query
		code      []byte
		qdpInv    float32
		tables    []float64
		weightSum float64
	}{
		{name: "short code", query: valid, code: []byte{0}, qdpInv: 1, tables: tables, weightSum: weightSum},
		{name: "zero qdp", query: valid, code: []byte{0, 0}, qdpInv: 0, tables: tables, weightSum: weightSum},
		{name: "nan qdp", query: valid, code: []byte{0, 0}, qdpInv: float32(math.NaN()), tables: tables, weightSum: weightSum},
		{name: "inf qdp", query: valid, code: []byte{0, 0}, qdpInv: float32(math.Inf(1)), tables: tables, weightSum: weightSum},
		{name: "short tables", query: valid, code: []byte{0, 0}, qdpInv: 1, tables: tables[:len(tables)-1], weightSum: weightSum},
		{name: "nan weight sum", query: valid, code: []byte{0, 0}, qdpInv: 1, tables: tables, weightSum: math.NaN()},
	}
	for _, tc := range badScores {
		if _, ok := rabitqQuantizedCosineScoreWithByteTables(tc.query, tc.code, tc.qdpInv, tc.tables, tc.weightSum); ok {
			t.Fatalf("bad score %q succeeded", tc.name)
		}
	}
}

func TestRabitQByteTableMismatchWeightKernelMatchesPortable2525(t *testing.T) {
	for _, dims := range []int{1, 3, 8, 9, 31, 128, 1536} {
		t.Run("dims_"+strconv.Itoa(dims), func(t *testing.T) {
			plan, err := rabitq.NewPlan(dims, rabitq.DefaultConfig())
			if err != nil {
				t.Fatalf("NewPlan: %v", err)
			}
			var queryWS rabitq.Workspace
			query, err := plan.EncodeQuery(rabitqTestVector2477(dims, 17), &queryWS)
			if err != nil {
				t.Fatalf("EncodeQuery: %v", err)
			}
			tables, _, ok := rabitq.PrepareQueryByteMismatchWeights(query, &queryWS)
			if !ok {
				t.Fatal("prepare query byte mismatch weights failed")
			}
			var encodeWS rabitq.Workspace
			for candidate := 0; candidate < 64; candidate++ {
				encoded, err := plan.Encode(nil, rabitqTestVector2477(dims, uint64(candidate+31)), &encodeWS)
				if err != nil {
					t.Fatalf("Encode candidate %d: %v", candidate, err)
				}
				got := rabitqByteTableMismatchWeight(query.SignBits, encoded.Code, tables)
				want := rabitqByteTableMismatchWeightPortable(query.SignBits, encoded.Code, tables)
				if got != want {
					t.Fatalf("dims=%d candidate=%d mismatchWeight=%0.17g want portable=%0.17g", dims, candidate, got, want)
				}
			}
		})
	}
}

func TestRabitQByteMismatchWeightsScratchReuseNoAlloc2477(t *testing.T) {
	query := rabitq.Query{
		SignBits:       []byte{0b0101_1010, 0b0000_0011},
		AbsWeights:     []float32{1, 2, 3, 4, 5, 6, 7, 8, 9},
		WeightSum:      45,
		CodeDimensions: 9,
	}
	var tableWS rabitq.Workspace
	if _, _, ok := rabitq.PrepareQueryByteMismatchWeights(query, &tableWS); !ok {
		t.Fatal("prepare query byte mismatch weights failed")
	}
	allocs := testing.AllocsPerRun(1000, func() {
		_, weightSum, ok := rabitq.PrepareQueryByteMismatchWeights(query, &tableWS)
		if !ok || weightSum != 45 {
			panic("prepare query byte mismatch weights failed")
		}
	})
	if allocs != 0 {
		t.Fatalf("prepared query byte mismatch weights allocs/run=%v want 0", allocs)
	}
}

type rabitqByteTableScoreBenchFixture2525 struct {
	query        rabitq.Query
	tables       []float64
	weightSum    float64
	codes        []byte
	qdpInv       []float32
	bytesPerCode int
	rows         int
}

func BenchmarkRabitQByteTableScore2525(b *testing.B) {
	for _, dims := range []int{128, 1536} {
		b.Run("dims_"+strconv.Itoa(dims)+"/checked", func(b *testing.B) {
			benchmarkRabitQByteTableScore2525(b, dims, rabitqQuantizedCosineScoreWithByteTables)
		})
		b.Run("dims_"+strconv.Itoa(dims)+"/prevalidated", func(b *testing.B) {
			benchmarkRabitQByteTableScore2525(b, dims, rabitqQuantizedCosineScoreWithByteTablesPrevalidated)
		})
	}
}

func BenchmarkRabitQByteTableScoreSearchLoop2525(b *testing.B) {
	b.Run("checked", func(b *testing.B) {
		benchmarkRabitQByteTableScoreSearchLoop2525(b, rabitqQuantizedCosineScoreWithByteTables)
	})
	b.Run("prevalidated", func(b *testing.B) {
		benchmarkRabitQByteTableScoreSearchLoop2525(b, rabitqQuantizedCosineScoreWithByteTablesPrevalidated)
	})
}

func BenchmarkRabitQByteTableRuntimeScore2525(b *testing.B) {
	for _, dims := range []int{128, 1536} {
		b.Run("dims_"+strconv.Itoa(dims), func(b *testing.B) {
			benchmarkRabitQByteTableScore2525(b, dims, rabitqQuantizedCosineScoreWithByteTablesPrevalidated)
		})
	}
}

func BenchmarkRabitQByteTableRuntimeScoreSearchLoop2525(b *testing.B) {
	benchmarkRabitQByteTableScoreSearchLoop2525(b, rabitqQuantizedCosineScoreWithByteTablesPrevalidated)
}

func benchmarkRabitQByteTableScore2525(b *testing.B, dims int, scoreFn func(rabitq.Query, []byte, float32, []float64, float64) (float64, bool)) {
	fixture := newRabitQByteTableScoreBenchFixture2525(b, dims, 2048)
	b.ReportAllocs()
	b.SetBytes(int64(fixture.bytesPerCode))
	b.ReportMetric(float64(fixture.bytesPerCode), "code_bytes/score")
	mask := fixture.rows - 1
	var scoreSum float64
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		row := i & mask
		start := row * fixture.bytesPerCode
		score, ok := scoreFn(fixture.query, fixture.codes[start:start+fixture.bytesPerCode], fixture.qdpInv[row], fixture.tables, fixture.weightSum)
		if !ok {
			b.Fatalf("score rejected row=%d", row)
		}
		scoreSum += score
	}
	b.StopTimer()
	columnPhysicalScanBenchSum += int64(scoreSum * 1e9)
}

func benchmarkRabitQByteTableScoreSearchLoop2525(b *testing.B, scoreFn func(rabitq.Query, []byte, float32, []float64, float64) (float64, bool)) {
	const scoresPerSearch = 190
	fixture := newRabitQByteTableScoreBenchFixture2525(b, 1536, 2048)
	b.ReportAllocs()
	b.SetBytes(int64(scoresPerSearch * fixture.bytesPerCode))
	b.ReportMetric(float64(scoresPerSearch), "scores/search")
	b.ReportMetric(float64(fixture.bytesPerCode), "code_bytes/score")
	mask := fixture.rows - 1
	var scoreSum float64
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		base := (i * scoresPerSearch) & mask
		for j := 0; j < scoresPerSearch; j++ {
			row := (base + j) & mask
			start := row * fixture.bytesPerCode
			score, ok := scoreFn(fixture.query, fixture.codes[start:start+fixture.bytesPerCode], fixture.qdpInv[row], fixture.tables, fixture.weightSum)
			if !ok {
				b.Fatalf("score rejected row=%d", row)
			}
			scoreSum += score
		}
	}
	b.StopTimer()
	columnPhysicalScanBenchSum += int64(scoreSum * 1e9)
}

func newRabitQByteTableScoreBenchFixture2525(tb testing.TB, dims int, rows int) rabitqByteTableScoreBenchFixture2525 {
	tb.Helper()
	if rows <= 0 || rows&(rows-1) != 0 {
		tb.Fatalf("rows=%d must be a positive power of two", rows)
	}
	plan, err := rabitq.NewPlan(dims, rabitq.DefaultConfig())
	if err != nil {
		tb.Fatalf("NewPlan: %v", err)
	}
	var queryWS rabitq.Workspace
	query, err := plan.EncodeQuery(rabitqTestVector2477(dims, 17), &queryWS)
	if err != nil {
		tb.Fatalf("EncodeQuery: %v", err)
	}
	tables, weightSum, ok := rabitq.PrepareQueryByteMismatchWeights(query, &queryWS)
	if !ok {
		tb.Fatal("PrepareQueryByteMismatchWeights failed")
	}
	bytesPerCode := plan.BytesPerCode()
	codes := make([]byte, rows*bytesPerCode)
	qdpInv := make([]float32, rows)
	var encodeWS rabitq.Workspace
	for row := 0; row < rows; row++ {
		start := row * bytesPerCode
		encoded, err := plan.Encode(codes[start:start+bytesPerCode], rabitqTestVector2477(dims, uint64(row+31)), &encodeWS)
		if err != nil {
			tb.Fatalf("Encode row=%d: %v", row, err)
		}
		if len(encoded.Code) != bytesPerCode {
			tb.Fatalf("encoded row=%d code bytes=%d want %d", row, len(encoded.Code), bytesPerCode)
		}
		qdpInv[row] = encoded.QuantizedDotProductInv
	}
	return rabitqByteTableScoreBenchFixture2525{query: query, tables: tables, weightSum: weightSum, codes: codes, qdpInv: qdpInv, bytesPerCode: bytesPerCode, rows: rows}
}

func rabitqTestVector2477(dims int, seed uint64) []float32 {
	v := make([]float32, dims)
	for i := range v {
		x := math.Sin(float64((i+1)*int(seed+3))*0.731) + 0.5*math.Cos(float64((i+5)*int(seed+11))*0.173)
		if x == 0 {
			x = float64(i+1) * 0.001
		}
		v[i] = float32(x)
	}
	return v
}

func TestRaBitQByteTableMismatchWeightDifferentialLengths0To256(t *testing.T) {
	const maxBytes = 256
	const tableEntries = rabitq.ByteMismatchTableEntries
	tables := make([]float64, maxBytes*tableEntries)
	for b := 0; b < maxBytes; b++ {
		base := b * tableEntries
		for m := 0; m < tableEntries; m++ {
			if m == 0 {
				tables[base+m] = 0
				continue
			}
			// Deterministic non-power-of-two float64 weights to catch any
			// indexing, sign-extension, or accumulation-order mismatch.
			v := math.Sin(float64(b*257+m)*0.137) + 1.5 + float64(m)*0.00390625
			tables[base+m] = v
		}
	}

	query := make([]byte, maxBytes)
	c0 := make([]byte, maxBytes)
	c1 := make([]byte, maxBytes)
	c2 := make([]byte, maxBytes)
	c3 := make([]byte, maxBytes)
	for i := 0; i < maxBytes; i++ {
		query[i] = byte((i*37 + 11) ^ 0xA5)
		c0[i] = byte((i*53 + 3) ^ 0x5A)
		c1[i] = byte((i*71 + 19) ^ 0xFF)
		c2[i] = byte((i*97 + 29) ^ 0x0F)
		c3[i] = byte((i*131 + 43) ^ 0xF0)
	}

	for n := 0; n <= maxBytes; n++ {
		q := query[:n]
		r0, r1, r2, r3 := c0[:n], c1[:n], c2[:n], c3[:n]
		tbl := tables[:n*tableEntries]

		want0 := rabitqByteTableMismatchWeightPortable(q, r0, tbl)
		want1 := rabitqByteTableMismatchWeightPortable(q, r1, tbl)
		want2 := rabitqByteTableMismatchWeightPortable(q, r2, tbl)
		want3 := rabitqByteTableMismatchWeightPortable(q, r3, tbl)

		got0 := rabitqByteTableMismatchWeight(q, r0, tbl)
		got1 := rabitqByteTableMismatchWeight(q, r1, tbl)
		got2 := rabitqByteTableMismatchWeight(q, r2, tbl)
		got3 := rabitqByteTableMismatchWeight(q, r3, tbl)

		if math.Float64bits(got0) != math.Float64bits(want0) ||
			math.Float64bits(got1) != math.Float64bits(want1) ||
			math.Float64bits(got2) != math.Float64bits(want2) ||
			math.Float64bits(got3) != math.Float64bits(want3) {
			t.Fatalf("n=%d single mismatch: got=(%0.17g,%0.17g,%0.17g,%0.17g) want=(%0.17g,%0.17g,%0.17g,%0.17g)",
				n, got0, got1, got2, got3, want0, want1, want2, want3)
		}

		wantBatch := rabitqByteTableMismatchWeightBatch4Portable(q, r0, r1, r2, r3, tbl)
		gotBatch := rabitqByteTableMismatchWeightBatch4(q, r0, r1, r2, r3, tbl)
		wants := [4]float64{want0, want1, want2, want3}
		for lane := 0; lane < 4; lane++ {
			if math.Float64bits(wantBatch[lane]) != math.Float64bits(wants[lane]) {
				t.Fatalf("n=%d batch4 portable lane=%d got=%0.17g want=%0.17g", n, lane, wantBatch[lane], wants[lane])
			}
			if math.Float64bits(gotBatch[lane]) != math.Float64bits(wants[lane]) {
				t.Fatalf("n=%d batch4 kernel lane=%d got=%0.17g want=%0.17g", n, lane, gotBatch[lane], wants[lane])
			}
		}
	}
}

func TestRaBitQScoreOrdinalsBatch4RemainderAndErrorPrefix(t *testing.T) {
	const numRows = 11
	rows := make([]columnGraphRebuildInputRowV2A, numRows)
	for i := 0; i < numRows; i++ {
		rows[i] = columnGraphRebuildInputRowV2A{
			id:     "doc-" + strconv.Itoa(i),
			vector: rabitqTestVector2477(3, uint64(i+10)),
		}
	}
	query := rabitqTestVector2477(3, 99)
	_, d, col, def := openColumnGraphRabitQQuantizedTestCollection2450(t, rows)
	defer func() { _ = d.Close() }()
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	reader, err := col.openColumnVectorGraphPhysicalRowReader(def.Name, columnVectorGraphPhysicalRowReaderOptions{MaxDecodedBlocks: 1})
	if err != nil {
		t.Fatalf("open reader: %v", err)
	}
	defer func() { _ = reader.Close() }()

	var scratch columnVectorGraphNativeSearchScratch
	scorer, err := reader.prepareRabitQQuantizedScorer(columnVectorGraphNativeSearchQueryModeQuantizedOnly, def.QuantizedIndexes[0].Name, query, &scratch)
	if err != nil {
		t.Fatalf("prepareRabitQQuantizedScorer: %v", err)
	}

	singleScores := make([]float64, numRows)
	for i := 0; i < numRows; i++ {
		s, err := scorer.scoreOrdinal(i, &scratch, &columnVectorGraphNativeSearchStats{})
		if err != nil {
			t.Fatalf("scoreOrdinal(%d): %v", i, err)
		}
		singleScores[i] = s
	}

	// Verify exact FP64 parity across all batch lengths 0..numRows (multiples of 4 and remainders 1..3).
	var dst []float64
	for batchLen := 0; batchLen <= numRows; batchLen++ {
		ords := make([]int, batchLen)
		for i := 0; i < batchLen; i++ {
			ords[i] = (i*3 + 1) % numRows
		}
		got, err := scorer.scoreOrdinals(ords, dst[:0], &scratch, &columnVectorGraphNativeSearchStats{})
		if err != nil {
			t.Fatalf("scoreOrdinals(len=%d): %v", batchLen, err)
		}
		if len(got) != batchLen {
			t.Fatalf("scoreOrdinals(len=%d) returned len=%d", batchLen, len(got))
		}
		for i, ord := range ords {
			if math.Float64bits(got[i]) != math.Float64bits(singleScores[ord]) {
				t.Fatalf("len=%d idx=%d ord=%d got=%0.17g want=%0.17g", batchLen, i, ord, got[i], singleScores[ord])
			}
		}
		dst = got
	}

	// Verify fail-closed error prefix preservation when an invalid ordinal lands at any position 0..7.
	for failPos := 0; failPos < 8; failPos++ {
		ords := []int{0, 1, 2, 3, 4, 5, 6, 7}
		ords[failPos] = numRows
		got, err := scorer.scoreOrdinals(ords, nil, &scratch, &columnVectorGraphNativeSearchStats{})
		if !errors.Is(err, ErrVectorIndexSearchUnavailable) {
			t.Fatalf("failPos=%d err=%v want ErrVectorIndexSearchUnavailable", failPos, err)
		}
		if len(got) != failPos {
			t.Fatalf("failPos=%d prefix len=%d want %d", failPos, len(got), failPos)
		}
		for i := 0; i < failPos; i++ {
			if math.Float64bits(got[i]) != math.Float64bits(singleScores[i]) {
				t.Fatalf("failPos=%d prefix[%d]=%0.17g want=%0.17g", failPos, i, got[i], singleScores[i])
			}
		}
	}
}

func BenchmarkRaBitQByteTableMismatchWeight(b *testing.B) {
	const tableEntries = rabitq.ByteMismatchTableEntries
	const rows = 2048
	const rowMask = rows - 1

	for _, nBytes := range []int{64, 128, 256} {
		tables := make([]float64, nBytes*tableEntries)
		for bi := 0; bi < nBytes; bi++ {
			base := bi * tableEntries
			for m := 1; m < tableEntries; m++ {
				tables[base+m] = math.Sin(float64(bi*257+m)*0.137) + 1.5
			}
		}
		query := make([]byte, nBytes)
		for i := range query {
			query[i] = byte(i*37 + 11)
		}
		codes := make([]byte, rows*nBytes)
		for r := 0; r < rows; r++ {
			start := r * nBytes
			for i := 0; i < nBytes; i++ {
				codes[start+i] = byte((r*131 + i*53 + 7) & 0xFF)
			}
		}

		prefix := "bytes_" + strconv.Itoa(nBytes)
		b.Run(prefix+"/single", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(nBytes))
			var sum float64
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				row := i & rowMask
				start := row * nBytes
				sum += rabitqByteTableMismatchWeight(query, codes[start:start+nBytes], tables)
			}
			b.StopTimer()
			columnPhysicalScanBenchSum += int64(sum * 1e6)
		})

		b.Run(prefix+"/single_portable", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(nBytes))
			var sum float64
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				row := i & rowMask
				start := row * nBytes
				sum += rabitqByteTableMismatchWeightPortable(query, codes[start:start+nBytes], tables)
			}
			b.StopTimer()
			columnPhysicalScanBenchSum += int64(sum * 1e6)
		})

		b.Run(prefix+"/batch4", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(4 * nBytes))
			var sum float64
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				base := (i * 4) & rowMask
				s0 := base * nBytes
				s1 := ((base + 1) & rowMask) * nBytes
				s2 := ((base + 2) & rowMask) * nBytes
				s3 := ((base + 3) & rowMask) * nBytes
				w := rabitqByteTableMismatchWeightBatch4(
					query,
					codes[s0:s0+nBytes],
					codes[s1:s1+nBytes],
					codes[s2:s2+nBytes],
					codes[s3:s3+nBytes],
					tables,
				)
				sum += w[0] + w[1] + w[2] + w[3]
			}
			b.StopTimer()
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*4), "ns/row")
			columnPhysicalScanBenchSum += int64(sum * 1e6)
		})

		b.Run(prefix+"/batch4_portable", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(4 * nBytes))
			var sum float64
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				base := (i * 4) & rowMask
				s0 := base * nBytes
				s1 := ((base + 1) & rowMask) * nBytes
				s2 := ((base + 2) & rowMask) * nBytes
				s3 := ((base + 3) & rowMask) * nBytes
				w := rabitqByteTableMismatchWeightBatch4Portable(
					query,
					codes[s0:s0+nBytes],
					codes[s1:s1+nBytes],
					codes[s2:s2+nBytes],
					codes[s3:s3+nBytes],
					tables,
				)
				sum += w[0] + w[1] + w[2] + w[3]
			}
			b.StopTimer()
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*4), "ns/row")
			columnPhysicalScanBenchSum += int64(sum * 1e6)
		})
	}
}
