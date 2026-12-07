package collections

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/buger/jsonparser"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestParseJSONFloat32VectorFastBitExact(t *testing.T) {
	cases := []string{
		`[0, -0, 0.0, -0.0, 1, -1, 42, -42]`,
		`[0.1234567, -0.1234567, 0.00001234, -0.00001234, 16777215, -16777215, 16777216, -16777216]`,
		`[1e-10, -1e-10, 1e10, -1e10, 1e-11, 1e11, 1.5e-38, 3.4028234e38]`,
		`[ 1.25 ,  -2.5e+2 ,	3.75E-3 ,
		  0.000000000001 , 123456789.123456789 , 99999999 , 0.00000000000 , -0.00000000000 ]`,
	}
	for ci, raw := range cases {
		var want []float32
		if err := json.Unmarshal([]byte(raw), &want); err != nil {
			t.Fatalf("case %d json.Unmarshal: %v", ci, err)
		}
		got, err := convertColumnJSONParserFloat32Vector(jsonParserIndexValue{
			raw:       []byte(raw),
			valueType: jsonparser.Array,
		}, len(want))
		if err != nil {
			t.Fatalf("case %d convertColumnJSONParserFloat32Vector: %v", ci, err)
		}
		if len(got) != len(want) {
			t.Fatalf("case %d len=%d want=%d", ci, len(got), len(want))
		}
		for i := range want {
			if math.Float32bits(got[i]) != math.Float32bits(want[i]) {
				t.Fatalf("case %d idx %d: got=%v (0x%08x) want=%v (0x%08x)", ci, i, got[i], math.Float32bits(got[i]), want[i], math.Float32bits(want[i]))
			}
		}
	}

	// Random 768D vector marshaled by encoding/json must round-trip bit-exact.
	rng := rand.New(rand.NewSource(42))
	vec := make([]float32, 768)
	for i := range vec {
		vec[i] = float32((rng.Float64()*2 - 1) * math.Pow(10, rng.Float64()*12-6))
	}
	encoded, err := json.Marshal(vec)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	got, err := convertColumnJSONParserFloat32Vector(jsonParserIndexValue{
		raw:       encoded,
		valueType: jsonparser.Array,
	}, len(vec))
	if err != nil {
		t.Fatalf("convertColumnJSONParserFloat32Vector(768D): %v", err)
	}
	for i := range vec {
		if math.Float32bits(got[i]) != math.Float32bits(vec[i]) {
			t.Fatalf("768D idx %d: got=%v (0x%08x) want=%v (0x%08x)", i, got[i], math.Float32bits(got[i]), vec[i], math.Float32bits(vec[i]))
		}
	}
}

func TestParseJSONFloat32VectorFastRejectsMalformedAndOverflow(t *testing.T) {
	badCases := []struct {
		name string
		raw  string
		dims int
	}{
		{"empty_array", `[]`, 2},
		{"too_few", `[1.0]`, 2},
		{"too_many", `[1.0, 2.0, 3.0]`, 2},
		{"leading_zero", `[01, 2]`, 2},
		{"leading_plus", `[+1, 2]`, 2},
		{"trailing_dot", `[1., 2]`, 2},
		{"empty_exp", `[1e, 2]`, 2},
		{"empty_exp_sign", `[1e+, 2]`, 2},
		{"trailing_comma", `[1, 2,]`, 2},
		{"leading_comma", `[,1, 2]`, 2},
		{"missing_comma", `[1 2]`, 2},
		{"trailing_garbage", `[1, 2]x`, 2},
		{"unterminated", `[1, 2`, 2},
		{"string_elem", `["1", 2]`, 2},
		{"null_elem", `[null, 2]`, 2},
		{"bool_elem", `[true, 2]`, 2},
		{"object_elem", `[{}, 2]`, 2},
		{"array_elem", `[[], 2]`, 2},
		{"nan_literal", `[NaN, 2]`, 2},
		{"inf_literal", `[Infinity, 2]`, 2},
		{"neg_inf_literal", `[-Infinity, 2]`, 2},
		{"overflow_pos", `[1e39, 2]`, 2},
		{"overflow_neg", `[-1e39, 2]`, 2},
		{"alpha_suffix", `[1abc, 2]`, 2},
		{"not_array", `{"a":1}`, 2},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := convertColumnJSONParserFloat32Vector(jsonParserIndexValue{
				raw:       []byte(tc.raw),
				valueType: jsonparser.Array,
			}, tc.dims)
			if err == nil {
				t.Fatalf("case %s (%s): expected error, got nil", tc.name, tc.raw)
			}
		})
	}
	if _, err := convertColumnJSONParserFloat32Vector(jsonParserIndexValue{raw: []byte(`"abc"`), valueType: jsonparser.String}, 2); err == nil {
		t.Fatal("expected error for non-array ValueType")
	}
	if _, err := convertColumnJSONParserFloat32Vector(jsonParserIndexValue{raw: []byte(`[1,2]`), valueType: jsonparser.Array}, 0); err == nil {
		t.Fatal("expected error for dims=0")
	}
}

func TestQuickselectFloat64MatchesSort(t *testing.T) {
	rng := rand.New(rand.NewSource(12345))
	inputs := [][]float64{
		{42},
		{2, 1},
		{5, 5, 5, 5, 5, 5, 5},
		{1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
		{10, 9, 8, 7, 6, 5, 4, 3, 2, 1},
	}
	dupHeavy := make([]float64, 500)
	for i := range dupHeavy {
		dupHeavy[i] = float64(rng.Intn(5))
	}
	inputs = append(inputs, dupHeavy)
	randomArr := make([]float64, 2000)
	for i := range randomArr {
		randomArr[i] = rng.Float64() * 100
	}
	inputs = append(inputs, randomArr)

	for ci, src := range inputs {
		sorted := append([]float64(nil), src...)
		sort.Float64s(sorted)
		probes := []int{0, len(src) / 4, len(src) / 2, (len(src) * 99) / 100, len(src) - 1}
		for _, k := range probes {
			buf := append([]float64(nil), src...)
			got := quickselectFloat64(buf, k)
			if got != sorted[k] {
				t.Fatalf("case %d k=%d: got=%v want=%v", ci, k, got, sorted[k])
			}
		}
	}
}

func TestVectorIngestRebuildParallelQuantizedAndReopen(t *testing.T) {
	const docs = 600
	const dims = 64

	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d := openCollectionCommandWALDB(t, dir)

	def, err := normalizeVectorIndexDefinition(VectorIndexDefinition{
		Name:           "emb_graph_parallel",
		Field:          "embedding",
		Metric:         VectorMetricCosine,
		Dimensions:     dims,
		M:              16,
		EfConstruction: 64,
		EfSearch:       32,
		Strategy:       VectorIndexStrategyColumnGraph,
		QuantizedIndexes: []QuantizedVectorIndexDefinition{
			{Name: "q_f16", Codec: QuantizedVectorCodecFloat16, Version: 1},
			{Name: "q_bf16", Codec: QuantizedVectorCodecBFloat16, Version: 1},
			{Name: "q_fp8", Codec: QuantizedVectorCodecFP8E4M3, Version: 1},
			{
				Name:    "q_u8_max",
				Codec:   QuantizedVectorCodecScalarU8,
				Version: 1,
				ScalarU8Calibration: &ScalarU8CalibrationConfig{
					Mode:        ScalarU8CalibrationModePerGranuleAlpha,
					Grouping:    ScalarU8CalibrationGroupingStorageLayoutGranule,
					AlphaPolicy: ScalarU8AlphaPolicy{Name: ScalarU8AlphaPolicyMaxAbs},
				},
			},
			{
				Name:    "q_u8_q995",
				Codec:   QuantizedVectorCodecScalarU8,
				Version: 1,
				ScalarU8Calibration: &ScalarU8CalibrationConfig{
					Mode:        ScalarU8CalibrationModePerGranuleAlpha,
					Grouping:    ScalarU8CalibrationGroupingStorageLayoutGranule,
					AlphaPolicy: ScalarU8AlphaPolicy{Name: ScalarU8AlphaPolicyAbsQuantile, QuantilePPM: 999000},
				},
			},
			{Name: "q_sq4", Codec: QuantizedVectorCodecSQ4, Version: 1},
		},
	})
	if err != nil {
		_ = d.Close()
		t.Fatalf("normalizeVectorIndexDefinition: %v", err)
	}

	meta := CollectionMeta{
		Name: "docs",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore:    columnGraphRebuildColumnStoreConfigV2A(dims),
		},
		VectorIndexes: []VectorIndexDefinition{def},
	}
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&meta); err != nil {
		_ = d.Close()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		_ = d.Close()
		t.Fatalf("OpenCollection: %v", err)
	}

	// Verify malformed / dimension-mismatched / overflow vectors fail closed on InsertBatch.
	badDocs := []string{
		`{"time_us":1,"kind":"vector","did":"bad1","embedding":[1.0,2.0]}`,
		fmt.Sprintf(`{"time_us":1,"kind":"vector","did":"bad2","embedding":[%s]}`, strings.Repeat("1e39,", dims-1)+"1.0"),
		fmt.Sprintf(`{"time_us":1,"kind":"vector","did":"bad3","embedding":[%s]}`, strings.Repeat(`"x",`, dims-1)+`"x"`),
	}
	for i, bad := range badDocs {
		if _, err := col.InsertBatch([][]byte{[]byte("bad-" + strconv.Itoa(i))}, [][]byte{[]byte(bad)}); err == nil {
			_ = d.Close()
			t.Fatalf("bad doc %d: expected InsertBatch error, got nil", i)
		}
	}

	// Insert 600 valid docs in batchSize=128 (exercises parallel extraction for n=128).
	ids, documents := makeVectorIngestBenchDocs(t, docs, dims)
	for start := 0; start < docs; start += 128 {
		end := min(start+128, docs)
		if _, err := col.InsertBatch(ids[start:end], documents[start:end]); err != nil {
			_ = d.Close()
			t.Fatalf("InsertBatch[%d:%d]: %v", start, end, err)
		}
	}
	if err := col.Flush(); err != nil {
		_ = d.Close()
		t.Fatalf("Flush: %v", err)
	}

	status, err := col.RebuildVectorIndex(def.Name)
	if err != nil {
		_ = d.Close()
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	if status.State != VectorIndexStateColumnGraphLoaded || !status.Loaded || status.RebuildNeeded {
		_ = d.Close()
		t.Fatalf("unexpected rebuild status: %+v", status)
	}

	// Query before close and after reopen.
	var queryVec []float32
	var parsed map[string]json.RawMessage
	if err := json.Unmarshal(documents[42], &parsed); err != nil {
		_ = d.Close()
		t.Fatalf("unmarshal doc 42: %v", err)
	}
	if err := json.Unmarshal(parsed["embedding"], &queryVec); err != nil {
		_ = d.Close()
		t.Fatalf("unmarshal embedding 42: %v", err)
	}

	checkSearch := func(c *Collection, phase string) {
		searcher, err := c.OpenVectorIndexSearcher(VectorIndexSearcherOptions{IndexName: def.Name, MaxDecodedBlocks: 1})
		if err != nil {
			t.Fatalf("%s OpenVectorIndexSearcher: %v", phase, err)
		}
		defer func() { _ = searcher.Close() }()
		res, err := searcher.Search(VectorIndexSearcherSearchOptions{Query: queryVec, TopK: 5, EfSearch: 32})
		if err != nil {
			t.Fatalf("%s Search: %v", phase, err)
		}
		if len(res.Results) == 0 || string(res.Results[0].ID) != string(ids[42]) {
			t.Fatalf("%s Search top1=%q want %q", phase, string(res.Results[0].ID), string(ids[42]))
		}
	}
	checkSearch(col, "before_reopen")

	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	d2 := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d2.Close() }()
	mgr2 := NewCollectionManager(d2)
	col2, err := mgr2.OpenCollection("docs")
	if err != nil {
		t.Fatalf("reopen OpenCollection: %v", err)
	}
	checkSearch(col2, "after_reopen")
}
