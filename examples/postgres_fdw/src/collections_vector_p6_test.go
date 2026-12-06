package main

import (
	"context"
	"math"
	"math/rand"
	"sort"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
)

func makeUnitVecP6(rng *rand.Rand, dim int) []float32 {
	v := make([]float32, dim)
	var normSq float64
	for d := 0; d < dim; d++ {
		x := float32(rng.NormFloat64())
		v[d] = x
		normSq += float64(x) * float64(x)
	}
	if normSq == 0 {
		v[0] = 1
		return v
	}
	inv := float32(1.0 / math.Sqrt(normSq))
	for d := 0; d < dim; d++ {
		v[d] *= inv
	}
	return v
}

func runQuantizedVectorQueryP6(
	t *testing.T,
	ctx context.Context,
	entry *collEntry,
	q []float32,
	topK int,
	mode collections.VectorIndexQueryMode,
	qIdx string,
	rerank int,
) []int64 {
	t.Helper()
	plan := query.QueryPlan{
		CollectionName: entry.spec.Store,
		VectorSearch: &query.VectorSearchSpec{
			IndexName:                 entry.vectorIndexName,
			Query:                     q,
			TopK:                      topK,
			QueryMode:                 mode,
			QuantizedIndexName:        qIdx,
			QuantizedRerankCandidates: rerank,
		},
		PostProject: []query.NamedExpr{
			{Name: "id", Expr: query.Field("id")},
		},
		Limit: topK,
	}
	cp, err := query.Compile(entry.col, nil, plan, query.QueryOptions{})
	if err != nil {
		t.Fatalf("query.Compile: %v", err)
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		t.Fatalf("cp.Execute: %v", err)
	}
	out := make([]int64, 0, len(res.Rows))
	for _, r := range res.Rows {
		out = append(out, r.Values[0].I64)
	}
	return out
}

func TestVectorQuantCodecsMultiMetricAndRepresentation(t *testing.T) {
	ctx := context.Background()

	// 1. Verify all new quantized codecs parse, open, rebuild, and search cleanly.
	for _, tc := range []struct {
		opt       string
		wantName  string
		wantCodec string
		metric    string
	}{
		{opt: "rabitq_1bit_fastscan", wantName: "rabitq_1bit_fastscan", wantCodec: collections.QuantizedVectorCodecRaBitQ1BitFastScan, metric: "cosine"},
		{opt: "fastscan", wantName: "rabitq_1bit_fastscan", wantCodec: collections.QuantizedVectorCodecRaBitQ1BitFastScan, metric: "cosine"},
		{opt: "sq4", wantName: "sq4", wantCodec: collections.QuantizedVectorCodecSQ4, metric: "cosine"},
		{opt: "fp8_e4m3", wantName: "fp8_e4m3", wantCodec: collections.QuantizedVectorCodecFP8E4M3, metric: "cosine"},
		{opt: "fp8", wantName: "fp8_e4m3", wantCodec: collections.QuantizedVectorCodecFP8E4M3, metric: "cosine"},
		{opt: "scalar_u8", wantName: "scalar_u8", wantCodec: collections.QuantizedVectorCodecScalarU8, metric: "l2"},
		{opt: "scalar_u8", wantName: "scalar_u8", wantCodec: collections.QuantizedVectorCodecScalarU8, metric: "ip"},
	} {
		t.Run(tc.opt+"_"+tc.metric, func(t *testing.T) {
			defs, norm, err := parseVectorQuantOpt(tc.opt)
			if err != nil {
				t.Fatalf("parseVectorQuantOpt(%q): %v", tc.opt, err)
			}
			if len(defs) != 1 || defs[0].Name != tc.wantName || defs[0].Codec != tc.wantCodec || norm != tc.wantName {
				t.Fatalf("parseVectorQuantOpt(%q) = %+v (norm=%q), want name=%q codec=%q", tc.opt, defs, norm, tc.wantName, tc.wantCodec)
			}

			dir := t.TempDir()
			owner, err := openFDWOwner(dir)
			if err != nil {
				t.Fatalf("openFDWOwner: %v", err)
			}
			defer func() { _ = owner.Close() }()

			const (
				n   = 128
				dim = 32
			)
			spec := fdwTableSpec{
				Store:                  "vec_" + tc.wantName + "_" + tc.metric,
				Engine:                 wireEngineVector,
				PKIdx:                  0,
				VectorCol:              "emb",
				VectorDim:              dim,
				VectorMetric:           tc.metric,
				VectorQuant:            tc.opt,
				VectorRerankCandidates: 32,
				VectorM:                8,
				VectorEfConstruction:   32,
				Columns: []fdwColumnSpec{
					{Name: "id", Type: colTypeInt8, NotNull: true},
					{Name: "emb", Type: colTypeFloat4Array, NotNull: true},
				},
			}
			entry, _, err := owner.openOrCreateCollection(spec, false)
			if err != nil {
				t.Fatalf("openOrCreateCollection: %v", err)
			}

			rng := rand.New(rand.NewSource(6571))
			ids := make([][]byte, n)
			ops := make([]stagedMutOp, n)
			vecs := make([][]float32, n)
			for i := 0; i < n; i++ {
				pk, _ := encodePKBytes(colTypeInt8, collCell{i64: int64(i + 1)})
				ids[i] = pk
				v := makeUnitVecP6(rng, dim)
				if tc.metric == "l2" || tc.metric == "ip" {
					scale := float32(0.5 + float64(i%5)*0.25)
					for d := range v {
						v[d] *= scale
					}
				}
				vecs[i] = v
				ops[i] = stagedMutOp{cells: []collCell{{i64: int64(i + 1)}, {vec: v}}}
			}
			if err := insertCellsBatch(entry, ids, ops); err != nil {
				t.Fatalf("insertCellsBatch: %v", err)
			}
			if err := rebuildEntryVectorIndexLocked(ctx, entry); err != nil {
				t.Fatalf("RebuildVectorIndex: %v", err)
			}

			q := makeUnitVecP6(rng, dim)
			mode, qIdx, rerank, err := resolveVectorQueryModeOptions(entry.spec, "quantized_rerank", tc.opt, 32, 10)
			if err != nil {
				t.Fatalf("resolveVectorQueryModeOptions: %v", err)
			}
			gotIDs := runQuantizedVectorQueryP6(t, ctx, entry, q, 10, mode, qIdx, rerank)
			if len(gotIDs) != 10 {
				t.Fatalf("SearchVector returned %d hits, want 10", len(gotIDs))
			}

			if tc.metric == "l2" || tc.metric == "ip" {
				type scored struct {
					id   int64
					dist float64
				}
				all := make([]scored, n)
				for i, v := range vecs {
					var dist float64
					if tc.metric == "l2" {
						var s float64
						for d := 0; d < dim; d++ {
							df := float64(q[d] - v[d])
							s += df * df
						}
						dist = math.Sqrt(s)
					} else {
						var dot float64
						for d := 0; d < dim; d++ {
							dot += float64(q[d]) * float64(v[d])
						}
						dist = -dot
					}
					all[i] = scored{id: int64(i + 1), dist: dist}
				}
				sort.Slice(all, func(i, j int) bool { return all[i].dist < all[j].dist })
				topTruth := make(map[int64]struct{}, 10)
				for i := 0; i < 10; i++ {
					topTruth[all[i].id] = struct{}{}
				}
				matched := 0
				for _, id := range gotIDs {
					if _, in := topTruth[id]; in {
						matched++
					}
				}
				if matched < 8 {
					t.Fatalf("metric=%s quantized_rerank recall@10=%d/10, want >= 8/10", tc.metric, matched)
				}
			}
		})
	}

	// 2. Verify vector_representation='cosine_normalized_f32_v1' full lifecycle.
	t.Run("cosine_normalized_f32_v1_lifecycle", func(t *testing.T) {
		dir := t.TempDir()
		owner, err := openFDWOwner(dir)
		if err != nil {
			t.Fatalf("openFDWOwner: %v", err)
		}
		cs := newCollSession(owner)

		const (
			n   = 100
			dim = 32
		)
		var req []byte
		req = append(req, 0) // flags
		req = appendU16Str(req, "vec_rep_v1")
		req = append(req, wireEngineVector)
		req = le.AppendUint16(req, 0) // pkIdx
		req = appendU16Str(req, "")   // docFormat
		req = appendU16Str(req, "cat")
		req = appendU16Str(req, "") // columnsOpt
		req = appendU16Str(req, "") // sortKeyOpt
		req = appendU16Str(req, "emb")
		req = le.AppendUint32(req, dim)
		req = appendU16Str(req, "cosine")
		req = le.AppendUint16(req, 3)
		req = appendU16Str(req, "id")
		req = append(req, colTypeInt8, 1)
		req = appendU16Str(req, "cat")
		req = append(req, colTypeText, 1)
		req = appendU16Str(req, "emb")
		req = append(req, colTypeFloat4Array, 1)
		req = appendU16Str(req, "scalar_u8")
		req = le.AppendUint32(req, 32)
		req = le.AppendUint32(req, 8)
		req = le.AppendUint32(req, 32)
		req = appendU16Str(req, "cosine_normalized_f32_v1")

		resp, err := cs.handleOpen(req, nil)
		if err != nil {
			t.Fatalf("handleOpen(cosine_normalized_f32_v1): %v", err)
		}
		if len(resp) != 4 {
			t.Fatalf("handleOpen resp len=%d want 4", len(resp))
		}
		tid := le.Uint32(resp)
		entry := cs.handles[tid]
		if entry == nil {
			t.Fatalf("table %d not opened", tid)
		}
		if entry.spec.VectorRepresentation != "cosine_normalized_f32_v1" {
			t.Fatalf("spec.VectorRepresentation=%q want cosine_normalized_f32_v1", entry.spec.VectorRepresentation)
		}
		meta := entry.col.Meta()
		if len(meta.VectorIndexes) != 1 || meta.VectorIndexes[0].Representation != collections.VectorIndexRepresentationCosineNormalizedF32V1 {
			t.Fatalf("meta.VectorIndexes[0].Representation=%q want cosine_normalized_f32_v1", meta.VectorIndexes[0].Representation)
		}

		rng := rand.New(rand.NewSource(6572))
		ids := make([][]byte, n)
		ops := make([]stagedMutOp, n)
		vecs := make([][]float32, n)
		for i := 0; i < n; i++ {
			pk, _ := encodePKBytes(colTypeInt8, collCell{i64: int64(i + 1)})
			ids[i] = pk
			v := makeUnitVecP6(rng, dim)
			vecs[i] = v
			ops[i] = stagedMutOp{cells: []collCell{{i64: int64(i + 1)}, {str: "c0"}, {vec: v}}}
		}
		if err := insertCellsBatch(entry, ids, ops); err != nil {
			t.Fatalf("insertCellsBatch: %v", err)
		}

		// Pre-flush Get must round-trip the vector.
		raw0, err := entry.col.Get(ids[0])
		if err != nil || raw0 == nil {
			t.Fatalf("pre-flush Get(1): raw=%v err=%v", raw0 != nil, err)
		}
		cells0, err := cs.decodeStoredDocumentForEntry(entry, raw0)
		if err != nil || len(cells0[2].vec) != dim {
			t.Fatalf("pre-flush decode: err=%v len=%d", err, len(cells0[2].vec))
		}
		for d := 0; d < dim; d++ {
			if math.Abs(float64(cells0[2].vec[d]-vecs[0][d])) > 1e-5 {
				t.Fatalf("pre-flush vec[%d]=%v want %v", d, cells0[2].vec[d], vecs[0][d])
			}
		}

		// Codex P2 regression: UPDATE with a non-unit vector must normalize via ReplaceTypedBatch.
		nonUnit := make([]float32, dim)
		nonUnit[0] = 3.0
		nonUnit[1] = 4.0
		updOp := stagedMutOp{
			op:    collMutUpdate,
			oldPK: ids[0],
			newPK: ids[0],
			cells: []collCell{{i64: 1}, {str: "c0"}, {vec: nonUnit}},
		}
		if err := cs.applyOpsToCollection(entry, []stagedMutOp{updOp}, nil, nil); err != nil {
			t.Fatalf("UPDATE non-unit vector failed: %v", err)
		}
		rawUpd, err := entry.col.Get(ids[0])
		if err != nil || rawUpd == nil {
			t.Fatalf("Get after UPDATE: raw=%v err=%v", rawUpd != nil, err)
		}
		cellsUpd, err := cs.decodeStoredDocumentForEntry(entry, rawUpd)
		if err != nil || math.Abs(float64(cellsUpd[2].vec[0]-0.6)) > 1e-5 || math.Abs(float64(cellsUpd[2].vec[1]-0.8)) > 1e-5 {
			t.Fatalf("UPDATE non-unit vector not normalized: got[0..1]=%v err=%v", cellsUpd[2].vec[:2], err)
		}

		// Codex P1 regression: DELETE followed by commit-time sync failure must roll back via typed admission.
		delOp := stagedMutOp{op: collMutDelete, oldPK: ids[0]}
		simFail := context.DeadlineExceeded
		if err := cs.applyOpsToCollection(entry, []stagedMutOp{delOp}, nil, func() error { return simFail }); err == nil {
			t.Fatalf("expected simulated durability failure on DELETE")
		} else if strings.Contains(err.Error(), "rollback restore failed") {
			t.Fatalf("DELETE rollback restore failed: %v", err)
		}
		rawRestored, err := entry.col.Get(ids[0])
		if err != nil || rawRestored == nil {
			t.Fatalf("Get after rolled-back DELETE: raw=%v err=%v", rawRestored != nil, err)
		}

		// Rebuild HNSW + scalar_u8 quantized index.
		if err := rebuildEntryVectorIndexLocked(ctx, entry); err != nil {
			t.Fatalf("RebuildVectorIndex: %v", err)
		}

		gotIDs := runQuantizedVectorQueryP6(t, ctx, entry, vecs[7], 5, collections.VectorIndexQueryModeQuantizedRerank, "scalar_u8", 32)
		if len(gotIDs) != 5 || gotIDs[0] != 8 {
			t.Fatalf("post-rebuild top1=%v want 8", gotIDs)
		}

		// Post-rebuild live write + incremental rebuild for canonical normalized topology pack.
		liveVec := makeUnitVecP6(rng, dim)
		livePK, _ := encodePKBytes(colTypeInt8, collCell{i64: int64(n + 1)})
		if err := insertCellsBatch(entry, [][]byte{livePK}, []stagedMutOp{{cells: []collCell{{i64: int64(n + 1)}, {str: "c0"}, {vec: liveVec}}}}); err != nil {
			t.Fatalf("post-rebuild live insert: %v", err)
		}
		if err := rebuildEntryVectorIndexLocked(ctx, entry); err != nil {
			t.Fatalf("second RebuildVectorIndex: %v", err)
		}
		liveIDs := runQuantizedVectorQueryP6(t, ctx, entry, liveVec, 5, collections.VectorIndexQueryModeQuantizedRerank, "scalar_u8", 32)
		if len(liveIDs) == 0 || liveIDs[0] != int64(n+1) {
			t.Fatalf("post-second-rebuild top1=%v want %d", liveIDs, n+1)
		}

		// Close and reopen owner, verify persisted spec + query works after restart.
		cs.abort()
		if err := owner.Close(); err != nil {
			t.Fatalf("owner.Close: %v", err)
		}
		owner2, err := openFDWOwner(dir)
		if err != nil {
			t.Fatalf("reopen openFDWOwner: %v", err)
		}
		defer func() { _ = owner2.Close() }()
		cs2 := newCollSession(owner2)
		defer cs2.abort()
		resp2, err := cs2.handleOpen(req, nil)
		if err != nil {
			t.Fatalf("reopen handleOpen: %v", err)
		}
		entry2 := cs2.handles[le.Uint32(resp2)]
		reopenIDs := runQuantizedVectorQueryP6(t, ctx, entry2, liveVec, 5, collections.VectorIndexQueryModeQuantizedRerank, "scalar_u8", 32)
		if len(reopenIDs) == 0 || reopenIDs[0] != int64(n+1) {
			t.Fatalf("reopen top1=%v want %d", reopenIDs, n+1)
		}
	})

	// 3. Negative validation checks for vector_representation.
	t.Run("vector_representation_validation", func(t *testing.T) {
		badSpecs := []struct {
			name string
			spec fdwTableSpec
			want string
		}{
			{
				name: "non_vector_engine_no_vec_col",
				spec: fdwTableSpec{
					Store:                "bad_row",
					Engine:               wireEngineRow,
					VectorRepresentation: "cosine_normalized_f32_v1",
					Columns:              []fdwColumnSpec{{Name: "id", Type: colTypeInt8, NotNull: true}},
				},
				want: "requires vector_col",
			},
			{
				name: "l2_metric_rejected",
				spec: fdwTableSpec{
					Store:                "bad_l2",
					Engine:               wireEngineVector,
					VectorCol:            "emb",
					VectorDim:            8,
					VectorMetric:         "l2",
					VectorRepresentation: "cosine_normalized_f32_v1",
					Columns: []fdwColumnSpec{
						{Name: "id", Type: colTypeInt8, NotNull: true},
						{Name: "emb", Type: colTypeFloat4Array, NotNull: true},
					},
				},
				want: "requires metric='cosine'",
			},
			{
				name: "nullable_vector_col_rejected",
				spec: fdwTableSpec{
					Store:                "bad_null",
					Engine:               wireEngineVector,
					VectorCol:            "emb",
					VectorDim:            8,
					VectorMetric:         "cosine",
					VectorRepresentation: "cosine_normalized_f32_v1",
					Columns: []fdwColumnSpec{
						{Name: "id", Type: colTypeInt8, NotNull: true},
						{Name: "emb", Type: colTypeFloat4Array, NotNull: false},
					},
				},
				want: "NOT NULL",
			},
		}
		for _, tc := range badSpecs {
			_, err := normalizeTableSpec(tc.spec)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("%s: normalizeTableSpec err=%v, want substring %q", tc.name, err, tc.want)
			}
		}
	})

	// 4. Verify engine='hybrid' with columnar + vector options works cleanly.
	t.Run("hybrid_columnar_plus_vector", func(t *testing.T) {
		dir := t.TempDir()
		owner, err := openFDWOwner(dir)
		if err != nil {
			t.Fatalf("openFDWOwner: %v", err)
		}
		defer func() { _ = owner.Close() }()

		const dim = 16
		spec := fdwTableSpec{
			Store:        "hyb_col_vec",
			Engine:       wireEngineHybrid,
			PKIdx:        0,
			ColumnsOpt:   "grp,val",
			VectorCol:    "emb",
			VectorDim:    dim,
			VectorMetric: "cosine",
			VectorQuant:  "scalar_u8",
			Columns: []fdwColumnSpec{
				{Name: "id", Type: colTypeInt8, NotNull: true},
				{Name: "grp", Type: colTypeText, NotNull: true},
				{Name: "val", Type: colTypeFloat8, NotNull: true},
				{Name: "emb", Type: colTypeFloat4Array, NotNull: true},
			},
		}
		entry, _, err := owner.openOrCreateCollection(spec, false)
		if err != nil {
			t.Fatalf("openOrCreateCollection(hybrid): %v", err)
		}
		rng := rand.New(rand.NewSource(6574))
		ids := make([][]byte, 32)
		ops := make([]stagedMutOp, 32)
		vecs := make([][]float32, 32)
		for i := 0; i < 32; i++ {
			pk, _ := encodePKBytes(colTypeInt8, collCell{i64: int64(i + 1)})
			ids[i] = pk
			v := makeUnitVecP6(rng, dim)
			vecs[i] = v
			ops[i] = stagedMutOp{cells: []collCell{{i64: int64(i + 1)}, {str: "g0"}, {f64: float64(i + 1)}, {vec: v}}}
		}
		if err := insertCellsBatch(entry, ids, ops); err != nil {
			t.Fatalf("hybrid insertCellsBatch: %v", err)
		}
		if err := rebuildEntryVectorIndexLocked(ctx, entry); err != nil {
			t.Fatalf("hybrid RebuildVectorIndex: %v", err)
		}
		gotIDs := runQuantizedVectorQueryP6(t, ctx, entry, vecs[3], 5, collections.VectorIndexQueryModeQuantizedRerank, "scalar_u8", 16)
		if len(gotIDs) != 5 || gotIDs[0] != 4 {
			t.Fatalf("hybrid top1=%v want 4", gotIDs)
		}
	})
}
