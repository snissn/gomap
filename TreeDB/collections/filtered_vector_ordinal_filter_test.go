package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"testing"
)

func buildPreparedOrdinalFilterTestCollection(t *testing.T, totalRows, dims int) (*Collection, func(), VectorIndexDefinition, [][]byte, [][]float32) {
	t.Helper()
	rng := rand.New(rand.NewSource(6767))
	vecs := make([][]float32, totalRows)
	ids := make([][]byte, totalRows)
	docs := make([][]byte, totalRows)
	for i := 0; i < totalRows; i++ {
		v := make([]float32, dims)
		var norm2 float64
		for d := 0; d < dims; d++ {
			val := float32(rng.NormFloat64())
			v[d] = val
			norm2 += float64(val) * float64(val)
		}
		inv := float32(1.0 / math.Sqrt(norm2))
		for d := 0; d < dims; d++ {
			v[d] *= inv
		}
		vecs[i] = v
		ids[i] = []byte(fmt.Sprintf("doc-%05d", i))
		docs[i] = encodeFilteredVectorTestDoc(t, DocumentFormatJSON, string(ids[i]), fmt.Sprintf("b%d", i%10), i, "body", v)
	}

	def := VectorIndexDefinition{
		Name:           "emb_idx",
		Field:          "embedding",
		Dimensions:     dims,
		Metric:         VectorMetricCosine,
		M:              16,
		EfConstruction: 100,
		EfSearch:       64,
		Encoding:       VectorIndexEncodingFloat32,
		Strategy:       VectorIndexStrategyColumnGraph,
		QuantizedIndexes: []QuantizedVectorIndexDefinition{
			{Name: "float16", Codec: QuantizedVectorCodecFloat16, Version: 1},
			{Name: "scalar_u8", Codec: QuantizedVectorCodecScalarU8, Version: 1},
			{Name: "sq4", Codec: QuantizedVectorCodecSQ4, Version: 1},
		},
	}
	_, d, col, def := openColumnGraphRebuildTestCollectionWithDefV2A(t, t.TempDir(), def, nil)
	cleanup := func() {
		_ = col.manager.Close()
		_ = d.Close()
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		cleanup()
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		cleanup()
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	return col, cleanup, def, ids, vecs
}

func assertFilteredResponsesEqual(t *testing.T, label string, got, want VectorIndexSearchResponse) {
	t.Helper()
	if got.Stats.FilteredRoute != want.Stats.FilteredRoute {
		t.Fatalf("%s: FilteredRoute=%v want %v", label, got.Stats.FilteredRoute, want.Stats.FilteredRoute)
	}
	if got.Stats.FilteredEligibleDocs != want.Stats.FilteredEligibleDocs {
		t.Fatalf("%s: FilteredEligibleDocs=%d want %d", label, got.Stats.FilteredEligibleDocs, want.Stats.FilteredEligibleDocs)
	}
	if len(got.Results) != len(want.Results) {
		t.Fatalf("%s: len(Results)=%d want %d", label, len(got.Results), len(want.Results))
	}
	for i := range want.Results {
		if !bytes.Equal(got.Results[i].ID, want.Results[i].ID) {
			t.Fatalf("%s: result[%d].ID=%q want %q", label, i, got.Results[i].ID, want.Results[i].ID)
		}
		if math.Abs(got.Results[i].Score-want.Results[i].Score) > 1e-6 {
			t.Fatalf("%s: result[%d].Score=%v want %v", label, i, got.Results[i].Score, want.Results[i].Score)
		}
		if !bytes.Equal(got.Results[i].Document, want.Results[i].Document) {
			t.Fatalf("%s: result[%d].Document mismatch", label, i)
		}
	}
}

func TestPreparedVectorOrdinalFilterParityAllCodecsAndRoutes(t *testing.T) {
	ctx := context.Background()
	const (
		totalRows = 600
		dims      = 32
		topK      = 10
	)
	col, cleanup, def, ids, vecs := buildPreparedOrdinalFilterTestCollection(t, totalRows, dims)
	defer cleanup()

	prevThresh := filteredVectorExactBitmapThresholdForTest
	filteredVectorExactBitmapThresholdForTest = 25
	t.Cleanup(func() { filteredVectorExactBitmapThresholdForTest = prevThresh })

	routeCases := []struct {
		name      string
		allowSet  SortedDocIDSet
		wantRoute FilteredVectorRoute
	}{
		{"ExactBitmap", NewSortedDocIDSet(ids[:20]), FilteredVectorRouteExactBitmap},
		{"BitmapGatedHNSW", NewSortedDocIDSet(ids[:120]), FilteredVectorRouteBitmapGatedHNSW},
		{"OversampledPostFilter", NewSortedDocIDSet(ids[:300]), FilteredVectorRouteOversampledPostFilter},
	}

	codecCases := []struct {
		name string
		opts VectorIndexSearchOptions
	}{
		{
			name: "fp32_exact",
			opts: VectorIndexSearchOptions{
				IndexName: def.Name,
				TopK:      topK,
				EfSearch:  64,
				QueryMode: VectorIndexQueryModeExact,
				StatsMode: VectorIndexSearchStatsModeProduction,
			},
		},
		{
			name: "float16_only",
			opts: VectorIndexSearchOptions{
				IndexName:          def.Name,
				TopK:               topK,
				EfSearch:           64,
				QueryMode:          VectorIndexQueryModeQuantizedOnly,
				QuantizedIndexName: "float16",
				StatsMode:          VectorIndexSearchStatsModeProduction,
			},
		},
		{
			name: "float16_rerank",
			opts: VectorIndexSearchOptions{
				IndexName:                 def.Name,
				TopK:                      topK,
				EfSearch:                  64,
				QueryMode:                 VectorIndexQueryModeQuantizedRerank,
				QuantizedIndexName:        "float16",
				QuantizedRerankCandidates: 40,
				StatsMode:                 VectorIndexSearchStatsModeProduction,
			},
		},
		{
			name: "scalar_u8_only",
			opts: VectorIndexSearchOptions{
				IndexName:          def.Name,
				TopK:               topK,
				EfSearch:           64,
				QueryMode:          VectorIndexQueryModeQuantizedOnly,
				QuantizedIndexName: "scalar_u8",
				StatsMode:          VectorIndexSearchStatsModeProduction,
			},
		},
		{
			name: "scalar_u8_rerank",
			opts: VectorIndexSearchOptions{
				IndexName:                 def.Name,
				TopK:                      topK,
				EfSearch:                  64,
				QueryMode:                 VectorIndexQueryModeQuantizedRerank,
				QuantizedIndexName:        "scalar_u8",
				QuantizedRerankCandidates: 40,
				StatsMode:                 VectorIndexSearchStatsModeProduction,
			},
		},
		{
			name: "sq4_only",
			opts: VectorIndexSearchOptions{
				IndexName:          def.Name,
				TopK:               topK,
				EfSearch:           64,
				QueryMode:          VectorIndexQueryModeQuantizedOnly,
				QuantizedIndexName: "sq4",
				StatsMode:          VectorIndexSearchStatsModeProduction,
			},
		},
		{
			name: "sq4_rerank",
			opts: VectorIndexSearchOptions{
				IndexName:                 def.Name,
				TopK:                      topK,
				EfSearch:                  64,
				QueryMode:                 VectorIndexQueryModeQuantizedRerank,
				QuantizedIndexName:        "sq4",
				QuantizedRerankCandidates: 40,
				StatsMode:                 VectorIndexSearchStatsModeProduction,
			},
		},
	}

	query := vecs[7]
	for _, rc := range routeCases {
		filter, err := col.PrepareVectorOrdinalFilter(def.Name, rc.allowSet)
		if err != nil {
			t.Fatalf("PrepareVectorOrdinalFilter(%s): %v", rc.name, err)
		}
		if filter.IndexName() != def.Name {
			t.Fatalf("IndexName=%q want %q", filter.IndexName(), def.Name)
		}
		if filter.AllowDocIDCount() != len(rc.allowSet.IDs) {
			t.Fatalf("AllowDocIDCount=%d want %d", filter.AllowDocIDCount(), len(rc.allowSet.IDs))
		}
		if filter.EligibleBaseCount() != len(rc.allowSet.IDs) {
			t.Fatalf("EligibleBaseCount=%d want %d", filter.EligibleBaseCount(), len(rc.allowSet.IDs))
		}
		initialCompiles := filter.recompileCount()
		if initialCompiles != 1 {
			t.Fatalf("%s: initial recompileCount=%d want 1", rc.name, initialCompiles)
		}

		for _, cc := range codecCases {
			for _, includeDocs := range []bool{false, true} {
				opts := cc.opts
				opts.Query = query
				opts.IncludeDocuments = includeDocs

				want, err := col.SearchVectorIndexFiltered(ctx, opts, rc.allowSet)
				if err != nil {
					t.Fatalf("%s/%s/docs=%v baseline SearchVectorIndexFiltered: %v", rc.name, cc.name, includeDocs, err)
				}
				if want.Stats.FilteredRoute != rc.wantRoute {
					t.Fatalf("%s/%s/docs=%v route=%v want %v", rc.name, cc.name, includeDocs, want.Stats.FilteredRoute, rc.wantRoute)
				}
				got, err := col.SearchVectorIndexWithOrdinalFilter(ctx, opts, filter)
				if err != nil {
					t.Fatalf("%s/%s/docs=%v SearchVectorIndexWithOrdinalFilter: %v", rc.name, cc.name, includeDocs, err)
				}
				assertFilteredResponsesEqual(t, fmt.Sprintf("%s/%s/docs=%v", rc.name, cc.name, includeDocs), got, want)
			}
		}

		if gotCompiles := filter.recompileCount(); gotCompiles != 1 {
			t.Fatalf("%s: steady-state recompileCount=%d want 1 (zero per-query doc-ID hashing)", rc.name, gotCompiles)
		}
	}
}

func TestPreparedVectorOrdinalFilterConcurrent8Goroutines(t *testing.T) {
	ctx := context.Background()
	const (
		totalRows  = 600
		dims       = 32
		topK       = 10
		goroutines = 8
		iters      = 25
	)
	col, cleanup, def, ids, vecs := buildPreparedOrdinalFilterTestCollection(t, totalRows, dims)
	defer cleanup()

	prevThresh := filteredVectorExactBitmapThresholdForTest
	filteredVectorExactBitmapThresholdForTest = 25
	t.Cleanup(func() { filteredVectorExactBitmapThresholdForTest = prevThresh })

	allowExact := NewSortedDocIDSet(ids[:20])
	allowGated := NewSortedDocIDSet(ids[:120])

	filterExact, err := col.PrepareVectorOrdinalFilter(def.Name, allowExact)
	if err != nil {
		t.Fatalf("PrepareVectorOrdinalFilter(exact): %v", err)
	}
	filterGated, err := col.PrepareVectorOrdinalFilter(def.Name, allowGated)
	if err != nil {
		t.Fatalf("PrepareVectorOrdinalFilter(gated): %v", err)
	}

	modes := []VectorIndexSearchOptions{
		{IndexName: def.Name, TopK: topK, EfSearch: 64, QueryMode: VectorIndexQueryModeExact, StatsMode: VectorIndexSearchStatsModeProduction},
		{IndexName: def.Name, TopK: topK, EfSearch: 64, QueryMode: VectorIndexQueryModeQuantizedRerank, QuantizedIndexName: "float16", QuantizedRerankCandidates: 40, StatsMode: VectorIndexSearchStatsModeProduction},
		{IndexName: def.Name, TopK: topK, EfSearch: 64, QueryMode: VectorIndexQueryModeQuantizedRerank, QuantizedIndexName: "scalar_u8", QuantizedRerankCandidates: 40, StatsMode: VectorIndexSearchStatsModeProduction},
		{IndexName: def.Name, TopK: topK, EfSearch: 64, QueryMode: VectorIndexQueryModeQuantizedRerank, QuantizedIndexName: "sq4", QuantizedRerankCandidates: 40, StatsMode: VectorIndexSearchStatsModeProduction},
	}

	// Precompute expected results per (filter, mode) before launching concurrent goroutines.
	query := vecs[11]
	wantExact := make([]VectorIndexSearchResponse, len(modes))
	wantGated := make([]VectorIndexSearchResponse, len(modes))
	for m, baseOpts := range modes {
		opts := baseOpts
		opts.Query = query
		var wErr error
		wantExact[m], wErr = col.SearchVectorIndexFiltered(ctx, opts, allowExact)
		if wErr != nil {
			t.Fatalf("baseline exact mode %d: %v", m, wErr)
		}
		wantGated[m], wErr = col.SearchVectorIndexFiltered(ctx, opts, allowGated)
		if wErr != nil {
			t.Fatalf("baseline gated mode %d: %v", m, wErr)
		}
	}

	var wg sync.WaitGroup
	errCh := make(chan error, goroutines*2)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				m := (worker + i) % len(modes)
				opts := modes[m]
				opts.Query = query

				resExact, err := col.SearchVectorIndexWithOrdinalFilter(ctx, opts, filterExact)
				if err != nil {
					errCh <- fmt.Errorf("worker %d iter %d exact mode %d: %w", worker, i, m, err)
					return
				}
				if len(resExact.Results) != len(wantExact[m].Results) || !bytes.Equal(resExact.Results[0].ID, wantExact[m].Results[0].ID) {
					errCh <- fmt.Errorf("worker %d iter %d exact mode %d mismatch: got %v want %v", worker, i, m, resExact.Results, wantExact[m].Results)
					return
				}

				resGated, err := col.SearchVectorIndexWithOrdinalFilter(ctx, opts, filterGated)
				if err != nil {
					errCh <- fmt.Errorf("worker %d iter %d gated mode %d: %w", worker, i, m, err)
					return
				}
				if len(resGated.Results) != len(wantGated[m].Results) || !bytes.Equal(resGated.Results[0].ID, wantGated[m].Results[0].ID) {
					errCh <- fmt.Errorf("worker %d iter %d gated mode %d mismatch: got %v want %v", worker, i, m, resGated.Results, wantGated[m].Results)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	if got := filterExact.recompileCount(); got != 1 {
		t.Fatalf("filterExact recompileCount=%d want 1", got)
	}
	if got := filterGated.recompileCount(); got != 1 {
		t.Fatalf("filterGated recompileCount=%d want 1", got)
	}
}

func TestPreparedVectorOrdinalFilterGenerationInvalidationAndMutations(t *testing.T) {
	ctx := context.Background()
	const (
		totalRows = 200
		dims      = 16
		topK      = 5
	)
	col, cleanup, def, ids, vecs := buildPreparedOrdinalFilterTestCollection(t, totalRows, dims)
	defer cleanup()

	// Include a future buffered doc ID in the allow-set before it is inserted.
	futureID := []byte("doc-99999")
	allowInput := make([][]byte, 0, 41)
	for i := 0; i < 40; i++ {
		allowInput = append(allowInput, bytes.Clone(ids[i]))
	}
	allowInput = append(allowInput, bytes.Clone(futureID))
	allowSet := NewSortedDocIDSet(allowInput)

	filter, err := col.PrepareVectorOrdinalFilter(def.Name, allowSet)
	if err != nil {
		t.Fatalf("PrepareVectorOrdinalFilter: %v", err)
	}
	// Mutating caller's input bytes must not corrupt the prepared filter.
	for i := range allowInput {
		for j := range allowInput[i] {
			allowInput[i][j] = 'X'
		}
	}

	// Build a clean reference allowSet for baseline comparisons.
	refAllowIDs := make([][]byte, 0, 41)
	for i := 0; i < 40; i++ {
		refAllowIDs = append(refAllowIDs, ids[i])
	}
	refAllowIDs = append(refAllowIDs, futureID)
	refAllowSet := NewSortedDocIDSet(refAllowIDs)

	query := vecs[3]
	opts := VectorIndexSearchOptions{
		IndexName:                 def.Name,
		Query:                     query,
		TopK:                      topK,
		EfSearch:                  64,
		QueryMode:                 VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "scalar_u8",
		QuantizedRerankCandidates: 20,
		StatsMode:                 VectorIndexSearchStatsModeProduction,
	}

	// 1) Initial steady-state search: doc-00003 should be top-1.
	got0, err := col.SearchVectorIndexWithOrdinalFilter(ctx, opts, filter)
	if err != nil {
		t.Fatalf("initial search: %v", err)
	}
	want0, err := col.SearchVectorIndexFiltered(ctx, opts, refAllowSet)
	if err != nil {
		t.Fatalf("initial baseline: %v", err)
	}
	assertFilteredResponsesEqual(t, "initial", got0, want0)
	if len(got0.Results) == 0 || !bytes.Equal(got0.Results[0].ID, ids[3]) {
		t.Fatalf("expected top-1=%q, got %v", ids[3], got0.Results)
	}

	// 2) Delete top-1 doc (doc-00003) -> tombstoned doc must NEVER be returned.
	if err := col.Delete(ids[3]); err != nil {
		t.Fatalf("Delete(%q): %v", ids[3], err)
	}
	gotDel, err := col.SearchVectorIndexWithOrdinalFilter(ctx, opts, filter)
	if err != nil {
		t.Fatalf("post-delete search: %v", err)
	}
	wantDel, err := col.SearchVectorIndexFiltered(ctx, opts, refAllowSet)
	if err != nil {
		t.Fatalf("post-delete baseline: %v", err)
	}
	assertFilteredResponsesEqual(t, "post-delete", gotDel, wantDel)
	for _, r := range gotDel.Results {
		if bytes.Equal(r.ID, ids[3]) {
			t.Fatalf("deleted doc %q was returned after tombstone", ids[3])
		}
	}
	compilesAfterDelete := filter.recompileCount()
	if compilesAfterDelete < 2 {
		t.Fatalf("expected recompile after delete, got %d", compilesAfterDelete)
	}

	// 3) Insert buffered/uncompacted doc-99999 with exact query vector -> must
	// immediately appear as top-1 via the online delta buffer.
	futureDoc := encodeFilteredVectorTestDoc(t, DocumentFormatJSON, string(futureID), "b0", 99999, "body", query)
	if _, err := col.Insert(futureID, futureDoc); err != nil {
		t.Fatalf("Insert(%q): %v", futureID, err)
	}
	gotDelta, err := col.SearchVectorIndexWithOrdinalFilter(ctx, opts, filter)
	if err != nil {
		t.Fatalf("post-insert delta search: %v", err)
	}
	wantDelta, err := col.SearchVectorIndexFiltered(ctx, opts, refAllowSet)
	if err != nil {
		t.Fatalf("post-insert delta baseline: %v", err)
	}
	assertFilteredResponsesEqual(t, "post-insert-delta", gotDelta, wantDelta)
	if len(gotDelta.Results) == 0 || !bytes.Equal(gotDelta.Results[0].ID, futureID) {
		t.Fatalf("expected buffered delta doc %q as top-1, got %v", futureID, gotDelta.Results)
	}

	// 4) RebuildVectorIndex (new base pack generation & remapped ordinals) ->
	// filter must transparently recompile to the new generation, return
	// doc-99999 from the new base pack, and reuse that compilation with zero
	// additional recompiles on subsequent queries.
	if _, err := col.RebuildVectorIndex(def.Name); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	gotRebuild, err := col.SearchVectorIndexWithOrdinalFilter(ctx, opts, filter)
	if err != nil {
		t.Fatalf("post-rebuild search: %v", err)
	}
	wantRebuild, err := col.SearchVectorIndexFiltered(ctx, opts, refAllowSet)
	if err != nil {
		t.Fatalf("post-rebuild baseline: %v", err)
	}
	assertFilteredResponsesEqual(t, "post-rebuild", gotRebuild, wantRebuild)
	if len(gotRebuild.Results) == 0 || !bytes.Equal(gotRebuild.Results[0].ID, futureID) {
		t.Fatalf("expected %q as top-1 after rebuild, got %v", futureID, gotRebuild.Results)
	}
	compilesAfterRebuild := filter.recompileCount()
	// Repeated searches after rebuild must NOT recompile again.
	for i := 0; i < 5; i++ {
		again, err := col.SearchVectorIndexWithOrdinalFilter(ctx, opts, filter)
		if err != nil {
			t.Fatalf("post-rebuild repeat %d: %v", i, err)
		}
		assertFilteredResponsesEqual(t, fmt.Sprintf("post-rebuild-repeat-%d", i), again, wantRebuild)
	}
	if got := filter.recompileCount(); got != compilesAfterRebuild {
		t.Fatalf("post-rebuild steady-state recompileCount=%d want %d", got, compilesAfterRebuild)
	}
}

func TestPreparedVectorOrdinalFilterValidationErrors(t *testing.T) {
	ctx := context.Background()
	col1, cleanup1, def, ids, vecs := buildPreparedOrdinalFilterTestCollection(t, 64, 16)
	defer cleanup1()
	col2, cleanup2, _, _, _ := buildPreparedOrdinalFilterTestCollection(t, 64, 16)
	defer cleanup2()

	if _, err := col1.PrepareVectorOrdinalFilter("missing_idx", NewSortedDocIDSet(ids[:10])); !errors.Is(err, ErrIndexNotFound) {
		t.Fatalf("missing index err=%v want ErrIndexNotFound", err)
	}

	filter, err := col1.PrepareVectorOrdinalFilter(def.Name, NewSortedDocIDSet(ids[:10]))
	if err != nil {
		t.Fatalf("PrepareVectorOrdinalFilter: %v", err)
	}

	// Nil filter
	if _, err := col1.SearchVectorIndexWithOrdinalFilter(ctx, VectorIndexSearchOptions{IndexName: def.Name, Query: vecs[0], TopK: 5}, nil); err == nil {
		t.Fatalf("expected error for nil filter")
	}

	// Wrong collection
	if _, err := col2.SearchVectorIndexWithOrdinalFilter(ctx, VectorIndexSearchOptions{IndexName: def.Name, Query: vecs[0], TopK: 5}, filter); !errors.Is(err, ErrVectorIndexSnapshotMismatch) {
		t.Fatalf("wrong collection err=%v want ErrVectorIndexSnapshotMismatch", err)
	}

	// Wrong index name
	if _, err := col1.SearchVectorIndexWithOrdinalFilter(ctx, VectorIndexSearchOptions{IndexName: "other_idx", Query: vecs[0], TopK: 5}, filter); !errors.Is(err, ErrVectorIndexSnapshotMismatch) {
		t.Fatalf("wrong index name err=%v want ErrVectorIndexSnapshotMismatch", err)
	}

	// Empty opts.IndexName defaults to filter.IndexName()
	resp, err := col1.SearchVectorIndexWithOrdinalFilter(ctx, VectorIndexSearchOptions{Query: vecs[0], TopK: 5}, filter)
	if err != nil {
		t.Fatalf("empty opts.IndexName should default to filter index: %v", err)
	}
	if len(resp.Results) == 0 {
		t.Fatalf("expected non-empty results with defaulted IndexName")
	}

	// Empty allow-set returns 0 results cleanly
	emptyFilter, err := col1.PrepareVectorOrdinalFilter(def.Name, SortedDocIDSet{})
	if err != nil {
		t.Fatalf("PrepareVectorOrdinalFilter(empty): %v", err)
	}
	emptyResp, err := col1.SearchVectorIndexWithOrdinalFilter(ctx, VectorIndexSearchOptions{IndexName: def.Name, Query: vecs[0], TopK: 5}, emptyFilter)
	if err != nil {
		t.Fatalf("empty filter search: %v", err)
	}
	if len(emptyResp.Results) != 0 {
		t.Fatalf("expected 0 results for empty filter, got %d", len(emptyResp.Results))
	}
}

func TestPlanFilteredVectorRouteForScoreBytes(t *testing.T) {
	// 500k x 128D FLT10% (50,000 eligible):
	// - scalar_u8 (128B/vec -> 6.4 MiB <= 8 MiB) chooses ExactBitmap
	// - sq4 (64B/vec -> 3.2 MiB <= 8 MiB) chooses ExactBitmap
	// - exact FP32 (512B/vec -> 25.6 MiB > 16 MiB) chooses BitmapGatedHNSW
	if p := planFilteredVectorRouteForScoreBytes(50000, 500000, 10, 64, 128, true); p.route != FilteredVectorRouteExactBitmap {
		t.Fatalf("500k x 128D scalar_u8 FLT10%%: got %v want ExactBitmap", p.route)
	}
	if p := planFilteredVectorRouteForScoreBytes(50000, 500000, 10, 64, 64, true); p.route != FilteredVectorRouteExactBitmap {
		t.Fatalf("500k x 128D sq4 FLT10%%: got %v want ExactBitmap", p.route)
	}
	if p := planFilteredVectorRouteForScoreBytes(50000, 500000, 10, 64, 512, false); p.route != FilteredVectorRouteBitmapGatedHNSW {
		t.Fatalf("500k x 128D exact FP32 FLT10%%: got %v want BitmapGatedHNSW", p.route)
	}
	// 1M x 128D FLT10% (100,000 eligible):
	// - sq4 (64B/vec -> 6.4 MiB <= 8 MiB) chooses ExactBitmap
	// - scalar_u8 (128B/vec -> 12.8 MiB > 8 MiB) chooses BitmapGatedHNSW
	if p := planFilteredVectorRouteForScoreBytes(100000, 1000000, 10, 64, 64, true); p.route != FilteredVectorRouteExactBitmap {
		t.Fatalf("1M x 128D sq4 FLT10%%: got %v want ExactBitmap", p.route)
	}
	if p := planFilteredVectorRouteForScoreBytes(100000, 1000000, 10, 64, 128, true); p.route != FilteredVectorRouteBitmapGatedHNSW {
		t.Fatalf("1M x 128D scalar_u8 FLT10%%: got %v want BitmapGatedHNSW", p.route)
	}
	// 100k x 768D FLT10% (10,000 eligible):
	// - scalar_u8 (768B/vec -> 7.68 MiB <= 8 MiB) chooses ExactBitmap
	if p := planFilteredVectorRouteForScoreBytes(10000, 100000, 10, 96, 768, true); p.route != FilteredVectorRouteExactBitmap {
		t.Fatalf("100k x 768D scalar_u8 FLT10%%: got %v want ExactBitmap", p.route)
	}
	// Verify helper bytes/vec mapping.
	def := VectorIndexDefinition{
		Dimensions: 768,
		QuantizedIndexes: []QuantizedVectorIndexDefinition{
			{Name: "scalar_u8", Codec: QuantizedVectorCodecScalarU8},
			{Name: "sq4", Codec: QuantizedVectorCodecSQ4},
			{Name: "rabitq_1bit_fastscan", Codec: QuantizedVectorCodecRaBitQ1BitFastScan},
			{Name: "float16", Codec: QuantizedVectorCodecFloat16},
		},
	}
	for _, tc := range []struct {
		mode  columnVectorGraphNativeSearchQueryMode
		qName string
		wantB int
		wantQ bool
	}{
		{columnVectorGraphNativeSearchQueryModeExact, "", 3072, false},
		{columnVectorGraphNativeSearchQueryModeQuantizedRerank, "scalar_u8", 768, true},
		{columnVectorGraphNativeSearchQueryModeQuantizedRerank, "sq4", 384, true},
		{columnVectorGraphNativeSearchQueryModeQuantizedRerank, "rabitq_1bit_fastscan", 96, true},
		{columnVectorGraphNativeSearchQueryModeQuantizedRerank, "float16", 1536, true},
	} {
		b, q := filteredVectorScoreBytesPerVec(def, tc.mode, tc.qName)
		if b != tc.wantB || q != tc.wantQ {
			t.Fatalf("filteredVectorScoreBytesPerVec(%v,%q) = (%d,%v) want (%d,%v)", tc.mode, tc.qName, b, q, tc.wantB, tc.wantQ)
		}
	}
}
