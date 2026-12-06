package documentservice

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/workstats"
)

type cancelAfterContextChecks struct {
	context.Context
	checks, cancelAfter int
}

func (ctx *cancelAfterContextChecks) Err() error {
	ctx.checks++
	if ctx.checks >= ctx.cancelAfter {
		return context.Canceled
	}
	return nil
}

func TestServiceTypedInputOwnership(t *testing.T) {
	svc, db := newTestService(t)
	defer db.Close()
	req := CreateIndexRequest{Name: "typed", Dimension: 8, TypedInput: true,
		VectorIndexOptions: &BenchmarkVectorIndexOptions{Strategy: collections.VectorIndexStrategyColumnGraph},
		ScalarFields:       []ScalarFieldDeclaration{{Field: "meta.user_id", ValueType: ScalarFieldString}, {Field: "meta.fpath", ValueType: ScalarFieldString}},
	}
	info, err := svc.CreateIndex(context.Background(), req)
	if err != nil || !info.TypedInput {
		t.Fatalf("typed create info=%+v err=%v", info, err)
	}
	col, _, err := svc.openIndex(context.Background(), req.Name, 0)
	if err != nil {
		t.Fatal(err)
	}
	meta := col.Meta()
	if !serviceUsesTypedInput(meta) || meta.Options.ColumnStore.RetainedPayload != collections.ColumnRetainedPayloadNonColumn || len(meta.TextIndexes) != 1 {
		t.Fatalf("typed schema=%+v", meta)
	}
	// Independent service handles derive selection from persistent metadata.
	other := New(collections.NewCollectionManager(db))
	defer other.Close()
	if info, err := other.OpenIndex(context.Background(), req.Name); err != nil || !info.TypedInput {
		t.Fatalf("independent open info=%+v err=%v", info, err)
	}
	if _, err := other.CreateIndex(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	req.TypedInput = false
	if _, err := other.CreateIndex(context.Background(), req); ErrorCodeOf(err) != CodeConflict {
		t.Fatalf("silent ownership downgrade: %v", err)
	}
	// Initial typed load is separate from explicit graph build/admission.
	doc := Document{ID: "a", Content: "alpha", Embedding: []float32{1, 0, 0, 0, 0, 0, 0, 0}, Meta: map[string]any{"user_id": "u", "fpath": "/a", "extra": "residual"}}
	if out, err := svc.UpsertDocuments(context.Background(), req.Name, UpsertDocumentsRequest{Documents: []Document{doc}, DeferVectorIndexRebuild: true}); err != nil || out.Inserted != 1 {
		t.Fatalf("typed load: %+v %v", out, err)
	}
}

func TestServiceReplaceSourceByIDLifecycle(t *testing.T) {
	requireTypedServiceServingTest(t)
	svc, db := newTestService(t)
	defer db.Close()
	defer svc.Close()
	ctx := context.Background()
	info, err := svc.CreateIndex(ctx, CreateIndexRequest{
		Name: "typed-source-replace", Dimension: 2, TypedInput: true,
		VectorIndexOptions: &BenchmarkVectorIndexOptions{Strategy: collections.VectorIndexStrategyColumnGraph},
		ScalarFields:       []ScalarFieldDeclaration{{Field: "meta.user_id", ValueType: ScalarFieldString}},
	})
	if err != nil {
		t.Fatal(err)
	}
	docs := make([]Document, 5)
	deleteIDs := append(make([]string, 0, 6), "missing")
	for i := range docs {
		docs[i] = Document{ID: fmt.Sprintf("source#%d", i), Content: "obsolete", Embedding: []float32{1, float32(i + 1)}, Meta: map[string]any{"user_id": "old"}}
		deleteIDs = append(deleteIDs, docs[i].ID)
	}
	if _, err := svc.UpsertDocuments(ctx, info.Name, UpsertDocumentsRequest{ExpectedGeneration: info.Generation, Documents: docs, DeferVectorIndexRebuild: true}); err != nil {
		t.Fatal(err)
	}
	serving := typedServiceTestOptions()
	if _, err := svc.OptimizeIndex(ctx, info.Name, OptimizeIndexRequest{ExpectedGeneration: info.Generation, ColumnGraphAction: "build", ColumnGraphServing: &serving}); err != nil {
		t.Fatal(err)
	}
	for name, request := range map[string]ReplaceSourceByIDRequest{
		"missing generation": {DeleteIDs: []string{"source#0"}},
		"stale generation":   {ExpectedGeneration: info.Generation + 1, DeleteIDs: []string{"source#0"}},
		"duplicate delete":   {ExpectedGeneration: info.Generation, DeleteIDs: []string{"source#0", "source#0"}},
		"duplicate live":     {ExpectedGeneration: info.Generation, DeleteIDs: []string{"source#0"}, Documents: []Document{docs[0], docs[0]}},
		"outside scope":      {ExpectedGeneration: info.Generation, Documents: []Document{{ID: "source#0", Content: "conflict", Embedding: []float32{1, 0}, Meta: map[string]any{"user_id": "new"}}}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := svc.ReplaceSourceByID(ctx, info.Name, request); err == nil {
				t.Fatal("invalid source replacement accepted")
			}
			if got, err := svc.CountDocuments(ctx, info.Name, CountDocumentsRequest{ExpectedGeneration: info.Generation}); err != nil || got.Count != 5 {
				t.Fatalf("rejected replacement changed count=%+v err=%v", got, err)
			}
		})
	}
	live := []Document{
		{ID: "source#0", Content: "fresh", Embedding: []float32{1, 0}, Meta: map[string]any{"user_id": "keep"}},
		{ID: "source#1", Content: "fresh", Embedding: []float32{0, 1}, Meta: map[string]any{"user_id": "keep"}},
	}
	var replaced ReplaceSourceByIDResponse
	postJSON(t, NewHandler(svc), "/v1/indexes/typed-source-replace/documents/replace_source_by_id", ReplaceSourceByIDRequest{
		ExpectedGeneration: info.Generation, DeleteIDs: deleteIDs, Documents: live,
	}, http.StatusOK, &replaced)
	if replaced.DeletedCount != 5 || replaced.InsertedCount != 2 || replaced.Index.Generation != info.Generation {
		t.Fatalf("replacement response=%+v", replaced)
	}
	if _, err := svc.OptimizeIndex(ctx, info.Name, OptimizeIndexRequest{ExpectedGeneration: info.Generation, ColumnGraphAction: "ensure", ColumnGraphServing: &serving}); err != nil {
		t.Fatal(err)
	}
	if got, err := svc.CountDocuments(ctx, info.Name, CountDocumentsRequest{ExpectedGeneration: info.Generation}); err != nil || got.Count != 2 {
		t.Fatalf("count after shrink=%+v err=%v", got, err)
	}
	if got, err := svc.SearchKeyword(ctx, info.Name, KeywordSearchRequest{ExpectedGeneration: info.Generation, Query: "obsolete", TopK: 8}); err != nil || len(got.Documents) != 0 {
		t.Fatalf("stale lexical result=%+v err=%v", got, err)
	}
	filter := &Filter{Field: "meta.user_id", Operator: "==", Value: "keep"}
	if got, err := svc.FilterDocuments(ctx, info.Name, FilterDocumentsRequest{ExpectedGeneration: info.Generation, Filter: filter}); err != nil || len(got.Documents) != 2 {
		t.Fatalf("scalar replacement result=%+v err=%v", got, err)
	}
	if got, err := svc.SearchDenseVector(ctx, info.Name, DenseVectorSearchRequest{ExpectedGeneration: info.Generation, QueryEmbedding: []float32{1, 0}, TopK: 8, Route: RouteAnn}); err != nil || len(got.Documents) != 2 {
		t.Fatalf("dense replacement result=%+v err=%v", got, err)
	}
	if got, err := svc.SearchHybrid(ctx, info.Name, HybridSearchRequest{ExpectedGeneration: info.Generation, Query: "fresh", QueryEmbedding: []float32{1, 0}, TopK: 8, TextCandidateLimit: 8, VectorCandidateLimit: 8, EfSearch: 8}); err != nil || len(got.Documents) != 2 {
		t.Fatalf("hybrid replacement result=%+v err=%v", got, err)
	}
	deleted, err := svc.ReplaceSourceByID(ctx, info.Name, ReplaceSourceByIDRequest{ExpectedGeneration: info.Generation, DeleteIDs: []string{"source#0", "source#1"}})
	if err != nil || deleted.DeletedCount != 2 || deleted.InsertedCount != 0 {
		t.Fatalf("delete-only response=%+v err=%v", deleted, err)
	}
	noop, err := svc.ReplaceSourceByID(ctx, info.Name, ReplaceSourceByIDRequest{ExpectedGeneration: info.Generation})
	if err != nil || noop.DeletedCount != 0 || noop.InsertedCount != 0 {
		t.Fatalf("empty response=%+v err=%v", noop, err)
	}
	if _, err := svc.OptimizeIndex(ctx, info.Name, OptimizeIndexRequest{ExpectedGeneration: info.Generation, ColumnGraphAction: "ensure", ColumnGraphServing: &serving}); err != nil {
		t.Fatal(err)
	}
	if got, err := svc.SearchKeyword(ctx, info.Name, KeywordSearchRequest{ExpectedGeneration: info.Generation, Query: "fresh", TopK: 8}); err != nil || len(got.Documents) != 0 {
		t.Fatalf("delete-only lexical result=%+v err=%v", got, err)
	}
	if got, err := svc.SearchDenseVector(ctx, info.Name, DenseVectorSearchRequest{ExpectedGeneration: info.Generation, QueryEmbedding: []float32{1, 0}, TopK: 8, Route: RouteAnn}); err != nil || len(got.Documents) != 0 {
		t.Fatalf("delete-only dense result=%+v err=%v", got, err)
	}
	if got, err := svc.SearchHybrid(ctx, info.Name, HybridSearchRequest{ExpectedGeneration: info.Generation, Query: "fresh", QueryEmbedding: []float32{1, 0}, TopK: 8, TextCandidateLimit: 8, VectorCandidateLimit: 8, EfSearch: 8}); err != nil || len(got.Documents) != 0 {
		t.Fatalf("delete-only hybrid result=%+v err=%v", got, err)
	}
}

// Measures the public service call, including validation, typed conversion and
// durable publication. Fixture creation, graph build and restoring the source
// after a shrink/delete are excluded; HTTP JSON decoding is not measured.
func BenchmarkServiceTypedSourceReplacement(b *testing.B) {
	for _, liveRows := range []int{8, 4, 0} {
		b.Run(fmt.Sprintf("live%d", liveRows), func(b *testing.B) {
			if b.N > 16 {
				b.Skip("bounded source diagnostic: use -benchtime=10x")
			}
			svc, db := newTestService(b)
			defer db.Close()
			defer svc.Close()
			ctx := context.Background()
			info, err := svc.CreateIndex(ctx, CreateIndexRequest{
				Name: "source-cost", Dimension: 8, TypedInput: true,
				VectorIndexOptions: &BenchmarkVectorIndexOptions{Strategy: collections.VectorIndexStrategyColumnGraph, M: 2},
				ScalarFields:       []ScalarFieldDeclaration{{Field: "meta.user_id", ValueType: ScalarFieldString}, {Field: "meta.fpath", ValueType: ScalarFieldString}},
			})
			if err != nil {
				b.Fatal(err)
			}
			ids, docs := make([]string, 8), make([]Document, 8)
			for i := range ids {
				ids[i] = fmt.Sprintf("source%02d", i)
				docs[i] = Document{ID: ids[i], Content: "alpha beta", Embedding: []float32{1, 0, 0, 0, 0, 0, 0, 0}, Meta: map[string]any{"user_id": "u", "fpath": "p", "extra": "kept"}}
			}
			if _, err := svc.ReplaceSourceByID(ctx, info.Name, ReplaceSourceByIDRequest{ExpectedGeneration: info.Generation, Documents: docs}); err != nil {
				b.Fatal(err)
			}
			serving := typedServiceTestOptions()
			if _, err := svc.OptimizeIndex(ctx, info.Name, OptimizeIndexRequest{ColumnGraphServing: &serving}); err != nil {
				b.Fatal(err)
			}
			request := ReplaceSourceByIDRequest{ExpectedGeneration: info.Generation, DeleteIDs: ids, Documents: docs[:liveRows]}
			wire, err := json.Marshal(request)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out, err := svc.ReplaceSourceByID(ctx, info.Name, request)
				if err != nil || out.DeletedCount != 8 || out.InsertedCount != liveRows {
					b.Fatalf("replace=%+v err=%v", out, err)
				}
				if liveRows != 8 {
					b.StopTimer()
					if _, err := svc.ReplaceSourceByID(ctx, info.Name, ReplaceSourceByIDRequest{ExpectedGeneration: info.Generation, DeleteIDs: ids[:liveRows], Documents: docs}); err != nil {
						b.Fatal(err)
					}
					b.StartTimer()
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(liveRows), "live-rows/batch")
			b.ReportMetric(8, "delete-ids/batch")
			b.ReportMetric(float64(len(wire)), "request-json-B/batch")
		})
	}
}

func TestTypedSourceReplacementOutcomeErrorsRemainStructured(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code ErrorCode
	}{
		{err: errors.Join(collections.ErrCommitAmbiguous, context.Canceled), code: CodeCommitAmbiguous},
		{err: errors.Join(collections.ErrRecoveryRequired, context.DeadlineExceeded), code: CodeRecoveryRequired},
		{err: errors.Join(backenddb.ErrRecoveryRequired, context.Canceled), code: CodeRecoveryRequired},
	} {
		mapped := mapTypedSourceReplacementError(tc.err)
		if ErrorCodeOf(mapped) != tc.code || !errors.Is(mapped, tc.err) {
			t.Fatalf("mapped=%v code=%s want=%s", mapped, ErrorCodeOf(mapped), tc.code)
		}
	}
}

func TestServiceTypedDenseQuantizedRerankPublicProof(t *testing.T) {
	requireTypedServiceServingTest(t)
	svc, db := newTestService(t)
	defer db.Close()
	defer svc.Close()
	ctx := context.Background()
	create := CreateIndexRequest{Name: "typed-quantized-public", Dimension: 2, TypedInput: true,
		VectorIndexOptions: &BenchmarkVectorIndexOptions{Strategy: collections.VectorIndexStrategyColumnGraph, QuantizedIndexes: []QuantizedIndexInfo{{Name: "embedding.scalar_u8.public", Codec: collections.QuantizedVectorCodecScalarU8}}}}
	info, err := svc.CreateIndex(ctx, create)
	if err != nil {
		t.Fatal(err)
	}
	if !info.Capabilities.TypedDenseQuantizedRerank {
		t.Fatalf("typed quantized capability=%+v", info.Capabilities)
	}
	docs := []Document{{ID: "a", Content: "alpha", Embedding: []float32{1, 0}}, {ID: "b", Content: "beta", Embedding: []float32{0, 1}}}
	if _, err := svc.UpsertDocuments(ctx, create.Name, UpsertDocumentsRequest{Documents: docs, DeferVectorIndexRebuild: true}); err != nil {
		t.Fatal(err)
	}
	options := typedServiceTestOptions()
	if _, err := svc.OptimizeIndex(ctx, create.Name, OptimizeIndexRequest{ColumnGraphServing: &options}); err != nil {
		t.Fatal(err)
	}
	out, err := svc.SearchDenseVector(ctx, create.Name, DenseVectorSearchRequest{QueryEmbedding: []float32{1, 0}, TopK: 1, Route: RouteAnn, QueryMode: collections.VectorIndexQueryModeQuantizedRerank, QuantizedIndexName: "embedding.scalar_u8.public"})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Documents) != 1 || out.ScorePlane == nil || !out.ScorePlane.Completed || out.ScorePlane.QuantizedIndexName != "embedding.scalar_u8.public" {
		t.Fatalf("quantized public response=%+v", out)
	}
	if out.DocumentMaterializationRows != uint64(len(out.Documents)) ||
		out.ScalarFilterProbeIDs != 0 || out.ScalarFilterProbeTruncated != 0 ||
		out.ScalarFilterCandidates != 0 || out.ScalarFilterCandidateIDs != 0 ||
		out.ScalarFilterRetainedCandidateIDs != 0 || out.ScalarFilterRefinedCandidateIDs != 0 ||
		out.ScalarFilterVisited != 0 || out.ScalarFilterScored != 0 || out.ScalarFilterAdmitted != 0 ||
		out.ScalarFilterExactScoring || out.ScalarFilterUnderfill || out.ScalarFilterUnbounded != 0 ||
		out.AllowedIDMaterializationRows != 0 {
		t.Fatalf("quantized public response carried contradictory outer work: %+v", out)
	}
	var httpOut DenseVectorSearchResponse
	postJSON(t, NewHandler(svc), "/v1/indexes/typed-quantized-public/search/vector", DenseVectorSearchRequest{
		QueryEmbedding: []float32{1, 0}, TopK: 1, Route: RouteAnn,
		QueryMode: collections.VectorIndexQueryModeQuantizedRerank, QuantizedIndexName: "embedding.scalar_u8.public",
	}, http.StatusOK, &httpOut)
	if len(httpOut.Documents) != 1 || httpOut.ScorePlane == nil || !httpOut.ScorePlane.Completed || httpOut.ScorePlane.QuantizedIndexName != "embedding.scalar_u8.public" {
		t.Fatalf("quantized HTTP response=%+v", httpOut)
	}
	fp32, err := svc.SearchDenseVector(ctx, create.Name, DenseVectorSearchRequest{QueryEmbedding: []float32{1, 0}, TopK: 1, Route: RouteAnn})
	if err != nil || fp32.ScorePlane != nil || fp32.DenseWork == nil {
		t.Fatalf("default FP32 response=%+v err=%v", fp32, err)
	}
	encoded, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &envelope); err != nil || len(envelope["score_plane"]) == 0 {
		t.Fatalf("sibling score proof missing: %s err=%v", encoded, err)
	}
	if bytes.Contains(envelope["dense_work"], []byte("score_plane")) {
		t.Fatalf("dense_work-v1 gained nested score proof: %s", envelope["dense_work"])
	}
	if _, err := svc.SearchDenseVector(ctx, create.Name, DenseVectorSearchRequest{QueryEmbedding: []float32{1, 0}, TopK: 1, Route: RouteExact, QueryMode: collections.VectorIndexQueryModeQuantizedRerank, QuantizedIndexName: "embedding.scalar_u8.public"}); ErrorCodeOf(err) != CodeUnsupported {
		t.Fatalf("typed exact quantized route err=%v code=%s", err, ErrorCodeOf(err))
	}
	for name, request := range map[string]DenseVectorSearchRequest{
		"unknown quantized index":       {QueryEmbedding: []float32{1, 0}, TopK: 1, QueryMode: collections.VectorIndexQueryModeQuantizedRerank, QuantizedIndexName: "missing.scalar_u8"},
		"rerank candidates below top-k": {QueryEmbedding: []float32{1, 0}, TopK: 2, QueryMode: collections.VectorIndexQueryModeQuantizedRerank, QuantizedIndexName: "embedding.scalar_u8.public", QuantizedRerankCandidates: 1},
		"quantized-only mode":           {QueryEmbedding: []float32{1, 0}, TopK: 1, QueryMode: collections.VectorIndexQueryModeQuantizedOnly, QuantizedIndexName: "embedding.scalar_u8.public"},
		"exact with quantized name":     {QueryEmbedding: []float32{1, 0}, TopK: 1, QueryMode: collections.VectorIndexQueryModeExact, QuantizedIndexName: "embedding.scalar_u8.public"},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := svc.SearchDenseVector(ctx, create.Name, request); err == nil {
				t.Fatal("malformed or unsupported quantized request was accepted")
			}
		})
	}
}

func TestValidateDenseTypedQuantizedVectorSearchRouteBindsServiceGeneration(t *testing.T) {
	proof := collections.ColumnGraphScorePlaneWork{
		Version: 1, Available: true, Completed: true,
		RequestedMode:       collections.VectorIndexQueryModeQuantizedRerank,
		EffectiveMode:       collections.VectorIndexQueryModeQuantizedRerank,
		Route:               "quantized_rerank",
		QuantizedIndexName:  "embedding.scalar_u8.public",
		QuantizedCodec:      collections.QuantizedVectorCodecScalarU8,
		QuantizedVersion:    1,
		RequestedTopK:       1,
		QuantizedScoreCalls: 1,
		Snapshot: collections.ColumnGraphQuerySnapshot{
			Available: true, SchemaGeneration: 1,
			BaseManifest:    collections.ColumnGraphManifestWork{Generation: 1, Format: "tcs1", Version: 1, Checksum: 1},
			CurrentManifest: collections.ColumnGraphManifestWork{Generation: 1, Format: "tcs1", Version: 1, Checksum: 1},
			BaseCoverageLSN: 1, CurrentCoverageLSN: 1,
		},
	}
	response := collections.VectorIndexSearchResponse{Stats: collections.VectorIndexSearchStats{ColumnGraphWork: collections.ColumnGraphQueryWork{ScorePlane: proof}}}
	request := DenseVectorSearchRequest{TopK: 1, QueryMode: collections.VectorIndexQueryModeQuantizedRerank, QuantizedIndexName: proof.QuantizedIndexName}
	if err := validateDenseTypedQuantizedVectorSearchRoute(response, request, 2, 64); err != nil {
		t.Fatalf("newer aggregate service generation rejected: %v", err)
	}
	if err := validateDenseTypedQuantizedVectorSearchRoute(response, request, 0, 64); err == nil {
		t.Fatal("zero service generation accepted")
	}
	response.Stats.ColumnGraphWork.ScorePlane.Snapshot.SchemaGeneration = 3
	if err := validateDenseTypedQuantizedVectorSearchRoute(response, request, 2, 64); err == nil {
		t.Fatal("snapshot newer than service generation accepted")
	}
	response.Stats.ColumnGraphWork.ScorePlane.Snapshot.SchemaGeneration = 1
	response.Stats.ColumnGraphWork.ScorePlane.NormalizedCandidateWidth = 65
	if err := validateDenseTypedQuantizedVectorSearchRoute(response, request, 2, 64); err == nil {
		t.Fatal("candidate width above the resolved index default was accepted")
	}
	response.Stats.ColumnGraphWork.ScorePlane.NormalizedCandidateWidth = 1
	if err := validateDenseTypedQuantizedVectorSearchRoute(response, request, 2, 0); err == nil {
		t.Fatal("zero persisted index default was accepted")
	}
}

func typedServiceTestOptions() collections.ColumnGraphServingOptions {
	return collections.ColumnGraphServingOptions{
		Publication:     collections.ColumnGraphPublicationLimits{Rows: 512, Tombstones: 512, ValueSlots: 4096, OwnedBytes: 16 << 20, EncodedOutputBytes: 16 << 20},
		Owners:          collections.ColumnGraphReadOwnerLimits{Owners: 8, States: 8, StateBytes: 128 << 20, AssetBytes: 128 << 20, Cold: collections.ColumnGraphColdLimits{ManifestRecords: 4096, ManifestBytes: 8 << 20, AssetBytes: 64 << 20, DecodedTermBytes: 64 << 20}, Physical: collections.ColumnGraphPhysicalResourceLimits{Segments: 4096, Descriptors: 4096, MappedBytes: 1 << 30, FallbackBytes: 1 << 30, InventoryBytes: 64 << 20}},
		CandidateOutput: collections.ColumnGraphCandidateOutputLimits{Bytes: 1 << 30, AppenderAttempts: 4096},
		Maintenance:     collections.ColumnGraphMaintenanceLimits{NativeEntries: 4096, ColumnSegments: 4096, ManifestRecords: 4096, LifecycleEntries: 4096, NativeBytes: 128 << 20, ColumnBytes: 64 << 20, ManifestBytes: 8 << 20, RetainedBytes: 256 << 20, PagerPages: 32768},
		Filter:          collections.ColumnGraphFilterLimits{SourceIDs: 4096, SourceBytes: 4 << 20, RetainedBytes: 4 << 20, MappingWork: 100000, InspectedEntries: 4096}, FoldRows: 4096, SearchCandidates: 4096,
	}
}

func TestColumnGraphServingPhysicalLimitsJSONRoundTrip(t *testing.T) {
	want := typedServiceTestOptions()
	encoded, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	var decoded collections.ColumnGraphServingOptions
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Owners.Physical != want.Owners.Physical {
		t.Fatalf("physical limits round trip got=%+v want=%+v JSON=%s", decoded.Owners.Physical, want.Owners.Physical, encoded)
	}
	var object map[string]any
	if err := json.Unmarshal(encoded, &object); err != nil {
		t.Fatal(err)
	}
	owners, ok := object["Owners"].(map[string]any)
	if !ok {
		t.Fatalf("owners JSON shape=%T", object["Owners"])
	}
	physical, ok := owners["Physical"].(map[string]any)
	if !ok || len(physical) != 5 || physical["segments"] == nil || physical["descriptors"] == nil || physical["mapped_bytes"] == nil || physical["fallback_bytes"] == nil || physical["inventory_bytes"] == nil {
		t.Fatalf("physical JSON shape=%+v", owners["Physical"])
	}
	delete(owners, "Physical")
	omitted, err := json.Marshal(object)
	if err != nil {
		t.Fatal(err)
	}
	var without collections.ColumnGraphServingOptions
	if err := json.Unmarshal(omitted, &without); err != nil {
		t.Fatal(err)
	}
	if without.Owners.Physical != (collections.ColumnGraphPhysicalResourceLimits{}) {
		t.Fatalf("omitted physical limits did not remain zero: %+v", without.Owners.Physical)
	}
}

func TestCreateIndexRejectsIncompleteServingBeforeMutation(t *testing.T) {
	svc, db := newTestService(t)
	defer db.Close()
	defer svc.Close()
	options := typedServiceTestOptions()
	options.Owners.Physical = collections.ColumnGraphPhysicalResourceLimits{}
	req := CreateIndexRequest{
		Name: "invalid-serving", Dimension: 8, TypedInput: true,
		VectorIndexOptions: &BenchmarkVectorIndexOptions{Strategy: collections.VectorIndexStrategyColumnGraph},
		ColumnGraphServing: &options,
	}
	if _, err := svc.CreateIndex(context.Background(), req); ErrorCodeOf(err) != CodeInvalidRequest {
		t.Fatalf("incomplete serving error=%v code=%s", err, ErrorCodeOf(err))
	}
	if _, err := svc.OpenIndex(context.Background(), req.Name); err == nil {
		t.Fatal("invalid serving request created the index before rejection")
	}
}

func requireTypedServiceServingTest(t testing.TB) {
	t.Helper()
	// Exact namespace support and column asset mmap share the supported Unix
	// platforms; prepared numeric views also require native little-endian data.
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("selected serving requires exact relative namespace support")
	}
	var native [2]byte
	binary.NativeEndian.PutUint16(native[:], 1)
	if native[0] != 1 {
		t.Skip("selected serving requires little-endian mmap-direct prepared views")
	}
}

func TestServiceTypedInputServingLifecycle(t *testing.T) {
	requireTypedServiceServingTest(t)

	beforeWork := workstats.Read()
	defer func() {
		after := workstats.Read()
		if after.IndexedJSON != beforeWork.IndexedJSON || after.Scans.DenseExact != beforeWork.Scans.DenseExact {
			t.Errorf("selected route performed forbidden work: before=%+v after=%+v", beforeWork, after)
		}
		if after.Typed.ScalarRows <= beforeWork.Typed.ScalarRows || after.Typed.TextRows <= beforeWork.Typed.TextRows || after.Typed.TextOldRows <= beforeWork.Typed.TextOldRows {
			t.Errorf("typed producers did not observe lifecycle: before=%+v after=%+v", beforeWork.Typed, after.Typed)
		}
	}()

	svc, db := newTestService(t)
	defer db.Close()
	defer svc.Close()
	ctx := context.Background()
	create := CreateIndexRequest{Name: "selected", Dimension: 8, TypedInput: true, VectorIndexOptions: &BenchmarkVectorIndexOptions{Strategy: collections.VectorIndexStrategyColumnGraph, M: 2}, ScalarFields: []ScalarFieldDeclaration{{Field: "meta.user_id", ValueType: ScalarFieldString}}}
	if _, err := svc.CreateIndex(ctx, create); err != nil {
		t.Fatal(err)
	}
	docs := []Document{{ID: "a", Content: "alpha", Embedding: []float32{1, 0, 0, 0, 0, 0, 0, 0}, Meta: map[string]any{"user_id": "u"}}, {ID: "b", Content: "beta", Embedding: []float32{0, 1, 0, 0, 0, 0, 0, 0}, Meta: map[string]any{"user_id": "v"}}}
	if _, err := svc.UpsertDocuments(ctx, create.Name, UpsertDocumentsRequest{Documents: docs, DeferVectorIndexRebuild: true}); err != nil {
		t.Fatal(err)
	}
	query := DenseVectorSearchRequest{QueryEmbedding: docs[0].Embedding, TopK: 1, Route: RouteAnn, ReturnEmbedding: true, Filter: &Filter{Field: "meta.user_id", Operator: "==", Value: "u"}}
	if _, err := svc.SearchDenseVector(ctx, create.Name, query); err == nil {
		t.Fatal("unadmitted search succeeded")
	}
	options := typedServiceTestOptions()
	options.SearchCandidates = 1
	if _, err := svc.OptimizeIndex(ctx, create.Name, OptimizeIndexRequest{}); ErrorCodeOf(err) != CodeInvalidRequest {
		t.Fatalf("missing limits accepted: %v", err)
	}
	missingPhysical := options
	missingPhysical.Owners.Physical = collections.ColumnGraphPhysicalResourceLimits{}
	if _, err := svc.OptimizeIndex(ctx, create.Name, OptimizeIndexRequest{ColumnGraphServing: &missingPhysical}); ErrorCodeOf(err) != CodeInvalidRequest {
		t.Fatalf("missing explicit physical limits error=%v code=%s", err, ErrorCodeOf(err))
	}
	invalidCol, _, err := svc.openIndex(ctx, create.Name, 0)
	if err != nil {
		t.Fatal(err)
	}
	status, err := invalidCol.VectorIndexStatus("embedding")
	if err != nil {
		t.Fatal(err)
	}
	if status.Loaded {
		t.Fatal("invalid serving request rebuilt the graph before rejection")
	}
	if _, err := svc.OptimizeIndex(ctx, create.Name, OptimizeIndexRequest{ColumnGraphServing: &options}); err != nil {
		t.Fatal(err)
	}
	different := options
	different.FoldRows++
	if _, err := svc.OptimizeIndex(ctx, create.Name, OptimizeIndexRequest{ColumnGraphAction: "ensure", ColumnGraphServing: &different}); err == nil {
		t.Fatal("changed admitted limits accepted")
	}
	out, err := svc.SearchDenseVector(ctx, create.Name, query)
	if err != nil || len(out.Documents) != 1 || out.Documents[0].ID != "a" || out.Documents[0].Content != "alpha" {
		t.Fatalf("search=%+v err=%v", out, err)
	}
	if out.ColumnGraphPreparedSearch != 1 {
		t.Fatalf("wrong route proof: %+v", out)
	}
	encoded, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	var public map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &public); err != nil || len(public["dense_work"]) == 0 {
		t.Fatalf("selected public response omitted local work proof: %s err=%v", encoded, err)
	}
	work := out.DenseWork
	if work == nil || !work.Completed || !work.Graph.Completed || work.Graph.Route != "typed_exact" || work.Graph.ExactBaseScored != 1 || !work.Graph.Filter.Completed || work.Graph.Filter.EligibleRows != 1 || !work.Graph.Snapshot.Available || work.Graph.Snapshot.SchemaHash == 0 || work.Output.Fetched != 1 || !work.Output.Completed || work.Output.OutputBytes == 0 {
		t.Fatalf("missing exact/snapshot/output work: %+v", work)
	}
	// Exercise a cold preparation prefix even after earlier queries warmed
	// the immutable filter. Closing this optional keeper leaves normal serving.
	col, _, err := svc.openIndex(ctx, create.Name, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := col.CloseVectorIndexPreparedSearchCache(); err != nil {
		t.Fatal(err)
	}
	// Reuse the service counting context to stop inside typed filter work.
	// The ordinary HTTP handler must preserve that same request context and
	// serialize the owned positive error prefix without partial documents.
	counted := &cancelAfterContextChecks{Context: ctx, cancelAfter: int(^uint(0) >> 1)}
	if _, err := svc.SearchDenseVector(counted, create.Name, query); err != nil {
		t.Fatal(err)
	}
	prefixCheck := 0
	for check := 1; check < counted.checks; check++ {
		cancel := &cancelAfterContextChecks{Context: ctx, cancelAfter: check}
		got, err := svc.SearchDenseVector(cancel, create.Name, query)
		if !errors.Is(err, context.Canceled) || len(got.Documents) != 0 {
			t.Fatalf("dense request cancellation check=%d err=%v result=%+v", check, err, got)
		}
		var observed *Error
		if errors.As(err, &observed) && observed.DenseWork != nil {
			work := observed.DenseWork
			if work.Graph.Filter.SourceIDs > 0 && !work.Graph.Filter.Completed {
				if work.Completed || work.Graph.Completed || work.Output.Attempted {
					t.Fatalf("canceled filter claimed completion: %+v", work)
				}
				prefixCheck = check
				break
			}
		}
	}
	if prefixCheck == 0 {
		t.Fatalf("no service filter cancellation prefix in %d checks", counted.checks)
	}
	requestJSON, err := json.Marshal(query)
	if err != nil {
		t.Fatal(err)
	}
	cancel := &cancelAfterContextChecks{Context: ctx, cancelAfter: prefixCheck}
	httpRequest := httptest.NewRequestWithContext(cancel, http.MethodPost, "/v1/indexes/"+create.Name+"/search/vector", bytes.NewReader(requestJSON))
	recorder := httptest.NewRecorder()
	NewHandler(svc).ServeHTTP(recorder, httpRequest)
	var errorEnvelope struct {
		Error struct {
			DenseWork *DenseSearchWork `json:"dense_work"`
		} `json:"error"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &errorEnvelope); err != nil {
		t.Fatal(err)
	}
	httpWork := errorEnvelope.Error.DenseWork
	if recorder.Code < 400 || httpWork == nil || httpWork.Completed || httpWork.Graph.Completed || httpWork.Graph.Filter.Completed || httpWork.Graph.Filter.SourceIDs == 0 || httpWork.Output.Attempted {
		t.Fatalf("HTTP canceled prefix: status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	if _, err := svc.SearchDenseVector(ctx, create.Name, query); err != nil {
		t.Fatalf("retry after service/HTTP cancellation: %v", err)
	}
	unfiltered := query
	unfiltered.Filter = nil
	failed, err := svc.SearchDenseVector(ctx, create.Name, unfiltered)
	var observed *Error
	if !errors.Is(err, collections.ErrColumnGraphSearchBudget) || len(failed.Documents) != 0 || !errors.As(err, &observed) || observed.DenseWork == nil || observed.DenseWork.Completed || observed.DenseWork.Graph.Completed || observed.DenseWork.Graph.BaseCandidates != 1 || observed.DenseWork.Graph.BaseANNScored != 1 || observed.DenseWork.Graph.Route != "typed_hnsw" || !observed.DenseWork.Graph.Snapshot.Available || observed.DenseWork.Output.Attempted {
		t.Fatalf("candidate-budget error lost local prefix: response=%+v err=%+v", failed, err)
	}
	// Failure after successful scoring retains graph completion and no output.
	svc.denseVectorNativeAfterSearch = func(_ int, _ collections.VectorIndexSearchResponse) error { return context.Canceled }
	failed, err = svc.SearchDenseVector(ctx, create.Name, query)
	svc.denseVectorNativeAfterSearch = nil
	if !errors.Is(err, context.Canceled) || len(failed.Documents) != 0 || !errors.As(err, &observed) || observed.DenseWork == nil || observed.DenseWork.Completed || !observed.DenseWork.Graph.Completed || observed.DenseWork.Graph.ExactBaseScored != 1 || observed.DenseWork.Output.Attempted {
		t.Fatalf("post-search failure lost completed graph: response=%+v err=%+v", failed, err)
	}
	// A publication between search and fetch cannot replace the returned
	// view's authority. The existing hook runs with the real owner still held.
	svc.denseVectorNativeAfterSearch = func(_ int, _ collections.VectorIndexSearchResponse) error {
		docs[0].Content = "between"
		_, err := svc.UpsertDocuments(ctx, create.Name, UpsertDocumentsRequest{Documents: docs[:1]})
		return err
	}
	out, err = svc.SearchDenseVector(ctx, create.Name, query)
	svc.denseVectorNativeAfterSearch = nil
	if err != nil || len(out.Documents) != 1 || out.Documents[0].Content != "alpha" {
		t.Fatalf("held view changed: %+v %v", out, err)
	}
	if out.DenseWork == nil || out.DenseWork.Graph.Snapshot != work.Graph.Snapshot {
		t.Fatalf("held response proof followed newer publication: before=%+v after=%+v", work, out.DenseWork)
	}
	docs[0].Content = "updated"
	if out, err := svc.UpsertDocuments(ctx, create.Name, UpsertDocumentsRequest{Documents: docs[:1]}); err != nil || out.Updated != 1 {
		t.Fatalf("update=%+v err=%v", out, err)
	}
	if _, err := svc.OptimizeIndex(ctx, create.Name, OptimizeIndexRequest{ColumnGraphAction: "fold"}); err != nil {
		t.Fatal(err)
	}
	out, err = svc.SearchDenseVector(ctx, create.Name, query)
	if err != nil || len(out.Documents) != 1 || out.Documents[0].Content != "updated" {
		t.Fatalf("updated=%+v err=%v", out, err)
	}
	text, err := svc.SearchKeyword(ctx, create.Name, KeywordSearchRequest{Query: "updated", TopK: 4})
	if err != nil || len(text.Documents) != 1 || text.Documents[0].ID != "a" {
		t.Fatalf("typed text update=%+v %v", text, err)
	}
	old, err := svc.SearchKeyword(ctx, create.Name, KeywordSearchRequest{Query: "alpha", TopK: 4})
	if err != nil || len(old.Documents) != 0 {
		t.Fatalf("stale text posting=%+v %v", old, err)
	}
}

func TestServiceTypedDenseQuantizedRerankPerGranuleAlphaSQ4AndLegacy(t *testing.T) {
	requireTypedServiceServingTest(t)
	tests := []struct {
		name           string
		qinfo          QuantizedIndexInfo
		representation collections.VectorIndexRepresentation
		wantCodec      string
		wantCalMode    collections.ScalarU8CalibrationMode
		wantConfigHash bool
	}{
		{
			name:           "scalar_u8_default_per_granule_alpha",
			qinfo:          QuantizedIndexInfo{Name: "embedding.scalar_u8.default", Codec: collections.QuantizedVectorCodecScalarU8},
			wantCodec:      collections.QuantizedVectorCodecScalarU8,
			wantCalMode:    collections.ScalarU8CalibrationModePerGranuleAlpha,
			wantConfigHash: true,
		},
		{
			name:           "scalar_u8_default_per_granule_alpha_normalized_v1",
			qinfo:          QuantizedIndexInfo{Name: "embedding.scalar_u8.norm", Codec: collections.QuantizedVectorCodecScalarU8},
			representation: collections.VectorIndexRepresentationCosineNormalizedF32V1,
			wantCodec:      collections.QuantizedVectorCodecScalarU8,
			wantCalMode:    collections.ScalarU8CalibrationModePerGranuleAlpha,
			wantConfigHash: true,
		},
		{
			name: "scalar_u8_explicit_legacy",
			qinfo: QuantizedIndexInfo{
				Name:                "embedding.scalar_u8.legacy",
				Codec:               collections.QuantizedVectorCodecScalarU8,
				ScalarU8Calibration: &collections.ScalarU8CalibrationConfig{Mode: collections.ScalarU8CalibrationModeLegacy},
			},
			wantCodec:      collections.QuantizedVectorCodecScalarU8,
			wantCalMode:    collections.ScalarU8CalibrationModeLegacy,
			wantConfigHash: false,
		},
		{
			name:           "sq4_v1",
			qinfo:          QuantizedIndexInfo{Name: "embedding.sq4.v1", Codec: collections.QuantizedVectorCodecSQ4},
			wantCodec:      collections.QuantizedVectorCodecSQ4,
			wantConfigHash: false,
		},
		{
			name:           "sq4_v1_normalized_v1",
			qinfo:          QuantizedIndexInfo{Name: "embedding.sq4.norm", Codec: collections.QuantizedVectorCodecSQ4},
			representation: collections.VectorIndexRepresentationCosineNormalizedF32V1,
			wantCodec:      collections.QuantizedVectorCodecSQ4,
			wantConfigHash: false,
		},
	}

	const dims = 8
	const numDocs = 20
	docs := make([]Document, numDocs)
	for i := 0; i < numDocs; i++ {
		angle := float64(i) * (math.Pi / float64(numDocs))
		vec := make([]float32, dims)
		vec[0] = float32(math.Cos(angle))
		vec[1] = float32(math.Sin(angle))
		docs[i] = Document{
			ID:        fmt.Sprintf("doc-%02d", i),
			Content:   fmt.Sprintf("content-%02d", i),
			Embedding: vec,
		}
	}
	query := []float32{1, 0, 0, 0, 0, 0, 0, 0}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			openSvc := func() (*Service, *backenddb.DB) {
				db, err := backenddb.Open(testBackendOptions(dir))
				if err != nil {
					t.Fatal(err)
				}
				return New(collections.NewCollectionManager(db)), db
			}
			svc, db := openSvc()
			ctx := context.Background()
			idxName := "typed-" + tc.name
			info, err := svc.CreateIndex(ctx, CreateIndexRequest{
				Name:       idxName,
				Dimension:  dims,
				TypedInput: true,
				VectorIndexOptions: &BenchmarkVectorIndexOptions{
					Strategy:         collections.VectorIndexStrategyColumnGraph,
					Representation:   tc.representation,
					QuantizedIndexes: []QuantizedIndexInfo{tc.qinfo},
				},
			})
			if err != nil {
				_ = svc.Close()
				_ = db.Close()
				t.Fatal(err)
			}
			if !info.Capabilities.TypedDenseQuantizedRerank {
				_ = svc.Close()
				_ = db.Close()
				t.Fatalf("expected TypedDenseQuantizedRerank=true, got %+v", info.Capabilities)
			}
			if len(info.QuantizedIndexes) != 1 || info.QuantizedIndexes[0].Codec != tc.wantCodec {
				_ = svc.Close()
				_ = db.Close()
				t.Fatalf("quantized indexes=%+v want codec=%q", info.QuantizedIndexes, tc.wantCodec)
			}
			if tc.wantCalMode != "" {
				cal := info.QuantizedIndexes[0].ScalarU8Calibration
				if cal == nil || cal.Mode != tc.wantCalMode {
					_ = svc.Close()
					_ = db.Close()
					t.Fatalf("scalar_u8_calibration=%+v want mode=%q", cal, tc.wantCalMode)
				}
			}
			if _, err := svc.UpsertDocuments(ctx, idxName, UpsertDocumentsRequest{Documents: docs, DeferVectorIndexRebuild: true}); err != nil {
				_ = svc.Close()
				_ = db.Close()
				t.Fatal(err)
			}
			options := typedServiceTestOptions()
			if _, err := svc.OptimizeIndex(ctx, idxName, OptimizeIndexRequest{ColumnGraphServing: &options}); err != nil {
				_ = svc.Close()
				_ = db.Close()
				t.Fatal(err)
			}

			verify := func(target *Service, phase string) {
				out, err := target.SearchDenseVector(ctx, idxName, DenseVectorSearchRequest{
					QueryEmbedding:            query,
					TopK:                      3,
					EfSearch:                  16,
					Route:                     RouteAnn,
					QueryMode:                 collections.VectorIndexQueryModeQuantizedRerank,
					QuantizedIndexName:        tc.qinfo.Name,
					QuantizedRerankCandidates: 12,
				})
				if err != nil {
					t.Fatalf("%s: SearchDenseVector failed: %v", phase, err)
				}
				if len(out.Documents) != 3 || out.Documents[0].ID != "doc-00" || out.Documents[1].ID != "doc-01" || out.Documents[2].ID != "doc-02" {
					t.Fatalf("%s: documents=%+v want [doc-00 doc-01 doc-02]", phase, out.Documents)
				}
				if tc.representation == collections.VectorIndexRepresentationCosineNormalizedF32V1 {
					if out.RouteIdentity == nil || out.RouteIdentity.QuantizedIndexName != tc.qinfo.Name || out.RouteIdentity.QuantizedCodec != tc.wantCodec || out.RouteIdentity.QuantizedVersion != 1 || out.RouteIdentity.QuantizedScoreCalls == 0 {
						t.Fatalf("%s: route_identity=%+v", phase, out.RouteIdentity)
					}
					return
				}
				if out.ScorePlane == nil || !out.ScorePlane.Completed || out.ScorePlane.QuantizedIndexName != tc.qinfo.Name || out.ScorePlane.QuantizedCodec != tc.wantCodec || out.ScorePlane.QuantizedVersion != 1 {
					t.Fatalf("%s: score_plane=%+v", phase, out.ScorePlane)
				}
				if tc.wantConfigHash && out.ScorePlane.QuantizedConfigHash == 0 {
					t.Fatalf("%s: expected non-zero QuantizedConfigHash for per_granule_alpha", phase)
				}
				if !tc.wantConfigHash && out.ScorePlane.QuantizedConfigHash != 0 {
					t.Fatalf("%s: expected zero QuantizedConfigHash, got %d", phase, out.ScorePlane.QuantizedConfigHash)
				}
			}

			verify(svc, "initial")
			if err := svc.Close(); err != nil {
				_ = db.Close()
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			reopenedSvc, reopenedDB := openSvc()
			defer reopenedDB.Close()
			defer reopenedSvc.Close()
			if _, err := reopenedSvc.CreateIndex(ctx, CreateIndexRequest{
				Name:               idxName,
				Dimension:          dims,
				TypedInput:         true,
				ColumnGraphServing: &options,
				VectorIndexOptions: &BenchmarkVectorIndexOptions{
					Strategy:         collections.VectorIndexStrategyColumnGraph,
					Representation:   tc.representation,
					QuantizedIndexes: []QuantizedIndexInfo{tc.qinfo},
				},
			}); err != nil {
				t.Fatalf("reopen CreateIndex failed: %v", err)
			}
			verify(reopenedSvc, "reopened")
		})
	}
}
