package nativewire

import (
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/documentservice"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
)

func TestDenseNormalizedV4RouteIdentitySQ4RoundTrip(t *testing.T) {
	const dims = 128
	req := DenseVectorSearchRequest{
		TypedColumnGraph:          true,
		Index:                     "docs",
		Query:                     make([]float32, dims),
		TopK:                      10,
		EfSearch:                  64,
		ExpectedGeneration:        3,
		QueryMode:                 collections.VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "sq4",
		QuantizedRerankCandidates: 64,
		VectorRepresentation:      collections.VectorIndexRepresentationCosineNormalizedF32V1,
	}
	want := documentservice.DenseSearchRouteIdentity{
		Version:                   1,
		Representation:            collections.VectorIndexRepresentationCosineNormalizedF32V1,
		QueryMode:                 collections.VectorIndexQueryModeQuantizedRerank,
		ExecutionRoute:            "typed_hnsw",
		QuantizedCodec:            collections.QuantizedVectorCodecSQ4,
		QuantizedIndexName:        "sq4",
		QuantizedVersion:          1,
		SchemaHash:                0x1234,
		SchemaGeneration:          3,
		BaseManifestGeneration:    2,
		BaseManifestChecksum:      0x5678,
		CurrentManifestGeneration: 2,
		CurrentManifestChecksum:   0x5678,
		CurrentCoverageLSN:        42,
		TopK:                      10,
		EfSearch:                  64,
		RerankCandidates:          64,
		ResultCount:               10,
		QuantizedScoreCalls:       200,
		QuantizedCodeBytesRead:    200 * (dims / 2),
		FP32ScoreCalls:            64,
		FP32VectorBytesRead:       64 * dims * 4,
		PackedScoreCalls:          1,
		PackedScoreCandidates:     64,
		PackedVectorBytesRead:     64 * dims * 4,
	}

	raw, err := appendDenseNormalizedRouteIdentity(nil, want, iwire.DefaultLimits())
	if err != nil {
		t.Fatalf("appendDenseNormalizedRouteIdentity(sq4): %v", err)
	}
	got, err := decodeDenseNormalizedRouteIdentity(raw, iwire.DefaultLimits())
	if err != nil {
		t.Fatalf("decodeDenseNormalizedRouteIdentity(sq4): %v", err)
	}
	if got != want {
		t.Fatalf("decoded identity mismatch: got=%+v want=%+v", got, want)
	}
	if err := validateDenseNormalizedRouteIdentity(got, req, 10); err != nil {
		t.Fatalf("validateDenseNormalizedRouteIdentity(sq4): %v", err)
	}

	bad := got
	bad.QuantizedCodeBytesRead = 200 * dims
	if err := validateDenseNormalizedRouteIdentity(bad, req, 10); err == nil {
		t.Fatal("expected invalid SQ4 code-byte accounting to fail validation")
	}
}

func TestDenseScorePlaneV2SQ4RoundTripAndLegacyRejection(t *testing.T) {
	const dims = 128
	req := DenseVectorSearchRequest{
		TypedColumnGraph:          true,
		Index:                     "docs",
		Query:                     make([]float32, dims),
		TopK:                      10,
		EfSearch:                  64,
		ExpectedGeneration:        3,
		QueryMode:                 collections.VectorIndexQueryModeQuantizedRerank,
		QuantizedIndexName:        "sq4",
		QuantizedRerankCandidates: 64,
		VectorRepresentation:      collections.VectorIndexRepresentationCosineNormalizedF32V1,
		Diagnostics:               true,
	}
	proof := collections.ColumnGraphScorePlaneWork{
		Version:                   1,
		Available:                 true,
		Completed:                 true,
		RequestedMode:             collections.VectorIndexQueryModeQuantizedRerank,
		EffectiveMode:             collections.VectorIndexQueryModeQuantizedRerank,
		Route:                     "quantized_rerank",
		QuantizedIndexName:        "sq4",
		QuantizedCodec:            collections.QuantizedVectorCodecSQ4,
		QuantizedVersion:          1,
		RequestedTopK:             10,
		RequestedEFSearch:         64,
		RequestedRerankCandidates: 64,
		NormalizedCandidateWidth:  64,
		RawCandidateWidth:         64,
		RerankCandidateCap:        64,
		RawRetainedCandidates:     64,
		LiveShortlistCandidates:   64,
		ActualRerankCandidates:    64,
		QuantizedScoreCalls:       200,
		QuantizedCodeBytesRead:    200 * (dims / 2),
		ExactBaseRerankScoreCalls: 64,
		ExactBaseVectorBytesRead:  64 * dims * 4,
		PackedScoreBatchCalls:     1,
		PackedScoreCandidates:     64,
		PackedVectorBytesRead:     64 * dims * 4,
		Snapshot: collections.ColumnGraphQuerySnapshot{
			Available:          true,
			SchemaHash:         0x1234,
			SchemaGeneration:   3,
			BaseManifest:       collections.ColumnGraphManifestWork{Generation: 2, Format: "tcs1", Version: 1, Checksum: 0x5678},
			CurrentManifest:    collections.ColumnGraphManifestWork{Generation: 2, Format: "tcs1", Version: 1, Checksum: 0x5678},
			BaseCoverageLSN:    42,
			CurrentCoverageLSN: 42,
		},
	}

	// Legacy v1 score-plane proof must still reject SQ4.
	if _, err := appendDenseScorePlane(nil, proof, iwire.DefaultLimits()); err == nil {
		t.Fatal("expected legacy v1 score-plane encoder to reject SQ4")
	}

	raw, err := appendDenseScorePlaneV2(nil, proof, iwire.DefaultLimits())
	if err != nil {
		t.Fatalf("appendDenseScorePlaneV2(sq4): %v", err)
	}
	got, err := decodeDenseScorePlaneV2(raw, iwire.DefaultLimits())
	if err != nil {
		t.Fatalf("decodeDenseScorePlaneV2(sq4): %v", err)
	}
	if !denseScorePlaneRequestMatches(&got, req, true) {
		t.Fatalf("denseScorePlaneRequestMatches(sq4) returned false: %+v", got)
	}
	bad := got
	bad.QuantizedCodeBytesRead = 200 * dims
	if denseScorePlaneRequestMatches(&bad, req, true) {
		t.Fatal("expected invalid SQ4 score-plane byte count to fail request match")
	}
}
