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
