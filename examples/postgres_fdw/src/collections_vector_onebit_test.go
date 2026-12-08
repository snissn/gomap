package main

import "testing"

func TestResolveVectorQueryModeOneBitAdaptiveDefaultRerank(t *testing.T) {
	spec1Bit := fdwTableSpec{VectorQuant: "rabitq_1bit_fastscan"}
	mode, qIdx, rerank, err := resolveVectorQueryModeOptions(spec1Bit, "auto", "", 0, 10)
	if err != nil {
		t.Fatalf("resolveVectorQueryModeOptions(1bit): %v", err)
	}
	if mode != "quantized_rerank" || qIdx != "rabitq_1bit_fastscan" || rerank != 128 {
		t.Fatalf("got mode=%q qIdx=%q rerank=%d want quantized_rerank/rabitq_1bit_fastscan/128", mode, qIdx, rerank)
	}
	_, _, explicitRerank, err := resolveVectorQueryModeOptions(spec1Bit, "quantized_rerank", "", 48, 10)
	if err != nil || explicitRerank != 48 {
		t.Fatalf("explicit rerank=%d err=%v want 48", explicitRerank, err)
	}
	spec8Bit := fdwTableSpec{VectorQuant: "scalar_u8", VectorDim: 128}
	_, _, r8, err := resolveVectorQueryModeOptions(spec8Bit, "auto", "", 0, 10)
	if err != nil || r8 != 64 {
		t.Fatalf("scalar_u8 128D default rerank=%d err=%v want 64", r8, err)
	}
	spec8Bit768 := fdwTableSpec{VectorQuant: "scalar_u8", VectorDim: 768}
	_, _, r8High, err := resolveVectorQueryModeOptions(spec8Bit768, "auto", "", 0, 10)
	if err != nil || r8High != 96 {
		t.Fatalf("scalar_u8 768D default rerank=%d err=%v want 96", r8High, err)
	}
	spec1Bit768 := fdwTableSpec{VectorQuant: "rabitq_1bit_fastscan", VectorDim: 768}
	_, _, r1High, err := resolveVectorQueryModeOptions(spec1Bit768, "auto", "", 0, 10)
	if err != nil || r1High != 160 {
		t.Fatalf("rabitq_1bit_fastscan 768D default rerank=%d err=%v want 160", r1High, err)
	}
	_, _, explicitHigh, err := resolveVectorQueryModeOptions(spec8Bit768, "quantized_rerank", "", 32, 10)
	if err != nil || explicitHigh != 32 {
		t.Fatalf("scalar_u8 768D explicit rerank=%d err=%v want 32", explicitHigh, err)
	}
}
