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
	spec8Bit := fdwTableSpec{VectorQuant: "scalar_u8"}
	_, _, r8, err := resolveVectorQueryModeOptions(spec8Bit, "auto", "", 0, 10)
	if err != nil || r8 != 64 {
		t.Fatalf("scalar_u8 default rerank=%d err=%v want 64", r8, err)
	}
}
