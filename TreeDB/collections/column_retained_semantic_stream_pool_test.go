package collections

import (
	"bytes"
	"testing"
	"unsafe"
)

func TestColumnDeclaredValueSlabSizeClassedPoolIsolationAndClear(t *testing.T) {
	slabA := acquireColumnDeclaredValueSlab(40960)
	slabB := acquireColumnDeclaredValueSlabLoose(12000)
	if len(slabA) != 40960 || len(slabB) != 12000 {
		t.Fatalf("unexpected slab lengths: A=%d B=%d", len(slabA), len(slabB))
	}
	slabA[0] = columnDeclaredValue{Type: "string", Present: true, String: "dirty-a"}
	slabB[0] = columnDeclaredValue{Type: "string", Present: true, String: "dirty-b"}
	releaseColumnDeclaredValueSlabs([][]columnDeclaredValue{slabA, slabB})

	// Interleaved acquires across different size classes must not collide.
	reusedA := acquireColumnDeclaredValueSlab(40960)
	reusedB := acquireColumnDeclaredValueSlabLoose(11900)
	if reusedA[0].Present || reusedA[0].String != "" {
		t.Fatalf("reusedA[0] not cleared: %+v", reusedA[0])
	}
	if reusedB[0].Present || reusedB[0].String != "" {
		t.Fatalf("reusedB[0] not cleared: %+v", reusedB[0])
	}
	releaseColumnDeclaredValueSlabs([][]columnDeclaredValue{reusedA, reusedB})
}

func TestSemanticStreamZSTDScratchPoolNoAliasing(t *testing.T) {
	prevZSTD := columnRetainedSemanticStreamV1ZSTDScratchPool
	columnRetainedSemanticStreamV1ZSTDScratchPool = make(chan []byte, columnRetainedSemanticStreamV1RawBlockScratchPoolSlots)
	t.Cleanup(func() { columnRetainedSemanticStreamV1ZSTDScratchPool = prevZSTD })

	_, docsA := retainedSemanticStreamDocuments(128)
	_, docsB := retainedSemanticStreamDocumentsFrom(128, 128)
	streamsA := retainedSemanticStreamTestStreamsFromDocuments(t, docsA)
	streamsB := retainedSemanticStreamTestStreamsFromDocuments(t, docsB)

	encA, err := newColumnRetainedSemanticStreamV1StoredBlockEncoder()
	if err != nil {
		t.Fatal(err)
	}
	blockA, err := encA.encodeStreamsWithRawLimit(len(docsA), streamsA, maxColumnRetainedSemanticStreamV1CompressedRawBlockBytes)
	if err != nil {
		encA.close()
		t.Fatal(err)
	}
	blockACopy := append([]byte(nil), blockA...)
	encA.close()
	if got := len(columnRetainedSemanticStreamV1ZSTDScratchPool); got != 1 {
		t.Fatalf("zstd scratch pool len=%d want 1", got)
	}

	encB, err := newColumnRetainedSemanticStreamV1StoredBlockEncoder()
	if err != nil {
		t.Fatal(err)
	}
	defer encB.close()
	if cap(encB.zstdScratch) == 0 {
		t.Fatal("expected encoder B to reuse pooled zstdScratch")
	}
	blockB, err := encB.encodeStreamsWithRawLimit(len(docsB), streamsB, maxColumnRetainedSemanticStreamV1CompressedRawBlockBytes)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(blockA, blockACopy) {
		t.Fatal("blockA mutated after encoding blockB (zstdScratch aliased output)")
	}
	if bytes.Equal(blockA, blockB) {
		t.Fatal("blockA and blockB unexpectedly identical")
	}
}

func TestPreparedDeclaredValueSlabTailBytesCharged(t *testing.T) {
	const n = 40960 // maps to size-class cap 49152 (tail = 8192)
	slab := acquireColumnDeclaredValueSlab(n)
	defer releaseColumnDeclaredValueSlabs([][]columnDeclaredValue{slab})

	wantTail := int64(cap(slab)-len(slab)) * int64(unsafe.Sizeof(columnDeclaredValue{}))
	if wantTail <= 0 {
		t.Fatalf("expected positive size-class tail for n=%d, cap=%d", n, cap(slab))
	}
	if got := preparedDeclaredValueSlabTailBytes([][]columnDeclaredValue{slab}); got != wantTail {
		t.Fatalf("preparedDeclaredValueSlabTailBytes=%d want %d", got, wantTail)
	}
	block := columnRetainedSemanticStreamV1PreparedBlock{declaredValues: slab}
	if got := preparedSemanticStreamBlockBackingBytes(block); got < wantTail {
		t.Fatalf("preparedSemanticStreamBlockBackingBytes=%d < tail %d", got, wantTail)
	}
}

func BenchmarkColumnDeclaredValueSlabMixedSizes(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		a := acquireColumnDeclaredValueSlab(40960)
		m := acquireColumnDeclaredValueSlabLoose(12000)
		l := acquireColumnDeclaredValueSlabLoose(40860)
		releaseColumnDeclaredValueSlabs([][]columnDeclaredValue{a, m, l})
	}
}

func BenchmarkPreparedSemanticStreamBlockPrepareAndEncode(b *testing.B) {
	const rows = 2048
	ids, docs := makeHeterogeneousSemanticStreamDocs(rows, 0)
	cfg := *semanticStreamV2TestConfig()
	rootPlan, useRootFastPath := columnRetainedSemanticStreamV1RootFastPathPlanForConfig(cfg, ids, rows)
	retainedSkipTrie := columnRetainedSemanticStreamV1RetainedSkipTrieForConfig(cfg)
	declaredPathTrie, _ := columnRetainedSemanticStreamV1DeclaredPathTrieForConfig(cfg, ids, rows)
	budget := int64(64 << 20)

	// Warm pools.
	if _, err := prepareColumnRetainedSemanticStreamV1StorageBlockWithIDsConstructionAndBlockID(
		cfg, ids, docs, 0, rows, rootPlan, useRootFastPath, retainedSkipTrie, declaredPathTrie, false, budget, false, 1,
	); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		prepared, err := prepareColumnRetainedSemanticStreamV1StorageBlockWithIDsConstructionAndBlockID(
			cfg, ids, docs, 0, rows, rootPlan, useRootFastPath, retainedSkipTrie, declaredPathTrie, false, budget, false, uint64(i+2),
		)
		if err != nil {
			b.Fatal(err)
		}
		if len(prepared.declaredValues) > 0 {
			releaseColumnDeclaredValueSlabs([][]columnDeclaredValue{prepared.declaredValues})
		}
	}
}
