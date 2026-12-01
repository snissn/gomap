package typedcolumn

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"
)

func buildTestStringDictPart(t *testing.T, partID uint64, nullable bool, values []string, codes []int64, compress Compression) ColumnPartImage {
	t.Helper()
	enc := EncodingLowCardinalityUint32
	if nullable {
		enc = EncodingNullableInt64
	}
	card := uint32(len(values))
	for _, c := range codes {
		if c >= 0 && uint32(c+1) > card {
			card = uint32(c + 1)
		}
	}
	opts := Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone, CompressionSet: true},
			{Name: "s", Type: ColumnTypeLowCardinalityCode, Encoding: enc, Compression: compress, CompressionSet: true, Cardinality: card},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 64},
		Compression:       ColumnCompressionPolicy{Default: compress},
	}
	rows := len(codes)
	ids := make([]int64, rows)
	for i := range ids {
		ids[i] = int64(partID)*1_000_000 + int64(i)
	}
	dict := make(map[string]int64, len(values))
	for i, v := range values {
		dict[v] = codes[i]
	}
	part, err := BuildColumnPart(partID, opts, Batch{Rows: rows, Columns: map[string][]int64{"id": ids, "s": codes}})
	if err != nil {
		t.Fatalf("BuildColumnPart(%d): %v", partID, err)
	}
	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:       map[string]map[string]int64{"s": dict},
		LayoutLogicalTypes: map[string]string{"id": "int64", "s": "string"},
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage(%d): %v", partID, err)
	}
	return img
}

func TestQueryReadyStreamingEmitToReadWriterAtByteParityAndReopen(t *testing.T) {
	parts := make([]QueryReadyBasePartInput, 12)
	for p := range parts {
		vals := make([]string, 128)
		codes := make([]int64, 128)
		for i := 0; i < 128; i++ {
			if i%4 == 0 {
				vals[i] = fmt.Sprintf("shared-%04d", i)
			} else {
				vals[i] = fmt.Sprintf("part-%02d-val-%04d", p, i)
			}
			codes[i] = int64(i)
		}
		img := buildTestStringDictPart(t, uint64(p+1), p == 0, vals, codes, CompressionZSTD)
		parts[p] = QueryReadyBasePartInput{SourceGeneration: uint64(p + 1), Image: img}
	}
	id := QueryReadyBaseIdentity{Generation: 12, SchemaHash: sha256.Sum256([]byte("stream-parity"))}
	planner, err := NewQueryReadyBaseStreamingPlanner(id, len(parts))
	if err != nil {
		t.Fatalf("NewQueryReadyBaseStreamingPlanner: %v", err)
	}
	planner.SetMaxEmitWorkers(4)
	for _, pt := range parts {
		if err := planner.Add(pt); err != nil {
			t.Fatalf("Add: %v", err)
		}
	}
	plan, err := planner.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	load := func(i int) (QueryReadyBasePartInput, error) { return parts[i], nil }

	memRes, err := plan.Emit(load)
	if err != nil {
		t.Fatalf("Emit: %v", err)
	}
	tmpPath := filepath.Join(t.TempDir(), "stream.qrbg")
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatalf("open temp file: %v", err)
	}
	streamRes, err := plan.EmitToReadWriterAt(f, load)
	if err != nil {
		_ = f.Close()
		t.Fatalf("EmitToReadWriterAt: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close temp file: %v", err)
	}
	if streamRes.Bytes != nil {
		t.Fatalf("EmitToReadWriterAt returned non-nil Bytes (%d)", len(streamRes.Bytes))
	}
	if streamRes.Stats.OutputBytes != memRes.Stats.OutputBytes {
		t.Fatalf("stream OutputBytes=%d want mem OutputBytes=%d", streamRes.Stats.OutputBytes, memRes.Stats.OutputBytes)
	}
	diskBytes, err := os.ReadFile(tmpPath)
	if err != nil {
		t.Fatalf("read streamed file: %v", err)
	}
	if !bytes.Equal(diskBytes, memRes.Bytes) {
		t.Fatalf("streamed QRBG (%d bytes) differs from in-memory Emit (%d bytes)", len(diskBytes), len(memRes.Bytes))
	}
	if QueryReadyGenerationFileOpenSupported() {
		opened, err := OpenQueryReadyBaseGenerationFile(tmpPath, id)
		if err != nil {
			t.Fatalf("OpenQueryReadyBaseGenerationFile: %v", err)
		}
		defer func() { _ = opened.Close() }()
		if len(opened.Parts) != len(parts) {
			t.Fatalf("opened parts=%d want %d", len(opened.Parts), len(parts))
		}
	}
}

func TestQueryReadyGlobalDictLexSortedAndZeroAllocFindValue(t *testing.T) {
	parts := make([]ColumnPartImage, 10)
	for p := range parts {
		vals := make([]string, 64)
		codes := make([]int64, 64)
		for i := 0; i < 64; i++ {
			vals[i] = fmt.Sprintf("k-%02d-%04d", p, i)
			codes[i] = int64(i)
		}
		parts[p] = buildTestStringDictPart(t, uint64(p+1), false, vals, codes, CompressionNone)
	}
	qrgd, err := buildQueryReadyGlobalDictSection(parts)
	if err != nil {
		t.Fatalf("buildQueryReadyGlobalDictSection: %v", err)
	}
	if got := binary.LittleEndian.Uint16(qrgd[6:8]); got != queryReadyGlobalDictFlagLexSorted {
		t.Fatalf("QRGD flags=0x%x want 0x%x", got, queryReadyGlobalDictFlagLexSorted)
	}
	views, err := parseQueryReadyGlobalDictSection(qrgd, len(parts))
	if err != nil {
		t.Fatalf("parseQueryReadyGlobalDictSection: %v", err)
	}
	view := views["s"]
	if !view.lexSorted {
		t.Fatalf("view.lexSorted=false want true")
	}
	// Verify strict lexicographic ordering.
	for i := 1; i < view.numValues; i++ {
		if !(view.valueAt(i-1) < view.valueAt(i)) {
			t.Fatalf("global dict not strictly sorted at %d: %q >= %q", i, view.valueAt(i-1), view.valueAt(i))
		}
	}
	// Verify binary search hits every value and misses boundaries.
	for i := 0; i < view.numValues; i++ {
		v := view.valueAt(i)
		got, ok := view.findValue(v)
		if !ok || got != i {
			t.Fatalf("findValue(%q)=(%d,%v) want (%d,true)", v, got, ok, i)
		}
	}
	for _, miss := range []string{"", "a", "k-00-0000x", "k-05-0032!", "z"} {
		if idx, ok := view.findValue(miss); ok {
			t.Fatalf("findValue(%q) unexpectedly matched %d", miss, idx)
		}
	}
	if !queryReadyTestRaceEnabled {
		target := view.valueAt(view.numValues / 2)
		allocs := testing.AllocsPerRun(100, func() {
			if _, ok := view.findValue(target); !ok {
				panic("expected hit")
			}
		})
		if allocs != 0 {
			t.Fatalf("findValue allocated %.1f times/op, want 0", allocs)
		}
	}

	// Legacy flags == 0 remains readable via linear scan.
	legacy := append([]byte(nil), qrgd...)
	binary.LittleEndian.PutUint16(legacy[6:8], 0)
	legacyViews, err := parseQueryReadyGlobalDictSection(legacy, len(parts))
	if err != nil {
		t.Fatalf("parse legacy flags=0: %v", err)
	}
	legacyView := legacyViews["s"]
	if legacyView.lexSorted {
		t.Fatalf("legacy flags=0 should set lexSorted=false")
	}
	if idx, ok := legacyView.findValue("k-05-0010"); !ok || legacyView.valueAt(idx) != "k-05-0010" {
		t.Fatalf("legacy findValue failed: idx=%d ok=%v", idx, ok)
	}

	// Unknown flag bits fail closed.
	badFlags := append([]byte(nil), qrgd...)
	binary.LittleEndian.PutUint16(badFlags[6:8], 0x0002)
	if _, err := parseQueryReadyGlobalDictSection(badFlags, len(parts)); err == nil {
		t.Fatalf("expected unknown QRGD flag bits to fail closed")
	}
}

func TestQueryReadyGlobalDictLoserTreeDeterminismNullableAndUnsortedFallback(t *testing.T) {
	// 16 parts x 512 entries -> exercises multi-worker range-partitioned loser tree.
	parts := make([]ColumnPartImage, 16)
	for p := range parts {
		vals := make([]string, 512)
		codes := make([]int64, 512)
		for i := 0; i < 512; i++ {
			if i%3 == 0 {
				vals[i] = fmt.Sprintf("common-%04d", i)
			} else {
				vals[i] = fmt.Sprintf("p%02d-v%04d", p, i)
			}
			codes[i] = int64(i)
		}
		parts[p] = buildTestStringDictPart(t, uint64(p+1), false, vals, codes, CompressionNone)
	}

	cursors := make([]partDictCursor, len(parts))
	for p := range parts {
		cur, _, _, err := extractPartDictCursorFromImage(parts[p], "s", nil)
		if err != nil {
			t.Fatalf("extract cursor %d: %v", p, err)
		}
		cursors[p] = cur
	}
	m1, err := mergeGlobalDictColumnFromCursors("s", cursors, false, 1)
	if err != nil {
		t.Fatalf("merge W=1: %v", err)
	}
	m8, err := mergeGlobalDictColumnFromCursors("s", cursors, false, 8)
	if err != nil {
		t.Fatalf("merge W=8: %v", err)
	}
	if m1.numValues != m8.numValues || m1.totalStringBytes != m8.totalStringBytes || m1.emptyGlobal != m8.emptyGlobal {
		t.Fatalf("W=1 vs W=8 mismatch: %+v vs %+v", m1, m8)
	}
	if len(m1.partRemaps) != len(m8.partRemaps) {
		t.Fatalf("remap len mismatch: %d vs %d", len(m1.partRemaps), len(m8.partRemaps))
	}
	for i := range m1.partRemaps {
		if m1.partRemaps[i] != m8.partRemaps[i] {
			t.Fatalf("remap[%d] mismatch: W=1 %d vs W=8 %d", i, m1.partRemaps[i], m8.partRemaps[i])
		}
	}

	// Nullable handling: with and without literal "" in parts.
	mNullNoEmpty, err := mergeGlobalDictColumnFromCursors("s", cursors, true, 8)
	if err != nil {
		t.Fatalf("merge nullable without empty: %v", err)
	}
	if mNullNoEmpty.emptyGlobal != 0 || mNullNoEmpty.numValues != m1.numValues+1 {
		t.Fatalf("nullable without literal empty: emptyGlobal=%d numValues=%d want 0,%d", mNullNoEmpty.emptyGlobal, mNullNoEmpty.numValues, m1.numValues+1)
	}

	// Unsorted / non-contiguous raw dictionary section fallback.
	rawPart1 := buildTestStringDictPart(t, 1, false, []string{"zeta", "alpha", "mid"}, []int64{10, 2, 5}, CompressionNone)
	rawPart2 := buildTestStringDictPart(t, 2, false, []string{"mid", "", "beta"}, []int64{4, 1, 7}, CompressionNone)
	qrgdRaw, err := buildQueryReadyGlobalDictSection([]ColumnPartImage{rawPart1, rawPart2})
	if err != nil {
		t.Fatalf("buildQueryReadyGlobalDictSection raw unsorted: %v", err)
	}
	if got := binary.LittleEndian.Uint16(qrgdRaw[6:8]); got != queryReadyGlobalDictFlagLexSorted {
		t.Fatalf("unsorted fallback flags=0x%x want lex_sorted", got)
	}
	views, err := parseQueryReadyGlobalDictSection(qrgdRaw, 2)
	if err != nil {
		t.Fatalf("parse raw QRGD: %v", err)
	}
	v := views["s"]
	wantVals := []string{"", "alpha", "beta", "mid", "zeta"}
	if v.numValues != len(wantVals) || v.emptyGlobal != 0 {
		t.Fatalf("raw unsorted numValues=%d emptyGlobal=%d want %d,0", v.numValues, v.emptyGlobal, len(wantVals))
	}
	for i, w := range wantVals {
		if got := v.valueAt(i); got != w {
			t.Fatalf("val[%d]=%q want %q", i, got, w)
		}
	}
	dom, err := materializePersistedQueryReadyDomain(v, 2, nil, false)
	if err != nil {
		t.Fatalf("materialize raw domain: %v", err)
	}
	if dom.byPart[0][10] != 4 || dom.byPart[0][2] != 1 || dom.byPart[0][5] != 3 || dom.byPart[0][0] != -1 {
		t.Fatalf("part 0 remaps=%v unexpected", dom.byPart[0])
	}
	if dom.byPart[1][4] != 3 || dom.byPart[1][1] != 0 || dom.byPart[1][7] != 2 || dom.byPart[1][0] != -1 {
		t.Fatalf("part 1 remaps=%v unexpected", dom.byPart[1])
	}
}

func TestQueryReadyStreamingFilePeakEstimateCoversHighCardinalityHeapDelta(t *testing.T) {
	const (
		numParts      = 64
		uniquePerPart = 8192
	)
	parts := make([]QueryReadyBasePartInput, numParts)
	for p := 0; p < numParts; p++ {
		vals := make([]string, uniquePerPart)
		codes := make([]int64, uniquePerPart)
		for i := 0; i < uniquePerPart; i++ {
			vals[i] = fmt.Sprintf("did:plc:p%03d-user-%014d", p, i)
			codes[i] = int64(i)
		}
		img := buildTestStringDictPart(t, uint64(p+1), false, vals, codes, CompressionZSTD)
		parts[p] = QueryReadyBasePartInput{SourceGeneration: uint64(p + 1), Image: img}
	}
	id := QueryReadyBaseIdentity{Generation: numParts, SchemaHash: sha256.Sum256([]byte("high-card-heap"))}
	planner, err := NewQueryReadyBaseStreamingPlanner(id, len(parts))
	if err != nil {
		t.Fatalf("NewQueryReadyBaseStreamingPlanner: %v", err)
	}
	planner.SetMaxEmitWorkers(4)
	for _, pt := range parts {
		if err := planner.Add(pt); err != nil {
			t.Fatalf("Add: %v", err)
		}
	}
	plan, err := planner.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	filePeakEst, err := plan.EstimatedStreamingFilePeakBytes()
	if err != nil {
		t.Fatalf("EstimatedStreamingFilePeakBytes: %v", err)
	}
	memPeakEst, err := plan.EstimatedPeakBytes()
	if err != nil {
		t.Fatalf("EstimatedPeakBytes: %v", err)
	}
	if filePeakEst >= memPeakEst {
		t.Fatalf("EstimatedStreamingFilePeakBytes=%d should be < EstimatedPeakBytes=%d", filePeakEst, memPeakEst)
	}

	tmpPath := filepath.Join(t.TempDir(), "highcard.qrbg")
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatalf("open temp file: %v", err)
	}
	defer func() { _ = f.Close() }()

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	var peakHeapAlloc uint64 = before.HeapAlloc
	var stopOnce sync.Once
	stopCh := make(chan struct{})
	var sampleWG sync.WaitGroup
	if !queryReadyTestRaceEnabled {
		sampleWG.Add(1)
		go func() {
			defer sampleWG.Done()
			ticker := time.NewTicker(2 * time.Millisecond)
			defer ticker.Stop()
			var sample runtime.MemStats
			for {
				select {
				case <-stopCh:
					return
				case <-ticker.C:
					runtime.ReadMemStats(&sample)
					if sample.HeapAlloc > peakHeapAlloc {
						peakHeapAlloc = sample.HeapAlloc
					}
				}
			}
		}()
	}
	streamRes, err := plan.EmitToReadWriterAt(f, func(i int) (QueryReadyBasePartInput, error) { return parts[i], nil })
	stopOnce.Do(func() { close(stopCh) })
	sampleWG.Wait()
	runtime.ReadMemStats(&after)
	if after.HeapAlloc > peakHeapAlloc {
		peakHeapAlloc = after.HeapAlloc
	}
	if err != nil {
		t.Fatalf("EmitToReadWriterAt: %v", err)
	}
	if streamRes.Stats.PeakEncodedBufferBytes > filePeakEst {
		t.Fatalf("PeakEncodedBufferBytes=%d exceeds EstimatedStreamingFilePeakBytes=%d", streamRes.Stats.PeakEncodedBufferBytes, filePeakEst)
	}
	if !queryReadyTestRaceEnabled && peakHeapAlloc > before.HeapAlloc {
		delta := int64(peakHeapAlloc - before.HeapAlloc)
		if delta > filePeakEst {
			t.Fatalf("in-flight peak heap delta=%d exceeds EstimatedStreamingFilePeakBytes=%d", delta, filePeakEst)
		}
	}
}

func TestQueryReadyStreamingPlanTenMillionScaleAdmitsUnderDefaultOneGiB(t *testing.T) {
	const defaultOneGiB = int64(1 << 30)
	for _, tc := range []struct {
		name               string
		numParts           int
		totalBytes         int
		maxLiveBytes       int64
		maxGlobalDictBytes int
		emitWorkers        int
	}{
		{
			name:               "10M_79_parts",
			numParts:           79,
			totalBytes:         320 << 20,
			maxLiveBytes:       6 << 20,
			maxGlobalDictBytes: 285 << 20, // ~142 MiB raw dicts * 2
			emitWorkers:        8,
		},
		{
			name:               "10M_625_parts",
			numParts:           625,
			totalBytes:         340 << 20,
			maxLiveBytes:       2 << 20,
			maxGlobalDictBytes: 295 << 20,
			emitWorkers:        8,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := &QueryReadyBaseStreamingPlan{
				parts:              make([]queryReadyBaseStreamingPart, tc.numParts),
				totalBytes:         tc.totalBytes,
				maxLiveBytes:       tc.maxLiveBytes,
				maxGlobalDictBytes: tc.maxGlobalDictBytes,
				emitWorkers:        tc.emitWorkers,
			}
			peak, err := plan.EstimatedStreamingFilePeakBytes()
			if err != nil {
				t.Fatalf("EstimatedStreamingFilePeakBytes: %v", err)
			}
			if peak >= defaultOneGiB {
				t.Fatalf("%s EstimatedStreamingFilePeakBytes=%d exceeds default 1 GiB (%d)", tc.name, peak, defaultOneGiB)
			}
		})
	}
}

func TestQueryReadyGlobalDictRejectsOutOfOrderLexSortedAndDuplicateRawCodes(t *testing.T) {
	// 1. Out-of-order entries in a lex_sorted-flagged QRGD section must fail closed at open.
	part := buildTestStringDictPart(t, 1, false, []string{"aa", "bb", "cc", "dd", "ee"}, []int64{0, 1, 2, 3, 4}, CompressionNone)
	qrgd, err := buildQueryReadyGlobalDictSection([]ColumnPartImage{part})
	if err != nil {
		t.Fatalf("buildQueryReadyGlobalDictSection: %v", err)
	}
	mutated := append([]byte(nil), qrgd...)
	// Swap "dd" and "ee" in the strings table so entries become aa, bb, cc, ee, dd.
	idxDD := bytes.Index(mutated, []byte("ddee"))
	if idxDD < 0 {
		t.Fatalf("expected contiguous ddee in QRGD strings table")
	}
	copy(mutated[idxDD:idxDD+4], []byte("eedd"))
	if _, err := parseQueryReadyGlobalDictSection(mutated, 1); err == nil {
		t.Fatalf("expected out-of-order lex_sorted QRGD section to fail closed")
	}

	// 2. Duplicate raw dictionary codes in a raw (Encoding == 0) dictionary section must be rejected.
	var enc columnPartImageEncoder
	enc.u32(1)   // 1 column
	enc.str("s") // column name
	enc.u32(2)   // 2 entries
	enc.i64(7)   // code 7 -> "alpha"
	enc.str("alpha")
	enc.i64(7) // duplicate code 7 -> "beta"
	enc.str("beta")
	if _, _, err := extractPartDictCursorFromDictionaryBytes(enc.bytes(), 0, "s", true); err == nil {
		t.Fatalf("expected duplicate raw dictionary code to be rejected")
	}
}

func TestQueryReadyStreamingSparseSkippedColumnByteParity(t *testing.T) {
	opts := Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone, CompressionSet: true},
			{Name: "dense_col", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Compression: CompressionNone, CompressionSet: true, Cardinality: 16},
			{Name: "sparse_col", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Compression: CompressionNone, CompressionSet: true, Cardinality: 10000},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 64},
		Compression:       ColumnCompressionPolicy{Default: CompressionNone},
	}
	parts := make([]QueryReadyBasePartInput, 2)
	for p := range parts {
		part, err := BuildColumnPart(uint64(p+1), opts, Batch{
			Rows: 2,
			Columns: map[string][]int64{
				"id":         {int64(p*10 + 1), int64(p*10 + 2)},
				"dense_col":  {0, 1},
				"sparse_col": {0, 5000}, // maxCode+1 = 5001 > 2*4 + 256 -> sparse skipped
			},
		})
		if err != nil {
			t.Fatalf("BuildColumnPart(%d): %v", p, err)
		}
		img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
			Dictionaries: map[string]map[string]int64{
				"dense_col":  {fmt.Sprintf("d%d-a", p): 0, fmt.Sprintf("d%d-b", p): 1},
				"sparse_col": {"s-zero": 0, "s-huge": 5000},
			},
			LayoutLogicalTypes: map[string]string{"id": "int64", "dense_col": "string", "sparse_col": "string"},
		})
		if err != nil {
			t.Fatalf("BuildColumnPartImage(%d): %v", p, err)
		}
		parts[p] = QueryReadyBasePartInput{SourceGeneration: uint64(p + 1), Image: img}
	}
	id := QueryReadyBaseIdentity{Generation: 2, SchemaHash: sha256.Sum256([]byte("sparse-parity"))}
	planner, err := NewQueryReadyBaseStreamingPlanner(id, len(parts))
	if err != nil {
		t.Fatalf("NewQueryReadyBaseStreamingPlanner: %v", err)
	}
	for _, pt := range parts {
		if err := planner.Add(pt); err != nil {
			t.Fatalf("Add: %v", err)
		}
	}
	plan, err := planner.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	load := func(i int) (QueryReadyBasePartInput, error) { return parts[i], nil }
	memRes, err := plan.Emit(load)
	if err != nil {
		t.Fatalf("Emit: %v", err)
	}
	tmpPath := filepath.Join(t.TempDir(), "sparse_parity.qrbg")
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatalf("open temp file: %v", err)
	}
	_, err = plan.EmitToReadWriterAt(f, load)
	if err != nil {
		_ = f.Close()
		t.Fatalf("EmitToReadWriterAt: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close temp file: %v", err)
	}
	diskBytes, err := os.ReadFile(tmpPath)
	if err != nil {
		t.Fatalf("read streamed file: %v", err)
	}
	if !bytes.Equal(diskBytes, memRes.Bytes) {
		t.Fatalf("sparse-skipped streamed QRBG (%d bytes) differs from buffered Emit (%d bytes)", len(diskBytes), len(memRes.Bytes))
	}
}

func TestQueryReadyStreamingRepeatedShortStringsWorkspaceBound(t *testing.T) {
	const (
		numParts = 64
		numVals  = 4096
	)
	// Build 4096 distinct 2-byte strings repeated identically across all 64 parts.
	sharedVals := make([]string, numVals)
	sharedCodes := make([]int64, numVals)
	for i := 0; i < numVals; i++ {
		sharedVals[i] = string([]byte{byte(33 + (i / 90)), byte(33 + (i % 90))})
		sharedCodes[i] = int64(i)
	}
	parts := make([]QueryReadyBasePartInput, numParts)
	for p := 0; p < numParts; p++ {
		img := buildTestStringDictPart(t, uint64(p+1), false, sharedVals, sharedCodes, CompressionNone)
		parts[p] = QueryReadyBasePartInput{SourceGeneration: uint64(p + 1), Image: img}
	}
	id := QueryReadyBaseIdentity{Generation: numParts, SchemaHash: sha256.Sum256([]byte("short-repeated"))}
	planner, err := NewQueryReadyBaseStreamingPlanner(id, len(parts))
	if err != nil {
		t.Fatalf("NewQueryReadyBaseStreamingPlanner: %v", err)
	}
	planner.SetMaxEmitWorkers(1)
	for _, pt := range parts {
		if err := planner.Add(pt); err != nil {
			t.Fatalf("Add: %v", err)
		}
	}
	plan, err := planner.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	filePeakEst, err := plan.EstimatedStreamingFilePeakBytes()
	if err != nil {
		t.Fatalf("EstimatedStreamingFilePeakBytes: %v", err)
	}
	tmpPath := filepath.Join(t.TempDir(), "short_repeated.qrbg")
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatalf("open temp file: %v", err)
	}
	defer func() { _ = f.Close() }()
	res, err := plan.EmitToReadWriterAt(f, func(i int) (QueryReadyBasePartInput, error) { return parts[i], nil })
	if err != nil {
		t.Fatalf("EmitToReadWriterAt: %v", err)
	}
	if res.Stats.PeakEncodedBufferBytes > filePeakEst {
		t.Fatalf("repeated short strings PeakEncodedBufferBytes=%d exceeds EstimatedStreamingFilePeakBytes=%d", res.Stats.PeakEncodedBufferBytes, filePeakEst)
	}
}
