package typedcolumn

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"
)

func TestQueryReadyBaseGlobalDictionaryRoundTripAndCorruption(t *testing.T) {
	opts := Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone, CompressionSet: true},
			{Name: "did", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Compression: CompressionLZ4, CompressionSet: true, Cardinality: 3},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 4},
		Compression:       ColumnCompressionPolicy{Default: CompressionNone},
	}
	mkImg := func(partID uint64, ids, codes []int64, dict map[string]int64) ColumnPartImage {
		part, err := BuildColumnPart(partID, opts, Batch{
			Rows:    len(ids),
			Columns: map[string][]int64{"id": ids, "did": codes},
		})
		if err != nil {
			t.Fatalf("BuildColumnPart %d: %v", partID, err)
		}
		img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
			Dictionaries:       map[string]map[string]int64{"did": dict},
			LayoutLogicalTypes: map[string]string{"id": "int64", "did": "string"},
		})
		if err != nil {
			t.Fatalf("BuildColumnPartImage %d: %v", partID, err)
		}
		return img
	}
	img1 := mkImg(1, []int64{1, 2, 3, 4}, []int64{0, 1, 0, 2}, map[string]int64{"did:a": 0, "did:b": 1, "did:c": 2})
	img2 := mkImg(2, []int64{5, 6, 7, 8}, []int64{0, 1, 2, 1}, map[string]int64{"did:c": 0, "did:a": 1, "did:d": 2})
	identity := QueryReadyBaseIdentity{Generation: 2, SchemaHash: sha256.Sum256([]byte("schema"))}
	res, err := BuildQueryReadyBaseGeneration(identity, []QueryReadyBasePartInput{
		{SourceGeneration: 1, Image: img1},
		{SourceGeneration: 2, Image: img2},
	})
	if err != nil {
		t.Fatalf("BuildQueryReadyBaseGeneration: %v", err)
	}
	gen, err := OpenQueryReadyBaseGeneration(res.Bytes, identity)
	if err != nil {
		t.Fatalf("OpenQueryReadyBaseGeneration: %v", err)
	}
	defer gen.Close()
	if len(gen.GlobalDicts) != 1 {
		t.Fatalf("expected 1 persisted global dict column, got %d", len(gen.GlobalDicts))
	}
	// Verify persisted global dict loads directly via QueryReadyBaseDeltaReader.
	parts := make([]QueryReadyPreparedPartView, len(gen.Parts))
	for i, p := range gen.Parts {
		parts[i] = QueryReadyPreparedPartView{Role: PartRoleBase, Generation: p.Dependency.SourceGeneration, View: p}
	}
	execReader, _, err := prepareQueryReadyGenerationExecutionState(parts, nil)
	if err != nil {
		t.Fatalf("prepareQueryReadyGenerationExecutionState: %v", err)
	}
	execReader.baseGlobalDicts = gen.GlobalDicts
	execReader.basePartCount = len(gen.Parts)
	dom, err := buildQueryReadyExecutionDomain(execReader, "did")
	if err != nil {
		t.Fatalf("buildQueryReadyExecutionDomain: %v", err)
	}
	if execReader.Stats().PersistedGlobalDictionaryLoads != 1 {
		t.Fatalf("expected PersistedGlobalDictionaryLoads=1, got %d", execReader.Stats().PersistedGlobalDictionaryLoads)
	}
	if len(dom.values) != 4 {
		t.Fatalf("expected 4 unique did values, got %d (%v)", len(dom.values), dom.values)
	}
	// Verify tampering global dict bytes fails closed with checksum error.
	tampered := append([]byte(nil), res.Bytes...)
	tampered[len(tampered)-1] ^= 0xFF
	if _, err := OpenQueryReadyBaseGeneration(tampered, identity); err == nil || !strings.Contains(err.Error(), "global dict checksum") {
		t.Fatalf("expected global dict checksum error, got %v", err)
	}
	// Verify v3 version fails closed.
	v3 := append([]byte(nil), res.Bytes...)
	binary.LittleEndian.PutUint16(v3[4:6], 3)
	if _, err := OpenQueryReadyBaseGeneration(v3, identity); err == nil || !strings.Contains(err.Error(), "unsupported query-ready base version 3") {
		t.Fatalf("expected unsupported version 3 error, got %v", err)
	}
}

func TestQueryReadyBaseGlobalDictionaryShardedPredicateLookup(t *testing.T) {
	opts := Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone, CompressionSet: true},
			{Name: "event", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Compression: CompressionLZ4, CompressionSet: true, Cardinality: 200},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 64},
		Compression:       ColumnCompressionPolicy{Default: CompressionNone},
	}
	const numParts = 20
	const rowsPerPart = 160
	inputs := make([]QueryReadyBasePartInput, numParts)
	for pIdx := 0; pIdx < numParts; pIdx++ {
		ids := make([]int64, rowsPerPart)
		codes := make([]int64, rowsPerPart)
		dict := make(map[string]int64, rowsPerPart)
		for r := 0; r < rowsPerPart; r++ {
			ids[r] = int64(pIdx*rowsPerPart + r + 1)
			codes[r] = int64(r)
			var ev string
			switch r {
			case 0:
				ev = "app.bsky.feed.post"
			case 1:
				ev = "app.bsky.feed.like"
			default:
				ev = fmt.Sprintf("z.custom.event.%03d.%03d", pIdx, r)
			}
			dict[ev] = int64(r)
		}
		part, err := BuildColumnPart(uint64(pIdx+1), opts, Batch{
			Rows:    rowsPerPart,
			Columns: map[string][]int64{"id": ids, "event": codes},
		})
		if err != nil {
			t.Fatalf("BuildColumnPart %d: %v", pIdx, err)
		}
		img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
			Dictionaries:       map[string]map[string]int64{"event": dict},
			LayoutLogicalTypes: map[string]string{"id": "int64", "event": "string"},
		})
		if err != nil {
			t.Fatalf("BuildColumnPartImage %d: %v", pIdx, err)
		}
		inputs[pIdx] = QueryReadyBasePartInput{
			SourceGeneration: uint64(pIdx + 1),
			Image:            img,
		}
	}
	identity := QueryReadyBaseIdentity{Generation: 100, SchemaHash: sha256.Sum256([]byte("sharded-pred-test"))}
	res, err := BuildQueryReadyBaseGeneration(identity, inputs)
	if err != nil {
		t.Fatalf("BuildQueryReadyBaseGeneration: %v", err)
	}
	gen, err := OpenQueryReadyBaseGeneration(res.Bytes, identity)
	if err != nil {
		t.Fatalf("OpenQueryReadyBaseGeneration: %v", err)
	}
	parts := make([]QueryReadyPreparedPartView, len(gen.Parts))
	for i, part := range gen.Parts {
		parts[i] = QueryReadyPreparedPartView{Role: PartRoleBase, Generation: part.Dependency.SourceGeneration, View: part}
	}
	execReader, _, err := prepareQueryReadyGenerationExecutionState(parts, nil)
	if err != nil {
		t.Fatalf("prepareQueryReadyGenerationExecutionState: %v", err)
	}
	execReader.baseGlobalDicts = gen.GlobalDicts
	execReader.basePartCount = len(gen.Parts)
	op, err := PrepareQueryReadyOperator(execReader, QueryReadyOperatorRequest{
		Kind:        QueryReadyOperatorGroupCount,
		GroupColumn: "event",
		Predicates: []QueryReadyStringPredicate{
			{Column: "event", Values: []string{"app.bsky.feed.post"}},
		},
	})
	if err != nil {
		t.Fatalf("PrepareQueryReadyOperator: %v", err)
	}
	out, err := op.Run()
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(out.Groups) != 1 || out.Groups[0].Key != "app.bsky.feed.post" || out.Groups[0].Count != numParts {
		t.Fatalf("unexpected sharded filter result: %+v (want key=app.bsky.feed.post count=%d)", out.Groups, numParts)
	}
}

func TestQueryReadyGlobalDictOutputUpperBoundDense20K(t *testing.T) {
	const n = 20000
	opts := Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone, CompressionSet: true},
			{Name: "s", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Compression: CompressionLZ4, CompressionSet: true, Cardinality: n},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 4096},
		Compression:       ColumnCompressionPolicy{Default: CompressionNone},
	}
	ids := make([]int64, n)
	codes := make([]int64, n)
	dict := make(map[string]int64, n)
	for i := 0; i < n; i++ {
		ids[i] = int64(i)
		codes[i] = int64(i)
		dict[fmt.Sprintf("%d", i)] = int64(i)
	}
	part, err := BuildColumnPart(1, opts, Batch{Rows: n, Columns: map[string][]int64{"id": ids, "s": codes}})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:       map[string]map[string]int64{"s": dict},
		LayoutLogicalTypes: map[string]string{"id": "int64", "s": "string"},
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	id := QueryReadyBaseIdentity{Generation: 1, SchemaHash: sha256.Sum256([]byte("dense20k"))}
	planner, err := NewQueryReadyBaseStreamingPlanner(id, 1)
	if err != nil {
		t.Fatalf("NewQueryReadyBaseStreamingPlanner: %v", err)
	}
	partInput := QueryReadyBasePartInput{SourceGeneration: 1, Image: img}
	if err := planner.Add(partInput); err != nil {
		t.Fatalf("Add: %v", err)
	}
	plan, err := planner.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	res, err := plan.Emit(func(int) (QueryReadyBasePartInput, error) { return partInput, nil })
	if err != nil {
		t.Fatalf("Emit: %v", err)
	}
	if int64(len(res.Bytes)) > plan.OutputBytes() {
		t.Fatalf("actual output %d exceeds plan.OutputBytes() %d", len(res.Bytes), plan.OutputBytes())
	}
}

func TestQueryReadyStreamingPlanReservesConcurrentEmitterWorkspace(t *testing.T) {
	opts := Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone, CompressionSet: true},
			{Name: "s", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Compression: CompressionLZ4, CompressionSet: true, Cardinality: 64},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 64},
		Compression:       ColumnCompressionPolicy{Default: CompressionNone},
	}
	parts := make([]QueryReadyBasePartInput, 6)
	for pIdx := range parts {
		ids := make([]int64, 64)
		codes := make([]int64, 64)
		dict := make(map[string]int64, 64)
		for i := 0; i < 64; i++ {
			ids[i] = int64(pIdx*64 + i)
			codes[i] = int64(i)
			dict[fmt.Sprintf("p%d-v%d", pIdx, i)] = int64(i)
		}
		part, err := BuildColumnPart(uint64(pIdx+1), opts, Batch{Rows: 64, Columns: map[string][]int64{"id": ids, "s": codes}})
		if err != nil {
			t.Fatalf("BuildColumnPart %d: %v", pIdx, err)
		}
		img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
			Dictionaries:       map[string]map[string]int64{"s": dict},
			LayoutLogicalTypes: map[string]string{"id": "int64", "s": "string"},
		})
		if err != nil {
			t.Fatalf("BuildColumnPartImage %d: %v", pIdx, err)
		}
		parts[pIdx] = QueryReadyBasePartInput{SourceGeneration: uint64(pIdx + 1), Image: img}
	}
	id := QueryReadyBaseIdentity{Generation: 6, SchemaHash: sha256.Sum256([]byte("emit-workers"))}
	makePeak := func(workers int) int64 {
		pl, err := NewQueryReadyBaseStreamingPlanner(id, len(parts))
		if err != nil {
			t.Fatalf("planner: %v", err)
		}
		pl.SetMaxEmitWorkers(workers)
		for _, pt := range parts {
			if err := pl.Add(pt); err != nil {
				t.Fatalf("Add: %v", err)
			}
		}
		plan, err := pl.Finish()
		if err != nil {
			t.Fatalf("Finish: %v", err)
		}
		peak, err := plan.EstimatedPeakBytes()
		if err != nil {
			t.Fatalf("EstimatedPeakBytes: %v", err)
		}
		return peak
	}
	peak1 := makePeak(1)
	peak4 := makePeak(4)
	if peak4 <= peak1 {
		t.Fatalf("expected peak with 4 emit workers (%d) > peak with 1 emit worker (%d)", peak4, peak1)
	}
}

func TestParseQueryReadyGlobalDictSectionRejectsOverflowRanges(t *testing.T) {
	// Build a minimal header + 1 column entry whose stringsOff+stringsLen overflows uint64/int.
	buf := make([]byte, queryReadyGlobalDictHeader+4+1+52)
	binary.LittleEndian.PutUint32(buf[0:4], queryReadyGlobalDictMagic)
	binary.LittleEndian.PutUint16(buf[4:6], queryReadyGlobalDictVersion)
	binary.LittleEndian.PutUint32(buf[8:12], 1)
	binary.LittleEndian.PutUint32(buf[12:16], 1)
	pos := queryReadyGlobalDictHeader
	binary.LittleEndian.PutUint32(buf[pos:pos+4], 1)
	pos += 4
	buf[pos] = 'a'
	pos++
	binary.LittleEndian.PutUint32(buf[pos:pos+4], 0)
	pos += 4
	binary.LittleEndian.PutUint32(buf[pos:pos+4], 1)
	pos += 4
	// stringsOff = math.MaxUint64 - 4, stringsLen = 16 -> addition wraps if unchecked
	binary.LittleEndian.PutUint64(buf[pos:pos+8], ^uint64(0)-4)
	pos += 8
	binary.LittleEndian.PutUint64(buf[pos:pos+8], 16)
	if _, err := parseQueryReadyGlobalDictSection(buf, 1); err == nil {
		t.Fatalf("expected overflow range error, got nil")
	}
}
