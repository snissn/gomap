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
