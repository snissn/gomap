package query

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
)

func buildFlatDictArena(entries []string) ([]byte, []uint32) {
	var arena []byte
	offsets := make([]uint32, len(entries)+1)
	for i, s := range entries {
		offsets[i] = uint32(len(arena))
		arena = append(arena, s...)
	}
	offsets[len(entries)] = uint32(len(arena))
	return arena, offsets
}

// TestDictColumnRuneLen_DictAllASCIIAndFlatDictParity verifies exact rune-length
// parity across flat-only (DictArena+DictOffsets, DictBytes=nil, Dict=nil),
// DictBytes-only, Dict-only, and combined representations for both pure-ASCII
// (DictAllASCII=true) and multi-byte UTF-8 (DictAllASCII=false) dictionaries.
func TestDictColumnRuneLen_DictAllASCIIAndFlatDictParity(t *testing.T) {
	asciiEntries := []string{
		"",
		"a",
		"short-ascii",
		"https://example.com/path/segment/with/more/than/thirty-two/bytes",
		strings.Repeat("0123456789abcdef", 8),
	}
	utf8Entries := []string{
		"",
		"plain-ascii",
		"café-éèê",
		"日本語テスト",
		"🚀🔥✨ emoji mix",
		"https://пример.рф/статья/1234567890/abcdefghijklmnopqrstuvwxyz",
	}

	type testCase struct {
		name     string
		entries  []string
		allASCII bool
	}
	cases := []testCase{
		{name: "PureASCII", entries: asciiEntries, allASCII: true},
		{name: "MultiByteUTF8", entries: utf8Entries, allASCII: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			arena, offsets := buildFlatDictArena(tc.entries)
			dictBytes := make([][]byte, len(tc.entries))
			for i, s := range tc.entries {
				dictBytes[i] = []byte(s)
			}

			modes := []struct {
				name string
				col  collections.ProjectedColumnSlice
			}{
				{
					name: "FlatOnly",
					col: collections.ProjectedColumnSlice{
						Kind:         collections.ProjectedColumnString,
						DictArena:    arena,
						DictOffsets:  offsets,
						DictAllASCII: tc.allASCII,
					},
				},
				{
					name: "DictBytesOnly",
					col: collections.ProjectedColumnSlice{
						Kind:         collections.ProjectedColumnString,
						DictBytes:    dictBytes,
						DictAllASCII: tc.allASCII,
					},
				},
				{
					name: "DictStringOnly",
					col: collections.ProjectedColumnSlice{
						Kind:         collections.ProjectedColumnString,
						Dict:         tc.entries,
						DictAllASCII: tc.allASCII,
					},
				},
				{
					name: "FlatAndDictBytes",
					col: collections.ProjectedColumnSlice{
						Kind:         collections.ProjectedColumnString,
						DictBytes:    dictBytes,
						DictArena:    arena,
						DictOffsets:  offsets,
						DictAllASCII: tc.allASCII,
					},
				},
			}

			for _, m := range modes {
				t.Run(m.name, func(t *testing.T) {
					col := m.col
					if got := dictColumnLen(&col); got != len(tc.entries) {
						t.Fatalf("dictColumnLen=%d want %d", got, len(tc.entries))
					}
					cache := make([]uint32, len(tc.entries))
					for code, s := range tc.entries {
						want := int64(utf8.RuneCountInString(s))
						if got := dictColumnRuneLenAt(&col, code); got != want {
							t.Fatalf("dictColumnRuneLenAt(%d)=%d want %d", code, got, want)
						}
						// Verify nil cache works (especially for DictAllASCII=true zero-alloc path).
						if got := dictColumnRuneLenMemoAt(&col, code, nil); got != want {
							t.Fatalf("dictColumnRuneLenMemoAt(nil, %d)=%d want %d", code, got, want)
						}
						if got := dictColumnRuneLenMemoAt(&col, code, cache); got != want {
							t.Fatalf("dictColumnRuneLenMemoAt(cache, %d)=%d want %d", code, got, want)
						}
						// Second call exercises memo hit when DictAllASCII=false.
						if got := dictColumnRuneLenMemoAt(&col, code, cache); got != want {
							t.Fatalf("dictColumnRuneLenMemoAt(cache repeat, %d)=%d want %d", code, got, want)
						}
						if tc.allASCII && cache[code] != 0 {
							t.Fatalf("DictAllASCII=true should not touch memo cache[%d], got %d", code, cache[code])
						}
						if !tc.allASCII && cache[code] != uint32(want+1) {
							t.Fatalf("DictAllASCII=false memo cache[%d]=%d want %d", code, cache[code], want+1)
						}
					}
				})
			}
		})
	}
}

// TestDictEvalFlatOnly_AccumulatorsParity exercises accumulateSameDictColPart,
// accumulateGlobalDictLenPart, accumulateInt64KeyDictLenPart, accumulateDictKeyPart,
// accumulateDictKeyFloatPart, and evalColumnarFastFilter on flat-only
// (DictBytes=nil, Dict=nil) batches with DictAllASCII=true and DictAllASCII=false,
// asserting exact parity with DictBytes-backed batches and zero memo allocation
// when DictAllASCII=true.
func TestDictEvalFlatOnly_AccumulatorsParity(t *testing.T) {
	ctx := context.Background()

	asciiDict := []string{
		"",
		"https://www.alpha.example.com/a/b",
		"https://beta.example.com/long/path/0123456789abcdef",
		"http://www.gamma.org/x",
	}
	utf8Dict := []string{
		"",
		"https://пример.рф/путь/к/странице",
		"https://www.日本語.jp/テスト",
		"café 🚀 plain",
	}

	codes := []int64{0, 1, 2, 3, 1, 2, 2, 0, 3, 1}
	intKeys := []int64{10, 10, 20, 20, 10, 20, 30, 30, 10, 20}
	floatVals := []float64{1.5, 2.5, 3.0, 4.5, 1.0, 2.0, 5.5, 0.5, 3.5, 6.0}

	makeCol := func(entries []string, flatOnly, allASCII bool) collections.ProjectedColumnSlice {
		arena, offsets := buildFlatDictArena(entries)
		col := collections.ProjectedColumnSlice{
			Kind:         collections.ProjectedColumnString,
			DictArena:    arena,
			DictOffsets:  offsets,
			DictCodes:    codes,
			DictAllASCII: allASCII,
		}
		if !flatOnly {
			db := make([][]byte, len(entries))
			for i, s := range entries {
				db[i] = []byte(s)
			}
			col.DictBytes = db
		}
		return col
	}

	for _, tc := range []struct {
		name     string
		entries  []string
		allASCII bool
	}{
		{"PureASCII", asciiDict, true},
		{"MultiByteUTF8", utf8Dict, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flatBatch := &collections.ProjectedColumnBatch{
				Rows: len(codes),
				Columns: []collections.ProjectedColumnSlice{
					{Kind: collections.ProjectedColumnInt64, Int64s: intKeys},
					makeCol(tc.entries, true, tc.allASCII),
					{Kind: collections.ProjectedColumnFloat64, Float64s: floatVals},
				},
			}
			bytesBatch := &collections.ProjectedColumnBatch{
				Rows: len(codes),
				Columns: []collections.ProjectedColumnSlice{
					{Kind: collections.ProjectedColumnInt64, Int64s: intKeys},
					makeCol(tc.entries, false, tc.allASCII),
					{Kind: collections.ProjectedColumnFloat64, Float64s: floatVals},
				},
			}

			// 1. prepareDictLenCaches skips allocation when DictAllASCII=true.
			lenPlan := columnarDictEvalPlan{
				keyKind: dictEvalKeyField,
				keySlot: 0,
				aggs: []dictEvalAggSpec{
					{op: AggAvg, kind: dictEvalAggLength, colSlot: 1},
					{op: AggCountStar, kind: dictEvalAggCountStar, colSlot: -1},
				},
				hasLenAgg: true,
			}
			caches, ok := prepareDictLenCaches(flatBatch, lenPlan, 0)
			if !ok {
				t.Fatalf("prepareDictLenCaches failed")
			}
			if tc.allASCII && caches[0] != nil {
				t.Fatalf("expected nil memo cache for DictAllASCII=true, got len=%d", len(caches[0]))
			}
			if !tc.allASCII && len(caches[0]) != len(tc.entries) {
				t.Fatalf("expected len=%d memo cache for DictAllASCII=false, got %d", len(tc.entries), len(caches[0]))
			}
			releaseDictLenCaches(lenPlan.aggs, caches)

			// 2. accumulateInt64KeyDictLenPart (2-agg specialized + 3-agg general, unfiltered & filtered).
			for _, filtered := range []bool{false, true} {
				var matched []int
				if filtered {
					matched = []int{1, 2, 4, 6, 8}
				}
				for _, plan := range []columnarDictEvalPlan{
					lenPlan,
					{
						keyKind: dictEvalKeyField,
						keySlot: 0,
						aggs: []dictEvalAggSpec{
							{op: AggSum, kind: dictEvalAggLength, colSlot: 1},
							{op: AggMin, kind: dictEvalAggLength, colSlot: 1},
							{op: AggMax, kind: dictEvalAggLength, colSlot: 1},
							{op: AggCountStar, kind: dictEvalAggCountStar, colSlot: -1},
						},
						hasLenAgg: true,
					},
				} {
					specs := make([]compiledAggSpec, len(plan.aggs))
					for i, a := range plan.aggs {
						specs[i] = compiledAggSpec{op: a.op}
					}
					run := func(b *collections.ProjectedColumnBatch) map[int64][]Value {
						tbl, err := newArenaGroupTable(1, specs, NullSemanticsSQL, NewByteArena(0), NewValueArena(0), 0, nil)
						if err != nil {
							t.Fatalf("newArenaGroupTable: %v", err)
						}
						scratch := &ExecutorScratch{GroupKeys: make([]Value, 1)}
						handled, err := accumulateInt64KeyDictLenPart(ctx, b, plan, filtered, matched, tbl, scratch)
						if err != nil || !handled {
							t.Fatalf("accumulateInt64KeyDictLenPart(filtered=%v): handled=%v err=%v", filtered, handled, err)
						}
						out := make(map[int64][]Value, len(tbl.entries))
						for i := range tbl.entries {
							vals := make([]Value, len(specs))
							for ai := range specs {
								vals[ai] = tbl.finalizeAgg(&tbl.aggs[i*len(specs)+ai])
							}
							out[tbl.entries[i].keys[0].I64] = vals
						}
						return out
					}
					got := run(flatBatch)
					want := run(bytesBatch)
					if len(got) != len(want) {
						t.Fatalf("Int64KeyDictLen(filtered=%v, aggs=%d): groups=%d want %d", filtered, len(specs), len(got), len(want))
					}
					for k, wv := range want {
						gv := got[k]
						for i := range wv {
							if wv[i].Kind == KindFloat64 {
								if math.Abs(gv[i].F64-wv[i].F64) > 1e-9 {
									t.Fatalf("key=%d agg=%d: got %g want %g", k, i, gv[i].F64, wv[i].F64)
								}
							} else if !ValuesEqualForGroup(gv[i], wv[i], NullSemanticsSQL) {
								t.Fatalf("key=%d agg=%d: got %+v want %+v", k, i, gv[i], wv[i])
							}
						}
					}
				}
			}

			// 3. accumulateGlobalDictLenPart parity.
			globalPlan := columnarDictEvalPlan{
				keyKind: dictEvalKeyGlobal,
				aggs: []dictEvalAggSpec{
					{op: AggSum, kind: dictEvalAggLength, colSlot: 1},
					{op: AggAvg, kind: dictEvalAggLength, colSlot: 1},
					{op: AggMin, kind: dictEvalAggLength, colSlot: 1},
					{op: AggMax, kind: dictEvalAggLength, colSlot: 1},
					{op: AggCountStar, kind: dictEvalAggCountStar, colSlot: -1},
				},
				hasLenAgg: true,
			}
			globalSpecs := make([]compiledAggSpec, len(globalPlan.aggs))
			for i, a := range globalPlan.aggs {
				globalSpecs[i] = compiledAggSpec{op: a.op}
			}
			runGlobal := func(b *collections.ProjectedColumnBatch) []Value {
				tbl, err := newArenaGroupTable(0, globalSpecs, NullSemanticsSQL, NewByteArena(0), NewValueArena(0), 0, nil)
				if err != nil {
					t.Fatalf("newArenaGroupTable: %v", err)
				}
				handled, err := accumulateGlobalDictLenPart(ctx, b, globalPlan, false, nil, tbl)
				if err != nil || !handled {
					t.Fatalf("accumulateGlobalDictLenPart: handled=%v err=%v", handled, err)
				}
				vals := make([]Value, len(globalSpecs))
				for ai := range globalSpecs {
					vals[ai] = tbl.finalizeAgg(&tbl.aggs[ai])
				}
				return vals
			}
			gotGlobal := runGlobal(flatBatch)
			wantGlobal := runGlobal(bytesBatch)
			for i := range wantGlobal {
				if wantGlobal[i].Kind == KindFloat64 {
					if math.Abs(gotGlobal[i].F64-wantGlobal[i].F64) > 1e-9 {
						t.Fatalf("global agg=%d: got %g want %g", i, gotGlobal[i].F64, wantGlobal[i].F64)
					}
				} else if !ValuesEqualForGroup(gotGlobal[i], wantGlobal[i], NullSemanticsSQL) {
					t.Fatalf("global agg=%d: got %+v want %+v", i, gotGlobal[i], wantGlobal[i])
				}
			}

			// 4. accumulateSameDictColPart parity (direct key).
			samePlan := columnarDictEvalPlan{
				keyKind: dictEvalKeyField,
				keySlot: 1,
				aggs: []dictEvalAggSpec{
					{op: AggCountStar, kind: dictEvalAggCountStar, colSlot: -1},
					{op: AggAvg, kind: dictEvalAggLength, colSlot: 1},
					{op: AggMin, kind: dictEvalAggSameDictField, colSlot: 1},
					{op: AggMax, kind: dictEvalAggSameDictField, colSlot: 1},
				},
				hasLenAgg: true,
			}
			sameSpecs := make([]compiledAggSpec, len(samePlan.aggs))
			for i, a := range samePlan.aggs {
				sameSpecs[i] = compiledAggSpec{op: a.op}
			}
			runSame := func(b *collections.ProjectedColumnBatch) map[string][]Value {
				tbl, err := newArenaGroupTable(1, sameSpecs, NullSemanticsSQL, NewByteArena(0), NewValueArena(0), 0, nil)
				if err != nil {
					t.Fatalf("newArenaGroupTable: %v", err)
				}
				scratch := &ExecutorScratch{GroupKeys: make([]Value, 1)}
				handled, err := accumulateSameDictColPart(ctx, b, samePlan, false, nil, tbl, scratch)
				if err != nil || !handled {
					t.Fatalf("accumulateSameDictColPart: handled=%v err=%v", handled, err)
				}
				out := make(map[string][]Value, len(tbl.entries))
				for i := range tbl.entries {
					vals := make([]Value, len(sameSpecs))
					for ai := range sameSpecs {
						vals[ai] = tbl.finalizeAgg(&tbl.aggs[i*len(sameSpecs)+ai])
					}
					out[string(tbl.entries[i].keys[0].Bytes)] = vals
				}
				return out
			}
			gotSame := runSame(flatBatch)
			wantSame := runSame(bytesBatch)
			if len(gotSame) != len(wantSame) {
				t.Fatalf("sameDictCol groups=%d want %d", len(gotSame), len(wantSame))
			}
			for k, wv := range wantSame {
				gv := gotSame[k]
				for i := range wv {
					if !ValuesEqualForGroup(gv[i], wv[i], NullSemanticsSQL) {
						t.Fatalf("sameDictCol key=%q agg=%d: got %+v want %+v", k, i, gv[i], wv[i])
					}
				}
			}

			// 5. accumulateDictKeyPart (int + float aggs) parity.
			for _, aggs := range [][]fastIntAggSpec{
				{{op: AggCountStar, colSlot: -1}, {op: AggSum, colSlot: 0}},
				{{op: AggSum, colSlot: 2}, {op: AggAvg, colSlot: 2}},
			} {
				specs := make([]compiledAggSpec, len(aggs))
				for i, a := range aggs {
					specs[i] = compiledAggSpec{op: a.op}
				}
				runDictKey := func(b *collections.ProjectedColumnBatch) map[string][]Value {
					tbl, err := newArenaGroupTable(1, specs, NullSemanticsSQL, NewByteArena(0), NewValueArena(0), 0, nil)
					if err != nil {
						t.Fatalf("newArenaGroupTable: %v", err)
					}
					scratch := &ExecutorScratch{GroupKeys: make([]Value, 1)}
					handled, err := accumulateDictKeyPart(b, 1, aggs, false, nil, tbl, scratch)
					if err != nil || !handled {
						t.Fatalf("accumulateDictKeyPart: handled=%v err=%v", handled, err)
					}
					out := make(map[string][]Value, len(tbl.entries))
					for i := range tbl.entries {
						vals := make([]Value, len(specs))
						for ai := range specs {
							vals[ai] = tbl.finalizeAgg(&tbl.aggs[i*len(specs)+ai])
						}
						out[string(tbl.entries[i].keys[0].Bytes)] = vals
					}
					return out
				}
				gotDK := runDictKey(flatBatch)
				wantDK := runDictKey(bytesBatch)
				if len(gotDK) != len(wantDK) {
					t.Fatalf("accumulateDictKeyPart groups=%d want %d", len(gotDK), len(wantDK))
				}
				for k, wv := range wantDK {
					gv := gotDK[k]
					for i := range wv {
						if !ValuesEqualForGroup(gv[i], wv[i], NullSemanticsSQL) {
							t.Fatalf("accumulateDictKeyPart key=%q agg=%d: got %+v want %+v", k, i, gv[i], wv[i])
						}
					}
				}
			}

			// 6. evalColumnarFastFilterMask parity on flat-only dict column.
			preds := []columnarFastPred{
				{
					kind:       colPredDictLike,
					slotIdx:    1,
					likeFast:   likeFastContains,
					likeNeedle: []byte("https://"),
				},
			}
			var lutFlat, lutBytes []uint8
			gotRows, okFlat := evalColumnarFastFilterMask(flatBatch, preds, nil, &lutFlat, NullSemanticsSQL)
			wantRows, okBytes := evalColumnarFastFilterMask(bytesBatch, preds, nil, &lutBytes, NullSemanticsSQL)
			if !okFlat || !okBytes || len(gotRows) != len(wantRows) {
				t.Fatalf("evalColumnarFastFilterMask: flat=(%v,%v) bytes=(%v,%v)", okFlat, gotRows, okBytes, wantRows)
			}
			for i := range wantRows {
				if gotRows[i] != wantRows[i] {
					t.Fatalf("evalColumnarFastFilterMask row[%d]=%d want %d", i, gotRows[i], wantRows[i])
				}
			}
		})
	}
}

// TestColumnarFlatDict_EndToEndQueryParity runs real SQL queries over a
// multi-part columnar collection containing both a pure-ASCII dictionary column
// (DictAllASCII=true) and a multi-byte UTF-8 dictionary column (DictAllASCII=false)
// with deletions and NULLs, verifying exact parity against a row-store collection
// across every columnar execution path using SkipStringDictMaterialization +
// SkipDictBytesMaterialization.
func TestColumnarFlatDict_EndToEndQueryParity(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()

	mgr := collections.NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "hits_row"}); err != nil {
		t.Fatalf("CreateCollection row: %v", err)
	}
	rowCol, err := mgr.OpenCollection("hits_row")
	if err != nil {
		t.Fatalf("OpenCollection row: %v", err)
	}

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "GroupID", "path": "GroupID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "Score", "path": "Score", "value_type": "double", "owner": "typed_column_part"},
				{"name": "ASCIIURL", "path": "ASCIIURL", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "UTF8Title", "path": "UTF8Title", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "hits_col", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection col: %v", err)
	}
	colCol, err := mgr.OpenCollection("hits_col")
	if err != nil {
		t.Fatalf("OpenCollection col: %v", err)
	}

	asciiURLs := []string{
		"",
		"https://www.example.com/home",
		"https://docs.treedb.dev/query/columnar/fast-path",
		"http://news.ycombinator.com/item?id=42",
		"https://github.com/snissn/gomap/issues/7526",
	}
	utf8Titles := []string{
		"",
		"TreeDB Docs — 日本語",
		"Пример страницы №1",
		"ASCII only title",
		"Café ☕ & Emoji 🚀",
	}

	const parts = 4
	const rowsPerPart = 250
	var deleteIDs [][]byte
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			idx := p*rowsPerPart + i
			id := []byte(fmt.Sprintf("doc-%06d", idx))
			ids[i] = id
			if idx%23 == 0 {
				deleteIDs = append(deleteIDs, id)
			}
			rec := map[string]any{
				"GroupID": int64((idx % 13) + 1),
				"Score":   float64((idx%29)+1) * 0.5,
			}
			if idx%19 != 0 {
				rec["ASCIIURL"] = asciiURLs[idx%len(asciiURLs)]
			} else {
				rec["ASCIIURL"] = nil
			}
			if idx%17 != 0 {
				rec["UTF8Title"] = utf8Titles[idx%len(utf8Titles)]
			} else {
				rec["UTF8Title"] = nil
			}
			b, err := json.Marshal(rec)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			docs[i] = b
		}
		if _, err := rowCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch row: %v", err)
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch col: %v", err)
		}
	}
	for _, id := range deleteIDs {
		if _, err := rowCol.DeleteDocument(id); err != nil {
			t.Fatalf("DeleteDocument row: %v", err)
		}
		if _, err := colCol.DeleteDocument(id); err != nil {
			t.Fatalf("DeleteDocument col: %v", err)
		}
	}

	// Verify ScanProjectedColumnsParallel with SkipStringDictMaterialization +
	// SkipDictBytesMaterialization actually sets DictAllASCII accurately and leaves
	// Dict and DictBytes nil.
	var sawASCII, sawUTF8 atomic.Bool
	_, err = colCol.ScanProjectedColumnsParallel(ctx, []string{"ASCIIURL", "UTF8Title"}, collections.ColumnarBatchScanOptions{
		Workers:                       2,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
	}, func(_ int, batch *collections.ProjectedColumnBatch) error {
		c0 := &batch.Columns[0]
		c1 := &batch.Columns[1]
		if !c0.DictAllASCII {
			return fmt.Errorf("expected ASCIIURL DictAllASCII=true")
		}
		if c1.DictAllASCII {
			return fmt.Errorf("expected UTF8Title DictAllASCII=false")
		}
		if c0.Dict != nil || c0.DictBytes != nil || len(c0.DictOffsets) <= 1 {
			return fmt.Errorf("expected flat-only ASCIIURL dict, got Dict=%v DictBytes=%v Offsets=%d", c0.Dict != nil, c0.DictBytes != nil, len(c0.DictOffsets))
		}
		if c1.Dict != nil || c1.DictBytes != nil || len(c1.DictOffsets) <= 1 {
			return fmt.Errorf("expected flat-only UTF8Title dict, got Dict=%v DictBytes=%v Offsets=%d", c1.Dict != nil, c1.DictBytes != nil, len(c1.DictOffsets))
		}
		sawASCII.Store(true)
		sawUTF8.Store(true)
		return nil
	})
	if err != nil {
		t.Fatalf("flat-only scan check: %v", err)
	}
	if !sawASCII.Load() || !sawUTF8.Load() {
		t.Fatalf("expected to observe both dict columns")
	}

	queries := []struct {
		name         string
		plan         QueryPlan
		checkCountOk bool
	}{
		{
			name: "GlobalAvgLenASCIIAndUTF8",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Aggs: []AggSpec{
						{Name: "avg_a", Op: AggAvg, Expr: Call("LENGTH", Field("ASCIIURL"))},
						{Name: "sum_a", Op: AggSum, Expr: Call("LENGTH", Field("ASCIIURL"))},
						{Name: "avg_u", Op: AggAvg, Expr: Call("CHAR_LENGTH", Field("UTF8Title"))},
						{Name: "sum_u", Op: AggSum, Expr: Call("CHAR_LENGTH", Field("UTF8Title"))},
						{Name: "c", Op: AggCountStar},
					},
				},
			},
		},
		{
			name: "GroupByInt64AvgLenASCII",
			plan: QueryPlan{
				Filter: Neq(Field("ASCIIURL"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "GroupID", Expr: Field("GroupID")}},
					Aggs: []AggSpec{
						{Name: "avg_l", Op: AggAvg, Expr: Call("LENGTH", Field("ASCIIURL"))},
						{Name: "c", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{{Field: "GroupID"}},
			},
		},
		{
			name: "GroupByInt64AvgLenUTF8",
			plan: QueryPlan{
				Filter: Neq(Field("UTF8Title"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "GroupID", Expr: Field("GroupID")}},
					Aggs: []AggSpec{
						{Name: "avg_l", Op: AggAvg, Expr: Call("LENGTH", Field("UTF8Title"))},
						{Name: "c", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{{Field: "GroupID"}},
			},
		},
		{
			name: "GroupBySameDictASCIIWithLen",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "ASCIIURL", Expr: Field("ASCIIURL")}},
					Aggs: []AggSpec{
						{Name: "avg_l", Op: AggAvg, Expr: Call("LENGTH", Field("ASCIIURL"))},
						{Name: "c", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{{Field: "ASCIIURL"}},
			},
		},
		{
			name: "GroupBySameDictUTF8WithLen",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "UTF8Title", Expr: Field("UTF8Title")}},
					Aggs: []AggSpec{
						{Name: "avg_l", Op: AggAvg, Expr: Call("LENGTH", Field("UTF8Title"))},
						{Name: "c", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{{Field: "UTF8Title"}},
			},
		},
		{
			name: "GroupByDictKeyFloatAggs",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "ASCIIURL", Expr: Field("ASCIIURL")}},
					Aggs: []AggSpec{
						{Name: "s", Op: AggSum, Expr: Field("Score")},
						{Name: "a", Op: AggAvg, Expr: Field("Score")},
						{Name: "c", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{{Field: "ASCIIURL"}},
			},
		},
		{
			name: "CountDistinctASCII",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Aggs: []AggSpec{
						{Name: "cd", Op: AggCountDistinct, Expr: Field("ASCIIURL")},
					},
				},
			},
		},
		{
			name: "CountDistinctUTF8",
			plan: QueryPlan{
				Filter: Neq(Field("UTF8Title"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Aggs: []AggSpec{
						{Name: "cd", Op: AggCountDistinct, Expr: Field("UTF8Title")},
					},
				},
			},
		},
		{
			name: "GroupByCountDistinctStrings",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "GroupID", Expr: Field("GroupID")}},
					Aggs: []AggSpec{
						{Name: "cd_a", Op: AggCountDistinct, Expr: Field("ASCIIURL")},
						{Name: "cd_u", Op: AggCountDistinct, Expr: Field("UTF8Title")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "GroupID"}},
			},
		},
		{
			name: "MultiKeyGroupByIntAndString",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "GroupID", Expr: Field("GroupID")},
						{Name: "ASCIIURL", Expr: Field("ASCIIURL")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Field: "GroupID"}, {Field: "ASCIIURL"}},
			},
		},
		{
			name: "FilteredScanAndTopN",
			plan: QueryPlan{
				Filter: Or(
					Like(Field("ASCIIURL"), "%treedb%"),
					Like(Field("UTF8Title"), "%日本語%"),
				),
				PostProject: []NamedExpr{
					{Name: "GroupID", Expr: Field("GroupID")},
					{Name: "ASCIIURL", Expr: Field("ASCIIURL")},
					{Name: "UTF8Title", Expr: Field("UTF8Title")},
					{Name: "Score", Expr: Field("Score")},
				},
				OrderBy: []OrderBySpec{{Field: "Score", Desc: true}, {Field: "GroupID"}},
				Limit:   10,
			},
		},
		{
			name:         "GroupByDistinctLimitEarlyExit",
			checkCountOk: true,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "ASCIIURL", Expr: Field("ASCIIURL")}},
				},
				Limit: 3,
			},
		},
	}

	opts := QueryOptions{
		NullSemantics: NullSemanticsSQL,
		Workers:       4,
	}

	// Run twice to cover both cold and warm column_block_cache decode paths.
	for pass := 0; pass < 2; pass++ {
		for _, q := range queries {
			t.Run(fmt.Sprintf("pass%d/%s", pass, q.name), func(t *testing.T) {
				rowCP, err := Compile(rowCol, mgr, q.plan, opts)
				if err != nil {
					t.Fatalf("compile row: %v", err)
				}
				want, err := rowCP.Execute(ctx)
				if err != nil {
					t.Fatalf("exec row: %v", err)
				}
				colCP, err := Compile(colCol, mgr, q.plan, opts)
				if err != nil {
					t.Fatalf("compile col: %v", err)
				}
				got, err := colCP.Execute(ctx)
				if err != nil {
					t.Fatalf("exec col: %v", err)
				}
				if got.Stats.Route != RouteColumnarScan {
					t.Fatalf("route=%s want %s", got.Stats.Route, RouteColumnarScan)
				}
				if got.Stats.PrimaryDocsRead != 0 {
					t.Fatalf("PrimaryDocsRead=%d want 0", got.Stats.PrimaryDocsRead)
				}
				if q.checkCountOk {
					if len(got.Rows) != len(want.Rows) {
						t.Fatalf("row count=%d want %d", len(got.Rows), len(want.Rows))
					}
					return
				}
				assertRowsEqual(t, q.name, got.Rows, want.Rows)
			})
		}
	}
}

func BenchmarkDictAllASCII_RuneLen(b *testing.B) {
	const dictSize = 4096
	const numRows = 65536
	entries := make([]string, dictSize)
	dictBytes := make([][]byte, dictSize)
	for i := 0; i < dictSize; i++ {
		s := "https://example.com/path/segment/page-" + strings.Repeat("x", i%96)
		entries[i] = s
		dictBytes[i] = []byte(s)
	}
	arena, offsets := buildFlatDictArena(entries)
	codes := make([]int64, numRows)
	for i := range codes {
		codes[i] = int64(i % dictSize)
	}

	colAllASCIIFlat := collections.ProjectedColumnSlice{
		Kind:         collections.ProjectedColumnString,
		DictArena:    arena,
		DictOffsets:  offsets,
		DictCodes:    codes,
		DictAllASCII: true,
	}
	colNoFlagSWARMemo := collections.ProjectedColumnSlice{
		Kind:         collections.ProjectedColumnString,
		DictBytes:    dictBytes,
		DictArena:    arena,
		DictOffsets:  offsets,
		DictCodes:    codes,
		DictAllASCII: false,
	}

	b.Run("DictAllASCII_FlatOffsets_O1", func(b *testing.B) {
		b.ReportAllocs()
		var sum int64
		for i := 0; i < b.N; i++ {
			var partSum int64
			for _, c := range codes {
				partSum += dictColumnRuneLenMemoAt(&colAllASCIIFlat, int(c), nil)
			}
			sum += partSum
		}
		benchInt64Sink = sum
	})

	b.Run("DictAllASCII_False_MemoSWAR", func(b *testing.B) {
		b.ReportAllocs()
		var sum int64
		for i := 0; i < b.N; i++ {
			cache := make([]uint32, dictSize)
			var partSum int64
			for _, c := range codes {
				partSum += dictColumnRuneLenMemoAt(&colNoFlagSWARMemo, int(c), cache)
			}
			sum += partSum
		}
		benchInt64Sink = sum
	})
}
