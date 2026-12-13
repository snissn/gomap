package query

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"sync"
	"testing"
	"unicode/utf8"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/zeebo/xxh3"
)

func TestFastBytesEqualSameLen_ExhaustiveLengths(t *testing.T) {
	for n := 0; n <= 96; n++ {
		a := make([]byte, n)
		b := make([]byte, n)
		for i := 0; i < n; i++ {
			a[i] = byte((i*31 + 7) & 0xff)
			b[i] = a[i]
		}
		if !fastBytesEqualSameLen(a, b) {
			t.Fatalf("len=%d: equal slices reported not equal", n)
		}
		for diffPos := 0; diffPos < n; diffPos++ {
			b[diffPos] ^= 0x01
			if fastBytesEqualSameLen(a, b) {
				t.Fatalf("len=%d diffPos=%d: unequal slices reported equal", n, diffPos)
			}
			b[diffPos] ^= 0x01
		}
	}
}

func TestIsAllASCIIBytes32AndDictRuneCountBytes_UTF8Parity(t *testing.T) {
	cases := []string{
		"",
		"a",
		"hello world",
		"https://www.example.com/path/to/resource?foo=bar&baz=1234567890",
		"café",
		"cafe\u0301",
		"https://пример.рф/путь/к/странице",
		"https://例え.jp/テスト/🚀/αβγ",
		"\x80",
		"\xff\xfe\xfd",
		"0123456789abcdef0123456789abcdef🚀",
		"0123456789abcdef0123456789abcde\x80",
		string(bytes.Repeat([]byte("a"), 129)),
		string(bytes.Repeat([]byte("a"), 128)) + "é",
	}
	for _, s := range cases {
		b := []byte(s)
		wantASCII := isASCIIBytes(b)
		if got := isAllASCIIBytes32(b); got != wantASCII {
			t.Fatalf("isAllASCIIBytes32(%q) = %v, want %v", s, got, wantASCII)
		}
		wantRunes := utf8.RuneCount(b)
		if got := dictRuneCountBytes(b); got != wantRunes {
			t.Fatalf("dictRuneCountBytes(%q) = %d, want %d", s, got, wantRunes)
		}
		if got := dictRuneCountString(s); got != wantRunes {
			t.Fatalf("dictRuneCountString(%q) = %d, want %d", s, got, wantRunes)
		}
	}

	// Test every non-ASCII byte position across 0..72 bytes.
	for n := 1; n <= 72; n++ {
		buf := bytes.Repeat([]byte("x"), n)
		if !isAllASCIIBytes32(buf) || dictRuneCountBytes(buf) != n {
			t.Fatalf("pure ASCII len=%d failed", n)
		}
		for pos := 0; pos < n; pos++ {
			buf[pos] = 0xc3
			if isAllASCIIBytes32(buf) {
				t.Fatalf("len=%d pos=%d: expected non-ASCII", n, pos)
			}
			want := utf8.RuneCount(buf)
			if got := dictRuneCountBytes(buf); got != want {
				t.Fatalf("len=%d pos=%d: dictRuneCountBytes=%d want %d", n, pos, got, want)
			}
			buf[pos] = 'x'
		}
	}
}

func TestPairHashSet_FlatLayoutGrowToAndNoDupGrow(t *testing.T) {
	s := newPairHashSet(64)
	want := make(map[[2]int64]struct{})
	for i := 0; i < 44; i++ {
		k, v := int64(i), int64(i*7+3)
		h := pairHash(k, v)
		if !s.insertWithHash(k, v, h) {
			t.Fatalf("expected insert for (%d,%d)", k, v)
		}
		want[[2]int64{k, v}] = struct{}{}
	}
	beforeCap := len(s.tags)
	// Re-inserting existing keys at the load limit must NOT grow the table.
	for i := 0; i < 44; i++ {
		k, v := int64(i), int64(i*7+3)
		if s.insertWithHash(k, v, pairHash(k, v)) {
			t.Fatalf("duplicate (%d,%d) reported inserted", k, v)
		}
	}
	if len(s.tags) != beforeCap {
		t.Fatalf("duplicate insert grew table: %d -> %d", beforeCap, len(s.tags))
	}

	// Explicit pre-sizing via growTo must preserve all items and support further inserts.
	s.growTo(pairHashCapForItems(500))
	if len(s.tags) < 512 {
		t.Fatalf("growTo(500 items) cap=%d want >= 512", len(s.tags))
	}
	for i := 0; i < 500; i++ {
		k, v := int64(i%37), int64(i*13-5)
		h := pairHash(k, v)
		ins := s.insertWithHash(k, v, h)
		_, existed := want[[2]int64{k, v}]
		if ins == existed {
			t.Fatalf("(%d,%d): inserted=%v existed=%v", k, v, ins, existed)
		}
		want[[2]int64{k, v}] = struct{}{}
	}
	if s.len() != len(want) {
		t.Fatalf("len=%d want %d", s.len(), len(want))
	}
	seen := make(map[[2]int64]struct{}, s.len())
	for _, kv := range s.pairs {
		seen[[2]int64{kv.k, kv.v}] = struct{}{}
	}
	if len(seen) != len(want) {
		t.Fatalf("iterated count=%d want %d", len(seen), len(want))
	}
	for k := range want {
		if _, ok := seen[k]; !ok {
			t.Fatalf("missing pair %v after growTo", k)
		}
	}
}

func TestBytesKeyTypedGroupTable_NoDupGrowAndShortKeyParity(t *testing.T) {
	tbl := newBytesKeyTypedGroupTable(64, 1)
	keys := make([][]byte, 44)
	for i := 0; i < 44; i++ {
		// Cover lengths from 0..43 bytes including UTF-8.
		if i == 0 {
			keys[i] = []byte{}
		} else {
			keys[i] = []byte(fmt.Sprintf("%0*d", i, i))
		}
		idx, inserted, fits := tbl.findOrInsertBytes(keys[i], xxh3.Hash(keys[i]))
		if !fits || !inserted || idx != i {
			t.Fatalf("insert %d: idx=%d inserted=%v fits=%v", i, idx, inserted, fits)
		}
	}
	beforeCap := len(tbl.tags)
	for i, k := range keys {
		idx, inserted, fits := tbl.findOrInsertBytes(k, xxh3.Hash(k))
		if !fits || inserted || idx != i {
			t.Fatalf("lookup %d: idx=%d inserted=%v fits=%v", i, idx, inserted, fits)
		}
	}
	if len(tbl.tags) != beforeCap {
		t.Fatalf("duplicate lookup grew bytesKeyTypedGroupTable: %d -> %d", beforeCap, len(tbl.tags))
	}
}

func mustNewTestArenaGroupTable(tb testing.TB, keyCount int, aggSpecs []compiledAggSpec) *arenaGroupTable {
	tb.Helper()
	tbl, err := newArenaGroupTable(keyCount, aggSpecs, NullSemanticsSQL, &ByteArena{}, &ValueArena{}, 0, nil)
	if err != nil {
		tb.Fatalf("newArenaGroupTable: %v", err)
	}
	return tbl
}

func TestArenaGroupTable_FindOrCreateGroupWithHash_Parity(t *testing.T) {
	tbl := mustNewTestArenaGroupTable(t, 1, []compiledAggSpec{{op: AggCountStar}})

	// Test string keys of lengths 0..64, UTF-8, NULL/Missing equivalence, and Int64/Float64 equivalence.
	strKeys := []string{
		"",
		"a",
		"ab",
		"abc",
		"abcd",
		"abcdefgh",
		"abcdefgh12345678",
		"0123456789abcdef0123456789abcdef",
		"0123456789abcdef0123456789abcdef_longer_key_value",
		"https://пример.рф/путь",
		"🚀",
	}
	wantIdx := make(map[string]int, len(strKeys))
	for _, s := range strKeys {
		k := []Value{StringBytesValue([]byte(s))}
		idx, err := tbl.findOrCreateGroup(k)
		if err != nil {
			t.Fatalf("findOrCreateGroup(%q): %v", s, err)
		}
		wantIdx[s] = idx
	}
	// Verify every lookup hits the exact same entryIdx.
	for _, s := range strKeys {
		k := []Value{StringBytesValue([]byte(s))}
		idx, err := tbl.findOrCreateGroup(k)
		if err != nil {
			t.Fatalf("repeat findOrCreateGroup(%q): %v", s, err)
		}
		if idx != wantIdx[s] {
			t.Fatalf("repeat %q: idx=%d want %d", s, idx, wantIdx[s])
		}
	}
	// Int64(42) and Float64(42.0) must map to the same group.
	idxI, err := tbl.findOrCreateGroup([]Value{Int64Value(42)})
	if err != nil {
		t.Fatalf("int64(42): %v", err)
	}
	idxF, err := tbl.findOrCreateGroup([]Value{Float64Value(42.0)})
	if err != nil {
		t.Fatalf("float64(42.0): %v", err)
	}
	if idxI != idxF {
		t.Fatalf("Int64(42) idx=%d != Float64(42.0) idx=%d", idxI, idxF)
	}
	// Null and Missing must map to the same group.
	idxN, err := tbl.findOrCreateGroup([]Value{NullValue()})
	if err != nil {
		t.Fatalf("null: %v", err)
	}
	idxM, err := tbl.findOrCreateGroup([]Value{MissingValue()})
	if err != nil {
		t.Fatalf("missing: %v", err)
	}
	if idxN != idxM {
		t.Fatalf("Null idx=%d != Missing idx=%d", idxN, idxM)
	}
}

func TestAccumulateGlobalAndSameDictColPart_UTF8AndNullParity(t *testing.T) {
	ctx := context.Background()
	dictStrings := []string{
		"https://www.example.com/a",
		"https://пример.рф/путь/к/странице",
		"https://例え.jp/🚀",
		"plain-no-scheme",
		"",
	}
	var arena []byte
	offsets := make([]uint32, 0, len(dictStrings)+1)
	dictBytes := make([][]byte, len(dictStrings))
	for i, s := range dictStrings {
		offsets = append(offsets, uint32(len(arena)))
		arena = append(arena, s...)
		dictBytes[i] = arena[offsets[i]:len(arena)]
	}
	offsets = append(offsets, uint32(len(arena)))

	const rows = 500
	codes := make([]int64, rows)
	valid := make([]bool, rows)
	var wantNonNull, wantRuneSum int64
	wantMin := int64(math.MaxInt64)
	wantMax := int64(math.MinInt64)
	for r := 0; r < rows; r++ {
		if r%11 == 0 {
			valid[r] = false
			codes[r] = 0
			continue
		}
		valid[r] = true
		c := r % len(dictStrings)
		codes[r] = int64(c)
		rl := int64(utf8.RuneCountInString(dictStrings[c]))
		wantNonNull++
		wantRuneSum += rl
		if rl < wantMin {
			wantMin = rl
		}
		if rl > wantMax {
			wantMax = rl
		}
	}

	batch := &collections.ProjectedColumnBatch{
		Rows: rows,
		Columns: []collections.ProjectedColumnSlice{
			{
				Kind:        collections.ProjectedColumnString,
				DictBytes:   dictBytes,
				DictArena:   arena,
				DictOffsets: offsets,
				DictCodes:   codes,
				Valid:       valid,
			},
		},
	}

	plan := columnarDictEvalPlan{
		keyKind: dictEvalKeyGlobal,
		aggs: []dictEvalAggSpec{
			{kind: dictEvalAggCountStar, op: AggCountStar},
			{kind: dictEvalAggLength, op: AggSum, colSlot: 0},
			{kind: dictEvalAggLength, op: AggAvg, colSlot: 0},
			{kind: dictEvalAggLength, op: AggMin, colSlot: 0},
			{kind: dictEvalAggLength, op: AggMax, colSlot: 0},
			{kind: dictEvalAggLength, op: AggCount, colSlot: 0},
		},
		hasLenAgg: true,
	}
	aggSpecs := []compiledAggSpec{
		{op: AggCountStar},
		{op: AggSum},
		{op: AggAvg},
		{op: AggMin},
		{op: AggMax},
		{op: AggCount},
	}
	tbl := mustNewTestArenaGroupTable(t, 0, aggSpecs)
	ok, err := accumulateGlobalDictLenPart(ctx, batch, plan, false, nil, tbl)
	if err != nil || !ok {
		t.Fatalf("accumulateGlobalDictLenPart: ok=%v err=%v", ok, err)
	}
	if len(tbl.entries) != 1 {
		t.Fatalf("entries=%d want 1", len(tbl.entries))
	}
	if tbl.aggs[0].count != rows {
		t.Fatalf("count*=%d want %d", tbl.aggs[0].count, rows)
	}
	if tbl.aggs[1].sumInt() != wantRuneSum {
		t.Fatalf("sum=%d want %d", tbl.aggs[1].sumInt(), wantRuneSum)
	}
	wantAvg := float64(wantRuneSum) / float64(wantNonNull)
	gotAvg := tbl.finalizeAgg(&tbl.aggs[2]).F64
	if math.Abs(gotAvg-wantAvg) > 1e-9 || tbl.aggs[2].count != wantNonNull {
		t.Fatalf("avg=(%v/%d) want (%v/%d)", gotAvg, tbl.aggs[2].count, wantAvg, wantNonNull)
	}
	gotMin := tbl.finalizeAgg(&tbl.aggs[3]).I64
	gotMax := tbl.finalizeAgg(&tbl.aggs[4]).I64
	if gotMin != wantMin || gotMax != wantMax {
		t.Fatalf("min/max=(%d,%d) want (%d,%d)", gotMin, gotMax, wantMin, wantMax)
	}
	if tbl.aggs[5].count != wantNonNull {
		t.Fatalf("count(len)=%d want %d", tbl.aggs[5].count, wantNonNull)
	}
}

func makeBenchDictURLBatch(rows, dictSize int, withUTF8 bool) *collections.ProjectedColumnBatch {
	var arena []byte
	offsets := make([]uint32, 0, dictSize+1)
	dictBytes := make([][]byte, dictSize)
	for i := 0; i < dictSize; i++ {
		offsets = append(offsets, uint32(len(arena)))
		var s string
		if withUTF8 && i%16 == 0 {
			s = fmt.Sprintf("https://www.host-%d.пример.рф/path/item/%d?q=val%d", i%64, i, i%97)
		} else {
			s = fmt.Sprintf("https://www.host-%d.example.com/path/item/%d?q=val%d", i%64, i, i%97)
		}
		arena = append(arena, s...)
		dictBytes[i] = arena[offsets[i]:len(arena)]
	}
	offsets = append(offsets, uint32(len(arena)))
	codes := make([]int64, rows)
	for r := 0; r < rows; r++ {
		codes[r] = int64((r * 2654435761) % dictSize)
	}
	return &collections.ProjectedColumnBatch{
		Rows: rows,
		Columns: []collections.ProjectedColumnSlice{
			{
				Kind:        collections.ProjectedColumnString,
				DictBytes:   dictBytes,
				DictArena:   arena,
				DictOffsets: offsets,
				DictCodes:   codes,
			},
		},
	}
}

func BenchmarkAccumulateSameDictColPart(b *testing.B) {
	ctx := context.Background()
	for _, tc := range []struct {
		name     string
		withUTF8 bool
	}{
		{name: "PureASCII", withUTF8: false},
		{name: "MixedUTF8", withUTF8: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			batch := makeBenchDictURLBatch(65536, 4096, tc.withUTF8)
			plan := columnarDictEvalPlan{
				keyKind:     dictEvalKeyRegexpReplace,
				keySlot:     0,
				keyExpr:     &CompiledExpr{fastURLHostExtract: true},
				sameColOnly: true,
				hasLenAgg:   true,
				aggs: []dictEvalAggSpec{
					{kind: dictEvalAggLength, op: AggAvg, colSlot: 0},
					{kind: dictEvalAggCountStar, op: AggCountStar},
					{kind: dictEvalAggSameDictField, op: AggMin, colSlot: 0},
				},
			}
			aggSpecs := []compiledAggSpec{
				{op: AggAvg},
				{op: AggCountStar},
				{op: AggMin},
			}
			scratch := &ExecutorScratch{GroupKeys: make([]Value, 1)}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tbl := mustNewTestArenaGroupTable(b, 1, aggSpecs)
				ok, err := accumulateSameDictColPart(ctx, batch, plan, false, nil, tbl, scratch)
				if err != nil || !ok {
					b.Fatalf("ok=%v err=%v", ok, err)
				}
			}
		})
	}
}

func BenchmarkAccumulateGlobalDictLenPart(b *testing.B) {
	ctx := context.Background()
	batch := makeBenchDictURLBatch(65536, 4096, false)
	plan := columnarDictEvalPlan{
		keyKind:   dictEvalKeyGlobal,
		hasLenAgg: true,
		aggs: []dictEvalAggSpec{
			{kind: dictEvalAggLength, op: AggAvg, colSlot: 0},
			{kind: dictEvalAggCountStar, op: AggCountStar},
		},
	}
	aggSpecs := []compiledAggSpec{{op: AggAvg}, {op: AggCountStar}}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tbl := mustNewTestArenaGroupTable(b, 0, aggSpecs)
		ok, err := accumulateGlobalDictLenPart(ctx, batch, plan, false, nil, tbl)
		if err != nil || !ok {
			b.Fatalf("ok=%v err=%v", ok, err)
		}
	}
}

func BenchmarkPairHashSetMergePreSized(b *testing.B) {
	const workers = 4
	const pairsPerWorker = 8192
	workerSets := make([]*pairHashSet, workers)
	for w := 0; w < workers; w++ {
		s := newPairHashSet(64)
		for i := 0; i < pairsPerWorker; i++ {
			k := int64((i*31 + w*7) % 1024)
			v := int64(i*131 + w*17)
			s.insertWithHash(k, v, pairHash(k, v))
		}
		workerSets[w] = s
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		total := 0
		for _, ws := range workerSets {
			total += ws.len()
		}
		merged := newPairHashSet(pairHashCapForItems(total))
		for _, ws := range workerSets {
			for _, kv := range ws.pairs {
				merged.insertWithHash(kv.k, kv.v, pairHash(kv.k, kv.v))
			}
		}
		if merged.len() == 0 {
			b.Fatal("empty")
		}
	}
}

func BenchmarkBytesKeyTypedGroupTableFindOrInsertBytes(b *testing.B) {
	const numKeys = 2048
	const lookups = 32768
	keys := make([][]byte, numKeys)
	hashes := make([]uint64, numKeys)
	for i := 0; i < numKeys; i++ {
		keys[i] = []byte(fmt.Sprintf("host-%04d.com", i))
		hashes[i] = xxh3.Hash(keys[i])
	}
	order := make([]int, lookups)
	for i := 0; i < lookups; i++ {
		order[i] = (i * 2654435761) % numKeys
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tbl := newBytesKeyTypedGroupTable(64, 1)
		for _, idx := range order {
			_, _, fits := tbl.findOrInsertBytes(keys[idx], hashes[idx])
			if !fits {
				b.Fatal("overflow")
			}
		}
	}
}

func BenchmarkArenaGroupTableFindOrCreateGroupWithHash(b *testing.B) {
	const numKeys = 2048
	const lookups = 32768
	keys := make([][]Value, numKeys)
	hashes := make([]uint64, numKeys)
	for i := 0; i < numKeys; i++ {
		v := StringBytesValue([]byte(fmt.Sprintf("host-%04d.example", i)))
		keys[i] = []Value{v}
		hashes[i] = HashValue(v)
	}
	order := make([]int, lookups)
	for i := 0; i < lookups; i++ {
		order[i] = (i * 2654435761) % numKeys
	}
	aggSpecs := []compiledAggSpec{{op: AggCountStar}}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tbl := mustNewTestArenaGroupTable(b, 1, aggSpecs)
		for _, idx := range order {
			if _, err := tbl.findOrCreateGroupWithHash(hashes[idx], keys[idx]); err != nil {
				b.Fatal(err)
			}
		}
	}
}

func TestAccumulateDictEval_RaceParity(t *testing.T) {
	ctx := context.Background()
	batch := makeBenchDictURLBatch(2048, 256, true)
	plan := columnarDictEvalPlan{
		keyKind:     dictEvalKeyRegexpReplace,
		keySlot:     0,
		keyExpr:     &CompiledExpr{fastURLHostExtract: true},
		sameColOnly: true,
		hasLenAgg:   true,
		aggs: []dictEvalAggSpec{
			{kind: dictEvalAggLength, op: AggAvg, colSlot: 0},
			{kind: dictEvalAggCountStar, op: AggCountStar},
			{kind: dictEvalAggSameDictField, op: AggMin, colSlot: 0},
		},
	}
	aggSpecs := []compiledAggSpec{{op: AggAvg}, {op: AggCountStar}, {op: AggMin}}

	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tbl, err := newArenaGroupTable(1, aggSpecs, NullSemanticsSQL, &ByteArena{}, &ValueArena{}, 0, nil)
			if err != nil {
				errs <- err
				return
			}
			scratch := &ExecutorScratch{GroupKeys: make([]Value, 1)}
			ok, err := accumulateSameDictColPart(ctx, batch, plan, false, nil, tbl, scratch)
			if err != nil {
				errs <- err
				return
			}
			if !ok {
				errs <- fmt.Errorf("expected ok=true")
				return
			}
			if len(tbl.entries) != 64 {
				errs <- fmt.Errorf("entries=%d want 64", len(tbl.entries))
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}
