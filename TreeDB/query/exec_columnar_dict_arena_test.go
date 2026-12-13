package query

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/zeebo/xxh3"
)

func TestBytesOpenSet_UTF8AndHighCardinality(t *testing.T) {
	const numShards = 64
	var shards [numShards]*bytesOpenSet
	want := make(map[string]struct{})

	samples := []string{
		"a",
		"https://example.com/path?q=1",
		"https://пример.рф/путь/к/странице",
		"https://例え.jp/テスト/🚀/αβγ",
		"café",
		"cafe\u0301",
		"\x00binary\xffkey",
	}
	for i := 0; i < 4000; i++ {
		samples = append(samples, fmt.Sprintf("https://host-%d.example.org/p/%d/λ=%d", i%37, i, i%11))
	}
	// Repeat all samples to verify deduplication.
	samples = append(samples, samples...)

	for _, s := range samples {
		b := stringAsReadOnlyBytes(s)
		h := xxh3.Hash(b)
		si := (h >> 58) & (numShards - 1)
		if shards[si] == nil {
			shards[si] = newBytesOpenSet(64)
		}
		_, existed := want[s]
		inserted := shards[si].insertWithHash(b, h)
		if inserted == existed {
			t.Fatalf("insertWithHash(%q) = %v, existed=%v", s, inserted, existed)
		}
		want[s] = struct{}{}
	}

	gotTotal := 0
	for i := range shards {
		if shards[i] != nil {
			gotTotal += shards[i].len()
			if shards[i].approxBytes() <= 0 {
				t.Fatalf("shard %d approxBytes=%d want > 0", i, shards[i].approxBytes())
			}
		}
	}
	if gotTotal != len(want) {
		t.Fatalf("total distinct=%d want %d", gotTotal, len(want))
	}
}

func TestBytesOpenSet_BudgetPreCheckAndNoDuplicateGrow(t *testing.T) {
	// 1. Oversized value must be rejected BEFORE allocating/copying into arena.
	s := newBytesOpenSet(64)
	var distinctMem atomic.Int64
	shardMem := s.approxBytes()
	distinctMem.Store(shardMem)
	maxMem := shardMem + 1024

	bigVal := bytes.Repeat([]byte("x"), 64*1024)
	inserted, err := s.insertWithHashBudget(bigVal, xxh3.Hash(bigVal), maxMem, &distinctMem, &shardMem)
	if !errors.Is(err, ErrMemoryLimitExceeded) || inserted {
		t.Fatalf("oversized insert: inserted=%v err=%v want ErrMemoryLimitExceeded", inserted, err)
	}
	if s.len() != 0 || len(s.arena) != 0 || cap(s.arena) != 0 {
		t.Fatalf("oversized insert mutated set: len=%d arenaLen=%d arenaCap=%d", s.len(), len(s.arena), cap(s.arena))
	}

	// 2. Reaching load threshold (44/64) and inserting a duplicate must NOT grow table or memory.
	s2 := newBytesOpenSet(64)
	var mem2 atomic.Int64
	sm2 := s2.approxBytes()
	mem2.Store(sm2)
	var keys [][]byte
	for i := 0; i < 44; i++ {
		k := []byte(fmt.Sprintf("k-%03d", i))
		keys = append(keys, k)
		ins, err := s2.insertWithHashBudget(k, xxh3.Hash(k), 1<<20, &mem2, &sm2)
		if err != nil || !ins {
			t.Fatalf("insert %d: ins=%v err=%v", i, ins, err)
		}
	}
	beforeTags := len(s2.tags)
	beforeBytes := s2.approxBytes()
	// Exact budget = current usage; repeating an existing key must succeed without growing.
	ins, err := s2.insertWithHashBudget(keys[0], xxh3.Hash(keys[0]), mem2.Load(), &mem2, &sm2)
	if err != nil || ins {
		t.Fatalf("duplicate at threshold: ins=%v err=%v want (false, nil)", ins, err)
	}
	if len(s2.tags) != beforeTags || s2.approxBytes() != beforeBytes {
		t.Fatalf("duplicate grew table: tags %d->%d bytes %d->%d", beforeTags, len(s2.tags), beforeBytes, s2.approxBytes())
	}
}

func TestInt64CountTable_ParityWithMap(t *testing.T) {
	tbl := newInt64CountTable(64)
	want := make(map[int64]int64)

	keys := []int64{0, -1, 1, math.MinInt64, math.MaxInt64, 42, -42}
	for i := 0; i < 5000; i++ {
		keys = append(keys, int64((i*2654435761)%733)-366)
	}
	for _, k := range keys {
		tbl.inc(k)
		want[k]++
	}
	if len(tbl.keys) != len(want) {
		t.Fatalf("len(tbl.keys)=%d want %d", len(tbl.keys), len(want))
	}
	for i, k := range tbl.keys {
		if got, ok := want[k]; !ok || tbl.counts[i] != got {
			t.Fatalf("key %d: got count %d, want %d (ok=%v)", k, tbl.counts[i], got, ok)
		}
	}
}

func TestPairHashSetPartitioned_NoBitAliasing(t *testing.T) {
	var parts [pairHashPartitions]*pairHashSet
	for i := range parts {
		parts[i] = newPairHashSet(64)
	}
	want := make(map[[2]int64]struct{})

	edge := []int64{0, 1, -1, math.MinInt64, math.MaxInt64}
	for _, k := range edge {
		for _, v := range edge {
			h := pairHash(k, v)
			pi := pairHashPartIdx(h)
			inserted := parts[pi].insertWithHash(k, v, h)
			_, existed := want[[2]int64{k, v}]
			if inserted == existed {
				t.Fatalf("edge (%d,%d): inserted=%v existed=%v", k, v, inserted, existed)
			}
			want[[2]int64{k, v}] = struct{}{}
		}
	}
	for i := 0; i < 20000; i++ {
		k := int64(i % 197)
		v := int64((i * 131) % 503)
		h := pairHash(k, v)
		pi := pairHashPartIdx(h)
		inserted := parts[pi].insertWithHash(k, v, h)
		_, existed := want[[2]int64{k, v}]
		if inserted == existed {
			t.Fatalf("pair (%d,%d): inserted=%v existed=%v", k, v, inserted, existed)
		}
		want[[2]int64{k, v}] = struct{}{}
	}

	gotTotal := 0
	for i := range parts {
		gotTotal += len(parts[i].pairs)
	}
	if gotTotal != len(want) {
		t.Fatalf("partitioned pair count=%d want %d", gotTotal, len(want))
	}
}

func TestBytesKeyTypedGroupTable_ShardedMergeParity(t *testing.T) {
	shards := make([]*bytesKeyTypedGroupTable, keyMergeShards)
	for i := range shards {
		shards[i] = newBytesKeyTypedGroupTable(64, 2)
	}
	want := make(map[string]int64)
	var wantNull int64

	for i := 0; i < 3000; i++ {
		if i%17 == 0 {
			s := keyMergeShardIdx(bytesKeyNullHash)
			idx, _ := shards[s].findOrInsertNull()
			shards[s].aggs[idx*2].count++
			wantNull++
			continue
		}
		key := fmt.Sprintf("группа-%d-λ", i%401)
		b := []byte(key)
		h := xxh3.Hash(b)
		s := keyMergeShardIdx(h)
		idx, _, fits := shards[s].findOrInsertBytes(b, h)
		if !fits {
			t.Fatalf("findOrInsertBytes failed to fit for %q", key)
		}
		shards[s].aggs[idx*2].count++
		want[key]++
	}

	gotKeys := 0
	var gotNull int64
	for _, sh := range shards {
		for i := range sh.keyHashes {
			kb, isNull := sh.keyBytes(i)
			if isNull {
				gotNull += sh.aggs[i*2].count
				continue
			}
			gotKeys++
			if got, ok := want[string(kb)]; !ok || sh.aggs[i*2].count != got {
				t.Fatalf("key %q: got %d want %d", string(kb), sh.aggs[i*2].count, got)
			}
		}
	}
	if gotKeys != len(want) || gotNull != wantNull {
		t.Fatalf("gotKeys=%d want %d; gotNull=%d want %d", gotKeys, len(want), gotNull, wantNull)
	}
}

func TestSameDictLocalGroupTable_RegexpCollapseParityConcurrent(t *testing.T) {
	// Build a dictionary with multi-byte UTF-8 URLs collapsing to 8 hosts + non-URL strings + NULLs.
	const numDict = 512
	dictBytes := make([][]byte, numDict)
	for i := 0; i < numDict; i++ {
		switch i % 4 {
		case 0:
			dictBytes[i] = []byte(fmt.Sprintf("https://www.host%d.example.com/path/%d/путь", i%8, i))
		case 1:
			dictBytes[i] = []byte(fmt.Sprintf("http://host%d.example.com/item/%d/🚀", i%8, i))
		case 2:
			dictBytes[i] = []byte(fmt.Sprintf("https://пример%d.рф/стр/%d", i%4, i))
		default:
			dictBytes[i] = []byte(fmt.Sprintf("plain-token-%d-αβγ", i%6))
		}
	}

	const numRows = 4096
	codes := make([]int64, numRows)
	valid := make([]bool, numRows)
	for r := 0; r < numRows; r++ {
		if r%23 == 0 {
			valid[r] = false
			codes[r] = -1
		} else {
			valid[r] = true
			codes[r] = int64((r * 7) % numDict)
		}
	}

	// Compute reference expected values directly.
	type expAgg struct {
		count  int64
		sumLen int64
		minLen int64
		maxLen int64
		minStr string
		maxStr string
	}
	expected := make(map[string]*expAgg)
	var expectedNullCount int64
	for r := 0; r < numRows; r++ {
		if !valid[r] {
			expectedNullCount++
			continue
		}
		raw := dictBytes[codes[r]]
		kBytes := raw
		if host, ok := extractURLHostBytes(raw); ok {
			kBytes = host
		}
		k := string(kBytes)
		rl := int64(utf8.RuneCount(raw))
		rawStr := string(raw)
		e := expected[k]
		if e == nil {
			expected[k] = &expAgg{
				count:  1,
				sumLen: rl,
				minLen: rl,
				maxLen: rl,
				minStr: rawStr,
				maxStr: rawStr,
			}
		} else {
			e.count++
			e.sumLen += rl
			if rl < e.minLen {
				e.minLen = rl
			}
			if rl > e.maxLen {
				e.maxLen = rl
			}
			if rawStr < e.minStr {
				e.minStr = rawStr
			}
			if rawStr > e.maxStr {
				e.maxStr = rawStr
			}
		}
	}

	plan := columnarDictEvalPlan{
		keyKind:     dictEvalKeyRegexpReplace,
		keySlot:     0,
		keyExpr:     &CompiledExpr{fastURLHostExtract: true},
		sameColOnly: true,
		hasLenAgg:   true,
		aggs: []dictEvalAggSpec{
			{op: AggCountStar, kind: dictEvalAggCountStar},
			{op: AggAvg, kind: dictEvalAggLength, colSlot: 0},
			{op: AggMin, kind: dictEvalAggLength, colSlot: 0},
			{op: AggMax, kind: dictEvalAggLength, colSlot: 0},
			{op: AggMin, kind: dictEvalAggSameDictField, colSlot: 0},
			{op: AggMax, kind: dictEvalAggSameDictField, colSlot: 0},
		},
	}

	aggSpecs := []compiledAggSpec{
		{name: "c", op: AggCountStar},
		{name: "avg_l", op: AggAvg},
		{name: "min_l", op: AggMin},
		{name: "max_l", op: AggMax},
		{name: "min_s", op: AggMin},
		{name: "max_s", op: AggMax},
	}

	batch := &collections.ProjectedColumnBatch{
		Rows: numRows,
		Columns: []collections.ProjectedColumnSlice{{
			Kind:      collections.ProjectedColumnString,
			DictBytes: dictBytes,
			DictCodes: codes,
			Valid:     valid,
		}},
	}

	// Run concurrently across 8 goroutines to exercise pool safety under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			scratch := AcquireExecutorScratch(0)
			defer scratch.Release()
			scratch.GroupKeys = make([]Value, 1)
			tbl, err := newArenaGroupTable(1, aggSpecs, NullSemanticsSQL, &scratch.Bytes, &scratch.Values, 0, nil)
			if err != nil {
				errCh <- fmt.Errorf("newArenaGroupTable err: %w", err)
				return
			}
			handled, err := accumulateSameDictColPart(context.Background(), batch, plan, false, nil, tbl, scratch)
			if err != nil {
				errCh <- fmt.Errorf("accumulateSameDictColPart err: %w", err)
				return
			}
			if !handled {
				errCh <- fmt.Errorf("accumulateSameDictColPart returned handled=false")
				return
			}
			wantGroups := len(expected)
			if expectedNullCount > 0 {
				wantGroups++
			}
			if len(tbl.entries) != wantGroups {
				errCh <- fmt.Errorf("groups=%d want %d", len(tbl.entries), wantGroups)
				return
			}
			for idx, ent := range tbl.entries {
				base := idx * len(aggSpecs)
				if ent.keys[0].Kind == KindNull {
					if tbl.aggs[base].count != expectedNullCount {
						errCh <- fmt.Errorf("null group count=%d want %d", tbl.aggs[base].count, expectedNullCount)
						return
					}
					continue
				}
				k := string(ent.keys[0].Bytes)
				exp, ok := expected[k]
				if !ok {
					errCh <- fmt.Errorf("unexpected group key %q", k)
					return
				}
				if got := tbl.aggs[base].count; got != exp.count {
					errCh <- fmt.Errorf("key %q count=%d want %d", k, got, exp.count)
					return
				}
				avgVal := tbl.finalizeAgg(&tbl.aggs[base+1])
				wantAvg := float64(exp.sumLen) / float64(exp.count)
				if math.Abs(avgVal.F64-wantAvg) > 1e-9 {
					errCh <- fmt.Errorf("key %q avg=%v want %v", k, avgVal.F64, wantAvg)
					return
				}
				minLenVal := tbl.finalizeAgg(&tbl.aggs[base+2])
				if minLenVal.I64 != exp.minLen {
					errCh <- fmt.Errorf("key %q minLen=%d want %d", k, minLenVal.I64, exp.minLen)
					return
				}
				maxLenVal := tbl.finalizeAgg(&tbl.aggs[base+3])
				if maxLenVal.I64 != exp.maxLen {
					errCh <- fmt.Errorf("key %q maxLen=%d want %d", k, maxLenVal.I64, exp.maxLen)
					return
				}
				minStrVal := tbl.finalizeAgg(&tbl.aggs[base+4])
				if string(minStrVal.Bytes) != exp.minStr {
					errCh <- fmt.Errorf("key %q minStr=%q want %q", k, string(minStrVal.Bytes), exp.minStr)
					return
				}
				maxStrVal := tbl.finalizeAgg(&tbl.aggs[base+5])
				if string(maxStrVal.Bytes) != exp.maxStr {
					errCh <- fmt.Errorf("key %q maxStr=%q want %q", k, string(maxStrVal.Bytes), exp.maxStr)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestSameDictLocalGroupTable_BudgetPreCheck(t *testing.T) {
	aggSpecs := []compiledAggSpec{{name: "c", op: AggCountStar}}
	scratch := AcquireExecutorScratch(0)
	defer scratch.Release()
	tbl, err := newArenaGroupTable(1, aggSpecs, NullSemanticsSQL, &scratch.Bytes, &scratch.Values, 4096, nil)
	if err != nil {
		t.Fatalf("newArenaGroupTable: %v", err)
	}
	local := acquireSameDictLocalGroupTable(64, 1, false)
	defer releaseSameDictLocalGroupTable(local)

	bigKey := bytes.Repeat([]byte("z"), 64*1024)
	_, _, err = local.findOrInsertBytes(bigKey, xxh3.Hash(bigKey), tbl)
	if !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("oversized local key: got err=%v want ErrMemoryLimitExceeded", err)
	}
	if len(local.keyHashes) != 0 || len(local.keyArena) != 0 {
		t.Fatalf("oversized local key mutated table: keys=%d arenaLen=%d", len(local.keyHashes), len(local.keyArena))
	}

	// Verify combined (local + worker tbl) memory is enforced during flush (both with and without sharedMem).
	bigDictVal := bytes.Repeat([]byte("a"), 600*1024)
	batch := &collections.ProjectedColumnBatch{
		Rows: 1,
		Columns: []collections.ProjectedColumnSlice{{
			Kind:      collections.ProjectedColumnString,
			DictBytes: [][]byte{bigDictVal},
			DictCodes: []int64{0},
		}},
	}
	plan := columnarDictEvalPlan{
		keyKind:     dictEvalKeyRegexpReplace,
		keySlot:     0,
		keyExpr:     &CompiledExpr{fastURLHostExtract: true},
		sameColOnly: true,
		aggs:        []dictEvalAggSpec{{op: AggCountStar, kind: dictEvalAggCountStar}},
	}
	for _, useShared := range []bool{false, true} {
		var shared atomic.Int64
		var sharedPtr *atomic.Int64
		if useShared {
			sharedPtr = &shared
		}
		scr := AcquireExecutorScratch(0)
		scr.GroupKeys = make([]Value, 1)
		t2, err := newArenaGroupTable(1, aggSpecs, NullSemanticsSQL, &scr.Bytes, &scr.Values, 1<<20, sharedPtr)
		if err != nil {
			scr.Release()
			t.Fatalf("newArenaGroupTable (shared=%v): %v", useShared, err)
		}
		_, err = accumulateSameDictColPart(context.Background(), batch, plan, false, nil, t2, scr)
		scr.Release()
		if !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("flush combined budget (shared=%v): got err=%v want ErrMemoryLimitExceeded", useShared, err)
		}
	}
}

func BenchmarkDictEvalSameDictRegexpCollapse(b *testing.B) {
	const (
		numDict = 8192
		numRows = 65536
	)
	dictBytes := make([][]byte, numDict)
	for i := 0; i < numDict; i++ {
		dictBytes[i] = []byte(fmt.Sprintf("https://www.site-%d.example.com/articles/2026/%d/view", i%64, i))
	}
	codes := make([]int64, numRows)
	for r := 0; r < numRows; r++ {
		codes[r] = int64((r * 31) % numDict)
	}
	batch := &collections.ProjectedColumnBatch{
		Rows: numRows,
		Columns: []collections.ProjectedColumnSlice{{
			Kind:      collections.ProjectedColumnString,
			DictBytes: dictBytes,
			DictCodes: codes,
		}},
	}
	plan := columnarDictEvalPlan{
		keyKind:     dictEvalKeyRegexpReplace,
		keySlot:     0,
		keyExpr:     &CompiledExpr{fastURLHostExtract: true},
		sameColOnly: true,
		hasLenAgg:   true,
		aggs: []dictEvalAggSpec{
			{op: AggAvg, kind: dictEvalAggLength, colSlot: 0},
			{op: AggCountStar, kind: dictEvalAggCountStar},
			{op: AggMin, kind: dictEvalAggSameDictField, colSlot: 0},
		},
	}
	aggSpecs := []compiledAggSpec{
		{name: "l", op: AggAvg},
		{name: "c", op: AggCountStar},
		{name: "m", op: AggMin},
	}
	ctx := context.Background()
	scratch := AcquireExecutorScratch(0)
	defer scratch.Release()
	scratch.GroupKeys = make([]Value, 1)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		scratch.Bytes.Reset()
		scratch.Values.Reset()
		tbl, err := newArenaGroupTable(1, aggSpecs, NullSemanticsSQL, &scratch.Bytes, &scratch.Values, 0, nil)
		if err != nil {
			b.Fatalf("newArenaGroupTable: %v", err)
		}
		handled, err := accumulateSameDictColPart(ctx, batch, plan, false, nil, tbl, scratch)
		if err != nil || !handled {
			b.Fatalf("handled=%v err=%v", handled, err)
		}
	}
}

func BenchmarkBytesOpenSetInsert(b *testing.B) {
	const n = 16384
	items := make([][]byte, n)
	hashes := make([]uint64, n)
	for i := 0; i < n; i++ {
		items[i] = []byte(fmt.Sprintf("https://host-%d.example.org/p/%d/query?x=%d", i%128, i, i*3))
		hashes[i] = xxh3.Hash(items[i])
	}

	b.Run("BytesOpenSet", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			s := newBytesOpenSet(64)
			for j := 0; j < n; j++ {
				s.insertWithHash(items[j], hashes[j])
			}
			if s.len() != n {
				b.Fatalf("len=%d want %d", s.len(), n)
			}
		}
	})

	b.Run("GoMapString", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			m := make(map[string]struct{}, 64)
			for j := 0; j < n; j++ {
				if _, ok := m[string(items[j])]; !ok {
					m[string(items[j])] = struct{}{}
				}
			}
			if len(m) != n {
				b.Fatalf("len=%d want %d", len(m), n)
			}
		}
	})
}

func BenchmarkPairHashSetPartitioned(b *testing.B) {
	const n = 32768
	ks := make([]int64, n)
	vs := make([]int64, n)
	for i := 0; i < n; i++ {
		ks[i] = int64(i % 256)
		vs[i] = int64((i * 1315423911) % 65536)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var parts [pairHashPartitions]*pairHashSet
		for p := range parts {
			parts[p] = newPairHashSet(64)
		}
		for j := 0; j < n; j++ {
			h := pairHash(ks[j], vs[j])
			parts[pairHashPartIdx(h)].insertWithHash(ks[j], vs[j], h)
		}
	}
}

func BenchmarkInt64CountTableInc(b *testing.B) {
	const n = 32768
	ks := make([]int64, n)
	for i := 0; i < n; i++ {
		ks[i] = int64((i * 2654435761) % 4096)
	}

	b.Run("Int64CountTable", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			t := newInt64CountTable(64)
			for j := 0; j < n; j++ {
				t.inc(ks[j])
			}
		}
	})

	b.Run("GoMapInt64", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			m := make(map[int64]int64, 64)
			for j := 0; j < n; j++ {
				m[ks[j]]++
			}
		}
	})
}

func BenchmarkBytesKeyTypedGroupTableSharded(b *testing.B) {
	const n = 16384
	keys := make([][]byte, n)
	hashes := make([]uint64, n)
	for i := 0; i < n; i++ {
		keys[i] = []byte(fmt.Sprintf("key-%05d-example", i%4096))
		hashes[i] = xxh3.Hash(keys[i])
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var shards [keyMergeShards]*bytesKeyTypedGroupTable
		for s := range shards {
			shards[s] = newBytesKeyTypedGroupTable(64, 2)
		}
		for j := 0; j < n; j++ {
			s := keyMergeShardIdx(hashes[j])
			shards[s].findOrInsertBytes(keys[j], hashes[j])
		}
	}
}
