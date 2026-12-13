package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"sync"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

type i5BlockCacheRow struct {
	day    int64
	amount int64
	score  float64
	flag   bool
	region string
	url    string
	tag    *string
}

func i5BlockCacheStrPtr(s string) *string { return &s }

func i5BlockCacheDeltaDictDecodes(fn func()) int64 {
	before := typedColumnAdapterDictSectionDecodeCalls.Load()
	fn()
	return typedColumnAdapterDictSectionDecodeCalls.Load() - before
}

func i5BlockCacheOpenCollection(tb testing.TB, name string, parts, rowsPerPart int) (*Collection, []i5BlockCacheRow) {
	tb.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	tb.Cleanup(func() {
		_ = d.Close()
		cleanup()
	})
	mgr := NewCollectionManager(d)

	var colOpts CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"sort_key": [{"column": "day"}],
			"columns": [
				{"name": "day", "path": "day", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "score", "path": "score", "value_type": "double", "owner": "typed_column_part"},
				{"name": "flag", "path": "flag", "value_type": "bool", "owner": "typed_column_part"},
				{"name": "region", "path": "region", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "url", "path": "url", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "tag", "path": "tag", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		tb.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: name, Options: colOpts}); err != nil {
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		tb.Fatalf("OpenCollection: %v", err)
	}

	regions := []string{"us-east", "eu-west", "ap-south", "us-west", "sa-east", ""}
	tagChoices := []*string{nil, i5BlockCacheStrPtr(""), i5BlockCacheStrPtr("alpha"), i5BlockCacheStrPtr("beta")}

	allRows := make([]i5BlockCacheRow, 0, parts*rowsPerPart)
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			day := int64((p+1)*100000 + i)
			amount := int64((p+1)*1000 + (i%97)*13)
			score := float64(p+1) + float64(i%50)*0.25
			flag := (i+p)%2 == 0
			region := regions[(p+i)%len(regions)]
			url := fmt.Sprintf("https://cdn.example.test/part-%02d/segment-%03d/item-%04d", p, i%31, i%257)
			if i%29 == 0 {
				url = ""
			}
			tag := tagChoices[(i+p)%len(tagChoices)]
			allRows = append(allRows, i5BlockCacheRow{
				day:    day,
				amount: amount,
				score:  score,
				flag:   flag,
				region: region,
				url:    url,
				tag:    tag,
			})
			ids[i] = []byte(fmt.Sprintf("p%d-r%06d", p, i))
			if tag == nil {
				docs[i] = []byte(fmt.Sprintf(
					`{"day":%d,"amount":%d,"score":%.2f,"flag":%t,"region":%q,"url":%q,"tag":null}`,
					day, amount, score, flag, region, url,
				))
			} else {
				docs[i] = []byte(fmt.Sprintf(
					`{"day":%d,"amount":%d,"score":%.2f,"flag":%t,"region":%q,"url":%q,"tag":%q}`,
					day, amount, score, flag, region, url, *tag,
				))
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}
	return col, allRows
}

func i5BlockCachePartKey(root, ns string, fileID uint32, offset int64) columnBlockPartKey {
	return columnBlockPartKey{
		rootDir:          root,
		namespace:        ns,
		fileID:           fileID,
		offset:           offset,
		length:           4096,
		verifiedChecksum: 0x12345678 ^ fileID,
	}
}

func TestColumnBlockCache_EnvParsingAndDisabled(t *testing.T) {
	t.Setenv(columnBlockCacheEnvMB, "")
	wantDefault := defaultColumnBlockCacheMaxBytes64
	if strconv.IntSize < 64 {
		wantDefault = defaultColumnBlockCacheMaxBytes32
	}
	if got := columnBlockCacheMaxBytesFromEnv(); got != wantDefault {
		t.Fatalf("default maxBytes=%d want %d", got, wantDefault)
	}

	t.Setenv(columnBlockCacheEnvMB, "0")
	if got := columnBlockCacheMaxBytesFromEnv(); got != 0 {
		t.Fatalf("env=0 maxBytes=%d want 0", got)
	}

	t.Setenv(columnBlockCacheEnvMB, "128")
	if got := columnBlockCacheMaxBytesFromEnv(); got != 128<<20 {
		t.Fatalf("env=128 maxBytes=%d want %d", got, int64(128<<20))
	}

	t.Setenv(columnBlockCacheEnvMB, "-5")
	if got := columnBlockCacheMaxBytesFromEnv(); got != wantDefault {
		t.Fatalf("env=-5 maxBytes=%d want default %d", got, wantDefault)
	}

	t.Setenv(columnBlockCacheEnvMB, "not-a-number")
	if got := columnBlockCacheMaxBytesFromEnv(); got != wantDefault {
		t.Fatalf("env=invalid maxBytes=%d want default %d", got, wantDefault)
	}

	// Disabled cache (maxBytes == 0) must cleanly reject puts and report misses.
	disabled := newColumnBlockCache(0)
	if disabled.enabled() {
		t.Fatalf("disabled cache reported enabled=true")
	}
	pk := i5BlockCachePartKey("/tmp/r", "ns", 1, 0)
	d := newColumnBlockCachedDict([]string{"a", "b"}, nil, nil)
	if disabled.putDict(pk, "url", columnBlockDictModeValuesByCode, d) {
		t.Fatalf("disabled cache accepted putDict")
	}
	if _, ok := disabled.getDict(pk, "url", columnBlockDictModeValuesByCode); ok {
		t.Fatalf("disabled cache returned hit")
	}
	g := newColumnBlockCachedInt64Granule([]int64{1, 2, 3}, nil, nil)
	if disabled.putGranule(pk, "day", 0, g) {
		t.Fatalf("disabled cache accepted putGranule")
	}
	if _, ok := disabled.getGranule(pk, "day", 0); ok {
		t.Fatalf("disabled cache returned granule hit")
	}
	st := disabled.Stats()
	if st.ActiveEntries != 0 || st.UsedBytes != 0 {
		t.Fatalf("disabled cache stats=%+v want 0 entries and 0 bytes", st)
	}
}

func TestColumnBlockCache_StrictByteBudgetAndLRUEviction(t *testing.T) {
	// Each 100-int64 granule is ~928 bytes (128 overhead + 800 payload).
	// Budget of 2048 bytes can hold at most 2 such granules.
	const maxBytes int64 = 2048
	cache := newColumnBlockCache(maxBytes)
	pk := i5BlockCachePartKey("/tmp/budget", "ns", 1, 0)

	makeGranule := func(seed int64) *columnBlockCachedGranule {
		vals := make([]int64, 100)
		for i := range vals {
			vals[i] = seed + int64(i)
		}
		return newColumnBlockCachedInt64Granule(vals, nil, nil)
	}

	if !cache.putGranule(pk, "c", 0, makeGranule(0)) {
		t.Fatalf("put granule 0 failed")
	}
	if !cache.putGranule(pk, "c", 1, makeGranule(100)) {
		t.Fatalf("put granule 1 failed")
	}
	if st := cache.Stats(); st.UsedBytes > maxBytes || st.ActiveEntries != 2 {
		t.Fatalf("after 2 puts: stats=%+v want UsedBytes<=%d ActiveEntries=2", st, maxBytes)
	}

	// Touch granule 0 so granule 1 becomes LRU.
	if got, ok := cache.getGranule(pk, "c", 0); !ok || got.int64s[0] != 0 {
		t.Fatalf("expected hit on granule 0, got ok=%v", ok)
	}

	// Inserting granule 2 must evict granule 1 (LRU), retaining 0 and 2.
	if !cache.putGranule(pk, "c", 2, makeGranule(200)) {
		t.Fatalf("put granule 2 failed")
	}
	st := cache.Stats()
	if st.UsedBytes > maxBytes {
		t.Fatalf("UsedBytes=%d exceeded MaxBytes=%d", st.UsedBytes, maxBytes)
	}
	if st.Evictions == 0 {
		t.Fatalf("expected at least 1 eviction, got 0")
	}
	if _, ok := cache.getGranule(pk, "c", 1); ok {
		t.Fatalf("expected LRU granule 1 to be evicted")
	}
	if _, ok := cache.getGranule(pk, "c", 0); !ok {
		t.Fatalf("expected recently touched granule 0 to remain cached")
	}
	if _, ok := cache.getGranule(pk, "c", 2); !ok {
		t.Fatalf("expected newly inserted granule 2 to remain cached")
	}

	// Oversize entry (> maxBytes) must be rejected without exceeding budget.
	huge := newColumnBlockCachedInt64Granule(make([]int64, 1024), nil, nil)
	if cache.putGranule(pk, "c", 99, huge) {
		t.Fatalf("oversize granule should have been rejected")
	}
	st = cache.Stats()
	if st.RejectedOversize != 1 {
		t.Fatalf("RejectedOversize=%d want 1", st.RejectedOversize)
	}
	if st.UsedBytes > maxBytes {
		t.Fatalf("UsedBytes=%d exceeded MaxBytes=%d after oversize reject", st.UsedBytes, maxBytes)
	}
}

func TestColumnBlockCache_InvalidationAndClose(t *testing.T) {
	cache := newColumnBlockCache(4 << 20)
	pkA1 := i5BlockCachePartKey("/tmp/rootA", "ns1", 1, 0)
	pkA2 := i5BlockCachePartKey("/tmp/rootA", "ns1", 2, 0)
	pkA3 := i5BlockCachePartKey("/tmp/rootA", "ns2", 1, 0)
	pkB1 := i5BlockCachePartKey("/tmp/rootB", "ns1", 1, 0)

	dict := newColumnBlockCachedDict([]string{"x", "y"}, map[string]int64{"x": 0, "y": 1}, nil)
	gran := newColumnBlockCachedInt64Granule([]int64{10, 20}, nil, nil)

	for _, pk := range []columnBlockPartKey{pkA1, pkA2, pkA3, pkB1} {
		if !cache.putDict(pk, "url", columnBlockDictModeValuesByCode|columnBlockDictModeForward, dict) {
			t.Fatalf("putDict failed for %+v", pk)
		}
		if !cache.putGranule(pk, "day", 0, gran) {
			t.Fatalf("putGranule failed for %+v", pk)
		}
	}
	if st := cache.Stats(); st.ActiveEntries != 8 {
		t.Fatalf("ActiveEntries=%d want 8", st.ActiveEntries)
	}

	// InvalidateSegment(rootA, ns1, fileID=1) removes only pkA1 (2 entries).
	if removed := cache.InvalidateSegment("/tmp/rootA", "ns1", 1); removed != 2 {
		t.Fatalf("InvalidateSegment removed=%d want 2", removed)
	}
	if _, ok := cache.getDict(pkA1, "url", columnBlockDictModeValuesByCode); ok {
		t.Fatalf("pkA1 dict should be invalidated")
	}
	if _, ok := cache.getGranule(pkA2, "day", 0); !ok {
		t.Fatalf("pkA2 granule should still be cached")
	}

	// InvalidateNamespace(rootA, ns1) removes pkA2 (2 entries).
	if removed := cache.InvalidateNamespace("/tmp/rootA", "ns1"); removed != 2 {
		t.Fatalf("InvalidateNamespace removed=%d want 2", removed)
	}
	if _, ok := cache.getGranule(pkA2, "day", 0); ok {
		t.Fatalf("pkA2 granule should be invalidated")
	}
	if _, ok := cache.getDict(pkA3, "url", columnBlockDictModeValuesByCode); !ok {
		t.Fatalf("pkA3 dict should still be cached")
	}

	// InvalidateRoot(rootA) removes pkA3 (2 entries), leaves rootB intact.
	if removed := cache.InvalidateRoot("/tmp/rootA"); removed != 2 {
		t.Fatalf("InvalidateRoot removed=%d want 2", removed)
	}
	if _, ok := cache.getGranule(pkA3, "day", 0); ok {
		t.Fatalf("pkA3 granule should be invalidated")
	}
	if _, ok := cache.getGranule(pkB1, "day", 0); !ok {
		t.Fatalf("pkB1 granule should still be cached")
	}

	// Close clears everything and prevents future inserts/hits.
	cache.Close()
	st := cache.Stats()
	if st.ActiveEntries != 0 || st.UsedBytes != 0 {
		t.Fatalf("after Close stats=%+v want 0 entries and 0 bytes", st)
	}
	if cache.putGranule(pkB1, "day", 1, gran) {
		t.Fatalf("closed cache accepted putGranule")
	}
	if _, ok := cache.getGranule(pkB1, "day", 0); ok {
		t.Fatalf("closed cache returned hit")
	}
}

func TestColumnBlockCache_DictModeSupersetReuse(t *testing.T) {
	cache := newColumnBlockCache(4 << 20)
	pk := i5BlockCachePartKey("/tmp/superset", "ns", 1, 0)
	d := newColumnBlockCachedDict([]string{"", "alpha", "beta"}, map[string]int64{"": 0, "alpha": 1, "beta": 2}, nil)

	if !cache.putDict(pk, "region", columnBlockDictModeValuesByCode|columnBlockDictModeForward, d) {
		t.Fatalf("putDict failed")
	}
	// ValuesByCode-only lookup should hit the superset entry.
	gotV, ok := cache.getDict(pk, "region", columnBlockDictModeValuesByCode)
	if !ok || len(gotV.valuesByCode) != 3 || gotV.valuesByCode[2] != "beta" {
		t.Fatalf("ValuesByCode superset lookup failed: ok=%v got=%+v", ok, gotV)
	}
	// Forward-only lookup should also hit the superset entry.
	gotF, ok := cache.getDict(pk, "region", columnBlockDictModeForward)
	if !ok || gotF.forward["alpha"] != 1 {
		t.Fatalf("Forward superset lookup failed: ok=%v got=%+v", ok, gotF)
	}
	if st := cache.Stats(); st.DictHits != 2 || st.DictMisses != 0 {
		t.Fatalf("stats=%+v want DictHits=2 DictMisses=0", st)
	}
}

func TestColumnBlockCache_ConcurrentRaceAndBudgetCeiling(t *testing.T) {
	const maxBytes int64 = 16 << 10 // 16 KiB
	cache := newColumnBlockCache(maxBytes)

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for iter := 0; iter < 200; iter++ {
				pk := i5BlockCachePartKey("/tmp/race", "ns", uint32(1+(iter%4)), int64((iter%8)*4096))
				col := fmt.Sprintf("col_%d", (worker+iter)%6)
				gi := int32(iter % 5)

				vals := make([]int64, 64)
				for j := range vals {
					vals[j] = int64(worker*1000 + iter + j)
				}
				cache.putGranule(pk, col, gi, newColumnBlockCachedInt64Granule(vals, nil, nil))
				if got, ok := cache.getGranule(pk, col, gi); ok {
					_ = got.int64s[0]
				}

				if iter%7 == 0 {
					d := newColumnBlockCachedDict([]string{"a", "bb", "ccc"}, map[string]int64{"a": 0, "bb": 1, "ccc": 2}, nil)
					cache.putDict(pk, col, columnBlockDictModeValuesByCode|columnBlockDictModeForward, d)
					if got, ok := cache.getDict(pk, col, columnBlockDictModeValuesByCode); ok {
						_ = got.valuesByCode[0]
						_ = len(got.dictArena)
					}
				}
				if iter%29 == 0 {
					cache.InvalidateSegment("/tmp/race", "ns", uint32(1+(iter%4)))
				}
				if st := cache.Stats(); st.UsedBytes > maxBytes {
					t.Errorf("budget exceeded under concurrency: UsedBytes=%d > MaxBytes=%d", st.UsedBytes, maxBytes)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	st := cache.Stats()
	if st.UsedBytes < 0 || st.UsedBytes > maxBytes {
		t.Fatalf("final UsedBytes=%d outside [0, %d]", st.UsedBytes, maxBytes)
	}
	cache.Close()
	if st := cache.Stats(); st.ActiveEntries != 0 || st.UsedBytes != 0 {
		t.Fatalf("after Close stats=%+v want 0 entries and 0 bytes", st)
	}
}

func TestColumnBlockCache_EndToEndHotScanZeroDictDecodesAndParity(t *testing.T) {
	col, allRows := i5BlockCacheOpenCollection(t, "i5_e2e_hot_scan", 4, 256)

	// Install an isolated block cache for deterministic stats assertions.
	cache := newColumnBlockCache(32 << 20)
	restore := setGlobalColumnBlockCacheForTest(cache)
	t.Cleanup(restore)

	type rowCheck struct {
		amount int64
		score  float64
		flag   bool
		region string
		url    string
		hasTag bool
		tag    string
	}
	wantByDay := make(map[int64]rowCheck, len(allRows))
	for _, r := range allRows {
		rc := rowCheck{
			amount: r.amount,
			score:  r.score,
			flag:   r.flag,
			region: r.region,
			url:    r.url,
		}
		if r.tag != nil {
			rc.hasTag = true
			rc.tag = *r.tag
		}
		wantByDay[r.day] = rc
	}

	cols := []string{"day", "amount", "score", "flag", "region", "url", "tag"}
	runFullScan := func(label string, workers int) {
		t.Helper()
		var mu sync.Mutex
		gotByDay := make(map[int64]rowCheck, len(allRows))
		_, err := col.ScanProjectedColumnsParallel(
			context.Background(),
			cols,
			ColumnarBatchScanOptions{Workers: workers},
			func(_ int, batch *ProjectedColumnBatch) error {
				dayCol := batch.Columns[0]
				amtCol := batch.Columns[1]
				scoreCol := batch.Columns[2]
				flagCol := batch.Columns[3]
				regCol := batch.Columns[4]
				urlCol := batch.Columns[5]
				tagCol := batch.Columns[6]

				if len(regCol.Dict) == 0 || len(regCol.DictBytes) != len(regCol.Dict) || len(regCol.DictOffsets) != len(regCol.Dict)+1 {
					return fmt.Errorf("%s: incomplete region dict slices", label)
				}
				if len(urlCol.Dict) == 0 || len(urlCol.DictBytes) != len(urlCol.Dict) || len(urlCol.DictOffsets) != len(urlCol.Dict)+1 {
					return fmt.Errorf("%s: incomplete url dict slices", label)
				}
				for ci, s := range urlCol.Dict {
					if !bytes.Equal(urlCol.DictBytes[ci], []byte(s)) {
						return fmt.Errorf("%s: url DictBytes[%d]=%q want %q", label, ci, urlCol.DictBytes[ci], s)
					}
					lo, hi := urlCol.DictOffsets[ci], urlCol.DictOffsets[ci+1]
					if string(urlCol.DictArena[lo:hi]) != s {
						return fmt.Errorf("%s: url DictArena[%d:%d]=%q want %q", label, lo, hi, urlCol.DictArena[lo:hi], s)
					}
				}

				mu.Lock()
				for r := 0; r < batch.Rows; r++ {
					rc := rowCheck{
						amount: amtCol.Int64s[r],
						score:  scoreCol.Float64s[r],
						flag:   flagCol.Bools[r],
						region: regCol.Dict[regCol.DictCodes[r]],
						url:    urlCol.Dict[urlCol.DictCodes[r]],
					}
					if tagCol.Valid == nil || tagCol.Valid[r] {
						rc.hasTag = true
						rc.tag = tagCol.Dict[tagCol.DictCodes[r]]
					}
					gotByDay[dayCol.Int64s[r]] = rc
				}
				mu.Unlock()
				return nil
			},
		)
		if err != nil {
			t.Fatalf("%s: ScanProjectedColumnsParallel: %v", label, err)
		}
		if len(gotByDay) != len(wantByDay) {
			t.Fatalf("%s: rows=%d want %d", label, len(gotByDay), len(wantByDay))
		}
		for day, want := range wantByDay {
			got, ok := gotByDay[day]
			if !ok {
				t.Fatalf("%s: missing day=%d", label, day)
			}
			if got.amount != want.amount || math.Abs(got.score-want.score) > 1e-9 || got.flag != want.flag ||
				got.region != want.region || got.url != want.url || got.hasTag != want.hasTag || got.tag != want.tag {
				t.Fatalf("%s: day=%d got=%+v want=%+v", label, day, got, want)
			}
		}
	}

	// 1. Cold scan populates dictionary & granule caches.
	coldDictDecodes := i5BlockCacheDeltaDictDecodes(func() {
		runFullScan("cold", 4)
	})
	if coldDictDecodes == 0 {
		t.Fatalf("expected cold scan to decode dictionaries, got 0")
	}
	afterCold := cache.Stats()
	if afterCold.DictMisses == 0 || afterCold.GranuleMisses == 0 || afterCold.ActiveEntries == 0 || afterCold.UsedBytes == 0 {
		t.Fatalf("cold scan did not populate block cache: %+v", afterCold)
	}

	// 2. Hot scan must perform ZERO dictionary section decodes and hit both dict + granule caches!
	hotDictDecodes := i5BlockCacheDeltaDictDecodes(func() {
		runFullScan("hot", 4)
	})
	if hotDictDecodes != 0 {
		t.Fatalf("hot scan performed %d dictionary decodes, want 0", hotDictDecodes)
	}
	afterHot := cache.Stats()
	if afterHot.DictMisses != afterCold.DictMisses {
		t.Fatalf("hot scan had %d dict misses, want 0", afterHot.DictMisses-afterCold.DictMisses)
	}
	if afterHot.GranuleMisses != afterCold.GranuleMisses {
		t.Fatalf("hot scan had %d granule misses, want 0", afterHot.GranuleMisses-afterCold.GranuleMisses)
	}
	if afterHot.DictHits <= afterCold.DictHits || afterHot.GranuleHits <= afterCold.GranuleHits {
		t.Fatalf("hot scan did not record dict+granule hits: before=%+v after=%+v", afterCold, afterHot)
	}

	// 3. Filtered scan with ZonePredicates (numeric + string) must match expected rows.
	wantFiltered := 0
	for _, r := range allRows {
		if r.day >= 200000 && r.day < 300000 && r.region == "eu-west" {
			wantFiltered++
		}
	}
	var gotFiltered int
	var filtMu sync.Mutex
	_, err := col.ScanProjectedColumnsParallel(
		context.Background(),
		[]string{"day", "region", "amount"},
		ColumnarBatchScanOptions{
			Workers: 4,
			ZonePredicates: []ColumnZonePredicate{
				{Column: "day", Op: ColumnZoneOpGte, IntVal: 200000},
				{Column: "day", Op: ColumnZoneOpLt, IntVal: 300000},
				{Column: "region", Op: ColumnZoneOpEq, IsString: true, StrVal: "eu-west"},
			},
		},
		func(_ int, batch *ProjectedColumnBatch) error {
			dayCol := batch.Columns[0]
			regCol := batch.Columns[1]
			local := 0
			for r := 0; r < batch.Rows; r++ {
				if dayCol.Int64s[r] >= 200000 && dayCol.Int64s[r] < 300000 && regCol.Dict[regCol.DictCodes[r]] == "eu-west" {
					local++
				}
			}
			filtMu.Lock()
			gotFiltered += local
			filtMu.Unlock()
			return nil
		},
	)
	if err != nil {
		t.Fatalf("filtered scan: %v", err)
	}
	if gotFiltered != wantFiltered {
		t.Fatalf("filtered count=%d want %d", gotFiltered, wantFiltered)
	}

	// 4. InvalidateRoot clears cache; subsequent scan re-decodes cleanly with full parity.
	if removed := cache.InvalidateRoot(col.db.ColumnAssetRootDir()); removed == 0 {
		t.Fatalf("InvalidateRoot removed 0 entries, want >0")
	}
	if st := cache.Stats(); st.ActiveEntries != 0 || st.UsedBytes != 0 {
		t.Fatalf("after InvalidateRoot stats=%+v want 0 entries and 0 bytes", st)
	}
	rewarmDictDecodes := i5BlockCacheDeltaDictDecodes(func() {
		runFullScan("rewarm", 4)
	})
	if rewarmDictDecodes == 0 {
		t.Fatalf("expected rewarm scan after InvalidateRoot to decode dictionaries")
	}

	// 5. Cache-disabled parity check.
	restoreDisabled := setGlobalColumnBlockCacheForTest(newColumnBlockCache(0))
	runFullScan("disabled", 4)
	restoreDisabled()
}

func TestColumnBlockCache_V1MonolithicAndV2PerColumnDictCompatibility(t *testing.T) {
	fields := []TypedStorageField{
		{Name: "k", Path: "k", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "region", Path: "region", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:        fields,
		SchemaVersion: 1,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"region": {ValuesByCode: true, Forward: true},
			"url":    {ValuesByCode: true},
		},
	}
	rows := make([]typedColumnAdapterRow, 128)
	for i := range rows {
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"k":      {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i * 10)},
				"region": {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("r-%d", i%5)},
				"url":    {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("https://example.test/v/%d", i%19)},
			},
		}
	}
	builtPart, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}

	for _, tc := range []struct {
		name   string
		perCol bool
	}{
		{name: "v1_monolithic_dict", perCol: false},
		{name: "v2_per_column_dict", perCol: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			imgOpts := builtPart.imageOptions()
			imgOpts.SectionCompression = typedcolumn.CompressionZSTD
			imgOpts.PerColumnDictionaryBlocks = tc.perCol
			img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, imgOpts)
			if err != nil {
				t.Fatalf("BuildColumnPartImage(%s): %v", tc.name, err)
			}

			cache := newColumnBlockCache(16 << 20)
			pk := i5BlockCachePartKey("/tmp/v1v2", tc.name, 7, 0)

			// Cold decode populates per-column cached dictionaries.
			parsed1, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
			if err != nil {
				t.Fatalf("parse1: %v", err)
			}
			coldDecodes := i5BlockCacheDeltaDictDecodes(func() {
				if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed1, adapterOpts, cache, pk, true); err != nil {
					t.Fatalf("decode1: %v", err)
				}
			})
			if coldDecodes != 1 {
				t.Fatalf("coldDecodes=%d want 1", coldDecodes)
			}

			// Hot decode must perform ZERO dictionary section decodes and return identical dicts.
			parsed2, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
			if err != nil {
				t.Fatalf("parse2: %v", err)
			}
			hotDecodes := i5BlockCacheDeltaDictDecodes(func() {
				if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed2, adapterOpts, cache, pk, true); err != nil {
					t.Fatalf("decode2: %v", err)
				}
			})
			if hotDecodes != 0 {
				t.Fatalf("hotDecodes=%d want 0", hotDecodes)
			}

			reg1, _ := parsed1.part.columnByName("region")
			reg2, _ := parsed2.part.columnByName("region")
			if len(reg1.DictionaryValuesByCode) != len(reg2.DictionaryValuesByCode) || len(reg2.DictionaryValuesByCode) != 5 {
				t.Fatalf("region dict len mismatch: cold=%d hot=%d", len(reg1.DictionaryValuesByCode), len(reg2.DictionaryValuesByCode))
			}
			for i := range reg1.DictionaryValuesByCode {
				if reg1.DictionaryValuesByCode[i] != reg2.DictionaryValuesByCode[i] {
					t.Fatalf("region dict[%d] cold=%q hot=%q", i, reg1.DictionaryValuesByCode[i], reg2.DictionaryValuesByCode[i])
				}
			}
			if reg2.Dictionary["r-3"] != reg1.Dictionary["r-3"] {
				t.Fatalf("region forward dict mismatch")
			}

			url1, _ := parsed1.part.columnByName("url")
			url2, _ := parsed2.part.columnByName("url")
			if len(url1.DictionaryValuesByCode) != len(url2.DictionaryValuesByCode) || len(url2.DictionaryValuesByCode) != 19 {
				t.Fatalf("url dict len mismatch: cold=%d hot=%d", len(url1.DictionaryValuesByCode), len(url2.DictionaryValuesByCode))
			}
			if url2.cachedProjectedDict == nil || len(url2.cachedProjectedDict.dictBytes) != 19 {
				t.Fatalf("expected cachedProjectedDict with 19 DictBytes entries")
			}
		})
	}
}

func TestColumnBlockCache_ConcurrentProjectedScansRace(t *testing.T) {
	col, allRows := i5BlockCacheOpenCollection(t, "i5_concurrent_scans_race", 4, 200)
	cache := newColumnBlockCache(32 << 20)
	restore := setGlobalColumnBlockCacheForTest(cache)
	t.Cleanup(restore)

	var wantSumAmount int64
	for _, r := range allRows {
		wantSumAmount += r.amount
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < 5; iter++ {
				var sum int64
				var mu sync.Mutex
				_, err := col.ScanProjectedColumnsParallel(
					context.Background(),
					[]string{"day", "amount", "score", "flag", "region", "url"},
					ColumnarBatchScanOptions{Workers: 4},
					func(_ int, batch *ProjectedColumnBatch) error {
						amt := batch.Columns[1].Int64s
						reg := batch.Columns[4]
						url := batch.Columns[5]
						var local int64
						for r := 0; r < batch.Rows; r++ {
							local += amt[r]
							_ = reg.Dict[reg.DictCodes[r]]
							_ = url.DictBytes[url.DictCodes[r]]
						}
						mu.Lock()
						sum += local
						mu.Unlock()
						return nil
					},
				)
				if err != nil {
					t.Errorf("goroutine %d iter %d: %v", id, iter, err)
					return
				}
				if sum != wantSumAmount {
					t.Errorf("goroutine %d iter %d: sum=%d want %d", id, iter, sum, wantSumAmount)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func BenchmarkColumnBlockCache_ProjectedScan_ColdVsHot(b *testing.B) {
	col, _ := i5BlockCacheOpenCollection(b, "i5_bench_cold_vs_hot", 4, 4096)
	cols := []string{"day", "amount", "score", "flag", "region", "url"}

	runScan := func(b *testing.B) {
		b.Helper()
		_, err := col.ScanProjectedColumnsParallel(
			context.Background(),
			cols,
			ColumnarBatchScanOptions{Workers: 4},
			func(_ int, batch *ProjectedColumnBatch) error {
				var acc int64
				amt := batch.Columns[1].Int64s
				reg := batch.Columns[4]
				url := batch.Columns[5]
				for r := 0; r < batch.Rows; r++ {
					acc += amt[r] + int64(len(reg.DictBytes[reg.DictCodes[r]])) + int64(len(url.DictBytes[url.DictCodes[r]]))
				}
				_ = acc
				return nil
			},
		)
		if err != nil {
			b.Fatalf("ScanProjectedColumnsParallel: %v", err)
		}
	}

	b.Run("Cold_CacheDisabled", func(b *testing.B) {
		restore := setGlobalColumnBlockCacheForTest(newColumnBlockCache(0))
		defer restore()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			runScan(b)
		}
	})

	b.Run("Hot_CacheEnabled", func(b *testing.B) {
		cache := newColumnBlockCache(128 << 20)
		restore := setGlobalColumnBlockCacheForTest(cache)
		defer restore()
		// Warm the cache once before timing.
		runScan(b)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			runScan(b)
		}
	})
}
