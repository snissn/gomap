package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"path/filepath"
	"reflect"
	"runtime"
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
		rootDir:          filepath.Clean(root),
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
	pkA1 := i5BlockCachePartKey("/tmp/./rootA", "ns1", 1, 0)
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
	if !ok || gotV.count() != 3 {
		t.Fatalf("ValuesByCode superset lookup failed: ok=%v got=%+v", ok, gotV)
	}
	if v2, ok := gotV.valueAt(2); !ok || v2 != "beta" {
		t.Fatalf("ValuesByCode superset valueAt(2)=%q,%v want beta,true", v2, ok)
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
						_, _ = got.valueAt(0)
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
	runFullScan := func(label string, workers int, skipStringDict bool) {
		t.Helper()
		var mu sync.Mutex
		gotByDay := make(map[int64]rowCheck, len(allRows))
		_, err := col.ScanProjectedColumnsParallel(
			context.Background(),
			cols,
			ColumnarBatchScanOptions{Workers: workers, SkipStringDictMaterialization: skipStringDict},
			func(_ int, batch *ProjectedColumnBatch) error {
				dayCol := batch.Columns[0]
				amtCol := batch.Columns[1]
				scoreCol := batch.Columns[2]
				flagCol := batch.Columns[3]
				regCol := batch.Columns[4]
				urlCol := batch.Columns[5]
				tagCol := batch.Columns[6]

				if len(regCol.DictBytes) == 0 || len(regCol.DictOffsets) != len(regCol.DictBytes)+1 {
					return fmt.Errorf("%s: incomplete region dict slices", label)
				}
				if len(urlCol.DictBytes) == 0 || len(urlCol.DictOffsets) != len(urlCol.DictBytes)+1 {
					return fmt.Errorf("%s: incomplete url dict slices", label)
				}
				if skipStringDict {
					if regCol.Dict != nil || urlCol.Dict != nil {
						return fmt.Errorf("%s: expected SkipStringDictMaterialization to leave Dict nil", label)
					}
				} else if len(regCol.Dict) != len(regCol.DictBytes) || len(urlCol.Dict) != len(urlCol.DictBytes) {
					return fmt.Errorf("%s: expected Dict len to match DictBytes when SkipStringDictMaterialization=false", label)
				}
				for ci, b := range urlCol.DictBytes {
					lo, hi := urlCol.DictOffsets[ci], urlCol.DictOffsets[ci+1]
					if !bytes.Equal(urlCol.DictArena[lo:hi], b) {
						return fmt.Errorf("%s: url DictArena[%d:%d]=%q want %q", label, lo, hi, urlCol.DictArena[lo:hi], b)
					}
				}

				mu.Lock()
				for r := 0; r < batch.Rows; r++ {
					rc := rowCheck{
						amount: amtCol.Int64s[r],
						score:  scoreCol.Float64s[r],
						flag:   flagCol.Bools[r],
						region: string(regCol.DictBytes[regCol.DictCodes[r]]),
						url:    string(urlCol.DictBytes[urlCol.DictCodes[r]]),
					}
					if tagCol.Valid == nil || tagCol.Valid[r] {
						rc.hasTag = true
						rc.tag = string(tagCol.DictBytes[tagCol.DictCodes[r]])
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
		runFullScan("cold", 4, false)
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
		runFullScan("hot", 4, false)
		runFullScan("hot_flat_only", 4, true)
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
				if dayCol.Int64s[r] >= 200000 && dayCol.Int64s[r] < 300000 && string(regCol.DictBytes[regCol.DictCodes[r]]) == "eu-west" {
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
		runFullScan("rewarm", 4, false)
	})
	if rewarmDictDecodes == 0 {
		t.Fatalf("expected rewarm scan after InvalidateRoot to decode dictionaries")
	}

	// 5. Cache-disabled parity check.
	restoreDisabled := setGlobalColumnBlockCacheForTest(newColumnBlockCache(0))
	runFullScan("disabled", 4, false)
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
			if reg1.cachedProjectedDict.count() != reg2.cachedProjectedDict.count() || reg2.cachedProjectedDict.count() != 5 {
				t.Fatalf("region dict len mismatch: cold=%d hot=%d", reg1.cachedProjectedDict.count(), reg2.cachedProjectedDict.count())
			}
			for i := 0; i < reg1.cachedProjectedDict.count(); i++ {
				v1, _ := reg1.cachedProjectedDict.valueAt(i)
				v2, _ := reg2.cachedProjectedDict.valueAt(i)
				if v1 != v2 {
					t.Fatalf("region dict[%d] cold=%q hot=%q", i, v1, v2)
				}
			}
			if reg2.Dictionary["r-3"] != reg1.Dictionary["r-3"] {
				t.Fatalf("region forward dict mismatch")
			}

			url1, _ := parsed1.part.columnByName("url")
			url2, _ := parsed2.part.columnByName("url")
			if url1.cachedProjectedDict.count() != url2.cachedProjectedDict.count() || url2.cachedProjectedDict.count() != 19 {
				t.Fatalf("url dict len mismatch: cold=%d hot=%d", url1.cachedProjectedDict.count(), url2.cachedProjectedDict.count())
			}
			if url2.cachedProjectedDict == nil || len(url2.cachedProjectedDict.dictOffsets) != 20 {
				t.Fatalf("expected pointer-free flat cachedProjectedDict with 20 offsets")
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
							_ = reg.DictBytes[reg.DictCodes[r]]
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

func TestColumnBlockCache_ZeroCopyFlatDictAndInMemoryForwardUpgrade(t *testing.T) {
	fields := []TypedStorageField{
		{Name: "k", Path: "k", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	baseOpts := typedColumnAdapterOptions{
		Fields:        fields,
		SchemaVersion: 1,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"url": {ValuesByCode: true},
		},
	}
	rows := make([]typedColumnAdapterRow, 256)
	for i := range rows {
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"k":   {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i)},
				"url": {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("https://host.example/path/%04d", i%64)},
			},
		}
	}
	builtPart, err := buildTypedColumnAdapterPart(baseOpts, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	imgOpts := builtPart.imageOptions()
	imgOpts.SectionCompression = typedcolumn.CompressionZSTD
	imgOpts.PerColumnDictionaryBlocks = true
	img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, imgOpts)
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}

	cache := newColumnBlockCache(16 << 20)
	pk := i5BlockCachePartKey("/tmp/flat_upgrade", "ns", 3, 0)

	// Step 1: cold ValuesByCode decode populates pointer-free flat cache entry.
	parsed1, err := typedColumnAdapterParseProjectedPartMetadata(baseOpts, img.Bytes, false)
	if err != nil {
		t.Fatalf("parse1: %v", err)
	}
	if decodes := i5BlockCacheDeltaDictDecodes(func() {
		if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed1, baseOpts, cache, pk, true); err != nil {
			t.Fatalf("decode1: %v", err)
		}
	}); decodes != 1 {
		t.Fatalf("cold decodes=%d want 1", decodes)
	}
	url1, _ := parsed1.part.columnByName("url")
	if url1.cachedProjectedDict == nil || url1.cachedProjectedDict.forward != nil {
		t.Fatalf("expected pointer-free flat dict entry without forward map")
	}
	if got := url1.cachedProjectedDict.count(); got != 64 {
		t.Fatalf("flat dict count=%d want 64", got)
	}
	// Verify compact byte accounting: arena + offsets + 128 overhead (much smaller than legacy []string + [][]byte + 2x arena).
	wantApprox := columnBlockCacheEntryOverheadBytes + int64(len(url1.cachedProjectedDict.dictArena)) + int64(len(url1.cachedProjectedDict.dictOffsets))*4
	if url1.cachedProjectedDict.approxBytes != wantApprox {
		t.Fatalf("approxBytes=%d want %d", url1.cachedProjectedDict.approxBytes, wantApprox)
	}

	// Step 2: subsequent query requesting ValuesByCode|Forward upgrades in memory with ZERO section decodes.
	fwdOpts := baseOpts
	fwdOpts.DictionaryModes = map[string]typedColumnAdapterDictionaryMode{
		"url": {ValuesByCode: true, Forward: true},
	}
	parsed2, err := typedColumnAdapterParseProjectedPartMetadata(fwdOpts, img.Bytes, false)
	if err != nil {
		t.Fatalf("parse2: %v", err)
	}
	if decodes := i5BlockCacheDeltaDictDecodes(func() {
		if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed2, fwdOpts, cache, pk, true); err != nil {
			t.Fatalf("decode2: %v", err)
		}
	}); decodes != 0 {
		t.Fatalf("in-memory upgrade decodes=%d want 0", decodes)
	}
	url2, _ := parsed2.part.columnByName("url")
	if len(url2.Dictionary) != 64 {
		t.Fatalf("upgraded forward dict len=%d want 64", len(url2.Dictionary))
	}
	if code, ok := url2.Dictionary["https://host.example/path/0017"]; !ok {
		t.Fatalf("missing expected forward entry")
	} else if got, ok := url2.cachedProjectedDict.valueAt(int(code)); !ok || got != "https://host.example/path/0017" {
		t.Fatalf("round-trip valueAt(%d)=%q,%v", code, got, ok)
	}
	// Zero-copy check: upgraded entry shares the exact same backing dictArena slice.
	if &url2.cachedProjectedDict.dictArena[0] != &url1.cachedProjectedDict.dictArena[0] {
		t.Fatalf("expected upgraded cached dict to share backing dictArena zero-copy")
	}
}

func TestPartZoneMapFromTypedColumnAdapterPart_CachedHitAndInvalidation(t *testing.T) {
	fields := []TypedStorageField{
		{Name: "day", Path: "day", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "region", Path: "region", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:        fields,
		SchemaVersion: 1,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"region": {ValuesByCode: true},
		},
	}
	rows := make([]typedColumnAdapterRow, 256)
	regions := []string{"ap-south", "eu-west", "us-east", "us-west"}
	for i := range rows {
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"day":    {Type: ColumnStoreValueInt64, Present: true, Int64: int64(1000 + i)},
				"amount": {Type: ColumnStoreValueInt64, Present: true, Int64: int64(10 + (i % 50))},
				"region": {Type: ColumnStoreValueString, Present: true, String: regions[i%len(regions)]},
			},
		}
	}
	builtPart, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	imgOpts := builtPart.imageOptions()
	imgOpts.PerColumnDictionaryBlocks = true
	img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, imgOpts)
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}

	rootDir := t.TempDir()
	ref := ColumnAssetRef{
		Namespace: "zone_cache_test",
		FileID:    11,
		Offset:    0,
		Length:    int64(len(img.Bytes)),
		Checksum:  0xabcdef11,
	}
	t.Cleanup(func() {
		globalColumnPartHeaderCache.invalidateRoot(rootDir)
	})

	parsed1, err := typedColumnAdapterParseProjectedPartMetadataCached(adapterOpts, rootDir, ref, img.Bytes, false, true)
	if err != nil {
		t.Fatalf("parse1: %v", err)
	}
	zm1 := PartZoneMapFromTypedColumnAdapterPart(parsed1.part)
	if zm1.RowCount != 256 {
		t.Fatalf("zm1.RowCount=%d want 256", zm1.RowCount)
	}

	// Second fresh parsed part for the same immutable ref must hit cached baseZoneMap.
	parsed2, err := typedColumnAdapterParseProjectedPartMetadataCached(adapterOpts, rootDir, ref, img.Bytes, false, true)
	if err != nil {
		t.Fatalf("parse2: %v", err)
	}
	beforeHits := globalColumnPartHeaderCache.stats().Hits
	zm2 := PartZoneMapFromTypedColumnAdapterPart(parsed2.part)
	afterHits := globalColumnPartHeaderCache.stats().Hits
	if afterHits <= beforeHits {
		t.Fatalf("expected globalColumnPartHeaderCache hit on PartZoneMapFromTypedColumnAdapterPart: before=%d after=%d", beforeHits, afterHits)
	}
	if zm2.RowCount != 256 || zm2.Columns["day"].Min.Int64 != 1000 || zm2.Columns["day"].Max.Int64 != 1255 {
		t.Fatalf("unexpected zm2: %+v", zm2.Columns["day"])
	}

	// Repeat call on same part must allocate 0 bytes.
	allocs := testing.AllocsPerRun(50, func() {
		_ = PartZoneMapFromTypedColumnAdapterPart(parsed2.part)
	})
	if allocs != 0 {
		t.Fatalf("cached PartZoneMapFromTypedColumnAdapterPart allocs=%v want 0", allocs)
	}

	// Evaluate string and integer zone predicates on flat-cached dict without Forward map.
	cache := newColumnBlockCache(8 << 20)
	pk, _ := columnBlockPartKeyForRef(rootDir, ref)
	if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed2, adapterOpts, cache, pk, true); err != nil {
		t.Fatalf("decode dicts: %v", err)
	}
	if !EvalTypedColumnAdapterPartZoneMap(parsed2.part, []ColumnZonePredicate{
		{Column: "day", Op: ColumnZoneOpGte, IntVal: 1200},
		{Column: "region", Op: ColumnZoneOpEq, IsString: true, StrVal: "us-east"},
	}) {
		t.Fatalf("expected matching int+string predicates to return true")
	}
	if EvalTypedColumnAdapterPartZoneMap(parsed2.part, []ColumnZonePredicate{
		{Column: "region", Op: ColumnZoneOpEq, IsString: true, StrVal: "nonexistent"},
	}) {
		t.Fatalf("expected non-matching string Eq predicate to prune part")
	}
	if EvalTypedColumnAdapterPartZoneMap(parsed2.part, []ColumnZonePredicate{
		{Column: "region", Op: ColumnZoneOpGt, IsString: true, StrVal: "zz-top"},
	}) {
		t.Fatalf("expected non-matching string Gt predicate to prune part")
	}
	if EvalTypedColumnAdapterPartZoneMap(parsed2.part, []ColumnZonePredicate{
		{Column: "region", Op: ColumnZoneOpLike, IsString: true, StrVal: "no-match%"},
	}) {
		t.Fatalf("expected non-matching string Like predicate to prune part")
	}
	if !EvalTypedColumnAdapterPartZoneMap(parsed2.part, []ColumnZonePredicate{
		{Column: "region", Op: ColumnZoneOpLike, IsString: true, StrVal: "us-%"},
	}) {
		t.Fatalf("expected matching string Like predicate to keep part")
	}

	// Segment invalidation must evict the cached baseZoneMap.
	globalColumnPartHeaderCache.invalidateSegment(rootDir, ref.Namespace, ref.FileID)
	hk, _ := columnPartHeaderCacheKeyForRef(rootDir, ref)
	if _, ok := globalColumnPartHeaderCache.getBaseZoneMap(hk); ok {
		t.Fatalf("expected baseZoneMap to be invalidated after invalidateSegment")
	}
}

func BenchmarkPartZoneMapFromTypedColumnAdapterPart_CachedHit(b *testing.B) {
	fields := []TypedStorageField{
		{Name: "day", Path: "day", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "score", Path: "score", ValueType: ColumnStoreValueDouble, Owner: TypedStorageOwnerColumnPart},
		{Name: "region", Path: "region", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:         fields,
		SchemaVersion:  1,
		RowsPerGranule: 64,
	}
	rows := make([]typedColumnAdapterRow, 4096)
	for i := range rows {
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"day":    {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i)},
				"amount": {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i * 3)},
				"score":  {Type: ColumnStoreValueDouble, Present: true, Double: float64(i) * 0.5},
				"region": {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("r-%02d", i%32)},
			},
		}
	}
	builtPart, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		b.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, builtPart.imageOptions())
	if err != nil {
		b.Fatalf("BuildColumnPartImage: %v", err)
	}
	rootDir := b.TempDir()
	ref := ColumnAssetRef{
		Namespace: "bench_zm",
		FileID:    1,
		Offset:    0,
		Length:    int64(len(img.Bytes)),
		Checksum:  0x55aa55aa,
	}
	b.Cleanup(func() {
		globalColumnPartHeaderCache.invalidateRoot(rootDir)
	})
	parsed, err := typedColumnAdapterParseProjectedPartMetadataCached(adapterOpts, rootDir, ref, img.Bytes, false, true)
	if err != nil {
		b.Fatalf("parse: %v", err)
	}
	// Warm the header cache.
	_ = PartZoneMapFromTypedColumnAdapterPart(parsed.part)

	b.Run("PartLocalHit", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = PartZoneMapFromTypedColumnAdapterPart(parsed.part)
		}
	})
	b.Run("CrossQueryHeaderCacheHit", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			parsed.part.cachedBaseZoneMap = nil
			_ = PartZoneMapFromTypedColumnAdapterPart(parsed.part)
		}
	})
}

func BenchmarkNewColumnBlockCachedDictFromFlat(b *testing.B) {
	const entries = 16384
	vals := make([]string, entries)
	total := 0
	for i := range vals {
		vals[i] = fmt.Sprintf("https://cdn.example.org/assets/v2/region-%02d/item-%06d.html", i%16, i)
		total += len(vals[i])
	}
	arena := make([]byte, 0, total)
	offsets := make([]uint32, entries+1)
	for i, s := range vals {
		offsets[i] = uint32(len(arena))
		arena = append(arena, s...)
	}
	offsets[entries] = uint32(len(arena))

	b.Run("ZeroCopyFlat", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = newColumnBlockCachedDictFromFlat(arena, offsets, nil, nil, nil)
		}
	})
	b.Run("FromStringSlice", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = newColumnBlockCachedDict(vals, nil, nil)
		}
	})
}

func columnBlockTypeHasPointers(rt reflect.Type) bool {
	switch rt.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.String, reflect.Slice,
		reflect.Map, reflect.Chan, reflect.Func, reflect.Interface:
		return true
	case reflect.Array:
		return columnBlockTypeHasPointers(rt.Elem())
	case reflect.Struct:
		for i := 0; i < rt.NumField(); i++ {
			if columnBlockTypeHasPointers(rt.Field(i).Type) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func TestColumnBlockCache_PointerFreeTypesAndIntrusiveArena(t *testing.T) {
	if columnBlockTypeHasPointers(reflect.TypeOf(columnBlockCompactKey{})) {
		t.Fatalf("columnBlockCompactKey must be 100%% pointer-free (noscan)")
	}
	if columnBlockTypeHasPointers(reflect.TypeOf(columnBlockCacheSlot{})) {
		t.Fatalf("columnBlockCacheSlot must be 100%% pointer-free (noscan)")
	}
	dictType := reflect.TypeOf(columnBlockCachedDict{})
	stringSliceType := reflect.TypeOf([]string(nil))
	for i := 0; i < dictType.NumField(); i++ {
		if dictType.Field(i).Type == stringSliceType {
			t.Fatalf("columnBlockCachedDict must not retain []string field %q", dictType.Field(i).Name)
		}
	}

	// Verify intrusive arena slot reuse under heavy eviction and invalidation.
	const maxBytes int64 = 16 << 10 // 16 KiB (single shard)
	cache := newColumnBlockCache(maxBytes)
	pk := i5BlockCachePartKey("/tmp/arena_reuse", "ns", 1, 0)
	for i := 0; i < 400; i++ {
		vals := make([]int64, 128)
		vals[0] = int64(i)
		if !cache.putGranule(pk, "c", int32(i), newColumnBlockCachedInt64Granule(vals, nil, nil)) {
			t.Fatalf("putGranule(%d) failed", i)
		}
		if i%25 == 0 {
			cache.InvalidateSegment("/tmp/arena_reuse", "ns", 1)
		}
	}
	shard := &cache.shards[0]
	shard.mu.Lock()
	active := len(shard.entries)
	slotCap := len(shard.slots)
	payloadCap := len(shard.payloads)
	// Walk intrusive LRU list forward and backward to verify structural integrity.
	fwdCount := 0
	for idx := shard.head; idx != columnBlockCacheNoIdx; idx = shard.slots[idx].next {
		if !shard.slots[idx].inUse {
			shard.mu.Unlock()
			t.Fatalf("LRU list contains unused slot %d", idx)
		}
		fwdCount++
		if fwdCount > slotCap {
			shard.mu.Unlock()
			t.Fatalf("LRU list cycle detected")
		}
	}
	bwdCount := 0
	for idx := shard.tail; idx != columnBlockCacheNoIdx; idx = shard.slots[idx].prev {
		bwdCount++
		if bwdCount > slotCap {
			shard.mu.Unlock()
			t.Fatalf("LRU reverse list cycle detected")
		}
	}
	shard.mu.Unlock()

	if fwdCount != active || bwdCount != active {
		t.Fatalf("LRU list counts fwd=%d bwd=%d want active=%d", fwdCount, bwdCount, active)
	}
	if slotCap != payloadCap {
		t.Fatalf("slotCap=%d != payloadCap=%d", slotCap, payloadCap)
	}
	// With 16 KiB budget and ~1152-byte granules, active <= ~14; free-list reuse
	// must prevent len(slots) from growing to 400.
	if slotCap > 32 {
		t.Fatalf("arena slots=%d grew unboundedly (expected reuse <= 32 for active=%d)", slotCap, active)
	}
}

func TestColumnBlockCache_LookupDictCode64BitOffsets(t *testing.T) {
	// Construct a sorted flat dictionary using dictOffsets64 (as used for >4 GiB
	// dictionaries) and verify binary-search lookup and zone predicate evaluation.
	arena := []byte("alpha" + "beta" + "gamma")
	offsets64 := []uint64{0, 5, 9, 14}
	cd := &columnBlockCachedDict{
		dictArena:     arena,
		dictOffsets64: offsets64,
		approxBytes:   columnBlockCacheEntryOverheadBytes + int64(len(arena)) + int64(len(offsets64))*8,
	}
	col := typedColumnAdapterColumn{
		cachedProjectedDict: cd,
	}
	for wantCode, wantVal := range []string{"alpha", "beta", "gamma"} {
		code, ok := typedColumnAdapterLookupDictCode(col, wantVal)
		if !ok || code != int64(wantCode) {
			t.Fatalf("lookup(%q)=(%d,%v) want (%d,true)", wantVal, code, ok, wantCode)
		}
	}
	if _, ok := typedColumnAdapterLookupDictCode(col, "missing"); ok {
		t.Fatalf("lookup(missing) unexpectedly succeeded")
	}
	if !evalStringColumnZonePredicate(col, ColumnZonePredicate{Op: ColumnZoneOpEq, IsString: true, StrVal: "beta"}) {
		t.Fatalf("expected Eq(beta) to match")
	}
	if evalStringColumnZonePredicate(col, ColumnZonePredicate{Op: ColumnZoneOpEq, IsString: true, StrVal: "delta"}) {
		t.Fatalf("expected Eq(delta) to prune")
	}
	if !evalStringColumnZonePredicate(col, ColumnZonePredicate{Op: ColumnZoneOpIn, IsString: true, StrSet: []string{"delta", "gamma"}}) {
		t.Fatalf("expected In(delta,gamma) to match")
	}
}

func TestColumnBlockCache_InternerReclamation(t *testing.T) {
	cache := newColumnBlockCache(4 << 20)
	pkA := i5BlockCachePartKey("/tmp/./reclaimA", "nsA", 1, 0)
	pkB := i5BlockCachePartKey("/tmp/reclaimB", "nsB", 1, 0)
	g := newColumnBlockCachedInt64Granule([]int64{1, 2, 3}, nil, nil)

	if !cache.putGranule(pkA, "colA", 0, g) || !cache.putGranule(pkB, "colB", 0, g) {
		t.Fatalf("putGranule failed")
	}
	if cache.roots.len() != 2 || cache.namespaces.len() != 2 || cache.cols.len() != 2 {
		t.Fatalf("unexpected interner counts: roots=%d ns=%d cols=%d", cache.roots.len(), cache.namespaces.len(), cache.cols.len())
	}

	// InvalidateNamespace reclaims nsA when no other root uses it.
	if removed := cache.InvalidateNamespace("/tmp/reclaimA", "nsA"); removed != 1 {
		t.Fatalf("InvalidateNamespace removed=%d want 1", removed)
	}
	if cache.namespaces.len() != 1 {
		t.Fatalf("expected nsA to be reclaimed, namespaces.len()=%d", cache.namespaces.len())
	}

	// InvalidateRoot reclaims /tmp/reclaimA.
	cache.InvalidateRoot("/tmp/reclaimA")
	if cache.roots.len() != 1 {
		t.Fatalf("expected /tmp/reclaimA to be reclaimed, roots.len()=%d", cache.roots.len())
	}

	// pruneUnusedInterners reclaims colA (no longer referenced by any active entry).
	cache.pruneUnusedInterners()
	if cache.cols.len() != 1 {
		t.Fatalf("expected colA to be pruned, cols.len()=%d", cache.cols.len())
	}

	// Clear reclaims all remaining interned metadata.
	cache.Clear()
	if cache.roots.len() != 0 || cache.namespaces.len() != 0 || cache.cols.len() != 0 {
		t.Fatalf("expected Clear to reclaim all interners, got roots=%d ns=%d cols=%d", cache.roots.len(), cache.namespaces.len(), cache.cols.len())
	}

	// Regression test: inserting a new column when > columnBlockCacheInternPruneThresh
	// distinct column names have been interned and eviction occurs must preserve the
	// newly admitted entry's interned ID so an immediate getGranule hits.
	const tightBudget int64 = 64 << 10
	tight := newColumnBlockCache(tightBudget)
	pkTight := i5BlockCachePartKey("/tmp/reclaim_evict", "ns", 1, 0)
	for i := 0; i < int(columnBlockCacheInternPruneThresh)+64; i++ {
		colName := fmt.Sprintf("col_%05d", i)
		vals := make([]int64, 64)
		vals[0] = int64(i)
		if !tight.putGranule(pkTight, colName, 0, newColumnBlockCachedInt64Granule(vals, nil, nil)) {
			t.Fatalf("putGranule(%s) failed", colName)
		}
		got, ok := tight.getGranule(pkTight, colName, 0)
		if !ok || got.int64s[0] != int64(i) {
			t.Fatalf("immediate getGranule(%s) missed after eviction/prune: ok=%v", colName, ok)
		}
	}
	if tight.cols.len() >= int(columnBlockCacheInternPruneThresh) {
		t.Fatalf("expected evicted column names to be pruned, cols.len()=%d", tight.cols.len())
	}
}

func BenchmarkColumnBlockCache_GCScanLargeCache(b *testing.B) {
	const numEntries = 50000
	cache := newColumnBlockCache(256 << 20)
	pk := i5BlockCachePartKey("/tmp/gc_bench", "ns", 1, 0)
	for i := 0; i < numEntries; i++ {
		vals := make([]int64, 64)
		vals[0] = int64(i)
		if !cache.putGranule(pk, "c", int32(i), newColumnBlockCachedInt64Granule(vals, nil, nil)) {
			b.Fatalf("putGranule(%d) failed", i)
		}
	}
	runtime.GC()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		runtime.GC()
	}
	b.StopTimer()
	if st := cache.Stats(); st.ActiveEntries != numEntries {
		b.Fatalf("ActiveEntries=%d want %d", st.ActiveEntries, numEntries)
	}
	cache.Close()
}

func BenchmarkColumnBlockCache_DecodeProjectedBatchHot(b *testing.B) {
	fields := []TypedStorageField{
		{Name: "day", Path: "day", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:         fields,
		SchemaVersion:  1,
		RowsPerGranule: 1024,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"url": {ValuesByCode: true},
		},
	}
	rows := make([]typedColumnAdapterRow, 8192)
	for i := range rows {
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"day":    {Type: ColumnStoreValueInt64, Present: true, Int64: int64(100000 + i)},
				"amount": {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i * 7)},
				"url":    {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("https://cdn.example.org/p/%05d", i%2048)},
			},
		}
	}
	builtPart, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		b.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	imgOpts := builtPart.imageOptions()
	imgOpts.PerColumnDictionaryBlocks = true
	img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, imgOpts)
	if err != nil {
		b.Fatalf("BuildColumnPartImage: %v", err)
	}

	cache := newColumnBlockCache(64 << 20)
	pk := i5BlockCachePartKey("/tmp/decode_hot_bench", "ns", 1, 0)
	parsed, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
	if err != nil {
		b.Fatalf("parse: %v", err)
	}
	if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, cache, pk, true); err != nil {
		b.Fatalf("decode dicts: %v", err)
	}

	names := []string{"day", "amount", "url"}
	scanDst := make(map[string][]int64, len(names))
	var scanColNames []string
	var scratch typedColumnProjectedBatchScratch
	batch := ProjectedColumnBatch{
		Rows:     parsed.rowCount,
		Granules: parsed.granuleCount,
		Columns:  make([]ProjectedColumnSlice, len(names)),
	}
	// Warm granules.
	if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, scanDst, &scanColNames, nil, &batch, cache, pk, true, &scratch); err != nil {
		b.Fatalf("warm decode: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		batch.Rows = parsed.rowCount
		if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, scanDst, &scanColNames, nil, &batch, cache, pk, true, &scratch); err != nil {
			b.Fatalf("decode: %v", err)
		}
	}
}

func BenchmarkColumnBlockCache_DecodeProjectedBatchHotFlatDictModes(b *testing.B) {
	fields := []TypedStorageField{
		{Name: "day", Path: "day", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:         fields,
		SchemaVersion:  1,
		RowsPerGranule: 1024,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"url": {ValuesByCode: true},
		},
	}
	rows := make([]typedColumnAdapterRow, 8192)
	for i := range rows {
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"day":    {Type: ColumnStoreValueInt64, Present: true, Int64: int64(100000 + i)},
				"amount": {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i * 7)},
				"url":    {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("https://cdn.example.org/p/%05d", i%2048)},
			},
		}
	}
	builtPart, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		b.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	imgOpts := builtPart.imageOptions()
	imgOpts.PerColumnDictionaryBlocks = true
	img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, imgOpts)
	if err != nil {
		b.Fatalf("BuildColumnPartImage: %v", err)
	}

	cache := newColumnBlockCache(64 << 20)
	defer cache.Close()
	pk := i5BlockCachePartKey("/tmp/decode_hot_flat_bench", "ns", 1, 0)
	parsed, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
	if err != nil {
		b.Fatalf("parse: %v", err)
	}
	if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, cache, pk, true); err != nil {
		b.Fatalf("decode dicts: %v", err)
	}

	names := []string{"day", "amount", "url"}
	scanDst := make(map[string][]int64, len(names))
	var scanColNames []string
	var scratch typedColumnProjectedBatchScratch
	batch := ProjectedColumnBatch{
		Rows:     parsed.rowCount,
		Granules: parsed.granuleCount,
		Columns:  make([]ProjectedColumnSlice, len(names)),
	}
	if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, scanDst, &scanColNames, nil, &batch, cache, pk, true, &scratch); err != nil {
		b.Fatalf("warm decode: %v", err)
	}

	b.Run("SkipStringDict", func(b *testing.B) {
		scratch.skipStringDict = true
		scratch.skipDictBytes = false
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			batch.Rows = parsed.rowCount
			if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, scanDst, &scanColNames, nil, &batch, cache, pk, true, &scratch); err != nil {
				b.Fatalf("decode: %v", err)
			}
		}
	})

	b.Run("FlatDictOnly", func(b *testing.B) {
		scratch.skipStringDict = true
		scratch.skipDictBytes = true
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			batch.Rows = parsed.rowCount
			if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, scanDst, &scanColNames, nil, &batch, cache, pk, true, &scratch); err != nil {
				b.Fatalf("decode: %v", err)
			}
			if !batch.Columns[2].DictAllASCII || batch.Columns[2].Dict != nil || batch.Columns[2].DictBytes != nil {
				b.Fatalf("unexpected flat dict state: allASCII=%v dict=%v dictBytes=%v", batch.Columns[2].DictAllASCII, len(batch.Columns[2].Dict), len(batch.Columns[2].DictBytes))
			}
		}
	})
}

func TestColumnBlockCache_HashPartPrefixParity(t *testing.T) {
	for i := uint32(1); i <= 16; i++ {
		k := columnBlockCompactKey{
			part: columnBlockCompactPartKey{
				rootID:           i,
				namespaceID:      i * 3,
				fileID:           i * 7,
				verifiedChecksum: 0xdead0000 | i,
				offset:           int64(i) * 4096,
				length:           int64(i) * 8192,
			},
			colID:      i * 11,
			granuleIdx: int32(i - 1),
			kind:       columnBlockCacheKindGranule,
			dictMode:   0,
		}
		got := hashColumnBlockCompactKeyWithPartPrefix(hashColumnBlockPartPrefix(k.part), k)
		want := hashColumnBlockCompactKey(k)
		if got != want {
			t.Fatalf("i=%d hash mismatch: got=%x want=%x", i, got, want)
		}
	}
}

func TestColumnBlockCache_DictAllASCIIAndFlatOnlyDecode(t *testing.T) {
	fields := []TypedStorageField{
		{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "ascii_col", Path: "ascii_col", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "utf8_2", Path: "utf8_2", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "utf8_3", Path: "utf8_3", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "utf8_4", Path: "utf8_4", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:         fields,
		SchemaVersion:  1,
		RowsPerGranule: 32,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"ascii_col": {ValuesByCode: true},
			"utf8_2":    {ValuesByCode: true},
			"utf8_3":    {ValuesByCode: true},
			"utf8_4":    {ValuesByCode: true},
		},
	}
	rows := make([]typedColumnAdapterRow, 96)
	for i := range rows {
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"id":        {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i)},
				"ascii_col": {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("https://example.org/item/%03d", i%16)},
				"utf8_2":    {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("café-%02d", i%8)},
				"utf8_3":    {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("日本語-%02d", i%8)},
				"utf8_4":    {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("rocket-🚀-%02d", i%8)},
			},
		}
	}
	builtPart, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	names := []string{"id", "ascii_col", "utf8_2", "utf8_3", "utf8_4"}
	wantASCII := []bool{false, true, false, false, false}

	for _, perCol := range []bool{false, true} {
		imgOpts := builtPart.imageOptions()
		imgOpts.PerColumnDictionaryBlocks = perCol
		img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, imgOpts)
		if err != nil {
			t.Fatalf("BuildColumnPartImage(perCol=%v): %v", perCol, err)
		}

		for _, useCache := range []bool{false, true} {
			cache := newColumnBlockCache(16 << 20)
			defer cache.Close()
			pk := i5BlockCachePartKey("/tmp/all_ascii_test", "ns", 1, 0)

			// Pass 0: cache miss (or uncached), Pass 1: cache hit (when useCache=true).
			for pass := 0; pass < 2; pass++ {
				for _, mode := range []struct {
					name          string
					skipStr       bool
					skipDictBytes bool
				}{
					{name: "full", skipStr: false, skipDictBytes: false},
					{name: "skip_str", skipStr: true, skipDictBytes: false},
					{name: "skip_bytes", skipStr: false, skipDictBytes: true},
					{name: "flat_only", skipStr: true, skipDictBytes: true},
				} {
					parsed, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
					if err != nil {
						t.Fatalf("parse: %v", err)
					}
					if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, cache, pk, useCache); err != nil {
						t.Fatalf("decode dicts: %v", err)
					}
					var scratch typedColumnProjectedBatchScratch
					scratch.skipStringDict = mode.skipStr
					scratch.skipDictBytes = mode.skipDictBytes
					scanDst := make(map[string][]int64, len(names))
					var scanColNames []string
					batch := ProjectedColumnBatch{
						Rows:     parsed.rowCount,
						Granules: parsed.granuleCount,
						Columns:  make([]ProjectedColumnSlice, len(names)),
					}
					if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, scanDst, &scanColNames, nil, &batch, cache, pk, useCache, &scratch); err != nil {
						t.Fatalf("decode batch (perCol=%v cache=%v pass=%d mode=%s): %v", perCol, useCache, pass, mode.name, err)
					}
					for ci := 1; ci < len(names); ci++ {
						col := batch.Columns[ci]
						if col.DictAllASCII != wantASCII[ci] {
							t.Fatalf("perCol=%v cache=%v pass=%d mode=%s col=%s: DictAllASCII=%v want %v",
								perCol, useCache, pass, mode.name, names[ci], col.DictAllASCII, wantASCII[ci])
						}
						if len(col.DictOffsets) < 2 || len(col.DictArena) == 0 {
							t.Fatalf("perCol=%v cache=%v pass=%d mode=%s col=%s: expected flat DictArena+DictOffsets",
								perCol, useCache, pass, mode.name, names[ci])
						}
						if mode.skipStr && col.Dict != nil {
							t.Fatalf("mode=%s col=%s: expected Dict nil", mode.name, names[ci])
						}
						if !mode.skipStr && len(col.Dict) != len(col.DictOffsets)-1 {
							t.Fatalf("mode=%s col=%s: Dict len=%d want %d", mode.name, names[ci], len(col.Dict), len(col.DictOffsets)-1)
						}
						if mode.skipDictBytes && col.DictBytes != nil {
							t.Fatalf("mode=%s col=%s: expected DictBytes nil", mode.name, names[ci])
						}
						if !mode.skipDictBytes && len(col.DictBytes) != len(col.DictOffsets)-1 {
							t.Fatalf("mode=%s col=%s: DictBytes len=%d want %d", mode.name, names[ci], len(col.DictBytes), len(col.DictOffsets)-1)
						}
					}
				}
			}
		}
	}
}
