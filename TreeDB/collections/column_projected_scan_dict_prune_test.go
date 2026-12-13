package collections

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sync"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
)

type i1DictPruneRow struct {
	day    int64
	amount int64
	score  float64
	flag   bool
	region string
	url    string
	tag    *string
}

func i1DictPruneStrPtr(s string) *string { return &s }

func i1DictPruneOpenCollection(t *testing.T, name string) (*Collection, []i1DictPruneRow) {
	t.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	t.Cleanup(func() {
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
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: name, Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Build 4 disjoint parts by `day`:
	// part 0: day in [100, 199], regions {"us-east", ""}
	// part 1: day in [200, 299], regions {"eu-west", "ap-south"}
	// part 2: day in [300, 399], regions {"us-west", ""}
	// part 3: day in [400, 499], regions {"sa-east", "eu-west"}
	partRegions := [][]string{
		{"us-east", ""},
		{"eu-west", "ap-south"},
		{"us-west", ""},
		{"sa-east", "eu-west"},
	}
	tagChoices := []*string{nil, i1DictPruneStrPtr(""), i1DictPruneStrPtr("alpha"), i1DictPruneStrPtr("beta")}

	const rowsPerPart = 100
	allRows := make([]i1DictPruneRow, 0, len(partRegions)*rowsPerPart)
	for p := 0; p < len(partRegions); p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			day := int64((p+1)*100 + i)
			amount := int64((p+1)*1000 + i*7)
			score := float64(p+1) + float64(i)*0.25
			flag := (i+p)%2 == 0
			region := partRegions[p][i%len(partRegions[p])]
			url := fmt.Sprintf("https://example.test/p%d/item/%d", p, i%13)
			if i%17 == 0 {
				url = ""
			}
			tag := tagChoices[(i+p)%len(tagChoices)]
			row := i1DictPruneRow{
				day:    day,
				amount: amount,
				score:  score,
				flag:   flag,
				region: region,
				url:    url,
				tag:    tag,
			}
			allRows = append(allRows, row)
			ids[i] = []byte(fmt.Sprintf("p%d-r%04d", p, i))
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
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}
	return col, allRows
}

func i1DictPruneDeltaDictDecodes(fn func()) int64 {
	before := typedColumnAdapterDictSectionDecodeCalls.Load()
	fn()
	return typedColumnAdapterDictSectionDecodeCalls.Load() - before
}

func TestScanProjectedColumnsParallel_PureNumericSkipsAllDictionaryDecodes(t *testing.T) {
	col, allRows := i1DictPruneOpenCollection(t, "i1_pure_numeric")

	var wantAmountSum int64
	var wantScoreSum float64
	var wantFlagTrue int64
	for _, r := range allRows {
		wantAmountSum += r.amount
		wantScoreSum += r.score
		if r.flag {
			wantFlagTrue++
		}
	}

	var mu sync.Mutex
	var gotAmountSum int64
	var gotScoreSum float64
	var gotFlagTrue int64
	var stats ColumnarBatchScanStats
	var scanErr error

	dictDecodes := i1DictPruneDeltaDictDecodes(func() {
		stats, scanErr = col.ScanProjectedColumnsParallel(
			context.Background(),
			[]string{"day", "amount", "score", "flag"},
			ColumnarBatchScanOptions{Workers: 4},
			func(_ int, batch *ProjectedColumnBatch) error {
				amtCol := batch.Columns[1]
				scoreCol := batch.Columns[2]
				flagCol := batch.Columns[3]
				var localAmt int64
				var localScore float64
				var localFlags int64
				for i := 0; i < batch.Rows; i++ {
					localAmt += amtCol.Int64s[i]
					localScore += scoreCol.Float64s[i]
					if flagCol.Bools[i] {
						localFlags++
					}
				}
				mu.Lock()
				gotAmountSum += localAmt
				gotScoreSum += localScore
				gotFlagTrue += localFlags
				mu.Unlock()
				return nil
			},
		)
	})
	if scanErr != nil {
		t.Fatalf("ScanProjectedColumnsParallel(numeric): %v", scanErr)
	}
	if dictDecodes != 0 {
		t.Fatalf("pure-numeric scan performed %d dictionary section decodes, want 0", dictDecodes)
	}
	if stats.PartsTotal != 4 || stats.PartsScanned != 4 || stats.PartsPruned != 0 {
		t.Fatalf("stats=%+v want PartsTotal=4 PartsScanned=4 PartsPruned=0", stats)
	}
	if gotAmountSum != wantAmountSum || math.Abs(gotScoreSum-wantScoreSum) > 1e-6 || gotFlagTrue != wantFlagTrue {
		t.Fatalf("numeric sums mismatch: got (amt=%d score=%.4f flags=%d), want (amt=%d score=%.4f flags=%d)",
			gotAmountSum, gotScoreSum, gotFlagTrue, wantAmountSum, wantScoreSum, wantFlagTrue)
	}

	// Pure-numeric scan WITH int64 zone predicate also performs 0 dictionary decodes.
	var wantFilteredAmt int64
	for _, r := range allRows {
		if r.day >= 200 && r.day < 300 {
			wantFilteredAmt += r.amount
		}
	}
	var gotFilteredAmt int64
	dictDecodes = i1DictPruneDeltaDictDecodes(func() {
		stats, scanErr = col.ScanProjectedColumnsParallel(
			context.Background(),
			[]string{"day", "amount"},
			ColumnarBatchScanOptions{
				Workers: 4,
				ZonePredicates: []ColumnZonePredicate{
					{Column: "day", Op: ColumnZoneOpGte, IntVal: 200},
					{Column: "day", Op: ColumnZoneOpLt, IntVal: 300},
				},
			},
			func(_ int, batch *ProjectedColumnBatch) error {
				var local int64
				for i := 0; i < batch.Rows; i++ {
					local += batch.Columns[1].Int64s[i]
				}
				mu.Lock()
				gotFilteredAmt += local
				mu.Unlock()
				return nil
			},
		)
	})
	if scanErr != nil {
		t.Fatalf("ScanProjectedColumnsParallel(numeric+zone): %v", scanErr)
	}
	if dictDecodes != 0 {
		t.Fatalf("pure-numeric zone-filtered scan performed %d dictionary section decodes, want 0", dictDecodes)
	}
	if stats.PartsPruned != 3 || stats.PartsScanned != 1 {
		t.Fatalf("stats=%+v want PartsPruned=3 PartsScanned=1", stats)
	}
	if gotFilteredAmt != wantFilteredAmt {
		t.Fatalf("filtered amount=%d want %d", gotFilteredAmt, wantFilteredAmt)
	}
}

func TestScanProjectedColumnsParallel_ZonePrunedPartsSkipDictionaryDecodes(t *testing.T) {
	col, allRows := i1DictPruneOpenCollection(t, "i1_zone_prune_before_dict")

	// 1. Projecting string columns with int64 zone predicate matching 1 of 4 parts:
	//    the 3 zone-pruned parts must perform 0 dictionary decodes -> total == 1.
	wantURLCounts := make(map[string]int64)
	for _, r := range allRows {
		if r.day >= 200 && r.day < 300 {
			wantURLCounts[r.url]++
		}
	}

	var mu sync.Mutex
	gotURLCounts := make(map[string]int64)
	var stats ColumnarBatchScanStats
	var scanErr error

	dictDecodes := i1DictPruneDeltaDictDecodes(func() {
		stats, scanErr = col.ScanProjectedColumnsParallel(
			context.Background(),
			[]string{"day", "url"},
			ColumnarBatchScanOptions{
				Workers: 4,
				ZonePredicates: []ColumnZonePredicate{
					{Column: "day", Op: ColumnZoneOpGte, IntVal: 200},
					{Column: "day", Op: ColumnZoneOpLt, IntVal: 300},
				},
			},
			func(_ int, batch *ProjectedColumnBatch) error {
				urlCol := batch.Columns[1]
				if len(urlCol.DictCodes) != batch.Rows || len(urlCol.Dict) == 0 {
					return fmt.Errorf("expected DictionaryValuesByCode for url, got codes=%d dict=%d", len(urlCol.DictCodes), len(urlCol.Dict))
				}
				mu.Lock()
				for i := 0; i < batch.Rows; i++ {
					gotURLCounts[urlCol.Dict[urlCol.DictCodes[i]]]++
				}
				mu.Unlock()
				return nil
			},
		)
	})
	if scanErr != nil {
		t.Fatalf("ScanProjectedColumnsParallel(string+int-zone): %v", scanErr)
	}
	if stats.PartsTotal != 4 || stats.PartsPruned != 3 || stats.PartsScanned != 1 {
		t.Fatalf("stats=%+v want PartsTotal=4 PartsPruned=3 PartsScanned=1", stats)
	}
	if dictDecodes != 1 {
		t.Fatalf("zone-pruned string projection performed %d dictionary decodes, want 1 (0 for 3 pruned parts)", dictDecodes)
	}
	if len(gotURLCounts) != len(wantURLCounts) {
		t.Fatalf("url distinct=%d want %d", len(gotURLCounts), len(wantURLCounts))
	}
	for k, want := range wantURLCounts {
		if gotURLCounts[k] != want {
			t.Fatalf("url %q count=%d want %d", k, gotURLCounts[k], want)
		}
	}

	// 2. All 4 parts zone-pruned by int64 predicate -> 0 dictionary decodes.
	dictDecodes = i1DictPruneDeltaDictDecodes(func() {
		stats, scanErr = col.ScanProjectedColumnsParallel(
			context.Background(),
			[]string{"url", "region", "tag"},
			ColumnarBatchScanOptions{
				Workers: 4,
				ZonePredicates: []ColumnZonePredicate{
					{Column: "day", Op: ColumnZoneOpEq, IntVal: 9999},
				},
			},
			func(_ int, _ *ProjectedColumnBatch) error {
				return fmt.Errorf("unexpected batch for fully pruned scan")
			},
		)
	})
	if scanErr != nil {
		t.Fatalf("ScanProjectedColumnsParallel(all-pruned): %v", scanErr)
	}
	if stats.PartsPruned != 4 || stats.PartsScanned != 0 {
		t.Fatalf("stats=%+v want PartsPruned=4 PartsScanned=0", stats)
	}
	if dictDecodes != 0 {
		t.Fatalf("fully zone-pruned scan performed %d dictionary decodes, want 0", dictDecodes)
	}

	// 3. Combined int64 + string zone predicate: int64 prunes 3 parts BEFORE
	//    dictionary decode; the 1 surviving part decodes its dictionary and is
	//    then pruned by the non-matching string predicate -> dictDecodes == 1,
	//    PartsPruned == 4, PartsScanned == 0.
	dictDecodes = i1DictPruneDeltaDictDecodes(func() {
		stats, scanErr = col.ScanProjectedColumnsParallel(
			context.Background(),
			[]string{"day", "amount"},
			ColumnarBatchScanOptions{
				Workers: 4,
				ZonePredicates: []ColumnZonePredicate{
					{Column: "day", Op: ColumnZoneOpGte, IntVal: 200},
					{Column: "day", Op: ColumnZoneOpLt, IntVal: 300},
					{Column: "region", Op: ColumnZoneOpEq, IsString: true, StrVal: "nonexistent-region"},
				},
			},
			func(_ int, _ *ProjectedColumnBatch) error {
				return fmt.Errorf("unexpected batch when string zone predicate prunes surviving part")
			},
		)
	})
	if scanErr != nil {
		t.Fatalf("ScanProjectedColumnsParallel(int+string-prune): %v", scanErr)
	}
	if stats.PartsPruned != 4 || stats.PartsScanned != 0 {
		t.Fatalf("stats=%+v want PartsPruned=4 PartsScanned=0", stats)
	}
	if dictDecodes != 1 {
		t.Fatalf("combined int+string prune performed %d dictionary decodes, want 1", dictDecodes)
	}

	// 4. Dynamic Top-K bound pruning runs BEFORE dictionary decode:
	//    Desc bound=350 on `day` prunes parts 0, 1, 2 (max 199, 299, 399? part 2
	//    has max 399 >= 350, so bound=400 prunes parts 0, 1, 2 completely).
	topK := &ColumnTopKBound{Column: "day", Desc: true}
	topK.Update(400)
	dictDecodes = i1DictPruneDeltaDictDecodes(func() {
		stats, scanErr = col.ScanProjectedColumnsParallel(
			context.Background(),
			[]string{"day", "url"},
			ColumnarBatchScanOptions{
				Workers:   4,
				TopKBound: topK,
			},
			func(_ int, batch *ProjectedColumnBatch) error {
				for i := 0; i < batch.Rows; i++ {
					if batch.Columns[0].Int64s[i] < 400 {
						return fmt.Errorf("unexpected day=%d < 400", batch.Columns[0].Int64s[i])
					}
				}
				return nil
			},
		)
	})
	if scanErr != nil {
		t.Fatalf("ScanProjectedColumnsParallel(topk-bound): %v", scanErr)
	}
	if stats.PartsPruned != 3 || stats.PartsScanned != 1 {
		t.Fatalf("topk stats=%+v want PartsPruned=3 PartsScanned=1", stats)
	}
	if dictDecodes != 1 {
		t.Fatalf("topk-pruned string projection performed %d dictionary decodes, want 1", dictDecodes)
	}
}

func TestScanProjectedColumnsParallel_StringProjectionAndPredicateParity(t *testing.T) {
	col, allRows := i1DictPruneOpenCollection(t, "i1_string_parity")

	// 1. Full scan projecting non-nullable string (with empty strings) and
	//    nullable string (with NULLs, empty strings, and non-empty strings)
	//    verifying DictionaryValuesByCode exact parity.
	type rowSummary struct {
		region string
		url    string
		hasTag bool
		tag    string
	}
	wantByDay := make(map[int64]rowSummary, len(allRows))
	for _, r := range allRows {
		s := rowSummary{region: r.region, url: r.url}
		if r.tag != nil {
			s.hasTag = true
			s.tag = *r.tag
		}
		wantByDay[r.day] = s
	}

	var mu sync.Mutex
	gotByDay := make(map[int64]rowSummary, len(allRows))
	_, err := col.ScanProjectedColumnsParallel(
		context.Background(),
		[]string{"day", "region", "url", "tag"},
		ColumnarBatchScanOptions{Workers: 4},
		func(_ int, batch *ProjectedColumnBatch) error {
			dayCol := batch.Columns[0]
			regCol := batch.Columns[1]
			urlCol := batch.Columns[2]
			tagCol := batch.Columns[3]
			if len(regCol.DictCodes) != batch.Rows || len(regCol.Dict) == 0 {
				return fmt.Errorf("region missing DictCodes/Dict")
			}
			if len(urlCol.DictCodes) != batch.Rows || len(urlCol.Dict) == 0 {
				return fmt.Errorf("url missing DictCodes/Dict")
			}
			if len(tagCol.DictCodes) != batch.Rows || len(tagCol.Dict) == 0 {
				return fmt.Errorf("tag missing DictCodes/Dict")
			}
			mu.Lock()
			defer mu.Unlock()
			for i := 0; i < batch.Rows; i++ {
				s := rowSummary{
					region: regCol.Dict[regCol.DictCodes[i]],
					url:    urlCol.Dict[urlCol.DictCodes[i]],
				}
				if tagCol.Valid == nil || tagCol.Valid[i] {
					s.hasTag = true
					s.tag = tagCol.Dict[tagCol.DictCodes[i]]
				}
				gotByDay[dayCol.Int64s[i]] = s
			}
			return nil
		},
	)
	if err != nil {
		t.Fatalf("ScanProjectedColumnsParallel(string parity): %v", err)
	}
	if len(gotByDay) != len(wantByDay) {
		t.Fatalf("rows=%d want %d", len(gotByDay), len(wantByDay))
	}
	for day, want := range wantByDay {
		got, ok := gotByDay[day]
		if !ok {
			t.Fatalf("missing day=%d", day)
		}
		if got != want {
			t.Fatalf("day=%d got %+v want %+v", day, got, want)
		}
	}

	// 2. String-only zone predicate (`region == "eu-west"` appears in parts 1 and 3):
	//    verifies string predicate pruning still prunes parts 0 and 2 and returns
	//    exact matching rows.
	var wantEuWestAmount int64
	var wantEuWestRows int64
	for _, r := range allRows {
		if r.region == "eu-west" {
			wantEuWestAmount += r.amount
			wantEuWestRows++
		}
	}
	var gotEuWestAmount int64
	var gotEuWestRows int64
	stats, err := col.ScanProjectedColumnsParallel(
		context.Background(),
		[]string{"region", "amount"},
		ColumnarBatchScanOptions{
			Workers: 4,
			ZonePredicates: []ColumnZonePredicate{
				{Column: "region", Op: ColumnZoneOpEq, IsString: true, StrVal: "eu-west"},
			},
		},
		func(_ int, batch *ProjectedColumnBatch) error {
			regCol := batch.Columns[0]
			amtCol := batch.Columns[1]
			var localAmt, localRows int64
			for i := 0; i < batch.Rows; i++ {
				if regCol.Dict[regCol.DictCodes[i]] == "eu-west" {
					localAmt += amtCol.Int64s[i]
					localRows++
				}
			}
			mu.Lock()
			gotEuWestAmount += localAmt
			gotEuWestRows += localRows
			mu.Unlock()
			return nil
		},
	)
	if err != nil {
		t.Fatalf("ScanProjectedColumnsParallel(string eq): %v", err)
	}
	if stats.PartsPruned != 2 || stats.PartsScanned != 2 {
		t.Fatalf("string eq stats=%+v want PartsPruned=2 PartsScanned=2", stats)
	}
	if gotEuWestRows != wantEuWestRows || gotEuWestAmount != wantEuWestAmount {
		t.Fatalf("eu-west got (rows=%d amt=%d) want (rows=%d amt=%d)", gotEuWestRows, gotEuWestAmount, wantEuWestRows, wantEuWestAmount)
	}

	// 3. String zone predicate on empty string (`region == ""` appears in parts 0 and 2):
	var wantEmptyRows int64
	for _, r := range allRows {
		if r.region == "" {
			wantEmptyRows++
		}
	}
	var gotEmptyRows int64
	stats, err = col.ScanProjectedColumnsParallel(
		context.Background(),
		[]string{"region"},
		ColumnarBatchScanOptions{
			Workers: 4,
			ZonePredicates: []ColumnZonePredicate{
				{Column: "region", Op: ColumnZoneOpEq, IsString: true, StrVal: ""},
			},
		},
		func(_ int, batch *ProjectedColumnBatch) error {
			regCol := batch.Columns[0]
			var local int64
			for i := 0; i < batch.Rows; i++ {
				if regCol.Dict[regCol.DictCodes[i]] == "" {
					local++
				}
			}
			mu.Lock()
			gotEmptyRows += local
			mu.Unlock()
			return nil
		},
	)
	if err != nil {
		t.Fatalf("ScanProjectedColumnsParallel(empty string eq): %v", err)
	}
	if stats.PartsPruned != 2 || stats.PartsScanned != 2 {
		t.Fatalf("empty string eq stats=%+v want PartsPruned=2 PartsScanned=2", stats)
	}
	if gotEmptyRows != wantEmptyRows {
		t.Fatalf("empty region rows=%d want %d", gotEmptyRows, wantEmptyRows)
	}
}
