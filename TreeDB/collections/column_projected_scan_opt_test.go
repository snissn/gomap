package collections_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
)

func TestScanProjectedColumnsParallel_SortedInsertOnlyDocIDsAndMutationFailClosed(t *testing.T) {
	optsDB := treedb.Options{Dir: t.TempDir()}
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(optsDB)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"sort_key": [{"column": "rank"}],
			"columns": [
				{"name": "rank", "path": "rank", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "kind", "path": "kind", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "score", "path": "score", "value_type": "int64", "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "sorted_docids", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("sorted_docids")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Insert rows intentionally out-of-order by sort key ("rank") across 2 parts
	// so sorted typed_column_part row positions differ from physical TCS1 row indices.
	type expectedRow struct {
		rank  int64
		kind  string
		score int64
	}
	wantByID := make(map[string]expectedRow, 300)
	kinds := []string{"alpha", "beta", "gamma", "delta"}
	for part := 0; part < 2; part++ {
		ids := make([][]byte, 150)
		docs := make([][]byte, 150)
		for i := 0; i < 150; i++ {
			id := fmt.Sprintf("p%d-row-%04d", part, i)
			// Scramble rank so sort reorders every row inside each part.
			rank := int64(((149 - i) * 17) % 150)
			if part == 1 {
				rank += 1000
			}
			kind := kinds[(i+part)%len(kinds)]
			score := int64(part*10000 + i*13)
			ids[i] = []byte(id)
			docs[i] = []byte(fmt.Sprintf(`{"rank":%d,"kind":%q,"score":%d}`, rank, kind, score))
			wantByID[id] = expectedRow{rank: rank, kind: kind, score: score}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", part, err)
		}
	}

	var mu sync.Mutex
	seen := make(map[string]expectedRow, len(wantByID))
	stats, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"rank", "kind", "score"}, collections.ColumnarBatchScanOptions{
		Workers:       2,
		IncludeDocIDs: true,
	}, func(_ int, batch *collections.ProjectedColumnBatch) error {
		if len(batch.DocIDs) != batch.Rows {
			return fmt.Errorf("len(DocIDs)=%d want %d", len(batch.DocIDs), batch.Rows)
		}
		rankCol := batch.Columns[0]
		kindCol := batch.Columns[1]
		scoreCol := batch.Columns[2]
		mu.Lock()
		defer mu.Unlock()
		for r := 0; r < batch.Rows; r++ {
			id := string(batch.DocIDs[r])
			if id == "" {
				return fmt.Errorf("empty doc ID at row %d", r)
			}
			kind := ""
			if len(kindCol.DictCodes) == batch.Rows {
				kind = kindCol.Dict[kindCol.DictCodes[r]]
			} else {
				kind = kindCol.Strings[r]
			}
			seen[id] = expectedRow{
				rank:  rankCol.Int64s[r],
				kind:  kind,
				score: scoreCol.Int64s[r],
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("ScanProjectedColumnsParallel(IncludeDocIDs=true on sorted insert-only): %v", err)
	}
	if stats.VisibleRows != int64(len(wantByID)) || len(seen) != len(wantByID) {
		t.Fatalf("visible=%d seen=%d want=%d", stats.VisibleRows, len(seen), len(wantByID))
	}
	for id, want := range wantByID {
		got, ok := seen[id]
		if !ok {
			t.Fatalf("missing doc ID %q", id)
		}
		if got != want {
			t.Fatalf("doc ID %q mapped to %+v, want %+v (LocatePrimaryID mismatch)", id, got, want)
		}
	}

	// Applying a mutation creates MutationParts != 0; sorted IncludeDocIDs must fail closed.
	if err := col.Delete([]byte("p0-row-0000")); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	_, err = col.ScanProjectedColumnsParallel(context.Background(), []string{"rank"}, collections.ColumnarBatchScanOptions{
		Workers:       2,
		IncludeDocIDs: true,
	}, func(_ int, _ *collections.ProjectedColumnBatch) error { return nil })
	if !errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
		t.Fatalf("sorted IncludeDocIDs with mutations: err=%v want ErrColumnQueryPlanUnsupported", err)
	}
}

func TestScanProjectedColumnsParallel_SelectiveDictionaryModesAndValuesByCode(t *testing.T) {
	optsDB := treedb.Options{Dir: t.TempDir()}
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(optsDB)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"sort_key": [{"column": "kind"}],
			"columns": [
				{"name": "kind", "path": "kind", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "region", "path": "region", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "opt_tag", "path": "opt_tag", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "val", "path": "val", "value_type": "int64", "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "dict_modes", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("dict_modes")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const totalRows = 12000 // > 1 granule so granule pruning activates on sorted "kind"
	kinds := []string{"click", "view", "scroll", "bounce", "purchase"}
	regions := []string{"us-east", "eu-west", "ap-south", ""}
	tags := []string{"t1", "t2", ""}

	ids := make([][]byte, totalRows)
	docs := make([][]byte, totalRows)
	wantClickSum := int64(0)
	wantClickCount := int64(0)
	wantRegionCounts := make(map[string]int64)
	wantTagNonNull := int64(0)
	for i := 0; i < totalRows; i++ {
		ids[i] = []byte(fmt.Sprintf("%08d", i))
		k := kinds[i%len(kinds)]
		reg := regions[i%len(regions)]
		v := int64(i%100 + 1)
		wantRegionCounts[reg]++
		if k == "click" {
			wantClickCount++
			wantClickSum += v
		}
		if i%7 == 0 {
			docs[i] = []byte(fmt.Sprintf(`{"kind":%q,"region":%q,"opt_tag":null,"val":%d}`, k, reg, v))
		} else {
			wantTagNonNull++
			docs[i] = []byte(fmt.Sprintf(`{"kind":%q,"region":%q,"opt_tag":%q,"val":%d}`, k, reg, tags[i%len(tags)], v))
		}
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	// 1. No zone predicates: ValuesByCode-only decode for both non-nullable and nullable dictionary columns.
	var mu sync.Mutex
	gotRegions := make(map[string]int64)
	var gotTagNonNull int64
	_, err = col.ScanProjectedColumnsParallel(context.Background(), []string{"region", "opt_tag"}, collections.ColumnarBatchScanOptions{
		Workers: 2,
	}, func(_ int, batch *collections.ProjectedColumnBatch) error {
		regCol := batch.Columns[0]
		tagCol := batch.Columns[1]
		if len(regCol.DictCodes) != batch.Rows || len(regCol.Dict) == 0 {
			return fmt.Errorf("expected DictCodes/Dict for region, got codes=%d dict=%d", len(regCol.DictCodes), len(regCol.Dict))
		}
		if len(tagCol.DictCodes) != batch.Rows || len(tagCol.Dict) == 0 {
			return fmt.Errorf("expected DictCodes/Dict for nullable opt_tag, got codes=%d dict=%d", len(tagCol.DictCodes), len(tagCol.Dict))
		}
		mu.Lock()
		defer mu.Unlock()
		for r := 0; r < batch.Rows; r++ {
			gotRegions[regCol.Dict[regCol.DictCodes[r]]]++
			if tagCol.Valid == nil || tagCol.Valid[r] {
				gotTagNonNull++
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("ScanProjectedColumnsParallel(ValuesByCode-only): %v", err)
	}
	for k, want := range wantRegionCounts {
		if gotRegions[k] != want {
			t.Fatalf("region %q count=%d want %d", k, gotRegions[k], want)
		}
	}
	if gotTagNonNull != wantTagNonNull {
		t.Fatalf("opt_tag non-null count=%d want %d", gotTagNonNull, wantTagNonNull)
	}

	// 2. String zone predicate on "kind" + projecting non-predicate dictionary column "region" + "val":
	// verifies Forward dict is built for "kind" (granule pruning) and ValuesByCode works for "region".
	var gotClickCount, gotClickSum int64
	scanStats, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"kind", "region", "val"}, collections.ColumnarBatchScanOptions{
		Workers: 2,
		ZonePredicates: []collections.ColumnZonePredicate{
			{Column: "kind", Op: collections.ColumnZoneOpEq, IsString: true, StrVal: "click"},
		},
	}, func(_ int, batch *collections.ProjectedColumnBatch) error {
		kindCol := batch.Columns[0]
		regCol := batch.Columns[1]
		valCol := batch.Columns[2]
		if len(kindCol.DictCodes) != batch.Rows || len(regCol.DictCodes) != batch.Rows || len(valCol.Int64s) != batch.Rows {
			return fmt.Errorf("projected column row-count mismatch: rows=%d kind=%d reg=%d val=%d",
				batch.Rows, len(kindCol.DictCodes), len(regCol.DictCodes), len(valCol.Int64s))
		}
		mu.Lock()
		defer mu.Unlock()
		for r := 0; r < batch.Rows; r++ {
			if kindCol.Dict[kindCol.DictCodes[r]] == "click" {
				gotClickCount++
				gotClickSum += valCol.Int64s[r]
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("ScanProjectedColumnsParallel(string zone pred): %v", err)
	}
	if scanStats.GranulesPruned == 0 {
		t.Fatalf("expected GranulesPruned > 0 for sorted kind='click', got %+v", scanStats)
	}
	if gotClickCount != wantClickCount || gotClickSum != wantClickSum {
		t.Fatalf("click count=%d sum=%d want count=%d sum=%d", gotClickCount, gotClickSum, wantClickCount, wantClickSum)
	}
}

func TestCountDocuments_CachedLiveDocCountAppliesLimitBeforeMaxScan(t *testing.T) {
	ctx := context.Background()
	optsDB := treedb.Options{Dir: t.TempDir()}
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(optsDB)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "cnt_limit"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("cnt_limit")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("a"), []byte("b"), []byte("c")},
		[][]byte{[]byte(`{"x":1}`), []byte(`{"x":2}`), []byte(`{"x":3}`)},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	// Warm liveDocCount cache with an unbounded count.
	warmRes, err := col.CountDocuments(ctx, collections.DocumentFilter{}, collections.CountOptions{})
	if err != nil || warmRes.Count != 3 {
		t.Fatalf("warm CountDocuments=%+v err=%v want 3", warmRes, err)
	}

	// Limit=1, MaxScanDocuments=1 must succeed with Count=1 (matching early-stop scan).
	res, err := col.CountDocuments(ctx, collections.DocumentFilter{}, collections.CountOptions{
		Limit:            1,
		MaxScanDocuments: 1,
	})
	if err != nil || res.Count != 1 {
		t.Fatalf("CountDocuments(Limit=1,MaxScan=1)=%+v err=%v want count=1, nil", res, err)
	}

	// Limit=2, MaxScanDocuments=1 must still fail with max scan limit exceeded.
	if _, err := col.CountDocuments(ctx, collections.DocumentFilter{}, collections.CountOptions{
		Limit:            2,
		MaxScanDocuments: 1,
	}); err == nil {
		t.Fatalf("CountDocuments(Limit=2,MaxScan=1): expected scan limit error, got nil")
	}

	// Unbounded Limit=0, MaxScanDocuments=2 on 3 docs must fail with max scan limit exceeded.
	if _, err := col.CountDocuments(ctx, collections.DocumentFilter{}, collections.CountOptions{
		MaxScanDocuments: 2,
	}); err == nil {
		t.Fatalf("CountDocuments(Limit=0,MaxScan=2): expected scan limit error, got nil")
	}

	// Closing the DB must fail closed with ErrClosed even when liveDocCount was warmed.
	if err := d.Close(); err != nil {
		t.Fatalf("Close DB: %v", err)
	}
	if _, err := col.CountDocuments(ctx, collections.DocumentFilter{}, collections.CountOptions{
		Limit: 1,
	}); err == nil {
		t.Fatalf("CountDocuments(Limit=1) after DB close: expected error, got nil")
	}
}
