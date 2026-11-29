package main

import (
	"strings"
	"testing"
)

func TestRenderMongoFullSweepSkipsEmptyScalingForLoadOnlyIndexes(t *testing.T) {
	rows := []mongoSummaryRow{
		{Documents: 100000, SecondaryIndexes: 0, Phase: "load_insert_many", TreeDBOpsSec: 500000, MongoOpsSec: 300000},
		{Documents: 100000, SecondaryIndexes: 0, Phase: "id_find_one", TreeDBOpsSec: 25000, MongoOpsSec: 15000},
		{Documents: 100000, SecondaryIndexes: 2, Phase: "load_insert_many", TreeDBOpsSec: 400000, MongoOpsSec: 250000},
		{Documents: 100000, SecondaryIndexes: 2, Phase: "id_find_one", TreeDBOpsSec: 24000, MongoOpsSec: 14000},
		{Documents: 100000, SecondaryIndexes: 4, Phase: "load_insert_many", TreeDBOpsSec: 350000, MongoOpsSec: 180000},
		{Documents: 100000, SecondaryIndexes: 32, Phase: "load_insert_many", TreeDBOpsSec: 120000, MongoOpsSec: 40000},
	}
	var b strings.Builder
	renderMongoFullSweep(&b, rows)
	html := b.String()

	lowerHTML := strings.ToLower(html)
	// Overview charts & retention table include all index counts 0, 2, 4, 32.
	for _, want := range []string{
		"insert throughput vs secondary indexes",
		"post load data and index storage",
		"0 indexes: mongo api scaling",
		"2 indexes: mongo api scaling",
		">32<",
	} {
		if !strings.Contains(lowerHTML, want) {
			t.Fatalf("expected HTML to contain %q", want)
		}
	}
	// Load-only index counts (4, 32) must NOT emit empty Mongo API Scaling subsections.
	for _, unwanted := range []string{
		"4 indexes: mongo api scaling",
		"32 indexes: mongo api scaling",
		"post update storage",
	} {
		if strings.Contains(lowerHTML, unwanted) {
			t.Fatalf("unexpected empty scaling section %q in HTML", unwanted)
		}
	}
}

func TestRenderMongoFullSweepPingSweepAndPostUpdateStorage(t *testing.T) {
	rows := []mongoSummaryRow{
		{
			Documents: 100000, SecondaryIndexes: 0, Phase: "load_insert_many",
			TreeDBOpsSec: 500000, MongoOpsSec: 300000,
			TreeDBDiskBytes: 20_000_000, TreeDBPhysicalBytes: 24_000_000,
			MongoDBStatsTotalSize: 28_000_000, MongoPhysicalBytes: 120_000_000,
		},
		{
			Documents: 100000, SecondaryIndexes: 0, Phase: "id_update_set",
			TreeDBOpsSec: 30000, MongoOpsSec: 20000,
		},
		{
			Documents: 100000, SecondaryIndexes: 0, Phase: "concurrent_ping_c1",
			TreeDBOpsSec: 40000, MongoOpsSec: 35000,
			TreeDBP50US: 20, TreeDBP95US: 45, MongoP50US: 25, MongoP95US: 60,
		},
		{
			Documents: 100000, SecondaryIndexes: 0, Phase: "concurrent_ping_c8",
			TreeDBOpsSec: 180000, MongoOpsSec: 140000,
			TreeDBP50US: 35, TreeDBP95US: 90, MongoP50US: 45, MongoP95US: 120,
		},
		{
			Documents: 100000, SecondaryIndexes: 32, Phase: "load_insert_many",
			TreeDBOpsSec: 120000, MongoOpsSec: 40000,
			TreeDBDiskBytes: 80_000_000, TreeDBPhysicalBytes: 90_000_000,
			MongoDBStatsTotalSize: 150_000_000, MongoPhysicalBytes: 240_000_000,
		},
	}
	var b strings.Builder
	renderMongoFullSweep(&b, rows)
	lowerHTML := strings.ToLower(b.String())
	for _, want := range []string{
		"post load data and index storage",
		"post update storage",
		"treedb data+index",
		"mongodb dbstats.totalsize",
		"ping control sweep: throughput vs client count",
		"ping control sweep: latency (p50 / p95) vs client count",
	} {
		if !strings.Contains(lowerHTML, want) {
			t.Fatalf("expected HTML to contain %q", want)
		}
	}

	distinct := []mongoSummaryRow{
		{
			TreeDBDiskBytes:                35_000_000,
			TreeDBDiskDataIndexBytes:       27_000_000,
			TreeDBDiskAfterLoadBytes:       20_000_000,
			MongoDBStatsTotalSize:          31_000_000,
			MongoDBStatsAfterLoadTotalSize: 25_000_000,
		},
	}
	if got := mongoRowPostLoadLogicalDisk(distinct, "tree"); len(got) != 1 || got[0] != 20_000_000 {
		t.Fatalf("post-load tree=%v want [20000000]", got)
	}
	if got := mongoRowFinalLogicalDisk(distinct, "tree"); len(got) != 1 || got[0] != 27_000_000 {
		t.Fatalf("final tree=%v want [27000000]", got)
	}
	if got := mongoRowPostLoadLogicalDisk(distinct, "mongo"); len(got) != 1 || got[0] != 25_000_000 {
		t.Fatalf("post-load mongo=%v want [25000000]", got)
	}
	if got := mongoRowFinalLogicalDisk(distinct, "mongo"); len(got) != 1 || got[0] != 31_000_000 {
		t.Fatalf("final mongo=%v want [31000000]", got)
	}

	// Zero-op id_update_set rows from load-only cells must be excluded from Post-Update Storage.
	zeroOpAll := append(append([]mongoSummaryRow(nil), rows...),
		mongoSummaryRow{Documents: 100000, SecondaryIndexes: 32, Phase: "id_update_set", TreeDBOpsSec: 0, MongoOpsSec: 0},
	)
	postUpdate := mongoPostUpdateStorageRows(zeroOpAll, mongoRowsForPhase(zeroOpAll, "load_insert_many"))
	if len(postUpdate) != 1 || postUpdate[0].SecondaryIndexes != 0 {
		t.Fatalf("expected only idx=0 in postUpdate (excluding zero-op idx=32), got %+v", postUpdate)
	}
}
