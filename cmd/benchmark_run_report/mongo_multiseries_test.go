package main

import (
	"strings"
	"testing"
)

func TestRenderMongoMultiSeriesAndTier1Section(t *testing.T) {
	rows := []mongoSummaryRow{
		{Documents: 10000, SecondaryIndexes: 2, TreeDBConfig: "treedb_bson_driver_command_raw_range_index", MongoConfig: "mongo_driver_command_raw", Phase: "load_insert_many", TreeDBOpsSec: 120000, MongoOpsSec: 80000, TreeDBToMongoRatio: 1.5},
		{Documents: 10000, SecondaryIndexes: 2, TreeDBConfig: "treedb_template_v1_native_wire_tcp_range_index", MongoConfig: "mongo_driver_command_raw", Phase: "load_insert_many", TreeDBOpsSec: 250000, MongoOpsSec: 80000, TreeDBToMongoRatio: 3.125},
		{Documents: 10000, SecondaryIndexes: 2, TreeDBConfig: "treedb_bson_native_wire_tcp_range_index", MongoConfig: "mongo_driver_command_raw", Phase: "load_insert_many", TreeDBOpsSec: 210000, MongoOpsSec: 80000, TreeDBToMongoRatio: 2.625},
		{Documents: 10000, SecondaryIndexes: 2, TreeDBConfig: "treedb_json_native_wire_tcp_range_index", MongoConfig: "mongo_driver_command_raw", Phase: "load_insert_many", TreeDBOpsSec: 190000, MongoOpsSec: 80000, TreeDBToMongoRatio: 2.375},
		{Documents: 10000, SecondaryIndexes: 2, TreeDBConfig: "treedb_bson_driver_command_raw_range_index", MongoConfig: "mongo_driver_command_raw", Phase: "tier1_update_inc", TreeDBOpsSec: 15000, MongoOpsSec: 9000, TreeDBToMongoRatio: 1.67},
		{Documents: 10000, SecondaryIndexes: 2, TreeDBConfig: "treedb_template_v1_native_wire_tcp_range_index", MongoConfig: "mongo_driver_command_raw", Phase: "tier1_update_inc", TreeDBOpsSec: 45000, MongoOpsSec: 9000, TreeDBToMongoRatio: 5.0},
		{Documents: 10000, SecondaryIndexes: 2, TreeDBConfig: "treedb_bson_native_wire_tcp_range_index", MongoConfig: "mongo_driver_command_raw", Phase: "tier1_update_inc", TreeDBOpsSec: 40000, MongoOpsSec: 9000, TreeDBToMongoRatio: 4.44},
		{Documents: 10000, SecondaryIndexes: 2, TreeDBConfig: "treedb_json_native_wire_tcp_range_index", MongoConfig: "mongo_driver_command_raw", Phase: "tier1_update_inc", TreeDBOpsSec: 32000, MongoOpsSec: 9000, TreeDBToMongoRatio: 3.55},
		{Documents: 10000, SecondaryIndexes: 2, TreeDBConfig: "treedb_bson_driver_command_raw_range_index", MongoConfig: "mongo_driver_command_raw", Phase: "tier2_regex_anchored", TreeDBOpsSec: 18000, MongoOpsSec: 7000, TreeDBToMongoRatio: 2.57},
		{Documents: 10000, SecondaryIndexes: 2, TreeDBConfig: "treedb_template_v1_native_wire_tcp_range_index", MongoConfig: "mongo_driver_command_raw", Phase: "tier2_regex_anchored", TreeDBOpsSec: 52000, MongoOpsSec: 7000, TreeDBToMongoRatio: 7.43},
		{Documents: 10000, SecondaryIndexes: 2, TreeDBConfig: "treedb_bson_native_wire_tcp_range_index", MongoConfig: "mongo_driver_command_raw", Phase: "tier2_elem_match", TreeDBOpsSec: 21000, MongoOpsSec: 6000, TreeDBToMongoRatio: 3.50},
		{Documents: 10000, SecondaryIndexes: 2, TreeDBConfig: "treedb_json_native_wire_tcp_range_index", MongoConfig: "mongo_driver_command_raw", Phase: "tier2_type_size_all", TreeDBOpsSec: 19000, MongoOpsSec: 5500, TreeDBToMongoRatio: 3.45},
		{Documents: 10000, SecondaryIndexes: 2, TreeDBConfig: "treedb_template_v1_native_wire_tcp_range_index", MongoConfig: "mongo_driver_command_raw", Phase: "tier2_or_negation", TreeDBOpsSec: 24000, MongoOpsSec: 5000, TreeDBToMongoRatio: 4.80},
	}

	var b strings.Builder
	renderMongoFullSweep(&b, rows)
	htmlOut := b.String()
	for _, want := range []string{
		"TreeDB Mongo (BSON)",
		"TreeDB Native (template-v1)",
		"TreeDB Native (BSON)",
		"TreeDB Native (JSON)",
		"MongoDB Compatibility Tier 1 Phases",
		"tier1_update_inc",
		"MongoDB Compatibility Tier 2 Query Predicate Phases",
		"tier2_regex_anchored",
		"tier2_elem_match",
		"tier2_type_size_all",
		"tier2_or_negation",
	} {
		if !strings.Contains(htmlOut, want) {
			t.Fatalf("expected multi-series full sweep HTML to contain %q", want)
		}
	}
}

func TestLoadModeLabelsNativeWireFormats(t *testing.T) {
	cases := []struct {
		row  loadModeRow
		want string
		only bool
	}{
		{loadModeRow{Target: "treedb", Config: "treedb_template_v1_native_wire_tcp"}, "template-v1 native_wire_tcp", true},
		{loadModeRow{Target: "treedb", Config: "treedb_bson_native_wire_tcp"}, "BSON native_wire_tcp", true},
		{loadModeRow{Target: "treedb", Config: "treedb_json_native_wire_inproc"}, "JSON native_wire_inproc", true},
		{loadModeRow{Target: "treedb", Config: "treedb_bson_driver_command_raw"}, "BSON driver_command_raw", false},
	}
	for _, tc := range cases {
		got := loadModeLabel(tc.row)
		if got != tc.want {
			t.Fatalf("loadModeLabel(%+v) = %q, want %q", tc.row, got, tc.want)
		}
		if isTreeDBOnlyLoadMode(got) != tc.only {
			t.Fatalf("isTreeDBOnlyLoadMode(%q) = %v, want %v", got, isTreeDBOnlyLoadMode(got), tc.only)
		}
	}
}

func TestRenderMongoScalingNativeWireHyphenatedLabels(t *testing.T) {
	rows := []mongoSummaryRow{
		{Documents: 250000, SecondaryIndexes: 2, TreeDBConfig: "treedb_bson_driver_command_raw_writers_1", MongoConfig: "mongo_writers_1", Phase: "concurrent_id_update_set_w1", TreeDBOpsSec: 5000, MongoOpsSec: 2000},
		{Documents: 250000, SecondaryIndexes: 2, TreeDBConfig: "treedb_bson_driver_command_raw_writers_8", MongoConfig: "mongo_writers_8", Phase: "concurrent_id_update_set_w8", TreeDBOpsSec: 15000, MongoOpsSec: 6000},
		{Documents: 250000, SecondaryIndexes: 2, TreeDBConfig: "treedb_bson_native-wire-tcp_writers_1", MongoConfig: "mongo_writers_1", Phase: "concurrent_id_update_set_w1", TreeDBOpsSec: 10000, MongoOpsSec: 2000},
		{Documents: 250000, SecondaryIndexes: 2, TreeDBConfig: "treedb_bson_native-wire-tcp_writers_8", MongoConfig: "mongo_writers_8", Phase: "concurrent_id_update_set_w8", TreeDBOpsSec: 40000, MongoOpsSec: 6000},
		{Documents: 250000, SecondaryIndexes: 2, TreeDBConfig: "treedb_json_native-wire-tcp_writers_1", MongoConfig: "mongo_writers_1", Phase: "concurrent_id_update_set_w1", TreeDBOpsSec: 9000, MongoOpsSec: 2000},
		{Documents: 250000, SecondaryIndexes: 2, TreeDBConfig: "treedb_json_native-wire-tcp_writers_8", MongoConfig: "mongo_writers_8", Phase: "concurrent_id_update_set_w8", TreeDBOpsSec: 35000, MongoOpsSec: 6000},
		{Documents: 250000, SecondaryIndexes: 2, TreeDBConfig: "treedb_template-v1_native-wire-tcp_writers_1", MongoConfig: "mongo_writers_1", Phase: "concurrent_id_update_set_w1", TreeDBOpsSec: 11000, MongoOpsSec: 2000},
		{Documents: 250000, SecondaryIndexes: 2, TreeDBConfig: "treedb_template-v1_native-wire-tcp_writers_8", MongoConfig: "mongo_writers_8", Phase: "concurrent_id_update_set_w8", TreeDBOpsSec: 42000, MongoOpsSec: 6000},
	}

	series := mongoSweepMultiSeries(rows, 2, "concurrent_id_update_set_w", []int{1, 8}, false)
	seen := make(map[string]int, len(series))
	for _, s := range series {
		seen[s.Name]++
	}
	wantNames := []string{
		"TreeDB Mongo (BSON)",
		"TreeDB Native (template-v1)",
		"TreeDB Native (BSON)",
		"TreeDB Native (JSON)",
		"MongoDB",
	}
	for _, want := range wantNames {
		if seen[want] != 1 {
			t.Fatalf("series %q count = %d, want 1 (all series: %+v)", want, seen[want], seen)
		}
	}
	if seen["TreeDB Mongo (JSON)"] != 0 {
		t.Fatalf("unexpected duplicate/mislabeled TreeDB Mongo (JSON) series: %+v", seen)
	}

	var b strings.Builder
	renderMongoScaling(&b, map[int][]mongoSummaryRow{2: rows})
	htmlOut := b.String()
	for _, want := range []string{
		"TreeDB Mongo (BSON)",
		"TreeDB Native (template-v1)",
		"TreeDB Native (BSON)",
		"TreeDB Native (JSON)",
	} {
		if !strings.Contains(htmlOut, want) {
			t.Fatalf("expected RW scaling HTML to contain %q", want)
		}
	}
	if strings.Contains(htmlOut, "TreeDB Mongo (JSON)") {
		t.Fatalf("RW scaling HTML unexpectedly contains mislabeled TreeDB Mongo (JSON)")
	}
}
