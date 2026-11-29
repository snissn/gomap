package main

import (
	"strings"
	"testing"
)

func TestRenderCollectionsFast(t *testing.T) {
	rows := []collectionRow{
		{
			Engine:        "command_wal_relaxed",
			Format:        "template-v1",
			IndexCount:    0,
			DocumentCount: 10000000,
			Phase:         "post_insert",
			DocsPerSec:    625000,
			NsPerDoc:      1600.0,
			BytesPerDoc:   112.5,
		},
		{
			Engine:        "no_wal_fast",
			Format:        "bson",
			IndexCount:    0,
			DocumentCount: 10000000,
			Phase:         "post_insert",
			DocsPerSec:    480000,
			NsPerDoc:      2083.3,
			BytesPerDoc:   198.4,
		},
		{
			Engine:        "command_wal_durable",
			Format:        "json",
			IndexCount:    0,
			DocumentCount: 10000000,
			Phase:         "post_insert",
			DocsPerSec:    310000,
			NsPerDoc:      3225.8,
			BytesPerDoc:   241.0,
		},
		{
			Engine:        "command_wal_relaxed",
			Format:        "template-v1",
			IndexCount:    0,
			DocumentCount: 10000000,
			Phase:         "online_one_pass_maintenance",
			DocsPerSec:    999999,
			NsPerDoc:      1000.0,
			BytesPerDoc:   99.0,
		},
		{
			Engine:        "sqlite",
			Format:        "json",
			IndexCount:    0,
			DocumentCount: 10000000,
			Phase:         "post_insert",
			DocsPerSec:    888888,
			NsPerDoc:      1111.0,
			BytesPerDoc:   300.0,
		},
	}
	var b strings.Builder
	renderCollectionsFast(&b, rows)
	html := b.String()
	for _, want := range []string{
		"High-Scale Fast-Path Bulk Insert",
		"10,000,000",
		"template-v1",
		"bson",
		"json",
		"625,000",
		"1600.0",
		"112.5",
	} {
		if !strings.Contains(html, want) {
			t.Fatalf("expected rendered HTML to contain %q, got:\n%s", want, html)
		}
	}
	for _, unwanted := range []string{"999,999", "888,888"} {
		if strings.Contains(html, unwanted) {
			t.Fatalf("expected rendered HTML NOT to contain %q, got:\n%s", unwanted, html)
		}
	}
}

func TestMongoLoadScalingScopeTextAdaptive(t *testing.T) {
	rows := []mongoSummaryRow{
		{
			Documents:        250000,
			SecondaryIndexes: 0,
			BatchSize:        1000,
			TreeDBConfig:     "treedb_bson_driver_command_raw",
			MongoConfig:      "mongo_driver_command_raw",
		},
		{
			Documents:        100000,
			SecondaryIndexes: 32,
			BatchSize:        1000,
			TreeDBConfig:     "treedb_bson_driver_command_raw",
			MongoConfig:      "mongo_driver_command_raw",
		},
	}
	got := mongoLoadScalingScopeText(rows)
	want := "100,000–250,000 docs (adaptive by index count), batch size 1,000, TreeDB treedb_bson_driver_command_raw, MongoDB mongo_driver_command_raw"
	if got != want {
		t.Fatalf("mongoLoadScalingScopeText(adaptive) = %q, want %q", got, want)
	}

	uniform := []mongoSummaryRow{rows[0]}
	gotUniform := mongoLoadScalingScopeText(uniform)
	if !strings.Contains(gotUniform, "250,000 docs, batch size 1,000") {
		t.Fatalf("unexpected uniform scope text: %q", gotUniform)
	}
}
