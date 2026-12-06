package main

import (
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
)

func TestDurabilityOptionsAndColumnEngineValidation(t *testing.T) {
	dir := t.TempDir()

	cwOpts, err := durabilityOptions("command-wal-durable", dir, false)
	if err != nil {
		t.Fatalf("durabilityOptions(command-wal-durable): %v", err)
	}
	if !cwOpts.CommandWAL || cwOpts.Durability != treedb.DurabilityDurable {
		t.Fatalf("expected CommandWAL=true and DurabilityDurable, got CommandWAL=%v Durability=%v", cwOpts.CommandWAL, cwOpts.Durability)
	}
	if err := validateEngineDurability("column", cwOpts); err != nil {
		t.Fatalf("expected column engine valid with command-wal-durable: %v", err)
	}

	for _, mode := range []string{"durable", "relaxed", "fast"} {
		opts, err := durabilityOptions(mode, dir, false)
		if err != nil {
			t.Fatalf("durabilityOptions(%q): %v", mode, err)
		}
		if err := validateEngineDurability("column", opts); err == nil {
			t.Fatalf("expected column engine rejected with -durability %s", mode)
		}
		if err := validateEngineDurability("row", opts); err != nil {
			t.Fatalf("expected row engine valid with -durability %s: %v", mode, err)
		}
		if err := validateEngineDurability("document", opts); err != nil {
			t.Fatalf("expected document engine valid with -durability %s: %v", mode, err)
		}
	}
}
