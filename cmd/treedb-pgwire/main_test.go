package main

import (
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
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

func TestCommandWALDurableNativeOwnerCreateIndexAndReopen(t *testing.T) {
	dir := t.TempDir()
	opts, err := durabilityOptions("command-wal-durable", dir, true)
	if err != nil {
		t.Fatalf("durabilityOptions: %v", err)
	}

	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	db := tdbsql.OpenDB(mgr)

	if _, err := db.Exec(`CREATE TABLE items (id BIGINT NOT NULL PRIMARY KEY, bucket BIGINT NOT NULL, payload BYTEA NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_bucket ON items (bucket, id)`); err != nil {
		t.Fatalf("CREATE INDEX under ProfileCommandWALDurable: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO items (id, bucket, payload) VALUES (1, 1, $1), (2, 2, $2)`, []byte("aaa"), []byte("bbb")); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	if _, err := db.Exec(`UPDATE items SET payload = $2 WHERE id = $1`, int64(1), []byte("zzz")); err != nil {
		t.Fatalf("UPDATE: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := owner.Close(); err != nil {
		t.Fatalf("owner.Close: %v", err)
	}

	// Reopen and verify both index and durable UPDATE survived.
	owner2, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("reopen treedb.Open: %v", err)
	}
	defer func() { _ = owner2.Close() }()
	backend2, err := owner2.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("reopen NativeSemanticBackend: %v", err)
	}
	mgr2 := collections.NewCollectionManager(backend2)
	defer func() { _ = mgr2.Close() }()
	db2 := tdbsql.OpenDB(mgr2)
	defer func() { _ = db2.Close() }()

	var gotPayload []byte
	if err := db2.QueryRow(`SELECT payload FROM items WHERE bucket = 1 AND id >= 0 AND id < 10 ORDER BY id`).Scan(&gotPayload); err != nil {
		t.Fatalf("reopen secondary SELECT: %v", err)
	}
	if string(gotPayload) != "zzz" {
		t.Fatalf("reopen payload=%q want zzz", string(gotPayload))
	}
}
