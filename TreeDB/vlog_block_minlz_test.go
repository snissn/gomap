package treedb

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
	"testing"
)

func TestValueLogBlockMinLZ_EnumAndEnv(t *testing.T) {
	if ValueLogBlockSnappy != 0 ||
		ValueLogBlockLZ4 != 1 ||
		ValueLogBlockZSTD != 2 ||
		ValueLogBlockMinLZ != 3 {
		t.Fatalf("unexpected ValueLogBlockCodec enum values: snappy=%d lz4=%d zstd=%d minlz=%d",
			ValueLogBlockSnappy, ValueLogBlockLZ4, ValueLogBlockZSTD, ValueLogBlockMinLZ)
	}

	// Default options must remain unchanged (MinLZ is strictly opt-in).
	defOpts := OptionsFor(ProfileDurable, t.TempDir())
	if defOpts.ValueLog.BlockCodec == ValueLogBlockMinLZ {
		t.Fatalf("default ProfileDurable BlockCodec unexpectedly changed to MinLZ")
	}

	t.Setenv(envVlogBlockCodec, "minlz")
	opts := Options{Dir: t.TempDir()}
	applyEnvMaintenanceOverrides(&opts)
	if opts.ValueLog.BlockCodec != ValueLogBlockMinLZ {
		t.Fatalf("env %s=minlz produced BlockCodec=%d, want %d", envVlogBlockCodec, opts.ValueLog.BlockCodec, ValueLogBlockMinLZ)
	}
}

func TestValueLogBlockMinLZ_EndToEndReopenAndRewrite(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		Dir: dir,
		ValueLog: ValueLogOptions{
			PointerThreshold: 1,
			ForcePointers:    true,
			Compression:      ValueLogCompressionBlock,
			BlockCodec:       ValueLogBlockMinLZ,
		},
	}

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	const totalKeys = 128
	expected := make(map[string][]byte, totalKeys)
	batch := db.NewBatch()
	for i := 0; i < totalKeys; i++ {
		k := fmt.Sprintf("minlz-key-%04d", i)
		v := bytes.Repeat([]byte(fmt.Sprintf(`{"idx":%d,"codec":"minlz","payload":"compressible-json-row"}`, i)), 16)
		expected[k] = v
		if err := batch.Set([]byte(k), v); err != nil {
			_ = batch.Close()
			_ = db.Close()
			t.Fatalf("Set(%s): %v", k, err)
		}
	}
	if err := batch.Write(); err != nil {
		_ = batch.Close()
		_ = db.Close()
		t.Fatalf("batch.Write: %v", err)
	}
	_ = batch.Close()

	if err := db.Checkpoint(); err != nil {
		_ = db.Close()
		t.Fatalf("Checkpoint: %v", err)
	}

	stats := db.Stats()
	minlzCount, err := strconv.ParseUint(stats["treedb.cache.vlog_block.k.count.minlz"], 10, 64)
	if err != nil || minlzCount == 0 {
		_ = db.Close()
		t.Fatalf("expected treedb.cache.vlog_block.k.count.minlz > 0, got %q (err=%v)", stats["treedb.cache.vlog_block.k.count.minlz"], err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and verify all values round-trip cleanly.
	db, err = Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	for k, want := range expected {
		got, err := db.Get([]byte(k))
		if err != nil {
			_ = db.Close()
			t.Fatalf("Get(%s) after reopen: %v", k, err)
		}
		if !bytes.Equal(got, want) {
			_ = db.Close()
			t.Fatalf("Get(%s) mismatch after reopen", k)
		}
	}

	// Delete half the keys, checkpoint, rewrite online, and run GC so live MinLZ
	// records are rewritten into fresh MinLZ segments and dead segments are reclaimed.
	for i := 0; i < totalKeys; i += 2 {
		k := fmt.Sprintf("minlz-key-%04d", i)
		if err := db.Delete([]byte(k)); err != nil {
			_ = db.Close()
			t.Fatalf("Delete(%s): %v", k, err)
		}
		delete(expected, k)
	}
	if err := db.Checkpoint(); err != nil {
		_ = db.Close()
		t.Fatalf("Checkpoint after deletes: %v", err)
	}
	if _, err := db.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{BatchSize: 16}); err != nil {
		_ = db.Close()
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		_ = db.Close()
		t.Fatalf("Checkpoint after rewrite: %v", err)
	}
	if _, err := db.ValueLogGC(context.Background(), ValueLogGCOptions{}); err != nil {
		_ = db.Close()
		t.Fatalf("ValueLogGC: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close after rewrite/GC: %v", err)
	}

	// Reopen after rewrite/GC and verify surviving & deleted keys.
	db, err = Open(opts)
	if err != nil {
		t.Fatalf("Reopen after rewrite: %v", err)
	}
	defer db.Close()

	for i := 0; i < totalKeys; i++ {
		k := fmt.Sprintf("minlz-key-%04d", i)
		want, alive := expected[k]
		got, err := db.Get([]byte(k))
		if !alive {
			if err == nil && got != nil {
				t.Fatalf("deleted key %s still present after rewrite", k)
			}
			continue
		}
		if err != nil {
			t.Fatalf("Get(%s) after rewrite: %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%s) mismatch after rewrite", k)
		}
	}
}
