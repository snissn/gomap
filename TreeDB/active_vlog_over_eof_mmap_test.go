package treedb_test

import (
	"bytes"
	"fmt"
	"runtime"
	"strconv"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
)

func mustStatUint64(t *testing.T, stats map[string]string, key string) uint64 {
	t.Helper()
	raw, ok := stats[key]
	if !ok {
		return 0
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		t.Fatalf("parse stat %q=%q: %v", key, raw, err)
	}
	return v
}

func TestProfileCommandWALDurable_ActiveLeafAndValueLogMmapNoFallback(t *testing.T) {
	if runtime.GOOS == "windows" || runtime.GOOS == "js" || runtime.GOOS == "wasip1" {
		t.Skip("mmap not supported on this platform")
	}

	t.Run("active_leaf_vlog", func(t *testing.T) {
		dir := t.TempDir()
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
		if !opts.ValueLog.CurrentWritableMmap {
			t.Fatalf("ProfileCommandWALDurable CurrentWritableMmap=false, want true")
		}
		opts.FlushThreshold = 256 << 10
		opts.LeafPageReadCacheEntries = -1 // bypass page cache so reads hit active leaf_vlog mmap directly
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.BackgroundIndexVacuumInterval = -1
		opts.DisableBackgroundPrune = true

		d, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		const numKeys = 4000
		val := bytes.Repeat([]byte("L"), 256)
		b := d.NewBatch()
		for i := 0; i < numKeys; i++ {
			k := fmt.Sprintf("leaf-k-%08d", (i*7919)%numKeys)
			if err := b.Set([]byte(k), val); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write: %v", err)
		}
		_ = b.Close()
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}

		// Read back from active leaf_vlog segments (< 32 MiB/lane).
		for i := 0; i < 500; i++ {
			k := fmt.Sprintf("leaf-k-%08d", (i*7)%numKeys)
			got, err := d.Get([]byte(k))
			if err != nil || !bytes.Equal(got, val) {
				t.Fatalf("Get(%s): err=%v len=%d", k, err, len(got))
			}
		}

		stats := d.Stats()
		if hits := mustStatUint64(t, stats, "treedb.vlog.mmap_read.hits"); hits == 0 {
			t.Fatalf("expected active leaf_vlog mmap read hits > 0, got 0 (stats miss_no_mapping=%s fallback=%s)",
				stats["treedb.vlog.mmap_read.miss_no_mapping"], stats["treedb.vlog.mmap_read.fallback_readat"])
		}
		if miss := mustStatUint64(t, stats, "treedb.vlog.mmap_read.miss_no_mapping"); miss != 0 {
			t.Fatalf("treedb.vlog.mmap_read.miss_no_mapping = %d, want 0", miss)
		}
		if fb := mustStatUint64(t, stats, "treedb.vlog.mmap_read.fallback_readat"); fb != 0 {
			t.Fatalf("treedb.vlog.mmap_read.fallback_readat = %d, want 0", fb)
		}
		if dead := mustStatUint64(t, stats, "treedb.vlog.mmap_dead_mappings"); dead != 0 {
			t.Fatalf("treedb.vlog.mmap_dead_mappings = %d, want 0", dead)
		}
	})

	t.Run("active_value_vlog", func(t *testing.T) {
		dir := t.TempDir()
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
		if !opts.ValueLog.CurrentWritableMmap {
			t.Fatalf("ProfileCommandWALDurable CurrentWritableMmap=false, want true")
		}
		opts.FlushThreshold = 256 << 10
		opts.ValueLog.PointerThreshold = 512 // force 2 KiB values into active value_vlog
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.BackgroundIndexVacuumInterval = -1
		opts.DisableBackgroundPrune = true

		d, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		const numKeys = 1000
		val := bytes.Repeat([]byte("V"), 2048)
		b := d.NewBatch()
		for i := 0; i < numKeys; i++ {
			k := fmt.Sprintf("val-k-%08d", i)
			if err := b.Set([]byte(k), val); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write: %v", err)
		}
		_ = b.Close()
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}

		// Read back out-of-line 2 KiB values from active value_vlog (< 256 MiB).
		for i := 0; i < 500; i++ {
			k := fmt.Sprintf("val-k-%08d", (i*3)%numKeys)
			got, err := d.Get([]byte(k))
			if err != nil || !bytes.Equal(got, val) {
				t.Fatalf("Get(%s): err=%v len=%d", k, err, len(got))
			}
		}

		stats := d.Stats()
		if hits := mustStatUint64(t, stats, "treedb.cache.vlog_mmap.read.hits") + mustStatUint64(t, stats, "treedb.vlog.mmap_read.hits"); hits == 0 {
			t.Fatalf("expected active value_vlog mmap read hits > 0, got 0")
		}
		if miss := mustStatUint64(t, stats, "treedb.cache.vlog_mmap.read.miss_no_mapping"); miss != 0 {
			t.Fatalf("treedb.cache.vlog_mmap.read.miss_no_mapping = %d, want 0", miss)
		}
		if fb := mustStatUint64(t, stats, "treedb.cache.vlog_mmap.read.fallback_readat"); fb != 0 {
			t.Fatalf("treedb.cache.vlog_mmap.read.fallback_readat = %d, want 0", fb)
		}
		if miss := mustStatUint64(t, stats, "treedb.vlog.mmap_read.miss_no_mapping"); miss != 0 {
			t.Fatalf("treedb.vlog.mmap_read.miss_no_mapping = %d, want 0", miss)
		}
		if fb := mustStatUint64(t, stats, "treedb.vlog.mmap_read.fallback_readat"); fb != 0 {
			t.Fatalf("treedb.vlog.mmap_read.fallback_readat = %d, want 0", fb)
		}
	})
}
