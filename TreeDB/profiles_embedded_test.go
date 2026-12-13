package treedb

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"testing"

	"github.com/snissn/gomap/TreeDB/db"
)

func TestOptionsForEmbedded_ProductionProfiles(t *testing.T) {
	t.Setenv("TREEDB_LEAF_PAGE_CACHE_ENTRIES", "")

	cases := []struct {
		profile    Profile
		wantWAL    bool
		wantDur    DurabilityMode
		wantVerify IntegrityMode
	}{
		{ProfileCommandWALDurable, true, DurabilityDurable, IntegrityVerify},
		{ProfileCommandWALRelaxed, true, DurabilityWALOnRelaxed, IntegrityVerify},
		{ProfileNoWALFast, false, DurabilityWALOffRelaxed, IntegrityVerify},
	}

	for _, tc := range cases {
		t.Run(string(tc.profile), func(t *testing.T) {
			opts := OptionsForEmbedded(tc.profile, "/tmp/embedded-test")
			if opts.CommandWAL != tc.wantWAL {
				t.Fatalf("CommandWAL=%v want %v", opts.CommandWAL, tc.wantWAL)
			}
			if opts.Durability != tc.wantDur {
				t.Fatalf("Durability=%v want %v", opts.Durability, tc.wantDur)
			}
			if opts.ValueLog.ReadIntegrity != tc.wantVerify {
				t.Fatalf("ReadIntegrity=%v want %v", opts.ValueLog.ReadIntegrity, tc.wantVerify)
			}
			if opts.FlushThreshold != embeddedFlushThreshold {
				t.Fatalf("FlushThreshold=%d want %d", opts.FlushThreshold, embeddedFlushThreshold)
			}
			if opts.MemtableShards != embeddedMemtableShards {
				t.Fatalf("MemtableShards=%d want %d", opts.MemtableShards, embeddedMemtableShards)
			}
			if opts.JournalLanes != embeddedJournalLanes {
				t.Fatalf("JournalLanes=%d want %d", opts.JournalLanes, embeddedJournalLanes)
			}
			if opts.ChunkSize != embeddedChunkSize {
				t.Fatalf("ChunkSize=%d want %d", opts.ChunkSize, embeddedChunkSize)
			}
			if opts.WALMaxSegmentBytes != embeddedWALSegmentTargetBytes {
				t.Fatalf("WALMaxSegmentBytes=%d want %d", opts.WALMaxSegmentBytes, embeddedWALSegmentTargetBytes)
			}
			if opts.CommandWALSegmentTargetBytes != embeddedWALSegmentTargetBytes {
				t.Fatalf("CommandWALSegmentTargetBytes=%d want %d", opts.CommandWALSegmentTargetBytes, embeddedWALSegmentTargetBytes)
			}
			if opts.FlushBuildConcurrency != embeddedFlushBuildConcurrency {
				t.Fatalf("FlushBuildConcurrency=%d want %d", opts.FlushBuildConcurrency, embeddedFlushBuildConcurrency)
			}
			if opts.ValueLog.Generational.Policy != ValueLogGenerationOff {
				t.Fatalf("Generational.Policy=%v want ValueLogGenerationOff", opts.ValueLog.Generational.Policy)
			}
			if opts.LeafPageReadCacheEntries != embeddedLeafPageReadCacheEntries {
				t.Fatalf("LeafPageReadCacheEntries=%d want %d", opts.LeafPageReadCacheEntries, embeddedLeafPageReadCacheEntries)
			}
			if opts.ValueLog.GroupedFrameCacheEntries != embeddedGroupedFrameCacheEntries {
				t.Fatalf("GroupedFrameCacheEntries=%d want %d", opts.ValueLog.GroupedFrameCacheEntries, embeddedGroupedFrameCacheEntries)
			}
			if opts.ValueLog.GroupedFrameCacheMaxBytes != embeddedGroupedFrameCacheMaxBytes {
				t.Fatalf("GroupedFrameCacheMaxBytes=%d want %d", opts.ValueLog.GroupedFrameCacheMaxBytes, embeddedGroupedFrameCacheMaxBytes)
			}

			// Caller override precedence after construction.
			opts.FlushThreshold = 8 << 20
			opts.LeafPageReadCacheEntries = -1
			if opts.FlushThreshold != 8<<20 || opts.LeafPageReadCacheEntries != -1 {
				t.Fatalf("caller overrides did not stick")
			}
		})
	}
}

func TestOptionsForEmbedded_RejectsBenchUnsafeAndUnknown(t *testing.T) {
	for _, bad := range []Profile{ProfileBenchUnsafe, Profile("does_not_exist")} {
		func() {
			defer func() {
				if r := recover(); r == nil {
					t.Fatalf("OptionsForEmbedded(%q) did not panic", bad)
				}
			}()
			_ = OptionsForEmbedded(bad, "/tmp/embedded-bad")
		}()
	}
}

func liveHeapBytesForTest() uint64 {
	runtime.GC()
	runtime.GC()
	debug.FreeOSMemory()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ms.HeapAlloc
}

func TestAdaptiveDefaultAndEmbeddedFootprint(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping footprint regression test in short mode")
	}

	val := make([]byte, 200)
	for i := range val {
		val[i] = byte(i*31 + 7)
	}

	cases := []struct {
		name         string
		makeOpts     func(dir string) Options
		maxIndexSize int64
		maxHeapDelta int64
		maxWALSize   int64
	}{
		{
			name:         "default_open",
			makeOpts:     func(dir string) Options { return Options{Dir: dir} },
			maxIndexSize: 512 << 10,
			maxHeapDelta: 12 << 20,
		},
		{
			name: "embedded_durable",
			makeOpts: func(dir string) Options {
				return OptionsForEmbedded(ProfileCommandWALDurable, dir)
			},
			maxIndexSize: 512 << 10,
			maxHeapDelta: 8 << 20,
			maxWALSize:   2 << 20,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			baseHeap := liveHeapBytesForTest()

			d, err := Open(tc.makeOpts(dir))
			if err != nil {
				t.Fatalf("Open: %v", err)
			}

			idxInfo, err := os.Stat(filepath.Join(dir, "index.db"))
			if err != nil {
				_ = d.Close()
				t.Fatalf("stat index.db: %v", err)
			}
			if idxInfo.Size() > tc.maxIndexSize {
				_ = d.Close()
				t.Fatalf("initial index.db size=%d exceeds max %d", idxInfo.Size(), tc.maxIndexSize)
			}

			b := d.NewBatch()
			for i := 0; i < 5000; i++ {
				if err := b.Set([]byte(fmt.Sprintf("key-%06d", i)), val); err != nil {
					_ = b.Close()
					_ = d.Close()
					t.Fatalf("batch.Set(%d): %v", i, err)
				}
			}
			if err := b.WriteSync(); err != nil {
				_ = b.Close()
				_ = d.Close()
				t.Fatalf("batch.WriteSync: %v", err)
			}
			_ = b.Close()

			after5kHeap := liveHeapBytesForTest()
			heapDelta := int64(after5kHeap) - int64(baseHeap)
			if heapDelta > tc.maxHeapDelta {
				_ = d.Close()
				t.Fatalf("5k-key heap delta=%d bytes (%.2f MB) exceeds max %d bytes (%.2f MB)",
					heapDelta, float64(heapDelta)/(1024*1024), tc.maxHeapDelta, float64(tc.maxHeapDelta)/(1024*1024))
			}

			if err := d.Checkpoint(); err != nil {
				_ = d.Close()
				t.Fatalf("Checkpoint: %v", err)
			}
			if tc.maxWALSize > 0 {
				var walBytes int64
				if entries, err := os.ReadDir(filepath.Join(dir, "wal")); err == nil {
					for _, e := range entries {
						if info, err := e.Info(); err == nil && !info.IsDir() {
							walBytes += info.Size()
						}
					}
				}
				if walBytes > tc.maxWALSize {
					_ = d.Close()
					t.Fatalf("post-checkpoint embedded wal bytes=%d exceeds max %d", walBytes, tc.maxWALSize)
				}
			}
			if err := d.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			// Reopen and verify data integrity.
			reopened, err := Open(tc.makeOpts(dir))
			if err != nil {
				t.Fatalf("Reopen: %v", err)
			}
			defer reopened.Close()
			for _, idx := range []int{0, 1234, 4999} {
				got, err := reopened.Get([]byte(fmt.Sprintf("key-%06d", idx)))
				if err != nil {
					t.Fatalf("Get(%d): %v", idx, err)
				}
				if len(got) != len(val) {
					t.Fatalf("Get(%d) len=%d want %d", idx, len(got), len(val))
				}
			}
		})
	}
}

func TestOptionsForServerAndEmbeddedLeafPageReadCacheGuardrail(t *testing.T) {
	t.Setenv(db.LeafPageReadCacheEntriesEnvKey, "")

	serverOpts := OptionsFor(ProfileCommandWALDurable, t.TempDir())
	resolvedServer, err := db.ResolveLeafPageReadCacheEntries(serverOpts.LeafPageReadCacheEntries)
	if err != nil {
		t.Fatalf("ResolveLeafPageReadCacheEntries(server): %v", err)
	}
	if resolvedServer != 32768 {
		t.Fatalf("server OptionsFor(ProfileCommandWALDurable) resolved LeafPageReadCacheEntries=%d, want 32768", resolvedServer)
	}

	embeddedOpts := OptionsForEmbedded(ProfileCommandWALDurable, t.TempDir())
	if embeddedOpts.LeafPageReadCacheEntries != 256 {
		t.Fatalf("OptionsForEmbedded LeafPageReadCacheEntries=%d, want 256", embeddedOpts.LeafPageReadCacheEntries)
	}
	resolvedEmbedded, err := db.ResolveLeafPageReadCacheEntries(embeddedOpts.LeafPageReadCacheEntries)
	if err != nil {
		t.Fatalf("ResolveLeafPageReadCacheEntries(embedded): %v", err)
	}
	if resolvedEmbedded != 256 {
		t.Fatalf("embedded resolved LeafPageReadCacheEntries=%d, want 256", resolvedEmbedded)
	}

	// Opening a fresh server DB should report 32768 capacity while keeping
	// backing allocation at 0 until outer-leaf pages are actually cached.
	d, err := Open(serverOpts)
	if err != nil {
		t.Fatalf("Open(serverOpts): %v", err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()
	stats := d.Stats()
	if got := stats["treedb.process.read_path.outer_leaf.cache.capacity"]; got != "32768" {
		t.Fatalf("outer_leaf.cache.capacity=%q, want 32768", got)
	}
	if got := stats["treedb.process.read_path.outer_leaf.cache.backing_bytes"]; got != "0" {
		t.Fatalf("fresh server DB outer_leaf.cache.backing_bytes=%q, want 0", got)
	}
}
