package caching

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/snissn/compress/zstd"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/dictdb"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
)

func TestCOWStagedDictFramePublicationRecovery(t *testing.T) {
	makeVal := func(i int) []byte {
		return []byte(fmt.Sprintf(
			"cow-staged-dict-recovery-pattern-0123456789abcdef|record-%04d|cow-staged-dict-recovery-pattern-0123456789abcdef|payload-%04d",
			i, i,
		))
	}
	samples := make([][]byte, 16)
	for i := range samples {
		samples[i] = makeVal(i)
	}
	dictBytes, err := zstd.BuildDict(zstd.BuildDictOptions{
		ID:       73,
		Contents: samples,
		History:  append([]byte(nil), samples[0]...),
		Offsets:  [3]int{1, 4, 8},
		Level:    zstd.SpeedFastest,
	})
	if err != nil {
		t.Fatalf("BuildDict: %v", err)
	}

	t.Run("committed-checkpoint-reopen", func(t *testing.T) {
		dir := t.TempDir()
		backend, err := backenddb.Open(backenddb.Options{
			Dir:        dir,
			ChunkSize:  64 << 10,
			Durability: backenddb.DurabilityDurable,
		})
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		cached, err := Open(dir, backend, Options{
			FlushThreshold:           4 << 20,
			ValueLogCompression:      uint8(vlogCompressionDict),
			ValueLogPointerThreshold: 64,
		})
		if err != nil {
			_ = backend.Close()
			t.Fatalf("open caching: %v", err)
		}

		store := dictdb.New(backend)
		cached.SetDictStore(store)

		// Stage a bootstrap dictionary while dictCurrentCached == 0.
		dictID, err := store.StagePublishDict(context.Background(), dictBytes, 8, "single_value", true, nil)
		if err != nil {
			_ = cached.Close()
			t.Fatalf("StagePublishDict: %v", err)
		}
		cached.storeStagedBootstrapDict(dictID, 8, dictBytes)
		if cached.dictCurrentCached.Load() != 0 {
			_ = cached.Close()
			t.Fatalf("expected dictCurrentCached == 0 before checkpoint, got %d", cached.dictCurrentCached.Load())
		}

		// Exercise the native COW staged-dict frame append path: write persistent
		// value-log frames referencing the staged dict before root commit, then
		// store their pointers and commit atomically via Checkpoint().
		const count = 16
		records := make([]valuelog.Record, count)
		for i := 0; i < count; i++ {
			records[i] = valuelog.Record{RID: uint64(i + 1), Value: makeVal(i)}
		}
		appender := &cachingValueLogAppender{db: cached}
		cached.nativeBuildUseStagedDict.Store(true)
		ptrs, err := appender.appendRecordsToLane(&cached.lanes[0], records)
		cached.nativeBuildUseStagedDict.Store(false)
		if err != nil {
			_ = cached.Close()
			t.Fatalf("appendRecordsToLane(staged dict): %v", err)
		}
		if len(ptrs) != count {
			_ = cached.Close()
			t.Fatalf("ptrs len=%d want %d", len(ptrs), count)
		}

		b := backend.NewBatch().(*backenddb.Batch)
		for i := 0; i < count; i++ {
			if err := b.SetPointer([]byte(fmt.Sprintf("k/%04d", i)), ptrs[i]); err != nil {
				_ = b.Close()
				_ = cached.Close()
				t.Fatalf("SetPointer(%d): %v", i, err)
			}
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			_ = cached.Close()
			t.Fatalf("WriteSync: %v", err)
		}
		_ = b.Close()

		if err := cached.Checkpoint(); err != nil {
			_ = cached.Close()
			t.Fatalf("Checkpoint: %v", err)
		}
		if store.HasStagedOps() {
			_ = cached.Close()
			t.Fatal("expected HasStagedOps=false after Checkpoint")
		}
		if err := cached.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// Reopen fresh and verify both the published dictionary and every value
		// stored via the staged-dict value-log frame read back identically.
		var rstore *dictdb.Store
		reopened, err := backenddb.Open(backenddb.Options{
			Dir:        dir,
			ChunkSize:  64 << 10,
			Durability: backenddb.DurabilityDurable,
			ValueLog: backenddb.ValueLogOptions{
				DictLookup: func(id uint64) ([]byte, error) {
					if rstore == nil {
						return nil, valuelog.ErrMissingDict
					}
					return rstore.GetDictBytes(context.Background(), id)
				},
			},
		})
		if err != nil {
			t.Fatalf("reopen backend: %v", err)
		}
		defer reopened.Close()

		rstore = dictdb.New(reopened)
		gotDict, err := rstore.GetDictBytes(context.Background(), dictID)
		if err != nil || !bytes.Equal(gotDict, dictBytes) {
			t.Fatalf("reopened GetDictBytes(%d): err=%v len=%d want %d", dictID, err, len(gotDict), len(dictBytes))
		}
		for i := 0; i < count; i++ {
			got, err := reopened.Get([]byte(fmt.Sprintf("k/%04d", i)))
			if err != nil {
				t.Fatalf("reopened Get(%d): %v", i, err)
			}
			if !bytes.Equal(got, makeVal(i)) {
				t.Fatalf("reopened value %d mismatch: got %q want %q", i, got, makeVal(i))
			}
		}
	})

	t.Run("interrupted-before-publish-reopen", func(t *testing.T) {
		dir := t.TempDir()
		backend, err := backenddb.Open(backenddb.Options{
			Dir:        dir,
			ChunkSize:  64 << 10,
			Durability: backenddb.DurabilityDurable,
		})
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		cached, err := Open(dir, backend, Options{
			FlushThreshold:           4 << 20,
			ValueLogCompression:      uint8(vlogCompressionDict),
			ValueLogPointerThreshold: 64,
		})
		if err != nil {
			_ = backend.Close()
			t.Fatalf("open caching: %v", err)
		}

		store := dictdb.New(backend)
		cached.SetDictStore(store)

		// Commit a baseline durable key before staging the bootstrap dict.
		if err := cached.Set([]byte("baseline/k1"), []byte("baseline-value-intact")); err != nil {
			_ = cached.Close()
			t.Fatalf("Set baseline: %v", err)
		}
		if err := cached.Checkpoint(); err != nil {
			_ = cached.Close()
			t.Fatalf("baseline Checkpoint: %v", err)
		}

		// Stage a bootstrap dictionary and write unreferenced value-log frames
		// referencing stagedID, then simulate a crash BEFORE root publication.
		stagedID, err := store.StagePublishDict(context.Background(), dictBytes, 8, "single_value", true, nil)
		if err != nil {
			_ = cached.Close()
			t.Fatalf("StagePublishDict: %v", err)
		}
		cached.storeStagedBootstrapDict(stagedID, 8, dictBytes)

		records := []valuelog.Record{
			{RID: 1001, Value: makeVal(101)},
			{RID: 1002, Value: makeVal(102)},
		}
		appender := &cachingValueLogAppender{db: cached}
		cached.nativeBuildUseStagedDict.Store(true)
		if _, err := appender.appendRecordsToLane(&cached.lanes[0], records); err != nil {
			cached.nativeBuildUseStagedDict.Store(false)
			_ = cached.Close()
			t.Fatalf("appendRecordsToLane(interrupted): %v", err)
		}
		cached.nativeBuildUseStagedDict.Store(false)

		// Flush the value-log lane to disk without publishing roots so the
		// crash-copy genuinely contains the unreferenced staged-dict frames.
		cached.lanes[0].vlogMu.Lock()
		flushErr := cached.lanes[0].vlog.Flush()
		cached.lanes[0].vlogMu.Unlock()
		if flushErr != nil {
			_ = cached.Close()
			t.Fatalf("flush value-log lane: %v", flushErr)
		}

		// Crash-copy the live DB directory before any root commit publishes
		// stagedID or references the pre-written value-log frames.
		crashDir := t.TempDir()
		copyDirForCrashReopenTest(t, dir, crashDir)

		if err := cached.Close(); err != nil {
			t.Fatalf("Close original: %v", err)
		}

		// Reopen the crash-copy: baseline data must be intact and the
		// uncommitted staged dictionary must NOT be published or cause errors.
		reopened, err := backenddb.Open(backenddb.Options{
			Dir:        crashDir,
			ChunkSize:  64 << 10,
			Durability: backenddb.DurabilityDurable,
		})
		if err != nil {
			t.Fatalf("reopen crashDir: %v", err)
		}
		defer reopened.Close()

		got, err := reopened.Get([]byte("baseline/k1"))
		if err != nil {
			t.Fatalf("reopened Get(baseline/k1): %v", err)
		}
		if !bytes.Equal(got, []byte("baseline-value-intact")) {
			t.Fatalf("baseline mismatch: got %q", got)
		}
		rstore := dictdb.New(reopened)
		cur, err := rstore.GetCurrentForClass(context.Background(), "single_value")
		if err != nil {
			t.Fatalf("GetCurrentForClass after crash reopen: %v", err)
		}
		if cur == stagedID {
			t.Fatalf("uncommitted staged dict %d unexpectedly published after interrupted crash", stagedID)
		}
	})
}
