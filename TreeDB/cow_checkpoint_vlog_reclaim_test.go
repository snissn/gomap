package treedb_test

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
)

func valueLogDirBytes(t *testing.T, dir string) (int64, int) {
	t.Helper()
	vlogDir := filepath.Join(dir, "value_vlog")
	entries, err := os.ReadDir(vlogDir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, 0
		}
		t.Fatalf("readdir %s: %v", vlogDir, err)
	}
	var total int64
	files := 0
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			t.Fatalf("stat %s: %v", entry.Name(), err)
		}
		total += info.Size()
		files++
	}
	return total, files
}

func TestPrivateCOWCheckpointReclaimsDeadValueLogSegmentsAndPreservesReopen(t *testing.T) {
	for _, tc := range []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "command_wal_relaxed", profile: treedb.ProfileCommandWALRelaxed},
		{name: "no_wal_fast", profile: treedb.ProfileNoWALFast},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := treedb.OptionsForSemantic(tc.profile, dir)
			opts.JournalLanes = 1
			opts.ValueLog.PointerThreshold = 1
			opts.ValueLog.Compression = treedb.ValueLogCompressionOff
			opts.ValueLog.Generational.HotSegmentTargetBytes = 256 << 10
			opts.WALMaxSegmentBytes = 256 << 10
			opts.FlushThreshold = 256 << 10

			db, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			activeDB := db
			t.Cleanup(func() {
				if activeDB != nil {
					_ = activeDB.Close()
				}
			})

			const numKeys = 128
			const valSize = 4096
			expected := make([][]byte, numKeys)

			writeRound := func(round byte) {
				b := db.NewBatch()
				for i := 0; i < numKeys; i++ {
					var k [8]byte
					binary.BigEndian.PutUint64(k[:], uint64(i))
					val := bytes.Repeat([]byte{round ^ byte(i)}, valSize)
					binary.BigEndian.PutUint64(val[:8], uint64(i))
					val[8] = round
					expected[i] = val
					if err := b.Set(k[:], val); err != nil {
						t.Fatalf("Set round=%d i=%d: %v", round, i, err)
					}
				}
				if err := b.Write(); err != nil {
					t.Fatalf("Write round=%d: %v", round, err)
				}
				if err := b.Close(); err != nil {
					t.Fatalf("Close batch round=%d: %v", round, err)
				}
			}

			// Round 1: initial write across value-log segments.
			writeRound(1)
			if err := db.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint after round 1: %v", err)
			}
			afterRound1Bytes, afterRound1Files := valueLogDirBytes(t, dir)
			if afterRound1Files == 0 || afterRound1Bytes == 0 {
				t.Fatalf("expected non-empty value_vlog after round 1, got files=%d bytes=%d", afterRound1Files, afterRound1Bytes)
			}

			// Rounds 2..6: overwrite every key so earlier sealed segments become 100% unreferenced.
			for r := byte(2); r <= 6; r++ {
				writeRound(r)
				if err := db.Checkpoint(); err != nil {
					t.Fatalf("Checkpoint after round %d: %v", r, err)
				}
			}
			afterOverwriteBytes, afterOverwriteFiles := valueLogDirBytes(t, dir)

			// 6 rounds x ~520 KiB = ~3.1 MiB raw if nothing were reclaimed.
			// With checkpoint reclamation, unreferenced sealed segments are deleted
			// so footprint stays bounded near ~1-2 segments instead of accumulating all 6.
			if afterOverwriteBytes >= 1500*1024 {
				t.Fatalf("expected checkpoint to reclaim unreferenced value_vlog segments; got files=%d bytes=%d (round1 files=%d bytes=%d)",
					afterOverwriteFiles, afterOverwriteBytes, afterRound1Files, afterRound1Bytes)
			}

			// Verify all live keys before close.
			for i := 0; i < numKeys; i++ {
				var k [8]byte
				binary.BigEndian.PutUint64(k[:], uint64(i))
				got, err := db.Get(k[:])
				if err != nil {
					t.Fatalf("Get before close i=%d: %v", i, err)
				}
				if !bytes.Equal(got, expected[i]) {
					t.Fatalf("Get mismatch before close i=%d", i)
				}
			}

			activeDB = nil
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			// Reopen and verify pointer durability across checkpoint + GC + reopen.
			reopened, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("Reopen: %v", err)
			}
			activeDB = reopened
			defer func() {
				if activeDB != nil {
					activeDB = nil
					if err := reopened.Close(); err != nil {
						t.Errorf("Close reopened: %v", err)
					}
				}
			}()
			for i := 0; i < numKeys; i++ {
				var k [8]byte
				binary.BigEndian.PutUint64(k[:], uint64(i))
				got, err := reopened.Get(k[:])
				if err != nil {
					t.Fatalf("Get after reopen i=%d: %v", i, err)
				}
				if !bytes.Equal(got, expected[i]) {
					t.Fatalf("Get mismatch after reopen i=%d", i)
				}
			}
		})
	}
}

func TestPrivateCOWCheckpointConcurrentWritersPreserveValueLogPointers(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALRelaxed, dir)
	opts.JournalLanes = 1
	opts.ValueLog.PointerThreshold = 1
	opts.ValueLog.Compression = treedb.ValueLogCompressionOff
	opts.ValueLog.Generational.HotSegmentTargetBytes = 128 << 10
	opts.WALMaxSegmentBytes = 128 << 10
	opts.FlushThreshold = 128 << 10

	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	activeDB := db
	t.Cleanup(func() {
		if activeDB != nil {
			_ = activeDB.Close()
		}
	})

	const numKeys = 128
	const valSize = 2048
	var mu sync.Mutex
	expected := make([][]byte, numKeys)

	// Seed initial keys.
	for i := 0; i < numKeys; i++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(i))
		val := bytes.Repeat([]byte{byte(i + 1)}, valSize)
		expected[i] = val
		if err := db.Set(k[:], val); err != nil {
			t.Fatalf("seed Set %d: %v", i, err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("seed Checkpoint: %v", err)
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	errCh := make(chan error, 4)

	// Concurrent writer continuously overwrites keys with large values across rotations.
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer stop.Store(true)
		for round := 1; !stop.Load() && round <= 20; round++ {
			b := db.NewBatch()
			for i := 0; i < numKeys; i++ {
				var k [8]byte
				binary.BigEndian.PutUint64(k[:], uint64(i))
				val := bytes.Repeat([]byte{byte(round*17 + i)}, valSize)
				binary.BigEndian.PutUint64(val[:8], uint64(round))
				if err := b.Set(k[:], val); err != nil {
					_ = b.Close()
					errCh <- err
					return
				}
			}
			if err := b.Write(); err != nil {
				_ = b.Close()
				errCh <- err
				return
			}
			if err := b.Close(); err != nil {
				errCh <- err
				return
			}
			mu.Lock()
			for i := 0; i < numKeys; i++ {
				val := bytes.Repeat([]byte{byte(round*17 + i)}, valSize)
				binary.BigEndian.PutUint64(val[:8], uint64(round))
				expected[i] = val
			}
			mu.Unlock()
		}
		stop.Store(true)
	}()

	// Concurrent checkpointer races Checkpoint() against active writers.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() {
			if err := db.Checkpoint(); err != nil {
				errCh <- err
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent write/checkpoint error: %v", err)
	}

	if err := db.Checkpoint(); err != nil {
		t.Fatalf("final Checkpoint: %v", err)
	}

	// Every key must remain readable before and after reopen (no ErrFileNotFound).
	for i := 0; i < numKeys; i++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(i))
		got, err := db.Get(k[:])
		if err != nil {
			t.Fatalf("Get before close i=%d: %v", i, err)
		}
		if !bytes.Equal(got, expected[i]) {
			t.Fatalf("Get mismatch before close i=%d", i)
		}
	}
	activeDB = nil
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	activeDB = reopened
	for i := 0; i < numKeys; i++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(i))
		got, err := reopened.Get(k[:])
		if err != nil {
			t.Fatalf("Get after reopen i=%d: %v", i, err)
		}
		if !bytes.Equal(got, expected[i]) {
			t.Fatalf("Get mismatch after reopen i=%d", i)
		}
	}
}

func TestPrivateCOWCheckpointPinnedSnapshotDefersValueLogUnlink(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALRelaxed, dir)
	opts.JournalLanes = 1
	opts.ValueLog.PointerThreshold = 1
	opts.ValueLog.Compression = treedb.ValueLogCompressionOff
	opts.ValueLog.Generational.HotSegmentTargetBytes = 128 << 10
	opts.WALMaxSegmentBytes = 128 << 10
	opts.FlushThreshold = 128 << 10

	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	activeDB := db
	t.Cleanup(func() {
		if activeDB != nil {
			_ = activeDB.Close()
		}
	})

	const numKeys = 64
	const valSize = 4096
	writeRound := func(round byte) [][]byte {
		vals := make([][]byte, numKeys)
		b := db.NewBatch()
		for i := 0; i < numKeys; i++ {
			var k [8]byte
			binary.BigEndian.PutUint64(k[:], uint64(i))
			val := bytes.Repeat([]byte{round ^ byte(i)}, valSize)
			vals[i] = val
			if err := b.Set(k[:], val); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		return vals
	}

	round1Vals := writeRound(1)
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 1: %v", err)
	}
	snap := db.AcquireSnapshot()

	var latestVals [][]byte
	for r := byte(2); r <= 5; r++ {
		latestVals = writeRound(r)
		if err := db.Checkpoint(); err != nil {
			_ = snap.Close()
			t.Fatalf("Checkpoint %d: %v", r, err)
		}
	}

	// Snapshot must still read round 1 values cleanly even after multiple checkpoints.
	for i := 0; i < numKeys; i++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(i))
		got, err := snap.Get(k[:])
		if err != nil {
			_ = snap.Close()
			t.Fatalf("snap.Get i=%d: %v", i, err)
		}
		if !bytes.Equal(got, round1Vals[i]) {
			_ = snap.Close()
			t.Fatalf("snap.Get mismatch i=%d", i)
		}
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("snap.Close: %v", err)
	}

	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after snap close: %v", err)
	}
	activeDB = nil
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	activeDB = reopened
	for i := 0; i < numKeys; i++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(i))
		got, err := reopened.Get(k[:])
		if err != nil {
			t.Fatalf("reopened.Get i=%d: %v", i, err)
		}
		if !bytes.Equal(got, latestVals[i]) {
			t.Fatalf("reopened.Get mismatch i=%d", i)
		}
	}
}

func TestPrivateCOWCheckpointNoWALUnlinksRewrittenSegmentsImmediately(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsForSemantic(treedb.ProfileNoWALFast, dir)
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.Compression = treedb.ValueLogCompressionOff
	opts.ValueLog.Generational.HotSegmentTargetBytes = 2 << 20
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1

	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	activeDB := db
	t.Cleanup(func() {
		if activeDB != nil {
			_ = activeDB.Close()
		}
	})

	const numKeys = 2000
	const valSize = 4096
	latest := make([][]byte, numKeys)
	for round := 0; round < 10; round++ {
		b := db.NewBatch()
		for i := 0; i < numKeys; i++ {
			// Leave 10% of round-0 keys untouched so early segments stay mixed
			// live/stale and require ValueLogRewriteOnline + fallback convergence
			// before ValueLogGC can unlink them.
			if round > 0 && i%10 == 0 {
				continue
			}
			var k [8]byte
			binary.BigEndian.PutUint64(k[:], uint64(i))
			v := make([]byte, valSize)
			for off := 0; off < valSize; off += 8 {
				binary.LittleEndian.PutUint64(v[off:], uint64(round*1_000_000+i*1024+off))
			}
			latest[i] = v
			if err := b.Set(k[:], v); err != nil {
				t.Fatalf("Set round=%d i=%d: %v", round, i, err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write round=%d: %v", round, err)
		}
		_ = b.Close()
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint round=%d: %v", round, err)
		}
	}

	// Verify dead/rewritten value-log segments were unlinked immediately during
	// Checkpoint(), BEFORE Close(). Six rounds wrote ~44 MiB of uncompressed
	// values; live data is ~8 MiB.
	vlogDir := filepath.Join(dir, "value_vlog")
	entries, err := os.ReadDir(vlogDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", vlogDir, err)
	}
	var totalBytes int64
	for _, e := range entries {
		info, statErr := e.Info()
		if statErr != nil {
			t.Fatalf("Info(%s): %v", e.Name(), statErr)
		}
		totalBytes += info.Size()
	}
	if totalBytes > 20<<20 {
		t.Fatalf("expected rewritten value_vlog segments to be unlinked before Close(); got %d bytes across %d files", totalBytes, len(entries))
	}

	activeDB = nil
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	activeDB = reopened
	for i := 0; i < numKeys; i++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(i))
		got, err := reopened.Get(k[:])
		if err != nil {
			t.Fatalf("reopened.Get i=%d: %v", i, err)
		}
		if !bytes.Equal(got, latest[i]) {
			t.Fatalf("reopened.Get mismatch i=%d", i)
		}
	}
}
