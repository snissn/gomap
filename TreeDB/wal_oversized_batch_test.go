package treedb_test

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
)

func copyDirForCrashReplay(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.Walk(src, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		// A crash drops process ownership, not WAL data. Windows also
		// prevents reading the held byte range from another file handle.
		if strings.EqualFold(rel, "LOCK") || strings.EqualFold(rel, "INIT.LOCK") ||
			strings.EqualFold(rel, filepath.Join("wal", "command-wal-journal-owner.lock")) {
			return nil
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, info.Mode())
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		defer func() { _ = in.Close() }()
		out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, info.Mode())
		if err != nil {
			return err
		}
		if _, err := io.Copy(out, in); err != nil {
			_ = out.Close()
			return err
		}
		return out.Close()
	})
	if err != nil {
		t.Fatalf("copyDirForCrashReplay: %v", err)
	}
}

func countWALSegments(t *testing.T, root string) int {
	t.Helper()
	count := 0
	_ = filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return nil
		}
		name := info.Name()
		if strings.HasPrefix(name, "commit-") && strings.HasSuffix(name, ".log") {
			count++
		}
		return nil
	})
	return count
}

func testOversizedBatchWALReopen(t *testing.T, opts treedb.Options) {
	t.Helper()
	opts.BackgroundCheckpointInterval = -1
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = db.Close()
		}
	}()

	// Write a small initial batch so the active segment is non-empty.
	b0 := db.NewBatch()
	if err := b0.Set([]byte("seed-key"), []byte("seed-val")); err != nil {
		t.Fatalf("seed Set: %v", err)
	}
	if err := b0.WriteSync(); err != nil {
		t.Fatalf("seed WriteSync: %v", err)
	}
	_ = b0.Close()

	// Write a single >2 MiB inline batch (exceeds WALMaxSegmentBytes: 1 MiB).
	const numKeys = 6000
	val := bytes.Repeat([]byte("x"), 400) // 6000 * 400 = 2.4 MiB inline WAL batch
	b := db.NewBatch()
	for i := 0; i < numKeys; i++ {
		key := []byte(fmt.Sprintf("big-key-%04d", i))
		if err := b.Set(key, val); err != nil {
			t.Fatalf("Set %d: %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("oversized Batch.WriteSync: %v", err)
	}
	_ = b.Close()

	// Write one more small batch after the oversized batch to verify immediate post-rotation.
	b2 := db.NewBatch()
	if err := b2.Set([]byte("after-key"), []byte("after-val")); err != nil {
		t.Fatalf("after Set: %v", err)
	}
	if err := b2.WriteSync(); err != nil {
		t.Fatalf("after WriteSync: %v", err)
	}
	_ = b2.Close()

	if segs := countWALSegments(t, opts.Dir); segs < 3 {
		t.Fatalf("expected >=3 WAL segments (seed, oversized, after), got %d", segs)
	}

	// Snapshot the uncheckpointed directory to exercise real WAL replay on reopen.
	crashDir := t.TempDir()
	copyDirForCrashReplay(t, opts.Dir, crashDir)

	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closed = true

	verifyReopen := func(label, dir string) {
		t.Helper()
		reopenOpts := opts
		reopenOpts.Dir = dir
		db2, err := treedb.Open(reopenOpts)
		if err != nil {
			t.Fatalf("%s Reopen: %v", label, err)
		}
		defer func() { _ = db2.Close() }()

		if got, err := db2.Get([]byte("seed-key")); err != nil || string(got) != "seed-val" {
			t.Fatalf("%s seed-key got=%q err=%v", label, got, err)
		}
		for i := 0; i < numKeys; i++ {
			key := []byte(fmt.Sprintf("big-key-%04d", i))
			got, err := db2.Get(key)
			if err != nil {
				t.Fatalf("%s Get %s: %v", label, key, err)
			}
			if !bytes.Equal(got, val) {
				t.Fatalf("%s Get %s value mismatch: len=%d want=%d", label, key, len(got), len(val))
			}
		}
		if got, err := db2.Get([]byte("after-key")); err != nil || string(got) != "after-val" {
			t.Fatalf("%s after-key got=%q err=%v", label, got, err)
		}
	}

	verifyReopen("clean-close", opts.Dir)
	verifyReopen("crash-replay", crashDir)
}

func TestWALMaxSegmentBytesOversizedBatchReopen(t *testing.T) {
	t.Run("Default", func(t *testing.T) {
		opts := treedb.Options{
			Dir:                t.TempDir(),
			WALMaxSegmentBytes: 1 << 20,
		}
		testOversizedBatchWALReopen(t, opts)
	})
	t.Run("CommandWALDurable", func(t *testing.T) {
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
		opts.WALMaxSegmentBytes = 1 << 20
		testOversizedBatchWALReopen(t, opts)
	})
}
