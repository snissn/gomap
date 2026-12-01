//go:build unix || windows

package collections

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/lockfile"
)

func TestCopyDirTreeForCrashTestSkipsActiveJournalOwnerLock(t *testing.T) {
	src := t.TempDir()
	walDir := filepath.Join(src, "wal")
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		t.Fatalf("mkdir wal: %v", err)
	}

	rootLock, err := lockfile.Acquire(filepath.Join(src, "LOCK"))
	if err != nil {
		t.Fatalf("acquire root LOCK: %v", err)
	}
	defer func() { _ = rootLock.Close() }()

	journalLock, err := lockfile.Acquire(filepath.Join(walDir, "command-wal-journal-owner.lock"))
	if err != nil {
		t.Fatalf("acquire command-wal-journal-owner.lock: %v", err)
	}
	defer func() { _ = journalLock.Close() }()

	dataPath := filepath.Join(walDir, "commit-000001.log")
	want := []byte("durable-command-wal-segment")
	if err := os.WriteFile(dataPath, want, 0o644); err != nil {
		t.Fatalf("write data file: %v", err)
	}

	dst := t.TempDir()
	copyDirTreeForCrashTest(t, src, dst)

	got, err := os.ReadFile(filepath.Join(dst, "wal", "commit-000001.log"))
	if err != nil {
		t.Fatalf("read copied WAL file: %v", err)
	}
	if string(got) != string(want) {
		t.Fatalf("copied WAL content=%q want %q", got, want)
	}
	for _, omitted := range []string{
		filepath.Join(dst, "LOCK"),
		filepath.Join(dst, "wal", "command-wal-journal-owner.lock"),
	} {
		if _, err := os.Stat(omitted); !os.IsNotExist(err) {
			t.Fatalf("expected lockfile %s to be skipped, stat err=%v", omitted, err)
		}
	}
}
