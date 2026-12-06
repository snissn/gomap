package treedb_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/lockfile"
	"golang.org/x/sys/windows"
)

func TestOversizedWALCrashCopySkipsHeldWindowsOwnerLock(t *testing.T) {
	src, dst := t.TempDir(), t.TempDir()
	walDir := filepath.Join(src, "wal")
	if err := os.Mkdir(walDir, 0o700); err != nil {
		t.Fatal(err)
	}
	ownerPath := filepath.Join(walDir, "command-wal-journal-owner.lock")
	owner, err := lockfile.Acquire(ownerPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := owner.Close(); err != nil {
			t.Error(err)
		}
	})
	if _, err := os.ReadFile(ownerPath); !errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
		t.Fatalf("fixture requires a live unreadable WAL-owner lock, got %v", err)
	}

	files := map[string][]byte{
		"index.db":                             []byte("index bytes"),
		filepath.Join("wal", "commit-0-1.log"): []byte("WAL bytes"),
		filepath.Join("wal", "unrelated.lock"): []byte("ordinary data despite suffix"),
	}
	for name, want := range files {
		if err := os.WriteFile(filepath.Join(src, name), want, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	copyDirForCrashReplay(t, src, dst)
	if _, err := os.Stat(filepath.Join(dst, "wal", filepath.Base(ownerPath))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("WAL-owner lock must not enter the crash image, got %v", err)
	}
	for name, want := range files {
		got, err := os.ReadFile(filepath.Join(dst, name))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("copy %s = %q, %v; want %q", name, got, err, want)
		}
	}
}
