package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestM3DirectoryBytesToleratesConcurrentChildRemoval(t *testing.T) {
	missingRoot := filepath.Join(t.TempDir(), "does-not-exist")
	if _, err := m3DirectoryBytes(missingRoot); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("m3DirectoryBytes(%q) error = %v, want os.ErrNotExist", missingRoot, err)
	}

	root := t.TempDir()
	stablePayload := make([]byte, 256)
	if err := os.WriteFile(filepath.Join(root, "stable.bin"), stablePayload, 0644); err != nil {
		t.Fatalf("write stable file: %v", err)
	}
	subDir := filepath.Join(root, "assets")
	if err := os.MkdirAll(subDir, 0755); err != nil {
		t.Fatalf("mkdir assets: %v", err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup

	// Churn temporary files (create -> rename -> remove) to trigger ENOENT on
	// entry.Info() while filepath.WalkDir is iterating.
	for worker := 0; worker < 2; worker++ {
		workerID := worker
		wg.Add(1)
		go func() {
			defer wg.Done()
			payload := []byte("temp-pack-payload")
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				tmpPath := filepath.Join(subDir, fmt.Sprintf("pack-%d.tmp.%d", workerID, i%16))
				finalPath := filepath.Join(subDir, fmt.Sprintf("pack-%d.bin.%d", workerID, i%16))
				if err := os.WriteFile(tmpPath, payload, 0644); err == nil {
					if err := os.Rename(tmpPath, finalPath); err == nil {
						_ = os.Remove(finalPath)
					} else {
						_ = os.Remove(tmpPath)
					}
				}
			}
		}()
	}

	// Churn a transient child directory to also exercise ENOENT in walkErr
	// when WalkDir descends into a directory removed concurrently.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			tmpDir := filepath.Join(root, fmt.Sprintf("transient-%d", i%8))
			if err := os.Mkdir(tmpDir, 0755); err == nil {
				_ = os.WriteFile(filepath.Join(tmpDir, "child.tmp"), []byte("x"), 0644)
				_ = os.RemoveAll(tmpDir)
			}
		}
	}()

	defer func() {
		close(stop)
		wg.Wait()
	}()

	for i := 0; i < 400; i++ {
		total, err := m3DirectoryBytes(root)
		if err != nil {
			t.Fatalf("iteration %d: m3DirectoryBytes(%q) failed during concurrent child removal: %v", i, root, err)
		}
		if total < int64(len(stablePayload)) {
			t.Fatalf("iteration %d: m3DirectoryBytes(%q) = %d, want >= %d", i, root, total, len(stablePayload))
		}
	}
}
