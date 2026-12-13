package db

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

func TestRemoveCoveredCommandWALSegmentsParallelMultiSegmentAndPartialError(t *testing.T) {
	t.Run("all_succeed", func(t *testing.T) {
		dir := t.TempDir()
		registry := rootpublication.NewIdentityPinRegistry()
		const n = 6
		decisions := make([]commandWALSegmentCleanupDecision, n)
		for i := 0; i < n; i++ {
			p := filepath.Join(dir, fmt.Sprintf("commit-l0-%06d.log", i+1))
			if err := os.WriteFile(p, []byte("closed-segment"), 0o600); err != nil {
				t.Fatalf("write %s: %v", p, err)
			}
			f, err := os.Open(p)
			if err != nil {
				t.Fatalf("open %s: %v", p, err)
			}
			id, err := rootpublication.StableIdentityFromFile(f)
			if err != nil {
				_ = f.Close()
				t.Fatalf("identity %s: %v", p, err)
			}
			decisions[i] = commandWALSegmentCleanupDecision{
				Path:     p,
				Covered:  true,
				file:     f,
				identity: id,
			}
		}

		got, err := removeCoveredCommandWALSegmentsWithRegistry(decisions, registry)
		if err != nil {
			t.Fatalf("removeCoveredCommandWALSegmentsWithRegistry: %v", err)
		}
		for i, d := range got {
			if !d.Removed || d.Error != "" {
				t.Fatalf("decision[%d]: removed=%v err=%q", i, d.Removed, d.Error)
			}
			if _, statErr := os.Stat(d.Path); !os.IsNotExist(statErr) {
				t.Fatalf("expected %s removed, statErr=%v", d.Path, statErr)
			}
		}
	})

	t.Run("partial_unlink_error", func(t *testing.T) {
		dir := t.TempDir()
		registry := rootpublication.NewIdentityPinRegistry()
		const n = 4
		decisions := make([]commandWALSegmentCleanupDecision, n)
		failPath := filepath.Join(dir, "commit-l0-000002.log")
		for i := 0; i < n; i++ {
			p := filepath.Join(dir, fmt.Sprintf("commit-l0-%06d.log", i+1))
			if err := os.WriteFile(p, []byte("closed-segment"), 0o600); err != nil {
				t.Fatalf("write %s: %v", p, err)
			}
			f, err := os.Open(p)
			if err != nil {
				t.Fatalf("open %s: %v", p, err)
			}
			id, err := rootpublication.StableIdentityFromFile(f)
			if err != nil {
				_ = f.Close()
				t.Fatalf("identity %s: %v", p, err)
			}
			decisions[i] = commandWALSegmentCleanupDecision{
				Path:     p,
				Covered:  true,
				file:     f,
				identity: id,
			}
		}

		origRemove := commandWALSegmentRemoveFn
		injected := errors.New("injected unlink failure")
		var calls atomic.Int32
		commandWALSegmentRemoveFn = func(path string) error {
			calls.Add(1)
			if path == failPath {
				return injected
			}
			return os.Remove(path)
		}
		defer func() { commandWALSegmentRemoveFn = origRemove }()

		got, err := removeCoveredCommandWALSegmentsWithRegistry(decisions, registry)
		if !errors.Is(err, injected) {
			t.Fatalf("expected injected error, got %v", err)
		}
		if calls.Load() < n {
			t.Fatalf("expected at least %d remove attempts, got %d", n, calls.Load())
		}
		for i, d := range got {
			if d.Path == failPath {
				if d.Removed || d.Error == "" {
					t.Fatalf("failed decision[%d]: expected Removed=false and non-empty Error, got %+v", i, d)
				}
				if _, statErr := os.Stat(d.Path); statErr != nil {
					t.Fatalf("expected failed file %s to remain, statErr=%v", d.Path, statErr)
				}
			} else {
				if !d.Removed || d.Error != "" {
					t.Fatalf("succeeded decision[%d]: expected Removed=true and empty Error, got %+v", i, d)
				}
			}
		}
	})
}
