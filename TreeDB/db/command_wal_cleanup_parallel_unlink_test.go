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

	t.Run("mixed_error_preserves_recovery_required", func(t *testing.T) {
		dir := t.TempDir()
		registry := rootpublication.NewIdentityPinRegistry()
		p1 := filepath.Join(dir, "commit-l0-000001.log")
		p2 := filepath.Join(dir, "commit-l0-000002.log")
		for _, p := range []string{p1, p2} {
			if err := os.WriteFile(p, []byte("closed-segment"), 0o600); err != nil {
				t.Fatalf("write %s: %v", p, err)
			}
		}
		f1, err := os.Open(p1)
		if err != nil {
			t.Fatalf("open %s: %v", p1, err)
		}
		id1, err := rootpublication.StableIdentityFromFile(f1)
		if err != nil {
			_ = f1.Close()
			t.Fatalf("identity %s: %v", p1, err)
		}
		f2, err := os.Open(p2)
		if err != nil {
			_ = f1.Close()
			t.Fatalf("open %s: %v", p2, err)
		}
		id2, err := rootpublication.StableIdentityFromFile(f2)
		if err != nil {
			_ = f1.Close()
			_ = f2.Close()
			t.Fatalf("identity %s: %v", p2, err)
		}

		decisions := []commandWALSegmentCleanupDecision{
			{Path: p1, Covered: true, file: f1, identity: id1},
			{Path: p2, Covered: true, file: f2, identity: id2},
		}

		origRemove := commandWALSegmentRemoveFn
		unlinkErr := errors.New("injected permission error")
		commandWALSegmentRemoveFn = func(path string) error {
			if path == p1 {
				return unlinkErr
			}
			return errors.Join(ErrRecoveryRequired, errors.New("injected recovery error"))
		}
		defer func() { commandWALSegmentRemoveFn = origRemove }()

		got, err := removeCoveredCommandWALSegmentsWithRegistry(decisions, registry)
		if !errors.Is(err, unlinkErr) {
			t.Fatalf("expected first error %v, got %v", unlinkErr, err)
		}
		if !errors.Is(err, ErrRecoveryRequired) {
			t.Fatalf("expected ErrRecoveryRequired preserved in %v", err)
		}
		for i, d := range got {
			if d.Removed || d.Error == "" {
				t.Fatalf("decision[%d]: expected Removed=false and non-empty Error, got %+v", i, d)
			}
		}
	})
}
