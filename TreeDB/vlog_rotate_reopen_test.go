package treedb

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"
)

// TestCommandWALDurableDeferredRotationReopen verifies that value-log segment
// rotations under command_wal_durable (ExternalCommandWAL + strict sync)
// preserve full pointer durability across intervening synchronous writes,
// Checkpoint(), Close(), and public Reopen().
func TestCommandWALDurableDeferredRotationReopen(t *testing.T) {
	dir := t.TempDir()
	opts := OptionsFor(ProfileCommandWALDurable, dir)
	opts.ValueLog.PointerThreshold = 64
	opts.FlushThreshold = 32 << 10

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	const totalKeys = 180
	expected := make(map[string][]byte, totalKeys+8)
	for i := 0; i < totalKeys; i++ {
		key := fmt.Sprintf("rot-key-%05d", i)
		val := bytes.Repeat([]byte{byte('a' + (i % 26))}, 1024)
		copy(val, fmt.Sprintf("val-%05d-", i))
		if err := db.Set([]byte(key), val); err != nil {
			_ = db.Close()
			t.Fatalf("Set(%s): %v", key, err)
		}
		expected[key] = val
		if i == 59 || i == 119 {
			if err := db.cached.RotateActiveValueLogSegments(); err != nil {
				_ = db.Close()
				t.Fatalf("RotateActiveValueLogSegments(i=%d): %v", i, err)
			}
		}
	}

	// Rotate again, then perform intervening synchronous writes on the new active
	// segment (clearing active-writer dirty/sync flags before Checkpoint).
	if err := db.cached.RotateActiveValueLogSegments(); err != nil {
		_ = db.Close()
		t.Fatalf("RotateActiveValueLogSegments: %v", err)
	}
	for i := 0; i < 4; i++ {
		key := fmt.Sprintf("sync-after-rot-%02d", i)
		val := bytes.Repeat([]byte{byte('A' + i)}, 1024)
		if err := db.SetSync([]byte(key), val); err != nil {
			_ = db.Close()
			t.Fatalf("SetSync(%s): %v", key, err)
		}
		expected[key] = val
	}

	if err := db.Checkpoint(); err != nil {
		_ = db.Close()
		t.Fatalf("Checkpoint: %v", err)
	}

	// Verify multiple value-log segments were actually created (rotations occurred).
	vlogMatches, err := filepath.Glob(filepath.Join(dir, "maindb", "value_vlog", "value-*.log"))
	if err != nil {
		_ = db.Close()
		t.Fatalf("Glob value_vlog: %v", err)
	}
	if len(vlogMatches) < 2 {
		altMatches, _ := filepath.Glob(filepath.Join(dir, "value_vlog", "value-*.log"))
		vlogMatches = append(vlogMatches, altMatches...)
	}
	if len(vlogMatches) < 2 {
		_ = db.Close()
		t.Fatalf("expected >=2 value-log segments to prove rotation occurred, found %d (%v)", len(vlogMatches), vlogMatches)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and verify every key/value across all rotated segments.
	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}

	for key, want := range expected {
		got, err := reopened.Get([]byte(key))
		if err != nil {
			_ = reopened.Close()
			t.Fatalf("Get(%s) after reopen: %v", key, err)
		}
		if !bytes.Equal(got, want) {
			_ = reopened.Close()
			t.Fatalf("Get(%s) mismatch after reopen: got len=%d want len=%d", key, len(got), len(want))
		}
	}

	// Verify pre-checkpoint durable writes across another rotation also recover
	// cleanly after Close + Reopen without an explicit Checkpoint().
	for i := 0; i < 32; i++ {
		key := fmt.Sprintf("post-reopen-rot-%04d", i)
		val := bytes.Repeat([]byte{byte('0' + (i % 10))}, 1536)
		if err := reopened.SetSync([]byte(key), val); err != nil {
			_ = reopened.Close()
			t.Fatalf("SetSync(%s): %v", key, err)
		}
		expected[key] = val
		if i == 15 {
			if err := reopened.cached.RotateActiveValueLogSegments(); err != nil {
				_ = reopened.Close()
				t.Fatalf("second RotateActiveValueLogSegments: %v", err)
			}
		}
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	reopened2, err := Open(opts)
	if err != nil {
		t.Fatalf("second Reopen: %v", err)
	}
	defer func() { _ = reopened2.Close() }()
	for key, want := range expected {
		got, err := reopened2.Get([]byte(key))
		if err != nil {
			t.Fatalf("Get(%s) after second reopen: %v", key, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%s) mismatch after second reopen: got len=%d want len=%d", key, len(got), len(want))
		}
	}
}
