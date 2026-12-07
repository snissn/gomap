package db

import (
	"bytes"
	"encoding/binary"
	"strconv"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
)

func commandWALFileSyncCalls(t *testing.T, d *DB) uint64 {
	t.Helper()
	raw := d.Stats()["treedb.command_wal.file_sync.calls_total"]
	if raw == "" {
		return 0
	}
	n, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		t.Fatalf("parse treedb.command_wal.file_sync.calls_total=%q: %v", raw, err)
	}
	return n
}

func TestCloseCommandWALCheckpointPrefixSkipsCoveredRotationSyncs(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		Dir:                             dir,
		Durability:                      DurabilityWALOnRelaxed,
		CommandWAL:                      true,
		WALMaxSegmentBytes:              64 << 10,
		FreshRelaxedStandaloneWALStream: true,
		IndexOuterLeavesInValueLog:      true,
		DisableBackgroundPrune:          true,
		ValueLog: ValueLogOptions{
			PointerThreshold: 1 << 20,
		},
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if d != nil {
			_ = d.Close()
		}
	}()

	const numBatches = 16
	const keysPerBatch = 16
	val := bytes.Repeat([]byte("r"), 1024)
	for batchIdx := 0; batchIdx < numBatches; batchIdx++ {
		b := d.NewBatch()
		for i := 0; i < keysPerBatch; i++ {
			var k [8]byte
			binary.BigEndian.PutUint64(k[:], uint64(batchIdx*keysPerBatch+i))
			if err := b.Set(k[:], val); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write batch %d: %v", batchIdx, err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("Close batch %d: %v", batchIdx, err)
		}
	}

	// Verify multiple rotated WAL segments accumulated in dependency debt before Checkpoint.
	if !d.commandWALDebt.hasPhysicalDependenciesThrough(d.CommandWALNextLSN() - 1) {
		t.Fatalf("expected rotated WAL segments in commandWALDebt before Checkpoint")
	}

	syncsBefore := commandWALFileSyncCalls(t, d)
	if err := d.CheckpointAndConvergeCommandWAL(); err != nil {
		t.Fatalf("CheckpointAndConvergeCommandWAL: %v", err)
	}
	syncsAfter := commandWALFileSyncCalls(t, d)
	if syncsAfter != syncsBefore {
		t.Fatalf("expected covered relaxed Checkpoint to skip WAL file syncs on superseded segments: before=%d after=%d", syncsBefore, syncsAfter)
	}

	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	d = nil

	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer reopened.Close()
	for idx := 0; idx < numBatches*keysPerBatch; idx++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(idx))
		got, err := reopened.Get(k[:])
		if err != nil {
			t.Fatalf("Get(%d): %v", idx, err)
		}
		if !bytes.Equal(got, val) {
			t.Fatalf("Get(%d) mismatch", idx)
		}
	}
}

func TestCloseCommandWALCheckpointPrefixStillSyncsUnderDurabilityCut(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		Dir:                             dir,
		Durability:                      DurabilityWALOnRelaxed,
		CommandWAL:                      true,
		WALMaxSegmentBytes:              64 << 10,
		FreshRelaxedStandaloneWALStream: true,
		IndexOuterLeavesInValueLog:      true,
		DisableBackgroundPrune:          true,
		ValueLog: ValueLogOptions{
			PointerThreshold: 1 << 20,
		},
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer d.Close()

	val := bytes.Repeat([]byte("c"), 1024)
	for batchIdx := 0; batchIdx < 12; batchIdx++ {
		b := d.NewBatch()
		for i := 0; i < 16; i++ {
			var k [8]byte
			binary.BigEndian.PutUint64(k[:], uint64(batchIdx*16+i))
			if err := b.Set(k[:], val); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("Close batch: %v", err)
		}
	}

	var beforeSyncs int
	restore := durabilitycut.Install(func(event durabilitycut.Event) error {
		if event.Resource == durabilitycut.ResourceCommandWAL && event.Point == durabilitycut.BeforeDependencyFileSync {
			beforeSyncs++
		}
		return nil
	})
	defer restore()

	unlock := d.lockCommandWALRawPublish()
	_, _, err = d.closeCommandWALCheckpointPrefixWithDurableApplied(commitlog.SealedRotationDebt{}, d.CommandWALNextLSN()-1)
	unlock()
	if err != nil {
		t.Fatalf("closeCommandWALCheckpointPrefixWithDurableApplied: %v", err)
	}
	if beforeSyncs == 0 {
		t.Fatalf("expected durabilitycut mode to preserve rotated WAL dependency file syncs, got 0")
	}
}
