package storagefuzz_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/caching"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/storagefuzz"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
)

type kvConfig struct {
	name               string
	profile            treedb.Profile
	semantic           bool
	memtableMode       string
	compression        treedb.ValueLogCompressionMode
	blockCodec         treedb.ValueLogBlockCodec
	pointerThreshold   int
	forcePointers      bool
	allowOuterLeafZSTD bool
	indexOuterLeaves   bool
	journalLanes       int
	flushThreshold     int64
	memtableShards     int
	maxQueuedMemtables int
	dictTrain          treedb.TrainConfig
	disableAutotune    bool
	dictAdaptiveRatio  float64
}

func (c kvConfig) isCOW() bool {
	return c.semantic || c.memtableMode == "cow_btree"
}

func (c kvConfig) ordinaryWriteDurable() bool {
	return c.profile == treedb.ProfileCommandWALDurable
}

func (c kvConfig) buildOptions(dir string) treedb.Options {
	var opts treedb.Options
	if c.semantic {
		opts = treedb.OptionsForSemantic(c.profile, dir)
		opts.COWMemtableLimits = treedb.DefaultCOWMemtableLimits()
	} else {
		opts = treedb.OptionsFor(c.profile, dir)
	}

	if c.memtableMode != "" {
		opts.MemtableMode = c.memtableMode
	}
	if c.flushThreshold > 0 {
		opts.FlushThreshold = c.flushThreshold
	}
	if c.memtableShards > 0 {
		opts.MemtableShards = c.memtableShards
	}
	if c.maxQueuedMemtables > 0 {
		opts.MaxQueuedMemtables = c.maxQueuedMemtables
	}
	if c.journalLanes > 0 {
		opts.JournalLanes = c.journalLanes
		opts.CommandWALSegmentTargetBytes = 1 << 20
	}

	// Compression & value-log layout configuration.
	opts.ValueLog.Compression = c.compression
	if c.compression == treedb.ValueLogCompressionBlock {
		opts.ValueLog.BlockCodec = c.blockCodec
	}
	if c.pointerThreshold > 0 {
		opts.ValueLog.PointerThreshold = c.pointerThreshold
	}
	opts.ValueLog.ForcePointers = c.forcePointers
	opts.ValueLog.AllowOuterLeafZSTD = c.allowOuterLeafZSTD
	if c.dictTrain.TrainBytes != 0 {
		opts.ValueLog.DictTrain = c.dictTrain
	}
	if c.disableAutotune {
		opts.ValueLog.CompressionAutotune = treedb.AutotuneOptions{Mode: valuelog.AutotuneOff}
	}
	if c.dictAdaptiveRatio != 0 {
		opts.ValueLog.DictAdaptiveRatio = c.dictAdaptiveRatio
	}

	if c.indexOuterLeaves {
		opts.IndexOuterLeavesInValueLog = true
		opts.IndexInternalBaseDelta = false
	}

	return opts
}

func openAndVerifyProfile(t testing.TB, dir string, cfg kvConfig) *treedb.DB {
	t.Helper()
	opts := cfg.buildOptions(dir)
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open(%s): %v", cfg.name, err)
	}
	stats := db.Stats()
	if stats == nil {
		_ = db.Close()
		t.Fatalf("db.Stats() returned nil for %s", cfg.name)
	}
	if got := stats["treedb.profile.resolved"]; got != string(cfg.profile) {
		_ = db.Close()
		t.Fatalf("%s: treedb.profile.resolved=%q want %q", cfg.name, got, string(cfg.profile))
	}
	wantCmdWAL := "true"
	if cfg.profile == treedb.ProfileNoWALFast {
		wantCmdWAL = "false"
	}
	if got := stats["treedb.command_wal.enabled"]; got != wantCmdWAL {
		_ = db.Close()
		t.Fatalf("%s: treedb.command_wal.enabled=%q want %q", cfg.name, got, wantCmdWAL)
	}
	if wantCmdWAL == "true" && cfg.journalLanes > 0 {
		wantLanes := strconv.Itoa(cfg.journalLanes)
		if got := stats["treedb.command_wal.lanes"]; got != wantLanes {
			_ = db.Close()
			t.Fatalf("%s: treedb.command_wal.lanes=%q want %q", cfg.name, got, wantLanes)
		}
	}
	return db
}

type heldSnapshot struct {
	snap  treedb.Snapshot
	model *storagefuzz.Model
}

func verifySnapshot(t testing.TB, hs heldSnapshot, start, end []byte, label string) {
	t.Helper()
	if hs.snap == nil || hs.model == nil {
		return
	}

	// Verify Snapshot.Get returns ErrKeyNotFound on a guaranteed absent key.
	missingKey := []byte("__storagefuzz_absent_sentinel_key__")
	if _, ok := hs.model.Get(missingKey); !ok {
		val, err := hs.snap.Get(missingKey)
		if !errors.Is(err, treedb.ErrKeyNotFound) {
			t.Fatalf("%s: Snapshot.Get(missing) err=%v val=%#v want ErrKeyNotFound", label, err, val)
		}
	}

	// Verify forward Iterator parity.
	wantFwd := hs.model.Range(start, end)
	it, err := hs.snap.Iterator(start, end)
	if err != nil {
		t.Fatalf("%s: Snapshot.Iterator(%q,%q): %v", label, start, end, err)
	}
	var gotFwd []storagefuzz.KV
	for it.Valid() {
		k := append([]byte(nil), it.Key()...)
		v := make([]byte, len(it.Value()))
		copy(v, it.Value())
		gotFwd = append(gotFwd, storagefuzz.KV{Key: k, Value: v})
		it.Next()
	}
	if err := it.Error(); err != nil {
		_ = it.Close()
		t.Fatalf("%s: Snapshot.Iterator error: %v", label, err)
	}
	if err := it.Close(); err != nil {
		t.Fatalf("%s: Snapshot.Iterator close: %v", label, err)
	}
	compareKVSlices(t, label+" fwd", wantFwd, gotFwd)

	// Verify reverse Iterator parity.
	wantRev := hs.model.ReverseRange(start, end)
	rit, err := hs.snap.ReverseIterator(start, end)
	if err != nil {
		t.Fatalf("%s: Snapshot.ReverseIterator(%q,%q): %v", label, start, end, err)
	}
	var gotRev []storagefuzz.KV
	for rit.Valid() {
		k := append([]byte(nil), rit.Key()...)
		v := make([]byte, len(rit.Value()))
		copy(v, rit.Value())
		gotRev = append(gotRev, storagefuzz.KV{Key: k, Value: v})
		rit.Next()
	}
	if err := rit.Error(); err != nil {
		_ = rit.Close()
		t.Fatalf("%s: Snapshot.ReverseIterator error: %v", label, err)
	}
	if err := rit.Close(); err != nil {
		t.Fatalf("%s: Snapshot.ReverseIterator close: %v", label, err)
	}
	compareKVSlices(t, label+" rev", wantRev, gotRev)

	// Spot-check Snapshot.Get on present keys (including any empty-value key).
	checkedEmpty := false
	for i, kv := range wantFwd {
		if i < 4 || len(kv.Value) == 0 {
			got, err := hs.snap.Get(kv.Key)
			if err != nil {
				t.Fatalf("%s: Snapshot.Get(%q) err=%v want len=%d", label, kv.Key, err, len(kv.Value))
			}
			if got == nil {
				t.Fatalf("%s: Snapshot.Get(%q) returned nil slice for present key (want len=%d)", label, kv.Key, len(kv.Value))
			}
			if !bytes.Equal(got, kv.Value) {
				t.Fatalf("%s: Snapshot.Get(%q) value mismatch: got len=%d want len=%d", label, kv.Key, len(got), len(kv.Value))
			}
			if len(kv.Value) == 0 {
				checkedEmpty = true
			}
		}
		if i >= 4 && checkedEmpty {
			break
		}
	}
}

func compareKVSlices(t testing.TB, label string, want, got []storagefuzz.KV) {
	t.Helper()
	if len(want) != len(got) {
		var wantKeys, gotKeys []string
		for _, kv := range want {
			wantKeys = append(wantKeys, fmt.Sprintf("%q(len=%d)", kv.Key, len(kv.Value)))
		}
		for _, kv := range got {
			gotKeys = append(gotKeys, fmt.Sprintf("%q(len=%d)", kv.Key, len(kv.Value)))
		}
		t.Fatalf("%s: len mismatch got=%d %v want=%d %v", label, len(got), gotKeys, len(want), wantKeys)
	}
	for i := range want {
		if !bytes.Equal(want[i].Key, got[i].Key) {
			t.Fatalf("%s: idx %d key got=%q want=%q", label, i, got[i].Key, want[i].Key)
		}
		if !bytes.Equal(want[i].Value, got[i].Value) {
			t.Fatalf("%s: idx %d key=%q val len got=%d want=%d", label, i, want[i].Key, len(got[i].Value), len(want[i].Value))
		}
	}
}

func dumpDBMap(t testing.TB, db *treedb.DB) map[string][]byte {
	t.Helper()
	it, err := db.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("db.Iterator(nil,nil): %v", err)
	}
	defer func() {
		if cerr := it.Close(); cerr != nil {
			t.Errorf("db.Iterator close: %v", cerr)
		}
	}()
	out := make(map[string][]byte)
	var prevKey []byte
	hasPrev := false
	for it.Valid() {
		rawKey := it.Key()
		if hasPrev && bytes.Compare(prevKey, rawKey) >= 0 {
			t.Fatalf("db.Iterator duplicate or out-of-order key: prev=%q cur=%q", prevKey, rawKey)
		}
		prevKey = append(prevKey[:0], rawKey...)
		hasPrev = true
		k := string(rawKey)
		if _, dup := out[k]; dup {
			t.Fatalf("db.Iterator yielded duplicate key %q", k)
		}
		v := it.Value()
		if len(v) == 0 {
			// contracts.md §2.1 requires Get on a present zero-length key to
			// return a non-nil empty slice, while Iterator.Value() may return
			// a nil zero-length view. Cross-check Get/Has before normalizing
			// the present empty value to []byte{} for the reference map.
			gotVal, gerr := db.Get(rawKey)
			if gerr != nil {
				t.Fatalf("db.Get(%q) during dumpDBMap: %v", rawKey, gerr)
			}
			if gotVal == nil || len(gotVal) != 0 {
				t.Fatalf("db.Get(%q) for present empty key returned %#v, want non-nil []byte{}", rawKey, gotVal)
			}
			has, herr := db.Has(rawKey)
			if herr != nil || !has {
				t.Fatalf("db.Has(%q) for present empty key returned (%v, %v), want (true, nil)", rawKey, has, herr)
			}
			out[k] = []byte{}
		} else {
			cp := make([]byte, len(v))
			copy(cp, v)
			out[k] = cp
		}
		it.Next()
	}
	if err := it.Error(); err != nil {
		t.Fatalf("db.Iterator error: %v", err)
	}
	return out
}

func runProgram(t testing.TB, dir string, cfg kvConfig, prog storagefuzz.Program) {
	t.Helper()

	db := openAndVerifyProfile(t, dir, cfg)
	oracle := storagefuzz.NewHistoryOracle()
	var snaps [storagefuzz.NumSnapshotSlots]heldSnapshot

	closeAllSnaps := func() {
		for i := range snaps {
			if snaps[i].snap != nil {
				if err := snaps[i].snap.Close(); err != nil {
					t.Fatalf("%s: snap[%d].Close: %v", cfg.name, i, err)
				}
				snaps[i] = heldSnapshot{}
			}
		}
	}

	defer func() {
		if t.Failed() {
			for i, op := range prog.Ops {
				if op.Kind == storagefuzz.OpBatch {
					t.Logf("  op[%02d]: %s sync=%v n=%d %+v", i, op.Kind, op.Sync, len(op.BatchOps), op.BatchOps)
				} else {
					s, e := op.RangeBounds()
					t.Logf("  op[%02d]: %s key=%q start=%#v end=%#v slot=%d", i, op.Kind, op.Key, s, e, op.SnapSlot)
				}
			}
		}
		closeAllSnaps()
		if db != nil {
			_ = db.Close()
		}
	}()

	durableByProfile := cfg.ordinaryWriteDurable()

	for step, op := range prog.Ops {
		switch op.Kind {
		case storagefuzz.OpSet:
			val := op.Value.Materialize()
			if err := db.Set(op.Key, val); err != nil {
				t.Fatalf("%s step %d Set(%q): %v", cfg.name, step, op.Key, err)
			}
			oracle.RecordSet(op.Key, val, durableByProfile)

		case storagefuzz.OpSetSync:
			val := op.Value.Materialize()
			if err := db.SetSync(op.Key, val); err != nil {
				t.Fatalf("%s step %d SetSync(%q): %v", cfg.name, step, op.Key, err)
			}
			oracle.RecordSet(op.Key, val, true)

		case storagefuzz.OpDelete:
			if err := db.Delete(op.Key); err != nil {
				t.Fatalf("%s step %d Delete(%q): %v", cfg.name, step, op.Key, err)
			}
			oracle.RecordDelete(op.Key, durableByProfile)

		case storagefuzz.OpDeleteSync:
			if err := db.DeleteSync(op.Key); err != nil {
				t.Fatalf("%s step %d DeleteSync(%q): %v", cfg.name, step, op.Key, err)
			}
			oracle.RecordDelete(op.Key, true)

		case storagefuzz.OpDeleteRange:
			start, end := op.RangeBounds()
			err := db.DeleteRange(start, end)
			if err != nil {
				if cfg.isCOW() && errors.Is(err, caching.ErrCOWUnsupported) {
					continue
				}
				if errors.Is(err, treedb.ErrBatchDeleteRangeTooLarge) {
					continue
				}
				t.Fatalf("%s step %d DeleteRange(%q,%q): %v", cfg.name, step, start, end, err)
			}
			oracle.RecordDeleteRange(start, end, durableByProfile)

		case storagefuzz.OpBatch:
			if len(op.BatchOps) == 0 {
				continue
			}
			hasDeleteRange := false
			for _, sub := range op.BatchOps {
				if sub.Kind == storagefuzz.BatchDeleteRange {
					hasDeleteRange = true
					break
				}
			}
			b := db.NewBatch()
			skipBatch := false
			for j, sub := range op.BatchOps {
				var err error
				switch sub.Kind {
				case storagefuzz.BatchSet:
					err = b.Set(sub.Key, sub.Value.Materialize())
				case storagefuzz.BatchDelete:
					err = b.Delete(sub.Key)
				case storagefuzz.BatchDeleteRange:
					start, end := sub.RangeBounds()
					err = b.DeleteRange(start, end)
				}
				if err != nil {
					if sub.Kind == storagefuzz.BatchDeleteRange && cfg.isCOW() && errors.Is(err, caching.ErrCOWUnsupported) {
						skipBatch = true
						break
					}
					if sub.Kind == storagefuzz.BatchDeleteRange && errors.Is(err, treedb.ErrBatchDeleteRangeTooLarge) {
						skipBatch = true
						break
					}
					_ = b.Close()
					t.Fatalf("%s step %d Batch sub[%d]: %v", cfg.name, step, j, err)
				}
			}
			if skipBatch {
				_ = b.Close()
				continue
			}
			var wErr error
			if op.Sync {
				wErr = b.WriteSync()
			} else {
				wErr = b.Write()
			}
			_ = b.Close()
			if wErr != nil {
				if hasDeleteRange && cfg.isCOW() && errors.Is(wErr, caching.ErrCOWUnsupported) {
					continue
				}
				if hasDeleteRange && errors.Is(wErr, treedb.ErrBatchDeleteRangeTooLarge) {
					continue
				}
				t.Fatalf("%s step %d Batch.Write(sync=%v): %v", cfg.name, step, op.Sync, wErr)
			}
			oracle.RecordBatch(op.BatchOps, op.Sync || durableByProfile)

		case storagefuzz.OpGet:
			got, err := db.Get(op.Key)
			if err != nil {
				t.Fatalf("%s step %d Get(%q): %v", cfg.name, step, op.Key, err)
			}
			has, err := db.Has(op.Key)
			if err != nil {
				t.Fatalf("%s step %d Has(%q): %v", cfg.name, step, op.Key, err)
			}
			want, ok := oracle.Current().Get(op.Key)
			if !ok {
				if got != nil || has {
					t.Fatalf("%s step %d Get(%q)=%#v Has=%v want absent", cfg.name, step, op.Key, got, has)
				}
			} else {
				if !has || got == nil || !bytes.Equal(got, want) {
					t.Fatalf("%s step %d Get(%q) has=%v len=%d want len=%d", cfg.name, step, op.Key, has, len(got), len(want))
				}
			}

		case storagefuzz.OpAcquireSnapshot:
			slot := int(op.SnapSlot % storagefuzz.NumSnapshotSlots)
			if snaps[slot].snap != nil {
				if err := snaps[slot].snap.Close(); err != nil {
					t.Fatalf("%s step %d close prev snap[%d]: %v", cfg.name, step, slot, err)
				}
				snaps[slot] = heldSnapshot{}
			}
			s := db.AcquireSnapshot()
			if s == nil {
				t.Fatalf("%s step %d AcquireSnapshot returned nil", cfg.name, step)
			}
			snaps[slot] = heldSnapshot{snap: s, model: oracle.Current().Clone()}
			start, end := op.RangeBounds()
			verifySnapshot(t, snaps[slot], start, end, fmt.Sprintf("%s step %d acquire snap[%d]", cfg.name, step, slot))

		case storagefuzz.OpVerifySnapshot:
			slot := int(op.SnapSlot % storagefuzz.NumSnapshotSlots)
			if snaps[slot].snap != nil {
				start, end := op.RangeBounds()
				verifySnapshot(t, snaps[slot], start, end, fmt.Sprintf("%s step %d verify snap[%d]", cfg.name, step, slot))
			}

		case storagefuzz.OpReleaseSnapshot:
			slot := int(op.SnapSlot % storagefuzz.NumSnapshotSlots)
			if snaps[slot].snap != nil {
				verifySnapshot(t, snaps[slot], nil, nil, fmt.Sprintf("%s step %d pre-release snap[%d]", cfg.name, step, slot))
				if err := snaps[slot].snap.Close(); err != nil {
					t.Fatalf("%s step %d snap[%d].Close: %v", cfg.name, step, slot, err)
				}
				snaps[slot] = heldSnapshot{}
			}

		case storagefuzz.OpCheckpoint:
			if err := db.Checkpoint(); err != nil {
				t.Fatalf("%s step %d Checkpoint: %v", cfg.name, step, err)
			}
			oracle.RecordBarrier("Checkpoint")
			// Verify all held snapshots remain isolated across Checkpoint.
			for i := range snaps {
				if snaps[i].snap != nil {
					verifySnapshot(t, snaps[i], nil, nil, fmt.Sprintf("%s step %d post-checkpoint snap[%d]", cfg.name, step, i))
				}
			}

		case storagefuzz.OpCloseAndReopen:
			for i := range snaps {
				if snaps[i].snap != nil {
					verifySnapshot(t, snaps[i], nil, nil, fmt.Sprintf("%s step %d pre-reopen snap[%d]", cfg.name, step, i))
				}
			}
			closeAllSnaps()
			if err := db.Close(); err != nil {
				t.Fatalf("%s step %d Close: %v", cfg.name, step, err)
			}
			db = nil
			oracle.RecordBarrier("Close")

			db = openAndVerifyProfile(t, dir, cfg)
			gotMap := dumpDBMap(t, db)
			if err := oracle.ValidateRecovered(gotMap, storagefuzz.RecoveryClean); err != nil {
				t.Fatalf("%s step %d post-reopen validation failed: %v", cfg.name, step, err)
			}
		}
	}

	// Verify all remaining held snapshots before final close.
	for i := range snaps {
		if snaps[i].snap != nil {
			verifySnapshot(t, snaps[i], nil, nil, fmt.Sprintf("%s final snap[%d]", cfg.name, i))
		}
	}
	closeAllSnaps()

	// Final live validation.
	liveMap := dumpDBMap(t, db)
	if err := oracle.ValidateRecovered(liveMap, storagefuzz.RecoveryClean); err != nil {
		t.Fatalf("%s final live validation failed: %v", cfg.name, err)
	}

	// Final clean close + reopen validation.
	if err := db.Close(); err != nil {
		t.Fatalf("%s final Close: %v", cfg.name, err)
	}
	db = nil
	oracle.RecordBarrier("FinalClose")

	db = openAndVerifyProfile(t, dir, cfg)
	reopenMap := dumpDBMap(t, db)
	if err := oracle.ValidateRecovered(reopenMap, storagefuzz.RecoveryClean); err != nil {
		t.Fatalf("%s final reopen validation failed: %v", cfg.name, err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("%s final reopened Close: %v", cfg.name, err)
	}
	db = nil
}

func TestStorageKVSmoke(t *testing.T) {
	smokeCfg := storagefuzz.DefaultGenConfig()
	smokeCfg.MaxOps = 36
	smokeCfg.KeySpace = 24

	// 1. All 3 production profiles + mutable memtable modes + cow_btree.
	profileAndMemtableMatrix := []kvConfig{
		{
			name:               "durable/auto/zstd",
			profile:            treedb.ProfileCommandWALDurable,
			memtableMode:       "auto",
			compression:        treedb.ValueLogCompressionBlock,
			blockCodec:         treedb.ValueLogBlockZSTD,
			pointerThreshold:   64,
			allowOuterLeafZSTD: true,
			indexOuterLeaves:   true,
			journalLanes:       4,
			flushThreshold:     64 << 10,
			memtableShards:     2,
			maxQueuedMemtables: 2,
		},
		{
			name:               "relaxed/skiplist/lz4",
			profile:            treedb.ProfileCommandWALRelaxed,
			memtableMode:       "skiplist",
			compression:        treedb.ValueLogCompressionBlock,
			blockCodec:         treedb.ValueLogBlockLZ4,
			pointerThreshold:   64,
			indexOuterLeaves:   true,
			journalLanes:       4,
			flushThreshold:     64 << 10,
			memtableShards:     2,
			maxQueuedMemtables: 2,
		},
		{
			name:               "nowal/hash_sorted/snappy",
			profile:            treedb.ProfileNoWALFast,
			memtableMode:       "hash_sorted",
			compression:        treedb.ValueLogCompressionBlock,
			blockCodec:         treedb.ValueLogBlockSnappy,
			pointerThreshold:   64,
			indexOuterLeaves:   true,
			flushThreshold:     64 << 10,
			memtableShards:     2,
			maxQueuedMemtables: 2,
		},
		{
			name:               "relaxed/btree/off_force_ptrs",
			profile:            treedb.ProfileCommandWALRelaxed,
			memtableMode:       "btree",
			compression:        treedb.ValueLogCompressionOff,
			forcePointers:      true,
			indexOuterLeaves:   true,
			flushThreshold:     64 << 10,
			memtableShards:     2,
			maxQueuedMemtables: 2,
		},
		{
			name:               "nowal/append_only/dict",
			profile:            treedb.ProfileNoWALFast,
			memtableMode:       "append_only",
			compression:        treedb.ValueLogCompressionDict,
			pointerThreshold:   64,
			indexOuterLeaves:   true,
			flushThreshold:     64 << 10,
			memtableShards:     2,
			maxQueuedMemtables: 2,
		},
		{
			name:               "durable/auto/auto_compression",
			profile:            treedb.ProfileCommandWALDurable,
			memtableMode:       "auto",
			compression:        treedb.ValueLogCompressionAuto,
			pointerThreshold:   64,
			allowOuterLeafZSTD: true,
			indexOuterLeaves:   true,
			flushThreshold:     64 << 10,
			memtableShards:     2,
			maxQueuedMemtables: 2,
		},
		{
			name:               "durable/semantic_cow_btree/zstd",
			profile:            treedb.ProfileCommandWALDurable,
			semantic:           true,
			compression:        treedb.ValueLogCompressionBlock,
			blockCodec:         treedb.ValueLogBlockZSTD,
			pointerThreshold:   64,
			allowOuterLeafZSTD: true,
			indexOuterLeaves:   true,
		},
		{
			name:             "nowal/semantic_cow_btree/auto",
			profile:          treedb.ProfileNoWALFast,
			semantic:         true,
			compression:      treedb.ValueLogCompressionAuto,
			pointerThreshold: 64,
			indexOuterLeaves: true,
		},
	}

	for i, cfg := range profileAndMemtableMatrix {
		cfg := cfg
		seed := int64(1001 + i)
		t.Run(cfg.name, func(t *testing.T) {
			raw := storagefuzz.GenerateProgram(seed, smokeCfg)
			prog, err := storagefuzz.DecodeProgram(raw)
			if err != nil {
				t.Fatalf("DecodeProgram: %v", err)
			}
			runProgram(t, t.TempDir(), cfg, prog)
		})
	}

	// 2. Physical work witnesses: buffered visibility -> disk recovery,
	//    multi-lane WAL frames straddling 32 KiB, value_vlog & leaf_vlog frames.
	t.Run("PhysicalWorkWitnesses", func(t *testing.T) {
		t.Run("BufferedVisibilityAndDiskRecovery", func(t *testing.T) {
			for _, prof := range []treedb.Profile{treedb.ProfileCommandWALRelaxed, treedb.ProfileNoWALFast} {
				dir := t.TempDir()
				cfg := kvConfig{
					name:             string(prof),
					profile:          prof,
					compression:      treedb.ValueLogCompressionBlock,
					blockCodec:       treedb.ValueLogBlockLZ4,
					pointerThreshold: 64,
					indexOuterLeaves: true,
				}
				db := openAndVerifyProfile(t, dir, cfg)
				oracle := storagefuzz.NewHistoryOracle()

				// Write buffered (non-sync) keys spanning empty, inline, and vlog sizes.
				vals := []struct {
					k string
					v []byte
				}{
					{"buf/empty", []byte{}},
					{"buf/inline", []byte("small-buffered-value")},
					{"buf/vlog", bytes.Repeat([]byte("buffered-vlog-payload-"), 16)},
				}
				for _, kv := range vals {
					if err := db.Set([]byte(kv.k), kv.v); err != nil {
						_ = db.Close()
						t.Fatalf("Set(%s): %v", kv.k, err)
					}
					oracle.RecordSet([]byte(kv.k), kv.v, false)
				}

				// Immediately visible before checkpoint/close.
				if err := oracle.ValidateRecovered(dumpDBMap(t, db), storagefuzz.RecoveryClean); err != nil {
					_ = db.Close()
					t.Fatalf("%s buffered visibility failed: %v", prof, err)
				}

				// Clean close + reopen must recover all buffered keys from disk.
				if err := db.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				oracle.RecordBarrier("Close")

				reopened := openAndVerifyProfile(t, dir, cfg)
				if err := oracle.ValidateRecovered(dumpDBMap(t, reopened), storagefuzz.RecoveryClean); err != nil {
					_ = reopened.Close()
					t.Fatalf("%s disk recovery failed: %v", prof, err)
				}
				if err := reopened.Close(); err != nil {
					t.Fatalf("reopened Close: %v", err)
				}
			}
		})

		t.Run("MultiLaneFramesStraddling32KiB", func(t *testing.T) {
			for _, prof := range []treedb.Profile{treedb.ProfileCommandWALDurable, treedb.ProfileCommandWALRelaxed} {
				dir := t.TempDir()
				cfg := kvConfig{
					name:             string(prof) + "/lanes=4",
					profile:          prof,
					compression:      treedb.ValueLogCompressionBlock,
					blockCodec:       treedb.ValueLogBlockZSTD,
					pointerThreshold: 64,
					indexOuterLeaves: true,
					journalLanes:     4,
				}
				db := openAndVerifyProfile(t, dir, cfg)

				// Concurrent writers emit payloads straddling 32 KiB (64B and 36 KiB).
				largeVal := (storagefuzz.ValueDesc{
					Class:   storagefuzz.ValLargeLaneFanout,
					Pattern: storagefuzz.ValPatternStructured,
					Seed:    77,
					Length:  storagefuzz.LargeLaneFanoutValueBytes,
				}).Materialize()
				smallVal := []byte("small-payload-below-32k-threshold")

				const workers = 4
				var wg sync.WaitGroup
				errCh := make(chan error, workers)
				for w := 0; w < workers; w++ {
					wg.Add(1)
					go func(id int) {
						defer wg.Done()
						for i := 0; i < 6; i++ {
							k := []byte(fmt.Sprintf("lane-w%d-k%02d", id, i))
							v := largeVal
							if i%2 == 0 {
								v = smallVal
							}
							var err error
							if prof == treedb.ProfileCommandWALDurable {
								err = db.SetSync(k, v)
							} else {
								err = db.Set(k, v)
							}
							if err != nil {
								errCh <- err
								return
							}
						}
					}(w)
				}
				wg.Wait()
				close(errCh)
				for err := range errCh {
					_ = db.Close()
					t.Fatalf("%s write failed: %v", cfg.name, err)
				}

				// Inspect wal/ before Checkpoint cleans up segments: verify >1 lane has decoded command frames.
				activeLanes, framesByLane := countCommandWALFrameLanes(t, filepath.Join(dir, "wal"))
				if activeLanes < 2 {
					_ = db.Close()
					t.Fatalf("%s expected >1 command WAL lanes with decoded command frames for 36 KiB fan-out payloads, got %d (%v)", cfg.name, activeLanes, framesByLane)
				}

				if err := db.Checkpoint(); err != nil {
					_ = db.Close()
					t.Fatalf("%s Checkpoint: %v", cfg.name, err)
				}
				if err := db.Close(); err != nil {
					t.Fatalf("%s Close: %v", cfg.name, err)
				}
			}
		})

		t.Run("ValueLogPointersAndOuterLeafFrames", func(t *testing.T) {
			dir := t.TempDir()
			cfg := kvConfig{
				name:               "vlog_and_outer_leaf_witness",
				profile:            treedb.ProfileCommandWALDurable,
				compression:        treedb.ValueLogCompressionBlock,
				blockCodec:         treedb.ValueLogBlockZSTD,
				pointerThreshold:   64,
				allowOuterLeafZSTD: true,
				indexOuterLeaves:   true,
				flushThreshold:     32 << 10,
			}
			db := openAndVerifyProfile(t, dir, cfg)
			for i := 0; i < 80; i++ {
				k := []byte(fmt.Sprintf("outer-leaf-key-%04d", i))
				v := (storagefuzz.ValueDesc{
					Class:   storagefuzz.ValVLogMedium,
					Pattern: storagefuzz.ValPatternStructured,
					Seed:    uint16(i),
					Length:  1024,
				}).Materialize()
				if err := db.Set(k, v); err != nil {
					_ = db.Close()
					t.Fatalf("Set(%d): %v", i, err)
				}
			}
			if err := db.Checkpoint(); err != nil {
				_ = db.Close()
				t.Fatalf("Checkpoint: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			if n := countNonEmptyLogFiles(t, filepath.Join(dir, "value_vlog")); n == 0 {
				t.Fatalf("expected non-empty value_vlog/*.log segment file(s), found 0")
			}
			if n := countNonEmptyLogFiles(t, filepath.Join(dir, "leaf_vlog")); n == 0 {
				t.Fatalf("expected non-empty leaf_vlog/*.log segment file(s), found 0")
			}
			summary := inspectValueLogFrames(t, filepath.Join(dir, "value_vlog"))
			if summary.blockFrames[valuelog.BlockCodecZSTD] == 0 {
				t.Fatalf("expected at least 1 ZSTD block-compressed value_vlog frame, got %+v", summary)
			}
		})

		t.Run("ValueLogCompressionCodecs", func(t *testing.T) {
			makeCompressiblePayload := func(i, size int) []byte {
				base := []byte(fmt.Sprintf(`{"codec_witness":"treedb_storagefuzz","group":"alpha","payload":"compressible_repeated_segment_"}`))
				out := make([]byte, size)
				for off := 0; off < len(out); off += len(base) {
					copy(out[off:], base)
				}
				binary.LittleEndian.PutUint32(out[len(out)-4:], uint32(i))
				return out
			}

			verifyReopen := func(t *testing.T, dir string, cfg kvConfig, want map[string][]byte) {
				t.Helper()
				reopened := openAndVerifyProfile(t, dir, cfg)
				defer func() {
					if err := reopened.Close(); err != nil {
						t.Errorf("%s reopened Close: %v", cfg.name, err)
					}
				}()
				got := dumpDBMap(t, reopened)
				if len(got) != len(want) {
					t.Fatalf("%s reopen key count=%d want=%d", cfg.name, len(got), len(want))
				}
				for k, wv := range want {
					gv, ok := got[k]
					if !ok || !bytes.Equal(gv, wv) {
						t.Fatalf("%s reopen mismatch for key %q (ok=%v gotLen=%d wantLen=%d)", cfg.name, k, ok, len(gv), len(wv))
					}
				}
			}

			blockAndBasicCases := []struct {
				name      string
				cfg       kvConfig
				wantCodec valuelog.BlockCodec
				wantOff   bool
				wantAuto  bool
			}{
				{
					name: "Off",
					cfg: kvConfig{
						name:             "codec/off",
						profile:          treedb.ProfileCommandWALRelaxed,
						compression:      treedb.ValueLogCompressionOff,
						pointerThreshold: 64,
						forcePointers:    true,
						flushThreshold:   32 << 10,
					},
					wantOff: true,
				},
				{
					name: "Block_Snappy",
					cfg: kvConfig{
						name:             "codec/block/snappy",
						profile:          treedb.ProfileNoWALFast,
						compression:      treedb.ValueLogCompressionBlock,
						blockCodec:       treedb.ValueLogBlockSnappy,
						pointerThreshold: 64,
						flushThreshold:   32 << 10,
					},
					wantCodec: valuelog.BlockCodecSnappy,
				},
				{
					name: "Block_LZ4",
					cfg: kvConfig{
						name:             "codec/block/lz4",
						profile:          treedb.ProfileCommandWALRelaxed,
						compression:      treedb.ValueLogCompressionBlock,
						blockCodec:       treedb.ValueLogBlockLZ4,
						pointerThreshold: 64,
						flushThreshold:   32 << 10,
					},
					wantCodec: valuelog.BlockCodecLZ4,
				},
				{
					name: "Block_ZSTD",
					cfg: kvConfig{
						name:             "codec/block/zstd",
						profile:          treedb.ProfileCommandWALDurable,
						compression:      treedb.ValueLogCompressionBlock,
						blockCodec:       treedb.ValueLogBlockZSTD,
						pointerThreshold: 64,
						flushThreshold:   32 << 10,
					},
					wantCodec: valuelog.BlockCodecZSTD,
				},
				{
					name: "Auto",
					cfg: kvConfig{
						name:             "codec/auto",
						profile:          treedb.ProfileCommandWALDurable,
						compression:      treedb.ValueLogCompressionAuto,
						pointerThreshold: 64,
						flushThreshold:   32 << 10,
					},
					wantAuto: true,
				},
			}

			for _, tc := range blockAndBasicCases {
				tc := tc
				t.Run(tc.name, func(t *testing.T) {
					dir := t.TempDir()
					db := openAndVerifyProfile(t, dir, tc.cfg)
					want := make(map[string][]byte, 48)
					for i := 0; i < 48; i++ {
						k := fmt.Sprintf("codec-%s-%04d", tc.name, i)
						v := makeCompressiblePayload(i, 2048)
						if err := db.Set([]byte(k), v); err != nil {
							_ = db.Close()
							t.Fatalf("Set(%s): %v", k, err)
						}
						want[k] = v
					}
					if err := db.Checkpoint(); err != nil {
						_ = db.Close()
						t.Fatalf("Checkpoint: %v", err)
					}
					if err := db.Close(); err != nil {
						t.Fatalf("Close: %v", err)
					}

					summary := inspectValueLogFrames(t, filepath.Join(dir, "value_vlog"))
					if summary.totalRecords == 0 {
						t.Fatalf("%s: expected value_vlog records on disk, got 0", tc.name)
					}
					switch {
					case tc.wantOff:
						if summary.dictFrames > 0 || len(summary.blockFrames) > 0 {
							t.Fatalf("%s: expected uncompressed records/frames only, got %+v", tc.name, summary)
						}
						if summary.rawRecords+summary.uncompressedFrames == 0 {
							t.Fatalf("%s: expected uncompressed records/frames, got %+v", tc.name, summary)
						}
					case tc.wantAuto:
						if summary.totalRecords == 0 {
							t.Fatalf("%s: expected value_vlog writes under Auto, got %+v", tc.name, summary)
						}
					default:
						if summary.blockFrames[tc.wantCodec] == 0 {
							t.Fatalf("%s: expected at least 1 block frame with codec=%d, got %+v", tc.name, tc.wantCodec, summary)
						}
					}

					verifyReopen(t, dir, tc.cfg, want)
				})
			}

			t.Run("Dict", func(t *testing.T) {
				dir := t.TempDir()
				cfg := kvConfig{
					name:             "codec/dict",
					profile:          treedb.ProfileNoWALFast,
					memtableMode:     "append_only",
					compression:      treedb.ValueLogCompressionDict,
					pointerThreshold: 64,
					forcePointers:    true,
					flushThreshold:   64 << 10,
					dictTrain: treedb.TrainConfig{
						TrainBytes:     64 << 10,
						DictBytes:      8 << 10,
						MinRecords:     8,
						MaxRecordBytes: 16 << 10,
						SampleStride:   1,
						DedupWindow:    16,
					},
					disableAutotune:   true,
					dictAdaptiveRatio: -1,
				}
				db := openAndVerifyProfile(t, dir, cfg)
				want := make(map[string][]byte, 128)

				// Phase 1: write compressible samples and checkpoint to trigger dict training.
				for i := 0; i < 64; i++ {
					k := fmt.Sprintf("dict-train-%04d", i)
					v := makeCompressiblePayload(i, 4096)
					if err := db.Set([]byte(k), v); err != nil {
						_ = db.Close()
						t.Fatalf("Set(%s): %v", k, err)
					}
					want[k] = v
				}
				if err := db.Checkpoint(); err != nil {
					_ = db.Close()
					t.Fatalf("Checkpoint(train): %v", err)
				}

				deadline := time.Now().Add(10 * time.Second)
				publishedDictID := uint64(0)
				for time.Now().Before(deadline) {
					stats := db.Stats()
					if stats != nil {
						if rawID := stats["treedb.cache.vlog_dict.last_applied_dict_id"]; rawID != "" && rawID != "0" {
							if parsed, err := strconv.ParseUint(rawID, 10, 64); err == nil && parsed > 0 {
								publishedDictID = parsed
								break
							}
						}
					}
					time.Sleep(25 * time.Millisecond)
				}
				if publishedDictID == 0 {
					stats := db.Stats()
					_ = db.Close()
					t.Fatalf("Dict mode did not publish a dictionary within timeout (last_applied_dict_id=%q)", stats["treedb.cache.vlog_dict.last_applied_dict_id"])
				}

				// Phase 2: write additional compressible records that must be encoded with the published dictionary.
				for i := 64; i < 96; i++ {
					k := fmt.Sprintf("dict-active-%04d", i)
					v := makeCompressiblePayload(i, 4096)
					if err := db.Set([]byte(k), v); err != nil {
						_ = db.Close()
						t.Fatalf("Set(%s): %v", k, err)
					}
					want[k] = v
				}
				if err := db.Checkpoint(); err != nil {
					_ = db.Close()
					t.Fatalf("Checkpoint(active): %v", err)
				}
				if err := db.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}

				summary := inspectValueLogFrames(t, filepath.Join(dir, "value_vlog"))
				if summary.dictFrames == 0 || len(summary.dictIDs) == 0 {
					t.Fatalf("Dict mode emitted zero dictionary-backed frames (publishedDictID=%d, summary=%+v)", publishedDictID, summary)
				}
				verifyReopen(t, dir, cfg, want)
			})
		})
	})
}

func TestStorageKVReplay(t *testing.T) {
	seeds := []int64{1, 2, 3}
	if raw := strings.TrimSpace(os.Getenv("TREEDB_FUZZ_SEED")); raw != "" {
		parsed, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			t.Fatalf("invalid TREEDB_FUZZ_SEED=%q: %v", raw, err)
		}
		seeds = []int64{parsed}
	}

	genCfg := storagefuzz.DefaultGenConfig()
	genCfg.MaxOps = 48

	profiles := []treedb.Profile{
		treedb.ProfileCommandWALDurable,
		treedb.ProfileCommandWALRelaxed,
		treedb.ProfileNoWALFast,
	}

	for _, seed := range seeds {
		raw := storagefuzz.GenerateProgram(seed, genCfg)
		prog, err := storagefuzz.DecodeProgram(raw)
		if err != nil {
			t.Fatalf("DecodeProgram(seed=%d): %v", seed, err)
		}
		for _, prof := range profiles {
			cfg := kvConfig{
				name:               fmt.Sprintf("seed=%d/%s", seed, prof),
				profile:            prof,
				compression:        treedb.ValueLogCompressionBlock,
				blockCodec:         treedb.ValueLogBlockZSTD,
				pointerThreshold:   64,
				allowOuterLeafZSTD: true,
				indexOuterLeaves:   true,
				journalLanes:       2,
				flushThreshold:     64 << 10,
			}
			t.Run(cfg.name, func(t *testing.T) {
				runProgram(t, t.TempDir(), cfg, prog)
			})
		}
	}
}

func FuzzStorageKV(f *testing.F) {
	genCfg := storagefuzz.DefaultGenConfig()
	genCfg.MaxOps = 32
	for _, seed := range []int64{1, 7, 42, 99, 2026} {
		genCfg.ConfigByte = uint8(seed)
		f.Add(storagefuzz.GenerateProgram(seed, genCfg))
	}

	fuzzConfigs := []kvConfig{
		{
			name:               "fuzz/durable/auto/zstd",
			profile:            treedb.ProfileCommandWALDurable,
			memtableMode:       "auto",
			compression:        treedb.ValueLogCompressionBlock,
			blockCodec:         treedb.ValueLogBlockZSTD,
			pointerThreshold:   64,
			allowOuterLeafZSTD: true,
			indexOuterLeaves:   true,
			journalLanes:       2,
			flushThreshold:     64 << 10,
		},
		{
			name:             "fuzz/relaxed/skiplist/lz4",
			profile:          treedb.ProfileCommandWALRelaxed,
			memtableMode:     "skiplist",
			compression:      treedb.ValueLogCompressionBlock,
			blockCodec:       treedb.ValueLogBlockLZ4,
			pointerThreshold: 64,
			indexOuterLeaves: true,
			journalLanes:     2,
			flushThreshold:   64 << 10,
		},
		{
			name:             "fuzz/nowal/append_only/snappy",
			profile:          treedb.ProfileNoWALFast,
			memtableMode:     "append_only",
			compression:      treedb.ValueLogCompressionBlock,
			blockCodec:       treedb.ValueLogBlockSnappy,
			pointerThreshold: 64,
			indexOuterLeaves: true,
			flushThreshold:   64 << 10,
		},
		{
			name:               "fuzz/durable/semantic_cow/auto",
			profile:            treedb.ProfileCommandWALDurable,
			semantic:           true,
			compression:        treedb.ValueLogCompressionAuto,
			pointerThreshold:   64,
			allowOuterLeafZSTD: true,
			indexOuterLeaves:   true,
		},
		{
			name:             "fuzz/nowal/btree/dict",
			profile:          treedb.ProfileNoWALFast,
			memtableMode:     "btree",
			compression:      treedb.ValueLogCompressionDict,
			pointerThreshold: 64,
			indexOuterLeaves: true,
			flushThreshold:   64 << 10,
		},
		{
			name:             "fuzz/relaxed/hash_sorted/off",
			profile:          treedb.ProfileCommandWALRelaxed,
			memtableMode:     "hash_sorted",
			compression:      treedb.ValueLogCompressionOff,
			forcePointers:    true,
			indexOuterLeaves: true,
			flushThreshold:   64 << 10,
		},
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		prog, err := storagefuzz.DecodeProgram(data)
		if err != nil {
			// Unsupported version byte from fuzzer mutation; skip cleanly.
			return
		}
		cfg := fuzzConfigs[int(prog.ConfigByte)%len(fuzzConfigs)]
		runProgram(t, t.TempDir(), cfg, prog)
	})
}

func countCommandWALFrameLanes(t testing.TB, walDir string) (int, map[string]int) {
	t.Helper()
	entries, err := os.ReadDir(walDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", walDir, err)
	}
	framesByLane := make(map[string]int)
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, "commit-l") || !strings.HasSuffix(name, ".log") {
			continue
		}
		// Parse lane prefix "commit-l<lane>-..."
		rest := strings.TrimPrefix(name, "commit-l")
		dash := strings.IndexByte(rest, '-')
		if dash <= 0 {
			continue
		}
		lane := rest[:dash]
		r, err := commitlog.NewReader(filepath.Join(walDir, name))
		if err != nil {
			t.Fatalf("commitlog.NewReader(%s): %v", name, err)
		}
		for {
			env, err := r.ReadCommandFrame()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				_ = r.Close()
				t.Fatalf("ReadCommandFrame(%s): %v", name, err)
			}
			if env.LSN > 0 && len(env.Payload) > 0 {
				framesByLane[lane]++
			}
		}
		if err := r.Close(); err != nil {
			t.Fatalf("commitlog.Reader.Close(%s): %v", name, err)
		}
	}
	activeLanes := 0
	for _, count := range framesByLane {
		if count > 0 {
			activeLanes++
		}
	}
	return activeLanes, framesByLane
}

type vlogFrameSummary struct {
	totalRecords       int
	rawRecords         int
	uncompressedFrames int
	blockFrames        map[valuelog.BlockCodec]int
	dictFrames         int
	dictIDs            map[uint64]struct{}
}

func inspectValueLogFrames(t testing.TB, vlogDir string) vlogFrameSummary {
	t.Helper()
	summary := vlogFrameSummary{
		blockFrames: make(map[valuelog.BlockCodec]int),
		dictIDs:     make(map[uint64]struct{}),
	}
	entries, err := os.ReadDir(vlogDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", vlogDir, err)
	}
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".log") {
			continue
		}
		f, err := os.Open(filepath.Join(vlogDir, entry.Name()))
		if err != nil {
			t.Fatalf("Open(%s): %v", entry.Name(), err)
		}
		var header [valuelog.HeaderSize]byte
		for {
			_, err := io.ReadFull(f, header[:])
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				_ = f.Close()
				t.Fatalf("read valuelog header(%s): %v", entry.Name(), err)
			}
			if header[4] != valuelog.Version {
				_ = f.Close()
				t.Fatalf("unexpected valuelog version %d in %s", header[4], entry.Name())
			}
			flags := header[5]
			valueLen := binary.LittleEndian.Uint32(header[16:20])
			payload := make([]byte, int(valueLen))
			if _, err := io.ReadFull(f, payload); err != nil {
				_ = f.Close()
				t.Fatalf("read valuelog payload(%s): %v", entry.Name(), err)
			}
			summary.totalRecords++
			const recordFlagGrouped byte = 1 << 0
			if flags&recordFlagGrouped == 0 {
				summary.rawRecords++
				continue
			}
			fh, _, _, _, err := valuelog.DecodeFrame(payload)
			if err != nil {
				_ = f.Close()
				t.Fatalf("DecodeFrame(%s): %v", entry.Name(), err)
			}
			if fh.Flags&valuelog.FrameFlagCompressed == 0 {
				summary.uncompressedFrames++
			} else if fh.DictID != 0 {
				summary.dictFrames++
				summary.dictIDs[fh.DictID] = struct{}{}
			} else {
				summary.blockFrames[valuelog.BlockCodec(fh.Reserved)]++
			}
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close(%s): %v", entry.Name(), err)
		}
	}
	return summary
}

func countNonEmptyLogFiles(t testing.TB, dir string) int {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	count := 0
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".log") {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			t.Fatalf("Stat(%s): %v", entry.Name(), err)
		}
		if info.Size() > 0 {
			count++
		}
	}
	return count
}
