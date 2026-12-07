package storagefuzz_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/caching"
	treedbdb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/storagefuzz"
	"go.uber.org/goleak"
)

type cowPressureConfig struct {
	name             string
	profile          treedb.Profile
	memtableMode     string
	compression      treedb.ValueLogCompressionMode
	blockCodec       treedb.ValueLogBlockCodec
	pointerThreshold int
	indexOuterLeaves bool
	flushThreshold   int64
	memtableShards   int
	journalLanes     int
	limits           treedb.COWMemtableLimits
}

func tightCOWPressureLimits() treedb.COWMemtableLimits {
	limits := treedb.DefaultCOWMemtableLimits()
	limits.MaxSources = 128
	limits.MaxGenerations = 256
	limits.MaxGenerationBytes = 128 << 10
	limits.MaxInFlightBytes = 8 << 20
	limits.MaxTotalBytes = 32 << 20
	limits.MaxRetiredBytes = 32 << 20
	return limits
}

func (c cowPressureConfig) buildOptions(dir string) treedb.Options {
	opts := treedb.OptionsFor(c.profile, dir)
	opts.MemtableMode = c.memtableMode
	opts.COWMemtableLimits = c.limits
	if c.flushThreshold > 0 {
		opts.FlushThreshold = c.flushThreshold
	}
	if c.memtableShards > 0 {
		opts.MemtableShards = c.memtableShards
	}
	if c.journalLanes > 0 && c.profile != treedb.ProfileNoWALFast {
		opts.JournalLanes = c.journalLanes
		opts.CommandWALSegmentTargetBytes = 256 << 10
	}
	opts.ValueLog.Compression = c.compression
	if c.compression == treedb.ValueLogCompressionBlock {
		opts.ValueLog.BlockCodec = c.blockCodec
	}
	if c.pointerThreshold > 0 {
		opts.ValueLog.PointerThreshold = c.pointerThreshold
	}
	if c.indexOuterLeaves {
		opts.IndexOuterLeavesInValueLog = true
		opts.IndexInternalBaseDelta = false
	}
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	return opts
}

func openAndVerifyCOW(t testing.TB, dir string, cfg cowPressureConfig) *treedb.DB {
	t.Helper()
	db, err := treedb.Open(cfg.buildOptions(dir))
	if err != nil {
		t.Fatalf("treedb.Open(%s): %v", cfg.name, err)
	}
	closeOnFail := true
	defer func() {
		if closeOnFail {
			_ = db.Close()
		}
	}()
	stats := verifyResolvedProfile(t, db, cfg.profile, cfg.name)
	if got := stats["treedb.cache.memtable_mode"]; got != cfg.memtableMode {
		t.Fatalf("%s: treedb.cache.memtable_mode=%q want %q", cfg.name, got, cfg.memtableMode)
	}
	if cfg.memtableMode == "cow_ordered" && !db.SupportsLogicalMVCC() {
		t.Fatalf("%s: cow_ordered did not activate logical MVCC", cfg.name)
	}
	closeOnFail = false
	return db
}

func statUint64(t testing.TB, stats map[string]string, key string) uint64 {
	t.Helper()
	raw, ok := stats[key]
	if !ok {
		t.Fatalf("missing expected stat %q", key)
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		t.Fatalf("parse stat %q=%q: %v", key, raw, err)
	}
	return v
}

func runCOWPressureScenario(t *testing.T, cfg cowPressureConfig, seed int64, rounds int, burstKeys int) {
	t.Helper()
	dir := t.TempDir()
	db := openAndVerifyCOW(t, dir, cfg)
	oracle := storagefuzz.NewHistoryOracle()
	durableByProfile := cfg.profile == treedb.ProfileCommandWALDurable

	var heldSnap treedb.Snapshot
	var heldModel *storagefuzz.Model
	closeHeldSnap := func() {
		if heldSnap != nil {
			if err := heldSnap.Close(); err != nil {
				t.Fatalf("%s: heldSnap.Close: %v", cfg.name, err)
			}
			heldSnap = nil
			heldModel = nil
		}
	}
	defer func() {
		closeHeldSnap()
		if db != nil {
			_ = db.Close()
		}
	}()

	rng := rand.New(rand.NewSource(seed))
	keyPool := make([][]byte, burstKeys)
	for i := range keyPool {
		keyPool[i] = []byte(fmt.Sprintf("cow/pressure/shard-%02d/partition-%02d/key-%05d", i%4, i%8, i))
	}

	pickVal := func(round, idx int) []byte {
		switch rng.Intn(5) {
		case 0:
			return []byte{}
		case 1:
			// Inline payload (384B < PointerThreshold=512) so Command WAL
			// profiles also accumulate COW memtable history bytes directly.
			return (storagefuzz.ValueDesc{
				Class:   storagefuzz.ValVLogSmall,
				Pattern: storagefuzz.ValPatternStructured,
				Seed:    uint16(seed + int64(round*1009+idx)),
				Length:  384,
			}).Materialize()
		case 2:
			return (storagefuzz.ValueDesc{
				Class:   storagefuzz.ValVLogSmall,
				Pattern: storagefuzz.ValPatternCompressible,
				Seed:    uint16(seed + int64(round*1009+idx)),
				Length:  448,
			}).Materialize()
		case 3:
			// Value-log pointer payload (> PointerThreshold=512).
			return (storagefuzz.ValueDesc{
				Class:   storagefuzz.ValVLogMedium,
				Pattern: storagefuzz.ValPatternIncompressible,
				Seed:    uint16(seed + int64(round*1009+idx)),
				Length:  uint32(1024 + rng.Intn(2048)),
			}).Materialize()
		default:
			return (storagefuzz.ValueDesc{
				Class:   storagefuzz.ValVLogMedium,
				Pattern: storagefuzz.ValPatternStructured,
				Seed:    uint16(seed + int64(round*1009+idx)),
				Length:  2048,
			}).Materialize()
		}
	}

	for round := 0; round < rounds; round++ {
		// Seed a few baseline keys before pinning heldSnap so the pinned
		// snapshot always has non-empty verifiable state.
		for s := 0; s < 4; s++ {
			sk := keyPool[(round*4+s)%len(keyPool)]
			sv := pickVal(round, -1-s)
			if err := db.Set(sk, sv); err != nil {
				t.Fatalf("%s round=%d seed Set(%q): %v", cfg.name, round, sk, err)
			}
			oracle.RecordSet(sk, sv, durableByProfile)
		}

		// Pin heldSnap BEFORE sampling pressure counters so we assert that
		// rollover+drain genuinely advance while heldSnap is pinned.
		heldSnap = db.AcquireSnapshot()
		if heldSnap == nil {
			t.Fatalf("%s round=%d AcquireSnapshot returned nil", cfg.name, round)
		}
		heldModel = oracle.Current().Clone()

		statsBefore := db.Stats()
		rolloversBefore := statUint64(t, statsBefore, "treedb.cache.cow.rollovers_total")
		handoffsBefore := statUint64(t, statsBefore, "treedb.cache.cow.handoffs_total")

		// Pressure burst: issue async writes/deletes/batches (avoiding sync-write
		// checkpoints) with enough payload volume across generations/shards to
		// trigger COW pressure-watermark rollover and drain while heldSnap is
		// pinned, before any explicit Checkpoint().
		for i := 0; i < burstKeys; i++ {
			k := keyPool[rng.Intn(len(keyPool))]
			roll := rng.Intn(100)
			switch {
			case roll < 60:
				v := pickVal(round, i)
				if err := db.Set(k, v); err != nil {
					t.Fatalf("%s round=%d op=%d Set(%q): %v", cfg.name, round, i, k, err)
				}
				oracle.RecordSet(k, v, durableByProfile)
			case roll < 75:
				if err := db.Delete(k); err != nil {
					t.Fatalf("%s round=%d op=%d Delete(%q): %v", cfg.name, round, i, k, err)
				}
				oracle.RecordDelete(k, durableByProfile)
			default:
				// Atomic async batch of 3..6 mutations.
				nSub := 3 + rng.Intn(4)
				b := db.NewBatch()
				batchOps := make([]storagefuzz.BatchOp, 0, nSub)
				for j := 0; j < nSub; j++ {
					bk := keyPool[rng.Intn(len(keyPool))]
					if rng.Intn(4) == 0 {
						if err := b.Delete(bk); err != nil {
							_ = b.Close()
							t.Fatalf("%s round=%d op=%d Batch.Delete: %v", cfg.name, round, i, err)
						}
						batchOps = append(batchOps, storagefuzz.BatchOp{Kind: storagefuzz.BatchDelete, Key: bk})
					} else {
						desc := storagefuzz.ValueDesc{
							Class:   storagefuzz.ValVLogMedium,
							Pattern: storagefuzz.ValuePattern(rng.Intn(3)),
							Seed:    uint16(seed + int64(round*4099+i*31+j)),
							Length:  uint32(1024 + rng.Intn(3072)),
						}
						if err := b.Set(bk, desc.Materialize()); err != nil {
							_ = b.Close()
							t.Fatalf("%s round=%d op=%d Batch.Set: %v", cfg.name, round, i, err)
						}
						batchOps = append(batchOps, storagefuzz.BatchOp{Kind: storagefuzz.BatchSet, Key: bk, Value: desc})
					}
				}
				wErr := b.Write()
				if cerr := b.Close(); cerr != nil {
					t.Fatalf("%s round=%d op=%d Batch.Close: %v", cfg.name, round, i, cerr)
				}
				if wErr != nil {
					t.Fatalf("%s round=%d op=%d Batch.Write: %v", cfg.name, round, i, wErr)
				}
				oracle.RecordBatch(batchOps, durableByProfile)
			}
		}

		// Assert that pressure-triggered COW rollover/drain actually occurred
		// while the snapshot was pinned, before calling explicit Checkpoint().
		evictionObserved := false
		deadline := time.Now().Add(2 * time.Second)
		for {
			statsNow := db.Stats()
			rolloversNow := statUint64(t, statsNow, "treedb.cache.cow.rollovers_total")
			handoffsNow := statUint64(t, statsNow, "treedb.cache.cow.handoffs_total")
			if rolloversNow > rolloversBefore && handoffsNow > handoffsBefore {
				evictionObserved = true
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s round=%d expected COW pressure rollover+drain before Checkpoint while snapshot pinned (rollovers %d->%d, handoffs %d->%d)",
					cfg.name, round, rolloversBefore, rolloversNow, handoffsBefore, handoffsNow)
			}
			time.Sleep(10 * time.Millisecond)
		}
		if !evictionObserved {
			t.Fatalf("%s round=%d COW pressure eviction not observed", cfg.name, round)
		}

		// Verify live DB and pinned snapshot before explicit Checkpoint().
		if err := oracle.ValidateRecovered(dumpDBMap(t, db), storagefuzz.RecoveryClean); err != nil {
			t.Fatalf("%s round=%d live parity mismatch: %v", cfg.name, round, err)
		}
		if heldSnap != nil {
			verifySnapshot(t, heldSnapshot{snap: heldSnap, model: heldModel}, nil, nil, fmt.Sprintf("%s round=%d pre-checkpoint snap", cfg.name, round))
		}

		// Explicit checkpoint under pinned snapshot.
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("%s round=%d Checkpoint: %v", cfg.name, round, err)
		}
		oracle.RecordBarrier(fmt.Sprintf("round=%d/Checkpoint", round))

		if heldSnap != nil {
			verifySnapshot(t, heldSnapshot{snap: heldSnap, model: heldModel}, nil, nil, fmt.Sprintf("%s round=%d post-checkpoint snap", cfg.name, round))
			closeHeldSnap()
		}

		// Clean close and reopen every round to verify pressure-evicted state
		// and checkpoint durability across reopen.
		if err := db.Close(); err != nil {
			t.Fatalf("%s round=%d Close: %v", cfg.name, round, err)
		}
		db = nil
		oracle.RecordBarrier(fmt.Sprintf("round=%d/Close", round))

		db = openAndVerifyCOW(t, dir, cfg)
		if err := oracle.ValidateRecovered(dumpDBMap(t, db), storagefuzz.RecoveryClean); err != nil {
			t.Fatalf("%s round=%d post-reopen parity mismatch: %v", cfg.name, round, err)
		}
	}

	// Execute a full generated Program on the same DB dir, handling every
	// OpKind (including Batch, Get, and Snapshot slots) rather than skipping them.
	genCfg := storagefuzz.DefaultGenConfig()
	genCfg.MaxOps = 32
	genCfg.KeySpace = 20
	genCfg.AllowReopen = true
	rawProg := storagefuzz.GenerateProgram(seed+777, genCfg)
	prog, err := storagefuzz.DecodeProgram(rawProg)
	if err != nil {
		t.Fatalf("%s DecodeProgram: %v", cfg.name, err)
	}

	var progSnaps [storagefuzz.NumSnapshotSlots]heldSnapshot
	closeProgSnaps := func() {
		for i := range progSnaps {
			if progSnaps[i].snap != nil {
				if err := progSnaps[i].snap.Close(); err != nil {
					t.Errorf("%s prog snap[%d].Close: %v", cfg.name, i, err)
				}
				progSnaps[i] = heldSnapshot{}
			}
		}
	}
	defer closeProgSnaps()

	for step, op := range prog.Ops {
		switch op.Kind {
		case storagefuzz.OpSet:
			v := op.Value.Materialize()
			if err := db.Set(op.Key, v); err != nil {
				t.Fatalf("%s prog step %d Set: %v", cfg.name, step, err)
			}
			oracle.RecordSet(op.Key, v, durableByProfile)
		case storagefuzz.OpSetSync:
			v := op.Value.Materialize()
			if err := db.SetSync(op.Key, v); err != nil {
				t.Fatalf("%s prog step %d SetSync: %v", cfg.name, step, err)
			}
			oracle.RecordSet(op.Key, v, true)
		case storagefuzz.OpDelete:
			if err := db.Delete(op.Key); err != nil {
				t.Fatalf("%s prog step %d Delete: %v", cfg.name, step, err)
			}
			oracle.RecordDelete(op.Key, durableByProfile)
		case storagefuzz.OpDeleteSync:
			if err := db.DeleteSync(op.Key); err != nil {
				t.Fatalf("%s prog step %d DeleteSync: %v", cfg.name, step, err)
			}
			oracle.RecordDelete(op.Key, true)
		case storagefuzz.OpDeleteRange:
			s, e := op.RangeBounds()
			err := db.DeleteRange(s, e)
			if err != nil {
				if errors.Is(err, caching.ErrCOWUnsupported) || errors.Is(err, treedb.ErrBatchDeleteRangeTooLarge) {
					continue
				}
				t.Fatalf("%s prog step %d DeleteRange: %v", cfg.name, step, err)
			}
			oracle.RecordDeleteRange(s, e, durableByProfile)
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
				var subErr error
				switch sub.Kind {
				case storagefuzz.BatchSet:
					subErr = b.Set(sub.Key, sub.Value.Materialize())
				case storagefuzz.BatchDelete:
					subErr = b.Delete(sub.Key)
				case storagefuzz.BatchDeleteRange:
					s, e := sub.RangeBounds()
					subErr = b.DeleteRange(s, e)
				}
				if subErr != nil {
					if sub.Kind == storagefuzz.BatchDeleteRange && (errors.Is(subErr, caching.ErrCOWUnsupported) || errors.Is(subErr, treedb.ErrBatchDeleteRangeTooLarge)) {
						skipBatch = true
						break
					}
					_ = b.Close()
					t.Fatalf("%s prog step %d Batch sub[%d]: %v", cfg.name, step, j, subErr)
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
			if cerr := b.Close(); cerr != nil {
				t.Fatalf("%s prog step %d Batch.Close: %v", cfg.name, step, cerr)
			}
			if wErr != nil {
				if hasDeleteRange && (errors.Is(wErr, caching.ErrCOWUnsupported) || errors.Is(wErr, treedb.ErrBatchDeleteRangeTooLarge)) {
					continue
				}
				t.Fatalf("%s prog step %d Batch.Write(sync=%v): %v", cfg.name, step, op.Sync, wErr)
			}
			oracle.RecordBatch(op.BatchOps, op.Sync || durableByProfile)
		case storagefuzz.OpGet:
			got, err := db.Get(op.Key)
			if err != nil {
				t.Fatalf("%s prog step %d Get(%q): %v", cfg.name, step, op.Key, err)
			}
			has, err := db.Has(op.Key)
			if err != nil {
				t.Fatalf("%s prog step %d Has(%q): %v", cfg.name, step, op.Key, err)
			}
			want, ok := oracle.Current().Get(op.Key)
			if !ok {
				if got != nil || has {
					t.Fatalf("%s prog step %d Get(%q)=%#v Has=%v want absent", cfg.name, step, op.Key, got, has)
				}
			} else if !has || got == nil || !bytes.Equal(got, want) {
				t.Fatalf("%s prog step %d Get(%q) has=%v len=%d want len=%d", cfg.name, step, op.Key, has, len(got), len(want))
			}
		case storagefuzz.OpAcquireSnapshot:
			slot := int(op.SnapSlot % storagefuzz.NumSnapshotSlots)
			if progSnaps[slot].snap != nil {
				if err := progSnaps[slot].snap.Close(); err != nil {
					t.Fatalf("%s prog step %d close prev snap[%d]: %v", cfg.name, step, slot, err)
				}
				progSnaps[slot] = heldSnapshot{}
			}
			s := db.AcquireSnapshot()
			if s == nil {
				t.Fatalf("%s prog step %d AcquireSnapshot returned nil", cfg.name, step)
			}
			progSnaps[slot] = heldSnapshot{snap: s, model: oracle.Current().Clone()}
			start, end := op.RangeBounds()
			verifySnapshot(t, progSnaps[slot], start, end, fmt.Sprintf("%s prog step %d acquire snap[%d]", cfg.name, step, slot))
		case storagefuzz.OpVerifySnapshot:
			slot := int(op.SnapSlot % storagefuzz.NumSnapshotSlots)
			if progSnaps[slot].snap != nil {
				start, end := op.RangeBounds()
				verifySnapshot(t, progSnaps[slot], start, end, fmt.Sprintf("%s prog step %d verify snap[%d]", cfg.name, step, slot))
			}
		case storagefuzz.OpReleaseSnapshot:
			slot := int(op.SnapSlot % storagefuzz.NumSnapshotSlots)
			if progSnaps[slot].snap != nil {
				verifySnapshot(t, progSnaps[slot], nil, nil, fmt.Sprintf("%s prog step %d pre-release snap[%d]", cfg.name, step, slot))
				if err := progSnaps[slot].snap.Close(); err != nil {
					t.Fatalf("%s prog step %d snap[%d].Close: %v", cfg.name, step, slot, err)
				}
				progSnaps[slot] = heldSnapshot{}
			}
		case storagefuzz.OpCheckpoint:
			if err := db.Checkpoint(); err != nil {
				t.Fatalf("%s prog step %d Checkpoint: %v", cfg.name, step, err)
			}
			oracle.RecordBarrier("prog/Checkpoint")
			for i := range progSnaps {
				if progSnaps[i].snap != nil {
					verifySnapshot(t, progSnaps[i], nil, nil, fmt.Sprintf("%s prog step %d post-checkpoint snap[%d]", cfg.name, step, i))
				}
			}
		case storagefuzz.OpCloseAndReopen:
			for i := range progSnaps {
				if progSnaps[i].snap != nil {
					verifySnapshot(t, progSnaps[i], nil, nil, fmt.Sprintf("%s prog step %d pre-reopen snap[%d]", cfg.name, step, i))
				}
			}
			closeProgSnaps()
			if err := db.Close(); err != nil {
				t.Fatalf("%s prog step %d Close: %v", cfg.name, step, err)
			}
			db = nil
			oracle.RecordBarrier("prog/Close")
			db = openAndVerifyCOW(t, dir, cfg)
			if err := oracle.ValidateRecovered(dumpDBMap(t, db), storagefuzz.RecoveryClean); err != nil {
				t.Fatalf("%s prog step %d reopen mismatch: %v", cfg.name, step, err)
			}
		default:
			t.Fatalf("%s prog step %d unhandled OpKind %v", cfg.name, step, op.Kind)
		}
	}

	for i := range progSnaps {
		if progSnaps[i].snap != nil {
			verifySnapshot(t, progSnaps[i], nil, nil, fmt.Sprintf("%s prog final snap[%d]", cfg.name, i))
		}
	}
	closeProgSnaps()

	if err := db.Close(); err != nil {
		t.Fatalf("%s final Close: %v", cfg.name, err)
	}
	db = nil
	oracle.RecordBarrier("FinalClose")

	reopened := openAndVerifyCOW(t, dir, cfg)
	t.Cleanup(func() {
		if reopened != nil {
			_ = reopened.Close()
		}
	})
	if err := oracle.ValidateRecovered(dumpDBMap(t, reopened), storagefuzz.RecoveryClean); err != nil {
		t.Fatalf("%s final reopen mismatch: %v", cfg.name, err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("%s final reopened Close: %v", cfg.name, err)
	}
	reopened = nil
}

func TestCOWPressureEvictionFuzz(t *testing.T) {
	stress := os.Getenv("TREEDB_STORAGEFUZZ_STRESS") == "1"
	limits := tightCOWPressureLimits()

	configs := []cowPressureConfig{
		{
			name:             "cow_btree/durable/zstd",
			profile:          treedb.ProfileCommandWALDurable,
			memtableMode:     "cow_btree",
			compression:      treedb.ValueLogCompressionBlock,
			blockCodec:       treedb.ValueLogBlockZSTD,
			pointerThreshold: 512,
			indexOuterLeaves: true,
			flushThreshold:   16 << 10,
			memtableShards:   2,
			journalLanes:     2,
			limits:           limits,
		},
		{
			name:             "cow_btree/nowal_fast/auto",
			profile:          treedb.ProfileNoWALFast,
			memtableMode:     "cow_btree",
			compression:      treedb.ValueLogCompressionAuto,
			pointerThreshold: 512,
			indexOuterLeaves: true,
			flushThreshold:   16 << 10,
			memtableShards:   2,
			limits:           limits,
		},
		{
			name:             "cow_ordered/relaxed/lz4",
			profile:          treedb.ProfileCommandWALRelaxed,
			memtableMode:     "cow_ordered",
			compression:      treedb.ValueLogCompressionBlock,
			blockCodec:       treedb.ValueLogBlockLZ4,
			pointerThreshold: 512,
			indexOuterLeaves: true,
			flushThreshold:   16 << 10,
			memtableShards:   2,
			journalLanes:     2,
			limits:           limits,
		},
	}

	if stress {
		configs = append(configs,
			cowPressureConfig{
				name:             "cow_btree/relaxed/snappy",
				profile:          treedb.ProfileCommandWALRelaxed,
				memtableMode:     "cow_btree",
				compression:      treedb.ValueLogCompressionBlock,
				blockCodec:       treedb.ValueLogBlockSnappy,
				pointerThreshold: 512,
				indexOuterLeaves: true,
				flushThreshold:   16 << 10,
				memtableShards:   2,
				journalLanes:     4,
				limits:           limits,
			},
			cowPressureConfig{
				name:             "cow_ordered/durable/zstd",
				profile:          treedb.ProfileCommandWALDurable,
				memtableMode:     "cow_ordered",
				compression:      treedb.ValueLogCompressionBlock,
				blockCodec:       treedb.ValueLogBlockZSTD,
				pointerThreshold: 512,
				indexOuterLeaves: true,
				flushThreshold:   16 << 10,
				memtableShards:   2,
				journalLanes:     4,
				limits:           limits,
			},
			cowPressureConfig{
				name:             "cow_ordered/nowal_fast/auto",
				profile:          treedb.ProfileNoWALFast,
				memtableMode:     "cow_ordered",
				compression:      treedb.ValueLogCompressionAuto,
				pointerThreshold: 512,
				indexOuterLeaves: true,
				flushThreshold:   16 << 10,
				memtableShards:   2,
				limits:           limits,
			},
		)
	}

	rounds := 1
	burstKeys := 180
	if stress {
		rounds = 3
		burstKeys = 240
	}

	for i, cfg := range configs {
		cfg := cfg
		seed := int64(643400 + i*37)
		t.Run(cfg.name, func(t *testing.T) {
			runCOWPressureScenario(t, cfg, seed, rounds, burstKeys)
		})
	}
}

func runCOWConcurrentRaceChaos(t *testing.T, cfg cowPressureConfig, seed int64, workers, opsPerWorker int) {
	t.Helper()
	defer goleak.VerifyNone(t,
		goleak.IgnoreCurrent(),
		goleak.IgnoreAnyFunction("github.com/snissn/gomap/TreeDB/internal/memtable.(*HashSortedIndexer).sharedLoop"),
	)

	dir := t.TempDir()
	db := openAndVerifyCOW(t, dir, cfg)
	closed := false
	defer func() {
		if !closed {
			_ = db.Close()
		}
	}()

	workerModels := make([]*storagefuzz.Model, workers)
	for i := range workerModels {
		workerModels[i] = storagefuzz.NewModel()
	}

	const numSharedKeys = 4
	sharedKeyNames := make([]string, numSharedKeys)
	sharedInitial := make(map[string]sharedStateVal, numSharedKeys)
	for i := 0; i < numSharedKeys; i++ {
		sk := fmt.Sprintf("shared/k%02d", i)
		sharedKeyNames[i] = sk
		sharedInitial[sk] = sharedStateVal{present: false}
	}

	// Seed baseline keys and pin a long-lived snapshot across concurrent chaos.
	baselineModel := storagefuzz.NewModel()
	for i := 0; i < 16; i++ {
		k := []byte(fmt.Sprintf("base/k%02d", i))
		v := (storagefuzz.ValueDesc{
			Class:   storagefuzz.ValVLogSmall,
			Pattern: storagefuzz.ValPatternStructured,
			Seed:    uint16(seed + int64(i)),
			Length:  256,
		}).Materialize()
		if err := db.SetSync(k, v); err != nil {
			t.Fatalf("%s seed SetSync: %v", cfg.name, err)
		}
		baselineModel.Set(k, v)
	}
	heldSnap := db.AcquireSnapshot()
	if heldSnap == nil {
		t.Fatalf("%s AcquireSnapshot returned nil", cfg.name)
	}
	defer func() {
		if heldSnap != nil {
			_ = heldSnap.Close()
		}
	}()

	var (
		logicalClock atomic.Uint64
		sharedMu     sync.Mutex
		sharedWrites []sharedWriteRecord
		sharedReads  []sharedReadRecord
		errMu        sync.Mutex
		firstErr     error
		stopBg       atomic.Bool
	)
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
	}

	// Concurrent reader goroutines (forward/reverse iterators + short snapshots).
	var bgWG sync.WaitGroup
	bgWG.Add(2)
	go func() {
		defer bgWG.Done()
		for n := 0; !stopBg.Load(); n++ {
			if err := scanCheckMonotonic(db, nil, nil, n%2 == 1); err != nil {
				recordErr(fmt.Errorf("bg scan %d: %w", n, err))
				return
			}
			if n%3 == 0 {
				snap := db.AcquireSnapshot()
				if snap != nil {
					if err := scanSnapCheckMonotonic(snap, nil, nil, false); err != nil {
						_ = snap.Close()
						recordErr(fmt.Errorf("bg snap scan %d: %w", n, err))
						return
					}
					if err := snap.Close(); err != nil {
						recordErr(fmt.Errorf("bg snap close %d: %w", n, err))
						return
					}
				}
			}
		}
	}()

	// Concurrent Checkpoint + ValueLogGC maintenance goroutine.
	go func() {
		defer bgWG.Done()
		for n := 0; !stopBg.Load() && n < 4; n++ {
			if err := db.Checkpoint(); err != nil {
				recordErr(fmt.Errorf("bg Checkpoint %d: %w", n, err))
				return
			}
			if _, err := db.ValueLogGC(context.Background(), treedb.ValueLogGCOptions{}); err != nil {
				recordErr(fmt.Errorf("bg ValueLogGC %d: %w", n, err))
				return
			}
		}
	}()

	// Concurrent writer workers operating on disjoint prefixes + linearizable shared keys.
	var succeededWrites atomic.Int64
	var writerWG sync.WaitGroup
	for wid := 0; wid < workers; wid++ {
		writerWG.Add(1)
		go func(w int) {
			defer writerWG.Done()
			rng := rand.New(rand.NewSource(seed + int64(w)*7919))
			prefix := fmt.Sprintf("w%02d/", w)
			model := workerModels[w]
			const keysPerWorker = 24
			for i := 0; i < opsPerWorker; i++ {
				if rng.Intn(6) == 0 {
					// Contended shared key op tracked for exact linearizability verification.
					sk := sharedKeyNames[rng.Intn(len(sharedKeyNames))]
					switch rng.Intn(3) {
					case 0:
						startSeq := logicalClock.Add(1)
						err := db.Delete([]byte(sk))
						endSeq := logicalClock.Add(1)
						if errors.Is(err, memtable.ErrCOWCapacity) {
							time.Sleep(time.Millisecond)
							continue
						}
						if err != nil {
							recordErr(fmt.Errorf("w%d op%d shared Delete: %w", w, i, err))
							return
						}
						succeededWrites.Add(1)
						sharedMu.Lock()
						sharedWrites = append(sharedWrites, sharedWriteRecord{
							key:      sk,
							val:      sharedStateVal{present: false},
							startSeq: startSeq,
							endSeq:   endSeq,
						})
						sharedMu.Unlock()
					case 1:
						sv := (storagefuzz.ValueDesc{
							Class:   storagefuzz.ValVLogSmall,
							Pattern: storagefuzz.ValPatternStructured,
							Seed:    uint16(seed + int64(w*1000+i)),
							Length:  192,
						}).Materialize()
						startSeq := logicalClock.Add(1)
						err := db.Set([]byte(sk), sv)
						endSeq := logicalClock.Add(1)
						if errors.Is(err, memtable.ErrCOWCapacity) {
							time.Sleep(time.Millisecond)
							continue
						}
						if err != nil {
							recordErr(fmt.Errorf("w%d op%d shared Set: %w", w, i, err))
							return
						}
						succeededWrites.Add(1)
						sharedMu.Lock()
						sharedWrites = append(sharedWrites, sharedWriteRecord{
							key:      sk,
							val:      sharedStateVal{present: true, val: sv},
							startSeq: startSeq,
							endSeq:   endSeq,
						})
						sharedMu.Unlock()
					default:
						startSeq := logicalClock.Add(1)
						got, err := db.Get([]byte(sk))
						endSeq := logicalClock.Add(1)
						if err != nil {
							recordErr(fmt.Errorf("w%d op%d shared Get: %w", w, i, err))
							return
						}
						var observed sharedStateVal
						if got != nil {
							cp := make([]byte, len(got))
							copy(cp, got)
							observed = sharedStateVal{present: true, val: cp}
						}
						sharedMu.Lock()
						sharedReads = append(sharedReads, sharedReadRecord{
							key:      sk,
							got:      observed,
							startSeq: startSeq,
							endSeq:   endSeq,
						})
						sharedMu.Unlock()
					}
					continue
				}

				k := []byte(fmt.Sprintf("%sk%03d", prefix, rng.Intn(keysPerWorker)))
				roll := rng.Intn(100)
				switch {
				case roll < 45:
					v := (storagefuzz.ValueDesc{
						Class:   storagefuzz.ValueClass(rng.Intn(4)),
						Pattern: storagefuzz.ValuePattern(rng.Intn(3)),
						Seed:    uint16(seed + int64(w*4099+i)),
						Length:  uint32(1 + rng.Intn(1536)),
					}).Materialize()
					if err := db.Set(k, v); errors.Is(err, memtable.ErrCOWCapacity) {
						time.Sleep(time.Millisecond)
						continue
					} else if err != nil {
						recordErr(fmt.Errorf("w%d op%d Set: %w", w, i, err))
						return
					}
					succeededWrites.Add(1)
					model.Set(k, v)
				case roll < 60:
					v := (storagefuzz.ValueDesc{
						Class:   storagefuzz.ValVLogMedium,
						Pattern: storagefuzz.ValPatternCompressible,
						Seed:    uint16(seed + int64(w*4099+i)),
						Length:  1024,
					}).Materialize()
					if err := db.SetSync(k, v); errors.Is(err, memtable.ErrCOWCapacity) {
						time.Sleep(time.Millisecond)
						continue
					} else if err != nil {
						recordErr(fmt.Errorf("w%d op%d SetSync: %w", w, i, err))
						return
					}
					succeededWrites.Add(1)
					model.Set(k, v)
				case roll < 75:
					if err := db.Delete(k); errors.Is(err, memtable.ErrCOWCapacity) {
						time.Sleep(time.Millisecond)
						continue
					} else if err != nil {
						recordErr(fmt.Errorf("w%d op%d Delete: %w", w, i, err))
						return
					}
					succeededWrites.Add(1)
					model.Delete(k)
				case roll < 85:
					b := db.NewBatch()
					var ops []storagefuzz.BatchOp
					for j := 0; j < 3; j++ {
						bk := []byte(fmt.Sprintf("%sk%03d", prefix, rng.Intn(keysPerWorker)))
						if rng.Intn(3) == 0 {
							if err := b.Delete(bk); err != nil {
								_ = b.Close()
								recordErr(fmt.Errorf("w%d op%d Batch.Delete: %w", w, i, err))
								return
							}
							ops = append(ops, storagefuzz.BatchOp{Kind: storagefuzz.BatchDelete, Key: bk})
						} else {
							desc := storagefuzz.ValueDesc{
								Class:   storagefuzz.ValVLogSmall,
								Pattern: storagefuzz.ValPatternIncompressible,
								Seed:    uint16(seed + int64(w*4099+i*7+j)),
								Length:  256,
							}
							if err := b.Set(bk, desc.Materialize()); err != nil {
								_ = b.Close()
								recordErr(fmt.Errorf("w%d op%d Batch.Set: %w", w, i, err))
								return
							}
							ops = append(ops, storagefuzz.BatchOp{Kind: storagefuzz.BatchSet, Key: bk, Value: desc})
						}
					}
					var wErr error
					if i%2 == 0 {
						wErr = b.WriteSync()
					} else {
						wErr = b.Write()
					}
					if cerr := b.Close(); cerr != nil {
						recordErr(fmt.Errorf("w%d op%d Batch.Close: %w", w, i, cerr))
						return
					}
					if errors.Is(wErr, memtable.ErrCOWCapacity) {
						time.Sleep(time.Millisecond)
						continue
					}
					if wErr != nil {
						recordErr(fmt.Errorf("w%d op%d Batch.Write: %w", w, i, wErr))
						return
					}
					succeededWrites.Add(1)
					model.ApplyBatch(ops)
				default:
					got, err := db.Get(k)
					if err != nil {
						recordErr(fmt.Errorf("w%d op%d Get: %w", w, i, err))
						return
					}
					want, ok := model.Get(k)
					if !ok {
						if got != nil {
							recordErr(fmt.Errorf("w%d op%d Get(%q) got len=%d want absent", w, i, k, len(got)))
							return
						}
					} else if got == nil || !bytes.Equal(got, want) {
						recordErr(fmt.Errorf("w%d op%d Get(%q) mismatch got len=%d want len=%d", w, i, k, len(got), len(want)))
						return
					}
				}
			}
		}(wid)
	}

	writerWG.Wait()
	stopBg.Store(true)
	bgWG.Wait()

	if firstErr != nil {
		t.Fatalf("%s concurrent chaos error: %v", cfg.name, firstErr)
	}
	if succeededWrites.Load() == 0 {
		t.Fatalf("%s expected >0 writes to succeed under COW pressure", cfg.name)
	}

	// Held snapshot must still observe the exact baseline state prior to chaos.
	verifySnapshot(t, heldSnapshot{snap: heldSnap, model: baselineModel}, nil, nil, cfg.name+"/held_snap")
	if err := heldSnap.Close(); err != nil {
		t.Fatalf("%s heldSnap.Close: %v", cfg.name, err)
	}
	heldSnap = nil

	// Verify linearizability of every contended shared key using the shared
	// history checker from race_test.go, then capture the validated shared-key
	// states from barrierSnap so live and reopened iterators are checked
	// against one unified authoritative model (including shared/ keys).
	barrierSnap := db.AcquireSnapshot()
	if barrierSnap == nil {
		t.Fatalf("%s barrier AcquireSnapshot returned nil", cfg.name)
	}
	t.Cleanup(func() {
		if barrierSnap != nil {
			_ = barrierSnap.Close()
		}
	})
	verifySharedLinearizability(t, 0, sharedKeyNames, sharedInitial, sharedWrites, sharedReads, barrierSnap)

	expectedFullModel := storagefuzz.NewModel()
	for k, v := range baselineModel.SnapshotMap() {
		expectedFullModel.Set([]byte(k), v)
	}
	for _, wm := range workerModels {
		for k, v := range wm.SnapshotMap() {
			expectedFullModel.Set([]byte(k), v)
		}
	}
	for _, sk := range sharedKeyNames {
		got, err := barrierSnap.Get([]byte(sk))
		if errors.Is(err, treedb.ErrKeyNotFound) {
			continue
		}
		if err != nil {
			t.Fatalf("%s barrierSnap.Get(%q): %v", cfg.name, sk, err)
		}
		expectedFullModel.Set([]byte(sk), got)
	}

	if err := barrierSnap.Close(); err != nil {
		t.Fatalf("%s barrierSnap.Close: %v", cfg.name, err)
	}
	barrierSnap = nil

	// Verify exact full-map parity live (including validated shared/ keys).
	liveMap := dumpDBMap(t, db)
	if err := expectedFullModel.EqualMap(liveMap); err != nil {
		t.Fatalf("%s live full-map parity mismatch: %v", cfg.name, err)
	}

	// Clean close + reopen and verify exact full-map parity against the same
	// authoritative expectedFullModel.
	if err := db.Close(); err != nil {
		t.Fatalf("%s Close: %v", cfg.name, err)
	}
	closed = true

	reopened := openAndVerifyCOW(t, dir, cfg)
	t.Cleanup(func() {
		if reopened != nil {
			_ = reopened.Close()
		}
	})
	reopenMap := dumpDBMap(t, reopened)
	if err := expectedFullModel.EqualMap(reopenMap); err != nil {
		t.Fatalf("%s post-reopen mismatch vs authoritative model: %v", cfg.name, err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("%s reopened Close: %v", cfg.name, err)
	}
	reopened = nil
}

func TestCOWConcurrentRaceChaos(t *testing.T) {
	stress := os.Getenv("TREEDB_STORAGEFUZZ_STRESS") == "1"
	limits := tightCOWPressureLimits()

	configs := []cowPressureConfig{
		{
			name:             "cow_btree/relaxed",
			profile:          treedb.ProfileCommandWALRelaxed,
			memtableMode:     "cow_btree",
			compression:      treedb.ValueLogCompressionAuto,
			pointerThreshold: 64,
			indexOuterLeaves: true,
			flushThreshold:   32 << 10,
			memtableShards:   2,
			journalLanes:     2,
			limits:           limits,
		},
		{
			name:             "cow_ordered/durable",
			profile:          treedb.ProfileCommandWALDurable,
			memtableMode:     "cow_ordered",
			compression:      treedb.ValueLogCompressionBlock,
			blockCodec:       treedb.ValueLogBlockLZ4,
			pointerThreshold: 64,
			indexOuterLeaves: true,
			flushThreshold:   32 << 10,
			memtableShards:   2,
			journalLanes:     2,
			limits:           limits,
		},
	}

	if stress {
		configs = append(configs,
			cowPressureConfig{
				name:             "cow_btree/durable",
				profile:          treedb.ProfileCommandWALDurable,
				memtableMode:     "cow_btree",
				compression:      treedb.ValueLogCompressionBlock,
				blockCodec:       treedb.ValueLogBlockZSTD,
				pointerThreshold: 64,
				indexOuterLeaves: true,
				flushThreshold:   32 << 10,
				memtableShards:   2,
				journalLanes:     4,
				limits:           limits,
			},
			cowPressureConfig{
				name:             "cow_btree/nowal_fast",
				profile:          treedb.ProfileNoWALFast,
				memtableMode:     "cow_btree",
				compression:      treedb.ValueLogCompressionAuto,
				pointerThreshold: 64,
				indexOuterLeaves: true,
				flushThreshold:   32 << 10,
				memtableShards:   2,
				limits:           limits,
			},
			cowPressureConfig{
				name:             "cow_ordered/relaxed",
				profile:          treedb.ProfileCommandWALRelaxed,
				memtableMode:     "cow_ordered",
				compression:      treedb.ValueLogCompressionAuto,
				pointerThreshold: 64,
				indexOuterLeaves: true,
				flushThreshold:   32 << 10,
				memtableShards:   2,
				journalLanes:     4,
				limits:           limits,
			},
			cowPressureConfig{
				name:             "cow_ordered/nowal_fast",
				profile:          treedb.ProfileNoWALFast,
				memtableMode:     "cow_ordered",
				compression:      treedb.ValueLogCompressionAuto,
				pointerThreshold: 64,
				indexOuterLeaves: true,
				flushThreshold:   32 << 10,
				memtableShards:   2,
				limits:           limits,
			},
		)
	}

	workers := 4
	opsPerWorker := 48
	if stress {
		workers = 6
		opsPerWorker = 140
	}

	for i, cfg := range configs {
		cfg := cfg
		seed := int64(643450 + i*101)
		t.Run(cfg.name, func(t *testing.T) {
			runCOWConcurrentRaceChaos(t, cfg, seed, workers, opsPerWorker)
		})
	}
}

// =============================================================================
// Stateful PITR Backup / Restore Fuzz
// =============================================================================

func openPITRBackendDB(t testing.TB, dir string) *treedbdb.DB {
	t.Helper()
	cfg, _, err := treedbdb.LoadFormatConfig(dir)
	if err != nil {
		t.Fatalf("LoadFormatConfig(%s): %v", dir, err)
	}
	if !slices.Contains(cfg.RequiredFeatures, treedbdb.RequiredFeatureCommandWALV2) {
		cfg.RequiredFeatures = append(cfg.RequiredFeatures, treedbdb.RequiredFeatureCommandWALV2)
	}
	if err := treedbdb.SaveFormatConfig(dir, cfg); err != nil {
		t.Fatalf("SaveFormatConfig(%s): %v", dir, err)
	}
	opts := treedbdb.Options{
		Dir:                    dir,
		DisableBackgroundPrune: true,
	}
	database, err := treedbdb.Open(opts)
	if err != nil {
		t.Fatalf("db.Open(%s): %v", dir, err)
	}
	return database
}

func dumpBackendDBMap(t testing.TB, database *treedbdb.DB) map[string][]byte {
	t.Helper()
	it, err := database.Iterator(nil, nil)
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
			t.Fatalf("backend Iterator duplicate/out-of-order key: prev=%q cur=%q", prevKey, rawKey)
		}
		prevKey = append(prevKey[:0], rawKey...)
		hasPrev = true
		v := it.Value()
		if len(v) == 0 {
			gotVal, gerr := database.Get(rawKey)
			if gerr != nil {
				t.Fatalf("backend Get(%q): %v", rawKey, gerr)
			}
			if gotVal == nil || len(gotVal) != 0 {
				t.Fatalf("backend Get(%q) for empty key returned %#v, want []byte{}", rawKey, gotVal)
			}
			out[string(rawKey)] = []byte{}
		} else {
			cp := make([]byte, len(v))
			copy(cp, v)
			out[string(rawKey)] = cp
		}
		it.Next()
	}
	if err := it.Error(); err != nil {
		t.Fatalf("backend Iterator error: %v", err)
	}
	return out
}

func runPITRStatefulSeed(t *testing.T, seed int64, steps int) {
	t.Helper()
	rng := rand.New(rand.NewSource(seed))
	srcDir := t.TempDir()
	database := openPITRBackendDB(t, srcDir)
	t.Cleanup(func() {
		if database != nil {
			_ = database.Close()
		}
	})

	oracle := storagefuzz.NewHistoryOracle()
	modelsByLSN := map[uint64]*storagefuzz.Model{
		0: oracle.Current().Clone(),
	}
	lastRecordedLSN := uint64(0)

	recordLSNModel := func(step int, lsn uint64) {
		t.Helper()
		cur := oracle.Current().Clone()
		if existing, exists := modelsByLSN[lsn]; exists {
			if err := existing.EqualMap(cur.SnapshotMap()); err != nil {
				t.Fatalf("seed=%d step=%d conflicting model state recorded at duplicate LSN=%d: %v", seed, step, lsn, err)
			}
		} else {
			modelsByLSN[lsn] = cur
		}
		if lsn < lastRecordedLSN {
			t.Fatalf("seed=%d step=%d LSN regressed: got %d after %d", seed, step, lsn, lastRecordedLSN)
		}
		lastRecordedLSN = lsn
	}

	const keySpace = 20
	keys := make([][]byte, keySpace)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("pitr/%02d/k%03d", i%4, i))
	}

	applyStepMutation := func(step int) uint64 {
		// Alternate between point SetSync (empty/inline/medium payloads within
		// backend inline threshold) and atomic Batch.WriteSync (Sets, Deletes,
		// and DeleteRanges).
		if rng.Intn(3) == 0 {
			k := keys[rng.Intn(len(keys))]
			v := (storagefuzz.ValueDesc{
				Class:   storagefuzz.ValVLogSmall,
				Pattern: storagefuzz.ValuePattern(rng.Intn(3)),
				Seed:    uint16(seed + int64(step*131)),
				Length:  uint32(128 + rng.Intn(256)),
			}).Materialize()
			if err := database.SetSync(k, v); err != nil {
				t.Fatalf("seed=%d step=%d SetSync: %v", seed, step, err)
			}
			oracle.RecordSet(k, v, true)
			lsn := database.State().AppliedCommandLSN
			recordLSNModel(step, lsn)
			return lsn
		}

		b := database.NewBatch()
		nSub := 1 + rng.Intn(4)
		ops := make([]storagefuzz.BatchOp, 0, nSub)
		for j := 0; j < nSub; j++ {
			k := keys[rng.Intn(len(keys))]
			roll := rng.Intn(10)
			switch {
			case roll < 6:
				cls := storagefuzz.ValInline
				length := uint32(1 + rng.Intn(32))
				if rng.Intn(4) == 0 {
					cls = storagefuzz.ValEmpty
					length = 0
				}
				desc := storagefuzz.ValueDesc{
					Class:   cls,
					Pattern: storagefuzz.ValuePattern(rng.Intn(3)),
					Seed:    uint16(seed + int64(step*97+j)),
					Length:  length,
				}
				if err := b.Set(k, desc.Materialize()); err != nil {
					_ = b.Close()
					t.Fatalf("seed=%d step=%d Batch.Set: %v", seed, step, err)
				}
				ops = append(ops, storagefuzz.BatchOp{Kind: storagefuzz.BatchSet, Key: k, Value: desc})
			case roll < 9:
				if err := b.Delete(k); err != nil {
					_ = b.Close()
					t.Fatalf("seed=%d step=%d Batch.Delete: %v", seed, step, err)
				}
				ops = append(ops, storagefuzz.BatchOp{Kind: storagefuzz.BatchDelete, Key: k})
			default:
				a := keys[rng.Intn(len(keys))]
				c := keys[rng.Intn(len(keys))]
				if bytes.Compare(a, c) > 0 {
					a, c = c, a
				}
				if err := b.DeleteRange(a, c); err != nil {
					_ = b.Close()
					t.Fatalf("seed=%d step=%d Batch.DeleteRange: %v", seed, step, err)
				}
				ops = append(ops, storagefuzz.BatchOp{
					Kind:     storagefuzz.BatchDeleteRange,
					Start:    a,
					End:      c,
					HasStart: true,
					HasEnd:   true,
				})
			}
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			t.Fatalf("seed=%d step=%d Batch.WriteSync: %v", seed, step, err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("seed=%d step=%d Batch.Close: %v", seed, step, err)
		}
		oracle.RecordBatch(ops, true)
		lsn := database.State().AppliedCommandLSN
		recordLSNModel(step, lsn)
		return lsn
	}

	verifyRestoreAt := func(archiveDir string, manifest treedbdb.PITRManifest, targetLSN uint64, label string) {
		t.Helper()
		restoreDir := filepath.Join(t.TempDir(), "restore-"+label)
		wantLSN := targetLSN
		if wantLSN == 0 {
			wantLSN = manifest.MaxLSN
		}
		res, err := treedbdb.RestorePITRBackup(archiveDir, restoreDir, treedbdb.PITRRestoreOptions{
			TargetLSN: targetLSN,
		})
		if wantLSN >= manifest.BaseLSN && !rootpublication.StableRelativeNamespaceSupported() {
			if !errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) {
				t.Fatalf("%s: expected ErrNamespacePersistenceUnsupported on unsupported namespace, got %v", label, err)
			}
			if _, statErr := os.Stat(restoreDir); !os.IsNotExist(statErr) {
				t.Fatalf("%s: partial target state left behind on unsupported namespace: %v", label, statErr)
			}
			return
		}
		if err != nil {
			t.Fatalf("%s: RestorePITRBackup(target=%d, base=%d, minWAL=%d, max=%d): %v",
				label, targetLSN, manifest.BaseLSN, manifest.MinWALLSN, manifest.MaxLSN, err)
		}
		if res.RestoredLSN != wantLSN {
			t.Fatalf("%s: RestoredLSN=%d want %d", label, res.RestoredLSN, wantLSN)
		}

		wantModel, ok := modelsByLSN[wantLSN]
		if !ok {
			t.Fatalf("%s: missing oracle model for LSN=%d", label, wantLSN)
		}

		// Open restored DB, register immediate cleanup, verify exact LSN and KV state.
		restored, err := treedbdb.Open(treedbdb.Options{
			Dir:                    restoreDir,
			DisableBackgroundPrune: true,
		})
		if err != nil {
			t.Fatalf("%s: Open restored DB: %v", label, err)
		}
		t.Cleanup(func() {
			if restored != nil {
				_ = restored.Close()
			}
		})
		if gotLSN := restored.State().AppliedCommandLSN; gotLSN != wantLSN {
			t.Fatalf("%s: restored AppliedCommandLSN=%d want %d", label, gotLSN, wantLSN)
		}
		gotMap := dumpBackendDBMap(t, restored)
		if err := wantModel.EqualMap(gotMap); err != nil {
			t.Fatalf("%s: restored state mismatch at LSN %d: %v", label, wantLSN, err)
		}

		// Perform post-restore writes, checkpoint, close, and reopen to verify
		// the restored DB is fully writable and durable.
		postModel := wantModel.Clone()
		postKey := []byte(fmt.Sprintf("post-restore/%s/k1", label))
		postVal := bytes.Repeat([]byte("post-restore-payload-"), 12)
		if err := restored.SetSync(postKey, postVal); err != nil {
			t.Fatalf("%s: post-restore SetSync: %v", label, err)
		}
		postModel.Set(postKey, postVal)
		if err := restored.Checkpoint(); err != nil {
			t.Fatalf("%s: post-restore Checkpoint: %v", label, err)
		}
		if err := restored.Close(); err != nil {
			t.Fatalf("%s: post-restore Close: %v", label, err)
		}
		restored = nil

		reopened, err := treedbdb.Open(treedbdb.Options{
			Dir:                    restoreDir,
			DisableBackgroundPrune: true,
		})
		if err != nil {
			t.Fatalf("%s: post-restore reopen: %v", label, err)
		}
		t.Cleanup(func() {
			if reopened != nil {
				_ = reopened.Close()
			}
		})
		if err := postModel.EqualMap(dumpBackendDBMap(t, reopened)); err != nil {
			t.Fatalf("%s: post-restore reopened state mismatch: %v", label, err)
		}
		if err := reopened.Close(); err != nil {
			t.Fatalf("%s: post-restore reopened Close: %v", label, err)
		}
		reopened = nil
	}

	type exportedArchive struct {
		dir      string
		manifest treedbdb.PITRManifest
	}
	var archives []exportedArchive

	for step := 1; step <= steps; step++ {
		applyStepMutation(step)

		// Interleave checkpoints (preserving WAL) and PITR backups.
		if step%3 == 0 {
			if err := database.CheckpointWithoutCommandWALCleanup(); err != nil {
				t.Fatalf("seed=%d step=%d CheckpointWithoutCommandWALCleanup: %v", seed, step, err)
			}
			oracle.RecordBarrier(fmt.Sprintf("step=%d/Checkpoint", step))
		}

		if step == steps/2 || step == steps {
			archiveDir := filepath.Join(t.TempDir(), fmt.Sprintf("pitr-archive-s%d-step%d", seed, step))
			manifest, err := treedbdb.ExportPITRBackup(database, archiveDir)
			if err != nil {
				t.Fatalf("seed=%d step=%d ExportPITRBackup: %v", seed, step, err)
			}
			wantMaxLSN := database.State().AppliedCommandLSN
			if manifest.MaxLSN != wantMaxLSN {
				t.Fatalf("seed=%d step=%d manifest.MaxLSN=%d want %d", seed, step, manifest.MaxLSN, wantMaxLSN)
			}
			// Because WAL cleanup was never invoked, the exported archive MUST
			// retain a complete rewindable WAL lineage from LSN 1.
			if manifest.MinWALLSN != 1 {
				t.Fatalf("seed=%d step=%d manifest.MinWALLSN=%d want 1 (rewind lineage unexpectedly truncated)", seed, step, manifest.MinWALLSN)
			}
			if manifest.MaxLSN < 2 {
				t.Fatalf("seed=%d step=%d manifest.MaxLSN=%d want >= 2", seed, step, manifest.MaxLSN)
			}
			archives = append(archives, exportedArchive{dir: archiveDir, manifest: manifest})
		}
	}

	// Verify live DB still matches oracle after all exports and post-backup mutations.
	if err := oracle.ValidateRecovered(dumpBackendDBMap(t, database), storagefuzz.RecoveryClean); err != nil {
		t.Fatalf("seed=%d live DB mismatch after exports: %v", seed, err)
	}

	// Restore every exported archive at required historical rewind targets
	// (LSN 1 and midpoint) as well as BaseLSN and latest (TargetLSN=0).
	for idx, arch := range archives {
		m := arch.manifest
		targets := []uint64{1}
		if mid := m.MaxLSN / 2; mid > 1 && mid < m.MaxLSN {
			targets = append(targets, mid)
		}
		if m.BaseLSN > 0 && !slices.Contains(targets, m.BaseLSN) {
			targets = append(targets, m.BaseLSN)
		}
		// TargetLSN=0 restores to Manifest.MaxLSN.
		targets = append(targets, 0)

		for _, target := range targets {
			verifyRestoreAt(arch.dir, m, target, fmt.Sprintf("a%d-lsn%d", idx, target))
		}
	}
}

func TestPITRBackupRestoreFuzz(t *testing.T) {
	stress := os.Getenv("TREEDB_STORAGEFUZZ_STRESS") == "1"
	seeds := []int64{64341}
	steps := 6
	if stress {
		seeds = []int64{64341, 64342, 64343, 64344, 64345}
		steps = 14
	}
	for _, seed := range seeds {
		seed := seed
		t.Run("seed="+strconv.FormatInt(seed, 10), func(t *testing.T) {
			runPITRStatefulSeed(t, seed, steps)
		})
	}
}

func copyArchiveTree(t testing.TB, src, dst string) {
	t.Helper()
	err := filepath.Walk(src, func(p string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o600)
	})
	if err != nil {
		t.Fatalf("copyArchiveTree: %v", err)
	}
}

type walFrameSpan struct {
	start int64
	end   int64
	lsn   uint64
}

// findOccupiedWALFrames decodes actual Command WAL v2 frames in walPath so
// corruption tests target live frame bytes rather than trailing zero-filled
// preallocated reserve space.
func findOccupiedWALFrames(t testing.TB, walPath string) []walFrameSpan {
	t.Helper()
	r, err := commitlog.NewReaderWithOptions(walPath, commitlog.Options{})
	if err != nil {
		t.Fatalf("commitlog.NewReaderWithOptions(%s): %v", walPath, err)
	}
	defer func() {
		if cerr := r.Close(); cerr != nil {
			t.Errorf("commitlog.Reader.Close(%s): %v", walPath, cerr)
		}
	}()

	var frames []walFrameSpan
	for {
		start, err := r.Offset()
		if err != nil {
			t.Fatalf("Offset(%s): %v", walPath, err)
		}
		env, err := r.ReadCommandFrameV2()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("ReadCommandFrameV2(%s) at offset %d: %v", walPath, start, err)
		}
		end, err := r.Offset()
		if err != nil {
			t.Fatalf("end Offset(%s): %v", walPath, err)
		}
		if end <= start {
			t.Fatalf("non-advancing WAL frame offset in %s: start=%d end=%d", walPath, start, end)
		}
		frames = append(frames, walFrameSpan{start: start, end: end, lsn: env.LSN})
	}
	return frames
}

// findPhysicalWALPayloadOffset verifies walPath contains decoded Command WAL v2
// frames and returns the physical byte offset of needle inside the raw WAL
// file. Using physical payload matching guarantees mutations land strictly
// inside an occupied frame rather than the 4,096-byte fixed-WAL container
// header or trailing zero-filled reserve space.
func findPhysicalWALPayloadOffset(t testing.TB, walPath string, needle []byte) (data []byte, offset int) {
	t.Helper()
	frames := findOccupiedWALFrames(t, walPath)
	if len(frames) == 0 {
		return nil, -1
	}
	raw, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", walPath, err)
	}
	pos := bytes.Index(raw, needle)
	if pos < 0 {
		return raw, -1
	}
	return raw, pos
}

func TestPITRBackupRestoreFailClosed(t *testing.T) {
	srcDir := t.TempDir()
	database := openPITRBackendDB(t, srcDir)
	t.Cleanup(func() {
		if database != nil {
			_ = database.Close()
		}
	})

	payloads := make([][]byte, 5)
	for i := 1; i <= 5; i++ {
		val := bytes.Repeat([]byte(fmt.Sprintf("v-%02d-", i)), 32)
		payloads[i-1] = val
		if err := database.SetSync([]byte(fmt.Sprintf("k/%02d", i)), val); err != nil {
			t.Fatalf("SetSync(%d): %v", i, err)
		}
	}

	archiveDir := filepath.Join(t.TempDir(), "pitr-archive")
	manifest, err := treedbdb.ExportPITRBackup(database, archiveDir)
	if err != nil {
		t.Fatalf("ExportPITRBackup: %v", err)
	}
	if manifest.MaxLSN != 5 {
		t.Fatalf("manifest.MaxLSN=%d want 5", manifest.MaxLSN)
	}

	// First verify the intact archive restores cleanly to LSN 2 before running
	// negative/corrupt-archive checks against copies of it.
	intactDir := filepath.Join(t.TempDir(), "intact-restore-lsn2")
	intactRes, err := treedbdb.RestorePITRBackup(archiveDir, intactDir, treedbdb.PITRRestoreOptions{TargetLSN: 2})
	if err != nil {
		t.Fatalf("intact RestorePITRBackup(TargetLSN=2): %v", err)
	}
	if intactRes.RestoredLSN != 2 {
		t.Fatalf("intact RestoredLSN=%d want 2", intactRes.RestoredLSN)
	}
	intactDB, err := treedbdb.Open(treedbdb.Options{Dir: intactDir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("Open intact restored DB: %v", err)
	}
	t.Cleanup(func() {
		if intactDB != nil {
			_ = intactDB.Close()
		}
	})
	if got := intactDB.State().AppliedCommandLSN; got != 2 {
		t.Fatalf("intact restored AppliedCommandLSN=%d want 2", got)
	}
	if gotMap := dumpBackendDBMap(t, intactDB); len(gotMap) != 2 {
		t.Fatalf("intact restored key count=%d want 2", len(gotMap))
	}
	if err := intactDB.Close(); err != nil {
		t.Fatalf("Close intact restored DB: %v", err)
	}
	intactDB = nil

	t.Run("non_empty_target_fails_closed", func(t *testing.T) {
		nonEmptyDir := t.TempDir()
		sentinelPath := filepath.Join(nonEmptyDir, "existing.txt")
		if err := os.WriteFile(sentinelPath, []byte("do-not-clobber"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := treedbdb.RestorePITRBackup(archiveDir, nonEmptyDir, treedbdb.PITRRestoreOptions{TargetLSN: 2})
		if !errors.Is(err, treedbdb.ErrPITRTargetNotEmpty) {
			t.Fatalf("RestorePITRBackup(non-empty): err=%v want ErrPITRTargetNotEmpty", err)
		}
		got, err := os.ReadFile(sentinelPath)
		if err != nil || string(got) != "do-not-clobber" {
			t.Fatalf("sentinel clobbered: got=%q err=%v", got, err)
		}
	})

	t.Run("target_lsn_out_of_range", func(t *testing.T) {
		targetDir := filepath.Join(t.TempDir(), "out-of-range")
		_, err := treedbdb.RestorePITRBackup(archiveDir, targetDir, treedbdb.PITRRestoreOptions{TargetLSN: manifest.MaxLSN + 1})
		if !errors.Is(err, treedbdb.ErrPITRTargetLSNOutOfRange) {
			t.Fatalf("RestorePITRBackup(out-of-range): err=%v want ErrPITRTargetLSNOutOfRange", err)
		}
		if _, statErr := os.Stat(targetDir); !os.IsNotExist(statErr) {
			t.Fatalf("partial target directory left behind: %v", statErr)
		}
	})

	t.Run("truncated_occupied_wal_frame_fails_checksum", func(t *testing.T) {
		corruptDir := filepath.Join(t.TempDir(), "truncated-wal-checksum")
		copyArchiveTree(t, archiveDir, corruptDir)
		needle := payloads[len(payloads)-1]
		truncated := false
		for _, entry := range manifest.Files {
			if entry.Kind != "wal" {
				continue
			}
			walPath := filepath.Join(corruptDir, filepath.FromSlash(entry.RelPath))
			data, pos := findPhysicalWALPayloadOffset(t, walPath, needle)
			if pos < 0 {
				continue
			}
			cutPos := pos + len(needle)/2
			if err := os.WriteFile(walPath, data[:cutPos], 0o600); err != nil {
				t.Fatal(err)
			}
			truncated = true
			break
		}
		if !truncated {
			t.Fatal("no occupied WAL frame payload found in archive to truncate")
		}
		targetDir := filepath.Join(t.TempDir(), "target-trunc-checksum")
		_, err := treedbdb.RestorePITRBackup(corruptDir, targetDir, treedbdb.PITRRestoreOptions{TargetLSN: 2})
		if !errors.Is(err, treedbdb.ErrPITRChecksumMismatch) {
			t.Fatalf("RestorePITRBackup(truncated occupied WAL): err=%v want ErrPITRChecksumMismatch", err)
		}
		if _, statErr := os.Stat(targetDir); !os.IsNotExist(statErr) {
			t.Fatalf("partial target directory left behind: %v", statErr)
		}
	})

	t.Run("truncated_occupied_wal_frame_with_updated_manifest_fails_corrupt_wal", func(t *testing.T) {
		corruptDir := filepath.Join(t.TempDir(), "truncated-wal-corrupt")
		copyArchiveTree(t, archiveDir, corruptDir)
		manifestPath := filepath.Join(corruptDir, "pitr_manifest.json")
		raw, err := os.ReadFile(manifestPath)
		if err != nil {
			t.Fatal(err)
		}
		var m treedbdb.PITRManifest
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatal(err)
		}
		needle := payloads[len(payloads)-1]
		truncated := false
		for i := range m.Files {
			if m.Files[i].Kind != "wal" {
				continue
			}
			walPath := filepath.Join(corruptDir, filepath.FromSlash(m.Files[i].RelPath))
			data, pos := findPhysicalWALPayloadOffset(t, walPath, needle)
			if pos < 0 {
				continue
			}
			cutPos := pos + len(needle)/2
			trimmed := data[:cutPos]
			if err := os.WriteFile(walPath, trimmed, 0o600); err != nil {
				t.Fatal(err)
			}
			sum := sha256.Sum256(trimmed)
			m.Files[i].SizeBytes = int64(len(trimmed))
			m.Files[i].SHA256 = hex.EncodeToString(sum[:])
			truncated = true
			break
		}
		if !truncated {
			t.Fatal("no occupied WAL frame payload found in archive to truncate")
		}
		updated, err := json.MarshalIndent(m, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(manifestPath, updated, 0o600); err != nil {
			t.Fatal(err)
		}
		targetDir := filepath.Join(t.TempDir(), "target-trunc-corrupt-wal")
		_, err = treedbdb.RestorePITRBackup(corruptDir, targetDir, treedbdb.PITRRestoreOptions{TargetLSN: 2})
		if !errors.Is(err, treedbdb.ErrPITRCorruptWAL) {
			t.Fatalf("RestorePITRBackup(truncated occupied WAL + updated manifest): err=%v want ErrPITRCorruptWAL", err)
		}
		if _, statErr := os.Stat(targetDir); !os.IsNotExist(statErr) {
			t.Fatalf("partial target directory left behind: %v", statErr)
		}
	})

	t.Run("corrupted_occupied_wal_frame_payload_with_updated_manifest_fails_corrupt_wal", func(t *testing.T) {
		corruptDir := filepath.Join(t.TempDir(), "corrupt-wal-payload")
		copyArchiveTree(t, archiveDir, corruptDir)
		manifestPath := filepath.Join(corruptDir, "pitr_manifest.json")
		raw, err := os.ReadFile(manifestPath)
		if err != nil {
			t.Fatal(err)
		}
		var m treedbdb.PITRManifest
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatal(err)
		}
		needle := payloads[0]
		corrupted := false
		for i := range m.Files {
			if m.Files[i].Kind != "wal" {
				continue
			}
			walPath := filepath.Join(corruptDir, filepath.FromSlash(m.Files[i].RelPath))
			data, pos := findPhysicalWALPayloadOffset(t, walPath, needle)
			if pos < 0 {
				continue
			}
			flipPos := pos + len(needle)/2
			data[flipPos] ^= 0x5a
			if err := os.WriteFile(walPath, data, 0o600); err != nil {
				t.Fatal(err)
			}
			sum := sha256.Sum256(data)
			m.Files[i].SizeBytes = int64(len(data))
			m.Files[i].SHA256 = hex.EncodeToString(sum[:])
			corrupted = true
			break
		}
		if !corrupted {
			t.Fatal("no occupied WAL frame payload found in archive to corrupt")
		}
		updated, err := json.MarshalIndent(m, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(manifestPath, updated, 0o600); err != nil {
			t.Fatal(err)
		}
		targetDir := filepath.Join(t.TempDir(), "target-corrupt-wal-payload")
		_, err = treedbdb.RestorePITRBackup(corruptDir, targetDir, treedbdb.PITRRestoreOptions{TargetLSN: 2})
		if !errors.Is(err, treedbdb.ErrPITRCorruptWAL) {
			t.Fatalf("RestorePITRBackup(corrupt occupied WAL payload): err=%v want ErrPITRCorruptWAL", err)
		}
		if _, statErr := os.Stat(targetDir); !os.IsNotExist(statErr) {
			t.Fatalf("partial target directory left behind: %v", statErr)
		}
	})
}
