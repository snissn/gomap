package storagefuzz_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/caching"
	treedbdb "github.com/snissn/gomap/TreeDB/db"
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
	limits.MaxGenerationBytes = 512 << 10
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
	stats := verifyResolvedProfile(t, db, cfg.profile, cfg.name)
	if got := stats["treedb.cache.memtable_mode"]; got != cfg.memtableMode {
		_ = db.Close()
		t.Fatalf("%s: treedb.cache.memtable_mode=%q want %q", cfg.name, got, cfg.memtableMode)
	}
	if cfg.memtableMode == "cow_ordered" && !db.SupportsLogicalMVCC() {
		_ = db.Close()
		t.Fatalf("%s: cow_ordered did not activate logical MVCC", cfg.name)
	}
	return db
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
		keyPool[i] = []byte(fmt.Sprintf("cow/p%02d/k%04d", i%4, i))
	}

	pickVal := func(round, idx int) []byte {
		switch rng.Intn(5) {
		case 0:
			return []byte{}
		case 1:
			return (storagefuzz.ValueDesc{
				Class:   storagefuzz.ValInline,
				Pattern: storagefuzz.ValPatternStructured,
				Seed:    uint16(seed + int64(round*1009+idx)),
				Length:  uint32(1 + rng.Intn(32)),
			}).Materialize()
		case 2:
			return (storagefuzz.ValueDesc{
				Class:   storagefuzz.ValVLogSmall,
				Pattern: storagefuzz.ValPatternCompressible,
				Seed:    uint16(seed + int64(round*1009+idx)),
				Length:  uint32(128 + rng.Intn(384)),
			}).Materialize()
		case 3:
			return (storagefuzz.ValueDesc{
				Class:   storagefuzz.ValVLogMedium,
				Pattern: storagefuzz.ValPatternIncompressible,
				Seed:    uint16(seed + int64(round*1009+idx)),
				Length:  uint32(1024 + rng.Intn(3072)),
			}).Materialize()
		default:
			return (storagefuzz.ValueDesc{
				Class:   storagefuzz.ValVLogMedium,
				Pattern: storagefuzz.ValPatternStructured,
				Seed:    uint16(seed + int64(round*1009+idx)),
				Length:  4096,
			}).Materialize()
		}
	}

	for round := 0; round < rounds; round++ {
		// Pressure burst: write enough payload volume across generations/shards
		// to trigger COW pressure-watermark eviction and drain.
		for i := 0; i < burstKeys; i++ {
			k := keyPool[rng.Intn(len(keyPool))]
			roll := rng.Intn(100)
			switch {
			case roll < 45:
				v := pickVal(round, i)
				if err := db.Set(k, v); err != nil {
					t.Fatalf("%s round=%d op=%d Set(%q): %v", cfg.name, round, i, k, err)
				}
				oracle.RecordSet(k, v, durableByProfile)
			case roll < 60:
				v := pickVal(round, i)
				if err := db.SetSync(k, v); err != nil {
					t.Fatalf("%s round=%d op=%d SetSync(%q): %v", cfg.name, round, i, k, err)
				}
				oracle.RecordSet(k, v, true)
			case roll < 72:
				if err := db.Delete(k); err != nil {
					t.Fatalf("%s round=%d op=%d Delete(%q): %v", cfg.name, round, i, k, err)
				}
				oracle.RecordDelete(k, durableByProfile)
			case roll < 78:
				if err := db.DeleteSync(k); err != nil {
					t.Fatalf("%s round=%d op=%d DeleteSync(%q): %v", cfg.name, round, i, k, err)
				}
				oracle.RecordDelete(k, true)
			default:
				// Atomic batch of 3..6 mutations.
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
							Length:  uint32(512 + rng.Intn(2048)),
						}
						if err := b.Set(bk, desc.Materialize()); err != nil {
							_ = b.Close()
							t.Fatalf("%s round=%d op=%d Batch.Set: %v", cfg.name, round, i, err)
						}
						batchOps = append(batchOps, storagefuzz.BatchOp{Kind: storagefuzz.BatchSet, Key: bk, Value: desc})
					}
				}
				syncBatch := rng.Intn(2) == 0
				var wErr error
				if syncBatch {
					wErr = b.WriteSync()
				} else {
					wErr = b.Write()
				}
				if cerr := b.Close(); cerr != nil {
					t.Fatalf("%s round=%d op=%d Batch.Close: %v", cfg.name, round, i, cerr)
				}
				if wErr != nil {
					t.Fatalf("%s round=%d op=%d Batch.Write(sync=%v): %v", cfg.name, round, i, syncBatch, wErr)
				}
				oracle.RecordBatch(batchOps, syncBatch || durableByProfile)
			}

			// Capture a snapshot mid-burst to test COW view pinning under pressure.
			if i == burstKeys/3 && heldSnap == nil {
				heldSnap = db.AcquireSnapshot()
				if heldSnap == nil {
					t.Fatalf("%s round=%d AcquireSnapshot returned nil", cfg.name, round)
				}
				heldModel = oracle.Current().Clone()
			}
		}

		// Verify live DB matches oracle before checkpoint.
		if err := oracle.ValidateRecovered(dumpDBMap(t, db), storagefuzz.RecoveryClean); err != nil {
			t.Fatalf("%s round=%d live parity mismatch: %v", cfg.name, round, err)
		}

		// Repeated checkpoint under pinned snapshot.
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

	// Final generated program execution on the same DB dir to exercise empty
	// keys, large 36 KiB lane-fanout values, and snapshot slots on COW modes.
	genCfg := storagefuzz.DefaultGenConfig()
	genCfg.MaxOps = 32
	genCfg.KeySpace = 20
	genCfg.AllowReopen = true
	rawProg := storagefuzz.GenerateProgram(seed+777, genCfg)
	prog, err := storagefuzz.DecodeProgram(rawProg)
	if err != nil {
		t.Fatalf("%s DecodeProgram: %v", cfg.name, err)
	}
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
		case storagefuzz.OpCheckpoint:
			if err := db.Checkpoint(); err != nil {
				t.Fatalf("%s prog step %d Checkpoint: %v", cfg.name, step, err)
			}
			oracle.RecordBarrier("prog/Checkpoint")
		case storagefuzz.OpCloseAndReopen:
			if err := db.Close(); err != nil {
				t.Fatalf("%s prog step %d Close: %v", cfg.name, step, err)
			}
			db = nil
			oracle.RecordBarrier("prog/Close")
			db = openAndVerifyCOW(t, dir, cfg)
			if err := oracle.ValidateRecovered(dumpDBMap(t, db), storagefuzz.RecoveryClean); err != nil {
				t.Fatalf("%s prog step %d reopen mismatch: %v", cfg.name, step, err)
			}
		}
	}

	if err := db.Close(); err != nil {
		t.Fatalf("%s final Close: %v", cfg.name, err)
	}
	db = nil
	oracle.RecordBarrier("FinalClose")

	reopened := openAndVerifyCOW(t, dir, cfg)
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Errorf("%s final reopened Close: %v", cfg.name, err)
		}
	}()
	if err := oracle.ValidateRecovered(dumpDBMap(t, reopened), storagefuzz.RecoveryClean); err != nil {
		t.Fatalf("%s final reopen mismatch: %v", cfg.name, err)
	}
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
			pointerThreshold: 64,
			indexOuterLeaves: true,
			flushThreshold:   64 << 10,
			memtableShards:   2,
			journalLanes:     2,
			limits:           limits,
		},
		{
			name:             "cow_btree/nowal_fast/auto",
			profile:          treedb.ProfileNoWALFast,
			memtableMode:     "cow_btree",
			compression:      treedb.ValueLogCompressionAuto,
			pointerThreshold: 64,
			indexOuterLeaves: true,
			flushThreshold:   64 << 10,
			memtableShards:   2,
			limits:           limits,
		},
		{
			name:             "cow_ordered/relaxed/lz4",
			profile:          treedb.ProfileCommandWALRelaxed,
			memtableMode:     "cow_ordered",
			compression:      treedb.ValueLogCompressionBlock,
			blockCodec:       treedb.ValueLogBlockLZ4,
			pointerThreshold: 64,
			indexOuterLeaves: true,
			flushThreshold:   64 << 10,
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
				pointerThreshold: 64,
				indexOuterLeaves: true,
				flushThreshold:   64 << 10,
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
				pointerThreshold: 64,
				indexOuterLeaves: true,
				flushThreshold:   64 << 10,
				memtableShards:   2,
				journalLanes:     4,
				limits:           limits,
			},
			cowPressureConfig{
				name:             "cow_ordered/nowal_fast/auto",
				profile:          treedb.ProfileNoWALFast,
				memtableMode:     "cow_ordered",
				compression:      treedb.ValueLogCompressionAuto,
				pointerThreshold: 64,
				indexOuterLeaves: true,
				flushThreshold:   64 << 10,
				memtableShards:   2,
				limits:           limits,
			},
		)
	}

	rounds := 2
	burstKeys := 80
	if stress {
		rounds = 4
		burstKeys = 160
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
		errMu    sync.Mutex
		firstErr error
		stopBg   atomic.Bool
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

	// Concurrent writer workers operating on disjoint prefixes + shared keys.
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
					// Contended shared key mutation (not in disjoint worker model).
					sk := []byte(fmt.Sprintf("shared/k%02d", rng.Intn(4)))
					if rng.Intn(3) == 0 {
						if err := db.Delete(sk); err != nil {
							recordErr(fmt.Errorf("w%d op%d shared Delete: %w", w, i, err))
							return
						}
					} else {
						sv := (storagefuzz.ValueDesc{
							Class:   storagefuzz.ValVLogSmall,
							Pattern: storagefuzz.ValPatternStructured,
							Seed:    uint16(seed + int64(w*1000+i)),
							Length:  192,
						}).Materialize()
						if err := db.Set(sk, sv); err != nil {
							recordErr(fmt.Errorf("w%d op%d shared Set: %w", w, i, err))
							return
						}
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
					if err := db.Set(k, v); err != nil {
						recordErr(fmt.Errorf("w%d op%d Set: %w", w, i, err))
						return
					}
					model.Set(k, v)
				case roll < 60:
					v := (storagefuzz.ValueDesc{
						Class:   storagefuzz.ValVLogMedium,
						Pattern: storagefuzz.ValPatternCompressible,
						Seed:    uint16(seed + int64(w*4099+i)),
						Length:  1024,
					}).Materialize()
					if err := db.SetSync(k, v); err != nil {
						recordErr(fmt.Errorf("w%d op%d SetSync: %w", w, i, err))
						return
					}
					model.Set(k, v)
				case roll < 75:
					if err := db.Delete(k); err != nil {
						recordErr(fmt.Errorf("w%d op%d Delete: %w", w, i, err))
						return
					}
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
					if wErr != nil {
						recordErr(fmt.Errorf("w%d op%d Batch.Write: %w", w, i, wErr))
						return
					}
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

	// Held snapshot must still observe the exact baseline state prior to chaos.
	verifySnapshot(t, heldSnapshot{snap: heldSnap, model: baselineModel}, nil, nil, cfg.name+"/held_snap")
	if err := heldSnap.Close(); err != nil {
		t.Fatalf("%s heldSnap.Close: %v", cfg.name, err)
	}
	heldSnap = nil

	// Verify exact disjoint-prefix model parity live.
	liveMap := dumpDBMap(t, db)
	verifyDisjointPrefixParity(t, cfg.name+"/live", liveMap, baselineModel, workerModels)

	// Clean close + reopen and verify exact full-map parity (including shared keys).
	if err := db.Close(); err != nil {
		t.Fatalf("%s Close: %v", cfg.name, err)
	}
	closed = true

	reopened := openAndVerifyCOW(t, dir, cfg)
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Errorf("%s reopened Close: %v", cfg.name, err)
		}
	}()
	reopenMap := dumpDBMap(t, reopened)
	fullModel := storagefuzz.NewModel()
	for k, v := range liveMap {
		fullModel.Set([]byte(k), v)
	}
	if err := fullModel.EqualMap(reopenMap); err != nil {
		t.Fatalf("%s post-reopen mismatch vs pre-close live map: %v", cfg.name, err)
	}
}

func verifyDisjointPrefixParity(t testing.TB, label string, got map[string][]byte, baseline *storagefuzz.Model, workers []*storagefuzz.Model) {
	t.Helper()
	expected := baseline.SnapshotMap()
	for _, wm := range workers {
		for k, v := range wm.SnapshotMap() {
			expected[k] = v
		}
	}
	filteredGot := make(map[string][]byte, len(got))
	for k, v := range got {
		if strings.HasPrefix(k, "shared/") {
			continue
		}
		filteredGot[k] = v
	}
	wantModel := storagefuzz.NewModel()
	for k, v := range expected {
		wantModel.Set([]byte(k), v)
	}
	if err := wantModel.EqualMap(filteredGot); err != nil {
		t.Fatalf("%s disjoint-prefix parity mismatch: %v", label, err)
	}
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
	opsPerWorker := 60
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
	defer func() {
		if database != nil {
			_ = database.Close()
		}
	}()

	oracle := storagefuzz.NewHistoryOracle()
	modelsByLSN := map[uint64]*storagefuzz.Model{
		0: oracle.Current().Clone(),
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
			modelsByLSN[lsn] = oracle.Current().Clone()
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
		modelsByLSN[lsn] = oracle.Current().Clone()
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

		// Open restored DB, verify exact LSN and KV state.
		restored, err := treedbdb.Open(treedbdb.Options{
			Dir:                    restoreDir,
			DisableBackgroundPrune: true,
		})
		if err != nil {
			t.Fatalf("%s: Open restored DB: %v", label, err)
		}
		if gotLSN := restored.State().AppliedCommandLSN; gotLSN != wantLSN {
			_ = restored.Close()
			t.Fatalf("%s: restored AppliedCommandLSN=%d want %d", label, gotLSN, wantLSN)
		}
		gotMap := dumpBackendDBMap(t, restored)
		if err := wantModel.EqualMap(gotMap); err != nil {
			_ = restored.Close()
			t.Fatalf("%s: restored state mismatch at LSN %d: %v", label, wantLSN, err)
		}

		// Perform post-restore writes, checkpoint, close, and reopen to verify
		// the restored DB is fully writable and durable.
		postModel := wantModel.Clone()
		postKey := []byte(fmt.Sprintf("post-restore/%s/k1", label))
		postVal := bytes.Repeat([]byte("post-restore-payload-"), 12)
		if err := restored.SetSync(postKey, postVal); err != nil {
			_ = restored.Close()
			t.Fatalf("%s: post-restore SetSync: %v", label, err)
		}
		postModel.Set(postKey, postVal)
		if err := restored.Checkpoint(); err != nil {
			_ = restored.Close()
			t.Fatalf("%s: post-restore Checkpoint: %v", label, err)
		}
		if err := restored.Close(); err != nil {
			t.Fatalf("%s: post-restore Close: %v", label, err)
		}

		reopened, err := treedbdb.Open(treedbdb.Options{
			Dir:                    restoreDir,
			DisableBackgroundPrune: true,
		})
		if err != nil {
			t.Fatalf("%s: post-restore reopen: %v", label, err)
		}
		defer func() {
			if err := reopened.Close(); err != nil {
				t.Errorf("%s: post-restore reopened Close: %v", label, err)
			}
		}()
		if err := postModel.EqualMap(dumpBackendDBMap(t, reopened)); err != nil {
			t.Fatalf("%s: post-restore reopened state mismatch: %v", label, err)
		}
	}

	type exportedArchive struct {
		dir      string
		manifest treedbdb.PITRManifest
	}
	var archives []exportedArchive

	for step := 1; step <= steps; step++ {
		applyStepMutation(step)

		// Interleave checkpoints (preserving WAL) and PITR backups.
		if step%4 == 0 {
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
			if manifest.MaxLSN != database.State().AppliedCommandLSN {
				t.Fatalf("seed=%d step=%d manifest.MaxLSN=%d want %d",
					seed, step, manifest.MaxLSN, database.State().AppliedCommandLSN)
			}
			archives = append(archives, exportedArchive{dir: archiveDir, manifest: manifest})
		}
	}

	// Verify live DB still matches oracle after all exports and post-backup mutations.
	if err := oracle.ValidateRecovered(dumpBackendDBMap(t, database), storagefuzz.RecoveryClean); err != nil {
		t.Fatalf("seed=%d live DB mismatch after exports: %v", seed, err)
	}

	// Restore every exported archive at multiple target LSNs (earliest, middle,
	// BaseLSN, and latest via TargetLSN=0).
	for idx, arch := range archives {
		m := arch.manifest
		var targets []uint64
		if m.MinWALLSN == 1 && m.MaxLSN >= 1 {
			targets = append(targets, 1)
			if m.MaxLSN > 2 {
				targets = append(targets, m.MaxLSN/2)
			}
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
	seeds := []int64{64341, 64342}
	steps := 8
	if stress {
		seeds = []int64{64341, 64342, 64343, 64344, 64345}
		steps = 16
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

func TestPITRBackupRestoreFailClosed(t *testing.T) {
	srcDir := t.TempDir()
	database := openPITRBackendDB(t, srcDir)
	defer func() { _ = database.Close() }()

	for i := 1; i <= 5; i++ {
		val := bytes.Repeat([]byte(fmt.Sprintf("v-%02d-", i)), 32)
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

	t.Run("truncated_wal_fails_checksum", func(t *testing.T) {
		corruptDir := filepath.Join(t.TempDir(), "truncated-wal-checksum")
		copyArchiveTree(t, archiveDir, corruptDir)
		truncated := false
		for _, entry := range manifest.Files {
			if entry.Kind != "wal" {
				continue
			}
			walPath := filepath.Join(corruptDir, filepath.FromSlash(entry.RelPath))
			data, err := os.ReadFile(walPath)
			if err != nil {
				t.Fatal(err)
			}
			if len(data) < 16 {
				continue
			}
			if err := os.WriteFile(walPath, data[:len(data)-9], 0o600); err != nil {
				t.Fatal(err)
			}
			truncated = true
			break
		}
		if !truncated {
			t.Fatal("no WAL segment found in archive to truncate")
		}
		targetDir := filepath.Join(t.TempDir(), "target-trunc-checksum")
		_, err := treedbdb.RestorePITRBackup(corruptDir, targetDir, treedbdb.PITRRestoreOptions{TargetLSN: 2})
		if !errors.Is(err, treedbdb.ErrPITRChecksumMismatch) {
			t.Fatalf("RestorePITRBackup(truncated WAL): err=%v want ErrPITRChecksumMismatch", err)
		}
		if _, statErr := os.Stat(targetDir); !os.IsNotExist(statErr) {
			t.Fatalf("partial target directory left behind: %v", statErr)
		}
	})

	t.Run("truncated_wal_with_updated_manifest_fails_corrupt_wal", func(t *testing.T) {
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
		truncated := false
		for i := range m.Files {
			if m.Files[i].Kind != "wal" {
				continue
			}
			walPath := filepath.Join(corruptDir, filepath.FromSlash(m.Files[i].RelPath))
			data, err := os.ReadFile(walPath)
			if err != nil {
				t.Fatal(err)
			}
			if len(data) < 24 {
				continue
			}
			// Truncate mid-frame so commitlog reader detects corruption even
			// after manifest size/SHA-256 are updated.
			trimmed := data[:len(data)-11]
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
			t.Fatal("no WAL segment found in archive to truncate")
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
			t.Fatalf("RestorePITRBackup(truncated WAL + updated manifest): err=%v want ErrPITRCorruptWAL", err)
		}
		if _, statErr := os.Stat(targetDir); !os.IsNotExist(statErr) {
			t.Fatalf("partial target directory left behind: %v", statErr)
		}
	})

	t.Run("corrupted_wal_payload_with_updated_manifest_fails_corrupt_wal", func(t *testing.T) {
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
		corrupted := false
		for i := range m.Files {
			if m.Files[i].Kind != "wal" {
				continue
			}
			walPath := filepath.Join(corruptDir, filepath.FromSlash(m.Files[i].RelPath))
			data, err := os.ReadFile(walPath)
			if err != nil {
				t.Fatal(err)
			}
			if len(data) < 32 {
				continue
			}
			data[len(data)/2] ^= 0x5a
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
			t.Fatal("no WAL segment found in archive to corrupt")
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
			t.Fatalf("RestorePITRBackup(corrupt WAL payload): err=%v want ErrPITRCorruptWAL", err)
		}
		if _, statErr := os.Stat(targetDir); !os.IsNotExist(statErr) {
			t.Fatalf("partial target directory left behind: %v", statErr)
		}
	})
}
