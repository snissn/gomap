package storagefuzz_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	treedbdb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/storagefuzz"
	"go.uber.org/goleak"
)

type raceScenarioConfig struct {
	name            string
	profile         treedb.Profile
	semantic        bool
	workers         int
	epochs          int
	opsPerEpoch     int
	keysPerWorker   int
	sharedKeys      int
	seed            int64
	flushThreshold  int64
	maxSegmentBytes int64
}

type sharedStateVal struct {
	present bool
	val     []byte
}

func (s sharedStateVal) equal(other sharedStateVal) bool {
	if s.present != other.present {
		return false
	}
	if !s.present {
		return true
	}
	return bytes.Equal(s.val, other.val)
}

type sharedWriteRecord struct {
	key      string
	val      sharedStateVal
	startSeq uint64
	endSeq   uint64
}

type sharedReadRecord struct {
	key      string
	got      sharedStateVal
	startSeq uint64
	endSeq   uint64
}

func TestStorageRaceSmoke(t *testing.T) {
	cfg := raceScenarioConfig{
		name:            "smoke_cmdwal_relaxed",
		profile:         treedb.ProfileCommandWALRelaxed,
		workers:         4,
		epochs:          2,
		opsPerEpoch:     80,
		keysPerWorker:   24,
		sharedKeys:      4,
		seed:            20260301,
		flushThreshold:  32 << 10,
		maxSegmentBytes: 128 << 10,
	}
	runStorageRaceScenario(t, cfg)
}

func TestStorageRaceStress(t *testing.T) {
	if os.Getenv("TREEDB_STORAGEFUZZ_STRESS") != "1" {
		t.Skip("set TREEDB_STORAGEFUZZ_STRESS=1 to run stress race suite")
	}

	scenarios := []raceScenarioConfig{
		{
			name:            "stress_cmdwal_durable",
			profile:         treedb.ProfileCommandWALDurable,
			workers:         5,
			epochs:          3,
			opsPerEpoch:     120,
			keysPerWorker:   36,
			sharedKeys:      4,
			seed:            20260311,
			flushThreshold:  32 << 10,
			maxSegmentBytes: 128 << 10,
		},
		{
			name:            "stress_cmdwal_relaxed",
			profile:         treedb.ProfileCommandWALRelaxed,
			workers:         6,
			epochs:          4,
			opsPerEpoch:     180,
			keysPerWorker:   48,
			sharedKeys:      6,
			seed:            20260312,
			flushThreshold:  32 << 10,
			maxSegmentBytes: 128 << 10,
		},
		{
			name:            "stress_nowal_fast",
			profile:         treedb.ProfileNoWALFast,
			workers:         6,
			epochs:          4,
			opsPerEpoch:     180,
			keysPerWorker:   48,
			sharedKeys:      6,
			seed:            20260313,
			flushThreshold:  32 << 10,
			maxSegmentBytes: 128 << 10,
		},
		{
			name:            "stress_semantic_cow_relaxed",
			profile:         treedb.ProfileCommandWALRelaxed,
			semantic:        true,
			workers:         5,
			epochs:          3,
			opsPerEpoch:     140,
			keysPerWorker:   36,
			sharedKeys:      4,
			seed:            20260314,
			flushThreshold:  32 << 10,
			maxSegmentBytes: 128 << 10,
		},
	}

	for _, sc := range scenarios {
		sc := sc
		t.Run(sc.name, func(t *testing.T) {
			runStorageRaceScenario(t, sc)
		})
	}
}

func buildRaceOptions(dir string, cfg raceScenarioConfig) treedb.Options {
	var opts treedb.Options
	if cfg.semantic {
		opts = treedb.OptionsForSemantic(cfg.profile, dir)
		opts.COWMemtableLimits = treedb.DefaultCOWMemtableLimits()
	} else {
		opts = treedb.OptionsFor(cfg.profile, dir)
	}
	opts.FlushThreshold = cfg.flushThreshold
	opts.WALMaxSegmentBytes = cfg.maxSegmentBytes
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.Compression = treedb.ValueLogCompressionAuto
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	return opts
}

func runStorageRaceScenario(t *testing.T, cfg raceScenarioConfig) {
	t.Helper()
	defer goleak.VerifyNone(t,
		goleak.IgnoreCurrent(),
		goleak.IgnoreAnyFunction("github.com/snissn/gomap/TreeDB/internal/memtable.(*HashSortedIndexer).sharedLoop"),
	)

	dir := t.TempDir()
	opts := buildRaceOptions(dir, cfg)
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Open(%s): %v", cfg.name, err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = db.Close()
		}
	}()

	workerModels := make([]*storagefuzz.Model, cfg.workers)
	for i := range workerModels {
		workerModels[i] = storagefuzz.NewModel()
	}

	sharedKeyNames := make([]string, cfg.sharedKeys)
	sharedInitial := make(map[string]sharedStateVal, cfg.sharedKeys)
	for i := 0; i < cfg.sharedKeys; i++ {
		k := fmt.Sprintf("shared/k%02d", i)
		sharedKeyNames[i] = k
		sharedInitial[k] = sharedStateVal{present: false}
	}

	var logicalClock atomic.Uint64

	// Held long-lived readers are captured after epoch 0 and held across epoch 1
	// rotations, async flushes, Checkpoint, ValueLogRewriteOnline, ValueLogGC,
	// and VacuumIndexOnline.
	var (
		heldSnap    treedb.Snapshot
		heldModel   *storagefuzz.Model
		heldFwdIter treedb.Iterator
		heldFwdHead []storagefuzz.KV
		heldRevIter treedb.Iterator
		heldRevHead []storagefuzz.KV
	)
	defer func() {
		if heldFwdIter != nil {
			_ = heldFwdIter.Close()
		}
		if heldRevIter != nil {
			_ = heldRevIter.Close()
		}
		if heldSnap != nil {
			_ = heldSnap.Close()
		}
	}()

	for epoch := 0; epoch < cfg.epochs; epoch++ {
		var (
			sharedMu     sync.Mutex
			sharedWrites []sharedWriteRecord
			sharedReads  []sharedReadRecord
			errMu        sync.Mutex
			firstErr     error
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

		// Background continuous short-lived reader asserting monotonic scans and
		// zero EOF/missing-pointer errors during concurrent writes.
		var stopReaders atomic.Bool
		var readerWG sync.WaitGroup
		readerWG.Add(1)
		go func(ep int) {
			defer readerWG.Done()
			r := rand.New(rand.NewSource(cfg.seed + int64(ep)*997 + 77))
			for n := 0; !stopReaders.Load(); n++ {
				if n%2 == 0 {
					if err := scanCheckMonotonic(db, nil, nil, false); err != nil {
						recordErr(fmt.Errorf("bg fwd scan epoch %d: %w", ep, err))
						return
					}
				} else {
					if err := scanCheckMonotonic(db, nil, nil, true); err != nil {
						recordErr(fmt.Errorf("bg rev scan epoch %d: %w", ep, err))
						return
					}
				}
				if r.Intn(4) == 0 {
					snap := db.AcquireSnapshot()
					if snap != nil {
						if err := scanSnapCheckMonotonic(snap, nil, nil, false); err != nil {
							_ = snap.Close()
							recordErr(fmt.Errorf("bg snap scan epoch %d: %w", ep, err))
							return
						}
						if err := snap.Close(); err != nil {
							recordErr(fmt.Errorf("bg snap close epoch %d: %w", ep, err))
							return
						}
					}
				}
			}
		}(epoch)

		// Launch N disjoint-prefix + shared-contention writer workers.
		var writerWG sync.WaitGroup
		for wid := 0; wid < cfg.workers; wid++ {
			writerWG.Add(1)
			go func(w int, ep int) {
				defer writerWG.Done()
				rng := rand.New(rand.NewSource(cfg.seed + int64(ep)*10007 + int64(w)*131))
				prefix := fmt.Sprintf("w%02d/", w)
				model := workerModels[w]

				makeKey := func(idx int) []byte {
					return []byte(fmt.Sprintf("%sk%03d", prefix, idx))
				}
				makeVal := func() []byte {
					roll := rng.Intn(100)
					var desc storagefuzz.ValueDesc
					switch {
					case roll < 10:
						desc = storagefuzz.ValueDesc{Class: storagefuzz.ValEmpty}
					case roll < 45:
						desc = storagefuzz.ValueDesc{
							Class:   storagefuzz.ValInline,
							Pattern: storagefuzz.ValuePattern(rng.Intn(3)),
							Seed:    uint16(rng.Intn(1 << 16)),
							Length:  uint32(16 + rng.Intn(16)),
						}
					case roll < 80:
						desc = storagefuzz.ValueDesc{
							Class:   storagefuzz.ValVLogSmall,
							Pattern: storagefuzz.ValuePattern(rng.Intn(3)),
							Seed:    uint16(rng.Intn(1 << 16)),
							Length:  uint32(128 + rng.Intn(384)),
						}
					default:
						desc = storagefuzz.ValueDesc{
							Class:   storagefuzz.ValVLogMedium,
							Pattern: storagefuzz.ValuePattern(rng.Intn(3)),
							Seed:    uint16(rng.Intn(1 << 16)),
							Length:  uint32(1024 + rng.Intn(2048)),
						}
					}
					return desc.Materialize()
				}

				for opIdx := 0; opIdx < cfg.opsPerEpoch; opIdx++ {
					roll := rng.Intn(100)
					switch {
					case roll < 40:
						// Disjoint Set / SetSync
						k := makeKey(rng.Intn(cfg.keysPerWorker))
						v := makeVal()
						var opErr error
						if roll < 8 {
							opErr = db.SetSync(k, v)
						} else {
							opErr = db.Set(k, v)
						}
						if opErr != nil {
							recordErr(fmt.Errorf("w%d Set(%q): %w", w, k, opErr))
							return
						}
						model.Set(k, v)

					case roll < 52:
						// Disjoint Delete / DeleteSync
						k := makeKey(rng.Intn(cfg.keysPerWorker))
						var opErr error
						if roll < 44 {
							opErr = db.DeleteSync(k)
						} else {
							opErr = db.Delete(k)
						}
						if opErr != nil {
							recordErr(fmt.Errorf("w%d Delete(%q): %w", w, k, opErr))
							return
						}
						model.Delete(k)

					case roll < 60:
						// Disjoint DeleteRange strictly inside worker prefix.
						a := rng.Intn(cfg.keysPerWorker)
						b := rng.Intn(cfg.keysPerWorker)
						if a > b {
							a, b = b, a
						}
						start := makeKey(a)
						end := makeKey(b)
						if err := db.DeleteRange(start, end); err != nil {
							recordErr(fmt.Errorf("w%d DeleteRange(%q,%q): %w", w, start, end, err))
							return
						}
						model.DeleteRange(start, end)

					case roll < 76:
						// Disjoint atomic Batch (Set/Delete/DeleteRange inside prefix).
						batch := db.NewBatch()
						nSub := 1 + rng.Intn(4)
						var ops []storagefuzz.BatchOp
						for s := 0; s < nSub; s++ {
							sr := rng.Intn(10)
							switch {
							case sr < 6:
								k := makeKey(rng.Intn(cfg.keysPerWorker))
								v := makeVal()
								if err := batch.Set(k, v); err != nil {
									_ = batch.Close()
									recordErr(fmt.Errorf("w%d batch.Set: %w", w, err))
									return
								}
								model.Set(k, v)
							case sr < 8:
								k := makeKey(rng.Intn(cfg.keysPerWorker))
								if err := batch.Delete(k); err != nil {
									_ = batch.Close()
									recordErr(fmt.Errorf("w%d batch.Delete: %w", w, err))
									return
								}
								model.Delete(k)
							default:
								a := rng.Intn(cfg.keysPerWorker)
								b := rng.Intn(cfg.keysPerWorker)
								if a > b {
									a, b = b, a
								}
								start, end := makeKey(a), makeKey(b)
								if err := batch.DeleteRange(start, end); err != nil {
									_ = batch.Close()
									recordErr(fmt.Errorf("w%d batch.DeleteRange: %w", w, err))
									return
								}
								model.DeleteRange(start, end)
							}
						}
						_ = ops
						var wErr error
						if rng.Intn(4) == 0 {
							wErr = batch.WriteSync()
						} else {
							wErr = batch.Write()
						}
						cErr := batch.Close()
						if wErr != nil {
							recordErr(fmt.Errorf("w%d batch.Write: %w", w, wErr))
							return
						}
						if cErr != nil {
							recordErr(fmt.Errorf("w%d batch.Close: %w", w, cErr))
							return
						}

					case roll < 92:
						// Shared-contention write with invocation/return interval recording.
						sk := sharedKeyNames[rng.Intn(len(sharedKeyNames))]
						if rng.Intn(4) == 0 {
							startSeq := logicalClock.Add(1)
							opErr := db.Delete([]byte(sk))
							endSeq := logicalClock.Add(1)
							if opErr != nil {
								recordErr(fmt.Errorf("w%d shared Delete(%q): %w", w, sk, opErr))
								return
							}
							sharedMu.Lock()
							sharedWrites = append(sharedWrites, sharedWriteRecord{
								key:      sk,
								val:      sharedStateVal{present: false},
								startSeq: startSeq,
								endSeq:   endSeq,
							})
							sharedMu.Unlock()
						} else {
							val := []byte(fmt.Sprintf("ep%d-w%d-op%d-%s", ep, w, opIdx, strings.Repeat("x", 80)))
							startSeq := logicalClock.Add(1)
							opErr := db.Set([]byte(sk), val)
							endSeq := logicalClock.Add(1)
							if opErr != nil {
								recordErr(fmt.Errorf("w%d shared Set(%q): %w", w, sk, opErr))
								return
							}
							sharedMu.Lock()
							sharedWrites = append(sharedWrites, sharedWriteRecord{
								key:      sk,
								val:      sharedStateVal{present: true, val: val},
								startSeq: startSeq,
								endSeq:   endSeq,
							})
							sharedMu.Unlock()
						}

					default:
						// Shared-contention read with invocation/return interval recording.
						sk := sharedKeyNames[rng.Intn(len(sharedKeyNames))]
						startSeq := logicalClock.Add(1)
						got, opErr := db.Get([]byte(sk))
						endSeq := logicalClock.Add(1)
						if opErr != nil {
							recordErr(fmt.Errorf("w%d shared Get(%q): %w", w, sk, opErr))
							return
						}
						state := sharedStateVal{present: got != nil, val: append([]byte(nil), got...)}
						sharedMu.Lock()
						sharedReads = append(sharedReads, sharedReadRecord{
							key:      sk,
							got:      state,
							startSeq: startSeq,
							endSeq:   endSeq,
						})
						sharedMu.Unlock()
					}
				}
			}(wid, epoch)
		}

		writerWG.Wait()
		stopReaders.Store(true)
		readerWG.Wait()

		if firstErr != nil {
			t.Fatalf("epoch %d concurrent worker error: %v", epoch, firstErr)
		}

		// Epoch barrier: verify every disjoint partition via Snapshot + forward/reverse iterators.
		barrierSnap := db.AcquireSnapshot()
		if barrierSnap == nil {
			t.Fatalf("epoch %d: AcquireSnapshot returned nil", epoch)
		}
		for wid := 0; wid < cfg.workers; wid++ {
			start := []byte(fmt.Sprintf("w%02d/", wid))
			end := []byte(fmt.Sprintf("w%02d/~", wid))
			verifySnapshot(t, heldSnapshot{snap: barrierSnap, model: workerModels[wid]}, start, end, fmt.Sprintf("epoch%d-w%02d", epoch, wid))
		}

		// Verify shared-contention partition via interval serializability (NOT naive last-return-wins).
		verifySharedLinearizability(t, epoch, sharedKeyNames, sharedInitial, sharedWrites, sharedReads, barrierSnap)

		// Advance sharedInitial to the quiescent barrier state for the next epoch.
		for _, sk := range sharedKeyNames {
			got, err := barrierSnap.Get([]byte(sk))
			if errors.Is(err, treedb.ErrKeyNotFound) {
				sharedInitial[sk] = sharedStateVal{present: false}
			} else if err != nil {
				_ = barrierSnap.Close()
				t.Fatalf("epoch %d barrier Snapshot.Get(%q): %v", epoch, sk, err)
			} else {
				sharedInitial[sk] = sharedStateVal{present: true, val: append([]byte(nil), got...)}
			}
		}
		if err := barrierSnap.Close(); err != nil {
			t.Fatalf("epoch %d barrierSnap.Close: %v", epoch, err)
		}

		// After epoch 0, capture long-lived Snapshot + partially-advanced forward
		// and reverse Iterators to hold across epoch 1 rotations, flushes, and maintenance.
		if epoch == 0 {
			// Ensure memtable rotations actually happened before/around checkpoint.
			if err := db.Checkpoint(); err != nil {
				t.Fatalf("epoch 0 Checkpoint: %v", err)
			}
			heldModel = mergeModels(workerModels, sharedInitial)
			heldSnap = db.AcquireSnapshot()
			if heldSnap == nil {
				t.Fatalf("epoch 0: long-lived AcquireSnapshot returned nil")
			}
			heldFwdIter, err = db.Iterator(nil, nil)
			if err != nil {
				t.Fatalf("epoch 0: long-lived Iterator: %v", err)
			}
			for step := 0; step < 2 && heldFwdIter.Valid(); step++ {
				k := append([]byte(nil), heldFwdIter.Key()...)
				v := make([]byte, len(heldFwdIter.Value()))
				copy(v, heldFwdIter.Value())
				heldFwdHead = append(heldFwdHead, storagefuzz.KV{Key: k, Value: v})
				heldFwdIter.Next()
			}
			heldRevIter, err = db.ReverseIterator(nil, nil)
			if err != nil {
				t.Fatalf("epoch 0: long-lived ReverseIterator: %v", err)
			}
			for step := 0; step < 2 && heldRevIter.Valid(); step++ {
				k := append([]byte(nil), heldRevIter.Key()...)
				v := make([]byte, len(heldRevIter.Value()))
				copy(v, heldRevIter.Value())
				heldRevHead = append(heldRevHead, storagefuzz.KV{Key: k, Value: v})
				heldRevIter.Next()
			}
		}

		// After epoch 1 (while long-lived readers are STILL held open!), run
		// Checkpoint, ValueLogRewriteOnline, ValueLogGC, and VacuumIndexOnline.
		if epoch == 1 {
			stats := db.Stats()
			maxQueued, _ := strconv.Atoi(stats["treedb.cache.max_queued_memtables"])
			if maxQueued == 0 {
				t.Fatalf("expected threshold-driven memtable rotations during race chaos (max_queued_memtables=%q)", stats["treedb.cache.max_queued_memtables"])
			}

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			if err := db.Checkpoint(); err != nil {
				cancel()
				t.Fatalf("epoch 1 Checkpoint with held readers: %v", err)
			}
			if _, err := db.ValueLogRewriteOnline(ctx, treedb.ValueLogRewriteOnlineOptions{
				BatchSize:     32,
				SyncEachBatch: true,
			}); err != nil {
				cancel()
				t.Fatalf("epoch 1 ValueLogRewriteOnline with held readers: %v", err)
			}
			if _, err := db.ValueLogGC(ctx, treedb.ValueLogGCOptions{Mode: treedb.ValueLogGCModeStrict}); err != nil {
				cancel()
				t.Fatalf("epoch 1 ValueLogGC with held readers: %v", err)
			}
			vacErr := db.VacuumIndexOnline(ctx)
			cancel()
			if runtime.GOOS == "windows" {
				if vacErr != nil && !errors.Is(vacErr, treedbdb.ErrVacuumUnsupported) {
					t.Fatalf("epoch 1 VacuumIndexOnline on windows: got %v want ErrVacuumUnsupported", vacErr)
				}
			} else if vacErr != nil {
				t.Fatalf("epoch 1 VacuumIndexOnline with held readers: %v", vacErr)
			}

			// Verify long-lived Snapshot is still 100% consistent and readable after
			// rotations, async flushes, Checkpoint, Rewrite, GC, and Vacuum.
			verifySnapshot(t, heldSnapshot{snap: heldSnap, model: heldModel}, nil, nil, "long-lived-held-snap-post-maintenance")

			// Finish draining partially-advanced forward & reverse iterators and
			// verify strict exact parity with heldModel.
			gotFwd := append([]storagefuzz.KV(nil), heldFwdHead...)
			for heldFwdIter.Valid() {
				k := append([]byte(nil), heldFwdIter.Key()...)
				v := make([]byte, len(heldFwdIter.Value()))
				copy(v, heldFwdIter.Value())
				gotFwd = append(gotFwd, storagefuzz.KV{Key: k, Value: v})
				heldFwdIter.Next()
			}
			if err := heldFwdIter.Error(); err != nil {
				t.Fatalf("long-lived heldFwdIter.Error: %v", err)
			}
			if err := heldFwdIter.Close(); err != nil {
				t.Fatalf("long-lived heldFwdIter.Close: %v", err)
			}
			heldFwdIter = nil
			compareKVSlices(t, "long-lived-held-fwd-iter", heldModel.Range(nil, nil), gotFwd)

			gotRev := append([]storagefuzz.KV(nil), heldRevHead...)
			for heldRevIter.Valid() {
				k := append([]byte(nil), heldRevIter.Key()...)
				v := make([]byte, len(heldRevIter.Value()))
				copy(v, heldRevIter.Value())
				gotRev = append(gotRev, storagefuzz.KV{Key: k, Value: v})
				heldRevIter.Next()
			}
			if err := heldRevIter.Error(); err != nil {
				t.Fatalf("long-lived heldRevIter.Error: %v", err)
			}
			if err := heldRevIter.Close(); err != nil {
				t.Fatalf("long-lived heldRevIter.Close: %v", err)
			}
			heldRevIter = nil
			compareKVSlices(t, "long-lived-held-rev-iter", heldModel.ReverseRange(nil, nil), gotRev)

			if err := heldSnap.Close(); err != nil {
				t.Fatalf("long-lived heldSnap.Close: %v", err)
			}
			heldSnap = nil
		}
	}

	// Concurrent Close() overlap epoch: race admitted operations & maintenance
	// against db.Close(), record outcomes, join workers, then reopen & continue writing.
	runCloseOverlapEpoch(t, db, dir, opts, &closed)
}

func verifySharedLinearizability(
	t *testing.T,
	epoch int,
	sharedKeys []string,
	initial map[string]sharedStateVal,
	writes []sharedWriteRecord,
	reads []sharedReadRecord,
	barrierSnap treedb.Snapshot,
) {
	t.Helper()

	writesByKey := make(map[string][]sharedWriteRecord, len(sharedKeys))
	for _, w := range writes {
		writesByKey[w.key] = append(writesByKey[w.key], w)
	}

	// 1. Check every concurrent Get returned a value legal under interval linearizability.
	for _, rd := range reads {
		kw := writesByKey[rd.key]
		initVal := initial[rd.key]
		legal := false

		// Initial state is legal if no write strictly finished before rd.startSeq.
		if rd.got.equal(initVal) {
			superseded := false
			for _, w := range kw {
				if w.endSeq < rd.startSeq {
					superseded = true
					break
				}
			}
			if !superseded {
				legal = true
			}
		}

		// Otherwise, some write w starting before rd.endSeq and not strictly
		// superseded before rd.startSeq must match rd.got.
		if !legal {
			for _, w := range kw {
				if w.startSeq >= rd.endSeq || !rd.got.equal(w.val) {
					continue
				}
				superseded := false
				for _, s := range kw {
					if w.endSeq < s.startSeq && s.endSeq < rd.startSeq {
						superseded = true
						break
					}
				}
				if !superseded {
					legal = true
					break
				}
			}
		}

		if !legal {
			t.Fatalf("epoch %d: shared key %q concurrent Get [%d,%d] observed non-linearizable value present=%v len=%d (writes=%d)",
				epoch, rd.key, rd.startSeq, rd.endSeq, rd.got.present, len(rd.got.val), len(kw))
		}
	}

	// 2. Check the quiescent barrier state of each shared key is a maximal element
	// in the real-time interval partial order (not naive last-return-wins).
	for _, sk := range sharedKeys {
		var observed sharedStateVal
		got, err := barrierSnap.Get([]byte(sk))
		if errors.Is(err, treedb.ErrKeyNotFound) {
			observed = sharedStateVal{present: false}
		} else if err != nil {
			t.Fatalf("epoch %d: barrier Snapshot.Get(%q): %v", epoch, sk, err)
		} else {
			observed = sharedStateVal{present: true, val: got}
		}

		kw := writesByKey[sk]
		if len(kw) == 0 {
			if !observed.equal(initial[sk]) {
				t.Fatalf("epoch %d: shared key %q had no writes but changed from initial", epoch, sk)
			}
			continue
		}

		legalFinal := false
		for _, w := range kw {
			if !observed.equal(w.val) {
				continue
			}
			// w can be linearized last iff no other write started strictly after w returned.
			hasStrictlyLater := false
			for _, after := range kw {
				if after.startSeq > w.endSeq {
					hasStrictlyLater = true
					break
				}
			}
			if !hasStrictlyLater {
				legalFinal = true
				break
			}
		}
		if !legalFinal {
			t.Fatalf("epoch %d: shared key %q quiescent final state present=%v len=%d is not a legal maximal write in interval order (writes=%d)",
				epoch, sk, observed.present, len(observed.val), len(kw))
		}
	}
}

func mergeModels(workers []*storagefuzz.Model, shared map[string]sharedStateVal) *storagefuzz.Model {
	out := storagefuzz.NewModel()
	for _, wm := range workers {
		for k, v := range wm.SnapshotMap() {
			out.Set([]byte(k), v)
		}
	}
	for k, sv := range shared {
		if sv.present {
			out.Set([]byte(k), sv.val)
		}
	}
	return out
}

func scanCheckMonotonic(db *treedb.DB, start, end []byte, reverse bool) error {
	var (
		it  treedb.Iterator
		err error
	)
	if reverse {
		it, err = db.ReverseIterator(start, end)
	} else {
		it, err = db.Iterator(start, end)
	}
	if err != nil {
		return err
	}
	defer func() { _ = it.Close() }()
	var prev []byte
	for it.Valid() {
		k := it.Key()
		_ = it.Value()
		if prev != nil {
			cmp := bytes.Compare(prev, k)
			if (!reverse && cmp >= 0) || (reverse && cmp <= 0) {
				return fmt.Errorf("non-monotonic key order reverse=%v prev=%q cur=%q", reverse, prev, k)
			}
		}
		prev = append(prev[:0], k...)
		it.Next()
	}
	return it.Error()
}

func scanSnapCheckMonotonic(snap treedb.Snapshot, start, end []byte, reverse bool) error {
	var (
		it  treedb.Iterator
		err error
	)
	if reverse {
		it, err = snap.ReverseIterator(start, end)
	} else {
		it, err = snap.Iterator(start, end)
	}
	if err != nil {
		return err
	}
	defer func() { _ = it.Close() }()
	var prev []byte
	for it.Valid() {
		k := it.Key()
		_ = it.Value()
		if prev != nil {
			cmp := bytes.Compare(prev, k)
			if (!reverse && cmp >= 0) || (reverse && cmp <= 0) {
				return fmt.Errorf("non-monotonic snapshot key order reverse=%v prev=%q cur=%q", reverse, prev, k)
			}
		}
		prev = append(prev[:0], k...)
		it.Next()
	}
	return it.Error()
}

func isCloseRaceErr(err error) bool {
	if err == nil {
		return true
	}
	if errors.Is(err, treedb.ErrClosed) ||
		errors.Is(err, treedbdb.ErrClosed) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "closed") || strings.Contains(msg, "closing")
}

func runCloseOverlapEpoch(t *testing.T, db *treedb.DB, dir string, opts treedb.Options, closed *bool) {
	t.Helper()

	startCh := make(chan struct{})
	var (
		wg         sync.WaitGroup
		outcomeMu  sync.Mutex
		badErrs    []error
		okOps      atomic.Int64
		closedOps  atomic.Int64
		closeErrCh = make(chan error, 1)
	)

	recordOutcome := func(label string, err error) {
		if err == nil {
			okOps.Add(1)
			return
		}
		if isCloseRaceErr(err) {
			closedOps.Add(1)
			return
		}
		outcomeMu.Lock()
		badErrs = append(badErrs, fmt.Errorf("%s: unexpected non-close error: %w", label, err))
		outcomeMu.Unlock()
	}

	// Writer workers racing with Close().
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			<-startCh
			val := bytes.Repeat([]byte{byte('a' + wid)}, 256)
			for i := 0; i < 64; i++ {
				k := []byte(fmt.Sprintf("close-race/w%d/%03d", wid, i))
				err := db.Set(k, val)
				recordOutcome("Set", err)
				if err != nil {
					return
				}
				if i%8 == 0 {
					b := db.NewBatch()
					if b != nil {
						_ = b.Set(k, val)
						wErr := b.Write()
						_ = b.Close()
						recordOutcome("Batch.Write", wErr)
						if wErr != nil {
							return
						}
					}
				}
			}
		}(w)
	}

	// Reader worker racing with Close().
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-startCh
		for i := 0; i < 32; i++ {
			_, err := db.Get([]byte("w00/k000"))
			recordOutcome("Get", err)
			if err != nil {
				return
			}
			it, err := db.Iterator(nil, nil)
			recordOutcome("Iterator", err)
			if err != nil {
				return
			}
			for steps := 0; steps < 8 && it.Valid(); steps++ {
				_ = it.Key()
				_ = it.Value()
				it.Next()
			}
			recordOutcome("Iterator.Error", it.Error())
			recordOutcome("Iterator.Close", it.Close())
		}
	}()

	// Maintenance worker racing Checkpoint / ValueLogGC with Close().
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-startCh
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		recordOutcome("Checkpoint", db.Checkpoint())
		_, gcErr := db.ValueLogGC(ctx, treedb.ValueLogGCOptions{Mode: treedb.ValueLogGCModeStrict})
		recordOutcome("ValueLogGC", gcErr)
	}()

	// Closer goroutine fires concurrently with admitted workers.
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-startCh
		time.Sleep(2 * time.Millisecond)
		closeErrCh <- db.Close()
	}()

	close(startCh)
	wg.Wait()
	*closed = true

	if closeErr := <-closeErrCh; closeErr != nil {
		t.Fatalf("concurrent Close() failed: %v", closeErr)
	}
	if len(badErrs) > 0 {
		t.Fatalf("Close() overlap produced %d unexpected errors (first: %v)", len(badErrs), badErrs[0])
	}

	// Verify clean reopen, readable full scan, and continued writes after Close() overlap.
	reopened, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("reopen after Close() overlap: %v", err)
	}
	defer func() {
		if cerr := reopened.Close(); cerr != nil {
			t.Errorf("close reopened after Close() overlap: %v", cerr)
		}
	}()

	if err := scanCheckMonotonic(reopened, nil, nil, false); err != nil {
		t.Fatalf("reopened forward scan after Close() overlap: %v", err)
	}
	if err := scanCheckMonotonic(reopened, nil, nil, true); err != nil {
		t.Fatalf("reopened reverse scan after Close() overlap: %v", err)
	}

	postKey := []byte("post-close-reopen/verify")
	postVal := bytes.Repeat([]byte("P"), 512)
	if err := reopened.SetSync(postKey, postVal); err != nil {
		t.Fatalf("post-reopen SetSync: %v", err)
	}
	if err := reopened.Checkpoint(); err != nil {
		t.Fatalf("post-reopen Checkpoint: %v", err)
	}
	got, err := reopened.Get(postKey)
	if err != nil || !bytes.Equal(got, postVal) {
		t.Fatalf("post-reopen Get: len=%d err=%v want len=%d", len(got), err, len(postVal))
	}
}
