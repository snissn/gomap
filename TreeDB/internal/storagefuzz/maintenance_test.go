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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	treedbdb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/storagefuzz"
	"go.uber.org/goleak"
)

type maintenanceCodecConfig struct {
	name          string
	compression   treedb.ValueLogCompressionMode
	blockCodec    treedb.ValueLogBlockCodec
	forcePointers bool
}

func allMaintenanceCodecConfigs() []maintenanceCodecConfig {
	return []maintenanceCodecConfig{
		{
			name:          "vlog_off",
			compression:   treedb.ValueLogCompressionOff,
			forcePointers: true,
		},
		{
			name:          "vlog_block_snappy",
			compression:   treedb.ValueLogCompressionBlock,
			blockCodec:    treedb.ValueLogBlockSnappy,
			forcePointers: true,
		},
		{
			name:          "vlog_block_lz4",
			compression:   treedb.ValueLogCompressionBlock,
			blockCodec:    treedb.ValueLogBlockLZ4,
			forcePointers: true,
		},
		{
			name:          "vlog_block_zstd",
			compression:   treedb.ValueLogCompressionBlock,
			blockCodec:    treedb.ValueLogBlockZSTD,
			forcePointers: true,
		},
		{
			name:          "vlog_dict",
			compression:   treedb.ValueLogCompressionDict,
			forcePointers: false,
		},
		{
			name:          "vlog_auto",
			compression:   treedb.ValueLogCompressionAuto,
			forcePointers: false,
		},
	}
}

func TestStorageMaintenanceSmoke(t *testing.T) {
	for idx, codec := range allMaintenanceCodecConfigs() {
		codec := codec
		seed := int64(20260401 + idx)
		t.Run("codec_"+codec.name, func(t *testing.T) {
			runMaintenanceCodecWitness(t, treedb.ProfileCommandWALRelaxed, codec, seed, false)
		})
	}

	t.Run("compact_index_nowal_control", func(t *testing.T) {
		runCompactIndexControl(t, 20260450, 200)
	})

	t.Run("vacuum_online_catchup", func(t *testing.T) {
		runVacuumOnlineCatchupWitness(t, treedb.ProfileCommandWALRelaxed, 20260460, 160)
	})

	t.Run("bg_storage_compaction_admission", func(t *testing.T) {
		runBackgroundStorageCompactionAdmission(t, treedb.ProfileCommandWALRelaxed, 20260470)
	})
}

func TestStorageMaintenanceStress(t *testing.T) {
	if os.Getenv("TREEDB_STORAGEFUZZ_STRESS") != "1" {
		t.Skip("set TREEDB_STORAGEFUZZ_STRESS=1 to run stress maintenance suite")
	}

	profiles := []treedb.Profile{
		treedb.ProfileCommandWALDurable,
		treedb.ProfileCommandWALRelaxed,
		treedb.ProfileNoWALFast,
	}
	for pIdx, prof := range profiles {
		prof := prof
		for cIdx, codec := range allMaintenanceCodecConfigs() {
			codec := codec
			seed := int64(20260501 + pIdx*100 + cIdx)
			t.Run(fmt.Sprintf("%s_%s", prof, codec.name), func(t *testing.T) {
				runMaintenanceCodecWitness(t, prof, codec, seed, true)
			})
		}
	}

	t.Run("compact_index_nowal_stress", func(t *testing.T) {
		runCompactIndexControl(t, 20260590, 600)
	})
	t.Run("vacuum_online_catchup_durable", func(t *testing.T) {
		runVacuumOnlineCatchupWitness(t, treedb.ProfileCommandWALDurable, 20260591, 320)
	})
	t.Run("vacuum_online_catchup_nowal", func(t *testing.T) {
		runVacuumOnlineCatchupWitness(t, treedb.ProfileNoWALFast, 20260592, 320)
	})
	t.Run("bg_storage_compaction_durable", func(t *testing.T) {
		runBackgroundStorageCompactionAdmission(t, treedb.ProfileCommandWALDurable, 20260593)
	})
}

func buildMaintenanceOptions(dir string, profile treedb.Profile, codec maintenanceCodecConfig) treedb.Options {
	opts := treedb.OptionsFor(profile, dir)
	opts.FlushThreshold = 16 << 10
	opts.WALMaxSegmentBytes = 64 << 10
	opts.KeepRecent = 1
	opts.IndexOuterLeavesInValueLog = true
	opts.IndexInternalBaseDelta = false
	opts.ValueLog.PointerThreshold = 1
	opts.ValueLog.ForcePointers = codec.forcePointers
	opts.ValueLog.Compression = codec.compression
	if codec.compression == treedb.ValueLogCompressionBlock {
		opts.ValueLog.BlockCodec = codec.blockCodec
	}
	opts.ValueLog.AllowOuterLeafZSTD = true
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	return opts
}

func runMaintenanceCodecWitness(t *testing.T, profile treedb.Profile, codec maintenanceCodecConfig, seed int64, stress bool) {
	t.Helper()
	defer goleak.VerifyNone(t,
		goleak.IgnoreCurrent(),
		goleak.IgnoreAnyFunction("github.com/snissn/gomap/TreeDB/internal/memtable.(*HashSortedIndexer).sharedLoop"),
	)

	dir := t.TempDir()
	opts := buildMaintenanceOptions(dir, profile, codec)
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Open(%s): %v", codec.name, err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = db.Close()
		}
	}()

	rng := rand.New(rand.NewSource(seed))
	model := storagefuzz.NewModel()

	keyCount := 240
	rounds := 3
	if stress {
		keyCount = 500
		rounds = 5
	}

	makeMaintenanceVal := func(round, idx int) []byte {
		pat := storagefuzz.ValuePattern((round + idx) % 3)
		cls := storagefuzz.ValVLogMedium
		length := uint32(1024 + (idx%7)*256)
		if idx%11 == 0 {
			cls = storagefuzz.ValVLogSmall
			length = uint32(128 + (idx%5)*64)
		}
		desc := storagefuzz.ValueDesc{
			Class:   cls,
			Pattern: pat,
			Seed:    uint16((round*997 + idx*31 + int(seed)) & 0xffff),
			Length:  length,
		}
		return desc.Materialize()
	}

	// Phase 1: Write enough keys before the first Checkpoint to prove real
	// threshold-driven memtable rotation & flush residency.
	for i := 0; i < keyCount; i++ {
		k := []byte(fmt.Sprintf("maint/%05d/padding-key-for-memtable-budget", i))
		v := makeMaintenanceVal(0, i)
		if err := db.Set(k, v); err != nil {
			t.Fatalf("phase1 Set(%d): %v", i, err)
		}
		model.Set(k, v)
	}

	preCheckpointStats := db.Stats()
	maxQueued, _ := strconv.Atoi(preCheckpointStats["treedb.cache.max_queued_memtables"])
	if maxQueued == 0 {
		t.Fatalf("%s: expected threshold-driven memtable rotation before Checkpoint (max_queued_memtables=%q)",
			codec.name, preCheckpointStats["treedb.cache.max_queued_memtables"])
	}

	if err := db.Checkpoint(); err != nil {
		t.Fatalf("phase1 Checkpoint: %v", err)
	}
	postCheckpointStats := db.Stats()
	queueLen, _ := strconv.Atoi(postCheckpointStats["treedb.cache.queue_len"])
	if queueLen != 0 {
		t.Fatalf("%s: expected flush completion after Checkpoint (queue_len=%q)",
			codec.name, postCheckpointStats["treedb.cache.queue_len"])
	}

	// Phase 2: Multi-round overwrite + delete churn across Checkpoints so
	// multiple value-log segments and sealed leaf_vlog generations accumulate.
	for r := 1; r < rounds; r++ {
		b := db.NewBatch()
		for i := 0; i < keyCount; i++ {
			k := []byte(fmt.Sprintf("maint/%05d/padding-key-for-memtable-budget", i))
			if r == rounds-1 && i%3 == 0 {
				if err := b.Delete(k); err != nil {
					_ = b.Close()
					t.Fatalf("round %d batch.Delete(%d): %v", r, i, err)
				}
				model.Delete(k)
				continue
			}
			v := makeMaintenanceVal(r, i)
			if err := b.Set(k, v); err != nil {
				_ = b.Close()
				t.Fatalf("round %d batch.Set(%d): %v", r, i, err)
			}
			model.Set(k, v)
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			t.Fatalf("round %d batch.Write: %v", r, err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("round %d batch.Close: %v", r, err)
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("round %d Checkpoint: %v", r, err)
		}
	}

	// Close and reopen once so value-log segments written in Phases 1-2 are
	// sealed (inactive) and eligible for rewrite/GC reclamation.
	if err := db.Close(); err != nil {
		t.Fatalf("%s: pre-maintenance Close: %v", codec.name, err)
	}
	closed = true
	db, err = treedb.Open(opts)
	if err != nil {
		t.Fatalf("%s: pre-maintenance Reopen: %v", codec.name, err)
	}
	closed = false

	// Phase 3: ValueLogRewriteOnline with an old held Snapshot across rewrite.
	preRewriteModel := model.Clone()
	oldSnap := db.AcquireSnapshot()
	if oldSnap == nil {
		t.Fatalf("%s: AcquireSnapshot before rewrite returned nil", codec.name)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rewriteStats, err := db.ValueLogRewriteOnline(ctx, treedb.ValueLogRewriteOnlineOptions{
		BatchSize:     32,
		SyncEachBatch: true,
	})
	if err != nil {
		_ = oldSnap.Close()
		t.Fatalf("%s: ValueLogRewriteOnline: %v", codec.name, err)
	}
	if rewriteStats.ValueRecordsCopied == 0 || rewriteStats.RecordsCopied == 0 {
		_ = oldSnap.Close()
		t.Fatalf("%s: ValueLogRewriteOnline skipped physical work: stats=%+v", codec.name, rewriteStats)
	}
	if rewriteStats.BytesAfter == 0 {
		_ = oldSnap.Close()
		t.Fatalf("%s: ValueLogRewriteOnline produced zero BytesAfter: stats=%+v", codec.name, rewriteStats)
	}

	// Mutate a subset of keys while oldSnap is still held, then verify oldSnap
	// still reads the exact pre-rewrite state with zero EOF/missing-pointer errors.
	for i := 0; i < 16; i++ {
		idx := rng.Intn(keyCount)
		k := []byte(fmt.Sprintf("maint/%05d/padding-key-for-memtable-budget", idx))
		v := makeMaintenanceVal(rounds+1, idx)
		if err := db.Set(k, v); err != nil {
			_ = oldSnap.Close()
			t.Fatalf("%s: post-rewrite Set: %v", codec.name, err)
		}
		model.Set(k, v)
	}
	verifySnapshot(t, heldSnapshot{snap: oldSnap, model: preRewriteModel}, nil, nil, codec.name+"-old-snap-across-rewrite")
	if err := oldSnap.Close(); err != nil {
		t.Fatalf("%s: oldSnap.Close: %v", codec.name, err)
	}

	// Phase 4: ValueLogGC + LeafGenerationGC proven unreachable segment removal.
	// Delete half of surviving keys and overwrite the rest across two checkpoints
	// so older value-log segments and sealed leaf generations become unreachable.
	for round := 0; round < 2; round++ {
		b := db.NewBatch()
		for i := 0; i < keyCount; i++ {
			k := []byte(fmt.Sprintf("maint/%05d/padding-key-for-memtable-budget", i))
			if i%2 == 0 {
				if err := b.Delete(k); err != nil {
					_ = b.Close()
					t.Fatalf("%s: gc-prep Delete: %v", codec.name, err)
				}
				model.Delete(k)
			} else {
				v := makeMaintenanceVal(rounds+10+round, i)
				if err := b.Set(k, v); err != nil {
					_ = b.Close()
					t.Fatalf("%s: gc-prep Set: %v", codec.name, err)
				}
				model.Set(k, v)
			}
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			t.Fatalf("%s: gc-prep Write: %v", codec.name, err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("%s: gc-prep Close: %v", codec.name, err)
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("%s: gc-prep Checkpoint %d: %v", codec.name, round, err)
		}
	}

	gcStats, err := db.ValueLogGC(ctx, treedb.ValueLogGCOptions{Mode: treedb.ValueLogGCModeStrict})
	if err != nil {
		t.Fatalf("%s: ValueLogGC: %v", codec.name, err)
	}
	if gcStats.SegmentsDeleted == 0 && rewriteStats.SourceSegmentsReclaimed == 0 {
		t.Fatalf("%s: expected proven unreachable value-log segment deletion (gcStats=%+v rewriteStats=%+v)",
			codec.name, gcStats, rewriteStats)
	}

	// Converge fallback root slot with an extra Checkpoint before LeafGenerationGC.
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("%s: pre-LeafGenerationGC Checkpoint: %v", codec.name, err)
	}
	leafGCStats, err := db.LeafGenerationGC(ctx, treedb.LeafGenerationGCOptions{})
	if err != nil {
		t.Fatalf("%s: LeafGenerationGC: %v", codec.name, err)
	}
	if leafGCStats.GenerationsTotal == 0 {
		t.Fatalf("%s: expected outer-leaf generations in leaf_vlog (leafGCStats=%+v)", codec.name, leafGCStats)
	}
	if leafGCStats.GenerationsDeleted == 0 || leafGCStats.FilesDeleted == 0 {
		// One more overwrite + checkpoint cycle if fallback slot still pinned sealed gens.
		for i := 0; i < keyCount; i++ {
			if i%2 == 1 {
				k := []byte(fmt.Sprintf("maint/%05d/padding-key-for-memtable-budget", i))
				v := makeMaintenanceVal(rounds+20, i)
				if err := db.Set(k, v); err != nil {
					t.Fatalf("%s: leaf-gc retry Set: %v", codec.name, err)
				}
				model.Set(k, v)
			}
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("%s: leaf-gc retry Checkpoint 1: %v", codec.name, err)
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("%s: leaf-gc retry Checkpoint 2: %v", codec.name, err)
		}
		leafGCStats2, err := db.LeafGenerationGC(ctx, treedb.LeafGenerationGCOptions{})
		if err != nil {
			t.Fatalf("%s: LeafGenerationGC retry: %v", codec.name, err)
		}
		leafGCStats.GenerationsDeleted += leafGCStats2.GenerationsDeleted
		leafGCStats.FilesDeleted += leafGCStats2.FilesDeleted
	}
	if leafGCStats.GenerationsDeleted == 0 || leafGCStats.FilesDeleted == 0 {
		t.Fatalf("%s: expected proven unreachable leaf generation removal (leafGCStats=%+v)", codec.name, leafGCStats)
	}

	// Verify live parity before Close.
	if err := model.EqualMap(dumpDBMap(t, db)); err != nil {
		t.Fatalf("%s: live parity mismatch after maintenance: %v", codec.name, err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("%s: Close: %v", codec.name, err)
	}
	closed = true

	// Reopen and verify full parity + continued writes.
	reopened, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("%s: reopen after maintenance: %v", codec.name, err)
	}
	defer func() {
		if cerr := reopened.Close(); cerr != nil {
			t.Errorf("%s: close reopened: %v", codec.name, cerr)
		}
	}()

	if err := model.EqualMap(dumpDBMap(t, reopened)); err != nil {
		t.Fatalf("%s: reopen parity mismatch after maintenance: %v", codec.name, err)
	}

	postKey := []byte("maint/post-reopen-verify")
	postVal := bytes.Repeat([]byte("V"), 1024)
	if err := reopened.SetSync(postKey, postVal); err != nil {
		t.Fatalf("%s: post-reopen SetSync: %v", codec.name, err)
	}
	got, err := reopened.Get(postKey)
	if err != nil || !bytes.Equal(got, postVal) {
		t.Fatalf("%s: post-reopen Get: len=%d err=%v want len=%d", codec.name, len(got), err, len(postVal))
	}
}

func runCompactIndexControl(t *testing.T, seed int64, keyCount int) {
	t.Helper()
	defer goleak.VerifyNone(t,
		goleak.IgnoreCurrent(),
		goleak.IgnoreAnyFunction("github.com/snissn/gomap/TreeDB/internal/memtable.(*HashSortedIndexer).sharedLoop"),
	)

	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
	opts.FlushThreshold = 16 << 10
	opts.IndexOuterLeavesInValueLog = true
	opts.IndexInternalBaseDelta = false
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.AllowOuterLeafZSTD = true
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1

	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Open ProfileNoWALFast: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = db.Close()
		}
	}()

	model := storagefuzz.NewModel()
	for round := 0; round < 3; round++ {
		for i := 0; i < keyCount; i++ {
			k := []byte(fmt.Sprintf("compact/%05d", i))
			if round == 2 && i%3 == 0 {
				if err := db.Delete(k); err != nil {
					t.Fatalf("Delete: %v", err)
				}
				model.Delete(k)
				continue
			}
			v := storagefuzz.ValueDesc{
				Class:   storagefuzz.ValVLogSmall,
				Pattern: storagefuzz.ValuePattern((round + i) % 3),
				Seed:    uint16((int(seed) + round*131 + i) & 0xffff),
				Length:  uint32(128 + (i%5)*64),
			}.Materialize()
			if err := db.Set(k, v); err != nil {
				t.Fatalf("Set: %v", err)
			}
			model.Set(k, v)
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint round %d: %v", round, err)
		}
	}

	if err := db.CompactIndex(); err != nil {
		t.Fatalf("CompactIndex on ProfileNoWALFast: %v", err)
	}
	if err := model.EqualMap(dumpDBMap(t, db)); err != nil {
		t.Fatalf("parity mismatch immediately after CompactIndex: %v", err)
	}

	// Verify continued writes + checkpoint + reopen after CompactIndex.
	afterKey := []byte("compact/after-compact")
	afterVal := bytes.Repeat([]byte("C"), 256)
	if err := db.Set(afterKey, afterVal); err != nil {
		t.Fatalf("Set after CompactIndex: %v", err)
	}
	model.Set(afterKey, afterVal)
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after CompactIndex: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close after CompactIndex: %v", err)
	}
	closed = true

	reopened, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("reopen after CompactIndex: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	if err := model.EqualMap(dumpDBMap(t, reopened)); err != nil {
		t.Fatalf("reopen parity mismatch after CompactIndex: %v", err)
	}
}

func runVacuumOnlineCatchupWitness(t *testing.T, profile treedb.Profile, seed int64, keyCount int) {
	t.Helper()
	defer goleak.VerifyNone(t,
		goleak.IgnoreCurrent(),
		goleak.IgnoreAnyFunction("github.com/snissn/gomap/TreeDB/internal/memtable.(*HashSortedIndexer).sharedLoop"),
	)

	dir := t.TempDir()
	opts := treedb.OptionsFor(profile, dir)
	opts.FlushThreshold = 32 << 10
	opts.IndexOuterLeavesInValueLog = true
	opts.IndexInternalBaseDelta = false
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.AllowOuterLeafZSTD = true
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1

	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Open(%s): %v", profile, err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = db.Close()
		}
	}()

	model := storagefuzz.NewModel()
	for i := 0; i < keyCount; i++ {
		k := []byte(fmt.Sprintf("vac/%05d", i))
		v := storagefuzz.ValueDesc{
			Class:   storagefuzz.ValVLogSmall,
			Pattern: storagefuzz.ValuePattern(i % 3),
			Seed:    uint16((int(seed) + i) & 0xffff),
			Length:  256,
		}.Materialize()
		if err := db.Set(k, v); err != nil {
			t.Fatalf("seed Set(%d): %v", i, err)
		}
		model.Set(k, v)
	}
	// Fragment the index slightly before vacuum.
	for i := 0; i < keyCount; i += 4 {
		k := []byte(fmt.Sprintf("vac/%05d", i))
		if err := db.Delete(k); err != nil {
			t.Fatalf("seed Delete(%d): %v", i, err)
		}
		model.Delete(k)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("seed Checkpoint: %v", err)
	}

	// Hold a Snapshot and a partially-advanced Iterator across VacuumIndexOnline.
	preVacModel := model.Clone()
	heldSnap := db.AcquireSnapshot()
	if heldSnap == nil {
		t.Fatalf("AcquireSnapshot before VacuumIndexOnline returned nil")
	}
	defer func() {
		if heldSnap != nil {
			_ = heldSnap.Close()
		}
	}()

	heldIter, err := db.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator before VacuumIndexOnline: %v", err)
	}
	defer func() {
		if heldIter != nil {
			_ = heldIter.Close()
		}
	}()
	var heldIterHead []storagefuzz.KV
	for step := 0; step < 3 && heldIter.Valid(); step++ {
		k := append([]byte(nil), heldIter.Key()...)
		v := make([]byte, len(heldIter.Value()))
		copy(v, heldIter.Value())
		heldIterHead = append(heldIterHead, storagefuzz.KV{Key: k, Value: v})
		heldIter.Next()
	}

	// Concurrent writer goroutine drives live mutations during VacuumIndexOnline
	// so online vacuum exercises real tail catch-up.
	var (
		stopWriter atomic.Bool
		writerWG   sync.WaitGroup
		writerErr  error
		writesDone atomic.Int64
	)
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		rng := rand.New(rand.NewSource(seed + 777))
		for n := 0; !stopWriter.Load() && n < 200; n++ {
			idx := rng.Intn(keyCount + 40)
			k := []byte(fmt.Sprintf("vac/%05d", idx))
			if n%5 == 0 {
				if err := db.Delete(k); err != nil {
					writerErr = fmt.Errorf("concurrent Delete(%q): %w", k, err)
					return
				}
				model.Delete(k)
			} else {
				v := storagefuzz.ValueDesc{
					Class:   storagefuzz.ValVLogSmall,
					Pattern: storagefuzz.ValuePattern(n % 3),
					Seed:    uint16((int(seed) + 5000 + n) & 0xffff),
					Length:  256,
				}.Materialize()
				if err := db.Set(k, v); err != nil {
					writerErr = fmt.Errorf("concurrent Set(%q): %w", k, err)
					return
				}
				model.Set(k, v)
			}
			writesDone.Add(1)
		}
	}()

	// Give the concurrent writer a brief head start so mutations overlap vacuum.
	for writesDone.Load() < 8 {
		time.Sleep(time.Millisecond)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	vacErr := db.VacuumIndexOnline(ctx)
	cancel()

	stopWriter.Store(true)
	writerWG.Wait()
	if writerErr != nil {
		t.Fatalf("concurrent writer during VacuumIndexOnline: %v", writerErr)
	}

	if runtime.GOOS == "windows" {
		if !errors.Is(vacErr, treedbdb.ErrVacuumUnsupported) {
			t.Fatalf("VacuumIndexOnline on windows: got %v want ErrVacuumUnsupported", vacErr)
		}
	} else if vacErr != nil {
		t.Fatalf("VacuumIndexOnline(%s): %v", profile, vacErr)
	}

	// Held Snapshot and held Iterator must remain 100% consistent with preVacModel.
	verifySnapshot(t, heldSnapshot{snap: heldSnap, model: preVacModel}, nil, nil, "vacuum-held-snap")
	if err := heldSnap.Close(); err != nil {
		t.Fatalf("heldSnap.Close: %v", err)
	}
	heldSnap = nil

	gotIter := append([]storagefuzz.KV(nil), heldIterHead...)
	for heldIter.Valid() {
		k := append([]byte(nil), heldIter.Key()...)
		v := make([]byte, len(heldIter.Value()))
		copy(v, heldIter.Value())
		gotIter = append(gotIter, storagefuzz.KV{Key: k, Value: v})
		heldIter.Next()
	}
	if err := heldIter.Error(); err != nil {
		t.Fatalf("heldIter.Error after vacuum: %v", err)
	}
	if err := heldIter.Close(); err != nil {
		t.Fatalf("heldIter.Close after vacuum: %v", err)
	}
	heldIter = nil
	compareKVSlices(t, "vacuum-held-iter", preVacModel.Range(nil, nil), gotIter)

	// Verify live state matches post-catchup model, then checkpoint, close, and reopen.
	if err := model.EqualMap(dumpDBMap(t, db)); err != nil {
		t.Fatalf("live parity mismatch after VacuumIndexOnline catch-up: %v", err)
	}
	postKey := []byte("vac/post-vacuum-write")
	postVal := bytes.Repeat([]byte("U"), 300)
	if err := db.Set(postKey, postVal); err != nil {
		t.Fatalf("Set after VacuumIndexOnline: %v", err)
	}
	model.Set(postKey, postVal)
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after VacuumIndexOnline: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close after VacuumIndexOnline: %v", err)
	}
	closed = true

	reopened, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("reopen after VacuumIndexOnline: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	if err := model.EqualMap(dumpDBMap(t, reopened)); err != nil {
		t.Fatalf("reopen parity mismatch after VacuumIndexOnline: %v", err)
	}
}

func runBackgroundStorageCompactionAdmission(t *testing.T, profile treedb.Profile, seed int64) {
	t.Helper()
	defer goleak.VerifyNone(t,
		goleak.IgnoreCurrent(),
		goleak.IgnoreAnyFunction("github.com/snissn/gomap/TreeDB/internal/memtable.(*HashSortedIndexer).sharedLoop"),
	)

	dir := t.TempDir()
	opts := treedb.OptionsFor(profile, dir)
	opts.WALMaxSegmentBytes = 64 << 10
	opts.KeepRecent = 1
	opts.IndexOuterLeavesInValueLog = true
	opts.IndexInternalBaseDelta = false
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.AllowOuterLeafZSTD = true
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = time.Hour

	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Open(%s): %v", profile, err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = db.Close()
		}
	}()

	if got := db.Stats()["treedb.bg_storage_compact.enabled"]; got != "true" {
		t.Fatalf("expected treedb.bg_storage_compact.enabled=true, got %q", got)
	}

	model := storagefuzz.NewModel()
	for round := 0; round < 3; round++ {
		for i := 0; i < 64; i++ {
			k := []byte(fmt.Sprintf("bgc/%04d", i))
			v := storagefuzz.ValueDesc{
				Class:   storagefuzz.ValVLogMedium,
				Pattern: storagefuzz.ValuePattern((round + i) % 3),
				Seed:    uint16((int(seed) + round*257 + i) & 0xffff),
				Length:  4096,
			}.Materialize()
			if err := db.Set(k, v); err != nil {
				t.Fatalf("round %d Set(%d): %v", round, i, err)
			}
			model.Set(k, v)
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("round %d Checkpoint: %v", round, err)
		}
	}
	for i := 0; i < 56; i++ {
		k := []byte(fmt.Sprintf("bgc/%04d", i))
		if err := db.Delete(k); err != nil {
			t.Fatalf("Delete(%d): %v", i, err)
		}
		model.Delete(k)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after deletes: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Run synchronous debt-gated compaction pass and verify clean admission.
	if _, err := db.RunBackgroundStorageCompactionOnce(ctx); err != nil {
		t.Fatalf("RunBackgroundStorageCompactionOnce (debt pass): %v", err)
	}
	// Run a follow-up pass to confirm re-admission / idempotent settling.
	if _, err := db.RunBackgroundStorageCompactionOnce(ctx); err != nil {
		t.Fatalf("RunBackgroundStorageCompactionOnce (settle pass): %v", err)
	}

	if err := model.EqualMap(dumpDBMap(t, db)); err != nil {
		t.Fatalf("live parity mismatch after RunBackgroundStorageCompactionOnce: %v", err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closed = true

	reopened, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("reopen after RunBackgroundStorageCompactionOnce: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	if err := model.EqualMap(dumpDBMap(t, reopened)); err != nil {
		t.Fatalf("reopen parity mismatch after RunBackgroundStorageCompactionOnce: %v", err)
	}
}
